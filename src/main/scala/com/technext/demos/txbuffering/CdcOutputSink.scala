/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.technext.demos.txbuffering

import scala.util.Try

import com.fasterxml.jackson.databind.ObjectMapper
import com.typesafe.config.Config
import org.apache.logging.log4j.scala.Logging
import org.apache.spark.sql.{DataFrame, Dataset, SparkSession}
import org.apache.spark.sql.functions.{col, count, current_timestamp, lit, max, min, size, sum, to_date, when}
import org.apache.spark.sql.types.StructType

import com.technext.demos.txbuffering.model.generic.DroppedEvent
import com.technext.demos.txbuffering.model.spec.{JobModel, Schemas, StreamTransform}
import com.technext.demos.txbuffering.processor.{HeadStatus, SequencerOutput, TransactionOrderingProcessor}

/** Settings for the dropped-events table (`job.output.dropped-events`). */
final case class DroppedEventsSettings(enabled: Boolean, tableName: String, summarizeReplays: Boolean)

object DroppedEventsSettings {
  def apply(config: Config): DroppedEventsSettings = {
    val path = "job.output.dropped-events"
    val detail = config.getString(s"$path.replay-detail").trim.toLowerCase
    if (detail != "full" && detail != "summary")
      throw new IllegalArgumentException(s"""Invalid $path.replay-detail: '$detail'. Expected "full" or "summary".""")
    DroppedEventsSettings(config.getBoolean(s"$path.enabled"), config.getString(s"$path.table-name"), detail == "summary")
  }
}

/**
 * Writes one micro-batch of sequencer output: the emitted transactions, shaped into stream records
 * of the job's model (and passed through its transform, if any), to the stream table; then drop
 * records, tagged with the job name, to the dropped-events table.
 *
 * Both writes are idempotent per batch: Delta's `txnAppId`/`txnVersion` options make a re-run of
 * an already committed batch a no-op. `txnAppId` is derived from the query id stored in the
 * checkpoint, so it is stable across restarts and different for every checkpoint (batch ids
 * restart at 0 on a new checkpoint, which a fixed id would wrongly skip).
 *
 * After both writes, a summary of the batch is logged, and the batch's [[HeadStatus]] (if any) is passed to `onStatus`. That must happen
 * while the batch is cached, or reading it would run the stateful operator again.
 *
 * The stream table must already exist with the model's schema ([[CdcOutputSink.requireTableSchema]]
 * runs before the query starts); the sink never creates or alters it.
 */
final class CdcOutputSink(model: JobModel, dropped: DroppedEventsSettings, txnAppIdPrefix: () => String,
    @transient onStatus: (Long, HeadStatus) => Unit = (_, _) => ())
    extends Serializable with Logging {

  private val shaper = new StreamShaper(model)
  private val streamSchema: StructType = Schemas.streamSchema(model)
  @transient private lazy val transform: Option[StreamTransform] = model.transform.map(CdcOutputSink.loadTransform)

  def writeBatch(batch: Dataset[SequencerOutput], batchId: Long): Unit = {
    batch.persist()
    try {
      requireRecordingForSkips(batch, batchId)
      val prefix = txnAppIdPrefix()

      val transactions = TransactionOrderingProcessor.transactionsOf(batch)
      if (!transactions.isEmpty) {
        shaper.report(transactions, batchId)
        val records = applyTransform(shaper.shape(transactions), batchId)
        records.write.format("delta").mode("append")
          .option("txnAppId", s"$prefix-${CdcOutputSink.tableSuffix(model.streamTable)}")
          .option("txnVersion", batchId)
          .saveAsTable(model.streamTable)
      }

      if (dropped.enabled) {
        val drops = TransactionOrderingProcessor.droppedOf(batch)
        if (!drops.isEmpty) {
          drops.toDF()
            .withColumn("jobName", lit(model.name))
            .withColumn("batchId", lit(batchId))
            .withColumn("droppedTs", current_timestamp())
            .withColumn("droppedDate", to_date(current_timestamp()))
            .write.format("delta").mode("append")
            .option("txnAppId", s"$prefix-${CdcOutputSink.tableSuffix(dropped.tableName)}")
            .option("txnVersion", batchId)
            .saveAsTable(dropped.tableName)
        }
      }

      logSummary(batch, batchId)

      // A batch that ran both an input step and a timer step has two equal rows
      TransactionOrderingProcessor.statusOf(batch).collect().lastOption.foreach(onStatus(batchId, _))
    } finally batch.unpersist()
  }

  /**
   * Fails the batch, before any write, if it skips a transaction while recording is disabled: its
   * changes would be lost without a record. Rejecting the request in the sequencer instead would
   * make that decision depend on a setting that can change before the batch is rerun.
   */
  private def requireRecordingForSkips(batch: Dataset[SequencerOutput], batchId: Long): Unit =
    if (!dropped.enabled) {
      val skips = TransactionOrderingProcessor.droppedOf(batch)
        .filter(col("reason") === DroppedEvent.Reason.SkippedByOperator)
      if (!skips.isEmpty)
        throw new IllegalStateException(s"Batch $batchId skips a transaction, but dropped-event recording is " +
          "disabled, so its changes would be lost. Set job.output.dropped-events.enabled = true and restart. " +
          "Nothing was written.")
    }

  /**
   * Logs what the batch held, once its writes have succeeded. It says "Processed" rather than
   * "Wrote" because Delta ignores the writes of a batch that was already committed.
   */
  private def logSummary(batch: Dataset[SequencerOutput], batchId: Long): Unit =
    if (logger.delegate.isInfoEnabled) {
      val isTransaction = col("kind") === SequencerOutput.TransactionKind
      val csn = when(isTransaction, col("transaction.csn").try_cast("decimal(38,0)"))
      val row = batch.toDF().agg(
        count(when(isTransaction, lit(1))),
        sum(when(isTransaction, size(col("transaction.events")))),
        min(csn), max(csn),
        count(when(col("kind") === SequencerOutput.DroppedKind, lit(1)))).head()
      val (transactions, drops) = (row.getLong(0), row.getLong(4))
      if (transactions > 0 || drops > 0) {
        val events = if (row.isNullAt(1)) 0L else row.getLong(1)
        val range = if (row.isNullAt(2)) "" else
          s", CSN ${row.getDecimal(2).toPlainString} to ${row.getDecimal(3).toPlainString}"
        logger.info(s"Processed batch $batchId: $transactions transaction(s), $events event(s)$range; $drops drop record(s)")
      }
    }

  /** The job's transform applied to shaped records; fails the batch, before any write, if it changes the schema. */
  private def applyTransform(records: DataFrame, batchId: Long): DataFrame = transform match {
    case None => records
    case Some(t) =>
      val out = t(records, model)
      val diff = Schemas.differences(streamSchema, out.schema)
      if (diff.nonEmpty)
        throw new IllegalStateException(s"Batch $batchId: transform ${model.transform.get} returned records that " +
          s"don't match the stream table ${model.streamTable}: ${diff.mkString("; ")}. Nothing was written.")
      out
  }
}

object CdcOutputSink {

  private val JobColumnsScript = "db/alter_dropped_events_add_job.sql"
  private val OperatorReasonScript = "db/alter_dropped_events_add_operator_reason.sql"

  /** The columns `dropped_events` must have for this version, each with the script that adds it. */
  private val DroppedEventsColumnScripts: Seq[(String, String)] = Seq(
    "jobName" -> JobColumnsScript, "bufferedCounts" -> JobColumnsScript, "operatorReason" -> OperatorReasonScript)

  val DroppedEventsRequiredColumns: Seq[String] = DroppedEventsColumnScripts.map(_._1)

  private def tableSuffix(table: String): String = table.split('.').last

  def loadTransform(className: String): StreamTransform =
    Class.forName(className).getConstructor().newInstance().asInstanceOf[StreamTransform]

  /**
   * Reads the streaming query id from `<checkpoint>/metadata`, which Spark writes when the query
   * is first started on a checkpoint and keeps for the checkpoint's lifetime.
   */
  def queryIdFromCheckpoint(spark: SparkSession, checkpointLocation: String): String = {
    val path = s"${checkpointLocation.stripSuffix("/")}/metadata"
    val text = spark.read.text(path).collect().map(_.getString(0)).mkString
    Option(new ObjectMapper().readTree(text).get("id")).map(_.asText()).filter(_.nonEmpty).getOrElse(
      throw new IllegalStateException(s"No query id in $path"))
  }

  /**
   * Fails before a query starts unless `table` exists with exactly `expected`'s names, types,
   * nesting and field order (nullability and comments are ignored). Jobs never create or alter
   * their tables: create them with the DDL written from the job config.
   */
  def requireTableSchema(spark: SparkSession, table: String, expected: StructType, job: String): Unit = {
    if (!Try(spark.catalog.tableExists(table)).getOrElse(false))
      throw new IllegalStateException(
        s"Table $table does not exist. Write its DDL with `scripts/cdc-model.sh ddl` for job $job and run it with SeedJob.")
    val diff = Schemas.differences(expected, spark.table(table).schema)
    if (diff.nonEmpty)
      throw new IllegalStateException(
        s"Table $table does not match the model of job $job: ${diff.mkString("; ")}. " +
          "Recreate it from the DDL written from the job config, or fix the job config.")
  }

  /** Fails at startup if the dropped-events table is enabled but missing, or lacks this version's columns. */
  def checkDroppedEventsTable(spark: SparkSession, settings: DroppedEventsSettings): Unit = {
    if (!settings.enabled) return
    if (!Try(spark.catalog.tableExists(settings.tableName)).getOrElse(false))
      throw new IllegalStateException(
        s"Dropped-events table ${settings.tableName} does not exist. Create it with " +
          "db/create_dropped_events_table.deltalake.sql (SeedJob), or set job.output.dropped-events.enabled = false.")
    val columns = spark.table(settings.tableName).schema.fieldNames.toSet
    val missing = DroppedEventsRequiredColumns.filterNot(columns.contains)
    if (missing.nonEmpty)
      throw new IllegalStateException(
        s"Dropped-events table ${settings.tableName} lacks column(s) ${missing.mkString(", ")}. " +
          s"Add them with ${DroppedEventsColumnScripts.filter(c => missing.contains(c._1)).map(_._2).distinct.mkString(" and ")}.")
  }
}
