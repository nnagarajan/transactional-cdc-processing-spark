/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.technext.demos.txbuffering

import com.typesafe.config.Config
import org.apache.logging.log4j.scala.Logging
import org.apache.spark.sql.{Dataset, Row, SparkSession}
import org.apache.spark.sql.streaming.{OutputMode, StreamingQuery, Trigger}

import com.technext.demos.txbuffering.model.spec.{JobModel, ModelResolver, Schemas}
import com.technext.demos.txbuffering.processor.{SequencerOutput, TransactionOrderingProcessor}

/**
 * Stage 1 of a CDC job: Spark Structured Streaming application for transactionally consistent CDC
 * processing.
 *
 * Reads one Kafka topic per entity of the job's model plus the shared transaction metadata topic,
 * buffers the events of each transaction until the marker's counts for every tracked table are
 * met, and emits transactions strictly in the order their markers appear on the single-partition
 * metadata topic (commit order). Each batch's transactions are shaped into the model's stream
 * records and appended to its stream table.
 *
 * Run with -Dconfig.file=jobs/<job>.conf (the bundled orders job without it).
 */
object TransactionalCdcProcessingApp extends App with Logging {

  val config: Config = AppConfig.loadJob()
  val model: JobModel = ModelResolver.load(config)

  val kafkaBootstrapServers = config.getString("job.kafka.bootstrap-servers")
  val checkpointLocation = model.streamCheckpoint

  // Validates every setting and the skip arguments before anything is connected to or published
  val settings = StageOneSettings(config, AppConfig.loadJobWithoutProperties(SkipArguments.Keys), model, sys.props.get)
  val blockedAlertThresholdMs = settings.alertThresholdMs
  val checkIntervalMs = config.getDuration("job.ordering.check-interval").toMillis
  val triggerIntervalMs = config.getDuration("job.ordering.trigger-interval").toMillis

  logger.info(s"Starting Transactional CDC Processing Application, job ${model.name}")
  logger.info(s"Kafka Bootstrap Servers: $kafkaBootstrapServers")
  logger.info(s"Checkpoint Location: $checkpointLocation")
  logger.info(s"Stream table: ${model.streamTable}")
  logger.info(s"Tracked tables: ${model.trackedTables.mkString(", ")}")
  logger.info(s"Blocked-transaction alert threshold: ${blockedAlertThresholdMs}ms, check interval: ${checkIntervalMs}ms, trigger interval: ${triggerIntervalMs}ms, " +
    s"abend after: ${settings.abendAfterMs.fold("off")(ms => s"${ms}ms")}")
  logger.info(s"Control topic: ${model.controlTopic}")

  // Per-source starting positions (new checkpoint only) and per-batch limits; validated before any query starts
  val sources: Seq[(String, String, KafkaSourceOptions.SourceOptions)] = settings.sources
  sources.foreach { case (key, topic, o) =>
    logger.info(s"Kafka source '$key' ($topic): startingOffsets=${o.startingOffsets}, " +
      s"maxOffsetsPerTrigger=${o.maxOffsetsPerTrigger.map(_.toString).getOrElse("none")}")
  }

  val droppedEvents = settings.droppedEvents
  logger.info(s"Dropped events: enabled=${droppedEvents.enabled}, table=${droppedEvents.tableName}, " +
    s"replay-detail=${if (droppedEvents.summarizeReplays) "summary" else "full"}")

  val spark = SparkSessionCreator.getSpark(config)
  spark.sparkContext.setLogLevel(config.getString("spark.log-level"))

  // Stops this application when the head transaction makes no progress (job.ordering.abend-after)
  val abendMonitor = new AbendMonitor(settings.abendAfterMs, model.entities.map(e => e.table -> e.topic).toMap,
    () => System.nanoTime() / 1000000L)
  spark.streams.addListener(QuerySupervisor.listener(abendMonitor))

  val query = new StageOneStartup(model.controlTopic, settings.skipRequest, new KafkaControlTopicClient(kafkaBootstrapServers))
    .run(() => checkTables(), () => startQuery())

  logger.info(s"Streaming query started. Writing to Delta Lake table: ${model.streamTable}" +
    (if (droppedEvents.enabled) s", dropped events to ${droppedEvents.tableName}" else " (dropped events: log only)"))
  logger.info("Waiting for data...")
  QuerySupervisor.await(query, abendMonitor, model.name, () => spark.stop())

  private def checkTables(): Unit = {
    CdcOutputSink.requireTableSchema(spark, model.streamTable, Schemas.streamSchema(model), model.name)
    CdcOutputSink.checkDroppedEventsTable(spark, droppedEvents)
  }

  private def startQuery(): StreamingQuery = {
    // One parsed stream per entity, tagged with its table, plus the markers. Messages without
    // xid/csn are not filtered here: the parser marks them RAW_DROP and the sequencer records them
    // as dropped.
    val entityEvents: Seq[Dataset[Row]] = model.entities.map { e =>
      CdcJsonParsing.parseDataChangeEvents(readKafkaStream(spark, e.name), e.table)
    }
    val txMetadataEvents = CdcJsonParsing.parseTransactionMetadata(readKafkaStream(spark, ModelResolver.MetadataSourceKey))
    // Operator requests are input like any other, so a rerun batch sees the same requests
    val controlRequests = CdcJsonParsing.parseControlRequests(readKafkaStream(spark, ModelResolver.ControlSourceKey))
    val allEvents = (entityEvents :+ txMetadataEvents :+ controlRequests).reduce(_ union _)

    // Assemble transactions and emit them in commit order (single global sequencer). The output
    // holds the emitted transactions and a record of every dropped input.
    val output: Dataset[SequencerOutput] = TransactionOrderingProcessor.orderTransactions(
      allEvents, model.trackedTables, blockedAlertThresholdMs, checkIntervalMs, droppedEvents.summarizeReplays,
      model.name)

    // Write stream records, then drop records, per micro-batch; both writes are idempotent per batch id.
    // The txnAppId prefix is the query id from the checkpoint, read once the query has started.
    @volatile var txnAppIdPrefix: String = null
    val sink = new CdcOutputSink(model, droppedEvents, () => {
      if (txnAppIdPrefix == null) txnAppIdPrefix = CdcOutputSink.queryIdFromCheckpoint(spark, checkpointLocation)
      txnAppIdPrefix
    }, abendMonitor.onStatus)
    val writeBatch: (Dataset[SequencerOutput], Long) => Unit = (batch, batchId) => sink.writeBatch(batch, batchId)

    // An explicit trigger is required: in processing-time mode, Spark 4.x's transformWithState
    // always requests another (no-data) batch, so the default trigger would run empty batches
    // back to back. With a fixed interval, idle batches run once per interval and drive the
    // blocked-transaction timer.
    output.writeStream
      .option("checkpointLocation", checkpointLocation)
      .outputMode(OutputMode.Append())
      .trigger(Trigger.ProcessingTime(triggerIntervalMs))
      .foreachBatch(writeBatch)
      .start()
  }

  private def readKafkaStream(spark: SparkSession, sourceKey: String): Dataset[Row] = {
    val (_, topic, options) = sources.find(_._1 == sourceKey).get
    spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", kafkaBootstrapServers)
      .option("subscribe", topic)
      .options(options.asMap)
      .option("failOnDataLoss", config.getString("kafka.fail-on-data-loss"))
      .load()
  }
}
