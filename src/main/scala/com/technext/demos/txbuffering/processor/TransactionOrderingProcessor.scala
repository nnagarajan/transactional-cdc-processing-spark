/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.technext.demos.txbuffering.processor

import java.time.Instant

import org.apache.logging.log4j.scala.Logger
import org.apache.spark.sql.{DataFrame, Dataset, Encoder, Encoders, Row}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.streaming.{ExpiredTimerInfo, MapState, OutputMode, StatefulProcessor, TimeMode, TimerValues, TTLConfig, ValueState}

import com.technext.demos.txbuffering.model.generic.{DataChangeEvent, DroppedEvent}

/**
 * Spark adapter for [[TransactionSequencer]]. All rows share one key, so this processor sees
 * every in-flight transaction and can emit them in commit order.
 *
 * State: a summary per buffered transaction (`transactions`), each buffered event once (`events`), the
 * buffered `(table, pos)` pairs for duplicate detection (`positions`), an emission queue keyed by
 * sequence number (`queue`), and a cursor. Every read and write touches one small entry, so a
 * large transaction costs time linear in its size.
 *
 * A single processing-time timer is kept registered while transactions are queued, so a
 * blocked head is re-checked and alerted on even when no new input arrives.
 */
class TransactionOrderingProcessor(trackedTables: Seq[String], blockedAlertThresholdMs: Long, checkIntervalMs: Long,
    summarizeReplays: Boolean = false, jobName: String = "") extends StatefulProcessor[String, Row, SequencerOutput] {

  @transient private var txs: MapState[String, TransactionSummary] = _
  @transient private var events: MapState[String, DataChangeEvent] = _
  @transient private var positions: MapState[String, Long] = _
  @transient private var queue: MapState[Long, String] = _
  @transient private var skipped: MapState[String, Long] = _
  @transient private var cursor: ValueState[Cursor] = _

  override def init(outputMode: OutputMode, timeMode: TimeMode): Unit = {
    val handle = getHandle
    txs = handle.getMapState("transactions", Encoders.STRING, Encoders.bean(classOf[TransactionSummary]), TTLConfig.NONE)
    events = handle.getMapState("events", Encoders.STRING, Encoders.bean(classOf[DataChangeEvent]), TTLConfig.NONE)
    positions = handle.getMapState("positions", Encoders.STRING, Encoders.scalaLong, TTLConfig.NONE)
    queue = handle.getMapState("queue", Encoders.scalaLong, Encoders.STRING, TTLConfig.NONE)
    skipped = handle.getMapState("skipped", Encoders.STRING, Encoders.scalaLong, TTLConfig.NONE)
    cursor = handle.getValueState("cursor", Encoders.bean(classOf[Cursor]), TTLConfig.NONE)
  }

  override def handleInputRows(key: String, rows: Iterator[Row], timerValues: TimerValues): Iterator[SequencerOutput] =
    step(timerValues, expiredTimerMs = -1L)(_.process(rows.map(CdcRows.toSequencerInput)))

  override def handleExpiredTimer(key: String, timerValues: TimerValues, expiredTimerInfo: ExpiredTimerInfo): Iterator[SequencerOutput] =
    step(timerValues, expiredTimerInfo.getExpiryTimeInMs())(_.onTimer())

  private def step(timerValues: TimerValues, expiredTimerMs: Long)(
      run: TransactionSequencer => SequencerResult): Iterator[SequencerOutput] = {
    val now = timerValues.getCurrentProcessingTimeInMs()
    val store = new StateHandleStore
    val result = run(new TransactionSequencer(store, trackedTables, blockedAlertThresholdMs, () => now, summarizeReplays, jobName))

    result.emitted.foreach(s =>
      TransactionOrderingProcessor.log.info(s"Emitting transaction ${s.xid}:${s.csn}. Progress: ${s.progress}"))

    rescheduleTimer(store.getCursor, store, now, expiredTimerMs)
    val processedTs = Instant.now().toString
    result.emitted.iterator.map(s => SequencerOutput.ofTransaction(EmittedTransaction(s, processedTs))) ++
      result.dropped.iterator.map(SequencerOutput.ofDropped) ++ Iterator.single(SequencerOutput.ofStatus(result.head))
  }

  /** Keeps exactly one timer registered while the queue is non-empty, none otherwise. */
  private def rescheduleTimer(c: Cursor, store: StateHandleStore, now: Long, expiredTimerMs: Long): Unit = {
    if (c.timerMs >= 0 && c.timerMs != expiredTimerMs) getHandle.deleteTimer(c.timerMs)
    if (c.queueDepth > 0) {
      c.timerMs = now + checkIntervalMs
      getHandle.registerTimer(c.timerMs)
    } else c.timerMs = -1L
    store.putCursor(c)
  }

  /** [[SequencerStore]] over this processor's state handles. */
  private class StateHandleStore extends SequencerStore {
    import TransactionSequencer.{eventKey, positionKey}

    override def getSummary(txKey: String): Option[TransactionSummary] = Option(txs.getValue(txKey))
    override def putSummary(txKey: String, summary: TransactionSummary): Unit = txs.updateValue(txKey, summary)
    override def removeSummary(txKey: String): Unit = txs.removeKey(txKey)
    override def summaryKeys: Iterator[String] = txs.keys()

    override def getEvent(txKey: String, index: Int): Option[DataChangeEvent] =
      Option(events.getValue(eventKey(txKey, index)))
    override def putEvent(txKey: String, index: Int, event: DataChangeEvent): Unit =
      events.updateValue(eventKey(txKey, index), event)
    override def removeEvent(txKey: String, index: Int): Unit = events.removeKey(eventKey(txKey, index))

    override def positionExists(txKey: String, table: String, pos: String): Boolean =
      positions.containsKey(positionKey(txKey, table, pos))
    override def putPosition(txKey: String, table: String, pos: String, index: Int): Unit =
      positions.updateValue(positionKey(txKey, table, pos), index.toLong)
    override def removePosition(txKey: String, table: String, pos: String): Unit =
      positions.removeKey(positionKey(txKey, table, pos))

    override def queueGet(seq: Long): Option[String] =
      if (queue.containsKey(seq)) Some(queue.getValue(seq)) else None
    override def queuePut(seq: Long, txKey: String): Unit = queue.updateValue(seq, txKey)
    override def queueRemove(seq: Long): Unit = queue.removeKey(seq)

    override def isSkipped(txKey: String): Boolean = skipped.containsKey(txKey)
    override def putSkipped(txKey: String, skippedAtMs: Long): Unit = skipped.updateValue(txKey, skippedAtMs)

    override def getCursor: Cursor = if (cursor.exists()) cursor.get() else new Cursor()
    override def putCursor(c: Cursor): Unit = cursor.update(c)
  }
}

object TransactionOrderingProcessor {

  private val log: Logger = Logger(classOf[TransactionOrderingProcessor])

  /** Grouping key shared by every row: the sequencer needs a global view. */
  val GlobalKey = "all"

  private val RocksDbProvider = "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"

  /**
   * Applies commit-order transaction assembly to the unioned CDC stream.
   * Also sets the RocksDB state store provider, which transformWithState requires,
   * so it holds on the spark-submit path as well as the dev path. Only control requests that name
   * `jobName` are acted on.
   */
  def orderTransactions(allEvents: Dataset[Row], trackedTables: Seq[String], blockedAlertThresholdMs: Long,
      checkIntervalMs: Long, summarizeReplays: Boolean = false, jobName: String = ""): Dataset[SequencerOutput] = {
    allEvents.sparkSession.conf.set("spark.sql.streaming.stateStore.providerClass", RocksDbProvider)

    implicit val keyEncoder: Encoder[String] = Encoders.STRING
    implicit val outputEncoder: Encoder[SequencerOutput] = Encoders.bean(classOf[SequencerOutput])

    // Spark 4.0 exposes the Scala transformWithState API only on the classic (non-Connect)
    // implementation; the base KeyValueGroupedDataset declares it private[sql].
    val grouped = allEvents.groupByKey((_: Row) => GlobalKey) match {
      case classicGrouped: org.apache.spark.sql.classic.KeyValueGroupedDataset[String @unchecked, Row @unchecked] =>
        classicGrouped
      case other =>
        throw new UnsupportedOperationException(
          s"transformWithState requires a classic Spark session, got ${other.getClass.getName}")
    }
    grouped
      .transformWithState(
        new TransactionOrderingProcessor(trackedTables, blockedAlertThresholdMs, checkIntervalMs, summarizeReplays, jobName),
        TimeMode.ProcessingTime(),
        OutputMode.Append())
  }

  /** The emitted transactions of a sequencer output (streaming or batch): xid, csn, processedTs, events. */
  def transactionsOf(output: Dataset[SequencerOutput]): DataFrame =
    output.filter(col("kind") === SequencerOutput.TransactionKind).select("transaction.*")

  /** The queue head's status after each step of a sequencer output (streaming or batch). */
  def statusOf(output: Dataset[SequencerOutput]): Dataset[HeadStatus] =
    output.filter(col("kind") === SequencerOutput.StatusKind).select("status.*")
      .as(Encoders.bean(classOf[HeadStatus]))

  /** The drop records of a sequencer output (streaming or batch). */
  def droppedOf(output: Dataset[SequencerOutput]): Dataset[DroppedEvent] =
    output.filter(col("kind") === SequencerOutput.DroppedKind).select("dropped.*")
      .as(Encoders.bean(classOf[DroppedEvent]))
}
