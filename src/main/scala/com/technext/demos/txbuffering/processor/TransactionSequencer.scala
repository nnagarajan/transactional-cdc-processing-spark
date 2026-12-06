/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.technext.demos.txbuffering.processor

import java.math.BigDecimal

import scala.collection.mutable
import scala.jdk.CollectionConverters._

import org.apache.logging.log4j.scala.Logging

import com.technext.demos.txbuffering.model.generic.{DataChangeEvent, DroppedEvent, KafkaSource, TransactionMetadata}
import com.technext.demos.txbuffering.model.generic.DroppedEvent.Reason

/** One input row for the sequencer. */
sealed trait SequencerInput

/**
 * A transaction marker read from the metadata topic at the given Kafka partition and offset.
 * `index` is the marker's position within its Kafka message: one message carries several markers,
 * in commit order, when GoldenGate's GROUPTRANSOPS delivered several source transactions together.
 */
final case class MarkerInput(metadata: TransactionMetadata, partition: Int, offset: Long, index: Int = 0,
    topic: String = null) extends SequencerInput {
  def source: KafkaSource = KafkaSource(topic, partition, offset, index)
}

/** A CDC data event from one of the table topics, with where it was read from. */
final case class DataInput(event: DataChangeEvent, source: KafkaSource = KafkaSource.Unknown) extends SequencerInput

/**
 * A Kafka message that couldn't be used (not valid JSON, or no xid/csn). It never touches state:
 * the sequencer only records it as dropped.
 */
final case class RawDropInput(reason: String, rawValue: String, xid: String, csn: String, source: KafkaSource)
    extends SequencerInput

/** A message read from the job's control topic, not yet parsed (see [[SkipRequest]]). */
final case class ControlInput(json: String, source: KafkaSource) extends SequencerInput

/** The head-of-line transaction has blocked emission for longer than the configured threshold. */
final case class BlockedAlert(headTxKey: String, progress: String, queuedBehind: Long, blockedForMs: Long)

/**
 * Transactions emitted by one sequencer step, in emission order, plus any blocked alert, a record
 * of every input the step dropped, and the status of the queue head after the step.
 */
final case class SequencerResult(emitted: Seq[TransactionState], alert: Option[BlockedAlert],
    dropped: Seq[DroppedEvent] = Seq.empty, head: HeadStatus = HeadStatus.clear)

/**
 * Emits complete transactions strictly in the order their markers arrive on the
 * single-partition metadata topic, which is source commit order.
 *
 * Rules (C = highest CSN emitted so far, compared numerically):
 *  - A marker from a partition other than 0 fails processing.
 *  - A marker or data event is a replay, and is dropped, if its CSN is below C, or equal to C
 *    with an xid already emitted at C.
 *  - A marker for a transaction that already has one is a duplicate and is dropped.
 *  - Accepted markers are queued in Kafka offset order; data events of the tracked tables (the
 *    job model's source tables, named without schema) go into their transaction's buffer,
 *    deduplicated on `pos` per table. Events of other tables are dropped as UNKNOWN_TABLE, and a
 *    marker's counts for other tables are ignored.
 *  - A buffered transaction is a [[TransactionSummary]] plus one state entry per event, so
 *    accepting an event, checking completeness and detecting a duplicate cost the same whatever
 *    the transaction's size. Each event is written once and read once, on emission or removal.
 *  - After each step, transactions are emitted from the queue head while the head is complete.
 *    An incomplete head blocks everything behind it, and is never skipped automatically.
 *  - An operator can request that one transaction be skipped, through the control topic. After
 *    everything that can be emitted has been, a request is accepted only if its transaction is
 *    the incomplete head, nothing was emitted in this step, and the head has been blocked for at
 *    least the request's `minBlockedMs`. Otherwise it is rejected and logged, never kept for
 *    later. At most one transaction is skipped per step. Requests never fail processing.
 *  - A skipped transaction's marker and events are dropped as SKIPPED_BY_OPERATOR, emission
 *    continues behind it, and C doesn't change. Tracked-table events and markers that arrive for
 *    it later are dropped as LATE_FOR_SKIPPED_TRANSACTION. That is checked before replays, whose
 *    rows can be summarized without their images.
 *  - When C advances, buffers with a CSN below C are removed: they have no marker (a queued
 *    transaction never has a CSN below C), and any marker for them would now be dropped as a replay.
 *    This clears data that never gets a marker, such as history from before markers existed.
 */
class TransactionSequencer(store: SequencerStore, trackedTables: Seq[String], blockedAlertThresholdMs: Long,
    clock: () => Long, summarizeReplays: Boolean = false, jobName: String = "") extends Logging {

  private val tracked: Set[String] = trackedTables.toSet

  /** Applies a micro-batch of inputs, then emits whatever has become emittable. */
  def process(inputs: Iterator[SequencerInput]): SequencerResult = {
    val cursor = store.getCursor
    val dropped = mutable.ArrayBuffer[DroppedEvent]()
    val markers = mutable.ArrayBuffer[MarkerInput]()
    val controls = mutable.ArrayBuffer[ControlInput]()

    inputs.foreach {
      case m: MarkerInput =>
        if (m.partition != 0)
          throw new IllegalStateException(
            s"Transaction metadata topic must have exactly one partition, but a marker for " +
              s"${m.metadata.xid}:${m.metadata.csn} was read from partition ${m.partition}. " +
              "Recreate the topic with a single partition (see gg-configs/README.md).")
        markers += m
      case d: DataInput => acceptData(cursor, d, dropped)
      case c: ControlInput => controls += c
      case r: RawDropInput =>
        logger.warn(s"Dropping unusable message at ${r.source.topic}:${r.source.partition}:${r.source.offset} (${r.reason})")
        dropped += DroppedEvent.ofRawMessage(r.reason, r.rawValue, r.xid, r.csn, cursor.lastEmittedCsn, r.source)
    }

    // Kafka delivers one partition in offset order, but rows reach this task through a shuffle;
    // sort so queue order never depends on shuffle delivery order. Markers sharing a message
    // (GROUPTRANSOPS grouping) keep their order within it.
    markers.sortBy(m => (m.offset, m.index)).foreach(acceptMarker(cursor, _, dropped))

    val csnBefore = cursor.lastEmittedCsn
    val ready = emitReady(cursor)
    // A request can skip only a head that this step's input didn't complete
    val skipped = processControls(cursor, controls.toSeq, ready.nonEmpty, dropped)
    val emitted = if (skipped) emitReady(cursor) else ready // an accepted skip means ready was empty
    if (cursor.lastEmittedCsn != null && cursor.lastEmittedCsn != csnBefore) purgeBelow(cursor.lastEmittedCsn, dropped)
    val alert = trackBlocked(cursor, emitted.nonEmpty || skipped)
    store.putCursor(cursor)
    val head = headStatus(cursor)
    logWaiting(head)
    SequencerResult(emitted, alert, if (summarizeReplays) summarize(dropped.toSeq) else dropped.toSeq, head)
  }

  /** Re-evaluates emission and blocking with no new input (timer expiry). */
  def onTimer(): SequencerResult = process(Iterator.empty)

  /**
   * Accepts or rejects each control request, in Kafka order. Returns whether a transaction was
   * skipped. Decides only from state, the step's input and its clock, so a rerun decides the same.
   */
  private def processControls(cursor: Cursor, controls: Seq[ControlInput], emittedAny: Boolean,
      dropped: mutable.Buffer[DroppedEvent]): Boolean = {
    var skippedKey: Option[String] = None
    // Nulls (unknown positions) sort first; more than one partition is unexpected, but never an error
    val ordered = controls.sortBy(c => (Option(c.source.partition).map(_.intValue).getOrElse(-1),
      Option(c.source.offset).map(_.longValue).getOrElse(-1L)))
    ordered.foreach { c =>
      val at = s"${c.source.topic}:${c.source.partition}:${c.source.offset}"
      SkipRequest.parse(c.json, jobName) match {
        case SkipRequest.OtherJob => logger.debug(s"Ignoring a control request for another job at $at")
        case SkipRequest.Unusable(reason) =>
          logger.warn(s"Rejecting the control message at $at: it is unusable ($reason)")
          dropped += DroppedEvent.ofRawMessage(reason, c.json, null, null, cursor.lastEmittedCsn, c.source)
        case SkipRequest.Invalid(problem) =>
          logger.warn(s"Rejecting the control request at $at: $problem. Request: ${c.json}")
        case SkipRequest.Valid(request) =>
          rejection(cursor, request, emittedAny, skippedKey) match {
            case Some(why) => logger.warn(s"Rejecting the request at $at to skip ${request.txKey}: $why")
            case None =>
              skipHead(cursor, request, dropped)
              skippedKey = Some(request.txKey)
          }
      }
    }
    skippedKey.isDefined
  }

  /** Why a valid request can't be accepted, or None if it can. */
  private def rejection(cursor: Cursor, request: SkipRequest, emittedAny: Boolean,
      skippedInStep: Option[String]): Option[String] = {
    val head = if (cursor.queueDepth > 0) store.queueGet(cursor.nextSeqToEmit) else None
    val blockedFor = clock() - cursor.blockedSinceMs
    if (store.isSkipped(request.txKey)) Some("it was already skipped")
    else if (skippedInStep.isDefined) Some(s"${skippedInStep.get} was already skipped in this step")
    else if (isReplay(cursor, request.xid, request.csn))
      Some(s"it was already emitted, or is below the last emitted CSN ${cursor.lastEmittedCsn}")
    else if (!head.contains(request.txKey))
      Some(s"it is not the blocked head; ${head.fold("nothing is queued")(h => s"the head is $h")}")
    else if (emittedAny || cursor.blockedSinceMs < 0) Some("it only just became the blocked head")
    else if (blockedFor < request.minBlockedMs)
      Some(s"it has been blocked for ${blockedFor}ms, less than the required ${request.minBlockedMs}ms")
    else None
  }

  /** Drops the head transaction and everything buffered for it, and records that it was skipped. */
  private def skipHead(cursor: Cursor, request: SkipRequest, dropped: mutable.Buffer[DroppedEvent]): Unit = {
    val key = request.txKey
    val summary = store.getSummary(key).getOrElse(
      throw new IllegalStateException(s"Queued transaction $key has no buffer"))
    dropped += DroppedEvent.ofSkippedMarker(summary.getMetadata,
      TransactionCompletion.counts(summary.received, trackedTables), request.reason, cursor.lastEmittedCsn,
      summary.markerSource)
    removeTransaction(key, summary)(e =>
      dropped += DroppedEvent.ofEvent(e, Reason.SkippedByOperator, cursor.lastEmittedCsn, e.kafkaSource))
    store.queueRemove(cursor.nextSeqToEmit)
    cursor.nextSeqToEmit += 1
    store.putSkipped(key, clock())
    logger.warn(s"Skipped transaction $key at an operator's request" +
      s"${request.reason.fold("")(r => s" ($r)")}. Progress: ${summary.progress(trackedTables)}")
  }

  private def acceptMarker(cursor: Cursor, m: MarkerInput, dropped: mutable.Buffer[DroppedEvent]): Unit = {
    val md = m.metadata
    val key = TransactionSequencer.txKey(md.xid, md.csn)

    if (store.isSkipped(key)) {
      logger.info(s"Dropping marker $key at offset ${m.offset}: an operator skipped the transaction")
      dropped += DroppedEvent.ofMarker(md, Reason.LateForSkipped, cursor.lastEmittedCsn, m.source)
      return
    }

    if (isReplay(cursor, md.xid, md.csn)) {
      val reason = replayReason(cursor, md.csn)
      if (reason == Reason.ReplayBelowCursor)
        logger.warn(s"Dropping marker $key at offset ${m.offset}: CSN is below last emitted CSN " +
          s"${cursor.lastEmittedCsn}. Expected only after a replicat restart; otherwise markers are out of commit order.")
      else
        logger.info(s"Dropping replayed marker $key at offset ${m.offset}: already emitted")
      dropped += DroppedEvent.ofMarker(md, reason, cursor.lastEmittedCsn, m.source)
      return
    }

    val existing = store.getSummary(key)
    if (existing.exists(_.hasMarker)) {
      logger.info(s"Dropping duplicate marker $key at offset ${m.offset}")
      dropped += DroppedEvent.ofMarker(md, Reason.DuplicateMarker, cursor.lastEmittedCsn, m.source)
      return
    }

    val summary = existing.getOrElse(TransactionSummary(md.xid, md.csn))
    summary.acceptMarker(md, trackedTables, m.source)
    store.putSummary(key, summary)
    store.queuePut(cursor.nextSeqToAssign, key)
    cursor.nextSeqToAssign += 1

    if (existing.isEmpty)
      logger.info(s"Transaction $key arrived (marker). Expecting " +
        TransactionCompletion.counts(summary.expected, trackedTables).map { case (t, n) => s"$t: $n" }.mkString(", "))
    else
      logger.info(s"Marker arrived for $key: ${summary.eventCount} event(s) buffered, ${summary.remaining(trackedTables)}")
    logIfComplete(key, summary)
  }

  private def acceptData(cursor: Cursor, d: DataInput, dropped: mutable.Buffer[DroppedEvent]): Unit = {
    val e = d.event
    val key = TransactionSequencer.txKey(e.xid, e.csn)
    val table = e.tableName
    if (tracked.contains(table) && store.isSkipped(key)) {
      logger.info(s"Dropping event pos=${e.pos} of $table for $key: an operator skipped the transaction")
      dropped += DroppedEvent.ofEvent(e, Reason.LateForSkipped, cursor.lastEmittedCsn, d.source)
      return
    }
    if (isReplay(cursor, e.xid, e.csn)) {
      logger.debug(s"Dropping event pos=${e.pos} for already emitted transaction ${e.xid}:${e.csn}")
      dropped += DroppedEvent.ofEvent(e, replayReason(cursor, e.csn), cursor.lastEmittedCsn, d.source)
      return
    }
    if (!tracked.contains(table)) {
      logger.debug(s"Ignoring event pos=${e.pos} for $key: table ${e.table} is not tracked")
      dropped += DroppedEvent.ofEvent(e, Reason.UnknownTable, cursor.lastEmittedCsn, d.source)
    } else if (e.pos != null && store.positionExists(key, table, e.pos)) {
      // A null pos is never a duplicate: such events are always buffered and counted.
      logger.debug(s"Ignoring duplicate event pos=${e.pos} for $key")
      dropped += DroppedEvent.ofEvent(e, Reason.DuplicateEvent, cursor.lastEmittedCsn, d.source)
    } else {
      val existing = store.getSummary(key)
      val summary = existing.getOrElse(TransactionSummary(e.xid, e.csn))
      val index = summary.recordEvent(table)
      e.readFrom(d.source)
      store.putEvent(key, index, e)
      if (e.pos != null) store.putPosition(key, table, e.pos, index)
      store.putSummary(key, summary)

      if (existing.isEmpty) logger.info(s"Transaction $key arrived (event); its marker hasn't arrived yet")
      logger.info(s"Buffered $table pos=${e.pos} for $key: ${summary.eventCount} event(s) buffered, " +
        (if (summary.hasMarker) summary.remaining(trackedTables).toString
        else "remaining unknown until its marker arrives"))
      logIfComplete(key, summary)
    }
  }

  /**
   * Logs that a transaction is complete. Called after each accepted input, so it's logged once:
   * every further event would take a table above its declared count, for good.
   */
  private def logIfComplete(key: String, summary: TransactionSummary): Unit =
    if (logger.delegate.isInfoEnabled && summary.countsMatch(trackedTables))
      logger.info(s"Transaction $key is complete: ${summary.eventCount} event(s). " +
        s"Progress: ${summary.progress(trackedTables)}")

  /** Logs what the incomplete head of the queue still needs, from the status the step already built. */
  private def logWaiting(head: HeadStatus): Unit =
    if (head.hasHead)
      logger.info(s"Waiting on ${TransactionSequencer.txKey(head.xid, head.csn)}: " +
        s"${Remaining(head.tables.asScala.toSeq.map(t => (t.table, t.received, t.expected)))}; " +
        s"${head.queuedBehind} transaction(s) queued behind it")

  private def emitReady(cursor: Cursor): Seq[TransactionState] = {
    val out = mutable.ArrayBuffer[TransactionState]()
    var blocked = false
    while (!blocked && cursor.queueDepth > 0) {
      val seq = cursor.nextSeqToEmit
      val key = store.queueGet(seq).getOrElse(
        throw new IllegalStateException(s"Emission queue is missing sequence $seq"))
      val summary = store.getSummary(key).getOrElse(
        throw new IllegalStateException(s"Queued transaction $key has no buffer"))

      if (summary.isComplete(trackedTables)) {
        val state = new TransactionState(trackedTables)
        state.xid = summary.xid
        state.csn = summary.csn
        state.setMetadata(summary.getMetadata)
        removeTransaction(key, summary)(state.appendAccepted)
        out += state
        store.queueRemove(seq)
        cursor.nextSeqToEmit += 1
        recordEmitted(cursor, summary.xid, summary.csn)
      } else blocked = true
    }
    out.toSeq
  }

  /**
   * Removes buffers whose CSN is below `bound`, at most [[TransactionSequencer.MaxPurgePerStep]]
   * per step; the rest go in later steps where the cursor advances. Keys are collected first and
   * removed after the scan, so nothing is removed while the state iterator is open.
   */
  private def purgeBelow(bound: String, dropped: mutable.Buffer[DroppedEvent]): Unit = {
    val limit = new BigDecimal(bound)
    val toRemove = store.summaryKeys
      .filter(k => TransactionSequencer.csnOf(k).exists(_.compareTo(limit) < 0))
      .take(TransactionSequencer.MaxPurgePerStep)
      .toVector
    if (toRemove.nonEmpty) {
      toRemove.foreach { key =>
        store.getSummary(key).foreach { s =>
          dropped += DroppedEvent.ofPurgedBuffer(s.xid, s.csn,
            TransactionCompletion.counts(s.received, trackedTables), bound)
          removeTransaction(key, s)(_ => ())
        }
      }
      logger.info(s"Removed ${toRemove.size} buffered transaction(s) without a marker below CSN $bound" +
        (if (toRemove.size == TransactionSequencer.MaxPurgePerStep) "; more may remain for later steps" else ""))
    }
  }

  /**
   * Reads each of a transaction's buffered events once, in buffered order, passes it to `f`, and
   * removes it with its position entry; then removes the summary. The only way buffered entries
   * leave state, so emission and purge can't leave orphans behind.
   */
  private def removeTransaction(key: String, summary: TransactionSummary)(f: DataChangeEvent => Unit): Unit = {
    var i = 0
    while (i < summary.eventCount) {
      val e = store.getEvent(key, i).getOrElse(
        throw new IllegalStateException(s"Transaction $key is missing buffered event $i of ${summary.eventCount}"))
      f(e)
      store.removeEvent(key, i)
      if (e.pos != null) store.removePosition(key, e.tableName, e.pos)
      i += 1
    }
    store.removeSummary(key)
  }

  private def headStatus(cursor: Cursor): HeadStatus =
    if (cursor.queueDepth == 0) HeadStatus.clear
    else {
      val key = store.queueGet(cursor.nextSeqToEmit).get
      val summary = store.getSummary(key).get
      val tables = trackedTables.map(t =>
        (t, TransactionCompletion.count(summary.received, t), TransactionCompletion.count(summary.expected, t)))
      HeadStatus(summary.xid, summary.csn, tables, cursor.queueDepth - 1)
    }

  private def trackBlocked(cursor: Cursor, emittedAny: Boolean): Option[BlockedAlert] = {
    if (emittedAny || cursor.queueDepth == 0) {
      cursor.blockedSinceMs = -1L
      return None
    }
    val now = clock()
    if (cursor.blockedSinceMs < 0) cursor.blockedSinceMs = now
    val blockedFor = now - cursor.blockedSinceMs
    if (blockedFor <= blockedAlertThresholdMs) return None

    val headKey = store.queueGet(cursor.nextSeqToEmit).get
    val progress = store.getSummary(headKey).map(_.progress(trackedTables)).getOrElse("unknown")
    val alert = BlockedAlert(headKey, progress, cursor.queueDepth - 1, blockedFor)
    logger.error(s"Transaction $headKey has blocked emission for ${blockedFor / 1000}s; " +
      s"${alert.queuedBehind} transaction(s) queued behind it. Progress: $progress")
    Some(alert)
  }

  private def recordEmitted(cursor: Cursor, xid: String, csn: String): Unit =
    if (cursor.lastEmittedCsn == null || compareCsn(csn, cursor.lastEmittedCsn) > 0) {
      cursor.lastEmittedCsn = csn
      cursor.emittedAtLastCsn = new java.util.ArrayList[String]()
      cursor.emittedAtLastCsn.add(xid)
    } else cursor.emittedAtLastCsn.add(xid)

  /**
   * Folds replayed items of one transaction (same xid, csn, reason and kind) into one row whose
   * `droppedCount` is the number folded. The row keeps the first item's Kafka coordinates; fields
   * describing one item (pos, images, marker counts) are cleared. Other reasons are kept as they are.
   */
  private def summarize(dropped: Seq[DroppedEvent]): Seq[DroppedEvent] = {
    val (replays, others) = dropped.partition(d => Reason.isReplay(d.reason))
    val folded = replays
      .groupBy(d => (d.xid, d.csn, d.reason, d.itemKind))
      .values
      .map { group =>
        val row = new DroppedEvent()
        val first = group.head
        row.itemKind = first.itemKind
        row.reason = first.reason
        row.lastEmittedCsn = first.lastEmittedCsn
        row.xid = first.xid
        row.csn = first.csn
        row.kafkaTopic = first.kafkaTopic
        row.kafkaPartition = first.kafkaPartition
        row.kafkaOffset = first.kafkaOffset
        row.markerIndex = first.markerIndex
        row.droppedCount = group.size
        row
      }
    others ++ folded.toSeq.sortBy(d => (d.csn, d.xid))
  }

  /** Why a replayed item is dropped: below the cursor, or at it for an xid already emitted. */
  private def replayReason(cursor: Cursor, csn: String): String =
    if (compareCsn(csn, cursor.lastEmittedCsn) < 0) Reason.ReplayBelowCursor else Reason.ReplayAlreadyEmitted

  private def isReplay(cursor: Cursor, xid: String, csn: String): Boolean =
    cursor.lastEmittedCsn != null && {
      val cmp = compareCsn(csn, cursor.lastEmittedCsn)
      cmp < 0 || (cmp == 0 && cursor.emittedAtLastCsn.contains(xid))
    }

  private def compareCsn(a: String, b: String): Int = new BigDecimal(a).compareTo(new BigDecimal(b))
}

object TransactionSequencer {
  /** Most buffers removed by one purge, bounding memory and batch time. */
  val MaxPurgePerStep = 100000

  def txKey(xid: String, csn: String): String = s"$xid:$csn"

  /** State key of a transaction's buffered event at `index` (0-based, in buffered order). */
  def eventKey(txKey: String, index: Int): String = s"$txKey#$index"

  /** State key recording that a transaction has buffered `pos` for `table` (name without schema). */
  def positionKey(txKey: String, table: String, pos: String): String = s"$txKey|$table|$pos"

  /** The CSN part of a buffer key (text after the last ':'), or None if it isn't a number. */
  def csnOf(txKey: String): Option[BigDecimal] = {
    val i = txKey.lastIndexOf(':')
    if (i < 0) None else scala.util.Try(new BigDecimal(txKey.substring(i + 1))).toOption
  }
}
