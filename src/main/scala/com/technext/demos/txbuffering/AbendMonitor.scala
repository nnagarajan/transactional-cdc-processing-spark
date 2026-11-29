/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.technext.demos.txbuffering

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.Try

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.logging.log4j.scala.Logging

import com.technext.demos.txbuffering.processor.HeadStatus

/** Whether a Kafka topic had messages left to read when a batch was planned. */
sealed trait Backlog
object Backlog {
  case object CaughtUp extends Backlog
  case object Behind extends Backlog
  /** The query's progress doesn't say. */
  case object Unknown extends Backlog

  private val mapper = new ObjectMapper()

  /**
   * The backlog of `topic`, from the (`endOffset`, `latestOffset`) JSON of every source in a
   * progress report, each `{"<topic>":{"<partition>":<offset>}}`. Sources are matched by topic name.
   */
  def of(topic: String, sources: Seq[(String, String)]): Backlog = {
    val states = sources.map { case (end, latest) => (offsets(end, topic), offsets(latest, topic)) }.collect {
      case (Some(end), Some(latest)) =>
        if (end.keySet.diff(latest.keySet).nonEmpty) Unknown
        else if (latest.forall { case (partition, offset) => end.get(partition).exists(_ >= offset) }) CaughtUp
        else Behind
      case (Some(_), None) | (None, Some(_)) => Unknown
    }
    if (states.isEmpty || states.contains(Unknown)) Unknown
    else if (states.contains(Behind)) Behind
    else CaughtUp
  }

  /** A topic's offset per partition, or None if `json` is missing, malformed or doesn't hold the topic. */
  private def offsets(json: String, topic: String): Option[Map[String, Long]] =
    Try(Option(json).map(mapper.readTree)).toOption.flatten
      .flatMap(n => Option(n.get(topic))).filter(n => n.isObject && !n.isEmpty)
      .map(_.properties().asScala.map(e => e.getKey -> e.getValue).toMap)
      .filter(_.values.forall(_.isIntegralNumber))
      .map(_.map { case (partition, offset) => partition -> offset.asLong })
}

/** The decision to stop stage 1: the blocked head, and how long it counted toward the limit. */
final case class Abend(head: HeadStatus, countedMs: Long)

/**
 * Decides when stage 1 must stop because the head transaction makes no progress. Used only on the
 * driver, with no effect on state: it starts from zero on every start, and reruns don't depend on it.
 *
 * Time between two consecutive progress reports counts when the head and its received counts are
 * unchanged, and neither report shows that a missing event may still be unread. Otherwise the time
 * counted so far is kept. A new head, or any change to its counts, starts again from zero.
 *
 * @param abendAfterMs  the limit, or None to never stop
 * @param topicsByTable each tracked table's Kafka topic
 * @param clockMs       a monotonic clock
 */
final class AbendMonitor(abendAfterMs: Option[Long], topicsByTable: Map[String, String], clockMs: () => Long)
    extends Logging {

  /** Statuses of batches whose progress hasn't been reported, so which may not have committed. */
  private val pending = mutable.Map[Long, HeadStatus]()
  private var head: HeadStatus = HeadStatus.clear
  private var countedMs = 0L
  private var lastReportMs = 0L
  private var lastReportCounts = false
  private var warnedUnknown = false
  @volatile private var abend: Option[Abend] = None

  /** The decision to stop, once made. */
  def decision: Option[Abend] = abend

  /** Records a batch's status. It is used only once the batch's progress is reported. */
  def onStatus(batchId: Long, status: HeadStatus): Unit = synchronized { pending(batchId) = status }

  /**
   * Handles the progress report of a committed batch.
   *
   * @param sources the (`endOffset`, `latestOffset`) of each source
   */
  def onProgress(batchId: Long, sources: Seq[(String, String)]): Unit = synchronized {
    // A batch in which no step ran has no status: the head is unchanged
    val ready = pending.keys.filter(_ <= batchId).toSeq.sorted
    val status = ready.lastOption.map(pending).getOrElse(head)
    ready.foreach(pending.remove)

    val now = clockMs()
    val sameHead = status.hasHead && head.hasHead && status.xid == head.xid && status.csn == head.csn
    if (!sameHead) warnedUnknown = false
    val unchanged = sameHead && received(status) == received(head)
    head = status
    val counts = status.hasHead && canCount(status, sources)
    if (!unchanged) countedMs = 0L
    else if (counts && lastReportCounts) countedMs += now - lastReportMs
    lastReportMs = now
    lastReportCounts = counts

    if (abend.isEmpty && status.hasHead && abendAfterMs.exists(countedMs >= _)) abend = Some(Abend(status, countedMs))
  }

  private def received(s: HeadStatus): Seq[(String, Int)] = s.tables.asScala.toSeq.map(t => t.table -> t.received)

  /** Whether no event the head is missing can still be unread. */
  private def canCount(status: HeadStatus, sources: Seq[(String, String)]): Boolean = {
    val tables = status.tables.asScala.toSeq
    if (tables.exists(t => t.received > t.expected)) true // no event can complete it
    else {
      val backlogs = tables.filter(t => t.received < t.expected).map { t =>
        val topic = topicsByTable.get(t.table)
        topic.getOrElse(t.table) -> topic.fold[Backlog](Backlog.Unknown)(Backlog.of(_, sources))
      }
      val unknown = backlogs.collect { case (topic, Backlog.Unknown) => topic }.distinct
      if (unknown.nonEmpty && !warnedUnknown) {
        warnedUnknown = true
        logger.warn(s"Can't tell whether ${unknown.mkString(", ")} has unread messages, so time blocked on " +
          s"${status.xid}:${status.csn} doesn't count toward ${AbendAfter.Path}")
      }
      backlogs.forall(_._2 == Backlog.CaughtUp)
    }
  }
}
