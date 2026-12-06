/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.technext.demos.txbuffering

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.spark.sql.streaming.{StreamingQuery, StreamingQueryListener}

/** Stage 1 stopped because the head transaction made no progress. The message says how to recover. */
final class BlockedTransactionException(message: String) extends RuntimeException(message)

object BlockedTransactionException {

  def apply(job: String, abend: Abend): BlockedTransactionException = {
    val head = abend.head
    val txKey = s"${head.xid}:${head.csn}"
    val tables = head.tables.asScala.toSeq
    val overfilled = tables.filter(t => t.received > t.expected).map(_.table)
    val seconds = abend.countedMs / 1000
    val recover =
      if (overfilled.nonEmpty)
        s"Waiting can't complete it: ${overfilled.mkString(", ")} has more events than its marker declares. " +
          "Find out why the marker and the data disagree before skipping it."
      else "To recover, republish the missing events and restart."
    new BlockedTransactionException(
      s"Stage 1 of job $job stopped: transaction $txKey made no progress for ${seconds / 60}m ${seconds % 60}s " +
        s"(${AbendAfter.Path}), with ${head.queuedBehind} transaction(s) queued behind it.\n" +
        s"Received/declared: ${tables.map(t => s"${t.table}: ${t.received}/${t.expected}").mkString(", ")}\n" +
        s"$recover\n" +
        "To skip it, which leaves the whole transaction out of this job's output and records it in " +
        s"dropped_events, restart with:\n  -D${SkipArguments.TransactionKey}=$txKey\n" +
        "See docs/BLOCKED-TRANSACTIONS.md.")
  }
}

/** Runs a started query until it ends, or until an [[AbendMonitor]] decides that stage 1 must stop. */
object QuerySupervisor {

  /** Passes each committed batch's progress to the monitor. */
  def listener(monitor: AbendMonitor): StreamingQueryListener = new StreamingQueryListener {
    override def onQueryStarted(e: StreamingQueryListener.QueryStartedEvent): Unit = ()
    override def onQueryTerminated(e: StreamingQueryListener.QueryTerminatedEvent): Unit = ()
    override def onQueryProgress(e: StreamingQueryListener.QueryProgressEvent): Unit =
      monitor.onProgress(e.progress.batchId, e.progress.sources.toSeq.map(s => (s.endOffset, s.latestOffset)))
  }

  /**
   * Waits for the query to end; its own failure is thrown unchanged. When the monitor decides to
   * stop, stops the query and then Spark (whose threads would keep the process alive), and throws
   * [[BlockedTransactionException]]. The query is never failed from inside a batch: that batch
   * would be rerun with the same input after every restart, and could never read a fix.
   */
  def await(query: StreamingQuery, monitor: AbendMonitor, job: String, stopSpark: () => Unit,
      pollMs: Long = 1000L): Unit =
    while (!query.awaitTermination(pollMs)) {
      monitor.decision.foreach { abend =>
        val blocked = BlockedTransactionException(job, abend)
        Seq(() => query.stop(), stopSpark).foreach { stop =>
          try stop() catch { case NonFatal(e) => blocked.addSuppressed(e) }
        }
        throw blocked
      }
    }
}
