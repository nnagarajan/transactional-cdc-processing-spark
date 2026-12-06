/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.technext.demos.txbuffering.processor

import java.{util => ju}

import scala.beans.BeanProperty
import scala.jdk.CollectionConverters._

import com.technext.demos.txbuffering.model.generic.{DataChangeEvent, DroppedEvent}

/**
 * A transaction the sequencer emitted, whole: its events in tracked-table order, then buffered
 * order, and the time it was emitted. The same for every job model, so the operator's output
 * (and checkpoint) never depends on one; the sink shapes it into stream records.
 */
class EmittedTransaction extends Serializable {
  @BeanProperty var xid: String = _
  @BeanProperty var csn: String = _
  @BeanProperty var processedTs: String = _
  @BeanProperty var events: ju.List[DataChangeEvent] = _
}

object EmittedTransaction {
  def apply(state: TransactionState, processedTs: String): EmittedTransaction = {
    val t = new EmittedTransaction()
    t.xid = state.xid
    t.csn = state.csn
    t.processedTs = processedTs
    t.events = new ju.ArrayList[DataChangeEvent](state.events.asJava)
    t
  }
}

/** A tracked table's received and declared event counts for a transaction. */
class TableProgress extends Serializable {
  @BeanProperty var table: String = _
  @BeanProperty var received: Int = 0
  @BeanProperty var expected: Int = 0
}

/**
 * The head of the emission queue after a sequencer step: the incomplete transaction that blocks
 * output, or nothing (a null `xid` and `csn`) when nothing is queued. Only the driver uses it, to
 * decide whether to stop stage 1; it is never written to a table.
 */
class HeadStatus extends Serializable {
  @BeanProperty var xid: String = _
  @BeanProperty var csn: String = _
  /** Counts per tracked table, in tracked order. */
  @BeanProperty var tables: ju.List[TableProgress] = new ju.ArrayList[TableProgress]()
  @BeanProperty var queuedBehind: Long = 0L

  def hasHead: Boolean = xid != null
}

object HeadStatus {
  def clear: HeadStatus = new HeadStatus()

  /** @param tables (table, received, expected) per tracked table */
  def apply(xid: String, csn: String, tables: Seq[(String, Int, Int)], queuedBehind: Long): HeadStatus = {
    val s = new HeadStatus()
    s.xid = xid
    s.csn = csn
    s.tables = new ju.ArrayList[TableProgress](tables.map { case (table, received, expected) =>
      val p = new TableProgress()
      p.table = table
      p.received = received
      p.expected = expected
      p
    }.asJava)
    s.queuedBehind = queuedBehind
    s
  }
}

/**
 * One output row of the sequencer: an emitted transaction, a record of a dropped input, or the
 * queue head's status (one per step). Encoders.bean can't encode a sealed trait, so this is a
 * wrapper with one non-null side.
 */
class SequencerOutput extends Serializable {
  @BeanProperty var kind: String = _
  @BeanProperty var transaction: EmittedTransaction = _
  @BeanProperty var dropped: DroppedEvent = _
  @BeanProperty var status: HeadStatus = _
}

object SequencerOutput {
  val TransactionKind = "TRANSACTION"
  val DroppedKind = "DROPPED"
  val StatusKind = "STATUS"

  def ofStatus(status: HeadStatus): SequencerOutput = {
    val s = new SequencerOutput()
    s.kind = StatusKind
    s.status = status
    s
  }

  def ofTransaction(t: EmittedTransaction): SequencerOutput = {
    val s = new SequencerOutput()
    s.kind = TransactionKind
    s.transaction = t
    s
  }

  def ofDropped(d: DroppedEvent): SequencerOutput = {
    val s = new SequencerOutput()
    s.kind = DroppedKind
    s.dropped = d
    s
  }
}
