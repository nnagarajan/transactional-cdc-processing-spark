package com.technext.demos.txbuffering.processor

import org.apache.logging.log4j.Level
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test

import com.technext.demos.txbuffering.LogCapture
import com.technext.demos.txbuffering.model.generic.{DroppedEvent, KafkaSource}
import com.technext.demos.txbuffering.model.generic.DroppedEvent.{ItemKind, Reason}
import com.technext.demos.txbuffering.model.generic.DataCollectionCount
import com.technext.demos.txbuffering.processor.Fixtures._

class TransactionSequencerTest {

  private val ThresholdMs = 10 * 60 * 1000L

  private var nowMs = 0L
  private val store = new InMemorySequencerStore
  private val seq = new TransactionSequencer(store, OrdersTables, ThresholdMs, () => nowMs)

  private var nextOffset = 0L

  private def mk(xid: String, csn: String, lineItems: Int, partition: Int = 0, offset: Long = -1): MarkerInput = {
    val off = if (offset >= 0) offset else { nextOffset += 1; nextOffset }
    MarkerInput(marker(xid, csn, lineItems = lineItems), partition, off)
  }

  private def li(xid: String, csn: String, pos: String): DataInput =
    DataInput(lineItem(xid, csn, pos, lineItemId = pos.hashCode))

  private def run(inputs: SequencerInput*): SequencerResult = seq.process(inputs.iterator)

  private def keys(r: SequencerResult): Seq[String] = r.emitted.map(s => s"${s.xid}:${s.csn}")

  // ---- markers (3.2) ----

  @Test
  def markerFromOtherPartitionFails(): Unit = {
    val e = assertThrows(classOf[IllegalStateException], () => { run(mk("a", "100", 0, partition = 1)); () })
    assertThat(e.getMessage).contains("exactly one partition")
  }

  @Test
  def markersAreQueuedInOffsetOrderNotArrivalOrder(): Unit = {
    // Both complete in one batch, delivered out of offset order.
    val r = run(mk("b", "200", 0, offset = 2), mk("a", "100", 0, offset = 1))

    assertThat(keys(r).toArray).containsExactly("a:100", "b:200")
  }

  @Test
  def markersSharingAMessageKeepTheirOrderWithinIt(): Unit = {
    // GROUPTRANSOPS: one Kafka message (offset 5) carries three markers in commit order,
    // between single-marker messages at offsets 4 and 6. Rows arrive shuffled.
    def at(xid: String, csn: String, offset: Long, index: Int) =
      MarkerInput(marker(xid, csn, lineItems = 1), 0, offset, index)
    val r1 = run(
      at("g3", "700", 5, 2), at("after", "800", 6, 0), at("g1", "500", 5, 0),
      at("before", "400", 4, 0), at("g2", "600", 5, 1))

    assertThat(r1.emitted.toArray).isEmpty()

    // Complete them in reverse order: nothing is emitted until the head ("before") completes.
    val r2 = run(li("after", "800", "p8"), li("g3", "700", "p7"), li("g2", "600", "p6"), li("g1", "500", "p5"))
    assertThat(r2.emitted.toArray).isEmpty()

    val r3 = run(li("before", "400", "p4"))
    assertThat(keys(r3).toArray).containsExactly("before:400", "g1:500", "g2:600", "g3:700", "after:800")
  }

  @Test
  def duplicateMarkerWhileBufferedIsIgnored(): Unit = {
    run(mk("a", "100", 2), li("a", "100", "p1"))
    run(mk("a", "100", 2))

    assertThat(store.getCursor.queueDepth).isEqualTo(1L)
    assertThat(keys(run(li("a", "100", "p2"))).toArray).containsExactly("a:100")
    assertThat(store.getCursor.queueDepth).isEqualTo(0L)
  }

  @Test
  def duplicateMarkerAfterEmissionIsIgnored(): Unit = {
    run(mk("a", "100", 1), li("a", "100", "p1"))

    val r = run(mk("a", "100", 1))

    assertThat(r.emitted.isEmpty).isTrue
    assertThat(store.buffers.isEmpty).isTrue
    assertThat(store.getCursor.queueDepth).isEqualTo(0L)
  }

  @Test
  def markerBelowLastEmittedCsnIsDropped(): Unit = {
    run(mk("b", "200", 0))

    run(mk("a", "100", 0))

    assertThat(store.buffers.isEmpty).isTrue
    assertThat(store.getCursor.queueDepth).isEqualTo(0L)
  }

  @Test
  def twoTransactionsAtTheSameCsnAreSeparate(): Unit = {
    val r = run(mk("a", "500", 1), mk("b", "500", 1), li("a", "500", "p1"), li("b", "500", "p2"))

    assertThat(keys(r).toArray).containsExactly("a:500", "b:500")
    assertThat(r.emitted.map(_.eventsOf("ORDER_LINE_ITEMS").size).toArray).containsExactly(1, 1)
  }

  @Test
  def secondTransactionAtSameCsnIsAcceptedAfterFirstEmitted(): Unit = {
    assertThat(keys(run(mk("a", "500", 0))).toArray).containsExactly("a:500")

    assertThat(keys(run(mk("b", "500", 1), li("b", "500", "p1"))).toArray).containsExactly("b:500")
  }

  @Test
  def csnComparedNumerically(): Unit = {
    run(mk("a", "99", 0))

    assertThat(keys(run(mk("b", "100", 0))).toArray).containsExactly("b:100")
  }

  // ---- data events (3.3) ----

  @Test
  def dataBeforeMarkerIsBufferedButNotQueued(): Unit = {
    val r = run(li("a", "100", "p1"))

    assertThat(r.emitted.isEmpty).isTrue
    assertThat(store.buffers.contains("a:100")).isTrue
    assertThat(store.getCursor.queueDepth).isEqualTo(0L)

    assertThat(keys(run(mk("a", "100", 1))).toArray).containsExactly("a:100")
  }

  @Test
  def replayedDataAfterEmissionCreatesNoBuffer(): Unit = {
    run(mk("a", "100", 1), li("a", "100", "p1"))

    run(li("a", "100", "p1"))

    assertThat(store.buffers.isEmpty).isTrue
  }

  @Test
  def dataForLowerCsnThanEmittedIsDropped(): Unit = {
    run(mk("b", "200", 0))

    run(li("a", "100", "p1"))

    assertThat(store.buffers.isEmpty).isTrue
  }

  // ---- emission walk (3.4) ----

  @Test
  def laterTransactionIsHeldUntilEarlierCompletes(): Unit = {
    val r1 = run(mk("t1", "100", 2), mk("t2", "200", 1), li("t2", "200", "p9"), li("t1", "100", "p1"))
    assertThat(r1.emitted.isEmpty).isTrue

    val r2 = run(li("t1", "100", "p2"))
    assertThat(keys(r2).toArray).containsExactly("t1:100", "t2:200")
  }

  @Test
  def severalCompleteTransactionsEmitInOneStepInQueueOrder(): Unit = {
    val r = run(mk("t1", "100", 1), mk("t2", "200", 1), mk("t3", "300", 1),
      li("t3", "300", "p3"), li("t1", "100", "p1"), li("t2", "200", "p2"))

    assertThat(keys(r).toArray).containsExactly("t1:100", "t2:200", "t3:300")
  }

  @Test
  def incompleteHeadBlocksEverythingBehindIt(): Unit = {
    run(mk("t1", "100", 1), mk("t2", "200", 0), mk("t3", "300", 0))

    assertThat(run().emitted.isEmpty).isTrue
    assertThat(store.getCursor.queueDepth).isEqualTo(3L)
    assertThat(store.buffers.keySet.toSeq.sorted.toArray).containsExactly("t1:100", "t2:200", "t3:300")
  }

  // ---- blocked tracking (3.5) ----

  @Test
  def noAlertBeforeThreshold(): Unit = {
    run(mk("t1", "100", 1), mk("t2", "200", 0))
    nowMs += ThresholdMs

    assertThat(seq.onTimer().alert.isEmpty).isTrue
  }

  @Test
  def alertAfterThresholdWithNoNewInput(): Unit = {
    run(mk("t1", "100", 2), mk("t2", "200", 0), li("t1", "100", "p1"))
    nowMs += 11 * 60 * 1000L

    val alert = seq.onTimer().alert

    assertThat(alert.isDefined).isTrue
    assertThat(alert.get.headTxKey).isEqualTo("t1:100")
    assertThat(alert.get.queuedBehind).isEqualTo(1L)
    assertThat(alert.get.progress).isEqualTo("ORDERS: 0/0, ORDER_DETAILS: 0/0, ORDER_LINE_ITEMS: 1/2")
  }

  @Test
  def blockedMeasurementResetsAfterHeadEmits(): Unit = {
    run(mk("t1", "100", 1), mk("t2", "200", 1))
    nowMs += 11 * 60 * 1000L
    assertThat(seq.onTimer().alert.isDefined).isTrue

    run(li("t1", "100", "p1"))
    assertThat(store.getCursor.blockedSinceMs).isEqualTo(-1L)

    nowMs += 1000L
    assertThat(seq.onTimer().alert.isEmpty).isTrue
  }

  // ---- orphan-buffer purge (buffer-retention) ----

  @Test
  def historyWithoutMarkersIsRemovedOnceTheCursorPassesIt(): Unit = {
    run((100 until 1100).map(c => li(s"h$c", c.toString, "p1")): _*)
    assertThat(store.buffers.size).isEqualTo(1000)

    assertThat(keys(run(mk("t", "2000", 0))).toArray).containsExactly("t:2000")
    assertThat(store.buffers.isEmpty).isTrue
  }

  @Test
  def dataAheadOfItsMarkerIsKept(): Unit = {
    run(li("f", "600", "p1"), mk("e", "500", 0))
    assertThat(store.buffers.contains("f:600")).isTrue

    assertThat(keys(run(mk("f", "600", 1))).toArray).containsExactly("f:600")
  }

  @Test
  def bufferAtTheLastEmittedCsnIsKept(): Unit = {
    run(li("b", "500", "p1"), mk("a", "500", 0))
    assertThat(store.buffers.contains("b:500")).isTrue

    assertThat(keys(run(mk("b", "500", 1))).toArray).containsExactly("b:500")
  }

  @Test
  def nothingIsRemovedBeforeTheFirstEmission(): Unit = {
    run(li("a", "100", "p1"), li("b", "50", "p1"), mk("h", "200", 1))

    assertThat(store.buffers.keySet.toArray).containsExactlyInAnyOrder("a:100", "b:50", "h:200")
  }

  @Test
  def incompleteHeadStaysQueuedWhileALowerOrphanIsRemoved(): Unit = {
    run(li("o", "300", "p1"))

    run(mk("e", "500", 0), mk("h", "700", 1), mk("z", "800", 0))

    assertThat(store.buffers.contains("o:300")).isFalse
    assertThat(store.buffers.keySet.toArray).containsExactlyInAnyOrder("h:700", "z:800")
    assertThat(store.getCursor.queueDepth).isEqualTo(2L)
    assertThat(run().emitted.isEmpty).isTrue
  }

  @Test
  def largeHistoryIsRemovedOverSeveralSteps(): Unit = {
    val total = TransactionSequencer.MaxPurgePerStep + 5000
    (0 until total).foreach(i => store.seed(s"h$i:$i", TransactionSummary(s"h$i", i.toString)))

    run(mk("t1", "1000000", 0))
    assertThat(store.buffers.size).isEqualTo(5000)

    run(mk("t2", "1000001", 0))
    assertThat(store.buffers.isEmpty).isTrue
  }

  // ---- drop records (dropped-event-audit) ----

  private def only(r: SequencerResult): DroppedEvent = {
    assertThat(r.dropped.size).isEqualTo(1)
    r.dropped.head
  }

  @Test
  def replayedEventBelowTheCursorIsRecorded(): Unit = {
    run(mk("e", "500", 0))
    val src = KafkaSource("dev.appuser.order_line_items.json", 0, 371L)

    val d = only(run(DataInput(lineItem("a", "400", "p1", lineItemId = 1), src)))

    assertThat(d.itemKind).isEqualTo(ItemKind.DataEvent)
    assertThat(d.reason).isEqualTo(Reason.ReplayBelowCursor)
    assertThat(d.xid).isEqualTo("a")
    assertThat(d.csn).isEqualTo("400")
    assertThat(d.lastEmittedCsn).isEqualTo("500")
    assertThat(d.kafkaTopic).isEqualTo("dev.appuser.order_line_items.json")
    assertThat(d.kafkaOffset).isEqualTo(371L)
    assertThat(d.tableName).isEqualTo("ORDER_LINE_ITEMS")
  }

  @Test
  def replayedEventAtTheCursorForAnEmittedTransactionIsRecorded(): Unit = {
    run(mk("a", "500", 1), li("a", "500", "p1"))

    val d = only(run(li("a", "500", "p1")))

    assertThat(d.reason).isEqualTo(Reason.ReplayAlreadyEmitted)
    assertThat(d.lastEmittedCsn).isEqualTo("500")
  }

  @Test
  def replayedMarkerIsRecordedWithItsSource(): Unit = {
    run(mk("e", "500", 0))

    val d = only(run(MarkerInput(marker("a", "400", lineItems = 2), 0, 7L, 1, "dev.transaction_metadata_json")))

    assertThat(d.itemKind).isEqualTo(ItemKind.Marker)
    assertThat(d.reason).isEqualTo(Reason.ReplayBelowCursor)
    assertThat(d.kafkaOffset).isEqualTo(7L)
    assertThat(d.markerIndex).isEqualTo(1)
    assertThat(d.markerEventCount).isEqualTo(2)
  }

  @Test
  def duplicateMarkerIsRecordedWithItsCounts(): Unit = {
    run(mk("a", "100", 2))

    val d = only(run(mk("a", "100", 2)))

    assertThat(d.itemKind).isEqualTo(ItemKind.Marker)
    assertThat(d.reason).isEqualTo(Reason.DuplicateMarker)
    assertThat(d.markerEventCount).isEqualTo(2)
    assertThat(d.dataCollections.size).isGreaterThan(0)
  }

  @Test
  def duplicateEventIsRecorded(): Unit = {
    run(li("a", "100", "p1"))

    assertThat(only(run(li("a", "100", "p1"))).reason).isEqualTo(Reason.DuplicateEvent)
  }

  @Test
  def eventForAnUntrackedTableIsRecorded(): Unit = {
    val d = only(run(DataInput(event("a", "100", "CUSTOMERS", "p1"))))

    assertThat(d.reason).isEqualTo(Reason.UnknownTable)
    assertThat(d.tableName).isEqualTo("CUSTOMERS")
  }

  @Test
  def purgedBufferIsOneSummaryRowWithCounts(): Unit = {
    run(DataInput(order("h", "100", "p1")), DataInput(event("h", "100", "ORDER_DETAILS", "p2")),
      li("h", "100", "p3"), li("h", "100", "p4"), li("h", "100", "p5"))

    val d = only(run(mk("t", "200", 0)))

    assertThat(d.itemKind).isEqualTo(ItemKind.PurgedBuffer)
    assertThat(d.reason).isEqualTo(Reason.NoMarkerBelowCursor)
    assertThat(d.xid).isEqualTo("h")
    assertThat(d.csn).isEqualTo("100")
    assertThat(d.bufferedCounts.toArray.map(_.asInstanceOf[DataCollectionCount]).map(c => s"${c.dataCollection}=${c.eventCount}"))
      .containsExactly("ORDERS=1", "ORDER_DETAILS=1", "ORDER_LINE_ITEMS=3")
    assertThat(d.bufferedOrders).isNull()
    assertThat(d.lastEmittedCsn).isEqualTo("200")
  }

  @Test
  def acceptedInputProducesNoDropRecords(): Unit = {
    val r = run(mk("a", "100", 1), li("a", "100", "p1"))

    assertThat(keys(r).toArray).containsExactly("a:100")
    assertThat(r.dropped.isEmpty).isTrue
  }

  @Test
  def summaryModeFoldsReplaysOfOneTransaction(): Unit = {
    val summarizing = new TransactionSequencer(store, OrdersTables, ThresholdMs, () => nowMs, summarizeReplays = true)
    summarizing.process(Iterator(mk("e", "500", 0)))

    val inputs = (1 to 350).map(i => li("a", "400", s"p$i")) ++
      Seq(DataInput(event("b", "600", "CUSTOMERS", "x1")), DataInput(event("b", "600", "CUSTOMERS", "x2")))
    val r = summarizing.process(inputs.iterator)

    val replay = r.dropped.filter(_.reason == Reason.ReplayBelowCursor)
    assertThat(replay.size).isEqualTo(1)
    assertThat(replay.head.droppedCount).isEqualTo(350)
    assertThat(replay.head.xid).isEqualTo("a")
    assertThat(replay.head.pos).isNull()
    assertThat(r.dropped.count(_.reason == Reason.UnknownTable)).isEqualTo(2)
    assertThat(r.dropped.filter(_.reason == Reason.UnknownTable).map(_.droppedCount).toArray).containsOnly(1)
  }

  @Test
  def rawDropIsRecordedAndLeavesStateUnchanged(): Unit = {
    run(mk("e", "500", 0), li("a", "600", "p1"))
    val cursorBefore = store.getCursor.lastEmittedCsn
    val buffersBefore = store.buffers.keySet.toSet
    val queueBefore = store.queue.toMap

    val src = KafkaSource("dev.transaction_metadata_json", 0, 12L)
    val d = only(run(RawDropInput(Reason.Unparseable, "{\"xid\":", null, null, src)))

    assertThat(d.itemKind).isEqualTo(ItemKind.RawMessage)
    assertThat(d.reason).isEqualTo(Reason.Unparseable)
    assertThat(d.rawValue).isEqualTo("{\"xid\":")
    assertThat(d.kafkaOffset).isEqualTo(12L)
    assertThat(d.lastEmittedCsn).isEqualTo("500")
    assertThat(store.getCursor.lastEmittedCsn).isEqualTo(cursorBefore)
    assertThat(store.buffers.keySet.toSet == buffersBefore).isTrue
    assertThat(store.queue.toMap == queueBefore).isTrue
  }

  // ---- per-event buffering (fix-large-transaction-buffering) ----

  private def storeIsEmptyOf(txKey: String): Unit = {
    assertThat(store.summaries.contains(txKey)).isFalse
    assertThat(store.events.keys.exists(_.startsWith(s"$txKey#"))).isFalse
    assertThat(store.positions.keys.exists(_.startsWith(s"$txKey|"))).isFalse
  }

  @Test
  def emittedTransactionKeepsBufferedOrderPerTable(): Unit = {
    val m = MarkerInput(marker("a", "100", orders = 2, lineItems = 3), 0, 1L)
    val r = run(DataInput(order("a", "100", "p1", orderId = 1)), li("a", "100", "p2"),
      DataInput(order("a", "100", "p3", orderId = 2)), li("a", "100", "p4"), li("a", "100", "p5"), m)

    val emitted = r.emitted.head
    assertThat(emitted.eventsOf("ORDERS").map(_.pos).toArray)
      .containsExactly("p1", "p3")
    assertThat(emitted.eventsOf("ORDER_LINE_ITEMS").map(_.pos).toArray)
      .containsExactly("p2", "p4", "p5")
    assertThat(emitted.getMetadata.xid).isEqualTo("a")
    storeIsEmptyOf("a:100")
  }

  @Test
  def eventsWithoutPosAreNeverDuplicates(): Unit = {
    val r = run(mk("a", "100", 2), DataInput(lineItem("a", "100", null, 1)), DataInput(lineItem("a", "100", null, 2)))

    assertThat(keys(r).toArray).containsExactly("a:100")
    assertThat(r.emitted.head.eventsOf("ORDER_LINE_ITEMS").size).isEqualTo(2)
    assertThat(r.dropped.isEmpty).isTrue
    storeIsEmptyOf("a:100")
  }

  @Test
  def samePosInAnotherTableIsNotADuplicate(): Unit = {
    val m = MarkerInput(marker("a", "100", orders = 1, lineItems = 1), 0, 1L)
    val r = run(DataInput(order("a", "100", "p1")), li("a", "100", "p1"), m)

    assertThat(keys(r).toArray).containsExactly("a:100")
    assertThat(r.dropped.isEmpty).isTrue
  }

  @Test
  def purgedTransactionLeavesNoEntries(): Unit = {
    run(li("h", "100", "p1"), li("h", "100", "p2"), li("h", "100", "p3"))
    assertThat(store.events.size).isEqualTo(3)

    run(mk("t", "200", 0))

    storeIsEmptyOf("h:100")
    assertThat(store.events.isEmpty).isTrue
    assertThat(store.positions.isEmpty).isTrue
  }

  /**
   * Buffers one transaction of `n` line items in batches of `batch` (marker in the first batch),
   * then checks that every count of state work is a fixed multiple of `n`.
   */
  private def bufferAndEmit(xid: String, n: Int, batch: Int): Unit = {
    store.resetCounts()
    val marker = mk(xid, "100", n)
    val batches = (0 until n).grouped(batch).toSeq
    batches.zipWithIndex.foreach { case (idx, b) =>
      val events = idx.map(i => li(xid, "100", s"p$i"))
      val r = run((if (b == 0) events :+ marker else events): _*)
      if (b < batches.size - 1) {
        assertThat(r.emitted.isEmpty).isTrue
        assertThat(store.count("getEvent")).isEqualTo(0L)
      } else {
        val emitted = r.emitted.head
        assertThat(emitted.eventsOf("ORDER_LINE_ITEMS").size).isEqualTo(n)
        assertThat(emitted.eventsOf("ORDER_LINE_ITEMS").head.pos).isEqualTo("p0")
        assertThat(emitted.eventsOf("ORDER_LINE_ITEMS")(n - 1).pos).isEqualTo(s"p${n - 1}")
      }
    }
    val steps = batches.size.toLong
    // Written once per event (plus the marker's summary write), read once at emission, removed once.
    assertThat(store.count("putEvent")).isEqualTo(n.toLong)
    assertThat(store.count("putPosition")).isEqualTo(n.toLong)
    assertThat(store.count("putSummary")).isEqualTo(n + 1L)
    assertThat(store.count("getEvent")).isEqualTo(n.toLong)
    assertThat(store.count("removeEvent")).isEqualTo(n.toLong)
    assertThat(store.count("removePosition")).isEqualTo(n.toLong)
    assertThat(store.count("positionExists")).isEqualTo(n.toLong)
    assertThat(store.count("isSkipped")).isEqualTo(n + 1L)
    assertThat(store.count("getSummary")).isLessThanOrEqualTo(n + 1L + 2 * steps)
    // Puts and removals: 5 per event, plus the queue, one cursor write per step and the summary.
    assertThat(store.writes).isEqualTo(5L * n + 2 + 2 + steps)
    storeIsEmptyOf(s"$xid:100")
  }

  @Test
  def fiveEventTransactionCostsAFixedAmountPerEvent(): Unit = bufferAndEmit("small", 5, 5)

  @Test
  def bulkTransactionOf55000EventsCostsTheSameAmountPerEvent(): Unit = bufferAndEmit("bulk", 55000, 5000)

  @Test
  def duplicateInALargeTransactionReadsNoEvents(): Unit = {
    run(mk("bulk", "100", 55000))
    (0 until 50000).grouped(5000).foreach(idx => run(idx.map(i => li("bulk", "100", s"p$i")): _*))
    store.resetCounts()

    val r = run(li("bulk", "100", "p40000"))

    assertThat(r.dropped.map(_.reason).toArray).containsExactly(Reason.DuplicateEvent)
    assertThat(store.count("getEvent")).isEqualTo(0L)
    assertThat(store.count("putEvent")).isEqualTo(0L)
    assertThat(store.summaries("bulk:100").eventCount).isEqualTo(50000)
  }

  @Test
  def largeBlockedHeadIsCheckedWithoutReadingEvents(): Unit = {
    run(mk("bulk", "100", 55000), mk("next", "200", 0))
    (0 until 50000).grouped(5000).foreach(idx => run(idx.map(i => li("bulk", "100", s"p$i")): _*))
    store.resetCounts()
    nowMs += 11 * 60 * 1000L

    val r = seq.onTimer()

    assertThat(r.emitted.isEmpty).isTrue
    assertThat(r.alert.get.progress).isEqualTo("ORDERS: 0/0, ORDER_DETAILS: 0/0, ORDER_LINE_ITEMS: 50000/55000")
    assertThat(store.count("getEvent")).isEqualTo(0L)
  }

  // ---- tracked tables (job models) ----

  @Test
  def markerCountsForTablesOfAnotherJobAreIgnored(): Unit = {
    val m = new com.technext.demos.txbuffering.model.generic.TransactionMetadata()
    m.xid = "a"
    m.csn = "100"
    m.eventCount = 4
    m.dataCollections = java.util.List.of(new DataCollectionCount("ORDERS", 1), new DataCollectionCount("CUSTOMERS", 3))
    val r = run(MarkerInput(m, 0, 1L), DataInput(order("a", "100", "p1")))
    assertThat(keys(r).toArray).containsExactly("a:100")
  }

  @Test
  def singleTableModelCompletesOnItsOwnCounts(): Unit = {
    val customers = new TransactionSequencer(new InMemorySequencerStore, Seq("CUSTOMERS"), ThresholdMs, () => nowMs)
    val m = new com.technext.demos.txbuffering.model.generic.TransactionMetadata()
    m.xid = "c"
    m.csn = "100"
    m.eventCount = 2
    m.dataCollections = java.util.List.of(new DataCollectionCount("CUSTOMERS", 2))
    val first = customers.process(Iterator(MarkerInput(m, 0, 1L), DataInput(event("c", "100", "CUSTOMERS", "p1"))))
    assertThat(first.emitted.isEmpty).isTrue
    val second = customers.process(Iterator(DataInput(event("c", "100", "CUSTOMERS", "p2")),
      DataInput(order("c", "100", "p3"))))
    assertThat(second.emitted.map(_.eventsOf("CUSTOMERS").size).toArray).containsExactly(2)
    // ORDERS isn't tracked by this job
    assertThat(second.dropped.map(_.reason).toArray).containsExactly(Reason.UnknownTable)
  }

  // ---- operator skips ----

  private val Minute = 60 * 1000L
  private val ControlTopic = "dev.cdc_control.orders"
  private val ordersJob =
    new TransactionSequencer(store, OrdersTables, ThresholdMs, () => nowMs, jobName = "orders")

  private def runJob(inputs: SequencerInput*): SequencerResult = ordersJob.process(inputs.iterator)

  private def skip(xid: String, csn: String, reason: Option[String] = None, minBlockedMs: Long = 10 * Minute,
      offset: Long = 0L, job: String = "orders", partition: Int = 0): ControlInput =
    ControlInput(SkipRequest(job, xid, csn, reason, minBlockedMs).toJson, KafkaSource(ControlTopic, partition, offset))

  /** Queues the given inputs, then lets the head stay blocked for `minutes`. */
  private def blockFor(minutes: Long)(inputs: SequencerInput*): Unit = {
    assertThat(runJob(inputs: _*).emitted.isEmpty).isTrue
    nowMs += minutes * Minute
  }

  private def assertNotSkipped(r: SequencerResult, head: String): Unit = {
    assertThat(store.skipped.isEmpty).isTrue
    assertThat(r.dropped.exists(_.reason == Reason.SkippedByOperator)).isFalse
    assertThat(store.queue(store.getCursor.nextSeqToEmit)).isEqualTo(head)
  }

  @Test
  def stuckHeadIsSkipped(): Unit = {
    blockFor(40)(mk("x1", "500", 2), li("x1", "500", "p1"))

    val r = runJob(skip("x1", "500"))

    assertThat(r.emitted.isEmpty).isTrue
    assertThat(store.skipped.keySet.toArray).containsExactly("x1:500")
    assertThat(store.getCursor.queueDepth).isEqualTo(0L)
    assertThat(store.queue.isEmpty).isTrue
    assertThat(store.positions.isEmpty).isTrue
    storeIsEmptyOf("x1:500")
  }

  @Test
  def missingEventArrivingWithTheRequestWins(): Unit = {
    blockFor(40)(mk("x1", "500", 2), li("x1", "500", "p1"))

    val r = runJob(skip("x1", "500"), li("x1", "500", "p2"))

    assertThat(keys(r).toArray).containsExactly("x1:500")
    assertThat(r.dropped.isEmpty).isTrue
    assertThat(store.skipped.isEmpty).isTrue
  }

  @Test
  def onlyTheNamedTransactionAtACsnIsSkipped(): Unit = {
    blockFor(40)(mk("x1", "500", 1), mk("x2", "500", 1))

    val r = runJob(skip("x1", "500"))

    assertThat(r.emitted.isEmpty).isTrue
    assertThat(store.skipped.keySet.toArray).containsExactly("x1:500")
    assertThat(store.queue(store.getCursor.nextSeqToEmit)).isEqualTo("x2:500")
    // x2 is unaffected, and still completes
    assertThat(keys(runJob(li("x2", "500", "p1"))).toArray).containsExactly("x2:500")
  }

  @Test
  def requestForATransactionThatIsNotTheHeadIsRejected(): Unit = {
    blockFor(40)(mk("x1", "500", 1), mk("x2", "600", 1))
    assertNotSkipped(runJob(skip("x2", "600")), "x1:500")
    assertNotSkipped(runJob(skip("unknown", "700")), "x1:500")
  }

  @Test
  def headThatHasNotBeenBlockedLongEnoughIsKept(): Unit = {
    blockFor(2)(mk("x1", "500", 1))
    assertNotSkipped(runJob(skip("x1", "500")), "x1:500")
    nowMs += 8 * Minute - 1
    assertNotSkipped(runJob(skip("x1", "500")), "x1:500")
    nowMs += 1
    runJob(skip("x1", "500"))
    assertThat(store.skipped.contains("x1:500")).isTrue
  }

  @Test
  def minimumComesFromTheRequestNotFromTheSettings(): Unit = {
    blockFor(2)(mk("x1", "500", 1))
    val otherThreshold = new TransactionSequencer(store, OrdersTables, 1L, () => nowMs, jobName = "orders")
    assertNotSkipped(otherThreshold.process(Iterator(skip("x1", "500"))), "x1:500")
    otherThreshold.process(Iterator(skip("x1", "500", minBlockedMs = Minute)))
    assertThat(store.skipped.contains("x1:500")).isTrue
  }

  @Test
  def firstBatchOnANewCheckpointNeverSkips(): Unit = {
    // Even a request with no minimum: the transaction only just became the head
    assertNotSkipped(runJob(skip("x1", "500", minBlockedMs = 0L), mk("x1", "500", 1)), "x1:500")
  }

  @Test
  def headUncoveredInTheSameStepIsNotSkipped(): Unit = {
    blockFor(40)(mk("a", "400", 1), mk("x1", "500", 1))

    val r = runJob(li("a", "400", "p1"), skip("x1", "500", minBlockedMs = 0L))

    assertThat(keys(r).toArray).containsExactly("a:400")
    assertNotSkipped(r, "x1:500")
  }

  @Test
  def rejectedRequestIsNotKept(): Unit = {
    blockFor(40)(mk("x1", "500", 1), mk("x2", "600", 1))
    assertNotSkipped(runJob(skip("x2", "600")), "x1:500")

    assertThat(keys(runJob(li("x1", "500", "p1"))).toArray).containsExactly("x1:500")
    runJob()
    nowMs += 60 * Minute
    assertNotSkipped(runJob(), "x2:600")
  }

  @Test
  def repeatedRequestForASkippedTransactionIsRejected(): Unit = {
    blockFor(40)(mk("x1", "500", 1), mk("x2", "600", 1))
    runJob(skip("x1", "500"))
    runJob()
    nowMs += 60 * Minute

    val r = runJob(skip("x1", "500"))

    assertThat(r.dropped.isEmpty).isTrue
    assertThat(store.skipped.keySet.toArray).containsExactly("x1:500")
    assertThat(keys(runJob(li("x2", "600", "p1"))).toArray).containsExactly("x2:600")
  }

  @Test
  def atMostOneTransactionIsSkippedPerStepInKafkaOrder(): Unit = {
    blockFor(40)(mk("x1", "500", 1), mk("x2", "600", 1))

    // Delivered out of order; x1's request has the lower offset
    runJob(skip("x2", "600", minBlockedMs = 0L, offset = 8L), skip("x1", "500", offset = 7L))

    assertThat(store.skipped.keySet.toArray).containsExactly("x1:500")
    assertThat(store.queue(store.getCursor.nextSeqToEmit)).isEqualTo("x2:600")
  }

  @Test
  def requestFromAnUnexpectedPartitionDoesNotFail(): Unit = {
    blockFor(40)(mk("x1", "500", 1))
    runJob(skip("x1", "500", partition = 3), ControlInput(null, KafkaSource.Unknown))
    assertThat(store.skipped.contains("x1:500")).isTrue
  }

  @Test
  def completeTransactionsBehindTheSkipAreEmittedInOrder(): Unit = {
    blockFor(40)(mk("b", "500", 1), mk("c", "600", 1), mk("d", "700", 0), mk("e", "800", 1), li("c", "600", "p1"))

    val r = runJob(skip("b", "500"))

    assertThat(keys(r).toArray).containsExactly("c:600", "d:700")
    assertThat(store.queue(store.getCursor.nextSeqToEmit)).isEqualTo("e:800")
    // e's blocked time starts from zero
    assertThat(r.alert.isEmpty).isTrue
    assertThat(store.getCursor.blockedSinceMs).isEqualTo(-1L)
    runJob()
    assertThat(store.getCursor.blockedSinceMs).isEqualTo(nowMs)
    assertNotSkippedAgain(runJob(skip("e", "800")))
  }

  private def assertNotSkippedAgain(r: SequencerResult): Unit =
    assertThat(r.dropped.exists(_.reason == Reason.SkippedByOperator)).isFalse

  @Test
  def skipDoesNotChangeTheLastEmittedCsnOrPurge(): Unit = {
    runJob(mk("a", "400", 0))
    blockFor(40)(mk("x1", "500", 1), li("orphan", "450", "p9"))

    runJob(skip("x1", "500"))

    assertThat(store.getCursor.lastEmittedCsn).isEqualTo("400")
    assertThat(store.buffers.contains("orphan:450")).isTrue
    // The next emission advances the CSN and purges as usual
    val r = runJob(mk("z", "900", 0))
    assertThat(store.getCursor.lastEmittedCsn).isEqualTo("900")
    assertThat(r.dropped.map(_.reason).toArray).containsExactly(Reason.NoMarkerBelowCursor)
  }

  @Test
  def skippedTransactionIsRecordedInFull(): Unit = {
    val marker5 = MarkerInput(marker("x1", "500", orders = 1, details = 1, lineItems = 3), 0, 12L, 2, "dev.transaction_metadata_json")
    def at(e: com.technext.demos.txbuffering.model.generic.DataChangeEvent, topic: String, offset: Long) =
      DataInput(e, KafkaSource(topic, 0, offset))
    val update = event("x1", "500", "ORDER_LINE_ITEMS", "p4", opType = "U",
      after = Map("LINE_ITEM_ID" -> "2", "QTY" -> "9"), before = Map("LINE_ITEM_ID" -> "2", "QTY" -> "1"))
    runJob(mk("a", "400", 0))
    blockFor(40)(marker5, at(order("x1", "500", "p1"), "orders", 1L), at(event("x1", "500", "ORDER_DETAILS", "p2"), "details", 2L),
      at(lineItem("x1", "500", "p3", 1), "items", 370L))
    blockFor(1)(at(update, "items", 371L)) // buffered in a later step

    val rows = runJob(skip("x1", "500", reason = Some("INC-42"))).dropped

    assertThat(rows.map(_.reason).distinct.toArray).containsExactly(Reason.SkippedByOperator)
    assertThat(rows.map(_.lastEmittedCsn).distinct.toArray).containsExactly("400")
    val m = rows.filter(_.itemKind == ItemKind.Marker)
    assertThat(m.size).isEqualTo(1)
    assertThat(m.head.operatorReason).isEqualTo("INC-42")
    assertThat(counts(m.head.dataCollections).toArray).containsExactly("ORDERS=1", "ORDER_DETAILS=1", "ORDER_LINE_ITEMS=3")
    assertThat(counts(m.head.bufferedCounts).toArray).containsExactly("ORDERS=1", "ORDER_DETAILS=1", "ORDER_LINE_ITEMS=2")
    assertThat(s"${m.head.kafkaTopic}/${m.head.kafkaPartition}/${m.head.kafkaOffset}/${m.head.markerIndex}")
      .isEqualTo("dev.transaction_metadata_json/0/12/2")

    val events = rows.filter(_.itemKind == ItemKind.DataEvent)
    assertThat(events.map(d => s"${d.tableName}/${d.pos}/${d.kafkaTopic}/${d.kafkaPartition}/${d.kafkaOffset}").toArray)
      .containsExactly("ORDERS/p1/orders/0/1", "ORDER_DETAILS/p2/details/0/2",
        "ORDER_LINE_ITEMS/p3/items/0/370", "ORDER_LINE_ITEMS/p4/items/0/371")
    assertThat(events.last.opType).isEqualTo("U")
    assertThat(events.last.before.get("QTY")).isEqualTo("1")
    assertThat(events.last.after.get("QTY")).isEqualTo("9")
  }

  private def counts(l: java.util.List[DataCollectionCount]): Seq[String] =
    l.toArray.toSeq.map(_.asInstanceOf[DataCollectionCount]).map(c => s"${c.dataCollection}=${c.eventCount}")

  @Test
  def overfilledHeadCanBeSkipped(): Unit = {
    blockFor(40)(mk("x1", "500", 1), li("x1", "500", "p1"), li("x1", "500", "p2"))
    assertThat(runJob(skip("x1", "500")).dropped.count(_.itemKind == ItemKind.DataEvent)).isEqualTo(2)
  }

  // ---- control messages ----

  @Test
  def requestForAnotherJobIsIgnored(): Unit = {
    blockFor(40)(mk("x1", "500", 1))
    val r = runJob(skip("x1", "500", job = "customers"))
    assertNotSkipped(r, "x1:500")
    assertThat(r.dropped.isEmpty).isTrue
  }

  @Test
  def unusableControlMessagesAreRecorded(): Unit = {
    blockFor(40)(mk("x1", "500", 1))
    val r = runJob(ControlInput("not json", KafkaSource(ControlTopic, 0, 3L)),
      ControlInput("""{"command":"skip-transaction","job":"orders"}""", KafkaSource(ControlTopic, 0, 4L)))

    assertNotSkipped(r, "x1:500")
    assertThat(r.dropped.map(d => s"${d.itemKind}/${d.reason}/${d.kafkaTopic}/${d.kafkaOffset}/${d.rawValue}").toArray)
      .containsExactly(s"RAW_MESSAGE/UNPARSEABLE/$ControlTopic/3/not json",
        s"""RAW_MESSAGE/MISSING_IDS/$ControlTopic/4/{"command":"skip-transaction","job":"orders"}""")
  }

  @Test
  def invalidRequestIsRejectedWithoutFailing(): Unit = {
    blockFor(40)(mk("x1", "500", 1))
    assertNotSkipped(runJob(skip("x1", "500", minBlockedMs = -1L)), "x1:500")
  }

  // ---- late input for skipped transactions ----

  private def skipX1(): Unit = {
    blockFor(40)(mk("x1", "500", 2), li("x1", "500", "p1"))
    runJob(skip("x1", "500"))
  }

  @Test
  def missingEventAfterTheSkipIsLate(): Unit = {
    skipX1()
    val e = DataInput(lineItem("x1", "500", "p2", 2), KafkaSource("items", 0, 372L))

    val d = only(runJob(e))

    assertThat(d.itemKind).isEqualTo(ItemKind.DataEvent)
    assertThat(d.reason).isEqualTo(Reason.LateForSkipped)
    assertThat(d.after.get("LINE_ITEM_ID")).isEqualTo("2")
    assertThat(d.kafkaOffset).isEqualTo(372L)
    storeIsEmptyOf("x1:500")
  }

  @Test
  def markerAfterTheSkipIsLateAndNotQueued(): Unit = {
    skipX1()
    val d = only(runJob(mk("x1", "500", 2)))
    assertThat(d.itemKind).isEqualTo(ItemKind.Marker)
    assertThat(d.reason).isEqualTo(Reason.LateForSkipped)
    assertThat(store.getCursor.queueDepth).isEqualTo(0L)
  }

  @Test
  def lateInputBelowTheCursorIsNotAReplayAndIsNeverSummarized(): Unit = {
    skipX1()
    assertThat(keys(runJob(mk("z", "900", 0))).toArray).containsExactly("z:900")
    val summarizing = new TransactionSequencer(store, OrdersTables, ThresholdMs, () => nowMs,
      summarizeReplays = true, jobName = "orders")

    // p1 is a copy of an event recorded at the skip; p2 is the missing one
    val r = summarizing.process(Iterator(li("x1", "500", "p1"), li("x1", "500", "p2"), mk("x1", "500", 2)))

    assertThat(r.dropped.map(_.reason).distinct.toArray).containsExactly(Reason.LateForSkipped)
    assertThat(r.dropped.map(_.lastEmittedCsn).distinct.toArray).containsExactly("900")
    val events = r.dropped.filter(_.itemKind == ItemKind.DataEvent)
    assertThat(events.map(d => s"${d.tableName}/${d.pos}").toArray)
      .containsExactly("ORDER_LINE_ITEMS/p1", "ORDER_LINE_ITEMS/p2")
    events.foreach(d => assertThat(d.after.isEmpty).isFalse)
    assertThat(r.dropped.map(_.droppedCount).toArray).containsOnly(1)
  }

  @Test
  def untrackedTableOfASkippedTransactionIsNotLate(): Unit = {
    skipX1()
    assertThat(only(runJob(DataInput(event("x1", "500", "CUSTOMERS", "c1")))).reason).isEqualTo(Reason.UnknownTable)
    runJob(mk("z", "900", 0))
    assertThat(only(runJob(DataInput(event("x1", "500", "CUSTOMERS", "c1")))).reason).isEqualTo(Reason.ReplayBelowCursor)
  }

  // ---- cost of skips ----

  @Test
  def skippingABulkTransactionReadsAndRemovesEachEventOnce(): Unit = {
    val n = 54999 // one short of the marker's 55,000
    store.resetCounts()
    runJob(mk("bulk", "100", 55000))
    (0 until n).grouped(5000).foreach(idx => runJob(idx.map(i => li("bulk", "100", s"p$i")): _*))
    // One skipped lookup per event and one for the marker, whatever the transaction's size
    assertThat(store.count("isSkipped")).isEqualTo(n + 1L)
    assertThat(store.count("putEvent")).isEqualTo(n.toLong)
    assertThat(store.count("positionExists")).isEqualTo(n.toLong)
    assertThat(store.count("getEvent")).isEqualTo(0L)
    nowMs += 40 * Minute
    store.resetCounts()

    val r = runJob(skip("bulk", "100"))

    assertThat(r.dropped.size).isEqualTo(n + 1)
    assertThat(store.count("getEvent")).isEqualTo(n.toLong)
    assertThat(store.count("removeEvent")).isEqualTo(n.toLong)
    assertThat(store.count("removePosition")).isEqualTo(n.toLong)
    assertThat(store.count("removeSummary")).isEqualTo(1L)
    assertThat(store.events.isEmpty && store.positions.isEmpty && store.summaries.isEmpty && store.queue.isEmpty).isTrue
  }

  // ---- head status ----

  private def status(r: SequencerResult): String =
    if (!r.head.hasHead) "clear"
    else s"${r.head.xid}:${r.head.csn} " + r.head.tables.toArray.map(_.asInstanceOf[TableProgress])
      .map(t => s"${t.received}/${t.expected}").mkString(" ") + s" +${r.head.queuedBehind}"

  @Test
  def statusIsClearWhenNothingIsQueued(): Unit = {
    assertThat(status(run())).isEqualTo("clear")
    assertThat(status(run(li("orphan", "100", "p1")))).isEqualTo("clear") // no marker, so no head
    assertThat(status(run(mk("a", "200", 0)))).isEqualTo("clear")
  }

  @Test
  def statusShowsShortAndOverfilledHeads(): Unit = {
    assertThat(status(run(mk("a", "100", 2), mk("b", "200", 1), mk("c", "300", 1), li("a", "100", "p1"))))
      .isEqualTo("a:100 0/0 0/0 1/2 +2")
    assertThat(status(seq.onTimer())).isEqualTo("a:100 0/0 0/0 1/2 +2")
    // a completes, and b becomes the head with more events than its marker declares
    assertThat(status(run(li("a", "100", "p2"), li("b", "200", "p3"), li("b", "200", "p4"))))
      .isEqualTo("b:200 0/0 0/0 2/1 +1")
  }

  @Test
  def statusAfterASkipIsTheNextHead(): Unit = {
    blockFor(40)(mk("x1", "500", 1), mk("x2", "600", 1))
    assertThat(status(runJob(skip("x1", "500")))).isEqualTo("x2:600 0/0 0/0 0/1 +0")
  }

  // ---- progress messages ----

  private def capture(body: => Unit): LogCapture = LogCapture.at(Level.INFO) { log => body; log }

  private def full(xid: String, csn: String, orders: Int, lineItems: Int): MarkerInput = {
    nextOffset += 1
    MarkerInput(marker(xid, csn, orders = orders, lineItems = lineItems), 0, nextOffset)
  }

  private def arrivals(log: LogCapture): Array[String] = log.infos(" arrived (").toArray
  private def completions(log: LogCapture): Array[String] = log.infos(" is complete").toArray

  @Test
  def arrivalAndCompletionAreLoggedOnceWhenEventsComeFirst(): Unit = {
    val log = capture {
      run(li("A", "500", "p1"))
      run(li("A", "500", "p2"))
      run(mk("A", "500", 2))
    }
    assertThat(arrivals(log)).containsExactly("Transaction A:500 arrived (event); its marker hasn't arrived yet")
    assertThat(completions(log)).containsExactly(
      "Transaction A:500 is complete: 2 event(s). Progress: ORDERS: 0/0, ORDER_DETAILS: 0/0, ORDER_LINE_ITEMS: 2/2")
    assertThat(log.infos("Marker arrived").toArray)
      .containsExactly("Marker arrived for A:500: 2 event(s) buffered, 0 remaining")
    assertThat(log.infos("Waiting on").isEmpty).isTrue
  }

  @Test
  def arrivalAndProgressAreLoggedWhenTheMarkerComesFirst(): Unit = {
    val log = capture {
      run(full("A", "500", orders = 1, lineItems = 3))
      run(DataInput(order("A", "500", "101")))
      run(li("A", "500", "102"))
      run(li("A", "500", "103"), li("A", "500", "104"))
    }
    assertThat(arrivals(log)).containsExactly(
      "Transaction A:500 arrived (marker). Expecting ORDERS: 1, ORDER_DETAILS: 0, ORDER_LINE_ITEMS: 3")
    assertThat(log.infos("Buffered ").toArray).containsExactly(
      "Buffered ORDERS pos=101 for A:500: 1 event(s) buffered, 3 remaining (ORDER_LINE_ITEMS: 3)",
      "Buffered ORDER_LINE_ITEMS pos=102 for A:500: 2 event(s) buffered, 2 remaining (ORDER_LINE_ITEMS: 2)",
      "Buffered ORDER_LINE_ITEMS pos=103 for A:500: 3 event(s) buffered, 1 remaining (ORDER_LINE_ITEMS: 1)",
      "Buffered ORDER_LINE_ITEMS pos=104 for A:500: 4 event(s) buffered, 0 remaining")
    assertThat(completions(log)).containsExactly(
      "Transaction A:500 is complete: 4 event(s). Progress: ORDERS: 1/1, ORDER_DETAILS: 0/0, ORDER_LINE_ITEMS: 3/3")
    assertThat(log.infos("Waiting on A:500").size).isEqualTo(3)
  }

  @Test
  def remainingIsUnknownUntilTheMarkerArrivesAfterSomeEvents(): Unit = {
    val log = capture {
      run(DataInput(order("A", "500", "101")), li("A", "500", "102"))
      run(full("A", "500", orders = 1, lineItems = 4))
    }
    assertThat(log.infos("Buffered ").toArray).containsExactly(
      "Buffered ORDERS pos=101 for A:500: 1 event(s) buffered, remaining unknown until its marker arrives",
      "Buffered ORDER_LINE_ITEMS pos=102 for A:500: 2 event(s) buffered, remaining unknown until its marker arrives")
    assertThat(log.infos("Marker arrived").toArray)
      .containsExactly("Marker arrived for A:500: 2 event(s) buffered, 3 remaining (ORDER_LINE_ITEMS: 3)")
    assertThat(completions(log)).isEmpty()
  }

  @Test
  def completionIsLoggedBehindAnIncompleteHead(): Unit = {
    val log = capture {
      run(mk("A", "500", 1), mk("B", "600", 1))
      assertThat(run(li("B", "600", "p1")).emitted.isEmpty).isTrue
    }
    assertThat(completions(log).length).isEqualTo(1)
    assertThat(completions(log).head).contains("B:600")
    assertThat(log.infos("Waiting on").last)
      .isEqualTo("Waiting on A:500: 1 remaining (ORDER_LINE_ITEMS: 1); 1 transaction(s) queued behind it")
  }

  @Test
  def droppedInputIsNotLoggedAsProgress(): Unit = {
    run(mk("a", "500", 1), li("a", "500", "p1")) // emitted
    run(li("b", "600", "p1"), mk("b", "600", 2)) // buffered
    store.putSkipped("s:700", 0L)
    val log = capture {
      run(li("a", "500", "p1"), mk("a", "500", 1)) // replays
      run(li("b", "600", "p1"), mk("b", "600", 2)) // duplicates
      run(DataInput(event("c", "800", "CUSTOMERS", "p1"))) // unknown table
      run(li("s", "700", "p1"), mk("s", "700", 1)) // skipped by an operator
    }
    assertThat(arrivals(log)).isEmpty()
    assertThat(completions(log)).isEmpty()
    assertThat(log.infos("Buffered ").isEmpty).isTrue
    assertThat(log.infos("Marker arrived").isEmpty).isTrue
  }

  @Test
  def excessEventsAreReportedWithoutCompletionOrExtraErrors(): Unit = {
    val log = capture {
      run(mk("h", "400", 1), full("A", "500", orders = 1, lineItems = 1)) // h stays the head
      run(li("A", "500", "p1"), li("A", "500", "p2"), li("A", "500", "p3"))
    }
    assertThat(completions(log)).isEmpty()
    assertThat(log.infos("Buffered ").last).isEqualTo(
      "Buffered ORDER_LINE_ITEMS pos=p3 for A:500: 3 event(s) buffered, 1 remaining (ORDERS: 1); excess ORDER_LINE_ITEMS: 2")
    // Emission checks only the head, so nothing has logged A's error yet
    assertThat(log.events.count(_._1 == Level.ERROR)).isEqualTo(0)

    // Once A is the head, emission logs it once per step, as before
    val asHead = capture(run(li("h", "400", "p9")))
    assertThat(asHead.events.count(_._1 == Level.ERROR)).isEqualTo(1)
    assertThat(asHead.infos("Waiting on A:500", "1 remaining (ORDERS: 1); excess ORDER_LINE_ITEMS: 2").size).isEqualTo(1)
  }

  @Test
  def anotherJobsTransactionIsLoggedWithZeroCounts(): Unit = {
    val m = marker("C", "500")
    m.dataCollections = java.util.List.of(new DataCollectionCount("CUSTOMERS", 3))
    val log = capture { assertThat(keys(run(MarkerInput(m, 0, 1L))).toArray).containsExactly("C:500") }
    assertThat(arrivals(log)).containsExactly(
      "Transaction C:500 arrived (marker). Expecting ORDERS: 0, ORDER_DETAILS: 0, ORDER_LINE_ITEMS: 0")
    assertThat(completions(log)).containsExactly(
      "Transaction C:500 is complete: 0 event(s). Progress: ORDERS: 0/0, ORDER_DETAILS: 0/0, ORDER_LINE_ITEMS: 0/0")
  }

  @Test
  def timerLogsTheWaitingHeadOnlyWhileSomethingIsQueued(): Unit = {
    assertThat(capture(seq.onTimer()).events.isEmpty).isTrue
    run(mk("A", "500", 1), mk("B", "600", 1), mk("C", "700", 1), mk("D", "800", 1), mk("E", "900", 1))
    assertThat(capture(seq.onTimer()).messages.toArray)
      .containsExactly("Waiting on A:500: 1 remaining (ORDER_LINE_ITEMS: 1); 4 transaction(s) queued behind it")
  }

  /** Runs a fixed workload at `level`: results, final state, operation counts, and what was logged. */
  private def workload(level: Level): (Seq[String], Seq[Any], Seq[Long], LogCapture) = {
    val st = new InMemorySequencerStore
    val sq = new TransactionSequencer(st, OrdersTables, ThresholdMs, () => 0L)
    val secret = Map("CUSTOMER_NAME" -> "SECRET-NAME")
    def item(xid: String, csn: String, pos: String) =
      DataInput(event(xid, csn, "ORDER_LINE_ITEMS", pos, "U", after = secret, before = secret))
    def mark(xid: String, csn: String, n: Int, offset: Long) = MarkerInput(marker(xid, csn, lineItems = n), 0, offset)

    LogCapture.at(level) { log =>
      val results = Seq(
        sq.process(Iterator(item("a", "100", "p1"), item("b", "200", "p2"), mark("a", "100", 2, 1), mark("b", "200", 1, 2))),
        sq.process(Iterator(item("a", "100", "p1"), mark("b", "200", 1, 3))), // duplicates
        sq.onTimer(), // a blocks
        sq.process(Iterator(item("a", "100", "p3"), mark("c", "300", 2, 4), item("c", "300", "p4"))),
        sq.process(Iterator(item("a", "100", "p1"))), // replay
        sq.process(Iterator(mark("d", "400", 1, 5))), // a marker before its events
        sq.onTimer())
      val ops = Seq("getSummary", "putSummary", "removeSummary", "getEvent", "putEvent", "removeEvent",
        "positionExists", "putPosition", "removePosition", "queueGet", "queuePut", "queueRemove", "isSkipped",
        "putSkipped", "getCursor", "putCursor").map(st.count)
      val c = st.getCursor
      val described = results.map(r => s"${r.emitted.map(t => (t.xid, t.csn, t.progress, t.events.map(_.pos)))} ${r.alert} " +
        s"${r.dropped.map(d => (d.reason, d.itemKind, d.xid, d.csn, d.pos))} ${status(r)}")
      val state = Seq(
        st.summaries.toSeq.sortBy(_._1).map { case (k, v) => (k, v.eventCount, v.received, v.expected, v.hasMarker) },
        st.events.toSeq.sortBy(_._1).map { case (k, v) => (k, v.pos, v.tableName, v.before, v.after) },
        st.positions.toSeq.sorted, st.queue.toSeq.sorted, st.skipped.toSeq.sorted,
        (c.nextSeqToAssign, c.nextSeqToEmit, c.lastEmittedCsn, c.emittedAtLastCsn, c.blockedSinceMs, c.timerMs))
      (described, state, ops, log)
    }
  }

  @Test
  def loggingChangesNeitherResultsNorStateNorStateOperations(): Unit = {
    val (quietResults, quietState, quietOps, quietLog) = workload(Level.WARN)
    val (results, state, ops, log) = workload(Level.INFO)
    assertThat(results).isEqualTo(quietResults)
    assertThat(state).isEqualTo(quietState)
    assertThat(ops).isEqualTo(quietOps)
    assertThat(quietLog.events.isEmpty).isTrue
    Seq("arrived (event)", "arrived (marker)", "Buffered", "Marker arrived", "is complete", "Waiting on")
      .foreach(part => assertThat(log.infos(part).nonEmpty).as(part).isTrue)
  }

  @Test
  def progressMessagesHoldNoRowData(): Unit = {
    val log = workload(Level.ALL)._4
    assertThat(log.infos("Buffered ORDER_LINE_ITEMS pos=p1 for a:100").size).isEqualTo(1)
    assertThat(log.messages.exists(m => m.contains("SECRET") || m.contains("CUSTOMER_NAME"))).isFalse
  }
}
