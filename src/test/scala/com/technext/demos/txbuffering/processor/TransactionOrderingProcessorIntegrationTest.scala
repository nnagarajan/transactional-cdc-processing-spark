package com.technext.demos.txbuffering.processor

import java.nio.file.Files
import java.util.concurrent.ConcurrentLinkedQueue

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.{Dataset, Encoder, Encoders, Row, SparkSession}
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.connector.read.streaming.Offset
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.logging.log4j.Level
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.{AfterAll, BeforeAll, BeforeEach, Test, TestInstance}

import com.technext.demos.txbuffering.LogCapture


/** Same column layout as the unioned CDC stream built by TransactionalCdcProcessingApp. */
case class TestDataCollection(data_collection: String, event_count: Int)

case class TestCdcRow(
    xid: String,
    csn: String,
    table: String,
    op_type: String,
    op_ts: String,
    current_ts: String,
    pos: String,
    before: Map[String, String],
    after: Map[String, String],
    event_type: String,
    expected_count: Option[Int],
    data_collections: Seq[TestDataCollection],
    marker_partition: Option[Int],
    marker_offset: Option[Long],
    marker_index: Option[Int] = None,
    source_topic: String = null,
    source_partition: Option[Int] = None,
    source_offset: Option[Long] = None,
    raw_value: String = null)

/** Output collected per micro-batch, in batch order: (batchId, xid:csn of each emitted row). */
object CollectedBatches {
  val batches = new ConcurrentLinkedQueue[(Long, Seq[String])]()
  /** Each emitted transaction: (xid:csn, number of line-item events it holds). */
  val lineItemCounts = new ConcurrentLinkedQueue[(String, Int)]()
  /** Each drop record: reason/kind/xid:csn/table/pos/topic/partition/offset. */
  val dropped = new ConcurrentLinkedQueue[String]()
  /** Where each emitted event was read from: xid:csn/pos/topic/partition/offset. */
  val eventSources = new ConcurrentLinkedQueue[String]()
}

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TransactionOrderingProcessorIntegrationTest {

  private var spark: SparkSession = _
  private var offset = 0L

  @BeforeAll
  def startSpark(): Unit = {
    spark = SparkSession.builder()
      .master("local[2]")
      .appName("ordering-it")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
  }

  @AfterAll
  def stopSpark(): Unit = if (spark != null) spark.stop()

  @BeforeEach
  def reset(): Unit = {
    CollectedBatches.batches.clear()
    CollectedBatches.lineItemCounts.clear()
    CollectedBatches.dropped.clear()
    CollectedBatches.eventSources.clear()
  }

  // ---- row builders ----

  private def markerRow(xid: String, csn: String, lineItems: Int, partition: Int = 0): TestCdcRow = {
    offset += 1
    TestCdcRow(xid, csn, null, null, null, null, null, null, null, "METADATA", Some(lineItems),
      Seq(TestDataCollection("ORDERS", 0), TestDataCollection("ORDER_DETAILS", 0),
        TestDataCollection("ORDER_LINE_ITEMS", lineItems)),
      Some(partition), Some(offset))
  }

  private def lineItemRow(xid: String, csn: String, pos: String, lineItemId: Int, orderId: Int): TestCdcRow =
    TestCdcRow(xid, csn, "APPUSER.ORDER_LINE_ITEMS", "I", "2025-07-07 23:33:54", "2025-07-07 23:36:00", pos,
      null, Map("LINE_ITEM_ID" -> lineItemId.toString, "ORDER_ID" -> orderId.toString, "VERSION" -> "1"),
      "ORDER_LINE_ITEMS", None, null, None, None)

  private def skipRow(xid: String, csn: String, at: Long): TestCdcRow =
    TestCdcRow(null, null, null, null, null, null, null, null, null, CdcRows.ControlEventType, None, null, None, None,
      source_topic = "control", source_partition = Some(0), source_offset = Some(at),
      raw_value = SkipRequest("orders", xid, csn, Some("INC-42"), 0L).toJson)

  private def readFrom(row: TestCdcRow, topic: String, at: Long): TestCdcRow =
    row.copy(source_topic = topic, source_partition = Some(0), source_offset = Some(at))

  // ---- query plumbing ----

  private def newStream(): MemoryStream[TestCdcRow] = {
    implicit val session: SparkSession = spark
    implicit val encoder: Encoder[TestCdcRow] = Encoders.product[TestCdcRow]
    MemoryStream[TestCdcRow]
  }

  private def start(input: MemoryStream[TestCdcRow], checkpoint: String): StreamingQuery = {
    val ordered = TransactionOrderingProcessor.orderTransactions(input.toDF(),
      com.technext.demos.txbuffering.model.spec.TestModels.ordersModel.trackedTables, 10 * 60 * 1000L, 60 * 1000L)
      .filter(org.apache.spark.sql.functions.col("kind") === SequencerOutput.TransactionKind)
      .select("transaction.*").as(Encoders.bean(classOf[EmittedTransaction]))
    val collect: (Dataset[EmittedTransaction], Long) => Unit = (ds, batchId) => {
      val orders = ds.collect().toSeq
      val keys = orders.map(o => s"${o.xid}:${o.csn}")
      orders.foreach(o => CollectedBatches.lineItemCounts.add((s"${o.xid}:${o.csn}",
        o.events.asScala.count(_.tableName == "ORDER_LINE_ITEMS"))))
      if (keys.nonEmpty) CollectedBatches.batches.add((batchId, keys))
    }
    ordered.writeStream
      .option("checkpointLocation", checkpoint)
      .foreachBatch(collect)
      .trigger(Trigger.ProcessingTime(100L))
      .start()
  }

  /** Like [[start]], for job orders, collecting drop records and the Kafka sources of emitted events. */
  private def startWithDrops(input: MemoryStream[TestCdcRow], checkpoint: String): StreamingQuery = {
    val output = TransactionOrderingProcessor.orderTransactions(input.toDF(),
      com.technext.demos.txbuffering.model.spec.TestModels.ordersModel.trackedTables, 10 * 60 * 1000L, 60 * 1000L,
      jobName = "orders")
    val collect: (Dataset[SequencerOutput], Long) => Unit = (ds, _) => {
      ds.persist()
      TransactionOrderingProcessor.droppedOf(ds).collect().foreach(d => CollectedBatches.dropped.add(
        s"${d.reason}/${d.itemKind}/${d.xid}:${d.csn}/${d.tableName}/${d.pos}/${d.kafkaTopic}/${d.kafkaPartition}/${d.kafkaOffset}"))
      TransactionOrderingProcessor.transactionsOf(ds).as(Encoders.bean(classOf[EmittedTransaction])).collect()
        .foreach(t => t.events.asScala.foreach(e => CollectedBatches.eventSources.add(
          s"${t.xid}:${t.csn}/${e.pos}/${e.kafkaTopic}/${e.kafkaPartition}/${e.kafkaOffset}")))
      ds.unpersist()
    }
    output.writeStream
      .option("checkpointLocation", checkpoint)
      .foreachBatch(collect)
      .trigger(Trigger.ProcessingTime(100L))
      .start()
  }

  /**
   * processAllAvailable() never returns here: in processing-time mode transformWithState always
   * requests another batch, so the stream is never idle. Wait for the batch that consumed `upTo`.
   */
  private def awaitProcessed(query: StreamingQuery, upTo: Offset): Unit = {
    val deadline = System.currentTimeMillis() + 60000L
    def done = query.recentProgress.exists(p => p.sources.exists(_.endOffset == upTo.json))
    while (!done) {
      query.exception.foreach(e => throw e)
      if (System.currentTimeMillis() > deadline) throw new AssertionError(s"Query did not reach offset ${upTo.json}")
      Thread.sleep(50L)
    }
  }

  /** Waits for the query to fail and returns its error. */
  private def awaitFailure(query: StreamingQuery): Throwable = {
    val deadline = System.currentTimeMillis() + 60000L
    while (query.exception.isEmpty) {
      if (System.currentTimeMillis() > deadline) throw new AssertionError("Query did not fail")
      Thread.sleep(50L)
    }
    query.exception.get
  }

  private def newCheckpoint(): String = Files.createTempDirectory("ordering-it").toString

  /** Emitted transaction keys, in the order their batches committed. */
  private def emittedInOrder: Seq[String] =
    CollectedBatches.batches.asScala.toSeq.sortBy(_._1).flatMap(_._2.distinct)

  // ---- tests ----

  @Test
  def outOfOrderCompletionIsEmittedInMarkerOrderAcrossBatches(): Unit = {
    val input = newStream()
    val query = start(input, newCheckpoint())
    try {
      // Batch 1: T2 is complete, T1 is still missing its line item.
      awaitProcessed(query, input.addData(markerRow("t1", "100", 1), markerRow("t2", "200", 1), lineItemRow("t2", "200", "p20", 20, 2)))
      assertThat(emittedInOrder.asJava).isEmpty()

      // Batch 2: T1 completes; both are emitted, T1 first.
      awaitProcessed(query, input.addData(lineItemRow("t1", "100", "p10", 10, 1)))
      assertThat(emittedInOrder.asJava).containsExactly("t1:100", "t2:200")

      // Batch 3: T3 is emitted in a later commit than T1 and T2.
      awaitProcessed(query, input.addData(markerRow("t3", "300", 1), lineItemRow("t3", "300", "p30", 30, 3)))
      assertThat(emittedInOrder.asJava).containsExactly("t1:100", "t2:200", "t3:300")
      val batches = CollectedBatches.batches.asScala.toSeq.sortBy(_._1)
      assertThat(batches.last._2.asJava).containsExactly("t3:300")
    } finally query.stop()
  }

  @Test
  def emissionsAreLoggedInOrderIncludingTransactionsWithNoEvents(): Unit = LogCapture.at(Level.INFO) { log =>
    val input = newStream()
    val query = start(input, newCheckpoint())
    try {
      // B and C are complete behind A; D has no events for this job
      awaitProcessed(query, input.addData(markerRow("A", "500", 1), markerRow("B", "600", 1), markerRow("C", "700", 1),
        markerRow("D", "800", 0), lineItemRow("B", "600", "p2", 2, 2), lineItemRow("C", "700", "p3", 3, 3)))
      assertThat(log.infos("Emitting transaction").isEmpty).isTrue
      assertThat(log.infos(" is complete").size).isEqualTo(3)

      awaitProcessed(query, input.addData(lineItemRow("A", "500", "p1", 1, 1)))
    } finally query.stop()
    def emitting(key: String, items: Int) =
      s"Emitting transaction $key. Progress: ORDERS: 0/0, ORDER_DETAILS: 0/0, ORDER_LINE_ITEMS: $items/$items"
    assertThat(log.infos("Emitting transaction").toArray).containsExactly(
      emitting("A:500", 1), emitting("B:600", 1), emitting("C:700", 1), emitting("D:800", 0))
  }

  @Test
  def markerFromSecondPartitionFailsTheQuery(): Unit = {
    val input = newStream()
    val query = start(input, newCheckpoint())
    try {
      input.addData(markerRow("t1", "100", 0, partition = 1))
      assertThat(rootMessage(awaitFailure(query))).contains("exactly one partition")
    } finally query.stop()
  }

  @Test
  def orderingAndReplayDetectionSurviveRestart(): Unit = {
    val input = newStream()
    val checkpoint = newCheckpoint()

    val q1 = start(input, checkpoint)
    try {
      // T0 is emitted; T1 blocks (1 of 2 line items); T2 is complete behind it.
      awaitProcessed(q1, input.addData(
        markerRow("t0", "50", 1), lineItemRow("t0", "50", "p0", 1, 9),
        markerRow("t1", "100", 2), lineItemRow("t1", "100", "p10", 10, 1),
        markerRow("t2", "200", 1), lineItemRow("t2", "200", "p20", 20, 2)))
      assertThat(emittedInOrder.asJava).containsExactly("t0:50")
    } finally q1.stop()

    val q2 = start(input, checkpoint)
    try {
      // Replay T0's marker and event (as after a replicat restart): must not be re-emitted.
      awaitProcessed(q2, input.addData(markerRow("t0", "50", 1), lineItemRow("t0", "50", "p0", 1, 9)))
      assertThat(emittedInOrder.asJava).containsExactly("t0:50")

      // T1 completes after the restart: T1 then T2, never T2 first.
      awaitProcessed(q2, input.addData(lineItemRow("t1", "100", "p11", 11, 1)))
      assertThat(emittedInOrder.asJava).containsExactly("t0:50", "t1:100", "t2:200")
    } finally q2.stop()
  }

  @Test
  def transactionBufferedAcrossBatchesAndARestartIsEmittedOnceWhole(): Unit = {
    val input = newStream()
    val checkpoint = newCheckpoint()
    def item(i: Int) = lineItemRow("t5", "500", s"p$i", i, 5)

    val q1 = start(input, checkpoint)
    try {
      awaitProcessed(q1, input.addData(markerRow("t5", "500", 6), item(1), item(2)))
      awaitProcessed(q1, input.addData(item(3), item(4)))
      assertThat(emittedInOrder.asJava).isEmpty()
    } finally q1.stop()

    val q2 = start(input, checkpoint)
    try {
      // A redelivered event from before the restart is still recognised as a duplicate.
      awaitProcessed(q2, input.addData(item(2), item(5)))
      assertThat(emittedInOrder.asJava).isEmpty()

      awaitProcessed(q2, input.addData(item(6)))
      assertThat(emittedInOrder.asJava).containsExactly("t5:500")
      assertThat(CollectedBatches.lineItemCounts.asScala.toSeq.asJava).containsExactly(("t5:500", 6))
    } finally q2.stop()
  }

  @Test
  def kafkaSourcesSurviveARestart(): Unit = {
    val input = newStream()
    val checkpoint = newCheckpoint()
    val q1 = startWithDrops(input, checkpoint)
    try awaitProcessed(q1, input.addData(markerRow("t1", "100", 2), readFrom(lineItemRow("t1", "100", "p1", 1, 1), "items", 371L)))
    finally q1.stop()

    val q2 = startWithDrops(input, checkpoint)
    try awaitProcessed(q2, input.addData(readFrom(lineItemRow("t1", "100", "p2", 2, 1), "items", 372L)))
    finally q2.stop()
    assertThat(CollectedBatches.eventSources.asScala.toSeq.asJava)
      .containsExactly("t1:100/p1/items/0/371", "t1:100/p2/items/0/372")
  }

  @Test
  def skipAndItsRecordSurviveRestarts(): Unit = {
    val input = newStream()
    val checkpoint = newCheckpoint()
    // A marker's Kafka offset is its marker_offset, which also orders the queue
    val t1Marker = readFrom(markerRow("t1", "100", 2), "markers", 0L)
    val q1 = startWithDrops(input, checkpoint)
    try awaitProcessed(q1, input.addData(
      t1Marker, readFrom(lineItemRow("t1", "100", "p1", 1, 1), "items", 371L),
      markerRow("t2", "200", 1), lineItemRow("t2", "200", "p20", 20, 2)))
    finally q1.stop()
    assertThat(CollectedBatches.eventSources.asScala.toSeq.asJava).isEmpty()

    // t1 was buffered before the restart; its audit rows still hold where it was read from
    val q2 = startWithDrops(input, checkpoint)
    try awaitProcessed(q2, input.addData(skipRow("t1", "100", 0L)))
    finally q2.stop()
    assertThat(CollectedBatches.dropped.asScala.toSeq.asJava).containsExactly(
      s"SKIPPED_BY_OPERATOR/MARKER/t1:100/null/null/markers/0/${t1Marker.marker_offset.get}",
      "SKIPPED_BY_OPERATOR/DATA_EVENT/t1:100/ORDER_LINE_ITEMS/p1/items/0/371")
    assertThat(CollectedBatches.eventSources.asScala.map(_.takeWhile(_ != '/')).toSeq.asJava).containsExactly("t2:200")

    // The record of the skip is read back: t1's input is late, not a replay, and t1 isn't queued again
    CollectedBatches.dropped.clear()
    val q3 = startWithDrops(input, checkpoint)
    try {
      awaitProcessed(q3, input.addData(markerRow("t1", "100", 2), readFrom(lineItemRow("t1", "100", "p2", 2, 1), "items", 400L)))
      awaitProcessed(q3, input.addData(markerRow("t3", "300", 1), lineItemRow("t3", "300", "p30", 30, 3)))
    } finally q3.stop()
    assertThat(CollectedBatches.dropped.asScala.map(_.split('/').take(3).mkString("/")).toSeq.sorted.asJava).containsExactly(
      "LATE_FOR_SKIPPED_TRANSACTION/DATA_EVENT/t1:100", "LATE_FOR_SKIPPED_TRANSACTION/MARKER/t1:100")
    assertThat(CollectedBatches.eventSources.asScala.map(_.takeWhile(_ != '/')).toSeq.asJava)
      .containsExactly("t2:200", "t3:300")
  }

  private def rootMessage(t: Throwable): String = {
    var c = t
    val sb = new StringBuilder
    while (c != null) { sb.append(c.getMessage).append('\n'); c = c.getCause }
    sb.toString
  }
}
