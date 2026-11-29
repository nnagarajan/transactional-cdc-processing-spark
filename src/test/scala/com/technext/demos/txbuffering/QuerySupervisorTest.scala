package com.technext.demos.txbuffering

import java.nio.file.Files
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.{Dataset, Encoder, Encoders, SparkSession}
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.streaming.{StreamingQuery, StreamingQueryException, StreamingQueryListener, Trigger}
import org.assertj.core.api.Assertions.{assertThat, assertThatThrownBy}
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.{AfterAll, BeforeAll, BeforeEach, Test, TestInstance}

import com.technext.demos.txbuffering.processor.{EmittedTransaction, HeadStatus, SequencerOutput, TestCdcRow, TestDataCollection, TransactionOrderingProcessor}
import com.technext.demos.txbuffering.processor.Fixtures.OrdersTables

/** Stopping a blocked query from the driver, and restarting it, with the real stateful operator. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class QuerySupervisorTest {

  private var spark: SparkSession = _
  private val emitted = new ConcurrentLinkedQueue[String]()
  private var offset = 0L

  @BeforeAll
  def startSpark(): Unit = {
    spark = SparkSession.builder().master("local[2]").appName("query-supervisor-test")
      .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  @AfterAll
  def stopSpark(): Unit = if (spark != null) spark.stop()

  @BeforeEach
  def reset(): Unit = emitted.clear()

  // ---- the message ----

  private def message(tables: Seq[(String, Int, Int)]): String =
    BlockedTransactionException("orders", Abend(HeadStatus("x1", "500", tables, 212L), 30 * 60 * 1000L + 5000L)).getMessage

  @Test
  def messageForAShortHeadSaysHowToRecover(): Unit =
    assertThat(message(Seq(("ORDERS", 1, 1), ("ORDER_DETAILS", 1, 1), ("ORDER_LINE_ITEMS", 2, 3))))
      .contains("job orders").contains("x1:500").contains("30m 5s").contains("212 transaction(s) queued behind it")
      .contains("ORDERS: 1/1, ORDER_DETAILS: 1/1, ORDER_LINE_ITEMS: 2/3")
      .contains("republish the missing events")
      .contains("-Djob.ordering.skip-transaction=x1:500")
      .doesNotContain("Waiting can't complete it")

  @Test
  def messageForAnOverfilledHeadSaysWaitingCannotHelp(): Unit =
    assertThat(message(Seq(("ORDERS", 2, 1), ("ORDER_LINE_ITEMS", 2, 3))))
      .contains("ORDERS: 2/1").contains("Waiting can't complete it: ORDERS has more events")
      .contains("-Djob.ordering.skip-transaction=x1:500")
      .doesNotContain("republish")

  // ---- stopping ----

  private def marker(xid: String, csn: String, items: Int): TestCdcRow = {
    offset += 1
    TestCdcRow(xid, csn, null, null, null, null, null, null, null, "METADATA", Some(items),
      Seq(TestDataCollection("ORDER_LINE_ITEMS", items)), Some(0), Some(offset))
  }

  private def item(xid: String, csn: String, pos: String): TestCdcRow =
    TestCdcRow(xid, csn, "APPUSER.ORDER_LINE_ITEMS", "I", null, null, pos, null, Map("ORDER_ID" -> "1"),
      "ORDER_LINE_ITEMS", None, null, None, None)

  private def newStream(): MemoryStream[TestCdcRow] = {
    implicit val session: SparkSession = spark
    implicit val encoder: Encoder[TestCdcRow] = Encoders.product[TestCdcRow]
    MemoryStream[TestCdcRow]
  }

  private def start(input: MemoryStream[TestCdcRow], checkpoint: String, monitor: AbendMonitor)(
      onBatch: Seq[String] => Unit): StreamingQuery = {
    val write: (Dataset[SequencerOutput], Long) => Unit = (ds, batchId) => {
      ds.persist()
      try {
        val keys = TransactionOrderingProcessor.transactionsOf(ds).as(Encoders.bean(classOf[EmittedTransaction]))
          .collect().toSeq.map(t => s"${t.xid}:${t.csn}")
        onBatch(keys)
        keys.foreach(emitted.add)
        TransactionOrderingProcessor.statusOf(ds).collect().lastOption.foreach(monitor.onStatus(batchId, _))
      } finally ds.unpersist()
    }
    TransactionOrderingProcessor.orderTransactions(input.toDF(), OrdersTables, 10 * 60 * 1000L, 60 * 1000L)
      .writeStream.option("checkpointLocation", checkpoint).foreachBatch(write)
      .trigger(Trigger.ProcessingTime(100L)).start()
  }

  private def newMonitor(limitMs: Long): AbendMonitor =
    new AbendMonitor(Some(limitMs), Map("ORDER_LINE_ITEMS" -> "items"), () => System.nanoTime() / 1000000L)

  /** Like the production listener, but reports the items topic as read: a MemoryStream has no Kafka offsets. */
  private def caughtUp(monitor: AbendMonitor): StreamingQueryListener = new StreamingQueryListener {
    override def onQueryStarted(e: StreamingQueryListener.QueryStartedEvent): Unit = ()
    override def onQueryTerminated(e: StreamingQueryListener.QueryTerminatedEvent): Unit = ()
    override def onQueryProgress(e: StreamingQueryListener.QueryProgressEvent): Unit =
      monitor.onProgress(e.progress.batchId, Seq("""{"items":{"0":5}}""" -> """{"items":{"0":5}}"""))
  }

  private def withListener[T](listener: StreamingQueryListener)(body: => T): T = {
    spark.streams.addListener(listener)
    try body finally spark.streams.removeListener(listener)
  }

  private def waitFor(what: String)(done: => Boolean): Unit = {
    val deadline = System.currentTimeMillis() + 60000L
    while (!done) {
      if (System.currentTimeMillis() > deadline) throw new AssertionError(s"Timed out waiting for $what")
      Thread.sleep(20L)
    }
  }

  /** Restarts on the checkpoint with a generous limit, and feeds more input. */
  private def restartAndEmit(input: MemoryStream[TestCdcRow], checkpoint: String, expected: String*)(rows: TestCdcRow*): Unit = {
    val query = start(input, checkpoint, newMonitor(60000L))(_ => ())
    try {
      input.addData(rows)
      waitFor(s"$expected")(emitted.asScala.toSeq == expected || query.exception.isDefined)
      assertThat(query.exception.isEmpty).isTrue
    } finally query.stop()
    assertThat(emitted.asScala.toSeq.asJava).isEqualTo(expected.asJava)
  }

  @Test
  def blockedQueryIsStoppedAndARestartReadsTheRepublishedEvent(): Unit = {
    val input = newStream()
    val checkpoint = Files.createTempDirectory("supervisor").toString
    val monitor = newMonitor(500L)
    val sparkStopped = new AtomicBoolean()
    input.addData(marker("t1", "100", 2), marker("t2", "200", 1), item("t1", "100", "p1"), item("t2", "200", "p9"))
    withListener(caughtUp(monitor)) {
      val query = start(input, checkpoint, monitor)(_ => ())
      assertThatThrownBy(() => QuerySupervisor.await(query, monitor, "orders", () => {
        // The query is stopped before Spark
        assertThat(query.isActive).isFalse
        sparkStopped.set(true)
      }, pollMs = 50L))
        .isInstanceOf(classOf[BlockedTransactionException])
        .hasMessageContaining("t1:100").hasMessageContaining("ORDER_LINE_ITEMS: 1/2")
        .hasMessageContaining("1 transaction(s) queued behind it")
      assertThat(sparkStopped.get).isTrue
      assertThat(query.exception.isEmpty).as("the query must be stopped, not failed").isTrue
    }
    assertThat(emitted.isEmpty).isTrue

    restartAndEmit(input, checkpoint, "t1:100", "t2:200")(item("t1", "100", "p2"))
  }

  @Test
  def queryStoppedDuringABatchRerunsItOnce(): Unit = {
    val input = newStream()
    val checkpoint = Files.createTempDirectory("supervisor").toString
    val monitor = newMonitor(500L)
    val inBatch = new CountDownLatch(1)
    withListener(caughtUp(monitor)) {
      input.addData(marker("t1", "100", 2), item("t1", "100", "p1"))
      // The batch that emits t1 hangs before its output is written, until stop() interrupts it
      val query = start(input, checkpoint, monitor)(keys => if (keys.nonEmpty) {
        inBatch.countDown()
        Thread.sleep(60000L)
      })
      waitFor("the decision to stop")(monitor.decision.isDefined)
      input.addData(item("t1", "100", "p2"))
      assertThat(inBatch.await(60, TimeUnit.SECONDS)).isTrue
      assertThatThrownBy(() => QuerySupervisor.await(query, monitor, "orders", () => (), pollMs = 50L))
        .isInstanceOf(classOf[BlockedTransactionException])
      assertThat(query.exception.isEmpty).isTrue
    }
    assertThat(emitted.isEmpty).isTrue

    // The interrupted batch emits t1 once, and new input is read after it
    restartAndEmit(input, checkpoint, "t1:100", "t2:200")(marker("t2", "200", 1), item("t2", "200", "p9"))
  }

  @Test
  def productionListenerStopsAnOverfilledHead(): Unit = {
    val input = newStream()
    val monitor = newMonitor(500L)
    input.addData(marker("t1", "100", 1), item("t1", "100", "p1"), item("t1", "100", "p2"))
    withListener(QuerySupervisor.listener(monitor)) {
      val query = start(input, Files.createTempDirectory("supervisor").toString, monitor)(_ => ())
      assertThatThrownBy(() => QuerySupervisor.await(query, monitor, "orders", () => (), pollMs = 50L))
        .isInstanceOf(classOf[BlockedTransactionException])
        .hasMessageContaining("Waiting can't complete it")
    }
  }

  @Test
  def failuresOfTheQueryItselfAreThrownUnchanged(): Unit = {
    val input = newStream()
    val monitor = newMonitor(60000L)
    input.addData(marker("t1", "100", 0))
    val query = start(input, Files.createTempDirectory("supervisor").toString, monitor)(keys =>
      if (keys.nonEmpty) throw new IllegalStateException("write failed"))
    var sparkStopped = false
    assertThatThrownBy(() => QuerySupervisor.await(query, monitor, "orders", () => sparkStopped = true, pollMs = 50L))
      .isInstanceOf(classOf[StreamingQueryException]).hasMessageContaining("write failed")
    assertThat(sparkStopped).isFalse
  }

  @Test
  def aFailureWhileStoppingDoesNotHideTheBlockedTransaction(): Unit = {
    val input = newStream()
    val monitor = newMonitor(500L)
    input.addData(marker("t1", "100", 1))
    withListener(caughtUp(monitor)) {
      val query = start(input, Files.createTempDirectory("supervisor").toString, monitor)(_ => ())
      val e = assertThrows(classOf[BlockedTransactionException], () => QuerySupervisor.await(query, monitor, "orders",
        () => throw new IllegalStateException("stop failed"), pollMs = 50L))
      assertThat(e.getMessage).contains("t1:100")
      assertThat(e.getSuppressed.head.getMessage).isEqualTo("stop failed")
    }
  }
}
