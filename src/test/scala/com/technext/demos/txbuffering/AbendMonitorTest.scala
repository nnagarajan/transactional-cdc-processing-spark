package com.technext.demos.txbuffering

import java.nio.file.{Files, Paths}

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.ObjectMapper
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

import com.technext.demos.txbuffering.processor.HeadStatus

class AbendMonitorTest {

  private val Minute = 60 * 1000L
  private val Topics = Map("ORDERS" -> "orders", "ORDER_LINE_ITEMS" -> "items")
  private var nowMs = 1000000L
  private var batch = -1L

  private def newMonitor(limit: Option[Long] = Some(30 * Minute)) = new AbendMonitor(limit, Topics, () => nowMs)

  private def at(topic: String, offset: Long): String = s"""{"$topic":{"0":$offset}}"""
  private val OrdersRead = at("orders", 5) -> at("orders", 5)
  private val OrdersBehind = at("orders", 5) -> at("orders", 9)
  private val ItemsRead = at("items", 5) -> at("items", 5)
  private val ItemsBehind = at("items", 5) -> at("items", 9)
  private val AllRead = Seq(OrdersRead, ItemsRead)

  private def head(xid: String, items: Int, orders: Int = 1): HeadStatus =
    HeadStatus(xid, "500", Seq(("ORDERS", orders, 1), ("ORDER_LINE_ITEMS", items, 3)), 4L)

  /** A batch that ends `minutes` after the previous one. */
  private def step(m: AbendMonitor, minutes: Long, status: HeadStatus, sources: Seq[(String, String)] = AllRead): Boolean = {
    nowMs += minutes * Minute
    batch += 1
    m.onStatus(batch, status)
    m.onProgress(batch, sources)
    m.decision.isDefined
  }

  // ---- no progress ----

  @Test
  def missingEventStopsAtTheLimit(): Unit = {
    val m = newMonitor()
    assertThat(step(m, 0, head("x1", 2))).isFalse
    assertThat(step(m, 29, head("x1", 2))).isFalse
    assertThat(step(m, 1, head("x1", 2))).isTrue
    assertThat(m.decision.get.countedMs).isEqualTo(30 * Minute)
    assertThat(m.decision.get.head.xid).isEqualTo("x1")
    assertThat(m.decision.get.head.queuedBehind).isEqualTo(4L)
  }

  @Test
  def transactionThatIsStillArrivingKeepsRunning(): Unit = {
    val m = newMonitor()
    step(m, 0, head("x1", 0))
    step(m, 20, head("x1", 1))
    assertThat(step(m, 20, head("x1", 2))).isFalse
    assertThat(step(m, 5, head("x1", 2))).isFalse
    assertThat(step(m, 25, head("x1", 2))).isTrue
  }

  @Test
  def aDifferentHeadStartsAgain(): Unit = {
    val m = newMonitor()
    step(m, 0, head("t1", 2))
    step(m, 25, head("t1", 2))
    assertThat(step(m, 1, head("t2", 2))).isFalse
    assertThat(step(m, 29, head("t2", 2))).isFalse
    assertThat(step(m, 1, head("t2", 2))).isTrue
  }

  @Test
  def anotherTransactionAtTheSameCsnStartsAgain(): Unit = {
    val m = newMonitor()
    step(m, 0, head("x1", 0))
    step(m, 29, head("x1", 0))
    assertThat(step(m, 29, head("x2", 0))).isFalse
  }

  @Test
  def clearQueueStartsAgain(): Unit = {
    val m = newMonitor()
    step(m, 0, head("x1", 2))
    step(m, 29, head("x1", 2))
    step(m, 1, HeadStatus.clear)
    assertThat(step(m, 29, head("x1", 2))).isFalse
    assertThat(step(m, 29, head("x1", 2))).isFalse
  }

  @Test
  def neverStopsWhenOffOrWhenNothingIsQueued(): Unit = {
    val off = newMonitor(None)
    (1 to 4).foreach(_ => assertThat(step(off, 30, head("x1", 2))).isFalse)
    val empty = newMonitor()
    (1 to 4).foreach(_ => assertThat(step(empty, 30, HeadStatus.clear)).isFalse)
  }

  @Test
  def eachStartCountsFromZero(): Unit = {
    val first = newMonitor()
    step(first, 0, head("x1", 2))
    assertThat(step(first, 30, head("x1", 2))).isTrue

    // A restart has a new monitor, however long the transaction was blocked before
    val second = newMonitor()
    assertThat(step(second, 600, head("x1", 2))).isFalse
    assertThat(step(second, 29, head("x1", 2))).isFalse
    assertThat(step(second, 1, HeadStatus.clear)).isFalse // the republished event completed it
  }

  // ---- backlog ----

  @Test
  def backlogOfAShortTablePausesWithoutStartingAgain(): Unit = {
    val m = newMonitor()
    step(m, 0, head("x1", 2))
    step(m, 20, head("x1", 2)) // 20 minutes counted
    (1 to 4).foreach(_ => assertThat(step(m, 30, head("x1", 2), Seq(OrdersRead, ItemsBehind))).isFalse)
    // The time up to the first report without a backlog doesn't count either
    assertThat(step(m, 30, head("x1", 2))).isFalse
    assertThat(step(m, 9, head("x1", 2))).isFalse
    assertThat(step(m, 1, head("x1", 2))).isTrue
    assertThat(m.decision.get.countedMs).isEqualTo(30 * Minute)
  }

  @Test
  def backlogOfAnotherTopicStillCounts(): Unit = {
    val m = newMonitor()
    step(m, 0, head("x1", 2), Seq(OrdersBehind, ItemsRead))
    assertThat(step(m, 30, head("x1", 2), Seq(OrdersBehind, ItemsRead))).isTrue
  }

  @Test
  def backlogIsIgnoredWhenAnyTableHasTooManyEvents(): Unit = {
    val m = newMonitor()
    step(m, 0, head("x1", 2, orders = 2), Seq(OrdersBehind, ItemsBehind))
    assertThat(step(m, 30, head("x1", 2, orders = 2), Seq(OrdersBehind, ItemsBehind))).isTrue
  }

  @Test
  def unknownBacklogPauses(): Unit =
    Seq(Seq.empty, Seq(OrdersRead), Seq((null: String) -> (null: String)), Seq(at("items", 5) -> (null: String)),
      Seq("{not json" -> at("items", 5)), Seq("""{"items":5}""" -> """{"items":5}""")).foreach { sources =>
      val m = newMonitor()
      (1 to 4).foreach(_ => assertThat(step(m, 30, head("x1", 2), sources)).as(sources.toString).isFalse)
    }

  // ---- committed batches ----

  @Test
  def statusIsUsedOnlyOnceItsBatchIsReported(): Unit = {
    val m = newMonitor()
    m.onStatus(0L, head("x1", 2))
    m.onProgress(0L, AllRead)
    nowMs += 29 * Minute
    // Batch 1 completes x1, but hasn't been reported
    m.onStatus(1L, HeadStatus.clear)
    nowMs += Minute
    assertThat(m.decision.isEmpty).isTrue
    m.onProgress(1L, AllRead)
    assertThat(m.decision.isEmpty).isTrue
  }

  @Test
  def statusOfAnUnreportedBatchCannotStopTheQuery(): Unit = {
    val m = newMonitor()
    m.onStatus(5L, head("x1", 2))
    m.onProgress(4L, AllRead)
    nowMs += 60 * Minute
    m.onProgress(4L, AllRead)
    assertThat(m.decision.isEmpty).isTrue
  }

  @Test
  def batchWithoutAStatusKeepsTheHead(): Unit = {
    val m = newMonitor()
    step(m, 0, head("x1", 2))
    (1 to 2).foreach { _ =>
      nowMs += 15 * Minute
      batch += 1
      m.onProgress(batch, AllRead)
    }
    assertThat(m.decision.isDefined).isTrue
  }

  // ---- Kafka offsets ----

  private def sample(name: String): Seq[(String, String)] =
    new ObjectMapper().readTree(Files.readString(Paths.get(s"src/test/resources/kafka-progress/$name.json")))
      .elements().asScala.toSeq.map(n => n.get("endOffset").asText -> n.get("latestOffset").asText)

  @Test
  def recordedKafkaProgressIsUnderstood(): Unit = {
    val (orders, details) = ("dev.appuser.orders.json", "dev.appuser.order_details.json")
    assertThat(Backlog.of(orders, sample("capped"))).isEqualTo(Backlog.Behind)
    assertThat(Backlog.of(orders, sample("caughtup"))).isEqualTo(Backlog.CaughtUp)
    assertThat(Backlog.of(orders, sample("mixed-union"))).isEqualTo(Backlog.Behind)
    assertThat(Backlog.of(details, sample("mixed-union"))).isEqualTo(Backlog.CaughtUp)
    assertThat(Backlog.of("another.topic", sample("mixed-union"))).isEqualTo(Backlog.Unknown)
  }

  @Test
  def everyPartitionMustBeRead(): Unit = {
    def of(end: String, latest: String): Backlog = Backlog.of("t", Seq(end -> latest))
    assertThat(of("""{"t":{"0":5,"1":9}}""", """{"t":{"0":5,"1":9}}""")).isEqualTo(Backlog.CaughtUp)
    assertThat(of("""{"t":{"0":5,"1":8}}""", """{"t":{"0":5,"1":9}}""")).isEqualTo(Backlog.Behind)
    // A new partition hasn't been read yet; one missing from the latest offsets can't be judged
    assertThat(of("""{"t":{"0":5}}""", """{"t":{"0":5,"1":9}}""")).isEqualTo(Backlog.Behind)
    assertThat(of("""{"t":{"0":5,"1":9}}""", """{"t":{"0":5}}""")).isEqualTo(Backlog.Unknown)
    Seq("{}", """{"t":{}}""", """{"t":{"0":"x"}}""", "5", "").foreach(bad =>
      assertThat(of(bad, """{"t":{"0":5}}""")).as(bad).isEqualTo(Backlog.Unknown))
  }

  @Test
  def entitiesSharingATopicMustAllHaveReadIt(): Unit =
    assertThat(Backlog.of("items", Seq(ItemsRead, ItemsBehind))).isEqualTo(Backlog.Behind)
}
