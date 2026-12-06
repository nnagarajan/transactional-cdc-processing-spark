package com.technext.demos.txbuffering

import java.nio.file.Files
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.{Dataset, Encoder, Encoders, SparkSession}
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Assertions.{assertEquals, assertTrue}
import org.junit.jupiter.api.{AfterAll, BeforeAll, Test, TestInstance}

import com.technext.demos.txbuffering.model.spec.{Ddl, JobModel, TestModels}
import com.technext.demos.txbuffering.processor._

/**
 * Crashes around a skip, with the real operator, sink, Delta tables and checkpoint. Delta ignores
 * the writes of a rerun batch, so if its decisions differ from its first run's, transactions are
 * lost or written twice. Control requests are a stream of their own, as in stage 1, and a request
 * given at a restart is published before the query starts.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class SkipCrashRecoveryTest {

  /** What the batch that crashes does. Transactions are A:100, B:200, C:300 and D:400, in commit order. */
  private sealed trait Crashing
  /** Emits A and blocks at B. */
  private case object BlocksAtB extends Crashing
  /** Skips B and emits C and D; A was emitted before. */
  private case object SkipsB extends Crashing

  private sealed trait CrashPoint
  private case object AfterStreamWrite extends CrashPoint
  private case object AfterDroppedWrite extends CrashPoint

  private val Stream = "crash_stream"
  private val Dropped = "crash_dropped"
  private val ShortMs = 1L
  private val LongMs = 60 * 60 * 1000L

  private var spark: SparkSession = _

  @BeforeAll
  def startSpark(): Unit = {
    spark = SparkSession.builder().master("local[2]").appName("skip-crash-recovery")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.warehouse.dir", Files.createTempDirectory("crash-warehouse").toString)
      .getOrCreate()
    spark.sparkContext.setLogLevel("OFF") // every crash is logged with a long stack trace
  }

  @AfterAll
  def stopSpark(): Unit = if (spark != null) spark.stop()

  private val model: JobModel = TestModels.ordersModel.copy(streamTable = Stream)

  /** One pipeline: its inputs, checkpoint and tables, across restarts. */
  private class Pipeline(crashPoint: CrashPoint) {
    private implicit val session: SparkSession = spark
    private implicit val rowEncoder: Encoder[TestCdcRow] = Encoders.product[TestCdcRow]
    private val cdc = MemoryStream[TestCdcRow]
    private val control = MemoryStream[TestCdcRow]
    val checkpoint: String = Files.createTempDirectory("crash").toString
    private var markerOffset = 0L
    private var controlOffset = -1L
    private var query: StreamingQuery = _

    /** Crashes the next batch that emits a transaction. */
    val armed = new AtomicBoolean()
    /** Every run of every batch with output: (batch id, its transactions and drops). */
    val runs = new ConcurrentLinkedQueue[(Long, Seq[String])]()

    spark.sql(s"DROP TABLE IF EXISTS $Stream")
    spark.sql(s"DROP TABLE IF EXISTS $Dropped")
    TestModels.runDdl(spark, Ddl.streamDdl(model), "default")
    TestModels.runDdl(spark, new String(Files.readAllBytes(java.nio.file.Paths.get("db/create_dropped_events_table.deltalake.sql")))
      .replace("dropped_events", Dropped).replaceAll("(?s)TBLPROPERTIES \\(.*?\\);", ";"), "default")

    def marker(xid: String, csn: String, items: Int): TestCdcRow = {
      markerOffset += 1
      TestCdcRow(xid, csn, null, null, null, null, null, null, null, "METADATA", Some(items),
        Seq(TestDataCollection("ORDER_LINE_ITEMS", items)), Some(0), Some(markerOffset))
    }

    def item(xid: String, csn: String, pos: String): TestCdcRow =
      TestCdcRow(xid, csn, "APPUSER.ORDER_LINE_ITEMS", "I", null, null, pos, null,
        Map("LINE_ITEM_ID" -> "1", "ORDER_ID" -> csn, "VERSION" -> "1"), "ORDER_LINE_ITEMS", None, null, None, None)

    /** Publishes a request to skip B, as stage 1 does for its startup argument. */
    def requestSkip(minBlockedMs: Long): Unit = {
      controlOffset += 1
      control.addData(TestCdcRow(null, null, null, null, null, null, null, null, null, CdcRows.ControlEventType, None,
        null, None, None, source_topic = "control", source_partition = Some(0), source_offset = Some(controlOffset),
        raw_value = SkipRequest("orders", "B", "200", Some("INC-42"), minBlockedMs).toJson))
    }

    private def sink(droppedTable: String): CdcOutputSink = new CdcOutputSink(model,
      DroppedEventsSettings(enabled = true, droppedTable, summarizeReplays = false),
      () => CdcOutputSink.queryIdFromCheckpoint(spark, checkpoint))

    private def write(batch: Dataset[SequencerOutput], batchId: Long): Unit = {
      batch.persist()
      val transactions = TransactionOrderingProcessor.transactionsOf(batch)
        .as(Encoders.bean(classOf[EmittedTransaction])).collect().toSeq.map(t => s"emit ${t.xid}:${t.csn}")
      val drops = TransactionOrderingProcessor.droppedOf(batch).collect().toSeq
        .map(d => s"drop ${d.reason} ${d.itemKind} ${d.xid}:${d.csn} ${d.pos}")
      if (transactions.nonEmpty || drops.nonEmpty) runs.add((batchId, transactions ++ drops))

      if (transactions.nonEmpty && armed.compareAndSet(true, false)) crashPoint match {
        // The stream table is written first; the drop write then fails on a schema that doesn't exist
        case AfterStreamWrite => sink(s"no_such_schema.$Dropped").writeBatch(batch, batchId)
        case AfterDroppedWrite =>
          sink(Dropped).writeBatch(batch, batchId)
          throw new IllegalStateException("crash after both writes")
      } else sink(Dropped).writeBatch(batch, batchId)
    }

    def start(alertThresholdMs: Long): Unit =
      query = TransactionOrderingProcessor.orderTransactions(cdc.toDF().union(control.toDF()), model.trackedTables,
          alertThresholdMs, 60 * 1000L, jobName = "orders")
        .writeStream.option("checkpointLocation", checkpoint)
        .trigger(Trigger.ProcessingTime(100L))
        .foreachBatch((b: Dataset[SequencerOutput], id: Long) => write(b, id))
        .start()

    def stop(): Unit = if (query != null) query.stop()

    private def waitFor(what: String)(done: => Boolean): Unit = {
      val deadline = System.currentTimeMillis() + 60000L
      while (!done) {
        if (System.currentTimeMillis() > deadline) throw new AssertionError(s"Timed out waiting for $what")
        Thread.sleep(20L)
      }
    }

    /** Adds data and waits for the batch that read it to commit. */
    def feed(rows: TestCdcRow*): Unit = {
      val end = cdc.addData(rows).json
      awaitCommitted("data")(_.sources(0).endOffset == end)
    }

    def add(rows: TestCdcRow*): Unit = cdc.addData(rows)

    /** Waits for every published request to be processed. */
    def awaitRequests(): Unit = awaitCommitted("requests")(_.sources(1).endOffset == controlOffset.toString)

    private def awaitCommitted(what: String)(done: org.apache.spark.sql.streaming.StreamingQueryProgress => Boolean): Unit =
      waitFor(what) {
        query.exception.foreach(e => throw e)
        query.recentProgress.exists(done)
      }

    def awaitCrash(): Unit = {
      waitFor("the crash")(query.exception.isDefined)
      query.stop()
      assertThat(armed.get).isFalse
    }

    def streamXids: Seq[String] =
      spark.table(Stream).select("xid").collect().toSeq.map(_.getString(0)).sorted

    def droppedRows: Seq[String] =
      spark.table(Dropped).selectExpr("concat_ws(' ', reason, itemKind, concat(xid, ':', csn), pos)")
        .collect().toSeq.map(_.getString(0)).sorted

    /** Each Delta commit's CSNs, in commit order. */
    def csnsPerCommit: Seq[Seq[Long]] = {
      val versions = spark.sql(s"DESCRIBE HISTORY $Stream").select("version").collect().toSeq.map(_.getLong(0)).sorted
      val upTo = versions.map(v => spark.sql(s"SELECT csn FROM $Stream VERSION AS OF $v").collect().toSeq
        .map(_.getString(0).toLong).sorted)
      upTo.zip(Seq.empty[Long] +: upTo).map { case (now, before) => now.diff(before) }.filter(_.nonEmpty)
    }

    private def state(name: String): org.apache.spark.sql.DataFrame =
      spark.read.format("statestore").option("stateVarName", name).load(checkpoint)

    def keysIn(name: String, column: String = "user_map_key.value"): Seq[String] =
      state(name).selectExpr(s"CAST($column AS STRING)").collect().toSeq.map(_.getString(0)).sorted

    def lastEmittedCsn: String = state("cursor").select("value.lastEmittedCsn").collect().head.getString(0)
  }

  private def check(crashing: Crashing, crashPoint: CrashPoint, skipArgument: Boolean, newThresholdMs: Long): Unit = {
    val name = s"$crashing, $crashPoint, skip argument: $skipArgument, threshold: $ShortMs -> $newThresholdMs"
    val p = new Pipeline(crashPoint)
    import p.{item, marker}
    try {
      p.start(ShortMs)
      // The last event of B is missing. The duplicate gives the crashing batch a drop to write.
      val duplicate = item("D", "400", "d1")
      crashing match {
        case BlocksAtB =>
          p.feed(marker("A", "100", 1), marker("B", "200", 2), marker("C", "300", 1), marker("D", "400", 1),
            item("B", "200", "b1"), item("C", "300", "c1"), item("D", "400", "d1"))
          p.armed.set(true)
          p.add(item("A", "100", "a1"), duplicate)
        case SkipsB =>
          p.feed(marker("A", "100", 1), item("A", "100", "a1"))
          p.feed(marker("B", "200", 2), marker("C", "300", 1), marker("D", "400", 1),
            item("B", "200", "b1"), item("C", "300", "c1"), item("D", "400", "d1"))
          p.feed(duplicate) // a step with no emission, so B's blocked time has started
          p.armed.set(true)
          p.requestSkip(ShortMs)
      }
      p.awaitCrash()

      val (crashedBatch, firstRun) = p.runs.asScala.toSeq.last
      val expectedFirstRun = crashing match {
        case BlocksAtB => Seq("emit A:100")
        case SkipsB => Seq("emit C:300", "emit D:400")
      }
      assertThat(firstRun.filter(_.startsWith("emit")).asJava).as(name).isEqualTo(expectedFirstRun.asJava)
      val crashedStream = p.streamXids
      assertThat(crashedStream.asJava).as(s"$name: the stream table was written before the crash")
        .isEqualTo((if (crashing == BlocksAtB) Seq("A") else Seq("A", "C", "D")).asJava)

      // Restart as stage 1 does: publish the request, whose minimum is the new threshold, then start
      if (skipArgument) p.requestSkip(newThresholdMs)
      p.start(newThresholdMs)
      p.feed(item("orphan", "9999", "o1")) // unmarked, so it never affects the output
      if (skipArgument) p.awaitRequests()

      // The rerun made the same decision from the same input, whatever the restart's arguments
      val reruns = p.runs.asScala.toSeq.filter(_._1 == crashedBatch)
      assertEquals(2, reruns.size, s"$name: runs of the crashed batch")
      assertThat(reruns(1)._2.asJava).as(s"$name: rerun").isEqualTo(reruns.head._2.asJava)

      // After BlocksAtB, B only just became the head, so the restart's request is rejected. A later
      // one is accepted only if B has been blocked for the request's minimum.
      if (crashing == BlocksAtB && skipArgument) {
        assertThat(p.streamXids.asJava).as(s"$name: nothing behind B yet").isEqualTo(Seq("A").asJava)
        p.feed(item("orphan", "9999", "o2"))
        p.requestSkip(newThresholdMs)
        p.awaitRequests()
      }
      // B's missing event completes it, or arrives late if it was skipped
      p.feed(item("B", "200", "b2"))
    } finally p.stop()

    val skipped = crashing == SkipsB || (skipArgument && newThresholdMs == ShortMs)

    // Every transaction that wasn't skipped is in the stream table exactly once, in commit order
    assertThat(p.streamXids.asJava).as(s"$name: stream rows")
      .isEqualTo((if (skipped) Seq("A", "C", "D") else Seq("A", "B", "C", "D")).asJava)
    val commits = p.csnsPerCommit
    commits.zip(commits.drop(1)).foreach { case (earlier, later) =>
      assertTrue(earlier.max < later.min, s"$name: commit order $commits") }

    // Every drop is recorded exactly once
    val skipRows = Seq("LATE_FOR_SKIPPED_TRANSACTION DATA_EVENT B:200 b2",
      "SKIPPED_BY_OPERATOR DATA_EVENT B:200 b1", "SKIPPED_BY_OPERATOR MARKER B:200")
    assertThat(p.droppedRows.asJava).as(s"$name: dropped rows")
      .isEqualTo((Seq("DUPLICATE_EVENT DATA_EVENT D:400 d1") ++ (if (skipped) skipRows else Nil)).sorted.asJava)

    // State agrees with the tables: nothing is still queued, and only the orphan is still buffered
    assertEquals("400", p.lastEmittedCsn, s"$name: last emitted CSN")
    assertThat(p.keysIn("queue").asJava).as(s"$name: queue").isEmpty()
    assertThat(p.keysIn("transactions").asJava).as(s"$name: transactions").isEqualTo(Seq("orphan:9999").asJava)
    assertThat(p.keysIn("events").forall(_.startsWith("orphan:9999#"))).as(s"$name: events").isTrue
    assertThat(p.keysIn("positions").forall(_.startsWith("orphan:9999|"))).as(s"$name: positions").isTrue
    assertThat(p.keysIn("skipped").asJava).as(s"$name: skipped")
      .isEqualTo((if (skipped) Seq("B:200") else Nil).asJava)
  }

  private def checkAll(crashing: Crashing, crashPoint: CrashPoint): Unit =
    for (skipArgument <- Seq(false, true); threshold <- Seq(ShortMs, LongMs))
      check(crashing, crashPoint, skipArgument, threshold)

  @Test
  def crashAfterTheStreamWriteOfABatchThatBlocks(): Unit = checkAll(BlocksAtB, AfterStreamWrite)

  @Test
  def crashAfterTheDroppedWriteOfABatchThatBlocks(): Unit = checkAll(BlocksAtB, AfterDroppedWrite)

  @Test
  def crashAfterTheStreamWriteOfABatchThatSkips(): Unit = checkAll(SkipsB, AfterStreamWrite)

  @Test
  def crashAfterTheDroppedWriteOfABatchThatSkips(): Unit = checkAll(SkipsB, AfterDroppedWrite)
}
