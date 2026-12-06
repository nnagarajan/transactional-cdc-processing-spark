package com.technext.demos.txbuffering.processor

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import scala.jdk.CollectionConverters._

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.{Dataset, Encoder, Encoders, SparkSession}
import org.apache.spark.sql.execution.streaming.checkpointing.CheckpointFileManager.CancellableFSDataOutputStream
import org.apache.spark.sql.execution.streaming.checkpointing.FileSystemBasedCheckpointFileManager
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.streaming._
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.{AfterAll, BeforeAll, BeforeEach, Test, TestInstance}

/** One row per input value: the value, and the batch time the operator saw. */
case class ProbeOutput(value: String, batchTimeMs: Long)

/** Returns each input value with the operator's processing time; keeps a count, so it has state. */
class ProbeProcessor extends StatefulProcessor[String, String, ProbeOutput] {
  @transient private var count: ValueState[Long] = _

  override def init(outputMode: OutputMode, timeMode: TimeMode): Unit =
    count = getHandle.getValueState("count", Encoders.scalaLong, TTLConfig.NONE)

  override def handleInputRows(key: String, rows: Iterator[String], timerValues: TimerValues): Iterator[ProbeOutput] = {
    val now = timerValues.getCurrentProcessingTimeInMs()
    val values = rows.toVector
    count.update((if (count.exists()) count.get() else 0L) + values.size)
    values.iterator.map(ProbeOutput(_, now))
  }
}

/**
 * Delays writing each commit log entry. Progress events reach listeners asynchronously, so without
 * the delay a listener could see the entry even if Spark posted the event before writing it.
 */
class SlowCommitFileManager(path: HadoopPath, conf: Configuration)
    extends FileSystemBasedCheckpointFileManager(path, conf) {
  override def createAtomic(file: HadoopPath, overwriteIfPossible: Boolean): CancellableFSDataOutputStream = {
    if (file.getParent.getName == "commits") {
      SlowCommitFileManager.delayed.incrementAndGet()
      Thread.sleep(SlowCommitFileManager.DelayMs)
    }
    super.createAtomic(file, overwriteIfPossible)
  }
}

object SlowCommitFileManager {
  val DelayMs = 1500L
  val delayed = new AtomicInteger()
}

/**
 * Spark behavior that stopping a blocked stage 1, and deciding skips, depend on: progress is
 * reported only after a batch commits, a stopped query can be restarted, and a rerun batch has the
 * input and batch time of its first run.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class SparkRestartBehaviorTest {

  private val FileManagerKey = "spark.sql.streaming.checkpointFileManagerClass"
  private val Table = "restart_probe"

  private var spark: SparkSession = _

  /** Every foreachBatch call: (batch id, values, batch times). */
  private val calls = new ConcurrentLinkedQueue[(Long, Set[String], Set[Long])]()

  @BeforeAll
  def startSpark(): Unit = {
    spark = SparkSession.builder()
      .master("local[2]")
      .appName("spark-restart-behavior")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .config("spark.sql.streaming.stateStore.providerClass",
        "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.warehouse.dir", Files.createTempDirectory("restart-warehouse").toString)
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  @AfterAll
  def stopSpark(): Unit = if (spark != null) spark.stop()

  @BeforeEach
  def reset(): Unit = calls.clear()

  // ---- plumbing ----

  private def newStream(): MemoryStream[String] = {
    implicit val session: SparkSession = spark
    implicit val encoder: Encoder[String] = Encoders.STRING
    MemoryStream[String]
  }

  private def newCheckpoint(): String = Files.createTempDirectory("restart-behavior").toString

  private def start(input: MemoryStream[String], checkpoint: String, triggerMs: Long = 100L)(
      onBatch: (Seq[ProbeOutput], Long) => Unit): StreamingQuery = {
    implicit val stringEncoder: Encoder[String] = Encoders.STRING
    implicit val outputEncoder: Encoder[ProbeOutput] = Encoders.product[ProbeOutput]
    val grouped = input.toDS().groupByKey((_: String) => "all")
      .asInstanceOf[org.apache.spark.sql.classic.KeyValueGroupedDataset[String, String]]
    val output = grouped.transformWithState(new ProbeProcessor, TimeMode.ProcessingTime(), OutputMode.Append())
    val write: (Dataset[ProbeOutput], Long) => Unit = (ds, batchId) => {
      val rows = ds.collect().toSeq
      if (rows.nonEmpty) calls.add((batchId, rows.map(_.value).toSet, rows.map(_.batchTimeMs).toSet))
      onBatch(rows, batchId)
    }
    output.writeStream
      .option("checkpointLocation", checkpoint)
      .outputMode(OutputMode.Append())
      .trigger(Trigger.ProcessingTime(triggerMs))
      .foreachBatch(write)
      .start()
  }

  private def waitFor(what: String)(done: => Boolean): Unit = {
    val deadline = System.currentTimeMillis() + 60000L
    while (!done) {
      if (System.currentTimeMillis() > deadline) throw new AssertionError(s"Timed out waiting for $what")
      Thread.sleep(20L)
    }
  }

  private def committed(checkpoint: String, batchId: Long): Boolean =
    Files.exists(Paths.get(checkpoint, "commits", batchId.toString))

  private def offsets(checkpoint: String, batchId: Long): String = {
    val file: Path = Paths.get(checkpoint, "offsets", batchId.toString)
    new String(Files.readAllBytes(file), StandardCharsets.UTF_8)
  }

  private def callsWith(value: String): Seq[(Long, Set[String], Set[Long])] =
    calls.asScala.toSeq.filter(_._2.contains(value))

  // ---- 1.1 ----

  @Test
  def progressIsReportedOnlyAfterTheBatchCommits(): Unit = {
    val checkpoint = newCheckpoint()
    val committedAtProgress = new ConcurrentHashMap[Long, Boolean]()
    val listener = new StreamingQueryListener {
      override def onQueryStarted(e: StreamingQueryListener.QueryStartedEvent): Unit = ()
      override def onQueryTerminated(e: StreamingQueryListener.QueryTerminatedEvent): Unit = ()
      override def onQueryProgress(e: StreamingQueryListener.QueryProgressEvent): Unit =
        committedAtProgress.putIfAbsent(e.progress.batchId, committed(checkpoint, e.progress.batchId))
    }
    spark.conf.set(FileManagerKey, classOf[SlowCommitFileManager].getName)
    SlowCommitFileManager.delayed.set(0)
    spark.streams.addListener(listener)
    try {
      val input = newStream()
      input.addData("a")
      val query = start(input, checkpoint)((_, _) => ())
      try {
        waitFor("progress of batch 0")(committedAtProgress.containsKey(0L))
        input.addData("b")
        waitFor("progress of 3 batches")(committedAtProgress.size >= 3)
      } finally query.stop()
    } finally {
      spark.streams.removeListener(listener)
      spark.conf.unset(FileManagerKey)
    }
    // Otherwise no commit was delayed, and the next assertion proves nothing
    assertThat(SlowCommitFileManager.delayed.get).isGreaterThanOrEqualTo(3)
    assertThat(committedAtProgress.asScala.toMap.filterNot(_._2).keys.toSeq.sorted.asJava)
      .as("batches whose progress was reported before they were committed").isEmpty()
  }

  @Test
  def queryStoppedBetweenBatchesReadsNewInputAfterARestart(): Unit = {
    val input = newStream()
    val checkpoint = newCheckpoint()
    input.addData("a")
    // A long interval leaves the query idle between batches once batch 0 has committed
    val first = start(input, checkpoint, triggerMs = 60000L)((_, _) => ())
    try {
      waitFor("batch 0 to commit")(committed(checkpoint, 0L))
      waitFor("the query to be idle")(!first.status.isTriggerActive)
      assertThat(Files.exists(Paths.get(checkpoint, "offsets", "1"))).isFalse
    } finally first.stop()
    assertThat(first.exception.isEmpty).isTrue

    input.addData("b")
    val second = start(input, checkpoint)((_, _) => ())
    try waitFor("b")(callsWith("b").nonEmpty)
    finally second.stop()
    assertThat(callsWith("a").size).isEqualTo(1)
    assertThat(callsWith("b").size).isEqualTo(1)
  }

  @Test
  def queryStoppedDuringABatchRerunsItAndThenReadsNewInput(): Unit = {
    val input = newStream()
    val checkpoint = newCheckpoint()
    val inBatch = new CountDownLatch(1)
    input.addData("a")
    val first = start(input, checkpoint) { (rows, _) =>
      if (rows.exists(_.value == "a")) {
        inBatch.countDown()
        Thread.sleep(60000L) // until stop() interrupts it
      }
    }
    try assertThat(inBatch.await(60, TimeUnit.SECONDS)).isTrue
    finally first.stop()
    assertThat(first.exception.isEmpty).as("stop() must not be reported as a failure").isTrue
    val interrupted = callsWith("a").head._1
    assertThat(committed(checkpoint, interrupted)).isFalse

    input.addData("b")
    val second = start(input, checkpoint)((_, _) => ())
    try {
      waitFor("b")(callsWith("b").nonEmpty)
      waitFor("the interrupted batch to commit")(committed(checkpoint, interrupted))
    } finally second.stop()

    // The interrupted batch ran again with only its own input; new input came in a later batch
    assertThat(callsWith("a").map(_._1).asJava).containsExactly(interrupted, interrupted)
    assertThat(callsWith("a").map(_._2).toSet.size).isEqualTo(1)
    assertThat(callsWith("a").last._2.contains("b")).isFalse
    assertThat(callsWith("b").head._1).isGreaterThan(interrupted)
  }

  // ---- 1.2 ----

  @Test
  def rerunBatchKeepsItsInputAndBatchTime(): Unit = {
    val input = newStream()
    val checkpoint = newCheckpoint()
    spark.sql(s"DROP TABLE IF EXISTS $Table")
    spark.sql(s"CREATE TABLE $Table (value STRING, batchTimeMs BIGINT) USING DELTA")

    def write(rows: Seq[ProbeOutput], batchId: Long): Unit =
      if (rows.nonEmpty)
        spark.createDataFrame(rows).write.format("delta").mode("append")
          .option("txnAppId", "restart-probe").option("txnVersion", batchId).saveAsTable(Table)

    input.addData("a")
    val first = start(input, checkpoint) { (rows, batchId) =>
      write(rows, batchId)
      if (rows.nonEmpty) throw new IllegalStateException("crash after the Delta write")
    }
    try waitFor("the first run to fail")(first.exception.nonEmpty)
    finally first.stop()
    val (batchId, values, firstTimes) = callsWith("a").head
    val firstOffsets = offsets(checkpoint, batchId)
    assertThat(committed(checkpoint, batchId)).isFalse
    assertThat(spark.table(Table).count()).isEqualTo(1L)

    val waitMs = 3000L
    Thread.sleep(waitMs)
    val restartedAt = System.currentTimeMillis()
    input.addData("b")
    val second = start(input, checkpoint)(write)
    try waitFor("b to be written")(callsWith("b").nonEmpty && spark.table(Table).count() >= 2L)
    finally second.stop()

    val rerun = callsWith("a").last
    assertThat(callsWith("a").size).isEqualTo(2)
    assertThat(rerun._1).isEqualTo(batchId)
    assertThat(rerun._2).isEqualTo(values)
    assertThat(offsets(checkpoint, batchId)).isEqualTo(firstOffsets)
    assertThat(rerun._3).as("batch time of the rerun").isEqualTo(firstTimes)
    // The clock did move on: the rerun's time is from before the wait, and the next batch's is not
    assertThat(rerun._3.max).isLessThanOrEqualTo(restartedAt - waitMs)
    assertThat(callsWith("b").head._3.min).isGreaterThanOrEqualTo(restartedAt)
    // The rerun's Delta write was a no-op
    assertThat(spark.table(Table).filter("value = 'a'").count()).isEqualTo(1L)
  }
}
