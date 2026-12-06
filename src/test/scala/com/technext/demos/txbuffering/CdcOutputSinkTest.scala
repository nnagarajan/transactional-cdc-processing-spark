package com.technext.demos.txbuffering

import java.nio.file.{Files, Path}
import java.{util => ju}

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.{Dataset, Encoders, Row, SparkSession}
import org.apache.spark.sql.types.StructType
import org.apache.logging.log4j.Level
import org.assertj.core.api.Assertions.{assertThat, assertThatThrownBy}
import org.junit.jupiter.api.{AfterAll, BeforeAll, BeforeEach, Test, TestInstance}

import com.technext.demos.txbuffering.model.generic.{DataChangeEvent, DroppedEvent, KafkaSource}
import com.technext.demos.txbuffering.model.generic.DroppedEvent.Reason
import com.technext.demos.txbuffering.model.spec.{Ddl, JobModel, Schemas, TestModels}
import com.technext.demos.txbuffering.processor.{EmittedTransaction, Fixtures, HeadStatus, SequencerOutput}

/** The two-table micro-batch sink, against local Delta tables. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class CdcOutputSinkTest {

  private var spark: SparkSession = _
  private val Stream = "orders_out"
  private val Dropped = "dropped_out"

  @BeforeAll
  def startSpark(): Unit = {
    spark = SparkSession.builder()
      .master("local[1]")
      .appName("cdc-output-sink-test")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.warehouse.dir", Files.createTempDirectory("sink-warehouse").toString)
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
  }

  @AfterAll
  def stopSpark(): Unit = if (spark != null) spark.stop()

  @BeforeEach
  def recreateTables(): Unit = {
    spark.sql(s"DROP TABLE IF EXISTS $Dropped")
    createStreamTable(model)
  }

  private def model: JobModel = TestModels.ordersModel.copy(streamTable = Stream)

  private def createStreamTable(m: JobModel): Unit =
    TestModels.runDdl(spark, Ddl.streamDdl(m), "default")

  // ---- builders ----

  private def transaction(xid: String, csn: String, events: DataChangeEvent*): SequencerOutput = {
    val t = new EmittedTransaction()
    t.xid = xid
    t.csn = csn
    t.processedTs = "2026-11-26T10:00:00Z"
    t.events = new ju.ArrayList[DataChangeEvent](events.asJava)
    SequencerOutput.ofTransaction(t)
  }

  private def order(xid: String, csn: String, orderId: Int = 1): SequencerOutput =
    transaction(xid, csn, Fixtures.order(xid, csn, "p1", orderId = orderId))

  private def drop(xid: String, csn: String): SequencerOutput = {
    val d = new DroppedEvent()
    d.itemKind = DroppedEvent.ItemKind.DataEvent
    d.reason = Reason.ReplayBelowCursor
    d.xid = xid
    d.csn = csn
    d.lastEmittedCsn = "900"
    KafkaSource("dev.appuser.orders.json", 0, 42L).applyTo(d)
    SequencerOutput.ofDropped(d)
  }

  private def skipped(xid: String, csn: String, reason: String): SequencerOutput =
    SequencerOutput.ofDropped(DroppedEvent.ofSkippedMarker(Fixtures.marker(xid, csn, orders = 1), Seq("ORDERS" -> 0),
      Some(reason), "400", KafkaSource("markers", 0, 12L)))

  private def batch(rows: SequencerOutput*): Dataset[SequencerOutput] =
    spark.createDataset(rows)(Encoders.bean(classOf[SequencerOutput]))

  private def sink(enabled: Boolean, prefix: String = "query-1", m: JobModel = model): CdcOutputSink =
    new CdcOutputSink(m, DroppedEventsSettings(enabled, Dropped, summarizeReplays = false), () => prefix)

  private def count(table: String): Long = spark.table(table).count()

  // ---- writes ----

  @Test
  def ordersAndDropsGoToTheirTablesOnce(): Unit = {
    val b = batch(order("a", "100"), order("b", "200", orderId = 2), drop("z", "50"))
    val s = sink(enabled = true)

    s.writeBatch(b, 0L)
    s.writeBatch(b, 0L) // retried batch: both writes are skipped

    assertThat(count(Stream)).isEqualTo(2L)
    assertThat(count(Dropped)).isEqualTo(1L)
    // Timestamps are checked in SQL: decoding them in the test JVM needs extra --add-opens.
    val row = spark.table(Dropped)
      .selectExpr("batchId", "reason", "kafkaOffset", "jobName", "droppedDate IS NOT NULL AS hasDate",
        "droppedTs IS NOT NULL AS hasTs").collect().head
    assertThat(row.getAs[Long]("batchId")).isEqualTo(0L)
    assertThat(row.getAs[String]("reason")).isEqualTo(Reason.ReplayBelowCursor)
    assertThat(row.getAs[Long]("kafkaOffset")).isEqualTo(42L)
    assertThat(row.getAs[String]("jobName")).isEqualTo("orders")
    assertThat(row.getAs[Boolean]("hasDate")).isTrue
    assertThat(row.getAs[Boolean]("hasTs")).isTrue

    s.writeBatch(batch(order("c", "300", orderId = 3)), 1L) // next batch is written
    assertThat(count(Stream)).isEqualTo(3L)
  }

  @Test
  def streamRecordsAreShapedFromTheModel(): Unit = {
    sink(enabled = false).writeBatch(batch(order("a", "100", orderId = 7)), 0L)
    val row = spark.table(Stream).collect().head
    assertThat(row.getAs[Double]("orderId")).isEqualTo(7.0)
    assertThat(row.getAs[String]("dwhProcessedTs")).isEqualTo("2026-11-26T10:00:00Z")
    assertThat(row.getSeq[Row](row.fieldIndex("orders")).head.getAs[Double]("version")).isEqualTo(1.0)
    assertThat(row.getSeq[Row](row.fieldIndex("lineItems")).isEmpty).isTrue
  }

  @Test
  def retryAfterTheDropWriteFailedWritesOnlyTheDrops(): Unit = {
    val b = batch(order("a", "100"), drop("z", "50"))
    // First attempt: orders committed, the dropped-events write never happened (simulated by
    // writing with recording disabled).
    sink(enabled = false).writeBatch(b, 0L)
    assertThat(spark.catalog.tableExists(Dropped)).isFalse

    sink(enabled = true).writeBatch(b, 0L)

    assertThat(count(Stream)).isEqualTo(1L)
    assertThat(count(Dropped)).isEqualTo(1L)
  }

  @Test
  def disabledWritesOnlyOrders(): Unit = {
    sink(enabled = false).writeBatch(batch(order("a", "100"), drop("z", "50")), 0L)

    assertThat(count(Stream)).isEqualTo(1L)
    assertThat(spark.catalog.tableExists(Dropped)).isFalse
  }

  @Test
  def skipWithRecordingDisabledWritesNothingUntilItIsEnabled(): Unit = {
    val b = batch(order("c", "600"), skipped("x1", "500", "INC-42"))
    // Recording stays off in two runs of the batch, as after an automatic restart
    (1 to 2).foreach { _ =>
      assertThatThrownBy(() => sink(enabled = false).writeBatch(b, 0L))
        .hasMessageContaining("job.output.dropped-events.enabled = true")
        .hasMessageContaining("Nothing was written")
      assertThat(count(Stream)).isEqualTo(0L)
      assertThat(spark.catalog.tableExists(Dropped)).isFalse
    }

    sink(enabled = true).writeBatch(b, 0L)

    assertThat(count(Stream)).isEqualTo(1L)
    assertThat(spark.table(Dropped).select("reason").collect().head.getString(0)).isEqualTo(Reason.SkippedByOperator)
  }

  @Test
  def statusIsHandedOverAfterTheWritesAndNeverWritten(): Unit = {
    val seen = scala.collection.mutable.Buffer[String]()
    val s = new CdcOutputSink(model, DroppedEventsSettings(enabled = true, Dropped, summarizeReplays = false),
      () => "query-1", (batchId, status) => seen += s"$batchId ${status.xid}:${status.csn} rows=${count(Stream)}+${count(Dropped)}")
    val head = SequencerOutput.ofStatus(HeadStatus("x1", "500", Seq(("ORDERS", 0, 1)), 2L))

    s.writeBatch(batch(order("a", "100"), drop("z", "50"), head), 0L)
    s.writeBatch(batch(head), 1L)
    s.writeBatch(batch(order("b", "200", orderId = 2)), 2L) // no step ran, so there is no status

    assertThat(seen.toArray).containsExactly("0 x1:500 rows=1+1", "1 x1:500 rows=1+1")
    assertThat(count(Stream)).isEqualTo(2L)
    assertThat(count(Dropped)).isEqualTo(1L)
  }

  @Test
  def statusIsNotHandedOverWhenAWriteFails(): Unit = {
    var called = false
    val s = new CdcOutputSink(model.copy(streamTable = "no_such_schema.orders"),
      DroppedEventsSettings(enabled = false, Dropped, summarizeReplays = false), () => "q", (_, _) => called = true)
    assertThatThrownBy(() => s.writeBatch(batch(order("a", "100"), SequencerOutput.ofStatus(HeadStatus.clear)), 0L))
    assertThat(called).isFalse
  }

  @Test
  def aNewCheckpointIsNotSkipped(): Unit = {
    sink(enabled = true, prefix = "query-1").writeBatch(batch(order("a", "100")), 0L)
    // A new checkpoint has a new query id and restarts batch ids at 0.
    sink(enabled = true, prefix = "query-2").writeBatch(batch(order("b", "200")), 0L)

    assertThat(count(Stream)).isEqualTo(2L)
  }

  @Test
  def queryIdIsReadFromTheCheckpoint(): Unit = {
    val dir: Path = Files.createTempDirectory("ckpt")
    Files.writeString(dir.resolve("metadata"), """{"id":"0e62ffd8-1111-2222-3333-444455556666"}""" + "\n")

    assertThat(CdcOutputSink.queryIdFromCheckpoint(spark, dir.toUri.toString))
      .isEqualTo("0e62ffd8-1111-2222-3333-444455556666")
  }

  // ---- batch summary ----

  private def summaries(log: LogCapture): Array[String] = log.infos("Processed batch").toArray

  @Test
  def summaryIsLoggedAfterTheWritesWithANumericCsnRange(): Unit = LogCapture.at(Level.INFO) { log =>
    val two = transaction("b", "1000", Fixtures.order("b", "1000", "p1", orderId = 2), Fixtures.lineItem("b", "1000", "p2", 1, 2))
    var loggedBeforeStatus = -1
    val s = new CdcOutputSink(model, DroppedEventsSettings(enabled = true, Dropped, summarizeReplays = false),
      () => "query-1", (_, _) => loggedBeforeStatus = summaries(log).length)
    val b = batch(two, order("a", "900"), drop("z", "50"), SequencerOutput.ofStatus(HeadStatus.clear))
    s.writeBatch(b, 12L)
    val expected = "Processed batch 12: 2 transaction(s), 3 event(s), CSN 900 to 1000; 1 drop record(s)"
    assertThat(summaries(log)).containsExactly(expected)
    assertThat(loggedBeforeStatus).isEqualTo(1)

    s.writeBatch(b, 12L) // a rerun writes nothing, but is processed again
    assertThat(summaries(log)).containsExactly(expected, expected)
    assertThat(count(Stream)).isEqualTo(2L)
  }

  @Test
  def summaryOfDropsHasNoCsnRangeAndAnIdleBatchHasNoSummary(): Unit = LogCapture.at(Level.INFO) { log =>
    sink(enabled = false).writeBatch(batch(SequencerOutput.ofStatus(HeadStatus.clear)), 0L)
    assertThat(summaries(log)).isEmpty()
    // Counted even when drops aren't recorded
    sink(enabled = false).writeBatch(batch(drop("z", "50")), 1L)
    assertThat(summaries(log)).containsExactly("Processed batch 1: 0 transaction(s), 0 event(s); 1 drop record(s)")
  }

  @Test
  def failedWriteLogsNoSummary(): Unit = LogCapture.at(Level.INFO) { log =>
    val m = model.copy(streamTable = "no_such_schema.orders")
    assertThatThrownBy(() => sink(enabled = false, m = m).writeBatch(batch(order("a", "100")), 0L))
    // The stream write succeeds, but the drop write fails
    spark.sql(s"CREATE TABLE $Dropped (xid INT) USING DELTA")
    assertThatThrownBy(() => sink(enabled = true).writeBatch(batch(order("a", "100"), drop("z", "50")), 0L))
    assertThat(summaries(log)).isEmpty()
  }

  @Test
  def summaryStartsNoJobWhenItIsHidden(): Unit = {
    val idle = batch(SequencerOutput.ofStatus(HeadStatus.clear))
    def jobs(level: Level): Int =
      LogCapture.at(level)(_ => SparkJobs.count(spark)(sink(enabled = false).writeBatch(idle, 0L)))
    jobs(Level.WARN) // warm up
    val hidden = jobs(Level.WARN)
    assertThat(jobs(Level.OFF)).isEqualTo(hidden)
    assertThat(jobs(Level.INFO)).isGreaterThan(hidden)
  }

  @Test
  def sparkRefusesAnInvalidLogLevel(): Unit =
    // Both apps pass spark.log-level to this call, stage 1 before it can publish a skip request
    assertThatThrownBy(() => spark.sparkContext.setLogLevel("DEBGU")).hasMessageContaining("DEBGU")

  // ---- 5.3 transform ----

  @Test
  def derivedColumnIsFilledByTheTransform(): Unit = {
    val m = TestModels.ordersWithDerivedColumn("com.technext.demos.txbuffering.transforms.TotalWithTaxTransform")
      .copy(streamTable = "orders_taxed")
    createStreamTable(m)
    val e = Fixtures.event("a", "100", "ORDERS", "p1", after = Map("ORDER_ID" -> "1", "VERSION" -> "1", "TOTAL_AMOUNT" -> "10"))
    sink(enabled = false, m = m).writeBatch(batch(transaction("a", "100", e)), 0L)
    val written = spark.table("orders_taxed").collect().head
    val element = written.getSeq[Row](written.fieldIndex("orders")).head
    assertThat(element.getAs[Double]("totalWithTax")).isEqualTo(12.0)
  }

  @Test
  def transformThatChangesTheSchemaFailsTheBatchAndWritesNothing(): Unit = {
    val m = TestModels.ordersWithDerivedColumn("com.technext.demos.txbuffering.transforms.DropStatusTransform")
      .copy(streamTable = "orders_dropped_status")
    createStreamTable(m)
    assertThatThrownBy(() => sink(enabled = false, m = m).writeBatch(batch(order("a", "100")), 0L))
      .hasMessageContaining("orderStatus")
      .hasMessageContaining("Nothing was written")
    assertThat(count("orders_dropped_status")).isEqualTo(0L)
  }

  // ---- 5.5 startup schema check ----

  @Test
  def tableCreatedFromStaleDdlIsRefusedNamingTheColumn(): Unit = {
    // The table was created before the model gained column priority
    val stale = StructType(Schemas.streamSchema(model).fields.filterNot(_.name == "lineItems"))
    spark.sql("DROP TABLE IF EXISTS stale_stream")
    spark.createDataFrame(spark.sparkContext.emptyRDD[Row], stale).write.format("delta").saveAsTable("stale_stream")
    assertThatThrownBy(() => CdcOutputSink.requireTableSchema(spark, "stale_stream", Schemas.streamSchema(model), "orders"))
      .hasMessageContaining("stale_stream")
      .hasMessageContaining("lineItems: missing")
  }

  @Test
  def missingTableIsRefused(): Unit =
    assertThatThrownBy(() => CdcOutputSink.requireTableSchema(spark, "no_such_table", Schemas.streamSchema(model), "orders"))
      .hasMessageContaining("no_such_table does not exist")

  @Test
  def matchingTableIsAccepted(): Unit =
    CdcOutputSink.requireTableSchema(spark, Stream, Schemas.streamSchema(model), "orders")

  // ---- 4.4 dropped-events columns ----

  @Test
  def droppedEventsTableWithoutTheNewColumnsIsRefused(): Unit = {
    spark.sql(s"CREATE TABLE $Dropped (xid STRING, reason STRING) USING DELTA")
    assertThatThrownBy(() => CdcOutputSink.checkDroppedEventsTable(spark, DroppedEventsSettings(enabled = true, Dropped, summarizeReplays = false)))
      .hasMessageContaining("jobName, bufferedCounts, operatorReason")
      .hasMessageContaining("db/alter_dropped_events_add_job.sql and db/alter_dropped_events_add_operator_reason.sql")
  }

  private def shippedDroppedEventsDdl: String =
    new String(Files.readAllBytes(java.nio.file.Paths.get("db/create_dropped_events_table.deltalake.sql")))
      .replace("dropped_events", Dropped).replaceAll("(?s)TBLPROPERTIES \\(.*?\\);", ";")

  @Test
  def droppedEventsTableIsAcceptedOnceTheMigrationScriptAddsOperatorReason(): Unit = {
    val settings = DroppedEventsSettings(enabled = true, Dropped, summarizeReplays = false)
    val previous = shippedDroppedEventsDdl.replaceAll(",\\s*-- Added with blocked[^\n]*\n\\s*operatorReason[^\n]*", "")
    TestModels.runDdl(spark, previous, "default")
    assertThat(spark.table(Dropped).schema.fieldNames.contains("operatorReason")).isFalse
    assertThatThrownBy(() => CdcOutputSink.checkDroppedEventsTable(spark, settings))
      .hasMessageContaining("lacks column(s) operatorReason.")
      .hasMessageContaining("with db/alter_dropped_events_add_operator_reason.sql.")

    val script = new String(Files.readAllBytes(java.nio.file.Paths.get("db/alter_dropped_events_add_operator_reason.sql")))
    TestModels.runDdl(spark, script.replace("dropped_events", Dropped), "default")
    CdcOutputSink.checkDroppedEventsTable(spark, settings)

    sink(enabled = true).writeBatch(batch(skipped("x1", "500", "INC-42")), 0L)
    assertThat(spark.table(Dropped).select("operatorReason").collect().head.getString(0)).isEqualTo("INC-42")
  }

  @Test
  def droppedEventsTableFromTheShippedDdlIsAccepted(): Unit = {
    val ddl = new String(Files.readAllBytes(java.nio.file.Paths.get("db/create_dropped_events_table.deltalake.sql")))
      .replace("dropped_events", Dropped)
    TestModels.runDdl(spark, ddl.replaceAll("(?s)TBLPROPERTIES \\(.*?\\);", ";"), "default")
    CdcOutputSink.checkDroppedEventsTable(spark, DroppedEventsSettings(enabled = true, Dropped, summarizeReplays = false))
    // The shipped DDL holds every column the sequencer writes
    val columns = spark.table(Dropped).schema.fieldNames.toSet
    Encoders.bean(classOf[DroppedEvent]).schema.fieldNames.foreach(f => assertThat(columns.contains(f)).as(f).isTrue)
  }
}
