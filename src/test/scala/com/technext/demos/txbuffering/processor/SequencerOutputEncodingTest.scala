package com.technext.demos.txbuffering.processor

import org.apache.spark.sql.{Encoder, Encoders}
import org.apache.spark.sql.catalyst.encoders.encoderFor
import org.apache.spark.sql.types.StructType
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

import com.technext.demos.txbuffering.model.generic.{DataChangeEvent, DroppedEvent, KafkaSource}

class SequencerOutputEncodingTest {

  /** Columns of dropped_events that the sequencer fills (the sink adds droppedTs, droppedDate, batchId). */
  private val TableColumns = Seq(
    "itemKind", "reason", "droppedCount", "lastEmittedCsn", "xid", "csn",
    "kafkaTopic", "kafkaPartition", "kafkaOffset", "markerIndex",
    "tableName", "opType", "opTs", "pos", "before", "after",
    "markerEventCount", "markerTxTs", "dataCollections",
    "bufferedCounts", "bufferedOrders", "bufferedDetails", "bufferedLineItems", "rawValue", "jobName", "operatorReason")

  @Test
  def droppedEventBeanMatchesTheTableColumns(): Unit = {
    val schema = Encoders.bean(classOf[DroppedEvent]).schema
    assertThat(schema.fieldNames.sorted.toArray).containsExactly(TableColumns.sorted: _*)
    assertThat(schema("kafkaOffset").dataType.typeName).isEqualTo("long")
    assertThat(schema("kafkaPartition").nullable).isTrue
  }

  @Test
  def envelopeHasAllSides(): Unit = {
    val schema = Encoders.bean(classOf[SequencerOutput]).schema
    assertThat(schema.fieldNames.sorted.toArray).containsExactly("dropped", "kind", "status", "transaction")
    assertThat(schema("transaction").dataType.asInstanceOf[StructType].fieldNames.sorted.toArray)
      .containsExactly("csn", "events", "processedTs", "xid")
    assertThat(schema("dropped").dataType.isInstanceOf[StructType]).isTrue
  }

  @Test
  def kafkaSourceOfABufferedEventSurvivesEncoding(): Unit = {
    implicit val bean: Encoder[DataChangeEvent] = Encoders.bean(classOf[DataChangeEvent])
    val enc = encoderFor[DataChangeEvent]
    def roundTrip(e: DataChangeEvent): DataChangeEvent =
      enc.resolveAndBind().createDeserializer()(enc.createSerializer()(e))

    val e = Fixtures.order("x1", "100", "p1")
    assertThat(roundTrip(e).kafkaSource).isEqualTo(KafkaSource.Unknown)
    e.readFrom(KafkaSource("items", 0, 371L))
    assertThat(roundTrip(e).kafkaSource).isEqualTo(KafkaSource("items", 0, 371L))
  }

  @Test
  def statusSurvivesEncodingWithAndWithoutAHead(): Unit = {
    implicit val bean: Encoder[SequencerOutput] = Encoders.bean(classOf[SequencerOutput])
    val enc = encoderFor[SequencerOutput]
    def roundTrip(s: HeadStatus): HeadStatus =
      enc.resolveAndBind().createDeserializer()(enc.createSerializer()(SequencerOutput.ofStatus(s))).status

    val back = roundTrip(HeadStatus("x1", "500", Seq(("ORDERS", 2, 1), ("ORDER_LINE_ITEMS", 2, 3)), 212L))
    assertThat(back.hasHead).isTrue
    assertThat(s"${back.xid}:${back.csn} ${back.queuedBehind}").isEqualTo("x1:500 212")
    assertThat(back.tables.toArray.map(_.asInstanceOf[TableProgress]).map(t => s"${t.table}=${t.received}/${t.expected}"))
      .containsExactly("ORDERS=2/1", "ORDER_LINE_ITEMS=2/3")
    assertThat(roundTrip(HeadStatus.clear).hasHead).isFalse
  }
}
