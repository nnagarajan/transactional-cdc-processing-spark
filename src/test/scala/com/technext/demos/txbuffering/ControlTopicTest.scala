package com.technext.demos.txbuffering

import java.util.concurrent.{ExecutionException, TimeoutException}

import scala.collection.mutable

import org.apache.kafka.common.errors.{TimeoutException => KafkaTimeoutException, TopicAuthorizationException}
import org.assertj.core.api.Assertions.{assertThat, assertThatThrownBy}
import org.junit.jupiter.api.Test

import com.technext.demos.txbuffering.model.spec.{JobModel, ModelResolver, TestModels}
import com.technext.demos.txbuffering.processor.SkipRequest

/** Checks, publishing and startup order, with a fake Kafka client. */
class ControlTopicTest {

  private val Topic = "dev.cdc_control.orders"
  private val Request = SkipRequest("orders", "x1", "500", Some("INC-42"), 600000L)

  /** Records what happens, in order, in `log`. */
  private class FakeClient(partitions: => Option[Int], onPublish: => Unit = ()) extends ControlTopicClient {
    val log: mutable.Buffer[String] = mutable.Buffer()
    override def partitionCount(topic: String): Option[Int] = { log += s"check $topic"; partitions }
    override def publish(topic: String, key: String, value: String): Unit = {
      onPublish
      log += s"publish $topic $key $value"
    }
  }

  // ---- checks and publishing ----

  @Test
  def onePartitionIsAccepted(): Unit = ControlTopic.requireSinglePartition(new FakeClient(Some(1)), Topic)

  @Test
  def missingTopicIsRefused(): Unit =
    assertThatThrownBy(() => ControlTopic.requireSinglePartition(new FakeClient(None), Topic))
      .hasMessageContaining(Topic).hasMessageContaining("does not exist")

  @Test
  def wrongPartitionCountIsRefused(): Unit =
    assertThatThrownBy(() => ControlTopic.requireSinglePartition(new FakeClient(Some(3)), Topic))
      .hasMessageContaining(Topic).hasMessageContaining("has 3 partitions")

  @Test
  def unreachableBrokerIsReportedWithTheTopicAndCause(): Unit = {
    val failure = new ExecutionException(new KafkaTimeoutException("Timed out waiting for a node assignment"))
    assertThatThrownBy(() => ControlTopic.requireSinglePartition(new FakeClient(throw failure), Topic))
      .hasMessageContaining(Topic).hasMessageContaining("Timed out waiting for a node assignment")
  }

  @Test
  def publishTimeoutSaysTheRequestMayBeStored(): Unit =
    Seq[Exception](new ExecutionException(new KafkaTimeoutException("expired")), new KafkaTimeoutException("metadata"),
      new TimeoutException()).foreach { e =>
      assertThatThrownBy(() => ControlTopic.publish(new FakeClient(Some(1), throw e), Topic, Request))
        .as(e.toString).hasMessageContaining(Topic).hasMessageContaining("x1:500")
        .hasMessageContaining("may still have been stored")
    }

  @Test
  def otherPublishFailuresAreReportedWithTheirCause(): Unit = {
    val e = new ExecutionException(new TopicAuthorizationException("Not authorized to write"))
    assertThatThrownBy(() => ControlTopic.publish(new FakeClient(Some(1), throw e), Topic, Request))
      .hasMessageContaining(Topic).hasMessageContaining("Not authorized to write")
      .hasMessageNotContaining("may still have been stored")
  }

  // ---- startup ----

  private def startup(client: FakeClient, request: Option[SkipRequest], tables: => Unit = ()): String =
    new StageOneStartup(Topic, request, client).run(
      () => { client.log += "tables"; tables },
      () => { client.log += "start"; "query" })

  @Test
  def requestIsPublishedAfterTheChecksAndBeforeTheQueryStarts(): Unit = {
    val client = new FakeClient(Some(1))
    assertThat(startup(client, Some(Request))).isEqualTo("query")
    assertThat(client.log.toArray).containsExactly("tables", s"check $Topic",
      s"""publish $Topic orders {"command":"skip-transaction","job":"orders","xid":"x1","csn":"500","reason":"INC-42","minBlockedMs":600000}""",
      "start")
  }

  @Test
  def withoutARequestTheTopicIsStillChecked(): Unit = {
    val client = new FakeClient(Some(1))
    startup(client, None)
    assertThat(client.log.toArray).containsExactly("tables", s"check $Topic", "start")
  }

  @Test
  def nothingIsPublishedOrStartedAfterAFailedCheck(): Unit = {
    val badTable = new FakeClient(Some(1))
    assertThatThrownBy(() => startup(badTable, Some(Request), throw new IllegalStateException("bad table")))
      .hasMessage("bad table")
    assertThat(badTable.log.toArray).containsExactly("tables")

    Seq(None, Some(3)).foreach { partitions =>
      val badTopic = new FakeClient(partitions)
      assertThatThrownBy(() => startup(badTopic, Some(Request))).hasMessageContaining(Topic)
      assertThat(badTopic.log.toArray).containsExactly("tables", s"check $Topic")
    }
  }

  @Test
  def queryDoesNotStartWhenPublishingFails(): Unit = {
    val client = new FakeClient(Some(1), throw new KafkaTimeoutException("expired"))
    assertThatThrownBy(() => startup(client, Some(Request))).hasMessageContaining(Topic)
    assertThat(client.log.toArray).containsExactly("tables", s"check $Topic")
  }

  // ---- settings ----

  private def settings(extra: String, props: (String, String)*): StageOneSettings = {
    val config = TestModels.config(TestModels.SingleTable + extra)
    val model: JobModel = ModelResolver.load(config)
    StageOneSettings(config, config, model, props.toMap.get)
  }

  @Test
  def requestHoldsTheJobTransactionReasonAndAlertThreshold(): Unit = {
    val s = settings("job.ordering.blocked-alert-threshold = 4 minutes\n",
      SkipArguments.TransactionKey -> "0.4.27.1:500", SkipArguments.ReasonKey -> "INC-42")
    assertThat(s.skipRequest).isEqualTo(Some(SkipRequest("customers", "0.4.27.1", "500", Some("INC-42"), 4 * 60 * 1000L)))
    assertThat(s.abendAfterMs).isEqualTo(Some(30 * 60 * 1000L))
    assertThat(s.sources.map(_._1).toArray).containsExactly("customers", "transaction-metadata", "control-commands")
  }

  @Test
  def settingsFailBeforeAnythingIsConnected(): Unit = {
    assertThatThrownBy(() => settings("job.ordering.abend-after = 1 minute\n")).hasMessageContaining("abend-after")
    assertThatThrownBy(() => settings("job.output.dropped-events.enabled = false\n", SkipArguments.TransactionKey -> "x1:500"))
      .hasMessageContaining("job.output.dropped-events.enabled")
    assertThat(settings("job.output.dropped-events.enabled = false\n").skipRequest).isEqualTo(None)
  }
}
