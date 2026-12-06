/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.technext.demos.txbuffering

import java.time.Duration
import java.util.Properties
import java.util.concurrent.{ExecutionException, TimeUnit, TimeoutException}

import scala.util.control.NonFatal

import org.apache.kafka.clients.admin.{Admin, AdminClientConfig}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.errors.{TimeoutException => KafkaTimeoutException, UnknownTopicOrPartitionException}
import org.apache.kafka.common.serialization.StringSerializer
import org.apache.logging.log4j.scala.Logging

import com.technext.demos.txbuffering.processor.SkipRequest

/** The Kafka operations stage 1 needs on its control topic, so that startup can be tested without a broker. */
trait ControlTopicClient {
  /** The topic's partition count, or None if it doesn't exist. Never creates the topic. */
  def partitionCount(topic: String): Option[Int]

  /** Publishes a message and returns once the broker has confirmed that it is stored. */
  def publish(topic: String, key: String, value: String): Unit
}

/** Checks a job's control topic, and publishes requests to it. */
object ControlTopic extends Logging {

  /** Fails unless the topic exists with exactly one partition. */
  def requireSinglePartition(client: ControlTopicClient, topic: String): Unit = {
    val partitions = try client.partitionCount(topic) catch {
      case NonFatal(e) =>
        throw new IllegalStateException(s"Can't check control topic $topic (job.kafka.control-topic): ${describe(e)}", e)
    }
    partitions match {
      case Some(1) =>
      case Some(n) =>
        throw new IllegalStateException(
          s"Control topic $topic (job.kafka.control-topic) has $n partitions, but must have exactly one.")
      case None =>
        throw new IllegalStateException(
          s"Control topic $topic (job.kafka.control-topic) does not exist. Create it with exactly one partition, " +
            "and limit write access to operators and the account that runs stage 1.")
    }
  }

  /** Publishes a skip request, and fails unless the broker confirms that it is stored. */
  def publish(client: ControlTopicClient, topic: String, request: SkipRequest): Unit = {
    try client.publish(topic, request.job, request.toJson) catch {
      case NonFatal(e) if isTimeout(e) =>
        throw new IllegalStateException(s"Timed out publishing the request to skip ${request.txKey} to control topic " +
          s"$topic. It may still have been stored; if so, it is read and checked at the next start.", e)
      case NonFatal(e) =>
        throw new IllegalStateException(
          s"Can't publish the request to skip ${request.txKey} to control topic $topic: ${describe(e)}", e)
    }
    logger.warn(s"Published a request to skip transaction ${request.txKey} to $topic. Remove " +
      s"-D${SkipArguments.TransactionKey} before the next restart, or the request is published again.")
  }

  private def cause(e: Throwable): Throwable = e match {
    case x: ExecutionException if x.getCause != null => x.getCause
    case x => x
  }

  private def isTimeout(e: Throwable): Boolean =
    cause(e).isInstanceOf[KafkaTimeoutException] || cause(e).isInstanceOf[TimeoutException]

  private def describe(e: Throwable): String = Option(cause(e).getMessage).getOrElse(cause(e).getClass.getName)
}

/** [[ControlTopicClient]] for a Kafka cluster. Connects only while an operation runs. */
final class KafkaControlTopicClient(bootstrapServers: String, timeoutMs: Int = 30000) extends ControlTopicClient {

  override def partitionCount(topic: String): Option[Int] = {
    val props = new Properties()
    props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
    props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, timeoutMs.toString)
    props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, timeoutMs.toString)
    val admin = Admin.create(props)
    try Some(admin.describeTopics(java.util.List.of(topic)).topicNameValues().get(topic)
      .get(timeoutMs.toLong, TimeUnit.MILLISECONDS).partitions().size)
    catch {
      case e: ExecutionException if e.getCause.isInstanceOf[UnknownTopicOrPartitionException] => None
    } finally admin.close(Duration.ofSeconds(5))
  }

  override def publish(topic: String, key: String, value: String): Unit = {
    val props = new Properties()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
    props.put(ProducerConfig.ACKS_CONFIG, "all")
    props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
    props.put(ProducerConfig.LINGER_MS_CONFIG, "0")
    props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, timeoutMs.toString)
    props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, (timeoutMs / 2).toString)
    props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, timeoutMs.toString)
    val producer = new KafkaProducer[String, String](props, new StringSerializer, new StringSerializer)
    // Wait a little longer than the producer itself, so that its own error is the one reported
    try producer.send(new ProducerRecord(topic, key, value)).get(timeoutMs + 5000L, TimeUnit.MILLISECONDS)
    finally producer.close(Duration.ofSeconds(5))
  }
}
