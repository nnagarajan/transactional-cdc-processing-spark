/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.technext.demos.txbuffering.processor

import scala.util.Try

import com.fasterxml.jackson.databind.{DeserializationFeature, JsonNode, ObjectMapper}

import com.technext.demos.txbuffering.model.generic.DroppedEvent

/**
 * An operator's request, read from the job's control topic, to skip one blocked transaction.
 *
 * @param minBlockedMs how long the transaction must have been blocked for the skip to be accepted.
 *                     It is part of the request so that rerunning a batch makes the same decision
 *                     whatever the current settings are.
 */
final case class SkipRequest(job: String, xid: String, csn: String, reason: Option[String], minBlockedMs: Long) {

  def txKey: String = TransactionSequencer.txKey(xid, csn)

  /** The message published to the control topic. */
  def toJson: String = {
    val node = SkipRequest.mapper.createObjectNode()
    node.put("command", SkipRequest.Command)
    node.put("job", job)
    node.put("xid", xid)
    node.put("csn", csn)
    reason.foreach(node.put("reason", _))
    node.put("minBlockedMs", minBlockedMs)
    SkipRequest.mapper.writeValueAsString(node)
  }
}

object SkipRequest {
  val Command = "skip-transaction"

  private val mapper = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)

  /** What a control topic message means to a job. */
  sealed trait Parsed
  final case class Valid(request: SkipRequest) extends Parsed
  /** A request that names another job. */
  case object OtherJob extends Parsed
  /** A message recorded as an unusable Kafka message, with a [[DroppedEvent.Reason]]. */
  final case class Unusable(dropReason: String) extends Parsed
  final case class Invalid(problem: String) extends Parsed

  /** Parses a control topic message for `jobName`. Never throws: a bad message must not fail the query. */
  def parse(json: String, jobName: String): Parsed =
    Try(Option(json).filter(_.trim.nonEmpty).map(mapper.readTree)).toOption.flatten match {
      case None => Unusable(DroppedEvent.Reason.Unparseable)
      case Some(node) =>
        val job = text(node, "job")
        val xid = text(node, "xid")
        val csn = text(node, "csn")
        val minBlockedMs = Option(node.get("minBlockedMs")).filter(n => n.isIntegralNumber && n.canConvertToLong).map(_.asLong)
        if (job.exists(_ != jobName)) OtherJob
        else if (xid.isEmpty || csn.isEmpty) Unusable(DroppedEvent.Reason.MissingIds)
        else if (job.isEmpty) Invalid("it names no job")
        else if (!text(node, "command").contains(Command)) Invalid(s"its command is not $Command")
        else if (!isCsn(csn.get)) Invalid("its csn is not a number")
        else if (!minBlockedMs.exists(_ >= 0)) Invalid("its minBlockedMs is missing, negative or not a whole number")
        else Valid(SkipRequest(jobName, xid.get, csn.get, text(node, "reason"), minBlockedMs.get))
    }

  /** Whether `s` is a CSN: decimal digits only. */
  def isCsn(s: String): Boolean = s.nonEmpty && s.forall(c => c >= '0' && c <= '9')

  /** A non-blank text or whole-number field. */
  private def text(node: JsonNode, field: String): Option[String] =
    Option(node.get(field)).filter(n => n.isTextual || n.isIntegralNumber).map(_.asText.trim).filter(_.nonEmpty)
}
