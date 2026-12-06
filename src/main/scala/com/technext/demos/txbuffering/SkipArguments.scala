/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.technext.demos.txbuffering

import com.typesafe.config.Config

import com.technext.demos.txbuffering.processor.SkipRequest

/**
 * The startup arguments that request a skip. They are read only from system properties (`-D`):
 * in a config file, every restart would repeat the request.
 */
object SkipArguments {

  val TransactionKey = "job.ordering.skip-transaction"
  val ReasonKey = "job.ordering.skip-reason"

  val Keys: Seq[String] = Seq(TransactionKey, ReasonKey)

  /**
   * The requested skip, if any.
   *
   * @param systemProperty    looks up a system property
   * @param fileConfig        the job's config as if neither argument were given as a system property
   *                          ([[AppConfig.loadJobWithoutProperties]])
   * @param alertThresholdMs  becomes the request's minimum blocked time
   * @param recordingEnabled  whether dropped events are recorded, which a skip requires
   */
  def parse(systemProperty: String => Option[String], fileConfig: Config, job: String, alertThresholdMs: Long,
      recordingEnabled: Boolean): Option[SkipRequest] = {
    Keys.filter(fileConfig.hasPathOrNull).foreach { key =>
      fail(s"$key is set in the job config or shared defaults, so every restart would repeat the request. " +
        s"Give it as a system property instead: -D$key=...")
    }
    val reason = systemProperty(ReasonKey).map(_.trim).filter(_.nonEmpty)
    systemProperty(TransactionKey).map(_.trim) match {
      case None =>
        if (reason.isDefined) fail(s"$ReasonKey is set without $TransactionKey")
        None
      case Some(text) =>
        val i = text.lastIndexOf(':')
        val (xid, csn) = if (i < 0) ("", "") else (text.substring(0, i), text.substring(i + 1))
        val single = !text.exists(c => c.isWhitespace || c == ',' || c == ';')
        if (!single || xid.isEmpty || !SkipRequest.isCsn(csn))
          fail(s"Invalid $TransactionKey: '$text'. Exactly one transaction is required, as xid:csn with a numeric csn.")
        if (!recordingEnabled)
          fail(s"$TransactionKey requires job.output.dropped-events.enabled = true, to record what is skipped")
        Some(SkipRequest(job, xid, csn, reason, alertThresholdMs))
    }
  }

  private def fail(message: String): Nothing = throw new IllegalArgumentException(message)
}
