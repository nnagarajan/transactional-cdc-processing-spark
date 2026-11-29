/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.technext.demos.txbuffering

import scala.util.Try

import com.typesafe.config.Config

/** Parses `job.ordering.abend-after`: how long a blocked head may make no progress before stage 1 stops. */
object AbendAfter {

  val Path = "job.ordering.abend-after"
  val AlertPath = "job.ordering.blocked-alert-threshold"

  /**
   * The limit in milliseconds, or None for `off`. It can't be shorter than the alert threshold,
   * which is the least time a transaction must have been blocked before it can be skipped.
   */
  def parse(config: Config): Option[Long] = {
    val text = config.getValue(Path).unwrapped().toString.trim
    if (text.equalsIgnoreCase("off")) None
    else {
      val ms = Try(config.getDuration(Path).toMillis).toOption.filter(_ > 0).getOrElse(
        throw new IllegalArgumentException(
          s"""Invalid $Path: '$text'. Expected "off" or a positive duration, such as "30 minutes"."""))
      val alertMs = config.getDuration(AlertPath).toMillis
      if (ms < alertMs)
        throw new IllegalArgumentException(
          s"Invalid $Path: ${ms}ms is shorter than $AlertPath (${alertMs}ms). Raise $Path or lower $AlertPath.")
      Some(ms)
    }
  }
}
