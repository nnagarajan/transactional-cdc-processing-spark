/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.technext.demos.txbuffering

import java.util.concurrent.ConcurrentLinkedQueue

import scala.jdk.CollectionConverters._

import org.apache.logging.log4j.Level
import org.apache.logging.log4j.core.{LogEvent, LoggerContext}
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.{LoggerConfig, Property}

/**
 * Captures this application's log events at `level` and above until it is closed, which also
 * restores the package's previous level. Open it after the Spark session is created, because
 * Spark reconfigures Log4j while it starts.
 */
final class LogCapture private (level: Level) extends AutoCloseable {

  private val captured = new ConcurrentLinkedQueue[(Level, String)]()
  private val context = LoggerContext.getContext(false)
  private val existing: Option[LoggerConfig] =
    Option(context.getConfiguration.getLoggers.get(LogCapture.PackageLogger))
  private val previousLevel: Option[Level] = existing.map(_.getExplicitLevel)

  private val appender =
    new AbstractAppender(s"capture-${System.identityHashCode(this)}", null, null, true, Property.EMPTY_ARRAY) {
      override def append(e: LogEvent): Unit = captured.add((e.getLevel, e.getMessage.getFormattedMessage))
    }

  private val logger: LoggerConfig = existing.getOrElse {
    val created = new LoggerConfig(LogCapture.PackageLogger, level, true)
    context.getConfiguration.addLogger(LogCapture.PackageLogger, created)
    created
  }

  appender.start()
  logger.addAppender(appender, null, null)
  logger.setLevel(level)
  context.updateLoggers()

  def events: Seq[(Level, String)] = captured.asScala.toSeq

  def messages: Seq[String] = events.map(_._2)

  /** The INFO messages containing every one of `parts`. */
  def infos(parts: String*): Seq[String] =
    events.collect { case (Level.INFO, m) if parts.forall(p => m.contains(p)) => m }

  override def close(): Unit = {
    logger.removeAppender(appender.getName)
    previousLevel match {
      case Some(l) => logger.setLevel(l)
      case None => context.getConfiguration.removeLogger(LogCapture.PackageLogger)
    }
    context.updateLoggers()
    appender.stop()
  }
}

object LogCapture {
  /** The logger every class of this application inherits its level from, unless it has its own. */
  val PackageLogger = "com.technext.demos.txbuffering"

  /** Runs `body` with a capture that is always closed. */
  def at[T](level: Level)(body: LogCapture => T): T = {
    val capture = new LogCapture(level)
    try body(capture) finally capture.close()
  }
}
