/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.technext.demos.txbuffering

import org.apache.logging.log4j.{Level, LogManager}
import org.apache.logging.log4j.core.LoggerContext
import org.apache.logging.log4j.core.config.Configurator
import org.assertj.core.api.Assertions.{assertThat, assertThatThrownBy}
import org.junit.jupiter.api.Test

class LogCaptureTest {

  private def log = LogManager.getLogger(classOf[LogCaptureTest])

  private def packageLogger = LoggerContext.getContext(false).getConfiguration.getLoggers.get(LogCapture.PackageLogger)

  @Test
  def eventsAreCapturedWithTheirLevelUntilClosed(): Unit = {
    val capture = LogCapture.at(Level.INFO) { c =>
      log.info("one")
      log.debug("hidden")
      log.warn("two")
      c
    }
    log.error("after close")
    assertThat(capture.events.toArray).containsExactly((Level.INFO, "one"), (Level.WARN, "two"))
  }

  @Test
  def theLevelAndAppendersAreRestoredEvenWhenTheBodyThrows(): Unit = {
    val before = log.getLevel
    val hadLogger = packageLogger != null
    assertThatThrownBy(() => LogCapture.at(Level.TRACE) { _ => throw new IllegalStateException("boom") })
      .hasMessage("boom")
    assertThat(log.getLevel).isEqualTo(before)
    assertThat(packageLogger != null).isEqualTo(hadLogger)

    // A level that was already set for the package is kept, whatever is set during the capture
    LogCapture.at(Level.WARN) { outer =>
      assertThatThrownBy(() => LogCapture.at(Level.TRACE) { _ =>
        Configurator.setLevel(LogCapture.PackageLogger, Level.DEBUG)
        throw new IllegalStateException("boom")
      }).hasMessage("boom")
      assertThat(log.getLevel).isEqualTo(Level.WARN)
      assertThat(packageLogger.getAppenders.size).isEqualTo(1)
      log.warn("still captured")
      assertThat(outer.messages.toArray).containsExactly("still captured")
    }
  }
}
