/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.technext.demos.txbuffering.processor

import java.{util => ju}

import org.apache.logging.log4j.Level
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

import com.technext.demos.txbuffering.LogCapture

/** The completion checks used for progress messages, which must not log anything themselves. */
class TransactionCompletionTest {

  private val Tables = Seq("A", "B")

  private def counts(a: Int, b: Int): ju.Map[String, Integer] = {
    val m = new ju.HashMap[String, Integer]()
    m.put("A", a)
    m.put("B", b)
    m
  }

  private def check(expected: (Int, Int), received: (Int, Int), matches: Boolean, remaining: String): Unit =
    LogCapture.at(Level.ALL) { log =>
      val (e, r) = (counts(expected._1, expected._2), counts(received._1, received._2))
      assertThat(TransactionCompletion.matches(hasMarker = true, e, r, Tables)).isEqualTo(matches)
      assertThat(TransactionCompletion.matches(hasMarker = false, e, r, Tables)).isFalse
      val left = TransactionCompletion.remaining(e, r, Tables)
      assertThat(left.toString).isEqualTo(remaining)
      assertThat((left.missing ++ left.excess).forall(_._2 > 0)).isTrue
      assertThat(log.events.isEmpty).isTrue
    }

  @Test
  def partialCompleteAndZeroCounts(): Unit = {
    check((1, 3), (1, 1), matches = false, "2 remaining (B: 2)")
    check((1, 3), (0, 0), matches = false, "4 remaining (A: 1, B: 3)")
    check((1, 3), (1, 3), matches = true, "0 remaining")
    check((0, 0), (0, 0), matches = true, "0 remaining")
  }

  @Test
  def excessInOneTableDoesNotLowerWhatAnotherNeeds(): Unit = {
    check((1, 3), (3, 1), matches = false, "2 remaining (B: 2); excess A: 2")
    check((1, 1), (2, 1), matches = false, "0 remaining; excess A: 1")
  }
}
