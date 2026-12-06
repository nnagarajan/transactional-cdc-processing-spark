package com.technext.demos.txbuffering

import org.assertj.core.api.Assertions.{assertThat, assertThatThrownBy}
import org.junit.jupiter.api.Test

import com.technext.demos.txbuffering.model.spec.TestModels

class AbendAfterTest {

  private def parse(hocon: String): Option[Long] = AbendAfter.parse(TestModels.config(hocon))

  @Test
  def defaultIsThirtyMinutes(): Unit = assertThat(parse("")).isEqualTo(Some(30 * 60 * 1000L))

  @Test
  def offDisablesIt(): Unit = {
    assertThat(parse("job.ordering.abend-after = off")).isEqualTo(None)
    assertThat(parse("job.ordering.abend-after = \"OFF\"")).isEqualTo(None)
  }

  @Test
  def durationIsParsed(): Unit = {
    assertThat(parse("job.ordering.abend-after = 15m")).isEqualTo(Some(15 * 60 * 1000L))
    // Equal to the alert threshold is allowed
    assertThat(parse("job.ordering.abend-after = 10 minutes")).isEqualTo(Some(10 * 60 * 1000L))
  }

  @Test
  def zeroNegativeAndMalformedValuesAreRejected(): Unit =
    Seq("0", "0 minutes", "\"-5 minutes\"", "soon", "true").foreach { v =>
      assertThatThrownBy(() => parse(s"job.ordering.abend-after = $v"))
        .as(v)
        .isInstanceOf(classOf[IllegalArgumentException])
        .hasMessageContaining("Invalid job.ordering.abend-after")
    }

  @Test
  def shorterThanTheAlertThresholdIsRejectedNamingBoth(): Unit =
    assertThatThrownBy(() => parse("job.ordering.abend-after = 5 minutes"))
      .isInstanceOf(classOf[IllegalArgumentException])
      .hasMessageContaining("job.ordering.abend-after")
      .hasMessageContaining("job.ordering.blocked-alert-threshold")
}
