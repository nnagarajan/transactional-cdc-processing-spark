package com.technext.demos.txbuffering.processor

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

import com.technext.demos.txbuffering.model.generic.DroppedEvent.Reason
import com.technext.demos.txbuffering.processor.SkipRequest._

class SkipRequestTest {

  private val Good = """{"command":"skip-transaction","job":"orders","xid":"0.4.27.1","csn":"500","reason":"INC-42","minBlockedMs":600000}"""

  private def parse(json: String): Parsed = SkipRequest.parse(json, "orders")

  private def problem(json: String): String = parse(json) match {
    case Invalid(p) => p
    case other => throw new AssertionError(s"expected an invalid request, got $other")
  }

  @Test
  def validRequestIsParsed(): Unit =
    assertThat(parse(Good)).isEqualTo(Valid(SkipRequest("orders", "0.4.27.1", "500", Some("INC-42"), 600000L)))

  @Test
  def reasonIsOptional(): Unit =
    assertThat(parse(Good.replace(""""reason":"INC-42",""", ""))).isEqualTo(
      Valid(SkipRequest("orders", "0.4.27.1", "500", None, 600000L)))

  @Test
  def publishedMessageParsesBackUnchanged(): Unit =
    Seq(Some("a \"quoted\" reason: x=1\nnext line"), None).foreach { reason =>
      val r = SkipRequest("orders", "0.4.27.1", "500", reason, 0L)
      assertThat(parse(r.toJson)).isEqualTo(Valid(r))
    }

  @Test
  def requestForAnotherJobIsIgnoredEvenWhenIncomplete(): Unit = {
    assertThat(parse(Good.replace("orders", "customers"))).isEqualTo(OtherJob)
    assertThat(parse("""{"job":"customers"}""")).isEqualTo(OtherJob)
  }

  @Test
  def textThatIsNotJsonIsUnparseable(): Unit =
    Seq(null, "", "  ", "skip it", """{"xid":""", Good + " trailing").foreach { m =>
      assertThat(parse(m)).as(String.valueOf(m)).isEqualTo(Unusable(Reason.Unparseable))
    }

  @Test
  def requestWithoutXidOrCsnIsMissingIds(): Unit =
    Seq("{}", "5", "[]", "null", Good.replace(""""xid":"0.4.27.1",""", ""), Good.replace(""""csn":"500",""", ""),
      Good.replace(""""csn":"500"""", """"csn":" """"), """{"command":"skip-transaction"}""").foreach { m =>
      assertThat(parse(m)).as(m).isEqualTo(Unusable(Reason.MissingIds))
    }

  @Test
  def otherProblemsAreInvalid(): Unit = {
    assertThat(problem(Good.replace(""""job":"orders",""", ""))).contains("names no job")
    assertThat(problem(Good.replace("skip-transaction", "drop-everything"))).contains("command")
    Seq("abc", "-5", "1e999999999", "5.0").foreach(csn =>
      assertThat(problem(Good.replace(""""500"""", s""""$csn""""))).as(csn).contains("csn is not a number"))
    Seq("-1", "\"soon\"", "1.5", "null", "99999999999999999999999").foreach(ms =>
      assertThat(problem(Good.replace("600000", ms))).as(ms).contains("minBlockedMs"))
    assertThat(problem(Good.replace(""","minBlockedMs":600000""", ""))).contains("minBlockedMs")
  }
}
