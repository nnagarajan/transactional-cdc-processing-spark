package com.technext.demos.txbuffering

import java.nio.file.Files

import com.typesafe.config.{Config, ConfigFactory}
import org.assertj.core.api.Assertions.{assertThat, assertThatThrownBy}
import org.junit.jupiter.api.{AfterEach, Test}

import com.technext.demos.txbuffering.model.spec.{ModelResolver, TestModels}
import com.technext.demos.txbuffering.processor.SkipRequest

class SkipArgumentsTest {

  import SkipArguments.{ReasonKey, TransactionKey}

  @AfterEach
  def clearProperties(): Unit = Seq("config.file", TransactionKey, ReasonKey).foreach(System.clearProperty)

  private def parse(props: (String, String)*): Option[SkipRequest] = parseWith(ConfigFactory.empty(), props: _*)

  private def parseWith(files: Config, props: (String, String)*): Option[SkipRequest] =
    SkipArguments.parse(props.toMap.get, files, "orders", 600000L, recordingEnabled = true)

  @Test
  def noArgumentsMeansNoRequest(): Unit = assertThat(parse()).isEqualTo(None)

  @Test
  def csnIsThePartAfterTheLastColon(): Unit = {
    assertThat(parse(TransactionKey -> "1342848513.8.14.5716:346346501"))
      .isEqualTo(Some(SkipRequest("orders", "1342848513.8.14.5716", "346346501", None, 600000L)))
    assertThat(parse(TransactionKey -> "a:b:500").get.xid).isEqualTo("a:b")
  }

  @Test
  def reasonIsOptional(): Unit = {
    assertThat(parse(TransactionKey -> "x1:500", ReasonKey -> "INC-42, lost event").get.reason)
      .isEqualTo(Some("INC-42, lost event"))
    assertThat(parse(TransactionKey -> "x1:500", ReasonKey -> " ").get.reason).isEqualTo(None)
  }

  @Test
  def anythingButOneTransactionIsRefused(): Unit =
    Seq("500", ":500", "x1:", "x1:abc", "x1:-5", "x1:5e3", "", "  ", "x1:500,x2:600", "x1:500 x2:600", "x1:500;x2:600")
      .foreach { text =>
        assertThatThrownBy(() => parse(TransactionKey -> text)).as(s"'$text'")
          .isInstanceOf(classOf[IllegalArgumentException])
          .hasMessageContaining(TransactionKey).hasMessageContaining("xid:csn")
      }

  @Test
  def reasonWithoutATransactionIsRefused(): Unit =
    assertThatThrownBy(() => parse(ReasonKey -> "INC-42")).hasMessageContaining(s"$ReasonKey is set without $TransactionKey")

  @Test
  def disabledRecordingIsRefused(): Unit =
    assertThatThrownBy(() => SkipArguments.parse(Map(TransactionKey -> "x1:500").get, ConfigFactory.empty(), "orders",
      600000L, recordingEnabled = false)).hasMessageContaining("job.output.dropped-events.enabled = true")

  @Test
  def eitherSettingInAConfigFileIsRefusedEvenWhenNullOrOverridden(): Unit =
    Seq(TransactionKey -> "\"x1:500\"", TransactionKey -> "null", ReasonKey -> "INC-42").foreach { case (key, value) =>
      val files = ConfigFactory.parseString(s"$key = $value")
      Seq(Seq.empty[(String, String)], Seq(TransactionKey -> "x2:600")).foreach { props =>
        assertThatThrownBy(() => parseWith(files, props: _*)).as(s"$key = $value, $props")
          .hasMessageContaining(s"$key is set in the job config").hasMessageContaining(s"-D$key=")
      }
    }

  /** As stage 1 reads them: the job file through -Dconfig.file, and the arguments as system properties. */
  private def parseFromJobFile(extra: String): Option[SkipRequest] = {
    val f = Files.createTempFile("job", ".conf")
    Files.writeString(f, TestModels.SingleTable + extra)
    System.setProperty("config.file", f.toString)
    SkipArguments.parse(sys.props.get, AppConfig.loadJobWithoutProperties(SkipArguments.Keys), "customers", 1L, recordingEnabled = true)
  }

  @Test
  def systemPropertyAloneIsNotMistakenForAFileSetting(): Unit = {
    System.setProperty(TransactionKey, "x2:600")
    assertThat(parseFromJobFile("").get.txKey).isEqualTo("x2:600")
  }

  @Test
  def argumentsWorkWithTheBundledJobAndTheRealLoader(): Unit = {
    System.setProperty(TransactionKey, "x2:600")
    System.setProperty(ReasonKey, "INC-42")
    val config = AppConfig.loadJob()
    val s = StageOneSettings(config, AppConfig.loadJobWithoutProperties(SkipArguments.Keys),
      ModelResolver.load(config), sys.props.get)
    assertThat(s.skipRequest).isEqualTo(Some(SkipRequest("orders", "x2", "600", Some("INC-42"), 10 * 60 * 1000L)))
  }

  @Test
  def jobFileSettingIsFoundBehindASystemProperty(): Unit = {
    System.setProperty(TransactionKey, "x2:600")
    assertThatThrownBy(() => parseFromJobFile(s"$TransactionKey = \"x1:500\"\n"))
      .hasMessageContaining(s"$TransactionKey is set in the job config")
  }

  @Test
  def jobFileMaySubstituteSystemProperties(): Unit = {
    System.setProperty(TransactionKey, "x2:600")
    assertThat(parseFromJobFile("job.output.checkpoint-root = ${java.io.tmpdir}\n").get.csn).isEqualTo("600")
  }
}
