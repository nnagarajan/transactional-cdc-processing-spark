/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.technext.demos.txbuffering

import org.apache.logging.log4j.{Level, LogManager}
import org.apache.spark.sql.{Dataset, Row, SparkSession}
import org.assertj.core.api.Assertions.{assertThat, assertThatThrownBy}
import org.junit.jupiter.api.{AfterAll, BeforeAll, Test, TestInstance}

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class MergeProgressLoggerTest {

  private var spark: SparkSession = _
  private val Table = "argus1.orders_current"

  @BeforeAll
  def startSpark(): Unit = {
    spark = SparkSession.builder().master("local[2]").appName("merge-progress-test")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
  }

  @AfterAll
  def stopSpark(): Unit = if (spark != null) spark.stop()

  /** One row per given (xid, csn). */
  private def batch(rows: (String, String)*): Dataset[Row] = {
    val session = spark
    import session.implicits._
    rows.toDF("xid", "csn")
  }

  private def mergeStep(): Unit = LogManager.getLogger(classOf[MergeProgressLoggerTest]).info("MERGE")

  private def arrived(id: Long, key: String, rows: Int) = s"Batch $id: transaction $key arrived ($rows row(s))"
  private def merged(id: Long, key: String, rows: Int) = s"Batch $id: transaction $key merged into $Table ($rows row(s))"

  @Test
  def transactionsAreLoggedAroundTheMergeInCommitOrder(): Unit = LogCapture.at(Level.INFO) { log =>
    val b = batch("B" -> "1000", "A" -> "500", "C" -> "500", "A" -> "500")
    new MergeProgressLogger(Table).run(b, 7L)(mergeStep())
    assertThat(log.messages.toArray).containsExactly(
      arrived(7, "A:500", 2), arrived(7, "C:500", 1), arrived(7, "B:1000", 1),
      "MERGE",
      merged(7, "A:500", 2), merged(7, "C:500", 1), merged(7, "B:1000", 1),
      s"Batch 7: merged 4 row(s) from 3 transaction(s) into $Table")
  }

  @Test
  def failedMergeLogsOnlyTheArrivalsAndThrowsItsError(): Unit = LogCapture.at(Level.INFO) { log =>
    val error = new IllegalStateException("merge failed")
    assertThatThrownBy(() => new MergeProgressLogger(Table).run(batch("A" -> "500"), 7L)(throw error)).isSameAs(error)
    assertThat(log.messages.toArray).containsExactly(arrived(7, "A:500", 1))
  }

  @Test
  def everyTransactionIsListedAtTheLimitButNotAboveIt(): Unit = {
    val limited = new MergeProgressLogger(Table, limit = 2)
    LogCapture.at(Level.INFO) { log =>
      limited.run(batch("A" -> "500", "B" -> "1000"), 1L)(())
      assertThat(log.infos(" arrived (").size).isEqualTo(2)
      assertThat(log.infos("incomplete").isEmpty).isTrue
      assertThat(log.messages.last).isEqualTo(s"Batch 1: merged 2 row(s) from 2 transaction(s) into $Table")
    }
    LogCapture.at(Level.INFO) { log =>
      val b = batch("C" -> "2000", "C" -> "2000", "B" -> "1000", "A" -> "500")
      var rowsMerged = 0L
      limited.run(b, 2L) { rowsMerged = b.count() }
      assertThat(rowsMerged).isEqualTo(4L)
      assertThat(log.infos(" arrived (").toArray).containsExactly(arrived(2, "A:500", 1), arrived(2, "B:1000", 1))
      assertThat(log.infos("Batch 2", "the list is incomplete").size).isEqualTo(1)
      assertThat(log.infos(" merged into ").size).isEqualTo(2)
      assertThat(log.messages.last).isEqualTo(s"Batch 2: merged 4 row(s) from more than 2 transaction(s) into $Table")
    }
    assertThat(MergeProgressLogger.MaxListed).isEqualTo(10000)
  }

  @Test
  def eachBatchLogsItsOwnRowsOfASplitTransaction(): Unit = LogCapture.at(Level.INFO) { log =>
    val progress = new MergeProgressLogger(Table)
    progress.run(batch("A" -> "500", "A" -> "500"), 1L)(())
    progress.run(batch("A" -> "500"), 2L)(())
    assertThat(log.infos(" arrived (").toArray).containsExactly(arrived(1, "A:500", 2), arrived(2, "A:500", 1))
  }

  @Test
  def emptyBatchLogsNothingButStillRunsTheMerge(): Unit = LogCapture.at(Level.INFO) { log =>
    var runs = 0
    new MergeProgressLogger(Table).run(batch(), 1L) { runs += 1 }
    assertThat(runs).isEqualTo(1)
    assertThat(log.events.isEmpty).isTrue
  }

  @Test
  def hiddenProgressStartsNoJobButStillRunsTheMerge(): Unit = {
    val b = batch("A" -> "500")
    var runs = 0
    def jobs(level: Level): Int =
      LogCapture.at(level)(_ => SparkJobs.count(spark)(new MergeProgressLogger(Table).run(b, 1L) { runs += 1 }))
    assertThat(jobs(Level.WARN)).isEqualTo(0)
    assertThat(jobs(Level.INFO)).isGreaterThan(0)
    assertThat(runs).isEqualTo(2)
  }
}
