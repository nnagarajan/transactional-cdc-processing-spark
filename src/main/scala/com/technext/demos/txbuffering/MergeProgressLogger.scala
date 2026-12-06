/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.technext.demos.txbuffering

import org.apache.logging.log4j.scala.Logging
import org.apache.spark.sql.{Dataset, Row}
import org.apache.spark.sql.functions.{col, count, lit}

/**
 * Logs the transactions of each stage 2 batch before and after it is merged, at INFO. At a
 * level that hides INFO, it only runs the merge.
 *
 * A batch can hold part of a transaction's rows, so the messages describe that batch only.
 *
 * @param limit the most transactions listed per batch, which bounds what the driver collects: the
 *              first batch of a new checkpoint can hold the whole stream table
 */
final class MergeProgressLogger(targetTable: String, limit: Int = MergeProgressLogger.MaxListed) extends Logging {

  /** Runs `merge`, which merges `batch`. If it fails, nothing more is logged and its error is thrown. */
  def run(batch: Dataset[Row], batchId: Long)(merge: => Unit): Unit =
    if (!logger.delegate.isInfoEnabled) merge
    else {
      // (xid:csn, rows), by commit order; one more than is listed, to tell whether there are more
      val found = batch.groupBy(col("xid"), col("csn")).agg(count(lit(1)).as("rows"))
        .orderBy(col("csn").try_cast("decimal(38,0)"), col("xid"))
        .limit(limit + 1)
        .collect().toSeq
        .map(r => (s"${r.getString(0)}:${r.getString(1)}", r.getLong(2)))
      if (found.isEmpty) merge else logAround(batch, batchId, found)(merge)
    }

  private def logAround(batch: Dataset[Row], batchId: Long, found: Seq[(String, Long)])(merge: => Unit): Unit = {
    val listed = found.take(limit)
    val more = found.size > limit
    val rows = if (more) batch.count() else found.map(_._2).sum

    listed.foreach { case (key, n) => logger.info(s"Batch $batchId: transaction $key arrived ($n row(s))") }
    if (more) logger.info(s"Batch $batchId: the list is incomplete; only the $limit transactions with the lowest CSNs are listed")

    merge

    listed.foreach { case (key, n) =>
      logger.info(s"Batch $batchId: transaction $key merged into $targetTable ($n row(s))")
    }
    logger.info(s"Batch $batchId: merged $rows row(s) from ${if (more) s"more than $limit" else listed.size.toString} " +
      s"transaction(s) into $targetTable")
  }
}

object MergeProgressLogger {
  val MaxListed = 10000
}
