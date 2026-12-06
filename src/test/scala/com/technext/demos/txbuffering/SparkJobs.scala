/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.technext.demos.txbuffering

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart}
import org.apache.spark.sql.SparkSession

/** Counts the Spark jobs that a block of code starts. */
object SparkJobs {

  private val EndMarker = "test.job-count.end"

  def count(spark: SparkSession)(body: => Unit): Int = {
    val sc = spark.sparkContext
    val started = new AtomicInteger()
    val ended = new CountDownLatch(1)
    val listener = new SparkListener {
      override def onJobStart(e: SparkListenerJobStart): Unit =
        if (e.properties != null && e.properties.getProperty(EndMarker) != null) ended.countDown()
        else if (ended.getCount > 0) started.incrementAndGet()
    }
    sc.addSparkListener(listener)
    try {
      body
      // Listener events arrive in order, so once this job is seen, so were those of the body
      sc.setLocalProperty(EndMarker, "true")
      try sc.parallelize(Seq(1), 1).count() finally sc.setLocalProperty(EndMarker, null)
      if (!ended.await(30, TimeUnit.SECONDS)) throw new AssertionError("The last job was not reported")
      started.get
    } finally sc.removeSparkListener(listener)
  }
}
