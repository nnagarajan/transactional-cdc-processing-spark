/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.technext.demos.txbuffering

import com.typesafe.config.Config

import com.technext.demos.txbuffering.model.spec.JobModel
import com.technext.demos.txbuffering.processor.SkipRequest

/** Stage 1 settings that are validated together, before anything is connected to or published. */
final case class StageOneSettings(
    alertThresholdMs: Long,
    abendAfterMs: Option[Long],
    sources: Seq[(String, String, KafkaSourceOptions.SourceOptions)],
    droppedEvents: DroppedEventsSettings,
    skipRequest: Option[SkipRequest])

object StageOneSettings {
  /**
   * @param config     the job's full config
   * @param fileConfig the same config as if the skip arguments weren't given as system properties
   *                   ([[AppConfig.loadJobWithoutProperties]])
   */
  def apply(config: Config, fileConfig: Config, model: JobModel,
      systemProperty: String => Option[String]): StageOneSettings = {
    val alertThresholdMs = config.getDuration(AbendAfter.AlertPath).toMillis
    val abendAfterMs = AbendAfter.parse(config)
    val sources = KafkaSourceOptions.forJob(config, model)
    val droppedEvents = DroppedEventsSettings(config)
    val skipRequest =
      SkipArguments.parse(systemProperty, fileConfig, model.name, alertThresholdMs, droppedEvents.enabled)
    StageOneSettings(alertThresholdMs, abendAfterMs, sources, droppedEvents, skipRequest)
  }
}

/**
 * Runs the last startup steps of stage 1 in an order in which a failed check never leaves a
 * request on the control topic, and a request is stored before the query starts.
 */
final class StageOneStartup(controlTopic: String, skipRequest: Option[SkipRequest], client: ControlTopicClient) {

  def run[Q](checkTables: () => Unit, startQuery: () => Q): Q = {
    checkTables()
    ControlTopic.requireSinglePartition(client, controlTopic)
    skipRequest.foreach(ControlTopic.publish(client, controlTopic, _))
    startQuery()
  }
}
