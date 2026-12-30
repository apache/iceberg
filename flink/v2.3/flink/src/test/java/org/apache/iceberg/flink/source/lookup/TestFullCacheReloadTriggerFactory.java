/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.flink.source.lookup;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.Map;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.connector.source.lookup.LookupOptions;
import org.apache.flink.table.connector.source.lookup.LookupOptions.ReloadStrategy;
import org.apache.flink.table.connector.source.lookup.cache.trigger.PeriodicCacheReloadTrigger;
import org.apache.flink.table.connector.source.lookup.cache.trigger.TimedCacheReloadTrigger;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Test;

class TestFullCacheReloadTriggerFactory {

  @Test
  void reloadIsDisabledWhenNoReloadOptionIsConfigured() {
    assertThat(FullCacheReloadTriggerFactory.create(lookupConf(ImmutableMap.of()))).isNull();
  }

  @Test
  void reloadIsDisabledWhenOnlyBareOptionIsSetInFlinkConfiguration() {
    Configuration flinkConf = new Configuration();
    flinkConf.setString(
        LookupOptions.FULL_CACHE_RELOAD_STRATEGY.key(), ReloadStrategy.PERIODIC.name());
    flinkConf.setString(
        LookupOptions.FULL_CACHE_PERIODIC_RELOAD_INTERVAL.key(), Duration.ofMinutes(5).toString());

    assertThat(
            FullCacheReloadTriggerFactory.create(new FlinkLookupConf(ImmutableMap.of(), flinkConf)))
        .as("Flink configuration supports only connector.iceberg.* keys, not bare lookup options")
        .isNull();
  }

  @Test
  void reloadRequiresTheStrategyOption() {
    Map<String, String> intervalOnly =
        ImmutableMap.of(LookupOptions.FULL_CACHE_PERIODIC_RELOAD_INTERVAL.key(), "5 min");
    assertThat(FullCacheReloadTriggerFactory.create(lookupConf(intervalOnly)))
        .as("An interval without a strategy must not enable reload")
        .isNull();

    Map<String, String> isoTimeOnly =
        ImmutableMap.of(LookupOptions.FULL_CACHE_TIMED_RELOAD_ISO_TIME.key(), "10:15");
    assertThat(FullCacheReloadTriggerFactory.create(lookupConf(isoTimeOnly)))
        .as("A time of day without a strategy must not enable reload")
        .isNull();

    Map<String, String> intervalInDaysOnly =
        ImmutableMap.of(LookupOptions.FULL_CACHE_TIMED_RELOAD_INTERVAL_IN_DAYS.key(), "2");
    assertThat(FullCacheReloadTriggerFactory.create(lookupConf(intervalInDaysOnly)))
        .as("An interval in days without a strategy must not enable reload")
        .isNull();

    Map<String, String> scheduleModeOnly =
        ImmutableMap.of(
            LookupOptions.FULL_CACHE_PERIODIC_RELOAD_SCHEDULE_MODE.key(),
            PeriodicCacheReloadTrigger.ScheduleMode.FIXED_RATE.name());
    assertThat(FullCacheReloadTriggerFactory.create(lookupConf(scheduleModeOnly)))
        .as("A schedule mode without a strategy must not enable reload")
        .isNull();
  }

  @Test
  void periodicReloadIsEnabledByStrategyAndInterval() {
    Map<String, String> options =
        ImmutableMap.of(
            LookupOptions.FULL_CACHE_RELOAD_STRATEGY.key(),
            ReloadStrategy.PERIODIC.name(),
            LookupOptions.FULL_CACHE_PERIODIC_RELOAD_INTERVAL.key(),
            "5 min");

    assertThat(FullCacheReloadTriggerFactory.create(lookupConf(options)))
        .isInstanceOf(PeriodicCacheReloadTrigger.class);
  }

  @Test
  void reloadOptionsAreReadFromFlinkConfiguration() {
    Configuration flinkConf = new Configuration();
    flinkConf.set(IcebergLookupOptions.FULL_CACHE_RELOAD_STRATEGY_OPTION, ReloadStrategy.PERIODIC);
    flinkConf.set(
        IcebergLookupOptions.FULL_CACHE_PERIODIC_RELOAD_INTERVAL_OPTION, Duration.ofMinutes(5));

    assertThat(
            FullCacheReloadTriggerFactory.create(new FlinkLookupConf(ImmutableMap.of(), flinkConf)))
        .isInstanceOf(PeriodicCacheReloadTrigger.class);
  }

  @Test
  void tableOptionsTakePrecedenceOverFlinkConfiguration() {
    Configuration flinkConf = new Configuration();
    flinkConf.set(IcebergLookupOptions.FULL_CACHE_RELOAD_STRATEGY_OPTION, ReloadStrategy.TIMED);
    flinkConf.set(IcebergLookupOptions.FULL_CACHE_TIMED_RELOAD_ISO_TIME_OPTION, "10:15");

    Map<String, String> options =
        ImmutableMap.of(
            LookupOptions.FULL_CACHE_RELOAD_STRATEGY.key(),
            ReloadStrategy.PERIODIC.name(),
            LookupOptions.FULL_CACHE_PERIODIC_RELOAD_INTERVAL.key(),
            "5 min");

    assertThat(FullCacheReloadTriggerFactory.create(new FlinkLookupConf(options, flinkConf)))
        .isInstanceOf(PeriodicCacheReloadTrigger.class);
  }

  @Test
  void timedReloadIsEnabledByStrategyAndLocalIsoTime() {
    Map<String, String> options =
        ImmutableMap.of(
            LookupOptions.FULL_CACHE_RELOAD_STRATEGY.key(),
            ReloadStrategy.TIMED.name(),
            LookupOptions.FULL_CACHE_TIMED_RELOAD_ISO_TIME.key(),
            "10:15");

    assertThat(FullCacheReloadTriggerFactory.create(lookupConf(options)))
        .isInstanceOf(TimedCacheReloadTrigger.class);
  }

  @Test
  void timedReloadIsEnabledByStrategyAndOffsetIsoTime() {
    Map<String, String> options =
        ImmutableMap.of(
            LookupOptions.FULL_CACHE_RELOAD_STRATEGY.key(),
            ReloadStrategy.TIMED.name(),
            LookupOptions.FULL_CACHE_TIMED_RELOAD_ISO_TIME.key(),
            "10:15+07:00");

    assertThat(FullCacheReloadTriggerFactory.create(lookupConf(options)))
        .isInstanceOf(TimedCacheReloadTrigger.class);
  }

  @Test
  void strategySelectsTheTriggerOverTheOptionsOfTheOtherStrategy() {
    Map<String, String> options =
        ImmutableMap.of(
            LookupOptions.FULL_CACHE_RELOAD_STRATEGY.key(), ReloadStrategy.TIMED.name(),
            LookupOptions.FULL_CACHE_PERIODIC_RELOAD_INTERVAL.key(), "5 min",
            LookupOptions.FULL_CACHE_TIMED_RELOAD_ISO_TIME.key(), "10:15");

    assertThat(FullCacheReloadTriggerFactory.create(lookupConf(options)))
        .isInstanceOf(TimedCacheReloadTrigger.class);
  }

  @Test
  void periodicReloadRequiresInterval() {
    Map<String, String> options =
        ImmutableMap.of(
            LookupOptions.FULL_CACHE_RELOAD_STRATEGY.key(), ReloadStrategy.PERIODIC.name());

    assertThatThrownBy(() -> FullCacheReloadTriggerFactory.create(lookupConf(options)))
        .as("The periodic strategy needs an interval")
        .hasMessageContaining(LookupOptions.FULL_CACHE_PERIODIC_RELOAD_INTERVAL.key());
  }

  @Test
  void timedReloadRequiresIsoTime() {
    Map<String, String> options =
        ImmutableMap.of(
            LookupOptions.FULL_CACHE_RELOAD_STRATEGY.key(), ReloadStrategy.TIMED.name());

    assertThatThrownBy(() -> FullCacheReloadTriggerFactory.create(lookupConf(options)))
        .as("The timed strategy needs the time of day to reload at")
        .hasMessageContaining(LookupOptions.FULL_CACHE_TIMED_RELOAD_ISO_TIME.key());
  }

  private static FlinkLookupConf lookupConf(Map<String, String> options) {
    return new FlinkLookupConf(options, new Configuration());
  }
}
