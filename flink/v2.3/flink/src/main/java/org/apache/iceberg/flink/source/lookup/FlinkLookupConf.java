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

import java.time.Duration;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.flink.annotation.Internal;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.connector.source.lookup.LookupOptions;
import org.apache.flink.table.connector.source.lookup.LookupOptions.LookupCacheType;
import org.apache.flink.table.connector.source.lookup.LookupOptions.ReloadStrategy;
import org.apache.flink.table.connector.source.lookup.cache.trigger.PeriodicCacheReloadTrigger.ScheduleMode;
import org.apache.iceberg.flink.FlinkConfParser;
import org.apache.iceberg.flink.FlinkReadOptions;

/**
 * Lookup join options. Table options and query hints use the option names directly, while the Flink
 * configuration uses the same names with the {@code connector.iceberg.} prefix.
 */
@Internal
public class FlinkLookupConf {

  private final FlinkConfParser confParser;

  public FlinkLookupConf(Map<String, String> options, ReadableConfig flinkConfig) {
    this.confParser = new FlinkConfParser(options, flinkConfig);
  }

  public @Nullable LookupCacheType cacheType() {
    return confParser
        .enumConfParser(LookupCacheType.class)
        .option(LookupOptions.CACHE_TYPE.key())
        .flinkConfig(IcebergLookupOptions.CACHE_TYPE_OPTION)
        .parseOptional();
  }

  public boolean eagerLoad() {
    return confParser
        .booleanConf()
        .option(IcebergLookupOptions.FULL_CACHE_EAGER_LOAD.key())
        .flinkConfig(IcebergLookupOptions.FULL_CACHE_EAGER_LOAD_OPTION)
        .defaultValue(IcebergLookupOptions.FULL_CACHE_EAGER_LOAD.defaultValue())
        .parse();
  }

  public boolean caseSensitive() {
    return confParser
        .booleanConf()
        .option(FlinkReadOptions.CASE_SENSITIVE)
        .flinkConfig(FlinkReadOptions.CASE_SENSITIVE_OPTION)
        .defaultValue(FlinkReadOptions.CASE_SENSITIVE_OPTION.defaultValue())
        .parse();
  }

  public @Nullable ReloadStrategy reloadStrategy() {
    return confParser
        .enumConfParser(ReloadStrategy.class)
        .option(LookupOptions.FULL_CACHE_RELOAD_STRATEGY.key())
        .flinkConfig(IcebergLookupOptions.FULL_CACHE_RELOAD_STRATEGY_OPTION)
        .parseOptional();
  }

  public @Nullable Duration periodicReloadInterval() {
    return confParser
        .durationConf()
        .option(LookupOptions.FULL_CACHE_PERIODIC_RELOAD_INTERVAL.key())
        .flinkConfig(IcebergLookupOptions.FULL_CACHE_PERIODIC_RELOAD_INTERVAL_OPTION)
        .parseOptional();
  }

  public @Nullable ScheduleMode periodicReloadScheduleMode() {
    return confParser
        .enumConfParser(ScheduleMode.class)
        .option(LookupOptions.FULL_CACHE_PERIODIC_RELOAD_SCHEDULE_MODE.key())
        .flinkConfig(IcebergLookupOptions.FULL_CACHE_PERIODIC_RELOAD_SCHEDULE_MODE_OPTION)
        .parseOptional();
  }

  public @Nullable String timedReloadIsoTime() {
    return confParser
        .stringConf()
        .option(LookupOptions.FULL_CACHE_TIMED_RELOAD_ISO_TIME.key())
        .flinkConfig(IcebergLookupOptions.FULL_CACHE_TIMED_RELOAD_ISO_TIME_OPTION)
        .parseOptional();
  }

  public @Nullable Integer timedReloadIntervalInDays() {
    return confParser
        .intConf()
        .option(LookupOptions.FULL_CACHE_TIMED_RELOAD_INTERVAL_IN_DAYS.key())
        .flinkConfig(IcebergLookupOptions.FULL_CACHE_TIMED_RELOAD_INTERVAL_IN_DAYS_OPTION)
        .parseOptional();
  }
}
