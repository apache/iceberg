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
import org.apache.flink.annotation.Internal;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.table.connector.source.lookup.LookupOptions;
import org.apache.flink.table.connector.source.lookup.LookupOptions.LookupCacheType;
import org.apache.flink.table.connector.source.lookup.LookupOptions.ReloadStrategy;
import org.apache.flink.table.connector.source.lookup.cache.trigger.PeriodicCacheReloadTrigger.ScheduleMode;

/** Lookup join options for the Iceberg table source. */
@Internal
public class IcebergLookupOptions {

  private static final String FLINK_CONFIG_PREFIX = "connector.iceberg.";

  public static final ConfigOption<Boolean> FULL_CACHE_EAGER_LOAD =
      ConfigOptions.key("lookup.full-cache.eager-load")
          .booleanType()
          .defaultValue(true)
          .withDescription(
              "Whether to load the full lookup cache when the lookup function is opened, instead "
                  + "of on the first lookup. Eager loading narrows the window in which the subtasks "
                  + "of the join can end up on different snapshots of the dimension table, and "
                  + "fails the job at startup if the table cannot be read, at the cost of a longer "
                  + "deployment.");

  public static final ConfigOption<LookupCacheType> CACHE_TYPE_OPTION =
      ConfigOptions.key(FLINK_CONFIG_PREFIX + LookupOptions.CACHE_TYPE.key())
          .enumType(LookupCacheType.class)
          .noDefaultValue();

  public static final ConfigOption<Boolean> FULL_CACHE_EAGER_LOAD_OPTION =
      ConfigOptions.key(FLINK_CONFIG_PREFIX + FULL_CACHE_EAGER_LOAD.key())
          .booleanType()
          .noDefaultValue();

  public static final ConfigOption<ReloadStrategy> FULL_CACHE_RELOAD_STRATEGY_OPTION =
      ConfigOptions.key(FLINK_CONFIG_PREFIX + LookupOptions.FULL_CACHE_RELOAD_STRATEGY.key())
          .enumType(ReloadStrategy.class)
          .noDefaultValue();

  public static final ConfigOption<Duration> FULL_CACHE_PERIODIC_RELOAD_INTERVAL_OPTION =
      ConfigOptions.key(
              FLINK_CONFIG_PREFIX + LookupOptions.FULL_CACHE_PERIODIC_RELOAD_INTERVAL.key())
          .durationType()
          .noDefaultValue();

  public static final ConfigOption<ScheduleMode> FULL_CACHE_PERIODIC_RELOAD_SCHEDULE_MODE_OPTION =
      ConfigOptions.key(
              FLINK_CONFIG_PREFIX + LookupOptions.FULL_CACHE_PERIODIC_RELOAD_SCHEDULE_MODE.key())
          .enumType(ScheduleMode.class)
          .noDefaultValue();

  public static final ConfigOption<String> FULL_CACHE_TIMED_RELOAD_ISO_TIME_OPTION =
      ConfigOptions.key(FLINK_CONFIG_PREFIX + LookupOptions.FULL_CACHE_TIMED_RELOAD_ISO_TIME.key())
          .stringType()
          .noDefaultValue();

  public static final ConfigOption<Integer> FULL_CACHE_TIMED_RELOAD_INTERVAL_IN_DAYS_OPTION =
      ConfigOptions.key(
              FLINK_CONFIG_PREFIX + LookupOptions.FULL_CACHE_TIMED_RELOAD_INTERVAL_IN_DAYS.key())
          .intType()
          .noDefaultValue();

  private IcebergLookupOptions() {}
}
