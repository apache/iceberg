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
package org.apache.spark.sql.catalyst.optimizer

import org.apache.iceberg.spark.SparkSQLProperties
import org.apache.iceberg.spark.source.SparkChangelogTable
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.logical.ChangelogDistribution
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.plans.logical.RepartitionByExpression
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.REPARTITION_OPERATION
import org.apache.spark.sql.execution.datasources.v2.ExtractV2Table
import org.apache.spark.sql.internal.SQLConf
import scala.jdk.CollectionConverters._

// Spark can reload the table when resolving a temporary view. Apply grouping after that refresh.
object ApplyChangelogGrouping extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    plan.transformDownWithPruning(_.containsPattern(REPARTITION_OPERATION)) {
      case repartition @ RepartitionByExpression(
            keys,
            relation @ ExtractV2Table(table: SparkChangelogTable),
            None,
            None)
          if ChangelogDistribution.isChangelogRepartition(repartition) &&
            groupingEnabled && keys.forall(_.isInstanceOf[Attribute]) =>
        val columns = repartition.references.map(_.name).toSet
        val grouped = table.copyForChangelogView(columns.asJava)
        ChangelogDistribution(keys, relation.copy(table = grouped))
    }
  }

  private def groupingEnabled: Boolean = {
    conf.v2BucketingEnabled &&
    !conf.getConf(SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_DISTRIBUTION) &&
    conf
      .getConfString(
        SparkSQLProperties.PRESERVE_DATA_GROUPING,
        SparkSQLProperties.PRESERVE_DATA_GROUPING_DEFAULT.toString)
      .equalsIgnoreCase("true")
  }
}
