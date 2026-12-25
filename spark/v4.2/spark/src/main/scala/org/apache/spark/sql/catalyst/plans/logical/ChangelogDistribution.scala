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
package org.apache.spark.sql.catalyst.plans.logical

import org.apache.spark.sql.Column
import org.apache.spark.sql.Dataset
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.trees.TreeNodeTag

private[sql] case class ChangelogDistribution(keys: Seq[Expression], child: LogicalPlan)
    extends UnaryNode {
  override def output: Seq[Attribute] = child.output

  override protected def withNewChildInternal(newChild: LogicalPlan): LogicalPlan =
    copy(child = newChild)
}

private[sql] object ChangelogDistribution {
  private val ChangelogRepartition = TreeNodeTag[Unit]("iceberg.changelog.repartition")

  def prepare(df: Dataset[Row], columns: Array[Column]): Dataset[Row] = {
    val repartitioned = df.repartition(columns.toIndexedSeq: _*)
    repartitioned.queryExecution.analyzed.setTagValue(ChangelogRepartition, ())
    repartitioned
  }

  def isChangelogRepartition(plan: RepartitionByExpression): Boolean =
    plan.getTagValue(ChangelogRepartition).isDefined
}
