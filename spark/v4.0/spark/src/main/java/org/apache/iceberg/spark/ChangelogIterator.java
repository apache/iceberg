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
package org.apache.iceberg.spark;

import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import org.apache.iceberg.ChangelogOperation;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Iterators;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.StructType;
import scala.Option;
import scala.Tuple2;
import scala.collection.Map;
import scala.collection.Seq;

/** An iterator that transforms rows from changelog tables within a single Spark task. */
public abstract class ChangelogIterator implements Iterator<Row> {
  protected static final String DELETE = ChangelogOperation.DELETE.name();
  protected static final String INSERT = ChangelogOperation.INSERT.name();
  protected static final String UPDATE_BEFORE = ChangelogOperation.UPDATE_BEFORE.name();
  protected static final String UPDATE_AFTER = ChangelogOperation.UPDATE_AFTER.name();

  private final Iterator<Row> rowIterator;
  private final int changeTypeIndex;
  private final StructType rowType;

  protected ChangelogIterator(Iterator<Row> rowIterator, StructType rowType) {
    this.rowIterator = rowIterator;
    this.rowType = rowType;
    this.changeTypeIndex = rowType.fieldIndex(MetadataColumns.CHANGE_TYPE.name());
  }

  protected int changeTypeIndex() {
    return changeTypeIndex;
  }

  protected StructType rowType() {
    return rowType;
  }

  protected String changeType(Row row) {
    String changeType = row.getString(changeTypeIndex());
    Preconditions.checkNotNull(changeType, "Change type should not be null");
    return changeType;
  }

  protected Iterator<Row> rowIterator() {
    return rowIterator;
  }

  /**
   * Creates an iterator composing {@link RemoveCarryoverIterator} and {@link ComputeUpdateIterator}
   * to remove carry-over rows and compute update rows
   *
   * @param rowIterator the iterator of rows from a changelog table
   * @param rowType the schema of the rows
   * @param identifierFields the names of the identifier columns, which determine if rows are the
   *     same
   * @return a new iterator instance
   */
  public static Iterator<Row> computeUpdates(
      Iterator<Row> rowIterator, StructType rowType, String[] identifierFields) {
    Iterator<Row> carryoverRemoveIterator = removeCarryovers(rowIterator, rowType);
    ChangelogIterator changelogIterator =
        new ComputeUpdateIterator(carryoverRemoveIterator, rowType, identifierFields);
    return Iterators.filter(changelogIterator, Objects::nonNull);
  }

  /**
   * Creates an iterator that removes carry-over rows from a changelog table.
   *
   * @param rowIterator the iterator of rows from a changelog table
   * @param rowType the schema of the rows
   * @return a new iterator instance
   */
  public static Iterator<Row> removeCarryovers(Iterator<Row> rowIterator, StructType rowType) {
    RemoveCarryoverIterator changelogIterator = new RemoveCarryoverIterator(rowIterator, rowType);
    return Iterators.filter(changelogIterator, Objects::nonNull);
  }

  public static Iterator<Row> removeNetCarryovers(Iterator<Row> rowIterator, StructType rowType) {
    ChangelogIterator changelogIterator = new RemoveNetCarryoverIterator(rowIterator, rowType);
    return Iterators.filter(changelogIterator, Objects::nonNull);
  }

  protected boolean isSameRecord(Row currentRow, Row nextRow, int[] indicesToIdentifySameRow) {
    for (int idx : indicesToIdentifySameRow) {
      if (isDifferentValue(currentRow, nextRow, idx)) {
        return false;
      }
    }

    return true;
  }

  protected boolean isDifferentValue(Row currentRow, Row nextRow, int idx) {
    return !valuesEqual(currentRow.get(idx), nextRow.get(idx));
  }

  /**
   * Compares values the way {@link Objects#deepEquals} does, which compares binary values by
   * content, except that arrays, structs, and maps are also traversed so that binary values nested
   * within them are compared by content too.
   */
  private static boolean valuesEqual(Object left, Object right) {
    if (left instanceof Seq<?> leftSeq && right instanceof Seq<?> rightSeq) {
      return seqsEqual(leftSeq, rightSeq);
    } else if (left instanceof Row leftRow && right instanceof Row rightRow) {
      return rowsEqual(leftRow, rightRow);
    } else if (left instanceof Map<?, ?> leftMap && right instanceof Map<?, ?> rightMap) {
      return mapsEqual(leftMap, rightMap);
    }

    return Objects.deepEquals(left, right);
  }

  private static boolean mapsEqual(Map<?, ?> left, Map<?, ?> right) {
    if (left.size() != right.size()) {
      return false;
    }

    scala.collection.Iterator<? extends Tuple2<?, ?>> entries = left.iterator();
    while (entries.hasNext()) {
      Tuple2<?, ?> entry = entries.next();
      Object key = entry._1();

      if (key instanceof byte[]
          || key instanceof Seq<?>
          || key instanceof Row
          || key instanceof Map<?, ?>) {
        return complexKeyMapsEqual(left, right);
      }

      Option<?> value = mapValue(right, key);
      if (value.isEmpty() || !valuesEqual(entry._2(), value.get())) {
        return false;
      }
    }

    return true;
  }

  @SuppressWarnings("unchecked")
  private static Option<?> mapValue(Map<?, ?> map, Object key) {
    return ((Map<Object, ?>) map).get(key);
  }

  private static boolean complexKeyMapsEqual(Map<?, ?> left, Map<?, ?> right) {
    List<Tuple2<?, ?>> unmatched = Lists.newArrayListWithCapacity(right.size());
    scala.collection.Iterator<? extends Tuple2<?, ?>> rightEntries = right.iterator();
    while (rightEntries.hasNext()) {
      unmatched.add(rightEntries.next());
    }

    scala.collection.Iterator<? extends Tuple2<?, ?>> leftEntries = left.iterator();
    while (leftEntries.hasNext()) {
      Tuple2<?, ?> expected = leftEntries.next();
      Iterator<Tuple2<?, ?>> candidates = unmatched.iterator();
      boolean matched = false;
      while (candidates.hasNext()) {
        Tuple2<?, ?> candidate = candidates.next();
        if (valuesEqual(expected._1(), candidate._1())
            && valuesEqual(expected._2(), candidate._2())) {
          candidates.remove();
          matched = true;
          break;
        }
      }

      if (!matched) {
        return false;
      }
    }

    return unmatched.isEmpty();
  }

  private static boolean seqsEqual(Seq<?> left, Seq<?> right) {
    int length = left.length();
    if (length != right.length()) {
      return false;
    }

    for (int index = 0; index < length; index++) {
      if (!valuesEqual(left.apply(index), right.apply(index))) {
        return false;
      }
    }

    return true;
  }

  private static boolean rowsEqual(Row left, Row right) {
    int size = left.size();
    if (size != right.size()) {
      return false;
    }

    for (int index = 0; index < size; index++) {
      if (!valuesEqual(left.get(index), right.get(index))) {
        return false;
      }
    }

    return true;
  }

  protected static int[] generateIndicesToIdentifySameRow(
      int totalColumnCount, Set<Integer> metadataColumnIndices) {
    int[] indices = new int[totalColumnCount - metadataColumnIndices.size()];

    for (int i = 0, j = 0; i < indices.length; i++) {
      if (!metadataColumnIndices.contains(i)) {
        indices[j] = i;
        j++;
      }
    }
    return indices;
  }
}
