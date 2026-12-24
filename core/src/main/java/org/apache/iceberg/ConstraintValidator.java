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
package org.apache.iceberg;

import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

/**
 * Checks that a table's constraints are consistent with its schema.
 *
 * <p>Consistency assumes the table is non-empty and that no column is constant. Dependencies are
 * inconsistent when, under that assumption, they force a column to be constant.
 */
final class ConstraintValidator {
  private static final Set<Type.TypeID> UNSUPPORTED_TYPES =
      EnumSet.of(
          Type.TypeID.FLOAT,
          Type.TypeID.DOUBLE,
          Type.TypeID.GEOMETRY,
          Type.TypeID.GEOGRAPHY,
          Type.TypeID.UNKNOWN,
          Type.TypeID.VARIANT,
          Type.TypeID.VECTOR,
          Type.TypeID.FILE);
  private static final int ASCENDING = 1;
  private static final int DESCENDING = -1;

  private ConstraintValidator() {}

  static void validate(Schema schema, List<Constraint> constraints) {
    Preconditions.checkArgument(schema != null, "Invalid schema: null");
    Preconditions.checkArgument(constraints != null, "Invalid constraints: null");

    Map<Integer, Integer> parents = indexParents(schema);
    List<FunctionalDependencyConstraint> dependencies = Lists.newArrayList();
    List<List<Integer>> keys = Lists.newArrayList();

    for (Constraint constraint : constraints) {
      switch (constraint.type()) {
        case PRIMARY_KEY -> {
          List<Integer> fieldIds = ((KeyConstraint) constraint).fieldIds();
          for (int fieldId : fieldIds) {
            checkField(schema, parents, constraint.name(), fieldId);
            Preconditions.checkArgument(
                isNonNull(schema, parents, fieldId),
                "Invalid primary-key constraint %s: field %s must be required and not nested in an optional struct",
                constraint.name(),
                fieldId);
          }
          keys.add(fieldIds);
        }
        case UNIQUE -> {
          List<Integer> fieldIds = ((KeyConstraint) constraint).fieldIds();
          boolean nonNull = true;
          for (int fieldId : fieldIds) {
            checkField(schema, parents, constraint.name(), fieldId);
            nonNull &= isNonNull(schema, parents, fieldId);
          }
          if (nonNull) {
            keys.add(fieldIds);
          }
        }
        case FUNCTIONAL_DEPENDENCY -> {
          FunctionalDependencyConstraint dependency = (FunctionalDependencyConstraint) constraint;
          checkField(schema, parents, dependency.name(), dependency.sourceFieldId());
          checkField(schema, parents, dependency.name(), dependency.targetFieldId());
          dependencies.add(dependency);
        }
        default -> {}
      }
    }

    checkOrdering(dependencies, keys);
  }

  /**
   * Validates that evolving {@code oldSchema} to {@code newSchema} preserves all constraints.
   *
   * <p>Rejects dropping constraint-referenced fields, weakening required key fields, type changes
   * that do not preserve distinctness (or ordering for ordered functional dependencies), and schema
   * changes that introduce new ordering contradictions (such as making a {@code UNIQUE} column
   * required).
   */
  static void validateSchemaEvolution(
      Schema oldSchema, Schema newSchema, List<Constraint> constraints) {
    Preconditions.checkArgument(oldSchema != null, "Invalid old schema: null");
    validate(newSchema, constraints);

    for (Constraint constraint : constraints) {
      switch (constraint.type()) {
        case PRIMARY_KEY, UNIQUE -> {
          for (int fieldId : ((KeyConstraint) constraint).fieldIds()) {
            checkTypeChange(oldSchema, newSchema, constraint.name(), fieldId, false);
          }
        }
        case FUNCTIONAL_DEPENDENCY -> {
          FunctionalDependencyConstraint dependency = (FunctionalDependencyConstraint) constraint;
          boolean ordered = dependency.direction() != null;
          checkTypeChange(
              oldSchema, newSchema, dependency.name(), dependency.sourceFieldId(), ordered);
          checkTypeChange(
              oldSchema, newSchema, dependency.name(), dependency.targetFieldId(), ordered);
        }
        default -> {}
      }
    }
  }

  private static void checkTypeChange(
      Schema oldSchema,
      Schema newSchema,
      String constraintName,
      int fieldId,
      boolean requireOrderPreserving) {
    Types.NestedField oldField = oldSchema.findField(fieldId);
    if (oldField == null) {
      return;
    }

    Type oldType = oldField.type();
    Type newType = newSchema.findField(fieldId).type();
    if (oldType.equals(newType)) {
      return;
    }

    if (requireOrderPreserving) {
      Preconditions.checkArgument(
          preservesOrdering(oldType, newType),
          "Invalid schema evolution for constraint %s: cannot change field %s from %s to %s without preserving ordering",
          constraintName,
          fieldId,
          oldType,
          newType);
    } else {
      Preconditions.checkArgument(
          preservesDistinctness(oldType, newType),
          "Invalid schema evolution for constraint %s: cannot change field %s from %s to %s without preserving distinctness",
          constraintName,
          fieldId,
          oldType,
          newType);
    }
  }

  private static boolean preservesDistinctness(Type from, Type to) {
    return isValidPromotion(from, to);
  }

  private static boolean preservesOrdering(Type from, Type to) {
    return isValidPromotion(from, to);
  }

  private static boolean isValidPromotion(Type from, Type to) {
    if (from.typeId() == Type.TypeID.INTEGER && to.typeId() == Type.TypeID.LONG) {
      return true;
    } else if (from.typeId() == Type.TypeID.DATE
        && to.typeId() == Type.TypeID.TIMESTAMP
        && !((Types.TimestampType) to).shouldAdjustToUTC()) {
      return true;
    } else if (from.typeId() == Type.TypeID.DATE
        && to.typeId() == Type.TypeID.TIMESTAMP_NANO
        && !((Types.TimestampNanoType) to).shouldAdjustToUTC()) {
      return true;
    } else if (from.typeId() == Type.TypeID.DECIMAL && to.typeId() == Type.TypeID.DECIMAL) {
      Types.DecimalType fromDecimal = (Types.DecimalType) from;
      Types.DecimalType toDecimal = (Types.DecimalType) to;
      return fromDecimal.scale() == toDecimal.scale()
          && toDecimal.precision() > fromDecimal.precision();
    }

    return false;
  }

  private static void checkField(
      Schema schema, Map<Integer, Integer> parents, String constraintName, int fieldId) {
    Types.NestedField field = schema.findField(fieldId);
    Preconditions.checkArgument(
        field != null,
        "Invalid constraint %s: field %s is not in the schema",
        constraintName,
        fieldId);
    Preconditions.checkArgument(
        field.type().isPrimitiveType() && !UNSUPPORTED_TYPES.contains(field.type().typeId()),
        "Invalid constraint %s: field %s has unsupported type %s",
        constraintName,
        fieldId,
        field.type());

    for (int ancestorId : ancestors(parents, fieldId)) {
      Type.TypeID ancestorType = schema.findField(ancestorId).type().typeId();
      Preconditions.checkArgument(
          ancestorType != Type.TypeID.LIST && ancestorType != Type.TypeID.MAP,
          "Invalid constraint %s: field %s must not be within a list or map",
          constraintName,
          fieldId);
    }
  }

  private static boolean isNonNull(Schema schema, Map<Integer, Integer> parents, int fieldId) {
    if (!schema.findField(fieldId).isRequired()) {
      return false;
    }

    for (int ancestorId : ancestors(parents, fieldId)) {
      if (!schema.findField(ancestorId).isRequired()) {
        return false;
      }
    }

    return true;
  }

  private static List<Integer> ancestors(Map<Integer, Integer> parents, int fieldId) {
    List<Integer> ancestors = Lists.newArrayList();
    for (Integer parent = parents.get(fieldId); parent != null; parent = parents.get(parent)) {
      ancestors.add(parent);
    }

    return ancestors;
  }

  private static Map<Integer, Integer> indexParents(Schema schema) {
    Map<Integer, Integer> parents = Maps.newHashMap();
    indexStructParents(schema.asStruct(), null, parents);
    return parents;
  }

  private static void indexStructParents(
      Types.StructType struct, Integer ownerId, Map<Integer, Integer> parents) {
    for (Types.NestedField field : struct.fields()) {
      indexFieldParent(field, ownerId, parents);
    }
  }

  private static void indexFieldParent(
      Types.NestedField field, Integer ownerId, Map<Integer, Integer> parents) {
    if (ownerId != null) {
      parents.put(field.fieldId(), ownerId);
    }

    Type type = field.type();
    if (type.isNestedType()) {
      for (Types.NestedField child : type.asNestedType().fields()) {
        indexFieldParent(child, field.fieldId(), parents);
      }
    }
  }

  /**
   * Checks that all functional and order dependencies can hold simultaneously on a non-empty table
   * where every column has at least two distinct values.
   *
   * <p>Any contradiction in ordering directions forces at least one column to be constant across
   * all rows (for example, if increasing {@code a} must both increase and decrease {@code c}, then
   * {@code c} can never change).
   */
  private static void checkOrdering(
      List<FunctionalDependencyConstraint> dependencies, List<List<Integer>> keys) {
    if (dependencies.isEmpty()) {
      return;
    }

    Set<Integer> fieldIdSet = new TreeSet<>();
    for (FunctionalDependencyConstraint dependency : dependencies) {
      fieldIdSet.add(dependency.sourceFieldId());
      fieldIdSet.add(dependency.targetFieldId());
    }

    List<Integer> fieldIds = Lists.newArrayList(fieldIdSet);
    Map<Integer, Integer> indexes = Maps.newHashMap();
    for (int i = 0; i < fieldIds.size(); i++) {
      indexes.put(fieldIds.get(i), i);
    }

    int fieldCount = fieldIds.size();
    boolean[][] reaches = new boolean[fieldCount][fieldCount];
    int[][] orders = new int[fieldCount][fieldCount];
    for (int i = 0; i < fieldCount; i++) {
      reaches[i][i] = true;
      orders[i][i] = ASCENDING;
    }

    for (FunctionalDependencyConstraint dependency : dependencies) {
      int source = indexes.get(dependency.sourceFieldId());
      int target = indexes.get(dependency.targetFieldId());
      reaches[source][target] = true;
      if (dependency.direction() != null) {
        setOrder(orders, source, target, sign(dependency.direction()), fieldIds);
      }
    }

    computeFdClosure(reaches, keyIndexesInScope(keys, indexes));
    propagateOrders(reaches, orders, fieldIds);
    checkSharedTargetOrders(orders, fieldIds);
  }

  /**
   * Maps each non-null key to graph indexes, dropping keys that contain a column outside the FD
   * graph. A column outside the FD graph is never the target of an FD, so no single column in the
   * graph can ever determine all fields of that key.
   */
  private static List<List<Integer>> keyIndexesInScope(
      List<List<Integer>> keys, Map<Integer, Integer> indexes) {
    List<List<Integer>> keyIndexes = Lists.newArrayList();
    for (List<Integer> key : keys) {
      List<Integer> keyIndex = Lists.newArrayList();
      for (int fieldId : key) {
        if (indexes.containsKey(fieldId)) {
          keyIndex.add(indexes.get(fieldId));
        }
      }

      if (keyIndex.size() == key.size()) {
        keyIndexes.add(keyIndex);
      }
    }

    return keyIndexes;
  }

  /**
   * Computes all implied functional dependencies. If a column {@code u} determines every column of
   * a non-null key ({@code PRIMARY KEY} or all-required {@code UNIQUE}), then equal values of
   * {@code u} identify the same row, so {@code u} functionally determines every column.
   */
  private static void computeFdClosure(boolean[][] reaches, List<List<Integer>> keyIndexes) {
    boolean superkeyAdded = true;
    while (superkeyAdded) {
      closeReaches(reaches);
      superkeyAdded = markSuperkeys(reaches, keyIndexes);
    }
  }

  /**
   * Derives all implied ordering directions until a fixed point is reached, failing if any pair
   * derives conflicting directions.
   *
   * <p>Two rules apply:
   *
   * <ul>
   *   <li><b>Composition</b>: composing two monotone functions multiplies their signs (two
   *       reversals cancel out, one reversal flips the direction).
   *   <li><b>Order transfer</b>: if sorting rows by {@code u} orders both {@code x} and {@code y},
   *       then any two rows with {@code x1 < x2} must have {@code u1} and {@code u2} ordered
   *       according to {@code orders[u][x]}, which in turn orders {@code y1} and {@code y2}. When
   *       {@code x} also functionally determines {@code y}, equal {@code x} values force equal
   *       {@code y} values, so {@code x} itself orders {@code y}. When {@code y == u}, this inverts
   *       a bijective order dependency (e.g., {@code u -> x (ASC)} plus {@code x -> u} implies
   *       {@code x -> u (ASC)}).
   * </ul>
   */
  private static void propagateOrders(boolean[][] reaches, int[][] orders, List<Integer> fieldIds) {
    boolean changed = true;
    while (changed) {
      changed = propagateTransitivity(orders, fieldIds);
      changed |= propagateOrderTransfer(reaches, orders, fieldIds);
    }
  }

  private static boolean propagateTransitivity(int[][] orders, List<Integer> fieldIds) {
    int fieldCount = orders.length;
    boolean changed = false;
    for (int a = 0; a < fieldCount; a++) {
      for (int b = 0; b < fieldCount; b++) {
        for (int c = 0; c < fieldCount; c++) {
          if (orders[a][b] != 0 && orders[b][c] != 0) {
            changed |= setOrder(orders, a, c, orders[a][b] * orders[b][c], fieldIds);
          }
        }
      }
    }

    return changed;
  }

  private static boolean propagateOrderTransfer(
      boolean[][] reaches, int[][] orders, List<Integer> fieldIds) {
    int fieldCount = orders.length;
    boolean changed = false;
    for (int u = 0; u < fieldCount; u++) {
      for (int x = 0; x < fieldCount; x++) {
        for (int y = 0; y < fieldCount; y++) {
          if (x != y && orders[u][x] != 0 && orders[u][y] != 0 && reaches[x][y]) {
            changed |= setOrder(orders, x, y, orders[u][x] * orders[u][y], fieldIds);
          }
        }
      }
    }

    return changed;
  }

  /**
   * Checks pairs of columns that share a common ordering determinant.
   *
   * <p>If sorting by {@code u} orders {@code x} and {@code y} in the same direction ({@code +1}),
   * no two rows can have {@code x1 < x2} while {@code y1 > y2}. If another determinant {@code v}
   * orders them in opposite directions ({@code -1}), no two rows can have {@code x1 < x2} while
   * {@code y1 < y2} either. Together, every pair of rows must agree on {@code x} or agree on {@code
   * y}, which is only possible if at least one of {@code x} or {@code y} is constant across the
   * entire table.
   */
  private static void checkSharedTargetOrders(int[][] orders, List<Integer> fieldIds) {
    int fieldCount = orders.length;
    int[][] pairOrders = new int[fieldCount][fieldCount];
    for (int u = 0; u < fieldCount; u++) {
      for (int x = 0; x < fieldCount; x++) {
        for (int y = x + 1; y < fieldCount; y++) {
          if (orders[u][x] != 0 && orders[u][y] != 0) {
            int pairOrder = orders[u][x] * orders[u][y];
            Preconditions.checkArgument(
                pairOrders[x][y] == 0 || pairOrders[x][y] == pairOrder,
                "Inconsistent order dependencies: fields %s and %s must move in the same and in opposite directions",
                fieldIds.get(x),
                fieldIds.get(y));
            pairOrders[x][y] = pairOrder;
          }
        }
      }
    }
  }

  private static void closeReaches(boolean[][] reaches) {
    int fieldCount = reaches.length;
    for (int k = 0; k < fieldCount; k++) {
      for (int i = 0; i < fieldCount; i++) {
        for (int j = 0; j < fieldCount; j++) {
          if (reaches[i][k] && reaches[k][j]) {
            reaches[i][j] = true;
          }
        }
      }
    }
  }

  private static boolean markSuperkeys(boolean[][] reaches, List<List<Integer>> keyIndexes) {
    boolean changed = false;
    for (int u = 0; u < reaches.length; u++) {
      if (!determinesKey(reaches[u], keyIndexes)) {
        continue;
      }

      for (int x = 0; x < reaches.length; x++) {
        if (!reaches[u][x]) {
          reaches[u][x] = true;
          changed = true;
        }
      }
    }

    return changed;
  }

  private static boolean determinesKey(boolean[] reach, List<List<Integer>> keyIndexes) {
    for (List<Integer> key : keyIndexes) {
      boolean determined = true;
      for (int index : key) {
        determined &= reach[index];
      }

      if (determined) {
        return true;
      }
    }

    return false;
  }

  private static boolean setOrder(
      int[][] orders, int from, int to, int sign, List<Integer> fieldIds) {
    if (orders[from][to] == 0) {
      orders[from][to] = sign;
      return true;
    }

    Preconditions.checkArgument(
        orders[from][to] == sign,
        "Inconsistent order dependencies: field %s cannot be both ascending and descending relative to field %s, which forces one of them to be constant",
        fieldIds.get(to),
        fieldIds.get(from));
    return false;
  }

  private static int sign(SortDirection direction) {
    return direction == SortDirection.ASC ? ASCENDING : DESCENDING;
  }
}
