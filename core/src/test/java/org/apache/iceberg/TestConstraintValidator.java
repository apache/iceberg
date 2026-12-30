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

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.stream.Stream;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class TestConstraintValidator {
  private static final Schema SCHEMA =
      new Schema(
          required(1, "a", Types.IntegerType.get()),
          required(2, "b", Types.IntegerType.get()),
          required(3, "c", Types.IntegerType.get()),
          required(4, "x", Types.IntegerType.get()),
          required(5, "y", Types.IntegerType.get()),
          required(6, "z", Types.IntegerType.get()));

  @ParameterizedTest
  @MethodSource("consistentDependencies")
  void consistentDependenciesAreAccepted(List<Constraint> constraints) {
    assertThatCode(() -> ConstraintValidator.validate(SCHEMA, constraints))
        .doesNotThrowAnyException();
  }

  @ParameterizedTest
  @MethodSource("inconsistentDependencies")
  void inconsistentDependenciesAreRejected(List<Constraint> constraints) {
    assertThatThrownBy(() -> ConstraintValidator.validate(SCHEMA, constraints))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("Inconsistent order dependencies");
  }

  @Test
  void dependencyOnFieldMissingFromSchemaIsRejected() {
    Schema withoutC =
        new Schema(
            required(1, "a", Types.IntegerType.get()), required(2, "b", Types.IntegerType.get()));

    assertThatThrownBy(
            () ->
                ConstraintValidator.validate(
                    withoutC, List.of(dependency(1, 3, SortDirection.ASC))))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid constraint fd1-3: field 3 is not in the schema");
  }

  @Test
  void dependencyOnUnsupportedTypeIsRejected() {
    Schema withFloat =
        new Schema(
            required(1, "f", Types.FloatType.get()), required(2, "i", Types.IntegerType.get()));

    assertThatThrownBy(
            () -> ConstraintValidator.validate(withFloat, List.of(dependency(1, 2, null))))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid constraint fd1-2: field 1 has unsupported type float");
  }

  @Test
  void dependencyWithinListIsRejected() {
    Schema withList =
        new Schema(
            required(1, "a", Types.IntegerType.get()),
            required(2, "l", Types.ListType.ofRequired(3, Types.IntegerType.get())));

    assertThatThrownBy(
            () -> ConstraintValidator.validate(withList, List.of(dependency(1, 3, null))))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid constraint fd1-3: field 3 must not be within a list or map");
  }

  @Test
  void primaryKeyOnNullableFieldIsRejected() {
    Schema withOptional =
        new Schema(
            optional(1, "a", Types.IntegerType.get()), required(2, "b", Types.IntegerType.get()));
    Constraint primaryKey = BaseConstraint.primaryKey(1, "pk", false, 1000L, List.of(1));

    assertThatThrownBy(() -> ConstraintValidator.validate(withOptional, List.of(primaryKey)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Invalid primary-key constraint pk: field 1 must be required and not nested in an optional struct");
  }

  @Test
  void schemaEvolutionDroppingReferencedFieldIsRejected() {
    Schema oldSchema =
        new Schema(
            required(1, "a", Types.IntegerType.get()), required(2, "b", Types.IntegerType.get()));
    Schema newSchema = new Schema(required(1, "a", Types.IntegerType.get()));

    assertThatThrownBy(
            () ->
                ConstraintValidator.validateSchemaEvolution(
                    oldSchema, newSchema, List.of(dependency(1, 2, SortDirection.ASC))))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid constraint fd1-2: field 2 is not in the schema");
  }

  @Test
  void schemaEvolutionDroppingUnreferencedFieldIsAllowed() {
    Schema oldSchema =
        new Schema(
            required(1, "a", Types.IntegerType.get()),
            required(2, "b", Types.IntegerType.get()),
            required(3, "c", Types.IntegerType.get()));
    Schema newSchema =
        new Schema(
            required(1, "a", Types.IntegerType.get()), required(2, "b", Types.IntegerType.get()));

    assertThatCode(
            () ->
                ConstraintValidator.validateSchemaEvolution(
                    oldSchema, newSchema, List.of(dependency(1, 2, SortDirection.ASC))))
        .doesNotThrowAnyException();
  }

  @Test
  void schemaEvolutionAllowingOrderPreservingPromotions() {
    Schema oldSchema =
        new Schema(
            required(1, "id", Types.IntegerType.get()),
            required(2, "dt", Types.DateType.get()),
            required(3, "amt", Types.DecimalType.of(10, 2)));
    Schema newSchema =
        new Schema(
            required(1, "id", Types.LongType.get()),
            required(2, "dt", Types.TimestampType.withoutZone()),
            required(3, "amt", Types.DecimalType.of(18, 2)));

    List<Constraint> constraints =
        List.of(
            dependency(1, 2, SortDirection.ASC),
            dependency(2, 3, SortDirection.ASC),
            BaseConstraint.primaryKey(10, "pk", false, 1000L, List.of(1)));

    assertThatCode(
            () -> ConstraintValidator.validateSchemaEvolution(oldSchema, newSchema, constraints))
        .doesNotThrowAnyException();
  }

  @Test
  void schemaEvolutionRejectingNonOrderPreservingTypeChange() {
    Schema oldSchema =
        new Schema(
            required(1, "a", Types.IntegerType.get()), required(2, "b", Types.IntegerType.get()));
    Schema newSchema =
        new Schema(
            required(1, "a", Types.StringType.get()), required(2, "b", Types.IntegerType.get()));

    assertThatThrownBy(
            () ->
                ConstraintValidator.validateSchemaEvolution(
                    oldSchema, newSchema, List.of(dependency(1, 2, SortDirection.ASC))))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Invalid schema evolution for constraint fd1-2: cannot change field 1 from int to string without preserving ordering");
  }

  @Test
  void schemaEvolutionRejectingNonDistinctnessPreservingTypeChange() {
    Schema oldSchema =
        new Schema(
            required(1, "a", Types.DecimalType.of(10, 2)),
            required(2, "b", Types.IntegerType.get()));
    Schema newSchema =
        new Schema(
            required(1, "a", Types.DecimalType.of(10, 3)),
            required(2, "b", Types.IntegerType.get()));

    assertThatThrownBy(
            () ->
                ConstraintValidator.validateSchemaEvolution(
                    oldSchema, newSchema, List.of(dependency(1, 2, null))))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Invalid schema evolution for constraint fd1-2: cannot change field 1 from decimal(10, 2) to decimal(10, 3) without preserving distinctness");
  }

  @Test
  void schemaEvolutionRequiringUniqueColumnExposesOrderingConflict() {
    Schema oldSchema =
        new Schema(
            required(1, "a", Types.IntegerType.get()),
            required(2, "b", Types.IntegerType.get()),
            required(3, "c", Types.IntegerType.get()),
            optional(4, "x", Types.IntegerType.get()),
            required(5, "y", Types.IntegerType.get()),
            required(6, "z", Types.IntegerType.get()));
    Schema newSchema =
        new Schema(
            required(1, "a", Types.IntegerType.get()),
            required(2, "b", Types.IntegerType.get()),
            required(3, "c", Types.IntegerType.get()),
            required(4, "x", Types.IntegerType.get()),
            required(5, "y", Types.IntegerType.get()),
            required(6, "z", Types.IntegerType.get()));

    // With x optional, UNIQUE(x) does not imply x -> z, so the 6-cycle is consistent.
    // Making x required turns x into a superkey, deriving x -> z (DESC) via order transfer from a,
    // which derives b -> z (DESC) and conflicts with c ordering (y, z) in the same direction.
    List<Constraint> constraints =
        List.of(
            BaseConstraint.unique(10, "uq_x", false, 1000L, List.of(4)),
            dependency(1, 4, SortDirection.ASC),
            dependency(1, 6, SortDirection.DESC),
            dependency(2, 4, SortDirection.ASC),
            dependency(2, 5, SortDirection.ASC),
            dependency(3, 5, SortDirection.ASC),
            dependency(3, 6, SortDirection.ASC));

    assertThatCode(() -> ConstraintValidator.validate(oldSchema, constraints))
        .doesNotThrowAnyException();
    assertThatThrownBy(
            () -> ConstraintValidator.validateSchemaEvolution(oldSchema, newSchema, constraints))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("Inconsistent order dependencies");
  }

  private static Stream<Arguments> consistentDependencies() {
    return Stream.of(
        Arguments.of(
            Named.of(
                "ordered chain",
                List.of(dependency(1, 2, SortDirection.ASC), dependency(2, 3, SortDirection.ASC)))),
        Arguments.of(
            Named.of(
                "same direction through a shared determinant",
                List.of(
                    dependency(1, 2, SortDirection.ASC),
                    dependency(1, 3, SortDirection.ASC),
                    dependency(2, 3, SortDirection.ASC)))),
        Arguments.of(
            Named.of(
                "opposite directions to a shared target from the same direction",
                List.of(
                    dependency(1, 4, SortDirection.ASC),
                    dependency(1, 5, SortDirection.DESC),
                    dependency(2, 4, SortDirection.ASC),
                    dependency(2, 5, SortDirection.DESC)))),
        Arguments.of(
            Named.of(
                "mutual dependencies without ordering",
                List.of(
                    dependency(1, 2, null),
                    dependency(2, 1, null),
                    dependency(1, 3, SortDirection.ASC)))),
        Arguments.of(
            Named.of(
                "six columns with opposite and same directions across a cycle",
                List.of(
                    dependency(1, 4, SortDirection.ASC),
                    dependency(1, 6, SortDirection.DESC),
                    dependency(2, 4, SortDirection.ASC),
                    dependency(2, 5, SortDirection.ASC),
                    dependency(3, 5, SortDirection.ASC),
                    dependency(3, 6, SortDirection.ASC)))));
  }

  private static Stream<Arguments> inconsistentDependencies() {
    return Stream.of(
        Arguments.of(
            Named.of(
                "same pair in both directions",
                List.of(
                    dependency(1, 2, SortDirection.ASC), dependency(1, 2, SortDirection.DESC)))),
        Arguments.of(
            Named.of(
                "conflicting directed paths through a common source",
                List.of(
                    dependency(1, 2, SortDirection.ASC),
                    dependency(1, 3, SortDirection.ASC),
                    dependency(2, 3, SortDirection.DESC)))),
        Arguments.of(
            Named.of(
                "negative directed cycle",
                List.of(
                    dependency(1, 2, SortDirection.ASC),
                    dependency(2, 3, SortDirection.ASC),
                    dependency(3, 1, SortDirection.DESC)))),
        Arguments.of(
            Named.of(
                "inverted direction through a mutual dependency",
                List.of(
                    dependency(1, 2, SortDirection.ASC),
                    dependency(2, 1, null),
                    dependency(2, 3, SortDirection.DESC),
                    dependency(4, 1, SortDirection.ASC),
                    dependency(4, 3, SortDirection.ASC)))),
        Arguments.of(
            Named.of(
                "opposite and same directions to two shared targets",
                List.of(
                    dependency(1, 4, SortDirection.ASC),
                    dependency(1, 5, SortDirection.DESC),
                    dependency(2, 4, SortDirection.ASC),
                    dependency(2, 5, SortDirection.ASC)))));
  }

  private static Constraint dependency(int source, int target, SortDirection direction) {
    return BaseConstraint.functionalDependency(
        1, "fd" + source + "-" + target, false, 1000L, source, target, direction);
  }
}
