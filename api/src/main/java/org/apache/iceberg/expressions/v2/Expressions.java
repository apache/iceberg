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
package org.apache.iceberg.expressions.v2;

import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.iceberg.expressions.v2.Expression.Operation;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;

/** Factory methods for creating unbound expressions and predicate constants. */
public final class Expressions {
  private static final Pattern HAS_WIDTH = Pattern.compile("([^\\[]+)\\[(\\d+)\\]");

  private Expressions() {}

  /**
   * Returns the predicate constant true.
   *
   * @return a predicate that is always true
   */
  public static UnboundPredicate alwaysTrue() {
    return True.INSTANCE;
  }

  /**
   * Returns the predicate constant false.
   *
   * @return a predicate that is always false
   */
  public static UnboundPredicate alwaysFalse() {
    return False.INSTANCE;
  }

  /**
   * Creates a predicate that is true when its child is false.
   *
   * @param child the predicate to negate
   * @return a not predicate, or a constant when the child is a constant or a negation
   */
  public static UnboundPredicate not(UnboundPredicate child) {
    if (child.op() == Operation.TRUE) {
      return False.INSTANCE;
    } else if (child.op() == Operation.FALSE) {
      return True.INSTANCE;
    } else if (child instanceof UnboundNot negated) {
      return negated.child();
    }

    return new UnboundNot(child);
  }

  /**
   * Creates a predicate that is true when both children are true.
   *
   * @param left the left child predicate
   * @param right the right child predicate
   * @return an and predicate, or a simplified predicate for constant children
   */
  public static UnboundPredicate and(UnboundPredicate left, UnboundPredicate right) {
    if (left.op() == Operation.FALSE || right.op() == Operation.FALSE) {
      return False.INSTANCE;
    } else if (left.op() == Operation.TRUE) {
      return right;
    } else if (right.op() == Operation.TRUE) {
      return left;
    }

    return new UnboundAnd(left, right);
  }

  /**
   * Creates a predicate that is true when all the given predicates are true.
   *
   * @param left the first child predicate
   * @param right the second child predicate
   * @param more additional child predicates
   * @return an and predicate, or a simplified predicate for constant children
   */
  public static UnboundPredicate and(
      UnboundPredicate left, UnboundPredicate right, UnboundPredicate... more) {
    UnboundPredicate result = and(left, right);
    for (UnboundPredicate predicate : more) {
      result = and(result, predicate);
    }

    return result;
  }

  /**
   * Creates a predicate that is true when either child is true.
   *
   * @param left the left child predicate
   * @param right the right child predicate
   * @return an or predicate, or a simplified predicate for constant children
   */
  public static UnboundPredicate or(UnboundPredicate left, UnboundPredicate right) {
    if (left.op() == Operation.TRUE || right.op() == Operation.TRUE) {
      return True.INSTANCE;
    } else if (left.op() == Operation.FALSE) {
      return right;
    } else if (right.op() == Operation.FALSE) {
      return left;
    }

    return new UnboundOr(left, right);
  }

  /**
   * Creates a predicate that is true when any of the given predicates is true.
   *
   * @param left the first child predicate
   * @param right the second child predicate
   * @param more additional child predicates
   * @return an or predicate, or a simplified predicate for constant children
   */
  public static UnboundPredicate or(
      UnboundPredicate left, UnboundPredicate right, UnboundPredicate... more) {
    UnboundPredicate result = or(left, right);
    for (UnboundPredicate predicate : more) {
      result = or(result, predicate);
    }

    return result;
  }

  /**
   * Creates a predicate that tests whether the named field is null.
   *
   * @param name the name of the field to test
   * @return an is null predicate
   */
  public static UnboundPredicate isNull(String name) {
    return isNull(ref(name));
  }

  /**
   * Creates a predicate that tests whether the value expression is null.
   *
   * @param child the value expression to test
   * @return an is null predicate
   */
  public static UnboundPredicate isNull(UnboundValueExpression child) {
    return new UnboundUnaryPredicate(Operation.IS_NULL, child);
  }

  /**
   * Creates a predicate that tests whether the named field is not null.
   *
   * @param name the name of the field to test
   * @return a not null predicate
   */
  public static UnboundPredicate notNull(String name) {
    return notNull(ref(name));
  }

  /**
   * Creates a predicate that tests whether the value expression is not null.
   *
   * @param child the value expression to test
   * @return a not null predicate
   */
  public static UnboundPredicate notNull(UnboundValueExpression child) {
    return new UnboundUnaryPredicate(Operation.NOT_NULL, child);
  }

  /**
   * Creates a predicate that tests whether the named field is NaN.
   *
   * @param name the name of the float or double field to test
   * @return an is NaN predicate
   */
  public static UnboundPredicate isNaN(String name) {
    return isNaN(ref(name));
  }

  /**
   * Creates a predicate that tests whether the value expression is NaN.
   *
   * @param child the float or double value expression to test
   * @return an is NaN predicate
   */
  public static UnboundPredicate isNaN(UnboundValueExpression child) {
    return new UnboundUnaryPredicate(Operation.IS_NAN, child);
  }

  /**
   * Creates a predicate that tests whether the named field is not NaN.
   *
   * @param name the name of the float or double field to test
   * @return a not NaN predicate
   */
  public static UnboundPredicate notNaN(String name) {
    return notNaN(ref(name));
  }

  /**
   * Creates a predicate that tests whether the value expression is not NaN.
   *
   * @param child the float or double value expression to test
   * @return a not NaN predicate
   */
  public static UnboundPredicate notNaN(UnboundValueExpression child) {
    return new UnboundUnaryPredicate(Operation.NOT_NAN, child);
  }

  /**
   * Creates a comparison of the named field with a value.
   *
   * @param name the name of the field to compare
   * @param value the value to compare with
   * @return an equal predicate
   */
  public static UnboundPredicate equal(String name, Object value) {
    return equal(ref(name), value);
  }

  /**
   * Creates a comparison of two value expressions.
   *
   * @param left the left operand
   * @param right the right operand
   * @return an equal predicate
   */
  public static UnboundPredicate equal(UnboundValueExpression left, UnboundValueExpression right) {
    return new UnboundComparison(Operation.EQ, left, right);
  }

  /**
   * Creates a comparison of a value expression with a literal value.
   *
   * @param left the left operand
   * @param value the value to compare with
   * @return an equal predicate
   */
  public static UnboundPredicate equal(UnboundValueExpression left, Object value) {
    return new UnboundComparison(Operation.EQ, left, Literal.from(value));
  }

  /**
   * Creates a comparison of the named field with a value.
   *
   * @param name the name of the field to compare
   * @param value the value to compare with
   * @return a not equal predicate
   */
  public static UnboundPredicate notEqual(String name, Object value) {
    return notEqual(ref(name), value);
  }

  /**
   * Creates a comparison of two value expressions.
   *
   * @param left the left operand
   * @param right the right operand
   * @return a not equal predicate
   */
  public static UnboundPredicate notEqual(
      UnboundValueExpression left, UnboundValueExpression right) {
    return new UnboundComparison(Operation.NOT_EQ, left, right);
  }

  /**
   * Creates a comparison of a value expression with a literal value.
   *
   * @param left the left operand
   * @param value the value to compare with
   * @return a not equal predicate
   */
  public static UnboundPredicate notEqual(UnboundValueExpression left, Object value) {
    return new UnboundComparison(Operation.NOT_EQ, left, Literal.from(value));
  }

  /**
   * Creates a comparison of the named field with a value.
   *
   * @param name the name of the field to compare
   * @param value the value to compare with
   * @return a less than predicate
   */
  public static UnboundPredicate lessThan(String name, Object value) {
    return lessThan(ref(name), value);
  }

  /**
   * Creates a comparison of two value expressions.
   *
   * @param left the left operand
   * @param right the right operand
   * @return a less than predicate
   */
  public static UnboundPredicate lessThan(
      UnboundValueExpression left, UnboundValueExpression right) {
    return new UnboundComparison(Operation.LT, left, right);
  }

  /**
   * Creates a comparison of a value expression with a literal value.
   *
   * @param left the left operand
   * @param value the value to compare with
   * @return a less than predicate
   */
  public static UnboundPredicate lessThan(UnboundValueExpression left, Object value) {
    return new UnboundComparison(Operation.LT, left, Literal.from(value));
  }

  /**
   * Creates a comparison of the named field with a value.
   *
   * @param name the name of the field to compare
   * @param value the value to compare with
   * @return a less than or equal predicate
   */
  public static UnboundPredicate lessThanOrEqual(String name, Object value) {
    return lessThanOrEqual(ref(name), value);
  }

  /**
   * Creates a comparison of two value expressions.
   *
   * @param left the left operand
   * @param right the right operand
   * @return a less than or equal predicate
   */
  public static UnboundPredicate lessThanOrEqual(
      UnboundValueExpression left, UnboundValueExpression right) {
    return new UnboundComparison(Operation.LT_EQ, left, right);
  }

  /**
   * Creates a comparison of a value expression with a literal value.
   *
   * @param left the left operand
   * @param value the value to compare with
   * @return a less than or equal predicate
   */
  public static UnboundPredicate lessThanOrEqual(UnboundValueExpression left, Object value) {
    return new UnboundComparison(Operation.LT_EQ, left, Literal.from(value));
  }

  /**
   * Creates a comparison of the named field with a value.
   *
   * @param name the name of the field to compare
   * @param value the value to compare with
   * @return a greater than predicate
   */
  public static UnboundPredicate greaterThan(String name, Object value) {
    return greaterThan(ref(name), value);
  }

  /**
   * Creates a comparison of two value expressions.
   *
   * @param left the left operand
   * @param right the right operand
   * @return a greater than predicate
   */
  public static UnboundPredicate greaterThan(
      UnboundValueExpression left, UnboundValueExpression right) {
    return new UnboundComparison(Operation.GT, left, right);
  }

  /**
   * Creates a comparison of a value expression with a literal value.
   *
   * @param left the left operand
   * @param value the value to compare with
   * @return a greater than predicate
   */
  public static UnboundPredicate greaterThan(UnboundValueExpression left, Object value) {
    return new UnboundComparison(Operation.GT, left, Literal.from(value));
  }

  /**
   * Creates a comparison of the named field with a value.
   *
   * @param name the name of the field to compare
   * @param value the value to compare with
   * @return a greater than or equal predicate
   */
  public static UnboundPredicate greaterThanOrEqual(String name, Object value) {
    return greaterThanOrEqual(ref(name), value);
  }

  /**
   * Creates a comparison of two value expressions.
   *
   * @param left the left operand
   * @param right the right operand
   * @return a greater than or equal predicate
   */
  public static UnboundPredicate greaterThanOrEqual(
      UnboundValueExpression left, UnboundValueExpression right) {
    return new UnboundComparison(Operation.GT_EQ, left, right);
  }

  /**
   * Creates a comparison of a value expression with a literal value.
   *
   * @param left the left operand
   * @param value the value to compare with
   * @return a greater than or equal predicate
   */
  public static UnboundPredicate greaterThanOrEqual(UnboundValueExpression left, Object value) {
    return new UnboundComparison(Operation.GT_EQ, left, Literal.from(value));
  }

  /**
   * Creates a comparison of the named string field with a prefix.
   *
   * @param name the name of the string field to test
   * @param value the prefix to match
   * @return a starts with predicate
   */
  public static UnboundPredicate startsWith(String name, String value) {
    return startsWith(ref(name), value);
  }

  /**
   * Creates a comparison of two string value expressions.
   *
   * @param left the string operand to test
   * @param right the prefix operand
   * @return a starts with predicate
   */
  public static UnboundPredicate startsWith(
      UnboundValueExpression left, UnboundValueExpression right) {
    return new UnboundComparison(Operation.STARTS_WITH, left, right);
  }

  /**
   * Creates a comparison of a string value expression with a literal prefix.
   *
   * @param left the string operand to test
   * @param value the prefix to match
   * @return a starts with predicate
   */
  public static UnboundPredicate startsWith(UnboundValueExpression left, String value) {
    return new UnboundComparison(Operation.STARTS_WITH, left, Literal.of(value));
  }

  /**
   * Creates a comparison of the named string field with a prefix.
   *
   * @param name the name of the string field to test
   * @param value the prefix to match
   * @return a not starts with predicate
   */
  public static UnboundPredicate notStartsWith(String name, String value) {
    return notStartsWith(ref(name), value);
  }

  /**
   * Creates a comparison of two string value expressions.
   *
   * @param left the string operand to test
   * @param right the prefix operand
   * @return a not starts with predicate
   */
  public static UnboundPredicate notStartsWith(
      UnboundValueExpression left, UnboundValueExpression right) {
    return new UnboundComparison(Operation.NOT_STARTS_WITH, left, right);
  }

  /**
   * Creates a comparison of a string value expression with a literal prefix.
   *
   * @param left the string operand to test
   * @param value the prefix to match
   * @return a not starts with predicate
   */
  public static UnboundPredicate notStartsWith(UnboundValueExpression left, String value) {
    return new UnboundComparison(Operation.NOT_STARTS_WITH, left, Literal.of(value));
  }

  /**
   * Creates a predicate that tests whether the named field is in a set of values.
   *
   * @param name the name of the field to test
   * @param values the values of the set
   * @return an in predicate
   */
  public static UnboundPredicate in(String name, Object... values) {
    return in(ref(name), values);
  }

  /**
   * Creates a predicate that tests whether a value expression is in a set of values.
   *
   * @param child the value expression to test
   * @param values the values of the set
   * @return an in predicate
   */
  public static UnboundPredicate in(UnboundValueExpression child, Object... values) {
    return new UnboundSetPredicate(Operation.IN, child, literals(values));
  }

  /**
   * Creates a predicate that tests whether the named field is in a collection of values.
   *
   * @param name the name of the field to test
   * @param values the values of the set
   * @return an in predicate
   */
  public static UnboundPredicate in(String name, Collection<?> values) {
    return in(ref(name), values.toArray());
  }

  /**
   * Creates a predicate that tests whether a value expression is in a collection of values.
   *
   * @param child the value expression to test
   * @param values the values of the set
   * @return an in predicate
   */
  public static UnboundPredicate in(UnboundValueExpression child, Collection<?> values) {
    return in(child, values.toArray());
  }

  /**
   * Creates a predicate that tests whether the named field is in a set of values.
   *
   * @param name the name of the field to test
   * @param values the values of the set
   * @return a not in predicate
   */
  public static UnboundPredicate notIn(String name, Object... values) {
    return notIn(ref(name), values);
  }

  /**
   * Creates a predicate that tests whether a value expression is in a set of values.
   *
   * @param child the value expression to test
   * @param values the values of the set
   * @return a not in predicate
   */
  public static UnboundPredicate notIn(UnboundValueExpression child, Object... values) {
    return new UnboundSetPredicate(Operation.NOT_IN, child, literals(values));
  }

  /**
   * Creates a predicate that tests whether the named field is not in a collection of values.
   *
   * @param name the name of the field to test
   * @param values the values of the set
   * @return a not in predicate
   */
  public static UnboundPredicate notIn(String name, Collection<?> values) {
    return notIn(ref(name), values.toArray());
  }

  /**
   * Creates a predicate that tests whether a value expression is not in a collection of values.
   *
   * @param child the value expression to test
   * @param values the values of the set
   * @return a not in predicate
   */
  public static UnboundPredicate notIn(UnboundValueExpression child, Collection<?> values) {
    return notIn(child, values.toArray());
  }

  /**
   * Creates a predicate constant for the {@code TRUE} or {@code FALSE} operation.
   *
   * @param op the constant operation
   * @return the matching predicate constant
   * @throws IllegalArgumentException for any other operation
   */
  public static UnboundPredicate predicate(Operation op) {
    Preconditions.checkArgument(
        op == Operation.TRUE || op == Operation.FALSE,
        "Invalid operation for a constant predicate: %s",
        op);
    return op == Operation.TRUE ? True.INSTANCE : False.INSTANCE;
  }

  /**
   * Creates a unary predicate that tests a value expression.
   *
   * @param op a unary operation: {@code IS_NULL}, {@code NOT_NULL}, {@code IS_NAN}, or {@code
   *     NOT_NAN}
   * @param child the value expression to test
   * @return the unary predicate
   * @throws IllegalArgumentException if the operation is not a unary operation
   */
  public static UnboundPredicate predicate(Operation op, UnboundValueExpression child) {
    return new UnboundUnaryPredicate(op, child);
  }

  /**
   * Creates a comparison predicate of two value expressions.
   *
   * @param op a comparison operation
   * @param left the left operand
   * @param right the right operand
   * @return the comparison predicate
   * @throws IllegalArgumentException if the operation is not a comparison operation
   */
  public static UnboundPredicate predicate(
      Operation op, UnboundValueExpression left, UnboundValueExpression right) {
    return new UnboundComparison(op, left, right);
  }

  /**
   * Creates a set predicate over a value expression.
   *
   * @param op a set operation: {@code IN} or {@code NOT_IN}
   * @param child the value expression to test
   * @param values the literals of the set
   * @return the set predicate
   * @throws IllegalArgumentException if the operation is not a set operation
   */
  public static UnboundPredicate predicate(
      Operation op, UnboundValueExpression child, List<Literal<?>> values) {
    return new UnboundSetPredicate(op, child, values);
  }

  /**
   * Creates a reference to a field by name.
   *
   * @param name the dot-separated name of the field
   * @return a named reference
   */
  public static NamedReference ref(String name) {
    return new NamedReference(name);
  }

  /**
   * Creates a reference to a field by field ID.
   *
   * @param fieldId the ID of the field
   * @return an ID reference
   */
  public static IdReference ref(int fieldId) {
    return new IdReference(fieldId);
  }

  /**
   * Creates a literal whose type is inferred from the Java class of the value.
   *
   * @param value a non-null value
   * @return a literal for the given value
   * @throws IllegalArgumentException if the value is null, an expression other than a literal, or
   *     its class has no matching primitive type
   */
  public static Literal<?> lit(Object value) {
    return Literal.from(value);
  }

  /**
   * Creates a value expression that applies a function to arguments.
   *
   * @param function the function to apply
   * @param arguments the arguments passed to the function
   * @return an apply expression
   */
  public static UnboundApply apply(FunctionReference function, UnboundExpression... arguments) {
    return new UnboundApply(function, Arrays.asList(arguments));
  }

  /**
   * Creates a value expression that applies a function to arguments.
   *
   * @param function the function to apply
   * @param arguments the arguments passed to the function
   * @return an apply expression
   */
  public static UnboundApply apply(FunctionReference function, List<UnboundExpression> arguments) {
    return new UnboundApply(function, arguments);
  }

  /**
   * Creates the {@code identity} transform of a value expression.
   *
   * @param child the value expression to transform
   * @return an apply of {@code iceberg_functions.identity}
   */
  public static UnboundApply identity(UnboundValueExpression child) {
    return icebergApply("identity", child);
  }

  /**
   * Creates the {@code identity} transform of a field.
   *
   * @param name the name of the field to transform
   * @return an apply of {@code iceberg_functions.identity}
   */
  public static UnboundApply identity(String name) {
    return identity(ref(name));
  }

  /**
   * Creates the {@code year} transform of a value expression.
   *
   * @param child the date or timestamp value expression to transform
   * @return an apply of {@code iceberg_functions.year}
   */
  public static UnboundApply year(UnboundValueExpression child) {
    return icebergApply("year", child);
  }

  /**
   * Creates the {@code year} transform of a field.
   *
   * @param name the name of the field to transform
   * @return an apply of {@code iceberg_functions.year}
   */
  public static UnboundApply year(String name) {
    return year(ref(name));
  }

  /**
   * Creates the {@code month} transform of a value expression.
   *
   * @param child the date or timestamp value expression to transform
   * @return an apply of {@code iceberg_functions.month}
   */
  public static UnboundApply month(UnboundValueExpression child) {
    return icebergApply("month", child);
  }

  /**
   * Creates the {@code month} transform of a field.
   *
   * @param name the name of the field to transform
   * @return an apply of {@code iceberg_functions.month}
   */
  public static UnboundApply month(String name) {
    return month(ref(name));
  }

  /**
   * Creates the {@code day} transform of a value expression.
   *
   * @param child the date or timestamp value expression to transform
   * @return an apply of {@code iceberg_functions.day}
   */
  public static UnboundApply day(UnboundValueExpression child) {
    return icebergApply("day", child);
  }

  /**
   * Creates the {@code day} transform of a field.
   *
   * @param name the name of the field to transform
   * @return an apply of {@code iceberg_functions.day}
   */
  public static UnboundApply day(String name) {
    return day(ref(name));
  }

  /**
   * Creates the {@code hour} transform of a value expression.
   *
   * @param child the timestamp value expression to transform
   * @return an apply of {@code iceberg_functions.hour}
   */
  public static UnboundApply hour(UnboundValueExpression child) {
    return icebergApply("hour", child);
  }

  /**
   * Creates the {@code hour} transform of a field.
   *
   * @param name the name of the field to transform
   * @return an apply of {@code iceberg_functions.hour}
   */
  public static UnboundApply hour(String name) {
    return hour(ref(name));
  }

  /**
   * Creates the {@code bucket} transform of a value expression.
   *
   * @param numBuckets the number of buckets, a positive int
   * @param child the value expression to transform
   * @return an apply of {@code iceberg_functions.bucket}
   */
  public static UnboundApply bucket(int numBuckets, UnboundValueExpression child) {
    return icebergApply("bucket", Literal.of(numBuckets), child);
  }

  /**
   * Creates the {@code bucket} transform of a field.
   *
   * @param numBuckets the number of buckets, a positive int
   * @param name the name of the field to transform
   * @return an apply of {@code iceberg_functions.bucket}
   */
  public static UnboundApply bucket(int numBuckets, String name) {
    return bucket(numBuckets, ref(name));
  }

  /**
   * Creates the {@code truncate} transform of a value expression.
   *
   * @param width the truncation width, a positive int
   * @param child the value expression to transform
   * @return an apply of {@code iceberg_functions.truncate}
   */
  public static UnboundApply truncate(int width, UnboundValueExpression child) {
    return icebergApply("truncate", Literal.of(width), child);
  }

  /**
   * Creates the {@code truncate} transform of a field.
   *
   * @param width the truncation width, a positive int
   * @param name the name of the field to transform
   * @return an apply of {@code iceberg_functions.truncate}
   */
  public static UnboundApply truncate(int width, String name) {
    return truncate(width, ref(name));
  }

  /**
   * Creates a conditional value expression.
   *
   * @param condition the predicate that selects the branch
   * @param whenTrue the value of the expression when the condition is true
   * @param whenFalse the value of the expression when the condition is false
   * @return an apply of {@code iceberg_functions.if_else}
   */
  public static UnboundApply ifElse(
      UnboundPredicate condition,
      UnboundValueExpression whenTrue,
      UnboundValueExpression whenFalse) {
    return icebergApply("if_else", condition, whenTrue, whenFalse);
  }

  /**
   * Creates a partition transform of a value expression from a transform string, like {@code
   * bucket[16]} or {@code truncate[4]}.
   *
   * @param transformName the name of the transform, with an optional width in brackets
   * @param child the value expression to transform
   * @return an apply of the matching {@code iceberg_functions} transform
   * @throws IllegalArgumentException for the {@code void} transform or an unknown transform name
   */
  public static UnboundApply transform(String transformName, UnboundValueExpression child) {
    Preconditions.checkArgument(transformName != null, "Invalid transform: null");
    Matcher widthMatcher = HAS_WIDTH.matcher(transformName);
    if (widthMatcher.matches()) {
      String name = widthMatcher.group(1).toLowerCase(Locale.ROOT);
      int width;
      try {
        width = Integer.parseInt(widthMatcher.group(2));
      } catch (NumberFormatException e) {
        throw new IllegalArgumentException("Invalid transform width: " + transformName, e);
      }

      return switch (name) {
        case "bucket" -> bucket(width, child);
        case "truncate" -> truncate(width, child);
        default -> throw new IllegalArgumentException("Unknown transform: " + transformName);
      };
    }

    return switch (transformName.toLowerCase(Locale.ROOT)) {
      case "identity" -> identity(child);
      case "year" -> year(child);
      case "month" -> month(child);
      case "day" -> day(child);
      case "hour" -> hour(child);
      case "void" ->
          throw new IllegalArgumentException("Void transform is not supported: " + transformName);
      default -> throw new IllegalArgumentException("Unknown transform: " + transformName);
    };
  }

  private static UnboundApply icebergApply(String name, UnboundExpression... arguments) {
    return new UnboundApply(FunctionReference.iceberg(name), Arrays.asList(arguments));
  }

  private static List<Literal<?>> literals(Object... values) {
    List<Literal<?>> literals = Lists.newArrayListWithExpectedSize(values.length);
    for (Object value : values) {
      literals.add(Literal.from(value));
    }

    return literals;
  }
}
