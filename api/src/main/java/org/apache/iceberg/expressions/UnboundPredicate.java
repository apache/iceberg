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
package org.apache.iceberg.expressions;

import java.util.List;
import java.util.Set;
import org.apache.iceberg.Schema;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.relocated.com.google.common.base.Joiner;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.StructType;
import org.apache.iceberg.util.CharSequenceSet;
import org.apache.iceberg.util.NaNUtil;

public class UnboundPredicate<T> extends Predicate<T, UnboundTerm<T>, UnboundValueExpression<T, ?>>
    implements Unbound<T, Expression> {
  private static final Joiner COMMA = Joiner.on(", ");

  private final List<Literal<T>> literals;

  UnboundPredicate(Operation op, UnboundValueExpression<T, ?> expr, T value) {
    this(op, expr, Literals.from(value));
  }

  UnboundPredicate(Operation op, UnboundValueExpression<T, ?> term) {
    super(op, term);
    this.literals = null;
  }

  UnboundPredicate(Operation op, UnboundValueExpression<T, ?> term, Literal<T> lit) {
    super(op, term);
    this.literals = Lists.newArrayList(lit);
  }

  UnboundPredicate(Operation op, UnboundValueExpression<T, ?> term, Iterable<T> values) {
    super(op, term);
    this.literals = Lists.newArrayList(Iterables.transform(values, Literals::from));
  }

  UnboundPredicate(Operation op, UnboundValueExpression<T, ?> child, List<Literal<T>> literals) {
    super(op, child);
    this.literals = literals;
  }

  @Override
  public NamedReference<?> ref() {
    return super.child().ref();
  }

  @Override
  public BooleanExpression negate() {
    return new UnboundPredicate<>(op().negate(), child(), literals);
  }

  public Literal<T> literal() {
    Preconditions.checkArgument(
        op() != Operation.IN && op() != Operation.NOT_IN,
        "%s predicate cannot return a literal",
        op());
    return literals == null ? null : Iterables.getOnlyElement(literals);
  }

  public List<Literal<T>> literals() {
    return literals;
  }

  /**
   * Returns the value expression tested or compared by this predicate.
   *
   * @return a child value expression
   */
  @Override
  public UnboundValueExpression<T, ?> child() {
    return super.child();
  }

  /**
   * Bind this UnboundPredicate, defaulting to case sensitive mode.
   *
   * <p>Access modifier is package-private, to only allow use from existing tests.
   *
   * @param struct The {@link StructType struct type} to resolve references by name.
   * @return an {@link Expression}
   * @throws ValidationException if literals do not match bound references, or if comparison on
   *     expression is invalid
   */
  BooleanExpression bind(StructType struct) {
    return bind(struct.asSchema(), true, IcebergFunctions.INSTANCE);
  }

  /** Needed to avoid breaking binary compatibility. */
  @Override
  public Expression bind(StructType struct, boolean caseSensitive) {
    return bind(struct.asSchema(), caseSensitive, IcebergFunctions.INSTANCE);
  }

  /**
   * Bind this UnboundPredicate, using a function binder to resolve function applications.
   *
   * @param schema The {@link Schema schema} to resolve references by name.
   * @param caseSensitive A boolean flag to control whether the bind should enforce case
   *     sensitivity.
   * @param functionBinder a {@link FunctionBinder} used to resolve functions
   * @return an {@link Expression}
   * @throws ValidationException if literals do not match bound references, or if comparison on
   *     expression is invalid
   */
  @Override
  public BooleanExpression bind(
      Schema schema, boolean caseSensitive, FunctionBinder functionBinder) {
    return bind(schema, caseSensitive, functionBinder, false);
  }

  BooleanExpression bindSpecSafe(
      Schema schema, boolean caseSensitive, FunctionBinder functionBinder) {
    return bind(schema, caseSensitive, functionBinder, true);
  }

  private BooleanExpression bind(
      Schema schema, boolean caseSensitive, FunctionBinder functionBinder, boolean specSafe) {
    Preconditions.checkNotNull(functionBinder, "Function binder cannot be null");
    BoundValueExpression<T> bound = child().bind(schema, caseSensitive, functionBinder);

    if (literals == null) {
      return bindUnaryOperation(schema, bound);
    }

    if (specSafe) {
      for (Literal<T> lit : literals) {
        ValidationException.check(
            !NaNUtil.isNaN(lit.value()),
            "Invalid expression literal: NaN, use isNaN or notNaN instead");
      }
    }

    if (op() == Operation.IN || op() == Operation.NOT_IN) {
      return specSafe ? bindSpecSafeInOperation(bound) : bindInOperation(bound);
    }

    return specSafe ? bindSpecSafeLiteralOperation(bound) : bindLiteralOperation(bound);
  }

  private BooleanExpression bindUnaryOperation(Schema schema, BoundValueExpression<T> boundExpr) {
    switch (op()) {
      case IS_NULL:
        if (!boundExpr.producesNull()
            && allAncestorFieldsAreRequired(schema, boundExpr.ref().fieldId())) {
          return Expressions.alwaysFalse();
        } else if (boundExpr.type().equals(Types.UnknownType.get())) {
          return Expressions.alwaysTrue();
        }
        return new BoundUnaryPredicate<>(Operation.IS_NULL, boundExpr);
      case NOT_NULL:
        if (!boundExpr.producesNull()
            && allAncestorFieldsAreRequired(schema, boundExpr.ref().fieldId())) {
          return Expressions.alwaysTrue();
        } else if (boundExpr.type().equals(Types.UnknownType.get())) {
          return Expressions.alwaysFalse();
        }
        return new BoundUnaryPredicate<>(Operation.NOT_NULL, boundExpr);
      case IS_NAN:
        if (floatingType(boundExpr.type().typeId())) {
          return new BoundUnaryPredicate<>(Operation.IS_NAN, boundExpr);
        } else {
          throw new ValidationException("IsNaN cannot be used with a non-floating-point column");
        }
      case NOT_NAN:
        if (floatingType(boundExpr.type().typeId())) {
          return new BoundUnaryPredicate<>(Operation.NOT_NAN, boundExpr);
        } else {
          throw new ValidationException("NotNaN cannot be used with a non-floating-point column");
        }
      default:
        throw new ValidationException("Operation must be IS_NULL, NOT_NULL, IS_NAN, or NOT_NAN");
    }
  }

  private boolean allAncestorFieldsAreRequired(Schema schema, int fieldId) {
    return TypeUtil.ancestorFields(schema, fieldId).stream()
        .allMatch(Types.NestedField::isRequired);
  }

  private boolean floatingType(Type.TypeID typeID) {
    return Type.TypeID.DOUBLE.equals(typeID) || Type.TypeID.FLOAT.equals(typeID);
  }

  private void checkStartsWithString(BoundValueExpression<T> boundExpr) {
    if (op() == Operation.STARTS_WITH || op() == Operation.NOT_STARTS_WITH) {
      ValidationException.check(
          boundExpr.type().equals(Types.StringType.get()),
          "Expression for STARTS_WITH or NOT_STARTS_WITH must produce a string: %s: %s",
          boundExpr,
          boundExpr.type());
    }
  }

  private BooleanExpression bindLiteralOperation(BoundValueExpression<T> boundExpr) {
    checkStartsWithString(boundExpr);

    Literal<T> lit = literal().to(boundExpr.type());

    if (lit == null) {
      throw new ValidationException(
          "Invalid value for conversion to type %s: %s (%s)",
          boundExpr.type(), literal().value(), literal().value().getClass().getName());

    } else if (lit == Literals.aboveMax()) {
      switch (op()) {
        case LT:
        case LT_EQ:
        case NOT_EQ:
          return Expressions.alwaysTrue();
        case GT:
        case GT_EQ:
        case EQ:
          return Expressions.alwaysFalse();
      }
    } else if (lit == Literals.belowMin()) {
      switch (op()) {
        case GT:
        case GT_EQ:
        case NOT_EQ:
          return Expressions.alwaysTrue();
        case LT:
        case LT_EQ:
        case EQ:
          return Expressions.alwaysFalse();
      }
    }

    // TODO: translate truncate(col) == value to startsWith(value)
    return new BoundLiteralPredicate<>(op(), boundExpr, lit);
  }

  private BooleanExpression bindSpecSafeLiteralOperation(BoundValueExpression<T> boundExpr) {
    checkStartsWithString(boundExpr);

    if (comparesFloatWithDouble(boundExpr)) {
      return new BoundComparison(op(), boundExpr, literal());
    }

    Literal<T> lit = SpecConversions.convertExactly(literal(), boundExpr.type());
    if (lit == Literals.aboveMax() || lit == Literals.belowMin()) {
      return bindOutOfRange(boundExpr, lit == Literals.aboveMax());
    }

    return new BoundLiteralPredicate<>(op(), boundExpr, lit);
  }

  // a float expression is promoted to double rather than narrowing the double literal
  private boolean comparesFloatWithDouble(BoundValueExpression<T> boundExpr) {
    return boundExpr.type().typeId() == Type.TypeID.FLOAT
        && literal().type().typeId() == Type.TypeID.DOUBLE;
  }

  private BooleanExpression bindOutOfRange(BoundValueExpression<T> boundExpr, boolean above) {
    return switch (op()) {
      case NOT_EQ -> Expressions.alwaysTrue();
      case LT, LT_EQ ->
          above
              ? new BoundUnaryPredicate<>(Operation.NOT_NULL, boundExpr)
              : Expressions.alwaysFalse();
      case GT, GT_EQ ->
          !above
              ? new BoundUnaryPredicate<>(Operation.NOT_NULL, boundExpr)
              : Expressions.alwaysFalse();
      case EQ -> Expressions.alwaysFalse();
      default -> throw new ValidationException("Invalid comparison operation: %s", op());
    };
  }

  private BooleanExpression bindInOperation(BoundValueExpression<T> boundExpr) {
    List<Literal<T>> convertedLiterals =
        Lists.newArrayList(
            Iterables.filter(
                Lists.transform(
                    literals,
                    lit -> {
                      Literal<T> converted = lit.to(boundExpr.type());
                      ValidationException.check(
                          converted != null,
                          "Invalid value for conversion to type %s: %s (%s)",
                          boundExpr.type(),
                          lit,
                          lit.getClass().getName());
                      return converted;
                    }),
                lit -> lit != Literals.aboveMax() && lit != Literals.belowMin()));

    return bindSet(boundExpr, convertedLiterals);
  }

  private BooleanExpression bindSpecSafeInOperation(BoundValueExpression<T> boundExpr) {
    Type type = boundExpr.type();
    List<Literal<T>> convertedLiterals = Lists.newArrayList();
    for (Literal<T> lit : literals) {
      if (type.typeId() == Type.TypeID.FLOAT
          && lit.value() instanceof Double value
          && (double) value.floatValue() != value) {
        // no float value is equal to this member
        continue;
      }

      Literal<T> converted = SpecConversions.convertExactly(lit, type);
      if (converted != Literals.aboveMax() && converted != Literals.belowMin()) {
        convertedLiterals.add(withPositiveZero(converted));
      }
    }

    return bindSet(boundExpr, convertedLiterals);
  }

  // set members are matched by equality, so -0.0 is stored as 0.0
  @SuppressWarnings("unchecked")
  private static <T> Literal<T> withPositiveZero(Literal<T> lit) {
    Object value = lit.value();
    Object normalized = SpecComparisons.positiveZero(value);
    return normalized == value ? lit : (Literal<T>) Literals.from(normalized);
  }

  private BooleanExpression bindSet(
      BoundValueExpression<T> boundExpr, List<Literal<T>> convertedLiterals) {
    if (convertedLiterals.isEmpty()) {
      return switch (op()) {
        case IN -> Expressions.alwaysFalse();
        case NOT_IN -> Expressions.alwaysTrue();
        default -> throw new ValidationException("Operation must be IN or NOT_IN");
      };
    }

    Set<T> literalSet = setOf(convertedLiterals);
    if (literalSet.size() == 1) {
      return switch (op()) {
        case IN ->
            new BoundLiteralPredicate<>(
                Operation.EQ, boundExpr, Iterables.get(convertedLiterals, 0));
        case NOT_IN ->
            new BoundLiteralPredicate<>(
                Operation.NOT_EQ, boundExpr, Iterables.get(convertedLiterals, 0));
        default -> throw new ValidationException("Operation must be IN or NOT_IN");
      };
    }

    return new BoundSetPredicate<>(op(), boundExpr, literalSet);
  }

  @Override
  public String toString() {
    switch (op()) {
      case IS_NULL:
        return "is_null(" + child() + ")";
      case NOT_NULL:
        return "not_null(" + child() + ")";
      case IS_NAN:
        return "is_nan(" + child() + ")";
      case NOT_NAN:
        return "not_nan(" + child() + ")";
      case LT:
        return child() + " < " + literal();
      case LT_EQ:
        return child() + " <= " + literal();
      case GT:
        return child() + " > " + literal();
      case GT_EQ:
        return child() + " >= " + literal();
      case EQ:
        return child() + " == " + literal();
      case NOT_EQ:
        return child() + " != " + literal();
      case STARTS_WITH:
        return child() + " startsWith \"" + literal() + "\"";
      case NOT_STARTS_WITH:
        return child() + " notStartsWith \"" + literal() + "\"";
      case IN:
        return child() + " in (" + COMMA.join(literals()) + ")";
      case NOT_IN:
        return child() + " not in (" + COMMA.join(literals()) + ")";
      default:
        return "Invalid predicate: operation = " + op();
    }
  }

  @SuppressWarnings("unchecked")
  static <T> Set<T> setOf(Iterable<Literal<T>> literals) {
    Literal<T> lit = Iterables.get(literals, 0);
    if (lit instanceof Literals.StringLiteral) {
      Iterable<T> values = Iterables.transform(literals, Literal::value);
      Iterable<CharSequence> charSeqs = Iterables.transform(values, val -> (CharSequence) val);
      return (Set<T>) CharSequenceSet.of(charSeqs);
    } else {
      return Sets.newHashSet(Iterables.transform(literals, Literal::value));
    }
  }
}
