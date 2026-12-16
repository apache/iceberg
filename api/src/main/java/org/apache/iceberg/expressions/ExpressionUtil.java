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

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.StreamSupport;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.iceberg.variants.PhysicalType;
import org.apache.iceberg.variants.Variant;
import org.apache.iceberg.variants.VariantArray;
import org.apache.iceberg.variants.VariantObject;
import org.apache.iceberg.variants.VariantPrimitive;
import org.apache.iceberg.variants.VariantValue;

/** Expression utility methods. */
public class ExpressionUtil {
  private static final Function<Object, Integer> HASH_FUNC =
      Transforms.bucket(Integer.MAX_VALUE).bind(Types.StringType.get());
  private static final OffsetDateTime EPOCH = Instant.ofEpochSecond(0).atOffset(ZoneOffset.UTC);
  private static final long FIVE_MINUTES_IN_MICROS = TimeUnit.MINUTES.toMicros(5);
  private static final long THREE_DAYS_IN_HOURS = TimeUnit.DAYS.toHours(3);
  private static final long NINETY_DAYS_IN_HOURS = TimeUnit.DAYS.toHours(90);
  private static final Pattern DATE = Pattern.compile("\\d{4}-\\d{2}-\\d{2}");
  private static final Pattern TIME = Pattern.compile("\\d{2}:\\d{2}(:\\d{2}(.\\d{1,9})?)?");
  private static final Pattern TIMESTAMP =
      Pattern.compile("\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}(:\\d{2}(.\\d{1,9})?)?");
  private static final Pattern TIMESTAMPTZ =
      Pattern.compile(
          "\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}(:\\d{2}(.\\d{1,9})?)?([-+]\\d{2}:\\d{2}|Z)");
  private static final Pattern TIMESTAMPNS =
      Pattern.compile("\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}(:\\d{2}(.\\d{7,9})?)?");
  private static final Pattern TIMESTAMPTZNS =
      Pattern.compile(
          "\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}(:\\d{2}(.\\d{7,9})?)?([-+]\\d{2}:\\d{2}|Z)");

  static final int LONG_IN_PREDICATE_ABBREVIATION_THRESHOLD = 10;

  private ExpressionUtil() {}

  /**
   * Produces an unbound {@link Expression} with the same structure, but with data values replaced
   * by descriptions.
   *
   * <p>Numbers are replaced with magnitude and type, string-like values are replaced by hashes, and
   * date/time values are replaced by the type.
   *
   * @param expr an Expression to sanitize
   * @return a sanitized Expression
   */
  public static Expression sanitize(Expression expr) {
    return ExpressionVisitors.visit(expr, new ExpressionSanitizer());
  }

  /**
   * Produces an unbound {@link Expression} with the same structure, but with data values replaced
   * by descriptions.
   *
   * <p>Numbers are replaced with magnitude and type, string-like values are replaced by hashes, and
   * date/time values are replaced by the type.
   *
   * @param struct a StructType to bind the expression
   * @param expr an Expression to sanitize
   * @param caseSensitive whether to bind case sensitively
   * @return a sanitized Expression
   */
  public static Expression sanitize(
      Types.StructType struct, Expression expr, boolean caseSensitive) {
    try {
      Expression bound = Binder.bind(struct, expr, caseSensitive);
      return ExpressionVisitors.visit(bound, new ExpressionSanitizer());
    } catch (RuntimeException e) {
      // if the expression cannot be bound, sanitize the unbound version
      return ExpressionVisitors.visit(expr, new ExpressionSanitizer());
    }
  }

  /**
   * Produces a sanitized expression string with the same structure, but with data values replaced
   * by descriptions.
   *
   * <p>Numbers are replaced with magnitude and type, string-like values are replaced by hashes, and
   * date/time values are replaced by the type.
   *
   * @param expr an Expression to sanitize
   * @return a sanitized expression string
   */
  public static String toSanitizedString(Expression expr) {
    return ExpressionVisitors.visit(expr, new StringSanitizer());
  }

  /**
   * Produces a sanitized expression string with the same structure, but with data values replaced
   * by descriptions.
   *
   * <p>Numbers are replaced with magnitude and type, string-like values are replaced by hashes, and
   * date/time values are replaced by the type.
   *
   * @param struct a StructType to bind the expression
   * @param expr an Expression to sanitize
   * @param caseSensitive whether to bind case sensitively
   * @return a sanitized expression string
   */
  public static String toSanitizedString(
      Types.StructType struct, Expression expr, boolean caseSensitive) {
    try {
      Expression bound = Binder.bind(struct, expr, caseSensitive);
      return ExpressionVisitors.visit(bound, new StringSanitizer());
    } catch (RuntimeException e) {
      // if the expression cannot be bound, sanitize the unbound version
      return ExpressionVisitors.visit(expr, new StringSanitizer());
    }
  }

  /**
   * Returns an expression that retains only predicates which reference one of the given field IDs.
   *
   * @param expression a filter expression
   * @param schema schema for binding references
   * @param caseSensitive whether binding is case sensitive
   * @param ids field IDs to retain predicates for
   * @return expression containing only predicates that reference the given IDs
   */
  public static Expression extractByIdInclusive(
      Expression expression, Schema schema, boolean caseSensitive, int... ids) {
    if (ids == null || ids.length == 0) {
      return Expressions.alwaysTrue();
    }

    ImmutableSet.Builder<Integer> retainIds = ImmutableSet.builder();
    for (int id : ids) {
      retainIds.add(id);
    }

    return ExpressionVisitors.visit(
        Expressions.rewriteNot(expression),
        new RetainPredicatesByFieldIdVisitor(schema, caseSensitive, retainIds.build()));
  }

  /**
   * Returns whether two unbound expressions will produce the same result for the same inputs.
   *
   * <p>If this returns true, the expressions are guaranteed to return the same evaluation for the
   * same input. However, if this returns false the expressions may return the same evaluation for
   * the same input. That is, expressions may be equivalent even if this returns false.
   *
   * @param left an unbound expression
   * @param right an unbound expression
   * @param struct a struct type for binding
   * @param caseSensitive whether to bind expressions using case-sensitive matching
   * @return true if the expressions are equivalent
   */
  public static boolean equivalent(
      Expression left, Expression right, Types.StructType struct, boolean caseSensitive) {
    return equivalent(left, right, struct.asSchema(), caseSensitive, IcebergFunctions.INSTANCE);
  }

  /**
   * Returns whether two unbound expressions will produce the same result for the same inputs.
   *
   * <p>If this returns true, the expressions are guaranteed to return the same evaluation for the
   * same input. However, if this returns false the expressions may return the same evaluation for
   * the same input. That is, expressions may be equivalent even if this returns false.
   *
   * @param left an unbound expression
   * @param right an unbound expression
   * @param schema a schema for binding
   * @param caseSensitive whether to bind expressions using case-sensitive matching
   * @param functionBinder a {@link FunctionBinder} for resolving functions
   * @return true if the expressions are equivalent
   */
  public static boolean equivalent(
      Expression left,
      Expression right,
      Schema schema,
      boolean caseSensitive,
      FunctionBinder functionBinder) {
    return Binder.bind(schema, Expressions.rewriteNot(left), caseSensitive, functionBinder)
        .isEquivalentTo(
            Binder.bind(schema, Expressions.rewriteNot(right), caseSensitive, functionBinder));
  }

  /**
   * Returns whether an expression selects whole partitions for all partition specs in a table.
   *
   * <p>For example, ts &lt; '2021-03-09T10:00:00.000' selects whole partitions in an hourly spec,
   * [hours(ts)], but does not select whole partitions in a daily spec, [days(ts)].
   *
   * @param expr an unbound expression
   * @param table a table
   * @param caseSensitive whether expression binding should be case sensitive
   * @return true if the expression will select whole partitions in all table specs
   */
  public static boolean selectsPartitions(Expression expr, Table table, boolean caseSensitive) {
    return table.specs().values().stream()
        .allMatch(spec -> selectsPartitions(expr, spec, caseSensitive));
  }

  /**
   * Returns whether an expression selects whole partitions for a partition spec.
   *
   * <p>For example, ts &lt; '2021-03-09T10:00:00.000' selects whole partitions in an hourly spec,
   * [hours(ts)], but does not select whole partitions in a daily spec, [days(ts)].
   *
   * @param expr an unbound expression
   * @param spec a partition spec
   * @return true if the expression will select whole partitions in the given spec
   */
  public static boolean selectsPartitions(
      Expression expr, PartitionSpec spec, boolean caseSensitive) {
    if (spec.isUnpartitioned()) {
      return false;
    }

    return equivalent(
        Projections.inclusive(spec, caseSensitive).project(expr),
        Projections.strict(spec, caseSensitive).project(expr),
        spec.partitionType(),
        caseSensitive);
  }

  static boolean hasReferences(Expression expr) {
    return nodes(expr).stream().anyMatch(Reference.class::isInstance);
  }

  static boolean hasNamedReferences(Expression expr) {
    return nodes(expr).stream().anyMatch(NamedReference.class::isInstance);
  }

  static Set<Integer> referencedFieldIds(Expression expr) {
    Set<Integer> fieldIds = Sets.newHashSet();
    for (Expression node : nodes(expr)) {
      if (node instanceof NamedReference<?> ref) {
        throw new IllegalArgumentException("Named reference has no field ID: " + ref);
      } else if (node instanceof IdReference<?> ref) {
        fieldIds.add(ref.fieldId());
      } else if (node instanceof BoundReference<?> ref) {
        fieldIds.add(ref.fieldId());
      }
    }

    return fieldIds;
  }

  static boolean isDeterministic(Expression expr) {
    List<Expression> nodes = nodes(expr);
    Preconditions.checkArgument(
        nodes.stream().noneMatch(Unbound.class::isInstance),
        "Cannot check determinism of unbound expression: %s",
        expr);
    return nodes.stream()
        .noneMatch(
            node ->
                node instanceof BoundApplyFunction<?> apply
                    && !apply.boundFunction().isDeterministic());
  }

  private static List<Expression> nodes(Expression expr) {
    List<Expression> nodes = Lists.newArrayList();
    collectNodes(expr, nodes::add);
    return nodes;
  }

  private static void collectNodes(Expression expr, Consumer<Expression> nodes) {
    if (expr instanceof ValueExpression value) {
      nodes.accept(value);
      if (value instanceof Apply apply) {
        for (Expression argument : apply.arguments()) {
          collectNodes(argument, nodes);
        }
      } else if (value instanceof UnboundExtract<?> extract) {
        collectNodes(extract.source(), nodes);
      } else if (value instanceof BoundExtract<?> extract) {
        collectNodes(extract.ref(), nodes);
      }
    } else {
      ExpressionVisitors.visit(expr, new NodeCollector(nodes));
    }
  }

  private static class NodeCollector extends ExpressionVisitors.ExpressionVisitor<Void> {
    private final Consumer<Expression> nodes;

    private NodeCollector(Consumer<Expression> nodes) {
      this.nodes = nodes;
    }

    @Override
    public <T> Void predicate(BoundPredicate<T> pred) {
      nodes.accept(pred);
      collectNodes(pred.child(), nodes);
      return null;
    }

    @Override
    public <T> Void predicate(UnboundPredicate<T> pred) {
      nodes.accept(pred);
      collectNodes(pred.child(), nodes);
      return null;
    }

    @Override
    Void comparison(UnboundComparison cmp) {
      nodes.accept(cmp);
      collectNodes(cmp.left(), nodes);
      collectNodes(cmp.right(), nodes);
      return null;
    }

    @Override
    Void comparison(BoundComparison cmp) {
      nodes.accept(cmp);
      collectNodes(cmp.left(), nodes);
      collectNodes(cmp.right(), nodes);
      return null;
    }
  }

  /**
   * Returns a description of a term that does not include data values.
   *
   * @param term a term
   * @return a description of the term
   * @throws UnsupportedOperationException if the term type is not supported
   */
  public static String describe(Term term) {
    if (term instanceof UnboundTransform) {
      return ((UnboundTransform<?, ?>) term).transform()
          + "("
          + describe(((UnboundTransform<?, ?>) term).source())
          + ")";
    } else if (term instanceof BoundTransform) {
      return ((BoundTransform<?, ?>) term).transform()
          + "("
          + describe(((BoundTransform<?, ?>) term).ref())
          + ")";
    } else if (term instanceof NamedReference) {
      return ((NamedReference<?>) term).name();
    } else if (term instanceof IdReference) {
      return String.format(Locale.ROOT, "ref(id=%s)", ((IdReference<?>) term).fieldId());
    } else if (term instanceof BoundReference) {
      return ((BoundReference<?>) term).name();
    } else {
      throw new UnsupportedOperationException("Unsupported term: " + term);
    }
  }

  public static <T> UnboundTerm<T> unbind(BoundTerm<T> term) {
    if (term instanceof BoundTransform) {
      BoundTransform<?, T> bound = (BoundTransform<?, T>) term;
      return Expressions.transform(bound.ref().name(), bound.transform());
    } else if (term instanceof BoundReference) {
      return Expressions.ref(((BoundReference<T>) term).name());
    }

    throw new UnsupportedOperationException("Cannot unbind unsupported term: " + term);
  }

  @SuppressWarnings("unchecked")
  public static <T> UnboundTerm<T> unbind(Term term) {
    if (term instanceof UnboundTerm) {
      return (UnboundTerm<T>) term;
    } else if (term instanceof BoundTerm) {
      return unbind((BoundTerm<T>) term);
    }

    throw new UnsupportedOperationException("Cannot unbind unsupported term: " + term);
  }

  private static class RetainPredicatesByFieldIdVisitor
      extends ExpressionVisitors.ExpressionVisitor<Expression> {
    private final Schema schema;
    private final boolean caseSensitive;
    private final Set<Integer> retainFieldIds;

    RetainPredicatesByFieldIdVisitor(
        Schema schema, boolean caseSensitive, Set<Integer> retainFieldIds) {
      this.schema = schema;
      this.caseSensitive = caseSensitive;
      this.retainFieldIds = retainFieldIds;
    }

    @Override
    public Expression alwaysTrue() {
      return Expressions.alwaysTrue();
    }

    @Override
    public Expression alwaysFalse() {
      return Expressions.alwaysFalse();
    }

    @Override
    public Expression not(Expression result) {
      return Expressions.not(result);
    }

    @Override
    public Expression and(Expression leftResult, Expression rightResult) {
      return Expressions.and(leftResult, rightResult);
    }

    @Override
    public Expression or(Expression leftResult, Expression rightResult) {
      return Expressions.or(leftResult, rightResult);
    }

    @Override
    public <T> Expression predicate(BoundPredicate<T> pred) {
      return retainFieldIds.contains(pred.ref().fieldId()) ? pred : Expressions.alwaysTrue();
    }

    @Override
    public <T> Expression predicate(UnboundPredicate<T> pred) {
      Expression bound = Binder.bind(schema.asStruct(), pred, caseSensitive);
      if (bound instanceof BoundPredicate) {
        return retainFieldIds.contains(((BoundPredicate<?>) bound).ref().fieldId())
            ? pred
            : Expressions.alwaysTrue();
      }
      return Expressions.alwaysTrue();
    }
  }

  private static class ExpressionSanitizer
      extends ExpressionVisitors.ExpressionVisitor<Expression> {
    private final long now;
    private final int today;

    private ExpressionSanitizer() {
      long nowMillis = System.currentTimeMillis();
      OffsetDateTime nowDateTime = Instant.ofEpochMilli(nowMillis).atOffset(ZoneOffset.UTC);
      this.now = nowMillis * 1000;
      this.today = (int) ChronoUnit.DAYS.between(EPOCH, nowDateTime);
    }

    @Override
    public Expression alwaysTrue() {
      return Expressions.alwaysTrue();
    }

    @Override
    public Expression alwaysFalse() {
      return Expressions.alwaysFalse();
    }

    @Override
    public Expression not(Expression result) {
      return Expressions.not(result);
    }

    @Override
    public Expression and(Expression leftResult, Expression rightResult) {
      return Expressions.and(leftResult, rightResult);
    }

    @Override
    public Expression or(Expression leftResult, Expression rightResult) {
      return Expressions.or(leftResult, rightResult);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> Expression predicate(BoundPredicate<T> pred) {
      if (pred.isUnaryPredicate()) {
        return new UnboundPredicate<>(pred.op(), sanitizeChild(pred.child()));
      } else if (pred.isLiteralPredicate()) {
        BoundLiteralPredicate<T> bound = (BoundLiteralPredicate<T>) pred;
        return new UnboundPredicate<>(
            pred.op(), sanitizeChild(bound.child()), (T) sanitize(bound.literal(), now, today));
      } else if (pred.isSetPredicate()) {
        BoundSetPredicate<T> bound = (BoundSetPredicate<T>) pred;
        Iterable<T> iter =
            () ->
                bound.literalSet().stream()
                    .map(lit -> (T) sanitize(bound.child().type(), lit, now, today))
                    .iterator();
        return new UnboundPredicate<T>(pred.op(), sanitizeChild(bound.child()), iter);
      }

      throw new UnsupportedOperationException("Cannot sanitize bound predicate type: " + pred.op());
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> Expression predicate(UnboundPredicate<T> pred) {
      switch (pred.op()) {
        case IS_NULL:
        case NOT_NULL:
        case IS_NAN:
        case NOT_NAN:
          // unary predicates over references don't need to be sanitized
          if (pred.child() instanceof Term) {
            return pred;
          }

          return new UnboundPredicate<>(pred.op(), sanitizeChild(pred.child()));
        case LT:
        case LT_EQ:
        case GT:
        case GT_EQ:
        case EQ:
        case NOT_EQ:
        case STARTS_WITH:
        case NOT_STARTS_WITH:
          return new UnboundPredicate<>(
              pred.op(), sanitizeChild(pred.child()), (T) sanitize(pred.literal(), now, today));
        case IN:
        case NOT_IN:
          Iterable<T> iter =
              () -> pred.literals().stream().map(lit -> (T) sanitize(lit, now, today)).iterator();
          return new UnboundPredicate<T>(pred.op(), sanitizeChild(pred.child()), iter);
        default:
          throw new UnsupportedOperationException(
              "Cannot sanitize unsupported predicate type: " + pred.op());
      }
    }

    @Override
    Expression comparison(UnboundComparison cmp) {
      return new UnboundComparison(cmp.op(), sanitizeValue(cmp.left()), sanitizeValue(cmp.right()));
    }

    @Override
    Expression comparison(BoundComparison cmp) {
      return new UnboundComparison(cmp.op(), sanitizeValue(cmp.left()), sanitizeValue(cmp.right()));
    }

    @SuppressWarnings("unchecked")
    private <T> UnboundValueExpression<T, ?> sanitizeChild(ValueExpression expr) {
      return (UnboundValueExpression<T, ?>) sanitizeValue(expr);
    }

    private ValueExpression sanitizeValue(ValueExpression expr) {
      if (expr instanceof Literal<?> lit) {
        return Expressions.lit(sanitize(lit, now, today));
      } else if (expr instanceof BoundTerm<?> term) {
        return unbind(term);
      } else if (expr instanceof Term) {
        return expr;
      } else if (expr instanceof Apply apply) {
        return Expressions.apply(apply.function(), sanitizeArguments(apply.arguments()));
      }

      throw new UnsupportedOperationException("Cannot sanitize value expression: " + expr);
    }

    private Expression[] sanitizeArguments(List<Expression> arguments) {
      return arguments.stream().map(this::sanitizeArgument).toArray(Expression[]::new);
    }

    private Expression sanitizeArgument(Expression argument) {
      if (argument instanceof ValueExpression value) {
        return sanitizeValue(value);
      }

      return ExpressionVisitors.visit(argument, this);
    }
  }

  private static class StringSanitizer extends ExpressionVisitors.ExpressionVisitor<String> {
    private final long nowMicros;
    private final int today;

    private StringSanitizer() {
      long nowMillis = System.currentTimeMillis();
      OffsetDateTime nowDateTime = Instant.ofEpochMilli(nowMillis).atOffset(ZoneOffset.UTC);
      this.nowMicros = nowMillis * 1000;
      this.today = (int) ChronoUnit.DAYS.between(EPOCH, nowDateTime);
    }

    @Override
    public String alwaysTrue() {
      return "true";
    }

    @Override
    public String alwaysFalse() {
      return "false";
    }

    @Override
    public String not(String result) {
      return "NOT (" + result + ")";
    }

    @Override
    public String and(String leftResult, String rightResult) {
      return "(" + leftResult + " AND " + rightResult + ")";
    }

    @Override
    public String or(String leftResult, String rightResult) {
      return "(" + leftResult + " OR " + rightResult + ")";
    }

    private String value(BoundLiteralPredicate<?> pred) {
      return sanitize(pred.literal(), nowMicros, today);
    }

    @Override
    public <T> String predicate(BoundPredicate<T> pred) {
      String term = describeValue(pred.child());
      switch (pred.op()) {
        case IS_NULL:
          return term + " IS NULL";
        case NOT_NULL:
          return term + " IS NOT NULL";
        case IS_NAN:
          return "is_nan(" + term + ")";
        case NOT_NAN:
          return "not_nan(" + term + ")";
        case LT:
          return term + " < " + value((BoundLiteralPredicate<?>) pred);
        case LT_EQ:
          return term + " <= " + value((BoundLiteralPredicate<?>) pred);
        case GT:
          return term + " > " + value((BoundLiteralPredicate<?>) pred);
        case GT_EQ:
          return term + " >= " + value((BoundLiteralPredicate<?>) pred);
        case EQ:
          return term + " = " + value((BoundLiteralPredicate<?>) pred);
        case NOT_EQ:
          return term + " != " + value((BoundLiteralPredicate<?>) pred);
        case IN:
          return term
              + " IN "
              + abbreviateValues(
                      pred.asSetPredicate().literalSet().stream()
                          .map(lit -> sanitize(pred.child().type(), lit, nowMicros, today))
                          .collect(Collectors.toList()))
                  .stream()
                  .collect(Collectors.joining(", ", "(", ")"));
        case NOT_IN:
          return term
              + " NOT IN "
              + abbreviateValues(
                      pred.asSetPredicate().literalSet().stream()
                          .map(lit -> sanitize(pred.child().type(), lit, nowMicros, today))
                          .collect(Collectors.toList()))
                  .stream()
                  .collect(Collectors.joining(", ", "(", ")"));
        case STARTS_WITH:
          return term + " STARTS WITH " + value((BoundLiteralPredicate<?>) pred);
        case NOT_STARTS_WITH:
          return term + " NOT STARTS WITH " + value((BoundLiteralPredicate<?>) pred);
        default:
          throw new UnsupportedOperationException(
              "Cannot sanitize unsupported predicate type: " + pred.op());
      }
    }

    @Override
    public <T> String predicate(UnboundPredicate<T> pred) {
      String term = describeValue(pred.child());
      switch (pred.op()) {
        case IS_NULL:
          return term + " IS NULL";
        case NOT_NULL:
          return term + " IS NOT NULL";
        case IS_NAN:
          return "is_nan(" + term + ")";
        case NOT_NAN:
          return "not_nan(" + term + ")";
        case LT:
          return term + " < " + sanitize(pred.literal(), nowMicros, today);
        case LT_EQ:
          return term + " <= " + sanitize(pred.literal(), nowMicros, today);
        case GT:
          return term + " > " + sanitize(pred.literal(), nowMicros, today);
        case GT_EQ:
          return term + " >= " + sanitize(pred.literal(), nowMicros, today);
        case EQ:
          return term + " = " + sanitize(pred.literal(), nowMicros, today);
        case NOT_EQ:
          return term + " != " + sanitize(pred.literal(), nowMicros, today);
        case IN:
          return term
              + " IN "
              + abbreviateValues(
                      pred.literals().stream()
                          .map(lit -> sanitize(lit, nowMicros, today))
                          .collect(Collectors.toList()))
                  .stream()
                  .collect(Collectors.joining(", ", "(", ")"));
        case NOT_IN:
          return term
              + " NOT IN "
              + abbreviateValues(
                      pred.literals().stream()
                          .map(lit -> sanitize(lit, nowMicros, today))
                          .collect(Collectors.toList()))
                  .stream()
                  .collect(Collectors.joining(", ", "(", ")"));
        case STARTS_WITH:
          return term + " STARTS WITH " + sanitize(pred.literal(), nowMicros, today);
        case NOT_STARTS_WITH:
          return term + " NOT STARTS WITH " + sanitize(pred.literal(), nowMicros, today);
        default:
          throw new UnsupportedOperationException(
              "Cannot sanitize unsupported predicate type: " + pred.op());
      }
    }

    @Override
    String comparison(UnboundComparison cmp) {
      return describeComparison(cmp.op(), cmp.left(), cmp.right());
    }

    @Override
    String comparison(BoundComparison cmp) {
      return describeComparison(cmp.op(), cmp.left(), cmp.right());
    }

    private String describeComparison(
        Expression.Operation op, ValueExpression left, ValueExpression right) {
      return describeValue(left) + " " + sqlOperator(op) + " " + describeValue(right);
    }

    private static String sqlOperator(Expression.Operation op) {
      return switch (op) {
        case LT -> "<";
        case LT_EQ -> "<=";
        case GT -> ">";
        case GT_EQ -> ">=";
        case EQ -> "=";
        case NOT_EQ -> "!=";
        case STARTS_WITH -> "STARTS WITH";
        case NOT_STARTS_WITH -> "NOT STARTS WITH";
        default -> throw new UnsupportedOperationException("Not a comparison operation: " + op);
      };
    }

    private String describeValue(ValueExpression expr) {
      if (expr instanceof Literal<?> lit) {
        return sanitize(lit, nowMicros, today);
      } else if (expr instanceof Term term) {
        return describe(term);
      } else if (expr instanceof Apply apply) {
        return describeCall(apply);
      }

      throw new UnsupportedOperationException("Cannot describe value expression: " + expr);
    }

    private String describeCall(Apply apply) {
      return apply.function()
          + apply.arguments().stream()
              .map(this::describeArgument)
              .collect(Collectors.joining(", ", "(", ")"));
    }

    private String describeArgument(Expression argument) {
      if (argument instanceof ValueExpression value) {
        return describeValue(value);
      }

      return ExpressionVisitors.visit(argument, this);
    }
  }

  private static List<String> abbreviateValues(List<String> sanitizedValues) {
    if (sanitizedValues.size() >= LONG_IN_PREDICATE_ABBREVIATION_THRESHOLD) {
      List<String> distinctValues = ImmutableSet.copyOf(sanitizedValues).asList();
      int abbreviatedSize =
          Math.min(distinctValues.size(), LONG_IN_PREDICATE_ABBREVIATION_THRESHOLD);
      List<String> abbreviatedList = Lists.newArrayListWithCapacity(abbreviatedSize + 1);
      abbreviatedList.addAll(distinctValues.subList(0, abbreviatedSize));
      if (abbreviatedSize < sanitizedValues.size()) {
        abbreviatedList.add(
            String.format(
                Locale.ROOT,
                "... (%d values hidden, %d in total)",
                sanitizedValues.size() - abbreviatedSize,
                sanitizedValues.size()));
      }
      return abbreviatedList;
    }
    return sanitizedValues;
  }

  private static String sanitize(Literal<?> literal, long now, int today) {
    if (literal instanceof Literals.StringLiteral) {
      return sanitizeString(((Literals.StringLiteral) literal).value(), now, today);
    } else if (literal instanceof Literals.DateLiteral) {
      return sanitizeDate(((Literals.DateLiteral) literal).value(), today);
    } else if (literal instanceof Literals.TimestampLiteral) {
      return sanitizeTimestamp(((Literals.TimestampLiteral) literal).value(), now);
    } else if (literal instanceof Literals.TimestampNanoLiteral) {
      return sanitizeTimestamp(
          DateTimeUtil.nanosToMicros(((Literals.TimestampNanoLiteral) literal).value()), now);
    } else if (literal instanceof Literals.TimeLiteral) {
      return "(time)";
    } else if (literal instanceof Literals.IntegerLiteral) {
      return sanitizeNumber(((Literals.IntegerLiteral) literal).value(), "int");
    } else if (literal instanceof Literals.LongLiteral) {
      return sanitizeNumber(((Literals.LongLiteral) literal).value(), "int");
    } else if (literal instanceof Literals.FloatLiteral) {
      return sanitizeNumber(((Literals.FloatLiteral) literal).value(), "float");
    } else if (literal instanceof Literals.DoubleLiteral) {
      return sanitizeNumber(((Literals.DoubleLiteral) literal).value(), "float");
    } else if (literal instanceof Literals.VariantLiteral) {
      return sanitizeVariant(((Literals.VariantLiteral) literal).value(), now, today);
    } else {
      // for uuid, decimal, fixed and binary, match the string result
      return sanitizeSimpleString(literal.value().toString());
    }
  }

  private static String sanitize(Type type, Object value, long now, int today) {
    switch (type.typeId()) {
      case INTEGER:
      case LONG:
        return sanitizeNumber((Number) value, "int");
      case FLOAT:
      case DOUBLE:
        return sanitizeNumber((Number) value, "float");
      case DATE:
        return sanitizeDate((int) value, today);
      case TIME:
        return "(time)";
      case TIMESTAMP:
        return sanitizeTimestamp((long) value, now);
      case TIMESTAMP_NANO:
        return sanitizeTimestamp(DateTimeUtil.nanosToMicros((long) value), now);
      case STRING:
        return sanitizeString((CharSequence) value, now, today);
      case VARIANT:
        return sanitizeVariant((Variant) value, now, today);
      case UNKNOWN:
        return "(unknown)";
      case BOOLEAN:
      case UUID:
      case DECIMAL:
      case FIXED:
      case BINARY:
        // for boolean, uuid, decimal, fixed and binary, match the string result
        return sanitizeSimpleString(value.toString());
    }
    throw new UnsupportedOperationException(
        String.format("Cannot sanitize value for unsupported type %s: %s", type, value));
  }

  private static String sanitizeDate(int days, int today) {
    String isPast = today > days ? "ago" : "from-now";
    int diff = Math.abs(today - days);
    if (diff == 0) {
      return "(date-today)";
    } else if (diff < 90) {
      return "(date-" + diff + "-days-" + isPast + ")";
    }

    return "(date)";
  }

  private static String sanitizeTimestamp(long micros, long now) {
    String isPast = now > micros ? "ago" : "from-now";
    long diff = Math.abs(now - micros);
    if (diff < FIVE_MINUTES_IN_MICROS) {
      return "(timestamp-about-now)";
    }

    long hours = TimeUnit.MICROSECONDS.toHours(diff);
    if (hours <= THREE_DAYS_IN_HOURS) {
      return "(timestamp-" + hours + "-hours-" + isPast + ")";
    } else if (hours < NINETY_DAYS_IN_HOURS) {
      long days = hours / 24;
      return "(timestamp-" + days + "-days-" + isPast + ")";
    }

    return "(timestamp)";
  }

  private static String sanitizeNumber(Number value, String type) {
    // log10 of zero isn't defined and will result in negative infinity
    int numDigits =
        0.0d == value.doubleValue() ? 1 : (int) Math.log10(Math.abs(value.doubleValue())) + 1;
    return "(" + numDigits + "-digit-" + type + ")";
  }

  private static String sanitizeString(CharSequence value, long now, int today) {
    try {
      if (DATE.matcher(value).matches()) {
        Literal<Integer> date = Literal.of(value).to(Types.DateType.get());
        return sanitizeDate(date.value(), today);
      } else if (TIMESTAMPNS.matcher(value).matches()) {
        Literal<Long> ts = Literal.of(value).to(Types.TimestampNanoType.withoutZone());
        return sanitizeTimestamp(DateTimeUtil.nanosToMicros(ts.value()), now);
      } else if (TIMESTAMPTZNS.matcher(value).matches()) {
        Literal<Long> ts = Literal.of(value).to(Types.TimestampNanoType.withZone());
        return sanitizeTimestamp(DateTimeUtil.nanosToMicros(ts.value()), now);
      } else if (TIMESTAMP.matcher(value).matches()) {
        Literal<Long> ts = Literal.of(value).to(Types.TimestampType.withoutZone());
        return sanitizeTimestamp(ts.value(), now);
      } else if (TIMESTAMPTZ.matcher(value).matches()) {
        Literal<Long> ts = Literal.of(value).to(Types.TimestampType.withZone());
        return sanitizeTimestamp(ts.value(), now);
      } else if (TIME.matcher(value).matches()) {
        return "(time)";
      } else {
        return sanitizeSimpleString(value);
      }
    } catch (Exception ex) {
      // Don't throw when parsing failed in sanitizeString
      // because user could provide an invalid integer/date/timestamp string
      // and expect them to be treated as a string instead of specific type
      return sanitizeSimpleString(value);
    }
  }

  private static String sanitizeSimpleString(CharSequence value) {
    // hash the value and return the hash as hex
    return String.format(Locale.ROOT, "(hash-%08x)", HASH_FUNC.apply(value));
  }

  private static String sanitizeVariant(Variant value, long now, int today) {
    return sanitizeVariant(value.value(), now, today);
  }

  private static String sanitizeVariant(VariantValue value, long now, int today) {
    if (value instanceof VariantObject) {
      return sanitizeVariantObject(value.asObject(), now, today);
    } else if (value instanceof VariantPrimitive) {
      return sanitizeVariantValue(value.asPrimitive(), value.type(), now, today);
    } else {
      return sanitizeVariantArray(value.asArray(), now, today);
    }
  }

  private static String sanitizeVariantObject(VariantObject value, long now, int today) {
    return StreamSupport.stream(value.fieldNames().spliterator(), false)
        .map(
            field -> {
              VariantValue fieldValue = value.get(field);
              PhysicalType fieldType = fieldValue.type();
              return String.format(
                  Locale.ROOT,
                  "(hash-%s): %s",
                  field,
                  sanitizeVariantValue(fieldValue, fieldType, now, today));
            })
        .collect(Collectors.joining(", ", "{", "}"));
  }

  private static String sanitizeVariantArray(VariantArray value, long now, int today) {
    return IntStream.range(0, value.numElements())
        .mapToObj(
            i -> {
              VariantValue element = value.get(i);
              return sanitizeVariantValue(element, element.type(), now, today);
            })
        .collect(Collectors.joining(", ", "[", "]"));
  }

  private static String sanitizeVariantValue(
      VariantValue fieldValue, PhysicalType fieldType, long now, int today) {
    StringBuilder builder = new StringBuilder();
    switch (fieldType) {
      case INT8:
      case INT16:
      case INT32:
      case INT64:
      case FLOAT:
      case DOUBLE:
      case DECIMAL4:
      case DECIMAL8:
      case DECIMAL16:
        builder.append(sanitizeNumber((Number) fieldValue.asPrimitive().get(), fieldType.name()));
        break;
      case DATE:
        builder.append(sanitizeDate(((Number) fieldValue.asPrimitive().get()).intValue(), today));
        break;
      case TIMESTAMPTZ:
      case TIMESTAMPNTZ:
      case TIMESTAMPTZ_NANOS:
      case TIMESTAMPNTZ_NANOS:
        builder.append(
            sanitizeTimestamp(((Number) fieldValue.asPrimitive().get()).longValue(), now));
        break;
      case TIME:
        return "(time)";
      case ARRAY:
        builder.append(sanitizeVariantArray((VariantArray) fieldValue, now, today));
        break;
      case OBJECT:
        builder.append(sanitizeVariantObject((VariantObject) fieldValue, now, today));
        break;
      default:
        builder.append(sanitizeSimpleString(fieldValue.toString()));
        break;
    }
    return builder.toString();
  }
}
