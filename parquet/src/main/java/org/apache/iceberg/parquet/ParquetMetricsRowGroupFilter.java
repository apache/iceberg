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
package org.apache.iceberg.parquet;

import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Binder;
import org.apache.iceberg.expressions.Bound;
import org.apache.iceberg.expressions.BoundExtract;
import org.apache.iceberg.expressions.BoundPredicate;
import org.apache.iceberg.expressions.BoundReference;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.ExpressionVisitors;
import org.apache.iceberg.expressions.ExpressionVisitors.BoundExpressionVisitor;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.expressions.VariantExpressionUtil;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.StructType;
import org.apache.iceberg.util.BinaryUtil;
import org.apache.iceberg.variants.PhysicalType;
import org.apache.iceberg.variants.Variants;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;

public class ParquetMetricsRowGroupFilter {
  private static final int IN_PREDICATE_LIMIT = 200;

  private final Schema schema;
  private final Expression expr;

  public ParquetMetricsRowGroupFilter(Schema schema, Expression unbound) {
    this(schema, unbound, true);
  }

  public ParquetMetricsRowGroupFilter(Schema schema, Expression unbound, boolean caseSensitive) {
    this.schema = schema;
    StructType struct = schema.asStruct();
    this.expr = Binder.bind(struct, Expressions.rewriteNot(unbound), caseSensitive);
  }

  /**
   * Test whether the file may contain records that match the expression.
   *
   * @param fileSchema schema for the Parquet file
   * @param rowGroup metadata for a row group
   * @return false if the file cannot contain rows that match the expression, true otherwise.
   */
  public boolean shouldRead(MessageType fileSchema, BlockMetaData rowGroup) {
    return new MetricsEvalVisitor().eval(fileSchema, rowGroup);
  }

  private static final boolean ROWS_MIGHT_MATCH = true;
  private static final boolean ROWS_CANNOT_MATCH = false;

  /**
   * Statistics, value count, and value conversion of a column chunk. A null value count means that
   * the column is not in the file.
   */
  private record ColumnMetrics(
      Statistics<?> stats, Long valueCount, Function<Object, Object> conversion) {
    @SuppressWarnings("unchecked")
    private <T> T min() {
      return (T) conversion.apply(stats.genericGetMin());
    }

    @SuppressWarnings("unchecked")
    private <T> T max() {
      return (T) conversion.apply(stats.genericGetMax());
    }
  }

  private class MetricsEvalVisitor extends BoundExpressionVisitor<Boolean> {
    private MessageType parquetSchema = null;
    private List<ColumnChunkMetaData> chunks = null;
    private Map<Integer, Statistics<?>> stats = null;
    private Map<Integer, Long> valueCounts = null;
    private Map<Integer, Function<Object, Object>> conversions = null;

    private boolean eval(MessageType fileSchema, BlockMetaData rowGroup) {
      if (rowGroup.getRowCount() <= 0) {
        return ROWS_CANNOT_MATCH;
      }

      this.parquetSchema = fileSchema;
      this.chunks = rowGroup.getColumns();

      int columnCount = rowGroup.getColumns().size();
      this.stats = Maps.newHashMapWithExpectedSize(columnCount);
      this.valueCounts = Maps.newHashMapWithExpectedSize(columnCount);
      this.conversions = Maps.newHashMapWithExpectedSize(columnCount);
      for (ColumnChunkMetaData col : rowGroup.getColumns()) {
        PrimitiveType colType = fileSchema.getType(col.getPath().toArray()).asPrimitiveType();
        if (colType.getId() != null) {
          int id = colType.getId().intValue();
          Type icebergType = schema.findType(id);
          stats.put(id, col.getStatistics());
          valueCounts.put(id, col.getValueCount());
          conversions.put(id, ParquetConversions.converterFromParquet(colType, icebergType));
        }
      }

      return ExpressionVisitors.visitEvaluator(expr, this);
    }

    @Override
    public Boolean alwaysTrue() {
      return ROWS_MIGHT_MATCH; // all rows match
    }

    @Override
    public Boolean alwaysFalse() {
      return ROWS_CANNOT_MATCH; // all rows fail
    }

    @Override
    public Boolean not(Boolean result) {
      return !result;
    }

    @Override
    public Boolean and(Boolean leftResult, Boolean rightResult) {
      return leftResult && rightResult;
    }

    @Override
    public Boolean or(Boolean leftResult, Boolean rightResult) {
      return leftResult || rightResult;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> Boolean predicate(BoundPredicate<T> pred) {
      if (pred.term() instanceof BoundExtract) {
        return extractPredicate(pred, (BoundExtract<T>) pred.term());
      }

      if (pred.term() instanceof BoundReference) {
        int id = ((BoundReference<T>) pred.term()).fieldId();
        Types.NestedField field = schema.findField(id);
        if (field != null && field.initialDefault() != null && !valueCounts.containsKey(id)) {
          boolean matchesDefault = pred.test((T) field.initialDefault());

          // A nested field also reads as null whenever any ancestor struct is null, so its value
          // is either the default (all ancestors present) or null.
          boolean isNestedField = schema.asStruct().field(id) == null;
          if (isNestedField) {
            return matchesDefault || matchesNull(pred);
          }

          return matchesDefault ? ROWS_MIGHT_MATCH : ROWS_CANNOT_MATCH;
        }
      }

      return super.predicate(pred);
    }

    private <T> boolean matchesNull(BoundPredicate<T> pred) {
      // The existing handlers treat a column missing from the file as null.
      return super.predicate(pred);
    }

    /**
     * Evaluates a predicate on a variant extract using the metrics of the shredded column of the
     * path, with the same rules as a predicate on a regular column.
     */
    private <T> boolean extractPredicate(BoundPredicate<T> pred, BoundExtract<T> extract) {
      ColumnMetrics column = shreddedColumn(extract);
      if (column == null) {
        return ROWS_MIGHT_MATCH;
      }

      if (pred.isUnaryPredicate()) {
        switch (pred.op()) {
          case IS_NULL:
            return isNull(column);
          case NOT_NULL:
            return notNull(column);
          case IS_NAN:
            return isNaN(column);
          default:
            return ROWS_MIGHT_MATCH;
        }
      } else if (pred.isLiteralPredicate()) {
        Literal<T> lit = pred.asLiteralPredicate().literal();
        switch (pred.op()) {
          case LT:
            return lt(column, lit);
          case LT_EQ:
            return ltEq(column, lit);
          case GT:
            return gt(column, lit);
          case GT_EQ:
            return gtEq(column, lit);
          case EQ:
            return eq(column, lit);
          case STARTS_WITH:
            return startsWith(column, lit);
          case NOT_STARTS_WITH:
            return notStartsWith(column, lit);
          default:
            return ROWS_MIGHT_MATCH;
        }
      } else if (pred.isSetPredicate() && pred.op() == Expression.Operation.IN) {
        return in(column, pred.asSetPredicate().literalSet(), extract.comparator());
      }

      return ROWS_MIGHT_MATCH;
    }

    /**
     * Returns the metrics of the shredded {@code typed_value} column of an extract's path, or null
     * if they cannot be used for the extract.
     *
     * <p>Only top-level variant columns are handled. The typed metrics are used only when the
     * shredded type is cast to the extract type without conversion and the {@code value} column
     * next to {@code typed_value} is absent or holds only nulls and variant nulls. A value that
     * does not fit the shredded type is stored in that {@code value} column and is not covered by
     * the typed metrics. The {@code value} columns of the objects on the path do not matter: an
     * object never stores a shredded field in its {@code value}, and a non-object value on the path
     * extracts as null.
     */
    private ColumnMetrics shreddedColumn(BoundExtract<?> extract) {
      GroupType variant = topLevelGroup(extract.ref().fieldId());
      if (variant == null) {
        return null;
      }

      List<String> fieldPath = ParquetVariantUtil.shreddedFieldPath(variant, extract.fields());
      if (fieldPath == null) {
        return null;
      }

      List<String> path = Lists.newArrayList(variant.getName());
      path.addAll(fieldPath);
      GroupType field = parquetSchema.getType(path.toArray(new String[0])).asGroupType();
      org.apache.parquet.schema.Type typedValue =
          ParquetSchemaUtil.fieldType(field, ParquetVariantVisitor.TYPED_VALUE);
      if (typedValue == null || !typedValue.isPrimitive()) {
        return null;
      }

      PrimitiveType primitive = typedValue.asPrimitiveType();
      PhysicalType physicalType = ParquetVariantUtil.convert(primitive);
      if (physicalType == null
          || !VariantExpressionUtil.castsWithoutConversion(
              physicalType, ParquetVariantUtil.scale(primitive), extract.type())) {
        return null;
      }

      if (ParquetSchemaUtil.hasField(field, ParquetVariantVisitor.VALUE)) {
        ColumnChunkMetaData valueChunk = chunk(path, ParquetVariantVisitor.VALUE);
        if (valueChunk == null || !hasOnlyNullVariants(valueChunk)) {
          return null;
        }
      }

      ColumnChunkMetaData typedChunk = chunk(path, ParquetVariantVisitor.TYPED_VALUE);
      if (typedChunk == null) {
        return null;
      }

      return new ColumnMetrics(
          typedChunk.getStatistics(),
          typedChunk.getValueCount(),
          ParquetConversions.converterFromParquet(primitive, extract.type()));
    }

    private GroupType topLevelGroup(int id) {
      if (schema.asStruct().field(id) == null) {
        return null;
      }

      for (org.apache.parquet.schema.Type field : parquetSchema.getFields()) {
        if (field.getId() != null && field.getId().intValue() == id && !field.isPrimitive()) {
          return field.asGroupType();
        }
      }

      return null;
    }

    private ColumnChunkMetaData chunk(List<String> path, String name) {
      List<String> columnPath = Lists.newArrayList(path);
      columnPath.add(name);
      ColumnPath target = ColumnPath.get(columnPath.toArray(new String[0]));
      for (ColumnChunkMetaData chunk : chunks) {
        if (target.equals(chunk.getPath())) {
          return chunk;
        }
      }

      return null;
    }

    private ColumnMetrics column(int id) {
      return new ColumnMetrics(stats.get(id), valueCounts.get(id), conversions.get(id));
    }

    @Override
    public <T> Boolean isNull(BoundReference<T> ref) {
      // no need to check whether the field is required because binding evaluates that case
      // if the column has no null values, the expression cannot match
      return isNull(column(ref.fieldId()));
    }

    private boolean isNull(ColumnMetrics column) {
      Long valueCount = column.valueCount();
      if (valueCount == null) {
        // the column is not present and is all nulls
        return ROWS_MIGHT_MATCH;
      }

      Statistics<?> colStats = column.stats();
      if (colStats != null && !colStats.isEmpty() && colStats.getNumNulls() == 0) {
        // there are stats and no values are null => all values are non-null
        return ROWS_CANNOT_MATCH;
      }

      return ROWS_MIGHT_MATCH;
    }

    @Override
    public <T> Boolean notNull(BoundReference<T> ref) {
      // no need to check whether the field is required because binding evaluates that case
      // if the column has no non-null values, the expression cannot match
      int id = ref.fieldId();

      // When filtering nested types or variant types, notNull() is an implicit filter passed
      // even though complex filters aren't pushed down in Parquet. Leave these type filters
      // to be evaluated post scan.
      if (isNestedOrVariantType(id)) {
        return ROWS_MIGHT_MATCH;
      }

      return notNull(column(id));
    }

    private boolean notNull(ColumnMetrics column) {
      Long valueCount = column.valueCount();
      if (valueCount == null) {
        // the column is not present and is all nulls
        return ROWS_CANNOT_MATCH;
      }

      Statistics<?> colStats = column.stats();
      if (colStats != null && valueCount - colStats.getNumNulls() == 0) {
        // (num nulls == value count) => all values are null => no non-null values
        return ROWS_CANNOT_MATCH;
      }

      return ROWS_MIGHT_MATCH;
    }

    @Override
    public <T> Boolean isNaN(BoundReference<T> ref) {
      return isNaN(column(ref.fieldId()));
    }

    private boolean isNaN(ColumnMetrics column) {
      Long valueCount = column.valueCount();
      if (valueCount == null) {
        // the column is not present and is all nulls
        return ROWS_CANNOT_MATCH;
      }

      Statistics<?> colStats = column.stats();
      if (colStats != null && valueCount - colStats.getNumNulls() == 0) {
        // (num nulls == value count) => all values are null => no nan values
        return ROWS_CANNOT_MATCH;
      }

      return ROWS_MIGHT_MATCH;
    }

    @Override
    public <T> Boolean notNaN(BoundReference<T> ref) {
      return ROWS_MIGHT_MATCH;
    }

    @Override
    public <T> Boolean lt(BoundReference<T> ref, Literal<T> lit) {
      return lt(column(ref.fieldId()), lit);
    }

    private <T> boolean lt(ColumnMetrics column, Literal<T> lit) {
      Long valueCount = column.valueCount();
      if (valueCount == null) {
        // the column is not present and is all nulls
        return ROWS_CANNOT_MATCH;
      }

      Statistics<?> colStats = column.stats();
      if (colStats != null && !colStats.isEmpty()) {
        if (allNulls(colStats, valueCount)) {
          return ROWS_CANNOT_MATCH;
        }

        if (minMaxUndefined(colStats)) {
          return ROWS_MIGHT_MATCH;
        }

        T lower = column.min();
        int cmp = lit.comparator().compare(lower, lit.value());
        if (cmp >= 0) {
          return ROWS_CANNOT_MATCH;
        }
      }

      return ROWS_MIGHT_MATCH;
    }

    @Override
    public <T> Boolean ltEq(BoundReference<T> ref, Literal<T> lit) {
      return ltEq(column(ref.fieldId()), lit);
    }

    private <T> boolean ltEq(ColumnMetrics column, Literal<T> lit) {
      Long valueCount = column.valueCount();
      if (valueCount == null) {
        // the column is not present and is all nulls
        return ROWS_CANNOT_MATCH;
      }

      Statistics<?> colStats = column.stats();
      if (colStats != null && !colStats.isEmpty()) {
        if (allNulls(colStats, valueCount)) {
          return ROWS_CANNOT_MATCH;
        }

        if (minMaxUndefined(colStats)) {
          return ROWS_MIGHT_MATCH;
        }

        T lower = column.min();
        int cmp = lit.comparator().compare(lower, lit.value());
        if (cmp > 0) {
          return ROWS_CANNOT_MATCH;
        }
      }

      return ROWS_MIGHT_MATCH;
    }

    @Override
    public <T> Boolean gt(BoundReference<T> ref, Literal<T> lit) {
      return gt(column(ref.fieldId()), lit);
    }

    private <T> boolean gt(ColumnMetrics column, Literal<T> lit) {
      Long valueCount = column.valueCount();
      if (valueCount == null) {
        // the column is not present and is all nulls
        return ROWS_CANNOT_MATCH;
      }

      Statistics<?> colStats = column.stats();
      if (colStats != null && !colStats.isEmpty()) {
        if (allNulls(colStats, valueCount)) {
          return ROWS_CANNOT_MATCH;
        }

        if (minMaxUndefined(colStats)) {
          return ROWS_MIGHT_MATCH;
        }

        T upper = column.max();
        int cmp = lit.comparator().compare(upper, lit.value());
        if (cmp <= 0) {
          return ROWS_CANNOT_MATCH;
        }
      }

      return ROWS_MIGHT_MATCH;
    }

    @Override
    public <T> Boolean gtEq(BoundReference<T> ref, Literal<T> lit) {
      return gtEq(column(ref.fieldId()), lit);
    }

    private <T> boolean gtEq(ColumnMetrics column, Literal<T> lit) {
      Long valueCount = column.valueCount();
      if (valueCount == null) {
        // the column is not present and is all nulls
        return ROWS_CANNOT_MATCH;
      }

      Statistics<?> colStats = column.stats();
      if (colStats != null && !colStats.isEmpty()) {
        if (allNulls(colStats, valueCount)) {
          return ROWS_CANNOT_MATCH;
        }

        if (minMaxUndefined(colStats)) {
          return ROWS_MIGHT_MATCH;
        }

        T upper = column.max();
        int cmp = lit.comparator().compare(upper, lit.value());
        if (cmp < 0) {
          return ROWS_CANNOT_MATCH;
        }
      }

      return ROWS_MIGHT_MATCH;
    }

    @Override
    public <T> Boolean eq(BoundReference<T> ref, Literal<T> lit) {
      int id = ref.fieldId();

      // Leave all nested column type and variant type filters to be
      // evaluated post scan.
      if (isNestedOrVariantType(id)) {
        return ROWS_MIGHT_MATCH;
      }

      return eq(column(id), lit);
    }

    private <T> boolean eq(ColumnMetrics column, Literal<T> lit) {
      Long valueCount = column.valueCount();
      if (valueCount == null) {
        // the column is not present and is all nulls
        return ROWS_CANNOT_MATCH;
      }

      Statistics<?> colStats = column.stats();
      if (colStats != null && !colStats.isEmpty()) {
        if (allNulls(colStats, valueCount)) {
          return ROWS_CANNOT_MATCH;
        }

        if (minMaxUndefined(colStats)) {
          return ROWS_MIGHT_MATCH;
        }

        T lower = column.min();
        int cmp = lit.comparator().compare(lower, lit.value());
        if (cmp > 0) {
          return ROWS_CANNOT_MATCH;
        }

        T upper = column.max();
        cmp = lit.comparator().compare(upper, lit.value());
        if (cmp < 0) {
          return ROWS_CANNOT_MATCH;
        }
      }

      return ROWS_MIGHT_MATCH;
    }

    @Override
    public <T> Boolean notEq(BoundReference<T> ref, Literal<T> lit) {
      // because the bounds are not necessarily a min or max value, this cannot be answered using
      // them. notEq(col, X) with (X, Y) doesn't guarantee that X is a value in col.
      return ROWS_MIGHT_MATCH;
    }

    @Override
    public <T> Boolean in(BoundReference<T> ref, Set<T> literalSet) {
      int id = ref.fieldId();

      // Leave all nested column type and variant type filters to be
      // evaluated post scan.
      if (isNestedOrVariantType(id)) {
        return ROWS_MIGHT_MATCH;
      }

      return in(column(id), literalSet, ref.comparator());
    }

    private <T> boolean in(ColumnMetrics column, Set<T> literalSet, Comparator<T> comparator) {
      Long valueCount = column.valueCount();
      if (valueCount == null) {
        // the column is not present and is all nulls
        return ROWS_CANNOT_MATCH;
      }

      Statistics<?> colStats = column.stats();
      if (colStats != null && !colStats.isEmpty()) {
        if (allNulls(colStats, valueCount)) {
          return ROWS_CANNOT_MATCH;
        }

        if (minMaxUndefined(colStats)) {
          return ROWS_MIGHT_MATCH;
        }

        Collection<T> literals = literalSet;

        if (literals.size() > IN_PREDICATE_LIMIT) {
          // skip evaluating the predicate if the number of values is too big
          return ROWS_MIGHT_MATCH;
        }

        T lower = column.min();
        literals =
            literals.stream()
                .filter(v -> comparator.compare(lower, v) <= 0)
                .collect(Collectors.toList());
        if (literals.isEmpty()) { // if all values are less than lower bound, rows cannot match.
          return ROWS_CANNOT_MATCH;
        }

        T upper = column.max();
        literals =
            literals.stream()
                .filter(v -> comparator.compare(upper, v) >= 0)
                .collect(Collectors.toList());
        if (literals
            .isEmpty()) { // if all remaining values are greater than upper bound, rows cannot
          // match.
          return ROWS_CANNOT_MATCH;
        }
      }

      return ROWS_MIGHT_MATCH;
    }

    @Override
    public <T> Boolean notIn(BoundReference<T> ref, Set<T> literalSet) {
      // because the bounds are not necessarily a min or max value, this cannot be answered using
      // them. notIn(col, {X, ...}) with (X, Y) doesn't guarantee that X is a value in col.
      return ROWS_MIGHT_MATCH;
    }

    @Override
    public <T> Boolean startsWith(BoundReference<T> ref, Literal<T> lit) {
      return startsWith(column(ref.fieldId()), lit);
    }

    private <T> boolean startsWith(ColumnMetrics column, Literal<T> lit) {
      Long valueCount = column.valueCount();
      if (valueCount == null) {
        // the column is not present and is all nulls
        return ROWS_CANNOT_MATCH;
      }

      @SuppressWarnings("unchecked")
      Statistics<Binary> colStats = (Statistics<Binary>) column.stats();
      if (colStats != null && !colStats.isEmpty()) {
        if (allNulls(colStats, valueCount)) {
          return ROWS_CANNOT_MATCH;
        }

        if (minMaxUndefined(colStats)) {
          return ROWS_MIGHT_MATCH;
        }

        ByteBuffer prefixAsBytes = lit.toByteBuffer();

        Comparator<ByteBuffer> comparator = Comparators.unsignedBytes();

        Binary lower = colStats.genericGetMin();
        // truncate lower bound so that its length in bytes is not greater than the length of prefix
        int lowerLength = Math.min(prefixAsBytes.remaining(), lower.length());
        int lowerCmp =
            comparator.compare(
                BinaryUtil.truncateBinary(lower.toByteBuffer(), lowerLength), prefixAsBytes);
        if (lowerCmp > 0) {
          return ROWS_CANNOT_MATCH;
        }

        Binary upper = colStats.genericGetMax();
        // truncate upper bound so that its length in bytes is not greater than the length of prefix
        int upperLength = Math.min(prefixAsBytes.remaining(), upper.length());
        int upperCmp =
            comparator.compare(
                BinaryUtil.truncateBinary(upper.toByteBuffer(), upperLength), prefixAsBytes);
        if (upperCmp < 0) {
          return ROWS_CANNOT_MATCH;
        }
      }

      return ROWS_MIGHT_MATCH;
    }

    @Override
    public <T> Boolean notStartsWith(BoundReference<T> ref, Literal<T> lit) {
      return notStartsWith(column(ref.fieldId()), lit);
    }

    private <T> boolean notStartsWith(ColumnMetrics column, Literal<T> lit) {
      Long valueCount = column.valueCount();

      if (valueCount == null) {
        // the column is not present and is all nulls
        return ROWS_MIGHT_MATCH;
      }

      @SuppressWarnings("unchecked")
      Statistics<Binary> colStats = (Statistics<Binary>) column.stats();
      if (colStats != null && !colStats.isEmpty()) {
        if (mayContainNull(colStats)) {
          return ROWS_MIGHT_MATCH;
        }

        if (minMaxUndefined(colStats)) {
          return ROWS_MIGHT_MATCH;
        }

        Binary lower = colStats.genericGetMin();
        Binary upper = colStats.genericGetMax();

        // notStartsWith will match unless all values must start with the prefix. this happens when
        // the lower and upper
        // bounds both start with the prefix.
        if (lower != null && upper != null) {
          ByteBuffer prefix = lit.toByteBuffer();
          Comparator<ByteBuffer> comparator = Comparators.unsignedBytes();

          // if lower is shorter than the prefix, it can't start with the prefix
          if (lower.length() < prefix.remaining()) {
            return ROWS_MIGHT_MATCH;
          }

          // truncate lower bound to the prefix and check for equality
          int cmp =
              comparator.compare(
                  BinaryUtil.truncateBinary(lower.toByteBuffer(), prefix.remaining()), prefix);
          if (cmp == 0) {
            // the lower bound starts with the prefix; check the upper bound
            // if upper is shorter than the prefix, it can't start with the prefix
            if (upper.length() < prefix.remaining()) {
              return ROWS_MIGHT_MATCH;
            }

            // truncate upper bound so that its length in bytes is not greater than the length of
            // prefix
            cmp =
                comparator.compare(
                    BinaryUtil.truncateBinary(upper.toByteBuffer(), prefix.remaining()), prefix);
            if (cmp == 0) {
              // both bounds match the prefix, so all rows must match the prefix and none do not
              // match
              return ROWS_CANNOT_MATCH;
            }
          }
        }
      }

      return ROWS_MIGHT_MATCH;
    }

    @Override
    public <T> Boolean handleNonReference(Bound<T> term) {
      return ROWS_MIGHT_MATCH;
    }

    private boolean isNestedOrVariantType(int id) {
      Type type = schema.findType(id);
      return type instanceof Type.NestedType || type.isVariantType();
    }
  }

  /**
   * Older versions of Parquet statistics which may have a null count but undefined min and max
   * statistics. This is similar to the current behavior when NaN values are present.
   *
   * <p>This is specifically for 1.5.0-CDH Parquet builds and later which contain the different
   * unusual hasNonNull behavior. OSS Parquet builds are not effected because PARQUET-251 prohibits
   * the reading of these statistics from versions of Parquet earlier than 1.8.0.
   *
   * @param statistics Statistics to check
   * @return true if min and max statistics are null
   */
  static boolean nullMinMax(Statistics statistics) {
    return statistics.getMaxBytes() == null || statistics.getMinBytes() == null;
  }

  /**
   * The internal logic of Parquet-MR says that if numNulls is set but hasNonNull value is false,
   * then the min/max of the column are undefined.
   */
  static boolean minMaxUndefined(Statistics statistics) {
    return (statistics.isNumNullsSet() && !statistics.hasNonNullValue()) || nullMinMax(statistics);
  }

  static boolean allNulls(Statistics statistics, long valueCount) {
    return statistics.isNumNullsSet() && valueCount == statistics.getNumNulls();
  }

  private static boolean mayContainNull(Statistics statistics) {
    return !statistics.isNumNullsSet() || statistics.getNumNulls() > 0;
  }

  /**
   * Returns whether every entry of a variant {@code value} column chunk is null or a variant null.
   * Missing or empty statistics are unknown and return false.
   */
  private static boolean hasOnlyNullVariants(ColumnChunkMetaData chunk) {
    Statistics<?> statistics = chunk.getStatistics();
    if (statistics == null || statistics.isEmpty()) {
      return false;
    } else if (statistics.hasNonNullValue()) {
      return !nullMinMax(statistics)
          && Variants.isNull(ByteBuffer.wrap(statistics.getMinBytes()))
          && Variants.isNull(ByteBuffer.wrap(statistics.getMaxBytes()));
    } else {
      return allNulls(statistics, chunk.getValueCount());
    }
  }
}
