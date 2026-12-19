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

import java.nio.ByteBuffer;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.iceberg.geospatial.GeospatialBound;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.transforms.Transform;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.NaNUtil;

/**
 * Reusable {@link ContentStats} view over a {@link ContentFile}'s stat maps.
 *
 * <p>Stats for partition source columns are also filled from the file's partition, so the partition
 * tuple can be derived from them:
 *
 * <ul>
 *   <li>Value count is the record count. Null and NaN counts come from the partition value, except
 *       when the partition is null or NaN and the column has bounds.
 *   <li>Identity partition values are used as both bounds.
 *   <li>Otherwise the narrowest of the column and partition bounds is used, since column bounds can
 *       be truncated or not tight.
 *   <li>For date and timestamp transforms, the upper bound is replaced with the partition's when it
 *       is 1 period early, which happens in files from 0.10.0 and earlier.
 * </ul>
 */
class MapBackedContentStats implements ContentStats {
  private static final StatsUtil.PartitionSourceBounds<?> NO_BOUNDS =
      new StatsUtil.PartitionSourceBounds<>(null, null);

  private final Schema tableSchema;
  private final Map<Integer, PartitionSpec> specsById;
  private final Map<Integer, SpecPositions> specPositionsById = Maps.newHashMap();
  private final Map<Integer, FieldStats<?>> statsById = Maps.newHashMap();

  private ContentFile<?> wrappedFile;
  private PartitionSpec wrappedSpec;
  private Map<Integer, List<Integer>> partitionPositionsBySourceId = Map.of();
  private Types.StructType type;
  private Map<Integer, Long> valueCounts;
  private Map<Integer, Long> nullValueCounts;
  private Map<Integer, Long> nanValueCounts;
  private Map<Integer, ByteBuffer> lowerBounds;
  private Map<Integer, ByteBuffer> upperBounds;

  MapBackedContentStats(Schema tableSchema, Map<Integer, PartitionSpec> specsById) {
    Preconditions.checkArgument(tableSchema != null, "Invalid table schema: null");
    Preconditions.checkArgument(specsById != null, "Invalid partition specs: null");
    this.tableSchema = tableSchema;
    this.specsById = specsById;
  }

  MapBackedContentStats wrap(ContentFile<?> file) {
    PartitionSpec spec = specsById.get(file.specId());
    Preconditions.checkArgument(
        spec != null, "Cannot find partition spec for spec ID: %s", file.specId());
    SpecPositions specPositions =
        specPositionsById.computeIfAbsent(
            spec.specId(), id -> new SpecPositions(spec, partitionPositionsBySourceId(file, spec)));
    this.wrappedSpec = specPositions.spec();
    this.partitionPositionsBySourceId = specPositions.partitionPositionsBySourceId();

    this.valueCounts = file.valueCounts();
    this.nullValueCounts = file.nullValueCounts();
    this.nanValueCounts = file.nanValueCounts();
    this.lowerBounds = file.lowerBounds();
    this.upperBounds = file.upperBounds();
    this.type = null;
    this.wrappedFile = file;
    return this;
  }

  boolean isEmpty() {
    return isEmpty(valueCounts)
        && isEmpty(nullValueCounts)
        && isEmpty(nanValueCounts)
        && isEmpty(lowerBounds)
        && isEmpty(upperBounds)
        && partitionPositionsBySourceId.isEmpty();
  }

  @Override
  public Iterable<FieldStats<?>> fieldStats() {
    return Iterables.filter(Iterables.transform(statsFieldIds(), this::statsFor), Objects::nonNull);
  }

  @Override
  @SuppressWarnings("unchecked")
  public <T> FieldStats<T> statsFor(int fieldId) {
    List<Integer> partitionPositions = partitionPositionsBySourceId.get(fieldId);
    // Schema is fixed for this instance; wrap() rebinds the metric maps. An id with no stats
    // in the current file is left uncached so a later file can still surface it.
    if (partitionPositions == null && !containsFieldInMaps(fieldId)) {
      return null;
    }

    if (!statsById.containsKey(fieldId)) {
      statsById.put(fieldId, createFieldStats(fieldId));
    }

    FieldStats<?> stats = statsById.get(fieldId);
    if (stats != null && partitionPositions != null) {
      return partitionSourceStats(fieldId, stats.type(), partitionPositions);
    }

    return (FieldStats<T>) stats;
  }

  private FieldStats<?> createFieldStats(int fieldId) {
    Types.NestedField field = tableSchema.findField(fieldId);
    // A file can carry metrics for an id this schema does not have. Skip it.
    if (field == null) {
      return null;
    }

    Type fieldType = field.type();
    Types.StructType struct =
        StatsUtil.fieldStatsStruct(fieldType, StatsUtil.toBaseId(fieldId), MetricsModes.Full.get());
    // null means a struct, list, or map, or an id outside the stats window. The schema is bound
    // once during wrapper creation, so the cached null stays valid across wrap().
    if (struct == null) {
      return null;
    }

    return new MapBackedFieldStats<>(fieldId, fieldType, struct);
  }

  @Override
  public Types.StructType type() {
    if (type == null) {
      this.type = StatsUtil.statsReadSchema(tableSchema, statsFieldIds());
    }

    return type;
  }

  @Override
  public ContentStats copy() {
    throw new UnsupportedOperationException("copy is not implemented");
  }

  @Override
  public ContentStats copy(Set<Integer> fieldIds) {
    throw new UnsupportedOperationException("copy is not implemented");
  }

  private boolean containsFieldInMaps(int fieldId) {
    return containsId(valueCounts, fieldId)
        || containsId(nullValueCounts, fieldId)
        || containsId(nanValueCounts, fieldId)
        || containsId(lowerBounds, fieldId)
        || containsId(upperBounds, fieldId);
  }

  private Set<Integer> statsFieldIds() {
    Set<Integer> ids =
        Sets.newHashSetWithExpectedSize(valueCounts == null ? 0 : valueCounts.size());
    addKeys(ids, valueCounts);
    addKeys(ids, nullValueCounts);
    addKeys(ids, nanValueCounts);
    addKeys(ids, lowerBounds);
    addKeys(ids, upperBounds);
    addKeys(ids, partitionPositionsBySourceId);
    return ids;
  }

  private Map<Integer, List<Integer>> partitionPositionsBySourceId(
      ContentFile<?> file, PartitionSpec spec) {
    Map<Integer, List<Integer>> positionsBySourceId = Maps.newHashMap();
    List<PartitionField> fields = spec.fields();
    for (int position = 0; position < fields.size(); position += 1) {
      PartitionField field = fields.get(position);
      if (field.transform().isVoid()) {
        continue;
      }

      Preconditions.checkArgument(
          field.transform().preservesOrder(),
          "Cannot derive stats from partition of file %s: partition field does not preserve order: %s",
          file.location(),
          field);
      Preconditions.checkArgument(
          tableSchema.findField(field.sourceId()) != null,
          "Cannot derive stats from partition of file %s: partition source column was dropped: %s",
          file.location(),
          field);

      positionsBySourceId
          .computeIfAbsent(field.sourceId(), id -> Lists.newArrayList())
          .add(position);
    }

    return positionsBySourceId;
  }

  private <T> FieldStats<T> partitionSourceStats(
      int sourceId, Types.StructType struct, List<Integer> partitionPositions) {
    Type sourceType = tableSchema.findType(sourceId);
    long recordCount = wrappedFile.recordCount();

    // the transforms here return null only for null input, so checking one field is enough
    boolean allNull = partitionValue(partitionPositions.get(0)) == null;
    // only identity partition values can be NaN
    Integer identityPosition = identityPosition(partitionPositions);
    boolean allNaN = identityPosition != null && NaNUtil.isNaN(partitionValue(identityPosition));

    // a null or NaN partition with column bounds is inconsistent, so don't infer counts from it
    boolean hasColumnBounds =
        bound(lowerBounds, sourceId) != null || bound(upperBounds, sourceId) != null;
    boolean boundsContradictPartition = (allNull || allNaN) && hasColumnBounds;
    Long inferredNullCount = null;
    Long inferredNanCount = null;
    if (!boundsContradictPartition) {
      inferredNullCount = allNull ? recordCount : 0L;
      inferredNanCount = allNaN ? Long.valueOf(recordCount) : zeroIfFloatingPoint(sourceType);
    }

    StatsUtil.PartitionSourceBounds<T> bounds = noBounds();
    if (!allNull && !allNaN) {
      bounds = sourceBounds(sourceId, sourceType, partitionPositions, identityPosition);
      if (hasTimeTransform(partitionPositions)) {
        bounds = withTimeUpperBound(sourceType, partitionPositions, bounds);
      }
    }

    return new FieldStatsStruct<>(
        struct,
        bounds.lower(),
        bounds.upper(),
        countOrDefault(valueCounts, sourceId, recordCount),
        countOrDefault(nullValueCounts, sourceId, inferredNullCount),
        countOrDefault(nanValueCounts, sourceId, inferredNanCount),
        null);
  }

  private Integer identityPosition(List<Integer> partitionPositions) {
    for (int position : partitionPositions) {
      if (wrappedSpec.fields().get(position).transform().isIdentity()) {
        return position;
      }
    }

    return null;
  }

  private Object partitionValue(int position) {
    return wrappedFile.partition().get(position, Object.class);
  }

  private <T> StatsUtil.PartitionSourceBounds<T> sourceBounds(
      int sourceId, Type sourceType, List<Integer> partitionPositions, Integer identityPosition) {
    // identity partition values are exact
    if (identityPosition != null) {
      return partitionFieldBounds(identityPosition);
    }

    Comparator<T> comparator = Comparators.forType(sourceType.asPrimitiveType());
    StatsUtil.PartitionSourceBounds<T> partitionBounds = noBounds();
    for (int position : partitionPositions) {
      partitionBounds = narrowest(comparator, partitionBounds, partitionFieldBounds(position));
    }

    T columnLower = Conversions.fromByteBuffer(sourceType, bound(lowerBounds, sourceId));
    T columnUpper = Conversions.fromByteBuffer(sourceType, bound(upperBounds, sourceId));
    // column bounds can be truncated or not tight, so the partition's can be narrower
    return new StatsUtil.PartitionSourceBounds<>(
        nonNullOrMax(comparator, columnLower, partitionBounds.lower()),
        nonNullOrMin(comparator, columnUpper, partitionBounds.upper()));
  }

  private boolean hasTimeTransform(List<Integer> partitionPositions) {
    for (int position : partitionPositions) {
      if (isTimeTransform(wrappedSpec.fields().get(position))) {
        return true;
      }
    }

    return false;
  }

  private <T> StatsUtil.PartitionSourceBounds<T> withTimeUpperBound(
      Type sourceType,
      List<Integer> partitionPositions,
      StatsUtil.PartitionSourceBounds<T> bounds) {
    T upper = bounds.upper();
    for (int position : partitionPositions) {
      PartitionField field = wrappedSpec.fields().get(position);
      Object partitionValue = partitionValue(position);
      // 0.10.0 and earlier transformed negative values to 1 larger, so upper can be 1 period early
      if (isTimeTransform(field)
          && !partitionValue.equals(applyTransform(field, sourceType, upper))) {
        upper = this.<T>partitionFieldBounds(position).upper();
      }
    }

    return new StatsUtil.PartitionSourceBounds<>(bounds.lower(), upper);
  }

  // all time transforms, including deprecated Timestamps and Dates, use dedup name "time"
  private static boolean isTimeTransform(PartitionField field) {
    return "time".equals(field.transform().dedupName());
  }

  @SuppressWarnings("unchecked")
  private static Object applyTransform(PartitionField field, Type sourceType, Object sourceValue) {
    return ((Transform<Object, Object>) field.transform()).bind(sourceType).apply(sourceValue);
  }

  @SuppressWarnings("unchecked")
  private <T> StatsUtil.PartitionSourceBounds<T> partitionFieldBounds(int position) {
    return (StatsUtil.PartitionSourceBounds<T>)
        StatsUtil.sourceBoundsFor(
            tableSchema, wrappedSpec.fields().get(position), partitionValue(position));
  }

  @SuppressWarnings("unchecked")
  private static <T> StatsUtil.PartitionSourceBounds<T> noBounds() {
    return (StatsUtil.PartitionSourceBounds<T>) NO_BOUNDS;
  }

  private static void addKeys(Set<Integer> ids, Map<Integer, ?> map) {
    if (map != null) {
      ids.addAll(map.keySet());
    }
  }

  private static boolean containsId(Map<Integer, ?> map, int id) {
    return map != null && map.containsKey(id);
  }

  private static boolean isEmpty(Map<?, ?> map) {
    return map == null || map.isEmpty();
  }

  private static Long countOrDefault(Map<Integer, Long> counts, int id, Long defaultCount) {
    Long count = counts != null ? counts.get(id) : null;
    return count != null ? count : defaultCount;
  }

  private static ByteBuffer bound(Map<Integer, ByteBuffer> bounds, int id) {
    return bounds != null ? bounds.get(id) : null;
  }

  private static <T> StatsUtil.PartitionSourceBounds<T> narrowest(
      Comparator<T> comparator,
      StatsUtil.PartitionSourceBounds<T> left,
      StatsUtil.PartitionSourceBounds<T> right) {
    return new StatsUtil.PartitionSourceBounds<>(
        nonNullOrMax(comparator, left.lower(), right.lower()),
        nonNullOrMin(comparator, left.upper(), right.upper()));
  }

  // a null bound is unbounded
  private static <T> T nonNullOrMax(Comparator<T> comparator, T left, T right) {
    if (left == null || right == null) {
      return left != null ? left : right;
    }

    return comparator.compare(left, right) >= 0 ? left : right;
  }

  private static <T> T nonNullOrMin(Comparator<T> comparator, T left, T right) {
    if (left == null || right == null) {
      return left != null ? left : right;
    }

    return comparator.compare(left, right) <= 0 ? left : right;
  }

  private static Long zeroIfFloatingPoint(Type type) {
    return TypeUtil.isFloatingPoint(type) ? 0L : null;
  }

  /** A partition spec and the positions of its fields by source column ID. */
  private record SpecPositions(
      PartitionSpec spec, Map<Integer, List<Integer>> partitionPositionsBySourceId) {}

  /** Reusable {@link FieldStats} view over one field's entries in a {@link ContentFile}'s maps. */
  private class MapBackedFieldStats<T> implements FieldStats<T> {
    private final int fieldId;
    private final Types.StructType struct;
    private final Type fieldType;
    private final Type lowerBoundType;
    private final Type upperBoundType;

    private MapBackedFieldStats(int fieldId, Type fieldType, Types.StructType struct) {
      this.fieldId = fieldId;
      this.fieldType = fieldType;
      this.struct = struct;
      this.lowerBoundType = struct.fieldType(StatsUtil.LOWER_BOUND_NAME);
      this.upperBoundType = struct.fieldType(StatsUtil.UPPER_BOUND_NAME);
    }

    @Override
    public int fieldId() {
      return fieldId;
    }

    @Override
    public Types.StructType type() {
      return struct;
    }

    @Override
    public T lowerBound() {
      return decodeBound(lowerBounds, lowerBoundType);
    }

    @Override
    public T upperBound() {
      return decodeBound(upperBounds, upperBoundType);
    }

    @SuppressWarnings("unchecked")
    private T decodeBound(Map<Integer, ByteBuffer> bounds, Type boundType) {
      if (boundType == null || bounds == null) {
        return null;
      }

      Object bound = Conversions.fromByteBuffer(fieldType, bounds.get(fieldId));
      if (bound instanceof GeospatialBound geo) {
        GeoBoundStruct geoBound = new GeoBoundStruct(boundType.asStructType());
        geoBound.fromGeospatialBound(geo);
        return (T) geoBound;
      }

      return (T) bound;
    }

    @Override
    public boolean hasValueCount() {
      return count(valueCounts) != null;
    }

    @Override
    public long valueCount() {
      return count(valueCounts);
    }

    @Override
    public boolean hasNullValueCount() {
      return count(nullValueCounts) != null;
    }

    @Override
    public long nullValueCount() {
      return count(nullValueCounts);
    }

    @Override
    public boolean hasNanValueCount() {
      return count(nanValueCounts) != null;
    }

    @Override
    public long nanValueCount() {
      return count(nanValueCounts);
    }

    @Override
    public FieldStats<T> copy() {
      throw new UnsupportedOperationException("copy is not implemented");
    }

    private Long count(Map<Integer, Long> counts) {
      return counts == null ? null : counts.get(fieldId);
    }
  }
}
