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

import static org.apache.iceberg.expressions.Expressions.and;
import static org.apache.iceberg.expressions.Expressions.equal;
import static org.apache.iceberg.expressions.Expressions.extract;
import static org.apache.iceberg.expressions.Expressions.greaterThan;
import static org.apache.iceberg.expressions.Expressions.greaterThanOrEqual;
import static org.apache.iceberg.expressions.Expressions.in;
import static org.apache.iceberg.expressions.Expressions.isNaN;
import static org.apache.iceberg.expressions.Expressions.isNull;
import static org.apache.iceberg.expressions.Expressions.lessThan;
import static org.apache.iceberg.expressions.Expressions.lessThanOrEqual;
import static org.apache.iceberg.expressions.Expressions.not;
import static org.apache.iceberg.expressions.Expressions.notIn;
import static org.apache.iceberg.expressions.Expressions.notNull;
import static org.apache.iceberg.expressions.Expressions.notStartsWith;
import static org.apache.iceberg.expressions.Expressions.startsWith;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.Set;
import java.util.UUID;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.InternalWriter;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.UnboundTerm;
import org.apache.iceberg.inmemory.InMemoryOutputFile;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.iceberg.variants.ShreddedObject;
import org.apache.iceberg.variants.Variant;
import org.apache.iceberg.variants.VariantMetadata;
import org.apache.iceberg.variants.VariantTestUtil;
import org.apache.iceberg.variants.VariantValue;
import org.apache.iceberg.variants.Variants;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.schema.MessageType;
import org.junit.jupiter.api.Test;

/**
 * Tests row group skipping with the metrics of shredded variant columns in {@link
 * ParquetMetricsRowGroupFilter}.
 */
class TestShreddedVariantRowGroupFilter {

  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "var", Types.VariantType.get()));

  private static final VariantMetadata METADATA =
      VariantMetadata.from(
          VariantTestUtil.createMetadata(Set.of("price", "name", "user", "age", "tag"), true));

  private static final UnboundTerm<Integer> PRICE = extract("var", "$.price", "int");
  private static final UnboundTerm<Long> PRICE_LONG = extract("var", "$.price", "long");
  private static final UnboundTerm<String> NAME = extract("var", "$.name", "string");

  private static final UUID UUID_ZERO = UUID.fromString("00000000-0000-0000-0000-000000000000");
  private static final UUID UUID_LOW = UUID.fromString("00000000-0000-0000-0000-000000000001");
  private static final UUID UUID_MID = UUID.fromString("00000000-0000-0000-0000-000000000005");
  private static final UUID UUID_HIGH = UUID.fromString("00000000-0000-0000-0000-00000000000a");
  private static final UUID UUID_ABOVE_HIGH =
      UUID.fromString("00000000-0000-0000-c000-000000000046");

  @Test
  void testIntComparisons() throws IOException {
    VariantShreddingFunction shredding = shredAs(price(Variants.of(0)));
    VariantValue[] rows = prices(10, 11, 12, 13, 14);

    assertThat(shouldRead(lessThan(PRICE, 10), shredding, rows)).isFalse();
    assertThat(shouldRead(lessThan(PRICE, 11), shredding, rows)).isTrue();
    assertThat(shouldRead(lessThanOrEqual(PRICE, 9), shredding, rows)).isFalse();
    assertThat(shouldRead(lessThanOrEqual(PRICE, 10), shredding, rows)).isTrue();
    assertThat(shouldRead(greaterThan(PRICE, 14), shredding, rows)).isFalse();
    assertThat(shouldRead(greaterThan(PRICE, 13), shredding, rows)).isTrue();
    assertThat(shouldRead(greaterThanOrEqual(PRICE, 15), shredding, rows)).isFalse();
    assertThat(shouldRead(greaterThanOrEqual(PRICE, 14), shredding, rows)).isTrue();
    assertThat(shouldRead(equal(PRICE, 9), shredding, rows)).isFalse();
    assertThat(shouldRead(equal(PRICE, 15), shredding, rows)).isFalse();
    assertThat(shouldRead(equal(PRICE, 12), shredding, rows)).isTrue();
    assertThat(shouldRead(not(equal(PRICE, 12)), shredding, rows)).isTrue();
    assertThat(shouldRead(not(equal(PRICE, 10)), shredding, prices(10, 10))).isTrue();
  }

  @Test
  void testInAndNotIn() throws IOException {
    VariantShreddingFunction shredding = shredAs(price(Variants.of(0)));
    VariantValue[] rows = prices(10, 11, 12);

    assertThat(shouldRead(in(PRICE, 1, 2, 3), shredding, rows)).isFalse();
    assertThat(shouldRead(in(PRICE, 20, 30), shredding, rows)).isFalse();
    assertThat(shouldRead(in(PRICE, -100, 400), shredding, rows)).isFalse();
    assertThat(shouldRead(in(PRICE, 9, 10), shredding, rows)).isTrue();
    assertThat(shouldRead(in(PRICE, 12, 13), shredding, rows)).isTrue();
    assertThat(shouldRead(notIn(PRICE, 10, 11, 12), shredding, rows)).isTrue();
  }

  @Test
  void testAnd() throws IOException {
    VariantShreddingFunction shredding = shredAs(price(Variants.of(0)));
    VariantValue[] rows = prices(10, 11, 12);

    assertThat(shouldRead(and(greaterThan(PRICE, 5), lessThan(PRICE, 15)), shredding, rows))
        .isTrue();
    assertThat(shouldRead(and(greaterThan(PRICE, 20), lessThan(PRICE, 25)), shredding, rows))
        .isFalse();
    assertThat(shouldRead(and(greaterThan(PRICE, 5), lessThan(PRICE, 8)), shredding, rows))
        .isFalse();
  }

  @Test
  void testIsNullAndNotNull() throws IOException {
    VariantShreddingFunction shredding = shredAs(price(Variants.of(0)));

    VariantValue[] allTyped = prices(10, 11, 12);
    assertThat(shouldRead(isNull(PRICE), shredding, allTyped)).isFalse();
    assertThat(shouldRead(notNull(PRICE), shredding, allTyped)).isTrue();

    VariantValue[] someMissing = {price(Variants.of(10)), object("name", Variants.of("x"))};
    assertThat(shouldRead(isNull(PRICE), shredding, someMissing)).isTrue();
    assertThat(shouldRead(notNull(PRICE), shredding, someMissing)).isTrue();
  }

  @Test
  void testOnlyVariantNulls() throws IOException {
    // variant nulls are stored in the value column next to typed_value
    VariantShreddingFunction shredding = shredAs(price(Variants.of(0)));
    VariantValue[] rows = {
      price(Variants.ofNull()), price(Variants.ofNull()), price(Variants.ofNull())
    };

    assertThat(shouldRead(notNull(PRICE), shredding, rows)).isFalse();
    assertThat(shouldRead(equal(PRICE, 5), shredding, rows)).isFalse();
    assertThat(shouldRead(greaterThan(PRICE, 0), shredding, rows)).isFalse();
    assertThat(shouldRead(lessThan(PRICE, 100), shredding, rows)).isFalse();
    assertThat(shouldRead(isNull(PRICE), shredding, rows)).isTrue();
  }

  @Test
  void testVariantNullsNextToTypedValues() throws IOException {
    VariantShreddingFunction shredding = shredAs(price(Variants.of(0)));
    VariantValue[] rows = {
      price(Variants.of(10)), price(Variants.ofNull()), price(Variants.of(11))
    };

    assertThat(shouldRead(greaterThan(PRICE, 20), shredding, rows)).isFalse();
    assertThat(shouldRead(lessThan(PRICE, 5), shredding, rows)).isFalse();
    assertThat(shouldRead(equal(PRICE, 11), shredding, rows)).isTrue();
    assertThat(shouldRead(isNull(PRICE), shredding, rows)).isTrue();
  }

  @Test
  void testFallbackValueNextToTypedValue() throws IOException {
    // price is shredded as int32, so 200L is stored in the value column with a null typed_value
    VariantShreddingFunction shredding = shredAs(price(Variants.of(0)));
    VariantValue[] rows = {price(Variants.of(5)), price(Variants.of(200L))};

    assertThat(shouldRead(greaterThan(PRICE_LONG, 100L), shredding, rows)).isTrue();
    assertThat(shouldRead(greaterThanOrEqual(PRICE_LONG, 200L), shredding, rows)).isTrue();
    assertThat(shouldRead(equal(PRICE_LONG, 200L), shredding, rows)).isTrue();
    assertThat(shouldRead(in(PRICE_LONG, 200L, 300L), shredding, rows)).isTrue();

    VariantValue[] negative = {price(Variants.of(50)), price(Variants.of(-200L))};
    assertThat(shouldRead(lessThan(PRICE_LONG, 0L), shredding, negative)).isTrue();
    assertThat(shouldRead(lessThanOrEqual(PRICE_LONG, -200L), shredding, negative)).isTrue();
  }

  @Test
  void testOnlyFallbackValues() throws IOException {
    // every typed_value is null, but the value column holds non-null values
    VariantShreddingFunction shredding = shredAs(price(Variants.of(0)));
    VariantValue[] rows = {price(Variants.of(200L)), price(Variants.of(300L))};

    assertThat(shouldRead(notNull(PRICE_LONG), shredding, rows)).isTrue();
    assertThat(shouldRead(greaterThan(PRICE_LONG, 100L), shredding, rows)).isTrue();
    assertThat(shouldRead(equal(PRICE_LONG, 300L), shredding, rows)).isTrue();
    assertThat(shouldRead(in(PRICE_LONG, 300L), shredding, rows)).isTrue();
  }

  @Test
  void testRootPath() throws IOException {
    UnboundTerm<Long> root = extract("var", "$", "long");
    VariantShreddingFunction shredding = shredAs(Variants.of(0));

    VariantValue[] typed = {Variants.of(5), Variants.of(6)};
    assertThat(shouldRead(greaterThan(root, 100L), shredding, typed)).isFalse();
    assertThat(shouldRead(greaterThan(root, 5L), shredding, typed)).isTrue();

    VariantValue[] withFallback = {Variants.of(5), Variants.of(200L)};
    assertThat(shouldRead(greaterThan(root, 100L), shredding, withFallback)).isTrue();
  }

  @Test
  void testUnshreddedFieldsInObjectValue() throws IOException {
    // name is not shredded and is stored in the object's value column; price stats still apply
    VariantShreddingFunction shredding = shredAs(price(Variants.of(0)));
    VariantValue[] rows = {
      object("price", Variants.of(10), "name", Variants.of("a")),
      object("price", Variants.of(11), "name", Variants.of("b"))
    };

    assertThat(shouldRead(greaterThan(PRICE, 20), shredding, rows)).isFalse();
    assertThat(shouldRead(equal(PRICE, 11), shredding, rows)).isTrue();
    assertThat(shouldRead(equal(NAME, "c"), shredding, rows)).isTrue();
  }

  @Test
  void testNonObjectValuesOnPath() throws IOException {
    // rows that are not objects extract as null for $.price
    VariantShreddingFunction shredding = shredAs(price(Variants.of(0)));
    VariantValue[] rows = {price(Variants.of(10)), Variants.of("not an object")};

    assertThat(shouldRead(greaterThan(PRICE, 20), shredding, rows)).isFalse();
    assertThat(shouldRead(isNull(PRICE), shredding, rows)).isTrue();
  }

  @Test
  void testNestedPath() throws IOException {
    UnboundTerm<String> userName = extract("var", "$.user.name", "string");
    VariantShreddingFunction shredding = shredAs(user("name", Variants.of("x")));
    VariantValue[] rows = {user("name", Variants.of("alice")), user("name", Variants.of("bob"))};

    assertThat(shouldRead(equal(userName, "charlie"), shredding, rows)).isFalse();
    assertThat(shouldRead(equal(userName, "alice"), shredding, rows)).isTrue();
    assertThat(shouldRead(startsWith(userName, "c"), shredding, rows)).isFalse();
    assertThat(shouldRead(startsWith(userName, "b"), shredding, rows)).isTrue();
  }

  @Test
  void testNestedPathWithFallbackValue() throws IOException {
    UnboundTerm<Long> userAge = extract("var", "$.user.age", "long");
    VariantShreddingFunction shredding = shredAs(user("age", Variants.of(0)));

    VariantValue[] typed = {user("age", Variants.of(5)), user("age", Variants.of(6))};
    assertThat(shouldRead(greaterThan(userAge, 100L), shredding, typed)).isFalse();

    VariantValue[] withFallback = {user("age", Variants.of(5)), user("age", Variants.of(200L))};
    assertThat(shouldRead(greaterThan(userAge, 100L), shredding, withFallback)).isTrue();
    assertThat(shouldRead(equal(userAge, 200L), shredding, withFallback)).isTrue();
  }

  @Test
  void testFloatAndDoubleNaN() throws IOException {
    UnboundTerm<Float> floatPrice = extract("var", "$.price", "float");
    VariantShreddingFunction floatShredding = shredAs(price(Variants.of(0.0F)));
    VariantValue[] floats = {
      price(Variants.of(1.0F)), price(Variants.of(2.0F)), price(Variants.of(3.0F))
    };
    assertThat(shouldRead(lessThan(floatPrice, 1.0F), floatShredding, floats)).isFalse();
    assertThat(shouldRead(greaterThan(floatPrice, 3.0F), floatShredding, floats)).isFalse();
    assertThat(shouldRead(equal(floatPrice, 2.0F), floatShredding, floats)).isTrue();
    assertThat(shouldRead(isNaN(floatPrice), floatShredding, floats)).isTrue();

    // NaN is handled like in a regular float or double column
    VariantValue[] floatsWithNaN = {
      price(Variants.of(1.0F)), price(Variants.of(Float.NaN)), price(Variants.of(3.0F))
    };
    assertThat(shouldRead(equal(floatPrice, 99.0F), floatShredding, floatsWithNaN)).isFalse();
    assertThat(shouldRead(equal(floatPrice, 3.0F), floatShredding, floatsWithNaN)).isTrue();
    assertThat(shouldRead(isNaN(floatPrice), floatShredding, floatsWithNaN)).isTrue();

    UnboundTerm<Double> doublePrice = extract("var", "$.price", "double");
    VariantShreddingFunction doubleShredding = shredAs(price(Variants.of(0.0D)));
    VariantValue[] doublesWithNaN = {
      price(Variants.of(1.0D)), price(Variants.of(Double.NaN)), price(Variants.of(3.0D))
    };
    assertThat(shouldRead(equal(doublePrice, 99.0D), doubleShredding, doublesWithNaN)).isFalse();
    assertThat(shouldRead(equal(doublePrice, 1.0D), doubleShredding, doublesWithNaN)).isTrue();
    assertThat(shouldRead(isNaN(doublePrice), doubleShredding, doublesWithNaN)).isTrue();

    VariantValue[] onlyNaN = {price(Variants.of(Double.NaN)), price(Variants.of(Double.NaN))};
    assertThat(shouldRead(isNaN(doublePrice), doubleShredding, onlyNaN)).isTrue();
  }

  @Test
  void testStringComparisons() throws IOException {
    VariantShreddingFunction shredding = shredAs(name(Variants.of("x")));
    VariantValue[] rows = {
      name(Variants.of("alice")), name(Variants.of("bob")), name(Variants.of("charlie"))
    };

    assertThat(shouldRead(lessThan(NAME, "alice"), shredding, rows)).isFalse();
    assertThat(shouldRead(greaterThan(NAME, "charlie"), shredding, rows)).isFalse();
    assertThat(shouldRead(equal(NAME, "david"), shredding, rows)).isFalse();
    assertThat(shouldRead(equal(NAME, "aardvark"), shredding, rows)).isFalse();
    assertThat(shouldRead(equal(NAME, "bob"), shredding, rows)).isTrue();
    assertThat(shouldRead(greaterThan(NAME, "alice"), shredding, rows)).isTrue();
  }

  @Test
  void testStartsWith() throws IOException {
    VariantShreddingFunction shredding = shredAs(name(Variants.of("x")));
    VariantValue[] rows = {name(Variants.of("apple")), name(Variants.of("apricot"))};

    assertThat(shouldRead(startsWith(NAME, "b"), shredding, rows)).isFalse();
    assertThat(shouldRead(startsWith(NAME, "aa"), shredding, rows)).isFalse();
    assertThat(shouldRead(startsWith(NAME, "ap"), shredding, rows)).isTrue();
    assertThat(shouldRead(startsWith(NAME, "apr"), shredding, rows)).isTrue();
    assertThat(shouldRead(notStartsWith(NAME, "ap"), shredding, rows)).isFalse();
    assertThat(shouldRead(notStartsWith(NAME, "apr"), shredding, rows)).isTrue();
  }

  @Test
  void testUUID() throws IOException {
    UnboundTerm<UUID> uuid = extract("var", "$.tag", "uuid");
    VariantShreddingFunction shredding = shredAs(object("tag", Variants.ofUUID(UUID_ZERO)));
    VariantValue[] rows = {
      object("tag", Variants.ofUUID(UUID_LOW)),
      object("tag", Variants.ofUUID(UUID_MID)),
      object("tag", Variants.ofUUID(UUID_HIGH))
    };

    assertThat(shouldRead(equal(uuid, UUID_ZERO), shredding, rows)).isFalse();
    assertThat(shouldRead(equal(uuid, UUID_ABOVE_HIGH), shredding, rows)).isFalse();
    assertThat(shouldRead(equal(uuid, UUID_MID), shredding, rows)).isTrue();
    assertThat(shouldRead(in(uuid, UUID_ZERO, UUID_ABOVE_HIGH), shredding, rows)).isFalse();
    assertThat(shouldRead(in(uuid, UUID_ZERO, UUID_LOW), shredding, rows)).isTrue();
    assertThat(shouldRead(not(equal(uuid, UUID_MID)), shredding, rows)).isTrue();
  }

  @Test
  void testWideningCasts() throws IOException {
    VariantValue[] bytes = {price(Variants.of((byte) 10)), price(Variants.of((byte) 12))};
    VariantShreddingFunction int8 = shredAs(price(Variants.of((byte) 0)));
    assertThat(shouldRead(greaterThan(PRICE, 20), int8, bytes)).isFalse();
    assertThat(shouldRead(equal(PRICE, 11), int8, bytes)).isTrue();
    assertThat(shouldRead(lessThan(PRICE_LONG, 5L), int8, bytes)).isFalse();

    VariantValue[] shorts = {price(Variants.of((short) 10)), price(Variants.of((short) 12))};
    VariantShreddingFunction int16 = shredAs(price(Variants.of((short) 0)));
    assertThat(shouldRead(greaterThan(PRICE, 20), int16, shorts)).isFalse();
    assertThat(shouldRead(equal(PRICE, 11), int16, shorts)).isTrue();

    VariantShreddingFunction int32 = shredAs(price(Variants.of(0)));
    assertThat(shouldRead(greaterThan(PRICE_LONG, 100L), int32, prices(10, 12))).isFalse();
    assertThat(shouldRead(equal(PRICE_LONG, 11L), int32, prices(10, 12))).isTrue();

    UnboundTerm<Double> doublePrice = extract("var", "$.price", "double");
    VariantShreddingFunction floats = shredAs(price(Variants.of(0.0F)));
    VariantValue[] floatRows = {price(Variants.of(1.5F)), price(Variants.of(2.5F))};
    assertThat(shouldRead(greaterThan(doublePrice, 5.0D), floats, floatRows)).isFalse();
    assertThat(shouldRead(equal(doublePrice, 2.5D), floats, floatRows)).isTrue();
  }

  @Test
  void testTypeMismatch() throws IOException {
    // INT64 values are not cast to int
    VariantShreddingFunction int64 = shredAs(price(Variants.of(0L)));
    VariantValue[] longs = {price(Variants.of(10L)), price(Variants.of(12L))};
    assertThat(shouldRead(greaterThan(PRICE, 100), int64, longs)).isTrue();
    assertThat(shouldRead(isNull(PRICE), int64, longs)).isTrue();

    // int32 values are not cast to string or date
    VariantShreddingFunction int32 = shredAs(price(Variants.of(0)));
    UnboundTerm<String> priceString = extract("var", "$.price", "string");
    assertThat(shouldRead(equal(priceString, "x"), int32, prices(10, 12))).isTrue();
    assertThat(shouldRead(isNull(priceString), int32, prices(10, 12))).isTrue();
    UnboundTerm<Integer> priceDate = extract("var", "$.price", "date");
    assertThat(shouldRead(greaterThan(priceDate, 100), int32, prices(10, 12))).isTrue();

    // long values are not cast to double
    UnboundTerm<Double> priceDouble = extract("var", "$.price", "double");
    assertThat(shouldRead(greaterThan(priceDouble, 100.0D), int64, longs)).isTrue();
  }

  @Test
  void testDecimalScale() throws IOException {
    VariantShreddingFunction shredding = shredAs(price(Variants.of(new BigDecimal("0.00"))));
    VariantValue[] rows = {
      price(Variants.of(new BigDecimal("1.25"))), price(Variants.of(new BigDecimal("2.50")))
    };

    UnboundTerm<BigDecimal> sameScale = extract("var", "$.price", "decimal(9,2)");
    assertThat(shouldRead(greaterThan(sameScale, new BigDecimal("3.00")), shredding, rows))
        .isFalse();
    assertThat(shouldRead(equal(sameScale, new BigDecimal("1.25")), shredding, rows)).isTrue();

    // castTo returns null when the scale differs, so the metrics cannot be used
    UnboundTerm<BigDecimal> otherScale = extract("var", "$.price", "decimal(10,0)");
    assertThat(shouldRead(greaterThan(otherScale, new BigDecimal("100")), shredding, rows))
        .isTrue();
    assertThat(shouldRead(isNull(otherScale), shredding, rows)).isTrue();
  }

  @Test
  void testDateAndTimestampConversions() throws IOException {
    int day = 19000;
    long micros = DateTimeUtil.microsFromTimestamp(DateTimeUtil.dateFromDays(day).atStartOfDay());

    // date values are not compared with a timestamp predicate
    VariantShreddingFunction dates = shredAs(price(Variants.ofDate(0)));
    VariantValue[] dateRows = {price(Variants.ofDate(day)), price(Variants.ofDate(day + 1))};
    UnboundTerm<Long> asTimestamp = extract("var", "$.price", "timestamp");
    assertThat(shouldRead(lessThan(asTimestamp, 0L), dates, dateRows)).isTrue();
    UnboundTerm<Integer> asDate = extract("var", "$.price", "date");
    assertThat(shouldRead(lessThan(asDate, day), dates, dateRows)).isFalse();

    // timestamp values are not compared with a date predicate
    VariantShreddingFunction timestamps = shredAs(price(Variants.ofTimestampntz(0L)));
    VariantValue[] timestampRows = {price(Variants.ofTimestampntz(micros))};
    assertThat(shouldRead(lessThan(asDate, 0), timestamps, timestampRows)).isTrue();
    assertThat(shouldRead(lessThan(asTimestamp, micros), timestamps, timestampRows)).isFalse();
  }

  @Test
  void testPathNotShredded() throws IOException {
    VariantShreddingFunction shredding = shredAs(price(Variants.of(0)));
    assertThat(shouldRead(equal(NAME, "foo"), shredding, prices(10, 11))).isTrue();
    assertThat(shouldRead(isNull(NAME), shredding, prices(10, 11))).isTrue();

    // $.price.age has an int on the path instead of an object
    UnboundTerm<Integer> belowPrimitive = extract("var", "$.price.age", "int");
    assertThat(shouldRead(equal(belowPrimitive, 5), shredding, prices(10, 11))).isTrue();

    // the path points to an object, not a primitive
    UnboundTerm<Integer> object = extract("var", "$.user", "int");
    VariantShreddingFunction userShredding = shredAs(user("age", Variants.of(0)));
    assertThat(shouldRead(equal(object, 5), userShredding, user("age", Variants.of(1)))).isTrue();
  }

  @Test
  void testVariantNotShredded() throws IOException {
    VariantShreddingFunction noShredding = (id, name) -> null;
    assertThat(shouldRead(greaterThan(PRICE, 100), noShredding, prices(10, 11))).isTrue();
    assertThat(shouldRead(isNull(PRICE), noShredding, prices(10, 11))).isTrue();
  }

  @Test
  void testVariantColumnNotInFile() throws IOException {
    Schema readSchema =
        new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "var", Types.VariantType.get()),
            Types.NestedField.optional(3, "other", Types.VariantType.get()));
    UnboundTerm<Integer> otherPrice = extract("other", "$.price", "int");
    VariantShreddingFunction shredding = shredAs(price(Variants.of(0)));

    assertThat(shouldRead(readSchema, greaterThan(otherPrice, 100), shredding, prices(10, 11)))
        .isTrue();
    assertThat(shouldRead(readSchema, greaterThan(PRICE, 100), shredding, prices(10, 11)))
        .isFalse();
  }

  private static VariantValue[] prices(int... prices) {
    VariantValue[] values = new VariantValue[prices.length];
    for (int i = 0; i < prices.length; i += 1) {
      values[i] = price(Variants.of(prices[i]));
    }

    return values;
  }

  private static VariantValue price(VariantValue value) {
    return object("price", value);
  }

  private static VariantValue name(VariantValue value) {
    return object("name", value);
  }

  private static VariantValue user(String field, VariantValue value) {
    return object("user", object(field, value));
  }

  private static VariantValue object(Object... namesAndValues) {
    ShreddedObject object = Variants.object(METADATA);
    for (int i = 0; i < namesAndValues.length; i += 2) {
      object.put((String) namesAndValues[i], (VariantValue) namesAndValues[i + 1]);
    }

    return object;
  }

  private static VariantShreddingFunction shredAs(VariantValue example) {
    return (id, name) -> ParquetVariantUtil.toParquetSchema(example);
  }

  private static boolean shouldRead(
      Expression expr, VariantShreddingFunction shredding, VariantValue... values)
      throws IOException {
    return shouldRead(SCHEMA, expr, shredding, values);
  }

  /** Writes one row group with the values and evaluates the filter on it. */
  private static boolean shouldRead(
      Schema readSchema,
      Expression expr,
      VariantShreddingFunction shredding,
      VariantValue... values)
      throws IOException {
    OutputFile out = new InMemoryOutputFile();
    GenericRecord record = GenericRecord.create(SCHEMA);
    FileAppender<Record> writer =
        Parquet.write(out)
            .schema(SCHEMA)
            .variantShreddingFunc(shredding)
            .createWriterFunc(fileSchema -> InternalWriter.create(SCHEMA.asStruct(), fileSchema))
            .build();

    try (writer) {
      for (int i = 0; i < values.length; i += 1) {
        record.setField("id", (long) i);
        record.setField("var", Variant.of(METADATA, values[i]));
        writer.add(record);
      }
    }

    try (ParquetFileReader reader = ParquetFileReader.open(ParquetIO.file(out.toInputFile()))) {
      BlockMetaData rowGroup = reader.getRowGroups().get(0);
      MessageType fileSchema = reader.getFileMetaData().getSchema();
      return new ParquetMetricsRowGroupFilter(readSchema, expr, true)
          .shouldRead(fileSchema, rowGroup);
    }
  }
}
