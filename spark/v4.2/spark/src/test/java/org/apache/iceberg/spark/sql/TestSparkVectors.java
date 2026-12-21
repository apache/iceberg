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
package org.apache.iceberg.spark.sql;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.spark.SparkCatalog;
import org.apache.iceberg.spark.TestBase;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.VectorType.ElementType;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

public class TestSparkVectors extends TestBase {
  private static final String CATALOG = "vec";
  // format v4 requires table locations to be absolute URIs, so the warehouse has a file: scheme
  private static final String WAREHOUSE =
      new File(System.getProperty("java.io.tmpdir"), "iceberg_spark_vector_warehouse")
          .toURI()
          .toString();

  private static HadoopCatalog icebergCatalog;

  @BeforeAll
  public static void setupCatalog() {
    // a Hadoop catalog avoids Hive schema conversion, which has no vector type
    spark.conf().set("spark.sql.catalog." + CATALOG, SparkCatalog.class.getName());
    spark.conf().set("spark.sql.catalog." + CATALOG + ".type", "hadoop");
    spark.conf().set("spark.sql.catalog." + CATALOG + ".warehouse", WAREHOUSE);
    spark.conf().set("spark.sql.catalog." + CATALOG + ".cache-enabled", "false");
    icebergCatalog = new HadoopCatalog(spark.sessionState().newHadoopConf(), WAREHOUSE);
  }

  @AfterEach
  public void dropTables() {
    Namespace db = Namespace.of("db");
    if (icebergCatalog.namespaceExists(db)) {
      // purge cannot read v4 root manifests yet; the Hadoop catalog removes the table directory
      icebergCatalog.listTables(db).forEach(table -> icebergCatalog.dropTable(table, false));
    }
  }

  /** Spark SQL cannot declare a vector column, so tables are created through the Iceberg API. */
  private static String createTable(String name, ElementType elementType, int dimension) {
    Schema schema =
        new Schema(
            required(1, "id", Types.LongType.get()),
            optional(2, "v", Types.VectorType.of(elementType, dimension)));
    icebergCatalog.createTable(
        TableIdentifier.of("db", name),
        schema,
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "4"));
    return CATALOG + ".db." + name;
  }

  private static void setVectorization(String name, boolean enabled) {
    Table table = icebergCatalog.loadTable(TableIdentifier.of("db", name));
    table
        .updateProperties()
        .set(TableProperties.PARQUET_VECTORIZATION_ENABLED, Boolean.toString(enabled))
        .commit();
  }

  /** SQL literals for 3 values that are exact in every element type, including float16. */
  private static String literal(ElementType elementType, int seed) {
    switch (elementType) {
      case INT8:
        return String.format(Locale.ROOT, "array(%dY, %dY, 100Y)", seed, -seed);
      case INT16:
        return String.format(Locale.ROOT, "array(%dS, %dS, 30000S)", seed, -seed);
      case INT32:
        return String.format(Locale.ROOT, "array(%d, %d, 2000000000)", seed, -seed);
      case INT64:
        return String.format(Locale.ROOT, "array(%dL, %dL, 9000000000000L)", seed, -seed);
      case FLOAT16:
      case FLOAT32:
        return String.format(Locale.ROOT, "array(%d.5F, -%d.25F, 0.0F)", seed, seed);
      case FLOAT64:
        return String.format(Locale.ROOT, "array(%d.5D, -%d.25D, 1.0E300D)", seed, seed);
      default:
        throw new IllegalStateException("Unexpected element type: " + elementType);
    }
  }

  @ParameterizedTest
  @EnumSource(ElementType.class)
  public void testRoundTrip(ElementType elementType) {
    String table = createTable("rt_" + elementType.toString(), elementType, 3);
    sql(
        "INSERT INTO %s VALUES (1, %s), (2, NULL), (3, %s)",
        table, literal(elementType, 1), literal(elementType, 3));

    // the same values written back by Spark itself are the expected result
    List<Object[]> expected =
        sql(
            "SELECT 1L, %s UNION ALL SELECT 2L, NULL UNION ALL SELECT 3L, %s",
            literal(elementType, 1), literal(elementType, 3));
    assertEquals(
        "Vectors should round-trip through Spark",
        expected,
        sql("SELECT id, v FROM %s ORDER BY id", table));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testVectorizationFallsBackToRowReader(boolean vectorized) {
    String name = "vectorized_" + vectorized;
    String table = createTable(name, ElementType.FLOAT32, 3);
    setVectorization(name, vectorized);
    sql("INSERT INTO %s VALUES (1, %s)", table, literal(ElementType.FLOAT32, 1));

    assertEquals(
        "Vector columns are read with the row reader even when vectorization is enabled",
        ImmutableList.of(row(1L, ImmutableList.of(1.5f, -1.25f, 0.0f))),
        sql("SELECT id, v FROM %s", table));
  }

  @Test
  public void testRejectsWrongDimension() {
    String table = createTable("bad_dimension", ElementType.FLOAT32, 3);

    assertThatThrownBy(() -> sql("INSERT INTO %s VALUES (1, array(1.0F, 2.0F))", table))
        .hasStackTraceContaining("Invalid vector: expected 3 elements but got 2");
  }

  @Test
  public void testRejectsNullElement() {
    String table = createTable("bad_null", ElementType.FLOAT32, 3);

    assertThatThrownBy(
            () -> sql("INSERT INTO %s VALUES (1, array(1.0F, CAST(NULL AS FLOAT), 3.0F))", table))
        // the Spark type of a vector does not allow null elements, so Spark rejects the row itself
        .hasStackTraceContaining("NULL value appeared in non-nullable field");
  }

  @Test
  public void testRejectsNonFiniteAndFloat16Overflow() {
    String table = createTable("bad_float32", ElementType.FLOAT32, 3);
    assertThatThrownBy(
            () -> sql("INSERT INTO %s VALUES (1, array(1.0F, float('NaN'), 3.0F))", table))
        .hasStackTraceContaining("Invalid float32 vector element: NaN");

    String half = createTable("bad_float16", ElementType.FLOAT16, 3);
    // 70000 is a valid float but larger than the largest float16 (65504)
    assertThatThrownBy(() -> sql("INSERT INTO %s VALUES (1, array(1.0F, 70000.0F, 3.0F))", half))
        .hasStackTraceContaining("Invalid float16 vector element: 70000.0");
  }

  @Test
  public void testExactTopKCosineSearch() {
    int dimension = 64;
    int rows = 2000;
    float[][] data = unitVectors(rows, dimension, 7);
    float[][] queries = unitVectors(5, dimension, 11);

    String fp32 = createTable("search_fp32", ElementType.FLOAT32, dimension);
    String fp16 = createTable("search_fp16", ElementType.FLOAT16, dimension);
    append(fp32, data);
    append(fp16, data);

    double recall = 0;
    for (float[] query : queries) {
      List<Long> exact = topK(fp32, query, 10);
      assertThat(exact)
          .as("SQL top-k over float32 matches a brute force in Java")
          .isEqualTo(bruteForceTopK(data, query, 10));
      Set<Long> half = new HashSet<>(topK(fp16, query, 10));
      recall += exact.stream().filter(half::contains).count() / 10.0;
    }

    recall /= queries.length;
    System.out.printf(
        Locale.ROOT, "float16 recall@10 over %d queries: %.3f%n", queries.length, recall);
    assertThat(recall).as("float16 recall@10").isGreaterThanOrEqualTo(0.8);
  }

  private static void append(String table, float[][] data) {
    StructType schema =
        new StructType()
            .add("id", DataTypes.LongType, false)
            .add("v", DataTypes.createArrayType(DataTypes.FloatType, false), true);
    List<Row> rows = new ArrayList<>(data.length);
    for (int id = 0; id < data.length; id += 1) {
      rows.add(RowFactory.create((long) id, toList(data[id])));
    }

    Dataset<Row> df = spark.createDataFrame(rows, schema);
    try {
      df.writeTo(table).append();
    } catch (Exception e) {
      throw new RuntimeException("Failed to append to " + table, e);
    }
  }

  /** Exact top-k by cosine similarity, written in plain Spark SQL. */
  private List<Long> topK(String table, float[] query, int limit) {
    String q =
        "array(" + toList(query).stream().map(x -> x + "F").collect(Collectors.joining(", ")) + ")";
    String dot =
        "aggregate(zip_with(v, %1$s, (a, b) -> CAST(a AS DOUBLE) * b), 0D, (s, x) -> s + x)";
    String norm = "sqrt(aggregate(v, 0D, (s, x) -> s + CAST(x AS DOUBLE) * x))";
    String cosine = String.format(Locale.ROOT, "(" + dot + ") / " + norm, q);
    return sql("SELECT id FROM %s ORDER BY %s DESC, id LIMIT %d", table, cosine, limit).stream()
        .map(row -> (Long) row[0])
        .collect(Collectors.toList());
  }

  private static List<Long> bruteForceTopK(float[][] data, float[] query, int limit) {
    List<Integer> ids = new ArrayList<>();
    for (int id = 0; id < data.length; id += 1) {
      ids.add(id);
    }

    // highest similarity first, ties broken by id like the SQL query
    ids.sort(
        (a, b) -> {
          int byScore = Double.compare(cosine(data[b], query), cosine(data[a], query));
          return byScore != 0 ? byScore : Integer.compare(a, b);
        });
    return ids.subList(0, limit).stream().map(Integer::longValue).collect(Collectors.toList());
  }

  private static double cosine(float[] vector, float[] query) {
    double dot = 0;
    double norm = 0;
    for (int i = 0; i < vector.length; i += 1) {
      dot += (double) vector[i] * query[i];
      norm += (double) vector[i] * vector[i];
    }

    return dot / Math.sqrt(norm);
  }

  private static float[][] unitVectors(int rows, int dimension, long seed) {
    Random random = new Random(seed);
    float[][] data = new float[rows][dimension];
    for (float[] vector : data) {
      double norm = 0;
      for (int i = 0; i < dimension; i += 1) {
        vector[i] = (float) random.nextGaussian();
        norm += vector[i] * vector[i];
      }

      for (int i = 0; i < dimension; i += 1) {
        vector[i] = (float) (vector[i] / Math.sqrt(norm));
      }
    }

    return data;
  }

  private static List<Float> toList(float[] values) {
    List<Float> list = new ArrayList<>(values.length);
    for (float value : values) {
      list.add(value);
    }

    return list;
  }
}
