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
package org.apache.iceberg.flink.source;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.apache.flink.table.api.SqlParserException;
import org.apache.flink.types.Row;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.junit.jupiter.api.Test;

public class TestFlinkTableSource extends TableSourceTestBase {

  @Test
  public void testLimitPushDown() {

    assertThatThrownBy(() -> sql("SELECT * FROM %s LIMIT -1", TABLE_NAME))
        .isInstanceOf(SqlParserException.class)
        .hasMessageStartingWith("SQL parse failed.");

    assertThat(sql("SELECT * FROM %s LIMIT 0", TABLE_NAME)).isEmpty();

    String sqlLimitExceed = String.format("SELECT * FROM %s LIMIT 4", TABLE_NAME);
    List<Row> resultExceed = sql(sqlLimitExceed);
    assertThat(resultExceed).hasSize(3);
    List<Row> expectedList =
        Lists.newArrayList(Row.of(1, "iceberg", 10.0), Row.of(2, "b", 20.0), Row.of(3, null, 30.0));
    assertSameElements(expectedList, resultExceed);

    String querySql = String.format("SELECT * FROM %s LIMIT 1", TABLE_NAME);
    String explain = getTableEnv().explainSql(querySql);
    String expectedExplain = "limit=[1]";
    assertThat(explain).as("Explain should contain LimitPushDown").contains(expectedExplain);
    List<Row> result = sql(querySql);
    assertThat(result).hasSize(1);
    assertThat(result).containsAnyElementsOf(expectedList);

    String sqlMixed = String.format("SELECT * FROM %s WHERE id = 1 LIMIT 2", TABLE_NAME);
    List<Row> mixedResult = sql(sqlMixed);
    assertThat(mixedResult).hasSize(1).first().isEqualTo(Row.of(1, "iceberg", 10.0));
  }

  @Test
  public void testNoFilterPushDown() {
    String sql = String.format("SELECT * FROM %s ", TABLE_NAME);
    List<Row> result = sql(sql);
    List<Row> expectedRecords =
        Lists.newArrayList(Row.of(1, "iceberg", 10.0), Row.of(2, "b", 20.0), Row.of(3, null, 30.0));
    assertSameElements(expectedRecords, result);
    assertThat(lastScanEvent.filter())
        .as("Should not push down a filter")
        .isEqualTo(Expressions.alwaysTrue());
  }

  @Test
  public void testFilterPushDownEqual() {
    String sqlLiteralRight = String.format("SELECT * FROM %s WHERE id = 1 ", TABLE_NAME);
    String expectedFilter = "ref(name=\"id\") == 1";

    List<Row> result = sql(sqlLiteralRight);
    assertThat(result).hasSize(1).first().isEqualTo(Row.of(1, "iceberg", 10.0));
    assertThat(scanEventCount).isEqualTo(1);
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expectedFilter);
  }

  @Test
  public void testFilterPushDownEqualNull() {
    String sqlEqualNull = String.format("SELECT * FROM %s WHERE data = NULL ", TABLE_NAME);

    List<Row> result = sql(sqlEqualNull);
    assertThat(result).isEmpty();
    assertThat(lastScanEvent).as("Should not push down a filter").isNull();
  }

  @Test
  public void testFilterPushDownEqualLiteralOnLeft() {
    String sqlLiteralLeft = String.format("SELECT * FROM %s WHERE 1 = id ", TABLE_NAME);
    String expectedFilter = "ref(name=\"id\") == 1";

    List<Row> resultLeft = sql(sqlLiteralLeft);
    assertThat(resultLeft).hasSize(1).first().isEqualTo(Row.of(1, "iceberg", 10.0));
    assertThat(scanEventCount).isEqualTo(1);
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expectedFilter);
  }

  @Test
  public void testFilterPushDownNoEqual() {
    String sqlNE = String.format("SELECT * FROM %s WHERE id <> 1 ", TABLE_NAME);
    String expectedFilter = "ref(name=\"id\") != 1";

    List<Row> resultNE = sql(sqlNE);
    assertThat(resultNE).hasSize(2);

    List<Row> expectedNE = Lists.newArrayList(Row.of(2, "b", 20.0), Row.of(3, null, 30.0));
    assertSameElements(expectedNE, resultNE);
    assertThat(scanEventCount).isEqualTo(1);
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expectedFilter);
  }

  @Test
  public void testFilterPushDownNoEqualNull() {
    String sqlNotEqualNull = String.format("SELECT * FROM %s WHERE data <> NULL ", TABLE_NAME);

    List<Row> resultNE = sql(sqlNotEqualNull);
    assertThat(resultNE).isEmpty();
    assertThat(lastScanEvent).as("Should not push down a filter").isNull();
  }

  @Test
  public void testFilterPushDownAnd() {
    String sqlAnd =
        String.format("SELECT * FROM %s WHERE id = 1 AND data = 'iceberg' ", TABLE_NAME);

    List<Row> resultAnd = sql(sqlAnd);
    assertThat(resultAnd).hasSize(1).first().isEqualTo(Row.of(1, "iceberg", 10.0));
    assertThat(scanEventCount).isEqualTo(1);
    String expected = "(ref(name=\"id\") == 1 and ref(name=\"data\") == \"iceberg\")";
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expected);
  }

  @Test
  public void testFilterPushDownOr() {
    String sqlOr = String.format("SELECT * FROM %s WHERE id = 1 OR data = 'b' ", TABLE_NAME);
    String expectedFilter = "(ref(name=\"id\") == 1 or ref(name=\"data\") == \"b\")";

    List<Row> resultOr = sql(sqlOr);
    assertThat(resultOr).hasSize(2);

    List<Row> expectedOR = Lists.newArrayList(Row.of(1, "iceberg", 10.0), Row.of(2, "b", 20.0));
    assertSameElements(expectedOR, resultOr);

    assertThat(scanEventCount).isEqualTo(1);
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expectedFilter);
  }

  @Test
  public void testFilterPushDownGreaterThan() {
    String sqlGT = String.format("SELECT * FROM %s WHERE id > 1 ", TABLE_NAME);
    String expectedFilter = "ref(name=\"id\") > 1";

    List<Row> resultGT = sql(sqlGT);
    assertThat(resultGT).hasSize(2);

    List<Row> expectedGT = Lists.newArrayList(Row.of(2, "b", 20.0), Row.of(3, null, 30.0));
    assertSameElements(expectedGT, resultGT);

    assertThat(scanEventCount).isEqualTo(1);
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expectedFilter);
  }

  @Test
  public void testFilterPushDownGreaterThanNull() {
    String sqlGT = String.format("SELECT * FROM %s WHERE data > null ", TABLE_NAME);

    List<Row> resultGT = sql(sqlGT);
    assertThat(resultGT).isEmpty();
    assertThat(lastScanEvent).as("Should not push down a filter").isNull();
  }

  @Test
  public void testFilterPushDownGreaterThanLiteralOnLeft() {
    String sqlGT = String.format("SELECT * FROM %s WHERE 3 > id ", TABLE_NAME);
    String expectedFilter = "ref(name=\"id\") < 3";

    List<Row> resultGT = sql(sqlGT);
    assertThat(resultGT).hasSize(2);

    List<Row> expectedGT = Lists.newArrayList(Row.of(1, "iceberg", 10.0), Row.of(2, "b", 20.0));
    assertSameElements(expectedGT, resultGT);

    assertThat(scanEventCount).isEqualTo(1);
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expectedFilter);
  }

  @Test
  public void testFilterPushDownGreaterThanEqual() {
    String sqlGTE = String.format("SELECT * FROM %s WHERE id >= 2 ", TABLE_NAME);
    String expectedFilter = "ref(name=\"id\") >= 2";

    List<Row> resultGTE = sql(sqlGTE);
    assertThat(resultGTE).hasSize(2);

    List<Row> expectedGTE = Lists.newArrayList(Row.of(2, "b", 20.0), Row.of(3, null, 30.0));
    assertSameElements(expectedGTE, resultGTE);

    assertThat(scanEventCount).isEqualTo(1);
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expectedFilter);
  }

  @Test
  public void testFilterPushDownGreaterThanEqualNull() {
    String sqlGTE = String.format("SELECT * FROM %s WHERE data >= null ", TABLE_NAME);

    List<Row> resultGT = sql(sqlGTE);
    assertThat(resultGT).isEmpty();
    assertThat(lastScanEvent).as("Should not push down a filter").isNull();
  }

  @Test
  public void testFilterPushDownGreaterThanEqualLiteralOnLeft() {
    String sqlGTE = String.format("SELECT * FROM %s WHERE 2 >= id ", TABLE_NAME);
    String expectedFilter = "ref(name=\"id\") <= 2";

    List<Row> resultGTE = sql(sqlGTE);
    assertThat(resultGTE).hasSize(2);

    List<Row> expectedGTE = Lists.newArrayList(Row.of(1, "iceberg", 10.0), Row.of(2, "b", 20.0));
    assertSameElements(expectedGTE, resultGTE);

    assertThat(scanEventCount).isEqualTo(1);
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expectedFilter);
  }

  @Test
  public void testFilterPushDownLessThan() {
    String sqlLT = String.format("SELECT * FROM %s WHERE id < 2 ", TABLE_NAME);
    String expectedFilter = "ref(name=\"id\") < 2";

    List<Row> resultLT = sql(sqlLT);
    assertThat(resultLT).hasSize(1).first().isEqualTo(Row.of(1, "iceberg", 10.0));

    assertThat(scanEventCount).isEqualTo(1);
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expectedFilter);
  }

  @Test
  public void testFilterPushDownLessThanNull() {
    String sqlLT = String.format("SELECT * FROM %s WHERE data < null ", TABLE_NAME);

    List<Row> resultGT = sql(sqlLT);
    assertThat(resultGT).isEmpty();
    assertThat(lastScanEvent).as("Should not push down a filter").isNull();
  }

  @Test
  public void testFilterPushDownLessThanLiteralOnLeft() {
    String sqlLT = String.format("SELECT * FROM %s WHERE 2 < id ", TABLE_NAME);
    String expectedFilter = "ref(name=\"id\") > 2";

    List<Row> resultLT = sql(sqlLT);
    assertThat(resultLT).hasSize(1).first().isEqualTo(Row.of(3, null, 30.0));

    assertThat(scanEventCount).isEqualTo(1);
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expectedFilter);
  }

  @Test
  public void testFilterPushDownLessThanEqual() {
    String sqlLTE = String.format("SELECT * FROM %s WHERE id <= 1 ", TABLE_NAME);
    String expectedFilter = "ref(name=\"id\") <= 1";

    List<Row> resultLTE = sql(sqlLTE);
    assertThat(resultLTE).hasSize(1).first().isEqualTo(Row.of(1, "iceberg", 10.0));

    assertThat(scanEventCount).isEqualTo(1);
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expectedFilter);
  }

  @Test
  public void testFilterPushDownLessThanEqualNull() {
    String sqlLTE = String.format("SELECT * FROM %s WHERE data <= null ", TABLE_NAME);

    List<Row> resultGT = sql(sqlLTE);
    assertThat(resultGT).isEmpty();
    assertThat(lastScanEvent).as("Should not push down a filter").isNull();
  }

  @Test
  public void testFilterPushDownLessThanEqualLiteralOnLeft() {
    String sqlLTE = String.format("SELECT * FROM %s WHERE 3 <= id  ", TABLE_NAME);
    String expectedFilter = "ref(name=\"id\") >= 3";

    List<Row> resultLTE = sql(sqlLTE);
    assertThat(resultLTE).hasSize(1).first().isEqualTo(Row.of(3, null, 30.0));

    assertThat(scanEventCount).isEqualTo(1);
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expectedFilter);
  }

  @Test
  public void testFilterPushDownIn() {
    String sqlIN = String.format("SELECT * FROM %s WHERE id IN (1,2) ", TABLE_NAME);
    String expectedFilter = "(ref(name=\"id\") == 1 or ref(name=\"id\") == 2)";
    List<Row> resultIN = sql(sqlIN);
    assertThat(resultIN).hasSize(2);

    List<Row> expectedIN = Lists.newArrayList(Row.of(1, "iceberg", 10.0), Row.of(2, "b", 20.0));
    assertSameElements(expectedIN, resultIN);
    assertThat(scanEventCount).isEqualTo(1);
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expectedFilter);
  }

  @Test
  public void testFilterPushDownInNull() {
    String sqlInNull =
        String.format("SELECT * FROM %s WHERE data IN ('iceberg',NULL) ", TABLE_NAME);

    List<Row> result = sql(sqlInNull);
    assertThat(result).hasSize(1).first().isEqualTo(Row.of(1, "iceberg", 10.0));

    // In SQL, null check can only be done as IS NULL or IS NOT NULL, so it's correct to ignore it
    // and push the rest down.
    String expectedScan = "ref(name=\"data\") == \"iceberg\"";
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expectedScan);
  }

  @Test
  public void testFilterPushDownNotIn() {
    String sqlNotIn = String.format("SELECT * FROM %s WHERE id NOT IN (3,2) ", TABLE_NAME);

    List<Row> resultNotIn = sql(sqlNotIn);
    assertThat(resultNotIn).hasSize(1).first().isEqualTo(Row.of(1, "iceberg", 10.0));
    assertThat(scanEventCount).isEqualTo(1);
    String expectedScan = "(ref(name=\"id\") != 2 and ref(name=\"id\") != 3)";
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expectedScan);
  }

  @Test
  public void testFilterPushDownNotInNull() {
    String sqlNotInNull = String.format("SELECT * FROM %s WHERE id NOT IN (1,2,NULL) ", TABLE_NAME);
    List<Row> resultGT = sql(sqlNotInNull);
    assertThat(resultGT).isEmpty();
    assertThat(lastScanEvent)
        .as(
            "As the predicate pushdown filter out all rows, Flink did not create scan plan, so it doesn't publish any ScanEvent.")
        .isNull();
  }

  @Test
  public void testFilterPushDownIsNotNull() {
    String sqlNotNull = String.format("SELECT * FROM %s WHERE data IS NOT NULL", TABLE_NAME);
    String expectedFilter = "not_null(ref(name=\"data\"))";

    List<Row> resultNotNull = sql(sqlNotNull);
    assertThat(resultNotNull).hasSize(2);

    List<Row> expected = Lists.newArrayList(Row.of(1, "iceberg", 10.0), Row.of(2, "b", 20.0));
    assertSameElements(expected, resultNotNull);

    assertThat(scanEventCount).isEqualTo(1);
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expectedFilter);
  }

  @Test
  public void testFilterPushDownIsNull() {
    String sqlNull = String.format("SELECT * FROM %s WHERE data IS  NULL", TABLE_NAME);
    String expectedFilter = "is_null(ref(name=\"data\"))";

    List<Row> resultNull = sql(sqlNull);
    assertThat(resultNull).hasSize(1).first().isEqualTo(Row.of(3, null, 30.0));

    assertThat(scanEventCount).isEqualTo(1);
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expectedFilter);
  }

  @Test
  public void testFilterPushDownNot() {
    String sqlNot = String.format("SELECT * FROM %s WHERE NOT (id = 1 OR id = 2 ) ", TABLE_NAME);

    List<Row> resultNot = sql(sqlNot);
    assertThat(resultNot).hasSize(1).first().isEqualTo(Row.of(3, null, 30.0));

    assertThat(scanEventCount).isEqualTo(1);
    String expectedFilter = "(ref(name=\"id\") != 1 and ref(name=\"id\") != 2)";
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expectedFilter);
  }

  @Test
  public void testFilterPushDownBetween() {
    String sqlBetween = String.format("SELECT * FROM %s WHERE id BETWEEN 1 AND 2 ", TABLE_NAME);

    List<Row> resultBetween = sql(sqlBetween);
    assertThat(resultBetween).hasSize(2);

    List<Row> expectedBetween =
        Lists.newArrayList(Row.of(1, "iceberg", 10.0), Row.of(2, "b", 20.0));
    assertSameElements(expectedBetween, resultBetween);

    assertThat(scanEventCount).isEqualTo(1);
    String expected = "(ref(name=\"id\") >= 1 and ref(name=\"id\") <= 2)";
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expected);
  }

  @Test
  public void testFilterPushDownNotBetween() {
    String sqlNotBetween =
        String.format("SELECT * FROM %s WHERE id  NOT BETWEEN 2 AND 3 ", TABLE_NAME);
    String expectedFilter = "(ref(name=\"id\") < 2 or ref(name=\"id\") > 3)";

    List<Row> resultNotBetween = sql(sqlNotBetween);
    assertThat(resultNotBetween).hasSize(1).first().isEqualTo(Row.of(1, "iceberg", 10.0));

    assertThat(scanEventCount).isEqualTo(1);
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expectedFilter);
  }

  @Test
  public void testFilterPushDownLike() {
    String expectedFilter = "ref(name=\"data\") startsWith \"\"ice\"\"";

    String sqlLike = "SELECT * FROM " + TABLE_NAME + " WHERE data LIKE 'ice%%' ";
    List<Row> resultLike = sql(sqlLike);
    assertThat(resultLike).hasSize(1).first().isEqualTo(Row.of(1, "iceberg", 10.0));
    assertThat(scanEventCount).isEqualTo(1);
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expectedFilter);

    // %% won't match the row with null value
    sqlLike = "SELECT * FROM  " + TABLE_NAME + "  WHERE data LIKE '%%' ";
    resultLike = sql(sqlLike);
    assertThat(resultLike).hasSize(2);
    List<Row> expectedRecords =
        Lists.newArrayList(Row.of(1, "iceberg", 10.0), Row.of(2, "b", 20.0));
    assertSameElements(expectedRecords, resultLike);
    String expectedScan = "not_null(ref(name=\"data\"))";
    assertThat(lastScanEvent.filter())
        .as("Should contain the push down filter")
        .asString()
        .isEqualTo(expectedScan);
  }

  @Test
  public void testFilterNotPushDownLike() {
    Row expectRecord = Row.of(1, "iceberg", 10.0);
    String sqlNoPushDown = "SELECT * FROM " + TABLE_NAME + " WHERE data LIKE '%%i' ";
    List<Row> resultLike = sql(sqlNoPushDown);
    assertThat(resultLike).isEmpty();
    assertThat(lastScanEvent.filter())
        .as("Should not push down a filter")
        .isEqualTo(Expressions.alwaysTrue());

    sqlNoPushDown = "SELECT * FROM " + TABLE_NAME + " WHERE data LIKE '%%i%%' ";
    resultLike = sql(sqlNoPushDown);
    assertThat(resultLike).hasSize(1).first().isEqualTo(expectRecord);
    assertThat(lastScanEvent.filter())
        .as("Should not push down a filter")
        .isEqualTo(Expressions.alwaysTrue());

    sqlNoPushDown = "SELECT * FROM  " + TABLE_NAME + "  WHERE data LIKE '%%ice%%g' ";
    resultLike = sql(sqlNoPushDown);
    assertThat(resultLike).hasSize(1).first().isEqualTo(expectRecord);
    assertThat(lastScanEvent.filter())
        .as("Should not push down a filter")
        .isEqualTo(Expressions.alwaysTrue());

    sqlNoPushDown = "SELECT * FROM  " + TABLE_NAME + "  WHERE data LIKE 'iceber_' ";
    resultLike = sql(sqlNoPushDown);
    assertThat(resultLike).hasSize(1).first().isEqualTo(expectRecord);
    assertThat(lastScanEvent.filter())
        .as("Should not push down a filter")
        .isEqualTo(Expressions.alwaysTrue());

    sqlNoPushDown = "SELECT * FROM  " + TABLE_NAME + "  WHERE data LIKE 'i%%g' ";
    resultLike = sql(sqlNoPushDown);
    assertThat(resultLike).hasSize(1).first().isEqualTo(expectRecord);
    assertThat(lastScanEvent.filter())
        .as("Should not push down a filter")
        .isEqualTo(Expressions.alwaysTrue());
  }

  @Test
  public void testFilterPushDownLikeWithEscape() {
    sql(
        "INSERT INTO %s VALUES "
            + "(4, 'alpha_01_x', 40),"
            + "(5, 'alphaX01_x', 50),"
            + "(6, 'alpha%%01_y', 60),"
            + "(7, 'alpha!01_z', 70)",
        TABLE_NAME);

    // 3-arg LIKE with ESCAPE and no escaped characters in prefix
    List<Row> resultPlain =
        sql("SELECT * FROM %s WHERE data LIKE 'alpha%%' ESCAPE '!'", TABLE_NAME);
    assertThat(resultPlain)
        .containsExactlyInAnyOrder(
            Row.of(4, "alpha_01_x", 40.0),
            Row.of(5, "alphaX01_x", 50.0),
            Row.of(6, "alpha%01_y", 60.0),
            Row.of(7, "alpha!01_z", 70.0));
    assertThat(lastScanEvent.filter())
        .as("Should push down startsWith for 3-arg LIKE without escaped chars")
        .asString()
        .isEqualTo("ref(name=\"data\") startsWith \"\"alpha\"\"");

    // 3-arg LIKE escaping literal '_'
    List<Row> resultEscapedUnderscore =
        sql("SELECT * FROM %s WHERE data LIKE 'alpha!_01%%' ESCAPE '!'", TABLE_NAME);
    assertThat(resultEscapedUnderscore).containsExactly(Row.of(4, "alpha_01_x", 40.0));
    assertThat(lastScanEvent.filter())
        .as("Should push down unescaped prefix with literal '_'")
        .asString()
        .isEqualTo("ref(name=\"data\") startsWith \"\"alpha_01\"\"");

    // 3-arg LIKE escaping literal '%'
    List<Row> resultEscapedPercent =
        sql("SELECT * FROM %s WHERE data LIKE 'alpha!%%01%%' ESCAPE '!'", TABLE_NAME);
    assertThat(resultEscapedPercent).containsExactly(Row.of(6, "alpha%01_y", 60.0));
    assertThat(lastScanEvent.filter())
        .as("Should push down unescaped prefix with literal '%'")
        .asString()
        .isEqualTo("ref(name=\"data\") startsWith \"\"alpha%01\"\"");

    // 3-arg LIKE escaping literal escape char '!'
    List<Row> resultEscapedEscape =
        sql("SELECT * FROM %s WHERE data LIKE 'alpha!!01%%' ESCAPE '!'", TABLE_NAME);
    assertThat(resultEscapedEscape).containsExactly(Row.of(7, "alpha!01_z", 70.0));
    assertThat(lastScanEvent.filter())
        .as("Should push down unescaped prefix with literal escape char")
        .asString()
        .isEqualTo("ref(name=\"data\") startsWith \"\"alpha!01\"\"");

    // 3-arg LIKE where '_' itself is the escape char
    List<Row> resultUnderscoreEscape =
        sql("SELECT * FROM %s WHERE data LIKE 'alpha__01%%' ESCAPE '_'", TABLE_NAME);
    assertThat(resultUnderscoreEscape).containsExactly(Row.of(4, "alpha_01_x", 40.0));
    assertThat(lastScanEvent.filter())
        .as("Should push down unescaped prefix when escape char is '_'")
        .asString()
        .isEqualTo("ref(name=\"data\") startsWith \"\"alpha_01\"\"");

    // NOT LIKE ... ESCAPE should push down negated exact startsWith
    List<Row> resultNotLike =
        sql("SELECT * FROM %s WHERE data NOT LIKE 'alpha!_01%%' ESCAPE '!'", TABLE_NAME);
    assertThat(resultNotLike)
        .containsExactlyInAnyOrder(
            Row.of(1, "iceberg", 10.0),
            Row.of(2, "b", 20.0),
            Row.of(5, "alphaX01_x", 50.0),
            Row.of(6, "alpha%01_y", 60.0),
            Row.of(7, "alpha!01_z", 70.0));
    assertThat(lastScanEvent.filter())
        .as("Should push down negated startsWith for exact NOT LIKE ... ESCAPE")
        .asString()
        .isEqualTo("not(ref(name=\"data\") startsWith \"\"alpha_01\"\")");
  }

  @Test
  public void testFilterNotPushDownLikeWithEscape() {
    sql(
        "INSERT INTO %s VALUES (4, 'alpha_01_x', 40),(5, 'alpha_01', 50),(6, 'alpha%%', 60)",
        TABLE_NAME);

    // Unescaped '_' wildcard after escaped prefix
    List<Row> resultUnderscoreWildcard =
        sql("SELECT * FROM %s WHERE data LIKE 'alpha!_01_%%' ESCAPE '!'", TABLE_NAME);
    assertThat(resultUnderscoreWildcard).containsExactly(Row.of(4, "alpha_01_x", 40.0));
    assertThat(lastScanEvent.filter())
        .as("Should not push down LIKE ... ESCAPE containing unescaped '_'")
        .isEqualTo(Expressions.alwaysTrue());

    // Trailing literal after unescaped '%'
    List<Row> resultTrailingLiteral =
        sql("SELECT * FROM %s WHERE data LIKE 'alpha!_01%%x' ESCAPE '!'", TABLE_NAME);
    assertThat(resultTrailingLiteral).containsExactly(Row.of(4, "alpha_01_x", 40.0));
    assertThat(lastScanEvent.filter())
        .as("Should not push down LIKE ... ESCAPE with trailing literal after '%'")
        .isEqualTo(Expressions.alwaysTrue());

    // Escaped '%' with escape '_' leaves no trailing wildcard
    List<Row> resultNoWildcard =
        sql("SELECT * FROM %s WHERE data LIKE 'alpha_%%' ESCAPE '_'", TABLE_NAME);
    assertThat(resultNoWildcard).containsExactly(Row.of(6, "alpha%", 60.0));
    assertThat(lastScanEvent.filter())
        .as("Should not push down LIKE ... ESCAPE without unescaped trailing '%'")
        .isEqualTo(Expressions.alwaysTrue());
  }

  @Test
  public void testFilterPushDown2Literal() {
    String sql2Literal = String.format("SELECT * FROM %s WHERE 1 > 0 ", TABLE_NAME);
    List<Row> result = sql(sql2Literal);
    List<Row> expectedRecords =
        Lists.newArrayList(Row.of(1, "iceberg", 10.0), Row.of(2, "b", 20.0), Row.of(3, null, 30.0));
    assertSameElements(expectedRecords, result);
    assertThat(lastScanEvent.filter())
        .as("Should not push down a filter")
        .isEqualTo(Expressions.alwaysTrue());
  }

  @Test
  public void testSqlParseNaN() {
    // todo add some test case to test NaN
  }
}
