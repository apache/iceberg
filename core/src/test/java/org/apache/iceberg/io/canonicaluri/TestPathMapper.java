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
package org.apache.iceberg.io.canonicaluri;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestPathMapper {
  @Test
  void mapsCanonicalRootAndPreservesPathData() {
    PathMapper mapper = mapper(rule("root", "s3://warehouse", "ofs://om/s3v/warehouse"));

    assertThat(mapper.toPhysical("s3://warehouse", false).location())
        .isEqualTo("ofs://om/s3v/warehouse");
    assertThat(mapper.toPhysical("s3://warehouse/", false).location())
        .isEqualTo("ofs://om/s3v/warehouse/");
    assertThat(mapper.toPhysical("S3://warehouse/a%20b/%2F/雪//c", false).location())
        .isEqualTo("ofs://om/s3v/warehouse/a%20b/%2F/雪//c");
  }

  @Test
  void rejectsNestedCanonicalPrefixes() {
    assertThatThrownBy(
            () ->
                mapper(
                    rule("root", "s3://warehouse/", "ofs://om/s3v/warehouse/"),
                    rule("special", "s3://warehouse/special/", "ofs://other/special/")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("canonical prefixes overlap for rules root and special");
  }

  @ParameterizedTest
  @ValueSource(strings = {"s3://warehouse", "s3://warehouse/"})
  void mapsToFileRootTarget(String canonicalPrefix) {
    PathMapper mapper = mapper(rule("root", canonicalPrefix, "file:///"));

    assertThat(mapper.toPhysical("s3://warehouse", false).location()).isEqualTo("file:///");
    assertThat(mapper.toPhysical("s3://warehouse/", false).location()).isEqualTo("file:///");
    assertThat(mapper.toPhysical("s3://warehouse/a", false).location()).isEqualTo("file:///a");
  }

  @ParameterizedTest
  @ValueSource(strings = {"file:///canon", "file:/canon"})
  void preservesConfiguredFileUriForm(String canonicalPrefix) {
    PathMapper mapper = mapper(rule("canon", canonicalPrefix, "s3://bucket/physical"));

    assertThat(mapper.toCanonical("s3://bucket/physical/x").location())
        .isEqualTo(canonicalPrefix + "/x");
    assertThat(mapper.toPhysical("file:///canon/x", false).location())
        .isEqualTo("s3://bucket/physical/x");
    assertThat(mapper.toPhysical("file:/canon/x", false).location())
        .isEqualTo("s3://bucket/physical/x");
  }

  @Test
  void reverseMapsPhysicalLocation() {
    PathMapper mapper = mapper(rule("root", "s3://warehouse/", "ofs://om/s3v/warehouse/"));

    assertThat(mapper.toCanonical("ofs://om/s3v/warehouse/db/t/a.parquet").location())
        .isEqualTo("s3://warehouse/db/t/a.parquet");
  }

  @Test
  void appliesUnmatchedPolicy() {
    MappingRule rule = rule("root", "s3://warehouse/", "ofs://om/s3v/warehouse/");
    PathMapper passthrough =
        new PathMapper(
            true, PathMapper.UnmatchedPolicy.PASSTHROUGH, Collections.singletonList(rule));
    PathMapper fail =
        new PathMapper(true, PathMapper.UnmatchedPolicy.FAIL, Collections.singletonList(rule));

    assertThat(passthrough.toPhysical("s3://external/a", false).location())
        .isEqualTo("s3://external/a");
    assertThatThrownBy(() -> fail.toPhysical("s3://external/a", false))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("No path alias rule matches");
  }

  @Test
  void rejectsPhysicalAliasesForStrictOperations() {
    PathMapper mapper = mapper(rule("root", "s3://warehouse/", "ofs://om/s3v/warehouse/"));

    assertThatThrownBy(() -> mapper.toPhysical("ofs://om/s3v/warehouse/data/a.parquet", true))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("physical alias");
  }

  @Test
  void rejectsDuplicateAndOverlappingPhysicalPrefixes() {
    assertThatThrownBy(
            () ->
                mapper(
                    rule("a", "s3://a/", "ofs://om/common/"),
                    rule("b", "s3://b/", "ofs://om/common/")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("duplicate physical prefix");

    assertThatThrownBy(
            () ->
                mapper(
                    rule("a", "s3://a/", "ofs://om/common/"),
                    rule("b", "s3://b/", "ofs://om/common/nested/")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("physical prefixes overlap");
  }

  @Test
  void rejectsCanonicalAndPhysicalNamespaceOverlap() {
    assertThatThrownBy(
            () ->
                mapper(
                    rule("a", "s3://warehouse/", "ofs://om/common/"),
                    rule("b", "ofs://om/common/nested/", "file:/tmp/nested/")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("canonical prefix for rule b overlaps physical prefix for rule a");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "relative/path",
        "s3:///missing-authority",
        "s3://user@warehouse/a",
        "s3://warehouse/a?secret=value",
        "s3://warehouse/a#fragment",
        "s3://warehouse/../secret",
        "s3://warehouse/%2e%2e/secret",
        "s3://warehouse/a%2F..%2Fsecret",
        "s3://warehouse/%ZZ"
      })
  void rejectsUnsafeLocations(String location) {
    PathMapper mapper = mapper(rule("root", "s3://warehouse/", "ofs://om/s3v/warehouse/"));

    assertThatThrownBy(() -> mapper.toPhysical(location, false))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid");
  }

  @ParameterizedTest
  @ValueSource(strings = {"abfs", "abfss", "wasb", "wasbs"})
  void mapsAzureAuthorities(String scheme) {
    String canonical = scheme + "://container@account.dfs.core.windows.net/warehouse/";
    PathMapper mapper = mapper(rule("azure", canonical, "ofs://om/s3v/warehouse/"));

    assertThat(mapper.toPhysical(canonical + "t/a.parquet", false).location())
        .isEqualTo("ofs://om/s3v/warehouse/t/a.parquet");
    assertThat(mapper.toCanonical("ofs://om/s3v/warehouse/t/a.parquet").location())
        .isEqualTo(canonical + "t/a.parquet");
  }

  @ParameterizedTest
  @ValueSource(strings = {"abfs", "abfss", "wasb", "wasbs"})
  void passesUnmatchedAzureLocationsThroughUnchanged(String scheme) {
    PathMapper mapper = mapper(rule("root", "s3://warehouse/", "ofs://om/s3v/warehouse/"));
    String location = scheme + "://container@account.dfs.core.windows.net/t/a.parquet";

    assertThat(mapper.toPhysical(location, true).location()).isEqualTo(location);
    assertThat(mapper.toCanonical(location).location()).isEqualTo(location);
  }

  @ParameterizedTest
  @ValueSource(strings = {"abfs", "abfss", "wasb", "wasbs"})
  void rejectsAzureUserInfoWithPassword(String scheme) {
    PathMapper mapper = mapper(rule("root", "s3://warehouse/", "ofs://om/s3v/warehouse/"));
    List<String> locations =
        Arrays.asList(
            scheme + "://user:pass@account.dfs.core.windows.net/warehouse/a.parquet",
            scheme + "://user@pass@account.dfs.core.windows.net/a");

    for (String location : locations) {
      assertThatThrownBy(() -> mapper.toPhysical(location, false))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("user info is not allowed")
          .hasMessageNotContaining("pass");
      assertThatThrownBy(() -> mapper.toCanonical(location))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("user info is not allowed")
          .hasMessageNotContaining("pass");
    }
  }

  @Test
  void disabledMapperIsACompleteKillSwitch() {
    PathMapper mapper =
        new PathMapper(
            false,
            PathMapper.UnmatchedPolicy.FAIL,
            Collections.singletonList(rule("root", "s3://warehouse/", "ofs://om/s3v/warehouse/")));

    assertThat(mapper.toPhysical("not even a URI", true).location()).isEqualTo("not even a URI");
  }

  private static PathMapper mapper(MappingRule... rules) {
    return new PathMapper(true, PathMapper.UnmatchedPolicy.PASSTHROUGH, Arrays.asList(rules));
  }

  private static MappingRule rule(String id, String canonical, String physical) {
    return new MappingRule(id, canonical, physical);
  }
}
