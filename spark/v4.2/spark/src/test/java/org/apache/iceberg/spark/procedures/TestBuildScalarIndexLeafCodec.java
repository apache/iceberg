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
package org.apache.iceberg.spark.procedures;

import static org.apache.iceberg.spark.procedures.BuildScalarIndexProcedure.LEAF_COMPRESSION_CODEC_OPTION;
import static org.apache.iceberg.spark.procedures.BuildScalarIndexProcedure.leafCompressionCodec;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Test;

class TestBuildScalarIndexLeafCodec {

  @Test
  void noOptionUsesTheWritersDefault() {
    assertThat(leafCompressionCodec(ImmutableMap.of())).isNull();
  }

  @Test
  void codecNameIsMatchedCaseInsensitively() {
    assertThat(leafCompressionCodec(ImmutableMap.of(LEAF_COMPRESSION_CODEC_OPTION, "ZSTD")))
        .isEqualTo("zstd");
    assertThat(leafCompressionCodec(ImmutableMap.of(LEAF_COMPRESSION_CODEC_OPTION, "gzip")))
        .isEqualTo("gzip");
  }

  @Test
  void unsupportedCodecIsRejectedWithTheSupportedOnes() {
    assertThatThrownBy(
            () -> leafCompressionCodec(ImmutableMap.of(LEAF_COMPRESSION_CODEC_OPTION, "lzo")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(LEAF_COMPRESSION_CODEC_OPTION)
        .hasMessageContaining("lzo")
        .hasMessageContaining("zstd");
  }
}
