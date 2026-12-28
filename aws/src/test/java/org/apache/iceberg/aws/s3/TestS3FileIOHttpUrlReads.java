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
package org.apache.iceberg.aws.s3;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.Iterator;
import org.apache.iceberg.TestHelpers.RoundTripSerializer;
import org.apache.iceberg.io.BulkDeletionFailureException;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;

class TestS3FileIOHttpUrlReads {
  private static final String SIGNED_LOCATION = "https://bucket/key?X-Amz-Signature=secret";

  @ParameterizedTest
  @ValueSource(
      strings = {
        "https://bucket/key?X-Amz-Signature=abc",
        "https://bucket.s3.us-east-1.amazonaws.com/key?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=abc"
      })
  void signedHttpsLocationIsPresigned(String location) {
    try (S3FileIO io = newS3FileIO(mock(S3Client.class))) {
      assertThat(io.isPresigned(location)).isTrue();
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "https://bucket/key",
        "https://bucket/key?versionId=1",
        "https://bucket/X-Amz-Signature=abc",
        "http://bucket/key?X-Amz-Signature=abc",
        "s3://bucket/key?X-Amz-Signature=abc"
      })
  void unsignedLocationIsNotPresigned(String location) {
    try (S3FileIO io = newS3FileIO(mock(S3Client.class))) {
      assertThat(io.isPresigned(location)).isFalse();
    }
  }

  @Test
  void presignedLocationDoesNotUseS3Client() {
    S3Client s3 = mock(S3Client.class);
    try (S3FileIO io = newS3FileIO(s3)) {
      io.newInputFile(SIGNED_LOCATION);
      io.newInputFile(SIGNED_LOCATION, 10L);
    }

    // checked after close, which calls the S3 client if one was created
    verifyNoInteractions(s3);
  }

  @Test
  void unsignedHttpsLocationIsS3Path() {
    try (S3FileIO io = newS3FileIO(mock(S3Client.class))) {
      assertThat(io.newInputFile("https://bucket/key")).isInstanceOf(S3InputFile.class);
      InputFile withLength = io.newInputFile("https://bucket/key", 10L);
      assertThat(withLength).isInstanceOf(S3InputFile.class);
      assertThat(withLength.getLength()).isEqualTo(10L);
      assertThat(io.newOutputFile("https://bucket/key")).isInstanceOf(S3OutputFile.class);
    }
  }

  @Test
  void httpReadAfterCloseFails() {
    S3FileIO io = newS3FileIO(mock(S3Client.class));
    io.close();

    assertThatThrownBy(() -> io.newInputFile(SIGNED_LOCATION))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot read over HTTP: FileIO is closed");
  }

  @ParameterizedTest
  @MethodSource("org.apache.iceberg.TestHelpers#serializers")
  void copyOfClosedFileIOClosesHttpClient(RoundTripSerializer<S3FileIO> roundTripSerializer)
      throws IOException, ClassNotFoundException {
    S3FileIO io = new S3FileIO(() -> mock(S3Client.class));
    io.initialize(ImmutableMap.of());
    io.close();

    S3FileIO copy = roundTripSerializer.apply(io);
    copy.newInputFile(SIGNED_LOCATION);
    copy.close();

    assertThatThrownBy(() -> copy.newInputFile(SIGNED_LOCATION))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot read over HTTP: FileIO is closed");
  }

  @Test
  void writeIsRejectedForPresignedLocation() {
    try (S3FileIO io = newS3FileIO(mock(S3Client.class))) {
      assertThatThrownBy(() -> io.newOutputFile(SIGNED_LOCATION))
          .isInstanceOf(UnsupportedOperationException.class)
          .hasMessage("Cannot write https://bucket/key: pre-signed URLs are read-only");
    }
  }

  @Test
  void deleteIsRejectedForPresignedLocation() {
    try (S3FileIO io = newS3FileIO(mock(S3Client.class))) {
      assertThatThrownBy(() -> io.deleteFile(SIGNED_LOCATION))
          .isInstanceOf(UnsupportedOperationException.class)
          .hasMessage("Cannot delete https://bucket/key: pre-signed URLs are read-only");
    }
  }

  @Test
  void listIsRejectedForPresignedLocation() {
    try (S3FileIO io = newS3FileIO(mock(S3Client.class))) {
      assertThatThrownBy(() -> io.listPrefix(SIGNED_LOCATION))
          .isInstanceOf(UnsupportedOperationException.class)
          .hasMessage("Cannot list https://bucket/key: pre-signed URLs are read-only");
    }
  }

  @Test
  void deletePrefixIsRejectedForPresignedLocation() {
    try (S3FileIO io = newS3FileIO(mock(S3Client.class))) {
      assertThatThrownBy(() -> io.deletePrefix(SIGNED_LOCATION))
          .isInstanceOf(UnsupportedOperationException.class)
          .hasMessage("Cannot delete https://bucket/key: pre-signed URLs are read-only");
    }
  }

  @Test
  void bulkDeleteCountsPresignedLocationAsFailure() {
    S3Client s3 = mock(S3Client.class);
    when(s3.deleteObjects(any(DeleteObjectsRequest.class)))
        .thenReturn(DeleteObjectsResponse.builder().build());

    try (S3FileIO io = new S3FileIO(() -> s3)) {
      io.initialize(ImmutableMap.of(S3FileIOProperties.DELETE_BATCH_SIZE, "2"));

      assertThatThrownBy(
              () ->
                  io.deleteFiles(
                      ImmutableList.of(
                          "s3://bucket/a", "s3://bucket/b", SIGNED_LOCATION, "s3://bucket/c")))
          .isInstanceOf(BulkDeletionFailureException.class)
          .hasMessage("Failed to delete 1 files");
    }

    ArgumentCaptor<DeleteObjectsRequest> requests =
        ArgumentCaptor.forClass(DeleteObjectsRequest.class);
    verify(s3, times(2)).deleteObjects(requests.capture());
    assertThat(requests.getAllValues())
        .flatExtracting(
            request -> request.delete().objects().stream().map(ObjectIdentifier::key).toList())
        .containsExactlyInAnyOrder("a", "b", "c");
  }

  @ParameterizedTest
  @ValueSource(strings = {"true", "false"})
  void taggedBulkDeleteCountsPresignedLocationAsFailure(String deleteEnabled) {
    S3Client s3 = mock(S3Client.class);
    try (S3FileIO io = new S3FileIO(() -> s3)) {
      io.initialize(
          ImmutableMap.of(
              S3FileIOProperties.DELETE_TAGS_PREFIX + "deleted",
              "true",
              S3FileIOProperties.DELETE_ENABLED,
              deleteEnabled));

      assertThatThrownBy(() -> io.deleteFiles(ImmutableList.of(SIGNED_LOCATION)))
          .isInstanceOf(BulkDeletionFailureException.class)
          .hasMessage("Failed to delete 1 files");
    }

    verifyNoInteractions(s3);
  }

  @Test
  void bulkDeleteIteratesPathsOnce() {
    S3Client s3 = mock(S3Client.class);
    when(s3.deleteObjects(any(DeleteObjectsRequest.class)))
        .thenReturn(DeleteObjectsResponse.builder().build());
    Iterator<String> paths = ImmutableList.of("s3://bucket/a", "s3://bucket/b").iterator();

    try (S3FileIO io = newS3FileIO(s3)) {
      io.deleteFiles(() -> paths);
    }

    ArgumentCaptor<DeleteObjectsRequest> request =
        ArgumentCaptor.forClass(DeleteObjectsRequest.class);
    verify(s3).deleteObjects(request.capture());
    assertThat(request.getValue().delete().objects())
        .extracting(ObjectIdentifier::key)
        .containsExactlyInAnyOrder("a", "b");
  }

  @Test
  void recoverIsRejectedForPresignedLocation() {
    try (S3FileIO io = newS3FileIO(mock(S3Client.class))) {
      assertThatThrownBy(() -> io.recoverFile(SIGNED_LOCATION))
          .isInstanceOf(UnsupportedOperationException.class)
          .hasMessage("Cannot recover https://bucket/key: pre-signed URLs are read-only");
    }
  }

  private static S3FileIO newS3FileIO(S3Client s3) {
    S3FileIO io = new S3FileIO(() -> s3);
    io.initialize(ImmutableMap.of());
    return io;
  }
}
