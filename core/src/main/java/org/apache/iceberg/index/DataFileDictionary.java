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
package org.apache.iceberg.index;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.util.List;
import org.apache.avro.Schema;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DataFileStream;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;

/**
 * The data file dictionary of an index snapshot: the data file paths its leaf entries refer to.
 *
 * <p>An entry's file ID is the position of its path in the dictionary. The file is written once per
 * index snapshot and never changed; a later snapshot that adds data files writes a new dictionary
 * that keeps the existing paths at the same positions.
 */
public class DataFileDictionary {

  static final Schema AVRO_SCHEMA =
      new Schema.Parser()
          .parse(
              "{"
                  + "\"type\":\"record\","
                  + "\"name\":\"data_file_dictionary_entry\","
                  + "\"namespace\":\"org.apache.iceberg.index\","
                  + "\"fields\":["
                  + "  {\"name\":\"file_path\",\"type\":\"string\",\"field-id\":100}"
                  + "]"
                  + "}");

  private DataFileDictionary() {}

  /** Writes {@code paths} in order, so the path at position {@code i} has file ID {@code i}. */
  public static void write(OutputFile outputFile, List<String> paths) {
    Preconditions.checkNotNull(outputFile, "outputFile is required");
    Preconditions.checkNotNull(paths, "paths is required");
    try (OutputStream stream = outputFile.createOrOverwrite();
        DataFileWriter<GenericRecord> writer =
            new DataFileWriter<GenericRecord>(new GenericDatumWriter<GenericRecord>(AVRO_SCHEMA))
                .setCodec(CodecFactory.snappyCodec())) {
      writer.create(AVRO_SCHEMA, stream);
      for (String path : paths) {
        Preconditions.checkArgument(path != null, "Invalid data file path: null");
        GenericRecord record = new GenericData.Record(AVRO_SCHEMA);
        record.put("file_path", path);
        writer.append(record);
      }
    } catch (IOException e) {
      throw new UncheckedIOException(
          "Failed to write data file dictionary: " + outputFile.location(), e);
    }
  }

  /** Reads the paths in file ID order. */
  public static List<String> read(InputFile inputFile) {
    Preconditions.checkNotNull(inputFile, "inputFile is required");
    List<String> paths = Lists.newArrayList();
    try (DataFileStream<GenericRecord> stream =
        new DataFileStream<>(inputFile.newStream(), new GenericDatumReader<>(AVRO_SCHEMA))) {
      while (stream.hasNext()) {
        paths.add(stream.next().get("file_path").toString());
      }
    } catch (IOException e) {
      throw new UncheckedIOException(
          "Failed to read data file dictionary: " + inputFile.location(), e);
    }
    return paths;
  }
}
