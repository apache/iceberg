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
package org.apache.iceberg.flink.sink.dynamic;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputViewStreamWrapper;
import org.apache.iceberg.flink.sink.WriteResultSerializer;
import org.apache.iceberg.io.WriteResult;

class DynamicWriteResultSerializer implements SimpleVersionedSerializer<DynamicWriteResult> {

  private static final int VERSION = 2;
  private static final WriteResultSerializer WRITE_RESULT_SERIALIZER = new WriteResultSerializer();

  @Override
  public int getVersion() {
    return VERSION;
  }

  @Override
  public byte[] serialize(DynamicWriteResult writeResult) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    DataOutputViewStreamWrapper view = new DataOutputViewStreamWrapper(out);
    writeResult.key().serializeTo(view);
    view.writeInt(writeResult.specId());
    byte[] result = WRITE_RESULT_SERIALIZER.serialize(writeResult.writeResult());
    view.write(result);
    return out.toByteArray();
  }

  @Override
  public DynamicWriteResult deserialize(int version, byte[] serialized) throws IOException {
    if (version == 1) {
      return deserializeV1(serialized);
    } else if (version == VERSION) {
      DataInputDeserializer view = new DataInputDeserializer(serialized);
      TableKey key = TableKey.deserializeFrom(view);
      int specId = view.readInt();
      byte[] resultBuf = new byte[view.available()];
      view.read(resultBuf);
      WriteResult writeResult =
          WRITE_RESULT_SERIALIZER.deserialize(WRITE_RESULT_SERIALIZER.getVersion(), resultBuf);
      return new DynamicWriteResult(key, specId, writeResult);
    }

    throw new IOException("Unrecognized version or corrupt state: " + version);
  }

  private static DynamicWriteResult deserializeV1(byte[] serialized) throws IOException {
    // V1 wrote a WriteTarget: tableName, branch, schemaId, specId, upsertMode, equalityFields
    DataInputDeserializer view = new DataInputDeserializer(serialized);
    String tableName = view.readUTF();
    String branch = view.readUTF();
    view.readInt();
    int specId = view.readInt();
    view.readBoolean();
    int equalityFieldCount = view.readInt();
    for (int i = 0; i < equalityFieldCount; i += 1) {
      view.readInt();
    }

    byte[] resultBuf = new byte[view.available()];
    view.read(resultBuf);
    WriteResult writeResult =
        WRITE_RESULT_SERIALIZER.deserialize(WRITE_RESULT_SERIALIZER.getVersion(), resultBuf);
    return new DynamicWriteResult(new TableKey(tableName, branch), specId, writeResult);
  }
}
