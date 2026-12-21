/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.ozone.om.codec;

import static org.apache.hadoop.ozone.OzoneConsts.OM_KEY_PREFIX;

import com.google.common.primitives.Longs;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.hadoop.hdds.utils.db.Codec;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationTaskKey;

/**
 * Codec to serialize / deserialize {@link OmBucketReplicationTaskKey}.
 * <p>
 * Db key format: <code>BucketReplicationId/TaskStatus/TaskId</code>. The task entries under the
 * <code>BucketReplicationId/TaskStatus/</code> are increasingly sorted based on the task ID.
 */
public final class OmBucketReplicationTaskKeyCodec implements Codec<OmBucketReplicationTaskKey> {

  private static final Codec<OmBucketReplicationTaskKey> INSTANCE =
      new OmBucketReplicationTaskKeyCodec();

  public static Codec<OmBucketReplicationTaskKey> get() {
    return INSTANCE;
  }

  private OmBucketReplicationTaskKeyCodec() {
    // singleton
  }

  // TODO(BR): Support CodecBuffer to prevent buffer copying
  // TODO(BR): We might need to check whether this also have issue similar to HDDS-8750 when taskId is negative

  @Override
  public Class<OmBucketReplicationTaskKey> getTypeClass() {
    return OmBucketReplicationTaskKey.class;
  }

  @Override
  public byte[] toPersistedFormatImpl(OmBucketReplicationTaskKey object) {
    String taskPrefix = object.getBucketReplicationId()
        + OM_KEY_PREFIX + object.getTaskStatus() + OM_KEY_PREFIX;
    byte[] taskPrefixBytes = taskPrefix.getBytes(StandardCharsets.UTF_8);
    byte[] taskIdBytes = Longs.toByteArray(object.getTaskId());
    return ArrayUtils.addAll(taskPrefixBytes, taskIdBytes);
  }

  @Override
  public OmBucketReplicationTaskKey fromPersistedFormatImpl(byte[] rawData) {
    final int taskIdStartIndex = rawData.length - Long.BYTES;
    // For "BucketReplicationId/TaskStatus/TaskId", taskPrefix will be "BucketReplicationId/TaskStatus"
    // with no trailing slash.
    byte[] taskPrefixBytes = ArrayUtils.subarray(rawData, 0, taskIdStartIndex - 1);
    String taskPrefix = new String(taskPrefixBytes, StandardCharsets.UTF_8);
    String[] taskPrefixTokens = taskPrefix.split(OM_KEY_PREFIX, 2);
    byte[] taskIdBytes = ArrayUtils.subarray(rawData, taskIdStartIndex, rawData.length);

    long taskId = ByteBuffer.wrap(taskIdBytes).getLong();
    return new OmBucketReplicationTaskKey(taskPrefixTokens[0], taskPrefixTokens[1], taskId);
  }

  @Override
  public OmBucketReplicationTaskKey copyObject(OmBucketReplicationTaskKey object) {
    return object;
  }
}
