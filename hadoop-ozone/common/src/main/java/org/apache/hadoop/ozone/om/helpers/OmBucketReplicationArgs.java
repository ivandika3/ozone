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

package org.apache.hadoop.ozone.om.helpers;

import java.util.Objects;
import net.jcip.annotations.Immutable;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationArgs;

/**
 * A class that encapsulates bucket replication arguments.
 */
@Immutable
public final class OmBucketReplicationArgs {

  // Required: Used to identify the bucket replication
  private final String volumeName;
  private final String bucketName;
  private final String targetServiceId;
  private final String targetVolumeName;
  private final String targetBucketName;

  private OmBucketReplicationArgs(String volumeName, String bucketName, String targetServiceId, String targetVolumeName,
      String targetBucketName) {
    this.volumeName = volumeName;
    this.bucketName = bucketName;
    this.targetServiceId = targetServiceId;
    this.targetVolumeName = targetVolumeName;
    this.targetBucketName = targetBucketName;
  }

  public String getVolumeName() {
    return volumeName;
  }

  public String getBucketName() {
    return bucketName;
  }

  public String getTargetServiceId() {
    return targetServiceId;
  }

  public String getTargetVolumeName() {
    return targetVolumeName;
  }

  public String getTargetBucketName() {
    return targetBucketName;
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  /**
   * Builder for {@link OmBucketReplicationArgs}.
   */
  public static class Builder {
    private String volumeName;
    private String bucketName;
    private String targetServiceId;
    private String targetVolumeName;
    private String targetBucketName;

    public Builder() {
    }

    public Builder setVolumeName(String volume) {
      this.volumeName = volume;
      return this;
    }

    public Builder setBucketName(String bucket) {
      this.bucketName = bucket;
      return this;
    }

    public Builder setTargetServiceId(String serviceId) {
      this.targetServiceId = serviceId;
      return this;
    }

    public Builder setTargetVolumeName(String volume) {
      this.targetVolumeName = volume;
      return this;
    }

    public Builder setTargetBucketName(String bucket) {
      this.targetBucketName = bucket;
      return this;
    }

    public OmBucketReplicationArgs build() {
      Objects.requireNonNull(volumeName);
      Objects.requireNonNull(bucketName);
      Objects.requireNonNull(targetServiceId);
      Objects.requireNonNull(targetVolumeName);
      Objects.requireNonNull(targetBucketName);
      return new OmBucketReplicationArgs(volumeName, bucketName, targetServiceId, targetVolumeName, targetBucketName);
    }
  }

  public BucketReplicationArgs toProtobuf() {
    return BucketReplicationArgs.newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setTargetServiceId(targetServiceId)
        .setTargetVolumeName(targetVolumeName)
        .setTargetBucketName(targetBucketName)
        .build();
  }

  public static OmBucketReplicationArgs getFromProto(BucketReplicationArgs bucketReplicationArgs) {
    if (bucketReplicationArgs == null) {
      return null;
    }
    return OmBucketReplicationArgs.newBuilder()
        .setVolumeName(bucketReplicationArgs.getVolumeName())
        .setBucketName(bucketReplicationArgs.getBucketName())
        .setTargetServiceId(bucketReplicationArgs.getTargetServiceId())
        .setTargetVolumeName(bucketReplicationArgs.getTargetVolumeName())
        .setTargetBucketName(bucketReplicationArgs.getTargetBucketName())
        .build();
  }

  @Override
  public String toString() {
    return "OmBucketReplicationArgs{" +
        "volumeName='" + volumeName + '\'' +
        ", bucketName='" + bucketName + '\'' +
        ", targetServiceId='" + targetServiceId + '\'' +
        ", targetVolumeName='" + targetVolumeName + '\'' +
        ", targetBucketName='" + targetBucketName + '\'' +
        '}';
  }
}
