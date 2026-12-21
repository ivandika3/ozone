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

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Objects;
import org.apache.hadoop.hdds.utils.db.Codec;
import org.apache.hadoop.hdds.utils.db.CopyObject;
import org.apache.hadoop.hdds.utils.db.DelegatedCodec;
import org.apache.hadoop.hdds.utils.db.Proto2Codec;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.BucketReplicationInfo;
import org.apache.hadoop.util.StringUtils;

/**
 * Bucket replication info.
 */
public final class OmBucketReplicationInfo extends WithObjectID implements CopyObject<OmBucketReplicationInfo> {
  private static final Codec<OmBucketReplicationInfo> CODEC = new DelegatedCodec<>(
      Proto2Codec.get(BucketReplicationInfo.getDefaultInstance()),
      OmBucketReplicationInfo::getFromProtobuf,
      OmBucketReplicationInfo::getProtobuf,
      OmBucketReplicationInfo.class);

  private final String id;
  private final String volumeName;
  private final String bucketName;
  private final String targetServiceId;
  private final String targetVolumeName;
  private final String targetBucketName;

  private final BucketReplicationStatus bucketReplicationStatus;
  private final BucketReplicationStage bucketReplicationStage;

  private final long creationTime;
  private final long modificationTime;

  private final OmInitialBatchReplicationInstance initialBatchReplicationInstance;
  private final OmIncrementalReplicationInstance incrementalReplicationInstance;
  private final OmLiveReplicationInstance liveReplicationInstance;

  // TODO(BR): Add failed reason (similar to SnapdiffJob)

  public static Codec<OmBucketReplicationInfo> getCodec() {
    return CODEC;
  }

  private OmBucketReplicationInfo(Builder b) {
    super(b);
    this.id = b.id;
    this.volumeName = b.volumeName;
    this.bucketName = b.bucketName;
    this.targetServiceId = b.targetServiceId;
    this.targetVolumeName = b.targetVolumeName;
    this.targetBucketName = b.targetBucketName;
    this.bucketReplicationStatus = b.bucketReplicationStatus;
    this.bucketReplicationStage = b.bucketReplicationStage;
    this.creationTime = b.creationTime;
    this.modificationTime = b.modificationTime;
    this.initialBatchReplicationInstance = b.initialBatchReplicationInstance;
    this.incrementalReplicationInstance = b.incrementalReplicationInstance;
    this.liveReplicationInstance = b.liveReplicationInstance;
  }

  public String getId() {
    return id;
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

  public BucketReplicationStatus getBucketReplicationStatus() {
    return bucketReplicationStatus;
  }

  public BucketReplicationStage getBucketReplicationStage() {
    return bucketReplicationStage;
  }

  public OmInitialBatchReplicationInstance getInitialBatchReplicationInstance() {
    return initialBatchReplicationInstance;
  }

  public OmIncrementalReplicationInstance getIncrementalReplicationInstance() {
    return incrementalReplicationInstance;
  }

  public OmLiveReplicationInstance getLiveReplicationInstance() {
    return liveReplicationInstance;
  }

  public long getCreationTime() {
    return creationTime;
  }

  public long getModificationTime() {
    return modificationTime;
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Override
  public OmBucketReplicationInfo copyObject() {
    Builder builder = toBuilder();

    if (initialBatchReplicationInstance != null) {
      builder.setInitialBatchReplicationInstance(initialBatchReplicationInstance.copyObject());
    }

    if (incrementalReplicationInstance != null) {
      builder.setIncrementalReplicationInstance(incrementalReplicationInstance.copyObject());
    }

    if (liveReplicationInstance != null) {
      builder.setLiveReplicationInstance(liveReplicationInstance.copyObject());
    }

    return builder.build();
  }

  public Builder toBuilder() {
    return new Builder(this);
  }

  /**
   * Builder for {@link OmBucketReplicationInfo}.
   */
  public static class Builder extends WithObjectID.Builder<OmBucketReplicationInfo> {
    private String id;
    private String volumeName;
    private String bucketName;
    private String targetServiceId;
    private String targetVolumeName;
    private String targetBucketName;

    private BucketReplicationStatus bucketReplicationStatus;
    private BucketReplicationStage bucketReplicationStage;

    private OmInitialBatchReplicationInstance initialBatchReplicationInstance;
    private OmIncrementalReplicationInstance incrementalReplicationInstance;
    private OmLiveReplicationInstance liveReplicationInstance;

    private long creationTime;
    private long modificationTime;

    public Builder() {
      // Default values
      this.bucketReplicationStatus = BucketReplicationStatus.STARTING;
      this.bucketReplicationStage = BucketReplicationStage.BATCH_REPLICATION;
    }

    private Builder(OmBucketReplicationInfo obj) {
      super(obj);
      this.id = obj.id;
      this.volumeName = obj.volumeName;
      this.bucketName = obj.bucketName;
      this.targetServiceId = obj.targetServiceId;
      this.targetVolumeName = obj.targetVolumeName;
      this.targetBucketName = obj.targetBucketName;
      this.bucketReplicationStatus = obj.bucketReplicationStatus;
      this.bucketReplicationStage = obj.bucketReplicationStage;
      this.creationTime = obj.creationTime;
      this.modificationTime = obj.modificationTime;
      this.initialBatchReplicationInstance = obj.initialBatchReplicationInstance;
      this.incrementalReplicationInstance = obj.incrementalReplicationInstance;
      this.liveReplicationInstance = obj.liveReplicationInstance;
    }

    public Builder setId(String bucketReplicationId) {
      this.id = bucketReplicationId;
      return this;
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

    public Builder setBucketReplicationStatus(BucketReplicationStatus replicationStatus) {
      this.bucketReplicationStatus = replicationStatus;
      return this;
    }

    public Builder setBucketReplicationStage(BucketReplicationStage replicationStage) {
      this.bucketReplicationStage = replicationStage;
      return this;
    }

    public Builder setInitialBatchReplicationInstance(OmInitialBatchReplicationInstance replicationInstance) {
      this.initialBatchReplicationInstance = replicationInstance;
      return this;
    }

    public Builder setIncrementalReplicationInstance(OmIncrementalReplicationInstance replicationInstance) {
      this.incrementalReplicationInstance = replicationInstance;
      return this;
    }

    public Builder setLiveReplicationInstance(OmLiveReplicationInstance replicationInstance) {
      this.liveReplicationInstance = replicationInstance;
      return this;
    }

    public Builder setCreationTime(long creationTime) {
      this.creationTime = creationTime;
      return this;
    }

    public Builder setModificationTime(long modificationTime) {
      this.modificationTime = modificationTime;
      return this;
    }

    @Override
    public Builder setObjectID(long obId) {
      super.setObjectID(obId);
      return this;
    }

    @Override
    public Builder setUpdateID(long uId) {
      super.setUpdateID(uId);
      return this;
    }

    @Override
    protected void validate() {
      super.validate();
      Objects.requireNonNull(id);
      Objects.requireNonNull(volumeName);
      Objects.requireNonNull(bucketName);
      Objects.requireNonNull(targetServiceId);
      Objects.requireNonNull(targetVolumeName);
      Objects.requireNonNull(targetBucketName);
      Objects.requireNonNull(bucketReplicationStatus);
      Objects.requireNonNull(bucketReplicationStage);
    }

    @Override
    protected OmBucketReplicationInfo buildObject() {
      return new OmBucketReplicationInfo(this);
    }
  }

  public BucketReplicationInfo getProtobuf() {
    BucketReplicationInfo.Builder builder = BucketReplicationInfo.newBuilder()
        .setId(id)
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setTargetServiceId(targetServiceId)
        .setTargetVolumeName(targetVolumeName)
        .setTargetBucketName(targetBucketName)
        .setCreationTime(creationTime)
        .setBucketReplicationStatus(bucketReplicationStatus.toProto())
        .setBucketReplicationStage(bucketReplicationStage.toProto())
        .setModificationTime(modificationTime)
        .setObjectID(getObjectID())
        .setUpdateID(getUpdateID());

    if (initialBatchReplicationInstance != null) {
      builder.setInitialBatchReplicationInstance(initialBatchReplicationInstance.getProtobuf());
    }

    if (incrementalReplicationInstance != null) {
      builder.setIncrementalReplicationInstance(incrementalReplicationInstance.getProtobuf());
    }

    if (liveReplicationInstance != null) {
      builder.setLiveReplicationInstance(liveReplicationInstance.getProtobuf());
    }

    return builder.build();
  }

  public static OmBucketReplicationInfo getFromProtobuf(BucketReplicationInfo bucketReplicationInfo) {
    OmBucketReplicationInfo.Builder builder = OmBucketReplicationInfo.newBuilder()
        .setId(bucketReplicationInfo.getId())
        .setVolumeName(bucketReplicationInfo.getVolumeName())
        .setBucketName(bucketReplicationInfo.getBucketName())
        .setTargetServiceId(bucketReplicationInfo.getTargetServiceId())
        .setTargetVolumeName(bucketReplicationInfo.getTargetVolumeName())
        .setTargetBucketName(bucketReplicationInfo.getTargetBucketName())
        .setBucketReplicationStatus(
            BucketReplicationStatus.fromProto(bucketReplicationInfo.getBucketReplicationStatus()))
        .setBucketReplicationStage(
            BucketReplicationStage.fromProto(bucketReplicationInfo.getBucketReplicationStage()))
        .setCreationTime(bucketReplicationInfo.getCreationTime())
        .setModificationTime(bucketReplicationInfo.getModificationTime());

    if (bucketReplicationInfo.hasObjectID()) {
      builder.setObjectID(bucketReplicationInfo.getObjectID());
    }

    if (bucketReplicationInfo.hasUpdateID()) {
      builder.setUpdateID(bucketReplicationInfo.getUpdateID());
    }

    if (bucketReplicationInfo.hasInitialBatchReplicationInstance()) {
      builder.setInitialBatchReplicationInstance(
          OmInitialBatchReplicationInstance.getFromProtobuf(
              bucketReplicationInfo.getInitialBatchReplicationInstance()));
    }

    if (bucketReplicationInfo.hasIncrementalReplicationInstance()) {
      builder.setIncrementalReplicationInstance(
          OmIncrementalReplicationInstance.getFromProtobuf(
              bucketReplicationInfo.getIncrementalReplicationInstance()));
    }

    if (bucketReplicationInfo.hasLiveReplicationInstance()) {
      builder.setLiveReplicationInstance(
          OmLiveReplicationInstance.getFromProtobuf(
              bucketReplicationInfo.getLiveReplicationInstance()));
    }

    return builder.build();
  }

  public OmBucketReplicationArgs toBucketReplicationArgs() {
    return OmBucketReplicationArgs.newBuilder()
        .setVolumeName(volumeName)
        .setBucketName(bucketName)
        .setTargetServiceId(targetServiceId)
        .setTargetVolumeName(targetVolumeName)
        .setTargetBucketName(targetBucketName)
        .build();
  }

  /**
   * Returns the base name of the source bucket snapshots used by the bucket replication
   * to the given target bucket.
   */
  public static String getBaseSnapshotName(final String omServiceId, String targetVolumeName, String targetBucketName)
      throws NoSuchAlgorithmException {
    // TODO(BR): Need to ensure that the target bucket is not a link bucket
    // Snapshot name format:
    // MD5(<target_om_service>-<target_volume>-<target_bucket>)-replication
    // Uses hyphen "-" instead of underscore "_" to be compatible to S3 naming
    // There is no need to use the source service, volume, and bucket since snapshots across
    // buckets can have the same name
    // Total characters is 44 characters, less than the limit of 63 characters
    // - MD5(<target_om_service>-<target_volume>-<target_bucket>): 32 characters (MD5 representation0
    // - "-replication": 12 characters
    final String toHash = omServiceId + "-" +
        targetVolumeName + "-" +
        targetBucketName;
    final MessageDigest messageDigest = MessageDigest.getInstance("MD5");
    String hash = StringUtils.byteToHexString(messageDigest.digest(toHash.getBytes(StandardCharsets.UTF_8)));
    return hash + "-replication";
  }

  @Override
  public boolean equals(Object o) {
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    OmBucketReplicationInfo that = (OmBucketReplicationInfo) o;
    // TODO(BR): Reorder this
    return creationTime == that.creationTime &&
        modificationTime == that.modificationTime && Objects.equals(id, that.id) &&
        Objects.equals(volumeName, that.volumeName) && Objects.equals(bucketName, that.bucketName) &&
        Objects.equals(targetServiceId, that.targetServiceId) &&
        Objects.equals(targetVolumeName, that.targetVolumeName) &&
        Objects.equals(targetBucketName, that.targetBucketName) &&
        getObjectID() == that.getObjectID() &&
        getUpdateID() == that.getUpdateID();
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, volumeName, bucketName, targetServiceId, targetVolumeName,
        targetBucketName, creationTime, modificationTime, getObjectID(), getUpdateID());
  }

  @Override
  public String toString() {
    return "OmBucketReplicationInfo{" +
        "id='" + id + '\'' +
        ", volumeName='" + volumeName + '\'' +
        ", bucketName='" + bucketName + '\'' +
        ", targetServiceId='" + targetServiceId + '\'' +
        ", targetVolumeName='" + targetVolumeName + '\'' +
        ", targetBucketName='" + targetBucketName + '\'' +
        ", bucketReplicationStatus=" + bucketReplicationStatus +
        ", creationTime=" + creationTime +
        ", modificationTime=" + modificationTime +
        '}';
  }
}
