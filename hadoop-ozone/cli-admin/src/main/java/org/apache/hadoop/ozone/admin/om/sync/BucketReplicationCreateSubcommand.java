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

package org.apache.hadoop.ozone.admin.om.sync;

import static org.apache.hadoop.ozone.admin.om.sync.BucketReplicationAdmin.OZONE_BUCKET_SERVICE_URI_DESCRIPTION;

import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.Callable;
import org.apache.hadoop.hdds.cli.HddsVersionProvider;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.OzoneAcl;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientException;
import org.apache.hadoop.ozone.client.OzoneClientUtils;
import org.apache.hadoop.ozone.client.OzoneSnapshot;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLType;
import org.apache.hadoop.ozone.shell.OzoneAddress;
import org.apache.hadoop.ozone.shell.bucket.BucketUri;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Parameters;

/**
 * Command to create bucket replication.
 */
@Command(
    name = "create",
    description = "Create a bucket replication if it does not already exists. " +
        "The new bucket replication will start automatically after creation.",
    mixinStandardHelpOptions = true,
    versionProvider = HddsVersionProvider.class)
public class BucketReplicationCreateSubcommand implements Callable<Void> {

  private static final OzoneClientException SAME_SERVICE_EXCEPTION =
      new OzoneClientException("The source and target buckets cannot belong to the same OM service");

  @CommandLine.ParentCommand
  private BucketReplicationAdmin parent;

  @Parameters(index = "0", arity = "1..1",
      description = "The URI of the source bucket to sync from.\n" +
          OZONE_BUCKET_SERVICE_URI_DESCRIPTION,
      converter = BucketUri.class)
  private OzoneAddress source;

  @Parameters(index = "1", arity = "1..1",
      description = "The URI of the target bucket to sync to.\n" +
          OZONE_BUCKET_SERVICE_URI_DESCRIPTION,
      converter = BucketUri.class)
  private OzoneAddress target;

  @Override
  public Void call() throws Exception {
    OzoneConfiguration conf = parent.getOzoneConf();
    // Validation to ensure that bucket URI should only use valid service ID
    // to prevent OzoneAddress#createClient to accidentally using the default
    // service ID from the configuration
    String sourceServiceId = source.ensureHostIsServiceId(conf);
    String targetServiceId = target.ensureHostIsServiceId(conf);

    // In the future, we can allow bucket replication within the same service
    if (sourceServiceId.equals(targetServiceId)) {
      throw SAME_SERVICE_EXCEPTION;
    }

    try (OzoneClient sourceClient = source.createClient(conf);
         OzoneClient targetClient = target.createClient(conf)) {
      // There will be another set of validations in OM side, but it's
      // good to push the validations as early as possible
      OzoneVolume sourceVolume =
          sourceClient.getObjectStore().getVolume(source.getVolumeName());
      OzoneVolume targetVolume =
          targetClient.getObjectStore().getVolume(target.getVolumeName());

      OzoneBucket sourceBucket =
          sourceVolume.getBucket(source.getBucketName());
      OzoneBucket targetBucket =
          targetVolume.getBucket(target.getBucketName());

      sourceBucket = OzoneClientUtils.resolveLinkBucket(sourceBucket,
          sourceClient.getObjectStore(), new HashSet<>());
      targetBucket = OzoneClientUtils.resolveLinkBucket(targetBucket,
          targetClient.getObjectStore(), new HashSet<>());
      if (!sourceBucket.isSourcePathExist()) {
        throw new OMException("The source bucket is a dangling bucket, please create the bucket " +
            "first", ResultCodes.BUCKET_NOT_FOUND);
      }
      if (!targetBucket.isSourcePathExist()) {
        throw new OMException("The target bucket is a dangling bucket, please create the bucket " +
            "first", ResultCodes.BUCKET_NOT_FOUND);
      }

      if (!sourceBucket.getBucketLayout().equals(targetBucket.getBucketLayout())) {
        throw new OMException("Source bucket and target bucket layouts are mismatched , source bucket layout: " +
            sourceBucket.getBucketLayout() + ", target bucket layout: " + targetBucket.getBucketLayout() +
            ". Please ensure that the bucket layouts are the same", ResultCodes.TARGET_BUCKET_EXCEPTION);
      }

      if ((sourceBucket.getQuotaInBytes() == OzoneConsts.QUOTA_RESET &&
          targetBucket.getQuotaInBytes() != OzoneConsts.QUOTA_RESET) ||
          (sourceBucket.getQuotaInNamespace() == OzoneConsts.QUOTA_RESET &&
              targetBucket.getQuotaInNamespace() != OzoneConsts.QUOTA_RESET) ||
          (sourceBucket.getQuotaInBytes() > targetBucket.getQuotaInBytes() ||
              sourceBucket.getQuotaInNamespace() > targetBucket.getQuotaInNamespace())) {
        throw new OMException("Target bucket quota is less than the source bucket. " +
            "Please increase the quota of the target bucket", ResultCodes.QUOTA_ERROR);
      }

      // Target bucket cannot be empty
      if (targetBucket.getUsedBytes() != 0 || targetBucket.getUsedNamespace() != 0 ||
          targetBucket.listKeys("").hasNext()) {
        throw new OMException("The target bucket is not empty, " +
            "please remove all the existing objects", ResultCodes.BUCKET_NOT_EMPTY);
      }

      // Target bucket should not be writable except by Ozone admin
      // (Ozone ACL Model V2). This assumes that volume does not have ACLs as well.
      if (targetBucket.getAcls().stream().anyMatch(BucketReplicationCreateSubcommand::containsWritableAcl)) {
        throw new OMException("Target bucket can be written by any non-admin user. " +
            "Please remove all the write permissions", ResultCodes.TARGET_BUCKET_EXCEPTION);
      }

      // Check that no snapshot exist in the source bucket
      String baseSnapshotName = OmBucketReplicationInfo.getBaseSnapshotName(
          targetServiceId, targetBucket.getVolumeName(), targetBucket.getName());
      Iterator<OzoneSnapshot> snapshotIterator = sourceClient.getObjectStore().listSnapshot(
          sourceBucket.getVolumeName(), sourceBucket.getName(), baseSnapshotName, null);

      if (snapshotIterator.hasNext()) {
        throw new OMException("Cannot start bucket replication since there is a leftover bucket snapshot(s) used " +
            "by previous replications, please delete them first", ResultCodes.SOURCE_BUCKET_EXCEPTION);
      }

      sourceClient.getProxy().createBucketReplication(sourceBucket.getVolumeName(), sourceBucket.getName(),
          targetServiceId, targetBucket.getVolumeName(), targetBucket.getName());
      System.out.println("Successfully created bucket replication from source bucket " + sourceBucket.getName() +
          " to target bucket " + targetBucket.getName());
    }
    return null;
  }

  private static boolean containsWritableAcl(OzoneAcl ozoneAcl) {
    List<ACLType> aclTypes = ozoneAcl.getAclList();
    for (ACLType aclType : aclTypes) {
      if (aclType.equals(ACLType.WRITE) || aclType.equals(ACLType.WRITE_ACL) ||
          aclType.equals(ACLType.CREATE) || aclType.equals(ACLType.DELETE) ||
          aclType.equals(ACLType.ALL)) {
        return true;
      }
    }
    return false;
  }
}
