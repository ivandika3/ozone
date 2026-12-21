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
import java.util.concurrent.Callable;
import org.apache.hadoop.hdds.cli.HddsVersionProvider;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientUtils;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.apache.hadoop.ozone.shell.OzoneAddress;
import org.apache.hadoop.ozone.shell.bucket.BucketUri;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Parameters;

/**
 * Command to delete bucket replication.
 */
@Command(
    name = "delete",
    description = "Delete a bucket replication if it exists. " +
        "The new bucket replication will start automatically after creation.",
    mixinStandardHelpOptions = true,
    versionProvider = HddsVersionProvider.class)
public class BucketReplicationDeleteSubcommand implements Callable<Void> {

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

    try (OzoneClient sourceClient = source.createClient(conf);
         OzoneClient targetClient = target.createClient(conf)) {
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
        throw new OMException("The source bucket is a dangling bucket" +
            "first", ResultCodes.BUCKET_NOT_FOUND);
      }
      if (!targetBucket.isSourcePathExist()) {
        throw new OMException("The target bucket is a dangling bucket" +
            "first", ResultCodes.BUCKET_NOT_FOUND);
      }

      sourceClient.getProxy().deleteBucketReplication(sourceBucket.getVolumeName(), sourceBucket.getName(),
          targetServiceId, targetBucket.getVolumeName(), targetBucket.getName());
      System.out.println("Successfully deleted bucket replication with source bucket " +
          sourceBucket.getName() + " and target bucket " + targetBucket.getName());
    }
    return null;
  }
}
