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
import java.util.concurrent.Callable;
import org.apache.hadoop.hdds.cli.HddsVersionProvider;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.server.JsonUtils;
import org.apache.hadoop.ozone.client.BucketReplicationIterator;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientUtils;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;
import org.apache.hadoop.ozone.shell.ListPaginationOptions;
import org.apache.hadoop.ozone.shell.OzoneAddress;
import org.apache.hadoop.ozone.shell.PrefixFilterOption;
import org.apache.hadoop.ozone.shell.bucket.BucketUri;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Parameters;

/**
 * Command to list bucket replication info.
 */
@Command(
    name = "list",
    description = "List bucket replication under a bucket",
    mixinStandardHelpOptions = true,
    versionProvider = HddsVersionProvider.class)
public class BucketReplicationListSubcommand implements Callable<Void> {

  @CommandLine.ParentCommand
  private BucketReplicationAdmin parent;

  @Parameters(index = "0", arity = "1..1",
      description = "The URI of the source bucket to sync from.\n" +
          OZONE_BUCKET_SERVICE_URI_DESCRIPTION,
      converter = BucketUri.class)
  private OzoneAddress source;

  @CommandLine.Mixin
  private ListPaginationOptions listOptions;

  @CommandLine.Mixin
  private PrefixFilterOption prefixFilter;

  @Override
  public Void call() throws Exception {

    OzoneConfiguration conf = parent.getOzoneConf();
    source.ensureHostIsServiceId(conf);

    int limit = listOptions.getLimit();

    try (OzoneClient sourceClient = source.createClient(conf)) {
      OzoneVolume sourceVolume =
          sourceClient.getObjectStore().getVolume(source.getVolumeName());
      OzoneBucket sourceBucket =
          sourceVolume.getBucket(source.getBucketName());
      sourceBucket = OzoneClientUtils.resolveLinkBucket(sourceBucket,
          sourceClient.getObjectStore(), new HashSet<>());

      Iterator<? extends OmBucketReplicationInfo> bucketReplicationIterator =
          new BucketReplicationIterator(sourceClient.getProxy(),
              sourceBucket.getVolumeName(), sourceBucket.getName(), prefixFilter.getPrefix(),
              listOptions.getStartItem());

      int counter = 0;
      while (limit > counter && bucketReplicationIterator.hasNext()) {
        OmBucketReplicationInfo bucketReplicationInfo = bucketReplicationIterator.next();
        System.out.println(JsonUtils.toJsonStringWithDefaultPrettyPrinter(bucketReplicationInfo));
        counter++;
      }

      // More bucket replication were returned notify about max length
      if (bucketReplicationIterator.hasNext()) {
        System.out.println("Listing first " + limit + " entries of the " +
            "result. Use --length (-l) to override max returned bucket replications.");
      }
    }
    return null;
  }

}

