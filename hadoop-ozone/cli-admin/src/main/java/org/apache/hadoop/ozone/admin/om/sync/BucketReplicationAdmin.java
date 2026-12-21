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

import org.apache.hadoop.hdds.cli.AdminSubcommand;
import org.apache.hadoop.hdds.cli.HddsVersionProvider;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.admin.om.OMAdmin;
import picocli.CommandLine;

/**
 * Handle of OM bucket replication commands.
 */
@CommandLine.Command(
    name = "bucket-replication",
    description = "OM bucket replication related operations",
    mixinStandardHelpOptions = true,
    versionProvider = HddsVersionProvider.class,
    subcommands = {
        BucketReplicationCreateSubcommand.class,
        BucketReplicationDeleteSubcommand.class,
        BucketReplicationGetSubcommand.class,
        BucketReplicationListSubcommand.class,
    }
)
public class BucketReplicationAdmin implements AdminSubcommand {

  protected static final String OZONE_BUCKET_SERVICE_URI_DESCRIPTION =
      "Ozone URI could start with o3:// or without prefix. URI must contain " +
          "only valid serviceId that exists in the Ozone config file. The source " +
          "and target bucket cannot refer to the same bucket. " +
          "It is recommended that the bucket is NOT a linked bucket.";

  @CommandLine.ParentCommand
  private OMAdmin parent;

  public OMAdmin getParent() {
    return parent;
  }

  protected OzoneConfiguration getOzoneConf() {
    return parent.getParent().getOzoneConf();
  }

}
