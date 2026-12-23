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

package org.apache.hadoop.ozone.container.dr;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.PrivilegedExceptionAction;
import java.util.Collections;
import java.util.HashMap;
import org.apache.hadoop.hdds.client.RatisReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationFactor;
import org.apache.hadoop.hdds.client.ReplicationType;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos;
import org.apache.hadoop.hdds.scm.container.ContainerID;
import org.apache.hadoop.hdds.scm.container.ContainerInfo;
import org.apache.hadoop.hdds.scm.container.dr.SCMDRReplicationConfig;
import org.apache.hadoop.hdds.scm.server.StorageContainerManager;
import org.apache.hadoop.ozone.client.BucketArgs;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientFactory;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.client.io.OzoneOutputStream;
import org.apache.hadoop.ozone.om.OMConfigKeys;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DROption;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.ozone.test.tag.Slow;
import org.junit.jupiter.api.Test;

@Slow("HDDS-18228")
class TestBucketLevelDR extends CrossDcDRReplicationPipelineTestBase {
  @Test
  void overridesDefaultsAndClusterPermissionControlOnlyNewAllocations() throws Exception {
    OzoneVolume volume = client.getObjectStore().getVolume("vol");
    volume.createBucket("inherited");
    OzoneBucket inherited = volume.getBucket("inherited");
    assertThat(inherited.getDrEnabled()).isNull();
    verifyDrOverridesFollowExistingBucketPermissions();
    ContainerInfo ordinary = write(inherited, "default-off");
    assertThat(ordinary.isDrEnabled()).isFalse();
    ContainerInfo protectedData = write(bucket, "explicit-on");
    assertThat(protectedData.isDrEnabled()).isTrue();
    assertThat(protectedData.getPipelineID()).isNotEqualTo(ordinary.getPipelineID());

    volume.createBucket("linked", BucketArgs.newBuilder().setSourceVolume("vol").setSourceBucket("bucket").build());
    assertThat(write(volume.getBucket("linked"), "linked-on").isDrEnabled()).isTrue();
    bucket.setDrOption(DROption.DR_DISABLED);
    assertThat(write(bucket, "explicit-off").isDrEnabled()).isFalse();
    assertThat(cluster.getScmLeader().getContainerManager()
        .getContainer(protectedData.containerID()).isDrEnabled()).isTrue();
    assertThat(volume.getBucket("bucket").getDrEnabled()).isFalse();

    for (OzoneManager om : cluster.getOzoneManagersList()) {
      om.getReconfigurationHandler().reconfigureProperty(OMConfigKeys.OZONE_OM_DR_DEFAULT_ENABLED, "true");
    }
    assertThat(write(inherited, "default-on").isDrEnabled()).isTrue();
    assertThat(volume.getBucket("inherited").getDrEnabled()).isNull();
    assertThat(write(bucket, "opt-out").isDrEnabled()).isFalse();
    bucket.setDrOption(DROption.DR_UNSET);
    assertThat(volume.getBucket("bucket").getDrEnabled()).isNull();
    assertThat(write(bucket, "reset").isDrEnabled()).isTrue();

    for (StorageContainerManager scm : cluster.getStorageContainerManagersList()) {
      scm.getReconfigurationHandler().reconfigureProperty(SCMDRReplicationConfig.PIPELINE_LIMIT, "1");
    }
    IOException full = assertThrows(IOException.class, () -> cluster.getScmLeader().getPipelineManager()
        .createPipeline(RatisReplicationConfig.getInstance(HddsProtos.ReplicationFactor.THREE), true));
    assertThat(full).hasMessageContaining("DR pipeline limit");
    assertThat(cluster.getStorageContainerLocationClient().getDRReport(0, 0, 0, "active",
        Collections.emptyList()).getReport().getDrPipelineLimit()).isEqualTo(1);

    volume.createBucket("enabled", BucketArgs.newBuilder().setDrOption(DROption.DR_ENABLED).build());
    volume.createBucket("disabled", BucketArgs.newBuilder().setDrOption(DROption.DR_DISABLED).build());
    cluster.restartOzoneManager();
    cluster.waitForClusterToBeReady();
    assertThat(volume.getBucket("enabled").getDrEnabled()).isTrue();
    assertThat(volume.getBucket("disabled").getDrEnabled()).isFalse();
    assertThat(volume.getBucket("bucket").getDrEnabled()).isNull();
    assertThat(write(volume.getBucket("enabled"), "after-om-restart").isDrEnabled()).isTrue();
    assertThat(write(volume.getBucket("disabled"), "after-om-restart").isDrEnabled()).isFalse();

    cluster.restartStorageContainerManager(cluster.getScmLeader(), true);
    assertThat(cluster.getStorageContainerLocationClient().getDRReport(0, 0, 0, "active",
        Collections.emptyList()).getReport().getDrPipelineLimit()).isEqualTo(1);
    assertThat(cluster.getScmLeader().getContainerManager()
        .getContainer(protectedData.containerID()).isDrEnabled()).isTrue();
    assertThat(write(volume.getBucket("enabled"), "after-scm-failover").isDrEnabled()).isTrue();

    cluster.getStorageContainerLocationClient().setDRFeatureFlag(false);
    assertThat(write(bucket, "cluster-off").isDrEnabled()).isFalse();
    assertThat(cluster.getScmLeader().getConfiguration().getInt(SCMDRReplicationConfig.PIPELINE_LIMIT, 0)).isEqualTo(1);
    try (OzoneOutputStream out = bucket.createKey("factor-one-while-disabled", 1,
        ReplicationType.RATIS, ReplicationFactor.ONE, new HashMap<>())) {
      out.write(1);
    }
    cluster.getStorageContainerLocationClient().setDRFeatureFlag(true);
    assertThrows(IOException.class, () -> bucket.createKey("factor-one-while-enabled", 1,
        ReplicationType.RATIS, ReplicationFactor.ONE, new HashMap<>()));
  }

  private void verifyDrOverridesFollowExistingBucketPermissions() throws Exception {
    UserGroupInformation.createRemoteUser("non-admin").doAs((PrivilegedExceptionAction<Void>) () -> {
      try (OzoneClient nonAdmin = OzoneClientFactory.getRpcClient(cluster.getConf())) {
        OzoneVolume volume = nonAdmin.getObjectStore().getVolume("vol");
        volume.createBucket("non-admin-ordinary");
        DROption[] options = {DROption.DR_ENABLED, DROption.DR_DISABLED, DROption.DR_UNSET};
        Boolean[] expected = {true, false, null};
        for (int i = 0; i < options.length; i++) {
          String name = "non-admin-dr-" + i;
          volume.createBucket(name, BucketArgs.newBuilder().setDrOption(options[i]).build());
          assertThat(volume.getBucket(name).getDrEnabled()).isEqualTo(expected[i]);
          volume.getBucket("inherited").setDrOption(options[i]);
          assertThat(volume.getBucket("inherited").getDrEnabled()).isEqualTo(expected[i]);
        }
      }
      return null;
    });
  }

  private ContainerInfo write(OzoneBucket target, String name) throws Exception {
    byte[] content = name.getBytes(StandardCharsets.UTF_8);
    try (OzoneOutputStream out = target.createKey(name, content.length,
        ReplicationType.RATIS, ReplicationFactor.THREE, new HashMap<>())) {
      out.write(content);
    }
    long id = target.getKey(name).getOzoneKeyLocations().get(0).getContainerID();
    return cluster.getScmLeader().getContainerManager().getContainer(ContainerID.valueOf(id));
  }
}
