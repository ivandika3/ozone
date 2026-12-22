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

package org.apache.hadoop.hdds.scm.pipeline;

import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_PIPELINE_PLACEMENT_EC_IMPL_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_PIPELINE_PLACEMENT_IMPL_KEY;

import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.protocol.proto.HddsProtos.ReplicationType;
import org.apache.hadoop.hdds.scm.PlacementPolicy;
import org.apache.hadoop.hdds.scm.ScmConfigKeys;
import org.apache.hadoop.hdds.scm.dc.DataCenterManager;
import org.apache.hadoop.hdds.scm.node.NodeManager;

/**
 * Pipeline placement factor for pipeline providers to create placement instance
 * based on configuration property.
 * {@link ScmConfigKeys#OZONE_SCM_PIPELINE_PLACEMENT_IMPL_KEY}
 */
public final class PipelinePlacementPolicyFactory {

  private PipelinePlacementPolicyFactory() {
  }

  /**
   * @param replicationType The default {@link PipelinePlacementPolicy} only counts the pipelines with this type
   *                        for the pipeline limit.
   */
  public static PlacementPolicy getPolicy(NodeManager nodeManager, PipelineStateManager stateManager,
      ConfigurationSource conf, ReplicationType replicationType) {
    return getPolicy(nodeManager, stateManager, null, conf, replicationType);
  }

  /**
   * Same as {@link #getPolicy(NodeManager, PipelineStateManager, ConfigurationSource, ReplicationType)}
   * but also passes the {@link DataCenterManager} to the policies supporting it, i.e. the policies having a
   * constructor(NodeManager, PipelineStateManager, DataCenterManager, ConfigurationSource, ReplicationType).
   */
  public static PlacementPolicy getPolicy(NodeManager nodeManager, PipelineStateManager stateManager,
      DataCenterManager dataCenterManager, ConfigurationSource conf, ReplicationType replicationType) {
    final Class<? extends PlacementPolicy> clazz
        = conf.getClass(OZONE_SCM_PIPELINE_PLACEMENT_IMPL_KEY,
        PipelinePlacementPolicy.class, PlacementPolicy.class);
    return getPolicy(clazz, nodeManager, stateManager, dataCenterManager, conf, replicationType);
  }

  /**
   * @return the EC pipeline placement policy configured by
   * {@link ScmConfigKeys#OZONE_SCM_PIPELINE_PLACEMENT_EC_IMPL_KEY}, or null if it is not configured.
   */
  public static PlacementPolicy getECPolicy(NodeManager nodeManager, PipelineStateManager stateManager,
      DataCenterManager dataCenterManager, ConfigurationSource conf) {
    final Class<? extends PlacementPolicy> clazz
        = conf.getClass(OZONE_SCM_PIPELINE_PLACEMENT_EC_IMPL_KEY, null, PlacementPolicy.class);
    if (clazz == null) {
      return null;
    }
    return getPolicy(clazz, nodeManager, stateManager, dataCenterManager, conf, ReplicationType.EC);
  }

  private static PlacementPolicy getPolicy(Class<? extends PlacementPolicy> clazz, NodeManager nodeManager,
      PipelineStateManager stateManager, DataCenterManager dataCenterManager, ConfigurationSource conf,
      ReplicationType replicationType) {
    if (clazz == PipelinePlacementPolicy.class) {
      return new PipelinePlacementPolicy(nodeManager, stateManager, conf, replicationType);
    }

    try {
      return clazz.getDeclaredConstructor(NodeManager.class, PipelineStateManager.class,
              DataCenterManager.class, ConfigurationSource.class, ReplicationType.class)
          .newInstance(nodeManager, stateManager, dataCenterManager, conf, replicationType);
    } catch (NoSuchMethodException e) {
      // Fall back to the constructor without DataCenterManager.
    } catch (Exception e) {
      throw new RuntimeException("Failed to getPolicy for " + clazz, e);
    }

    try {
      return clazz.getDeclaredConstructor(NodeManager.class,
              PipelineStateManager.class, ConfigurationSource.class)
          .newInstance(nodeManager, stateManager, conf);
    } catch (Exception e) {
      throw new RuntimeException("Failed to getPolicy for " + clazz, e);
    }
  }
}
