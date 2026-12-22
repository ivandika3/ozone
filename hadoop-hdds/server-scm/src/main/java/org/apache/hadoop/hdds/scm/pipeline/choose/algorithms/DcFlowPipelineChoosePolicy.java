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

package org.apache.hadoop.hdds.scm.pipeline.choose.algorithms;

import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_SOURCE_DC;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_TARGET_DC;
import static org.apache.hadoop.hdds.scm.net.NetConstants.PATH_SEPARATOR_STR;

import com.google.common.annotations.VisibleForTesting;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.scm.PipelineChoosePolicy;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.Node;
import org.apache.hadoop.hdds.scm.node.NodeManager;

/**
 * The pipeline choose policy for locality sensitive clients while containers
 * are migrated between data centers: clients located in the source data
 * center prefer the pipelines of the target data center.
 */
public class DcFlowPipelineChoosePolicy extends LocalitySensitivePipelineChoosePolicy {

  private String sourceDataCenterPath;
  private String targetDataCenterPath;

  @Override
  public PipelineChoosePolicy init(NodeManager nodeManager, ConfigurationSource conf) {
    String sourceDataCenter = conf.getTrimmed(OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_SOURCE_DC, "");
    String targetDataCenter = conf.getTrimmed(OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_TARGET_DC, "");
    if (sourceDataCenter.isEmpty() || targetDataCenter.isEmpty()) {
      throw new IllegalArgumentException("DC flow pipeline choose policy requires both "
          + OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_SOURCE_DC + " and " + OZONE_SCM_CONTAINER_PLACEMENT_DCFLOW_TARGET_DC
          + " to be configured.");
    }
    sourceDataCenterPath = PATH_SEPARATOR_STR + sourceDataCenter;
    targetDataCenterPath = PATH_SEPARATOR_STR + targetDataCenter;
    return init(nodeManager);
  }

  @Override
  @VisibleForTesting
  public Node getCheckScope(String loc, NetworkTopology topology) {
    if (sourceDataCenterPath != null && targetDataCenterPath != null) {
      Node sourceDataCenterNode = topology.getNode(sourceDataCenterPath);
      Node targetDataCenterNode = topology.getNode(targetDataCenterPath);
      if (sourceDataCenterNode != null && targetDataCenterNode != null && sourceDataCenterNode.isAncestor(loc)) {
        return targetDataCenterNode;
      }
    }
    return super.getCheckScope(loc, topology);
  }
}
