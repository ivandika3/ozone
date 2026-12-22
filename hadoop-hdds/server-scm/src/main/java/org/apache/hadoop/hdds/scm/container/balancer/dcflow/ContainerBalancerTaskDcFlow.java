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

package org.apache.hadoop.hdds.scm.container.balancer.dcflow;

import static org.apache.hadoop.hdds.scm.PlacementPolicyDataCenterAwareUtils.isNodeInDataCenter;
import static org.apache.hadoop.hdds.scm.net.NetConstants.PATH_SEPARATOR_STR;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.scm.container.balancer.ContainerBalancer;
import org.apache.hadoop.hdds.scm.container.balancer.ContainerBalancerConfiguration;
import org.apache.hadoop.hdds.scm.container.balancer.ContainerBalancerMetrics;
import org.apache.hadoop.hdds.scm.container.balancer.ContainerBalancerTask;
import org.apache.hadoop.hdds.scm.container.placement.algorithms.SCMContainerPlacementDcFlow;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.Node;
import org.apache.hadoop.hdds.scm.node.DatanodeUsageInfo;
import org.apache.hadoop.hdds.scm.server.StorageContainerManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Container balancer task that migrates containers from the source data
 * center to the target data center of {@link SCMContainerPlacementDcFlow}.
 * <p>
 * In each iteration, all the healthy, in-service datanodes of the source data
 * center are potential sources and all those of the target data center are
 * potential targets, regardless of the utilization threshold. Containers are
 * selected and moved as by {@link ContainerBalancerTask}, and a target is
 * skipped if the move would break an active DR assignment of the container.
 */
public class ContainerBalancerTaskDcFlow extends ContainerBalancerTask {

  private static final Logger LOG = LoggerFactory.getLogger(ContainerBalancerTaskDcFlow.class);

  private final NetworkTopology networkTopology;
  private final String sourceDataCenter;
  private final String targetDataCenter;

  public ContainerBalancerTaskDcFlow(StorageContainerManager scm, int nextIterationIndex,
      ContainerBalancer containerBalancer, ContainerBalancerMetrics metrics, ContainerBalancerConfiguration config,
      boolean delayStart, SCMContainerPlacementDcFlow placementPolicy) {
    super(scm, nextIterationIndex, containerBalancer, metrics, config, delayStart);
    this.networkTopology = Objects.requireNonNull(scm.getClusterMap(), "networkTopology");
    this.sourceDataCenter = placementPolicy.getSourceDataCenter();
    this.targetDataCenter = placementPolicy.getTargetDataCenter();
    setFindTargetStrategy(new FindTargetGreedyDcFlow(scm.getContainerManager(),
        scm.getPlacementPolicyValidateProxy(), scm.getScmNodeManager(), scm.getScmDRReplicationManager()));
  }

  @Override
  protected boolean identifyUnbalancedNodes(List<DatanodeUsageInfo> datanodeUsageInfos) {
    // a data center is removed from the network topology when all its datanodes are removed
    Node sourceDataCenterNode = networkTopology.getNode(PATH_SEPARATOR_STR + sourceDataCenter);
    Node targetDataCenterNode = networkTopology.getNode(PATH_SEPARATOR_STR + targetDataCenter);
    List<DatanodeUsageInfo> sources = new ArrayList<>();
    List<DatanodeUsageInfo> targets = new ArrayList<>();
    for (DatanodeUsageInfo datanodeUsageInfo : datanodeUsageInfos) {
      DatanodeDetails datanode = datanodeUsageInfo.getDatanodeDetails();
      if (isNodeInDataCenter(datanode, sourceDataCenterNode)) {
        sources.add(datanodeUsageInfo);
      } else if (isNodeInDataCenter(datanode, targetDataCenterNode)) {
        targets.add(datanodeUsageInfo);
      }
    }

    if (sources.isEmpty() || targets.isEmpty()) {
      String detail = String.format("Found %d Datanodes in source data center %s and %d Datanodes in target data "
          + "center %s.", sources.size(), sourceDataCenter, targets.size(), targetDataCenter);
      LOG.info("Cannot migrate containers between data centers. {}", detail);
      setInitializationFailureDetail(detail);
      return false;
    }

    LOG.info("Container Balancer will migrate containers from {} Datanodes in source data center {} to {} " +
        "Datanodes in target data center {}.", sources.size(), sourceDataCenter, targets.size(), targetDataCenter);
    // no utilization limits: sources can be emptied, and targets can be filled up to their capacity
    setPotentialSourcesAndTargets(sources, targets, 0, 1);
    return true;
  }
}
