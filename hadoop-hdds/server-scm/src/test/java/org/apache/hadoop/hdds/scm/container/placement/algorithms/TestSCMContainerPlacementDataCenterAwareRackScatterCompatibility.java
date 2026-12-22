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

package org.apache.hadoop.hdds.scm.container.placement.algorithms;

import static org.mockito.Mockito.mock;

import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.scm.dc.DataCenterManager;
import org.apache.hadoop.hdds.scm.net.NetConstants;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.NodeSchema;
import org.apache.hadoop.hdds.scm.node.NodeManager;

/**
 * Reuse all RackScatter tests against DC-aware RackScatter.
 *
 * <p>This class forces a single-DC topology so all replicas are in the
 * preferred DC, and validates behavior is consistent with RackScatter.
 */
public class TestSCMContainerPlacementDataCenterAwareRackScatterCompatibility
    extends TestSCMContainerPlacementRackScatter {

  @Override
  protected NodeSchema[] getNodeSchemas() {
    return new NodeSchema[] {
        NetConstants.ROOT_SCHEMA,
        NetConstants.DATACENTER_SCHEMA,
        NetConstants.RACK_SCHEMA,
        NetConstants.LEAF_SCHEMA
    };
  }

  @Override
  protected String getNodeNetworkLocation(int index, int nodesPerRack) {
    return "/d1/rack" + (index / nodesPerRack);
  }

  @Override
  protected String getNodeNetworkLocationForRack(int rackIndex) {
    return "/d1/rack" + rackIndex;
  }

  @Override
  protected String getDefaultNetworkLocation() {
    return "/d1" + NetConstants.DEFAULT_RACK;
  }

  @Override
  protected SCMContainerPlacementRackScatter createPolicy(NodeManager nodeMgr, OzoneConfiguration config,
      NetworkTopology topology, boolean fallback, SCMContainerPlacementMetrics placementMetrics) {
    return new SCMContainerPlacementDataCenterAwareRackScatter(
        nodeMgr, mock(DataCenterManager.class), config, topology, fallback, placementMetrics);
  }
}
