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

import static org.apache.hadoop.hdds.scm.PlacementPolicyDataCenterAwareUtils.matchLocality;

import com.google.common.annotations.VisibleForTesting;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hdds.scm.PipelineRequestInformation;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.net.Node;
import org.apache.hadoop.hdds.scm.pipeline.Pipeline;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The pipeline choose policy for locality sensitive clients.
 */
public class LocalitySensitivePipelineChoosePolicy
    extends RandomPipelineChoosePolicy {

  private static final Logger LOG = LoggerFactory
      .getLogger(LocalitySensitivePipelineChoosePolicy.class);

  @Override
  public Pipeline choosePipeline(List<Pipeline> pipelineList,
      PipelineRequestInformation pri, NetworkTopology networkTopology) {
    // If location is null, randomly return a pipeline
    if (StringUtils.isEmpty(pri.getNetworkLocation())) {
      return super.choosePipeline(pipelineList, pri, networkTopology);
    }

    // We start with rack level, whose ancestorGen is 0 for clientRackNode
    Node checkNode = getCheckScope(pri.getNetworkLocation(), networkTopology);
    List<Pipeline> filtered = new ArrayList<>();
    while (checkNode != null) {
      Node finalCheckNode = checkNode;
      filtered = pipelineList.stream()
          .filter(pipeline -> matchLocality(finalCheckNode, pipeline))
          .collect(Collectors.toList());
      if (filtered.size() != 0) {
        break;
      }
      checkNode = networkTopology.getAncestor(checkNode, 1);
    }

    if (filtered.size() == 0) {
      return super.choosePipeline(pipelineList, pri, networkTopology);
    } else if (filtered.size() > 1) {
      Collections.shuffle(filtered);
    }

    return filtered.get(0);
  }

  @Override
  public int choosePipelineIndex(List<Pipeline> pipelineList,
      PipelineRequestInformation pri, NetworkTopology networkTopology) {
    if (pipelineList == null || pipelineList.isEmpty()) {
      return -1;
    }

    // If location is null, randomly choose a pipeline index.
    if (StringUtils.isEmpty(pri.getNetworkLocation())) {
      return super.choosePipelineIndex(pipelineList, pri, networkTopology);
    }

    // We start with rack level
    Node checkNode = getCheckScope(pri.getNetworkLocation(), networkTopology);
    List<Integer> filteredIndexList = new ArrayList<>();
    while (checkNode != null) {
      final Node finalCheckNode = checkNode;
      for (int i = 0; i < pipelineList.size(); i++) {
        if (matchLocality(finalCheckNode, pipelineList.get(i))) {
          filteredIndexList.add(i);
        }
      }
      if (!filteredIndexList.isEmpty()) {
        break;
      }
      checkNode = networkTopology.getAncestor(checkNode, 1);
    }

    if (filteredIndexList.isEmpty()) {
      return super.choosePipelineIndex(pipelineList, pri, networkTopology);
    } else if (filteredIndexList.size() > 1) {
      Collections.shuffle(filteredIndexList);
    }
    return filteredIndexList.get(0);
  }

  @VisibleForTesting
  public Node getCheckScope(String loc, NetworkTopology topology) {
    String scope = loc;
    if (!loc.startsWith("/")) {
      LOG.error("Location {} not start with /, will check as ROOT.", loc);
      return topology.getNode("/");
    }
    try {
      while (topology.getNode(scope) == null) {
        int lastSlashIndex = scope.lastIndexOf("/");
        scope = scope.substring(0, lastSlashIndex);
      }
    } catch (Exception e) {
      LOG.error("Got exception while getting client's location, return ROOT.",
          e);
      return topology.getNode("/");
    }
    return topology.getNode(scope);
  }

}
