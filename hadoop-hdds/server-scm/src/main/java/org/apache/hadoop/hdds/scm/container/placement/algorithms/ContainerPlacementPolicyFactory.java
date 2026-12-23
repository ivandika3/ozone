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

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.scm.PlacementPolicy;
import org.apache.hadoop.hdds.scm.ScmConfigKeys;
import org.apache.hadoop.hdds.scm.dc.DataCenterManager;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.net.NetworkTopology;
import org.apache.hadoop.hdds.scm.node.NodeManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A factory to create container placement instance based on configuration
 * property {@link ScmConfigKeys#OZONE_SCM_CONTAINER_PLACEMENT_IMPL_KEY} and
 * property {@link ScmConfigKeys#OZONE_SCM_CONTAINER_PLACEMENT_EC_IMPL_KEY}.
 */
public final class ContainerPlacementPolicyFactory {
  private static final Logger LOG =
      LoggerFactory.getLogger(ContainerPlacementPolicyFactory.class);

  private static final Class<? extends PlacementPolicy>
      OZONE_SCM_CONTAINER_PLACEMENT_IMPL_DEFAULT =
      SCMContainerPlacementRackAware.class;
  private static final Class<? extends PlacementPolicy>
      OZONE_SCM_CONTAINER_PLACEMENT_EC_IMPL_DEFAULT =
      SCMContainerPlacementRackScatter.class;

  private ContainerPlacementPolicyFactory() {
  }

  public static PlacementPolicy getPolicy(
      ConfigurationSource conf, final NodeManager nodeManager,
      final DataCenterManager dataCenterManager, NetworkTopology clusterMap,
      final boolean fallback, SCMContainerPlacementMetrics metrics)
      throws SCMException {
    final Class<? extends PlacementPolicy> placementClass = conf
        .getClass(ScmConfigKeys.OZONE_SCM_CONTAINER_PLACEMENT_IMPL_KEY,
            OZONE_SCM_CONTAINER_PLACEMENT_IMPL_DEFAULT,
            PlacementPolicy.class);
    return getPolicyInternal(placementClass, conf, nodeManager, dataCenterManager,
        clusterMap, fallback, metrics);
  }

  public static PlacementPolicy getPolicy(
      ConfigurationSource conf, final NodeManager nodeManager,
      NetworkTopology clusterMap, final boolean fallback,
      SCMContainerPlacementMetrics metrics) throws SCMException {
    final Class<? extends PlacementPolicy> placementClass = conf
        .getClass(ScmConfigKeys.OZONE_SCM_CONTAINER_PLACEMENT_IMPL_KEY,
            OZONE_SCM_CONTAINER_PLACEMENT_IMPL_DEFAULT,
            PlacementPolicy.class);
    return getPolicyInternal(placementClass, conf, nodeManager, clusterMap,
        fallback, metrics);
  }

  public static PlacementPolicy getECPolicy(
      ConfigurationSource conf, final NodeManager nodeManager,
      final DataCenterManager dataCenterManager, NetworkTopology clusterMap,
      final boolean fallback, SCMContainerPlacementMetrics metrics)
      throws SCMException {
    final Class<? extends PlacementPolicy> placementClass = conf
        .getClass(ScmConfigKeys.OZONE_SCM_CONTAINER_PLACEMENT_EC_IMPL_KEY,
            OZONE_SCM_CONTAINER_PLACEMENT_EC_IMPL_DEFAULT,
            PlacementPolicy.class);
    return getPolicyInternal(placementClass, conf, nodeManager, dataCenterManager,
        clusterMap, fallback, metrics);
  }

  public static PlacementPolicy getECPolicy(
      ConfigurationSource conf, final NodeManager nodeManager,
      NetworkTopology clusterMap, final boolean fallback,
      SCMContainerPlacementMetrics metrics) throws SCMException {
    final Class<? extends PlacementPolicy> placementClass = conf
        .getClass(ScmConfigKeys.OZONE_SCM_CONTAINER_PLACEMENT_EC_IMPL_KEY,
            OZONE_SCM_CONTAINER_PLACEMENT_EC_IMPL_DEFAULT,
            PlacementPolicy.class);
    return getPolicyInternal(placementClass, conf, nodeManager, clusterMap,
        fallback, metrics);
  }

  private static PlacementPolicy getPolicyInternal(
      Class<? extends PlacementPolicy> placementClass,
      ConfigurationSource conf, final NodeManager nodeManager,
      NetworkTopology clusterMap, final boolean fallback,
      SCMContainerPlacementMetrics metrics) throws SCMException {
    return getPolicyInternal(placementClass, conf, nodeManager, null,
        clusterMap, fallback, metrics);
  }

  /**
   * Creates the placement policy with
   * constructor(NodeManager, DataCenterManager, ConfigurationSource, NetworkTopology, boolean,
   * SCMContainerPlacementMetrics) if the class has one, otherwise with
   * constructor(NodeManager, ConfigurationSource, NetworkTopology, boolean, SCMContainerPlacementMetrics).
   */
  private static PlacementPolicy getPolicyInternal(
      Class<? extends PlacementPolicy> placementClass,
      ConfigurationSource conf, final NodeManager nodeManager,
      final DataCenterManager dataCenterManager,
      NetworkTopology clusterMap, final boolean fallback,
      SCMContainerPlacementMetrics metrics) throws SCMException {
    try {
      Constructor<? extends PlacementPolicy> constructor = placementClass.getDeclaredConstructor(
          NodeManager.class, DataCenterManager.class, ConfigurationSource.class,
          NetworkTopology.class, boolean.class, SCMContainerPlacementMetrics.class);
      LOG.info("Create container placement policy of type {}", placementClass.getCanonicalName());
      return newInstance(placementClass, constructor,
          nodeManager, dataCenterManager, conf, clusterMap, fallback, metrics);
    } catch (NoSuchMethodException e) {
      // Fall back to the constructor without DataCenterManager.
    }

    Constructor<? extends PlacementPolicy> constructor;
    try {
      constructor = placementClass.getDeclaredConstructor(NodeManager.class,
          ConfigurationSource.class, NetworkTopology.class, boolean.class,
          SCMContainerPlacementMetrics.class);
      LOG.info("Create container placement policy of type {}",
              placementClass.getCanonicalName());
    } catch (NoSuchMethodException e) {
      String msg = "Failed to find constructor(NodeManager, Configuration, " +
          "NetworkTopology, boolean) for class " +
          placementClass.getCanonicalName();
      LOG.error(msg);
      throw new SCMException(msg,
          SCMException.ResultCodes.FAILED_TO_INIT_CONTAINER_PLACEMENT_POLICY);
    }
    return newInstance(placementClass, constructor, nodeManager, conf, clusterMap, fallback, metrics);
  }

  private static PlacementPolicy newInstance(Class<? extends PlacementPolicy> placementClass,
      Constructor<? extends PlacementPolicy> constructor, Object... args) {
    try {
      return constructor.newInstance(args);
    } catch (Exception e) {
      String errorMessage = e.getMessage();
      if (e instanceof InvocationTargetException) {
        errorMessage = ((InvocationTargetException) e).getTargetException()
            .getMessage();
      }
      throw new RuntimeException("Failed to instantiate class " +
          placementClass.getCanonicalName() + " for " + errorMessage);
    }
  }
}
