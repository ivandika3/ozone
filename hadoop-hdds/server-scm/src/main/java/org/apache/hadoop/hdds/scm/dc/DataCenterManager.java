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

package org.apache.hadoop.hdds.scm.dc;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterManagerConfigurationProto;
import org.apache.hadoop.hdds.scm.exceptions.SCMException;
import org.apache.hadoop.hdds.scm.ha.SCMContext;
import org.apache.hadoop.hdds.scm.ha.StatefulService;
import org.apache.hadoop.hdds.scm.ha.StatefulServiceDefinition;
import org.apache.hadoop.hdds.scm.server.StorageContainerManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DataCenterManager manages the persisted data center relationships of the
 * cluster: the host map (which data centers host the replicas of a source
 * data center) and the shadow data centers (data centers that should not be
 * used for new writes).
 */
public class DataCenterManager extends StatefulService<DataCenterManagerConfigurationProto> {
  public static final Logger LOG = LoggerFactory.getLogger(DataCenterManager.class);

  private static final String SERVICE_NAME = DataCenterManager.class.getSimpleName();

  public static final StatefulServiceDefinition<DataCenterManagerConfigurationProto> SERVICE_DEFINITION =
      new StatefulServiceDefinition<>(SERVICE_NAME, DataCenterManagerConfigurationProto.parser());

  private StorageContainerManager scm;
  private final SCMContext scmContext;
  private ReentrantLock lock;
  private AtomicReference<DataCenterManagerConfiguration> configRef;
  private AtomicBoolean isRunning;

  public DataCenterManager(StorageContainerManager scm) {
    super(scm.getStatefulServiceStateManager(), SERVICE_DEFINITION);
    this.scm = scm;
    this.scmContext = scm.getScmContext();

    this.lock = new ReentrantLock();
    this.isRunning = new AtomicBoolean(false);
    this.configRef = new AtomicReference<>();
    scm.getSCMServiceManager().register(this);
  }

  @Override
  public void notifyStatusChanged() {
    if (!scmContext.isLeader()) {
      return;
    }
    lock.lock();
    try {
      start();
    } catch (InvalidDataCenterManagerConfigurationException e) {
      LOG.warn("Could not start DataCenterManager on raft/safe-mode " +
          "status change.", e);
    } finally {
      lock.unlock();
    }
  }

  @Override
  public boolean shouldRun() {
    return false;
  }

  @Override
  public void start() throws InvalidDataCenterManagerConfigurationException {
    lock.lock();
    try {
      DataCenterManagerConfigurationProto proto;
      try {
        proto = readConfiguration();
      } catch (IOException e) {
        throw new InvalidDataCenterManagerConfigurationException("Could not " +
            "retrieve persisted configuration while starting " +
            "DataCenterManager as an SCMService. Will not start now.", e);
      }
      DataCenterManagerConfiguration configuration =
          DataCenterManagerConfiguration.fromProtobuf(proto);
      LOG.info("Persisted configuration for DataCenterManager: " + configuration);

      this.configRef.set(configuration);
      this.isRunning.set(true);
    } finally {
      lock.unlock();
    }
  }

  @Override
  public void stop() {
    lock.lock();
    try {
      isRunning.set(false);
    } finally {
      lock.unlock();
    }
  }

  public Map<String, List<String>> getHostMap() throws SCMException {
    checkRunning();
    return configRef.get().getHostMap();
  }

  public void setHostMap(Map<String, List<String>> hostMap) throws IOException, TimeoutException {
    checkRunning();
    LOG.debug("Setting HostMap from " + configRef.get().getHostMap() + " to " + hostMap + ".");
    lock.lock();
    try {
      DataCenterManagerConfiguration conf = configRef.get();
      conf.setHostMap(hostMap);
      configRef.set(conf);
      saveConfiguration(conf.toProtobufBuilder().build());
    } finally {
      lock.unlock();
    }
  }

  public List<String> getShadow() throws SCMException {
    checkRunning();
    return configRef.get().getShadow();
  }

  public void setShadow(List<String> shadow) throws IOException, TimeoutException {
    checkRunning();
    LOG.debug("Setting Shadow from " + configRef.get().getShadow() + " to " + shadow + ".");
    lock.lock();
    try {
      DataCenterManagerConfiguration conf = configRef.get();
      conf.setShadow(shadow);
      configRef.set(conf);
      saveConfiguration(conf.toProtobufBuilder().build());
    } finally {
      lock.unlock();
    }
  }

  void checkRunning() throws SCMException {
    if (!isRunning.get()) {
      throw new SCMException(SCMException.ResultCodes.DATA_CENTER_MANAGER_NOT_READY);
    }
  }

}
