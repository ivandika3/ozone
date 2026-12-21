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

package org.apache.hadoop.ozone.client;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.ozone.OmUtils;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.om.exceptions.OMException.ResultCodes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A class to store the Ozone clients to connect to source and target services.
 */
public class OzoneClientProvider {

  private static final Logger LOG = LoggerFactory.getLogger(OzoneClientProvider.class);

  private final Map<String, OzoneClient> ozoneClients;
  // TODO(BR): Unlike normal client, we can change the default configuration
  //  "ozone.client.failover.max.attempts" and "ozone.client.wait.between.retries.millis=2000"
  private final ConfigurationSource config;

  public OzoneClientProvider(ConfigurationSource config) {
    this.config = config;
    ozoneClients = new ConcurrentHashMap<>();
  }

  public OzoneClient getOzoneClient(String omServiceId) throws OMException {
    OzoneClient ozoneClient = ozoneClients.computeIfAbsent(omServiceId, (serviceId) -> {
      try {
        if (OmUtils.isOmHAServiceId(config, omServiceId)) {
          return OzoneClientFactory.getRpcClient(omServiceId, config);
        } else {
          // This should only be triggered for unit tests
          return OzoneClientFactory.getRpcClient(config);
        }
      } catch (IOException e) {
        LOG.warn("Not able to create rpcClient for service={}", omServiceId, e);
        return null;
      }
    });
    if (ozoneClient == null) {
      throw new OMException("Not able to create rpcClient for service " + omServiceId,
          ResultCodes.OZONE_CLIENT_CREATION_ERROR);
    }
    return ozoneClient;
  }

  public void stop() {
    LOG.info("Shutting down {}", this.getClass().getSimpleName());
    ozoneClients.forEach((serviceId, client) -> {
      try {
        client.close();
      } catch (IOException e) {
        LOG.warn("Unable to close client for service {}", serviceId);
      }
    });
    ozoneClients.clear();
  }
}
