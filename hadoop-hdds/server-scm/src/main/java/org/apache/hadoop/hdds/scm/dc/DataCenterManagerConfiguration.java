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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterHostEntry;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterManagerConfigurationProto;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * This class contains configuration values for the DataCenterManager.
 */
public class DataCenterManagerConfiguration {

  public static final Logger LOG =
      LoggerFactory.getLogger(DataCenterManagerConfiguration.class);

  private Map<String, List<String>> hostMap;
  private List<String> shadow;
  private List<String> autoShadow;

  public DataCenterManagerConfiguration() {
    hostMap = new HashMap<>();
    shadow = new ArrayList<>();
    autoShadow = new ArrayList<>();
  }

  public Map<String, List<String>> getHostMap() {
    return hostMap;
  }

  public void setHostMap(Map<String, List<String>> hostMap) {
    this.hostMap = hostMap;
  }

  public List<String> getShadow() {
    return Collections.unmodifiableList(shadow);
  }

  public void setShadow(List<String> shadow) {
    this.shadow = shadow == null ? new ArrayList<>() : new ArrayList<>(new LinkedHashSet<>(shadow));
  }

  public List<String> getAutoShadow() {
    return Collections.unmodifiableList(autoShadow);
  }

  public void setAutoShadow(List<String> autoShadow) {
    this.autoShadow = autoShadow == null ? new ArrayList<>() : new ArrayList<>(new LinkedHashSet<>(autoShadow));
  }

  public List<String> getEffectiveShadow() {
    LinkedHashSet<String> effectiveShadow = new LinkedHashSet<>(shadow);
    effectiveShadow.addAll(autoShadow);
    return new ArrayList<>(effectiveShadow);
  }

  DataCenterManagerConfigurationProto.Builder toProtobufBuilder() {
    DataCenterManagerConfigurationProto.Builder builder =
        DataCenterManagerConfigurationProto.newBuilder();

    for (Map.Entry<String, List<String>> entry : hostMap.entrySet()) {
      DataCenterHostEntry hostEntry = DataCenterHostEntry.newBuilder()
          .setSourceDc(entry.getKey())
          .addAllHostDc(entry.getValue())
          .build();
      builder.addHostEntry(hostEntry);
    }

    builder.addAllShadowDc(shadow);
    builder.addAllAutoShadowDc(autoShadow);
    return builder;
  }

  DataCenterManagerConfiguration copy() {
    return fromProtobuf(toProtobufBuilder().build());
  }

  static DataCenterManagerConfiguration fromProtobuf(
      DataCenterManagerConfigurationProto proto) {
    DataCenterManagerConfiguration configuration = new DataCenterManagerConfiguration();

    if (proto != null) {
      for (DataCenterHostEntry entry : proto.getHostEntryList()) {
        configuration.getHostMap().put(entry.getSourceDc(), entry.getHostDcList());
      }
      configuration.setShadow(proto.getShadowDcList());
      configuration.setAutoShadow(proto.getAutoShadowDcList());
    }

    return configuration;
  }

  @Override
  public String toString() {
    return "DataCenterManagerConfiguration{" +
        "hostMap=" + hostMap +
        ", shadow=" + shadow +
        ", autoShadow=" + autoShadow +
        '}';
  }
}
