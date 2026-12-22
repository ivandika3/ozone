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

package org.apache.hadoop.hdds.scm.utils;

import static org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterCommandType.CLEAR_AUTO_SHADOW;
import static org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterCommandType.GET_HOST_MAP;
import static org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterCommandType.GET_SHADOW;
import static org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterCommandType.SET_HOST_MAP;
import static org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterCommandType.SET_SHADOW;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterClearAutoShadowRequestProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterCommandRequestProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterGetHostMapRequestProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterGetHostMapResponseProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterGetShadowRequestProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterGetShadowResponseProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterHostEntry;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterSetHostMapRequestProto;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterSetShadowRequestProto;

/**
 * Helpers to build and parse DataCenter command protobuf messages.
 */
public final class DataCenterCommandUtils {

  private DataCenterCommandUtils() {
  }

  public static Map<String, List<String>> getHostMap(DataCenterGetHostMapResponseProto responseProto) {
    Map<String, List<String>> hostMap = new HashMap<>();

    for (DataCenterHostEntry hostEntry : responseProto.getHostEntryList()) {
      hostMap.put(hostEntry.getSourceDc(), hostEntry.getHostDcList());
    }
    return hostMap;
  }

  public static Map<String, List<String>> getHostMap(DataCenterSetHostMapRequestProto requestProto) {
    Map<String, List<String>> hostMap = new HashMap<>();

    for (DataCenterHostEntry hostEntry : requestProto.getHostEntryList()) {
      hostMap.put(hostEntry.getSourceDc(), hostEntry.getHostDcList());
    }
    return hostMap;
  }

  public static List<String> getShadow(DataCenterGetShadowResponseProto responseProto) {
    return responseProto.getShadowDcList();
  }

  public static List<String> getAutoShadow(DataCenterGetShadowResponseProto responseProto) {
    return responseProto.getAutoShadowDcList();
  }

  public static List<String> getEffectiveShadow(DataCenterGetShadowResponseProto responseProto) {
    return responseProto.getEffectiveShadowDcList();
  }

  public static List<String> getShadow(DataCenterSetShadowRequestProto requestProto) {
    return requestProto.getShadowDcList();
  }

  public static DataCenterGetHostMapResponseProto genGetHostMapResponseProto(Map<String, List<String>> hostMap) {
    DataCenterGetHostMapResponseProto.Builder getHostMapBuilder =
        DataCenterGetHostMapResponseProto.newBuilder();
    for (Map.Entry<String, List<String>> entry: hostMap.entrySet()) {
      DataCenterHostEntry hostEntry = DataCenterHostEntry.newBuilder()
          .setSourceDc(entry.getKey())
          .addAllHostDc(entry.getValue())
          .build();
      getHostMapBuilder.addHostEntry(hostEntry);
    }
    return getHostMapBuilder.build();
  }

  public static DataCenterSetHostMapRequestProto genSetHostMapRequestProto(Map<String, List<String>> hostMap) {
    DataCenterSetHostMapRequestProto.Builder setHostMapBuilder =
        DataCenterSetHostMapRequestProto.newBuilder();
    for (Map.Entry<String, List<String>> entry: hostMap.entrySet()) {
      DataCenterHostEntry hostEntry = DataCenterHostEntry.newBuilder()
          .setSourceDc(entry.getKey())
          .addAllHostDc(entry.getValue())
          .build();
      setHostMapBuilder.addHostEntry(hostEntry);
    }
    return setHostMapBuilder.build();
  }

  public static DataCenterGetShadowResponseProto genGetShadowResponseProto(List<String> shadow,
      List<String> autoShadow, List<String> effectiveShadow) {
    return DataCenterGetShadowResponseProto.newBuilder()
        .addAllShadowDc(shadow)
        .addAllAutoShadowDc(autoShadow)
        .addAllEffectiveShadowDc(effectiveShadow)
        .build();
  }

  public static DataCenterSetShadowRequestProto genSetShadowRequestProto(List<String> shadow) {
    return DataCenterSetShadowRequestProto.newBuilder().addAllShadowDc(shadow).build();
  }

  // DataCenterCommand related operations
  public static DataCenterCommandRequestProto genGetHostMapCommand() {
    return DataCenterCommandRequestProto.newBuilder()
        .setType(GET_HOST_MAP)
        .setGetHostMapRequest(
            DataCenterGetHostMapRequestProto.getDefaultInstance())
        .build();
  }

  public static DataCenterCommandRequestProto genSetHostMapCommand(Map<String, List<String>> hostMap) {
    return DataCenterCommandRequestProto.newBuilder()
        .setType(SET_HOST_MAP)
        .setSetHostMapRequest(genSetHostMapRequestProto(hostMap))
        .build();
  }

  public static DataCenterCommandRequestProto genGetShadowCommand() {
    return DataCenterCommandRequestProto.newBuilder()
        .setType(GET_SHADOW)
        .setGetShadowRequest(
            DataCenterGetShadowRequestProto.getDefaultInstance())
        .build();
  }

  public static DataCenterCommandRequestProto genSetShadowCommand(List<String> list) {
    return DataCenterCommandRequestProto.newBuilder()
        .setType(SET_SHADOW)
        .setSetShadowRequest(genSetShadowRequestProto(list))
        .build();
  }

  public static DataCenterCommandRequestProto genClearAutoShadowCommand(String dataCenter) {
    return DataCenterCommandRequestProto.newBuilder()
        .setType(CLEAR_AUTO_SHADOW)
        .setClearAutoShadowRequest(DataCenterClearAutoShadowRequestProto.newBuilder().setDataCenter(dataCenter))
        .build();
  }
}
