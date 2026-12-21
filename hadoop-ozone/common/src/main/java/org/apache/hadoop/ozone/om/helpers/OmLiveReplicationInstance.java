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

package org.apache.hadoop.ozone.om.helpers;

import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.LiveReplicationInstance;

/**
 * Live replication instance.
 */
public class OmLiveReplicationInstance {

  private final long startTime;
  private final long endTime;

  public OmLiveReplicationInstance(long startTime, long endTime) {
    this.startTime = startTime;
    this.endTime = endTime;
  }

  public long getStartTime() {
    return startTime;
  }

  public long getEndTime() {
    return endTime;
  }

  public OmLiveReplicationInstance copyObject() {
    return new OmLiveReplicationInstance(startTime, endTime);
  }

  public LiveReplicationInstance getProtobuf() {
    return LiveReplicationInstance.newBuilder()
        .setStartTime(startTime)
        .setEndTime(endTime)
        .build();
  }

  public static OmLiveReplicationInstance getFromProtobuf(
      LiveReplicationInstance liveReplicationInstance) {
    return new OmLiveReplicationInstance(liveReplicationInstance.getStartTime(), liveReplicationInstance.getEndTime());
  }
}
