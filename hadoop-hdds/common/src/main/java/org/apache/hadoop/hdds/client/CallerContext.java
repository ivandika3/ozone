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

package org.apache.hadoop.hdds.client;

import org.apache.hadoop.hdds.protocol.proto.HddsProtos;

/**
 * CallerContext including some client-side information.
 */
public class CallerContext {

  private String ipAddress;

  public CallerContext() {
  }

  public CallerContext(String ipAddress) {
    this.ipAddress = ipAddress;
  }

  /**
   * Builder class for CallerContext.
   */
  public static class Builder {
    private String ipAddress;

    public Builder() {
    }

    public Builder setIpAddress(String address) {
      this.ipAddress = address;
      return this;
    }

    public CallerContext build() {
      return new CallerContext(ipAddress);
    }
  }

  public boolean hasIpAddress() {
    return ipAddress != null;
  }

  public String getIpAddress() {
    return ipAddress;
  }

  public void setIpAddress(String ipAddress) {
    this.ipAddress = ipAddress;
  }

  public HddsProtos.CallerContextProto getProtoBuf() {
    HddsProtos.CallerContextProto.Builder builder =
        HddsProtos.CallerContextProto.newBuilder();
    if (ipAddress != null) {
      builder.setIpAddress(ipAddress);
    }
    return builder.build();
  }

  public static CallerContext getFromProtoBuf(
      HddsProtos.CallerContextProto callerContextProto) {
    CallerContext callerContext = new CallerContext();
    if (callerContextProto.hasIpAddress()) {
      callerContext.setIpAddress(callerContextProto.getIpAddress());
    }
    return callerContext;
  }

  @Override
  public String toString() {
    return "CallerContext{" +
        "ipAddress='" + ipAddress + '\'' +
        '}';
  }
}
