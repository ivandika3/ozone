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

package org.apache.hadoop.ozone.container.dr;

import static java.util.function.Function.identity;
import static java.util.stream.Collectors.toMap;

import java.util.Arrays;
import java.util.Map;

/**
 * Versioning for the DR container checksum encoding.
 *
 * <p>Each version must continue to support calculating every earlier version.
 * This allows the source and target to use the lower of their current versions.
 */
public enum DRContainerChecksumVersion {
  VERSION_1(1, "Initial DR container metadata-only checksum encoding"),

  FUTURE_VERSION(-1, "Used internally when an unknown checksum version is "
      + "received");

  public static final DRContainerChecksumVersion CURRENT = latest();
  public static final int CURRENT_VERSION = CURRENT.version;

  private static final Map<Integer, DRContainerChecksumVersion> BY_PROTO_VALUE =
      Arrays.stream(values())
          .collect(toMap(DRContainerChecksumVersion::toProtoValue, identity()));

  private final int version;
  private final String description;

  DRContainerChecksumVersion(int version, String description) {
    this.version = version;
    this.description = description;
  }

  public String description() {
    return description;
  }

  public int toProtoValue() {
    return version;
  }

  public static DRContainerChecksumVersion fromProtoValue(int value) {
    return BY_PROTO_VALUE.getOrDefault(value, FUTURE_VERSION);
  }

  private static DRContainerChecksumVersion latest() {
    DRContainerChecksumVersion[] versions = values();
    return versions[versions.length - 2];
  }
}
