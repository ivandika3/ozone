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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import org.junit.jupiter.api.Test;

class TestDRContainerChecksumVersions {

  @Test
  void currentVersionIsLatestKnownVersion() {
    assertThat(DRContainerChecksumVersion.CURRENT)
        .isEqualTo(DRContainerChecksumVersion.VERSION_1);
    assertThat(DRContainerChecksumVersion.CURRENT_VERSION).isEqualTo(1);
  }

  @Test
  void selectsCurrentVersionForNewerTarget() throws Exception {
    assertThat(DRContainerChecksumCalculator.selectChecksumVersion(
        DRContainerChecksumVersion.CURRENT_VERSION + 1))
        .isEqualTo(DRContainerChecksumVersion.CURRENT_VERSION);
  }

  @Test
  void selectsAdvertisedOlderVersion() throws Exception {
    assertThat(DRContainerChecksumCalculator.selectChecksumVersion(
        DRContainerChecksumVersion.VERSION_1.toProtoValue()))
        .isEqualTo(DRContainerChecksumVersion.VERSION_1.toProtoValue());
  }

  @Test
  void mapsUnknownVersionToFutureVersion() {
    assertThat(DRContainerChecksumVersion.fromProtoValue(99))
        .isEqualTo(DRContainerChecksumVersion.FUTURE_VERSION);
  }

  @Test
  void knownVersionsAreContiguous() {
    DRContainerChecksumVersion[] versions =
        DRContainerChecksumVersion.values();
    for (int i = 0; i < versions.length - 1; i++) {
      assertThat(versions[i].toProtoValue()).isEqualTo(i + 1);
    }
  }

  @Test
  void rejectsVersionBeforeInitialVersion() {
    assertThatThrownBy(() ->
        DRContainerChecksumCalculator.selectChecksumVersion(0))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("Unsupported DR container checksum version");
  }
}
