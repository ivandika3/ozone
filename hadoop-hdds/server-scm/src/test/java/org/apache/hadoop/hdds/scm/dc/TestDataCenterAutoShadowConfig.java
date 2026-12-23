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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.hdds.conf.ConfigGroup;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.conf.PostConstruct;
import org.junit.jupiter.api.Test;

/**
 * Tests automatic data center shadow configuration.
 */
public class TestDataCenterAutoShadowConfig {

  @Test
  void usesSafeDefaults() {
    DataCenterAutoShadowConfig config = new OzoneConfiguration()
        .getObject(DataCenterAutoShadowConfig.class);

    assertThat(config.isEnabled()).isFalse();
    assertThat(config.getUnavailablePercentage()).isEqualTo(30);
    assertThat(config.getReconciliationInterval())
        .isEqualTo(Duration.ofSeconds(30));
  }

  @Test
  void rejectsInvalidPercentageAndInterval() {
    DataCenterAutoShadowConfig config = new DataCenterAutoShadowConfig();
    config.setUnavailablePercentage(0);
    assertThatThrownBy(config::validate)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("between 1 and 100");

    config.setUnavailablePercentage(101);
    assertThatThrownBy(config::validate)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("between 1 and 100");

    config.setUnavailablePercentage(30);
    config.setReconciliationInterval(Duration.ZERO);
    assertThatThrownBy(config::validate)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("positive");
  }

  @Test
  void validatesReconfigurationBeforePublishingIt() {
    ObservingDataCenterAutoShadowConfig config =
        new ObservingDataCenterAutoShadowConfig();

    assertThatThrownBy(() -> config.reconfigureProperty(
        "hdds.scm.dc.auto.shadow.unavailable.percentage", "0"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("between 1 and 100");

    assertThat(config.getUnavailablePercentage()).isEqualTo(30);
    assertThat(config.invalidStateObserved).isFalse();
  }

  /**
   * Records whether validation observed an invalid live configuration.
   */
  @ConfigGroup(prefix = "hdds.scm.dc.auto.shadow")
  public static final class ObservingDataCenterAutoShadowConfig
      extends DataCenterAutoShadowConfig {
    private final AtomicBoolean invalidStateObserved = new AtomicBoolean();

    @Override
    @PostConstruct
    public void validate() {
      if (getUnavailablePercentage() < 1 ||
          getUnavailablePercentage() > 100) {
        invalidStateObserved.set(true);
      }
      super.validate();
    }
  }
}
