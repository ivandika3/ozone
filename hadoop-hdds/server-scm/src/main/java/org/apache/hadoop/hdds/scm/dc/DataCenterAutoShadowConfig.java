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

import java.time.Duration;
import org.apache.hadoop.hdds.conf.Config;
import org.apache.hadoop.hdds.conf.ConfigGroup;
import org.apache.hadoop.hdds.conf.ConfigTag;
import org.apache.hadoop.hdds.conf.ConfigType;
import org.apache.hadoop.hdds.conf.PostConstruct;
import org.apache.hadoop.hdds.conf.ReconfigurableConfig;

/**
 * Configuration for automatically shadowing unavailable data centers.
 */
@ConfigGroup(prefix = "hdds.scm.dc.auto.shadow")
public class DataCenterAutoShadowConfig extends ReconfigurableConfig {
  private volatile Runnable reconfigurationListener = () -> { };

  @Config(key = "hdds.scm.dc.auto.shadow.enabled",
      type = ConfigType.BOOLEAN,
      defaultValue = "false",
      reconfigurable = true,
      tags = {ConfigTag.SCM},
      description = "Automatically shadows a data center when its unavailable "
          + "datanode percentage reaches the configured threshold.")
  private volatile boolean enabled;

  @Config(key = "hdds.scm.dc.auto.shadow.unavailable.percentage",
      type = ConfigType.INT,
      defaultValue = "30",
      reconfigurable = true,
      tags = {ConfigTag.SCM},
      description = "Percentage of eligible datanodes that must be stale, "
          + "dead, or in maintenance before the data center is shadowed.")
  private volatile int unavailablePercentage = 30;

  @Config(key = "hdds.scm.dc.auto.shadow.reconciliation.interval",
      type = ConfigType.TIME,
      defaultValue = "30s",
      reconfigurable = true,
      tags = {ConfigTag.SCM},
      description = "Interval for unavailable datanode evaluation and "
          + "automatic shadow pipeline reconciliation.")
  private volatile Duration reconciliationInterval = Duration.ofSeconds(30);

  @PostConstruct
  public void validate() {
    if (unavailablePercentage < 1 || unavailablePercentage > 100) {
      throw new IllegalArgumentException(
          "unavailable.percentage must be between 1 and 100");
    }
    if (reconciliationInterval == null ||
        reconciliationInterval.isZero() ||
        reconciliationInterval.isNegative()) {
      throw new IllegalArgumentException(
          "reconciliation.interval must be positive");
    }
  }

  public boolean isEnabled() {
    return enabled;
  }

  public void setEnabled(boolean enabled) {
    this.enabled = enabled;
  }

  public int getUnavailablePercentage() {
    return unavailablePercentage;
  }

  public void setUnavailablePercentage(int unavailablePercentage) {
    this.unavailablePercentage = unavailablePercentage;
  }

  public Duration getReconciliationInterval() {
    return reconciliationInterval;
  }

  public void setReconciliationInterval(Duration reconciliationInterval) {
    this.reconciliationInterval = reconciliationInterval;
  }

  void setReconfigurationListener(Runnable listener) {
    reconfigurationListener = listener;
  }

  @Override
  public void reconfigureProperty(String property, String newValue) {
    DataCenterAutoShadowConfig candidate = copy();
    // Applying a property invokes @PostConstruct validation.
    candidate.applyProperty(property, newValue);
    applyProperty(property, newValue);
    reconfigurationListener.run();
  }

  private void applyProperty(String property, String newValue) {
    super.reconfigureProperty(property, newValue);
  }

  private DataCenterAutoShadowConfig copy() {
    DataCenterAutoShadowConfig copy = new DataCenterAutoShadowConfig();
    copy.enabled = enabled;
    copy.unavailablePercentage = unavailablePercentage;
    copy.reconciliationInterval = reconciliationInterval;
    return copy;
  }
}
