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

import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;

/**
 * Selects source datanodes for repeated target-pull attempts.
 *
 * <p>This selector is only for delta-stream failover. It remembers the source
 * that last served a usable delta batch so the target can keep tailing the
 * BCSID stream there, while the apply path can still fetch chunk bytes from
 * any source replica in the assignment.
 */
public final class ContainerDRSourceSelector {
  private final List<DatanodeDetails> sources;
  private int nextIndex;
  private DatanodeDetails lastSuccessfulSource;

  public ContainerDRSourceSelector(List<DatanodeDetails> sources) {
    this.sources = new ArrayList<>(sources);
  }

  public synchronized List<DatanodeDetails> candidates() {
    List<DatanodeDetails> candidates = new ArrayList<>(sources.size());
    int start = indexOf(lastSuccessfulSource);
    if (start < 0) {
      start = nextIndex;
    }
    for (int i = 0; i < sources.size(); i++) {
      candidates.add(sources.get((start + i) % sources.size()));
    }
    return candidates;
  }

  public synchronized void markSuccessful(DatanodeDetails source) {
    int index = indexOf(source);
    if (index >= 0) {
      lastSuccessfulSource = source;
      nextIndex = index;
    }
  }

  public synchronized void markFailed(DatanodeDetails source) {
    int index = indexOf(source);
    if (index >= 0) {
      nextIndex = (index + 1) % sources.size();
    }
  }

  public synchronized DatanodeDetails getLastSuccessfulSource() {
    return lastSuccessfulSource;
  }

  private int indexOf(DatanodeDetails source) {
    if (source == null) {
      return -1;
    }
    for (int i = 0; i < sources.size(); i++) {
      if (sources.get(i).equals(source)) {
        return i;
      }
    }
    return -1;
  }
}
