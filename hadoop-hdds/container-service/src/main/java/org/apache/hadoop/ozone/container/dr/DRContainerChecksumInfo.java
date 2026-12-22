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

import java.util.Arrays;
import java.util.Objects;

/**
 * Versioned checksum of completed block state referenced by a closed
 * container.
 *
 * <p>The validation BCSID identifies the latest applied EOF delta included in
 * the checksum. The final BCSID is the closed container's physical BCSID and
 * may be higher when trailing non-EOF PutBlocks exist.
 */
public final class DRContainerChecksumInfo {
  public static final String ALGORITHM = "SHA-256";

  private final long containerID;
  private final long validationBlockCommitSequenceId;
  private final long finalBlockCommitSequenceId;
  private final int version;
  private final byte[] containerDataChecksum;

  public DRContainerChecksumInfo(long containerID,
      long validationBlockCommitSequenceId,
      long finalBlockCommitSequenceId, int version,
      byte[] containerDataChecksum) {
    this.containerID = containerID;
    this.validationBlockCommitSequenceId = validationBlockCommitSequenceId;
    this.finalBlockCommitSequenceId = finalBlockCommitSequenceId;
    this.version = version;
    this.containerDataChecksum = containerDataChecksum.clone();
  }

  public long getContainerID() {
    return containerID;
  }

  /**
   * Returns the validation BCSID for compatibility with callers that predate
   * the distinction between validation and physical final BCSIDs.
   */
  public long getValidationBlockCommitSequenceId() {
    return validationBlockCommitSequenceId;
  }

  public long getFinalBlockCommitSequenceId() {
    return finalBlockCommitSequenceId;
  }

  public int getVersion() {
    return version;
  }

  public byte[] getContainerDataChecksum() {
    return containerDataChecksum.clone();
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    }
    if (!(other instanceof DRContainerChecksumInfo)) {
      return false;
    }
    DRContainerChecksumInfo that = (DRContainerChecksumInfo) other;
    return containerID == that.containerID &&
        validationBlockCommitSequenceId ==
            that.validationBlockCommitSequenceId &&
        finalBlockCommitSequenceId == that.finalBlockCommitSequenceId &&
        version == that.version &&
        Arrays.equals(containerDataChecksum, that.containerDataChecksum);
  }

  @Override
  public int hashCode() {
    int result = Objects.hash(containerID, validationBlockCommitSequenceId,
        finalBlockCommitSequenceId, version);
    return 31 * result + Arrays.hashCode(containerDataChecksum);
  }
}
