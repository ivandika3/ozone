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

package org.apache.hadoop.ozone.shell;

import java.util.Locale;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DROption;
import picocli.CommandLine.Option;

/**
 * Bucket DR override shared by the bucket create and update commands.
 */
public class BucketDROptions {

  @Option(names = "--dr",
      description = "DR override of the bucket: ENABLED, DISABLED, or UNSET (inherit the OM default).")
  private String dr;

  /**
   * Returns the requested DR override, or null if not specified.
   */
  public DROption getDrOption() {
    if (dr == null) {
      return null;
    }
    try {
      DROption option = DROption.valueOf("DR_" + dr.toUpperCase(Locale.ROOT));
      if (option != DROption.DR_UNSPECIFIED) {
        return option;
      }
    } catch (IllegalArgumentException ignored) {
      // Report the supported CLI values rather than the protobuf enum names.
    }
    throw new IllegalArgumentException("--dr must be ENABLED, DISABLED, or UNSET");
  }
}
