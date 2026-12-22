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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DROption;
import org.junit.jupiter.api.Test;
import picocli.CommandLine;

/**
 * Tests for {@link BucketDROptions}.
 */
class TestBucketDROptions {

  @Test
  void omissionIsDifferentFromExplicitUnset() {
    BucketDROptions options = new BucketDROptions();
    new CommandLine(options).parseArgs();
    assertNull(options.getDrOption());
    new CommandLine(options).parseArgs("--dr=UNSET");
    assertEquals(DROption.DR_UNSET, options.getDrOption());
  }

  @Test
  void acceptsExplicitOverridesAndRejectsInvalidValues() {
    for (String value : new String[]{"ENABLED", "DISABLED", "UNSET"}) {
      BucketDROptions options = new BucketDROptions();
      new CommandLine(options).parseArgs("--dr=" + value);
      assertEquals(DROption.valueOf("DR_" + value), options.getDrOption());
    }
    for (String value : new String[]{"true", "UNSPECIFIED", "invalid"}) {
      BucketDROptions options = new BucketDROptions();
      new CommandLine(options).parseArgs("--dr=" + value);
      assertThrows(IllegalArgumentException.class, options::getDrOption);
    }
  }
}
