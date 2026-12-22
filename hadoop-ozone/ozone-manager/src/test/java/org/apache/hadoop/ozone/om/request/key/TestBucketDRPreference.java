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

package org.apache.hadoop.ozone.om.request.key;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.om.OMConfigKeys;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.helpers.OmBucketInfo;
import org.junit.jupiter.api.Test;

/**
 * Tests the DR preference resolved by {@link OMKeyRequest#getDrEnabled}.
 */
class TestBucketDRPreference {

  @Test
  void explicitOverridesTakePrecedenceAndUnsetTracksTheLiveDefault() {
    OzoneConfiguration conf = new OzoneConfiguration();
    OzoneManager om = mock(OzoneManager.class);
    when(om.getConfiguration()).thenReturn(conf);
    for (boolean defaultEnabled : new boolean[]{false, true}) {
      conf.setBoolean(OMConfigKeys.OZONE_OM_DR_DEFAULT_ENABLED, defaultEnabled);
      for (Boolean override : new Boolean[]{null, false, true}) {
        OmBucketInfo bucket = OmBucketInfo.newBuilder().setVolumeName("volume").setBucketName("bucket")
            .setDrEnabled(override).build();
        assertEquals(override != null ? override : defaultEnabled, OMKeyRequest.getDrEnabled(om, bucket));
      }
    }
  }
}
