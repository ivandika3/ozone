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

package org.apache.hadoop.ozone.shell.bucket;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.ozone.client.ObjectStore;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.DROption;
import org.apache.hadoop.ozone.shell.OzoneAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import picocli.CommandLine;

/**
 * Tests for the bucket DR override in {@link UpdateBucketHandler}.
 */
class TestUpdateBucketHandler {

  @ParameterizedTest
  @EnumSource(value = DROption.class, names = {"DR_ENABLED", "DR_DISABLED", "DR_UNSET"})
  void updatesDrOverride(DROption option) throws Exception {
    OzoneBucket bucket = mock(OzoneBucket.class);
    AtomicReference<Object> printedBucket = new AtomicReference<>();
    UpdateBucketHandler handler = newHandler(printedBucket);
    new CommandLine(handler).parseArgs("/volume/bucket", "--dr=" + option.name().substring("DR_".length()));

    handler.execute(mockClient(bucket), new OzoneAddress("/volume/bucket"));

    verify(bucket).setDrOption(option);
    assertSame(bucket, printedBucket.get());
  }

  @Test
  void keepsDrOverrideIfNotSpecified() throws Exception {
    OzoneBucket bucket = mock(OzoneBucket.class);
    UpdateBucketHandler handler = newHandler(new AtomicReference<>());
    new CommandLine(handler).parseArgs("/volume/bucket");

    handler.execute(mockClient(bucket), new OzoneAddress("/volume/bucket"));

    verify(bucket, never()).setDrOption(any());
  }

  private static UpdateBucketHandler newHandler(AtomicReference<Object> printedBucket) {
    return new UpdateBucketHandler() {
      @Override
      protected void printObjectAsJson(Object value) {
        printedBucket.set(value);
      }
    };
  }

  private static OzoneClient mockClient(OzoneBucket bucket) throws IOException {
    OzoneClient client = mock(OzoneClient.class);
    ObjectStore store = mock(ObjectStore.class);
    OzoneVolume volume = mock(OzoneVolume.class);
    when(client.getObjectStore()).thenReturn(store);
    when(store.getVolume("volume")).thenReturn(volume);
    when(volume.getBucket("bucket")).thenReturn(bucket);
    return client;
  }
}
