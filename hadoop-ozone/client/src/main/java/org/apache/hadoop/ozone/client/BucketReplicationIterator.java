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

package org.apache.hadoop.ozone.client;

import static org.apache.hadoop.ozone.OzoneConsts.OM_KEY_PREFIX;

import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import org.apache.hadoop.ozone.client.protocol.ClientProtocol;
import org.apache.hadoop.ozone.om.helpers.OmBucketReplicationInfo;

/**
 * An iterator to iterate over bucket replications.
 */
public class BucketReplicationIterator implements Iterator<OmBucketReplicationInfo> {

  private static final int LIST_CACHE_SIZE = 10;

  private final ClientProtocol client;
  private final String volumeName;
  private final String bucketName;
  private String prefix = null;
  private Iterator<OmBucketReplicationInfo> currentIterator;
  private OmBucketReplicationInfo currentValue;

  public BucketReplicationIterator(ClientProtocol client, String volumeName, String bucketName,
      String prefix, String prevKey) throws IOException {
    this.client = client;
    this.volumeName = volumeName;
    this.bucketName = bucketName;
    this.prefix = prefix;
    this.currentValue = null;
    this.currentIterator = getNextListOfBucketReplications(prevKey).iterator();
  }

  @Override
  public boolean hasNext() {
    if (!currentIterator.hasNext() && currentValue != null) {
      try {
        // This implementation needs to be identical to OmMetadataManager#getBucketReplicationKey
        String prevKey = currentValue.getTargetServiceId() +
            OM_KEY_PREFIX +
            currentValue.getTargetVolumeName() +
            OM_KEY_PREFIX +
            currentValue.getTargetBucketName();
        currentIterator =
            getNextListOfBucketReplications(prevKey).iterator();
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    }
    return currentIterator.hasNext();
  }

  @Override
  public OmBucketReplicationInfo next() {
    if (hasNext()) {
      currentValue = currentIterator.next();
      return currentValue;
    }
    throw new NoSuchElementException();
  }

  /**
   * Gets the next set of bucket replication list using proxy.
   */
  List<OmBucketReplicationInfo> getNextListOfBucketReplications(String prevKey) throws IOException {
    return client.listBucketReplications(volumeName, bucketName, prevKey, prefix, LIST_CACHE_SIZE);
  }
}
