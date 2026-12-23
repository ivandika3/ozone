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

import java.io.IOException;

/**
 * Definitive rejection of the requested DR checksum comparison.
 *
 * <p>Unlike a transient RPC or DB failure, this means the replicas cannot be
 * validated incrementally at the requested EOF and final BCSIDs and SCM must
 * use full-copy fallback.
 */
public final class DRContainerChecksumMismatchException extends IOException {
  public DRContainerChecksumMismatchException(String message) {
    super(message);
  }
}
