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
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.hdds.protocol.DatanodeDetails.Port.Name;
import org.apache.hadoop.hdds.protocol.datanode.proto.ContainerProtos;
import org.apache.hadoop.hdds.security.SecurityConfig;
import org.apache.hadoop.hdds.security.x509.certificate.client.CertificateClient;
import org.apache.hadoop.ozone.container.replication.DRBlockResponseHandler;
import org.apache.hadoop.ozone.container.replication.GrpcReplicationClient;
import org.apache.hadoop.ozone.protocol.commands.DRStartTargetContainerReplicationCommand;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Fetches DR full blocks over assignment-scoped replication gRPC clients.
 *
 * <p>The stream owns the client cache for block fetch traffic. Individual RPC
 * failures do not close the shared HTTP/2 channel; source failover retries the
 * block while the channel remains available for other concurrent fetches.</p>
 */
public class ContainerDRGrpcBlockStream implements DRBlockStream {
  private static final Logger LOG =
      LoggerFactory.getLogger(ContainerDRGrpcBlockStream.class);

  private final SecurityConfig securityConfig;
  private final CertificateClient certClient;
  private final DRGrpcReplicationClientCache clients;

  public ContainerDRGrpcBlockStream(ConfigurationSource conf,
      CertificateClient certClient) {
    this.securityConfig = new SecurityConfig(conf);
    this.certClient = certClient;
    this.clients = new DRGrpcReplicationClientCache("block",
        this::createReplicationClient, LOG);
  }

  @Override
  public void fetchBlock(DatanodeDetails source,
      ContainerProtos.DRFetchBlockRequestProto request,
      DRBlockResponseHandler handler, Duration timeout) throws IOException {
    try {
      clients.get(source).fetchDRBlock(request, handler, timeout.toMillis(),
          TimeUnit.MILLISECONDS);
    } catch (RuntimeException e) {
      throw new IOException("Failed to fetch DR block for container " +
          request.getContainerID(), e);
    }
  }

  @Override
  public void release(DRStartTargetContainerReplicationCommand command) {
    clients.closeAll();
  }

  protected GrpcReplicationClient createReplicationClient(DatanodeDetails source)
      throws IOException {
    return GrpcReplicationClient.createForDRReplication(source.getIpAddress(),
            source.getPort(Name.REPLICATION).getValue(), securityConfig, certClient);
  }
}
