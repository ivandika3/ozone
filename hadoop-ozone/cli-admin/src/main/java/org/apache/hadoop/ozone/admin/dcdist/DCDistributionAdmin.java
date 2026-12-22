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

package org.apache.hadoop.ozone.admin.dcdist;

import com.google.common.base.Joiner;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.RecursiveAction;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.fs.BlockLocation;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.hadoop.hdds.HddsUtils;
import org.apache.hadoop.hdds.cli.AdminSubcommand;
import org.apache.hadoop.hdds.cli.HddsVersionProvider;
import org.apache.hadoop.hdds.conf.ConfigurationException;
import org.apache.hadoop.hdds.conf.MutableConfigurationSource;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.scm.ScmConfigKeys;
import org.apache.hadoop.hdds.scm.cli.ContainerOperationClient;
import org.apache.hadoop.hdds.scm.client.ScmClient;
import org.apache.hadoop.ozone.admin.OzoneAdmin;
import org.kohsuke.MetaInfServices;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

/**
 * A tool to check the DC-based data distribution of OM namespace.
 */
@Command(
    name = "dc-distribution",
    description = "Scans Ozone namespace for DC distribution",
    mixinStandardHelpOptions = true,
    versionProvider = HddsVersionProvider.class,
    subcommands = {
        ListSubcommand.class,
        SummarySubcommand.class,
    })
@MetaInfServices(AdminSubcommand.class)
public class DCDistributionAdmin implements AdminSubcommand {

  private static final Logger LOG = LoggerFactory.getLogger(DCDistributionAdmin.class);

  /**
   * Defines the number of replica in a specific data center.
   */
  protected static class DCReplica {
    // The DataCenter for the particular replica
    private final String dataCenter;
    // Number of replica in the dataCenter
    private final short replica;

    DCReplica(final String dataCenter, final short replica) {
      this.dataCenter = dataCenter;
      this.replica = replica;
    }

    public String getDataCenter() {
      return dataCenter;
    }

    public short getReplica() {
      return replica;
    }

    @Override
    public String toString() {
      return dataCenter + ":" + replica;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      DCReplica that = (DCReplica) o;
      return replica == that.replica
          && dataCenter.equals(that.dataCenter);
    }

    @Override
    public int hashCode() {
      return Objects.hash(dataCenter, replica);
    }
  }

  protected abstract static class BaseScanTask extends RecursiveAction {

    private final FileSystem fileSystem;
    private final Path path;

    BaseScanTask(FileSystem fileSystem, Path path) {
      this.fileSystem = fileSystem;
      this.path = path;
    }

    protected abstract BaseScanTask createSubtask(Path subpath);

    protected abstract void recordFile(LocatedFileStatus fileStatus);

    protected FileSystem getFileSystem() {
      return fileSystem;
    }

    @Override
    public void compute() {
      try {
        List<LocatedFileStatus> children = listPath();
        if (children.isEmpty()) {
          return;
        }
        List<BaseScanTask> subTasks = new ArrayList<>();
        for (LocatedFileStatus child : children) {
          if (child.isDirectory()) {
            subTasks.add(createSubtask(child.getPath()));
          } else {
            recordFile(child);
          }
        }

        // invoke and wait for completion
        invokeAll(subTasks);
      } catch (Exception e) {
        LOG.error("Failed to scan path {}", path, e);
      }
    }

    private List<LocatedFileStatus> listPath() {
      List<LocatedFileStatus> locatedFileStatuses = new ArrayList<>();
      try {
        RemoteIterator<LocatedFileStatus> iterator = fileSystem.listLocatedStatus(path);
        while (iterator.hasNext()) {
          locatedFileStatuses.add(iterator.next());
        }
      } catch (IOException e) {
        LOG.warn("Failed to list directory {}. Ignore the directory and continue.", path, e);
      }
      return locatedFileStatuses;
    }
  }

  /**
   * Defines the distribution of replicas in a multiple datacenter environment.
   */
  protected static class BlockDCDistribution {
    private final Set<DCReplica> dcReplicas;
    private final Set<String> dataCenters;

    BlockDCDistribution() {
      this.dcReplicas = new HashSet<>();
      this.dataCenters = new HashSet<>();
    }

    private void addDCReplica(final DCReplica dcReplica) {
      this.dcReplicas.add(dcReplica);
      this.dataCenters.add(dcReplica.getDataCenter());
    }

    @Override
    public String toString() {
      return Joiner.on(",").join(dcReplicas);
    }

    @Override
    public boolean equals(Object o) {
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      BlockDCDistribution that = (BlockDCDistribution) o;
      return Objects.equals(dcReplicas, that.dcReplicas) &&
          Objects.equals(dataCenters, that.dataCenters);
    }

    @Override
    public int hashCode() {
      return Objects.hash(dcReplicas, dataCenters);
    }

    public static BlockDCDistribution from(BlockLocation blockLocation) throws IOException {
      Map<String, Short> distribution = new HashMap<>();
      for (String topologyPath : blockLocation.getTopologyPaths()) {
        String dc = getDataCenter(topologyPath);
        short value = distribution.computeIfAbsent(dc, (key) -> (short) 0);
        distribution.put(dc, (short) (value + 1));
      }

      BlockDCDistribution blockDCDistribution = new BlockDCDistribution();
      for (Map.Entry<String, Short> entry : distribution.entrySet()) {
        blockDCDistribution.addDCReplica(
            new DCReplica(entry.getKey(), entry.getValue())
        );
      }
      return blockDCDistribution;
    }

    public static Set<BlockDCDistribution> toDRDistribution(Map<String, List<String>> hostMap) {
      Set<BlockDCDistribution> drBlockDistributions = new HashSet<>();
      for (Map.Entry<String, List<String>> entry : hostMap.entrySet()) {
        String sourceDC = entry.getKey();
        DCReplica expectedSourceDCReplica = new DCReplica(sourceDC, (short) 2);
        for (String hostDC : entry.getValue()) {
          BlockDCDistribution blockDCDistribution = new BlockDCDistribution();
          blockDCDistribution.addDCReplica(expectedSourceDCReplica);
          DCReplica expectedHostDCReplica = new DCReplica(hostDC, (short) 1);
          blockDCDistribution.addDCReplica(expectedHostDCReplica);
          drBlockDistributions.add(blockDCDistribution);
        }
      }
      return drBlockDistributions;
    }

    /**
     * @param expectedDCDistribution expected distribution.
     * @return true if the current block DC distribution has equal or more replicas than the
     * expected distribution, false otherwise.
     * For example, DR distribution is DC1:2,DC2:1, the replicas distribution DC1:2,DC2:2 and DC1:3,DC2:1
     * fulfill to the DR distribution although there are more replicas than the DR distribution.
     * However, distribution DC1:2,DC2:0, DC1:1,DC2:2, DC1:2,DC3:1 do not fulfill the DR distributions
     * since there are some missing replicas than the expected DRs.
     */
    public boolean fulfillDistribution(BlockDCDistribution expectedDCDistribution) {
      for (DCReplica expectedReplica: expectedDCDistribution.dcReplicas) {
        if (!this.dataCenters.contains(expectedReplica.dataCenter)) {
          // The current distribution does not have any replica in the expected distribution
          return false;
        }
        for (DCReplica currentReplica : this.dcReplicas) {
          if (currentReplica.dataCenter.equals(expectedReplica.dataCenter) &&
              currentReplica.replica < expectedReplica.replica) {
            // Not enough replica in a single DC
            return false;
          }
        }
      }
      return true;
    }

    private static String getDataCenter(String topologyPath) {
      // Assume that it's /datacenter/rack/node
      String[] topologyComponents = topologyPath.substring(1).split("/");
      if (topologyComponents.length >= 2) {
        return topologyComponents[0];
      } else {
        LOG.warn("Invalid topology path: {}.", topologyPath);
        return "unknown-datacenter";
      }
    }
  }

  protected ScmClient createScmClient(OzoneConfiguration conf) throws IOException {
    checkAndSetSCMAddressArg(conf);
    return new ContainerOperationClient(conf);
  }

  protected void checkAndSetSCMAddressArg(MutableConfigurationSource conf) {
    // Use the scm service Id passed from the client.
    if (StringUtils.isNotEmpty(getScmServiceId())) {
      conf.set(ScmConfigKeys.OZONE_SCM_DEFAULT_SERVICE_ID, getScmServiceId());
    } else if (StringUtils.isBlank(HddsUtils.getScmServiceId(conf))) {
      // Scm service id is not passed, and scm service id is not defined in
      // the config, assuming it should be non-HA cluster.
      if (!HddsUtils.getHostNameFromConfigKeys(conf,
          ScmConfigKeys.OZONE_SCM_CLIENT_ADDRESS_KEY).isPresent()) {

        throw new ConfigurationException(
            ScmConfigKeys.OZONE_SCM_CLIENT_ADDRESS_KEY
                + " should be set in ozone-site.xml or with the --scm option");
      }
    }
  }

  @CommandLine.ParentCommand
  private OzoneAdmin parent;

  @Option(
      names = {"--path"},
      description = "Hadoop FS file system path to get the distribution from " +
          "(e.g. ofs://uat/vol1/bucket1/)",
      required = true)
  private String path;

  @Option(
      names = {"--scm-service-id"},
      description = "Service ID of SCM HA Cluster",
      required = true)
  private String scmServiceId;

  @Option(
      names = {"--max-concurrency"},
      description = "Maximum number of scan jobs run at the same time",
      defaultValue = "3")
  private int maxConcurrency;

  public String getPath() {
    return path;
  }

  public String getScmServiceId() {
    return scmServiceId;
  }

  public int getMaxConcurrency() {
    return maxConcurrency;
  }

  protected OzoneConfiguration getOzoneConf() {
    return parent.getOzoneConf();
  }
}
