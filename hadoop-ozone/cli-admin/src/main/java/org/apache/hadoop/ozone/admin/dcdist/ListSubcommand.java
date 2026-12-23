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

import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.fs.BlockLocation;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdds.cli.GenericParentCommand;
import org.apache.hadoop.hdds.cli.HddsVersionProvider;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.DataCenterGetHostMapResponseProto;
import org.apache.hadoop.hdds.scm.client.ScmClient;
import org.apache.hadoop.hdds.scm.utils.DataCenterCommandUtils;
import org.apache.hadoop.ozone.admin.dcdist.DCDistributionAdmin.BaseScanTask;
import org.apache.hadoop.ozone.admin.dcdist.DCDistributionAdmin.BlockDCDistribution;
import org.apache.hadoop.util.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import picocli.CommandLine;
import picocli.CommandLine.Command;

/**
 * Lists the files with their block DC distribution.
 */
@Command(
    name = "list",
    description = "List all the files grouped by the DC distribution",
    mixinStandardHelpOptions = true,
    versionProvider = HddsVersionProvider.class)
public class ListSubcommand implements Callable<Void> {
  private static final Logger LOG =
      LoggerFactory.getLogger(ListSubcommand.class);

  @CommandLine.ParentCommand
  private DCDistributionAdmin parent;
  @CommandLine.Spec
  private CommandLine.Model.CommandSpec spec;

  private static final class FileScanTask extends BaseScanTask {

    private final Map<BlockDCDistribution, NavigableSet<String>> blockDCDistribution2Path;

    FileScanTask(FileSystem fileSystem, Path path,
        Map<BlockDCDistribution, NavigableSet<String>> blockDCDistribution2Path) {
      super(fileSystem, path);
      this.blockDCDistribution2Path = blockDCDistribution2Path;
    }

    @Override
    protected BaseScanTask createSubtask(Path subpath) {
      return new FileScanTask(getFileSystem(), subpath, blockDCDistribution2Path);
    }

    @Override
    protected void recordFile(LocatedFileStatus fileStatus) {
      if (fileStatus.isSymlink()) {
        // Ignore symlink
        return;
      }

      BlockLocation[] blockLocations = fileStatus.getBlockLocations();
      for (BlockLocation blockLocation : blockLocations) {
        try {
          BlockDCDistribution blockDCDistribution = BlockDCDistribution.from(blockLocation);
          blockDCDistribution2Path.computeIfAbsent(blockDCDistribution,
                  k -> new ConcurrentSkipListSet<>())
              .add(fileStatus.getPath().toString());
        } catch (IOException e) {
          LOG.warn("Encountered exception when getting hosts in block location {}", blockLocation);
        }
      }
    }
  }

  @Override
  public Void call() throws Exception {
    try (FileSystem fileSystem = FileSystem.get(URI.create(parent.getPath()), parent.getOzoneConf());
         ScmClient scmClient = parent.createScmClient(parent.getOzoneConf())) {
      DataCenterGetHostMapResponseProto getHostMapResponseProto = scmClient.handleDataCenterCommand(
          DataCenterCommandUtils.genGetHostMapCommand()).getGetHostMapResponse();

      // Get the DC mapping to check the DR compliance of scanned files
      Map<String, List<String>> hostMap = DataCenterCommandUtils.getHostMap(getHostMapResponseProto);
      Set<BlockDCDistribution> drBlockDCDistributions = BlockDCDistribution.toDRDistribution(hostMap);

      boolean includeCompliantFiles = spec != null && spec.root()
          .userObject() instanceof GenericParentCommand &&
          ((GenericParentCommand) spec.root().userObject()).isVerbose();

      ForkJoinPool fjp = new ForkJoinPool(parent.getMaxConcurrency());
      long start = Time.monotonicNow();
      ConcurrentMap<BlockDCDistribution, NavigableSet<String>> blockDCDistribution2Path = new ConcurrentHashMap<>();
      try {
        FileScanTask scanTask = new FileScanTask(fileSystem, new Path(parent.getPath()), blockDCDistribution2Path);
        fjp.execute(scanTask);
        scanTask.join();
      } finally {
        fjp.shutdown();
        if (!fjp.awaitTermination(3, TimeUnit.HOURS)) {
          LOG.error("Forcefully shutdown after 3 hours, some files might not be scanned yet");
          fjp.shutdownNow();
        }
        LOG.info("Checking namespace block distribution of {} completed in {}(ms).", parent.getPath(),
            (Time.monotonicNow() - start));
      }
      printBlockDCDistribution2Path(blockDCDistribution2Path, drBlockDCDistributions, includeCompliantFiles);
    }

    return null;
  }

  private void printBlockDCDistribution2Path(Map<BlockDCDistribution, NavigableSet<String>> blockDCDistribution2Path,
      Set<BlockDCDistribution> drBlockDistributions, boolean printCompliantFiles) {
    System.out.println("DC distribution to files result:");
    for (Map.Entry<BlockDCDistribution, NavigableSet<String>> entry : blockDCDistribution2Path.entrySet()) {
      BlockDCDistribution blockDCDistribution = entry.getKey();
      boolean isDRCompliant = drBlockDistributions.contains(blockDCDistribution);
      if (!isDRCompliant || printCompliantFiles) {
        System.out.println(blockDCDistribution.toString() + (isDRCompliant ? " (DR-compliant)" : "") + ":");
        for (String path : entry.getValue()) {
          System.out.println("  " + path);
        }
      }
    }
  }

}
