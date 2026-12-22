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
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.fs.BlockLocation;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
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
import picocli.CommandLine.Option;

/**
 * Summarizes the files grouped by their block DC distribution.
 */
@Command(
    name = "summary",
    description = "Summarize the count of all the files grouped by the DC distribution",
    mixinStandardHelpOptions = true,
    versionProvider = HddsVersionProvider.class)
public class SummarySubcommand implements Callable<Void> {
  private static final Logger LOG =
      LoggerFactory.getLogger(SummarySubcommand.class);

  private static final String SUMMARY_FORMAT = "Distribution:%-30sBlocks Number:%9d (%5.2f%%)    " +
      "Total Logical Size:%12d";

  @CommandLine.ParentCommand
  private DCDistributionAdmin parent;
  @CommandLine.Spec
  private CommandLine.Model.CommandSpec spec;

  @Option(
      names = {"--max-depth"},
      description = "Maximum depth of directories trees that will be used",
      defaultValue = "2")
  private int maxDepth;

  /**
   * Simple augmented tree that updates file and byte counts for internal nodes during additions.
   */
  static class FileCountTree {
    private final int prefixLength;
    private final int countDepth;
    private final FileCountTreeNode root;

    FileCountTree(String basePath, int countDepth) {
      this.countDepth = countDepth;
      while (basePath.endsWith(String.valueOf(Path.SEPARATOR_CHAR))) {
        basePath = basePath.substring(0, basePath.length() - 1);
      }
      this.prefixLength = basePath.length();
      this.root = new FileCountTreeNode(null, basePath, null, 0, 0);
    }

    void addNode(String path, BlockDCDistribution blockDCDistribution, long blockCount, long logicalBytes) {
      String[] components = org.apache.hadoop.util.StringUtils.split(
          path.substring(prefixLength + 1), Path.SEPARATOR_CHAR);
      // Trim until only countDepth left
      components = Arrays.copyOfRange(components, 0, Math.min(countDepth, components.length));
      this.root.addNode(components, blockDCDistribution, blockCount, logicalBytes);
    }

    public Map<String, List<Long>> getMap() {
      Map<String, List<Long>> res = new HashMap<>();
      for (BlockDCDistribution distribution : root.getBlockDistribution2BlockCounts().keySet()) {
        res.put(distribution.toString(), Arrays.asList(
            root.getBlockDistribution2BlockCounts().get(distribution),
            root.getBlockDistribution2LogicalBytes().get(distribution)));
      }
      return res;
    }

    public FileCountTreeNode getRoot() {
      return root;
    }
  }

  /**
   * A tree node for {@link FileCountTree}.
   * Augmented with block and byte count of all its children, recursively.
   */
  static class FileCountTreeNode {
    private final Map<BlockDCDistribution, Long> blockDistribution2BlockCounts;
    private final Map<BlockDCDistribution, Long> blockDistribution2LogicalBytes;
    private final FileCountTreeNode parent;
    private final Map<String, FileCountTreeNode> children = new HashMap<>();
    private final String name;

    FileCountTreeNode(FileCountTreeNode parent, String name, BlockDCDistribution blockDCDistribution,
        long blockCount, long logicalBytes) {
      this.parent = parent;
      this.blockDistribution2BlockCounts = new HashMap<>();
      this.blockDistribution2LogicalBytes = new HashMap<>();
      this.name = name;
      if (blockDCDistribution != null) {
        this.blockDistribution2BlockCounts.put(blockDCDistribution, blockCount);
        this.blockDistribution2LogicalBytes.put(blockDCDistribution, logicalBytes);
      }
    }

    synchronized Map<BlockDCDistribution, Long> getBlockDistribution2BlockCounts() {
      return Collections.unmodifiableMap(this.blockDistribution2BlockCounts);
    }

    synchronized Map<BlockDCDistribution, Long> getBlockDistribution2LogicalBytes() {
      return Collections.unmodifiableMap(this.blockDistribution2LogicalBytes);
    }

    private void updateCounters(BlockDCDistribution blockDCDistribution, long blockCount, long logicalBytes) {
      long blocks = blockDistribution2BlockCounts.getOrDefault(blockDCDistribution, 0L);
      blockDistribution2BlockCounts.put(blockDCDistribution, blocks + blockCount);
      long bytes = blockDistribution2LogicalBytes.getOrDefault(blockDCDistribution, 0L);
      blockDistribution2LogicalBytes.put(blockDCDistribution, bytes + logicalBytes);
    }

    private void addChild(FileCountTreeNode child) {
      children.put(child.name, child);
    }

    synchronized void addNode(String[] components, BlockDCDistribution blockDCDistribution, long blockCount,
        long logicalBytes) {
      // No recursion case
      if (components.length == 0) {
        this.updateCounters(blockDCDistribution, blockCount, logicalBytes);
        return;
      }

      String childName = components[0];
      // Leaf node
      if (components.length == 1) {
        // Existing leaf node
        if (children.containsKey(childName)) {
          children.get(childName).updateCounters(blockDCDistribution, blockCount, logicalBytes);
        } else {
          // New leaf node
          addChild(new FileCountTreeNode(this, childName, blockDCDistribution,
              blockCount, logicalBytes));
        }
        this.updateCounters(blockDCDistribution, blockCount, logicalBytes);
        return;
      }
      // Internal node
      // New subtree
      if (!children.containsKey(childName)) {
        updateCounters(blockDCDistribution, blockCount, logicalBytes);
        FileCountTreeNode current = this;
        for (String component : components) {
          FileCountTreeNode node =
              new FileCountTreeNode(current, component, blockDCDistribution,
                  blockCount, logicalBytes);
          current.addChild(node);
          current = node;
        }
      } else {
        // Existing node, just add the block and byte count then pass the job to child
        updateCounters(blockDCDistribution, blockCount, logicalBytes);
        children.get(childName)
            .addNode(Arrays.copyOfRange(components, 1, components.length), blockDCDistribution,
                blockCount, logicalBytes);
      }
    }
  }

  private static final class CountTask extends BaseScanTask {

    private final FileCountTree fileCountTree;

    CountTask(FileSystem fileSystem, Path path, FileCountTree fileCountTree) {
      super(fileSystem, path);
      this.fileCountTree = fileCountTree;
    }

    @Override
    protected BaseScanTask createSubtask(Path subpath) {
      return new CountTask(getFileSystem(), subpath, fileCountTree);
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
          fileCountTree.addNode(fileStatus.getPath().toString(), blockDCDistribution, 1,
              blockLocation.getLength());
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

      ForkJoinPool fjp = new ForkJoinPool(parent.getMaxConcurrency());
      long start = Time.monotonicNow();
      FileCountTree fileCountTree = new FileCountTree(parent.getPath(), maxDepth);
      try {
        CountTask countTask = new CountTask(fileSystem, new Path(parent.getPath()), fileCountTree);
        fjp.execute(countTask);
        countTask.join();
      } finally {
        fjp.shutdown();
        if (!fjp.awaitTermination(3, TimeUnit.HOURS)) {
          LOG.error("Forcefully shutdown after 3 hours, some files might not be scanned yet");
          fjp.shutdownNow();
        }
        LOG.info("Checking namespace block distribution of {} completed in {}(ms).", parent.getPath(),
            (Time.monotonicNow() - start));
      }
      printFileCountTree(fileCountTree, drBlockDCDistributions);
    }
    return null;
  }

  private void printFileCountTree(FileCountTree fileCountTree, Set<BlockDCDistribution> drBlockDistributions) {
    System.out.println("Summary: ");
    long totalBlocks = 0;
    for (long blocks : fileCountTree.getRoot().getBlockDistribution2BlockCounts().values()) {
      totalBlocks += blocks;
    }
    recursivelyPrintFileCount(fileCountTree.getRoot(), "", totalBlocks, drBlockDistributions);
  }

  private void recursivelyPrintFileCount(FileCountTreeNode node, String pathPrefix, long totalBlocks,
      Set<BlockDCDistribution> drBlockDistributions) {
    if (pathPrefix == null || pathPrefix.isEmpty()) {
      pathPrefix = node.name;
    } else {
      pathPrefix += Path.SEPARATOR_CHAR + node.name;
    }
    System.out.printf("Path: %s%n", pathPrefix);
    for (BlockDCDistribution distribution: node.getBlockDistribution2BlockCounts().keySet()) {
      boolean isDRCompliant = drBlockDistributions.stream().anyMatch(distribution::fulfillDistribution);
      System.out.printf((SUMMARY_FORMAT) + "%n", distribution + (isDRCompliant ? " (DR-compliant)" : ""),
          node.getBlockDistribution2BlockCounts().get(distribution),
          (double) node.getBlockDistribution2BlockCounts().get(distribution) / totalBlocks * 100,
          node.getBlockDistribution2LogicalBytes().get(distribution));
    }
    for (FileCountTreeNode child: node.children.values()) {
      recursivelyPrintFileCount(child, pathPrefix, totalBlocks, drBlockDistributions);
    }
  }
}
