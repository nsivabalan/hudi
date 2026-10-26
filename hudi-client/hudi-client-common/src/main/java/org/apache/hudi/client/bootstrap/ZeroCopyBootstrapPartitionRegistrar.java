/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.client.bootstrap;

import org.apache.hudi.client.BaseHoodieWriteClient;
import org.apache.hudi.common.bootstrap.ZeroCopyBootstrapRegistry;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieReplaceCommitMetadata;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.util.ExternalFilePathUtil;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Registers partitions of another table by zero copy bootstrap, and keeps writers out of them.
 * <p>
 * Registering lists the files of each partition where they live, without opening them, records the partitions in
 * {@link ZeroCopyBootstrapRegistry}, and completes a replace commit whose write stats name the files the way the table
 * records externally created files. With the metadata table enabled, that commit is what adds them to it.
 */
public class ZeroCopyBootstrapPartitionRegistrar {

  /**
   * Marks the commit that registers partitions, the only commit allowed to write to them.
   */
  public static final String REGISTRATION_KEY = "zeroCopyBootstrapRegistration";

  /**
   * Registers the given partitions of the table at {@code externalBasePath}.
   *
   * @return the instant that registered them
   */
  public static String register(BaseHoodieWriteClient<?, ?, ?, ?> writeClient, String externalBasePath, List<String> relativePartitionPaths) {
    HoodieTableMetaClient metaClient = enableZeroCopyBootstrap(writeClient.getConfig().getBasePath(), writeClient);
    validatePartitionsNotUnderTable(metaClient, relativePartitionPaths);

    writeClient.setOperationType(WriteOperationType.INSERT_OVERWRITE);
    String instantTime = writeClient.startCommit(HoodieTimeline.REPLACE_COMMIT_ACTION, metaClient);
    metaClient.getActiveTimeline().transitionReplaceRequestedToInflight(
        metaClient.createNewInstant(HoodieInstant.State.REQUESTED, HoodieTimeline.REPLACE_COMMIT_ACTION, instantTime), Option.empty());

    ZeroCopyBootstrapRegistry registry = ZeroCopyBootstrapRegistry.load(metaClient)
        .withPartitions(externalBasePath, relativePartitionPaths, instantTime);
    registry.write(metaClient, instantTime);

    List<HoodieWriteStat> writeStats = new ArrayList<>();
    for (String partition : relativePartitionPaths) {
      for (StoragePathInfo file : registry.listFiles(metaClient.getStorage(), partition)) {
        writeStats.add(writeStat(partition, file));
      }
    }
    writeClient.commitStats(instantTime, writeStats, Option.of(Collections.singletonMap(REGISTRATION_KEY, "true")),
        HoodieTimeline.REPLACE_COMMIT_ACTION, Collections.emptyMap(), Option.empty());
    return instantTime;
  }

  /**
   * Rejects a commit that writes to a registered partition, other than the commit registering it or one replacing it.
   */
  public static void validateWrite(HoodieTableMetaClient metaClient, HoodieCommitMetadata metadata) {
    if (!metaClient.getTableConfig().isZeroCopyBootstrapEnabled() || "true".equals(metadata.getMetadata(REGISTRATION_KEY))) {
      return;
    }
    validateWritePartitions(metaClient, metadata.getPartitionToWriteStats().keySet(), metadata.getOperationType());
  }

  /**
   * Rejects a write to registered partitions before any of its records are routed to file groups. Otherwise an insert
   * would be sized into a registered file as an update, and the file read to merge it. An overwrite is allowed: it
   * replaces the registered files without reading them, and moves the partition under the table.
   */
  public static void validateWritePartitions(HoodieTableMetaClient metaClient, Collection<String> partitionPaths, WriteOperationType operationType) {
    if (!metaClient.getTableConfig().isZeroCopyBootstrapEnabled() || WriteOperationType.isOverwrite(operationType)) {
      return;
    }
    ZeroCopyBootstrapRegistry registry = ZeroCopyBootstrapRegistry.load(metaClient);
    Set<String> registeredPartitionsWritten = partitionPaths.stream()
        .filter(registry::contains)
        .collect(Collectors.toSet());
    if (!registeredPartitionsWritten.isEmpty()) {
      throw new HoodieException("Partitions " + registeredPartitionsWritten + " are registered by zero copy bootstrap and are read-only");
    }
  }

  /**
   * Unregisters the registered partitions an overwrite or a partition delete replaces, by writing a registry snapshot
   * without them for its instant. Their files are left where they are; the cleaner later removes them from the table.
   * <p>
   * Must be called while holding the commit lock. The timeline is reloaded under it, so that the snapshot builds on the
   * latest completed one, including one written by a concurrent overwrite.
   */
  public static void unregisterReplacedPartitions(HoodieTableMetaClient metaClient, HoodieCommitMetadata metadata, String instantTime) {
    if (!metaClient.getTableConfig().isZeroCopyBootstrapEnabled() || !(metadata instanceof HoodieReplaceCommitMetadata)
        || metadata.getOperationType() == null || !metadata.getOperationType().isInsertOverwriteOrDeletePartition()) {
      return;
    }
    HoodieTableMetaClient latestMetaClient = HoodieTableMetaClient.reload(metaClient);
    ZeroCopyBootstrapRegistry registry = ZeroCopyBootstrapRegistry.load(latestMetaClient);
    List<String> replacedPartitions = ((HoodieReplaceCommitMetadata) metadata).getPartitionToReplaceFileIds().keySet().stream()
        .filter(registry::contains)
        .collect(Collectors.toList());
    if (!replacedPartitions.isEmpty()) {
      registry.withoutPartitions(replacedPartitions).write(latestMetaClient, instantTime);
    }
  }

  private static HoodieTableMetaClient enableZeroCopyBootstrap(String basePath, BaseHoodieWriteClient<?, ?, ?, ?> writeClient) {
    HoodieTableMetaClient metaClient = HoodieTableMetaClient.builder()
        .setConf(writeClient.getEngineContext().getStorageConf().newInstance()).setBasePath(basePath).build();
    if (metaClient.getTableConfig().getBootstrapBasePath().isPresent()) {
      throw new HoodieException("Zero copy bootstrap cannot be combined with a metadata-only bootstrapped table: " + basePath);
    }
    if (!metaClient.getTableConfig().isZeroCopyBootstrapEnabled()) {
      Properties props = new Properties();
      props.setProperty(HoodieTableConfig.ZERO_COPY_BOOTSTRAP_ENABLE.key(), "true");
      HoodieTableConfig.update(metaClient.getStorage(), metaClient.getMetaPath(), props);
      metaClient = HoodieTableMetaClient.reload(metaClient);
    }
    return metaClient;
  }

  /**
   * A partition lives either under the table or under the base path it was registered from, never both.
   */
  private static void validatePartitionsNotUnderTable(HoodieTableMetaClient metaClient, List<String> relativePartitionPaths) {
    for (String partition : relativePartitionPaths) {
      StoragePath partitionPath = new StoragePath(metaClient.getBasePath(), partition);
      try {
        if (metaClient.getStorage().exists(partitionPath)) {
          throw new HoodieException("Partition " + partition + " already exists under the table " + metaClient.getBasePath());
        }
      } catch (IOException e) {
        throw new HoodieIOException("Failed to check " + partitionPath, e);
      }
    }
  }

  private static HoodieWriteStat writeStat(String partition, StoragePathInfo file) {
    String fileName = file.getPath().getName();
    HoodieWriteStat stat = new HoodieWriteStat();
    stat.setFileId(ExternalFilePathUtil.parseFileIdAndCommitTimeFromExternalFile(fileName)[0]);
    stat.setPartitionPath(partition);
    stat.setPath(partition + StoragePath.SEPARATOR + fileName);
    stat.setFileSizeInBytes(file.getLength());
    stat.setTotalWriteBytes(file.getLength());
    stat.setPrevCommit(HoodieWriteStat.NULL_COMMIT);
    return stat;
  }

  private ZeroCopyBootstrapPartitionRegistrar() {
  }
}
