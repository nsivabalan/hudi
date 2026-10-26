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

package org.apache.hudi.common.bootstrap;

import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.util.ExternalFilePathUtil;
import org.apache.hudi.common.util.JsonUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.exception.HoodieIOException;
import org.apache.hudi.io.util.FileIOUtils;
import org.apache.hudi.storage.HoodieInstantWriter;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;

import com.fasterxml.jackson.core.type.TypeReference;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Partitions registered by zero copy bootstrap.
 * <p>
 * Such a partition is read in place from another base path, e.g. a cold partition of a Hive table being onboarded:
 * nothing is copied and nothing is written under the table for it. Its files are recorded the same way as other
 * externally created files, {@code <originalFileName>_<instantTime>_hudiext}, where the instant is the one that
 * registered the partition.
 * <p>
 * Each registration writes a full snapshot of the registered partitions to
 * {@code .hoodie/.aux/.zero_copy_bootstrap/<instantTime>.json}, before completing its instant. A reader uses the latest
 * snapshot whose instant is completed, so a failed registration is never seen.
 */
public class ZeroCopyBootstrapRegistry implements Serializable {

  private static final long serialVersionUID = 1L;

  private static final int VERSION = 1;
  private static final Pattern SNAPSHOT_FILE_NAME = Pattern.compile("^(\\d+)\\.json$");
  private static final String VERSION_KEY = "version";
  private static final String PARTITIONS_KEY = "partitions";
  private static final String BASE_PATH_KEY = "basePath";
  private static final String INSTANT_TIME_KEY = "instantTime";

  private static final ZeroCopyBootstrapRegistry EMPTY = new ZeroCopyBootstrapRegistry(Collections.emptyMap());

  // relative partition path -> {basePath, instantTime}
  private final Map<String, Map<String, String>> partitions;

  private ZeroCopyBootstrapRegistry(Map<String, Map<String, String>> partitions) {
    this.partitions = partitions;
  }

  public static ZeroCopyBootstrapRegistry empty() {
    return EMPTY;
  }

  /**
   * Loads the registered partitions of the table, as of its latest completed registration.
   */
  public static ZeroCopyBootstrapRegistry load(HoodieTableMetaClient metaClient) {
    if (!metaClient.getTableConfig().isZeroCopyBootstrapEnabled()) {
      return EMPTY;
    }
    HoodieTimeline completedTimeline = metaClient.getActiveTimeline().getCommitsTimeline().filterCompletedInstants();
    Option<StoragePath> snapshot = latestCompletedSnapshot(metaClient.getStorage(), folder(metaClient.getBasePath()), completedTimeline);
    return snapshot.isPresent() ? read(metaClient.getStorage(), snapshot.get()) : EMPTY;
  }

  /**
   * Returns the registry with the given partitions of another table added, registered by the given instant.
   */
  public ZeroCopyBootstrapRegistry withPartitions(String externalBasePath, Collection<String> relativePartitionPaths, String instantTime) {
    Map<String, Map<String, String>> updated = new HashMap<>(partitions);
    for (String partition : relativePartitionPaths) {
      Map<String, String> registration = new HashMap<>();
      registration.put(BASE_PATH_KEY, externalBasePath);
      registration.put(INSTANT_TIME_KEY, instantTime);
      updated.put(partition, registration);
    }
    return new ZeroCopyBootstrapRegistry(updated);
  }

  /**
   * Returns the registry without the given partitions. Their files stay where they are.
   */
  public ZeroCopyBootstrapRegistry withoutPartitions(Collection<String> relativePartitionPaths) {
    Map<String, Map<String, String>> updated = new HashMap<>(partitions);
    relativePartitionPaths.forEach(updated::remove);
    return new ZeroCopyBootstrapRegistry(updated);
  }

  /**
   * Writes the registry as the snapshot of the given instant. It is seen by readers once the instant completes.
   * A snapshot left by an earlier attempt to complete the same instant is replaced; readers never saw it.
   */
  public void write(HoodieTableMetaClient metaClient, String instantTime) {
    Map<String, Object> content = new HashMap<>();
    content.put(VERSION_KEY, VERSION);
    content.put(PARTITIONS_KEY, partitions);
    byte[] bytes = JsonUtils.toString(content).getBytes(StandardCharsets.UTF_8);
    deleteSnapshot(metaClient, instantTime);
    StoragePath path = new StoragePath(folder(metaClient.getBasePath()), instantTime + ".json");
    metaClient.getStorage().createImmutableFileInPath(path, Option.of(HoodieInstantWriter.convertByteArrayToWriter(bytes)));
  }

  /**
   * Deletes the snapshot of an instant being rolled back, if any. Must happen before the instant leaves the timeline:
   * a snapshot whose instant is older than the active timeline is taken as completed.
   */
  public static void deleteSnapshot(HoodieTableMetaClient metaClient, String instantTime) {
    if (!metaClient.getTableConfig().isZeroCopyBootstrapEnabled()) {
      return;
    }
    StoragePath path = new StoragePath(folder(metaClient.getBasePath()), instantTime + ".json");
    try {
      metaClient.getStorage().deleteFile(path);
    } catch (IOException e) {
      throw new HoodieIOException("Failed to delete " + path, e);
    }
  }

  public boolean isEmpty() {
    return partitions.isEmpty();
  }

  public boolean contains(String relativePartitionPath) {
    return partitions.containsKey(relativePartitionPath);
  }

  public Set<String> getPartitionPaths() {
    return partitions.keySet();
  }

  /**
   * Returns the directory the files of the partition live in, if the partition is registered.
   */
  public Option<StoragePath> getFilesDirectory(String relativePartitionPath) {
    Map<String, String> registration = partitions.get(relativePartitionPath);
    if (registration == null) {
      return Option.empty();
    }
    StoragePath basePath = new StoragePath(registration.get(BASE_PATH_KEY));
    return Option.of(relativePartitionPath.isEmpty() ? basePath : new StoragePath(basePath, relativePartitionPath));
  }

  /**
   * Lists the files of a registered partition where they live, named the way the table records them.
   */
  public List<StoragePathInfo> listFiles(HoodieStorage storage, String relativePartitionPath) {
    StoragePath directory = getFilesDirectory(relativePartitionPath).get();
    String instantTime = partitions.get(relativePartitionPath).get(INSTANT_TIME_KEY);
    try {
      return storage.listDirectEntries(directory, ZeroCopyBootstrapRegistry::isDataFile).stream()
          .filter(StoragePathInfo::isFile)
          .map(file -> new StoragePathInfo(
              new StoragePath(directory, ExternalFilePathUtil.appendCommitTimeAndExternalFileMarker(file.getPath().getName(), instantTime)),
              file.getLength(), false, file.getBlockReplication(), file.getBlockSize(), file.getModificationTime()))
          .collect(Collectors.toList());
    } catch (FileNotFoundException e) {
      return Collections.emptyList();
    } catch (IOException e) {
      throw new HoodieIOException("Failed to list registered partition " + relativePartitionPath + " at " + directory, e);
    }
  }

  private static StoragePath folder(StoragePath tableBasePath) {
    return new StoragePath(tableBasePath, HoodieTableMetaClient.ZERO_COPY_BOOTSTRAP_FOLDER_PATH);
  }

  private static Option<StoragePath> latestCompletedSnapshot(HoodieStorage storage, StoragePath folder, HoodieTimeline completedTimeline) {
    List<StoragePathInfo> files;
    try {
      files = storage.listDirectEntries(folder);
    } catch (FileNotFoundException e) {
      return Option.empty();
    } catch (IOException e) {
      throw new HoodieIOException("Failed to list " + folder, e);
    }
    return Option.fromJavaOptional(files.stream()
        .map(file -> SNAPSHOT_FILE_NAME.matcher(file.getPath().getName()))
        .filter(Matcher::matches)
        .map(matcher -> matcher.group(1))
        .filter(completedTimeline::containsOrBeforeTimelineStarts)
        .max(Comparator.naturalOrder())
        .map(instantTime -> new StoragePath(folder, instantTime + ".json")));
  }

  private static ZeroCopyBootstrapRegistry read(HoodieStorage storage, StoragePath snapshot) {
    byte[] bytes = FileIOUtils.readDataFromPath(storage, snapshot).get();
    try {
      Map<String, Object> content = JsonUtils.getObjectMapper().readValue(bytes, new TypeReference<Map<String, Object>>() {});
      int version = ((Number) content.get(VERSION_KEY)).intValue();
      if (version != VERSION) {
        throw new HoodieIOException("Unsupported zero copy bootstrap registry version " + version + " in " + snapshot);
      }
      @SuppressWarnings("unchecked")
      Map<String, Map<String, String>> partitions = (Map<String, Map<String, String>>) content.get(PARTITIONS_KEY);
      return new ZeroCopyBootstrapRegistry(partitions);
    } catch (IOException e) {
      throw new HoodieIOException("Failed to read zero copy bootstrap registry " + snapshot, e);
    }
  }

  /**
   * Source tables carry marker files such as {@code _SUCCESS} and checksum files next to their data files.
   */
  private static boolean isDataFile(StoragePath path) {
    String name = path.getName();
    return !name.startsWith("_") && !name.startsWith(".")
        && HoodieFileFormat.BASE_FILE_EXTENSIONS.contains(FSUtils.getFileExtension(name));
  }
}
