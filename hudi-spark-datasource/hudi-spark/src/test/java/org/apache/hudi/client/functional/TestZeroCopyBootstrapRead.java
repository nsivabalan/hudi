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

package org.apache.hudi.client.functional;

import org.apache.hudi.avro.model.HoodieCleanMetadata;
import org.apache.hudi.client.HoodieWriteResult;
import org.apache.hudi.client.SparkRDDWriteClient;
import org.apache.hudi.client.bootstrap.ZeroCopyBootstrapPartitionRegistrar;
import org.apache.hudi.common.bootstrap.ZeroCopyBootstrapRegistry;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.model.HoodieCleaningPolicy;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.util.ExternalFilePathUtil;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieCleanConfig;
import org.apache.hudi.config.HoodieIndexConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.metadata.HoodieBackedTableMetadata;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;
import org.apache.hudi.testutils.HoodieClientTestBase;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.hudi.index.HoodieIndex.IndexType.INMEMORY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Asserts that a table reads partitions registered by zero copy bootstrap, alongside or instead of partitions under the
 * table, with and without the metadata table.
 * <p>
 * The registered partitions belong to a Hive table: its parquet files carry neither the Hudi metadata columns nor the
 * partition column. Registering lists their files without opening them; nothing is copied and nothing is written under
 * the table for them. Their base path is recorded only in {@link ZeroCopyBootstrapRegistry}.
 */
public class TestZeroCopyBootstrapRead extends HoodieClientTestBase {

  private static final String TABLE_NAME = "hudi_table";
  private static final StructType TABLE_SCHEMA = new StructType()
      .add("id", DataTypes.IntegerType)
      .add("name", DataTypes.StringType)
      .add("datestr", DataTypes.StringType);
  private static final StructType HIVE_FILE_SCHEMA = new StructType()
      .add("id", DataTypes.IntegerType)
      .add("name", DataTypes.StringType);
  private static final String AVRO_SCHEMA = "{\"type\":\"record\",\"name\":\"hudi_table_record\",\"namespace\":\"hoodie.hudi_table\",\"fields\":["
      + "{\"name\":\"id\",\"type\":[\"null\",\"int\"],\"default\":null},"
      + "{\"name\":\"name\",\"type\":[\"null\",\"string\"],\"default\":null},"
      + "{\"name\":\"datestr\",\"type\":[\"null\",\"string\"],\"default\":null}]}";

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testReadOnlyRegisteredPartitions(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01", 101, 102, 103);
    writeHivePartition(hivePath, "datestr=2022-01-02", 104, 105);
    createTable(tablePath);

    register(tablePath, AVRO_SCHEMA, metadataEnabled, false, hivePath, "datestr=2022-01-01", "datestr=2022-01-02");

    assertFalse(storage.exists(new StoragePath(tablePath, "datestr=2022-01-01")), "nothing is written under the table for the partition");
    if (metadataEnabled) {
      assertMetadataTableFilesUnder(tablePath, "datestr=2022-01-01", new StoragePath(hivePath, "datestr=2022-01-01"));
    }
    assertIds(readTable(tablePath, metadataEnabled), 101, 102, 103, 104, 105);
    assertIds(readTable(tablePath, metadataEnabled).where("datestr = '2022-01-02'"), 104, 105);
    assertMetaColumnsNullForRegisteredRows(readTable(tablePath, metadataEnabled));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testReadOnlyNativePartitions(boolean metadataEnabled) {
    String tablePath = tablePath();
    writeRows(tablePath, metadataEnabled, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"), RowFactory.create(2, "bob", "2026-10-02"));

    assertIds(readTable(tablePath, metadataEnabled), 1, 2);
    assertIds(readTable(tablePath, metadataEnabled).where("datestr = '2026-10-02'"), 2);
  }

  /**
   * Partitions under both base paths, registered after the table has native partitions and followed by another native
   * write. With the metadata table, it is compacted after every commit.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testReadRegisteredAndNativePartitions(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01", 101, 102, 103);
    writeRows(tablePath, metadataEnabled, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"), RowFactory.create(2, "bob", "2026-10-01"));

    register(tablePath, tableSchema(tablePath), metadataEnabled, false, hivePath, "datestr=2022-01-01");
    writeRows(tablePath, metadataEnabled, false, SaveMode.Append, RowFactory.create(3, "carol", "2026-10-02"));

    assertIds(readTable(tablePath, metadataEnabled), 1, 2, 3, 101, 102, 103);
    assertIds(readTable(tablePath, metadataEnabled).where("datestr = '2022-01-01'"), 101, 102, 103);
    assertIds(readTable(tablePath, metadataEnabled).where("datestr >= '2026-10-01'"), 1, 2, 3);
    assertMetaColumnsNullForRegisteredRows(readTable(tablePath, metadataEnabled));
  }

  /**
   * A registration whose instant never completes leaves its registry snapshot behind; readers keep the previous one.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testIncompleteRegistrationIsNotVisible(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01", 101, 102);
    writeHivePartition(hivePath, "datestr=2022-01-02", 103);
    createTable(tablePath);
    register(tablePath, AVRO_SCHEMA, metadataEnabled, false, hivePath, "datestr=2022-01-01");

    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, writeConfig(tablePath, AVRO_SCHEMA, metadataEnabled, false))) {
      HoodieTableMetaClient tableMetaClient = reloadMetaClient(tablePath);
      String pendingInstant = client.startCommit(HoodieTimeline.REPLACE_COMMIT_ACTION, tableMetaClient);
      ZeroCopyBootstrapRegistry.load(tableMetaClient)
          .withPartitions(hivePath, Collections.singletonList("datestr=2022-01-02"), pendingInstant)
          .write(tableMetaClient, pendingInstant);
    }

    assertEquals(Collections.singleton("datestr=2022-01-01"), ZeroCopyBootstrapRegistry.load(reloadMetaClient(tablePath)).getPartitionPaths());
    assertIds(readTable(tablePath, metadataEnabled), 101, 102);
  }

  /**
   * Partitions registered while the table has no metadata table are picked up when it is initialized from a listing.
   */
  @Test
  public void testMetadataTableInitializedFromListingIncludesRegisteredPartitions() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01", 101, 102, 103);
    writeRows(tablePath, false, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));
    register(tablePath, tableSchema(tablePath), false, false, hivePath, "datestr=2022-01-01");

    writeRows(tablePath, true, false, SaveMode.Append, RowFactory.create(2, "bob", "2026-10-02"));

    assertTrue(reloadMetaClient(tablePath).getTableConfig().isMetadataTableAvailable());
    assertMetadataTableFilesUnder(tablePath, "datestr=2022-01-01", new StoragePath(hivePath, "datestr=2022-01-01"));
    assertIds(readTable(tablePath, true), 1, 2, 101, 102, 103);
  }

  @Test
  public void testWriteToRegisteredPartitionIsRejected() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01", 101);
    writeRows(tablePath, true, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));
    register(tablePath, tableSchema(tablePath), true, false, hivePath, "datestr=2022-01-01");

    Exception e = assertThrows(Exception.class,
        () -> writeRows(tablePath, true, false, SaveMode.Append, RowFactory.create(2, "bob", "2022-01-01")));
    assertTrue(rootCauseMessage(e).contains("registered by zero copy bootstrap"), rootCauseMessage(e));
    assertIds(readTable(tablePath, true), 1, 101);
  }

  /**
   * With column stats and partition stats enabled, registering must not open the files: the partition here holds a
   * file that is not parquet at all, standing in for an archived object whose contents cannot be read.
   */
  @Test
  public void testRegistrationWithStatsIndexesDoesNotReadFiles() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeRows(tablePath, true, true, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));
    StoragePath unreadable = new StoragePath(hivePath, "datestr=2021-01-01/part-00000-archived.parquet");
    try (OutputStream out = storage.create(unreadable, true)) {
      out.write("not a parquet file".getBytes(StandardCharsets.UTF_8));
    }

    register(tablePath, tableSchema(tablePath), true, true, hivePath, "datestr=2021-01-01");

    assertMetadataTableFilesUnder(tablePath, "datestr=2021-01-01", new StoragePath(hivePath, "datestr=2021-01-01"));
  }

  /**
   * Data skipping with column stats and partition stats must not prune registered partitions, which have no stats.
   */
  @Test
  public void testDataSkippingKeepsRegisteredPartitions() throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01", 101, 102, 103);
    writeRows(tablePath, true, true, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"), RowFactory.create(2, "bob", "2026-10-02"));
    register(tablePath, tableSchema(tablePath), true, true, hivePath, "datestr=2022-01-01");

    Dataset<Row> table = sparkSession.read().format("hudi")
        .option(HoodieMetadataConfig.ENABLE.key(), "true")
        .option(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), "true")
        .option("hoodie.enable.data.skipping", "true")
        .load(tablePath);
    assertIds(table.where("id > 100"), 101, 102, 103);
    assertIds(table.where("name = 'name_102'"), 102);
    assertIds(table.where("datestr = '2022-01-01' and id >= 102"), 102, 103);
  }

  /**
   * Replacing registered file groups (here by dropping the partition) makes them eligible to clean. The cleaner must
   * remove them from the table without deleting the files where they live.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testCleanOfReplacedRegisteredFilesKeepsThem(boolean metadataEnabled) throws Exception {
    String tablePath = tablePath();
    String hivePath = hivePath();
    writeHivePartition(hivePath, "datestr=2022-01-01", 101, 102, 103);
    List<StoragePathInfo> hiveFiles = storage.listDirectEntries(new StoragePath(hivePath, "datestr=2022-01-01"));
    writeRows(tablePath, metadataEnabled, false, SaveMode.Overwrite, RowFactory.create(1, "alice", "2026-10-01"));
    String schema = tableSchema(tablePath);
    register(tablePath, schema, metadataEnabled, false, hivePath, "datestr=2022-01-01");

    HoodieWriteConfig cleanConfig = HoodieWriteConfig.newBuilder().withProperties(writeConfig(tablePath, schema, metadataEnabled, false).getProps())
        .withCleanConfig(HoodieCleanConfig.newBuilder().withAutoClean(false)
            .withCleanerPolicy(HoodieCleaningPolicy.KEEP_LATEST_FILE_VERSIONS).retainFileVersions(1).build())
        .build();
    HoodieCleanMetadata cleanMetadata;
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, cleanConfig)) {
      String instantTime = client.startCommit(HoodieTimeline.REPLACE_COMMIT_ACTION);
      HoodieWriteResult result = client.deletePartitions(Collections.singletonList("datestr=2022-01-01"), instantTime);
      client.commit(instantTime, jsc.parallelize(result.getWriteStatuses().collect(), 1), Option.empty(),
          HoodieTimeline.REPLACE_COMMIT_ACTION, result.getPartitionToReplaceFileIds(), Option.empty());
      cleanMetadata = client.clean();
    }

    assertNotNull(cleanMetadata, "the replaced registered file groups are eligible to clean");
    List<String> cleaned = cleanMetadata.getPartitionMetadata().get("datestr=2022-01-01").getSuccessDeleteFiles();
    assertEquals(hiveFiles.stream().filter(file -> file.getPath().getName().endsWith(".parquet")).count(), cleaned.size(), cleaned.toString());
    assertTrue(cleaned.stream().allMatch(ExternalFilePathUtil::isExternallyCreatedFile), cleaned.toString());
    for (StoragePathInfo hiveFile : hiveFiles) {
      assertTrue(storage.exists(hiveFile.getPath()), "registered file must not be deleted: " + hiveFile.getPath());
    }
    if (metadataEnabled) {
      try (HoodieBackedTableMetadata tableMetadata = new HoodieBackedTableMetadata(context, storage, metadataConfig(true, false), tablePath, true)) {
        assertTrue(tableMetadata.getAllFilesInPartition(new StoragePath(tablePath, "datestr=2022-01-01")).isEmpty());
      }
    }
    assertIds(readTable(tablePath, metadataEnabled), 1);
  }

  private void register(String tablePath, String schema, boolean metadataEnabled, boolean statsEnabled, String externalBasePath, String... partitions) {
    try (SparkRDDWriteClient<?> client = new SparkRDDWriteClient<>(context, writeConfig(tablePath, schema, metadataEnabled, statsEnabled))) {
      ZeroCopyBootstrapPartitionRegistrar.register(client, externalBasePath, Arrays.asList(partitions));
    }
  }

  private HoodieWriteConfig writeConfig(String tablePath, String schema, boolean metadataEnabled, boolean statsEnabled) {
    return HoodieWriteConfig.newBuilder()
        .withPath(tablePath)
        .forTable(TABLE_NAME)
        .withSchema(schema)
        .withIndexConfig(HoodieIndexConfig.newBuilder().withIndexType(INMEMORY).build())
        .withEmbeddedTimelineServerEnabled(false)
        .withMetadataConfig(metadataConfig(metadataEnabled, statsEnabled))
        .build();
  }

  private void createTable(String tablePath) throws IOException {
    HoodieTableMetaClient.newTableBuilder()
        .setTableType(HoodieTableType.COPY_ON_WRITE)
        .setTableName(TABLE_NAME)
        .setRecordKeyFields("id")
        .setPartitionFields("datestr")
        .setHiveStylePartitioningEnable(true)
        .initTable(storageConf, tablePath);
  }

  private void assertMetadataTableFilesUnder(String tablePath, String partition, StoragePath expectedDirectory) throws Exception {
    try (HoodieBackedTableMetadata tableMetadata = new HoodieBackedTableMetadata(context, storage, metadataConfig(true, false), tablePath, true)) {
      List<StoragePathInfo> files = tableMetadata.getAllFilesInPartition(new StoragePath(tablePath, partition));
      assertFalse(files.isEmpty(), partition);
      assertTrue(files.stream().allMatch(file -> file.getPath().getParent().equals(expectedDirectory)), files.toString());
    }
  }

  private static void assertIds(Dataset<Row> rows, Integer... expectedIds) {
    Set<Integer> ids = rows.collectAsList().stream().map(row -> row.<Integer>getAs("id")).collect(Collectors.toSet());
    assertEquals(new HashSet<>(Arrays.asList(expectedIds)), ids);
  }

  private static void assertMetaColumnsNullForRegisteredRows(Dataset<Row> table) {
    List<Row> registeredRows = table.where("id > 100").collectAsList();
    assertFalse(registeredRows.isEmpty());
    for (Row row : registeredRows) {
      assertNull(row.getAs("_hoodie_record_key"));
      assertNull(row.getAs("_hoodie_commit_time"));
    }
  }

  private static String rootCauseMessage(Throwable e) {
    StringBuilder messages = new StringBuilder();
    for (Throwable cause = e; cause != null; cause = cause.getCause()) {
      messages.append(cause.getMessage()).append(" | ");
    }
    return messages.toString();
  }

  private Dataset<Row> readTable(String tablePath, boolean metadataEnabled) {
    return sparkSession.read().format("hudi")
        .option(HoodieMetadataConfig.ENABLE.key(), String.valueOf(metadataEnabled))
        .load(tablePath);
  }

  private void writeRows(String tablePath, boolean metadataEnabled, boolean statsEnabled, SaveMode saveMode, Row... rows) {
    sparkSession.createDataFrame(Arrays.asList(rows), TABLE_SCHEMA).write().format("hudi")
        .option("hoodie.table.name", TABLE_NAME)
        .option("hoodie.datasource.write.recordkey.field", "id")
        .option("hoodie.datasource.write.partitionpath.field", "datestr")
        .option("hoodie.datasource.write.hive_style_partitioning", "true")
        .option("hoodie.datasource.write.operation", "insert")
        .option("hoodie.embed.timeline.server", "false")
        .option(HoodieMetadataConfig.ENABLE.key(), String.valueOf(metadataEnabled))
        .option(HoodieMetadataConfig.ENABLE_METADATA_INDEX_COLUMN_STATS.key(), String.valueOf(statsEnabled))
        .option(HoodieMetadataConfig.ENABLE_METADATA_INDEX_PARTITION_STATS.key(), String.valueOf(statsEnabled))
        .option(HoodieMetadataConfig.COMPACT_NUM_DELTA_COMMITS.key(), "1")
        .mode(saveMode)
        .save(tablePath);
  }

  private void writeHivePartition(String hivePath, String partition, Integer... ids) {
    List<Row> rows = Arrays.stream(ids).map(id -> RowFactory.create(id, "name_" + id)).collect(Collectors.toList());
    sparkSession.createDataFrame(rows, HIVE_FILE_SCHEMA).repartition(2)
        .write().mode(SaveMode.Overwrite).parquet(new StoragePath(hivePath, partition).toString());
  }

  private String tableSchema(String tablePath) throws Exception {
    return new TableSchemaResolver(reloadMetaClient(tablePath)).getTableSchema(false).toString();
  }

  private static HoodieMetadataConfig metadataConfig(boolean metadataEnabled, boolean statsEnabled) {
    return HoodieMetadataConfig.newBuilder()
        .enable(metadataEnabled)
        .withMetadataIndexColumnStats(statsEnabled)
        .withMetadataIndexPartitionStats(statsEnabled)
        .withMaxNumDeltaCommitsBeforeCompaction(1)
        .build();
  }

  private HoodieTableMetaClient reloadMetaClient(String tablePath) {
    return HoodieTableMetaClient.builder().setConf(storageConf).setBasePath(tablePath).build();
  }

  private String tablePath() {
    return basePath + "/" + TABLE_NAME;
  }

  private String hivePath() {
    return basePath + "/hive_table";
  }
}
