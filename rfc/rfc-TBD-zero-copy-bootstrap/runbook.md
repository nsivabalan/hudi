<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->
# Zero-Copy Bootstrap Runbook

How to register partitions of an existing table into a Hudi table without copying or reading their files, check the
result, and take partitions back out. Design: [rfc-TBD.md](rfc-TBD.md).

> Prototype status. Registration is a Java API only; there is no CLI command, SQL procedure or `BootstrapMode` yet.
> Use it on Copy-on-Write, partitioned tables, read and written from Spark. See [Limits](#limits) before using it on a
> table other jobs touch.

## 1. Before you start

| Check | Why |
|---|---|
| The Hudi table is Copy-on-Write and partitioned, with the same partition field(s) as the source | Merge-on-Read and non-partitioned tables are not covered |
| Partition paths are the same in both tables, e.g. `datestr=2022-01-01` | The relative path is used as-is under the source base path; no path translation |
| The Hudi table was **not** bootstrapped with `METADATA_ONLY` (`hoodie.bootstrap.base.path` unset) | Registration rejects it |
| None of the partitions to register exist under the Hudi table | Registration rejects them: a partition lives in one place only |
| The write schema matches the source files' schema | The files are read with the table schema; nothing checks them at registration |
| Source files are a base format (`.parquet`, `.orc`, ...) directly in the partition directory | Only direct children with a base-format extension are registered; `_*` and `.*` names are skipped |
| Nothing will write to, compact or delete files in those source directories afterwards | Files are listed once at registration (with the metadata table) and read in place |
| No other writer, clustering or compaction job runs on the table during registration | Table services are not yet aware of registered partitions |
| All readers of the table run a build with this change | Older readers either miss registered partitions or fail with file-not-found |

## 2. Register partitions

The table must already exist (created by a normal Hudi write or `HoodieTableMetaClient.newTableBuilder()`). From
`spark-shell` with the Hudi Spark bundle built from this branch:

```scala
import org.apache.hudi.client.SparkRDDWriteClient
import org.apache.hudi.client.bootstrap.ZeroCopyBootstrapPartitionRegistrar
import org.apache.hudi.client.common.HoodieSparkEngineContext
import org.apache.hudi.config.HoodieWriteConfig
import org.apache.hudi.common.config.HoodieMetadataConfig
import org.apache.spark.api.java.JavaSparkContext
import scala.collection.JavaConverters._

val tablePath  = "s3://bucket/hudi/orders"
val sourcePath = "s3://bucket/hive/orders"          // base path of the table the partitions live in
val partitions = Seq("datestr=2022-01-01", "datestr=2022-01-02")
val schema     = spark.read.parquet(s"$sourcePath/${partitions.head}").schema   // see note below

val config = HoodieWriteConfig.newBuilder()
  .withPath(tablePath)
  .forTable("orders")
  .withSchema(org.apache.hudi.HoodieSchemaConversionUtils.convertStructTypeToHoodieSchema(schema, "hoodie.orders").toString)
  .withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(true).build())   // match the table's setting
  .build()

val client = new SparkRDDWriteClient(new HoodieSparkEngineContext(new JavaSparkContext(spark.sparkContext)), config)
try {
  val instant = ZeroCopyBootstrapPartitionRegistrar.register(client, sourcePath, partitions.asJava)
  println(s"registered by $instant")
} finally client.close()
```

Notes:

- Reading the schema from a source file opens that file. For partitions in archive storage, take the schema from the
  source table's catalog entry, or from a partition in standard storage, instead.
- Registration lists each partition directory once. It never opens a file, including with column stats or partition
  stats enabled.
- Registering more partitions later is the same call. Each call writes a new snapshot holding all registered
  partitions.
- Use the same metadata table setting as the table's writers. With the metadata table on, this commit is what adds
  the files to it.

## 3. Check the result

1. **Table property**: `.hoodie/hoodie.properties` has `hoodie.bootstrap.zero.copy.enable=true`.
2. **Timeline**: a completed `<instant>.replacecommit` whose extra metadata has `zeroCopyBootstrapRegistration=true`
   and whose write stats name `<partition>/<file>_<instant>_hudiext` for each source file.
3. **Registry**: `.hoodie/.aux/.zero_copy_bootstrap/<instant>.json` lists every registered partition with its
   `basePath`.
4. **Nothing under the table**: no `<tablePath>/<partition>` directory for registered partitions.
5. **Query**:

   ```scala
   val df = spark.read.format("hudi").load(tablePath)
   df.groupBy("datestr").count().show()                          // registered and native partitions
   df.filter("datestr = '2022-01-01'").count()                   // matches the source partition's row count
   ```

   Rows from registered partitions have null `_hoodie_*` columns.

If the registration job died before completing, the instant stays inflight and its snapshot is ignored. Roll back the
failed instant as with any failed write (the next write does this, or use `hudi-cli` `commit rollback`); the rollback
deletes the snapshot.

## 4. Write to a registered partition

Not allowed. Upserts, inserts and deletes touching a registered partition fail with:

```
Partitions [datestr=2022-01-01] are registered by zero copy bootstrap and are read-only
```

To change data in a registered partition, overwrite it (next section). The rest of the table takes writes as usual.

## 5. Take a partition out of the registry

| Goal | Operation |
|---|---|
| Drop the partition from the table, leave the source files | `DELETE_PARTITION` on it |
| Move the partition under the table, with new or rewritten data | `INSERT_OVERWRITE` covering it |

Either commit writes a registry snapshot without the partition; it takes effect when the commit completes. Source files
are never deleted. With the metadata table, the old `_hudiext` entries stay hidden as replaced until the cleaner runs;
the cleaner removes only those entries, never files under the source path.

Spark SQL examples. The prototype tests cover the write client calls (`deletePartitions`, `insertOverwrite`); the SQL
statements below map to the same operations but have not been run against a registered partition yet:

```sql
ALTER TABLE orders DROP PARTITION (datestr = '2022-01-01');

INSERT OVERWRITE TABLE orders PARTITION (datestr = '2022-01-01')
SELECT id, name, ... FROM some_source WHERE datestr = '2022-01-01';
```

Rolling back such a commit deletes its snapshot, so the partition is registered again.

After an overwrite, re-run Hive sync if the table is synced: the partition's location moves from the source path to
the table path, and sync does not yet handle that automatically.

## 6. Troubleshooting

| Symptom | Likely cause | Action |
|---|---|---|
| `Zero copy bootstrap cannot be combined with a metadata-only bootstrapped table` | `hoodie.bootstrap.base.path` is set | Use a new table |
| `Partition ... already exists under the table` | A native partition with that path exists | Register a different partition, or `DELETE_PARTITION` the native one first |
| Registered partition returns no rows | Partition path does not exist under the source base path (listing is empty), or files have a non-base-format extension | Check `<basePath>/<partition>` listing |
| Registered partition missing from results with metadata table on | Registration commit not completed | Check timeline; roll back and re-register |
| `FileNotFoundException` under `<table>/<partition>` | Reader without this change | Upgrade the reader |
| `FileNotFoundException` under the source path | Source files were moved or compacted after registration | Restore them, or `DELETE_PARTITION` and register again |
| Wrong values or schema errors on registered rows | Source schema differs from the table schema | Align schemas; the prototype does not check this |

## Limits

- Copy-on-Write, partitioned tables; Spark only. Flink, Hive, Presto and Trino readers do not resolve registered
  partitions.
- Clustering, compaction planning and rollback/restore are not yet made aware of registered partitions; do not run them
  over registered partitions.
- No table version gate: older readers on the table misbehave as described above.
- Registry snapshots accumulate (one per registration, delete or overwrite of a registered partition); there is no
  cleanup yet.
- `HoodieMetadataTableValidator` does not understand registered partitions and will report mismatches.
