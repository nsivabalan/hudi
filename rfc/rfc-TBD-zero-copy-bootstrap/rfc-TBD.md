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
# RFC-TBD: Zero-Copy Bootstrap of Partitions

## Proposers

- @nsivabalan

## Approvers

- TBD

## Status

Issue: [apache/hudi#18135](https://github.com/apache/hudi/issues/18135)

Draft. Prototype on branch `zero-copy-bootstrap-registry`. Operating steps are in [runbook.md](runbook.md).

## Abstract

Onboarding a large Hive table to Hudi usually splits its partitions by age. Recent partitions are rewritten
(`FULL_RECORD` bootstrap), older ones are bootstrapped with `METADATA_ONLY` (skeleton files built by reading record
keys). Both modes read the source files. For partitions in cold or archive storage (for example S3 Glacier) that read
triggers a retrieval, which is expensive, slow, or not allowed. Today such partitions are left out of the table, and
queries over it are silently incomplete.

Zero-copy bootstrap registers a partition of another table **without opening, copying or rewriting its files, and
without writing anything under the Hudi table for it**. Queries over the Hudi table return registered and native
partitions together, with no view or query changes.

## Rules

The design rests on two rules:

1. **A partition lives in exactly one place**: under the Hudi table, or under the base path it was registered from.
   Never both.
2. **Registered partitions are read-only.** A write to one is rejected. The only ways a partition leaves the registry
   are `DELETE_PARTITION` and `INSERT_OVERWRITE`, which replace it with nothing or with native files.

And one scoping decision: a table either uses zero-copy bootstrap or `METADATA_ONLY` bootstrap, not both.

## Implementation

### Table property

`hoodie.bootstrap.zero.copy.enable` (default `false`). Set by the first registration. The registry is only loaded when
it is set, so other tables pay nothing. `hoodie.bootstrap.base.path` is not reused: it would make the table look
`METADATA_ONLY` bootstrapped to existing code.

### Layout

```
/data/hive_table/datestr=2022-01-01/part-0.parquet          (untouched)
/data/hudi_table/
  .hoodie/
    hoodie.properties                    hoodie.bootstrap.zero.copy.enable=true
    .aux/.zero_copy_bootstrap/
      20261026101500000.json             {"version":1,"partitions":{
                                            "datestr=2022-01-01":{"basePath":"/data/hive_table","instantTime":"20261026101500000"}}}
    timeline/20261026101500000.replacecommit   write stats: datestr=2022-01-01/part-0.parquet_20261026101500000_hudiext
    metadata/                            FILES: datestr=2022-01-01 -> {part-0.parquet_20261026101500000_hudiext: size}
  datestr=2026-10-01/...                 native partition
  (nothing for datestr=2022-01-01)
```

### Registry

`ZeroCopyBootstrapRegistry` (`hudi-common`).

- One immutable snapshot file per registering or unregistering instant, at
  `.hoodie/.aux/.zero_copy_bootstrap/<instant>.json`. Each holds **all** registered partitions: relative partition
  path to `{basePath, instantTime}`.
- A reader uses the newest snapshot whose instant is completed (or older than the start of the active timeline). A
  snapshot of a pending or failed instant is never seen. Only names matching `<digits>.json` are considered.
- Written with `createImmutableFileInPath`, so a reader sees the old or the new snapshot, never a partial one.
- External files are named with the existing `_hudiext` convention, `<file>_<registering instant>_hudiext`, so file
  groups are built by the existing code and their visibility follows the registering commit.
- Listing a registered partition keeps base-format files only and skips names starting with `_` or `.` (`_SUCCESS`,
  checksum files).

### Registration

`ZeroCopyBootstrapPartitionRegistrar.register(writeClient, externalBasePath, partitions)` (`hudi-client-common`):

1. Reject the table if it has `hoodie.bootstrap.base.path` set, and reject any partition that already exists under the
   table.
2. Set `hoodie.bootstrap.zero.copy.enable=true` if needed.
3. Start a `replacecommit` and move it to inflight.
4. Write the registry snapshot for that instant: the previous snapshot plus the new partitions.
5. List each partition's directory once, and complete the commit with write stats naming the files
   `<file>_<instant>_hudiext` and extra metadata `zeroCopyBootstrapRegistration=true`. With the metadata table enabled,
   this commit adds the files to `FILES`.

If step 5 does not complete, the snapshot's instant is not completed: readers keep the previous snapshot and the
metadata table never saw the files. No file content is read at any step.

### Read path

| Step | With the metadata table | Without it |
|---|---|---|
| Partition list | unchanged (from `FILES`) | `FileSystemBackedTableMetadata` adds registered partitions matching the prefix and pushed-down partition filter; a partition both registered and under the table (in-flight overwrite) is listed once |
| Files of a partition | `BaseTableMetadata` builds file paths under `<registered basePath>/<partition>` instead of under the table | `FileSystemBackedTableMetadata` lists the registered directory live, with `_hudiext` names |
| File-system view | `BaseHoodieTableFileIndex` keeps each file's partition from the listing instead of deriving it from the file's parent directory | same |
| Spark partition prefix pruning | `SparkHoodieTableFileIndex.partitionPathPrefixExists` lists partitions instead of calling `storage.exists(<table>/<prefix>)` on zero-copy tables | same |
| Spark stats pruning | `HoodieFileIndex` adds registered partitions back after partition-stats or expression-index pruning (they have no stats) | n/a |

Rows from registered partitions have null Hudi meta columns. Partition column values come from the partition path.

Initializing the metadata table from a file listing (`HoodieBackedTableMetadataWriter`) includes registered partitions,
listed from their external path, so a table registered without the metadata table can enable it later.

### Write path

- `BaseSparkCommitActionExecutor` rejects a write to a registered partition right after the workload profile is
  built. This must happen before records are routed: otherwise small-file handling sizes an insert into a registered
  file group as an update, and the merge reads the external file.
- `BaseHoodieWriteClient.preCommit` repeats the check at commit time for other engines and paths. The registration
  commit is exempt.
- `INSERT_OVERWRITE` and `INSERT_OVERWRITE_TABLE` pass the check: they replace the registered files without reading
  them.

### Leaving the registry

- For a `DELETE_PARTITION` or `INSERT_OVERWRITE` commit that replaces registered partitions,
  `unregisterReplacedPartitions` writes a snapshot for the same instant without them. It runs inside the commit lock
  after reloading the timeline, so it builds on any snapshot written by a concurrent overwrite. The snapshot becomes
  visible with the commit.
- The metadata table keeps listing the replaced `_hudiext` entries, now resolved under the table path and hidden as
  replaced, until the cleaner removes them.
- The cleaner (`CleanPlanner`) cleans replaced external file groups by their recorded `_hudiext` name under the table
  path. It removes the metadata table entry and never touches the external base path.
- Rollback (`BaseRollbackActionExecutor`) deletes the rolled-back instant's snapshot before the instant leaves the
  timeline. This is required: a snapshot older than the active timeline is taken as completed.

## Rollout/Adoption Plan

- Opt-in per table. Tables without the property see no behavior change and no extra I/O.
- **Older readers are not safe on a zero-copy table.** Without the metadata table they do not see registered
  partitions; with it they fail with file-not-found under `<table>/<partition>`. A table version bump or a reader gate
  is required before release.
- Supported in the prototype: Copy-on-Write, partitioned tables, Spark reads and writes.
- Not yet covered:
  - Table services: clustering and compaction planners, rollback/restore, archival of the replace commit before its
    replaced entries are cleaned, Hive sync after an overwrite moves a partition.
  - Metadata table indexers (column stats, partition stats, bloom, record index, secondary index) do not read
    registered files today, but this is not enforced. They must skip them explicitly.
  - Small-file handling excluding external file groups in general.
  - A dedicated operation type for registration (the prototype uses `INSERT_OVERWRITE` plus the extra-metadata marker)
    and `REGISTER_ONLY` in `BootstrapMode`.
  - Merge-on-Read and non-partitioned tables.
  - Flink, Hive input format, Presto and Trino read paths, and their `storage.exists` shortcuts.
  - Registry snapshot cleanup, `HoodieMetadataTableValidator`, refresh of the cached registry on
    `HoodieBackedTableMetadata.reset()`.

## Test Plan

`TestZeroCopyBootstrapRead` (`hudi-spark`, Spark 3.5), 17 tests, metadata table on and off:

- Only registered partitions, only native partitions, and both, including native writes after registration with the
  metadata table compacted every commit. Filters on each side; meta columns null for registered rows; nothing written
  under the table for registered partitions; with the metadata table, `FILES` paths resolve under the external path.
- Incomplete registration is invisible and the previous snapshot is used.
- Registered without the metadata table, then the metadata table initialized from a listing.
- Write into a registered partition is rejected and the table is unchanged.
- Registration with column stats and partition stats enabled over a partition holding an unreadable file succeeds.
- Data skipping with column stats and partition stats keeps registered partitions.
- `DELETE_PARTITION` and `INSERT_OVERWRITE` unregister, leave the external files untouched, and the cleaner removes
  only `_hudiext` entries. Rollback of an unregistering commit deletes its snapshot.

Before release: the table-service and indexer items above, and the same scenarios on Merge-on-Read tables.
