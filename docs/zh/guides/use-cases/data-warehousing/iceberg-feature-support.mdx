---
title: 'Apache Iceberg 功能支持'
sidebarTitle: 'Iceberg 功能支持'
slug: /use-cases/data-lake/iceberg-feature-support
description: '详细介绍 ClickHouse 在读取和写入时对 Apache Iceberg 规范各项功能的支持情况，包括格式版本、数据类型、分区、删除、行血缘关系、快照、维护、统计信息和目录。'
keywords: ['iceberg', 'apache iceberg', 'iceberg v3', 'deletion vectors', 'row lineage', 'variant', 'data lake', 'lakehouse', 'feature support', 'catalog']
doc_type: 'reference'
---

本页列出了 [Apache Iceberg 表规范](https://iceberg.apache.org/spec/)中的各项功能，并逐项说明 ClickHouse 在读取和写入 Iceberg 表时是否支持该功能。本页是对[支持矩阵](/zh/guides/use-cases/data-warehousing/support-matrix)的补充，后者从更宏观的层面对各种开放表格式和目录进行了比较。

本页信息适用于最新版本的 ClickHouse。对于近期新增的功能，说明中会注明其引入版本。

**图例：** ✅ 已支持 | ⚠️ 部分支持或实验性 (参见说明)  | ❌ 不支持 | — 不适用

## ClickHouse 如何访问 Iceberg 表 {#access-methods}

| 访问方式                                                                        |  读取 |  写入 | 说明                                                                                                 |
| --------------------------------------------------------------------------- | :-: | :-: | -------------------------------------------------------------------------------------------------- |
| [`iceberg` 表函数](/zh/reference/functions/table-functions/iceberg)               |  ✅  |  ✅  | `icebergS3` (别名 `iceberg`，也适用于 GCS 及其他兼容 S3 的存储) 、`icebergAzure`、`icebergHDFS`、`icebergLocal`      |
| [`icebergCluster` 表函数](/zh/reference/functions/table-functions/icebergCluster) |  ✅  |  —  | 在集群各节点间进行分布式读取：`icebergS3Cluster`、`icebergAzureCluster`、`icebergHDFSCluster`、`icebergLocalCluster` |
| [`Iceberg` 表引擎](/zh/reference/engines/table-engines/integrations/iceberg)      |  ✅  |  ✅  | `IcebergS3`、`IcebergAzure`、`IcebergHDFS`、`IcebergLocal`；支持通过并行副本读取                                 |
| [`DataLakeCatalog` 数据库引擎](/zh/reference/engines/database-engines/datalake)     |  ✅  |  ✅  | 将 Iceberg 目录中的表以 ClickHouse 数据库的形式呈现。参见[目录](#catalogs)。                                            |
| 命名集合                                                                        |  ✅  |  ✅  | 连接参数可存储在[命名集合](/zh/concepts/features/configuration/server-config/named-collections)中                  |

写入目前为测试版功能：所有修改 Iceberg 表的操作 (`INSERT`、`ALTER TABLE`、`DELETE`、`UPDATE`、`DROP PARTITION`、维护命令) 都需要启用设置 `allow_insert_into_iceberg = 1`。在下表中，**写入**列中的“✅”表示启用该设置后即可执行此操作。需要额外启用实验性设置的操作标记为“⚠️”，并在说明列中注明所需设置。

## 格式版本 {#format-versions}

| 功能     |  读取 |  写入 | 说明                                                                                                                                                                           |
| ------ | :-: | :-: | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 格式版本 1 |  ✅  |  ⚠️ | 可通过表设置 `iceberg_format_version = 1` 创建表并追加数据。`DELETE`、`UPDATE`、`DROP PARTITION`、合并整理及维护命令需要版本 2 或更高版本。                                                                       |
| 格式版本 2 |  ✅  |  ✅  | ClickHouse 所创建表的默认版本。支持所有写入操作。                                                                                                                                               |
| 格式版本 3 |  ✅  |  ⚠️ | 读取支持涵盖删除向量、行血缘关系、默认值及新增的数据类型。可通过 `iceberg_format_version = 3` 创建表，`INSERT` 会分配行 ID。版本 3 暂不支持 `ALTER TABLE ... DELETE`、`ALTER TABLE ... UPDATE`、`DROP PARTITION`、合并整理及清单合并整理。 |
| 格式版本 4 |  ❌  |  ❌  | 不支持：该规范尚未定稿。                                                                                                                                                                 |

## 数据类型 {#data-types}

在下表中，**写入**列表示 ClickHouse 能否通过 `CREATE TABLE` 或 `ALTER TABLE` 创建该类型的列并写入其值。

| Iceberg 类型                       |  规范 | 读取时的 ClickHouse 类型                   |  读取 |  写入 | 说明                                                                                                                                                 |
| -------------------------------- | :-: | ------------------------------------ | :-: | :-: | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| `boolean`                        |  v1 | `Bool`                               |  ✅  |  ✅  |                                                                                                                                                    |
| `int`                            |  v1 | `Int32`                              |  ✅  |  ✅  | 写入时，`Int8`、`Int16`、`UInt8` 和 `UInt16` 列会被拓宽为 `int`。                                                                                                |
| `long`                           |  v1 | `Int64`                              |  ✅  |  ✅  | 写入时，`UInt32` 列会被拓宽为 `long`。`UInt64` 无法写入。                                                                                                          |
| `float`, `double`                |  v1 | `Float32`, `Float64`                 |  ✅  |  ✅  |                                                                                                                                                    |
| `decimal(P, S)`                  |  v1 | `Decimal(P, S)`                      |  ✅  |  ✅  |                                                                                                                                                    |
| `date`                           |  v1 | `Date32`                             |  ✅  |  ✅  | 可由 `Date` 和 `Date32` 写入。                                                                                                                           |
| `time`                           |  v1 | `Int64` (自午夜起经过的微秒数)                 |  ✅  |  ❌  | 无法在 Iceberg 表中创建 `Time` 和 `Time64` 类型的列。                                                                                                           |
| `timestamp`                      |  v1 | `DateTime64(6)`                      |  ✅  |  ✅  | 可由 `DateTime` 和 `DateTime64` 以微秒精度写入。                                                                                                              |
| `timestamptz`                    |  v1 | `DateTime64(6, tz)`                  |  ✅  |  ❌  | 时区由表设置 `iceberg_timezone_for_timestamptz` 指定 (默认为 `UTC`) 。带时区的 `DateTime64` 列会被创建为 `timestamp`。                                                    |
| `timestamp_ns`, `timestamptz_ns` |  v3 | `DateTime64(9)`, `DateTime64(9, tz)` |  ✅  |  ❌  | `DateTime64(9)` 列会被创建为微秒精度的 `timestamp`。                                                                                                           |
| `string`                         |  v1 | `String`                             |  ✅  |  ✅  |                                                                                                                                                    |
| `uuid`                           |  v1 | `UUID`                               |  ✅  |  ✅  |                                                                                                                                                    |
| `fixed(L)`                       |  v1 | `FixedString(L)`                     |  ✅  |  ❌  | 无法在 Iceberg 表中创建 `FixedString` 列。                                                                                                                  |
| `binary`                         |  v1 | `String`                             |  ✅  |  ❌  | `String` 列始终会被创建为 `string`。                                                                                                                        |
| `variant`                        |  v3 | `Dynamic`                            |  ✅  |  ✅  | 支持读取 Parquet 和 Avro 数据文件中未分解 (unshredded) 的 Variant；不支持已分解 (shredded) 的 Variant (`typed_value`) 。可将 `Dynamic` 和 `Variant` 列写入版本 3 的表 (自 26.11 起) 。 |
| `geometry`, `geography`          |  v3 | `Geometry`                           |  ✅  |  ⚠️ | 需设置 `allow_geo_types_in_iceberg = 1`。`Geometry` 列会以 `geometry` 写入；`geography` 无法写入。                                                                |
| `unknown`                        |  v3 | `Nullable(Nothing)`                  |  ✅  |  ❌  | 始终为 `NULL`。可类型提升为任意基本类型 (自 26.11 起) 。                                                                                                              |
| `struct`                         |  v1 | `Tuple`                              |  ✅  |  ✅  | 命名元组。                                                                                                                                              |
| `list`                           |  v1 | `Array`                              |  ✅  |  ✅  |                                                                                                                                                    |
| `map`                            |  v1 | `Map`                                |  ✅  |  ✅  |                                                                                                                                                    |
| 必填字段和可选字段                        |  v1 | 可选基本类型对应 `Nullable`                  |  ✅  |  ✅  | `Nullable` 列以可选字段写入，其他列则以必填字段写入。                                                                                                                   |

## Schema {#schema}

| 功能                                                              |  规范 |  读取 |  写入 | 说明                                                                                                                                                                                   |
| --------------------------------------------------------------- | :-: | :-: | :-: | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| 按字段 ID 进行列投影                                                    |  v1 |  ✅  |  ✅  | Parquet、ORC 和 Avro 数据文件按字段 ID 与 schema 匹配；ClickHouse 写入的数据文件均带有字段 ID。不含字段 ID 的文件则按列名匹配。                                                                                              |
| 名称映射 (`schema.name-mapping.default`)                            |  v1 |  ❌  |  ❌  |                                                                                                                                                                                      |
| 添加、删除、重命名和重新排序列                                                 |  v1 |  ✅  |  ⚠️ | 读取：支持任意变更，包括结构体、列表和 Map 中的嵌套字段。写入：支持对顶层列执行 `ALTER TABLE ... ADD COLUMN` (新列必须为 `Nullable`、`Nullable(Tuple)`、`Variant` 或 `Dynamic` 类型) 、`DROP COLUMN` 和 `RENAME COLUMN`。写入时不支持修改嵌套字段。 |
| 类型提升：`int` → `long`、`float` → `double`、提高 `decimal` 的 precision |  v1 |  ✅  |  ✅  | 通过对顶层列执行 `ALTER TABLE ... MODIFY COLUMN` 写入。                                                                                                                                         |
| 类型提升：必填 → 可选                                                    |  v1 |  ✅  |  ✅  | 按规范要求，不允许从可选改为必填。                                                                                                                                                                    |
| 类型提升：`unknown` → 任意基本类型                                         |  v3 |  ✅  |  —  | 自 26.11 起支持。                                                                                                                                                                         |
| 类型提升：`date` → `timestamp`、`timestamp_ns`                        |  v3 |  ❌  |  ❌  |                                                                                                                                                                                      |
| 默认值：`initial-default`                                           |  v3 |  ✅  |  ❌  | 旧数据文件中的缺失列会以该字段的 `initial-default` 填充，在过滤器中同样生效。                                                                                                                                     |
| 默认值：`write-default`                                             |  v3 |  —  |  ❌  |                                                                                                                                                                                      |
| 标识字段 (`identifier-field-ids`)                                   |  v2 |  ✅  |  ⚠️ | 读取时进行校验。ClickHouse 不允许删除标识列或将其设为 `Nullable`，但本身不会定义标识字段。                                                                                                                             |
| 列注释 (`doc`)                                                     |  v1 |  ❌  |  ❌  |                                                                                                                                                                                      |
| 按规范校验元数据                                                        |  v1 |  ✅  |  —  | 违反规范的元数据将被拒绝，并报错 `ICEBERG_SPECIFICATION_VIOLATION`。                                                                                                                                  |

## 分区 {#partitioning}

| 功能                               |  规范 |  读取 |  写入 | 说明                                                                                                              |
| -------------------------------- | :-: | :-: | :-: | --------------------------------------------------------------------------------------------------------------- |
| `identity` 变换                    |  v1 |  ✅  |  ✅  |                                                                                                                 |
| `year`、`month`、`day`、`hour` 变换   |  v1 |  ✅  |  ✅  | 由函数 `icebergYear`、`icebergMonth`、`icebergDay` 和 `icebergHour` 实现。                                               |
| `bucket[N]` 变换                   |  v1 |  ✅  |  ✅  | 由函数 `icebergBucket` 和 `icebergHash` 实现。                                                                         |
| `truncate[W]` 变换                 |  v1 |  ✅  |  ✅  | 由函数 `icebergTruncate` 实现。                                                                                       |
| `void` 变换                        |  v1 |  ✅  |  ⚠️ | 可以向包含 `void` 分区字段的表写入数据，但无法通过 `CREATE TABLE ... PARTITION BY` 声明此类字段。                                           |
| 多参数变换 (`source-ids`)             |  v3 |  ❌  |  ❌  |                                                                                                                 |
| 隐藏分区                             |  v1 |  ✅  |  ✅  | 基于源列的过滤条件可用于分区剪枝。                                                                                               |
| 创建分区表                            |  v1 |  —  |  ✅  | 使用带变换的 `CREATE TABLE ... PARTITION BY`，每个字段对应一个源列。                                                              |
| 写入分区数据                           |  v1 |  —  |  ✅  | 分区值由 ClickHouse 计算。单次 `INSERT` 最多写入 `iceberg_insert_max_partitions` 个分区 (默认为 100) 。                             |
| 分区演进                             |  v1 |  ✅  |  ⚠️ | 读取：支持包含多个分区规范的表。写入：插入操作使用当前的默认规范。不支持在 ClickHouse 中更改分区规范。                                                       |
| 分区裁剪                             |  v1 |  ✅  |  —  | 默认启用 (`use_iceberg_partition_pruning`) 。                                                                        |
| 基于分区摘要的 manifest 列表裁剪            |  v1 |  ✅  |  ✅  | 默认启用 (`use_iceberg_manifest_list_partition_pruning`) ；ClickHouse 会写入分区摘要。                                       |
| `ALTER TABLE ... DROP PARTITION` |  —  |  —  |  ✅  | 适用于仅含单个分区规范的版本 2 表。参见 [`DROP PARTITION`](/zh/reference/engines/table-engines/integrations/iceberg#drop-partition)。 |

## 排序顺序 {#sort-orders}

| 功能         |  规范 |  读取 |  写入 | 说明                                                                                                                      |
| ---------- | :-: | :-: | :-: | ----------------------------------------------------------------------------------------------------------------------- |
| 排序顺序元数据    |  v1 |  ✅  |  ✅  | 表的排序顺序会成为 ClickHouse 表的 sorting key。`CREATE TABLE ... ORDER BY` 用于定义排序顺序 (包括变换) 。                                       |
| 按序读取       |  v1 |  ✅  |  —  | `optimize_read_in_order` 会利用带有当前 `sort_order_id` 的 Parquet 数据文件的排序顺序。                                                   |
| 写入已排序的数据文件 |  v1 |  —  |  ✅  | `INSERT` 会按表的排序顺序对数据文件进行排序，并为其标记对应的 `sort_order_id`，排序所用内存受内存限制 `iceberg_insert_max_sort_buffer_bytes` 约束 (自 26.12 起) 。 |

## 行级删除和更新 {#deletes}

| 功能                                     |  规范 |  读取 |  写入 | 说明                                                                                                      |
| -------------------------------------- | :-: | :-: | :-: | ------------------------------------------------------------------------------------------------------- |
| 位置删除文件                                 |  v2 |  ✅  |  ✅  | `ALTER TABLE ... DELETE`、`ALTER TABLE ... UPDATE` 和 `DELETE FROM` 会写入位置删除文件。                            |
| 等值删除文件                                 |  v2 |  ✅  |  ❌  |                                                                                                         |
| 删除向量 (Puffin `deletion-vector-v1`)     |  v3 |  ✅  |  ❌  | ClickHouse 不会通过 `DELETE` 或 `UPDATE` 修改版本 3 的表。                                                          |
| 读时合并 (Merge-on-read)                   |  v2 |  ✅  |  ✅  | ClickHouse 仅使用此写入模式。                                                                                    |
| 写时复制 (Copy-on-write)                   |  v2 |  ✅  |  ❌  | 其他引擎以写时复制模式写入的表可正常读取。表属性 `write.delete.mode`、`write.update.mode` 和 `write.merge.mode` 不会生效。             |
| `ALTER TABLE ... DELETE`、`DELETE FROM` |  —  |  —  |  ✅  | 适用于使用 Parquet 数据文件的版本 2 表。参见[删除数据](/zh/reference/functions/table-functions/iceberg#iceberg-writes-delete)。 |
| `ALTER TABLE ... UPDATE`               |  —  |  —  |  ✅  | 适用于使用 Parquet 数据文件的版本 2 表。                                                                              |
| `MERGE`、插入或更新                          |  —  |  —  |  ❌  |                                                                                                         |
| `INSERT OVERWRITE`、`TRUNCATE`          |  —  |  —  |  ❌  |                                                                                                         |

## 行血缘关系 {#row-lineage}

| 功能                              |  规范 |  读取 |  写入 | 说明                                                                                        |
| ------------------------------- | :-: | :-: | :-: | ----------------------------------------------------------------------------------------- |
| `_row_id`                       |  v3 |  ✅  |  ✅  | 以虚拟列形式提供。`INSERT` 会为新的数据文件分配 `first-row-id`，并推进表的 `next-row-id`；对于表升级到版本 3 之前已写入的文件，同样如此。 |
| `_last_updated_sequence_number` |  v3 |  ✅  |  ✅  | 以虚拟列形式提供。                                                                                 |

## 写入操作 {#writes}

| 功能                |  只读 |  写入 | 说明                                                                                                                                        |
| ----------------- | :-: | :-: | ----------------------------------------------------------------------------------------------------------------------------------------- |
| 创建空表              |  —  |  ✅  | 使用 `CREATE TABLE`，指定列列表，并可选指定 `PARTITION BY` 和 `ORDER BY`。参见[创建表](/zh/reference/functions/table-functions/iceberg#create-iceberg-table)。     |
| `INSERT` (追加)     |  —  |  ✅  | 自 26.2 起提供 Beta 版。参见[插入数据](/zh/reference/functions/table-functions/iceberg#writes-inserts)。                                                  |
| 数据文件格式            |  ✅  |  ⚠️ | 支持读取 Parquet、ORC 和 Avro 数据文件，也可通过 `INSERT` 写入这些格式。`DELETE` 和 `UPDATE` 要求所有数据文件均为 Parquet 格式。写入格式由表引擎参数决定；表属性 `write.format.default` 不会生效。 |
| 乐观并发              |  —  |  ✅  | 提交通过对下一个元数据文件执行条件写入或通过目录提交来完成。发生冲突的 `INSERT` 会基于新快照进行变基，并以指数退避方式重试，同时复用已写入的文件。                                                            |
| 多表事务              |  —  |  ❌  |                                                                                                                                           |
| `DROP TABLE`      |  —  |  ✅  | 除非设置 `iceberg_delete_data_on_drop = 1`，否则数据文件会被保留。                                                                                        |
| 写入 Iceberg 表的物化视图 |  —  |  ✅  | 包括支持增量刷新的可刷新物化视图。                                                                                                                         |

## 快照与时间旅行 {#snapshots}

| 功能                                            |  规范 |  读取 |  写入 | 说明                                                                                                              |
| --------------------------------------------- | :-: | :-: | :-: | --------------------------------------------------------------------------------------------------------------- |
| 按快照 ID 进行时间旅行                                 |  v1 |  ✅  |  —  | 通过设置 `iceberg_snapshot_id` 实现。参见[时间旅行](/zh/reference/engines/table-engines/integrations/iceberg#time-travel)。      |
| 按时间戳进行时间旅行                                    |  v1 |  ✅  |  —  | 通过设置 `iceberg_timestamp_ms` 实现。                                                                                 |
| 分支和标签                                         |  v2 |  ⚠️ |  ❌  | 不支持按名称读取分支或标签；但可以通过 `iceberg_snapshot_id` 指定其快照 ID 来读取该引用。ClickHouse 仅向 `main` 分支提交。                            |
| 快照摘要                                          |  v1 |  ✅  |  ✅  | ClickHouse 会写入标准摘要字段 (`added-records`、`total-records`、`added-data-files` 等) 。摘要可在 `system.iceberg_history` 中查看。 |
| 元数据日志和 `write.metadata.previous-versions-max` |  v1 |  ✅  |  ✅  | 元数据日志的长度受表属性或设置 `iceberg_metadata_previous_versions_max` (自 26.12 起提供) 限制。                                      |
| 已压缩的元数据文件                                     |  v1 |  ✅  |  ⚠️ | 支持读取已压缩的 `metadata.json` 文件。写入 gzip 压缩的元数据目前为实验性功能 (`iceberg_metadata_compression_method`) 。                    |

## 统计信息与查询优化 {#statistics}

| 功能                                  | 规范 |  只读 |  写入 | 说明                                                                                                                                                                                           |
| ----------------------------------- | :--: | :-: | :-: | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 列范围 (`lower_bounds`、`upper_bounds`) |  v1  |  ✅  |  ✅  | 用于跳过数据文件。                                                                                                                                                                                    |
| Null 和 NaN 计数                       |  v1  |  ✅  |  ✅  |                                                                                                                                                                                              |
| `value_counts`                      |  v1  |  ✅  |  ❌  |                                                                                                                                                                                              |
| `split_offsets`                     |  v1  |  ✅  |  ✅  | 用于在多个读取器之间拆分数据文件，无需读取 Parquet footer。                                                                                                                                                        |
| 表统计信息：基于 Puffin Theta 草图的 NDV       |  v2  |  ✅  |  ⚠️ | 需同时设置 `use_iceberg_table_statistics_ndv = 1` 和 `use_datalake_metadata_statistics = 1` 才会读取。写入为实验性功能 (`iceberg_write_table_statistics_ndv`，自 26.12 起) 。                                       |
| Puffin 布隆过滤器                        |  v2  |  ❌  |  ❌  | Parquet 数据文件内部的布隆过滤器则会被使用和写入。                                                                                                                                                                |
| 分区统计信息文件                            |  v2  |  ❌  |  ❌  |                                                                                                                                                                                              |
| 供查询优化器使用的统计信息                       |  v1  |  ✅  |  —  | 设置 `use_datalake_metadata_statistics = 1` 后，清单中的行数、不同值、范围和 null 比例将用于 JOIN 重排序 (自 26.11 起) 。                                                                                                 |
| 基于元数据的 `count()`                    |  v1  |  ✅  |  —  | 在不涉及删除文件时，直接根据快照摘要和清单返回结果。                                                                                                                                                                   |
| Parquet 行组、页面和布隆过滤器裁剪               |   —  |  ✅  |  ✅  | ClickHouse 会将页面索引和布隆过滤器写入 Parquet 数据文件。                                                                                                                                                      |
| 基于 JOIN 运行时过滤器的裁剪                   |   —  |  ✅  |  —  | 跳过不可能满足连接条件的数据文件、行组和页面 (自 26.11 起) 。                                                                                                                                                         |
| `ORDER BY ... LIMIT` 优化             |   —  |  ✅  |  —  | Top-N 动态过滤、延迟物化以及查询条件缓存。                                                                                                                                                                     |
| 分布式读取                               |   —  |  ✅  |  —  | 借助 `icebergCluster` 表函数和并行副本实现，还支持按行组拆分文件。                                                                                                                                                   |
| 缓存                                  |   —  |  ✅  |  —  | 元数据缓存、文件系统缓存、用户态页缓存以及列缓存 (Beta 版) 。参见[元数据缓存](/zh/reference/engines/table-engines/integrations/iceberg#metadata-cache)和[数据缓存](/zh/reference/engines/table-engines/integrations/iceberg#data-cache)。 |

## 加密与视图 {#encryption-and-views}

| 功能                                      |  规范  |  读取 |  写入 | 说明 |
| --------------------------------------- | :--: | :-: | :-: | -- |
| 表加密 (`encryption-keys`、`key_metadata`)  |  v3  |  ❌  |  ❌  |    |
| Iceberg 视图                              | 视图规范 |  ❌  |  ❌  |    |

## 元数据内部信息 {#introspection}

| 功能                                                                                             | 说明                                                                                                                                                           |
| ---------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| [`system.iceberg_history`](/zh/reference/system-tables/iceberg_history)                           | 快照历史，包含操作及摘要信息。                                                                                                                                              |
| [`system.iceberg_files`](/zh/reference/system-tables/iceberg_files)                               | 当前快照的数据文件和删除文件，及其统计信息。                                                                                                                                       |
| [`system.iceberg_metadata_log_entries`](/zh/reference/system-tables/iceberg_metadata_log_entries) | 表的元数据文件，以及每个文件对应的快照、schema 和序列号 (自 26.11 起) 。                                                                                                                |
| [`system.iceberg_metadata_log`](/zh/reference/system-tables/iceberg_metadata_log)                 | 记录查询所读取的元数据条目和清单条目的日志，通过 `iceberg_metadata_log_level` 启用。                                                                                                    |
| 虚拟列                                                                                            | `_path`、`_file`、`_size`、`_time`、`_etag`、`_row_number`、`_data_lake_snapshot_version`、`_iceberg_metadata_file_path`、`_row_id`、`_last_updated_sequence_number`。 |
| 元数据表 (`snapshots`、`manifests`、`partitions`、`refs`)                                             | 不支持以表后缀的形式访问；请改用上述系统表。                                                                                                                                       |

## 目录 {#catalogs}

[`DataLakeCatalog`](/zh/reference/engines/database-engines/datalake) 数据库引擎用于连接 Iceberg 目录。除 Hive Metastore 属于实验性功能 (`enable_database_hms_catalog`) 外，这些目录默认均已启用。通过目录写入时，需设置 `allow_insert_into_iceberg = 1`。

| 目录                                                                           | `catalog_type`  |  只读 | 创建、插入、修改、删除 | 说明                                                                                                                                                                                                                      |
| ---------------------------------------------------------------------------- | --------------- | :-: | :---------: | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [Iceberg REST](/zh/guides/use-cases/data-warehousing/rest-catalog)              | `rest`          |  ✅  |      ✅      | 正式可用。适用于 [Polaris](/zh/guides/use-cases/data-warehousing/polaris-catalog)、[Lakekeeper](/zh/guides/use-cases/data-warehousing/lakekeeper-catalog)、[Nessie](/zh/guides/use-cases/data-warehousing/nessie-catalog) 以及其他 REST 规范的实现。 |
| [AWS Glue](/zh/guides/use-cases/data-warehousing/glue-catalog)                  | `glue`          |  ✅  |      ✅      | 正式可用。                                                                                                                                                                                                                   |
| [Databricks Unity Catalog](/zh/guides/use-cases/data-warehousing/unity-catalog) | `unity`         |  ✅  |      ✅      | 正式可用。支持提供 Delta Lake 表和 Iceberg 表。                                                                                                                                                                                      |
| [Microsoft OneLake](/zh/guides/use-cases/data-warehousing/onelake-catalog)      | `onelake`       |  ✅  |      ✅      | 正式可用。                                                                                                                                                                                                                   |
| [BigLake Metastore](/zh/guides/use-cases/data-warehousing/biglake-catalog)      | `biglake`       |  ✅  |      ✅      | 正式可用。                                                                                                                                                                                                                   |
| [Snowflake Horizon](/zh/guides/use-cases/data-warehousing/horizon-catalog)      | `horizon`       |  ✅  |      ✅      | 正式可用。由 Snowflake 管理的 Iceberg 表。                                                                                                                                                                                         |
| 亚马逊 S3 Tables                                                                | `s3tables`      |  ✅  |      ✅      | 正式可用。使用 AWS SigV4 进行身份验证。                                                                                                                                                                                               |
| [SeaweedFS](/zh/guides/use-cases/data-warehousing/seaweedfs-catalog)            | `rest`          |  ✅  |      ✅      | 通过 SeaweedFS 内置的 REST 目录访问 S3 表桶。                                                                                                                                                                                       |
| Delta Sharing                                                                | `delta_sharing` |  ✅  |      ❌      | 正式可用。扁平命名空间中的 Iceberg 表。                                                                                                                                                                                                |
| Hive Metastore                                                               | `hive`          |  ✅  |      ❌      | Experimental (`enable_database_hms_catalog`) 。                                                                                                                                                                          |

| REST 目录功能              | 已支持 | 说明                                                                       |
| ---------------------- | :-: | ------------------------------------------------------------------------ |
| OAuth2 客户端凭证           |  ✅  | 通过设置 `catalog_credential`、`auth_scope` 和 `oauth_server_uri` 配置。          |
| 静态 Bearer 令牌           |  ✅  | 通过设置 `auth_header` 配置。                                                   |
| 下发的凭证                  |  ✅  | 适用于 S3、GCS 和 Azure，使用 `X-Iceberg-Access-Delegation: vended-credentials`。 |
| 多级命名空间                 |  ✅  | 对于只有单级命名空间的目录，请使用 `flat_namespaces`。                                     |
| 分页                     |  ✅  |                                                                          |
| 仅加载被引用的快照              |  ✅  | 数据库设置 `snapshot_loading_mode = 'refs'` (自 26.11 起) 。                     |
| 远程签名、表注册、凭证刷新端点        |  ❌  |                                                                          |
| `rest` 目录类型的 AWS SigV4 |  ❌  | SigV4 用于 `s3tables` 目录类型。                                                |