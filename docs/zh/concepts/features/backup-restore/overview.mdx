---
description: 'ClickHouse 备份与恢复概览'
sidebarTitle: '概览'
slug: /operations/backup/overview
title: 'ClickHouse 中的备份与恢复'
doc_type: 'reference'
---

import GenericSettings from '/snippets/zh/_generic_settings.mdx';
import Syntax from '/snippets/zh/_syntax.mdx';
import AzureSettings from '/snippets/zh/_azure_settings.mdx';
import S3Settings from '/snippets/zh/_s3_settings.mdx';

> 本节概述了 ClickHouse 中的备份与恢复。有关各种备份方法的更
> 详细说明，请参阅侧边栏中相应方法的
> 页面。

## 简介 {#introduction}

虽然[复制](/zh/reference/engines/table-engines/mergetree-family/replication)可以防范硬件故障，但它并不能
防止人为失误：误删数据、删除错误的
表，或在错误的集群上删除表，以及因软件缺陷导致的
数据处理错误或数据损坏。

很多情况下，这类失误会影响所有副本。ClickHouse 内置了
一些保护机制来防止某些类型的错误。例如，在[默认](/zh/reference/settings/session-settings/max#max_table_size_to_drop)情况下，
你不能直接删除使用 `MergeTree` 家族引擎且包含超过
50 GB 数据的表。不过，这些保护机制并不能覆盖所有可能的情况，
问题仍然可能发生。

为了有效降低人为失误可能带来的影响，你应当**提前**
认真制定数据备份与恢复的
策略。

每家公司可用的资源和业务需求各不相同，因此
不存在一种适用于所有场景的 ClickHouse 备份与恢复通用方案。
适用于 1 GB 数据的方法，很可能并不适用于数十
PB 的数据。可选的方法有很多，它们各有优缺点，
本文档的这一部分将对其进行介绍。比较好的做法是
组合使用多种方法，而不是只依赖一种，以弥补各自的
不足。

<Note>
  请记住，如果你完成了备份却从未尝试过恢复，
  那么当你真正需要恢复时，很可能无法正常工作 (或者至少
  恢复耗时会超出业务可接受的范围) 。因此，无论你选择哪种备份
  方案，都务必同时将恢复流程自动化，并定期在备用的
  ClickHouse 集群上进行演练。
</Note>

以下页面详细介绍了 ClickHouse 中可用的各种备份和
恢复方法：

| 页面                                                                                  | 描述                                |
| ----------------------------------------------------------------------------------- | --------------------------------- |
| [使用本地磁盘或 S3 磁盘进行备份/恢复](/zh/concepts/features/backup-restore/local-disk)                | 详细说明如何备份到本地磁盘或 S3 磁盘，以及如何从中恢复     |
| [使用 S3 端点进行备份/恢复](/zh/concepts/features/backup-restore/s3-endpoint)                    | 详细说明如何备份到 S3 端点，以及如何从中恢复          |
| [使用 AzureBlobStorage 进行备份/恢复](/zh/concepts/features/backup-restore/azure-blob-storage) | 详细说明如何备份到 Azure Blob 存储，以及如何从中恢复  |
| [替代方法](/zh/concepts/features/backup-restore/alternative-methods)                       | 介绍其他备份方法                          |
| [快照备份](/zh/concepts/features/backup-restore/snapshot)                                  | 使用云对象存储为 SharedMergeTree 表提供轻量级快照 |

备份可以：

* 是[全量备份或增量备份](#backup-types)
* 是[同步或异步](#synchronous-vs-asynchronous)
* 是[并发或非并发](#concurrent-vs-non-concurrent)
* 是[压缩或未压缩](#compressed-vs-uncompressed)
* 使用[命名集合](#using-named-collections)
* 受密码保护
* 对[系统表、日志表或访问管理表](#system-backups)进行备份

## 备份类型 {#backup-types}

备份可以分为全量备份和增量备份。全量备份是
数据的完整副本，而增量备份则只包含自上次全量备份以来发生变化的数据。

全量备份的优点在于恢复方式简单、独立 (不依赖其他备份)
且可靠。但它们可能需要较长时间才能完成，并且
会占用大量空间。相比之下，增量备份在时间和空间利用方面都更
高效，但恢复数据时需要所有相关
备份都可用。

根据你的需求，你可以考虑使用：

* **全量备份**，适用于较小的数据库或关键数据。
* **增量备份**，适用于较大的数据库，或需要频繁且经济高效地执行备份的场景。
* **两者结合**，例如每周执行一次全量备份，每天执行一次增量备份。

## 同步与异步备份 {#synchronous-vs-asynchronous}

`BACKUP` 和 `RESTORE` 命令也可以标记为 `ASYNC`。在这种情况下，
备份命令会立即返回，备份过程则在后台运行。
如果命令未标记为 `ASYNC`，备份过程则会同步执行，
命令会一直阻塞，直到备份完成。

## 并发与非并发备份 {#concurrent-vs-non-concurrent}

默认情况下，同一时间只能运行一个 `BACKUP` 和一个 `RESTORE`。

如果在已有 `BACKUP` 运行时再启动一个 `BACKUP`，该操作会失败并返回 `CONCURRENT_ACCESS_NOT_SUPPORTED`。
`RESTORE` 也是如此。

对于 `ON CLUSTER` 操作，该限制作用于使用相同 Keeper 路径 (`backups.zookeeper_path`，默认为 `/clickhouse/backups`) 的所有集群。

要允许并发备份和恢复，请将以下两个服务端设置均设为 `true`，然后重启服务端：

```xml
<clickhouse>
    <backups>
        <allow_concurrent_backups>true</allow_concurrent_backups>
        <allow_concurrent_restores>true</allow_concurrent_restores>
    </backups>
</clickhouse>
```

服务端只会读取这些设置一次，因此执行 `SYSTEM RELOAD CONFIG` 并不能使更改生效。

## 压缩与未压缩备份 {#compressed-vs-uncompressed}

ClickHouse 备份支持通过 `compression_method` 和 `compression_level` 设置启用压缩。

创建备份时，可指定：

```sql
BACKUP TABLE test.table
  TO Disk('backups', 'filename.zip')
  SETTINGS compression_method='lzma', compression_level=3
```

## 使用命名集合 {#using-named-collections}

命名集合允许您存储可在备份/恢复操作中重复使用的键值对 (如 S3 凭据、端点和设置) 。
它们有助于：

* 对没有管理员权限的用户隐藏凭据
* 通过集中存储复杂配置来简化命令
* 在各类操作中保持一致性
* 避免凭据暴露在查询日志中

更多详情请参见[&quot;命名集合&quot;](/zh/concepts/features/configuration/server-config/named-collections)。

通过 DDL 创建的命名集合本身也可以借助 `system.named_collections` 表导出到备份中，并从备份中恢复；详见
[&quot;备份和恢复命名集合&quot;](/zh/concepts/features/backup-restore/named-collections)。

## 备份系统表、日志表或访问管理表 {#system-backups}

系统表也可以纳入备份和恢复工作流中，但是否纳入取决于你的具体使用场景。

存储历史数据的系统表，例如带有 `_log` 后缀的表 (如
`query_log`、`part_log`) ，可以像其他任何表一样进行备份和恢复。
如果你的使用场景依赖于分析历史数据——例如，使用 `query_log`
跟踪查询性能或排查问题——建议将这些表纳入备份策略。不过，如果不需要这些表中的历史数据，
则可以将其排除，以节省备份存储空间。

与访问管理相关的系统表，例如 users、roles、row&#95;policies、
settings&#95;profiles 和 quotas，在备份和恢复操作期间会进行特殊处理。
当这些表被包含在备份中时，其内容会被导出到一个特殊的
`accessXX.txt` 文件中，该文件包含了用于创建
和配置这些访问实体的等效 SQL 语句。在恢复时，恢复过程
会解析这些文件，并重新执行 SQL 命令以重建用户、
角色及其他配置。此功能确保 ClickHouse 集群的访问控制
配置可以作为集群整体配置的一部分进行备份和恢复。

此功能仅适用于通过 SQL 命令管理的配置
(即[“SQL 驱动的访问控制与账户管理”](/zh/concepts/features/security/access-rights#enabling-access-control)) 。
在 ClickHouse server 配置文件 (如 `users.xml`)
中定义的访问配置不会包含在备份中，也无法通过此方法恢复。

<Note>
  在 26.10 之前的 ClickHouse 版本中，通过 `RESTORE` 恢复的行策略、设置 profile 和配额虽然会
  出现在 `system.row_policies`、`system.settings_profiles` 和 `system.quotas` 中，但不会立即对查询生效。
  请在恢复完成后运行 [`SYSTEM RELOAD USERS`](/zh/reference/statements/system#reload-users)
  使其生效。
</Note>

## 常规语法 {#syntax}

<Syntax />

### 命令概览 {#command-summary}

上述各命令的详细说明如下：

| **命令**                                                                 | **说明**                                                                                                                                |   |
| ---------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- | - |
| `BACKUP`                                                               | 为指定对象创建备份                                                                                                                             |   |
| `RESTORE`                                                              | 从备份中恢复对象                                                                                                                              |   |
| `TABLE [db.]table_name [AS [db.]table_name_in_backup]`                 | 备份/恢复指定表 (可重命名)                                                                                                                       |   |
| `[PARTITION[S] partition_expr [,...]]`                                 | 仅备份/恢复该表的指定分区                                                                                                                         |   |
| `DICTIONARY [db.]dictionary_name [AS [db.]name_in_backup]`             | 备份/恢复字典对象                                                                                                                             |   |
| `DATABASE database_name [AS database_name_in_backup]`                  | 备份/恢复整个数据库 (可重命名)                                                                                                                     |   |
| `TEMPORARY TABLE table_name [AS table_name_in_backup]`                 | 备份/恢复临时表 (可重命名)                                                                                                                       |   |
| `VIEW view_name [AS view_name_in_backup]`                              | 备份/恢复视图 (可重命名)                                                                                                                        |   |
| `[EXCEPT TABLES ...]`                                                  | 备份数据库时排除特定表                                                                                                                           |   |
| `[EXCEPT DATA FROM {TABLE\|TABLES} ...]`                               |&#x20;**&#x20;(仅适用于 BACKUP)&#x20;**&#x20;仅备份表定义，不备份表中的行。与会完全排除该表的 `EXCEPT TABLES` 不同。该选项仅对其所在的元素生效：请参阅[仅备份表结构，不备份数据](#backup-without-data)。 |   |
| `ALL`                                                                  | 备份/恢复所有内容 (所有数据库、表等) 。在 ClickHouse 23.4 之前的版本中，`ALL` 仅适用于 `RESTORE` 命令。                                                               |   |
| `[EXCEPT {TABLES\|DATABASES}...]`                                      | 使用 `ALL` 时排除特定表或数据库                                                                                                                   |   |
| `[ON CLUSTER 'cluster_name']`                                          | 在 ClickHouse 集群上执行备份/恢复                                                                                                               |   |
| `TO\|FROM`                                                             | 方向：`TO` 表示备份目标位置，`FROM` 表示恢复源                                                                                                         |   |
| `File('<path>/<filename>')`                                            | 存储到本地文件系统/从本地文件系统恢复                                                                                                                   |   |
| `Disk('<disk_name>', '<path>/')`                                       | 存储到已配置磁盘/从已配置磁盘恢复                                                                                                                     |   |
| `S3('<S3 endpoint>/<path>', '<Access key ID>', '<Secret access key>')` | 存储到 Amazon S3 或兼容 S3 的对象存储/从中恢复                                                                                                       |   |
| `[SETTINGS ...]`                                                       | 完整设置列表见下文                                                                                                                             |   |
| `[ASYNC]`                                                              | 使操作以异步方式运行 (立即返回一个可监控的 ID)                                                                                                            |   |

### 仅备份表结构，不备份数据 {#backup-without-data}

`EXCEPT DATA FROM {TABLE|TABLES}` 只将表定义写入备份，不备份表中的行。适用于
恢复后可以重新生成数据的表，例如物化视图的目标端表。

该子句决定 `BACKUP` 写入哪些内容，但不影响 `RESTORE` 能否从备份中恢复表。对于
`RESTORE` 能够重新创建的表，不含行的表定义会被恢复为空表。它不会让原本无法恢复的
表变得可以恢复——能否根据备份中的表定义重新创建表取决于引擎，有些引擎会直接拒绝。参见
[`RESTORE` 无法重建的引擎](#engines-restore-cannot-recreate)。

该子句仅对其所在的元素生效：

* 用于 `DATABASE` 或 `ALL` 元素时，可以指定该元素所备份的任意表：

```sql
BACKUP DATABASE mydb EXCEPT DATA FROM TABLES events, metrics TO Disk('backups', 'mydb/')
```

在此列表中，如果表或数据库的名称为 `table`、`dictionary`、`view`、`database` 或 `all`，请用反引号将其括起来：在逗号之后，未加引号的此类名称会被解析为下一个元素的开头。

* 对于单对象元素 (`TABLE`、`DICTIONARY`、`VIEW`、`TEMPORARY TABLE`) ，作用域内只有该元素自身的对象，
  因此该子句只能指定这一个对象，不能指定其他对象。请为每个表分别编写独立的元素和
  子句：

```sql
-- Backs up both tables, without the data of `t1`
BACKUP TABLE mydb.t1 EXCEPT DATA FROM TABLE mydb.t1, TABLE mydb.t2 TO Disk('backups', 'tables/')

-- Rejected: the clause of the `mydb.t2` element names a different table
BACKUP TABLE mydb.t1, TABLE mydb.t2 EXCEPT DATA FROM TABLE mydb.t1 TO Disk('backups', 'tables/')
```

如果某个表既由其自身的元素指定，又出现在某个范围更宽的元素的 `EXCEPT DATA FROM` 子句中，
则其数据**会**被备份：指定某个表的元素，也就意味着要备份该表的数据。这与 `EXCEPT TABLES` 的行为一致：
显式指定的表即使被范围更宽的元素排除，仍会被备份。

materialized view 的内部表 (或 `TimeSeries` 表的内部表) 的数据需通过外部对象的名称来排除；
该子句不接受内部表名。

`EXCEPT DATA FROM {TABLE|TABLES}` 仅适用于 `BACKUP`。`RESTORE` 会直接拒绝该子句，而不是将其视为空操作
予以接受。

#### `RESTORE` 无法重建的引擎 {#engines-restore-cannot-recreate}

有少数引擎完全无法通过 `RESTORE` 重建，无论是否使用 `EXCEPT DATA FROM {TABLE|TABLES}`。对于
这些表，该子句仍会影响备份的大小，但你并不会得到一个恢复后为空的表——原位置上什么都不会恢复，因为 `RESTORE` 会拒绝创建该表。

需要特别注意的是独立的 `MaterializedPostgreSQL` 表。该表一旦创建，就会立即开始从
正在运行的 PostgreSQL 源复制数据，导致备份快照与远程的当前状态混杂在一起。因此，
`RESTORE` 会在存储工厂中 (即在创建表之前) 以 `NOT_IMPLEMENTED` 错误拒绝该表。这是
该引擎本身的特性，对普通的全量备份同样适用。

受支持的做法是以不同的名称进行恢复，将其恢复到一个预先创建好的 `ReplacingMergeTree` 表中，该表需具有与嵌套表相同的结构 (包括 `_sign` 和 `_version` 列) ：

```sql
-- Back up the definition without the rows: they are replicated from PostgreSQL and can be replicated again
BACKUP DATABASE mydb EXCEPT DATA FROM TABLE mydb.pg_table TO Disk('backups', 'mydb/')

CREATE TABLE mydb.plain_target
(
    key Int32,
    value Int32,
    _sign Int8 MATERIALIZED 1,
    _version UInt64 MATERIALIZED 1
)
ENGINE = ReplacingMergeTree(_version) ORDER BY key

-- Succeeds, and leaves `mydb.plain_target` empty because the backup carries no rows for `mydb.pg_table`
RESTORE TABLE mydb.pg_table AS mydb.plain_target FROM Disk('backups', 'mydb/')
SETTINGS allow_different_table_def = 1
```

必须指定 `allow_different_table_def`，因为备份中的表定义使用的是
`MaterializedPostgreSQL` 引擎，而这里要将其恢复为普通的 `ReplacingMergeTree` 表。
如果不指定 `EXCEPT DATA FROM TABLE`，同一条 `RESTORE` 语句还会恢复表中的数据行。

### 设置 {#settings}

**通用备份/恢复设置**

<GenericSettings />

**S3 专用设置**

<S3Settings />

**Azure 专用设置**

<AzureSettings />

## 管理与故障排查 {#check-the-status-of-backups}

`backup` 命令会返回一个 `id` 和 `status`，并且可以使用该 `id`
查询备份状态。这对于检查长时间运行的 `ASYNC`
备份进度非常有用。下面的示例展示了尝试覆盖现有备份文件时
发生的失败：

```sql
BACKUP TABLE helloworld.my_first_table TO Disk('backups', '1.zip') ASYNC
```

```response
┌─id───────────────────────────────────┬─status──────────┐
│ 7678b0b3-f519-4e6e-811f-5a0781a4eb52 │ CREATING_BACKUP │
└──────────────────────────────────────┴─────────────────┘

1 row in set. Elapsed: 0.001 sec.
```

```sql
SELECT
*
FROM system.backups
WHERE id='7678b0b3-f519-4e6e-811f-5a0781a4eb52'
FORMAT Vertical
```

```response highlight={5,9}
Row 1:
──────
id:                7678b0b3-f519-4e6e-811f-5a0781a4eb52
name:              Disk('backups', '1.zip')
status:            BACKUP_FAILED
num_files:         0
uncompressed_size: 0
compressed_size:   0
error:             Code: 598. DB::Exception: Backup Disk('backups', '1.zip') already exists. (BACKUP_ALREADY_EXISTS) (version 22.8.2.11 (official build))
start_time:        2022-08-30 09:21:46
end_time:          2022-08-30 09:21:46

1 row in set. Elapsed: 0.002 sec.
```

除了 [`system.backups`](/zh/reference/system-tables/backups) 表外，所有备份和恢复操作也会记录在系统日志表
[`system.backup_log`](/zh/reference/system-tables/backup_log) 中：

```sql
SELECT *
FROM system.backup_log
WHERE id = '7678b0b3-f519-4e6e-811f-5a0781a4eb52'
ORDER BY event_time_microseconds ASC
FORMAT Vertical
```

```response highlight={26}
Row 1:
──────
event_date:              2023-08-18
event_time_microseconds: 2023-08-18 11:13:43.097414
id:                      7678b0b3-f519-4e6e-811f-5a0781a4eb52
name:                    Disk('backups', '1.zip')
status:                  CREATING_BACKUP
error:
start_time:              2023-08-18 11:13:43
end_time:                1970-01-01 03:00:00
num_files:               0
total_size:              0
num_entries:             0
uncompressed_size:       0
compressed_size:         0
files_read:              0
bytes_read:              0

Row 2:
──────
event_date:              2023-08-18
event_time_microseconds: 2023-08-18 11:13:43.174782
id:                      7678b0b3-f519-4e6e-811f-5a0781a4eb52
name:                    Disk('backups', '1.zip')
status:                  BACKUP_FAILED
error:                   Code: 598. DB::Exception: Backup Disk('backups', '1.zip') already exists. (BACKUP_ALREADY_EXISTS) (version 23.8.1.1)
start_time:              2023-08-18 11:13:43
end_time:                2023-08-18 11:13:43
num_files:               0
total_size:              0
num_entries:             0
uncompressed_size:       0
compressed_size:         0
files_read:              0
bytes_read:              0

2 rows in set. Elapsed: 0.075 sec.
```