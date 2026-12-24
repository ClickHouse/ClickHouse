---
slug: /use-cases/data-lake/unity-catalog
sidebarTitle: 'Unity Catalog'
title: 'Unity Catalog'
description: '本指南将逐步介绍如何使用 ClickHouse 和 Unity Catalog 查询存储在 S3 存储桶中的数据。'
keywords: ['Unity', '数据湖']
show_related_blogs: true
doc_type: 'guide'
---

ClickHouse 支持与多个目录 (如 Unity、Glue、Polaris 等) 集成。本指南将逐步说明如何使用 ClickHouse 和 [Unity Catalog](https://www.databricks.com/product/unity-catalog) 查询由 Databricks 管理的数据。

Databricks 的湖仓支持多种数据格式。借助 ClickHouse，您可以查询使用外部存储位置的 Unity Catalog Delta 和 Iceberg 表。

<Note>
  对于存储在 [Databricks 托管存储](https://docs.databricks.com/aws/en/data-governance/unity-catalog/managed-versus-external) 上的 Delta Lake 或 Iceberg 表，Unity Catalog 不提供 [credential vending](https://docs.databricks.com/aws/en/external-access/credential-vending)。ClickHouse 依赖 credential vending 从 Unity Catalog 读取表数据。
</Note>

<Note>
  从 26.12 版本起，Unity catalog 默认处于启用状态。在更早的版本中，或当 `compatibility` 设置指定的版本早于 26.12 时，请使用以下命令启用：
  `SET allow_database_unity_catalog = 1;`

  [读取 Iceberg](#read-iceberg) 示例使用的是 `catalog_type = 'rest'`，因此需要改用 `SET allow_database_iceberg = 1;`。

  在 25.8 之前的版本中，这些功能仍处于实验性阶段，对应的设置为 `allow_experimental_database_unity_catalog` 和 `allow_experimental_database_iceberg`。
</Note>

## 在 Databricks 中配置 Unity {#configuring-unity-in-databricks}

要让 ClickHouse 与 Unity Catalog 交互，您需要确保 Unity Catalog 已配置为允许外部读取方访问。为此，可按照[“启用对 Unity Catalog 的外部数据访问”](https://docs.databricks.com/aws/en/external-access/admin)指南进行配置。

完成目录 配置后，您必须为 ClickHouse 生成凭据。根据您与 Unity 的交互方式不同，可以使用以下两种方法：

* 对于 Iceberg 客户端，使用 [service principal](https://docs.databricks.com/aws/en/dev-tools/auth/oauth-m2m) 进行身份验证。

* 对于 Delta 客户端，使用个人访问令牌 ([PAT](https://docs.databricks.com/aws/en/dev-tools/auth/pat)) 。

### 所需的 PAT 令牌权限 {#required-pat-token-permissions}

使用 PAT 进行读访问时，该令牌必须具备允许 ClickHouse 列出并读取 Unity Catalog 元数据的权限。请确保该 PAT 至少具有 `EXTERNAL USE SCHEMA` [权限](https://docs.databricks.com/aws/en/external-access/admin#grant-a-principal-unity-catalog-privileges)，以及该表上的 `SELECT` 权限、其父 目录 上的 `USE CATALOG` 权限和其父 schema 上的 `USE SCHEMA` 权限。

## 创建 Unity Catalog 与 ClickHouse 之间的连接 {#creating-a-connection-between-unity-catalog-and-clickhouse}

在完成 Unity Catalog 配置并启用身份验证后，建立 ClickHouse 与 Unity Catalog 之间的连接。

### 读取 Delta {#read-delta}

```sql
CREATE DATABASE unity
ENGINE = DataLakeCatalog('https://<workspace-id>.cloud.databricks.com/api/2.1/unity-catalog')
SETTINGS warehouse = 'CATALOG_NAME', catalog_credential = '<PAT>', catalog_type = 'unity'
```

### 读取 Iceberg 表 {#read-iceberg}

要访问外部 Iceberg 表：

```sql
CREATE DATABASE unity
ENGINE = DataLakeCatalog('https://<workspace-id>.cloud.databricks.com/api/2.1/unity-catalog/iceberg-rest')
SETTINGS catalog_type = 'rest', catalog_credential = '<client-id>:<client-secret>', warehouse = 'workspace', 
oauth_server_uri = 'https://<workspace-id>.cloud.databricks.com/oidc/v1/token', auth_scope = 'all-apis,sql'
```

## 使用 ClickHouse 查询 Unity Catalog 中的表 {#querying-unity-catalog-tables-using-clickhouse}

完成连接配置后，你就可以开始通过 Unity Catalog 进行查询了。例如：

```sql
USE unity;

SHOW TABLES;
```

```response
┌─name───────────────────────────────────────────────┐
│ clickbench.delta_hits                              │
│ demo.fake_user                                     │
│ information_schema.catalog_privileges              │
│ information_schema.catalog_tags                    │
│ information_schema.catalogs                        │
│ information_schema.check_constraints               │
│ information_schema.column_masks                    │
│ information_schema.column_tags                     │
│ information_schema.columns                         │
│ information_schema.constraint_column_usage         │
│ information_schema.constraint_table_usage          │
│ information_schema.information_schema_catalog_name │
│ information_schema.key_column_usage                │
│ information_schema.parameters                      │
│ information_schema.referential_constraints         │
│ information_schema.routine_columns                 │
│ information_schema.routine_privileges              │
│ information_schema.routines                        │
│ information_schema.row_filters                     │
│ information_schema.schema_privileges               │
│ information_schema.schema_tags                     │
│ information_schema.schemata                        │
│ information_schema.table_constraints               │
│ information_schema.table_privileges                │
│ information_schema.table_tags                      │
│ information_schema.tables                          │
│ information_schema.views                           │
│ information_schema.volume_privileges               │
│ information_schema.volume_tags                     │
│ information_schema.volumes                         │
│ uniform.delta_hits                                 │
└────────────────────────────────────────────────────┘
```

```sql
SHOW TABLES
```

```response
┌─name───────────────┐
│ uniform.delta_hits │
└────────────────────┘
```

要查询某个表：

```sql
SELECT count(*) FROM `uniform.delta_hits`
```

<Info>
  **必须使用反引号**

  必须使用反引号，因为 ClickHouse 仅支持一个命名空间。
</Info>

要查看该表的 DDL：

```sql
SHOW CREATE TABLE `uniform.delta_hits`

CREATE TABLE unity_uniform.`uniform.delta_hits`
(
    `WatchID` Int64,
    `JavaEnable` Int32,
    `Title` String,
    `GoodEvent` Int32,
    `EventTime` DateTime64(6, 'UTC'),
    `EventDate` Date,
    `CounterID` Int32,
    `ClientIP` Int32,
    ...
    `FromTag` String,
    `HasGCLID` Int32,
    `RefererHash` Int64,
    `URLHash` Int64,
    `CLID` Int32
)
ENGINE = Iceberg('s3://<path>);

```

## 将数据从数据湖导入 ClickHouse {#loading-data-from-your-data-lake-into-clickhouse}

如果需要将 Databricks 中的数据导入 ClickHouse，请先创建一个本地 ClickHouse 表：

```sql
CREATE TABLE hits
(
    `WatchID` Int64,
    `JavaEnable` Int32,
    `Title` String,
    `GoodEvent` Int32,
    `EventTime` DateTime64(6, 'UTC'),
    `EventDate` Date,
    `CounterID` Int32,
    `ClientIP` Int32,
    ...
    `FromTag` String,
    `HasGCLID` Int32,
    `RefererHash` Int64,
    `URLHash` Int64,
    `CLID` Int32
)
PRIMARY KEY (CounterID, EventDate, UserID, EventTime, WatchID);
```

然后通过 `INSERT INTO SELECT` 从您的 Unity Catalog 表中加载数据：

```sql
INSERT INTO hits SELECT * FROM unity_uniform.`uniform.delta_hits`;
```