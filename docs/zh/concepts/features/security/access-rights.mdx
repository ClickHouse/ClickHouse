---
slug: /operations/access-rights
sidebarTitle: '用户和角色'
title: '访问控制与账户管理'
keywords: ['ClickHouse Cloud', '访问控制', '用户管理', 'RBAC', '安全']
description: '介绍 ClickHouse Cloud 中的访问控制与账户管理'
doc_type: 'guide'
---

ClickHouse 支持基于 [RBAC](https://en.wikipedia.org/wiki/Role-based_access_control) 的访问控制管理。

ClickHouse 访问实体包括：

* [用户账户](#user-account-management)
* [角色](#role-management)
* [行策略](#row-policy-management)
* [设置 SETTINGS PROFILE](#settings-profiles-management)
* [配额](#quotas-management)

你可以通过以下方式配置访问实体：

* 基于 SQL 的工作流。

  你需要先[启用](#enabling-access-control)此功能。

* 服务器[配置文件](/zh/concepts/features/configuration/server-config/configuration-files) `users.xml` 和 `config.xml`。

我们建议使用基于 SQL 的工作流。两种配置方式可以同时生效，因此如果你当前使用服务器配置文件管理账户和访问权限，也可以平滑切换到基于 SQL 的工作流。

<Note>
  不能同时使用这两种配置方式管理同一个访问实体。
</Note>

<Note>
  如果你想管理 ClickHouse Cloud 控制台用户，请参阅此[页面](/zh/products/cloud/guides/security/cloud-access-management/manage-cloud-users)
</Note>

要查看所有用户、角色、profile 等及其所有授权，请使用 [`SHOW ACCESS`](/zh/reference/statements/show#show-access) 语句。

## 概述 {#access-control-usage}

默认情况下，ClickHouse server 提供 `default` 用户账户。该账户不能使用基于 SQL 的访问控制与账户管理，但拥有全部权利和权限。凡是未指定用户名的情况，都会使用 `default` 用户账户，例如从客户端登录时或在分布式查询中。如果 server 或 cluster 的配置中未指定 [user and password](/zh/reference/engines/table-engines/special/distributed) 属性，则在分布式查询处理过程中会使用默认用户账户。

如果你刚开始使用 ClickHouse，可以参考以下场景：

1. 为 `default` 用户[启用](#enabling-access-control)基于 SQL 的访问控制与账户管理。
2. 登录 `default` 用户账户并创建所有必需的用户。别忘了创建管理员账户 (`GRANT ALL ON *.* TO admin_user_account WITH GRANT OPTION`) 。
3. 为 `default` 用户[限制权限](/zh/concepts/features/configuration/settings/permissions-for-queries)，并为其禁用基于 SQL 的访问控制与账户管理。

### 当前解决方案的特性 {#access-control-properties}

* 即使数据库和表不存在，你也可以授予相应权限。
* 如果某个表被删除，与该表对应的所有特权都不会被撤销。这意味着，即使你之后又创建了一个同名的新表，这些特权仍然有效。要撤销与已删除表对应的特权，你需要执行例如 `REVOKE ALL PRIVILEGES ON db.table FROM ALL` 的查询。
* 特权没有有效期设置。
* 访问权限的变更 (例如已撤销的特权，以及新增或修改的行策略) 不会作用于已存储在[查询缓存](/zh/concepts/features/performance/caches/query-cache#changes-of-access-rights)中的查询结果。即使运行某个查询所需的特权已被撤销，在相应的缓存条目过期或被移除之前，用户仍可能获取该查询已缓存的结果。

### 用户账户 {#user-account-management}

用户账户是一种访问实体，用于在 ClickHouse 中识别并授权用户。用户账户包含：

* 身份信息。
* 定义用户可执行[查询](/zh/reference/statements/grant#privileges)范围的[特权](/zh/reference/statements/grant#privileges)。
* 允许连接到 ClickHouse server 的主机。
* 已分配的角色和默认角色。
* 用户登录时默认应用的设置及其约束。
* 已分配的 SETTINGS PROFILE。

可以通过 [GRANT](/zh/reference/statements/grant) 查询向用户账户授予特权，也可以通过分配[角色](#role-management)来授予特权。要撤销用户的特权，ClickHouse 提供了 [REVOKE](/zh/reference/statements/revoke) 查询。要列出用户的特权，请使用 [SHOW GRANTS](/zh/reference/statements/show#show-grants) 语句。

管理查询：

* [CREATE USER](/zh/reference/statements/create/user)
* [ALTER USER](/zh/reference/statements/alter/user)
* [DROP USER](/zh/reference/statements/drop)
* [SHOW CREATE USER](/zh/reference/statements/show#show-create-user)
* [SHOW USERS](/zh/reference/statements/show#show-users)

### 设置的应用方式 {#access-control-settings-applying}

设置可以在不同位置配置：用户账户、授予该用户的角色以及 SETTINGS PROFILE。用户登录时，如果某项设置在不同的访问控制实体中都有配置，则该设置的值和约束将按以下方式生效 (优先级从高到低) ：

1. 用户账户的设置。
2. 用户账户默认角色的设置。如果某项设置在多个角色中都进行了配置，则其生效顺序未定义。
3. 分配给用户或其默认角色的 SETTINGS PROFILE 中的设置。如果某项设置在多个 profile 中都进行了配置，则其生效顺序未定义。
4. 默认应用于整个服务器的设置，或来自[默认 profile](/zh/reference/settings/server-settings/settings/default#default_profile)的设置。

### 角色 {#role-management}

角色是访问实体的容器，可授予给用户账户。

角色包含：

* [特权](/zh/reference/statements/grant#privileges)
* 设置和约束
* 已分配的角色列表

管理语句：

* [CREATE ROLE](/zh/reference/statements/create/role)
* [ALTER ROLE](/zh/reference/statements/alter/role)
* [DROP ROLE](/zh/reference/statements/drop#drop-role)
* [SET ROLE](/zh/reference/statements/set-role)
* [SET DEFAULT ROLE](/zh/reference/statements/set-role)
* [SHOW CREATE ROLE](/zh/reference/statements/show#show-create-role)
* [SHOW ROLES](/zh/reference/statements/show#show-roles)

可通过 [GRANT](/zh/reference/statements/grant) 语句向角色授予特权。要从角色撤销特权，ClickHouse 提供了 [REVOKE](/zh/reference/statements/revoke) 语句。

#### 行策略 {#row-policy-management}

行策略是一种过滤器，用于定义用户或角色可以访问哪些行。行策略包含针对特定表的过滤条件，以及应应用此行策略的角色和/或用户列表。

行策略仅在本地读取表数据时生效。对于 [Distributed](/zh/reference/engines/table-engines/special/distributed) 表，或其他将读取操作委托给远程服务端的表，请在每台服务端的底层表上定义策略：无法将远程表本身的策略应用于发送过去的查询，因此会拒绝通过该表进行读取。当发起方发送已构建的读取计划时，此类底层表策略不会生效，因此，对于必须强制执行行策略的用户，请保持 [`serialize_query_plan = 0`](/zh/reference/settings/session-settings/serialize#serialize_query_plan) (请参阅 [issue #112891](https://github.com/ClickHouse/ClickHouse/issues/112891)) 。

行策略只过滤查询返回的行，并不会隐藏行数：表元数据 (例如 [`system.tables`](/zh/reference/system-tables/tables) 中的 `total_rows` 和 [`system.parts`](/zh/reference/system-tables/parts) 中的 `rows`) 以及查询统计信息 (例如 [`EXPLAIN ESTIMATE`](/zh/reference/statements/explain#explain-estimate)、查询进度中的 `read_rows` 以及 [`max_rows_to_read`](/zh/reference/settings/session-settings/max-rows#max_rows_to_read) 限制) 都可能将被该策略隐藏的行计算在内。

<Note>
  只有当用户在整个服务端范围内仅拥有只读访问权限时，才应依赖行策略。写入或 DDL 特权 (即使是针对其他表的特权) 都可能被用来绕过行策略。
</Note>

管理查询：

* [CREATE ROW POLICY](/zh/reference/statements/create/row-policy)
* [ALTER ROW POLICY](/zh/reference/statements/alter/row-policy)
* [DROP ROW POLICY](/zh/reference/statements/drop#drop-row-policy)
* [SHOW CREATE ROW POLICY](/zh/reference/statements/show#show-create-row-policy)
* [SHOW POLICIES](/zh/reference/statements/show#show-policies)

### SETTINGS PROFILE {#settings-profiles-management}

SETTINGS PROFILE 是由一组[设置](/zh/reference/settings/index)构成的。SETTINGS PROFILE 包含设置和约束，以及应用了此 profile 的角色和/或用户列表。

管理语句：

* [CREATE SETTINGS PROFILE](/zh/reference/statements/create/settings-profile)
* [ALTER SETTINGS PROFILE](/zh/reference/statements/alter/settings-profile)
* [DROP SETTINGS PROFILE](/zh/reference/statements/drop#drop-settings-profile)
* [SHOW CREATE SETTINGS PROFILE](/zh/reference/statements/show#show-create-settings-profile)
* [SHOW PROFILES](/zh/reference/statements/show#show-profiles)

### 配额 {#quotas-management}

配额用于限制资源使用。请参见 [配额](/zh/concepts/features/configuration/server-config/quotas)。

配额包含一组针对某些时间段的限制，以及应使用该配额的角色和/或用户列表。

管理语句：

* [CREATE QUOTA](/zh/reference/statements/create/quota)
* [ALTER QUOTA](/zh/reference/statements/alter/quota)
* [DROP QUOTA](/zh/reference/statements/drop#drop-quota)
* [SHOW CREATE QUOTA](/zh/reference/statements/show#show-create-quota)
* [SHOW QUOTA](/zh/reference/statements/show#show-quota)
* [SHOW QUOTAS](/zh/reference/statements/show#show-quotas)

### 启用 基于 SQL 的访问控制与账户管理 {#enabling-access-control}

* 设置用于存储配置的目录。

  ClickHouse 会将访问实体配置存储在服务器配置参数 [access&#95;control&#95;path](/zh/reference/settings/server-settings/settings/access-control#access_control_path) 指定的文件夹中。

* 为至少一个用户账户启用 基于 SQL 的访问控制与账户管理。

  ClickHouse 自带的 `users.xml` 配置文件通过将 [`access_management`](/zh/concepts/features/configuration/settings/settings-users#access_management-user-setting) 和 [`named_collection_control`](/zh/concepts/features/configuration/settings/settings-users#named_collection_control-user-setting) 设为 1，为 `default` 用户启用了 基于 SQL 的访问控制与账户管理。对于其他所有用户，这两项设置的默认值均为 0，因此你需要显式设置它们。

  即便是 `default` 用户，[`show_named_collections_secrets`](/zh/concepts/features/configuration/settings/settings-users#show_named_collections_secrets-user-setting) 的默认值也是 0，因为能够管理命名集合并不意味着能够读取其中已存储的凭据。用户只能授予自己拥有的特权，因此只要该设置为 0，该用户就不具备完整的特权集合，诸如 `GRANT ALL ON *.* TO clickhouse_admin WITH GRANT OPTION` 之类的查询会被拒绝：

  ```text
  Not enough privileges. To execute this query, it's necessary to have the grant ALL ON *.* WITH GRANT OPTION.
  (Missing permissions: SHOW NAMED COLLECTIONS SECRETS ON *)
  ```

  将这三项设置全部设为 1，即可让该用户成为完整的管理员。

## 定义 SQL 用户和角色 {#defining-sql-users-and-roles}

<Tip>
  如果你使用的是 ClickHouse Cloud，请参阅[云访问管理](/zh/products/cloud/reference/security/console-roles)。
</Tip>

本文介绍定义 SQL 用户和角色的基础知识，以及如何将相应的特权和权限应用到数据库、表、行和列。

### 启用 SQL 用户模式 {#enabling-sql-user-mode}

1. 在 `users.xml` 文件中，为 `<default>` 用户启用 SQL 用户模式：

   ```xml
   <access_management>1</access_management>
   <named_collection_control>1</named_collection_control>
   <!-- 使该用户成为完整的管理员所必需，
        否则下面的 `GRANT ALL ... WITH GRANT OPTION` 会被拒绝。 -->
   <show_named_collections_secrets>1</show_named_collections_secrets>
   ```

   在 ClickHouse 自带的 `users.xml` 文件中，前两项设置已为 `default` 用户启用；`show_named_collections_secrets` 在其中被注释掉了，需要取消注释。

<Note>
  `default` 用户是全新安装后唯一会创建的用户，默认情况下也作为节点间通信使用的账户。

  在生产环境中，建议在使用 SQL 管理员用户完成节点间通信配置，并通过 `<secret>`、集群凭据和/或节点间 HTTP 及传输协议凭据设置好节点间通信后，禁用该用户，因为 `default` 账户默认用于节点间通信。
</Note>

2. 重启各节点以应用更改。

3. 启动 ClickHouse 客户端：
   ```sql
   clickhouse-client --user default --password <password>
   ```

### 定义用户 {#defining-users}

1. 创建一个 SQL 管理员账户：
   ```sql
   CREATE USER clickhouse_admin IDENTIFIED BY 'password';
   ```
2. 为新用户授予完整的管理权限
   ```sql
   GRANT ALL ON *.* TO clickhouse_admin WITH GRANT OPTION;
   ```

## ALTER 权限 {#alter-permissions}

本文旨在帮助您更好地理解如何定义权限，以及高权限用户在使用 `ALTER` 语句时，这些权限如何生效。

`ALTER` 语句分为几个类别，其中一些具有层级关系，另一些则没有，因此必须显式定义。

**示例 DB、表和用户配置**

1. 使用管理员用户创建一个示例用户

```sql
CREATE USER my_user IDENTIFIED BY 'password';
```

2. 创建示例数据库

```sql
CREATE DATABASE my_db;
```

3. 创建样本表

```sql
CREATE TABLE my_db.my_table (id UInt64, column1 String) ENGINE = MergeTree() ORDER BY id;
```

4. 创建一个管理员示例用户，用于授予/撤销特权

```sql
CREATE USER my_alter_admin IDENTIFIED BY 'password';
```

<Note>
  要授予或撤销权限，管理员用户必须具有 `WITH GRANT OPTION` 权限。
  例如：

  ```sql
  GRANT ALTER ON my_db.* WITH GRANT OPTION
  ```

  要执行 `GRANT` 或 `REVOKE` 操作，用户必须先拥有相应的特权。
</Note>

**授予或撤销特权**

`ALTER` 层级结构：

```response
├── ALTER (仅适用于表和视图)/
│   ├── ALTER TABLE/
│   │   ├── ALTER UPDATE
│   │   ├── ALTER DELETE
│   │   ├── ALTER COLUMN/
│   │   │   ├── ALTER ADD COLUMN
│   │   │   ├── ALTER DROP COLUMN
│   │   │   ├── ALTER MODIFY COLUMN
│   │   │   ├── ALTER COMMENT COLUMN
│   │   │   ├── ALTER CLEAR COLUMN
│   │   │   └── ALTER RENAME COLUMN
│   │   ├── ALTER INDEX/
│   │   │   ├── ALTER ORDER BY
│   │   │   ├── ALTER SAMPLE BY
│   │   │   ├── ALTER ADD INDEX
│   │   │   ├── ALTER DROP INDEX
│   │   │   ├── ALTER MATERIALIZE INDEX
│   │   │   └── ALTER CLEAR INDEX
│   │   ├── ALTER CONSTRAINT/
│   │   │   ├── ALTER ADD CONSTRAINT
│   │   │   └── ALTER DROP CONSTRAINT
│   │   ├── ALTER TTL/
│   │   │   └── ALTER MATERIALIZE TTL
│   │   ├── ALTER SETTINGS
│   │   ├── ALTER MOVE PARTITION
│   │   ├── ALTER FETCH PARTITION
│   │   └── ALTER FREEZE PARTITION
│   └── ALTER LIVE VIEW/
│       ├── ALTER LIVE VIEW REFRESH
│       └── ALTER LIVE VIEW MODIFY QUERY
├── ALTER DATABASE
├── ALTER USER
├── ALTER ROLE
├── ALTER QUOTA
├── ALTER [ROW] POLICY
└── ALTER [SETTINGS] PROFILE
```

1. 向用户或角色授予 `ALTER` 特权

使用 `GRANT ALTER on *.* TO my_user` 仅会影响顶层的 `ALTER TABLE` 和 `ALTER VIEW`，其他 `ALTER` 语句必须分别授予或撤销。

例如，授予基本的 `ALTER` 特权：

```sql
GRANT ALTER ON my_db.my_table TO my_user;
```

最终得到的特权集：

```sql
SHOW GRANTS FOR  my_user;
```

```response
SHOW GRANTS FOR my_user

Query id: 706befbc-525e-4ec1-a1a2-ba2508cc09e3

┌─GRANTS FOR my_user───────────────────────────────────────────┐
│ GRANT ALTER TABLE, ALTER VIEW ON my_db.my_table TO my_user   │
└──────────────────────────────────────────────────────────────┘
```

这将授予上例中 `ALTER TABLE` 和 `ALTER VIEW` 下的所有特权，但不会授予某些其他 `ALTER` 特权，例如 `ALTER ROW POLICY` (回看权限层级即可发现，`ALTER ROW POLICY` 并不是 `ALTER TABLE` 或 `ALTER VIEW` 的子项) 。这些特权必须显式地授予或撤销。

如果只需要 `ALTER` 特权中的一部分，则可以分别授予每一项；如果某项特权下还有子特权，这些子特权也会自动一并授予。

例如：

```sql
GRANT ALTER COLUMN ON my_db.my_table TO my_user;
```

授权设置如下：

```sql
SHOW GRANTS FOR my_user;
```

```response
SHOW GRANTS FOR my_user

Query id: 47b3d03f-46ac-4385-91ec-41119010e4e2

┌─GRANTS FOR my_user────────────────────────────────┐
│ GRANT ALTER COLUMN ON default.my_table TO my_user │
└───────────────────────────────────────────────────┘

1 row in set. Elapsed: 0.004 sec.
```

这同时授予以下子权限：

```sql
ALTER ADD COLUMN
ALTER DROP COLUMN
ALTER MODIFY COLUMN
ALTER COMMENT COLUMN
ALTER CLEAR COLUMN
ALTER RENAME COLUMN
```

2. 撤销用户和角色的 `ALTER` 权限

`REVOKE` 语句的用法与 `GRANT` 语句类似。

如果某个用户/角色已被授予某项子权限，您既可以直接撤销该子权限，也可以撤销其所继承的上级权限。

例如，如果用户被授予了 `ALTER ADD COLUMN` 权限

```sql
GRANT ALTER ADD COLUMN ON my_db.my_table TO my_user;
```

```response
GRANT ALTER ADD COLUMN ON my_db.my_table TO my_user

Query id: 61fe0fdc-1442-4cd6-b2f3-e8f2a853c739

Ok.

0 rows in set. Elapsed: 0.002 sec.
```

```sql
SHOW GRANTS FOR my_user;
```

```response
SHOW GRANTS FOR my_user

Query id: 27791226-a18f-46c8-b2b4-a9e64baeb683

┌─GRANTS FOR my_user──────────────────────────────────┐
│ GRANT ALTER ADD COLUMN ON my_db.my_table TO my_user │
└─────────────────────────────────────────────────────┘
```

权限可以单独撤销：

```sql
REVOKE ALTER ADD COLUMN ON my_db.my_table FROM my_user;
```

或者可以从任意上级层级撤销 (撤销所有 COLUMN 子权限) ：

```response
REVOKE ALTER COLUMN ON my_db.my_table FROM my_user;
```

```response
REVOKE ALTER COLUMN ON my_db.my_table FROM my_user

Query id: b882ba1b-90fb-45b9-b10f-3cda251e2ccc

Ok.

0 rows in set. Elapsed: 0.002 sec.
```

```sql
SHOW GRANTS FOR my_user;
```

```response
SHOW GRANTS FOR my_user

Query id: e7d341de-de65-490b-852c-fa8bb8991174

Ok.

0 rows in set. Elapsed: 0.003 sec.
```

**附加**

这些权限必须由同时拥有 `WITH GRANT OPTION` 及相应权限本身的用户来授予。

1. 向管理员用户授予该权限，并允许其管理一组权限
   以下是示例：

```sql
GRANT SELECT, ALTER COLUMN ON my_db.my_table TO my_alter_admin WITH GRANT OPTION;
```

现在该用户可以授予或撤销 `ALTER COLUMN` 及其所有子权限。

**测试**

1. 授予 `SELECT` 权限

```sql
GRANT SELECT ON my_db.my_table TO my_user;
```

2. 为用户授予添加列权限

```sql
GRANT ADD COLUMN ON my_db.my_table TO my_user;
```

3. 以受限用户身份登录

```bash
clickhouse-client --user my_user --password password --port 9000 --host <your_clickhouse_host>
```

4. 测试添加列

```sql
ALTER TABLE my_db.my_table ADD COLUMN column2 String;
```

```response
ALTER TABLE my_db.my_table
    ADD COLUMN `column2` String

Query id: d5d6bfa1-b80c-4d9f-8dcd-d13e7bd401a5

Ok.

0 rows in set. Elapsed: 0.010 sec.
```

```sql
DESCRIBE my_db.my_table;
```

```response
DESCRIBE TABLE my_db.my_table

Query id: ab9cb2d0-5b1a-42e1-bc9c-c7ff351cb272

┌─name────┬─type───┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ id      │ UInt64 │              │                    │         │                  │                │
│ column1 │ String │              │                    │         │                  │                │
│ column2 │ String │              │                    │         │                  │                │
└─────────┴────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

4. 测试删除列

```sql
ALTER TABLE my_db.my_table DROP COLUMN column2;
```

```response
ALTER TABLE my_db.my_table
    DROP COLUMN column2

Query id: 50ad5f6b-f64b-4c96-8f5f-ace87cea6c47

0 rows in set. Elapsed: 0.004 sec.

Received exception from server (version 22.5.1):
Code: 497. DB::Exception: Received from chnode1.marsnet.local:9440. DB::Exception: my_user: Not enough privileges. To execute this query it's necessary to have grant ALTER DROP COLUMN(column2) ON my_db.my_table. (ACCESS_DENIED)
```

5. 通过授予该权限来测试 ALTER ADMIN

```sql
GRANT SELECT, ALTER COLUMN ON my_db.my_table TO my_alter_admin WITH GRANT OPTION;
```

6. 以 alter admin 用户身份登录

```bash
clickhouse-client --user my_alter_admin --password password --port 9000 --host <my_clickhouse_host>
```

7. 授予子权限

```sql
GRANT ALTER ADD COLUMN ON my_db.my_table TO my_user;
```

```response
GRANT ALTER ADD COLUMN ON my_db.my_table TO my_user

Query id: 1c7622fa-9df1-4c54-9fc3-f984c716aeba

Ok.
```

8. 测试授予一项 alter admin 用户不具备，且不属于 admin 用户已获授权子权限的权限。

```sql
GRANT ALTER UPDATE ON my_db.my_table TO my_user;
```

```response
GRANT ALTER UPDATE ON my_db.my_table TO my_user

Query id: 191690dc-55a6-4625-8fee-abc3d14a5545

0 rows in set. Elapsed: 0.004 sec.

Received exception from server (version 22.5.1):
Code: 497. DB::Exception: Received from chnode1.marsnet.local:9440. DB::Exception: my_alter_admin: Not enough privileges. To execute this query it's necessary to have grant ALTER UPDATE ON my_db.my_table WITH GRANT OPTION. (ACCESS_DENIED)
```

**摘要**
对于表和视图的 `ALTER`，`ALTER` 权限是分层的；但对于其他 `ALTER` 语句则不是。权限既可以按细粒度设置，也可以按权限组进行设置，撤销时也是如此。执行授予或撤销操作的用户必须具有 `WITH GRANT OPTION`，才能为用户 (包括其自身) 设置权限，并且还必须已经拥有相应的权限。如果当前操作用户本身没有授予选项权限，就不能撤销自己的权限。