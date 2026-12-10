---
description: '命名集合相关文档'
sidebarTitle: '命名集合'
slug: /operations/named-collections
title: '命名集合'
doc_type: 'reference'
---

命名集合提供了一种存储键值对集合的方式，
可用于配置与外部源的集成。您可以将命名集合用于
字典、表、表函数和对象存储。

<Note>
  通过 DDL 创建的命名集合目前在 ClickHouse Cloud 中处于私有预览阶段。请联系 Support 为您的服务启用该功能。由于用户无法修改 ClickHouse Cloud 中的服务器配置文件，因此无法使用在配置文件中定义的命名集合。

  ClickHouse Cloud 备份目前尚不支持命名集合，因此恢复使用了命名集合的表或字典会失败。如需恢复备份，请参阅 [Cloud 兼容性](/zh/products/cloud/guides/cloud-compatibility#named-collections) 了解处理方法。
</Note>

命名集合可以通过 DDL 或在配置文件中进行配置，并在
ClickHouse 启动时生效。它们可以简化对象的创建，并向
没有管理权限的用户隐藏凭证。

命名集合中的键必须与相应
函数、表引擎、数据库等的参数名称匹配。下面的示例中，
每种类型都链接到了对应的参数列表。

要覆盖配置命名集合中存储的参数，必须对该集合拥有 `SHOW NAMED COLLECTIONS SECRETS` 特权，即使该参数已标记为 `OVERRIDABLE` 也不例外。在 SQL 中标记为 `NOT OVERRIDABLE` 或在 XML 中标记为 `overridable="false"` 的键无法被覆盖。添加集合中未存储的参数则无需此额外特权。使用别名 (例如 `host` 的别名 `addresses_expr`) 同样视为覆盖配置已存储的参数。

```sql
GRANT SHOW NAMED COLLECTIONS SECRETS ON my_collection TO my_user;
```

此检查仅要求具备该特权，与控制机密信息显示的设置无关。`allow_named_collection_override_by_default` 设置已废弃，不再起任何作用。

字典源遵循同样的规则：在创建、附加或恢复字典时会检查该特权；而在加载字典时，仅对标记为 `NOT OVERRIDABLE` 的键强制执行限制。

## 将命名集合存储在 system 数据库中 {#storing-named-collections-in-the-system-database}

### DDL 示例 {#ddl-example}

```sql
CREATE NAMED COLLECTION name AS
key_1 = 'value' OVERRIDABLE,
key_2 = 'value2' NOT OVERRIDABLE,
url = 'https://connection.url/'
```

在上述示例中：

* 对该集合拥有 `SHOW NAMED COLLECTIONS SECRETS` 权限的用户可以覆盖 `key_1`。
* `key_2` 永远不能被覆盖。
* 对该集合拥有 `SHOW NAMED COLLECTIONS SECRETS` 权限的用户可以覆盖 `url`。

### 使用 DDL 创建 命名集合 的权限要求 {#permissions-to-create-named-collections-with-ddl}

要通过 DDL 管理 命名集合，用户必须具有 `named_collection_control` 特权。可通过在 `/etc/clickhouse-server/users.d/` 中添加文件来授予该权限。以下示例为用户 `default` 同时授予 `access_management` 和 `named_collection_control` 特权：

```xml title='/etc/clickhouse-server/users.d/user_default.xml' highlight={6}
<clickhouse>
  <users>
    <default>
      <password_sha256_hex>65e84be33532fb784c48129675f9eff3a682b27168c0ea744b2cf58ee02337c5</password_sha256_hex replace=true>
      <access_management>1</access_management>
      <named_collection_control>1</named_collection_control>
      <!-- Uncomment to also let this user see the values stored in named collections. -->
      <!-- <show_named_collections_secrets>1</show_named_collections_secrets> -->
    </default>
  </users>
</clickhouse>
```

<Tip>
  在上述示例中，`password_sha256_hex` 的值是密码的 SHA256 哈希的十六进制表示。用户 `default` 的这项配置带有 `replace=true` 属性，因为默认配置中已经设置了明文 `password`，而同一用户不能同时设置明文密码和 sha256 十六进制密码。
</Tip>

`named_collection_control` 允许用户创建、修改和删除 命名集合，但不允许读取其中已存储的值。读取值属于另一项独立特权 `SHOW NAMED COLLECTIONS SECRETS`，由 [`show_named_collections_secrets`](/zh/concepts/features/configuration/settings/settings-users#show_named_collections_secrets-user-setting) 设置启用。用户只能授予自身已拥有的特权，因此在 `show_named_collections_secrets` 处于禁用状态时，该用户并不具备完整的特权集合，执行 `GRANT ALL ON *.* TO another_user WITH GRANT OPTION` 会被拒绝，并提示 `(Missing permissions: SHOW NAMED COLLECTIONS SECRETS ON *)`。

### 命名集合的存储 {#storage-for-named-collections}

命名集合既可以存储在本地 disk 上，也可以存储在 ZooKeeper/Keeper 中。默认使用本地存储。
它们也可以采用加密存储，并使用与[磁盘加密](/zh/concepts/features/configuration/server-config/storing-data#encrypted-virtual-file-system)相同的算法，
其中默认使用 `aes_128_ctr`。

要配置命名集合存储，需要指定一个 `type`。它可以是 `local` 或 `keeper`/`zookeeper`。对于加密存储，
可以使用 `local_encrypted` 或 `keeper_encrypted`/`zookeeper_encrypted`。

要使用 ZooKeeper/Keeper，还需要在配置文件的 `named_collections_storage` 部分中设置一个 `path` (即 ZooKeeper/Keeper 中存储命名集合的路径) 。
下面的示例使用了加密和 ZooKeeper/Keeper：

```xml
<clickhouse>
  <named_collections_storage>
    <type>zookeeper_encrypted</type>
    <key_hex>bebec0cabebec0cabebec0cabebec0ca</key_hex>
    <algorithm>aes_128_ctr</algorithm>
    <path>/named_collections_path/</path>
    <update_timeout_ms>1000</update_timeout_ms>
  </named_collections_storage>
</clickhouse>
```

可选配置参数 `update_timeout_ms` 的默认值为 `5000`。

#### 密钥轮换 {#named-collections-key-rotation}

可以配置多个密钥，每个密钥都有一个 `id` 属性。`current_key_id` 用于选择
加密新条目的密钥 (`current_key_hex` 则根据密钥值选择) 。所有已配置的密钥都会
用于解密。运行中的服务器不会应用密钥变更，即使执行
`SYSTEM RELOAD CONFIG` 也不会生效，必须重启服务器。现有命名集合仍可使用
旧密钥读取，并在下次通过以下操作写入时，使用当前密钥重新加密：
`ALTER NAMED COLLECTION`、`CREATE OR REPLACE NAMED COLLECTION` 或从备份中恢复。如果服务器
缺少某个命名集合的加密密钥，就会报告错误，指出该密钥的指纹，
并在加载时跳过该命名集合。为服务器配置该密钥并重启后，
或者由持有该密钥的服务器重写该命名集合后，该命名集合便会重新加载。只有在使用旧密钥加密的
所有命名集合都已重写后，才能从配置中移除该旧密钥。

```xml
<clickhouse>
  <named_collections_storage>
    <type>local_encrypted</type>
    <key_hex id="0">bebec0cabebec0cabebec0cabebec0ca</key_hex>
    <key_hex id="1">00112233445566778899aabbccddeeff</key_hex>
    <current_key_id>1</current_key_id>
  </named_collections_storage>
</clickhouse>
```

要轮换 `local_encrypted` 存储的密钥，请添加新密钥，按照上面的示例将其设为当前密钥，
然后重启服务器。对于共享 `keeper_encrypted` 或
`zookeeper_encrypted` 存储的服务器，在任何一台使用新密钥写入之前，必须确保所有服务器都已配置该密钥：
如果某台服务器以新密钥作为当前密钥重启，它写入的条目将无法被尚未重启的服务器解密。
请分两个阶段轮换密钥：首先添加新密钥，保留旧密钥作为当前密钥，并重启
所有服务器；然后将新密钥设为当前密钥，再次重启所有服务器。

可以通过 `system.server_settings` 和 `getServerSetting` 查看当前使用的存储类型：

```sql
SELECT value, getServerSetting('named_collections_storage_type')
FROM system.server_settings
WHERE name = 'named_collections_storage.type';
```

更改存储类型需要重启服务器；`SYSTEM RELOAD CONFIG` 不会切换当前使用的后端。

## 在配置文件中存储命名集合 {#storing-named-collections-in-configuration-files}

### XML 示例 {#xml-example}

```xml title='/etc/clickhouse-server/config.d/named_collections.xml'
<clickhouse>
     <named_collections>
        <name>
            <key_1 overridable="true">value</key_1>
            <key_2 overridable="false">value_2</key_2>
            <url>https://connection.url/</url>
        </name>
     </named_collections>
</clickhouse>
```

在上述示例中：

* 对该集合拥有 `SHOW NAMED COLLECTIONS SECRETS` 权限的用户可以覆盖 `key_1`。
* `key_2` 绝不会被覆盖。
* 对该集合拥有 `SHOW NAMED COLLECTIONS SECRETS` 权限的用户可以覆盖 `url`。

## 修改命名集合 {#modifying-named-collections}

通过 DDL 查询创建的命名集合，可以使用 DDL 进行修改或删除。通过 XML 文件创建的命名集合，则可以通过编辑或删除相应的 XML 文件来管理。

### 修改 DDL 命名集合 {#alter-a-ddl-named-collection}

修改或添加集合 `collection2` 中的键 `key1` 和 `key3`
(这不会更改这些键的 `overridable` 标志值) ：

```sql
ALTER NAMED COLLECTION collection2 SET key1=4, key3='value3'
```

更改或添加键 `key1`，并允许始终覆盖它：

```sql
ALTER NAMED COLLECTION collection2 SET key1=4 OVERRIDABLE
```

从 `collection2` 中删除键 `key2`：

```sql
ALTER NAMED COLLECTION collection2 DELETE key2
```

修改或新增集合 `collection2` 的键 `key1`，并删除键 `key3`：

```sql
ALTER NAMED COLLECTION collection2 SET key1=4, DELETE key3
```

要强制某个键在 `overridable` 标志上使用默认设置，你必须
先删除该键，然后重新添加。

```sql
ALTER NAMED COLLECTION collection2 DELETE key1;
ALTER NAMED COLLECTION collection2 SET key1=4;
```

### 删除名为 `collection2` 的 DDL 命名集合： {#drop-the-ddl-named-collection-collection2}

```sql
DROP NAMED COLLECTION collection2
```

## 用于访问 S3 的命名集合 {#named-collections-for-accessing-s3}

参数说明请参见 [S3 表函数](/zh/reference/functions/table-functions/s3)。

### DDL 示例 {#ddl-example-1}

```sql
CREATE NAMED COLLECTION s3_mydata AS
access_key_id = 'AKIAIOSFODNN7EXAMPLE',
secret_access_key = 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY',
format = 'CSV',
url = 'https://s3.us-east-1.amazonaws.com/yourbucket/mydata/'
```

### XML 示例 {#xml-example-1}

```xml
<clickhouse>
    <named_collections>
        <s3_mydata>
            <access_key_id>AKIAIOSFODNN7EXAMPLE</access_key_id>
            <secret_access_key>wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY</secret_access_key>
            <format>CSV</format>
            <url>https://s3.us-east-1.amazonaws.com/yourbucket/mydata/</url>
        </s3_mydata>
    </named_collections>
</clickhouse>
```

### s3() 函数和 S3 表的命名集合示例 {#s3-function-and-s3-table-named-collection-examples}

以下两个示例都使用相同的命名集合 `s3_mydata`：

#### s3() 函数 {#s3-function}

```sql
INSERT INTO FUNCTION s3(s3_mydata, filename = 'test_file.tsv.gz',
   format = 'TSV', structure = 'number UInt64', compression_method = 'gzip')
SELECT * FROM numbers(10000);
```

<Tip>
  上述 `s3()` 函数的第一个参数是集合名称，即 `s3_mydata`。如果不使用命名集合，那么每次调用 `s3()` 函数时，都需要传入访问密钥 ID、密钥、格式和 URL。
</Tip>

#### S3 表 {#s3-table}

```sql
CREATE TABLE s3_engine_table (number Int64)
ENGINE=S3(s3_mydata, url='https://s3.us-east-1.amazonaws.com/yourbucket/mydata/test_file.tsv.gz', format = 'TSV')
SETTINGS input_format_with_names_use_header = 0;

SELECT * FROM s3_engine_table LIMIT 3;
┌─number─┐
│      0 │
│      1 │
│      2 │
└────────┘
```

## 用于访问 MySQL 数据库的命名集合 {#named-collections-for-accessing-mysql-database}

参数说明请参见 [mysql](/zh/reference/functions/table-functions/mysql)。

### DDL 示例 {#ddl-example-2}

```sql
CREATE NAMED COLLECTION mymysql AS
user = 'myuser',
password = 'mypass',
host = '127.0.0.1',
port = 3306,
database = 'test',
connection_pool_size = 8,
replace_query = 1
```

### XML 示例 {#xml-example-2}

```xml
<clickhouse>
    <named_collections>
        <mymysql>
            <user>myuser</user>
            <password>mypass</password>
            <host>127.0.0.1</host>
            <port>3306</port>
            <database>test</database>
            <connection_pool_size>8</connection_pool_size>
            <replace_query>1</replace_query>
        </mymysql>
    </named_collections>
</clickhouse>
```

### `mysql()` 函数、MySQL 表、MySQL 数据库和字典的命名集合示例 {#mysql-function-mysql-table-mysql-database-and-dictionary-named-collection-examples}

以下四个示例使用的是同一个命名集合 `mymysql`：

#### mysql() 函数 {#mysql-function}

```sql
SELECT count() FROM mysql(mymysql, table = 'test');

┌─count()─┐
│       3 │
└─────────┘
```

<Note>
  该 命名集合 未指定 `table` 参数，因此需在函数调用中指定 `table = 'test'`。
</Note>

#### MySQL 表 {#mysql-table}

```sql
CREATE TABLE mytable(A Int64) ENGINE = MySQL(mymysql, table = 'test', connection_pool_size=3, replace_query=0);
SELECT count() FROM mytable;

┌─count()─┐
│       3 │
└─────────┘
```

<Note>
  DDL 会覆盖命名集合中的 connection&#95;pool&#95;size 设置。
</Note>

#### MySQL 数据库 {#mysql-database}

```sql
CREATE DATABASE mydatabase ENGINE = MySQL(mymysql);

SHOW TABLES FROM mydatabase;

┌─name───┐
│ source │
│ test   │
└────────┘
```

#### MySQL 字典 {#mysql-dictionary}

```sql
CREATE DICTIONARY dict (A Int64, B String)
PRIMARY KEY A
SOURCE(MYSQL(NAME mymysql TABLE 'source'))
LIFETIME(MIN 1 MAX 2)
LAYOUT(HASHED());

SELECT dictGet('dict', 'B', 2);

┌─dictGet('dict', 'B', 2)─┐
│ two                     │
└─────────────────────────┘
```

## 用于访问 PostgreSQL 数据库的命名集合 {#named-collections-for-accessing-postgresql-database}

参数说明请参见 [postgresql](/zh/reference/functions/table-functions/postgresql)。此外，还有以下别名：

* `username` 是 `user` 的别名
* `db` 是 `database` 的别名。

[PostgreSQL table engine](/zh/reference/engines/table-engines/integrations/postgresql) 的连接池设置 (`postgresql_connection_pool_size` 以及其他 `postgresql_*` 设置) 也可以存储在集合中，或以 `key = value` overrides 的形式传递。它们适用于 `PostgreSQL` 表引擎、`postgresql` 表函数以及 `PostgreSQL` 数据库引擎；表上的显式 `SETTINGS` clause 的优先次序高于集合中的配置值。

在集合中，参数 `addresses_expr` 用于替代 `host:port`。该参数是可选的，因为还可以使用其他可选参数：`host`、`hostname`、`port`。以下伪代码说明了优先级：

```sql
CASE
    WHEN collection['addresses_expr'] != '' THEN collection['addresses_expr']
    WHEN collection['host'] != ''           THEN collection['host'] || ':' || if(collection['port'] != '', collection['port'], '5432')
    WHEN collection['hostname'] != ''       THEN collection['hostname'] || ':' || if(collection['port'] != '', collection['port'], '5432')
END
```

创建示例：

```sql
CREATE NAMED COLLECTION mypg AS
user = 'pguser',
password = 'jw8s0F4',
host = '127.0.0.1',
port = 5432,
database = 'test',
schema = 'test_schema'
```

配置示例：

```xml
<clickhouse>
    <named_collections>
        <mypg>
            <user>pguser</user>
            <password>jw8s0F4</password>
            <host>127.0.0.1</host>
            <port>5432</port>
            <database>test</database>
            <schema>test_schema</schema>
        </mypg>
    </named_collections>
</clickhouse>
```

### 使用命名集合的 postgresql 函数示例 {#example-of-using-named-collections-with-the-postgresql-function}

```sql
SELECT * FROM postgresql(mypg, table = 'test');

┌─a─┬─b───┐
│ 2 │ two │
│ 1 │ one │
└───┴─────┘
SELECT * FROM postgresql(mypg, table = 'test', schema = 'public');

┌─a─┐
│ 1 │
│ 2 │
│ 3 │
└───┘
```

### 在 PostgreSQL 引擎数据库中使用命名集合的示例 {#example-of-using-named-collections-with-database-with-engine-postgresql}

```sql
CREATE TABLE mypgtable (a Int64) ENGINE = PostgreSQL(mypg, table = 'test', schema = 'public');

SELECT * FROM mypgtable;

┌─a─┐
│ 1 │
│ 2 │
│ 3 │
└───┘
```

<Note>
  PostgreSQL 会在创建表时从命名集合中复制数据。此后，即使命名集合发生变化，也不会影响现有表。
</Note>

### 将命名集合用于 PostgreSQL 引擎数据库的示例 {#example-of-using-named-collections-with-database-with-engine-postgresql-1}

```sql
CREATE DATABASE mydatabase ENGINE = PostgreSQL(mypg);

SHOW TABLES FROM mydatabase

┌─name─┐
│ test │
└──────┘
```

### 在源为 POSTGRESQL 的字典中使用命名集合的示例 {#example-of-using-named-collections-with-a-dictionary-with-source-postgresql}

```sql
CREATE DICTIONARY dict (a Int64, b String)
PRIMARY KEY a
SOURCE(POSTGRESQL(NAME mypg TABLE test))
LIFETIME(MIN 1 MAX 2)
LAYOUT(HASHED());

SELECT dictGet('dict', 'b', 2);

┌─dictGet('dict', 'b', 2)─┐
│ two                     │
└─────────────────────────┘
```

## 用于访问远程 ClickHouse 数据库的命名集合 {#named-collections-for-accessing-a-remote-clickhouse-database}

参数说明见 [remote](/zh/reference/functions/table-functions/remote#parameters)。

配置示例：

```sql
CREATE NAMED COLLECTION remote1 AS
host = 'remote_host',
port = 9000,
database = 'system',
user = 'foo',
password = 'secret',
secure = 1
```

```xml
<clickhouse>
    <named_collections>
        <remote1>
            <host>remote_host</host>
            <port>9000</port>
            <database>system</database>
            <user>foo</user>
            <password>secret</password>
            <secure>1</secure>
        </remote1>
    </named_collections>
</clickhouse>
```

由于使用的是 `remoteSecure`，因此连接无需 `secure`，但它可用于字典。

### 结合命名集合使用 `remote`/`remoteSecure` 函数的示例 {#example-of-using-named-collections-with-the-remoteremotesecure-functions}

```sql
SELECT * FROM remote(remote1, table = one);
┌─dummy─┐
│     0 │
└───────┘

SELECT * FROM remote(remote1, database = merge(system, '^one'));
┌─dummy─┐
│     0 │
└───────┘

INSERT INTO FUNCTION remote(remote1, database = default, table = test) VALUES (1,'a');

SELECT * FROM remote(remote1, database = default, table = test);
┌─a─┬─b─┐
│ 1 │ a │
└───┴───┘
```

### 使用源为 ClickHouse 的字典和命名集合的示例 {#example-of-using-named-collections-with-a-dictionary-with-source-clickhouse}

<Note title="ClickHouse Cloud">
  在创建从 ClickHouse 表读取数据的字典时，请在 `SOURCE` 子句中填写专用用户的用户名和密码。该用户需要拥有源表的 `SELECT` 权限。请参阅 [ClickHouse 字典源示例](/zh/reference/statements/create/dictionary/sources/clickhouse)。
</Note>

```sql
CREATE NAMED COLLECTION remote_dict AS
host = 'localhost',
port = 9000,
database = 'default',
user = 'dict_reader',
password = 'dict_reader_password';

CREATE DICTIONARY dict(a Int64, b String)
PRIMARY KEY a
SOURCE(CLICKHOUSE(NAME remote_dict TABLE test))
LIFETIME(MIN 1 MAX 2)
LAYOUT(HASHED());

SELECT dictGet('dict', 'b', 1);
┌─dictGet('dict', 'b', 1)─┐
│ a                       │
└─────────────────────────┘
```

## 用于访问 Kafka 的命名集合 {#named-collections-for-accessing-kafka}

有关参数的说明，请参见 [Kafka](/zh/reference/engines/table-engines/integrations/kafka)。

### DDL 示例 {#ddl-example-3}

```sql
CREATE NAMED COLLECTION my_kafka_cluster AS
kafka_broker_list = 'localhost:9092',
kafka_topic_list = 'kafka_topic',
kafka_group_name = 'consumer_group',
kafka_format = 'JSONEachRow',
kafka_max_block_size = '1048576';

```

### XML 示例 {#xml-example-3}

```xml
<clickhouse>
    <named_collections>
        <my_kafka_cluster>
            <kafka_broker_list>localhost:9092</kafka_broker_list>
            <kafka_topic_list>kafka_topic</kafka_topic_list>
            <kafka_group_name>consumer_group</kafka_group_name>
            <kafka_format>JSONEachRow</kafka_format>
            <kafka_max_block_size>1048576</kafka_max_block_size>
        </my_kafka_cluster>
    </named_collections>
</clickhouse>
```

### TLS 与客户端证书 {#kafka-mtls-named-collection}

TLS 证书、私钥以及 `ssl.key.password` 属于 [Kafka 客户端的属性](/zh/reference/engines/table-engines/integrations/kafka#kafka-tls-sasl-named-collections)，而非 Kafka 表引擎的 `kafka_*` 设置。在命名集合中，可在 DDL 中通过 `kafka.` 前缀进行设置 (例如 `kafka.ssl_ca_pem`) ，或在 XML 的 `<kafka>` 节点下进行设置 (例如 `<ssl_ca_location>`) 。当 `ENGINE = Kafka(collection)` 使用该集合时，不会合并全局服务器 `<kafka>` 配置。

通过 SQL 创建的命名集合接受 Kafka 客户端的所有属性，但会占用 ClickHouse 服务器资源的属性 (例如文件路径) 除外。对于 TLS，请通过 `ssl.ca.pem`、`ssl.certificate.pem` 或 `ssl.key.pem` 传入证书或私钥的内容。如需使用文件路径或允许列表之外的其他属性，请在服务器配置文件中定义该集合。参见[在命名集合中使用 TLS 和 SASL](/zh/reference/engines/table-engines/integrations/kafka#kafka-tls-sasl-named-collections)。

DDL 示例：

```sql
CREATE NAMED COLLECTION kafka_mtls AS
    kafka.security_protocol = 'SASL_SSL',
    kafka.sasl_mechanism = 'PLAIN',
    kafka.ssl_ca_pem = '-----BEGIN CERTIFICATE-----
...
-----END CERTIFICATE-----',
    kafka.ssl_certificate_pem = '-----BEGIN CERTIFICATE-----
...
-----END CERTIFICATE-----',
    kafka.ssl_key_pem = '-----BEGIN ENCRYPTED PRIVATE KEY-----
...
-----END ENCRYPTED PRIVATE KEY-----',
    kafka.ssl_key_password = 'secret';
```

使用 XML 的示例 (可引用服务器上的文件) ：

```xml
<clickhouse>
    <named_collections>
        <kafka_mtls>
            <kafka>
                <security_protocol>SASL_SSL</security_protocol>
                <sasl_mechanism>PLAIN</sasl_mechanism>
                <ssl_ca_location>/etc/clickhouse/certs/ca.pem</ssl_ca_location>
                <ssl_certificate_location>/etc/clickhouse/certs/client.pem</ssl_certificate_location>
                <ssl_key_location>/etc/clickhouse/certs/client.key</ssl_key_location>
                <ssl_key_password>secret</ssl_key_password>
            </kafka>
        </kafka_mtls>
    </named_collections>
</clickhouse>
```

如果 `kafka_broker_list`、`kafka_topic_list`、`kafka_group_name`、`kafka_format`、`kafka_sasl_username` 和 `kafka_sasl_password` 的取值需要因表而异，请在表的 `SETTINGS` 中指定这些参数。完整的 `CREATE TABLE` 示例请参见[使用命名集合配置 TLS 和 SASL](/zh/reference/engines/table-engines/integrations/kafka#kafka-tls-sasl-named-collections)。

### OAUTHBEARER/OIDC 身份验证 {#oauthbearer-oidc-authentication}

`OAUTHBEARER` 选项属于 Kafka 客户端的属性，因此必须嵌套在每个命名集合内的 `<kafka>` 元素下。顶层的 `kafka_*` 键则用于配置 Kafka 表引擎。ClickHouse 会将嵌套 XML 元素名称中的下划线转换为点号。

以下示例为 Azure Event Hubs 命名空间配置 OAuth 客户端凭证：

```xml title='/etc/clickhouse-server/config.d/named_collections.xml'
<clickhouse>
    <named_collections>
        <eventhub_one>
            <!-- Kafka table-engine settings -->
            <kafka_broker_list>domain.one.servicebus.windows.net:9093</kafka_broker_list>
            <kafka_topic_list>my-topic</kafka_topic_list>
            <kafka_group_name>my-group</kafka_group_name>
            <kafka_format>JSONEachRow</kafka_format>
            <kafka_security_protocol>sasl_ssl</kafka_security_protocol>
            <kafka_sasl_mechanism>OAUTHBEARER</kafka_sasl_mechanism>

            <!-- Properties of the Kafka client -->
            <kafka>
                <sasl_oauthbearer_method>oidc</sasl_oauthbearer_method>
                <sasl_oauthbearer_client_id from_env="EVENTHUB_CLIENT_ID"/>
                <sasl_oauthbearer_client_secret from_env="EVENTHUB_CLIENT_SECRET"/>
                <sasl_oauthbearer_token_endpoint_url>https://login.microsoftonline.com/TENANT_ID/oauth2/v2.0/token</sasl_oauthbearer_token_endpoint_url>
                <sasl_oauthbearer_scope>https://domain.one.servicebus.windows.net/.default</sasl_oauthbearer_scope>
            </kafka>
        </eventhub_one>
    </named_collections>
</clickhouse>
```

当 `ENGINE = Kafka(eventhub_one)` 使用命名集合时，ClickHouse 不会合并全局服务器的 `<kafka>` 配置。如果各 Event Hubs 命名空间的 broker 地址或 OAuth scope 不同，请为每个命名空间分别创建一个集合，并在该集合中包含所有必需的 OIDC 属性。

本示例中的 `from_env` 属性适用于通过 XML 定义的命名集合，会从 ClickHouse 服务器进程的环境变量中读取值。有关部署及默认值的详细信息，请参阅[通过环境变量进行替换](/zh/concepts/features/configuration/server-config/configuration-files#from_env_zk)；如需在预处理后的配置文件中保护机密信息，请参阅[加密和隐藏配置](/zh/concepts/features/configuration/server-config/configuration-files#encryption)。

### 使用命名集合的 Kafka 表示例 {#example-of-using-named-collections-with-a-kafka-table}

以下两个示例都使用同一个命名集合 `my_kafka_cluster`：

```sql
CREATE TABLE queue
(
    timestamp UInt64,
    level String,
    message String
)
ENGINE = Kafka(my_kafka_cluster)

CREATE TABLE queue
(
    timestamp UInt64,
    level String,
    message String
)
ENGINE = Kafka(my_kafka_cluster)
SETTINGS kafka_num_consumers = 4,
         kafka_thread_per_consumer = 1;
```

## 用于备份的命名集合 {#named-collections-for-backups}

有关参数的说明，请参见 [备份与恢复](/zh/concepts/features/backup-restore/overview)。

### DDL 示例 {#ddl-example-4}

```sql
BACKUP TABLE default.test to S3(named_collection_s3_backups, 'directory')
```

### XML 示例 {#xml-example-4}

```xml
<clickhouse>
    <named_collections>
        <named_collection_s3_backups>
            <url>https://my-s3-bucket.s3.amazonaws.com/backup-S3/</url>
            <access_key_id>ABC123</access_key_id>
            <secret_access_key>Abc+123</secret_access_key>
        </named_collection_s3_backups>
    </named_collections>
</clickhouse>
```

## 用于访问 MongoDB 表和字典的命名集合 {#named-collections-for-accessing-mongodb-table-and-dictionary}

有关参数的说明，请参阅 [mongodb](/zh/reference/functions/table-functions/mongodb)。

### DDL 示例 {#ddl-example-5}

```sql
CREATE NAMED COLLECTION mymongo AS
user = '',
password = '',
host = '127.0.0.1',
port = 27017,
database = 'test',
collection = 'my_collection',
options = 'connectTimeoutMS=10000'
```

### XML 示例 {#xml-example-5}

```xml
<clickhouse>
    <named_collections>
        <mymongo>
            <user></user>
            <password></password>
            <host>127.0.0.1</host>
            <port>27017</port>
            <database>test</database>
            <collection>my_collection</collection>
            <options>connectTimeoutMS=10000</options>
        </mymongo>
    </named_collections>
</clickhouse>
```

#### MongoDB 表 {#mongodb-table}

```sql
CREATE TABLE mytable(log_type VARCHAR, host VARCHAR, command VARCHAR) ENGINE = MongoDB(mymongo, options='connectTimeoutMS=10000&compressors=zstd')
SELECT count() FROM mytable;

┌─count()─┐
│       2 │
└─────────┘
```

<Note>
  DDL 会覆盖 命名集合 中这些选项的配置。
</Note>

#### MongoDB 字典 {#mongodb-dictionary}

```sql
CREATE DICTIONARY dict
(
    `a` Int64,
    `b` String
)
PRIMARY KEY a
SOURCE(MONGODB(NAME mymongo))
LIFETIME(MIN 1 MAX 2)
LAYOUT(HASHED())

SELECT dictGet('dict', 'b', 2);

┌─dictGet('dict', 'b', 2)─┐
│ two                     │
└─────────────────────────┘
```

<Note>
  该字典使用命名集合中指定的 `my_collection`。如需使用其他 MongoDB 集合，请另行定义一个以该值作为集合名称的命名集合。
</Note>