---
description: '为 ClickHouse 磁盘配置对象存储、加密和本地文件系统缓存。'
sidebarTitle: '用于存储数据的外部磁盘'
slug: /operations/storing-data
title: '用于存储数据的外部磁盘'
doc_type: 'guide'
---

ClickHouse 处理的数据通常存储在运行 ClickHouse 服务端 的机器的本地文件系统中。这需要大容量磁盘，成本可能较高。为了避免将数据存储在本地，支持以下几种存储选项：

1. [Amazon S3](https://aws.amazon.com/s3/) 对象存储。
2. [Azure Blob Storage](https://azure.microsoft.com/en-us/products/storage/blobs)。
3. 不支持：Hadoop Distributed File System ([HDFS](https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html))

<br />

<Note>
  ClickHouse 还支持外部表引擎，它们与本页介绍的外部存储选项不同，因为前者允许读取以通用文件格式 (如 Parquet) 存储的数据。本页介绍的是 ClickHouse `MergeTree` 家族或 `Log` 家族表的存储配置。

  1. 如需处理存储在 `Amazon S3` 磁盘上的数据，请使用 [S3](/zh/reference/engines/table-engines/integrations/s3) 表引擎。
  2. 如需处理存储在 Azure Blob Storage 中的数据，请使用 [AzureBlobStorage](/zh/reference/engines/table-engines/integrations/azureBlobStorage) 表引擎。
  3. 如需处理 Hadoop Distributed File System (不支持) 中的数据，请使用 [HDFS](/zh/reference/engines/table-engines/integrations/hdfs) 表引擎。
</Note>

## 配置外部存储 {#configuring-external-storage}

[`MergeTree`](/zh/reference/engines/table-engines/mergetree-family/mergetree) 和 [`Log`](/zh/reference/engines/table-engines/log-family/log)
同族表引擎可分别通过类型为 `s3`、`azure_blob_storage`、`hdfs` (不支持) 的磁盘，将数据存储到 `S3`、`AzureBlobStorage`、`HDFS` (不支持) 中。

<Note>
  `s3` 磁盘类型也可用于兼容 S3 的对象存储提供商，例如 Alibaba Cloud Object Storage Service。请将 `endpoint` 配置为该提供商兼容 S3 的端点，并留意该提供商特有的兼容性要求。
</Note>

磁盘配置需要：

1. 一个 `type` 配置项，其值必须是 `s3`、`azure_blob_storage`、`hdfs` (不支持) 、`local_blob_storage`、`web`、`gcs` (实验性，从 `26.11` 起) 之一。
2. 针对具体外部存储类型的配置。

从 ClickHouse 24.1 版本开始，可以使用新的配置选项。
这需要指定：

1. 值为 `object_storage` 的 `type`
2. `object_storage_type`，其值必须是 `s3`、`azure_blob_storage` (或从 `24.3` 起简写为 `azure`) 、`hdfs` (不支持) 、`local_blob_storage` (或从 `24.3` 起简写为 `local`) 、`web`、`gcs` (实验性，从 `26.11` 起，参见[原生 Google Cloud Storage](/zh/operations/storing-data#native-gcs-storage)) 之一。

<br />

还可以指定 `metadata_type`。对于 S3、Azure、HDFS 和本地对象存储，默认值为 `local`；对于 Web 存储，默认值为 `web`。兼容性磁盘类型 `s3_plain` 和 `s3_plain_rewritable` 分别使用 `plain` 和 `plain_rewritable` 元数据类型。
`plain` 元数据类型的用法见[普通存储 部分](/zh/concepts/features/configuration/server-config/storing-data#plain-storage)；`web` 元数据类型只能与 `web` 对象存储类型一起使用；`local` 元数据类型会将元数据文件存储在本地 (每个元数据文件都包含对象存储中文件的映射，以及与这些文件相关的一些附加元信息) 。

例如：

```xml
<s3>
    <type>s3</type>
    <endpoint>https://s3.eu-west-1.amazonaws.com/clickhouse-eu-west-1.clickhouse.com/data/</endpoint>
    <use_environment_credentials>1</use_environment_credentials>
</s3>
```

等同于以下配置 (从版本 `24.1` 开始) ：

```xml
<s3>
    <type>object_storage</type>
    <object_storage_type>s3</object_storage_type>
    <metadata_type>local</metadata_type>
    <endpoint>https://s3.eu-west-1.amazonaws.com/clickhouse-eu-west-1.clickhouse.com/data/</endpoint>
    <use_environment_credentials>1</use_environment_credentials>
</s3>
```

如下配置：

```xml
<s3_plain>
    <type>s3_plain</type>
    <endpoint>https://s3.eu-west-1.amazonaws.com/clickhouse-eu-west-1.clickhouse.com/data/</endpoint>
    <use_environment_credentials>1</use_environment_credentials>
</s3_plain>
```

等于：

```xml
<s3_plain>
    <type>object_storage</type>
    <object_storage_type>s3</object_storage_type>
    <metadata_type>plain</metadata_type>
    <endpoint>https://s3.eu-west-1.amazonaws.com/clickhouse-eu-west-1.clickhouse.com/data/</endpoint>
    <use_environment_credentials>1</use_environment_credentials>
</s3_plain>
```

完整的存储配置示例如下：

```xml
<clickhouse>
    <storage_configuration>
        <disks>
            <s3>
                <type>s3</type>
                <endpoint>https://s3.eu-west-1.amazonaws.com/clickhouse-eu-west-1.clickhouse.com/data/</endpoint>
                <use_environment_credentials>1</use_environment_credentials>
            </s3>
        </disks>
        <policies>
            <s3>
                <volumes>
                    <main>
                        <disk>s3</disk>
                    </main>
                </volumes>
            </s3>
        </policies>
    </storage_configuration>
</clickhouse>
```

从 24.1 版本开始，其形式也可以如下：

```xml
<clickhouse>
    <storage_configuration>
        <disks>
            <s3>
                <type>object_storage</type>
                <object_storage_type>s3</object_storage_type>
                <metadata_type>local</metadata_type>
                <endpoint>https://s3.eu-west-1.amazonaws.com/clickhouse-eu-west-1.clickhouse.com/data/</endpoint>
                <use_environment_credentials>1</use_environment_credentials>
            </s3>
        </disks>
        <policies>
            <s3>
                <volumes>
                    <main>
                        <disk>s3</disk>
                    </main>
                </volumes>
            </s3>
        </policies>
    </storage_configuration>
</clickhouse>
```

要将某种特定的存储设为所有 `MergeTree` 表的默认选项，
请在配置文件中添加以下部分：

```xml
<clickhouse>
    <merge_tree>
        <storage_policy>s3</storage_policy>
    </merge_tree>
</clickhouse>
```

如果你想为特定表配置特定的存储策略，
可以在创建该表时在 settings 中进行定义：

```sql
CREATE TABLE test (a Int32, b String)
ENGINE = MergeTree() ORDER BY a
SETTINGS storage_policy = 's3';
```

你也可以用 `disk` 替代 `storage_policy`。在这种情况下，
配置文件中无需包含 `storage_policy` 部分，只需有一个 `disk`
部分即可。

```sql
CREATE TABLE test (a Int32, b String)
ENGINE = MergeTree() ORDER BY a
SETTINGS disk = 's3';
```

## `refresh_parts_interval` 和 `table_disk` {#refresh-parts-interval-and-table-disk}

此设置适用于非 Replicated 的 MergeTree 表。在这类表中，parts 可能由外部写入，因此需要从存储中刷新元数据以重新发现这些 parts。

`MergeTree` 设置 `refresh_parts_interval` 可在只读磁盘上定期从底层存储刷新数据分区片段列表 (例如发现外部写入的 parts) 。这里的关键区别在于**跨副本共享元数据**与**副本本地元数据** (例如每个副本各自维护本地元数据的 S3) ：只有在元数据共享时，新的 parts 才会对所有副本可见。仅使用对象存储本身并不意味着元数据是共享的。

* **对象存储 (例如 `disk = 's3'`) 并不意味着元数据是共享的。** 当元数据默认按副本存储在本地时，每个副本都会独立管理自己指向对象存储中 二进制大对象 的指针。在一个副本上所做的更改，对其他副本不可见。在这种情况下，`refresh_parts_interval` 不会让新的 parts 在副本之间变得可见，因为每个副本读取的都是各自的本地元数据。

* **自动刷新 parts 要求使用只读磁盘，并且能够访问写入器的元数据。** [`table_disk`](/zh/reference/settings/merge-tree-settings/table#table_disk) 表示磁盘直接指向某个表的数据，并不会将磁盘设为只读。请单独配置只读访问，例如在磁盘定义中设置 `read_only=true`，并使用受支持的元数据类型。

* **使用全局定义的磁盘时** (例如在 `storage_configuration` 中设置 `disk = 's3'`) ，如果采用默认的本地元数据，则每个副本都有自己的元数据状态。即使 二进制大对象 可能位于 S3 中，就 `refresh_parts_interval` 而言，该存储也不被视为共享存储，因此在 ClickHouse 外部或在另一个副本上创建的新的 parts 都不会被检测到。

若要自动刷新 parts，请确保读取器能够访问写入器的元数据，并使用只读磁盘。仅共享 S3 存储桶并不会共享本地存储的元数据。

<Note>
  `refresh_parts_interval` 不用于 ReplicatedMergeTree 表。
  复制表已经通过复制机制同步 parts。
  此设置仅适用于 parts 由外部写入且需要刷新元数据的非复制表 MergeTree 表。
</Note>

## 动态配置 {#dynamic-configuration}

也可以在配置文件中不预先定义磁盘，直接指定存储配置，而是在 `CREATE`/`ATTACH` 查询设置中进行配置。

以下查询附加一个存储在 URL 上的只读表。

```sql highlight={20-23}
ATTACH TABLE uk_price_paid UUID 'cf712b4f-2ca8-435c-ac23-c4393efe52f7'
(
    price UInt32,
    date Date,
    postcode1 LowCardinality(String),
    postcode2 LowCardinality(String),
    type Enum8('other' = 0, 'terraced' = 1, 'semi-detached' = 2, 'detached' = 3, 'flat' = 4),
    is_new UInt8,
    duration Enum8('unknown' = 0, 'freehold' = 1, 'leasehold' = 2),
    addr1 String,
    addr2 String,
    street LowCardinality(String),
    locality LowCardinality(String),
    town LowCardinality(String),
    district LowCardinality(String),
    county LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (postcode1, postcode2, addr1, addr2)
  SETTINGS disk = disk(
    type=web,
    endpoint='https://raw.githubusercontent.com/ClickHouse/web-tables-demo/main/web/'
  );
```

下面的示例将为外部存储添加缓存。

```sql highlight={20-28}
ATTACH TABLE uk_price_paid UUID 'cf712b4f-2ca8-435c-ac23-c4393efe52f7'
(
    price UInt32,
    date Date,
    postcode1 LowCardinality(String),
    postcode2 LowCardinality(String),
    type Enum8('other' = 0, 'terraced' = 1, 'semi-detached' = 2, 'detached' = 3, 'flat' = 4),
    is_new UInt8,
    duration Enum8('unknown' = 0, 'freehold' = 1, 'leasehold' = 2),
    addr1 String,
    addr2 String,
    street LowCardinality(String),
    locality LowCardinality(String),
    town LowCardinality(String),
    district LowCardinality(String),
    county LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (postcode1, postcode2, addr1, addr2)
  SETTINGS disk = disk(
    type=cache,
    max_size='1Gi',
    path='custom_disk_cache/',
    disk=disk(
      type=web,
      endpoint='https://raw.githubusercontent.com/ClickHouse/web-tables-demo/main/web/'
      )
  );
```

在上方高亮显示的设置中，请注意，`type=web` 的磁盘嵌套在
`type=cache` 的磁盘内。

<Note>
  此示例使用了 `type=web`，但任何磁盘类型都可以配置为动态磁盘，
  包括本地磁盘。本地磁盘要求其 path 参数位于
  服务端设置 `custom_local_disks_base_directory` 指定的目录内，该设置没有默认值。

  对于动态缓存磁盘，请在服务端上配置 `filesystem_caches_path` 或 `custom_cached_disks_base_directory`。相对缓存路径会基于该目录解析；绝对路径也必须位于该目录内。
</Note>

`disk` 的每个参数只能指定一次，但磁盘以列表形式读取的参数除外：
`s3` 磁盘的 `header` 和 `access_header`，以及 `encrypted` 磁盘的 `key` 和 `key_hex`。

也可以将基于配置文件的配置与通过 SQL 定义的配置结合使用：

```sql highlight={20-25}
ATTACH TABLE uk_price_paid UUID 'cf712b4f-2ca8-435c-ac23-c4393efe52f7'
(
    price UInt32,
    date Date,
    postcode1 LowCardinality(String),
    postcode2 LowCardinality(String),
    type Enum8('other' = 0, 'terraced' = 1, 'semi-detached' = 2, 'detached' = 3, 'flat' = 4),
    is_new UInt8,
    duration Enum8('unknown' = 0, 'freehold' = 1, 'leasehold' = 2),
    addr1 String,
    addr2 String,
    street LowCardinality(String),
    locality LowCardinality(String),
    town LowCardinality(String),
    district LowCardinality(String),
    county LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (postcode1, postcode2, addr1, addr2)
  SETTINGS disk = disk(
    type=cache,
    max_size='1Gi',
    path='custom_disk_cache/',
    disk='web'
  );
```

其中，`web` 来自服务端配置文件：

```xml
<storage_configuration>
    <disks>
        <web>
            <type>web</type>
            <endpoint>https://raw.githubusercontent.com/ClickHouse/web-tables-demo/main/web/</endpoint>
        </web>
    </disks>
</storage_configuration>
```

### 使用 S3 存储 {#s3-storage}

<Note>
  在为 S3 磁盘配置桶之前，请参阅 [S3 磁盘最佳实践](/zh/integrations/connectors/data-ingestion/AWS/integrating-s3-with-clickhouse#s3-disk-best-practices)。
</Note>

#### 端点和身份验证 {#required-parameters-s3}

| 参数                  | 描述                                                                                                                                                                                                                                      |
| ------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `endpoint`          | 采用 `path` 或 `virtual hosted` [样式](https://docs.aws.amazon.com/AmazonS3/latest/dev/VirtualHosting.html) 的 S3 端点 URL。应包含存储数据所用的桶和根路径。可包含[宏](/zh/reference/settings/server-settings/settings/other#macros) (例如 `{replica}`) ，以便为每台服务端指定各自的路径。 |
| `access_key_id`     | S3 访问密钥 ID。使用凭证提供程序时可省略。                                                                                                                                                                                                                |
| `secret_access_key` | S3 私密访问密钥，使用显式凭据时需与 `access_key_id` 一同提供。                                                                                                                                                                                               |

S3 默认值在不同发行版中有所变化：`use_environment_credentials` 在 `23.4` 中从 `false` 改为 `true`，`connect_timeout_ms` 在 `23.5` 中从 `10000` 改为 `1000`，`request_timeout_ms` 在 `22.10` 中从 `5000` 改为 `30000`。显式配置的值不受这些默认值变更的影响。

显式凭据优先于凭证提供程序。使用临时显式凭据时，请设置 `session_token`。当 `use_environment_credentials=true` 时，ClickHouse 可以从环境、AWS 凭证文件、Web 身份或实例/容器角色获取凭证。此选项启用的是凭证提供程序链，而非仅从环境变量获取凭证。

使用 Web 身份 (即 `AWS_ROLE_ARN` 和 `AWS_WEB_IDENTITY_TOKEN_FILE` 环境变量) 时，ClickHouse 会在 `AWS_DEFAULT_REGION` 或 AWS profile 所设置的区域中向 AWS STS 请求凭证。如果两者均未设置区域，则使用磁盘的区域，即 `region` 参数，或从端点中解析出的区域，例如 `https://s3.eu-central-1.amazonaws.com/` 对应 `eu-central-1`。如果磁盘也未指定区域，或者 `remote_url_allow_hosts` 不允许访问该区域的 STS 端点 (`sts.eu-central-1.amazonaws.com`) ，则会改为在 `us-east-1` 中调用 STS。如需始终在特定区域调用 STS，请设置 `AWS_DEFAULT_REGION`。`AWS_REGION` 环境变量不会影响 STS 所用的区域。

#### 可选参数 {#optional-parameters-s3}

以下默认值适用，除非它们在磁盘配置中被覆盖，或因继承初始化上下文中已修改的 `s3_*` 设置而改变。客户端和身份验证选项使用不带前缀的磁盘配置键；`s3_retry_attempts` 等请求选项使用 `s3_` 前缀。查询可以覆盖单次读取和写入请求的设置；更改客户端设置则需要重新配置客户端。

| 参数                                              | 描述                                                                                                                                                                             | 默认值                                                 |
| ----------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------- |
| `region`                                        | S3 区域名称。                                                                                                                                                                       | *                                                   |
| `support_batch_delete`                          | 控制批次删除功能。未设置时自动检测是否支持；设为 `false` 可禁用批次删除 (例如，在使用 GCS 时) 。                                                                                                                      | 未设置 (自动检测是否支持)                                      |
| `use_environment_credentials`                   | 未提供显式凭据时，启用 AWS 凭证提供程序链。服务器进程中的各磁盘共享环境凭证和实例凭证。                                                                                                                                 | `true`                                              |
| `use_insecure_imds_request`                     | 若为 `true`，则在从亚马逊 EC2 元数据中获取凭证时使用不安全的 IMDS 请求。                                                                                                                                  | `false`                                             |
| `expiration_window_seconds`                     | 检查有有效期的凭证是否过期时使用的宽限期，单位为秒。                                                                                                                                                     | `120`                                               |
| `proxy`                                         | S3 端点的 proxy 配置。`proxy` 块中的每个 `uri` 元素都应包含一个 proxy URL。                                                                                                                        | -                                                   |
| `connect_timeout_ms`                            | 连接超时时间，单位为毫秒。自适应超时机制可能在前几次尝试中使用较短的超时时间。                                                                                                                                        | `1000` (1 秒)                                        |
| `request_timeout_ms`                            | 客户端请求超时时间，单位为毫秒。自适应超时机制可能在前几次尝试中使用较短的超时时间。                                                                                                                                     | `30000` (30 秒)                                      |
| `s3_retry_attempts`                             | 发生可重试的 S3 故障时，初始请求后的最大重试次数。此设置独立于下方的读取尝试次数限制。                                                                                                                                  | `500`                                               |
| `s3_max_single_read_retries`                    | 读取因可重试错误而失败时，允许尝试读取的最大次数 (包括首次尝试) 。                                                                                                                                            | `4`                                                 |
| `min_bytes_for_seek`                            | 磁盘配置读取器可识别此参数，但当前的 S3 读取缓冲区并不使用它。要配置该缓冲区，请使用 [`remote_read_min_bytes_for_seek`](/zh/reference/settings/session-settings/other#remote_read_min_bytes_for_seek)。                    | `1048576` (1 MiB)                                   |
| `metadata_path`                                 | 本地元数据目录，在 `metadata_type=local` 时使用。                                                                                                                                           | `<path>/disks/<disk_name>/`，其中 `<path>` 为服务器的数据目录   |
| `skip_access_check`                             | 如果为 `true`，则在启动时跳过磁盘访问检查。                                                                                                                                                      | `false`                                             |
| `header`                                        | 向请求添加指定的 HTTP 请求头。可多次指定。                                                                                                                                                       | *                                                   |
| `request_payer`                                 | 设置为 `requester` 可访问请求者付费的桶：在请求中添加 `x-amz-request-payer: requester`。                                                                                                            | -                                                   |
| `server_side_encryption_customer_key_base64`    | 访问使用 SSE-C 加密的 S3 对象所需的请求头。                                                                                                                                                    | *                                                   |
| `server_side_encryption_kms_key_id`             | 访问使用 [SSE-KMS 加密](https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingKMSEncryption.html)的 S3 对象所需的请求头。设为空字符串时，使用 AWS 托管的 S3 密钥。                                        | -                                                   |
| `server_side_encryption_kms_encryption_context` | SSE-KMS 的加密上下文请求头 (与 `server_side_encryption_kms_key_id` 配合使用) 。                                                                                                               | *                                                   |
| `server_side_encryption_kms_bucket_key_enabled` | 为 SSE-KMS 启用 S3 存储桶密钥 (与 `server_side_encryption_kms_key_id` 配合使用) 。                                                                                                           | 与桶级别的设置一致                                           |
| `s3_max_put_rps`                                | 触发限流前每秒允许的最大 PUT 请求数。                                                                                                                                                          | `0` (无限制)                                           |
| `s3_max_put_burst`                              | PUT 请求的令牌桶突发容量；当 `s3_max_put_rps` 不为零时生效。此参数不限制并发度。                                                                                                                            | 默认为 `s3_max_put_rps` 对应的 1 秒请求量，除非 profile 中指定了突发容量 |
| `s3_max_get_rps`                                | 触发限流前每秒允许的最大 GET 请求数。                                                                                                                                                          | `0` (无限制)                                           |
| `s3_max_get_burst`                              | GET 请求的令牌桶突发容量；当 `s3_max_get_rps` 非零时生效。此参数不限制并发度。                                                                                                                             | 相当于 `s3_max_get_rps` 对应的一秒请求量，除非 profile 中指定了突发容量   |
| `s3_upload_checksum_algorithm`                  | 上传时使用的校验和算法：`MD5` (以 `Content-MD5` 形式发送) 、`CRC32` 或 `SHA256` (以 `x-amz-checksum-*` 形式发送) 。留空时使用 `Content-MD5`，但 S3Express 桶使用 `CRC32`。使用 GCS 时忽略此参数。                           | 空                                                   |
| `s3_delete_checksum_algorithm`                  | 批量 `DeleteObjects` 请求使用的校验和算法：`MD5` (通过 `Content-MD5` 发送) 、`CRC32` 或 `SHA256`。留空时使用 `MD5`；对于 S3Express 桶，使用 `CRC32`；当 `MD5` 不可用 (FIPS 模式) 或被服务端拒绝时，使用 `SHA256`。对于 GCS，此参数会被忽略。 | 空                                                   |
| `key_template`                                  | 使用 [re2](https://github.com/google/re2/wiki/Syntax) 语法定义对象键的生成方式。不能与 `endpoint` 中的根路径同时使用。                                                                                     | 空                                                   |
| `key_compatibility_prefix`                      | 与 `key_template` 配合使用，指定旧的根路径前缀，以便读取存有相对对象键的元数据。如果不需要兼容性前缀，可省略此参数。                                                                                                             | 空                                                   |
| `read_only`                                     | 将磁盘封装为只读磁盘。                                                                                                                                                                    | `false`                                             |

<Note>
  Google Cloud Storage (GCS) 也支持使用类型 `s3`。请参阅 [基于 GCS 的 MergeTree](/zh/integrations/connectors/data-sources/gcs)。
</Note>

### 使用 普通存储 {#plain-storage}

在 `22.10` 版本中，引入了一种新的磁盘类型 `s3_plain`，可提供一次写入型存储。
它的配置参数与 `s3` 磁盘类型相同。
与 `s3` 磁盘类型不同，它会原样存储数据。换句话说，
它不会使用随机生成的 二进制大对象 名称，而是使用普通文件名
(与 ClickHouse 在本地磁盘上存储文件的方式相同) ，并且不会在本地存储任何
元数据。例如，这些元数据可根据 `s3` 上的数据推导出来。

这种磁盘类型可用于保留表的静态版本，因为它不允许
对现有数据执行 合并，也不允许插入新
数据。该磁盘类型的一个典型用例是基于它创建 备份，这可以通过
`BACKUP TABLE data TO Disk('plain_disk_name', 'backup_name')` 来完成。之后，
你可以执行 `RESTORE TABLE data AS data_restored FROM Disk('plain_disk_name', 'backup_name')`
或使用 `ATTACH TABLE data (...) ENGINE = MergeTree() SETTINGS disk = 'plain_disk_name'`。

配置：

```xml
<s3_plain>
    <type>s3_plain</type>
    <endpoint>https://s3.eu-west-1.amazonaws.com/clickhouse-eu-west-1.clickhouse.com/data/</endpoint>
    <use_environment_credentials>1</use_environment_credentials>
</s3_plain>
```

从 `24.1` 起，可以使用
`plain` 元数据类型配置任何对象存储磁盘 (`s3`、`azure`、`local`) 。HDFS 磁盘不支持 `plain` 元数据类型。

配置：

```xml
<s3_plain>
    <type>object_storage</type>
    <object_storage_type>s3</object_storage_type>
    <metadata_type>plain</metadata_type>
    <endpoint>https://s3.eu-west-1.amazonaws.com/clickhouse-eu-west-1.clickhouse.com/data/</endpoint>
    <use_environment_credentials>1</use_environment_credentials>
</s3_plain>
```

### 使用 S3 Plain Rewritable 存储 {#s3-plain-rewritable-storage}

`24.4` 中引入了一种新的磁盘类型 `s3_plain_rewritable`。
与 `s3_plain` 磁盘类型类似，它不需要额外的存储空间来保存
元数据文件，而是将元数据存储在 S3 中。
不同于 `s3_plain` 磁盘类型，`s3_plain_rewritable` 允许执行合并，
并支持 `INSERT` 操作。
不支持表的复制。
支持[变更](/zh/reference/statements/alter/index#mutations)和 `ALTER` 操作，除非通过 `enable_hard_links` 禁用了硬链接，
参见下文。

这种磁盘类型的一个适用场景是非复制的 `MergeTree` 表。虽然
`s3` 磁盘类型也适用于非复制的 `MergeTree` 表，但如果你不需要该表的本地元数据，
则可以选择
`s3_plain_rewritable` 磁盘类型。例如，它对
系统表就可能很有用。

配置：

```xml
<s3_plain_rewritable>
    <type>s3_plain_rewritable</type>
    <endpoint>https://s3.eu-west-1.amazonaws.com/clickhouse-eu-west-1.clickhouse.com/data/</endpoint>
    <use_environment_credentials>1</use_environment_credentials>
</s3_plain_rewritable>
```

等于

```xml
<s3_plain_rewritable>
    <type>object_storage</type>
    <object_storage_type>s3</object_storage_type>
    <metadata_type>plain_rewritable</metadata_type>
    <endpoint>https://s3.eu-west-1.amazonaws.com/clickhouse-eu-west-1.clickhouse.com/data/</endpoint>
    <use_environment_credentials>1</use_environment_credentials>
</s3_plain_rewritable>
```

自 `24.5` 起，可以使用 `plain_rewritable` 元数据类型来配置任何对象存储磁盘
(`s3`、`azure`、`local`) 。

#### 元数据快照 {#plain-rewritable-metadata-snapshot}

`plain_rewritable` 磁盘的元数据以每个目录一个
`prefix.path` 对象的形式存储在对象存储中。要根据这些对象构建内存状态，需要列出元数据目录、读取每个 `prefix.path`
并列出每个目录，即使磁盘上只有一张表，也需要发起数万次请求。

为了加快这一过程，负责写入数据的磁盘还会将整个状态的紧凑
快照写入 `__meta/snapshot.bin` (一种使用 `ZSTD` 压缩的版本化二进制
格式) ，供指向同一位置的只读磁盘使用 (即 `readonly` 设置为 `true` 的磁盘，或以 `read_only` 设置
为 `true` 方式挂载的磁盘) 。

只读磁盘只需一次请求即可从快照中加载整个状态，
其周期性刷新 (参见 `MergeTree` 设置 `refresh_parts_interval`)
会检查快照，仅在快照被重写后才重新读取。它完全不会列出
元数据目录，也不会读取 `prefix.path`：唯一的列出操作是列出
未完成操作的标记，只需一次请求，这样写入器正在替换的文件
就会从其备份中读取。只读磁盘本来就基于
延迟的状态运行，依赖 `MergeTree`
表旧 parts 的保留期，而快照也是同一类延迟状态：写入器所做的更改
要等到写入器重写快照后才对读取器可见。
写入器原地替换或重写的文件也是如此：在
快照被重写之前，读取器看到的仍是这些文件之前的大小和
二进制大对象，而它们可能已被覆盖或删除，这与列出对象存储的读取器在下次刷新前看到的情况完全一致。快照只会
将这一时间窗口最多延长 `metadata_snapshot_write_delay_ms`。
只有在快照不存在 (例如写入器禁用了快照，或运行的是
旧版本) 或无法读取时，只读磁盘才会列出对象
存储。

写入器必须掌握最新且精确的状态，因此从不读取
快照：它在启动时照常列出对象存储，随后再写入
快照。`metadata_snapshot_enabled` 设置为 `false` 的写入器
会在启动时删除此前遗留的快照，以免只读磁盘
继续使用过时的状态。如果快照无法读取，或存在
格式错误的未完成操作标记，只读磁盘会改为列出
对象存储，并且在快照被重写之前不再使用该快照。

快照仅用于支持原子替换对象的对象存储，
以确保只读磁盘绝不会看到未写完的快照：
`S3`、Azure Blob Storage 和本地存储。在 `HDFS` 以及 Azure Data Lake Storage
Gen2 端点 (如 OneLake) 上，快照既不会被写入也不会被读取，
磁盘会像没有快照时一样列出对象存储；此前遗留在
那里的快照会在写入器启动时被删除。

| 设置                                 | 描述                                                                                                       | 默认值    |
| ---------------------------------- | -------------------------------------------------------------------------------------------------------- | ------ |
| `metadata_snapshot_enabled`        | 在修改后写入快照 (对象存储可写时) ，或从快照加载状态而不列出对象存储 (对象存储为只读时) 。                                                        | `true` |
| `metadata_snapshot_write_delay_ms` | 只要有修改，快照就会在后台重写，但间隔不短于指定的毫秒数。`0` 表示每次修改后立即在提交线程中重写快照，这会使每次提交的开销相当于序列化整个磁盘的元数据。快照还会在服务端关闭时写入，并在磁盘变空时立即删除。 | `1000` |

这两个设置仅在创建磁盘时读取：修改后需要
重启服务端才能生效，`SYSTEM RELOAD CONFIG` 无法使其生效。
磁盘的角色也是如此：磁盘是写入还是读取快照，
由创建磁盘时的 `readonly` 决定，因此修改 `readonly` 同样需要
重启服务端。

旧版本会忽略 `__meta/snapshot.bin`：既不读取，也不重写或
删除它。因此，如果将写入器降级到不支持快照的版本，
而只读磁盘仍运行较新版本，就必须清除写入器遗留的快照，
否则只读磁盘会继续使用它，
从而看不到降级后的更改。可以在停止新版本写入器之后、启动
旧版本之前删除 `__meta/snapshot.bin`；也可以在只读磁盘上将 `metadata_snapshot_enabled` 设置为 `false`
并重启这些磁盘，使其改为列出对象存储。

```xml
<s3_plain_rewritable>
    <type>s3_plain_rewritable</type>
    <endpoint>https://s3.eu-west-1.amazonaws.com/clickhouse-eu-west-1.clickhouse.com/data/</endpoint>
    <use_environment_credentials>1</use_environment_credentials>
    <metadata_snapshot_write_delay_ms>10000</metadata_snapshot_write_delay_ms>
</s3_plain_rewritable>
```

通过 [system.events](/zh/reference/system-tables/events) 中的 `DiskPlainRewritableSnapshotRead`、`DiskPlainRewritableSnapshotWritten`
和 `DiskPlainRewritableSnapshotWriteFailed` 事件，
可以了解快照的使用情况。

#### plain rewritable 磁盘上的硬链接 {#plain-rewritable-hard-links}

对 `MergeTree` 表执行 `ALTER` 操作和变更时，分片与其变更后生成的新分片之间会通过硬链接
共享未改动的文件，而不是复制这些文件。`enable_hard_links` 设置 (默认值为 `1`) 允许
使用 `plain_rewritable` 元数据的磁盘创建真正的硬链接，从而支持这些
操作。将其设置为 `0` 可使早于 `26.10` 版本的服务端仍能读取该磁盘；
此时硬链接将通过复制来模拟，且不支持修改数据的 `ALTER` 操作和变更：

```xml
<s3_plain_rewritable>
    <type>s3_plain_rewritable</type>
    <endpoint>https://s3.eu-west-1.amazonaws.com/clickhouse-eu-west-1.clickhouse.com/data/</endpoint>
    <use_environment_credentials>1</use_environment_credentials>
    <enable_hard_links>0</enable_hard_links>
</s3_plain_rewritable>
```

硬链接会让目录的元数据显式列出其中的文件，以及存储这些文件的对象的键，
这样一来，某个文件就可以引用存储在另一个目录前缀下的对象。请注意以下几点：

* 不支持 `enable_hard_links` 设置的服务端无法读取这种形式的目录——它会把
  目录的整个元数据当作该目录的逻辑路径来读取。因此，包含此类目录的磁盘在降级到
  这类版本后将无法读取，也无法与这类版本共享。从未创建过硬链接的目录会保留原有布局，
  因此在首次执行会创建硬链接的操作 (变更、`ALTER`、`FREEZE` 或备份) 之前，
  旧版本服务端仍可读取该磁盘。再次关闭该设置并不会将现有目录还原为原来的形式。
* 该设置仅在创建磁盘时读取：修改后需重启服务端才能生效，
  `SYSTEM RELOAD CONFIG` 无法使其生效。
* 当某个对象的最后一个链接被移除时，该对象会分两步删除：先重写目录的元数据，
  再删除该对象。如果服务端在这两步之间被终止，该对象会残留在桶中，且不被
  任何内容引用，因此需要手动删除。

### 使用 Azure Blob Storage {#azure-blob-storage}

`MergeTree` 家族表引擎可使用类型为 `azure_blob_storage` 的磁盘将数据存储到 [Azure Blob Storage](https://azure.microsoft.com/en-us/services/storage/blobs/) 中。

将此配置片段添加到服务端配置的 `clickhouse` 元素中。在服务端环境中设置 `AZURE_STORAGE_ACCOUNT_KEY`，并替换账户名称和容器名称：

```xml
<storage_configuration>
    <disks>
        <blob_storage_disk>
            <type>azure_blob_storage</type>
            <storage_account_url>https://account.blob.core.windows.net</storage_account_url>
            <container_name>container</container_name>
            <account_name>account</account_name>
            <account_key from_env="AZURE_STORAGE_ACCOUNT_KEY"/>
            <metadata_path>/var/lib/clickhouse/disks/blob_storage_disk/</metadata_path>
            <skip_access_check>false</skip_access_check>
        </blob_storage_disk>
    </disks>
</storage_configuration>
```

#### 连接参数 {#azure-blob-storage-connection-parameters}

| 参数                         | 描述                                                                                                                                                     | 默认值 |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ | --- |
| `storage_account_url`      | Azure Blob Storage账户 URL；除非提供了 `connection_string` 或 `endpoint`，否则必填。示例：`https://account.blob.core.windows.net` 或 `http://azurite1:10000/devstoreaccount1`。 | -   |
| `container_name`           | 使用 `storage_account_url` 或 `connection_string` 时必填；否则在 `endpoint` 中提供。                                                                                 | 无   |
| `container_already_exists` | 控制容器创建行为：<br />- `false`：创建新容器 <br />- `true`：直接连接到现有容器 <br />- 未设置：检查容器是否存在，并在需要时创建                                                                   | -   |

在 `24.3` 之前，省略 `container_name` 会选择 `default-container`。

身份验证按以下顺序选择一种方法：如果同时提供了 `account_name` 和 `account_key`，则使用共享密钥；否则使用 `connection_string`；若也未提供连接字符串，则在 `use_workload_identity=true` (默认值为 `false`) 时使用工作负载身份，否则使用托管标识。身份验证失败时不会回退到其他方法。在 `24.7` 之前，连接字符串优先于共享密钥。

身份验证参数：

| 参数                  | 描述                                               |
| ------------------- | ------------------------------------------------ |
| `connection_string` | 用于通过连接字符串进行身份验证。                                 |
| `account_name`      | 用于通过 共享密钥 进行身份验证 (与 `account_key` 配合使用) 。  |
| `account_key`       | 用于通过 共享密钥 进行身份验证 (与 `account_name` 配合使用) 。 |

#### 限制参数 {#azure-blob-storage-limit-parameters}

| 参数                                | 描述                                                                                                                                    |
| --------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| `max_single_part_upload_size`     | 单分片上传的最大大小，以字节为单位。                                                                                                                    |
| `min_bytes_for_seek`              | 接受此参数，但当前读取缓冲区不使用它。请使用 [`remote_read_min_bytes_for_seek`](/zh/reference/settings/session-settings/other#remote_read_min_bytes_for_seek)。 |
| `max_single_read_retries`         | 从 blob 存储 读取一个数据块的最大重试次数。                                                                                                             |
| `max_single_download_retries`     | 从 blob 存储 下载可读缓冲区的最大重试次数。                                                                                                             |
| `thread_pool_size`                | 磁盘复制线程池中的最大线程数。                                                                                                                       |
| `max_inflight_parts_for_one_file` | 单个对象可并发上传的最大分片数。                                                                                                                      |

读取尝试次数上限包含首次尝试，且与 azure sdk 的重试次数相互独立。

#### 其他参数 {#azure-blob-storage-other-parameters}

| 参数                               | 描述                                      | 默认值                                              |
| -------------------------------- | --------------------------------------- | ------------------------------------------------ |
| `metadata_path`                  | 本地元数据目录，仅在使用 `metadata_type=local` 时生效。 | `<path>/disks/<disk_name>/`，其中 `<path>` 为服务端数据目录 |
| `skip_access_check`              | 跳过磁盘启动时的访问检查。不会禁用身份验证或容器初始化。            | `false`                                          |
| `metadata_keep_free_space_bytes` | 本地元数据磁盘上需预留的可用空间，以字节为单位。                | `0`                                              |

可在集成测试目录中找到可用的配置示例 (例如，[test&#95;merge&#95;tree&#95;azure&#95;blob&#95;storage](https://github.com/ClickHouse/ClickHouse/blob/master/tests/integration/test_merge_tree_azure_blob_storage/configs/config.d/storage_conf.xml) 或 [test&#95;azure&#95;blob&#95;storage&#95;zero&#95;copy&#95;replication](https://github.com/ClickHouse/ClickHouse/blob/master/tests/integration/test_azure_blob_storage_zero_copy_replication/configs/config.d/storage_conf.xml)) 。

<Info>
  **零拷贝复制尚不能用于生产环境**

  在 ClickHouse 22.8 及更高版本中，零拷贝复制默认处于禁用状态。不建议在生产环境中使用此功能。
</Info>

### 使用原生 Google Cloud Storage(Experimental) {#native-gcs-storage}

从 `26.11` 版本开始,`MergeTree` 同族表引擎可以通过基于 GCS JSON API(`google-cloud-cpp`)的原生客户端,将数据存储到 [Google Cloud Storage](https://cloud.google.com/storage) 中,只需使用类型为 `gcs` 的磁盘(或使用 `type = object_storage` 并设置 `object_storage_type = gcs`)。该后端目前仍处于实验性阶段。在生产环境中使用 GCS 时,仍推荐采用[上文](/zh/operations/storing-data#s3-storage)所述的兼容 S3 的方式。

配置标记:

```xml
<storage_configuration>
    ...
    <disks>
        <gcs_disk>
            <type>object_storage</type>
            <object_storage_type>gcs</object_storage_type>
            <metadata_type>local</metadata_type>
            <endpoint>https://storage.googleapis.com/bucket-name/data/</endpoint>
            <service_account_key_file>/etc/clickhouse-server/gcs-key.json</service_account_key_file>
        </gcs_disk>
    </disks>
    ...
</storage_configuration>
```

同一个磁盘也可以动态创建。动态磁盘由用户通过 SQL 创建，因此受实验性会话设置 [`use_native_gcs`](/zh/reference/settings/session-settings/use#use_native_gcs) 控制，未启用该设置时会被拒绝 (而上文在服务端配置中定义的磁盘则无需任何会话设置) ：

```sql
SET use_native_gcs = 1;

CREATE TABLE table_name (a UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS disk = disk(
    name = 'gcs_disk',
    type = object_storage,
    object_storage_type = gcs,
    metadata_type = local,
    endpoint = 'https://storage.googleapis.com/bucket-name/data/',
    no_sign_request = true
);
```

#### 参数 {#native-gcs-storage-parameters}

以下是在服务端配置中定义的磁盘参数。由用户 SQL 创建的动态 `disk(...)` 定义同样支持这些参数，但会导致服务端读取本地文件或以自身身份执行操作的凭证参数除外：`service_account_key_file` 会被直接拒绝 (请改用 `service_account_key` 以内联方式传递私钥) ，通过 `from_env` 或 `from_zk` 提供的凭证参数同样会被拒绝。以下参数可以使用：字面量形式的 `service_account_key`，字面量形式的 `google_adc_client_id`、`google_adc_client_secret` 和 `google_adc_refresh_token`，以及 `no_sign_request` 和 `use_environment_credentials = 0`。如果定义中未包含上述任何参数，则会回退到 Application Default Credentials，而它可能解析出服务端的身份，因此该行为受 [`s3_allow_server_credentials_in_user_queries`](/zh/reference/settings/session-settings/s3-allow#s3_allow_server_credentials_in_user_queries) 设置的约束。

| 参数                                                                             | 描述                                                                                                                 | 默认值                                   |
| ------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------ | ------------------------------------- |
| `endpoint` (必填)                                                                | GCS 端点，格式为 `https://storage.googleapis.com/bucket-name/root-path/`。非 Google 主机会被视为端点覆盖 (用于模拟器) 。                   | -                                     |
| `service_account_key`                                                          | 用于身份验证的服务账号 JSON 密钥内容。                                                                                             | -                                     |
| `service_account_key_file`                                                     | 服务账号 JSON 密钥文件的路径。仅限在服务端配置中使用：通过用户 SQL 创建的动态磁盘会被拒绝并返回 `ACCESS_DENIED`，因为这会导致服务端打开由查询任意指定的本地文件。                     | -                                     |
| `google_adc_client_id`, `google_adc_client_secret`, `google_adc_refresh_token` | Google “authorized user” 刷新令牌三元组，三者必须同时提供。由其生成的访问令牌会在即将过期时自动续期，因此适用于长期存在的磁盘。                                       | -                                     |
| `google_adc_token_uri`                                                         | 用于交换刷新令牌的地址。仅在与上述三元组一同使用时生效；会根据 `remote_url_allow_hosts` 进行校验。                                                     | `https://oauth2.googleapis.com/token` |
| `no_sign_request`                                                              | 若为 `true`，则发送匿名 (未签名) 请求。                                                                                          | `false`                               |
| `use_environment_credentials`                                                  | 若为 `0`，则不解析 Application Default Credentials；此时未显式配置凭证的磁盘将发送匿名请求。                                                   | `1`                                   |
| `header`                                                                       | 随每个请求发送的附加 HTTP 请求头；可多次指定。                                                                                         | -                                     |
| `connect_timeout_ms`                                                           | 连接超时，单位为毫秒。                                                                                                        | `1000`                                |
| `request_timeout_ms`                                                           | 请求 (传输停滞) 超时，单位为毫秒。                                                                                                | `30000`                               |
| `list_object_keys_size`                                                        | 列出对象时每页请求的最大对象数。                                                                                                   | `1000`                                |
| `max_connections`                                                              | 每个端点保留的 keep-alive 连接数上限。                                                                                          | `1024`                                |
| `http_keep_alive_timeout`                                                      | 池化连接在重新建立连接前可被复用的秒数。`0` 表示不设上限。                                                                                    | `5`                                   |
| `http_keep_alive_max_requests`                                                 | 池化连接在重新建立连接前可处理的请求数。`0` 表示不设上限。                                                                                    | `100`                                 |
| `retry_attempts`                                                               | 失败请求在报告错误前的重试次数。`0` 表示禁用重试。                                                                                        | `10`                                  |
| `max_single_part_upload_size`                                                  | 单个请求可上传的最大对象大小。超过该大小的对象将通过可恢复上传写入，需额外发送一个请求来打开上传会话。与 `s3` 磁盘类型相同，未设置时回退到查询级设置 `s3_max_single_part_upload_size`。    | `33554432` (32 MiB)                   |
| `s3_max_get_rps`, `s3_max_get_burst`                                           | GET 请求 (下载、元数据请求、列出操作) 的请求速率限制：每秒请求数，以及在限制生效前可一次性发出的请求数。键名、默认值以及对查询级设置的回退方式均与 `s3` 磁盘类型相同。                         | `0` (不限制) ；burst：等于速率                 |
| `s3_max_put_rps`, `s3_max_put_burst`                                           | PUT、POST 和 PATCH 请求 (上传、服务端复制) 的请求速率限制。DELETE 请求不受限制。                                                              | `0` (不限制) ；burst：等于速率                 |
| `readonly`                                                                     | 仅允许从该磁盘读取。                                                                                                         | `false`                               |
| `proxy`                                                                        | 代理配置，格式与 `s3` 磁盘类型相同；服务端级的 `<proxy>` 部分以及代理相关环境变量同样适用。代理根据每个目标地址的协议选择，因此发往 `google_adc_token_uri` 的请求会使用与其协议对应的代理。 | -                                     |

如果未设置任何显式凭证参数，且 `use_environment_credentials` 不为 `0`，客户端将回退到 [Application Default Credentials](https://cloud.google.com/docs/authentication/application-default-credentials) (即由 `GOOGLE_APPLICATION_CREDENTIALS` 环境变量引用的密钥文件，或 GCE/GKE 上的元数据服务端) 。

在查询元数据服务端之前，客户端会先在 `$HOME/.config/gcloud/` 下查找 `gcloud` 凭证文件。如果该目录存在但服务端进程无法读取 (例如 `HOME` 为 `/root`，而服务端以 `clickhouse` 用户身份运行) ，客户端会报错 `Cannot open credentials file`，而不会回退到元数据服务端。此时，请将 `HOME` 指向服务端可读取的目录 (例如 `/var/lib/clickhouse`) ，或显式设置 `GOOGLE_APPLICATION_CREDENTIALS`。

#### 原生 GCS 磁盘上的 Apache Iceberg {#native-gcs-storage-iceberg}

只需在 `disk` 设置中指定磁盘名称，即可在原生 GCS 磁盘上读写 [`Iceberg`](/zh/reference/engines/table-engines/integrations/iceberg) 表。`Iceberg` 引擎和 `iceberg` 表函数正是根据该设置来选择后端的：

```sql
CREATE TABLE iceberg_on_gcs (a UInt64, b String)
ENGINE = Iceberg(path = 'table1/', format = Parquet)
SETTINGS disk = 'gcs_disk';

SELECT count() FROM iceberg(path = 'table1/', SETTINGS disk = 'gcs_disk');
```

以后端命名的 `icebergS3` 引擎和表函数仍使用兼容 S3 的 XML API，这是访问同一个桶的另一条路径。

#### 限制 {#native-gcs-storage-limitations}

* 该后端目前处于实验性阶段。动态 GCS 磁盘和 `gcs` 表函数需要启用实验性设置 [`use_native_gcs`](/zh/reference/settings/session-settings/use#use_native_gcs)；在服务端配置中定义的磁盘则通过 `object_storage_type: gcs` 启用。`GCS` 表引擎使用的是兼容 S3 的后端。
* 原生 `gcs` 对象存储类型不支持 `plain_rewritable` 元数据类型。
* 原生 GCS 磁盘不支持静态 `access_token` (长期运行的客户端无法续期 Bearer 令牌) 或 `access_header`；请改用 `google_adc_*` 刷新令牌凭证、Application Default Credentials 或服务账号私钥。
* 仅 S3 兼容路径能够识别的身份验证设置 (`access_key_id`、`secret_access_key`、`session_token`、`role_arn`、`http_client`、`service_account`、`metadata_service`、`request_token_path` 以及 `server_side_encryption_*` 系列键) 会被直接拒绝，而不是被忽略，以免磁盘最终以与配置不符的身份完成身份验证。
* 服务端在构建时必须启用 `google-cloud-cpp` 支持 (`USE_GOOGLE_CLOUD`，官方构建默认已启用) 。

## 使用 HDFS 存储 (不支持) {#using-hdfs-storage-unsupported}

在此示例配置中：

* 磁盘类型为 `hdfs` (不支持)
* 数据存储在 `hdfs://hdfs1:9000/clickhouse/`

顺便说明一下，HDFS 目前不受支持，因此使用时可能会遇到一些问题。如果出现任何问题，欢迎提交修复的拉取请求。

```xml
<clickhouse>
    <storage_configuration>
        <disks>
            <hdfs>
                <type>hdfs</type>
                <endpoint>hdfs://hdfs1:9000/clickhouse/</endpoint>
                <skip_access_check>true</skip_access_check>
            </hdfs>
            <hdd>
                <type>local</type>
                <path>/</path>
            </hdd>
        </disks>
        <policies>
            <hdfs>
                <volumes>
                    <main>
                        <disk>hdfs</disk>
                    </main>
                    <external>
                        <disk>hdd</disk>
                    </external>
                </volumes>
            </hdfs>
        </policies>
    </storage_configuration>
</clickhouse>
```

请注意，HDFS 在某些特殊情况下可能无法正常工作。

### 使用数据加密 {#encrypted-virtual-file-system}

你可以对存储在 [S3](/zh/reference/engines/table-engines/mergetree-family/mergetree#table_engine-mergetree-s3)、[HDFS](#using-hdfs-storage-unsupported) (不受支持) 的外部磁盘或本地磁盘上的数据进行加密。要启用加密模式，必须在配置文件中定义一个类型为 `encrypted` 的磁盘，并选择一个用于保存数据的底层磁盘。`encrypted` 磁盘会在写入时即时加密所有文件，而从 `encrypted` 磁盘读取文件时则会自动解密。因此，你可以像使用普通磁盘一样使用 `encrypted` 磁盘。

以下配置片段应放在 `storage_configuration` 内。请将示例密钥替换为你自己的密钥，并确保长度符合要求。

```xml
<disks>
  <disk1>
    <type>local</type>
    <path>/path1/</path>
  </disk1>
  <disk2>
    <type>encrypted</type>
    <disk>disk1</disk>
    <path>path2/</path>
    <key>_16_ascii_chars_</key>
  </disk2>
</disks>
```

例如，当 ClickHouse 将某个表中的数据写入 `disk1` 上的文件 `store/all_1_1_0/data.bin` 时，实际上该文件会写入物理磁盘上的 `/path1/store/all_1_1_0/data.bin` 路径。

将同一文件写入 `disk2` 时，实际上它会以加密方式写入物理磁盘上的 `/path1/path2/store/all_1_1_0/data.bin` 路径。

#### 必需参数 {#required-parameters-encrypted-disk}

| 参数 | 类型   | 描述                                            |
| --------- | ------ | ------------------------------------------------------ |
| `type`    | String | 必须设置为 `encrypted`，以创建加密磁盘。                             |
| `disk`    | String | 用作底层存储的已配置磁盘的名称。                                       |
| `key`     | String | 用于加密和解密的密钥。可通过 `key_hex` 以十六进制形式指定。也可使用 `id` 属性指定多个密钥。 |

#### 可选参数 {#optional-parameters-encrypted-disk}

| 参数               | 类型     | 默认值                            | 描述                                                                                                       |
| ---------------- | ------ | ------------------------------ | -------------------------------------------------------------------------------------------------------- |
| `path`           | String | 根目录                            | 底层磁盘上的相对目录，非空时须以 `/` 结尾。                                                                                 |
| `current_key_id` | UInt64 | 仅当只有一个密钥且其 ID 为 `0` 时，默认值为 `0` | 选择用于加密的密钥。存在多个密钥时，须显式选择当前密钥。所有已配置的密钥仍可用于解密。                                                              |
| `algorithm`      | 枚举     | `AES_128_CTR`                  | 加密算法。可选值：<br />- `AES_128_CTR` (16 字节密钥) <br />- `AES_192_CTR` (24 字节密钥) <br />- `AES_256_CTR` (32 字节密钥) |

磁盘配置示例：

```xml
<clickhouse>
    <storage_configuration>
        <disks>
            <disk_s3>
                <type>s3</type>
                <endpoint>https://s3.eu-west-1.amazonaws.com/example-bucket/data/</endpoint>
            </disk_s3>
            <disk_s3_encrypted>
                <type>encrypted</type>
                <disk>disk_s3</disk>
                <algorithm>AES_128_CTR</algorithm>
                <key_hex id="0">00112233445566778899aabbccddeeff</key_hex>
                <key_hex id="1">ffeeddccbbaa99887766554433221100</key_hex>
                <current_key_id>1</current_key_id>
            </disk_s3_encrypted>
        </disks>
    </storage_configuration>
</clickhouse>
```

### 使用本地缓存 {#using-local-cache}

`cache` 磁盘封装对象存储磁盘 (如 S3、Azure 或 `web`) ，并将已缓存的数据存储在本地文件系统中。它不能封装普通的 `local` 磁盘或 `encrypted` 包装器。请先定义底层磁盘，再定义缓存磁盘。

当前版本的推荐配置：

```xml
<clickhouse>
    <storage_configuration>
        <disks>
            <s3>
                <type>s3</type>
                <endpoint>https://s3.eu-west-1.amazonaws.com/example-bucket/data/</endpoint>
                <use_environment_credentials>1</use_environment_credentials>
            </s3>
            <cache>
                <type>cache</type>
                <disk>s3</disk>
                <path>s3_cache/</path>
                <max_size>10Gi</max_size>
            </cache>
        </disks>
        <policies>
            <s3_cache>
                <volumes>
                    <main>
                        <disk>cache</disk>
                    </main>
                </volumes>
            </s3_cache>
        </policies>
    </storage_configuration>
</clickhouse>
```

仅适用于 `22.3`–`22.7` 版本的旧版配置。请勿在当前配置中使用这些 `data_cache_*` 键；请改用上文所示的独立 `cache` 磁盘：

```xml
<clickhouse>
    <storage_configuration>
        <disks>
            <s3>
                <type>s3</type>
                <endpoint>https://s3.eu-west-1.amazonaws.com/example-bucket/data/</endpoint>
                <use_environment_credentials>1</use_environment_credentials>
                <data_cache_enabled>1</data_cache_enabled>
                <data_cache_max_size>10737418240</data_cache_max_size>
            </s3>
        </disks>
        <policies>
            <s3_cache>
                <volumes>
                    <main>
                        <disk>s3</disk>
                    </main>
                </volumes>
            </s3_cache>
        </policies>
    </storage_configuration>
</clickhouse>
```

File Cache **磁盘配置设置** (常用设置)：

这些设置应在磁盘配置部分中定义。下表仅列出缓存磁盘的常用配置项，并未涵盖配置中可接受的所有键。运行时的值及完整的设置列表请参见 [`system.filesystem_cache_settings`](/zh/reference/system-tables/filesystem_cache_settings)。

| 参数                                          | Type    | Default    | Description                                                                                                                                                                                                                                                                                                                      |
| ------------------------------------------- | ------- | ---------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `path`                                      | String  | *          | **必填**。缓存目录。相对路径以 `filesystem_caches_path` 为基准解析；若未设置该参数，则以 `<path>/caches/` 为基准解析。如果已配置 `filesystem_caches_path`，绝对路径也必须位于该目录内。                                                                                                                                                                                                 |
| `max_size`                                  | Size    | -          | 缓存的最大大小，单位可以是字节或可读格式 (例如 `10Gi`) 。**除非**已设置 `max_size_ratio_to_total_space`，**否则必填**；两者不能同时设置。达到限制时，文件会按 `cache_policy` 指定的策略 (默认为 SLRU) 被淘汰。支持 `ki`、`Mi`、`Gi` 格式 (自 v22.10 起) 。                                                                                                                                                 |
| `max_size_ratio_to_total_space`             | Double  | *          | `max_size` 的替代项：以磁盘总空间的占比来指定缓存大小，取值范围为 `(0, 1]`。**除非**已设置 `max_size`，**否则必填**。不能与 `max_size` 同时指定。                                                                                                                                                                                                                               |
| `cache_policy`                              | 枚举      | `SLRU`     | 缓存淘汰策略。可选值：`LRU`、`SLRU` (默认) 、`SLRU_OVERCOMMIT`、`LRU_OVERCOMMIT`。overcommit 策略要求构建版本支持分布式缓存，且不能与 `use_split_cache` 同时使用 (以上两种情况均会导致启动失败) 。                                                                                                                                                                                       |
| `slru_size_ratio`                           | Double  | `0.6`      | 适用于 `SLRU` / `SLRU_OVERCOMMIT`，表示受保护缓存与试用缓存的比例。                                                                                                                                                                                                                                                                                  |
| `reserve_granularity`                       | Size    | `4Mi`      | 为下载 File 段预留空间时，至少预先预留该字节数 (不超过 File 段大小) 。设为 `0` 时仅预留实际请求的大小。                                                                                                                                                                                                                                                                   |
| `cache_on_write_operations`                 | 布尔值     | `false`    | 为 `INSERT` 查询和后台合并启用写穿缓存。还需在写入操作使用的设置中配置 `enable_filesystem_cache_on_write_operations=true`。                                                                                                                                                                                                                                     |
| `cache_hits_threshold`                      | 整数      | `0`        | 已弃用；无作用。                                                                                                                                                                                                                                                                                                                         |
| `enable_bypass_cache_with_threshold`        | 布尔值     | `false`    | 对较大的读取范围跳过缓存。                                                                                                                                                                                                                                                                                                                    |
| `bypass_cache_threshold`                    | 大小      | `256Mi`    | 触发绕过缓存的读取范围大小 (需要 `enable_bypass_cache_with_threshold`) 。                                                                                                                                                                                                                                                                        |
| `max_file_segment_size`                     | Size    | `32Mi`     | 单个缓存文件段的最大大小，单位可以是字节或可读格式。对于 `SLRU` / `SLRU_OVERCOMMIT`，该值不得超过每个 SLRU 队列的大小，即 `max_size * min(slru_size_ratio, 1 - slru_size_ratio)` (启用 `use_split_cache` 时，按每个部分分别计算)；设置更大的值会被拒绝。                                                                                                                                              |
| `boundary_alignment`                        | Size    | `4Mi`      | 缓存中 File 段边界的对齐大小。不得超过 `max_file_segment_size` (若设置更大的值，启动时会报错) 。                                                                                                                                                                                                                                                                |
| `max_elements`                              | Integer | `10000000` | 缓存文件的最大数量。                                                                                                                                                                                                                                                                                                                       |
| `load_metadata_threads`                     | Integer | `16`       | 启动时用于加载缓存元数据的线程数。                                                                                                                                                                                                                                                                                                                |
| `background_cleanup_threads`                | UInt64  | `8`        | 后台清理线程的最大数量。清理操作会移除所有已无 File 段的键：先从缓存元数据中移除该键，并删除其在磁盘上的目录及其中未被缓存记录的所有文件；然后，如果键前缀目录和用户目录已变为空目录，也将其删除。此外，还会删除服务器启动时发现的空键目录。始终有一个线程运行；其他线程在清理任务积压时启动，待任务全部处理完毕后停止。                                                                                                                                                                  |
| `background_cleanup_elements_per_thread`    | UInt64  | `1000`     | 当等待清理的键数量达到此值与当前运行的清理线程数的乘积时，会再启动一个清理线程。                                                                                                                                                                                                                                                                                         |
| `background_download_threads`               | UInt64  | `5`        | 用于在后台下载 File 段的线程数。设为 `0` 时禁用后台下载。                                                                                                                                                                                                                                                                                               |
| `background_download_queue_size_limit`      | UInt64  | `5000`     | 后台下载队列中等待分段的最大数量。`0` 表示不限制 (而非禁用队列) 。只有当 `background_download_threads` 为 `0` 时，才会禁用后台下载。                                                                                                                                                                                                                                         |
| `background_download_max_file_segment_size` | Size    | `4Mi`      | 后台预取分段的范围阈值，会按对齐大小取整。下载大小会向上取整到 `boundary_alignment`，因此并非硬性上限 (例如，设为 `1Mi` 而 `boundary_alignment` 为 `4Mi` 时，仍会下载 `4Mi`) 。                                                                                                                                                                                                        |
| `load_metadata_asynchronously`              | Boolean | `false`    | 在服务器启动时异步加载缓存元数据。                                                                                                                                                                                                                                                                                                                |
| `use_real_disk_size`                        | Boolean | `false`    | 按文件系统块对齐的单位 (而非预留的字节数) 统计缓存预留量。该值近似反映预留在磁盘上的实际占用，但并非精确的已分配大小；它会影响 `system.filesystem_cache_settings` 中该缓存的 `current_size`。进程级的 `FilesystemCacheSize` 指标以及与淘汰大小相关的 profile events 是所有缓存的汇总值，因此只有当所有缓存均使用相同模式时，它们才能一致地反映预留占用。`system.filesystem_cache` 中每个分段的 `size` 仍为逻辑范围大小；如需查看部分写入的分段中已写入的字节数，请使用 `downloaded_size`。更改此设置需要重启。 |
| `use_split_cache`                           | Boolean | `false`    | 将文件拆分为 system/data 两类。不支持与 `SLRU_OVERCOMMIT` 或 `LRU_OVERCOMMIT` 同时使用。                                                                                                                                                                                                                                                            |
| `split_cache_ratio`                         | Double  | `0.1`      | split&#95;cache 中 system 部分占缓存总大小的比例。                                                                                                                                                                                                                                                                                            |

> **注意**：Size 值支持 `ki`、`Mi`、`Gi` 等单位 (例如 `10Gi`) 。

## File Cache 查询/profile 设置 {#file-cache-query-profile-settings}

| Setting                                                       | 类型    | Default                 | 描述                                       |
| ------------------------------------------------------------- | ------- | ----------------------- | ------------------------------------------------- |
| `enable_filesystem_cache`                                     | Boolean | `true`                  | 按查询启用/禁用缓存，即使使用的是 `cache` 磁盘类型也是如此。               |
| `read_from_filesystem_cache_if_exists_otherwise_bypass_cache` | Boolean | `false`                 | 启用后，仅当数据已存在于缓存中时才使用缓存；新数据不会被缓存。                   |
| `enable_filesystem_cache_on_write_operations`                 | Boolean | `false` (Cloud: `true`) | 启用写穿缓存。要求在缓存配置中启用 `cache_on_write_operations`。    |
| `enable_filesystem_cache_log`                                 | Boolean | `false`                 | 启用详细的缓存使用日志，并将其写入 `system.filesystem_cache_log`。  |
| `filesystem_cache_allow_background_download`                  | Boolean | `true`                  | 允许在后台完成部分已下载分段的剩余下载。禁用后，当前查询/session 的下载会保持在前台执行。 |

<Warning>
  缓存配置设置和缓存查询设置对应的是最新版本的 ClickHouse，
  较早版本可能不支持其中某些功能。
</Warning>

#### 缓存相关系统表 {#cache-system-tables-file-cache}

| Table Name                    | Description        | Requirements                            |
| ----------------------------- | ------------------ | --------------------------------------- |
| `system.filesystem_cache`     | 显示文件系统缓存的当前状态。     | 无                                       |
| `system.filesystem_cache_log` | 提供每个查询的详细缓存使用统计信息。 | 需要 `enable_filesystem_cache_log = true` |

#### 缓存命令 {#cache-commands-file-cache}

##### 清除文件系统缓存 {#system-clear-filesystem-cache-on-cluster}

使用 [`SYSTEM CLEAR FILESYSTEM CACHE`](/zh/reference/statements/system#drop-filesystem-cache) 可驱逐可释放的缓存条目。要清除指定缓存，请使用 `SYSTEM CLEAR FILESYSTEM CACHE 'cache'`。省略缓存名称可清除所有缓存；两种写法后均可加上 `ON CLUSTER cluster_name`。

##### `SHOW FILESYSTEM CACHES` {#show-filesystem-caches}

显示服务端上已配置的文件系统缓存列表。
(对于小于或等于 `22.8` 的版本，该命令名为 `SHOW CACHES`)

```sql title="Query"
SHOW FILESYSTEM CACHES
```

```text title="Response"
┌─Caches────┐
│ cache     │
└───────────┘
```

##### `DESCRIBE FILESYSTEM CACHE '<cache_name>'` {#describe-filesystem-cache}

显示指定缓存的配置及一些常规统计信息。
缓存名称可通过 `SHOW FILESYSTEM CACHES` 命令获取。 (在小于或等于 `22.8` 的版本中，
该命令名为 `DESCRIBE CACHE`)

```sql title="Query"
DESCRIBE FILESYSTEM CACHE 'cache'
```

旧版服务端的示例输出；具体的列和值取决于版本和缓存配置。

```text title="Response"
┌────max_size─┬─max_elements─┬─max_file_segment_size─┬─boundary_alignment─┬─cache_on_write_operations─┬─cache_hits_threshold─┬─current_size─┬─current_elements─┬─path───────┬─background_download_threads─┬─enable_bypass_cache_with_threshold─┐
│ 10000000000 │      1048576 │             104857600 │            4194304 │                         1 │                    0 │         3276 │               54 │ /s3_cache/ │                           2 │                                  0 │
└─────────────┴──────────────┴───────────────────────┴────────────────────┴───────────────────────────┴──────────────────────┴──────────────┴──────────────────┴────────────┴─────────────────────────────┴────────────────────────────────────┘
```

| 缓存当前状态指标                  | 缓存异步指标                 | 缓存 profile events                                                                         |
| ------------------------- | ---------------------- | ----------------------------------------------------------------------------------------- |
| `FilesystemCacheSize`     | `FilesystemCacheBytes` | `CachedReadBufferReadFromSourceBytes`, `CachedReadBufferReadFromCacheBytes`               |
| `FilesystemCacheElements` | `FilesystemCacheFiles` | `CachedReadBufferReadFromSourceMicroseconds`, `CachedReadBufferReadFromCacheMicroseconds` |
|                           |                        | `CachedReadBufferCacheWriteBytes`, `CachedReadBufferCacheWriteMicroseconds`               |
|                           |                        | `CachedWriteBufferCacheWriteBytes`, `CachedWriteBufferCacheWriteMicroseconds`             |

### 使用静态 Web 存储 (只读) {#web-storage}

这是一个只读磁盘。其数据只能读取，不能修改。新表
通过 `ATTACH TABLE` 查询加载到该磁盘 (见下方示例) 。本地磁盘
实际上不会被使用，每个 `SELECT` 查询都会触发一次 `http` 请求，以
拉取所需数据。对表数据进行任何修改都会导致
异常，也就是说，不允许执行以下类型的查询：[`CREATE TABLE`](/zh/reference/statements/create/table)、
[`ALTER TABLE`](/zh/reference/statements/alter/index)、[`RENAME TABLE`](/zh/reference/statements/rename#rename-table)
和 [`TRUNCATE TABLE`](/zh/reference/statements/truncate)。
Web 存储可用于只读场景。一个示例用途是托管
示例数据，或用于迁移数据。有一个工具 `clickhouse-static-files-uploader`，
它会为指定表准备一个数据目录 (`SELECT data_paths FROM system.tables WHERE name = 'table_name'`) 。
对于所需的每个表，都会生成一个文件目录。这些文件可以上传
到例如提供静态文件的 Web 服务器。完成这些准备后，
你可以通过 `DiskWeb` 将该表加载到任何 ClickHouse server 中。

在此示例配置中：

* 磁盘类型为 `web`
* 数据托管在 `http://nginx:80/test1/`
* 使用了本地存储上的缓存

```xml
<clickhouse>
    <storage_configuration>
        <disks>
            <web>
                <type>web</type>
                <endpoint>http://nginx:80/test1/</endpoint>
            </web>
            <cached_web>
                <type>cache</type>
                <disk>web</disk>
                <path>cached_web_cache/</path>
                <max_size>100000000</max_size>
            </cached_web>
        </disks>
        <policies>
            <web>
                <volumes>
                    <main>
                        <disk>web</disk>
                    </main>
                </volumes>
            </web>
            <cached_web>
                <volumes>
                    <main>
                        <disk>cached_web</disk>
                    </main>
                </volumes>
            </cached_web>
        </policies>
    </storage_configuration>
</clickhouse>
```

<Tip>
  如果某个 Web 数据集预计不会经常使用，也可以在查询中临时配置存储；请参见[动态配置](#dynamic-configuration)，这样就无需编辑配置文件。

  GitHub 上托管了一个[演示数据集](https://github.com/ClickHouse/web-tables-demo)。如需为 Web 存储准备自己的表，请参阅工具 [clickhouse-static-files-uploader](/zh/concepts/features/tools-and-utilities/static-files-disk-uploader)
</Tip>

在这个 `ATTACH TABLE` 查询中，提供的 `UUID` 与数据目录名称一致，而端点是 GitHub 原始内容的 URL。

```sql highlight={1,20-23}
ATTACH TABLE uk_price_paid UUID 'cf712b4f-2ca8-435c-ac23-c4393efe52f7'
(
    price UInt32,
    date Date,
    postcode1 LowCardinality(String),
    postcode2 LowCardinality(String),
    type Enum8('other' = 0, 'terraced' = 1, 'semi-detached' = 2, 'detached' = 3, 'flat' = 4),
    is_new UInt8,
    duration Enum8('unknown' = 0, 'freehold' = 1, 'leasehold' = 2),
    addr1 String,
    addr2 String,
    street LowCardinality(String),
    locality LowCardinality(String),
    town LowCardinality(String),
    district LowCardinality(String),
    county LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (postcode1, postcode2, addr1, addr2)
  SETTINGS disk = disk(
      type=web,
      endpoint='https://raw.githubusercontent.com/ClickHouse/web-tables-demo/main/web/'
      );
```

这里有一个现成的测试用例。你需要将此配置添加到 config 中：

```xml
<clickhouse>
    <storage_configuration>
        <disks>
            <web>
                <type>web</type>
                <endpoint>https://clickhouse-datasets.s3.yandex.net/disk-with-static-files-tests/test-hits/</endpoint>
            </web>
        </disks>
        <policies>
            <web>
                <volumes>
                    <main>
                        <disk>web</disk>
                    </main>
                </volumes>
            </web>
        </policies>
    </storage_configuration>
</clickhouse>
```

然后执行此查询：

```sql
ATTACH TABLE test_hits UUID '1ae36516-d62d-4218-9ae3-6516d62da218'
(
    WatchID UInt64,
    JavaEnable UInt8,
    Title String,
    GoodEvent Int16,
    EventTime DateTime,
    EventDate Date,
    CounterID UInt32,
    ClientIP UInt32,
    ClientIP6 FixedString(16),
    RegionID UInt32,
    UserID UInt64,
    CounterClass Int8,
    OS UInt8,
    UserAgent UInt8,
    URL String,
    Referer String,
    URLDomain String,
    RefererDomain String,
    Refresh UInt8,
    IsRobot UInt8,
    RefererCategories Array(UInt16),
    URLCategories Array(UInt16),
    URLRegions Array(UInt32),
    RefererRegions Array(UInt32),
    ResolutionWidth UInt16,
    ResolutionHeight UInt16,
    ResolutionDepth UInt8,
    FlashMajor UInt8,
    FlashMinor UInt8,
    FlashMinor2 String,
    NetMajor UInt8,
    NetMinor UInt8,
    UserAgentMajor UInt16,
    UserAgentMinor FixedString(2),
    CookieEnable UInt8,
    JavascriptEnable UInt8,
    IsMobile UInt8,
    MobilePhone UInt8,
    MobilePhoneModel String,
    Params String,
    IPNetworkID UInt32,
    TraficSourceID Int8,
    SearchEngineID UInt16,
    SearchPhrase String,
    AdvEngineID UInt8,
    IsArtifical UInt8,
    WindowClientWidth UInt16,
    WindowClientHeight UInt16,
    ClientTimeZone Int16,
    ClientEventTime DateTime,
    SilverlightVersion1 UInt8,
    SilverlightVersion2 UInt8,
    SilverlightVersion3 UInt32,
    SilverlightVersion4 UInt16,
    PageCharset String,
    CodeVersion UInt32,
    IsLink UInt8,
    IsDownload UInt8,
    IsNotBounce UInt8,
    FUniqID UInt64,
    HID UInt32,
    IsOldCounter UInt8,
    IsEvent UInt8,
    IsParameter UInt8,
    DontCountHits UInt8,
    WithHash UInt8,
    HitColor FixedString(1),
    UTCEventTime DateTime,
    Age UInt8,
    Sex UInt8,
    Income UInt8,
    Interests UInt16,
    Robotness UInt8,
    GeneralInterests Array(UInt16),
    RemoteIP UInt32,
    RemoteIP6 FixedString(16),
    WindowName Int32,
    OpenerName Int32,
    HistoryLength Int16,
    BrowserLanguage FixedString(2),
    BrowserCountry FixedString(2),
    SocialNetwork String,
    SocialAction String,
    HTTPError UInt16,
    SendTiming Int32,
    DNSTiming Int32,
    ConnectTiming Int32,
    ResponseStartTiming Int32,
    ResponseEndTiming Int32,
    FetchTiming Int32,
    RedirectTiming Int32,
    DOMInteractiveTiming Int32,
    DOMContentLoadedTiming Int32,
    DOMCompleteTiming Int32,
    LoadEventStartTiming Int32,
    LoadEventEndTiming Int32,
    NSToDOMContentLoadedTiming Int32,
    FirstPaintTiming Int32,
    RedirectCount Int8,
    SocialSourceNetworkID UInt8,
    SocialSourcePage String,
    ParamPrice Int64,
    ParamOrderID String,
    ParamCurrency FixedString(3),
    ParamCurrencyID UInt16,
    GoalsReached Array(UInt32),
    OpenstatServiceName String,
    OpenstatCampaignID String,
    OpenstatAdID String,
    OpenstatSourceID String,
    UTMSource String,
    UTMMedium String,
    UTMCampaign String,
    UTMContent String,
    UTMTerm String,
    FromTag String,
    HasGCLID UInt8,
    RefererHash UInt64,
    URLHash UInt64,
    CLID UInt32,
    YCLID UInt64,
    ShareService String,
    ShareURL String,
    ShareTitle String,
    ParsedParams Nested(
        Key1 String,
        Key2 String,
        Key3 String,
        Key4 String,
        Key5 String,
        ValueDouble Float64),
    IslandID FixedString(16),
    RequestNum UInt32,
    RequestTry UInt8
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(EventDate)
ORDER BY (CounterID, EventDate, intHash32(UserID))
SAMPLE BY intHash32(UserID)
SETTINGS storage_policy='web';
```

#### 必需参数 {#static-web-storage-required-parameters}

| 参数         | 描述                              |
| ---------- | ------------------------------- |
| `type`     | `web`。否则不会创建该磁盘。                |
| `endpoint` | 已上传数据根目录的 HTTP(S) URL，以 `/` 结尾。 |

#### 可选参数 {#optional-parameters-web}

`web` 对象存储后端仅读取 `endpoint` 参数。没有其他特定于 Web 的可选参数；通用磁盘选项仍然适用。

有关连接或读取超时，请参阅 [`http_connection_timeout`](/zh/reference/settings/session-settings/http#http_connection_timeout) 和 [`http_receive_timeout`](/zh/reference/settings/session-settings/http#http_receive_timeout)。这些是查询或 profile 设置，而不是 `web` 磁盘配置中的键。查询之外的请求使用全局上下文设置。Web 数据读取器的连接和接收超时时间均至少为 20 秒；即使设置更小的值，也不会缩短这些数据读取超时时间。

要获取用于上传的文件，请运行：
`clickhouse static-files-disk-uploader --metadata-path <path> --output-dir <dir>` (可通过查询 `SELECT data_paths FROM system.tables WHERE name = 'table_name'` 找到 `--metadata-path`) 。

通过 `endpoint` 加载文件时，文件必须加载到 `<endpoint>/store/` 路径下，但配置中只能填写 `endpoint`。

如果服务端在启动表时，磁盘加载过程中 URL 无法访问，系统会捕获所有错误。在这种情况下如果出现错误，可以通过 `DETACH TABLE table_name` -&gt; `ATTACH TABLE table_name` 重新加载表 (使其重新可见) 。如果元数据在服务端启动时已成功加载，则表会立即可用。

使用 [`http_max_tries`](/zh/reference/settings/session-settings/http-max#http_max_tries) 限制 HTTP 读取尝试次数，包括首次尝试。使用 [`http_retry_initial_backoff_ms`](/zh/reference/settings/session-settings/http-retry#http_retry_initial_backoff_ms) 和 [`http_retry_max_backoff_ms`](/zh/reference/settings/session-settings/http-retry#http_retry_max_backoff_ms) 配置重试之间的初始延迟和最大延迟。

### 零拷贝复制 (尚不适用于生产环境) {#zero-copy}

可以在 `S3` 和 `HDFS` (不受支持) 磁盘上使用零拷贝复制，但不建议这样做。零拷贝复制是指：如果数据远程存储在多台机器上并且需要同步，则只复制元数据 (数据分区片段的路径) ，而不复制数据本身。

<Info>
  **零拷贝复制尚不适用于生产环境**

  在 ClickHouse 22.8 及更高版本中，零拷贝复制默认被禁用。不建议在生产环境中使用此功能。
</Info>