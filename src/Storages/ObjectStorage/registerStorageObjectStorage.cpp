#include <Core/FormatFactorySettings.h>
#include <Core/Settings.h>
#include <Databases/DataLake/DataLakeConstants.h>
#include <Databases/DataLake/DatabaseDataLake.h>
#include <Databases/DataLake/ICatalog.h>
#include <Databases/LoadingStrictnessLevel.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatFilterInfo.h>
#include <Formats/FormatParserSharedResources.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTCreateQuery.h>
#include <Storages/ObjectStorage/Azure/AzureSecretArguments.h>
#include <Storages/ObjectStorage/Azure/Configuration.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeConfiguration.h>
#include <Storages/ObjectStorage/HDFS/Configuration.h>
#include <Storages/ObjectStorage/S3/Configuration.h>
#include <Storages/ObjectStorage/S3/S3SecretArguments.h>
#include <Storages/ObjectStorage/SFTP/Configuration.h>
#if USE_AWS_S3 && USE_GOOGLE_CLOUD
#include <Storages/ObjectStorage/GCS/Configuration.h>
#endif
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/ObjectStorage/StorageObjectStorageSettings.h>
#include <Storages/ObjectStorage/StorageObjectStorageDefinitions.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Storages/StorageFactory.h>
#include <Poco/Logger.h>
#include <Disks/DiskType.h>
#include <string_view>

#include <algorithm>

#include "config.h"
#if CLICKHOUSE_CLOUD
#include <Interpreters/SharedSystemDatabase.h>
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
}

namespace Setting
{
    extern const SettingsBool write_full_path_in_iceberg_metadata;
    extern const SettingsBool enable_paimon_storage_engine;
    extern const SettingsBool enable_lance;
}

namespace DataLakeStorageSetting
{
    extern const DataLakeStorageSettingsString disk;
}

namespace
{

// LocalObjectStorage is only supported for Iceberg Datalake operations where Avro format is required. For regular file access, use FileStorage instead.
#if USE_AWS_S3 || USE_AZURE_BLOB_STORAGE || USE_HDFS || USE_AVRO || USE_SSH

bool hasClusterVariant(std::string_view engine_name)
{
    static constexpr std::string_view engines[] = {
        AzureClusterDefinition::non_clustered_storage_engine_name,
        S3ClusterDefinition::non_clustered_storage_engine_name,
        HDFSClusterDefinition::non_clustered_storage_engine_name,
        SFTPClusterDefinition::non_clustered_storage_engine_name,
        IcebergClusterDefinition::non_clustered_storage_engine_name,
        IcebergS3ClusterDefinition::non_clustered_storage_engine_name,
        IcebergAzureClusterDefinition::non_clustered_storage_engine_name,
        IcebergHDFSClusterDefinition::non_clustered_storage_engine_name,
        IcebergLocalClusterDefinition::non_clustered_storage_engine_name,
        DeltaLakeClusterDefinition::non_clustered_storage_engine_name,
        DeltaLakeS3ClusterDefinition::non_clustered_storage_engine_name,
        DeltaLakeAzureClusterDefinition::non_clustered_storage_engine_name,
        HudiClusterDefinition::non_clustered_storage_engine_name,
        PaimonClusterDefinition::non_clustered_storage_engine_name,
        PaimonS3ClusterDefinition::non_clustered_storage_engine_name,
        PaimonAzureClusterDefinition::non_clustered_storage_engine_name,
        PaimonHDFSClusterDefinition::non_clustered_storage_engine_name,
    };
    return std::ranges::find(engines, engine_name) != std::end(engines);
}

std::shared_ptr<StorageObjectStorage>
createStorageObjectStorage(const StorageFactory::Arguments & args, StorageObjectStorageConfigurationPtr configuration)
{
    const auto context = args.getLocalContext();
    configuration->is_replayed_definition = isReplayedTableDefinition(args.mode, args.query, context);
    configuration->may_keep_format_unresolved = configuration->is_replayed_definition && !isReplayedNewTableDefinition(args.query, context);
    configuration->belongs_to_table = true;
    StorageObjectStorageConfiguration::initialize(
        *configuration,
        args.engine_args,
        context,
        false,
        &args.table_id,
        args.mode,
        args.is_restore_from_backup);

    // Format settings come from the server's settings, as for `File` and `URL`, plus the SETTINGS clause. Not from the
    // session: the definition does not keep them, so the table would read differently once it is attached again, e.g.
    // on server startup.
    const auto global_context = args.getContext();
    std::optional<FormatSettings> format_settings;
    if (args.storage_def->settings)
    {
        SettingsChanges format_changes = args.storage_def->settings->changes;
        // `Settings` cannot check the valueless form of a data lake setting it does not have.
        if (configuration->isDataLakeConfiguration())
            std::erase_if(format_changes, [](const SettingChange & change)
                { return DataLakeStorageSettings::hasBuiltin(change.name) && !Settings::hasBuiltin(change.name); });

        Settings settings = global_context->getSettingsCopy();

        // Applying the changes validates the values, not the names.
        settings.applyChanges(format_changes);

        format_settings = getFormatSettings(global_context, settings);
    }
    else
    {
        format_settings = getFormatSettings(global_context);
    }

    ASTPtr partition_by;
    if (args.storage_def->partition_by)
        partition_by = args.storage_def->partition_by->clone();

    ASTPtr order_by;
    if (args.storage_def->order_by)
        order_by = args.storage_def->order_by->clone();

    ContextMutablePtr context_copy = Context::createCopy(args.getContext());
    Settings settings_copy = args.getLocalContext()->getSettingsCopy();
    context_copy->setSettings(settings_copy);

    /// The user-query credential restriction is NOT relaxed when loading from existing metadata: a table whose
    /// definition resolves to server-managed credentials (e.g. a named collection later re-bound to
    /// `use_environment_credentials = 1`, or a server `<s3>` `role_arn` added afterwards) must not silently
    /// regain the server identity on restart, since a user `CREATE`/`ATTACH` of the same definition would be
    /// refused. Flagging the load lets `getClient` downgrade such a table to an anonymous client (so the server
    /// still starts and the table is merely inaccessible) instead of escalating, controlled by the server
    /// setting `s3_load_table_anonymously_if_credentials_restricted`.
    configuration->is_loading_from_existing_metadata = isLoadingFromExistingMetadata(args.mode);

    /// Only a user-issued `CREATE` may apply the `file_like_engine_default_partition_strategy`
    /// default; ATTACH / startup / RESTORE / replicated-DDL replay must load pre-existing
    /// `{_partition_id}` tables as wildcard (see `initPartitionStrategy`).
    configuration->is_create_query = args.mode == LoadingStrictnessLevel::CREATE;

#if CLICKHOUSE_CLOUD
    /// The tables of the system log pipeline must never abort the startup when server-managed credentials are
    /// restricted. The catalog builds the current ones with the server credentials.
    if (SharedSystemDatabase::isPipelineTable(args.table_id))
        configuration->force_anonymous_load_fallback = true;
#endif

    auto storage = std::make_shared<StorageObjectStorage>(
        configuration,
        // We only want to perform write actions (e.g. create a container in Azure) when the table is being created,
        // and we want to avoid it when we load the table after a server restart.
        configuration->createObjectStorage(context, /* is_readonly */ args.mode != LoadingStrictnessLevel::CREATE, std::nullopt),
        context_copy, /// Use global context.
        args.table_id,
        args.columns,
        args.constraints,
        args.comment,
        format_settings,
        args.mode,
        configuration->getCatalog(context, args.table_id),
        args.query.if_not_exists,
        /* is_datalake_query*/ false,
        /* distributed_processing */ false,
        partition_by,
        order_by);

    if (configuration->isDataLakeConfiguration() && args.storage_def->settings)
    {
        auto metadata_snapshot = storage->getInMemoryMetadataPtr(context, false);
        auto metadata = *metadata_snapshot;
        metadata.setSettingsChanges(args.storage_def->settings->ptr());
        storage->setInMemoryMetadata(metadata);
    }

    if (hasClusterVariant(args.engine_name))
        storage->setHasClusterVariant();

    return storage;
}

#endif
}

#if USE_AZURE_BLOB_STORAGE
static void registerStorageAzure(StorageFactory & factory)
{
    factory.registerStorage(AzureDefinition::storage_engine_name, [](const StorageFactory::Arguments & args)
    {
        checkStorageSettingNames(args);
        auto configuration = std::make_shared<StorageAzureConfiguration>();
        return createStorageObjectStorage(args, configuration);
    },
    azureTableEngineSecretArguments(),
    {
        .supports_settings = true,
        .supports_sort_order = true, // for partition by
        .supports_schema_inference = true,
        .source_access_type = AccessTypeObjects::Source::AZURE,
        .named_collection_argument = true,
        .has_builtin_setting_fn = StorageObjectStorageSettings::hasBuiltin,
    },
    Documentation{
        .description = R"DOCS_MD(
This engine provides an integration with [Azure Blob Storage](https://azure.microsoft.com/en-us/products/storage/blobs) ecosystem.

## Create table {#create-table}

```sql
-- Account key
CREATE TABLE azure_blob_storage_table (name String, value UInt32)
    ENGINE = AzureBlobStorage(connection_string|storage_account_url, container_name, blobpath, [account_name, account_key, format, compression, partition_strategy, partition_columns_in_data_file])
    [PARTITION BY expr]
    [SETTINGS ...]

-- Workload identity (mutually exclusive with account_name / account_key)
CREATE TABLE azure_blob_storage_table (name String, value UInt32)
    ENGINE = AzureBlobStorage(storage_account_url, container_name, blobpath, extra_credentials(client_id=, tenant_id=) [, format, compression, partition_strategy, partition_columns_in_data_file])
    [PARTITION BY expr]
    [SETTINGS ...]
```

### Engine parameters {#engine-parameters}

- `endpoint` — AzureBlobStorage endpoint URL with container & prefix. Optionally can contain account_name if the authentication method used needs it. (`http://azurite1:{port}/[account_name]{container_name}/{data_prefix}`) or these parameters can be provided separately using storage_account_url, account_name & container. For specifying prefix, endpoint should be used.
- `endpoint_contains_account_name` - This flag is used to specify if endpoint contains account_name as it is only needed for certain authentication methods. (Default : true)
- `connection_string|storage_account_url` — connection_string includes account name & key ([Create connection string](https://learn.microsoft.com/en-us/azure/storage/common/storage-configure-connection-string?toc=%2Fazure%2Fstorage%2Fblobs%2Ftoc.json&bc=%2Fazure%2Fstorage%2Fblobs%2Fbreadcrumb%2Ftoc.json#configure-a-connection-string-for-an-azure-storage-account)) or you could also provide the storage account url here and account name & account key as separate parameters (see parameters account_name & account_key)
- `container_name` - Container name
- `blobpath` - file path. Supports following wildcards in readonly mode: `*`, `**`, `?`, `{abc,def}` and `{N..M}` where `N`, `M` — numbers, `'abc'`, `'def'` — strings.
- `account_name` - if storage_account_url is used, then account name can be specified here
- `account_key` - if storage_account_url is used, then account key can be specified here
- `format` — The [format](/reference/formats/index) of the file.
- `compression` — Supported values: `none`, `gzip/gz`, `deflate`, `brotli/br`, `xz/LZMA`, `zstd/zst`, `lz4`, `bz2`, `snappy`. By default, it will autodetect compression by file extension. (same as setting to `auto`). For `snappy`, the wire format is selected by the [snappy_mode](/reference/settings/session-settings/other#snappy_mode) setting (`basic` by default).
- `partition_strategy` – Options: `wildcard` or `hive`. `wildcard` requires a `{_partition_id}` in the path, which is replaced with the partition key. `hive` does not allow wildcards, assumes the path is the table root, and generates Hive-style partitioned directories with Snowflake IDs as filenames and the file format as the extension. Without an explicit strategy, a path with `{_partition_id}` uses `wildcard`. A path with another glob uses no partition strategy and ignores `PARTITION BY`. A path without a glob uses `hive` when `file_like_engine_default_partition_strategy` is `hive`; otherwise it uses no partition strategy.
- `partition_columns_in_data_file` - Only used with `hive` partition strategy. Tells ClickHouse whether to expect partition columns to be written in the data file. Defaults `false`.
- `extra_credentials` - Use `client_id` and `tenant_id` for Azure workload identity authentication. Mutually exclusive with `account_name` / `account_key`, and requires `storage_account_url` (not `connection_string`).

**Example**

Users can use the Azurite emulator for local Azure Storage development. Further details [here](https://learn.microsoft.com/en-us/azure/storage/common/storage-use-azurite?tabs=docker-hub%2Cblob-storage). If using a local instance of Azurite, users may need to substitute `http://localhost:10000` for `http://azurite1:10000` in the commands below, where we assume Azurite is available at host `azurite1`.

```sql
CREATE TABLE test_table (key UInt64, data String)
    ENGINE = AzureBlobStorage('DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://azurite1:10000/devstoreaccount1/;', 'testcontainer', 'test_table', 'CSV');

INSERT INTO test_table VALUES (1, 'a'), (2, 'b'), (3, 'c');

SELECT * FROM test_table;
```

```text
┌─key──┬─data──┐
│  1   │   a   │
│  2   │   b   │
│  3   │   c   │
└──────┴───────┘
```

## Virtual columns {#virtual-columns}

- `_path` — Path to the file. Type: `LowCardinality(String)`.
- `_file` — Name of the file. Type: `LowCardinality(String)`.
- `_size` — Size of the file in bytes. Type: `Nullable(UInt64)`. If the size is unknown, the value is `NULL`.
- `_time` — Last modified time of the file. Type: `Nullable(DateTime)`. If the time is unknown, the value is `NULL`.

## Authentication {#authentication}

Currently there are 3 ways to authenticate:
- `Managed Identity` - Can be used by providing an `endpoint`, `connection_string` or `storage_account_url`.
- `SAS Token` - Can be used by providing an `endpoint`, `connection_string` or `storage_account_url`. It is identified by presence of '?' in the url. See [azureBlobStorage](/reference/functions/table-functions/azureBlobStorage#using-shared-access-signatures-sas-sas-tokens) for examples.
- `Workload Identity` - Can be used by providing an `endpoint` or `storage_account_url`. If `use_workload_identity` parameter is set in config, ([workload identity](https://github.com/Azure/azure-sdk-for-cpp/tree/main/sdk/identity/azure-identity#authenticate-azure-hosted-applications)) is used for authentication.

## Blob metadata {#blob-metadata}

Since version 26.12, a [named collection](/concepts/features/configuration/server-config/named-collections) can carry user-defined metadata, which is attached to every blob that the `AzureBlobStorage` table engine and the `azureBlobStorage` table function write through it. Backups to Azure do not use it. Each key nested under `metadata` becomes a metadata entry on the blob:

```xml
<clickhouse>
    <named_collections>
        <azure_with_metadata>
            <storage_account_url>https://{account}.blob.core.windows.net</storage_account_url>
            <container>mycontainer</container>
            <blob_path>data.csv</blob_path>
            <metadata>
                <cluster_name>my_cluster</cluster_name>
                <shard_id>1</shard_id>
            </metadata>
        </azure_with_metadata>
    </named_collections>
</clickhouse>
```

Entries can also be added or overridden in the engine or table function arguments. If the collection already defines `metadata`, any `metadata.*` argument changes a stored key and requires the `SHOW NAMED COLLECTIONS SECRETS` privilege, as overrides of other stored keys do:

```sql
INSERT INTO TABLE FUNCTION azureBlobStorage(azure_with_metadata, `metadata.shard_id` = '2', structure = 'x UInt64') VALUES (1)
```

Metadata names must be valid C# identifiers: they start with a letter or an underscore and contain only letters, digits and underscores. Names are case-insensitive and are sent in lowercase, so two names that differ only by case are rejected. Values must be non-empty and contain only printable ASCII characters.

### Data cache {#data-cache}

`Azure` table engine supports data caching on local disk.
See filesystem cache configuration options and usage in this [section](/concepts/features/configuration/server-config/storing-data#using-local-cache).
Caching is made depending on the path and ETag of the storage object, so clickhouse will not read a stale cache version.

To enable caching use a setting `filesystem_cache_name = '<name>'` and `enable_filesystem_cache = 1`.

```sql
SELECT *
FROM azureBlobStorage('DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://azurite1:10000/devstoreaccount1/;', 'testcontainer', 'test_table', 'CSV')
SETTINGS filesystem_cache_name = 'cache_for_azure', enable_filesystem_cache = 1;
```

1. add the following section to clickhouse configuration file:

```xml
<clickhouse>
    <filesystem_caches>
        <cache_for_azure>
            <path>path to cache directory</path>
            <max_size>10Gi</max_size>
        </cache_for_azure>
    </filesystem_caches>
</clickhouse>
```

2. reuse cache configuration (and therefore cache storage) from clickhouse `storage_configuration` section, [described here](/concepts/features/configuration/server-config/storing-data#using-local-cache)

### PARTITION BY {#partition-by}

`PARTITION BY` — Optional. In most cases you don't need a partition key, and if it is needed you generally don't need a partition key more granular than by month. Partitioning is primarily a data management technique: each partition is written to separate files. With the `hive` partition strategy, a query that filters on a partition column reads only the files of the matching partitions. You should never use too granular partitioning. Don't partition your data by client identifiers or names.

With the `hive` partition strategy, the default set by `file_like_engine_default_partition_strategy`, the partition key must consist of table columns, for example `PARTITION BY (year, month)`. An expression such as `toYYYYMM(date_column)` requires the `wildcard` strategy, with `{_partition_id}` in the path. Tables that use the `wildcard` strategy can be written to but not read.

#### Partition strategy {#partition-strategy}

`wildcard`: Replaces the `{_partition_id}` wildcard in the file path with the actual partition key. Reading is not supported. It is selected by default when the path contains `{_partition_id}`.

When no `partition_strategy` is set, a path with another glob uses no partition strategy and ignores `PARTITION BY`. A path without a glob uses `hive` when `file_like_engine_default_partition_strategy` is `hive`; otherwise it uses no partition strategy. On load, a stored definition without `partition_strategy` and with a path without a glob uses no partition strategy, as tables created before version 26.6 did, when only such a version could have created it, for example when its partition key is a `Nullable` column. Otherwise it uses `hive`.

`hive` implements hive style partitioning for reads & writes. Reading is implemented using a recursive glob pattern that skips hidden paths (segments starting with `_` or `.`, e.g. `_temporary/`, `.spark-staging-<id>/`, `_SUCCESS`), following the Hive ecosystem convention. Writing generates files using the following format: `<prefix>/<key1=val1/key2=val2...>/<snowflakeid>.<toLower(file_format)>`.

Note: When using `hive` partition strategy, the `use_hive_partitioning` setting has no effect.

Example of `hive` partition strategy:

```sql
create table azure_table (year UInt16, country String, counter UInt8) ENGINE=AzureBlobStorage(account_name='devstoreaccount1', account_key='Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==', storage_account_url = 'http://localhost:30000/devstoreaccount1', container='cont', blob_path='hive_partitioned', format='Parquet', compression='auto', partition_strategy='hive') PARTITION BY (year, country);

insert into azure_table values (2020, 'Russia', 1), (2021, 'Brazil', 2);

select _path, * from azure_table;
```

```text
┌─_path──────────────────────────────────────────────────────────────────────┬─year─┬─country─┬─counter─┐
│ cont/hive_partitioned/year=2020/country=Russia/7351305360873664512.parquet │ 2020 │ Russia  │       1 │
│ cont/hive_partitioned/year=2021/country=Brazil/7351305360894636032.parquet │ 2021 │ Brazil  │       2 │
└────────────────────────────────────────────────────────────────────────────┴──────┴─────────┴─────────┘
```

## See also {#see-also}

[Azure Blob Storage Table Function](/reference/functions/table-functions/azureBlobStorage)
)DOCS_MD",
        .syntax = "ENGINE = AzureBlobStorage(connection_string | storage_account_url, container_name, blobpath, "
            "[account_name, account_key,] format [, compression])\n"
            "ENGINE = AzureBlobStorage(storage_account_url, container_name, blobpath, "
            "extra_credentials(client_id=, tenant_id=), format [, compression])",
        .related = {"S3", "HDFS"}});
}
#endif

#if USE_AWS_S3
static void registerStorageS3Impl(const String & name, StorageFactory & factory)
{
    /// The full embedded documentation below describes the Amazon `S3` engine. This same implementation
    /// is also registered under the S3-compatible `COSN`, `OSS`, and `GCS` engine names; give those a
    /// concise provider-specific description instead of the S3-specific page.
    String description;
    if (name == S3Definition::storage_engine_name)
    {
        description = R"DOCS_MD(
This engine provides integration with the [Amazon S3](https://aws.amazon.com/s3/) ecosystem. This engine is similar to the [HDFS](/reference/engines/table-engines/integrations/hdfs) engine, but provides S3-specific features.

## Example {#example}

```sql
CREATE TABLE s3_engine_table (name String, value UInt32)
    ENGINE=S3('https://clickhouse-public-datasets.s3.amazonaws.com/my-test-bucket-768/test-data.csv.gz', 'CSV', 'gzip')
    SETTINGS input_format_with_names_use_header = 0;

INSERT INTO s3_engine_table VALUES ('one', 1), ('two', 2), ('three', 3);

SELECT * FROM s3_engine_table LIMIT 2;
```

```text
┌─name─┬─value─┐
│ one  │     1 │
│ two  │     2 │
└──────┴───────┘
```

## Create a table {#creating-a-table}

```sql
CREATE TABLE s3_engine_table (name String, value UInt32)
    ENGINE = S3(path [, NOSIGN | aws_access_key_id, aws_secret_access_key,] format, [compression], [partition_strategy], [partition_columns_in_data_file], [extra_credentials])
    [PARTITION BY expr]
    [SETTINGS ...]
```

### Engine parameters {#parameters}

- `path` — Bucket url with path to file. Supports following wildcards in readonly mode: `*`, `**`, `?`, `{abc,def}` and `{N..M}` where `N`, `M` — numbers, `'abc'`, `'def'` — strings. For more information see [below](#wildcards-in-path).
- `NOSIGN` - If this keyword is provided in place of credentials, all the requests will not be signed.
- `format` — The [format](/reference/formats/index#formats-overview) of the file.
- `aws_access_key_id`, `aws_secret_access_key` - Long-term credentials for the [AWS](https://aws.amazon.com/) account user.  You can use these to authenticate your requests. Parameter is optional. If credentials are not specified, they are used from the configuration file. For more information see [Using S3 for Data Storage](/reference/engines/table-engines/mergetree-family/mergetree#table_engine-mergetree-s3).
- `compression` — Compression type. Supported values: `none`, `gzip/gz`, `deflate`, `brotli/br`, `xz/LZMA`, `zstd/zst`, `lz4`, `bz2`, `snappy`. Parameter is optional. By default, it will auto-detect compression by file extension. For `snappy`, the wire format is selected by the [snappy_mode](/reference/settings/session-settings/other#snappy_mode) setting (`basic` by default).
- `partition_strategy` – Options: `wildcard` or `hive`. `wildcard` requires a `{_partition_id}` in the path, which is replaced with the partition key. `hive` does not allow wildcards, assumes the path is the table root, and generates Hive-style partitioned directories with Snowflake IDs as filenames and the file format as the extension. Without an explicit strategy, a path with `{_partition_id}` uses `wildcard`. A path with another glob uses no partition strategy and ignores `PARTITION BY`. A path without a glob uses `hive` when `file_like_engine_default_partition_strategy` is `hive`; otherwise it uses no partition strategy.
- `partition_columns_in_data_file` - Only used with `hive` partition strategy. Tells ClickHouse whether to expect partition columns to be written in the data file. Defaults `false`.
- `storage_class_name` - Options: `STANDARD`, `REDUCED_REDUNDANCY`, `STANDARD_IA`, `ONEZONE_IA`, `INTELLIGENT_TIERING`, `GLACIER_IR`, `EXPRESS_ONEZONE`. Only S3 storage classes that allow immediate retrieval are supported (archival classes such as `GLACIER` and `DEEP_ARCHIVE` are not). Allows to specify [AWS S3 Intelligent Tiering](https://aws.amazon.com/s3/storage-classes/intelligent-tiering/).
- `upload_checksum_algorithm` - Optional. Checksum algorithm for uploads: `MD5` (sent as `Content-MD5`), `CRC32` or `SHA256` (sent as `x-amz-checksum-*`). Empty uses `Content-MD5`, or `CRC32` for S3Express buckets. Ignored for GCS.
- `delete_checksum_algorithm` - Optional. Checksum algorithm for batch `DeleteObjects` requests: `MD5` (sent as `Content-MD5`), `CRC32` or `SHA256`. Empty uses `MD5`, `CRC32` for S3Express buckets, or `SHA256` when `MD5` is unavailable (FIPS mode) or rejected by the server. Ignored for GCS.
- `extra_credentials` - Optional. Used to pass a `role_arn` for role-based access in ClickHouse Cloud. See [Secure S3](/products/cloud/guides/data-sources/accessing-s3-data-securely) for configuration steps.

### Data cache {#data-cache}

`S3` table engine supports data caching on local disk.
See filesystem cache configuration options and usage in this [section](/concepts/features/configuration/server-config/storing-data#using-local-cache).
Caching is made depending on the path and ETag of the storage object, so clickhouse will not read a stale cache version.

To enable caching use a setting `filesystem_cache_name = '<name>'` and `enable_filesystem_cache = 1`.

```sql
SELECT *
FROM s3('http://minio:10000/clickhouse//test_3.csv', 'minioadmin', 'minioadminpassword', 'CSV')
SETTINGS filesystem_cache_name = 'cache_for_s3', enable_filesystem_cache = 1;
```

There are two ways to define cache in configuration file.

1. add the following section to clickhouse configuration file:

```xml
<clickhouse>
    <filesystem_caches>
        <cache_for_s3>
            <path>path to cache directory</path>
            <max_size>10Gi</max_size>
        </cache_for_s3>
    </filesystem_caches>
</clickhouse>
```

2. reuse cache configuration (and therefore cache storage) from clickhouse `storage_configuration` section, [described here](/concepts/features/configuration/server-config/storing-data#using-local-cache)

### PARTITION BY {#partition-by}

`PARTITION BY` — Optional. In most cases you don't need a partition key, and if it is needed you generally don't need a partition key more granular than by month. Partitioning is primarily a data management technique: each partition is written to separate files. With the `hive` partition strategy, a query that filters on a partition column reads only the files of the matching partitions. You should never use too granular partitioning. Don't partition your data by client identifiers or names.

With the `hive` partition strategy, the default set by `file_like_engine_default_partition_strategy`, the partition key must consist of table columns, for example `PARTITION BY (year, month)`. An expression such as `toYYYYMM(date_column)` requires the `wildcard` strategy, with `{_partition_id}` in the path. Tables that use the `wildcard` strategy can be written to but not read.

#### Partition strategy {#partition-strategy}

`wildcard`: Replaces the `{_partition_id}` wildcard in the file path with the actual partition key. Reading is not supported. It is selected by default when the path contains `{_partition_id}`.

When no `partition_strategy` is set, a path with another glob uses no partition strategy and ignores `PARTITION BY`. A path without a glob uses `hive` when `file_like_engine_default_partition_strategy` is `hive`; otherwise it uses no partition strategy. On load, a stored definition without `partition_strategy` and with a path without a glob uses no partition strategy, as tables created before version 26.6 did, when only such a version could have created it, for example when its partition key is a `Nullable` column. Otherwise it uses `hive`.

`hive` implements hive style partitioning for reads & writes. Reading is implemented using a recursive glob pattern, it is equivalent to `SELECT * FROM s3('table_root/**.parquet')`, except that hidden paths (segments below the table root starting with `_` or `.`, e.g. `_temporary/`, `.spark-staging-<id>/`, `_SUCCESS`) are skipped, following the Hive ecosystem convention. For plain glob paths without a partition strategy, the same filtering is available via the `s3_skip_hidden_files` / `azure_skip_hidden_files` / `hdfs_skip_hidden_files` settings.
Writing generates files using the following format: `<prefix>/<key1=val1/key2=val2...>/<snowflakeid>.<toLower(file_format)>`.

Note: When using `hive` partition strategy, the `use_hive_partitioning` setting has no effect.

Example of `hive` partition strategy:

```sql
CREATE TABLE t_03363_parquet (year UInt16, country String, counter UInt8)
ENGINE = S3(s3_conn, filename = 't_03363_parquet', format = Parquet, partition_strategy='hive')
PARTITION BY (year, country);

INSERT INTO t_03363_parquet VALUES
    (2022, 'USA', 1),
    (2022, 'Canada', 2),
    (2023, 'USA', 3),
    (2023, 'Mexico', 4),
    (2024, 'France', 5),
    (2024, 'Germany', 6),
    (2024, 'Germany', 7),
    (1999, 'Brazil', 8),
    (2100, 'Japan', 9),
    (2024, 'CN', 10),
    (2025, '', 11);

select _path, * from t_03363_parquet;
```

```text
┌─_path──────────────────────────────────────────────────────────────────────┬─year─┬─country─┬─counter─┐
│ test/t_03363_parquet/year=2100/country=Japan/7329604473272971264.parquet   │ 2100 │ Japan   │       9 │
│ test/t_03363_parquet/year=2024/country=France/7329604473323302912.parquet  │ 2024 │ France  │       5 │
│ test/t_03363_parquet/year=2022/country=Canada/7329604473314914304.parquet  │ 2022 │ Canada  │       2 │
│ test/t_03363_parquet/year=1999/country=Brazil/7329604473289748480.parquet  │ 1999 │ Brazil  │       8 │
│ test/t_03363_parquet/year=2023/country=Mexico/7329604473293942784.parquet  │ 2023 │ Mexico  │       4 │
│ test/t_03363_parquet/year=2023/country=USA/7329604473319108608.parquet     │ 2023 │ USA     │       3 │
│ test/t_03363_parquet/year=2025/country=/7329604473327497216.parquet        │ 2025 │         │      11 │
│ test/t_03363_parquet/year=2024/country=CN/7329604473310720000.parquet      │ 2024 │ CN      │      10 │
│ test/t_03363_parquet/year=2022/country=USA/7329604473298137088.parquet     │ 2022 │ USA     │       1 │
│ test/t_03363_parquet/year=2024/country=Germany/7329604473306525696.parquet │ 2024 │ Germany │       6 │
│ test/t_03363_parquet/year=2024/country=Germany/7329604473306525696.parquet │ 2024 │ Germany │       7 │
└────────────────────────────────────────────────────────────────────────────┴──────┴─────────┴─────────┘
```

### Querying partitioned data {#querying-partitioned-data}

This example uses the [docker compose recipe](https://github.com/ClickHouse/examples/tree/5fdc6ff72f4e5137e23ea075c88d3f44b0202490/docker-compose-recipes/recipes/ch-and-minio-S3), which integrates ClickHouse and MinIO.  You should be able to reproduce the same queries using S3 by replacing the endpoint and authentication values.

Notice that the S3 endpoint in the `ENGINE` configuration uses the parameter token `{_partition_id}` as part of the S3 object (filename), and that the SELECT queries select against those resulting object names (e.g., `test_3.csv`).

<Note>
As shown in the example, querying from S3 tables that are partitioned is
not directly supported at this time, but can be accomplished by querying the individual partitions
using the S3 table function.

The primary use-case for writing
partitioned data in S3 is to enable transferring that data into another
ClickHouse system (for example, moving from on-prem systems to ClickHouse
Cloud).  Because ClickHouse datasets are often very large, and network
reliability is sometimes imperfect it makes sense to transfer datasets
in subsets, hence partitioned writes.
</Note>

#### Create the table {#create-the-table}
```sql highlight={8}
CREATE TABLE p
(
    `column1` UInt32,
    `column2` UInt32,
    `column3` UInt32
)
ENGINE = S3(
           'http://minio:10000/clickhouse//test_{_partition_id}.csv',
           'minioadmin',
           'minioadminpassword',
           'CSV',
           partition_strategy='wildcard')
PARTITION BY column3
```

#### Insert data {#insert-data}
```sql
INSERT INTO p VALUES (1, 2, 3), (3, 2, 1), (78, 43, 45)
```

#### Select from partition 3 {#select-from-partition-3}

<Tip>
This query uses the s3 table function
</Tip>

```sql
SELECT *
FROM s3('http://minio:10000/clickhouse//test_3.csv', 'minioadmin', 'minioadminpassword', 'CSV')
```
```response
┌─c1─┬─c2─┬─c3─┐
│  1 │  2 │  3 │
└────┴────┴────┘
```

#### Select from partition 1 {#select-from-partition-1}
```sql
SELECT *
FROM s3('http://minio:10000/clickhouse//test_1.csv', 'minioadmin', 'minioadminpassword', 'CSV')
```
```response
┌─c1─┬─c2─┬─c3─┐
│  3 │  2 │  1 │
└────┴────┴────┘
```

#### Select from partition 45 {#select-from-partition-45}
```sql
SELECT *
FROM s3('http://minio:10000/clickhouse//test_45.csv', 'minioadmin', 'minioadminpassword', 'CSV')
```
```response
┌─c1─┬─c2─┬─c3─┐
│ 78 │ 43 │ 45 │
└────┴────┴────┘
```

#### Limitation {#limitation}

You may naturally try to `Select * from p`, but as noted above, this query will fail; use the preceding query.

```sql
SELECT * FROM p
```
```response
Received exception from server (version 23.4.1):
Code: 48. DB::Exception: Received from localhost:9000. DB::Exception: Reading from a partitioned S3 storage is not implemented yet. (NOT_IMPLEMENTED)
```

## Insert data {#inserting-data}

Note that rows can only be inserted into new files. There are no merge cycles or file split operations. Once a file is written, subsequent inserts will fail. To avoid this you can use `s3_truncate_on_insert` and `s3_create_new_file_on_insert` settings. See more details [here](/integrations/connectors/data-ingestion/AWS/integrating-s3-with-clickhouse#inserting-data).

## Virtual columns {#virtual-columns}

- `_path` — Path to the file. Type: `LowCardinality(String)`.
- `_file` — Name of the file. Type: `LowCardinality(String)`.
- `_size` — Size of the file in bytes. Type: `Nullable(UInt64)`. If the size is unknown, the value is `NULL`.
- `_time` — Last modified time of the file. Type: `Nullable(DateTime)`. If the time is unknown, the value is `NULL`.
- `_etag` — ETag of the file. Type: `LowCardinality(String)`. If the etag is unknown, the value is `NULL`.
- `_tags` — Tags of the file. Type: `Map(String, String)`. If no tag exist, the value is an empty map `{}'.

For more information about virtual columns see [here](/reference/engines/table-engines/index#table_engines-virtual_columns).

## Implementation details {#implementation-details}

- Reads and writes can be parallel
- Not supported:
  - `ALTER` and `SELECT...SAMPLE` operations.
  - Indexes.
  - [Zero-copy](/concepts/features/configuration/server-config/storing-data#zero-copy) replication is possible, but not supported.

<Note title="Zero-copy replication is not ready for production">
Zero-copy replication is disabled by default in ClickHouse version 22.8 and higher.  This feature is not recommended for production use.
</Note>

## Wildcards in path {#wildcards-in-path}

`path` argument can specify multiple files using bash-like wildcards. For being processed file should exist and match to the whole path pattern. Listing of files is determined during `SELECT` (not at `CREATE` moment).

- `*` — Substitutes any number of any characters except `/` including empty string.
- `**` — Substitutes any number of any character include `/` including empty string.
- `?` — Substitutes any single character.
- `{some_string,another_string,yet_another_one}` — Substitutes any of strings `'some_string', 'another_string', 'yet_another_one'`. Each string can itself contain the `*` and `?` wildcards, so `{csv,csv.*}` matches both `.csv` and `.csv.gz`.
- `{N..M}` — Substitutes any number in range from N to M including both borders. N and M can have leading zeroes e.g. `000..078`.

Constructions with `{}` are similar to the [remote](/reference/functions/table-functions/remote) table function.

<Note>
If the listing of files contains number ranges with leading zeros, use the construction with braces for each digit separately or use `?`.
</Note>

**Example with wildcards 1**

Create table with files named `file-000.csv`, `file-001.csv`, ... , `file-999.csv`:

```sql
CREATE TABLE big_table (name String, value UInt32)
    ENGINE = S3('https://clickhouse-public-datasets.s3.amazonaws.com/my-bucket/my_folder/file-{000..999}.csv', 'CSV');
```

**Example with wildcards 2**

Suppose we have several files in CSV format with the following URIs on S3:

- 'https://clickhouse-public-datasets.s3.amazonaws.com/my-bucket/some_folder/some_file_1.csv'
- 'https://clickhouse-public-datasets.s3.amazonaws.com/my-bucket/some_folder/some_file_2.csv'
- 'https://clickhouse-public-datasets.s3.amazonaws.com/my-bucket/some_folder/some_file_3.csv'
- 'https://clickhouse-public-datasets.s3.amazonaws.com/my-bucket/another_folder/some_file_1.csv'
- 'https://clickhouse-public-datasets.s3.amazonaws.com/my-bucket/another_folder/some_file_2.csv'
- 'https://clickhouse-public-datasets.s3.amazonaws.com/my-bucket/another_folder/some_file_3.csv'

There are several ways to make a table consisting of all six files:

1. Specify the range of file postfixes:

```sql
CREATE TABLE table_with_range (name String, value UInt32)
    ENGINE = S3('https://clickhouse-public-datasets.s3.amazonaws.com/my-bucket/{some,another}_folder/some_file_{1..3}', 'CSV');
```

2. Take all files with `some_file_` prefix (there should be no extra files with such prefix in both folders):

```sql
CREATE TABLE table_with_question_mark (name String, value UInt32)
    ENGINE = S3('https://clickhouse-public-datasets.s3.amazonaws.com/my-bucket/{some,another}_folder/some_file_?', 'CSV');
```

3. Take all the files in both folders (all files should satisfy format and schema described in query):

```sql
CREATE TABLE table_with_asterisk (name String, value UInt32)
    ENGINE = S3('https://clickhouse-public-datasets.s3.amazonaws.com/my-bucket/{some,another}_folder/*', 'CSV');
```

## Resolving relative URLs {#resolving-relative-urls}

The [s3_base](/reference/settings/session-settings/s3#s3_base) setting allows using a relative URL in the `S3` engine. When `s3_base` is set and the path has no scheme, it is resolved against the base URL per [RFC 3986](https://datatracker.ietf.org/doc/html/rfc3986). For a full description of the resolution rules, see the [s3 table function docs](/reference/functions/table-functions/s3#resolving-relative-urls). The resolved URL is materialized into the stored table definition, so the table does not depend on the value of `s3_base` after creation.

```sql
SET s3_base = 'https://datasets-documentation.s3.eu-west-3.amazonaws.com/';
CREATE TABLE aapl_stock (Date Date, Open Float32, High Float32, Low Float32, Close Float32, Volume Float32, OpenInt Int32)
    ENGINE = S3('aapl_stock.csv', NOSIGN, 'CSVWithNames');
```

## Storage settings {#storage-settings}

- [s3_truncate_on_insert](/reference/settings/session-settings/s3#s3_truncate_on_insert) - allows to truncate file before insert into it. Disabled by default.
- [s3_create_new_file_on_insert](/reference/settings/session-settings/s3#s3_create_new_file_on_insert) - allows to create a new file on each insert if format has suffix. Disabled by default.
- [s3_skip_empty_files](/reference/settings/session-settings/s3#s3_skip_empty_files) - allows to skip empty files while reading. Enabled by default.
- [s3_base](/reference/settings/session-settings/s3#s3_base) - base URL for resolving relative URLs passed to the engine. Empty (disabled) by default.

## S3-related settings {#settings}

The following settings can be set before query execution or placed into configuration file.

- `s3_max_single_part_upload_size` — The maximum size of object to upload using singlepart upload to S3. Default value is `32Mb`.
- `s3_min_upload_part_size` — The minimum size of part to upload during multipart upload to [S3 Multipart upload](https://docs.aws.amazon.com/AmazonS3/latest/dev/uploadobjusingmpu.html). Default value is `16Mb`.
- `s3_max_redirects` — Max number of S3 redirects hops allowed. Default value is `10`.
- `s3_single_read_retries` — The maximum number of attempts during single read. Default value is `4`.
- `s3_max_put_rps` — Maximum PUT requests per second rate before throttling. Default value is `0` (unlimited).
- `s3_max_put_burst` — Max number of requests that can be issued simultaneously before hitting request per second limit. By default (`0` value) equals to `s3_max_put_rps`.
- `s3_max_get_rps` — Maximum GET requests per second rate before throttling. Default value is `0` (unlimited).
- `s3_max_get_burst` — Max number of requests that can be issued simultaneously before hitting request per second limit. By default (`0` value) equals to `s3_max_get_rps`.
- `s3_upload_part_size_multiply_factor` - Multiply `s3_min_upload_part_size` by this factor each time `s3_multiply_parts_count_threshold` parts were uploaded from a single write to S3. Default values is `2`.
- `s3_upload_part_size_multiply_parts_count_threshold` - Each time this number of parts was uploaded to S3, `s3_min_upload_part_size` is multiplied by `s3_upload_part_size_multiply_factor`. Default value is `500`.
- `s3_max_inflight_parts_for_one_file` - Limits the number of put requests that can be run concurrently for one object. Its number should be limited. The value `0` means unlimited. Default value is `20`. Each in-flight part has a buffer with size `s3_min_upload_part_size` for the first `s3_upload_part_size_multiply_factor` parts and more when file is big enough, see `upload_part_size_multiply_factor`. With default settings one uploaded file consumes not more than `320Mb` for a file which is less than `8G`. The consumption is greater for a larger file.

Security consideration: if malicious user can specify arbitrary S3 URLs, `s3_max_redirects` must be set to zero to avoid [SSRF](https://en.wikipedia.org/wiki/Server-side_request_forgery) attacks; or alternatively, `remote_host_filter` must be specified in server configuration.

## Endpoint-based settings {#endpoint-settings}

The following settings can be specified in configuration file for given endpoint (which will be matched by exact prefix of a URL):

- `endpoint` — Specifies prefix of an endpoint. Mandatory.
- `access_key_id` and `secret_access_key` — Specifies credentials to use with given endpoint. Optional.
- `use_environment_credentials` — If set to `true`, S3 client will try to obtain credentials from environment variables and [Amazon EC2](https://en.wikipedia.org/wiki/Amazon_Elastic_Compute_Cloud) metadata for given endpoint. Optional, default value is `false`.
- `region` — Specifies S3 region name. Optional.
- `use_insecure_imds_request` — If set to `true`, S3 client will use insecure IMDS request while obtaining credentials from Amazon EC2 metadata. Optional, default value is `false`.
- `expiration_window_seconds` — Grace period for checking if expiration-based credentials have expired. Optional, default value is `120`.
- `no_sign_request` - Ignore all the credentials so requests are not signed. Useful for accessing public buckets.
- `request_payer` - Set to `requester` to access a requester-pays bucket: every request to the given endpoint carries the header `x-amz-request-payer: requester`. Optional. Takes precedence over the [`s3_request_payer`](/reference/settings/session-settings/s3#s3_request_payer) setting.
- `header` —  Adds specified HTTP header to a request to given endpoint. Optional, can be specified multiple times.
- `access_header` - Adds specified HTTP header to a request to given endpoint, in cases where there are no other credentials from another source.
- `server_side_encryption_customer_key_base64` — If specified, required headers for accessing S3 objects with SSE-C encryption will be set. Optional.
- `server_side_encryption_kms_key_id` - If specified, required headers for accessing S3 objects with [SSE-KMS encryption](https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingKMSEncryption.html) will be set. If an empty string is specified, the AWS managed S3 key will be used. Optional.
- `server_side_encryption_kms_encryption_context` - If specified alongside `server_side_encryption_kms_key_id`, the given encryption context header for SSE-KMS will be set. Optional.
- `server_side_encryption_kms_bucket_key_enabled` - If specified alongside `server_side_encryption_kms_key_id`, the header to enable S3 bucket keys for SSE-KMS will be set. Optional, can be `true` or `false`, defaults to nothing (matches the bucket-level setting).
- `max_single_read_retries` — The maximum number of attempts during single read. Default value is `4`. Optional.
- `max_put_rps`, `max_put_burst`, `max_get_rps` and `max_get_burst` - Throttling settings (see description above) to use for specific endpoint instead of per query. Optional.

**Example:**

```xml
<s3>
    <endpoint-name>
        <endpoint>https://clickhouse-public-datasets.s3.amazonaws.com/my-test-bucket-768/</endpoint>
        <!-- <access_key_id>ACCESS_KEY_ID</access_key_id> -->
        <!-- <secret_access_key>SECRET_ACCESS_KEY</secret_access_key> -->
        <!-- <region>us-west-1</region> -->
        <!-- <use_environment_credentials>false</use_environment_credentials> -->
        <!-- <use_insecure_imds_request>false</use_insecure_imds_request> -->
        <!-- <expiration_window_seconds>120</expiration_window_seconds> -->
        <!-- <no_sign_request>false</no_sign_request> -->
        <!-- <header>Authorization: Bearer SOME-TOKEN</header> -->
        <!-- <server_side_encryption_customer_key_base64>BASE64-ENCODED-KEY</server_side_encryption_customer_key_base64> -->
        <!-- <server_side_encryption_kms_key_id>KMS_KEY_ID</server_side_encryption_kms_key_id> -->
        <!-- <server_side_encryption_kms_encryption_context>KMS_ENCRYPTION_CONTEXT</server_side_encryption_kms_encryption_context> -->
        <!-- <server_side_encryption_kms_bucket_key_enabled>true</server_side_encryption_kms_bucket_key_enabled> -->
        <!-- <max_single_read_retries>4</max_single_read_retries> -->
    </endpoint-name>
</s3>
```

## Working with archives {#working-with-archives}

Suppose that we have several archive files with following URIs on S3:

- 'https://s3-us-west-1.amazonaws.com/umbrella-static/top-1m-2018-01-10.csv.zip'
- 'https://s3-us-west-1.amazonaws.com/umbrella-static/top-1m-2018-01-11.csv.zip'
- 'https://s3-us-west-1.amazonaws.com/umbrella-static/top-1m-2018-01-12.csv.zip'

Extracting data from these archives is possible using ::. Globs can be used both in the url part as well as in the part after :: (responsible for the name of a file inside the archive).

```sql
SELECT *
FROM s3(
   'https://s3-us-west-1.amazonaws.com/umbrella-static/top-1m-2018-01-1{0..2}.csv.zip :: *.csv',
   NOSIGN
);
```

<Note>
ClickHouse supports three archive formats:
ZIP
TAR
7Z
While ZIP and TAR archives can be accessed from any supported storage location, 7Z archives can only be read from the local filesystem where ClickHouse is installed.
</Note>

## Accessing public buckets {#accessing-public-buckets}

ClickHouse tries to fetch credentials from many different types of sources.
Sometimes, it can produce problems when accessing some buckets that are public causing the client to return `403` error code.
This issue can be avoided by using `NOSIGN` keyword, forcing the client to ignore all the credentials, and not sign the requests.

```sql
CREATE TABLE big_table (name String, value UInt32)
    ENGINE = S3('https://datasets-documentation.s3.eu-west-3.amazonaws.com/aapl_stock.csv', NOSIGN, 'CSVWithNames');
```

## Optimizing performance {#optimizing-performance}

For details on optimizing the performance of the s3 function see [our detailed guide](/integrations/connectors/data-ingestion/AWS/performance).

## Role-based access {#role-based-access}

In ClickHouse Cloud, you can use role-based access to authenticate with S3 instead of using access keys. See [Secure S3](/products/cloud/guides/data-sources/accessing-s3-data-securely) for configuration steps.

Once configured, a `roleARN` can be passed via an `extra_credentials` parameter:

```sql
CREATE TABLE my_s3_table(name String, value UInt32)
ENGINE = S3('https://my-bucket.s3.amazonaws.com/data/*.csv', extra_credentials(role_arn = 'arn:aws:iam::111111111111:role/ClickHouseAccessRole-001'), 'CSV')
```

An optional `external_id` can also be supplied alongside `role_arn`. It is passed as the `ExternalId` parameter of the AWS STS `AssumeRole` call, allowing the role's trust policy to require a shared secret to mitigate the [confused deputy problem](https://docs.aws.amazon.com/IAM/latest/UserGuide/confused-deputy.html):

```sql
CREATE TABLE my_s3_table(name String, value UInt32)
ENGINE = S3('https://my-bucket.s3.amazonaws.com/data/*.csv', extra_credentials(role_arn = 'arn:aws:iam::111111111111:role/ClickHouseAccessRole-001', external_id = 'my-external-id'), 'CSV')
```

ClickHouse sends the `AssumeRole` request to the STS endpoint of the region, `sts.<region>.amazonaws.com`. Since version 27.1, the `AWS_ENDPOINT_URL_STS` environment variable of the server replaces this endpoint, for example for an S3-compatible store that has its own STS endpoint.

## See also {#see-also}

- [s3 table function](/reference/functions/table-functions/s3)
- [Integrating S3 with ClickHouse](/integrations/connectors/data-ingestion/AWS/integrating-s3-with-clickhouse)
)DOCS_MD";
    }
    else
    {
        String provider;
        if (name == COSNDefinition::storage_engine_name)
            provider = "[Tencent Cloud Object Storage (COS)](https://www.tencentcloud.com/products/cos)";
        else if (name == OSSDefinition::storage_engine_name)
            provider = "[Alibaba Cloud Object Storage Service (OSS)](https://www.alibabacloud.com/product/object-storage-service)";
        else if (name == GCSDefinition::storage_engine_name)
            provider = "[Google Cloud Storage (GCS)](https://cloud.google.com/storage)";

        description = "The `" + name + "` engine provides integration with " + provider
            + " through its Amazon S3-compatible API. It shares the implementation, parameters, and settings of the "
              "[`S3`](/reference/engines/table-engines/integrations/s3) table engine; see that engine's documentation for the "
              "full description, parameters, examples, and settings.\n";
    }

    factory.registerStorage(name, [=](const StorageFactory::Arguments & args)
    {
        checkStorageSettingNames(args);
        /// `use_native_gcs` is a session setting, whereas table metadata must describe a stable
        /// backend across `ATTACH` and server restart. Keep the table engine on the established
        /// S3-compatible implementation until native backend selection is persisted in metadata.
        auto configuration = std::make_shared<StorageS3Configuration>();
        return createStorageObjectStorage(args, configuration);
    },
    s3TableEngineSecretArguments(),
    {
        .supports_settings = true,
        .supports_sort_order = true, // for partition by
        .supports_schema_inference = true,
        .source_access_type = AccessTypeObjects::Source::S3,
        .named_collection_argument = true,
        .has_builtin_setting_fn = StorageObjectStorageSettings::hasBuiltin,
    },
    Documentation{
        .description = description,
        .syntax = "ENGINE = " + name + "(url [, NOSIGN | access_key_id, secret_access_key [, session_token]] [, format] [, compression])",
        .related = {"AzureBlobStorage", "HDFS"}});
}

static void registerStorageS3(StorageFactory & factory)
{
    registerStorageS3Impl(S3Definition::storage_engine_name, factory);
}

static void registerStorageCOS(StorageFactory & factory)
{
    registerStorageS3Impl(COSNDefinition::storage_engine_name, factory);
}

static void registerStorageOSS(StorageFactory & factory)
{
    registerStorageS3Impl(OSSDefinition::storage_engine_name, factory);
}

static void registerStorageGCS(StorageFactory & factory)
{
    registerStorageS3Impl(GCSDefinition::storage_engine_name, factory);
}

#endif

#if USE_HDFS
static void registerStorageHDFS(StorageFactory & factory)
{
    factory.registerStorage(HDFSDefinition::storage_engine_name, [=](const StorageFactory::Arguments & args)
    {
        checkStorageSettingNames(args);
        auto configuration = std::make_shared<StorageHDFSConfiguration>();
        return createStorageObjectStorage(args, configuration);
    },
    hdfsSecretArguments(),
    {
        .supports_settings = true,
        .supports_sort_order = true, // for partition by
        .supports_schema_inference = true,
        .source_access_type = AccessTypeObjects::Source::HDFS,
        .named_collection_argument = true,
        .has_builtin_setting_fn = StorageObjectStorageSettings::hasBuiltin,
    },
    Documentation{
        .description = R"DOCS_MD(
# HDFS table engine

<CloudNotSupportedBadge/>

This engine provides integration with the [Apache Hadoop](https://en.wikipedia.org/wiki/Apache_Hadoop) ecosystem by allowing to manage data on [HDFS](https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html) via ClickHouse. This engine is similar to the [File](/reference/engines/table-engines/special/file) and [URL](/reference/engines/table-engines/special/url) engines, but provides Hadoop-specific features.

This feature is not supported by ClickHouse engineers, and it is known to have a sketchy quality. In case of any problems, fix them yourself and submit a pull request.

## Usage {#usage}

```sql
ENGINE = HDFS(URI, format)
```

**Engine Parameters**

- `URI` - whole file URI in HDFS. The path part of `URI` may contain globs. In this case the table would be readonly.
- `format` - specifies one of the available file formats. To perform
`SELECT` queries, the format must be supported for input, and to perform
`INSERT` queries – for output. The available formats are listed in the
[Formats](/reference/formats/index#formats-overview) section.
- [PARTITION BY expr]

### PARTITION BY {#partition-by}

`PARTITION BY` — Optional. In most cases you don't need a partition key, and if it is needed you generally don't need a partition key more granular than by month. Partitioning is primarily a data management technique: each partition is written to separate files. With the `hive` partition strategy, a query that filters on a partition column reads only the files of the matching partitions. You should never use too granular partitioning. Don't partition your data by client identifiers or names.

With the `hive` partition strategy, the default set by `file_like_engine_default_partition_strategy`, the partition key must consist of table columns, for example `PARTITION BY (year, month)`. An expression such as `toYYYYMM(date_column)` requires the `wildcard` strategy, with `{_partition_id}` in the path. Tables that use the `wildcard` strategy can be written to but not read.

**Example:**

**1.** Set up the `hdfs_engine_table` table:

```sql
CREATE TABLE hdfs_engine_table (name String, value UInt32) ENGINE=HDFS('hdfs://hdfs1:9000/other_storage', 'TSV')
```

**2.** Fill file:

```sql
INSERT INTO hdfs_engine_table VALUES ('one', 1), ('two', 2), ('three', 3)
```

**3.** Query the data:

```sql
SELECT * FROM hdfs_engine_table LIMIT 2
```

```text
┌─name─┬─value─┐
│ one  │     1 │
│ two  │     2 │
└──────┴───────┘
```

## Implementation details {#implementation-details}

- Reads and writes can be parallel.
- Not supported:
  - `ALTER` and `SELECT...SAMPLE` operations.
  - Indexes.
  - [Zero-copy](/concepts/features/configuration/server-config/storing-data#zero-copy) replication is possible, but not recommended.

<Note title="Zero-copy replication is not ready for production">
Zero-copy replication is disabled by default in ClickHouse version 22.8 and higher.  This feature is not recommended for production use.
</Note>

**Globs in path**

Multiple path components can have globs. For being processed file should exists and matches to the whole path pattern. Listing of files determines during `SELECT` (not at `CREATE` moment).

- `*` — Substitutes any number of any characters except `/` including empty string.
- `?` — Substitutes any single character.
- `{some_string,another_string,yet_another_one}` — Substitutes any of strings `'some_string', 'another_string', 'yet_another_one'`. Each string can itself contain the `*` and `?` wildcards, so `{csv,csv.*}` matches both `.csv` and `.csv.gz`.
- `{N..M}` — Substitutes any number in range from N to M including both borders.

Constructions with `{}` are similar to the [remote](/reference/functions/table-functions/remote) table function.

**Example**

1.  Suppose we have several files in TSV format with the following URIs on HDFS:

    - 'hdfs://hdfs1:9000/some_dir/some_file_1'
    - 'hdfs://hdfs1:9000/some_dir/some_file_2'
    - 'hdfs://hdfs1:9000/some_dir/some_file_3'
    - 'hdfs://hdfs1:9000/another_dir/some_file_1'
    - 'hdfs://hdfs1:9000/another_dir/some_file_2'
    - 'hdfs://hdfs1:9000/another_dir/some_file_3'

1.  There are several ways to make a table consisting of all six files:

```sql
CREATE TABLE table_with_range (name String, value UInt32) ENGINE = HDFS('hdfs://hdfs1:9000/{some,another}_dir/some_file_{1..3}', 'TSV')
```

Another way:

```sql
CREATE TABLE table_with_question_mark (name String, value UInt32) ENGINE = HDFS('hdfs://hdfs1:9000/{some,another}_dir/some_file_?', 'TSV')
```

Table consists of all the files in both directories (all files should satisfy format and schema described in query):

```sql
CREATE TABLE table_with_asterisk (name String, value UInt32) ENGINE = HDFS('hdfs://hdfs1:9000/{some,another}_dir/*', 'TSV')
```

<Note>
If the listing of files contains number ranges with leading zeros, use the construction with braces for each digit separately or use `?`.
</Note>

**Example**

Create table with files named `file000`, `file001`, ... , `file999`:

```sql
CREATE TABLE big_table (name String, value UInt32) ENGINE = HDFS('hdfs://hdfs1:9000/big_dir/file{0..9}{0..9}{0..9}', 'CSV')
```
## Configuration {#configuration}

Similar to GraphiteMergeTree, the HDFS engine supports extended configuration using the ClickHouse config file. There are two configuration keys that you can use: global (`hdfs`) and user-level (`hdfs_*`). The global configuration is applied first, and then the user-level configuration is applied (if it exists).

```xml
<!-- Global configuration options for HDFS engine type -->
<hdfs>
<hadoop_kerberos_keytab>/tmp/keytab/clickhouse.keytab</hadoop_kerberos_keytab>
<hadoop_kerberos_principal>clickuser@TEST.CLICKHOUSE.TECH</hadoop_kerberos_principal>
<hadoop_security_authentication>kerberos</hadoop_security_authentication>
</hdfs>

<!-- Configuration specific for user "root" -->
<hdfs_root>
<hadoop_kerberos_principal>root@TEST.CLICKHOUSE.TECH</hadoop_kerberos_principal>
</hdfs_root>
```

### Configuration options {#configuration-options}

#### Supported parameters {#supported-by-libhdfs3}

The names and the defaults of the parameters are the same as in libhdfs3, the HDFS client library that ClickHouse used before.
The timeouts are in milliseconds.

| **parameter**                                         | **default value**       |
| -                                                  | -                    |
| rpc\_client\_connect\_tcpnodelay                      | true                    |
| rpc\_client\_connect\_timeout                         | 600 * 1000              |
| rpc\_client\_read\_timeout                            | 3600 * 1000             |
| rpc\_client\_write\_timeout                           | 3600 * 1000             |
| rpc\_client\_timeout                                  | 3600 * 1000             |
| rpc\_client\_socket\_linger\_timeout                  | -1                      |
| rpc\_client\_connect\_retry                           | 10                      |
| rpc\_client\_max\_idle                                | 10 * 1000               |
| dfs\_client\_failover\_max\_attempts                  | 15                      |
| dfs\_default\_replica                                 | 3                       |
| dfs\_default\_blocksize                               | 64 * 1024 * 1024        |
| dfs\_prefetchsize                                     | 10                      |
| dfs\_client\_use\_datanode\_hostname                  | false                   |
| dfs\_client\_read\_shortcircuit                       | true                    |
| dfs\_domain\_socket\_path                             | ""                      |
| dfs\_client\_use\_legacy\_blockreader\_local          | false                   |
| input\_connect\_timeout                               | 60 * 1000               |
| input\_read\_timeout                                  | 60 * 1000               |
| input\_write\_timeout                                 | 60 * 1000               |
| input\_read\_getblockinfo\_retry                      | 3                       |
| input\_read\_max\_retry                               | 60                      |
| input\_notretry-another-node                          | false                   |
| output\_default\_chunksize                            | 512                     |
| output\_default\_packetsize                           | 64 * 1024               |
| output\_default\_write\_retry                         | 10                      |
| output\_replace-datanode-on-failure                   | true                    |
| output\_connect\_timeout                              | 600 * 1000              |
| output\_read\_timeout                                 | 3600 * 1000             |
| output\_write\_timeout                                | 3600 * 1000             |
| output\_close\_timeout                                | 3600 * 1000             |
| output\_heartbeat\_interval                           | 10 * 1000               |
| dfs\_default\_uri                                     | "hdfs://localhost:9000" |
| hadoop\_security\_authentication                      | "simple"                |
| hadoop\_security\_kerberos\_ticket\_cache\_path       | ""                      |

The parameters of libhdfs3 that tune its internal caches, thread pools and logging are accepted and ignored:
`input_localread_mappedfile`, `input_localread_default_buffersize`, `input_localread_blockinfo_cachesize`,
`rpc_client_ping_interval`, `output_packetpool_size`, `dfs_client_read_shortcircuit_streams_cache_size`,
`dfs_client_socketcache_expiryMsec`, `dfs_client_socketcache_capacity`, `dfs_client_read_striped_thread-pool_size`,
`dfs_client_log_severity`.

[HDFS Configuration Reference](https://hawq.apache.org/docs/userguide/2.3.0.0-incubating/reference/HDFSConfigurationParameterReference.html) might explain some parameters.

#### ClickHouse extras {#clickhouse-extras}

| **parameter**                                         | **default value**       |
| -                                                  | -                    |
|hadoop\_kerberos\_keytab                               | ""                      |
|hadoop\_kerberos\_principal                            | ""                      |
|libhdfs3\_conf                                         | ""                      |
|dfs\_namenode\_kerberos\_principal                     | ""                      |
|dfs\_datanode\_kerberos\_principal                     | ""                      |
|ipc\_client\_fallback-to-simple-auth-allowed           | false                   |

### Limitations {#limitations}
* `hadoop_security_kerberos_ticket_cache_path` and `libhdfs3_conf` can be global only, not user specific
* The connections are authenticated, but neither signed nor encrypted: the RPC protection (`hadoop.rpc.protection`) must be `authentication`,
and the data transfer between ClickHouse and the datanodes is not protected by SASL (`dfs.data.transfer.protection` must not be set).
* Erasure-coded files are supported with the `RS` and `XOR` codecs. A write of an erasure-coded file continues if up to the number of parity units
of a block group fail.
* HDFS disks with the `plain` metadata type are not supported.

## Kerberos support {#kerberos-support}

If the `hadoop_security_authentication` parameter has the value `kerberos`, ClickHouse authenticates via Kerberos.
Parameters are [here](#clickhouse-extras) and `hadoop_security_kerberos_ticket_cache_path` may be of help.
Only the authentication is supported, datanode communications are not secured by SASL (`HADOOP_SECURE_DN_USER` is a reliable indicator of such
security approach).

If `hadoop_kerberos_keytab` and `hadoop_kerberos_principal` are specified, ClickHouse gets the Kerberos ticket with `kinit` and renews it. They do not select the authentication: `hadoop_security_authentication` must be `kerberos` for that.

As in Hadoop, the Kerberos principals of the servers must be configured: `dfs_namenode_kerberos_principal`, and `dfs_datanode_kerberos_principal`
for the calls to the datanodes that are authenticated with Kerberos rather than a block access token, for example, `hdfs/_HOST@EXAMPLE.COM`,
where `_HOST` is replaced with the canonical name of the server. They are also read from `libhdfs3_conf`, so a copy of `hdfs-site.xml` of the cluster has them.
A server without security is refused, unless `ipc_client_fallback-to-simple-auth-allowed` is `true`.
## HDFS Namenode HA support {#namenode-ha}

ClickHouse supports HDFS namenode HA: a request is sent to the next namenode of a nameservice if a namenode is in the standby state or cannot be reached,
up to `dfs_client_failover_max_attempts` times.

- Copy `hdfs-site.xml` from an HDFS node to `/etc/clickhouse-server/`. ClickHouse reads `dfs.ha.namenodes.<nameservice>` and `dfs.namenode.rpc-address.<nameservice>.<namenode>` from it.
- Add following piece to ClickHouse config file:

```xml
<hdfs>
    <libhdfs3_conf>/etc/clickhouse-server/hdfs-site.xml</libhdfs3_conf>
</hdfs>
```

- Then use `dfs.nameservices` tag value of `hdfs-site.xml` as the namenode address in the HDFS URI. For example, replace `hdfs://appadmin@192.168.101.11:8020/abc/` with `hdfs://appadmin@my_nameservice/abc/`.

## Virtual columns {#virtual-columns}

- `_path` — Path to the file. Type: `LowCardinality(String)`.
- `_file` — Name of the file. Type: `LowCardinality(String)`.
- `_size` — Size of the file in bytes. Type: `Nullable(UInt64)`. If the size is unknown, the value is `NULL`.
- `_time` — Last modified time of the file. Type: `Nullable(DateTime)`. If the time is unknown, the value is `NULL`.
- `_etag` — ETag of the file. Type: `LowCardinality(String)`. HDFS has no native ETag, so the value is synthesized from the file's modification time and size as `<mtime_seconds>_<size>`. Because the modification time is used at one-second precision, a rewrite within the same second that keeps the same size yields the same value; for that reason this synthesized ETag is not used as a content-cache key.

## Storage settings {#storage-settings}

- [hdfs_truncate_on_insert](/reference/settings/session-settings/hdfs#hdfs_truncate_on_insert) - allows to truncate file before insert into it. Disabled by default.
- [hdfs_create_new_file_on_insert](/reference/settings/session-settings/hdfs#hdfs_create_new_file_on_insert) - allows to create a new file on each insert if format has suffix. Disabled by default.
- [hdfs_skip_empty_files](/reference/settings/session-settings/hdfs#hdfs_skip_empty_files) - allows to skip empty files while reading. Disabled by default.

**See Also**

- [Virtual columns](/reference/engines/table-engines/index#table_engines-virtual_columns)
)DOCS_MD",
        .syntax = "ENGINE = HDFS(uri [, format] [, compression])",
        .related = {"S3", "AzureBlobStorage"}});
}
#endif

#if USE_SSH
static void registerStorageSFTP(StorageFactory & factory)
{
    factory.registerStorage(SFTPDefinition::storage_engine_name, [=](const StorageFactory::Arguments & args)
    {
        checkStorageSettingNames(args);
        auto configuration = std::make_shared<StorageSFTPConfiguration>();
        return createStorageObjectStorage(args, configuration);
    },
    sftpSecretArguments(0),
    {
        .supports_settings = true,
        .supports_sort_order = true, // for partition by
        .supports_schema_inference = true,
        .source_access_type = AccessTypeObjects::Source::SFTP,
        .named_collection_argument = true,
        .has_builtin_setting_fn = StorageObjectStorageSettings::hasBuiltin,
    },
    Documentation{
        .description = R"DOCS_MD(
# SFTP table engine

This engine reads files from a server over SFTP, the file transfer protocol that works on top of SSH. It is similar to the [File](/reference/engines/table-engines/special/file) and [URL](/reference/engines/table-engines/special/url) engines. The files can be read, but not written.

## Usage {#usage}

```sql
CREATE TABLE sftp_table (name String, value UInt32)
    ENGINE = SFTP(url [, format [, compression_method]] [, user = '...'] [, password = '...'] [, private_key = '...'] [, private_key_passphrase = '...'] [, host_key = '...'])
```

**Engine parameters**

- `url` — The address of the files: `sftp://[user[:password]@]host[:port]/path`. The default port is 22. The path is absolute. A path that starts with `/~/` is relative to the home directory of the user. The path can contain globs: `*`, `?`, `{abc,def}`, `{N..M}` where `N` and `M` are numbers, and `**`. Repeated `/` in the path mean the same as one `/`. Starting with the component of the first glob, the path cannot have `.`, `..` or empty components, also as alternatives in `{abc,def}`: this part is compared with the listings of directories, which have none of them. A path whose only glob is one `{abc,def}` is not limited this way. Special characters in the user name and in the password have to be percent-encoded, and the characters `?`, `#` and `|` are not allowed there otherwise.
- `format` — The [format](/reference/formats/index) of the files. By default, it is determined by the file name.
- `compression_method` — The compression of the files. By default, it is determined by the file name.
- `user` — The user name, if it is not in the URL.
- `password` — The password, if it is not in the URL.
- `private_key` — The private key for the `publickey` authentication method: the content of a key file in the OpenSSH or the PEM format, not a path to the file.
- `private_key_passphrase` — The passphrase of the private key, if the key is encrypted.
- `host_key` — The host key that the server must have: either its fingerprint (`SHA256:...`) or the public key as it is written in the `known_hosts` file (`ssh-ed25519 AAAA...`).

The parameters can also be passed using [named collections](/concepts/features/configuration/server-config/named-collections) with the keys `url`, `filename`, `format`, `structure`, `compression_method`, `user`, `password`, `private_key`, `private_key_passphrase` and `host_key`.

If the columns are not specified, the structure of the table is inferred from the data.

**Example**

```sql
CREATE TABLE exports
    ENGINE = SFTP('sftp://reader@sftp.example.com/exports/2026/*.csv.gz', 'CSVWithNames',
        password = 'secret',
        host_key = 'SHA256:mVPwvezndPv/ARoIadVY98vAC0g+P/5633yTC4d/wXE');

SELECT count() FROM exports;
```

## Implementation details {#implementation-details}

- Reads can be parallel: a table opens up to `sftp_max_connections` connections to the server, and the files, as well as the parts of a file in a columnar format such as Parquet, are read through different connections. A connection that is not used for 30 seconds is closed.
- Writing is not supported.
- A table connects to the server when it is read, so creating it with a specified structure does not require the server to be available.
- A table always verifies the host key of the server, so it needs the `host_key` argument or the server in the known hosts file. The `sftp_strict_host_key_checking` setting does not apply to tables: a table is read by other sessions, and its definition does not keep the settings of the session that has created it.
- The timeouts (`sftp_connect_timeout_ms`, `sftp_request_timeout_ms`) and `sftp_max_connections` are the ones of the query that reads the table. The connections are shared by the queries that read the table at the same time, so the values of the query that has started last are in effect for all of them.

The verification of the host key of the server, the authentication, the globs in the path and the settings are described in the documentation of the [sftp](/reference/functions/table-functions/sftp) table function.

## Virtual columns {#virtual-columns}

- `_path` — Path to the file. Type: `LowCardinality(String)`.
- `_file` — Name of the file. Type: `LowCardinality(String)`.
- `_size` — Size of the file in bytes. Type: `Nullable(UInt64)`. If the size is unknown, the value is `NULL`.
- `_time` — Last modified time of the file. Type: `Nullable(DateTime)`. If the time is unknown, the value is `NULL`.
- `_etag` — SFTP has no ETag, so the value is made of the modification time of the file in seconds and its size: `<mtime>_<size>`. It is empty if one of them is unknown. Type: `LowCardinality(String)`.

**See Also**

- [sftp table function](/reference/functions/table-functions/sftp)
- [Virtual columns](/reference/engines/table-engines/index#table_engines-virtual_columns)
)DOCS_MD",
        .syntax = "ENGINE = SFTP(url [, format] [, compression] [, user = '...'] [, password = '...'] [, private_key = '...'] [, private_key_passphrase = '...'] [, host_key = '...'])",
        .related = {"URL", "File"}});
}
#endif

void registerStorageObjectStorage(StorageFactory & factory);
void registerStorageObjectStorage(StorageFactory & factory)
{
#if USE_AWS_S3
    registerStorageS3(factory);
    registerStorageCOS(factory);
    registerStorageOSS(factory);
    registerStorageGCS(factory);
#endif
#if USE_AZURE_BLOB_STORAGE
    registerStorageAzure(factory);
#endif
#if USE_HDFS
    registerStorageHDFS(factory);
#endif
#if USE_SSH
    registerStorageSFTP(factory);
#endif
    UNUSED(factory);
}

[[maybe_unused]] static DataLakeStorageSettingsPtr getDataLakeStorageSettings(const ASTStorage & storage_def)
{
    auto storage_settings = std::make_shared<DataLakeStorageSettings>();
    if (storage_def.settings)
        storage_settings->loadFromQuery(*storage_def.settings);
    return storage_settings;
}

#if USE_AVRO /// StorageIceberg depending on Avro to parse metadata with Avro format.

/// A table created in a `DataLakeCatalog` database takes the settings of the database, like all its tables, unless the
/// query sets them. For example, the storage factory creates the table when the location is in the engine arguments.
static DataLakeStorageSettingsPtr getIcebergStorageSettings(const StorageFactory::Arguments & args)
{
    auto storage_settings = std::make_shared<DataLakeStorageSettings>();
#if USE_PARQUET
    if (args.mode == LoadingStrictnessLevel::CREATE)
    {
        const String database_name = args.table_id.hasDatabase() ? args.table_id.database_name : args.getLocalContext()->getCurrentDatabase();
        if (const auto datalake_database = std::dynamic_pointer_cast<DatabaseDataLake>(DatabaseCatalog::instance().tryGetDatabase(database_name)))
            storage_settings->loadFromSettingsChanges(datalake_database->getSettingsForTables());
    }
#endif
    if (args.storage_def->settings)
        storage_settings->loadFromQuery(*args.storage_def->settings);
    return storage_settings;
}

void registerStorageIceberg(StorageFactory & factory);
void registerStorageIceberg(StorageFactory & factory)
{
    factory.registerStorage(
        IcebergDefinition::storage_engine_name,
        [&](const StorageFactory::Arguments & args)
        {
            const auto storage_settings = getIcebergStorageSettings(args);
            const auto disk_name = storage_settings && (*storage_settings)[DataLakeStorageSetting::disk].changed
                ? (*storage_settings)[DataLakeStorageSetting::disk].value
                : "";

            StorageObjectStorageConfigurationPtr configuration;
            if (!disk_name.empty())
            {
                auto disk = getDiskForDataLake(
                    disk_name, args.getLocalContext(), isReplayedTableDefinition(args.mode, args.query, args.getLocalContext()));
                switch (disk->getObjectStorage()->getType())
                {
#if USE_AWS_S3
                    case ObjectStorageType::S3:
                        configuration = std::make_shared<StorageS3IcebergConfiguration>(storage_settings);
                        break;
#endif
#if USE_AWS_S3 && USE_GOOGLE_CLOUD
                    case ObjectStorageType::GCS:
                        configuration = std::make_shared<StorageGCSIcebergConfiguration>(storage_settings);
                        break;
#endif
#if USE_AZURE_BLOB_STORAGE
                    case ObjectStorageType::Azure:
                        configuration = std::make_shared<StorageAzureIcebergConfiguration>(storage_settings);
                        break;
#endif
                    case ObjectStorageType::Local:
                        configuration = std::make_shared<StorageLocalIcebergConfiguration>(storage_settings);
                        break;
                    default:
                        throw Exception(
                            ErrorCodes::BAD_ARGUMENTS,
                            "Unsupported disk type for {}: {}",
                            IcebergDefinition::storage_engine_name,
                            disk->getObjectStorage()->getType());
                }
            }
            else
#if USE_AWS_S3
                configuration = std::make_shared<StorageS3IcebergConfiguration>(storage_settings);
#endif
            if (configuration == nullptr)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "This storage configuration is not available at this build");
            }
            return createStorageObjectStorage(args, configuration);
        },
        DataLake::withSecretSettings(s3TableEngineSecretArguments()),
        {
            .supports_settings = true,
            .supports_sort_order = true,
            .supports_schema_inference = true,
            /// This source access type is probably a bug which was overlooked and we do not know how to fix it simply, so we keep it as it is.
            .source_access_type = AccessTypeObjects::Source::S3,
            .named_collection_argument = true,
            .has_builtin_setting_fn = DataLakeStorageSettings::hasBuiltin,
        },
        Documentation{
            .description = R"DOCS_MD(
<Warning>
Use the [Iceberg Table Function](/reference/functions/table-functions/iceberg) for direct access to an existing Iceberg table. Use the Iceberg Table Engine when you need a persistent ClickHouse table or want to create a new standalone Iceberg table with an explicit schema on a writable backend.

The Iceberg Table Engine is available but may have limitations. ClickHouse wasn't originally designed to support tables with externally changing schemas, which can affect the functionality of the Iceberg Table Engine. As a result, some features that work with regular tables may be unavailable or may not function correctly, especially when using the old analyzer.

</Warning>

This engine provides a *data* integration with Apache [Iceberg](https://iceberg.apache.org/) tables in Amazon S3, Azure, Google Cloud Storage, HDFS and locally stored tables.

## Create table {#create-table}

Without an explicit schema, the Iceberg table must already exist in storage. To create a new standalone Iceberg table on a writable backend, specify its schema in the `CREATE TABLE` statement.

```sql
CREATE TABLE iceberg_table_s3
    ENGINE = IcebergS3(url, [, NOSIGN | access_key_id, secret_access_key, [session_token]], format, [,extra_credentials])

CREATE TABLE iceberg_table_azure
    ENGINE = IcebergAzure(connection_string|storage_account_url, container_name, blobpath, [account_name, account_key, format])

CREATE TABLE iceberg_table_hdfs
    ENGINE = IcebergHDFS(path_to_table, [,format])

CREATE TABLE iceberg_table_local
    ENGINE = IcebergLocal(path_to_table, [,format])
```

## Engine arguments {#engine-arguments}

Description of the arguments coincides with description of arguments in engines `S3`, `AzureBlobStorage`, `HDFS` and `File` correspondingly.
`format` stands for the format of data files in the Iceberg table, and accepts only `Parquet`, `ORC`, `Avro` or `Vortex`; any other value is rejected with `BAD_ARGUMENTS`. Omitting the argument or passing `auto` selects `Parquet`.

Unlike the plain object-storage engines, data lake engines do not accept a `compression_method` (or `compression`) argument other than `auto` (the default; an empty string means the same) or `none`: the data files use the format's own internal codec, so the outer codec would be silently dropped on write and misinterpreted on read. Control file compression with the format-specific setting (for example, `output_format_parquet_compression_method`) instead.

For `IcebergS3`, an optional `extra_credentials` parameter can be used to pass a `role_arn` for role-based access in ClickHouse Cloud. See [Secure S3](/products/cloud/guides/data-sources/accessing-s3-data-securely) for configuration steps.

Engine parameters can be specified using [Named Collections](/concepts/features/configuration/server-config/named-collections)

### Example {#example}

```sql
CREATE TABLE iceberg_table ENGINE=IcebergS3('http://test.s3.amazonaws.com/clickhouse-bucket/test_table', 'test', 'test')
```

Using named collections:

```xml
<clickhouse>
    <named_collections>
        <iceberg_conf>
            <url>http://test.s3.amazonaws.com/clickhouse-bucket/</url>
            <access_key_id>test</access_key_id>
            <secret_access_key>test</secret_access_key>
        </iceberg_conf>
    </named_collections>
</clickhouse>
```

```sql
CREATE TABLE iceberg_table ENGINE=IcebergS3(iceberg_conf, filename = 'test_table')

```

## Aliases {#aliases}

The `Iceberg` table engine auto-detects the storage backend from the `disk` setting and dispatches to `IcebergS3`, `IcebergAzure`, or `IcebergLocal` accordingly. A native [Google Cloud Storage](/operations/storing-data#native-gcs-storage) disk is also supported, and is only reachable this way: there is no backend-named `IcebergGCS`, and `IcebergS3` uses the S3-compatible XML API instead. When no `disk` is specified, it defaults to the `IcebergS3` implementation.

## Data types {#data-types}

The following table shows how Iceberg data types are mapped to ClickHouse data types during schema inference (for reading purposes).

### Primitive types {#primitive-types}

| Iceberg type | ClickHouse type | Notes |
|---|---|---|
| `boolean` | `Bool` | |
| `int` | `Int32` | |
| `long`, `bigint` | `Int64` | |
| `float` | `Float32` | |
| `double` | `Float64` | |
| `date` | `Date32` | |
| `time` | `Int64` | Microseconds since midnight |
| `timestamp` | `DateTime64(6)` | Microseconds, no timezone |
| `timestamptz` | `DateTime64(6, 'UTC')` | Microseconds, the time zone is set by the table setting `iceberg_timezone_for_timestamptz` |
| `timestamp_ns` | `DateTime64(9)` | Nanoseconds, no timezone (since Iceberg v3 only) |
| `timestamptz_ns` | `DateTime64(9, 'UTC')` | Nanoseconds, the time zone is set by the table setting `iceberg_timezone_for_timestamptz` (since Iceberg v3 only) |
| `string`, `binary` | `String` | |
| `uuid` | `UUID` | |
| `fixed(N)` | `FixedString(N)` | |
| `decimal(P, S)` | `Decimal(P, S)` | |
| `unknown` | `Nullable(Nothing)` | Always `NULL`, not stored in data files (since Iceberg v3 only) |

### Complex types {#complex-types}

| Iceberg type | ClickHouse type |
|---|---|
| `list` | `Array` |
| `map` | `Map` |
| `struct` | `Tuple` |

## Schema and write compatibility limitations {#schema-and-write-compatibility-limitations}

The data type mappings above apply to reads. The following limitations apply when ClickHouse creates or evolves Iceberg schemas and writes data:

- ClickHouse cannot create an Iceberg schema containing `FixedString`, `Time`, or `Time64`, or add or modify a column to one of these types. The operation fails with an unsupported-type exception. `Bool` is stored as Iceberg `boolean`. Iceberg has no 8-bit or 16-bit integer types, so `Int8`, `UInt8`, `Int16`, and `UInt16` columns are widened to Iceberg `int` and are therefore read back as `Int32`.
- ClickHouse cannot create an Iceberg schema containing `UInt64` either: the widest Iceberg integer type is the signed 64-bit `long`, which cannot represent every `UInt64` value. Use `Int64` or `Decimal(20, 0)`. Creating a table with a `UInt64` column, including a nested one such as `Array(UInt64)`, fails with an exception even if the Iceberg table already exists at the path. A `UInt32` column is widened to Iceberg `long` for the same reason, and is therefore read back as `Int64`.
- When ClickHouse creates or evolves an Iceberg schema, it maps every `DateTime` and `DateTime64` column to Iceberg `timestamp`, which has microsecond precision and no timezone. ClickHouse cannot generate `timestamptz`, `timestamp_ns`, or `timestamptz_ns` schema types, so higher precision and timezone semantics are not represented in the Iceberg schema.
- ClickHouse cannot write to an Iceberg table that uses a `decimal`, `fixed`, `timestamp_ns`, or `timestamptz_ns` column as a direct partition field. The operation fails with an unsupported-type exception.
- For data files containing types whose bounds ClickHouse cannot serialize, such as `UUID`, ClickHouse omits the lower and upper bounds of those columns from the Iceberg manifest entry. Column sizes and null counts are still included, and the data remains correct, but readers cannot use manifest-level min-max pruning for those files.

## Schema evolution {#schema-evolution}
ClickHouse supports reading Iceberg tables whose schema has evolved over time. This includes tables where columns have been added, removed, or reordered, as well as columns changed from required to nullable. Additionally, the following type casts are supported:

* int -> long
* float -> double
* decimal(P, S) -> decimal(P', S) where P' > P.
* unknown -> any primitive type (since Iceberg v3 only)

Currently, it is not possible to change nested structures or the types of elements within arrays and maps.

To read a table where the schema has changed after its creation with dynamic schema inference, set allow_dynamic_metadata_for_data_lakes = true when creating the table.

## Partition pruning {#partition-pruning}

ClickHouse supports partition pruning during SELECT queries for Iceberg tables, which helps optimize query performance by skipping irrelevant data files. To enable partition pruning, set `use_iceberg_partition_pruning = 1`. For more information about iceberg partition pruning address https://iceberg.apache.org/spec/#partitioning

## `DROP PARTITION` {#drop-partition}

`ALTER TABLE ... DROP PARTITION <value>` removes every data file belonging to a single partition and creates a new snapshot that no longer references them. It is supported for local and object-storage Iceberg tables, and for tables in a `DataLakeCatalog` database with the `rest`, `onelake`, `biglake`, `delta_sharing`, `horizon`, `s3tables`, or `unity` (with `use_unity_catalog_v2 = 1`) catalog type.

Enable `allow_insert_into_iceberg` to use this operation.

The operation is supported only for Iceberg `format-version` 2 tables with a single, non-evolved partition spec. A data manifest that also contains files of other partitions, for example a manifest merged on `INSERT` or written with `iceberg_insert_single_manifest_for_all_partitions` enabled, is rewritten without the files of the dropped partition. If such a manifest cannot be rewritten (its data files are encrypted with per-file `key_metadata`, it holds partition values ClickHouse cannot write, or its schema has no `schema-id` and is not a schema of the table metadata), the operation fails with a `NOT_IMPLEMENTED` exception without changing the table. The operation also rejects affected manifests containing equality-delete files, and delete manifests that also contain files of other partitions.

The partition value follows the same rules as for `MergeTree`. For a single-column partition, pass a scalar literal; for a multi-column partition, pass a tuple of values:

```sql
ALTER TABLE iceberg_table DROP PARTITION 2;
ALTER TABLE iceberg_table DROP PARTITION (2, 5);
```

For a partition defined with a transform, you can supply either the already-transformed partition-key value as a literal, or the same transform expression applied to a raw source value. The supported transforms are `identity`, `icebergBucket`, `icebergTruncate`, `icebergYear`, `icebergMonth`, `icebergDay`, and `icebergHour`; the `PARTITION BY` aliases `toYearNumSinceEpoch`, `toMonthNumSinceEpoch`, `toRelativeDayNum`, and `toRelativeHourNum` are accepted and evaluated as these transforms. For a single-column partition the transform-expression form must be wrapped in `tuple(...)`:

```sql
ALTER TABLE iceberg_table DROP PARTITION 0;
ALTER TABLE iceberg_table DROP PARTITION tuple(icebergBucket(4, 'apple'));
```

The operation rejects explicitly set `iceberg_snapshot_id`, `iceberg_timestamp_ms`, or `iceberg_metadata_file_path` settings. It modifies the current table state, not a historical snapshot or an explicitly selected metadata version.

The `DROP PARTITION ID '...'` and `DROP PARTITION ALL` forms are not supported. Dropping a partition that does not exist is a no-op. The operation does not physically delete the data files. Earlier snapshots retain access to the removed rows and remain available to time-travel queries until those snapshots expire and their files are cleaned up.

## Time travel {#time-travel}

ClickHouse supports time travel for Iceberg tables, allowing you to query historical data with a specific timestamp or snapshot ID.

## Manifest file compaction {#manifest-compaction}

Over time, frequent writes to an Iceberg table can accumulate a large number of small manifest files in the current snapshot's manifest list. A long manifest list slows down query planning, because every manifest file has to be read to discover the data files. ClickHouse can compact these manifest files into fewer, larger ones using the `OPTIMIZE TABLE ... MANIFEST` statement:

```sql
OPTIMIZE TABLE example_table MANIFEST SETTINGS allow_experimental_iceberg_compaction = 1;
```

This produces a new snapshot (a `replace` operation) that references the same data files through a consolidated set of manifest files. No data files are rewritten and no rows are added, deleted, or deduplicated — only the manifest layer is rearranged.

### Requirements and behavior {#manifest-compaction-behavior}

- The feature is experimental and gated behind the `allow_experimental_iceberg_compaction` setting. The statement throws an exception if the setting is not enabled.
- Compaction is only attempted when the number of manifest files in the current snapshot's manifest list exceeds the threshold given by the `iceberg_manifest_min_count_to_compact` setting (default `100`, the documented default of the Iceberg table property `commit.manifest.min-count-to-merge`). If the current count is less than or equal to the threshold, compaction is skipped and no new snapshot is created. Set the threshold lower to compact more eagerly.
- `OPTIMIZE TABLE ... MANIFEST` is supported only for Iceberg tables. Running it against any other table engine throws an exception.
- `OPTIMIZE TABLE ... MANIFEST` is supported only for Iceberg format-version 2 tables. Running it against a format-version 1 table throws an exception, and so does running it against a format-version 3 table, because the v3 row-lineage `first_row_id` metadata is not yet round-tripped through the manifest rewrite.
- `OPTIMIZE TABLE ... MANIFEST` is not supported for encrypted Iceberg tables whose data files contain per-file `key_metadata`. Preserving this encryption metadata across a manifest rewrite is not yet implemented, so the statement throws a `NOT_IMPLEMENTED` exception.

### Merge of manifest files on insert {#manifest-merge-on-insert}

Every `INSERT` adds new manifest files to the table, so without compaction their number grows with the number of inserts. Like other Iceberg writers, `INSERT` merges the small manifest files of the current snapshot as part of the same commit. No experimental setting is needed, and no separate snapshot is created: the new `append` snapshot lists the same data files, so only the manifest layer is rearranged. The merge is done only for Iceberg format-version 2 tables, and the `iceberg_insert_merge_manifests` setting (enabled by default) turns it off. It has two steps:

- The new manifest file of a partition takes over the entries of the newest manifest files of the same single partition, up to `iceberg_insert_manifest_target_size_bytes` bytes of them, once there are at least `iceberg_insert_manifest_min_count_to_merge` (default `20`) manifest files of the partition together with the new one. Only manifest files with the partition spec, the schema and the file format of the insert are merged this way, and not with `iceberg_insert_single_manifest_for_all_partitions` enabled.
- The small data manifest files that are left, whatever their partitions, partition specs and schemas, are merged into fewer, larger ones when the new snapshot would have more of them than the table property `commit.manifest.min-count-to-merge`, or, when the property is not set, the `iceberg_manifest_min_count_to_compact` setting (default `100`). A manifest file merged this way spans partitions and holds up to the number of entries that fit in the table property `commit.manifest.target-size-bytes` (default 8 MiB). A data manifest file counts as small when it holds less than half of that; larger ones are kept as they are, and so are manifest files with encrypted data files or with partition values ClickHouse cannot write. Setting the table property `commit.manifest-merge.enabled` to `false` disables this step.

## Processing of tables with deleted rows {#deleted-rows}

ClickHouse supports reading Iceberg tables that use the following deletion methods:

- [Position deletes](https://iceberg.apache.org/spec/#position-delete-files)
- [Equality deletes](https://iceberg.apache.org/spec/#equality-delete-files) (supported from version 25.8+)
- [Deletion vectors](https://iceberg.apache.org/spec/#deletion-vectors) (introduced in v3)

`ALTER TABLE ... DELETE` and `ALTER TABLE ... UPDATE` require a `Parquet` write format and `Parquet` data files in the current snapshot. For format-version 2 tables, they write position delete files. For format-version 3 tables, they write deletion vectors, because format-version 3 forbids new position delete files. A snapshot holds at most one deletion vector per data file, so a mutation of a data file that already has deleted rows writes a new deletion vector with all of them, including the rows deleted by the position delete files of a table upgraded from format-version 2, and removes the previous deletion vector. The rows changed by `ALTER TABLE ... UPDATE` keep their `_row_id`. ClickHouse does not compact deletion vectors.

### Basic usage {#basic-usage}
```sql
 SELECT * FROM example_table ORDER BY 1
SETTINGS iceberg_timestamp_ms = 1714636800000
```

```sql
 SELECT * FROM example_table ORDER BY 1
SETTINGS iceberg_snapshot_id = 3547395809148285433
```

Note: You cannot specify both `iceberg_timestamp_ms` and `iceberg_snapshot_id` parameters in the same query.

### Important considerations {#important-considerations}

- **Snapshots** are typically created when:
  - New data is written to the table
  - Some kind of data compaction is performed

- **Schema changes typically don't create snapshots** - This leads to important behaviors when using time travel with tables that have undergone schema evolution.

### Example scenarios {#example-scenarios}

These scenarios use Spark to illustrate schema changes made by an external Iceberg writer.

#### Scenario 1: Schema changes without new snapshots {#scenario-1}

Consider this sequence of operations:

```sql
-- Create a table with two columns
CREATE TABLE IF NOT EXISTS spark_catalog.db.time_travel_example (
order_number int,
product_code string
  )
USING iceberg
OPTIONS ('format-version'='2')

-- Insert data into the table
INSERT INTO spark_catalog.db.time_travel_example VALUES
    (1, 'Mars')

  ts1 = now() // A piece of pseudo code

-- Alter table to add a new column
ALTER TABLE spark_catalog.db.time_travel_example ADD COLUMN (price double)

ts2 = now()

-- Insert data into the table
INSERT INTO spark_catalog.db.time_travel_example VALUES (2, 'Venus', 100)

ts3 = now()

-- Query the table at each timestamp
  SELECT * FROM spark_catalog.db.time_travel_example TIMESTAMP AS OF ts1;

+------------+------------+
|order_number|product_code|
+------------+------------+
|           1|        Mars|
+------------+------------+
  SELECT * FROM spark_catalog.db.time_travel_example TIMESTAMP AS OF ts2;

+------------+------------+
|order_number|product_code|
+------------+------------+
|           1|        Mars|
+------------+------------+

  SELECT * FROM spark_catalog.db.time_travel_example TIMESTAMP AS OF ts3;

+------------+------------+-----+
|order_number|product_code|price|
+------------+------------+-----+
|           1|        Mars| NULL|
|           2|       Venus|100.0|
+------------+------------+-----+
```

Query results at different timestamps:

- At ts1 & ts2: Only the original two columns appear
- At ts3: All three columns appear, with NULL for the price of the first row

#### Scenario 2: Historical vs. current schema differences {#scenario-2}

A time travel query at a current moment might show a different schema than the current table:

```sql
-- Create a table
CREATE TABLE IF NOT EXISTS spark_catalog.db.time_travel_example_2 (
order_number int,
product_code string
  )
USING iceberg
OPTIONS ('format-version'='2')

-- Insert initial data into the table
INSERT INTO spark_catalog.db.time_travel_example_2 VALUES (2, 'Venus');

-- Alter table to add a new column
ALTER TABLE spark_catalog.db.time_travel_example_2 ADD COLUMN (price double);

ts = now();

-- Query the table at a current moment but using timestamp syntax

  SELECT * FROM spark_catalog.db.time_travel_example_2 TIMESTAMP AS OF ts;

    +------------+------------+
    |order_number|product_code|
    +------------+------------+
    |           2|       Venus|
    +------------+------------+

-- Query the table at a current moment
  SELECT * FROM spark_catalog.db.time_travel_example_2;
    +------------+------------+-----+
    |order_number|product_code|price|
    +------------+------------+-----+
    |           2|       Venus| NULL|
    +------------+------------+-----+
```

This happens because `ALTER TABLE` doesn't create a new snapshot but for the current table Spark takes value of `schema_id` from the latest metadata file, not a snapshot.

#### Scenario 3: Historical vs. current schema differences {#scenario-3}

The second one is that while doing time travel you can't get state of table before any data was written to it:

```sql
-- Create a table
CREATE TABLE IF NOT EXISTS spark_catalog.db.time_travel_example_3 (
order_number int,
product_code string
  )
USING iceberg
OPTIONS ('format-version'='2');

ts = now();

-- Query the table at a specific timestamp
  SELECT * FROM spark_catalog.db.time_travel_example_3 TIMESTAMP AS OF ts; -- Finises with error: Cannot find a snapshot older than ts.
```

In ClickHouse the behavior is consistent with Spark. You can mentally replace Spark Select queries with ClickHouse Select queries and it will work the same way.

## Metadata file resolution {#metadata-file-resolution}
When using the `Iceberg` table engine in ClickHouse, the system needs to locate the correct metadata.json file that describes the Iceberg table structure. Here's how this resolution process works:

### Candidates search {#candidate-search}

1. **Direct Path Specification**:
* If you set `iceberg_metadata_file_path`, the system will use this exact path by combining it with the Iceberg table directory path.
* When this setting is provided, all other resolution settings are ignored.
2. **Table UUID Matching**:
* If `iceberg_metadata_table_uuid` is specified, the system will:
  * Look only at `.metadata.json` files in the `metadata` directory
  * Filter for files containing a `table-uuid` field matching your specified UUID (case-insensitive)

3. **Default Search**:
* If neither of the above settings are provided, all `.metadata.json` files in the `metadata` directory become candidates
* On S3 and Azure, with the query-level setting `iceberg_list_only_v_prefixed_metadata_files` enabled and `iceberg_use_version_hint` disabled, if some of these files have names starting with `v` (as ClickHouse and Hadoop catalogs name them), only those files are candidates, and only they are listed (by the key prefix `metadata/v`, so the manifests stored in the same directory are not). Enable it only for tables whose metadata files are all named this way: in a directory that holds both naming schemes, the `<N>-<uuid>.metadata.json` files are never candidates

### Selecting the most recent file {#most-recent-file}

After identifying candidate files using the above rules, the system determines which one is the most recent:

* If `iceberg_recent_metadata_file_by_last_updated_ms_field` is enabled:
  * The file with the largest `last-updated-ms` value is selected

* Otherwise:
  * The file with the highest version number is selected
  * (Version appears as `V` in filenames formatted as `V.metadata.json` or `V-uuid.metadata.json`)
  * When reading, a file whose name has no version number (a name other than `v<N>.metadata.json`, `v<N>-<uuid>.metadata.json` or `<N>-<uuid>.metadata.json`) is skipped

**Note**: All mentioned settings (unless explicitly specified otherwise) are engine-level settings and must be specified during table creation as shown below:

```sql
CREATE TABLE example_table ENGINE = Iceberg(
    's3://bucket/path/to/iceberg_table'
) SETTINGS iceberg_metadata_table_uuid = '6f6f6407-c6a5-465f-a808-ea8900e35a38';
```

**Note**: While Iceberg Catalogs typically handle metadata resolution, the `Iceberg` table engine in ClickHouse directly interprets files stored in S3 as Iceberg tables, which is why understanding these resolution rules is important.

## Data cache {#data-cache}

`Iceberg` table engine and table function support data caching same as `S3`, `AzureBlobStorage`, `HDFS` storages. See [here](/reference/engines/table-engines/integrations/s3#data-cache).

## Metadata cache {#metadata-cache}

`Iceberg` table engine and table function support metadata cache storing the information of manifest files, manifest list and metadata json. The cache is stored in memory. This feature is controlled by setting `use_iceberg_metadata_files_cache`, which is enabled by default.

## Truncate {#truncate}

ClickHouse supports `TRUNCATE TABLE` for Iceberg tables. The table schema is preserved, and all visible rows are cleared. No files are removed from object storage. Instead we create an empty metadata file preserving the table schema. For a catalog-backed table the new metadata file is committed atomically through the catalog; for a table read directly from object storage it is written together with the version hint.

This requires `allow_insert_into_iceberg = 1`. The setting was named `allow_experimental_insert_into_iceberg` before it moved to Beta in 26.2, and that name still works as an alias.

`TRUNCATE` is refused in two cases. In both of them the new metadata file would not be the one readers resolve, so the truncate would be invisible:

- The table is not backed by a catalog and pins a metadata file with `iceberg_metadata_file_path`. Such a table is frozen at that metadata file for time travel and reproducible reads.
- The table root was derived as a proper descendant of the queried path, that is, the real table directory sits below the path the table was created with. Create the table against the table directory itself instead.

## Asynchronous metadata prefetching {#async-metadata-prefetch}

Asynchronous metadata prefetching can be enabled at `Iceberg` table creation by setting `iceberg_metadata_async_prefetch_period_ms`. If set to 0 (default) or if metadata caching is not enabled, the asynchronous prefetching is disabled.
In order to enable this feature, a non-zero value of milliseconds should be given. It represents interval between prefetching cycles.

If enabled, the server will run a recurring background operation to list the remote catalog and to detect new metadata version. It will then parse it and recursively walk the snapshot, fetching active manifest list files and manifest files.
The files already available at the metadata cache, won't be downloaded again. At the end of each prefetching cycle, the latest metadata snapshot is available at the metadata cache.

```sql
CREATE TABLE example_table ENGINE = Iceberg(
    's3://bucket/path/to/iceberg_table'
) SETTINGS
    iceberg_metadata_async_prefetch_period_ms = 60000;
```

In order to make the most of asynchronous metadata prefetching at read operations, `iceberg_metadata_staleness_ms` parameter should be specified as Query or Session parameter. By default (0 - not specified) in the context of each query, the server will fetch latest metadata from the remote catalog.
By specifying tolerance to metadata staleness, the server is allowed to use the cached version of metadata snapshot without calling the remote catalog. If there's metadata version in cache, and it has been downloaded within the given window of staleness, it will be used to process the query.
Otherwise the latest version will be fetched from the remote catalog.

```sql
SELECT count() FROM icebench_table WHERE ...
SETTINGS iceberg_metadata_staleness_ms=120000
```

**Note**: Asynchronous metadata prefetching runs at `ICEBERG_SCEDULE_POOL`, which is server-side threadpool for background operations on active `Iceberg` tables. The size of this threadpool is controlled by `iceberg_background_schedule_pool_size` server configuration parameter (default is 10).

**Note**: Current expectation is that metadata cache size is sufficient to hold the latest metadata snapshot in full for all active tables, if asynchronous prefetching is enabled.

## Modifying table settings {#modify-settings}

The settings which are stored only in the table definition, and not in the Iceberg metadata, can be changed for an existing table with `ALTER TABLE ... MODIFY SETTING` and `ALTER TABLE ... RESET SETTING`:

- the lookup of the metadata file: `iceberg_use_version_hint`, `iceberg_recent_metadata_file_by_last_updated_ms_field` and `iceberg_metadata_async_prefetch_period_ms`;
- the background compaction and the cleanup after it: `allow_experimental_iceberg_compaction`, `enable_cleanup_old_data_files_compaction` (or its alias `allow_experimental_cleanup_old_data_files_compaction`), `iceberg_compaction_lock_lease_seconds`, `iceberg_compaction_delay_bias`, `iceberg_compaction_data_cleanup`, `iceberg_read_with_snapshot_lease`, `iceberg_snapshot_lease_seconds`, `iceberg_outdated_snapshot_lifetime_seconds`, `iceberg_compaction_commit_batch_size`, `iceberg_max_number_datafiles_to_compact`, `iceberg_data_file_size_lower_threshold_compaction`, `iceberg_compaction_max_bytes_to_merge` and `iceberg_compaction_max_rows_to_merge`.

The new values take effect for subsequent queries and are stored in the table definition. The background jobs of the table are stopped while the settings are changed and started again with the new settings, so switching `allow_experimental_iceberg_compaction` off stops the background compaction of the table, and switching it on starts it. Other settings cannot be modified, and a settings change cannot be combined with other `ALTER` commands in one query. Tables of a `DataLakeCatalog` database do not have individual table definitions, so these table-only settings cannot be modified. Only settings that the database applies to every table can be changed with `ALTER DATABASE ... MODIFY SETTING`; see [table settings](/engines/database-engines/datalakecatalog#table-settings).

```sql
ALTER TABLE example_table MODIFY SETTING iceberg_use_version_hint = 1;
ALTER TABLE example_table RESET SETTING iceberg_use_version_hint;
ALTER TABLE example_table MODIFY SETTING allow_experimental_iceberg_compaction = 0;
ALTER TABLE example_table MODIFY SETTING iceberg_compaction_delay_bias = 600, iceberg_data_file_size_lower_threshold_compaction = 268435456;
```

## See also {#see-also}

- [iceberg table function](/reference/functions/table-functions/iceberg)
)DOCS_MD",
            .syntax = "ENGINE = Iceberg(url [, access_key_id, secret_access_key])",
            .related = {"IcebergS3", "IcebergAzure", "IcebergHDFS", "IcebergLocal", "DeltaLake", "Hudi"}});
#if USE_AWS_S3
    factory.registerStorage(
        IcebergS3Definition::storage_engine_name,
        [&](const StorageFactory::Arguments & args)
        {
            const auto storage_settings = getIcebergStorageSettings(args);
            const auto disk_name = storage_settings && (*storage_settings)[DataLakeStorageSetting::disk].changed
                ? (*storage_settings)[DataLakeStorageSetting::disk].value
                : "";

            StorageObjectStorageConfigurationPtr configuration;
            if (!disk_name.empty())
            {
                auto disk = getDiskForDataLake(
                    disk_name, args.getLocalContext(), isReplayedTableDefinition(args.mode, args.query, args.getLocalContext()));
                switch (disk->getObjectStorage()->getType())
                {
                case ObjectStorageType::S3:
                    configuration = std::make_shared<StorageS3IcebergConfiguration>(storage_settings);
                    break;
                default:
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported disk type for {}: {}", IcebergS3Definition::storage_engine_name, disk->getObjectStorage()->getType());
                }
            }
            else
                configuration = std::make_shared<StorageS3IcebergConfiguration>(storage_settings);
            return createStorageObjectStorage(args, configuration);
        },
        DataLake::withSecretSettings(s3TableEngineSecretArguments()),
        {
            .supports_settings = true,
            .supports_sort_order = true,
            .supports_schema_inference = true,
            .source_access_type = AccessTypeObjects::Source::S3,
            .named_collection_argument = true,
            .has_builtin_setting_fn = DataLakeStorageSettings::hasBuiltin,
        },
        Documentation{
            .description = "Provides an integration with Apache Iceberg tables stored in Amazon S3 or S3-compatible object storage.",
            .syntax = "ENGINE = IcebergS3(url [, access_key_id, secret_access_key])",
            .related = {"Iceberg"}});
#    endif
#    if USE_AZURE_BLOB_STORAGE
    factory.registerStorage(
        IcebergAzureDefinition::storage_engine_name,
        [&](const StorageFactory::Arguments & args)
        {
            const auto storage_settings = getIcebergStorageSettings(args);
            const auto disk_name = storage_settings && (*storage_settings)[DataLakeStorageSetting::disk].changed
                ? (*storage_settings)[DataLakeStorageSetting::disk].value
                : "";

            StorageObjectStorageConfigurationPtr configuration;
            if (!disk_name.empty())
            {
                auto disk = getDiskForDataLake(
                    disk_name, args.getLocalContext(), isReplayedTableDefinition(args.mode, args.query, args.getLocalContext()));
                switch (disk->getObjectStorage()->getType())
                {
                case ObjectStorageType::Azure:
                    configuration = std::make_shared<StorageAzureIcebergConfiguration>(storage_settings);
                    break;
                default:
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported disk type for {}: {}", IcebergAzureDefinition::storage_engine_name, disk->getObjectStorage()->getType());
                }
            }
            else
                configuration = std::make_shared<StorageAzureIcebergConfiguration>(storage_settings);
            return createStorageObjectStorage(args, configuration);
        },
        DataLake::withSecretSettings(azureTableEngineSecretArguments()),
        {
            .supports_settings = true,
            .supports_sort_order = true,
            .supports_schema_inference = true,
            .source_access_type = AccessTypeObjects::Source::AZURE,
            .named_collection_argument = true,
            .has_builtin_setting_fn = DataLakeStorageSettings::hasBuiltin,
        },
        Documentation{
            .description = "Provides an integration with Apache Iceberg tables stored in Microsoft Azure Blob Storage.",
            .syntax = "ENGINE = IcebergAzure(connection_string | storage_account_url, container_name, blobpath)",
            .related = {"Iceberg"}});
#    endif
#    if USE_HDFS
    factory.registerStorage(
        IcebergHDFSDefinition::storage_engine_name,
        [&](const StorageFactory::Arguments & args)
        {
            const auto storage_settings = getIcebergStorageSettings(args);
            auto configuration = std::make_shared<StorageHDFSIcebergConfiguration>(storage_settings);
            return createStorageObjectStorage(args, configuration);
        },
        DataLake::withSecretSettings(hdfsSecretArguments()),
        {
            .supports_settings = true,
            .supports_sort_order = true,
            .supports_schema_inference = true,
            .source_access_type = AccessTypeObjects::Source::HDFS,
            .named_collection_argument = true,
            .has_builtin_setting_fn = DataLakeStorageSettings::hasBuiltin,
        },
        Documentation{
            .description = "Provides an integration with existing Apache Iceberg tables stored in HDFS.",
            .syntax = "ENGINE = IcebergHDFS(uri)",
            .related = {"Iceberg"}});
#    endif
    factory.registerStorage(
        IcebergLocalDefinition::storage_engine_name,
        [&](const StorageFactory::Arguments & args)
        {
            const auto storage_settings = getIcebergStorageSettings(args);
            const auto disk_name = storage_settings && (*storage_settings)[DataLakeStorageSetting::disk].changed
                ? (*storage_settings)[DataLakeStorageSetting::disk].value
                : "";

            StorageObjectStorageConfigurationPtr configuration;
            if (!disk_name.empty())
            {
                auto disk = getDiskForDataLake(
                    disk_name, args.getLocalContext(), isReplayedTableDefinition(args.mode, args.query, args.getLocalContext()));
                switch (disk->getObjectStorage()->getType())
                {
                    case ObjectStorageType::Local:
                        configuration = std::make_shared<StorageLocalIcebergConfiguration>(storage_settings);
                        break;
                    default:
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported disk type for {}: {}", IcebergLocalDefinition::storage_engine_name, disk->getObjectStorage()->getType());
                }
            }
            else
                configuration = std::make_shared<StorageLocalIcebergConfiguration>(storage_settings);
            return createStorageObjectStorage(args, configuration);
        },
        DataLake::withSecretSettings(SecretArgumentsSpec{}),
        {
            .supports_settings = true,
            .supports_sort_order = true,
            .supports_schema_inference = true,
            .source_access_type = AccessTypeObjects::Source::FILE,
            .named_collection_argument = true,
            .has_builtin_setting_fn = DataLakeStorageSettings::hasBuiltin,
        },
        Documentation{
            .description = "Provides an integration with Apache Iceberg tables stored on the local filesystem.",
            .syntax = "ENGINE = IcebergLocal(path)",
            .related = {"Iceberg"}});
}

void registerStoragePaimon(StorageFactory & factory);
void registerStoragePaimon(StorageFactory & factory)
{
    auto check_paimon_storage_engine_enabled = [](const StorageFactory::Arguments & args)
    {
        if (isFreshDefinition(args.mode)
            && !args.getLocalContext()->getSettingsRef()[Setting::enable_paimon_storage_engine])
        {
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "Paimon table engines are experimental. Set `enable_paimon_storage_engine` setting to enable them");
        }
    };

    /// Register default Paimon engine (auto-detect storage type based on disk)
    factory.registerStorage(
        PaimonDefinition::storage_engine_name,
        [&](const StorageFactory::Arguments & args)
        {
            check_paimon_storage_engine_enabled(args);
            const auto storage_settings = getDataLakeStorageSettings(*args.storage_def);
            const auto disk_name = storage_settings && (*storage_settings)[DataLakeStorageSetting::disk].changed
                ? (*storage_settings)[DataLakeStorageSetting::disk].value
                : "";

            StorageObjectStorageConfigurationPtr configuration;
            if (!disk_name.empty())
            {
                auto disk = getDiskForDataLake(
                    disk_name, args.getLocalContext(), isReplayedTableDefinition(args.mode, args.query, args.getLocalContext()));
                switch (disk->getObjectStorage()->getType())
                {
#if USE_AWS_S3
                    case ObjectStorageType::S3:
                        configuration = std::make_shared<StorageS3PaimonConfiguration>(storage_settings);
                        break;
#endif
#if USE_AZURE_BLOB_STORAGE
                    case ObjectStorageType::Azure:
                        configuration = std::make_shared<StorageAzurePaimonConfiguration>(storage_settings);
                        break;
#endif
                    case ObjectStorageType::Local:
                        configuration = std::make_shared<StorageLocalPaimonConfiguration>(storage_settings);
                        break;
                    default:
                        throw Exception(
                            ErrorCodes::BAD_ARGUMENTS,
                            "Unsupported disk type for {}: {}",
                            PaimonDefinition::storage_engine_name,
                            disk->getObjectStorage()->getType());
                }
            }
            else
            {
#if USE_AWS_S3
                configuration = std::make_shared<StorageS3PaimonConfiguration>(storage_settings);
#else
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "S3 support is not available for Paimon in this build");
#endif
            }
            if (configuration == nullptr)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "This storage configuration is not available at this build");
            }
            expandPaimonKeeperMacrosIfNeeded(args, storage_settings);
            return createStorageObjectStorage(args, configuration);
        },
        DataLake::withSecretSettings(s3TableEngineSecretArguments()),
        {
            .supports_settings = true,
            .supports_schema_inference = true,
            /// source_access_type is hardcoded to S3 even though this auto-detect
            /// engine can resolve to Azure / Local backends at runtime.  This is a
            /// known limitation shared by Iceberg (see its auto-detect registration
            /// comment) and DeltaLake auto-detect registrations: the registration
            /// struct requires a static value, but the actual backend is determined
            /// inside the factory lambda.  Fixing this requires refactoring the
            /// StorageFactory registration mechanism to support dynamic / deferred
            /// access-type resolution.
            .source_access_type = AccessTypeObjects::Source::S3,
            .named_collection_argument = true,
            .has_builtin_setting_fn = DataLakeStorageSettings::hasBuiltin,
        },
        Documentation{
            .description = R"DOCS_MD(
This engine provides a read-only integration with existing Apache [Paimon](https://paimon.apache.org/) tables in Amazon S3, Azure, HDFS and locally stored tables.
It supports snapshot reads, incremental reads, and basic partition pruning provided by the engine.

## Create table {#create-table}

Note that the Paimon table must already exist in the storage, this command does not take DDL parameters to create a new table.
Creating `Paimon*` tables is gated by `enable_paimon_storage_engine` (disabled by default), so enable it before running `CREATE TABLE`.

```sql
SET enable_paimon_storage_engine = 1;

CREATE TABLE paimon_table_s3
    ENGINE = PaimonS3(url, [, access_key_id, secret_access_key] [,format])

CREATE TABLE paimon_table_azure
    ENGINE = PaimonAzure(connection_string|storage_account_url, container_name, blobpath, [,account_name], [,account_key] [,format])

CREATE TABLE paimon_table_hdfs
    ENGINE = PaimonHDFS(path_to_table, [,format])

CREATE TABLE paimon_table_local
    ENGINE = PaimonLocal(path_to_table, [,format])
```

## Engine arguments {#engine-arguments}

Description of the arguments coincides with description of arguments in engines `S3`, `AzureBlobStorage`, `HDFS` and `File` correspondingly.
`format` stands for the format of data files in the Paimon table, and accepts only `Parquet`, `ORC` or `Avro`; any other value is rejected with `BAD_ARGUMENTS`. Omitting the argument or passing `auto` selects `Parquet`.

Unlike the plain object-storage engines, data lake engines do not accept a `compression_method` (or `compression`) argument other than `auto` (the default; an empty string means the same) or `none`: the data files use the format's own internal codec, so the outer codec would be silently dropped on write and misinterpreted on read. Control file compression with the format-specific setting (for example, `output_format_parquet_compression_method`) instead.

Engine parameters can be specified using [Named Collections](/concepts/features/configuration/server-config/named-collections)

### Example {#example}

```sql
CREATE TABLE paimon_table ENGINE=PaimonS3('http://test.s3.amazonaws.com/clickhouse-bucket/test_table', 'test', 'test')
```

Using named collections:

```xml
<clickhouse>
    <named_collections>
        <paimon_conf>
            <url>http://test.s3.amazonaws.com/clickhouse-bucket/</url>
            <access_key_id>test</access_key_id>
            <secret_access_key>test</secret_access_key>
        </paimon_conf>
    </named_collections>
</clickhouse>
```

```sql
CREATE TABLE paimon_table ENGINE=PaimonS3(paimon_conf, filename = 'test_table')
```

## Capabilities {#capabilities}

- Snapshot reads from the latest table snapshot.
- Incremental reads based on committed snapshot id when enabled.
- Partition pruning when `use_paimon_partition_pruning` is enabled.
- Optional background refresh of metadata when configured.
- Stable table UUID when using Atomic/Replicated databases, enabling `{uuid}` macros in Keeper paths.
- Schema evolution: each data file is read with the schema it was written with, and its top-level columns are matched to the current schema by Paimon field id, so renamed columns and columns dropped and re-added under the same name read as in Spark.

## Primary-key tables {#primary-key-tables}

Merge-on-read is not implemented, so a primary-key table is read only where Paimon reads it without merging: a bucket is
read when all its data files are above level 0, are known to have no retract rows, and are in one level. With
`deletion-vectors.enabled` or `'merge-engine' = 'first-row'` the files may be in several levels, and, unless
`batch-scan-mode` is set to a mode other than `none`, level-0 files are not read until they are compacted, as in Paimon.
Reading any other bucket throws; a full compaction in Paimon (`compact_strategy => 'full'`) makes it readable. Incremental
reads of primary-key tables are not supported.

## Tables with deletion vectors {#deletion-vectors}

Deletion vectors are not applied, so **snapshots with deletion vectors cannot be read**: the result would still
contain the rows that later `DELETE` and `UPDATE` statements removed. Reading a snapshot whose index manifest lists
deletion vectors therefore throws, even after `deletion-vectors.enabled` is turned off.

A full compaction in Paimon (`compact_strategy => 'full'`) applies the deletion vectors, and the snapshots created after
it can be read again.

An incremental read stops at the first unconsumed snapshot with deletion vectors and stays there even after a full
compaction, because every snapshot up to that compaction lists the same deletion vectors. The cursor is not advanced.
The read resumes once Paimon expires those snapshots, or once they are abandoned by moving the cursor to the snapshot of
the full compaction, which drops every snapshot not yet consumed up to it (see
[When a snapshot cannot be read](#when-a-snapshot-cannot-be-read)):

```bash
clickhouse-keeper-client -q "set '<paimon_keeper_path>/committed_snapshot' '<snapshot id of the full compaction>'"
```

Either way, the rows that those deletion vectors removed stay in what the incremental read has already delivered.

## Settings {#settings}

This engine uses the same settings as the corresponding object storage engines and adds Paimon-specific settings:

- `enable_paimon_storage_engine` — enables creation of `Paimon`, `PaimonS3`, `PaimonAzure`, `PaimonHDFS`, and `PaimonLocal` table engines. Default: `0` (disabled).
- `use_paimon_metadata_files_cache` — enables the Paimon metadata files cache (caches deserialized manifest lists and manifests). Set to `1` to enable, `0` to disable. Default: `0`. How this setting takes effect differs between table functions and persistent table engines — see the note below.
- `paimon_incremental_read` — enable incremental read mode.
- `paimon_incremental_read_append_overwrite` — the incremental read also delivers the rows that `OVERWRITE` snapshots write, like Paimon's `streaming-read-append-overwrite`. Default: `0`.
- `paimon_metadata_refresh_interval_sec` — background metadata refresh interval in seconds. When set to a value greater than 0, a background task periodically pulls the latest snapshot and schema from object storage. Default: 30.
- `paimon_keeper_path` — Keeper path for incremental read state. Must be set and unique per table; supports macros such as `{database}`, `{table}`, `{uuid}`.
- `paimon_replica_name` — Replica name for incremental read state. Must be set and unique per replica; supports macros such as `{replica}`.

Example (enable experimental Paimon engine and metadata files cache):

```sql
SET enable_paimon_storage_engine = 1;
SET use_paimon_metadata_files_cache = 1;

CREATE TABLE paimon_cached
ENGINE = PaimonS3(paimon_conf, filename = 'paimon_all_types');
```

<Note title="`use_paimon_metadata_files_cache` lifecycle">
How `use_paimon_metadata_files_cache` is applied depends on how the Paimon table is accessed:

- **Table functions** (e.g. `SELECT ... FROM paimonS3(...)`): the cache decision is evaluated per query, so you can pass `SETTINGS use_paimon_metadata_files_cache = 1` directly in the `SELECT`.
- **Persistent table engines** (`PaimonS3`, `PaimonAzure`, `PaimonHDFS`, `PaimonLocal`, and the `Paimon` alias): the cache decision is latched once when the table's metadata is initialized and is stored in immutable persistent components; the metadata update path deliberately does not re-read the setting. Therefore, passing `SETTINGS use_paimon_metadata_files_cache = 1` in a `SELECT` against an already-initialized persistent table has no effect — the previously latched decision keeps being used. To change it, set `use_paimon_metadata_files_cache` before the table's metadata is initialized, or `DROP` and re-`CREATE` the table with the desired value.

The server-level cache capacity (`paimon_metadata_files_cache_size`) is *not* latched: it is a runtime setting that can be changed via `SYSTEM RELOAD CONFIG` and takes effect immediately even for already-initialized tables.
</Note>

## Incremental read examples {#incremental-read-examples}

Incremental read with Keeper state:

```sql
CREATE TABLE paimon_inc
ENGINE = PaimonS3(paimon_conf, filename = 'paimon_all_types')
SETTINGS
    paimon_incremental_read = 1,
    paimon_keeper_path = '/clickhouse/{database}/{uuid}',
    paimon_replica_name = '{replica}';
```

### Query-level settings for incremental read {#query-level-settings-for-incremental-read}

The following settings are **query-level** (passed via `SELECT ... SETTINGS`, not in `CREATE TABLE`). They control per-query behavior of incremental reads:

- `paimon_target_snapshot_id` — read only the delta of the specified snapshot. The committed watermark in Keeper is **not** advanced, so the same snapshot can be re-read any number of times. Default: `-1` (disabled).
- `max_consume_snapshots` — maximum number of snapshots to consume in a single incremental read. When the source has accumulated many unread snapshots, this limits how many are consumed per query to control batch size. `0` means no limit. Default: `0`.

**Targeted snapshot read** — always returns the delta of snapshot 1, regardless of the current watermark:

```sql
SELECT count()
FROM paimon_inc
SETTINGS paimon_target_snapshot_id = 1;
```

**Limiting snapshots per batch** — if three new snapshots are pending, consume at most two per query:

```sql
SELECT count()
FROM paimon_inc
SETTINGS max_consume_snapshots = 2;
```

### Rewinding the warehouse {#rewinding-the-warehouse}

The Keeper cursor at `paimon_keeper_path` records how far the stream has consumed, and incremental reads assume the warehouse only ever moves forward — Paimon snapshot ids increase monotonically and are never reused. Expiring old snapshots is fine: it removes a prefix and leaves the ids above it untouched.

Moving the warehouse *backwards* breaks that assumption. Restoring the warehouse from an older backup, rolling it back with another engine, or dropping and recreating the Paimon table at the same path all rewind the snapshot ids, and the writer then reuses ids the cursor has already consumed.

**Rewinding the warehouse requires resetting the cursor in the same operation.** The cursor also records which snapshot it points at, so once the writer has reused the cursor's snapshot id, the read fails with `INVALID_STATE`: nothing is read and the cursor is left untouched. To recover, point the cursor at the snapshot the warehouse was rewound to, which reads every snapshot written since the rewind, or set it to its current value, which skips the snapshots at the reused ids. A cursor set by hand, or written by an older version, is trusted as written until a read advances it. Nothing can be checked once Paimon has expired the snapshot the cursor points at, nor for a rewind that keeps the cursor's snapshot and lands while a read is loading the snapshots after it.

When the rewind leaves the cursor pointing past the warehouse's newest snapshot, the read fails with `INVALID_STATE` rather than reporting no new data, and the error names the recovery command. Nothing is read and the cursor is left untouched, so every subsequent poll fails identically until it is resolved:

```
clickhouse-keeper-client -q "set '<paimon_keeper_path>/committed_snapshot' '<latest snapshot id>'"
```

Do not delete the `committed_snapshot` node to recover. An absent cursor means "never consumed", which makes the next read a full re-read of the whole table rather than a resume.

Before resetting the cursor, pause all consumers sharing `paimon_keeper_path`, including refreshable materialized views, and wait for in-flight reads to finish.

A read's commit is conditioned on the cursor it observed. If the cursor changes after that observation but before the commit, the read fails with `INVALID_STATE`, delivers nothing, and leaves the value you set in place. A read that has already committed can still deliver its batch after the cursor is reset; rewinding the cursor can then cause that batch to be delivered again.

Do not delete or replace `processing_lock` manually. It is an ephemeral node owned by the ClickHouse Keeper session that is running the incremental read; its lifecycle is not an operator recovery interface.

### When a snapshot cannot be read {#when-a-snapshot-cannot-be-read}

Snapshots that Paimon expired are skipped automatically: expiration removes a prefix of the snapshot ids, so anything below the warehouse's earliest snapshot is known to be gone and the cursor moves past it.

Any other failure to read a snapshot — a transient object storage error, a corrupted snapshot file — fails the query and leaves the cursor where it is. There is deliberately no setting to tolerate this. Skipping an unread snapshot means permanently dropping the data committed in it, and a standing "tolerate errors" switch would turn every future network blip into silent data loss. Because the cursor is untouched, a transient error needs no intervention at all: the next poll re-reads the same range and succeeds.

If a snapshot is genuinely unreadable and the stream must move on, abandon it explicitly. The error message names the command, but note what it costs: the failing read delivered nothing, so moving the cursor to the unreadable snapshot abandons **every** snapshot still unconsumed up to and including it — not only the unreadable one.

With a cursor at 1 and snapshots 2, 3 and 4 pending where 3 is unreadable:

```bash
# Abandons snapshots 2 and 3; the next read resumes at 4.
clickhouse-keeper-client -q "set '/clickhouse/tables/<uuid>/committed_snapshot' '3'"
```

To keep the readable ones, drain up to the unreadable snapshot first. Each poll consumes one snapshot and advances the cursor, until it reaches the one that cannot be read:

```sql
-- Delivers snapshot 2 and advances the cursor to 2; the next poll fails on 3 again.
SELECT * FROM paimon_inc SETTINGS max_consume_snapshots = 1;
```

```bash
# Now only snapshot 3 is abandoned.
clickhouse-keeper-client -q "set '/clickhouse/tables/<uuid>/committed_snapshot' '3'"
```

Either way the decision is recorded as an explicit operator action rather than inferred from a setting.

## Paimon to MergeTree via Refreshable Materialized View {#paimon-to-mergetree-via-refresh-mv}

You can build an end-to-end pipeline that continuously syncs data from a Paimon table into a MergeTree table using a refreshable Materialized View in `APPEND` mode. Each refresh cycle reads only new incremental data from Paimon and appends it to the destination table.

**Step 1 — Create the Paimon source table with incremental read and metadata refresh enabled.**

The example below uses `PaimonLocal`. Replace the engine with `PaimonS3`, `PaimonAzure`, `PaimonHDFS`, or the auto-detecting `Paimon` engine as appropriate for your storage backend:

```sql
SET enable_paimon_storage_engine = 1;

-- Local storage
CREATE TABLE paimon_mv_source
ENGINE = PaimonLocal('/path/to/paimon/table')
SETTINGS
    paimon_incremental_read = 1,
    paimon_keeper_path = '/clickhouse/tables/{uuid}',
    paimon_replica_name = '{replica}',
    paimon_metadata_refresh_interval_sec = 1;

-- S3 storage (the `Paimon` engine defaults to the S3 implementation when no `disk` is specified)
CREATE TABLE paimon_mv_source
ENGINE = Paimon('http://minio:9000/bucket/path/to/table', 'access_key', 'secret_key')
SETTINGS
    paimon_incremental_read = 1,
    paimon_keeper_path = '/clickhouse/tables/{uuid}',
    paimon_replica_name = '{replica}',
    paimon_metadata_refresh_interval_sec = 1;
```

`paimon_metadata_refresh_interval_sec` sets the background metadata refresh interval in seconds. When greater than 0, a background task periodically pulls the latest snapshot and schema from object storage, so that the MV refresh cycle can see newly committed data without waiting for a query to trigger the metadata update. Default is 30. Use cautiously on many tables to avoid excessive object storage and Keeper I/O.

**Step 2 — Create the MergeTree destination table (schema cloned from the Paimon table):**

```sql
CREATE TABLE paimon_mv_dest AS paimon_mv_source
ENGINE = MergeTree()
ORDER BY tuple();
```

**Step 3 — Create the refreshable Materialized View:**

```sql
CREATE MATERIALIZED VIEW paimon_mv
REFRESH EVERY 10 SECOND
APPEND
TO paimon_mv_dest
AS SELECT * FROM paimon_mv_source;
```

Every 10 seconds the MV fires a `SELECT * FROM paimon_mv_source`, which returns only the rows added since the last committed snapshot, and appends them to `paimon_mv_dest`.

**Cleanup:**

```sql
SYSTEM STOP VIEW paimon_mv;
DROP VIEW IF EXISTS paimon_mv SYNC;
DROP TABLE IF EXISTS paimon_mv_dest SYNC;
DROP TABLE IF EXISTS paimon_mv_source SYNC;
```

<Note>
Stop the MV before dropping it to prevent background refresh from blocking DDL operations.
</Note>

## Limitations {#limitations}

- Incremental read requires Keeper (ZooKeeper) to be configured.
- Incremental read requires `paimon_keeper_path` to be set and unique per table.
- `paimon_replica_name` must be unique per replica within the same Keeper path.
- Incremental read uses at-most-once delivery: the committed snapshot is advanced when data files are collected, before the data is actually consumed. If the query fails after file collection, the skipped snapshots will not be re-read on retry.
- The table engine is read-only; data modification is not supported.
- Incremental read does not handle historical data deletions from the Paimon source. If upstream Paimon data is deleted or updated, the corresponding rows already written to a ClickHouse MergeTree destination table will not be automatically removed. You must manually issue `ALTER TABLE ... DELETE` on the MergeTree table to clean up stale data.
- The first incremental read returns every row of the current snapshot. After that, an incremental read delivers the rows of `APPEND` snapshots only, like Paimon's streaming read of an append table: `COMPACT`, `OVERWRITE` and `ANALYZE` snapshots are skipped. Paimon commits every write that deletes or rewrites data files as `OVERWRITE` (`INSERT OVERWRITE`, `TRUNCATE`, and the copy-on-write rewrites of `DELETE`, `UPDATE` and of a `MERGE INTO` that updates or deletes rows), so the rows such a commit writes, such as the new versions of updated rows, are not delivered, and a warning is logged for every skipped `OVERWRITE` snapshot. With `paimon_incremental_read_append_overwrite = 1` they are delivered, like with Paimon's `streaming-read-append-overwrite`, together with the unchanged rows of every data file the commit rewrote, except for the data files that a later snapshot read by the same query removes. `COMPACT` snapshots are not read, so a query that reads an `APPEND` snapshot, a `COMPACT` that merges the file it added and an `OVERWRITE` that rewrites the merged file returns the rows of both the original and the rewritten file: the unchanged rows appear twice in its result, and the changed ones in their old and new versions. `paimon_target_snapshot_id` still returns the delta of any snapshot.
- After the first incremental read, a snapshot with a commit kind that ClickHouse does not know fails the incremental read, and every later one fails too until ClickHouse is upgraded or the cursor is moved past the snapshot in Keeper, as the error message describes.
- If the underlying Paimon table is dropped and recreated at the same object-storage path (e.g. via Flink or Spark), you must `DROP` and re-`CREATE` the corresponding ClickHouse table. ClickHouse detects the recreation by comparing the schema-0 creation timestamp and raises an error; the stale ClickHouse table cannot be used until it is recreated.
- Fields inside a `ROW` column are matched to data files by name, not by Paimon field id. Reading a data file written before a field inside a `ROW` was renamed, or before such a field was dropped and another one with the same name (compared case-insensitively) was added, therefore throws: the result would contain `NULL` for the renamed field and the dropped field's values for the re-added one. Adding and dropping fields is supported. Rewriting the table with the current schema in Paimon, for example with `INSERT OVERWRITE <table> SELECT * FROM <table>`, makes the snapshots created after it readable. An incremental read that reaches such a data file throws without advancing its cursor. To move on, wait until Paimon expires the snapshots committed before the change, or abandon them by moving the cursor to the last of them, which drops every snapshot not yet consumed up to it (see [When a snapshot cannot be read](#when-a-snapshot-cannot-be-read)).

## Aliases {#aliases}

The `Paimon` table engine auto-detects the storage backend from the `disk` setting and dispatches to `PaimonS3`, `PaimonAzure`, or `PaimonLocal` accordingly. When no `disk` is specified, it defaults to the `PaimonS3` implementation.

## Virtual Columns {#virtual-columns}

- `_path` — Path to the file. Type: `LowCardinality(String)`.
- `_file` — Name of the file. Type: `LowCardinality(String)`.
- `_size` — Size of the file in bytes. Type: `Nullable(UInt64)`. If the file size is unknown, the value is `NULL`.
- `_time` — Last modified time of the file. Type: `Nullable(DateTime)`. If the time is unknown, the value is `NULL`.
- `_etag` — The etag of the file. Type: `LowCardinality(String)`. If the etag is unknown, the value is `NULL`.

## Data Types supported {#data-types-supported}

| Paimon Data Type | ClickHouse Data Type |
|-------|--------|
|BOOLEAN     |Bool      |
|TINYINT     |Int8      |
|SMALLINT     |Int16      |
|INTEGER     |Int32      |
|BIGINT     |Int64      |
|FLOAT     |Float32      |
|DOUBLE     |Float64      |
|STRING,VARCHAR,BYTES,VARBINARY     |String      |
|DATE     |Date32      |
|TIME(p),TIME     |Int64      |
|TIMESTAMP(p) WITH LOCAL TIME ZONE     |DateTime64(p)      |
|TIMESTAMP(p)     |DateTime64(p, 'UTC')      |
|CHAR(n)     |FixedString(n)      |
|BINARY(n)     |FixedString(n)      |
|DECIMAL(P,S)     |Decimal(P,S)      |
|ARRAY     |Array      |
|MAP     |Map    |
|ROW     |Tuple      |

## Partition supported {#partition-supported}

Data types supported in Paimon partition keys:
* `CHAR`
* `VARCHAR`
* `BOOLEAN`
* `DECIMAL`
* `TINYINT`
* `SMALLINT`
* `INTEGER`
* `DATE`
* `TIME`
* `TIMESTAMP`
* `TIMESTAMP WITH LOCAL TIME ZONE`
* `BIGINT`
* `FLOAT`
* `DOUBLE`
)DOCS_MD",
            .syntax = "ENGINE = Paimon(url [, access_key_id, secret_access_key])",
            .related = {"PaimonS3", "PaimonAzure", "PaimonHDFS", "PaimonLocal", "Iceberg", "DeltaLake"}});

#if USE_AWS_S3
    /// Register PaimonS3 engine
    factory.registerStorage(
        PaimonS3Definition::storage_engine_name,
        [&](const StorageFactory::Arguments & args)
        {
            check_paimon_storage_engine_enabled(args);
            const auto storage_settings = getDataLakeStorageSettings(*args.storage_def);
            const auto disk_name = storage_settings && (*storage_settings)[DataLakeStorageSetting::disk].changed
                ? (*storage_settings)[DataLakeStorageSetting::disk].value
                : "";

            StorageObjectStorageConfigurationPtr configuration;
            if (!disk_name.empty())
            {
                auto disk = getDiskForDataLake(
                    disk_name, args.getLocalContext(), isReplayedTableDefinition(args.mode, args.query, args.getLocalContext()));
                switch (disk->getObjectStorage()->getType())
                {
                    case ObjectStorageType::S3:
                        configuration = std::make_shared<StorageS3PaimonConfiguration>(storage_settings);
                        break;
                    default:
                        throw Exception(
                            ErrorCodes::BAD_ARGUMENTS,
                            "Unsupported disk type for {}: {}",
                            PaimonS3Definition::storage_engine_name,
                            disk->getObjectStorage()->getType());
                }
            }
            else
                configuration = std::make_shared<StorageS3PaimonConfiguration>(storage_settings);
            expandPaimonKeeperMacrosIfNeeded(args, storage_settings);
            return createStorageObjectStorage(args, configuration);
        },
        DataLake::withSecretSettings(s3TableEngineSecretArguments()),
        {
            .supports_settings = true,
            .supports_schema_inference = true,
            .source_access_type = AccessTypeObjects::Source::S3,
            .named_collection_argument = true,
            .has_builtin_setting_fn = DataLakeStorageSettings::hasBuiltin,
        },
        Documentation{
            .description = "Provides a read-only integration with existing Apache Paimon tables stored in Amazon S3 or S3-compatible object storage. "
                "This engine is experimental: enable it with the `enable_paimon_storage_engine` setting.",
            .syntax = "ENGINE = PaimonS3(url [, access_key_id, secret_access_key])",
            .related = {"Paimon"}});
#endif

#if USE_AZURE_BLOB_STORAGE
    /// Register PaimonAzure engine
    factory.registerStorage(
        PaimonAzureDefinition::storage_engine_name,
        [&](const StorageFactory::Arguments & args)
        {
            check_paimon_storage_engine_enabled(args);
            const auto storage_settings = getDataLakeStorageSettings(*args.storage_def);
            const auto disk_name = storage_settings && (*storage_settings)[DataLakeStorageSetting::disk].changed
                ? (*storage_settings)[DataLakeStorageSetting::disk].value
                : "";

            StorageObjectStorageConfigurationPtr configuration;
            if (!disk_name.empty())
            {
                auto disk = getDiskForDataLake(
                    disk_name, args.getLocalContext(), isReplayedTableDefinition(args.mode, args.query, args.getLocalContext()));
                switch (disk->getObjectStorage()->getType())
                {
                    case ObjectStorageType::Azure:
                        configuration = std::make_shared<StorageAzurePaimonConfiguration>(storage_settings);
                        break;
                    default:
                        throw Exception(
                            ErrorCodes::BAD_ARGUMENTS,
                            "Unsupported disk type for {}: {}",
                            PaimonAzureDefinition::storage_engine_name,
                            disk->getObjectStorage()->getType());
                }
            }
            else
                configuration = std::make_shared<StorageAzurePaimonConfiguration>(storage_settings);
            expandPaimonKeeperMacrosIfNeeded(args, storage_settings);
            return createStorageObjectStorage(args, configuration);
        },
        DataLake::withSecretSettings(azureTableEngineSecretArguments()),
        {
            .supports_settings = true,
            .supports_schema_inference = true,
            .source_access_type = AccessTypeObjects::Source::AZURE,
            .named_collection_argument = true,
            .has_builtin_setting_fn = DataLakeStorageSettings::hasBuiltin,
        },
        Documentation{
            .description = "Provides a read-only integration with existing Apache Paimon tables stored in Microsoft Azure Blob Storage. "
                "This engine is experimental: enable it with the `enable_paimon_storage_engine` setting.",
            .syntax = "ENGINE = PaimonAzure(connection_string | storage_account_url, container_name, blobpath)",
            .related = {"Paimon"}});
#endif

#if USE_HDFS
    /// Register PaimonHDFS engine
    factory.registerStorage(
        PaimonHDFSDefinition::storage_engine_name,
        [&](const StorageFactory::Arguments & args)
        {
            check_paimon_storage_engine_enabled(args);
            const auto storage_settings = getDataLakeStorageSettings(*args.storage_def);
            auto configuration = std::make_shared<StorageHDFSPaimonConfiguration>(storage_settings);
            expandPaimonKeeperMacrosIfNeeded(args, storage_settings);
            return createStorageObjectStorage(args, configuration);
        },
        DataLake::withSecretSettings(hdfsSecretArguments()),
        {
            .supports_settings = true,
            .supports_schema_inference = true,
            .source_access_type = AccessTypeObjects::Source::HDFS,
            .named_collection_argument = true,
            .has_builtin_setting_fn = DataLakeStorageSettings::hasBuiltin,
        },
        Documentation{
            .description = "Provides a read-only integration with existing Apache Paimon tables stored in HDFS. "
                "This engine is experimental: enable it with the `enable_paimon_storage_engine` setting.",
            .syntax = "ENGINE = PaimonHDFS(uri)",
            .related = {"Paimon"}});
#endif

    /// Register PaimonLocal engine
    factory.registerStorage(
        PaimonLocalDefinition::storage_engine_name,
        [&](const StorageFactory::Arguments & args)
        {
            check_paimon_storage_engine_enabled(args);
            const auto storage_settings = getDataLakeStorageSettings(*args.storage_def);
            const auto disk_name = storage_settings && (*storage_settings)[DataLakeStorageSetting::disk].changed
                ? (*storage_settings)[DataLakeStorageSetting::disk].value
                : "";

            StorageObjectStorageConfigurationPtr configuration;
            if (!disk_name.empty())
            {
                auto disk = getDiskForDataLake(
                    disk_name, args.getLocalContext(), isReplayedTableDefinition(args.mode, args.query, args.getLocalContext()));
                switch (disk->getObjectStorage()->getType())
                {
                    case ObjectStorageType::Local:
                        configuration = std::make_shared<StorageLocalPaimonConfiguration>(storage_settings);
                        break;
                    default:
                        throw Exception(
                            ErrorCodes::BAD_ARGUMENTS,
                            "Unsupported disk type for {}: {}",
                            PaimonLocalDefinition::storage_engine_name,
                            disk->getObjectStorage()->getType());
                }
            }
            else
                configuration = std::make_shared<StorageLocalPaimonConfiguration>(storage_settings);
            expandPaimonKeeperMacrosIfNeeded(args, storage_settings);
            return createStorageObjectStorage(args, configuration);
        },
        DataLake::withSecretSettings(SecretArgumentsSpec{}),
        {
            .supports_settings = true,
            .supports_schema_inference = true,
            .source_access_type = AccessTypeObjects::Source::FILE,
            .named_collection_argument = true,
            .has_builtin_setting_fn = DataLakeStorageSettings::hasBuiltin,
        },
        Documentation{
            .description = "Provides a read-only integration with existing Apache Paimon tables stored on the local filesystem. "
                "This engine is experimental: enable it with the `enable_paimon_storage_engine` setting.",
            .syntax = "ENGINE = PaimonLocal(path)",
            .related = {"Paimon"}});
}

#endif


#if USE_PARQUET && USE_DELTA_KERNEL_RS
void registerStorageDeltaLake(StorageFactory & factory);
void registerStorageDeltaLake(StorageFactory & factory)
{
#if USE_AWS_S3
    factory.registerStorage(
        DeltaLakeDefinition::storage_engine_name,
        [&](const StorageFactory::Arguments & args)
        {
            const auto storage_settings = getDataLakeStorageSettings(*args.storage_def);
            const auto disk_name = storage_settings && (*storage_settings)[DataLakeStorageSetting::disk].changed
                ? (*storage_settings)[DataLakeStorageSetting::disk].value
                : "";

            StorageObjectStorageConfigurationPtr configuration;
            if (!disk_name.empty())
            {
                auto disk = getDiskForDataLake(
                    disk_name, args.getLocalContext(), isReplayedTableDefinition(args.mode, args.query, args.getLocalContext()));
                switch (disk->getObjectStorage()->getType())
                {
                    case ObjectStorageType::S3:
                    {
                        configuration = std::make_shared<StorageS3DeltaLakeConfiguration>(storage_settings);
                        break;
                    }
#if USE_AZURE_BLOB_STORAGE
                    case ObjectStorageType::Azure:
                        configuration = std::make_shared<StorageAzureDeltaLakeConfiguration>(storage_settings);
                        break;
#endif
                    case ObjectStorageType::Local:
                        configuration = std::make_shared<StorageLocalDeltaLakeConfiguration>(storage_settings);
                        break;
                    default:
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported disk type for {}: {}", DeltaLakeDefinition::storage_engine_name, disk->getObjectStorage()->getType());
                }
            }
            else
                configuration = std::make_shared<StorageS3DeltaLakeConfiguration>(storage_settings);

            return createStorageObjectStorage(args, configuration);
        },
        DataLake::withSecretSettings(s3TableEngineSecretArguments()),
        {
            .supports_settings = true,
            .supports_schema_inference = true,
            .source_access_type = AccessTypeObjects::Source::S3,
            .named_collection_argument = true,
            .has_builtin_setting_fn = DataLakeStorageSettings::hasBuiltin,
        },
        Documentation{
            .description = R"DOCS_MD(
# DeltaLake table engine

This engine provides an integration with existing [Delta Lake](https://github.com/delta-io/delta) tables in S3, GCP and Azure storage and supports both reads and writes (writes for S3 and GCS from v25.10, for Azure from v26.9).

## Create a DeltaLake table {#create-table}

By default the Delta Lake table must already exist in S3, GCP or Azure storage, and the commands below attach to it without DDL column definitions. With `allow_delta_lake_create_table = 1`, a `CREATE TABLE` with explicit columns against a location that has no `_delta_log` instead creates a new Delta Lake table by writing the initial commit through `delta-kernel-rs` (creating a partitioned table is not supported yet), and inside a Unity `DataLakeCatalog` database the table is also registered in the catalog.

<Tabs>
<Tab title="S3">

**Syntax**

```sql
CREATE TABLE table_name
ENGINE = DeltaLake(url, [aws_access_key_id, aws_secret_access_key,] [extra_credentials])
```

**Engine parameters**

- `url` — Bucket url with path to the existing Delta Lake table.
- `aws_access_key_id`, `aws_secret_access_key` - Long-term credentials for the [AWS](https://aws.amazon.com/) account user.  You can use these to authenticate your requests. Parameter is optional. If credentials are not specified, they are used from the configuration file.
- `extra_credentials` - Optional. Used to pass a `role_arn` for role-based access in ClickHouse Cloud. See [Secure S3](/products/cloud/guides/data-sources/accessing-s3-data-securely) for configuration steps.

Engine parameters can be specified using [Named Collections](/concepts/features/configuration/server-config/named-collections).

**Example**

```sql
CREATE TABLE deltalake
ENGINE = DeltaLake('http://mars-doc-test.s3.amazonaws.com/clickhouse-bucket-3/test_table/', 'ABC123', 'Abc+123')
```

Using named collections:

```xml
<clickhouse>
    <named_collections>
        <deltalake_conf>
            <url>http://mars-doc-test.s3.amazonaws.com/clickhouse-bucket-3/</url>
            <access_key_id>ABC123</access_key_id>
            <secret_access_key>Abc+123</secret_access_key>
        </deltalake_conf>
    </named_collections>
</clickhouse>
```

```sql
CREATE TABLE deltalake
ENGINE = DeltaLake(deltalake_conf, filename = 'test_table')
```
</Tab>

<Tab title="GCP">

**Syntax**

```sql
-- Using HTTPS URL (recommended)
CREATE TABLE table_name
ENGINE = DeltaLake('https://storage.googleapis.com/<bucket>/<path>/', '<access_key_id>', '<secret_access_key>')
```

<Note title="Unsupported gsutil URI">
gsutil URI such as `gs://clickhouse-docs-example-bucket` is not supported, please use a URL starting `https://storage.googleapis.com`
</Note>

**Arguments**

- `url` — GCS bucket URL to the Delta Lake table. Must use `https://storage.googleapis.com/<bucket>/<path>/`
   format (the GCS XML API endpoint), or `gs://<bucket>/<path>/` which is auto-converted.
- `access_key_id` — GCS Access Key. Create via Google Cloud Console → Cloud Storage → Settings → Interoperability.
- `secret_access_key` — GCS secret.

**Named collections**

You can also use named collections.
For example:

```sql
CREATE NAMED COLLECTION gcs_creds AS
access_key_id = '<access_key>',
secret_access_key = '<secret>';

CREATE TABLE gcpDeltaLake
ENGINE = DeltaLake(gcs_creds, url = 'https://storage.googleapis.com/<bucket>/<path>')
```

</Tab>

<Tab title="Azure">

**Syntax**

```sql
-- Account key
CREATE TABLE table_name
ENGINE = DeltaLakeAzure(connection_string|storage_account_url, container_name, blobpath, [account_name, account_key, format])

-- Workload identity (mutually exclusive with account_name / account_key)
CREATE TABLE table_name
ENGINE = DeltaLakeAzure(storage_account_url, container_name, blobpath, extra_credentials(client_id=, tenant_id=) [, format])
```

**Arguments**

- `connection_string` — Azure connection string
- `storage_account_url` — Azure storage account URL (e.g., https://account.blob.core.windows.net)
- `container_name` — Azure container name
- `blobpath` — Path to the Delta Lake table within the container
- `account_name` — Azure storage account name
- `account_key` — Azure storage account key
- `extra_credentials` — Optional alternative to `account_name` / `account_key`. Use `client_id` and `tenant_id` for Azure workload identity authentication. Cannot be combined with account credentials. This is not the S3 `role_arn` form of `extra_credentials`.

`format` accepts only `Parquet`; any other value is rejected with `BAD_ARGUMENTS`. Omitting the argument or passing `auto` selects `Parquet`.

Data lake engines do not accept a `compression_method` (or `compression`) argument other than `auto` (the default; an empty string means the same) or `none`: the data files use the format's own internal codec, so the outer codec would be silently dropped on write and misinterpreted on read. Control file compression with the format-specific setting (for example, `output_format_parquet_compression_method`) instead.

Engine parameters can be specified using [Named Collections](/concepts/features/configuration/server-config/named-collections). Named collections accept the same `client_id` and `tenant_id` keys.

**Workload identity**

The delta-kernel Azure path also requires environment variables:

- `AZURE_FEDERATED_TOKEN_FILE` — required (the projected token file, e.g. on AKS)
- `AZURE_TENANT_ID`, `AZURE_CLIENT_ID` — required unless passed via `extra_credentials` or a named collection
- `AZURE_AUTHORITY_HOST` — optional

Workload identity uses the server's own identity, so it is refused by default: each session that creates or queries the table needs `allow_server_credentials_in_user_queries` enabled, either with `SET` or in its settings profile.

```sql
SET allow_server_credentials_in_user_queries = 1;

CREATE NAMED COLLECTION azure_wi AS
    storage_account_url = 'https://<account>.blob.core.windows.net',
    container = 'mycontainer',
    blob_path = 'path/to/table',
    client_id = '<client-id>',
    tenant_id = '<tenant-id>';

CREATE TABLE azureDeltaLake
ENGINE = DeltaLakeAzure(azure_wi)
```

</Tab>
</Tabs>

## Write data using a DeltaLake table {#insert-data}

Once you have created a table using the DeltaLake table engine, you can insert data into it with:

```sql
SET allow_delta_lake_writes = 1;

INSERT INTO deltalake(id, firstname, lastname, gender, age)
VALUES (1, 'John', 'Smith', 'M', 32);
```

Delta Lake writes are a Beta feature disabled by default and must be enabled with `SET allow_delta_lake_writes = 1;` (available from version 26.7; on earlier versions use `SET allow_experimental_delta_lake_writes = 1;`).

<Note>
Writing using the table engine is supported only through delta kernel.
Writes work for S3 and GCS, and for Azure from version 26.9.
</Note>

Since version 26.12, an `INSERT` writes a checkpoint every `delta.checkpointInterval` commits (10 by default), so reading the table does not replay its whole log.

### Data cache {#data-cache}

The `DeltaLake` table engine and table function support data caching, the same as `S3`, `AzureBlobStorage`, `HDFS` storages. See ["S3 table engine"](/reference/engines/table-engines/integrations/s3#data-cache) for more details.

## Progress and estimated run time of a query {#query-progress}

A query that reads a Delta Lake table finds out how much it has to read from the Delta log, before it reads the data files. The totals are in the `total_rows_approx` and `total_bytes_approx` columns of `system.processes` and in the progress sent to the client, soon after the query starts, so the run time of the query can be estimated as `elapsed * total_rows_approx / read_rows`. The `max_estimated_execution_time` and `max_rows_to_read` settings check the same total number of rows.

The totals are reported once, when all the data files of the query are known, and they cover the data files left after:

- pruning by the values of the partition columns;
- pruning by the statistics of the data files recorded in the Delta log (`minValues`, `maxValues`, `nullCount`).

What is skipped later, while a data file is read, is still in the totals: row groups and pages skipped by the statistics and Bloom filters of the Parquet file, rows filtered out by `PREWHERE`, row groups skipped by the query condition cache. With a selective filter `read_rows` can therefore stay below `total_rows_approx`, and the estimate of the run time is then an upper bound.

- `total_rows_approx` is the sum of `numRecords` of the data files; the rows removed by deletion vectors are counted. It is reported only if every data file has `numRecords` in the Delta log. Otherwise the number of rows of the query is not known, and it is not reported at all, rather than as a sum over a part of the files.
- `total_bytes_approx` is the total size of the data files, which the Delta log always has. Use it when `total_rows_approx` is not known. It counts whole files, while `read_bytes` counts only the columns that the query reads, so compare it with `ProfileEvents['ObjectStorageFinishedObjectsBytes']`, the size of the data files that the query has finished reading: `elapsed * total_bytes_approx / ProfileEvents['ObjectStorageFinishedObjectsBytes']`.

If a query reads more data files than one listing batch holds (1000 by default for S3, see `s3_list_object_keys_size`), the totals take one more pass over the Delta log. The `delta_lake_report_scan_totals_upfront` setting turns this behaviour off: `total_rows_approx` then grows as the data files are opened. It also does so if the query has a filter on the `_path` or `_file` virtual columns, and if the read is distributed over a cluster.

## See also {#see-also}

- [deltaLake table function](/reference/functions/table-functions/deltalake)
)DOCS_MD",
            .syntax = "ENGINE = DeltaLake(url [, access_key_id, secret_access_key])",
            .related = {"DeltaLakeS3", "DeltaLakeAzure", "DeltaLakeLocal", "Iceberg", "Hudi"}});
    factory.registerStorage(
        DeltaLakeS3Definition::storage_engine_name,
        [&](const StorageFactory::Arguments & args)
        {
            const auto storage_settings = getDataLakeStorageSettings(*args.storage_def);
            const auto disk_name = storage_settings && (*storage_settings)[DataLakeStorageSetting::disk].changed
                ? (*storage_settings)[DataLakeStorageSetting::disk].value
                : "";

            StorageObjectStorageConfigurationPtr configuration;
            if (!disk_name.empty())
            {
                auto disk = getDiskForDataLake(
                    disk_name, args.getLocalContext(), isReplayedTableDefinition(args.mode, args.query, args.getLocalContext()));
                switch (disk->getObjectStorage()->getType())
                {
                case ObjectStorageType::S3:
                {
                    configuration = std::make_shared<StorageS3DeltaLakeConfiguration>(storage_settings);
                    break;
                }
                default:
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported disk type for {}: {}", DeltaLakeS3Definition::storage_engine_name, disk->getObjectStorage()->getType());
                }
            }
            else
                configuration = std::make_shared<StorageS3DeltaLakeConfiguration>(storage_settings);

            return createStorageObjectStorage(args, configuration);
        },
        DataLake::withSecretSettings(s3TableEngineSecretArguments()),
        {
            .supports_settings = true,
            .supports_schema_inference = true,
            .source_access_type = AccessTypeObjects::Source::S3,
            .named_collection_argument = true,
            .has_builtin_setting_fn = DataLakeStorageSettings::hasBuiltin,
        },
        Documentation{
            .description = "Provides an integration with existing Delta Lake tables stored in Amazon S3 or S3-compatible object storage, supporting both reads and writes.",
            .syntax = "ENGINE = DeltaLakeS3(url [, access_key_id, secret_access_key])",
            .related = {"DeltaLake"}});
#    endif
#    if USE_AZURE_BLOB_STORAGE
    factory.registerStorage(
        DeltaLakeAzureDefinition::storage_engine_name,
        [&](const StorageFactory::Arguments & args)
        {
            const auto storage_settings = getDataLakeStorageSettings(*args.storage_def);
            const auto disk_name = storage_settings && (*storage_settings)[DataLakeStorageSetting::disk].changed
                ? (*storage_settings)[DataLakeStorageSetting::disk].value
                : "";

            StorageObjectStorageConfigurationPtr configuration;
            if (!disk_name.empty())
            {
                auto disk = getDiskForDataLake(
                    disk_name, args.getLocalContext(), isReplayedTableDefinition(args.mode, args.query, args.getLocalContext()));
                switch (disk->getObjectStorage()->getType())
                {
                    case ObjectStorageType::Azure:
                        configuration = std::make_shared<StorageAzureDeltaLakeConfiguration>(storage_settings);
                        break;
                    default:
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported disk type for {}: {}", DeltaLakeAzureDefinition::storage_engine_name, disk->getObjectStorage()->getType());
                }
            }
            else
                configuration = std::make_shared<StorageAzureDeltaLakeConfiguration>(storage_settings);
            return createStorageObjectStorage(args, configuration);
        },
        DataLake::withSecretSettings(azureTableEngineSecretArguments()),
        {
            .supports_settings = true,
            .supports_schema_inference = true,
            .source_access_type = AccessTypeObjects::Source::AZURE,
            .named_collection_argument = true,
            .has_builtin_setting_fn = DataLakeStorageSettings::hasBuiltin,
        },
        Documentation{
            .description = "Provides an integration with existing Delta Lake tables stored in Microsoft Azure Blob Storage, supporting both reads and writes (writes from version 26.9).",
            .syntax = "ENGINE = DeltaLakeAzure(connection_string | storage_account_url, container_name, blobpath, [account_name, account_key, format])\n"
                      "ENGINE = DeltaLakeAzure(storage_account_url, container_name, blobpath, extra_credentials(client_id=, tenant_id=) [, format])",
            .related = {"DeltaLake"}});
#    endif
    factory.registerStorage(
        DeltaLakeLocalDefinition::storage_engine_name,
        [&](const StorageFactory::Arguments & args)
        {
            const auto storage_settings = getDataLakeStorageSettings(*args.storage_def);
            const auto disk_name = storage_settings && (*storage_settings)[DataLakeStorageSetting::disk].changed
                ? (*storage_settings)[DataLakeStorageSetting::disk].value
                : "";

            StorageObjectStorageConfigurationPtr configuration;
            if (!disk_name.empty())
            {
                auto disk = getDiskForDataLake(
                    disk_name, args.getLocalContext(), isReplayedTableDefinition(args.mode, args.query, args.getLocalContext()));
                switch (disk->getObjectStorage()->getType())
                {
                    case ObjectStorageType::Local:
                        configuration = std::make_shared<StorageLocalDeltaLakeConfiguration>(storage_settings);
                        break;
                    default:
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported disk type for {}: {}", DeltaLakeLocalDefinition::storage_engine_name, disk->getObjectStorage()->getType());
                }
            }
            else
                configuration = std::make_shared<StorageLocalDeltaLakeConfiguration>(storage_settings);
            return createStorageObjectStorage(args, configuration);
        },
        DataLake::withSecretSettings(SecretArgumentsSpec{}),
        {
            .supports_settings = true,
            .supports_schema_inference = true,
            .source_access_type = AccessTypeObjects::Source::FILE,
            .named_collection_argument = true,
            .has_builtin_setting_fn = StorageObjectStorageSettings::hasBuiltin,
        },
        Documentation{
            .description = "Provides an integration with Delta Lake tables stored on the local filesystem. Reads work out of the box; with `allow_delta_lake_create_table = 1` a `CREATE TABLE` with explicit columns against a location that has no `_delta_log` creates a new table (writing the initial commit), and `INSERT` requires `allow_delta_lake_writes = 1`.",
            .syntax = "ENGINE = DeltaLakeLocal(path)",
            .related = {"DeltaLake"}});
}
#endif

#if USE_LANCE
static ObjectStorageType getLanceDiskObjectStorageType(const DiskPtr & disk, std::string_view engine_name)
{
    try
    {
        return disk->getObjectStorage()->getType();
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::NOT_IMPLEMENTED)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Unsupported disk type for {}: {}",
                engine_name,
                disk->getDataSourceDescription().toString());

        throw;
    }
}

void registerStorageLance(StorageFactory & factory);
void registerStorageLance(StorageFactory & factory)
{
    auto check_lance_enabled = [](const StorageFactory::Arguments & args)
    {
        /// A full-definition `ATTACH TABLE ... ENGINE = Lance...` is a fresh definition too, so it is gated as well.
        if (!isReplayedTableDefinition(args.mode, args.query, args.getLocalContext())
            && !args.getLocalContext()->getSettingsRef()[Setting::enable_lance])
        {
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "`Lance` table engines are experimental. Set `enable_lance` to enable them");
        }
    };

#if USE_AWS_S3
    factory.registerStorage(
        LanceS3Definition::storage_engine_name,
        [check_lance_enabled](const StorageFactory::Arguments & args)
        {
            check_lance_enabled(args);
            const auto storage_settings = getDataLakeStorageSettings(*args.storage_def);
            const auto disk_name = storage_settings && (*storage_settings)[DataLakeStorageSetting::disk].changed
                ? (*storage_settings)[DataLakeStorageSetting::disk].value
                : "";

            StorageObjectStorageConfigurationPtr configuration;
            if (!disk_name.empty())
            {
                auto disk = getDiskForDataLake(
                    disk_name, args.getLocalContext(), isReplayedTableDefinition(args.mode, args.query, args.getLocalContext()));
                const auto object_storage_type = getLanceDiskObjectStorageType(disk, LanceS3Definition::storage_engine_name);
                switch (object_storage_type)
                {
                    case ObjectStorageType::S3:
                        configuration = std::make_shared<StorageS3LanceConfiguration>(storage_settings);
                        break;
                    default:
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported disk type for {}: {}", LanceS3Definition::storage_engine_name, object_storage_type);
                }
            }
            else
                configuration = std::make_shared<StorageS3LanceConfiguration>(storage_settings);

            return createStorageObjectStorage(args, configuration);
        },
        DataLake::withSecretSettings(s3TableEngineSecretArguments()),
        {
            .supports_settings = true,
            .supports_schema_inference = true,
            .source_access_type = AccessTypeObjects::Source::S3,
            .has_builtin_setting_fn = DataLakeStorageSettings::hasBuiltin,
        },
        Documentation{
            .description = "Provides a read-only integration with existing Lance datasets stored in Amazon S3 or S3-compatible object storage. "
                "This engine is experimental: enable it with the `enable_lance` setting.",
            .syntax = "ENGINE = LanceS3(url [, NOSIGN | access_key_id, secret_access_key [, session_token]])",
            .related = {"LanceLocal", "IcebergS3", "DeltaLakeS3", "PaimonS3"}});
#endif

    factory.registerStorage(
        LanceLocalDefinition::storage_engine_name,
        [check_lance_enabled](const StorageFactory::Arguments & args)
        {
            check_lance_enabled(args);
            const auto storage_settings = getDataLakeStorageSettings(*args.storage_def);
            const auto disk_name = storage_settings && (*storage_settings)[DataLakeStorageSetting::disk].changed
                ? (*storage_settings)[DataLakeStorageSetting::disk].value
                : "";

            StorageObjectStorageConfigurationPtr configuration;
            if (!disk_name.empty())
            {
                auto disk = getDiskForDataLake(
                    disk_name, args.getLocalContext(), isReplayedTableDefinition(args.mode, args.query, args.getLocalContext()));
                const auto object_storage_type = getLanceDiskObjectStorageType(disk, LanceLocalDefinition::storage_engine_name);
                switch (object_storage_type)
                {
                    case ObjectStorageType::Local:
                        configuration = std::make_shared<StorageLocalLanceConfiguration>(storage_settings);
                        break;
                    default:
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported disk type for {}: {}", LanceLocalDefinition::storage_engine_name, object_storage_type);
                }
            }
            else
                configuration = std::make_shared<StorageLocalLanceConfiguration>(storage_settings);

            return createStorageObjectStorage(args, configuration);
        },
        DataLake::withSecretSettings(SecretArgumentsSpec{}),
        {
            .supports_settings = true,
            .supports_schema_inference = true,
            .source_access_type = AccessTypeObjects::Source::FILE,
            .has_builtin_setting_fn = DataLakeStorageSettings::hasBuiltin,
        },
        Documentation{
            .description = "Provides a read-only integration with existing Lance datasets stored on the local filesystem. "
                "This engine is experimental: enable it with the `enable_lance` setting.",
            .syntax = "ENGINE = LanceLocal(path)",
            .related = {"LanceS3", "IcebergLocal", "DeltaLakeLocal", "PaimonLocal"}});
}
#endif

void registerStorageHudi(StorageFactory & factory);
void registerStorageHudi(StorageFactory & factory)
{
#if USE_AWS_S3
    factory.registerStorage(
        HudiDefinition::storage_engine_name,
        [&](const StorageFactory::Arguments & args)
        {
            const auto storage_settings = getDataLakeStorageSettings(*args.storage_def);
            auto configuration = std::make_shared<StorageS3HudiConfiguration>(storage_settings);
            return createStorageObjectStorage(args, configuration);
        },
        DataLake::withSecretSettings(s3TableEngineSecretArguments()),
        {
            .supports_settings = false,
            .supports_schema_inference = true,
            .source_access_type = AccessTypeObjects::Source::S3,
            .named_collection_argument = true,
            .has_builtin_setting_fn = DataLakeStorageSettings::hasBuiltin,
        },
        Documentation{
            .description = R"DOCS_MD(
This engine provides a read-only integration with existing Apache [Hudi](https://hudi.apache.org/) tables in Amazon S3.

## Create table {#create-table}

Note that the Hudi table must already exist in S3, this command does not take DDL parameters to create a new table.

```sql
CREATE TABLE hudi_table
    ENGINE = Hudi(url, [aws_access_key_id, aws_secret_access_key,] [extra_credentials])
```

**Engine parameters**

- `url` — Bucket url with the path to an existing Hudi table.
- `aws_access_key_id`, `aws_secret_access_key` - Long-term credentials for the [AWS](https://aws.amazon.com/) account user.  You can use these to authenticate your requests. Parameter is optional. If credentials are not specified, they are used from the configuration file.
- `extra_credentials` - Optional. Used to pass a `role_arn` for role-based access in ClickHouse Cloud. See [Secure S3](/products/cloud/guides/data-sources/accessing-s3-data-securely) for configuration steps.

Engine parameters can be specified using [Named Collections](/concepts/features/configuration/server-config/named-collections).

**Example**

```sql
CREATE TABLE hudi_table ENGINE=Hudi('http://mars-doc-test.s3.amazonaws.com/clickhouse-bucket-3/test_table/', 'ABC123', 'Abc+123')
```

Using named collections:

```xml
<clickhouse>
    <named_collections>
        <hudi_conf>
            <url>http://mars-doc-test.s3.amazonaws.com/clickhouse-bucket-3/</url>
            <access_key_id>ABC123</access_key_id>
            <secret_access_key>Abc+123</secret_access_key>
        </hudi_conf>
    </named_collections>
</clickhouse>
```

```sql
CREATE TABLE hudi_table ENGINE=Hudi(hudi_conf, filename = 'test_table')
```

## Limitations {#limitations}

Merge-on-Read is not implemented: the log files of a Merge-on-Read table are not read. Reading a table whose latest file slices have log files, that is changes written after the last compaction, therefore throws `NOT_IMPLEMENTED` instead of returning the values from before those changes. Schema inference throws for such a table too. Copy-on-Write tables and Merge-on-Read tables without such log files, for example right after a compaction in Hudi, are read as usual.

## See also {#see-also}

- [hudi table function](/reference/functions/table-functions/hudi)
)DOCS_MD",
            .syntax = "ENGINE = Hudi(url [, access_key_id, secret_access_key])",
            .related = {"Iceberg", "DeltaLake"}});
#endif
    UNUSED(factory);
}
}
