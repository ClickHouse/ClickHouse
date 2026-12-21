#include "config.h"

#include <Core/FormatFactorySettings.h>
#include <Core/BaseSettings.h>
#include <Core/Settings.h>
#include <Core/SettingsQuirks.h>
#include <Core/UUID.h>
#include <Common/Macros.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/DDLTask.h>
#include <Parsers/ASTCreateQuery.h>
#include <Formats/FormatFactory.h>
#include <IO/parseURI.h>
#include <Storages/ObjectStorage/Azure/AzureSecretArguments.h>
#include <Storages/ObjectStorage/S3/S3SecretArguments.h>
#include <Storages/ObjectStorageQueue/AzureQueue_fwd.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueMoveDestinationAccess.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueSettings.h>
#include <Storages/ObjectStorageQueue/S3Queue_fwd.h>
#include <Storages/ObjectStorageQueue/StorageObjectStorageQueue.h>
#include <Storages/StorageFactory.h>
#include <Storages/StreamingSQLSecurity.h>
#include <Common/NamedCollections/NamedCollections.h>
#include <Interpreters/Context.h>
#include <Databases/DatabaseReplicatedHelpers.h>
#include <Databases/IDatabase.h>
#include <Poco/URI.h>

#if USE_AWS_S3
#include <IO/S3Common.h>
#include <Storages/ObjectStorage/S3/Configuration.h>
#endif

#if USE_AZURE_BLOB_STORAGE
#include <Storages/ObjectStorage/Azure/Configuration.h>
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int SUPPORT_IS_DISABLED;
}

namespace Setting
{
    extern const SettingsString s3queue_default_zookeeper_path;
    extern const SettingsBool enable_object_storage_queue_hive_partitioning;
    extern const SettingsBool s3_allow_server_credentials_in_user_queries;
    extern const SettingsS3UriStyle s3_uri_style;
}

namespace ObjectStorageQueueSetting
{
    extern const ObjectStorageQueueSettingsObjectStorageQueueMode mode;
    extern const ObjectStorageQueueSettingsBool use_hive_partitioning;
}

namespace
{

#if USE_AWS_S3
ObjectStorageQueueTableMetadata::Source getQueueSource(const StorageS3Configuration & configuration, const ContextPtr & context)
{
    /// `S3::URI` keeps the user info in the endpoint or the bucket name, so such a URL is parsed again without it.
    auto url = configuration.url;
    if (!url.uri.getUserInfo().empty())
    {
        Poco::URI uri = url.uri;
        uri.setUserInfo("");
        url = S3::URI(
            uri.toString(),
            /*allow_archive_path_syntax*/ false,
            /*keep_presigned_query_parameters*/ true,
            /*uri_style*/ context->getSettingsRef()[Setting::s3_uri_style]);
    }
    return {configuration.getTypeName(), url.endpoint, url.bucket, configuration.getRawPath().path};
}
#endif

#if USE_AZURE_BLOB_STORAGE
ObjectStorageQueueTableMetadata::Source getQueueSource(const StorageAzureConfiguration & configuration, const ContextPtr &)
{
    String endpoint = configuration.getConnectionURLWithoutQuery();
    const Poco::URI uri = parseURI(endpoint);
    if (uri.getScheme() != "http" && uri.getScheme() != "https")
        return {};
    return {configuration.getTypeName(), std::move(endpoint), configuration.getContainer(), configuration.getRawPath().path};
}
#endif

}

template <typename Configuration>
StoragePtr createQueueStorage(const StorageFactory::Arguments & args)
{
    auto & engine_args = args.engine_args;
    if (engine_args.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "External data source must have arguments");

    auto configuration = std::make_shared<Configuration>();
    configuration->is_replayed_definition = isReplayedTableDefinition(args.mode, args.query, args.getLocalContext());
    /// Parse with the create context so a `SETTINGS s3_allow_server_credentials_in_user_queries = 1` on the
    /// `CREATE` is honored (see `StorageS3Configuration::fromAST`); the processing context stays global below.
    StorageObjectStorageConfiguration::initialize(*configuration, args.engine_args, args.getLocalContext(), false, &args.table_id);

    // Use format settings from global server context + settings from
    // the SETTINGS clause of the create query. Settings from current
    // session and user are ignored.
    std::optional<FormatSettings> format_settings;
    SettingsChanges format_settings_changes;

    /// A stored definition is not validated again.
    const bool is_attach = !isFreshDefinition(args.mode);

    if (isFreshDefinition(args.mode) && args.storage_def->settings)
    {
        auto database = DatabaseCatalog::instance().tryGetDatabase(args.table_id.database_name);
        const String database_engine = database ? database->getEngineName() : "";

        bool is_on_cluster = args.getLocalContext()->isDDLOrOnClusterInternal();
        bool is_replicated_database = args.getLocalContext()->isDDLOrOnClusterInternal() &&
            database_engine == "Replicated";

        /// Allow implicit {uuid} macros only for keeper_path in ON CLUSTER queries, if the UUID is explicit,
        /// or on `RESTORE`, which assigns the UUID of the table itself.
        bool allow_uuid_macro = is_on_cluster || is_replicated_database || args.query.has_uuid
            || args.mode == LoadingStrictnessLevel::RESTORE;

        /// `ObjectStorageQueueSettings` also takes the setting under its `s3queue_` alias.
        for (auto & path_setting : args.storage_def->settings->changes)
        {
            if (path_setting.name != "keeper_path" && path_setting.name != "s3queue_keeper_path")
                continue;

            /// This value is read before the settings are applied to `ObjectStorageQueueSettings`, so the
            /// value-less form `SETTINGS keeper_path` has not been rejected yet, and `safeGet` would report
            /// it as a `Bool` where a `String` was requested.
            if (path_setting.shorthand)
                BaseSettingsHelpers::throwValuelessSettingIsNotBool(path_setting.name);

            String path = path_setting.value.safeGet<String>();

            Macros::MacroExpansionInfo info;
            info.table_id = args.table_id;
            if (!allow_uuid_macro)
                info.table_id.uuid = UUIDHelpers::Nil;

            {
                /// Some fields (e.g.: level) in MacroExpansionInfo are modified during macro expansion.
                /// Let's make a copy, so the next call won't interfere with this one.
                auto info_copy = info;
                /// Make sure that {uuid} macro is allowed, if present.
                args.getContext()->getMacros()->expand(path, info_copy);
            }

            /// Actually expand all the macros except {uuid} macro.
            info.expand_special_macros_only = true;
            path_setting.value = Field(args.getContext()->getMacros()->expand(path, info));
        }
    }

    auto queue_settings = std::make_unique<ObjectStorageQueueSettings>();
    if (args.storage_def->settings)
    {
        queue_settings->loadFromQuery(*args.storage_def, is_attach, args.table_id);

        /// The legacy `s3queue_` prefix is stripped first, so prefixed format settings reach the parser
        /// (`loadFromQuery` strips it only on a local copy of the changes).
        SettingsChanges format_changes = ObjectStorageQueueSettings::normalizeChanges(args.storage_def->settings->changes);
        /// `Settings` cannot check the valueless form of a queue setting it does not have.
        std::erase_if(format_changes, [](const SettingChange & change)
        {
            return ObjectStorageQueueSettings::hasBuiltin(change.name) && !Settings::hasBuiltin(change.name);
        });
        Settings settings = args.getContext()->getSettingsCopy();
        settings.applyChanges(format_changes);
        doSettingsSanityCheckClamp(settings, getLogger("SettingsSanity"));
        format_settings = getFormatSettings(args.getContext(), settings);
        format_settings_changes = ObjectStorageQueueSettings::getFormatSettingsChanges(settings);
    }
    else
    {
        format_settings = getFormatSettings(args.getContext());
        format_settings_changes = ObjectStorageQueueSettings::getFormatSettingsChanges(args.getContext()->getSettingsRef());
    }

    if ((*queue_settings)[ObjectStorageQueueSetting::use_hive_partitioning])
    {
        if (!is_attach &&
            !args.getLocalContext()->getSettingsRef()[Setting::enable_object_storage_queue_hive_partitioning])
        {
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                            "Experimental 'use_hive_partitioning' setting is not enabled "
                            "(the setting 'enable_object_storage_queue_hive_partitioning')");
        }
    }

    auto source = getQueueSource(*configuration, args.getLocalContext());

    /// In `exclusive` mode there is no coordination through Keeper: each server keeps the list of
    /// processed files only in its own memory. If two servers read the same path, both will read
    /// every file and every row will be inserted twice. So each server needs its own path.
    /// But `ON CLUSTER` queries and `Replicated` databases send the same `CREATE` text to all
    /// servers. The `{replica}` macro solves this: one query text, a different path per server.
    /// The other modes need the opposite (the same path on all servers, because files in Keeper are
    /// named by file path), so this code runs only for `exclusive` mode.
    if ((*queue_settings)[ObjectStorageQueueSetting::mode] == ObjectStorageQueueMode::EXCLUSIVE)
    {
        Macros::MacroExpansionInfo info;
        info.expand_special_macros_only = true;

        const auto database = DatabaseCatalog::instance().getDatabase(args.table_id.database_name);

        /// Decided by the database engine alone, because the `ATTACH` on server startup has no DDL context.
        if (database->getEngineName() == "Replicated")
            info.replica = getReplicatedDatabaseReplicaName(database);
        else
            info.replica = Context::getGlobalContextInstance()->getMacros()->tryGetValue("replica");

        auto path = configuration->getPathForRead();
        path.path = args.getContext()->getMacros()->expand(path.path, info);
        configuration->setPathForRead(path);
        /// Each server reads own path but they share same keeper_path so they should be considered the same.
        source.path_pattern.clear();
    }

    source.from_named_collection = !configuration->named_collection_name.empty();

    /// The S3 client is built once in the storage constructor and reused by background threads, so the
    /// constructor needs the effective `s3_allow_server_credentials_in_user_queries` value from the CREATE
    /// query. The storage itself must keep the persistent global context (`args.getContext()`): it is held
    /// weakly by `WithContext` and used by background tasks, so a transient settings copy would expire.
    const bool allow_server_credentials_in_user_queries
        = args.getLocalContext()->getSettingsRef()[Setting::s3_allow_server_credentials_in_user_queries];
    const bool strict_metadata_check = (args.is_restore_from_backup && !isSecondaryDDLReplay(args.getLocalContext()))
        || !isReplayedTableDefinition(args.mode, args.query, args.getLocalContext());

    String definer_key_from_named_collection;
    const auto named_collection = configuration->named_collection;
    if (named_collection)
    {
#if USE_AWS_S3
        if constexpr (std::is_same_v<Configuration, StorageS3Configuration>)
            definer_key_from_named_collection
                = StreamingSQLSecurity::findKeyFromNamedCollection(*named_collection, *args.storage_def, {"url", "filename", "format"});
#endif
#if USE_AZURE_BLOB_STORAGE
        if constexpr (std::is_same_v<Configuration, StorageAzureConfiguration>)
            definer_key_from_named_collection = StreamingSQLSecurity::findKeyFromNamedCollection(
                *named_collection, *args.storage_def, {"connection_string", "storage_account_url", "container", "blob_path", "format"});
#endif
        StreamingSQLSecurity::checkDefinerNotFromNamedCollection(
            args.query, args.mode, named_collection->getName(), definer_key_from_named_collection);
    }

    auto storage = std::make_shared<StorageObjectStorageQueue>(
        std::move(queue_settings),
        std::move(configuration),
        args.table_id,
        args.columns,
        args.constraints,
        args.comment,
        args.getContext(),
        allow_server_credentials_in_user_queries,
        format_settings,
        std::move(format_settings_changes),
        args.storage_def,
        args.mode,
        std::move(source),
        strict_metadata_check,
        /* keep_data_in_keeper */ false);
    if (named_collection)
        storage->setDefinerKeyFromNamedCollection(named_collection->getName(), definer_key_from_named_collection);
    return storage;
}

#if USE_AWS_S3
void registerStorageS3Queue(StorageFactory & factory);
void registerStorageS3Queue(StorageFactory & factory)
{
    auto secret_arguments = s3TableEngineSecretArguments();
    secret_arguments.secret_settings = S3Queue::settingsToHide();
    factory.registerStorage(
        "S3Queue",
        [](const StorageFactory::Arguments & args)
        {
            return createQueueStorage<StorageS3Configuration>(args);
        },
        std::move(secret_arguments),
        {
            .supports_settings = true,
            .supports_schema_inference = true,
            .parses_background_data_as_definer = true,
            .source_access_type = AccessTypeObjects::Source::S3,
            .named_collection_argument = true,
            .has_builtin_setting_fn = ObjectStorageQueueSettings::hasBuiltin,
            .get_export_access_fn = getS3QueueMoveDestinationAccess,
        },
        Documentation{
            .description = R"DOCS_MD(
# S3Queue table engine

This engine provides integration with [Amazon S3](https://aws.amazon.com/s3/) ecosystem and allows streaming import. This engine is similar to the [Kafka](/reference/engines/table-engines/integrations/kafka), [RabbitMQ](/reference/engines/table-engines/integrations/rabbitmq) engines, but provides S3-specific features.

It is important to understand this note from the [original PR for S3Queue implementation](https://github.com/ClickHouse/ClickHouse/pull/49086/files#diff-e1106769c9c8fbe48dd84f18310ef1a250f2c248800fde97586b3104e9cd6af8R183): when the `MATERIALIZED VIEW` joins the engine, the S3Queue Table Engine starts collecting data in the background.

## Create table {#creating-a-table}

```sql
CREATE TABLE s3_queue_engine_table (name String, value UInt32)
    ENGINE = S3Queue(path, [NOSIGN, | aws_access_key_id, aws_secret_access_key,] format, [compression], [headers], [extra_credentials])
    [SETTINGS]
    [mode = '',]
    [after_processing = 'keep',]
    [keeper_path = '',]
    [loading_retries = 10,]
    [processing_threads_num = 16,]
    [parallel_inserts = false,]
    [enable_logging_to_queue_log = true,]
    [last_processed_path = "",]
    [tracked_files_limit = 1000,]
    [tracked_file_ttl_sec = 0,]
    [failed_files_ttl_sec = 0,]
    [polling_min_timeout_ms = 1000,]
    [polling_max_timeout_ms = 600000,]
    [polling_backoff_ms = 30000,]
    [cleanup_interval_min_ms = 60000,]
    [cleanup_interval_max_ms = 60000,]
    [buckets = 0,]
    [list_objects_batch_size = 1000,]
    [enable_hash_ring_filtering = 0,]
    [max_processed_files_before_commit = 100,]
    [max_processed_rows_before_commit = 0,]
    [max_processed_bytes_before_commit = 0,]
    [max_processing_time_sec_before_commit = 0,]
```

<Warning>
Before `24.7`, it is required to use `s3queue_` prefix for all settings apart from `mode`, `after_processing` and `keeper_path`.
</Warning>

**Engine parameters**

`S3Queue` parameters are the same as `S3` table engine supports. See parameters section [here](/reference/engines/table-engines/integrations/s3#parameters).

**Example**

```sql
CREATE TABLE s3queue_engine_table (name String, value UInt32)
ENGINE=S3Queue('https://clickhouse-public-datasets.s3.amazonaws.com/my-test-bucket-768/*', 'CSV', 'gzip')
SETTINGS
    mode = 'unordered';
```

Using named collections:

```xml
<clickhouse>
    <named_collections>
        <s3queue_conf>
            <url>https://clickhouse-public-datasets.s3.amazonaws.com/my-test-bucket-768/*</url>
            <access_key_id>test</access_key_id>
            <secret_access_key>test</secret_access_key>
        </s3queue_conf>
    </named_collections>
</clickhouse>
```

```sql
CREATE TABLE s3queue_engine_table (name String, value UInt32)
ENGINE=S3Queue(s3queue_conf, format = 'CSV', compression_method = 'gzip')
SETTINGS
    mode = 'ordered';
```

## Settings {#settings}

To get a list of settings, configured for the table, use `system.s3_queue_settings` table. Available from `24.10`.

<Note title="Setting Names (24.7+)">
Starting from version 24.7, S3Queue settings can be specified with or without the `s3queue_` prefix:
- **Modern syntax** (24.7+): `processing_threads_num`, `tracked_file_ttl_sec`, etc.
- **Legacy syntax** (all versions): `s3queue_processing_threads_num`, `s3queue_tracked_file_ttl_sec`, etc.

Both forms are supported in 24.7+. The examples on this page use the modern syntax with no prefix.
</Note>

### Mode {#mode}

Possible values:

- unordered — With unordered mode, the set of all already processed files is tracked with persistent nodes in ZooKeeper.
- ordered — With ordered mode, the files are processed in lexicographic order. It means that if file named 'BBB' was processed at some point and later on a file named 'AA' is added to the bucket, it will be ignored. Only the max name (in lexicographic sense) of the successfully consumed file, and the names of files that will be retried after unsuccessful loading attempt are being stored in ZooKeeper.
- exclusive - With exclusive mode, nothing is tracked in Zookeeper. Your S3 url (first parameter in `S3Queue()`) *must* resolve to a unique host or path. This mode is only useful for high-throughput and/or self-hosted scenarios.

Default value: `ordered` in versions before 24.6. Starting with 24.6 there is no default value, the setting becomes required to be specified manually. For tables created on earlier versions the default value will remain `Ordered` for compatibility.

When using `exclusive` mode, using the `{replica}` macro in the S3 url is supported.

### `after_processing` {#after_processing}

How to handle file after successful processing.

Possible values:

- keep.
- delete.
- move.
- tag.

Default value: `keep`.

Move requires additional settings. In case of a move within the same bucket, a new path prefix must be provided as `after_processing_move_prefix`.

Move to another S3 bucket requires the target bucket URI as `after_processing_move_uri`, S3 credentials as `after_processing_move_access_key_id` and `after_processing_move_secret_access_key`.

Example:

```sql
CREATE TABLE s3queue_engine_table (name String, value UInt32)
ENGINE=S3Queue('https://clickhouse-public-datasets.s3.amazonaws.com/my-test-bucket-768/*', 'CSV', 'gzip')
SETTINGS
    mode = 'unordered',
    after_processing = 'move',
    after_processing_retries = 20,
    after_processing_move_prefix = 'dst_prefix',
    after_processing_move_uri = 'https://clickhouse-public-datasets.s3.amazonaws.com/dst-bucket',
    after_processing_move_access_key_id = 'test',
    after_processing_move_secret_access_key = 'test';
```

Move from an Azure container to another Azure container requires the Blob Storage connection string as `after_processing_move_connection_string` and the container name as `after_processing_move_container`. See [the AzureQueue settings](/reference/engines/table-engines/integrations/azure-queue#settings).

Tagging requires tag key and value provided as `after_processing_tag_key` and `after_processing_tag_value`.

### `after_processing_retries` {#after_processing_retries}

Number of retries for the requested after-processing action, before giving up.

Possible values:

- Non-negative integer.

Default value: `10`.

### `after_processing_move_access_key_id` {#after_processing_move_access_key_id}

Access Key ID for S3 bucket to move successfully processed files to, if the destination is another S3 bucket.

Possible values:

- String.

Default value: empty string.

### `after_processing_move_prefix` {#after_processing_move_prefix}

Path prefix to move successfully processed files to. It is applicable in both cases, move within the same and to another bucket.

Possible values:

- String.

Default value: empty string.

### `after_processing_move_preserve_path` {#after_processing_move_preserve_path}

If `true`, the full source object path is appended to `after_processing_move_prefix` when moving a successfully processed file, so the source directory structure under the bucket is preserved at the destination. If `false`, only the file name is used and the source directory structure is flattened.

Possible values:

- `true` / `false`.

Default value: `false`.

### `after_processing_move_secret_access_key` {#after_processing_move_secret_access_key}

Secret Access Key for S3 bucket to move successfully processed files to, if the destination is another S3 bucket.

Possible values:

- String.

Default value: empty string.

### `after_processing_move_uri` {#after_processing_move_uri}

URI of S3 bucket to move successfully processed files to, if the destination is another S3 bucket.

Setting it is the same data flow as `INSERT INTO FUNCTION s3('<destination>') SELECT * FROM <table>`, so it requires the `WRITE` grant on the `S3` source. A grant limited by a URL filter is not enough, because the move writes keys that are built from `after_processing_move_prefix` and the source keys, not from the URI. `ALTER TABLE ... MODIFY SETTING` also requires `SELECT` on the table. The destination must be allowed by `remote_url_allow_hosts`. The move always parses the URI with automatic style detection, as the `s3` table function does with the default `s3_uri_style`, so the `uri_style` server setting and the `s3_uri_style` query setting do not apply to it.

Possible values:

- String.

Default value: empty string.

### `after_processing_tag_key` {#after_processing_tag_key}

Tag key to put tagging on successfully processed files, if `after_processing='tag'`.

Possible values:

- String.

Default value: empty string.

### `after_processing_tag_value` {#after_processing_tag_value}

Tag value to put tagging on successfully processed files, if `after_processing='tag'`.

Possible values:

- String.

Default value: empty string.

### `keeper_path` {#keeper_path}

Path to the queue metadata in ZooKeeper. If not specified explicitly, ClickHouse builds the path from `s3queue_default_zookeeper_path`, the database UUID, and the table UUID. Absolute values (starting with `/`) are used as provided, while relative values are appended to the configured prefix. Macros such as `{database}` or `{uuid}` are expanded before the engine connects to ZooKeeper.

To target an auxiliary ZooKeeper cluster, prefix the value with the configured name, for example `analytics_keeper:/clickhouse/queue/orders`. The name must exist in `<auxiliary_zookeepers>`; otherwise the engine reports `Unknown auxiliary ZooKeeper name ...`. The full string (including the prefix) is preserved in `SHOW CREATE TABLE` so the statement can be replicated verbatim.

Possible values:

- String.

Default value: `/`.

### `loading_retries` {#loading_retries}

Retry file loading up to specified number of times.
Possible values:

- Non-negative integer.

Default value: `10`.

### `processing_threads_num` {#processing_threads_num}

Number of threads to perform processing. Applies only for `Unordered` or `Exclusive` mode.

Default value: Number of CPUs or 16.

### `parallel_inserts` {#parallel_inserts}

By default `processing_threads_num` will produce one `INSERT`, so it will only download files and parse in multiple threads.
But this limits the parallelism, so for better throughput use `parallel_inserts=true`, this will allow to insert data in parallel (but keep in mind that it will result in higher number of generated data parts for MergeTree family).
In `ordered` mode with `buckets = 1` all files share one processed position, so the files are inserted by one `INSERT`.

<Note>
`INSERT`s will be spawned with respect to `max_process*_before_commit` settings.
</Note>

Default value: `false`.

### `enable_logging_to_queue_log` {#enable_logging_to_queue_log}

Enable logging to `system.s3queue_log`.

Default value: `1`.

### `polling_min_timeout_ms` {#polling_min_timeout_ms}

Specifies the minimum time, in milliseconds, that ClickHouse waits before making the next polling attempt.

Possible values:

- Positive integer.

Default value: `1000`.

### `polling_max_timeout_ms` {#polling_max_timeout_ms}

Defines the maximum time, in milliseconds, that ClickHouse waits before initiating the next polling attempt.

Possible values:

- Positive integer.

Default value: `600000`.

### `polling_backoff_ms` {#polling_backoff_ms}

Determines the additional wait time added to the previous polling interval when no new files are found. The next poll occurs after the sum of the previous interval and this backoff value, or the maximum interval, whichever is lower.

Possible values:

- Positive integer.

Default value: `30000`.

### `tracked_files_limit` {#tracked_files_limit}

Allows to limit the number of Zookeeper nodes that track already-seen files.
When the limit is reached, the oldest tracked entries are deleted from ZooKeeper, making those files eligible for reprocessing if they still exist in object storage (for failed files in `ordered` mode, only if they have not already fallen behind the processed-file pointer).

The limit is applied to the set of processed files in `unordered` mode, and to the set of failed files in both
`unordered` and `ordered` mode. It does nothing for `exclusive` mode.

Set to `0` to keep the tracked sets uncapped, in which case only the time-based settings
[`tracked_file_ttl_sec`](#tracked_file_ttl_sec) and [`failed_files_ttl_sec`](#failed_files_ttl_sec) remove entries.

Possible values:

- Positive integer.
- `0` - no limit.

Default value: `1000`.

### `tracked_file_ttl_sec` {#tracked_file_ttl_sec}

Maximum number of seconds to store processed files in ZooKeeper node (store forever by default) for 'unordered' mode, does nothing for 'ordered' or 'exclusive' mode.
After the specified number of seconds, the file will be re-imported.

Possible values:

- Positive integer.

Default value: `0`.

### `failed_files_ttl_sec` {#failed_files_ttl_sec}

Maximum number of seconds to store terminal failed files in ZooKeeper node in `unordered` mode (no time-based expiry by default). Does nothing in `ordered` mode (where [`tracked_file_ttl_sec`](#tracked_file_ttl_sec) continues to expire failed files) or `exclusive` mode.
Terminal failed files are files that exhausted all retry attempts and cannot be processed (due to parsing errors, schema mismatches, or other exceptions).
Files in retriable failed state are preserved regardless of this TTL.
After the specified number of seconds, old terminal failed file entries are automatically removed from ZooKeeper and the in-memory cache by the periodic cleanup task.

<Note>
This setting controls **time-based** expiry of the failed set, and only for **`unordered` mode** tables.
For `ordered` mode tables it is ignored, and `exclusive` mode does not track failed files in ZooKeeper.

It is not the only thing that removes entries from the failed set. [`tracked_files_limit`](#tracked_files_limit)
caps how many tracked files are kept, and that cap applies to the failed set in both `unordered` and `ordered` mode.
With the default `tracked_files_limit = 1000` the oldest failed entries are dropped once the set grows past that
many, whatever `failed_files_ttl_sec` is set to, making them eligible for reprocessing if they still exist (in `ordered` mode, only if they have not already fallen behind the processed-file pointer). Set `tracked_files_limit = 0`
if the failed set must not be trimmed by count.

In `unordered` mode, [`tracked_file_ttl_sec`](#tracked_file_ttl_sec) is the retention of the *processed* set and does not
expire failed files. In `ordered` mode, it also expires failed files.
</Note>

Possible values:

- Positive integer.

Default value: `0` (no time-based expiry).

**Example**

```sql
CREATE TABLE s3_queue_engine_table (name String, value UInt32)
ENGINE=S3Queue('https://clickhouse-public-datasets.s3.amazonaws.com/my-test-bucket-768/*', 'CSV', 'gzip')
SETTINGS
    mode = 'unordered',
    failed_files_ttl_sec = 3600;  -- Remove failed files older than 1 hour
```

### `cleanup_interval_min_ms` {#cleanup_interval_min_ms}

For 'Ordered' mode. Defines a minimum boundary for reschedule interval for a background task, which is responsible for maintaining tracked file TTL and maximum tracked files set.

Default value: `60000`.

### `cleanup_interval_max_ms` {#cleanup_interval_max_ms}

For 'Ordered' mode. Defines a maximum boundary for reschedule interval for a background task, which is responsible for maintaining tracked file TTL and maximum tracked files set.

Default value: `60000`.

### `buckets` {#buckets}

For 'Ordered' mode. Available since `24.6`. If there are several replicas of S3Queue table, each working with the same metadata directory in keeper, the value of `buckets` needs to be equal to at least the number of replicas. If `processing_threads` setting is used as well, it makes sense to increase the value of `buckets` setting even further, as it defines the actual parallelism of `S3Queue` processing.

### `use_persistent_processing_nodes` {#use_persistent_processing_nodes}

Persistent processing nodes eliminate the possibility of duplicates when a keeper session expires after processing has started but before S3Queue commits the processed file. Earlier versions used ephemeral processing nodes, which could produce duplicates in that case.

This setting is deprecated and its value is ignored: persistent processing nodes are always used. A table created with `use_persistent_processing_nodes = 0` still uses them, and settings introspection, including `SHOW CREATE TABLE`, reports `1` regardless of the value supplied.

### `persistent_processing_node_ttl_seconds` {#persistent_processing_node_ttl_seconds}

In case of non-graceful server termination, it is possible that we can have not removed processing nodes. This setting defines a period of time when these processing nodes can safely be cleaned up. The same TTL is also used for the bucket lock in `Ordered` mode, which can be held for a longer time than a single processing node, so the value should account for that as well.

Default value: `21600` (6 hours).

### `processing_state_cache_ttl_seconds` {#processing_state_cache_ttl_seconds}

A file whose `processing` node in keeper is held by another server is remembered as `Processing` in the in-memory file status cache, so that the following listing passes skip it without asking keeper again.

Unlike `Processed` and `Failed`, this state is not final: the other processor can release the file without committing it, for instance if it dies. This setting defines for how long the cached `Processing` state is trusted; after that the file is rechecked in keeper and processed if it is free again. Zero means to always recheck keeper.

Default value: `300` (5 minutes).

## S3-related settings {#s3-settings}

Engine supports all s3 related settings. For more information about S3 settings see [here](/reference/engines/table-engines/integrations/s3).

## S3 role-based access {#s3-role-based-access}

<ScalePlanFeatureBadge feature="S3 Role-Based Access" />

The s3Queue table engine supports role-based access.
Refer to the documentation [here](/products/cloud/guides/data-sources/accessing-s3-data-securely) for steps to configure a role to access your bucket.

Once the role is configured, a `roleARN` can be passed via an `extra_credentials` parameter as shown below:
```sql
CREATE TABLE s3_table
(
    ts DateTime,
    value UInt64
)
ENGINE = S3Queue(
                'https://<your_bucket>/*.csv',
                extra_credentials(role_arn = 'arn:aws:iam::111111111111:role/<your_role>')
                ,'CSV')
SETTINGS
    ...
```

## S3Queue ordered mode {#ordered-mode}

`S3Queue` processing mode allows to store less metadata in ZooKeeper, but has a limitation that files, which added later by time, are required to have alphanumerically bigger names.

`S3Queue` `ordered` mode, as well as `unordered`, supports `(s3queue_)processing_threads_num` setting (`s3queue_` prefix is optional), which allows to control number of threads, which would do processing of `S3` files locally on the server.

For `ordered` mode without partitioning, ClickHouse may resume S3 listing from the last processed key to avoid re-listing the full prefix history. In bucketed ordered mode, the resume point is conservatively chosen as the smallest processed key across all buckets to avoid skipping unprocessed files.
This resume-listing optimization is used only for S3-backed queues in ordered mode without partitioning (not for AzureQueue or when `partitioning_mode` is set).
In addition, `ordered` mode also introduces another setting called `(s3queue_)buckets` which means "logical threads". It means that in distributed scenario, when there are several servers with `S3Queue` table replicas, where this setting defines the number of processing units. E.g. each processing thread on each `S3Queue` replica will try to lock a certain `bucket` for processing, each `bucket` is attributed to certain files by hash of the file name. Therefore, in distributed scenario it is highly recommended to have `(s3queue_)buckets` setting to be at least equal to the number of replicas or bigger. This is fine to have the number of buckets bigger than the number of replicas. The most optimal scenario would be for `(s3queue_)buckets` setting to equal a multiplication of `number_of_replicas` and `(s3queue_)processing_threads_num`.
The setting `(s3queue_)processing_threads_num` is not recommended for usage before version `24.6`.
The setting `(s3queue_)buckets` is available starting with version `24.6`.

## SELECT from S3Queue table engine {#select}

SELECT queries are forbidden by default on S3Queue tables. This follows the common queue pattern where data is read once and then removed from the queue. SELECT is forbidden to prevent accidental data loss.
However, sometimes it might be useful. To do this, you need to set the setting `stream_like_engine_allow_direct_select` to `True`.
The S3Queue engine has a special setting for SELECT queries: `commit_on_select`. Set it to `False` to preserve data in the queue after reading, or `True` to remove it. (Note: this setting doesn't make sense in `exclusive` mode and is ignored; `exclusive` mode always acts as if `commit_on_select` is `True`.)


## Description {#description}

`SELECT` is not particularly useful for streaming import (except for debugging), because each file can be imported only once. It is more practical to create real-time threads using [materialized views](/reference/statements/create/view). To do this:

1.  Use the engine to create a table for consuming from specified path in S3 and consider it a data stream.
2.  Create a table with the desired structure.
3.  Create a materialized view that converts data from the engine and puts it into a previously created table.

When the `MATERIALIZED VIEW` joins the engine, it starts collecting data in the background.

Example:

```sql
CREATE TABLE s3queue_engine_table (name String, value UInt32)
    ENGINE=S3Queue('https://clickhouse-public-datasets.s3.amazonaws.com/my-test-bucket-768/*', 'CSV', 'gzip')
    SETTINGS
        mode = 'unordered';

CREATE TABLE stats (name String, value UInt32)
    ENGINE = MergeTree() ORDER BY name;

CREATE MATERIALIZED VIEW consumer TO stats
    AS SELECT name, value FROM s3queue_engine_table;

  SELECT * FROM stats ORDER BY name;
```

## Virtual columns {#virtual-columns}

- `_path` (`LowCardinality(String)`) — Path to the file.
- `_file` (`LowCardinality(String)`) — Name of the file.
- `_size` (`Nullable(UInt64)`) — Size of the file.
- `_time` (`Nullable(DateTime)`) — Last modification time of the file.
- `_etag` (`LowCardinality(String)`) — ETag of the file, if available from object storage.
- `_tags` (`Map(String, String)`) — Tags of the file. Tags are fetched from object storage only when this column is selected.

For more information about virtual columns see [here](/reference/engines/table-engines/index#table_engines-virtual_columns).

## Wildcards in path {#wildcards-in-path}

`path` argument can specify multiple files using bash-like wildcards. For being processed file should exist and match to the whole path pattern. Listing of files is determined during `SELECT` (not at `CREATE` moment).

- `*` — Substitutes any number of any characters except `/` including empty string.
- `**` — Substitutes any number of any characters include `/` including empty string.
- `?` — Substitutes any single character.
- `{some_string,another_string,yet_another_one}` — Substitutes any of strings `'some_string', 'another_string', 'yet_another_one'`. Each string can itself contain the `*` and `?` wildcards, so `{csv,csv.*}` matches both `.csv` and `.csv.gz`.
- `{N..M}` — Substitutes any number in range from N to M including both borders. N and M can have leading zeroes e.g. `000..078`.

Constructions with `{}` are similar to the [remote](/reference/functions/table-functions/remote) table function.

## Limitations {#limitations}

1. Duplicated rows can be as a result of:

- an exception happens during parsing in the middle of file processing and retries are enabled via `s3queue_loading_retries`;

- `S3Queue` is configured on multiple servers pointing to the same path in zookeeper and keeper session expires before one server managed to commit processed file, which could lead to another server taking processing of the file, which could be partially or fully processed by the first server; However, this is prevented by persistent processing nodes, which have been available since version 25.8 and are now always used (see [`use_persistent_processing_nodes`](#use_persistent_processing_nodes)).

- abnormal server termination.

2. `S3Queue` is configured on multiple servers pointing to the same path in zookeeper and `Ordered` mode is used, then `s3queue_loading_retries` will not work. This will be fixed soon.

3. Lost rows on a device-level power loss of the ClickHouse node. A consumed file is recorded as processed in Keeper (and its source object removed when `after_processing = 'delete'`) as soon as the insert finishes, but the inserted rows are only durable once the target part is fsynced, which does not happen synchronously by default (`fsync_after_insert = 0`). Keeper is force-synced and usually runs on a separate node, so it survives this node's power loss. If the node loses power after the file is committed as processed but before the target part is fsynced, the file is not re-read on restart and its rows are lost (unrecoverable with `after_processing = 'delete'`). A plain process kill does not expose this, because the page cache survives it. For the recommended materialized-view consumption path (the file is committed only after the whole insert pipeline finishes), setting `fsync_after_insert = 1` (and `fsync_part_directory = 1`) on the target `MergeTree` table makes the inserted part durable before the file is committed as processed, which narrows this window substantially. This does not apply to direct `INSERT ... SELECT` with `commit_on_select = 1`, where the file is committed at the end of the read before the destination sink finalizes its last part.

)DOCS_MD" + StreamingSQLSecurity::documentation("S3Queue(...)") + R"DOCS_MD(## Introspection {#introspection}

For introspection use the `system.s3queue_metadata_cache` and `system.s3_queue_metadata` stateless tables and the `system.s3queue_log` persistent table.

- Use `system.s3queue_metadata_cache` to inspect the in-memory cache of per-file processing state (which files are currently being processed, processed or failed) on the local server.
- Use `system.s3_queue_metadata` to inspect the state stored in keeper directly: the number of `processed`, `processing` and `failed` nodes per metadata object, and, on demand, their contents. This is useful when the in-memory cache does not (yet) reflect keeper, or to look at the shared state across the cluster.
- Use `system.s3queue_log` for the persistent history of `processed` and `failed` files.

1. `system.s3queue_metadata_cache`. This table is not persistent and shows in-memory state of `S3Queue`: which files are currently being processed, which files are processed or failed.

```text
┌─statement──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│ CREATE TABLE system.s3queue_metadata_cache
(
    `database` String,
    `table` String,
    `file_name` String,
    `rows_processed` UInt64,
    `status` String,
    `processing_start_time` Nullable(DateTime),
    `processing_end_time` Nullable(DateTime),
    `ProfileEvents` Map(String, UInt64)
    `exception` String
)
ENGINE = SystemS3Queue
COMMENT 'Contains in-memory state of S3Queue metadata and currently processed rows per file.' │
└────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

Example:

```sql

SELECT *
FROM system.s3queue_metadata_cache

Row 1:
──────
zookeeper_path:        /clickhouse/s3queue/25ea5621-ae8c-40c7-96d0-cec959c5ab88/3b3f66a1-9866-4c2e-ba78-b6bfa154207e
file_name:             wikistat/original/pageviews-20150501-030000.gz
rows_processed:        5068534
status:                Processed
processing_start_time: 2023-10-13 13:09:48
processing_end_time:   2023-10-13 13:10:31
ProfileEvents:         {'ZooKeeperTransactions':3,'ZooKeeperGet':2,'ZooKeeperMulti':1,'SelectedRows':5068534,'SelectedBytes':198132283,'ContextLock':1,'S3QueuePullMicroseconds':273776,'LogTest':17}
exception:
```

2. `system.s3_queue_metadata`. This table is not persistent and reads the state directly from keeper: the number of `processed`, `processing` and `failed` nodes per metadata object, and, on demand, their contents.

The `processed_nodes`, `processing_nodes`, `failed_nodes` and `processed_path` columns issue keeper requests and are fetched only when the corresponding column is selected, so selecting just the `*_nodes_count` counters avoids the extra keeper traffic.

```sql
SELECT zookeeper_path, processed_nodes_count, processing_nodes_count, failed_nodes_count
FROM system.s3_queue_metadata

Row 1:
──────
zookeeper_path:         /clickhouse/s3queue/25ea5621-ae8c-40c7-96d0-cec959c5ab88/3b3f66a1-9866-4c2e-ba78-b6bfa154207e
processed_nodes_count:  128
processing_nodes_count: 2
failed_nodes_count:     0
```

For the full list of columns see the `system.s3_queue_metadata` reference page.

3. `system.s3queue_log`. Persistent table. Has the same information as `system.s3queue_metadata_cache`, but for `processed` and `failed` files.

The table has the following structure:

```sql
SHOW CREATE TABLE system.s3queue_log

Query id: 0ad619c3-0f2a-4ee4-8b40-c73d86e04314

┌─statement──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│ CREATE TABLE system.s3queue_log
(
    `event_date` Date,
    `event_time` DateTime,
    `table_uuid` String,
    `file_name` String,
    `rows_processed` UInt64,
    `status` Enum8('Processed' = 0, 'Failed' = 1),
    `processing_start_time` Nullable(DateTime),
    `processing_end_time` Nullable(DateTime),
    `ProfileEvents` Map(String, UInt64),
    `exception` String
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, event_time) │
└────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

In order to use `system.s3queue_log` define its configuration in server config file:

```xml
    <s3queue_log>
        <database>system</database>
        <table>s3queue_log</table>
    </s3queue_log>
```

Example:

```sql
SELECT *
FROM system.s3queue_log

Row 1:
──────
event_date:            2023-10-13
event_time:            2023-10-13 13:10:12
table_uuid:
file_name:             wikistat/original/pageviews-20150501-020000.gz
rows_processed:        5112621
status:                Processed
processing_start_time: 2023-10-13 13:09:48
processing_end_time:   2023-10-13 13:10:12
ProfileEvents:         {'ZooKeeperTransactions':3,'ZooKeeperGet':2,'ZooKeeperMulti':1,'SelectedRows':5112621,'SelectedBytes':198577687,'ContextLock':1,'S3QueuePullMicroseconds':5841972,'LogTest':17}
exception:
```
)DOCS_MD",
            .syntax = "ENGINE = S3Queue(url [, access_key_id, secret_access_key] [, format] [, compression]) SETTINGS mode = '...', ...",
            .related = {"AzureQueue", "S3"}});
}
#endif

#if USE_AZURE_BLOB_STORAGE
void registerStorageAzureQueue(StorageFactory & factory);
void registerStorageAzureQueue(StorageFactory & factory)
{
    auto secret_arguments = azureTableEngineSecretArguments();
    secret_arguments.secret_settings = AzureQueue::settingsToHide();
    factory.registerStorage(
        "AzureQueue",
        [](const StorageFactory::Arguments & args)
        {
            return createQueueStorage<StorageAzureConfiguration>(args);
        },
        std::move(secret_arguments),
        {
            .supports_settings = true,
            .supports_schema_inference = true,
            .parses_background_data_as_definer = true,
            .source_access_type = AccessTypeObjects::Source::AZURE,
            .named_collection_argument = true,
            .has_builtin_setting_fn = ObjectStorageQueueSettings::hasBuiltin,
            .get_export_access_fn = getAzureQueueMoveDestinationAccess,
        },
        Documentation{
            .description = R"DOCS_MD(
This engine provides an integration with the [Azure Blob Storage](https://azure.microsoft.com/en-us/products/storage/blobs) ecosystem, allowing streaming data import.

## Create table {#creating-a-table}

```sql
CREATE TABLE test (name String, value UInt32)
    ENGINE = AzureQueue(...)
    [SETTINGS]
    [mode = '',]
    [after_processing = 'keep',]
    [keeper_path = '',]
    ...
```

**Engine parameters**

`AzureQueue` parameters are the same as `AzureBlobStorage` table engine supports. See parameters section [here](/reference/engines/table-engines/integrations/azureBlobStorage).

Similar to the [AzureBlobStorage](/reference/engines/table-engines/integrations/azureBlobStorage) table engine, users can use Azurite emulator for local Azure Storage development. Further details [here](https://learn.microsoft.com/en-us/azure/storage/common/storage-use-azurite?tabs=docker-hub%2Cblob-storage).

**Example**

```sql
CREATE TABLE azure_queue_engine_table
(
    `key` UInt64,
    `data` String
)
ENGINE = AzureQueue('DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://azurite1:10000/devstoreaccount1/;', 'testcontainer', '*', 'CSV')
SETTINGS mode = 'unordered'
```

## Settings {#settings}

The set of supported settings is mostly the same as for `S3Queue` table engine, but without `s3queue_` prefix. See [full list of settings](/reference/engines/table-engines/integrations/s3queue#settings).
To get a list of settings, configured for the table, use `system.azure_queue_settings` table. Available from `24.10`.

Below are the settings only compatible with AzureQueue and not applicable for S3Queue.

### `after_processing_move_connection_string` {#after_processing_move_connection_string}

Connection string for Azure Blob Storage to move successfully processed files to, if the destination is another Azure container.

Setting it requires the `WRITE` grant on the `AZURE` source. A grant limited by a URL filter is not enough, because a move has no single blob path and writes keys that are built from `after_processing_move_prefix` and the source keys. `ALTER TABLE ... MODIFY SETTING` also requires `SELECT` on the table. The destination must be allowed by `remote_url_allow_hosts`.

Possible values:

- String.

Default value: empty string.

### `after_processing_move_container` {#after_processing_move_container}

Container name to move successfully processed files to, if the destination is another Azure container.

Changing it redirects the move to another container of the same account, so it needs the same grants as `after_processing_move_connection_string`: the `WRITE` grant on the `AZURE` source without a URL filter, and `SELECT` on the table for `ALTER TABLE ... MODIFY SETTING`.

Possible values:

- String.

Default value: empty string.

Example:

```sql
CREATE TABLE azure_queue_engine_table
(
    `key` UInt64,
    `data` String
)
ENGINE = AzureQueue('DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://azurite1:10000/devstoreaccount1/;', 'testcontainer', '*', 'CSV')
SETTINGS
    mode = 'unordered',
    after_processing = 'move',
    after_processing_move_connection_string = 'DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://azurite1:10000/devstoreaccount1/;',
    after_processing_move_container = 'dst-container';
```

## SELECT from AzureQueue table engine {#select}

SELECT queries are forbidden by default on AzureQueue tables. This follows the common queue pattern where data is read once and then removed from the queue. SELECT is forbidden to prevent accidental data loss.
However, sometimes it might be useful. To do this, you need to set the setting `stream_like_engine_allow_direct_select` to `True`.
The AzureQueue engine has a special setting for SELECT queries: `commit_on_select`. Set it to `False` to preserve data in the queue after reading, or `True` to remove it. (Note: this setting doesn't make sense in `exclusive` mode and is ignored; `exclusive` mode always acts as if `commit_on_select` is `True`.)

## Description {#description}

`SELECT` is not particularly useful for streaming import (except for debugging), because each file can be imported only once. It is more practical to create real-time threads using [materialized views](/reference/statements/create/view). To do this:

1.  Use the engine to create a table for consuming from the specified path in Azure Blob Storage and consider it a data stream.
2.  Create a table with the desired structure.
3.  Create a materialized view that converts data from the engine and puts it into a previously created table.

When the `MATERIALIZED VIEW` joins the engine, it starts collecting data in the background.

The engine arguments have the form `AzureQueue(connection_string, container_name, blobpath, format[, compression])`.

Example:

```sql
CREATE TABLE azure_queue_engine_table (key UInt64, data String)
ENGINE=AzureQueue('DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://azurite1:10000/devstoreaccount1/;', 'testcontainer', '*', 'CSV')
SETTINGS
      mode = 'unordered';

CREATE TABLE stats (key UInt64, data String)
ENGINE = MergeTree() ORDER BY key;

CREATE MATERIALIZED VIEW consumer TO stats
AS SELECT key, data FROM azure_queue_engine_table;

SELECT * FROM stats ORDER BY key;
```

## Virtual columns {#virtual-columns}

- `_path` — Path to the file.
- `_file` — Name of the file.

For more information about virtual columns see [here](/reference/engines/table-engines/index#table_engines-virtual_columns).

)DOCS_MD" + StreamingSQLSecurity::documentation("AzureQueue(...)") + R"DOCS_MD(## Introspection {#introspection}

Enable logging for the table via the table setting `enable_logging_to_queue_log=1`.

Introspection capabilities are the same as the [S3Queue table engine](/reference/engines/table-engines/integrations/s3queue#introspection) with several distinct differences:

1. Use the `system.azure_queue_metadata_cache` for the in-memory state of the queue for server versions >= 25.1. For older versions use the `system.s3queue_metadata_cache` (it would contain information for `azure` tables as well).
2. Use the `system.azure_queue_metadata` table to inspect the state stored in keeper directly: the number of `processed`, `processing` and `failed` nodes per metadata object, and, on demand, their contents. This is the `AzureQueue` counterpart of `system.s3_queue_metadata`.
3. Enable the `system.azure_queue_log` via the main ClickHouse configuration e.g.

```xml
<azure_queue_log>
    <database>system</database>
    <table>azure_queue_log</table>
</azure_queue_log>
```

This persistent table has the same information as `system.s3queue_metadata_cache`, but for processed and failed files.

The table has the following structure:

```sql

CREATE TABLE system.azure_queue_log
(
    `hostname` LowCardinality(String) COMMENT 'Hostname',
    `event_date` Date COMMENT 'Event date of writing this log row',
    `event_time` DateTime COMMENT 'Event time of writing this log row',
    `database` String COMMENT 'The name of a database where current S3Queue table lives.',
    `table` String COMMENT 'The name of S3Queue table.',
    `uuid` String COMMENT 'The UUID of S3Queue table',
    `file_name` String COMMENT 'File name of the processing file',
    `rows_processed` UInt64 COMMENT 'Number of processed rows',
    `status` Enum8('Processed' = 0, 'Failed' = 1) COMMENT 'Status of the processing file',
    `processing_start_time` Nullable(DateTime) COMMENT 'Time of the start of processing the file',
    `processing_end_time` Nullable(DateTime) COMMENT 'Time of the end of processing the file',
    `exception` String COMMENT 'Exception message if happened'
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, event_time)
COMMENT 'Contains logging entries with the information files processes by S3Queue engine.'

```

Example:

```sql
SELECT *
FROM system.azure_queue_log
LIMIT 1
FORMAT Vertical

Row 1:
──────
hostname:              clickhouse
event_date:            2024-12-16
event_time:            2024-12-16 13:42:47
database:              default
table:                 azure_queue_engine_table
uuid:                  1bc52858-00c0-420d-8d03-ac3f189f27c8
file_name:             test_1.csv
rows_processed:        3
status:                Processed
processing_start_time: 2024-12-16 13:42:47
processing_end_time:   2024-12-16 13:42:47
exception:

1 row in set. Elapsed: 0.002 sec.

```

## Limitations {#limitations}

`AzureQueue` shares the same implementation as `S3Queue` and has the same [limitations](/reference/engines/table-engines/integrations/s3queue#limitations). In particular, a device-level power loss of the ClickHouse node can silently lose consumed rows: a file is recorded as processed in Keeper (and, with `after_processing = 'delete'`, its source blob removed) as soon as the insert finishes, but the inserted rows are only durable once the target part is fsynced, which does not happen synchronously by default (`fsync_after_insert = 0`). For the recommended materialized-view consumption path, setting `fsync_after_insert = 1` (and `fsync_part_directory = 1`) on the target `MergeTree` table narrows this window substantially.
)DOCS_MD",
            .syntax = "ENGINE = AzureQueue(connection_string | storage_account_url, container_name, blobpath, [account_name, account_key,] format [, compression]) SETTINGS mode = '...', ...",
            .related = {"S3Queue", "AzureBlobStorage"}});
}
#endif
}
