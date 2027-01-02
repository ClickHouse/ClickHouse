#include <optional>
#include <Columns/IColumn.h>
#include <Core/BaseSettings.h>
#include <Core/BaseSettingsFwdMacrosImpl.h>
#include <Core/FormatFactorySettings.h>
#include <Core/Settings.h>
#include <Core/SettingsSecrets.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/SecretArguments.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueSettings.h>
#include <Storages/ObjectStorageQueue/StorageObjectStorageQueue.h>
#include <Storages/System/MutableColumnsAndConstraints.h>
#include <Common/CurrentThread.h>
#include <Common/HiddenSecret.h>
#include <Common/Exception.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_SETTING;
    extern const int BAD_ARGUMENTS;
}

#define OBJECT_STORAGE_QUEUE_RELATED_SETTINGS(DECLARE, ALIAS) \
    DECLARE(ObjectStorageQueueMode, mode, ObjectStorageQueueMode::ORDERED, \
      "With unordered mode, the set of all already processed files is tracked with persistent nodes in ZooKeepeer." \
      "With ordered mode, only the max name of the successfully consumed file stored." \
      "With exclusive mode, no tracking is done; assumes only one node will ever access this S3-compatible storage.", \
      0) \
    DECLARE(ObjectStorageQueueAction, after_processing, ObjectStorageQueueAction::KEEP, "Delete, keep, move or tag file after successful processing. On a versioned S3 bucket, delete and move remove only the version that was read. If the same bytes are uploaded again between the listing and the read, the new version is read and removed, and the listed version stays", 0) \
    DECLARE(String, keeper_path, "", "Zookeeper node path", 0) \
    DECLARE(UInt64, loading_retries, 10, "Retry loading up to specified number of times", 0) \
    DECLARE(UInt64, processing_threads_num, 1, "Number of processing threads (default number of available CPUs or 16)", 0) \
    DECLARE(Bool, parallel_inserts, false, "By default processing_threads_num will produce one INSERT, but this limits the parallel execution, so better scalability enable this setting (note this will create not one INSERT per file, but one per max_process*_before_commit)", 0) \
    DECLARE(UInt32, enable_logging_to_queue_log, 1, "Enable logging to system table system.(s3/azure_)queue_log", 0) \
    DECLARE(String, last_processed_path, "", "For Ordered mode. Files that have lexicographically smaller file name are considered already processed", 0) \
    DECLARE(UInt64, tracked_files_limit, 1000, "For unordered mode. Max set size for tracking processed files in ZooKeeper", 0) \
    DECLARE(UInt64, tracked_file_ttl_sec, 0, "Maximum number of seconds to store processed files in ZooKeeper node (store forever by default). Not for exclusive mode", 0) \
    DECLARE(UInt64, metadata_cache_size_bytes, 1_GiB, "Size in bytes for the in-memory cache for metadata received from ZooKeeper", 0) \
    DECLARE(UInt64, metadata_cache_size_elements, 10000, "Size in elements for the in-memory cache for metadata received from ZooKeeper", 0) \
    DECLARE(UInt64, polling_min_timeout_ms, 1000, "Minimal timeout before next polling", 0) \
    DECLARE(UInt64, polling_max_timeout_ms, 10 * 60 * 1000, "Maximum timeout before next polling", 0) \
    DECLARE(UInt64, polling_backoff_ms, 30 * 1000, "Polling backoff", 0) \
    DECLARE(UInt32, cleanup_interval_min_ms, 60000, "For unordered mode. Polling backoff min for cleanup", 0) \
    DECLARE(UInt32, cleanup_interval_max_ms, 60000, "For unordered mode. Polling backoff max for cleanup", 0) \
    DECLARE(Bool, use_persistent_processing_nodes, true, "This setting is deprecated", 0) \
    DECLARE(Bool, commit_on_select, false, "Whether SELECT query from queue table (not materialized view, but direct select from a queue table) needs to commit data and apply after_processing action. See also profile level setting stream_like_engine_allow_direct_select, which needs to be enabled if you want to use direct SELECT queries. Always enabled for exclusive mode", 0) \
    DECLARE(Bool, deduplication_v2, true, "Deduplicate blocks in dependent materialized views using user token set as object_etag:chunk_offset", 0) \
    DECLARE(UInt32, persistent_processing_node_ttl_seconds, 6 * 60 * 60, "Cleanup period for abandoned processing nodes", 0) \
    DECLARE(UInt32, processing_state_cache_ttl_seconds, 5 * 60, "How long a `Processing` file state which was read from keeper, i.e. the file is held by another processor, is trusted without rechecking keeper. Zero means to always recheck keeper. A `Processing` state set by a processor of this server is not affected: its owner updates it itself", 0) \
    DECLARE(UInt64, buckets, 0, "Number of buckets for Ordered mode parallel processing", 0) \
    DECLARE(UInt64, list_objects_batch_size, 1000, "Size of a list batch in object storage", 0) \
    DECLARE(UInt64, min_insert_block_size_rows_for_materialized_views, 0, "Override for profile setting min_insert_block_size_rows_for_materialized_views", 0) \
    DECLARE(UInt64, min_insert_block_size_bytes_for_materialized_views, 0, "Override for profile setting min_insert_block_size_bytes_for_materialized_views", 0) \
    DECLARE(Bool, enable_hash_ring_filtering, 0, "Enable filtering files among replicas according to hash ring for Unordered mode", 0) \
    DECLARE(UInt64, max_processed_files_before_commit, 100, "Number of files which can be processed before being committed to keeper (in case of parallel_inserts=true, works on a per-thread basis)", 0) \
    DECLARE(UInt64, max_processed_rows_before_commit, 0, "Number of rows which can be processed before being committed to keeper (in case of parallel_inserts=true, works on a per-thread basis)", 0) \
    DECLARE(UInt64, max_processed_bytes_before_commit, 0, "Number of bytes which can be processed before being committed to keeper (in case of parallel_inserts=true, works on a per-thread basis)", 0) \
    DECLARE(UInt64, max_processing_time_sec_before_commit, 0, "Timeout in seconds after which to commit files committed to keeper (in case of parallel_inserts=true, works on a per-thread basis)", 0) \
    DECLARE(ObjectStorageQueuePartitioningMode, partitioning_mode, ObjectStorageQueuePartitioningMode::NONE, "Partitioning strategy: NONE (no partitioning, default), HIVE (path-based like date=2025-01-01/city=NY), or REGEX (extract from filename using partition_regex)", 0) \
    DECLARE(String, partition_regex, "", "Regex to extract named capture groups from filename. All named groups are captured. Use partition_component to specify which group is the partition key. Example: '(?P<hostname>[^_]+)_(?P<timestamp>[^_]+)_(?P<sequence>\\d+)'", 0) \
    DECLARE(String, partition_component, "", "Name of the capture group from partition_regex to use as partition key. Required when using partitioning_mode='regex'. Example: 'hostname'", 0) \
    DECLARE(ObjectStorageQueueBucketingMode, bucketing_mode, ObjectStorageQueueBucketingMode::PATH, "Bucketing strategy for Ordered mode parallel processing: PATH (hash full file path, default), PARTITION (hash partition key, requires partitioning_mode != NONE)", 0) \
    DECLARE(UInt32, after_processing_retries, 10, "Number of retries for the after_processing action before giving up", 0) \
    DECLARE(String, after_processing_move_uri, "", "S3 bucket URL to move processed files to. Setting it requires the `WRITE` grant on the `S3` source (not limited to a URL filter), and `ALTER` also requires `SELECT` on the table. The URL must be allowed by `remote_url_allow_hosts`", 0) \
    DECLARE(String, after_processing_move_prefix, "", "Path prefix to move processed files to", 0) \
    DECLARE(Bool, after_processing_move_preserve_path, false, "If true, preserve the full source path under after_processing_move_prefix instead of using only the file name. If false and several processed files map to the same destination (equal file names under different prefixes), only the first is moved and the rest are left in place", 0) \
    DECLARE(Bool, after_processing_move_preserve_tags, false, "S3 only; setting it on any other object storage is an error. Opt-in: if true, a move that creates the object anew instead of sending a single CopyObject (a guarded move with after_processing_move_preserve_path = 0, a move to another endpoint or with other keys, a move with the native copy disabled, or a multipart copy of a file above max_single_operation_copy_size) restates the source object's tag set on the destination, which requires permission to read those tags (s3:GetObjectTagging); a move whose tags cannot be read then fails and leaves the source in place. The default moves without restating tags, preserving the pre-guard contract for existing tables", 0) \
    DECLARE(String, after_processing_tag_key, "", "Tag key to tag processed files in the storage", 0) \
    DECLARE(String, after_processing_tag_value, "", "Tag value to tag processed files in the storage", 0) \
    DECLARE(String, after_processing_move_access_key_id, "", "S3 Access Key ID accompanying after_processing_move_uri", 0) \
    DECLARE(SecretString, after_processing_move_secret_access_key, "", "S3 Secret Access Key accompanying after_processing_move_uri", 0) \
    DECLARE(String, after_processing_move_connection_string, "", "Azure connection string to move processed files to. Setting it requires the `WRITE` grant on the `AZURE` source (not limited to a URL filter), and `ALTER` also requires `SELECT` on the table. The endpoint must be allowed by `remote_url_allow_hosts`", 0) \
    DECLARE(String, after_processing_move_container, "", "Azure container accompanying after_processing_move_connection_string. Setting it requires the `WRITE` grant on the `AZURE` source (not limited to a URL filter), and `ALTER` also requires `SELECT` on the table", 0) \
    DECLARE(Bool, use_hive_partitioning, false, "DEPRECATED: Use partitioning_mode='hive' instead. Whether path contains hive partitioning and this engine should process such files with a separate processed files tracking per partition.", 0) \

#define LIST_OF_OBJECT_STORAGE_QUEUE_SETTINGS(M, ALIAS) \
    OBJECT_STORAGE_QUEUE_RELATED_SETTINGS(M, ALIAS) \
    LIST_OF_ALL_FORMAT_SETTINGS(M, ALIAS)

DECLARE_SETTINGS_TRAITS(ObjectStorageQueueSettingsTraits, LIST_OF_OBJECT_STORAGE_QUEUE_SETTINGS, OBJECT_STORAGE_QUEUE_SETTINGS_SUPPORTED_TYPES)
IMPLEMENT_SETTINGS_TRAITS(ObjectStorageQueueSettingsTraits, LIST_OF_OBJECT_STORAGE_QUEUE_SETTINGS, ObjectStorageQueueSettings, ObjectStorageQueueSetting)

ObjectStorageQueueSettings::ObjectStorageQueueSettings() : impl(std::make_unique<ObjectStorageQueueSettingsImpl>())
{
}

ObjectStorageQueueSettings::ObjectStorageQueueSettings(const ObjectStorageQueueSettings & settings)
    : impl(std::make_unique<ObjectStorageQueueSettingsImpl>(*settings.impl))
{
}

ObjectStorageQueueSettings::ObjectStorageQueueSettings(ObjectStorageQueueSettings && settings) noexcept = default;

namespace
{

std::optional<std::string_view> adjustSettingName(std::string_view name)
{
    static constexpr std::string_view s3queue_prefix = "s3queue_";

    bool modified = false;
    if (name.starts_with(s3queue_prefix))
    {
        modified = true;
        name = name.substr(s3queue_prefix.size());
    }

    if (name == "enable_logging_to_s3queue_log")
    {
        modified = true;
        name = "enable_logging_to_queue_log";
    }

    if (modified)
        return name;

    return std::nullopt;
}

bool isQueueSetting(std::string_view name)
{
#define QUEUE_SETTING_NAME(TYPE, NAME, ...) #NAME,
    static constexpr std::string_view queue_setting_names[] = {OBJECT_STORAGE_QUEUE_RELATED_SETTINGS(QUEUE_SETTING_NAME, QUEUE_SETTING_NAME)};
#undef QUEUE_SETTING_NAME
    return std::ranges::contains(queue_setting_names, name);
}

}

void ObjectStorageQueueSettings::dumpToSystemEngineSettingsColumns(
    MutableColumnsAndConstraints & params,
    const std::string & table_name,
    const std::string & database_name,
    const StorageObjectStorageQueue & storage,
    bool display_secrets) const
{
    MutableColumns & res_columns = params.res_columns;
    auto metadata_snapshot = storage.getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
    auto settings_changes_ast = metadata_snapshot->getSettingsChanges();
    if (!settings_changes_ast)
        return;

    /// We cannot use setting.isValueChanged(), because we do not store initial settings in storage.
    /// Therefore check if the setting was changed via table metadata.
    /// The metadata keeps the names as written in `CREATE TABLE`, which can have the legacy `s3queue_` prefix.
    const auto & settings_changes = settings_changes_ast->as<ASTSetQuery>()->changes;
    auto is_changed = [&](const std::string & setting_name) -> bool
    {
        return settings_changes.end() != std::find_if(
            settings_changes.begin(), settings_changes.end(),
            [&](const SettingChange & change)
            {
                return adjustSettingName(change.name).value_or(change.name) == setting_name;
            });
    };
    auto is_changeable = [&](const std::string & setting_name) -> bool
    {
        return StorageObjectStorageQueue::isSettingChangeable(setting_name, (*this)[ObjectStorageQueueSetting::mode], storage.getType());
    };
    /// Hides what `SHOW CREATE TABLE` hides. A secret is hidden whole, as its masker renders SQL.
    /// A format setting is rendered as in `system.settings`.
    auto render_value = [&](const auto & setting) -> String
    {
        const auto & setting_name = setting.getName();
        const Field value = setting.getValue();
        if (!display_secrets)
        {
            if (auto masked = getSecretArgumentsFinder().renderSecretSetting(setting_name, value); masked && masked->contains(HIDDEN_SECRET))
                return String(HIDDEN_SECRET);
        }
        String rendered = isQueueSetting(setting_name) ? convertFieldToString(value) : setting.getValueString(display_secrets);
        if (!display_secrets)
            CoreSettings::maskSettingValue(setting_name, value, rendered);
        return rendered;
    };

    for (const auto & change : impl->all())
    {
        size_t i = 0;
        const auto & name = change.getName();
        res_columns[i]->insert(database_name);
        ++i;
        res_columns[i]->insert(table_name);
        ++i;
        res_columns[i]->insert(name);
        ++i;
        res_columns[i]->insert(render_value(change));
        ++i;
        res_columns[i]->insert(change.getTypeName());
        ++i;
        res_columns[i]->insert(is_changed(name));
        ++i;
        res_columns[i]->insert(change.getDescription());
        ++i;
        res_columns[i]->insert(is_changeable(name));
        ++i;
    }
}

ObjectStorageQueueSettings::~ObjectStorageQueueSettings() = default;

OBJECT_STORAGE_QUEUE_SETTINGS_SUPPORTED_TYPES(ObjectStorageQueueSettings, IMPLEMENT_SETTING_SUBSCRIPT_OPERATOR)


void ObjectStorageQueueSettings::applyChanges(const SettingsChanges & changes)
{
    impl->applyChanges(changes);
}

SettingsChanges ObjectStorageQueueSettings::normalizeChanges(const SettingsChanges & changes)
{
    SettingsChanges normalized = changes;
    for (auto & change : normalized)
    {
        if (auto maybe_new_name = adjustSettingName(change.name); maybe_new_name.has_value())
            change.name = std::string{*maybe_new_name};
    }
    return normalized;
}

void ObjectStorageQueueSettings::loadFromQuery(ASTStorage & storage_def, bool is_attach, const StorageID & storage_id)
{
    if (storage_def.settings)
    {
        try
        {
            std::vector<std::string> ignore_settings;
            /// We support settings starting with `s3queue_` for compatibility.
            auto settings_changes = normalizeChanges(storage_def.settings->changes);

            std::set<std::string> names;

            for (const auto & change : settings_changes)
            {
                if (change.name == "current_shard_num")
                    ignore_settings.push_back(change.name);
                else if (change.name == "total_shards_num")
                    ignore_settings.push_back(change.name);
                else
                {
                    bool inserted = names.insert(change.name).second;
                    if (!inserted)
                    {
                        if (is_attach)
                        {
                            /// `applyChanges` below applies the changes in order, so the last one wins.
                            LOG_WARNING(
                                getLogger("StorageObjectStorageQueue"),
                                "Storage {} has a duplicated setting {}. "
                                "Will use the last declared setting's value",
                                storage_id.getNameForLogs(), change.name);
                        }
                        else
                        {
                            throw Exception(
                                ErrorCodes::BAD_ARGUMENTS,
                                "Setting {} is defined multiple times", change.name);
                        }
                    }
                }
            }

            for (const auto & setting : ignore_settings)
                settings_changes.removeSetting(setting);

            impl->applyChanges(settings_changes);
        }
        catch (Exception & e)
        {
            if (e.code() == ErrorCodes::UNKNOWN_SETTING)
                e.addMessage("for storage " + storage_def.engine->name);
            throw;
        }
    }
    else
    {
        auto settings_ast = make_intrusive<ASTSetQuery>();
        settings_ast->is_standalone = false;
        storage_def.set(storage_def.settings, settings_ast);
    }
}

Field ObjectStorageQueueSettings::get(const std::string & name)
{
    return impl->get(name);
}

bool ObjectStorageQueueSettings::hasBuiltin(std::string_view name)
{
    if (auto maybe_new_name = adjustSettingName(name); maybe_new_name.has_value())
        name = *maybe_new_name;
    return ObjectStorageQueueSettingsImpl::hasBuiltin(name);
}

SettingsChanges ObjectStorageQueueSettings::getFormatSettingsChanges(const Settings & settings)
{
    SettingsChanges changes;
    const ObjectStorageQueueSettingsImpl defaults;
    for (const auto & setting : defaults.all())
    {
        const auto & name = setting.getName();
        if (isQueueSetting(name))
            continue;
        Field value = settings.get(name);
        if (value != setting.getValue())
            changes.emplace_back(name, std::move(value));
    }
    return changes;
}
}
