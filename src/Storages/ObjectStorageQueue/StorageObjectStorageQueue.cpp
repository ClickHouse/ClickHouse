#include <algorithm>
#include <array>
#include <optional>

#include <Core/BackgroundSchedulePool.h>
#include <Core/ServerSettings.h>
#include <Formats/EscapingRuleUtils.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatParserSharedResources.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <IO/CompressionMethod.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Databases/DatabasesCommon.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/InsertDependenciesBuilder.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTInsertQuery.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/ISource.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/Sources/NullSource.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/AlterCommands.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Databases/LoadingStrictnessLevel.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueIFileMetadata.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueMetadata.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueMoveDestinationAccess.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueOrderedFileMetadata.h>
#include <Storages/StreamingStorageRegistry.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueSettings.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueTableMetadata.h>
#include <Storages/ObjectStorageQueue/StorageObjectStorageQueue.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageSnapshot.h>
#include <Storages/VirtualColumnUtils.h>
#include <Storages/prepareReadingFromFormat.h>
#include <Storages/HivePartitioningUtils.h>
#include <Storages/StreamingSQLSecurity.h>
#include <Common/CurrentThread.h>
#include <Common/DimensionalMetrics.h>
#include <Common/FieldVisitorToString.h>
#include <Common/FailPoint.h>
#include <Common/Macros.h>
#include <Common/ProfileEvents.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/quoteString.h>
#include <Common/randomSeed.h>

#include <Poco/Event.h>

#include <fmt/ranges.h>

#include "config.h"
#if USE_AWS_S3
#include <Storages/ObjectStorage/S3/Configuration.h>
#endif

namespace ProfileEvents
{
    extern const Event ObjectStorageQueueCommitRequests;
    extern const Event ObjectStorageQueueSuccessfulCommits;
    extern const Event ObjectStorageQueueUnsuccessfulCommits;
    extern const Event ObjectStorageQueueInsertIterations;
    extern const Event ObjectStorageQueueIteratorInvalidations;
    extern const Event ObjectStorageQueueProcessedRows;
    extern const Event ObjectStorageQueueRemoveObjectFailures;
    extern const Event ZooKeeperWatchTriggeredObjectStorageQueue;
}

namespace DimensionalMetrics
{
    extern MetricFamily & ObjectStorageQueueFailures;
    extern MetricFamily & ObjectStorageQueueLastPollTimestamp;
}


namespace DB
{
namespace Setting
{
    extern const SettingsString s3queue_default_zookeeper_path;
    extern const SettingsBool s3queue_enable_logging_to_s3queue_log;
    extern const SettingsBool stream_like_engine_allow_direct_select;
    extern const SettingsBool use_concurrency_control;
    extern const SettingsBool deduplicate_blocks_in_dependent_materialized_views;
    extern const SettingsUInt64 keeper_max_retries;
    extern const SettingsUInt64 keeper_retry_initial_backoff_ms;
    extern const SettingsUInt64 keeper_retry_max_backoff_ms;
    extern const SettingsUInt64 interactive_delay;
}

namespace FailPoints
{
    extern const char object_storage_queue_fail_commit[];
    extern const char object_storage_queue_fail_commit_once[];
    extern const char object_storage_queue_fail_commit_after_success[];
    extern const char object_storage_queue_fail_after_insert[];
    extern const char object_storage_queue_fail_startup[];
    extern const char object_storage_queue_pause_after_commit[];
    extern const char object_storage_queue_pause_in_direct_select[];
}

namespace ServerSetting
{
    extern const ServerSettingsUInt64 keeper_multiread_batch_size;
    extern const ServerSettingsBool s3queue_disable_streaming;
}

namespace ObjectStorageQueueSetting
{
    extern const ObjectStorageQueueSettingsUInt32 cleanup_interval_max_ms;
    extern const ObjectStorageQueueSettingsUInt32 cleanup_interval_min_ms;
    extern const ObjectStorageQueueSettingsUInt32 enable_logging_to_queue_log;
    extern const ObjectStorageQueueSettingsUInt64 input_format_parquet_memory_high_watermark;
    extern const ObjectStorageQueueSettingsUInt64 input_format_parquet_prefer_block_bytes;
    extern const ObjectStorageQueueSettingsString keeper_path;
    extern const ObjectStorageQueueSettingsObjectStorageQueueMode mode;
    extern const ObjectStorageQueueSettingsObjectStorageQueueBucketingMode bucketing_mode;
    extern const ObjectStorageQueueSettingsObjectStorageQueuePartitioningMode partitioning_mode;
    extern const ObjectStorageQueueSettingsString partition_regex;
    extern const ObjectStorageQueueSettingsString partition_component;
    extern const ObjectStorageQueueSettingsUInt64 max_processed_bytes_before_commit;
    extern const ObjectStorageQueueSettingsUInt64 max_processed_files_before_commit;
    extern const ObjectStorageQueueSettingsUInt64 max_processed_rows_before_commit;
    extern const ObjectStorageQueueSettingsUInt64 max_processing_time_sec_before_commit;
    extern const ObjectStorageQueueSettingsUInt64 polling_min_timeout_ms;
    extern const ObjectStorageQueueSettingsUInt64 polling_max_timeout_ms;
    extern const ObjectStorageQueueSettingsUInt64 polling_backoff_ms;
    extern const ObjectStorageQueueSettingsUInt64 processing_threads_num;
    extern const ObjectStorageQueueSettingsBool parallel_inserts;
    extern const ObjectStorageQueueSettingsUInt64 buckets;
    extern const ObjectStorageQueueSettingsUInt64 tracked_file_ttl_sec;
    extern const ObjectStorageQueueSettingsUInt64 tracked_files_limit;
    extern const ObjectStorageQueueSettingsString last_processed_path;
    extern const ObjectStorageQueueSettingsUInt64 loading_retries;
    extern const ObjectStorageQueueSettingsObjectStorageQueueAction after_processing;
    extern const ObjectStorageQueueSettingsUInt64 list_objects_batch_size;
    extern const ObjectStorageQueueSettingsBool enable_hash_ring_filtering;
    extern const ObjectStorageQueueSettingsUInt64 min_insert_block_size_rows_for_materialized_views;
    extern const ObjectStorageQueueSettingsUInt64 min_insert_block_size_bytes_for_materialized_views;
    extern const ObjectStorageQueueSettingsBool use_persistent_processing_nodes;
    extern const ObjectStorageQueueSettingsBool commit_on_select;
    extern const ObjectStorageQueueSettingsBool deduplication_v2;
    extern const ObjectStorageQueueSettingsUInt32 persistent_processing_node_ttl_seconds;
    extern const ObjectStorageQueueSettingsUInt32 processing_state_cache_ttl_seconds;
    extern const ObjectStorageQueueSettingsUInt32 after_processing_retries;
    extern const ObjectStorageQueueSettingsString after_processing_move_uri;
    extern const ObjectStorageQueueSettingsString after_processing_move_prefix;
    extern const ObjectStorageQueueSettingsBool after_processing_move_preserve_path;
    extern const ObjectStorageQueueSettingsBool after_processing_move_preserve_tags;
    extern const ObjectStorageQueueSettingsString after_processing_move_access_key_id;
    extern const ObjectStorageQueueSettingsSecretString after_processing_move_secret_access_key;
    extern const ObjectStorageQueueSettingsString after_processing_move_connection_string;
    extern const ObjectStorageQueueSettingsString after_processing_move_container;
    extern const ObjectStorageQueueSettingsString after_processing_tag_key;
    extern const ObjectStorageQueueSettingsString after_processing_tag_value;
    extern const ObjectStorageQueueSettingsBool use_hive_partitioning;
    extern const ObjectStorageQueueSettingsUInt64 metadata_cache_size_bytes;
    extern const ObjectStorageQueueSettingsUInt64 metadata_cache_size_elements;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int BAD_QUERY_PARAMETER;
    extern const int QUERY_NOT_ALLOWED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int NOT_IMPLEMENTED;
    extern const int FAULT_INJECTED;
    extern const int KEEPER_EXCEPTION;
    extern const int QUERY_WAS_CANCELLED;
    extern const int TIMEOUT_EXCEEDED;
    extern const int TABLE_IS_DROPPED;
    extern const int OBJECT_STORAGE_QUEUE_POST_PROCESSING_FAILED;
}

namespace
{
    /// What `after_processing = 'move'` needs of its destination: an S3 one or an Azure one, each given in full, or a prefix.
    /// Checked when the settings are set, and again by every batch before it claims a file, because the action is shared
    /// through the Keeper metadata by every table of the Keeper path, while the destination belongs to each table.
    void checkMoveDestinationIsComplete(
        bool move_uri,
        bool move_access_key_id,
        bool move_secret_access_key,
        bool move_connection_string,
        bool move_container,
        bool move_prefix)
    {
        if (move_uri || move_access_key_id || move_secret_access_key)
        {
            if (!move_uri || !move_access_key_id || !move_secret_access_key)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Move to S3 bucket requires all of settings: move_uri, move_access_key_id, move_secret_access_key");
            }
            if (move_connection_string || move_container)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Unexpected Azure settings when S3 settings are provided:{}{}",
                    move_connection_string ? " move_connection_string" : "",
                    move_container ? " move_container" : "");
            }
        }
        else if (move_connection_string || move_container)
        {
            if (!move_connection_string || !move_container)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Move to Azure container requires all of settings: move_connection_string, move_container");
            }
        }
        else if (!move_prefix)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Move of processed objects requires specifying target bucket/container or prefix");
        }
    }

    /// The move uses only the destination of the storage type of the table, so only that one is checked.
    void checkMoveDestinationHost(
        ObjectStorageType type,
        const String & move_uri,
        const String & move_connection_string,
        const String & move_container,
        const RemoteHostFilter & filter)
    {
        if (type == ObjectStorageType::S3)
            checkObjectStorageQueueS3MoveDestinationHost(move_uri, filter);
        else if (type == ObjectStorageType::Azure)
            checkObjectStorageQueueAzureMoveDestinationHost(move_connection_string, move_container, filter);
    }

    void validateSettings(
        ObjectStorageQueueSettings & queue_settings,
        ObjectStorageType type,
        const RemoteHostFilter & remote_host_filter,
        bool is_attach,
        bool is_loading_from_existing_metadata)
    {
        if (!is_attach && !queue_settings[ObjectStorageQueueSetting::mode].changed)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting `mode` (Unordered/Ordered/Exclusive) is not specified, but is required.");
        }
        /// In case !is_attach, we leave Ordered mode as default for compatibility.

        if (!queue_settings[ObjectStorageQueueSetting::processing_threads_num])
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting `processing_threads_num` cannot be set to zero");
        }

        if (queue_settings[ObjectStorageQueueSetting::cleanup_interval_min_ms] > queue_settings[ObjectStorageQueueSetting::cleanup_interval_max_ms])
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Setting `cleanup_interval_min_ms` ({}) must be less or equal to `cleanup_interval_max_ms` ({})",
                queue_settings[ObjectStorageQueueSetting::cleanup_interval_min_ms].value,
                queue_settings[ObjectStorageQueueSetting::cleanup_interval_max_ms].value);
        }
        /// Only the S3 move path reads and restates tags, so accepting either value elsewhere would be a no-op.
        if (type != ObjectStorageType::S3 && queue_settings[ObjectStorageQueueSetting::after_processing_move_preserve_tags].changed)
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Setting `after_processing_move_preserve_tags` is supported only for S3 object storage, not for {}",
                type);
        }
        if (queue_settings[ObjectStorageQueueSetting::after_processing] == ObjectStorageQueueAction::MOVE)
        {
            bool move_uri = !queue_settings[ObjectStorageQueueSetting::after_processing_move_uri].toString().empty();
            bool move_access_key_id = !queue_settings[ObjectStorageQueueSetting::after_processing_move_access_key_id].toString().empty();
            bool move_secret_access_key = !queue_settings[ObjectStorageQueueSetting::after_processing_move_secret_access_key].value.empty();
            bool move_connection_string = !queue_settings[ObjectStorageQueueSetting::after_processing_move_connection_string].toString().empty();
            bool move_container = !queue_settings[ObjectStorageQueueSetting::after_processing_move_container].toString().empty();
            bool move_prefix = !queue_settings[ObjectStorageQueueSetting::after_processing_move_prefix].toString().empty();

            checkMoveDestinationIsComplete(
                move_uri, move_access_key_id, move_secret_access_key, move_connection_string, move_container, move_prefix);

            /// A full user `ATTACH` is fresh input as well, so only a definition stored on this server is exempt.
            if (move_connection_string && move_container && !move_uri && !is_loading_from_existing_metadata)
                ObjectStorageQueuePostProcessor::checkAzureMoveDestination(
                    queue_settings[ObjectStorageQueueSetting::after_processing_move_connection_string].toString(),
                    queue_settings[ObjectStorageQueueSetting::after_processing_move_container].toString());
        }

        /// The host filter of `configuration` covers the source only, so the move destination is checked here.
        /// It is checked whenever it is set, not only for `after_processing = 'move'`: otherwise a table created with
        /// `after_processing = 'keep'` and a destination that is not allowed could be switched to `move` by an `ALTER`
        /// that does not change the destination. A table loaded from existing metadata must never fail to load.
        if (!is_loading_from_existing_metadata)
        {
            checkMoveDestinationHost(
                type,
                queue_settings[ObjectStorageQueueSetting::after_processing_move_uri].value,
                queue_settings[ObjectStorageQueueSetting::after_processing_move_connection_string].value,
                queue_settings[ObjectStorageQueueSetting::after_processing_move_container].value,
                remote_host_filter);
        }

        if (queue_settings[ObjectStorageQueueSetting::after_processing] == ObjectStorageQueueAction::TAG)
        {
            if (queue_settings[ObjectStorageQueueSetting::after_processing_tag_key].toString().empty())
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "after_processing action 'tag' requires non-empty after_processing_tag_key");
            }
            if (queue_settings[ObjectStorageQueueSetting::after_processing_tag_value].toString().empty())
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "after_processing action 'tag' requires non-empty after_processing_tag_value");
            }
        }

        if (!is_attach &&
            queue_settings[ObjectStorageQueueSetting::mode] == ObjectStorageQueueMode::EXCLUSIVE &&
            queue_settings[ObjectStorageQueueSetting::commit_on_select].changed)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The setting `commit_on_select` makes no sense with mode='exclusive'.\n"
                "Exclusive mode relies on `metadata_cache_size_elements` and `metadata_cache_size_bytes` for tracking file state.");
        }
    }

    std::shared_ptr<ObjectStorageQueueLog> getQueueLog(
        const ObjectStoragePtr & storage,
        const ContextPtr & context,
        bool enable_logging_to_queue_log)
    {
        const auto & settings = context->getSettingsRef();
        switch (storage->getType())
        {
            case DB::ObjectStorageType::S3:
            {
                if (enable_logging_to_queue_log || settings[Setting::s3queue_enable_logging_to_s3queue_log])
                    return context->getS3QueueLog();
                return nullptr;
            }
            case DB::ObjectStorageType::Azure:
            {
                if (enable_logging_to_queue_log)
                    return context->getAzureQueueLog();
                return nullptr;
            }
            default:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected object storage type: {}", storage->getType());
        }
    }

    /// All files share one processed position, so they must be committed by one INSERT at a time.
    bool isOrderedWithoutBuckets(const ObjectStorageQueueMetadata & metadata)
    {
        return metadata.getTableMetadata().getMode() == ObjectStorageQueueMode::ORDERED && !metadata.useBucketsForProcessing();
    }
}

StorageObjectStorageQueue::StorageObjectStorageQueue(
    std::unique_ptr<ObjectStorageQueueSettings> queue_settings_,
    const StorageObjectStorageConfigurationPtr & configuration_,
    const StorageID & table_id_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_,
    const String & comment,
    ContextPtr context_,
    bool allow_server_credentials_in_user_queries_,
    std::optional<FormatSettings> format_settings_,
    SettingsChanges format_settings_changes_,
    ASTStorage * engine_args,
    LoadingStrictnessLevel mode,
    ObjectStorageQueueTableMetadata::Source source,
    bool strict_metadata_check,
    bool keep_data_in_keeper_)
    : IStreamingStorage(table_id_)
    , WithContext(context_)
    , type(configuration_->getType())
    , engine_name(engine_args->engine->name)
    , enable_logging_to_queue_log((*queue_settings_)[ObjectStorageQueueSetting::enable_logging_to_queue_log])
    , parallel_inserts((*queue_settings_)[ObjectStorageQueueSetting::parallel_inserts])
    , polling_min_timeout_ms((*queue_settings_)[ObjectStorageQueueSetting::polling_min_timeout_ms])
    , polling_max_timeout_ms((*queue_settings_)[ObjectStorageQueueSetting::polling_max_timeout_ms])
    , polling_backoff_ms((*queue_settings_)[ObjectStorageQueueSetting::polling_backoff_ms])
    , list_objects_batch_size((*queue_settings_)[ObjectStorageQueueSetting::list_objects_batch_size])
    , enable_hash_ring_filtering((*queue_settings_)[ObjectStorageQueueSetting::enable_hash_ring_filtering])
    , commit_settings(CommitSettings{
        .max_processed_files_before_commit = (*queue_settings_)[ObjectStorageQueueSetting::max_processed_files_before_commit],
        .max_processed_rows_before_commit = (*queue_settings_)[ObjectStorageQueueSetting::max_processed_rows_before_commit],
        .max_processed_bytes_before_commit = (*queue_settings_)[ObjectStorageQueueSetting::max_processed_bytes_before_commit],
        .max_processing_time_sec_before_commit = (*queue_settings_)[ObjectStorageQueueSetting::max_processing_time_sec_before_commit],
    })
    , after_processing_settings(AfterProcessingSettings{
        .after_processing_retries = (*queue_settings_)[ObjectStorageQueueSetting::after_processing_retries],
        .after_processing_move_uri = (*queue_settings_)[ObjectStorageQueueSetting::after_processing_move_uri],
        .after_processing_move_prefix = (*queue_settings_)[ObjectStorageQueueSetting::after_processing_move_prefix],
        .after_processing_move_preserve_path = (*queue_settings_)[ObjectStorageQueueSetting::after_processing_move_preserve_path],
        .after_processing_move_preserve_tags = (*queue_settings_)[ObjectStorageQueueSetting::after_processing_move_preserve_tags],
        .after_processing_move_access_key_id = (*queue_settings_)[ObjectStorageQueueSetting::after_processing_move_access_key_id],
        .after_processing_move_secret_access_key = (*queue_settings_)[ObjectStorageQueueSetting::after_processing_move_secret_access_key],
        .after_processing_move_connection_string = (*queue_settings_)[ObjectStorageQueueSetting::after_processing_move_connection_string],
        .after_processing_move_container = (*queue_settings_)[ObjectStorageQueueSetting::after_processing_move_container],
        .after_processing_tag_key = (*queue_settings_)[ObjectStorageQueueSetting::after_processing_tag_key],
        .after_processing_tag_value = (*queue_settings_)[ObjectStorageQueueSetting::after_processing_tag_value],
    })
    , commit_on_select((*queue_settings_)[ObjectStorageQueueSetting::commit_on_select])
    , deduplication_v2((*queue_settings_)[ObjectStorageQueueSetting::deduplication_v2])
    , min_insert_block_size_rows_for_materialized_views((*queue_settings_)[ObjectStorageQueueSetting::min_insert_block_size_rows_for_materialized_views])
    , min_insert_block_size_bytes_for_materialized_views((*queue_settings_)[ObjectStorageQueueSetting::min_insert_block_size_bytes_for_materialized_views])
    , configuration{configuration_}
    , format_settings(std::move(format_settings_))
    , format_settings_changes(std::move(format_settings_changes_))
    , log(getLogger(fmt::format("Storage{}Queue ({})", configuration->getEngineName(), table_id_.getFullTableName())))
    , can_be_moved_between_databases((*queue_settings_)[ObjectStorageQueueSetting::keeper_path].changed)
    , keep_data_in_keeper(keep_data_in_keeper_)
    , use_hive_partitioning((*queue_settings_)[ObjectStorageQueueSetting::use_hive_partitioning])
{
    auto component_guard = Coordination::setCurrentComponent("StorageObjectStorageQueue::StorageObjectStorageQueue");
#if USE_AWS_S3
    if (const auto * s3_configuration = dynamic_cast<const StorageS3Configuration *>(configuration.get()))
        after_processing_settings.url_selects_version = !s3_configuration->url.version_id.empty();
#endif
    const auto & read_path = configuration->getPathForRead();
    if (read_path.path.empty())
    {
        configuration->setPathForRead({"/*"});
    }
    else if (read_path.path.ends_with('/'))
    {
        configuration->setPathForRead({read_path.path + '*'});
    }
    else if (!read_path.hasGlobs())
    {
        throw Exception(ErrorCodes::BAD_QUERY_PARAMETER, "ObjectStorageQueue url must either end with '/' or contain globs");
    }

    /// A stored definition is not validated again.
    const bool is_fresh_definition = isFreshDefinition(mode);
    const bool is_attach = !is_fresh_definition;
    validateSettings(*queue_settings_, type, context_->getRemoteHostFilter(), is_attach, isLoadingFromExistingMetadata(mode));
    /// A replayed definition (also a short `ATTACH`) may have user information in the S3 move URL from an older version: it is ignored.
    if (type == ObjectStorageType::S3
        && objectStorageQueueS3MoveDestinationHasUserInfo((*queue_settings_)[ObjectStorageQueueSetting::after_processing_move_uri].value))
    {
        if (!configuration->is_replayed_definition)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "User information is not supported in `after_processing_move_uri`");

        LOG_WARNING(
            log,
            "The S3 move destination of table {} has user information. User information is not supported in an S3 URL, so it is "
            "ignored. Remove it from `after_processing_move_uri`.",
            table_id_.getNameForLogs());
    }

    /// The object storage S3 client is built once here and reused by background threads, so the effective
    /// per-session credential restriction must be captured now from the CREATE query (its
    /// `s3_allow_server_credentials_in_user_queries` value arrives as `allow_server_credentials_in_user_queries_`).
    /// The restriction is NOT relaxed when loading from existing metadata: a queue whose definition resolves to
    /// server-managed credentials (e.g. a named collection later re-bound to `use_environment_credentials = 1`)
    /// must not silently regain the server identity on restart, since that is something a user `CREATE`/`ATTACH`
    /// of the same definition would be refused. Instead, flagging the load lets `getClient` downgrade such a
    /// queue to an anonymous client (so the server still starts and the queue is merely inaccessible) rather
    /// than escalating or aborting startup, controlled by the server setting
    /// `s3_load_table_anonymously_if_credentials_restricted`. `context_` stays the persistent global context
    /// held weakly by `WithContext`, and `createObjectStorage` copies the context it is given into its
    /// credential refresher, so the transient settings copy here is safe.
    configuration->is_loading_from_existing_metadata = isLoadingFromExistingMetadata(mode);

    /// Server-internal log-pipeline S3Queue tables live in the `system` database and are named `<log>_s3queue`.
    /// Users cannot create tables there, so this is a safe internal marker. These tables must never abort server
    /// startup when server-managed credentials are restricted: force the anonymous-load fallback in `getClient`
    /// even if the operator disabled `s3_load_table_anonymously_if_credentials_restricted`. Their bootstrap
    /// re-credentials the client in place right after startup.
    if (table_id_.database_name == DatabaseCatalog::SYSTEM_DATABASE && table_id_.table_name.ends_with("_s3queue"))
        configuration->force_anonymous_load_fallback = true;

    auto object_storage_context = Context::createCopy(context_);
    object_storage_context->setSetting(
        "s3_allow_server_credentials_in_user_queries",
        allow_server_credentials_in_user_queries_);

    object_storage = configuration->createObjectStorage(object_storage_context, /* is_readonly */true, /* credentials_provider */ nullptr);
    /// Like `validateSettings`, check only a fresh definition: a stored one (startup, or a bare `ATTACH TABLE` after
    /// `DETACH`) may predate the check, and `moveS3Objects` refuses such a move at processing time anyway.
    if (is_fresh_definition && (*queue_settings_)[ObjectStorageQueueSetting::after_processing] == ObjectStorageQueueAction::MOVE)
        ObjectStorageQueuePostProcessor::checkS3MoveDestination(
            (*queue_settings_)[ObjectStorageQueueSetting::after_processing_move_uri],
            (*queue_settings_)[ObjectStorageQueueSetting::after_processing_move_prefix],
            (*queue_settings_)[ObjectStorageQueueSetting::after_processing_move_preserve_path],
            *object_storage);
    FormatFactory::instance().checkFormatName(configuration->format);
    configuration->check(context_);

    ColumnsDescription columns{columns_};
    std::string sample_path;
    resolveSchemaAndFormat(columns, configuration->format, object_storage, configuration, format_settings, sample_path, context_);
    configuration->check(context_);

    bool is_path_with_hive_partitioning = false;
    if (use_hive_partitioning)
    {
        hive_partition_columns_to_read_from_file_path = HivePartitioningUtils::extractHivePartitionColumnsFromPath(
            columns, configuration->getRawPath().path, format_settings, context_);

        is_path_with_hive_partitioning = !hive_partition_columns_to_read_from_file_path.empty();
        if (is_path_with_hive_partitioning)
        {
            auto hive_columns_set = hive_partition_columns_to_read_from_file_path.getNameSet();
            for (const auto & column : columns.getAllPhysical())
            {
                auto hive_column = hive_columns_set.find(column.getNameInStorage());
                if (hive_column == hive_columns_set.end())
                    file_columns.emplace_back(column);
                else
                    hive_columns_set.erase(hive_column);
            }

            /// All hive columns must be in storage schema
            if (!hive_columns_set.empty())
            {
                throw Exception(
                    ErrorCodes::BAD_QUERY_PARAMETER,
                    "All hive partitioning columns must be in engine schema. "
                    "Next columns not found: {}",
                    fmt::join(hive_columns_set, ", "));
            }
        }
    }

    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns);
    storage_metadata.setConstraints(constraints_);
    storage_metadata.setComment(comment);
    if (engine_args->settings)
        storage_metadata.setSettingsChanges(engine_args->settings->ptr());
    storage_metadata.setVirtuals(VirtualColumnUtils::getVirtualsForFileLikeStorage(storage_metadata.columns, context_));
    setInMemoryMetadata(storage_metadata);

    Macros::MacroExpansionInfo macro_info;
    zk_path = chooseZooKeeperPath(
        getContext(),
        table_id_,
        context_->getSettingsRef(),
        *queue_settings_,
        UUIDHelpers::Nil,
        &zookeeper_name,
        &macro_info);
    if (macro_info.expanded_database)
        keeper_path_database_name = table_id_.database_name;
    LOG_INFO(log, "Using zookeeper path: {}", zk_path);

    if (strict_metadata_check && source.empty())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Cannot identify the source of the queue: the Azure endpoint is not an `http://` or `https://` URL");

    auto table_metadata = ObjectStorageQueueMetadata::syncWithKeeper(
        zookeeper_name,
        zk_path,
        *queue_settings_,
        storage_metadata.getColumns(),
        configuration_->format,
        context_,
        source,
        strict_metadata_check,
        log);

    if (table_metadata.getMode() == ObjectStorageQueueMode::EXCLUSIVE)
    {
        // Always track file state in metadata cache.
        commit_on_select = true;
    }

    ObjectStorageType storage_type = engine_name == "S3Queue" ? ObjectStorageType::S3 : ObjectStorageType::Azure;

    const size_t task_count = parallel_inserts ? table_metadata.processing_threads_num.load() : 1;

    temp_metadata = std::make_unique<ObjectStorageQueueMetadata>(
        storage_type,
        zookeeper_name,
        zk_path,
        std::move(table_metadata),
        (*queue_settings_)[ObjectStorageQueueSetting::cleanup_interval_min_ms],
        (*queue_settings_)[ObjectStorageQueueSetting::cleanup_interval_max_ms],
        /* use_persistent_processing_nodes */true,
        (*queue_settings_)[ObjectStorageQueueSetting::persistent_processing_node_ttl_seconds],
        (*queue_settings_)[ObjectStorageQueueSetting::processing_state_cache_ttl_seconds],
        getContext()->getServerSettings()[ServerSetting::keeper_multiread_batch_size],
        (*queue_settings_)[ObjectStorageQueueSetting::metadata_cache_size_bytes],
        (*queue_settings_)[ObjectStorageQueueSetting::metadata_cache_size_elements]);

    if (task_count > 1 && isOrderedWithoutBuckets(*temp_metadata))
        LOG_WARNING(log, "Setting `parallel_inserts` has no effect in ordered mode without buckets: files are inserted by one INSERT");

    setStreamingTasks(createStreamingTasks(task_count));
    max_files_override.reset();
}

StorageObjectStorageQueue::~StorageObjectStorageQueue()
{
    /// Normally `shutdown` has already deactivated the streaming tasks. But a storage can be destroyed
    /// without `shutdown` (e.g. when `CREATE TABLE` fails after `startup`), and the holders in
    /// `streaming_tasks` would deactivate the tasks only after the members used by `threadFunc`
    /// (declared after them) are destroyed. Deactivate them first, waiting for a running task to finish.
    std::lock_guard lock(streaming_tasks_mutex);
    for (auto & task : streaming_tasks)
        task->holder->deactivate();
}

StorageObjectStorageQueue::StreamingTasks StorageObjectStorageQueue::createStreamingTasks(size_t count)
{
    StreamingTasks tasks;
    tasks.reserve(count);
    for (size_t i = 0; i < count; ++i)
    {
        auto * task = tasks.emplace_back(std::make_unique<StreamingTask>()).get();
        /// Message-broker streaming loops run on the dedicated MessageBrokerSchedulePool, like RabbitMQ/NATS/Kafka.
        task->holder = getContext()->getMessageBrokerSchedulePool()->createTask(getStorageID(), "ObjectStorageQueueStreamingTask", [this, task, i]{ threadFunc(*task, i); });
        /// Otherwise `SYSTEM START`/`SYSTEM REFRESH` can schedule the task before the caller is ready.
        task->holder->deactivate();
    }
    return tasks;
}

void StorageObjectStorageQueue::setStreamingTasks(StreamingTasks tasks)
{
    UInt64 initial_reschedule_interval_ms = 0;
    {
        std::lock_guard lock(mutex);
        initial_reschedule_interval_ms = polling_min_timeout_ms;
    }
    for (auto & task : tasks)
        task->reschedule_interval_ms = initial_reschedule_interval_ms;

    std::lock_guard lock(streaming_tasks_mutex);
    /// New tasks should not replay REFRESH that had been already handled.
    if (!streaming_tasks.empty())
    {
        for (auto & task : tasks)
            task->refresh_epoch = streaming_tasks.front()->refresh_epoch;
    }
    streaming_tasks = std::move(tasks);
    streaming_tasks_count = streaming_tasks.size();
}

void StorageObjectStorageQueue::startup()
{
    if (startup_finished)
    {
        LOG_TRACE(log, "Startup was already successfully called");
        return;
    }

    auto component_guard = Coordination::setCurrentComponent("StorageObjectStorageQueue::startup");
    /// Create metadata in keeper if it does not exits yet.
    /// Create a persistent node for the table under /registry node.
    bool created_new_metadata = false;
    /// Keep a local handle: the factory call and the startup below do keeper I/O, which must not
    /// run under `mutex`.
    auto metadata = ObjectStorageQueueMetadataFactory::instance().getOrCreate(
        zookeeper_name,
        zk_path,
        std::move(temp_metadata),
        getStorageID(),
        created_new_metadata);
    {
        std::lock_guard lock(mutex);
        files_metadata = metadata;
    }

    /// Register the metadata in startup(), unregister in shutdown.
    /// (If startup is never called, shutdown also won't be called.)
    SCOPE_EXIT_SAFE({
        if (!startup_finished)
        {
            /// Unregister table metadata from keeper and remove metadata from keeper,
            /// if it was just created by us (created_new_metadata == true)
            /// and if /registry is empty (no table was concurrently created).
            ObjectStorageQueueMetadataFactory::instance().remove(
                zookeeper_name,
                zk_path,
                getStorageID(),
                /* is_drop */created_new_metadata,
                /* keep_data_in_keeper */false);

            std::lock_guard lock(mutex);
            files_metadata.reset();
        }
    });

    /// Register table as a Queue table on this server.
    /// This will allow to execute shutdown of Queue tables
    /// before shutting down all other tables on server shutdown.
    StreamingStorageRegistry::instance().registerTable(getStorageID());
    SCOPE_EXIT_SAFE({
        if (!startup_finished)
            StreamingStorageRegistry::instance().unregisterTable(getStorageID(), /* if_exists */ true);
    });

    fiu_do_on(FailPoints::object_storage_queue_fail_startup, {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Failed to startup");
    });

    /// Start background tasks.
    metadata->startup();

    /// The value 0 means "not polled yet". It is set before the tasks start, because they set the real time.
    DimensionalMetrics::set(
        DimensionalMetrics::ObjectStorageQueueLastPollTimestamp, {getStorageID().getDatabaseName(), getStorageID().getTableName()}, 0);
    SCOPE_EXIT_SAFE({
        if (!startup_finished)
            removeGaugeMetrics(getStorageID(), nullptr);
    });

    {
        std::lock_guard lock(streaming_tasks_mutex);
        for (auto & task : streaming_tasks)
            task->holder->activateAndSchedule();
    }

    startup_finished = true;
}

void StorageObjectStorageQueue::shutdown(bool is_drop)
{
    if (shutdown_called)
        return;

    auto component_guard = Coordination::setCurrentComponent("StorageObjectStorageQueue::shutdown");

    /// Unregister table from local Queue storages factory.
    /// (which allows to  to execute shutdown of Queue tables
    /// before shutting down all other tables on server shutdown).
    StreamingStorageRegistry::instance().unregisterTable(getStorageID(), /* if_exists */ true);

    table_is_being_dropped = is_drop;
    shutdown_called = true;

    {
        Stopwatch watch;
        LOG_DEBUG(log, "Waiting for streaming to finish...");

        std::lock_guard lock(streaming_tasks_mutex);
        for (auto & task : streaming_tasks)
            task->holder->deactivate();

        LOG_DEBUG(
            log, "Finished {} streaming tasks (took: {} ms)",
            streaming_tasks.size(), watch.elapsedMilliseconds());
    }

    try
    {
        streaming_file_iterator.reset();
    }
    catch (...)
    {
        tryLogCurrentException(log);
    }

    /// Drop the handle before the keeper cleanup below, so a concurrent reader sees the
    /// shut-down state. The local copy keeps the metadata alive for that cleanup.
    std::shared_ptr<ObjectStorageQueueMetadata> metadata;
    {
        std::lock_guard lock(mutex);
        metadata = std::move(files_metadata);
    }

    if (metadata)
    {
        try
        {
            metadata->unregisterActive(getStorageID());
        }
        catch (...)
        {
            tryLogCurrentException(log);
        }

        ObjectStorageQueueMetadataFactory::instance().remove(zookeeper_name, zk_path, getStorageID(), is_drop, keep_data_in_keeper);
    }

    /// The table does not consume anymore: remove its gauges, so they do not show stale values.
    /// After a detach and attach the first poll sets them again.
    removeGaugeMetrics(getStorageID(), metadata.get());

    LOG_TRACE(log, "Shut down storage");
}

void StorageObjectStorageQueue::removeGaugeMetrics(const StorageID & storage_id, ObjectStorageQueueMetadata * metadata)
{
    /// The metadata can be shared with other tables and can outlive this one, so the watermarks of this table
    /// are removed from it together with their gauges.
    if (metadata)
        metadata->removePipelineLagMetrics(storage_id);

    DimensionalMetrics::remove(
        DimensionalMetrics::ObjectStorageQueueLastPollTimestamp, {storage_id.getDatabaseName(), storage_id.getTableName()});
}

void StorageObjectStorageQueue::setLastPollTimestamp(const StorageID & storage_id)
{
    DimensionalMetrics::set(
        DimensionalMetrics::ObjectStorageQueueLastPollTimestamp,
        {storage_id.getDatabaseName(), storage_id.getTableName()},
        static_cast<DimensionalMetrics::Value>(std::chrono::system_clock::to_time_t(std::chrono::system_clock::now())));
}

void StorageObjectStorageQueue::scheduleStreamingTasksImpl()
{
    std::lock_guard lock(streaming_tasks_mutex);
    for (auto & task : streaming_tasks)
        task->holder->schedule();
}

void StorageObjectStorageQueue::rebuildObjectStorageClient(ContextPtr rebuild_context)
{
    /// Force a client rebuild under `rebuild_context` (re-resolving credentials) without detaching the table.
    /// The client is hot-swapped in the object storage (MultiVersion), so the concurrently-running streaming
    /// task keeps using the storage and picks up the new client on its next operation.
    IObjectStorage::ApplyNewSettingsOptions options{.allow_client_change = true, .force_client_rebuild = true};
    object_storage->applyNewSettings(
        rebuild_context->getConfigRefSlow(), configuration->getTypeName() + ".", rebuild_context, options);
}

void StorageObjectStorageQueue::renameInMemory(const StorageID & new_table_id)
{
    const auto prev_storage_id = getStorageID();
    IStorage::renameInMemory(new_table_id);
    StreamingStorageRegistry::instance().renameTable(prev_storage_id, getStorageID(), /* if_exists */ true);
    /// The gauges of the old name are not removed here on purpose: they stay until the server restarts.
    /// A running cycle still uses the old name, so a removal here would not be complete.
}

bool StorageObjectStorageQueue::supportsSubsetOfColumns(const ContextPtr & context_) const
{
    return FormatFactory::instance().checkIfFormatSupportsSubsetOfColumns(configuration->format, context_, format_settings);
}

class ReadFromObjectStorageQueue : public SourceStepWithFilter
{
public:
    std::string getName() const override { return "ReadFromObjectStorageQueue"; }
    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;
    void applyFilters(ActionDAGNodes added_filter_nodes) override;

    ReadFromObjectStorageQueue(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        SharedHeader sample_block,
        ReadFromFormatInfo info_,
        std::shared_ptr<StorageObjectStorageQueue> storage_,
        size_t max_block_size_,
        bool commit_once_processed_)
        : SourceStepWithFilter(
            std::move(sample_block),
            column_names_,
            query_info_,
            storage_snapshot_,
            context_)
        , info(std::move(info_))
        , storage(std::move(storage_))
        , max_block_size(max_block_size_)
        , commit_once_processed(commit_once_processed_)
    {
    }

private:
    const ReadFromFormatInfo info;
    const std::shared_ptr<StorageObjectStorageQueue> storage;
    const size_t max_block_size;
    const bool commit_once_processed;

    std::shared_ptr<StorageObjectStorageQueue::FileIterator> iterator;

    void createIterator(const ActionsDAG::Node * predicate);
};

void ReadFromObjectStorageQueue::createIterator(const ActionsDAG::Node * predicate)
{
    if (iterator)
        return;

    iterator = storage->createFileIterator(context, predicate);
}


void ReadFromObjectStorageQueue::applyFilters(ActionDAGNodes added_filter_nodes)
{
    SourceStepWithFilter::applyFilters(std::move(added_filter_nodes));

    const ActionsDAG::Node * predicate = nullptr;
    if (filter_actions_dag)
        predicate = filter_actions_dag->getOutputs().at(0);

    createIterator(predicate);
}

void StorageObjectStorageQueue::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t max_block_size,
    size_t)
{
    if (!local_context->getSettingsRef()[Setting::stream_like_engine_allow_direct_select])
    {
        throw Exception(ErrorCodes::QUERY_NOT_ALLOWED, "Direct select is not allowed. "
                        "To enable use setting `stream_like_engine_allow_direct_select`. Be aware that usually the read data is removed from the queue.");
    }

    /// The client keeps the creator's allowance for background processing; a direct reader is checked against its own.
    checkSessionMayUseServerIdentity(*object_storage, local_context);

    bool do_commit_on_select = false;
    {
        std::lock_guard lock(mutex);
        do_commit_on_select = commit_on_select;
    }
    if (do_commit_on_select && getDependencies() > 0)
    {
        throw Exception(ErrorCodes::QUERY_NOT_ALLOWED,
                        "Cannot read from {} with attached materialized views and commit_on_select=1", getName());
    }

    FailPointInjection::pauseFailPoint(FailPoints::object_storage_queue_pause_in_direct_select);

    /// NOLINT(storage-cast): `this` is the concrete engine, not a catalog pointer.
    auto this_ptr = std::static_pointer_cast<StorageObjectStorageQueue>(shared_from_this());

    auto read_from_format_info = prepareReadingFromFormat(
        column_names,
        storage_snapshot,
        local_context,
        supportsSubsetOfColumns(local_context),
        /*supports_tuple_elements*/ false,
        PrepareReadingFromFormatHiveParams{file_columns, hive_partition_columns_to_read_from_file_path.getNameToTypeMap()});

    auto reading = std::make_unique<ReadFromObjectStorageQueue>(
        column_names,
        query_info,
        storage_snapshot,
        local_context,
        std::make_shared<const Block>(read_from_format_info.source_header),
        read_from_format_info,
        std::move(this_ptr),
        max_block_size,
        do_commit_on_select);

    query_plan.addStep(std::move(reading));
}

void ReadFromObjectStorageQueue::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    Pipes pipes;

    auto metadata = storage->tryGetFilesMetadata();
    if (!metadata)
        throw Exception(ErrorCodes::TABLE_IS_DROPPED, "Table {} is dropped or detached", storage->getStorageID());

    size_t processing_threads_num = metadata->getTableMetadata().processing_threads_num;
    /// Each source of a committing `SELECT` commits on its own. In ordered mode a source must not move the pointer
    /// of a bucket past a file that another source is still reading, because that file can turn out to be rewritten
    /// and has to be read again. A bucket is held by one source for the whole query, but without buckets all sources
    /// share the single pointer, so read with one source.
    if (commit_once_processed
        && metadata->getTableMetadata().getMode() == ObjectStorageQueueMode::ORDERED
        && !metadata->useBucketsForProcessing())
        processing_threads_num = 1;

    createIterator(nullptr);

    auto parser_shared_resources
        = std::make_shared<FormatParserSharedResources>(context->getSettingsRef(), /*num_streams_=*/processing_threads_num);
    auto progress = std::make_shared<ObjectStorageQueueSource::ProcessingProgress>();
    /// The action and its settings are captured together, see `after_processing_publication_mutex`.
    std::shared_lock after_processing_lock(storage->after_processing_publication_mutex);
    const auto after_processing = metadata->getTableMetadata().after_processing.load();
    for (size_t i = 0; i < processing_threads_num; ++i)
        pipes.emplace_back(storage->createSource(
            i /* processor_id */,
            info,
            parser_shared_resources,
            progress,
            iterator,
            metadata,
            max_block_size,
            context,
            storage->format_settings,
            commit_once_processed,
            /*is_direct_select=*/true,
            after_processing,
            /*is_deduplication_v2=*/false));
    after_processing_lock.unlock();

    auto pipe = Pipe::unitePipes(std::move(pipes));
    if (pipe.empty())
        pipe = Pipe(std::make_shared<NullSource>(std::make_shared<const Block>(info.source_header)));

    for (const auto & processor : pipe.getProcessors())
        processors.emplace_back(processor);

    pipeline.init(std::move(pipe));
}

std::shared_ptr<ObjectStorageQueueSource> StorageObjectStorageQueue::createSource(
    size_t processor_id,
    const ReadFromFormatInfo & info,
    FormatParserSharedResourcesPtr parser_shared_resources,
    ProcessingProgressPtr progress_,
    std::shared_ptr<StorageObjectStorageQueue::FileIterator> file_iterator,
    std::shared_ptr<ObjectStorageQueueMetadata> metadata,
    size_t max_block_size,
    ContextPtr local_context,
    const std::optional<FormatSettings> & source_format_settings,
    bool commit_once_processed,
    bool is_direct_select,
    ObjectStorageQueueAction after_processing,
    bool is_deduplication_v2,
    size_t max_processed_files_override)
{
    CommitSettings commit_settings_copy;
    AfterProcessingSettings after_processing_settings_copy;
    {
        std::lock_guard lock(mutex);
        commit_settings_copy = commit_settings;
        after_processing_settings_copy = after_processing_settings;
    }
    /// `alter` publishes the action together with its destination settings, so a batch of the altered table never captures
    /// `MOVE` without its destination. But the action lives in the Keeper metadata, which is shared by every table of the
    /// Keeper path, while the destination belongs to each table: an `ALTER` of another table can turn this one to `MOVE`
    /// while its own destination is missing or incomplete, which is valid for the action it was created with. Such a batch
    /// would read and insert its files and then fail to move them, before the commit, so that the rows are inserted again
    /// on every poll. It is not started, and no file is claimed, until this table gets a usable destination of its own.
    if (after_processing == ObjectStorageQueueAction::MOVE)
    {
        try
        {
            checkMoveDestinationIsComplete(
                !after_processing_settings_copy.after_processing_move_uri.empty(),
                !after_processing_settings_copy.after_processing_move_access_key_id.empty(),
                !after_processing_settings_copy.after_processing_move_secret_access_key.empty(),
                !after_processing_settings_copy.after_processing_move_connection_string.empty(),
                !after_processing_settings_copy.after_processing_move_container.empty(),
                !after_processing_settings_copy.after_processing_move_prefix.empty());
            /// The move uses only the destination of the storage type of the table, or else the prefix.
            const bool has_destination_of_its_type = type == ObjectStorageType::Azure
                ? !after_processing_settings_copy.after_processing_move_container.empty()
                : !after_processing_settings_copy.after_processing_move_uri.empty();
            if (!has_destination_of_its_type && after_processing_settings_copy.after_processing_move_prefix.empty())
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Move of processed objects requires specifying target bucket/container or prefix");
            /// The rest of what the move checks of its destination before it copies anything. `CREATE` checks the Azure
            /// credentials only for `after_processing = 'move'`, so a table created with another action can have a destination
            /// without them, and the list of allowed hosts can be tightened after the table is created.
            if (type == ObjectStorageType::Azure && !after_processing_settings_copy.after_processing_move_container.empty())
                ObjectStorageQueuePostProcessor::checkAzureMoveDestination(
                    after_processing_settings_copy.after_processing_move_connection_string,
                    after_processing_settings_copy.after_processing_move_container);
            checkMoveDestinationHost(
                type,
                after_processing_settings_copy.after_processing_move_uri,
                after_processing_settings_copy.after_processing_move_connection_string,
                after_processing_settings_copy.after_processing_move_container,
                local_context->getRemoteHostFilter());
        }
        catch (Exception & e)
        {
            e.addMessage(
                "The queue has `after_processing = 'move'`, which is shared by all tables of its Keeper path, but the move "
                "destination of table {} is not usable, so no file is processed. Set it with `ALTER TABLE ... MODIFY SETTING`",
                getStorageID().getNameForLogs());
            throw;
        }
    }

    if (max_processed_files_override)
        commit_settings_copy.max_processed_files_before_commit = max_processed_files_override;
    return std::make_shared<ObjectStorageQueueSource>(
        getName(),
        processor_id,
        file_iterator,
        configuration,
        object_storage,
        progress_,
        info,
        source_format_settings,
        parser_shared_resources,
        commit_settings_copy,
        after_processing_settings_copy,
        after_processing,
        std::move(metadata),
        local_context,
        max_block_size,
        shutdown_called,
        table_is_being_dropped,
        getQueueLog(object_storage, local_context, enable_logging_to_queue_log),
        getStorageID(),
        log,
        commit_once_processed,
        is_direct_select,
        is_deduplication_v2,
        *this);
}

size_t StorageObjectStorageQueue::getDependencies() const
{
    return DatabaseCatalog::instance().getReadyDependentViews(getStorageID(), getContext()).size();
}

bool StorageObjectStorageQueue::isStreamingDisabled() const
{
    return getContext()->getS3QueueDisableStreaming();
}

void StorageObjectStorageQueue::threadFunc(StreamingTask & task, size_t streaming_tasks_index)
{
    if (shutdown_called)
        return;

    /// `ALTER` is about to replace this task, and it will schedule the new ones.
    /// Return before `claimCycle`, otherwise a pending REFRESH would be consumed by a cycle which does nothing.
    if (restarting_streaming_tasks)
        return;

    auto component_guard = Coordination::setCurrentComponent("StorageObjectStorageQueue::threadFunc");

    /// One snapshot for the whole poll. Absent means the table is shutting down: nothing to poll,
    /// and no rescheduling either, since shutdown() deactivates the tasks.
    auto metadata = tryGetFilesMetadata();
    if (!metadata)
        return;

    const auto storage_id = getStorageID();

    const size_t num_views = DatabaseCatalog::instance().getDependentViews(storage_id).size();
    const size_t dependencies_count = getDependencies();
    const UInt64 cycle_epoch = stream_control.currentCancelEpoch();
    /// Attached but unready views must not consume a pending REFRESH permit, so no cycle is claimed
    /// for them; a viewless table still claims, draining a pending permit so it cannot fire later.
    const bool deps_ready = num_views == 0 || dependencies_count > 0;

    UInt64 & reschedule_processing_interval_ms = task.reschedule_interval_ms;

    if (deps_ready && !stream_control.claimCycle(task.refresh_epoch))
    {
        /// SYSTEM STOP/PAUSE blocks polling: skip processing. SYSTEM START wakes the task promptly
        /// via `onActionLockRemove`; meanwhile reschedule with a moderate period to avoid busy-looping.
        static constexpr auto paused_reschedule_period = 5000;

        LOG_TRACE(log, "Background consumption is stopped, rescheduling next check in {} ms", paused_reschedule_period);

        try
        {
            metadata->unregisterActive(storage_id);
        }
        catch (...)
        {
            tryLogCurrentException(log);
        }

        reschedule_processing_interval_ms = paused_reschedule_period;
    }
    else if (isStreamingDisabled())
    {
        static constexpr auto disabled_streaming_reschedule_period = 5000;

        LOG_TRACE(log, "Streaming is disabled, rescheduling next check in {} ms", disabled_streaming_reschedule_period);

        reschedule_processing_interval_ms = disabled_streaming_reschedule_period;
    }
    else if (streaming_tasks_index > 0 && isOrderedWithoutBuckets(*metadata))
    {
        /// Not rescheduled: tasks are scheduled again when buckets are added (ALTER) or on startup.
        LOG_TEST(log, "Streaming task {} is idle: ordered mode without buckets", streaming_tasks_index);
        return;
    }
    else
    {
        try
        {
            if (dependencies_count)
            {
                LOG_DEBUG(log, "Started streaming to {} attached views", dependencies_count);

                metadata->registerActive(storage_id);

                /// Set before the cycle, so that it advances also when the cycle finds no files or fails.
                setLastPollTimestamp(storage_id);

                if (streamToViews(streaming_tasks_index, cycle_epoch))
                {
                    /// Reset the reschedule interval.
                    std::lock_guard lock(mutex);
                    reschedule_processing_interval_ms = polling_min_timeout_ms;
                }
                else
                {
                    /// Increase the reschedule interval.
                    std::lock_guard lock(mutex);
                    reschedule_processing_interval_ms = std::min<size_t>(
                        polling_max_timeout_ms,
                        reschedule_processing_interval_ms + polling_backoff_ms);
                }

                LOG_DEBUG(log, "Stopped streaming to {} attached views", dependencies_count);
            }
            else
            {
                LOG_TEST(log, "No ready attached dependencies");
            }
        }
        catch (...)
        {
            LOG_ERROR(log, "Failed to process data: {}", getCurrentExceptionMessage(true));
        }
    }

    if (!shutdown_called)
    {
        const UInt64 reschedule_interval_ms = reschedule_processing_interval_ms;

        LOG_TRACE(log, "Reschedule processing thread in {} ms", reschedule_interval_ms);
        task.holder->scheduleAfter(reschedule_interval_ms);

        if (reschedule_interval_ms > 5000) /// TODO: Add a setting
        {
            try
            {
                metadata->unregisterActive(storage_id);
            }
            catch (...)
            {
                tryLogCurrentException(log);
            }
        }
    }
}

bool StorageObjectStorageQueue::streamToViews(size_t streaming_tasks_index, UInt64 cycle_epoch)
{
    // Create a stream for each consumer and join them in a union stream
    // Only insert into dependent views and expect that input blocks contain virtual columns

    Stopwatch watch;

    /// A concurrent shutdown drops the metadata handle: nothing was consumed, and this is a
    /// background poll, so returning is correct here rather than raising an error.
    auto metadata = tryGetFilesMetadata();
    if (!metadata)
    {
        LOG_TEST(log, "Metadata is not available (table is shutting down)");
        return false;
    }

    auto table_id = getStorageID();
    auto table = DatabaseCatalog::instance().getTable(table_id, getContext());
    if (!table)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Engine table {} doesn't exist.", table_id.getNameForLogs());

    auto insert = make_intrusive<ASTInsertQuery>();
    insert->table_id = table_id;

    const auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
    auto storage_snapshot = getStorageSnapshot(metadata_snapshot, getContext());
    auto queue_context = Context::createCopy(getContext());
    queue_context->makeQueryContext();

    /// Propagate the background schedule pool task's query_id (e.g. `BgSchPool::<uuid>`) to the
    /// insert into dependent tables. Without this, the insert pipeline runs with an empty query_id,
    /// so the parts it writes are recorded with an empty query_id in `system.part_log` and the
    /// part-writing messages in `system.text_log` cannot be correlated with the streaming task.
    if (auto query_id = CurrentThread::getQueryId(); !query_id.empty())
        queue_context->setCurrentQueryId(String(query_id));

    size_t min_insert_block_size_rows = 0;
    size_t min_insert_block_size_bytes = 0;
    /// ALTER can change deduplication_v2 between batches. Use the same snapshot for the insert pipeline and all its sources.
    bool is_deduplication_v2 = false;
    {
        std::lock_guard lock(mutex);
        min_insert_block_size_rows = min_insert_block_size_rows_for_materialized_views;
        min_insert_block_size_bytes = min_insert_block_size_bytes_for_materialized_views;
        is_deduplication_v2 = deduplication_v2 && queue_context->getSettingsRef()[Setting::deduplicate_blocks_in_dependent_materialized_views];
    }
    if (min_insert_block_size_rows)
        queue_context->setSetting("min_insert_block_size_rows_for_materialized_views", min_insert_block_size_rows);
    if (min_insert_block_size_bytes)
        queue_context->setSetting("min_insert_block_size_bytes_for_materialized_views", min_insert_block_size_bytes);
    if (is_deduplication_v2)
        queue_context->setSetting("async_insert_deduplicate", 1);

    std::shared_ptr<StorageObjectStorageQueue::FileIterator> file_iterator;
    {
        std::lock_guard streaming_lock(streaming_mutex);
        if (!streaming_file_iterator || streaming_file_iterator->isFinished())
        {
            streaming_file_iterator = createFileIterator(queue_context, nullptr);
        }
        file_iterator = streaming_file_iterator;
    }
    size_t total_rows = 0;

    const auto & table_metadata = metadata->getTableMetadata();
    const size_t processing_threads_num = table_metadata.processing_threads_num;
    const bool use_parallel_inserts = parallel_inserts && !isOrderedWithoutBuckets(*metadata);
    const size_t threads = use_parallel_inserts ? 1 : processing_threads_num;

    LOG_TRACE(log, "Using {} processing threads (processing_threads_num: {}, parallel_inserts: {}, async deduplicate: {})",
        threads, processing_threads_num, use_parallel_inserts, is_deduplication_v2);

    while (!shutdown_called && !file_iterator->isFinished() && !stream_control.isCancelRequested(cycle_epoch) && !restarting_streaming_tasks)
    {
        /// Set for every batch, so that it advances during a long backlog.
        setLastPollTimestamp(table_id);

        /// All tasks share a single batch size override so that the halving
        /// converges regardless of which task encounters the bad file.
        const auto batch_size_override = max_files_override.get();
        const size_t effective_max_files = batch_size_override.max_files;

        InterpreterInsertQuery interpreter(
            insert,
            queue_context,
            /*allow_materialized_=*/ false,
            /*no_squash_=*/ false,
            /*no_destination=*/ true,
            /*async_insert*/ is_deduplication_v2);
        auto block_io = interpreter.execute();

        /// A chain without views discards the rows, while the batch still commits its files as processed.
        const auto & insert_dependencies = block_io.pipeline.getResources().insert_dependencies_holders;
        if (std::ranges::none_of(insert_dependencies, [](const auto & dependencies) { return dependencies && dependencies->isViewsInvolved(); }))
        {
            LOG_DEBUG(log, "The dependent views of {} were dropped or detached during the consumption cycle, stopping it", table_id.getNameForLogs());
            break;
        }

        /// Parse the files with the rights of the table's `SQL SECURITY`; the insert into the views keeps using `queue_context`.
        /// After the insert, which sets the insertion table that the input formats report errors for.
        auto parsing_context = makeParsingContext(queue_context, *metadata_snapshot);
        /// The format settings of the table are built at its creation and are not in `queue_context`, so attach the
        /// definer for the schema query of `format_schema_source = 'query'` to them rather than rebuilding them.
        const std::optional<FormatSettings> parsing_format_settings = format_settings
            ? std::optional<FormatSettings>(makeParsingFormatSettings(*format_settings, queue_context, *metadata_snapshot))
            : makeParsingFormatSettings(queue_context, *metadata_snapshot);

        auto read_from_format_info = prepareReadingFromFormat(
            block_io.pipeline.getHeader().getNames(),
            storage_snapshot,
            queue_context,
            supportsSubsetOfColumns(queue_context),
            /*supports_tuple_elements*/ false,
            PrepareReadingFromFormatHiveParams {file_columns,
                hive_partition_columns_to_read_from_file_path.getNameToTypeMap()}
        );

        Pipes pipes;
        std::vector<std::shared_ptr<ObjectStorageQueueSource>> sources;
        std::vector<size_t> processor_ids;

        pipes.reserve(threads);
        sources.reserve(threads);

        auto parser_shared_resources
            = std::make_shared<FormatParserSharedResources>(queue_context->getSettingsRef(), /*num_streams_=*/threads);

        auto processing_progress = std::make_shared<ProcessingProgress>();
        processor_ids.reserve(threads);
        /// One value for the whole batch, so an `ALTER` applies from the next batch on. The action and its settings are
        /// captured together, see `after_processing_publication_mutex`.
        std::shared_lock after_processing_lock(after_processing_publication_mutex);
        const auto after_processing = table_metadata.after_processing.load();
        for (size_t i = 0; i < threads; ++i)
        {
            /// Unique per source, so that concurrent inserts never share the buckets of an ordered queue.
            size_t processor_id = streaming_tasks_index * threads + i;
            processor_ids.push_back(processor_id);
            auto source = createSource(
                processor_id,
                read_from_format_info,
                parser_shared_resources,
                processing_progress,
                file_iterator,
                metadata,
                DBMS_DEFAULT_BUFFER_SIZE,
                parsing_context,
                parsing_format_settings,
                /*commit_once_processed=*/false,
                /*is_direct_select=*/false,
                after_processing,
                is_deduplication_v2,
                effective_max_files);

            pipes.emplace_back(source);
            sources.emplace_back(source);
        }
        after_processing_lock.unlock();
        auto pipe = Pipe::unitePipes(std::move(pipes));

        /// The source returns the Hive partition columns after the columns read from the file, the insert expects table order.
        const auto & insert_header = block_io.pipeline.getHeader();
        if (!blocksHaveEqualStructure(pipe.getHeader(), insert_header))
        {
            auto converting_actions = std::make_shared<ExpressionActions>(ActionsDAG::makeConvertingActions(
                pipe.getHeader().getColumnsWithTypeAndName(),
                insert_header.getColumnsWithTypeAndName(),
                ActionsDAG::MatchColumnsMode::Name,
                queue_context));
            pipe.addSimpleTransform([&](const SharedHeader & header)
                { return std::make_shared<ExpressionTransform>(header, converting_actions); });
        }

        block_io.pipeline.complete(std::move(pipe));
        block_io.pipeline.setNumThreads(threads);
        block_io.pipeline.setConcurrencyControl(queue_context->getSettingsRef()[Setting::use_concurrency_control]);

        std::atomic_size_t rows = 0;
        block_io.pipeline.setProgressCallback([&](const Progress & progress) { rows += progress.read_rows.load(); });

        ProfileEvents::increment(ProfileEvents::ObjectStorageQueueInsertIterations);

        const auto transaction_start_time = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());

        /// In ordered mode a file which was not committed as processed must be retried before
        /// any newer file is committed, so do not continue with the files listed after it.
        const bool is_ordered = metadata->getTableMetadata().getMode() == ObjectStorageQueueMode::ORDERED;
        bool has_files_for_retry = is_ordered;
        SCOPE_EXIT({
            if (has_files_for_retry)
            {
                file_iterator->invalidate();
                ProfileEvents::increment(ProfileEvents::ObjectStorageQueueIteratorInvalidations);
            }
        });

        try
        {
            std::atomic_bool cancelled_mid_insert = false;
            CompletedPipelineExecutor executor(block_io.pipeline);
            /// Aborting while the insert is running and reprocessing re-adds the same rows
            /// that is only safe when deduplication is on.
            if (is_deduplication_v2)
                executor.setCancelCallback(
                    [this, cycle_epoch, &cancelled_mid_insert]
                    {
                        if (stream_control.isCancelRequested(cycle_epoch))
                        {
                            cancelled_mid_insert = true;
                            return true;
                        }
                        return false;
                    },
                    std::max<UInt64>(100, queue_context->getSettingsRef()[Setting::interactive_delay] / 1000));
            executor.execute();

            if (cancelled_mid_insert)
                throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Consumption was interrupted");
        }
        catch (...)
        {
            const int error_code = getCurrentExceptionCode();
            const bool interrupted = error_code == ErrorCodes::QUERY_WAS_CANCELLED;
            std::string message = getCurrentExceptionMessage(true);
            try
            {
                commit(
                    /*insert_succeeded=*/ false,
                    rows,
                    sources,
                    *metadata,
                    transaction_start_time,
                    message,
                    error_code);

                has_files_for_retry = is_ordered && std::ranges::any_of(sources, [](const auto & source) { return source->hasFilesForRetry(/*insert_succeeded=*/ false); });
                file_iterator->releaseFinishedBuckets(processor_ids);
                file_iterator->refreshExpiringBucketLocks();

                if (interrupted)
                {
                    LOG_DEBUG(log, "Consumption interrupted by SYSTEM STOP/CANCEL; in-flight files reset for reprocessing");
                    return false;
                }

                /// Halve the global batch size so that on the next iteration the bad file
                /// ends up in a smaller batch, eventually alone (batch size 1),
                /// and only then its retry count will be reduced.
                /// The override is shared across all tasks so that the halving converges
                /// regardless of which task encounters the bad file.
                size_t configured_max_files = 0;
                {
                    std::lock_guard lock(mutex);
                    configured_max_files = commit_settings.max_processed_files_before_commit;
                }
                max_files_override.halveAfterFailure(configured_max_files, processing_progress->acquired_files.load());
            }
            catch (Exception & e)
            {
                e.addMessage("Previous exception: {}", message);
                throw;
            }

            throw;
        }

        fiu_do_on(FailPoints::object_storage_queue_fail_after_insert, {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Failed after insert");
        });

        commit(/*insert_succeeded=*/ true, rows, sources, *metadata, transaction_start_time);
        has_files_for_retry = is_ordered && std::ranges::any_of(sources, [](const auto & source) { return source->hasFilesForRetry(/*insert_succeeded=*/ true); });
        file_iterator->releaseFinishedBuckets(processor_ids);
        file_iterator->refreshExpiringBucketLocks();

        /// Restore the full batch size only after a batch which actually committed files,
        /// and only if no insert failed since this iteration started.
        /// Otherwise idle tasks (with `parallel_inserts` there is one task per processing thread)
        /// would keep resetting the halving after committing empty batches,
        /// and the bad file would never end up alone in a batch.
        if (processing_progress->acquired_files.load() > 0)
            max_files_override.resetAfterSuccess(batch_size_override);

        total_rows += rows;

        if (stream_control.isBlocked())
            break;

        /// This task acquired no files, although the iterator is not finished: e.g. in ordered mode
        /// the remaining files belong to buckets held by other tasks. End the cycle, so that the task
        /// backs off instead of building empty insert pipelines in a loop until the others are done.
        if (processing_progress->acquired_files.load() == 0)
            break;
    }

    LOG_TEST(log, "Processed rows: {}, elapsed: {} ms", total_rows, watch.elapsedMilliseconds());
    return total_rows > 0;
}

void StorageObjectStorageQueue::postProcess(
    const StoredObjects & successful_objects,
    UnorderedSetWithMemoryTracking<String> & post_processing_failed_paths,
    const ObjectStorageQueueMetadata & metadata,
    ObjectStorageQueueAction after_processing,
    const AfterProcessingSettings & after_processing_settings_) const
{
    LOG_TEST(log, "Executing post process for {} objects", successful_objects.size());
    ObjectStorageQueuePostProcessor post_processor(
        getContext(), type, object_storage, getStorageID(), after_processing, after_processing_settings_,
        metadata.getKeeperIdentity());
    post_processor.process(successful_objects, post_processing_failed_paths);
}

void StorageObjectStorageQueue::commit(
    bool insert_succeeded,
    size_t inserted_rows,
    std::vector<std::shared_ptr<ObjectStorageQueueSource>> & sources,
    ObjectStorageQueueMetadata & metadata,
    time_t transaction_start_time,
    const std::string & exception_message,
    int error_code) const
{
    ProfileEvents::increment(ProfileEvents::ObjectStorageQueueProcessedRows, inserted_rows);

    Coordination::Requests requests;
    StoredObjects successful_objects;

    PartitionLastProcessedFileInfoMap last_processed_file_per_partition;
    auto created_nodes = std::make_shared<LastProcessedFileInfoMap>();
    /// In ordered mode a file of another source that is read again bounds which key may move the pointer.
    std::map<size_t, String> reread_paths_per_bucket;
    if (metadata.getTableMetadata().getMode() == ObjectStorageQueueMode::ORDERED)
        for (const auto & source : sources)
            source->collectRereadPaths(reread_paths_per_bucket);
    for (auto & source : sources)
    {
        source->prepareCommitRequests(
            requests, insert_succeeded, successful_objects,
            last_processed_file_per_partition, created_nodes, exception_message, error_code, reread_paths_per_bucket);
    }

    // Use partition-based processing for both HIVE and REGEX modes
    bool has_partitioning = metadata.getPartitioningMode() != ObjectStorageQueuePartitioningMode::NONE;
    if (has_partitioning)
        ObjectStorageQueueSource::preparePartitionProcessedRequests(requests, last_processed_file_per_partition);
    else
        chassert(last_processed_file_per_partition.empty());

    const auto mode = metadata.getTableMetadata().getMode();

    if (mode != ObjectStorageQueueMode::EXCLUSIVE && requests.empty())
    {
        LOG_TEST(log, "Nothing to commit");
        return;
    }

    ProfileEvents::increment(ProfileEvents::ObjectStorageQueueCommitRequests, requests.size());

    /// Post-processing runs before the Keeper requests on purpose: an object that is no longer the
    /// generation that was ingested throws out of here, so the batch is not committed as processed.
    UnorderedSetWithMemoryTracking<String> post_processing_failed_paths;

    /// The sources share one file iterator, whose `after_processing` decided how their files were read.
    const auto after_processing = sources.empty() ? ObjectStorageQueueAction::KEEP : sources.front()->getAfterProcessing();
    if (!successful_objects.empty() && after_processing != ObjectStorageQueueAction::KEEP)
    {
        try
        {
            /// The settings captured with the action by the sources, as a concurrent `ALTER` may have changed them since.
            postProcess(successful_objects, post_processing_failed_paths, metadata, after_processing, sources.front()->getAfterProcessingSettings());
        }
        catch (...)
        {
            /// Exclusive mode keeps no processing nodes in Keeper, so the batch's files are released here.
            if (mode == ObjectStorageQueueMode::EXCLUSIVE && ObjectStorageQueuePostProcessor::isChangedGeneration(getCurrentExceptionCode()))
            {
                const auto message = getCurrentExceptionMessage(false);
                for (auto & source : sources)
                    source->releaseAfterChangedGeneration(message);
            }
            /// Ordered mode must read the new generation before later keys move the pointer past it.
            if (mode == ObjectStorageQueueMode::ORDERED && ObjectStorageQueuePostProcessor::isChangedGeneration(getCurrentExceptionCode()))
                sources.front()->invalidateFileIterator();
            throw;
        }
    }

    /// In exclusive mode nothing is written to Keeper, but the after_processing action may have
    /// failed for a subset of the objects: those files must be finalized as failed, not processed.
    if (mode == ObjectStorageQueueMode::EXCLUSIVE)
    {
        if (!post_processing_failed_paths.empty())
        {
            ProfileEvents::increment(
                ProfileEvents::ObjectStorageQueueRemoveObjectFailures, post_processing_failed_paths.size());
        }
    }
    else
    {
        auto context = getContext();
        const auto & settings = context->getSettingsRef();
        auto zk_retry = ObjectStorageQueueMetadata::getKeeperRetriesControl(log);

        std::optional<Coordination::Error> code;
        Coordination::Responses responses;
        size_t try_num = 0;
        try
        {
            zk_retry.retryLoop([&]
            {
                if (zk_retry.isRetry())
                {
                    LOG_TRACE(
                        log, "Failed to commit processed files at try {}/{}, will retry",
                        try_num, toString(settings[Setting::keeper_max_retries].value));
                }
                ++try_num;
                fiu_do_on(FailPoints::object_storage_queue_fail_commit, {
                    throw zkutil::KeeperException::fromMessage(Coordination::Error::ZCONNECTIONLOSS, "Failed to commit processed files");
                });
                fiu_do_on(FailPoints::object_storage_queue_fail_commit_once, {
                    throw zkutil::KeeperException::fromMessage(Coordination::Error::ZCONNECTIONLOSS, "Failed to commit processed files");
                });

                auto zk_client = getZooKeeper();
                code = zk_client->tryMulti(requests, responses);

                fiu_do_on(FailPoints::object_storage_queue_fail_commit_after_success, {
                    if (code == Coordination::Error::ZOK)
                        throw zkutil::KeeperException::fromMessage(
                            Coordination::Error::ZCONNECTIONLOSS,
                            "Simulated connection loss after successful commit");
                });
            });
        }
        catch (const zkutil::KeeperException & e)
        {
            /// Retries were exhausted on a hardware error (e.g. ZCONNECTIONLOSS repeatedly):
            /// `ZooKeeperRetriesControl::canTry()` rethrows the stored exception directly, so
            /// `code` below is never set and this never reaches the `!code.has_value()` branch
            /// (previously dead code: that branch could never actually be reached).
            DimensionalMetrics::add(
                DimensionalMetrics::ObjectStorageQueueFailures,
                {getStorageID().getDatabaseName(), getStorageID().getTableName(), "commit", String(magic_enum::enum_name(e.code))});

            /// A tryMulti attempt may have succeeded in Keeper before the connection dropped
            /// ("failed after operation") - we never received its response, so the commit outcome
            /// is unknown. Mark all metadata objects so their destructors check ownership before
            /// removing the processing node, same as the replay-error branch below.
            for (auto & source : sources)
                source->setUncertainCommit();
            throw;
        }

        if (!code.has_value())
        {
            throw Exception(
                ErrorCodes::KEEPER_EXCEPTION,
                "Failed to commit files with {} retries, last error message: {}",
                settings[Setting::keeper_max_retries].value,
                zk_retry.getLastKeeperErrorMessage());
        }
        chassert(code.value() == Coordination::Error::ZOK || Coordination::isUserError(code.value()));
        if (code.value() != Coordination::Error::ZOK)
        {
            ProfileEvents::increment(ProfileEvents::ObjectStorageQueueUnsuccessfulCommits);
            /// If an earlier attempt hit a hardware error (e.g. ZCONNECTIONLOSS) that got retried,
            /// prefer that stored transport error over `code.value()`: this retry may have applied
            /// the earlier attempt's operation and be replaying into a synthetic ZNODEEXISTS/ZNONODE,
            /// which would otherwise hide the actual cause behind that replay error.
            const auto reported_code = zk_retry.getLastKeeperErrorCode() != Coordination::Error::ZOK
                ? zk_retry.getLastKeeperErrorCode()
                : code.value();
            DimensionalMetrics::add(
                DimensionalMetrics::ObjectStorageQueueFailures,
                {getStorageID().getDatabaseName(), getStorageID().getTableName(), "commit", String(magic_enum::enum_name(reported_code))});
            if (try_num > 1)
            {
                /// We had at least one hardware error retry, so the first attempt may have succeeded
                /// ("failed after operation"): the multi-op applied in ZK but the connection was lost
                /// before we received the response. Mark all metadata objects so their destructors
                /// check ownership before removing the processing node instead of asserting.
                for (auto & source : sources)
                    source->setUncertainCommit();
            }
            throw zkutil::KeeperMultiException(code.value(), requests, responses);
        }

        /// Process-wide and one-shot: a cycle with nothing to commit returns above, so an idle table cannot consume it.
        FailPointInjection::pauseFailPoint(FailPoints::object_storage_queue_pause_after_commit);
    }

    const auto commit_id = generateCommitID();
    const auto commit_time = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());

    std::exception_ptr finalize_exception;
    for (auto & source : sources)
    {
        try
        {
            source->finalizeCommit(
                insert_succeeded, commit_id, commit_time, transaction_start_time, exception_message,
                post_processing_failed_paths);
        }
        catch (...)
        {
            tryLogCurrentException(log);
            if (!finalize_exception)
                finalize_exception = std::current_exception();
        }
    }

    if (finalize_exception)
        std::rethrow_exception(finalize_exception);

    if (mode == ObjectStorageQueueMode::EXCLUSIVE && !post_processing_failed_paths.empty())
        throw Exception(
            ErrorCodes::OBJECT_STORAGE_QUEUE_POST_PROCESSING_FAILED,
            "The after_processing action did not complete for {} object(s): {}",
            post_processing_failed_paths.size(), post_processing_failed_paths);

    ProfileEvents::increment(ProfileEvents::ObjectStorageQueueSuccessfulCommits);

    LOG_DEBUG(
        log, "Successfully committed {} files with {} requests for {} sources with commit id {} "
        "(inserted rows: {}, files: {})",
        successful_objects.size(), requests.size(), sources.size(), commit_id, inserted_rows,
        collectRemotePaths(successful_objects));
}

UInt64 StorageObjectStorageQueue::generateCommitID()
{
    pcg64_fast rng(randomSeed());
    return rng();
}

[[clang::no_destroy]] static const std::unordered_set<std::string_view> changeable_settings_unordered_mode{
    "processing_threads_num",
    "parallel_inserts",
    "loading_retries",
    "after_processing",
    "tracked_files_limit",
    "tracked_file_ttl_sec",
    "polling_min_timeout_ms",
    "polling_max_timeout_ms",
    "polling_backoff_ms",
    "max_processed_files_before_commit",
    "max_processed_rows_before_commit",
    "max_processed_bytes_before_commit",
    "max_processing_time_sec_before_commit",
    "enable_hash_ring_filtering",
    "list_objects_batch_size",
    "min_insert_block_size_rows_for_materialized_views",
    "min_insert_block_size_bytes_for_materialized_views",
    "cleanup_interval_max_ms",
    "cleanup_interval_min_ms",
    "use_persistent_processing_nodes",
    "persistent_processing_node_ttl_seconds",
    "processing_state_cache_ttl_seconds",
    "after_processing_retries",
    "after_processing_move_uri",
    "after_processing_move_prefix",
    "after_processing_move_preserve_path",
    "after_processing_move_preserve_tags",
    "after_processing_move_access_key_id",
    "after_processing_move_secret_access_key",
    "after_processing_move_connection_string",
    "after_processing_move_container",
    "after_processing_tag_key",
    "after_processing_tag_value",
    "commit_on_select",
    "deduplication_v2",
    "metadata_cache_size_bytes",
    "metadata_cache_size_elements",
};

[[clang::no_destroy]] static const std::unordered_set<std::string_view> changeable_settings_ordered_mode{
    "parallel_inserts",
    "loading_retries",
    "after_processing",
    "polling_min_timeout_ms",
    "polling_max_timeout_ms",
    "polling_backoff_ms",
    "max_processed_files_before_commit",
    "max_processed_rows_before_commit",
    "max_processed_bytes_before_commit",
    "max_processing_time_sec_before_commit",
    "buckets",
    "list_objects_batch_size",
    "min_insert_block_size_rows_for_materialized_views",
    "min_insert_block_size_bytes_for_materialized_views",
    "cleanup_interval_max_ms",
    "cleanup_interval_min_ms",
    "use_persistent_processing_nodes",
    "persistent_processing_node_ttl_seconds",
    "processing_state_cache_ttl_seconds",
    "after_processing_retries",
    "after_processing_move_uri",
    "after_processing_move_prefix",
    "after_processing_move_preserve_path",
    "after_processing_move_preserve_tags",
    "after_processing_move_access_key_id",
    "after_processing_move_secret_access_key",
    "after_processing_move_connection_string",
    "after_processing_move_container",
    "after_processing_tag_key",
    "after_processing_tag_value",
    "commit_on_select",
    "deduplication_v2",
    "metadata_cache_size_bytes",
    "metadata_cache_size_elements",
};

[[clang::no_destroy]] static const std::unordered_set<std::string_view> changeable_settings_exclusive_mode{
    "processing_threads_num",
    "parallel_inserts",
    "loading_retries",
    "after_processing",
    "polling_min_timeout_ms",
    "polling_max_timeout_ms",
    "polling_backoff_ms",
    "max_processed_files_before_commit",
    "max_processed_rows_before_commit",
    "max_processed_bytes_before_commit",
    "max_processing_time_sec_before_commit",
    "list_objects_batch_size",
    "min_insert_block_size_rows_for_materialized_views",
    "min_insert_block_size_bytes_for_materialized_views",
    "after_processing_retries",
    "after_processing_move_uri",
    "after_processing_move_prefix",
    "after_processing_move_preserve_path",
    "after_processing_move_preserve_tags",
    "after_processing_move_access_key_id",
    "after_processing_move_secret_access_key",
    "after_processing_move_connection_string",
    "after_processing_move_container",
    "after_processing_tag_key",
    "after_processing_tag_value",
    "deduplication_v2",
    "metadata_cache_size_bytes",
    "metadata_cache_size_elements",
};

static std::string normalizeSetting(const std::string & name)
{
    /// We support this prefix for compatibility.
    if (name.starts_with("s3queue_"))
        return name.substr(std::strlen("s3queue_"));
    return name;
}

static void checkNormalizedSetting(const std::string & name)
{
    if (name.starts_with("s3queue_"))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Setting is not normalized: {}", name);
}

bool StorageObjectStorageQueue::isSettingChangeable(const std::string & name, ObjectStorageQueueMode mode, ObjectStorageType storage_type)
{
    checkNormalizedSetting(name);

    if (storage_type != ObjectStorageType::S3 && name == "after_processing_move_preserve_tags")
        return false;

    if (mode == ObjectStorageQueueMode::UNORDERED)
        return changeable_settings_unordered_mode.contains(name);
    else if (mode == ObjectStorageQueueMode::EXCLUSIVE)
        return changeable_settings_exclusive_mode.contains(name);
    else
        return changeable_settings_ordered_mode.contains(name);
}

static bool requiresDetachedMV(const std::string & name)
{
    checkNormalizedSetting(name);
    return name == "buckets";
}

static AlterCommands normalizeAlterCommands(const AlterCommands & alter_commands)
{
    /// Remove s3queue_ prefix from setting to avoid duplicated settings,
    /// because of altering setting with the prefix to a setting without the prefix.
    AlterCommands normalized_alter_commands(alter_commands);
    for (auto & command : normalized_alter_commands)
    {
        for (auto & setting : command.settings_changes)
            setting.name = normalizeSetting(setting.name);

        std::set<std::string> settings_resets;
        for (const auto & setting : command.settings_resets)
            settings_resets.insert(normalizeSetting(setting));

        command.settings_resets = settings_resets;
    }
    return normalized_alter_commands;
}

void StorageObjectStorageQueue::checkAlterIsPossible(const AlterCommands & commands, ContextPtr local_context) const
{
    if (StreamingSQLSecurity::isSQLSecurityAlter(commands))
    {
        IStreamingStorage::checkAlterIsPossible(commands, local_context);
        return;
    }

    for (const auto & command : commands)
    {
        if (command.type == AlterCommand::MODIFY_SQL_SECURITY)
        {
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "MODIFY SQL SECURITY can't be combined with other alters for {}, run it as a separate ALTER", getName());
        }
        if (command.type != AlterCommand::MODIFY_SETTING && command.type != AlterCommand::RESET_SETTING)
        {
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "Only MODIFY/RESET SETTING or MODIFY SQL SECURITY alter is allowed for {}", getName());
        }
    }

    auto metadata_snapshot = getInMemoryMetadataPtr(local_context, false);
    StorageInMemoryMetadata old_metadata(*metadata_snapshot); /// NOLINT
    const auto old_settings_ast = old_metadata.getSettingsChanges();
    SettingsChanges * old_settings = nullptr;
    if (old_settings_ast)
    {
        old_settings = &old_settings_ast->as<ASTSetQuery &>().changes;
        for (auto & setting : *old_settings)
            setting.name = normalizeSetting(setting.name);
        old_metadata.setSettingsChanges(old_settings_ast);
    }

    StorageInMemoryMetadata new_metadata(old_metadata);

    auto alter_commands = normalizeAlterCommands(commands);
    alter_commands.apply(new_metadata, local_context);

    if (!new_metadata.hasSettingsChanges())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No settings changes");

    auto metadata = tryGetFilesMetadata();
    if (!metadata)
        throw Exception(ErrorCodes::TABLE_IS_DROPPED, "Table {} is dropped or detached", getStorageID());

    const auto mode = metadata->getTableMetadata().getMode();
    const auto new_settings_ast = new_metadata.getSettingsChanges();
    const auto & new_settings = new_settings_ast->as<ASTSetQuery &>().changes;

    for (const auto & setting : new_settings)
    {
        bool setting_changed = true;
        if (old_settings)
        {
            auto it = std::find_if(
                old_settings->begin(), old_settings->end(),
                [&](const SettingChange & change) { return change.name == setting.name; });

            setting_changed = it != old_settings->end() && it->value != setting.value;
        }

        if (setting_changed)
        {
            /// `new_settings` contains a full set of settings, changed and non-changed together.
            /// So we check whether setting is allowed to be changed only if it is actually changed.
            if (!isSettingChangeable(setting.name, mode, type))
            {
                throw Exception(
                    ErrorCodes::SUPPORT_IS_DISABLED,
                    "Changing setting {} is not allowed for {} mode of {}",
                    setting.name, magic_enum::enum_name(mode), getName());
            }

            /// Some settings affect the work of background processing thread,
            /// so might require its cancellation.
            if (requiresDetachedMV(setting.name))
            {
                const size_t dependencies_count = getDependencies();
                if (dependencies_count)
                {
                    throw Exception(
                        ErrorCodes::SUPPORT_IS_DISABLED,
                        "Changing setting {} is allowed "
                        "only with detached dependencies (dependencies count: {})",
                        setting.name, dependencies_count);
                }
            }
        }
    }

    /// The host filter of `configuration` covers the source only, so a new move destination is checked here.
    /// `checkAlterIsPossible` runs on every host and the check depends only on the server config, so it is correct everywhere.
    static constexpr std::array<std::string_view, 3> move_destination_settings{
        "after_processing_move_uri", "after_processing_move_connection_string", "after_processing_move_container"};

    auto get_move_destination_value = [](const SettingsChanges * settings, std::string_view name) -> String
    {
        const Field * value = settings ? settings->tryGet(name) : nullptr;
        return value ? convertFieldToString(*value) : String{};
    };

    const bool move_destination_changed = std::ranges::any_of(
        move_destination_settings,
        [&](std::string_view name)
        { return get_move_destination_value(old_settings, name) != get_move_destination_value(&new_settings, name); });

    if (move_destination_changed)
    {
        const String move_connection_string = get_move_destination_value(&new_settings, "after_processing_move_connection_string");
        const String move_container = get_move_destination_value(&new_settings, "after_processing_move_container");

        /// A move destination set by this query must carry its own credentials, as at `CREATE`.
        if (type == ObjectStorageType::Azure && !move_connection_string.empty())
            ObjectStorageQueuePostProcessor::checkAzureMoveDestination(move_connection_string, move_container);

        const String move_uri = get_move_destination_value(&new_settings, "after_processing_move_uri");
        if (type == ObjectStorageType::S3 && objectStorageQueueS3MoveDestinationHasUserInfo(move_uri))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "User information is not supported in `after_processing_move_uri`");

        checkMoveDestinationHost(
            type,
            move_uri,
            move_connection_string,
            move_container,
            local_context->getRemoteHostFilter());
    }
}

void StorageObjectStorageQueue::alter(
    const AlterCommands & commands,
    ContextPtr local_context,
    AlterLockHolder & table_lock_holder,
    DDLGuardPtr & ddl_guard)
{
    auto component_guard = Coordination::setCurrentComponent("StorageObjectStorageQueue::alter");
    if (StreamingSQLSecurity::isSQLSecurityAlter(commands))
    {
        IStreamingStorage::alter(commands, local_context, table_lock_holder, ddl_guard);
        return;
    }

    if (commands.isSettingsAlter())
    {
        auto table_id = getStorageID();
        auto alter_commands = normalizeAlterCommands(commands);

        auto metadata_snapshot = getInMemoryMetadataPtr(local_context, false);
        StorageInMemoryMetadata old_metadata(*metadata_snapshot); /// NOLINT
        const auto old_settings_ast = old_metadata.getSettingsChanges();
        SettingsChanges * old_settings = nullptr;
        if (old_settings_ast)
        {
            old_settings = &old_settings_ast->as<ASTSetQuery &>().changes;
            for (auto & setting : *old_settings)
                setting.name = normalizeSetting(setting.name);
            old_metadata.setSettingsChanges(old_settings_ast);
        }

        /// settings_changes will be cloned.
        StorageInMemoryMetadata new_metadata(old_metadata);
        alter_commands.apply(new_metadata, local_context);

        const auto new_settings_ast = new_metadata.getSettingsChanges();
        auto & new_settings = new_settings_ast->as<ASTSetQuery &>().changes;

        if (old_settings)
        {
            auto get_names = [](const SettingsChanges & settings)
            {
                std::set<std::string> names;
                for (const auto & change : settings)
                {
                    auto inserted = names.insert(change.name).second;
                    if (!inserted)
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting {} is duplicated", change.name);
                }
                return names;
            };

            auto old_settings_set = get_names(*old_settings);
            auto new_settings_set = get_names(new_settings);

            std::set<std::string> reset_settings;
            std::set_difference(
                old_settings_set.begin(), old_settings_set.end(),
                new_settings_set.begin(), new_settings_set.end(),
                std::inserter(reset_settings, reset_settings.begin()));

            if (!reset_settings.empty())
            {
                LOG_TRACE(
                    log, "Will reset settings: {} (old settings: {}, new_settings: {})",
                    fmt::join(reset_settings, ", "),
                    fmt::join(old_settings_set, ", "), fmt::join(new_settings_set, ", "));

                ObjectStorageQueueSettings default_settings;
                for (const auto & name : reset_settings)
                    new_settings.push_back(SettingChange(name, default_settings.get(name)));
                new_metadata.setSettingsChanges(new_settings_ast);
            }
        }

        /// Check that the resulting metadata does not exceed max_query_size before mutating any state.
        /// This must run after reset settings are re-added with their default values above, because that
        /// expansion can grow the metadata back over the limit.
        checkMetadataDoesNotExceedMaxQuerySize(table_id, new_metadata, local_context);

        SettingsChanges changed_settings;
        std::set<std::string> new_settings_set;

        std::set<std::string> settings_in_query;
        for (const auto & command : alter_commands)
        {
            for (const auto & change : command.settings_changes)
                settings_in_query.insert(change.name);
            settings_in_query.insert(command.settings_resets.begin(), command.settings_resets.end());
        }

        auto metadata = tryGetFilesMetadata();
        if (!metadata)
            throw Exception(ErrorCodes::TABLE_IS_DROPPED, "Table {} is dropped or detached", getStorageID());

        const auto mode = metadata->getTableMetadata().getMode();
        const size_t dependencies_count = getDependencies();
        bool requires_detached_mv = false;
        bool new_parallel_inserts = parallel_inserts;
        bool parallel_inserts_changed = false;
        bool processing_threads_num_changed = false;
        UInt64 new_processing_threads_num = 0;

        auto read_settings_in_keeper = [this]()
        {
            String metadata_in_keeper;
            ObjectStorageQueueMetadata::getKeeperRetriesControl(log).retryLoop(
                [&] { metadata_in_keeper = getZooKeeper()->get(zkutil::joinZooKeeperPath(zk_path, "metadata")); });
            const auto table_metadata_in_keeper = ObjectStorageQueueTableMetadata::parse(metadata_in_keeper);
            return getSettings(&table_metadata_in_keeper);
        };
        /// Shared by all tables with this `keeper_path` on this server, can differ from this table's `old_settings`.
        auto local_shared_metadata_settings = getSettings(&metadata->getTableMetadata());
        std::optional<ObjectStorageQueueSettings> settings_in_keeper;
        auto differs_from_queue = [&](const SettingChange & setting)
        {
            if (!ObjectStorageQueueTableMetadata::isStoredInKeeper(setting.name) || !isSettingChangeable(setting.name, mode, type))
                return false;
            if (local_shared_metadata_settings.get(setting.name) != setting.value)
                return true;
            if (!settings_in_keeper)
                settings_in_keeper.emplace(read_settings_in_keeper());
            return settings_in_keeper->get(setting.name) != setting.value;
        };

        for (auto & setting : new_settings)
        {
            /// The keys of the move destination must not get into the log.
            if (setting.name == "after_processing_move_secret_access_key" || setting.name == "after_processing_move_connection_string")
                LOG_TEST(log, "New setting {}: [HIDDEN]", setting.name);
            else
                LOG_TEST(log, "New setting {}: {}", setting.name, setting.value);

            auto inserted = new_settings_set.emplace(setting.name).second;
            if (!inserted)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting {} is duplicated", setting.name);

            bool setting_changed = true;
            if (old_settings)
            {
                auto it = std::find_if(
                    old_settings->begin(), old_settings->end(),
                    [&](const SettingChange & change) { return change.name == setting.name; });

                setting_changed = it == old_settings->end() || it->value != setting.value
                    || (settings_in_query.contains(setting.name) && differs_from_queue(setting));
            }
            if (!setting_changed)
                continue;

            if (!isSettingChangeable(setting.name, mode, type))
            {
                throw Exception(
                    ErrorCodes::SUPPORT_IS_DISABLED,
                    "Changing setting {} is not allowed for {} mode of {}",
                    setting.name, magic_enum::enum_name(mode), getName());
            }

            if (requiresDetachedMV(setting.name))
            {
                if (dependencies_count)
                {
                    throw Exception(
                        ErrorCodes::SUPPORT_IS_DISABLED,
                        "Changing setting {} is not allowed only with detached dependencies "
                        "(dependencies count: {})",
                        setting.name, dependencies_count);
                }
                requires_detached_mv = true;
            }

            if (setting.name == "parallel_inserts")
            {
                new_parallel_inserts = SettingFieldBool(setting.value).value;
                parallel_inserts_changed = true;
            }
            else if (setting.name == "processing_threads_num")
            {
                if (!SettingFieldUInt64(setting.value).value)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting `processing_threads_num` cannot be set to zero");
                processing_threads_num_changed = true;
                new_processing_threads_num = SettingFieldUInt64(setting.value).value;
            }

            changed_settings.push_back(setting);
        }
        /// A setting change can turn the definition into a flattened move to GCS, which CREATE refuses.
        if (std::ranges::any_of(changed_settings, [](const SettingChange & change)
            { return change.name == "after_processing" || change.name.starts_with("after_processing_move_"); }))
        {
            ObjectStorageQueueSettings effective_settings;
            effective_settings.applyChanges(new_settings);
            if (effective_settings[ObjectStorageQueueSetting::after_processing] == ObjectStorageQueueAction::MOVE)
                ObjectStorageQueuePostProcessor::checkS3MoveDestination(
                    effective_settings[ObjectStorageQueueSetting::after_processing_move_uri],
                    effective_settings[ObjectStorageQueueSetting::after_processing_move_prefix],
                    effective_settings[ObjectStorageQueueSetting::after_processing_move_preserve_path],
                    *object_storage);
        }
        /// The number of streaming tasks changes, so they are re-created once the running ones finish.
        const bool recreate_streaming_tasks = parallel_inserts_changed || (processing_threads_num_changed && new_parallel_inserts);
        const bool restart_streaming = requires_detached_mv || recreate_streaming_tasks;

        /// Deactivation waits for the running insert, so do it without `streaming_tasks_mutex`,
        /// which is needed by `SYSTEM START`/`SYSTEM REFRESH`. The tasks are replaced only by `ALTER`.
        VectorWithMemoryTracking<StreamingTask *> tasks_to_deactivate;
        if (restart_streaming)
        {
            std::lock_guard lock(streaming_tasks_mutex);
            tasks_to_deactivate.reserve(streaming_tasks.size());
            for (auto & task : streaming_tasks)
                tasks_to_deactivate.push_back(task.get());
        }
        /// Declared before `restarting_streaming_tasks` is set: a task which returned early because of it
        /// is not rescheduled, so it must be scheduled here whatever fails afterwards.
        SCOPE_EXIT({
            if (restart_streaming)
            {
                std::lock_guard lock(streaming_tasks_mutex);
                for (auto & task : streaming_tasks)
                    task->holder->activateAndSchedule();

                LOG_TRACE(log, "Re-activated streaming tasks");
            }
        });
        if (restart_streaming)
        {
            /// Let each task commit its current insert, but do not start another batch from the backlog.
            /// Cancelling mid-insert could replay rows already written to a non-deduplicating target.
            restarting_streaming_tasks = recreate_streaming_tasks;
            SCOPE_EXIT({ restarting_streaming_tasks = false; });

            LOG_TRACE(log, "Deactivating {} streaming tasks", tasks_to_deactivate.size());

            for (auto * task : tasks_to_deactivate)
                task->holder->deactivate();

            LOG_TRACE(log, "Deactivated streaming tasks");
        }

        LOG_TRACE(
            log, "New settings changes: {} (requires_detached_mv: {}, changed settings ({}): {})",
            new_settings_ast->formatForLogging(),
            requires_detached_mv, changed_settings.size(), changed_settings.namesToString());

        /// Created before any setting is changed, so that a failure here leaves the table as is.
        StreamingTasks new_streaming_tasks;
        if (recreate_streaming_tasks)
        {
            if (!processing_threads_num_changed)
                new_processing_threads_num = metadata->getTableMetadata().processing_threads_num;
            /// As in the constructor: one task per processing thread even in an ordered queue without buckets, where the extra
            /// tasks stay idle, so that a later migration to buckets resumes with the configured concurrency.
            new_streaming_tasks = createStreamingTasks(new_parallel_inserts ? new_processing_threads_num : 1);
        }

        /// The companion settings of `after_processing` are published all at once, under one lock, and the action itself
        /// is published in Keeper metadata while `after_processing_publication_mutex` is still held exclusively. A batch
        /// captures both under the shared lock, so it gets either the old action with the old destination or the new action
        /// with the new destination, never a mix (e.g. the old `MOVE` with the credentials that this `ALTER` clears).
        AfterProcessingSettings previous_after_processing_settings;
        std::unique_lock after_processing_publication_lock(after_processing_publication_mutex);
        {
            std::lock_guard lock(mutex);
            previous_after_processing_settings = after_processing_settings;
            AfterProcessingSettings new_after_processing_settings = after_processing_settings;
            for (const auto & change : changed_settings)
            {
                if (change.name == "after_processing_retries")
                    new_after_processing_settings.after_processing_retries = static_cast<UInt32>(change.value.safeGet<UInt32>());
                else if (change.name == "after_processing_move_uri")
                    new_after_processing_settings.after_processing_move_uri = change.value.safeGet<String>();
                else if (change.name == "after_processing_move_prefix")
                    new_after_processing_settings.after_processing_move_prefix = change.value.safeGet<String>();
                else if (change.name == "after_processing_move_preserve_path")
                    new_after_processing_settings.after_processing_move_preserve_path = change.value.safeGet<bool>();
                else if (change.name == "after_processing_move_preserve_tags")
                    new_after_processing_settings.after_processing_move_preserve_tags = change.value.safeGet<bool>();
                else if (change.name == "after_processing_move_access_key_id")
                    new_after_processing_settings.after_processing_move_access_key_id = change.value.safeGet<String>();
                else if (change.name == "after_processing_move_secret_access_key")
                    new_after_processing_settings.after_processing_move_secret_access_key = change.value.safeGet<String>();
                else if (change.name == "after_processing_move_connection_string")
                    new_after_processing_settings.after_processing_move_connection_string = change.value.safeGet<String>();
                else if (change.name == "after_processing_move_container")
                    new_after_processing_settings.after_processing_move_container = change.value.safeGet<String>();
                else if (change.name == "after_processing_tag_key")
                    new_after_processing_settings.after_processing_tag_key = change.value.safeGet<String>();
                else if (change.name == "after_processing_tag_value")
                    new_after_processing_settings.after_processing_tag_value = change.value.safeGet<String>();
            }
            after_processing_settings = std::move(new_after_processing_settings);
        }

        /// Alter settings which are stored in keeper.
        try
        {
            ObjectStorageQueueMetadata::getKeeperRetriesControl(log).retryLoop([&]
            {
                metadata->alterSettings(changed_settings, local_context);
            });
        }
        catch (...)
        {
            /// The `ALTER` failed, so the table keeps its old definition, including the old destination.
            std::lock_guard lock(mutex);
            after_processing_settings = std::move(previous_after_processing_settings);
            throw;
        }
        after_processing_publication_lock.unlock();

        /// Alter settings which are not stored in keeper.
        for (const auto & change : changed_settings)
        {
            std::lock_guard lock(mutex);

            if (change.name == "polling_min_timeout_ms")
                polling_min_timeout_ms = change.value.safeGet<UInt64>();
            else if (change.name == "polling_max_timeout_ms")
                polling_max_timeout_ms = change.value.safeGet<UInt64>();
            else if (change.name == "polling_backoff_ms")
                polling_backoff_ms = change.value.safeGet<UInt64>();
            else if (change.name == "max_processed_files_before_commit")
                commit_settings.max_processed_files_before_commit = change.value.safeGet<UInt64>();
            else if (change.name == "max_processed_rows_before_commit")
                commit_settings.max_processed_rows_before_commit = change.value.safeGet<UInt64>();
            else if (change.name == "max_processed_bytes_before_commit")
                commit_settings.max_processed_bytes_before_commit = change.value.safeGet<UInt64>();
            else if (change.name == "max_processing_time_sec_before_commit")
                commit_settings.max_processing_time_sec_before_commit = change.value.safeGet<UInt64>();
            else if (change.name == "min_insert_block_size_rows_for_materialized_views")
                min_insert_block_size_rows_for_materialized_views = change.value.safeGet<UInt64>();
            else if (change.name == "min_insert_block_size_bytes_for_materialized_views")
                min_insert_block_size_bytes_for_materialized_views = change.value.safeGet<UInt64>();
            else if (change.name == "list_objects_batch_size")
                list_objects_batch_size = change.value.safeGet<UInt64>();
            else if (change.name == "enable_hash_ring_filtering")
                enable_hash_ring_filtering = change.value.safeGet<bool>();
            else if (change.name == "commit_on_select")
                commit_on_select = change.value.safeGet<UInt64>();
            else if (change.name == "deduplication_v2")
                deduplication_v2 = change.value.safeGet<UInt64>();
            else if (change.name == "parallel_inserts")
                parallel_inserts = new_parallel_inserts;
        }

        if (recreate_streaming_tasks)
            setStreamingTasks(std::move(new_streaming_tasks));

        metadata->updateSettings(changed_settings);
        /// Reset streaming_iterator as it can hold state which we could have just altered.
        if (restart_streaming)
            streaming_file_iterator.reset();

        DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(local_context, table_id, new_metadata, /*validate_new_create_query=*/true);
        setInMemoryMetadata(new_metadata);
    }
}

zkutil::ZooKeeperPtr StorageObjectStorageQueue::getZooKeeper() const
{
    return getContext()->getDefaultOrAuxiliaryZooKeeper(zookeeper_name);
}

std::shared_ptr<ObjectStorageQueueMetadata> StorageObjectStorageQueue::tryGetFilesMetadata() const
{
    std::lock_guard lock(mutex);
    return files_metadata;
}

std::shared_ptr<StorageObjectStorageQueue::FileIterator>
StorageObjectStorageQueue::createFileIterator(ContextPtr local_context, const ActionsDAG::Node * predicate)
{
    auto component_guard = Coordination::setCurrentComponent("StorageObjectStorageQueue::createFileIterator");

    auto metadata = tryGetFilesMetadata();
    if (!metadata)
        throw Exception(ErrorCodes::TABLE_IS_DROPPED, "Table {} is dropped or detached", getStorageID());

    const auto & table_metadata = metadata->getTableMetadata();
    bool file_deletion_enabled = table_metadata.getMode() == ObjectStorageQueueMode::UNORDERED
        && (table_metadata.tracked_files_ttl_sec || table_metadata.tracked_files_limit);

    size_t list_objects_batch_size_copy = 0;
    bool enable_hash_ring_filtering_copy = false;
    {
        std::lock_guard lock(mutex);
        list_objects_batch_size_copy = list_objects_batch_size;
        enable_hash_ring_filtering_copy = enable_hash_ring_filtering;
    }

    auto metadata_snapshot = getInMemoryMetadataPtr(local_context, false);
    return std::make_shared<FileIterator>(
        metadata,
        object_storage,
        configuration,
        getStorageID(),
        list_objects_batch_size_copy,
        predicate,
        metadata_snapshot->virtuals.getSampleBlock(VirtualsKind::All, VirtualsMaterializationPlace::Reader).getNamesAndTypesList(),
        hive_partition_columns_to_read_from_file_path,
        local_context,
        log,
        enable_hash_ring_filtering_copy,
        file_deletion_enabled,
        shutdown_called);
}

ObjectStorageQueueSettings StorageObjectStorageQueue::getSettings(const ObjectStorageQueueTableMetadata * table_metadata_) const
{
    /// We do not store queue settings
    /// (because of the inconvenience of keeping them in sync with ObjectStorageQueueTableMetadata),
    /// so let's reconstruct.
    ObjectStorageQueueSettings settings;
    /// Format settings cannot be altered.
    settings.applyChanges(format_settings_changes);
    /// `getFormatSettings` caps these by the server memory limit.
    if (format_settings)
    {
        settings[ObjectStorageQueueSetting::input_format_parquet_memory_high_watermark] = format_settings->parquet.memory_high_watermark;
        settings[ObjectStorageQueueSetting::input_format_parquet_prefer_block_bytes] = format_settings->parquet.prefer_block_bytes;
    }
    /// If startup() for a table was not called, just use the default queue settings.
    /// The same holds after shutdown(), which drops the metadata handle while `startup_finished` stays set.
    if (!startup_finished && !table_metadata_)
        return settings;

    auto metadata = tryGetFilesMetadata();
    if (!metadata)
        return settings;

    const auto & table_metadata = table_metadata_ ? *table_metadata_ : metadata->getTableMetadata();
    settings[ObjectStorageQueueSetting::mode] = table_metadata.mode;
    settings[ObjectStorageQueueSetting::after_processing] = table_metadata.after_processing;
    if (zookeeper_name == zkutil::DEFAULT_ZOOKEEPER_NAME)
        settings[ObjectStorageQueueSetting::keeper_path] = zk_path;
    else
        settings[ObjectStorageQueueSetting::keeper_path] = fmt::format("{}:{}", zookeeper_name, zk_path);
    settings[ObjectStorageQueueSetting::loading_retries] = table_metadata.loading_retries;
    settings[ObjectStorageQueueSetting::processing_threads_num] = table_metadata.processing_threads_num;
    settings[ObjectStorageQueueSetting::parallel_inserts] = parallel_inserts.load();
    settings[ObjectStorageQueueSetting::enable_logging_to_queue_log] = enable_logging_to_queue_log;
    settings[ObjectStorageQueueSetting::use_hive_partitioning] = use_hive_partitioning;
    settings[ObjectStorageQueueSetting::last_processed_path] = table_metadata.last_processed_path;
    settings[ObjectStorageQueueSetting::bucketing_mode] = table_metadata.bucketing_mode;
    settings[ObjectStorageQueueSetting::partitioning_mode] = table_metadata.partitioning_mode;
    settings[ObjectStorageQueueSetting::partition_regex] = table_metadata.partition_regex;
    settings[ObjectStorageQueueSetting::partition_component] = table_metadata.partition_component;
    settings[ObjectStorageQueueSetting::tracked_file_ttl_sec] = table_metadata.tracked_files_ttl_sec;
    settings[ObjectStorageQueueSetting::tracked_files_limit] = table_metadata.tracked_files_limit;
    settings[ObjectStorageQueueSetting::buckets] = table_metadata.buckets;

    auto cleanup_interval_ms = metadata->getCleanupIntervalMS();
    settings[ObjectStorageQueueSetting::cleanup_interval_min_ms] = static_cast<UInt32>(cleanup_interval_ms.first);
    settings[ObjectStorageQueueSetting::cleanup_interval_max_ms] = static_cast<UInt32>(cleanup_interval_ms.second);
    settings[ObjectStorageQueueSetting::persistent_processing_node_ttl_seconds] = static_cast<UInt32>(metadata->getPersistentProcessingNodeTTLSeconds());
    settings[ObjectStorageQueueSetting::processing_state_cache_ttl_seconds] = static_cast<UInt32>(metadata->getProcessingStateCacheTTLSeconds());
    settings[ObjectStorageQueueSetting::use_persistent_processing_nodes] = metadata->usePersistentProcessingNode();
    const auto & file_statuses_cache = metadata->getFileStatusesCache();
    settings[ObjectStorageQueueSetting::metadata_cache_size_bytes] = file_statuses_cache.maxSizeInBytes();
    settings[ObjectStorageQueueSetting::metadata_cache_size_elements] = file_statuses_cache.maxCount();

    {
        std::lock_guard lock(mutex);
        settings[ObjectStorageQueueSetting::polling_min_timeout_ms] = polling_min_timeout_ms;
        settings[ObjectStorageQueueSetting::polling_max_timeout_ms] = polling_max_timeout_ms;
        settings[ObjectStorageQueueSetting::polling_backoff_ms] = polling_backoff_ms;
        settings[ObjectStorageQueueSetting::max_processed_files_before_commit] = commit_settings.max_processed_files_before_commit;
        settings[ObjectStorageQueueSetting::max_processed_rows_before_commit] = commit_settings.max_processed_rows_before_commit;
        settings[ObjectStorageQueueSetting::max_processed_bytes_before_commit] = commit_settings.max_processed_bytes_before_commit;
        settings[ObjectStorageQueueSetting::max_processing_time_sec_before_commit] = commit_settings.max_processing_time_sec_before_commit;
        settings[ObjectStorageQueueSetting::after_processing_retries] = after_processing_settings.after_processing_retries;
        settings[ObjectStorageQueueSetting::after_processing_move_uri] = after_processing_settings.after_processing_move_uri;
        settings[ObjectStorageQueueSetting::after_processing_move_prefix] = after_processing_settings.after_processing_move_prefix;
        settings[ObjectStorageQueueSetting::after_processing_move_preserve_path] = after_processing_settings.after_processing_move_preserve_path;
        settings[ObjectStorageQueueSetting::after_processing_move_preserve_tags] = after_processing_settings.after_processing_move_preserve_tags;
        settings[ObjectStorageQueueSetting::after_processing_move_access_key_id] = after_processing_settings.after_processing_move_access_key_id;
        settings[ObjectStorageQueueSetting::after_processing_move_secret_access_key] = after_processing_settings.after_processing_move_secret_access_key;
        settings[ObjectStorageQueueSetting::after_processing_move_connection_string] = after_processing_settings.after_processing_move_connection_string;
        settings[ObjectStorageQueueSetting::after_processing_move_container] = after_processing_settings.after_processing_move_container;
        settings[ObjectStorageQueueSetting::after_processing_tag_key] = after_processing_settings.after_processing_tag_key;
        settings[ObjectStorageQueueSetting::after_processing_tag_value] = after_processing_settings.after_processing_tag_value;
        settings[ObjectStorageQueueSetting::enable_hash_ring_filtering] = enable_hash_ring_filtering;
        settings[ObjectStorageQueueSetting::list_objects_batch_size] = list_objects_batch_size;
        settings[ObjectStorageQueueSetting::min_insert_block_size_rows_for_materialized_views] = min_insert_block_size_rows_for_materialized_views;
        settings[ObjectStorageQueueSetting::min_insert_block_size_bytes_for_materialized_views] = min_insert_block_size_bytes_for_materialized_views;
        settings[ObjectStorageQueueSetting::commit_on_select] = commit_on_select;
        settings[ObjectStorageQueueSetting::deduplication_v2] = deduplication_v2;
    }

    return settings;
}

void StorageObjectStorageQueue::checkTableCanBeRenamed(const StorageID & new_name) const
{
    const bool move_between_databases = getStorageID().database_name != new_name.database_name;
    if (move_between_databases && !can_be_moved_between_databases)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Cannot move Storage{}Queue table between databases because the `keeper_path` setting is not explicitly set. "
            "By default, the `keeper_path` includes the UUID of the database where the table was created, making it non-portable. "
            "Please set an explicit `keeper_path` to allow moving the table", configuration->getEngineName());
    }
}

void StorageObjectStorageQueue::checkTableCanBeRenamedByDatabaseRename(const String & new_database_name) const
{
    /// Compared against the name the path was expanded with, not against the current one: the last step of
    /// the Ordinary-to-Atomic conversion renames the database back to that name, which leaves the table on
    /// its own Keeper node and must stay allowed.
    if (!keeper_path_database_name || *keeper_path_database_name == new_database_name)
        return;

    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
        "Cannot rename the database of Storage{}Queue table {} to {}, because its `keeper_path` setting "
        "expands the {{database}} macro (possibly nested in another macro). The Keeper path would change "
        "and the table would process every file again",
        configuration->getEngineName(), getStorageID().getNameForLogs(), backQuoteIfNeed(new_database_name));
}

String StorageObjectStorageQueue::chooseZooKeeperPath(
    const ContextPtr & context_,
    const StorageID & table_id,
    const Settings & settings,
    const ObjectStorageQueueSettings & queue_settings,
    UUID database_uuid,
    String * result_zookeeper_name,
    Macros::MacroExpansionInfo * result_macro_info)
{
    /// keeper_path setting can be set explicitly by the user in the CREATE query, or filled in registerQueueStorage.cpp.
    /// We also use keeper_path to determine whether we move it between databases, since the default path contains UUID of the database.

    std::string zk_path_prefix = settings[Setting::s3queue_default_zookeeper_path].value;
    if (zk_path_prefix.empty())
        zk_path_prefix = "/";

    std::string result_zk_path;
    if (queue_settings[ObjectStorageQueueSetting::keeper_path].changed)
    {
        String configured_path = queue_settings[ObjectStorageQueueSetting::keeper_path].value;

        const auto first_slash = configured_path.find('/');
        const auto first_colon = configured_path.find(':');
        const bool has_keeper_prefix = first_colon != String::npos && (first_slash == String::npos || first_colon < first_slash);

        String keeper_name;
        String keeper_path = configured_path;
        if (has_keeper_prefix)
        {
            keeper_name = configured_path.substr(0, first_colon);
            keeper_path = configured_path.substr(first_colon + 1);
            if (keeper_name.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "ZooKeeper path should start with '/' or '<auxiliary_zookeeper_name>:/'");
        }

        const bool starts_with_slash = !keeper_path.empty() && keeper_path.front() == '/';

        if (starts_with_slash)
            result_zk_path = configured_path;
        else
        {
            const auto prefixed_path = zkutil::joinZooKeeperPath(zk_path_prefix, keeper_path);
            if (has_keeper_prefix)
                result_zk_path = keeper_name + ":" + prefixed_path;
            else
                result_zk_path = prefixed_path;
        }
    }
    else
    {
        if (database_uuid == UUIDHelpers::Nil)
            database_uuid = DatabaseCatalog::instance().getDatabase(table_id.database_name)->getUUID();

        result_zk_path = zkutil::joinZooKeeperPath(zk_path_prefix, toString(database_uuid), toString(table_id.uuid));
    }

    if (context_ && result_zk_path.contains('{'))
    {
        Macros::MacroExpansionInfo info;
        info.table_id = table_id;
        result_zk_path = context_->getMacros()->expand(result_zk_path, info);
        if (result_macro_info)
            *result_macro_info = info;
    }

    if (result_zookeeper_name)
        *result_zookeeper_name = zkutil::extractZooKeeperName(result_zk_path);
    return zkutil::extractZooKeeperPath(result_zk_path, true);
}

void StorageObjectStorageQueue::waitForPathToBeProcessed(
    const std::string & path,
    ContextPtr local_context,
    std::optional<std::chrono::steady_clock::time_point> deadline) const
{
    auto component_guard = Coordination::setCurrentComponent("StorageObjectStorageQueue::waitForPathToBeProcessed");

    /// Determine the Keeper paths we need to watch.
    /// For unordered mode each file gets its own node under processed/ and failed/.
    /// For ordered mode the processed pointer is a shared node whose *data* is updated,
    /// while the failed node is still per-file.
    ///
    /// Exclusive mode does not interact with Zookeeper at all; but note that non-system
    /// errors during processing will leave paths in a perpetual 'Processing' state.
    /// This is intentional until 'atomic inserts' are implemented. (Issue #57815)

    auto metadata = tryGetFilesMetadata();
    if (!metadata)
        throw Exception(ErrorCodes::TABLE_IS_DROPPED, "Table {} is dropped or detached", getStorageID());

    const bool is_ordered = metadata->getTableMetadata().getMode() == ObjectStorageQueueMode::ORDERED;
    const bool is_exclusive = metadata->getTableMetadata().getMode() == ObjectStorageQueueMode::EXCLUSIVE;

    auto file_metadata = metadata->getFileMetadata(path);
    const auto & processed_node_path = file_metadata->getProcessedNodePath();
    const auto & failed_node_path = file_metadata->getFailedNodePath();

    LOG_DEBUG(log, "Waiting for path '{}' to be processed by {}", path, getStorageID().getNameForLogs());

    /// Check terminal state first — if the file is already processed or permanently
    /// failed, return or throw immediately regardless of dependency/streaming guards.
    {
        std::string failure_message;
        const auto state = file_metadata->getPathState(failure_message);
        if (state == ObjectStorageQueueIFileMetadata::PathState::Processed)
        {
            LOG_DEBUG(log, "Path '{}' has been processed by {}", path, getStorageID().getNameForLogs());
            return;
        }
        if (state == ObjectStorageQueueIFileMetadata::PathState::Failed)
            throw Exception(ErrorCodes::ABORTED,
                "Path '{}' failed to be processed by {}: {}",
                path, getStorageID().getNameForLogs(), failure_message);
    }

    auto event = std::make_shared<Poco::Event>();

    while (true)
    {
        if (shutdown_called || table_is_being_dropped)
            throw Exception(ErrorCodes::QUERY_WAS_CANCELLED,
                "Table {} is being dropped or server is shutting down",
                getStorageID().getNameForLogs());

        bool has_streaming_tasks = false;
        {
            std::lock_guard lock(streaming_tasks_mutex);
            has_streaming_tasks = !streaming_tasks.empty();
        }
        if (!startup_finished || !has_streaming_tasks)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot wait for path to be processed: background streaming for {} "
                "has not started yet",
                getStorageID().getNameForLogs());

        if (getDependencies() == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot wait for path to be processed: table {} has no attached "
                "materialized views and will not consume any files",
                getStorageID().getNameForLogs());

        if (isStreamingDisabled())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot wait for path to be processed: streaming is disabled for {}",
                getStorageID().getNameForLogs());

        if (auto query_status = local_context->getProcessListElementSafe())
            query_status->checkTimeLimit();

        if (deadline && std::chrono::steady_clock::now() >= *deadline)
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
                "Timeout waiting for path '{}' to be processed by {}",
                path, getStorageID().getNameForLogs());

        if (!is_exclusive)
        {
            /// Register watches before checking state to avoid missing a transition
            /// that occurs between the state check and watch registration.
            ObjectStorageQueueMetadata::getKeeperRetriesControl(log).retryLoop([&]
            {
                auto zk = metadata->getZooKeeper()->getKeeper();

                if (is_ordered)
                {
                    /// The ordered processed pointer may or may not exist yet:
                    /// - Exists   → tryGetWatch registers a data-change watch.
                    /// - Missing  → fall back to existsWatch so we are notified
                    ///              when the node is first created.
                    std::string dummy_data;
                    Coordination::Stat dummy_stat{};
                    Coordination::WatchCallbackPtrOrEventPtr labelled_event{event, ProfileEvents::ZooKeeperWatchTriggeredObjectStorageQueue};
                    const bool node_exists = zk->tryGetWatch(processed_node_path, dummy_data, &dummy_stat, labelled_event);
                    if (!node_exists)
                        zk->existsWatch(processed_node_path, nullptr, labelled_event);
                }
                else
                {
                    /// Unordered: each file gets its own processed node; watch for its creation.
                    zk->existsWatch(
                        processed_node_path, nullptr,
                        Coordination::WatchCallbackPtrOrEventPtr{event, ProfileEvents::ZooKeeperWatchTriggeredObjectStorageQueue});
                }

                /// Per-file failed node: watch for creation regardless of mode.
                zk->existsWatch(
                    failed_node_path, nullptr,
                    Coordination::WatchCallbackPtrOrEventPtr{event, ProfileEvents::ZooKeeperWatchTriggeredObjectStorageQueue});
            });
        }

        std::string failure_message;
        const auto state = file_metadata->getPathState(failure_message);

        if (state == ObjectStorageQueueIFileMetadata::PathState::Processed)
        {
            LOG_DEBUG(log, "Path '{}' has been processed by {}", path, getStorageID().getNameForLogs());
            return;
        }
        if (state == ObjectStorageQueueIFileMetadata::PathState::Failed)
        {
            throw Exception(ErrorCodes::ABORTED,
                "Path '{}' failed to be processed by {}: {}",
                path, getStorageID().getNameForLogs(), failure_message);
        }

        constexpr UInt64 watch_timeout_ms = 1000;
        event->tryWait(watch_timeout_ms);
        (*event).reset();
    }
}

}
