#include <algorithm>
#include <array>
#include <condition_variable>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <unordered_set>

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
#include <Interpreters/InsertDependenciesBuilder.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTInsertQuery.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/ISink.h>
#include <Processors/ISource.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Processors/Sources/NullSource.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <QueryPipeline/QueryPlanResourceHolder.h>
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
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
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

namespace ProfileEvents
{
    extern const Event ObjectStorageQueueCommitRequests;
    extern const Event ObjectStorageQueueSuccessfulCommits;
    extern const Event ObjectStorageQueueUnsuccessfulCommits;
    extern const Event ObjectStorageQueueInsertIterations;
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
    extern const char object_storage_queue_pause_in_background[];
    extern const char object_storage_queue_pause_in_direct_select[];
    extern const char object_storage_queue_pause_before_commit[];
    extern const char object_storage_queue_fail_after_committing_select_lock[];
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
        if (queue_settings[ObjectStorageQueueSetting::after_processing] == ObjectStorageQueueAction::MOVE)
        {
            bool move_uri = !queue_settings[ObjectStorageQueueSetting::after_processing_move_uri].toString().empty();
            bool move_access_key_id = !queue_settings[ObjectStorageQueueSetting::after_processing_move_access_key_id].toString().empty();
            bool move_secret_access_key = !queue_settings[ObjectStorageQueueSetting::after_processing_move_secret_access_key].value.empty();
            bool move_connection_string = !queue_settings[ObjectStorageQueueSetting::after_processing_move_connection_string].toString().empty();
            bool move_container = !queue_settings[ObjectStorageQueueSetting::after_processing_move_container].toString().empty();
            bool move_prefix = !queue_settings[ObjectStorageQueueSetting::after_processing_move_prefix].toString().empty();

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
                /// A full user `ATTACH` is fresh input as well, so only a definition stored on this server is exempt.
                if (!is_loading_from_existing_metadata)
                    ObjectStorageQueuePostProcessor::checkAzureMoveDestination(
                        queue_settings[ObjectStorageQueueSetting::after_processing_move_connection_string].toString(),
                        queue_settings[ObjectStorageQueueSetting::after_processing_move_container].toString());
            }
            else if (!move_prefix)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Move of processed objects requires specifying target bucket/container or prefix");
            }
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
    const StorageObjectStorageConfigurationPtr configuration_,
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
    , format_settings(format_settings_)
    , format_settings_changes(std::move(format_settings_changes_))
    , log(getLogger(fmt::format("Storage{}Queue ({})", configuration->getEngineName(), table_id_.getFullTableName())))
    , can_be_moved_between_databases((*queue_settings_)[ObjectStorageQueueSetting::keeper_path].changed)
    , keep_data_in_keeper(keep_data_in_keeper_)
    , use_hive_partitioning((*queue_settings_)[ObjectStorageQueueSetting::use_hive_partitioning])
{
    auto component_guard = Coordination::setCurrentComponent("StorageObjectStorageQueue::StorageObjectStorageQueue");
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
    const bool is_attach = !isFreshDefinition(mode);
    validateSettings(*queue_settings_, type, context_->getRemoteHostFilter(), is_attach, isLoadingFromExistingMetadata(mode));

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

    object_storage = configuration->createObjectStorage(object_storage_context, /* is_readonly */true, std::nullopt);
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
        task->holder = getContext()->getSchedulePool()->createTask(getStorageID(), "ObjectStorageQueueStreamingTask", [this, task, i]{ threadFunc(*task, i); });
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

/// Committing SELECT locks of one initial query, shared by all its reading steps and its loopback secondary queries on this server. The query takes the locks of all queues it reads at once and never waits while holding one, so its readers cannot wait for each other in a cycle; a queue that joins while a live unit is held is `rejected` (its reader re-checks at acquisition time) and a second scan of one queue in one query is rejected in `startReading`.
/// The registry (`locked_queues`/`holders_of`) is keyed by the factory key of a queue's keeper path, not by the metadata object: a DETACH followed by a CREATE on the same path churns the metadata object while an in-flight reader of the old one may still hold its unit, and the exclusion must survive that.
/// A reader waiting in `lock` holds no unit, so only a cross-query cycle that runs through a gated pipeline (a hash join whose build side is a loopback read of another committing queue) can block it: after a short grace period `lock` detects such a cycle in the wait graph and fails the query with a clear error instead of waiting for the user's timeout.
class StorageObjectStorageQueue::CommittingSelectLocks
{
public:
    explicit CommittingSelectLocks(String key_) : key(std::move(key_)) {}
    ~CommittingSelectLocks();

    /// Returns the locks of the query and adds the queue of `storage` to them. A plan may be built more than once for one read
    /// (e.g. to collect filters for analysis), so a second read is only checked once a pipeline reads the queue.
    static std::shared_ptr<CommittingSelectLocks> add(
        std::shared_ptr<StorageObjectStorageQueue> storage,
        std::shared_ptr<ObjectStorageQueueMetadata> metadata,
        const ContextPtr & context);

    /// Registers the reading step for `metadata` (a second pipeline of the query for the same queue is rejected) and makes the step take its share of the locks,
    /// deferring the acquisition to execution time if taking it would wait (a pipeline must never be built while blocked on a queue lock); returns the holder.
    static std::shared_ptr<ICustomResourceHolder> startReading(
        std::shared_ptr<CommittingSelectLocks> locks,
        const StorageObjectStorageQueue & storage,
        const ObjectStorageQueueMetadata & metadata);

    /// True while any committing SELECT on this server locks the queue (identified by the factory key of its keeper path).
    static bool isLocked(const String & path_key);

    /// Wait until no committing SELECT locks the queue, so a background commit cannot move the processed pointer
    /// past a file a SELECT still reads. When `abort_on_shutdown` is set, a later shutdown aborts the wait with `TABLE_IS_DROPPED`.
    static void waitUnlocked(
        const String & path_key,
        const std::atomic<bool> & shutdown_called,
        bool abort_on_shutdown);

private:
    class Reading;

    /// All tables of one keeper path share the processed pointer, so the queue is identified by the factory key of
    /// the path, not by the metadata object: a DETACH followed by a CREATE on the same path churns the metadata object
    /// while an in-flight reader of the old one may still hold its unit.
    struct Queue
    {
        std::shared_ptr<StorageObjectStorageQueue> storage;
        std::shared_ptr<ObjectStorageQueueMetadata> metadata;
        /// The factory key of the queue's keeper path; `locked_queues`/`holders_of` are keyed by it.
        String path_key;
        /// Readers of this queue right now, in the order they registered; one entry per reading step of this query.
        VectorWithMemoryTracking<const Reading *> readers;
        /// True while this query's unit (its share of `locked_queues[path_key]`) exists.
        bool unit_live = false;
        /// The reader holding the unit, or null while the unit is not attributed to a reader yet.
        const Reading * unit_reader = nullptr;
        /// When this unit was last (re)acquired or (re)attributed (steady_clock ns); the baseline of the
        /// "gated holder" test in `walkFamily`.
        int64_t unit_held_since_ns = 0;
    };

    /// Takes this step's share of the locks of all queues added so far, waiting while the query holds none of them. Returns false if the reading step must read
    /// nothing instead (a timeout with `timeout_overflow_mode = 'break'`, or a killed query).
    bool lock(const ContextPtr & context, Reading & reader);

    /// The acquisition part of `lock` without waiting: takes the step's share of the locks if the wait condition
    /// is satisfied, and returns false to wait (in `lock`) otherwise. Must be called under `mutex`.
    bool tryAcquire(Reading & reader);

    /// `tryAcquire` with the mutex taken: takes the step's share of the locks if, and only if, the wait condition
    /// is satisfied, never waiting. Used at pipeline construction, where waiting would deadlock.
    bool tryLock(Reading & reader);

    /// True if there is a cycle in the family-level wait graph reachable from this query's family (the sets of one top-level query, identified by the initiator's initial query id, address and start time; a loopback `remote` and everything nested under it share all three): a lock edge goes from a family to the family holding the count of a queue one of its readers waits for in `lock`, counted only while the holder is `isGatedHolder` (a busy holder will release the unit, so its edge is transient).
    /// Must be called under `mutex` (the analysis does not see the wait's `std::unique_lock`, so the function is excluded from the thread-safety analysis, like the other members of this class).
    [[nodiscard]] bool deadlockCycleThrough() const TSA_NO_THREAD_SAFETY_ANALYSIS;
    /// One step of the depth-first walk behind `deadlockCycleThrough`: true on a back edge (a cycle among families). Must be called under `mutex` (excluded from the thread-safety analysis for the same reason).
    /// No strong reference to a set may outlive the recursion (else a set dying mid-walk would be destroyed on the walking thread, which holds the mutex the destructor needs).
    [[nodiscard]] bool walkFamily(const String & fam, std::unordered_set<String> & on_path, std::unordered_set<String> & done) const TSA_NO_THREAD_SAFETY_ANALYSIS;
    /// The factory key of the queue that actually blocks this reader's `tryAcquire` (see its definition); the target of the wait-graph edge `lock` registers for the reader.
    /// Must be called under `mutex`; the reader must be one of this set's (it is, at the call site in `lock`).
    [[nodiscard]] String blockingKey(const Reading & reader) const TSA_NO_THREAD_SAFETY_ANALYSIS;
    /// The family of the set `holder_key`, or empty if it is gone (looked up in `queries`; the analysis does not
    /// see the wait's `std::unique_lock`, so the helper is excluded from the thread-safety analysis like the walk).
    static String familyOf(const String & holder_key) TSA_NO_THREAD_SAFETY_ANALYSIS;
    /// True while the set `holder_key` holds the unit of the queue with factory key `path_key` and that unit is idle for the grace period while its reader is not inside `generate()` (see `deadlockCycleThrough`).
    /// Excluded from the thread-safety analysis for the same reason as `familyOf`.
    static bool unitGated(const String & holder_key, const String & path_key, int64_t now_ns) TSA_NO_THREAD_SAFETY_ANALYSIS;
    /// Grace period for the "gated holder" test: an idle unit older than this counts as held indefinitely.
    static constexpr int64_t kGateGraceNs = 2'000'000'000;

    /// True while no committing SELECT holds a unit of the queue with factory key `path_key`. Must be called under `mutex`.
    static bool isFree(const String & path_key);

    /// True while this query holds a unit of any of its locked queues. Must be called under `mutex`.
    [[nodiscard]] bool holdsLiveUnit() const
    {
        for (size_t i = 0; i < num_locked; ++i)
            if (queues[i].unit_live)
                return true;
        return false;
    }

    /// Decrements the count of the queue with factory key `path_key` in `locked_queues` for the set `holder_key`, erasing the count at zero.
    /// Must be called under `mutex`; the decrement cannot allocate, so it is safe to use as a rollback.
    static void decrementLocked(const String & path_key, const String & holder_key);

    /// Publish the count and holder entry of this set for the queue with factory key `path_key` so that an allocation failure publishes neither
    /// (a leaked count with no owner would block the queue's later committing reads and background commits forever). Must be called under `mutex`.
    static void takeLockedCount(const String & path_key, const String & holder_key);

    static std::mutex mutex;
    static std::condition_variable cv;
    static std::unordered_map<String, std::weak_ptr<CommittingSelectLocks>> queries TSA_GUARDED_BY(mutex);
    /// The number of committing SELECT readers currently holding a unit of each queue, keyed by the factory key of
    /// the queue's keeper path; a queue is locked while its count is non-zero. Guarded by `mutex` like the members below.
    static std::unordered_map<String, size_t> locked_queues;
    /// Maps a queue's factory key to the keys of the sets whose batches currently hold its count in `locked_queues`
    /// (each set contributes at most one count per queue): who is holding the queue a lock edge of the wait graph walks to.
    static std::unordered_map<String, std::vector<String>> holders_of;

    const String key;
    /// The first `num_locked` queues are locked by this query. All guarded by `mutex`
    /// (not annotated: the analysis does not see `std::unique_lock` needed for waiting).
    std::vector<Queue> queues;
    size_t num_locked = 0;
    /// Queues that joined while the query still held a live queue unit (a secondary query discovering its table at
    /// execution time): their readers take them if the query has since released everything, or fail with a clear error.
    std::vector<Queue> rejected;
    /// Identity of this query's family: the initiator's `initial_query_id`, `initial_address` and start time. A loopback `remote` and everything nested under it share all three (verified on the wire), so one top-level query is one family in the wait-graph walk.
    /// Two independent queries that happen to carry the same explicit id get different families (different initiator address and/or start time).
    String family;
};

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
        bool commit_once_processed_,
        std::shared_ptr<StorageObjectStorageQueue::CommittingSelectLocks> committing_select_locks_)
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
        , committing_select_locks(std::move(committing_select_locks_))
    {
    }

private:
    const ReadFromFormatInfo info;
    const std::shared_ptr<StorageObjectStorageQueue> storage;
    const size_t max_block_size;
    const bool commit_once_processed;
    /// Set for a committing read of an ordered queue without buckets.
    const std::shared_ptr<StorageObjectStorageQueue::CommittingSelectLocks> committing_select_locks;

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

    /// Added while the plan is built, so that the query locks all queues it reads before building any pipeline.
    std::shared_ptr<CommittingSelectLocks> committing_select_locks;
    if (do_commit_on_select)
    {
        auto metadata = tryGetFilesMetadata();
        if (metadata && metadata->getTableMetadata().getMode() == ObjectStorageQueueMode::ORDERED && !metadata->useBucketsForProcessing())
            committing_select_locks = CommittingSelectLocks::add(this_ptr, std::move(metadata), local_context);
    }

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
        do_commit_on_select,
        std::move(committing_select_locks));

    query_plan.addStep(std::move(reading));
}

void ReadFromObjectStorageQueue::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    Pipes pipes;

    auto metadata = storage->tryGetFilesMetadata();
    if (!metadata)
        throw Exception(ErrorCodes::TABLE_IS_DROPPED, "Table {} is dropped or detached", storage->getStorageID());

    size_t processing_threads_num = metadata->getTableMetadata().processing_threads_num;

    std::shared_ptr<CommittingSelectLockHandle> committing_select_reading;
    if (committing_select_locks)
    {
        auto reading
            = StorageObjectStorageQueue::CommittingSelectLocks::startReading(committing_select_locks, *storage, *metadata);
        if (!reading)
        {
            auto source = std::make_shared<NullSource>(std::make_shared<const Block>(info.source_header));
            processors.emplace_back(source);
            pipeline.init(Pipe(std::move(source)));
            return;
        }
        /// If this throws, destroying `reading` releases the locks.
        fiu_do_on(FailPoints::object_storage_queue_fail_after_committing_select_lock, {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Failed after locking the queue for a committing SELECT");
        });
        /// The source releases the locks as soon as it has read and committed its files, so that another reader of the
        /// query (e.g. a loopback secondary query) does not wait for this pipeline to be destroyed.
        committing_select_reading = std::static_pointer_cast<CommittingSelectLockHandle>(reading);
        QueryPlanResourceHolder resources;
        resources.custom_resources.push_back(std::move(reading));
        pipeline.addResources(resources);
        /// Each source commits on its own and could move the single processed pointer past a file another one still reads.
        processing_threads_num = 1;
    }

    createIterator(nullptr);

    auto parser_shared_resources
        = std::make_shared<FormatParserSharedResources>(context->getSettingsRef(), /*num_streams_=*/processing_threads_num);
    auto progress = std::make_shared<ObjectStorageQueueSource::ProcessingProgress>();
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
            /*is_deduplication_v2=*/false,
            /*max_processed_files_override=*/0,
            committing_select_reading));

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
    bool is_deduplication_v2,
    size_t max_processed_files_override)
    std::shared_ptr<CommittingSelectLockHandle> committing_select_reading)
{
    CommitSettings commit_settings_copy;
    AfterProcessingSettings after_processing_settings_copy;
    {
        std::lock_guard lock(mutex);
        commit_settings_copy = commit_settings;
        after_processing_settings_copy = after_processing_settings;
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
        *this,
        std::move(committing_select_reading));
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

    /// The factory key of this queue's keeper path: the identity in the committing-SELECT lock registry.
    const String queue_key = ObjectStorageQueueMetadataFactory::makeMetadataKey(zookeeper_name, zk_path.string());

    while (!shutdown_called && !file_iterator->isFinished() && !stream_control.isCancelRequested(cycle_epoch))
    while (!shutdown_called && !file_iterator->isFinished() && !stream_control.isCancelRequested(cycle_epoch) && !restarting_streaming_tasks)
    {
        /// Yield to a committing SELECT that still reads (and will commit) files of this queue: committing before
        /// it would move the processed pointer past those files. The SELECT releases the locks as soon as it commits.
        if (CommittingSelectLocks::isLocked(queue_key))
        {
            try
            {
                CommittingSelectLocks::waitUnlocked(
                    queue_key, shutdown_called, /* abort_on_shutdown */ true);
            }
            catch (Exception & e)
            {
                /// Shutdown was requested while waiting: end the cycle, so `shutdown_called` stops the loop.
                if (e.code() == ErrorCodes::TABLE_IS_DROPPED)
                    break;
                throw;
            }
        }

        /// Set for every batch, so that it advances during a long backlog.
        setLastPollTimestamp(table_id);

        /// Pausable point after the yield above and before the insert pipeline build (and the
        /// capture of the batch's destination from it below), so a test can drop the attached
        /// view while parked and make this batch commit destination-less.
        FailPointInjection::pauseFailPoint(FailPoints::object_storage_queue_pause_in_background);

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
        /// The batch's destination is fixed when the insert pipeline is built above: derive whether
        /// its rows are durable from the pipeline's sinks and the views the builder attached.
        bool batch_rows_persisted = false;
        for (const auto & processor : block_io.pipeline.getProcessors())
        {
            /// A real storage sink consumes the rows durably; `NullSinkToStorage` is the
            /// no-destination terminal, and generic pipeline terminals (EmptySink) discard the data.
            if (auto * sink = dynamic_cast<SinkToStorage *>(processor.get()))
                batch_rows_persisted = batch_rows_persisted || dynamic_cast<NullSinkToStorage *>(sink) == nullptr;
        }
        /// A view writing to a `Null` table ends in the same `NullSinkToStorage` as the no-views
        /// fallback, so the sinks alone cannot tell the cases apart: a view attached by the builder
        /// consumes the rows (its `Null` target discards them on purpose), so the batch is persisted.
        if (auto dependencies = interpreter.getInsertDependenciesBuilder())
            batch_rows_persisted = batch_rows_persisted || dependencies->isViewsInvolved();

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

        pipes.reserve(threads);
        sources.reserve(threads);

        auto parser_shared_resources
            = std::make_shared<FormatParserSharedResources>(queue_context->getSettingsRef(), /*num_streams_=*/threads);

        auto processing_progress = std::make_shared<ProcessingProgress>();
        std::vector<size_t> processor_ids;
        processor_ids.reserve(threads);
        for (size_t i = 0; i < threads; ++i)
        {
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
                is_deduplication_v2,
                effective_max_files);
                /*committing_select_reading=*/nullptr);

            pipes.emplace_back(source);
            sources.emplace_back(source);
        }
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
                    error_code,
                    batch_rows_persisted);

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

        commit(/*insert_succeeded=*/ true, rows, sources, *metadata, transaction_start_time, {}, 0, batch_rows_persisted);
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

        /// Park after the durable boundary and before the blocked check below, so a test can
        /// observe a frozen row count with the backlog still pending and have a SYSTEM PAUSE
        /// issued while parked be seen by that very check. No-op unless explicitly enabled.
        /// Only a cycle that produced rows parks: the failpoint is process-global and one-shot,
        /// so an idle table polling concurrently must not consume the pause.
        if (rows > 0)
            FailPointInjection::pauseFailPoint(FailPoints::object_storage_queue_pause_after_commit);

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
    const ObjectStorageQueueMetadata & metadata) const
{
    std::optional<ObjectStorageQueuePostProcessor> post_processor;

    LOG_TEST(log, "Executing post process for {} objects", successful_objects.size());
    {
        std::lock_guard lock(mutex);
        post_processor.emplace(
            getContext(),
            type,
            object_storage,
            getName(),
            getStorageID(),
            metadata.getTableMetadata(),
            after_processing_settings);
    }

    if (post_processor)
    {
        post_processor->process(successful_objects, post_processing_failed_paths);
    }
}

void StorageObjectStorageQueue::commit(
    bool insert_succeeded,
    size_t inserted_rows,
    std::vector<std::shared_ptr<ObjectStorageQueueSource>> & sources,
    ObjectStorageQueueMetadata & metadata,
    time_t transaction_start_time,
    const std::string & exception_message,
    int error_code,
    bool rows_persisted) const
{
    ProfileEvents::increment(ProfileEvents::ObjectStorageQueueProcessedRows, inserted_rows);

    /// A committing SELECT may still hold the queue's locks; wait for its release, then commit normally (its commit marks overtaken files
    /// processed without moving the pointer). Never bypass the wait on shutdown: committing now would race the SELECT's own commit; it ends on shutdown, so this is bounded.
    const String queue_key = ObjectStorageQueueMetadataFactory::makeMetadataKey(zookeeper_name, zk_path.string());
    if (CommittingSelectLocks::isLocked(queue_key))
        CommittingSelectLocks::waitUnlocked(queue_key, shutdown_called, /* abort_on_shutdown */ false);

    Coordination::Requests requests;
    StoredObjects successful_objects;

    PartitionLastProcessedFileInfoMap last_processed_file_per_partition;
    auto created_nodes = std::make_shared<LastProcessedFileInfoMap>();
    for (auto & source : sources)
    {
        // `rows_persisted` is this batch's own destination, captured when its insert pipeline was built
        // (not the table's current ready-view count, which can change while the batch is still reading).
        source->prepareCommitRequests(
            requests, insert_succeeded, successful_objects,
            last_processed_file_per_partition, created_nodes, exception_message, error_code,
            rows_persisted);
    }

    // Use partition-based processing for both HIVE and REGEX modes
    bool has_partitioning = metadata.getPartitioningMode() != ObjectStorageQueuePartitioningMode::NONE;
    if (has_partitioning)
        ObjectStorageQueueSource::preparePartitionProcessedRequests(requests, last_processed_file_per_partition);
    else
        chassert(last_processed_file_per_partition.empty());

    const auto mode = metadata.getTableMetadata().getMode();

    /// All consumed files may have been overtaken (no Keeper update needed), leaving `requests` empty
    /// while `successful_objects` is not; then the after_processing action and finalization must still run.
    if (mode != ObjectStorageQueueMode::EXCLUSIVE && requests.empty() && successful_objects.empty())
    {
        LOG_TEST(log, "Nothing to commit");
        return;
    }

    ProfileEvents::increment(ProfileEvents::ObjectStorageQueueCommitRequests, requests.size());

    UnorderedSetWithMemoryTracking<String> post_processing_failed_paths;

    if (!successful_objects.empty()
        && metadata.getTableMetadata().after_processing != ObjectStorageQueueAction::KEEP)
    {
        postProcess(successful_objects, post_processing_failed_paths, metadata);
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
    /// All consumed files may have been overtaken, so there may be nothing to write to Keeper; the
    /// per-file finalization below must still run, so only skip the Keeper round-trip when nothing was prepared.
    else if (!requests.empty())
    {
        /// Test hook: pause between the prepared requests (with their pointer snapshot) and
        /// the Keeper multi, so a test can advance the pointer concurrently in between.
        FailPointInjection::pauseFailPoint(FailPoints::object_storage_queue_pause_before_commit);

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
            /// A destination-less ordered commit whose multi failed with a user error on the
            /// first attempt means a concurrent commit changed the queue in between (the
            /// pointer appeared or moved, or a processing node vanished): the batch writes no
            /// pointer, so finalize it as failed (the fallback writes no pointer either, so it
            /// cannot regress one) and make the loss of its rows visible.
            if (insert_succeeded
                && try_num == 1
                && mode == ObjectStorageQueueMode::ORDERED
                && !rows_persisted)
            {
                ProfileEvents::increment(ProfileEvents::ObjectStorageQueueUnsuccessfulCommits);
                DimensionalMetrics::add(
                    DimensionalMetrics::ObjectStorageQueueFailures,
                    {getStorageID().getDatabaseName(), getStorageID().getTableName(),
                     "commit", String(magic_enum::enum_name(code.value()))});
                LOG_WARNING(
                    log,
                    "The processed pointer was advanced by a concurrent commit between this "
                    "destination-less batch's pointer snapshot and its Keeper commit; finalizing "
                    "the batch as failed so the loss of its rows is visible");

                Coordination::Requests race_requests;
                for (auto & source : sources)
                    source->prepareRaceLostRequests(race_requests, ObjectStorageQueueIFileMetadata::RaceLostMessage);

                auto race_retry = ObjectStorageQueueMetadata::getKeeperRetriesControl(log);
                std::optional<Coordination::Error> race_code;
                Coordination::Responses race_responses;
                try
                {
                    race_retry.retryLoop(
                        [&] { race_code = getZooKeeper()->tryMulti(race_requests, race_responses); });
                }
                catch (const zkutil::KeeperException &)
                {
                    /// Retries were exhausted on a hardware error and the fallback multi's outcome
                    /// is unknown: same treatment as any uncertain commit.
                    for (auto & source : sources)
                        source->setUncertainCommit();
                    throw;
                }
                if (!race_code.has_value() || race_code.value() != Coordination::Error::ZOK)
                {
                    for (auto & source : sources)
                        source->setUncertainCommit();
                    throw zkutil::KeeperMultiException(
                        race_code.value_or(Coordination::Error::ZCONNECTIONLOSS), race_requests, race_responses);
                }

                const auto race_commit_id = generateCommitID();
                const auto race_commit_time = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
                std::exception_ptr race_finalize_exception;
                for (auto & source : sources)
                {
                    try
                    {
                        source->finalizeCommit(
                            /* insert_succeeded */false, race_commit_id, race_commit_time, transaction_start_time,
                            ObjectStorageQueueIFileMetadata::RaceLostMessage, {});
                    }
                    catch (...)
                    {
                        tryLogCurrentException(log);
                        if (!race_finalize_exception)
                            race_finalize_exception = std::current_exception();
                    }
                }
                if (race_finalize_exception)
                    std::rethrow_exception(race_finalize_exception);
                LOG_WARNING(
                    log,
                    "Finalized the destination-less batch as failed after losing the race with a "
                    "concurrent pointer advance (commit id {})",
                    race_commit_id);
                return;
            }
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

bool StorageObjectStorageQueue::isSettingChangeable(const std::string & name, ObjectStorageQueueMode mode)
{
    checkNormalizedSetting(name);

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
            if (!isSettingChangeable(setting.name, mode))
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

        checkMoveDestinationHost(
            type,
            get_move_destination_value(&new_settings, "after_processing_move_uri"),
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
            if (!ObjectStorageQueueTableMetadata::isStoredInKeeper(setting.name) || !isSettingChangeable(setting.name, mode))
                return false;
            if (local_shared_metadata_settings.get(setting.name) != setting.value)
                return true;
            if (!settings_in_keeper)
                settings_in_keeper.emplace(read_settings_in_keeper());
            return settings_in_keeper->get(setting.name) != setting.value;
        };

        for (auto & setting : new_settings)
        {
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

            if (!isSettingChangeable(setting.name, mode))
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
            new_streaming_tasks = createStreamingTasks(new_parallel_inserts ? new_processing_threads_num : 1);
        }

        /// Alter settings which are stored in keeper.
        ObjectStorageQueueMetadata::getKeeperRetriesControl(log).retryLoop([&]
        {
            metadata->alterSettings(changed_settings, local_context);
        });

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
            else if (change.name == "after_processing_retries")
                after_processing_settings.after_processing_retries = static_cast<UInt32>(change.value.safeGet<UInt32>());
            else if (change.name == "after_processing_move_uri")
                after_processing_settings.after_processing_move_uri = change.value.safeGet<String>();
            else if (change.name == "after_processing_move_prefix")
                after_processing_settings.after_processing_move_prefix = change.value.safeGet<String>();
            else if (change.name == "after_processing_move_preserve_path")
                after_processing_settings.after_processing_move_preserve_path = change.value.safeGet<bool>();
            else if (change.name == "after_processing_move_access_key_id")
                after_processing_settings.after_processing_move_access_key_id = change.value.safeGet<String>();
            else if (change.name == "after_processing_move_secret_access_key")
                after_processing_settings.after_processing_move_secret_access_key = change.value.safeGet<String>();
            else if (change.name == "after_processing_move_connection_string")
                after_processing_settings.after_processing_move_connection_string = change.value.safeGet<String>();
            else if (change.name == "after_processing_move_container")
                after_processing_settings.after_processing_move_container = change.value.safeGet<String>();
            else if (change.name == "after_processing_tag_key")
                after_processing_settings.after_processing_tag_key = change.value.safeGet<String>();
            else if (change.name == "after_processing_tag_value")
                after_processing_settings.after_processing_tag_value = change.value.safeGet<String>();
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

std::mutex StorageObjectStorageQueue::CommittingSelectLocks::mutex;
std::condition_variable StorageObjectStorageQueue::CommittingSelectLocks::cv;
[[clang::no_destroy]] std::unordered_map<String, std::weak_ptr<StorageObjectStorageQueue::CommittingSelectLocks>>
    StorageObjectStorageQueue::CommittingSelectLocks::queries;
[[clang::no_destroy]] std::unordered_map<String, size_t>
    StorageObjectStorageQueue::CommittingSelectLocks::locked_queues;
[[clang::no_destroy]] std::unordered_map<String, std::vector<String>>
    StorageObjectStorageQueue::CommittingSelectLocks::holders_of;

StorageObjectStorageQueue::CommittingSelectLocks::~CommittingSelectLocks()
{
    {
        std::lock_guard guard(mutex);
        /// All readers keep this object alive and are gone by now, so the only units left are the ones the batch
        /// took for queues whose reader never acquired them (it timed out or was killed).
        for (size_t i = 0; i < num_locked; ++i)
        {
            chassert(!queues[i].unit_live || queues[i].unit_reader == nullptr);
            if (queues[i].unit_live)
            {
                queues[i].unit_live = false;
                decrementLocked(queues[i].path_key, key);
            }
        }
        /// The entry may already belong to a newer object of the same query.
        auto it = queries.find(key);
        if (it != queries.end() && it->second.expired())
            queries.erase(it);
    }
    cv.notify_all();
}

std::shared_ptr<StorageObjectStorageQueue::CommittingSelectLocks>
StorageObjectStorageQueue::CommittingSelectLocks::add(
    std::shared_ptr<StorageObjectStorageQueue> storage, std::shared_ptr<ObjectStorageQueueMetadata> metadata, const ContextPtr & context)
{
    /// Identify the lock set by the current query id, not the initial one: a loopback `remote`'s inner query gets its own id, so a query's scans never merge with those of the query that sent it over the wire (a legitimate compound).
    /// A second scan of one queue in one query still lands in the same set (and is rejected in `startReading`); the initial address and start time keep apart queries with the same id from different initiators.
    const auto & client_info = context->getClientInfo();
    String key = fmt::format("{}/{}/{}",
        context->getCurrentQueryId(),
        client_info.initial_address ? client_info.initial_address->toString() : "",
        client_info.initial_query_start_time_microseconds.value);
    /// Declared before the lock: if this is the last reference, its destructor takes the mutex.
    std::shared_ptr<CommittingSelectLocks> locks;
    std::lock_guard guard(mutex);
    auto it = queries.find(key);
    if (it != queries.end())
        locks = it->second.lock();
    if (!locks)
    {
        locks = std::make_shared<CommittingSelectLocks>(key);
        queries[key] = locks;
    }
    if (!locks->family.empty())
    {
        // Nothing to do: the family was fixed when the set was created.
    }
    else
    {
        /// Fix the family (one top-level query = one family): the nested loopback queries share the initiator's `initial_query_id`, `initial_address` and start time, so the walk groups them; the address and start time keep apart independent queries that carry the same explicit id.
        /// Fall back to this query's own id.
        locks->family = client_info.initial_query_id.empty()
            ? key.substr(0, key.find('/'))
            : fmt::format("{}/{}/{}",
                client_info.initial_query_id,
                client_info.initial_address ? client_info.initial_address->toString() : "",
                client_info.initial_query_start_time_microseconds.value);
    }
    if (std::ranges::find(locks->queues, metadata, &Queue::metadata) == locks->queues.end()
        && std::ranges::find(locks->rejected, metadata, &Queue::metadata) == locks->rejected.end())
    {
        /// The factory key of the queue's keeper path: the identity of the global lock registry (see the `Queue` doc).
        String path_key
            = ObjectStorageQueueMetadataFactory::makeMetadataKey(storage->getZooKeeperName(), storage->getZooKeeperPath().string());
        /// A queue can only join via a secondary query that discovers its table at execution time. If the query still holds a live unit of another queue, taking it would wait while a lock is held and opposite-order queries could deadlock, so route it to `rejected` (its reader re-checks at acquisition time).
        /// With no unit held it joins `queues`, and its later wait in `lock` can only happen while holding nothing.
        const bool to_rejected = locks->holdsLiveUnit();
        if (to_rejected)
            locks->rejected.push_back({std::move(storage), std::move(metadata), std::move(path_key), /*readers=*/{}, /*unit_live=*/false, /*unit_reader=*/nullptr});
        else
            locks->queues.push_back({std::move(storage), std::move(metadata), std::move(path_key), /*readers=*/{}, /*unit_live=*/false, /*unit_reader=*/nullptr});
    }
    return locks;
}

class StorageObjectStorageQueue::CommittingSelectLocks::Reading : public CommittingSelectLockHandle
{
public:
    Reading(std::shared_ptr<CommittingSelectLocks> locks_, String path_key_)
        : path_key(std::move(path_key_)), locks(std::move(locks_))
    {
    }

    ~Reading() override
    {
        release();
    }

    /// Release the locks of the queue as soon as the source has read and committed its files, so that another reader
    /// (e.g. a loopback secondary query) can start reading what is left without waiting for this pipeline to be destroyed.
    void finishEarly() override
    {
        release();
    }

    /// True while `release` has not run and the unit of the queue was not taken at pipeline construction: the source must take it (see `acquireUnit`) before it reads anything.
    /// A reader without registration (its queue is not part of the query's locks, e.g. a table restarted in the middle of the query) reads without a lock.
    [[nodiscard]] bool needsUnitAcquisition() const override
    {
        return registered && !holds_unit;
    }

    /// Take the unit of this step's queue, waiting while it is held by another reader: `lock` keeps the wait safe (no
    /// unit of any queue is held while waiting, or the query fails with a clear error). Called by the source only.
    bool acquireUnit(const ContextPtr & context) override
    {
        if (!registered || holds_unit)
            return true;
        return locks->lock(context, *this);
    }

    /// Tell the wait-graph walk that the unit of this queue is making progress (the source produced a block).
    void touchUnitProgress() override
    {
        last_progress_ns.store(
            std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count(),
            std::memory_order_relaxed);
    }

    /// Track whether the source is inside `generate()` for this reader (set at entry, cleared at exit): the walk
    /// reads it relaxed while holding the set's mutex; a busy reader is not a "gated pipeline" holder.
    void setGenerating(bool value) override
    {
        in_generate.store(value, std::memory_order_relaxed);
    }

    /// Set once `queue` is registered in the readers of its queue in `startReading`.
    bool registered = false;
    /// Set in `startReading`: the position of `queue` in `locks->queues`.
    std::optional<size_t> queue_index;
    /// Set in `lock` once this reader took the unit of its queue; cleared in `release`.
    bool holds_unit = false;
    /// The factory key of the queue that is actually blocking this reader in `lock` (for a pending batch, the first not-free queue of it, which may be other than the reader's own queue; for a locked batch, the reader's own queue, whose unit belongs to a sibling reader), set while the reader waits and cleared when the wait ends.
    /// An edge of the wait graph that `deadlockCycleThrough` walks. Touched only while holding the set mutex, so the walk (which holds it) never reads a torn state.
    String waiting_key;
    /// When this reader last produced a block for its queue (steady_clock ns); the "gated holder" test in
    /// `walkFamily` reads it relaxed while holding the set's mutex.
    std::atomic<int64_t> last_progress_ns{0};
    /// True while the source is inside `generate()` for this reader (set at entry, cleared at exit); read relaxed by the walk (see `setGenerating`).
    std::atomic<bool> in_generate{false};
    /// The factory key of the queue's keeper path; `locked_queues`/`holders_of` are keyed by it.
    const String path_key;

private:
    const std::shared_ptr<CommittingSelectLocks> locks;

    /// Releases exactly this reader's share of the locks; idempotent by state (called from `finishEarly` and from the
    /// destructor, whichever comes first, and again after a re-acquisition), so the unit is released whenever this
    /// reader dies. A reader without a unit only removes itself from the queue's readers.
    void release()
    {
        if (!registered)
            return;
        {
            std::lock_guard guard(mutex);
            /// Clear the wait-graph edge under the same mutex the walk reads it with.
            waiting_key.clear();
            auto & queue_entry = locks->queues.at(queue_index.value());
            std::erase(queue_entry.readers, this);
            if (holds_unit)
            {
                holds_unit = false;
                chassert(queue_entry.unit_reader == this);
                queue_entry.unit_reader = nullptr;
                queue_entry.unit_live = false;
                decrementLocked(path_key, locks->key);
            }
        }
        cv.notify_all();
    }
};

std::shared_ptr<ICustomResourceHolder> StorageObjectStorageQueue::CommittingSelectLocks::startReading(
    std::shared_ptr<CommittingSelectLocks> locks,
    const StorageObjectStorageQueue & storage,
    const ObjectStorageQueueMetadata & metadata)
{
    /// Allocated first, so that nothing can throw between registering the reader and owning its release.
    auto reading = std::make_shared<Reading>(
        locks,
        ObjectStorageQueueMetadataFactory::makeMetadataKey(storage.getZooKeeperName(), storage.getZooKeeperPath().string()));
    {
        std::lock_guard guard(mutex);
        auto queue_it = std::ranges::find_if(locks->queues, [&](const Queue & queue) { return queue.metadata.get() == &metadata; });
        /// The table can be restarted between planning and pipeline construction, so this metadata may not be one of
        /// the queues of this lock set; then there is nothing to register or lock for this reader.
        if (queue_it == locks->queues.end())
        {
            /// A queue that joined while the query held a live unit is in `rejected` (not in `queues`). The rejection only matters at acquisition time: if the query has since released everything, taking this queue cannot wait while holding one, so promote it and read it;
            /// otherwise fail clearly (opposite-order loopback queries would turn the wait into a deadlock).
            auto rejected_it = std::ranges::find_if(locks->rejected, [&](const Queue & queue) { return queue.metadata.get() == &metadata; });
            if (rejected_it != locks->rejected.end())
            {
                if (locks->holdsLiveUnit())
                {
                    throw Exception(ErrorCodes::QUERY_NOT_ALLOWED,
                        "Cannot read {} (keeper path {}) with commit_on_select=1 in a loopback `remote` of a query that "
                        "still holds another queue: taking its lock then risks a deadlock; split the read into a "
                        "separate query",
                        storage.getStorageID().getNameForLogs(), storage.getZooKeeperPath().string());
                }
                locks->queues.push_back(std::move(*rejected_it));
                locks->rejected.erase(rejected_it);
                queue_it = std::ranges::find_if(locks->queues, [&](const Queue & queue) { return queue.metadata.get() == &metadata; });
            }
            else
                return reading;
        }
        auto & queue = *queue_it;
        reading->queue_index = queue_it - locks->queues.begin();
        if (!queue.readers.empty())
        {
            /// A second scan of the same queue in one query (a self-join read through `remote`): all readers of this set are this query's, and the scans share one pipeline that may gate one of them on the other's completion (a hash join's build side),
            /// so no schedule of them is deadlock-free; reject it.
            throw Exception(ErrorCodes::QUERY_NOT_ALLOWED,
                "Cannot read {} (keeper path {}) more than once in one query with commit_on_select=1: the scans share "
                "one pipeline that may wait for each other and deadlock; split them into separate queries",
                storage.getStorageID().getNameForLogs(), storage.getZooKeeperPath().string());
        }
        queue.readers.push_back(reading.get());
        reading->registered = true;
    }
    /// Take the unit without waiting: waiting here would block the construction of the whole query, and for a unit held by another query it would only narrow the window in which that query may release it. If the unit is not taken now, the source takes it at its first `acquireUnit` call,
    /// where `lock` keeps the wait safe (no unit of any queue is held while waiting, or the query fails with a clear error instead of waiting).
    locks->tryLock(*reading);
    return reading;
}

bool StorageObjectStorageQueue::CommittingSelectLocks::isLocked(const String & path_key)
{
    std::lock_guard guard(mutex);
    return locked_queues.contains(path_key);
}

void StorageObjectStorageQueue::CommittingSelectLocks::waitUnlocked(
    const String & path_key,
    const std::atomic<bool> & shutdown_called,
    bool abort_on_shutdown)
{
    /// Blocks while a committing SELECT holds the queue's locks; returns once released (or the table is dropped).
    std::unique_lock guard(mutex);
    while (locked_queues.contains(path_key))
    {
        if (abort_on_shutdown && shutdown_called)
            throw Exception(ErrorCodes::TABLE_IS_DROPPED,
                "Table is shutting down while waiting for a committing SELECT to release the queue");
        cv.wait_for(guard, std::chrono::milliseconds(100));
    }
}

bool StorageObjectStorageQueue::CommittingSelectLocks::isFree(const String & path_key)
{
    return !locked_queues.contains(path_key);
}

void StorageObjectStorageQueue::CommittingSelectLocks::decrementLocked(const String & path_key, const String & holder_key)
{
    if (!locked_queues.contains(path_key))
        return;
    auto it = locked_queues.find(path_key);
    if (--it->second == 0)
    {
        locked_queues.erase(it);
        holders_of.erase(path_key);
        return;
    }
    /// The count is still positive: remove this set's count from the holders.
    auto holders_it = holders_of.find(path_key);
    if (holders_it != holders_of.end())
    {
        auto & holders = holders_it->second;
        holders.erase(std::remove(holders.begin(), holders.end(), holder_key), holders.end());
    }
}

void StorageObjectStorageQueue::CommittingSelectLocks::takeLockedCount(const String & path_key, const String & holder_key)
{
    /// Publish the holder entry before the count, so that a failure rolls back to nothing published.
    try
    {
        holders_of[path_key].push_back(holder_key);
    }
    catch (...)
    {
        /// A failed reallocation keeps the vector's contents, so no key landed; drop the node `operator[]` inserted.
        if (auto it = holders_of.find(path_key); it != holders_of.end() && it->second.empty())
            holders_of.erase(it);
        throw;
    }
    try
    {
        ++locked_queues[path_key];
    }
    catch (...)
    {
        auto it = holders_of.find(path_key);
        if (it != holders_of.end())
        {
            auto & holders = it->second;
            holders.erase(std::remove(holders.begin(), holders.end(), holder_key), holders.end());
            if (holders.empty())
                holders_of.erase(it);
        }
        throw;
    }
}

bool StorageObjectStorageQueue::CommittingSelectLocks::tryAcquire(Reading & reader)
{
    const int64_t now_ns
        = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
    bool can_acquire = true;
    if (num_locked < queues.size())
    {
        /// Take all the remaining queues at once, so the query never waits while it holds one of them.
        for (size_t i = num_locked; i < queues.size(); ++i)
            can_acquire = can_acquire && isFree(queues[i].path_key);
    }
    if (can_acquire && !reader.holds_unit)
    {
        /// Claim this reader's share of its own queue's unit, which may already be part of the taken batch: a live unit only while it belongs to this reader (or is unattributed with this reader first),
        /// and a released unit's count only while the queue is free, since it may now belong to another query.
        const auto & own = queues.at(reader.queue_index.value());
        if (own.unit_live)
            can_acquire = (own.unit_reader == &reader)
                || (own.unit_reader == nullptr
                    && !own.readers.empty() && own.readers.front() == &reader);
        else
            can_acquire = isFree(own.path_key);
    }
    if (!can_acquire)
        return false;
    if (num_locked < queues.size())
    {
        /// Count one by one, so that a failure releases exactly the counts taken here.
        size_t taken = 0;
        try
        {
            for (size_t i = num_locked; i < queues.size(); ++i)
            {
                takeLockedCount(queues[i].path_key, key);
                ++taken;
            }
        }
        catch (...)
        {
            for (size_t k = 0; k < taken; ++k)
                decrementLocked(queues[num_locked + k].path_key, key);
            cv.notify_all();
            throw;
        }
        for (size_t i = num_locked; i < queues.size(); ++i)
        {
            queues[i].unit_live = true;
            queues[i].unit_held_since_ns = now_ns;
            /// Attribute the unit to the reader of this queue if one is already registered; a reader
            /// registered later claims it in its own `lock` call.
            queues[i].unit_reader = queues[i].readers.empty() ? nullptr : queues[i].readers.front();
        }
        num_locked = queues.size();
    }
    auto & queue = queues.at(reader.queue_index.value());
    if (!queue.unit_live)
    {
        /// The unit is gone (released by its holder, or never taken): take a new one. `locked_queues` erases
        /// counts at zero, so the successful check in the loop above means the queue is free.
        takeLockedCount(queue.path_key, key);
        queue.unit_live = true;
        queue.unit_held_since_ns = now_ns;
    }
    if (queue.unit_reader == nullptr)
    {
        /// A freshly attributed unit restarts its "gated holder" idle baseline: the reader has not had a
        /// chance to make progress since.
        queue.unit_reader = &reader;
        queue.unit_held_since_ns = now_ns;
    }
    if (queue.unit_reader == &reader)
    {
        reader.holds_unit = true;
        return true;
    }
    /// The unit belongs to another reader of this query: wait for it (in `lock`).
    return false;
}

bool StorageObjectStorageQueue::CommittingSelectLocks::tryLock(Reading & reader)
{
    std::lock_guard guard(mutex);
    return tryAcquire(reader);
}

/// The factory key of the queue that actually blocks this reader's `tryAcquire`: for a pending batch, the first queue of the batch whose count someone else holds (that is what the all-at-once batch wait is on, and it may be other than the reader's own queue),
/// and the reader's own queue when the batch is locked (its unit belongs to a sibling reader of this query). Must be called under `mutex`.
String StorageObjectStorageQueue::CommittingSelectLocks::blockingKey(const Reading & reader) const TSA_NO_THREAD_SAFETY_ANALYSIS
{
    for (size_t i = num_locked; i < queues.size(); ++i)
        if (!isFree(queues[i].path_key))
            return queues[i].path_key;
    return reader.path_key;
}

bool StorageObjectStorageQueue::CommittingSelectLocks::lock(const ContextPtr & context, Reading & reader)
{
    auto process_list_element = context->getProcessListElement();
    const auto wait_start = std::chrono::steady_clock::now();
    std::unique_lock guard(mutex);
    while (!tryAcquire(reader))
    {
        /// Register the wait-graph edge under the same mutex the walk reads it with; for a batch wait it points at
        /// the queue that actually blocks the batch (re-evaluated each iteration, holders may release meanwhile).
        reader.waiting_key = blockingKey(reader);
        for (const auto & queue : queues)
            if (queue.storage->shutdown_called)
            {
                reader.waiting_key.clear();
                throw Exception(ErrorCodes::TABLE_IS_DROPPED, "Table {} is shutting down", queue.storage->getStorageID());
            }
        if (context->isCurrentQueryKilled())
        {
            reader.waiting_key.clear();
            throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Query was cancelled while waiting for another committing SELECT");
        }
        /// Waiting while this query still holds a live unit of another of its queues can be a wait cycle (opposite-order
        /// loopback queries, a sticky re-acquisition after a release): fail clearly instead of waiting for the holder.
        for (size_t i = 0; i < num_locked; ++i)
        {
            if (i == reader.queue_index.value() || !queues[i].unit_live)
                continue;
            auto & own = queues.at(reader.queue_index.value());
            reader.waiting_key.clear();
            throw Exception(ErrorCodes::QUERY_NOT_ALLOWED,
                "Cannot read {} (keeper path {}) with commit_on_select=1: taking its lock would wait while this "
                "query still holds another queue lock, which risks a deadlock; split the read into separate queries",
                own.storage->getStorageID().getNameForLogs(), own.storage->getZooKeeperPath().string());
        }
        /// A reader waiting here holds no unit of any queue (checked above), so it cannot be part of a cycle within its own query. It can still be blocked forever by a cross-query cycle that runs through a pipeline gate of the holder (a hash join whose build side is a loopback read of another committing queue: the holder keeps its unit until that child is done).
        /// Detect such a cycle after a short grace period (a transient interleaving that is draining settles well before it) and fail this query instead of waiting for the user's timeout.
        if (std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - wait_start).count() >= 2000
            && deadlockCycleThrough())
        {
            auto & own = queues.at(reader.queue_index.value());
            reader.waiting_key.clear();
            throw Exception(ErrorCodes::QUERY_NOT_ALLOWED,
                "Cannot read {} (keeper path {}) with commit_on_select=1: waiting for its lock would deadlock with a "
                "concurrent query that reads this query's result over a loopback connection and locks a queue this "
                "query is waiting for; split the reads into separate queries",
                own.storage->getStorageID().getNameForLogs(), own.storage->getZooKeeperPath().string());
        }
        /// With `timeout_overflow_mode = 'break'` a timeout does not cancel the query: it stops waiting and reads nothing.
        if (process_list_element && !process_list_element->checkTimeLimit())
        {
            reader.waiting_key.clear();
            return false;
        }
        /// The wait is safe within this query (no unit held); a cross-query cycle was checked above.
        cv.wait_for(guard, std::chrono::milliseconds(100));
    }
    reader.waiting_key.clear();
    return true;
}

std::string StorageObjectStorageQueue::CommittingSelectLocks::familyOf(const String & holder_key) TSA_NO_THREAD_SAFETY_ANALYSIS
{
    auto holder_it = queries.find(holder_key);
    if (holder_it == queries.end())
        return {};
    /// A concurrent teardown can drop the last strong reference after `find` (its destructor blocks on this thread's mutex): a null lock means the holder is gone.
    if (auto holder = holder_it->second.lock())
        return holder->family;
    return {};
}

bool StorageObjectStorageQueue::CommittingSelectLocks::unitGated(const String & holder_key, const String & path_key, int64_t now_ns) TSA_NO_THREAD_SAFETY_ANALYSIS
{
    auto holder_it = queries.find(holder_key);
    if (holder_it == queries.end())
        return false;
    /// A concurrent teardown can drop the last strong reference after `find` (its destructor blocks on this thread's mutex): a null lock means the holder is gone.
    auto holder_ptr = holder_it->second.lock();
    if (!holder_ptr)
        return false;
    const auto & holder = *holder_ptr;
    for (const auto & queue : holder.queues)
        if (queue.path_key == path_key && queue.unit_live)
        {
            /// A reader inside `generate()` is actively working (possibly on slow object-storage I/O): its unit is not a deadlock edge even without a produced block for the grace period, it will be released when the work finishes.
            /// Only a not-pulled (gated pipeline) idle holder counts.
            if (queue.unit_reader && queue.unit_reader->in_generate.load(std::memory_order_relaxed))
                return false;
            /// Idle since the later of the unit's (re)acquisition and the holder's last produced block.
            const int64_t baseline
                = std::max(queue.unit_held_since_ns,
                    queue.unit_reader
                    ? queue.unit_reader->last_progress_ns.load(std::memory_order_relaxed)
                    : queue.unit_held_since_ns);
            return now_ns - baseline >= kGateGraceNs;
        }
    return false;
}

bool StorageObjectStorageQueue::CommittingSelectLocks::deadlockCycleThrough() const
{
    /// The set of this query holds no unit of the queue the reader waits for (checked in `lock`, which fails the query that still holds another unit), and `lock` calls this only after a grace period, so a transient interleaving that is draining settles before the walk runs.
    /// The walk starts from the whole family (all sets of this top-level query) so that a cycle nested under this query is seen.
    std::unordered_set<String> on_path;
    std::unordered_set<String> done;
    return walkFamily(family, on_path, done);
}

bool StorageObjectStorageQueue::CommittingSelectLocks::walkFamily(const String & fam, std::unordered_set<String> & on_path, std::unordered_set<String> & done) const
{
    if (done.contains(fam))
        return false;
    if (on_path.contains(fam))
        return true;
    on_path.insert(fam);
    bool found = false;
    const int64_t now_ns
        = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
    /// The family's sets by key: the walk must hold no strong reference across the recursion, else a set whose last external reference is dropped mid-walk would be destroyed on the walking thread, which holds the mutex the destructor needs, deadlocking every committing queue.
    /// A transient strong reference (dropped before any recursive call) is safe: the set cannot be destroyed while the walk holds the mutex.
    std::vector<String> family_keys;
    for (const auto & [set_key, set_weak] : queries)
        if (auto set_ptr = set_weak.lock(); set_ptr && set_ptr->family == fam)
            family_keys.push_back(set_key);
    for (const String & set_key : family_keys)
    {
        if (found)
            break;
        auto it = queries.find(set_key);
        if (it == queries.end())
            continue;
        auto set_ptr = it->second.lock();
        if (!set_ptr)
            continue;
        /// A lock edge out of this set: for each of its waiting readers follow the holders of the queue they wait for, counting a holder only while it is `isGatedHolder` (the holder's pipeline is stuck on its loopback child, so it will not release the unit until that child is done).
        /// Collected before the reference is dropped.
        std::vector<String> edges;
        auto record = [&](const std::vector<Queue> & qs)
        {
            for (const auto & queue : qs)
                for (const auto * r : queue.readers)
                {
                    if (r->waiting_key.empty())
                        continue;
                    auto holders = holders_of.find(r->waiting_key);
                    if (holders == holders_of.end())
                        continue;
                    for (const String & holder_key : holders->second)
                    {
                        String holder_family = familyOf(holder_key);
                        if (!holder_family.empty() && unitGated(holder_key, r->waiting_key, now_ns))
                            edges.push_back(std::move(holder_family));
                    }
                }
        };
        record(set_ptr->queues);
        record(set_ptr->rejected);
        set_ptr.reset();
        for (const String & edge : edges)
            if (walkFamily(edge, on_path, done))
            {
                found = true;
                break;
            }
    }
    on_path.erase(fam);
    done.insert(fam);
    return found;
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
