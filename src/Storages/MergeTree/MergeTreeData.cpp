#include <Common/timespanFromSeconds.h>
#include <base/pathToString.h>
#include <DataTypes/DataTypeString.h>
#include <Disks/DiskFromAST.h>
#include <Disks/DiskRoot.h>
#include <Disks/DiskType.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/MergeTree/ColumnsCache.h>
#include <Storages/MergeTree/Compaction/MergeSelectors/ManualMergeSelector.h>
#include <Storages/MergeTree/ConditionTemplate.h>
#include <Storages/StorageProxy.h>
#include <Storages/SubcolumnCodecs.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/PartitionCommands.h>
#include <Common/CurrentThread.h>
#include <Common/OptimizedRegularExpression.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadPool.h>
#include <Common/likePatternToRegexp.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>

#include <Access/AccessControl.h>
#if CLICKHOUSE_CLOUD
#include <Access/ContextAccess.h>
#include <Access/EnabledMaskingPolicies.h>
#include <Access/MaskingPolicy.h>
#include <Interpreters/SharedDatabaseCatalog.h>
#endif
#include <AggregateFunctions/AggregateFunctionCount.h>
#include <Analyzer/IdentifierNode.h>
#include <Analyzer/MatcherNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/Resolve/QueryAnalyzer.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/createUniqueAliasesIfNecessary.h>
#include <Backups/BackupPathUtils.h>
#include <Backups/BackupEntriesCollector.h>
#include <Backups/IBackup.h>
#include <Backups/RestorerFromBackup.h>
#include <Backups/BackupUtils.h>
#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnConst.h>
#include <Compression/CompressedReadBuffer.h>
#include <Compression/CompressionCodecQuantized.h>
#include <Compression/CompressionFactory.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/DecimalFunctions.h>
#include <Core/QueryProcessingStage.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNested.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/hasNullable.h>
#include <Databases/DDLDependencyVisitor.h>
#include <Databases/DatabaseBackup.h>
#include <Databases/LoadingStrictnessLevel.h>
#include <Disks/SingleDiskVolume.h>
#include <Disks/TemporaryFileOnDisk.h>
#include <Disks/createVolume.h>
#include <Disks/supportWritingWithAppend.h>
#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadSettings.h>
#include <IO/S3Common.h>
#include <IO/SharedThreadPools.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Aggregator.h>
#include <Interpreters/Cache/QueryConditionCache.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Interpreters/ExpressionAnalyzer.h>
#include <Interpreters/InterpreterSelectQuery.h>
#include <Interpreters/MaterializedColumnDependencies.h>
#include <Interpreters/MergeTreeTransaction.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadataOnDisk.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/PartLog.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Interpreters/TransactionManager.h>
#include <Interpreters/TreeRewriter.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Planner/AnalyzeExpression.h>
#include <Planner/TableExpressionData.h>
#include <Storages/StorageDummy.h>
#include <Interpreters/convertFieldToType.h>
#include <Core/ConstantValue.h>
#include <Interpreters/convertColumnToType.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <Interpreters/QueryMetadataCache.h>
#include <Interpreters/RenameColumnVisitor.h>
#include <Functions/FunctionFactory.h>
#include <Planner/CollectSets.h>
#include <Planner/CollectTableExpressionData.h>
#include <Planner/Planner.h>
#include <Planner/PlannerActionsVisitor.h>
#include <Planner/PlannerContext.h>
#include <Planner/PlannerProjectionAnalysis.h>
#include <Planner/Utils.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTAssignment.h>
#include <Parsers/ASTConstraintDeclaration.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTWithAlias.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTHelpers.h>
#include <Parsers/ASTIndexDeclaration.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTPartition.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/parseQuery.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/QueryPlan/QueryIdHolder.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/Transforms/DeduplicationTokenTransforms.h>
#include <Processors/Transforms/SquashingTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/AlterCommands.h>
#include <Storages/Freeze.h>
#include <Storages/MergeTree/ActiveDataPartSet.h>
#include <Storages/MergeTree/Compaction/CompactionStatistics.h>
#include <Storages/MergeTree/Compaction/ConstructFuturePart.h>
#include <Storages/MergeTree/Compaction/MergeSelectorApplier.h>
#include <Storages/MergeTree/Compaction/PartProperties.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/Common.h>
#include <Storages/MergeTree/Streaming/Subscription/MergeTreeBoundsSubscription.h>
#include <Storages/MergeTree/Streaming/Subscription/SubscriptionEnrichment.h>
#include <Storages/MergeTree/DataPartStorageOnDiskFull.h>
#include <Storages/MergeTree/DataPartStorageOnDiskPacked.h>
#include <Storages/MergeTree/DeferredPartsSync.h>
#include <Storages/MergeTree/FutureMergedMutatedPart.h>
#include <Storages/MergeTree/LoadedMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/MergeTreeDataMergerMutator.h>
#include <Storages/MergeTree/MergeTreeDataPartBuilder.h>
#include <Storages/MergeTree/MergeTreeDataPartCompact.h>
#include <Storages/MergeTree/MergeTreeIOSettings.h>
#include <Storages/MergeTree/MergeTreeIndexGranularityAdaptive.h>
#include <Storages/MergeTree/MergeTreeIndexReader.h>
#include <Storages/MergeTree/MergeTreeSelectProcessor.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Storages/MergeTree/PrimaryIndexCache.h>
#include <Storages/MergeTree/StatisticsCache.h>
#include <Storages/MergeTree/VectorSimilarityIndexCache.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeyDenseIndexOps.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeyTxn.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapStore.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapCache.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapSnapshot.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Storages/MergeTree/PartitionPruner.h>
#include <Storages/MutationCommands.h>
#include <Storages/Statistics/ConditionSelectivityEstimator.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Storages/VirtualColumnUtils.h>
#include <Common/Config/ConfigHelper.h>
#include <Common/CurrentMetrics.h>
#include <Common/ErrnoException.h>
#include <Common/FailPoint.h>
#include <Common/Increment.h>
#include <base/sleep.h>
#include <Common/Jemalloc.h>
#include <Common/JemallocMergeTreeArena.h>
#include <Common/LocalDate.h>
#include <Common/LocalDateTime.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/ProfileEventsScope.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/SharedLockGuard.h>
#include <Common/StackTrace.h>
#include <Common/Stopwatch.h>
#include <Common/StringUtils.h>
#include <Common/ThreadFuzzer.h>
#include <Common/ThreadStatus.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/escapeForFileName.h>
#include <Common/logger_useful.h>
#include <Common/noexcept_scope.h>
#include <Common/quoteString.h>
#include <Common/scope_guard_safe.h>
#include <Common/thread_local_rng.h>
#include <Common/typeid_cast.h>
#include <Common/formatReadable.h>

#include <boost/algorithm/string/join.hpp>

#include <Common/Hex.h>
#include <base/insertAtEnd.h>
#include <base/interpolate.h>
#include <base/isSharedPtrUnique.h>
#include <base/scope_guard.h>
#include <base/arithmeticOverflow.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <exception>
#include <limits>
#include <optional>
#include <ranges>
#include <set>
#include <thread>
#include <unordered_set>
#include <filesystem>

#include <boost/container_hash/hash.hpp>
#include <fmt/format.h>
#include <Poco/JSON/JSONException.h>
#include <Poco/Net/NetException.h>

#if USE_AZURE_BLOB_STORAGE
#endif


template <>
struct fmt::formatter<DB::DataPartPtr> : fmt::formatter<std::string>
{
    template <typename FormatCtx>
    auto format(const DB::DataPartPtr & part, FormatCtx & ctx) const
    {
        return fmt::formatter<std::string>::format(part->name, ctx);
    }
};


namespace fs = std::filesystem;

namespace ProfileEvents
{
    extern const Event RejectedInserts;
    extern const Event SharedStorageSnapshotReused;
    extern const Event GranulesDroppedByPartitionKey;
    extern const Event SystemPartsEnumerationSlowdownSleeps;
    extern const Event DelayedInserts;
    extern const Event DelayedInsertsMilliseconds;
    extern const Event InsertedWideParts;
    extern const Event InsertedCompactParts;
    extern const Event MergedIntoWideParts;
    extern const Event MergedIntoCompactParts;
    extern const Event RejectedMutations;
    extern const Event DelayedMutations;
    extern const Event DelayedMutationsMilliseconds;
    extern const Event RejectedLightweightUpdates;
    extern const Event PartsLockWaitMicroseconds;
    extern const Event PartsLockHoldMicroseconds;
    extern const Event PartsLocks;
    extern const Event SharedPartsLockWaitMicroseconds;
    extern const Event SharedPartsLockHoldMicroseconds;
    extern const Event SharedPartsLocks;
    extern const Event LoadedDataParts;
    extern const Event LoadedDataPartsMicroseconds;
    extern const Event RestorePartsSkippedFiles;
    extern const Event RestorePartsSkippedBytes;
    extern const Event LoadedStatistics;
}

namespace CurrentMetrics
{
    extern const Metric DelayedInserts;
    extern const Metric FreezePartThreads;
    extern const Metric FreezePartThreadsActive;
    extern const Metric FreezePartThreadsScheduled;
    extern const Metric MergeTreeStatisticsLoaderThreads;
    extern const Metric MergeTreeStatisticsLoaderThreadsActive;
    extern const Metric MergeTreeStatisticsLoaderThreadsScheduled;
    extern const Metric ColumnsDescriptionsCacheSize;
}


namespace
{
    constexpr UInt64 RESERVATION_MIN_ESTIMATION_SIZE = 1u * 1024u * 1024u; /// 1MB
}


namespace DB
{

namespace Setting
{
    extern const SettingsBool allow_drop_detached;
    extern const SettingsBool enable_full_text_index;
    extern const SettingsBool allow_non_metadata_alters;
    extern const SettingsBool allow_suspicious_indexes;
    extern const SettingsBool allow_suspicious_ttl_expressions;
    extern const SettingsBool allow_minmax_index_for_json;
    extern const SettingsBool alter_move_to_space_execute_async;
    extern const SettingsBool alter_partition_verbose_result;
    extern const SettingsBool apply_mutations_on_fly;
    extern const SettingsBool fsync_metadata;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsBool optimize_dry_run_check_part;
    extern const SettingsBool materialize_ttl_after_modify;
    extern const SettingsUInt64 max_partition_size_to_drop;
    extern const SettingsMaxThreads max_threads;
    extern const SettingsUInt64 number_of_mutations_to_delay;
    extern const SettingsUInt64 number_of_mutations_to_throw;
    extern const SettingsUInt64 dead_blobs_to_delay_insert;
    extern const SettingsUInt64 dead_blobs_to_throw_insert;
    extern const SettingsUInt64 parts_to_delay_insert;
    extern const SettingsUInt64 parts_to_throw_insert;
    extern const SettingsBool enable_shared_storage_snapshot_in_query;
    extern const SettingsUInt64 merge_tree_storage_snapshot_sleep_ms;
    extern const SettingsUInt64 min_insert_block_size_rows;
    extern const SettingsUInt64 min_insert_block_size_bytes;
    extern const SettingsBool apply_patch_parts;
    extern const SettingsUInt64 max_table_size_to_drop;
    extern const SettingsUInt64 max_temporary_table_size_bytes_compressed;
    extern const SettingsUInt64 max_temporary_table_size_bytes_uncompressed;
    extern const SettingsBool use_statistics;
    extern const SettingsBool use_partition_pruning;
    extern const SettingsBool optimize_mutations_with_partition_pruning;
    extern const SettingsBool use_constant_folding_in_index_analysis;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool allow_dimensions_outside_sorting_key;
    extern const MergeTreeSettingsBool allow_nullable_key;
    extern const MergeTreeSettingsBool allow_remote_fs_zero_copy_replication;
    extern const MergeTreeSettingsBool allow_suspicious_indices;
    extern const MergeTreeSettingsBool allow_minmax_index_for_json;
    extern const MergeTreeSettingsBool allow_summing_columns_in_partition_or_order_key;
    extern const MergeTreeSettingsBool allow_coalescing_columns_in_partition_or_order_key;
    extern const MergeTreeSettingsBool allow_tuple_element_aggregation;
    extern const MergeTreeSettingsBool allow_vector_similarity_index_in_specialized_merge_tree;
    extern const MergeTreeSettingsBool assign_part_uuids;
    extern const MergeTreeSettingsBool async_insert;
    extern const MergeTreeSettingsBool check_sample_column_is_correct;
    extern const MergeTreeSettingsBool compatibility_allow_sampling_expression_not_in_primary_key;
    extern const MergeTreeSettingsMergeSelectorAlgorithm merge_selector_algorithm;
    extern const MergeTreeSettingsAlterColumnSecondaryIndexMode alter_column_secondary_index_mode;
    extern const MergeTreeSettingsUInt64 concurrent_part_removal_threshold;
    extern const MergeTreeSettingsUInt64 concurrent_part_removal_threshold_for_remote_disk;
    extern const MergeTreeSettingsDeduplicateMergeProjectionMode deduplicate_merge_projection_mode;
    extern const MergeTreeSettingsUInt64 delay_merges_after_startup_seconds;
    extern const MergeTreeSettingsBool disable_freeze_partition_for_zero_copy_replication;
    extern const MergeTreeSettingsString disk;
    extern const MergeTreeSettingsBool table_disk;
    extern const MergeTreeSettingsSeconds empty_parts_lifetime;
    extern const MergeTreeSettingsBool enable_mixed_granularity_parts;
    extern const MergeTreeSettingsBool escape_index_filenames;
    extern const MergeTreeSettingsBool fsync_after_insert;
    extern const MergeTreeSettingsBool fsync_part_directory;
    extern const MergeTreeSettingsUInt64 inactive_parts_to_delay_insert;
    extern const MergeTreeSettingsUInt64 inactive_parts_to_throw_insert;
    extern const MergeTreeSettingsUInt64 dead_blobs_to_throw_insert;
    extern const MergeTreeSettingsUInt64 dead_blobs_to_delay_insert;
    extern const MergeTreeSettingsUInt64 index_granularity;
    extern const MergeTreeSettingsUInt64 index_granularity_bytes;
    extern const MergeTreeSettingsSeconds lock_acquire_timeout_for_background_operations;
    extern const MergeTreeSettingsUInt64 max_avg_part_size_for_too_many_parts;
    extern const MergeTreeSettingsUInt64 max_bytes_to_buffer_for_packed_part;
    extern const MergeTreeSettingsUInt64 max_delay_to_insert;
    extern const MergeTreeSettingsUInt64 max_delay_to_mutate_ms;
    extern const MergeTreeSettingsUInt64 max_file_name_length;
    extern const MergeTreeSettingsUInt64 max_parts_in_total;
    extern const MergeTreeSettingsUInt64 max_projections;
    extern const MergeTreeSettingsUInt64 max_table_size_rows;
    extern const MergeTreeSettingsUInt64 max_table_size_bytes_compressed;
    extern const MergeTreeSettingsUInt64 max_table_size_bytes_uncompressed;
    extern const MergeTreeSettingsUInt64 max_suspicious_broken_parts_bytes;
    extern const MergeTreeSettingsUInt64 max_suspicious_broken_parts;
    extern const MergeTreeSettingsUInt64 min_bytes_for_wide_part;
    extern const MergeTreeSettingsUInt64 min_bytes_for_full_part_storage;
    extern const MergeTreeSettingsUInt64 min_bytes_for_full_part_storage_on_object_storage;
    extern const MergeTreeSettingsUInt64 min_rows_for_full_part_storage;
    extern const MergeTreeSettingsUInt32 min_level_for_full_part_storage;
    extern const MergeTreeSettingsUInt64 min_bytes_to_rebalance_partition_over_jbod;
    extern const MergeTreeSettingsUInt64 min_delay_to_insert_ms;
    extern const MergeTreeSettingsUInt64 min_delay_to_mutate_ms;
    extern const MergeTreeSettingsUInt64 min_rows_for_wide_part;
    extern const MergeTreeSettingsUInt64 number_of_mutations_to_delay;
    extern const MergeTreeSettingsUInt64 number_of_mutations_to_throw;
    extern const MergeTreeSettingsSeconds old_parts_lifetime;
    extern const MergeTreeSettingsUInt64 part_moves_between_shards_enable;
    extern const MergeTreeSettingsUInt64 parts_to_delay_insert;
    extern const MergeTreeSettingsUInt64 parts_to_throw_insert;
    extern const MergeTreeSettingsBool compute_exact_num_defaults_for_sparse_columns;
    extern const MergeTreeSettingsFloat ratio_of_defaults_for_sparse_serialization;
    extern const MergeTreeSettingsBool remove_empty_parts;
    extern const MergeTreeSettingsBool remove_rolled_back_parts_immediately;
    extern const MergeTreeSettingsBool replace_long_file_name_to_hash;
    extern const MergeTreeSettingsBool share_nested_offsets;
    extern const MergeTreeSettingsUInt64 simultaneous_parts_removal_limit;
    extern const MergeTreeSettingsUInt64 sleep_before_loading_outdated_parts_ms;
    extern const MergeTreeSettingsString storage_policy;
    extern const MergeTreeSettingsFloat zero_copy_concurrent_part_removal_max_postpone_ratio;
    extern const MergeTreeSettingsUInt64 zero_copy_concurrent_part_removal_max_split_times;
    extern const MergeTreeSettingsBool table_readonly;
    extern const MergeTreeSettingsBool use_primary_key_cache;
    extern const MergeTreeSettingsBool prewarm_primary_key_cache;
    extern const MergeTreeSettingsBool prewarm_statistics_cache;
    extern const MergeTreeSettingsBool prewarm_mark_cache;
    extern const MergeTreeSettingsBool primary_key_lazy_load;
    extern const MergeTreeSettingsBool apply_patches_on_merge;
    extern const MergeTreeSettingsMergeTreePatchPartsVersion patch_parts_version;
    extern const MergeTreeSettingsBool enforce_index_structure_match_on_partition_manipulation;
    extern const MergeTreeSettingsUInt64 min_bytes_to_prewarm_caches;
    extern const MergeTreeSettingsBool enable_block_number_column;
    extern const MergeTreeSettingsBool enable_block_offset_column;
    extern const MergeTreeSettingsMergeTreePartMinMaxIndexColumns part_minmax_index_columns;
    extern const MergeTreeSettingsBool allow_commit_order_projection;
    extern const MergeTreeSettingsBool columns_and_secondary_indices_sizes_lazy_calculation;
    extern const MergeTreeSettingsSeconds refresh_parts_interval;
    extern const MergeTreeSettingsBool leader_election;
    extern const MergeTreeSettingsSeconds leader_election_heartbeat_interval;
    extern const MergeTreeSettingsBool remove_unused_patch_parts;
    extern const MergeTreeSettingsSearchOrphanedPartsDisks search_orphaned_parts_disks;
    extern const MergeTreeSettingsBool allow_part_offset_column_in_projections;
    extern const MergeTreeSettingsUInt64 max_uncompressed_bytes_in_patches;
    extern const MergeTreeSettingsString auto_statistics_types;
    extern const MergeTreeSettingsString default_compression_codec;
    extern const MergeTreeSettingsMergeTreeSerializationInfoVersion serialization_info_version;
    extern const MergeTreeSettingsMergeTreeStringSerializationVersion string_serialization_version;
    extern const MergeTreeSettingsMergeTreeNullableSerializationVersion nullable_serialization_version;
    extern const MergeTreeSettingsMergeTreeMapSerializationVersion map_serialization_version;
    extern const MergeTreeSettingsMergeTreeMapSerializationVersion map_serialization_version_for_zero_level_parts;
    extern const MergeTreeSettingsMergeTreeObjectSerializationVersion object_serialization_version;
    extern const MergeTreeSettingsMergeTreeObjectSharedDataSerializationVersion object_shared_data_serialization_version;
    extern const MergeTreeSettingsMergeTreeObjectSharedDataSerializationVersion object_shared_data_serialization_version_for_small_parts;
    extern const MergeTreeSettingsUInt64 min_bytes_for_object_shared_data_main_serialization_version;
    extern const MergeTreeSettingsBool use_object_shared_data_serialization_version_for_small_parts_on_insert;
    extern const MergeTreeSettingsUInt32 min_level_for_wide_part;
    extern const MergeTreeSettingsBool propagate_types_serialization_versions_to_nested_types;

     /// Cloud only
     extern const MergeTreeSettingsBool cache_populated_by_fetch;
     extern const MergeTreeSettingsString cache_populated_by_fetch_filename_regexp;
     extern const MergeTreeSettingsBool shared_merge_tree_use_blobs_list_for_parts;
}

namespace ServerSetting
{
    extern const ServerSettingsDouble mark_cache_prewarm_ratio;
    extern const ServerSettingsDouble primary_index_cache_prewarm_ratio;
    extern const ServerSettingsDouble statistics_cache_prewarm_ratio;
    extern const ServerSettingsDouble index_mark_cache_prewarm_ratio;
    extern const ServerSettingsDouble vector_similarity_index_cache_prewarm_ratio;
}

namespace FailPoints
{
    extern const char merge_tree_drop_all_data_pause_before_removing_parts[];
    extern const char claim_inject_stale_part_dir[];
    /// Pauses the asynchronous loading of outdated parts right before the next part is taken, so a
    /// test can make the table read-only while the loading is pending and check that it stops.
    extern const char mt_pause_before_loading_outdated_part[];
    /// Pauses every queued load of an outdated part right before it checks whether the background
    /// workers are still enabled, so a test can make the table read-only while several loads are
    /// already queued in the thread pool and check that none of them runs.
    extern const char mt_pause_before_loading_queued_outdated_part[];
    extern const char slowdown_system_parts_enumeration[];
}

namespace ErrorCodes
{
    extern const int NO_SUCH_DATA_PART;
    extern const int DATA_PART_CHANGED_ON_SHARED_STORAGE;
    extern const int NOT_IMPLEMENTED;
    extern const int DIRECTORY_ALREADY_EXISTS;
    extern const int TOO_MANY_UNEXPECTED_DATA_PARTS;
    extern const int DUPLICATE_DATA_PART;
    extern const int NO_SUCH_COLUMN_IN_TABLE;
    extern const int LOGICAL_ERROR;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER;
    extern const int CORRUPTED_DATA;
    extern const int UNKNOWN_FORMAT_VERSION;
    extern const int BACKUP_DAMAGED;
    extern const int BACKUP_VERSION_NOT_SUPPORTED;
    extern const int BAD_TYPE_OF_FIELD;
    extern const int BAD_ARGUMENTS;
    extern const int INVALID_PARTITION_VALUE;
    extern const int METADATA_MISMATCH;
    extern const int PART_IS_TEMPORARILY_LOCKED;
    extern const int TOO_MANY_PARTS;
    extern const int TOO_MANY_BYTES;
    extern const int INCOMPATIBLE_COLUMNS;
    extern const int BAD_TTL_EXPRESSION;
    extern const int INCORRECT_FILE_NAME;
    extern const int BAD_DATA_PART_NAME;
    extern const int READONLY_SETTING;
    extern const int ABORTED;
    extern const int UNKNOWN_DISK;
    extern const int NOT_ENOUGH_SPACE;
    extern const int ALTER_OF_COLUMN_IS_FORBIDDEN;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNIQUE_KEY_DENSE_INDEX_UNREADABLE;
    extern const int ILLEGAL_INDEX;
    extern const int ILLEGAL_STATISTICS;
    extern const int TOO_MANY_SIMULTANEOUS_QUERIES;
    extern const int INCORRECT_QUERY;
    extern const int INVALID_SETTING_VALUE;
    extern const int INVALID_TRANSACTION;
    extern const int CANNOT_RESTORE_TABLE;
    extern const int NOT_INITIALIZED;
    extern const int SERIALIZATION_ERROR;
    extern const int TOO_MANY_MUTATIONS;
    extern const int CANNOT_SCHEDULE_TASK;
    extern const int LIMIT_EXCEEDED;
    extern const int CANNOT_FORGET_PARTITION;
    extern const int DATA_TYPE_CANNOT_BE_USED_IN_KEY;
    extern const int TOO_LARGE_LIGHTWEIGHT_UPDATES;
    extern const int FAULT_INJECTED;
    extern const int TABLE_IS_PERMANENTLY_READ_ONLY;
    extern const int TABLE_IS_READ_ONLY;
    extern const int TABLE_SIZE_LIMIT_EXCEEDED;
    extern const int ILLEGAL_PROJECTION;
    extern const int CANNOT_WRITE_TO_FILE_DESCRIPTOR;
    extern const int CANNOT_READ_FROM_FILE_DESCRIPTOR;
    extern const int INFINITE_LOOP;
    extern const int CANNOT_UPDATE_COLUMN;
}

namespace FailPoints
{
    /// Throws once from the background data-parts refresh of a read-only table to emulate a
    /// transient error (e.g. temporary disk unavailability). Used to test that the refresh task
    /// reschedules itself after such an error instead of stopping permanently.
    extern const char merge_tree_refresh_parts_throw_once[];
    /// Throws once in the refresh of a read-only table after a new part is added to the commit transaction.
    extern const char merge_tree_refresh_parts_commit_throw_once[];
    /// Pauses a commit after the covering parts are durable and before the covered parts get their removal TID.
    extern const char merge_tree_commit_pause_before_removing_covered_parts[];
    extern const char merge_tree_leader_election_stale_lease_detached_ddl[];

    /// Deterministically simulates a leadership lease that goes stale in the MIDDLE of publishing
    /// a batch of parts (`Transaction::renameParts`): the first part is renamed to its persistent
    /// name and the fence rejects the rest, so the undo of the already published renames is
    /// exercised.
    extern const char merge_tree_leader_election_stale_lease_mid_batch_rename[];
    extern const char merge_tree_leader_election_stale_lease_before_commit[];

    /// Deterministically simulates a leadership lease that goes stale in the MIDDLE of removing
    /// a batch of outdated parts from the filesystem: the first part is removed and the per-part
    /// freshness re-check rejects the rest, so they are rolled back to the Outdated state.
    extern const char merge_tree_leader_election_stale_lease_mid_cleanup[];

    extern const char merge_tree_grab_old_parts_skip[];

    /// Deterministically fails `createEmptyPart`, i.e. after a `DROP` / `DETACH` has started
    /// building the empty parts that will cover the dropped ones and before any of them is
    /// published: the command must be rejected with nothing of it left on the shared storage,
    /// neither an empty part nor a copy in `detached/`.
    extern const char merge_tree_create_empty_part_inject_failure[];

    /// Deterministically simulates a leadership lease that goes stale in the MIDDLE of a sequence
    /// of permanent changes to the shared `detached/` namespace (`ATTACH PARTITION`): the first
    /// change succeeds and the next fence rejects the command, so the rollback journal is
    /// exercised.
    extern const char merge_tree_leader_election_stale_lease_mid_detached_mutation[];
    extern const char merge_tree_leader_election_stale_lease_mid_detached_rename[];
    /// Fails the recording of a change of the detached namespace in `DetachedNamespaceRollback` once, like an
    /// allocation that fails while the undo record is prepared. The change itself must not have been made.
    extern const char merge_tree_leader_election_fail_recording_detached_change[];
    /// Throws a retryable error (`MEMORY_LIMIT_EXCEEDED`) while loading every outdated part in the
    /// background. Used to test that the loading is retried later instead of terminating the server.
    extern const char merge_tree_load_outdated_parts_retryable_error[];
    /// Throws `CANNOT_SCHEDULE_TASK` instead of handing an outdated part to the loading thread pool.
    extern const char merge_tree_load_outdated_parts_schedule_error[];
    /// Pauses every worker that loads an outdated part in the background until the failpoint is disabled.
    /// Used to cancel the loading (e.g. with `DETACH TABLE`) while the workers are in flight.
    extern const char merge_tree_load_outdated_parts_pause[];
    /// Throws a `CANNOT_WRITE_TO_FILE_DESCRIPTOR` error with `ENOSPC` while loading a part restored from a backup,
    /// after its files have been read. Used to test that a failure of the destination is not reported as a damaged backup.
    extern const char restore_part_inject_no_space_error[];
    /// Throws an I/O error (EIO) once while loading the metadata of a part.
    extern const char merge_tree_load_part_io_error[];
    /// Pauses `setPropertiesAndResetSerializationHints` between the metadata publish and the hints swap,
    /// while `parts_lock` is held.
    extern const char mt_alter_pause_after_metadata_publish[];
}

namespace ErrorCodes
{
    extern const int MEMORY_LIMIT_EXCEEDED;
}

static String getPartNameFromAST(const ASTPtr & partition)
{
    const auto * literal = partition->as<ASTLiteral>();
    if (!literal)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a string literal for part name, got: {}", partition->formatForErrorMessage());
    return literal->value.safeGet<String>();
}

void checkSuspiciousIndices(const ASTFunction * index_function)
{
    std::unordered_set<UInt64> unique_index_expression_hashes;
    for (const auto & child : index_function->arguments->children)
    {
        const IASTHash hash = child->getTreeHash(/*ignore_aliases=*/ true);
        const auto & first_half_of_hash = hash.low64;

        if (!unique_index_expression_hashes.emplace(first_half_of_hash).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Primary key or secondary index contains a duplicate expression. To suppress this exception, rerun the command with setting 'allow_suspicious_indices = 1'");
    }
}

static void checkSampleExpression(const StorageInMemoryMetadata & metadata, bool allow_sampling_expression_not_in_primary_key, bool check_sample_column_is_correct)
{
    if (metadata.sampling_key.column_names.empty())
        throw Exception(ErrorCodes::INCORRECT_QUERY, "There are no columns in sampling expression");

    const auto & pk_sample_block = metadata.getPrimaryKey().sample_block;
    if (!pk_sample_block.has(metadata.sampling_key.column_names[0]) && !allow_sampling_expression_not_in_primary_key)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Sampling expression must be present in the primary key");

    if (!check_sample_column_is_correct)
        return;

    const auto & sampling_key = metadata.getSamplingKey();
    DataTypePtr sampling_column_type = sampling_key.data_types[0];

    bool is_correct_sample_condition = false;
    if (sampling_key.data_types.size() == 1)
    {
        if (typeid_cast<const DataTypeUInt64 *>(sampling_column_type.get()))
            is_correct_sample_condition = true;
        else if (typeid_cast<const DataTypeUInt32 *>(sampling_column_type.get()))
            is_correct_sample_condition = true;
        else if (typeid_cast<const DataTypeUInt16 *>(sampling_column_type.get()))
            is_correct_sample_condition = true;
        else if (typeid_cast<const DataTypeUInt8 *>(sampling_column_type.get()))
            is_correct_sample_condition = true;
    }

    if (!is_correct_sample_condition)
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER,
            "Invalid sampling column type in storage parameters: {}. Must be one unsigned integer type",
            sampling_column_type->getName());
}

static bool hasColumnsWithDynamicSubcolumns(const Block & block)
{
    for (const auto & column : block.getColumnsWithTypeAndName())
    {
        if (column.type->hasDynamicSubcolumns())
            return true;
    }

    return false;
}

static bool isLossyStream(const ISerialization::SubstreamPath & substream_path, const ColumnDescription & column)
{
    if (!ISerialization::isSpecialCompressionAllowed(substream_path))
        return false;
    auto codec = getSubstreamCodecDescription(substream_path, column);
    return codec && CompressionCodecFactory::instance().get(codec, substream_path.back().data.type.get())->isLossyCompression();
}

/// A textual signature of the `Quantized(...)` codec of a column, or an empty string if the column has no such codec.
/// Two columns with the same signature write the same companion codes stream.
static String getQuantizedCodecSignature(const ASTPtr & codec)
{
    const auto params = tryExtractQuantizedCodecParams(codec);
    if (!params)
        return {};
    return fmt::format("{}:{}:{}:{}", params->method, params->dimensions, params->bits, params->m);
}

/// The dictionary stream of `LowCardinality` also stores its version and sizes, which a lossy codec would corrupt.
void MergeTreeData::checkLossyCodecOnLowCardinality(const ColumnsDescription & columns)
{
    for (const auto & column : columns)
    {
        if ((!column.codec && column.subcolumn_codecs.empty()) || !columns.hasPhysical(column.name))
            continue;

        bool is_lossy = false;
        ISerialization::StreamCallback callback = [&](const auto & substream_path)
        {
            if (!is_lossy && ISerialization::isLowCardinalityDictionarySubcolumn(substream_path))
                is_lossy = isLossyStream(substream_path, column);
        };
        column.type->getDefaultSerialization()->enumerateStreams(callback, column.type);

        if (is_lossy)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Column {} contains a LowCardinality type, so it cannot be compressed with a lossy codec", backQuoteIfNeed(column.name));
    }
}

void MergeTreeData::checkVectorSimilarityIndexIsAllowed(const MergingParams & merging_params, const MergeTreeSettings & settings)
{
    /// Vector similarity indexes must only be created on ordinary merge tree tables unless the user gives permission via a setting
    if (merging_params.mode != MergingParams::Ordinary && !settings[MergeTreeSetting::allow_vector_similarity_index_in_specialized_merge_tree])
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Vector similarity indexes are not supported for {}MergeTree, because SELECT ... FINAL may return wrong results with them. "
            "Set MergeTree setting 'allow_vector_similarity_index_in_specialized_merge_tree' = 1 to create them anyway",
            merging_params.getModeName());
}

namespace
{

struct TableDiskRoot
{
    DiskRoot disk_root;
    String disk_name;
    const MergeTreeData * owner;
};

std::mutex table_disk_roots_mutex;
[[clang::no_destroy]] std::vector<TableDiskRoot> table_disk_roots TSA_GUARDED_BY(table_disk_roots_mutex);

/// Whether one path is equal to the other one or contains it, compared by path components.
bool pathsOverlap(const fs::path & lhs, const fs::path & rhs)
{
    auto [lhs_it, rhs_it] = std::mismatch(lhs.begin(), lhs.end(), rhs.begin(), rhs.end());
    return lhs_it == lhs.end() || rhs_it == rhs.end();
}

}

void MergeTreeData::acquireTableDiskRoots()
{
    std::vector<TableDiskRoot> roots;
    for (const auto & disk : getDisks())
    {
        if (disk->isReadOnly() || disk->isWriteOnce())
            continue;

        if (auto disk_root = getDiskRoot(disk))
            roots.push_back({std::move(*disk_root), disk->getName(), this});
    }

    std::lock_guard lock(table_disk_roots_mutex);
    for (const auto & root : roots)
    {
        for (const auto & owned : table_disk_roots)
        {
            if (owned.disk_root.filesystem != root.disk_root.filesystem || !pathsOverlap(owned.disk_root.path, root.disk_root.path))
                continue;

            String remedy;
            if (owned.owner->is_dropped)
                remedy = "It is dropped and keeps its data until the drop finishes, retry after that (`DROP TABLE ... SYNC` waits for the drop)";
            else if (owned.owner->is_detached)
                remedy = "It is detached and its detached instance is still alive, retry after it is released (in an `Atomic` database `DETACH TABLE ... SYNC` waits for that)";
            else
                remedy = "A writable disk with `table_disk = true` can hold the data of only one table, use a read-only disk for the other tables";

            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Table {} cannot store its data at '{}' on disk {}: table {} already stores its data at '{}' on disk {} on the same storage. {}",
                getStorageID().getNameForLogs(), root.disk_root.path, backQuote(root.disk_name),
                owned.owner->getStorageID().getNameForLogs(), owned.disk_root.path, backQuote(owned.disk_name), remedy);
        }
    }
    table_disk_roots.insert(table_disk_roots.end(), roots.begin(), roots.end());
}

void MergeTreeData::releaseTableDiskRoots()
{
    std::lock_guard lock(table_disk_roots_mutex);
    std::erase_if(table_disk_roots, [this](const TableDiskRoot & root) { return root.owner == this; });
}

void MergeTreeData::initializeDirectoriesAndFormatVersion(const std::string & relative_data_path_, bool attach, const std::string & date_column_name, bool need_create_directories)
{
    auto settings = getSettings();
    if ((*settings)[MergeTreeSetting::table_disk])
    {
        LOG_TRACE(log, "Table is located directly on disk (without database layer)");
        acquireTableDiskRoots();
    }
    else
    {
        relative_data_path = relative_data_path_;
        if (relative_data_path.empty())
            throw Exception(ErrorCodes::INCORRECT_FILE_NAME, "MergeTree storages require data path");
    }

    MergeTreeDataFormatVersion min_format_version(0);
    if (date_column_name.empty())
        min_format_version = MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING;

    const auto format_version_path = fs::path(relative_data_path) / MergeTreeData::FORMAT_VERSION_FILE_NAME;
    std::optional<UInt32> read_format_version;

    for (const auto & disk : getDisks())
    {
        if (disk->isBroken())
            continue;

        if (need_create_directories && !disk->isReadOnly())
        {
            disk->createDirectories(relative_data_path);
            disk->createDirectories(pathToGenericString(fs::path(relative_data_path) / DETACHED_DIR_NAME));
        }

        if (auto buf = disk->readFileIfExists(pathToGenericString(format_version_path), getReadSettings()))
        {
            UInt32 current_format_version{0};
            readIntText(current_format_version, *buf);
            if (!buf->eof())
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Bad version file: {}", fullPath(disk, pathToGenericString(format_version_path)));

            if (!read_format_version.has_value())
                read_format_version = current_format_version;
            else if (*read_format_version != current_format_version)
                throw Exception(ErrorCodes::CORRUPTED_DATA,
                                "Version file on {} contains version {} expected version is {}.",
                                fullPath(disk, pathToGenericString(format_version_path)), current_format_version, *read_format_version);
        }
    }

    /// When data path or file not exists, ignore the format_version check
    if (!attach || !read_format_version)
    {
        format_version = min_format_version;

        /// Try to write to first non-readonly disk
        for (const auto & disk : getStoragePolicy()->getDisks())
        {
            if (disk->isBroken())
               continue;

            /// Write once disk is almost the same as read-only for MergeTree,
            /// since it does not support move, that is required for any
            /// operation over MergeTree, so avoid writing format_version.txt
            /// into it as well, to avoid leaving it after DROP.
            if (!disk->isReadOnly() && !disk->isWriteOnce())
            {
                auto buf = disk->writeFile(pathToGenericString(format_version_path), 16, WriteMode::Rewrite, getContext()->getWriteSettings());
                writeIntText(format_version.toUnderType(), *buf);
                buf->finalize();
                if (getContext()->getSettingsRef()[Setting::fsync_metadata])
                    buf->sync();
            }

            break;
        }
    }
    else
    {
        format_version = *read_format_version;
    }

    if (format_version < min_format_version)
    {
        if (min_format_version == MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING.toUnderType())
            throw Exception(ErrorCodes::METADATA_MISMATCH, "MergeTree data format version on disk doesn't support custom partitioning");
    }
}

namespace
{

/// The parts locks of any table this thread holds, counted by `PartsLockHoldCount`.
thread_local size_t parts_locks_held = 0;

}

bool partsLockHeldByCurrentThread()
{
    return parts_locks_held > 0;
}

PartsLockHoldCount::PartsLockHoldCount() : held(true)
{
    ++parts_locks_held;
}

PartsLockHoldCount & PartsLockHoldCount::operator=(PartsLockHoldCount && other) noexcept
{
    release();
    held = std::exchange(other.held, false);
    return *this;
}

void PartsLockHoldCount::release() noexcept
{
    if (!std::exchange(held, false))
        return;
    chassert(parts_locks_held > 0, "a parts lock is released on a thread that did not take it");
    --parts_locks_held;
}

DataPartsLock::DataPartsLock(SharedMutex & data_parts_mutex_, const MergeTreeData * data_)
    : wait_watch(Stopwatch(CLOCK_MONOTONIC))
    , lock(data_parts_mutex_)
    , lock_watch(Stopwatch(CLOCK_MONOTONIC))
    , data(data_)
{
    ProfileEvents::increment(ProfileEvents::PartsLockWaitMicroseconds, wait_watch->elapsedMicroseconds());
    ProfileEvents::increment(ProfileEvents::PartsLocks);
}

DataPartsLock::~DataPartsLock()
{
    if (data)
    {
        data->shared_parts_list.reset();
        data->shared_ranges_in_parts.reset();
    }
    if (lock_watch.has_value())
        ProfileEvents::increment(ProfileEvents::PartsLockHoldMicroseconds, lock_watch->elapsedMicroseconds());
}

DataPartsSharedLock::DataPartsSharedLock(DB::SharedMutex & data_parts_mutex_)
    : wait_watch(Stopwatch(CLOCK_MONOTONIC))
    , lock(data_parts_mutex_)
    , lock_watch(Stopwatch(CLOCK_MONOTONIC))
{
    ProfileEvents::increment(ProfileEvents::SharedPartsLockWaitMicroseconds, wait_watch->elapsedMicroseconds());
    ProfileEvents::increment(ProfileEvents::SharedPartsLocks);
}

void DataPartsSharedLock::unlock()
{
    lock.unlock();
    hold_count.release();
}

DataPartsSharedLock::~DataPartsSharedLock()
{
    if (lock_watch.has_value())
        ProfileEvents::increment(ProfileEvents::SharedPartsLockHoldMicroseconds, lock_watch->elapsedMicroseconds());
}

static Int64 extractVersion(const auto & versions, const String & partition_id, Int64 default_value)
{
    if (!versions)
        return default_value;

    auto it = versions->find(partition_id);
    if (it == versions->end())
        return default_value;

    return it->second;
}

Int64 MergeTreeData::IMutationsSnapshot::getMinPartDataVersionForPartition(const Params & params, const String & partition_id)
{
    return extractVersion(params.min_part_data_versions, partition_id, std::numeric_limits<Int64>::min());
}

Int64 MergeTreeData::IMutationsSnapshot::getMaxMutationVersionForPartition(const Params & params, const String & partition_id)
{
    return extractVersion(params.max_mutation_versions, partition_id, std::numeric_limits<Int64>::max());
}

bool MergeTreeData::IMutationsSnapshot::needIncludeMutationToSnapshot(const Params & params, const MutationCommands & commands)
{
    for (const auto & command : commands)
    {
        if (params.need_data_mutations && AlterConversions::isSupportedDataMutation(command.type))
            return true;

        if (params.need_alter_mutations && AlterConversions::isSupportedAlterMutation(command.type))
            return true;

        /// Metadata mutations must be included into the snapshot regardless of the parameters.
        if (AlterConversions::isSupportedMetadataMutation(command.type))
            return true;
    }

    return false;
}

MergeTreeData::MutationsSnapshotBase::MutationsSnapshotBase(Params params_, MutationCounters counters_, DataPartsVector patches_)
    : params(std::move(params_))
    , counters(std::move(counters_))
    , patches_by_partition(getPatchPartsByPartition(patches_, params.max_mutation_versions))
{
}

void MergeTreeData::MutationsSnapshotBase::addPatches(DataPartsVector patches_)
{
    if (patches_.empty())
        return;

    patches_by_partition = getPatchPartsByPartition(patches_, params.max_mutation_versions);
    params.need_patch_parts = true;
}

bool MergeTreeData::MutationsSnapshotBase::hasLightweightDeletedMask() const
{
    if (params.has_lightweight_delete_parts)
        return true;

    return std::ranges::any_of(patches_by_partition, [](const auto & partition)
    {
        return std::ranges::any_of(partition.second, [](const auto & patch)
        {
            return patch->hasLightweightDelete();
        });
    });
}

NameSet MergeTreeData::MutationsSnapshotBase::getColumnsUpdatedInPatches() const
{
    if (!params.need_patch_parts)
        return {};

    NameSet res;
    for (const auto & [_, patches] : patches_by_partition)
    {
        for (const auto & patch : patches)
        {
            const auto & columns = patch->getColumns();
            auto sorting_key_columns = getSortingKeyColumnsInPatch(patch->getMetadataSnapshot());

            for (const auto & column : columns)
            {
                if (!isPatchPartSystemColumn(column.name) && !sorting_key_columns.contains(column.name))
                    res.insert(column.name);
            }
        }
    }
    return res;
}

void MergeTreeData::MutationsSnapshotBase::addSupportedCommands(const MutationCommands & commands, UInt64 mutation_version, MutationCommands & result_commands) const
{
    for (const auto & command : commands | std::views::reverse)
    {
        bool is_supported = AlterConversions::isSupportedMetadataMutation(command.type)
            || (params.need_data_mutations && AlterConversions::isSupportedDataMutation(command.type))
            || (params.need_alter_mutations && AlterConversions::isSupportedAlterMutation(command.type));

        if (is_supported)
        {
            auto & result_command = result_commands.emplace_back(command);
            result_command.mutation_version = mutation_version;
        }
    }
}

void MergeTreeData::MutationsSnapshotBase::filterCommandsOutsidePartition(MutationCommands & commands, const String & partition_id) const
{
    std::erase_if(commands, [&](const MutationCommand & command)
    {
        if (!command.has_partition)
            return false;

        /// A scoped command whose partitions are not resolved is applied to no partition at all: not
        /// applying it only defers its effect until the mutation materializes, while applying it to a
        /// partition it does not name answers wrong values and can persist them.
        return !command.partition_ids || !command.partition_ids->contains(partition_id);
    });
}

void MergeTreeData::resolvePartitionIdsOfScopedCommands(MutationCommands & commands, ContextPtr local_context, bool only_pinned) const
{
    auto is_pinned = [](const IAST * partition_ast)
    {
        const auto * partition = partition_ast->as<ASTPartition>();
        return partition && partition->id;
    };

    auto make_partition_id_ast = [](const String & partition_id)
    {
        auto partition = make_intrusive<ASTPartition>();
        partition->setPartitionID(make_intrusive<ASTLiteral>(partition_id));
        return partition;
    };

    for (auto & command : commands)
    {
        if (!command.has_partition || command.partition_ids)
            continue;

        auto command_ast = command.ast();
        if (!command_ast)
            continue;

        if (only_pinned)
        {
            bool all_pinned = true;
            if (const auto * partitions = command_ast->partitions)
            {
                for (const auto & partition : partitions->children)
                    all_pinned = all_pinned && is_pinned(partition.get());
            }
            else if (const auto * partition = command_ast->partition)
            {
                all_pinned = is_pinned(partition);
            }

            /// An entry written by an older version may still carry a partition expression. It is not
            /// evaluated here: this runs while the table is being loaded (the expression may contain a
            /// subquery over the very table, which is not in the catalog yet) or while the mutations of a
            /// replicated table are updated. Such a command stays unresolved and is not applied on the fly;
            /// its partitions are evaluated when the mutation materializes, as before.
            if (!all_pinned)
                continue;
        }

        /// Resolved before the AST is opened for editing, so that an expression which cannot be
        /// resolved throws with the command left untouched.
        std::vector<String> resolved;
        if (const auto * partitions = command_ast->partitions)
        {
            for (const auto & partition : partitions->children)
                resolved.push_back(getPartitionIDFromQuery(partition, local_context, nullptr));
        }
        else if (const auto * partition = command_ast->partition)
        {
            resolved.push_back(getPartitionIDFromQuery(ASTPtr(partition->clone()), local_context, nullptr));
        }

        /// Every partition expression is replaced with the `ID '...'` it resolves to, so the command
        /// text that is persisted - in `mutation_*.txt` or in the `/mutations` znode - names exactly the
        /// partitions resolved here. Whatever parses it again later (loading the entry after a restart,
        /// another replica, the rewrites of `AlterConversions`) gets the same partitions back without
        /// evaluating any user SQL.
        auto handle = command.mutateAst();
        if (auto * partitions = handle->partitions)
        {
            chassert(partitions->children.size() == resolved.size());
            for (size_t i = 0; i < resolved.size(); ++i)
                partitions->children[i] = make_partition_id_ast(resolved[i]);
        }
        else if (const auto * partition = handle->partition)
        {
            chassert(resolved.size() == 1);
            for (auto & child : handle->children)
            {
                if (child.get() == partition)
                {
                    child = make_partition_id_ast(resolved.front());
                    handle->partition = child.get();
                    break;
                }
            }
        }

        NameSet partition_ids(resolved.begin(), resolved.end());
        handle.commit();
        command.partition_ids = std::move(partition_ids);
    }
}

void MergeTreeData::MutationsSnapshotBase::addColumnsChangedOnFly(const MutationCommands & commands, NameSet & result) const
{
    for (const auto & command : commands)
    {
        bool is_applied = (params.need_data_mutations && AlterConversions::isSupportedDataMutation(command.type))
            || (params.need_alter_mutations && AlterConversions::isSupportedAlterMutation(command.type));

        if (is_applied)
            AlterConversions::addUpdatedColumns(command, result);
        /// Metadata mutations are always applied on read, and the reader returns defaults for a dropped column.
        else if (command.type == MutationCommand::DROP_COLUMN)
            result.insert(command.column_name);
    }
}

PatchParts MergeTreeData::MutationsSnapshotBase::getPatchesForPart(const DataPartPtr & part) const
{
    if (!params.need_patch_parts)
        return {};

    auto in_partition = patches_by_partition.find(part->info.getPartitionId());
    if (in_partition == patches_by_partition.end())
        return {};

    PatchParts res;
    for (const auto & patch_part : in_partition->second)
    {
        auto patch_infos = DB::getPatchesForPart(part->info, patch_part);
        std::move(patch_infos.begin(), patch_infos.end(), std::back_inserter(res));
    }
    return res;
}

MergeTreeData::MergeTreeData(
    const StorageID & table_id_,
    StorageInMemoryMetadata metadata_,
    ContextMutablePtr context_,
    const String & date_column_name,
    const MergingParams & merging_params_,
    std::unique_ptr<MergeTreeSettings> storage_settings_,
    bool require_part_metadata_,
    LoadingStrictnessLevel mode,
    BrokenPartCallback broken_part_callback_)
    : WithMutableContext(context_->getGlobalContext())
    , IStorage(table_id_)
    , format_version(date_column_name.empty() ? MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING : MERGE_TREE_DATA_OLD_FORMAT_VERSION)
    , merging_params(merging_params_)
    , require_part_metadata(require_part_metadata_)
    , shared_part_columns_metric_handle(CurrentMetrics::ColumnsDescriptionsCacheSize)
    , broken_part_callback(broken_part_callback_)
    , log(table_id_.getNameForLogs())
    , storage_settings(std::move(storage_settings_))
    , pinned_part_uuids(std::make_shared<PinnedPartUUIDs>())
    , data_parts_by_info(data_parts_indexes.get<TagByInfo>())
    , data_parts_by_state_and_info(data_parts_indexes.get<TagByStateAndInfo>())
    , parts_mover(this)
    , background_operations_assignee(*this, table_id_, BackgroundJobsAssignee::Type::DataProcessing, getContext())
    , background_moves_assignee(*this, table_id_, BackgroundJobsAssignee::Type::Moving, getContext())
    , background_streaming_assignee(*this, table_id_, BackgroundJobsAssignee::Type::Streaming, getContext())
{
    metadata_.setVirtuals(createVirtuals(
        metadata_.hasPartitionKey() ? &metadata_.partition_key : nullptr, metadata_.columns, getContext()));
    context_->getGlobalContext()->initializeBackgroundExecutorsIfNeeded();

    const auto settings = getSettings();

    bool sanity_checks = isFreshDefinition(mode);

    allow_nullable_key = !sanity_checks || (*settings)[MergeTreeSetting::allow_nullable_key];

    merges_can_be_delayed_after_startup = isLoadingFromExistingMetadata(mode)
        && getContext()->getApplicationType() == Context::ApplicationType::SERVER;

    try
    {
        settings->sanityCheck(
            getContext()->getMergeMutateExecutor()->getMaxTasksCount(),
            getContext()->wasBackgroundPoolAutoLowered());
    }
    catch (...)
    {
        if (sanity_checks)
        {
            throw;
        }
        LOG_WARNING(log, "Table settings did not pass the sanity check: {}. Since this is a stored definition (e.g. ATTACH or RESTORE), the table is loaded anyway. Fix the settings with ALTER TABLE ... MODIFY SETTING.", getCurrentExceptionMessage(false));
    }

    DatabaseBackup::checkStoragePolicyOwner(*getStoragePolicy(), table_id_);

    if (!date_column_name.empty())
    {
        try
        {
            checkPartitionKeyAndInitMinMax(metadata_);
            setProperties(metadata_, metadata_, !sanity_checks);
            if (minmax_idx_date_column_pos == -1)
                throw Exception(ErrorCodes::BAD_TYPE_OF_FIELD, "Could not find Date column");
        }
        catch (Exception & e)
        {
            /// Better error message.
            e.addMessage("(while initializing MergeTree partition key from date column " + backQuote(date_column_name) + ")");
            throw;
        }
    }
    else
    {
        is_custom_partitioned = true;
        checkPartitionKeyAndInitMinMax(metadata_);
    }
    setProperties(metadata_, metadata_, !sanity_checks);

    /// NOTE: using the same columns list as is read when performing actual merges.
    merging_params.check(*settings, metadata_, sanity_checks);

    if (metadata_.sampling_key.definition_ast != nullptr)
    {
        /// This is for backward compatibility.
        checkSampleExpression(metadata_, !sanity_checks || (*settings)[MergeTreeSetting::compatibility_allow_sampling_expression_not_in_primary_key],
                              (*settings)[MergeTreeSetting::check_sample_column_is_correct] && sanity_checks);
    }

    checkColumnFilenamesForCollision(metadata_.getColumns(), *settings, sanity_checks);
    checkTTLExpressions(metadata_, metadata_);

    /// UNIQUE KEY — sidecar lifecycle helper. Constructed unconditionally;
    /// methods are no-ops on non-UK tables (one pointer + one ctor call cost).
    unique_key_dense_index_ops = std::make_unique<UniqueKeyDenseIndexOps>(*this);

    /// Here and not on first use: `setProperties` above published the metadata, so the answer is
    /// settled from this point on, and every caller of `uniqueKeyTxnManager()` already sits behind
    /// `hasUniqueKey()`. Left null otherwise, which is what that accessor asserts on.
    if (metadata_.hasUniqueKey())
    {
        /// The bitmap cache is co-owned with the Context, which outlives the table, so it cannot
        /// dangle; null when caching is off, which the store tolerates.
        DeleteBitmapCachePtr bitmap_cache;
        if (auto ctx = getContext())
            bitmap_cache = ctx->getDeleteBitmapCache();

        unique_key_txn_manager = std::make_unique<UniqueKeyTxnManager>(
            *this, std::make_shared<DeleteBitmapStore>(*this, std::move(bitmap_cache)));
    }

    String reason;
    if (!canUsePolymorphicParts(*settings, reason) && !reason.empty())
        LOG_WARNING(log, "{} Settings 'min_rows_for_wide_part'and 'min_bytes_for_wide_part' will be ignored.", reason);

    common_assignee_trigger = [this] (bool delay) noexcept
    {
        if (delay)
            background_operations_assignee.postpone();
        else
            background_operations_assignee.trigger();
    };

    moves_assignee_trigger = [this] (bool delay) noexcept
    {
        if (delay)
            background_moves_assignee.postpone();
        else
            background_moves_assignee.trigger();
    };
}

VirtualColumnsDescription MergeTreeData::createVirtuals(
    const KeyDescription * partition_key, const KeyDescription * produced_partition_key)
{
    VirtualColumnsDescription desc;

    desc.addEphemeral("_part", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Name of part", VirtualsMaterializationPlace::Reader);
    desc.addEphemeral("_part_index", make_intrusive<DataTypeUInt64>(), "Sequential index of the part in the query result", VirtualsMaterializationPlace::Reader, /*deterministic=*/ false);
    desc.addEphemeral("_part_starting_offset", make_intrusive<DataTypeUInt64>(), "Cumulative starting row of the part in the query result", VirtualsMaterializationPlace::Reader, /*deterministic=*/ false);
    desc.addEphemeral("_part_uuid", make_intrusive<DataTypeUUID>(), "Unique part identifier (if enabled MergeTree setting assign_part_uuids)", VirtualsMaterializationPlace::Reader);
    desc.addEphemeral(PartitionIdColumn::name, PartitionIdColumn::type, "Name of partition", VirtualsMaterializationPlace::Reader);
    desc.addEphemeral("_sample_factor", make_intrusive<DataTypeFloat64>(), "Sample factor (from the query)", VirtualsMaterializationPlace::Reader, /*deterministic=*/ false);
    desc.addEphemeral("_part_offset", make_intrusive<DataTypeUInt64>(), "Number of row in the part", VirtualsMaterializationPlace::Reader);
    desc.addEphemeral("_part_granule_offset", make_intrusive<DataTypeUInt64>(), "Number of granule in the part", VirtualsMaterializationPlace::Reader);
    desc.addEphemeral(PartDataVersionColumn::name, PartDataVersionColumn::type, "Data version of part (either min block number or mutation version)", VirtualsMaterializationPlace::Reader);
    desc.addEphemeral("_disk_name", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Disk name", VirtualsMaterializationPlace::Reader, /*deterministic=*/ false);
    desc.addEphemeral("_distance", make_intrusive<DataTypeFloat32>(), "Pre-computed distance for vector search queries", VirtualsMaterializationPlace::Reader);
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Reader, /*deterministic=*/ false);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Reader, /*deterministic=*/ false);

    if (partition_key && partition_key->sample_block.columns() > 0)
        desc.addEphemeral(
            PartitionValueColumn::name,
            PartitionValueColumn::type(*partition_key, produced_partition_key ? *produced_partition_key : *partition_key),
            "Value (a tuple) of a PARTITION BY expression",
            VirtualsMaterializationPlace::Reader);

    desc.addPersistent(RowExistsColumn::name, RowExistsColumn::type, nullptr, "Persisted mask created by lightweight delete that show whether row exists or is deleted");
    desc.addPersistent(BlockNumberColumn::name, BlockNumberColumn::type, BlockNumberColumn::codec, "Persisted original number of block that was assigned at insert");
    desc.addPersistent(BlockOffsetColumn::name, BlockOffsetColumn::type, BlockOffsetColumn::codec, "Persisted original number of row in block that was assigned at insert");

    return desc;
}

VirtualColumnsDescription MergeTreeData::createVirtuals(
    const KeyDescription * partition_key, const ColumnsDescription & columns, const ContextPtr & local_context)
{
    if (!partition_key)
        return createVirtuals(nullptr);

    const auto produced_partition_key
        = MergeTreePartition::adjustPartitionKey(*partition_key, columns, createVirtuals(nullptr), local_context);
    return createVirtuals(partition_key, &produced_partition_key);
}

StoragePolicyPtr MergeTreeData::getStoragePolicy() const
{
    auto settings = getSettings();
    const auto & context = getContext();

    StoragePolicyPtr storage_policy;

    if ((*settings)[MergeTreeSetting::disk].changed)
        storage_policy = context->getStoragePolicyFromDisk((*settings)[MergeTreeSetting::disk]);
    else
        storage_policy = context->getStoragePolicy((*settings)[MergeTreeSetting::storage_policy]);

    return storage_policy;
}

std::map<std::string, DiskPtr> MergeTreeData::getDistinctDisksForParts(const DataPartsVector & parts_list) const
{
    if (parts_list.empty())
        return {};

    std::map<std::string, DiskPtr> results;
    auto storage_policy = getStoragePolicy();

    for (const auto & part : parts_list)
    {
        auto disk_name = part->getDataPartStorage().getDiskName();
        DiskPtr disk = storage_policy->tryGetDiskByName(disk_name);
        if (disk == nullptr)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Couldn't find disk '{}' for part {}",
                            disk_name, part->name);

        results.try_emplace(disk_name, disk);
    }

    return results;
}

ConditionSelectivityEstimatorPtr MergeTreeData::getConditionSelectivityEstimator(
    const RangesInDataParts & parts, const Names & required_columns, ContextPtr local_context) const
{
    if (!local_context->getSettingsRef()[Setting::use_statistics])
        return nullptr;

    if (parts.empty())
        return {};

    /// The statistics are cached per part and column, and a query merges the statistics of its parts
    /// on the fly, which is cheap. So a query over the parts left after partition and primary-key
    /// pruning costs the same as a query over the whole table, and the statistics of a part are read
    /// from disk once, by the first query that needs them.
    auto statistics_cache = getContext()->getStatisticsCache();
    NameSet required_columns_set(required_columns.begin(), required_columns.end());

    /// The statistics are loaded in parallel, and merged in the order of parts, so that the estimator does not depend on the scheduling.
    /// The statistics of a part are released right after merging, so only the statistics of one batch of parts are held at once.
    std::vector<ColumnsStatistics> parts_statistics(parts.size());
    ConditionSelectivityEstimatorBuilder estimator_builder(local_context);
    loadStatisticsOfPartsInParallel(
        parts.size(),
        local_context->getSettingsRef()[Setting::max_threads],
        [&](size_t part_index)
        {
            auto statistics = parts[part_index].data_part->tryLoadStatisticsFromCache(required_columns_set, statistics_cache.get());
            if (!statistics)
                return false;
            ProfileEvents::increment(ProfileEvents::LoadedStatistics);
            parts_statistics[part_index] = std::move(*statistics);
            return true;
        },
        [&](size_t part_index)
        {
            ProfileEvents::increment(ProfileEvents::LoadedStatistics);
            parts_statistics[part_index] = parts[part_index].data_part->loadStatistics(required_columns_set, statistics_cache.get());
        },
        [&](size_t part_index)
        {
            estimator_builder.incrementRowCount(parts[part_index].data_part->rows_count);
            for (const auto & [column_name, stat] : parts_statistics[part_index])
                estimator_builder.addStatistics(column_name, stat);
            parts_statistics[part_index] = {};
        });

    return estimator_builder.getEstimator();
}

void MergeTreeData::loadStatisticsOfPartsInParallel(
    size_t num_parts,
    size_t max_threads,
    const std::function<bool(size_t)> & try_load_part_from_memory,
    const std::function<void(size_t)> & load_part,
    const std::function<void(size_t)> & consume_part)
{
    if (max_threads <= 1)
    {
        for (size_t part_index = 0; part_index < num_parts; ++part_index)
        {
            load_part(part_index);
            consume_part(part_index);
        }
        return;
    }

    /// The parts are processed in windows of consecutive parts, and every window is consumed before the next one is
    /// loaded, so that the loaded statistics of at most `window_size` parts are held at once, whether they were in
    /// memory or not. They may be large, they are not freed by the eviction from the statistics cache while held,
    /// and they are loaded without accounting in the memory tracker of the query.
    const size_t window_size = std::min(num_parts, max_threads * 4);

    /// The parts of the current window that are not in memory, and their exceptions, by the position in `parts_to_load`.
    std::vector<size_t> parts_to_load;
    parts_to_load.reserve(window_size);
    std::vector<std::exception_ptr> exceptions(window_size);
    std::atomic<size_t> next_index = 0;
    std::atomic<bool> has_exception = false;

    /// Created on the first window with more than one part to load, so a warm query does not use the pool at all.
    /// A pool of its own, like the analysis of indexes in `filterPartsByPrimaryKeyAndSkipIndexes`: the caller
    /// may run in a thread of any shared pool, and waiting there for the jobs of the same pool could deadlock.
    /// Declared after the variables above to be destroyed first: its destructor joins the jobs that still use them
    /// when scheduling throws.
    std::optional<ThreadPool> pool;

    /// Loads the parts of `parts_to_load` from `next_index` until all of them are taken.
    /// The parts are taken in their order, so when a part throws, every part before it has been taken and is loaded
    /// to the end: the exception of the first failed part is the same for any scheduling.
    /// The pool is finished once its destructor has started (scheduling has thrown), then the other parts are abandoned.
    auto load_parts = [&]
    {
        while (!has_exception.load(std::memory_order_relaxed) && !(pool && pool->isFinished()))
        {
            const size_t index = next_index.fetch_add(1, std::memory_order_relaxed);
            if (index >= parts_to_load.size())
                break;

            try
            {
                load_part(parts_to_load[index]);
            }
            catch (...)
            {
                exceptions[index] = std::current_exception();
                has_exception.store(true, std::memory_order_relaxed);
            }
        }
    };

    /// The next part to consume.
    size_t consumed_end = 0;

    for (size_t window_begin = 0; window_begin < num_parts;)
    {
        const size_t window_end = std::min(num_parts, window_begin + window_size);

        /// The parts whose statistics are already in memory are loaded in the calling thread in a single pass, without
        /// checking first whether they are in memory: that is only a copy, much cheaper than scheduling a job, and it
        /// does not look up the statistics twice. Such a part is consumed at once if no part before it is left to load.
        parts_to_load.clear();
        for (size_t part_index = window_begin; part_index < window_end; ++part_index)
        {
            if (!try_load_part_from_memory(part_index))
                parts_to_load.push_back(part_index);
            else if (parts_to_load.empty())
            {
                consume_part(part_index);
                consumed_end = part_index + 1;
            }
        }

        next_index.store(0, std::memory_order_relaxed);
        if (parts_to_load.size() == 1)
        {
            load_parts();
        }
        else if (parts_to_load.size() > 1)
        {
            const size_t num_threads = std::min(max_threads, window_size);
            if (!pool)
                pool.emplace(
                    CurrentMetrics::MergeTreeStatisticsLoaderThreads,
                    CurrentMetrics::MergeTreeStatisticsLoaderThreadsActive,
                    CurrentMetrics::MergeTreeStatisticsLoaderThreadsScheduled,
                    num_threads);

            const size_t num_jobs = std::min(num_threads, parts_to_load.size());
            for (size_t job = 0; job < num_jobs; ++job)
            {
                /// A copy of `load_parts`: it is destroyed before `pool`, whose destructor joins the running jobs.
                pool->scheduleOrThrowOnError(
                    attachedJob(ThreadName::MERGETREE_LOAD_STATISTICS, [load_parts]
                    {
                        load_parts();
                    }));
            }

            pool->wait();
        }

        /// Consume the rest of the window in the order of parts, the loaded parts together with the parts in between,
        /// which were loaded from memory.
        for (size_t index = 0; consumed_end < window_end; ++consumed_end)
        {
            if (index < parts_to_load.size() && parts_to_load[index] == consumed_end)
            {
                if (auto & exception = exceptions[index])
                    std::rethrow_exception(exception);
                ++index;
            }

            consume_part(consumed_end);
        }

        window_begin = window_end;
    }
}

void MergeTreeData::addColumnSizesOfParts(
    const DataPartsVector & parts,
    const Names & column_names,
    const ColumnsDescription & table_columns,
    bool with_columns,
    size_t max_threads,
    ColumnSizeByName & result)
{
    std::vector<std::vector<std::pair<String, ColumnSize>>> sizes_of_parts(parts.size());
    loadStatisticsOfPartsInParallel(
        parts.size(),
        max_threads,
        [&](size_t part_index)
        {
            auto sizes = parts[part_index]->getColumnAndSubcolumnSizes(column_names, table_columns, with_columns, /* only_from_memory = */ true);
            if (!sizes)
                return false;
            sizes_of_parts[part_index] = std::move(*sizes);
            return true;
        },
        [&](size_t part_index)
        {
            sizes_of_parts[part_index]
                = *parts[part_index]->getColumnAndSubcolumnSizes(column_names, table_columns, with_columns, /* only_from_memory = */ false);
        },
        [&](size_t part_index)
        {
            /// Moved out, so that the memory of a consumed part is released.
            const auto sizes = std::move(sizes_of_parts[part_index]);
            for (const auto & [name, size] : sizes)
                result[name].add(size);
        });
}

bool MergeTreeData::isInsertOrderSensitive() const
{
    /// These modes resolve rows by insertion order, which parallel sinks do not preserve.
    /// `Replacing` keeps the last inserted row among rows with equal versions too.
    /// A table with a `UNIQUE KEY` resolves a conflict between two rows by the order in which their
    /// blocks are committed (see `unique_key_conflict_action`), so it depends on the input order as well.
    return merging_params.mode == MergingParams::Collapsing
        || merging_params.mode == MergingParams::Coalescing
        || merging_params.mode == MergingParams::Graphite
        || merging_params.mode == MergingParams::Replacing
        || hasUniqueKey();
}

bool MergeTreeData::supportsFinal() const
{
    return merging_params.mode == MergingParams::Collapsing
        || merging_params.mode == MergingParams::Summing
        || merging_params.mode == MergingParams::Aggregating
        || merging_params.mode == MergingParams::Replacing
        || merging_params.mode == MergingParams::Coalescing
        || merging_params.mode == MergingParams::Graphite
        || merging_params.mode == MergingParams::VersionedCollapsing;
}

bool MergeTreeData::supportsSubcolumnOptimizationWithFinal() const
{
    /// Safe only for whole-row-selecting merges: the surviving row's subcolumn equals the subcolumn
    /// of its full row. Value-combining merges recompute column values, breaking that equality.
    switch (merging_params.mode)
    {
        case MergingParams::Replacing:
        case MergingParams::Collapsing:
        case MergingParams::VersionedCollapsing:
            return true;
        default:
            return false;
    }
}

bool MergeTreeData::hasBucketedMapSerialization() const
{
    /// Inserted parts use the zero-level setting, merged parts the other one.
    auto settings = getSettings();
    return (*settings)[MergeTreeSetting::map_serialization_version] == MergeTreeMapSerializationVersion::WITH_BUCKETS
        || (*settings)[MergeTreeSetting::map_serialization_version_for_zero_level_parts] == MergeTreeMapSerializationVersion::WITH_BUCKETS;
}

bool MergeTreeData::producesMergeableState(const ContextPtr & query_context) const
{
    return query_context->canUseParallelReplicasOnInitiator();
}

static void checkKeyExpression(const ExpressionActions & expr, const Block & sample_block, const String & key_name, bool allow_nullable_key)
{
    if (expr.hasArrayJoin())
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "{} key cannot contain array joins", key_name);

    try
    {
        expr.assertDeterministic();
    }
    catch (Exception & e)
    {
        e.addMessage(fmt::format("for {} key", key_name));
        throw;
    }

    for (const ColumnWithTypeAndName & element : sample_block)
    {
        const ColumnPtr & column = element.column;
        /// Name the offending element: a key can be long or an expression, and the message is the only
        /// thing the user has to find which part of it is the problem.
        if (column && (isColumnConst(*column) || column->isDummy()))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "{} key cannot contain constants, but {} is one",
                key_name, backQuote(element.name));

        if (!allow_nullable_key && hasNullable(element.type))
            throw Exception(
                            ErrorCodes::ILLEGAL_COLUMN,
                            "{} key contains nullable column {} of type {}, "
                            "but merge tree setting `allow_nullable_key` is disabled",
                            key_name, backQuote(element.name), element.type->getName());
    }
}

/// A function that opts out of constant folding may do context-dependent work (an access check, a remote
/// call) before it looks at the row count, and the expression here was analyzed with the context of the user
/// running the DDL rather than the storage's, so probing such an expression could answer a different question.
static bool indexExpressionMayBeProbed(const IndexDescription & index)
{
    if (!index.expression)
        return false;

    for (const auto & node : index.expression->getActionsDAG().getNodes())
        if (node.type == ActionsDAG::ActionType::FUNCTION
            && (!node.function_base || !node.function_base->isSuitableForConstantFolding()))
            return false;

    return true;
}

static std::exception_ptr tryEvaluateIndexExpression(const IndexDescription & index)
{
    if (!indexExpressionMayBeProbed(index))
        return {};

    try
    {
        Block header;
        for (const auto & column : index.expression->getRequiredColumnsWithTypes())
            header.insert({column.type->createColumn(), column.type, column.name});

        /// The same dry run a merge performs: it rebuilds this expression's AST under the storage
        /// context and hands the result to `ExpressionTransform::transformHeader`, which is this call.
        (void)index.expression->getActionsDAG().updateHeader(header);
    }
    catch (...)
    {
        return std::current_exception();
    }

    return {};
}

void MergeTreeData::checkProperties(
    const StorageInMemoryMetadata & new_metadata,
    const StorageInMemoryMetadata & old_metadata,
    bool is_stored_definition,
    bool allow_empty_sorting_key,
    bool allow_nullable_key_,
    ContextPtr local_context,
    const MergeTreeSettings * alter_effective_settings) const
{
    /// The settings the table will have after this operation, used by the checks that also run on load.
    const MergeTreeSettings & effective_settings = alter_effective_settings ? *alter_effective_settings : *getSettings();

    if (!new_metadata.sorting_key.definition_ast && !allow_empty_sorting_key)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "ORDER BY cannot be empty");

    KeyDescription new_sorting_key = new_metadata.sorting_key;
    KeyDescription new_primary_key = new_metadata.primary_key;

    size_t sorting_key_size = new_sorting_key.column_names.size();
    size_t primary_key_size = new_primary_key.column_names.size();
    if (primary_key_size > sorting_key_size)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Primary key must be a prefix of the sorting key, but its length: "
            "{} is greater than the sorting key length: {}", primary_key_size, sorting_key_size);

    /// These two are not checked on load, so they use the current settings.
    /// A change that turns them off is then not rejected because of the existing indices.
    bool allow_suspicious_indices = (*getSettings())[MergeTreeSetting::allow_suspicious_indices];
    if (local_context)
        allow_suspicious_indices = local_context->getSettingsRef()[Setting::allow_suspicious_indexes];

    bool allow_minmax_index_for_json = (*getSettings())[MergeTreeSetting::allow_minmax_index_for_json];
    if (local_context)
        allow_minmax_index_for_json |= local_context->getSettingsRef()[Setting::allow_minmax_index_for_json];

    if (!allow_suspicious_indices && !is_stored_definition)
        if (const auto * index_function = typeid_cast<ASTFunction *>(new_sorting_key.definition_ast.get()))
            checkSuspiciousIndices(index_function);

    /// The sorting key, the partition id and the part minmax index are computed from the block before
    /// compression, so a lossy codec (e.g. SZ3) on a column backing either key leaves them describing values
    /// the data on disk no longer holds. Not on attach, so a table stored by an earlier version stays loadable.
    if (!is_stored_definition)
    {
        Names key_columns = new_metadata.getColumnsRequiredForSortingKey();
        const Names partition_key_columns = new_metadata.getColumnsRequiredForPartitionKey();
        key_columns.insert(key_columns.end(), partition_key_columns.begin(), partition_key_columns.end());

        for (const auto & name : key_columns)
        {
            /// A key may use a subcolumn, whose streams are a part of the streams of its column.
            const auto written_column = new_metadata.columns.tryGetColumn(
                GetColumnsOptions(GetColumnsOptions::AllPhysical).withRegularSubcolumns(), name);
            const auto * column = written_column ? new_metadata.columns.tryGet(written_column->getNameInStorage()) : nullptr;
            if (!column || (!column->codec && column->subcolumn_codecs.empty()))
                continue;

            /// A codec applies to `Array(Float64)` through its float substream, not through the outer type,
            /// so lossiness is resolved per substream the way the part writer resolves it.
            bool is_lossy = false;
            ISerialization::StreamCallback callback = [&](const auto & substream_path)
            {
                if (!is_lossy)
                    is_lossy = isLossyStream(substream_path, *column);
            };
            /// The serialization of a subcolumn enumerates its streams with the full path from the column, as the writer does.
            const auto & type_in_storage = written_column->getTypeInStorage();
            auto serialization = written_column->isSubcolumn()
                ? type_in_storage->getSubcolumnSerialization(written_column->getSubcolumnName(), type_in_storage->getDefaultSerialization())
                : type_in_storage->getDefaultSerialization();
            serialization->enumerateStreams(callback, written_column->type);

            if (is_lossy)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Column {} is used in the sorting key or the partition key, so it cannot be compressed "
                    "with a lossy codec",
                    backQuoteIfNeed(name));
        }
    }

    for (size_t i = 0; i < sorting_key_size; ++i)
    {
        const String & sorting_key_column = new_sorting_key.column_names[i];

        if (i < primary_key_size)
        {
            const String & pk_column = new_primary_key.column_names[i];
            if (pk_column != sorting_key_column)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "Primary key must be a prefix of the sorting key, "
                                "but the column in the position {} is {}", i, sorting_key_column +", not " + pk_column);

        }
    }

    auto new_columns_for_analysis = VirtualColumnUtils::getColumnsWithVirtualsForAnalysis(new_metadata.columns, new_metadata.virtuals);
    auto old_columns_for_analysis = VirtualColumnUtils::getColumnsWithVirtualsForAnalysis(old_metadata.columns, old_metadata.virtuals);

    /// This is ALTER, not CREATE/ATTACH TABLE. Let us check that all new columns used in the sorting key
    /// expression have just been added (so that the sorting order is guaranteed to be valid with the new key).

    Names new_primary_key_columns = new_primary_key.column_names;
    Names new_sorting_key_columns = new_sorting_key.column_names;

    ASTPtr added_key_column_expr_list = make_intrusive<ASTExpressionList>();
    const auto & old_sorting_key_columns = old_metadata.getSortingKeyColumns();
    for (size_t new_i = 0, old_i = 0; new_i < sorting_key_size; ++new_i)
    {
        if (old_i < old_sorting_key_columns.size())
        {
            if (new_sorting_key_columns[new_i] != old_sorting_key_columns[old_i])
                added_key_column_expr_list->children.push_back(new_sorting_key.expression_list_ast->children[new_i]);
            else
                ++old_i;
        }
        else
            added_key_column_expr_list->children.push_back(new_sorting_key.expression_list_ast->children[new_i]);
    }

    if (!added_key_column_expr_list->children.empty())
    {
        NamesAndTypesList deleted_columns;
        NamesAndTypesList added_columns;
        old_columns_for_analysis.getDifference(new_columns_for_analysis, deleted_columns, added_columns);

        /// Only the columns added by this ALTER are accepted right below, so only they may be suggested for a typo.
        auto syntax = TreeRewriter(getContext())
                          .setHintColumns(added_columns.getNames())
                          .analyze(added_key_column_expr_list, new_columns_for_analysis);
        Names used_columns = syntax->requiredSourceColumns();

        for (const String & col : used_columns)
        {
            /// A subcolumn (for example, an element of a Tuple) is as new as its storage column, and has its default expression.
            const auto resolved_column = new_metadata.columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, col);
            const String name_in_storage = resolved_column ? resolved_column->getNameInStorage() : col;

            if (!added_columns.contains(name_in_storage) || deleted_columns.contains(name_in_storage))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "Existing column {} is used in the expression that was added to the sorting key. "
                                "You can add expressions that use only the newly added columns",
                                backQuoteIfNeed(name_in_storage));

            if (const auto column_default = new_metadata.columns.getDefault(name_in_storage))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "Newly added column {} has a {} expression, so adding expressions that use "
                                "it to the sorting key is forbidden", backQuoteIfNeed(name_in_storage), toString(column_default->kind));
        }
    }

    {
        const auto new_virtuals_sample_block = new_metadata.virtuals.getSampleBlock(VirtualsKind::All, VirtualsMaterializationPlace::All);
        const auto old_virtuals_sample_block = old_metadata.virtuals.getSampleBlock(VirtualsKind::All, VirtualsMaterializationPlace::All);
        if (!blocksHaveEqualStructure(new_virtuals_sample_block, old_virtuals_sample_block))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Virtual columns were lost during alter. New: {}, Old: {}",
                new_virtuals_sample_block.dumpStructure(), old_virtuals_sample_block.dumpStructure());
    }

    if (!new_metadata.secondary_indices.empty())
    {
        std::unordered_set<String> indices_names;
        std::unordered_set<String> columns_with_text_indexes;

        for (const auto & index : new_metadata.secondary_indices)
        {
            try
            {
                if (!allow_suspicious_indices && !is_stored_definition)
                {
                    const auto * index_ast = typeid_cast<const ASTIndexDeclaration *>(index.definition_ast.get());
                    ASTPtr index_expression = index_ast ? index_ast->getExpression() : nullptr;
                    const auto * index_expression_ptr
                        = index_expression ? typeid_cast<const ASTFunction *>(index_expression.get()) : nullptr;
                    if (index_expression_ptr)
                        checkSuspiciousIndices(index_expression_ptr);
                }

                if (!is_stored_definition && !allow_minmax_index_for_json)
                    checkMinMaxIndexForJSON(index);
                MergeTreeIndexFactory::instance().validate(index, is_stored_definition, effective_settings);

                if (!is_stored_definition)
                {
                    /// The create path and the projection recursion pass the same metadata object as both arguments,
                    /// so nothing can be inherited there.
                    const IndexDescription * old_index = nullptr;
                    if (&old_metadata != &new_metadata)
                        for (const auto & candidate : old_metadata.secondary_indices)
                            if (candidate.name == index.name)
                                old_index = &candidate;

                    bloomFilterIndexTextCheckTotalSize(index, old_index);
                    textIndexCheckProperties(index, effective_settings, old_index, *getSettings());
                }

                /// An index the server generates from a setting is not the user's declaration, so it
                /// must not be the reason a statement is refused; `addImplicitIndicesForColumn` drops
                /// one it cannot validate instead of failing the statement.
                if (!is_stored_definition && !index.isImplicitlyCreated())
                {
                    if (auto failure = tryEvaluateIndexExpression(index))
                    {
                        const IndexDescription * old_index = nullptr;
                        /// The create path and the projection recursion pass the same metadata object as both
                        /// arguments, so an index found there is the one being declared and nothing can be inherited.
                        /// Definitions are not compared: `RENAME COLUMN` rewrites an index's AST without redeclaring it.
                        if (&old_metadata != &new_metadata)
                            for (const auto & candidate : old_metadata.secondary_indices)
                                if (candidate.name == index.name)
                                    old_index = &candidate;

                        const bool inherited = old_index && tryEvaluateIndexExpression(*old_index);

                        if (!inherited)
                            std::rethrow_exception(failure);
                    }
                }
            }
            catch (Exception & e)
            {
                e.addMessage("When validating secondary index {}", backQuote(index.name));
                throw;
            }

            if (indices_names.contains(index.name))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Index with name {} already exists", backQuote(index.name));

            indices_names.insert(index.name);

            /// Workaround for https://github.com/ClickHouse/ClickHouse/issues/82385 where functions hasAllTokens/hasAnyTokens don't work
            /// on columns with more than one text index
            if (index.type == TEXT_INDEX_NAME)
            {
                const auto & column = index.column_names[0];

                if (columns_with_text_indexes.contains(column))
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Column {} must not have more than one text index",
                        backQuote(index.column_names[0]));

                columns_with_text_indexes.insert(column);
            }
        }
    }

    /// If adaptive index granularity is disabled, certain vector search queries with PREWHERE run into LOGICAL_ERRORs.
    ///     CREATE TABLE tab (`id` Int32, `vec` Array(Float32), INDEX idx vec TYPE  vector_similarity('hnsw', 'L2Distance') GRANULARITY 100000000) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity_bytes = 0;
    ///     INSERT INTO tab SELECT number, [toFloat32(number), 0.] FROM numbers(10000);
    ///     WITH [1., 0.] AS reference_vec SELECT id, L2Distance(vec, reference_vec) FROM tab PREWHERE toLowCardinality(10) ORDER BY L2Distance(vec, reference_vec) ASC LIMIT 100;
    /// As a workaround, force enabled adaptive index granularity for now (it is the default anyways).
    if (new_metadata.secondary_indices.hasType("vector_similarity") && effective_settings[MergeTreeSetting::index_granularity_bytes] == 0)
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
            "Vector similarity index can only be used with MergeTree setting 'index_granularity_bytes' != 0");

    /// Merge-time TTL expiration bypasses the delete bitmap. ATTACH must still load an existing table, which
    /// `checkUniqueKeyOptimizeIsPossible` and `StorageMergeTree::selectPartsToMerge` then refuse to merge.
    if (new_metadata.hasAnyTTL() && new_metadata.hasUniqueKey() && !is_stored_definition)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "TTL is not supported on tables with UNIQUE KEY");

    /// A sorted merge reads which source each row came from through the `_part_index` virtual column,
    /// which a stored column of that name would shadow.
    if (new_metadata.hasUniqueKey() && new_metadata.getColumns().has("_part_index"))
        throw Exception(ErrorCodes::ILLEGAL_COLUMN,
            "A table with UNIQUE KEY cannot have a column named `_part_index`, which its merges read as a virtual column");

    if (!new_metadata.projections.empty())
    {
        /// TODO(unique-key): support projections; ATTACH must still load.
        if (new_metadata.hasUniqueKey() && !is_stored_definition)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Projections are not supported on tables with UNIQUE KEY");

        std::unordered_set<String> projections_names;

        for (const auto & projection : new_metadata.projections)
        {
            if (projections_names.contains(projection.name))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Projection with name {} already exists", backQuote(projection.name));

            if (projections_names.size() >= effective_settings[MergeTreeSetting::max_projections])
                throw Exception(ErrorCodes::LIMIT_EXCEEDED, "Maximum limit of {} projection(s) exceeded", effective_settings[MergeTreeSetting::max_projections].value);

            /// A projection body cannot be altered (`MODIFY PROJECTION` replaces settings only and is
            /// re-validated here as part of the new metadata), so we do not look it up in the old metadata.
            bool is_aggregate = projection.type == ProjectionDescription::Type::Aggregate;
            checkProperties(
                *projection.metadata,
                *projection.metadata,
                is_stored_definition,
                is_aggregate,
                true /* allow_nullable_key */,
                local_context,
                alter_effective_settings);

            projections_names.insert(projection.name);
        }
    }

    /// `enable_block_number_column` / `enable_block_offset_column` are merge-time invariants for
    /// commit-order projections, so they must be validated against the settings the table WILL
    /// have after this operation, not against arbitrary values. Otherwise
    /// `ALTER TABLE ... MODIFY SETTING enable_block_number_column = 0` (or RESET SETTING) on a
    /// table with such a projection would be accepted, yet a later merge / MATERIALIZE PROJECTION
    /// rebuild would run without materializing the required `_block_number` / `_block_offset`.
    ///
    /// On CREATE / ATTACH the live `getSettings()` already IS the effective table settings, and on
    /// the post-`changeSettings` validation in `alter()` (`checkMetadataProperties`) the live
    /// settings have already been updated, so `getSettings()` is correct there too. Only
    /// `checkAlterIsPossible` runs BEFORE `changeSettings`, with the live settings still holding
    /// the OLD values; it passes `alter_effective_settings` computed the same way the real
    /// settings-update path does (`getDefaultSettings()` overlaid with the full post-ALTER
    /// override list), which also handles RESET SETTING correctly (a dropped override falls back
    /// to the default). `getDefaultSettings()` is virtual, so it must NOT be called here: this
    /// runs from `setProperties` during the base `MergeTreeData` constructor, before the derived
    /// vtable exists.
    /// The settings the table has BEFORE this operation. On CREATE / ATTACH this equals
    /// `effective_settings` (no pending change). On the `checkAlterIsPossible` path it is the OLD
    /// (pre-`ALTER`) value, while `effective_settings` is the post-`ALTER` value; the difference
    /// lets us detect an `ALTER` that flips a gate from enabled to disabled.
    const MergeTreeSettings & live_settings = *getSettings();

    for (const auto & projection : new_metadata.projections)
    {
        /// `allow_part_offset_column_in_projections` and `allow_commit_order_projection` are
        /// pure CREATE-time feature gates: nothing at merge / MATERIALIZE PROJECTION time reads
        /// them. They must fire only when THIS operation is responsible for pairing the projection
        /// with a disabled gate, i.e. either:
        ///   - the projection is introduced by the current operation (CREATE / ADD PROJECTION)
        ///     while the effective gate is off; or
        ///   - this `ALTER` flips the gate from enabled to disabled while the projection already
        ///     exists (`MODIFY SETTING ... = 0` / `RESET SETTING`); a table with such a projection
        ///     must not be able to turn the feature off (matches PR #104822's regression).
        /// They must NOT fire on ATTACH (else an existing table becomes unattachable once the
        /// setting is disabled, issue #102445), nor for an unrelated `ALTER` (e.g. `ADD COLUMN`)
        /// that leaves an already-disabled gate untouched, nor for a mixed
        /// `ADD PROJECTION` + enable-the-gate `ALTER` (the effective post-`ALTER` gate is on).
        /// A projection is introduced now iff it is absent from `old_metadata`; on CREATE / ATTACH
        /// the constructor passes the same metadata object as both old and new, so compare identity
        /// to treat every projection there as introduced.
        ///
        /// `enable_block_number_column` / `enable_block_offset_column` are NOT CREATE-only: a
        /// commit-order projection can be rebuilt from the base part during a horizontal merge
        /// (MergeTask pushes it to projections_to_rebuild), and that rebuild only produces the
        /// `_block_number` / `_block_offset` columns when these settings are enabled
        /// (MergeTask::enabledBlockNumberColumn / enabledBlockOffsetColumn). So keep validating
        /// them for every projection (even pre-existing, even on ATTACH) against the effective
        /// settings below: attaching or altering with them disabled would let a later merge run
        /// without the columns the projection requires.
        const bool introduced_now = &old_metadata == &new_metadata || !old_metadata.projections.has(projection.name);

        /// True when a CREATE-only gate that is off in the effective (post-operation) settings must
        /// be treated as violated: this operation either introduces the projection or disables the
        /// gate under a pre-existing one.
        const auto create_gate_violated = [&](bool effective_enabled, bool live_enabled)
        {
            if (is_stored_definition || effective_enabled)
                return false;
            return introduced_now || live_enabled;
        };

        if (projection.with_parent_part_offset
            && create_gate_violated(
                effective_settings[MergeTreeSetting::allow_part_offset_column_in_projections],
                live_settings[MergeTreeSetting::allow_part_offset_column_in_projections]))
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Projection {} uses `_part_offset` column, but MergeTree setting `allow_part_offset_column_in_projections` is disabled. "
                "This projection cannot be used in this table",
                projection.name);
        }

        if (projection.with_block_number
            && create_gate_violated(
                effective_settings[MergeTreeSetting::allow_commit_order_projection],
                live_settings[MergeTreeSetting::allow_commit_order_projection]))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Projection {} uses `_block_number` column, but MergeTree setting `allow_commit_order_projection` is disabled",
                projection.name);

        if (projection.with_block_offset
            && create_gate_violated(
                effective_settings[MergeTreeSetting::allow_commit_order_projection],
                live_settings[MergeTreeSetting::allow_commit_order_projection]))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Projection {} uses `_block_offset` column, but MergeTree setting `allow_commit_order_projection` is disabled",
                projection.name);

        if (projection.with_block_number && !effective_settings[MergeTreeSetting::enable_block_number_column])
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Projection {} uses `_block_number` column, but MergeTree setting `enable_block_number_column` is disabled",
                projection.name);

        if (projection.with_block_offset && !effective_settings[MergeTreeSetting::enable_block_offset_column])
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Projection {} uses `_block_offset` column, but MergeTree setting `enable_block_offset_column` is disabled",
                projection.name);

        /// A single `ALTER` may both add a projection granularity override and switch the table to fixed granularity
        /// (`MODIFY`/`RESET SETTING index_granularity_bytes`), or switch to fixed granularity under a pre-existing override.
        const bool effective_can_use_adaptive_granularity = effective_settings[MergeTreeSetting::index_granularity_bytes] != 0
            && (effective_settings[MergeTreeSetting::enable_mixed_granularity_parts] || !has_non_adaptive_index_granularity_parts);

        if (projection.has_index_granularity_overrides && !effective_can_use_adaptive_granularity)
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "Projection {} specifies index_granularity-related overrides, but the parent table uses fixed granularity. "
                "Such overrides are supported with adaptive granularity (e.g. index_granularity_bytes > 0)",
                projection.name);
    }

    const auto validate_complex_projection = [&](const std::string & projection_name, const std::vector<std::string> & forbid_columns)
    {
        for (const auto & forbid : forbid_columns)
            if (new_metadata.getColumns().has(forbid))
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Columns {} are not allowed because of projection {}",
                    forbid_columns, projection_name);

    };

    for (const auto & projection : old_metadata.projections)
    {
        if (projection.with_parent_part_offset)
            validate_complex_projection(projection.name, {"_part_offset", "_part_index", "_parent_part_offset"});

        if (projection.with_block_number)
            validate_complex_projection(projection.name, {"_block_number"});

        if (projection.with_block_offset)
            validate_complex_projection(projection.name, {"_block_offset"});
    }

    /// On CREATE, `old_metadata` and `new_metadata` are the same object; on ALTER they differ.
    const bool is_alter = &old_metadata != &new_metadata;

    for (const auto & col : new_metadata.columns)
    {
        if (col.statistics.empty())
            continue;

        /// Allow deprecated `minmax` only when loading an existing table (attach/startup) or when
        /// the column already carried `minmax` before an unrelated ALTER — never for a fresh introduction.
        bool allow_deprecated_minmax = is_stored_definition
            || (is_alter
                && old_metadata.columns.has(col.name)
                && old_metadata.columns.get(col.name).statistics.contains("minmax"));

        MergeTreeStatisticsFactory::instance().validate(col.statistics, col.type, allow_deprecated_minmax);
    }

    checkKeyExpression(*new_sorting_key.expression, new_sorting_key.sample_block, "Sorting", allow_nullable_key_);
}

void MergeTreeData::checkMetadataProperties(
    const StorageInMemoryMetadata & new_metadata,
    const StorageInMemoryMetadata & old_metadata,
    ContextPtr local_context) const
{
    checkProperties(
        new_metadata,
        old_metadata,
        /*is_stored_definition=*/false,
        /*allow_empty_sorting_key=*/false,
        allow_nullable_key,
        local_context);
}

void MergeTreeData::setProperties(
    const StorageInMemoryMetadata & new_metadata,
    const StorageInMemoryMetadata & old_metadata,
    bool is_stored_definition,
    ContextPtr local_context)
{
    /// Route the table-level metadata clones produced here (the new `StorageInMemoryMetadata`
    /// stored in `metadata.set(...)`, the cloned `ColumnsDescription`, `VirtualColumnsDescription`,
    /// and key/index AST trees, plus any expressions built by `checkProperties`) into the
    /// dedicated MergeTree arena. This state lives as long as the table object itself.
    ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());

    checkProperties(
        new_metadata,
        old_metadata,
        is_stored_definition,
        false,
        allow_nullable_key,
        local_context);

    {
        /// Publish the new metadata and clear the cache of effective sorting keys atomically.
        std::lock_guard lock(patch_parts_sorting_keys_mutex);
        setInMemoryMetadata(new_metadata);
        patch_parts_sorting_keys_cache.clear();
    }

    updateCachesAfterMetadataPublish(new_metadata, old_metadata);
}

void MergeTreeData::updateCachesAfterMetadataPublish(
    const StorageInMemoryMetadata & new_metadata,
    const StorageInMemoryMetadata & old_metadata)
{
    /// Invalidate the columns cache when column identity changes: cache keys identify
    /// columns by name, so any operation that makes a name refer to a different column
    /// (drop, rename, or single-statement `RENAME a TO b, ADD COLUMN a` where the old
    /// name is reintroduced as a new column) can otherwise serve stale data. We also
    /// invalidate on type or default changes for the same name, since `MODIFY COLUMN`
    /// can change how the data is interpreted on read.
    ///
    /// We compare columns by sequence position rather than only by name: the prefix
    /// of old columns must match the prefix of new columns by `(name, type, default)`.
    /// If any old position now holds a column with a different name, the column at
    /// that position has been dropped, renamed, or reordered, and any cached entries
    /// for the old name are stale. This catches the `RENAME a TO b, ADD COLUMN a`
    /// case even when the reintroduced `a` has the same type and default as the old
    /// one: the new `a` is appended at the end, so the position previously occupied
    /// by `a` now holds `b`.
    ///
    /// Leftover columns on either side also count as an identity change. Leftover old
    /// columns mean columns were dropped or renamed away at the end. Leftover new
    /// columns cannot be assumed to be pure additions: `RENAME a TO b, ADD COLUMN a
    /// AFTER <the column preceding a>` puts the reintroduced `a` back into `a`'s old
    /// slot and leaves only the renamed `b` as the new suffix, producing exactly the
    /// same positional prefix as a plain `ADD COLUMN b` — the metadata alone cannot
    /// distinguish the two, so we conservatively invalidate whenever the column list
    /// changed at all. Schema changes are rare enough that flushing the table's cache
    /// on every one of them is acceptable.
    ///
    /// This check runs regardless of `is_stored_definition`: callers that reload the table's own
    /// current metadata pass an identical `old_metadata`/`new_metadata`, so the loop below
    /// finds no identity change for them, but callers that apply a genuine schema change
    /// while passing `is_stored_definition = true` to skip unrelated checks
    /// still need the cache invalidated.
    {
        const auto & old_columns = old_metadata.columns;
        const auto & new_columns = new_metadata.columns;
        bool columns_identity_changed = false;
        auto old_it = old_columns.begin();
        auto new_it = new_columns.begin();
        for (; old_it != old_columns.end() && new_it != new_columns.end(); ++old_it, ++new_it)
        {
            if (old_it->name != new_it->name
                || !old_it->type->equals(*new_it->type)
                || !(old_it->default_desc == new_it->default_desc))
            {
                columns_identity_changed = true;
                break;
            }
        }
        /// Any leftover columns on either side: dropped/renamed-away old columns, or a
        /// new suffix that may hide a rename whose reintroduced name landed in its old
        /// slot via `AFTER` (see the comment above).
        if (!columns_identity_changed && (old_it != old_columns.end() || new_it != new_columns.end()))
            columns_identity_changed = true;
        if (columns_identity_changed)
        {
            if (auto columns_cache = getContext()->getColumnsCache())
                columns_cache->removeTable(getStorageID().uuid);
        }
    }

    setFilenameRegexpForCachePrewarming(getSettings());

    {
        std::lock_guard lock(patch_parts_metadata_mutex);
        patch_parts_metadata_cache.clear();
    }
}

void MergeTreeData::checkMinMaxIndexForJSON(const IndexDescription & index) const
{
    if (index.type != "minmax")
        return;

    for (const auto & idx_column : index.sample_block)
    {
        auto check_json = [&](const IDataType & type)
        {
            if (isObject(type))
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "{} data type of column {} is not allowed in minmax index because the values of that data type can contain values "
                    "with different data types. Consider using typed subcolumns or cast column to a specific data type, or use "
                    "setting 'allow_minmax_index_for_json = 1' to suppress this check",
                    idx_column.type->getName(), idx_column.name);
            }
        };
        forEachInTypeTree(*idx_column.type, check_json);
    }
}

namespace
{

ExpressionActionsPtr getCombinedIndicesExpression(
    const KeyDescription * key,
    const MergeTreeIndices & indices,
    const ColumnsDescription & columns,
    const VirtualColumnsDescription & virtuals,
    ContextPtr context,
    const std::function<bool(const String &)> & use_index_expression = {})
{
    ASTPtr combined_expr_list = key ? key->expression_list_ast->clone() : make_intrusive<ASTExpressionList>();

    for (const auto & index : indices)
    {
        /// `column_names` are the analyzed result names, one per expression.
        const auto & index_exprs = index->index.expression_list_ast->children;
        chassert(index_exprs.size() == index->index.column_names.size());
        for (size_t i = 0; i < index_exprs.size(); ++i)
            if (!use_index_expression || use_index_expression(index->index.column_names[i]))
                combined_expr_list->children.push_back(index_exprs[i]->clone());
    }

    if (!key && combined_expr_list->children.empty())
        return nullptr;

    return analyzeExpressionToActions(combined_expr_list, VirtualColumnUtils::getColumnsWithVirtualsForAnalysis(columns, virtuals), context);
}

}

ExpressionActionsPtr MergeTreeData::getMinMaxExpr(
    const StorageInMemoryMetadata & metadata,
    const MergeTreeSettingsPtr & data_settings,
    const ExpressionActionsSettings & expr_settings)
{
    return std::make_shared<ExpressionActions>(ActionsDAG(getMinMaxColumns(metadata, data_settings)), expr_settings);
}

NamesAndTypesList MergeTreeData::getMinMaxColumns(const StorageInMemoryMetadata & metadata, const MergeTreeSettingsPtr & data_settings, MergeTreePartMinMaxIndexColumns up_to)
{
    NamesAndTypesList columns;
    const auto & partition_key = metadata.getPartitionKey();

    const MergeTreePartMinMaxIndexColumns setting_level = (*data_settings)[MergeTreeSetting::part_minmax_index_columns];
    auto level = std::min(setting_level, up_to);

    /// A level applies only if the metadata has all its columns, and each level extends the previous one.
    auto has_column = [&](const String & name) { return metadata.getColumns().has(name) || metadata.virtuals.has(name); };
    if (level >= MergeTreePartMinMaxIndexColumns::WITH_BLOCK_NUMBER_OFFSET
        && !(has_column(BlockNumberColumn::name) && has_column(BlockOffsetColumn::name)))
        level = MergeTreePartMinMaxIndexColumns::PARTITION_KEY_ONLY;

    if (level >= MergeTreePartMinMaxIndexColumns::PARTITION_KEY_ONLY)
        if (!partition_key.column_names.empty())
        {
            columns = partition_key.expression->getRequiredColumnsWithTypes();
            /// Min-max index slots are addressed by position and a loaded part keeps the order it was
            /// built with, so this order must not follow the mutable table column order.
            columns.sort();
        }

    if (level >= MergeTreePartMinMaxIndexColumns::WITH_BLOCK_NUMBER_OFFSET)
    {
        columns.emplace_back(BlockNumberColumn::name, BlockNumberColumn::type);
        columns.emplace_back(BlockOffsetColumn::name, BlockOffsetColumn::type);
    }

    return columns;
}

NamesAndTypesList MergeTreeData::getMinMaxColumns(const StorageInMemoryMetadata & metadata, const MergeTreeSettingsPtr & data_settings)
{
    return getMinMaxColumns(metadata, data_settings, MergeTreePartMinMaxIndexColumns::WITH_BLOCK_NUMBER_OFFSET);
}

ExpressionActionsPtr
MergeTreeData::getPrimaryKeyAndSkipIndicesExpression(const StorageMetadataPtr & metadata_snapshot, const MergeTreeIndices & indices) const
{
    return getCombinedIndicesExpression(&metadata_snapshot->getPrimaryKey(), indices, metadata_snapshot->columns, metadata_snapshot->virtuals, getContext());
}

ExpressionActionsPtr
MergeTreeData::getSortingKeyAndSkipIndicesExpression(
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreeIndices & indices,
    const std::function<bool(const String &)> & use_index_expression) const
{
    return getCombinedIndicesExpression(
        &metadata_snapshot->getSortingKey(), indices, metadata_snapshot->columns, metadata_snapshot->virtuals, getContext(), use_index_expression);
}

ExpressionActionsPtr MergeTreeData::getSkipIndicesExpression(
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreeIndices & indices,
    const std::function<bool(const String &)> & use_index_expression) const
{
    return getCombinedIndicesExpression(
        nullptr, indices, metadata_snapshot->columns, metadata_snapshot->virtuals, getContext(), use_index_expression);
}

void MergeTreeData::checkPartitionKeyAndInitMinMax(const StorageInMemoryMetadata & new_metadata)
{
    const auto & new_partition_key = new_metadata.getPartitionKey();
    if (new_partition_key.expression_list_ast->children.empty())
        return;

    checkKeyExpression(*new_partition_key.expression, new_partition_key.sample_block, "Partition", allow_nullable_key);

    /// Add all columns used in the partition key to the min-max index.
    const auto minmax_columns = getMinMaxColumns(new_metadata, getSettings());

    /// Try to find the date column in columns used by the partition key (a common case).
    /// If there are no - DateTime or DateTime64 would also suffice.

    bool has_date_column = false;
    bool has_datetime_column = false;

    Int64 i = 0;
    for (const auto & [_, type] : minmax_columns)
    {
        if (isDate(type))
        {
            if (!has_date_column)
            {
                minmax_idx_date_column_pos = i;
                has_date_column = true;
            }
            else
            {
                /// There is more than one Date column in partition key and we don't know which one to choose.
                minmax_idx_date_column_pos = -1;
            }
        }
        ++i;
    }
    if (!has_date_column)
    {
        i = 0;
        for (const auto & [_, type] : minmax_columns)
        {
            if (isDateTime(type) || isDateTime64(type))
            {
                if (!has_datetime_column)
                {
                    minmax_idx_time_column_pos = i;
                    has_datetime_column = true;
                }
                else
                {
                    /// There is more than one DateTime column in partition key and we don't know which one to choose.
                    minmax_idx_time_column_pos = -1;
                }
            }
            ++i;
        }
    }
}


void MergeTreeData::checkTTLExpressions(const StorageInMemoryMetadata & new_metadata, const StorageInMemoryMetadata & old_metadata) const
{
    auto new_column_ttls = new_metadata.column_ttls_by_name;

    if (!new_column_ttls.empty())
    {
        NameSet columns_ttl_forbidden;

        // Check old metadata keys
        if (old_metadata.hasPartitionKey())
            for (const auto & col : old_metadata.getColumnsRequiredForPartitionKey())
                columns_ttl_forbidden.insert(col);

        if (old_metadata.hasSortingKey())
            for (const auto & col : old_metadata.getColumnsRequiredForSortingKey())
                columns_ttl_forbidden.insert(col);

        // Check new metadata keys (fix for issue #84442)
        if (new_metadata.hasPartitionKey())
            for (const auto & col : new_metadata.getColumnsRequiredForPartitionKey())
                columns_ttl_forbidden.insert(col);

        if (new_metadata.hasSortingKey())
            for (const auto & col : new_metadata.getColumnsRequiredForSortingKey())
                columns_ttl_forbidden.insert(col);

        for (const auto & [name, ttl_description] : new_column_ttls)
        {
            if (columns_ttl_forbidden.contains(name))
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Trying to set TTL for key column {}", name);
        }
    }
    auto new_table_ttl = new_metadata.table_ttl;

    if (new_table_ttl.definition_ast)
    {
        for (const auto & move_ttl : new_table_ttl.move_ttl)
        {
            if (!move_ttl.if_exists && !getDestinationForMoveTTL(move_ttl))
            {
                if (move_ttl.destination_type == DataDestinationType::DISK)
                    throw Exception(ErrorCodes::BAD_TTL_EXPRESSION,
                                    "No such disk {} for given storage policy", backQuote(move_ttl.destination_name));

                throw Exception(ErrorCodes::BAD_TTL_EXPRESSION,
                                "No such volume {} for given storage policy", backQuote(move_ttl.destination_name));
            }
        }
    }
}

void MergeTreeData::checkColumnTTLsForKeyColumns(const StorageInMemoryMetadata & new_metadata, const StorageInMemoryMetadata & old_metadata)
{
    if (new_metadata.column_ttls_by_name.empty())
        return;

    NameSet key_columns = old_metadata.getStorageColumnsRequiredForKeys();
    key_columns.merge(new_metadata.getStorageColumnsRequiredForKeys());

    for (const auto & [name, _] : new_metadata.column_ttls_by_name)
        if (key_columns.contains(name))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Trying to set TTL for key column {}", name);
}

void MergeTreeData::checkKeyExpressionNamesForCollision(const StorageInMemoryMetadata & new_metadata, const StorageInMemoryMetadata * old_metadata)
{
    using Violations = std::vector<std::pair<String, String>>;
    auto get_violations = [](const StorageInMemoryMetadata & metadata)
    {
        Violations violations;
        auto add = [&](const String & owner, const ASTPtr & expression_list, const Names & names, const ColumnsDescription * projection_columns = nullptr)
        {
            if (!expression_list)
                return;
            const auto & elements = expression_list->children;
            chassert(elements.size() == names.size());
            for (size_t i = 0; i < elements.size(); ++i)
                if (!elements[i]->as<ASTIdentifier>() && metadata.columns.hasPhysical(names[i])
                    && (!projection_columns || projection_columns->hasPhysical(names[i])))
                    violations.emplace_back(owner, names[i]);
        };

        add("sorting key", metadata.sorting_key.expression_list_ast, metadata.sorting_key.column_names);
        /// An undefined primary key mirrors the sorting key, and `MODIFY ORDER BY` turns it into a defined one.
        add("primary key", metadata.primary_key.expression_list_ast, metadata.primary_key.column_names);
        add("sampling key", metadata.sampling_key.expression_list_ast, metadata.sampling_key.column_names);
        for (const auto & index : metadata.secondary_indices)
            if (!index.isImplicitlyCreated())
                add("skip index " + backQuoteIfNeed(index.name), index.expression_list_ast, index.column_names);
        /// A projection part is sorted by its own key, which replaces only a column that the projection stores.
        for (const auto & projection : metadata.projections)
            add("sorting key of projection " + backQuoteIfNeed(projection.name), projection.metadata->sorting_key.expression_list_ast,
                projection.metadata->sorting_key.column_names, &projection.metadata->columns);
        return violations;
    };

    const Violations old_violations = old_metadata ? get_violations(*old_metadata) : Violations{};
    for (const auto & violation : get_violations(new_metadata))
    {
        if (std::ranges::contains(old_violations, violation))
            continue;

        const auto & [owner, name] = violation;
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The expression {} of the {} has the same name as the column {}, so the table would use one in place of the "
            "other when it is written or queried. Rename the column or change the expression. "
            "To suppress this exception, rerun the command with setting 'allow_suspicious_indices = 1'",
            name, owner, backQuote(name));
    }
}

void MergeTreeData::checkTTLExpressionNamesForCollision(const StorageInMemoryMetadata & new_metadata, const StorageInMemoryMetadata * old_metadata)
{
    /// (is a column TTL, TTL, column). The column that owns a column TTL is only in the message.
    using Violation = std::tuple<bool, String, String>;
    using Violations = std::vector<std::pair<Violation, String>>;
    auto get_violations = [](const StorageInMemoryMetadata & metadata)
    {
        Violations violations;
        auto add = [&](const String & owner, bool is_column_ttl, const ASTPtr & definition, const TTLDescription & ttl)
        {
            for (const auto & column : ttl.columns_named_like_expressions)
                violations.push_back({{is_column_ttl, definition->formatForErrorMessage(), column}, owner});
        };

        const auto & table_ttl = metadata.table_ttl;
        add("table TTL", false, table_ttl.definition_ast, table_ttl.rows_ttl);
        for (const auto * ttls : {&table_ttl.rows_where_ttl, &table_ttl.move_ttl, &table_ttl.recompression_ttl, &table_ttl.group_by_ttl})
            for (const auto & ttl : *ttls)
                add("table TTL", false, table_ttl.definition_ast, ttl);
        for (const auto & [name, ttl] : metadata.column_ttls_by_name)
            add("TTL of column " + backQuoteIfNeed(name), true, ttl.expression_ast, ttl);
        return violations;
    };

    const Violations old_violations = old_metadata ? get_violations(*old_metadata) : Violations{};
    for (const auto & [violation, owner] : get_violations(new_metadata))
    {
        if (std::ranges::contains(old_violations, violation, &Violations::value_type::first))
            continue;

        const auto & [is_column_ttl, definition, column] = violation;
        throw Exception(ErrorCodes::BAD_TTL_EXPRESSION,
            "The {} {} has a part with the same name as the column {}, so the TTL would use one in place of the other. "
            "Rename the column or change the TTL. "
            "To suppress this exception, rerun the command with setting 'allow_suspicious_ttl_expressions = 1'",
            owner, definition, backQuote(column));
    }
}

namespace
{

/// `column_name` is the special column, which may be a subcolumn of the column that `command` alters.
void checkSpecialColumn(const std::string_view column_meta_name, const String & column_name, const AlterCommand & command, bool allow_clear = false)
{
    if (command.type == AlterCommand::DROP_COLUMN)
    {
        if (allow_clear && command.clear)
            return;

        throw Exception(
            ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
            "Trying to ALTER DROP {} ({}) column",
            column_meta_name,
            backQuoteIfNeed(column_name));
    }
    else if (command.type == AlterCommand::RENAME_COLUMN)
    {
        throw Exception(
            ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
            "Trying to ALTER RENAME {} ({}) column",
            column_meta_name,
            backQuoteIfNeed(column_name));
    }
    else if (command.type == AlterCommand::MODIFY_COLUMN
        && (command.default_kind == ColumnDefaultKind::Ephemeral || command.default_kind == ColumnDefaultKind::Alias))
    {
        throw Exception(
            ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
            "Cannot modify {} column ({}) to {}",
            column_meta_name,
            backQuoteIfNeed(column_name),
            toString(command.default_kind));
    }
};

/// The type of a special column after `command` modifies the column it belongs to, or nullptr if the command keeps the type.
DataTypePtr getNewTypeOfSpecialColumn(const std::string_view column_meta_name, const NameAndTypePair & column, const AlterCommand & command)
{
    if (!command.data_type || !column.isSubcolumn())
        return command.data_type;

    auto new_type = command.data_type->tryGetSubcolumnType(column.getSubcolumnName());
    if (!new_type)
        throw Exception(
            ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
            "Cannot alter column {} to type {}, because it has no subcolumn {}, which is the {} column",
            backQuoteIfNeed(command.column_name),
            command.data_type->getName(),
            backQuoteIfNeed(column.name),
            column_meta_name);

    return new_type;
}

template <typename TMustHaveDataType>
void checkSpecialColumnWithDataType(const std::string_view column_meta_name, const NameAndTypePair & column, const AlterCommand & command)
{
    checkSpecialColumn(column_meta_name, column.name, command);
    if (command.type == AlterCommand::MODIFY_COLUMN)
    {
        auto new_type = getNewTypeOfSpecialColumn(column_meta_name, column, command);
        if (!new_type)
        {
            throw Exception(
                ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                "Trying to modify settings for column {} ({}) ",
                column_meta_name,
                column.name);
        }
        else if (!typeid_cast<const TMustHaveDataType *>(new_type.get()))
        {
            throw Exception(
                ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                "Cannot alter {} column ({}) to type {}, because it must have type {}",
                column_meta_name,
                column.name,
                new_type->getName(),
                TMustHaveDataType().getName());
        }
    }
};

}

void MergeTreeData::checkStoragePolicy(const StoragePolicyPtr & new_storage_policy) const
{
    DatabaseBackup::checkStoragePolicyOwner(*new_storage_policy, getStorageID());

    const auto old_storage_policy = getStoragePolicy();
    old_storage_policy->checkCompatibleWith(new_storage_policy);

    if (hasUniqueKey())
    {
        for (const auto & disk : new_storage_policy->getDisks())
        {
            if (!supportWritingWithAppend(disk))
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                    "UNIQUE KEY is not supported for table {}: disk {} does not support writing with append",
                    getStorageID().getNameForLogs(), disk->getName());
        }
    }
}


/// Returns true if `type` has, at any depth, a `Nullable` wrapping a Tuple that tuple
/// flattening would expand. Only non-empty Tuples without a custom type name are expanded;
/// empty tuples (`Tuple()`) and custom-named tuples (such as `Point`) are kept as opaque
/// leaves.
///
/// Such columns are rejected when `allow_tuple_element_aggregation` is enabled.
static bool containsNullableFlattenableTuple(const DataTypePtr & type)
{
    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(type.get()))
    {
        const auto & nested = nullable_type->getNestedType();
        if (Nested::tryGetFlattenableTuple(nested))
            return true;
        return containsNullableFlattenableTuple(nested);
    }

    if (const auto * tuple_type = Nested::tryGetFlattenableTuple(type))
    {
        for (const auto & element : tuple_type->getElements())
            if (containsNullableFlattenableTuple(element))
                return true;
    }

    return false;
}

/// Validates the constraints that `allow_tuple_element_aggregation` imposes on a table's schema:
///   - no column type may contain a Nullable Tuple (tuple elements are flattened and aggregated
///     independently during merges, which a Nullable Tuple cannot represent)
///   - no sorting-key column may be a plain Tuple
///   - flattening must not produce two leaves with the same name (the flattened header is keyed
///     by name for sort/key lookups, so duplicate names would be ambiguous).
static void checkTupleElementAggregationConstraints(const StorageInMemoryMetadata & metadata)
{
    for (const auto & column : metadata.getColumns().getAllPhysical())
    {
        if (containsNullableFlattenableTuple(column.type))
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Column '{}' has type '{}' which contains a Nullable Tuple, which is not supported "
                "when setting 'allow_tuple_element_aggregation' is enabled.",
                column.name,
                column.type->getName());
    }

    const auto & sorting_key = metadata.getSortingKey();
    for (size_t i = 0; i < sorting_key.column_names.size(); ++i)
    {
        const auto & type = sorting_key.data_types[i];
        if (Nested::tryGetFlattenableTuple(type))
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Sorting key column '{}' has Tuple type '{}', which is not supported when setting "
                "'allow_tuple_element_aggregation' is enabled. "
                "Consider extracting individual fields as separate sorting key columns.",
                sorting_key.column_names[i],
                type->getName());
    }

    std::unordered_map<String, String> leaf_to_column;
    for (const auto & column : metadata.getColumns().getAllPhysical())
    {
        Names leaves;
        Nested::flattenTupleLeafNames(column.name, column.type, leaves);
        for (const auto & leaf : leaves)
        {
            auto [it, inserted] = leaf_to_column.emplace(leaf, column.name);
            if (!inserted)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Duplicate column name '{}' (from '{}' and '{}'). When setting "
                    "'allow_tuple_element_aggregation' is enabled, Tuple sub-column names must be "
                    "unique across the table.",
                    leaf,
                    it->second,
                    column.name);
        }
    }
}

/// In AggregatingMergeTree, background merges collapse all rows that share the same value of the
/// sorting key into a single row, combining the aggregate states. A column that is neither part of
/// the sorting key nor an aggregate-state *measure* (`AggregateFunction` or `SimpleAggregateFunction`)
/// is a *dimension*: after a merge it keeps an arbitrary value of one of the collapsed rows, silently
/// producing wrong results for queries that `GROUP BY` or filter on it. This is almost always a mistake
/// (see https://github.com/ClickHouse/ClickHouse/issues/751), so we reject such a schema at table
/// creation unless the `allow_dimensions_outside_sorting_key` setting is enabled.
static void checkDimensionsAreInSortingKey(const StorageInMemoryMetadata & metadata)
{
    /// Columns whose value survives a merge unchanged: those that determine the merge group (the
    /// sorting key) and those that are constant within a part (the partition key). We use the required
    /// columns of both expressions, which over-approximates the set of safe columns and therefore
    /// never produces a false positive (at the cost of occasionally missing a genuine mistake).
    NameSet covered_columns;
    if (metadata.isSortingKeyDefined())
        for (const auto & name : metadata.getSortingKey().expression->getRequiredColumns())
            covered_columns.insert(name);
    if (metadata.isPartitionKeyDefined())
        for (const auto & name : metadata.getPartitionKey().expression->getRequiredColumns())
            covered_columns.insert(name);

    /// A `MATERIALIZED` column is computed from an expression, not supplied as raw data, so it is not
    /// the off-key dimension from issue #751. When its expression depends only on covered columns (e.g.
    /// `d MATERIALIZED toString(key)`), its value is constant within a merge group and therefore safe.
    /// Treating all materialized columns as covered keeps the over-approximation free of false positives
    /// (at the cost of not catching a materialized column derived from an off-key column, which is the
    /// same accepted trade-off as above).
    for (const auto & column : metadata.getColumns().getMaterialized())
        covered_columns.insert(column.name);

    auto is_measure = [](const NameAndTypePair & column)
    {
        return WhichDataType(column.type).isAggregateFunction()
            || typeid_cast<const DataTypeCustomSimpleAggregateFunction *>(column.type->getCustomName()) != nullptr;
    };

    const auto physical_columns = metadata.getColumns().getAllPhysical();

    /// Only act when the table actually performs aggregation, i.e. it has at least one aggregate-state
    /// column. A table without any measures is not the scenario from issue #751 (it is not aggregating
    /// anything) and is left alone.
    if (std::none_of(physical_columns.begin(), physical_columns.end(), is_measure))
        return;

    Names offending_columns;
    for (const auto & column : physical_columns)
        if (!covered_columns.contains(column.name) && !is_measure(column))
            offending_columns.push_back(column.name);

    if (offending_columns.empty())
        return;

    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Column(s) {} of the AggregatingMergeTree table are neither part of the sorting key nor aggregate "
        "measures (AggregateFunction or SimpleAggregateFunction). During background merges, rows with the "
        "same value of the sorting key are collapsed into one, so these columns keep an arbitrary value, "
        "which silently produces wrong results for queries that GROUP BY or filter on them. Add them to the "
        "sorting key (ORDER BY), or set 'allow_dimensions_outside_sorting_key = 1' if this is intentional "
        "(for example, when the columns are functionally dependent on the sorting key).",
        boost::algorithm::join(offending_columns, ", "));
}

void MergeTreeData::MergingParams::check(const MergeTreeSettings & settings, const StorageInMemoryMetadata & metadata, bool sanity_checks) const
{
    const auto columns = metadata.getColumns().getAllPhysical();

    if (!is_deleted_column.empty() && mode != MergingParams::Replacing)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "is_deleted column for MergeTree cannot be specified in modes except Replacing.");

    if (!sign_column.empty() && mode != MergingParams::Collapsing && mode != MergingParams::VersionedCollapsing)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Sign column for MergeTree cannot be specified "
                        "in modes except Collapsing or VersionedCollapsing.");

    if (!version_column.empty() && mode != MergingParams::Replacing && mode != MergingParams::VersionedCollapsing)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Version column for MergeTree cannot be specified "
                        "in modes except Replacing or VersionedCollapsing.");

    if (!columns_to_sum.empty() && mode != MergingParams::Summing && mode != MergingParams::Coalescing)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "List of columns to sum for MergeTree cannot be specified in all modes except Summing.");

    /// The sign, version and is_deleted columns may be subcolumns, except in VersionedCollapsing mode,
    /// which adds its version column to the sorting key.
    auto find_column = [this, &metadata](const String & column_name)
    {
        if (mode == MergingParams::VersionedCollapsing)
            return metadata.getColumns().tryGetPhysical(column_name);
        return metadata.getColumns().tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column_name);
    };

    /// Check that if the sign column is needed, it exists and is of type Int8.
    auto check_sign_column = [this, &find_column](bool is_optional, const std::string & storage)
    {
        if (sign_column.empty())
        {
            if (is_optional)
                return;

            throw Exception(ErrorCodes::LOGICAL_ERROR, "Sign column for storage {} is empty", storage);
        }

        auto column = find_column(sign_column);
        if (!column)
            throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "Sign column {} does not exist in table declaration.", sign_column);

        if (!typeid_cast<const DataTypeInt8 *>(column->type.get()))
            throw Exception(ErrorCodes::BAD_TYPE_OF_FIELD, "Sign column ({}) for storage {} must have type Int8. "
                    "Provided column of type {}.", sign_column, storage, column->type->getName());
    };

    /// that if the version_column column is needed, it exists and is of unsigned integer type.
    auto check_version_column = [this, &find_column](bool is_optional, const std::string & storage)
    {
        if (version_column.empty())
        {
            if (is_optional)
                return;

            throw Exception(ErrorCodes::LOGICAL_ERROR, "Version column for storage {} is empty", storage);
        }

        auto column = find_column(version_column);
        if (!column)
            throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "Version column {} does not exist in table declaration.", version_column);

        if (!column->type->canBeUsedAsVersion())
            throw Exception(ErrorCodes::BAD_TYPE_OF_FIELD,
                            "The column {} cannot be used as a version column for storage {} because it is "
                            "of type {} (must be of an integer type or of type Date/DateTime/DateTime64)",
                            version_column, storage, column->type->getName());
    };

    /// Check that if the is_deleted column is needed, it exists and is of type UInt8. If exist, version column must be defined too but version checks are not done here.
    auto check_is_deleted_column = [this, &find_column](bool is_optional, const std::string & storage)
    {
        if (is_deleted_column.empty())
        {
            if (is_optional)
                return;

            throw Exception(ErrorCodes::LOGICAL_ERROR, "`is_deleted` ({}) column for storage {} is empty", is_deleted_column, storage);
        }

        if (version_column.empty() && !is_optional)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Version column ({}) for storage {} is empty while is_deleted ({}) is not.",
                            version_column, storage, is_deleted_column);

        auto column = find_column(is_deleted_column);
        if (!column)
            throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "is_deleted column {} does not exist in table declaration.", is_deleted_column);

        if (!typeid_cast<const DataTypeUInt8 *>(column->type.get()))
            throw Exception(ErrorCodes::BAD_TYPE_OF_FIELD, "is_deleted column ({}) for storage {} must have type UInt8. Provided column of type {}.",
                            is_deleted_column, storage, column->type->getName());
    };


    if (mode == MergingParams::Collapsing)
        check_sign_column(false, "CollapsingMergeTree");

    if (mode == MergingParams::Summing || mode == MergingParams::Coalescing)
    {
        auto columns_to_sum_sorted = columns_to_sum;
        std::sort(columns_to_sum_sorted.begin(), columns_to_sum_sorted.end());
        if (const auto it = std::adjacent_find(columns_to_sum_sorted.begin(), columns_to_sum_sorted.end()); it != columns_to_sum_sorted.end())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Column {} is listed multiple times in the list of columns to sum", *it);

        /// If columns_to_sum are set, then check that such columns exist.
        for (const auto & column_to_sum : columns_to_sum)
        {
            auto check_column_to_sum_exists = [& column_to_sum](const NameAndTypePair & name_and_type)
            {
                return column_to_sum == Nested::extractTableName(name_and_type.name);
            };
            if (columns.end() == std::find_if(columns.begin(), columns.end(), check_column_to_sum_exists))
                throw Exception(
                    ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
                    "Column {} listed in columns to sum does not exist in table declaration.",
                    column_to_sum);
        }

        auto allow_columns_in_partition_or_order_key = mode == MergingParams::Summing
            ? settings[MergeTreeSetting::allow_summing_columns_in_partition_or_order_key]
            : settings[MergeTreeSetting::allow_coalescing_columns_in_partition_or_order_key];

        /// Check that summing columns are not in partition key
        if (!allow_columns_in_partition_or_order_key && metadata.isPartitionKeyDefined())
        {
            auto partition_key_columns = metadata.getPartitionKey().expression->getRequiredColumns();
            std::sort(partition_key_columns.begin(), partition_key_columns.end());

            Names names_intersection;
            std::set_intersection(columns_to_sum_sorted.begin(), columns_to_sum_sorted.end(),
                                  partition_key_columns.begin(), partition_key_columns.end(),
                                  std::back_inserter(names_intersection));

            if (!names_intersection.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Columns: {} listed both in columns to sum and in partition key. "
                "That is not allowed.", boost::algorithm::join(names_intersection, ", "));
        }

        /// Check that summing columns are not in sorting key.
        if (!allow_columns_in_partition_or_order_key && metadata.isSortingKeyDefined())
        {
            auto sorting_key_columns = metadata.getSortingKey().expression->getRequiredColumns();
            std::sort(sorting_key_columns.begin(), sorting_key_columns.end());

            Names names_intersection;
            std::set_intersection(columns_to_sum_sorted.begin(), columns_to_sum_sorted.end(),
                                  sorting_key_columns.begin(), sorting_key_columns.end(),
                                  std::back_inserter(names_intersection));

            if (!names_intersection.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Columns: {} listed both in columns to sum and in sorting key. "
                "That is not allowed.", boost::algorithm::join(names_intersection, ", "));
        }
    }

    if (mode == MergingParams::Replacing)
    {
        if (!version_column.empty() && version_column == is_deleted_column)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The version and is_deleted column cannot be the same column ({})", version_column);

        check_is_deleted_column(true, "ReplacingMergeTree");
        check_version_column(true, "ReplacingMergeTree");
    }

    if (mode == MergingParams::VersionedCollapsing)
    {
        if (!version_column.empty() && version_column == sign_column)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The version and sign column cannot be the same column ({})", version_column);

        check_sign_column(false, "VersionedCollapsingMergeTree");
        check_version_column(false, "VersionedCollapsingMergeTree");
    }

    if (allow_tuple_element_aggregation)
        checkTupleElementAggregationConstraints(metadata);

    /// Reject AggregatingMergeTree schemas where a non-key, non-measure column would be silently
    /// collapsed during merges. Only on table creation, so existing tables keep loading. When
    /// `allow_tuple_element_aggregation` is enabled, Tuple sub-columns are aggregated independently and a
    /// plain column can be a measure, so the column-level check does not apply.
    if (mode == MergingParams::Aggregating && sanity_checks && !allow_tuple_element_aggregation
        && !settings[MergeTreeSetting::allow_dimensions_outside_sorting_key])
        checkDimensionsAreInSortingKey(metadata);

    /// TODO Checks for Graphite mode.
}

[[clang::no_destroy]] const Names MergeTreeData::virtuals_useful_for_filter = {"_part", "_partition_id", "_part_uuid", "_partition_value", "_part_data_version", "_disk_name"};

Block MergeTreeData::getHeaderWithVirtualsForFilter(const StorageMetadataPtr & metadata) const
{
    const auto & columns = metadata->getColumns();
    Block header;
    const auto & virtuals_desc = metadata->virtuals;
    for (const auto & name : virtuals_useful_for_filter)
    {
        if (columns.hasPhysical(name))
            continue;
        if (auto column = virtuals_desc.tryGet(name, VirtualsKind::All, VirtualsMaterializationPlace::Reader))
            header.insert({column->type->createColumn(), column->type, name});
    }

    return header;
}

Block MergeTreeData::getBlockWithVirtualsForFilter(
    const StorageMetadataPtr & metadata, const RangesInDataParts & parts, bool ignore_empty) const
{
    auto block = getHeaderWithVirtualsForFilter(metadata);

    for (const auto & part : parts)
    {
        if (ignore_empty && part.data_part->isEmpty())
            continue;

        for (auto & column : block)
        {
            auto field = getFieldForConstVirtualColumn(column.name, *part.data_part);
            auto mutable_column = IColumn::mutate(std::move(column.column));
            mutable_column->insert(field);
            column.column = std::move(mutable_column);
        }
    }

    return block;
}


std::optional<UInt64> MergeTreeData::totalRowsByPartitionPredicateImpl(
    const ActionsDAG & filter_actions_dag, ContextPtr local_context, const RangesInDataParts & parts, const DeleteBitmapSnapshot * uk_read_snapshot) const
{
    chassert(!hasUniqueKey() || uk_read_snapshot);

    if (parts.empty())
        return 0;

    auto metadata_snapshot = getInMemoryMetadataPtr(local_context, false);
    auto virtual_columns_block = getBlockWithVirtualsForFilter(metadata_snapshot, {parts[0]});

    auto filter_dag = VirtualColumnUtils::splitFilterDagForAllowedInputs(
        filter_actions_dag.getOutputs().at(0), nullptr, local_context, /*allow_partial_result=*/false);
    if (!filter_dag)
        return {};

    /// Generate valid expressions for filtering.
    /// The surviving rows are mapped back to parts by their name, so a physical column named
    /// `_part` shadowing the virtual one - which leaves it out of the block, see
    /// `getHeaderWithVirtualsForFilter` - makes the filtering by virtual columns unavailable.
    bool valid = virtual_columns_block.has("_part");
    for (const auto * input : filter_dag->getInputs())
        if (!virtual_columns_block.has(input->result_name))
            valid = false;

    ActionsDAGWithInversionPushDown inverted_dag(filter_dag->getOutputs().front(), local_context, /* boolean_context */ true);

    PartitionPruner partition_pruner(
        metadata_snapshot,
        inverted_dag,
        local_context,
        true /* strict */,
        !local_context->getSettingsRef()[Setting::use_partition_pruning] /* skip_analysis */);

    if (partition_pruner.isUseless() && !valid)
        return {};

    std::unordered_set<String> part_values;
    if (valid)
    {
        virtual_columns_block = getBlockWithVirtualsForFilter(metadata_snapshot, parts);
        VirtualColumnUtils::filterBlockWithExpression(
            VirtualColumnUtils::buildFilterExpression(std::move(*filter_dag), local_context), virtual_columns_block);
        part_values = VirtualColumnUtils::extractSingleValueFromBlock<String>(virtual_columns_block, "_part");
        if (part_values.empty())
            return 0;
    }
    // At this point, empty `part_values` means all parts.

    size_t res = 0;
    for (const auto & part : parts)
    {
        if ((part_values.empty() || part_values.contains(part.data_part->name))
            && !partition_pruner.canBePruned(*part.data_part))
            res += uk_read_snapshot ? uk_read_snapshot->liveRows(*part.data_part) : part.data_part->rows_count;
    }
    return res;
}

String MergeTreeData::MergingParams::getModeName() const
{
    switch (mode)
    {
        case Ordinary:      return "";
        case Collapsing:    return "Collapsing";
        case Summing:       return "Summing";
        case Aggregating:   return "Aggregating";
        case Replacing:     return "Replacing";
        case Graphite:      return "Graphite";
        case VersionedCollapsing: return "VersionedCollapsing";
        case Coalescing:    return "Coalescing";
    }
}

Int64 MergeTreeData::getMaxBlockNumber() const
{
    auto lock = readLockParts();

    Int64 max_block_num = 0;
    for (const DataPartPtr & part : data_parts_by_info)
        max_block_num = std::max({max_block_num, part->info.max_block, part->info.mutation});

    return max_block_num;
}

void MergeTreeData::PartLoadingTree::add(const MergeTreePartInfo & info, const String & name, const DiskPtr & disk)
{
    auto & current_ptr = root_by_partition[info.getPartitionId()];
    if (!current_ptr)
        current_ptr = std::make_shared<Node>(MergeTreePartInfo{}, "", disk);

    /// Possible rollback states for a part, determined from txn_version.txt on disk and, when the
    /// on-disk CSN is still Tx::UnknownCSN, from TransactionManager.
    ///
    /// Resolution is eager (not deferred to loadDataPart) because loadDataPart only runs on
    /// top-level nodes of the loading tree. If we leave an incoming committed peer out of the tree
    /// when the existing tree-resident part has an unresolved CSN, and loadDataPart later resolves
    /// the existing part to RolledBackCSN, the incoming part is permanently lost for this startup.
    ///
    /// The TransactionManager lookup follows the same logic as `VersionMetadata::tryGetCSN`: if the tid
    /// has no CSN and no running transaction, treat it as rolled back. The only residual ambiguous
    /// case is "committed long ago and pruned past tail_ptr without the on-disk CSN being flushed
    /// back" — this is a rare corruption-class state and is resolved here as RolledBack, which
    /// favors keeping the unambiguously committed peer.
    enum class RollbackStatus
    {
        RolledBack,  /// definitively rolled back
        Committed,   /// definitively committed
        NoMetadata,  /// txn_version.txt does not exist → non-transactional part
        UnknownCSN,  /// transaction is still running and creation_csn is not yet known
        Unreadable,  /// file exists but could not be parsed → corruption or partial write in progress
    };

    auto read_txn_status = [&](const String & part_name, const DiskPtr & part_disk) -> RollbackStatus
    {
        if (relative_data_path.empty())
            return RollbackStatus::NoMetadata;

        auto version_path = fs::path(relative_data_path) / part_name / VersionMetadata::TXN_VERSION_METADATA_FILE_NAME;
        if (!part_disk->existsFile(pathToGenericString(version_path)))
        {
            /// Mirror VersionMetadataOnDisk::loadMetadata: a lone txn_version.txt.tmp (no final
            /// txn_version.txt) means the creating transaction never renamed its metadata into place,
            /// i.e. it was interrupted before commit. Such a part is rolled back, so classify it as
            /// such here too — otherwise it would be treated as a non-transactional part and an
            /// intersecting committed peer would fall through to the LOGICAL_ERROR path below.
            auto tmp_version_path = fs::path(relative_data_path) / part_name / VersionMetadata::TMP_TXN_VERSION_METADATA_FILE_NAME;
            if (part_disk->existsFile(pathToGenericString(tmp_version_path)))
                return RollbackStatus::RolledBack;
            return RollbackStatus::NoMetadata;
        }

        try
        {
            VersionInfo version_info;
            auto buf = part_disk->readFile(pathToGenericString(version_path), ReadSettings{});
            version_info.readFromBuffer(*buf, /*one_line=*/false);

            CSN csn = version_info.creation_csn;
            if (csn == Tx::RolledBackCSN)
                return RollbackStatus::RolledBack;
            if (csn != Tx::UnknownCSN)
                return RollbackStatus::Committed;

            /// On-disk CSN is unresolved — consult TransactionManager (mirrors VersionMetadata::tryGetCSN).
            csn = TransactionManager::getCSN(version_info.creation_tid);
            if (!csn
                && TransactionManager::instance().tryGetRunningTransaction(version_info.creation_tid.getHash()) == nullptr)
            {
                csn = TransactionManager::getCSN(version_info.creation_tid);  /// re-check after the race window
                if (!csn)
                    return RollbackStatus::RolledBack;
            }
            if (csn == Tx::RolledBackCSN)
                return RollbackStatus::RolledBack;
            if (csn)
                return RollbackStatus::Committed;

            return RollbackStatus::UnknownCSN;
        }
        catch (...)
        {
            tryLogCurrentException(getLogger("MergeTreeData"), fmt::format("Failed to read version metadata for part {}", part_name));
            return RollbackStatus::Unreadable;
        }
    };

    auto * current = current_ptr.get();

    /// Replace a superseded node (rolled back, or in flight while the incoming peer is committed)
    /// with the incoming committed peer in the intersection case: erase the victim, then re-insert
    /// its orphans and the incoming part sorted by (level, mutation) descending so that covering
    /// parts are added before the parts they contain. The containment case doesn't need this —
    /// `loadDataPartsFromDisk` promotes orphans of any top-level part demoted to Outdated.
    auto evict_and_reinsert = [&](auto victim_iter, std::string_view reason)
    {
        LOG_INFO(
            getLogger("MergeTreeData"),
            "Removing {} part {} from loading tree (its descendants and incoming part {} will be re-inserted)",
            reason,
            victim_iter->second->name,
            name);
        std::vector<std::tuple<MergeTreePartInfo, String, DiskPtr>> to_reinsert;
        std::function<void(const NodePtr &)> collect = [&](const NodePtr & node)
        {
            to_reinsert.emplace_back(node->info, node->name, node->disk);
            for (const auto & [_, cn] : node->children)
                collect(cn);
        };
        for (const auto & [_, cn] : victim_iter->second->children)
            collect(cn);
        to_reinsert.emplace_back(info, name, disk);
        std::sort(to_reinsert.begin(), to_reinsert.end(), [](const auto & a, const auto & b)
        {
            return std::tie(std::get<0>(a).level, std::get<0>(a).mutation)
                 > std::tie(std::get<0>(b).level, std::get<0>(b).mutation);
        });
        current->children.erase(victim_iter);
        for (auto & [oi, on, od] : to_reinsert)
            add(oi, on, od);
    };

    while (true)
    {
        auto it = current->children.lower_bound(info);
        if (it != current->children.begin())
        {
            auto prev = std::prev(it);
            const auto & prev_info = prev->first;

            if (prev_info.contains(info))
            {
                current = prev->second.get();
                continue;
            }
            if (!prev_info.isDisjoint(info))
            {
                const auto incoming_status = read_txn_status(name, disk);
                const auto existing_status = read_txn_status(prev->second->name, prev->second->disk);

                if (incoming_status == RollbackStatus::Unreadable || existing_status == RollbackStatus::Unreadable)
                    throw Exception(ErrorCodes::CORRUPTED_DATA,
                        "Part {} intersects previous part {} and the transaction metadata of at least one"
                        " of them could not be read. This indicates disk corruption or a partial write.",
                        name, prev->second->name);

                if (incoming_status == RollbackStatus::RolledBack)
                {
                    /// The incoming part is from a rolled-back transaction; skip it regardless of the
                    /// existing part's status (covers both the committed-existing and both-rolled-back cases).
                    LOG_INFO(
                        getLogger("MergeTreeData"),
                        "Skipping rolled-back part {} (intersects part {})",
                        name,
                        prev->second->name);
                    return;
                }
                if (existing_status == RollbackStatus::RolledBack)
                {
                    evict_and_reinsert(prev, "rolled-back");
                    return;
                }
                if (incoming_status == RollbackStatus::UnknownCSN || existing_status == RollbackStatus::UnknownCSN)
                {
                    /// At least one part is still being created by a running transaction (TransactionManager
                    /// has no CSN and `tryGetRunningTransaction` returned non-null in `read_txn_status`).
                    /// Two intersecting parts can never both commit, so when the incoming part is already
                    /// definitive (committed or non-transactional) and the existing tree-resident part is
                    /// still in flight, the in-flight part is bound to roll back: evict it and keep the
                    /// incoming part rather than risk losing committed data. Otherwise the incoming part is
                    /// the in-flight one (or both are), so skip it and let a later load settle the intersection.
                    if (existing_status == RollbackStatus::UnknownCSN && incoming_status != RollbackStatus::UnknownCSN)
                    {
                        evict_and_reinsert(prev, "in-flight (superseded by a committed intersecting part)");
                        return;
                    }
                    LOG_WARNING(
                        getLogger("MergeTreeData"),
                        "Skipping part {} (intersects part {}): transaction is still in flight",
                        name,
                        prev->second->name);
                    return;
                }

                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Part {} intersects previous part {}. It is a bug or a result of manual intervention",
                    name, prev->second->name);
            }
        }

        if (it != current->children.end())
        {
            const auto & next_info = it->first;

            if (next_info.contains(info))
            {
                current = it->second.get();
                continue;
            }
            if (!next_info.isDisjoint(info))
            {
                const auto incoming_status = read_txn_status(name, disk);
                const auto existing_status = read_txn_status(it->second->name, it->second->disk);

                if (incoming_status == RollbackStatus::Unreadable || existing_status == RollbackStatus::Unreadable)
                    throw Exception(ErrorCodes::CORRUPTED_DATA,
                        "Part {} intersects next part {} and the transaction metadata of at least one"
                        " of them could not be read. This indicates disk corruption or a partial write.",
                        name, it->second->name);

                if (incoming_status == RollbackStatus::RolledBack)
                {
                    LOG_INFO(
                        getLogger("MergeTreeData"),
                        "Skipping rolled-back part {} (intersects part {})",
                        name,
                        it->second->name);
                    return;
                }
                if (existing_status == RollbackStatus::RolledBack)
                {
                    evict_and_reinsert(it, "rolled-back");
                    return;
                }
                if (incoming_status == RollbackStatus::UnknownCSN || existing_status == RollbackStatus::UnknownCSN)
                {
                    /// See the equivalent branch in the `prev` arm above.
                    if (existing_status == RollbackStatus::UnknownCSN && incoming_status != RollbackStatus::UnknownCSN)
                    {
                        evict_and_reinsert(it, "in-flight (superseded by a committed intersecting part)");
                        return;
                    }
                    LOG_WARNING(
                        getLogger("MergeTreeData"),
                        "Skipping part {} (intersects part {}): transaction is still in flight",
                        name,
                        it->second->name);
                    return;
                }

                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Part {} intersects next part {}. It is a bug or a result of manual intervention",
                    name, it->second->name);
            }
        }

        current->children.emplace(info, std::make_shared<Node>(info, name, disk));
        break;
    }
}

template <typename Func>
void MergeTreeData::PartLoadingTree::traverse(bool recursive, Func && func)
{
    std::function<void(const NodePtr &)> traverse_impl = [&](const auto & node)
    {
        func(node);
        if (recursive)
            for (const auto & [_, child] : node->children)
                traverse_impl(child);
    };

    for (const auto & elem : root_by_partition)
        for (const auto & [_, node] : elem.second->children)
            traverse_impl(node);
}


MergeTreeData::PartLoadingTree
MergeTreeData::PartLoadingTree::build(PartLoadingInfos nodes, const String & relative_data_path_)
{
    std::sort(nodes.begin(), nodes.end(), [](const auto & lhs, const auto & rhs)
    {
        return std::tie(lhs.info.level, lhs.info.mutation) > std::tie(rhs.info.level, rhs.info.mutation);
    });

    PartLoadingTree tree;
    tree.relative_data_path = relative_data_path_;
    for (const auto & [info, name, disk] : nodes)
        tree.add(info, name, disk);
    return tree;
}

static std::optional<size_t> calculatePartSizeSafe(
    const MergeTreeData::DataPartPtr & part, const LoggerPtr & log)
{
    try
    {
        return part->getDataPartStorage().calculateTotalSizeOnDisk();
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format("while calculating part size {} on path {}",
            part->name, part->getDataPartStorage().getRelativePath()));
        return {};
    }
}

static void preparePartForRemoval(const MergeTreeMutableDataPartPtr & part)
{
    part->remove_time.store(part->modification_time, std::memory_order_relaxed);
    auto current_version_info = part->version->getInfo();
    if (current_version_info.creation_csn != Tx::RolledBackCSN && ///
        current_version_info.creation_csn != Tx::NonTransactionalCSN && ///
        current_version_info.removal_tid.isEmpty())
    {
        /// It's possible that covering part was created without transaction,
        /// but if covered part was created with transaction,
        /// then it must have removal tid in metadata file.
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Data part {} is Outdated with info {} and has creation TID and CSN, but does not have removal tid. "
            "It's a bug or a result of manual intervention.",
            part->name,
            current_version_info.toString(/*one_line=*/true));
    }

    /// Explicitly set remove_tid for parts w/o transaction (i.e. w/o txn_version.txt)
    /// to avoid keeping part forever (see VersionMetadata::canBeRemoved())
    /// Under `leader_election`, a follower also sets the removal TID in memory, so that the part can
    /// be removed once this node takes over, but it is not persisted: `VersionMetadataOnDisk::storeInfoUnlocked`
    /// does not write non-transactional version metadata unless `mayMutateSharedStorage`.
    if (!current_version_info.isRemoved())
    {
        TransactionInfoContext transaction_context{part->storage.getStorageID(), part->name};
        part->version->setAndStoreNonTransactionalRemovalTID(LockKind::REMOVAL, transaction_context);
    }
}

/// A part covered by an `Active` part has been removed even when its removal TID is not on disk: a commit makes
/// the covering part durable before `MergeTreeTransaction::addNewPartAndRemoveCovered` stores the TID.
static void completeRemovalOfCoveredPart(
    const MergeTreeMutableDataPartPtr & part,
    bool covering_part_is_non_transactional,
    const String & covering_part_name,
    const LoggerPtr & log)
{
    auto current_version_info = part->version->getInfo();

    /// `Tx::NonTransactionalTID` marks a removal visible from the beginning of time: truthful only for an unremoved part
    /// created by a committed transaction and covered by a non-transactional part. Other states keep failing the check above.
    if (current_version_info.isRemoved())
        return;

    if (!current_version_info.isCreated() || current_version_info.creation_tid.isNonTransactional()
        || current_version_info.creation_tid.local_tid <= Tx::MaxReservedLocalTID)
        return;

    if (!covering_part_is_non_transactional)
        return;

    LOG_WARNING(
        log,
        "Part {} is covered by {}, which was created without a transaction, but its removal TID was not stored: {}. "
        "Completing the interrupted removal",
        part->name,
        covering_part_name,
        current_version_info.toString(/*one_line=*/true));

    TransactionInfoContext transaction_context{part->storage.getStorageID(), part->name};
    part->version->setAndStoreNonTransactionalRemovalTID(LockKind::REMOVAL, transaction_context);
}

static constexpr size_t loading_parts_initial_backoff_ms = 100;
static constexpr size_t loading_parts_max_backoff_ms = 5000;
static constexpr size_t loading_parts_max_tries = 3;

void MergeTreeData::loadUnexpectedDataPart(UnexpectedPartLoadState & state)
{
    const MergeTreePartInfo & part_info = state.loading_info->info;
    const String & part_name = state.loading_info->name;
    const DiskPtr & part_disk_ptr = state.loading_info->disk;
    LOG_TRACE(log, "Loading unexpected part {} from disk {}", part_name, part_disk_ptr->getName());

    /// Same rationale as `loadDataPart`: the volume / storage objects live for the part's lifetime.
    ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());

    LoadPartResult res;
    auto single_disk_volume = std::make_shared<SingleDiskVolume>("volume_" + part_name, part_disk_ptr, 0);
    auto data_part_storage = std::make_shared<DataPartStorageOnDiskFull>(single_disk_volume, relative_data_path, part_name);
    String part_path = pathToGenericString(fs::path(relative_data_path) / part_name);

    try
    {
        state.part = getDataPartBuilder(part_name, single_disk_volume, part_name, getReadSettings(), PartDirIntent::OpenExisting)
            .withPartInfo(part_info)
            .withPartFormatFromDisk()
            .build();

        state.part->loadRowsCountFileForUnexpectedPart();
    }
    catch (...)
    {
        LOG_DEBUG(log, "Failed to load unexpected data part {} with exception: {}", part_name, getExceptionMessage(std::current_exception(), false));
        if (!state.part)
        {
            /// Build a fake part and mark it as broken in case of filesystem error.
            /// If the error impacts part directory instead of single files,
            /// an exception will be thrown during detach and silently ignored.
            state.part = getDataPartBuilder(part_name, single_disk_volume, part_name, getReadSettings(), PartDirIntent::OpenExisting)
                .withPartStorageType(MergeTreeDataPartStorageType::Full)
                .withPartType(MergeTreeDataPartType::Wide)
                .build();
        }

        state.is_broken = true;
        tryLogCurrentException(log, fmt::format("while loading unexpected part {} on path {}", part_name, part_path));
    }
}

MergeTreeData::LoadPartResult MergeTreeData::loadDataPart(
    const MergeTreePartInfo & part_info,
    const String & part_name,
    const DiskPtr & part_disk_ptr,
    const PartLoadingTree::NodePtr & part_loading_node,
    MergeTreeDataPartState to_state,
    DB::SharedMutex & part_loading_mutex,
    bool is_last_attempt,
    const std::optional<String> * expected_shared_storage_incarnation)
{
    auto component_guard = Coordination::setCurrentComponent("MergeTreeData::loadDataPart");
    LOG_TRACE(log, "Loading {} part {} from disk {}", magic_enum::enum_name(to_state), part_name, part_disk_ptr->getName());

    LoadPartResult res;

    /// The per-part `SingleDiskVolume` is stored on the resulting part and shares its lifetime, so
    /// create it in the dedicated MergeTree arena. The storage wrapper the part actually keeps is
    /// created (and arena-routed) by the builder's `getPartStorageByType`; `build()` and
    /// `loadColumnsChecksumsIndexes` below run OUTSIDE this scope on purpose: `build()` re-enters the
    /// arena itself for the part object, while the metadata load's transient parse / consistency
    /// scratch belongs in the default per-CPU arenas (it re-enters the arena only for the persistent
    /// metadata it caches).
    VolumePtr single_disk_volume;
    {
        ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
        single_disk_volume = std::make_shared<SingleDiskVolume>("volume_" + part_name, part_disk_ptr, 0);
    }

    String part_path = pathToGenericString(fs::path(relative_data_path) / part_name);

    /// Ignore broken parts that can appear as a result of hard server restart.
    auto mark_broken = [&]
    {
        if (!res.part)
        {
            /// Build a fake part and mark it as broken in case of filesystem error.
            /// If the error impacts part directory instead of single files,
            /// an exception will be thrown during detach and silently ignored.
            res.part = getDataPartBuilder(part_name, single_disk_volume, part_name, getReadSettings(), PartDirIntent::OpenExisting)
                .withPartStorageType(MergeTreeDataPartStorageType::Full)
                .withPartType(MergeTreeDataPartType::Wide)
                .build();
        }

        res.is_broken = true;
        tryLogCurrentException(log, fmt::format("while loading part {} on path {}", part_name, part_path));

        res.size_of_part = calculatePartSizeSafe(res.part, log.load());
        auto part_size_str = res.size_of_part ? formatReadableSizeWithBinarySuffix(*res.size_of_part) : "failed to calculate size";

        LOG_ERROR(log,
            "Detaching broken part {} (size: {}). "
            "If it happened after update, it is likely because of backward incompatibility. "
            "You need to resolve this manually",
            fs::path(getFullPathOnDisk(part_disk_ptr)) / part_name, part_size_str);
    };

    /// A persistent I/O error cannot be told from a damaged disk, so only the last attempt marks the part broken on it.
    /// Same for a not-found, which cannot be told from a deleted object, but only for an Active part: the other states'
    /// callers handle a throw their own way (`loadOutdatedDataParts` terminates the server).
    auto should_rethrow = [&](std::exception_ptr exception_ptr)
    {
        return isRetryableException(exception_ptr) || (!is_last_attempt && isIOErrorException(exception_ptr))
            || (!is_last_attempt && to_state == DataPartState::Active && isObjectStorageNotFoundException(exception_ptr));
    };

    /// The directory can be removed or replaced while it is being loaded: a follower does not protect the
    /// leader's `Outdated` source parts, so the leader may clean one up, and the next disk refresh of the follower
    /// drops its mapping, at any point below, starting with the builder, which reads the archive of a `Packed`
    /// part. Any failure of a load that was queued with an identity is then checked against the current identity
    /// of the directory: if it changed (or the directory is gone), the request is stale, like a directory replaced
    /// before the load, instead of a broken part or a fatal error. A directory with an unchanged identity keeps the
    /// usual handling of the failure. The identity is read by the disk and path, so that the check works before a
    /// part object has been constructed.
    auto is_stale_request = [&]
    {
        if (!expected_shared_storage_incarnation)
            return false;

        if (getPartDirectorySharedStorageIncarnation(part_disk_ptr->getName(), part_path) == *expected_shared_storage_incarnation)
            return false;

        LOG_INFO(log, "Part {} in directory {} was removed or replaced by another directory with the same name while it "
            "was loading, skipping it. Error: {}", part_name, fs::path(getFullPathOnDisk(part_disk_ptr)) / part_name,
            getCurrentExceptionMessage(/*with_stacktrace=*/ false));
        res.is_replaced_directory = true;
        return true;
    };

    /// The identity of the directory is taken before anything is read from it, so that it is never newer than the
    /// data: the builder below already looks at the files of the directory to tell the format of the part, and reads
    /// the index of the archive of a `Packed` part. The part is bound to this identity as soon as it is built, and
    /// the check that follows proves that the builder read the same directory, because an identity never comes back
    /// to a name. Taking the identity after the builder could bind the part to a directory that replaced the one
    /// the builder read, and then every later check would compare the replacement with itself.
    const bool record_shared_storage_incarnation = (*getSettings())[MergeTreeSetting::leader_election];
    std::optional<String> shared_storage_incarnation;
    if (record_shared_storage_incarnation)
        shared_storage_incarnation = getPartDirectorySharedStorageIncarnation(part_disk_ptr->getName(), part_path);

    try
    {
        res.part = getDataPartBuilder(part_name, single_disk_volume, part_name, getReadSettings(), PartDirIntent::OpenExisting)
            .withPartInfo(part_info)
            .withPartFormatFromDisk()
            .build();

        if (record_shared_storage_incarnation)
        {
            res.part->setSharedStorageIncarnation(shared_storage_incarnation);
            res.part->getDataPartStorage().assertSharedStorageIdentityUnchanged();
        }
    }
    catch (...)
    {
        if (is_stale_request())
        {
            res.part.reset();
            return res;
        }

        /// Don't count the part as broken if there was a retryalbe error
        /// during loading, such as "not enough memory" or network error.
        if (should_rethrow(std::current_exception()))
            throw;

        LOG_DEBUG(log, "Failed to load data part {} with exception: {}", part_name, getExceptionMessage(std::current_exception(), false));
        mark_broken();
        return res;
    }

    /// The request described another directory with the same name, which was replaced since then (the block
    /// numbers are reused after the table becomes empty and restarts). The replacement is not this request's to
    /// install or retire: the follower refresh or the takeover scan loads it as a newly appeared part.
    if (expected_shared_storage_incarnation && res.part->shared_storage_incarnation != *expected_shared_storage_incarnation)
    {
        LOG_INFO(log, "Part {} in directory {} was replaced by another directory with the same name after it was queued "
            "for loading, skipping it", part_name, res.part->getDataPartStorage().getFullPath());
        res.is_replaced_directory = true;
        return res;
    }

    try
    {
        fiu_do_on(FailPoints::merge_tree_load_part_io_error,
        {
            ErrnoException::throwWithErrno(ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, EIO, "Injected I/O error while loading part {}", part_name);
        });
        /// A UNIQUE KEY part is checked on a read-only disk too: loaded without a delete bitmap that its `checksums.txt`
        /// lists, it would return the rows that bitmap deleted.
        res.part->loadColumnsChecksumsIndexes(require_part_metadata, !part_disk_ptr->isReadOnly() || hasUniqueKey());

        /// Every file was opened through the storage bound to the directory by `setSharedStorageIncarnation` above,
        /// and the storages of the projections were bound to the directories found under its name. Checking the
        /// directory once more, after all of that, proves that the projections belong to it.
        res.part->getDataPartStorage().assertSharedStorageIdentityUnchanged();

        /// Every directory that has a file has an identity. A part that was loaded without one found no files
        /// when it was opened and found them afterwards, so the directory appeared under its name in between.
        /// Such a part must not be used unbound: the load is retried, and then it sees the files from the start.
        if ((*getSettings())[MergeTreeSetting::leader_election]
            && res.part->getDataPartStorage().isStoredOnRemoteDisk() && !res.part->shared_storage_incarnation)
            throw Exception(ErrorCodes::DATA_PART_CHANGED_ON_SHARED_STORAGE,
                "The directory of part {} on the shared storage had no files when the part was opened, and has them now", part_name);
    }
    catch (...)
    {
        if (is_stale_request())
            return res;

        /// Don't count the part as broken if there was a retryalbe error
        /// during loading, such as "not enough memory" or network error.
        if (should_rethrow(std::current_exception()))
            throw;

        mark_broken();
        return res;
    }

    try
    {
        res.part->modification_time = part_disk_ptr->getLastModified(pathToGenericString(fs::path(relative_data_path) / part_name)).epochTime();
        res.part->version->loadAndUpdateMetadata();
    }
    catch (...)
    {
        if (is_stale_request())
            return res;
        throw;
    }

    if (res.part->wasInvolvedInTransaction())
    {
        auto current_version_info = res.part->version->getInfo();
        /// Deactivate part if creation was not committed or if removal was.
        if (current_version_info.creation_csn == Tx::RolledBackCSN || current_version_info.removal_csn)
        {
            preparePartForRemoval(res.part);
            to_state = DataPartState::Outdated;
        }
    }

    /// Above `setState`: a broken part's children are promoted only while it is not Active.
    try
    {
        loadUniqueKeyBitmaps(res.part);
    }
    catch (...)
    {
        if (is_stale_request())
            return res;

        if (should_rethrow(std::current_exception()))
            throw;

        mark_broken();
        return res;
    }

    /// Before the part is in `data_parts_indexes`, where a merge started by `startup` also stamps removal TIDs.
    /// Not under `leader_election`: the outdated parts are loaded by the servers that do not hold the lease too,
    /// and a part does not change its own files on the shared storage while it is loaded, whoever holds the lease.
    if (part_loading_node && !(*getSettings())[MergeTreeSetting::leader_election])
        completeRemovalOfCoveredPart(
            res.part, part_loading_node->covering_part_is_non_transactional, part_loading_node->covering_part_name,
            log.load());

    res.part->setState(to_state);

    /// The part that is already indexed under the same name. It is copied while `part_loading_mutex` is held:
    /// under `leader_election` the follower retirement passes may erase its index node concurrently with this
    /// load, so the iterator must not be dereferenced after the mutex is released.
    DataPartPtr existing_part;
    bool inserted = false;

    {
        std::lock_guard lock(part_loading_mutex);
        LOG_TEST(log, "loadDataPart: inserting {} into data_parts_indexes", res.part->getNameWithState());
        DataPartIteratorByInfo it;
        std::tie(it, inserted) = data_parts_indexes.insert(res.part);
        if (!inserted)
            existing_part = *it;
    }

    /// Remove duplicate parts with the same checksum.
    if (!inserted)
    {
        /// The request to load a part keeps only its name and disk, so it can outlive the directory it described:
        /// under `leader_election` a queued load of an outdated part may run after the follower refresh or the
        /// takeover scan has loaded a replacement directory with the same name (the block numbers are reused after
        /// the table becomes empty and restarts). The load then reads the directory of the indexed part itself.
        /// It is not a second copy of the part, so it must be neither removed nor treated as a conflict.
        if (existing_part->getDataPartStorage().getDiskName() == res.part->getDataPartStorage().getDiskName()
            && existing_part->getDataPartStorage().getRelativePath() == res.part->getDataPartStorage().getRelativePath())
        {
            LOG_INFO(log, "Part {} is already loaded from the same directory {}, skipping",
                res.part->name, res.part->getDataPartStorage().getFullPath());
            res.part->is_duplicate = true;
            res.is_duplicate_of_own_directory = true;
            return res;
        }

        if (existing_part->checksums.getTotalChecksumHex() == res.part->checksums.getTotalChecksumHex())
        {
            LOG_ERROR(log, "Duplicate part {}", res.part->getDataPartStorage().getFullPath());
            res.part->is_duplicate = true;
            /// Its links stay: the index is keyed by part info, so `dropPart` here would erase
            /// the live part's links too.
            return res;
        }

        throw Exception(ErrorCodes::DUPLICATE_DATA_PART, "Part {} already exists but with different checksums", res.part->name);
    }

    if (to_state == DataPartState::Active)
    {
        addPartContributionToDataVolume(res.part);
        addPartContributionToUncompressedBytesInPatches(res.part);
    }

    if (res.part->hasLightweightDelete())
        has_lightweight_delete_parts.store(true);

    LOG_TRACE(log, "Finished loading {} part {} on disk {}", magic_enum::enum_name(to_state), part_name, part_disk_ptr->getName());
    return res;
}

MergeTreeData::LoadPartResult MergeTreeData::loadDataPartWithRetries(
    const MergeTreePartInfo & part_info,
    const String & part_name,
    const DiskPtr & part_disk_ptr,
    const PartLoadingTree::NodePtr & part_loading_node,
    MergeTreeDataPartState to_state,
    DB::SharedMutex & part_loading_mutex,
    size_t initial_backoff_ms,
    size_t max_backoff_ms,
    size_t max_tries,
    const std::optional<String> * expected_shared_storage_incarnation)
{
    auto handle_exception = [&, this](const std::exception_ptr & exception_ptr, size_t try_no)
    {
        if (try_no + 1 == max_tries)
            throw;

        LOG_DEBUG(log,
            "Failed to load data part {} at try {} with retryable error: {}. Will retry in {} ms",
             part_name, try_no, getExceptionMessage(exception_ptr, false), initial_backoff_ms);

        std::this_thread::sleep_for(std::chrono::milliseconds(initial_backoff_ms));
        initial_backoff_ms = std::min(initial_backoff_ms * 2, max_backoff_ms);
    };

    for (size_t try_no = 0; try_no < max_tries; ++try_no)
    {
        try
        {
            return loadDataPart(
                part_info, part_name, part_disk_ptr, part_loading_node, to_state, part_loading_mutex,
                /*is_last_attempt=*/ try_no + 1 == max_tries, expected_shared_storage_incarnation);
        }
        catch (...)
        {
            if (isRetryableException(std::current_exception()) || isIOErrorException(std::current_exception())
                || (to_state == DataPartState::Active && isObjectStorageNotFoundException(std::current_exception())))
                handle_exception(std::current_exception(),try_no);
            else
                throw;
        }
    }
    UNREACHABLE();
}


std::vector<MergeTreeData::LoadPartResult> MergeTreeData::loadDataPartsFromDisk(PartLoadingTreeNodes & parts_to_load)
{
    const size_t num_parts = parts_to_load.size();

    LOG_TRACE(log, "Will load {} parts using up to {} threads", num_parts, getActivePartsLoadingThreadPool().get().getMaxThreads());

    /// Shuffle all the parts randomly to possible speed up loading them from JBOD.
    std::shuffle(parts_to_load.begin(), parts_to_load.end(), thread_local_rng);

    std::mutex part_select_mutex;
    DB::SharedMutex part_loading_mutex;

    std::vector<LoadPartResult> loaded_parts;

    ThreadPoolCallbackRunnerLocal<void> runner(getActivePartsLoadingThreadPool().get(), ThreadName::MERGETREE_LOAD_ACTIVE_PARTS);
    while (true)
    {
        bool are_parts_to_load_empty = false;
        {
            std::lock_guard lock(part_select_mutex);
            are_parts_to_load_empty = parts_to_load.empty();
        }

        if (are_parts_to_load_empty)
        {
            /// Wait for all scheduled tasks.
            runner.waitForAllToFinishAndRethrowFirstError();

            /// At this point it is possible, that some other parts appeared in the queue for processing (parts_to_load),
            /// because we added them from inside the pool.
            /// So we need to recheck it.
        }

        PartLoadingTree::NodePtr current_part;
        {
            std::lock_guard lock(part_select_mutex);
            if (parts_to_load.empty())
                break;

            current_part = parts_to_load.back();
            parts_to_load.pop_back();
        }

        /// Capturing by reference here is ok:
        /// part_loading_mutex, part_select_mutex, loaded_parts, parts_to_load are created before runner, so they will outlive it
        runner.enqueueAndKeepTrack(
            [this, &part_loading_mutex, &part_select_mutex, &loaded_parts, &parts_to_load, part = std::move(current_part)]()
            {
                /// Pass a separate mutex to guard the set of parts, because this lambda
                /// is called concurrently but with already locked @data_parts_mutex.
                auto res = loadDataPartWithRetries(
                    part->info, part->name, part->disk, /*part_loading_node=*/nullptr,
                    DataPartState::Active, part_loading_mutex, loading_parts_initial_backoff_ms,
                    loading_parts_max_backoff_ms, loading_parts_max_tries);

                part->is_loaded = true;
                bool is_active_part = res.part->getState() == DataPartState::Active;

                /// An `Active` part covers its whole subtree; a part that is not `Active` requeues its children below.
                if (is_active_part && !part->children.empty())
                {
                    auto covering_info = res.part->version->getInfo();
                    bool non_transactional = covering_info.creation_tid == Tx::NonTransactionalTID
                        && covering_info.creation_csn == Tx::NonTransactionalCSN;

                    std::function<void(const PartLoadingTree::NodePtr &)> mark_subtree
                        = [&](const PartLoadingTree::NodePtr & node)
                    {
                        node->covering_part_is_non_transactional = non_transactional;
                        node->covering_part_name = res.part->name;
                        for (const auto & [_, child] : node->children)
                            mark_subtree(child);
                    };

                    for (const auto & [_, node] : part->children)
                        mark_subtree(node);
                }

                /// If part is broken or duplicate or should be removed according to transaction
                /// and it has any covered parts then try to load them to replace this part.
                if (!is_active_part && !part->children.empty())
                {
                    std::lock_guard lock{part_select_mutex};
                    for (const auto & [_, node] : part->children)
                        parts_to_load.push_back(node);
                }

                {
                    std::lock_guard lock(part_loading_mutex);
                    loaded_parts.push_back(std::move(res));
                }
            }, Priority{0});
    }

    return loaded_parts;
}

bool MergeTreeData::isDiskEligibleForOrphanedPartsSearch(DiskPtr disk) const
{
    SearchOrphanedPartsDisks mode = (*getSettings())[MergeTreeSetting::search_orphaned_parts_disks];
    bool is_disk_eligible = !disk->isBroken() && !disk->isCustomDisk() && (mode == SearchOrphanedPartsDisks::ANY || (mode == SearchOrphanedPartsDisks::LOCAL && !disk->isRemote()));

    LOG_TRACE(log, "is disk {} eligible for search: {} (mode {})", disk->getName(), is_disk_eligible, mode);
    return is_disk_eligible;
}

/// Whether the transaction that created a part which failed to load is rolled back. False if that cannot be told.
static bool isCreationRolledBack(IMergeTreeDataPart & part, LoggerPtr log)
{
    try
    {
        part.version->loadAndUpdateMetadata();
        return part.version->getInfo().creation_csn == Tx::RolledBackCSN;
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format("while reading the transaction of broken part {}", part.name));
        return false;
    }
}

void MergeTreeData::loadDataParts(bool skip_sanity_checks, std::optional<std::unordered_set<std::string>> expected_parts)
{
    auto component_guard = Coordination::setCurrentComponent("MergeTreeData::loadDataParts");
    Stopwatch watch;
    LOG_DEBUG(log, "Loading data parts");

    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
    const auto settings = getSettings();

    auto disks = getStoragePolicy()->getDisks();

    if (!getStoragePolicy()->isDefaultPolicy() && !skip_sanity_checks && !(*settings)[MergeTreeSetting::disk].changed)
    {
        /// Check extra (AKA orpahned) parts on different disks, in order to not allow to miss data parts at undefined disks.
        std::unordered_set<String> defined_disk_names;

        /// A `cache` or `encrypted` disk and the disk it wraps can be put into different storage policies,
        /// but they list the same files, so a disk in the place of a disk of the policy is defined too.
        VectorWithMemoryTracking<DiskRoot> defined_disk_roots;

        for (const auto & disk_ptr : disks)
        {
            defined_disk_names.insert(disk_ptr->getName());
            if (auto disk_root = getDiskRoot(disk_ptr))
                defined_disk_roots.push_back(std::move(*disk_root));
        }

        std::unordered_set<String> skip_check_disks;
        for (const auto & [disk_name, disk] : getContext()->getDisksMap())
        {
            if (!isDiskEligibleForOrphanedPartsSearch(disk))
            {
                skip_check_disks.insert(disk_name);
                continue;
            }

            bool is_disk_defined = defined_disk_names.contains(disk_name);
            if (!is_disk_defined)
            {
                const auto disk_root = getDiskRoot(disk);
                is_disk_defined = disk_root && std::ranges::find(defined_disk_roots, *disk_root) != defined_disk_roots.end();
            }

            if (!is_disk_defined && disk->existsDirectory(relative_data_path))
            {
                for (const auto it = disk->iterateDirectory(relative_data_path); it->isValid(); it->next())
                {
                    if (!MergeTreePartInfo::tryParsePartName(it->name(), format_version))
                        continue; /// Cannot parse part name, some garbage on disk, just ignore it.
                    /// But we can't ignore valid part name on undefined disk.
                    throw Exception(
                        ErrorCodes::UNKNOWN_DISK,
                        "Part '{}' ({}) was found on disk '{}' which is not defined in the storage policy '{}' or broken"
                        " (defined disks: [{}], skipped disks: [{}])",
                        it->name(), it->path(), disk_name, getStoragePolicy()->getName(),
                        fmt::join(defined_disk_names, ", "), fmt::join(skip_check_disks, ", "));
                }
            }
        }
    }

    /// A read-only disk is written by another server, and the disk object outlives the tables that use it,
    /// so its metadata may be as old as its last refresh: reload it before listing the parts.
    /// (The disks of a table with `leader_election`, which are written by the leader, are reloaded
    /// by the constructor of `StorageMergeTree`, earlier than here.)
    for (const auto & disk_ptr : disks)
        if (!disk_ptr->isBroken() && disk_ptr->isReadOnly())
            disk_ptr->refresh(/*not_sooner_than_milliseconds=*/ 0);

    std::vector<PartLoadingTree::PartLoadingInfos> parts_to_load_by_disk(disks.size());
    std::vector<PartLoadingTree::PartLoadingInfos> unexpected_parts_to_load_by_disk(disks.size());

    /// Under `leader_election`, the identity of every listed directory (see `getPartDirectorySharedStorageIncarnation`),
    /// recorded right when the directory is listed, i.e. from the same view of the shared storage that establishes
    /// which parts cover which. The parts that end up queued for the asynchronous loading of outdated parts get the
    /// identity from here: looking it up only when they are queued, after the covering parts were loaded, could record
    /// the identity of a replacement written with the same name in the meantime (another table sharing the disk can
    /// refresh the disk-wide metadata), and the queued load would then retire that replacement as an old covered part.
    const bool record_shared_storage_incarnation = (*settings)[MergeTreeSetting::leader_election];
    std::vector<std::unordered_map<String, std::optional<String>>> listed_shared_storage_incarnations_by_disk(disks.size());

    ThreadPoolCallbackRunnerLocal<void> runner(getActivePartsLoadingThreadPool().get(), ThreadName::MERGETREE_LOAD_ACTIVE_PARTS);

    bool all_disks_are_readonly = true;
    for (size_t i = 0; i < disks.size(); ++i)
    {
        const auto & disk_ptr = disks[i];
        if (disk_ptr->isBroken())
            continue;
        if (!disk_ptr->isReadOnly())
            all_disks_are_readonly = false;

        auto & disk_parts = parts_to_load_by_disk[i];
        auto & unexpected_disk_parts = unexpected_parts_to_load_by_disk[i];
        auto & disk_listed_incarnations = listed_shared_storage_incarnations_by_disk[i];

        /// Capturing by references here is ok:
        /// expected_parts outlives runner
        /// unexpected_disk_parts references unexpected_parts_to_load_by_disk which outlives runner
        /// disk_parts references parts_to_load_by_disk which outlives runner
        /// disk_listed_incarnations references listed_shared_storage_incarnations_by_disk which outlives runner
        runner.enqueueAndKeepTrack([&expected_parts, &unexpected_disk_parts, &disk_parts, &disk_listed_incarnations,
            record_shared_storage_incarnation, this, disk_ptr, component_name = Coordination::getCurrentComponent()]()
        {
            auto local_component_guard = Coordination::setCurrentComponent(component_name);
            for (auto it = disk_ptr->iterateDirectory(relative_data_path); it->isValid(); it->next())
            {
                /// Skip temporary directories, file 'format_version.txt' and directory 'detached'.
                if (startsWith(it->name(), "tmp")
                    || it->name() == MergeTreeData::FORMAT_VERSION_FILE_NAME
                    || it->name() == DETACHED_DIR_NAME)
                    continue;

                if (auto part_info = MergeTreePartInfo::tryParsePartName(it->name(), format_version))
                {
                    if (expected_parts && !expected_parts->contains(it->name()))
                        unexpected_disk_parts.emplace_back(*part_info, it->name(), disk_ptr);
                    else
                        disk_parts.emplace_back(*part_info, it->name(), disk_ptr);

                    if (record_shared_storage_incarnation)
                        disk_listed_incarnations[it->name()] = getPartDirectorySharedStorageIncarnation(
                            disk_ptr->getName(), pathToGenericString(pathFromString(relative_data_path) / pathFromString(it->name())));
                }
            }
        }, Priority{0});
    }

    /// For iteration to be completed
    runner.waitForAllToFinishAndRethrowFirstError();

    /// Check if the table is explicitly marked as readonly via the `table_readonly` setting.
    const bool is_table_readonly = (*settings)[MergeTreeSetting::table_readonly];

    PartLoadingTree::PartLoadingInfos parts_to_load;
    for (auto & disk_parts : parts_to_load_by_disk)
        std::move(disk_parts.begin(), disk_parts.end(), std::back_inserter(parts_to_load));
    PartLoadingTree::PartLoadingInfos unexpected_parts_to_load;
    for (auto & disk_parts : unexpected_parts_to_load_by_disk)
        std::move(disk_parts.begin(), disk_parts.end(), std::back_inserter(unexpected_parts_to_load));

    auto loading_tree = PartLoadingTree::build(std::move(parts_to_load), relative_data_path);

    size_t num_parts = 0;
    PartLoadingTreeNodes active_parts;

    /// Collect only "the most covering" parts from the top level of the tree.
    loading_tree.traverse(/*recursive=*/ false, [&](const auto & node)
    {
        active_parts.emplace_back(node);
    });

    num_parts += active_parts.size();

    std::optional<DataPartsLock> part_lock_holder{lockParts()};
    DataPartsLock & part_lock = *part_lock_holder;

    MutableDataPartsVector broken_parts_to_detach;
    MutableDataPartsVector duplicate_parts_to_remove;

    size_t suspicious_broken_parts = 0;
    size_t suspicious_broken_parts_bytes = 0;
    size_t suspicious_broken_unexpected_parts = 0;
    size_t suspicious_broken_unexpected_parts_bytes = 0;
    bool have_adaptive_parts = false;
    bool have_non_adaptive_parts = false;
    bool have_lightweight_in_parts = false;
    bool have_parts_with_version_metadata = false;

    bool is_static_storage = isStaticStorage();

    if (num_parts > 0)
    {
        auto loaded_parts = loadDataPartsFromDisk(active_parts);

        for (const auto & res : loaded_parts)
        {
            if (res.is_broken)
            {
                /// A UNIQUE KEY write is a transaction, and by default its part is not fsynced: a power loss leaves the part
                /// of every write in flight broken. Such a part is an uncommitted write to remove, as one that loads is;
                /// detached, each would count toward `max_suspicious_broken_parts`, and the table would not start.
                const bool part_storage_is_writable = !is_static_storage && !is_table_readonly && !res.part->isStoredOnReadonlyDisk();
                if (hasUniqueKey() && part_storage_is_writable && isCreationRolledBack(*res.part, log.load()))
                {
                    LOG_WARNING(log, "Removing broken part {}, which a transaction that did not commit created",
                        res.part->getDataPartStorage().getFullPath());
                    res.part->remove();
                    continue;
                }

                broken_parts_to_detach.push_back(res.part);
                bool unexpected = expected_parts != std::nullopt && !expected_parts->contains(res.part->name);
                if (unexpected)
                {
                    LOG_DEBUG(log, "loadDataParts: Part {} is broken, but it's not expected to be in parts set, "
                              "will not count it as suspicious broken part", res.part->name);
                    ++suspicious_broken_unexpected_parts;
                }
                else
                    ++suspicious_broken_parts;

                if (res.size_of_part)
                {
                    if (unexpected)
                        suspicious_broken_unexpected_parts_bytes += *res.size_of_part;
                    else
                        suspicious_broken_parts_bytes += *res.size_of_part;
                }
            }
            else if (res.part->is_duplicate)
            {
                /// Under `leader_election`, only the lease-holding leader may remove parts from
                /// shared object storage; a follower loads its view read-only (mayMutateSharedStorage).
                if (!is_static_storage && mayMutateSharedStorage() && !res.is_duplicate_of_own_directory)
                {
                    LOG_ERROR(log, "Removing duplicate part {}", res.part->getDataPartStorage().getFullPath());
                    res.part->remove();
                }
            }
            else
            {
                bool is_adaptive = res.part->index_granularity_info.mark_type.adaptive;
                have_adaptive_parts |= is_adaptive;
                have_non_adaptive_parts |= !is_adaptive;
                have_lightweight_in_parts |= res.part->hasLightweightDelete();
                have_parts_with_version_metadata |= res.part->wasInvolvedInTransaction();
            }
        }
    }

    if (have_non_adaptive_parts && have_adaptive_parts && !(*settings)[MergeTreeSetting::enable_mixed_granularity_parts])
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Table contains parts with adaptive and non adaptive marks, "
                        "but `setting enable_mixed_granularity_parts` is disabled");

    has_non_adaptive_index_granularity_parts = have_non_adaptive_parts;
    has_lightweight_delete_parts = have_lightweight_in_parts;
    transactions_enabled = have_parts_with_version_metadata;

    if (!skip_sanity_checks)
    {
        if (suspicious_broken_parts > (*settings)[MergeTreeSetting::max_suspicious_broken_parts])
            throw Exception(
                ErrorCodes::TOO_MANY_UNEXPECTED_DATA_PARTS,
                "Suspiciously many ({} parts, {} in total) broken parts "
                "to remove while maximum allowed broken parts count is {}. You can change the maximum value "
                "with merge tree setting 'max_suspicious_broken_parts' in <merge_tree> configuration section or in table settings in .sql file "
                "(don't forget to return setting back to default value)",
                suspicious_broken_parts,
                formatReadableSizeWithBinarySuffix(suspicious_broken_parts_bytes),
                (*settings)[MergeTreeSetting::max_suspicious_broken_parts].value);

        if (suspicious_broken_parts_bytes > (*settings)[MergeTreeSetting::max_suspicious_broken_parts_bytes])
            throw Exception(
                ErrorCodes::TOO_MANY_UNEXPECTED_DATA_PARTS,
                "Suspiciously big size ({} parts, {} in total) of all broken "
                "parts to remove while maximum allowed broken parts size is {}. "
                "You can change the maximum value with merge tree setting 'max_suspicious_broken_parts_bytes' in <merge_tree> configuration "
                "section or in table settings in .sql file (don't forget to return setting back to default value)",
                suspicious_broken_parts,
                formatReadableSizeWithBinarySuffix(suspicious_broken_parts_bytes),
                formatReadableSizeWithBinarySuffix((*settings)[MergeTreeSetting::max_suspicious_broken_parts_bytes].value));
    }

    if (suspicious_broken_unexpected_parts != 0)
        LOG_WARNING(log, "Found suspicious broken unexpected parts {} with total rows count {}", suspicious_broken_unexpected_parts, suspicious_broken_unexpected_parts_bytes);

    bool replicated = dynamic_cast<StorageReplicatedMergeTree *>(this) != nullptr;
    /// Under `leader_election`, detaching a broken part renames it on shared object storage,
    /// which only the lease-holding leader may do; a follower loads its view read-only.
    if (!is_static_storage && mayMutateSharedStorage())
        for (auto & part : broken_parts_to_detach)
            part->renameToDetached("broken-on-start", /*ignore_error=*/ replicated); /// detached parts must not have '_' in prefixes

    /// UNIQUE KEY - per-part validation. The sidecar is recorded in
    /// `checksums.txt`, so a missing or wrongly-sized SST is already rejected by
    /// `checkConsistencyBase` above; what is left for the validation below is
    /// size-preserving damage plus parts that legitimately carry no SST entry
    /// (UNIQUE KEY added by ALTER, or a restored backup without the sidecar).
    /// The active set is captured here under `part_lock`; the I/O-heavy
    /// per-part validate+rebuild runs below, after the lock is released.
    ///
    /// Validation is read-only I/O and runs regardless: a UK part with an
    /// unusable SST on readonly storage must fail the load, not activate
    /// unprobeable.
    MutableDataPartsVector active_uk_parts_to_rebuild;
    {
        auto metadata_snapshot_for_rebuild = getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/false);
        if (metadata_snapshot_for_rebuild && metadata_snapshot_for_rebuild->hasUniqueKey())
        {
            for (const auto & p : data_parts_by_info)
            {
                if (p->getState() == DataPartState::Active)
                    active_uk_parts_to_rebuild.push_back(std::const_pointer_cast<IMergeTreeDataPart>(p));
            }
        }
    }

    resetSerializationHints(part_lock);

    if (!(*settings)[MergeTreeSetting::columns_and_secondary_indices_sizes_lazy_calculation])
        calculateColumnAndSecondaryIndexSizesImpl(part_lock);

    /// Release the parts lock before the I/O-heavy UNIQUE KEY SST rebuild: it
    /// reads each part's UK columns and writes a sidecar, and needs no
    /// parts-collection lock (the active set was captured above under it).
    part_lock_holder.reset();
    for (auto & p : active_uk_parts_to_rebuild)
    {
        try
        {
            /// `loadDataPart` already counted the part into the data-volume
            /// totals with its pre-repair size; the rebuild below may change it
            /// (a new SST sidecar) and refreshes the per-part cache itself, so
            /// adjust the aggregate by the delta. Rows and part count are
            /// unaffected by the rebuild.
            const auto bytes_on_disk_before = p->getBytesOnDisk();
            /// Writability is per-part: a mixed policy can place parts on
            /// readonly disks even when the table itself is writable, and a
            /// table-wide flag would misroute such parts to the rebuild path.
            const bool part_storage_is_writable
                = !is_static_storage && !is_table_readonly && !p->isStoredOnReadonlyDisk();
            unique_key_dense_index_ops->ensureValidDenseIndex(p, part_storage_is_writable);
            if (const auto bytes_on_disk_after = p->getBytesOnDisk(); bytes_on_disk_after != bytes_on_disk_before)
                increaseDataVolume(static_cast<ssize_t>(common::subIgnoreOverflow(bytes_on_disk_after, bytes_on_disk_before)), 0, 0);
        }
        catch (...)
        {
            /// UNIQUE_KEY_DENSE_INDEX_UNREADABLE marks the cases where the part
            /// must not be touched: a transient validation failure (file may be
            /// healthy) or readonly storage (removal/rebuild/detach are writes).
            /// Propagate it so the load fails and a retry/restart can recover.
            if (getCurrentExceptionCode() == ErrorCodes::UNIQUE_KEY_DENSE_INDEX_UNREADABLE)
                throw;
            /// Otherwise the part genuinely has no usable dense index (corrupt SST
            /// that could not be rebuilt, missing UK column, unreadable rows) — the
            /// probe would miss its keys and let duplicates through. Detach it as
            /// broken via the standard broken-part flow.
            tryLogCurrentException(log,
                fmt::format("Detaching part {} as broken: cannot build its UNIQUE KEY dense index", p->name));
            forcefullyMovePartToDetachedAndRemoveFromMemory(p, "broken-on-start");
        }
    }

    PartLoadingTreeNodes unloaded_parts;

    std::vector<UnexpectedPartLoadState> unexpected_unloaded_data_parts;
    for (const auto & [info, name, disk] : unexpected_parts_to_load)
    {
        bool uncovered = true;
        for (const auto & part : unexpected_parts_to_load)
        {
            if (name != part.name && part.info.contains(info))
            {
                uncovered = false;
                break;
            }
        }
        unexpected_unloaded_data_parts.push_back({std::make_shared<PartLoadingTree::Node>(info, name, disk), uncovered, /*is_broken*/ false, /*part*/ nullptr});
    }

    if (!unexpected_unloaded_data_parts.empty())
    {
        LOG_DEBUG(log, "Found {} unexpected data parts. They will be loaded asynchronously", unexpected_unloaded_data_parts.size());
        {
            std::lock_guard lock(unexpected_data_parts_mutex);
            unexpected_data_parts = std::move(unexpected_unloaded_data_parts);
            unexpected_data_parts_loading_finished = false;
        }

        unexpected_data_parts_loading_task = getContext()->getSchedulePool()->createTask(
            getStorageID(),
            "MergeTreeData::loadUnexpectedDataParts",
            [this, component_name = Coordination::getCurrentComponent()]
            {
                auto local_component_guard = Coordination::setCurrentComponent(component_name);
                loadUnexpectedDataParts();
            });
    }

    std::unordered_map<String, size_t> disk_index_by_name;
    for (size_t i = 0; i < disks.size(); ++i)
        disk_index_by_name.emplace(disks[i]->getName(), i);

    loading_tree.traverse(/*recursive=*/ true, [&](const auto & node)
    {
        if (!node->is_loaded)
        {
            /// See `PartLoadingTree::Node::queued_shared_storage_incarnation` and
            /// `listed_shared_storage_incarnations_by_disk`. Every node of the tree comes from the listing.
            if (record_shared_storage_incarnation)
            {
                const auto & disk_listed_incarnations = listed_shared_storage_incarnations_by_disk.at(disk_index_by_name.at(node->disk->getName()));
                auto it = disk_listed_incarnations.find(node->name);
                if (it == disk_listed_incarnations.end())
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "The identity of the directory of part {} on disk {} was not recorded when it was listed",
                        node->name, node->disk->getName());
                node->queued_shared_storage_incarnation = it->second;
                node->has_queued_shared_storage_incarnation = true;
            }
            unloaded_parts.push_back(node);
        }
    });

    /// Retain outdated parts for a read-only table: its loading task starts when it becomes writable.
    /// Until then, the unfinished flag also prevents cleanup from removing their empty covering parts.
    if (!unloaded_parts.empty() && !all_disks_are_readonly)
    {
        LOG_DEBUG(log, "Found {} outdated data parts. They will be loaded asynchronously", unloaded_parts.size());

        {
            std::lock_guard lock(outdated_data_parts_mutex);
            outdated_unloaded_data_parts = std::move(unloaded_parts);
            outdated_data_parts_loading_finished = false;
        }

        outdated_data_parts_loading_task = getContext()->getSchedulePool()->createTask(
            getStorageID(), "MergeTreeData::loadOutdatedDataParts",
            [this, component_name = Coordination::getCurrentComponent()]
            {
                auto local_component_guard = Coordination::setCurrentComponent(component_name);
                /// TODO(unique-key): an Outdated part is indexed only once loaded, which happens
                /// here -- after the table is readable. Until then a read of a part it holds kills
                /// for applies fewer deletes than it should.
                loadOutdatedDataParts(/*is_async=*/ true);
            });
    }

    watch.stop();
    LOG_DEBUG(log, "Loaded data parts ({} items) took {:.3f} seconds", data_parts_indexes.size(), watch.elapsedSeconds());
    ProfileEvents::increment(ProfileEvents::LoadedDataParts, data_parts_indexes.size());
    ProfileEvents::increment(ProfileEvents::LoadedDataPartsMicroseconds, watch.elapsedMicroseconds());
    data_parts_loading_finished = true;

    auto refresh_parts_interval = (*settings)[MergeTreeSetting::refresh_parts_interval].totalMilliseconds();

    /// Under `leader_election`, followers must periodically scan shared object storage so that
    /// `SELECT` sees parts the current leader has committed since this replica started up.
    /// Use the heartbeat cadence as the default refresh interval — staleness on followers is then
    /// bounded by the same cadence the leader uses to renew its lease.
    bool leader_election_follower_refresh = (*settings)[MergeTreeSetting::leader_election];
    if (leader_election_follower_refresh && refresh_parts_interval == 0)
        refresh_parts_interval = (*settings)[MergeTreeSetting::leader_election_heartbeat_interval].totalMilliseconds();

    if ((all_disks_are_readonly || leader_election_follower_refresh) && refresh_parts_interval && !refresh_parts_task)
    {
        refresh_parts_task = getContext()->getSchedulePool()->createTask(
            getStorageID(), "MergeTreeData::refreshDataParts",
            [this, refresh_parts_interval, component_name = Coordination::getCurrentComponent()]
            {
                auto local_component_guard = Coordination::setCurrentComponent(component_name);
                refreshDataParts(refresh_parts_interval);
            });

        /// For `leader_election` tables we leave scheduling to the leadership-change callback in
        /// `StorageMergeTree::startup`: the task runs only while we are a follower.
        if (!leader_election_follower_refresh)
            refresh_parts_task->scheduleAfter(refresh_parts_interval);
    }
}

bool MergeTreeData::mayRetirePartsFromMemory(bool strict_takeover) const
{
    if (!(*getSettings())[MergeTreeSetting::leader_election])
        return false;

    /// Only a follower (or a takeover scan, which runs before writes are enabled) reconciles its
    /// active set with the storage listing: a writing leader can have just published a part that a
    /// cached listing does not show yet.
    return strict_takeover || !mayMutateSharedStorage();
}

void MergeTreeData::forgetRetiredParts(const DataPartsVector & retired_parts, DataPartsLock & parts_lock)
{
    /// Nothing is invalidated in the caches that are keyed by the name of a part: the name is never given to
    /// another part (see `MergeTreeLeaderElection::setBlockNumberCounter`), so whatever is cached for it,
    /// also by a query that still reads the part, is never looked up again and is evicted as usual.
    for (const auto & part : retired_parts)
    {
        auto it = data_parts_by_info.find(part->info);
        if (it == data_parts_by_info.end())
            continue;

        /// An `Outdated` part no longer contributes to the counters below: forgetting it only drops
        /// the in-memory record.
        if (part->getState() == DataPartState::Active)
        {
            /// The part is still `Active` here, so it counts towards the table's size counters and
            /// the column and secondary index size caches (`loadDataPart` adds that contribution
            /// when it loads a part into the `Active` state). Forgetting it without subtracting
            /// the contribution would leave `totalRows` / `totalBytes` / `getActivePartsCount`
            /// reporting a table that no longer has any active parts, and everything built on
            /// `getTotalActiveSizeInBytes` — the `RESTORE` non-empty-table check, the drop-size
            /// check, the insert part-limit throttling — acting on that stale value. This mirrors
            /// the active branch of `removePartsFromWorkingSet` and inverts `restoreAndActivatePart`.
            removePartContributionToColumnAndSecondaryIndexSizes(part);
            removePartContributionToUncompressedBytesInPatches(part);
            removePartContributionToDataVolume(part);
        }

        /// Forget the part entirely instead of moving it to `Outdated`: there is nothing left
        /// for this replica to clean up on the storage, and a follower must not attempt such a
        /// cleanup anyway.
        modifyPartState(it, DataPartState::Temporary, parts_lock);
        data_parts_indexes.erase(it);
    }
}

std::optional<String> MergeTreeData::getPartSharedStorageIncarnation(const IMergeTreeDataPart & part) const
{
    const auto & part_storage = part.getDataPartStorage();
    if (!part_storage.isStoredOnRemoteDisk())
        return std::nullopt;

    return getPartDirectorySharedStorageIncarnation(part_storage.getDiskName(), part_storage.getRelativePath());
}

std::optional<String> MergeTreeData::getPartDirectorySharedStorageIncarnation(const String & disk_name, const String & directory) const
{
    auto disk = getStoragePolicy()->tryGetDiskByName(disk_name);
    if (!disk)
        return std::nullopt;

    return DataPartStorageOnDiskBase::getSharedStorageIdentity(*disk, directory);
}

size_t MergeTreeData::retirePartsReplacedOnStorage(
    const PartDirectoriesByDisk & part_directories_by_disk, bool may_retire_parts)
{
    /// A part name is not assigned twice as long as the lease of the table records the block numbers
    /// (see `MergeTreeLeaderElection::setBlockNumberCounter`). When the lease is lost or damaged,
    /// the block counter is reconstructed from the remaining parts, so after a
    /// leader truncated the table, cleaned up all of its parts and restarted, it reuses the same block
    /// numbers, and with them the same part names, for different data. A replica that missed the empty
    /// interval between two refreshes still sees the name it knows, so the other passes of the scan
    /// keep its cached part (rows, checksums, indexes of the old data) and skip loading the
    /// replacement, which has the same part info. The directory itself is new, though: on
    /// `plain_rewritable` every directory has its own remote prefix, which ends up in the object key of
    /// every file in it. Comparing that key with the one recorded when the part was loaded tells the
    /// two apart. Forgetting the stale part BEFORE the newly appeared parts are seeded lets the same
    /// scan load the replacement.
    ///
    /// `Outdated` parts are reconciled too: the seeding treats any indexed part with the same part info
    /// as already known, so a cached `Outdated` part (e.g. covered by the leader's `TRUNCATE` before the
    /// name was reused) would otherwise suppress loading the replacement forever.
    if (!may_retire_parts)
        return 0;

    DataPartsVector replaced_parts;

    {
        auto parts_lock = lockParts();

        auto is_replaced_on_storage = [&](const DataPartPtr & part)
        {
            if (!part->shared_storage_incarnation)
                return false;

            /// A part that vanished is handled by the other pass.
            auto directories_on_disk = part_directories_by_disk.find(part->getDataPartStorage().getDiskName());
            if (directories_on_disk == part_directories_by_disk.end()
                || !directories_on_disk->second.contains(part->getDataPartStorage().getPartDirectory()))
                return false;

            auto current_incarnation = getPartSharedStorageIncarnation(*part);
            return current_incarnation && *current_incarnation != *part->shared_storage_incarnation;
        };

        /// A part in another state (`PreActive`, `Deleting`) is held by an operation that started before this scan,
        /// which still refers to it, so it is not forgotten here. See `loadNewlyAppearedParts`, which refuses a
        /// takeover that would leave a listed directory unloaded because of such a part.
        DataPartsVector candidates;
        for (auto state : {DataPartState::Active, DataPartState::Outdated})
            for (const auto & part : getDataPartsStateRange(state))
                candidates.push_back(part);

        for (const auto & part : candidates)
        {
            if (!is_replaced_on_storage(part))
                continue;

            LOG_INFO(log, "Retiring {} part {}: its directory on the shared storage was replaced by another one with the same name",
                part->stateString(), part->name);
            replaced_parts.push_back(part);
        }

        forgetRetiredParts(replaced_parts, parts_lock);
    }

    return replaced_parts.size();
}

size_t MergeTreeData::retirePartsVanishedFromStorage(
    const PartDirectoriesByDisk & part_directories_by_disk, bool may_retire_parts,
    const std::function<bool(const DataPartPtr &)> & should_keep_active_part)
{
    /// Under `leader_election` the refresh scan is the only channel through which a replica learns
    /// about changes made by the current leader, and it used to be additive-only: a part that the
    /// leader retired and then deleted from the shared storage stayed active here forever unless
    /// the covering empty part (the "tombstone" published by TRUNCATE / DROP PARTITION /
    /// REPLACE PARTITION / MOVE PARTITION) happened to still be there at the next refresh. That
    /// made the tombstone the only cross-replica retirement record, so a replica that refreshed
    /// after the leader had cleaned it up kept serving the old partition — and kept it active when
    /// it later took over. Diffing the active set against the storage listing removes that
    /// dependency: whatever is no longer on the shared storage is no longer part of the table.
    ///
    /// This is not a destructive operation: the parts are only forgotten in memory (their data is
    /// already gone from the storage), and if a listing was somehow incomplete, the very next
    /// refresh re-adds the parts it finds. Only a follower (or a takeover scan, which runs before
    /// writes are enabled) does this: a writing leader can have just published a part that a
    /// cached listing does not show yet.
    ///
    /// Both part kinds are reconciled, not just `DataPartKind::Regular`. A patch part lives in the
    /// table's data directory under a regular part name (its partition id carries the `patch-`
    /// prefix), so the scan above lists it and the add path already loads it like any other part —
    /// and the leader deletes patch parts from the shared storage on its own schedule, through
    /// `clearUnusedPatchParts`, without publishing any covering part. Skipping `Patch` here would
    /// therefore keep a patch whose directory is already gone active in memory forever, leaving
    /// `hasPatchParts`, `getPatchPartsVectorForInternalUsage` and `total_uncompressed_bytes_in_patches`
    /// non-empty after a failover: that needlessly disables the projection, statistics and top-k
    /// fast paths, and can reject a later lightweight `UPDATE` with `TOO_LARGE_LIGHTWEIGHT_UPDATES`
    /// on the strength of bytes that no longer exist. `forgetRetiredParts` already inverts the
    /// patch-byte accounting (`removePartContributionToUncompressedBytesInPatches`), exactly as the
    /// commit path adds it, so the two converge together.
    ///
    /// `Outdated` parts are forgotten the same way. A replica that does not write never removes them
    /// itself: on a follower the cleanup thread does not run, so once the leader has deleted their
    /// directories the in-memory record is the only thing left of them, and keeping it would grow the
    /// memory of a long-lived follower with the table's merge history.
    ///
    /// The pass that runs before the newly appeared parts are loaded keeps an active part covered by
    /// one of the listed parts (`should_keep_active_part`): it is left for the commit of that covering
    /// part, which replaces it without a window in which neither is visible to reads. Every other
    /// vanished active part has to be forgotten before the seeding: an active part covering a listed
    /// part with the same block range (a name reused after an empty-table restart, see
    /// `retirePartsReplacedOnStorage`) would otherwise make the commit of the listed part mark it
    /// `Outdated` right away.
    if (!may_retire_parts)
        return 0;

    DataPartsVector vanished_parts;

    {
        auto parts_lock = lockParts();

        auto is_vanished = [&](const DataPartPtr & part)
        {
            /// A broken disk is not scanned at all, so its parts are unknown, not vanished.
            auto directories_on_disk = part_directories_by_disk.find(part->getDataPartStorage().getDiskName());
            if (directories_on_disk == part_directories_by_disk.end())
                return false;

            return !directories_on_disk->second.contains(part->getDataPartStorage().getPartDirectory());
        };

        for (const auto & part : getDataPartsStateRange(DataPartState::Active))
        {
            if (!is_vanished(part))
                continue;

            if (should_keep_active_part && should_keep_active_part(part))
                continue;

            LOG_INFO(log, "Retiring active part {}: it no longer exists on the shared storage", part->name);
            vanished_parts.push_back(part);
        }

        for (const auto & part : getDataPartsStateRange(DataPartState::Outdated))
        {
            if (!is_vanished(part))
                continue;

            LOG_TEST(log, "Forgetting outdated part {}: it no longer exists on the shared storage", part->name);
            vanished_parts.push_back(part);
        }

        forgetRetiredParts(vanished_parts, parts_lock);
    }

    return vanished_parts.size();
}

size_t MergeTreeData::loadNewlyAppearedParts(bool strict_takeover, NameSet * stale_active_parts)
{
    Stopwatch watch;
    LOG_DEBUG(log, "Refreshing data parts");

    auto disks = getStoragePolicy()->getDisks();
    const auto settings = getSettings();

    /// A read-only table follows the listing of its disks: it forgets the parts that are not listed anymore and replaces a part by
    /// its copy on another disk (`forget_unlisted_parts` and the commit of a duplicate below). Under `leader_election` the
    /// `retireParts*` passes forget the parts instead, and only where the listing can be trusted (`mayRetirePartsFromMemory`):
    /// a leader that writes can have a part that a cached listing does not show yet, and a part is told from another one
    /// written later under its name by the identity of its directory.
    const bool is_leader_election = (*settings)[MergeTreeSetting::leader_election];

    /// It is decided once for the whole scan. A server that is not the leader can get the lease in the middle of its
    /// refresh: the takeover waits for the refresh to finish, and enables the writes only after its own scan. A refresh
    /// that stopped forgetting the parts halfway would load the listed parts under the stale parts that cover them.
    const bool may_retire_parts = mayRetirePartsFromMemory(strict_takeover);

    /// Under `leader_election` a `PreActive` part belongs here to a write that was admitted while this server was the
    /// leader in an earlier leadership epoch: a server that is not the writable leader admits no write, and the parts
    /// that a scan loads itself are committed one by one, each before the next one is looked at. Such a write has put
    /// the part into the index and has not committed it. It may have published the directory of the part already (a
    /// merge publishes it in `Transaction::renameParts`, and takes the lock of the parts to commit only after that),
    /// and then another leader may have loaded that directory and removed the parts that it covers. The commit of the
    /// write is rejected by the leadership epoch, and for that very reason it leaves the published directory on the
    /// storage (see `Transaction::undoPublishedRenames`). But until then the part is in the index, so this scan would
    /// not load the directory listed under its name, while it would forget the covered parts that are gone from the
    /// storage: the server would serve the table without the rows of that directory, and after a takeover it would
    /// write to it. So the scan is refused before it changes anything, like on any other failure of it: a takeover is
    /// retried on a later heartbeat, and a server that is not the leader keeps the set of parts of its previous
    /// refresh, which is the one it has reported to the leader. The write waits for nothing that the scan holds, so it
    /// goes on, fails and erases the part from the index, and the next scan loads the directory as any other one.
    ///
    /// A takeover makes this check after the leadership epoch was incremented, and under the lock of the parts. So a
    /// write of an earlier epoch that puts a part into the index after the check publishes nothing: a write either
    /// checks the epoch after it has indexed the part and before each rename (`Transaction::renameParts`), or holds the
    /// lock of the parts from its check of the epoch to the commit (`INSERT`, a mutation). And a directory that such a
    /// write published and gave up before the check is in the listing, which a takeover reads only after the check.
    ///
    /// Only the name of the part is read: a write renames the directory of a `PreActive` part without the lock of the parts.
    if (is_leader_election)
    {
        size_t held_parts = 0;
        String held_part_name;
        {
            auto parts_lock = lockParts();
            for (const auto & part : getDataPartsStateRange(DataPartState::PreActive))
            {
                if (held_parts == 0)
                    held_part_name = part->name;
                ++held_parts;
            }
        }

        if (held_parts != 0)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                "Cannot synchronize the parts with the shared storage: part {} ({} such parts in total) is still held by a write "
                "that was admitted in an earlier leadership epoch and has not committed it; {} until the write gives the part up "
                "(leader_election)",
                held_part_name, held_parts,
                strict_takeover ? "refusing to enable writes" : "keeping the current set of parts");
    }

    /// The periodic refresh (`refreshDataParts`) refreshes the metadata of the disks before this call, in a rate-limited
    /// way. A takeover needs the listing as of now, and it must be read after the check above, so it is loaded again
    /// here. A full listing, not `disk->refresh(0)`: an incremental refresh reuses the cached file list of a
    /// directory whose `prefix.path` did not change, but adding a file to a directory in the implicit form does not
    /// rewrite it. The state that a takeover loads after the parts reads such long-lived directories.
    if (strict_takeover)
        for (const auto & disk : disks)
            disk->getMetadataStorage()->dropCache();

    PartLoadingTree::PartLoadingInfos parts_to_load;
    UnorderedSetWithMemoryTracking<String> scanned_disks;

    /// The full set of part directories seen by this scan, keyed by the disk each was found on.
    /// Used below to reconcile the active set with the shared storage: to retire the parts the
    /// leader deleted (see the comments there). A part on a disk that was not scanned (broken)
    /// must not be retired.
    PartDirectoriesByDisk part_directories_by_disk;

    for (const auto & disk_ptr : disks)
    {
        if (disk_ptr->isBroken())
            continue;

        auto & directories_on_disk = part_directories_by_disk[disk_ptr->getName()];

        for (auto it = disk_ptr->iterateDirectory(relative_data_path); it->isValid(); it->next())
        {
            /// Skip temporary directories, file 'format_version.txt' and directory 'detached'.
            if (startsWith(it->name(), "tmp")
                || it->name() == MergeTreeData::FORMAT_VERSION_FILE_NAME
                || it->name() == DETACHED_DIR_NAME)
                continue;

            if (auto part_info = MergeTreePartInfo::tryParsePartName(it->name(), format_version))
            {
                directories_on_disk.insert(it->name());
                parts_to_load.emplace_back(*part_info, it->name(), disk_ptr);
            }
        }
        scanned_disks.insert(disk_ptr->getName());
    }

    /// The disks each listed part is on.
    MapWithMemoryTracking<MergeTreePartInfo, UnorderedSetWithMemoryTracking<String>> listed_parts;
    ActiveDataPartSet top_listed_parts(format_version);
    for (const auto & part : parts_to_load)
    {
        listed_parts[part.info].insert(part.disk->getName());
        std::ignore = top_listed_parts.tryAdd(part.name);
    }

    /// A part whose directory was replaced by another one with the same name is forgotten before deciding what
    /// is "newly appeared": the replacement carries the same part info, so it can be loaded only once the stale part is
    /// gone.
    size_t replaced_parts = retirePartsReplacedOnStorage(part_directories_by_disk, may_retire_parts);

    size_t retired_parts = retirePartsVanishedFromStorage(part_directories_by_disk, may_retire_parts, [&](const DataPartPtr & part)
    {
        /// A part that a listed part covers is left for the commit of the covering part.
        return !top_listed_parts.getContainingPart(part->info).empty();
    });

    auto loading_tree = PartLoadingTree::build(std::move(parts_to_load), relative_data_path);

    auto is_unlisted = [&](const IMergeTreeDataPart & part)
    {
        const auto disk_name = part.getDataPartStorage().getDiskName();
        auto listed = listed_parts.find(part.info);
        return scanned_disks.contains(disk_name) && (listed == listed_parts.end() || !listed->second.contains(disk_name));
    };

    /// Unlisted parts are erased: `seed` never reloads a part that is still known, even `Outdated`, when it is listed again.
    auto forget_unlisted_parts = [&](const auto & should_forget)
    {
        if (is_leader_election)
            return false;

        DataPartsVector gone_parts;
        {
            auto part_lock = lockParts();
            DataPartsVector unlisted_parts;
            /// A `Deleting` part that nobody holds was left by `grabOldParts` below: nothing removes it on read-only disks.
            for (auto state : {DataPartState::Active, DataPartState::Outdated, DataPartState::Deleting})
                for (const auto & part : getDataPartsStateRange(state))
                {
                    if (is_unlisted(*part) && should_forget(*part) && (state != DataPartState::Deleting || isSharedPtrUnique(part)))
                        unlisted_parts.push_back(part);
                }

            outdateRemovedPartsLocally(unlisted_parts, part_lock);

            for (const auto & part : unlisted_parts)
            {
                /// As in `grabOldParts`: its delete bitmaps may hold the kills of another part.
                if (isPinnedByDeleteBitmap(*part, part_lock))
                    continue;
                modifyPartState(part, DataPartState::Deleting, part_lock);
                gone_parts.push_back(part);
            }
        }

        if (!gone_parts.empty())
            LOG_INFO(log, "Forgetting {} parts whose directories are gone: [{}]", gone_parts.size(), fmt::join(getPartsNames(gone_parts), ", "));
        /// Not left to the destructor, which a query holding the part delays: a part loaded under the same name would read these entries.
        for (const auto & part : gone_parts)
            asMutableDeletingPart(part)->clearCaches();
        removePartsFinally(gone_parts);
        return !gone_parts.empty();
    };

    /// The parts forgotten by name reuse (below) may still be held by a running query, which can write their columns cache
    /// entries after `clearCaches`: `removeTable` advances the invalidation generation of the table, so such a deferred write is
    /// dropped and a part loaded later under the same name cannot read it. The query condition cache has no such stamp per table.
    auto invalidate_caches_of_reused_names = [&]
    {
        if (!getStorageID().hasUUID())
            return;
        getContext()->clearQueryConditionCache();
        if (auto columns_cache = getContext()->getColumnsCache())
            columns_cache->removeTable(getStorageID().uuid);
    };

    /// Forgotten before loading: a part no listed part covers, so it does not cover its replacements, and an inactive part listed only
    /// on another disk, which would shadow that copy in `seed`. A writer can then reuse their names (block numbers restart from the
    /// parts on disk), and the query condition cache still holds verdicts for them.
    auto forget_first = [&](const IMergeTreeDataPart & part)
    {
        return (part.getState() != DataPartState::Active && listed_parts.contains(part.info))
            || top_listed_parts.getContainingPart(part.info).empty();
    };
    if (forget_unlisted_parts(forget_first))
        invalidate_caches_of_reused_names();

    PartLoadingTreeNodes parts_to_add;

    /// A takeover may leave a listed directory unloaded only for a part that was loaded from that very directory: the leader
    /// does not refresh its parts once it is writable, so a directory skipped here stays unknown to it. Its rows would not be
    /// served, and a merge of the neighbouring parts would cover its block numbers. The `retireParts*` passes above have
    /// forgotten every `Active` and `Outdated` part whose directory is no longer the listed one. A part in another state is
    /// held by an operation that started before this scan, or by a write of an earlier leadership epoch: `Deleting` by a
    /// cleanup that selected it, `PreActive` by a write that has not committed it. Such a part cannot be forgotten, because
    /// its operation still refers to it.
    /// A `PreActive` part is not committed by its write: the scan has started without such parts (see the beginning of the
    /// function), so the write has put the part into the index after that, and it is rejected by the leadership epoch before
    /// it publishes the directory of the part. So whatever directory is listed under the name of the part, it is not the
    /// one that this part would make active, and it is not loaded while the part is in the index.
    /// For a `Deleting` part the directory listed under its name is another one if it replaced the directory of
    /// the part (a name reused after an empty-table restart).
    /// The operation is fenced by the leadership epoch, so it gives the part up as soon as it goes on. Until then the
    /// takeover is refused, like on any other failure of this scan, and it is retried on a later heartbeat, when the part
    /// is either gone or `Outdated` and is reconciled by the passes above.
    /// Must be called with the parts lock held, with a part that is indexed under the part info of a listed directory.
    auto refuse_takeover_if_held_part_hides_listed_directory = [&](const DataPartPtr & part)
    {
        if (part->getState() == DataPartState::Active || part->getState() == DataPartState::Outdated)
            return;

        /// The directory of a `PreActive` part is not read: its write renames it without the lock of the parts.
        if (part->getState() == DataPartState::PreActive)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                "Part {} is held by a write that was admitted in an earlier leadership epoch and has not committed it, "
                "while a directory with the same name is listed on the shared storage and is not loaded because of it; "
                "refusing to enable writes until the write gives the part up (leader_election)",
                part->getNameWithState());

        if (!part->shared_storage_incarnation)
            return;

        auto current_incarnation = getPartSharedStorageIncarnation(*part);
        if (current_incarnation && *current_incarnation != *part->shared_storage_incarnation)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                "Part {} is still held by an operation that started before this leadership takeover, and its "
                "directory on the shared storage was replaced by another one with the same name; "
                "refusing to enable writes until the operation gives the part up (leader_election)",
                part->getNameWithState());
    };

    /// Only an already-indexed active part shadows its subtree, unless it is listed only on another disk (moved there).
    /// Must be called with the parts lock held.
    std::function<void(const PartLoadingTree::NodePtr &)> seed = [&](const auto & node)
    {
        auto it = data_parts_by_info.find(node->info);
        if (it == data_parts_by_info.end() || ((*it)->getState() == DataPartState::Active && is_unlisted(**it)))
        {
            parts_to_add.emplace_back(node);
            return;
        }
        if (strict_takeover)
            refuse_takeover_if_held_part_hides_listed_directory(*it);
        if ((*it)->getState() != DataPartState::Active)
            for (const auto & [_, child] : node->children)
                seed(child);
    };

    {
        auto part_lock = lockParts();
        loading_tree.traverse(/*recursive=*/ false, [&](const auto & node) { seed(node); });
    }

    size_t suspicious_broken_parts = 0;
    UInt64 suspicious_broken_parts_bytes = 0;

    /// The listed parts that were not loaded, so the parts they cover stay in place. See `stale_active_parts`.
    std::vector<MergeTreePartInfo> not_loaded_parts;

    /// The strict takeover scan runs on the heartbeat thread, which cannot renew the lease
    /// while it executes this scan — so scanning and loading the earlier parts can consume
    /// most of `leader_election_session_timeout`, after which another node may legitimately
    /// take over. Replaying a skipped detach/remove on shared storage as a stale leader
    /// would violate the single-writer contract, so re-check lease freshness immediately
    /// before EACH replayed detach/remove and abort the takeover once it flips false
    /// (mirroring the per-write lease rechecks in `loadMutations`). The exception propagates
    /// to the takeover callback, which relinquishes leadership locally and retries on a
    /// later heartbeat.
    auto assert_lease_fresh_before_cleanup = [this](const String & part_name, std::string_view action)
    {
        if (!mayMutateSharedStorage())
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                "The leader lease was not renewed within the session timeout while scanning parts "
                "during leadership takeover; refusing to {} part {} as a possibly stale leader",
                action, part_name);
    };

    /// `seed` appends to `parts_to_add` inside the loop, so iterators and references into it do not stay valid.
    /// NOLINTNEXTLINE(modernize-loop-convert)
    for (size_t i = 0; i < parts_to_add.size(); ++i)
    {
        /// NOLINTNEXTLINE(performance-unnecessary-copy-initialization)
        auto my_part = parts_to_add[i];
        auto load = [&]
        {
            return loadDataPartWithRetries(
                my_part->info, my_part->name, my_part->disk, /*part_loading_node=*/nullptr,
                DataPartState::PreActive, data_parts_mutex, loading_parts_initial_backoff_ms,
                loading_parts_max_backoff_ms, loading_parts_max_tries);
        };
        LoadPartResult res;
        try
        {
            res = load();
        }
        catch (const Exception & e)
        {
            /// Other contents under the name of an `Active` part listed only on another disk: forget that part first.
            if (e.code() != ErrorCodes::DUPLICATE_DATA_PART
                || !forget_unlisted_parts([&](const IMergeTreeDataPart & part) { return part.info == my_part->info; }))
                throw;
            invalidate_caches_of_reused_names();
            res = load();
        }

        /// A part loaded `Outdated` (e.g. rolled back) must not be committed: that would reset it to `PreActive`.
        if (res.is_broken || res.part->getState() == DataPartState::Outdated)
        {
            not_loaded_parts.push_back(my_part->info);

            if (res.is_broken)
            {
                if (strict_takeover)
                {
                    /// A broken part discovered here is typically one whose detach was skipped by the
                    /// read-only pre-lease/follower startup loaders (`mayMutateSharedStorage`). Those
                    /// loaders are one-shot, so this scan is the deterministic point to replay the
                    /// skipped cleanup — the lease is held during the takeover callback, so detaching
                    /// on shared storage is permitted. Aborting the takeover instead would rediscover
                    /// the same broken part on every heartbeat retry and livelock leadership
                    /// acquisition, leaving the table permanently read-only. Bound the replay by the
                    /// same sanity limits as startup loading: mass breakage still fails the takeover
                    /// closed rather than silently detaching a large slice of the active set.
                    ++suspicious_broken_parts;
                    if (res.size_of_part)
                        suspicious_broken_parts_bytes += *res.size_of_part;

                    if (suspicious_broken_parts > (*settings)[MergeTreeSetting::max_suspicious_broken_parts]
                        || suspicious_broken_parts_bytes > (*settings)[MergeTreeSetting::max_suspicious_broken_parts_bytes])
                        throw Exception(ErrorCodes::TOO_MANY_UNEXPECTED_DATA_PARTS,
                            "Suspiciously many ({} parts, {} in total) broken parts on shared storage "
                            "during leadership takeover, while the maximum allowed is {} parts / {}; "
                            "refusing to enable writes (change `max_suspicious_broken_parts` / "
                            "`max_suspicious_broken_parts_bytes` if this is expected)",
                            suspicious_broken_parts,
                            formatReadableSizeWithBinarySuffix(suspicious_broken_parts_bytes),
                            (*settings)[MergeTreeSetting::max_suspicious_broken_parts].value,
                            formatReadableSizeWithBinarySuffix((*settings)[MergeTreeSetting::max_suspicious_broken_parts_bytes].value));

                    assert_lease_fresh_before_cleanup(res.part->name, "detach broken");
                    LOG_ERROR(log, "Detaching broken part {} discovered during leadership takeover", res.part->name);
                    res.part->renameToDetached("broken-on-start", /*ignore_error=*/ false); /// detached parts must not have '_' in prefixes
                }
                else
                    LOG_ERROR(log, "The new data part {} appears broken - skip loading", res.part->name);
            }

            /// A covering part that is not loaded leaves its covered parts in place; load them instead.
            if (!my_part->children.empty())
            {
                auto part_lock = lockParts();

                /// Under `leader_election` the active parts whose directories are gone can stay in place of this part:
                /// the parts that this part covers, which were kept for its commit (see the first call of
                /// `retirePartsVanishedFromStorage`). A part that is loaded under such a part is committed as outdated,
                /// and an outdated part is not loaded again when it is needed. A takeover forgets these parts now, as it
                /// would do at the end of the scan. A server that is not the leader keeps them, and does not load the
                /// parts that they cover.
                if (is_leader_election && strict_takeover)
                {
                    DataPartsVector vanished_covered_parts;
                    for (const auto & part : getDataPartsStateRange(DataPartState::Active))
                    {
                        if (my_part->info.contains(part->info) && scanned_disks.contains(part->getDataPartStorage().getDiskName())
                            && !listed_parts.contains(part->info))
                        {
                            LOG_INFO(log, "Retiring active part {}: it no longer exists on the shared storage, and part {} that covers it "
                                "is not loaded", part->name, my_part->name);
                            vanished_covered_parts.push_back(part);
                        }
                    }
                    forgetRetiredParts(vanished_covered_parts, part_lock);
                    retired_parts += vanished_covered_parts.size();
                }

                for (const auto & [_, child] : my_part->children)
                {
                    if (is_leader_election && !strict_takeover)
                    {
                        auto covering_part = getActiveContainingPart(child->info, DataPartState::Active, part_lock);
                        if (covering_part && covering_part->info != child->info)
                            continue;
                    }
                    seed(child);
                }
            }
        }
        else if (is_leader_election && res.part->is_duplicate)
        {
            /// Same replay rationale as for broken parts above: a duplicate whose removal the
            /// read-only startup loaders skipped. A follower (non-strict refresh) leaves it in
            /// place; only the lease-holding leader may remove it from shared storage.
            /// Without `leader_election` a duplicate is the copy of a moved part, which replaces it below.
            if (strict_takeover && !res.is_duplicate_of_own_directory)
            {
                assert_lease_fresh_before_cleanup(res.part->name, "remove duplicate");
                LOG_ERROR(log, "Removing duplicate part {} discovered during leadership takeover", res.part->getDataPartStorage().getFullPath());
                res.part->remove();
            }
        }
        else
        {
            try
            {
                unique_key_dense_index_ops->ensureValidDenseIndex(res.part, /*storage_is_writable=*/false);
            }
            catch (...)
            {
                tryLogCurrentException(log,
                    fmt::format("The new data part {} has no usable UNIQUE KEY dense index - skip loading", res.part->name));
                not_loaded_parts.push_back(my_part->info);
                if (res.part->getState() == DataPartState::PreActive && !res.part->is_duplicate)
                {
                    removePartsFromWorkingSetImmediatelyAndSetTemporaryState({res.part});
                    /// This removal skips `removePartsFinally`, so it owes the reclaim itself:
                    /// a link to a part in neither Active nor Outdated throws on every later read.
                    dropUniqueKeyBitmaps({res.part});
                }
                continue;
            }

            if (res.part->is_duplicate)
            {
                /// The copy of a part listed only on another disk (moved there) replaces it under the same lock, so its rows stay
                /// visible. Its unique key links stay: they are keyed by the part info, which the copy shares. Its contents are the
                /// same (same checksums), so the serialization hints do not change.
                auto part_lock = lockParts();
                fiu_do_on(FailPoints::merge_tree_refresh_parts_commit_throw_once,
                {
                    throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure into the commit of part {} in MergeTreeData::refreshDataPartsOnce", res.part->name);
                });
                auto it = data_parts_by_info.find(res.part->info);
                if (it == data_parts_by_info.end() || (*it)->getState() != DataPartState::Active)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "The part replaced by the copy of {} is not active", res.part->name);
                DataPartsVector moved_parts{*it};

                /// Everything that can throw is done above: an exception between removing the moved part and adding its copy
                /// would leave neither of them active.
                NOEXCEPT_SCOPE({
                    outdateRemovedPartsLocally(moved_parts, part_lock);
                    modifyPartState(moved_parts.front(), DataPartState::Deleting, part_lock);
                    data_parts_indexes.erase(it);

                    res.part->is_duplicate = false;
                    res.part->is_temp = false;
                    res.part->setState(DataPartState::PreActive);
                    auto part_it = data_parts_indexes.insert(res.part).first;
                    modifyPartState(part_it, DataPartState::Active, part_lock);
                    addPartContributionToColumnAndSecondaryIndexSizes(res.part);
                    addPartContributionToUncompressedBytesInPatches(res.part);
                    addPartContributionToDataVolume(res.part);
                });
                /// As for a forgotten part: a part created later under this name on the old disk must not read its cache entries.
                asMutableDeletingPart(moved_parts.front())->clearCaches();
                invalidate_caches_of_reused_names();
            }
            else
            {
                /// Declared before the lock: on an exception its destructor rolls back under `lockParts`.
                Transaction transaction(*this, nullptr);
                auto part_lock = lockParts();
                try
                {
                    preparePartForCommit(res.part, transaction, part_lock, false, false);
                    fiu_do_on(FailPoints::merge_tree_refresh_parts_commit_throw_once,
                    {
                        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure into the commit of part {} in MergeTreeData::refreshDataPartsOnce", res.part->name);
                    });
                    transaction.commit(part_lock, /* is_refresh = */ true);
                }
                catch (...)
                {
                    /// Under `leader_election` the part was written by the leader and is only being loaded here.
                    /// The rollback of the transaction would leave it `Outdated` with no removal delay: no later
                    /// refresh loads a part that is still indexed, and once this server is the leader, its cleanup
                    /// removes the directory of the part from the shared storage. So the part is only forgotten,
                    /// and the next refresh loads it again.
                    if (is_leader_election)
                    {
                        transaction.clear();
                        auto it = data_parts_by_info.find(res.part->info);
                        if (it != data_parts_by_info.end() && it->get() == res.part.get())
                            forgetRetiredParts({res.part}, part_lock);
                    }
                    throw;
                }
            }
        }
    }

    retired_parts += retirePartsVanishedFromStorage(part_directories_by_disk, may_retire_parts, [&](const DataPartPtr & part)
    {
        /// A server that is not the leader keeps a part when the listed part that covers it was not loaded. The rows
        /// of the part are in the table, so a query has to fail on the files that are gone instead of returning a
        /// result without these rows; the next refresh loads the covering part again. A takeover forgets such a part:
        /// a leader must not keep a part without its directory.
        return !strict_takeover
            && std::ranges::any_of(not_loaded_parts, [&](const MergeTreePartInfo & not_loaded_part) { return not_loaded_part.contains(part->info); });
    });

    if (stale_active_parts && !not_loaded_parts.empty())
    {
        auto parts_lock = lockParts();
        for (const auto & part : getDataPartsStateRange(DataPartState::Active))
        {
            for (const auto & not_loaded_part : not_loaded_parts)
            {
                if (not_loaded_part != part->info && not_loaded_part.contains(part->info))
                {
                    stale_active_parts->insert(part->name);
                    break;
                }
            }
        }
    }

    /// The rest are covered by a listed part. Forgotten only after it is committed, so their rows stay visible meanwhile.
    forget_unlisted_parts([](const IMergeTreeDataPart &) { return true; });

    {
        /// Over the whole active set, as on a full load: the writer may have merged away the last part with a property.
        bool have_non_adaptive_parts = false;
        bool have_lightweight_in_parts = false;
        bool have_parts_with_version_metadata = false;
        auto part_lock = lockParts();
        for (const auto & part : getDataPartsStateRange(DataPartState::Active))
        {
            have_non_adaptive_parts |= !part->index_granularity_info.mark_type.adaptive;
            have_lightweight_in_parts |= part->hasLightweightDelete();
            have_parts_with_version_metadata |= part->wasInvolvedInTransaction();
        }
        has_non_adaptive_index_granularity_parts.store(have_non_adaptive_parts);
        has_lightweight_delete_parts.store(have_lightweight_in_parts);
        transactions_enabled.store(have_parts_with_version_metadata);
    }

    /// Under `leader_election` the outdated parts are not grabbed here: nothing would remove the
    /// grabbed parts, so they would stay in the `Deleting` state forever, invisible to
    /// `getCoveredOutdatedParts` while their directories still exist. A follower forgets them once
    /// the leader has deleted them (`retirePartsVanishedFromStorage`), and a leader removes them
    /// with its regular cleanup.
    size_t removed_parts = 0;
    if (!is_leader_election)
        removed_parts = grabOldParts(true).size();

    watch.stop();
    LOG_DEBUG(log, "Refreshing data parts (added {} items, replaced {} items, retired {} items, removed {} items) took {:.3f} seconds",
        parts_to_add.size(), replaced_parts, retired_parts, removed_parts, watch.elapsedSeconds());

    ProfileEvents::increment(ProfileEvents::LoadedDataParts, parts_to_add.size());
    ProfileEvents::increment(ProfileEvents::LoadedDataPartsMicroseconds, watch.elapsedMicroseconds());

    return parts_to_add.size();
}

/// Re-scan the data directory once: reload disk metadata, load the parts that appeared since the last scan and
/// forget the parts whose directory is gone, so that the set of parts follows the listing. Shared by the background
/// refresh task (which reschedules itself afterwards) and by `SYSTEM RESTART DISK` (an explicit, one-shot refresh).
/// The two callers are serialized so they cannot load the same new part concurrently.
void MergeTreeData::refreshDataPartsOnce(UInt64 interval_milliseconds)
{
    std::lock_guard refresh_lock(refresh_parts_mutex);

    fiu_do_on(FailPoints::merge_tree_refresh_parts_throw_once,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected transient failure into MergeTreeData::refreshDataPartsOnce");
    });

    for (auto & disk : getStoragePolicy()->getDisks())
        disk->refresh(interval_milliseconds);

    if (!hasLeaderElection())
    {
        loadNewlyAppearedParts();
        return;
    }

    /// Under `leader_election` the leader has to know how recent the set of parts of this server is: it removes
    /// an outdated part only after every other server has refreshed its parts past the replacement of that part
    /// (see `MergeTreeLeaderElection`). The age of the set is the age of the oldest listing its disks were loaded
    /// from. A `refresh` above may have been skipped, or the listing may be newer by the time the parts are read
    /// from it below, so the time is taken from the disks, before the parts are read: it can only be too early.
    std::optional<std::chrono::steady_clock::time_point> view_time;
    for (const auto & disk : getStoragePolicy()->getDisks())
    {
        const auto disk_time = disk->getMetadataStorage()->getListedStateTime();
        if (!disk_time)
        {
            view_time.reset();
            break;
        }
        view_time = view_time ? std::min(*view_time, *disk_time) : *disk_time;
    }

    NameSet stale_active_parts;
    loadNewlyAppearedParts(/* strict_takeover = */ false, &stale_active_parts);

    /// Without a known age the leader is told nothing new, and keeps what it was asked to keep before.
    if (view_time)
        onPartsRefreshedFromSharedStorage(*view_time, collectPartsToKeepOnSharedStorage(stale_active_parts));
}

Names MergeTreeData::collectPartsToKeepOnSharedStorage(const NameSet & stale_active_parts)
{
    Names parts_to_keep(stale_active_parts.begin(), stale_active_parts.end());

    auto parts_lock = lockParts();

    /// Under the lock of the parts no query can take a part, and a query never takes an outdated one, so an
    /// outdated part that nothing holds now will not be held later either.
    for (const auto & part : getDataPartsStateRange(DataPartState::Outdated))
        if (!isSharedPtrUnique(part))
            parts_to_keep.push_back(part->name);

    for (const auto & part : getDataPartsStateRange(DataPartState::Active))
        if (part->info.isPatch() && !stale_active_parts.contains(part->name) && (!stale_active_parts.empty() || !isSharedPtrUnique(part)))
            parts_to_keep.push_back(part->name);

    return parts_to_keep;
}

void MergeTreeData::refreshDataParts(UInt64 interval_milliseconds)
try
{
    /// The periodic refresh task is scheduled either when every disk is read-only, or when
    /// `leader_election` is enabled and this replica is a follower. In both cases the
    /// replica must not write to shared storage. Verify the invariant before re-scanning.
    /// `SYSTEM RESTART DISK` performs its own readonly check before calling
    /// `refreshDataPartsOnce`, so the assertion lives in the callers rather than the shared
    /// `refreshDataPartsOnce` (a `leader_election` follower legitimately has writable disks).
    bool is_leader_election = (*getSettings())[MergeTreeSetting::leader_election];
    if (!is_leader_election)
    {
        for (const auto & disk_ptr : getStoragePolicy()->getDisks())
        {
            if (disk_ptr->isBroken())
                continue;
            if (!disk_ptr->isReadOnly())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeTreeData::refreshDataParts should only be called if all disks are readonly or `leader_election` is enabled");
        }
    }

    refreshDataPartsOnce(interval_milliseconds);
    refresh_parts_task->scheduleAfter(interval_milliseconds);
}
catch (...)
{
    tryLogCurrentException(log, "Failed to refresh parts");
    /// Re-schedule on the failure path as well: a transient object-storage error must
    /// degrade to a delayed retry, not permanently disable follower visibility under
    /// `leader_election`. The leadership transition callback deactivates the task if
    /// this replica becomes the leader before the next tick.
    refresh_parts_task->scheduleAfter(interval_milliseconds);
}

MergeTreeData::~MergeTreeData()
{
    /// The background tasks capture `this` and use members (`outdated_unloaded_data_parts`,
    /// `unexpected_data_parts`, `refresh_parts_mutex`) that are declared after their task holders,
    /// so they are destroyed before the holders' own destructors deactivate the tasks. `shutdown`
    /// deactivates the tasks too, but a task activated after the shutdown (a table startup racing
    /// with a drop) can still be running here, so join it before any member is destroyed.
    try
    {
        /// Sets the cancellation flags before deactivating, so a running load exits early.
        stopOutdatedAndUnexpectedDataPartsLoadingTask();
        if (refresh_parts_task)
            refresh_parts_task->deactivate();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to deactivate a background task");
    }

    releaseTableDiskRoots();
}

void MergeTreeData::loadUnexpectedDataParts()
try
{
    /// Started before the metadata commit of a `table_readonly` 1 -> 0 `ALTER`, see `StorageMergeTree::alter`.
    /// Loading detaches broken parts, so it waits for the commit. A rolled-back commit restores
    /// `table_readonly` and the task then stays idle until the next toggle schedules it again.
    if (!areBackgroundWorkersEnabled())
    {
        if (!(*getSettings())[MergeTreeSetting::table_readonly])
            unexpected_data_parts_loading_task->scheduleAfter(DISABLED_PARTS_LOADING_RETRY_MS);
        return;
    }

    {
        std::lock_guard lock(unexpected_data_parts_mutex);
        if (unexpected_data_parts.empty())
        {
            unexpected_data_parts_loading_finished = true;
            unexpected_data_parts_cv.notify_all();
            return;
        }

        LOG_DEBUG(log, "Loading {} unexpected data parts",
            unexpected_data_parts.size());
    }

    ThreadFuzzer::maybeInjectSleep();

    auto blocker = CannotAllocateThreadFaultInjector::blockFaultInjections();

    ThreadPoolCallbackRunnerLocal<void> runner(getUnexpectedPartsLoadingThreadPool().get(), ThreadName::MERGETREE_LOAD_UNEXPECTED_PARTS);

    bool replicated = dynamic_cast<StorageReplicatedMergeTree *>(this) != nullptr;
    bool suspended = false;
    for (auto & load_state : unexpected_data_parts)
    {
        std::lock_guard lock(unexpected_data_parts_mutex);
        if (unexpected_data_parts_loading_canceled)
        {
            runner.waitForAllToFinishAndRethrowFirstError();
            return;
        }

        /// The table was made read-only while its unexpected parts were still loading, see
        /// `StorageMergeTree::alter`. No further part is handed to the pool, and a load that was
        /// queued but has not started yet returns without touching the disk (see the task below),
        /// so only the parts whose loading already started may finish. The rest are loaded when the
        /// setting is toggled back, which schedules this task again.
        if (!areBackgroundWorkersEnabled())
        {
            suspended = true;
            break;
        }

        /// Already loaded by an earlier run of this task that was suspended half way through.
        if (load_state.part)
            continue;

        /// Capturing load_state by reference is fine here because it's a reference to this, which outlives runner
        runner.enqueueAndKeepTrack([this, &load_state, replicated, component_name = Coordination::getCurrentComponent()]()
        {
            /// This load was queued while the table was still writable. The pool runs a bounded
            /// number of loads at a time, so the loop above can be far ahead of it, and a load that
            /// starts after the table became read-only must not detach a part.
            if (!areBackgroundWorkersEnabled())
                return;

            /// Under `leader_election`, detaching renames on shared object storage: only the leader may do it, and
            /// only if it has finished the takeover of its leadership epoch before the part was read and is the
            /// leader in the same epoch after that (see `may_change_loaded_part_on_storage` in
            /// `loadOutdatedDataParts`). Otherwise the broken part is left in place.
            const UInt64 load_epoch = currentLeadershipEpoch();
            const bool is_writable_leader_before_load = isWritableLeaderAtEpoch(load_epoch);

            auto local_component_guard = Coordination::setCurrentComponent(component_name);
            loadUnexpectedDataPart(load_state);

            chassert(load_state.part);
            if (load_state.is_broken && is_writable_leader_before_load && isWritableLeaderAtEpoch(load_epoch))
                load_state.part->renameToDetached("broken-on-start", /*ignore_error=*/ replicated); /// detached parts must not have '_' in prefixes
        }, Priority{});
    }
    runner.waitForAllToFinishAndRethrowFirstError();

    /// Either the loop stopped because the workers were disabled, or it handed out every part but
    /// some queued loads found the workers disabled and returned without loading.
    if (suspended || std::ranges::any_of(unexpected_data_parts, [](const auto & state) { return !state.part; }))
    {
        LOG_DEBUG(log, "Suspended loading unexpected data parts because the background workers are disabled");
        if (!(*getSettings())[MergeTreeSetting::table_readonly])
            unexpected_data_parts_loading_task->scheduleAfter(DISABLED_PARTS_LOADING_RETRY_MS);
        return;
    }

    LOG_DEBUG(log, "Loaded {} unexpected data parts", unexpected_data_parts.size());

    {
        std::lock_guard lock(unexpected_data_parts_mutex);
        unexpected_data_parts_loading_finished = true;
        unexpected_data_parts_cv.notify_all();
    }
}
catch (...)
{
    LOG_FATAL(log, "Loading of unexpected parts failed. "
        "Will terminate to avoid undefined behaviour due to inconsistent set of parts. "
        "Exception: {}", getCurrentExceptionMessage(true));
    std::terminate();
}

void MergeTreeData::loadOutdatedDataParts(bool is_async)
try
{
    /// Started before the metadata commit of a `table_readonly` 1 -> 0 `ALTER`, see `StorageMergeTree::alter`.
    /// Loading detaches broken parts, removes duplicates, and prepares parts for removal, so it waits
    /// for the commit. A rolled-back commit restores `table_readonly` and the task then stays idle
    /// until the next toggle schedules it again. The same holds for a writable table that was made
    /// read-only while this task was still pending from its start: it loads nothing until toggled back.
    if (is_async && !areBackgroundWorkersEnabled())
    {
        if (!(*getSettings())[MergeTreeSetting::table_readonly])
            outdated_data_parts_loading_task->scheduleAfter(DISABLED_PARTS_LOADING_RETRY_MS);
        return;
    }

    {
        std::lock_guard lock(outdated_data_parts_mutex);
        if (outdated_unloaded_data_parts.empty())
        {
            outdated_data_parts_loading_finished = true;
            outdated_data_parts_cv.notify_all();
            triggerBackgroundOperations();
            return;
        }

        LOG_DEBUG(log, "Loading {} outdated data parts {}",
            outdated_unloaded_data_parts.size(),
            is_async ? "asynchronously" : "synchronously");
    }

    /// Stops at table shutdown like the loading below, so a long testing sleep does not delay the shutdown.
    const UInt64 sleep_ms = (*getSettings())[MergeTreeSetting::sleep_before_loading_outdated_parts_ms];
    for (UInt64 slept_ms = 0; slept_ms < sleep_ms; slept_ms += 100)
    {
        {
            std::lock_guard lock(outdated_data_parts_mutex);
            if (is_async && outdated_data_parts_loading_canceled)
                return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(std::min<UInt64>(100, sleep_ms - slept_ms)));
    }
    ThreadFuzzer::maybeInjectSleep();

    /// Acquire shared lock because 'relative_data_path' is used while loading parts.
    TableLockHolder shared_lock;
    if (is_async)
    {
        shared_lock = tryLockForShare(RWLockImpl::NO_QUERY, (*getSettings())[MergeTreeSetting::lock_acquire_timeout_for_background_operations]);
        if (!shared_lock)
        {
            /// The table is being dropped, detached or restarted (e.g. by `SYSTEM RESTART REPLICA`).
            /// It is not an inconsistency of the set of parts, so retry later instead of terminating:
            /// if the table is going away, the task is deactivated in `shutdown` anyway.
            LOG_DEBUG(log, "Cannot lock the table to load outdated data parts because it is being dropped or restarted, will retry later");
            outdated_data_parts_loading_task->scheduleAfter(loading_parts_max_backoff_ms);
            return;
        }
    }

    std::atomic_size_t num_loaded_parts = 0;

    /// A retryable error (e.g. not enough memory or a network error) is not a sign of an inconsistent
    /// set of parts, so the parts that failed with it are put back to the queue and loaded later.
    ///
    /// The workers collect them under a dedicated mutex and must not touch `outdated_data_parts_mutex`:
    /// the cancellation branch below waits for all the workers while holding that mutex,
    /// so a worker that takes it before its future becomes ready would deadlock
    /// `DETACH`, `DROP`, shutdown and `SYSTEM RESTART REPLICA`. The failed parts are returned
    /// to `outdated_unloaded_data_parts` only after all the workers have finished.
    std::mutex failed_parts_mutex;
    PartLoadingTreeNodes failed_parts;
    std::exception_ptr retryable_exception;
    std::atomic_bool has_retryable_exception = false;

    /// Must be called after `runner.waitForAllToFinishAndRethrowFirstError()` and under `outdated_data_parts_mutex`.
    auto requeue_failed_parts = [&]() TSA_REQUIRES(outdated_data_parts_mutex)
    {
        std::lock_guard lock(failed_parts_mutex);
        outdated_unloaded_data_parts.insert(outdated_unloaded_data_parts.end(), failed_parts.begin(), failed_parts.end());
        failed_parts.clear();
    };

    auto blocker = CannotAllocateThreadFaultInjector::blockFaultInjections();

    ThreadPoolCallbackRunnerLocal<void> runner(getOutdatedPartsLoadingThreadPool().get(), ThreadName::MERGETREE_LOAD_OUTDATED_PARTS);

    bool replicated = dynamic_cast<StorageReplicatedMergeTree *>(this) != nullptr;

    /// Why the scheduling loop below stopped handing parts to the thread pool.
    enum class StopReason : uint8_t
    {
        /// `stopOutdatedAndUnexpectedDataPartsLoadingTask`: the table is shutting down.
        Canceled,
        /// The background workers were disabled, see `StorageMergeTree::alter`.
        Suspended,
        /// Every part was handed to the pool.
        Drained,
    };
    StopReason stop_reason = StopReason::Drained;

    while (true)
    {
        ThreadFuzzer::maybeInjectSleep();
        FailPointInjection::pauseFailPoint(FailPoints::mt_pause_before_loading_outdated_part);
        PartLoadingTree::NodePtr part;

        {
            std::lock_guard lock(outdated_data_parts_mutex);

            if (is_async && outdated_data_parts_loading_canceled)
            {
                stop_reason = StopReason::Canceled;
                break;
            }

            /// The table was made read-only while its outdated parts were still loading, see
            /// `StorageMergeTree::alter`. No further part is handed to the pool, and a load that was
            /// queued but has not started yet puts its part back (see the task below), so only the
            /// parts whose loading already started may finish, like any other background operation in
            /// progress. The rest stay unloaded on disk until the setting is toggled back, which
            /// schedules this task again.
            if (is_async && !areBackgroundWorkersEnabled())
            {
                stop_reason = StopReason::Suspended;
                break;
            }

            /// Do not start loading the remaining parts if the loading is going to be retried later anyway.
            if (outdated_unloaded_data_parts.empty() || has_retryable_exception)
                break;

            part = outdated_unloaded_data_parts.back();
            outdated_unloaded_data_parts.pop_back();
        }

        /// The captured locals will outlive runner, so capturing by reference is ok
        auto load_part = [this, my_part = part, &num_loaded_parts, &failed_parts_mutex, &failed_parts,
                          &retryable_exception, &has_retryable_exception, replicated, is_async]()
        {
            FailPointInjection::pauseFailPoint(FailPoints::mt_pause_before_loading_queued_outdated_part);

            /// This load was queued while the table was still writable. The pool runs a bounded
            /// number of loads at a time, so the scheduling loop can be far ahead of it, and a load
            /// that starts after the table became read-only must not touch the disk: the part goes
            /// back to the unloaded ones, and the loop above accounts for it after the pool drained.
            if (is_async && !areBackgroundWorkersEnabled())
            {
                std::lock_guard lock(outdated_data_parts_mutex);
                outdated_unloaded_data_parts.push_back(my_part);
                return;
            }

            auto blocker_for_runner_thread = CannotAllocateThreadFaultInjector::blockFaultInjections();

            /// Under `leader_election` a broken or a duplicate part is detached or removed below by its name, so the
            /// name must still refer to the directory that this load reads. The leadership epoch is sampled before
            /// the load: holding the lease in the same epoch afterwards means that this server was the only writer
            /// all the time in between. A fresh lease alone does not: this server can load the part without the
            /// lease or in an earlier epoch, another leader can then remove the directory and reuse its name for new
            /// data (the block numbers restart when a table starts empty), and this server can take the lease again
            /// before the result of the load is handled. Without `leader_election` the epoch is always zero.
            ///
            /// And the server must have finished the takeover of that epoch before the load, not only hold the lease:
            /// between the acquisition of the lease and the end of the takeover it still has the directories as it
            /// has listed them without the lease, so a part that is read then is not known to be the one that is on
            /// the storage now, and only the takeover itself changes the storage (it detaches the broken parts and
            /// removes the duplicate ones that it loads from its own listing). A load that has started earlier leaves
            /// the part in place, as on a server that is not the leader.
            const UInt64 load_epoch = currentLeadershipEpoch();
            const bool is_writable_leader_before_load = isWritableLeaderAtEpoch(load_epoch);
            auto may_change_loaded_part_on_storage = [this, load_epoch, is_writable_leader_before_load]
            {
                return is_writable_leader_before_load && isWritableLeaderAtEpoch(load_epoch);
            };

            LoadPartResult res;
            try
            {
                FailPointInjection::pauseFailPoint(FailPoints::merge_tree_load_outdated_parts_pause);

                fiu_do_on(FailPoints::merge_tree_load_outdated_parts_retryable_error,
                {
                    throw Exception(ErrorCodes::MEMORY_LIMIT_EXCEEDED, "Injected retryable error while loading outdated part {}", my_part->name);
                });

                res = loadDataPartWithRetries(
                    my_part->info, my_part->name, my_part->disk, my_part,
                    DataPartState::Outdated, data_parts_mutex, loading_parts_initial_backoff_ms,
                    loading_parts_max_backoff_ms, loading_parts_max_tries,
                    my_part->has_queued_shared_storage_incarnation ? &my_part->queued_shared_storage_incarnation : nullptr);
            }
            catch (...)
            {
                if (!isRetryableException(std::current_exception()))
                    throw;

                /// The part is not added to the set of parts if the loading failed, so it can be loaded again from scratch.
                std::lock_guard lock(failed_parts_mutex);
                failed_parts.push_back(my_part);
                if (!retryable_exception)
                    retryable_exception = std::current_exception();
                has_retryable_exception = true;
                return;
            }

            /// The directory was replaced by another one with the same name after the part was queued: the request is
            /// stale, and the replacement is left to the follower refresh or the takeover scan.
            if (res.is_replaced_directory)
                return;

            ++num_loaded_parts;
            /// Under `leader_election`, detaching/removing parts mutates shared object storage,
            /// which only the leader may do, and only in the leadership epoch whose takeover it had
            /// finished before the part was loaded (see `may_change_loaded_part_on_storage`). Otherwise the parts are
            /// loaded read-only and the broken/duplicate ones are left in place. The normal
            /// `preparePartForRemoval` path is itself read-only on a follower — it sets the
            /// removal TID in memory but does not persist it (see the function).
            if (res.is_broken)
            {
                if (may_change_loaded_part_on_storage())
                {
                    forcefullyRemoveBrokenOutdatedPartFromZooKeeperBeforeDetaching(res.part->name);
                    res.part->renameToDetached("broken-on-start", /*ignore_error=*/ replicated); /// detached parts must not have '_' in prefixes
                }
            }
            else if (res.part->is_duplicate)
            {
                if (!res.is_duplicate_of_own_directory && may_change_loaded_part_on_storage())
                    res.part->remove();
            }
            else
                preparePartForRemoval(res.part);
        };

        try
        {
            fiu_do_on(FailPoints::merge_tree_load_outdated_parts_schedule_error,
            {
                throw Exception(ErrorCodes::CANNOT_SCHEDULE_TASK, "Injected scheduling error for outdated part {}", part->name);
            });

            runner.enqueueAndKeepTrack(std::move(load_part), Priority{});
        }
        catch (const Exception & e)
        {
            /// E.g. no thread can be started because queries exhausted the global thread pool.
            /// The pool has not taken the load, so the part is retried later like a retryable load error.
            if (e.code() != ErrorCodes::CANNOT_SCHEDULE_TASK)
                throw;

            std::lock_guard lock(failed_parts_mutex);
            failed_parts.push_back(part);
            if (!retryable_exception)
                retryable_exception = std::current_exception();
            has_retryable_exception = true;
            break;
        }
    }

    /// Wait for every queued load without holding `outdated_data_parts_mutex`: a load that found the
    /// workers disabled takes it to put its part back.
    /// In case of any exception it will be re-thrown and server will be terminated.
    runner.waitForAllToFinishAndRethrowFirstError();

    std::lock_guard lock(outdated_data_parts_mutex);

    /// All the workers have finished, so the parts that failed with a retryable error can be
    /// returned to the queue and `retryable_exception` can be read without synchronization.
    requeue_failed_parts();

    if (stop_reason == StopReason::Canceled)
    {
        LOG_DEBUG(log,
            "Stopped loading outdated data parts because task was canceled. "
            "Loaded {} parts, {} left unloaded", num_loaded_parts.load(), outdated_unloaded_data_parts.size());
        return;
    }

    if (has_retryable_exception)
    {
        /// Synchronous loading (on table drop) has no task to retry with, so it fails fast as before.
        if (!is_async)
            std::rethrow_exception(retryable_exception);

        LOG_WARNING(log, "Loading of outdated data parts was interrupted by a retryable error, will retry later. "
            "Loaded {} parts, {} left unloaded. Error: {}",
            num_loaded_parts.load(), outdated_unloaded_data_parts.size(),
            getExceptionMessage(retryable_exception, /*with_stacktrace=*/ false));

        outdated_data_parts_loading_task->scheduleAfter(loading_parts_max_backoff_ms);
        return;
    }

    /// Either the loop stopped because the workers were disabled, or it handed out every part but
    /// some queued loads found the workers disabled and put their parts back.
    if (stop_reason == StopReason::Suspended || !outdated_unloaded_data_parts.empty())
    {
        LOG_DEBUG(log,
            "Suspended loading outdated data parts because the background workers are disabled. "
            "Loaded {} parts, {} left unloaded", num_loaded_parts.load(), outdated_unloaded_data_parts.size());
        if (!(*getSettings())[MergeTreeSetting::table_readonly])
            outdated_data_parts_loading_task->scheduleAfter(DISABLED_PARTS_LOADING_RETRY_MS);
        return;
    }

    LOG_DEBUG(log, "Loaded {} outdated data parts {}",
        num_loaded_parts.load(), is_async ? "asynchronously" : "synchronously");

    outdated_data_parts_loading_finished = true;
    outdated_data_parts_cv.notify_all();
    /// Transactional merges and mutations wait for the outdated parts to be loaded.
    triggerBackgroundOperations();
}
catch (...)
{
    LOG_FATAL(log, "Loading of outdated parts failed. "
        "Will terminate to avoid undefined behaviour due to inconsistent set of parts. "
        "Exception: {}", getCurrentExceptionMessage(true));
    std::terminate();
}

/// No TSA because of std::unique_lock and std::condition_variable.
void MergeTreeData::waitForOutdatedPartsToBeLoaded() const TSA_NO_THREAD_SAFETY_ANALYSIS
{
    /// Static and read-only tables do not start the outdated-parts loading task, and a started
    /// task loads nothing while the background workers are disabled.
    if (isStaticStorage() || (*getSettings())[MergeTreeSetting::table_readonly] || !areBackgroundWorkersEnabled())
        return;

    /// If waiting is not required, do NOT log and do NOT enable/disable turbo mode to make `waitForOutdatedPartsToBeLoaded` a lightweight check
    {
        std::unique_lock lock(outdated_data_parts_mutex);
        if (outdated_data_parts_loading_canceled)
            throw Exception(ErrorCodes::NOT_INITIALIZED, "Loading of outdated data parts was already canceled");
        if (outdated_data_parts_loading_finished)
            return;
    }

    /// We need to load parts as fast as possible
    getOutdatedPartsLoadingThreadPool().enableTurboMode();
    SCOPE_EXIT({
        /// Let's lower the number of threads e.g. for later ATTACH queries to behave as usual
        getOutdatedPartsLoadingThreadPool().disableTurboMode();
    });

    LOG_TRACE(log, "Will wait for outdated data parts to be loaded");

    QueryStatusPtr query_status;
    if (auto query_context = CurrentThread::tryGetQueryContext())
        query_status = query_context->getProcessListElementSafe();

    std::unique_lock lock(outdated_data_parts_mutex);

    /// Nothing notifies the condition variable on `KILL QUERY` or `max_execution_time`, so wait in slices to notice them.
    /// The query is checked after the last slice too, because the caller changes the table right after the wait.
    bool done = false;
    while (!done)
    {
        done = outdated_data_parts_cv.wait_for(lock, std::chrono::seconds(1), [this]() TSA_NO_THREAD_SAFETY_ANALYSIS
        {
            return outdated_data_parts_loading_finished || outdated_data_parts_loading_canceled;
        });

        if (query_status)
        {
            lock.unlock();
            query_status->checkTimeLimit(OverflowMode::THROW);
            lock.lock();
        }
    }

    if (outdated_data_parts_loading_canceled)
        throw Exception(ErrorCodes::NOT_INITIALIZED, "Loading of outdated data parts was canceled");

    LOG_TRACE(log, "Finished waiting for outdated data parts to be loaded");
}

void MergeTreeData::triggerBackgroundOperations()
{
    background_operations_assignee.trigger();
}

void MergeTreeData::waitForUnexpectedPartsToBeLoaded() const TSA_NO_THREAD_SAFETY_ANALYSIS
{
    /// Background tasks are not run if storage is static, and a started loading task loads nothing
    /// while the background workers are disabled.
    if (isStaticStorage() || !areBackgroundWorkersEnabled())
        return;

    /// If waiting is not required, do NOT log and do NOT enable/disable turbo mode to make `waitForUnexpectedPartsToBeLoaded` a lightweight check
    {
        std::unique_lock lock(unexpected_data_parts_mutex);
        if (unexpected_data_parts_loading_canceled)
            throw Exception(ErrorCodes::NOT_INITIALIZED, "Loading of unexpected data parts was already canceled");
        if (unexpected_data_parts_loading_finished)
            return;
    }

    /// We need to load parts as fast as possible
    getUnexpectedPartsLoadingThreadPool().enableTurboMode();
    SCOPE_EXIT({
        /// Let's lower the number of threads e.g. for later ATTACH queries to behave as usual
        getUnexpectedPartsLoadingThreadPool().disableTurboMode();
    });

    LOG_TRACE(log, "Will wait for unexpected data parts to be loaded");

    std::unique_lock lock(unexpected_data_parts_mutex);

    unexpected_data_parts_cv.wait(lock, [this]() TSA_NO_THREAD_SAFETY_ANALYSIS
    {
        return unexpected_data_parts_loading_finished || unexpected_data_parts_loading_canceled;
    });

    if (unexpected_data_parts_loading_canceled)
        throw Exception(ErrorCodes::NOT_INITIALIZED, "Loading of unexpected data parts was canceled");

    LOG_TRACE(log, "Finished waiting for unexpected data parts to be loaded");
}

void MergeTreeData::startOutdatedAndUnexpectedDataPartsLoadingTask()
{
    if (outdated_data_parts_loading_task)
        outdated_data_parts_loading_task->activateAndSchedule();
    if (unexpected_data_parts_loading_task)
        unexpected_data_parts_loading_task->activateAndSchedule();
}

void MergeTreeData::stopOutdatedAndUnexpectedDataPartsLoadingTask()
{
    if (outdated_data_parts_loading_task)
    {
        {
            std::lock_guard lock(outdated_data_parts_mutex);
            outdated_data_parts_loading_canceled = true;
        }

        outdated_data_parts_loading_task->deactivate();
        outdated_data_parts_cv.notify_all();
    }

    if (unexpected_data_parts_loading_task)
    {
        {
            std::lock_guard lock(unexpected_data_parts_mutex);
            unexpected_data_parts_loading_canceled = true;
        }

        unexpected_data_parts_loading_task->deactivate();
        unexpected_data_parts_cv.notify_all();
    }
}

PrimaryIndexCachePtr MergeTreeData::getPrimaryIndexCache() const
{
    bool use_primary_key_cache = (*getSettings())[MergeTreeSetting::use_primary_key_cache];
    bool primary_key_lazy_load = (*getSettings())[MergeTreeSetting::primary_key_lazy_load];

    if (!use_primary_key_cache || !primary_key_lazy_load)
        return nullptr;

    return getContext()->getPrimaryIndexCache();
}

MergeTreeData::CachesToPrewarm MergeTreeData::getCachesToPrewarm(size_t part_uncompressed_bytes) const
{
    CachesToPrewarm result;
    auto settings = getSettings();

    /// Do not load data to caches for small parts because
    /// they will be likely replaced by merge immediately.
    size_t min_bytes_to_prewarm = (*settings)[MergeTreeSetting::min_bytes_to_prewarm_caches];

    if (part_uncompressed_bytes && part_uncompressed_bytes < min_bytes_to_prewarm)
        return result;

    if ((*settings)[MergeTreeSetting::prewarm_primary_key_cache])
        result.primary_index_cache = getPrimaryIndexCache();

    if ((*settings)[MergeTreeSetting::prewarm_statistics_cache])
        result.statistics_cache = getContext()->getStatisticsCache();

    if ((*settings)[MergeTreeSetting::prewarm_mark_cache])
    {
        result.mark_cache = getContext()->getMarkCache();
        result.index_mark_cache = getContext()->getIndexMarkCache();
    }

    return result;
}

static MergeTreeData::DataPartsVector getDataPartsForPrewarming(const MergeTreeData & storage)
{
    auto parts = storage.getDataPartsVectorForInternalUsage();
    /// Prefer recent partitions, then recently modified parts.
    std::ranges::sort(parts, std::greater{}, [](const auto & part)
    {
        return std::make_tuple(part->getMinMaxDate().second, part->getMinMaxTime().second, part->modification_time);
    });
    return parts;
}

void MergeTreeData::prewarmCaches(ThreadPool & pool, const CachesToPrewarm & caches)
{
    if (!caches.hasAny())
        return;

    Stopwatch watch;
    LOG_TRACE(log, "Prewarming caches");

    auto data_parts = getDataPartsForPrewarming(*this);

    double index_ratio_to_prewarm = getContext()->getServerSettings()[ServerSetting::primary_index_cache_prewarm_ratio];
    double marks_ratio_to_prewarm = getContext()->getServerSettings()[ServerSetting::mark_cache_prewarm_ratio];
    double index_mark_ratio_to_prewarm = getContext()->getServerSettings()[ServerSetting::index_mark_cache_prewarm_ratio];
    double statistics_ratio_to_prewarm = getContext()->getServerSettings()[ServerSetting::statistics_cache_prewarm_ratio];

    Names columns_to_prewarm_marks;

    if (caches.mark_cache)
    {
        auto metadata_snaphost = getInMemoryMetadataPtr(getContext(), false);
        columns_to_prewarm_marks = getColumnsToPrewarmMarks(*getSettings(), metadata_snaphost->getColumns().getAllPhysical());
    }

    /// Created first, so it outlives runner
    auto enough_space = [&](const auto & cache, double ratio_to_prewarm)
    {
        return static_cast<double>(cache->sizeInBytes()) < static_cast<double>(cache->maxSizeInBytes()) * ratio_to_prewarm;
    };

    /// Allocate runner on stack after all used local variables to make its destructor
    /// is called first and all tasks stopped before local variables are being destroyed.
    ThreadPoolCallbackRunnerLocal<void> runner(pool, ThreadName::MERGETREE_PREWARM_CACHE);

    for (const auto & part : data_parts)
    {
        bool added_task = false;

        if (caches.primary_index_cache && !part->isIndexLoaded() && enough_space(caches.primary_index_cache, index_ratio_to_prewarm))
        {
            /// Capturing by reference here is fine:
            /// enough_space is created before runner and outlives it
            /// caches is passed as const-ref to the method and outlives the runner
            /// part belongs to data_parts, which is created before runner and outlives it
            runner.enqueueAndKeepTrack([&enough_space, &caches, index_ratio_to_prewarm, &part, current_component = Coordination::getCurrentComponent()]
            {
                auto component_guard = Coordination::setCurrentComponent(current_component);
                /// Check again, because another task may have filled the cache while this task was waiting in the queue.
                /// The cache still may be filled slightly more than `index_ratio_to_prewarm`, but it's ok.
                if (enough_space(caches.primary_index_cache, index_ratio_to_prewarm))
                    part->loadIndexToCache(*caches.primary_index_cache);
            });

            added_task = true;
        }

        if (caches.mark_cache && enough_space(caches.mark_cache, marks_ratio_to_prewarm))
        {
            runner.enqueueAndKeepTrack([&enough_space, &caches, marks_ratio_to_prewarm, &part, &columns_to_prewarm_marks, current_component = Coordination::getCurrentComponent()]
            {
                auto component_guard = Coordination::setCurrentComponent(current_component);
                if (enough_space(caches.mark_cache, marks_ratio_to_prewarm))
                    part->loadMarksToCache(columns_to_prewarm_marks, caches.mark_cache.get());
            });

            added_task = true;
        }

        if (caches.index_mark_cache && enough_space(caches.index_mark_cache, index_mark_ratio_to_prewarm))
        {
            runner.enqueueAndKeepTrack([&enough_space, &caches, index_mark_ratio_to_prewarm, &part, current_component = Coordination::getCurrentComponent()]
            {
                auto component_guard = Coordination::setCurrentComponent(current_component);
                if (enough_space(caches.index_mark_cache, index_mark_ratio_to_prewarm))
                    part->loadIndexMarksToCache(caches.index_mark_cache.get());
            });

            added_task = true;
        }

        if (caches.statistics_cache && enough_space(caches.statistics_cache, statistics_ratio_to_prewarm))
        {
            runner.enqueueAndKeepTrack([&enough_space, &caches, statistics_ratio_to_prewarm, &part, current_component = Coordination::getCurrentComponent()]
            {
                auto component_guard = Coordination::setCurrentComponent(current_component);
                if (enough_space(caches.statistics_cache, statistics_ratio_to_prewarm))
                    part->loadStatisticsToCache(*caches.statistics_cache);
            });

            added_task = true;
        }

        if (!added_task)
            break;
    }

    runner.waitForAllToFinishAndRethrowFirstError();
    LOG_TRACE(log, "Prewarmed caches in {:.3f} seconds", watch.elapsedSeconds());
}

void MergeTreeData::prewarmVectorSimilarityIndexCache(ThreadPool & pool, const ContextPtr & query_context, const String & index_name)
{
    const auto cache = query_context->getVectorSimilarityIndexCache();
    if (!cache)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Vector similarity index cache is not configured");

    const auto metadata = getInMemoryMetadataPtr(query_context, false);
    const auto & indices = metadata->getSecondaryIndices();
    MergeTreeIndices vector_indices;
    for (const auto & desc : indices)
    {
        if (!index_name.empty() && desc.name != index_name)
            continue;
        if (desc.type == "vector_similarity")
            vector_indices.push_back(MergeTreeIndexFactory::instance().get(metadata, desc, *getSettings()));
        else if (!index_name.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Index {} has type {}, expected vector_similarity", backQuote(index_name), desc.type);
    }

    if (vector_indices.empty())
    {
        if (index_name.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table {} has no vector similarity index", getStorageID().getNameForLogs());
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table {} has no index {}{}",
            getStorageID().getNameForLogs(), backQuote(index_name), indices.getHintsMessage(index_name));
    }

    const auto query_status = query_context->getProcessListElementSafe();
    const double ratio = query_context->getServerSettings()[ServerSetting::vector_similarity_index_cache_prewarm_ratio];
    const auto should_stop = [&, generation = cache->getGeneration()]
    {
        if (query_status && !query_status->checkTimeLimit())
            return true;

        const size_t max_entries = cache->maxCount();
        return (max_entries && cache->count() >= max_entries)
            || static_cast<double>(cache->sizeInBytes()) >= static_cast<double>(cache->maxSizeInBytes()) * ratio
            || cache->getGeneration() != generation;
    };

    if (should_stop())
        return;

    const auto reader_settings = MergeTreeReaderSettings::createFromContext(query_context);
    const auto mark_cache = query_context->getIndexMarkCache();
    const auto uncompressed_cache = query_context->getIndexUncompressedCache();
    const auto prewarm = [&, component = Coordination::getCurrentComponent()](const DataPartPtr & part, const MergeTreeIndexPtr & index)
    {
        auto component_guard = Coordination::setCurrentComponent(component);
        if (should_stop() || !index->getDeserializedFormat(*part, index->getFileName()))
            return;

        const size_t marks = part->index_granularity->getMarksCountForSkipIndex(index->getGranularity());
        if (!marks)
            return;

        auto part_info = std::make_shared<LoadedMergeTreeDataPartInfoForReader>(part, std::make_shared<AlterConversions>());
        MergeTreeIndexReader reader(
            index, part_info, marks, MarkRanges{{0, marks}}, mark_cache.get(), uncompressed_cache.get(),
            cache.get(), reader_settings, /*interruptible_marks_read=*/ true);

        for (size_t mark = 0; mark < marks; ++mark)
        {
            if (should_stop() || part->getState() != DataPartState::Active)
                break;

            MergeTreeIndexGranulePtr granule;
            reader.read(mark, /*condition=*/ nullptr, granule, /*readable_ranges=*/ nullptr, /*index_read_task=*/ nullptr);
        }
    };

    ThreadPoolCallbackRunnerLocal<void> runner(pool, ThreadName::MERGETREE_PREWARM_CACHE);
    for (const auto & part : getDataPartsForPrewarming(*this))
    {
        if (should_stop())
            break;

        for (const auto & index : vector_indices)
            runner.enqueueAndKeepTrack([&prewarm, part, index] { prewarm(part, index); });
    }
    runner.waitForAllToFinishAndRethrowFirstError();
}

/// Is the part directory old.
/// True if its modification time and the modification time of all files inside it is less then threshold.
/// (Only files on the first level of nesting are considered).
static bool isOldPartDirectory(const DiskPtr & disk, const String & directory_path, time_t threshold)
{
    if (!disk->existsDirectory(directory_path) || disk->getLastModified(directory_path).epochTime() > threshold)
        return false;

    for (auto it = disk->iterateDirectory(directory_path); it->isValid(); it->next())
        if (disk->getLastModified(it->path()).epochTime() > threshold)
            return false;

    return true;
}

size_t MergeTreeData::clearOldTemporaryDirectories(size_t custom_directories_lifetime_seconds, std::span<const std::string_view> valid_prefixes)
{
    size_t cleared_count = 0;

    cleared_count += clearOldTemporaryDirectories(relative_data_path, custom_directories_lifetime_seconds, valid_prefixes);

    if (allowRemoveStaleMovingParts())
    {
        static constexpr std::array<std::string_view, 1> moving_prefixes = {""};
        /// Clear _all_ parts from the `moving` directory
        cleared_count += clearOldTemporaryDirectories(pathToGenericString(fs::path(relative_data_path) / "moving"), custom_directories_lifetime_seconds, moving_prefixes);
    }

    return cleared_count;
}

size_t MergeTreeData::clearOldTemporaryDirectories(const String & root_path, size_t custom_directories_lifetime_seconds, std::span<const std::string_view> valid_prefixes)
{
    /// If the method is already called from another thread, then we don't need to do anything.
    std::unique_lock lock(clear_old_temporary_directories_mutex, std::defer_lock);
    if (!lock.try_lock())
        return 0;

    /// The leadership epoch of this sweep under `leader_election`, sampled before the directories are listed:
    /// see the check before the removal below. It is always zero without `leader_election`.
    const UInt64 cleanup_epoch = currentLeadershipEpoch();

    time_t current_time = time(nullptr);
    ssize_t deadline = current_time - custom_directories_lifetime_seconds;

    size_t cleared_count = 0;

    /// Delete temporary directories older than a the specified age.
    for (const auto & disk : getDisks())
    {
        if (disk->isBroken())
            continue;

        if (!disk->existsDirectory(root_path))
            continue;

        for (auto it = disk->iterateDirectory(root_path); it->isValid(); it->next())
        {
            const std::string & basename = it->name();
            bool start_with_valid_prefix = false;
            for (const auto & prefix : valid_prefixes)
            {
                if (std::string_view(basename).starts_with(prefix))
                {
                    start_with_valid_prefix = true;
                    break;
                }
            }

            if (!start_with_valid_prefix)
                continue;

            const std::string & full_path = fullPath(disk, it->path());

            try
            {
                if (isOldPartDirectory(disk, it->path(), deadline))
                {
                    ThreadFuzzer::maybeInjectSleep();

                    /// Hold the name until the removal below is done, so a concurrent claim waits for it
                    /// instead of recreating the directory under our feet.
                    auto cleanup_hold = temporary_parts.tryHoldForCleanup(basename);
                    if (!cleanup_hold)
                    {
                        /// Actually we don't rely on temporary_directories_lifetime when removing old temporary
                        /// directories, it's just an extra level of protection just in case we have a bug.
                        LOG_INFO(LogFrequencyLimiter(log.load(), 10), "{} is in use (by merge/mutation/INSERT) (consider increasing temporary_directories_lifetime setting)", full_path);
                        continue;
                    }

                    if (!disk->existsDirectory(it->path()))
                    {
                        /// We should recheck that the dir exists, otherwise we can get "No such file or directory"
                        /// due to a race condition with "Renaming temporary part" (temporary part holder could be already released, so the check above is not enough)
                        LOG_WARNING(log, "Temporary directory {} suddenly disappeared while iterating, assuming it was concurrently renamed to persistent", it->path());
                        continue;
                    }

                    /// Under `leader_election` the sweep can be suspended for longer than the lease lasts: the listing,
                    /// the check of the age and every removal are requests to the object storage. The directory that
                    /// was found old above can by now be another one with the same name, which the next leader has
                    /// created: the hold above coordinates only the threads of this server.
                    /// So a directory is removed only while this node still holds the
                    /// lease in the epoch in which the sweep has listed it and has checked its age, as a part is in
                    /// `clearPartsFromFilesystemImplMaybeInParallel`. The other directories are left to the leader.
                    /// Without `leader_election` the cleanup is always allowed, and the epoch does not change.
                    if (!canRunDestructiveCleanup() || currentLeadershipEpoch() != cleanup_epoch)
                    {
                        LOG_INFO(log, "Not removing temporary directory {} and stopping the cleanup of temporary directories: "
                            "the leadership lease went stale, or the leadership epoch has changed since the cleanup started "
                            "(leader_election)", full_path);
                        return cleared_count;
                    }

                    LOG_WARNING(log, "Removing temporary directory {}", full_path);

                    removeSharedTemporaryDirectory(disk, it->path());
                    ++cleared_count;
                }
            }
            catch (const fs::filesystem_error & e)
            {
                if (e.code() == std::errc::no_such_file_or_directory)
                {
                    /// If the file is already deleted, do nothing.
                }
                else
                    throw;
            }
        }
    }

    return cleared_count;
}

namespace
{

/// See `MergeTreeData::getDetachedDirectoryNameForAttach`.
constexpr std::string_view ATTACHING_PREFIX = "attaching_";
constexpr std::string_view ATTACHING_EPOCH_PREFIX = "attaching_epoch";

/// The name of the part in the name that `ATTACH` has given to its directory in `detached/`:
/// `attaching_epoch<N>_<32 hexadecimal digits>_<part>` (a table with `leader_election`, see
/// `MergeTreeData::getLeadershipEpochName`) or `attaching_<part>`.
/// The name of a part does not start with `epoch`, so the two forms are told apart.
std::string_view getPartNameFromDetachedDirectoryNameForAttach(std::string_view name)
{
    chassert(name.starts_with(ATTACHING_PREFIX));

    if (name.starts_with(ATTACHING_EPOCH_PREFIX))
    {
        static constexpr size_t instance_size = 32;

        size_t pos = ATTACHING_EPOCH_PREFIX.size();
        while (pos < name.size() && isNumericASCII(name[pos]))
            ++pos;

        /// `_<instance>_` and at least one character of the name of the part.
        if (pos > ATTACHING_EPOCH_PREFIX.size()
            && name.size() > pos + instance_size + 2
            && name[pos] == '_'
            && std::all_of(name.begin() + pos + 1, name.begin() + pos + 1 + instance_size, isHexDigit)
            && name[pos + 1 + instance_size] == '_')
            return name.substr(pos + instance_size + 2);
    }

    return name.substr(ATTACHING_PREFIX.size());
}

}

size_t MergeTreeData::renameTemporaryDirectoriesOfEarlierLeaders()
{
    static constexpr std::string_view takeover_suffix = "_takeover";

    /// The new names have the name of the leadership epoch, not its number: the number is a counter of this server,
    /// so a directory that another server has renamed could already have the name with it.
    const String epoch_name = getLeadershipEpochName(currentLeadershipEpoch());
    size_t renamed_count = 0;

    /// The temporary directories of this server have its token in their names (see `getPostfixForTempPartName`).
    const String own_token = getPostfixForTempPartName();
    const String own_token_in_name = own_token.empty() ? String() : fmt::format("_{}_", own_token);

    for (const auto & disk : getDisks())
    {
        if (disk->isBroken() || disk->isReadOnly() || disk->isWriteOnce())
            continue;

        /// The directories are collected first: a rename changes the directory that is being listed.
        VectorWithMemoryTracking<std::pair<String, String>> renames;
        /// No operation of this server takes one of these names while its directory is renamed.
        VectorWithMemoryTracking<scope_guard> holds;

        if (disk->existsDirectory(relative_data_path))
        {
            for (auto it = disk->iterateDirectory(relative_data_path); it->isValid(); it->next())
            {
                /// The same names that the scan of the parts skips as temporary (see `loadNewlyAppearedParts`).
                /// The files with such names (a `tmp_mutation_*.txt`) are not what a part is published from.
                const String name = it->name();
                if (!name.starts_with("tmp") || !disk->existsDirectory(it->path()))
                    continue;

                auto hold = temporary_parts.tryHoldForCleanup(name);
                if (!hold && !own_token_in_name.empty() && name.contains(own_token_in_name))
                {
                    /// An operation of this server that was admitted in an earlier leadership epoch still works in
                    /// the directory. It is not a publication that can arrive late: the operation checks the epoch
                    /// before every rename, under `takeover_publication_mutex`, which the takeover holds since before
                    /// its listing: a rename whose check has passed was finished before the listing, and a later one
                    /// is refused. The token tells that the directory is the one of that operation: a name without
                    /// it can be a directory of another server.
                    LOG_DEBUG(log, "Leaving the temporary directory {}: an operation of this server works in it", fullPath(disk, it->path()));
                    continue;
                }
                if (hold)
                    holds.push_back(std::move(hold));

                renames.emplace_back(
                    it->path(),
                    pathToGenericString(fs::path(relative_data_path) / fmt::format("delete_tmp_{}{}{}", name, takeover_suffix, epoch_name)));
            }
        }

        const String detached_path = pathToGenericString(fs::path(relative_data_path) / DETACHED_DIR_NAME);
        if (disk->existsDirectory(detached_path))
        {
            for (auto it = disk->iterateDirectory(detached_path); it->isValid(); it->next())
            {
                const String name = it->name();
                if (!name.starts_with(ATTACHING_PREFIX) || !disk->existsDirectory(it->path()))
                    continue;

                /// The name of the part, so that the command can be repeated. The directory does not get the name
                /// that it has now again: the repeated command gives a name with its own leadership epoch
                /// (see `getDetachedDirectoryNameForAttach`).
                String new_path = pathToGenericString(fs::path(detached_path) / getPartNameFromDetachedDirectoryNameForAttach(name));
                if (disk->existsDirectory(new_path))
                    new_path += fmt::format("{}{}", DetachedPartInfo::TRY_N_SUFFIX, thread_local_rng());

                renames.emplace_back(it->path(), std::move(new_path));
            }
        }

        for (const auto & [path_from, path_to] : renames)
        {
            /// As for the detach of a broken part in `loadNewlyAppearedParts`: this runs on the thread that renews the
            /// lease, so the lease can expire meanwhile.
            if (!mayMutateSharedStorage())
                throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                    "The leader lease was not renewed within the session timeout during leadership takeover; "
                    "refusing to rename the directory {} of an earlier leader as a possibly stale leader",
                    fullPath(disk, path_from));

            LOG_INFO(log, "Renaming the directory {} of an earlier leader to {}, so that it cannot be published as a part any more",
                fullPath(disk, path_from), fullPath(disk, path_to));

            disk->moveDirectory(path_from, path_to);
            ++renamed_count;
        }
    }

    return renamed_count;
}

scope_guard MergeTreeData::getTemporaryPartDirectoryHolder(const String & part_dir_name) const
{
    temporary_parts.add(part_dir_name);
    return [this, part_dir_name]() { temporary_parts.remove(part_dir_name); };
}

bool MergeTreeData::holdsLeaseOfEpoch(UInt64 epoch) const
{
    /// The state first, the epoch second: a lease that was lost and taken again gives another epoch.
    return mayMutateSharedStorage() && currentLeadershipEpoch() == epoch;
}

std::function<bool()> MergeTreeData::getRemovalGuardOfFailedCopy() const
{
    if (!hasLeaderElection())
        return {};

    return [this, epoch = currentLeadershipEpoch()]
    {
        return holdsLeaseOfEpoch(epoch);
    };
}

void MergeTreeData::removeSharedTemporaryDirectory(const DiskPtr & disk, const String & relative_path) const
{
    /// A temporary part could be downloaded with zero-copy replication, and we don't control the amount
    /// of refs for temporary parts, so we cannot decide whether the blobs can be removed. Keep them.
    bool keep_shared = false;
    if (disk->supportZeroCopyReplication() && (*getSettings())[MergeTreeSetting::allow_remote_fs_zero_copy_replication] && supportsReplication())
    {
        LOG_WARNING(log, "Since zero-copy replication is enabled we are not going to remove blobs from shared storage for {}", fullPath(disk, relative_path));
        keep_shared = true;
    }

    disk->removeSharedRecursive(relative_path, keep_shared, {});
}

void MergeTreeData::reclaimStaleTemporaryPartDirectory(const DiskPtr & disk, const String & part_dir_name) const
{
    /// Only temporary names may be auto-reclaimed. Elsewhere (e.g. "detached/<dir>" during ATTACH) the
    /// directory contents are the payload, and reclaiming would destroy user data.
    if (!startsWith(part_dir_name, "tmp") || part_dir_name.contains('/'))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot reclaim {}: not a temporary part directory name", part_dir_name);

    /// The claim is what makes the removal safe: with the name owned, an existing directory can only be
    /// a leftover of an earlier attempt that used the same deterministic name.
    if (!temporary_parts.contains(part_dir_name))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot reclaim {}: the name is not claimed", part_dir_name);

    /// For testing: simulate such a leftover, non-empty so the removal below has something to do.
    fiu_do_on(FailPoints::claim_inject_stale_part_dir,
    {
        auto injected_part_dir = fs::path(relative_data_path) / part_dir_name;
        disk->createDirectories(pathToGenericString(injected_part_dir));
        auto out = disk->writeFile(pathToGenericString(injected_part_dir / "stale_dummy_file.txt"));
        writeString("stale", *out);
        out->finalize();
    });

    String relative_part_dir = pathToGenericString(fs::path(relative_data_path) / part_dir_name);
    if (!disk->existsDirectory(relative_part_dir))
        return;

    LOG_WARNING(log, "Removing stale temporary directory {}", fullPath(disk, relative_part_dir));

    removeSharedTemporaryDirectory(disk, relative_part_dir);
}

scope_guard MergeTreeData::claimTemporaryPartDirectory(const DiskPtr & disk, const String & part_dir_name, bool may_have_leftover) const
{
    scope_guard temporary_directory_lock = getTemporaryPartDirectoryHolder(part_dir_name);

    if (may_have_leftover)
        reclaimStaleTemporaryPartDirectory(disk, part_dir_name);

    return temporary_directory_lock;
}

MergeTreeData::MutableDataPartPtr MergeTreeData::asMutableDeletingPart(const DataPartPtr & part)
{
    auto state = part->getState();
    if (state != DataPartState::Deleting && state != DataPartState::DeleteOnDestroy)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Cannot remove part {}, because it has state: {}", part->name, magic_enum::enum_name(state));

    return std::const_pointer_cast<IMergeTreeDataPart>(part);
}

MergeTreeData::DataPartsVector MergeTreeData::grabOldParts(bool force, const OutdatedPartPredicate & may_be_used_by_other_servers)
{
    DataPartsVector res;

    /// Test hook: simulate a cleanup round that cannot remove any outdated part yet (for
    /// example, every part is still held by a long-running reader, or a delete rolled back
    /// after an I/O failure). Used to check that dependent cleanup steps such as
    /// `clearEmptyParts` do not act as if the outdated parts were gone.
    fiu_do_on(FailPoints::merge_tree_grab_old_parts_skip, { return res; });

    /// If the method is already called from another thread, then we don't need to do anything.
    std::unique_lock lock(grab_old_parts_mutex, std::defer_lock);
    if (!lock.try_lock())
        return res;

    /// Concurrent parts removal is disabled for "zero-copy replication" (a non-production feature),
    /// because parts removal involves hard links and concurrent hard link operations don't work correctly
    /// in the "zero-copy replication" (because it is a non-production feature).
    /// Please don't use "zero-copy replication" (a non-production feature) in production.
    /// It is not ready for production usage. Don't use it.

    bool need_remove_parts_in_order = supportsReplication() && !isSharedStorage() && (*getSettings())[MergeTreeSetting::allow_remote_fs_zero_copy_replication];

    if (need_remove_parts_in_order)
    {
        bool has_zero_copy_disk = false;
        for (const auto & disk : getDisks())
        {
            if (disk->supportZeroCopyReplication())
            {
                has_zero_copy_disk = true;
                break;
            }
        }
        need_remove_parts_in_order = has_zero_copy_disk;
    }

    std::vector<DataPartIteratorByStateAndInfo> parts_to_delete;
    std::vector<MergeTreePartInfo> skipped_parts;

    auto has_skipped_mutation_parent = [&skipped_parts, need_remove_parts_in_order] (const DataPartPtr & part)
    {
        if (!need_remove_parts_in_order)
            return false;

        for (const auto & part_info : skipped_parts)
            if (part->info.isMutationChildOf(part_info))
                return true;

        return false;
    };

    auto time_now = time(nullptr);

    {
        auto removal_limit = (*getSettings())[MergeTreeSetting::simultaneous_parts_removal_limit];
        size_t current_removal_limit = removal_limit == 0 ? std::numeric_limits<size_t>::max() : static_cast<size_t>(removal_limit);

        auto parts_lock = lockParts();

        auto outdated_parts_range = getDataPartsStateRange(DataPartState::Outdated);
        for (auto it = outdated_parts_range.begin(); it != outdated_parts_range.end(); ++it)
        {
            if (parts_to_delete.size() == current_removal_limit)
            {
                LOG_TRACE(log, "Found {} parts to remove and reached the limit for one removal iteration", current_removal_limit);
                break;
            }

            const DataPartPtr & part = *it;

            part->last_removal_attempt_time.store(time_now, std::memory_order_relaxed);

            /// Do not remove outdated part if it may be visible for some transaction
            if (!part->version->canBeRemoved())
            {
                part->removal_state.store(DataPartRemovalState::VISIBLE_TO_TRANSACTIONS, std::memory_order_relaxed);
                skipped_parts.push_back(part->info);
                continue;
            }

            /// Grab only parts that are not used by anyone (SELECTs for example).
            if (!isSharedPtrUnique(part))
            {
                part->removal_state.store(DataPartRemovalState::NON_UNIQUE_OWNERSHIP, std::memory_order_relaxed);
                skipped_parts.push_back(part->info);
                continue;
            }

            /// Above the `force` branch below: a forced round must not remove a part from under a query of another
            /// server either.
            if (may_be_used_by_other_servers && may_be_used_by_other_servers(part))
            {
                part->removal_state.store(DataPartRemovalState::MAY_BE_USED_BY_OTHER_SERVERS, std::memory_order_relaxed);
                skipped_parts.push_back(part->info);
                continue;
            }

            /// Above the `force` branch below: a forced round must not drop another part's kills either.
            if (isPinnedByDeleteBitmap(*part, parts_lock))
            {
                part->removal_state.store(DataPartRemovalState::PINNED_BY_DELETE_BITMAP, std::memory_order_relaxed);
                skipped_parts.push_back(part->info);
                continue;
            }

            /// First remove all covered parts, then remove covering empty part
            /// Avoids resurrection of old parts for MergeTree and issues with unexpected parts for Replicated
            /// The covered parts that are not loaded yet are not known, so wait for the outdated parts to be loaded.
            if (part->rows_count == 0
                && (!outdated_data_parts_loading_finished.load() || hasCoveredRetiredParts(part, parts_lock)))
            {
                part->removal_state.store(DataPartRemovalState::EMPTY_PART_COVERS_OTHER_PARTS, std::memory_order_relaxed);
                skipped_parts.push_back(part->info);
                continue;
            }

            auto part_remove_time = part->remove_time.load(std::memory_order_relaxed);
            bool reached_removal_time = part_remove_time <= time_now && time_now - part_remove_time >= (*getSettings())[MergeTreeSetting::old_parts_lifetime].totalSeconds();
            if ((reached_removal_time && !has_skipped_mutation_parent(part)) || force
                || (part->version->getInfo().creation_csn == Tx::RolledBackCSN
                    && (*getSettings())[MergeTreeSetting::remove_rolled_back_parts_immediately]))
            {
                if (part->removal_state.load(std::memory_order_relaxed) == DataPartRemovalState::REMOVE_ROLLED_BACK)
                    part->removal_state.store(DataPartRemovalState::REMOVE_RETRY, std::memory_order_relaxed);
                else
                    part->removal_state.store(DataPartRemovalState::REMOVE, std::memory_order_relaxed);
                parts_to_delete.emplace_back(it);
            }
            else
            {
                if (!reached_removal_time)
                    part->removal_state.store(DataPartRemovalState::NOT_REACHED_REMOVAL_TIME, std::memory_order_relaxed);
                else
                    part->removal_state.store(DataPartRemovalState::HAS_SKIPPED_MUTATION_PARENT, std::memory_order_relaxed);
                skipped_parts.push_back(part->info);
                continue;
            }
        }

        res.reserve(parts_to_delete.size());
        for (const auto & it_to_delete : parts_to_delete)
        {
            res.emplace_back(*it_to_delete);
            modifyPartState(it_to_delete, DataPartState::Deleting, parts_lock);
        }
    }

    if (!res.empty())
        LOG_TRACE(log, "Skipped {} old parts, found {} old parts to remove. Parts: [{}]",
                  skipped_parts.size(), res.size(), fmt::join(getPartsNames(res), ", "));

    return res;
}


void MergeTreeData::rollbackDeletingParts(const MergeTreeData::DataPartsVector & parts)
{
    auto lock = lockParts();
    for (const auto & part : parts)
    {
        /// We should modify it under data_parts_mutex
        part->assertState({DataPartState::Deleting});
        modifyPartState(part, DataPartState::Outdated, lock);
        part->removal_state.store(DataPartRemovalState::REMOVE_ROLLED_BACK, std::memory_order_relaxed);
    }
}

void MergeTreeData::removePartsFinally(const MergeTreeData::DataPartsVector & parts, MergeTreeData::DataPartsVector * removed_parts)
{
    if (parts.empty())
        return;

    {
        auto lock = lockParts();

        /// TODO: use data_parts iterators instead of pointers
        for (const auto & part : parts)
        {
            /// Temporary does not present in data_parts_by_info.
            if (part->getState() == DataPartState::Temporary)
                continue;

            auto it = data_parts_by_info.find(part->info);
            if (it == data_parts_by_info.end())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Deleting data part {} doesn't exist", part->name);

            (*it)->assertState({DataPartState::Deleting});

            LOG_TEST(log, "removePartsFinally: removing {} from data_parts_indexes", (*it)->getNameWithState());
            data_parts_indexes.erase(it);

            if (removed_parts)
                removed_parts->push_back(part);
        }
    }

    /// The parts are out of the set now, so nothing can resolve them and nothing will consult what
    /// the unique-key bitmap store still has indexed under their names. Outside the lock above:
    /// the reclaim takes a shared parts lock.
    dropUniqueKeyBitmaps(parts);

    LOG_DEBUG(log, "Removing {} parts from memory: Parts: [{}]", parts.size(), fmt::join(parts, ", "));

    /// Parts removed by DROP TABLE do not pass through here; dropAllData() logs them itself.
    writePartRemovalLog(parts);
}

void MergeTreeData::writePartRemovalLog(const DataPartsVector & parts) const
try
{
    /// Data parts is still alive (since DataPartsVector holds shared_ptrs) and contain useful metainformation for logging
    auto table_id = getStorageID();
    if (auto part_log = getContext()->getPartLog())
    {
        PartLogElement part_log_elem;

        part_log_elem.event_type = PartLogElement::REMOVE_PART;

        const auto time_now = std::chrono::system_clock::now();
        part_log_elem.event_time = timeInSeconds(time_now);
        part_log_elem.event_time_microseconds = timeInMicroseconds(time_now);

        part_log_elem.duration_ms = 0;

        part_log_elem.database_name = table_id.database_name;
        part_log_elem.table_name = table_id.table_name;
        part_log_elem.table_uuid = table_id.uuid;

        PartitionKeySamples partition_key_samples;
        for (const auto & part : parts)
        {
            part_log_elem.partition_id = part->info.getPartitionId();
            part_log_elem.partition = part->partition.serializeToString(partition_key_samples.get(*part));
            part_log_elem.part_name = part->name;
            part_log_elem.bytes_compressed_on_disk = part->getBytesOnDisk();
            part_log_elem.bytes_uncompressed = part->getBytesUncompressedOnDisk();
            part_log_elem.rows = part->rows_count;
            part_log_elem.part_format = part->getFormat();

            part_log->add([&](PartLogElement & element) { element = part_log_elem; });
        }
    }
}
catch (...)
{
    tryLogCurrentException(log, __PRETTY_FUNCTION__);
}


void MergeTreeData::clearPartsFromFilesystemImpl(
    const DataPartsVector & parts, bool throw_on_error, NameSet * parts_failed_to_delete, std::optional<UInt64> cleanup_epoch)
{
    NameSet part_names_succeed;

    auto get_failed_parts = [&part_names_succeed, &parts_failed_to_delete, &parts] ()
    {
        if (part_names_succeed.size() == parts.size())
            return;

        if (parts_failed_to_delete)
        {
            for (const auto & part : parts)
            {
                if (!part_names_succeed.contains(part->name))
                    parts_failed_to_delete->insert(part->name);
            }
        }
    };

    try
    {
        clearPartsFromFilesystemImplMaybeInParallel(parts, &part_names_succeed, cleanup_epoch);
        get_failed_parts();
    }
    catch (...)
    {
        get_failed_parts();

        /// Include the reason: when the error is not rethrown it would be lost entirely otherwise,
        /// and the removal of a batch stops on the first failure, so it is the decisive one.
        LOG_DEBUG(log, "Failed to remove all parts, all count {}, removed {}: {}",
            parts.size(), part_names_succeed.size(), getCurrentExceptionMessage(false));

        if (throw_on_error)
            throw;
    }
}

void MergeTreeData::clearPartsFromFilesystemImplMaybeInParallel(
    const DataPartsVector & parts_to_remove, NameSet * part_names_succeed, std::optional<UInt64> cleanup_epoch)
{
    if (parts_to_remove.empty())
        return;

    const auto settings = getSettings();

    /// Removing a batch can take long (each removal on a remote disk is a network round-trip),
    /// so under `leader_election` the lease can go stale in the middle of it. Re-check freshness
    /// before each removal: a stale leader must not keep deleting parts the new leader still
    /// serves. Parts whose removal is rejected here are reported as failed, and the caller
    /// (`clearPartsFromFilesystemAndRollbackIfError`) rolls them back to the Outdated state so a
    /// later pass — as the leader — can retry. For every engine without `leader_election` the
    /// check is a no-op returning true. `removed_in_this_call` gates the test hook so that the
    /// simulated staleness fires only after the first part of the batch was actually removed.
    auto removed_in_this_call = std::make_shared<std::atomic<size_t>>(0);
    const bool is_leader_election = (*settings)[MergeTreeSetting::leader_election];
    auto assert_cleanup_still_allowed = [this, removed_in_this_call, is_leader_election, cleanup_epoch]()
    {
        /// The failpoint is global, but must only fire for the table under test.
        if (is_leader_election && removed_in_this_call->load(std::memory_order_relaxed) > 0)
        {
            fiu_do_on(FailPoints::merge_tree_leader_election_stale_lease_mid_cleanup,
            {
                throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                    "Simulated leadership loss in the middle of removing a batch of old parts (leader_election)");
            });
        }

        if (!canRunDestructiveCleanup())
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                "The leadership lease went stale in the middle of removing a batch of old parts; "
                "the remaining parts are left to the current leader (leader_election)");

        /// A fresh lease is not enough: after a lose-and-reacquire cycle the parts selected in the earlier epoch
        /// may name directories that the intermediate leader removed and then reused for new data (the block numbers
        /// are reconstructed from the remaining parts when a table restarts empty).
        if (cleanup_epoch && currentLeadershipEpoch() != *cleanup_epoch)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                "The leadership epoch changed ({} -> {}) since the old parts were selected for removal; "
                "the remaining parts are left to the next cleanup (leader_election)",
                *cleanup_epoch, currentLeadershipEpoch());
    };

    auto remove_single_thread = [this, &parts_to_remove, part_names_succeed, &assert_cleanup_still_allowed, removed_in_this_call]()
    {
        LOG_DEBUG(
            log, "Removing {} parts from filesystem (serially): Parts: [{}]", parts_to_remove.size(), fmt::join(parts_to_remove, ", "));
        for (const DataPartPtr & part : parts_to_remove)
        {
            assert_cleanup_still_allowed();
            asMutableDeletingPart(part)->remove();
            removed_in_this_call->fetch_add(1, std::memory_order_relaxed);
            if (part_names_succeed)
                part_names_succeed->insert(part->name);
        }
    };

    /// On remote disks each part removal is typically one network round-trip,
    /// so serial removal of even a moderate number of parts can take tens of seconds.
    /// Use a lower threshold to enter the parallel path in that case.
    const bool any_part_on_remote_disk = std::ranges::any_of(
        parts_to_remove, [](const auto & part) { return part->isStoredOnRemoteDisk(); });

    const UInt64 concurrent_threshold = any_part_on_remote_disk
        ? (*settings)[MergeTreeSetting::concurrent_part_removal_threshold_for_remote_disk]
        : (*settings)[MergeTreeSetting::concurrent_part_removal_threshold];

    if (parts_to_remove.size() <= concurrent_threshold)
    {
        remove_single_thread();
        return;
    }

    /// Parallel parts removal.
    std::mutex part_names_mutex;

    /// This flag disallow straightforward concurrent parts removal. It's required only in case
    /// when we have parts on zero-copy disk + at least some of them were mutated.
    bool remove_parts_in_order = false;
    if ((*settings)[MergeTreeSetting::allow_remote_fs_zero_copy_replication] && dynamic_cast<StorageReplicatedMergeTree *>(this) != nullptr)
    {
        remove_parts_in_order = std::any_of(
            parts_to_remove.begin(), parts_to_remove.end(),
            [] (const auto & data_part) { return data_part->isStoredOnRemoteDiskWithZeroCopySupport() && data_part->info.getMutationVersion() > 0; }
        );
    }

    if (!remove_parts_in_order)
    {
        /// NOTE: Under heavy system load you may get "Cannot schedule a task" from ThreadPool.
        LOG_DEBUG(
            log, "Removing {} parts from filesystem (concurrently): Parts: [{}]", parts_to_remove.size(), fmt::join(parts_to_remove, ", "));

        ThreadPoolCallbackRunnerLocal<void> runner(getPartsCleaningThreadPool().get(), ThreadName::MERGETREE_PARTS_CLEANUP);

        for (const DataPartPtr & part : parts_to_remove)
        {
            /// Passing by reference here is safe:
            /// part is part of parts_to_remove which outlives runner
            /// part_names_mutex is created before runner and outlives it
            runner.enqueueAndKeepTrack([&part, &part_names_mutex, part_names_succeed, &assert_cleanup_still_allowed, removed_in_this_call, thread_group = CurrentThread::getGroup()]
            {
                assert_cleanup_still_allowed();
                asMutableDeletingPart(part)->remove();
                removed_in_this_call->fetch_add(1, std::memory_order_relaxed);
                if (part_names_succeed)
                {
                    std::lock_guard lock(part_names_mutex);
                    part_names_succeed->insert(part->name);
                }
            }, Priority{0});
        }

        runner.waitForAllToFinishAndRethrowFirstError();
        return;
    }

    if (format_version < MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING)
    {
        remove_single_thread();
        return;
    }

    /// NOTE: Under heavy system load you may get "Cannot schedule a task" from ThreadPool.
    LOG_DEBUG(
        log, "Removing {} parts from filesystem (concurrently): Parts: [{}]", parts_to_remove.size(), fmt::join(parts_to_remove, ", "));

    /// We have "zero copy replication" parts and we are going to remove them in parallel.
    /// The problem is that all parts in a mutation chain must be removed sequentially to avoid "key does not exits" issues.
    /// We remove disjoint subsets of parts in parallel.
    /// The problem is that it's not trivial to divide Outdated parts into disjoint subsets,
    /// because Outdated parts legally can be intersecting (but intersecting parts must be separated by a DROP_RANGE).
    /// So we ignore level and version and use block numbers only (they cannot intersect by block numbers unless we have a bug).

    struct RemovalRanges
    {
        std::vector<MergeTreePartInfo> infos;
        std::vector<DataPartsVector> parts;
        std::vector<UInt64> split_times;
    };

    auto split_into_independent_ranges = [this](const DataPartsVector & parts_to_remove_, size_t split_times) -> RemovalRanges
    {
        if (parts_to_remove_.empty())
            return {};

        ActiveDataPartSet independent_ranges_set(format_version);
        for (const auto & part : parts_to_remove_)
        {
            MergeTreePartInfo range_info = part->info;
            range_info.level = static_cast<UInt32>(range_info.max_block - range_info.min_block);
            range_info.mutation = 0;
            independent_ranges_set.add(range_info, range_info.getPartNameV1());
        }

        RemovalRanges independent_ranges;
        independent_ranges.infos = independent_ranges_set.getPartInfos();
        size_t num_ranges = independent_ranges.infos.size();
        independent_ranges.parts.resize(num_ranges);
        independent_ranges.split_times.resize(num_ranges, split_times);
        size_t avg_range_size = parts_to_remove_.size() / num_ranges;

        size_t sum_of_ranges = 0;
        for (size_t i = 0; i < num_ranges; ++i)
        {
            MergeTreePartInfo & range = independent_ranges.infos[i];
            DataPartsVector & parts_in_range = independent_ranges.parts[i];
            range.level = MergeTreePartInfo::MAX_LEVEL;
            range.mutation = MergeTreePartInfo::MAX_BLOCK_NUMBER;

            parts_in_range.reserve(avg_range_size * 2);
            for (const auto & part : parts_to_remove_)
                if (range.contains(part->info))
                    parts_in_range.push_back(part);
            sum_of_ranges += parts_in_range.size();
        }

        if (parts_to_remove_.size() != sum_of_ranges)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Number of removed parts is not equal to number of parts in independent ranges "
                                                       "({} != {}), it's a bug", parts_to_remove_.size(), sum_of_ranges);

        return independent_ranges;
    };

    ThreadPoolCallbackRunnerLocal<void> runner(getPartsCleaningThreadPool().get(), ThreadName::MERGETREE_PARTS_CLEANUP);

    auto schedule_parts_removal = [this, &runner, &part_names_mutex, part_names_succeed, &assert_cleanup_still_allowed, removed_in_this_call](
        const MergeTreePartInfo & range, DataPartsVector && parts_in_range)
    {
        /// Below, range should be captured by copy to avoid use-after-scope on exception from pool
        /// part_names_mutex is fine since it's created before runner and outlives it
        runner.enqueueAndKeepTrack(
            [this, range, &part_names_mutex, part_names_succeed, &assert_cleanup_still_allowed, removed_in_this_call, batch = std::move(parts_in_range)]
        {
            LOG_TRACE(log, "Removing {} parts in blocks range {}", batch.size(), range.getPartNameForLogs());

            for (const auto & part : batch)
            {
                assert_cleanup_still_allowed();
                asMutableDeletingPart(part)->remove();
                removed_in_this_call->fetch_add(1, std::memory_order_relaxed);
                if (part_names_succeed)
                {
                    std::lock_guard lock(part_names_mutex);
                    part_names_succeed->insert(part->name);
                }
            }
        }, Priority{0});
    };

    RemovalRanges independent_ranges = split_into_independent_ranges(parts_to_remove, /* split_times */ 0);
    DataPartsVector excluded_parts;
    size_t num_ranges = independent_ranges.infos.size();
    size_t sum_of_ranges = 0;
    for (size_t i = 0; i < num_ranges; ++i)
    {
        MergeTreePartInfo & range = independent_ranges.infos[i];
        DataPartsVector & parts_in_range = independent_ranges.parts[i];
        UInt64 split_times = independent_ranges.split_times[i];

        /// It may happen that we have a huge part covering thousands small parts.
        /// In this case, we will get a huge range that will be process by only one thread causing really long tail latency.
        /// Let's try to exclude such parts in order to get smaller tasks for thread pool and more uniform distribution.
        /// `concurrent_threshold` is `concurrent_part_removal_threshold_for_remote_disk` when any part is on a remote disk.
        if (concurrent_threshold < parts_in_range.size() &&
            split_times < (*settings)[MergeTreeSetting::zero_copy_concurrent_part_removal_max_split_times])
        {
            auto smaller_parts_pred = [&range](const DataPartPtr & part)
            {
                return !(part->info.min_block == range.min_block && part->info.max_block == range.max_block);
            };

            size_t covered_parts_count = std::count_if(parts_in_range.begin(), parts_in_range.end(), smaller_parts_pred);
            size_t top_level_count = parts_in_range.size() - covered_parts_count;
            chassert(top_level_count);
            Float32 parts_to_exclude_ratio = static_cast<Float32>(top_level_count) / static_cast<Float32>(parts_in_range.size());
            if ((*settings)[MergeTreeSetting::zero_copy_concurrent_part_removal_max_postpone_ratio] < parts_to_exclude_ratio)
            {
                /// Most likely we have a long mutations chain here
                LOG_DEBUG(log, "Block range {} contains {} parts including {} top-level parts, will not try to split it",
                          range.getPartNameForLogs(), parts_in_range.size(), top_level_count);
            }
            else
            {
                auto new_end_it = std::partition(parts_in_range.begin(), parts_in_range.end(), smaller_parts_pred);
                std::move(new_end_it, parts_in_range.end(), std::back_inserter(excluded_parts));
                parts_in_range.erase(new_end_it, parts_in_range.end());

                RemovalRanges subranges = split_into_independent_ranges(parts_in_range, split_times + 1);

                LOG_DEBUG(log, "Block range {} contained {} parts, it was split into {} independent subranges after excluding {} top-level parts",
                          range.getPartNameForLogs(), parts_in_range.size() + top_level_count, subranges.infos.size(), top_level_count);

                std::move(subranges.infos.begin(), subranges.infos.end(), std::back_inserter(independent_ranges.infos));
                std::move(subranges.parts.begin(), subranges.parts.end(), std::back_inserter(independent_ranges.parts));
                std::move(subranges.split_times.begin(), subranges.split_times.end(), std::back_inserter(independent_ranges.split_times));
                num_ranges += subranges.infos.size();
                continue;
            }
        }

        sum_of_ranges += parts_in_range.size();

        schedule_parts_removal(range, std::move(parts_in_range));
    }

    /// Remove excluded parts as well. They were reordered, so sort them again
    std::sort(excluded_parts.begin(), excluded_parts.end(), [](const auto & x, const auto & y) { return x->info < y->info; });
    LOG_TRACE(log, "Will remove {} big parts separately: {}", excluded_parts.size(), fmt::join(excluded_parts, ", "));

    independent_ranges = split_into_independent_ranges(excluded_parts, /* split_times */ 0);

    runner.waitForAllToFinishAndRethrowFirstError();

    for (size_t i = 0; i < independent_ranges.infos.size(); ++i)
    {
        MergeTreePartInfo & range = independent_ranges.infos[i];
        DataPartsVector & parts_in_range = independent_ranges.parts[i];
        schedule_parts_removal(range, std::move(parts_in_range));
    }

    runner.waitForAllToFinishAndRethrowFirstError();

    if (parts_to_remove.size() != sum_of_ranges + excluded_parts.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Number of parts to remove was not equal to number of parts in independent ranges and excluded parts "
                        "({} != {} + {}), it's a bug", parts_to_remove.size(), sum_of_ranges, excluded_parts.size());
}

size_t MergeTreeData::clearPartsFromFilesystemAndRollbackIfError(
    const DataPartsVector & parts_to_delete, const String & parts_type, std::optional<UInt64> cleanup_epoch)
{
    NameSet parts_failed_to_delete;
    clearPartsFromFilesystemImpl(parts_to_delete, false, &parts_failed_to_delete, cleanup_epoch);

    DataPartsVector finally_remove_parts;
    if (!parts_failed_to_delete.empty())
    {
        DataPartsVector rollback_parts;
        for (const auto & part : parts_to_delete)
        {
            if (!parts_failed_to_delete.contains(part->name))
                finally_remove_parts.push_back(part);
            else
                rollback_parts.push_back(part);
        }

        if (!rollback_parts.empty())
            rollbackDeletingParts(rollback_parts);
    }
    else  /// all parts were successfully removed
    {
        finally_remove_parts = parts_to_delete;
    }

    try
    {
        if (!finally_remove_parts.empty())
        {
            removePartsFinally(finally_remove_parts);
            LOG_DEBUG(log, "Removed {} {} parts", finally_remove_parts.size(), parts_type);
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to remove some parts from memory, or write info about them into part log");
    }

    return finally_remove_parts.size();
}

/// ----- UNIQUE KEY -----

DeleteBitmapSnapshotPtr MergeTreeData::makeDeleteBitmapSnapshot(CSN snapshot_csn) const
{
    return std::make_shared<const DeleteBitmapSnapshot>(uniqueKeyTxnManager().deleteBitmapStore(), snapshot_csn);
}

DeleteBitmapSnapshotPtr MergeTreeData::makeDeleteBitmapSnapshot(const MergeTreeTransactionPtr & txn) const
{
    return std::make_shared<const DeleteBitmapSnapshot>(uniqueKeyTxnManager().deleteBitmapStore(), txn->getSnapshot(), txn->tid);
}

DeleteBitmapSnapshotPtr MergeTreeData::makeDeleteBitmapSnapshot(const ContextPtr & local_context) const
{
    /// An explicit transaction, or `implicit_transaction=1`, is already the pin.
    if (auto txn = local_context->getCurrentTransaction())
    {
        /// Delete bitmaps are kept for the snapshot a transaction registers when it begins, until it ends:
        /// `SET TRANSACTION SNAPSHOT` registers nothing.
        const auto state = txn->getState();
        const CSN snapshot_csn = txn->getSnapshot();
        if (state != MergeTreeTransaction::RUNNING || snapshot_csn < txn->tid.start_csn)
            throw Exception(ErrorCodes::INVALID_TRANSACTION,
                "Transaction {} cannot read UNIQUE KEY table {}: it is not running, or its snapshot is below its start",
                txn->tid, getStorageID().getNameForLogs());
        return std::make_shared<const DeleteBitmapSnapshot>(uniqueKeyTxnManager().deleteBitmapStore(), snapshot_csn, txn->tid);
    }

    /// Otherwise this read pins its own snapshot for as long as the returned value lives. Not
    /// autocommit: nothing is written, and the holder's destructor rolls it back, which for a
    /// read-only transaction is a list erase and no Keeper traffic.
    auto txn = TransactionManager::instance().beginTransaction();
    const CSN snapshot_csn = txn->getSnapshot();
    auto pin = std::make_shared<const MergeTreeTransactionHolder>(txn, /*autocommit=*/false);

    LOG_TRACE(log, "UNIQUE KEY READ: pinned csn {} on tid {} for the duration of the read",
        snapshot_csn, txn->tid);

    return std::make_shared<const DeleteBitmapSnapshot>(uniqueKeyTxnManager().deleteBitmapStore(), snapshot_csn, txn->tid, std::move(pin));
}

UniqueKeyTxnManager & MergeTreeData::uniqueKeyTxnManager() const
{
    chassert(unique_key_txn_manager);
    return *unique_key_txn_manager;
}

void MergeTreeData::checkUniqueKeyOptimizeIsPossible(const StorageInMemoryMetadata & metadata, bool deduplicate)
{
    if (!metadata.hasUniqueKey())
        return;

    if (metadata.hasAnyTTL())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                        "OPTIMIZE is not supported for UNIQUE KEY tables with TTL: merge-time TTL "
                        "expiration does not route through the delete bitmap.");

    /// A merge re-expresses late kills on its result assuming only its snapshot filter drops rows.
    if (deduplicate)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                        "OPTIMIZE DEDUPLICATE is not supported for UNIQUE KEY tables: the unique key "
                        "already keeps one live row per key");
}

bool MergeTreeData::isPinnedByDeleteBitmap(const IMergeTreeDataPart & part) const
{
    /// Ahead of the lock: every table without a unique key reaches this on its own cleanup path,
    /// and none should pay a `data_parts_mutex` acquisition for an answer that is always no.
    if (!unique_key_txn_manager)
        return false;

    const auto lock = readLockParts();
    return isPinnedByDeleteBitmap(part, lock);
}

bool MergeTreeData::isPinnedByDeleteBitmap(const IMergeTreeDataPart & part, const DataPartsAnyLock & lock) const
{
    if (!unique_key_txn_manager)
        return false;

    return uniqueKeyTxnManager().deleteBitmapStore().isPinned(part, lock);
}

bool MergeTreeData::isVisibleToAnyReader(const MergeTreePartInfo & info, const DataPartsAnyLock & lock) const
{
    constexpr Int64 OWNERS_OF_AN_UNUSED_PART = 2;

    const auto part = getPartIfExistsUnlocked(info, {DataPartState::Active, DataPartState::Outdated}, lock);
    return part
        && (part->getState() == DataPartState::Active
            || !part->version->canBeRemoved()
            || part.use_count() > OWNERS_OF_AN_UNUSED_PART);
}

void MergeTreeData::loadUniqueKeyBitmaps(const DataPartPtr & part)
{
    if (!unique_key_txn_manager)
        return;

    uniqueKeyTxnManager().deleteBitmapStore().loadPart(part->info, part->getDataPartStorage());
}

void MergeTreeData::dropUniqueKeyBitmaps(const DataPartsVector & parts)
{
    if (parts.empty() || !unique_key_txn_manager)
        return;

    dropUniqueKeyBitmaps(parts, readLockParts());
}

void MergeTreeData::dropUniqueKeyBitmaps(const DataPartsVector & parts, const DataPartsAnyLock & lock)
{
    if (parts.empty() || !unique_key_txn_manager)
        return;

    uniqueKeyTxnManager().deleteBitmapStore().dropParts(parts, lock);
    for (const auto & part : parts)
        LOG_TRACE(log, "Dropped the delete bitmaps of part {}", part->name);
}

size_t MergeTreeData::clearEmptyParts()
{
    const auto settings = getSettings();
    if (!(*settings)[MergeTreeSetting::remove_empty_parts])
        return 0;

    /// Sampled before the parts are selected: after a lose-and-reacquire cycle the name of a selected part may
    /// resolve to a non-empty part with the same name, written by the intermediate leader after it reused the
    /// block numbers. The parts themselves are passed on, not their names, for the same reason.
    const UInt64 cleanup_epoch = currentLeadershipEpoch();

    const Int64 lifetime = (*settings)[MergeTreeSetting::empty_parts_lifetime].totalSeconds();
    const time_t now = time(nullptr);
    DataPartsVector parts_to_drop;

    {
        /// Need to destroy parts vector before clearing them from filesystem.
        auto parts = getDataPartsVectorForInternalUsage();
        for (const auto & part : parts)
        {
            if (part->rows_count != 0)
                continue;

            if (lifetime > 0 && now - part->modification_time < lifetime)
                continue;

            /// Do not try to drop uncommitted parts. If the newest tx doesn't see it then it probably hasn't been committed yet
            if (!part->version->isVisibleByLatestSnapshot())
                continue;

            if (isPinnedByDeleteBitmap(*part))
                continue;

            parts_to_drop.emplace_back(part);
        }
    }

    for (const auto & part : parts_to_drop)
        LOG_TRACE(log, "Will drop empty part {}", part->name);

    return dropPartsSelectedByCleanup(std::move(parts_to_drop), cleanup_epoch, /*only_empty=*/ true);
}

size_t MergeTreeData::dropPartsSelectedByCleanup(DataPartsVector && parts, UInt64 /*cleanup_epoch*/, bool /*only_empty*/)
{
    Strings part_names;
    part_names.reserve(parts.size());
    for (const auto & part : parts)
        part_names.push_back(part->name);

    /// The parts are dropped by name. They are released first: the cleanup of the outdated parts
    /// does not remove a part that somebody else holds.
    parts.clear();

    dropPartsNoWaitNoThrow(part_names);
    return part_names.size();
}

size_t MergeTreeData::clearUnusedPatchParts()
{
    if (!supportsPatchParts() || !(*getSettings())[MergeTreeSetting::remove_unused_patch_parts])
        return 0;

    /// Sampled before the parts are selected, as in `clearEmptyParts`.
    const UInt64 cleanup_epoch = currentLeadershipEpoch();

    auto patch_parts = getPatchPartsVectorForInternalUsage();
    if (patch_parts.empty())
        return 0;

    auto regular_parts = getDataPartsVectorForInternalUsage();
    auto queued_parts = getQueuedPartInfos();
    std::unordered_map<std::string_view, UInt64> min_data_version_by_partition;

    auto update_min_data_version = [&](const MergeTreePartInfo & info)
    {
        UInt64 data_version = info.getDataVersion();
        auto [it, inserted] = min_data_version_by_partition.emplace(info.getPartitionId(), data_version);

        if (!inserted)
            it->second = std::min(it->second, data_version);
    };

    for (const auto & part : regular_parts)
        update_min_data_version(part->info);

    for (const auto & info : queued_parts)
    {
        if (!info.isPatch() && !info.isFakeDropRangePart())
            update_min_data_version(info);
    }

    DataPartsVector patches_to_drop;

    for (const auto & patch : patch_parts)
    {
        auto partition_id = patch->info.getOriginalPartitionId();
        UInt64 max_data_version = patch->getPatchPartIndex().getMaxDataVersion();

        auto it = min_data_version_by_partition.find(partition_id);
        if (it == min_data_version_by_partition.end() || max_data_version <= it->second)
            patches_to_drop.push_back(patch);
    }

    for (const auto & patch : patches_to_drop)
        LOG_INFO(log, "Will drop unused patch part {}", patch->name);

    return dropPartsSelectedByCleanup(std::move(patches_to_drop), cleanup_epoch, /*only_empty=*/ false);
}

void MergeTreeData::rename(const String & new_table_path, const StorageID & new_table_id)
{
    LOG_INFO(log, "Renaming table to path {} with ID {}", new_table_path, new_table_id.getFullTableName());

    auto disks = getStoragePolicy()->getDisks();

    for (const auto & disk : disks)
    {
        if (disk->existsDirectory(new_table_path))
            throw Exception(ErrorCodes::DIRECTORY_ALREADY_EXISTS, "Target path already exists: {}", fullPath(disk, new_table_path));
    }

    for (const auto & disk : disks)
    {
        auto new_table_path_parent = parentPath(new_table_path);
        disk->createDirectories(new_table_path_parent);
        disk->moveDirectory(relative_data_path, new_table_path);
    }

    if (!getStorageID().hasUUID())
        getContext()->clearCaches();

    /// TODO: remove const_cast
    for (const auto & part : data_parts_by_info)
    {
        auto & part_mutable = const_cast<IMergeTreeDataPart &>(*part);
        part_mutable.getDataPartStorage().changeRootPath(relative_data_path, new_table_path);
    }

    relative_data_path = new_table_path;
    renameInMemory(new_table_id);
}

void MergeTreeData::renameInMemory(const StorageID & new_table_id)
{
    IStorage::renameInMemory(new_table_id);
    log.store(new_table_id.getNameForLogs());

    /// Update the cached storage ID in background job assignees so that
    /// finish() can correctly find and wait for tasks belonging to this storage
    /// after a rename (e.g., when system log tables are renamed during upgrade).
    background_operations_assignee.updateStorageID(new_table_id);
    background_moves_assignee.updateStorageID(new_table_id);
    background_streaming_assignee.updateStorageID(new_table_id);
}

void MergeTreeData::dropAllData()
{
    /// In case there is read-only/write-once disk we cannot allow to call dropAllData(), but dropping tables is allowed.
    ///
    /// Note, that one may think that drop on write-once disk should be
    /// supported, since it is pretty trivial to implement
    /// MetadataStorageFromPlainObjectStorageTransaction::removeDirectory(),
    /// however removing part requires moveDirectory() as well.
    if (isStaticStorage())
    {
        LOG_INFO(log, "dropAllData: Skip cleanup due to all disks are either read-only or write-once");
        return;
    }

    LOG_TRACE(log, "dropAllData: waiting for locks.");

    FailPointInjection::pauseFailPoint(FailPoints::merge_tree_drop_all_data_pause_before_removing_parts);
    auto settings_ptr = getSettings();

    auto lock = lockParts();

    size_t skipped_parts = 0;
    DataPartsVector all_parts;
    for (auto it = data_parts_by_info.begin(); it != data_parts_by_info.end(); ++it)
    {
        /// NOTE: this includes write-once disks as well, but this should be
        /// OK, since removing parts requires hardlinks, plus there is a check
        /// that assumes the same at the beginning - isStaticStorage()
        if ((*it)->isStoredOnReadonlyDisk())
        {
            LOG_TRACE(log, "dropAllData: Skip removing part {}, it is located on read-only disk", (*it)->name);
            ++skipped_parts;
            continue;
        }
        modifyPartState(it, DataPartState::Deleting, lock);
        all_parts.push_back(*it);
    }
    if (skipped_parts > 0)
        LOG_WARNING(log, "dropAllData: {} parts had been skipped", skipped_parts);

    /// Tables in atomic databases have UUID and stored in persistent locations.
    /// No need to clear caches (that are keyed by filesystem path) because collision is not possible.
    if (!getStorageID().hasUUID())
        getContext()->clearCaches();

    /// Removing of each data part before recursive removal of directory is to speed-up removal, because there will be less number of syscalls.
    NameSet part_names_failed;
    try
    {
        LOG_TRACE(log, "dropAllData: removing data parts (count {}) from filesystem.", all_parts.size());
        clearPartsFromFilesystemImpl(all_parts, true, &part_names_failed);

        LOG_TRACE(log, "dropAllData: removing all data parts from memory.");
        data_parts_indexes.clear();
        dropUniqueKeyBitmaps(all_parts, lock);

        /// Invalidate every deferred columns-cache write and reclaim part
        /// generation tombstones left by the per-part cleanup above. This is
        /// done only after all part removal has succeeded: on failure the
        /// table remains usable and the per-part invalidations must stay.
        if (getStorageID().hasUUID())
        {
            if (auto columns_cache = getContext()->getColumnsCache())
                columns_cache->removeTable(getStorageID().uuid);
        }

        all_data_dropped = true;
    }
    catch (...)
    {
        /// Removing from memory only successfully removed parts from disk
        /// Parts removal process can be important and on the next try it's better to try to remove
        /// them instead of remove recursive call.
        LOG_WARNING(log, "dropAllData: got exception removing parts from disk, removing successfully removed parts from memory.");
        DataPartsVector removed_parts;
        for (const auto & part : all_parts)
        {
            if (!part_names_failed.contains(part->name))
            {
                data_parts_indexes.erase(part->info);
                removed_parts.push_back(part);
            }
        }
        dropUniqueKeyBitmaps(all_parts, lock);
        writePartRemovalLog(removed_parts);

        throw;
    }

    /// The parts of a dropped table never reach removePartsFinally(), so log their removal here.
    writePartRemovalLog(all_parts);

    LOG_INFO(log, "dropAllData: clearing temporary directories");
    clearOldTemporaryDirectories(0, ROOT_TEMPORARY_DIRECTORY_PREFIXES_FOR_RECOVERY);

    resetColumnSizes();
    unregisterFromMergeSelection(settings_ptr);

    auto detached_parts = getDetachedParts();
    for (const auto & part : detached_parts)
    {
        bool is_zero_copy = supportsReplication() && part.disk->supportZeroCopyReplication()
            && (*settings_ptr)[MergeTreeSetting::allow_remote_fs_zero_copy_replication];
        try
        {
            bool keep_shared = removeDetachedPart(part.disk, pathToGenericString(fs::path(relative_data_path) / DETACHED_DIR_NAME / part.dir_name / ""), part.dir_name);
            LOG_DEBUG(log, "dropAllData: Dropped detached part {}, keep shared data: {}", part.dir_name, keep_shared);
        }
        catch (...)
        {
            /// Without zero-copy-replication we will simply remove it recursively, but with zero-copy it will leave garbage on s3
            if (is_zero_copy && isRetryableException(std::current_exception()))
                throw;
            tryLogCurrentException(log);
        }
    }

    for (const auto & disk : getDisks())
    {
        if (disk->isBroken())
        {
            LOG_TRACE(log, "dropAllData: Skip cleanup on broken disk {}", disk->getName());
            continue;
        }
        if (disk->isReadOnly())
        {
            LOG_TRACE(log, "dropAllData: Skip cleanup on read-only disk {}", disk->getName());
            continue;
        }

        /// It can naturally happen if we cannot drop table from the first time
        /// i.e. get exceptions after remove recursive
        if (!disk->existsDirectory(relative_data_path))
        {
            LOG_INFO(log, "dropAllData: path {} is already removed from disk {}", relative_data_path, disk->getName());
            continue;
        }

        LOG_INFO(log, "dropAllData: remove format_version.txt, detached, moving and write ahead logs");
        disk->removeFileIfExists(pathToGenericString(fs::path(relative_data_path) / FORMAT_VERSION_FILE_NAME));

        if ((*settings_ptr)[MergeTreeSetting::table_disk])
            removeOwnFilesInDiskRootOnDrop(disk);

        if (disk->existsDirectory(pathToGenericString(fs::path(relative_data_path) / DETACHED_DIR_NAME)))
        {
            if (disk->supportZeroCopyReplication())
                disk->removeSharedRecursive(pathToGenericString(fs::path(relative_data_path) / DETACHED_DIR_NAME), /*keep_all_shared_data*/ true, {});
            else
                disk->removeRecursive(pathToGenericString(fs::path(relative_data_path) / DETACHED_DIR_NAME));
        }

        if (disk->existsDirectory(pathToGenericString(fs::path(relative_data_path) / MOVING_DIR_NAME)))
            disk->removeRecursive(pathToGenericString(fs::path(relative_data_path) / MOVING_DIR_NAME));

        if ((*settings_ptr)[MergeTreeSetting::table_disk])
        {
            LOG_INFO(log, "dropAllData: the table directory is the root of disk {}, it is kept", disk->getName());
            continue;
        }

        try
        {
            if (!isSharedStorage() && !disk->isDirectoryEmpty(relative_data_path)
                && supportsReplication() && disk->supportZeroCopyReplication()
                && (*settings_ptr)[MergeTreeSetting::allow_remote_fs_zero_copy_replication])
            {
                /// There are leftover files in the table directory after removing all tracked parts.
                /// This can happen when a part directory exists on disk but wasn't tracked in data_parts
                /// (e.g., a broken part that couldn't be loaded, or a part being fetched concurrently).
                /// Use removeSharedRecursive with keep_all_shared_data=true to safely remove local metadata
                /// while preserving shared objects (e.g., S3 data) that other replicas may still reference.
                std::vector<std::string> files_left;
                disk->listFiles(relative_data_path, files_left);

                LOG_WARNING(log, "dropAllData: Directory {} with table {} not empty (files [{}]) after removing parts. "
                    "Will remove remaining data while keeping shared objects.",
                    relative_data_path, getStorageID().getNameForLogs(), fmt::join(files_left, ", "));

                disk->removeSharedRecursive(relative_data_path, /*keep_all_shared_data*/ true, {});
            }
            else
            {
                LOG_INFO(log, "dropAllData: removing table directory recursive to cleanup garbage");
                disk->removeRecursive(relative_data_path);
            }
        }
        catch (const fs::filesystem_error & e)
        {
            if (e.code() == std::errc::no_such_file_or_directory)
            {
                /// If the file is already deleted, log the error message and do nothing.
                tryLogCurrentException(__PRETTY_FUNCTION__);
            }
            else
                throw;
        }
    }

    setDataVolume(0, 0, 0);

    LOG_TRACE(log, "dropAllData: done.");
}

void MergeTreeData::dropIfEmpty()
{
    auto lock = lockParts();

    if (!data_parts_by_info.empty())
        return;

    try
    {
        for (const auto & disk : getDisks())
        {
            if (disk->isBroken())
                continue;
            /// Non recursive, exception is thrown if there are more files.
            disk->removeFileIfExists(pathToGenericString(fs::path(relative_data_path) / FORMAT_VERSION_FILE_NAME));
            disk->removeDirectory(pathToGenericString(fs::path(relative_data_path) / DETACHED_DIR_NAME));
            disk->removeDirectory(relative_data_path);
        }
    }
    catch (...)
    {
        // On unsuccessful creation of ReplicatedMergeTree table with multidisk configuration some files may not exist.
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

namespace
{

/// Conversion that is allowed for serializable key (primary key, sorting key).
/// Key should be serialized in the same way after conversion.
/// NOTE: The list is not complete.
bool isSafeForKeyConversion(const IDataType * from, const IDataType * to)
{
    if (from->getName() == to->getName())
        return true;

    /// Enums are serialized in partition key as numbers - so conversion from Enum to number is Ok.
    /// But only for types of identical width because they are serialized as binary in minmax index.
    /// But not from number to Enum because Enum does not necessarily represents all numbers.

    if (const auto * from_enum8 = typeid_cast<const DataTypeEnum8 *>(from))
    {
        if (const auto * to_enum8 = typeid_cast<const DataTypeEnum8 *>(to))
            return to_enum8->contains(*from_enum8);
        if (typeid_cast<const DataTypeInt8 *>(to))
            return true;    // NOLINT
        return false;
    }

    if (const auto * from_enum16 = typeid_cast<const DataTypeEnum16 *>(from))
    {
        if (const auto * to_enum16 = typeid_cast<const DataTypeEnum16 *>(to))
            return to_enum16->contains(*from_enum16);
        if (typeid_cast<const DataTypeInt16 *>(to))
            return true;    // NOLINT
        return false;
    }

    if (const auto * from_lc = typeid_cast<const DataTypeLowCardinality *>(from))
        return from_lc->getDictionaryType()->equals(*to);

    if (const auto * to_lc = typeid_cast<const DataTypeLowCardinality *>(to))
        return to_lc->getDictionaryType()->equals(*from);

    return false;
}

/// Comma-separated list of backquoted identifiers, for exception messages.
String backQuotedList(const std::vector<String> & identifiers)
{
    std::vector<String> quoted;
    quoted.reserve(identifiers.size());
    for (const auto & identifier : identifiers)
        quoted.push_back(backQuoteIfNeed(identifier));
    return boost::join(quoted, ", ");
}

/// Special check for alters of VersionedCollapsingMergeTree version column
void checkVersionColumnTypesConversion(const IDataType * old_type, const IDataType * new_type, const String & column_name)
{
    /// Check new type can be used as version
    if (!new_type->canBeUsedAsVersion())
        throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                        "Cannot alter version column {} to type {} because version column must be "
                        "of an integer type or of type Date or DateTime" , backQuoteIfNeed(column_name),
                        new_type->getName());

    auto which_new_type = WhichDataType(new_type);
    auto which_old_type = WhichDataType(old_type);

    /// Check alter to different sign or float -> int and so on
    if ((which_old_type.isInt() && !which_new_type.isInt())
        || (which_old_type.isUInt() && !which_new_type.isUInt())
        || (which_old_type.isDate() && !which_new_type.isDate())
        || (which_old_type.isDate32() && !which_new_type.isDate32())
        || (which_old_type.isDateTime() && !which_new_type.isDateTime())
        || (which_old_type.isFloat() && !which_new_type.isFloat()))
    {
        throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN, "Cannot alter version column {} from type {} to type {} "
                        "because new type will change sort order of version column. "
                        "The only possible conversion is expansion of the number of bytes of the current type.",
                        backQuoteIfNeed(column_name), old_type->getName(), new_type->getName());
    }

    /// Check alter to smaller size: UInt64 -> UInt32 and so on
    if (new_type->getSizeOfValueInMemory() < old_type->getSizeOfValueInMemory())
    {
        throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN, "Cannot alter version column {} from type {} to type {} "
                        "because new type is smaller than current in the number of bytes. "
                        "The only possible conversion is expansion of the number of bytes of the current type.",
                        backQuoteIfNeed(column_name), old_type->getName(), new_type->getName());
    }
}

/// Source columns an expression reads, resolved against `columns` via the query analyzer over a fake
/// table. keep_alias_columns=false expands ALIAS chains to their base columns.
Names expressionSourceColumns(const ASTPtr & ast, const ColumnsDescription & columns, const ContextPtr & context)
{
    if (!ast)
        return {};

    auto analysis_context = Context::createCopy(context);
    /// Column and TTL expressions are stored SQL: read table names in them as written.
    analysis_context->setAllowCompoundTableIdentifierQualification(false);
    auto expression = buildQueryTree(ast, analysis_context);

    auto storage = std::make_shared<StorageDummy>(StorageID{"dummy", "dummy"}, columns);
    auto table_node = std::make_shared<TableNode>(storage, analysis_context);

    QueryAnalyzer analyzer(/*only_analyze=*/ true);
    analyzer.resolve(expression, table_node, analysis_context);

    auto global_planner_context
        = std::make_shared<GlobalPlannerContext>(nullptr, nullptr, nullptr, FiltersForTableExpressionMap{});
    auto planner_context = std::make_shared<PlannerContext>(analysis_context, global_planner_context, SelectQueryOptions{});
    collectSetsAndSourceColumns(expression, planner_context, /*keep_alias_columns=*/ false);

    /// ALIAS columns are inlined above, so the physical columns their expressions read are the dependencies.
    if (const auto * table_expression_data = planner_context->getTableExpressionDataOrNull(table_node))
        return table_expression_data->getColumnNames();
    return {};
}

}

void MergeTreeData::checkAlterIsPossible(const AlterCommands & commands, ContextPtr local_context) const
{
    /// Reject schema-changing ALTER while a streaming query holds a subscription on this storage.
    if (subscription_manager.hasSome())
    {
        const auto forbidden_commands = {
            AlterCommand::ADD_COLUMN,
            AlterCommand::DROP_COLUMN,
            AlterCommand::MODIFY_COLUMN,
            AlterCommand::RENAME_COLUMN,
            AlterCommand::ADD_PROJECTION,
            AlterCommand::DROP_PROJECTION,
            AlterCommand::MODIFY_PROJECTION,
            AlterCommand::MODIFY_ORDER_BY,
            AlterCommand::MODIFY_SAMPLE_BY,
        };

        for (const auto & cmd : commands)
            if (std::ranges::contains(forbidden_commands, cmd.type))
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Schema-changing ALTER is rejected while a streaming query holds a subscription on this table.");
    }

    checkAlterEligibility(commands, local_context, /*check_unfinished_mutation_reads=*/ true);
}

static NameSet getUniqueKeyDependencies(const StorageInMemoryMetadata & metadata)
{
    const auto & columns = metadata.getColumns();
    NameSet dependencies;
    Names to_visit = metadata.unique_key.column_names;
    while (!to_visit.empty())
    {
        String column = std::move(to_visit.back());
        to_visit.pop_back();
        if (!dependencies.insert(column).second)
            continue;

        const auto column_default = columns.getDefault(column);
        if (!column_default
            || (column_default->kind != ColumnDefaultKind::Materialized && column_default->kind != ColumnDefaultKind::Alias))
            continue;
        RequiredSourceColumnsVisitor::Data required_columns;
        RequiredSourceColumnsVisitor(required_columns).visit(column_default->expression);
        for (const auto & name : required_columns.requiredColumns())
            if (const auto source = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, name))
                to_visit.push_back(source->getNameInStorage());
    }

    for (const auto & column : Names(dependencies.begin(), dependencies.end()))
        for (size_t dot = column.find('.'); dot != String::npos; dot = column.find('.', dot + 1))
            dependencies.insert(column.substr(0, dot));
    return dependencies;
}

/// Only mutations that keep every row in place are allowed.
static void checkUniqueKeyMutationCommands(const MutationCommands & commands, const StorageInMemoryMetadata & metadata)
{
    const NameSet key_dependencies = getUniqueKeyDependencies(metadata);
    for (const auto & command : commands)
    {
        /// Only an attached table has TTL. A rewritten part applies it, which can change a key the copied index still holds.
        if (metadata.hasAnyTTL() && command.type != MutationCommand::ALTER_WITHOUT_MUTATION && command.type != MutationCommand::EMPTY)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Mutations are not supported on UNIQUE KEY tables with TTL: REMOVE TTL first");

        switch (command.type)
        {
            /// `READ_COLUMN` comes from MODIFY COLUMN, `DROP_COLUMN` also from CLEAR COLUMN.
            case MutationCommand::RENAME_COLUMN:
            case MutationCommand::READ_COLUMN:
            case MutationCommand::DROP_COLUMN:
            case MutationCommand::DROP_INDEX:
            case MutationCommand::DROP_PROJECTION:
            case MutationCommand::DROP_STATISTICS:
            case MutationCommand::MATERIALIZE_INDEX:
            case MutationCommand::MATERIALIZE_STATISTICS:
            case MutationCommand::REWRITE_PARTS:
            /// Metadata only, no part is written.
            case MutationCommand::ALTER_WITHOUT_MUTATION:
            case MutationCommand::EMPTY:
                continue;

            case MutationCommand::MATERIALIZE_COLUMN:
                if (key_dependencies.contains(command.column_name))
                    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                        "MATERIALIZE COLUMN {} is not supported on a UNIQUE KEY table: the key depends on it",
                        backQuoteIfNeed(command.column_name));
                continue;

            case MutationCommand::UPDATE:
                for (const auto & [column, _] : getColumnToUpdateExpression(*command.ast()))
                {
                    if (column == RowExistsColumn::name)
                        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                            "ALTER UPDATE of {} is not supported on a UNIQUE KEY table: use DELETE FROM", RowExistsColumn::name);
                    if (key_dependencies.contains(column))
                        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                            "ALTER UPDATE of column {} is not supported on a UNIQUE KEY table: the key depends on it",
                            backQuoteIfNeed(column));
                }
                continue;

            case MutationCommand::DELETE:
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                    "ALTER DELETE is not supported on tables with UNIQUE KEY. "
                    "Use DELETE FROM, which the unique key implements through its delete bitmaps.");

            default:
                break;
        }

        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Mutation {} is not supported on tables with UNIQUE KEY yet: only mutation kinds verified "
            "to keep every row of the part they rewrite are allowed.",
            magic_enum::enum_name(command.type));
    }
}

void MergeTreeData::checkAlterEligibility(const AlterCommands & commands, ContextPtr local_context, bool check_unfinished_mutation_reads) const
{
    /// Check that needed transformations can be applied to the list of columns without considering type conversions.
    auto storage_metadata_snapshot = getInMemoryMetadataPtr(local_context, false);
    StorageInMemoryMetadata new_metadata = *storage_metadata_snapshot;
    const StorageInMemoryMetadata & old_metadata = *storage_metadata_snapshot;

    const auto & settings = local_context->getSettingsRef();
    const auto & settings_from_storage = getSettings();

    if (!settings[Setting::allow_non_metadata_alters])
    {
        auto mutation_commands = commands.getMutationCommands(new_metadata, settings[Setting::materialize_ttl_after_modify], local_context, /*with_alters*/ false, (*settings_from_storage)[MergeTreeSetting::share_nested_offsets]);

        if (!mutation_commands.empty())
            throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                            "The following alter commands: '{}' will modify data on disk, "
                            "but setting `allow_non_metadata_alters` is disabled",
                            mutation_commands.ast()->formatForErrorMessage());
    }

    /// Block the case of alter table add projection for special merge trees.
    if (std::any_of(commands.begin(), commands.end(), [](const AlterCommand & c) { return c.type == AlterCommand::ADD_PROJECTION; }))
    {
        if (merging_params.mode != MergingParams::Mode::Ordinary
            && (*settings_from_storage)[MergeTreeSetting::deduplicate_merge_projection_mode] == DeduplicateMergeProjectionMode::THROW)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "ADD PROJECTION is not supported in {} with deduplicate_merge_projection_mode = throw. "
                "Please set setting 'deduplicate_merge_projection_mode' to 'drop' or 'rebuild'",
                getName());

        if (old_metadata.hasUniqueKey())
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "ADD PROJECTION is not supported on tables with UNIQUE KEY");
    }

    /// Reject DROP/RENAME/MODIFY of the columns the UK depends on and MODIFY ORDER BY. Must run
    /// before `columns_alter_type_forbidden` so error 524 with the UK message
    /// fires instead of error 47 from the sort-key re-check.
    if (old_metadata.hasUniqueKey())
    {
        const auto & uk_columns = old_metadata.unique_key.column_names;
        const NameSet uk_dependencies = getUniqueKeyDependencies(old_metadata);

        auto uk_list_str = [&uk_columns]()
        {
            String s;
            for (size_t i = 0; i < uk_columns.size(); ++i)
            {
                if (i > 0)
                    s += ", ";
                s += backQuoteIfNeed(uk_columns[i]);
            }
            return s;
        };

        for (const auto & command : commands)
        {
            if (command.type == AlterCommand::MODIFY_ORDER_BY)
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                    "MODIFY ORDER BY is not supported on tables with UNIQUE KEY. "
                    "The dense-index SSTs produced at write time depend on the sort order.");

            /// TODO(unique-key): support TTL; REMOVE TTL stays allowed.
            if (command.type == AlterCommand::MODIFY_TTL)
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                    "MODIFY TTL is not supported on tables with UNIQUE KEY");
            if ((command.type == AlterCommand::ADD_COLUMN || command.type == AlterCommand::MODIFY_COLUMN)
                && command.ttl)
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                    "Column TTL is not supported on tables with UNIQUE KEY");


            const bool affects_column =
                command.type == AlterCommand::DROP_COLUMN
                || command.type == AlterCommand::RENAME_COLUMN
                || command.type == AlterCommand::MODIFY_COLUMN;

            if (!affects_column)
                continue;

            if (!uk_dependencies.contains(command.column_name))
                continue;

            const char * action_str = (command.type == AlterCommand::DROP_COLUMN) ? (command.clear ? "CLEAR" : "DROP")
                : (command.type == AlterCommand::RENAME_COLUMN) ? "RENAME"
                : "MODIFY";

            throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                "ALTER {} COLUMN {} is forbidden: the table's UNIQUE KEY ({}) depends on it.",
                action_str,
                backQuoteIfNeed(command.column_name),
                uk_list_str());
        }

        /// `StorageMergeTree::alter` queues these without `checkMutationIsPossible`.
        checkUniqueKeyMutationCommands(
            commands.getMutationCommands(
                old_metadata, settings[Setting::materialize_ttl_after_modify], local_context,
                /*with_alters*/ false, (*settings_from_storage)[MergeTreeSetting::share_nested_offsets]),
            old_metadata);
    }

    /// Must be collected before the commands are applied below: dropping a column used in a key has to
    /// be rejected before the key expressions are recalculated, otherwise the recalculation throws first.

    /// Set of columns that shouldn't be altered.
    NameSet columns_alter_type_forbidden;

    /// Primary key columns can be ALTERed only if they are used in the key as-is
    /// (and not as a part of some expression) and if the ALTER only affects column metadata.
    NameSet columns_alter_type_metadata_only;

    /// Columns to check that the type change is safe for partition key.
    NameSet columns_alter_type_check_safe_for_partition;

    /// Storage column -> its subcolumns used in the primary or partition key (raw names).
    std::unordered_map<String, std::vector<String>> column_to_subcolumns_used_in_keys;

    const auto & old_columns = old_metadata.getColumns();

    /// The sign, version and is_deleted columns may be subcolumns, so a command alters them through the column they belong to.
    auto get_special_column = [&](const String & column_name) -> std::optional<NameAndTypePair>
    {
        if (column_name.empty())
            return {};
        return old_columns.getColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column_name);
    };
    const auto sign_column = get_special_column(merging_params.sign_column);
    const auto version_column = get_special_column(merging_params.version_column);
    const auto is_deleted_column = get_special_column(merging_params.is_deleted_column);
    /// Whether the special column is `column_name` or one of its subcolumns.
    auto belongs_to = [](const std::optional<NameAndTypePair> & column, const String & column_name)
    {
        return column && column->getNameInStorage() == column_name;
    };

    if (old_metadata.hasPartitionKey())
    {
        /// Forbid altering columns inside partition key expressions because it can change partition ID format.
        auto partition_key_expr = old_metadata.getPartitionKey().expression;
        for (const auto & action : partition_key_expr->getActions())
        {
            for (const auto * child : action.node->children)
                columns_alter_type_forbidden.insert(child->result_name);
        }

        /// But allow to alter columns without expressions under certain condition.
        for (const String & col : partition_key_expr->getRequiredColumns())
        {
            auto storage_column = old_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, col);
            if (storage_column && storage_column->isSubcolumn())
                column_to_subcolumns_used_in_keys[storage_column->getNameInStorage()].push_back(col);
            else
                columns_alter_type_check_safe_for_partition.insert(col);
        }
    }

    if (old_metadata.hasSortingKey())
    {
        auto sorting_key_expr = old_metadata.getSortingKey().expression;
        for (const auto & action : sorting_key_expr->getActions())
        {
            for (const auto * child : action.node->children)
                columns_alter_type_forbidden.insert(child->result_name);
        }
        for (const String & col : sorting_key_expr->getRequiredColumns())
        {
            auto storage_column = old_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, col);
            if (storage_column && storage_column->isSubcolumn())
                column_to_subcolumns_used_in_keys[storage_column->getNameInStorage()].push_back(col);
            else
                columns_alter_type_metadata_only.insert(col);
        }

        /// We don't process sample_by_ast separately because it must be among the primary key columns
        /// and we don't process primary_key_expr separately because it is a prefix of sorting_key_expr.
    }
    /// All of the above.
    NameSet columns_in_keys;
    columns_in_keys.insert(columns_alter_type_forbidden.begin(), columns_alter_type_forbidden.end());
    columns_in_keys.insert(columns_alter_type_metadata_only.begin(), columns_alter_type_metadata_only.end());
    columns_in_keys.insert(columns_alter_type_check_safe_for_partition.begin(), columns_alter_type_check_safe_for_partition.end());

    if (!merging_params.sign_column.empty())
        columns_alter_type_forbidden.insert(merging_params.sign_column);

    bool share_nested_offsets = (*getSettings())[MergeTreeSetting::share_nested_offsets];

    /// `ALTER CLEAR COLUMN` is a `DROP_COLUMN` with `clear` set, and it keeps the column in the metadata,
    /// so it could also be checked in the per-command loop below. It is rejected by the same rule, so both
    /// are handled here to keep the check in a single place.
    for (const AlterCommand & command : commands)
    {
        if (command.type != AlterCommand::DROP_COLUMN)
            continue;

        const char * verb = command.clear ? "CLEAR" : "DROP";

        /// A special column of the engine is named by its role, which explains the refusal better than
        /// "a part of key expression". It has to be checked here as well, because such a column may also
        /// be used in a key, and then the key check below would answer first with the less precise reason.
        /// For the commands this loop does not handle the same check runs in the per-command loop below.
        auto check_special_columns_of = [&](const String & column_name)
        {
            if (belongs_to(version_column, column_name))
                checkSpecialColumn("version", version_column->name, command);
            else if (belongs_to(is_deleted_column, column_name))
                checkSpecialColumn("is_deleted", is_deleted_column->name, command);
            else if (belongs_to(sign_column, column_name))
                checkSpecialColumn("sign", sign_column->name, command);
        };

        check_special_columns_of(command.column_name);
        if (std::ranges::contains(merging_params.columns_to_sum, command.column_name))
            checkSpecialColumn("columns to sum", command.column_name, command, /* allow_clear = */ true);

        if (columns_in_keys.contains(command.column_name))
        {
            throw Exception(
                ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                "Trying to ALTER {} key {} column which is a part of key expression",
                verb,
                backQuoteIfNeed(command.column_name));
        }

        if (auto it = column_to_subcolumns_used_in_keys.find(command.column_name); it != column_to_subcolumns_used_in_keys.end())
        {
            throw Exception(
                ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                "Trying to ALTER {} column {} whose subcolumns ({}) are part of key expression",
                verb,
                backQuoteIfNeed(command.column_name),
                backQuotedList(it->second));
        }

        /// When shared nested offsets are enabled, a name that is not a column of the table denotes
        /// the whole Nested group `<name>.*`, and the command affects every column of the group.
        if (share_nested_offsets && old_columns.hasNested(command.column_name))
        {
            std::vector<String> key_columns_in_group;
            for (const auto & nested_column : old_columns.getNested(command.column_name))
            {
                check_special_columns_of(nested_column.name);
                if (columns_in_keys.contains(nested_column.name) || column_to_subcolumns_used_in_keys.contains(nested_column.name))
                    key_columns_in_group.push_back(nested_column.name);
            }

            if (!key_columns_in_group.empty())
            {
                throw Exception(
                    ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                    "Trying to ALTER {} whole Nested group {} whose columns ({}) are part of key expression",
                    verb,
                    backQuoteIfNeed(command.column_name),
                    backQuotedList(key_columns_in_group));
            }
        }
    }

    removeImplicitStatistics(new_metadata.columns);
    auto settings_defaults = getDefaultSettings();
    /// Keys, TTL and projections, and the indices the commands add, are built with this context. They are executed in the
    /// background, so AI functions reject it. A replica replaying an ALTER the initiator already committed must not fail on it.
    auto apply_context = Context::createCopy(local_context);
    if (auto txn = local_context->getZooKeeperMetadataTransaction(); !txn || txn->isInitialQuery())
        apply_context->setAnalyzingBackgroundExpressions(true);
    commands.apply(new_metadata, apply_context, share_nested_offsets, settings_defaults.get());

    /// Under a Replicated database every replica re-runs this interpreter over an entry the initiator already
    /// committed. A replica catching up on an ALTER accepted by an older version must not be failed by a check
    /// that version did not have, or the DDL queue stalls on an entry it cannot skip.
    bool is_initial_alter = true;
    if (auto txn = local_context->getZooKeeperMetadataTransaction())
        is_initial_alter = txn->isInitialQuery();
#if CLICKHOUSE_CLOUD
    if (local_context->getClientInfo().is_shared_catalog_internal && !SharedDatabaseCatalog::isInitialQuery(local_context))
        is_initial_alter = false;
#endif

    /// All stored arrays of a `Nested` structure share one stream of sizes. Converting a stored column into one of them
    /// writes its sizes into that stream, and the stored arrays of the other members would be read with them.
    if (share_nested_offsets && is_initial_alter)
    {
        const auto new_physical_columns = new_metadata.columns.getAllPhysical();
        for (const auto & command : commands)
        {
            if (command.ignore || command.type != AlterCommand::MODIFY_COLUMN || !command.data_type)
                continue;

            const String nested_name = Nested::extractTableName(command.column_name);
            const auto old_column = old_columns.tryGetPhysical(command.column_name);
            const auto new_column = new_metadata.columns.tryGetPhysical(command.column_name);
            if (nested_name == command.column_name || !old_column || !new_column || isArray(old_column->type) || !isArray(new_column->type))
                continue;

            for (const auto & other : new_physical_columns)
            {
                if (other.name != command.column_name && isArray(other.type) && Nested::extractTableName(other.name) == nested_name)
                    throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                        "Cannot modify column {} from {} to {}: it would become an array of the Nested structure {}, "
                        "whose arrays share their sizes, and its values may have other sizes than {}",
                        backQuoteIfNeed(command.column_name), old_column->type->getName(), new_column->type->getName(),
                        backQuoteIfNeed(nested_name), backQuoteIfNeed(other.name));
            }
        }
    }

    /// `CLEAR COLUMN` of `_block_number` / `_block_offset` changes the values by which patch parts find their rows.
    /// The mutation applies the patches that precede it, but a patch written for a part whose values of these columns
    /// repeat may match other rows, so the unapplied patches have to be applied or dropped first, as for `DETACH PARTITION`.
    /// Not only while lightweight updates are enabled: the patches written before they were disabled stay.
    if (is_initial_alter)
    {
        for (const auto & command : commands)
        {
            if (command.isClearOfBlockColumns(old_metadata))
                assertNoPatchesForClearOfBlockColumns(command, local_context);
        }
    }

    /// The sort direction of a retained sorting key column is immutable via ALTER, in either direction. Existing parts
    /// stay physically sorted in the directions the key had when they were written, and no regular data part records those
    /// directions: every reader of a regular data part's order takes them from the current metadata. A direction change in
    /// place would therefore make the metadata describe an order the data does not have, and primary key index
    /// analysis compares boundary tuples in the claimed order, so it would prune the wrong mark ranges and silently
    /// return wrong results.
    {
        /// A definition the ALTER changes may not have an alias. One that an older server stored is kept while the
        /// definition stays as it was, up to a column rename.
        if (is_initial_alter)
        {
            std::vector<RenameColumnData> renames;
            for (const auto & command : commands)
                if (command.type == AlterCommand::RENAME_COLUMN && !command.ignore)
                    renames.push_back({command.column_name, command.rename_to});

            /// Whether `new_ast` is `old_ast` up to the column renames of this ALTER.
            auto is_kept = [&](const ASTPtr & old_ast, const ASTPtr & new_ast)
            {
                if (!old_ast || !new_ast)
                    return false;
                ASTPtr renamed = old_ast->clone();
                for (auto & rename : renames)
                    RenameColumnVisitor(rename).visit(renamed);
                return renamed->getTreeHash(/*ignore_aliases=*/ false) == new_ast->getTreeHash(/*ignore_aliases=*/ false);
            };
            auto check = [&](const ASTPtr & old_ast, const ASTPtr & new_ast, std::string_view clause)
            {
                if (new_ast && !is_kept(old_ast, new_ast))
                    KeyDescription::checkNoAlias(new_ast.get(), clause);
            };
            check(old_metadata.sorting_key.definition_ast, new_metadata.sorting_key.definition_ast, "ORDER BY");
            check(old_metadata.sampling_key.definition_ast, new_metadata.sampling_key.definition_ast, "SAMPLE BY");
            check(old_metadata.table_ttl.definition_ast, new_metadata.table_ttl.definition_ast, "TTL");

            /// The column each column was renamed from; a column the ALTER adds has none.
            std::unordered_map<String, std::optional<String>> old_names;
            for (const auto & column : old_metadata.columns)
                old_names.emplace(column.name, column.name);
            for (const auto & command : commands)
            {
                if (command.ignore)
                    continue;
                if (command.type == AlterCommand::ADD_COLUMN)
                    old_names.try_emplace(command.column_name, std::nullopt);
                else if (command.type == AlterCommand::DROP_COLUMN && !command.clear && !command.partition)
                    old_names.erase(command.column_name);
                else if (command.type == AlterCommand::RENAME_COLUMN)
                {
                    if (auto node = old_names.extract(command.column_name))
                    {
                        node.key() = command.rename_to;
                        old_names.insert(std::move(node));
                    }
                }
            }

            for (const auto & index : new_metadata.secondary_indices)
            {
                /// An implicit index is named after its column.
                String old_name = index.name;
                if (index.isImplicitlyCreated() && index.name.starts_with(IMPLICITLY_ADDED_MINMAX_INDEX_PREFIX))
                {
                    auto it = old_names.find(index.name.substr(strlen(IMPLICITLY_ADDED_MINMAX_INDEX_PREFIX)));
                    old_name = it != old_names.end() && it->second ? IMPLICITLY_ADDED_MINMAX_INDEX_PREFIX + *it->second : "";
                }
                const auto * old_index = old_metadata.secondary_indices.has(old_name)
                    ? &old_metadata.secondary_indices.getByName(old_name) : nullptr;
                check(old_index ? old_index->definition_ast : nullptr, index.definition_ast, "INDEX");
                check(old_index ? old_index->expression_list_ast : nullptr, index.expression_list_ast, "INDEX " + index.name);
                check(old_index ? old_index->arguments : nullptr, index.arguments, "INDEX " + index.name);
            }

            for (const auto & constraint : new_metadata.constraints.getConstraints())
            {
                ASTPtr old_constraint;
                for (const auto & candidate : old_metadata.constraints.getConstraints())
                    if (candidate->as<ASTConstraintDeclaration &>().name == constraint->as<ASTConstraintDeclaration &>().name)
                        old_constraint = candidate;
                check(old_constraint, constraint, "CONSTRAINT");
            }

            for (const auto & column : new_metadata.columns)
            {
                auto it = old_names.find(column.name);
                const auto * old_column = it != old_names.end() && it->second ? old_metadata.columns.tryGet(*it->second) : nullptr;
                check(old_column ? old_column->ttl : nullptr, column.ttl, "TTL");

                if (column.ttl && !new_metadata.columns.hasPhysical(column.name)
                    && !(old_column && !old_metadata.columns.hasPhysical(old_column->name) && is_kept(old_column->ttl, column.ttl)))
                    throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot set TTL for {} column {}: it is not stored",
                        toString(column.default_desc.kind), backQuote(column.name));
            }

            /// A stored column may not newly take the name of a subcolumn of another stored column (`a.size0` of an
            /// `Array` column `a`, `t.x` of a `Tuple` column `t`, or any `j.x` of a `JSON` column `j`), nor the name of a
            /// prefix of such a subcolumn (`a.x` next to a `Tuple` column `a` with an element `x.y`). The existing parts
            /// do not hold one of the two columns, or hold the other column with a type that has no such subcolumn, so the
            /// name, or the names under it, would be read from a different source, while their keys, skip indices,
            /// projections, statistics and TTL infos were computed from the old one. Such a pair of columns may appear
            /// from either side: by adding or renaming the column with the dotted name, by adding or renaming its prefix
            /// column, or by changing the type of the prefix column. So every pair after the `ALTER` is checked, and a
            /// pair is allowed only if both columns were stored before under the same names, and the names that could be
            /// resolved through either of them stayed the same. An `ALIAS` column is not stored.
            auto was_stored_as_is = [&](const String & name) -> std::optional<NameAndTypePair>
            {
                auto it = old_names.find(name);
                if (it == old_names.end() || it->second != name)
                    return std::nullopt;
                return old_metadata.columns.tryGetPhysical(name);
            };

            /// The subcolumns of the prefix column that the name of the column with the dotted name and the names under
            /// it can resolve to: the subcolumn `subcolumn` itself (also a dynamic path of `JSON`) and the subcolumns whose
            /// names start with `subcolumn.` (an element `x.y` of a `Tuple`, a typed path `x.y` of `JSON`), with their types.
            /// It is empty if the prefix column does not shadow anything of the column with the dotted name.
            /// The names generated dynamically by the prefix type cannot be listed, and `subcolumn` may be a prefix of
            /// such a name without being one itself: `key_127` is no key of a `Map(IPv4, ...)`, but `key_127.0.0.1` is.
            /// So these names are bounded by where they can come from instead. A dynamic subcolumn is resolved either
            /// by the prefix type itself or by one of its subcolumns `s` for the names starting with `s.` (the keys of
            /// a `Map` element `m` of a `Tuple` are `m.key_...`), see `IDataType::getSubcolumnInfo`. A `Map`, also as
            /// the element of an `Array` or `Nullable`, resolves only the keys, all named `key_...`, `Dynamic` resolves
            /// only the names starting with a type name followed by a subcolumn of that type (`d.UInt64`, `d.Int64.null`,
            /// `d.Tuple(x UInt64).x`), while `JSON` may resolve any name. The names under `name` are considered as well:
            /// `Map(IPv4, UInt64).key_127` is no subcolumn of a `Dynamic` column, but `Map(IPv4, UInt64).key_127.0.0.1` is.
            /// With `only_deeper`, only the names strictly under `name` are considered: a `Map(UInt64, ...)` resolves the
            /// key `key_5`, but no name under it.
            std::function<bool(const DataTypePtr &, const String &, bool)> may_resolve_dynamically;
            may_resolve_dynamically = [&may_resolve_dynamically](const DataTypePtr & type, const String & name, bool only_deeper)
            {
                auto is_source_of = [&may_resolve_dynamically, only_deeper](const DataTypePtr & source, std::string_view rest)
                {
                    if (!source || !source->hasDynamicSubcolumnsData())
                        return false;
                    /// `Array` and `Nullable` resolve exactly the names their nested type resolves.
                    const IDataType * unwrapped = source.get();
                    while (true)
                    {
                        if (const auto * array = typeid_cast<const DataTypeArray *>(unwrapped))
                            unwrapped = array->getNestedType().get();
                        else if (const auto * nullable = typeid_cast<const DataTypeNullable *>(unwrapped))
                            unwrapped = nullable->getNestedType().get();
                        else
                            break;
                    }
                    if (const auto * map = typeid_cast<const DataTypeMap *>(unwrapped))
                    {
                        if (!rest.starts_with(DataTypeMap::KEY_SUBCOLUMN_PREFIX))
                            return false;
                        /// A key subcolumn `key_k` is resolved only as a whole: the name `key_k.x` is the key `k.x`, never
                        /// a subcolumn `x` of the value of the key `k`. The text of a key of these types has no dots, so
                        /// neither the names under the name nor the name itself, if it has a dot, can be a key, and the
                        /// name is resolved only if it parses as a key (`key_label` and `key_5.label` are no keys of a
                        /// `Map(UInt64, ...)`). The keys of an `Enum` are its names, which may contain dots, but can be
                        /// listed. The keys of other types may contain dots (`key_127.0.0.1` of a `Map(IPv4, ...)`), so
                        /// any name is assumed.
                        DataTypePtr key_type = removeLowCardinalityAndNullable(map->getKeyType());
                        auto may_be_key_name = [&](const String & key_name)
                        {
                            String subcolumn_name = String(DataTypeMap::KEY_SUBCOLUMN_PREFIX) + key_name;
                            return (!only_deeper && subcolumn_name == rest) || subcolumn_name.starts_with(String(rest) + ".");
                        };
                        if (const auto * enum8 = typeid_cast<const DataTypeEnum8 *>(key_type.get()))
                            return std::ranges::any_of(enum8->getValues(), [&](const auto & value) { return may_be_key_name(value.first); });
                        if (const auto * enum16 = typeid_cast<const DataTypeEnum16 *>(key_type.get()))
                            return std::ranges::any_of(enum16->getValues(), [&](const auto & value) { return may_be_key_name(value.first); });
                        WhichDataType which(key_type);
                        if (!which.isInteger() && !which.isUUID() && !which.isDate() && !which.isDate32())
                            return true;
                        return !only_deeper && map->tryGetSubcolumnType(rest) != nullptr;
                    }
                    if (typeid_cast<const DataTypeDynamic *>(unwrapped))
                    {
                        if (unwrapped->tryGetSubcolumnType(rest))
                            return true;
                        auto parsed = DataTypeDynamic::parseSubcolumnName(rest);
                        if (!parsed.type)
                            return parsed.first_component_may_continue;
                        if (parsed.nested_name.empty())
                            return true;
                        /// A name `T.nested.x` under `T.nested` is the subcolumn `nested.x` of the type `T`.
                        const auto & variant_type = parsed.type;
                        if (variant_type->tryGetSubcolumnType(parsed.nested_name))
                            return true;
                        String nested_prefix = parsed.nested_name + ".";
                        if (std::ranges::any_of(variant_type->getSubcolumnNames(), [&](const String & subcolumn_name) { return subcolumn_name.starts_with(nested_prefix); }))
                            return true;
                        return may_resolve_dynamically(variant_type, parsed.nested_name, only_deeper);
                    }
                    /// A nested type without dynamic subcolumn data of its own (a `Tuple` with a `Map` element) resolves
                    /// dynamic names only through its subcolumns, which are enumerated separately.
                    return unwrapped->hasDynamicSubcolumnsData();
                };

                if (is_source_of(type, name))
                    return true;

                bool found = false;
                auto callback = [&](const ISerialization::SubstreamPath &, const String & subcolumn_name, const ISerialization::SubstreamData & data)
                {
                    if (found || !data.type || !data.type->hasDynamicSubcolumnsData())
                        return;
                    if (name.starts_with(subcolumn_name + "."))
                        found = is_source_of(data.type, std::string_view(name).substr(subcolumn_name.size() + 1));
                    else if (name == subcolumn_name)
                        found = true;
                };
                IDataType::forEachSubcolumn(callback, ISerialization::SubstreamData(type->getDefaultSerialization()).withType(type));
                return found;
            };

            auto get_shadowing_subcolumns = [&](const DataTypePtr & type, const String & subcolumn)
            {
                std::vector<String> result;
                if (auto subcolumn_type = type->tryGetSubcolumnType(subcolumn))
                    result.push_back(subcolumn + " " + subcolumn_type->getName());
                String subcolumn_prefix = subcolumn + ".";
                for (const auto & name : type->getSubcolumnNames())
                    if (name.starts_with(subcolumn_prefix))
                        result.push_back(name + " " + type->getSubcolumnType(name)->getName());
                if (result.empty() && may_resolve_dynamically(type, subcolumn, false))
                    result.push_back(subcolumn_prefix + " dynamic");
                std::ranges::sort(result);
                return result;
            };

            /// Whether the prefix column can resolve names under the name of the column with the dotted name: `a.x.y`
            /// through a `JSON` column `a`, a `Tuple` column `a` with an element `x.y`, or a `Map` column `a` for a
            /// column `a.key_x` (`a.key_x.y` is the key `x.y`), but not through an `Array` column `a` for a column
            /// `a.size0`. The names generated dynamically by the prefix type (paths of `JSON` and `Dynamic`, keys of
            /// `Map`) cannot be listed, and no single probe name is valid for every key type (`a.key_1.5` is the key
            /// `1.5` of a `Map(Float64, ...)`, but `a.key_1.y` is no key of it), so a prefix type with a source of
            /// dynamic subcolumns that may resolve names under `subcolumn` is assumed to resolve such names.
            auto resolves_deeper_names = [&](const DataTypePtr & type, const String & subcolumn)
            {
                if (may_resolve_dynamically(type, subcolumn, true))
                    return true;
                if (auto subcolumn_type = type->tryGetSubcolumnType(subcolumn))
                {
                    /// A dynamic subcolumn (a key `key_5` of a `Map`, a path of `JSON`, a type of `Dynamic`) resolves the
                    /// names under it only as `may_resolve_dynamically` determines: the key `key_5` of a `Map(UInt64, JSON)`
                    /// is terminal, the name `key_5.x` is no subcolumn `x` of its value. So the type of the subcolumn counts
                    /// only for a regular subcolumn (an element `x` of type `JSON` of a `Tuple`).
                    if (subcolumn_type->hasDynamicSubcolumns() && std::ranges::contains(type->getSubcolumnNames(), subcolumn))
                        return true;
                    /// The subcolumns of the type of the subcolumn are not necessarily subcolumns of the prefix type
                    /// under that name: `size1` of an `Array(Array(UInt64))` is an `Array(UInt64)` with `size0`, but
                    /// `size1.size0` is no subcolumn of the prefix type. Only the names that it resolves count.
                    String subcolumn_name_prefix = subcolumn + ".";
                    if (std::ranges::any_of(subcolumn_type->getSubcolumnNames(), [&](const String & name)
                        { return type->tryGetSubcolumnType(subcolumn_name_prefix + name) != nullptr; }))
                        return true;
                }
                String subcolumn_prefix = subcolumn + ".";
                return std::ranges::any_of(type->getSubcolumnNames(), [&](const String & name) { return name.starts_with(subcolumn_prefix); });
            };

            /// The subcolumns of the column with the dotted name. If the prefix column can resolve names under it, a
            /// regular subcolumn of it takes precedence over a dynamic path of the prefix column (`a.x.y` with `a.x` of
            /// type `Tuple(y UInt64)` next to a `JSON` column `a`), so introducing or removing one moves the name from one
            /// column to the other.
            auto get_own_subcolumns = [](const DataTypePtr & type)
            {
                std::vector<String> result;
                for (const auto & name : type->getSubcolumnNames())
                    result.push_back(name + " " + type->getSubcolumnType(name)->getName());
                std::ranges::sort(result);
                result.push_back(type->hasDynamicSubcolumns() ? "dynamic" : "static");
                return result;
            };

            /// The key types of the `Map` types in a type and its subcolumns, also as the nested type of an `Array` or
            /// `Nullable`, with the names of the subcolumns. Only the `Map` types whose keys may be named `subcolumn` or a
            /// name under it are considered: a `Map` subcolumn `m` resolves only the names `m.key_...`, so changing the
            /// key type of an element `n` of a `Tuple` column `a` does not affect a column `a.m.key_x`.
            auto get_map_key_types = [](const DataTypePtr & type, const String & subcolumn)
            {
                std::vector<String> result;
                auto add = [&](const String & subcolumn_name, const DataTypePtr & subcolumn_type)
                {
                    /// The keys of a `Map` at `subcolumn_name` are the names `subcolumn_name.key_...`, so it matters only if
                    /// it lies under `subcolumn`, or `subcolumn` is such a name, its prefix, or a name under it.
                    if (!subcolumn_name.starts_with(subcolumn + "."))
                    {
                        std::string_view rest = subcolumn;
                        if (!subcolumn_name.empty())
                        {
                            if (subcolumn_name == subcolumn)
                                rest = {};
                            else if (subcolumn.starts_with(subcolumn_name + "."))
                                rest = rest.substr(subcolumn_name.size() + 1);
                            else
                                return;
                        }
                        if (!rest.empty() && !rest.starts_with(DataTypeMap::KEY_SUBCOLUMN_PREFIX))
                            return;
                    }
                    const IDataType * unwrapped = subcolumn_type.get();
                    while (true)
                    {
                        if (const auto * array = typeid_cast<const DataTypeArray *>(unwrapped))
                            unwrapped = array->getNestedType().get();
                        else if (const auto * nullable = typeid_cast<const DataTypeNullable *>(unwrapped))
                            unwrapped = nullable->getNestedType().get();
                        else
                            break;
                    }
                    if (const auto * map = typeid_cast<const DataTypeMap *>(unwrapped))
                        result.push_back(subcolumn_name + " " + map->getKeyType()->getName());
                };
                add("", type);
                auto callback = [&](const ISerialization::SubstreamPath &, const String & subcolumn_name, const ISerialization::SubstreamData & data)
                {
                    if (data.type)
                        add(subcolumn_name, data.type);
                };
                IDataType::forEachSubcolumn(callback, ISerialization::SubstreamData(type->getDefaultSerialization()).withType(type));
                std::ranges::sort(result);
                return result;
            };

            const auto & new_columns = new_metadata.getColumns();
            for (const auto & column : new_columns.getAllPhysical())
            {
                for (const auto & [prefix, subcolumn_view] : Nested::getAllColumnAndSubcolumnPairs(column.name))
                {
                    String subcolumn(subcolumn_view);
                    auto other_column = new_columns.tryGetPhysical(String(prefix));
                    if (!other_column)
                        continue;

                    auto shadowing_subcolumns = get_shadowing_subcolumns(other_column->type, subcolumn);
                    if (shadowing_subcolumns.empty())
                        continue;

                    auto old_column = was_stored_as_is(column.name);
                    auto old_other_column = was_stored_as_is(other_column->name);
                    if (old_column && old_other_column)
                    {
                        auto old_shadowing_subcolumns = get_shadowing_subcolumns(old_other_column->type, subcolumn);
                        if (!old_shadowing_subcolumns.empty())
                        {
                            /// The pair existed before, but the names of deeper subcolumns (`a.x.UInt64` of a column `a.x`
                            /// next to a `Tuple(x ...)` column `a`) are resolved through one column or the other depending
                            /// on the subcolumns of both. Changing them (`Tuple(x UInt64)` to `Tuple(x Dynamic)` for `a`,
                            /// or `String` to `Tuple(y Dynamic)` for `a.x`) would move these names from one column to the
                            /// other, so they must stay the same. The keys of a `Map` cannot be listed, and which names
                            /// are keys depends on the key type: `a.key_1.key_foo` is the key `1.key_foo` of a
                            /// `Map(String, ...)` column `a`, but no key of a `Map(Float64, ...)` one, so it would be read
                            /// from a column `a.key_1` after such a change. So the key types must stay the same as well
                            /// when either type may resolve such names.
                            if (old_shadowing_subcolumns == shadowing_subcolumns
                                && ((!may_resolve_dynamically(old_other_column->type, subcolumn, false)
                                        && !may_resolve_dynamically(other_column->type, subcolumn, false))
                                    || get_map_key_types(old_other_column->type, subcolumn) == get_map_key_types(other_column->type, subcolumn))
                                && (!resolves_deeper_names(other_column->type, subcolumn)
                                    || get_own_subcolumns(old_column->type) == get_own_subcolumns(column.type)))
                                continue;

                            throw Exception(
                                ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                                "Cannot alter the table: the subcolumns of column {} or the subcolumns {} of column {} would "
                                "change, so the names of the subcolumns of column {} could be read from a different column",
                                backQuoteIfNeed(column.name),
                                backQuoteIfNeed(subcolumn),
                                backQuoteIfNeed(other_column->name),
                                backQuoteIfNeed(column.name));
                        }
                    }

                    throw Exception(
                        ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                        "Cannot alter the table: the name of column {} would be the name of a subcolumn of column {}, "
                        "or of a prefix of it. Use another name or an ALIAS column",
                        backQuoteIfNeed(column.name),
                        backQuoteIfNeed(other_column->name));
                }
            }

            /// The same holds in the other direction: a pair that existed before may not disappear while the column with
            /// the dotted name stays. The names of its subcolumns (`a.x.y` of a column `a.x` next to a `JSON` column `a`)
            /// were resolved through the prefix column, and would be resolved through the column itself after the prefix
            /// column is dropped, renamed or changed to a type without such subcolumns (`MODIFY COLUMN a String`). A pair
            /// that stays is checked above.
            for (const auto & old_column : old_metadata.columns.getAllPhysical())
            {
                auto it = old_names.find(old_column.name);
                if (it == old_names.end() || it->second != old_column.name || !new_columns.hasPhysical(old_column.name))
                    continue;

                for (const auto & [prefix, subcolumn_view] : Nested::getAllColumnAndSubcolumnPairs(old_column.name))
                {
                    String subcolumn(subcolumn_view);
                    auto old_other_column = old_metadata.columns.tryGetPhysical(String(prefix));
                    if (!old_other_column || get_shadowing_subcolumns(old_other_column->type, subcolumn).empty())
                        continue;

                    auto other_column = was_stored_as_is(old_other_column->name) ? new_columns.tryGetPhysical(old_other_column->name) : std::nullopt;
                    if (other_column && !get_shadowing_subcolumns(other_column->type, subcolumn).empty())
                        continue;

                    throw Exception(
                        ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                        "Cannot alter the table: the name of column {} would no longer be the name of a subcolumn of column {}, "
                        "or of a prefix of it, so the names of its subcolumns would be read from a different column",
                        backQuoteIfNeed(old_column.name),
                        backQuoteIfNeed(old_other_column->name));
                }
            }

            /// And a pair that existed before may not disappear while the prefix column stays, if the prefix column can
            /// resolve names under the name of the column with the dotted name. The name of that column and the names of
            /// its subcolumns (`a.x.y` of a column `a.x` of type `Tuple(y Dynamic)` next to a `JSON` column `a`) were
            /// resolved through the column itself, and would be resolved through the prefix column after the column is
            /// dropped or renamed, while the projections, skip indices and statistics that use these names keep the values
            /// computed from the old column. Dropping the marker column `a.size0` next to an `Array` column `a` is allowed,
            /// as no names are resolved under it.
            for (const auto & old_column : old_metadata.columns.getAllPhysical())
            {
                if (was_stored_as_is(old_column.name) && new_columns.hasPhysical(old_column.name))
                    continue;

                for (const auto & [prefix, subcolumn_view] : Nested::getAllColumnAndSubcolumnPairs(old_column.name))
                {
                    String subcolumn(subcolumn_view);
                    auto old_other_column = old_metadata.columns.tryGetPhysical(String(prefix));
                    if (!old_other_column || get_shadowing_subcolumns(old_other_column->type, subcolumn).empty())
                        continue;

                    auto other_column = was_stored_as_is(old_other_column->name) ? new_columns.tryGetPhysical(old_other_column->name) : std::nullopt;
                    if (!other_column || get_shadowing_subcolumns(other_column->type, subcolumn).empty()
                        || !resolves_deeper_names(other_column->type, subcolumn))
                        continue;

                    throw Exception(
                        ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                        "Cannot alter the table: column {} would no longer exist, so its name and the names of its subcolumns "
                        "would be read from column {}. Drop both columns in one ALTER",
                        backQuoteIfNeed(old_column.name),
                        backQuoteIfNeed(old_other_column->name));
                }
            }
        }

        bool changes_order_by = false;
        for (const auto & command : commands)
        {
            if (command.type == AlterCommand::MODIFY_ORDER_BY)
            {
                changes_order_by = true;
                break;
            }
        }

        if (is_initial_alter && changes_order_by)
        {
            const KeyDescription & old_sorting_key = old_metadata.getSortingKey();
            const KeyDescription & new_sorting_key = new_metadata.getSortingKey();

            /// Positions beyond the stored flags are ascending, and an empty vector means the whole key is ascending
            /// (the `KeyOrder` convention).
            auto is_reversed = [](const std::vector<bool> & flags, size_t column)
            {
                return column < flags.size() && flags[column];
            };

            const Names & old_key_columns = old_sorting_key.column_names;
            const Names & new_key_columns = new_sorting_key.column_names;

            /// Walk the two keys with the same correspondence rule `checkProperties` uses for added key columns: the
            /// old index advances only on a name match, so extending the key with new trailing columns is not flagged.
            for (size_t new_i = 0, old_i = 0; new_i < new_key_columns.size() && old_i < old_key_columns.size(); ++new_i)
            {
                if (new_key_columns[new_i] != old_key_columns[old_i])
                    continue;

                const bool was_reversed = is_reversed(old_sorting_key.reverse_flags, old_i);
                const bool is_now_reversed = is_reversed(new_sorting_key.reverse_flags, new_i);

                if (was_reversed != is_now_reversed)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Sort direction of the sorting key column {} would change from {} to {}. The existing parts are "
                        "physically sorted in the old direction, so the table would return wrong results. Changing the "
                        "sort direction of an existing sorting key column is not supported; create a new table with the "
                        "desired ORDER BY and copy the data with INSERT ... SELECT into it.",
                        backQuoteIfNeed(old_key_columns[old_i]),
                        was_reversed ? "DESC" : "ASC",
                        is_now_reversed ? "DESC" : "ASC");

                ++old_i;
            }
        }
    }

    /// The `Quantize(...)` codec is immutable via ALTER: it cannot be added, removed, or changed, and the TYPE of a
    /// Quantize-coded column cannot be changed either. Both reach `ColumnsDescription::modify` as metadata-only changes
    /// (existing parts are not rewritten and the custom serialization is not reattached), so an in-place ALTER would
    /// leave the table inconsistent: existing parts keep the plain serialization (no companion codes stream, and `pq`
    /// parts stay compact) while the metadata claims `Quantize`. Set the codec at CREATE TABLE; to change the codec or
    /// the type on existing data, create a new table with the codec and `INSERT ... SELECT` into it, then swap.
    {
        for (const auto & command : commands)
        {
            if (command.type != AlterCommand::ADD_COLUMN && command.type != AlterCommand::MODIFY_COLUMN)
                continue;
            const bool old_has = old_metadata.getColumns().has(command.column_name);
            const bool new_has = new_metadata.getColumns().has(command.column_name);
            const String old_sig = old_has ? getQuantizedCodecSignature(old_metadata.getColumns().get(command.column_name).codec) : String{};
            const String new_sig = new_has ? getQuantizedCodecSignature(new_metadata.getColumns().get(command.column_name).codec) : String{};

            /// The codec was added, removed, or changed.
            bool forbidden = old_sig != new_sig;
            /// Or a typed `MODIFY COLUMN` is applied while the Quantized codec is present. Such a command reassigns the
            /// column type (`ColumnsDescription::modify` sets `col.type = command.data_type`), which drops the codec's
            /// custom serialization even when the type is textually unchanged (e.g. `MODIFY COLUMN vec Array(Float32)
            /// COMMENT '...'`): the metadata still carries `CODEC(Quantized(...))` while subsequent writes stop producing
            /// the companion codes subcolumn, leaving parts inconsistent. A comment-only `MODIFY COLUMN vec COMMENT '...'`
            /// (no type clause) does not set `data_type` and remains allowed.
            if (!forbidden && command.type == AlterCommand::MODIFY_COLUMN && command.data_type && !old_sig.empty())
                forbidden = true;

            if (forbidden)
                throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                    "The Quantized(...) codec is immutable via ALTER: it cannot be added, removed or changed, and a "
                    "MODIFY COLUMN that restates the type of a Quantized-coded column is rejected (column {}), because it "
                    "would drop the codec's serialization and leave new parts without the companion codes subcolumn. Set "
                    "the codec at CREATE TABLE; to change the codec or type on existing data, create a new table with the "
                    "codec and INSERT ... SELECT into it. A comment-only MODIFY COLUMN (without a type) is allowed.",
                    backQuoteIfNeed(command.column_name));
        }
    }

    const bool disk_setting_changed = new_metadata.hasSettingsChanges() && MergeTreeSettings::isDiskSettingChanged(
        /*old_changes=*/old_metadata.hasSettingsChanges() ? old_metadata.getSettingsChanges()->as<const ASTSetQuery &>().changes : SettingsChanges{},
        /*new_changes=*/new_metadata.getSettingsChanges()->as<const ASTSetQuery &>().changes);

    if (merging_params.allow_tuple_element_aggregation)
        checkTupleElementAggregationConstraints(new_metadata);


    /// The codec-valued MergeTree settings accept an arbitrary codec expression and are applied without
    /// going through the codec gate that column codecs and `TTL ... RECOMPRESS` use. Enforce
    /// the gate for an explicit `ALTER TABLE ... MODIFY SETTING` here, on the initiator
    /// with the query context; applying the resulting metadata (`changeSettings`, e.g. on other replicas)
    /// is not re-checked, so tables that already carry such a codec keep working. The same applies to
    /// `ALTER TABLE ... RESET SETTING`: the post-reset value comes from the current `<merge_tree>` config
    /// defaults (`changeSettings` rebuilds from `getDefaultSettings`), so a config default carrying a
    /// gated codec must not re-enter the table without the session opting in. The CREATE-time
    /// counterpart of this check lives in `registerStorageMergeTree`.
    std::unique_ptr<MergeTreeSettings> default_settings;
    for (const auto & command : commands)
    {
        if (command.type != AlterCommand::MODIFY_SETTING && command.type != AlterCommand::RESET_SETTING)
            continue;

        for (const auto * setting_name : {"marks_compression_codec", "primary_key_compression_codec", "default_compression_codec"})
        {
            String codec;
            if (command.type == AlterCommand::MODIFY_SETTING)
            {
                Field value;
                if (command.settings_changes.tryGet(setting_name, value))
                    codec = value.safeGet<String>();
            }
            else if (command.settings_resets.contains(setting_name))
            {
                if (!default_settings)
                    default_settings = getDefaultSettings();
                codec = default_settings->get(setting_name).safeGet<String>();
            }

            if (!codec.empty())
                CompressionCodecFactory::instance().validateCodecString(codec, CodecValidationSettings(settings));
        }
    }

    auto [auto_statistics_types, statistics_changed] = getNewImplicitStatisticsTypes(new_metadata, *settings_from_storage);
    addImplicitStatistics(new_metadata.columns, auto_statistics_types);

    /// Statistics of a column that is not physically stored can never be built: the column is absent
    /// from every written block. Only the state after all commands can decide, because one command can
    /// turn a column non-physical and another give it statistics.
    /// A `Replicated` database re-executes the ALTER per replica here, so only the initial execution
    /// judges it: a secondary refusing what the initiator committed would retry its queue entry forever.
    {
        if (!isSecondaryDDLReplay(local_context))
        {
            /// Only effective commands count. `command.ignore` covers a command that is a no-op against
            /// the pre-ALTER snapshot (`ADD COLUMN IF NOT EXISTS` for a column that already exists), but
            /// it is decided before any command ran, so the commands are replayed here against the set
            /// of names present after each preceding one, the way `AlterCommand::apply` will see them:
            /// an `ADD COLUMN IF NOT EXISTS` of a name a preceding rename created adds nothing, and a
            /// rename or drop of a name a preceding drop or rename already removed moves nothing.
            NameSet present;
            for (const auto & column : old_columns)
                present.insert(column.name);

            NameSet statistics_named_by_alter;
            NameSet dropped_by_alter;
            std::unordered_map<String, String> renamed_from;
            for (const auto & command : commands)
            {
                if (command.ignore)
                    continue;

                if (command.type == AlterCommand::ADD_COLUMN)
                {
                    if (present.contains(command.column_name))
                        continue;
                    present.insert(command.column_name);
                }

                if (command.column_statistics_decl != nullptr)
                    statistics_named_by_alter.insert(command.column_name);

                /// A drop only ends the stored column's identity while that column still holds the
                /// name. `CLEAR COLUMN` shares this type but only erases data, leaving the column in place.
                if (command.type == AlterCommand::DROP_COLUMN && !command.clear && present.erase(command.column_name))
                    dropped_by_alter.insert(command.column_name);

                if (command.type == AlterCommand::RENAME_COLUMN && present.erase(command.column_name))
                {
                    present.insert(command.rename_to);
                    renamed_from[command.rename_to] = command.column_name;
                }
            }

            for (const auto & column : new_metadata.columns)
            {
                if (new_metadata.columns.hasPhysical(column.name) || !column.statistics.hasExplicitStatistics())
                    continue;

                /// A table created before this check stays alterable: the state is only refused when
                /// this ALTER produced it, not when it was inherited untouched. A rename carries the
                /// whole column description across, so resolve the pre-ALTER name. One hop is the
                /// whole relation: transitive renames in one statement are rejected earlier, so a
                /// second hop can only reach a different column reusing a name freed here.
                String old_name = column.name;
                if (auto it = renamed_from.find(old_name); it != renamed_from.end())
                    old_name = it->second;

                /// Dropping the stored column ends its identity, so a later column of the same name is
                /// a new one and the state it carries is this ALTER's, however it reached that name.
                if (!statistics_named_by_alter.contains(column.name)
                    && !dropped_by_alter.contains(old_name)
                    && old_columns.has(old_name)
                    && !old_columns.hasPhysical(old_name)
                    && old_columns.get(old_name).statistics.hasExplicitStatistics())
                    continue;

                throw Exception(ErrorCodes::ILLEGAL_STATISTICS,
                    "Cannot add statistics to column '{}': it is not physically stored",
                    column.name);
            }
        }
    }

    if (AlterCommands::hasTextIndex(new_metadata) && !settings[Setting::enable_full_text_index])
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Text index feature is not enabled (turn on setting 'enable_full_text_index')");

    /// If adaptive index granularity is disabled, certain vector search queries with PREWHERE run into LOGICAL_ERRORs.
    ///     CREATE TABLE tab (`id` Int32, `vec` Array(Float32), INDEX idx vec TYPE  vector_similarity('hnsw', 'L2Distance') GRANULARITY 100000000) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity_bytes = 0;
    ///     INSERT INTO tab SELECT number, [toFloat32(number), 0.] FROM numbers(10000);
    ///     WITH [1., 0.] AS reference_vec SELECT id, L2Distance(vec, reference_vec) FROM tab PREWHERE toLowCardinality(10) ORDER BY L2Distance(vec, reference_vec) ASC LIMIT 100;
    /// As a workaround, force enabled adaptive index granularity for now (it is the default anyways).
    if (AlterCommands::hasVectorSimilarityIndex(new_metadata) && (*getSettings())[MergeTreeSetting::index_granularity_bytes] == 0)
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
            "Vector similarity index can only be used with MergeTree setting 'index_granularity_bytes' != 0");

    for (const auto & disk : getDisks())
        if (!disk->supportsHardLinks() && !commands.areNonReplicatedAlterCommands())
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "ALTER TABLE commands are not supported on immutable disk '{}', except for setting and comment alteration",
                disk->getName());

    /// We use columns_in_indices to prevent alters that change column data type in a way that requires
    /// reindexing secondary indices (respecting alter_column_secondary_index_mode). But only care about explicit indices
    std::unordered_map<String, String> columns_in_explicit_indices;
    for (const auto & index : old_metadata.getSecondaryIndices())
    {
        if (!index.isImplicitlyCreated())
        {
            for (const String & col : index.expression->getRequiredColumns())
                columns_in_explicit_indices.emplace(col, index.name);
        }
    }

    std::unordered_map<String, String> columns_in_projections;
    for (const auto & projection : old_metadata.getProjections())
    {
        for (const String & col : projection.getRequiredColumns())
            columns_in_projections.emplace(col, projection.name);
    }

    NameSet dropped_columns;

    std::map<String, const IDataType *> old_types;
    for (const auto & column : old_metadata.getColumns().getAllPhysical())
        old_types.emplace(column.name, column.type.get());

    NamesAndTypesList columns_to_check_conversion;

    const auto index_mode = (*settings_from_storage)[MergeTreeSetting::alter_column_secondary_index_mode];
    auto unfinished_mutations = getUnfinishedMutationCommands();
    std::optional<NameDependencies> name_deps{};
    for (const AlterCommand & command : commands)
    {
        checkDropOrRenameCommandDoesntAffectInProgressMutations(command, unfinished_mutations, local_context);
        /// Just validate partition expression
        if (command.partition)
        {
            getPartitionIDFromQuery(command.partition, local_context);
        }

        if (command.type == AlterCommand::MODIFY_SETTING || command.type == AlterCommand::RESET_SETTING)
        {
            if (!old_metadata.hasSettingsChanges())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot alter settings, because table engine doesn't support settings changes");
        }

        /// Not an `else if` chain: a command on a column may alter several special columns that are its subcolumns.
        if (belongs_to(version_column, command.column_name))
        {
            checkSpecialColumn("version", version_column->name, command);

            /// Some type changes for version column is allowed despite it's a part of sorting key
            if (command.type == AlterCommand::MODIFY_COLUMN)
            {
                if (auto new_type = getNewTypeOfSpecialColumn("version", *version_column, command))
                    checkVersionColumnTypesConversion(version_column->type.get(), new_type.get(), version_column->name);

                /// No other checks required for the version column itself, unlike for a column that contains it.
                if (!version_column->isSubcolumn())
                    continue;
            }
        }

        if (belongs_to(is_deleted_column, command.column_name))
            checkSpecialColumnWithDataType<DataTypeUInt8>("is_deleted", *is_deleted_column, command);

        if (belongs_to(sign_column, command.column_name))
            checkSpecialColumnWithDataType<DataTypeInt8>("sign", *sign_column, command);

        if (std::ranges::contains(merging_params.columns_to_sum, command.column_name))
            checkSpecialColumn("columns to sum", command.column_name, command, /* allow_clear = */ true);

        if (command.type == AlterCommand::MODIFY_QUERY)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                            "ALTER MODIFY QUERY is not supported by MergeTree engines family");
        if (command.type == AlterCommand::MODIFY_REFRESH)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                            "ALTER MODIFY REFRESH is not supported by MergeTree engines family");

        if (command.type == AlterCommand::MODIFY_SQL_SECURITY)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                            "ALTER MODIFY SQL SECURITY is not supported by MergeTree engines family");

        if (command.type == AlterCommand::MODIFY_ORDER_BY && !is_custom_partitioned)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "ALTER MODIFY ORDER BY is not supported for default-partitioned tables created with the old syntax");
        }
        if (command.type == AlterCommand::MODIFY_TTL && !is_custom_partitioned)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "ALTER MODIFY TTL is not supported for default-partitioned tables created with the old syntax");
        }
        if (command.type == AlterCommand::MODIFY_SAMPLE_BY)
        {
            if (!is_custom_partitioned)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "ALTER MODIFY SAMPLE BY is not supported for default-partitioned tables created with the old syntax");

            checkSampleExpression(new_metadata, (*getSettings())[MergeTreeSetting::compatibility_allow_sampling_expression_not_in_primary_key],
                                  (*getSettings())[MergeTreeSetting::check_sample_column_is_correct]);
        }
        if (command.type == AlterCommand::ADD_INDEX && !is_custom_partitioned)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "ALTER ADD INDEX is not supported for tables with the old syntax");
        }
        if (command.type == AlterCommand::ADD_PROJECTION)
        {
            if (!is_custom_partitioned)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "ALTER ADD PROJECTION is not supported for tables with the old syntax");
        }
        if (command.type == AlterCommand::MODIFY_PROJECTION)
        {
            if (!is_custom_partitioned)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "ALTER MODIFY PROJECTION is not supported for tables with the old syntax");
        }
        if (command.type == AlterCommand::RENAME_COLUMN)
        {
            if (columns_in_keys.contains(command.column_name))
            {
                throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                                "Trying to ALTER RENAME key {} column which is a part of key expression",
                                backQuoteIfNeed(command.column_name));
            }

            if (auto it = column_to_subcolumns_used_in_keys.find(command.column_name); it != column_to_subcolumns_used_in_keys.end())
            {
                throw Exception(
                    ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                    "Trying to ALTER RENAME column {} whose subcolumns ({}) are part of key expression",
                    backQuoteIfNeed(command.column_name),
                    backQuotedList(it->second));
            }

            if (index_mode == AlterColumnSecondaryIndexMode::THROW)
            {
                if (auto it = columns_in_explicit_indices.find(command.column_name); it != columns_in_explicit_indices.end())
                {
                    throw Exception(
                        ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                        "The ALTER of the column '{}' is forbidden because it is used by the index '{}'. Check the MergeTree "
                        "setting 'alter_column_secondary_index_mode' to change this behaviour",
                        backQuoteIfNeed(command.column_name),
                        it->second);
                }
            }

            if (auto it = columns_in_projections.find(command.column_name); it != columns_in_projections.end())
            {
                throw Exception(
                    ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                    "Trying to ALTER RENAME {} column which is a part of projection {}",
                    backQuoteIfNeed(command.column_name),
                    it->second);
            }
        }
        else if (command.type == AlterCommand::DROP_COLUMN)
        {
            if (!command.clear)
            {
                /// Don't check columns in indices or projections here. If required columns of indices
                /// or projections get dropped, it will be checked later in AlterCommands::apply. This
                /// allows projections with * to drop columns. One example can be found in
                /// 02691_drop_column_with_projections_replicated.sql.
                if (!name_deps)
                    name_deps = getDependentViewsByColumn(local_context);
                const auto & deps_mv = name_deps.value()[command.column_name];
                if (!deps_mv.empty())
                {
                    throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                        "Trying to ALTER DROP column {} which is referenced by materialized view {}",
                        backQuoteIfNeed(command.column_name), toString(deps_mv));
                }
            }
            else
            {
                /// In the case of CLEAR we want to respect `alter_column_secondary_index_mode` and we will throw if the setting is
                /// set to `THROW` or `COMPATIBILITY` (since before this would have failed in the mutation) and
                /// we will clear the index files (as we do with the column files) in any other case
                if (index_mode == AlterColumnSecondaryIndexMode::THROW || index_mode == AlterColumnSecondaryIndexMode::COMPATIBILITY)
                {
                    if (auto it = columns_in_explicit_indices.find(command.column_name); it != columns_in_explicit_indices.end())
                    {
                        throw Exception(
                            ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                            "The ALTER CLEAR of the column '{}' is forbidden because it is used by the index '{}'. Check the "
                            "MergeTree setting 'alter_column_secondary_index_mode' to change this behaviour",
                            backQuoteIfNeed(command.column_name),
                            it->second);
                    }
                }
            }

            if (old_metadata.columns.has(command.column_name))
            {
                dropped_columns.emplace(command.column_name);
            }
            else
            {
                const auto & nested = old_metadata.columns.getNested(command.column_name);
                for (const auto & nested_column : nested)
                    dropped_columns.emplace(nested_column.name);
            }
        }
        else if (command.type == AlterCommand::RESET_SETTING)
        {
            for (const auto & reset_setting : command.settings_resets)
            {
                if (!settings_from_storage->has(reset_setting))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                    "Cannot reset setting '{}' because it doesn't exist for MergeTree engines family",
                                    reset_setting);
            }
        }
        else if (const auto mutation_stage = command.getMutationStageDecision(*storage_metadata_snapshot, local_context);
                 mutation_stage.requires_mutation)
        {
            /// This alter will override data on disk. Let's check that it doesn't
            /// modify immutable column.
            if (columns_alter_type_forbidden.contains(command.column_name))
                throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN, "ALTER of key column {} is forbidden",
                    backQuoteIfNeed(command.column_name));

            /// A column whose subcolumn feeds the primary/partition key may still be ALTERed as long as
            /// each key subcolumn keeps an on-disk-compatible type: a mutation does not re-sort data, so a
            /// key subcolumn must convert the same way a top-level key column does (isSafeForKeyConversion),
            /// while other subcolumns of the column may change freely.
            if (auto it = column_to_subcolumns_used_in_keys.find(command.column_name); it != column_to_subcolumns_used_in_keys.end())
            {
                const auto & new_columns = new_metadata.getColumns();
                for (const String & subcolumn : it->second)
                {
                    auto old_subcolumn = old_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, subcolumn);
                    chassert(old_subcolumn.has_value());
                    auto new_subcolumn = new_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, subcolumn);

                    /// A missing new subcolumn means the ALTER removes it (e.g. drops a Tuple element);
                    /// a changed type must be safe for the key representation, same as a top-level key column.
                    if (!new_subcolumn || !isSafeForKeyConversion(old_subcolumn->type.get(), new_subcolumn->type.get()))
                        throw Exception(
                            ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                            "ALTER of column {} is forbidden because its subcolumn {} is part of a key expression and the ALTER "
                            "changes its type from {} to {}, which is not safe for the key representation",
                            backQuoteIfNeed(command.column_name),
                            backQuoteIfNeed(subcolumn),
                            old_subcolumn->type->getName(),
                            new_subcolumn ? new_subcolumn->type->getName() : "(removed)");
                }
            }

            if (index_mode == AlterColumnSecondaryIndexMode::THROW || index_mode == AlterColumnSecondaryIndexMode::COMPATIBILITY)
            {
                if (auto it = columns_in_explicit_indices.find(command.column_name); it != columns_in_explicit_indices.end())
                {
                    throw Exception(
                        ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                        "The ALTER of the column '{}' is forbidden because it is used by the index '{}'. Check the MergeTree setting "
                        "'alter_column_secondary_index_mode' to change this behaviour",
                        backQuoteIfNeed(command.column_name),
                        it->second);
                }
            }

            /// Don't check columns in projections here. If required columns of projections get
            /// modified, it will be checked later in AlterCommands::apply.

            if (command.type == AlterCommand::MODIFY_COLUMN)
            {
                if (columns_alter_type_check_safe_for_partition.contains(command.column_name))
                {
                    auto it = old_types.find(command.column_name);

                    chassert(it != old_types.end());
                    if (!isSafeForKeyConversion(it->second, command.data_type.get()))
                        throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                                        "ALTER of partition key column {} from type {} "
                                        "to type {} is not safe because it can change the representation "
                                        "of partition key", backQuoteIfNeed(command.column_name),
                                        it->second->getName(), command.data_type->getName());
                }

                if (columns_alter_type_metadata_only.contains(command.column_name))
                {
                    auto it = old_types.find(command.column_name);
                    chassert(it != old_types.end());
                    if (!isSafeForKeyConversion(it->second, command.data_type.get()))
                        throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                                        "ALTER of key column {} from type {} "
                                        "to type {} is not safe because it can change the representation "
                                        "of primary key", backQuoteIfNeed(command.column_name),
                                        it->second->getName(), command.data_type->getName());
                }

                if (old_metadata.getColumns().has(command.column_name))
                {
                    columns_to_check_conversion.push_back(new_metadata.getColumns().getPhysical(command.column_name));
                }
            }
        }
        else if (command.type == AlterCommand::MODIFY_COLUMN && command.data_type
            && old_metadata.getColumns().hasPhysical(command.column_name)
            && new_metadata.getColumns().hasPhysical(command.column_name)
            && !mutation_stage.lazy_settings.empty())
        {
            const auto lazy_settings_description = fmt::format(
                "{} '{}'",
                mutation_stage.lazy_settings.size() == 1 ? "setting" : "settings",
                fmt::join(mutation_stage.lazy_settings, "', '"));

            /// A lazy metadata-only conversion has no mutation to rebuild
            /// `primary.idx`, partition-key files or `skp_idx_*`, which are read positionally without
            /// per-part CAST. Reject it when it changes the on-disk type of a subcolumn used by a
            /// key/index/projection.
            const auto & old_columns_desc = old_metadata.getColumns();
            const auto & new_columns_desc = new_metadata.getColumns();

            auto names_use_changed_subcolumn = [&](const Names & required_columns) -> bool
            {
                for (const auto & required : required_columns)
                {
                    /// Only (sub)columns of the altered column.
                    auto old_column = old_columns_desc.tryGetColumnOrSubcolumn(GetColumnsOptions::All, required);
                    if (!old_column || old_column->getNameInStorage() != command.column_name)
                        continue;

                    /// Removed or retyped after the ALTER: its on-disk bytes no longer match.
                    auto new_column = new_columns_desc.tryGetColumnOrSubcolumn(GetColumnsOptions::All, required);
                    if (!new_column || new_column->type->getName() != old_column->type->getName())
                        return true;
                }
                return false;
            };

            auto expression_uses_changed_subcolumn = [&](const ExpressionActionsPtr & expr) -> bool
            {
                return expr && names_use_changed_subcolumn(expr->getRequiredColumns());
            };

            /// For structures with no prebuilt ExpressionActions (MATERIALIZED columns, projection group/WHERE keys).
            auto ast_uses_changed_subcolumn = [&](const ASTPtr & ast) -> bool
            {
                return names_use_changed_subcolumn(expressionSourceColumns(ast, old_columns_desc, local_context));
            };

            /// Primary/sorting key: forbidden (a full mutation cannot alter a key subcolumn either).
            if (old_metadata.hasSortingKey()
                && expression_uses_changed_subcolumn(old_metadata.getSortingKey().expression))
            {
                throw Exception(
                    ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                    "ALTER of column {} changes the on-disk type of a subcolumn used in the primary/sorting key; "
                    "this is forbidden because the primary index cannot be rebuilt by a metadata-only ALTER",
                    backQuoteIfNeed(command.column_name));
            }

            /// Partition key.
            if (old_metadata.hasPartitionKey()
                && expression_uses_changed_subcolumn(old_metadata.getPartitionKey().expression))
            {
                throw Exception(
                    ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                    "ALTER of column {} changes the on-disk type of a subcolumn used in the partition key; "
                    "this is forbidden because the partition key representation cannot be rebuilt by a metadata-only ALTER",
                    backQuoteIfNeed(command.column_name));
            }

            /// Stored MATERIALIZED columns: a lazy ALTER skips the mutation that would recompute them,
            /// leaving stale bytes. (DEFAULT is set once at insert; ALIAS is recomputed on read.)
            for (const auto & column : old_columns_desc)
            {
                if (column.default_desc.kind != ColumnDefaultKind::Materialized || !column.default_desc.expression)
                    continue;
                if (!ast_uses_changed_subcolumn(column.default_desc.expression))
                    continue;

                throw Exception(
                    ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                    "ALTER of column {} changes the on-disk type of a subcolumn used by the MATERIALIZED column '{}'; "
                    "a metadata-only ALTER cannot recompute it. Disable {} to run this change as a full mutation that "
                    "recomputes the column, or drop the column first",
                    backQuoteIfNeed(command.column_name),
                    column.name,
                    lazy_settings_description);
            }

            /// Skip index (explicit or implicit): a full mutation can rebuild it, so suggest disabling the setting.
            const auto & new_indices = new_metadata.getSecondaryIndices();
            for (const auto & old_index : old_metadata.getSecondaryIndices())
            {
                if (!expression_uses_changed_subcolumn(old_index.expression))
                    continue;

                /// Dropped in the same ALTER: nothing to corrupt.
                auto new_index_it = std::find_if(
                    new_indices.begin(), new_indices.end(),
                    [&](const IndexDescription & index) { return index.name == old_index.name; });
                if (new_index_it == new_indices.end())
                    continue;

                throw Exception(
                    ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                    "ALTER of column {} changes the on-disk type of a subcolumn stored by the skip index '{}'; "
                    "a metadata-only ALTER cannot rebuild the index. Disable {} to run this change as a full mutation, "
                    "or drop the index first",
                    backQuoteIfNeed(command.column_name),
                    old_index.name,
                    lazy_settings_description);
            }

            /// A subcolumn can feed a projection's sort key (positionally persisted) or a filtered
            /// projection's WHERE (which fixes the stored row set); both go stale on a lazy change.
            const auto & new_projections = new_metadata.getProjections();
            for (const auto & projection : old_metadata.getProjections())
            {
                bool uses_changed = expression_uses_changed_subcolumn(projection.metadata->getSortingKey().expression);

                /// An aggregate projection's sort key is stored under the group expression's output name,
                /// so `GROUP BY f(j.a)` is invisible above; analyze the GROUP BY to catch it (defensive,
                /// unreachable until subcolumn group keys can be ingested).
                if (!uses_changed && projection.type == ProjectionDescription::Type::Aggregate && projection.query_ast)
                {
                    /// a key can be an alias of the projection query, so the keys come from the resolved query
                    auto query_tree = buildProjectionQueryTree(
                        projection.query_ast, projection.createQuerySource(old_metadata), createContextForStoredDefinition(local_context));
                    uses_changed = ast_uses_changed_subcolumn(
                        query_tree->as<QueryNode &>().getGroupByNode()->toAST({.fully_qualified_identifiers = false}));
                }

                /// A filtered projection's WHERE fixes the stored row set; a change that flips it leaves stale rows.
                if (!uses_changed)
                    uses_changed = ast_uses_changed_subcolumn(projection.where_clause_ast);

                if (!uses_changed)
                    continue;

                /// Dropped in the same ALTER: nothing to corrupt.
                if (!new_projections.has(projection.name))
                    continue;

                throw Exception(
                    ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                    "ALTER of column {} changes the on-disk type of a subcolumn used by projection '{}' "
                    "(its sort key or WHERE filter); a metadata-only ALTER cannot rebuild the projection. "
                    "Drop the projection first to run this change",
                    backQuoteIfNeed(command.column_name),
                    projection.name);
            }

            /// TTL expressions persist `ttl_infos`, rebuilt only by a mutation. Reject when the changed
            /// subcolumn feeds any TTL expression or its WHERE (GROUP BY keys are a sorting-key prefix,
            /// already covered above).
            auto ttl_offending_expr = [&](const TTLDescription & ttl) -> ASTPtr
            {
                if (names_use_changed_subcolumn(expressionSourceColumns(ttl.expression_ast, old_columns_desc, local_context)))
                    return ttl.expression_ast;
                if (names_use_changed_subcolumn(expressionSourceColumns(ttl.where_expression_ast, old_columns_desc, local_context)))
                    return ttl.where_expression_ast;
                return nullptr;
            };

            TTLDescriptions all_ttls = old_metadata.getRowsWhereTTLs();
            for (const auto & ttl : old_metadata.getGroupByTTLs())
                all_ttls.push_back(ttl);
            for (const auto & ttl : old_metadata.getMoveTTLs())
                all_ttls.push_back(ttl);
            for (const auto & ttl : old_metadata.getRecompressionTTLs())
                all_ttls.push_back(ttl);
            if (old_metadata.hasRowsTTL())
                all_ttls.push_back(old_metadata.getRowsTTL());
            for (const auto & [column_name, ttl] : old_metadata.getColumnTTLs())
                all_ttls.push_back(ttl);

            for (const auto & ttl : all_ttls)
            {
                if (auto offending_expr = ttl_offending_expr(ttl))
                    throw Exception(
                        ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                        "ALTER of column {} changes the on-disk type of a subcolumn used by the TTL expression ({}); "
                        "a metadata-only ALTER cannot recompute the TTL. Drop the TTL to run this change",
                        backQuoteIfNeed(command.column_name), offending_expr->formatForErrorMessage());

                /// GROUP BY ... SET assignments are checked through their prebuilt ExpressionActions, which require every column they read.
                for (const auto & set_part : ttl.set_parts)
                    if (expression_uses_changed_subcolumn(set_part.expression))
                        throw Exception(
                            ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                            "ALTER of column {} changes the on-disk type of a subcolumn used by the TTL GROUP BY SET "
                            "assignment to column '{}'; a metadata-only ALTER cannot recompute the TTL. Drop the TTL to run this change",
                            backQuoteIfNeed(command.column_name), set_part.column_name);
            }
        }
    }

    /// A special column that is a subcolumn must stay a subcolumn of the same column: an added or renamed column
    /// with its name, including a column of an added Nested group, would take its place.
    auto check_special_subcolumn_is_kept = [&](const std::string_view column_meta_name, const std::optional<NameAndTypePair> & column)
    {
        if (!column || !column->isSubcolumn())
            return;

        auto new_column = new_metadata.getColumns().tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column->name);
        if (!new_column || !new_column->isSubcolumn() || new_column->getNameInStorage() != column->getNameInStorage())
            throw Exception(
                ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                "ALTER is forbidden, because the {} column {} would no longer be a subcolumn of column {}",
                column_meta_name,
                backQuoteIfNeed(column->name),
                backQuoteIfNeed(column->getNameInStorage()));
    };
    check_special_subcolumn_is_kept("sign", sign_column);
    check_special_subcolumn_is_kept("version", version_column);
    check_special_subcolumn_is_kept("is_deleted", is_deleted_column);

    if (check_unfinished_mutation_reads)
        checkAlterDoesntReorderInProgressMutationReads(commands, unfinished_mutations, old_metadata, new_metadata, local_context);

    checkColumnFilenamesForCollision(new_metadata, /*throw_on_error=*/ true);

    /// `checkAlterIsPossible` runs before `changeSettings`, so the live settings still hold the OLD
    /// values. Reconstruct the effective post-ALTER settings the same way the real settings-update
    /// path does (`getDefaultSettings()` overlaid with the full post-ALTER override list) so the
    /// setting-dependent projection checks in `checkProperties` validate against what the table WILL
    /// have. This handles RESET SETTING correctly: a dropped override falls back to the default.
    MergeTreeSettingsPtr alter_effective_settings = getSettings();
    if (new_metadata.hasSettingsChanges())
    {
        auto new_changes = new_metadata.getSettingsChanges()->as<const ASTSetQuery &>().changes;
        /// The settings constraints below compare the resolved `disk`, so it is resolved here. A changed
        /// `disk` is a fresh definition and is checked as one, before anything registers the disk unchecked.
        MergeTreeSettings::resolveDiskSetting(new_changes, local_context, /*is_loading_from_existing_metadata=*/!disk_setting_changed);
        auto copy = getDefaultSettings();
        copy->applyChanges(new_changes, local_context, /*is_loading_from_existing_metadata=*/true);
        if (auto runtime_overrides = getRuntimeSettingsOverrides())
            copy->applyChanges(*runtime_overrides, local_context, /*is_loading_from_existing_metadata=*/true);
        alter_effective_settings = std::move(copy);
    }

    /// A `Replicated` database runs the same ALTER again on every other replica. Only the first run of it,
    /// the one the database queue executes, decides whether the change is allowed. Checking it again on the
    /// other replicas only adds a way to fail: `allow_feature_tier` comes from each replica's own config, so
    /// a replica set to a stricter tier would refuse a change that is already in the queue. That stops the
    /// queue and leaves the replicas with different table metadata. `CREATE` skips the same check on replay,
    /// see `is_fresh_definition` in `registerStorageMergeTree.cpp`.
    const auto txn = local_context->getZooKeeperMetadataTransaction();
    const bool is_replay_on_another_replica = txn && !txn->isInitialQuery();

    /// What this ALTER changes for the table, however it was written: `MODIFY SETTING`, `RESET SETTING`, or
    /// an override simply gone from the new list.
    if (!is_replay_on_another_replica)
    {
        local_context->checkMergeTreeSettingsConstraints(
            *settings_from_storage, alter_effective_settings->changesFrom(*settings_from_storage));

        /// A runtime override hides a definition change of its setting above, but the replicas without it get the change.
        if (auto runtime_overrides = getRuntimeSettingsOverrides(); runtime_overrides && !runtime_overrides->empty())
        {
            const auto definition_settings = [&](const StorageInMemoryMetadata & metadata)
            {
                auto result = getDefaultSettings();
                if (metadata.hasSettingsChanges())
                    result->applyChangesLeavingDiskUnresolved(metadata.getSettingsChanges()->as<const ASTSetQuery &>().changes);
                return result;
            };
            const auto old_definition = definition_settings(old_metadata);
            const auto new_definition = definition_settings(new_metadata);

            SettingsChanges hidden_changes;
            for (const auto & change : *runtime_overrides)
                if (auto value = new_definition->get(change.name); value != old_definition->get(change.name))
                    hidden_changes.emplace_back(change.name, std::move(value));
            local_context->checkMergeTreeSettingsConstraints(*old_definition, hidden_changes);
        }
    }

    const auto & new_disk = (*alter_effective_settings)[MergeTreeSetting::disk];
    const auto new_storage_policy = new_disk.changed
        ? local_context->getStoragePolicyFromDisk(new_disk)
        : local_context->getStoragePolicy((*alter_effective_settings)[MergeTreeSetting::storage_policy]);
    if (new_storage_policy != getStoragePolicy())
    {
        /// Only a changed policy is checked, so a table that already has it can still be altered otherwise.
        DiskFromAST::ensureStoragePolicyIsAllowed(new_storage_policy->getName(), local_context, /* check_remote_hosts */ true);
        for (const auto & disk : new_storage_policy->getDisks())
            DiskFromAST::checkDiskSourceAccess(disk, local_context);

        /// The roots of a `table_disk` table are taken when it is created, so its disks are fixed.
        if ((*settings_from_storage)[MergeTreeSetting::table_disk])
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The disk of table {} with `table_disk = true` cannot be changed",
                getStorageID().getNameForLogs());
        checkStoragePolicy(new_storage_policy);
    }

    const bool is_secondary_replay = isSecondaryDDLReplay(local_context);

    /// Lightweight updates identify rows by (`_block_number`, `_block_offset`), and the existing parts keep the columns
    /// they were written with, whatever the settings become later. For example, parts merged with only
    /// `enable_block_offset_column` enabled store `_block_offset` without `_block_number`, so the pair is not unique
    /// in them. So the two settings are fixed when the table is created and cannot be changed afterwards.
    /// The only exception is disabling both of them at once on a table that has both: it cannot be undone,
    /// and without the settings there are no lightweight updates.
    if (!is_secondary_replay)
    {
        const bool disables_both
            = (*settings_from_storage)[MergeTreeSetting::enable_block_number_column]
            && (*settings_from_storage)[MergeTreeSetting::enable_block_offset_column]
            && !(*alter_effective_settings)[MergeTreeSetting::enable_block_number_column]
            && !(*alter_effective_settings)[MergeTreeSetting::enable_block_offset_column];

        auto is_block_column_setting = [](std::string_view name)
        {
            const auto resolved_name = MergeTreeSettings::resolveName(name);
            return resolved_name == "enable_block_number_column" || resolved_name == "enable_block_offset_column";
        };

        for (const auto & command : commands)
        {
            if (command.type != AlterCommand::MODIFY_SETTING && command.type != AlterCommand::RESET_SETTING)
                continue;

            const bool is_changed = std::ranges::any_of(command.settings_changes, [&](const auto & change) { return is_block_column_setting(change.name); })
                || std::ranges::any_of(command.settings_resets, is_block_column_setting);

            if (is_changed && !disables_both)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Cannot change `enable_block_number_column` and `enable_block_offset_column` for table {}: "
                    "these settings can be set only when the table is created, and the only allowed change is to disable both of them at once. "
                    "Otherwise existing rows may share the same (`_block_number`, `_block_offset`), "
                    "so lightweight updates and deletes would affect more rows than intended. This leads to data loss. "
                    "Create a new table with the required settings and copy the data into it",
                    getStorageID().getNameForLogs());
        }
    }

    /// A declaration that could not be analyzed is not in the analyzed set the checks below iterate, so an ALTER
    /// that invalidates it (dropping or retyping a column it uses) would be accepted and then persisted next to a
    /// table it no longer matches. `DROP PROJECTION` and `CLEAR PROJECTION` share a command type and cannot do that.
    if (!is_secondary_replay && new_metadata.projections.hasUnavailable())
    {
        for (const auto & command : commands)
        {
            if (command.type == AlterCommand::DROP_PROJECTION)
                continue;

            throw Exception(
                ErrorCodes::ILLEGAL_PROJECTION,
                "Cannot ALTER table {}: projection {} is declared but could not be analyzed when the table was loaded, "
                "so this ALTER cannot be validated against it. The server log records why. Removing that cause and "
                "restarting the server may make the projection usable again; otherwise drop the declaration with "
                "ALTER TABLE ... DROP PROJECTION",
                getStorageID().getNameForLogs(),
                fmt::join(new_metadata.projections.getUnavailableNames(), ", "));
        }
    }

    /// A renamed column keeps its rows, and renaming a column of the old sorting key is refused above,
    /// so the new sorting key can use a renamed column only in an added expression.
    if (!is_secondary_replay)
    {
        for (const auto & command : commands)
        {
            if (command.type != AlterCommand::RENAME_COLUMN || !old_columns.has(command.column_name))
                continue;

            for (const auto & name : new_metadata.getColumnsRequiredForSortingKey())
            {
                const auto column = new_metadata.columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, name);
                if (column && column->getNameInStorage() == command.rename_to)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Existing column {} (renamed to {}) is used in the expression that was added to the sorting key. "
                        "You can add expressions that use only the newly added columns",
                        backQuoteIfNeed(command.column_name), backQuoteIfNeed(command.rename_to));
            }
        }
    }

    checkProperties(new_metadata, old_metadata, false, false, allow_nullable_key, local_context, alter_effective_settings.get());

    /// Patch parts read their virtual columns by name, through the renames of the table's columns.
    if (!is_secondary_replay)
    {
        for (const auto & command : commands)
        {
            if (!command.ignore && command.type == AlterCommand::RENAME_COLUMN && isPatchPartSystemColumn(command.rename_to))
                throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                    "Cannot rename column {} to {}: patch parts of lightweight updates read the virtual column with this name",
                    backQuote(command.column_name), backQuote(command.rename_to));
        }
    }

    /// Not in `checkProperties`, which also runs when a replica applies an already committed ALTER.
    if (!is_secondary_replay)
        checkLossyCodecOnLowCardinality(new_metadata.columns);
    if (!is_secondary_replay)
    {
        for (const auto & index_name : commands.getAddedIndexNames(old_metadata.secondary_indices))
            if (new_metadata.secondary_indices.getByName(index_name).type == "vector_similarity")
                checkVectorSimilarityIndexIsAllowed(merging_params, *alter_effective_settings);
    }
    checkTTLExpressions(new_metadata, old_metadata);
    if (!is_secondary_replay)
        checkColumnTTLsForKeyColumns(new_metadata, old_metadata);
    if (!is_secondary_replay && !settings[Setting::allow_suspicious_indexes])
        checkKeyExpressionNamesForCollision(new_metadata, &old_metadata);
    if (!is_secondary_replay && !settings[Setting::allow_suspicious_ttl_expressions])
        checkTTLExpressionNamesForCollision(new_metadata, &old_metadata);

    /// The TTL is analyzed while the table is loaded, when the table itself cannot be read yet.
    const bool modifies_ttl = std::ranges::any_of(commands, [](const AlterCommand & command) { return command.type == AlterCommand::MODIFY_TTL; });
    if (!is_secondary_replay && modifies_ttl && new_metadata.table_ttl.definition_ast)
    {
        const auto global_context = local_context->getGlobalContext();
        const auto table_name = getStorageID().getQualifiedName();
        const auto ttl_tables = getDependenciesFromCreateQuery(
            global_context, QualifiedTableName{table_name.database, ""}, new_metadata.table_ttl.definition_ast, global_context->getCurrentDatabase());
        if (ttl_tables.dependencies.contains(table_name))
            throw Exception(ErrorCodes::INFINITE_LOOP,
                "Cannot ALTER table {}: its TTL reads the table itself, so the table could not be loaded",
                getStorageID().getNameForLogs());
    }

    if (!columns_to_check_conversion.empty())
    {
        auto old_header = old_metadata.getSampleBlock();
        performRequiredConversions(old_header, columns_to_check_conversion, local_context, new_metadata.getColumns(), true);
    }

    if (old_metadata.hasSettingsChanges())
        checkSettingsChange(
            old_metadata.getSettingsChanges()->as<const ASTSetQuery &>().changes,
            new_metadata.getSettingsChanges()->as<const ASTSetQuery &>().changes,
            local_context,
            disk_setting_changed);

    if (!dropped_columns.empty())
    {
        auto parts = getDataPartsVectorForInternalUsage();
        auto parts_info = getPartsSnapshotInfo(parts);

        /// A part can carry a column under a name the table does not know, because a rename this part
        /// has not applied yet is recorded in the mutations, not in the part. Resolve those names, so a
        /// pending rename is not mistaken for a column the table has lost.
        IMutationsSnapshot::Params params
        {
            .metadata_version = old_metadata.getMetadataVersion(),
            .min_part_metadata_version = parts_info.min_metadata_version,
            .min_part_data_versions = nullptr,
            .max_mutation_versions = nullptr,
            .need_data_mutations = false,
            .need_alter_mutations = true,
            .need_patch_parts = false,
            .has_lightweight_delete_parts = parts_info.has_lightweight_delete_parts,
        };

        auto mutations_snapshot = getMutationsSnapshot(params);

        for (const auto & part : parts)
        {
            auto alter_conversions = getAlterConversionsForPart(part, mutations_snapshot, local_context
#if CLICKHOUSE_CLOUD
                , nullptr
#endif
                );

            bool at_least_one_column_rest = false;
            for (const auto & column : part->getColumns())
            {
                auto name_in_table = alter_conversions->columnHasNewName(column.name)
                    ? alter_conversions->getColumnNewName(column.name)
                    : column.name;

                /// A column the table no longer has does not keep the part alive: the mutation does not
                /// carry it over into the new part either (`splitAndModifyMutationCommands` skips a column
                /// absent from the table), so the part would be left with no columns at all. That is not a
                /// loadable part - `loadColumns` and `loadIndexGranularity` reject it, and
                /// `calculateColumnsSizesOnDisk` throws - so the mutation must not be allowed to produce
                /// one. A partition detached before a `DROP COLUMN` and re-attached after it, or a
                /// `KILL MUTATION` of a `RENAME COLUMN`, leaves a part in that state. The condition
                /// mirrors the one `splitAndModifyMutationCommands` applies, virtual columns included:
                /// a part written by a lightweight delete keeps its `_row_exists` through the mutation.
                if (!dropped_columns.contains(name_in_table)
                    && (old_metadata.columns.has(name_in_table) || old_metadata.virtuals.has(name_in_table)))
                {
                    at_least_one_column_rest = true;
                    break;
                }
            }

            if (!at_least_one_column_rest)
            {
                std::string postfix;
                if (dropped_columns.size() > 1)
                    postfix = "s";
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "Cannot drop or clear column{} '{}', because all columns "
                                "in part '{}' will be removed from disk. Empty parts are not allowed",
                                postfix, boost::algorithm::join(dropped_columns, ", "), part->name);
            }
        }
    }
}

static bool hasTextIndexMaterialization(const MutationCommands & commands, StorageMetadataPtr metadata_snapshot)
{
    const auto & secondary_indices = metadata_snapshot->getSecondaryIndices();
    if (secondary_indices.empty())
        return false;

    for (const auto & command : commands)
    {
        if (command.type != MutationCommand::MATERIALIZE_INDEX)
            continue;

        auto it = std::ranges::find_if(secondary_indices, [&](const IndexDescription & index) { return index.name == command.index_name; });
        if (it == secondary_indices.end())
            continue;

        if (it->type == "text" || it->type == "vector_similarity")
            return true;
    }
    return false;
}

void MergeTreeData::checkMutationIsPossible(const MutationCommands & commands, const Settings & settings) const
{
    /// Every command that passes `hasNonEmptyMutationCommands` rewrites parts on disk.
    /// Callers that synthesize an ALTER on behalf of a lightweight write relax the setting
    /// on their own context copy, so provenance is decided there, not by command shape.
    if (!settings[Setting::allow_non_metadata_alters] && commands.hasNonEmptyMutationCommands())
        throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                        "The following mutation commands: '{}' will modify data on disk, "
                        "but setting `allow_non_metadata_alters` is disabled",
                        commands.ast()->formatForErrorMessage());

    for (const auto & disk : getDisks())
        if (!disk->supportsHardLinks())
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Mutations are not supported for immutable disk '{}'", disk->getName());

    if (auto uk_metadata = getInMemoryMetadataPtr(getContext(), false); uk_metadata->hasUniqueKey())
        checkUniqueKeyMutationCommands(commands, *uk_metadata);

    const auto index_mode = (*getSettings())[MergeTreeSetting::alter_column_secondary_index_mode];
    auto secondary_indices_metadata = getInMemoryMetadataPtr(getContext(), false);
    if (index_mode == AlterColumnSecondaryIndexMode::THROW && secondary_indices_metadata->hasSecondaryIndices())
    {
        for (const auto & command : commands)
        {
            if (command.type == MutationCommand::UPDATE || command.type == MutationCommand::DELETE)
                throw Exception(
                    ErrorCodes::SUPPORT_IS_DISABLED,
                    "UPDATE or DELETE over the table '{}' is forbidden because it has secondary indexes. Check the MergeTree setting "
                    "'alter_column_secondary_index_mode' to change this behaviour",
                    getStorageID().getNameForLogs());
        }
    }

    const auto text_index_metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
    if (hasTextIndexMaterialization(commands, text_index_metadata_snapshot))
    {
        auto data_parts = getDataPartsVectorForInternalUsage();

        for (const auto & part : data_parts)
        {
            if (part->rows_count > std::numeric_limits<UInt32>::max())
            {
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                    "Cannot materialize text index in part {} with {} rows. Materialization of text index is not supported for parts with more than {} rows",
                    part->name, part->rows_count, std::numeric_limits<UInt32>::max());
            }
        }
    }

    /// An explicit MATERIALIZE INDEX of an inert index (a removed index type, e.g. legacy
    /// `hypothesis`, kept only for attach compatibility) cannot be honored: the index has no data
    /// and cannot be recomputed. Background merge/delete/insert paths carry it forward untouched,
    /// but a user asking to rebuild it must be told it is impossible rather than get a silent no-op.
    /// Reject it here, synchronously, before the mutation is queued -- throwing inside the
    /// background mutation instead would leave the mutation retrying forever and wedge the table.
    {
        const auto index_metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
        const auto & indices = index_metadata_snapshot->getSecondaryIndices();
        for (const auto & command : commands)
        {
            if (command.type != MutationCommand::MATERIALIZE_INDEX)
                continue;
            if (!indices.has(command.index_name))
                continue;
            auto index_ptr = MergeTreeIndexFactory::instance().get(
                index_metadata_snapshot, indices.getByName(command.index_name), *getSettings());
            if (index_ptr->isInert())
                throw Exception(ErrorCodes::ILLEGAL_INDEX,
                    "Index of type '{}' is no longer supported. Please drop the index",
                    indices.getByName(command.index_name).type);
        }
    }

    /// Statistics of a non-physical column cannot be built. Reject an explicitly named one here,
    /// synchronously, so it never reaches the background mutation, which can only retry.
    /// `MATERIALIZE STATISTICS ALL` skips such a column instead.
    {
        const auto statistics_metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
        const auto & columns = statistics_metadata_snapshot->getColumns();
        for (const auto & command : commands)
        {
            if (command.type != MutationCommand::MATERIALIZE_STATISTICS)
                continue;
            for (const auto & column_name : command.statistics_columns)
            {
                if (!columns.has(column_name))
                    continue;
                if (!columns.get(column_name).statistics.empty() && !columns.hasPhysical(column_name))
                    throw Exception(ErrorCodes::ILLEGAL_STATISTICS,
                        "Cannot materialize statistics of column '{}': it is not physically stored. "
                        "Please drop the statistics",
                        column_name);
            }
        }
    }
}

/// Whether the table writes new data parts to object storage: the first volume of its storage policy,
/// where inserts go, has a remote disk.
static bool writesNewPartsToObjectStorage(const MergeTreeData & data)
{
    const auto volume = data.getStoragePolicy()->getVolume(0);
    return std::ranges::any_of(volume->getDisks(), [](const DiskPtr & disk) { return disk->isRemote(); });
}

/// The size below which a part is kept in packed storage. On object storage every file of a part is a
/// separate object, so a table that writes new parts there has a threshold of its own. It gives way to the
/// general one only if the latter is the only one of the two that is set explicitly.
static UInt64 getMinBytesForFullPartStorage(const MergeTreeData & data, const MergeTreeSettings & settings)
{
    const auto & min_bytes = settings[MergeTreeSetting::min_bytes_for_full_part_storage];
    const auto & min_bytes_on_object_storage = settings[MergeTreeSetting::min_bytes_for_full_part_storage_on_object_storage];

    if (min_bytes_on_object_storage.value != 0
        && (min_bytes_on_object_storage.changed || !min_bytes.changed)
        && writesNewPartsToObjectStorage(data))
        return min_bytes_on_object_storage.value;

    return min_bytes.value;
}

MergeTreeDataPartFormat MergeTreeData::choosePartFormat(
    size_t bytes_uncompressed, size_t rows_count, UInt32 part_level, ProjectionDescriptionRawPtr projection) const
{
    using PartType = MergeTreeDataPartType;
    using PartStorageType = MergeTreeDataPartStorageType;

    String out_reason;
    const auto settings = getSettings(projection ? &projection->settings_changes : nullptr);
    if (!canUsePolymorphicParts(*settings, out_reason))
        return {PartType::Wide, PartStorageType::Full};

    auto satisfies = [&](const auto & min_bytes_for, const auto & min_rows_for, const auto & min_level_for)
    {
        return bytes_uncompressed < min_bytes_for || rows_count < min_rows_for || part_level < min_level_for;
    };

    auto part_type = PartType::Wide;
    if (satisfies((*settings)[MergeTreeSetting::min_bytes_for_wide_part], (*settings)[MergeTreeSetting::min_rows_for_wide_part], (*settings)[MergeTreeSetting::min_level_for_wide_part]))
        part_type = PartType::Compact;

    /// TODO(unique-key): support Packed storage; SSTIndexWriter needs Full parts.
    auto storage_type = PartStorageType::Full;
    if (!hasUniqueKey()
        && satisfies(getMinBytesForFullPartStorage(*this, *settings), (*settings)[MergeTreeSetting::min_rows_for_full_part_storage], (*settings)[MergeTreeSetting::min_level_for_full_part_storage]))
        storage_type = PartStorageType::Packed;

    /// The trained `pq` method of the `Quantize(...)` codec stores a per-part codebook (one artifact for the whole
    /// column, trained at serialization suffix). A compact part serializes each granule with a fresh serialization
    /// state, which would train and write a separate codebook per granule and leave the reader unable to pair each row
    /// with its granule's codebook. Force a wide part when any column carries `Quantize('pq', ...)`, so the codebook is
    /// part-level. The data-independent Quantize methods are stateless per row and work in either part format.
    if (part_type == PartType::Compact)
    {
        /// The invariant is about the columns physically written into this part, so for a projection part
        /// inspect the projection's own columns rather than the base table's: a `Quantize('pq')` column on
        /// the table that the projection never materializes must not force the projection part to Wide.
        /// Hold the table metadata snapshot in a local so its columns reference stays alive for the loop.
        StorageMetadataHandle table_metadata;
        if (!projection)
            table_metadata = getInMemoryMetadataPtr(getContext(), false);
        const auto & columns = projection ? projection->metadata->getColumns() : table_metadata->getColumns();
        for (const auto & column : columns)
        {
            const auto params = tryExtractQuantizedCodecParams(column.codec);
            if (params && params->method == "product")
            {
                part_type = PartType::Wide;
                storage_type = PartStorageType::Full;
                break;
            }
        }
    }

    return {part_type, storage_type};
}

MergeTreeObjectSharedDataSerializationVersion MergeTreeData::chooseObjectSharedDataSerializationVersion(
    size_t bytes_uncompressed, bool is_insert, ProjectionDescriptionRawPtr projection) const
{
    const auto settings = getSettings(projection ? &projection->settings_changes : nullptr);
    bool is_small_part = (is_insert && (*settings)[MergeTreeSetting::use_object_shared_data_serialization_version_for_small_parts_on_insert])
        || bytes_uncompressed < (*settings)[MergeTreeSetting::min_bytes_for_object_shared_data_main_serialization_version];

    if (is_small_part)
        return (*settings)[MergeTreeSetting::object_shared_data_serialization_version_for_small_parts];
    return (*settings)[MergeTreeSetting::object_shared_data_serialization_version];
}

MergeTreeDataPartBuilder MergeTreeData::getDataPartBuilder(
    const String & name, const VolumePtr & volume, const String & part_dir, const ReadSettings & read_settings_, PartDirIntent intent) const
{
    return MergeTreeDataPartBuilder(*this, name, volume, relative_data_path, part_dir, read_settings_, intent);
}

void MergeTreeData::validateFormatVersion(const DiskPtr & disk) const
{
    const auto format_version_path = pathToGenericString(fs::path(relative_data_path) / MergeTreeData::FORMAT_VERSION_FILE_NAME);

    if (!disk->existsFileOrDirectory(format_version_path))
        return;

    if (!disk->existsFile(format_version_path))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Bad version file: {}", fullPath(disk, format_version_path));

    auto buf = disk->readFileIfExists(format_version_path, getReadSettings());
    if (buf)
    {
        UInt32 current_format_version{0};
        if (!tryReadIntText(current_format_version, *buf) || !buf->eof())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Bad version file: {}", fullPath(disk, format_version_path));

        if (current_format_version != format_version.toUnderType())
            throw Exception(
                ErrorCodes::CORRUPTED_DATA,
                "Version file on {} contains version {} expected version is {}.",
                fullPath(disk, format_version_path),
                current_format_version,
                format_version.toUnderType());

        return;
    }

    throw Exception(ErrorCodes::CORRUPTED_DATA, "Bad version file: {}", fullPath(disk, format_version_path));
}

bool MergeTreeData::containsTableDataOnNewDisk(const DiskPtr & disk) const
{
    if (!disk->existsDirectory(relative_data_path))
        return false;

    /// A newly added disk may have only explicitly safe entries.
    /// Anything else would become owned by the table path after the policy change.
    validateFormatVersion(disk);

    for (auto it = disk->iterateDirectory(relative_data_path); it->isValid(); it->next())
    {
        const auto name = it->name();

        /// `format_version.txt` is validated above and has no table rows or mutable table state.
        if (name == MergeTreeData::FORMAT_VERSION_FILE_NAME)
            continue;

        const auto entry_path = pathToGenericString(fs::path(relative_data_path) / name);
        if (name == DETACHED_DIR_NAME)
        {
            /// `detached/` is removed recursively on `DROP TABLE`, so accept it only when empty.
            if (!disk->existsDirectory(entry_path))
                return true;

            if (!disk->isDirectoryEmpty(entry_path))
                return true;

            continue;
        }

        /// Recovery-only entries like `tmp_`, `delete_tmp_`, `tmp-fetch_`, `tmp_mutation_`,
        /// and `moving/` are not cleaned before `changeSettings` publishes the new policy.
        /// They can conflict with later writes, merges, mutations, or moves. See #109823.
        return true;
    }

    return false;
}

void MergeTreeData::checkSettingsChange(SettingsChanges current_changes, SettingsChanges new_changes, ContextPtr local_context, bool disk_setting_changed) const
{
    MergeTreeSettings::resolveDiskSetting(current_changes, local_context, /*is_loading_from_existing_metadata=*/true);
    MergeTreeSettings::resolveDiskSetting(new_changes, local_context, /*is_loading_from_existing_metadata=*/!disk_setting_changed);

    /// A `Replicated` database replay may carry a change an older initiator committed before the setting was read-only.
    const bool check_readonly = !isSecondaryDDLReplay(local_context);

    bool found_disk_setting = false;
    bool found_storage_policy_setting = false;

    for (const auto & changed_setting : new_changes)
    {
        const auto & setting_name = changed_setting.name;
        const auto & new_value = changed_setting.value;
        MergeTreeSettings::checkCanSet(setting_name, new_value);
        const Field * current_value = current_changes.tryGet(setting_name);

        if (check_readonly && (!current_value || *current_value != new_value) && isReadonlySetting(setting_name))
        {
            throw Exception(ErrorCodes::READONLY_SETTING, "Setting '{}' is readonly for storage '{}'", setting_name, getName());
        }

        if (!current_value && MergeTreeSettings::isPartFormatSetting(setting_name))
        {
            MergeTreeSettings copy = *getSettings();
            copy.applyChange(changed_setting, local_context, /*is_loading_from_existing_metadata=*/true);
            String reason;
            if (!canUsePolymorphicParts(copy, reason) && !reason.empty())
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Can't change settings. Reason: {}", reason);
        }

        if (setting_name == "storage_policy")
        {
            checkStoragePolicy(local_context->getStoragePolicy(new_value.safeGet<String>()));
            found_storage_policy_setting = true;
        }
        else if (setting_name == "disk")
        {
            checkStoragePolicy(local_context->getStoragePolicyFromDisk(new_value.safeGet<String>()));
            found_disk_setting = true;
        }
    }

    if (found_storage_policy_setting && found_disk_setting)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "MergeTree settings `storage_policy` and `disk` cannot be specified at the same time");

    /// Check if it is safe to reset the settings
    for (const auto & current_setting : current_changes)
    {
        const auto & setting_name = current_setting.name;
        const Field * new_value = new_changes.tryGet(setting_name);
        /// Prevent unsetting readonly setting
        if (check_readonly && isReadonlySetting(setting_name) && !new_value)
        {
            throw Exception(ErrorCodes::READONLY_SETTING, "Setting '{}' is readonly for storage '{}'", setting_name, getName());
        }

        if (MergeTreeSettings::isPartFormatSetting(setting_name) && !new_value)
        {
            /// Use default settings + new and check if doesn't affect part format settings
            auto copy = getDefaultSettings();
            copy->applyChangesLeavingDiskUnresolved(new_changes);
            String reason;
            if (!canUsePolymorphicParts(*copy, reason) && !reason.empty())
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Can't change settings. Reason: {}", reason);
        }

    }
}

void MergeTreeData::changeSettings(
    const ASTPtr & new_settings,
    AlterLockHolder & /* table_lock_holder */,
    bool run_sanity_checks)
{
    auto runtime_overrides = getRuntimeSettingsOverrides();
    if (new_settings || runtime_overrides)
    {
        bool has_storage_policy_changed = false;

        auto new_changes = new_settings ? new_settings->as<const ASTSetQuery &>().changes : SettingsChanges{};

        /// Runtime-only overrides. The metadata below gets `new_settings` without them.
        /// They go last, because the definition can repeat a setting and the last value wins.
        if (runtime_overrides)
            new_changes.insert(new_changes.end(), runtime_overrides->begin(), runtime_overrides->end());
        MergeTreeSettings::resolveDiskSetting(new_changes, getContext(), /*is_loading_from_existing_metadata=*/true);

        StoragePolicyPtr new_storage_policy = nullptr;

        for (const auto & change : new_changes)
        {
            if (change.name == "disk" || change.name == "storage_policy")
            {
                if (change.name == "disk")
                    new_storage_policy = getContext()->getStoragePolicyFromDisk(change.value.safeGet<String>());
                else
                    new_storage_policy = getContext()->getStoragePolicy(change.value.safeGet<String>());
                StoragePolicyPtr old_storage_policy = getStoragePolicy();

                /// StoragePolicy of different version or name is guaranteed to have different pointer
                if (new_storage_policy != old_storage_policy)
                {
                    checkStoragePolicy(new_storage_policy);

                    std::unordered_set<String> all_diff_disk_names;
                    for (const auto & disk : new_storage_policy->getDisks())
                        all_diff_disk_names.insert(disk->getName());
                    for (const auto & disk : old_storage_policy->getDisks())
                        all_diff_disk_names.erase(disk->getName());

                    for (const String & disk_name : all_diff_disk_names)
                    {
                        auto disk = new_storage_policy->getDiskByName(disk_name);

                        if (containsTableDataOnNewDisk(disk))
                            throw Exception(
                                ErrorCodes::BAD_ARGUMENTS,
                                "New storage policy contain disks which already contain data of a table with the same name");
                    }

                    for (const String & disk_name : all_diff_disk_names)
                    {
                        auto disk = new_storage_policy->getDiskByName(disk_name);
                        disk->createDirectories(relative_data_path);
                        disk->createDirectories(pathToGenericString(fs::path(relative_data_path) / DETACHED_DIR_NAME));
                    }
                    /// FIXME: current update in config reload is done asynchronously, so we can't guarantee that it will
                    /// initialize new disks before they are actually used
                    /// so we can't use disks reliably without some kind of authoritative initialization model
                    /// but this issue is relatively rare

                    has_storage_policy_changed = true;
                }
            }
        }

        /// Reset to default settings before applying existing.
        auto copy = getDefaultSettings();
        copy->applyChanges(new_changes, getContext(), /*is_loading_from_existing_metadata=*/true);
        if (run_sanity_checks)
        {
            copy->sanityCheck(
                getContext()->getMergeMutateExecutor()->getMaxTasksCount(),
                getContext()->wasBackgroundPoolAutoLowered());
        }

        bool has_escape_index_filenames_changed
            = (*storage_settings.get())[MergeTreeSetting::escape_index_filenames] != (*copy)[MergeTreeSetting::escape_index_filenames];

        storage_settings.set(std::move(copy));
        setFilenameRegexpForCachePrewarming(getSettings());

        /// Route the new `StorageInMemoryMetadata` clone (and the deeper clone produced by
        /// `setInMemoryMetadata`) into the dedicated MergeTree arena.
        ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());

        auto storage_metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
        StorageInMemoryMetadata new_metadata = *storage_metadata_snapshot;
        new_metadata.setSettingsChanges(new_settings);

        if (has_escape_index_filenames_changed)
        {
            /// We need to update the metadata fields and indices so we use the new setting when reading indices
            bool new_value = (*storage_settings.get())[MergeTreeSetting::escape_index_filenames];
            new_metadata.escape_index_filenames = new_value;
            for (auto & idx : new_metadata.secondary_indices)
                idx.escape_filenames = new_value;
        }

        setInMemoryMetadata(new_metadata);

        if (has_storage_policy_changed)
            startBackgroundMovesIfNeeded();
    }
}

std::pair<String, bool> MergeTreeData::getNewImplicitStatisticsTypes(const StorageInMemoryMetadata & new_metadata, const MergeTreeSettings & old_settings) const
{
    if (getStorageID().database_name == DatabaseCatalog::SYSTEM_DATABASE)
        return {"", false};

    Field new_statistics_types = new_metadata.getSettingChange("auto_statistics_types");

    if (new_statistics_types.isNull())
    {
        /// Not set in the table definition, either never or since a reset: the engine default applies.
        String default_types = (*getDefaultSettings())[MergeTreeSetting::auto_statistics_types];
        String old_types = old_settings[MergeTreeSetting::auto_statistics_types];
        return std::make_pair(default_types, default_types != old_types);
    }

    return std::make_pair(new_statistics_types.safeGet<String>(), true);
}

void MergeTreeData::PartsTemporaryRename::addPart(const String & part_name, const String & old_dir, const String & new_dir, const DiskPtr & disk)
{
    old_and_new_names.push_back({part_name, old_dir, new_dir, disk});
}

void MergeTreeData::PartsTemporaryRename::tryRenameAll(const std::function<void(size_t index, const String & old_dir)> & before_each_rename)
{
    renamed = true;
    for (size_t i = 0; i < old_and_new_names.size(); ++i)
    {
        try
        {
            const auto & [_, old_dir, new_dir, disk] = old_and_new_names[i];
            if (old_dir.empty() || new_dir.empty())
                throw DB::Exception(ErrorCodes::LOGICAL_ERROR, "Empty part name. Most likely it's a bug.");
            if (before_each_rename)
                before_each_rename(i, old_dir);
            const auto full_path = fs::path(storage.relative_data_path) / source_dir;
            disk->moveDirectory(pathToGenericString(fs::path(full_path) / old_dir), pathToGenericString(fs::path(full_path) / new_dir));
        }
        catch (...)
        {
            old_and_new_names.resize(i);
            LOG_WARNING(storage.log, "Cannot rename parts to perform operation on them: {}", getCurrentExceptionMessage(false));
            throw;
        }
    }
}

void MergeTreeData::PartsTemporaryRename::rollBackAll()
{
    // TODO what if server had crashed before this destructor was called?
    if (!renamed)
        return;

    std::exception_ptr first_exception;

    for (const auto & [_, old_dir, new_dir, disk] : old_and_new_names)
    {
        if (old_dir.empty())
            continue;

        try
        {
            /// See `fenceRollbackByEpoch`. Checked before every rename: the lease can be lost in the middle.
            if (rollback_fence_epoch && !storage.holdsLeaseOfEpoch(*rollback_fence_epoch))
            {
                LOG_WARNING(storage.log,
                    "Leaving directory {} in {} under this name instead of renaming it back to {}: "
                    "this node no longer holds the leader lease in the epoch of the command (leader_election)",
                    new_dir, source_dir, old_dir);
                continue;
            }

            const String full_path = pathToGenericString(fs::path(storage.relative_data_path) / source_dir);
            /// The renamed entries are part directories; `moveDirectory` (symmetric with
            /// `tryRenameAll`) is required for disks where a directory is not a file,
            /// e.g. plain-rewritable object storage.
            disk->moveDirectory(pathToGenericString(fs::path(full_path) / new_dir), pathToGenericString(fs::path(full_path) / old_dir));
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);

            if (!first_exception)
                first_exception = std::current_exception();
        }
    }

    old_and_new_names.clear();
    renamed = false;

    if (first_exception)
        std::rethrow_exception(first_exception);
}

MergeTreeData::PartsTemporaryRename::~PartsTemporaryRename()
{
    try
    {
        rollBackAll();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

void MergeTreeData::DetachedNamespaceRollback::reserveSlotForChange()
{
    fiu_do_on(FailPoints::merge_tree_leader_election_fail_recording_detached_change,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED,
            "Injected failure while recording a change of the detached namespace (leader_election)");
    });

    if (changes.size() == changes.capacity())
        changes.reserve(std::max<size_t>(8, changes.capacity() * 2));

    /// With a free slot, appending a record moves it and cannot throw.
    static_assert(std::is_nothrow_move_constructible_v<Change>);
}

void MergeTreeData::DetachedNamespaceRollback::renameDirectory(
    const DiskPtr & disk, const String & from_relative, const String & to_relative)
{
    if (!armed)
    {
        disk->moveDirectory(from_relative, to_relative);
        return;
    }

    /// The whole undo record and its slot in the journal are prepared before the storage is changed: copying
    /// the paths and growing the journal allocate memory, and an allocation that failed after the move (e.g.
    /// with `MEMORY_LIMIT_EXCEEDED`) would leave the move without a record, so it would not be undone. After
    /// the move, only the prepared record is moved into the reserved slot, which cannot throw.
    Change change{disk, from_relative, to_relative, {}, {}};
    reserveSlotForChange();

    disk->moveDirectory(from_relative, to_relative);
    changes.push_back(std::move(change));
}

void MergeTreeData::DetachedNamespaceRollback::removeFileIfExists(const DiskPtr & disk, const String & relative_path)
{
    if (!armed || !disk->existsFile(relative_path))
    {
        disk->removeFileIfExists(relative_path);
        return;
    }

    /// Read the contents before the removal so that the file can be recreated verbatim. These
    /// files (`txn_version.txt` and its temporary counterpart) are a few dozen bytes.
    /// As in `renameDirectory`, the record and its slot are ready before the file is removed.
    Change change{disk, {}, {}, relative_path, {}};
    {
        auto in = disk->readFile(relative_path, getReadSettingsForMetadata());
        readStringUntilEOF(change.removed_content, *in);
    }
    reserveSlotForChange();

    disk->removeFileIfExists(relative_path);
    changes.push_back(std::move(change));
}

MergeTreeData::DetachedNamespaceRollback::~DetachedNamespaceRollback()
{
    /// Replay in reverse: the last change is the one closest to the failure. Best effort — this
    /// runs while an exception is propagating to the client, and a failure to undo one change must
    /// not hide the original rejection nor prevent the remaining changes from being undone.
    for (auto it = changes.rbegin(); it != changes.rend(); ++it)
    {
        try
        {
            /// The undo is a write to the shared storage like any other, made through the names that this server
            /// gave to the directories. After this server has lost the lease of the epoch that admitted the command,
            /// the next leader may have attached such a directory or removed it, and this server still sees it under
            /// the old name until its view of the disk is refreshed: the rename would move the data of a command
            /// that the next leader has acknowledged, and the restored file would be written into it. So the
            /// changes stay, as after a server that stopped in the middle of the command. Checked before every
            /// change: the lease can be lost in the middle of the undo.
            if (!storage.holdsLeaseOfEpoch(admission_epoch))
            {
                if (!it->removed_path.empty())
                    LOG_WARNING(storage.log,
                        "Not restoring detached file {} removed by a rejected command: "
                        "this node no longer holds the leader lease in the epoch of the command (leader_election)",
                        it->removed_path);
                else
                    LOG_WARNING(storage.log,
                        "Leaving detached directory {} under this name instead of renaming it back to {}: "
                        "this node no longer holds the leader lease in the epoch of the command (leader_election)",
                        it->renamed_to, it->renamed_from);
                continue;
            }

            if (!it->removed_path.empty())
            {
                LOG_INFO(storage.log, "Restoring detached file {} removed by a rejected command (leader_election)", it->removed_path);
                auto out = it->disk->writeFile(it->removed_path);
                writeString(it->removed_content, *out);
                out->finalize();
            }
            else
            {
                LOG_INFO(storage.log, "Renaming detached directory {} back to {} after a rejected command (leader_election)",
                    it->renamed_to, it->renamed_from);
                it->disk->moveDirectory(it->renamed_to, it->renamed_from);
            }
        }
        catch (...)
        {
            tryLogCurrentException(storage.log, "Cannot undo a change of the detached namespace made by a rejected command");
        }
    }
}

MergeTreeData::PartHierarchy MergeTreeData::getPartHierarchy(
    const MergeTreePartInfo & part_info,
    DataPartState state,
    const DataPartsAnyLock & /* data_parts_lock */) const
{
    PartHierarchy result;

    /// Parts contained in the part are consecutive in data_parts, intersecting the insertion place for the part itself.
    auto it_middle = data_parts_by_state_and_info.lower_bound(DataPartStateAndInfo{state, part_info});
    auto committed_parts_range = getDataPartsStateRange(state, part_info.getKind());

    /// Go to the left.
    DataPartIteratorByStateAndInfo begin = it_middle;
    while (begin != committed_parts_range.begin())
    {
        auto prev = std::prev(begin);

        if (!part_info.contains((*prev)->info))
        {
            if ((*prev)->info.contains(part_info))
            {
                result.covering_parts.push_back(*prev);
            }
            else if (!part_info.isDisjoint((*prev)->info))
            {
                result.intersected_parts.push_back(*prev);
            }

            break;
        }

        begin = prev;
    }

    std::reverse(result.covering_parts.begin(), result.covering_parts.end());

    /// Go to the right.
    DataPartIteratorByStateAndInfo end = it_middle;
    while (end != committed_parts_range.end())
    {
        if ((*end)->info == part_info)
        {
            result.duplicate_part = *end;
        }

        if (!part_info.contains((*end)->info))
        {
            if ((*end)->info.contains(part_info))
            {
                result.covering_parts.push_back(*end);
            }
            else if (!part_info.isDisjoint((*end)->info))
            {
                result.intersected_parts.push_back(*end);
            }

            break;
        }

        ++end;
    }

    if (begin != committed_parts_range.end() && (*begin)->info == part_info)
        ++begin;

    result.covered_parts.insert(result.covered_parts.end(), begin, end);

    return result;
}

MergeTreeData::DataPartsVector MergeTreeData::getCoveredOutdatedParts(
    const DataPartPtr & part,
    DataPartsLock & data_parts_lock) const
{
    part->assertState({DataPartState::Active, DataPartState::PreActive, DataPartState::Outdated});
    bool is_outdated_part = part->getState() == DataPartState::Outdated;
    PartHierarchy hierarchy = getPartHierarchy(part->info, DataPartState::Outdated, data_parts_lock);

    if (hierarchy.duplicate_part && !is_outdated_part)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected duplicate part {}. It is a bug.", hierarchy.duplicate_part->getNameWithState());

    return hierarchy.covered_parts;
}

bool MergeTreeData::hasCoveredRetiredParts(const DataPartPtr & part, DataPartsLock & data_parts_lock) const
{
    if (!getCoveredOutdatedParts(part, data_parts_lock).empty())
        return true;

    /// Under `leader_election` the parts grabbed by a cleanup round (`Deleting`) still count: the round may
    /// pause after `grabOldParts` and then lose the lease, and its freshness check keeps their files on the
    /// shared storage. If the covering empty part were removed in the meantime, the next leader would load
    /// them again. Without `leader_election` such parts are removed or rolled back to `Outdated` by the
    /// same round, as before.
    if (!(*getSettings())[MergeTreeSetting::leader_election])
        return false;

    return !getPartHierarchy(part->info, DataPartState::Deleting, data_parts_lock).covered_parts.empty();
}

MergeTreeData::DataPartsVector MergeTreeData::getActivePartsToReplace(
    const MergeTreePartInfo & new_part_info,
    const String & new_part_name,
    DataPartPtr & out_covering_part,
    const DataPartsAnyLock & data_parts_lock) const
{
    PartHierarchy hierarchy = getPartHierarchy(new_part_info, DataPartState::Active, data_parts_lock);

    if (!hierarchy.intersected_parts.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} intersects part {}. It is a bug.",
                        new_part_name, hierarchy.intersected_parts.back()->getNameWithState());

    if (hierarchy.duplicate_part)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected duplicate part {}. It is a bug.", hierarchy.duplicate_part->getNameWithState());

    if (!hierarchy.covering_parts.empty())
        out_covering_part = std::move(hierarchy.covering_parts.back());

    return std::move(hierarchy.covered_parts);
}

void MergeTreeData::checkPartPartition(MutableDataPartPtr & part, const DataPartsAnyLock & lock) const
{
    if (DataPartPtr existing_part_in_partition = getAnyPartInPartition(part->info.getPartitionId(), lock))
    {
        if (part->partition.value != existing_part_in_partition->partition.value)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Partition value mismatch between two parts with the same partition ID. "
                "Existing part: {}, newly added part: {}", existing_part_in_partition->name, part->name);
    }
}

void MergeTreeData::checkPartDuplicate(MutableDataPartPtr & part, Transaction & transaction, const DataPartsAnyLock & /*lock*/) const
{
    auto it_duplicate = data_parts_by_info.find(part->info);

    if (it_duplicate != data_parts_by_info.end())
    {
        if ((*it_duplicate)->checkState({DataPartState::Outdated, DataPartState::Deleting}))
            throw Exception(ErrorCodes::PART_IS_TEMPORARILY_LOCKED, "Part {} already exists, but it will be deleted soon",
                            (*it_duplicate)->getNameWithState());

        if (transaction.txn)
            throw Exception(ErrorCodes::SERIALIZATION_ERROR, "Part {} already exists", (*it_duplicate)->getNameWithState());

        throw Exception(ErrorCodes::DUPLICATE_DATA_PART, "Part {} already exists", (*it_duplicate)->getNameWithState());
    }
}

/// See `MergeTreeData::takeover_publication_mutex`: the lock under which a part is published in the leadership
/// epoch `epoch`. Throws if this server is taking over the lease, or is not the writable leader of that epoch.
static std::shared_lock<SharedMutex> lockPublicationAtEpoch(const MergeTreeData & data, UInt64 epoch, const String & part_name)
{
    std::shared_lock publication_lock(data.takeover_publication_mutex, std::try_to_lock);
    if (!publication_lock.owns_lock())
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
            "Cannot publish part {}: this instance is taking over the leader lease, "
            "and the operation was admitted in an earlier leadership epoch",
            part_name);

    data.assertWritableLeaderAtEpoch(epoch);
    return publication_lock;
}

void MergeTreeData::preparePartForCommit(MutableDataPartPtr & part, Transaction & out_transaction, DataPartsLock &, bool need_rename, bool rename_in_transaction)
{
    /// A part that is renamed right here is published like the ones of `Transaction::renameParts`: the epoch is
    /// checked and the directory is renamed under one lock. Before anything of the part is changed, so that
    /// a refused publication leaves a temporary part.
    std::shared_lock<SharedMutex> publication_lock;
    if (need_rename && !rename_in_transaction && out_transaction.publish_fence_epoch)
        publication_lock = lockPublicationAtEpoch(*this, *out_transaction.publish_fence_epoch, part->name);

    /// Record the identity of the directory of the part that becomes active (a rename does not change it).
    /// A part loaded from the shared storage keeps the identity recorded by `loadDataPart` before its
    /// metadata was read: looking it up again here could label the loaded metadata with the identity of a
    /// same-name replacement that appeared on the storage in the meantime, and then it would never be reloaded.
    if ((*getSettings())[MergeTreeSetting::leader_election] && !part->shared_storage_incarnation)
        part->setSharedStorageIncarnation(getPartSharedStorageIncarnation(*part));

    part->is_temp = false;
    part->setState(DataPartState::PreActive);

    chassert([&]()
           {
               String dir_name = pathToGenericString(fs::path(part->getDataPartStorage().getRelativePath()).filename());
               bool may_be_cleaned_up = dir_name.starts_with("tmp_") || dir_name.starts_with("tmp-fetch_");
               return !may_be_cleaned_up || temporary_parts.contains(dir_name);
           }());
    chassert(!(!need_rename && rename_in_transaction));

    if (need_rename && !rename_in_transaction)
    {
        /// When the publish fence is armed (`leader_election`), remember the temporary directory
        /// the part came from BEFORE the rename publishes it, so that a fence failure at
        /// `Transaction::commit` can rename the part back (`undoPublishedRenames`). Otherwise an
        /// insert that loses the lease between this rename and its commit would return an
        /// exception to the client yet leave the part on shared storage, where the next leader
        /// would load and activate it. The result of a merge or of a mutation is journaled too,
        /// but it is not renamed back: the journal then tells which part was left published.
        if (out_transaction.publish_fence_epoch)
            out_transaction.published_parts_pending_commit.emplace_back(part, part->getDataPartStorage().getPartDirectory());

        const UInt64 abandoned_storage_rollbacks_before = out_transaction.publish_fence_epoch ? getAbandonedStorageRollbacks() : 0;
        try
        {
            part->renameTo(part->name, true);
        }
        catch (...)
        {
            out_transaction.onPublishingRenameFailed(abandoned_storage_rollbacks_before);
            throw;
        }
    }

    LOG_TEST(log, "preparePartForCommit: inserting {} into data_parts_indexes", part->getNameWithState());
    data_parts_indexes.insert(part);
    if (rename_in_transaction)
        out_transaction.addPart(part, need_rename);
    else
        out_transaction.addPart(part, /* need_rename= */ false);
}

bool MergeTreeData::addTempPart(
    MutableDataPartPtr & part,
    Transaction & out_transaction,
    DataPartsLock & lock,
    DataPartsVector * out_covered_parts)
{
    LOG_TRACE(log, "Adding temporary part from directory {} with name {}.", part->getDataPartStorage().getPartDirectory(), part->name);
    if (&out_transaction.data != this)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeTreeData::Transaction for one table cannot be used with another. It is a bug.");

    if (part->hasLightweightDelete())
        has_lightweight_delete_parts.store(true);

    checkPartPartition(part, lock);
    checkPartDuplicate(part, out_transaction, lock);

    DataPartPtr covering_part;
    DataPartsVector covered_parts = getActivePartsToReplace(part->info, part->name, covering_part, lock);

    if (covering_part)
    {
        LOG_WARNING(log, "Tried to add obsolete part {} covered by {}", part->name, covering_part->getNameWithState());
        return false;
    }

    /// All checks are passed. Now we can rename the part on disk.
    /// So, we maintain invariant: if a non-temporary part in filesystem then it is in data_parts
    preparePartForCommit(part, out_transaction, lock, /* need_rename = */false);

    if (out_covered_parts)
    {
        out_covered_parts->reserve(covered_parts.size());

        for (DataPartPtr & covered_part : covered_parts)
            out_covered_parts->emplace_back(std::move(covered_part));
    }

    return true;
}


bool MergeTreeData::renameTempPartAndReplaceImpl(
    MutableDataPartPtr & part,
    Transaction & out_transaction,
    DataPartsLock & lock,
    DataPartsVector * out_covered_parts,
    bool rename_in_transaction,
    bool check_table_size_limits)
{
    LOG_TRACE(log, "Renaming temporary part {} to {} with tid {}.", part->getDataPartStorage().getPartDirectory(), part->name, out_transaction.getTID());

    if (&out_transaction.data != this)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeTreeData::Transaction for one table cannot be used with another. It is a bug.");

    part->assertState({DataPartState::Temporary});
    checkPartPartition(part, lock);
    checkPartDuplicate(part, out_transaction, lock);

    PartHierarchy hierarchy = getPartHierarchy(part->info, DataPartState::Active, lock);

    if (!hierarchy.intersected_parts.empty())
    {
        // Drop part|partition operation inside some transactions sees some stale snapshot from the time when transactions has been started.
        // So such operation may attempt to delete already outdated part. In this case, this outdated part is most likely covered by the other part and intersection may occur.
        // Part mayght be outdated due to merge|mutation|update|optimization operations.
        if (part->isEmpty() || (hierarchy.intersected_parts.size() == 1 && hierarchy.intersected_parts.back()->isEmpty()))
        {
            throw Exception(ErrorCodes::SERIALIZATION_ERROR, "Part {} intersects part {}. One of them is empty part. "
                            "That is a race between drop operation under transaction and a merge/mutation.",
                            part->name, hierarchy.intersected_parts.back()->getNameWithState());
        }

        throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} intersects part {}. There are {} intersected parts. It is a bug.",
                        part->name, hierarchy.intersected_parts.back()->getNameWithState(), hierarchy.intersected_parts.size());
    }

    if (hierarchy.duplicate_part)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected duplicate part {}. It is a bug.", hierarchy.duplicate_part->getNameWithState());

    /// Empty parts do not add data and are used to remove it (e.g. by TRUNCATE or DROP PARTITION),
    /// so they are always allowed regardless of the table size limits.
    if (check_table_size_limits && part->rows_count != 0)
        throwIfTableSizeLimitsExceeded(lock, part.get(), hierarchy.covered_parts);

    if (part->hasLightweightDelete())
        has_lightweight_delete_parts.store(true);

    /// Under `leader_election` the publish of a part with data that replaces other parts (the result of a merge
    /// or of a mutation) is final, and so is the publish of an empty result of a merge or of a mutation:
    /// see `Transaction::undoPublishedRenames`.
    if (out_transaction.publish_fence_epoch && !hierarchy.covered_parts.empty()
        && (part->rows_count != 0 || out_transaction.publishes_result_of_replaced_parts))
        out_transaction.publish_replaces_parts = true;

    /// All checks are passed. Now we can rename the part on disk.
    /// So, we maintain invariant: if a non-temporary part in filesystem then it is in data_parts
    preparePartForCommit(part, out_transaction, lock, /* need_rename= */ true, rename_in_transaction);

    if (out_covered_parts)
    {
        out_covered_parts->reserve(out_covered_parts->size() + hierarchy.covered_parts.size());
        std::move(hierarchy.covered_parts.begin(), hierarchy.covered_parts.end(), std::back_inserter(*out_covered_parts));
    }

    return true;
}

bool MergeTreeData::renameTempPartAndReplaceUnlocked(
    MutableDataPartPtr & part,
    Transaction & out_transaction,
    DataPartsLock & lock,
    bool rename_in_transaction,
    bool check_table_size_limits)
{
    return renameTempPartAndReplaceImpl(part, out_transaction, lock, /*out_covered_parts=*/ nullptr, rename_in_transaction, check_table_size_limits);
}

MergeTreeData::DataPartsVector MergeTreeData::renameTempPartAndReplace(
    MutableDataPartPtr & part,
    Transaction & out_transaction,
    bool rename_in_transaction,
    bool check_table_size_limits)
{
    auto lock = lockParts();
    return renameTempPartAndReplaceUnlocked(part, lock, out_transaction, rename_in_transaction, check_table_size_limits);
}

MergeTreeData::DataPartsVector MergeTreeData::renameTempPartAndReplaceUnlocked(
    MutableDataPartPtr & part,
    DataPartsLock & lock,
    Transaction & out_transaction,
    bool rename_in_transaction,
    bool check_table_size_limits)
{
    DataPartsVector covered_parts;
    renameTempPartAndReplaceImpl(part, out_transaction, lock, &covered_parts, rename_in_transaction, check_table_size_limits);
    return covered_parts;
}

bool MergeTreeData::renameTempPartAndAdd(
    MutableDataPartPtr & part,
    Transaction & out_transaction,
    DataPartsLock & lock,
    bool rename_in_transaction,
    bool check_table_size_limits)
{
    DataPartsVector covered_parts;

    if (!renameTempPartAndReplaceImpl(part, out_transaction, lock, &covered_parts, rename_in_transaction, check_table_size_limits))
        return false;

    if (!covered_parts.empty())
    {
        /// An added part must not replace anything, so its publish is taken back like that of any other added part.
        out_transaction.publish_replaces_parts = false;
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Added part {} covers {} existing part(s) (including {})",
            part->name, covered_parts.size(), covered_parts[0]->name);
    }

    return true;
}

void MergeTreeData::outdateRemovedPartsLocally(const DataPartsVector & parts, DataPartsLock & acquired_lock)
{
    const auto remove_time = time(nullptr);
    for (const DataPartPtr & part : parts)
    {
        /// No `removeOldPart` here: the removal is already recorded (a sealed removal lock), so stamping
        /// it again — non-transactionally — would conflict with the transaction that owns the lock.
        if (part->getState() == MergeTreeDataPartState::Active)
        {
            removePartContributionToColumnAndSecondaryIndexSizes(part);
            removePartContributionToUncompressedBytesInPatches(part);
            removePartContributionToDataVolume(part);
            part->remove_time.store(remove_time, std::memory_order_relaxed);
        }
        if (part->getState() != MergeTreeDataPartState::Outdated)
            modifyPartState(part, MergeTreeDataPartState::Outdated, acquired_lock);
    }
}

void MergeTreeData::removePartsFromWorkingSet(MergeTreeTransaction * txn, const MergeTreeData::DataPartsVector & remove, bool clear_without_timeout, DataPartsLock & acquired_lock)
{
    if (txn)
        transactions_enabled.store(true);

    auto remove_time = clear_without_timeout ? 0 : time(nullptr);

    /// Write the removal metadata of the whole batch before touching the part states: without a
    /// transaction a partially applied batch cannot be rolled back, see NonTransactionalRemovalLocks.
    NonTransactionalRemovalLocks removal_locks;
    for (const DataPartPtr & part : remove)
        if (part->version->getInfo().creation_csn != Tx::RolledBackCSN)
            MergeTreeTransaction::removeOldPart(shared_from_this(), part, txn, LockKind::REMOVAL, &removal_locks);
    removal_locks.store();

    for (const DataPartPtr & part : remove)
    {
        if (part->getState() == MergeTreeDataPartState::Active)
        {
            removePartContributionToColumnAndSecondaryIndexSizes(part);
            removePartContributionToUncompressedBytesInPatches(part);
            removePartContributionToDataVolume(part);
        }

        if (part->getState() == MergeTreeDataPartState::Active || clear_without_timeout)
            part->remove_time.store(remove_time, std::memory_order_relaxed);

        if (part->getState() != MergeTreeDataPartState::Outdated)
            modifyPartState(part, MergeTreeDataPartState::Outdated, acquired_lock);
    }
}

void MergeTreeData::removePartsFromWorkingSetImmediatelyAndSetTemporaryState(const DataPartsVector & remove)
{
    auto lock = lockParts();
    removePartsFromWorkingSetImmediatelyAndSetTemporaryState(remove, lock);
}

void MergeTreeData::removePartsFromWorkingSetImmediatelyAndSetTemporaryState(const DataPartsVector & remove, DataPartsLock & lock)
{
    for (const auto & part : remove)
    {
        auto it_part = data_parts_by_info.find(part->info);
        if (it_part == data_parts_by_info.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} not found in data_parts", part->getNameWithState());

        chassert(part->getState() == MergeTreeDataPartState::PreActive);

        modifyPartState(part, MergeTreeDataPartState::Temporary, lock);
        /// Erase immediately
        LOG_TEST(log, "removePartsFromWorkingSetImmediatelyAndSetTemporaryState: removing {} from data_parts_indexes", part->getNameWithState());
        data_parts_indexes.erase(it_part);
    }
}

void MergeTreeData::removePartsFromWorkingSet(
        MergeTreeTransaction * txn, const DataPartsVector & remove, bool clear_without_timeout)
{
    auto lock = lockParts();

    for (const auto & part : remove)
    {
        if (!data_parts_by_info.count(part->info))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} not found in data_parts", part->getNameWithState());

        part->assertState({DataPartState::PreActive, DataPartState::Active, DataPartState::Outdated});
    }

    removePartsFromWorkingSet(txn, remove, clear_without_timeout, lock);
}


DataPartsVector MergeTreeData::removePartsInRangeFromWorkingSet(
    MergeTreeTransaction * txn, const MergeTreePartInfo & drop_range, DataPartsLock & lock, bool clear_without_timeout)
{
    DataPartsVector removed_active_parts;
    for (const auto & part : removePartsInRangeFromWorkingSetAndGetPartsToRemoveFromZooKeeper(
             txn, drop_range, lock, /*create_empty_part=*/ true, /*clone_to_detached=*/ false, clear_without_timeout))
        if (auto active_part = part.getPartIfItWasActive())
            removed_active_parts.push_back(std::move(active_part));
    return removed_active_parts;
}

void MergeTreeData::checkPartsCanBeRemovedNonTransactionally(const DataPartsVector & parts, NonTransactionalRemovalKind kind) const
{
    for (const auto & part : parts)
    {
        auto & version = *part->version;

        if (kind == NonTransactionalRemovalKind::Republish)
        {
            if (!version.isCreationCommitted())
                throw Exception(ErrorCodes::SERIALIZATION_ERROR,
                    "Cannot non-transactionally move object {} whose creation_tid {} is not committed",
                    version.getObjectName(), version.getInfo().creation_tid);
        }
        else if (version.isCreatedByUncommittedTransaction())
        {
            throw Exception(ErrorCodes::SERIALIZATION_ERROR,
                "Cannot non-transactionally remove object {} whose creation_tid {} has not committed yet",
                version.getObjectName(), version.getInfo().creation_tid);
        }

        /// The other way the later removal can be refused: another transaction is already removing the
        /// part, so `lockRemovalTID` will not give up the lock. A part that is *already* removed is not
        /// a problem -- the removal skips it -- but one that is merely locked is. Both this check and
        /// the removal run under the same parts lock, so the answer cannot change in between.
        if (!version.getInfo().isRemoved() && version.isRemovalTIDLocked())
            throw Exception(ErrorCodes::SERIALIZATION_ERROR,
                "Cannot non-transactionally remove object {}, it is locked for removal by another transaction",
                version.getObjectName());
    }
}

DataPartsVector MergeTreeData::grabActivePartsToRemoveForDropRange(
    MergeTreeTransaction * txn, const MergeTreePartInfo & drop_range, const DataPartsAnyLock & lock)
{
    DataPartsVector parts_to_remove;

    if (drop_range.min_block > drop_range.max_block)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid drop range: {}", drop_range.getPartNameForLogs());

    auto partition_range = getVisibleDataPartsVectorInPartition(txn, drop_range.getPartitionId(), lock);

    for (const DataPartPtr & part : partition_range)
    {
        if (part->info.getPartitionId() != drop_range.getPartitionId())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected partition_id of part {}. This is a bug.", part->name);

        /// It's a DROP PART and it's already executed by fetching some covering part
        bool is_drop_part = !drop_range.isFakeDropRangePart() && drop_range.min_block;

        if (is_drop_part && (part->info.min_block != drop_range.min_block || part->info.max_block != drop_range.max_block))
        {
            /// Why we check only min and max blocks here without checking merge
            /// level or mutation? It's a tricky situation which can happen on a stale
            /// replica. For example, we have parts all_1_1_0, all_2_2_0 and
            /// all_3_3_0. Fast replica assign some merges (OPTIMIZE FINAL or
            /// TTL) all_2_2_0 -> all_2_2_1 -> all_2_2_2. So it has set of parts
            /// all_1_1_0, all_2_2_2 and all_3_3_0. After that it decides to
            /// drop part all_2_2_2. Now set of parts is all_1_1_0 and
            /// all_3_3_0. Now fast replica assign merge all_1_1_0 + all_3_3_0
            /// to all_1_3_1 and finishes it. Slow replica pulls the queue and
            /// have two contradictory tasks -- drop all_2_2_2 and merge/fetch
            /// all_1_3_1. If this replica will fetch all_1_3_1 first and then tries
            /// to drop all_2_2_2 after that it will receive the LOGICAL ERROR.
            /// So here we just check that all_1_3_1 covers blocks from drop
            /// all_2_2_2. The same situation can occur if the all_2_2_0
            /// part mutates several times, after which it will be deleted, for
            /// example if it becomes empty.
            ///
            bool is_covered_by_min_max_block = part->info.min_block <= drop_range.min_block && part->info.max_block >= drop_range.max_block;
            if (is_covered_by_min_max_block)
            {
                LOG_TRACE(LogFrequencyLimiter(log.load(), 1), "Skipping drop range for part {} because covering part {} already exists", drop_range.getPartNameForLogs(), part->name);
                return {};
            }
        }

        if (part->info.min_block < drop_range.min_block)
        {
            if (drop_range.min_block <= part->info.max_block)
            {
                /// Intersect left border
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected merged part {} intersecting drop range {}",
                                part->name, drop_range.getPartNameForLogs());
            }

            continue;
        }

        /// Stop on new parts
        if (part->info.min_block > drop_range.max_block)
            break;

        if (part->info.min_block <= drop_range.max_block && drop_range.max_block < part->info.max_block)
        {
            /// Intersect right border
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected merged part {} intersecting drop range {}",
                            part->name, drop_range.getPartNameForLogs());
        }

        parts_to_remove.emplace_back(part);
    }
    return parts_to_remove;
}

MergeTreeData::PartsToRemoveFromZooKeeper MergeTreeData::removePartsInRangeFromWorkingSetAndGetPartsToRemoveFromZooKeeper(
    MergeTreeTransaction * txn,
    const MergeTreePartInfo & drop_range,
    DataPartsLock & lock,
    bool create_empty_part,
    bool clone_to_detached,
    bool clear_without_timeout)
{
#ifndef NDEBUG
    {
        /// All parts (including outdated) must be loaded at this moment.
        std::lock_guard outdated_parts_lock(outdated_data_parts_mutex);
        chassert(outdated_unloaded_data_parts.empty());
    }
#endif

    auto parts_to_remove = grabActivePartsToRemoveForDropRange(txn, drop_range, lock);

    /// Inactive parts covered by drop_range are added to the list of parts to remove from ZooKeeper.
    /// With clear_without_timeout their timeout is reset as well.
    auto inactive_parts_to_remove_immediately = getDataPartsVectorInPartitionForInternalUsage(
        {DataPartState::Outdated, DataPartState::Deleting}, drop_range.getPartitionId(), lock);

    if (clone_to_detached)
    {
        auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
        for (const auto & part : parts_to_remove)
        {
            String part_dir = part->getDataPartStorage().getPartDirectory();
            LOG_INFO(log, "Detaching {}", part_dir);
            auto holder = getTemporaryPartDirectoryHolder(pathToGenericString(fs::path(DETACHED_DIR_NAME) / part_dir));
            part->makeCloneInDetached("", metadata_snapshot, /*disk_transaction*/ {});
        }
    }

    /// We can only create a covering part for a blocks range that starts with 0 (otherwise we may get "intersecting parts"
    /// if we remove a range from the middle when dropping a part).
    /// Maybe we could do it by incrementing mutation version to get a name for the empty covering part,
    /// but it's okay to simply avoid creating it for DROP PART (for a part in the middle).
    /// NOTE: Both ReplicatedMergeTree DROP/REPLACE and plain MergeTree REPLACE PARTITION rely on this
    /// empty covering part so that the removed parts are not resurrected as active after a restart.
    /// It is gated on is_new_syntax (block numbers start from 0); old-format MergeTree tables are skipped.
    bool range_in_the_middle = drop_range.min_block;
    bool is_new_syntax = format_version >= MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING;
    /// Under a running MVCC transaction the removed parts keep their version metadata (creation/removal CSN
    /// persisted on disk), which already prevents them from being resurrected on restart, so no covering part
    /// is needed (mirrors plain MergeTree DROP PARTITION, which only covers parts in its non-transaction path).
    MutableDataPartPtr empty_covering_part;
    scope_guard empty_covering_part_tmp_dir_holder;
    if (create_empty_part && !txn && !parts_to_remove.empty() && is_new_syntax && !range_in_the_middle)
    {
        /// We are going to remove a lot of parts from zookeeper just after returning from this function.
        /// And we will remove parts from disk later (because some queries may use them).
        /// But if the server restarts in-between, then it will notice a lot of unexpected parts,
        /// so it may refuse to start. Let's create an empty part that covers them.
        /// We don't need to commit it to zk, and don't even need to activate it.
        ///
        /// The part is written before the covered parts leave the working set, because writing it can throw
        /// (e.g. `MEMORY_LIMIT_EXCEEDED`). If it threw after the removal, the covered parts would already be
        /// outdated without a covering part, a following `REPLACE_RANGE` would find no active parts to cover,
        /// and the parts would be removed from ZooKeeper only, becoming unexpected parts after a restart.

        MergeTreePartInfo empty_info = drop_range;
        empty_info.level = empty_info.mutation = 0;
        empty_info.min_block = MergeTreePartInfo::MAX_BLOCK_NUMBER;

        /// We still have to take min_block into account to avoid creating multiple covering ranges
        /// that intersect each other. The level and the mutation version matter just as much:
        /// `MergeTreePartInfo::contains` demands a strictly greater level when the block ranges
        /// differ, so a covering part whose level is not above the level of everything it spans
        /// does not actually cover it.
        auto widen_to_cover = [&](const MergeTreePartInfo & info)
        {
            empty_info.min_block = std::min(empty_info.min_block, info.min_block);
            empty_info.level = std::max(empty_info.level, info.level);
            empty_info.mutation = std::max(empty_info.mutation, info.mutation);
        };

        for (const auto & part : parts_to_remove)
            widen_to_cover(part->info);

        /// Parts that were outdated earlier are still on disk: they are only unlinked once
        /// `old_parts_lifetime` has passed. The ones that no active part covers - a part dropped by
        /// `DROP PART`, or an empty part dropped in the background - are seen by the part loader
        /// after a restart. The covering part has to contain those as well, otherwise the loader
        /// finds a pair of parts that neither contain one another nor are disjoint, and the server
        /// refuses to start with "Part ... intersects previous part ...".
        /// Only the block range is checked here (not `drop_range.contains`), because a part that
        /// lies inside the dropped blocks has to be covered whatever its level and mutation are.
        for (const auto & part : inactive_parts_to_remove_immediately)
            if (drop_range.min_block <= part->info.min_block && part->info.max_block <= drop_range.max_block)
                widen_to_cover(part->info);

        empty_info.level += 1;

        const auto & source_part = parts_to_remove.front();
        const auto & partition = source_part->partition;
        String empty_part_name = empty_info.getPartNameAndCheckFormat(format_version);

        /// Use the source part's metadata so patch parts pick up patch-part metadata.
        std::tie(empty_covering_part, empty_covering_part_tmp_dir_holder) = createEmptyPart(
            empty_info,
            partition,
            empty_part_name,
            getMetadataSnapshotForEmptyPart(*source_part),
            NO_TRANSACTION_PTR,
            source_part->info.isPatch() ? std::optional(source_part->getPatchPartIndex().cloneEmpty()) : std::nullopt);
    }

    /// If anything below throws before the part storage transaction is committed, undo it (best-effort).
    /// Otherwise, on object storage, the already uploaded blobs would be stranded: the part directory does not exist
    /// until the commit, so the destructor of the temporary part finds nothing to remove.
    scope_guard undo_empty_covering_part_guard = [&]
    {
        if (!empty_covering_part)
            return;

        try
        {
            empty_covering_part->getDataPartStorage().undoTransaction();
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("while undoing the transaction of the empty covering part {}", empty_covering_part->name));
        }
    };

    /// Without a covering part or a transaction nothing hides the removed parts from the loader after a restart.
    if (!txn && !empty_covering_part && !parts_to_remove.empty())
        clear_without_timeout = true;

    /// FIXME refactor removePartsFromWorkingSet(...), do not remove parts twice
    removePartsFromWorkingSet(txn, parts_to_remove, clear_without_timeout, lock);

    if (empty_covering_part)
    {
        MergeTreeData::Transaction transaction(*this, NO_TRANSACTION_RAW);
        scope_guard rollback_tx_guard = [&]() { transaction.rollback(&lock); };

        renameTempPartAndAdd(empty_covering_part, transaction, lock, /*rename_in_transaction=*/ false);     /// All covered parts must be already removed
        empty_covering_part->getDataPartStorage().commitTransaction();
        rollback_tx_guard.reset();
        undo_empty_covering_part_guard.release();

        empty_covering_part->remove_time.store(0, std::memory_order_relaxed);
        /// Such parts are always local, they don't participate in replication, they don't have shared blobs.
        /// So we don't have locks for shared data in zk for them, and can just remove blobs (this avoids leaving garbage in S3)
        empty_covering_part->remove_tmp_policy = IMergeTreeDataPart::BlobsRemovalPolicyForTemporaryParts::REMOVE_BLOBS_OF_NOT_TEMPORARY;
    }

    /// Since we can return parts in Deleting state, we have to use a wrapper that restricts access to such parts.
    PartsToRemoveFromZooKeeper parts_to_remove_from_zookeeper;
    for (auto & part : parts_to_remove)
        parts_to_remove_from_zookeeper.emplace_back(std::move(part));

    for (auto & part : inactive_parts_to_remove_immediately)
    {
        if (!drop_range.contains(part->info))
            continue;
        if (clear_without_timeout)
            part->remove_time.store(0, std::memory_order_relaxed);
        parts_to_remove_from_zookeeper.emplace_back(std::move(part), /* was_active */ false);
    }

    return parts_to_remove_from_zookeeper;
}

void MergeTreeData::restoreAndActivatePart(const DataPartPtr & part)
{
    auto lock = lockParts();
    if (part->getState() == DataPartState::Active)
        return;

    /// A move replaced the part by its copy, which took its place in the set (`swapActivePart`)
    if (part->getState() == DataPartState::DeleteOnDestroy)
        return;

    addPartContributionToColumnAndSecondaryIndexSizes(part);
    addPartContributionToUncompressedBytesInPatches(part);
    addPartContributionToDataVolume(part);
    modifyPartState(part, DataPartState::Active, lock);
}


void MergeTreeData::outdateUnexpectedPartAndCloneToDetached(const DataPartPtr & part_to_detach)
{
    LOG_INFO(log, "Cloning part {} to unexpected_{} and making it obsolete.", part_to_detach->getDataPartStorage().getPartDirectory(), part_to_detach->name);
    const auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);

    part_to_detach->makeCloneInDetached("unexpected", metadata_snapshot, /*disk_transaction*/ {});

    auto lock = lockParts();
    part_to_detach->is_unexpected_local_part = true;
    if (part_to_detach->getState() == DataPartState::Active)
        removePartsFromWorkingSet(NO_TRANSACTION_RAW, {part_to_detach}, true, lock);
}

void MergeTreeData::forcefullyMovePartToDetachedAndRemoveFromMemory(const MergeTreeData::DataPartPtr & part_to_detach, const String & prefix)
{
    /// Before anything is renamed or dropped, and ahead of `lockParts()` below: this route skips
    /// Outdated, so `grabOldParts` never gets to hold the part back, and a bitmap inside it may
    /// be the only copy of another part's kills.
    /// TODO(unique-key): an operator escape for a part whose target will never go away.
    if (isPinnedByDeleteBitmap(*part_to_detach))
        throw Exception(ErrorCodes::ABORTED,
            "Refusing to detach part {} of table {}: it holds delete bitmaps for other parts, and "
            "`detached/` puts them out of reach of every read",
            part_to_detach->name, getStorageID().getNameForLogs());

    if (prefix.empty())
        LOG_INFO(log, "Renaming {} to {} and forgetting it.", part_to_detach->getDataPartStorage().getPartDirectory(), part_to_detach->name);
    else
        LOG_INFO(log, "Renaming {} to {}_{} and forgetting it.", part_to_detach->getDataPartStorage().getPartDirectory(), prefix, part_to_detach->name);

    auto lock = lockParts();
    bool replicated = dynamic_cast<StorageReplicatedMergeTree *>(this) != nullptr;

    auto it_part = data_parts_by_info.find(part_to_detach->info);
    if (it_part == data_parts_by_info.end())
        throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "No such data part {}", part_to_detach->getNameWithState());

    /// What if part_to_detach is a reference to *it_part? Make a new owner just in case.
    /// Important to own part pointer here (not const reference), because it will be removed from data_parts_indexes
    /// few lines below.
    DataPartPtr part = *it_part; // NOLINT

    /// Below, a detach skipped for lack of a free name would still erase the part from memory.
    part->checkCanPickNameInDetached(prefix);

    if (part->getState() == DataPartState::Active)
    {
        removePartContributionToDataVolume(part);
        removePartContributionToColumnAndSecondaryIndexSizes(part);
        removePartContributionToUncompressedBytesInPatches(part);
    }

    /// A PreActive part can be discarded here by the failed-quorum cleanup while an INSERT is still
    /// committing it (it has a ZooKeeper node but is not Active locally yet). `waitForPreActivePartsInRange`
    /// blocks on `preactive_parts_cv` until no such part remains in range, so we must wake it up.
    const bool was_preactive = part->getState() == DataPartState::PreActive;

    modifyPartState(it_part, DataPartState::Deleting, lock);

    /// Leaving PreActive can flip the `waitForPreActivePartsInRange` predicate (it only counts PreActive
    /// parts), so any waiter must be woken to re-check. Guarantee the notification on every exit path
    /// below: both `commitTransaction` and `renameToDetached` can throw, and skipping the wake-up would
    /// leave a waiter sleeping forever on a lost notification even though the part is already out of
    /// PreActive. On the `commitTransaction` failure path the part is restored to PreActive, so nothing
    /// changed for waiters and no notification is owed.
    SCOPE_EXIT({
        if (was_preactive && part->getState() != DataPartState::PreActive)
            preactive_parts_cv.notify_all();
    });

    /// A PreActive part discarded mid-insert still owns an uncommitted part storage transaction: on
    /// object-storage disks its writes and renames are only buffered and are normally materialized by
    /// `MergeTreeData::Transaction::commit` via `commitTransaction`. Here the part leaves the working set
    /// without that commit ever happening, so commit the part storage transaction now; otherwise the
    /// detached part is never materialized and its blobs are orphaned. The commit is done before
    /// `renameToDetached` (so the rename below executes directly instead of being buffered), and if it
    /// throws, the part state is restored: the part stays PreActive, indexed and with its storage
    /// transaction still active, so the recovering INSERT can commit or roll it back normally.
    if (was_preactive && part->getDataPartStorage().hasActiveTransaction())
    {
        try
        {
            asMutableDeletingPart(part)->getDataPartStorage().commitTransaction();
        }
        catch (...)
        {
            modifyPartState(it_part, DataPartState::PreActive, lock);
            throw;
        }
    }

    /// The caches are keyed by the path of the active part, and a later part with the same name on the
    /// same disk (for example, fetched again after `SYSTEM RESTORE REPLICA`) must not see the entries of
    /// this one. The keys are derived from the root path of the part storage, which `renameToDetached`
    /// changes to the `detached` directory, so the entries must be evicted before the rename: afterwards
    /// the keys no longer match and the entries would stay in the caches. The part is already `Deleting`
    /// here, so even if the rename throws, it is not returned to the working set with its caches cleared.
    asMutableDeletingPart(part)->clearCaches();

    asMutableDeletingPart(part)->renameToDetached(prefix, /*ignore_error=*/ replicated);

    LOG_TEST(log, "forcefullyMovePartToDetachedAndRemoveFromMemory: removing {} from data_parts_indexes", part->getNameWithState());
    data_parts_indexes.erase(it_part);

    /// This path skips `removePartsFinally`, so it owes the reclaim itself.
    dropUniqueKeyBitmaps({part}, lock);
}

bool MergeTreeData::tryRemovePartImmediately(DataPartPtr && part)
{
    DataPartPtr part_to_delete;
    {
        auto lock = lockParts();

        auto part_name_with_state = part->getNameWithState();
        LOG_TRACE(log, "Trying to immediately remove part {}", part_name_with_state);

        if (part->getState() != DataPartState::Temporary)
        {
            auto it = data_parts_by_info.find(part->info);
            if (it == data_parts_by_info.end() || (*it).get() != part.get())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} doesn't exist", part->name);

            part.reset();

            if (!((*it)->getState() == DataPartState::Outdated && isSharedPtrUnique(*it)))
            {
                if ((*it)->getState() != DataPartState::Outdated)
                    LOG_WARNING(log, "Cannot immediately remove part {} because it's not in Outdated state "
                             "usage counter {}", part_name_with_state, it->use_count());

                if (!isSharedPtrUnique(*it))
                    LOG_WARNING(log, "Cannot immediately remove part {} because someone using it right now "
                             "usage counter {}", part_name_with_state, it->use_count());
                return false;
            }

            modifyPartState(it, DataPartState::Deleting, lock);

            part_to_delete = *it;
        }
        else
        {
            part_to_delete = std::move(part);
        }
    }

    try
    {
        asMutableDeletingPart(part_to_delete)->remove();
    }
    catch (...)
    {
        rollbackDeletingParts({part_to_delete});
        throw;
    }

    removePartsFinally({part_to_delete});
    LOG_TRACE(log, "Removed part {}", part_to_delete->name);
    return true;
}


size_t MergeTreeData::getTotalActiveSizeInBytes() const
{
    return total_active_size_bytes.load();
}


size_t MergeTreeData::getTotalActiveSizeInRows() const
{
    return total_active_size_rows.load();
}

size_t MergeTreeData::getTotalUncompressedBytesInPatches() const
{
    return total_uncompressed_bytes_in_patches.load();
}

MergeTreeData::ColumnDefaultnessStatsUnavailableReason
MergeTreeData::getColumnDefaultnessStatsUnavailableReason(ContextPtr query_context) const
{
    /// Storages supporting transactions should return stats from the actual visible snapshot.
    /// If the storage does not support transactions it may return stats from all active parts instead of snapshot
    /// visible to the transaction.
    if (!supportsTransactions() && query_context->getCurrentTransaction())
        return ColumnDefaultnessStatsUnavailableReason::ActiveTransaction;

    /// TODO(unique-key): support defaultness stats.
    if (hasUniqueKey())
        return ColumnDefaultnessStatsUnavailableReason::UniqueKey;

    /// Patch parts apply updates/deletes at read time and don't update the base part's
    /// `serialization.json`, so the recorded `num_defaults` would be stale.
    if (!getPatchPartsVectorForInternalUsage().empty())
        return ColumnDefaultnessStatsUnavailableReason::PatchParts;

    auto mutation_counters = getMutationCounters();

    /// Pending data mutations can change values read on the fly, so the stat can
    /// mismatch the post-mutation default semantics.
    if (mutation_counters.num_data > 0)
        return ColumnDefaultnessStatsUnavailableReason::DataMutations;

    /// Pending alter mutations (e.g. `MODIFY COLUMN` with on-the-fly conversion) leave
    /// `serialization.json` describing source-type defaults while reads return the new
    /// type. The stat would mismatch the post-conversion default semantics.
    if (mutation_counters.num_alter > 0)
        return ColumnDefaultnessStatsUnavailableReason::AlterMutations;

    /// Masking policies rewrite values at read time without touching `serialization.json`,
    /// so the recorded `num_defaults` does not describe what the masked user reads.
    if (hasEnabledMaskingPolicies(query_context))
        return ColumnDefaultnessStatsUnavailableReason::MaskingPolicy;

    return ColumnDefaultnessStatsUnavailableReason::None;
}

bool MergeTreeData::hasEnabledMaskingPolicies(const ContextPtr & query_context) const
{
#if CLICKHOUSE_CLOUD
    return hasEnabledMaskingPolicies(getStorageID(), query_context);
#else
    /// Masking policies only exist in the Cloud build.
    (void)query_context;
    return false;
#endif
}

bool MergeTreeData::hasEnabledMaskingPolicies(const StorageID & storage_id, const ContextPtr & query_context)
{
#if CLICKHOUSE_CLOUD
    if (!storage_id.hasDatabase())
        return false;
    auto masking_policies = query_context->getAccess()->getEnabledMaskingPolicies();
    return masking_policies && masking_policies->hasPolicies(storage_id.getDatabaseName(), storage_id.getTableName());
#else
    (void)storage_id;
    (void)query_context;
    return false;
#endif
}

const char * MergeTreeData::columnDefaultnessStatsUnavailableReasonToString(ColumnDefaultnessStatsUnavailableReason reason)
{
    switch (reason)
    {
        case ColumnDefaultnessStatsUnavailableReason::None: return "available";
        case ColumnDefaultnessStatsUnavailableReason::ActiveTransaction: return "active transaction";
        case ColumnDefaultnessStatsUnavailableReason::PatchParts: return "table has patch parts";
        case ColumnDefaultnessStatsUnavailableReason::DataMutations: return "pending data mutations";
        case ColumnDefaultnessStatsUnavailableReason::AlterMutations: return "pending alter mutations";
        case ColumnDefaultnessStatsUnavailableReason::MaskingPolicy: return "table has a masking policy";
        case ColumnDefaultnessStatsUnavailableReason::UniqueKey: return "table has a unique key";
    }
    UNREACHABLE();
}

std::optional<IStorage::ColumnDefaultnessStats>
MergeTreeData::getColumnDefaultnessStats(const String & column_name, ContextPtr query_context) const
{
    auto unavailable_reason = getColumnDefaultnessStatsUnavailableReason(query_context);
    if (unavailable_reason != ColumnDefaultnessStatsUnavailableReason::None)
    {
        LOG_DEBUG(
            log,
            "No defaultness stats for column {}: {}",
            column_name,
            columnDefaultnessStatsUnavailableReasonToString(unavailable_reason));
        return std::nullopt;
    }

    auto metadata_snapshot = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ false);
    auto column_in_metadata = metadata_snapshot->getColumns().tryGetPhysical(column_name);
    if (!column_in_metadata)
        return std::nullopt;

    ColumnDefaultnessStats aggregate;
    for (const auto & part : getActivePartsForColumnDefaultnessStats(query_context))
    {
        if (part->isEmpty())
            continue;

        /// A metadata-only `MODIFY COLUMN` (e.g. `UInt64` -> `Nullable(UInt64)`) does not rewrite the part,
        /// so its `num_defaults` counts defaults of the old type while reads return the new type.
        if (part->getColumnsDescription().tryGetPhysical(column_name) != column_in_metadata)
        {
            LOG_DEBUG(log, "No defaultness stats for column {}: type in part {} differs from the type in metadata", column_name, part->name);
            return std::nullopt;
        }

        const auto & infos = part->getSerializationInfos();
        auto it = infos.find(column_name);
        if (it == infos.end())
        {
            LOG_DEBUG(log, "No defaultness stats for column {}: not present in serialization info of part {}", column_name, part->name);
            return std::nullopt;
        }

        /// Pre-flag parts have a sampled `num_defaults` that can't be trusted.
        const auto & info_data = it->second->getData();
        if (!info_data.exact_num_defaults)
        {
            LOG_DEBUG(log, "No defaultness stats for column {}: part {} was written without the exact_num_defaults flag", column_name, part->name);
            return std::nullopt;
        }

        aggregate.num_rows += part->rows_count;
        aggregate.num_defaults += info_data.num_defaults;
    }
    return aggregate;
}

MergeTreeData::DataPartsVector
MergeTreeData::getActivePartsForColumnDefaultnessStats(ContextPtr query_context) const
{
    return getVisibleDataPartsVector(query_context);
}

size_t MergeTreeData::getActivePartsCount() const
{
    return total_active_size_parts.load();
}


size_t MergeTreeData::getOutdatedPartsCount() const
{
    return total_outdated_parts_count.load();
}

size_t MergeTreeData::getNumberOfOutdatedPartsWithExpiredRemovalTime() const
{
    size_t res = 0;

    auto time_now = time(nullptr);

    auto parts_lock = readLockParts();
    auto outdated_parts_range = getDataPartsStateRange(DataPartState::Outdated);
    for (const auto & part : outdated_parts_range)
    {
        auto part_remove_time = part->remove_time.load(std::memory_order_relaxed);
        if (part_remove_time <= time_now && time_now - part_remove_time >= (*getSettings())[MergeTreeSetting::old_parts_lifetime].totalSeconds() && isSharedPtrUnique(part))
            ++res;
    }

    return res;
}

std::pair<size_t, size_t> MergeTreeData::getMaxPartsCountAndSizeForPartitionWithState(DataPartState state) const
{
    auto lock = readLockParts();

    size_t cur_parts_count = 0;
    size_t cur_parts_size = 0;
    size_t max_parts_count = 0;
    size_t argmax_parts_size = 0;

    const String * cur_partition_id = nullptr;

    for (const auto & part : getDataPartsStateRange(state))
    {
        if (!cur_partition_id || part->info.getPartitionId() != *cur_partition_id)
        {
            cur_partition_id = &part->info.getPartitionId();
            cur_parts_count = 0;
            cur_parts_size = 0;
        }

        ++cur_parts_count;
        cur_parts_size += part->getBytesOnDisk();

        if (cur_parts_count > max_parts_count)
        {
            max_parts_count = cur_parts_count;
            argmax_parts_size = cur_parts_size;
        }
    }

    return {max_parts_count, argmax_parts_size};
}


std::pair<size_t, size_t> MergeTreeData::getMaxPartsCountAndSizeForPartition() const
{
    return getMaxPartsCountAndSizeForPartitionWithState(DataPartState::Active);
}


void MergeTreeData::delayMergesAfterStartup()
{
    if (merges_can_be_delayed_after_startup)
        startup_time_ns.store(clock_gettime_ns(CLOCK_MONOTONIC), std::memory_order_relaxed);
}


void MergeTreeData::stopDelayingMergesAfterStartup()
{
    if (startup_time_ns.exchange(0, std::memory_order_relaxed))
        background_operations_assignee.trigger();
}


bool MergeTreeData::areMergesDelayedAfterStartup() const
{
    const UInt64 startup_ns = startup_time_ns.load(std::memory_order_relaxed);
    if (!startup_ns)
        return false;

    const auto settings = getSettings();
    if ((clock_gettime_ns(CLOCK_MONOTONIC) - startup_ns) / 1'000'000'000 >= (*settings)[MergeTreeSetting::delay_merges_after_startup_seconds])
        return false;

    /// Do not delay merges once inserts start to be slowed down because of too many parts.
    const UInt64 parts_to_delay_insert = (*settings)[MergeTreeSetting::parts_to_delay_insert];
    return !parts_to_delay_insert || getActivePartsCount() < parts_to_delay_insert
        || getMaxPartsCountAndSizeForPartition().first < parts_to_delay_insert;
}


size_t MergeTreeData::getMaxOutdatedPartsCountForPartition() const
{
    return getMaxPartsCountAndSizeForPartitionWithState(DataPartState::Outdated).first;
}


std::optional<Int64> MergeTreeData::getMinPartDataVersion() const
{
    auto lock = readLockParts();

    std::optional<Int64> result;
    for (const auto & part : getDataPartsStateRange(DataPartState::Active))
    {
        if (!result || *result > part->info.getDataVersion())
            result = part->info.getDataVersion();
    }

    return result;
}


void MergeTreeData::throwIfTableSizeLimitsExceeded() const
{
    const auto settings = getSettings();

    /// Fast path to avoid taking the parts lock when the limits are not set.
    if (!(*settings)[MergeTreeSetting::max_table_size_rows]
        && !(*settings)[MergeTreeSetting::max_table_size_bytes_compressed]
        && !(*settings)[MergeTreeSetting::max_table_size_bytes_uncompressed])
        return;

    auto parts_lock = readLockParts();
    throwIfTableSizeLimitsExceeded(parts_lock, nullptr, {});
}

MergeTreeData::PartsSize MergeTreeData::calculatePartsSize(const DataPartsVector & parts)
{
    PartsSize result;
    for (const auto & part : parts)
    {
        /// Patch parts represent mutations of rows in regular parts, not additional table rows.
        if (!part->info.isPatch())
            result.rows += part->rows_count;

        result.bytes_compressed += part->getBytesOnDisk();
        result.bytes_uncompressed += part->getBytesUncompressedOnDisk();
    }
    return result;
}

MergeTreeData::PartsSize MergeTreeData::calculateTableSizeForLimits(const DataPartsAnyLock &) const
{
    /// Parts in the `PreActive` state have been already accepted into the working set by a concurrent
    /// operation and are about to become active, so they have to be counted as well. Otherwise a batch of
    /// parts precommitted in a single transaction, or a concurrent insert running between
    /// `renameTempPartAndAdd` and `Transaction::commit`, would be invisible to the check and the limits
    /// could be overshot by the whole precommitted batch.
    auto pre_active_range = getDataPartsStateRange(DataPartState::PreActive);
    DataPartsVector pre_active_parts(pre_active_range.begin(), pre_active_range.end());

    /// An active part covered by a `PreActive` part will be removed from the active set when the
    /// corresponding transaction commits, so it should not be counted twice.
    auto is_covered_by_pre_active = [&](const MergeTreePartInfo & info)
    {
        return std::any_of(pre_active_parts.begin(), pre_active_parts.end(),
            [&](const DataPartPtr & pre_active) { return pre_active->info.contains(info); });
    };

    PartsSize result;

    for (const auto & part : pre_active_parts)
    {
        if (!part->info.isPatch())
            result.rows += part->rows_count;
    }

    for (const auto & part : getDataPartsStateRange(DataPartState::Active))
    {
        if (!part->info.isPatch() && !is_covered_by_pre_active(part->info))
            result.rows += part->rows_count;
    }

    /// Inactive (outdated) parts are counted as well because the purpose of the limits is to restrict disk usage.
    /// They are removed in the background, so the total size can decrease over time. Parts in the `Deleting`
    /// state are counted for the same reason: `clearOldPartsFromFilesystem` moves a part to `Deleting` before
    /// its files are removed from the disk, and only `removePartsFinally` erases it from `data_parts_indexes`
    /// afterwards, so until then its bytes still occupy the disk.
    ///
    /// The limits apply to the set of data parts of the table, which is not exactly the same as the instantaneous
    /// number of bytes occupied on the disks. In-flight copies of data are not counted: a temporary part being
    /// written by an insert or a merge, and the old copy of a part that has been moved to another disk or volume,
    /// which is put into the `DeleteOnDestroy` state and is deleted as soon as the last reader releases it.
    /// Such copies cannot be counted here in any case: `swapActivePart` and `MergeTreePartsMover` erase the old
    /// part from `data_parts_indexes` in the same operation that assigns the `DeleteOnDestroy` state to it, so
    /// no part in that state is ever reachable through `getDataPartsStateRange`. This is not a hole in the
    /// accounting: the moved part itself is still counted through its new copy, and the extra space is bounded
    /// by the size of the data being moved or merged and is released without any user action.
    for (auto state : {DataPartState::PreActive, DataPartState::Active, DataPartState::Outdated, DataPartState::Deleting})
    {
        for (const auto & part : getDataPartsStateRange(state))
        {
            result.bytes_compressed += part->getBytesOnDisk();
            result.bytes_uncompressed += part->getBytesUncompressedOnDisk();
        }
    }

    return result;
}

void MergeTreeData::throwIfTableSizeLimitsExceeded(
    const DataPartsAnyLock & parts_lock,
    const IMergeTreeDataPart * added_part,
    const DataPartsVector & covered_parts) const
{
    const auto settings = getSettings();

    const UInt64 max_rows = (*settings)[MergeTreeSetting::max_table_size_rows];
    const UInt64 max_bytes_compressed = (*settings)[MergeTreeSetting::max_table_size_bytes_compressed];
    const UInt64 max_bytes_uncompressed = (*settings)[MergeTreeSetting::max_table_size_bytes_uncompressed];

    if (!max_rows && !max_bytes_compressed && !max_bytes_uncompressed)
        return;

    const PartsSize current = calculateTableSizeForLimits(parts_lock);
    const PartsSize covered = calculatePartsSize(covered_parts);

    if (max_rows)
    {
        /// The parts covered by the operation are removed from the active set when it commits,
        /// so they are not part of the table size any more.
        const UInt64 total_rows = current.rows - std::min(current.rows, covered.rows);

        /// An operation that replaces the covered parts with a part that has no more rows than they
        /// had is always allowed, so that a table that has already crossed the limit can be brought
        /// back under it by a merge or mutation, and not only by dropping whole parts - the same
        /// carve-out the byte limits below have. Without it no partial merge of an over-limit table
        /// can ever commit, so the table cannot be compacted at all and its part count grows until
        /// inserts start failing with `parts_to_throw_insert`.
        /// A patch part represents a mutation of rows in a regular part rather than additional table
        /// rows, so it never grows the row count.
        const UInt64 added_rows = added_part && !added_part->info.isPatch() ? added_part->rows_count : 0;
        const bool is_shrinking_rows = added_part && added_rows <= covered.rows;

        if (total_rows > max_rows && !is_shrinking_rows)
            throw Exception(ErrorCodes::TABLE_SIZE_LIMIT_EXCEEDED,
                "Table size limit exceeded: the total number of rows in active data parts of table {} is {}, "
                "which exceeds the 'max_table_size_rows' setting value ({})",
                getLogName(), total_rows, max_rows);
    }

    if (max_bytes_compressed || max_bytes_uncompressed)
    {
        /// An operation that replaces the covered parts with a not larger part is always allowed, so that a
        /// table that has already crossed a limit can be brought back under it by a size-reducing merge or
        /// mutation, and not only by dropping whole parts. Note that the covered parts are not subtracted
        /// from the total: they only become inactive and still occupy the disk until they are removed in
        /// the background.
        const bool is_shrinking_compressed = added_part && added_part->getBytesOnDisk() <= covered.bytes_compressed;
        const bool is_shrinking_uncompressed = added_part && added_part->getBytesUncompressedOnDisk() <= covered.bytes_uncompressed;

        if (max_bytes_compressed && current.bytes_compressed > max_bytes_compressed && !is_shrinking_compressed)
            throw Exception(ErrorCodes::TABLE_SIZE_LIMIT_EXCEEDED,
                "Table size limit exceeded: the total size of compressed data in active and inactive parts of table {} is {}, "
                "which exceeds the 'max_table_size_bytes_compressed' setting value ({}). "
                "Note: inactive parts are removed in the background, so the total size can decrease over time",
                getLogName(), ReadableSize(current.bytes_compressed), ReadableSize(max_bytes_compressed));

        if (max_bytes_uncompressed && current.bytes_uncompressed > max_bytes_uncompressed && !is_shrinking_uncompressed)
            throw Exception(ErrorCodes::TABLE_SIZE_LIMIT_EXCEEDED,
                "Table size limit exceeded: the total size of uncompressed data in active and inactive parts of table {} is {}, "
                "which exceeds the 'max_table_size_bytes_uncompressed' setting value ({}). "
                "Note: inactive parts are removed in the background, so the total size can decrease over time",
                getLogName(), ReadableSize(current.bytes_uncompressed), ReadableSize(max_bytes_uncompressed));
    }
}

void MergeTreeData::throwIfTableSizeLimitsExceededForReplacement(
    const DataPartsLock & parts_lock,
    const MutableDataPartsVector & added_parts,
    const std::optional<MergeTreePartInfo> & drop_range) const
{
    const auto settings = getSettings();

    const UInt64 max_rows = (*settings)[MergeTreeSetting::max_table_size_rows];
    const UInt64 max_bytes_compressed = (*settings)[MergeTreeSetting::max_table_size_bytes_compressed];
    const UInt64 max_bytes_uncompressed = (*settings)[MergeTreeSetting::max_table_size_bytes_uncompressed];

    if (!max_rows && !max_bytes_compressed && !max_bytes_uncompressed)
        return;

    /// The parts that the operation is going to remove after committing the new ones.
    DataPartsVector replaced_parts;
    if (drop_range)
        replaced_parts = getPartHierarchy(*drop_range, DataPartState::Active, parts_lock).covered_parts;

    const PartsSize current = calculateTableSizeForLimits(parts_lock);
    const PartsSize replaced = calculatePartsSize(replaced_parts);
    const PartsSize added = calculatePartsSize(DataPartsVector(added_parts.begin(), added_parts.end()));

    /// Unlike a single insert, whose parts are checked one by one against the current table size, the whole
    /// batch is known in advance here, so it is accounted at once and the operation is rejected as a whole
    /// instead of being interrupted in the middle. An operation that does not increase the table size is
    /// always allowed, so that an already over-limit table can be brought back under the limit.

    if (max_rows)
    {
        /// The replaced parts are removed from the active set when the operation completes.
        const UInt64 total_rows = current.rows - std::min(current.rows, replaced.rows) + added.rows;

        if (total_rows > max_rows && added.rows > replaced.rows)
            throw Exception(ErrorCodes::TABLE_SIZE_LIMIT_EXCEEDED,
                "Table size limit exceeded: the operation would make the total number of rows in active data parts "
                "of table {} equal to {}, which exceeds the 'max_table_size_rows' setting value ({})",
                getLogName(), total_rows, max_rows);
    }

    /// The replaced parts are not subtracted from the number of bytes: they only become inactive and still
    /// occupy the disk until they are removed in the background.

    if (max_bytes_compressed && current.bytes_compressed + added.bytes_compressed > max_bytes_compressed
        && added.bytes_compressed > replaced.bytes_compressed)
    {
        throw Exception(ErrorCodes::TABLE_SIZE_LIMIT_EXCEEDED,
            "Table size limit exceeded: the operation would make the total size of compressed data in active and "
            "inactive parts of table {} equal to {}, which exceeds the 'max_table_size_bytes_compressed' setting "
            "value ({}). Note: inactive parts are removed in the background, so the total size can decrease over time",
            getLogName(), ReadableSize(current.bytes_compressed + added.bytes_compressed), ReadableSize(max_bytes_compressed));
    }

    if (max_bytes_uncompressed && current.bytes_uncompressed + added.bytes_uncompressed > max_bytes_uncompressed
        && added.bytes_uncompressed > replaced.bytes_uncompressed)
    {
        throw Exception(ErrorCodes::TABLE_SIZE_LIMIT_EXCEEDED,
            "Table size limit exceeded: the operation would make the total size of uncompressed data in active and "
            "inactive parts of table {} equal to {}, which exceeds the 'max_table_size_bytes_uncompressed' setting "
            "value ({}). Note: inactive parts are removed in the background, so the total size can decrease over time",
            getLogName(), ReadableSize(current.bytes_uncompressed + added.bytes_uncompressed), ReadableSize(max_bytes_uncompressed));
    }
}

void MergeTreeData::throwIfTemporaryTableSizeLimitsExceededForReplacement(
    const ContextPtr & query_context,
    const DataPartsLock & parts_lock,
    const MutableDataPartsVector & added_parts,
    const std::optional<MergeTreePartInfo> & drop_range) const
{
    /// Only `CREATE TEMPORARY TABLE` creates `MergeTree` tables in the temporary database.
    if (getStorageID().database_name != DatabaseCatalog::TEMPORARY_DATABASE)
        return;

    const auto & settings = query_context->getSettingsRef();
    const UInt64 max_bytes_compressed = settings[Setting::max_temporary_table_size_bytes_compressed];
    const UInt64 max_bytes_uncompressed = settings[Setting::max_temporary_table_size_bytes_uncompressed];

    if (!max_bytes_compressed && !max_bytes_uncompressed)
        return;

    /// The limits are accounted in the same way as `total_bytes` and `total_bytes_uncompressed` in `system.tables`,
    /// that is, by the active regular parts, which the parts covered by 'drop_range' stop being after the operation.
    auto active_range = getDataPartsStateRange(DataPartState::Active, MergeTreePartInfo::Kind::Regular);
    const PartsSize current = calculatePartsSize(DataPartsVector(active_range.begin(), active_range.end()));

    DataPartsVector replaced_parts;
    if (drop_range)
        replaced_parts = getPartHierarchy(*drop_range, DataPartState::Active, parts_lock).covered_parts;

    const PartsSize replaced = calculatePartsSize(replaced_parts);
    const PartsSize added = calculatePartsSize(DataPartsVector(added_parts.begin(), added_parts.end()));

    /// An operation that does not increase the size is always allowed, as for the 'max_table_size_*' limits.
    const UInt64 total_bytes_compressed = current.bytes_compressed - std::min(current.bytes_compressed, replaced.bytes_compressed) + added.bytes_compressed;
    if (max_bytes_compressed && total_bytes_compressed > max_bytes_compressed && added.bytes_compressed > replaced.bytes_compressed)
        throw Exception(ErrorCodes::TOO_MANY_BYTES,
            "The temporary table would take {} of compressed data, the maximum is {} (the `max_temporary_table_size_bytes_compressed` setting)",
            ReadableSize(total_bytes_compressed), ReadableSize(max_bytes_compressed));

    const UInt64 total_bytes_uncompressed = current.bytes_uncompressed - std::min(current.bytes_uncompressed, replaced.bytes_uncompressed) + added.bytes_uncompressed;
    if (max_bytes_uncompressed && total_bytes_uncompressed > max_bytes_uncompressed && added.bytes_uncompressed > replaced.bytes_uncompressed)
        throw Exception(ErrorCodes::TOO_MANY_BYTES,
            "The temporary table would take {} of uncompressed data, the maximum is {} (the `max_temporary_table_size_bytes_uncompressed` setting)",
            ReadableSize(total_bytes_uncompressed), ReadableSize(max_bytes_uncompressed));
}

namespace
{

/// Waits `delay_milliseconds`, less if `until` is set or the server is shutting down, and returns the milliseconds waited.
UInt64 waitForDelay(Poco::Event * until, UInt64 delay_milliseconds, const ContextPtr & context)
{
    UInt64 waited_ms = 0;
    while (waited_ms < delay_milliseconds && !context->isShutdownCalled())
    {
        const UInt64 step_ms = std::min<UInt64>(100, delay_milliseconds - waited_ms);
        if (until)
        {
            if (until->tryWait(toPocoMilliseconds(step_ms)))
                break;
        }
        else
            std::this_thread::sleep_for(std::chrono::milliseconds(step_ms));
        waited_ms += step_ms;
    }
    return waited_ms;
}

}

void MergeTreeData::delayInsertOrThrowIfNeeded(Poco::Event * until, const ContextPtr & query_context, bool allow_throw, bool allow_delay) const
{
    const auto settings = getSettings();
    const auto & query_settings = query_context->getSettingsRef();
    const size_t parts_count_in_total = getActivePartsCount();

    if (allow_throw)
        throwIfTableSizeLimitsExceeded();

    const auto active_parts_to_delay_insert = query_settings[Setting::parts_to_delay_insert] ? query_settings[Setting::parts_to_delay_insert] : (*settings)[MergeTreeSetting::parts_to_delay_insert];
    const auto active_parts_to_throw_insert = query_settings[Setting::parts_to_throw_insert] ? query_settings[Setting::parts_to_throw_insert] : (*settings)[MergeTreeSetting::parts_to_throw_insert];
    const auto dead_blobs_to_delay_insert = query_settings[Setting::dead_blobs_to_delay_insert] ? query_settings[Setting::dead_blobs_to_delay_insert] : (*settings)[MergeTreeSetting::dead_blobs_to_delay_insert];
    const auto dead_blobs_to_throw_insert = query_settings[Setting::dead_blobs_to_throw_insert] ? query_settings[Setting::dead_blobs_to_throw_insert] : (*settings)[MergeTreeSetting::dead_blobs_to_throw_insert];

    /// Check if we have too many parts in total
    if (allow_throw && parts_count_in_total >= (*settings)[MergeTreeSetting::max_parts_in_total])
    {
        ProfileEvents::increment(ProfileEvents::RejectedInserts);
        throw Exception(
            ErrorCodes::TOO_MANY_PARTS,
            "Too many parts ({}) in all partitions in total in table '{}'. This indicates wrong choice of partition key. The threshold can be modified "
            "with 'max_parts_in_total' setting in <merge_tree> element in config.xml or with per-table setting.",
            parts_count_in_total, getLogName());
    }

    size_t outdated_parts_over_threshold = 0;
    {
        size_t outdated_parts_count_in_partition = 0;
        if ((*settings)[MergeTreeSetting::inactive_parts_to_throw_insert] > 0 || (*settings)[MergeTreeSetting::inactive_parts_to_delay_insert] > 0)
            outdated_parts_count_in_partition = getMaxOutdatedPartsCountForPartition();

        if (allow_throw && (*settings)[MergeTreeSetting::inactive_parts_to_throw_insert] > 0 && outdated_parts_count_in_partition >= (*settings)[MergeTreeSetting::inactive_parts_to_throw_insert])
        {
            ProfileEvents::increment(ProfileEvents::RejectedInserts);
            throw Exception(
                ErrorCodes::TOO_MANY_PARTS,
                "Too many inactive parts ({}) in table '{}'. Parts cleaning are processing significantly slower than inserts",
                outdated_parts_count_in_partition, getLogName());
        }
        if ((*settings)[MergeTreeSetting::inactive_parts_to_delay_insert] > 0 && outdated_parts_count_in_partition >= (*settings)[MergeTreeSetting::inactive_parts_to_delay_insert])
            outdated_parts_over_threshold = outdated_parts_count_in_partition - (*settings)[MergeTreeSetting::inactive_parts_to_delay_insert] + 1;
    }

    size_t dead_blobs_count = 0;
    size_t dead_blobs_over_threshold = 0;
    {
        if (dead_blobs_to_throw_insert > 0 || dead_blobs_to_delay_insert > 0)
        {
            for (auto disk : getDisks())
            {
                if (auto delegate_disk = disk->getDelegateDiskIfExists())
                    disk = delegate_disk;

                for (auto object_storage_disk = std::dynamic_pointer_cast<const DiskObjectStorage>(disk); object_storage_disk; object_storage_disk = object_storage_disk->getWrappedDisk())
                    dead_blobs_count += object_storage_disk->getDeadBlobsQueueEstimate();
            }
        }

        if (allow_throw && dead_blobs_to_throw_insert > 0 && dead_blobs_count >= dead_blobs_to_throw_insert)
        {
            ProfileEvents::increment(ProfileEvents::RejectedInserts);
            throw Exception(
                ErrorCodes::TOO_MANY_PARTS,
                "Too many dead blobs in queue ({}) on disks of table '{}'. Blobs cleanup is processing significantly slower than inserts",
                dead_blobs_count, getLogName());
        }
        if (dead_blobs_to_delay_insert > 0 && dead_blobs_count >= dead_blobs_to_delay_insert)
            dead_blobs_over_threshold = dead_blobs_count - dead_blobs_to_delay_insert + 1;
    }

    size_t parts_count_in_partition = 0;
    size_t size_of_partition = 0;
    {
        /// Smallest threshold that could trigger a throw or delay.
        /// A zero parts_to_throw_insert means "throw on any part", so treat it as 1 to never skip.
        UInt64 min_enabled_threshold = active_parts_to_throw_insert > 0 ? active_parts_to_throw_insert : 1;
        if (active_parts_to_delay_insert > 0)
            min_enabled_threshold = std::min(min_enabled_threshold, static_cast<UInt64>(active_parts_to_delay_insert));

        /// If total number of parts is less than minimal threshold, avoid iterating over parts under lock
        if (parts_count_in_total >= min_enabled_threshold)
            std::tie(parts_count_in_partition, size_of_partition) = getMaxPartsCountAndSizeForPartition();
    }
    size_t average_part_size = parts_count_in_partition ? size_of_partition / parts_count_in_partition : 0;
    size_t active_parts_over_threshold = 0;

    {
        bool parts_are_large_enough_in_average
            = (*settings)[MergeTreeSetting::max_avg_part_size_for_too_many_parts] && average_part_size > (*settings)[MergeTreeSetting::max_avg_part_size_for_too_many_parts];

        if (allow_throw && parts_count_in_partition >= active_parts_to_throw_insert && !parts_are_large_enough_in_average)
        {
            ProfileEvents::increment(ProfileEvents::RejectedInserts);
            throw Exception(
                ErrorCodes::TOO_MANY_PARTS,
                "Too many parts ({} with average size of {}) in table '{}'. Merges are processing significantly slower than inserts",
                parts_count_in_partition,
                ReadableSize(average_part_size),
                getLogName());
        }
        if (active_parts_to_delay_insert > 0 && parts_count_in_partition >= active_parts_to_delay_insert
            && !parts_are_large_enough_in_average)
            /// if parts_count == parts_to_delay_insert -> we're 1 part over threshold
            active_parts_over_threshold = parts_count_in_partition - active_parts_to_delay_insert + 1;
    }

    /// no need for delay
    if (!allow_delay || (!active_parts_over_threshold && !outdated_parts_over_threshold && !dead_blobs_over_threshold))
        return;

    UInt64 delay_milliseconds = 0;
    {
        size_t parts_over_threshold = 0;
        size_t allowed_parts_over_threshold = 1;
        const bool use_active_parts_threshold = (active_parts_over_threshold >= outdated_parts_over_threshold);
        if (active_parts_over_threshold || outdated_parts_over_threshold)
        {
            if (use_active_parts_threshold)
            {
                parts_over_threshold = active_parts_over_threshold;
                allowed_parts_over_threshold = active_parts_over_threshold; /// if throw threshold is not above delay threshold, will use max delay
                if (active_parts_to_throw_insert > active_parts_to_delay_insert)
                    allowed_parts_over_threshold = active_parts_to_throw_insert - active_parts_to_delay_insert;
            }
            else
            {
                parts_over_threshold = outdated_parts_over_threshold;
                allowed_parts_over_threshold = outdated_parts_over_threshold; /// if throw threshold is not above delay threshold, will use max delay
                if ((*settings)[MergeTreeSetting::inactive_parts_to_throw_insert] > (*settings)[MergeTreeSetting::inactive_parts_to_delay_insert])
                    allowed_parts_over_threshold = (*settings)[MergeTreeSetting::inactive_parts_to_throw_insert] - (*settings)[MergeTreeSetting::inactive_parts_to_delay_insert];
            }
        }

        size_t allowed_dead_blobs_over_threshold = 1;
        if (dead_blobs_over_threshold)
        {
            allowed_dead_blobs_over_threshold = dead_blobs_over_threshold; /// if throw threshold is not set, will use max delay
            if (dead_blobs_to_throw_insert > dead_blobs_to_delay_insert)
                allowed_dead_blobs_over_threshold = dead_blobs_to_throw_insert - dead_blobs_to_delay_insert;
        }

        const UInt64 max_delay_milliseconds = ((*settings)[MergeTreeSetting::max_delay_to_insert] > 0 ? (*settings)[MergeTreeSetting::max_delay_to_insert] * 1000 : 1000);
        if (parts_over_threshold >= allowed_parts_over_threshold || dead_blobs_over_threshold >= allowed_dead_blobs_over_threshold)
        {
            delay_milliseconds = max_delay_milliseconds;
        }
        else
        {
            double delay_factor = std::max(
                static_cast<double>(parts_over_threshold) / static_cast<double>(allowed_parts_over_threshold),
                static_cast<double>(dead_blobs_over_threshold) / static_cast<double>(allowed_dead_blobs_over_threshold)
            );
            const UInt64 min_delay_milliseconds = (*settings)[MergeTreeSetting::min_delay_to_insert_ms];
            delay_milliseconds = std::max(min_delay_milliseconds, static_cast<UInt64>(static_cast<double>(max_delay_milliseconds) * delay_factor));
        }
    }

    ProfileEvents::increment(ProfileEvents::DelayedInserts);

    CurrentMetrics::Increment metric_increment(CurrentMetrics::DelayedInserts);

    LOG_INFO(log, "Delaying inserting block by {} ms. because there are {} parts with average size {} and {} dead blobs in queue",
        delay_milliseconds, parts_count_in_partition, ReadableSize(average_part_size), dead_blobs_count);

    ProfileEvents::increment(ProfileEvents::DelayedInsertsMilliseconds, waitForDelay(until, delay_milliseconds, getContext()));
}

void MergeTreeData::delayMutationOrThrowIfNeeded(Poco::Event * until, const ContextPtr & query_context) const
{
    const auto settings = getSettings();
    const auto & query_settings = query_context->getSettingsRef();

    size_t num_mutations_to_delay = query_settings[Setting::number_of_mutations_to_delay] ? query_settings[Setting::number_of_mutations_to_delay]
                                                                                 : (*settings)[MergeTreeSetting::number_of_mutations_to_delay];

    size_t num_mutations_to_throw = query_settings[Setting::number_of_mutations_to_throw] ? query_settings[Setting::number_of_mutations_to_throw]
                                                                                 : (*settings)[MergeTreeSetting::number_of_mutations_to_throw];

    if (!num_mutations_to_delay && !num_mutations_to_throw)
        return;

    size_t num_unfinished_mutations = getUnfinishedMutationCommands().size();
    if (num_mutations_to_throw && num_unfinished_mutations >= num_mutations_to_throw)
    {
        ProfileEvents::increment(ProfileEvents::RejectedMutations);
        throw Exception(ErrorCodes::TOO_MANY_MUTATIONS,
            "Too many unfinished mutations ({}) in table {}",
            num_unfinished_mutations, getLogName());
    }

    if (num_mutations_to_delay && num_unfinished_mutations >= num_mutations_to_delay)
    {
        if (!num_mutations_to_throw)
            num_mutations_to_throw = num_mutations_to_delay * 2;

        size_t mutations_over_threshold = num_unfinished_mutations - num_mutations_to_delay;
        size_t allowed_mutations_over_threshold = num_mutations_to_throw - num_mutations_to_delay;

        double delay_factor = std::min(static_cast<double>(mutations_over_threshold) / static_cast<double>(allowed_mutations_over_threshold), 1.0);
        size_t delay_milliseconds = static_cast<size_t>(interpolateLinear(static_cast<double>((*settings)[MergeTreeSetting::min_delay_to_mutate_ms]), static_cast<double>((*settings)[MergeTreeSetting::max_delay_to_mutate_ms]), delay_factor));

        ProfileEvents::increment(ProfileEvents::DelayedMutations);

        ProfileEvents::increment(ProfileEvents::DelayedMutationsMilliseconds, waitForDelay(until, delay_milliseconds, getContext()));
    }
}

void MergeTreeData::throwLightweightUpdateIfNeeded(UInt64 added_uncompressed_bytes) const
{
    size_t max_uncompressed_bytes_in_patches = (*getSettings())[MergeTreeSetting::max_uncompressed_bytes_in_patches];
    if (max_uncompressed_bytes_in_patches == 0)
        return;

    size_t new_bytes_in_patches = getTotalUncompressedBytesInPatches() + added_uncompressed_bytes;
    if (new_bytes_in_patches >= max_uncompressed_bytes_in_patches)
    {
        ProfileEvents::increment(ProfileEvents::RejectedLightweightUpdates);

        throw Exception(ErrorCodes::TOO_LARGE_LIGHTWEIGHT_UPDATES,
            "Too many uncompressed bytes in patch parts: {} (max: {})."
            " Lightweight updates have rewritten too much data, which can lead to a significant slowdown of SELECT queries."
            " The threshold can be modified with 'max_uncompressed_bytes_in_patches' setting in <merge_tree> element in config.xml or with per-table setting."
            " Also you can materialize current patches by 'ALTER TABLE ... APPLY PATCHES' mutation or consider using an 'ALTER TABLE ... UPDATE' mutation for updating the data",
            formatReadableSizeWithBinarySuffix(new_bytes_in_patches),
            formatReadableSizeWithBinarySuffix(max_uncompressed_bytes_in_patches));
    }
}

MergeTreeData::DataPartPtr MergeTreeData::getActiveContainingPart(
    const MergeTreePartInfo & part_info, MergeTreeData::DataPartState state, const DataPartsAnyLock & /*lock*/) const
{
    auto current_state_parts_range = getDataPartsStateRange(state);

    /// The part can be covered only by the previous or the next one in data_parts.
    auto it = data_parts_by_state_and_info.lower_bound(DataPartStateAndInfo{state, part_info});

    if (it != current_state_parts_range.end())
    {
        if ((*it)->info == part_info)
            return *it;
        if ((*it)->info.contains(part_info))
            return *it;
    }

    if (it != current_state_parts_range.begin())
    {
        --it;
        if ((*it)->info.contains(part_info))
            return *it;
    }

    return nullptr;
}


void MergeTreeData::swapActivePart(MergeTreeData::DataPartPtr part_copy, DataPartsLock & lock)
{
    for (auto original_active_part : getDataPartsStateRange(DataPartState::Active)) // NOLINT (copy is intended)
    {
        if (part_copy->name == original_active_part->name)
        {
            auto active_part_it = data_parts_by_info.find(original_active_part->info);
            if (active_part_it == data_parts_by_info.end())
                throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "Cannot swap part '{}', no such active part.", part_copy->name);

            /// We do not check allow_remote_fs_zero_copy_replication here because data may be shared
            /// when allow_remote_fs_zero_copy_replication turned on and off again
            original_active_part->force_keep_shared_data = false;

            if (original_active_part->getDataPartStorage().supportZeroCopyReplication() &&
                part_copy->getDataPartStorage().supportZeroCopyReplication() &&
                original_active_part->getDataPartStorage().getUniqueId() == part_copy->getDataPartStorage().getUniqueId())
            {
                /// May be when several volumes use the same S3/HDFS storage
                original_active_part->force_keep_shared_data = true;
            }

            modifyPartState(original_active_part, DataPartState::DeleteOnDestroy, lock);
            LOG_TEST(log, "swapActivePart: removing {} from data_parts_indexes", (*active_part_it)->getNameWithState());
            data_parts_indexes.erase(active_part_it);

            LOG_TEST(log, "swapActivePart: inserting {} into data_parts_indexes", part_copy->getNameWithState());
            auto part_it = data_parts_indexes.insert(part_copy).first;
            modifyPartState(part_it, DataPartState::Active, lock);

            ssize_t diff_bytes = part_copy->getBytesOnDisk() - original_active_part->getBytesOnDisk();
            ssize_t diff_rows = part_copy->rows_count - original_active_part->rows_count;
            increaseDataVolume(diff_bytes, diff_rows, /* parts= */ 0);

            return;
        }
    }
    throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "Cannot swap part '{}', no such active part.", part_copy->name);
}


MergeTreeData::DataPartPtr MergeTreeData::getActiveContainingPart(const MergeTreePartInfo & part_info) const
{
    auto lock = readLockParts();
    return getActiveContainingPart(part_info, DataPartState::Active, lock);
}

MergeTreeData::DataPartPtr MergeTreeData::getActiveContainingPart(const String & part_name) const
{
    auto part_info = MergeTreePartInfo::fromPartName(part_name, format_version);
    return getActiveContainingPart(part_info);
}

MergeTreeData::DataPartPtr MergeTreeData::getActiveContainingPart(const String & part_name, const DataPartsAnyLock & lock) const
{
    auto part_info = MergeTreePartInfo::fromPartName(part_name, format_version);
    return getActiveContainingPart(part_info, DataPartState::Active, lock);
}

MergeTreeData::DataPartsVector MergeTreeData::getVisibleDataPartsVectorInPartition(ContextPtr local_context, const String & partition_id) const
{
    auto lock = readLockParts();
    return getVisibleDataPartsVectorInPartition(local_context->getCurrentTransaction().get(), partition_id, lock);
}

MergeTreeData::DataPartsVector MergeTreeData::getVisibleDataPartsVectorInPartition(
    ContextPtr local_context, const String & partition_id, const DataPartsAnyLock & lock) const
{
    return getVisibleDataPartsVectorInPartition(local_context->getCurrentTransaction().get(), partition_id, lock);
}

MergeTreeData::DataPartsVector MergeTreeData::getVisibleDataPartsVectorInPartition(
    MergeTreeTransaction * txn, const String & partition_id, const DataPartsAnyLock & lock) const
{
    if (txn)
    {
        DataPartStateAndPartitionID active_parts{MergeTreeDataPartState::Active, partition_id};
        DataPartStateAndPartitionID outdated_parts{MergeTreeDataPartState::Outdated, partition_id};
        DataPartsVector res;
        /// Sorted by part info, like the non-transactional result.
        std::merge(
            data_parts_by_state_and_info.lower_bound(active_parts), data_parts_by_state_and_info.upper_bound(active_parts),
            data_parts_by_state_and_info.lower_bound(outdated_parts), data_parts_by_state_and_info.upper_bound(outdated_parts),
            std::back_inserter(res), LessDataPart());
        filterVisibleDataParts(res, txn->getSnapshot(), txn->tid);
        return res;
    }

    return getDataPartsVectorInPartitionForInternalUsage(MergeTreeDataPartState::Active, partition_id, lock);
}

MergeTreeData::DataPartsVector MergeTreeData::getDataPartsVectorInPartitionForInternalUsage(const DataPartStates & affordable_states, const String & partition_id, const DataPartsAnyLock & /* lock */) const
{
    DataPartsVector res;
    for (const auto & state : affordable_states)
    {
        DataPartStateAndPartitionID state_with_partition{state, partition_id};
        res.insert(res.end(), data_parts_by_state_and_info.lower_bound(state_with_partition), data_parts_by_state_and_info.upper_bound(state_with_partition));
    }
    return res;
}

MergeTreeData::DataPartsVector MergeTreeData::getDataPartsVectorInPartitionForInternalUsage(
    const MergeTreeData::DataPartState & state, const String & partition_id, const DataPartsAnyLock & /* lock */) const
{
    DataPartStateAndPartitionID state_with_partition{state, partition_id};

    return DataPartsVector(
        data_parts_by_state_and_info.lower_bound(state_with_partition),
        data_parts_by_state_and_info.upper_bound(state_with_partition));
}

MergeTreeData::DataPartsVector MergeTreeData::getDataPartsVectorInPartitionForInternalUsage(
    const MergeTreeData::DataPartState & state, const String & partition_id) const
{
    auto lock = readLockParts();
    return getDataPartsVectorInPartitionForInternalUsage(state, partition_id, lock);
}

MergeTreeData::DataPartsVector MergeTreeData::getVisibleDataPartsVectorInPartitions(ContextPtr local_context, const std::unordered_set<String> & partition_ids) const
{
    auto txn = local_context->getCurrentTransaction();
    DataPartsVector res;
    {
        auto lock = readLockParts();
        for (const auto & partition_id : partition_ids)
        {
            DataPartStateAndPartitionID active_parts{MergeTreeDataPartState::Active, partition_id};
            insertAtEnd(
                res,
                DataPartsVector(
                    data_parts_by_state_and_info.lower_bound(active_parts),
                    data_parts_by_state_and_info.upper_bound(active_parts)));

            if (txn)
            {
                DataPartStateAndPartitionID outdated_parts{MergeTreeDataPartState::Outdated, partition_id};

                insertAtEnd(
                    res,
                    DataPartsVector(
                        data_parts_by_state_and_info.lower_bound(outdated_parts),
                        data_parts_by_state_and_info.upper_bound(outdated_parts)));
            }
        }
    }

    if (txn)
        filterVisibleDataParts(res, txn->getSnapshot(), txn->tid);

    return res;
}

MergeTreeData::DataPartPtr MergeTreeData::getPartIfExists(const MergeTreePartInfo & part_info, const MergeTreeData::DataPartStates & valid_states) const
{
    auto lock = readLockParts();
    return getPartIfExistsUnlocked(part_info, valid_states, lock);
}

MergeTreeData::DataPartPtr MergeTreeData::getPartIfExists(const String & part_name, const MergeTreeData::DataPartStates & valid_states) const
{
    auto lock = readLockParts();
    return getPartIfExistsUnlocked(part_name, valid_states, lock);
}

MergeTreeData::DataPartPtr MergeTreeData::getPartIfExistsUnlocked(const String & part_name, const DataPartStates & valid_states, const DataPartsAnyLock & acquired_lock) const
{
    return getPartIfExistsUnlocked(MergeTreePartInfo::fromPartName(part_name, format_version), valid_states, acquired_lock);
}

MergeTreeData::DataPartPtr MergeTreeData::getPartIfExistsUnlocked(const MergeTreePartInfo & part_info, const DataPartStates & valid_states, const DataPartsAnyLock & /* acquired_lock */) const
{
    auto it = data_parts_by_info.find(part_info);
    if (it == data_parts_by_info.end())
        return nullptr;

    for (auto state : valid_states)
        if ((*it)->getState() == state)
            return *it;

    return nullptr;
}

bool MergeTreeData::hasPartInAnyState(const String & part_name) const
{
    auto lock = readLockParts();
    auto it = data_parts_by_info.find(MergeTreePartInfo::fromPartName(part_name, format_version));
    return it != data_parts_by_info.end();
}

bool MergeTreeData::checkPartCanBeRemoved(const MergeTreePartInfo & part_info)
{
    auto lock = readLockParts();
    auto it = data_parts_by_info.find(part_info);
    /// We don't even know about this part
    if (it == data_parts_by_info.end())
        return true;

    const MergeTreeData::DataPartPtr & data_part_ptr = *it;
    /// Part active don't remove
    if (data_part_ptr->getState() == MergeTreeDataPartState::Active || data_part_ptr->getState() == MergeTreeDataPartState::PreActive)
        return false;
    /// Nobody holding this part
    return isSharedPtrUnique(data_part_ptr);
}

bool MergeTreeData::checkPartCanBeRemoved(const String & part_name)
{
    return checkPartCanBeRemoved(MergeTreePartInfo::fromPartName(part_name, format_version));
}

void MergeTreeData::loadPartAndFixMetadataImpl(MergeTreeData::MutableDataPartPtr part, ContextPtr /* local_context */) const
{
    /// Do not overwrite metadata version from the table:
    /// the part may have been detached before schema changes (e.g. RENAME COLUMN),
    /// and its metadata_version should reflect which schema changes have actually been applied
    /// to the part's data. Overwriting it would make the mutation/rename system think
    /// the part is already up-to-date when it's not.
    /// If the part has no metadata_version.txt (very old parts), the fallback in
    /// loadColumnsChecksumsIndexes will use the table's current version with a special flag.

    IMergeTreeDataPart::writeInvalidatedSystemColumnsFile(*part->getDataPartStoragePtr(), "", IMergeTreeDataPart::getSystemColumnsToInvalidate(part->info), getContext()->getWriteSettings());
    part->loadColumnsChecksumsIndexes(false, true);
    part->modification_time = part->getDataPartStorage().getLastModified().epochTime();
    part->removeDeleteOnDestroyMarker();
    part->removeVersionMetadata();

    /// UNIQUE KEY — per-part ATTACH hook: `.sst.tmp` cleanup + rebuild.
    unique_key_dense_index_ops->onPartAttach(part);
}

void MergeTreeData::unregisterFromMergeSelection(const MergeTreeSettingsPtr & settings)
{
    if ((*settings)[MergeTreeSetting::merge_selector_algorithm].value == MergeSelectorAlgorithm::MANUAL)
        ManualMergeSelector::erase(getStorageID());
}

void MergeTreeData::calculateColumnAndSecondaryIndexSizesImpl(DataPartsLock & /*parts_lock*/) const
{
    std::unique_lock lock(columns_and_secondary_indices_sizes_mutex);

    column_sizes.clear();
    secondary_index_sizes.clear();
    primary_index_size = {};

    /// Take into account only committed parts
    auto committed_parts_range = getDataPartsStateRange(DataPartState::Active);
    for (const auto & part : committed_parts_range)
        addPartContributionToColumnAndSecondaryIndexSizesUnlocked(part);

    are_columns_and_secondary_indices_sizes_calculated = true;
}

void MergeTreeData::calculateColumnAndSecondaryIndexSizesLazily(DataPartsSharedLock & parts_lock, std::unique_lock<std::mutex> & /*sizes_lock*/) const
{
    if (are_columns_and_secondary_indices_sizes_calculated)
        return;

    column_sizes.clear();
    secondary_index_sizes.clear();
    primary_index_size = {};

    auto committed_parts_range = getDataPartsStateRange(DataPartState::Active);

    /// If we have columns with dynamic subcolumns like JSON, columns size calculation
    /// can read a column sample from each part, it can be slow and we don't want to
    /// do it under parts lock, so we create a copy of the data parts and release parts lock
    /// before calculation.
    ///
    /// Note, the result will be still correct, since it is guarded by the
    /// columns_and_secondary_indices_sizes_mutex.
    auto storage_metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
    if (hasColumnsWithDynamicSubcolumns(storage_metadata_snapshot->getSampleBlock()))
    {
        DataParts data_parts(committed_parts_range.begin(), committed_parts_range.end());
        parts_lock.unlock();

        for (const auto & part : data_parts)
            addPartContributionToColumnAndSecondaryIndexSizesUnlocked(part);
    }
    else
    {
        for (const auto & part : committed_parts_range)
            addPartContributionToColumnAndSecondaryIndexSizesUnlocked(part);
    }

    are_columns_and_secondary_indices_sizes_calculated = true;
}

/// A part whose sizes are not computed yet cannot be accounted for without reading them from its
/// storage. Callers hold the parts lock, and `Transaction::commit` calls them from inside a
/// NOEXCEPT_SCOPE, where a read that fails to schedule a thread would terminate the server. So drop
/// the aggregates instead and let the next reader rebuild them from the active parts.
void MergeTreeData::invalidateColumnAndSecondaryIndexSizesUnlocked() const
{
    column_sizes.clear();
    secondary_index_sizes.clear();
    primary_index_size = {};
    are_columns_and_secondary_indices_sizes_calculated = false;
}

void MergeTreeData::addPartContributionToColumnAndSecondaryIndexSizes(const DataPartPtr & part) const
{
    /// If sizes are calculated lazily, don't add part contribution. All sizes from all active parts will be calculated later.
    std::unique_lock lock(columns_and_secondary_indices_sizes_mutex);
    if (!are_columns_and_secondary_indices_sizes_calculated)
        return;

    if (!part->areColumnAndSecondaryIndexSizesCalculated())
    {
        invalidateColumnAndSecondaryIndexSizesUnlocked();
        return;
    }

    addPartContributionToColumnAndSecondaryIndexSizesUnlocked(part);
}

/// Modular like the subtraction in `removePartContributionToColumnAndSecondaryIndexSizes`, so a total it wrapped is restored.
static void addSizeModular(ColumnSize & total, const ColumnSize & size)
{
    total.marks = common::addIgnoreOverflow(total.marks, size.marks);
    total.data_compressed = common::addIgnoreOverflow(total.data_compressed, size.data_compressed);
    total.data_uncompressed = common::addIgnoreOverflow(total.data_uncompressed, size.data_uncompressed);
}

void MergeTreeData::addPartContributionToColumnAndSecondaryIndexSizesUnlocked(const DataPartPtr & part) const
{
    for (const auto & column : part->getColumns())
    {
        ColumnSize & total_column_size = column_sizes[column.name];
        ColumnSize part_column_size = part->getColumnSize(column.name);
        addSizeModular(total_column_size, part_column_size);
    }

    const auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
    auto indexes_descriptions = metadata_snapshot->secondary_indices;
    for (const auto & index : indexes_descriptions)
    {
        IndexSize & total_secondary_index_size = secondary_index_sizes[index.name];
        IndexSize part_index_size = part->getSecondaryIndexSize(index.name);
        addSizeModular(total_secondary_index_size, part_index_size);
    }

    primary_index_size.add(part->getIndexSizeFromFile());
}

IStorage::ColumnSizeByName MergeTreeData::getColumnSizes(const Names & columns, bool calculate_subcolumn_sizes) const
{
    auto result = getColumnSizes();

    /// Collect subcolumn names that are not already in the result.
    Names subcolumn_names;
    for (const auto & col_name : columns)
    {
        if (result.contains(col_name))
            continue;

        subcolumn_names.push_back(col_name);
    }

    if (subcolumn_names.empty())
        return result;

    /// When exact subcolumn sizes are disabled, approximate each subcolumn with its whole top-level
    /// column size (already in result), resolved from metadata without locking parts.
    if (!calculate_subcolumn_sizes)
    {
        auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
        const auto & storage_columns = metadata_snapshot->getColumns();
        for (const auto & col_name : subcolumn_names)
        {
            auto column = storage_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, col_name);
            if (column && column->isSubcolumn())
            {
                if (auto it = result.find(column->getNameInStorage()); it != result.end())
                    result[col_name] = it->second;
            }
        }

        return result;
    }

    /// Exact subcolumn sizes are derived per active part from the required substreams.
    /// Snapshot the parts under the lock and release it before the per-part size calculation,
    /// which reads part-local state and would otherwise block part commits and merges.
    DataPartsVector parts;
    {
        auto parts_lock = readLockParts();
        auto committed_parts_range = getDataPartsStateRange(DataPartState::Active);
        parts.assign(committed_parts_range.begin(), committed_parts_range.end());
    }

    /// A column of the table that shadows a subcolumn of another column (e.g. `a.size0` next to an
    /// `Array` column `a`) is not taken for that subcolumn in the parts that do not hold it.
    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);

    const auto query_context = CurrentThread::tryGetQueryContext();
    addColumnSizesOfParts(
        parts,
        subcolumn_names,
        metadata_snapshot->getColumns(),
        /* with_columns = */ false,
        query_context ? static_cast<size_t>(query_context->getSettingsRef()[Setting::max_threads]) : 1,
        result);

    return result;
}

void MergeTreeData::removePartContributionToColumnAndSecondaryIndexSizes(const DataPartPtr & part) const
{
    /// If sizes are calculated lazily, don't remove part contribution. All sizes from all active parts will be calculated later.
    std::unique_lock lock(columns_and_secondary_indices_sizes_mutex);
    if (!are_columns_and_secondary_indices_sizes_calculated)
        return;

    if (!part->areColumnAndSecondaryIndexSizesCalculated())
    {
        invalidateColumnAndSecondaryIndexSizesUnlocked();
        return;
    }

    for (const auto & column : part->getColumns())
    {
        ColumnSize & total_column_size = column_sizes[column.name];
        ColumnSize part_column_size = part->getColumnSize(column.name);

        auto log_subtract = [&](size_t & from, size_t value, const char * field)
        {
            /// An incorrect subtraction is logged and kept modular, so that adding the same size back restores the total.
            if (value > from)
                LOG_ERROR(log, "Possibly incorrect column size subtraction: {} - {} = {}, column: {}, field: {}",
                    from, value, common::subIgnoreOverflow(from, value), column.name, field);

            from = common::subIgnoreOverflow(from, value);
        };

        log_subtract(total_column_size.data_compressed, part_column_size.data_compressed, ".data_compressed");
        log_subtract(total_column_size.data_uncompressed, part_column_size.data_uncompressed, ".data_uncompressed");
        log_subtract(total_column_size.marks, part_column_size.marks, ".marks");
    }

    for (auto & [secondary_index_name, total_secondary_index_size] : secondary_index_sizes)
    {
        /// No `hasSecondaryIndex` check: it resolves the index file through the part storage, which
        /// reads on packed storage, and `getSecondaryIndexSize` already returns an empty size for an
        /// index the part does not have, so subtracting it is a no-op.
        IndexSize part_secondary_index_size = part->getSecondaryIndexSize(secondary_index_name);

        auto log_subtract = [&](size_t & from, size_t value, const char * field)
        {
            /// An incorrect subtraction is logged and kept modular, so that adding the same size back restores the total.
            if (value > from)
                LOG_ERROR(log, "Possibly incorrect index size subtraction: {} - {} = {}, index: {}, field: {}",
                    from, value, common::subIgnoreOverflow(from, value), secondary_index_name, field);

            from = common::subIgnoreOverflow(from, value);
        };

        log_subtract(total_secondary_index_size.data_compressed, part_secondary_index_size.data_compressed, ".data_compressed");
        log_subtract(total_secondary_index_size.data_uncompressed, part_secondary_index_size.data_uncompressed, ".data_uncompressed");
        log_subtract(total_secondary_index_size.marks, part_secondary_index_size.marks, ".marks");
    }
}

void MergeTreeData::checkAlterPartitionIsPossible(
    const PartitionCommands & commands, const StorageMetadataPtr & /*metadata_snapshot*/, const Settings & settings, ContextPtr local_context) const
{
    const auto disks = getDisks();
    for (const auto & command : commands)
    {
        if (command.type == PartitionCommand::DROP_DETACHED_PARTITION && !settings[Setting::allow_drop_detached])
            throw DB::Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                                "Cannot execute query: DROP DETACHED PART "
                                "is disabled (see allow_drop_detached setting)");

        for (const auto & disk : disks)
        {
            const auto data_source_description = disk->getDataSourceDescription();
            bool can_execute_alter_on_disk = true;

            switch (data_source_description.metadata_type)
            {
                case MetadataStorageType::Plain:
                {
                    can_execute_alter_on_disk = false;
                    break;
                }
                case MetadataStorageType::PlainRewritable:
                {
                    const static auto supported_commands = {
                        PartitionCommand::DROP_PARTITION,
                        PartitionCommand::DROP_DETACHED_PARTITION,
                        PartitionCommand::ATTACH_PARTITION,
                        PartitionCommand::MOVE_PARTITION,
                        PartitionCommand::REPLACE_PARTITION,
                    };

                    can_execute_alter_on_disk = std::ranges::contains(supported_commands, command.type);
                    break;
                }
                case MetadataStorageType::StaticWeb:
                case MetadataStorageType::WebIndex:
                {
                    can_execute_alter_on_disk = false;
                    break;
                }
                case MetadataStorageType::None:
                case MetadataStorageType::Local:
                case MetadataStorageType::Keeper:
                case MetadataStorageType::Memory:
                {
                    can_execute_alter_on_disk = true;
                    break;
                }
            }

            if (!can_execute_alter_on_disk)
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Partition operation ALTER TABLE {} is not supported for disk '{}'", command.typeToString(), disk->getName());
        }

        if (command.partition && command.type != PartitionCommand::DROP_DETACHED_PARTITION)
        {
            if (command.part)
            {
                auto part_name = getPartNameFromAST(command.partition);
                /// We are able to parse it
                MergeTreePartInfo::fromPartName(part_name, format_version);
            }
            else
            {
                /// We are able to parse it
                const auto * partition_ast = command.partition->as<ASTPartition>();
                if (partition_ast && partition_ast->all)
                {
                    if (command.type != PartitionCommand::DROP_PARTITION && command.type != PartitionCommand::ATTACH_PARTITION && !(command.type == PartitionCommand::REPLACE_PARTITION && !command.replace))
                        throw DB::Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Only support DROP/DETACH/ATTACH PARTITION ALL currently");
                }
                else
                {
                    /// The partition of `ATTACH PARTITION ... FROM` is a partition of the source table.
                    const auto source_table = tryGetSourceTableWithDifferentPartitionKey(command, local_context);
                    const MergeTreeData & table_of_partition = source_table ? *source_table : *this;

                    String partition_id = table_of_partition.getPartitionIDFromQuery(command.partition, local_context);
                    if (command.type == PartitionCommand::FORGET_PARTITION)
                    {
                        DataPartsSharedLock lock = readLockParts();
                        auto parts_in_partition = getDataPartsPartitionRange(partition_id);
                        if (!parts_in_partition.empty())
                            throw Exception(ErrorCodes::CANNOT_FORGET_PARTITION, "Partition {} is not empty", partition_id);
                    }
                }
            }
        }
    }
}

void MergeTreeData::checkPartitionCanBeDropped(const ASTPtr & partition, ContextPtr local_context)
{
    if (!supportsReplication() && isStaticStorage())
        return;

    DataPartsVector parts_to_remove;
    const auto * partition_ast = partition->as<ASTPartition>();
    if (partition_ast && partition_ast->all)
        parts_to_remove = getVisibleDataPartsVector(local_context);
    else
    {
        const String partition_id = getPartitionIDFromQuery(partition, local_context);
        parts_to_remove = getVisibleDataPartsVectorInPartition(local_context, partition_id);
    }
    UInt64 partition_size = 0;

    for (const auto & part : parts_to_remove)
        partition_size += part->getBytesOnDisk();

    auto table_id = getStorageID();

    const auto & query_settings = local_context->getSettingsRef();
    if (query_settings[Setting::max_partition_size_to_drop].changed)
    {
        getContext()->checkPartitionCanBeDropped(
            table_id.database_name, table_id.table_name, partition_size, query_settings[Setting::max_partition_size_to_drop]);
        return;
    }

    getContext()->checkPartitionCanBeDropped(table_id.database_name, table_id.table_name, partition_size);
}

void MergeTreeData::checkPartCanBeDropped(const String & part_name, ContextPtr local_context)
{
    if (!supportsReplication() && isStaticStorage())
        return;

    auto part = getPartIfExists(part_name, {MergeTreeDataPartState::Active});
    if (!part)
        throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "No part {} in committed state", part_name);

    auto table_id = getStorageID();

    const auto & query_settings = local_context->getSettingsRef();
    if (query_settings[Setting::max_partition_size_to_drop].changed)
    {
        getContext()->checkPartitionCanBeDropped(
            table_id.database_name, table_id.table_name, part->getBytesOnDisk(), query_settings[Setting::max_partition_size_to_drop]);
        return;
    }

    getContext()->checkPartitionCanBeDropped(table_id.database_name, table_id.table_name, part->getBytesOnDisk());
}

void MergeTreeData::movePartitionToDisk(const ASTPtr & partition, const String & name, bool moving_part, ContextPtr local_context)
{
    String partition_id;

    if (moving_part)
        partition_id = getPartNameFromAST(partition);
    else
        partition_id = getPartitionIDFromQuery(partition, local_context);

    DataPartsVector parts;
    if (moving_part)
    {
        auto part_info = MergeTreePartInfo::fromPartName(partition_id, format_version);
        parts.push_back(getActiveContainingPart(part_info));
        if (!parts.back() || parts.back()->name != part_info.getPartNameAndCheckFormat(format_version))
            throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "Part {} is not exists or not active", partition_id);
    }
    else
        parts = getVisibleDataPartsVectorInPartition(local_context, partition_id);

    auto disk = getStoragePolicy()->getDiskByName(name);
    std::erase_if(parts, [&](auto part_ptr)
        {
            return part_ptr->getDataPartStorage().getDiskName() == disk->getName();
        });

    if (parts.empty())
    {
        if (moving_part)
            throw Exception(ErrorCodes::UNKNOWN_DISK, "Part '{}' is already on disk '{}'", partition_id, disk->getName());

        throw Exception(ErrorCodes::UNKNOWN_DISK, "All parts of partition '{}' are already on disk '{}'", partition_id, disk->getName());
    }

    if (parts_mover.moves_blocker.isCancelled())
        throw Exception(ErrorCodes::ABORTED, "Cannot move parts because moves are manually disabled");

    auto moving_tagger = checkPartsForMove(parts, std::static_pointer_cast<Space>(disk));
    if (moving_tagger->parts_to_move.empty())
        throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "No parts to move are found in partition {}", partition_id);

    const auto & query_settings = local_context->getSettingsRef();
    std::future<MovePartsOutcome> moves_future = movePartsToSpace(
        moving_tagger,
        local_context->getReadSettings(),
        local_context->getWriteSettings(),
        query_settings[Setting::alter_move_to_space_execute_async]);

    if (query_settings[Setting::alter_move_to_space_execute_async] && moves_future.wait_for(std::chrono::seconds(0)) != std::future_status::ready)
    {
        return;
    }

    auto moves_outcome = moves_future.get();
    switch (moves_outcome)
    {
        case MovePartsOutcome::MovesAreCancelled:
            throw Exception(ErrorCodes::ABORTED, "Cannot move parts because moves are manually disabled");
        case MovePartsOutcome::NothingToMove:
            throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "No parts to move are found in partition {}", partition_id);
        case MovePartsOutcome::MoveWasPostponedBecauseOfZeroCopy:
            throw Exception(ErrorCodes::PART_IS_TEMPORARILY_LOCKED, "Move was not finished, because zero copy mode is enabled and someone other is moving the same parts right now");
        case MovePartsOutcome::CannotScheduleMove:
            throw Exception(ErrorCodes::CANNOT_SCHEDULE_TASK, "Cannot schedule move, no free threads, try to wait until all in-progress move finish or increase <background_move_pool_size>");
        case MovePartsOutcome::PartsMoved:
            break;
    }
}


void MergeTreeData::movePartitionToVolume(const ASTPtr & partition, const String & name, bool moving_part, ContextPtr local_context)
{
    String partition_id;

    if (moving_part)
        partition_id = getPartNameFromAST(partition);
    else
        partition_id = getPartitionIDFromQuery(partition, local_context);

    DataPartsVector parts;
    if (moving_part)
    {
        auto part_info = MergeTreePartInfo::fromPartName(partition_id, format_version);
        parts.emplace_back(getActiveContainingPart(part_info));
        if (!parts.back() || parts.back()->name != part_info.getPartNameAndCheckFormat(format_version))
            throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "Part {} is not exists or not active", partition_id);
    }
    else
        parts = getVisibleDataPartsVectorInPartition(local_context, partition_id);

    auto volume = getStoragePolicy()->getVolumeByName(name);
    if (!volume)
        throw Exception(ErrorCodes::UNKNOWN_DISK, "Volume {} does not exist on policy {}", name, getStoragePolicy()->getName());

    if (parts.empty())
        throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "Nothing to move (check that the partition exists).");

    std::erase_if(parts, [&](auto part_ptr)
        {
            for (const auto & disk : volume->getDisks())
            {
                if (part_ptr->getDataPartStorage().getDiskName() == disk->getName())
                {
                    return true;
                }
            }
            return false;
        });

    if (parts.empty())
    {
        if (moving_part)
            throw Exception(ErrorCodes::UNKNOWN_DISK, "Part '{}' is already on volume '{}'", partition_id, volume->getName());

        throw Exception(ErrorCodes::UNKNOWN_DISK, "All parts of partition '{}' are already on volume '{}'", partition_id, volume->getName());
    }

    if (parts_mover.moves_blocker.isCancelled())
        throw Exception(ErrorCodes::ABORTED, "Cannot move parts because moves are manually disabled");

    auto moving_tagger = checkPartsForMove(parts, std::static_pointer_cast<Space>(volume));
    if (moving_tagger->parts_to_move.empty())
        throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "No parts to move are found in partition {}", partition_id);

    const auto & query_settings = local_context->getSettingsRef();
    std::future<MovePartsOutcome> moves_future = movePartsToSpace(
        moving_tagger,
        local_context->getReadSettings(),
        local_context->getWriteSettings(),
        query_settings[Setting::alter_move_to_space_execute_async]);

    if (query_settings[Setting::alter_move_to_space_execute_async] && moves_future.wait_for(std::chrono::seconds(0)) != std::future_status::ready)
    {
        return;
    }

    auto moves_outcome = moves_future.get();
    switch (moves_outcome)
    {
        case MovePartsOutcome::MovesAreCancelled:
            throw Exception(ErrorCodes::ABORTED, "Cannot move parts because moves are manually disabled");
        case MovePartsOutcome::NothingToMove:
            throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "No parts to move are found in partition {}", partition_id);
        case MovePartsOutcome::MoveWasPostponedBecauseOfZeroCopy:
            throw Exception(ErrorCodes::PART_IS_TEMPORARILY_LOCKED, "Move was not finished, because zero copy mode is enabled and someone other is moving the same parts right now");
        case MovePartsOutcome::CannotScheduleMove:
            throw Exception(ErrorCodes::CANNOT_SCHEDULE_TASK, "Cannot schedule move, no free threads, try to wait until all in-progress move finish or increase <background_move_pool_size>");
        case MovePartsOutcome::PartsMoved:
            break;
    }
}

/// Patch parts carry data versions allocated from the block numbers of their own table, so they cannot be copied to another table.
static void assertNotPatchPartition(const MergeTreeData & data, const ASTPtr & partition, ContextPtr query_context, std::string_view command)
{
    if (partition->as<ASTPartition &>().all)
        return;

    const auto partition_id = data.getPartitionIDFromQuery(partition, query_context);
    if (isPatchPartitionId(partition_id))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot execute {} for partition {} of patch parts, they cannot be copied to another table. "
            "Apply them with `ALTER TABLE ... APPLY PATCHES IN PARTITION ID '{}'` and use that partition instead",
            command, partition_id, getOriginalPartitionIdOfPatch(partition_id));
}

void MergeTreeData::movePartitionToTable(const PartitionCommand & command, ContextPtr query_context)
{
    String dest_database = query_context->resolveDatabase(command.to_database);
    auto dest_storage = resolveStorageProxyLoading(DatabaseCatalog::instance().getTable({dest_database, command.to_table}, query_context));

    /// The target table and the source table are the same.
    if (dest_storage->getStorageID() == this->getStorageID())
        return;

    auto * dest_storage_merge_tree = castStorage<MergeTreeData>(dest_storage, DeferredTable::Load).get();
    if (!dest_storage_merge_tree)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Cannot move partition from table {} to table {} with storage {}",
            getStorageID().getNameForLogs(), dest_storage->getStorageID().getNameForLogs(), dest_storage->getName());

    assertNotPatchPartition(*this, command.partition, query_context, "MOVE PARTITION TO TABLE");
    dest_storage_merge_tree->waitForOutdatedPartsToBeLoaded();
    movePartitionToTable(dest_storage, command.partition, query_context);
}

void MergeTreeData::movePartitionToShard(const ASTPtr & /*partition*/, bool /*move_part*/, const String & /*to*/, ContextPtr /*query_context*/)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "MOVE PARTITION TO SHARD is not supported by storage {}", getName());
}

void MergeTreeData::fetchPartition(
    const ASTPtr & /*partition*/,
    const StorageMetadataPtr & /*metadata_snapshot*/,
    const String & /*from*/,
    bool /*fetch_part*/,
    ContextPtr /*query_context*/)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "FETCH PARTITION is not supported by storage {}", getName());
}

void MergeTreeData::forgetPartition(const ASTPtr & /*partition*/, ContextPtr /*query_context*/)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "FORGET PARTITION is not supported by storage {}", getName());
}

Pipe MergeTreeData::alterPartition(
    const StorageMetadataPtr & metadata_snapshot,
    const PartitionCommands & commands,
    ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("MergeTreeData::alterPartition");

    /// TODO(unique-key): support ALTER ... PARTITION.
    if (hasUniqueKey() && !commands.empty())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "ALTER ... PARTITION operations are not supported on tables with UNIQUE KEY");

    /// A read-only table must reject explicit partition mutations as well. `isReadonlyCommitInFlight`
    /// covers the window in which a `table_readonly` 1 -> 0 `ALTER` has published `table_readonly = 0`
    /// in memory but has not committed it: the table is still durably read-only, and the wait for the
    /// outdated parts below returns at once because nothing is loading while the workers are disabled.
    if ((*getSettings())[MergeTreeSetting::table_readonly] || isReadonlyCommitInFlight())
    {
        for (const PartitionCommand & command : commands)
        {
            switch (command.type)
            {
                case PartitionCommand::ATTACH_PARTITION:
                case PartitionCommand::MOVE_PARTITION:
                case PartitionCommand::DROP_PARTITION:
                case PartitionCommand::DROP_DETACHED_PARTITION:
                case PartitionCommand::FETCH_PARTITION:
                case PartitionCommand::REPLACE_PARTITION:
                    throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY, "Table is in readonly mode");
                default:
                    break;
            }
        }
    }

    /// Wait for loading of outdated parts
    /// because partition commands (DROP, MOVE, etc.)
    /// must be applied to all parts on disk.
    waitForOutdatedPartsToBeLoaded();

    PartitionCommandsResultInfo result;
    for (const PartitionCommand & command : commands)
    {
        PartitionCommandsResultInfo current_command_results;
        switch (command.type)
        {
            case PartitionCommand::DROP_PARTITION:
            {
                if (command.part)
                {
                    auto part_name = getPartNameFromAST(command.partition);
                    checkPartCanBeDropped(part_name, query_context);
                    dropPart(part_name, command.detach, query_context);
                }
                else
                {
                    checkPartitionCanBeDropped(command.partition, query_context);
                    dropPartition(command.partition, command.detach, query_context);
                }
            }
            break;

            case PartitionCommand::DROP_DETACHED_PARTITION:
                /// Capture the leadership epoch before resolving the partition and scanning
                /// `detached/` (both take arbitrary time), so that every permanent change of the
                /// shared detached namespace below is fenced against the epoch that admitted this
                /// command, not merely against the current lease freshness.
                dropDetached(command.partition, command.part, command.part_like, query_context, currentLeadershipEpoch());
                break;

            case PartitionCommand::FORGET_PARTITION:
                /// New parts of the partition get the names of the dropped ones, whose query condition cache entries may still exist.
                /// Cleared first: the Keeper removal in `forgetPartition` can take effect even when it throws.
                getContext()->clearQueryConditionCache();
                forgetPartition(command.partition, query_context);
                break;

            case PartitionCommand::ATTACH_PARTITION:
                current_command_results = attachPartition(command, metadata_snapshot, query_context);
                break;
            case PartitionCommand::MOVE_PARTITION:
            {
                switch (*command.move_destination_type)
                {
                    case PartitionCommand::MoveDestinationType::DISK:
                        movePartitionToDisk(command.partition, command.move_destination_name, command.part, query_context);
                        break;

                    case PartitionCommand::MoveDestinationType::VOLUME:
                        movePartitionToVolume(command.partition, command.move_destination_name, command.part, query_context);
                        break;

                    case PartitionCommand::MoveDestinationType::TABLE:
                        movePartitionToTable(command, query_context);
                        break;

                    case PartitionCommand::MoveDestinationType::SHARD:
                    {
                        if (!(*getSettings())[MergeTreeSetting::part_moves_between_shards_enable])
                            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                                            "Moving parts between shards is experimental and work in progress"
                                            ", see part_moves_between_shards_enable setting");
                        movePartitionToShard(command.partition, command.part, command.move_destination_name, query_context);
                    }
                    break;
                }
            }
            break;

            case PartitionCommand::REPLACE_PARTITION:
            {
                {
                    /// The partition of `ATTACH PARTITION ... FROM` is a partition of the source table.
                    const auto source_table = tryGetSourceTableWithDifferentPartitionKey(command, query_context);
                    const MergeTreeData & table_of_partition = source_table ? *source_table : *this;
                    assertNotPatchPartition(
                        table_of_partition, command.partition, query_context, command.replace ? "REPLACE PARTITION" : "ATTACH PARTITION FROM");
                }

                if (command.replace)
                    checkPartitionCanBeDropped(command.partition, query_context);

                auto resolved = query_context->resolveStorageID({command.from_database, command.from_table});
                            auto from_storage = resolveStorageProxyLoading(DatabaseCatalog::instance().getTable(resolved, query_context));

                auto * from_storage_merge_tree = castStorage<MergeTreeData>(from_storage, DeferredTable::Load).get();
                if (!from_storage_merge_tree)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Cannot replace partition from table {} with storage {} to table {}",
                        from_storage->getStorageID().getNameForLogs(), from_storage->getName(), getStorageID().getNameForLogs());

                /// The wait returns at once while the source is read-only, including inside both windows
                /// of its `table_readonly` 1 -> 0 `ALTER`, because nothing is loading. That is safe for the
                /// source: cloning reads only its active parts, and their set is complete once the source
                /// is attached, since the deferred outdated parts are exactly the parts covered by an
                /// active one.
                from_storage_merge_tree->waitForOutdatedPartsToBeLoaded();
                replacePartitionFrom(from_storage, command.partition, command.replace, query_context);
            }
            break;

            case PartitionCommand::FETCH_PARTITION:
                fetchPartition(command.partition, metadata_snapshot, command.from_path, command.part, query_context);
                break;

            case PartitionCommand::FREEZE_PARTITION:
            {
                auto lock = lockForShare(query_context->getCurrentQueryId(), query_context->getSettingsRef()[Setting::lock_acquire_timeout]);
                current_command_results = freezePartition(command.partition, command.with_name, query_context, lock);
            }
            break;

            case PartitionCommand::FREEZE_ALL_PARTITIONS:
            {
                auto lock = lockForShare(query_context->getCurrentQueryId(), query_context->getSettingsRef()[Setting::lock_acquire_timeout]);
                current_command_results = freezeAll(command.with_name, query_context, lock);
            }
            break;

            case PartitionCommand::UNFREEZE_PARTITION:
            {
                auto lock = lockForShare(query_context->getCurrentQueryId(), query_context->getSettingsRef()[Setting::lock_acquire_timeout]);
                current_command_results = unfreezePartition(command.partition, command.with_name, query_context, lock);
            }
            break;

            case PartitionCommand::UNFREEZE_ALL_PARTITIONS:
            {
                auto lock = lockForShare(query_context->getCurrentQueryId(), query_context->getSettingsRef()[Setting::lock_acquire_timeout]);
                current_command_results = unfreezeAll(command.with_name, query_context, lock);
            }

            break;

            default:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Uninitialized partition command");
        }
        for (auto & command_result : current_command_results)
            command_result.command_type = command.typeToString();
        result.insert(result.end(), current_command_results.begin(), current_command_results.end());
    }

    if (query_context->getSettingsRef()[Setting::alter_partition_verbose_result])
        return convertCommandsResultToSource(result);

    return {};
}

MergeTreeData::PartsBackupEntries MergeTreeData::backupParts(
    const DataPartsVector & data_parts,
    const String & data_path_in_backup,
    const BackupSettings & backup_settings,
    const ContextPtr & local_context)
{
    auto component_guard = Coordination::setCurrentComponent("MergeTreeData::backupParts");
    MergeTreeData::PartsBackupEntries res;
    std::map<DiskPtr, std::shared_ptr<TemporaryFileOnDisk>> temp_dirs;
    TableLockHolder table_lock;

    size_t num_entries = 0;

    for (const auto & part : data_parts)
    {
        /// Hard links is the default way to ensure that we'll be keeping access to the files of parts.
        bool make_temporary_hard_links = true;
        bool hold_storage_and_part_ptrs = false;
        bool hold_table_lock = false;

        if (getStorageID().hasUUID())
        {
            /// Tables in atomic databases have UUIDs. When using atomic database we don't have to create hard links to make a backup,
            /// we can just hold smart pointers to a storage and to data parts instead. That's enough to protect those files from deleting
            /// until the backup is done (see the calls `part.unique()` in grabOldParts() and table.unique() in DatabaseCatalog).
            make_temporary_hard_links = false;
            hold_storage_and_part_ptrs = true;
        }
        else if (supportsReplication() && part->getDataPartStorage().supportZeroCopyReplication() && (*getSettings())[MergeTreeSetting::allow_remote_fs_zero_copy_replication])
        {
            /// Hard links don't work correctly with zero copy replication.
            make_temporary_hard_links = false;
            hold_storage_and_part_ptrs = true;
            hold_table_lock = true;
        }

        if (hold_table_lock && !table_lock)
            table_lock = lockForShare(local_context->getCurrentQueryId(), local_context->getSettingsRef()[Setting::lock_acquire_timeout]);

        if (backup_settings.check_parts)
        {
            if (backup_settings.check_projection_parts)
                part->checkConsistencyWithProjections(/*require_part_metadata=*/true);
            else
                part->checkConsistency(/*require_part_metadata=*/true);
        }

        /// Smart pointers to the data part and to the storage itself, held by the entries of the part for as long as
        /// we'll be using them.
        std::shared_ptr<const void> files_holder;
        if (hold_storage_and_part_ptrs)
        {
            auto storage_and_part = std::make_pair(shared_from_this(), part);
            if (hold_table_lock)
                files_holder
                    = std::make_shared<const std::pair<decltype(storage_and_part), TableLockHolder>>(storage_and_part, table_lock);
            else
                files_holder = std::make_shared<const decltype(storage_and_part)>(storage_and_part);
        }

        BackupEntries backup_entries_from_part;
        part->getDataPartStorage().backup(
            part->checksums,
            part->getFileNamesWithoutChecksums(),
            data_path_in_backup,
            backup_settings,
            make_temporary_hard_links,
            files_holder,
            backup_entries_from_part,
            &temp_dirs,
            false, false);

        auto backup_projection = [&](IDataPartStorage & storage, IMergeTreeDataPart & projection_part)
        {
            storage.backup(
                projection_part.checksums,
                projection_part.getFileNamesWithoutChecksums(),
                joinBackupPath(data_path_in_backup, part->name),
                backup_settings,
                make_temporary_hard_links,
                files_holder,
                backup_entries_from_part,
                &temp_dirs,
                projection_part.is_broken,
                backup_settings.allow_backup_broken_projections);
        };

        auto projection_parts = part->getProjectionParts();
        std::string proj_suffix = ".proj";
        std::unordered_set<String> defined_projections;

        for (const auto & [projection_name, projection_part] : projection_parts)
        {
            defined_projections.emplace(projection_name);
            backup_projection(projection_part->getDataPartStorage(), *projection_part);
        }

        /// It is possible that the part has a written but not loaded projection,
        /// e.g. it is written to parent part's checksums.txt and exists on disk,
        /// but does not exist in table's projections definition.
        /// Such a part can appear server was restarted after DROP PROJECTION but before old part was removed.
        /// In this case, the old part will load only projections from metadata.
        /// See 031145_non_loaded_projection_backup.sh.
        for (const auto & [name, _] : part->checksums.files)
        {
            auto projection_name = fs::path(name).stem().string();
            if (endsWith(name, proj_suffix) && !defined_projections.contains(projection_name))
            {
                auto projection_storage = part->getDataPartStorage().getProjection(projection_name + proj_suffix);
                if (projection_storage->existsFile("checksums.txt"))
                {
                    auto projection_part
                        = const_cast<IMergeTreeDataPart &>(*part)
                              .getProjectionPartBuilder(projection_name, /* projection */ nullptr, PartDirIntent::OpenExisting, /* is_temp_projection */ false)
                              .withPartFormatFromDisk()
                              .build();
                    backup_projection(projection_part->getDataPartStorage(), *projection_part);
                }
            }
        }

        /// Each implementation of `backup` passes the holder to the entries it creates, so that the part is kept by them, not
        /// by this function. This catches an implementation that drops it for a whole part.
        chassert(!files_holder || backup_entries_from_part.empty() || !isSharedPtrUnique(files_holder));

        BackupUtils::checkMemoryLimitPeriodically(num_entries, num_entries + backup_entries_from_part.size());
        num_entries += backup_entries_from_part.size();
        auto & part_backup_entries = res.emplace_back();
        part_backup_entries.part_name = part->name;
        part_backup_entries.part_checksum = part->checksums.getTotalChecksumUInt128();
        part_backup_entries.backup_entries = std::move(backup_entries_from_part);
    }

    return res;
}

void MergeTreeData::restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions)
{
    if (hasLeaderElection())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "RESTORE is not supported under `leader_election`");

    /// Only `create_table = 'create'` guarantees that the RESTORE has created the table.
    if (((*getSettings())[MergeTreeSetting::table_readonly] || isReadonlyCommitInFlight())
        && restorer.getRestoreSettings().create_table != RestoreTableCreationMode::kCreate)
        throw Exception(ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY,
            "Table is in readonly mode: RESTORE adds data to a table with `table_readonly` only if it creates the table, "
            "with the setting `create_table = 'create'`");

    auto backup = restorer.getBackup();
    if (!backup->hasFiles(data_path_in_backup))
        return;

    /// TODO(unique-key): support RESTORE.
    if (auto uk_metadata = getInMemoryMetadataPtr(getContext(), false); uk_metadata && uk_metadata->hasUniqueKey())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "RESTORE of data is not supported for UNIQUE KEY tables yet: delete-bitmap "
            "sidecars are not preserved across backup/restore.");

    if (!restorer.isNonEmptyTableAllowed() && getTotalActiveSizeInBytes() && backup->hasFiles(data_path_in_backup))
        RestorerFromBackup::throwTableIsNotEmpty(getStorageID());

    restorePartsFromBackup(restorer, data_path_in_backup, partitions);
}

class MergeTreeData::RestoredPartsHolder
{
public:
    RestoredPartsHolder(
        const std::shared_ptr<MergeTreeData> & storage_,
        const BackupPtr & backup_,
        const ContextPtr & query_context_,
        const ZooKeeperRetriesInfo & zookeeper_retries_info_,
        bool reset_level_)
        : storage(storage_), backup(backup_), query_context(query_context_), zookeeper_retries_info(zookeeper_retries_info_), reset_level(reset_level_)
    {
    }

    BackupPtr getBackup() const { return backup; }

    void setNumParts(size_t num_parts_)
    {
        std::lock_guard lock{mutex};
        num_parts = num_parts_;
        attachIfAllPartsRestored();
    }

    void increaseNumBrokenParts()
    {
        std::lock_guard lock{mutex};
        ++num_broken_parts;
        attachIfAllPartsRestored();
    }

    void addPart(MutableDataPartPtr part)
    {
        std::lock_guard lock{mutex};
        parts.emplace_back(part);
        attachIfAllPartsRestored();
    }

    String getTemporaryDirectory(const DiskPtr & disk, const String & part_name)
    {
        std::lock_guard lock{mutex};
        auto it = temp_part_dirs.find(part_name);
        if (it == temp_part_dirs.end())
        {
            auto temp_dir_deleter = std::make_unique<TemporaryFileOnDisk>(disk, pathToGenericString(fs::path{storage->getRelativeDataPath()} / ("tmp_restore_" + part_name + "-")));
            auto temp_part_dir = fs::path{temp_dir_deleter->getRelativePath()}.filename();
            /// Attaching parts will rename them so it's expected for a temporary part directory not to exist anymore in the end.
            temp_dir_deleter->setShowWarningIfRemoved(false);
            /// The following holder is needed to prevent clearOldTemporaryDirectories() from clearing `temp_part_dir` before we attach the part.
            auto temp_dir_holder = storage->getTemporaryPartDirectoryHolder(pathToGenericString(temp_part_dir));
            it = temp_part_dirs.emplace(part_name,
                                        std::make_pair(std::move(temp_dir_deleter), std::move(temp_dir_holder))).first;
        }
        return it->second.first->getRelativePath();
    }

private:
    void attachIfAllPartsRestored()
    {
        if (!num_parts || (parts.size() + num_broken_parts < num_parts))
            return;

        /// Sort parts by min_block (because we need to preserve the order of parts).
        std::sort(
            parts.begin(),
            parts.end(),
            [](const MutableDataPartPtr & lhs, const MutableDataPartPtr & rhs) { return lhs->info.min_block < rhs->info.min_block; });

        if (reset_level)
        {
            for (const auto & part : parts)
            {
                part->info.level = 0;
                part->info.use_legacy_max_level = false;
            }
        }

        storage->attachRestoredParts(std::move(parts), query_context, zookeeper_retries_info);
        parts.clear();
        temp_part_dirs.clear();
        num_parts = 0;
    }

    const std::shared_ptr<MergeTreeData> storage;
    const BackupPtr backup;
    const ContextPtr query_context;
    const ZooKeeperRetriesInfo zookeeper_retries_info;
    const bool reset_level;
    size_t num_parts = 0;
    size_t num_broken_parts = 0;
    MutableDataPartsVector parts;
    std::map<String /* part_name*/, std::pair<std::unique_ptr<TemporaryFileOnDisk>, scope_guard>> temp_part_dirs;
    mutable std::mutex mutex;
};

void MergeTreeData::restorePartsFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions)
{
    std::optional<std::unordered_set<String>> partition_ids;
    if (partitions)
        partition_ids = getPartitionIDsFromQuery(*partitions, restorer.getContext());

    auto backup = restorer.getBackup();
    Strings part_names = backup->listFiles(data_path_in_backup, /*recursive*/ false);
    std::erase(part_names, "mutations");

    bool restore_broken_parts_as_detached = restorer.getRestoreSettings().restore_broken_parts_as_detached;

    /// FINAL treats a part with a non-zero level as already collapsed, which holds only if the part was merged
    /// with the same merge semantics. Graphite rollup rules come from the server config, not the table definition.
    bool reset_level = merging_params.mode != MergingParams::Ordinary
        && (merging_params.mode == MergingParams::Graphite || !restorer.isTableDefinitionSameAsInBackup(*this));

    auto restored_parts_holder = std::make_shared<RestoredPartsHolder>(
        std::static_pointer_cast<MergeTreeData>(shared_from_this()),
        backup,
        restorer.getContext(),
        restorer.getZooKeeperRetriesInfo(),
        reset_level);

    size_t num_parts = 0;


    for (const String & part_name : part_names)
    {
        const auto part_info = MergeTreePartInfo::tryParsePartName(part_name, format_version);
        if (!part_info)
        {
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "File name {} is not a part's name",
                            String{joinBackupPath(data_path_in_backup, part_name)});
        }

        if (partition_ids && !partition_ids->contains(part_info->getPartitionId()))
            continue;

        restorer.addDataRestoreTask(
            [storage = std::static_pointer_cast<MergeTreeData>(shared_from_this()),
             backup,
             part_path_in_backup = joinBackupPath(data_path_in_backup, part_name),
             my_part_info = *part_info,
             restore_broken_parts_as_detached,
             restored_parts_holder,
             current_component = Coordination::getCurrentComponent()]()
            {
                auto component_guard = Coordination::setCurrentComponent(current_component);
                storage->restorePartFromBackup(restored_parts_holder, my_part_info, part_path_in_backup, restore_broken_parts_as_detached);
            });

        ++num_parts;
    }

    restored_parts_holder->setNumParts(num_parts);
}

void MergeTreeData::restorePartFromBackup(std::shared_ptr<RestoredPartsHolder> restored_parts_holder, const MergeTreePartInfo & part_info, const String & part_path_in_backup, bool detach_if_broken) const
{
    String part_name = part_info.getPartNameAndCheckFormat(format_version);
    auto backup = restored_parts_holder->getBackup();

    /// Find all files of this part in the backup.
    Strings filenames = backup->listFiles(part_path_in_backup, /* recursive= */ true);

    /// Calculate the total size of the part.
    UInt64 total_size_of_part = 0;
    for (const String & filename : filenames)
        total_size_of_part += backup->getFileSize(joinBackupPath(part_path_in_backup, filename));

    std::shared_ptr<IReservation> reservation = getStoragePolicy()->reserveAndCheck(total_size_of_part);

    /// Calculate paths, for example:
    /// part_name = 0_1_1_0
    /// part_path_in_backup = /data/test/table/0_1_1_0
    /// temp_part_dir = /var/lib/clickhouse/data/test/table/tmp_restore_all_0_1_1_0-XXXXXXXX
    auto disk = reservation->getDisk();
    fs::path temp_part_dir = restored_parts_holder->getTemporaryDirectory(disk, part_name);

    /// Subdirectories in the part's directory. It's used to restore projections.
    std::unordered_set<String> subdirs;

    /// A restored part is committed data the moment RESTORE is acknowledged, so it must get the same
    /// durability an inserted part gets: fsync the file contents when the table enables fsync_after_insert.
    /// Only meaningful on a local disk - on object storage the object is durable once finalized. The part
    /// directory itself is fsynced later by IMergeTreeDataPart::renameTo (gated on fsync_part_directory).
    const bool fsync_files = (*getSettings())[MergeTreeSetting::fsync_after_insert] && !disk->isRemote();

    /// Copy files from the backup to the directory `tmp_part_dir`.
    disk->createDirectories(pathToGenericString(temp_part_dir));

    for (const String & filename : filenames)
    {
        /// Needs to create subdirectories before copying the files. Subdirectories are used to represent projections.
        auto separator_pos = filename.rfind('/');
        if (separator_pos != String::npos)
        {
            String subdir = filename.substr(0, separator_pos);
            if (subdirs.emplace(subdir).second)
                disk->createDirectories(pathToGenericString(temp_part_dir / pathFromString(subdir)));
        }

        /// TODO Transactions: Decide what to do with version metadata (if any). Let's just skip it for now.
        /// Skip the temporary file too: restoring it without the main file would make the part load
        /// as a rolled-back transaction (see `VersionMetadataOnDisk::loadMetadata`) and get discarded.
        if (filename.ends_with(VersionMetadata::TXN_VERSION_METADATA_FILE_NAME)
            || filename.ends_with(VersionMetadata::TMP_TXN_VERSION_METADATA_FILE_NAME)
            || filename.ends_with(IMergeTreeDataPart::METADATA_VERSION_FILE_NAME))
        {
            ProfileEvents::increment(ProfileEvents::RestorePartsSkippedFiles);
            ProfileEvents::increment(ProfileEvents::RestorePartsSkippedBytes, backup->getFileSize(joinBackupPath(part_path_in_backup, filename)));
            continue;
        }

        size_t file_size = backup->copyFileToDisk(joinBackupPath(part_path_in_backup, filename), disk, pathToGenericString(temp_part_dir / pathFromString(filename)), WriteMode::Rewrite, fsync_files);
        reservation->update(reservation->getSize() - file_size);
    }

    if (auto part = loadPartRestoredFromBackup(part_name, disk, pathToGenericString(temp_part_dir), detach_if_broken))
        restored_parts_holder->addPart(part);
    else
        restored_parts_holder->increaseNumBrokenParts();
}

namespace
{

/// Whether the error describes the disk or the configuration of this server rather than the contents of
/// the backup. The files of the part have already been copied from the backup to the destination disk, so
/// an OS-level failure while accessing them is a failure of that disk (no space, readonly filesystem,
/// permissions, I/O error, ...) - except for a missing file, which means the backup does not contain it.
/// `UNIQUE_KEY_DENSE_INDEX_UNREADABLE` means that `unique_key_index.sst` could not be validated on the
/// destination disk and was left in place for a retry (a corrupt one is rebuilt instead), so it says
/// nothing about the backup either.
bool isDestinationSideError(const Exception & e)
{
    if (const auto * errno_exception = dynamic_cast<const ErrnoException *>(&e))
        return errno_exception->getErrno() != ENOENT;
    return e.code() == ErrorCodes::NOT_ENOUGH_SPACE || e.code() == ErrorCodes::SUPPORT_IS_DISABLED
        || e.code() == ErrorCodes::UNIQUE_KEY_DENSE_INDEX_UNREADABLE;
}

/// Whether a non-`DB::Exception` error comes from parsing the metadata files of a part with Poco
/// (`Poco::JSON::Parser`, `Poco::Dynamic::Var` conversions), i.e. describes the contents of the files.
bool isPartMetadataParseError(const Poco::Exception & e)
{
    return dynamic_cast<const Poco::JSON::JSONException *>(&e)
        || dynamic_cast<const Poco::DataException *>(&e)
        || dynamic_cast<const Poco::BadCastException *>(&e)
        || dynamic_cast<const Poco::RangeException *>(&e)
        || dynamic_cast<const Poco::InvalidAccessException *>(&e);
}

/// Assigns the final error code to a failure that happened while loading a part restored from a backup,
/// and records it in `system.errors` (the load runs under `Exception::SuppressErrorCodesScope`, so nothing
/// has been recorded for it yet).
///
/// A retryable failure (network, timeouts, ...) says nothing about the backup and keeps its original code.
/// So does a failure of the destination (see `isDestinationSideError`): restoring a valid backup onto a full
/// or readonly disk must not tell the user that the backup is damaged. Everything else means the backup
/// cannot be read: either it was written by a newer server whose format this one does not understand
/// (`BACKUP_VERSION_NOT_SUPPORTED`), or its contents are malformed (`BACKUP_DAMAGED`).
///
/// A failure that is not a `DB::Exception` has no code to reassign. If it is positively identified as a
/// failure to parse the metadata of the part (see `isPartMetadataParseError`, e.g. a truncated or malformed
/// `serialization.json`), `error` is replaced with a fresh `BACKUP_DAMAGED` exception carrying its text.
/// Any other such failure (`std::bad_alloc`, `Poco::IOException` of the local filesystem, ...) says nothing
/// about the backup: it is left as is and is not attributed to a broken part.
///
/// `in_local_step` is set if the failure happened in a step that only writes to the destination.
/// Returns whether the failure is attributed to the part in the backup being broken.
bool classifyAndRecordRestoreError(std::exception_ptr & error, bool retryable, bool in_local_step)
{
    try
    {
        std::rethrow_exception(error);
    }
    catch (...)
    {
        /// Ok: nothing is swallowed here. The caller still owns `error` and rethrows it after this call;
        /// this block only reaches into the exception object to assign and record its final code.
        Exception * e = current_exception_cast<Exception *>();
        if (!e)
        {
            const auto * poco_exception = current_exception_cast<const Poco::Exception *>();
            if (retryable || in_local_step || !poco_exception || !isPartMetadataParseError(*poco_exception))
                return false;

            /// The constructor records the new exception in `system.errors`.
            error = std::make_exception_ptr(Exception(ErrorCodes::BACKUP_DAMAGED, "{}", poco_exception->displayText()));
            return true;
        }

        bool part_is_broken = !retryable && !in_local_step && !isDestinationSideError(*e);
        if (part_is_broken)
        {
            e->resetCode(
                e->code() == ErrorCodes::UNKNOWN_FORMAT_VERSION ? ErrorCodes::BACKUP_VERSION_NOT_SUPPORTED : ErrorCodes::BACKUP_DAMAGED);
        }

        e->recordToSystemErrors();
        return part_is_broken;
    }
}

}

MergeTreeData::MutableDataPartPtr MergeTreeData::loadPartRestoredFromBackup(const String & part_name, const DiskPtr & disk, const String & temp_part_dir, bool detach_if_broken) const
{
    MutableDataPartPtr part;

    /// Same rationale as `loadDataPart`: the `SingleDiskVolume` lives for the part's lifetime, so
    /// create it in the dedicated arena; `build()` and the metadata load below run outside it (the
    /// load's transient scratch stays on the default per-CPU arenas).
    VolumePtr single_disk_volume;
    {
        ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
        single_disk_volume = std::make_shared<SingleDiskVolume>(disk->getName(), disk, 0);
    }
    fs::path full_part_dir{temp_part_dir};
    String parent_part_dir = pathToGenericString(full_part_dir.parent_path());
    String part_dir_name = pathToGenericString(full_part_dir.filename());

    /// Set while `load_part` runs a step that only writes to the destination, so that its failure is not
    /// attributed to the backup.
    bool in_local_step = false;

    /// Load this part from the directory `temp_part_dir`.
    auto load_part = [&]
    {
        MergeTreeDataPartBuilder builder(*this, part_name, single_disk_volume, parent_part_dir, part_dir_name, getReadSettings(), PartDirIntent::OpenExisting);
        builder.withPartFormatFromDisk();
        part = std::move(builder).build();
        in_local_step = true;
        part->version->setAndStoreCreationTID(Tx::NonTransactionalTID, nullptr);
        IMergeTreeDataPart::writeInvalidatedSystemColumnsFile(*part->getDataPartStoragePtr(), "", IMergeTreeDataPart::getSystemColumnsToInvalidate(part->info), getContext()->getWriteSettings());
        in_local_step = false;
        part->loadColumnsChecksumsIndexes(/* require_columns_checksums= */ false, /* check_consistency= */ true);
        fiu_do_on(FailPoints::restore_part_inject_no_space_error,
        {
            ErrnoException::throwWithErrno(ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR, ENOSPC,
                "Injected failure to write a file of part {} restored from backup", part_name);
        });
        /// UNIQUE KEY: a restored part may not ship its `unique_key_index.sst`
        /// (older backup, or one taken before UK). Build it here so the part is
        /// usable; a failure throws and routes the part to `mark_broken` below
        /// (detached), matching the fail-closed contract on every other load path.
        unique_key_dense_index_ops->onPartAttach(part);
    };

    /// Broken parts can appear in a backup sometimes.
    auto mark_broken = [&](const std::exception_ptr & error)
    {
        tryLogException(error, log,
                        fmt::format("Part {} will be restored as detached because it's broken. You need to resolve this manually", part_name));
        if (!part)
        {
            /// Make a fake data part only to copy its files to /detached/.
            part = MergeTreeDataPartBuilder{*this, part_name, single_disk_volume, parent_part_dir, part_dir_name, getReadSettings(), PartDirIntent::OpenExisting}
                       .withPartStorageType(MergeTreeDataPartStorageType::Full)
                       .withPartType(MergeTreeDataPartType::Wide)
                       .build();
        }
        /// Errors should not be ignored in RESTORE, since you should not restore to broken disks.
        part->renameToDetached("broken-from-backup");
    };

    /// Try to load this part multiple times.
    auto backoff_ms = loading_parts_initial_backoff_ms;
    for (size_t try_no = 0; try_no < loading_parts_max_tries; ++try_no)
    {
        std::exception_ptr error;
        bool retryable = false;
        in_local_step = false;
        try
        {
            /// A failure to load a restored part is a property of the backup, not of this server, so it is
            /// reported below with a backup-level error code. Suppress the recording of error codes while the
            /// part is being loaded so that the failure is accounted in `system.errors` exactly once, under
            /// that final code - otherwise a damaged backup keeps incrementing `CORRUPTED_DATA`, which is
            /// reserved for corruption of the data this server owns and is alerted on as such.
            Exception::SuppressErrorCodesScope suppress_error_codes;
            load_part();
        }
        catch (const Poco::Net::NetException &)
        {
            error = std::current_exception();
            retryable = true;
        }
        catch (const Poco::TimeoutException &)
        {
            error = std::current_exception();
            retryable = true;
        }
        catch (...)
        {
            error = std::current_exception();
            retryable = isRetryableException(std::current_exception());
        }

        if (!error)
            return part;

        bool part_is_broken = classifyAndRecordRestoreError(error, retryable, in_local_step);

        /// A failure of the destination is not a broken part: it is not detached and fails the `RESTORE`.
        if (part_is_broken && detach_if_broken)
        {
            mark_broken(error);
            return nullptr;
        }

        if (part_is_broken)
        {
            LOG_ERROR(log,
                      "Failed to restore part {} because it's broken. You can skip broken parts while restoring by setting "
                      "'restore_broken_parts_as_detached = true'",
                      part_name);
        }

        if (!retryable || (try_no + 1 == loading_parts_max_tries))
        {
            try
            {
                std::rethrow_exception(error);
            }
            catch (...)
            {
                if (Exception * e = current_exception_cast<Exception *>())
                    e->addMessage("while restoring part {} of table {}", part_name, getStorageID());
                throw;
            }
        }

        tryLogException(error, log,
                        fmt::format("Failed to load part {} at try {} with a retryable error. Will retry in {} ms", part_name, try_no, backoff_ms));

        std::this_thread::sleep_for(std::chrono::milliseconds(backoff_ms));
        backoff_ms = std::min(backoff_ms * 2, loading_parts_max_backoff_ms);
    }

    UNREACHABLE();
}

/// The date part of a string that a conversion to `Date` or `Date32` reads, such as `toDate` or `CAST`. Like
/// `ConvertThroughParsing::isAllRead`, they ignore the time of day after a space or `T` if the whole string is a
/// `DateTime64`. So `toDate('2024-02-29 25:00:00')` is `2024-02-29`, while `toDate('2024-02-2/')` is an error.
static std::string_view getDatePartOfDateText(std::string_view text)
{
    LocalDate date;
    ReadBufferFromString in(text);
    if (!tryReadDateText(date, in) || in.eof() || (*in.position() != ' ' && *in.position() != 'T'))
        return text;

    if (isDateTimeText(text))
        return text.substr(0, in.count());
    return text;
}

/// Whether the field is or contains a `Decimal` (also a `DateTime64` or `Time64`) value.
static bool containsDecimalField(const Field & value)
{
    switch (value.getType())
    {
        case Field::Types::Array:
            return std::ranges::any_of(value.safeGet<Array>(), containsDecimalField);
        case Field::Types::Tuple:
            return std::ranges::any_of(value.safeGet<Tuple>(), containsDecimalField);
        case Field::Types::Map:
            return std::ranges::any_of(value.safeGet<Map>(), containsDecimalField);
        default:
            return Field::isDecimal(value.getType());
    }
}

/// Converts one field of a partition value to the type of the partition key column.
///
/// Text parsing of the date and time types is lenient: a day or a time of day that does not exist rolls over
/// (`'2024-02-30'` is read as `2024-03-01`, `'2024-02-29 25:00:00'` as `2024-03-01 01:00:00`), and a value outside
/// the range of the type is clamped to its boundary or replaced with the zero date. Such a string would name another
/// partition, which a statement like `DROP PARTITION` would then remove. So it is parsed with the range checks of
/// `date_time_overflow_behavior = 'throw'`, and the date and time it spells must be the ones of the parsed value.
/// This also rejects a local time that does not exist in the time zone of a `DateTime` key because of a daylight
/// saving time shift (`'2024-03-31 02:30:00'` in `Europe/Berlin` is read as `01:30:00`): no row can have that value.
static Field convertPartitionFieldToType(const Field & value, const DataTypePtr & value_type, const DataTypePtr & type)
{
    const DataTypePtr nested_type = removeLowCardinalityAndNullable(type);
    const WhichDataType which(nested_type);
    if (value.getType() != Field::Types::String || !which.isDateOrDate32OrDateTimeOrDateTime64())
    {
        Field converted = convertFieldToTypeOrThrow(value, *type);

        /// A `Decimal`, `DateTime64` or `Time64` value is truncated to the scale of the key, so `.5009` of a
        /// `DateTime64(4)` value would name the `.500` partition of a `DateTime64(3)` key. The fields are checked,
        /// not the type, to also catch such a value in an `Array`, a `Tuple` or a `Dynamic`. Inside an `Array` or
        /// a `Tuple` only the strict conversion is used: the round trip cannot compare an element parsed from a string.
        if (containsDecimalField(value)
            && tryConvertFieldToTypeExact(value, *type, Field::isDecimal(value.getType()) ? value_type.get() : nullptr).isNull())
            throw Exception(ErrorCodes::INVALID_PARTITION_VALUE,
                            "Partition value {} of type {} is not a valid value of type {}: it is read as {}",
                            value, value_type ? value_type->getName() : value.getTypeName(), type->getName(), converted);

        return converted;
    }

    /// A time of day after a date is ignored the same way as by `toDate`.
    const String & text = value.safeGet<String>();
    const std::string_view literal = which.isDateOrDate32() ? getDatePartOfDateText(text) : std::string_view(text);

    FormatSettings format_settings;
    format_settings.date_time_overflow_behavior = FormatSettings::DateTimeOverflowBehavior::Throw;
    Field converted = convertFieldToTypeOrThrow(Field(literal), *type, nullptr, format_settings);

    auto column = nested_type->createColumn();
    column->insert(converted);
    WriteBufferFromOwnString parsed_text;
    nested_type->getDefaultSerialization()->serializeText(*column, 0, parsed_text, getDefaultFormatSettings());

    bool spells_parsed_value = true;
    if (which.isDateOrDate32())
    {
        /// The same reader as in the text parsing of `Date`, so it accepts every form the conversion accepted.
        LocalDate spelled;
        LocalDate parsed;
        ReadBufferFromString spelled_in(literal);
        ReadBufferFromString parsed_in(parsed_text.str());
        readDateText(spelled, spelled_in);
        readDateText(parsed, parsed_in);
        spells_parsed_value = spelled == parsed;
    }
    else
    {
        /// `DateTime` text parsing reads a broken-down `YYYY-MM-DD[ hh:mm:ss]` if the fifth character is not a digit,
        /// and a Unix timestamp otherwise, which is read as an integer and cannot roll over. A negative `DateTime64`
        /// timestamp such as `'-123.5'` is always read as a timestamp.
        auto is_digit_at = [&](size_t pos) { return pos < literal.size() && isNumericASCII(literal[pos]); };
        auto is_separator_at = [&](size_t pos) { return pos < literal.size() && !isNumericASCII(literal[pos]); };
        const bool is_broken_down = literal.size() > 4 && literal[0] != '-' && !isNumericASCII(literal[4]);
        const bool has_time = is_broken_down && literal.size() > 10 && (literal[10] == ' ' || literal[10] == 'T');
        if (is_broken_down)
        {
            /// The broken-down reader takes the characters at their positions without checking them, so `'2024-02-2/'`
            /// would be read as `2024-02-19` and `'20/4-03-01 00:00:00'` as `1994-03-01 00:00:00`, and the comparison
            /// below would agree with it.
            if (!is_digit_at(0) || !is_digit_at(1) || !is_digit_at(2) || !is_digit_at(3)
                || !is_digit_at(5) || !is_digit_at(6) || !is_separator_at(7) || !is_digit_at(8) || !is_digit_at(9)
                || (has_time && (!is_digit_at(11) || !is_digit_at(12) || !is_separator_at(13) || !is_digit_at(14)
                    || !is_digit_at(15) || !is_separator_at(16) || !is_digit_at(17) || !is_digit_at(18))))
                throw Exception(ErrorCodes::INVALID_PARTITION_VALUE,
                                "Partition value '{}' is not a valid value of type {}: expected a date and time "
                                "in the YYYY-MM-DD hh:mm:ss format",
                                literal, type->getName());

            /// Reads the date and the optional time of day; the fractional part of `DateTime64` is not compared.
            LocalDateTime spelled;
            LocalDateTime parsed;
            ReadBufferFromString spelled_in(literal);
            ReadBufferFromString parsed_in(parsed_text.str());
            readDateTimeText(spelled, spelled_in);
            readDateTimeText(parsed, parsed_in);
            spells_parsed_value = spelled == parsed;
        }

        if (which.isDateTime64())
        {
            /// `DateTime64` text parsing keeps `scale` fractional digits and ignores the rest, so on a `DateTime64(3)` key
            /// `'2024-02-19 00:00:00.5009'` would be read as `.500`.
            const UInt32 scale = assert_cast<const DataTypeDateTime64 &>(*nested_type).getScale();
            /// The date and time separators of a broken-down value may be `.` too, as in `'2024.02.19 00:00:00.500'`.
            const size_t dot = literal.find('.', is_broken_down ? (has_time ? 19 : 10) : 0);
            if (dot != String::npos)
                for (size_t pos = dot + 1 + scale; is_digit_at(pos); ++pos)
                    if (literal[pos] != '0')
                        spells_parsed_value = false;
        }
    }

    if (!spells_parsed_value)
        throw Exception(ErrorCodes::INVALID_PARTITION_VALUE,
                        "Partition value '{}' is not a valid value of type {}: it is read as {}",
                        text, type->getName(), parsed_text.str());

    return converted;
}

String MergeTreeData::getPartitionIDFromQuery(const ASTPtr & ast, ContextPtr local_context, const DataPartsLock * acquired_lock) const
{
    const auto & partition_ast = ast->as<ASTPartition &>();

    if (partition_ast.all)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Only Support DROP/DETACH/ATTACH PARTITION ALL currently");

    if (!partition_ast.value)
    {
        MergeTreePartInfo::validatePartitionID(partition_ast.id->clone(), format_version);
        return partition_ast.id->as<ASTLiteral>()->value.safeGet<String>();
    }
    size_t partition_ast_fields_count = 0;
    ASTPtr partition_value_ast = partition_ast.value->clone();
    if (!partition_ast.fields_count.has_value())
    {
        if (partition_value_ast->as<ASTLiteral>())
        {
            partition_ast_fields_count = 1;
        }
        else if (const auto * tuple_ast = partition_value_ast->as<ASTFunction>())
        {
            if (tuple_ast->name != "tuple")
            {
                if (isFunctionCast(tuple_ast))
                {
                    if (tuple_ast->arguments->as<ASTExpressionList>()->children.empty())
                    {
                        throw Exception(
                            ErrorCodes::INVALID_PARTITION_VALUE, "Expected tuple for complex partition key, got {}", tuple_ast->name);
                    }
                    auto first_arg = tuple_ast->arguments->as<ASTExpressionList>()->children.at(0);
                    const auto * inner_cast = first_arg->as<ASTFunction>();
                    while (isFunctionCast(inner_cast) && inner_cast->arguments && !inner_cast->arguments->children.empty())
                    {
                        first_arg = inner_cast->arguments->children.at(0);
                        inner_cast = first_arg->as<ASTFunction>();
                    }
                    if (const auto * inner_tuple = first_arg->as<ASTFunction>(); inner_tuple && inner_tuple->name == "tuple")
                    {
                        const auto * arguments_ast = inner_tuple->arguments->as<ASTExpressionList>();
                        if (arguments_ast)
                            partition_ast_fields_count = arguments_ast->children.size();
                        else
                            partition_ast_fields_count = 0;
                    }
                    else if (const auto * inner_literal_tuple = first_arg->as<ASTLiteral>(); inner_literal_tuple)
                    {
                        if (inner_literal_tuple->value.getType() == Field::Types::Tuple)
                            partition_ast_fields_count = inner_literal_tuple->value.safeGet<Tuple>().size();
                        else
                            partition_ast_fields_count = 1;
                    }
                    else
                    {
                        throw Exception(
                            ErrorCodes::INVALID_PARTITION_VALUE, "Expected tuple for complex partition key, got {}", tuple_ast->name);
                    }
                }
                else
                    throw Exception(ErrorCodes::INVALID_PARTITION_VALUE, "Expected tuple for complex partition key, got {}", tuple_ast->name);
            }
            else
            {
                const auto * arguments_ast = tuple_ast->arguments->as<ASTExpressionList>();
                if (arguments_ast)
                    partition_ast_fields_count = arguments_ast->children.size();
                else
                    partition_ast_fields_count = 0;
            }
        }
        else
        {
            throw Exception(
                ErrorCodes::INVALID_PARTITION_VALUE, "Expected literal or tuple for partition key, got {}", partition_value_ast->getID());
        }
    }
    else
    {
        partition_ast_fields_count = *partition_ast.fields_count;
    }

    if (format_version < MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING)
    {
        /// Month-partitioning specific - partition ID can be passed in the partition value.
        const auto * partition_lit = partition_ast.value->as<ASTLiteral>();
        if (partition_lit && partition_lit->value.getType() == Field::Types::String)
        {
            MergeTreePartInfo::validatePartitionID(partition_ast.value->clone(), format_version);
            return partition_lit->value.safeGet<String>();
        }
    }

    /// Re-parse partition key fields using the information about expected field types.
    auto metadata_snapshot = getInMemoryMetadataPtr(local_context, false);
    /// Existing parts hold partition values produced with the adjusted partition key (`modulo` becomes
    /// `moduloLegacy`, which can differ in signedness), so a value parsed here must use the same types.
    const auto adjusted_partition_key = MergeTreePartition::adjustPartitionKey(metadata_snapshot, local_context);
    const Block & key_sample_block = adjusted_partition_key.sample_block;
    size_t fields_count = key_sample_block.columns();
    if (partition_ast_fields_count != fields_count)
        throw Exception(ErrorCodes::INVALID_PARTITION_VALUE,
                        "Wrong number of fields in the partition expression: {}, must be: {}",
                        partition_ast_fields_count, fields_count);

    Row partition_row(fields_count);
    if (fields_count == 0)
    {
        /// Function tuple(...) requires at least one argument, so empty key is a special case
        chassert(!partition_ast_fields_count);
        const auto * function_ast = partition_value_ast->as<ASTFunction>();
        if (function_ast && function_ast->name == "tuple")
        {
            if (!function_ast->arguments)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected at least one argument in partition AST");
            if (!function_ast->arguments->children.empty())
                throw Exception(ErrorCodes::INVALID_PARTITION_VALUE, "Partition key is empty, expected 'tuple()' as partition key");
        }
        else
        {
            /// E.g. a cast of an empty tuple, produced by a substituted query parameter of type `Tuple()`. The value may be
            /// carried by a `Variant`/`Dynamic` or a `Nullable`; `NULL` is not an empty tuple.
            const auto partition_key_value = resolveActiveAlternative(evaluateConstantExpressionAsColumn(partition_value_ast, local_context));
            const auto partition_key_type = removeNullable(partition_key_value.getType());
            const auto * partition_key_tuple = typeid_cast<const DataTypeTuple *>(partition_key_type.get());
            if (partition_key_value.isNull() || !partition_key_tuple || !partition_key_tuple->getElements().empty())
                throw Exception(ErrorCodes::INVALID_PARTITION_VALUE, "Partition key is empty, expected 'tuple()' as partition key");
        }
    }
    else if (fields_count == 1)
    {
        if (auto * tuple = partition_value_ast->as<ASTFunction>(); tuple)
        {
            if (tuple->name == "tuple")
            {
                chassert(tuple->arguments);
                chassert(tuple->arguments->children.size() == 1);
                partition_value_ast = tuple->arguments->children[0];
            }
            else if (isFunctionCast(tuple))
            {
                chassert(tuple->arguments);
                chassert(tuple->arguments->children.size() == 2);
            }
            else
            {
                throw Exception(
                    ErrorCodes::INVALID_PARTITION_VALUE,
                    "Expected literal or tuple for partition key, got {}",
                    partition_value_ast->getID());
            }
        }
        /// Simple partition key, need to evaluate and cast
        auto [partition_key_value, partition_key_type] = evaluateConstantExpression(partition_value_ast, local_context);

        /// A cast of a one-element tuple (e.g. a substituted query parameter of type `Tuple(T)`)
        /// evaluates to a tuple; unwrap it, unless the partition key column itself is a tuple.
        if (partition_key_value.getType() == Field::Types::Tuple && !isTuple(key_sample_block.getByPosition(0).type))
        {
            Tuple tuple_value = partition_key_value.safeGet<Tuple>();
            if (tuple_value.size() != 1)
                throw Exception(ErrorCodes::INVALID_PARTITION_VALUE,
                                "Wrong number of fields in the partition expression: {}, must be: 1", tuple_value.size());
            partition_key_value = std::move(tuple_value[0]);
            const auto * tuple_type = typeid_cast<const DataTypeTuple *>(partition_key_type.get());
            partition_key_type = tuple_type ? tuple_type->getElement(0) : nullptr;
        }

        partition_row[0] = convertPartitionFieldToType(partition_key_value, partition_key_type, key_sample_block.getByPosition(0).type);
    }
    else
    {
        /// Complex key, need to evaluate, untuple and cast
        const auto [partition_key_value, partition_key_type] = evaluateConstantExpression(partition_value_ast, local_context);
        if (partition_key_value.getType() != Field::Types::Tuple)
            throw Exception(ErrorCodes::INVALID_PARTITION_VALUE,
                            "Expected tuple for complex partition key, got {}", partition_key_value.getTypeName());

        const Tuple & tuple = partition_key_value.safeGet<Tuple>();
        if (tuple.size() != fields_count)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Wrong number of fields in the partition expression: {}, must be: {}", tuple.size(), fields_count);

        const auto * tuple_type = typeid_cast<const DataTypeTuple *>(partition_key_type.get());
        for (size_t i = 0; i < fields_count; ++i)
            partition_row[i] = convertPartitionFieldToType(
                tuple[i], tuple_type ? tuple_type->getElement(i) : nullptr, key_sample_block.getByPosition(i).type);
    }

    MergeTreePartition partition(std::move(partition_row));
    String partition_id = partition.getID(*this);

    {
        DataPartPtr existing_part_in_partition;
        if (acquired_lock)
            existing_part_in_partition = getAnyPartInPartition(partition_id, *acquired_lock);
        else
            existing_part_in_partition = getAnyPartInPartition(partition_id, readLockParts());
        if (existing_part_in_partition && existing_part_in_partition->partition.value != partition.value)
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Parsed partition value {} does not match partition value {} "
                            "of the existing part {} with the same partition ID",
                            partition.serializeToString(key_sample_block),
                            existing_part_in_partition->partition.serializeToString(key_sample_block),
                            existing_part_in_partition->name);
        }
    }

    return partition_id;
}

DataPartsVector MergeTreeData::getVisibleDataPartsVector(ContextPtr local_context) const
{
    return getVisibleDataPartsVector(local_context->getCurrentTransaction());
}

std::tuple<RangesInDataPartsPtr, MergeTreeData::DataPartsVectorPtr>
MergeTreeData::getPossiblySharedVisibleDataPartsRanges(ContextPtr local_context) const
{
    auto shared_lock_holder = std::make_optional<DataPartsSharedLock>(readLockParts());
    std::optional<DataPartsLock> lock_holder;

    if (const auto * txn = local_context->getCurrentTransaction().get())
    {
        /// In case of transactions we cannot use shared version
        auto parts = getDataPartsVectorForInternalUsage({DataPartState::Active, DataPartState::Outdated}, *shared_lock_holder);

        /// At this point it is safe to release the lock
        shared_lock_holder.reset();

        filterVisibleDataParts(parts, txn->getSnapshot(), txn->tid);

        return std::make_tuple(
            std::make_shared<const RangesInDataParts>(parts),
            std::make_shared<const DataPartsVector>(std::move(parts))
        );
    }
    else
    {
        if (!shared_parts_list)
        {
            /// Convert read to write lock, and re-check the shared_parts_list
            shared_lock_holder.reset();
            lock_holder.emplace(data_parts_mutex, /*data_=*/ nullptr);

            if (!shared_parts_list)
            {
                auto parts = getDataPartsVectorForInternalUsage({DataPartState::Active}, *lock_holder);
                shared_ranges_in_parts = std::make_shared<const RangesInDataParts>(parts);
                shared_parts_list = std::make_shared<const DataPartsVector>(std::move(parts));
            }
        }
        return std::make_tuple(shared_ranges_in_parts, shared_parts_list);
    }
}

DataPartsVector MergeTreeData::getVisibleDataPartsVectorUnlocked(ContextPtr local_context, const DataPartsLock & lock) const
{
    DataPartsVector res;
    if (const auto * txn = local_context->getCurrentTransaction().get())
    {
        res = getDataPartsVectorForInternalUsage({DataPartState::Active, DataPartState::Outdated}, lock);
        filterVisibleDataParts(res, txn->getSnapshot(), txn->tid);
    }
    else
    {
        res = getDataPartsVectorForInternalUsage({DataPartState::Active}, lock);
    }
    return res;
}

MergeTreeData::DataPartsVector MergeTreeData::getVisibleDataPartsVector(const MergeTreeTransactionPtr & txn) const
{
    DataPartsVector res;
    if (txn)
    {
        res = getDataPartsVectorForInternalUsage({DataPartState::Active, DataPartState::Outdated});
        filterVisibleDataParts(res, txn->getSnapshot(), txn->tid);
    }
    else
    {
        res = getDataPartsVectorForInternalUsage();
    }
    return res;
}

MergeTreeData::DataPartsVector MergeTreeData::getVisibleDataPartsVector(CSN snapshot_version, TransactionID current_tid) const
{
    auto res = getDataPartsVectorForInternalUsage({DataPartState::Active, DataPartState::Outdated});
    filterVisibleDataParts(res, snapshot_version, current_tid);
    return res;
}

void MergeTreeData::filterVisibleDataParts(DataPartsVector & maybe_visible_parts, CSN snapshot_version, TransactionID current_tid) const
{
    [[maybe_unused]] size_t total_size = maybe_visible_parts.size();

    auto need_remove_pred = [snapshot_version, &current_tid](const DataPartPtr & part) -> bool
    { return !part->version->isVisible(snapshot_version, current_tid); };

    std::erase_if(maybe_visible_parts, need_remove_pred);
    [[maybe_unused]] size_t visible_size = maybe_visible_parts.size();

    LOG_TEST(log, "Got {} parts (of {}) visible in snapshot {} (TID {}): {}",
             visible_size, total_size, snapshot_version, current_tid, fmt::join(getPartsNames(maybe_visible_parts), ", "));
}

std::unordered_set<String> MergeTreeData::getPartitionIDsFromQuery(const ASTs & asts, ContextPtr local_context) const
{
    std::unordered_set<String> partition_ids;
    for (const auto & ast : asts)
        partition_ids.emplace(getPartitionIDFromQuery(ast, local_context));
    return partition_ids;
}

std::optional<std::set<String>> MergeTreeData::getPartitionIdsPrunedByPredicate(
    const ASTPtr & predicate,
    ContextPtr query_context,
    bool command_runs_in_background,
    std::unordered_set<String> * analyzed_partition_ids) const
{
    auto metadata_snapshot = getInMemoryMetadataPtr(query_context, false);
    if (!metadata_snapshot->hasPartitionKey())
        return std::nullopt;

    if (!query_context->getSettingsRef()[Setting::use_partition_pruning])
        return std::nullopt;

    /// A deferred set is evaluated independently by the pruning pass and by mutation execution.
    /// It can therefore produce a different partition set between those evaluations. This is
    /// also unsafe for foreground lightweight updates: their partition block numbers bound the
    /// parts that `updateLightweightImpl` reads, rather than merely serving as an optimization
    /// hint. Besides explicit subqueries, `IN` accepts tables and table functions; the analyzer
    /// turns all three forms into prepared sets. Conservatively leave such commands unpruned.
    ///
    /// A deferred set can also hide behind a column name: an `ALIAS` column may itself contain
    /// `partition_key IN some_table`, and the analysis below deliberately expands such columns
    /// against the storage (`collectSourceColumns` with `keep_alias_columns = false`), so the set
    /// still reaches `collectSets` while the raw predicate mentions only the column name. Follow
    /// an identifier into its column definition to see it. Only a read-time carrier is expanded:
    /// a stored `DEFAULT`/`MATERIALIZED` column is read as it was written, so its definition is
    /// not evaluated by either pass and following it would only lose pruning for a safe predicate.
    /// `EPHEMERAL` is followed for symmetry with the non-determinism check below. A column
    /// definition cannot reference itself, but keep the set of visited columns anyway, so that
    /// malformed metadata cannot make the recursion unbounded.
    const auto & columns_description = metadata_snapshot->getColumns();
    std::unordered_set<String> visited_columns;
    /// The parameters of the lambdas enclosing the node being visited. Inside a lambda body such a
    /// name shadows a storage column of the same name, so it must not be followed into that
    /// column's definition: e.g. `arrayExists(x -> x = 1, arr)` with `x ALIAS p IN keys`.
    std::vector<String> deferred_set_lambda_parameters;
    auto contains_deferred_set = [&](const ASTPtr & ast, const auto & self) -> bool
    {
        if (ast->as<ASTSubquery>())
            return true;

        /// Skip the parameter list of a lambda, which contains only identifiers, and visit the
        /// body, remembering the parameters it binds.
        if (const auto * function = ast->as<ASTFunction>();
            function && function->name == "lambda" && function->arguments && function->arguments->children.size() == 2)
        {
            const auto & arguments = function->arguments->children;
            const size_t enclosing_parameters = deferred_set_lambda_parameters.size();
            const auto & parameters = arguments[0];
            if (const auto * parameters_tuple = parameters->as<ASTFunction>(); parameters_tuple && parameters_tuple->arguments)
            {
                for (const auto & parameter : parameters_tuple->arguments->children)
                    if (const auto * parameter_identifier = parameter->as<ASTIdentifier>())
                        deferred_set_lambda_parameters.push_back(parameter_identifier->name());
            }
            else if (const auto * parameter_identifier = parameters->as<ASTIdentifier>())
            {
                deferred_set_lambda_parameters.push_back(parameter_identifier->name());
            }

            const bool body_contains_deferred_set = self(arguments[1], self);
            deferred_set_lambda_parameters.resize(enclosing_parameters);
            return body_contains_deferred_set;
        }

        if (const auto * function = ast->as<ASTFunction>(); function && function->arguments && isNameOfInFunction(function->name))
        {
            const auto & arguments = function->arguments->children;
            if (arguments.size() >= 2)
            {
                const auto & right_argument = arguments[1];
                /// A parsed `IN some_table` carries a plain `ASTIdentifier`, while an already
                /// resolved one carries an `ASTTableIdentifier`; both spellings have to be listed,
                /// because `IAST::as` is an exact-type cast rather than a `dynamic_cast`, and
                /// `MarkTableIdentifiersVisitor` rewrites the node in place - including inside a
                /// column default expression that the storage metadata keeps.
                ///
                /// Nothing else can stand there: a column of the storage (e.g. `x IN arr`) is not
                /// accepted in a mutation predicate or in a column default, because
                /// `AddDefaultDatabaseVisitor` qualifies such an identifier with the database as a
                /// table, so an identifier always names a table whose contents the analyzer turns
                /// into a prepared set.
                if (right_argument->as<ASTIdentifier>() || right_argument->as<ASTTableIdentifier>())
                    return true;

                /// A non-literal function in the right-hand side may be a table function. It is
                /// resolved to a prepared set by the analyzer, whereas literal tuples and arrays
                /// are always stable constant sets.
                auto is_literal_enumeration = [](const ASTPtr & node, const auto & literal_self) -> bool
                {
                    if (node->as<ASTLiteral>())
                        return true;

                    const auto * rhs_function = node->as<ASTFunction>();
                    if (!rhs_function || !rhs_function->arguments || (rhs_function->name != "tuple" && rhs_function->name != "array"))
                        return false;

                    return std::ranges::all_of(rhs_function->arguments->children, [&](const auto & child)
                    {
                        return literal_self(child, literal_self);
                    });
                };

                if (right_argument->as<ASTFunction>() && !is_literal_enumeration(right_argument, is_literal_enumeration))
                    return true;
            }
        }

        /// A name bound by an enclosing lambda is that lambda's parameter, or a subcolumn of it,
        /// and never a storage column - even if a column of the same name exists.
        if (const auto * identifier = ast->as<ASTIdentifier>(); identifier
            && (identifier->name_parts.empty()
                || std::ranges::find(deferred_set_lambda_parameters, identifier->name_parts.front()) == deferred_set_lambda_parameters.end()))
        {
            /// The identifier is the raw text of the predicate, not resolved yet, so the column can be
            /// spelled qualified (`table.column`, `database.table.column`) or addressed through a
            /// subcolumn (`column.subcolumn`), while `ColumnsDescription` is keyed by the bare storage
            /// name. A leading part matching the table name is not necessarily a qualifier either: the
            /// analyzer resolves `t.hit` as the subcolumn `hit` of a column named `t` before trying a
            /// table qualifier. So look up every contiguous range of the name parts: an accidental
            /// match with an unrelated column only costs a pruning opportunity.
            const auto & name_parts = identifier->name_parts;
            for (size_t begin = 0; begin < name_parts.size(); ++begin)
            {
                String column_name;
                for (size_t end = begin; end < name_parts.size(); ++end)
                {
                    if (end > begin)
                        column_name += ".";
                    column_name += name_parts[end];

                    if (!visited_columns.emplace(column_name).second)
                        continue;

                    const auto column_default = columns_description.getDefault(column_name);
                    if (!column_default || !column_default->expression)
                        continue;

                    if (column_default->kind != ColumnDefaultKind::Alias && column_default->kind != ColumnDefaultKind::Ephemeral)
                        continue;

                    /// The column definition is a separate expression: the lambdas of the predicate
                    /// do not bind any names in it.
                    std::vector<String> enclosing_lambda_parameters;
                    enclosing_lambda_parameters.swap(deferred_set_lambda_parameters);
                    const bool definition_contains_deferred_set = self(column_default->expression, self);
                    deferred_set_lambda_parameters.swap(enclosing_lambda_parameters);
                    if (definition_contains_deferred_set)
                        return true;
                }
            }
        }

        return std::ranges::any_of(ast->children, [&](const auto & child) { return self(child, self); });
    };
    if (contains_deferred_set(predicate, contains_deferred_set))
        return std::nullopt;

    /// A query-time non-deterministic constant (e.g. `now` or `today`) is folded to its
    /// submission-time value by this analysis, but the stored mutation re-evaluates it during
    /// the asynchronous execution - possibly much later, or on another replica. That happens
    /// when `allow_nondeterministic_mutations = 1` and the initiator did not rewrite the
    /// predicate to literals (`mutations_execute_nondeterministic_on_initiator = 0`). The two
    /// evaluations can disagree, and a partition matching only the execution-time value would
    /// be missing from the mutation scope and escape the mutation. The same holds for a
    /// foreground lightweight update, whose predicate is evaluated once more after this
    /// analysis. Prune only predicates built from deterministic functions; a predicate already
    /// rewritten to literals on the initiator passes this check naturally. A function unknown
    /// to the factory (e.g. a user-defined function) is conservatively treated as
    /// non-deterministic.
    /// A column definition is only followed once: the definitions form a directed acyclic graph,
    /// but a diamond-shaped one (`c2 ALIAS c1 + c1`, `c3 ALIAS c2 + c2`, ...) would otherwise be
    /// walked an exponential number of times. It doubles as a backstop against a cycle in
    /// hand-edited metadata.
    NameSet followed_column_definitions;
    /// The parameters of the lambdas enclosing the node being visited. A lambda keeps its
    /// parameters as plain identifiers in the AST, and inside its body such a name shadows a
    /// storage column of the same name, so it must not be mistaken for that column.
    std::vector<String> lambda_parameters;
    auto contains_nondeterministic_function = [&](const ASTPtr & ast, const auto & self) -> bool
    {
        if (const auto * function = ast->as<ASTFunction>())
        {
            /// Being deterministic for a lambda expression is completely determined by the
            /// contents of its definition, so just proceed to the body, remembering the
            /// parameters it binds. The parameter list itself contains only identifiers.
            if (function->name == "lambda")
            {
                if (function->arguments && function->arguments->children.size() == 2)
                {
                    const auto & arguments = function->arguments->children;
                    const size_t enclosing_parameters = lambda_parameters.size();
                    const auto & parameters = arguments[0];
                    if (const auto * parameters_tuple = parameters->as<ASTFunction>(); parameters_tuple && parameters_tuple->arguments)
                    {
                        for (const auto & parameter : parameters_tuple->arguments->children)
                            if (const auto * parameter_identifier = parameter->as<ASTIdentifier>())
                                lambda_parameters.push_back(parameter_identifier->name());
                    }
                    else if (const auto * parameter_identifier = parameters->as<ASTIdentifier>())
                    {
                        lambda_parameters.push_back(parameter_identifier->name());
                    }

                    const bool body_is_nondeterministic = self(arguments[1], self);
                    lambda_parameters.resize(enclosing_parameters);
                    return body_is_nondeterministic;
                }
            }
            else
            {
                if (!FunctionFactory::instance().has(function->name))
                    return true;

                if (!FunctionFactory::instance().get(function->name, query_context)->isDeterministic())
                    return true;
            }
        }

        /// A non-deterministic function can also hide inside a column's own expression. The analysis
        /// below resolves an `ALIAS` column against the storage - that is deliberate - so `now` inside
        /// such a definition is folded here just the same, while the asynchronous execution re-expands
        /// the definition and evaluates it again, later.
        ///
        /// Only a read-time carrier is re-expanded: `QueryAnalyzer` attaches an expression to `ALIAS`
        /// columns alone, while a stored `DEFAULT`/`MATERIALIZED` column is read as it was written, so
        /// its definition cannot diverge between this analysis and the execution and following it
        /// would only lose pruning for a perfectly safe predicate. `EPHEMERAL` is a computed carrier
        /// just like `ALIAS`, so it is followed for symmetry.
        if (const auto * identifier = ast->as<ASTIdentifier>())
        {
            /// The identifier is the raw text of the predicate, so the column can be spelled
            /// qualified (`db.table.column`) or addressed through a subcolumn (`column.subcolumn`),
            /// while `getDefault` is keyed by the bare storage column name. Look up every
            /// contiguous range of the name parts: an accidental match with an unrelated column of
            /// that name only costs a pruning opportunity, whereas a miss hides the very expression
            /// this check exists to find.
            /// A name bound by an enclosing lambda (`arrayExists(x -> x = 1, arr)`) is that lambda's
            /// parameter, or a subcolumn of it, and never a storage column - even if a column of the
            /// same name exists.
            const auto & name_parts = identifier->name_parts;
            const bool is_lambda_parameter = !name_parts.empty()
                && std::ranges::find(lambda_parameters, name_parts.front()) != lambda_parameters.end();
            for (size_t begin = 0; !is_lambda_parameter && begin < name_parts.size(); ++begin)
            {
                String candidate;
                for (size_t end = begin; end < name_parts.size(); ++end)
                {
                    if (end > begin)
                        candidate += ".";
                    candidate += name_parts[end];

                    if (!followed_column_definitions.emplace(candidate).second)
                        continue;

                    auto column_default = metadata_snapshot->getColumns().getDefault(candidate);
                    if (!column_default || !column_default->expression)
                        continue;

                    if (column_default->kind != ColumnDefaultKind::Alias && column_default->kind != ColumnDefaultKind::Ephemeral)
                        continue;

                    /// A column definition is authored at table scope, so an identifier inside it is a
                    /// storage column even when a lambda of the predicate binds that name.
                    std::vector<String> enclosing_lambda_parameters;
                    lambda_parameters.swap(enclosing_lambda_parameters);
                    const bool definition_is_nondeterministic = self(column_default->expression, self);
                    lambda_parameters.swap(enclosing_lambda_parameters);

                    if (definition_is_nondeterministic)
                        return true;
                }
            }
        }

        return std::ranges::any_of(ast->children, [&](const auto & child) { return self(child, self); });
    };
    if (contains_nondeterministic_function(predicate, contains_nondeterministic_function))
        return std::nullopt;

    auto predicate_clone = predicate->clone();

    /// The analysis must accept everything the mutation itself accepts, so it has to run in the
    /// same context the commands will be interpreted in. An ALTER mutation does not run with the
    /// submitting session's context: the background worker builds a fresh context from the
    /// background context (`MutatePlainMergeTreeTask::createTaskContext`,
    /// `MutateFromLogEntryTask::prepare`), so session-only settings do not propagate to the
    /// execution. Derive the analysis context the same way, so that the pruning analysis and the
    /// asynchronous execution cannot diverge. A lightweight update, on the contrary, interprets
    /// its commands in the foreground with the submitting context
    /// (`MergeTreeData::updateLightweightImpl`), where the session settings and the current
    /// database do apply: unlike ALTER commands, which `InterpreterAlterQuery` qualifies with
    /// `AddDefaultDatabaseVisitor`, its predicate may reference tables without a database, so
    /// analyzing it in the background context (which has no current database) would reject
    /// a predicate the update itself accepts.
    ContextMutablePtr execution_context;
    if (command_runs_in_background)
    {
        execution_context = Context::createCopy(getContext()->getBackgroundContext());
        execution_context->makeQueryContextForMutate(*getSettings());
        /// The analysis runs on behalf of the submitting query, so its table locks share that query's key.
        execution_context->setInitialQueryId(query_context->getInitialQueryId());
    }
    else
    {
        /// The analysis below resolves the predicate against a `TableNode`, which takes a storage
        /// snapshot and may cache it for the whole query. The lightweight update discards it with
        /// `discardSharedStorageSnapshot` before reading, see `StorageReplicatedMergeTree::updateLightweight`.
        execution_context = Context::createCopy(query_context);
    }
    /// Read table names as written, like `MutationsInterpreter` does for the commands.
    execution_context->setAllowCompoundTableIdentifierQualification(false);

    /// The predicate comes from a serialized mutation command that was re-parsed, so its set
    /// operations (`UNION`/`INTERSECT`/`EXCEPT`) are not normalized yet and the analyzer would
    /// reject them with "UNION mode UNION_DEFAULT must be normalized". Normalize them exactly as
    /// the mutation execution path does in `getPartitionAndPredicateExpressionForMutationCommand`.
    normalizeSetOperations(predicate_clone, execution_context);

    /// Some predicate shapes (e.g. qualified column names) resolve only under the query-tree
    /// analyzer.
    std::optional<ActionsDAG> actions_dag;
    const ActionsDAG::Node * predicate_node = nullptr;

    {
        auto expression = buildQueryTree(predicate_clone, execution_context);

        /// Resolve against the real storage, so that its columns (including `ALIAS` and
        /// `EPHEMERAL`), subcolumns and virtual columns (e.g. `_part`, `_partition_id`)
        /// are visible, just like during the mutation execution.
        /// The snapshot carries no parts: the analysis reads the active parts itself below.
        auto storage = std::const_pointer_cast<IStorage>(shared_from_this());
        auto table_lock = storage->lockForShare(
            execution_context->getInitialQueryId(), execution_context->getSettingsRef()[Setting::lock_acquire_timeout]);
        const auto table_metadata = getInMemoryMetadataPtr(execution_context, /*bypass_metadata_cache=*/ false);
        auto table_expression = std::make_shared<TableNode>(
            std::move(storage), std::move(table_lock), getStorageSnapshotWithoutData(table_metadata, execution_context));

        QueryAnalyzer analyzer(false);
        analyzer.resolveConstantExpression(expression, table_expression, execution_context);

        GlobalPlannerContextPtr global_planner_context
            = std::make_shared<GlobalPlannerContext>(nullptr, nullptr, nullptr, FiltersForTableExpressionMap{});
        auto planner_context = std::make_shared<PlannerContext>(execution_context, global_planner_context, SelectQueryOptions{});

        collectSourceColumns(expression, planner_context, /*keep_alias_columns=*/ false);
        collectSets(expression, *planner_context);

        /// The DAG below uses plain column names, so a stored column named like a predicate function (e.g. `toYYYYMM(d)`)
        /// would be merged into that function node: `KeyCondition` cannot tell them apart, and the build fails if types differ.
        QueryTreeNodeToName node_to_name;
        calculateActionNodeName(expression, *planner_context, node_to_name, /*use_column_identifier_as_action_node_name=*/ false);
        const auto & columns = metadata_snapshot->getColumns();
        for (const auto & [node, name] : node_to_name)
            if (node->getNodeType() == QueryTreeNodeType::FUNCTION && columns.has(name))
                return std::nullopt;

        ColumnNodePtrWithLocalHashSet empty_correlated_columns_set;
        /// Use plain column names for the DAG inputs (instead of planner column identifiers
        /// like `__table1.x`), so that `PartitionPruner` can match them against the partition
        /// key expression columns.
        auto [actions, correlated_subtrees] = buildActionsDAGFromExpressionNode(
            expression,
            /*input_columns=*/ {},
            planner_context,
            empty_correlated_columns_set,
            /*use_column_identifier_as_action_node_name=*/ false);
        correlated_subtrees.assertEmpty("in a mutation predicate");

        /// Plan the subqueries, so that `KeyCondition` can build the sets for `IN (SELECT ...)`.
        auto subquery_options = SelectQueryOptions{}.subquery();
        for (auto & subquery : planner_context->getPreparedSets().getSubqueries())
        {
            auto query_tree = subquery->detachQueryTree();
            createUniqueAliasesIfNecessary(query_tree, execution_context);
            /// The `Planner` mutates the options it is given (see `Planner::markDistributedPlanContext`),
            /// so each subquery gets its own copy and cannot affect the planning of its siblings.
            SelectQueryOptions current_subquery_options = subquery_options;
            Planner subquery_planner(
                query_tree,
                current_subquery_options,
                std::make_shared<GlobalPlannerContext>(nullptr, nullptr, nullptr, FiltersForTableExpressionMap{}));
            subquery_planner.buildQueryPlanIfNeeded();

            auto subquery_plan = std::move(subquery_planner).extractQueryPlan();
            subquery->setQueryPlan(std::make_unique<QueryPlan>(std::move(subquery_plan)));
        }

        actions_dag.emplace(std::move(actions));
        if (actions_dag->getOutputs().size() != 1)
            return std::nullopt;
        predicate_node = actions_dag->getOutputs().front();
    }

    if (!predicate_node)
        return std::nullopt;

    ActionsDAGWithInversionPushDown inverted_dag(predicate_node, execution_context, /* boolean_context */ true);

    PartitionPruner partition_pruner(
        metadata_snapshot,
        inverted_dag,
        execution_context,
        false /* strict */);

    if (partition_pruner.isUseless())
        return std::nullopt;

    DataPartsVector active_parts;
    {
        auto lock = readLockParts();
        active_parts = getDataPartsVectorForInternalUsage({DataPartState::Active}, lock);
    }

    std::set<String> affected_partition_ids;
    for (const auto & part : active_parts)
    {
        if (part->info.getPartitionId().starts_with(MergeTreePartInfo::PATCH_PART_PREFIX))
            continue;

        if (analyzed_partition_ids)
            analyzed_partition_ids->insert(part->info.getPartitionId());

        /** The partition value decides, not the part: an empty part - the state a delete-all
          * mutation or a `TTL` expiry leaves behind until the cleanup thread removes it - would
          * otherwise prune its whole partition out of the mutation while ruling it analyzed, which
          * also keeps `allocateBlockNumbersInAffectedPartitions` from widening the scope with the
          * partitions only ZooKeeper knows. Rows another replica acknowledged in that partition
          * would then survive the mutation on every replica.
          */
        if (!partition_pruner.canPartitionBePruned(*part))
            affected_partition_ids.insert(part->info.getPartitionId());
    }

    LOG_DEBUG(log, "Mutation partition pruning: {} partition(s) affected for predicate '{}'",
        affected_partition_ids.size(), predicate->formatForErrorMessage());

    return affected_partition_ids;
}

std::optional<std::set<String>> MergeTreeData::getPartitionIdsAffectedByCommands(
    const MutationCommands & commands,
    ContextPtr query_context,
    bool commands_run_in_background,
    std::unordered_set<String> * analyzed_partition_ids) const
{
    std::set<String> affected_partition_ids;
    bool optimize_with_pruning = query_context->getSettingsRef()[Setting::optimize_mutations_with_partition_pruning];

    /// Each pruned command analyzes its own snapshot of the local parts, taken at a slightly
    /// different time. A partition counts as analyzed only if every pruned command has seen it,
    /// so the per-command sets are intersected.
    bool has_analyzed_partition_ids = false;

    for (const auto & command : commands)
    {
        auto alter = command.ast();
        if (alter && alter->partitions)
        {
            for (const auto & partition_ast : alter->partitions->children)
            {
                affected_partition_ids.insert(
                    getPartitionIDFromQuery(partition_ast, query_context)
                );
            }
        }
        else if (alter && alter->partition)
        {
            affected_partition_ids.insert(
                getPartitionIDFromQuery(ASTPtr(alter->partition), query_context)
            );
        }
        else if (optimize_with_pruning && alter && alter->predicate)
        {
            std::unordered_set<String> command_analyzed_partition_ids;
            auto pruned = getPartitionIdsPrunedByPredicate(
                ASTPtr(alter->predicate),
                query_context,
                commands_run_in_background,
                analyzed_partition_ids ? &command_analyzed_partition_ids : nullptr);
            if (!pruned.has_value())
            {
                /// Pruning was not possible, fall back to all partitions
                return std::nullopt;
            }
            affected_partition_ids.insert(pruned->begin(), pruned->end());

            if (analyzed_partition_ids)
            {
                if (!has_analyzed_partition_ids)
                {
                    *analyzed_partition_ids = std::move(command_analyzed_partition_ids);
                    has_analyzed_partition_ids = true;
                }
                else
                {
                    std::erase_if(*analyzed_partition_ids, [&](const String & partition_id)
                    {
                        return !command_analyzed_partition_ids.contains(partition_id);
                    });
                }
            }
        }
        else
        {
            /// No partition and no predicate (e.g. MATERIALIZE_TTL) - affects all partitions
            return std::nullopt;
        }
    }

    return affected_partition_ids;
}

std::unordered_set<String> MergeTreeData::getAllPartitionIds() const
{
    auto lock = readLockParts();
    std::unordered_set<String> res;
    std::string_view prev_id;
    for (const auto & part : getDataPartsStateRange(DataPartState::Active))
    {
        if (prev_id == part->info.getPartitionId())
            continue;

        res.insert(part->info.getPartitionId());
        prev_id = part->info.getPartitionId();
    }
    return res;
}

namespace
{

/// Test-only instrumentation, a no-op unless the `slowdown_system_parts_enumeration` failpoint
/// is enabled, and even then it only affects the tables with a special name prefix, so that the
/// tests using the failpoint do not affect concurrent queries over the tables of other tests.
/// When active, the parts-snapshot walks below sleep on every enumerated element and poll
/// `need_stop` on every element instead of every 8192, so a test with a fixture of a reasonable
/// size can prove with a timed assertion that the walk itself honors `need_stop` (reaching the
/// regular polling cadence would require a fixture with many thousands of parts).
bool isPartsSnapshotSlowdownActive([[maybe_unused]] const StorageID & storage_id)
{
    bool active = false;
    fiu_do_on(FailPoints::slowdown_system_parts_enumeration,
    {
        active = storage_id.table_name.starts_with("t_slowdown_system_parts_snap");
    });
    return active;
}

void sleepForPartsSnapshotSlowdown()
{
    ProfileEvents::increment(ProfileEvents::SystemPartsEnumerationSlowdownSleeps);
    sleepForMilliseconds(500);
}

}

MergeTreeData::DataPartsVector MergeTreeData::getDataPartsVectorForInternalUsage(const DataPartStates & affordable_states, const DataPartsKinds & affordable_kinds, const DataPartsAnyLock & /*lock*/, DataPartStateVector * out_states, const std::function<bool()> & need_stop) const
{
    DataPartsVector res;
    DataPartsVector buf;
    bool stopped = false;
    const bool slowdown = isPartsSnapshotSlowdownActive(getStorageID());

    for (auto state : affordable_states)
    {
        for (auto kind : affordable_kinds)
        {
            auto range = getDataPartsStateRange(state, kind);
            std::swap(buf, res);
            res.clear();

            if (need_stop || slowdown)
            {
                /// Merge manually instead of std::merge to be able to check `need_stop`
                /// periodically during the walk (the ranges can be arbitrarily large).
                auto it = range.begin();
                auto buf_it = buf.begin();
                size_t counter = 0;
                while (it != range.end() || buf_it != buf.end())
                {
                    ++counter;
                    if (slowdown)
                        sleepForPartsSnapshotSlowdown();
                    if (need_stop && (slowdown || 0 == counter % 8192) && need_stop())
                    {
                        stopped = true;
                        break;
                    }

                    if (it == range.end())
                        res.push_back(*buf_it++);
                    else if (buf_it == buf.end() || !LessDataPart()(*buf_it, *it))
                        res.push_back(*it++);
                    else
                        res.push_back(*buf_it++);
                }
            }
            else
            {
                std::merge(range.begin(), range.end(), buf.begin(), buf.end(), std::back_inserter(res), LessDataPart());
            }

            if (stopped)
                break;
        }

        if (stopped)
            break;
    }

    if (out_states != nullptr)
    {
        out_states->resize(res.size());
        for (size_t i = 0; i < res.size(); ++i)
            (*out_states)[i] = res[i]->getState();
    }

    return res;
}

MergeTreeData::DataPartsVector MergeTreeData::getDataPartsVectorForInternalUsage(const DataPartStates & affordable_states, const DataPartsKinds & affordable_kinds, DataPartStateVector * out_states, const std::function<bool()> & need_stop) const
{
    auto lock = readLockParts();
    return getDataPartsVectorForInternalUsage(affordable_states, affordable_kinds, lock, out_states, need_stop);
}

DataPartsVector MergeTreeData::getDataPartsVectorForInternalUsage(const DataPartStates & affordable_states, const DataPartsAnyLock & lock, DataPartStateVector * out_states) const
{
    return getDataPartsVectorForInternalUsage(affordable_states, {DataPartKind::Regular}, lock, out_states);
}

MergeTreeData::DataPartsVector MergeTreeData::getDataPartsVectorForInternalUsage(const DataPartStates & affordable_states, DataPartStateVector * out_states) const
{
    auto lock = readLockParts();
    return getDataPartsVectorForInternalUsage(affordable_states, {DataPartKind::Regular}, lock, out_states);
}

DataPartsVector MergeTreeData::getPatchPartsVectorForInternalUsage(const DataPartStates & affordable_states, const DataPartsLock & lock, DataPartStateVector * out_states) const
{
    return getDataPartsVectorForInternalUsage(affordable_states, {DataPartKind::Patch}, lock, out_states);
}

DataPartsVector MergeTreeData::getPatchPartsVectorForInternalUsage(const DataPartStates & affordable_states, DataPartStateVector * out_states) const
{
    auto lock = readLockParts();
    return getDataPartsVectorForInternalUsage(affordable_states, {DataPartKind::Patch}, lock, out_states);
}

DataPartsVector MergeTreeData::getPatchPartsVectorForInternalUsage() const
{
    auto lock = readLockParts();
    return getDataPartsVectorForInternalUsage({DataPartState::Active}, {DataPartKind::Patch}, lock);
}

DataPartsVector MergeTreeData::getPatchPartsVectorForPartition(const String & partition_id, const DataPartsAnyLock & /*lock*/) const
{
    DataPartsVector res;
    auto range = getDataPartsStateRange(DataPartState::Active, DataPartKind::Patch);

    for (const auto & part : range)
    {
        if (isPatchForPartition(part->info, partition_id))
            res.push_back(part);
    }

    return res;
}

DataPartsVector MergeTreeData::getPatchPartsVectorForPartition(const String & partition_id) const
{
    auto lock = readLockParts();
    return getPatchPartsVectorForPartition(partition_id, lock);
}

MergeTreeData::ProjectionPartsVector MergeTreeData::getProjectionPartsVectorForInternalUsage(const DataPartStates & affordable_states, DataPartStateVector * out_states, const std::function<bool()> & need_stop) const
{
    auto lock = readLockParts();
    ProjectionPartsVector res;
    size_t counter = 0;
    bool stopped = false;
    const bool slowdown = isPartsSnapshotSlowdownActive(getStorageID());
    for (auto state : affordable_states)
    {
        auto range = getDataPartsStateRange(state);
        for (const auto & part : range)
        {
            ++counter;
            if (slowdown)
                sleepForPartsSnapshotSlowdown();
            if (need_stop && (slowdown || 0 == counter % 8192) && need_stop())
            {
                stopped = true;
                break;
            }

            res.data_parts.push_back(part);
            for (const auto & [_, projection_part] : part->getProjectionParts())
                res.projection_parts.push_back(projection_part);
        }

        if (stopped)
            break;
    }

    if (out_states != nullptr)
    {
        out_states->resize(res.projection_parts.size());
        for (size_t i = 0; i < res.projection_parts.size(); ++i)
            (*out_states)[i] = res.projection_parts[i]->getParentPart()->getState();
    }

    return res;
}

MergeTreeData::DataPartsVector MergeTreeData::getAllDataPartsVector(MergeTreeData::DataPartStateVector * out_states, const std::function<bool()> & need_stop) const
{
    DataPartsVector res;
    auto lock = readLockParts();
    const bool slowdown = isPartsSnapshotSlowdownActive(getStorageID());
    if (need_stop || slowdown)
    {
        res.reserve(data_parts_by_info.size());
        size_t counter = 0;
        for (const auto & part : data_parts_by_info)
        {
            ++counter;
            if (slowdown)
                sleepForPartsSnapshotSlowdown();
            if (need_stop && (slowdown || 0 == counter % 8192) && need_stop())
                break;
            res.push_back(part);
        }
    }
    else
    {
        res.assign(data_parts_by_info.begin(), data_parts_by_info.end());
    }
    if (out_states != nullptr)
    {
        out_states->resize(res.size());
        for (size_t i = 0; i < res.size(); ++i)
            (*out_states)[i] = res[i]->getState();
    }

    return res;
}

size_t MergeTreeData::getAllPartsCount() const
{
    auto lock = readLockParts();
    return data_parts_by_info.size();
}

size_t MergeTreeData::getTotalMarksCount() const
{
    size_t total_marks = 0;
    auto lock = readLockParts();
    for (const auto & part : data_parts_by_info)
    {
        total_marks += part->getMarksCount();
    }
    return total_marks;
}

bool MergeTreeData::supportsLightweightDelete() const
{
    auto lock = readLockParts();
    for (const auto & part : data_parts_by_info)
    {
        if (part->getState() == MergeTreeDataPartState::Outdated
            || part->getState() == MergeTreeDataPartState::Deleting)
            continue;

        if (!part->supportLightweightDeleteMutate())
            return false;
    }
    return true;
}

bool MergeTreeData::hasProjection() const
{
    auto lock = readLockParts();
    for (const auto & part : data_parts_by_info)
    {
        if (part->getState() == MergeTreeDataPartState::Outdated
            || part->getState() == MergeTreeDataPartState::Deleting)
            continue;

        if (part->hasProjection())
            return true;
    }
    return false;
}

bool MergeTreeData::areAsynchronousInsertsEnabled() const
{
    return (*getSettings())[MergeTreeSetting::async_insert];
}

MergeTreeData::ProjectionPartsVector MergeTreeData::getAllProjectionPartsVector(MergeTreeData::DataPartStateVector * out_states, const std::function<bool()> & need_stop) const
{
    ProjectionPartsVector res;
    auto lock = readLockParts();
    size_t counter = 0;
    const bool slowdown = isPartsSnapshotSlowdownActive(getStorageID());
    for (const auto & part : data_parts_by_info)
    {
        ++counter;
        if (slowdown)
            sleepForPartsSnapshotSlowdown();
        if (need_stop && (slowdown || 0 == counter % 8192) && need_stop())
            break;

        res.data_parts.push_back(part);
        for (const auto & [p_name, projection_part] : part->getProjectionParts())
            res.projection_parts.push_back(projection_part);
    }

    if (out_states != nullptr)
    {
        out_states->resize(res.projection_parts.size());
        for (size_t i = 0; i < res.projection_parts.size(); ++i)
            (*out_states)[i] = res.projection_parts[i]->getParentPart()->getState();
    }
    return res;
}

DetachedPartsInfo MergeTreeData::getDetachedParts() const
{
    auto component_guard = Coordination::setCurrentComponent("MergeTreeData::getDetachedParts");
    DetachedPartsInfo res;

    for (const auto & disk : getDisks())
    {
        /// While it is possible to have detached parts on readonly/write-once disks
        /// (if they were produced on another machine, where it wasn't readonly)
        /// to avoid wasting resources for slow disks, avoid trying to enumerate them.
        if (disk->isBroken() || disk->isReadOnly() || disk->isWriteOnce())
            continue;

        String detached_path = pathToGenericString(fs::path(relative_data_path) / DETACHED_DIR_NAME);

        /// Note: we don't care about TOCTOU issue here.
        if (disk->existsDirectory(detached_path))
        {
            for (auto it = disk->iterateDirectory(detached_path); it->isValid(); it->next())
            {
                res.push_back(DetachedPartInfo::parseDetachedPartName(disk, it->name(), format_version));
            }
        }
    }
    return res;
}

void MergeTreeData::validateDetachedPartName(const String & name)
{
    if (name.empty())
        throw DB::Exception(ErrorCodes::BAD_DATA_PART_NAME, "Empty part name");

    if (name.contains('/') || name == "." || name == "..")
        throw DB::Exception(ErrorCodes::INCORRECT_FILE_NAME, "Invalid part name '{}'", name);

    if (startsWith(name, "attaching_") || startsWith(name, "deleting_"))
        throw DB::Exception(ErrorCodes::BAD_DATA_PART_NAME, "Cannot drop part {}: "
                            "most likely it is used by another DROP or ATTACH query.", name);
}

void MergeTreeData::assertLeaseFreshForDetachedOperation(
    std::string_view action,
    const String & dir_name,
    std::optional<UInt64> admission_epoch,
    const DetachedNamespaceRollback * rollback) const
{
    bool lease_is_fresh = mayMutateSharedStorage();
    fiu_do_on(FailPoints::merge_tree_leader_election_stale_lease_detached_ddl, { lease_is_fresh = false; });

    /// Test hook: fail only after this command already made at least one permanent change to the
    /// shared `detached/` namespace, which is exactly the window the rollback journal closes.
    if (rollback && rollback->recordedChanges() > 0)
    {
        fiu_do_on(FailPoints::merge_tree_leader_election_stale_lease_mid_detached_mutation,
        {
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                "Simulated leadership loss in the middle of changing the detached namespace (leader_election)");
        });
    }

    if (!lease_is_fresh)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
            "The leader lease was not renewed within the session timeout; refusing to {} detached part "
            "directory {} as a possibly stale leader",
            action, dir_name);

    /// A fresh lease is not sufficient: leadership may have been lost and reacquired since this
    /// command was admitted, in which case the detached namespace now belongs to a newer epoch
    /// (see the header). The command would be rejected by its own publish fence anyway, so refuse
    /// before making the permanent change instead of after.
    if (admission_epoch.has_value())
        assertWritableLeaderAtEpoch(*admission_epoch);
}

void MergeTreeData::dropDetached(
    const ASTPtr & partition, bool part, bool part_like, ContextPtr local_context, std::optional<UInt64> admission_epoch)
{
    PartsTemporaryRename renamed_parts(*this, DETACHED_DIR_NAME);
    /// The `deleting_` renames are taken back only while this node holds the lease in the epoch of the command.
    if (admission_epoch)
        renamed_parts.fenceRollbackByEpoch(*admission_epoch);

    if (part_like)
    {
        const auto pattern = getPartNameFromAST(partition);
        const OptimizedRegularExpression regexp(
            likePatternToRegexp(pattern), OptimizedRegularExpression::RE_NO_CAPTURE | OptimizedRegularExpression::RE_DOT_NL);
        for (const auto & part_info : getDetachedParts())
        {
            /// Do not interfere with concurrent ATTACH or DROP operations, even for LIKE '%'.
            if (startsWith(part_info.dir_name, "attaching_") || startsWith(part_info.dir_name, "deleting_"))
                continue;
            if (regexp.match(part_info.dir_name))
            {
                validateDetachedPartName(part_info.dir_name);
                renamed_parts.addPart(part_info.dir_name, part_info.dir_name, "deleting_" + part_info.dir_name, part_info.disk);
            }
        }
    }
    else if (part)
    {
        String part_name = getPartNameFromAST(partition);
        validateDetachedPartName(part_name);
        auto disk = getDiskForDetachedPart(part_name);
        renamed_parts.addPart(part_name, part_name, "deleting_" + part_name, disk);
    }
    else
    {
        String partition_id;
        bool all = partition->as<ASTPartition>()->all;
        if (!all)
            partition_id = getPartitionIDFromQuery(partition, local_context);
        DetachedPartsInfo detached_parts = getDetachedParts();
        for (const auto & part_info : detached_parts)
            if (part_info.valid_name && (all || part_info.getPartitionId() == partition_id)
                && part_info.prefix != "attaching" && part_info.prefix != "deleting")
                renamed_parts.addPart(part_info.dir_name, part_info.dir_name, "deleting_" + part_info.dir_name, part_info.disk);
    }

    LOG_DEBUG(log, "Will drop {} detached parts.", renamed_parts.old_and_new_names.size());

    /// Re-fence right before each shared-storage side effect: the admission-level check in
    /// `alterPartition` may have passed long ago (partition resolution and the detached-parts scan
    /// above take arbitrary time), and the lease can go stale in the middle of the batch. A stale
    /// leader must not keep moving shared `detached/` directories under the `deleting_` prefix,
    /// which the detached-part scans skip. A failure here (or below) leaves the temporary
    /// `deleting_` renames done so far to be rolled back by the `PartsTemporaryRename` destructor,
    /// which does that only while this node still holds the lease in the epoch of the command: a node
    /// that has lost it leaves the directories under the `deleting_` names (see `fenceRollbackByEpoch`).
    renamed_parts.tryRenameAll([&](size_t index, const String & old_dir)
    {
        /// Test hook: the lease goes stale after the batch already renamed a directory.
        if (index > 0)
            fiu_do_on(FailPoints::merge_tree_leader_election_stale_lease_mid_detached_rename,
            {
                throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                    "Simulated leadership loss in the middle of renaming detached part directories (leader_election)");
            });
        assertLeaseFreshForDetachedOperation("rename for deletion", old_dir, admission_epoch);
    });

    Names dropped_so_far;
    for (auto & [_, old_dir, new_dir, disk] : renamed_parts.old_and_new_names)
    {
        /// The deletion is irreversible, so re-check the lease before EACH removed directory:
        /// once the lease goes stale mid-sequence, the remaining (still renamed) directories are
        /// not deleted by a possibly stale leader. They are renamed back if the command fails for
        /// another reason, and left under the `deleting_` names if the lease is lost.
        ///
        /// Unlike `ATTACH PARTITION`, a partially executed `DROP DETACHED` cannot be undone: the
        /// directories already deleted are gone. Name them in the exception so that the operator
        /// is not left guessing which half of the command took effect.
        try
        {
            assertLeaseFreshForDetachedOperation("drop", old_dir, admission_epoch);
        }
        catch (Exception & e)
        {
            if (!dropped_so_far.empty())
                e.addMessage("{} detached part directories were already dropped and cannot be restored: {}",
                    dropped_so_far.size(), fmt::join(dropped_so_far, ", "));
            throw;
        }

        bool keep_shared = removeDetachedPart(disk, pathToGenericString(fs::path(relative_data_path) / DETACHED_DIR_NAME / new_dir / ""), old_dir);
        LOG_DEBUG(log, "Dropped detached part {}, keep shared data: {}", old_dir, keep_shared);
        dropped_so_far.push_back(old_dir);
        old_dir.clear();
    }
}

void MergeTreeData::optimizeDryRun(
    const Names & part_names,
    const StorageMetadataPtr & metadata_snapshot,
    bool deduplicate,
    const Names & deduplicate_by_columns,
    bool cleanup,
    ContextPtr local_context)
{
    /// DRY RUN PARTS executes a real merge task, bypassing StorageMergeTree::optimize's guard.
    /// `InterpreterOptimizeQuery` calls this directly, so neither `assertNotReadonly` nor the
    /// admission-epoch fence of a regular `OPTIMIZE` runs. The merge writes a temporary part on
    /// the table's disks and commits its storage transaction there — for a `leader_election`
    /// table those disks are shared, so a follower (or a leader that lost and reacquired the
    /// lease mid-command) would write into shared storage outside the admitted epoch. There is no
    /// node-local scratch path for it yet, so fail closed and reject the command outright.
    if ((*getSettings())[MergeTreeSetting::leader_election])
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                        "OPTIMIZE ... DRY RUN is not supported under `leader_election`: it would write a temporary "
                        "merged part into shared storage outside the leadership fence. Use a regular OPTIMIZE on the leader.");

    checkUniqueKeyOptimizeIsPossible(*metadata_snapshot, deduplicate);

    if (part_names.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "OPTIMIZE DRY RUN requires at least one part name");

    auto component_guard = Coordination::setCurrentComponent("MergeTreeData::optimizeDryRun");
    auto table_lock = lockForShare(local_context->getCurrentQueryId(), local_context->getSettingsRef()[Setting::lock_acquire_timeout]);
    MergeSelectorChoice choice;
    choice.merge_type = MergeType::Regular;

    time_t current_time = time(nullptr);
    auto storage_policy = getStoragePolicy();

    std::set<MergeTreePartInfo> part_infos;
    for (const auto & part_name : part_names)
    {
        part_infos.insert(MergeTreePartInfo::fromPartName(part_name, format_version));
    }

    for (const auto & part_info : part_infos)
    {
        auto part = getPartIfExists(part_info, {MergeTreeDataPartState::Active});

        if (!part)
        {
            throw Exception(ErrorCodes::NO_SUCH_DATA_PART,
                "Part {} not found in table {}",
                part_info.getPartNameForLogs(), getStorageID().getNameForLogs());
        }

        if (!choice.range.empty() && part->info.getPartitionId() != choice.range.front().info.getPartitionId())
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "All parts for OPTIMIZE DRY RUN must belong to the same partition, but part {} belongs to partition {} while part {} belongs to partition {}",
                part->name, part->info.getPartitionId(), choice.range.front().name, choice.range.front().info.getPartitionId());
        }

        choice.range.push_back(buildPartProperties(part, metadata_snapshot, storage_policy, current_time));
    }

    if ((*getSettings())[MergeTreeSetting::apply_patches_on_merge])
    {
        const auto partition_id = choice.range.front().info.getPartitionId();
        auto all_patch_parts = getPatchPartsVectorForPartition(partition_id);

        if (!all_patch_parts.empty())
        {
            std::vector<MergeTreePartInfo> patch_infos;
            patch_infos.reserve(all_patch_parts.size());

            for (const auto & patch : all_patch_parts)
                patch_infos.push_back(patch->info);

            auto patch_infos_by_partition = getPatchPartsByPartition(patch_infos, std::numeric_limits<Int64>::max());
            const auto & patches_for_partition = patch_infos_by_partition.at(partition_id);
            choice.range_patches = getPatchesToApplyOnMerge(patches_for_partition, choice.range, 0);
        }
    }

    auto constructed_part = constructFuturePart(*this, choice, {MergeTreeDataPartState::Active});
    if (!constructed_part)
        throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "Failed to construct future part for OPTIMIZE DRY RUN. Some of the source parts don't exist in the table: {}", constructed_part.error().text);

    auto future_part = std::move(*constructed_part);

    /// Reads at a snapshot covering the sources' commits, as a real merge does; rolled back on destruction.
    MergeTreeTransactionHolder unique_key_txn_holder;
    if (metadata_snapshot->hasUniqueKey())
        unique_key_txn_holder = beginUniqueKeyTransaction(local_context, "OPTIMIZE DRY RUN", future_part->parts);

    UInt64 disk_space = CompactionStatistics::estimateNeededDiskSpace(future_part->parts);
    ReservationSharedPtr reservation = getStoragePolicy()->reserveAndCheck(disk_space);
    future_part->updatePath(*this, reservation.get());

    MergeTreeDataMergerMutator merger_mutator(*this);
    auto task_context = Context::createCopy(local_context);
    task_context->makeQueryContextForMerge(*getSettings());

    auto merge_list_entry = getContext()->getMergeList().insert(
        getStorageID(),
        future_part,
        task_context);

    /// `DRY RUN` takes no merge guard, so a concurrent real merge on the same parts would otherwise
    /// reserve the same temporary directory. See `MergeTask::buildTempPartBasename`. Random rather than
    /// a counter, because the directory can live on storage shared with other servers, where a
    /// process-local counter restarts and repeats itself.
    ///
    /// A dry run cannot simply reuse the directory name of the merge it simulates: the two would then
    /// claim the same name, which is the very `LOGICAL_ERROR` this fixes, only raised by the real
    /// merge instead. The name therefore has to be distinct, and the only cost that can be minimized
    /// is by how much it exceeds the budget of the merge being simulated.
    ///
    /// 48 random bits, written as 12 hexadecimal digits, are kept out of the generated UUID, so the
    /// whole basename is a fixed `tmp_merge_dr_<12 hex>`: 25 bytes of the filename limit, 36 once
    /// `IMergeTreeDataPart::remove` prepends `delete_tmp_`, which is 6 bytes more than the merge of
    /// the shortest possible pair of parts takes and no more than the merge of any part whose name
    /// is 15 characters or longer. The temporary directory of a dry run lives only for that one query, and
    /// there are at most a handful of them at a time, so 48 bits leave the collision probability at
    /// nothing.
    const String dry_run_suffix = String(MergeTask::DRY_RUN_TEMP_INFIX)
        + getHexUIntLowercase(UUIDHelpers::getLowBytes(UUIDHelpers::generateV4())).substr(4);

    auto merge_task = merger_mutator.mergePartsToTemporaryPart(
        future_part,
        metadata_snapshot,
        merge_list_entry.get(),
        /*projection_merge_list_element=*/ {},
        table_lock,
        time(nullptr),
        task_context,
        reservation,
        deduplicate,
        deduplicate_by_columns,
        cleanup,
        merging_params,
        unique_key_txn_holder.getTransaction(),
        /*projection=*/ nullptr,
        /*parent_part=*/ nullptr,
        dry_run_suffix);

    /// Not `executeHere`: a dry run reads and writes in the thread group of its query, so the query is cancelled
    /// before the task, whose `cancel` waits for the uploads of its writers.
    try
    {
        while (merge_task->execute()) {}
    }
    catch (...)
    {
        if (auto query_status = task_context->getProcessListElementSafe())
            query_status->cancelQuery(CancelReason::CANCELLED_BY_ERROR);
        merge_task->cancel();
        throw;
    }
    auto new_part = merge_task->takeResultPart();

    /// This commits a transcation on disk, but doesn't commit the data part.
    if (new_part->getDataPartStorage().hasActiveTransaction())
        new_part->getDataPartStorage().commitTransaction();

    LOG_INFO(log,
        "OPTIMIZE DRY RUN: successfully merged {} parts into temporary part {} ({} rows, {} bytes)",
        choice.range.size(), new_part->name, new_part->rows_count, new_part->getBytesOnDisk());

    /// Allow to disable checking data part to use dry run for performance tests.
    /// Checking data part may negatively impact performance.
    if (local_context->getSettingsRef()[Setting::optimize_dry_run_check_part])
    {
        bool is_broken_projection = false;
        checkDataPart(
            new_part,
            /*require_checksums=*/ true,
            is_broken_projection,
            /*is_cancelled=*/ [] { return false; },
            /*throw_on_broken_projection=*/ true,
            /*allow_direct_io=*/ false);

        LOG_INFO(log, "OPTIMIZE DRY RUN: part {} passed checkDataPart", new_part->name);
    }

    removeTemporaryPart(new_part);
}

void MergeTreeData::removeTemporaryPart(const MutableDataPartPtr & part) const
{
    part->remove();
}

String MergeTreeData::getDetachedDirectoryNameForAttach(const String & part_name, std::optional<UInt64> admission_epoch) const
{
    if (hasLeaderElection() && admission_epoch)
        return fmt::format("{}{}_{}", ATTACHING_EPOCH_PREFIX, getLeadershipEpochName(*admission_epoch), part_name);

    return fmt::format("{}{}", ATTACHING_PREFIX, part_name);
}

MergeTreeData::MutableDataPartsVector MergeTreeData::tryLoadPartsToAttach(
    const PartitionCommand & command,
    ContextPtr local_context,
    PartsTemporaryRename & renamed_parts,
    std::optional<UInt64> admission_epoch,
    DetachedNamespaceRollback * detached_rollback)
{
    const fs::path source_dir = DETACHED_DIR_NAME;

    /// Every permanent change of the shared `detached/` namespace below goes through the caller's
    /// rollback journal when there is one, so that a command rejected afterwards — including by
    /// the publish fence, which can only reject after some of these changes succeeded — leaves the
    /// namespace exactly as it found it. Without a journal the helpers are plain disk calls.
    DetachedNamespaceRollback unrecorded_changes(*this, /*armed*/ false, /*admission_epoch*/ 0);
    DetachedNamespaceRollback & detached_changes = detached_rollback ? *detached_rollback : unrecorded_changes;

    /// Let's compose a list of parts that should be added.
    if (command.part)
    {
        const String part_name = getPartNameFromAST(command.partition);
        const String part_directory = command.from_path.empty() ? part_name : command.from_path;
        validateDetachedPartName(part_name);
        validateDetachedPartName(part_directory);

        if (temporary_parts.contains(pathToGenericString(source_dir / part_directory)))
        {
            LOG_WARNING(log, "Will not try to attach part {} (from directory {}) because its directory is temporary, "
                             "probably it's being detached right now", part_name, part_directory);
            return {};
        }

        auto disk = getDiskForDetachedPart(part_directory);
        renamed_parts.addPart(part_name, part_directory, getDetachedDirectoryNameForAttach(part_name, admission_epoch), disk);
    }
    else
    {
        String partition_id;
        if (command.partition->as<ASTPartition>()->all)
        {
            LOG_DEBUG(log, "Looking for parts for all partitions in {}", source_dir);
        }
        else
        {
            partition_id = getPartitionIDFromQuery(command.partition, local_context);
            LOG_DEBUG(log, "Looking for parts for partition {} in {}", partition_id, source_dir);
        }

        ActiveDataPartSet active_parts(format_version);
        /// (disk name, directory name): the same directory name can exist on several disks.
        SetWithMemoryTracking<std::pair<String, String>> ignored_parts;

        auto detached_parts = getDetachedParts();
        std::erase_if(detached_parts, [&partition_id](const DetachedPartInfo & part_info)
        {
            /// Parts with a "_tryN" suffix are leftover copies of failed detach renames. Their on-disk
            /// name is not a parsable part name, so they cannot be used as ATTACH candidates (the set
            /// operations below would reject them with BAD_DATA_PART_NAME). They can still be dropped.
            return !part_info.valid_name || !part_info.prefix.empty() || part_info.has_try_suffix
                || (!partition_id.empty() && part_info.getPartitionId() != partition_id);
        });

        for (const auto & part_info : detached_parts)
        {
            if (temporary_parts.contains(String(DETACHED_DIR_NAME) + "/" + part_info.dir_name))
            {
                LOG_WARNING(log, "Will not try to attach part {} because its directory is temporary, "
                                 "probably it's being detached right now", part_info.dir_name);
                continue;
            }
            LOG_DEBUG(log, "Found part {}", part_info.dir_name);
            String reason;
            auto outcome = active_parts.tryAdd(part_info.dir_name, &reason);
            if (outcome == ActiveDataPartSet::AddPartOutcome::HasIntersectingPart)
            {
                LOG_WARNING(log, "Ignoring detached part {} because it intersects another detached part: {}", part_info.dir_name, reason);
                /// The `ignored_` rename permanently mutates the shared `detached/` namespace and
                /// happens before the commit-time epoch fence in `attachPartition`, so re-check
                /// the lease — and the admitting leadership epoch — before each one, and record it
                /// so that a rejection later undoes it.
                assertLeaseFreshForDetachedOperation("rename to ignored_", part_info.dir_name, admission_epoch, detached_rollback);
                ignored_parts.emplace(part_info.disk->getName(), part_info.dir_name);
                detached_changes.renameDirectory(part_info.disk,
                    pathToGenericString(fs::path(relative_data_path) / source_dir / part_info.dir_name),
                    pathToGenericString(fs::path(relative_data_path) / source_dir / ("ignored_" + part_info.dir_name)));
            }
        }

        LOG_DEBUG(log, "{} of them are active", active_parts.size());

        /// Take care to process parts in the correct order. This is needed for Replacing and other special MergeTree variants.
        std::erase_if(detached_parts, [&](const auto & part_info)
        {
            if (ignored_parts.contains({part_info.disk->getName(), part_info.dir_name}))
                return true;
            String containing_part = active_parts.getContainingPart(part_info.dir_name);
            return containing_part.empty();
        });

        std::sort(detached_parts.begin(), detached_parts.end(), [&](const auto & a, const auto & b)
        {
            MergeTreePartInfo info_a = MergeTreePartInfo::fromPartName(active_parts.getContainingPart(a), format_version);
            MergeTreePartInfo info_b = MergeTreePartInfo::fromPartName(active_parts.getContainingPart(b), format_version);
            return info_a < info_b;
        });

        /// Inactive parts are renamed so they can not be attached in case of repeated ATTACH.
        for (const auto & part_info : detached_parts)
        {
            const String containing_part = active_parts.getContainingPart(part_info.dir_name);
            if (containing_part.empty())
                continue;

            LOG_DEBUG(log, "Found containing part {} for part {}", containing_part, part_info.dir_name);

            if (containing_part != part_info.dir_name)
            {
                /// Same as the `ignored_` rename above: permanent, pre-fence, shared-namespace.
                assertLeaseFreshForDetachedOperation("rename to inactive_", part_info.dir_name, admission_epoch, detached_rollback);
                detached_changes.renameDirectory(part_info.disk,
                    pathToGenericString(fs::path(relative_data_path) / source_dir / part_info.dir_name),
                    pathToGenericString(fs::path(relative_data_path) / source_dir / ("inactive_" + part_info.dir_name)));
            }
            else
                renamed_parts.addPart(
                    part_info.dir_name, part_info.dir_name, getDetachedDirectoryNameForAttach(part_info.dir_name, admission_epoch), part_info.disk);
        }
    }

    /// Try to rename all parts before attaching to prevent race with DROP DETACHED and another ATTACH.
    /// Re-fence before each rename: a stale leader must not take `attaching_` ownership of
    /// directories the new leader may be operating on, also when the lease goes stale in the middle
    /// of the batch. A failure here or below rolls the temporary renames done so far back via the
    /// caller's `PartsTemporaryRename` destructor, unless the lease of the admission epoch is lost
    /// by then (see `fenceRollbackByEpoch`).
    renamed_parts.tryRenameAll([&](size_t index, const String & old_dir)
    {
        /// Test hook: the lease goes stale after the batch already renamed a directory.
        if (index > 0)
            fiu_do_on(FailPoints::merge_tree_leader_election_stale_lease_mid_detached_rename,
            {
                throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                    "Simulated leadership loss in the middle of renaming detached part directories (leader_election)");
            });
        assertLeaseFreshForDetachedOperation("rename to attaching_", old_dir, admission_epoch, detached_rollback);
    });

    /// Synchronously check that added parts exist and are not broken. We will write checksums.txt if it does not exist.
    LOG_DEBUG(log, "Checking {} parts", renamed_parts.old_and_new_names.size());
    MutableDataPartsVector loaded_parts;
    loaded_parts.reserve(renamed_parts.old_and_new_names.size());

    for (const auto & [part_name, old_dir, new_dir, disk] : renamed_parts.old_and_new_names)
    {
        LOG_DEBUG(log, "Checking part {}", new_dir);
        /// Strip both the committed transaction metadata file and any leftover `txn_version.txt.tmp`.
        /// A stale tmp file left without the main file makes the part load as a rolled-back
        /// transaction (see `VersionMetadataOnDisk::loadMetadata`) and get discarded as `Outdated`.
        /// Remove the temporary file first so the cleanup is fail-closed: a failure between the two
        /// removals leaves a valid `txn_version.txt` rather than the dangerous tmp-only state.
        /// The removals are irreversible shared-storage side effects, so re-check the lease before
        /// EACH of them: the lease may go stale between the two removals, and stripping only the
        /// main `txn_version.txt` of a part whose attach is then rolled back would silently turn
        /// detached transactional data into non-transactional data for the next leader. Both
        /// removals are recorded, so a rejection later restores the files verbatim.
        assertLeaseFreshForDetachedOperation("strip transaction metadata from", new_dir, admission_epoch, detached_rollback);
        detached_changes.removeFileIfExists(
            disk, pathToGenericString(fs::path(relative_data_path) / source_dir / new_dir / VersionMetadata::TMP_TXN_VERSION_METADATA_FILE_NAME));
        assertLeaseFreshForDetachedOperation("strip transaction metadata from", new_dir, admission_epoch, detached_rollback);
        detached_changes.removeFileIfExists(
            disk, pathToGenericString(fs::path(relative_data_path) / source_dir / new_dir / VersionMetadata::TXN_VERSION_METADATA_FILE_NAME));

        /// The per-part `SingleDiskVolume` lives for the part's lifetime, so create it in the dedicated
        /// arena; `build()` and `loadPartAndFixMetadataImpl` below run outside it (the metadata load's
        /// transient scratch stays on the default per-CPU arenas).
        VolumePtr single_disk_volume;
        {
            ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
            single_disk_volume = std::make_shared<SingleDiskVolume>("volume_" + part_name, disk);
        }
        auto part = getDataPartBuilder(part_name, single_disk_volume, pathToGenericString(source_dir / new_dir), getReadSettings(), PartDirIntent::OpenExisting)
            .withPartFormatFromDisk()
            .build();

        loadPartAndFixMetadataImpl(part, local_context);

        chassert(!part->version->getInfo().isRemoved());
        loaded_parts.push_back(part);
    }

    return loaded_parts;
}

void MergeTreeData::assertNoPatchesForClearOfBlockColumns(const AlterCommand & command, ContextPtr local_context) const
{
    std::optional<String> partition_id;
    if (command.partition && !command.partition->as<ASTPartition &>().all)
        partition_id = getPartitionIDFromQuery(command.partition, local_context);

    auto parts = partition_id
        ? getVisibleDataPartsVectorInPartition(local_context, *partition_id)
        : getVisibleDataPartsVector(local_context);

    std::map<String, DataPartsVector> parts_by_partition;
    for (const auto & part : parts)
        parts_by_partition[part->info.getPartitionId()].push_back(part);

    /// A patch committed after this check is applied by the mutation, as the ones before it.
    for (const auto & [id, partition_parts] : parts_by_partition)
        assertNoPatchesForParts(partition_parts, getPatchPartsVectorForPartition(id), "CLEAR COLUMN " + command.column_name);
}

bool MergeTreeData::assertNoPatchesForParts(const DataPartsVector & parts, const DataPartsVector & patches, std::string_view command, bool throw_on_error) const
{
    if (parts.empty() || patches.empty())
        return true;

    const auto & partition_id = parts.front()->info.getPartitionId();

#ifndef DEBUG_OR_SANITIZER_BUILD
    for (const auto & part : parts)
    {
        if (part->info.getPartitionId() != partition_id)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Parts belong to different partitions: {} and {}", part->info.getPartitionId(), partition_id);
    }

    for (const auto & patch : patches)
    {
        if (!isPatchForPartition(patch->info, partition_id))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Patch part {} doesn't belong to partition {}", patch->name, partition_id);
    }
#endif

    Int64 min_data_version = std::numeric_limits<Int64>::max();

    for (const auto & part : parts)
    {
        min_data_version = std::min(min_data_version, part->info.getDataVersion());
    }

    size_t num_patches = 0;
    for (const auto & patch : patches)
    {
        if (patchHasHigherDataVersion(*patch, min_data_version))
            ++num_patches;
    }

    if (num_patches > 0)
    {
        auto base_message = fmt::format(
            "Cannot execute command \"{}\" because there are {} unapplied patch parts for partition {}",
            command, num_patches, partition_id);

        if (!throw_on_error)
        {
            LOG_TRACE(log, fmt::runtime(base_message));
            return false;
        }

        auto table_name = parts.front()->storage.getStorageID().getFullTableName();

        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "{}.\n"
            "To execute it you need to:\n"
            "1. Stop UPDATE queries that affect partition {}.\n"
            "2. Run query \"ALTER TABLE {} APPLY PATCHES IN PARTITION ID '{}'\".\n"
            "3. Retry command \"{}\"",
            base_message, partition_id, table_name, partition_id, command);
    }

    return true;
}

void MergeTreeData::assertNoUnappliedMetadataMutationsForParts(
    const DataPartsVector & parts, const StorageMetadataPtr & metadata_snapshot, std::string_view command) const
{
    if (parts.empty())
        return;

    auto parts_info = getPartsSnapshotInfo(parts);

    IMutationsSnapshot::Params params
    {
        .metadata_version = metadata_snapshot->getMetadataVersion(),
        .min_part_metadata_version = parts_info.min_metadata_version,
        .min_part_data_versions = std::move(parts_info.min_data_versions),
        .max_mutation_versions = nullptr,
        .need_data_mutations = false,
        .need_alter_mutations = false,
        .need_patch_parts = false,
        .has_lightweight_delete_parts = parts_info.has_lightweight_delete_parts,
    };

    std::vector<MutationsSnapshotPtr> mutations_snapshots{getMutationsSnapshot(params)};

    /// Under a concurrent `ALTER` neither view of the schema is authoritative: the caller's snapshot can
    /// predate a rename this mutation list already has, and the live one can already have dropped its
    /// target. A name in either view is one some reader still resolves, so ask about their union.
    auto live_metadata = getInMemoryMetadataPtr(nullptr, /*bypass_metadata_cache=*/ true);

    /// A replicated source reports conversions only up to this bound, so the version its readers are at
    /// gives a second list. Dropping a rename's target erases that rename, so neither list dominates.
    if (live_metadata->getMetadataVersion() > params.metadata_version)
    {
        params.metadata_version = live_metadata->getMetadataVersion();
        mutations_snapshots.push_back(getMutationsSnapshot(params));
    }

    if (std::ranges::none_of(mutations_snapshots, [](const auto & snapshot) { return snapshot->hasMetadataMutations(); }))
        return;

    auto table_columns = metadata_snapshot->getColumns().getAllPhysical().getNameSet();
    for (const auto & column : live_metadata->getColumns().getAllPhysical())
        table_columns.insert(column.name);

    for (const auto & part : parts)
    {
        for (const auto & mutations_snapshot : mutations_snapshots)
        {
            auto commands = mutations_snapshot->getOnFlyMutationCommandsForPart(part);
            if (commands.empty())
                continue;

            /// A lost conversion matters only where it changes which column of the part a column of the table
            /// reads, so these are a reader's own lookups: the `Nested` sharing that decides whether dropping
            /// `n` also drops the part's `n.a`, and the marker that stands in for a column skipped on insert.
            AlterConversions conversions(commands, PatchPartsForReader{}, getContext());
            bool share_nested = (*getSettings())[MergeTreeSetting::share_nested_offsets];
            auto part_columns = part->getColumns().getNameSet();
            const auto & serialization_infos = part->getSerializationInfos();

            bool reads_differently = std::ranges::any_of(table_columns, [&](const auto & column_name)
            {
                auto name_in_part = conversions.isColumnRenamed(column_name)
                    ? conversions.getColumnOldName(column_name)
                    : column_name;

                bool dropped_in_part = conversions.isColumnDropped(name_in_part, share_nested);
                /// A marker is invalidated by a drop of the name the table has now as well.
                bool marker_dropped = dropped_in_part || conversions.isColumnDropped(column_name, share_nested);

                bool read_in_source = (part_columns.contains(name_in_part) && !dropped_in_part)
                    || (serialization_infos.isMissingColumn(name_in_part) && !marker_dropped);
                bool read_in_clone = part_columns.contains(column_name) || serialization_infos.isMissingColumn(column_name);

                return read_in_source != read_in_clone || (read_in_source && name_in_part != column_name);
            });

            if (!reads_differently)
                continue;

            const auto & partition_id = part->info.getPartitionId();
            auto table_name = getStorageID().getFullTableName();

            /// A merge does replace a cleared column's values with defaults, but leaves the command pending,
            /// so only the mutation itself discharges a `CLEAR COLUMN`.
            bool any_clear = std::ranges::any_of(commands, [](const auto & mutation_command) { return mutation_command.clear; });
            auto materialize_step = any_clear
                ? fmt::format("1. Wait for the pending CLEAR COLUMN mutation of table {} to complete.", table_name)
                : fmt::format("1. Run query \"OPTIMIZE TABLE {} PARTITION ID '{}' FINAL\" to materialize them into the parts.",
                    table_name, partition_id);

            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Cannot execute command \"{}\" because part {} of table {} has {} unapplied metadata mutation command(s). "
                "They are applied while reading from {}, but a part cloned into another table records that table's "
                "metadata version, whose mutation history does not contain them, so the affected columns would read "
                "as default (or as stale pre-drop data) with no error.\n"
                "To execute it you need to:\n"
                "{}\n"
                "2. Retry command \"{}\"",
                command, part->name, table_name, commands.size(), table_name, materialize_step, command);
        }
    }
}

namespace
{

inline ReservationPtr checkAndReturnReservation(UInt64 expected_size, ReservationPtr reservation)
{
    if (reservation)
        return reservation;

    throw Exception(ErrorCodes::NOT_ENOUGH_SPACE, "Cannot reserve {}, not enough space", ReadableSize(expected_size));
}

}

ReservationPtr MergeTreeData::reserveSpace(UInt64 expected_size) const
{
    expected_size = std::max(RESERVATION_MIN_ESTIMATION_SIZE, expected_size);
    return getStoragePolicy()->reserveAndCheck(expected_size);
}

ReservationPtr MergeTreeData::reserveSpace(UInt64 expected_size, SpacePtr space)
{
    expected_size = std::max(RESERVATION_MIN_ESTIMATION_SIZE, expected_size);
    auto reservation = tryReserveSpace(expected_size, space);
    return checkAndReturnReservation(expected_size, std::move(reservation));
}

ReservationPtr MergeTreeData::reserveSpace(UInt64 expected_size, const IDataPartStorage & data_part_storage)
{
    expected_size = std::max(RESERVATION_MIN_ESTIMATION_SIZE, expected_size);
    return data_part_storage.reserve(expected_size);
}

ReservationPtr MergeTreeData::tryReserveSpace(UInt64 expected_size, const IDataPartStorage & data_part_storage)
{
    expected_size = std::max(RESERVATION_MIN_ESTIMATION_SIZE, expected_size);
    return data_part_storage.tryReserve(expected_size);
}

ReservationPtr MergeTreeData::tryReserveSpace(UInt64 expected_size, SpacePtr space)
{
    expected_size = std::max(RESERVATION_MIN_ESTIMATION_SIZE, expected_size);
    return space->reserve(expected_size);
}

ReservationPtr MergeTreeData::reserveSpacePreferringTTLRules(
    const StorageMetadataPtr & metadata_snapshot,
    UInt64 expected_size,
    const IMergeTreeDataPart::TTLInfos & ttl_infos,
    time_t time_of_move,
    size_t min_volume_index,
    bool is_insert,
    DiskPtr selected_disk) const
{
    expected_size = std::max(RESERVATION_MIN_ESTIMATION_SIZE, expected_size);

    ReservationPtr reservation = tryReserveSpacePreferringTTLRules(
        metadata_snapshot, expected_size, ttl_infos, time_of_move, min_volume_index, is_insert, selected_disk);

    return checkAndReturnReservation(expected_size, std::move(reservation));
}

ReservationPtr MergeTreeData::tryReserveSpacePreferringTTLRules(
    const StorageMetadataPtr & metadata_snapshot,
    UInt64 expected_size,
    const IMergeTreeDataPart::TTLInfos & ttl_infos,
    time_t time_of_move,
    size_t min_volume_index,
    bool is_insert,
    DiskPtr selected_disk) const
{
    expected_size = std::max(RESERVATION_MIN_ESTIMATION_SIZE, expected_size);
    ReservationPtr reservation;

    auto move_ttl_entry = selectTTLDescriptionForTTLInfos(metadata_snapshot->getMoveTTLs(), ttl_infos.moves_ttl, time_of_move, true);

    if (move_ttl_entry)
    {
        LOG_TRACE(log, "Trying to reserve {} to apply a TTL rule. Will try to reserve in the destination", ReadableSize(expected_size));
        SpacePtr destination_ptr = getDestinationForMoveTTL(*move_ttl_entry);
        bool perform_ttl_move_on_insert = is_insert && destination_ptr && shouldPerformTTLMoveOnInsert(destination_ptr);

        if (!destination_ptr)
        {
            if (move_ttl_entry->destination_type == DataDestinationType::VOLUME && !move_ttl_entry->if_exists)
                LOG_WARNING(
                    log,
                    "Would like to reserve space on volume '{}' by TTL rule of table '{}' but volume was not found",
                    move_ttl_entry->destination_name,
                    log.loadName());
            else if (move_ttl_entry->destination_type == DataDestinationType::DISK && !move_ttl_entry->if_exists)
                LOG_WARNING(
                    log,
                    "Would like to reserve space on disk '{}' by TTL rule of table '{}' but disk was not found",
                    move_ttl_entry->destination_name,
                    log.loadName());
        }
        else if (is_insert && !perform_ttl_move_on_insert)
        {
            LOG_TRACE(
                log,
                "TTL move on insert to {} {} for table {} is disabled",
                (move_ttl_entry->destination_type == DataDestinationType::VOLUME ? "volume" : "disk"),
                move_ttl_entry->destination_name,
                log.loadName());
        }
        else
        {
            reservation = destination_ptr->reserve(expected_size);
            if (reservation)
            {
                return reservation;
            }

            if (move_ttl_entry->destination_type == DataDestinationType::VOLUME)
                LOG_WARNING(
                    log,
                    "Would like to reserve space on volume '{}' by TTL rule of table '{}' but there is not enough space",
                    move_ttl_entry->destination_name,
                    log.loadName());
            else if (move_ttl_entry->destination_type == DataDestinationType::DISK)
                LOG_WARNING(
                    log,
                    "Would like to reserve space on disk '{}' by TTL rule of table '{}' but there is not enough space",
                    move_ttl_entry->destination_name,
                    log.loadName());

        }
    }

    // Prefer selected_disk
    if (selected_disk)
    {
        LOG_TRACE(
            log,
            "Trying to reserve {} on the selected disk: {} (with type {})",
            ReadableSize(expected_size),
            selected_disk->getName(),
            selected_disk->getDataSourceDescription().toString());
        reservation = selected_disk->reserve(expected_size);
    }

    if (!reservation)
    {
        LOG_TRACE(log, "Trying to reserve {} using storage policy from min volume index {}", ReadableSize(expected_size), min_volume_index);
        reservation = getStoragePolicy()->reserve(expected_size, min_volume_index).value_or(nullptr);
    }

    return reservation;
}

SpacePtr MergeTreeData::getDestinationForMoveTTL(const TTLDescription & move_ttl) const
{
    auto policy = getStoragePolicy();

    if (move_ttl.destination_type == DataDestinationType::VOLUME)
        return policy->tryGetVolumeByName(move_ttl.destination_name);

    if (move_ttl.destination_type == DataDestinationType::DISK)
        return policy->tryGetDiskByName(move_ttl.destination_name);

    return {};
}

bool MergeTreeData::shouldPerformTTLMoveOnInsert(const SpacePtr & move_destination) const
{
    if (move_destination->isVolume())
    {
        auto volume = std::static_pointer_cast<IVolume>(move_destination);
        return volume->perform_ttl_move_on_insert;
    }
    if (move_destination->isDisk())
    {
        auto disk = std::static_pointer_cast<IDisk>(move_destination);
        if (auto volume = getStoragePolicy()->tryGetVolumeByDiskName(disk->getName()))
            return volume->perform_ttl_move_on_insert;
    }
    return false;
}

bool MergeTreeData::isPartInTTLDestination(const TTLDescription & ttl, const IMergeTreeDataPart & part) const
{
    auto policy = getStoragePolicy();
    if (ttl.destination_type == DataDestinationType::VOLUME)
    {
        for (const auto & disk : policy->getVolumeByName(ttl.destination_name)->getDisks())
            if (disk->getName() == part.getDataPartStorage().getDiskName())
                return true;
    }
    else if (ttl.destination_type == DataDestinationType::DISK)
        return policy->getDiskByName(ttl.destination_name)->getName() == part.getDataPartStorage().getDiskName();
    return false;
}

MergeTreeData::PartCompressionCodec MergeTreeData::getCompressionCodecForPart(
    const StorageMetadataPtr & metadata_snapshot,
    size_t part_size_compressed,
    const IMergeTreeDataPart::TTLInfos & ttl_infos,
    time_t current_time) const
{
    const auto & recompression_ttl_entries = metadata_snapshot->getRecompressionTTLs();
    auto best_ttl_entry = selectTTLDescriptionForTTLInfos(recompression_ttl_entries, ttl_infos.recompression_ttl, current_time, true);

    if (best_ttl_entry)
        return {
            .codec = CompressionCodecFactory::instance().get(best_ttl_entry->recompression_codec, {}),
            .is_explicit_recompression = !CompressionCodecFactory::isDefaultCodec(best_ttl_entry->recompression_codec)};

    auto codec_setting = (*getSettings())[MergeTreeSetting::default_compression_codec].value;
    if (!codec_setting.empty())
        return {.codec = CompressionCodecFactory::instance().get(codec_setting)};

    /// On the first write into an empty table `getTotalActiveSizeInBytes()` is `0`, which would
    /// turn `part_size / total` into `NaN` and make every `<compression>` case fail the
    /// `part_size_ratio >= min_part_size_ratio` check inside `CompressionCodecSelector`.
    /// Use a ratio of `0` in that case so the configuration with `min_part_size_ratio = 0` still applies.
    auto total_active_size = getTotalActiveSizeInBytes();
    double part_size_ratio = total_active_size > 0
        ? static_cast<double>(part_size_compressed) / static_cast<double>(total_active_size)
        : 0.0;

    return {.codec = getContext()->chooseCompressionCodec(part_size_compressed, part_size_ratio)};
}

MergeTreeData::DataParts MergeTreeData::getDataParts(const DataPartStates & affordable_states, const DataPartsKinds & affordable_kinds) const
{
    DataParts res;
    {
        auto lock = readLockParts();
        for (auto state : affordable_states)
        {
            for (auto kind : affordable_kinds)
            {
                auto range = getDataPartsStateRange(state, kind);
                res.insert(range.begin(), range.end());
            }
        }
    }
    return res;
}

MergeTreeData::DataParts MergeTreeData::getDataPartsForInternalUsage() const
{
    return getDataParts({DataPartState::Active}, {MergeTreePartInfo::Kind::Regular});
}

MergeTreeData::DataPartsVector MergeTreeData::getDataPartsVectorForInternalUsage() const
{
    return getDataPartsVectorForInternalUsage({DataPartState::Active}, {DataPartKind::Regular});
}

MergeTreeData::DataPartPtr MergeTreeData::getAnyPartInPartition(
    const String & partition_id, const DataPartsAnyLock & /*data_parts_lock*/) const
{
    auto it = data_parts_by_state_and_info.lower_bound(DataPartStateAndPartitionID{DataPartState::Active, partition_id});

    if (it != data_parts_by_state_and_info.end() && (*it)->getState() == DataPartState::Active && (*it)->info.getPartitionId() == partition_id)
        return *it;

    return nullptr;
}


MergeTreeData::Transaction::Transaction(MergeTreeData & data_, MergeTreeTransaction * txn_)
    : data(data_)
    , txn(txn_)
{
    if (txn)
        data.transactions_enabled.store(true);
}

void MergeTreeData::Transaction::rollbackPartsToTemporaryState(DataPartsLock * acquired_lock)
{
    /// A publish that is not followed by a commit must not survive (with the exceptions described in
    /// `undoPublishedRenames`, which leaves some parts published). By the time a transaction with
    /// `publish_fence_epoch` set can be rolled back, `renameParts` may already have made its parts
    /// visible under their persistent names on the (possibly shared) storage, and the storage
    /// listing is all the next leader has to go by: it would load the parts of a statement that
    /// returned an exception. `validateCommitPreconditions` undoes the renames when its own fence
    /// rejects the commit, but that is not the only throw point after the publish -- `commit` can
    /// still fail in `commitTransaction`, in `getActivePartsToReplace`, or with the
    /// `SERIALIZATION_ERROR` of `NonTransactionalRemovalLocks::lock`, and a caller can fail between
    /// its own `renameParts` and `commit`. Undoing here covers all of them: the journal stays armed
    /// until `commit` clears it, so this is a no-op for a transaction that went through, and for
    /// one that did not it also restores the directories (`detached/attaching_...` for
    /// `ATTACH PARTITION`) that the state fixups below expect. Runs before the parts lock is taken.
    /// If a rename back fails, the rest of the journal is abandoned and the exception is rethrown at
    /// the end, after the parts are taken out of the working set: otherwise they would stay
    /// `PreActive` until the restart, because nothing retries the rollback.
    const auto undo_exception = undoPublishedRenamesForRollback();

    if (!isEmpty())
    {
        WriteBufferFromOwnString buf;
        buf << " Rollbacking parts state to temporary and removing from working set:";
        for (const auto & part : precommitted_parts)
            buf << " " << part->getDataPartStorage().getPartDirectory();
        buf << ".";
        LOG_DEBUG(data.log, "Undoing transaction.{}", buf.str());

        std::optional<DataPartsLock> own_lock;
        auto & lock = acquired_lock ? *acquired_lock : own_lock.emplace(data.lockParts());

        data.removePartsFromWorkingSetImmediatelyAndSetTemporaryState(
            DataPartsVector(precommitted_parts.begin(), precommitted_parts.end()), lock);
    }

    endLeadershipAfterAbandonedPublish();
    clear();

    if (undo_exception)
        std::rethrow_exception(undo_exception);
}

TransactionID MergeTreeData::Transaction::getTID() const
{
    if (txn)
        return txn->tid;
    return Tx::NonTransactionalTID;
}

void MergeTreeData::Transaction::addPart(MutableDataPartPtr & part, bool need_rename)
{
    precommitted_parts.insert(part);
    if (need_rename)
        precommitted_parts_need_rename.insert(part);

    /// A part added after `prepareCommit` invalidates what it computed, so let `commit` redo it
    /// instead of indexing the stale vectors. Re-preparing is harmless: the storage transactions
    /// it already committed are no longer active.
    commit_prepared = false;
    covered_parts_for_commit.clear();
    covering_parts.clear();
}

MergeTreeData::Transaction::~Transaction()
{
    try
    {
        rollback();
    }
    catch (...)
    {
        tryLogCurrentException("~MergeTreeData::Transaction");
    }
}

void MergeTreeData::Transaction::rollback(DataPartsLock * acquired_lock)
{
    /// See `rollbackPartsToTemporaryState` for why the publish is taken back before anything else, and
    /// why a failure of it is rethrown only at the end. The abandoned parts are taken out of the working
    /// set below without removing their directories (`isAbandonedPublishedPart`).
    const auto undo_exception = undoPublishedRenamesForRollback();

    if (!isEmpty())
    {
        /// The rollback of a cancelled merge or mutation must not be interrupted by its own cancellation:
        /// otherwise reading the version metadata in `setAndStoreCreationCSN` may throw, and the rolled back part
        /// stays without `RolledBackCSN`, which prevents merges of the neighbouring parts until the part is removed.
        ThreadStatus::QueryCancellationBlocker cancellation_blocker;

        for (const auto & part : precommitted_parts)
            if (!isAbandonedPublishedPart(part))
                part->version->setAndStoreCreationCSN(Tx::RolledBackCSN);

        auto non_detached_precommitted_parts = precommitted_parts;

        /// Remove detached parts from working set.
        ///
        /// It is possible to have detached parts here, only when rename (in
        /// commit()) of detached parts had been broken (i.e. during ATTACH),
        /// i.e. the part itself is broken.
        DataPartsVector detached_precommitted_parts;
        for (auto it = non_detached_precommitted_parts.begin(); it != non_detached_precommitted_parts.end();)
        {
            const auto & part = *it;
            /// An abandoned published part may be active on another leader: take it out of the
            /// working set without scheduling the removal of its directory.
            if (part->getDataPartStorage().getParentDirectory() == DETACHED_DIR_NAME || isAbandonedPublishedPart(part))
            {
                detached_precommitted_parts.push_back(part);
                it = non_detached_precommitted_parts.erase(it);
            }
            else
                ++it;
        }

        WriteBufferFromOwnString buf;
        buf << "Removing parts:";
        for (const auto & part : non_detached_precommitted_parts)
            buf << " " << part->getDataPartStorage().getPartDirectory();
        buf << ".";
        if (!detached_precommitted_parts.empty())
        {
            buf << " Rolling back parts state to temporary and removing from working set:";
            for (const auto & part : detached_precommitted_parts)
                buf << " " << part->getDataPartStorage().getPartDirectory();
            buf << ".";
        }
        LOG_DEBUG(data.log, "Undoing transaction {}. {}", getTID(), buf.str());

        std::optional<DataPartsLock> own_lock;
        auto & lock = acquired_lock ? *acquired_lock : own_lock.emplace(data.lockParts());
        if (data.data_parts_indexes.empty())
        {
            /// Table was dropped concurrently and all parts (including PreActive parts) were cleared, so there's nothing to rollback
            if (!data.all_data_dropped)
            {
                Strings part_names;
                for (const auto & part : non_detached_precommitted_parts)
                    part_names.emplace_back(part->name);
                throw Exception(ErrorCodes::LOGICAL_ERROR, "There are some PreActive parts ({}) to rollback, "
                                "but data parts set is empty and table {} was not dropped. It's a bug",
                                fmt::join(part_names, ", "), data.getStorageID().getNameForLogs());
            }
        }
        else
        {
            data.removePartsFromWorkingSetImmediatelyAndSetTemporaryState(
                detached_precommitted_parts,
                lock);

            data.removePartsFromWorkingSet(txn,
                DataPartsVector(non_detached_precommitted_parts.begin(), non_detached_precommitted_parts.end()),
                /* clear_without_timeout = */ true, lock);
        }
    }

    endLeadershipAfterAbandonedPublish();
    clear();

    data.preactive_parts_cv.notify_all();

    if (undo_exception)
        std::rethrow_exception(undo_exception);
}

void MergeTreeData::Transaction::clear()
{
    chassert(precommitted_parts.size() >= precommitted_parts_need_rename.size());
    precommitted_parts.clear();
    precommitted_parts_need_rename.clear();
    published_parts_pending_commit.clear();
    published_renames_abandoned = false;
    publish_outcome_unknown = false;
    publish_replaces_parts = false;
    retraction_outlived_lease = false;
    commit_prepared = false;
    covered_parts_for_commit.clear();
    covering_parts.clear();
}

void MergeTreeData::Transaction::renameParts()
{
    /// Publish the parts with data before the empty ones. An empty part in the same batch is a
    /// retirement marker (e.g. the covering parts of `REPLACE PARTITION` under `leader_election`), and
    /// it sorts before the new parts because it covers the older block ranges. If the publish is
    /// interrupted and cannot be undone (the lease was lost, see `undoPublishedRenames`), a published
    /// marker without the published replacement would let the next leader delete the old rows while
    /// the new ones are lost with the temporary directories. In this order, an interrupted batch leaves
    /// the new parts next to the old ones instead, which keeps the data.
    std::vector<MutableDataPartPtr> parts_in_publish_order(precommitted_parts_need_rename.begin(), precommitted_parts_need_rename.end());
    std::stable_partition(parts_in_publish_order.begin(), parts_in_publish_order.end(),
        [](const MutableDataPartPtr & part) { return part->rows_count != 0; });

    for (const auto & part_need_rename : parts_in_publish_order)
    {
        /// Held from the check of the epoch until the rename below is done, see `takeover_publication_mutex`.
        std::shared_lock<SharedMutex> publication_lock;

        if (publish_fence_epoch)
        {
            /// Publishing a batch is not atomic: the lease can expire between two renames, and
            /// everything renamed so far is already visible under its persistent name. Re-check
            /// the fence before each rename, and undo the renames already done if it fails.
            try
            {
                /// Test hook: fail only after the first part of the batch has been published,
                /// which is exactly the window this fence closes.
                if (!published_parts_pending_commit.empty())
                {
                    fiu_do_on(FailPoints::merge_tree_leader_election_stale_lease_mid_batch_rename,
                    {
                        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                            "Simulated leadership loss in the middle of publishing a batch of parts (leader_election)");
                    });
                }

                publication_lock = lockPublicationAtEpoch(data, *publish_fence_epoch, part_need_rename->name);
            }
            catch (...)
            {
                undoPublishedRenames();
                throw;
            }

            /// `getPartDirectory` is already relative to the table root and keeps the parent
            /// directory of a part staged from the detached namespace (`detached/attaching_…` for
            /// `ATTACH PARTITION`), which is exactly what `renameTo` expects. The journal entry is
            /// kept until `commit` (not just for this call), so that a two-table operation whose
            /// OTHER side fails after this batch fully published can still undo it
            /// (see `undoPublishedRenames`).
            published_parts_pending_commit.emplace_back(part_need_rename, part_need_rename->getDataPartStorage().getPartDirectory());
        }

        LOG_TEST(data.log, "Renaming part to {}", part_need_rename->name);
        const UInt64 abandoned_storage_rollbacks_before = publish_fence_epoch ? data.getAbandonedStorageRollbacks() : 0;
        try
        {
            part_need_rename->renameTo(part_need_rename->name, true);
        }
        catch (...)
        {
            onPublishingRenameFailed(abandoned_storage_rollbacks_before);
            throw;
        }
    }
    precommitted_parts_need_rename.clear();
}

/// Abandons the parts that are still in the journal of published parts: they stay under their persistent names.
/// The decision is recorded first, by an assignment, and nothing is moved or allocated for it, so it cannot fail and
/// cannot be lost: the rollback of the transaction calls the undo again, also after an exception, and with a healthy
/// lease the undo of a journal that was not marked would rename back exactly the parts that had to stay.
///
/// The parts stay on the shared storage, and the rollback takes them out of the memory of this node. If the node
/// went on as the leader of the same epoch (the lease may be healthy: it is when the other side of a two-table
/// operation could not retract, when the part is never renamed back, and after a late heartbeat renews it), it would
/// write next to parts that it does not know: a merge of the parts that such a part replaces would then give a part
/// that intersects it. So the leadership of the epoch of the publish ends here, and the takeover that follows, by
/// this node or by another one, reads the parts from the storage as after any other change of the leader.
void MergeTreeData::Transaction::onPublishingRenameFailed(UInt64 abandoned_storage_rollbacks_before) noexcept
{
    if (publish_fence_epoch && data.getAbandonedStorageRollbacks() != abandoned_storage_rollbacks_before)
        publish_outcome_unknown = true;
}

void MergeTreeData::Transaction::endLeadershipAfterAbandonedPublish() noexcept
{
    if (!publish_fence_epoch)
        return;

    if (publish_outcome_unknown || (published_renames_abandoned && !published_parts_pending_commit.empty()))
        data.stepDownFromLeadershipEpoch(data.currentLeadershipEpoch());
}

void MergeTreeData::Transaction::abandonPublishedParts(std::string_view reason) noexcept
{
    published_renames_abandoned = true;

    if (publish_fence_epoch && !published_parts_pending_commit.empty())
        data.stepDownFromLeadershipEpoch(*publish_fence_epoch);

    try
    {
        for (const auto & entry : published_parts_pending_commit)
            LOG_WARNING(data.log, "Leaving published part {} in place: {}", entry.first->name, reason);
    }
    catch (...)
    {
        tryLogCurrentException(data.log, "While reporting the published parts that are left in place");
    }
}

void MergeTreeData::Transaction::undoPublishedRenames()
{
    /// Rename the published parts back to the temporary directories they came from. The command
    /// is aborted, so nothing of it may stay visible under a persistent name: otherwise the
    /// next leader would load parts of a DDL that failed. The temporary names are process-scoped
    /// under `leader_election` (`getPostfixForTempPartName`), so restoring them cannot collide
    /// with the new leader's own work. A rollback failure is a command failure too: swallowing it
    /// would claim the command was rejected while leaving a persistent part for the next leader.
    ///
    /// Each entry is consumed as soon as it is handled, and not earlier: an exception thrown while an
    /// entry is being handled (the paths below allocate) leaves it in the journal. Only the entries
    /// whose undo failed stay in the journal for a retry (e.g. by the transaction rollback after
    /// `validateCommitPreconditions` rethrows). A retry must not see an entry that was already
    /// restored: its part would then be at its recorded source, and `renameTo` with
    /// `remove_new_dir_if_exists` removes the destination before moving, i.e. it would delete the
    /// restored part (for `ATTACH PARTITION`, the detached input of the command). For the same reason
    /// an entry whose part is already at its recorded source is dropped without renaming: entries are
    /// journaled before the publishing rename, which can fail without moving the part.
    ///
    /// The undo is itself a write to shared storage, so it is done only while this node still holds
    /// the lease in the epoch of the publish. Otherwise another leader may already have taken over
    /// and adopted the published parts: for example, a merged part published before a stall, after
    /// which the new leader removed the covered source parts. Renaming it away would then lose the
    /// data. The parts are left in place instead, exactly as if this node had crashed right after
    /// the publish, which the next leader has to handle anyway.
    ///
    /// Ownership is rechecked before every entry, not only once: each undo is a remote rename that
    /// can stall long enough for the lease to expire, and a successor can then adopt the remaining
    /// published parts. Once ownership is lost, the rest of the journal is abandoned.
    ///
    /// A check before a rename does not tell when the rename reaches the storage: the request can stall on its
    /// way for longer than the lease lasts, and then it renames away a part that another leader has adopted.
    /// The rows of a part that replaces nothing (a rejected `INSERT` or `ATTACH`) were never acknowledged, and an
    /// empty part has no rows. But a part with data that replaces other parts, the result of a merge or of a
    /// mutation, is the only copy of acknowledged rows once the leader that adopted it has removed the parts that
    /// it replaces, and a late rename would take that copy away. No check on this node can exclude it, so such a
    /// part is never renamed back, whatever the state of the lease is. It holds the rows of the parts that it
    /// replaces (with the mutation applied, if it is one), so leaving it published is correct, and this node reads
    /// it from the storage like any other leader would (see `abandonPublishedParts`).
    ///
    /// An empty result of a merge (all the rows have expired or cancelled each other) or of a mutation (it has
    /// deleted all the rows) is not renamed back either.
    /// It has no rows to lose, but it is what keeps the rows of the parts that it replaces removed: the leader
    /// that adopted it may have removed only some of those parts when a late rename takes the empty part away,
    /// and the rest of them would be loaded as active again.
    ///
    /// The disk keeps the same rule for the reversal that it makes on its own. When the transaction that renames
    /// a part to its final name fails in the middle (the request may have reached the storage although it has
    /// reported a failure), the disk neither takes the rename back nor removes the blobs of the part, whatever the
    /// state of the lease is, and it ends the leadership of the epoch (see `UndoFence`, and
    /// `LeaseHolderAsSharedPathWriter` in `StorageMergeTree.cpp`). So a publish that has failed may still be on the
    /// storage, like a publish that was abandoned here.
    ///
    /// For the other parts the lease is checked once more after the rename back has returned. If it was lost in
    /// the meantime, the rename may have reached the storage after an adoption, so the caller is told
    /// (`publishMayHaveBeenAdopted`): the other side of a two-table operation must then keep its publish,
    /// because the rows that it moved may be nowhere else.
    ///
    /// An abandoned journal is never undone, whoever abandoned it and whatever the state of the lease is now.
    if (published_renames_abandoned)
        return;

    auto owns_publish_epoch = [&]
    {
        return !publish_fence_epoch || data.holdsLeaseOfEpoch(*publish_fence_epoch);
    };

    /// Compare whole paths: the recorded source is relative to the table root (`detached/attaching_...`),
    /// while after a rename `getPartDirectory` holds only the last component.
    auto is_at_recorded_source = [&](const auto & entry)
    {
        const auto current_path = fs::path(entry.first->getDataPartStorage().getRelativePath()).lexically_normal();
        const auto source_path = (fs::path(data.relative_data_path) / entry.second / "").lexically_normal();
        return current_path == source_path;
    };

    if (publish_fence_epoch && publish_replaces_parts)
    {
        /// Unless nothing was published: an entry is journaled before its publishing rename, which can fail
        /// without moving the part. It can also fail after the storage has moved the part, when the disk could
        /// not take the rename back, and the part object does not tell these apart: then `publish_outcome_unknown`
        /// is set, and the leadership ends when the parts of the transaction are out of the working set.
        if (std::ranges::all_of(published_parts_pending_commit, is_at_recorded_source))
            published_parts_pending_commit.clear();
        else
            abandonPublishedParts("the result of a merge or of a mutation, or a part with data that replaces other parts, is not renamed back once it is published");
        return;
    }

    std::exception_ptr first_exception;

    /// The journal is walked backwards. The entries before `num_unvisited` are not visited yet, and the ones
    /// after them are the entries whose undo failed: they stay where they are, so the journal keeps its order.
    size_t num_unvisited = published_parts_pending_commit.size();
    while (num_unvisited > 0)
    {
        if (!owns_publish_epoch())
        {
            /// The entries whose undo failed earlier are not retried by anyone else either.
            abandonPublishedParts("this node no longer holds the leader lease in the epoch of the publish");
            first_exception = nullptr;
            break;
        }

        const size_t index = num_unvisited - 1;
        auto & entry = published_parts_pending_commit[index];

        if (!is_at_recorded_source(entry))
        {
            try
            {
                LOG_DEBUG(data.log, "Renaming part {} back to {}: the batch was aborted", entry.first->name, entry.second);
                entry.first->renameTo(entry.second, true);
            }
            catch (...)
            {
                tryLogCurrentException(data.log, "Cannot rename part " + entry.first->name + " back to " + entry.second);

                if (!first_exception)
                    first_exception = std::current_exception();

                /// The entry stays in the journal.
                --num_unvisited;
                continue;
            }

            /// The rename was sent with the lease held. Whether it also reached the storage with the lease held
            /// is known only if the lease is still held now. The next iteration leaves the rest in place.
            if (!owns_publish_epoch())
            {
                retraction_outlived_lease = true;
                LOG_WARNING(data.log,
                    "Part {} is renamed back to {}, but this node lost the leader lease of the epoch of the publish "
                    "in the meantime: another leader may have adopted the part before the rename",
                    entry.first->name, entry.second);
            }
        }

        /// The part is at its recorded source. Erasing moves the entries after this one, which does not throw.
        published_parts_pending_commit.erase(published_parts_pending_commit.begin() + static_cast<std::ptrdiff_t>(index));
        --num_unvisited;
    }

    if (first_exception)
        std::rethrow_exception(first_exception);
}

std::exception_ptr MergeTreeData::Transaction::undoPublishedRenamesForRollback() noexcept
{
    try
    {
        undoPublishedRenames();
        return nullptr;
    }
    catch (...)
    {
        auto exception = std::current_exception();
        abandonPublishedParts("cannot rename the part back while rolling back the transaction");
        return exception;
    }
}

void MergeTreeData::Transaction::abandonPublishedRenames() noexcept
{
    abandonPublishedParts("the other side of the operation cannot retract its publish");
}

bool MergeTreeData::Transaction::isAbandonedPublishedPart(const MutableDataPartPtr & part) const
{
    return published_renames_abandoned
        && std::ranges::any_of(published_parts_pending_commit, [&](const auto & entry) { return entry.first == part; });
}

MergeTreeData::MutableDataPartsVector MergeTreeData::Transaction::getAbandonedPublishedParts() const
{
    MutableDataPartsVector res;
    if (published_renames_abandoned)
    {
        res.reserve(published_parts_pending_commit.size());
        for (const auto & entry : published_parts_pending_commit)
            res.push_back(entry.first);
    }
    return res;
}

void MergeTreeData::Transaction::validateCommitPreconditions(bool undo_published_renames_on_failure)
{
    if (publish_fence_epoch)
    {
        /// The parts of this transaction were published under the leadership epoch that
        /// admitted the operation. A plain leadership check would let a node that lost and
        /// reacquired the lease commit parts prepared under the previous epoch, racing the
        /// writes the interim leader may have made. And when the check fails, the published
        /// renames must be undone: everything this transaction renamed is already visible
        /// under a persistent name on shared storage, where the next leader would load it
        /// even though the client gets an exception.
        try
        {
            /// Test hook: deterministically simulate a leadership loss between the publishing
            /// rename(s) and the commit, which is exactly the window this fence closes.
            fiu_do_on(FailPoints::merge_tree_leader_election_stale_lease_before_commit,
            {
                throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                    "Simulated leadership loss between the publishing renames and the commit (leader_election)");
            });

            data.assertWritableLeaderAtEpoch(*publish_fence_epoch);
        }
        catch (...)
        {
            if (undo_published_renames_on_failure)
                undoPublishedRenames();
            throw;
        }
    }
    else
        data.assertCanCommitTransaction();

    commit_preconditions_validated = true;
}

MergeTreeData::DataPartsVector MergeTreeData::Transaction::commit(bool is_refresh)
{
    auto lock = data.lockParts();
    return commit(lock, is_refresh);
}

void MergeTreeData::Transaction::prepareCommit(DataPartsLock & acquired_parts_lock, bool is_refresh)
{
    if (commit_prepared)
        return;

    /// Refresh-path commits (`loadNewlyAppearedParts`) only add parts that already exist on
    /// shared storage to the local in-memory index; they do not produce new data. Followers
    /// under `leader_election` must be able to run this path to keep their part view fresh,
    /// so the leadership assertion is skipped in that case.
    if (!is_refresh && !commit_preconditions_validated)
        validateCommitPreconditions();

    if (!isEmpty())
    {
        if (!precommitted_parts_need_rename.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Parts had not been renamed");

        for (const auto & part : precommitted_parts)
            if (part->getDataPartStorage().hasActiveTransaction())
                part->getDataPartStorage().commitTransaction();

        /// Before `addNewPartAndRemoveCovered` records the removal of the parts they replace.
        DeferredPartsSync parts_to_sync;
        for (const auto & part : precommitted_parts)
            if (part->sync_before_commit
                && data.getStoragePolicy()->getDiskByName(part->getDataPartStorage().getDiskName())->getDataSourceDescription().type
                    == DataSourceType::Local)
                parts_to_sync.add(part);
        parts_to_sync.syncAll();

        /// Collect covered parts and call addNewPartAndRemoveCovered before NOEXCEPT_SCOPE,
        /// because lockRemovalTID inside addNewPartAndRemoveCovered can throw SERIALIZATION_ERROR.
        covered_parts_for_commit.clear();
        covered_parts_for_commit.reserve(precommitted_parts.size());

        covering_parts.clear();
        covering_parts.reserve(precommitted_parts.size());

        for (const auto & part : precommitted_parts)
        {
            DataPartPtr covering_part;
            DataPartsVector covered_parts = data.getActivePartsToReplace(part->info, part->name, covering_part, acquired_parts_lock);

            if (txn)
            {
                /// outdated parts should be also collected here
                /// the visible outdated parts should be tried to be removed
                /// more likely the conflict happens at the removing visible outdated parts, what is right actually
                DataPartsVector covered_outdated_parts = data.getCoveredOutdatedParts(part, acquired_parts_lock);

                LOG_TEST(
                    data.log,
                    "Got {} outdated parts covered by {} (TID {} CSN {}): {}",
                    covered_outdated_parts.size(),
                    part->getNameWithState(),
                    txn->tid,
                    txn->getSnapshot(),
                    fmt::join(getPartsNames(covered_outdated_parts), ", "));
                data.filterVisibleDataParts(covered_outdated_parts, txn->getSnapshot(), txn->tid);

                std::move(covered_outdated_parts.begin(), covered_outdated_parts.end(), std::back_inserter(covered_parts));
            }

            covering_parts.push_back(std::move(covering_part));
            covered_parts_for_commit.push_back(std::move(covered_parts));
        }

        bool removes_covered_parts = false;
        for (size_t idx = 0; idx < covering_parts.size(); ++idx)
            removes_covered_parts |= !covering_parts[idx] && !covered_parts_for_commit[idx].empty();

        if (removes_covered_parts)
            FailPointInjection::pauseFailPoint(FailPoints::merge_tree_commit_pause_before_removing_covered_parts);

        /// Remove the covered parts. Skip when a covering part exists -- NOEXCEPT_SCOPE below
        /// marks the precommitted part obsolete instead.
        /// Without a transaction the whole batch is locked first and written afterwards, so that a
        /// conflict on one covered part cannot leave the previous ones durably removed by a
        /// statement that ends up failing. See NonTransactionalRemovalLocks.
        {
            NonTransactionalRemovalLocks removal_locks;
            size_t idx = 0;
            for (const auto & part : precommitted_parts)
            {
                if (!covering_parts[idx])
                    MergeTreeTransaction::addNewPartAndRemoveCovered(
                        data.shared_from_this(), part, covered_parts_for_commit[idx], txn, LockKind::REMOVAL, &removal_locks);
                ++idx;
            }

            /// Everything above leaves the covered parts intact if it throws. This does not: it
            /// writes the removal of the parts one by one. Tell the caller if it stopped in the middle.
            removal_of_covered_parts_may_be_partially_stored = !removal_locks.empty();
            removal_locks.store();
            removal_of_covered_parts_may_be_partially_stored = false;
        }
    }

    commit_prepared = true;
}

MergeTreeData::DataPartsVector MergeTreeData::Transaction::commit(DataPartsLock & acquired_parts_lock, bool is_refresh)
{
    /// Everything that can throw happens here; after it returns, this function cannot fail.
    prepareCommit(acquired_parts_lock, is_refresh);

    DataPartsVector total_covered_parts;

    if (!isEmpty())
    {
        NOEXCEPT_SCOPE({
            auto current_time = time(nullptr);

            size_t add_bytes = 0;
            size_t add_rows = 0;
            size_t add_parts = 0;

            size_t reduce_bytes = 0;
            size_t reduce_rows = 0;
            size_t reduce_parts = 0;

            size_t part_idx = 0;
            for (const auto & part : precommitted_parts)
            {
                DataPartPtr covering_part;
                DataPartsVector covered_parts = data.getActivePartsToReplace(part->info, part->name, covering_part, acquired_parts_lock);
                if (covering_part)
                {
                    /// It's totally fine for zero-level parts, because of possible race condition between ReplicatedMergeTreeSink and
                    /// background queue execution (new part is added to ZK before this function is called,
                    /// so other replica may produce covering part and replication queue may download covering part).
                    if (part->info.level)
                        LOG_WARNING(data.log, "Tried to commit obsolete part {} covered by {}", part->name, covering_part->getNameWithState());
                    else
                        LOG_INFO(data.log, "Tried to commit obsolete part {} covered by {}", part->name, covering_part->getNameWithState());

                    part->remove_time.store(0, std::memory_order_relaxed); /// The part will be removed without waiting for old_parts_lifetime seconds.
                    data.modifyPartState(part, DataPartState::Outdated, acquired_parts_lock);
                }
                else
                {
                    /// Use the covered parts computed before NOEXCEPT_SCOPE.
                    /// addNewPartAndRemoveCovered was already called above (before NOEXCEPT_SCOPE).
                    covered_parts = std::move(covered_parts_for_commit[part_idx]);

                    total_covered_parts.insert(total_covered_parts.end(), covered_parts.begin(), covered_parts.end());
                    for (const auto & covered_part : covered_parts)
                    {
                        covered_part->remove_time.store(current_time, std::memory_order_relaxed);

                        reduce_bytes += covered_part->getBytesOnDisk();
                        reduce_rows += covered_part->rows_count;

                        data.modifyPartState(covered_part, DataPartState::Outdated, acquired_parts_lock);
                        data.removePartContributionToColumnAndSecondaryIndexSizes(covered_part);
                        data.removePartContributionToUncompressedBytesInPatches(covered_part);
                    }

                    reduce_parts += covered_parts.size();

                    add_bytes += part->getBytesOnDisk();
                    add_rows += part->rows_count;
                    ++add_parts;

                    data.modifyPartState(part, DataPartState::Active, acquired_parts_lock);
                    data.addPartContributionToColumnAndSecondaryIndexSizes(part);
                    data.addPartContributionToUncompressedBytesInPatches(part);
                }
                ++part_idx;
            }

            data.updateSerializationHints(precommitted_parts, total_covered_parts, acquired_parts_lock);

            /// The covered parts may outweigh the added ones, so the differences are negative then. They are computed
            /// modulo 2^64 and converted to signed afterwards: the counters of a part are read from its files, so a cast
            /// before the subtraction could overflow signed arithmetic. The totals are updated modulo 2^64 as well.
            ssize_t diff_bytes = static_cast<ssize_t>(common::subIgnoreOverflow(add_bytes, reduce_bytes));
            ssize_t diff_rows = static_cast<ssize_t>(common::subIgnoreOverflow(add_rows, reduce_rows));
            ssize_t diff_parts = static_cast<ssize_t>(common::subIgnoreOverflow(add_parts, reduce_parts));
            data.increaseDataVolume(diff_bytes, diff_rows, diff_parts);
        });
    }
    clear();

    data.preactive_parts_cv.notify_all();
    data.triggerStreamingSubscriptionEnrichment();

    return total_covered_parts;
}

bool MergeTreeData::isPrimaryOrMinMaxKeyColumnPossiblyWrappedInFunctions(
    const ASTPtr & node, const StorageMetadataPtr & metadata_snapshot) const
{
    const String column_name = node->getColumnName();

    for (const auto & name : metadata_snapshot->getPrimaryKeyColumns())
        if (column_name == name)
            return true;

    for (const auto & [name, _] : getMinMaxColumns(*metadata_snapshot, getSettings()))
        if (column_name == name)
            return true;

    if (const auto * func = node->as<ASTFunction>())
        if (func->arguments->children.size() == 1)
            return isPrimaryOrMinMaxKeyColumnPossiblyWrappedInFunctions(func->arguments->children.front(), metadata_snapshot);

    return false;
}

namespace
{

/// NULL and NaN sort above every ordinary value in a key while min/max skip them, so a bound
/// holding one at any depth does not answer the aggregate.
bool containsOrderInconsistentValue(const Field & field)
{
    return anyFieldSatisfies(field, [](const Field & f) { return f.isNull() || isNaNField(f); });
}

/// Both ends the same degenerate value means the part holds no ordinary comparable value, which only
/// follows when the pair samples both physical ends. Matched by exact value, because the whole-universe
/// pair [-Inf, +Inf] means "nothing is known" and must not qualify.
bool isRepeatedDegenerateBound(const Field & left, const Field & right)
{
    auto is_plain_null = [](const Field & f) { return f.isNull() && !f.isPositiveInfinity() && !f.isNegativeInfinity(); };

    if (is_plain_null(left) && is_plain_null(right))
        return true;
    if (left.isPositiveInfinity() && right.isPositiveInfinity())
        return true;
    return isNaNField(left) && isNaNField(right);
}

/// A minmax column's bounds are computed per column, so a Tuple bound is a component-wise
/// envelope that need not be any row. The other composites select a real row and stay usable.
bool isUnusableComputedBound(const Field & left, const Field & right, const Field & value)
{
    if (isRepeatedDegenerateBound(left, right))
        return false;
    return containsOrderInconsistentValue(value) || value.getType() == Field::Types::Tuple;
}

/// The primary key's bounds are stored index rows, so a composite is a genuine value here and only
/// order-inconsistent leaves break the equivalence. Without a final mark the index samples granule
/// starts only, so its last entry is not the part's last row and the pair proves nothing.
bool isUnusableIndexBound(const Field & left, const Field & right, const Field & value, bool bounds_sample_both_ends)
{
    if (bounds_sample_both_ends && isRepeatedDegenerateBound(left, right))
        return false;
    return containsOrderInconsistentValue(value);
}

}

Block MergeTreeData::getMinMaxCountProjectionBlock(
    const StorageMetadataPtr & metadata_snapshot,
    const Names & required_columns,
    const ActionsDAG * filter_dag,
    const RangesInDataParts & parts,
    const PartitionIdToMaxBlock * max_block_numbers_to_read,
    ContextPtr query_context) const
{
    if (!metadata_snapshot->minmax_count_projection)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Cannot find the definition of minmax_count projection but it's used in current query. "
                        "It's a bug");

    auto block = metadata_snapshot->minmax_count_projection->sample_block.cloneEmpty();
    bool need_primary_key_max_column = false;
    const auto & primary_key_max_column_name = metadata_snapshot->minmax_count_projection->primary_key_max_column_name;
    NameSet required_columns_set(required_columns.begin(), required_columns.end());

    if (!primary_key_max_column_name.empty())
        need_primary_key_max_column = required_columns_set.contains(primary_key_max_column_name);

    auto partition_minmax_count_columns = block.mutateColumns();
    auto partition_minmax_count_column_names = block.getNames();
    auto insert = [](ColumnAggregateFunction & column, const Field & value)
    {
        auto func = column.getAggregateFunction();
        Arena & arena = column.createOrGetArena();
        column.insertDefault();
        auto * place = column.getData().back();
        if (const AggregateFunctionCount * /*agg_count*/ _ = typeid_cast<const AggregateFunctionCount *>(func.get()))
            AggregateFunctionCount::set(place, value.safeGet<UInt64>());
        else
        {
            auto value_column = func->getArgumentTypes().front()->createColumnConst(1, value)->convertToFullColumnIfConst();
            const auto * value_column_ptr = value_column.get();
            func->add(place, &value_column_ptr, 0, &arena);
        }
    };

    Block virtual_columns_block;
    auto virtual_block = getHeaderWithVirtualsForFilter(metadata_snapshot);
    bool has_virtual_column
        = std::any_of(required_columns.begin(), required_columns.end(), [&](const auto & name) { return virtual_block.has(name); });
    if (has_virtual_column || filter_dag)
    {
        virtual_columns_block = getBlockWithVirtualsForFilter(metadata_snapshot, parts, /*ignore_empty=*/true);
        if (virtual_columns_block.rows() == 0)
            return {};
    }

    size_t rows = parts.size();
    ColumnPtr part_name_column;
    ConditionTemplate<KeyCondition>::Ptr minmax_idx_condition;
    std::optional<PartitionPruner> partition_pruner;
    DataTypes minmax_columns_types;
    if (filter_dag)
    {
        const auto data_settings = getSettings();

        if (auto minmax_columns = getMinMaxColumns(*metadata_snapshot, data_settings); !minmax_columns.empty())
        {
            minmax_columns_types = minmax_columns.getTypes();

            auto key_condition_factory = [query_context, metadata_snapshot, minmax_columns, data_settings](const ActionsDAG *, const ActionsDAG::Node * predicate)
            {
                ActionsDAGWithInversionPushDown wrapped(predicate, query_context, /* boolean_context */ false);
                return KeyCondition{
                    wrapped, query_context, minmax_columns.getNames(),
                    MergeTreeData::getMinMaxExpr(*metadata_snapshot, data_settings, ExpressionActionsSettings(query_context)),
                    /*single_point=*/false,
                    /*skip_analysis=*/!query_context->getSettingsRef()[Setting::use_partition_pruning]};
            };
            auto inverted_dag = std::make_shared<ActionsDAGWithInversionPushDown>(filter_dag->getOutputs().front(), query_context, /* boolean_context */ true);
            minmax_idx_condition = std::make_shared<ConditionTemplate<KeyCondition>>(inverted_dag, std::move(key_condition_factory), metadata_snapshot, query_context, /*skip_folding_=*/!query_context->getSettingsRef()[Setting::use_constant_folding_in_index_analysis]);
        }

        if (metadata_snapshot->hasPartitionKey())
        {
            ActionsDAGWithInversionPushDown inverted_dag(filter_dag->getOutputs().front(), query_context, /* boolean_context */ true);
            const auto & query_settings = query_context->getSettingsRef();

            partition_pruner.emplace(
                metadata_snapshot,
                inverted_dag,
                query_context,
                /*strict=*/false,
                /*skip_analysis_=*/!query_settings[Setting::use_partition_pruning]);
        }

        const auto * predicate = filter_dag->getOutputs().at(0);

        // Generate valid expressions for filtering
        VirtualColumnUtils::filterBlockWithPredicate(
            predicate, virtual_columns_block, query_context, /*allow_filtering_with_partial_predicate =*/true);

        rows = virtual_columns_block.rows();

        /// A physical column named `_part` shadows the virtual one, which is then absent from the
        /// block (see `getHeaderWithVirtualsForFilter`), so the surviving rows cannot be mapped back
        /// to parts. Decline the projection instead of failing the query; the caller falls back to an
        /// ordinary read.
        if (!virtual_columns_block.has("_part"))
            return {};

        part_name_column = virtual_columns_block.getByName("_part").column;
    }

    auto filter_column = ColumnUInt8::create();
    auto & filter_column_data = filter_column->getData();

    /// published only when the block is returned, otherwise the ordinary read counts the same parts
    size_t granules_dropped_by_partition_key = 0;
    DataPartsVector real_parts;
    real_parts.reserve(rows);
    for (size_t row = 0, part_idx = 0; row < rows; ++row, ++part_idx)
    {
        if (part_name_column)
        {
            while (parts[part_idx].data_part->name != part_name_column->getDataAt(row))
                ++part_idx;
        }

        const auto & part = parts[part_idx].data_part;

        if (part->isEmpty())
            continue;

        if (!part->getMinMaxIndex()->initialized)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Found a non-empty part with uninitialized minmax_idx. It's a bug");

        filter_column_data.emplace_back();

        if (max_block_numbers_to_read)
        {
            auto blocks_iterator = max_block_numbers_to_read->find(part->info.getPartitionId());
            if (blocks_iterator == max_block_numbers_to_read->end() || part->info.max_block > blocks_iterator->second)
                continue;
        }

        if (minmax_idx_condition && !minmax_idx_condition->generateForPart(part).checkInHyperrectangle(part->getMinMaxIndex()->hyperrectangle, minmax_columns_types).can_be_true)
        {
            granules_dropped_by_partition_key += part->index_granularity->getMarksCountWithoutFinal();
            continue;
        }

        if (partition_pruner && partition_pruner->canBePruned(*part))
        {
            granules_dropped_by_partition_key += part->index_granularity->getMarksCountWithoutFinal();
            continue;
        }

        /// It's extremely rare that some parts have final marks while others don't. To make it
        /// straightforward, disable minmax_count projection when `max(pk)' encounters any part with
        /// no final mark.
        if (need_primary_key_max_column && !part->index_granularity->hasFinalMark())
            return {};

        real_parts.push_back(part);
        filter_column_data.back() = 1;
    }

    if (real_parts.empty())
        return {};

    FilterDescription filter(*filter_column);
    for (size_t i = 0; i < virtual_columns_block.columns(); ++i)
    {
        ColumnPtr & column = virtual_columns_block.safeGetByPosition(i).column;
        column = column->filter(*filter.data, -1);
    }

    size_t pos = 0;
    for (size_t i : metadata_snapshot->minmax_count_projection->partition_value_indices)
    {
        if (required_columns_set.contains(partition_minmax_count_column_names[pos]))
            for (const auto & part : real_parts)
                partition_minmax_count_columns[pos]->insert(part->partition.value[i]);
        ++pos;
    }

    size_t partitioning_columns_count = metadata_snapshot->getColumnsRequiredForPartitionKey().size();
    for (size_t i = 0; i < partitioning_columns_count; ++i)
    {
        if (required_columns_set.contains(partition_minmax_count_column_names[pos]))
        {
            for (const auto & part : real_parts)
            {
                const auto & range = part->getMinMaxIndex()->hyperrectangle[i];
                if (isUnusableComputedBound(range.left, range.right, range.left))
                    return {};
                auto & min_column = assert_cast<ColumnAggregateFunction &>(*partition_minmax_count_columns[pos]);
                insert(min_column, range.left);
            }
        }
        ++pos;

        if (required_columns_set.contains(partition_minmax_count_column_names[pos]))
        {
            for (const auto & part : real_parts)
            {
                const auto & range = part->getMinMaxIndex()->hyperrectangle[i];
                if (isUnusableComputedBound(range.left, range.right, range.right))
                    return {};
                auto & max_column = assert_cast<ColumnAggregateFunction &>(*partition_minmax_count_columns[pos]);
                insert(max_column, range.right);
            }
        }
        ++pos;
    }

    if (!primary_key_max_column_name.empty())
    {
        if (required_columns_set.contains(partition_minmax_count_column_names[pos]))
        {
            for (const auto & part : real_parts)
            {
                auto index = part->getIndex();
                const auto & primary_key_column = *index->at(0);
                Field lowest = primary_key_column[0];
                Field highest = primary_key_column[primary_key_column.size() - 1];
                if (isUnusableIndexBound(lowest, highest, lowest, part->index_granularity->hasFinalMark()))
                    return {};
                auto & min_column = assert_cast<ColumnAggregateFunction &>(*partition_minmax_count_columns[pos]);
                insert(min_column, lowest);
            }
        }
        ++pos;

        if (required_columns_set.contains(partition_minmax_count_column_names[pos]))
        {
            for (const auto & part : real_parts)
            {
                auto index = part->getIndex();
                const auto & primary_key_column = *index->at(0);
                Field lowest = primary_key_column[0];
                Field highest = primary_key_column[primary_key_column.size() - 1];
                if (isUnusableIndexBound(lowest, highest, highest, part->index_granularity->hasFinalMark()))
                    return {};
                auto & max_column = assert_cast<ColumnAggregateFunction &>(*partition_minmax_count_columns[pos]);
                insert(max_column, highest);
            }
        }
        ++pos;
    }

    bool has_count
        = std::any_of(required_columns.begin(), required_columns.end(), [&](const auto & name) { return startsWith(name, "count"); });
    if (has_count)
    {
        for (const auto & part : real_parts)
        {
            auto & column = assert_cast<ColumnAggregateFunction &>(*partition_minmax_count_columns.back());
            insert(column, part->rows_count);
        }
    }

    block.setColumns(std::move(partition_minmax_count_columns));

    Block res;
    for (const auto & name : required_columns)
    {
        if (virtual_columns_block.has(name))
            res.insert(virtual_columns_block.getByName(name));
        else if (block.has(name))
            res.insert(block.getByName(name));
        else if (startsWith(name, "count")) // special case to match count(...) variants
        {
            const auto & column = block.getByName("count()");
            res.insert({column.column, column.type, name});
        }
        else
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Cannot find column {} in minmax_count projection but query analysis still selects this projection. It's a bug",
                name);
    }

    ProfileEvents::increment(ProfileEvents::GranulesDroppedByPartitionKey, granules_dropped_by_partition_key);
    return res;
}

ActionDAGNodes MergeTreeData::getFiltersForPrimaryKeyAnalysis(const InterpreterSelectQuery & select)
{
    const auto & analysis_result = select.getAnalysisResult();
    const auto & before_where = analysis_result.before_where;
    const auto & where_column_name = analysis_result.where_column_name;

    ActionDAGNodes filter_nodes;
    if (auto additional_filter_info = select.getAdditionalQueryInfo())
        filter_nodes.nodes.push_back(&additional_filter_info->actions.findInOutputs(additional_filter_info->column_name));

    if (before_where)
        filter_nodes.nodes.push_back(&before_where->dag.findInOutputs(where_column_name));

    return filter_nodes;
}

UInt64 MergeTreeData::estimateNumberOfRowsToRead(
    ContextPtr query_context, const StorageSnapshotPtr & storage_snapshot, const SelectQueryInfo & query_info) const
{
    const auto & snapshot_data = assert_cast<const MergeTreeData::SnapshotData &>(*storage_snapshot->data);

    MergeTreeDataSelectExecutor reader(*this);
    auto result_ptr = reader.estimateNumMarksToRead(
        *snapshot_data.parts,
        snapshot_data.mutations_snapshot,
        storage_snapshot->metadata->getColumns().getAll().getNames(),
        storage_snapshot->metadata,
        query_info,
        /*top_k_filter_info=*/std::nullopt,
        query_context,
        query_context->getSettingsRef()[Setting::max_threads],
        /*max_block_numbers_to_read=*/nullptr,
        /// This is the pre-plan estimate for automatic parallel-replicas sizing. It runs before
        /// `tryOptimizeTopK`, so it cannot know whether the read will be stamped as a TopK read, and
        /// therefore whether the `use_query_condition_cache_for_top_k` gate applies to it. Analyzing an
        /// `ORDER BY ... LIMIT n` query as an apparent plain read here would let it reuse plain
        /// `SELECT ... WHERE` entries (changing the estimate, and with it `max_parallel_replicas`) and
        /// record index-analysis exclusions back under the plain condition hash - exactly the
        /// interaction the gate is supposed to prevent. The estimate is a throwaway analysis, so simply
        /// do not touch the cache here; the read that actually executes runs its own analysis with the
        /// gate that matches its final shape.
        /*use_query_condition_cache=*/false);

    UInt64 total_rows = result_ptr->selected_rows;
    if (query_info.trivial_limit > 0 && query_info.trivial_limit < total_rows)
        total_rows = query_info.trivial_limit;
    return total_rows;
}

void MergeTreeData::checkColumnFilenamesForCollision(const StorageInMemoryMetadata & metadata, bool throw_on_error) const
{
    auto settings = getDefaultSettings();
    if (metadata.hasSettingsChanges())
    {
        const auto settings_changes_ast = metadata.getSettingsChanges();
        const auto & changes = settings_changes_ast->as<const ASTSetQuery &>().changes;
        settings->applyChangesLeavingDiskUnresolved(changes);
    }

    checkColumnFilenamesForCollision(metadata.getColumns(), *settings, throw_on_error);
}

namespace
{

/// Two streams that render to the same file name, and so end up written into one file.
struct StreamFileNameCollision
{
    String stream_name;
    String full_stream_name;
    String other_full_stream_name;
    NameAndTypePair column;
    /// Not set when both streams belong to `column`.
    std::optional<NameAndTypePair> other_column;
};

/// File names are rendered as they would be for a part written with the given serialization versions.
std::optional<StreamFileNameCollision> findStreamFileNameCollision(
    const NamesAndTypesList & columns_list,
    const MergeTreeSettings & settings,
    MergeTreeMapSerializationVersion map_serialization_version,
    MergeTreeObjectSharedDataSerializationVersion object_shared_data_serialization_version,
    MergeTreeDataPartType data_part_type)
{
    SerializationInfo::Settings serialization_settings
    {
        static_cast<double>(settings[MergeTreeSetting::ratio_of_defaults_for_sparse_serialization]),
        false,
        settings[MergeTreeSetting::compute_exact_num_defaults_for_sparse_columns],
        settings[MergeTreeSetting::serialization_info_version],
        settings[MergeTreeSetting::string_serialization_version],
        settings[MergeTreeSetting::nullable_serialization_version],
        map_serialization_version,
        settings[MergeTreeSetting::propagate_types_serialization_versions_to_nested_types],
    };

    ISerialization::EnumerateStreamsSettings enumerate_settings;
    enumerate_settings.object_serialization_version = settings[MergeTreeSetting::object_serialization_version];
    enumerate_settings.object_shared_data_serialization_version = object_shared_data_serialization_version;
    /// The SHARED typed paths of JSON are checked stored separately whatever the table's limit, so that the type stays
    /// valid in every layout, as ordinary typed paths are.
    enumerate_settings.max_shared_typed_paths_to_store_separately_in_compact_parts = std::numeric_limits<size_t>::max();
    enumerate_settings.data_part_type = data_part_type;
    /// Dynamic streams stay enumerated (the default), so the typed paths and the typed shared data of JSON take part in
    /// the check.

    std::unordered_map<String, std::pair<String, NameAndTypePair>> stream_name_to_column;

    for (const auto & column : columns_list)
    {
        std::unordered_map<String, String> column_streams;
        std::optional<StreamFileNameCollision> collision;

        auto callback = [&](const auto & substream_path)
        {
            auto full_stream_name = ISerialization::getFileNameForStream(column, substream_path, ISerialization::StreamFileNameSettings(settings));
            String stream_name = replaceFileNameToHashIfNeeded(full_stream_name, settings, nullptr);
            auto [it, inserted] = column_streams.emplace(stream_name, full_stream_name);
            /// Keep the first one: which later collision gets reported would depend on the enumeration order.
            if (!inserted && !collision)
                collision = StreamFileNameCollision{stream_name, full_stream_name, it->second, column, {}};
        };

        /// With a column the streams are enumerated as a writer chooses them.
        auto serialization = column.type->getSerialization(serialization_settings);
        auto substream_data = ISerialization::SubstreamData(serialization).withType(column.type).withColumn(column.type->createColumn(*serialization));
        serialization->enumerateStreams(enumerate_settings, callback, substream_data);

        if (collision)
            return collision;

        for (const auto & [stream_name, full_stream_name] : column_streams)
        {
            auto [it, inserted] = stream_name_to_column.emplace(stream_name, std::pair{full_stream_name, column});
            if (!inserted)
            {
                const auto & [other_full_stream_name, other_column] = it->second;
                return StreamFileNameCollision{stream_name, full_stream_name, other_full_stream_name, column, other_column};
            }
        }
    }

    return {};
}

}

void MergeTreeData::checkColumnFilenamesForCollision(const ColumnsDescription & columns, const MergeTreeSettings & settings, bool throw_on_error) const
{
    auto columns_list = columns.getAllPhysical();
    if (settings[MergeTreeSetting::share_nested_offsets])
    {
        auto physical_columns = std::move(columns_list);
        columns_list = Nested::collect(physical_columns);

        /// `Nested::collect` drops a non-flattened Nested whose name prefix is a flattened Nested group, but its streams are still written.
        auto collected_names = columns_list.getNameSet();
        for (const auto & column : physical_columns)
            if (isNested(column.type) && !collected_names.contains(column.name))
                columns_list.push_back(column);

        /// The members of a flattened Nested read their array sizes as the group's `size0`, so no member can have that name.
        /// A column of type `Nested` has no shared offsets: its own `size0` is resolved like any other name.
        auto physical_names = physical_columns.getNameSet();
        for (const auto & column : columns_list)
        {
            if (!isNested(column.type) || physical_names.contains(column.name))
                continue;

            const auto & member_names = assert_cast<const DataTypeNestedCustomName &>(*column.type->getCustomName()).getNames();
            if (std::ranges::find(member_names, "size0") == member_names.end())
                continue;

            String message = fmt::format(
                "Column '{}' is named like the array sizes the columns of Nested '{}' share (setting 'share_nested_offsets'). "
                "Reading the array sizes of the other columns of '{}' fails until it is renamed",
                Nested::concatenateName(column.name, "size0"), column.name, column.name);

            if (throw_on_error)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}", message);

            LOG_ERROR(log, "Table definition is incorrect. {}", message);
        }
    }

    /// A part may be written with any combination of these versions: the `Map` version depends on whether the part is
    /// inserted or merged, the JSON shared data version on the size of the part. A collision under any
    /// combination corrupts the parts written with it. Checked separately, as parts of different configurations never
    /// share a file.
    std::set<MergeTreeMapSerializationVersion> map_versions{
        settings[MergeTreeSetting::map_serialization_version],
        settings[MergeTreeSetting::map_serialization_version_for_zero_level_parts]};
    std::set<MergeTreeObjectSharedDataSerializationVersion> shared_data_versions{
        settings[MergeTreeSetting::object_shared_data_serialization_version],
        settings[MergeTreeSetting::object_shared_data_serialization_version_for_small_parts]};

    /// Some types have different streams in Wide and Compact parts.
    std::vector<MergeTreeDataPartType> part_types{MergeTreeDataPartType::Wide, MergeTreeDataPartType::Compact};

    std::optional<StreamFileNameCollision> collision;
    for (auto map_version : map_versions)
    {
        for (auto shared_data_version : shared_data_versions)
        {
            for (auto part_type : part_types)
            {
                collision = findStreamFileNameCollision(columns_list, settings, map_version, shared_data_version, part_type);
                if (collision)
                    break;
            }
            if (collision)
                break;
        }
        if (collision)
            break;
    }

    if (!collision)
        return;

    String message = collision->other_column.has_value()
        ? fmt::format(
            "Columns '{} {}' and '{} {}' have streams ({} and {}) with collision in file name {}",
            collision->column.name, collision->column.type->getName(),
            collision->other_column->name, collision->other_column->type->getName(),
            collision->full_stream_name, collision->other_full_stream_name, collision->stream_name)
        : fmt::format(
            "Column '{} {}' has two streams ({} and {}) with collision in file name {}",
            collision->column.name, collision->column.type->getName(),
            collision->full_stream_name, collision->other_full_stream_name, collision->stream_name);

    /// Identical full names collide on their own; only distinct ones can have been merged by hashing.
    if (collision->full_stream_name != collision->other_full_stream_name && settings[MergeTreeSetting::replace_long_file_name_to_hash])
        message += collision->other_column.has_value()
            ? ". It may be a collision between a filename for one column and a hash of filename for another column"
              " (see setting 'replace_long_file_name_to_hash')"
            : ". It may be a collision between a filename for one stream and a hash of filename for another stream"
              " (see setting 'replace_long_file_name_to_hash')";

    if (throw_on_error)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}", message);

    LOG_ERROR(log, "Table definition is incorrect. {}. It may lead to corruption of data or crashes. You need to resolve it manually", message);
}

bool MergeTreeData::hasSamePartitionKey(const StorageInMemoryMetadata & lhs, const StorageInMemoryMetadata & rhs)
{
    /// The definitions are compared as text, so the text must not depend on whether the user has
    /// written redundant parentheses: `PARTITION BY (a)` and `PARTITION BY a` are the same key.
    auto query_to_string = [] (const ASTPtr & ast)
    {
        return ast ? ast->formatIgnoringRedundantParentheses() : "";
    };

    return query_to_string(lhs.getPartitionKeyAST()) == query_to_string(rhs.getPartitionKeyAST());
}

std::shared_ptr<const MergeTreeData> MergeTreeData::tryGetSourceTableWithDifferentPartitionKey(const PartitionCommand & command, ContextPtr local_context) const
{
    if (command.type != PartitionCommand::REPLACE_PARTITION || command.replace)
        return nullptr;

    auto source_table_id = local_context->tryResolveStorageID({command.from_database, command.from_table});
    if (!source_table_id)
        return nullptr;

    auto source_data = castStorage<MergeTreeData>(DatabaseCatalog::instance().tryGetTable(source_table_id, local_context), DeferredTable::Load);
    if (!source_data)
        return nullptr;

    const auto source_metadata_snapshot = source_data->getInMemoryMetadataPtr(local_context, false);
    const auto metadata_snapshot = getInMemoryMetadataPtr(local_context, false);
    if (hasSamePartitionKey(*source_metadata_snapshot, *metadata_snapshot))
        return nullptr;

    return source_data;
}

MergeTreeData & MergeTreeData::checkStructureAndGetMergeTreeData(
    IStorage & source_table, const StorageMetadataPtr & src_snapshot, const StorageMetadataPtr & my_snapshot,
    bool allow_different_partition_key) const
{
    /// NOLINT(storage-cast): a reference, and the `StoragePtr` overload below resolves the proxy.
    MergeTreeData * src_data = dynamic_cast<MergeTreeData *>(&source_table);
    if (!src_data)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Table {} supports attachPartitionFrom only for MergeTree family of table engines. Got {}",
                        source_table.getStorageID().getNameForLogs(), source_table.getName());

    if (my_snapshot->getColumns().getAllPhysical().sizeOfDifference(src_snapshot->getColumns().getAllPhysical()))
        throw Exception(ErrorCodes::INCOMPATIBLE_COLUMNS, "Tables have different structure");

    /// The `Quantized(...)` codec changes the physical layout of a column: its serialization writes and expects a companion
    /// codes stream. The serialization is attached according to the table metadata, so a part taken from a table with a
    /// different (or no) `Quantized` codec on a column would be read incorrectly (e.g. the vectors would be read as zeros).
    {
        const auto & src_columns = src_snapshot->getColumns();
        for (const auto & column : my_snapshot->getColumns().getAllPhysical())
        {
            const auto * src_column = src_columns.tryGet(column.name);
            const String my_signature = getQuantizedCodecSignature(my_snapshot->getColumns().get(column.name).codec);
            const String src_signature = src_column ? getQuantizedCodecSignature(src_column->codec) : String{};
            if (my_signature != src_signature)
                throw Exception(ErrorCodes::INCOMPATIBLE_COLUMNS,
                    "Tables have different structure: column {} has a different Quantized(...) codec in the source and "
                    "destination tables. To move the data between such tables, use INSERT ... SELECT",
                    backQuoteIfNeed(column.name));
        }
    }

    /// The definitions are compared as text, so the text must not depend on whether the user has
    /// written redundant parentheses: `PARTITION BY (a)` and `PARTITION BY a` are the same key.
    auto query_to_string = [] (const ASTPtr & ast)
    {
        return ast ? ast->formatIgnoringRedundantParentheses() : "";
    };

    if (query_to_string(my_snapshot->getSortingKeyAST()) != query_to_string(src_snapshot->getSortingKeyAST()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Tables have different ordering");

    if (format_version != src_data->format_version)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Tables have different format_version");

    /// The setting decides the names of the offsets streams of `Nested` columns in the files of the parts.
    if ((*getSettings())[MergeTreeSetting::share_nested_offsets] != (*src_data->getSettings())[MergeTreeSetting::share_nested_offsets])
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Tables have different share_nested_offsets");

    /// A part of a table with a different partition key is adopted with another partition, which the caller has to find.
    /// It is not possible for the tables with the old syntax: the names of their parts have the range of dates.
    if (!hasSamePartitionKey(*my_snapshot, *src_snapshot)
        && (!allow_different_partition_key || format_version < MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Tables have different partition key");

    if (query_to_string(my_snapshot->getPrimaryKey().expression_list_ast)
        != query_to_string(src_snapshot->getPrimaryKey().expression_list_ast))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Tables have different primary key");

    const auto check_definitions = [this](const auto & my_descriptions, const auto & src_descriptions)
    {
        bool strict_match = (*getSettings())[MergeTreeSetting::enforce_index_structure_match_on_partition_manipulation];
        if ((my_descriptions.size() < src_descriptions.size()) ||
            (strict_match && my_descriptions.size() != src_descriptions.size()))
            return false;

        std::unordered_set<std::string> my_query_strings;
        for (const auto & description : my_descriptions)
            my_query_strings.insert(description.definition_ast->formatIgnoringRedundantParentheses());

        for (const auto & src_description : src_descriptions)
            if (!my_query_strings.contains(src_description.definition_ast->formatIgnoringRedundantParentheses()))
                return false;

        return true;
    };

    if (!check_definitions(my_snapshot->getSecondaryIndices(), src_snapshot->getSecondaryIndices()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Tables have different secondary indices");

    if (!check_definitions(my_snapshot->getProjections(), src_snapshot->getProjections()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Tables have different projections");

    /// Equal text can still expand differently: a column matcher follows the order in which the table declares its columns.
    for (const auto & src_projection : src_snapshot->getProjections())
    {
        const auto & my_projection = my_snapshot->getProjections().get(src_projection.name);
        const auto & my_key = my_projection.metadata->sorting_key.column_names;
        const auto & src_key = src_projection.metadata->sorting_key.column_names;
        if (my_key != src_key)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Tables have different projections: projection {} is sorted by ({}) in the source table and by ({}) in the "
                "destination table. Declare the columns in the same order in both tables, or drop the projection",
                src_projection.name, fmt::join(src_key, ", "), fmt::join(my_key, ", "));
        if (query_to_string(my_projection.where_clause_ast) != query_to_string(src_projection.where_clause_ast))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Tables have different projections: projection {} filters rows by ({}) in the source table and by ({}) in the "
                "destination table. Declare the columns in the same order in both tables, or drop the projection",
                src_projection.name, query_to_string(src_projection.where_clause_ast), query_to_string(my_projection.where_clause_ast));
    }

    return *src_data;
}

MergeTreeData & MergeTreeData::checkStructureAndGetMergeTreeData(
    const StoragePtr & source_table, const StorageMetadataPtr & src_snapshot, const StorageMetadataPtr & my_snapshot,
    bool allow_different_partition_key) const
{
    return checkStructureAndGetMergeTreeData(*resolveStorageProxyLoading(source_table), src_snapshot, my_snapshot, allow_different_partition_key);
}

/// must_on_same_disk=false is used only when attach partition; Both for same disk and different disk.
std::pair<MergeTreeData::MutableDataPartPtr, scope_guard> MergeTreeData::cloneAndLoadDataPart(
    const MergeTreeData::DataPartPtr & src_part,
    const String & tmp_part_prefix,
    const MergeTreePartInfo & dst_part_info,
    const StorageMetadataPtr & metadata_snapshot,
    const IDataPartStorage::ClonePartParams & params,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    bool must_on_same_disk,
    const MergeTreePartition * adopted_partition)
{
    chassert(!isStaticStorage());

    /// The files of the partition are written anew for an adopted part, so they are not shared with the source part.
    if (adopted_partition && params.hardlinked_files)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Cannot track the hardlinked files of part {}, which is cloned with another partition", src_part->name);

    /// Check that the storage policy contains the disk where the src_part is located.
    bool on_same_disk = false;
    DiskPtr same_disk;
    for (const DiskPtr & disk : getStoragePolicy()->getDisks())
    {
        if (disk->getName() == src_part->getDataPartStorage().getDiskName())
        {
            on_same_disk = true;
            same_disk = disk;
            break;
        }
    }
    if (!on_same_disk && must_on_same_disk)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Could not clone and load part {} because disk does not belong to storage policy",
            quoteString(src_part->getDataPartStorage().getFullPath()));

    String dst_part_name = src_part->getNewName(dst_part_info);
    String tmp_dst_part_name = tmp_part_prefix + dst_part_name;
    auto temporary_directory_lock = getTemporaryPartDirectoryHolder(tmp_dst_part_name);

    auto src_part_storage = src_part->getDataPartStoragePtr();

    scope_guard src_flushed_tmp_dir_lock;
    MergeTreeData::MutableDataPartPtr src_flushed_tmp_part;

    String with_copy;
    if (params.copy_instead_of_hardlink)
        with_copy = " (copying data)";

    /// The clone keeps the source's physically stored data, so it must also keep the source's
    /// disclaimer of the persisted _block_number/_block_offset values. Callers that adopt a part
    /// from another table pass the columns explicitly; for all other clones (e.g. a mutation that
    /// does not touch the part) propagate the source part's own invalidated set, otherwise the
    /// clone would resurrect the stale persisted values (issue #107501).
    IDataPartStorage::ClonePartParams params_with_invalidated_columns = params;
    params_with_invalidated_columns.invalidated_columns_to_write.insert(
        src_part->invalidated_system_columns.begin(), src_part->invalidated_system_columns.end());

    /// The temporary directory of the clone has a name that the next leader would use too.
    if (!params_with_invalidated_columns.may_remove_after_failure)
        params_with_invalidated_columns.may_remove_after_failure = getRemovalGuardOfFailedCopy();

    /// A clone that rewrites the archive of a packed part buffers the whole part, the same as writing a new part.
    params_with_invalidated_columns.max_bytes_to_buffer_for_packed_part = (*getSettings())[MergeTreeSetting::max_bytes_to_buffer_for_packed_part];

    /// The clone of an adopted part writes these files anew (see below), so they must not be hardlinks:
    /// writing over a hardlink would change the file of the source part.
    if (adopted_partition)
    {
        params_with_invalidated_columns.files_to_copy_instead_of_hardlinks.insert("partition.dat");
        params_with_invalidated_columns.files_to_copy_instead_of_hardlinks.insert("checksums.txt");
    }

    /// `freeze` rejects a non-empty destination, so reclaim the leftover here, once the destination disk
    /// is known (the claim itself was taken above).
    std::shared_ptr<IDataPartStorage> dst_part_storage{};
    if (on_same_disk)
    {
        reclaimStaleTemporaryPartDirectory(same_disk, tmp_dst_part_name);
        dst_part_storage = src_part_storage->freeze(
            relative_data_path,
            tmp_dst_part_name,
            read_settings,
            write_settings,
            /* save_metadata_callback= */ {},
            params_with_invalidated_columns);
    }
    else
    {
        auto reservation_on_dst_or_error = getStoragePolicy()->reserve(src_part->getBytesOnDisk());
        if (!reservation_on_dst_or_error)
        {
            const auto & error = reservation_on_dst_or_error.error();
            throw Exception(error.message, error.code);
        }
        auto dst_disk = (*reservation_on_dst_or_error)->getDisk();
        reclaimStaleTemporaryPartDirectory(dst_disk, tmp_dst_part_name);
        dst_part_storage = src_part_storage->freezeRemote(
            relative_data_path,
            tmp_dst_part_name,
            /* dst_disk = */ dst_disk,
            read_settings,
            write_settings,
            /* save_metadata_callback= */ {},
            params_with_invalidated_columns);
    }

    /// Both ways above take the files of the source part by the name of its directory, each of them when its turn
    /// comes, and not through the readers of the part. The source may be a part of a `leader_election` table that
    /// this server only reads: its leader may remove the part and reuse the name for other data while the files
    /// are being copied, and the copy would then mix the files of two parts and still load, because loading a part
    /// compares the sizes of the files, not their contents. The storage of such a part is bound to its directory
    /// (see `IDataPartStorage::pinSharedStorageIdentity`), and an identity never comes back to a name: if the name
    /// still refers to the directory of the source part now, every file was taken from it. Otherwise the command
    /// fails here, before the copy becomes a part, and the temporary directory is handled like after any other
    /// failure below. For every other storage this does nothing.
    src_part_storage->assertSharedStorageIdentityUnchanged();

    if (params.metadata_version_to_write.has_value())
    {
        chassert(!params.keep_metadata_version);

        dst_part_storage->beginTransaction();
        /// A packed part rewrites the whole archive on commit of this transaction.
        if (params_with_invalidated_columns.max_bytes_to_buffer_for_packed_part)
            dst_part_storage->setTemporaryDataForTransaction(params.temporary_data, params_with_invalidated_columns.max_bytes_to_buffer_for_packed_part);
        auto out_metadata = dst_part_storage->writeFile(
            IMergeTreeDataPart::METADATA_VERSION_FILE_NAME,
            /*buf_size=*/ 4096,
            getContext()->getWriteSettings());

        writeText(metadata_snapshot->getMetadataVersion(), *out_metadata);
        out_metadata->finalize();
        if ((*getSettings())[MergeTreeSetting::fsync_after_insert])
            out_metadata->sync();
    }

    if (adopted_partition)
    {
        /// The part comes from a table with a different partition key. The clone has the files of the source part,
        /// and the ones that depend on the partition key are replaced here, before the part is loaded:
        /// - `partition.dat` has the partition of this table;
        /// - the min-max index keeps the columns of the partition key of this table. They are columns of the partition key
        ///   of the source table as well (see `getPartitionOfAdoptedParts`), and the index of its other columns is removed;
        /// - `checksums.txt` lists the files above.
        /// The files that are written here are copies (see above), and the other ones are only removed.
        if (!dst_part_storage->hasActiveTransaction())
        {
            dst_part_storage->beginTransaction();
            /// A packed part rewrites the whole archive on commit of this transaction.
            if (params_with_invalidated_columns.max_bytes_to_buffer_for_packed_part)
                dst_part_storage->setTemporaryDataForTransaction(params.temporary_data, params_with_invalidated_columns.max_bytes_to_buffer_for_packed_part);
        }

        const bool sync = (*getSettings())[MergeTreeSetting::fsync_after_insert];
        MergeTreeDataPartChecksums checksums = src_part->checksums;

        const auto src_minmax_columns = getMinMaxColumns(
            *src_part->getMetadataSnapshot(), src_part->storage.getSettings(), MergeTreePartMinMaxIndexColumns::PARTITION_KEY_ONLY);
        const auto minmax_columns = getMinMaxColumns(*metadata_snapshot, getSettings(), MergeTreePartMinMaxIndexColumns::PARTITION_KEY_ONLY).getNameSet();

        for (const auto & column : src_minmax_columns)
        {
            if (minmax_columns.contains(column.name))
                continue;

            const String file_name = "minmax_" + MergeTreePartMinMaxIndex::getFileColumnName(column.name, src_part->checksums) + ".idx";
            dst_part_storage->removeFileIfExists(file_name);
            checksums.files.erase(file_name);
        }

        checksums.files.erase("partition.dat");
        if (auto out_partition = adopted_partition->store(metadata_snapshot, getContext(), *dst_part_storage, checksums, write_settings))
        {
            out_partition->finalize();
            if (sync)
                out_partition->sync();
        }
        else
        {
            /// This table has no partition key.
            dst_part_storage->removeFileIfExists("partition.dat");
        }

        auto out_checksums = dst_part_storage->writeFile("checksums.txt", 4096, write_settings);
        checksums.write(*out_checksums);
        out_checksums->finalize();
        if (sync)
            out_checksums->sync();
    }

    LOG_DEBUG(log, "Clone{} part {} to {}{}",
              src_flushed_tmp_part ? " flushed" : "",
              src_part_storage->getFullPath(),
              pathToGenericString(fs::path(dst_part_storage->getFullRootPath()) / tmp_dst_part_name),
              with_copy);

    /// The `freeze` above already populated the destination, so probe it like an existing part.
    auto dst_data_part = MergeTreeDataPartBuilder(*this, dst_part_name, dst_part_storage, getReadSettings(), PartDirIntent::OpenExisting)
        .withPartFormatFromDisk()
        .build();

    /// When the source is packed and freeze copies the whole data.packed archive (rather than
    /// hardlinking it), none of the archive's logical members - of the part or its packed projections -
    /// share a blob with the source. Recording them as hardlinks would make zero-copy keep the source
    /// blob alive for a child that owns a fresh copy, leaking it once the source is removed. The archive
    /// is the only thing that could be hardlinked here (the separate files below are excluded anyway),
    /// so in that case there is nothing to record.
    if (!params.copy_instead_of_hardlink && params.hardlinked_files
        && !src_part->getDataPartStorage().cloneCopiesWholeArchive(params))
    {
        params.hardlinked_files->source_part_name = src_part->name;
        params.hardlinked_files->source_table_shared_id = src_part->storage.getTableSharedID();

        /// invalidated_system_columns.txt is not shared with the source part whenever the destination
        /// receives a fresh copy of it: a non-empty set makes every freeze path remove the inherited
        /// file and rewrite it, and packed storage never hardlinks the file at all (only data.packed is
        /// hardlinked, and the file is written separately next to it). Recording it as hardlinked from
        /// the source would put it into `files_not_to_remove` of `unlockSharedDataByID`, so the source
        /// blob would be kept alive - leaked - for a child that does not reference it. Only the
        /// full-storage clone that inherits the file (an empty set) keeps the hardlink, and only there
        /// the file has to stay in the list.
        const bool dst_part_owns_invalidated_system_columns_file
            = !params_with_invalidated_columns.invalidated_columns_to_write.empty()
            || isPackedPartStorage(src_part->getDataPartStorage());

        for (auto it = src_part->getDataPartStorage().iterate(); it->isValid(); it->next())
        {
            if (!params.files_to_copy_instead_of_hardlinks.contains(it->name())
                && it->name() != IMergeTreeDataPart::DELETE_ON_DESTROY_MARKER_FILE_NAME_DEPRECATED
                && it->name() != VersionMetadata::TXN_VERSION_METADATA_FILE_NAME
                && !(dst_part_owns_invalidated_system_columns_file
                     && it->name() == IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME))
            {
                params.hardlinked_files->hardlinks_from_source_part.insert(it->name());
            }
        }

        auto projections = src_part->getProjectionParts();
        for (const auto & [name, projection_part] : projections)
        {
            const auto & projection_storage = projection_part->getDataPartStorage();
            for (auto it = projection_storage.iterate(); it->isValid(); it->next())
            {
                auto file_name_with_projection_prefix = fs::path(projection_storage.getPartDirectory()) / it->name();
                /// Match on the bare file name: that is how the clone itself decides copy-vs-hardlink inside
                /// a projection (`BackupImpl` recursing into the projection directory, and the packed
                /// projection `freeze` receiving the same `params`). Matching on the prefixed name would record
                /// e.g. `p.proj/checksums.txt` as hardlinked although the untouched-part mutation copied it,
                /// so zero-copy would keep the source blob alive for a child that does not reference it.
                if (!params.files_to_copy_instead_of_hardlinks.contains(it->name())
                    && it->name() != IMergeTreeDataPart::DELETE_ON_DESTROY_MARKER_FILE_NAME_DEPRECATED
                    && it->name() != VersionMetadata::TXN_VERSION_METADATA_FILE_NAME)
                {
                    params.hardlinked_files->hardlinks_from_source_part.insert(pathToGenericString(file_name_with_projection_prefix));
                }
            }
        }
    }

    auto & destination_storage = dst_data_part->getDataPartStorage();
    if (destination_storage.hasActiveTransaction())
        destination_storage.commitTransaction();

    /// We should write version metadata on part creation to distinguish it from parts that were created without transaction.
    TransactionID tid = params.txn ? params.txn->tid : Tx::NonTransactionalTID;
    dst_data_part->version->setAndStoreCreationTID(tid, nullptr);

    dst_data_part->is_temp = true;

    dst_data_part->loadColumnsChecksumsIndexes(require_part_metadata, true);
    dst_data_part->modification_time = dst_part_storage->getLastModified().epochTime();
    return std::make_pair(dst_data_part, std::move(temporary_directory_lock));
}

bool MergeTreeData::canUseAdaptiveGranularity() const
{
    const auto settings = getSettings();
    return (*settings)[MergeTreeSetting::index_granularity_bytes] != 0
        && ((*settings)[MergeTreeSetting::enable_mixed_granularity_parts] || !has_non_adaptive_index_granularity_parts);
}

String MergeTreeData::getFullPathOnDisk(const DiskPtr & disk) const
{
    return pathToGenericString(pathFromString(disk->getPath()) / pathFromString(relative_data_path));
}


DiskPtr MergeTreeData::tryGetDiskForDetachedPart(const String & part_name) const
{
    const auto disks = getStoragePolicy()->getDisks();

    for (const DiskPtr & disk : disks)
        if (!disk->isBroken() && disk->existsDirectory(pathToGenericString(fs::path(relative_data_path) / DETACHED_DIR_NAME / part_name)))
            return disk;

    return nullptr;
}

DiskPtr MergeTreeData::getDiskForDetachedPart(const String & part_name) const
{
    if (auto disk = tryGetDiskForDetachedPart(part_name))
        return disk;
    throw DB::Exception(ErrorCodes::BAD_DATA_PART_NAME, "Detached part \"{}\" not found", part_name);
}

bool MergeTreeData::isDetachedNameTakenOnEnumerableDisk(const String & dir_name) const
{
    for (const auto & disk : getDisks())
    {
        /// Deliberately the same disks getDetachedParts() enumerates. A name occupied only on a disk
        /// it skips is not a name that ATTACH PARTITION can ever offer, so treating it as taken would
        /// push a live part to a '_tryN' directory that the very same enumeration then filters out.
        if (disk->isBroken() || disk->isReadOnly() || disk->isWriteOnce())
            continue;

        if (disk->existsDirectory(pathToGenericString(fs::path(relative_data_path) / DETACHED_DIR_NAME / dir_name)))
            return true;
    }

    return false;
}


Strings MergeTreeData::getDataPaths() const
{
    Strings res;
    auto disks = getStoragePolicy()->getDisks();
    for (const auto & disk : disks)
        res.push_back(getFullPathOnDisk(disk));
    return res;
}


void MergeTreeData::reportBrokenPart(MergeTreeData::DataPartPtr data_part) const
{
    if (!data_part)
        return;

    if (data_part->isProjectionPart())
    {
        String parent_part_name = data_part->getParentPartName();
        auto parent_part = getPartIfExists(parent_part_name, {DataPartState::PreActive, DataPartState::Active, DataPartState::Outdated});

        if (!parent_part)
        {
            LOG_WARNING(log, "Did not find parent part {} for potentially broken projection part {}",
                        parent_part_name, data_part->getDataPartStorage().getFullPath());
            return;
        }

        data_part = parent_part;
    }

    if (data_part->getDataPartStorage().isBroken())
    {
        auto parts = getDataPartsForInternalUsage();
        LOG_WARNING(log, "Scanning parts to recover on broken disk {}@{}.", data_part->getDataPartStorage().getDiskName(), data_part->getDataPartStorage().getDiskPath());

        for (const auto & part : parts)
        {
            if (part->getDataPartStorage().getDiskName() == data_part->getDataPartStorage().getDiskName())
                broken_part_callback(part->name, /* after_read_error */ false);
        }
    }
    else if (data_part->getState() == MergeTreeDataPartState::Active)
        broken_part_callback(data_part->name, /* after_read_error */ true);
    else
        LOG_DEBUG(log, "Will not check potentially broken part {} because it's not active", data_part->getNameWithState());
}

MergeTreeData::MatcherFn MergeTreeData::getPartitionMatcher(const ASTPtr & partition_ast, ContextPtr local_context) const
{
    bool prefixed = false;
    String id;

    if (format_version < MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING)
    {
        /// Month-partitioning specific - partition value can represent a prefix of the partition to freeze.
        if (const auto * partition_lit = partition_ast->as<ASTPartition &>().value->as<ASTLiteral>())
        {
            id = partition_lit->value.getType() == Field::Types::UInt64
                 ? toString(partition_lit->value.safeGet<UInt64>())
                 : partition_lit->value.safeGet<String>();
            prefixed = true;
        }
        else
            id = getPartitionIDFromQuery(partition_ast, local_context);
    }
    else
        id = getPartitionIDFromQuery(partition_ast, local_context);

    return [prefixed, id](const String & partition_id)
    {
        if (prefixed)
            return startsWith(partition_id, id);

        return id == partition_id;
    };
}

PartitionCommandsResultInfo MergeTreeData::freezePartition(
    const ASTPtr & partition_ast,
    const String & with_name,
    ContextPtr local_context,
    TableLockHolder &)
{
    return freezePartitionsByMatcher(getPartitionMatcher(partition_ast, local_context), with_name, local_context);
}

PartitionCommandsResultInfo MergeTreeData::freezeAll(
    const String & with_name,
    ContextPtr local_context,
    TableLockHolder &)
{
    return freezePartitionsByMatcher([] (const String &) { return true; }, with_name, local_context);
}

PartitionCommandsResultInfo MergeTreeData::freezePartitionsByMatcher(
    MatcherFn matcher,
    const String & with_name,
    ContextPtr local_context)
{
    auto settings = getSettings();

    /// `getPath` returns a UTF-8 string, so it has to enter `std::filesystem` through
    /// `pathFromString`; the derived paths stay `fs::path` until `Increment` asks for a string.
    const fs::path clickhouse_path = fs::canonical(pathFromString(local_context->getPath()));
    const fs::path default_shadow_path = clickhouse_path / "shadow/";
    fs::create_directories(default_shadow_path);
    auto increment = Increment(pathToGenericString(default_shadow_path / "increment.txt")).get(true);

    const String shadow_path = "shadow/";

    /// Acquire a snapshot of active data parts to prevent removing while doing backup.
    const auto data_parts = getVisibleDataPartsVector(local_context);

    bool has_zero_copy_part = false;
    for (const auto & part : data_parts)
    {
        if (part->isStoredOnRemoteDiskWithZeroCopySupport())
        {
            has_zero_copy_part = true;
            break;
        }
    }

    if (supportsReplication() && (*settings)[MergeTreeSetting::disable_freeze_partition_for_zero_copy_replication]
        && (*settings)[MergeTreeSetting::allow_remote_fs_zero_copy_replication] && has_zero_copy_part)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "FREEZE PARTITION queries are disabled.");

    String backup_name = (!with_name.empty() ? escapeForFileName(with_name) : toString(increment));
    String backup_path = pathToGenericString(fs::path(shadow_path) / backup_name / "");


    ThreadPool pool(
        CurrentMetrics::FreezePartThreads,
        CurrentMetrics::FreezePartThreadsActive,
        CurrentMetrics::FreezePartThreadsScheduled,
        local_context->getSettingsRef()[Setting::max_threads]);

    PartitionCommandsResultInfo result;
    std::mutex result_mutex;

    /// Resolve once from the entry settings snapshot so every part of this FREEZE makes the same
    /// durability decision even if a concurrent ALTER ... MODIFY SETTING swaps the table settings.
    const bool fsync_freeze_snapshot = (*settings)[MergeTreeSetting::fsync_part_directory];

    ThreadPoolCallbackRunnerLocal<void> runner(pool, ThreadName::MERGETREE_FREEZE_PART);

    for (const auto & part : data_parts)
    {
        if (auto query_status = local_context->getProcessListElementSafe())
            query_status->throwIfKilled();
        if (!matcher(part->info.getPartitionId()))
            continue;

        /// Passing by reference here is fine. All variables outlive the runner.
        runner.enqueueAndKeepTrack(
            [this, &part, &backup_path, &backup_name, &local_context, &result, &result_mutex, fsync_freeze_snapshot]()
            {
                auto component_guard = Coordination::setCurrentComponent("MergeTreeData::freezePartitionsByMatcher");
                LOG_DEBUG(log, "Freezing part {} snapshot will be placed at {}", part->name, backup_path);

                auto data_part_storage = part->getDataPartStoragePtr();
                String backup_part_path = pathToGenericString(fs::path(backup_path) / relative_data_path);

                scope_guard src_flushed_tmp_dir_lock;
                MergeTreeData::MutableDataPartPtr src_flushed_tmp_part;

                auto callback = [this, &part, &backup_part_path](const DiskPtr & disk)
                {
                    // Store metadata for replicated table.
                    // Do nothing for non-replicated.
                    createAndStoreFreezeMetadata(disk, part, pathToGenericString(fs::path(backup_part_path) / part->getDataPartStorage().getPartDirectory()));
                };

                IDataPartStorage::ClonePartParams params
                {
                    .make_source_readonly = true,
                    .fsync_part_directory = fsync_freeze_snapshot,
                    .temporary_data = local_context->getTempDataOnDisk(),
                    .max_bytes_to_buffer_for_packed_part = (*getSettings())[MergeTreeSetting::max_bytes_to_buffer_for_packed_part],
                };

                auto new_storage = data_part_storage->freeze(
                    backup_part_path,
                    part->getDataPartStorage().getPartDirectory(),
                    local_context->getReadSettings(),
                    local_context->getWriteSettings(),
                    callback,
                    params);

                part->is_frozen.store(true, std::memory_order_relaxed);
                {
                    std::lock_guard lock(result_mutex);
                    result.push_back(PartitionCommandResultInfo{
                        .command_type = "FREEZE PART",
                        .partition_id = part->info.getPartitionId(),
                        .part_name = part->name,
                        .backup_path = new_storage->getFullRootPath(),
                        .part_backup_path = new_storage->getFullPath(),
                        .backup_name = backup_name,
                    });
                }
            }, Priority{0});
    }

    runner.waitForAllToFinishAndRethrowFirstError();

    LOG_DEBUG(log, "Froze {} parts", result.size());
    return result;
}

void MergeTreeData::createAndStoreFreezeMetadata(DiskPtr, DataPartPtr, String) const
{

}

PartitionCommandsResultInfo MergeTreeData::unfreezePartition(
    const ASTPtr & partition,
    const String & backup_name,
    ContextPtr local_context,
    TableLockHolder &)
{
    return unfreezePartitionsByMatcher(getPartitionMatcher(partition, local_context), backup_name, local_context);
}

PartitionCommandsResultInfo MergeTreeData::unfreezeAll(
    const String & backup_name,
    ContextPtr local_context,
    TableLockHolder &)
{
    return unfreezePartitionsByMatcher([] (const String &) { return true; }, backup_name, local_context);
}

bool MergeTreeData::removeDetachedPart(DiskPtr disk, const String & path, const String &)
{
    disk->removeRecursive(path);

    return false;
}

PartitionCommandsResultInfo MergeTreeData::unfreezePartitionsByMatcher(MatcherFn matcher, const String & backup_name, ContextPtr local_context)
{
    auto component_guard = Coordination::setCurrentComponent("MergeTreeData::unfreezePartitionsByMatcher");
    auto backup_path = fs::path("shadow") / escapeForFileName(backup_name) / relative_data_path;

    LOG_DEBUG(log, "Unfreezing parts by path {}", backup_path.generic_string());

    auto disks = getStoragePolicy()->getDisks();

    return Unfreezer(local_context).unfreezePartitionsFromTableDirectory(std::move(matcher), backup_name, disks, backup_path);
}

bool MergeTreeData::canReplacePartition(const DataPartPtr & src_part) const
{
    const auto settings = getSettings();

    if (!(*settings)[MergeTreeSetting::enable_mixed_granularity_parts] || (*settings)[MergeTreeSetting::index_granularity_bytes] == 0)
    {
        if (!canUseAdaptiveGranularity() && src_part->index_granularity_info.mark_type.adaptive)
            return false;
        if (canUseAdaptiveGranularity() && !src_part->index_granularity_info.mark_type.adaptive)
            return false;
    }

    /// A non-adaptive part records no per-mark row counts on disk, so its granularity is rebuilt from
    /// the mark count and this table's `index_granularity`. Under a different value every mark maps to
    /// the wrong row range.
    if (!src_part->index_granularity_info.mark_type.adaptive
        && src_part->index_granularity_info.fixed_index_granularity != (*settings)[MergeTreeSetting::index_granularity])
        return false;

    return true;
}

void MergeTreeData::checkTableCanBeDropped(ContextPtr query_context) const
{
    checkTableSizeBelowDropLimit(query_context);
}

void MergeTreeData::checkTableSizeBelowDropLimit(ContextPtr query_context) const
{
    if (!supportsReplication() && isStaticStorage())
        return;

    auto table_id = getStorageID();

    const auto & query_settings = query_context->getSettingsRef();
    if (query_settings[Setting::max_table_size_to_drop].changed)
    {
        getContext()->checkTableCanBeDropped(
            table_id.database_name, table_id.table_name, getTotalActiveSizeInBytes(), query_settings[Setting::max_table_size_to_drop]);
        return;
    }

    getContext()->checkTableCanBeDropped(table_id.database_name, table_id.table_name, getTotalActiveSizeInBytes());
}

void MergeTreeData::writePartLog(
    PartLogElement::Type type,
    const ExecutionStatus & execution_status,
    UInt64 elapsed_ns,
    const String & new_part_name,
    const DataPartPtr & result_part,
    const DataPartsVector & source_parts,
    const MergeListEntry * merge_entry,
    std::shared_ptr<ProfileEvents::Counters::Snapshot> profile_counters,
    const Strings & mutation_ids,
    const std::map<String, UInt64> & projections_duration_ms)
try
{
    auto table_id = getStorageID();
    auto part_log = getContext()->getPartLog();
    if (!part_log)
        return;

    part_log->add([&](PartLogElement & element)
    {
        element.event_type = type;

        if (element.event_type == PartLogElement::MERGE_PARTS
            || element.event_type == PartLogElement::MERGE_PARTS_START)
        {
            if (merge_entry)
            {
                element.merge_reason = PartLogElement::getMergeReasonType((*merge_entry)->merge_type);
                element.merge_algorithm = PartLogElement::getMergeAlgorithm((*merge_entry)->merge_algorithm);
            }
        }

        element.error = static_cast<UInt16>(execution_status.code);
        element.exception = execution_status.message;

        // construct event_time and event_time_microseconds using the same time point
        // so that the two times will always be equal up to a precision of a second.
        const auto time_now = std::chrono::system_clock::now();
        element.event_time = timeInSeconds(time_now);
        element.event_time_microseconds = timeInMicroseconds(time_now);

        /// TODO: Stop stopwatch in outer code to exclude ZK timings and so on
        element.duration_ms = elapsed_ns / 1000000;

        element.database_name = table_id.database_name;
        element.table_name = table_id.table_name;
        element.table_uuid = table_id.uuid;
        element.partition_id = MergeTreePartInfo::fromPartName(new_part_name, format_version).getPartitionId();

        if (result_part)
            element.partition = result_part->partition.serializeToString(*result_part);
        else if (!source_parts.empty())
            element.partition = source_parts.front()->partition.serializeToString(*source_parts.front());

        element.part_name = new_part_name;

        if (result_part)
        {
            element.disk_name = result_part->getDataPartStorage().getDiskName();
            element.path_on_disk = result_part->getDataPartStorage().getFullPath();
            element.bytes_compressed_on_disk = result_part->getBytesOnDisk();
            element.bytes_uncompressed = result_part->getBytesUncompressedOnDisk();
            element.rows = result_part->rows_count;
            element.part_format = result_part->getFormat();
        }

        element.source_part_names.reserve(source_parts.size());
        for (const auto & source_part : source_parts)
            element.source_part_names.push_back(source_part->name);

        if (merge_entry)
        {
            element.rows_read = (*merge_entry)->rows_read;
            element.bytes_read_uncompressed = (*merge_entry)->bytes_read_uncompressed;

            element.rows = (*merge_entry)->rows_written;
            element.peak_memory_usage = (*merge_entry)->getMemoryTracker().getPeak();
        }

        if (profile_counters)
            element.profile_counters.emplace(*profile_counters);

        element.mutation_ids = mutation_ids;

        element.projections_duration_ms = projections_duration_ms;
    });
}
catch (...)
{
    tryLogCurrentException(log, __PRETTY_FUNCTION__);
}

MergeTreeData::PinnedPartUUIDsPtr MergeTreeData::getPinnedPartUUIDs() const
{
    std::lock_guard lock(pinned_part_uuids_mutex);
    return pinned_part_uuids;
}

MergeTreeData::CurrentlyMovingPartsTagger::CurrentlyMovingPartsTagger(MergeTreeMovingParts && moving_parts_, MergeTreeData & data_)
    : parts_to_move(std::move(moving_parts_)), data(data_)
{
    for (const auto & moving_part : parts_to_move)
        if (!data.currently_moving_parts.emplace(moving_part.part).second)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot move part '{}'. It's already moving.", moving_part.part->name);
}

MergeTreeData::CurrentlyMovingPartsTagger::~CurrentlyMovingPartsTagger()
{
    std::lock_guard lock(data.moving_parts_mutex);
    for (auto & moving_part : parts_to_move)
    {
        /// Something went completely wrong
        if (!data.currently_moving_parts.contains(moving_part.part))
            std::terminate();
        data.currently_moving_parts.erase(moving_part.part);
    }
}

bool MergeTreeData::scheduleDataProcessingJob(BackgroundJobsAssignee & /*assignee*/)
{
    /// Last-resort guard for the post-vtable-demotion window of STID 3631-4165.
    /// Derived overrides are always picked in normal operation.
    return false;
}

bool MergeTreeData::scheduleDataMovingJob(BackgroundJobsAssignee & assignee)
{
    if ((*getSettings())[MergeTreeSetting::table_readonly])
        return false;

    if (parts_mover.moves_blocker.isCancelled())
        return false;

    auto moving_tagger = selectPartsForMove();
    if (moving_tagger->parts_to_move.empty())
        return false;

    assignee.scheduleMoveTask(std::make_shared<ExecutableLambdaAdapter>(
        [this, moving_tagger] () mutable
        {
            ReadSettings read_settings = Context::getGlobalContextInstance()->getReadSettings();
            WriteSettings write_settings = Context::getGlobalContextInstance()->getWriteSettings();
            return moveParts(moving_tagger, read_settings, write_settings, /* wait_for_move_if_zero_copy= */ false) == MovePartsOutcome::PartsMoved;
        }, moves_assignee_trigger, getStorageID()));
    return true;
}

bool MergeTreeData::areBackgroundMovesNeeded() const
{
    auto policy = getStoragePolicy();

    if (policy->getVolumes().size() > 1)
        return true;

    return policy->getVolumes().size() == 1 && policy->getVolumes()[0]->getDisks().size() > 1;
}

std::future<MovePartsOutcome> MergeTreeData::movePartsToSpace(const CurrentlyMovingPartsTaggerPtr & moving_tagger, const ReadSettings & read_settings, const WriteSettings & write_settings, bool async)
{
    auto finish_move_promise = std::make_shared<std::promise<MovePartsOutcome>>();
    auto finish_move_future = finish_move_promise->get_future();

    if (async)
    {
        bool is_scheduled = background_moves_assignee.scheduleMoveTask(std::make_shared<ExecutableLambdaAdapter>(
            [this, finish_move_promise, moving_tagger, read_settings, write_settings] () mutable
            {
                auto outcome = moveParts(moving_tagger, read_settings, write_settings, /* wait_for_move_if_zero_copy= */ true);

                finish_move_promise->set_value(outcome);

                return outcome == MovePartsOutcome::PartsMoved;
            }, moves_assignee_trigger, getStorageID()));

        if (!is_scheduled)
            finish_move_promise->set_value(MovePartsOutcome::CannotScheduleMove);
    }
    else
    {
        auto outcome = moveParts(moving_tagger, read_settings, write_settings, /* wait_for_move_if_zero_copy= */ true);
        finish_move_promise->set_value(outcome);
    }

    return finish_move_future;
}

MergeTreeData::CurrentlyMovingPartsTaggerPtr MergeTreeData::selectPartsForMove()
{
    MergeTreeMovingParts parts_to_move;

    auto can_move = [this](const DataPartPtr & part, String * reason) -> bool
    {
        if (partIsAssignedToBackgroundOperation(part))
        {
            *reason = "part already assigned to background operation.";
            return false;
        }
        if (currently_moving_parts.contains(part))
        {
            *reason = "part is already moving.";
            return false;
        }
        /// The commit stamps the part that the transaction holds: a copy that replaced it before would stay unstamped
        if (!part->version->getInfo().isCreated())
        {
            *reason = "part is created by a transaction that has not committed yet.";
            return false;
        }

        return true;
    };

    std::lock_guard moving_lock(moving_parts_mutex);

    parts_mover.selectPartsForMove(parts_to_move, can_move, moving_lock);
    return std::make_shared<CurrentlyMovingPartsTagger>(std::move(parts_to_move), *this);
}

MergeTreeData::CurrentlyMovingPartsTaggerPtr MergeTreeData::checkPartsForMove(const DataPartsVector & parts, SpacePtr space)
{
    std::lock_guard moving_lock(moving_parts_mutex);

    MergeTreeMovingParts parts_to_move;
    for (const auto & part : parts)
    {
        auto reservation = space->reserve(part->getBytesOnDisk());
        if (!reservation)
            throw Exception(ErrorCodes::NOT_ENOUGH_SPACE, "Move is not possible. Not enough space on '{}'", space->getName());

        auto reserved_disk = reservation->getDisk();

        if (reserved_disk->existsDirectory(relative_data_path + part->name))
            throw Exception(ErrorCodes::DIRECTORY_ALREADY_EXISTS, "Move is not possible: {} already exists",
                fullPath(reserved_disk, relative_data_path + part->name));

        if (currently_moving_parts.contains(part) || partIsAssignedToBackgroundOperation(part))
            throw Exception(ErrorCodes::PART_IS_TEMPORARILY_LOCKED,
                            "Cannot move part '{}' because it's participating in background process", part->name);

        if (!part->version->getInfo().isCreated())
            throw Exception(ErrorCodes::SERIALIZATION_ERROR,
                            "Cannot move part '{}' whose creation_tid {} has not committed yet",
                            part->name, part->version->getInfo().creation_tid);

        parts_to_move.emplace_back(part, std::move(reservation));
    }
    MergeTreePartsMover::countPartsMovingOffDisks(parts_to_move);
    return std::make_shared<CurrentlyMovingPartsTagger>(std::move(parts_to_move), *this);
}

MovePartsOutcome MergeTreeData::moveParts(const CurrentlyMovingPartsTaggerPtr & moving_tagger, const ReadSettings & read_settings, const WriteSettings & write_settings, bool wait_for_move_if_zero_copy)
{
    LOG_INFO(log, "Got {} parts to move.", moving_tagger->parts_to_move.size());

    const auto settings = getSettings();

    MovePartsOutcome result{MovePartsOutcome::PartsMoved};
    for (const auto & moving_part : moving_tagger->parts_to_move)
    {
        Stopwatch stopwatch;
        MergeTreePartsMover::TemporaryClonedPart cloned_part;
        ProfileEventsScope profile_events_scope;

        auto write_part_log = [&](const ExecutionStatus & execution_status)
        {
            writePartLog(
                PartLogElement::Type::MOVE_PART,
                execution_status,
                stopwatch.elapsed(),
                moving_part.part->name,
                cloned_part.part,
                {moving_part.part},
                nullptr,
                profile_events_scope.getSnapshot(), {}, {});
        };

        // Register in global moves list (StorageSystemMoves)
        auto moves_list_entry = getContext()->getMovesList().insert(
            getStorageID(),
            moving_part.part->name,
            moving_part.reserved_space->getDisk()->getName(),
            moving_part.reserved_space->getDisk()->getPath(),
            moving_part.part->getBytesOnDisk());

        try
        {
            /// If zero-copy replication enabled than replicas shouldn't try to
            /// move parts to another disk simultaneously. For this purpose we
            /// use shared lock across replicas. NOTE: it's not 100% reliable,
            /// because we are not checking lock while finishing part move.
            /// However it's not dangerous at all, we will just have very rare
            /// copies of some part.
            ///
            /// FIXME: this code is related to Replicated merge tree, and not
            /// common for ordinary merge tree. So it's a bad design and should
            /// be fixed.
            auto disk = moving_part.reserved_space->getDisk();
            if (supportsReplication() && disk->supportZeroCopyReplication() && (*settings)[MergeTreeSetting::allow_remote_fs_zero_copy_replication])
            {
                /// tryCreateZeroCopyExclusiveLock, waitZeroCopyLockToDisappear, and ~ZeroCopyLock (releasing the
                /// ephemeral lock node when the local `lock` below is destroyed) all issue ZooKeeper requests.
                /// This runs on a background moves thread (scheduleDataMovingJob / async movePartsToSpace via
                /// ExecutableLambdaAdapter) with no component scope set, so set one explicitly here; otherwise
                /// zero-copy part moves abort the server under enforce_keeper_component_tracking.
                auto component_guard = Coordination::setCurrentComponent("MergeTreeData::moveParts");

                /// This loop is not endless, if shutdown called/connection failed/replica became readonly
                /// we will return true from waitZeroCopyLock and createZeroCopyLock will return nullopt.
                while (true)
                {
                    /// If we acquired lock than let's try to move. After one
                    /// replica will actually move the part from disk to some
                    /// zero-copy storage other replicas will just fetch
                    /// metainformation.
                    auto lock = tryCreateZeroCopyExclusiveLock(moving_part.part->name, disk);
                    if (!lock)
                    {
                        /// Move will be retried but with backoff.
                        LOG_DEBUG(
                            log,
                            "Move of part {} postponed, because zero copy mode enabled and zero-copy lock was not acquired",
                            moving_part.part->name);
                        result = MovePartsOutcome::MoveWasPostponedBecauseOfZeroCopy;
                        break;
                    }

                    if (lock->isLocked())
                    {
                        cloned_part = parts_mover.clonePart(moving_part, read_settings, write_settings);
                        /// Cloning part can take a long time.
                        /// Recheck if the lock (and keeper session expirity) is OK
                        if (lock->isLocked())
                        {
                            parts_mover.swapClonedPart(cloned_part);
                            break; /// Successfully moved
                        }
                        else
                        {
                            LOG_DEBUG(
                                log,
                                "Move of part {} postponed, because zero copy mode enabled and zero-copy lock was lost during cloning the part",
                                moving_part.part->name);
                            result = MovePartsOutcome::MoveWasPostponedBecauseOfZeroCopy;
                            break;
                        }
                    }
                    if (wait_for_move_if_zero_copy)
                    {
                        LOG_DEBUG(log, "Other replica is working on move of {}, will wait until lock disappear", moving_part.part->name);
                        /// Wait and checks not only for timeout but also for shutdown and so on.
                        while (!waitZeroCopyLockToDisappear(*lock, 3000))
                        {
                            LOG_DEBUG(log, "Waiting until some replica will move {} and zero copy lock disappear", moving_part.part->name);
                        }
                    }
                    else
                        break;
                }
            }
            else /// Ordinary move as it should be
            {
                cloned_part = parts_mover.clonePart(moving_part, read_settings, write_settings);
                parts_mover.swapClonedPart(cloned_part);
            }
            write_part_log({});
        }
        catch (...)
        {
            write_part_log(ExecutionStatus::fromCurrentException("", true));
            throw;
        }
    }
    return result;
}

bool MergeTreeData::canUsePolymorphicParts() const
{
    String unused;
    return canUsePolymorphicParts(*getSettings(), unused);
}


namespace
{

[[noreturn]] void throwAffectedByUnfinishedMutation(
    const std::string & mutation_name,
    const std::string & action_name,
    const std::string & entity_name,
    const std::string & identifier_name)
{
    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Cannot {} {} {} because it's affected by mutation with ID '{}' which is not finished yet. "
        "Wait this mutation, or KILL it with command "
        "\"KILL MUTATION WHERE mutation_id = '{}'\"",
        action_name,
        entity_name,
        backQuoteIfNeed(identifier_name),
        mutation_name,
        mutation_name);
}

/// A subquery may alias the table, so every suffix of a compound identifier in it is a possible column name.
void collectReadNames(const QueryTreeNodePtr & node, bool in_subquery, const ColumnsDescription & columns, NameSet & names)
{
    if (!node)
        return;

    auto add_identifier = [&](Identifier identifier)
    {
        names.insert(identifier.getFullName());
        while (in_subquery && identifier.getPartsSize() > 1)
        {
            identifier.popFirst();
            names.insert(identifier.getFullName());
        }
    };

    if (const auto * identifier_node = node->as<IdentifierNode>())
    {
        add_identifier(identifier_node->getIdentifier());
    }
    else if (auto * matcher_node = node->as<MatcherNode>())
    {
        /// The qualifier can be a compound column, as in `tp.COLUMNS('^x$')`.
        if (matcher_node->isQualified())
            add_identifier(matcher_node->getQualifiedIdentifier());

        if (matcher_node->getMatcherType() == MatcherNodeType::COLUMNS_LIST)
        {
            for (const auto & identifier : matcher_node->getColumnsIdentifiers())
                add_identifier(identifier);
        }
        else
        {
            for (const auto & column : columns)
                if (matcher_node->isMatchingColumn(column.name))
                    names.insert(column.name);
        }
    }

    in_subquery = in_subquery || node->getNodeType() == QueryTreeNodeType::QUERY || node->getNodeType() == QueryTreeNodeType::UNION;
    for (const auto & child : node->getChildren())
        collectReadNames(child, in_subquery, columns, names);
}

}

void MergeTreeData::checkDropOrRenameCommandDoesntAffectInProgressMutations(
    const AlterCommand & command, const std::map<std::string, MutationCommands> & unfinished_mutations, ContextPtr local_context) const
{
    if (!command.isDropOrRename() || unfinished_mutations.empty())
        return;

    const auto throw_exception = throwAffectedByUnfinishedMutation;

    for (const auto & [mutation_name, commands] : unfinished_mutations)
    {
        for (const MutationCommand & mutation_command : commands)
        {
            if (command.type == AlterCommand::DROP_INDEX && mutation_command.index_name == command.index_name)
            {
                throw_exception(mutation_name, "drop", "index", command.index_name);
            }
            else if (command.type == AlterCommand::DROP_PROJECTION
                     && mutation_command.projection_name == command.projection_name)
            {
                throw_exception(mutation_name, "drop", "projection", command.projection_name);
            }
            else if (command.type == AlterCommand::DROP_COLUMN || command.type == AlterCommand::RENAME_COLUMN)
            {
                const std::string action = (command.type == AlterCommand::DROP_COLUMN) ? "drop" : "rename";

                if (mutation_command.column_name == command.column_name)
                    throw_exception(mutation_name, action, "column", command.column_name);

                auto alter = mutation_command.ast();
                /// The predicate and assignment expressions were re-parsed from the serialized mutation
                /// command, so their set operations (UNION/INTERSECT/EXCEPT) are not normalized yet.
                /// Normalize them before building the query tree, as `executeQuery` does, otherwise the
                /// analyzer rejects an in-progress mutation that legitimately contains such a subquery.
                if (alter && alter->predicate)
                {
                    ASTPtr predicate(alter->predicate);
                    normalizeSetOperations(predicate, local_context);

                    auto query_tree = buildQueryTree(predicate, local_context);
                    auto identifiers = collectIdentifiersFullNames(query_tree);

                    if (identifiers.contains(command.column_name))
                        throw_exception(mutation_name, action, "column", command.column_name);
                }

                if (alter && alter->update_assignments)
                {
                    for (const auto & child : alter->update_assignments->children)
                    {
                        const auto & assignment = child->as<ASTAssignment &>();
                        if (assignment.column_name == command.column_name)
                            throw_exception(mutation_name, action, "column", command.column_name);

                        ASTPtr assignment_expression = assignment.expression();
                        normalizeSetOperations(assignment_expression, local_context);

                        auto query_tree = buildQueryTree(assignment_expression, local_context);
                        auto identifiers = collectIdentifiersFullNames(query_tree);
                        if (identifiers.contains(command.column_name))
                            throw_exception(mutation_name, action, "column", command.column_name);
                    }
                }
            }
            else if (command.type == AlterCommand::DROP_STATISTICS)
            {
                for (const auto & stats_col1 : command.statistics_columns)
                    for (const auto & stats_col2 : mutation_command.statistics_columns)
                        if (stats_col1 == stats_col2)
                            throw_exception(mutation_name, "drop", "statistics", stats_col1);
            }
        }
    }
}

NameSet MergeTreeData::getColumnsReadByMutationCommand(
    const MutationCommand & command, const StorageInMemoryMetadata & metadata,
    std::unordered_map<String, NameSet> & default_sources, const NameSet & recalculated_columns, ContextPtr local_context) const
{
    const auto & columns = metadata.getColumns();
    const auto table_id = getStorageID();

    auto to_storage_name = [&](const String & name) -> String
    {
        auto storage_name_of = [&](const String & column_name) -> std::optional<String>
        {
            if (auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, column_name))
                return column->getNameInStorage();
            return std::nullopt;
        };

        if (auto storage_name = storage_name_of(name))
            return *storage_name;

        for (const auto & qualifier : {table_id.table_name + ".", table_id.database_name + "." + table_id.table_name + "."})
            if (name.starts_with(qualifier))
                if (auto storage_name = storage_name_of(name.substr(qualifier.size())))
                    return *storage_name;

        /// A dynamic subcolumn, such as `json.a.b`, is not in the description.
        auto dot = name.find('.');
        if (dot != String::npos && columns.hasPhysical(name.substr(0, dot)))
            return name.substr(0, dot);

        return name;
    };

    auto default_sources_of = [&](const String & column_name, const ASTPtr & expression) -> const NameSet &
    {
        auto it = default_sources.find(column_name);
        if (it == default_sources.end())
        {
            NameSet sources;
            for (const auto & name : expressionSourceColumns(expression->clone(), columns, local_context))
                sources.insert(to_storage_name(name));
            it = default_sources.emplace(column_name, std::move(sources)).first;
        }
        return it->second;
    };

    NameSet read;
    NameSet updated;

    auto add_identifiers = [&](ASTPtr expression)
    {
        normalizeSetOperations(expression, local_context);
        collectReadNames(buildQueryTree(expression, local_context), /*in_subquery=*/ false, columns, read);
    };

    /// The mutation writes the column from its default. A recalculated column is overwritten afterwards.
    auto add_defaulted = [&](const String & name)
    {
        auto storage_name = to_storage_name(name);
        if (recalculated_columns.contains(storage_name))
            return;
        auto default_desc = columns.getDefault(storage_name);
        if (default_desc && default_desc->expression
            && (default_desc->kind == ColumnDefaultKind::Default || default_desc->kind == ColumnDefaultKind::Materialized))
            read.insert(storage_name);
    };

    auto alter = command.ast();
    if (alter && alter->predicate)
        add_identifiers(ASTPtr(alter->predicate));

    if (alter && alter->update_assignments)
    {
        for (const auto & child : alter->update_assignments->children)
        {
            const auto & assignment = child->as<ASTAssignment &>();
            read.insert(assignment.column_name);
            updated.insert(assignment.column_name);
            add_identifiers(assignment.expression());
        }
    }

    if (command.type == MutationCommand::MATERIALIZE_COLUMN)
        read.insert(command.column_name);
    else if (command.type == MutationCommand::DROP_COLUMN && command.clear)
        updated.insert(command.column_name);
    else if (command.type == MutationCommand::APPLY_PATCHES)
        for (const auto & column : columns.getAllPhysical())
            updated.insert(column.name);
    /// Materializing an index or a projection on a compact part also writes their columns the part does not store.
    else if (command.type == MutationCommand::MATERIALIZE_INDEX)
    {
        for (const auto & index : metadata.getSecondaryIndices())
            if (index.name == command.index_name)
                for (const auto & column : index.expression->getRequiredColumns())
                    read.insert(column);
    }
    else if (command.type == MutationCommand::MATERIALIZE_PROJECTION)
    {
        for (const auto & projection : metadata.getProjections())
            if (projection.name == command.projection_name)
                read.insert(projection.required_columns.begin(), projection.required_columns.end());
    }

    /// A mutation of a compact part stores the index and projection columns the part lacks, computed from their defaults.
    for (const auto & index : metadata.getSecondaryIndices())
        for (const auto & column : index.expression->getRequiredColumns())
            add_defaulted(column);
    for (const auto & projection : metadata.getProjections())
        for (const auto & column : projection.required_columns)
            add_defaulted(column);

    bool executes_ttl = command.type == MutationCommand::MATERIALIZE_TTL;

    /// The mutation recomputes the MATERIALIZED columns and TTLs that depend on the columns it changes.
    if (!updated.empty())
    {
        const auto any_dependency = [](const String &, ColumnDependency::Kind) { return true; };

        std::vector<std::pair<String, NameSet>> materialized_sources;
        for (const auto & column : columns)
            if (column.default_desc.kind == ColumnDefaultKind::Materialized && column.default_desc.expression)
                materialized_sources.emplace_back(column.name, default_sources_of(column.name, column.default_desc.expression));

        NameSet recomputed;
        for (bool changed = true; changed;)
        {
            changed = false;
            for (const auto & [name, sources] : materialized_sources)
            {
                if (!recomputed.contains(name) && std::ranges::any_of(sources, [&](const String & source) { return updated.contains(source); }))
                {
                    recomputed.insert(name);
                    updated.insert(name);
                    changed = true;
                }
            }

            for (const auto & dependency : metadata.getColumnDependencies(updated, /*include_ttl_target=*/ true, any_dependency))
            {
                if (dependency.kind != ColumnDependency::TTL_TARGET)
                    continue;
                executes_ttl = true;
                if (updated.insert(dependency.column_name).second)
                    changed = true;
            }
        }

        for (const auto & [name, sources] : materialized_sources)
            if (recomputed.contains(name))
                read.insert(sources.begin(), sources.end());

        for (const auto & dependency : metadata.getColumnDependencies(updated, /*include_ttl_target=*/ true, any_dependency))
            if (dependency.kind == ColumnDependency::TTL_EXPRESSION)
                read.insert(dependency.column_name);
    }

    /// A pass that executes TTL evaluates every TTL, also the ones that do not depend on the columns it changes.
    if (executes_ttl)
    {
        auto add_ttl = [&](const TTLDescription & ttl)
        {
            for (const auto & column : ttl.expression_source_columns)
                read.insert(column.name);
            for (const auto & column : ttl.where_expression_source_columns)
                read.insert(column.name);
        };

        if (metadata.hasRowsTTL())
            add_ttl(metadata.getRowsTTL());
        for (const auto & ttl : metadata.getRowsWhereTTLs())
            add_ttl(ttl);
        for (const auto & ttl : metadata.getGroupByTTLs())
            add_ttl(ttl);
        for (const auto & ttl : metadata.getMoveTTLs())
            add_ttl(ttl);
        for (const auto & ttl : metadata.getRecompressionTTLs())
            add_ttl(ttl);
        for (const auto & [_, ttl] : metadata.getColumnTTLs())
            add_ttl(ttl);
    }

    /// A pass that executes TTL runs every `GROUP BY` TTL, which aggregates every column.
    if (executes_ttl && metadata.hasAnyGroupByTTL())
        for (const auto & column : columns.getAllPhysical())
            read.insert(column.name);

    /// A pass that rewrites every column writes a column the part does not store from its default.
    if (command.affectsAllColumns() || executes_ttl)
        for (const auto & column : columns)
            add_defaulted(column.name);

    NameSet result;
    std::vector<String> to_expand;
    for (const auto & name : read)
        to_expand.push_back(to_storage_name(name));

    while (!to_expand.empty())
    {
        String name = std::move(to_expand.back());
        to_expand.pop_back();
        if (!result.insert(name).second)
            continue;

        auto default_desc = columns.getDefault(name);
        if (default_desc && default_desc->expression)
            for (const auto & source : default_sources_of(name, default_desc->expression))
                if (!result.contains(source))
                    to_expand.push_back(source);
    }

    return result;
}

void MergeTreeData::checkAlterDoesntReorderInProgressMutationReads(
    const AlterCommands & commands,
    const std::map<std::string, MutationCommands> & unfinished_mutations,
    const StorageInMemoryMetadata & old_metadata,
    const StorageInMemoryMetadata & new_metadata,
    ContextPtr local_context) const
{
    if (unfinished_mutations.empty())
        return;

    NameSet dropped_columns;
    NameSet cleared_columns;
    const AlterCommand * read_set_change = nullptr;
    for (const AlterCommand & command : commands)
    {
        if (command.type == AlterCommand::DROP_COLUMN)
        {
            dropped_columns.insert(command.column_name);
            if (command.clear)
                cleared_columns.insert(command.column_name);
        }
        else if (!read_set_change
                 && (command.type == AlterCommand::ADD_COLUMN || command.type == AlterCommand::MODIFY_COLUMN
                     || command.type == AlterCommand::MODIFY_TTL || command.type == AlterCommand::ADD_INDEX
                     || command.type == AlterCommand::ADD_PROJECTION))
            read_set_change = &command;
    }

    NameSet pending_cleared_columns;
    if (read_set_change)
        for (const auto & [_, mutation_commands] : unfinished_mutations)
            for (const MutationCommand & mutation_command : mutation_commands)
                if (mutation_command.type == MutationCommand::DROP_COLUMN && mutation_command.clear)
                    pending_cleared_columns.insert(mutation_command.column_name);

    if (dropped_columns.empty() && pending_cleared_columns.empty())
        return;

    const bool share_nested_offsets = (*getSettings())[MergeTreeSetting::share_nested_offsets];
    auto affects = [&](const String & read_column, const String & column)
    {
        if (read_column == column)
            return true;

        /// Dropping a `Nested` group drops its members, as in `AlterConversions::isColumnDropped`.
        auto dot = read_column.find('.');
        return share_nested_offsets && dot != String::npos && std::string_view(read_column).substr(0, dot) == column;
    };

    auto recalculated_by = [&](const StorageInMemoryMetadata & metadata, const NameSet & cleared)
    {
        NameSet result;
        if (cleared.empty())
            return result;
        MaterializedColumnDependencies dependencies(metadata.getColumns(), local_context);
        for (const auto & column : metadata.getColumns())
            if (!dependencies.findColumnsToRecalculate(column.name, cleared).empty())
                result.insert(column.name);
        return result;
    };

    /// The CLEAR runs after every unfinished mutation and recalculates these from the cleared values.
    const NameSet recalculated_columns = recalculated_by(new_metadata, cleared_columns);

    /// What the pending CLEARs recalculate. With the new metadata, only what they recalculate both before and after the ALTER.
    const NameSet old_pending_recalculated = recalculated_by(old_metadata, pending_cleared_columns);
    NameSet new_pending_recalculated;
    for (const auto & column : recalculated_by(new_metadata, pending_cleared_columns))
        if (old_pending_recalculated.contains(column))
            new_pending_recalculated.insert(column);

    std::unordered_map<String, NameSet> old_default_sources;
    std::unordered_map<String, NameSet> new_default_sources;
    for (const auto & [mutation_name, mutation_commands] : unfinished_mutations)
    {
        for (const MutationCommand & mutation_command : mutation_commands)
        {
            if (!dropped_columns.empty())
            {
                auto old_read = getColumnsReadByMutationCommand(
                    mutation_command, old_metadata, old_default_sources, recalculated_columns, local_context);
                auto new_read = getColumnsReadByMutationCommand(
                    mutation_command, new_metadata, new_default_sources, recalculated_columns, local_context);

                for (const auto & column : dropped_columns)
                    for (const auto * read : {&old_read, &new_read})
                        for (const auto & read_column : *read)
                            if (affects(read_column, column))
                                throwAffectedByUnfinishedMutation(mutation_name, "drop", "column", column);
            }

            if (pending_cleared_columns.empty())
                continue;

            auto old_read = getColumnsReadByMutationCommand(
                mutation_command, old_metadata, old_default_sources, old_pending_recalculated, local_context);
            auto new_read = getColumnsReadByMutationCommand(
                mutation_command, new_metadata, new_default_sources, new_pending_recalculated, local_context);

            for (const auto & read_column : new_read)
            {
                if (old_read.contains(read_column))
                    continue;

                for (const auto & cleared_column : pending_cleared_columns)
                {
                    const bool is_own_column = mutation_command.type == MutationCommand::DROP_COLUMN && mutation_command.clear
                        && mutation_command.column_name == cleared_column;
                    if (is_own_column || !affects(read_column, cleared_column))
                        continue;

                    if (read_set_change->type == AlterCommand::MODIFY_TTL)
                        throwAffectedByUnfinishedMutation(mutation_name, "modify", "table", "TTL");
                    if (read_set_change->type == AlterCommand::ADD_INDEX)
                        throwAffectedByUnfinishedMutation(mutation_name, "add", "index", read_set_change->index_name);
                    if (read_set_change->type == AlterCommand::ADD_PROJECTION)
                        throwAffectedByUnfinishedMutation(mutation_name, "add", "projection", read_set_change->projection_name);
                    throwAffectedByUnfinishedMutation(
                        mutation_name, read_set_change->type == AlterCommand::ADD_COLUMN ? "add" : "modify", "column",
                        read_set_change->column_name);
                }
            }
        }
    }
}

bool MergeTreeData::canUsePolymorphicParts(const MergeTreeSettings & settings, String & out_reason) const
{
    if (!canUseAdaptiveGranularity())
    {
        if (settings[MergeTreeSetting::min_rows_for_wide_part] != 0 || settings[MergeTreeSetting::min_bytes_for_wide_part] != 0)
        {
            out_reason = fmt::format(
                "Table can't create parts with adaptive granularity, but settings"
                " min_rows_for_wide_part = {}"
                ", min_bytes_for_wide_part = {}"
                ". Parts with non-adaptive granularity can be stored only in Wide (default) format.",
                settings[MergeTreeSetting::min_rows_for_wide_part].value, settings[MergeTreeSetting::min_bytes_for_wide_part].value);
        }

        return false;
    }

    return true;
}

AlterConversionsPtr MergeTreeData::getAlterConversionsForPart(
    const MergeTreeDataPartPtr & part,
    const MutationsSnapshotPtr & mutations,
    const ContextPtr & query_context
#if CLICKHOUSE_CLOUD
    , const EnabledMaskingPoliciesPtr & enabled_masking_policies
#endif
    )
{
    auto commands = mutations->getOnFlyMutationCommandsForPart(part);
    auto patches = mutations->getPatchesForPart(part);
    PatchPartsForReader patches_for_reader;

    /// Apply masking policies to the part
#if CLICKHOUSE_CLOUD
    auto masking_commands = getMaskingPolicyCommands(part->storage.getStorageID(), enabled_masking_policies);
    commands.insert(commands.end(), masking_commands.begin(), masking_commands.end());
#endif

    for (auto & patch : patches)
    {
        auto patch_commands = mutations->getOnFlyMutationCommandsForPart(patch.part);
        auto patch_conversions = std::make_shared<AlterConversions>(patch_commands, PatchPartsForReader{}, query_context, /*is_patch_part_=*/ true);
        auto patch_for_reader = std::make_shared<LoadedMergeTreeDataPartInfoForReader>(std::move(patch.part), std::move(patch_conversions));

        patches_for_reader.push_back(PatchPartInfoForReader
        {
            .mode = patch.mode,
            .part = std::move(patch_for_reader),
            .source_parts = std::move(patch.source_parts),
            .source_data_version = patch.source_data_version,
            .perform_alter_conversions = patch.perform_alter_conversions,
            .sorting_key = std::move(patch.sorting_key),
            .sorted_by_identity_within_keys = patch.sorted_by_identity_within_keys,
            .stored_sorting_key_columns = std::move(patch.stored_sorting_key_columns),
        });
    }

    return std::make_shared<AlterConversions>(commands, patches_for_reader, query_context, /*is_patch_part_=*/ part->info.isPatch());
}

#if CLICKHOUSE_CLOUD
MutationCommands MergeTreeData::getMaskingPolicyCommands(const StorageID & storage_id, const EnabledMaskingPoliciesPtr & enabled_masking_policies)
{
    MutationCommands commands;
    if (!enabled_masking_policies)
        return commands;

    auto alter_commands = enabled_masking_policies->getAlterCommands(storage_id.database_name, storage_id.table_name);

    /// Convert each ALTER command to a MutationCommand
    for (const auto & alter_command_ast : alter_commands)
    {
        if (auto mutation_command_opt = MutationCommand::parse(*alter_command_ast))
            commands.push_back(*mutation_command_opt);
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Failed to parse MutationCommand produced by masking policy rule");
    }

    return commands;
}
#endif

PatchPartMetadata MergeTreeData::getPatchPartMetadata(const IMergeTreeDataPart & patch_part, ContextPtr local_context) const
{
    const auto & patch_part_index = patch_part.getPatchPartIndex();

    /// This metadata depends only on the structure of the patch part.
    /// Patches V2 has information about the names and types of the columns in hash in the partition id.
    auto cache_key = patch_part_index.getFormatVersion() == MergeTreePatchPartsVersion::V1
        ? getColumnsHashWithTypes(patch_part.getColumnsDescription())
        : getStructureHashOfPatch(patch_part.info.getPartitionId());

    std::lock_guard lock(patch_parts_metadata_mutex);
    auto & patch_metadata = patch_parts_metadata_cache[cache_key];

    if (patch_metadata.metadata)
        return patch_metadata;

    /// This metadata is cached for the table's lifetime, so build it
    /// in the dedicated arena like the rest of the per-table metadata.
    ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());

    patch_metadata.version = patch_part_index.getFormatVersion();

    switch (patch_metadata.version)
    {
        case MergeTreePatchPartsVersion::V1:
        {
            patch_metadata.metadata = DB::getPatchPartMetadataV1(patch_part.getColumnsDescription(), local_context);
            break;
        }
        case MergeTreePatchPartsVersion::V2:
        {
            patch_metadata.metadata = DB::getPatchPartMetadataV2(patch_part.getColumnsDescription(), patch_part_index.getSortingKeyDesc(), local_context);
            break;
        }
    }

    return patch_metadata;
}

std::pair<std::shared_ptr<const KeyDescription>, bool> MergeTreeData::getPatchPartSortingKey(const IMergeTreeDataPart & patch_part) const
{
    auto patch_metadata = getPatchPartMetadata(patch_part, getContext());
    const auto & patch_sorting_key = patch_metadata.metadata->getSortingKey();

    std::lock_guard lock(patch_parts_sorting_keys_mutex);
    auto main_metadata = getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ false);
    size_t effective_key_size = getEffectivePatchSortingKeySize(patch_sorting_key, main_metadata);

    auto & sorting_key = patch_parts_sorting_keys_cache[effective_key_size];

    if (!sorting_key)
        sorting_key = getEffectivePatchSortingKey(effective_key_size, main_metadata);

    /// A patch part is sorted by (<stored key>, _block_number, _block_offset).
    bool sorted_by_identity_within_keys = effective_key_size + 2 == patch_sorting_key.column_names.size();
    return {sorting_key, sorted_by_identity_within_keys};
}

MergeTreeData::MergingParams MergeTreeData::getMergingParamsForPatchParts()
{
    MergingParams params;
    params.mode = MergingParams::Replacing;
    params.version_column = PartDataVersionColumn::name;
    return params;
}

std::expected<void, PreformattedMessage> MergeTreeData::supportsPatchParts() const
{
    /// TODO(unique-key): support lightweight updates.
    if (auto uk_metadata = getInMemoryMetadataPtr(getContext(), false); uk_metadata->hasUniqueKey())
        return std::unexpected(PreformattedMessage::create(
            "Lightweight updates are not supported on tables with UNIQUE KEY"));

    if (format_version < MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING)
        return std::unexpected(PreformattedMessage::create(
            "Lightweight updates are supported only for tables with custom partitioning"));

    if (merging_params.mode == MergingParams::Summing || merging_params.mode == MergingParams::Aggregating || merging_params.mode == MergingParams::Graphite)
        return std::unexpected(PreformattedMessage::create(
            "Lightweight updates are not supported for tables with {}MergeTree engine", merging_params.getModeName()));

    const auto data_settings = getSettings();
    if (!(*data_settings)[MergeTreeSetting::enable_block_number_column])
        return std::unexpected(PreformattedMessage::create(
            "Lightweight updates are supported only for tables with materialized _block_number column. "
            "Create a new table with both `enable_block_number_column` and `enable_block_offset_column` enabled and copy the data into it"));

    if (!(*data_settings)[MergeTreeSetting::enable_block_offset_column])
        return std::unexpected(PreformattedMessage::create(
            "Lightweight updates are supported only for tables with materialized _block_offset column. "
            "Create a new table with both `enable_block_number_column` and `enable_block_offset_column` enabled and copy the data into it"));

    return {};
}

bool MergeTreeData::isSettingEnabledInDefinition(const StorageInMemoryMetadata & metadata, std::string_view setting_name)
{
    if (!metadata.hasSettingsChanges())
        return false;

    /// A definition can state the setting more than once, under different names. The last one is in effect.
    bool enabled = false;
    for (const auto & change : metadata.getSettingsChanges()->as<const ASTSetQuery &>().changes)
    {
        if (MergeTreeSettings::resolveName(change.name) == setting_name)
            enabled = SettingFieldBool(change.value).value;
    }

    return enabled;
}

/// Patch parts read these virtual columns by name, so a table column with the same name hides them.
static std::expected<void, PreformattedMessage> checkNoColumnNamedLikePatchPartSystemColumn(const StorageInMemoryMetadata & metadata)
{
    const auto & columns = metadata.getColumns();
    for (const auto & column : getAllPatchPartSystemColumns())
    {
        if (columns.has(column.name))
            return std::unexpected(PreformattedMessage::create(
                "Lightweight updates are not supported for tables with a column named {}, "
                "because lightweight updates use the virtual column with this name. "
                "Rename the column to use lightweight updates",
                backQuote(column.name)));
    }

    return {};
}

std::expected<void, PreformattedMessage> MergeTreeData::supportsLightweightUpdate() const
{
    if (auto supports = supportsPatchParts(); !supports)
        return supports;

    /// A setting enabled only by the server configuration could have been disabled when the existing parts
    /// were written, and then (`_block_number`, `_block_offset`) does not identify a row in them.
    /// `CREATE TABLE` writes these settings to the definition if they are enabled by the server configuration.
    const auto metadata = getInMemoryMetadataPtr(getContext(), false);
    for (const auto * setting_name : {"enable_block_number_column", "enable_block_offset_column"})
    {
        if (!isSettingEnabledInDefinition(*metadata, setting_name))
            return std::unexpected(PreformattedMessage::create(
                "Lightweight updates are supported only for tables with the setting `{}` enabled in the table definition, "
                "but for this table it is enabled only by the server configuration. "
                "Create a new table with both `enable_block_number_column` and `enable_block_offset_column` enabled and copy the data into it",
                setting_name));
    }

    return checkNoColumnNamedLikePatchPartSystemColumn(*metadata);
}

std::expected<void, PreformattedMessage> MergeTreeData::supportsLightweightUpdateOfColumns(
    const StorageInMemoryMetadata & metadata, const NameSet & updated_columns, const ContextPtr & query_context)
{
    if (updated_columns.empty() || !metadata.hasAnyTTL())
        return {};

    /// A lightweight update also writes the MATERIALIZED columns it recalculates into the patch.
    NameSet changed_columns = updated_columns;
    const auto & columns = metadata.getColumns();
    MaterializedColumnDependencies materialized_dependencies(columns, query_context);
    for (const auto & column : columns.getMaterialized())
    {
        if (!materialized_dependencies.findColumnsToRecalculate(column.name, updated_columns).empty())
            changed_columns.insert(column.name);
    }

    auto ttl_only = [](const String &, ColumnDependency::Kind) { return false; };
    std::set<String> ttl_columns;
    for (const auto & dependency : metadata.getColumnDependencies(changed_columns, /*include_ttl_target=*/ false, ttl_only))
    {
        if (dependency.kind == ColumnDependency::TTL_EXPRESSION && changed_columns.contains(dependency.column_name))
            ttl_columns.insert(backQuote(dependency.column_name));
    }

    if (ttl_columns.empty())
        return {};

    return std::unexpected(PreformattedMessage::create(
        "Cannot execute a lightweight update of columns {}, because a TTL expression depends on them "
        "and a lightweight update does not recalculate TTL. Use ALTER TABLE ... UPDATE with alter_update_mode = 'heavy' instead",
        fmt::join(ttl_columns, ", ")));
}

MergeTreeData::LightweightUpdateResult MergeTreeData::updateLightweightImpl(const MutationCommands & commands, ContextPtr query_context)
{
    auto it = std::ranges::find_if(commands, [](const auto & cmd) { return cmd.type != MutationCommand::UPDATE; });
    if (it != commands.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Got unexpected command with type {} in lightweight update", it->type);

    LOG_DEBUG(log, "Executing lightweight update with commands: {}", commands.ast(false)->formatForLogging());

    NamesAndTypesList system_columns;
    MutationCommands commands_to_run;
    const auto metadata_snapshot = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ false);
    /// An ALTER may have added such a column after `supportsLightweightUpdate` was checked.
    if (auto supports = checkNoColumnNamedLikePatchPartSystemColumn(*metadata_snapshot); !supports)
        throw Exception(std::move(supports.error()), ErrorCodes::NOT_IMPLEMENTED);
    if (auto supports = supportsLightweightUpdateOfColumns(*metadata_snapshot, commands.getAllUpdatedColumns(), query_context); !supports)
        throw Exception(std::move(supports.error()), ErrorCodes::CANNOT_UPDATE_COLUMN);

    const MergeTreePatchPartsVersion patch_parts_version = (*getSettings())[MergeTreeSetting::patch_parts_version];

    switch (patch_parts_version)
    {
        case MergeTreePatchPartsVersion::V1:
        {
            system_columns = getPatchPartSystemColumnsV1();
            break;
        }
        /// For v2 patches, additionally read the source columns of the target table's sorting key expression.
        case MergeTreePatchPartsVersion::V2:
        {
            system_columns = getPatchPartSystemColumnsV2();
            const auto & main_columns = metadata_snapshot->getColumns();

            if (metadata_snapshot->hasSortingKey())
            {
                NameSet already_read = system_columns.getNameSet();
                auto sorting_key_source_columns = metadata_snapshot->getSortingKey().expression->getRequiredColumns();

                for (const auto & name : sorting_key_source_columns)
                {
                    if (!already_read.insert(name).second)
                        continue;

                    auto column = main_columns.getColumnOrSubcolumn(GetColumnsOptions::AllPhysical, name);
                    system_columns.push_back(NameAndTypePair{name, column.type});
                }
            }
        }
    }

    for (const auto & [name, type] : system_columns)
    {
        commands_to_run.push_back(MutationCommand
        {
            .type = MutationCommand::READ_COLUMN,
            .column_name = name,
            .data_type = type,
        });
    }

    commands_to_run.insert(commands_to_run.end(), commands.begin(), commands.end());

    MutationsInterpreter::Settings mutation_settings(true);
    mutation_settings.return_mutated_rows = true;
    mutation_settings.max_threads = query_context->getSettingsRef()[Setting::max_threads];
    mutation_settings.recalculate_dependencies_of_updated_columns = false;

    MutationsInterpreter interpreter(
        shared_from_this(), metadata_snapshot,
        commands_to_run, query_context, mutation_settings);

    auto pipeline_builder = interpreter.execute();
    if (!pipeline_builder.initialized())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot execute lightweight update with uninitialized pipeline");

    pipeline_builder.resize(1);
    pipeline_builder.addTransform(std::make_shared<SimpleSquashingChunksTransform>(
        pipeline_builder.getSharedHeader(),
        query_context->getSettingsRef()[Setting::min_insert_block_size_rows],
        query_context->getSettingsRef()[Setting::min_insert_block_size_bytes]));

    /// Required by MergeTree sinks.
    pipeline_builder.addSimpleTransform([&](const SharedHeader & header) -> ProcessorPtr
    {
        return std::make_shared<AddDeduplicationInfoTransform>(header);
    });

    auto pipeline = QueryPipelineBuilder::getPipeline(std::move(pipeline_builder));

    PatchPartMetadata patch_metadata;
    patch_metadata.version = patch_parts_version;

    switch (patch_parts_version)
    {
        case MergeTreePatchPartsVersion::V1:
        {
            patch_metadata.metadata = DB::getPatchPartMetadataV1(pipeline.getHeader(), query_context);
            break;
        }
        case MergeTreePatchPartsVersion::V2:
        {
            patch_metadata.metadata = DB::getPatchPartMetadataV2(pipeline.getHeader(), metadata_snapshot->getSortingKey(), query_context);
            break;
        }
    }

    /** The synthetic metadata of a patch part describes the patch's own structure and knows nothing of
      * the table's metadata version, which would leave the written part at version 0. A part at version
      * 0 is behind every metadata mutation there has ever been, so a `RENAME COLUMN` whose
      * materialization is still pending was applied on read to a patch that already stores the new
      * name: the patch was then looked up under the old name, found nothing, and the update it carries
      * was silently invisible. The patch is written against the table as it is now, so stamp that.
      */
    auto patch_metadata_with_version = std::make_shared<StorageInMemoryMetadata>(*patch_metadata.metadata);
    patch_metadata_with_version->setMetadataVersion(metadata_snapshot->getMetadataVersion());
    patch_metadata.metadata = std::move(patch_metadata_with_version);

    return {std::move(pipeline), std::move(patch_metadata)};
}

size_t MergeTreeData::getTotalMergesWithTTLInMergeList() const
{
    return getContext()->getMergeList().getMergesWithTTLCount();
}

void MergeTreeData::addPartContributionToDataVolume(const DataPartPtr & part)
{
    increaseDataVolume(part->getBytesOnDisk(), part->rows_count, 1);
}

void MergeTreeData::removePartContributionToDataVolume(const DataPartPtr & part)
{
    /// Negated modulo 2^64 and converted afterwards: negating a converted counter read from the part could overflow.
    increaseDataVolume(
        static_cast<ssize_t>(common::negateIgnoreOverflow(part->getBytesOnDisk())),
        static_cast<ssize_t>(common::negateIgnoreOverflow(part->rows_count)),
        -1);
}

void MergeTreeData::increaseDataVolume(ssize_t bytes, ssize_t rows, ssize_t parts)
{
    total_active_size_bytes.fetch_add(bytes);
    total_active_size_rows.fetch_add(rows);
    total_active_size_parts.fetch_add(parts);
}

void MergeTreeData::setDataVolume(size_t bytes, size_t rows, size_t parts)
{
    total_active_size_bytes.store(bytes);
    total_active_size_rows.store(rows);
    total_active_size_parts.store(parts);
}

void MergeTreeData::addPartContributionToUncompressedBytesInPatches(const DataPartPtr & part)
{
    if (part->info.isPatch())
    {
        Int64 uncompressed_bytes = part->getBytesUncompressedOnDisk();
        total_uncompressed_bytes_in_patches.fetch_add(uncompressed_bytes);
    }
}

void MergeTreeData::removePartContributionToUncompressedBytesInPatches(const DataPartPtr & part)
{
    if (part->info.isPatch())
    {
        Int64 uncompressed_bytes = part->getBytesUncompressedOnDisk();
        total_uncompressed_bytes_in_patches.fetch_add(-uncompressed_bytes);
    }
}

bool MergeTreeData::insertQueryIdOrThrow(const String & query_id, size_t max_queries) const
{
    std::lock_guard lock(query_id_set_mutex);
    return insertQueryIdOrThrowNoLock(query_id, max_queries);
}

bool MergeTreeData::insertQueryIdOrThrowNoLock(const String & query_id, size_t max_queries) const
{
    if (auto it = query_id_set.find(query_id); it != query_id_set.end())
    {
        ++it->second;
        return false;
    }
    if (query_id_set.size() >= max_queries)
        throw Exception(
            ErrorCodes::TOO_MANY_SIMULTANEOUS_QUERIES,
            "Too many simultaneous queries for table {}. Maximum is: {}",
            log.loadName(),
            max_queries);
    query_id_set.emplace(query_id, 1);
    return true;
}

void MergeTreeData::removeQueryId(const String & query_id) const
{
    std::lock_guard lock(query_id_set_mutex);
    removeQueryIdNoLock(query_id);
}

void MergeTreeData::removeQueryIdNoLock(const String & query_id) const
{
    auto it = query_id_set.find(query_id);
    if (it == query_id_set.end())
        LOG_WARNING(log, "We have query_id removed but it's not recorded. This is a bug");
    else if (--it->second == 0)
        query_id_set.erase(it);
}

std::shared_ptr<QueryIdHolder> MergeTreeData::getQueryIdHolder(const String & query_id, UInt64 max_concurrent_queries) const
{
    auto lock = std::lock_guard<std::mutex>(query_id_set_mutex);
    insertQueryIdOrThrowNoLock(query_id, max_concurrent_queries);
    try
    {
        return std::make_shared<QueryIdHolder>(query_id, *this);
    }
    catch (...)
    {
        /// If we fail to construct the holder, remove query_id explicitly to avoid leak.
        removeQueryIdNoLock(query_id);
        throw;
    }
}

ReservationPtr MergeTreeData::balancedReservation(
    const StorageMetadataPtr & metadata_snapshot,
    size_t part_size,
    size_t max_volume_index,
    const String & part_name,
    const MergeTreePartInfo & part_info,
    MergeTreeData::DataPartsVector covered_parts,
    std::optional<CurrentlySubmergingEmergingTagger> * tagger_ptr,
    const IMergeTreeDataPart::TTLInfos * ttl_infos,
    bool is_insert,
    time_t time_of_move)
{
    ReservationPtr reserved_space;
    auto min_bytes_to_rebalance_partition_over_jbod = (*getSettings())[MergeTreeSetting::min_bytes_to_rebalance_partition_over_jbod];
    if (tagger_ptr && min_bytes_to_rebalance_partition_over_jbod > 0 && part_size >= min_bytes_to_rebalance_partition_over_jbod)
    {
        try
        {
            const auto & disks = getStoragePolicy()->getVolume(max_volume_index)->getDisks();
            std::map<String, size_t> disk_occupation;
            std::map<String, std::vector<String>> disk_parts_for_logging;
            for (const auto & disk : disks)
                disk_occupation.emplace(disk->getName(), 0);

            std::set<String> committed_big_parts_from_partition;
            std::set<String> submerging_big_parts_from_partition;
            std::lock_guard lock(currently_submerging_emerging_mutex);

            for (const auto & part : currently_submerging_big_parts)
            {
                if (part_info.getPartitionId() == part->info.getPartitionId())
                    submerging_big_parts_from_partition.insert(part->name);
            }

            {
                auto lock_parts = readLockParts();
                if (covered_parts.empty())
                {
                    // It's a part fetch. Calculate `covered_parts` here.
                    MergeTreeData::DataPartPtr covering_part;
                    covered_parts = getActivePartsToReplace(part_info, part_name, covering_part, lock_parts);
                }

                // Remove irrelevant parts.
                std::erase_if(covered_parts,
                        [min_bytes_to_rebalance_partition_over_jbod](const auto & part)
                        {
                            return part->getBytesOnDisk() < min_bytes_to_rebalance_partition_over_jbod;
                        });

                // Include current submerging big parts which are not yet in `currently_submerging_big_parts`
                for (const auto & part : covered_parts)
                    submerging_big_parts_from_partition.insert(part->name);

                for (const auto & part : getDataPartsStateRange(MergeTreeData::DataPartState::Active))
                {
                    if (part->getBytesOnDisk() >= min_bytes_to_rebalance_partition_over_jbod
                        && part_info.getPartitionId() == part->info.getPartitionId())
                    {
                        auto name = part->getDataPartStorage().getDiskName();
                        auto it = disk_occupation.find(name);
                        if (it != disk_occupation.end())
                        {
                            if (!submerging_big_parts_from_partition.contains(part->name))
                            {
                                it->second += part->getBytesOnDisk();
                                disk_parts_for_logging[name].push_back(formatReadableSizeWithBinarySuffix(part->getBytesOnDisk()));
                                committed_big_parts_from_partition.insert(part->name);
                            }
                            else
                            {
                                disk_parts_for_logging[name].push_back(formatReadableSizeWithBinarySuffix(part->getBytesOnDisk()) + " (submerging)");
                            }
                        }
                        else
                        {
                            // Part is on different volume. Ignore it.
                        }
                    }
                }
            }

            for (const auto & [name, emerging_part] : currently_emerging_big_parts)
            {
                // It's possible that the emerging big parts are committed and get added twice. Thus a set is used to deduplicate.
                if (!committed_big_parts_from_partition.contains(name)
                    && part_info.getPartitionId() == emerging_part.partition_id)
                {
                    auto it = disk_occupation.find(emerging_part.disk_name);
                    if (it != disk_occupation.end())
                    {
                        it->second += emerging_part.estimate_bytes;
                        disk_parts_for_logging[emerging_part.disk_name].push_back(
                            formatReadableSizeWithBinarySuffix(emerging_part.estimate_bytes) + " (emerging)");
                    }
                    else
                    {
                        // Part is on different volume. Ignore it.
                    }
                }
            }

            size_t min_occupation_size = std::numeric_limits<size_t>::max();
            std::vector<String> candidates;
            for (const auto & [disk_name, size] : disk_occupation)
            {
                if (size < min_occupation_size)
                {
                    min_occupation_size = size;
                    candidates = {disk_name};
                }
                else if (size == min_occupation_size)
                {
                    candidates.push_back(disk_name);
                }
            }

            if (!candidates.empty())
            {
                /// Among equally occupied disks, prefer the one with the most unreserved space: in a new partition
                /// every disk is a candidate, and a random pick lets disks of one volume drift far apart in usage.
                /// Disks with unknown unreserved space compare below every known value, as in `VolumeJBOD`.
                /// Shuffle first: `max_element` returns the first maximum, so disks with equal unreserved space
                /// are still picked at random.
                struct Candidate
                {
                    DiskPtr disk;
                    std::optional<UInt64> unreserved_space;
                };
                std::vector<Candidate> candidate_disks;
                candidate_disks.reserve(candidates.size());
                for (const auto & disk : disks)
                {
                    if (std::find(candidates.begin(), candidates.end(), disk->getName()) != candidates.end())
                        candidate_disks.push_back({disk, disk->getUnreservedSpace()});
                }
                std::shuffle(candidate_disks.begin(), candidate_disks.end(), thread_local_rng);
                DiskPtr selected_disk = std::ranges::max_element(candidate_disks, {}, &Candidate::unreserved_space)->disk;

                WriteBufferFromOwnString log_str;
                writeCString("\nbalancer: \n", log_str);
                for (const auto & [disk_name, per_disk_parts] : disk_parts_for_logging)
                    writeString(fmt::format("  {}: [{}]\n", disk_name, fmt::join(per_disk_parts, ", ")), log_str);
                writeCString("unreserved space of candidates:\n", log_str);
                for (const auto & candidate : candidate_disks)
                    writeString(
                        fmt::format(
                            "  {}: {}\n",
                            candidate.disk->getName(),
                            candidate.unreserved_space ? fmt::format("{}", ReadableSize(*candidate.unreserved_space)) : "unknown"),
                        log_str);
                writeString(fmt::format("selected: {}\n", selected_disk->getName()), log_str);
                LOG_DEBUG(log, fmt::runtime(log_str.str()));

                if (ttl_infos)
                    reserved_space = tryReserveSpacePreferringTTLRules(
                        metadata_snapshot,
                        part_size,
                        *ttl_infos,
                        time_of_move ? time_of_move : time(nullptr),
                        max_volume_index,
                        is_insert,
                        selected_disk);
                else
                    reserved_space = tryReserveSpace(part_size, selected_disk);

                if (reserved_space)
                {
                    currently_emerging_big_parts.emplace(
                        part_name, EmergingPartInfo{reserved_space->getDisk(0)->getName(), part_info.getPartitionId(), part_size});

                    for (const auto & part : covered_parts)
                    {
                        if (currently_submerging_big_parts.contains(part))
                            LOG_WARNING(log, "currently_submerging_big_parts contains duplicates. JBOD might lose balance");
                        else
                            currently_submerging_big_parts.insert(part);
                    }

                    // Record submerging big parts in the tagger to clean them up.
                    tagger_ptr->emplace(*this, part_name, std::move(covered_parts), log.load());
                }
            }
        }
        catch (...)
        {
            LOG_DEBUG(log, "JBOD balancer encounters an error. Fallback to random disk selection");
            tryLogCurrentException(log);
        }
    }
    return reserved_space;
}

template <typename DataPartPtr>
static void updateSerializationHintsForPart(const DataPartPtr & part, const ColumnsDescription & storage_columns, SerializationInfoByName & hints, bool remove)
{
    const auto & part_columns = part->getColumnsDescription();
    for (const auto & [name, info] : part->getSerializationInfos())
    {
        auto new_hint = hints.tryGet(name);
        if (!new_hint)
            continue;

        /// Structure may change after alter. Do not add info for such items.
        /// Instead it will be updated on commit of the result part of alter.
        if (part_columns.tryGetPhysical(name) != storage_columns.tryGetPhysical(name))
            continue;

        chassert(new_hint->structureEquals(*info));
        if (remove)
            new_hint->remove(*info);
        else
            new_hint->add(*info);
    }
}

SerializationInfoByName MergeTreeData::buildSerializationHints(const ColumnsDescription & storage_columns, const DataPartsLock & /*lock*/) const
{
    /// `serialization_hints` is a per-table aggregation of the active parts' `SerializationInfoByName`
    /// — same lifetime profile as the per-part metadata. Route into the parts arena.
    ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());

    SerializationInfo::Settings settings
    {
        static_cast<double>((*getSettings())[MergeTreeSetting::ratio_of_defaults_for_sparse_serialization]),
        true,
        (*getSettings())[MergeTreeSetting::compute_exact_num_defaults_for_sparse_columns],
        (*getSettings())[MergeTreeSetting::serialization_info_version],
        (*getSettings())[MergeTreeSetting::string_serialization_version],
        (*getSettings())[MergeTreeSetting::nullable_serialization_version],
        (*getSettings())[MergeTreeSetting::map_serialization_version],
        (*getSettings())[MergeTreeSetting::propagate_types_serialization_versions_to_nested_types],
    };

    SerializationInfoByName hints(storage_columns.getAllPhysical(), settings);

    for (const auto & part : getDataPartsStateRange(DataPartState::Active))
        updateSerializationHintsForPart(part, storage_columns, hints, false);

    return hints;
}

void MergeTreeData::resetSerializationHints(const DataPartsLock & lock)
{
    const auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
    serialization_hints = buildSerializationHints(metadata_snapshot->getColumns(), lock);
}

void MergeTreeData::setPropertiesAndResetSerializationHints(
    const StorageInMemoryMetadata & new_metadata,
    const StorageInMemoryMetadata & old_metadata,
    bool attach,
    ContextPtr local_context)
{
    ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());

    checkProperties(new_metadata, old_metadata, attach, /*allow_empty_sorting_key=*/false, allow_nullable_key, local_context);

    auto owned_metadata = std::make_unique<const StorageInMemoryMetadata>(new_metadata);
    /// Materialised up front: nothing between the publish and the hints swap may allocate.
    const String pause_after_publish = FailPoints::mt_alter_pause_after_metadata_publish;

    {
        auto parts_lock = lockParts();
        /// Build before publishing so a throw here leaves metadata and hints both unchanged.
        auto new_hints = buildSerializationHints(new_metadata.getColumns(), parts_lock);
        {
            /// Publish the new metadata and clear the cache of effective sorting keys atomically.
            std::lock_guard sorting_keys_lock(patch_parts_sorting_keys_mutex);
            setInMemoryMetadata(std::move(owned_metadata));
            patch_parts_sorting_keys_cache.clear();
        }
        FailPointInjection::pauseFailPoint(pause_after_publish);
        serialization_hints = std::move(new_hints);
    }

    /// Callers treat an exception as if nothing was published, so nothing may throw after the commit.
    NOEXCEPT_SCOPE({ updateCachesAfterMetadataPublish(new_metadata, old_metadata); });
}

template <typename AddedParts, typename RemovedParts>
void MergeTreeData::updateSerializationHints(const AddedParts & added_parts, const RemovedParts & removed_parts, const DataPartsLock & /*lock*/)
{
    /// Same rationale as `resetSerializationHints`: incremental updates to the per-table hints
    /// belong in the parts arena.
    ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());

    const auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
    const auto & storage_columns = metadata_snapshot->getColumns();

    for (const auto & part : added_parts)
        updateSerializationHintsForPart(part, storage_columns, serialization_hints, false);

    for (const auto & part : removed_parts)
        updateSerializationHintsForPart(part, storage_columns, serialization_hints, true);
}

SerializationInfoByName MergeTreeData::getSerializationHints(const StorageInMemoryMetadata & metadata_snapshot) const
{
    auto lock = readLockParts();

    /// `setPropertiesAndResetSerializationHints` publishes the new column types and the hints built for them under one `parts_lock`,
    /// so under the lock `serialization_hints` match the current metadata. The snapshot of the caller may be taken before
    /// a concurrent `ALTER` (or after it, if the lock is taken later), so keep only the hints of the columns
    /// whose types are the same in both. For example, the hint of a `String` column must not be given to the `Tuple` type
    /// it had before `ALTER TABLE ... MODIFY COLUMN`.
    const auto current_metadata = getInMemoryMetadataPtr(getContext(), false);
    if (&*current_metadata == &metadata_snapshot)
        return serialization_hints.clone();

    const auto & current_columns = current_metadata->getColumns();
    const auto & snapshot_columns = metadata_snapshot.getColumns();

    SerializationInfoByName res(serialization_hints.getSettings());
    for (const auto & [name, info] : serialization_hints)
    {
        auto current_column = current_columns.tryGetPhysical(name);
        auto snapshot_column = snapshot_columns.tryGetPhysical(name);
        if (current_column && snapshot_column && current_column->type->equals(*snapshot_column->type))
            res.emplace(name, info->clone());
    }

    return res;
}

bool MergeTreeData::supportsTrivialCountOptimization(const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const
{
    const auto & settings = query_context->getSettingsRef();

    auto supports_trivial_count = [&]()
    {
        /// Fallback for callers that don't provide a storage snapshot (e.g. StorageMerge).
        return !has_lightweight_delete_parts.load(std::memory_order_relaxed) && !settings[Setting::apply_mutations_on_fly] && !settings[Setting::apply_patch_parts];
    };

    if (!storage_snapshot)
        return supports_trivial_count();

    const auto & snapshot_data = assert_cast<const MergeTreeData::SnapshotData &>(*storage_snapshot->data);
    const auto & mutations_snapshot = snapshot_data.mutations_snapshot;

    if (!mutations_snapshot)
        return supports_trivial_count();

    return !mutations_snapshot->hasDataMutations() && !mutations_snapshot->hasLightweightDeletedMask();
}

MergeTreeData::PartsSnapshotInfo MergeTreeData::getPartsSnapshotInfo(const DataPartsVector & parts)
{
    PartsSnapshotInfo info;
    PartitionIdToMinBlock min_data_versions;

    for (const auto & part : parts)
    {
        {
            Int64 part_metadata_version = part->getMetadataVersion();
            if (info.min_metadata_version == -1 || part_metadata_version < info.min_metadata_version)
                info.min_metadata_version = part_metadata_version;
        }

        {
            const String & partition_id = part->info.getPartitionId();
            const Int64 data_version = part->info.getDataVersion();

            if (auto it = min_data_versions.find(partition_id); it != min_data_versions.end())
                it->second = std::min(it->second, data_version);
            else
                min_data_versions.emplace(partition_id, data_version);
        }

        if (!info.has_lightweight_delete_parts && part->hasLightweightDelete())
            info.has_lightweight_delete_parts = true;
    }

    info.min_data_versions = std::make_shared<PartitionIdToMinBlock>(std::move(min_data_versions));
    return info;
}

MergeTreeSettingsPtr MergeTreeData::getSettings(const SettingsChanges * settings_changes) const
{
    auto data_settings = storage_settings.get();

    if (settings_changes && !settings_changes->empty())
    {
        auto new_data_settings = std::make_shared<MergeTreeSettings>(*data_settings);
        new_data_settings->applyChanges(*settings_changes, getContext(), /*is_loading_from_existing_metadata=*/true);
        return new_data_settings;
    }

    return data_settings;
}

StorageMetadataHandle MergeTreeData::getInMemoryMetadataPtr(ContextPtr query_context, bool bypass_metadata_cache) const
{
    if (bypass_metadata_cache)
        return IStorage::getInMemoryMetadataPtr(query_context, bypass_metadata_cache);

    if (!query_context || !query_context->hasQueryContext())
        return IStorage::getInMemoryMetadataPtr(query_context, bypass_metadata_cache);

    if (!query_context->getSettingsRef()[Setting::enable_shared_storage_snapshot_in_query])
        return IStorage::getInMemoryMetadataPtr(query_context, bypass_metadata_cache);

    auto query_metadata_cache = query_context->getQueryMetadataCache();
    if (!query_metadata_cache)
        return IStorage::getInMemoryMetadataPtr(query_context, bypass_metadata_cache);

    auto [cache, lock] = query_metadata_cache->getStorageMetadataCache();
    auto it = cache->find(this);
    if (it != cache->end())
        return it->second;

    const StorageMetadataHandle metadata = IStorage::getInMemoryMetadataPtr(query_context, bypass_metadata_cache);
    return cache->emplace(this, metadata).first->second;
}

StorageSnapshotPtr
MergeTreeData::createStorageSnapshot(const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context, bool without_data) const
{
    if (without_data)
        return std::make_shared<StorageSnapshot>(*this, metadata_snapshot, std::make_unique<SnapshotData>());

    auto snapshot_data = std::make_unique<SnapshotData>();
    snapshot_data->storage = shared_from_this();

    /// No later than the part list, so every kill visible at the csn has its writer's part in the list.
    if (metadata_snapshot->hasUniqueKey())
        snapshot_data->uk_read_snapshot = makeDeleteBitmapSnapshot(query_context);

    RangesInDataPartsPtr query_ranges;
    DataPartsVectorPtr query_parts;
    if (const auto & uk_read_snapshot = snapshot_data->uk_read_snapshot)
    {
        /// Not every Active part: a UNIQUE KEY commit publishes its part Active before its commit point.
        auto parts = getVisibleDataPartsVector(uk_read_snapshot->snapshotCSN(), uk_read_snapshot->readerTID());
        query_ranges = std::make_shared<const RangesInDataParts>(parts);
        query_parts = std::make_shared<const DataPartsVector>(std::move(parts));
    }
    else
        std::tie(query_ranges, query_parts) = getPossiblySharedVisibleDataPartsRanges(query_context);
    snapshot_data->parts = query_ranges;

    auto parts_info = getPartsSnapshotInfo(*query_parts);

    bool apply_mutations_on_fly = query_context->getSettingsRef()[Setting::apply_mutations_on_fly];
    bool apply_patch_parts = query_context->getSettingsRef()[Setting::apply_patch_parts];

    IMutationsSnapshot::Params params
    {
        .metadata_version = metadata_snapshot->getMetadataVersion(),
        .min_part_metadata_version = parts_info.min_metadata_version,
        .min_part_data_versions = std::move(parts_info.min_data_versions),
        .max_mutation_versions = query_context->getPartitionIdToMaxBlock(getStorageID().uuid),
        .need_data_mutations = apply_mutations_on_fly,
        .need_alter_mutations = apply_mutations_on_fly || apply_patch_parts,
        .need_patch_parts = apply_patch_parts,
        .has_lightweight_delete_parts = parts_info.has_lightweight_delete_parts,
    };

    snapshot_data->mutations_snapshot = getMutationsSnapshot(params);
    return std::make_shared<StorageSnapshot>(*this, metadata_snapshot, std::move(snapshot_data));
}

void MergeTreeData::injectSleepBeforeCreatingStorageSnapshot(ContextPtr query_context) const
{
    /// Inject artificial delay when taking storage snapshot.
    /// Useful for simulating concurrent mutations during snapshot acquisition.
    UInt64 merge_tree_storage_snapshot_sleep_ms = query_context->getSettingsRef()[Setting::merge_tree_storage_snapshot_sleep_ms];
    if (merge_tree_storage_snapshot_sleep_ms > 0)
    {
        LOG_DEBUG(log, "Injecting {}ms artificial delay before taking storage snapshot", merge_tree_storage_snapshot_sleep_ms);
        std::this_thread::sleep_for(std::chrono::milliseconds(merge_tree_storage_snapshot_sleep_ms));
        LOG_DEBUG(log, "Finished {}ms artificial delay before taking storage snapshot", merge_tree_storage_snapshot_sleep_ms);
    }
}

StorageSnapshotPtr MergeTreeData::getStorageSnapshot(const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) const
{
    /// A pinned snapshot is captured in advance for atomic `CREATE MATERIALIZED VIEW ... POPULATE`,
    /// so the population reads exactly the data that existed when the view was subscribed to new inserts.
    if (auto pinned = query_context->getPinnedStorageSnapshot(getStorageID().uuid))
        return pinned;

    injectSleepBeforeCreatingStorageSnapshot(query_context);

    if (!query_context->getSettingsRef()[Setting::enable_shared_storage_snapshot_in_query] || !query_context->hasQueryContext())
        return createStorageSnapshot(metadata_snapshot, query_context, false);

    auto query_metadata_cache = query_context->getQueryMetadataCache();
    if (!query_metadata_cache)
        return createStorageSnapshot(metadata_snapshot, query_context, false);

    auto [cache, lock] = query_metadata_cache->getStorageSnapshotCache();
    auto it = cache->find(this);
    if (it != cache->end())
    {
        ProfileEvents::increment(ProfileEvents::SharedStorageSnapshotReused);
        return it->second;
    }
    return cache->emplace(this, createStorageSnapshot(metadata_snapshot, query_context, false)).first->second;
}

void MergeTreeData::discardSharedStorageSnapshot(const ContextPtr & query_context) const
{
    auto query_metadata_cache = query_context->getQueryMetadataCache();
    if (!query_metadata_cache)
        return;

    {
        auto [cache, lock] = query_metadata_cache->getStorageSnapshotCache();
        cache->erase(this);
    }
    {
        auto [cache, lock] = query_metadata_cache->getStorageMetadataCache();
        cache->erase(this);
    }
}

StorageSnapshotPtr
MergeTreeData::getStorageSnapshotWithoutData(const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) const
{
    return createStorageSnapshot(metadata_snapshot, query_context, true);
}

void MergeTreeData::incrementInsertedPartsProfileEvent(MergeTreeDataPartType type)
{
    switch (type.getValue())
    {
        case MergeTreeDataPartType::Wide:
            ProfileEvents::increment(ProfileEvents::InsertedWideParts);
            break;
        case MergeTreeDataPartType::Compact:
            ProfileEvents::increment(ProfileEvents::InsertedCompactParts);
            break;
        default:
            break;
    }
}

void MergeTreeData::incrementMergedPartsProfileEvent(MergeTreeDataPartType type)
{
    switch (type.getValue())
    {
        case MergeTreeDataPartType::Wide:
            ProfileEvents::increment(ProfileEvents::MergedIntoWideParts);
            break;
        case MergeTreeDataPartType::Compact:
            ProfileEvents::increment(ProfileEvents::MergedIntoCompactParts);
            break;
        default:
            break;
    }
}

StorageMetadataPtr MergeTreeData::getMetadataSnapshotForEmptyPart(const IMergeTreeDataPart & source_part)
{
    auto metadata_snapshot = source_part.getMetadataSnapshot();
    if (!source_part.info.isPatch())
        return metadata_snapshot;

    auto metadata_with_version = std::make_shared<StorageInMemoryMetadata>(*metadata_snapshot);
    metadata_with_version->setMetadataVersion(source_part.getMetadataVersion());
    return metadata_with_version;
}

std::pair<MergeTreeData::MutableDataPartPtr, scope_guard> MergeTreeData::createEmptyPart(
    MergeTreePartInfo & new_part_info,
    const MergeTreePartition & partition,
    const String & new_part_name,
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreeTransactionPtr & txn,
    std::optional<PatchPartIndex> patch_part_index) const
{
    fiu_do_on(FailPoints::merge_tree_create_empty_part_inject_failure,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure into MergeTreeData::createEmptyPart");
    });

    auto settings = getSettings();

    auto block = metadata_snapshot->getSampleBlock();
    NamesAndTypesList columns = metadata_snapshot->getColumns().getAllPhysical().filter(block.getNames());

    auto minmax_idx = std::make_shared<IMergeTreeDataPart::MinMaxIndex>();
    minmax_idx->update(block, getMinMaxColumns(*metadata_snapshot, getSettings()), metadata_snapshot->getColumns());

    DB::IMergeTreeDataPart::TTLInfos move_ttl_infos;
    VolumePtr volume = getStoragePolicy()->getVolume(0);
    ReservationPtr reservation = reserveSpacePreferringTTLRules(metadata_snapshot, 0, move_ttl_infos, time(nullptr), 0, true);
    /// The `SingleDiskVolume` is stored on the part for its whole lifetime; build it in the arena.
    VolumePtr data_part_volume;
    {
        ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
        data_part_volume = createVolumeFromReservation(reservation, volume);
    }

    /// A leftover is possible here: the covering operation (DROP/DETACH/MOVE/REPLACE PARTITION) that
    /// creates this empty part can be interrupted after the directory but before the rename.
    /// Scope the temporary directory name to this server process: under `leader_election`,
    /// several processes share the data path and empty covering parts for the same partition
    /// could otherwise collide by name. See `getPostfixForTempPartName`.
    String tmp_part_dir_name = EMPTY_PART_TMP_PREFIX;
    if (const auto temp_postfix = getPostfixForTempPartName(); !temp_postfix.empty())
        tmp_part_dir_name += temp_postfix + "_";
    tmp_part_dir_name += new_part_name;
    auto tmp_dir_holder = claimTemporaryPartDirectory(data_part_volume->getDisk(), tmp_part_dir_name);

    auto new_data_part = getDataPartBuilder(new_part_name, data_part_volume, tmp_part_dir_name, getReadSettings(), PartDirIntent::CreateFresh)
        .withBytesAndRows(0, 0, 0)
        .withPartInfo(new_part_info)
        .build();
    new_data_part->object_shared_data_serialization_version = chooseObjectSharedDataSerializationVersion(0, /*is_insert =*/false, /*projection =*/nullptr);

    /// Keep the format version and sort-key columns of the patch partition.
    if (new_part_info.isPatch())
    {
        if (!patch_part_index)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Patch part index is required for a patch part");

        new_data_part->setPatchPartIndex(std::move(*patch_part_index));
    }

    if ((*settings)[MergeTreeSetting::assign_part_uuids])
        new_data_part->uuid = UUIDHelpers::generateV4();

    SerializationInfo::Settings info_settings
    {
        static_cast<double>((*settings)[MergeTreeSetting::ratio_of_defaults_for_sparse_serialization]),
        false,
        (*settings)[MergeTreeSetting::compute_exact_num_defaults_for_sparse_columns],
        (*settings)[MergeTreeSetting::serialization_info_version],
        (*settings)[MergeTreeSetting::string_serialization_version],
        (*settings)[MergeTreeSetting::nullable_serialization_version],
        (*settings)[MergeTreeSetting::map_serialization_version],
        (*settings)[MergeTreeSetting::propagate_types_serialization_versions_to_nested_types],
    };

    new_data_part->setColumns(columns, SerializationInfoByName{info_settings}, metadata_snapshot->getMetadataVersion());
    new_data_part->rows_count = block.rows();
    new_data_part->existing_rows_count = block.rows();

    new_data_part->partition = partition;

    new_data_part->setMinMaxIndex(std::move(minmax_idx));
    /// `partition` and the minmax index were built outside the arena above; re-home them into it.
    new_data_part->moveMetadataToDedicatedArena();
    new_data_part->is_temp = true;
    /// In case of replicated merge tree with zero copy replication
    /// Here ClickHouse claims that this new part can be deleted in temporary state without unlocking the blobs
    /// The blobs have to be removed along with the part, this temporary part owns them and does not share them yet.
    new_data_part->remove_tmp_policy = IMergeTreeDataPart::BlobsRemovalPolicyForTemporaryParts::REMOVE_BLOBS;

    auto new_data_part_storage = new_data_part->getDataPartStoragePtr();
    new_data_part_storage->beginTransaction();

    SyncGuardPtr sync_guard;

    new_data_part_storage->createDirectories();

    if ((*getSettings())[MergeTreeSetting::fsync_part_directory])
        sync_guard = new_data_part_storage->getDirectorySyncGuard();

    /// Zero size picks the minimal compression method. Empty TTL infos so no `RECOMPRESS` codec is selected for an empty part.
    auto compression_codec = getCompressionCodecForPart(metadata_snapshot, 0, {}, time(nullptr)).codec;

    const auto & index_factory = MergeTreeIndexFactory::instance();
    auto skip_indices = index_factory.getMany(metadata_snapshot, metadata_snapshot->getSecondaryIndices(), *getSettings());
    /// Inert indices (a removed index type kept only for attach compatibility) hold no data and
    /// cannot be materialized. Skip them so building an empty part (delete-to-empty, TTL-to-empty,
    /// lost-part replacement) does not throw creating their aggregator.
    std::erase_if(skip_indices, [](const auto & index) { return index->isInert(); });
    MergedBlockOutputStream out(
        new_data_part,
        getSettings(),
        metadata_snapshot,
        columns,
        skip_indices,
        compression_codec,
        std::make_shared<MergeTreeIndexGranularityAdaptive>(),
        txn ? txn->tid : Tx::NonTransactionalTID,
        /*part_uncompressed_bytes=*/0,
        /*reset_columns_=*/false,
        /*blocks_are_granules_size=*/false,
        /*write_settings=*/{},
        /*written_offset_substreams=*/nullptr,
        /*try_adaptive_codec=*/ false, /// Empty 0-row part (also reached by mutations): no data is written, so the flag has no effect.
        /// Zero rows, so no marks to share; checking here would also block DROP PARTITION and TRUNCATE on a colliding table.
        /*stream_base_manifest=*/ nullptr);

    bool sync_on_insert = (*settings)[MergeTreeSetting::fsync_after_insert];

    out.write(block);
    /// Here is no projections as no data inside
    out.finalizeIndexGranularity();
    out.finalizePart(new_data_part, IMergedBlockOutputStream::GatheredData{}, sync_on_insert);

    new_data_part_storage->precommitTransaction();
    return std::make_pair(std::move(new_data_part), std::move(tmp_dir_holder));
}

bool MergeTreeData::allowRemoveStaleMovingParts() const
{
    return ConfigHelper::getBool(getContext()->getConfigRefSlow(), "allow_remove_stale_moving_parts", /* default_ = */ true);
}

void MergeTreeData::triggerStreamingSubscriptionEnrichment() const
{
    background_streaming_assignee.trigger();
}

bool MergeTreeData::scheduleStreamingJob(BackgroundJobsAssignee & assignee)
{
    auto subscriptions = subscription_manager.takeAllSubscriptions();
    if (subscriptions.empty())
        return false;

    LocalPartsByPartition local_parts;
    for (const auto & part : getDataPartsVectorForInternalUsage())
        local_parts[part->info.getPartitionId()].push_back(part->info);

    auto promoters = buildPromoters();
    bool any_enriched = false;
    for (auto & subscription : subscriptions)
        any_enriched |= enrichSubscription(*subscription->as<MergeTreeBoundsSubscription>(), local_parts, promoters);

    if (any_enriched)
        assignee.trigger();

    return any_enriched;
}

CurrentlySubmergingEmergingTagger::~CurrentlySubmergingEmergingTagger()
{
    std::lock_guard lock(storage.currently_submerging_emerging_mutex);

    for (const auto & part : submerging_parts)
    {
        if (!storage.currently_submerging_big_parts.contains(part))
        {
            LOG_ERROR(log, "currently_submerging_big_parts doesn't contain part {} to erase. This is a bug", part->name);
            chassert(false);
        }
        else
            storage.currently_submerging_big_parts.erase(part);
    }
    storage.currently_emerging_big_parts.erase(emerging_part_name);
}

bool MergeTreeData::initializeDiskOnConfigChange(const std::set<String> & new_added_disks)
{
    auto storage_policy = getStoragePolicy();
    const auto format_version_path = fs::path(relative_data_path) / MergeTreeData::FORMAT_VERSION_FILE_NAME;
    for (const auto & name : new_added_disks)
    {
        auto disk = storage_policy->tryGetDiskByName(name);
        /// It's unlikely that newly added disk is broken or readonly, but we check it anyway
        if (disk && !disk->isBroken() && !disk->isReadOnly())
        {
            disk->createDirectories(relative_data_path);
            disk->createDirectories(pathToGenericString(fs::path(relative_data_path) / MergeTreeData::DETACHED_DIR_NAME));
            auto buf = disk->writeFile(pathToGenericString(format_version_path), 16, WriteMode::Rewrite, getContext()->getWriteSettings());
            writeIntText(format_version.toUnderType(), *buf);
            buf->finalize();
            if (getContext()->getSettingsRef()[Setting::fsync_metadata])
                buf->sync();
        }
    }
    return true;
}

void MergeTreeData::loadPrimaryKeys() const
{
    auto data_parts = getDataPartsVectorForInternalUsage();
    for (const auto & data_part : data_parts)
    {
        /// We call getIndex() because it calls loadIndex() after locking its mutex, but we don't need its value.
        data_part->getIndex();
    }
}

void MergeTreeData::unloadPrimaryKeys()
{
    for (auto & part : getAllDataPartsVector())
    {
        const_cast<IMergeTreeDataPart &>(*part).unloadIndex();
    }
}

size_t MergeTreeData::unloadPrimaryKeysAndClearCachesOfOutdatedParts()
{
    /// If the method is already called from another thread, then we don't need to do anything.
    std::unique_lock lock(unload_primary_key_mutex, std::defer_lock);
    if (!lock.try_lock())
        return 0;

    DataPartsVector parts_to_clear;
    DataPartsVector parts_in_use;

    {
        auto parts_lock = readLockParts();
        auto parts_range = getDataPartsStateRange(DataPartState::Outdated);

        for (const auto & part : parts_range)
        {
            /// Outdated part may be hold by SELECT query and still needs the index.
            if (!isSharedPtrUnique(part))
            {
                parts_in_use.push_back(part);
                continue;
            }

            /// This check requires lock of index_mutex but if outdated part is unique then there is no
            /// contention on it, so it's relatively cheap and it's ok to check under a global parts lock.
            if (!part->isIndexLoaded() && !part->mayStoreDataInCaches())
                continue;

            parts_to_clear.push_back(part);
        }
    }

    for (const auto & part : parts_to_clear)
    {
        auto & part_mut = const_cast<IMergeTreeDataPart &>(*part);
        part_mut.unloadIndex();
        part_mut.clearCaches();
    }

    if (!parts_to_clear.empty())
        LOG_TRACE(log, "Unloaded primary key for outdated parts {}", fmt::join(getPartsNames(parts_to_clear), ", "));
    if (!parts_in_use.empty())
        LOG_TRACE(log, "Outdated parts {} may be hold by SELECT query and still need the index", fmt::join(getPartsNames(parts_in_use), ", "));

    return parts_to_clear.size();
}

void MergeTreeData::clearVectorSimilarityIndexCache() const
{
    auto vector_similarity_index_cache = getContext()->getVectorSimilarityIndexCache();
    if (!vector_similarity_index_cache)
        return;

    /// The cache is keyed by the paths of the parts. We also take outdated parts: the entries of an
    /// outdated part stay in the cache until the part is destroyed or the cleanup thread clears the caches of the part.
    std::unordered_set<String> paths_to_data_parts;
    {
        auto parts_lock = readLockParts();
        for (const auto & part : data_parts_by_info)
            /// Skip `PreActive` parts: an INSERT renames them in `Transaction::renameParts` without holding `data_parts_mutex`, so
            /// reading their paths would be a data race. Also, queries never read `PreActive` parts, so there can be no cache entries.
            if (part->getState() != DataPartState::PreActive)
                paths_to_data_parts.insert(part->getPathForCacheKey());
    }

    vector_similarity_index_cache->clear(paths_to_data_parts);
}

void MergeTreeData::verifySortingKey(const KeyDescription & sorting_key)
{
    /// Aggregate functions already forbidden, but SimpleAggregateFunction are not
    for (const auto & data_type : sorting_key.data_types)
    {
        if (dynamic_cast<const DataTypeCustomSimpleAggregateFunction *>(data_type->getCustomName()))
            throw Exception(ErrorCodes::DATA_TYPE_CANNOT_BE_USED_IN_KEY, "Column with type {} is not allowed in key expression", data_type->getCustomName()->getName());
    }
}

bool MergeTreeData::sortingKeyChanged(const KeyDescription & old_sorting_key, const KeyDescription & new_sorting_key)
{
    /// getName(), not IDataType::equals(): equals() ignores the SimpleAggregateFunction wrapper.
    if (old_sorting_key.column_names != new_sorting_key.column_names)
        return true;
    if (old_sorting_key.data_types.size() != new_sorting_key.data_types.size())
        return true;
    for (size_t i = 0; i < old_sorting_key.data_types.size(); ++i)
        if (old_sorting_key.data_types[i]->getName() != new_sorting_key.data_types[i]->getName())
            return true;
    return false;
}

size_t MergeTreeData::SharedPartColumnsCacheKeyHash::operator()(const SharedPartColumnsCacheKey & key) const noexcept
{
    size_t hash = std::hash<std::string_view>{}(key.interning_key.get());
    boost::hash_combine(hash, key.collect_nested);
    return hash;
}

SharedPartColumnsHolder MergeTreeData::getSharedPartColumnsForColumns(const NamesAndTypesList & columns) const
{
    /// The value of `share_nested_offsets` is part of the key defensively: the setting is
    /// read-only (see `isReadonlySetting` and `isSMTReadonlySetting`) because the read path
    /// resolves the stream file names from its live value, so it never changes on a live table;
    /// the key just guarantees that a bundle can never be shared across different values of it.
    String interning_key = SharedPartColumns::describeColumns(columns);
    const SharedPartColumnsCacheKey key{std::cref(interning_key), (*getSettings())[MergeTreeSetting::share_nested_offsets]};

    /// After the first part of each schema every lookup is a hit that does not modify the map,
    /// so a shared lock keeps concurrent part loads parallel (copying the shared_ptr only
    /// increments the refcount, which never races with the eviction check in
    /// `releaseSharedPartColumns`: that check runs under the exclusive lock).
    {
        SharedLockGuard lock(shared_part_columns_cache_mutex);
        if (auto it = shared_part_columns_cache.find(key); it != shared_part_columns_cache.end())
            return SharedPartColumnsHolder(*this, it->second);
    }

    std::lock_guard lock(shared_part_columns_cache_mutex);

    /// Another load may have interned the same columns while the lock was upgraded.
    if (auto it = shared_part_columns_cache.find(key); it != shared_part_columns_cache.end())
        return SharedPartColumnsHolder(*this, it->second);

    /// The bundle lives as long as some part of the table stores these columns: route it to the
    /// dedicated parts arena (no-op when the caller already did).
    ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());

    /// Building under the lock makes concurrent loads of parts with the same columns wait and then
    /// reuse the finished bundle (build-exactly-once). The build is pure CPU on already-loaded
    /// inputs and the cache is per-table, so only same-table loads can wait here.
    auto original = std::make_shared<const ColumnsDescription>(columns);
    std::shared_ptr<const ColumnsDescription> with_collected_nested;
    if (key.collect_nested)
    {
        auto collected = std::make_shared<const ColumnsDescription>(Nested::collect(columns));
        /// Keep a distinct object only when `Nested::collect` produced a distinct list.
        if (!(*collected == *original))
            with_collected_nested = std::move(collected);
    }

    auto shared_part_columns = std::make_shared<const SharedPartColumns>(
        columns,
        original,
        with_collected_nested ? std::move(with_collected_nested) : original,
        key.collect_nested,
        std::move(interning_key));

    shared_part_columns_cache.emplace(
        SharedPartColumnsCacheKey{std::cref(shared_part_columns->interning_key), key.collect_nested}, shared_part_columns);
    shared_part_columns_metric_handle.add(1);
    return SharedPartColumnsHolder(*this, shared_part_columns);
}

void MergeTreeData::releaseSharedPartColumns(SharedPartColumnsPtr shared_part_columns) const
{
    /// The releasing part's interned pieces may have just died: give the bundle's nested caches
    /// a chance to reclaim expired entries (amortized, see `onPartRelease`). Before the cache
    /// lock: the sweep takes the bundle's own locks.
    shared_part_columns->onPartRelease();

    /// Destroy the bundle outside the lock if this release ends up evicting the entry.
    SharedPartColumnsPtr victim;

    {
        std::lock_guard lock(shared_part_columns_cache_mutex);
        auto it = shared_part_columns_cache.find(
            SharedPartColumnsCacheKey{std::cref(shared_part_columns->interning_key), shared_part_columns->collect_nested});
        chassert(it != shared_part_columns_cache.end() && it->second == shared_part_columns);

        /// Drop the caller's reference under the exclusive lock: every reference drop happens here,
        /// and lookups (which only add references) hold the lock at least shared, so the
        /// `use_count` check below is exact and an entry whose last user is gone is always evicted
        /// by whichever release observes it last.
        shared_part_columns.reset();

        if (it != shared_part_columns_cache.end() && it->second.use_count() == 1)
        {
            /// Move the bundle out before erasing: the key references `it->second->columns`, so the
            /// bundle must stay alive while the entry is unlinked.
            victim = std::move(it->second);
            shared_part_columns_cache.erase(it);
            shared_part_columns_metric_handle.sub(1);
        }
    }
}

size_t MergeTreeData::getColumnsDescriptionsCacheSize() const
{
    SharedLockGuard lock(shared_part_columns_cache_mutex);
    return shared_part_columns_cache.size();
}


bool MergeTreeData::isReadonlySetting(const std::string & setting_name) const
{
    if (!isSharedStorage())
        return MergeTreeSettings::isReadonlySetting(setting_name);
    else
        return MergeTreeSettings::isSMTReadonlySetting(setting_name);
}

void MergeTreeData::setFilenameRegexpForCachePrewarming(MergeTreeSettingsPtr settings)
{
    auto regexp_str = (*settings)[MergeTreeSetting::cache_populated_by_fetch_filename_regexp].toString();
    std::unique_ptr<re2::RE2> regexp;

    if (!regexp_str.empty())
    {
        regexp = std::make_unique<re2::RE2>(regexp_str);

        if (!regexp->ok())
        {
            LOG_WARNING(log, "Invalid regexp ({}) for cache prewarming: {}", regexp_str, regexp->error());
            regexp.reset();
        }
    }

    filename_regexp_for_cache_prewarming.set(std::move(regexp));
}

std::shared_ptr<const re2::RE2> MergeTreeData::getFilenameRegexpForCachePrewarming() const
{
    return filename_regexp_for_cache_prewarming.get();
}

static void updateMutationsCounters(MutationCounters & mutation_counters, const MutationCommands & commands, Int64 increment)
{
    mutation_counters.assertNotNegative();

    bool has_data_mutation = false;
    bool has_alter_mutation = false;
    bool has_metadata_mutation = false;

    for (const auto & command : commands)
    {
        if (!has_data_mutation && AlterConversions::isSupportedDataMutation(command.type))
        {
            mutation_counters.num_data += increment;
            has_data_mutation = true;
        }

        if (!has_alter_mutation && AlterConversions::isSupportedAlterMutation(command.type))
        {
            mutation_counters.num_alter += increment;
            has_alter_mutation = true;
        }

        if (!has_metadata_mutation && AlterConversions::isSupportedMetadataMutation(command.type))
        {
            mutation_counters.num_metadata += increment;
            has_metadata_mutation = true;
        }

        mutation_counters.assertNotNegative();
    }
}

void incrementMutationsCounters(MutationCounters & mutation_counters, const MutationCommands & commands)
{
    updateMutationsCounters(mutation_counters, commands, 1);
}

void decrementMutationsCounters(MutationCounters & mutation_counters, const MutationCommands & commands)
{
    updateMutationsCounters(mutation_counters, commands, -1);
}

String replaceFileNameToHashIfNeeded(const String & file_name, const MergeTreeSettings & storage_settings, const IDataPartStorage * data_part_storage)
{
    if ((data_part_storage && data_part_storage->isCaseInsensitive()) || (storage_settings[MergeTreeSetting::replace_long_file_name_to_hash] && file_name.size() > storage_settings[MergeTreeSetting::max_file_name_length]))
        return sipHash128String(file_name);

    return file_name;
}


}
