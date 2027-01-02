#include <base/pathToString.h>
#include <algorithm>
#include <atomic>
#include <future>
#include <map>
#include <set>
#include <optional>
#include <memory>
#include <Poco/UUID.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Poco/Util/Application.h>
#include <Common/OpenSSLHelpers.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/CurrentThread.h>
#include <Common/quoteString.h>
#include <Common/setThreadName.h>
#include "config.h"
#include <Common/ISlotControl.h>
#include <Common/Scheduler/IResourceManager.h>
#include <Common/AsyncLoader.h>
#include <Common/PoolId.h>
#include <Common/SensitiveDataMasker.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/Macros.h>
#include <Common/EventNotifier.h>
#include <Common/FailPoint.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Processors/QueryPlan/Profiling/Capture/QueryPlanLogCapture.h>
#include <base/getFQDNOrHostName.h>
#include <base/getMemoryAmount.h>
#include <Common/Stopwatch.h>
#include <Common/formatReadable.h>
#include <Common/Throttler.h>
#include <Common/ThrottlerArray.h>
#include <Common/thread_local_rng.h>
#include <Common/FieldVisitorToString.h>
#include <Common/FieldVisitorHash.h>
#include <Common/SipHash.h>
#include <Common/getMultipleKeysFromConfig.h>
#include <Common/callOnce.h>
#include <Common/SharedLockGuard.h>
#include <Common/PageCache.h>
#if USE_GPU
#include <GPU/GPUDevice.h>
#include <GPU/GPUKernelCache.h>
#endif
#include <Common/NamedCollections/NamedCollectionsFactory.h>
#include <Common/SQLDefinedHandlers/SQLDefinedHandlersFactory.h>
#include <Common/isLocalAddress.h>
#include <Common/ConcurrencyControl.h>
#include <Common/SystemAllocatedMemoryHolder.h>
#include <Coordination/KeeperDispatcher.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/Settings.h>
#include <Formats/FormatEncodingRunner.h>
#include <Formats/FormatFactory.h>
#include <Databases/DatabaseReplicatedSettings.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context_fwd.h>
#include <Common/ServerType.h>
#include <Storages/FileLog/DirectoryWatchReactor.h>
#include <Storages/MarkCache.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeyIndexCache.h>
#include <Common/JemallocCacheArena.h>
#include <Storages/MergeTree/MergeList.h>
#include <Storages/MergeTree/MovesList.h>
#include <Storages/MergeTree/ReplicatedFetchList.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapCache.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeySSTReaderCache.h>
#include <Storages/MergeTree/PrimaryIndexCache.h>
#include <Storages/MergeTree/StatisticsCache.h>
#include <Storages/MergeTree/TextIndexCache.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadataFilesCache.h>
#include <Storages/ObjectStorage/DataLakes/Paimon/PaimonMetadataFilesCache.h>
#if USE_DELTA_KERNEL_RS
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelHelper.h>
#endif
#include <Processors/Formats/Impl/ParquetMetadataCache.h>
#include <Processors/Formats/Impl/Vortex/VortexMetadataCache.h>
#include <Storages/StreamingStorageRegistry.h>
#include <Storages/StorageProxy.h>
#include <Storages/MergeTree/VectorSimilarityIndexCache.h>
#include <Storages/Distributed/DistributedSettings.h>
#include <Storages/CompressionCodecSelector.h>
#include <IO/AsynchronousReader.h>
#include <IO/LongConnectionLimit.h>
#include <IO/S3Settings.h>
#include <IO/SharedThreadPools.h>
#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureBlobStorageCommon.h>
#include <Disks/CustomDiskRegistry.h>
#include <Disks/DiskLocal.h>
#include <Disks/DiskSelector.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/SingleDiskVolume.h>
#include <Disks/StoragePolicy.h>
#include <Disks/IO/IOUringReader.h>
#include <Disks/IO/getIOUringReader.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <Interpreters/ActionLocksManager.h>
#include <Interpreters/ExternalLoaderXMLConfigRepository.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Interpreters/getEffectiveMaxThreads.h>
#include <Interpreters/FileCache/FileCacheFactory.h>
#include <Interpreters/FileCache/FileCache.h>
#include <Interpreters/Cache/EncryptionHeaderCache.h>
#include <Interpreters/Cache/QueryConditionCache.h>
#include <Interpreters/Cache/QueryResultCache.h>
#include <Interpreters/Cache/QueryResultCacheOnDisk.h>
#include <Interpreters/Cache/ReverseLookupCache.h>
#include <Interpreters/ContextTimeSeriesTagsCollector.h>
#include <Interpreters/SessionTracker.h>
#include <Interpreters/WasmModuleManager.h>
#include <Core/ServerSettings.h>
#include <Interpreters/PreparedSets.h>
#include <Core/SettingsQuirks.h>
#include <Core/UUID.h>
#include <Access/AccessControl.h>
#include <Access/resolveSetting.h>
#include <Access/ContextAccess.h>
#include <Access/EnabledRolesInfo.h>
#include <Access/EnabledRowPolicies.h>
#include <Access/QuotaUsage.h>
#include <Access/User.h>
#include <Access/UsersConfigAccessStorage.h>
#include <Access/Role.h>
#include <Access/SettingsProfile.h>
#include <Access/SettingsProfilesInfo.h>
#include <Access/SettingsConstraintsAndProfileIDs.h>
#include <Access/ExternalAuthenticators.h>
#include <Access/GSSAcceptor.h>
#include <Backups/BackupsWorker.h>
#include <Dictionaries/Embedded/GeoDictionariesLoader.h>
#include <Interpreters/EmbeddedDictionaries.h>
#include <Interpreters/ExternalDictionariesLoader.h>
#include <Functions/AI/AICallResultCache.h>
#include <Functions/AI/AIQuotaTracker.h>
#include <Functions/UserDefined/ExternalUserDefinedExecutableFunctionsLoader.h>
#include <Functions/UserDefined/IUserDefinedSQLObjectsStorage.h>
#include <Functions/UserDefined/createUserDefinedSQLObjectsStorage.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/QuerySchedulingGroup.h>
#include <Interpreters/InterserverCredentials.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/InterserverIOHandler.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLWorker.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/WhatIf/HypotheticalObjectStore.h>
#include <Interpreters/QueryExecutionCounters.h>
#include <Interpreters/SessionQueryIdsHistory.h>
#include <Interpreters/Session.h>
#include <Interpreters/TraceCollector.h>
#include <IO/AsyncReadCounters.h>
#include <IO/UncompressedCache.h>
#include <Storages/MergeTree/ColumnsCache.h>
#include <IO/MMappedFileCache.h>
#include <IO/WriteSettings.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTIdentifier.h>
#include <Common/Scheduler/createResourceManager.h>
#include <Common/Scheduler/Workload/createWorkloadEntityStorage.h>
#include <Common/StackTrace.h>
#include <Common/Config/ConfigProcessor.h>
#include <Functions/UserDefined/UserDefinedExecutableFunctionDriverRegistry.h>
#include <Poco/Glob.h>
#include <Common/Config/ConfigReloader.h>
#include <Common/Config/AbstractConfigurationComparison.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/logger_useful.h>
#include <Common/RemoteHostFilter.h>
#include <Common/HTTPHeaderFilter.h>
#include <Interpreters/parseIdentifiersOrStringLiteralsWithSettings.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <Parsers/StorageID.h>
#include <Interpreters/SystemLog.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Analyzer/Utils.h>
#include <Interpreters/AsynchronousInsertQueue.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/JIT/CompiledExpressionCache.h>
#include <Storages/MergeTree/BackgroundJobsAssignee.h>
#include <Storages/MaterializedView/RefreshSet.h>
#include <Interpreters/Lemmatizers.h>
#include <Interpreters/ClusterDiscovery.h>
#include <Interpreters/TransactionManager.h>
#include <Interpreters/ZooKeeperConnectionLog.h>
#include <Interpreters/AggregatedZooKeeperLog.h>
#include <filesystem>
#include <Storages/StorageView.h>
#include <Parsers/ASTFunction.h>
#include <Interpreters/FunctionParameterValuesVisitor.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <base/defines.h>

#include <Processors/QueryPlan/Optimizations/RuntimeDataflowStatistics.h>
#include <Processors/QueryPlan/RuntimeFilterLookup.h>
#include <Processors/QueryPlan/Optimizations/Cascades/CascadesParams.h>
#include <Server/StatelessWorker/StatelessWorkersProviderRegistry.h>
#include <Server/StatelessWorker/StatelessWorkerAllocation.h>

namespace fs = std::filesystem;

namespace ProfileEvents
{
    extern const Event ContextLock;
    extern const Event ContextLockWaitMicroseconds;
    extern const Event LocalReadThrottlerBytes;
    extern const Event LocalReadThrottlerSleepMicroseconds;
    extern const Event LocalWriteThrottlerBytes;
    extern const Event LocalWriteThrottlerSleepMicroseconds;
    extern const Event RemoteReadThrottlerBytes;
    extern const Event RemoteReadThrottlerSleepMicroseconds;
    extern const Event RemoteWriteThrottlerBytes;
    extern const Event RemoteWriteThrottlerSleepMicroseconds;
    extern const Event BackupThrottlerBytes;
    extern const Event BackupThrottlerSleepMicroseconds;
    extern const Event MergesThrottlerBytes;
    extern const Event MergesThrottlerSleepMicroseconds;
    extern const Event MutationsThrottlerBytes;
    extern const Event MutationsThrottlerSleepMicroseconds;
    extern const Event DistrCacheReadThrottlerBytes;
    extern const Event DistrCacheReadThrottlerSleepMicroseconds;
    extern const Event DistrCacheWriteThrottlerBytes;
    extern const Event DistrCacheWriteThrottlerSleepMicroseconds;
    extern const Event QueryLocalReadThrottlerBytes;
    extern const Event QueryLocalReadThrottlerSleepMicroseconds;
    extern const Event QueryLocalWriteThrottlerBytes;
    extern const Event QueryLocalWriteThrottlerSleepMicroseconds;
    extern const Event QueryRemoteReadThrottlerBytes;
    extern const Event QueryRemoteReadThrottlerSleepMicroseconds;
    extern const Event QueryRemoteWriteThrottlerBytes;
    extern const Event QueryRemoteWriteThrottlerSleepMicroseconds;
    extern const Event QueryBackupThrottlerBytes;
    extern const Event QueryBackupThrottlerSleepMicroseconds;

    extern const Event MergeMutateBackgroundExecutorTaskExecuteStepMicroseconds;
    extern const Event MergeMutateBackgroundExecutorTaskCancelMicroseconds;
    extern const Event MergeMutateBackgroundExecutorTaskResetMicroseconds;
    extern const Event MergeMutateBackgroundExecutorWaitMicroseconds;

    extern const Event MoveBackgroundExecutorTaskExecuteStepMicroseconds;
    extern const Event MoveBackgroundExecutorTaskCancelMicroseconds;
    extern const Event MoveBackgroundExecutorTaskResetMicroseconds;
    extern const Event MoveBackgroundExecutorWaitMicroseconds;

    extern const Event FetchBackgroundExecutorTaskExecuteStepMicroseconds;
    extern const Event FetchBackgroundExecutorTaskCancelMicroseconds;
    extern const Event FetchBackgroundExecutorTaskResetMicroseconds;
    extern const Event FetchBackgroundExecutorWaitMicroseconds;

    extern const Event CommonBackgroundExecutorTaskExecuteStepMicroseconds;
    extern const Event CommonBackgroundExecutorTaskCancelMicroseconds;
    extern const Event CommonBackgroundExecutorTaskResetMicroseconds;
    extern const Event CommonBackgroundExecutorWaitMicroseconds;
}

namespace CurrentMetrics
{
    extern const Metric ContextLockWait;
    extern const Metric BackgroundMovePoolTask;
    extern const Metric BackgroundMovePoolSize;
    extern const Metric BackgroundSchedulePoolTask;
    extern const Metric BackgroundSchedulePoolSize;
    extern const Metric BackgroundBufferFlushSchedulePoolTask;
    extern const Metric BackgroundBufferFlushSchedulePoolSize;
    extern const Metric BackgroundDistributedSchedulePoolTask;
    extern const Metric BackgroundDistributedSchedulePoolSize;
    extern const Metric BackgroundMessageBrokerSchedulePoolTask;
    extern const Metric BackgroundMessageBrokerSchedulePoolSize;
    extern const Metric BackgroundMergesAndMutationsPoolTask;
    extern const Metric BackgroundMergesAndMutationsPoolSize;
    extern const Metric BackgroundFetchesPoolTask;
    extern const Metric BackgroundFetchesPoolSize;
    extern const Metric BackgroundCommonPoolTask;
    extern const Metric BackgroundCommonPoolSize;
    extern const Metric IcebergSchedulePoolTask;
    extern const Metric IcebergSchedulePoolSize;
    extern const Metric BackgroundQueryThreads;
    extern const Metric BackgroundQueryThreadsActive;
    extern const Metric BackgroundQueryThreadsScheduled;
    extern const Metric BackgroundStreamingSchedulePoolTask;
    extern const Metric BackgroundStreamingSchedulePoolSize;
    extern const Metric MarksLoaderThreads;
    extern const Metric MarksLoaderThreadsActive;
    extern const Metric MarksLoaderThreadsScheduled;
    extern const Metric IOPrefetchThreads;
    extern const Metric IOPrefetchThreadsActive;
    extern const Metric IOPrefetchThreadsScheduled;
    extern const Metric IOWriterThreads;
    extern const Metric IOWriterThreadsActive;
    extern const Metric TablesLoaderBackgroundThreads;
    extern const Metric TablesLoaderBackgroundThreadsActive;
    extern const Metric TablesLoaderBackgroundThreadsScheduled;
    extern const Metric TablesLoaderForegroundThreads;
    extern const Metric TablesLoaderForegroundThreadsActive;
    extern const Metric TablesLoaderForegroundThreadsScheduled;
    extern const Metric IOWriterThreadsScheduled;
    extern const Metric BuildVectorSimilarityIndexThreads;
    extern const Metric BuildVectorSimilarityIndexThreadsActive;
    extern const Metric BuildVectorSimilarityIndexThreadsScheduled;
    extern const Metric AttachedTable;
    extern const Metric AttachedReplicatedTable;
    extern const Metric AttachedView;
    extern const Metric AttachedDictionary;
    extern const Metric AttachedDatabase;
    extern const Metric PartsActive;
    extern const Metric NamedCollection;
    extern const Metric IcebergCatalogThreads;
    extern const Metric IcebergCatalogThreadsActive;
    extern const Metric IcebergCatalogThreadsScheduled;
    extern const Metric CacheDictionaryThreads;
    extern const Metric CacheDictionaryThreadsActive;
    extern const Metric CacheDictionaryThreadsScheduled;
    extern const Metric IndexMarkCacheBytes;
    extern const Metric IndexMarkCacheFiles;
    extern const Metric MarkCacheBytes;
    extern const Metric MarkCacheFiles;
    extern const Metric UniqueKeyIndexCacheBytes;
    extern const Metric UniqueKeyIndexCacheEntries;
    extern const Metric DeleteBitmapCacheBytes;
    extern const Metric DeleteBitmapCacheEntries;
    extern const Metric UniqueKeySSTReaderCacheBytes;
    extern const Metric UniqueKeySSTReaderCacheEntries;
    extern const Metric UncompressedCacheBytes;
    extern const Metric UncompressedCacheCells;
    extern const Metric ColumnsCacheBytes;
    extern const Metric ColumnsCacheEntries;
    extern const Metric IndexUncompressedCacheBytes;
    extern const Metric IndexUncompressedCacheCells;
    extern const Metric ZooKeeperSessionExpired;
    extern const Metric ZooKeeperConnectionLossStartedTimestampSeconds;
}


namespace DB
{

ContextPtr ContextData::global_context_instance;
namespace Setting
{
    extern const SettingsMap additional_table_filters;
    extern const SettingsUInt64 ai_function_max_input_tokens_per_query;
    extern const SettingsUInt64 ai_function_max_output_tokens_per_query;
    extern const SettingsUInt64 ai_function_max_api_calls_per_query;
    extern const SettingsBool ai_function_throw_on_quota_exceeded;
    extern const SettingsUInt64 allow_experimental_parallel_reading_from_replicas;
    extern const SettingsFloat ast_fuzzer_runs;
    extern const SettingsUInt64 automatic_parallel_replicas_mode;
    extern const SettingsMilliseconds async_insert_poll_timeout_ms;
    extern const SettingsBool azure_allow_parallel_part_upload;
    extern const SettingsString cluster_for_parallel_replicas;
    extern const SettingsBool enable_case_insensitive_syntax;
    extern const SettingsBool parallel_replicas_for_cluster_engines;
    extern const SettingsBool cloud_mode;
    extern const SettingsString default_format;
    extern const SettingsString distributed_plan_worker_cluster;
    extern const SettingsUInt64 distributed_plan_workers_num;
    extern const SettingsUInt64 distributed_plan_workers_provisioning_timeout_ms;
    extern const SettingsBoolAuto force_read_through_distributed_cache;
    extern const SettingsBoolAuto force_write_through_distributed_cache;
    extern const SettingsBool enable_filesystem_cache;
    extern const SettingsBool enable_filesystem_cache_log;
    extern const SettingsBool enable_filesystem_cache_on_write_operations;
    extern const SettingsBool enable_filesystem_read_prefetches_log;
    extern const SettingsBool enable_blob_storage_log;
    extern const SettingsBool enable_blob_storage_log_for_read_operations;
    extern const SettingsUInt64 filesystem_cache_boundary_alignment;
    extern const SettingsUInt64 filesystem_cache_reserve_space_wait_lock_timeout_milliseconds;
    extern const SettingsUInt64 filesystem_cache_wait_for_concurrent_download_timeout_milliseconds;
    extern const SettingsUInt64 filesystem_cache_segments_batch_size;
    extern const SettingsBool filesystem_cache_allow_background_download;
    extern const SettingsBool filesystem_cache_enable_background_download_for_metadata_files_in_packed_storage;
    extern const SettingsBool filesystem_cache_enable_background_download_during_fetch;
    extern const SettingsBool filesystem_cache_prefer_bigger_buffer_size;
    extern const SettingsBool filesystem_cache_verbose_logging;
    extern const SettingsBool force_primary_key;
    extern const SettingsBool http_make_head_request;
    extern const SettingsUInt64 http_max_fields;
    extern const SettingsUInt64 http_max_field_name_size;
    extern const SettingsUInt64 http_max_field_value_size;
    extern const SettingsUInt64 http_max_request_header_size;
    extern const SettingsSeconds http_headers_read_timeout;
    extern const SettingsUInt64 http_max_tries;
    extern const SettingsUInt64 http_max_uri_size;
    extern const SettingsSeconds http_receive_timeout;
    extern const SettingsUInt64 http_retry_initial_backoff_ms;
    extern const SettingsUInt64 http_retry_max_backoff_ms;
    extern const SettingsSeconds http_send_timeout;
    extern const SettingsBool http_skip_not_found_url_for_globs;
    extern const SettingsUInt64 hsts_max_age;
    extern const SettingsString local_filesystem_read_method;
    extern const SettingsBool local_filesystem_read_prefetch;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsUInt64 max_backup_bandwidth;
    extern const SettingsUInt64 max_local_read_bandwidth;
    extern const SettingsUInt64 max_local_write_bandwidth;
    extern const SettingsNonZeroUInt64 max_parallel_replicas;
    extern const SettingsNonZeroUInt64 max_read_buffer_size;
    extern const SettingsUInt64 max_read_buffer_size_local_fs;
    extern const SettingsUInt64 max_read_buffer_size_remote_fs;
    extern const SettingsUInt64 max_remote_read_network_bandwidth;
    extern const SettingsUInt64 max_remote_write_network_bandwidth;
    extern const SettingsUInt64 min_bytes_to_use_direct_io;
    extern const SettingsUInt64 min_bytes_to_use_mmap_io;
    extern const SettingsBool page_cache_inject_eviction;
    extern const SettingsParallelReplicasMode parallel_replicas_mode;
    extern const SettingsString parallel_replicas_custom_key;
    extern const SettingsUInt64 parallel_replicas_count;
    extern const SettingsBool parallel_replicas_plan_based;
    extern const SettingsBool parallel_replicas_prefer_local_replica;
    extern const SettingsUInt64 prefetch_buffer_size;
    extern const SettingsUInt64 query_plan_max_step_description_length;
    extern const SettingsBool read_from_filesystem_cache_if_exists_otherwise_bypass_cache;
    extern const SettingsBool read_from_filesystem_cache_if_exists_otherwise_cache_temporarily;
    extern const SettingsBool read_from_page_cache_if_exists_otherwise_bypass_cache;
    extern const SettingsUInt64 page_cache_block_size;
    extern const SettingsUInt64 page_cache_lookahead_blocks;
    extern const SettingsUInt64 page_cache_max_coalesced_bytes;
    extern const SettingsInt64 read_priority;
    extern const SettingsString remote_filesystem_read_method;
    extern const SettingsBool remote_filesystem_read_prefetch;
    extern const SettingsUInt64 remote_fs_read_max_backoff_ms;
    extern const SettingsUInt64 remote_fs_read_backoff_max_tries;
    extern const SettingsUInt64 remote_read_min_bytes_for_seek;
    extern const SettingsBool throw_on_error_from_cache_on_write_operations;
    extern const SettingsBool s3_allow_parallel_part_upload;
    extern const SettingsBool s3_allow_server_credentials_in_user_queries;
    extern const SettingsBool use_reader_executor;
    extern const SettingsBool reader_executor_use_long_connections;
    extern const SettingsUInt64 reader_executor_window_size;
    extern const SettingsUInt64 reader_executor_block_size;
    extern const SettingsUInt64 reader_executor_plan_look_ahead;
    extern const SettingsUInt64 reader_executor_min_bytes_for_seek;
    extern const SettingsUInt64 reader_executor_max_tail_for_drain;
    extern const SettingsBool use_page_cache_for_disks_without_file_cache;
    extern const SettingsBool use_page_cache_for_local_disks;
    extern const SettingsBool use_page_cache_for_object_storage;
    extern const SettingsBool use_page_cache_with_distributed_cache;
    extern const SettingsUInt64 use_structure_from_insertion_table_in_table_functions;
    extern const SettingsString workload;
    extern const SettingsBool use_concurrency_control;
    extern const SettingsDouble weight;
    extern const SettingsDouble weight_lowering_factor;
    extern const SettingsDouble weight_lowering_age_seconds;
    extern const SettingsDouble weight_lowering_cpu_seconds;
    extern const SettingsDouble weight_lowering_io_bytes;
    extern const SettingsInt64 workload_priority;
    extern const SettingsString compatibility;
    extern const SettingsBool allow_experimental_analyzer;
    extern const SettingsBool enable_hdfs_pread;
    extern const SettingsUInt64 max_reverse_dictionary_lookup_cache_size_bytes;
    extern const SettingsMilliseconds get_zookeeper_lock_acquire_timeout_ms;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsString merge_workload;
    extern const MergeTreeSettingsString mutation_workload;
}

namespace ServerSetting
{
    extern const ServerSettingsUInt64 max_remote_read_connections;
    extern const ServerSettingsUInt64 background_buffer_flush_schedule_pool_size;
    extern const ServerSettingsUInt64 background_common_pool_size;
    extern const ServerSettingsUInt64 background_distributed_schedule_pool_size;
    extern const ServerSettingsUInt64 background_fetches_pool_size;
    extern const ServerSettingsFloat background_merges_mutations_concurrency_ratio;
    extern const ServerSettingsString background_merges_mutations_scheduling_policy;
    extern const ServerSettingsUInt64 background_message_broker_schedule_pool_size;
    extern const ServerSettingsUInt64 iceberg_background_schedule_pool_size;
    extern const ServerSettingsUInt64 background_move_pool_size;
    extern const ServerSettingsUInt64 background_pool_size;
    extern const ServerSettingsUInt64 background_schedule_pool_size;
    extern const ServerSettingsUInt64 background_schedule_pool_initial_size;
    extern const ServerSettingsFloat background_schedule_pool_max_parallel_tasks_per_type_ratio;
    extern const ServerSettingsUInt64 background_streaming_schedule_pool_size;
    extern const ServerSettingsBool disable_insertion_and_mutation;
    extern const ServerSettingsBool display_secrets_in_show_and_select;
    extern const ServerSettingsUInt64 max_backup_bandwidth_for_server;
    extern const ServerSettingsUInt64 max_build_vector_similarity_index_thread_pool_size;
    extern const ServerSettingsUInt64 max_local_read_bandwidth_for_server;
    extern const ServerSettingsUInt64 max_local_write_bandwidth_for_server;
    extern const ServerSettingsUInt64 max_merges_bandwidth_for_server;
    extern const ServerSettingsUInt64 max_mutations_bandwidth_for_server;
    extern const ServerSettingsUInt64 max_remote_read_network_bandwidth_for_server;
    extern const ServerSettingsUInt64 max_remote_write_network_bandwidth_for_server;
    extern const ServerSettingsUInt64 max_replicated_fetches_network_bandwidth_for_server;
    extern const ServerSettingsUInt64 max_replicated_sends_network_bandwidth_for_server;
    extern const ServerSettingsUInt64 max_thread_pool_size;
    extern const ServerSettingsUInt64 max_distributed_cache_read_bandwidth_for_server;
    extern const ServerSettingsUInt64 max_distributed_cache_write_bandwidth_for_server;
    extern const ServerSettingsBool s3queue_disable_streaming;
    extern const ServerSettingsBool message_queue_disable_insertion;
    extern const ServerSettingsUInt64 stream_kafka_locks_refresh_polls;
    extern const ServerSettingsBool enable_read_through_distributed_cache;
    extern const ServerSettingsBool enable_write_through_distributed_cache;
    extern const ServerSettingsDistributedCachePoolBehaviourOnLimit distributed_cache_temporary_data_pool_behaviour_on_limit;
    extern const ServerSettingsUInt64 distributed_cache_temporary_data_max_connections_bypassing_pool;
    extern const ServerSettingsUInt64 tables_loader_background_pool_size;
    extern const ServerSettingsUInt64 tables_loader_foreground_pool_size;
    extern const ServerSettingsNonZeroUInt64 prefetch_threadpool_pool_size;
    extern const ServerSettingsUInt64 prefetch_threadpool_queue_size;
    extern const ServerSettingsUInt64 load_marks_threadpool_pool_size;
    extern const ServerSettingsUInt64 load_marks_threadpool_queue_size;
    extern const ServerSettingsNonZeroUInt64 threadpool_writer_pool_size;
    extern const ServerSettingsUInt64 threadpool_writer_queue_size;
    extern const ServerSettingsUInt64 iceberg_catalog_threadpool_pool_size;
    extern const ServerSettingsUInt64 iceberg_catalog_threadpool_queue_size;
    extern const ServerSettingsNonZeroUInt64 max_cache_dictionary_update_thread_pool_size;
    extern const ServerSettingsBool dictionaries_lazy_load;
    extern const ServerSettingsInt32 os_threads_nice_value_zookeeper_client_send_receive;
    extern const ServerSettingsBool enforce_keeper_component_tracking;
    extern const ServerSettingsUInt64 max_table_size_to_drop;
    extern const ServerSettingsUInt64 max_partition_size_to_drop;
    extern const ServerSettingsUInt64 max_part_num_to_warn;
    extern const ServerSettingsUInt64 max_table_num_to_throw;
    extern const ServerSettingsUInt64 max_view_num_to_throw;
    extern const ServerSettingsUInt64 max_dictionary_num_to_throw;
    extern const ServerSettingsUInt64 max_database_num_to_throw;
    extern const ServerSettingsUInt64 max_named_collection_num_to_throw;
    extern const ServerSettingsBool allow_experimental_webassembly_udf;
    extern const ServerSettingsString webassembly_udf_engine;
    extern const ServerSettingsBool allow_experimental_executable_udf_drivers;
}

namespace FailPoints
{
    extern const char context_zookeeper_connection_attempt_pause[];
    extern const char context_auxiliary_zookeeper_connection_attempt_pause[];
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int DATABASE_ACCESS_DENIED;
#if USE_GPU
    extern const int GPU_ERROR;
#endif
    extern const int UNKNOWN_DATABASE;
    extern const int UNKNOWN_TABLE;
    extern const int TABLE_ALREADY_EXISTS;
    extern const int THERE_IS_NO_SESSION;
    extern const int THERE_IS_NO_QUERY;
    extern const int NO_ELEMENTS_IN_CONFIG;
    extern const int TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT;
    extern const int LOGICAL_ERROR;
    extern const int INVALID_SETTING_VALUE;
    extern const int NOT_IMPLEMENTED;
    extern const int UNKNOWN_FUNCTION;
    extern const int SUPPORT_IS_DISABLED;
    extern const int ILLEGAL_COLUMN;
    extern const int NUMBER_OF_COLUMNS_DOESNT_MATCH;
    extern const int CLUSTER_DOESNT_EXIST;
    extern const int SET_NON_GRANTED_ROLE;
    extern const int UNKNOWN_DISK;
    extern const int UNKNOWN_READ_METHOD;
    extern const int TIMEOUT_EXCEEDED;
    extern const int INVALID_USAGE_OF_INPUT;
}

namespace
{
constexpr std::string_view COMPATIBILITY_SETTING_NAME = "compatibility";

/// The `MergeTree` settings `compatibility` gives, except those `constraints` refuse, as for `Settings`.
MergeTreeSettings mergeTreeSettingsFromCompatibility(const String & compatibility, const SettingsConstraints & constraints)
{
    MergeTreeSettings from_compatibility;
    from_compatibility.applyCompatibilitySetting(compatibility);
    if (!constraints.restrictsCompatibility())
        return from_compatibility;

    MergeTreeSettings result;
    for (const auto & change : from_compatibility.changes())
    {
        if (constraints.allowsValueFromCompatibility(settingFullName<MergeTreeSettings>(change.name), change.value))
            result.set(change.name, change.value);
    }
    return result;
}
}

/// Per-query deviations from the server-level distributed cache switches. The background and buffer
/// contexts are built once at startup, so a value coming from their profile would pin them for the
/// lifetime of the server - which is exactly what makes the switch unobservable for merges,
/// mutations and `Buffer` flushes. They are dropped there so the server setting always wins.
/// The global context is dropped at resolution time instead (`resolveReadThroughDistributedCache`):
/// it is already shared with running threads when profiles are applied, so a reset would race there.
[[clang::no_destroy]] static const std::vector<String> distributed_cache_force_setting_names
    = {"force_read_through_distributed_cache", "force_write_through_distributed_cache"};

#define SHUTDOWN(log, desc, ptr, method) do             \
{                                                       \
    if (ptr)                                            \
    {                                                   \
        LOG_DEBUG(log, "Shutting down " desc);          \
        (ptr)->method;                                  \
    }                                                   \
} while (false)                                         \

/// A connection attempt of one Keeper client, shared by every thread that finds the client missing or expired.
/// The thread that registered it (the connector) connects with no lock held and finishes it exactly once.
class ZooKeeperConnectionAttempt
{
public:
    /// `args_` is set for a first connection, which has no expired client to take the config from.
    explicit ZooKeeperConnectionAttempt(std::optional<zkutil::ZooKeeperArgs> args_) : args(std::move(args_)) {}

    bool isFirstConnection() const { return args.has_value(); }

    /// As ZooKeeper::configChanged, for a first connection.
    bool configChanged(const Poco::Util::AbstractConfiguration & config, const std::string & config_name) const
    {
        zkutil::ZooKeeperArgs new_args(config, config_name);
        new_args.send_receive_os_threads_nice_value = args->send_receive_os_threads_nice_value;
        new_args.enforce_component_tracking = args->enforce_component_tracking;
        return new_args != *args;
    }

    /// The connector discards its client or its error; the attempt stays registered until it finishes.
    void supersede() { superseded = true; }
    bool isSuperseded() const { return superseded; }

    void finish() { promise.set_value(); }

    /// Called in the connector's catch block. Throws the connector's own copy of the exception.
    [[noreturn]] void fail(std::exception_ptr error_)
    {
        error = std::move(error_);
        promise.set_value();
        rethrowError();
    }

    const std::shared_future<void> & getFuture() const { return future; }

    /// After the future is ready: throws a copy of the connector's exception if the attempt failed.
    void rethrowIfFailed() const
    {
        if (error)
            rethrowError();
    }

private:
    /// `error` is never thrown itself: catch blocks modify the exceptions they catch, so every thread gets a copy.
    /// `copyMutableException` would copy a `Coordination::Exception` as a `DB::Exception`, without its code.
    [[noreturn]] void rethrowError() const
    {
        try
        {
            std::rethrow_exception(error);
        }
        catch (const Coordination::Exception & e)
        {
            throw Coordination::Exception(e);
        }
        catch (...)
        {
            std::rethrow_exception(copyMutableException(std::current_exception()));
        }
    }

    const std::optional<zkutil::ZooKeeperArgs> args;
    std::promise<void> promise;
    std::shared_future<void> future = promise.get_future().share();
    bool superseded = false; /// Protected by the client mutex.
    /// Written by the connector before `promise` is satisfied, only read after.
    std::exception_ptr error;
};

/** Set of known objects (environment), that could be used in query.
  * Shared (global) part. Order of members (especially, order of destruction) is very important.
  */
struct ContextSharedPart : boost::noncopyable
{
    LoggerPtr log = getLogger("Context");

    /// For access of most of shared objects.
    mutable ContextSharedMutex mutex;
    /// Separate mutex for access of dictionaries. Separate mutex to avoid locks when server doing request to itself.
    mutable std::mutex embedded_dictionaries_mutex;
    mutable std::mutex external_dictionaries_mutex;
    mutable std::mutex external_user_defined_executable_functions_mutex;
    /// Separate mutex for storage policies. During server startup we may
    /// initialize some important storages (system logs with MergeTree engine)
    /// under context lock.
    mutable std::mutex storage_policies_mutex;
    /// Protects the ZooKeeper client and its connection attempt. Not held while connecting, except by config reload.
    mutable std::timed_mutex zookeeper_mutex;

    mutable zkutil::ZooKeeperPtr zookeeper;                 /// Client for ZooKeeper. Protected by zookeeper_mutex.
    ConfigurationPtr zookeeper_config;                      /// Stores zookeeper configs. Protected by zookeeper_mutex.
    mutable std::shared_ptr<ZooKeeperConnectionAttempt> zookeeper_connection_attempt; /// Protected by zookeeper_mutex.
    bool zookeeper_server_started = false;                  /// Set by setServerCompletelyStarted. Protected by zookeeper_mutex.
    bool zookeeper_shut_down = false;                       /// Set by shutdown: no new connection attempts. Protected by zookeeper_mutex.

    ConfigurationPtr sensitive_data_masker_config;

    mutable std::timed_mutex auxiliary_zookeepers_mutex;
    mutable std::map<String, zkutil::ZooKeeperPtr> auxiliary_zookeepers; /// Map for auxiliary ZooKeeper clients. Protected by auxiliary_zookeepers_mutex.
    ConfigurationPtr auxiliary_zookeepers_config;                        /// Stores auxiliary zookeepers configs. Protected by auxiliary_zookeepers_mutex.
    mutable std::map<String, std::shared_ptr<ZooKeeperConnectionAttempt>> auxiliary_zookeeper_connection_attempts; /// Protected by auxiliary_zookeepers_mutex.
    bool auxiliary_zookeepers_server_started = false;       /// Set by setServerCompletelyStarted. Protected by auxiliary_zookeepers_mutex.
    bool auxiliary_zookeepers_shut_down = false;            /// Set by shutdown. Protected by auxiliary_zookeepers_mutex.

    /// No lock required for interserver_io_host, interserver_io_port, interserver_scheme modified only during initialization
    String interserver_io_host;                             /// The host name by which this server is available for other servers.
    UInt16 interserver_io_port = 0;                         /// and port.
    String interserver_scheme;                              /// http or https
    MultiVersion<InterserverCredentials> interserver_io_credentials;

    String path TSA_GUARDED_BY(mutex);                       /// Path to the data directory, with a slash at the end.
    String flags_path TSA_GUARDED_BY(mutex);                 /// Path to the directory with some control flags for server maintenance.
    String user_files_path TSA_GUARDED_BY(mutex);            /// Path to the directory with user provided files, usable by 'file' table function.
    String user_scripts_path TSA_GUARDED_BY(mutex);          /// Path to the directory with user provided scripts.
    String dynamic_user_defined_executable_functions_path TSA_GUARDED_BY(mutex); /// Path to the directory for executable UDF configs created by drivers.
    String filesystem_caches_path TSA_GUARDED_BY(mutex);     /// Path to the directory with filesystem caches.
    String filesystem_cache_user TSA_GUARDED_BY(mutex);
    ConfigurationPtr config TSA_GUARDED_BY(mutex);           /// Global configuration settings.
    String tmp_path TSA_GUARDED_BY(mutex);                   /// Path to the temporary files that occur when processing the request.

    /// The default disk storing metadata files for databases: database metadata files and table metadata files.
    /// For DBs which have `disk` setting in the create query, the table metadata files of these DBs are stored on that disk.
    /// However, the DB metadata files are still stored on this `default_db_disk`. So the instance can load its DBs during starting up.
    std::shared_ptr<IDisk> default_db_disk TSA_GUARDED_BY(mutex);

    /// All temporary files that occur when processing the requests accounted here.
    /// Child scopes for more fine-grained accounting are created per user/query/etc.
    /// Initialized once during server startup.
    TemporaryDataOnDiskScopePtr root_temp_data_on_disk TSA_GUARDED_BY(mutex);
    /// The total size of the temporary storage, when its backend tells it.
    std::optional<UInt64> temporary_storage_total_size TSA_GUARDED_BY(mutex);
    /// The temporary-data scope under which every part write creates the scope of its serialization spills; its limit is
    /// the server's limit of all those spills together. A child of `root_temp_data_on_disk`.
    TemporaryDataOnDiskScopePtr serialization_spills_parent_scope TSA_GUARDED_BY(mutex);
    /// TODO: remove, use only root_temp_data_on_disk
    VolumePtr temporary_volume_legacy;

    mutable OnceFlag async_loader_initialized;
    mutable std::unique_ptr<AsyncLoader> async_loader; /// Thread pool for asynchronous initialization of arbitrary DAG of `LoadJob`s (used for tables loading)

    mutable OnceFlag long_connection_limit_initialized;
    mutable std::shared_ptr<LongConnectionLimit> long_connection_limit; /// Bounds source connections held open by ReaderExecutor for sequential-read reuse

    mutable std::unique_ptr<EmbeddedDictionaries> embedded_dictionaries TSA_GUARDED_BY(embedded_dictionaries_mutex);    /// Metrica's dictionaries. Have lazy initialization.
    mutable std::unique_ptr<ExternalDictionariesLoader> external_dictionaries_loader TSA_GUARDED_BY(external_dictionaries_mutex);

    ExternalLoaderXMLConfigRepository * external_dictionaries_config_repository TSA_GUARDED_BY(external_dictionaries_mutex) = nullptr;
    scope_guard dictionaries_xmls TSA_GUARDED_BY(external_dictionaries_mutex);

    mutable std::unique_ptr<ExternalUserDefinedExecutableFunctionsLoader> external_user_defined_executable_functions_loader TSA_GUARDED_BY(external_user_defined_executable_functions_mutex);
    ExternalLoaderXMLConfigRepository * user_defined_executable_functions_config_repository TSA_GUARDED_BY(external_user_defined_executable_functions_mutex) = nullptr;
    scope_guard user_defined_executable_functions_xmls TSA_GUARDED_BY(external_user_defined_executable_functions_mutex);
    ExternalLoaderXMLConfigRepository * dynamic_user_defined_executable_functions_config_repository TSA_GUARDED_BY(external_user_defined_executable_functions_mutex) = nullptr;
    scope_guard dynamic_user_defined_executable_functions_xmls TSA_GUARDED_BY(external_user_defined_executable_functions_mutex);

    mutable OnceFlag user_defined_sql_objects_storage_initialized;
    mutable std::unique_ptr<IUserDefinedSQLObjectsStorage> user_defined_sql_objects_storage;

    mutable OnceFlag workload_entity_storage_initialized;
    mutable std::shared_ptr<IWorkloadEntityStorage> workload_entity_storage;

    mutable std::unique_ptr<WasmModuleManager> wasm_module_manager;

#if USE_NLP
    mutable OnceFlag lemmatizers_initialized;
    mutable std::optional<Lemmatizers> lemmatizers;
#endif

    mutable OnceFlag backups_worker_initialized;
    std::optional<BackupsWorker> backups_worker;

    mutable OnceFlag background_query_pool_initialized;
    mutable std::unique_ptr<ThreadPool> background_query_pool;

    /// No lock required for default_profile_name, system_profile_name, buffer_profile_name modified only during initialization
    String default_profile_name;                                /// Default profile name used for default values.
    String system_profile_name;                                 /// Profile used by system processes
    std::optional<String> background_profile_name;              /// Profile named by the `background_profile` server setting, if it is set
    String buffer_profile_name;                                 /// Profile used by Buffer engine for flushing to the underlying
    String merge_workload TSA_GUARDED_BY(mutex);                /// Workload setting value that is used by all merges
    String mutation_workload TSA_GUARDED_BY(mutex);             /// Workload setting value that is used by all mutations
    String license_file TSA_GUARDED_BY(mutex);                  /// BYOC license text, deliberately not exposed to SQL
    bool show_license_expiration_warnings TSA_GUARDED_BY(mutex) = true; /// Whether to show the license expiration warning in system.warnings
    bool throw_on_unknown_workload TSA_GUARDED_BY(mutex) = false;
    UInt64 cpu_slot_quantum_ns TSA_GUARDED_BY(mutex) = 10'000'000;
    UInt64 cpu_slot_preemption_timeout_ms TSA_GUARDED_BY(mutex) = 1000;
    bool cpu_slot_parking TSA_GUARDED_BY(mutex) = true;
    UInt64 concurrent_threads_soft_limit_num TSA_GUARDED_BY(mutex) = 0;
    UInt64 concurrent_threads_soft_limit_ratio_to_cores TSA_GUARDED_BY(mutex) = 0;
    String concurrent_threads_scheduler TSA_GUARDED_BY(mutex);
    bool concurrent_threads_lazy_allocation TSA_GUARDED_BY(mutex) = true;
    std::unique_ptr<AccessControl> access_control TSA_GUARDED_BY(mutex);
    /// The context that background operations copy. A change of settings profiles replaces it, it is never modified.
    mutable std::mutex background_context_mutex;
    ContextMutablePtr background_context TSA_GUARDED_BY(background_context_mutex);
    bool background_context_rebuild_pending TSA_GUARDED_BY(background_context_mutex) = false;
    /// The global context as of startup: fields set on it later (e.g. the current database) stay out of background contexts.
    ContextPtr background_context_base;
    scope_guard background_profile_subscription;
    mutable OnceFlag resource_manager_initialized;
    mutable ResourceManagerPtr resource_manager;
    mutable UncompressedCachePtr uncompressed_cache TSA_GUARDED_BY(mutex);            /// The cache of decompressed blocks.
    mutable MarkCachePtr mark_cache TSA_GUARDED_BY(mutex);                            /// Cache of marks in compressed files.
    mutable UniqueKeyIndexCachePtr unique_key_index_cache TSA_GUARDED_BY(mutex);               /// RocksDB-compatible block cache over CacheBase for the UNIQUE KEY index (nullptr when RocksDB unavailable or disabled).
    mutable DeleteBitmapCachePtr delete_bitmap_cache TSA_GUARDED_BY(mutex);           /// UNIQUE KEY per-part delete-bitmap cache.
    mutable UniqueKeySSTReaderCachePtr unique_key_sst_reader_cache TSA_GUARDED_BY(mutex);     /// Cache of opened UNIQUE KEY SST readers (nullptr when RocksDB unavailable or disabled).
    mutable PrimaryIndexCachePtr primary_index_cache TSA_GUARDED_BY(mutex);
    mutable StatisticsCachePtr statistics_cache TSA_GUARDED_BY(mutex);              /// Cache of column statistics of data parts.
    mutable SystemAllocatedMemoryHolderPtr untracked_memory_holder TSA_GUARDED_BY(mutex);
    mutable OnceFlag load_marks_threadpool_initialized;
    mutable std::unique_ptr<ThreadPool> load_marks_threadpool;  /// Threadpool for loading marks cache.
    mutable OnceFlag prefetch_threadpool_initialized;
    mutable std::unique_ptr<ThreadPool> prefetch_threadpool;    /// Threadpool for loading marks cache.
    mutable std::unique_ptr<ThreadPool> iceberg_catalog_threadpool;
    mutable OnceFlag iceberg_catalog_threadpool_initialized;
    mutable OnceFlag build_vector_similarity_index_threadpool_initialized;
    mutable std::unique_ptr<ThreadPool> build_vector_similarity_index_threadpool; /// Threadpool for vector-similarity index creation.
    mutable OnceFlag cache_dictionary_update_threadpool_initialized;
    mutable std::unique_ptr<ThreadPool> cache_dictionary_update_threadpool; /// Threadpool for the updates of all cache dictionaries.
    mutable ColumnsCachePtr columns_cache TSA_GUARDED_BY(mutex);                      /// Cache of deserialized columns for MergeTree tables.
    mutable UncompressedCachePtr index_uncompressed_cache TSA_GUARDED_BY(mutex);      /// The cache of decompressed blocks for MergeTree indices.
    mutable bool index_uncompressed_cache_enabled TSA_GUARDED_BY(mutex) = false;      /// Whether index_uncompressed_cache should be used.
    mutable VectorSimilarityIndexCachePtr vector_similarity_index_cache TSA_GUARDED_BY(mutex);         /// Cache of deserialized secondary index granules.
    mutable TextIndexTokensCachePtr text_index_tokens_cache TSA_GUARDED_BY(mutex);  /// Cache of deserialized text index tokens.
    mutable TextIndexHeaderCachePtr text_index_header_cache TSA_GUARDED_BY(mutex);  /// Cache of deserialized text index headers.
    mutable TextIndexPostingsCachePtr text_index_postings_cache TSA_GUARDED_BY(mutex);  /// Cache of deserialized text index posting lists.
    mutable QueryConditionCachePtr query_condition_cache TSA_GUARDED_BY(mutex);       /// Cache of matching marks for predicates
    mutable AICallResultCachePtr ai_call_result_cache TSA_GUARDED_BY(mutex);  /// Cache of AI provider responses
    mutable EncryptionHeaderCachePtr encryption_header_cache TSA_GUARDED_BY(mutex);   /// Cache of raw encryption-header bytes by file path
    mutable QueryResultCachePtr query_result_cache TSA_GUARDED_BY(mutex);             /// Cache of query results.
    mutable MarkCachePtr index_mark_cache TSA_GUARDED_BY(mutex);                      /// Cache of marks in compressed files of MergeTree indices.
    mutable MMappedFileCachePtr mmap_cache TSA_GUARDED_BY(mutex);                     /// Cache of mmapped files to avoid frequent open/map/unmap/close and to reuse from several threads.
#if USE_AVRO
    mutable IcebergMetadataFilesCachePtr iceberg_metadata_files_cache TSA_GUARDED_BY(mutex);   /// Cache of deserialized iceberg metadata files.
    mutable PaimonMetadataFilesCachePtr paimon_metadata_files_cache TSA_GUARDED_BY(mutex);     /// Cache of deserialized paimon metadata files.
#endif
#if USE_PARQUET
    mutable ParquetMetadataCachePtr parquet_metadata_cache TSA_GUARDED_BY(mutex);   /// Cache of deserialized parquet metadata files.
#endif
#if USE_VORTEX
    mutable Vortex::VortexMetadataCachePtr vortex_metadata_cache TSA_GUARDED_BY(mutex);   /// Cache of parsed footers of Vortex files.
#endif
    AsynchronousMetrics * asynchronous_metrics TSA_GUARDED_BY(mutex) = nullptr;       /// Points to asynchronous metrics
    mutable PageCachePtr page_cache TSA_GUARDED_BY(mutex);                            /// Userspace page cache.
#if USE_GPU
    std::unique_ptr<GPU::GPUDevice> gpu;    /// Set at the start of the server, before any query, so read without the mutex.
#endif
    ProcessList process_list;                                   /// Executing queries at the moment.
    SessionTracker session_tracker;
    GlobalOvercommitTracker global_overcommit_tracker;
    MergeList merge_list;                                       /// The list of executable merge (for (Replicated)?MergeTree)
    MovesList moves_list;                                       /// The list of executing moves (for (Replicated)?MergeTree)
    ReplicatedFetchList replicated_fetch_list;
    RefreshSet refresh_set;                                 /// The list of active refreshes (for MaterializedView)
    ConfigurationPtr users_config TSA_GUARDED_BY(mutex);                              /// Config with the users, profiles and quotas sections.
    InterserverIOHandler interserver_io_handler;                /// Handler for interserver communication.

    /// Guards the six schedule pool members below. Not `mutex`: a getter can be reached from a
    /// chain already holding `mutex` exclusively, and neither mutex is recursive. Each pool is
    /// created outside the lock (that spawns threads and can throw) and published under it.
    mutable SharedMutex schedule_pools_mutex;
    OnceFlag buffer_flush_schedule_pool_initialized;
    mutable BackgroundSchedulePoolPtr buffer_flush_schedule_pool TSA_GUARDED_BY(schedule_pools_mutex); /// A thread pool that can do background flush for Buffer tables.
    OnceFlag schedule_pool_initialized;
    mutable BackgroundSchedulePoolPtr schedule_pool TSA_GUARDED_BY(schedule_pools_mutex);    /// A thread pool that can run different jobs in background (used in replicated tables)
    OnceFlag distributed_schedule_pool_initialized;
    mutable BackgroundSchedulePoolPtr distributed_schedule_pool TSA_GUARDED_BY(schedule_pools_mutex); /// A thread pool that can run different jobs in background (used for distributed sends)
    OnceFlag message_broker_schedule_pool_initialized;
    mutable BackgroundSchedulePoolPtr message_broker_schedule_pool TSA_GUARDED_BY(schedule_pools_mutex); /// A thread pool that can run different jobs in background (used for message brokers, like RabbitMQ and Kafka)
    OnceFlag iceberg_schedule_pool_initialized;
    mutable BackgroundSchedulePoolPtr iceberg_schedule_pool TSA_GUARDED_BY(schedule_pools_mutex); /// A thread pool that runs background metadata refresh for all active Iceberg tables
    OnceFlag streaming_schedule_pool_initialized;
    mutable BackgroundSchedulePoolPtr streaming_schedule_pool TSA_GUARDED_BY(schedule_pools_mutex); /// A thread pool that runs streaming background jobs

#if defined(OS_LINUX) || defined(OS_DARWIN)
    OnceFlag directory_watch_reactor_initialized;
    mutable std::mutex directory_watch_reactor_mutex;
    /// The thread that watches the directories of all `FileLog` tables
    mutable std::shared_ptr<DirectoryWatchReactor> directory_watch_reactor TSA_GUARDED_BY(directory_watch_reactor_mutex);
#endif

    mutable OnceFlag readers_initialized;
    mutable std::unique_ptr<IAsynchronousReader> asynchronous_remote_fs_reader;
    mutable std::unique_ptr<IAsynchronousReader> asynchronous_local_fs_reader;
    mutable std::unique_ptr<IAsynchronousReader> synchronous_local_fs_reader;

    mutable OnceFlag threadpool_writer_initialized;
    mutable std::unique_ptr<ThreadPool> threadpool_writer;

#if USE_LIBURING
    mutable OnceFlag io_uring_reader_initialized;
    mutable std::unique_ptr<IOUringReader> io_uring_reader;
#endif

    mutable ThrottlerPtr replicated_fetches_throttler;      /// A server-wide throttler for replicated fetches
    mutable ThrottlerPtr replicated_sends_throttler;        /// A server-wide throttler for replicated sends

    mutable ThrottlerPtr remote_read_throttler;             /// A server-wide throttler for remote IO reads
    mutable ThrottlerPtr remote_write_throttler;            /// A server-wide throttler for remote IO writes

    mutable ThrottlerPtr local_read_throttler;              /// A server-wide throttler for local IO reads
    mutable ThrottlerPtr local_write_throttler;             /// A server-wide throttler for local IO writes

    mutable ThrottlerPtr backups_server_throttler;          /// A server-wide throttler for BACKUPs

    mutable ThrottlerPtr mutations_throttler;               /// A server-wide throttler for mutations
    mutable ThrottlerPtr merges_throttler;                  /// A server-wide throttler for merges

    mutable ThrottlerPtr distributed_cache_read_throttler;  /// A server-wide throttler for distributed cache read
    mutable ThrottlerPtr distributed_cache_write_throttler; /// A server-wide throttler for distributed cache write

    /// The remote throttler passed as the parent of the distributed cache throttler above.
    /// Recorded because a Throttler exposes no way to read its parent back, and `setParent` is not
    /// thread safe, so a published throttler concurrent queries may be using cannot be re-parented.
    mutable ThrottlerPtr distributed_cache_read_throttler_parent;
    mutable ThrottlerPtr distributed_cache_write_throttler_parent;

    MultiVersion<Macros> macros;                            /// Substitutions extracted from config.
    std::unique_ptr<DDLWorker> ddl_worker TSA_GUARDED_BY(mutex); /// Process ddl commands from zk.
    LoadTaskPtr ddl_worker_startup_task;                         /// To postpone `ddl_worker->startup()` after all tables startup
    /// Rules for selecting the compression settings, depending on the size of the part.
    mutable OnceFlag compression_codec_selector_initialized;
    mutable std::unique_ptr<CompressionCodecSelector> compression_codec_selector;
    /// Storage disk chooser for MergeTree engines
    mutable std::shared_ptr<const DiskSelector> merge_tree_disk_selector TSA_GUARDED_BY(storage_policies_mutex);
    /// Storage policy chooser for MergeTree engines
    mutable std::shared_ptr<const StoragePolicySelector> merge_tree_storage_policy_selector TSA_GUARDED_BY(storage_policies_mutex);
    /// Disks defined inline with `disk(...)` in a table or database definition. The registrations
    /// are owned by the tables and databases that use the disk, and the disk is unregistered when the
    /// last of them is gone. Locked after `storage_policies_mutex`.
    mutable CustomDiskRegistry custom_disk_registry;

    ServerSettings server_settings;

    std::optional<MergeTreeSettings> merge_tree_settings TSA_GUARDED_BY(mutex);   /// Settings of MergeTree* engines.
    std::optional<MergeTreeSettings> replicated_merge_tree_settings TSA_GUARDED_BY(mutex);   /// Settings of ReplicatedMergeTree* engines.
    std::optional<DatabaseReplicatedSettings> database_replicated_settings TSA_GUARDED_BY(mutex); /// Settings of DatabaseReplicated engine.
    std::optional<DistributedSettings> distributed_settings TSA_GUARDED_BY(mutex);
    std::atomic_size_t max_table_size_to_drop = 50000000000lu; /// Protects MergeTree tables from accidental DROP (50GB by default)
    std::atomic_size_t max_partition_size_to_drop = 50000000000lu; /// Protects MergeTree partitions from accidental DROP (50GB by default)
    /// No lock required for format_schema_path modified only during initialization
    std::atomic_size_t max_part_num_to_warn = 100000lu;
#define DEFINE_ENTITY_LIMIT_WARNING_FIELD(ename, EName, warn_default, warn_setting, warn_setting_name) \
    std::atomic_size_t max_##ename##_num_to_warn = warn_default;
    APPLY_FOR_CONTEXT_LIMITED_ENTITIES_WITH_WARNING(DEFINE_ENTITY_LIMIT_WARNING_FIELD)
#undef DEFINE_ENTITY_LIMIT_WARNING_FIELD
#define DEFINE_ENTITY_LIMIT_THROW_FIELD(ename, EName, throw_default, throw_setting, throw_setting_name) \
    std::atomic_size_t max_##ename##_num_to_throw = throw_default;
    APPLY_FOR_CONTEXT_LIMITED_ENTITIES_WITH_THROW(DEFINE_ENTITY_LIMIT_THROW_FIELD)
#undef DEFINE_ENTITY_LIMIT_THROW_FIELD
    // these variables are used in inserting warning message into system.warning table based on asynchronous metrics
    size_t max_pending_mutations_to_warn = 500lu;
    size_t max_pending_mutations_execution_time_to_warn = 86400lu;
    /// Only for system.server_settings, actually value stored in reloader itself
    std::atomic_size_t config_reload_interval_ms = ConfigReloader::DEFAULT_RELOAD_INTERVAL.count();

    double min_os_cpu_wait_time_ratio_to_drop_connection = 15.0;
    double max_os_cpu_wait_time_ratio_to_drop_connection = 30.0;

    String format_schema_path;                              /// Path to a directory that contains schema files used by input formats.
    String google_protos_path; /// Path to a directory that contains the proto files for the well-known Protobuf types.
    mutable OnceFlag action_locks_manager_initialized;
    ActionLocksManagerPtr action_locks_manager;             /// Set of storages' action lockers
    OnceFlag system_logs_initialized;
    std::unique_ptr<SystemLogs> system_logs TSA_GUARDED_BY(mutex);                /// Used to log queries and operations on parts

    mutable std::mutex dashboard_mutex;
    std::optional<Context::Dashboards> dashboards;

    mutable SharedMutex users_to_ignore_early_memory_limit_check_mutex;
    std::string users_to_ignore_early_memory_limit_check_source TSA_GUARDED_BY(users_to_ignore_early_memory_limit_check_mutex);
    std::shared_ptr<std::unordered_set<std::string>> users_to_ignore_early_memory_limit_check TSA_GUARDED_BY(users_to_ignore_early_memory_limit_check_mutex);

    std::optional<S3SettingsByEndpoint> storage_s3_settings TSA_GUARDED_BY(mutex);   /// Settings of S3 storage
    std::optional<AzureSettingsByEndpoint> storage_azure_settings TSA_GUARDED_BY(mutex);   /// Settings of AzureBlobStorage
    std::unordered_map<Context::WarningType, PreformattedMessage> warnings TSA_GUARDED_BY(mutex); /// Store warning messages about server.

    /// Obsolete query-level settings that queries or settings profiles changed since the server start.
    /// A separate mutex, because they are reported while the mutex of a (non-global) context is held.
    mutable std::mutex used_obsolete_settings_mutex;
    std::set<String, std::less<>> used_obsolete_settings TSA_GUARDED_BY(used_obsolete_settings_mutex);

    /// Background executors for *MergeTree tables
    /// Has background executors for MergeTree tables been initialized?
    mutable ContextSharedMutex background_executors_mutex;
    bool are_background_executors_initialized TSA_GUARDED_BY(background_executors_mutex) = false;
    MergeMutateBackgroundExecutorPtr merge_mutate_executor TSA_GUARDED_BY(background_executors_mutex);
    OrdinaryBackgroundExecutorPtr moves_executor TSA_GUARDED_BY(background_executors_mutex);
    OrdinaryBackgroundExecutorPtr fetch_executor TSA_GUARDED_BY(background_executors_mutex);
    OrdinaryBackgroundExecutorPtr common_executor TSA_GUARDED_BY(background_executors_mutex);

    /// Set to true when the low-memory auto-tuning heuristic lowered background_pool_size
    /// at server startup. Used by MergeTreeSettings::sanityCheck to allow default thresholds
    /// (e.g. number_of_free_entries_in_pool_to_execute_mutation) to stay above the lowered
    /// max_tasks_count without failing table creation.
    bool background_pool_auto_lowered TSA_GUARDED_BY(mutex) = false;

    RemoteHostFilter remote_host_filter;                    /// Allowed URL from config.xml
    HTTPHeaderFilter http_header_filter;                    /// Forbidden HTTP headers from config.xml

    std::optional<TraceCollector> trace_collector;          /// Thread collecting traces from threads executing queries
    /// Presence flag read concurrently by worker threads (ThreadStatus::initGlobalProfiler)
    /// while shutdown() destroys trace_collector, so it must be atomic rather than optional::has_value().
    std::atomic<bool> has_trace_collector = false;

    /// Clusters for distributed tables
    /// Initialized on demand (on distributed storages initialization) since Settings should be initialized
    mutable std::mutex clusters_mutex;                       /// Guards clusters, clusters_config and cluster_discovery
    std::shared_ptr<Clusters> clusters TSA_GUARDED_BY(clusters_mutex);
    ConfigurationPtr clusters_config TSA_GUARDED_BY(clusters_mutex);                        /// Stores updated configs
    std::unique_ptr<ClusterDiscovery> cluster_discovery TSA_GUARDED_BY(clusters_mutex);
    size_t clusters_version TSA_GUARDED_BY(clusters_mutex) = 0;

    /// No lock required for async_insert_queue modified only during initialization
    std::shared_ptr<AsynchronousInsertQueue> async_insert_queue;

    std::atomic_bool is_distributed_cache_server = false;
    std::atomic<UInt16> streaming_exchange_listener_port = 0;
    std::atomic_bool auth_use_forwarded_address = false;
    MultiVersion<Context::ServerConnectionConfig> server_connection_config{std::make_unique<const Context::ServerConnectionConfig>()};

    /// Server listener port registry. Reads come from concurrent SQL contexts
    /// (the `getServerPort` SQL function); writes happen during server startup
    /// and at runtime via `SYSTEM START LISTEN` in `clickhouse-local`.
    mutable std::mutex server_ports_mutex;
    std::map<String, UInt16> server_ports TSA_GUARDED_BY(server_ports_mutex);

    std::atomic<bool> shutdown_called = false;

    Stopwatch uptime_watch TSA_GUARDED_BY(mutex);

    /// No lock required for application_type modified only during initialization
    Context::ApplicationType application_type = Context::ApplicationType::SERVER;

    std::mutex config_reload_callback_mutex;
    Context::ConfigReloadCallback config_reload_callback TSA_GUARDED_BY(config_reload_callback_mutex);

    /// No lock required for start_servers_callback, stop_servers_callback,
    /// stop_introspection_servers_callback modified only during initialization
    Context::StartStopServersCallback start_servers_callback;
    Context::StartStopServersCallback stop_servers_callback;
    Context::StopIntrospectionServersCallback stop_introspection_servers_callback;

    bool is_server_completely_started TSA_GUARDED_BY(mutex) = false;

#if USE_NURAFT
    mutable std::shared_ptr<KeeperDispatcher> keeper_dispatcher;
#endif

    mutable std::mutex distributed_query_temporary_files_storage_mutex;
    mutable ObjectStoragePtr distributed_query_temporary_files_storage TSA_GUARDED_BY(distributed_query_temporary_files_storage_mutex);

    mutable std::mutex stateless_worker_provider_mutex;
    mutable StatelessWorkersProviderRegistryPtr stateless_workers_registry TSA_GUARDED_BY(stateless_worker_provider_mutex);

    ContextSharedPart()
        : access_control(std::make_unique<AccessControl>()), global_overcommit_tracker(&process_list), macros(std::make_unique<Macros>())
    {
        /// TODO: make it singleton (?)
        static std::atomic<size_t> num_calls{0};
        if (++num_calls > 1)
        {
            std::cerr << "Attempting to create multiple ContextShared instances. Stack trace:\n" << StackTrace().toString();
            std::cerr.flush();
            std::terminate();
        }
    }

    ~ContextSharedPart()
    {
        /// Shutdown must be called first to stop all background tasks (like loadOutdatedDataParts)
        /// that may be using the thread pool readers. Otherwise there is a data race between
        /// background tasks calling getThreadPoolReader() and the destructor resetting the readers.
        /// See https://github.com/ClickHouse/ClickHouse/issues/62143
        try
        {
            shutdown();
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }

#if USE_NURAFT
        if (keeper_dispatcher)
        {
            try
            {
                keeper_dispatcher->shutdown(false);
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
            }
        }
#endif

        /// Wait for thread pool for background reads and writes,
        /// since it may use per-user MemoryTracker which will be destroyed here.
        if (asynchronous_remote_fs_reader)
        {
            try
            {
                LOG_DEBUG(log, "Destructing remote fs threadpool reader");
                asynchronous_remote_fs_reader->wait();
                asynchronous_remote_fs_reader.reset();
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
            }
        }

        if (asynchronous_local_fs_reader)
        {
            try
            {
                LOG_DEBUG(log, "Destructing local fs threadpool reader");
                asynchronous_local_fs_reader->wait();
                asynchronous_local_fs_reader.reset();
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
            }
        }

        if (synchronous_local_fs_reader)
        {
            try
            {
                LOG_DEBUG(log, "Destructing local fs threadpool reader");
                synchronous_local_fs_reader->wait();
                synchronous_local_fs_reader.reset();
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
            }
        }

        if (threadpool_writer)
        {
            try
            {
                LOG_DEBUG(log, "Destructing threadpool writer");
                threadpool_writer->wait();
                threadpool_writer.reset();
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
            }
        }

        if (load_marks_threadpool)
        {
            try
            {
                LOG_DEBUG(log, "Destructing marks loader");
                load_marks_threadpool->wait();
                load_marks_threadpool.reset();
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
            }
        }

        if (prefetch_threadpool)
        {
            try
            {
                LOG_DEBUG(log, "Destructing prefetch threadpool");
                prefetch_threadpool->wait();
                prefetch_threadpool.reset();
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
            }
        }

        /// A cancelled query does not wait for its AI requests. Their memory is tracked under the user trackers in
        /// `process_list`, which is destroyed after this destructor body.
        getAIRequestThreadPool().shutdown();
    }

    void setConfig(const ConfigurationPtr & config_value)
    {
        if (!config_value)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Set nullptr config is invalid");

        std::lock_guard lock(mutex);
        config = config_value;
        access_control->setExternalAuthenticatorsConfig(*config_value);
    }

    const Poco::Util::AbstractConfiguration & getConfigRefWithLock(const std::lock_guard<ContextSharedMutex> &) const TSA_REQUIRES(this->mutex)
    {
        return config ? *config : Poco::Util::Application::instance().config();
    }

    const Poco::Util::AbstractConfiguration & getConfigRefSlow() const
    {
        SharedLockGuard lock(mutex);
        return config ? *config : Poco::Util::Application::instance().config();
    }

    ConfigurationPtr getConfig() const
    {
        SharedLockGuard lock(mutex);
        if (config)
            return config;
        return ConfigurationPtr(&Poco::Util::Application::instance().config(), /* shared= */ true);
    }

    void stopIntrospectionServers() const
    {
        if (!stop_introspection_servers_callback)
            return;

        try
        {
            stop_introspection_servers_callback();
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to stop introspection servers");
        }
    }

    /** Perform a complex job of destroying objects in advance.
      */
    void shutdown() TSA_NO_THREAD_SAFETY_ANALYSIS
    {
        bool is_shutdown_called = shutdown_called.exchange(true);
        if (is_shutdown_called)
            return;

        /// Need to flush the async insert queue before shutting down the database catalog
        std::shared_ptr<AsynchronousInsertQueue> delete_async_insert_queue;
        {
            std::lock_guard lock(mutex);
            delete_async_insert_queue = std::move(async_insert_queue);
        }
        if (delete_async_insert_queue)
            delete_async_insert_queue->flushAndShutdown();

        /// Stop periodic reloading of the configuration files.
        /// This must be done first because otherwise the reloading may pass a changed config
        /// to some destroyed parts of ContextSharedPart.

        /// We need to make sure no dictionary queries are concurrent with the further shutdown logic
        /// because it sets various fields to null and those fields are unconditionally dereferenced by queries.
        /// So we need to:
        /// (1) Disable future dictionary queries.
        /// (2) Make sure all the currently running dictionary queries are killed.
        /// (3) Join the dictionary queries' threads.
        SHUTDOWN(log, "dictionaries loader", external_dictionaries_loader, enablePeriodicUpdates(false));
        process_list.killAllQueries();
        SHUTDOWN(log, "dictionaries loader threads", external_dictionaries_loader, joinLoadingThreads());

        SHUTDOWN(log, "UDFs loader", external_user_defined_executable_functions_loader, enablePeriodicUpdates(false));
        SHUTDOWN(log, "another UDFs storage", user_defined_sql_objects_storage, stopWatching());

        LOG_TRACE(log, "Shutting down named sessions");
        Session::shutdownNamedSessions();

        /// Stop watching DDL queue in ZooKeeper and wait until currently executed tasks finish.
        /// This must be done before closing ZooKeeper connection (because DDLWorker can call Context::getZooKeeper() and resurrect it),
        /// and before shutting down BackupsWorker (because DDLWorker can start an internal backup or restore).
        SHUTDOWN(log, "ddl worker", ddl_worker, shutdown());

        /// Waiting for current backups/restores to be finished. This must be done before shutting down DatabaseCatalog.
        SHUTDOWN(log, "backups worker", backups_worker, shutdown());

        LOG_TRACE(log, "Shutting down object storage queue streaming");
        StreamingStorageRegistry::instance().shutdown();

        /// Stop all MergeTree background executors and cancel the in-flight merges,
        /// mutations and fetches, in this order:
        ///
        /// 1. Flip every executor into shutdown mode without joining it. From this point on
        ///    no new task can be scheduled (`trySchedule` rejects them) and no pending task
        ///    can start (worker threads exit at the next step boundary), so the set of
        ///    running tasks cannot grow.
        /// 2. Cancel everything that is currently running. `cancelAll` also marks entries
        ///    inserted later as cancelled, so a task that is inside its first step and has
        ///    not registered itself in the list yet cannot escape the cancellation.
        /// 3. Join the executors.
        ///
        /// The executors' `wait` (step 3) does not interrupt already running tasks, and the
        /// per-storage cancellation (`merges_blocker`, `fetcher.blocker`) happens only later,
        /// in `DatabaseCatalog::shutdown`. Without step 2, `wait` would block until the
        /// current task step completes, and a single slow step (e.g. a merge applying huge
        /// patch parts, which can spend minutes inside one block under sanitizers, or a
        /// fetch of a large part) would delay shutdown beyond any timeout. The results of
        /// these merges and fetches are discarded after the restart anyway, so finishing
        /// them is pure waste. Without step 1, the cancellation would be racy: a task
        /// scheduled after step 2 would be invisible to `cancelAll` and block `wait` again.
        ///
        /// Merge and mutate tasks check `MergeListElement::is_cancelled` on every block
        /// through `MergeProgressCallback` and abort with the `ABORTED` exception; fetches
        /// check `ReplicatedFetchListElement::is_cancelled` on every buffer refill.
        ///
        /// Waiting for the executors before shutting down databases also ensures no
        /// background task is accessing a storage's data (e.g. data_parts_indexes) while
        /// `DatabaseCatalog::shutdown` destroys that storage, which used to cause a SIGBUS.
        /// See https://github.com/ClickHouse/ClickHouse/issues/85433
        LOG_TRACE(log, "Stopping background executors from starting new tasks");
        if (merge_mutate_executor)
            merge_mutate_executor->requestShutdown();
        if (fetch_executor)
            fetch_executor->requestShutdown();
        if (moves_executor)
            moves_executor->requestShutdown();
        if (common_executor)
            common_executor->requestShutdown();

        LOG_TRACE(log, "Cancelling merges, mutations and fetches");
        merge_list.cancelAll();
        replicated_fetch_list.cancelAll();

        SHUTDOWN(log, "merges executor", merge_mutate_executor, wait());
        SHUTDOWN(log, "fetches executor", fetch_executor, wait());
        SHUTDOWN(log, "moves executor", moves_executor, wait());
        SHUTDOWN(log, "common executor", common_executor, wait());

        /// Deactivate FileCache background threads before shutting down the database catalog.
        /// DatabaseCatalog::shutdown() can throw (e.g. ZooKeeper timeout in replicated DDL worker).
        /// If it throws, deactivateBackgroundOperations() would be skipped, leaving FileCache
        /// download/cleanup threads stuck on GlobalThreadPool, which causes
        /// GlobalThreadPool::shutdown() to deadlock.
        LOG_TRACE(log, "Shutting down caches");
        for (const auto & cache_data : FileCacheFactory::instance().getUniqueInstances())
            cache_data->cache->deactivateBackgroundOperations();

        LOG_TRACE(log, "Shutting down database catalog");
        DatabaseCatalog::shutdown([this]()
        {
            SHUTDOWN(log, "system logs", TSA_SUPPRESS_WARNING_FOR_READ(system_logs), flushAndShutdown());
        });

        stopIntrospectionServers();

        /// Not earlier: storages (the final flush of `Buffer`) and introspection queries may still use dictionaries.
        SHUTDOWN(log, "dictionaries background threads", external_dictionaries_loader, shutdownDictionaries());

        FileCacheFactory::instance().clear();

        NamedCollectionFactory::instance().shutdown();
        SQLDefinedHandlersFactory::instance().shutdown();

        std::unique_ptr<ThreadPool> delete_background_query_pool;
        {
            std::lock_guard lock(mutex);
            delete_background_query_pool = std::move(background_query_pool);
        }
        delete_background_query_pool.reset();

        delete_async_insert_queue.reset();

        TransactionManager::shutdownIfAny();

#if USE_DELTA_KERNEL_RS
        /// After the tables, whose DeltaLake engines run on this executor.
        DeltaLake::shutdownKernelTaskExecutor();
#endif

        // Workload entity storage must be destructed when no queries or merges are running because PipelineExecutor may access it.
        // Read the `shared_ptr` under the mutex, because `getWorkloadEntityStoragePtr` may concurrently
        // initialize it (a concurrent read/write of the same `shared_ptr` object would be a data race).
        {
            std::shared_ptr<IWorkloadEntityStorage> workload_entity_storage_to_stop;
            {
                SharedLockGuard lock(mutex);
                workload_entity_storage_to_stop = workload_entity_storage;
            }
            if (workload_entity_storage_to_stop)
            {
                LOG_DEBUG(log, "Shutting down workload entity storage");
                workload_entity_storage_to_stop->stopWatching();
            }
        }

        std::unique_ptr<SystemLogs> delete_system_logs;
        std::unique_ptr<EmbeddedDictionaries> delete_embedded_dictionaries;
        std::unique_ptr<ExternalDictionariesLoader> delete_external_dictionaries_loader;
        std::unique_ptr<ExternalUserDefinedExecutableFunctionsLoader> delete_external_user_defined_executable_functions_loader;
        std::unique_ptr<IUserDefinedSQLObjectsStorage> delete_user_defined_sql_objects_storage;
        std::shared_ptr<IWorkloadEntityStorage> delete_workload_entity_storage;
        std::unique_ptr<DDLWorker> delete_ddl_worker;

        BackgroundSchedulePoolPtr delete_buffer_flush_schedule_pool;
        BackgroundSchedulePoolPtr delete_schedule_pool;
        BackgroundSchedulePoolPtr delete_distributed_schedule_pool;
        BackgroundSchedulePoolPtr delete_message_broker_schedule_pool;
        BackgroundSchedulePoolPtr delete_iceberg_schedule_pool;
        BackgroundSchedulePoolPtr delete_streaming_schedule_pool;
#if defined(OS_LINUX) || defined(OS_DARWIN)
        std::shared_ptr<DirectoryWatchReactor> delete_directory_watch_reactor;
#endif

        std::unique_ptr<AccessControl> delete_access_control;

        scope_guard delete_dictionaries_xmls;
        scope_guard delete_user_defined_executable_functions_xmls;
        scope_guard delete_dynamic_user_defined_executable_functions_xmls;

        {
            std::lock_guard lock(clusters_mutex);
            if (cluster_discovery)
            {
                LOG_TRACE(log, "Shutting down ClusterDiscovery");
                /// Reset cluster_discovery if any.
                /// Some classes (such as ZooKeeper, ReplicatedAccessStorage) will finalize the keeper session while deconstructing,
                /// which will trigger the callback and make ClusterDiscovery reconnect to keeper again (unnecessary).
                cluster_discovery.reset();
            }
        }

        {
            /// Detach under the lock (a racing query may read it), then shut down outside the lock.
            StatelessWorkersProviderRegistryPtr registry;
            {
                std::lock_guard lock(stateless_worker_provider_mutex);
                registry.swap(stateless_workers_registry);
            }
            if (registry)
            {
                LOG_TRACE(log, "Shutting down stateless worker providers");
                registry->shutdown();
            }
        }

        {
            /// The custom disks released while the tables were being shut down are not in the disk
            /// selector anymore.
            custom_disk_registry.shutdown();

            // Disk selector might not be initialized if there was some error during
            // its initialization. Don't try to initialize it again on shutdown.
            if (merge_tree_disk_selector)
            {
                for (const auto & [disk_name, disk] : merge_tree_disk_selector->getDisksMap())
                {
                    LOG_INFO(log, "Shutdown disk {}", disk_name);
                    disk->shutdown();
                }
            }

            /// Special volumes might also use disks that require shutdown.
            if (temporary_volume_legacy)
            {
                auto & disks = temporary_volume_legacy->getDisks();
                for (auto & disk : disks)
                    disk->shutdown();
            }
        }

        LOG_TRACE(log, "Shutting down AccessControl");
        background_profile_subscription.reset();
        access_control->shutdown();

        {
            std::lock_guard lock(mutex);

            /** Compiled expressions stored in cache need to be destroyed before destruction of static objects.
              * Because CHJIT instance can be static object.
              */
#if USE_EMBEDDED_COMPILER
            if (auto * cache = CompiledExpressionCacheFactory::instance().tryGetCache())
                cache->clear();
#endif

            /// Preemptive destruction is important, because these objects may have a refcount to ContextShared (cyclic reference).
            /// TODO: Get rid of this.

            delete_dictionaries_xmls = std::move(dictionaries_xmls);
            delete_user_defined_executable_functions_xmls = std::move(user_defined_executable_functions_xmls);
            delete_dynamic_user_defined_executable_functions_xmls = std::move(dynamic_user_defined_executable_functions_xmls);

            delete_system_logs = std::move(system_logs);
            delete_embedded_dictionaries = std::move(embedded_dictionaries);
            delete_external_dictionaries_loader = std::move(external_dictionaries_loader);
            delete_external_user_defined_executable_functions_loader = std::move(external_user_defined_executable_functions_loader);
            delete_user_defined_sql_objects_storage = std::move(user_defined_sql_objects_storage);
            delete_workload_entity_storage = std::move(workload_entity_storage);
            delete_ddl_worker = std::move(ddl_worker);

            delete_access_control = std::move(access_control);

            /// Stop trace collector if any
            has_trace_collector = false;
            trace_collector.reset();
        }

        /// Stop zookeeper connections. A connection attempt in flight needs the schedule pool, so this goes first.
        zkutil::ZooKeeperPtr delete_zookeeper;
        {
            std::shared_ptr<ZooKeeperConnectionAttempt> attempt;
            {
                std::lock_guard lock(zookeeper_mutex);
                zookeeper_shut_down = true;
                attempt = zookeeper_connection_attempt;
            }
            /// The attempt in flight publishes its client before it is moved out below.
            if (attempt)
                attempt->getFuture().wait();
            std::lock_guard lock(zookeeper_mutex);
            delete_zookeeper = std::move(zookeeper);
        }
        if (delete_zookeeper)
            delete_zookeeper->finalize("shutdown");

        std::map<String, zkutil::ZooKeeperPtr> delete_auxiliary_zookeepers;
        {
            std::vector<std::shared_ptr<ZooKeeperConnectionAttempt>> attempts;
            {
                std::lock_guard lock(auxiliary_zookeepers_mutex);
                auxiliary_zookeepers_shut_down = true;
                for (const auto & [name, attempt] : auxiliary_zookeeper_connection_attempts)
                    attempts.push_back(attempt);
            }
            for (const auto & attempt : attempts)
                attempt->getFuture().wait();
            std::lock_guard lock(auxiliary_zookeepers_mutex);
            delete_auxiliary_zookeepers = std::move(auxiliary_zookeepers);
        }
        for (auto & [name, zk] : delete_auxiliary_zookeepers)
            zk->finalize("shutdown");

        {
            std::lock_guard lock(schedule_pools_mutex);
            delete_buffer_flush_schedule_pool = std::move(buffer_flush_schedule_pool);
            delete_schedule_pool = std::move(schedule_pool);
            delete_distributed_schedule_pool = std::move(distributed_schedule_pool);
            delete_message_broker_schedule_pool = std::move(message_broker_schedule_pool);
            delete_iceberg_schedule_pool = std::move(iceberg_schedule_pool);
            delete_streaming_schedule_pool = std::move(streaming_schedule_pool);
        }

#if defined(OS_LINUX) || defined(OS_DARWIN)
        {
            std::lock_guard lock(directory_watch_reactor_mutex);
            delete_directory_watch_reactor = std::move(directory_watch_reactor);
        }
#endif

        /// Dictionaries may be required:
        /// - for storage shutdown (during final flush of the Buffer engine)
        /// - before storage startup (because of some streaming of, i.e. Kafka, to
        ///   the table with materialized column that has dictGet)
        ///
        /// So they should be created before any storages and preserved until storages will be terminated.
        ///
        /// But they cannot be created before storages since they may required table as a source,
        /// but at least they can be preserved for storage termination.
        delete_dictionaries_xmls.reset();
        delete_user_defined_executable_functions_xmls.reset();
        delete_dynamic_user_defined_executable_functions_xmls.reset();

        /// Can be removed without context lock
        delete_system_logs.reset();
        delete_embedded_dictionaries.reset();
        delete_external_dictionaries_loader.reset();
        delete_external_user_defined_executable_functions_loader.reset();
        delete_user_defined_sql_objects_storage.reset();
        delete_workload_entity_storage.reset();
        delete_ddl_worker.reset();

        auto join_background_pool = [&](BackgroundSchedulePoolPtr && pool_ptr)
        {
            if (!pool_ptr)
                return;
            pool_ptr->join();
            pool_ptr.reset();
        };
        join_background_pool(std::move(delete_buffer_flush_schedule_pool));
        join_background_pool(std::move(delete_schedule_pool));
        join_background_pool(std::move(delete_distributed_schedule_pool));
        join_background_pool(std::move(delete_message_broker_schedule_pool));
        join_background_pool(std::move(delete_iceberg_schedule_pool));
        join_background_pool(std::move(delete_streaming_schedule_pool));

#if defined(OS_LINUX) || defined(OS_DARWIN)
        /// The tables are shut down by now, so this is normally the last reference and stops the reactor thread.
        delete_directory_watch_reactor.reset();
#endif

        delete_access_control.reset();

#if USE_GPU
        /// After everything that may still hold device or pinned memory.
        gpu.reset();
#endif

        total_memory_tracker.resetOvercommitTracker();
        total_memory_tracker.resetPageCache();
    }

    bool hasTraceCollector() const
    {
        return has_trace_collector.load();
    }

    void initializeTraceCollector(std::shared_ptr<TraceLog> trace_log)
    {
        if (!trace_collector.has_value())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "TraceCollector needs to be first created before initialization");

        trace_collector->initialize(trace_log);
    }

    void createTraceCollector()
    {
        if (trace_collector.has_value())
            return;

        trace_collector.emplace();
        has_trace_collector = true;
    }

    void addOrUpdateWarningMessage(Context::WarningType warning, const PreformattedMessage & message) TSA_REQUIRES(mutex)
    {
        /// A warning goes both: into server's log; stored to be placed in `system.warnings` table.
        LOG_WARNING(log, message);
        warnings[warning] = message;
    }

    void removeAllWarnings() TSA_REQUIRES(mutex)
    {
        warnings.clear();
    }

    void removeWarningMessage(Context::WarningType warning) TSA_REQUIRES(mutex)
    {
        if (warnings.contains(warning))
        {
            /// While removing the warning, log it with INFO level before it's removed from the `system.warnings` table.
            LOG_INFO(log, "Removing warning {}", warnings[warning].text);
            warnings.erase(warning);
        }
    }

    void configureServerWideThrottling()
    {
        if (auto bandwidth = server_settings[ServerSetting::max_replicated_fetches_network_bandwidth_for_server])
            replicated_fetches_throttler = std::make_shared<Throttler>(bandwidth);

        if (auto bandwidth = server_settings[ServerSetting::max_replicated_sends_network_bandwidth_for_server])
            replicated_sends_throttler = std::make_shared<Throttler>(bandwidth);

        if (auto bandwidth = server_settings[ServerSetting::max_remote_read_network_bandwidth_for_server])
            remote_read_throttler = std::make_shared<Throttler>(bandwidth, ProfileEvents::RemoteReadThrottlerBytes, ProfileEvents::RemoteReadThrottlerSleepMicroseconds);

        if (auto bandwidth = server_settings[ServerSetting::max_remote_write_network_bandwidth_for_server])
            remote_write_throttler = std::make_shared<Throttler>(bandwidth, ProfileEvents::RemoteWriteThrottlerBytes, ProfileEvents::RemoteWriteThrottlerSleepMicroseconds);

        if (auto bandwidth = server_settings[ServerSetting::max_local_read_bandwidth_for_server])
        {
            auto throttler = std::make_shared<Throttler>(bandwidth, ProfileEvents::LocalReadThrottlerBytes, ProfileEvents::LocalReadThrottlerSleepMicroseconds);
            throttler->setLimitsBlockDeviceBandwidth();
            local_read_throttler = std::move(throttler);
        }

        if (auto bandwidth = server_settings[ServerSetting::max_local_write_bandwidth_for_server])
            local_write_throttler = std::make_shared<Throttler>(bandwidth, ProfileEvents::LocalWriteThrottlerBytes, ProfileEvents::LocalWriteThrottlerSleepMicroseconds);

        if (auto bandwidth = server_settings[ServerSetting::max_backup_bandwidth_for_server])
            backups_server_throttler = std::make_shared<Throttler>(bandwidth, ProfileEvents::BackupThrottlerBytes, ProfileEvents::BackupThrottlerSleepMicroseconds);

        if (auto bandwidth = server_settings[ServerSetting::max_mutations_bandwidth_for_server])
            mutations_throttler = std::make_shared<Throttler>(bandwidth, ProfileEvents::MutationsThrottlerBytes, ProfileEvents::MutationsThrottlerSleepMicroseconds);

        if (auto bandwidth = server_settings[ServerSetting::max_merges_bandwidth_for_server])
            merges_throttler = std::make_shared<Throttler>(bandwidth, ProfileEvents::MergesThrottlerBytes, ProfileEvents::MergesThrottlerSleepMicroseconds);

        // Distributed cache client throttling.
        // Note that distributed cache throttlers are inherited from remote throttlers because they are socket-level throttlers and use server bandwidth
        if (auto bandwidth = server_settings[ServerSetting::max_distributed_cache_read_bandwidth_for_server])
        {
            distributed_cache_read_throttler = std::make_shared<Throttler>(bandwidth, remote_read_throttler, ProfileEvents::DistrCacheReadThrottlerBytes, ProfileEvents::DistrCacheReadThrottlerSleepMicroseconds);
            distributed_cache_read_throttler_parent = remote_read_throttler;
        }
        else
            distributed_cache_read_throttler = remote_read_throttler;

        if (auto bandwidth = server_settings[ServerSetting::max_distributed_cache_write_bandwidth_for_server])
        {
            distributed_cache_write_throttler = std::make_shared<Throttler>(bandwidth, remote_write_throttler, ProfileEvents::DistrCacheWriteThrottlerBytes, ProfileEvents::DistrCacheWriteThrottlerSleepMicroseconds);
            distributed_cache_write_throttler_parent = remote_write_throttler;
        }
        else
            distributed_cache_write_throttler = remote_write_throttler;
    }
};

void ContextSharedMutex::lockImpl()
{
    ProfileEvents::increment(ProfileEvents::ContextLock);
    CurrentMetrics::Increment increment{CurrentMetrics::ContextLockWait};
    Stopwatch watch;
    Base::lockImpl();
    ProfileEvents::increment(ProfileEvents::ContextLockWaitMicroseconds, watch.elapsedMicroseconds());
}

void ContextSharedMutex::lockSharedImpl()
{
    ProfileEvents::increment(ProfileEvents::ContextLock);
    CurrentMetrics::Increment increment{CurrentMetrics::ContextLockWait};
    Stopwatch watch;
    Base::lockSharedImpl();
    ProfileEvents::increment(ProfileEvents::ContextLockWaitMicroseconds, watch.elapsedMicroseconds());
}

/// An entry of `ContextData::scalars`. `from_client` is true when the block arrived from the client
/// over the wire (`Context::addClientScalar`) rather than being computed by the server, so that
/// `Context::hasComputedScalar` can keep such a block out of the analyzer's scalar-subquery cache.
struct ScalarEntry
{
    Block block;
    bool from_client = false;
};

ContextData::ContextData()
{
    settings = std::make_unique<Settings>();
}

ContextData::ContextData(const ContextData &) = default;

void ContextData::resetSharedContext()
{
    std::lock_guard<std::mutex> lock(mutex_shared_context);
    shared = nullptr;
}

ConfigurationPtr ContextData::tryGetConfig() const
{
    std::lock_guard<std::mutex> lock(mutex_shared_context);
    return shared ? shared->getConfig() : nullptr;
}

Context::Context() = default;
/// Copies only `ContextData`: the members of `Context` itself belong to each object (its lock, the stateless worker state).
/// State that copies inherit goes to `ContextData`.
Context::Context(const Context & rhs) : ContextData(rhs), std::enable_shared_from_this<Context>(rhs) {}

SharedContextHolder::SharedContextHolder(SharedContextHolder &&) noexcept = default;
SharedContextHolder & SharedContextHolder::operator=(SharedContextHolder &&) noexcept = default;
SharedContextHolder::SharedContextHolder() = default;
SharedContextHolder::~SharedContextHolder() = default;
SharedContextHolder::SharedContextHolder(std::unique_ptr<ContextSharedPart> shared_context)
    : shared(std::move(shared_context)) {}

void SharedContextHolder::reset() { shared.reset(); }

ContextMutablePtr Context::createGlobal(ContextSharedPart * shared_part)
{
    auto res = std::shared_ptr<Context>(new Context);
    res->shared = shared_part;
    res->query_access_info = std::make_shared<QueryAccessInfo>();
    res->query_privileges_info = std::make_shared<QueryPrivilegesInfo>();
    res->async_read_counters = std::make_shared<AsyncReadCounters>();
    res->columns_cache_write_budget = std::make_shared<ColumnsCacheWriteBudget>();
    return res;
}

SharedContextHolder Context::createShared()
{
    return SharedContextHolder(std::make_unique<ContextSharedPart>());
}

ContextMutablePtr Context::createCopy(const ContextPtr & other)
{
    SharedLockGuard lock(other->mutex);
    auto new_context = std::shared_ptr<Context>(new Context(*other));
    return new_context;
}

ContextMutablePtr Context::createCopy(const ContextWeakPtr & other)
{
    auto ptr = other.lock();
    if (!ptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't copy an expired context");
    return createCopy(ptr);
}

ContextMutablePtr Context::createCopy(const ContextMutablePtr & other)
{
    return createCopy(std::const_pointer_cast<const Context>(other));
}

Context::~Context() = default;

InterserverIOHandler & Context::getInterserverIOHandler() { return shared->interserver_io_handler; }
const InterserverIOHandler & Context::getInterserverIOHandler() const { return shared->interserver_io_handler; }

ProcessList & Context::getProcessList() { return shared->process_list; }
const ProcessList & Context::getProcessList() const { return shared->process_list; }
OvercommitTracker * Context::getGlobalOvercommitTracker() const { return &shared->global_overcommit_tracker; }

SessionTracker & Context::getSessionTracker() { return shared->session_tracker; }

MergeList & Context::getMergeList() { return shared->merge_list; }
const MergeList & Context::getMergeList() const { return shared->merge_list; }
MovesList & Context::getMovesList() { return shared->moves_list; }
const MovesList & Context::getMovesList() const { return shared->moves_list; }
ReplicatedFetchList & Context::getReplicatedFetchList() { return shared->replicated_fetch_list; }
const ReplicatedFetchList & Context::getReplicatedFetchList() const { return shared->replicated_fetch_list; }
RefreshSet & Context::getRefreshSet() { return shared->refresh_set; }
const RefreshSet & Context::getRefreshSet() const { return shared->refresh_set; }

String Context::resolveDatabase(const String & database_name) const
{
    String res = database_name.empty() ? getCurrentDatabase() : database_name;
    if (res.empty())
        throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Default database is not selected");
    return res;
}

String Context::getPath() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->path;
}

String Context::getFlagsPath() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->flags_path;
}

String Context::getUserFilesPath() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->user_files_path;
}

String Context::getUserScriptsPath() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->user_scripts_path;
}

String Context::getDynamicUserDefinedExecutableFunctionsPath() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->dynamic_user_defined_executable_functions_path;
}

String Context::getFilesystemCachesPath() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->filesystem_caches_path;
}

std::shared_ptr<IDisk> Context::getDatabaseDisk() const
{
    {
        SharedLockGuard lock(shared->mutex);
        if (shared->default_db_disk)
            return shared->default_db_disk;
    }

    // This is called first time early during the initialization.
    // Even if multiple threads try to get target_db_disk, only the first one will initialize the disks as there is another mutex in `getDiskMap()`
    // It is not necessary to introduce a mutex here.
    auto target_db_disk = [&]() -> std::shared_ptr<IDisk>
    {
        const auto & config = shared->getConfigRefSlow();
        const auto & disk_map = getDisksMap();
        auto disk_name = config.getString("database_disk.disk", DiskSelector::DEFAULT_DISK_NAME);

        LOG_INFO(shared->log, "Database disk name: {}", disk_name);

        auto it = disk_map.find(disk_name);
        if (it == disk_map.end())
            throw Exception(ErrorCodes::UNKNOWN_DISK, "No disk {}", backQuote(disk_name));

        chassert(it->second);

        LOG_INFO(shared->log, "Database disk name: {}, path: {}", disk_name, it->second->getPath());
        return it->second;
    }();

    std::lock_guard lock(shared->mutex);
    if (shared->default_db_disk)
        return shared->default_db_disk;

    return shared->default_db_disk = target_db_disk;
}

String Context::getFilesystemCacheUser() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->filesystem_cache_user;
}

DatabaseAndTable Context::getOrCacheStorage(const StorageID & id, std::function<DatabaseAndTable()> storage_getter) const
{
    auto & shard = storage_cache.shards[StorageCache::shardIndex(id)];
    std::lock_guard lock(shard.mutex);

    if (auto it = shard.set.find(id); it != shard.set.end())
    {
        DatabaseAndTable storage = DatabaseCatalog::instance().tryGetByUUID(it->uuid);
        /// The cache is keyed by qualified name only (see `StorageCache::Shard::set`) and pins a name
        /// to the storage it first resolved to in this query. That is the whole point of the cache: a
        /// running query must keep seeing the table version it was planned against even if a
        /// concurrent query renames or exchanges that table underneath it (see
        /// `03915_exchange_tables_race` - otherwise the query is analyzed for one column type and
        /// executed against another, raising a `LOGICAL_ERROR`). So a cache hit whose name was since
        /// reassigned (by a rename/exchange, so the cached UUID now maps to a different qualified
        /// name, or a different UUID now maps to the requested name) is NOT stale - the pinned UUID is
        /// exactly what we want to return. Return it as long as it still resolves to a live table;
        /// only drop the entry when the cached UUID no longer exists at all (e.g. a refreshable
        /// materialized view's inner table was dropped and recreated with a new UUID), and fall
        /// through to a fresh lookup by name.
        ///
        /// A rename or exchange performed BY THIS query drops the affected names from this cache (see
        /// `dropStorageCacheEntry`, called from `InterpreterRenameQuery`), so the query's own later
        /// lookups of those names re-resolve to the current tables. This is what lets
        /// `CREATE OR REPLACE ... POPULATE` drop the old table by the temporary name after its
        /// internal `EXCHANGE` instead of shutting down the live one (see #108726).
        if (storage.second)
            return storage;

        shard.set.erase(it);
    }

    auto storage = storage_getter();

    if (storage.second)
    {
        const auto & new_id = storage.second->getStorageID();
        if (new_id.hasUUID())
        {
            shard.set.insert(new_id);
        }
    }

    return storage;
}

void Context::dropStorageCacheEntry(const StorageID & id) const
{
    auto & shard = storage_cache.shards[StorageCache::shardIndex(id)];
    std::lock_guard lock(shard.mutex);
    /// The set uses name-only equality (`StorageID::DatabaseAndTableNameEqual`), so this erases the
    /// pinned entry for the qualified name regardless of the UUID it was cached with.
    shard.set.erase(id);
}

std::unordered_map<Context::WarningType, PreformattedMessage> Context::getWarnings() const
{
    std::unordered_map<Context::WarningType, PreformattedMessage> common_warnings;
    {
        SharedLockGuard lock(shared->mutex);
        common_warnings = shared->warnings;

        auto active_parts = CurrentMetrics::get(CurrentMetrics::PartsActive);

        auto check_entity_limit = [&](Int64 attached_count,
                                      std::atomic_size_t ContextSharedPart::* warn_field,
                                      std::atomic_size_t ContextSharedPart::* throw_field,
                                      WarningType warning_type,
                                      auto make_warning,
                                      auto make_warning_with_throw)
        {
            auto warn_limit = (shared->*warn_field).load();
            if (attached_count > static_cast<Int64>(warn_limit))
            {
                auto throw_limit = (shared->*throw_field).load();
                if (throw_limit > warn_limit)
                    common_warnings[warning_type] = make_warning_with_throw(attached_count, warn_limit, throw_limit);
                else
                    common_warnings[warning_type] = make_warning(attached_count, warn_limit);
            }
        };

        check_entity_limit(
            CurrentMetrics::get(CurrentMetrics::AttachedTable),
            &ContextSharedPart::max_table_num_to_warn,
            &ContextSharedPart::max_table_num_to_throw,
            WarningType::MAX_ATTACHED_TABLES,
            [](auto attached_count, auto warn_limit)
            {
                return PreformattedMessage::create(
                    "The number of attached tables ({}) exceeds the warning limit of {}.", attached_count, warn_limit);
            },
            [](auto attached_count, auto warn_limit, auto throw_limit)
            {
                return PreformattedMessage::create(
                    "The number of attached tables ({}) exceeds the warning limit of {}. You will not be able to create new tables once "
                    "the "
                    "limit of {} is reached.",
                    attached_count,
                    warn_limit,
                    throw_limit);
            });
        check_entity_limit(
            CurrentMetrics::get(CurrentMetrics::AttachedReplicatedTable),
            &ContextSharedPart::max_replicated_table_num_to_warn,
            &ContextSharedPart::max_replicated_table_num_to_throw,
            WarningType::MAX_ATTACHED_REPLICATED_TABLES,
            [](auto attached_count, auto warn_limit)
            {
                return PreformattedMessage::create(
                    "The number of attached replicated tables ({}) exceeds the warning limit of {}.", attached_count, warn_limit);
            },
            [](auto attached_count, auto warn_limit, auto throw_limit)
            {
                return PreformattedMessage::create(
                    "The number of attached replicated tables ({}) exceeds the warning limit of {}. You will not be able to create new "
                    "replicated tables once the limit of {} is reached.",
                    attached_count,
                    warn_limit,
                    throw_limit);
            });
        check_entity_limit(
            CurrentMetrics::get(CurrentMetrics::AttachedView),
            &ContextSharedPart::max_view_num_to_warn,
            &ContextSharedPart::max_view_num_to_throw,
            WarningType::MAX_ATTACHED_VIEWS,
            [](auto attached_count, auto warn_limit)
            {
                return PreformattedMessage::create(
                    "The number of attached views ({}) exceeds the warning limit of {}.", attached_count, warn_limit);
            },
            [](auto attached_count, auto warn_limit, auto throw_limit)
            {
                return PreformattedMessage::create(
                    "The number of attached views ({}) exceeds the warning limit of {}. You will not be able to create new views once the "
                    "limit of {} is reached.",
                    attached_count,
                    warn_limit,
                    throw_limit);
            });
        check_entity_limit(
            CurrentMetrics::get(CurrentMetrics::AttachedDictionary),
            &ContextSharedPart::max_dictionary_num_to_warn,
            &ContextSharedPart::max_dictionary_num_to_throw,
            WarningType::MAX_ATTACHED_DICTIONARIES,
            [](auto attached_count, auto warn_limit)
            {
                return PreformattedMessage::create(
                    "The number of attached dictionaries ({}) exceeds the warning limit of {}.", attached_count, warn_limit);
            },
            [](auto attached_count, auto warn_limit, auto throw_limit)
            {
                return PreformattedMessage::create(
                    "The number of attached dictionaries ({}) exceeds the warning limit of {}. "
                    "You will not be able to create new dictionaries once the "
                    "limit of {} is reached.",
                    attached_count,
                    warn_limit,
                    throw_limit);
            });
        check_entity_limit(
            CurrentMetrics::get(CurrentMetrics::AttachedDatabase),
            &ContextSharedPart::max_database_num_to_warn,
            &ContextSharedPart::max_database_num_to_throw,
            WarningType::MAX_ATTACHED_DATABASES,
            [](auto attached_count, auto warn_limit)
            {
                return PreformattedMessage::create(
                    "The number of attached databases ({}) exceeds the warning limit of {}.", attached_count, warn_limit);
            },
            [](auto attached_count, auto warn_limit, auto throw_limit)
            {
                return PreformattedMessage::create(
                    "The number of attached databases ({}) exceeds the warning limit of {}. You will not be able to create new databases "
                    "once the "
                    "limit of {} is reached.",
                    attached_count,
                    warn_limit,
                    throw_limit);
            });
        check_entity_limit(
            CurrentMetrics::get(CurrentMetrics::NamedCollection),
            &ContextSharedPart::max_named_collection_num_to_warn,
            &ContextSharedPart::max_named_collection_num_to_throw,
            WarningType::MAX_NAMED_COLLECTIONS,
            [](auto attached_count, auto warn_limit)
            {
                return PreformattedMessage::create(
                    "The number of named collections ({}) exceeds the warning limit of {}.", attached_count, warn_limit);
            },
            [](auto attached_count, auto warn_limit, auto throw_limit)
            {
                return PreformattedMessage::create(
                    "The number of named collections ({}) exceeds the warning limit of {}. "
                    "You will not be able to create new named collections once the "
                    "limit of {} is reached.",
                    attached_count,
                    warn_limit,
                    throw_limit);
            });

        if (active_parts > static_cast<Int64>(shared->max_part_num_to_warn))
            common_warnings[Context::WarningType::MAX_ACTIVE_PARTS] = PreformattedMessage::create(
                "The number of active parts ({}) exceeds the warning limit of {}.",
                active_parts, shared->max_part_num_to_warn.load());
    }
    if ((*settings)[Setting::ast_fuzzer_runs] > 0)
        common_warnings[Context::WarningType::AST_FUZZER_IS_ENABLED] = PreformattedMessage::create(
            "The server-side AST fuzzer is enabled (`ast_fuzzer_runs` = {}). This is intended for testing only and is not suitable for production.",
            (*settings)[Setting::ast_fuzzer_runs].value);

    /// Make setting's name ordered
    if (!(*settings)[Setting::cloud_mode])
    {
        auto obsolete_settings = settings->getChangedAndObsoleteNames();

        if (!obsolete_settings.empty())
        {
            bool single_element = obsolete_settings.size() == 1;
            constexpr auto message_format_string
                = "Obsolete setting{} [{}]{} changed. Please check 'SELECT * FROM system.settings WHERE changed AND is_obsolete' and read the "
                  "changelog at https://github.com/ClickHouse/ClickHouse/blob/master/CHANGELOG.md";
            String settings_list = fmt::format("'{}'", fmt::join(obsolete_settings, "', '"));
            common_warnings[Context::WarningType::OBSOLETE_SETTINGS]
                = PreformattedMessage::create(message_format_string, single_element ? "" : "s", settings_list, single_element ? " is" : " are");
        }

        std::vector<String> used_obsolete_settings;
        {
            std::lock_guard lock(shared->used_obsolete_settings_mutex);
            used_obsolete_settings.assign(shared->used_obsolete_settings.begin(), shared->used_obsolete_settings.end());
        }

        if (!used_obsolete_settings.empty())
        {
            common_warnings[Context::WarningType::OBSOLETE_SETTINGS_USED] = PreformattedMessage::create(
                "Queries or settings profiles changed obsolete settings since the server start: ['{}']. "
                "They have no effect or must be defined in the server configuration instead, and they will be removed. "
                "Please check 'SELECT name, description FROM system.settings WHERE is_obsolete', "
                "and find their usage in the `Settings` column of `system.query_log`",
                fmt::join(used_obsolete_settings, "', '"));
        }
    }

    return common_warnings;
}

TemporaryDataOnDiskScopePtr Context::getTempDataOnDisk() const
{
    if (temp_data_on_disk)
        return temp_data_on_disk;

    SharedLockGuard lock(shared->mutex);
    return shared->root_temp_data_on_disk;
}

TemporaryDataOnDiskScopePtr Context::getSharedTempDataOnDisk() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->root_temp_data_on_disk;
}

TemporaryDataOnDiskScopePtr Context::getSerializationSpillsParentScope() const
{
    SharedLockGuard lock(shared->mutex);
    if (shared->serialization_spills_parent_scope)
        return shared->serialization_spills_parent_scope;
    return shared->root_temp_data_on_disk;
}

void Context::setSerializationSpillsLimit(size_t max_size, double max_size_ratio)
{
    if (max_size_ratio < 0 || max_size_ratio > 1)
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
            "The ratio of the temporary storage for serialization spills must be in [0, 1], got {}", max_size_ratio);

    std::lock_guard lock(shared->mutex);
    if (!shared->root_temp_data_on_disk)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary storage is not set");
    if (shared->serialization_spills_parent_scope)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The limit of the temporary data of serialization spills is already set");

    auto settings = shared->root_temp_data_on_disk->getSettings();
    const size_t root_max_size = settings.max_size_on_disk;
    if (!max_size && max_size_ratio > 0 && !root_max_size && !shared->temporary_storage_total_size)
        LOG_WARNING(shared->log, "The total size of the temporary storage is unknown, so the serialization spills of part writes have no limit of their own");

    settings.max_size_on_disk = getTemporaryDataLimit(max_size, max_size_ratio, root_max_size, shared->temporary_storage_total_size);
    if (settings.max_size_on_disk)
        LOG_DEBUG(shared->log, "The serialization spills of part writes are limited to {} of the temporary storage",
            ReadableSize(settings.max_size_on_disk));
    shared->serialization_spills_parent_scope = std::make_shared<TemporaryDataOnDiskScope>(shared->root_temp_data_on_disk, std::move(settings));
}

void Context::setTempDataOnDisk(TemporaryDataOnDiskScopePtr temp_data_on_disk_)
{
    /// It's set from `ProcessList::insert` in `executeQueryImpl` before query execution
    /// so no races with `getTempDataOnDisk` which is called from query execution.
    this->temp_data_on_disk = std::move(temp_data_on_disk_);
}

void Context::setPath(const String & path)
{
    std::lock_guard lock(shared->mutex);

    shared->path = path;

    if (shared->tmp_path.empty() && !shared->root_temp_data_on_disk)
        shared->tmp_path = shared->path + "tmp/";

    if (shared->flags_path.empty())
        shared->flags_path = shared->path + "flags/";

    if (shared->user_files_path.empty())
        shared->user_files_path = shared->path + "user_files/";

    if (shared->user_scripts_path.empty())
        shared->user_scripts_path = shared->path + "user_scripts/";
}

void Context::setFilesystemCachesPath(const String & path)
{
    std::lock_guard lock(shared->mutex);

    if (getApplicationType() != ApplicationType::LOCAL && !fs::path(path).is_absolute())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Filesystem caches path must be absolute: {}", path);

    shared->filesystem_caches_path = path;
}

void Context::setFilesystemCacheUser(const String & user) const
{
    std::lock_guard lock(shared->mutex);
    shared->filesystem_cache_user = user;
}

static void setupTmpPath(LoggerPtr log, const DiskPtr & disk)
try
{
    LOG_DEBUG(log, "Setting up temporary data storage at disk '{}' with path '{}'", disk->getName(), disk->getPath());

    if (disk->existsDirectory(""))
    {
        for (auto it = disk->iterateDirectory(""); it->isValid(); it->next())
        {
            /// existsFile() checks for is_regular_file() for local disk
            if (it->path().starts_with("tmp") && disk->existsFile(it->path()))
            {
                LOG_DEBUG(log, "Removing old temporary file {}", it->path());
                disk->removeFile(it->path());
            }
            else
            {
                LOG_DEBUG(log, "Found unknown file in temporary path {}", it->path());
            }
        }
    }
    else
    {
        disk->createDirectory("");
    }
}
catch (...)
{
    DB::tryLogCurrentException(log, fmt::format(
        "Caught exception while setting up temporary disk {}:{}. "
        "It is ok to skip this exception as cleaning old temporary files is not necessary",
        disk->getName(), disk->getPath()));
}

static VolumePtr createLocalSingleDiskVolume(const std::string & path, const Poco::Util::AbstractConfiguration & config_)
{
    auto disk = std::make_shared<DiskLocal>("_tmp_default", path, 0, config_, "storage_configuration.disks._tmp_default");
    VolumePtr volume = std::make_shared<SingleDiskVolume>("_tmp_default", disk, 0);
    return volume;
}

namespace
{

/// The total space of the disks of a volume; unknown when any disk does not tell.
std::optional<UInt64> getVolumeTotalSpace(const VolumePtr & volume)
{
    UInt64 total = 0;
    for (const auto & disk : volume->getDisks())
    {
        auto space = disk->getTotalSpace();
        if (!space)
            return std::nullopt;
        total += *space;
    }
    return total;
}

}

void Context::setTemporaryStoragePath(const String & path, size_t max_size)
{
    std::lock_guard lock(shared->mutex);

    if (shared->root_temp_data_on_disk)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary storage is already set");

    shared->tmp_path = path;
    if (!shared->tmp_path.ends_with('/'))
        shared->tmp_path += '/';

    VolumePtr volume = createLocalSingleDiskVolume(shared->tmp_path, shared->getConfigRefWithLock(lock));

    for (const auto & disk : volume->getDisks())
        setupTmpPath(shared->log, disk);

    TemporaryDataOnDiskSettings temporary_data_on_disk_settings;
    temporary_data_on_disk_settings.max_size_on_disk = max_size;
    shared->root_temp_data_on_disk = std::make_shared<TemporaryDataOnDiskScope>(std::move(temporary_data_on_disk_settings), volume);
    shared->temporary_storage_total_size = getVolumeTotalSpace(volume);
    shared->temporary_volume_legacy = volume;
}

VolumePtr Context::getVolumeForTemporaryData(const String & policy_name) const
{
    StoragePolicyPtr tmp_policy;
    {
        /// lock in required only for accessing `shared->merge_tree_storage_policy_selector`
        /// StoragePolicy itself is immutable.
        std::lock_guard storage_policies_lock(shared->storage_policies_mutex);
        tmp_policy = getStoragePolicySelector(storage_policies_lock)->get(policy_name);
    }

    if (tmp_policy->getVolumes().size() != 1)
        throw Exception(ErrorCodes::NO_ELEMENTS_IN_CONFIG,
            "Policy '{}' is used temporary files, such policy should have exactly one volume", policy_name);

    VolumePtr volume = tmp_policy->getVolume(0);

    if (volume->getDisks().empty())
        throw Exception(ErrorCodes::NO_ELEMENTS_IN_CONFIG, "No disks volume for temporary files");

    for (const auto & disk : volume->getDisks())
    {
        if (!disk)
            throw Exception(ErrorCodes::NO_ELEMENTS_IN_CONFIG, "Temporary disk is null");

        /// Check that underlying disk is local (can be wrapped in decorator)
        DiskPtr disk_ptr = disk;
        setupTmpPath(shared->log, disk);
    }

    return volume;
}

void Context::setTemporaryStoragePolicy(const String & policy_name, size_t max_size)
{
    VolumePtr volume = getVolumeForTemporaryData(policy_name);

    std::lock_guard lock(shared->mutex);

    if (shared->root_temp_data_on_disk)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary storage is already set");

    TemporaryDataOnDiskSettings temporary_data_on_disk_settings;
    temporary_data_on_disk_settings.max_size_on_disk = max_size;
    shared->root_temp_data_on_disk = std::make_shared<TemporaryDataOnDiskScope>(std::move(temporary_data_on_disk_settings), volume);
    shared->temporary_storage_total_size = getVolumeTotalSpace(volume);
    shared->temporary_volume_legacy = volume;
}

void Context::setTemporaryStorageInDistributedCache(size_t max_size)
{
#if ENABLE_DISTRIBUTED_CACHE
    TemporaryDataOnDiskSettings temporary_data_on_disk_settings;
    temporary_data_on_disk_settings.max_size_on_disk = max_size;
    auto temp_data = std::make_shared<TemporaryDataOnDiskScope>(std::move(temporary_data_on_disk_settings), DistributedCacheTag{});
    std::lock_guard lock(shared->mutex);
    shared->root_temp_data_on_disk = std::move(temp_data);
#else
    UNUSED(max_size);
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Distributed cache for temporary files is not supported");
#endif
}

void Context::setTemporaryStorageDisabled(const String & reason)
{
    std::lock_guard lock(shared->mutex);
    if (shared->root_temp_data_on_disk)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary storage is already set");

    shared->root_temp_data_on_disk = std::make_shared<TemporaryDataOnDiskScope>(TemporaryDataOnDiskSettings{}, NoTemporaryFiles{reason});
}

void Context::setTemporaryStorageInCache(const String & cache_disk_name, size_t max_size, const String & fallback_policy_name)
{
    auto disk_ptr = getDisk(cache_disk_name);
    if (!disk_ptr)
        throw Exception(ErrorCodes::NO_ELEMENTS_IN_CONFIG, "Disk '{}' is not found", cache_disk_name);

    VolumePtr fallback_volume;
    if (!fallback_policy_name.empty())
        fallback_volume = getVolumeForTemporaryData(fallback_policy_name);

    std::lock_guard lock(shared->mutex);
    if (shared->root_temp_data_on_disk)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary storage is already set");

    auto file_cache = FileCacheFactory::instance().getByName(disk_ptr->getCacheName())->cache;
    if (!file_cache)
        throw Exception(ErrorCodes::NO_ELEMENTS_IN_CONFIG, "Cache '{}' is not found", disk_ptr->getCacheName());

    LOG_DEBUG(shared->log, "Using file cache ({}) for temporary files", file_cache->getBasePath());

    shared->tmp_path = file_cache->getBasePath();
    VolumePtr volume = createLocalSingleDiskVolume(shared->tmp_path, shared->getConfigRefWithLock(lock));

    TemporaryDataOnDiskSettings temporary_data_on_disk_settings;
    temporary_data_on_disk_settings.max_size_on_disk = max_size;
    if (fallback_volume)
    {
        LOG_DEBUG(shared->log, "Using the volume of policy '{}' for the temporary files that the file cache has no space for", fallback_policy_name);
        shared->root_temp_data_on_disk = std::make_shared<TemporaryDataOnDiskScope>(
            std::move(temporary_data_on_disk_settings), file_cache.get(), fallback_volume);
    }
    else
    {
        shared->root_temp_data_on_disk = std::make_shared<TemporaryDataOnDiskScope>(std::move(temporary_data_on_disk_settings), file_cache.get());
    }
    shared->temporary_storage_total_size = file_cache->getMaxCacheSize();
    shared->temporary_volume_legacy = volume;
}

ObjectStoragePtr Context::getOrCreateDistributedQueryTemporaryFilesStorage(const std::function<ObjectStoragePtr()> & creator) const
{
    std::lock_guard lock(shared->distributed_query_temporary_files_storage_mutex);
    if (!shared->distributed_query_temporary_files_storage)
        shared->distributed_query_temporary_files_storage = creator();
    return shared->distributed_query_temporary_files_storage;
}

void Context::resetDistributedQueryTemporaryFilesStorage() const
{
    std::lock_guard lock(shared->distributed_query_temporary_files_storage_mutex);
    shared->distributed_query_temporary_files_storage.reset();
}

void Context::setFlagsPath(const String & path)
{
    std::lock_guard lock(shared->mutex);
    shared->flags_path = path;
}

void Context::setUserFilesPath(const String & path)
{
    std::lock_guard lock(shared->mutex);
    shared->user_files_path = path;
}

void Context::setUserScriptsPath(const String & path)
{
    {
        std::lock_guard lock(shared->mutex);
        shared->user_scripts_path = path;
    }

    auto & function_storage = getUserDefinedSQLObjectsStorage();
    function_storage.loadObjects();

    /// Reload WASM functions if WebAssembly UDFs are enabled.
    auto * wasm_module_manager = initWasmModuleManager();
    if (wasm_module_manager)
        UserDefinedSQLFunctionFactory::instance().loadFunctions(function_storage, *wasm_module_manager);
}

void Context::setDynamicUserDefinedExecutableFunctionsPath(const String & path)
{
    std::lock_guard lock(shared->mutex);
    shared->dynamic_user_defined_executable_functions_path = path;
}

void Context::addOrUpdateWarningMessage(WarningType warning, const PreformattedMessage & message) const
{
    std::lock_guard lock(shared->mutex);
    auto suppress_re = shared->getConfigRefWithLock(lock).getString("warning_supress_regexp", "");

    bool is_supressed = !suppress_re.empty() && re2::RE2::PartialMatch(message.text, suppress_re);
    if (!is_supressed)
        shared->addOrUpdateWarningMessage(warning, message);
}

void Context::addOrUpdateWarningMessage(WarningType warning, std::optional<PreformattedMessage> message) const
{
    if (message)
        addOrUpdateWarningMessage(warning, *message);
    else
        removeWarningMessage(warning);
}

void Context::addWarningMessageAboutDatabaseOrdinary(const String & database_name) const
{
    std::lock_guard lock(shared->mutex);

    /// We would like to report only about the first database with engine Ordinary
    static std::atomic_bool is_called = false;
    if (is_called.exchange(true))
        return;

    /// We don't use getFlagsPath method, because it takes a shared lock.
    auto convert_databases_flag = fs::path(shared->flags_path) / "convert_ordinary_to_atomic";
    constexpr auto message_format_string
        = "Server has databases (for example `{}`) with Ordinary engine, which was deprecated. "
          "To convert this database to the new Atomic engine, create a flag {} and make sure that ClickHouse has write permission for it. "
          "Example: sudo touch '{}' && sudo chmod 666 '{}'";
    shared->addOrUpdateWarningMessage(
        Context::WarningType::DB_ORDINARY_DEPRECATED,
        PreformattedMessage::create(
            message_format_string,
            database_name,
            convert_databases_flag.string(),
            convert_databases_flag.string(),
            convert_databases_flag.string()));
}

void Context::removeWarningMessage(WarningType warning) const
{
    std::lock_guard lock(shared->mutex);
    shared->removeWarningMessage(warning);
}

void Context::removeAllWarnings() const
{
    std::lock_guard lock(shared->mutex);
    shared->removeAllWarnings();
}

void Context::setConfig(const ConfigurationPtr & config)
{
    shared->setConfig(config);
}

const Poco::Util::AbstractConfiguration & Context::getConfigRefSlow() const
{
    return shared->getConfigRefSlow();
}

AccessControl & Context::getAccessControl()
{
    SharedLockGuard lock(shared->mutex);
    return *shared->access_control;
}

const AccessControl & Context::getAccessControl() const
{
    SharedLockGuard lock(shared->mutex);
    return *shared->access_control;
}

void Context::setExternalAuthenticatorsConfig(const Poco::Util::AbstractConfiguration & config)
{
    std::lock_guard lock(shared->mutex);
    shared->access_control->setExternalAuthenticatorsConfig(config);
}

std::unique_ptr<GSSAcceptorContext> Context::makeGSSAcceptorContext() const
{
    SharedLockGuard lock(shared->mutex);
    return std::make_unique<GSSAcceptorContext>(shared->access_control->getExternalAuthenticators().getKerberosParams());
}

void Context::setUsersConfig(const ConfigurationPtr & config)
{
    std::lock_guard lock(shared->mutex);
    shared->users_config = config;
    shared->access_control->setUsersConfig(*shared->users_config);
}

ConfigurationPtr Context::getUsersConfig()
{
    SharedLockGuard lock(shared->mutex);
    return shared->users_config;
}

void Context::setUser(const UUID & user_id_, const std::vector<UUID> & external_roles_, const std::shared_ptr<const AccessRightsElements> & authentication_grants_, time_t authentication_valid_until_)
{
    /// Prepare lists of user's profiles, constraints, settings, roles.
    /// NOTE: AccessControl::read<User>() and other AccessControl's functions may require some IO work,
    /// so Context::getLocalLock() and Context::getGlobalLock() must be unlocked while we're doing this.

    auto & access_control = getAccessControl();
    auto user = access_control.read<User>(user_id_);

    auto default_roles = user->granted_roles.findGranted(user->default_roles);
    auto enabled_roles = access_control.getEnabledRolesInfo(default_roles, {});
    auto enabled_profiles = access_control.getEnabledSettingsInfo(user_id_, user->settings, enabled_roles->enabled_roles, enabled_roles->settings_from_enabled_roles);
    const auto & database = user->default_database;
    if (!database.empty())
        DatabaseCatalog::instance().assertDatabaseExists(database);

    /// Retroactively enforce constraints when applying a user's stored profiles at login: a user whose
    /// SQL-defined settings or SQL-defined profiles violate the constraints (or `allow_feature_tier`)
    /// must not be able to log in. Config-defined users are the admin's root configuration and are
    /// trusted. For SQL-defined users we check the raw profile elements (so min/max-only and
    /// writability-only elements are seen), but tolerate config-defined profiles in the chain for
    /// compatibility (see `SettingsConstraints::check`).
    /// The check uses what a new session starts from, before this context changes: `setUser` also switches
    /// an existing context (`EXECUTE AS`, a view's definer), whose own settings say nothing about the target.
    if (!isUserDefinedInConfig(user_id_))
    {
        try
        {
            auto global_context = getGlobalContext();
            const auto & new_session_settings = global_context->getSettingsRef();
            auto new_session_constraints = global_context->getSettingsConstraintsAndCurrentProfiles();
            const auto * resolved_constraints = &enabled_profiles->constraints;
            new_session_constraints->constraints.check(
                new_session_settings, user->settings, SettingSource::USER, /* skip_config_defined_profiles= */ true,
                /* actor_is_config_defined= */ false, resolved_constraints);
            new_session_constraints->constraints.check(
                new_session_settings, enabled_roles->settings_from_enabled_roles, SettingSource::ROLE,
                /* skip_config_defined_profiles= */ true, /* actor_is_config_defined= */ false, resolved_constraints);

            /// A profile also reaches the user through its own `TO` clause, which neither list above holds.
            SettingsProfileElements applied_profiles;
            for (const auto & profile_id : enabled_profiles->profiles)
                applied_profiles.emplace_back().parent_profile = profile_id;
            new_session_constraints->constraints.check(
                new_session_settings, applied_profiles, SettingSource::PROFILE, /* skip_config_defined_profiles= */ true,
                /* actor_is_config_defined= */ false, resolved_constraints);
        }
        catch (Exception & e)
        {
            /// A new session starts with the constraints of the system profile.
            e.addMessage(
                "while checking the settings of user {} against the constraints of the system profile {}",
                backQuote(user->getName()), backQuote(getSystemProfileName()));
            throw;
        }
    }

    /// Apply user's profiles, constraints, settings, roles.
    std::lock_guard lock(mutex);

    setUserIDWithLock(user_id_, lock);
    /// The expressions in the data this context reads are checked against the access rights of the user now.
    allow_expressions_in_input_data = true;

    setCurrentProfilesWithLock(*enabled_profiles, /* check_constraints= */ false, lock);

    setCurrentRolesWithLock(default_roles, lock);
    setExternalRolesWithLock(external_roles_, lock);
    setAuthenticationGrantsWithLock(authentication_grants_, lock);
    setAuthenticationValidUntilWithLock(authentication_valid_until_, lock);

    /// It's optional to specify the DEFAULT DATABASE in the user's definition.
    if (!database.empty())
        setCurrentDatabaseWithLock(database, lock);
}

std::shared_ptr<const User> Context::getUser() const
{
    return getAccess()->getUser();
}

String Context::getUserName() const
{
    return getAccess()->getUserName();
}

void Context::setUserIDWithLock(const UUID & user_id_, const std::lock_guard<ContextSharedMutex> &)
{
    user_id = user_id_;
    need_recalculate_access = true;
}

bool Context::isUserDefinedInConfig(const UUID & user_id_) const
{
    auto storage = getAccessControl().findStorage(user_id_);
    return storage && storage->getStorageType() == UsersConfigAccessStorage::STORAGE_TYPE;
}

bool Context::isCurrentUserDefinedInConfigWithLock() const
{
    /// No acting user means an internal/server-initiated operation, which is trusted.
    if (!user_id)
        return true;
    return isUserDefinedInConfig(*user_id);
}

void Context::setUserID(const UUID & user_id_)
{
    std::lock_guard lock(mutex);
    setUserIDWithLock(user_id_, lock);
}

std::optional<UUID> Context::getUserID() const
{
    SharedLockGuard lock(mutex);
    return user_id;
}

void Context::setCurrentRolesWithLock(const std::vector<UUID> & new_current_roles, const std::lock_guard<ContextSharedMutex> &)
{
    if (new_current_roles.empty())
        current_roles = nullptr;
    else
        current_roles = std::make_shared<std::vector<UUID>>(new_current_roles);
    need_recalculate_access = true;
}

void Context::setExternalRolesWithLock(const std::vector<UUID> & new_external_roles, const std::lock_guard<ContextSharedMutex> &)
{
    // External roles are roles received from another node; current roles is a collection of roles that were assigned locally.
    // Replace them unconditionally (rather than append) so that switching the principal via `setUser` clears any external
    // roles carried over from a previous principal on the same or a copied context. `ContextData`'s copy constructor now
    // preserves `external_roles`, so without this reset a context authenticated with pushed roles would keep them after
    // `setUser(target_user)` (e.g. `EXECUTE AS target_user` via `impersonateSessionContext`), silently widening the
    // target's privileges. This mirrors how `setAuthenticationGrants` and `setCurrentRoles` overwrite their state.
    if (new_external_roles.empty())
        external_roles = nullptr;
    else
        external_roles = std::make_shared<std::vector<UUID>>(new_external_roles);
    need_recalculate_access = true;
}

void Context::setAuthenticationGrantsWithLock(const std::shared_ptr<const AccessRightsElements> & authentication_grants_, const std::lock_guard<ContextSharedMutex> &)
{
    authentication_grants = authentication_grants_;
    need_recalculate_access = true;
}

void Context::setReplayNamedCollectionRights(AccessRightsElements rights)
{
    std::lock_guard lock(mutex);
    replay_named_collection_rights = std::make_shared<const AccessRightsElements>(std::move(rights));
    client_info.is_restricted_replay = true;
    need_recalculate_access = true;
}

void Context::addReplayNamedCollectionRights(const AccessRightsElements & rights)
{
    std::lock_guard lock(mutex);
    if (!replay_named_collection_rights || rights.empty())
        return;
    auto merged = std::make_shared<AccessRightsElements>(*replay_named_collection_rights);
    merged->insert(merged->end(), rights.begin(), rights.end());
    replay_named_collection_rights = std::move(merged);
    need_recalculate_access = true;
}

bool Context::isReplayWithNamedCollectionRights() const
{
    SharedLockGuard lock(mutex);
    return replay_named_collection_rights != nullptr;
}

void Context::setAuthenticationGrants(const std::shared_ptr<const AccessRightsElements> & authentication_grants_)
{
    std::lock_guard lock(mutex);
    setAuthenticationGrantsWithLock(authentication_grants_, lock);
}

std::shared_ptr<const AccessRightsElements> Context::getAuthenticationGrants() const
{
    SharedLockGuard lock(mutex);
    return authentication_grants;
}

void Context::setAuthenticationValidUntilWithLock(time_t authentication_valid_until_, const std::lock_guard<ContextSharedMutex> &)
{
    /// This does not affect the access-rights calculation (unlike the grant limit), so there is no
    /// need to invalidate the access cache: it is metadata for the deferred-execution expiry check.
    authentication_valid_until = authentication_valid_until_;
}

void Context::setAuthenticationValidUntil(time_t authentication_valid_until_)
{
    std::lock_guard lock(mutex);
    setAuthenticationValidUntilWithLock(authentication_valid_until_, lock);
}

time_t Context::getAuthenticationValidUntil() const
{
    SharedLockGuard lock(mutex);
    return authentication_valid_until;
}

void Context::setCurrentRolesImpl(const std::vector<UUID> & new_current_roles, bool throw_if_not_granted, bool skip_if_not_granted, const std::shared_ptr<const User> & user)
{
    if (skip_if_not_granted)
    {
        auto filtered_role_ids = user->granted_roles.findGranted(new_current_roles);
        std::lock_guard lock{mutex};
        setCurrentRolesWithLock(filtered_role_ids, lock);
        return;
    }
    if (throw_if_not_granted)
    {
        for (const auto & role_id : new_current_roles)
        {
            if (!user->granted_roles.isGranted(role_id))
            {
                auto role_name = getAccessControl().tryReadName(role_id);
                throw Exception(ErrorCodes::SET_NON_GRANTED_ROLE, "Role {} should be granted to set as a current", role_name.value_or(toString(role_id)));
            }
        }
    }
    std::lock_guard lock2{mutex};
    setCurrentRolesWithLock(new_current_roles, lock2);
}

void Context::setCurrentRoles(const std::vector<UUID> & new_current_roles, bool check_grants)
{
    setCurrentRolesImpl(new_current_roles, /* throw_if_not_granted= */ check_grants, /* skip_if_not_granted= */ !check_grants, getUser());
}

void Context::setCurrentRoles(const RolesOrUsersSet & new_current_roles, bool check_grants)
{
    if (new_current_roles.all)
    {
        auto user = getUser();
        setCurrentRolesImpl(user->granted_roles.findGranted(new_current_roles), /* throw_if_not_granted= */ false, /* skip_if_not_granted= */ false, user);
    }
    else
    {
        setCurrentRoles(new_current_roles.getMatchingIDs(), check_grants);
    }
}

void Context::setCurrentRoles(const Strings & new_current_roles, bool check_grants)
{
    setCurrentRoles(getAccessControl().getIDs<Role>(new_current_roles), check_grants);
}

void Context::setCurrentRolesDefault()
{
    auto user = getUser();
    setCurrentRolesImpl(user->granted_roles.findGranted(user->default_roles), /* throw_if_not_granted= */ false, /* skip_if_not_granted= */ false, user);
}

std::vector<UUID> Context::getCurrentRoles() const
{
    return getRolesInfo()->getCurrentRoles();
}

std::vector<UUID> Context::getExternalRoles() const
{
    SharedLockGuard lock(mutex);
    if (external_roles)
        return *external_roles;
    return {};
}

std::vector<UUID> Context::getEnabledRoles() const
{
    return getRolesInfo()->getEnabledRoles();
}

std::shared_ptr<const EnabledRolesInfo> Context::getRolesInfo() const
{
    return getAccess()->getRolesInfo();
}

namespace
{
ALWAYS_INLINE inline void
contextSanityClampSettingsWithLock(const Context & context, Settings & settings, const std::lock_guard<ContextSharedMutex> &)
{
    const auto type = context.getApplicationType();
    if (type == Context::ApplicationType::LOCAL || type == Context::ApplicationType::SERVER)
        doSettingsSanityCheckClamp(settings, getLogger("SettingsSanity"));
}

ALWAYS_INLINE inline void contextSanityClampSettings(const Context & context, Settings & settings)
{
    const auto type = context.getApplicationType();
    if (type == Context::ApplicationType::LOCAL || type == Context::ApplicationType::SERVER)
        doSettingsSanityCheckClamp(settings, getLogger("SettingsSanity"));
}
}

template <typename... Args>
void Context::checkAccessImpl(const Args &... args) const
{
    return getAccess()->checkAccess(args...);
}

void Context::checkAccess(const AccessFlags & flags) const { checkAccessImpl(flags); }
void Context::checkAccess(const AccessFlags & flags, std::string_view database) const { checkAccessImpl(flags, database); }
void Context::checkAccess(const AccessFlags & flags, std::string_view database, std::string_view table) const { checkAccessImpl(flags, database, table); }
void Context::checkAccess(const AccessFlags & flags, std::string_view database, std::string_view table, std::string_view column) const { checkAccessImpl(flags, database, table, column); }
void Context::checkAccess(const AccessFlags & flags, std::string_view database, std::string_view table, const std::vector<std::string_view> & columns) const { checkAccessImpl(flags, database, table, columns); }
void Context::checkAccess(const AccessFlags & flags, std::string_view database, std::string_view table, const Strings & columns) const { checkAccessImpl(flags, database, table, columns); }
void Context::checkAccess(const AccessFlags & flags, const StorageID & table_id) const { checkAccessImpl(flags, table_id.getDatabaseName(), table_id.getTableName()); }
void Context::checkAccess(const AccessFlags & flags, const StorageID & table_id, std::string_view column) const { checkAccessImpl(flags, table_id.getDatabaseName(), table_id.getTableName(), column); }
void Context::checkAccess(const AccessFlags & flags, const StorageID & table_id, const std::vector<std::string_view> & columns) const { checkAccessImpl(flags, table_id.getDatabaseName(), table_id.getTableName(), columns); }
void Context::checkAccess(const AccessFlags & flags, const StorageID & table_id, const Strings & columns) const { checkAccessImpl(flags, table_id.getDatabaseName(), table_id.getTableName(), columns); }
void Context::checkAccess(const AccessRightsElement & element) const { checkAccessImpl(element); }
void Context::checkAccess(const AccessRightsElements & elements) const { checkAccessImpl(elements); }

std::shared_ptr<const ContextAccessWrapper> Context::getAccess() const
{
    /// A helper function to collect parameters for calculating access rights, called with Context::getLocalSharedLock() acquired.
    auto get_params = [this]()
    {
        /// If setUserID() was never called then this must be the global context with the full access.
        bool full_access = !user_id;

        /// The row policies of the initial user are added to the row policies of the current user. The initiator of
        /// a secondary query also forwards the current roles of the initial user (after `SET ROLE`); if the initial user
        /// is the current user, the query still runs with the default roles of the user on a connection without
        /// an interserver secret, so the row policies of the forwarded roles are needed then too.
        /// In the query of a `SQL SECURITY DEFINER` view only the first condition applies: it runs as its definer, as on the initiator.
        std::optional<UUID> initial_user_id;
        if (client_info.initial_user != client_info.current_user
            || (client_info.query_kind == ClientInfo::QueryKind::SECONDARY_QUERY && client_info.current_roles.has_value()
                && !is_sql_security_overridden_body))
            initial_user_id = getAccessControl().find<User>(client_info.initial_user);

        return ContextAccessParams{
            user_id, full_access, /* use_default_roles= */ false, current_roles, external_roles, authentication_grants, *settings, current_database, client_info, initial_user_id,
            replay_named_collection_rights};
    };

    /// Check if the current access rights are still valid, otherwise get parameters for recalculating access rights.
    std::optional<ContextAccessParams> params;

    {
        SharedLockGuard lock(mutex);
        if (access && !need_recalculate_access)
            return std::make_shared<const ContextAccessWrapper>(access, shared_from_this()); /// No need to recalculate access rights.
    }

    {
        /// NOTE: We cannot just use SharedLockGuard here because we may need to write `need_recalculate_access`.
        std::lock_guard lock(mutex);

        /// Re-check after upgrading to exclusive lock - another thread may have already recalculated.
        if (access && !need_recalculate_access)
            return std::make_shared<const ContextAccessWrapper>(access, shared_from_this()); /// No need to recalculate access rights.

        params.emplace(get_params());

        if (access && (access->getParams() == *params))
        {
            need_recalculate_access = false;
            return std::make_shared<const ContextAccessWrapper>(access, shared_from_this()); /// No need to recalculate access rights.
        }
    }

    /// Calculate new access rights according to the collected parameters.
    /// NOTE: AccessControl::getContextAccess() may require some IO work, so Context::getLocalLock()
    ///       and Context::getGlobalLock() must be unlocked while we're doing this.
    auto res = getAccessControl().getContextAccess(*params);

    {
        /// If the parameters of access rights were not changed while we were calculated them
        /// then we store the new access rights in the Context to allow reusing it later.
        std::lock_guard lock(mutex);
        if (get_params() == *params)
        {
            access = res;
            need_recalculate_access = false;
        }
    }

    return std::make_shared<const ContextAccessWrapper>(res, shared_from_this());
}

RowPolicyFilterPtr Context::getRowPolicyFilter(const String & database, const String & table_name, RowPolicyFilterType filter_type) const
{
    return getAccess()->getRowPolicyFilter(database, table_name, filter_type);
}

bool Context::hasRestrictingRowPolicyFilter(RowPolicyFilterType filter_type) const
{
    return getAccess()->hasRestrictingRowPolicyFilter(filter_type);
}


std::shared_ptr<const EnabledQuota> Context::getQuota() const
{
    return getAccess()->getQuota();
}


std::vector<QuotaUsage> Context::getQuotaUsages() const
{
    return getAccess()->getQuotaUsages();
}

void Context::setCurrentProfileWithLock(const String & profile_name, bool check_constraints, const std::lock_guard<ContextSharedMutex> & lock)
{
    try
    {
        UUID profile_id = getAccessControl().getID<SettingsProfile>(profile_name);
        setCurrentProfileWithLock(profile_id, check_constraints, lock);
    }
    catch (Exception & e)
    {
        e.addMessage(", while trying to set settings profile {}", profile_name);
        throw;
    }
}

void Context::setCurrentProfileWithLock(const UUID & profile_id, bool check_constraints, const std::lock_guard<ContextSharedMutex> & lock)
{
    if (check_constraints)
    {
        /// Check the profile's settings against current constraints before resolving, because after
        /// resolving the parent_profile references are already expanded and checkSettingsConstraints
        /// would not see them. The profile replaces this context's settings, so every user is bound by
        /// its constraints, even one defined in the server config; only a context without a user is trusted.
        SettingsProfileElements elements;
        elements.emplace_back().parent_profile = profile_id;
        getSettingsConstraintsAndCurrentProfilesWithLock()->constraints.check(
            *settings, elements, SettingSource::PROFILE, /* skip_config_defined_profiles= */ false,
            /* actor_is_config_defined= */ !user_id);
    }
    auto profile_info = getAccessControl().getSettingsProfileInfo(profile_id);
    setCurrentProfilesWithLock(*profile_info, /* check_constraints= */ false, lock);
}

void Context::setCurrentProfilesWithLock(const SettingsProfilesInfo & profiles_info, bool check_constraints, const std::lock_guard<ContextSharedMutex> & lock)
{
    if (check_constraints)
        checkSettingsConstraintsWithLock(profiles_info.settings, SettingSource::PROFILE);
    /// Installed first, so that a `compatibility` the profile sets is restricted by the constraints of the profile.
    settings_constraints_and_current_profiles = profiles_info.getConstraintsAndProfileIDs(settings_constraints_and_current_profiles);
    applySettingsChangesWithLock(profiles_info.settings, lock);
    /// The new constraints decide anew what a `compatibility` set before may change.
    if (!profiles_info.settings.tryGet(COMPATIBILITY_SETTING_NAME) && !(*settings)[Setting::compatibility].value.empty())
    {
        settings->set(COMPATIBILITY_SETTING_NAME, (*settings)[Setting::compatibility].value);
        restrictSettingsChangedByCompatibilityWithLock(lock);
    }
    contextSanityClampSettingsWithLock(*this, *settings, lock);
}

void Context::restrictSettingsChangedByCompatibilityWithLock(const std::lock_guard<ContextSharedMutex> &)
{
    if (!settings->hasSettingsChangedByCompatibility())
        return;
    auto constraints_and_profiles = getSettingsConstraintsAndCurrentProfilesWithLock();
    const auto & constraints = constraints_and_profiles->constraints;
    if (!constraints.restrictsCompatibility())
        return;
    settings->resetSettingsChangedByCompatibility(
        [&](std::string_view name, const Field & value) { return constraints.allowsValueFromCompatibility(name, value); });
}

void Context::setCurrentProfile(const String & profile_name, bool check_constraints)
{
    std::lock_guard lock(mutex);
    setCurrentProfileWithLock(profile_name, check_constraints, lock);
}

void Context::setCurrentProfile(const UUID & profile_id, bool check_constraints)
{
    std::lock_guard lock(mutex);
    setCurrentProfileWithLock(profile_id, check_constraints, lock);
}

void Context::setCurrentProfiles(const SettingsProfilesInfo & profiles_info, bool check_constraints)
{
    std::lock_guard lock(mutex);
    setCurrentProfilesWithLock(profiles_info, check_constraints, lock);
}

UUIDs Context::getCurrentProfiles() const
{
    SharedLockGuard lock(mutex);
    if (!settings_constraints_and_current_profiles)
        return {};
    return settings_constraints_and_current_profiles->current_profiles;
}

UUIDs Context::getEnabledProfiles() const
{
    SharedLockGuard lock(mutex);
    if (!settings_constraints_and_current_profiles)
        return {};
    return settings_constraints_and_current_profiles->enabled_profiles;
}


ResourceManagerPtr Context::getResourceManager() const
{
    callOnce(shared->resource_manager_initialized, [&] {
        shared->resource_manager = createResourceManager(getGlobalContext());
    });

    return shared->resource_manager;
}

namespace
{
    /// Maps every resource to an empty ResourceLink, so a query using it is exempt from all workload
    /// scheduling (query-slot and memory-reservation admission, CPU and IO) and never throws on an
    /// unknown workload. Stateless, so a single shared instance serves every exempt query.
    class ExemptClassifier : public IClassifier
    {
    public:
        bool has(const String &) override { return false; }
        ResourceLink get(const String &) override { return {}; }
        [[nodiscard]] WorkloadSettings getWorkloadSettings(const String &) const override { return {}; }
    };
}

ClassifierPtr Context::getWorkloadClassifier() const
{
    return getSchedulingGroup()->getClassifier();
}

QuerySchedulingGroupPtr Context::getSchedulingGroup() const
{
    // A copy of a query context (e.g. the context of a subquery) is a part of that query.
    if (auto query_context_ptr = query_context.lock(); query_context_ptr && query_context_ptr.get() != this)
        return query_context_ptr->getSchedulingGroup();

    const auto & query_settings = getSettingsRef();
    // Pass the query's scheduling settings so the classifier can build this query's scheduling
    // context. `throw_on_unknown_workload` is read here (not under `mutex`) to avoid locking the
    // shared mutex under `mutex`.
    ClassifierSettings settings{
        .throw_on_unknown_workload = getThrowOnUnknownWorkload(),
        .weight = query_settings[Setting::weight],
        .weight_lowering_factor = query_settings[Setting::weight_lowering_factor],
        .weight_lowering_age_seconds = query_settings[Setting::weight_lowering_age_seconds],
        .weight_lowering_cpu_seconds = query_settings[Setting::weight_lowering_cpu_seconds],
        .weight_lowering_io_bytes = query_settings[Setting::weight_lowering_io_bytes],
        .priority = Priority{query_settings[Setting::workload_priority]},
    };
    const String workload = query_settings[Setting::workload];
    std::lock_guard lock(mutex);
    // NOTE: Workload cannot be changed after query start, and getSchedulingGroup() should not be called before proper `workload` is set
    if (!scheduling_group)
    {
        if (parent_scheduling_group)
            scheduling_group = parent_scheduling_group;
        else if (is_metadata_query)
        {
            static const ClassifierPtr metadata_exempt_classifier = std::make_shared<ExemptClassifier>();
            scheduling_group = std::make_shared<QuerySchedulingGroup>(metadata_exempt_classifier);
        }
        else
            scheduling_group = std::make_shared<QuerySchedulingGroup>(getResourceManager()->acquire(workload, settings));
    }
    return scheduling_group;
}

void Context::setParentSchedulingGroup(QuerySchedulingGroupPtr group)
{
    std::lock_guard lock(mutex);
    chassert(!scheduling_group);
    parent_scheduling_group = std::move(group);
}

void Context::setMetadataQuery()
{
    std::lock_guard lock(mutex);
    is_metadata_query = true;
}

void Context::releaseQuerySlot() const
{
    if (auto elem = getProcessListElementSafe())
        elem->releaseQuerySlot();
}

String Context::getMergeWorkload() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->merge_workload;
}

void Context::setMergeWorkload(const String & value)
{
    std::lock_guard lock(shared->mutex);
    shared->merge_workload = value;
}

String Context::getLicenseFile() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->license_file;
}

void Context::setLicenseFile(const String & value)
{
    std::lock_guard lock(shared->mutex);
    shared->license_file = value;
}


bool Context::getShowLicenseExpirationWarnings() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->show_license_expiration_warnings;
}

void Context::setShowLicenseExpirationWarnings(bool value)
{
    std::lock_guard lock(shared->mutex);
    shared->show_license_expiration_warnings = value;
}

String Context::getMutationWorkload() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->mutation_workload;
}

void Context::setMutationWorkload(const String & value)
{
    std::lock_guard lock(shared->mutex);
    shared->mutation_workload = value;
}

bool Context::getThrowOnUnknownWorkload() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->throw_on_unknown_workload;
}

void Context::setThrowOnUnknownWorkload(bool value)
{
    std::lock_guard lock(shared->mutex);
    shared->throw_on_unknown_workload = value;
}

UInt64 Context::getCPUSlotQuantum() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->cpu_slot_quantum_ns;
}

UInt64 Context::getCPUSlotPreemptionTimeout() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->cpu_slot_preemption_timeout_ms;
}

void Context::setCPUSlotPreemption(UInt64 cpu_slot_quantum_ns, UInt64 cpu_slot_preemption_timeout_ms)
{
    std::lock_guard lock(shared->mutex);
    shared->cpu_slot_quantum_ns = cpu_slot_quantum_ns;
    shared->cpu_slot_preemption_timeout_ms = cpu_slot_preemption_timeout_ms;
}

bool Context::getCPUSlotParking() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->cpu_slot_parking;
}

void Context::setCPUSlotParking(bool cpu_slot_parking)
{
    std::lock_guard lock(shared->mutex);
    shared->cpu_slot_parking = cpu_slot_parking;
}

UInt64 Context::getConcurrentThreadsSoftLimitNum() const
{
    std::lock_guard lock(shared->mutex);
    return shared->concurrent_threads_soft_limit_num;
}

UInt64 Context::getConcurrentThreadsSoftLimitRatioToCores() const
{
    std::lock_guard lock(shared->mutex);
    return shared->concurrent_threads_soft_limit_ratio_to_cores;
}

String Context::getConcurrentThreadsScheduler() const
{
    std::lock_guard lock(shared->mutex);
    return shared->concurrent_threads_scheduler;
}

bool Context::getConcurrentThreadsLazyAllocation() const
{
    std::lock_guard lock(shared->mutex);
    return shared->concurrent_threads_lazy_allocation;
}

std::pair<UInt64, String> Context::setConcurrentThreadsSoftLimit(UInt64 num, UInt64 ratio_to_cores, const String & scheduler, bool lazy_allocation)
{
    std::lock_guard lock(shared->mutex);

    // Set the scheduler
    bool ok = ConcurrencyControl::instance().setScheduler(scheduler);
    if (ok)
        shared->concurrent_threads_scheduler = scheduler;
    else
        LOG_ERROR(shared->log, "Invalid value '{}' is set for the server setting 'concurrent_threads_scheduler'. Scheduler was not changed.", scheduler);

    // Emergency revert lever for lazy slot allocation.
    ConcurrencyControl::instance().setLazyAllocation(lazy_allocation);
    shared->concurrent_threads_lazy_allocation = lazy_allocation;

    // Set the limit
    SlotCount concurrent_threads_soft_limit = UnlimitedSlots;
    if (num > 0 && num < concurrent_threads_soft_limit)
        concurrent_threads_soft_limit = num;
    if (ratio_to_cores > 0)
    {
        auto value = ratio_to_cores * getNumberOfCPUCoresToUse();
        if (value > 0 && value < concurrent_threads_soft_limit)
            concurrent_threads_soft_limit = value;
    }
    ConcurrencyControl::instance().setMaxConcurrency(concurrent_threads_soft_limit);
    shared->concurrent_threads_soft_limit_num = num;
    shared->concurrent_threads_soft_limit_ratio_to_cores = ratio_to_cores;
    return { concurrent_threads_soft_limit, ConcurrencyControl::instance().getScheduler() };
}


Scalars Context::getScalars() const
{
    std::lock_guard lock(mutex);
    Scalars res;
    for (const auto & [name, entry] : scalars)
        res.emplace(name, entry.block);
    return res;
}


Block Context::getScalar(const String & name) const
{
    std::lock_guard lock(mutex);

    auto it = scalars.find(name);
    if (scalars.end() == it)
    {
        // This should be a logical error, but it fails the sql_fuzz test too
        // often, so 'bad arguments' for now.
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Scalar {} doesn't exist (internal bug)", backQuoteIfNeed(name));
    }
    return it->second.block;
}

std::optional<Block> Context::tryGetSpecialScalar(const String & name) const
{
    std::lock_guard lock(mutex);
    auto it = special_scalars.find(name);
    if (special_scalars.end() == it)
        return std::nullopt;
    return it->second;
}

Tables Context::getExternalTables() const
{
    if (isGlobalContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Global context cannot have external tables");

    SharedLockGuard lock(mutex);

    Tables res;
    for (const auto & table : external_tables_mapping)
        res[table.first] = table.second->getTable();

    auto query_context_ptr = query_context.lock();
    auto session_context_ptr = session_context.lock();
    if (query_context_ptr && query_context_ptr.get() != this)
    {
        Tables buf = query_context_ptr->getExternalTables();
        res.insert(buf.begin(), buf.end());
    }
    else if (session_context_ptr && session_context_ptr.get() != this)
    {
        Tables buf = session_context_ptr->getExternalTables();
        res.insert(buf.begin(), buf.end());
    }
    return res;
}


void Context::addExternalTable(const String & table_name, TemporaryTableHolder && temporary_table)
{
    addExternalTable(table_name, std::make_shared<TemporaryTableHolder>(std::move(temporary_table)));
}

void Context::updateExternalTable(const String & table_name, TemporaryTableHolder && temporary_table)
{
    updateExternalTable(table_name, std::make_shared<TemporaryTableHolder>(std::move(temporary_table)));
}

void Context::addOrUpdateExternalTable(const String & table_name, TemporaryTableHolder && temporary_table)
{
    addOrUpdateExternalTable(table_name, std::make_shared<TemporaryTableHolder>(std::move(temporary_table)));
}

void Context::addExternalTable(const String & table_name, std::shared_ptr<TemporaryTableHolder> temporary_table)
{
    if (isGlobalContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Global context cannot have external tables");

    std::lock_guard lock(mutex);
    if (external_tables_mapping.contains(table_name))
        throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Temporary table {} already exists", backQuoteIfNeed(table_name));

    external_tables_mapping.emplace(table_name, std::move(temporary_table));
}

void Context::updateExternalTable(const String & table_name, std::shared_ptr<TemporaryTableHolder> temporary_table)
{
    if (isGlobalContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Global context cannot have external tables");

    std::lock_guard lock(mutex);
    auto it = external_tables_mapping.find(table_name);
    if (it == external_tables_mapping.end())
        throw Exception(ErrorCodes::UNKNOWN_TABLE, "Temporary table {} doesn't exist", backQuoteIfNeed(table_name));

    it->second = std::move(temporary_table);
}

void Context::addOrUpdateExternalTable(const String & table_name, std::shared_ptr<TemporaryTableHolder> temporary_table)
{
    if (isGlobalContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Global context cannot have external tables");

    std::lock_guard lock(mutex);
    auto [it, inserted] = external_tables_mapping.emplace(table_name, temporary_table);
    if (!inserted)
        it->second = std::move(temporary_table);
}

std::shared_ptr<TemporaryTableHolder> Context::findExternalTable(const String & table_name) const
{
    if (isGlobalContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Global context cannot have external tables");

    std::shared_ptr<TemporaryTableHolder> holder;
    {
        SharedLockGuard lock(mutex);
        auto iter = external_tables_mapping.find(table_name);
        if (iter == external_tables_mapping.end())
            return {};
        holder = iter->second;
    }
    return holder;
}

std::shared_ptr<TemporaryTableHolder> Context::removeExternalTable(const String & table_name)
{
    if (isGlobalContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Global context cannot have external tables");

    std::shared_ptr<TemporaryTableHolder> holder;
    {
        std::lock_guard lock(mutex);
        auto iter = external_tables_mapping.find(table_name);
        if (iter == external_tables_mapping.end())
            return {};
        holder = iter->second;
        external_tables_mapping.erase(iter);
    }
    return holder;
}

SessionQueryIdsHistory & Context::getSessionQueryIdsHistory() const
{
    /// in session context so the history persists across queries
    if (auto session_ctx = session_context.lock(); session_ctx && session_ctx.get() != this)
        return session_ctx->getSessionQueryIdsHistory();

    std::lock_guard lock(mutex);
    if (!session_query_ids_history)
        session_query_ids_history = std::make_shared<SessionQueryIdsHistory>();
    return *session_query_ids_history;
}

HypotheticalObjectStore & Context::getHypotheticalObjectStore() const
{
    /// in session context so the store persists across queries
    if (auto session_ctx = session_context.lock(); session_ctx && session_ctx.get() != this)
        return session_ctx->getHypotheticalObjectStore();

    std::lock_guard lock(mutex);
    if (!hypothetical_object_store)
        hypothetical_object_store = std::make_shared<HypotheticalObjectStore>();
    return *hypothetical_object_store;
}

bool Context::tryAddHypotheticalObjectInValidation(const String & object) const
{
    std::lock_guard lock(mutex);
    if (std::ranges::contains(hypothetical_objects_in_validation, object))
        return false;
    hypothetical_objects_in_validation.push_back(object);
    return true;
}

void Context::removeHypotheticalObjectInValidation(const String & object) const
{
    std::lock_guard lock(mutex);
    std::erase(hypothetical_objects_in_validation, object);
}

std::vector<String> Context::getHypotheticalObjectsInValidation() const
{
    std::lock_guard lock(mutex);
    return hypothetical_objects_in_validation;
}


void Context::addScalar(const String & name, const Block & block)
{
    if (isGlobalContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Global context cannot have scalars");

    std::lock_guard lock(mutex);
    /// A server-computed value overrides any client-supplied one of the same name and is trusted.
    scalars[name] = ScalarEntry{block, /*from_client=*/ false};
}


void Context::addClientScalar(const String & name, const Block & block)
{
    if (isGlobalContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Global context cannot have scalars");

    std::lock_guard lock(mutex);
    scalars[name] = ScalarEntry{block, /*from_client=*/ true};
}


void Context::addSpecialScalar(const String & name, const Block & block)
{
    if (isGlobalContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Global context cannot have local scalars");

    std::lock_guard lock(mutex);
    special_scalars[name] = block;
}


bool Context::hasScalar(const String & name) const
{
    if (isGlobalContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Global context cannot have scalars");

    std::lock_guard lock(mutex);
    return scalars.contains(name);
}

bool Context::hasComputedScalar(const String & name) const
{
    if (isGlobalContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Global context cannot have scalars");

    std::lock_guard lock(mutex);
    auto it = scalars.find(name);
    return it != scalars.end() && !it->second.from_client;
}

void Context::addQueryAccessInfo(
    const StorageID & table_id,
    const Names & column_names)
{
    addQueryAccessInfo(backQuoteIfNeed(table_id.getDatabaseName()), table_id.getFullTableName(), column_names);
}

std::shared_ptr<ContextTimeSeriesTagsCollector> Context::getTimeSeriesTagsCollector()
{
    {
        SharedLockGuard lock(mutex);
        if (time_series_tags_collector)
            return time_series_tags_collector;
    }
    std::lock_guard lock(mutex);
    if (!time_series_tags_collector)
        time_series_tags_collector = std::make_shared<ContextTimeSeriesTagsCollector>();
    return time_series_tags_collector;
}

std::shared_ptr<const ContextTimeSeriesTagsCollector> Context::getTimeSeriesTagsCollector() const
{
    return const_cast<Context *>(this)->getTimeSeriesTagsCollector();
}

bool Context::hasTimeSeriesTagsCollector() const
{
    SharedLockGuard lock(mutex);
    return time_series_tags_collector != nullptr;
}


void Context::addQueryAccessInfo(
    const String & quoted_database_name,
    const String & full_quoted_table_name,
    const Names & column_names)
{
    if (isGlobalContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Global context cannot have query access info");

    std::lock_guard lock(query_access_info->mutex);
    query_access_info->databases.emplace(quoted_database_name);
    query_access_info->tables.emplace(full_quoted_table_name);

    for (const auto & column_name : column_names)
        query_access_info->columns.emplace(full_quoted_table_name + "." + backQuoteIfNeed(column_name));
}

void Context::removeQueryAccessInfoTable(const String & full_quoted_table_name)
{
    if (isGlobalContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Global context cannot have query access info");

    std::lock_guard lock(query_access_info->mutex);
    query_access_info->tables.erase(full_quoted_table_name);

    /// Also drop any columns recorded under this table. The internal temporary table is normally recorded
    /// without columns, so this is defensive.
    const String prefix = full_quoted_table_name + ".";
    std::erase_if(query_access_info->columns, [&](const String & column) { return column.starts_with(prefix); });
}

void Context::addQueryAccessInfo(const Names & partition_names)
{
    if (isGlobalContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Global context cannot have query access info");

    std::lock_guard<std::mutex> lock(query_access_info->mutex);
    for (const auto & partition_name : partition_names)
        query_access_info->partitions.emplace(partition_name);
}

void Context::addUsedDataSkippingIndex(const StorageID & storage_id, const String & index_name)
{
    if (isGlobalContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Global context cannot have query access info");

    std::lock_guard<std::mutex> lock(query_access_info->mutex);
    query_access_info->data_skipping_indices.emplace(fmt::format("{}.{}", storage_id.getFullTableName(), backQuoteIfNeed(index_name)));
}

void Context::addViewAccessInfo(const String & view_name)
{
    if (isGlobalContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Global context cannot have view access info");

    std::lock_guard<std::mutex> lock(query_access_info->mutex);
    query_access_info->views.emplace(view_name);
}

void Context::addSQLSecurityOverriddenBody(const StorageID & view_id, const ContextPtr & body_context, const ASTPtr & body_query)
{
    /// Only the context of a `DEFINER` / `NONE` body has a query context of its own.
    if (!body_context->hasQueryContext() || body_context->getQueryContext().get() == this)
        return;

    const auto hash = body_query->getTreeHash(/*ignore_aliases=*/ false);
    const std::pair<UInt64, UInt64> query_hash{hash.low64, hash.high64};
    auto user = body_context->getUserName();
    auto current_database = body_context->getCurrentDatabase();
    auto body_query_context = body_context->getQueryContext();

    std::lock_guard lock(query_access_info->mutex);
    auto & bodies = query_access_info->sql_security_overridden_bodies;
    for (const auto & body : bodies)
    {
        if (body->query_hash == query_hash && body->user == user && StorageID::DatabaseAndTableNameEqual{}(body->view, view_id))
        {
            body_query_context->setQueryAccessInfo(body->access_info);
            return;
        }
    }
    bodies.push_back(std::make_shared<const SQLSecurityOverriddenBody>(SQLSecurityOverriddenBody{
        .view = view_id, .query_hash = query_hash, .user = std::move(user), .current_database = std::move(current_database),
        .query = body_query, .access_info = body_query_context->getQueryAccessInfoPtr()}));
}

void Context::addUsedRowPolicy(const String & policy_name)
{
    if (isGlobalContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Global context cannot have used row policies info");

    std::lock_guard<std::mutex> lock(query_access_info->mutex);
    query_access_info->row_policies.emplace(policy_name);
}

void Context::addQueryAccessInfo(const QualifiedProjectionName & qualified_projection_name)
{
    if (!qualified_projection_name)
        return;

    if (isGlobalContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Global context cannot have query access info");

    std::lock_guard<std::mutex> lock(query_access_info->mutex);
    query_access_info->projections.emplace(fmt::format(
        "{}.{}", qualified_projection_name.storage_id.getFullTableName(), backQuoteIfNeed(qualified_projection_name.projection_name)));
}

Context::QueryFactoriesInfo Context::getQueryFactoriesInfo() const
{
    return query_factories_info;
}

namespace
{
    /// Set on threads that are reading factory metadata for introspection (e.g. system.functions
    /// fillData), so that resolving every function — and the helper functions they construct
    /// internally — does not record entries in query_log.used_functions for the user's query.
    thread_local bool suppress_query_factories_info = false;
}

Context::SuppressQueryFactoriesInfoScope::SuppressQueryFactoriesInfoScope()
    : prev(suppress_query_factories_info)
{
    suppress_query_factories_info = true;
}

Context::SuppressQueryFactoriesInfoScope::~SuppressQueryFactoriesInfoScope()
{
    suppress_query_factories_info = prev;
}

void Context::addDistributedPlanLocalObject(DistributedPlanLocalObject::Kind kind, const String & name) const
{
    /// Reading `system.functions` creates the resolver of every function to list its properties, which for `regionTo*`
    /// touches the embedded dictionaries; that enumeration is not a use by the query, so it runs under
    /// `SuppressQueryFactoriesInfoScope`, the same guard that keeps it out of `query_log.used_functions`. A context that
    /// was not copied from a query context has no record.
    if (suppress_query_factories_info || !distributed_plan_local_object)
        return;
    distributed_plan_local_object->add(kind, name);
}

std::shared_ptr<const DistributedPlanLocalObject> Context::getDistributedPlanLocalObject() const
{
    return distributed_plan_local_object;
}

void Context::shareDistributedPlanLocalObject(const Context & from)
{
    if (from.distributed_plan_local_object)
        distributed_plan_local_object = from.distributed_plan_local_object;
}

void Context::forkDistributedPlanLocalObject()
{
    if (!distributed_plan_local_object)
        return;
    auto own = std::make_shared<DistributedPlanLocalObject>();
    if (const auto entry = distributed_plan_local_object->get())
        own->add(entry->kind, entry->name);
    distributed_plan_local_object = std::move(own);
}

void Context::addQueryFactoriesInfo(QueryLogFactories factory_type, const String & created_object) const
{
    if (suppress_query_factories_info)
        return;

    if (isGlobalContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Global context cannot have query factories info");

    std::lock_guard lock(query_factories_info.mutex);

    switch (factory_type)
    {
        case QueryLogFactories::AggregateFunction:
            query_factories_info.aggregate_functions.emplace(created_object);
            break;
        case QueryLogFactories::AggregateFunctionCombinator:
            query_factories_info.aggregate_function_combinators.emplace(created_object);
            break;
        case QueryLogFactories::Database:
            query_factories_info.database_engines.emplace(created_object);
            break;
        case QueryLogFactories::DataType:
            query_factories_info.data_type_families.emplace(created_object);
            break;
        case QueryLogFactories::Dictionary:
            query_factories_info.dictionaries.emplace(created_object);
            break;
        case QueryLogFactories::Format:
            query_factories_info.formats.emplace(created_object);
            break;
        case QueryLogFactories::Function:
            query_factories_info.functions.emplace(created_object);
            break;
        case QueryLogFactories::Storage:
            query_factories_info.storages.emplace(created_object);
            break;
        case QueryLogFactories::TableFunction:
            query_factories_info.table_functions.emplace(created_object);
            break;
        case QueryLogFactories::ExecutableUserDefinedFunction:
            query_factories_info.executable_user_defined_functions.emplace(created_object);
            break;
        case QueryLogFactories::SQLUserDefinedFunction:
            query_factories_info.sql_user_defined_functions.emplace(created_object);
    }
}

void Context::addQueryPrivilegesInfo(const String & privilege, bool granted) const
{
    query_privileges_info->add(privilege, granted);
}

static bool findIdentifier(const ASTFunction * function)
{
    if (!function || !function->arguments)
        return false;
    if (const auto * arguments = function->arguments->as<ASTExpressionList>())
    {
        for (const auto & argument : arguments->children)
        {
            if (argument->as<ASTIdentifier>())
                return true;
            if (const auto * f = argument->as<ASTFunction>(); f && findIdentifier(f))
                return true;
        }
    }
    return false;
}

StoragePtr Context::executeTableFunction(const ASTPtr & table_expression, const ASTSelectQuery * select_query_hint)
{
    ASTFunction * function = assert_cast<ASTFunction *>(table_expression.get());
    /// Same split as the analyzer: a stored `` `db.view`(...) `` has no compound-name flag.
    auto [database_name, table_name] = extractDatabaseAndTableNameForParameterizedView(function->name, function->isCompoundName(), shared_from_this());

    StoragePtr table;
    if (!table_name.empty())
        table = DatabaseCatalog::instance().tryGetTable({database_name, table_name}, getQueryContext());
    /// A registered table function takes precedence over a view of the same name, as in `QueryAnalyzer::resolveTableFunction`.
    if (table && !TableFunctionFactory::instance().isTableFunctionName(function->name))
    {
        if (table.get()->isView() && table->as<StorageView>() && table->as<StorageView>()->isParameterizedView())
        {
            /// Substituting the parameters and analyzing the body report parts of the definition in their errors.
            getAccess()->checkAnyAccessToTable(database_name, table_name);
            auto view_metadata = table->getInMemoryMetadataPtr(getQueryContext(), false);
            auto query = view_metadata->getSelectQuery().inner_query->clone();
            NameToNameMap parameterized_view_values = analyzeFunctionParamValues(table_expression, getQueryContext());
            StorageView::replaceQueryParametersIfParameterizedView(query, parameterized_view_values);

            ASTCreateQuery create;
            create.set(create.select, query);

            /// The sample block must be analyzed under the view's SQL security context, not the
            /// invoker's (mirrors buildParameterizedViewStorage).
            auto sql_security = make_intrusive<ASTSQLSecurity>();
            sql_security->type = view_metadata->sql_security_type;
            if (view_metadata->definer)
                sql_security->definer = make_intrusive<ASTUserNameWithHost>(*view_metadata->definer);
            create.set(create.sql_security, sql_security);

            auto view_context = view_metadata->getSQLSecurityOverriddenContext(shared_from_this());
            /// The view body is stored SQL: read table names in it as written.
            view_context->setAllowCompoundTableIdentifierQualification(false);
            if (view_context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
                view_context->setSetting("enable_case_insensitive_syntax", false);
            if (hasQueryContext())
                getQueryContext()->addSQLSecurityOverriddenBody(table->getStorageID(), view_context, query);
            auto sample_block = InterpreterSelectQueryAnalyzer::getSampleBlock(query, view_context);
            auto res = std::make_shared<StorageView>(StorageID(database_name, table_name),
                                                     create,
                                                     ColumnsDescription(sample_block->getNamesAndTypesList()),
                                                     /* comment */ "",
                                                     /* is_parameterized_view */ true);
            res->startup();
            function->setPreferSubqueryToFunctionFormatting(true);
            return res;
        }
    }
    auto hash = table_expression->getTreeHash(/*ignore_aliases=*/ true);
    auto key = toString(hash);

    StoragePtr res;
    {
        std::lock_guard lock(table_function_results.mutex);
        res = table_function_results.tables[key];
    }

    if (!res)
    {
        TableFunctionPtr table_function_ptr;
        try
        {
            table_function_ptr = TableFunctionFactory::instance().get(table_expression, shared_from_this());
        }
        catch (Exception & e)
        {
            if (e.code() == ErrorCodes::UNKNOWN_FUNCTION)
            {
                e.addMessage(" or incorrect parameterized view");
            }
            throw;
        }

        uint64_t use_structure_from_insertion_table_in_table_functions
            = getSettingsRef()[Setting::use_structure_from_insertion_table_in_table_functions];
        if (select_query_hint && use_structure_from_insertion_table_in_table_functions && table_function_ptr->needStructureHint()
            && hasInsertionTableColumnsDescription())
        {
            const auto & insert_columns = *getInsertionTableColumnsDescription();

            const auto & insert_column_names = hasInsertionTableColumnNames() ? *getInsertionTableColumnNames() : insert_columns.getOrdinary().getNames();
            DB::ColumnsDescription structure_hint;
            NameToNameSetMap insertion_columns_by_hint_column;

            bool use_columns_from_insert_query = true;

            /// Insert table matches columns against SELECT expression by position, so we want to map
            /// insert table columns to table function columns through names from SELECT expression.

            auto insert_column_name_it = insert_column_names.begin();
            auto insert_column_names_end = insert_column_names.end();  /// end iterator of the range covered by possible asterisk
            auto virtual_column_names = table_function_ptr->getVirtualsToCheckBeforeUsingStructureHint();
            bool asterisk = false;
            const auto & expression_list = select_query_hint->select()->as<ASTExpressionList>()->children;
            auto expression = expression_list.begin();

            /// We want to go through SELECT expression list and correspond each expression to column in insert table
            /// which type will be used as a hint for the file structure inference.
            for (; expression != expression_list.end() && insert_column_name_it != insert_column_names_end; ++expression)
            {
                if (auto * identifier = (*expression)->as<ASTIdentifier>())
                {
                    if (!virtual_column_names.contains(identifier->name()))
                    {
                        if (asterisk)
                        {
                            if (use_structure_from_insertion_table_in_table_functions == 1)
                                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Asterisk cannot be mixed with column list in INSERT SELECT query.");

                            use_columns_from_insert_query = false;
                            break;
                        }

                        ColumnDescription column = insert_columns.get(*insert_column_name_it);
                        column.name = identifier->name();
                        /// Change ephemeral columns to default columns.
                        column.default_desc.kind = ColumnDefaultKind::Default;

                        /** The same column of the table function can be selected more than once,
                          * as in `INSERT INTO t (x, y) SELECT c, c FROM file(...)`.
                          * A source column has a single type, so the hint is usable only if all the
                          * insert table columns that it is mapped to agree on the type.
                          */
                        insertion_columns_by_hint_column[column.name].insert(*insert_column_name_it);
                        if (const auto * already_hinted = structure_hint.tryGet(column.name))
                        {
                            if (!already_hinted->type->equals(*column.type))
                            {
                                if (use_structure_from_insertion_table_in_table_functions == 1)
                                    throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                                        "Column {} is selected more than once in INSERT SELECT query, "
                                        "but the corresponding columns of the insert table have different types: {} and {}.",
                                        backQuote(column.name), already_hinted->type->getName(), column.type->getName());

                                use_columns_from_insert_query = false;
                                break;
                            }
                        }
                        else
                            structure_hint.add(std::move(column));
                    }

                    /// Once we hit asterisk we want to find end of the range covered by asterisk
                    /// contributing every further SELECT expression to the tail of insert structure
                    if (asterisk)
                        --insert_column_names_end;
                    else
                        ++insert_column_name_it;
                }
                else if ((*expression)->as<ASTAsterisk>())
                {
                    if (asterisk)
                    {
                        if (use_structure_from_insertion_table_in_table_functions == 1)
                            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Only one asterisk can be used in INSERT SELECT query.");

                        use_columns_from_insert_query = false;
                        break;
                    }
                    if (!structure_hint.empty())
                    {
                        if (use_structure_from_insertion_table_in_table_functions == 1)
                            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Asterisk cannot be mixed with column list in INSERT SELECT query.");

                        use_columns_from_insert_query = false;
                        break;
                    }

                    asterisk = true;
                }
                else if (auto * func = (*expression)->as<ASTFunction>())
                {
                    if (use_structure_from_insertion_table_in_table_functions == 2 && findIdentifier(func))
                    {
                        use_columns_from_insert_query = false;
                        break;
                    }

                    /// Once we hit asterisk we want to find end of the range covered by asterisk
                    /// contributing every further SELECT expression to the tail of insert structure
                    if (asterisk)
                        --insert_column_names_end;
                    else
                        ++insert_column_name_it;
                }
                else
                {
                    /// Once we hit asterisk we want to find end of the range covered by asterisk
                    /// contributing every further SELECT expression to the tail of insert structure
                    if (asterisk)
                        --insert_column_names_end;
                    else
                        ++insert_column_name_it;
                }
            }

            if (use_structure_from_insertion_table_in_table_functions == 2 && !asterisk)
            {
                /// For input function we should check if input format supports reading subset of columns.
                if (table_function_ptr->getName() == "input")
                    use_columns_from_insert_query = FormatFactory::instance().checkIfFormatSupportsSubsetOfColumns(getInsertFormat(), shared_from_this());
                else
                    use_columns_from_insert_query = table_function_ptr->supportsReadingSubsetOfColumns(shared_from_this());
            }

            if (use_columns_from_insert_query)
            {
                if (expression == expression_list.end())
                {
                    /// Append tail of insert structure to the hint
                    if (asterisk)
                    {
                        for (; insert_column_name_it != insert_column_names_end; ++insert_column_name_it)
                        {
                            ColumnDescription column = insert_columns.get(*insert_column_name_it);
                            /// Change ephemeral columns to default columns.
                            column.default_desc.kind = ColumnDefaultKind::Default;

                            insertion_columns_by_hint_column[column.name].insert(column.name);
                            structure_hint.add(std::move(column));
                        }
                    }

                    if (!structure_hint.empty())
                    {
                        removeMisboundDefaultsFromStructureHint(structure_hint, insertion_columns_by_hint_column, insert_columns);
                        table_function_ptr->setStructureHint(structure_hint);
                    }
                }
                else if (use_structure_from_insertion_table_in_table_functions == 1)
                    throw Exception(ErrorCodes::NUMBER_OF_COLUMNS_DOESNT_MATCH, "Number of columns in insert table less than required by SELECT expression.");
            }
        }

        res = table_function_ptr->execute(table_expression, shared_from_this(), table_function_ptr->getName());

        /// Since ITableFunction::parseArguments() may change table_expression, i.e.:
        ///
        ///     remote('127.1', system.one) -> remote('127.1', 'system.one'),
        ///
        auto new_hash = table_expression->getTreeHash(/*ignore_aliases=*/ true);

        std::lock_guard lock(table_function_results.mutex);
        table_function_results.tables[key] = res;
        if (hash != new_hash)
        {
            key = toString(new_hash);
            table_function_results.tables[key] = res;
        }
    }
    return res;
}

StoragePtr Context::executeTableFunction(
    const ASTPtr & table_expression,
    const TableFunctionPtr & table_function_ptr,
    const ContextPtr & execution_context)
{
    const auto hash = table_expression->getTreeHash(/*ignore_aliases=*/ true);
    const auto bare_key = toString(hash);
    auto key = bare_key;

    /// Incorporate a hash of the execution context's changed settings into the cache key.
    /// This ensures that:
    /// - identical table functions with the same effective settings are still reused from cache,
    /// - table functions with different settings get separate cache entries.
    {
        SipHash settings_hash;
        for (const auto & change : execution_context->getSettingsRef().changes())
        {
            settings_hash.update(change.name);
            applyVisitor(FieldVisitorHash(settings_hash), change.value);
        }
        key += '/' + toString(settings_hash.get128());
    }

    StoragePtr res;
    {
        std::lock_guard lock(table_function_results.mutex);
        res = table_function_results.tables[key];
        /// Also check the bare key (without settings suffix) for compatibility with
        /// the other overload of executeTableFunction. That overload is used in
        /// executeQuery.cpp to pre-create StorageInput for INSERT...SELECT with
        /// inline data, and it caches the result under the bare AST hash key.
        if (!res && key != bare_key)
            res = table_function_results.tables[bare_key];
    }

    if (!res)
    {
        res = table_function_ptr->execute(table_expression, execution_context, table_function_ptr->getName());
        std::lock_guard lock(table_function_results.mutex);
        /// In case of race, another thread might have inserted a result already.
        /// We just overwrite it since both should be equivalent.
        table_function_results.tables[key] = res;
    }

    return res;
}


StoragePtr Context::buildParameterizedViewStorage(const String & database_name, const String & table_name, const NameToNameMap & param_values) const
{
    if (table_name.empty())
        return nullptr;

    StoragePtr original_view = DatabaseCatalog::instance().tryGetTable({database_name, table_name}, getQueryContext());
    if (!original_view || !original_view->isView())
        return nullptr;
    auto * storage_view = original_view->as<StorageView>();
    if (!storage_view || !storage_view->isParameterizedView())
        return nullptr;

    getAccess()->checkAnyAccessToTable(database_name, table_name);

    auto original_view_metadata = original_view->getInMemoryMetadataPtr(getQueryContext(), false);
    auto query = original_view_metadata->getSelectQuery().inner_query->clone();
    StorageView::replaceQueryParametersIfParameterizedView(query, param_values);

    ASTCreateQuery create;
    create.set(create.select, query);

    auto sql_security = make_intrusive<ASTSQLSecurity>();
    sql_security->type = original_view_metadata->sql_security_type;
    if (original_view_metadata->definer)
        sql_security->definer = make_intrusive<ASTUserNameWithHost>(*original_view_metadata->definer);
    create.set(create.sql_security, sql_security);

    auto view_context = original_view_metadata->getSQLSecurityOverriddenContext(shared_from_this());
    /// The view body is stored SQL: read table names in it as written.
    view_context->setAllowCompoundTableIdentifierQualification(false);
    if (view_context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
        view_context->setSetting("enable_case_insensitive_syntax", false);
    if (hasQueryContext())
        getQueryContext()->addSQLSecurityOverriddenBody(original_view->getStorageID(), view_context, query);
    auto sample_block = InterpreterSelectQueryAnalyzer::getSampleBlock(query, view_context);
    auto res = std::make_shared<StorageView>(StorageID(database_name, table_name),
                                                create,
                                                ColumnsDescription(sample_block->getNamesAndTypesList()),
            /* comment */ "",
            /* is_parameterized_view */ true);
    res->startup();
    return res;
}


void Context::addViewSource(const StoragePtr & storage)
{
    if (view_source)
        throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Temporary view source storage {} already exists.",
            backQuoteIfNeed(view_source->getName()));
    view_source = storage;
}


StoragePtr Context::getViewSource() const
{
    return view_source;
}


void Context::clearViewSource()
{
    view_source.reset();
}

bool Context::ignoresAdditionalTableFilters(const IStorage & storage) const
{
    return view_source_ignores_additional_table_filters && &storage == view_source.get();
}

bool Context::displaySecretsInShowAndSelect() const
{
    return shared->server_settings[ServerSetting::display_secrets_in_show_and_select];
}

Settings Context::getSettingsCopy() const
{
    SharedLockGuard lock(mutex);
    return *settings;
}

namespace
{
bool isProfileChange(const SettingChange & change)
{
    return change.name == "profile";
}

/// Enforces the constraints on `changes` the way `applySettingsChanges` applies them: a `profile` change
/// installs a new constraint set for the changes after it. Each run of changes up to the next `profile`
/// change is enforced against the constraints in force before it, then applied together with that `profile`
/// change to a scratch copy of `context`, so a rejected list leaves `context` untouched. Returns the enforced list.
template <typename Enforce>
SettingsChanges enforceConstraintsAlongProfileChanges(const ContextPtr & context, const SettingsChanges & changes, Enforce && enforce)
{
    auto scratch_context = Context::createCopy(context);
    SettingsChanges enforced;
    for (auto begin = changes.begin(); begin != changes.end();)
    {
        auto profile = std::find_if(begin, changes.end(), isProfileChange);
        SettingsChanges segment(begin, profile);
        enforce(*scratch_context, segment);
        begin = profile;
        if (profile != changes.end())
        {
            segment.push_back(*profile);
            ++begin;
        }
        /// `setCurrentProfile` checks the profile's own settings against the constraints in force before it.
        scratch_context->applySettingsChanges(segment);
        enforced.insert(enforced.end(), segment.begin(), segment.end());
    }
    return enforced;
}
}

void Context::setSettings(const Settings & settings_)
{
    std::lock_guard lock(mutex);
    *settings = settings_;
    need_recalculate_access = true;
    contextSanityClampSettings(*this, *settings);
}

void Context::setSettingWithLock(std::string_view name, const String & value, const std::lock_guard<ContextSharedMutex> & lock)
{
    if (name == "profile")
    {
        setCurrentProfileWithLock(value, true /*check_constraints*/, lock);
        return;
    }
    settings->set(name, value);
    if (name == COMPATIBILITY_SETTING_NAME)
        restrictSettingsChangedByCompatibilityWithLock(lock);
    if (ContextAccessParams::dependsOnSettingName(name))
        need_recalculate_access = true;
    contextSanityClampSettingsWithLock(*this, *settings, lock);
}

void Context::setSettingWithLock(std::string_view name, const Field & value, const std::lock_guard<ContextSharedMutex> & lock)
{
    if (name == "profile")
    {
        setCurrentProfileWithLock(value.safeGet<String>(), true /*check_constraints*/, lock);
        return;
    }
    settings->set(name, value);
    if (name == COMPATIBILITY_SETTING_NAME)
        restrictSettingsChangedByCompatibilityWithLock(lock);
    if (ContextAccessParams::dependsOnSettingName(name))
        need_recalculate_access = true;
}

void Context::applySettingChangeWithLock(const SettingChange & change, const std::lock_guard<ContextSharedMutex> & lock)
{
    try
    {
        /// `SET name` with no value only makes sense for a Bool setting, and the parser cannot tell:
        /// it does not know the settings schema. `setSettingWithLock` takes a name and a value, so
        /// the check has to happen here, where the change is still whole.
        settings->checkShorthandChange(change);
        setSettingWithLock(change.name, change.value, lock);
        /// Filters that a clause of the view's query sets, even to the value the caller has, are the view's own.
        if (change.name == "additional_table_filters")
            view_source_ignores_additional_table_filters = false;
        contextSanityClampSettingsWithLock(*this, *settings, lock);
        reportObsoleteSettingChange(change);
    }
    catch (Exception & e)
    {
        e.addMessage(fmt::format(
                         "in attempt to set the value of setting '{}' to {}",
                         change.name, applyVisitor(FieldVisitorToString(), change.value)));
        throw;
    }
}

void Context::reportObsoleteSettingChange(const SettingChange & change) const
{
    /// A `merge_tree_`-prefixed name refers to a `MergeTreeSettings` setting, which has its own tier.
    if (settingGetTier(change.name) != SettingsTierType::OBSOLETE)
        return;
    reportObsoleteSettingUse(change.name, applyVisitor(FieldVisitorToString(), change.value));
}

void Context::reportObsoleteSettingsReset(const std::vector<String> & names) const
{
    for (const auto & name : names)
        if (settingGetTier(name) == SettingsTierType::OBSOLETE)
            reportObsoleteSettingUse(name, "DEFAULT");
}

void Context::reportObsoleteSettingUse(const String & name, const String & new_value) const
{
    /// The client refuses obsolete settings on its command line. Besides, it applies the settings of the user's
    /// profile it receives from the server (`apply_settings_from_server`), and the server reports them itself.
    if (getApplicationType() == ApplicationType::CLIENT)
        return;

    /// The initiator of a distributed query sends its changed settings on (and always sends some obsolete ones,
    /// such as `allow_experimental_analyzer`, for compatibility with older servers). The initiator reports them itself.
    if (client_info.query_kind == ClientInfo::QueryKind::SECONDARY_QUERY)
        return;

    {
        std::lock_guard lock(shared->used_obsolete_settings_mutex);
        /// Log only the first use of each setting, so that a settings profile with an obsolete setting,
        /// which is applied to every session, does not flood the log.
        if (!shared->used_obsolete_settings.emplace(name).second)
            return;
    }

    /// Only the first use is logged, so sending it to the client would be arbitrary: the setting is shown to
    /// every user in `system.warnings` instead.
    CurrentThread::HideLogsFromClientScope hide_logs_from_client;
    LOG_WARNING(shared->log,
        "Obsolete setting `{}` is changed (to {}). It has no effect or must be defined in the server configuration instead, "
        "and it will be removed. Please remove it from queries, settings profiles and client configurations. "
        "Further uses of this setting will not be logged, but they are visible in the `Settings` column of `system.query_log`",
        name, new_value);
}

void Context::applySettingsChangesWithLock(const SettingsChanges & changes, const std::lock_guard<ContextSharedMutex>& lock)
{
    for (const SettingChange & change : changes)
        applySettingChangeWithLock(change, lock);
    applySettingsQuirks(*settings);
    adjustSettingsForMakeDistributedPlan(*settings);
}

void Context::setSetting(std::string_view name, const String & value)
{
    std::lock_guard lock(mutex);
    setSettingWithLock(name, value, lock);
}

void Context::setSetting(std::string_view name, const Field & value)
{
    std::lock_guard lock(mutex);
    setSettingWithLock(name, value, lock);
    contextSanityClampSettingsWithLock(*this, *settings, lock);
}

void Context::setServerSetting(std::string_view name, const Field & value)
{
    std::lock_guard lock(mutex);
    shared->server_settings.set(name, value);
}

void Context::applySettingChange(const SettingChange & change)
{
    try
    {
        settings->checkShorthandChange(change);
        setSetting(change.name, change.value);
        reportObsoleteSettingChange(change);
    }
    catch (Exception & e)
    {
        e.addMessage(fmt::format(
                         "in attempt to set the value of setting '{}' to {}",
                         change.name, applyVisitor(FieldVisitorToString(), change.value)));
        throw;
    }
}


void Context::applySettingsChanges(const SettingsChanges & changes)
{
    std::lock_guard lock(mutex);
    applySettingsChangesWithLock(changes, lock);
}

void Context::checkSettingsConstraintsWithLock(const AlterSettingsProfileElements & profile_elements, SettingSource source)
{
    /// `CREATE/ALTER USER/ROLE/PROFILE` by a config-defined admin is trusted to create looser configurations,
    /// but structural rules (readonly mode, source restrictions, `allow_feature_tier`) still apply; a
    /// SQL-defined actor must additionally satisfy the constraints it is bound by.
    getSettingsConstraintsAndCurrentProfilesWithLock()->constraints.check(
        *settings, profile_elements, source, /* actor_is_config_defined= */ isCurrentUserDefinedInConfigWithLock());
    if (getApplicationType() == ApplicationType::LOCAL || getApplicationType() == ApplicationType::SERVER)
        doSettingsSanityCheckClamp(*settings, getLogger("SettingsSanity"));
}

void Context::checkSettingsConstraintsWithLock(const SettingChange & change, SettingSource source)
{
    settings->checkShorthandChange(change);
    getSettingsConstraintsAndCurrentProfilesWithLock()->constraints.check(*settings, change, source);
    if (getApplicationType() == ApplicationType::LOCAL || getApplicationType() == ApplicationType::SERVER)
        doSettingsSanityCheckClamp(*settings, getLogger("SettingsSanity"));
}

void Context::checkSettingsConstraintsWithLock(const SettingsChanges & changes, SettingSource source)
{
    settings->checkShorthandChanges(changes);
    getSettingsConstraintsAndCurrentProfilesWithLock()->constraints.check(*settings, changes, source);
    if (getApplicationType() == ApplicationType::LOCAL || getApplicationType() == ApplicationType::SERVER)
        doSettingsSanityCheckClamp(*settings, getLogger("SettingsSanity"));
}

void Context::checkSettingsConstraintsWithLock(SettingsChanges & changes, SettingSource source)
{
    settings->checkShorthandChanges(changes);
    getSettingsConstraintsAndCurrentProfilesWithLock()->constraints.check(*settings, changes, source);
    if (getApplicationType() == ApplicationType::LOCAL || getApplicationType() == ApplicationType::SERVER)
        doSettingsSanityCheckClamp(*settings, getLogger("SettingsSanity"));
}

void Context::clampToSettingsConstraintsWithLock(SettingsChanges & changes, SettingSource source)
{
    getSettingsConstraintsAndCurrentProfilesWithLock()->constraints.clamp(*settings, changes, source);
    if (getApplicationType() == ApplicationType::LOCAL || getApplicationType() == ApplicationType::SERVER)
        doSettingsSanityCheckClamp(*settings, getLogger("SettingsSanity"));
}

void Context::clampToSettingsConstraintsRejectingInvalidChangesWithLock(SettingsChanges & changes, SettingSource source)
{
    getSettingsConstraintsAndCurrentProfilesWithLock()->constraints.clampRejectingInvalidChanges(*settings, changes, source);
    if (getApplicationType() == ApplicationType::LOCAL || getApplicationType() == ApplicationType::SERVER)
        doSettingsSanityCheckClamp(*settings, getLogger("SettingsSanity"));
}

void Context::checkMergeTreeSettingsConstraintsWithLock(const MergeTreeSettings & merge_tree_settings, const SettingsChanges & changes) const
{
    getSettingsConstraintsAndCurrentProfilesWithLock()->constraints.check(merge_tree_settings, changes);
}

void Context::checkSettingsConstraints(const AlterSettingsProfileElements & profile_elements, SettingSource source)
{
    SharedLockGuard lock(mutex);
    checkSettingsConstraintsWithLock(profile_elements, source);
}

void Context::checkSettingsConstraintsForOverwrite(const std::vector<UUID> & ids, const AccessEntityUpdate & update) const
{
    const auto & access_control = getAccessControl();
    for (const auto & id : ids)
    {
        if (auto old_entity = access_control.tryRead(id))
            checkRemovedSettings(old_entity, update(old_entity, id));
    }
}

void Context::checkSettingsConstraintsForOverwrite(
    const std::vector<std::shared_ptr<const IAccessEntity>> & new_entities, const String & storage_name) const
{
    const auto & access_control = getAccessControl();
    for (const auto & new_entity : new_entities)
    {
        /// Only a same-name entity of the destination storage is replaced; one of a later storage is just hidden.
        std::shared_ptr<const IAccessStorage> storage = storage_name.empty()
            ? access_control.getStorageForInsertion(new_entity) : access_control.getStorageByName(storage_name);
        auto id = storage->find(new_entity->getType(), new_entity->getName());
        if (auto old_entity = id ? storage->tryRead(*id) : nullptr)
            checkRemovedSettings(old_entity, new_entity);
    }
}

void Context::checkRemovedSettings(const std::shared_ptr<const IAccessEntity> & old_entity, const std::shared_ptr<const IAccessEntity> & new_entity) const
{
    auto settings_of = [](const IAccessEntity & entity) -> const SettingsProfileElements &
    {
        if (const auto * user = typeid_cast<const User *>(&entity))
            return user->settings;
        if (const auto * role = typeid_cast<const Role *>(&entity))
            return role->settings;
        return typeid_cast<const SettingsProfile &>(entity).elements;
    };

    SharedLockGuard lock(mutex);
    /// A config-defined admin may drop constraints freely.
    if (isCurrentUserDefinedInConfigWithLock())
        return;
    getSettingsConstraintsAndCurrentProfilesWithLock()->constraints.checkRemovedSettings(settings_of(*old_entity), settings_of(*new_entity));
}

void Context::checkSettingsConstraints(const SettingChange & change, SettingSource source)
{
    SharedLockGuard lock(mutex);
    checkSettingsConstraintsWithLock(change, source);
}

void Context::checkSettingsConstraints(const SettingsChanges & changes, SettingSource source)
{
    if (std::ranges::any_of(changes, isProfileChange))
    {
        enforceConstraintsAlongProfileChanges(shared_from_this(), changes, [source](Context & context, SettingsChanges & segment)
        {
            context.checkSettingsConstraints(std::as_const(segment), source);
        });
        return;
    }

    SharedLockGuard lock(mutex);
    settings->checkShorthandChanges(changes);
    getSettingsConstraintsAndCurrentProfilesWithLock()->constraints.check(*settings, changes, source);
    doSettingsSanityCheckClamp(*settings, getLogger("SettingsSanity"));
}

void Context::checkSettingsConstraintsForSettingsReset(const std::vector<String> & names, SettingSource source)
{
    if (names.empty())
        return;
    /// Under `compatibility` a reset lands on the value of that version, so perform it on a copy to learn the value.
    auto after_reset = Context::createCopy(shared_from_this());
    after_reset->resetSettingsToDefaultValue(names);
    SharedLockGuard lock(mutex);
    getSettingsConstraintsAndCurrentProfilesWithLock()->constraints.checkResetToDefault(
        *settings, after_reset->getSettingsRef(), names, source);
}

void Context::clampSettingsConstraintsForSettingsReset(
    std::vector<String> & names, SettingsChanges & clamped_changes, std::vector<String> & unchanged_names, SettingSource source)
{
    SharedLockGuard lock(mutex);
    getSettingsConstraintsAndCurrentProfilesWithLock()->constraints.clampResetToDefault(*settings, names, clamped_changes, unchanged_names, source);
}

void Context::checkSettingsConstraintsForSettingsReset(
    const std::vector<String> & names, const SettingsChanges & changes_applied_first, SettingSource source)
{
    if (std::ranges::none_of(changes_applied_first, isProfileChange))
    {
        checkSettingsConstraintsForSettingsReset(names, source);
        return;
    }
    /// The resets take effect after the rest of the statement, so a `profile` change in it decides the constraints.
    auto scratch_context = Context::createCopy(shared_from_this());
    scratch_context->applySettingsChanges(changes_applied_first);
    scratch_context->checkSettingsConstraintsForSettingsReset(names, source);
}

void Context::checkSettingsConstraints(SettingsChanges & changes, SettingSource source)
{
    /// The check removes the changes that keep the current value, so they never reach `applySettingChange`.
    /// Report the obsolete ones among them here, otherwise e.g. `allow_experimental_json_type = 1` passed over HTTP
    /// or in the native protocol would go unnoticed.
    SettingsChanges obsolete_changes;
    for (const auto & change : changes)
        if (settingGetTier(change.name) == SettingsTierType::OBSOLETE)
            obsolete_changes.push_back(change);

    if (std::ranges::any_of(changes, isProfileChange))
    {
        changes = enforceConstraintsAlongProfileChanges(shared_from_this(), changes, [source](Context & context, SettingsChanges & segment)
        {
            context.checkSettingsConstraints(segment, source);
        });
    }
    else
    {
        SharedLockGuard lock(mutex);
        checkSettingsConstraintsWithLock(changes, source);
    }

    /// The remaining changes are reported when they are applied.
    for (const auto & change : obsolete_changes)
        if (!changes.tryGet(change.name))
            reportObsoleteSettingChange(change);
}

void Context::clampToSettingsConstraints(SettingsChanges & changes, SettingSource source)
{
    if (std::ranges::any_of(changes, isProfileChange))
    {
        changes = enforceConstraintsAlongProfileChanges(shared_from_this(), changes, [source](Context & context, SettingsChanges & segment)
        {
            context.clampToSettingsConstraints(segment, source);
        });
        return;
    }

    SharedLockGuard lock(mutex);
    clampToSettingsConstraintsWithLock(changes, source);
}

NestedQuerySettings Context::applyNestedQuerySettingsClamped(const SettingsChanges & changes, const std::vector<String> & default_settings)
{
    /// Clamping the whole clause as a batch would check every change against the settings as they were
    /// before the clause - so `SETTINGS use_query_cache = 1, use_query_cache = 0` could resolve differently
    /// from the last-wins reading the clause has everywhere else. `clampToSettingsConstraintsRejectingInvalidChanges`
    /// keeps a change that does not change the value, so clamping one change at a time does not lose the batch's
    /// `compatibility` marker: `SETTINGS use_variant_as_common_type = 1, compatibility = '25.12'` keeps the `1`.
    NestedQuerySettings effective;
    for (const auto & change : changes)
    {
        SettingsChanges single_change{change};
        clampToSettingsConstraintsRejectingInvalidChanges(single_change, SettingSource::QUERY);
        applySettingsChanges(single_change);
        effective.changes.insert(effective.changes.end(), single_change.begin(), single_change.end());
    }

    if (!default_settings.empty())
    {
        /// Report the requested resets before clamping: a reset that the constraints drop or that does
        /// not change the value still names the obsolete setting in the query.
        reportObsoleteSettingsReset(default_settings);
        auto allowed_resets = default_settings;
        SettingsChanges clamped_resets;
        std::vector<String> unchanged_resets;
        clampSettingsConstraintsForSettingsReset(allowed_resets, clamped_resets, unchanged_resets, SettingSource::QUERY);
        resetSettingsToDefaultValue(allowed_resets);
        applySettingsChanges(clamped_resets);

        for (const auto & name : default_settings)
            if (std::ranges::contains(allowed_resets, name) || std::ranges::contains(unchanged_resets, name))
                effective.default_settings.push_back(name);
        effective.changes.insert(effective.changes.end(), clamped_resets.begin(), clamped_resets.end());
    }

    return effective;
}

void Context::clampToSettingsConstraintsRejectingInvalidChanges(SettingsChanges & changes, SettingSource source)
{
    if (std::ranges::any_of(changes, isProfileChange))
    {
        changes = enforceConstraintsAlongProfileChanges(shared_from_this(), changes, [source](Context & context, SettingsChanges & segment)
        {
            context.clampToSettingsConstraintsRejectingInvalidChanges(segment, source);
        });
        return;
    }

    SharedLockGuard lock(mutex);
    clampToSettingsConstraintsRejectingInvalidChangesWithLock(changes, source);
}

void Context::checkMergeTreeSettingsConstraints(const MergeTreeSettings & merge_tree_settings, const SettingsChanges & changes) const
{
    SharedLockGuard lock(mutex);
    checkMergeTreeSettingsConstraintsWithLock(merge_tree_settings, changes);
}

void Context::resetSettingsToDefaultValue(const std::vector<String> & names)
{
    if (names.empty())
        return;
    std::lock_guard lock(mutex);
    for (const String & name : names)
    {
        settings->setDefaultValue(name);
        /// `Settings` stores a `merge_tree_`-prefixed name as a custom setting, under the exact name that
        /// wrote it. Resetting one name of a setting therefore has to clear what its other names wrote.
        for (const auto & equivalent_name : settingEquivalentNames(name))
            settings->setDefaultValue(equivalent_name);
    }
    /// A setting nothing assigned holds what the active `compatibility` gives it.
    if ((*settings)[Setting::compatibility].value.empty())
        settings->resetSettingsChangedByCompatibility();
    else
    {
        settings->set(COMPATIBILITY_SETTING_NAME, (*settings)[Setting::compatibility].value);
        restrictSettingsChangedByCompatibilityWithLock(lock);
    }
    applySettingsQuirks(*settings);
    adjustSettingsForMakeDistributedPlan(*settings);
}

std::shared_ptr<const SettingsConstraintsAndProfileIDs> Context::getSettingsConstraintsAndCurrentProfilesWithLock() const
{
    if (settings_constraints_and_current_profiles)
        return settings_constraints_and_current_profiles;
    static auto no_constraints_or_profiles = std::make_shared<SettingsConstraintsAndProfileIDs>(getAccessControl());
    return no_constraints_or_profiles;
}

std::shared_ptr<const SettingsConstraintsAndProfileIDs> Context::getSettingsConstraintsAndCurrentProfiles() const
{
    SharedLockGuard lock(mutex);
    return getSettingsConstraintsAndCurrentProfilesWithLock();
}

void Context::setSettingsConstraintsAndCurrentProfiles(std::shared_ptr<const SettingsConstraintsAndProfileIDs> constraints_and_profiles)
{
    std::lock_guard lock(mutex);
    settings_constraints_and_current_profiles = std::move(constraints_and_profiles);
}

String Context::getCurrentDatabase() const
{
    SharedLockGuard lock(mutex);
    return current_database;
}


String Context::getInitialQueryId() const
{
    return client_info.initial_query_id;
}


void Context::setCurrentDatabaseNameInGlobalContext(const String & name)
{
    if (name.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Database name cannot be empty");

    if (!isGlobalContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Cannot set current database for non global context, this method should "
                        "be used during server initialization");
    std::lock_guard lock(mutex);

    if (!current_database.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Default database name cannot be changed in global context without server restart");

    current_database = name;
}

/// Existence is checked by the callers before they take `mutex`: the check resolves typo hints,
/// which read this same `mutex`.
void Context::setCurrentDatabaseWithLock(const String & name, const std::lock_guard<ContextSharedMutex> &)
{
    if (name.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Database name cannot be empty");

    /// The database of temporary tables holds the temporary tables of all sessions, and nothing is resolved inside it
    /// by a name (see `resolveStorageIDImpl`). With it as the current database, an unqualified name would be
    /// resolved inside it, so it is never the current database: neither by `USE`, nor by the `database` setting,
    /// nor by the default database of a user.
    DatabaseCatalog::assertNotTemporaryDatabase(name);

    current_database = name;
    mirrorCurrentDatabaseIntoSetting(name);
    need_recalculate_access = true;
}

void Context::setCurrentDatabase(const String & name)
{
    DatabaseCatalog::assertNotTemporaryDatabase(name);
    DatabaseCatalog::instance().assertDatabaseExists(name);

    std::lock_guard lock(mutex);
    setCurrentDatabaseWithLock(name, lock);
}

void Context::setCurrentDatabaseUnchecked(const String & name, bool allow_empty)
{
    if (name.empty() && !allow_empty)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Database name cannot be empty");

    std::lock_guard lock(mutex);
    current_database = name;
    mirrorCurrentDatabaseIntoSetting(name);
    need_recalculate_access = true;
}

void Context::mirrorCurrentDatabaseIntoSetting(const String & name)
{
    /// Keep the `database` setting in sync with a current database chosen out-of-band (a protocol's
    /// connect-time database, MySQL `COM_INIT_DB`, `USE`, the user's `DEFAULT DATABASE`, internal
    /// DDL / recovery / job contexts, …). `executeQuery` applies a non-empty `database` setting as
    /// the documented equivalent of `USE`; without the mirror, a stale value inherited from a
    /// profile or an earlier `SET database = …` would win back just before analysis and silently
    /// override the database this context explicitly selected. The global context is exempt: the
    /// server-wide default database is not an explicitly chosen setting and must not be marked as
    /// changed for every session that inherits the global settings.
    if (!isGlobalContext())
        settings->set("database", name);
}

void Context::setCurrentQueryId(const String & query_id)
{
    /// Generate random UUID, but using lower quality RNG,
    ///  because Poco::UUIDGenerator::generateRandom method is using /dev/random, that is very expensive.
    /// NOTE: Actually we don't need to use UUIDs for query identifiers.
    /// We could use any suitable string instead.
    union
    {
        char bytes[16];
        struct
        {
            UInt64 a;
            UInt64 b;
        } words;
        UUID uuid{};
    } random;

    random.words.a = thread_local_rng();
    random.words.b = thread_local_rng();


    String query_id_to_set = query_id;
    if (query_id_to_set.empty())    /// If the user did not submit his query_id, then we generate it ourselves.
    {
        /// Use protected constructor.
        struct QueryUUID : Poco::UUID
        {
            QueryUUID(const char * bytes, Poco::UUID::Version version)
                : Poco::UUID(bytes, version) {}
        };

        query_id_to_set = QueryUUID(random.bytes, Poco::UUID::UUID_RANDOM).toString();
    }

    client_info.current_query_id = query_id_to_set;

    if (client_info.query_kind == ClientInfo::QueryKind::INITIAL_QUERY)
        client_info.initial_query_id = client_info.current_query_id;
}

void Context::killCurrentQuery() const
{
    if (auto elem = getProcessListElement())
        elem->cancelQuery(CancelReason::CANCELLED_BY_USER);
}

bool Context::isCurrentQueryKilled() const
{
    /// Here getProcessListElementSafe is used, not getProcessListElement call
    /// getProcessListElement requires that process list exists
    /// In the most cases it is true, because process list exists during the query execution time.
    /// That is valid for all operations with parts, like read and write operations.
    /// However that Context::isCurrentQueryKilled call could be used on the edges
    /// when query is starting or finishing, in such edges context still exist but process list already expired
    if (auto elem = getProcessListElementSafe())
        return elem->isKilled();

    return false;
}

void Context::setInsertionTable(StorageID db_and_table, std::optional<Names> column_names, std::shared_ptr<ColumnsDescription> column_description)
{
    insertion_table_info = {
        .table = std::move(db_and_table),
        .column_names = std::move(column_names),
        .columns_description = std::move(column_description),
    };
}

String Context::getDefaultFormat() const
{
    if (!default_format.empty())
        return default_format;

    const auto & settings_ref = getSettingsRef();
    const String & default_format_setting = settings_ref[Setting::default_format];
    if (!default_format_setting.empty())
        return default_format_setting;

    return "TabSeparated";
}

void Context::setDefaultFormat(const String & name)
{
    default_format = name;
}

String Context::getInsertFormat() const
{
    return insert_format;
}

void Context::setInsertFormat(const String & name)
{
    insert_format = name;
}

const String & Context::getHTTPCombinedFilter() const
{
    return http_combined_filter;
}

void Context::setHTTPCombinedFilter(const String & filter)
{
    http_combined_filter = filter;
}

MultiVersion<Macros>::Version Context::getMacros() const
{
    return shared->macros.get();
}

void Context::setMacros(std::unique_ptr<Macros> && macros)
{
    shared->macros.set(std::move(macros));
}

ContextMutablePtr Context::getQueryContext() const
{
    auto ptr = query_context.lock();
    if (!ptr) throw Exception(ErrorCodes::THERE_IS_NO_QUERY, "There is no query or query context has expired");
    return ptr;
}

bool Context::isInternalSubquery() const
{
    auto ptr = query_context.lock();
    return ptr && ptr.get() != this;
}

ContextMutablePtr Context::getSessionContext() const
{
    auto ptr = session_context.lock();
    if (!ptr) throw Exception(ErrorCodes::THERE_IS_NO_SESSION, "There is no session or session context has expired");
    return ptr;
}

ContextMutablePtr Context::getGlobalContext() const
{
    auto ptr = global_context.lock();
    if (!ptr) throw Exception(ErrorCodes::LOGICAL_ERROR, "There is no global context or global context has expired");
    return ptr;
}

bool Context::hasBackgroundContext() const
{
    std::lock_guard lock(shared->background_context_mutex);
    return shared->background_context != nullptr;
}

ContextMutablePtr Context::getBackgroundContext() const
{
    std::lock_guard lock(shared->background_context_mutex);
    if (!shared->background_context)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "There is no background context or background context has not been initialized");
    return shared->background_context;
}

ContextMutablePtr Context::getBufferContext() const
{
    if (!buffer_context) throw Exception(ErrorCodes::LOGICAL_ERROR, "There is no buffer context");
    return buffer_context;
}

void Context::makeQueryContext()
{
    query_context = shared_from_this();
    distributed_plan_local_object = std::make_shared<DistributedPlanLocalObject>();

    /// Throttling should not be inherited, otherwise if you will set
    /// throttling for default profile you will not able to overwrite it
    /// per-user/query.
    ///
    /// Note, that if you need to set it server-wide, you should use
    /// per-server settings, i.e.:
    /// - max_backup_bandwidth_for_server
    /// - max_remote_read_network_bandwidth_for_server
    /// - max_remote_write_network_bandwidth_for_server
    /// - max_local_read_bandwidth_for_server
    /// - max_local_write_bandwidth_for_server
    remote_read_query_throttler.reset();
    remote_write_query_throttler.reset();
    local_read_query_throttler.reset();
    local_write_query_throttler.reset();
    backups_query_throttler.reset();
    /// A new query starts with an empty set of used/missing privileges.
    /// We must not copy the contents of the parent's `QueryPrivilegesInfo`: the parent is the session
    /// (or global) context, whose `query_privileges_info` object is shared between all sessions and queries
    /// (session contexts are created via `createCopy(global_context)` and never call `makeQueryContext`).
    /// Copying its contents — and racing with concurrent writers during the copy — leaked privilege strings
    /// from unrelated earlier queries into `system.query_log.used_privileges`. See issue #105983.
    query_privileges_info = std::make_shared<QueryPrivilegesInfo>();
    async_read_counters = std::make_shared<AsyncReadCounters>();
    query_execution_counters = std::make_shared<QueryExecutionCounters>();
    runtime_filter_lookup = createRuntimeFilterLookup();
    columns_cache_write_budget = std::make_shared<ColumnsCacheWriteBudget>();
    query_max_threads_snapshot = std::make_shared<QueryMaxThreadsSnapshot>();
    /// A new query gets its own scheduling group on first use; its parts join it with `setParentSchedulingGroup`.
    scheduling_group.reset();
    parent_scheduling_group.reset();

    /// A context that becomes a query context without going through a client-facing handshake -
    /// server-initiated queries such as background flushes of `Buffer` tables, streaming consumers
    /// (`Kafka`, `NATS`, `RabbitMQ`, `FileLog`, `ObjectStorageQueue`), `MaterializedPostgreSQL`
    /// replication, dictionary reloads, or asynchronous insert flushes - inherits the empty (zero)
    /// client version of the global context.
    /// Contexts created for real client queries overwrite the client info afterwards
    /// (see `Session::makeQueryContextImpl`), so this does not mask a client-reported version.
    setInitiatorVersionIfUnset();
}

void Context::makeQueryContextForMerge(const MergeTreeSettings & merge_tree_settings)
{
    makeQueryContext(); // resets the scheduling group (see makeQueryContext); rebuilt lazily under the merge workload set below
    /// A merge or mutation is suspended between steps and would keep its CPU slots while it does not run, see #111347.
    (*settings)[Setting::use_concurrency_control] = false;
    (*settings)[Setting::workload] = merge_tree_settings[MergeTreeSetting::merge_workload].value.empty() ? getMergeWorkload() : merge_tree_settings[MergeTreeSetting::merge_workload];
}

void Context::makeQueryContextForMutate(const MergeTreeSettings & merge_tree_settings)
{
    makeQueryContext(); // resets the scheduling group (see makeQueryContext); rebuilt lazily under the mutation workload set below
    (*settings)[Setting::use_concurrency_control] = false; /// See makeQueryContextForMerge
    (*settings)[Setting::workload]
        = merge_tree_settings[MergeTreeSetting::mutation_workload].value.empty() ? getMutationWorkload() : merge_tree_settings[MergeTreeSetting::mutation_workload];

    /// A mutation runs in the background, from a context built out of the background one rather
    /// than from the query that submitted it, so the normalization in `executeQuery` never sees it
    /// and a `0` written in a settings profile of the server configuration survives. The analyzer
    /// analyzes the mutation either way, so leaving it would only make `getSetting` inside an
    /// `UPDATE` expression report an analysis that did not happen. Every context a mutation is
    /// analyzed and executed in comes through here.
    if (!(*settings)[Setting::allow_experimental_analyzer])
        (*settings)[Setting::allow_experimental_analyzer] = true;
}

void Context::makeSessionContext()
{
    session_context = shared_from_this();
}

void Context::makeGlobalContext()
{
    chassert(!global_context_instance);
    global_context_instance = shared_from_this();
    DatabaseCatalog::init(shared_from_this());
    EventNotifier::init();

    global_context = shared_from_this();
}

ContextMutablePtr Context::buildBackgroundContext(String & profile_name) const
{
    static constexpr std::string background_profile_default_name = "background";

    if (shared->background_profile_name)
        /// 1. if background profile name setting is set explicitly - it'll be used, and will throw on lacking profile configuration
        profile_name = *shared->background_profile_name;
    else if (getAccessControl().find<SettingsProfile>(background_profile_default_name).has_value())
        /// 2. or if background profile is configured under its default name - it'll be used
        profile_name = background_profile_default_name;
    else
        /// 3. otherwise the system profile will be used for background operations
        profile_name = shared->system_profile_name;

    ContextMutablePtr background_context_ptr = Context::createCopy(shared->background_context_base);
    background_context_ptr->setCurrentProfile(profile_name);
    background_context_ptr->is_background_operation = true;
    background_context_ptr->resetSettingsToDefaultValue(distributed_cache_force_setting_names);
    return background_context_ptr;
}

void Context::makeBackgroundContext(const Poco::Util::AbstractConfiguration & config)
{
    chassert(!shared->background_context_base);
    static constexpr std::string background_profile_name_setting = "background_profile";

    if (config.has(background_profile_name_setting))
        shared->background_profile_name = config.getString(background_profile_name_setting);

    shared->background_context_base = Context::createCopy(shared_from_this());

    String profile_name;
    ContextMutablePtr background_context_ptr = buildBackgroundContext(profile_name);
    {
        std::lock_guard lock(shared->background_context_mutex);
        shared->background_context = std::move(background_context_ptr);
    }

    /// Subscribed after the cache of settings profiles (`setDefaultProfileName`), so the cache is up to date when the handler reads it.
    /// The handler gets every notification, also one without changes of profiles, and then only retries a rebuild that failed.
    shared->background_profile_subscription = getAccessControl().subscribeForChanges<SettingsProfile>(
        [weak_global_context = weak_from_this()](const std::vector<AccessChangesNotifier::Change> & changes)
        {
            auto global_context = weak_global_context.lock();
            if (!global_context)
                return;
            auto * shared_part = global_context->shared;
            if (changes.empty())
            {
                std::lock_guard lock(shared_part->background_context_mutex);
                if (!shared_part->background_context_rebuild_pending)
                    return;
            }

            try
            {
                String new_profile_name;
                ContextMutablePtr new_background_context = global_context->buildBackgroundContext(new_profile_name);
                {
                    std::lock_guard lock(shared_part->background_context_mutex);
                    shared_part->background_context = std::move(new_background_context);
                    shared_part->background_context_rebuild_pending = false;
                }
                LOG_DEBUG(
                    shared_part->log,
                    "Background operations use the settings of profile {} after a change of settings profiles",
                    backQuote(new_profile_name));
            }
            catch (...)
            {
                {
                    std::lock_guard lock(shared_part->background_context_mutex);
                    shared_part->background_context_rebuild_pending = true;
                }
                tryLogCurrentException(
                    shared_part->log,
                    "Cannot apply the changes of the background profile, background operations keep their previous settings");
            }
        });
}

const EmbeddedDictionaries & Context::getEmbeddedDictionaries() const
{
    /// The `region*` functions take them here when they are created, i.e. while the query is analyzed.
    addDistributedPlanLocalObject(DistributedPlanLocalObject::Kind::EmbeddedDictionaries, "");
    return getEmbeddedDictionariesImpl(false);
}

EmbeddedDictionaries & Context::getEmbeddedDictionaries()
{
    addDistributedPlanLocalObject(DistributedPlanLocalObject::Kind::EmbeddedDictionaries, "");
    return getEmbeddedDictionariesImpl(false);
}

AsyncLoader & Context::getAsyncLoader() const
{
    callOnce(shared->async_loader_initialized, [&] {
        shared->async_loader = std::make_unique<AsyncLoader>(std::vector<AsyncLoader::PoolInitializer>{
                // IMPORTANT: Pool declaration order should match the order in `PoolId.h` to get the indices right.
                { // TablesLoaderForegroundPoolId
                    "ForegroundLoad",
                    CurrentMetrics::TablesLoaderForegroundThreads,
                    CurrentMetrics::TablesLoaderForegroundThreadsActive,
                    CurrentMetrics::TablesLoaderForegroundThreadsScheduled,
                    shared->server_settings[ServerSetting::tables_loader_foreground_pool_size],
                    TablesLoaderForegroundPriority
                },
                { // TablesLoaderBackgroundLoadPoolId
                    "BackgroundLoad",
                    CurrentMetrics::TablesLoaderBackgroundThreads,
                    CurrentMetrics::TablesLoaderBackgroundThreadsActive,
                    CurrentMetrics::TablesLoaderBackgroundThreadsScheduled,
                    shared->server_settings[ServerSetting::tables_loader_background_pool_size],
                    TablesLoaderBackgroundLoadPriority
                },
                { // TablesLoaderBackgroundStartupPoolId
                    "BackgrndStartup",
                    CurrentMetrics::TablesLoaderBackgroundThreads,
                    CurrentMetrics::TablesLoaderBackgroundThreadsActive,
                    CurrentMetrics::TablesLoaderBackgroundThreadsScheduled,
                    shared->server_settings[ServerSetting::tables_loader_background_pool_size],
                    TablesLoaderBackgroundStartupPriority
                }
            },
            /* log_failures = */ true,
            /* log_progress = */ true,
            /* log_events = */ true);
        shared->async_loader->setWaiterCallbacks(onLoadJobWaitersIncrement, onLoadJobWaitersDecrement);
    });

    return *shared->async_loader;
}


const ExternalDictionariesLoader & Context::getExternalDictionariesLoader() const
{
    return const_cast<Context *>(this)->getExternalDictionariesLoader();
}

ExternalDictionariesLoader & Context::getExternalDictionariesLoader()
{
    std::lock_guard lock(shared->external_dictionaries_mutex);
    return getExternalDictionariesLoaderWithLock(lock);
}

ExternalDictionariesLoader & Context::getExternalDictionariesLoaderWithLock(const std::lock_guard<std::mutex> &) TSA_REQUIRES(shared->external_dictionaries_mutex)
{
    if (!shared->external_dictionaries_loader)
        shared->external_dictionaries_loader =
            std::make_unique<ExternalDictionariesLoader>(getGlobalContext());
    return *shared->external_dictionaries_loader;
}

const ExternalUserDefinedExecutableFunctionsLoader & Context::getExternalUserDefinedExecutableFunctionsLoader() const
{
    return const_cast<Context *>(this)->getExternalUserDefinedExecutableFunctionsLoader();
}

ExternalUserDefinedExecutableFunctionsLoader & Context::getExternalUserDefinedExecutableFunctionsLoader()
{
    std::lock_guard lock(shared->external_user_defined_executable_functions_mutex);
    return getExternalUserDefinedExecutableFunctionsLoaderWithLock(lock);
}

ExternalUserDefinedExecutableFunctionsLoader &
Context::getExternalUserDefinedExecutableFunctionsLoaderWithLock(const std::lock_guard<std::mutex> &) TSA_REQUIRES(shared->external_user_defined_executable_functions_mutex)
{
    if (!shared->external_user_defined_executable_functions_loader)
        shared->external_user_defined_executable_functions_loader =
            std::make_unique<ExternalUserDefinedExecutableFunctionsLoader>(getGlobalContext());
    return *shared->external_user_defined_executable_functions_loader;
}

EmbeddedDictionaries & Context::getEmbeddedDictionariesImpl(const bool throw_on_error) const
{
    std::lock_guard lock(shared->embedded_dictionaries_mutex);

    if (!shared->embedded_dictionaries)
    {
        auto geo_dictionaries_loader = std::make_unique<GeoDictionariesLoader>();

        shared->embedded_dictionaries = std::make_unique<EmbeddedDictionaries>(
            std::move(geo_dictionaries_loader),
            getGlobalContext(),
            throw_on_error);
    }

    return *shared->embedded_dictionaries;
}


void Context::tryCreateEmbeddedDictionaries() const
{
    if (!shared->server_settings[ServerSetting::dictionaries_lazy_load])
        static_cast<void>(getEmbeddedDictionariesImpl(true));
}

void Context::registerDictionariesBeforeLoadingMetadata(const Poco::Util::AbstractConfiguration & config)
{
    std::lock_guard lock(shared->external_dictionaries_mutex);

    /// The tables are attached before the dictionaries are allowed to load, but they can refer to dictionaries
    /// declared in configuration files: in a projection, in a column default, or in their loading dependencies.
    /// So the definitions are registered now, while no dictionary starts loading until `loadOrReloadDictionaries`:
    /// a dictionary may read from a table which is not attached yet, or from this server, which does not listen yet.
    auto & external_dictionaries_loader = getExternalDictionariesLoaderWithLock(lock);
    external_dictionaries_loader.enableAutomaticLoading(false);
    addDictionariesConfigRepository(config, lock);
}

void Context::loadOrReloadDictionaries(const Poco::Util::AbstractConfiguration & config)
{
    bool dictionaries_lazy_load = shared->server_settings[ServerSetting::dictionaries_lazy_load];

    std::lock_guard lock(shared->external_dictionaries_mutex);

    auto & external_dictionaries_loader = getExternalDictionariesLoaderWithLock(lock);
    external_dictionaries_loader.enableAlwaysLoadEverything(!dictionaries_lazy_load);
    addDictionariesConfigRepository(config, lock);
    external_dictionaries_loader.enableAutomaticLoading(true);
}

void Context::addDictionariesConfigRepository(const Poco::Util::AbstractConfiguration & config, const std::lock_guard<std::mutex> & lock) TSA_REQUIRES(shared->external_dictionaries_mutex)
{
    auto patterns_values = getMultipleValuesFromConfig(config, "", "dictionaries_config");
    std::unordered_set<std::string> patterns(patterns_values.begin(), patterns_values.end());

    auto & external_dictionaries_loader = getExternalDictionariesLoaderWithLock(lock);

    if (shared->external_dictionaries_config_repository)
    {
        shared->external_dictionaries_config_repository->updatePatterns(patterns);
        external_dictionaries_loader.reloadConfig(shared->external_dictionaries_config_repository->getName());
        return;
    }

    auto app_path = getPath();
    auto config_path = getConfigRefSlow().getString("config-file", "config.xml");
    auto repository = std::make_unique<ExternalLoaderXMLConfigRepository>(app_path, config_path, patterns);
    shared->external_dictionaries_config_repository = repository.get();
    shared->dictionaries_xmls = external_dictionaries_loader.addConfigRepository(std::move(repository));
}

void Context::waitForDictionariesLoad() const
{
    LOG_INFO(shared->log, "Waiting for dictionaries to be loaded");
    auto results = getExternalDictionariesLoader().tryLoadAllExceptLazy<ExternalLoader::LoadResults>();
    bool all_dictionaries_loaded = true;
    for (const auto & result : results)
    {
        if ((result.status != ExternalLoaderStatus::LOADED) && (result.status != ExternalLoaderStatus::LOADED_AND_RELOADING))
        {
            LOG_WARNING(shared->log, "Dictionary {} was not loaded ({})", result.name, result.status);
            all_dictionaries_loaded = false;
        }
    }
    if (all_dictionaries_loaded)
        LOG_INFO(shared->log, "All dictionaries have been loaded");
    else
        LOG_INFO(shared->log, "Some dictionaries were not loaded");
}

void Context::loadOrReloadUserDefinedExecutableFunctions(const Poco::Util::AbstractConfiguration & config)
{
    auto patterns_values = getMultipleValuesFromConfig(config, "", "user_defined_executable_functions_config");
    std::unordered_set<std::string> patterns(patterns_values.begin(), patterns_values.end());

    std::lock_guard lock(shared->external_user_defined_executable_functions_mutex);

    auto & external_user_defined_executable_functions_loader = getExternalUserDefinedExecutableFunctionsLoaderWithLock(lock);

    if (shared->user_defined_executable_functions_config_repository)
    {
        shared->user_defined_executable_functions_config_repository->updatePatterns(patterns);
        external_user_defined_executable_functions_loader.reloadConfig(shared->user_defined_executable_functions_config_repository->getName());
    }
    else
    {
        auto app_path = getPath();
        auto config_path = getConfigRefSlow().getString("config-file", "config.xml");
        auto repository = std::make_unique<ExternalLoaderXMLConfigRepository>(app_path, config_path, patterns);
        shared->user_defined_executable_functions_config_repository = repository.get();
        shared->user_defined_executable_functions_xmls = external_user_defined_executable_functions_loader.addConfigRepository(std::move(repository));
    }

    /// Additionally watch the dynamic UDF directory, where driver-generated configuration files live.
    String dynamic_path;
    {
        SharedLockGuard inner_lock(shared->mutex);
        dynamic_path = shared->dynamic_user_defined_executable_functions_path;
    }

    if (!dynamic_path.empty())
    {
        if (!dynamic_path.ends_with('/'))
            dynamic_path.push_back('/');

        std::unordered_set<std::string> dynamic_patterns;
        dynamic_patterns.insert(dynamic_path + "*.xml");
        dynamic_patterns.insert(dynamic_path + "*.yaml");

        if (shared->dynamic_user_defined_executable_functions_config_repository)
        {
            shared->dynamic_user_defined_executable_functions_config_repository->updatePatterns(dynamic_patterns);
            external_user_defined_executable_functions_loader.reloadConfig(shared->dynamic_user_defined_executable_functions_config_repository->getName());
        }
        else
        {
            auto repository = std::make_unique<ExternalLoaderXMLConfigRepository>(
                dynamic_path, /* main_config_path */ "dynamic_user_defined_executable_functions.xml", dynamic_patterns);
            shared->dynamic_user_defined_executable_functions_config_repository = repository.get();
            shared->dynamic_user_defined_executable_functions_xmls = external_user_defined_executable_functions_loader.addConfigRepository(std::move(repository));
        }
    }
}

void Context::loadUserDefinedExecutableFunctionDrivers(const Poco::Util::AbstractConfiguration & config) const
{
    /// The feature is experimental and disabled by default. When disabled, keep the registry empty so no
    /// drivers are usable, and clear any drivers a previous configuration may have loaded.
    /// Read the gate from the passed configuration rather than from the startup-time `shared->server_settings`:
    /// `SYSTEM RELOAD CONFIG` does not refresh `shared->server_settings`, so reading it there would ignore a
    /// toggle of `allow_experimental_executable_udf_drivers` until the next server restart. Reading from `config`
    /// is equivalent at startup (it is the same configuration) and correct on reload.
    ServerSettings reloaded_server_settings;
    reloaded_server_settings.loadSettingsFromConfig(config);
    if (!reloaded_server_settings[ServerSetting::allow_experimental_executable_udf_drivers])
    {
        UserDefinedExecutableFunctionDriverRegistry::instance().loadDriversFromConfigs({});
        return;
    }

    auto patterns_values = getMultipleValuesFromConfig(config, "", "user_defined_executable_function_drivers_config");

    auto app_path = getPath();
    auto config_path = getConfigRefSlow().getString("config-file", "config.xml");
    auto config_dir = std::filesystem::path(config_path).parent_path();

    std::vector<UserDefinedExecutableFunctionDriverRegistry::ConfigWithPath> driver_configs;
    std::set<std::string> resolved_files;
    for (const auto & pattern : patterns_values)
    {
        if (pattern.empty())
            continue;

        std::set<std::string> files;
        if (pattern[0] != '/')
        {
            const String absolute_path = pathToGenericString(config_dir / pattern);
            Poco::Glob::glob(absolute_path, files, 0);
            if (files.empty())
                Poco::Glob::glob(pattern, files, 0);
        }
        else
        {
            Poco::Glob::glob(pattern, files, 0);
        }
        for (const auto & path : files)
        {
            if (ConfigProcessor::isPreprocessedFile(path))
                continue;
            resolved_files.insert(path);
        }
    }

    for (const auto & file_path : resolved_files)
    {
        ConfigProcessor processor(file_path);
        auto loaded = processor.loadConfig();
        processor.savePreprocessedConfig(loaded, app_path);
        driver_configs.emplace_back(
            loaded.configuration,
            std::filesystem::absolute(file_path).parent_path().lexically_normal().string());
    }

    UserDefinedExecutableFunctionDriverRegistry::instance().loadDriversFromConfigs(driver_configs);
}

const IUserDefinedSQLObjectsStorage & Context::getUserDefinedSQLObjectsStorage() const
{
    callOnce(shared->user_defined_sql_objects_storage_initialized, [&] {
        shared->user_defined_sql_objects_storage = createUserDefinedSQLObjectsStorage(getGlobalContext());
    });

    return *shared->user_defined_sql_objects_storage;
}

IUserDefinedSQLObjectsStorage & Context::getUserDefinedSQLObjectsStorage()
{
    callOnce(shared->user_defined_sql_objects_storage_initialized, [&] {
        shared->user_defined_sql_objects_storage = createUserDefinedSQLObjectsStorage(getGlobalContext());
    });

    return *shared->user_defined_sql_objects_storage;
}

std::shared_ptr<IWorkloadEntityStorage> Context::getWorkloadEntityStoragePtr() const
{
    callOnce(shared->workload_entity_storage_initialized, [&] {
        auto storage = createWorkloadEntityStorage(getGlobalContext());
        std::lock_guard lock(shared->mutex);
        shared->workload_entity_storage = std::move(storage);
    });

    SharedLockGuard lock(shared->mutex);
    return shared->workload_entity_storage;
}

WasmModuleManager * Context::initWasmModuleManager()
{
    std::lock_guard lock(shared->mutex);

    if (shared->wasm_module_manager)
        return shared->wasm_module_manager.get();

    if (!shared->server_settings[ServerSetting::allow_experimental_webassembly_udf])
        return nullptr;

    String engine_name = shared->server_settings[ServerSetting::webassembly_udf_engine];
    /// Validated on every build, including the ones that cannot run WebAssembly at all, so that a stale
    /// engine name in the configuration is reported the same way everywhere instead of being ignored.
    WasmModuleManager::validateEngineName(engine_name);

#if !USE_WASMTIME
    /// This build has no WebAssembly engine, so fail close: do not expose any WebAssembly UDF surface at all.
    /// In particular, `system.webassembly_modules` is not attached and persisted `LANGUAGE WASM` functions are
    /// not loaded at startup (loading them would compile the modules and abort the server startup).
    LOG_WARNING(
        shared->log,
        "WebAssembly UDFs are enabled in the configuration, but this build of ClickHouse does not include "
        "a WebAssembly engine, so WebAssembly UDFs remain unavailable");
    return nullptr;
#else
    LOG_DEBUG(shared->log, "Experimental WebAssembly UDF support is enabled, using engine: {}", engine_name);

    auto user_scripts_disk = std::make_shared<DiskLocal>("user_scripts", shared->user_scripts_path);
    user_scripts_disk->startup(/* skip_access_check */ true);
    shared->wasm_module_manager = std::make_unique<WasmModuleManager>(std::move(user_scripts_disk), /* user_scripts_path_ */ "wasm", engine_name);

    return shared->wasm_module_manager.get();
#endif
}

bool Context::hasWasmModuleManager() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->wasm_module_manager != nullptr;
}

WasmModuleManager & Context::getWasmModuleManager() const
{
    SharedLockGuard lock(shared->mutex);
    if (!shared->wasm_module_manager)
    {
#if USE_WASMTIME
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "WebAssembly support is not enabled");
#else
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED,
            "WebAssembly support is not enabled: this build of ClickHouse does not include a WebAssembly engine");
#endif
    }
    return *shared->wasm_module_manager;
}

#if USE_NLP

Lemmatizers & Context::getLemmatizers() const
{
    callOnce(shared->lemmatizers_initialized, [&] {
        shared->lemmatizers.emplace(getConfigRefSlow());
    });

    return *shared->lemmatizers;
}
#endif

BackupsWorker & Context::getBackupsWorker() const
{
    callOnce(shared->backups_worker_initialized, [&] {
        const auto & config = getConfigRefSlow();
        Poco::UInt64 max_threads_max_value = 256 * getNumberOfCPUCoresToUse(); /// Limit to something unreasonable
        size_t backup_threads = std::min(max_threads_max_value, std::max(Poco::UInt64{1}, config.getUInt64("backup_threads", 16)));
        size_t restore_threads = std::min(max_threads_max_value, std::max(Poco::UInt64{1}, config.getUInt64("restore_threads", 16)));

        shared->backups_worker.emplace(getGlobalContext(), backup_threads, restore_threads);
    });

    return *shared->backups_worker;
}

ThreadPool & Context::getBackgroundQueryPool() const
{
    callOnce(shared->background_query_pool_initialized, [&] {
        shared->background_query_pool = std::make_unique<ThreadPool>(
            CurrentMetrics::BackgroundQueryThreads,
            CurrentMetrics::BackgroundQueryThreadsActive,
            CurrentMetrics::BackgroundQueryThreadsScheduled,
            shared->server_settings[ServerSetting::max_thread_pool_size],
            /*max_free_threads_=*/ 0,
            /*queue_size_=*/ 0,
            /*shutdown_on_exception_=*/ false);
    });

    return *shared->background_query_pool;
}

void Context::stopAcceptingNewBackupsAndRestores() const
{
    /// Not `if (shared->backups_worker)`: the worker is created on first use, and the flag has to
    /// land on the instance any later caller will get.
    getBackupsWorker().stopAcceptingNewOperations();
}

void Context::waitAllBackupsAndRestores() const
{
    if (shared->backups_worker)
        shared->backups_worker->waitAll();
}

void Context::stopDDLWorkerAndWaitAllBackupsAndRestores() const
{
    /// A worker that has not started yet must never start, because its startup job would undo the stop.
    if (shared->ddl_worker_startup_task)
        getAsyncLoader().remove(shared->ddl_worker_startup_task->goals());

    DDLWorker * ddl_worker = nullptr;
    {
        SharedLockGuard lock(shared->mutex);
        ddl_worker = shared->ddl_worker.get();
    }
    if (ddl_worker)
        ddl_worker->shutdown();

    waitAllBackupsAndRestores();
}

bool Context::cancelAllBackupsAndRestores(std::optional<std::chrono::steady_clock::time_point> deadline) const
{
    if (shared->backups_worker)
        return shared->backups_worker->cancelAll(/* wait_= */ true, deadline);
    return true;
}

bool Context::hasUnfinishedBackupsAndRestores() const
{
    if (shared->backups_worker)
        return shared->backups_worker->hasUnfinishedOperations();
    return false;
}

std::shared_ptr<BackupsInMemoryHolder> Context::getBackupsInMemory()
{
    std::lock_guard lock(mutex);
    if (!backups_in_memory)
        backups_in_memory = std::make_shared<BackupsInMemoryHolder>();
    return backups_in_memory;
}

std::shared_ptr<const BackupsInMemoryHolder> Context::getBackupsInMemory() const
{
    return const_cast<Context *>(this)->getBackupsInMemory();
}

void Context::setProgressCallback(ProgressCallback callback)
{
    /// Callback is set to a session or to a query. In the session, only one query is processed at a time. Therefore, the lock is not needed.
    progress_callback = std::move(callback);
}

ProgressCallback Context::getProgressCallback() const
{
    return progress_callback;
}


void Context::setProcessListElement(QueryStatusPtr elem)
{
    if (isGlobalContext())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Global context cannot have process list element");

    /// Set to a session or query. In the session, only one query is processed at a time. Therefore, the lock is not needed.
    process_list_elem = elem;
    has_process_list_elem = elem.get();
}

QueryStatusPtr Context::getProcessListElement() const
{
    if (!has_process_list_elem)
        return {};
    if (auto res = process_list_elem.lock())
        return res;
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Weak pointer to process_list_elem expired during query execution, it's a bug");
}

QueryStatusPtr Context::getProcessListElementSafe() const
{
    if (!has_process_list_elem)
        return {};
    if (auto res = process_list_elem.lock())
        return res;
    return {};
}

void Context::setNormalizedQueryHash(UInt64 normalized_query_hash_)
{
    /// Set once per query before execution starts. As with the process list element, only one query
    /// is processed at a time in a session, so no lock is needed.
    normalized_query_hash = normalized_query_hash_;
}

UInt64 Context::getNormalizedQueryHash() const
{
    return normalized_query_hash;
}

void Context::setUncompressedCache(const String & cache_policy, size_t max_size_in_bytes, double size_ratio)
{
    std::lock_guard lock(shared->mutex);

    if (shared->uncompressed_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Uncompressed cache has been already created.");

    shared->uncompressed_cache = std::make_shared<UncompressedCache>(cache_policy, CurrentMetrics::UncompressedCacheBytes, CurrentMetrics::UncompressedCacheCells, max_size_in_bytes, size_ratio);
}

void Context::updateUncompressedCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size)
{
    std::lock_guard lock(shared->mutex);

    if (!shared->uncompressed_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Uncompressed cache was not created yet.");

    size_t size = config.getUInt64("uncompressed_cache_size", DEFAULT_UNCOMPRESSED_CACHE_MAX_SIZE);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered uncompressed cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }
    shared->uncompressed_cache->setMaxSizeInBytes(size);
}

UncompressedCachePtr Context::getUncompressedCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->uncompressed_cache;
}

void Context::clearUncompressedCache() const
{
    UncompressedCachePtr cache = getUncompressedCache();

    /// Clear the cache without holding context mutex to avoid blocking context for a long time
    if (cache)
        cache->clear();

    JemallocCacheArena::purge();
}

void Context::setColumnsCache(const String & cache_policy, size_t max_size_in_bytes, double size_ratio)
{
    std::lock_guard lock(shared->mutex);

    if (shared->columns_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Columns cache has been already created.");

    shared->columns_cache = std::make_shared<ColumnsCache>(cache_policy, CurrentMetrics::ColumnsCacheBytes, CurrentMetrics::ColumnsCacheEntries, max_size_in_bytes, 0, size_ratio);
}

void Context::updateColumnsCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t default_size, size_t max_cache_size)
{
    std::lock_guard lock(shared->mutex);

    if (!shared->columns_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Columns cache was not created yet.");

    size_t size = config.getUInt64("columns_cache_size", default_size);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered columns cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }
    shared->columns_cache->setConfiguredMaxSizeInBytes(size);
}

ColumnsCachePtr Context::getColumnsCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->columns_cache;
}

void Context::clearColumnsCache() const
{
    ColumnsCachePtr cache = getColumnsCache();

    /// Clear both the base cache and interval index without holding context mutex
    if (cache)
        cache->clearAll();

    JemallocCacheArena::purge();
}

void Context::setPageCache(std::chrono::milliseconds history_window,
    const String & cache_policy, double size_ratio, size_t min_size_in_bytes, size_t max_size_in_bytes,
    double free_memory_ratio, size_t num_shards)
{
    std::lock_guard lock(shared->mutex);

    if (shared->page_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Page cache has been already created.");

    shared->page_cache = std::make_shared<PageCache>(
        history_window, cache_policy, size_ratio,
        min_size_in_bytes, max_size_in_bytes, free_memory_ratio, num_shards);
}

#if USE_GPU
void Context::setGPU(const ServerSettings & server_settings)
{
    if (shared->gpu)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The GPU has been already set.");

    shared->gpu = std::make_unique<GPU::GPUDevice>(GPU::GPUDeviceSettings::fromServerSettings(server_settings));
}

GPU::GPUDevice & Context::getGPU() const
{
    if (!shared->gpu)
        throw Exception(ErrorCodes::GPU_ERROR, "There is no GPU: the server setting `enable_gpu` is not set");
    return *shared->gpu;
}

void Context::updateGPUKernelCacheConfiguration(const ServerSettings & server_settings)
{
    if (!shared->gpu)
        return;

    const GPU::GPUDeviceSettings settings = GPU::GPUDeviceSettings::fromServerSettings(server_settings);
    GPU::GPUKernelCache & cache = shared->gpu->kernelCache();
    cache.setMaxSizeInBytes(settings.kernel_cache_max_size_in_bytes);
    cache.setMaxCount(settings.kernel_cache_max_count);
}

std::pair<size_t, size_t> Context::getGPUKernelCacheLimits() const
{
    if (!shared->gpu)
        return {0, 0};

    const GPU::GPUKernelCache & cache = shared->gpu->kernelCache();
    return {cache.maxSizeInBytes(), cache.maxCount()};
}
#endif

PageCachePtr Context::getPageCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->page_cache;
}

void Context::clearPageCache() const
{
    PageCachePtr cache;
    {
        SharedLockGuard lock(shared->mutex);
        cache = shared->page_cache;
    }
    if (cache)
        cache->clear();

    JemallocCacheArena::purge();
}

void Context::setMarkCache(const String & cache_policy, size_t max_cache_size_in_bytes, double size_ratio)
{
    std::lock_guard lock(shared->mutex);

    if (shared->mark_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mark cache has been already created.");

    shared->mark_cache = std::make_shared<MarkCache>(cache_policy, CurrentMetrics::MarkCacheBytes, CurrentMetrics::MarkCacheFiles, max_cache_size_in_bytes, size_ratio);
}

void Context::updateMarkCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size)
{
    std::lock_guard lock(shared->mutex);

    if (!shared->mark_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mark cache was not created yet.");

    size_t size = config.getUInt64("mark_cache_size", DEFAULT_MARK_CACHE_MAX_SIZE);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered mark cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }
    shared->mark_cache->setMaxSizeInBytes(size);
}

MarkCachePtr Context::getMarkCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->mark_cache;
}

void Context::clearMarkCache() const
{
    MarkCachePtr cache = getMarkCache();

    /// Clear the cache without holding context mutex to avoid blocking context for a long time
    if (cache)
        cache->clear();

    JemallocCacheArena::purge();
}

void Context::setUniqueKeyIndexCache(
    [[maybe_unused]] const String & cache_policy,
    [[maybe_unused]] size_t max_cache_size_in_bytes,
    [[maybe_unused]] double size_ratio)
{
    std::lock_guard lock(shared->mutex);

    if (shared->unique_key_index_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "UNIQUE KEY index cache has been already created.");

#if USE_ROCKSDB
    if (max_cache_size_in_bytes == 0)
        return; /// Explicit opt-out — callers get nullptr from getUniqueKeyIndexCache.

    shared->unique_key_index_cache = std::make_shared<UniqueKeyIndexCache>(
        cache_policy,
        CurrentMetrics::UniqueKeyIndexCacheBytes,
        CurrentMetrics::UniqueKeyIndexCacheEntries,
        max_cache_size_in_bytes,
        size_ratio);
#endif
    /// !USE_ROCKSDB: index cache is never registered; silently accept the
    /// call so startup works on non-RocksDB builds. `getUniqueKeyIndexCache`
    /// returns nullptr.
}

void Context::updateUniqueKeyIndexCacheConfiguration(
    [[maybe_unused]] const Poco::Util::AbstractConfiguration & config,
    [[maybe_unused]] size_t max_cache_size)
{
    std::lock_guard lock(shared->mutex);

#if USE_ROCKSDB
    size_t size = config.getUInt64("unique_key_index_cache_size_bytes", 1ULL << 30);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered UNIQUE KEY index cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }

    if (!shared->unique_key_index_cache)
    {
        if (size == 0)
            return; /// Stay disabled until reload requests a non-zero size.
        /// Construct on the first reload that requests a non-zero size, so
        /// `unique_key_index_cache_size_bytes` is reversible rather than a
        /// one-way disable for the process lifetime.
        shared->unique_key_index_cache = std::make_shared<UniqueKeyIndexCache>(
            config.getString("unique_key_index_cache_policy", "SLRU"),
            CurrentMetrics::UniqueKeyIndexCacheBytes,
            CurrentMetrics::UniqueKeyIndexCacheEntries,
            size,
            config.getDouble("unique_key_index_cache_size_ratio", 0.5));
        LOG_INFO(shared->log, "Enabled UNIQUE KEY index cache at {} via reload-config",
                 formatReadableSizeWithBinarySuffix(size));
        return;
    }

    const size_t before = shared->unique_key_index_cache->GetCapacity();
    shared->unique_key_index_cache->setMaxSizeInBytes(size);
    if (size != before)
        LOG_INFO(shared->log, "Reconfigured UNIQUE KEY index cache from {} to {}",
                 formatReadableSizeWithBinarySuffix(before), formatReadableSizeWithBinarySuffix(size));
#endif
}

UniqueKeyIndexCachePtr Context::getUniqueKeyIndexCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->unique_key_index_cache;
}

void Context::clearUniqueKeyIndexCache() const
{
#if USE_ROCKSDB
    UniqueKeyIndexCachePtr cache = getUniqueKeyIndexCache();
    if (cache)
        cache->clear();
#endif
}

void Context::setDeleteBitmapCache(const String & cache_policy, size_t max_cache_size_in_bytes, double size_ratio)
{
    std::lock_guard lock(shared->mutex);

    if (shared->delete_bitmap_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Delete bitmap cache has been already created.");

    if (max_cache_size_in_bytes == 0)
        return; /// Explicit opt-out — leave unregistered; getDeleteBitmapCache returns nullptr.

    shared->delete_bitmap_cache = std::make_shared<DeleteBitmapCache>(
        cache_policy,
        CurrentMetrics::DeleteBitmapCacheBytes,
        CurrentMetrics::DeleteBitmapCacheEntries,
        max_cache_size_in_bytes,
        size_ratio);
}

void Context::updateDeleteBitmapCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size)
{
    std::lock_guard lock(shared->mutex);

    size_t size = config.getUInt64("unique_key_bitmap_cache_size_bytes", 1ULL << 30);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered UNIQUE KEY delete-bitmap cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }

    if (!shared->delete_bitmap_cache)
    {
        if (size == 0)
            return; /// Stay disabled until reload requests a non-zero size.
        /// Enable on the first reload that requests a non-zero size, so a
        /// startup `size = 0` is reversible rather than a one-way disable
        /// (mirrors updateUniqueKeyIndexCacheConfiguration).
        shared->delete_bitmap_cache = std::make_shared<DeleteBitmapCache>(
            config.getString("unique_key_bitmap_cache_policy", "SLRU"),
            CurrentMetrics::DeleteBitmapCacheBytes,
            CurrentMetrics::DeleteBitmapCacheEntries,
            size,
            config.getDouble("unique_key_bitmap_cache_size_ratio", 0.5));
        LOG_INFO(shared->log, "Enabled UNIQUE KEY delete-bitmap cache at {} via reload-config", formatReadableSizeWithBinarySuffix(size));
        return;
    }

    shared->delete_bitmap_cache->setMaxSizeInBytes(size);
    LOG_DEBUG(shared->log, "UNIQUE KEY delete-bitmap cache size set to {}", formatReadableSizeWithBinarySuffix(size));
}

DeleteBitmapCachePtr Context::getDeleteBitmapCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->delete_bitmap_cache;
}

void Context::clearDeleteBitmapCache() const
{
    DeleteBitmapCachePtr cache = getDeleteBitmapCache();
    if (cache)
        cache->clear();
}

void Context::setUniqueKeySSTReaderCache(
    [[maybe_unused]] const String & cache_policy,
    [[maybe_unused]] size_t max_cache_size_in_bytes,
    [[maybe_unused]] double size_ratio)
{
    std::lock_guard lock(shared->mutex);

    if (shared->unique_key_sst_reader_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "UNIQUE KEY SST reader cache has been already created.");

#if USE_ROCKSDB
    if (max_cache_size_in_bytes == 0)
        return; /// Explicit opt-out — callers get nullptr from getUniqueKeySSTReaderCache.

    /// A reload to size 0 lets the last query that holds the cache destroy it, so it is the server's memory.
    shared->unique_key_sst_reader_cache = makeServerOwned<UniqueKeySSTReaderCache>(
        cache_policy,
        CurrentMetrics::UniqueKeySSTReaderCacheBytes,
        CurrentMetrics::UniqueKeySSTReaderCacheEntries,
        max_cache_size_in_bytes,
        size_ratio);
#endif
    /// !USE_ROCKSDB: never registered; accept the call so startup works (as setUniqueKeyIndexCache).
}

void Context::updateUniqueKeySSTReaderCacheConfiguration(
    [[maybe_unused]] const Poco::Util::AbstractConfiguration & config,
    [[maybe_unused]] size_t max_cache_size)
{
    /// Declared before the lock, so a disabled cache frees its readers after the unlock.
    UniqueKeySSTReaderCachePtr disabled_cache;
    std::lock_guard lock(shared->mutex);

#if USE_ROCKSDB
    size_t size = config.getUInt64("unique_key_sst_reader_cache_size_bytes", 1ULL << 30);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered UNIQUE KEY SST reader cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }

    if (!shared->unique_key_sst_reader_cache)
    {
        if (size == 0)
            return; /// Stay disabled until reload requests a non-zero size.
        /// Enable on the first reload with a non-zero size, so a startup `size = 0` is reversible.
        shared->unique_key_sst_reader_cache = makeServerOwned<UniqueKeySSTReaderCache>(
            config.getString("unique_key_sst_reader_cache_policy", "SLRU"),
            CurrentMetrics::UniqueKeySSTReaderCacheBytes,
            CurrentMetrics::UniqueKeySSTReaderCacheEntries,
            size,
            config.getDouble("unique_key_sst_reader_cache_size_ratio", 0.5));
        LOG_INFO(shared->log, "Enabled UNIQUE KEY SST reader cache at {} via reload-config", formatReadableSizeWithBinarySuffix(size));
        return;
    }

    if (size == 0)
    {
        /// As startup with size 0: probes open readers directly instead of missing in an empty cache.
        disabled_cache = std::move(shared->unique_key_sst_reader_cache);
        LOG_INFO(shared->log, "Disabled UNIQUE KEY SST reader cache via reload-config");
        return;
    }

    shared->unique_key_sst_reader_cache->setMaxSizeInBytes(size);
    LOG_DEBUG(shared->log, "UNIQUE KEY SST reader cache size set to {}", formatReadableSizeWithBinarySuffix(size));
#endif
}

UniqueKeySSTReaderCachePtr Context::getUniqueKeySSTReaderCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->unique_key_sst_reader_cache;
}

void Context::clearUniqueKeySSTReaderCache() const
{
#if USE_ROCKSDB
    UniqueKeySSTReaderCachePtr cache = getUniqueKeySSTReaderCache();
    if (cache)
        cache->clear();
#endif
}

ThreadPool & Context::getLoadMarksThreadpool() const
{
    callOnce(shared->load_marks_threadpool_initialized, [&] {
        auto pool_size = shared->server_settings[ServerSetting::load_marks_threadpool_pool_size];
        auto queue_size = shared->server_settings[ServerSetting::load_marks_threadpool_queue_size];
        shared->load_marks_threadpool = std::make_unique<ThreadPool>(
            CurrentMetrics::MarksLoaderThreads, CurrentMetrics::MarksLoaderThreadsActive, CurrentMetrics::MarksLoaderThreadsScheduled, pool_size, pool_size, queue_size);
    });

    return *shared->load_marks_threadpool;
}

ThreadPool & Context::getIcebergCatalogThreadpool() const
{
    callOnce(shared->iceberg_catalog_threadpool_initialized, [&]
    {
        auto pool_size = shared->server_settings[ServerSetting::iceberg_catalog_threadpool_pool_size];
        auto queue_size = shared->server_settings[ServerSetting::iceberg_catalog_threadpool_queue_size];

        shared->iceberg_catalog_threadpool = std::make_unique<ThreadPool>(
            CurrentMetrics::IcebergCatalogThreads,
            CurrentMetrics::IcebergCatalogThreadsActive,
            CurrentMetrics::IcebergCatalogThreadsScheduled,
            pool_size, pool_size, queue_size);
    });

    return *shared->iceberg_catalog_threadpool;
}

ThreadPool & Context::getCacheDictionaryUpdateThreadPool() const
{
    callOnce(shared->cache_dictionary_update_threadpool_initialized, [&]
    {
        size_t pool_size = shared->server_settings[ServerSetting::max_cache_dictionary_update_thread_pool_size];

        /// The queue size equals the pool size: a job gets a thread at once or is refused, it never waits for a thread.
        shared->cache_dictionary_update_threadpool = std::make_unique<ThreadPool>(
            CurrentMetrics::CacheDictionaryThreads,
            CurrentMetrics::CacheDictionaryThreadsActive,
            CurrentMetrics::CacheDictionaryThreadsScheduled,
            pool_size,
            /*max_free_threads_=*/ 0,
            /*queue_size_=*/ pool_size,
            /*shutdown_on_exception_=*/ false);
    });

    return *shared->cache_dictionary_update_threadpool;
}

void Context::setPrimaryIndexCache(const String & cache_policy, size_t max_cache_size_in_bytes, double size_ratio)
{
    std::lock_guard lock(shared->mutex);

    if (shared->primary_index_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Primary index cache has been already created.");

    shared->primary_index_cache = std::make_shared<PrimaryIndexCache>(cache_policy, max_cache_size_in_bytes, size_ratio);
}

void Context::updatePrimaryIndexCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size)
{
    std::lock_guard lock(shared->mutex);

    if (!shared->primary_index_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Primary index cache was not created yet.");

    size_t size = config.getUInt64("primary_index_cache_size", DEFAULT_PRIMARY_INDEX_CACHE_MAX_SIZE);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered primary index cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }
    shared->primary_index_cache->setMaxSizeInBytes(size);
}

PrimaryIndexCachePtr Context::getPrimaryIndexCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->primary_index_cache;
}

void Context::setStatisticsCache(const String & cache_policy, size_t max_cache_size_in_bytes, double size_ratio)
{
    std::lock_guard lock(shared->mutex);

    if (shared->statistics_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Statistics cache has been already created.");

    shared->statistics_cache = std::make_shared<StatisticsCache>(cache_policy, max_cache_size_in_bytes, size_ratio);
}

void Context::updateStatisticsCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size)
{
    std::lock_guard lock(shared->mutex);

    if (!shared->statistics_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Statistics cache was not created yet.");

    size_t size = config.getUInt64("statistics_cache_size", DEFAULT_STATISTICS_CACHE_MAX_SIZE);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered statistics cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }
    shared->statistics_cache->setMaxSizeInBytes(size);
}

StatisticsCachePtr Context::getStatisticsCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->statistics_cache;
}

SystemAllocatedMemoryHolderPtr Context::getSystemAllocatedMemoryHolder() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->untracked_memory_holder;
}
void Context::allowSystemAllocateMemory(bool allow)
{
    std::lock_guard lock(shared->mutex);
    if (allow && !shared->untracked_memory_holder)
        shared->untracked_memory_holder = std::make_shared<SystemAllocatedMemoryHolder>();
    else if (!allow)
        shared->untracked_memory_holder = nullptr;
}

void Context::setUsersToIgnoreEarlyMemoryLimitCheck(std::string users)
{
    std::shared_ptr<std::unordered_set<std::string>> map;
    std::lock_guard lock(shared->users_to_ignore_early_memory_limit_check_mutex);

    if (users == shared->users_to_ignore_early_memory_limit_check_source)
        return;

    LOG_DEBUG(shared->log, "Changing users_to_ignore_early_memory_limit_check to: {}", users);

    if (!users.empty())
    {
        map = std::make_shared<std::unordered_set<std::string>>(parseIdentifiersOrStringLiteralsToSet(users, *settings));
        shared->users_to_ignore_early_memory_limit_check_source = std::move(users);
    }

    shared->users_to_ignore_early_memory_limit_check = std::move(map);
}

std::shared_ptr<std::unordered_set<std::string>> Context::getUsersToIgnoreEarlyMemoryLimitCheck() const
{
    SharedLockGuard lock(shared->users_to_ignore_early_memory_limit_check_mutex);
    return shared->users_to_ignore_early_memory_limit_check;
}

void Context::clearPrimaryIndexCache() const
{
    PrimaryIndexCachePtr cache = getPrimaryIndexCache();

    /// Clear the cache without holding context mutex to avoid blocking context for a long time
    if (cache)
        cache->clear();
}

void Context::clearStatisticsCache() const
{
    StatisticsCachePtr cache = getStatisticsCache();

    /// Clear the cache without holding context mutex to avoid blocking context for a long time
    if (cache)
        cache->clear();
}

void Context::setIndexUncompressedCache(const String & cache_policy, size_t max_size_in_bytes, double size_ratio)
{
    std::lock_guard lock(shared->mutex);

    if (shared->index_uncompressed_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Index uncompressed cache has been already created.");

    shared->index_uncompressed_cache = std::make_shared<UncompressedCache>(cache_policy, CurrentMetrics::IndexUncompressedCacheBytes, CurrentMetrics::IndexUncompressedCacheCells, max_size_in_bytes, size_ratio);
    shared->index_uncompressed_cache_enabled = shared->index_uncompressed_cache->maxSizeInBytes() != 0;
}

void Context::updateIndexUncompressedCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size)
{
    std::lock_guard lock(shared->mutex);

    if (!shared->index_uncompressed_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Index uncompressed cache was not created yet.");

    size_t size = config.getUInt64("index_uncompressed_cache_size", DEFAULT_INDEX_UNCOMPRESSED_CACHE_MAX_SIZE);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered index uncompressed cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }
    shared->index_uncompressed_cache->setMaxSizeInBytes(size);
    shared->index_uncompressed_cache_enabled = shared->index_uncompressed_cache->maxSizeInBytes() != 0;
}

UncompressedCachePtr Context::getIndexUncompressedCache(bool only_if_enabled) const
{
    SharedLockGuard lock(shared->mutex);
    if (only_if_enabled && !shared->index_uncompressed_cache_enabled)
        return nullptr;
    return shared->index_uncompressed_cache;
}

void Context::clearIndexUncompressedCache() const
{
    UncompressedCachePtr cache = getIndexUncompressedCache();

    /// Clear the cache without holding context mutex to avoid blocking context for a long time
    if (cache)
        cache->clear();

    JemallocCacheArena::purge();
}

void Context::setIndexMarkCache(const String & cache_policy, size_t max_cache_size_in_bytes, double size_ratio)
{
    std::lock_guard lock(shared->mutex);

    if (shared->index_mark_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Index mark cache has been already created.");

    shared->index_mark_cache = std::make_shared<MarkCache>(cache_policy, CurrentMetrics::IndexMarkCacheBytes, CurrentMetrics::IndexMarkCacheFiles, max_cache_size_in_bytes, size_ratio);
}

void Context::updateIndexMarkCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size)
{
    std::lock_guard lock(shared->mutex);

    if (!shared->index_mark_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Index mark cache was not created yet.");

    size_t size = config.getUInt64("index_mark_cache_size", DEFAULT_INDEX_MARK_CACHE_MAX_SIZE);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered index mark cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }
    shared->index_mark_cache->setMaxSizeInBytes(size);
}

MarkCachePtr Context::getIndexMarkCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->index_mark_cache;
}

void Context::clearIndexMarkCache() const
{
    MarkCachePtr cache = getIndexMarkCache();

    /// Clear the cache without holding context mutex to avoid blocking context for a long time
    if (cache)
        cache->clear();

    JemallocCacheArena::purge();
}

void Context::setVectorSimilarityIndexCache(const String & cache_policy, size_t max_size_in_bytes, size_t max_entries, double size_ratio)
{
    std::lock_guard lock(shared->mutex);

    if (shared->vector_similarity_index_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Vector similarity index cache has been already created.");

    shared->vector_similarity_index_cache = std::make_shared<VectorSimilarityIndexCache>(cache_policy, max_size_in_bytes, max_entries, size_ratio);
}

void Context::updateVectorSimilarityIndexCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size)
{
    std::lock_guard lock(shared->mutex);

    if (!shared->vector_similarity_index_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Vector similarity index cache was not created yet.");

    size_t size = config.getUInt64("vector_similarity_index_cache_size", DEFAULT_VECTOR_SIMILARITY_INDEX_CACHE_MAX_SIZE);
    size_t max_entries = config.getUInt64("vector_similarity_index_cache_max_entries", DEFAULT_VECTOR_SIMILARITY_INDEX_CACHE_MAX_ENTRIES);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered vector similarity index cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }
    shared->vector_similarity_index_cache->setMaxSizeInBytes(size);
    shared->vector_similarity_index_cache->setMaxCount(max_entries);
}

VectorSimilarityIndexCachePtr Context::getVectorSimilarityIndexCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->vector_similarity_index_cache;
}

void Context::clearVectorSimilarityIndexCache(const StorageID & table_id) const
{
    if (table_id)
    {
        auto table = DatabaseCatalog::instance().getTable(table_id, shared_from_this());

        auto table_lock = table->lockForShare(getCurrentQueryId(), getSettingsRef()[Setting::lock_acquire_timeout]);

        auto merge_tree = castStorage<MergeTreeData>(table, DeferredTable::Load);

        /// Only `MergeTree` tables can have vector similarity indexes, so there is nothing to clear for other tables.
        if (merge_tree)
            merge_tree->clearVectorSimilarityIndexCache();
    }
    else
    {
        std::lock_guard lock(shared->mutex);

        if (shared->vector_similarity_index_cache)
            shared->vector_similarity_index_cache->clear();
    }
}

void Context::setTextIndexTokensCache(const String & cache_policy, size_t max_size_in_bytes, size_t max_entries, double size_ratio)
{
    std::lock_guard lock(shared->mutex);

    if (shared->text_index_tokens_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Text index tokens cache has been already created.");

    shared->text_index_tokens_cache = std::make_shared<TextIndexTokensCache>(cache_policy, max_size_in_bytes, max_entries, size_ratio);
}

void Context::updateTextIndexTokensCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size)
{
    std::lock_guard lock(shared->mutex);

    if (!shared->text_index_tokens_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Text index tokens cache was not created yet.");

    size_t size = config.getUInt64("text_index_tokens_cache_size", DEFAULT_TEXT_INDEX_TOKENS_CACHE_MAX_SIZE);
    size_t max_entries = config.getUInt64("text_index_tokens_cache_max_entries", DEFAULT_TEXT_INDEX_TOKENS_CACHE_MAX_ENTRIES);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered text index tokens cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }
    shared->text_index_tokens_cache->setMaxSizeInBytes(size);
    shared->text_index_tokens_cache->setMaxCount(max_entries);
}

std::shared_ptr<TextIndexTokensCache> Context::getTextIndexTokensCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->text_index_tokens_cache;
}

void Context::clearTextIndexTokensCache() const
{
    auto cache = getTextIndexTokensCache();

    /// Clear the cache without holding context mutex to avoid blocking context for a long time
    if (cache)
        cache->clear();
}

void Context::setTextIndexHeaderCache(const String & cache_policy, size_t max_size_in_bytes, size_t max_entries, double size_ratio)
{
    std::lock_guard lock(shared->mutex);

    if (shared->text_index_header_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Text index header cache has been already created.");

    shared->text_index_header_cache = std::make_shared<TextIndexHeaderCache>(cache_policy, max_size_in_bytes, max_entries, size_ratio);
}

void Context::updateTextIndexHeaderCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size)
{
    std::lock_guard lock(shared->mutex);

    if (!shared->text_index_header_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Text index header cache was not created yet.");

    size_t size = config.getUInt64("text_index_header_cache_size", DEFAULT_TEXT_INDEX_HEADER_CACHE_MAX_SIZE);
    size_t max_entries = config.getUInt64("text_index_header_cache_max_entries", DEFAULT_TEXT_INDEX_HEADER_CACHE_MAX_ENTRIES);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered text index header cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }
    shared->text_index_header_cache->setMaxSizeInBytes(size);
    shared->text_index_header_cache->setMaxCount(max_entries);
}

std::shared_ptr<TextIndexHeaderCache> Context::getTextIndexHeaderCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->text_index_header_cache;
}

void Context::clearTextIndexHeaderCache() const
{
    auto cache = getTextIndexHeaderCache();

    /// Clear the cache without holding context mutex to avoid blocking context for a long time
    if (cache)
        cache->clear();
}

void Context::setTextIndexPostingsCache(const String & cache_policy, size_t max_size_in_bytes, size_t max_entries, double size_ratio)
{
    std::lock_guard lock(shared->mutex);

    if (shared->text_index_postings_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Text index posting list cache has been already created.");

    shared->text_index_postings_cache = std::make_shared<TextIndexPostingsCache>(cache_policy, max_size_in_bytes, max_entries, size_ratio);
}

void Context::updateTextIndexPostingsCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size)
{
    std::lock_guard lock(shared->mutex);

    if (!shared->text_index_postings_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Text index posting list cache was not created yet.");

    size_t size = config.getUInt64("text_index_postings_cache_size", DEFAULT_TEXT_INDEX_POSTINGS_CACHE_MAX_SIZE);
    size_t max_entries = config.getUInt64("text_index_postings_cache_max_entries", DEFAULT_TEXT_INDEX_POSTINGS_CACHE_MAX_ENTRIES);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered text index posting list cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }
    shared->text_index_postings_cache->setMaxSizeInBytes(size);
    shared->text_index_postings_cache->setMaxCount(max_entries);
}

std::shared_ptr<TextIndexPostingsCache> Context::getTextIndexPostingsCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->text_index_postings_cache;
}

void Context::clearTextIndexPostingsCache() const
{
    auto cache = getTextIndexPostingsCache();

    /// Clear the cache without holding context mutex to avoid blocking context for a long time
    if (cache)
        cache->clear();
}

void Context::setMMappedFileCache(size_t max_cache_size_in_num_entries)
{
    std::lock_guard lock(shared->mutex);

    if (shared->mmap_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mapped file cache has been already created.");

    shared->mmap_cache = std::make_shared<MMappedFileCache>(max_cache_size_in_num_entries);
}

void Context::updateMMappedFileCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size)
{
    std::lock_guard lock(shared->mutex);

    if (!shared->mmap_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mapped file cache was not created yet.");

    size_t size = config.getUInt64("mmap_cache_size", DEFAULT_MMAP_CACHE_MAX_SIZE);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered mmap file cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }
    shared->mmap_cache->setMaxSizeInBytes(size);
}

MMappedFileCachePtr Context::getMMappedFileCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->mmap_cache;
}

void Context::clearMMappedFileCache() const
{
    MMappedFileCachePtr cache = getMMappedFileCache();

    /// Clear the cache without holding context mutex to avoid blocking context for a long time
    if (cache)
        cache->clear();
}

#if USE_AVRO
void Context::setIcebergMetadataFilesCache(const String & cache_policy, size_t max_size_in_bytes, size_t max_entries, double size_ratio)
{
    std::lock_guard lock(shared->mutex);

    if (shared->iceberg_metadata_files_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Iceberg metadata cache has been already created.");

    shared->iceberg_metadata_files_cache = std::make_shared<IcebergMetadataFilesCache>(cache_policy, max_size_in_bytes, max_entries, size_ratio);
}

void Context::updateIcebergMetadataFilesCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size)
{
    std::lock_guard lock(shared->mutex);

    if (!shared->iceberg_metadata_files_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Iceberg metadata cache was not created yet.");

    size_t size = config.getUInt64("iceberg_metadata_files_cache_size", DEFAULT_ICEBERG_METADATA_CACHE_MAX_SIZE);
    size_t max_entries = config.getUInt64("iceberg_metadata_files_cache_max_entries", DEFAULT_ICEBERG_METADATA_CACHE_MAX_ENTRIES);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered Iceberg metadata cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }
    shared->iceberg_metadata_files_cache->setMaxSizeInBytes(size);
    shared->iceberg_metadata_files_cache->setMaxCount(max_entries);
}

std::shared_ptr<IcebergMetadataFilesCache> Context::getIcebergMetadataFilesCache() const
{
    std::lock_guard lock(shared->mutex);
    return shared->iceberg_metadata_files_cache;
}

void Context::clearIcebergMetadataFilesCache() const
{
    auto cache = getIcebergMetadataFilesCache();

    /// Clear the cache without holding context mutex to avoid blocking context for a long time
    if (cache)
        cache->clear();
}

void Context::setPaimonMetadataFilesCache(const String & cache_policy, size_t max_size_in_bytes, size_t max_entries, double size_ratio)
{
    std::lock_guard lock(shared->mutex);

    if (shared->paimon_metadata_files_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Paimon metadata cache has been already created.");

    shared->paimon_metadata_files_cache = std::make_shared<PaimonMetadataFilesCache>(cache_policy, max_size_in_bytes, max_entries, size_ratio);
}

void Context::updatePaimonMetadataFilesCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size)
{
    std::lock_guard lock(shared->mutex);

    if (!shared->paimon_metadata_files_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Paimon metadata cache was not created yet.");

    size_t size = config.getUInt64("paimon_metadata_files_cache_size", DEFAULT_PAIMON_METADATA_CACHE_MAX_SIZE);
    size_t max_entries = config.getUInt64("paimon_metadata_files_cache_max_entries", DEFAULT_PAIMON_METADATA_CACHE_MAX_ENTRIES);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered Paimon metadata cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }
    shared->paimon_metadata_files_cache->setMaxSizeInBytes(size);
    shared->paimon_metadata_files_cache->setMaxCount(max_entries);
}

std::shared_ptr<PaimonMetadataFilesCache> Context::getPaimonMetadataFilesCache() const
{
    std::lock_guard lock(shared->mutex);
    return shared->paimon_metadata_files_cache;
}

void Context::clearPaimonMetadataFilesCache() const
{
    auto cache = getPaimonMetadataFilesCache();

    /// Clear the cache without holding context mutex to avoid blocking context for a long time
    if (cache)
        cache->clear();
}
#endif

#if USE_PARQUET
void Context::setParquetMetadataCache(const String & cache_policy, size_t max_size_in_bytes, size_t max_entries, double size_ratio)
{
    std::lock_guard lock(shared->mutex);

    if (shared->parquet_metadata_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Parquet metadata cache has been already created.");

    shared->parquet_metadata_cache = std::make_shared<ParquetMetadataCache>(cache_policy, max_size_in_bytes, max_entries, size_ratio);
}

void Context::updateParquetMetadataCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size)
{
    std::lock_guard lock(shared->mutex);

    if (!shared->parquet_metadata_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Parquet metadata cache was not created yet.");

    size_t size = config.getUInt64("parquet_metadata_cache_size", DEFAULT_PARQUET_METADATA_CACHE_MAX_SIZE);
    size_t max_entries = config.getUInt64("parquet_metadata_cache_max_entries", DEFAULT_PARQUET_METADATA_CACHE_MAX_ENTRIES);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered Parquet metadata cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }
    shared->parquet_metadata_cache->setMaxSizeInBytes(size);
    shared->parquet_metadata_cache->setMaxCount(max_entries);
}

std::shared_ptr<ParquetMetadataCache> Context::getParquetMetadataCache() const
{
    SharedLockGuard lock(shared->mutex);

    if (!shared->parquet_metadata_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Parquet metadata cache was not created yet.");
    return shared->parquet_metadata_cache;
}

std::shared_ptr<ParquetMetadataCache> Context::tryGetParquetMetadataCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->parquet_metadata_cache;
}

void Context::clearParquetMetadataCache() const
{
    auto cache = getParquetMetadataCache();

    /// Clear the cache without holding context mutex to avoid blocking context for a long time
    if (cache)
        cache->clear();
}
#endif

#if USE_VORTEX
void Context::setVortexMetadataCache(size_t max_size_in_bytes, size_t max_entries)
{
    std::lock_guard lock(shared->mutex);

    if (shared->vortex_metadata_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Vortex metadata cache has been already created.");

    shared->vortex_metadata_cache = std::make_shared<Vortex::VortexMetadataCache>(max_size_in_bytes, max_entries);
}

void Context::updateVortexMetadataCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size)
{
    std::lock_guard lock(shared->mutex);

    if (!shared->vortex_metadata_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Vortex metadata cache was not created yet.");

    size_t size = config.getUInt64("vortex_metadata_cache_size", DEFAULT_VORTEX_METADATA_CACHE_MAX_SIZE);
    size_t max_entries = config.getUInt64("vortex_metadata_cache_max_entries", DEFAULT_VORTEX_METADATA_CACHE_MAX_ENTRIES);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered Vortex metadata cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }
    shared->vortex_metadata_cache->setMaxSizeInBytes(size);
    shared->vortex_metadata_cache->setMaxCount(max_entries);
}

std::shared_ptr<Vortex::VortexMetadataCache> Context::tryGetVortexMetadataCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->vortex_metadata_cache;
}

void Context::clearVortexMetadataCache() const
{
    /// Clear the cache without holding context mutex to avoid blocking context for a long time
    if (auto cache = tryGetVortexMetadataCache())
        cache->clear();
}
#endif

void Context::setQueryConditionCache(const String & cache_policy, size_t max_size_in_bytes, double size_ratio)
{
    std::lock_guard lock(shared->mutex);

    if (shared->query_condition_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mark filter cache has been already create.");

    shared->query_condition_cache = std::make_shared<QueryConditionCache>(cache_policy, max_size_in_bytes, size_ratio);
}

QueryConditionCachePtr Context::getQueryConditionCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->query_condition_cache;
}

void Context::updateQueryConditionCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size)
{
    std::lock_guard lock(shared->mutex);

    if (!shared->query_condition_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Query condition cache was not created yet.");

    size_t size = config.getUInt64("query_condition_cache_size", DEFAULT_QUERY_CONDITION_CACHE_MAX_SIZE);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered query condition cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }
    shared->query_condition_cache->setMaxSizeInBytes(size);
}

void Context::clearQueryConditionCache() const
{
    std::lock_guard lock(shared->mutex);

    if (shared->query_condition_cache)
        shared->query_condition_cache->clear();
}

void Context::setAICallResultCache(size_t max_size_in_bytes, UInt64 ttl_seconds)
{
    std::lock_guard lock(shared->mutex);

    if (shared->ai_call_result_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "AI call result cache has been already created.");

    shared->ai_call_result_cache = std::make_shared<AICallResultCache>(max_size_in_bytes, ttl_seconds);
}

AICallResultCachePtr Context::getAICallResultCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->ai_call_result_cache;
}

void Context::updateAICallResultCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size)
{
    std::lock_guard lock(shared->mutex);

    if (!shared->ai_call_result_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "AI call result cache was not created yet.");

    size_t size = config.getUInt64("ai_call_result_cache_size", DEFAULT_AI_CALL_RESULT_CACHE_MAX_SIZE);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered AI call result cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }
    shared->ai_call_result_cache->setMaxSizeInBytes(size);
    shared->ai_call_result_cache->setTTL(config.getUInt64("ai_call_result_cache_ttl", DEFAULT_AI_CALL_RESULT_CACHE_TTL));
}

void Context::clearAICallResultCache() const
{
    std::lock_guard lock(shared->mutex);

    if (shared->ai_call_result_cache)
        shared->ai_call_result_cache->clear();
}

void Context::setQueryConditionCacheSink(QueryConditionCacheSinkPtr sink)
{
    /// Per-query member set once before execution; no lock needed.
    query_condition_cache_sink = std::move(sink);
}

QueryConditionCacheSinkPtr Context::getQueryConditionCacheSink() const
{
    return query_condition_cache_sink;
}

void Context::setEncryptionHeaderCache(const String & cache_policy, size_t max_size_in_bytes, double size_ratio)
{
    std::lock_guard lock(shared->mutex);

    if (shared->encryption_header_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Encryption header cache has been already created.");

    shared->encryption_header_cache = std::make_shared<EncryptionHeaderCache>(cache_policy, max_size_in_bytes, size_ratio);
}

EncryptionHeaderCachePtr Context::getEncryptionHeaderCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->encryption_header_cache;
}

void Context::updateEncryptionHeaderCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size)
{
    std::lock_guard lock(shared->mutex);

    if (!shared->encryption_header_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Encryption header cache was not created yet.");

    size_t size = config.getUInt64("encryption_header_cache_size", DEFAULT_ENCRYPTION_HEADER_CACHE_MAX_SIZE);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered encryption header cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }
    shared->encryption_header_cache->setMaxSizeInBytes(size);
}

void Context::clearEncryptionHeaderCache() const
{
    std::lock_guard lock(shared->mutex);

    if (shared->encryption_header_cache)
        shared->encryption_header_cache->clear();
}


void Context::setQueryResultCache(size_t max_size_in_bytes, size_t max_entries, size_t max_entry_size_in_bytes, size_t max_entry_size_in_rows)
{
    std::lock_guard lock(shared->mutex);

    if (shared->query_result_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Query cache has been already created.");

    shared->query_result_cache = std::make_shared<QueryResultCache>(max_size_in_bytes, max_entries, max_entry_size_in_bytes, max_entry_size_in_rows);
}

void Context::updateQueryResultCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size)
{
    std::lock_guard lock(shared->mutex);

    if (!shared->query_result_cache)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Query cache was not created yet.");

    size_t size = config.getUInt64("query_cache.max_size_in_bytes", DEFAULT_QUERY_RESULT_CACHE_MAX_SIZE);
    size_t max_entries = config.getUInt64("query_cache.max_entries", DEFAULT_QUERY_RESULT_CACHE_MAX_ENTRIES);
    size_t max_entry_size_in_bytes = config.getUInt64("query_cache.max_entry_size_in_bytes", DEFAULT_QUERY_RESULT_CACHE_MAX_ENTRY_SIZE_IN_BYTES);
    size_t max_entry_size_in_rows = config.getUInt64("query_cache.max_entry_size_in_rows", DEFAULT_QUERY_RESULT_CACHE_MAX_ENTRY_SIZE_IN_ROWS);
    if (size > max_cache_size)
    {
        size = max_cache_size;
        LOG_DEBUG(shared->log, "Lowered query result cache size to {} because the system has limited RAM", formatReadableSizeWithBinarySuffix(size));
    }
    shared->query_result_cache->updateConfiguration(size, max_entries, max_entry_size_in_bytes, max_entry_size_in_rows);
}

QueryResultCachePtr Context::getQueryResultCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->query_result_cache;
}

void Context::clearQueryResultCache(const std::optional<String> & tag) const
{
    QueryResultCachePtr cache = getQueryResultCache();

    /// Clear the cache without holding context mutex to avoid blocking context for a long time
    if (cache)
        cache->clear(tag);

    /// The entries of the query result cache on disk live in the filesystem cache selected by setting
    /// `query_cache_on_disk_cache_name` of this query (or of the user's settings profile).
    QueryResultCacheOnDisk::clear(getSettingsRef(), tag);
}

void Context::clearCaches() const
{
    /// These take the context mutex themselves.
    clearPageCache();
    clearColumnsCache();

    std::lock_guard lock(shared->mutex);

    /// Each cache is null-checked because some `Context` users intentionally do
    /// not initialize the full set of caches; matches the single-cache
    /// `clear<X>Cache` methods.

    if (shared->uncompressed_cache)
        shared->uncompressed_cache->clear();

    if (shared->mark_cache)
        shared->mark_cache->clear();

    if (shared->primary_index_cache)
        shared->primary_index_cache->clear();

    if (shared->statistics_cache)
        shared->statistics_cache->clear();

    if (shared->index_uncompressed_cache)
        shared->index_uncompressed_cache->clear();

    if (shared->index_mark_cache)
        shared->index_mark_cache->clear();

    if (shared->vector_similarity_index_cache)
        shared->vector_similarity_index_cache->clear();

    if (shared->text_index_tokens_cache)
        shared->text_index_tokens_cache->clear();

    if (shared->text_index_header_cache)
        shared->text_index_header_cache->clear();

    if (shared->text_index_postings_cache)
        shared->text_index_postings_cache->clear();

    if (shared->mmap_cache)
        shared->mmap_cache->clear();

    if (shared->query_condition_cache)
        shared->query_condition_cache->clear();

    if (shared->ai_call_result_cache)
        shared->ai_call_result_cache->clear();

    /// UNIQUE KEY delete-bitmap cache is optional (zero size disables it),
    /// so the null check stays non-fatal. Without clearing, a renamed /
    /// dropped non-UUID table whose `disk:relpath` cache identity gets
    /// reused could see stale bitmaps from the prior table.
    if (shared->delete_bitmap_cache)
        shared->delete_bitmap_cache->clear();

    /// Intentionally not clearing the query result cache which is transactionally inconsistent by design.
}

void Context::setCanUseQueryResultCache(bool can_use_query_result_cache_)
{
    can_use_query_result_cache = can_use_query_result_cache_;
}

bool Context::getCanUseQueryResultCache() const
{
    return can_use_query_result_cache;
}

void Context::setAsynchronousMetrics(AsynchronousMetrics * asynchronous_metrics_)
{
    std::lock_guard lock(shared->mutex);
    shared->asynchronous_metrics = asynchronous_metrics_;
}

AsynchronousMetrics * Context::getAsynchronousMetrics() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->asynchronous_metrics;
}

ThreadPool & Context::getPrefetchThreadpool() const
{
    callOnce(shared->prefetch_threadpool_initialized, [&] {
        auto pool_size = shared->server_settings[ServerSetting::prefetch_threadpool_pool_size];
        auto queue_size = shared->server_settings[ServerSetting::prefetch_threadpool_queue_size];

        shared->prefetch_threadpool = std::make_unique<ThreadPool>(
            CurrentMetrics::IOPrefetchThreads, CurrentMetrics::IOPrefetchThreadsActive, CurrentMetrics::IOPrefetchThreadsScheduled, pool_size, pool_size, queue_size);
    });

    return *shared->prefetch_threadpool;
}

size_t Context::getPrefetchThreadpoolSize() const
{
    return shared->server_settings[ServerSetting::prefetch_threadpool_pool_size];
}

ThreadPool & Context::getBuildVectorSimilarityIndexThreadPool() const
{
    callOnce(
        shared->build_vector_similarity_index_threadpool_initialized,
        [&]
        {
            size_t pool_size = shared->server_settings[ServerSetting::max_build_vector_similarity_index_thread_pool_size] > 0
                ? shared->server_settings[ServerSetting::max_build_vector_similarity_index_thread_pool_size]
                : getNumberOfCPUCoresToUse();
            shared->build_vector_similarity_index_threadpool = std::make_unique<ThreadPool>(
                CurrentMetrics::BuildVectorSimilarityIndexThreads,
                CurrentMetrics::BuildVectorSimilarityIndexThreadsActive,
                CurrentMetrics::BuildVectorSimilarityIndexThreadsScheduled,
                pool_size);
        });
    return *shared->build_vector_similarity_index_threadpool;
}

BackgroundSchedulePoolPtr Context::getBufferFlushSchedulePool() const
{
    callOnce(shared->buffer_flush_schedule_pool_initialized, [&] {
        auto created_pool = BackgroundSchedulePool::create(
            shared->server_settings[ServerSetting::background_buffer_flush_schedule_pool_size],
            shared->server_settings[ServerSetting::background_schedule_pool_initial_size],
            /*max_parallel_tasks_per_type_ratio*/ 0,
            CurrentMetrics::BackgroundBufferFlushSchedulePoolTask,
            CurrentMetrics::BackgroundBufferFlushSchedulePoolSize,
            ThreadName::BACKGROUND_BUFFER_FLUSH_SCHEDULE_POOL);
        std::lock_guard lock(shared->schedule_pools_mutex);
        shared->buffer_flush_schedule_pool = std::move(created_pool);
    });

    SharedLockGuard lock(shared->schedule_pools_mutex);
    return shared->buffer_flush_schedule_pool;
}

BackgroundTaskSchedulingSettings Context::getBackgroundProcessingTaskSchedulingSettings() const
{
    BackgroundTaskSchedulingSettings task_settings;

    const auto & config = getConfigRefSlow();
    task_settings.thread_sleep_seconds = config.getDouble("background_processing_pool_thread_sleep_seconds", 10);
    task_settings.thread_sleep_seconds_random_part = config.getDouble("background_processing_pool_thread_sleep_seconds_random_part", 1.0);
    task_settings.thread_sleep_seconds_if_nothing_to_do = config.getDouble("background_processing_pool_thread_sleep_seconds_if_nothing_to_do", 0.1);
    task_settings.task_sleep_seconds_when_no_work_min = config.getDouble("background_processing_pool_task_sleep_seconds_when_no_work_min", 10);
    task_settings.task_sleep_seconds_when_no_work_max = config.getDouble("background_processing_pool_task_sleep_seconds_when_no_work_max", 600);
    task_settings.task_sleep_seconds_when_no_work_multiplier = config.getDouble("background_processing_pool_task_sleep_seconds_when_no_work_multiplier", 1.1);
    task_settings.task_sleep_seconds_when_no_work_random_part = config.getDouble("background_processing_pool_task_sleep_seconds_when_no_work_random_part", 1.0);
    return task_settings;
}

BackgroundTaskSchedulingSettings Context::getBackgroundMoveTaskSchedulingSettings() const
{
    BackgroundTaskSchedulingSettings task_settings;

    const auto & config = getConfigRefSlow();
    task_settings.thread_sleep_seconds = config.getDouble("background_move_processing_pool_thread_sleep_seconds", 10);
    task_settings.thread_sleep_seconds_random_part = config.getDouble("background_move_processing_pool_thread_sleep_seconds_random_part", 1.0);
    task_settings.thread_sleep_seconds_if_nothing_to_do = config.getDouble("background_move_processing_pool_thread_sleep_seconds_if_nothing_to_do", 0.1);
    task_settings.task_sleep_seconds_when_no_work_min = config.getDouble("background_move_processing_pool_task_sleep_seconds_when_no_work_min", 10);
    task_settings.task_sleep_seconds_when_no_work_max = config.getDouble("background_move_processing_pool_task_sleep_seconds_when_no_work_max", 600);
    task_settings.task_sleep_seconds_when_no_work_multiplier = config.getDouble("background_move_processing_pool_task_sleep_seconds_when_no_work_multiplier", 1.1);
    task_settings.task_sleep_seconds_when_no_work_random_part = config.getDouble("background_move_processing_pool_task_sleep_seconds_when_no_work_random_part", 1.0);

    return task_settings;
}

BackgroundTaskSchedulingSettings Context::getBackgroundStreamingTaskSchedulingSettings() const
{
    BackgroundTaskSchedulingSettings task_settings;

    const auto & config = getConfigRefSlow();
    task_settings.thread_sleep_seconds = config.getDouble("background_streaming_processing_pool_thread_sleep_seconds", 10);
    task_settings.thread_sleep_seconds_random_part = config.getDouble("background_streaming_processing_pool_thread_sleep_seconds_random_part", 1.0);
    task_settings.thread_sleep_seconds_if_nothing_to_do = config.getDouble("background_streaming_processing_pool_thread_sleep_seconds_if_nothing_to_do", 0.1);
    task_settings.task_sleep_seconds_when_no_work_min = config.getDouble("background_streaming_processing_pool_task_sleep_seconds_when_no_work_min", 10);
    task_settings.task_sleep_seconds_when_no_work_max = config.getDouble("background_streaming_processing_pool_task_sleep_seconds_when_no_work_max", 600);
    task_settings.task_sleep_seconds_when_no_work_multiplier = config.getDouble("background_streaming_processing_pool_task_sleep_seconds_when_no_work_multiplier", 1.1);
    task_settings.task_sleep_seconds_when_no_work_random_part = config.getDouble("background_streaming_processing_pool_task_sleep_seconds_when_no_work_random_part", 1.0);

    return task_settings;
}

BackgroundSchedulePoolPtr Context::getSchedulePool() const
{
    callOnce(
        shared->schedule_pool_initialized,
        [&]
        {
            auto created_pool = BackgroundSchedulePool::create(
                shared->server_settings[ServerSetting::background_schedule_pool_size],
                shared->server_settings[ServerSetting::background_schedule_pool_initial_size],
                static_cast<double>(shared->server_settings[ServerSetting::background_schedule_pool_max_parallel_tasks_per_type_ratio]),
                CurrentMetrics::BackgroundSchedulePoolTask,
                CurrentMetrics::BackgroundSchedulePoolSize,
                DB::ThreadName::BACKGROUND_SCHEDULE_POOL);
            std::lock_guard lock(shared->schedule_pools_mutex);
            shared->schedule_pool = std::move(created_pool);
        });

    SharedLockGuard lock(shared->schedule_pools_mutex);
    return shared->schedule_pool;
}

BackgroundSchedulePoolPtr Context::getDistributedSchedulePool() const
{
    callOnce(shared->distributed_schedule_pool_initialized, [&] {
        auto created_pool = BackgroundSchedulePool::create(
            shared->server_settings[ServerSetting::background_distributed_schedule_pool_size],
            shared->server_settings[ServerSetting::background_schedule_pool_initial_size],
            /*max_parallel_tasks_per_type_ratio*/ 0,
            CurrentMetrics::BackgroundDistributedSchedulePoolTask,
            CurrentMetrics::BackgroundDistributedSchedulePoolSize,
            DB::ThreadName::DISTRIBUTED_SCHEDULE_POOL);
        std::lock_guard lock(shared->schedule_pools_mutex);
        shared->distributed_schedule_pool = std::move(created_pool);
    });

    SharedLockGuard lock(shared->schedule_pools_mutex);
    return shared->distributed_schedule_pool;
}

#if defined(OS_LINUX) || defined(OS_DARWIN)
std::shared_ptr<DirectoryWatchReactor> Context::getDirectoryWatchReactor() const
{
    callOnce(shared->directory_watch_reactor_initialized, [&]
    {
        auto created_reactor = std::make_shared<DirectoryWatchReactor>();
        std::lock_guard lock(shared->directory_watch_reactor_mutex);
        shared->directory_watch_reactor = std::move(created_reactor);
    });

    std::lock_guard lock(shared->directory_watch_reactor_mutex);
    return shared->directory_watch_reactor;
}
#endif

BackgroundSchedulePoolPtr Context::getMessageBrokerSchedulePool() const
{
    callOnce(shared->message_broker_schedule_pool_initialized, [&] {
        auto created_pool = BackgroundSchedulePool::create(
            shared->server_settings[ServerSetting::background_message_broker_schedule_pool_size],
            shared->server_settings[ServerSetting::background_schedule_pool_initial_size],
            /*max_parallel_tasks_per_type_ratio*/ 0,
            CurrentMetrics::BackgroundMessageBrokerSchedulePoolTask,
            CurrentMetrics::BackgroundMessageBrokerSchedulePoolSize,
            DB::ThreadName::MSG_BROKER_SCHEDULE_POOL);
        std::lock_guard lock(shared->schedule_pools_mutex);
        shared->message_broker_schedule_pool = std::move(created_pool);
    });

    SharedLockGuard lock(shared->schedule_pools_mutex);
    return shared->message_broker_schedule_pool;
}

BackgroundSchedulePoolPtr Context::getIcebergSchedulePool() const
{
    callOnce(shared->iceberg_schedule_pool_initialized, [&] {
        auto created_pool = BackgroundSchedulePool::create(
            shared->server_settings[ServerSetting::iceberg_background_schedule_pool_size],
            shared->server_settings[ServerSetting::background_schedule_pool_initial_size],
            /*max_parallel_tasks_per_type_ratio*/ 0,
            CurrentMetrics::IcebergSchedulePoolTask,
            CurrentMetrics::IcebergSchedulePoolSize,
            DB::ThreadName::ICEBERG_SCHEDULE_POOL);
        std::lock_guard lock(shared->schedule_pools_mutex);
        shared->iceberg_schedule_pool = std::move(created_pool);
    });

    SharedLockGuard lock(shared->schedule_pools_mutex);
    return shared->iceberg_schedule_pool;
}

BackgroundSchedulePoolPtr Context::getStreamingSchedulePool() const
{
    callOnce(shared->streaming_schedule_pool_initialized, [&] {
        auto created_pool = BackgroundSchedulePool::create(
            shared->server_settings[ServerSetting::background_streaming_schedule_pool_size],
            shared->server_settings[ServerSetting::background_schedule_pool_initial_size],
            /*max_parallel_tasks_per_type_ratio*/ 0,
            CurrentMetrics::BackgroundStreamingSchedulePoolTask,
            CurrentMetrics::BackgroundStreamingSchedulePoolSize,
            DB::ThreadName::BACKGROUND_STREAMING_SCHEDULE_POOL);
        std::lock_guard lock(shared->schedule_pools_mutex);
        shared->streaming_schedule_pool = std::move(created_pool);
    });

    SharedLockGuard lock(shared->schedule_pools_mutex);
    return shared->streaming_schedule_pool;
}

BackgroundSchedulePoolPtr Context::getBufferFlushSchedulePoolIfExists() const
{
    SharedLockGuard lock(shared->schedule_pools_mutex);
    return shared->buffer_flush_schedule_pool;
}

BackgroundSchedulePoolPtr Context::getSchedulePoolIfExists() const
{
    SharedLockGuard lock(shared->schedule_pools_mutex);
    return shared->schedule_pool;
}

BackgroundSchedulePoolPtr Context::getDistributedSchedulePoolIfExists() const
{
    SharedLockGuard lock(shared->schedule_pools_mutex);
    return shared->distributed_schedule_pool;
}

BackgroundSchedulePoolPtr Context::getMessageBrokerSchedulePoolIfExists() const
{
    SharedLockGuard lock(shared->schedule_pools_mutex);
    return shared->message_broker_schedule_pool;
}

BackgroundSchedulePoolPtr Context::getIcebergSchedulePoolIfExists() const
{
    SharedLockGuard lock(shared->schedule_pools_mutex);
    return shared->iceberg_schedule_pool;
}

BackgroundSchedulePoolPtr Context::getStreamingSchedulePoolIfExists() const
{
    SharedLockGuard lock(shared->schedule_pools_mutex);
    return shared->streaming_schedule_pool;
}

void Context::configureServerWideThrottling()
{
    if (shared->application_type == ApplicationType::LOCAL || shared->application_type == ApplicationType::SERVER || shared->application_type == ApplicationType::DISKS)
        shared->server_settings.loadSettingsFromConfig(Poco::Util::Application::instance().config());
    if (shared->application_type == ApplicationType::SERVER)
        shared->configureServerWideThrottling();
}

ThrottlerPtr Context::getReplicatedFetchesThrottler() const
{
    return shared->replicated_fetches_throttler;
}

ThrottlerPtr Context::getReplicatedSendsThrottler() const
{
    return shared->replicated_sends_throttler;
}

ThrottlerPtr Context::getServerWideRemoteReadThrottler() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->remote_read_throttler;
}

ThrottlerPtr Context::getServerWideRemoteWriteThrottler() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->remote_write_throttler;
}

ThrottlerPtr Context::getServerWideLocalReadThrottler() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->local_read_throttler;
}

ThrottlerPtr Context::getServerWideLocalWriteThrottler() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->local_write_throttler;
}

ThrottlerPtr Context::getRemoteReadThrottler(std::optional<UInt64> bandwidth) const
{
    ThrottlerPtr throttler = getServerWideRemoteReadThrottler();

    /// User-level throttler (`max_network_bandwidth_for_user` / `max_network_bandwidth_for_all_users`).
    if (auto process_list_element = getProcessListElementSafe())
        addThrottler(throttler, process_list_element->getUserNetworkThrottler());

    /// This mutex cannot be upgraded, so the shared lock is released before the exclusive one below.
    if (!bandwidth)
    {
        SharedLockGuard settings_lock(mutex);
        bandwidth = getSettingsRef()[Setting::max_remote_read_network_bandwidth];
    }

    if (*bandwidth)
    {
        std::lock_guard lock(mutex);
        if (!remote_read_query_throttler)
            remote_read_query_throttler = std::make_shared<Throttler>(*bandwidth, throttler, ProfileEvents::QueryRemoteReadThrottlerBytes, ProfileEvents::QueryRemoteReadThrottlerSleepMicroseconds);
        throttler = remote_read_query_throttler;
    }
    return throttler;
}

ThrottlerPtr Context::getRemoteWriteThrottler(std::optional<UInt64> bandwidth) const
{
    ThrottlerPtr throttler = getServerWideRemoteWriteThrottler();

    /// User-level throttler (`max_network_bandwidth_for_user` / `max_network_bandwidth_for_all_users`).
    if (auto process_list_element = getProcessListElementSafe())
        addThrottler(throttler, process_list_element->getUserNetworkThrottler());

    /// This mutex cannot be upgraded, so the shared lock is released before the exclusive one below.
    if (!bandwidth)
    {
        SharedLockGuard settings_lock(mutex);
        bandwidth = getSettingsRef()[Setting::max_remote_write_network_bandwidth];
    }

    if (*bandwidth)
    {
        std::lock_guard lock(mutex);
        if (!remote_write_query_throttler)
            remote_write_query_throttler = std::make_shared<Throttler>(*bandwidth, throttler, ProfileEvents::QueryRemoteWriteThrottlerBytes, ProfileEvents::QueryRemoteWriteThrottlerSleepMicroseconds);
        throttler = remote_write_query_throttler;
    }
    return throttler;
}

ThrottlerPtr Context::getLocalReadThrottler(std::optional<UInt64> bandwidth) const
{
    ThrottlerPtr throttler = getServerWideLocalReadThrottler();

    /// This mutex cannot be upgraded, so the shared lock is released before the exclusive one below.
    if (!bandwidth)
    {
        SharedLockGuard settings_lock(mutex);
        bandwidth = getSettingsRef()[Setting::max_local_read_bandwidth];
    }

    if (*bandwidth)
    {
        std::lock_guard lock(mutex);
        if (!local_read_query_throttler)
        {
            auto query_throttler = std::make_shared<Throttler>(*bandwidth, throttler, ProfileEvents::QueryLocalReadThrottlerBytes, ProfileEvents::QueryLocalReadThrottlerSleepMicroseconds);
            query_throttler->setLimitsBlockDeviceBandwidth();
            local_read_query_throttler = std::move(query_throttler);
        }
        throttler = local_read_query_throttler;
    }
    return throttler;
}

ThrottlerPtr Context::getLocalWriteThrottler(std::optional<UInt64> bandwidth) const
{
    ThrottlerPtr throttler = getServerWideLocalWriteThrottler();

    /// This mutex cannot be upgraded, so the shared lock is released before the exclusive one below.
    if (!bandwidth)
    {
        SharedLockGuard settings_lock(mutex);
        bandwidth = getSettingsRef()[Setting::max_local_write_bandwidth];
    }

    if (*bandwidth)
    {
        std::lock_guard lock(mutex);
        if (!local_write_query_throttler)
            local_write_query_throttler = std::make_shared<Throttler>(*bandwidth, throttler, ProfileEvents::QueryLocalWriteThrottlerBytes, ProfileEvents::QueryLocalWriteThrottlerSleepMicroseconds);
        throttler = local_write_query_throttler;
    }
    return throttler;
}

ThrottlerPtr Context::getBackupsThrottler() const
{
    ThrottlerPtr throttler = shared->backups_server_throttler;
    if (auto bandwidth = getSettingsRef()[Setting::max_backup_bandwidth])
    {
        std::lock_guard lock(mutex);
         if (!backups_query_throttler)
            backups_query_throttler = std::make_shared<Throttler>(bandwidth, throttler, ProfileEvents::QueryBackupThrottlerBytes, ProfileEvents::QueryBackupThrottlerSleepMicroseconds);
        throttler = backups_query_throttler;
    }
    return throttler;
}

ThrottlerPtr Context::getMutationsThrottler() const
{
    return shared->mutations_throttler;
}

ThrottlerPtr Context::getMergesThrottler() const
{
    return shared->merges_throttler;
}

ThrottlerPtr Context::getServerWideDistributedCacheReadThrottler() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->distributed_cache_read_throttler == shared->remote_read_throttler ? nullptr : shared->distributed_cache_read_throttler;
}

ThrottlerPtr Context::getServerWideDistributedCacheWriteThrottler() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->distributed_cache_write_throttler == shared->remote_write_throttler ? nullptr : shared->distributed_cache_write_throttler;
}

ThrottlerPtr Context::getDistributedCacheReadThrottler() const
{
    ThrottlerPtr throttler;
    {
        SharedLockGuard lock(shared->mutex);
        throttler = shared->distributed_cache_read_throttler;
    }

    /// User-level throttler (`max_network_bandwidth_for_user` / `max_network_bandwidth_for_all_users`).
    /// Writes do not need this here: `WriteBufferFromDistributedCache` also flushes through the
    /// underlying object-storage writer, whose `write_settings.remote_throttler` already carries the
    /// user-level throttler via `getRemoteWriteThrottler`. Splicing it onto the send socket too would
    /// account each byte twice against the same token bucket.
    if (auto process_list_element = getProcessListElementSafe())
        addThrottler(throttler, process_list_element->getUserNetworkThrottler());

    return throttler;
}

ThrottlerPtr Context::getDistributedCacheWriteThrottler() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->distributed_cache_write_throttler;
}

void Context::reloadRemoteThrottlerConfig(size_t read_bandwidth, size_t write_bandwidth) const
{
    if (read_bandwidth)
    {
        std::lock_guard lock(shared->mutex);
        if (!shared->remote_read_throttler)
            shared->remote_read_throttler = std::make_shared<Throttler>(read_bandwidth, ProfileEvents::RemoteReadThrottlerBytes, ProfileEvents::RemoteReadThrottlerSleepMicroseconds);
    }

    if (shared->remote_read_throttler)
        std::static_pointer_cast<Throttler>(shared->remote_read_throttler)->setMaxSpeed(read_bandwidth);

    if (write_bandwidth)
    {
        std::lock_guard lock(shared->mutex);
        if (!shared->remote_write_throttler)
            shared->remote_write_throttler = std::make_shared<Throttler>(write_bandwidth, ProfileEvents::RemoteWriteThrottlerBytes, ProfileEvents::RemoteWriteThrottlerSleepMicroseconds);
    }

    if (shared->remote_write_throttler)
        std::static_pointer_cast<Throttler>(shared->remote_write_throttler)->setMaxSpeed(write_bandwidth);
}

void Context::reloadLocalThrottlerConfig(size_t read_bandwidth, size_t write_bandwidth) const
{
    if (read_bandwidth)
    {
        std::lock_guard lock(shared->mutex);
        if (!shared->local_read_throttler)
        {
            auto throttler = std::make_shared<Throttler>(read_bandwidth);
            throttler->setLimitsBlockDeviceBandwidth();
            shared->local_read_throttler = std::move(throttler);
        }
    }

    if (shared->local_read_throttler)
        std::static_pointer_cast<Throttler>(shared->local_read_throttler)->setMaxSpeed(read_bandwidth);

    if (write_bandwidth)
    {
        std::lock_guard lock(shared->mutex);
        if (!shared->local_write_throttler)
            shared->local_write_throttler = std::make_shared<Throttler>(write_bandwidth);
    }

    if (shared->local_write_throttler)
        std::static_pointer_cast<Throttler>(shared->local_write_throttler)->setMaxSpeed(write_bandwidth);
}

void Context::reloadDistributedCacheThrottlerConfig(size_t read_bandwidth, size_t write_bandwidth) const
{
    std::lock_guard lock(shared->mutex);

    /// While distributed cache throttling is off the member aliases the remote throttler
    /// (see configureServerWideThrottling), so a non-null pointer does not mean it is ours to mutate.
    if (read_bandwidth)
    {
        /// A Throttler captures its parent at construction, so a child built over a different (or absent)
        /// remote throttler must be rebuilt rather than updated in place, or the server-wide remote limit
        /// silently stops applying to distributed cache traffic.
        if (!shared->distributed_cache_read_throttler
            || shared->distributed_cache_read_throttler == shared->remote_read_throttler
            || shared->distributed_cache_read_throttler_parent != shared->remote_read_throttler) // Create throttler
        {
            shared->distributed_cache_read_throttler = std::make_shared<Throttler>(read_bandwidth, shared->remote_read_throttler, ProfileEvents::DistrCacheReadThrottlerBytes, ProfileEvents::DistrCacheReadThrottlerSleepMicroseconds);
            shared->distributed_cache_read_throttler_parent = shared->remote_read_throttler;
        }
        else // Update throttler
            std::static_pointer_cast<Throttler>(shared->distributed_cache_read_throttler)->setMaxSpeed(read_bandwidth);
    }
    else if (shared->distributed_cache_read_throttler != shared->remote_read_throttler) // Delete throttler
        shared->distributed_cache_read_throttler = shared->remote_read_throttler;

    if (write_bandwidth)
    {
        if (!shared->distributed_cache_write_throttler
            || shared->distributed_cache_write_throttler == shared->remote_write_throttler
            || shared->distributed_cache_write_throttler_parent != shared->remote_write_throttler) // Create throttler
        {
            shared->distributed_cache_write_throttler = std::make_shared<Throttler>(write_bandwidth, shared->remote_write_throttler, ProfileEvents::DistrCacheWriteThrottlerBytes, ProfileEvents::DistrCacheWriteThrottlerSleepMicroseconds);
            shared->distributed_cache_write_throttler_parent = shared->remote_write_throttler;
        }
        else // Update throttler
            std::static_pointer_cast<Throttler>(shared->distributed_cache_write_throttler)->setMaxSpeed(write_bandwidth);
    }
    else if (shared->distributed_cache_write_throttler != shared->remote_write_throttler) // Delete throttler
        shared->distributed_cache_write_throttler = shared->remote_write_throttler;
}

bool Context::hasDistributedDDL() const
{
    return getConfigRefSlow().has("distributed_ddl");
}

void Context::setDDLWorker(std::unique_ptr<DDLWorker> ddl_worker, const LoadTaskPtrs & startup_after)
{
    std::lock_guard lock(shared->mutex);
    if (shared->ddl_worker)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "DDL background thread has already been initialized");

    shared->ddl_worker = std::move(ddl_worker);

    auto job = makeLoadJob(
        getGoals(startup_after),
        TablesLoaderBackgroundStartupPoolId,
        "startup ddl worker",
        /// A table that failed to load must not stop distributed DDL on the whole server.
        ignoreDependencyFailure,
        [this] (AsyncLoader &, const LoadJobPtr &)
        {
            std::lock_guard lock2(shared->mutex);
            shared->ddl_worker->startup();
        });

    shared->ddl_worker_startup_task = makeLoadTask(getAsyncLoader(), {job});
    shared->ddl_worker_startup_task->schedule();
}

DDLWorker & Context::getDDLWorker() const
{
    // We have to ensure that DDL worker will not interfere with async loading of tables.
    // For example to prevent creation of a table that already exists, but has not been yet loaded.
    // So we have to wait for all tables to be loaded before starting up DDL worker.
    // NOTE: Possible improvement: above requirement can be loosen by waiting for specific tables to load.
    if (shared->ddl_worker_startup_task)
        waitLoad(shared->ddl_worker_startup_task); // Just wait and do not prioritize, because it depends on all load and startup tasks

    {
        /// Only acquire the lock for reading ddl_worker field.
        /// hasZooKeeper() and hasDistributedDDL() acquire the same lock as well and double acquisition of the lock in shared mode can lead
        /// to a deadlock if an exclusive lock attempt is made in the meantime by another thread.
        SharedLockGuard lock(shared->mutex);
        if (shared->ddl_worker)
            return *shared->ddl_worker;
    }

    if (!hasZooKeeper())
        throw Exception(ErrorCodes::NO_ELEMENTS_IN_CONFIG, "There is no Zookeeper configuration in server config");

    if (!hasDistributedDDL())
        throw Exception(ErrorCodes::NO_ELEMENTS_IN_CONFIG, "There is no DistributedDDL configuration in server config");

    throw Exception(ErrorCodes::NO_ELEMENTS_IN_CONFIG, "DDL background thread is not initialized");
}

namespace
{

void recordZooKeeperConnectionLoss()
{
    /// Use CAS to make sure we only set the timestamp for the first connection loss.
    CurrentMetrics::cas(
        CurrentMetrics::ZooKeeperConnectionLossStartedTimestampSeconds,
        0,
        std::chrono::duration_cast<std::chrono::seconds>(
            std::chrono::system_clock::now().time_since_epoch()
        ).count()
    );
}

/// Waits for the client mutex or another thread's connection attempt. With a query context they end at
/// `get_zookeeper_lock_acquire_timeout_ms` or on cancellation; without one they are unbounded.
class ZooKeeperWaitLimit
{
public:
    explicit ZooKeeperWaitLimit(const Context & context)
    {
        if (!context.hasQueryContext())
            return;
        const auto query_context = context.getQueryContext();
        is_query = true;
        query_status = query_context->getProcessListElementSafe();
        timeout_ms = query_context->getSettingsRef()[Setting::get_zookeeper_lock_acquire_timeout_ms].totalMilliseconds();
        if (timeout_ms)
            deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    }

    std::unique_lock<std::timed_mutex> lock(std::timed_mutex & mutex, const char * lock_name) const
    {
        std::unique_lock lock(mutex, std::defer_lock);
        if (!is_query)
            lock.lock();
        else
            while (!lock.try_lock_for(nextStep()))
                check("acquiring", lock_name);
        return lock;
    }

    void wait(const std::shared_future<void> & finished, const char * attempt_name) const
    {
        if (!is_query)
            finished.wait();
        else
            while (finished.wait_for(nextStep()) != std::future_status::ready)
                check("waiting for", attempt_name);
    }

private:
    [[nodiscard]] std::chrono::steady_clock::duration nextStep() const
    {
        std::chrono::steady_clock::duration step = std::chrono::milliseconds(100);
        if (deadline)
            step = std::clamp(*deadline - std::chrono::steady_clock::now(), std::chrono::steady_clock::duration::zero(), step);
        return step;
    }

    void check(const char * action, const char * what) const
    {
        /// `checkTimeLimit` throws on `KILL QUERY` and in the `throw` overflow mode, and returns false in the `break`
        /// mode; a Keeper getter has no partial result, so it stops there too.
        if (query_status && !query_status->checkTimeLimit())
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Timeout exceeded: elapsed time limit reached while {} {}", action, what);
        if (deadline && std::chrono::steady_clock::now() >= *deadline)
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Timeout exceeded while {} {} ({} ms)", action, what, timeout_ms);
    }

    bool is_query = false;
    QueryStatusPtr query_status;
    UInt64 timeout_ms = 0;
    std::optional<std::chrono::steady_clock::time_point> deadline;
};

}

zkutil::ZooKeeperPtr Context::getZooKeeper() const
{
    auto component_guard = Coordination::setCurrentComponent("Context::getZooKeeper");
    const ZooKeeperWaitLimit limit(*this);
    /// Only an attempt found on the first pass started before this call. Its failure can predate a recovered
    /// connection, so it is not final: the caller then makes or joins one more attempt.
    for (bool first_pass = true;; first_pass = false)
    {
        std::shared_ptr<ZooKeeperConnectionAttempt> attempt;
        bool is_connector = false;
        zkutil::ZooKeeperPtr expired_zookeeper;
        std::optional<zkutil::ZooKeeperArgs> args;
        {
            auto lock = limit.lock(shared->zookeeper_mutex, "ZooKeeper lock");
            if (shared->zookeeper && !shared->zookeeper->expired())
                return shared->zookeeper;

            attempt = shared->zookeeper_connection_attempt;
            if (!attempt)
            {
                if (shared->zookeeper_shut_down)
                    throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS, "ZooKeeper client is shut down");
                expired_zookeeper = shared->zookeeper;
                if (!expired_zookeeper)
                {
                    const auto & config = shared->zookeeper_config ? *shared->zookeeper_config : getConfigRefSlow();
                    args.emplace(config, zkutil::getZooKeeperConfigName(config));
                    args->send_receive_os_threads_nice_value = getServerSettings()[ServerSetting::os_threads_nice_value_zookeeper_client_send_receive];
                    args->enforce_component_tracking = getServerSettings()[ServerSetting::enforce_keeper_component_tracking];
                }
                attempt = std::make_shared<ZooKeeperConnectionAttempt>(args);
                shared->zookeeper_connection_attempt = attempt;
                is_connector = true;
            }
        }

        if (!is_connector)
        {
            limit.wait(attempt->getFuture(), "ZooKeeper connection attempt");
            /// A published client is read under the mutex again: a config reload may have replaced it already.
            if (!first_pass)
                attempt->rethrowIfFailed();
            continue;
        }

        /// From here on every path finishes the attempt exactly once, as the last step.
        try
        {
            Stopwatch watch;
            FailPointInjection::pauseFailPoint(FailPoints::context_zookeeper_connection_attempt_pause);
            zkutil::ZooKeeperPtr zookeeper;
            try
            {
                if (expired_zookeeper)
                {
                    CurrentMetrics::add(CurrentMetrics::ZooKeeperSessionExpired);
                    LOG_DEBUG(shared->log, "Trying to establish a new connection with ZooKeeper");
                }
                if (args)
                    zookeeper = zkutil::ZooKeeper::create(std::move(*args), getZooKeeperLog(), getAggregatedZooKeeperLog());
                else
                    zookeeper = expired_zookeeper->startNewSession();
            }
            catch (const Coordination::Exception & e)
            {
                if (e.code == Coordination::Error::ZCONNECTIONLOSS)
                    recordZooKeeperConnectionLoss();
                throw;
            }

            {
                std::lock_guard lock(shared->zookeeper_mutex);
                chassert(shared->zookeeper_connection_attempt == attempt);
                if (!attempt->isSuperseded())
                {
                    shared->zookeeper = zookeeper;
                    if (shared->zookeeper_server_started)
                        zookeeper->setServerCompletelyStarted();
                    CurrentMetrics::set(CurrentMetrics::ZooKeeperConnectionLossStartedTimestampSeconds, 0);
                    if (auto zookeeper_connection_log = getZooKeeperConnectionLog())
                    {
                        if (expired_zookeeper)
                        {
                            zookeeper_connection_log->addDisconnected(
                                ZooKeeperConnectionLog::default_zookeeper_name, *expired_zookeeper, ZooKeeperConnectionLog::keeper_expired_reason);
                            zookeeper_connection_log->addConnected(
                                ZooKeeperConnectionLog::default_zookeeper_name, *zookeeper, ZooKeeperConnectionLog::keeper_expired_reason);
                        }
                        else
                            zookeeper_connection_log->addConnected(
                                ZooKeeperConnectionLog::default_zookeeper_name, *zookeeper, ZooKeeperConnectionLog::keeper_init_reason);
                    }
                    if (expired_zookeeper)
                        LOG_DEBUG(shared->log, "Establishing a new connection with ZooKeeper took {} ms", watch.elapsedMilliseconds());

                    shared->zookeeper_connection_attempt.reset();
                    attempt->finish();
                    return zookeeper;
                }
            }
            /// Superseded: the discarded session is closed before the attempt is released.
            zookeeper->finalize("Superseded while connecting");
            {
                std::lock_guard lock(shared->zookeeper_mutex);
                shared->zookeeper_connection_attempt.reset();
            }
            attempt->finish();
        }
        catch (...)
        {
            bool superseded = false;
            {
                std::lock_guard lock(shared->zookeeper_mutex);
                if (shared->zookeeper_connection_attempt == attempt)
                    shared->zookeeper_connection_attempt.reset();
                superseded = attempt->isSuperseded();
            }
            /// A superseded attempt has no result, not even an error: its callers retry with the current config.
            if (!superseded)
                attempt->fail(std::current_exception());
            attempt->finish();
        }
    }
}

int64_t Context::getZooKeeperLastZXIDSeen() const
{
    std::lock_guard lock(shared->zookeeper_mutex);
    return shared->zookeeper ? shared->zookeeper->getLastZXIDSeen() : 0;
}

namespace
{

bool checkZooKeeperConfigIsLocal(const Poco::Util::AbstractConfiguration & config, const std::string & config_name)
{
    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys(config_name, keys);

    for (const auto & key : keys)
    {
        if (startsWith(key, "node"))
        {
            String host = config.getString(config_name + "." + key + ".host");
            if (isLocalAddress(DNSResolver::instance().resolveHostAllInOriginOrder(host).front()))
                return true;
        }
    }
    return false;
}

}


bool Context::tryCheckClientConnectionToMyKeeperCluster() const
{
    try
    {
        const auto config_name = zkutil::getZooKeeperConfigName(getConfigRefSlow());
        /// If our server is part of main Keeper cluster
        if (config_name == "keeper_server" || checkZooKeeperConfigIsLocal(getConfigRefSlow(), config_name))
        {
            LOG_DEBUG(shared->log, "Keeper server is participant of the main zookeeper cluster, will try to connect to it");
            getZooKeeper();
            /// Connected, return true
            return true;
        }

        Poco::Util::AbstractConfiguration::Keys keys;
        getConfigRefSlow().keys("auxiliary_zookeepers", keys);

        /// If our server is part of some auxiliary_zookeeper
        for (const auto & aux_zk_name : keys)
        {
            if (checkZooKeeperConfigIsLocal(getConfigRefSlow(), "auxiliary_zookeepers." + aux_zk_name))
            {
                LOG_DEBUG(shared->log, "Our Keeper server is participant of the auxiliary zookeeper cluster ({}), will try to connect to it", aux_zk_name);
                getAuxiliaryZooKeeper(aux_zk_name);
                /// Connected, return true
                return true;
            }
        }

        /// Our server doesn't depend on our Keeper cluster
        return true;
    }
    catch (const std::exception &)
    {
        return false;
    }
}

UInt32 Context::getZooKeeperSessionUptime() const
{
    auto lock = ZooKeeperWaitLimit(*this).lock(shared->zookeeper_mutex, "ZooKeeper lock");
    if (!shared->zookeeper || shared->zookeeper->expired())
        return 0;
    return shared->zookeeper->getSessionUptime();
}

void Context::reconnectZooKeeper(const String & reason) const
{
    auto lock = ZooKeeperWaitLimit(*this).lock(shared->zookeeper_mutex, "ZooKeeper lock");
    if (shared->zookeeper_connection_attempt)
        shared->zookeeper_connection_attempt->supersede();
    if (shared->zookeeper)
    {
        shared->zookeeper->finalize(reason);
        LOG_INFO(shared->log, "ZooKeeper connection closed: {}", reason);
    }
}

void Context::handleSystemZooKeeperConnectionLogAfterInitializationIfNeeded()
{
    std::shared_ptr<ZooKeeperConnectionLog> zookeeper_connection_log;
    {
        SharedLockGuard lock(shared->mutex);
        if (!shared->system_logs)
            return;

        zookeeper_connection_log = shared->system_logs->zookeeper_connection_log;
    }

    if (!zookeeper_connection_log)
        return;

    {
        std::lock_guard lock(shared->zookeeper_mutex);
        if (shared->zookeeper)
        {
            if (zookeeper_connection_log)
                zookeeper_connection_log->addConnected(
                    ZooKeeperConnectionLog::default_zookeeper_name, *shared->zookeeper, ZooKeeperConnectionLog::keeper_init_reason);
        }
    }

    {
        std::lock_guard lock_auxiliary_zookeepers(shared->auxiliary_zookeepers_mutex);
        for (auto & zk : shared->auxiliary_zookeepers)
        {
            if (zookeeper_connection_log)
                zookeeper_connection_log->addConnected(
                    zk.first, *zk.second, ZooKeeperConnectionLog::keeper_init_reason);
        }
    }
}

void Context::initializeKeeperDispatcher(bool start_async) const
{
#if USE_NURAFT
    if (std::atomic_load_explicit(&shared->keeper_dispatcher, std::memory_order_relaxed))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to initialize Keeper multiple times");

    const auto & config = getConfigRefSlow();
    if (config.has("keeper_server"))
    {
        bool is_standalone_app = config.getBool("keeper_server.standalone_keeper", getApplicationType() == ApplicationType::KEEPER);
        if (start_async)
        {
            chassert(!is_standalone_app);
            LOG_INFO(shared->log, "Connected to ZooKeeper (or Keeper) before internal Keeper start or we don't depend on our Keeper cluster, "
                     "will wait for Keeper asynchronously");
        }
        else
        {
            LOG_INFO(shared->log, "Cannot connect to ZooKeeper (or Keeper) before internal Keeper start, "
                     "will wait for Keeper synchronously");
        }

        auto dispatcher = std::make_shared<KeeperDispatcher>();
        dispatcher->initialize(config, is_standalone_app, start_async, getMacros());
        std::atomic_store_explicit(&shared->keeper_dispatcher, dispatcher, std::memory_order_relaxed);
    }
#else
    UNUSED(start_async);
#endif
}

#if USE_NURAFT
std::shared_ptr<KeeperDispatcher> Context::getKeeperDispatcher() const
{
    auto dispatcher = tryGetKeeperDispatcher();
    if (!dispatcher)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Keeper must be initialized before requests");

    return dispatcher;
}

std::shared_ptr<KeeperDispatcher> Context::tryGetKeeperDispatcher() const
{
    return std::atomic_load_explicit(&shared->keeper_dispatcher, std::memory_order_relaxed);
}

void Context::setKeeperDispatcher(std::shared_ptr<KeeperDispatcher> dispatcher) const
{
    std::atomic_store_explicit(&shared->keeper_dispatcher, dispatcher, std::memory_order_relaxed);
}
#endif

void Context::signalKeeperDispatcherShutdown() const
{
#if USE_NURAFT
    if (auto dispatcher = tryGetKeeperDispatcher())
        dispatcher->signalShutdown();
#endif
}

void Context::shutdownKeeperDispatcherBeforeConnectionsFinish() const
{
#if USE_NURAFT
    if (auto dispatcher = tryGetKeeperDispatcher())
        dispatcher->shutdownBeforeConnectionsFinish();
#endif
}

void Context::shutdownKeeperDispatcherAfterConnectionsFinish(bool closed_all_connections) const
{
#if USE_NURAFT
    if (auto dispatcher = tryGetKeeperDispatcher())
    {
        dispatcher->shutdownAfterConnectionsFinish(closed_all_connections);
        setKeeperDispatcher(nullptr);
    }
#else
    UNUSED(closed_all_connections);
#endif
}


void Context::updateKeeperConfiguration(const Poco::Util::AbstractConfiguration & config) const
{
#if USE_NURAFT
    auto dispatcher = tryGetKeeperDispatcher();
    if (!dispatcher)
        return;

    dispatcher->updateConfiguration(config, getMacros());
#else
    UNUSED(config);
#endif
}


zkutil::ZooKeeperPtr Context::getAuxiliaryZooKeeper(const String & name) const
{
    auto component_guard = Coordination::setCurrentComponent("Context::getAuxiliaryZooKeeper");
    const ZooKeeperWaitLimit limit(*this);
    const auto config_name = "auxiliary_zookeepers." + name;
    /// As in getZooKeeper, the failure of an attempt found on the first pass is not final.
    for (bool first_pass = true;; first_pass = false)
    {
        std::shared_ptr<ZooKeeperConnectionAttempt> attempt;
        bool is_connector = false;
        zkutil::ZooKeeperPtr expired_zookeeper;
        std::optional<zkutil::ZooKeeperArgs> args;
        {
            auto lock = limit.lock(shared->auxiliary_zookeepers_mutex, "auxiliary ZooKeeper lock");
            auto zookeeper = shared->auxiliary_zookeepers.find(name);
            if (zookeeper != shared->auxiliary_zookeepers.end() && !zookeeper->second->expired())
                return zookeeper->second;

            if (auto it = shared->auxiliary_zookeeper_connection_attempts.find(name); it != shared->auxiliary_zookeeper_connection_attempts.end())
                attempt = it->second;
            else
            {
                const auto & config = shared->auxiliary_zookeepers_config ? *shared->auxiliary_zookeepers_config : getConfigRefSlow();
                if (zookeeper == shared->auxiliary_zookeepers.end())
                {
                    if (name.contains(':') || name.contains('/'))
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid auxiliary ZooKeeper name {}: ':' and '/' are not allowed", name);

                    if (!config.has(config_name))
                        throw Exception(
                            ErrorCodes::BAD_ARGUMENTS,
                            "Unknown auxiliary ZooKeeper name '{}'. If it's required it can be added to the section <auxiliary_zookeepers> in "
                            "config.xml",
                            name);
                }

                if (shared->auxiliary_zookeepers_shut_down)
                    throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS, "Auxiliary ZooKeeper client {} is shut down", name);

                if (zookeeper != shared->auxiliary_zookeepers.end())
                    expired_zookeeper = zookeeper->second;
                else
                {
                    args.emplace(config, config_name);
                    args->send_receive_os_threads_nice_value = getServerSettings()[ServerSetting::os_threads_nice_value_zookeeper_client_send_receive];
                    args->enforce_component_tracking = getServerSettings()[ServerSetting::enforce_keeper_component_tracking];
                }
                attempt = std::make_shared<ZooKeeperConnectionAttempt>(args);
                shared->auxiliary_zookeeper_connection_attempts.emplace(name, attempt);
                is_connector = true;
            }
        }

        if (!is_connector)
        {
            limit.wait(attempt->getFuture(), "auxiliary ZooKeeper connection attempt");
            if (!first_pass)
                attempt->rethrowIfFailed();
            continue;
        }

        auto deregister_attempt = [&]
        {
            auto it = shared->auxiliary_zookeeper_connection_attempts.find(name);
            if (it != shared->auxiliary_zookeeper_connection_attempts.end() && it->second == attempt)
                shared->auxiliary_zookeeper_connection_attempts.erase(it);
        };

        /// From here on every path finishes the attempt exactly once, as the last step.
        try
        {
            FailPointInjection::pauseFailPoint(FailPoints::context_auxiliary_zookeeper_connection_attempt_pause);
            zkutil::ZooKeeperPtr zookeeper;
            if (expired_zookeeper)
                CurrentMetrics::add(CurrentMetrics::ZooKeeperSessionExpired);
            if (args)
                zookeeper = zkutil::ZooKeeper::create(std::move(*args), getZooKeeperLog(), getAggregatedZooKeeperLog());
            else
                zookeeper = expired_zookeeper->startNewSession();

            {
                std::lock_guard lock(shared->auxiliary_zookeepers_mutex);
                chassert(shared->auxiliary_zookeeper_connection_attempts.contains(name)
                    && shared->auxiliary_zookeeper_connection_attempts.at(name) == attempt);
                if (!attempt->isSuperseded())
                {
                    shared->auxiliary_zookeepers[name] = zookeeper;
                    if (shared->auxiliary_zookeepers_server_started)
                        zookeeper->setServerCompletelyStarted();
                    if (auto zookeeper_connection_log = getZooKeeperConnectionLog())
                    {
                        if (expired_zookeeper)
                        {
                            zookeeper_connection_log->addDisconnected(name, *expired_zookeeper, ZooKeeperConnectionLog::keeper_expired_reason);
                            zookeeper_connection_log->addConnected(name, *zookeeper, ZooKeeperConnectionLog::keeper_expired_reason);
                        }
                        else
                            zookeeper_connection_log->addConnected(name, *zookeeper, ZooKeeperConnectionLog::keeper_init_reason);
                    }

                    deregister_attempt();
                    attempt->finish();
                    return zookeeper;
                }
            }
            /// Superseded: the discarded session is closed before the attempt is released.
            zookeeper->finalize("Superseded while connecting");
            {
                std::lock_guard lock(shared->auxiliary_zookeepers_mutex);
                deregister_attempt();
            }
            attempt->finish();
        }
        catch (...)
        {
            bool superseded = false;
            {
                std::lock_guard lock(shared->auxiliary_zookeepers_mutex);
                deregister_attempt();
                superseded = attempt->isSuperseded();
            }
            /// As in getZooKeeper, a superseded attempt has no result.
            if (!superseded)
                attempt->fail(std::current_exception());
            attempt->finish();
        }
    }
}

std::shared_ptr<zkutil::ZooKeeper> Context::getDefaultOrAuxiliaryZooKeeper(const String & name) const
{
    return name == zkutil::DEFAULT_ZOOKEEPER_NAME ? getZooKeeper() : getAuxiliaryZooKeeper(name);
}


std::map<String, zkutil::ZooKeeperPtr> Context::getAuxiliaryZooKeepers() const
{
    auto lock = ZooKeeperWaitLimit(*this).lock(shared->auxiliary_zookeepers_mutex, "auxiliary ZooKeeper lock");
    return shared->auxiliary_zookeepers;
}

static void reloadZooKeeperIfChangedImpl(
    const ConfigurationPtr & config,
    const std::string_view keeper_name,
    const std::string & config_name,
    zkutil::ZooKeeperPtr & zk,
    std::shared_ptr<ZooKeeperLog> zk_log,
    std::shared_ptr<ZooKeeperConnectionLog> zk_concection_log,
    std::shared_ptr<AggregatedZooKeeperLog> aggregated_zookeeper_log,
    bool server_started,
    const Int32 send_receive_os_threads_nice_value,
    bool enforce_component_tracking)
{
    auto component_guard = Coordination::setCurrentComponent("Context::reloadZooKeeperIfChangedImpl");
    static constexpr auto reason = "Config changed";
    if (!zk || zk->configChanged(*config, config_name))
    {
        if (zk)
            zk->finalize(reason);

        auto old_zk = zk;

        zkutil::ZooKeeperArgs args(*config, config_name);
        args.send_receive_os_threads_nice_value = send_receive_os_threads_nice_value;
        args.enforce_component_tracking = enforce_component_tracking;
        zk = zkutil::ZooKeeper::create(std::move(args), std::move(zk_log), std::move(aggregated_zookeeper_log));

        if (zk_concection_log)
        {
            if (old_zk)
                zk_concection_log->addDisconnected(keeper_name, *old_zk, reason);
            zk_concection_log->addConnected(keeper_name, *zk, reason);
        }

        if (server_started)
            zk->setServerCompletelyStarted();
    }
}

void Context::reloadZooKeeperIfChanged(const ConfigurationPtr & config) const
{
    auto component_guard = Coordination::setCurrentComponent("Context::reloadZooKeeperIfChanged");
    std::lock_guard lock(shared->zookeeper_mutex);
    if (shared->zookeeper_shut_down)
        return;
    shared->zookeeper_config = config;
    const auto config_name = zkutil::getZooKeeperConfigName(*config);

    /// Two sessions of one client must not connect at the same time: they would race on the session node. So a client
    /// with an attempt in flight is not replaced. If its config changed, the attempt is superseded and the expired
    /// client is dropped, so the next attempt uses the new config.
    if (const auto & attempt = shared->zookeeper_connection_attempt)
    {
        if (attempt->isFirstConnection() ? attempt->configChanged(*config, config_name)
                                         : !shared->zookeeper || shared->zookeeper->configChanged(*config, config_name))
        {
            attempt->supersede();
            if (shared->zookeeper)
            {
                if (auto zookeeper_connection_log = getZooKeeperConnectionLog())
                    zookeeper_connection_log->addDisconnected(
                        ZooKeeperConnectionLog::default_zookeeper_name, *shared->zookeeper, "Config changed");
                shared->zookeeper.reset();
            }
        }
        return;
    }

    reloadZooKeeperIfChangedImpl(
        config,
        ZooKeeperConnectionLog::default_zookeeper_name,
        config_name,
        shared->zookeeper,
        getZooKeeperLog(),
        getZooKeeperConnectionLog(),
        getAggregatedZooKeeperLog(),
        shared->zookeeper_server_started,
        getServerSettings()[ServerSetting::os_threads_nice_value_zookeeper_client_send_receive],
        getServerSettings()[ServerSetting::enforce_keeper_component_tracking]);
}

void Context::reloadAuxiliaryZooKeepersConfigIfChanged(const ConfigurationPtr & config)
{
    auto zookeeper_connection_log = getZooKeeperConnectionLog();

    std::lock_guard lock(shared->auxiliary_zookeepers_mutex);
    if (shared->auxiliary_zookeepers_shut_down)
        return;
    shared->auxiliary_zookeepers_config = config;

    /// As in reloadZooKeeperIfChanged.
    for (const auto & [name, attempt] : shared->auxiliary_zookeeper_connection_attempts)
    {
        const auto config_name = "auxiliary_zookeepers." + name;
        auto it = shared->auxiliary_zookeepers.find(name);
        const bool changed = !config->has(config_name)
            || (attempt->isFirstConnection() ? attempt->configChanged(*config, config_name)
                                             : it == shared->auxiliary_zookeepers.end() || it->second->configChanged(*config, config_name));
        if (!changed)
            continue;
        attempt->supersede();
        if (it != shared->auxiliary_zookeepers.end())
        {
            if (zookeeper_connection_log)
                zookeeper_connection_log->addDisconnected(
                    name, *it->second, config->has(config_name) ? "Config changed" : ZooKeeperConnectionLog::keeper_removed_from_config);
            shared->auxiliary_zookeepers.erase(it);
        }
    }

    for (auto it = shared->auxiliary_zookeepers.begin(); it != shared->auxiliary_zookeepers.end();)
    {
        if (shared->auxiliary_zookeeper_connection_attempts.contains(it->first))
        {
            ++it;
            continue;
        }
        const auto config_name = "auxiliary_zookeepers." + it->first;
        LOG_TRACE(shared->log, "Reloading auxiliary ZooKeeper config for {}", it->first);
        if (!config->has(config_name))
        {
            LOG_TRACE(shared->log, "Removing auxiliary ZooKeeper {}", it->first);
            if (zookeeper_connection_log)
                zookeeper_connection_log->addDisconnected(it->first, *it->second, ZooKeeperConnectionLog::keeper_removed_from_config);

            it = shared->auxiliary_zookeepers.erase(it);
        }
        else
        {
            LOG_TRACE(shared->log, "Replacing auxiliary ZooKeeper {}", it->first);
            reloadZooKeeperIfChangedImpl(
                config,
                it->first,
                config_name,
                it->second,
                getZooKeeperLog(),
                zookeeper_connection_log,
                getAggregatedZooKeeperLog(),
                shared->auxiliary_zookeepers_server_started,
                getServerSettings()[ServerSetting::os_threads_nice_value_zookeeper_client_send_receive],
                getServerSettings()[ServerSetting::enforce_keeper_component_tracking]);
            ++it;
        }
    }
}


bool Context::hasZooKeeper() const
{
    return zkutil::hasZooKeeperConfig(getConfigRefSlow());
}

bool Context::hasAuxiliaryZooKeeper(const String & name) const
{
    return getConfigRefSlow().has("auxiliary_zookeepers." + name);
}

void Context::reloadQueryMaskingRulesIfChanged(const ConfigurationPtr & config) const
{
    const auto old_config = shared->sensitive_data_masker_config;
    if (old_config && isSameConfiguration(*config, *old_config, "query_masking_rules"))
        return;

    SensitiveDataMasker::setInstance(std::make_unique<SensitiveDataMasker>(*config, "query_masking_rules"));
    shared->sensitive_data_masker_config = config;
}

InterserverCredentialsPtr Context::getInterserverCredentials() const
{
    return shared->interserver_io_credentials.get();
}

void Context::updateInterserverCredentials(const Poco::Util::AbstractConfiguration & config)
{
    auto credentials = InterserverCredentials::make(config, "interserver_http_credentials");
    shared->interserver_io_credentials.set(std::move(credentials));
}

void Context::setInterserverIOAddress(const String & host, UInt16 port)
{
    shared->interserver_io_host = host;
    shared->interserver_io_port = port;
}

std::pair<String, UInt16> Context::getInterserverIOAddress() const
{
    if (shared->interserver_io_host.empty() || shared->interserver_io_port == 0)
        throw Exception(ErrorCodes::NO_ELEMENTS_IN_CONFIG,
                        "Parameter 'interserver_http(s)_port' required for replication is not specified "
                        "in configuration file.");

    return { shared->interserver_io_host, shared->interserver_io_port };
}

void Context::setInterserverScheme(const String & scheme)
{
    shared->interserver_scheme = scheme;
}

String Context::getInterserverScheme() const
{
    return shared->interserver_scheme;
}

void Context::setRemoteHostFilter(const Poco::Util::AbstractConfiguration & config)
{
    shared->remote_host_filter.setValuesFromConfig(config);
}

const RemoteHostFilter & Context::getRemoteHostFilter() const
{
    return shared->remote_host_filter;
}

void Context::setHTTPHeaderFilter(const Poco::Util::AbstractConfiguration & config)
{
    shared->http_header_filter.setValuesFromConfig(config);
}

const HTTPHeaderFilter & Context::getHTTPHeaderFilter() const
{
    return shared->http_header_filter;
}

UInt16 Context::getTCPPort() const
{
    const auto & config = getConfigRefSlow();
    return static_cast<UInt16>(config.getInt("tcp_port", DBMS_DEFAULT_PORT));
}

std::optional<UInt16> Context::getTCPPortSecure() const
{
    const auto & config = getConfigRefSlow();
    if (config.has("tcp_port_secure"))
        return config.getInt("tcp_port_secure");
    return {};
}

void Context::registerServerPort(String port_name, UInt16 port)
{
    /// Use `insert_or_assign` so re-registration after stop/start refreshes the
    /// stored port. With `--tcp_port 0` / `--http_port 0` in `clickhouse-local`,
    /// each restart binds a new ephemeral port and the registry must reflect it.
    std::lock_guard lock(shared->server_ports_mutex);
    shared->server_ports.insert_or_assign(std::move(port_name), port);
}

UInt16 Context::getServerPort(const String & port_name) const
{
    std::lock_guard lock(shared->server_ports_mutex);
    auto it = shared->server_ports.find(port_name);
    if (it == shared->server_ports.end())
        throw Exception(ErrorCodes::CLUSTER_DOESNT_EXIST, "There is no port named {}", port_name);
    return it->second;
}

size_t Context::getMaxPendingMutationsToWarn() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->max_pending_mutations_to_warn;
}

size_t Context::getMaxPendingMutationsExecutionTimeToWarn() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->max_pending_mutations_execution_time_to_warn;
}

size_t Context::getMaxPartNumToWarn() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->max_part_num_to_warn.load();
}

#define IMPLEMENT_ENTITY_LIMIT_WITH_WARNING_GETTER(ename, EName, warn_default, warn_setting, warn_setting_name) \
    size_t Context::getMax##EName##NumToWarn() const \
    { \
        SharedLockGuard lock(shared->mutex); \
        return shared->max_##ename##_num_to_warn.load(); \
    }
APPLY_FOR_CONTEXT_LIMITED_ENTITIES_WITH_WARNING(IMPLEMENT_ENTITY_LIMIT_WITH_WARNING_GETTER)
#undef IMPLEMENT_ENTITY_LIMIT_WITH_WARNING_GETTER

#define IMPLEMENT_ENTITY_LIMIT_WITH_THROW_GETTER(ename, EName, throw_default, throw_setting, throw_setting_name) \
    size_t Context::getMax##EName##NumToThrow() const \
    { \
        SharedLockGuard lock(shared->mutex); \
        return shared->max_##ename##_num_to_throw.load(); \
    }
APPLY_FOR_CONTEXT_LIMITED_ENTITIES_WITH_THROW(IMPLEMENT_ENTITY_LIMIT_WITH_THROW_GETTER)
#undef IMPLEMENT_ENTITY_LIMIT_WITH_THROW_GETTER

void Context::setMaxPendingMutationsToWarn(size_t max_pending_mutations_to_warn)
{
    std::lock_guard lock(shared->mutex);
    shared->max_pending_mutations_to_warn = max_pending_mutations_to_warn;
}

void Context::setMaxPendingMutationsExecutionTimeToWarn(size_t max_pending_mutations_execution_time_to_warn)
{
    std::lock_guard lock(shared->mutex);
    shared->max_pending_mutations_execution_time_to_warn = max_pending_mutations_execution_time_to_warn;
}

void Context::setMaxPartNumToWarn(size_t max_part_to_warn)
{
    std::lock_guard lock(shared->mutex);
    shared->max_part_num_to_warn = max_part_to_warn;
}
#define IMPLEMENT_ENTITY_LIMIT_WITH_WARNING_SETTER(ename, EName, warn_default, warn_setting, warn_setting_name) \
    void Context::setMax##EName##NumToWarn(size_t max_##ename##_to_warn) \
    { \
        std::lock_guard lock(shared->mutex); \
        shared->max_##ename##_num_to_warn = max_##ename##_to_warn; \
    }
APPLY_FOR_CONTEXT_LIMITED_ENTITIES_WITH_WARNING(IMPLEMENT_ENTITY_LIMIT_WITH_WARNING_SETTER)
#undef IMPLEMENT_ENTITY_LIMIT_WITH_WARNING_SETTER

#define IMPLEMENT_ENTITY_LIMIT_WITH_THROW_SETTER(ename, EName, throw_default, throw_setting, throw_setting_name) \
    void Context::setMax##EName##NumToThrow(size_t max_##ename##_to_throw) \
    { \
        std::lock_guard lock(shared->mutex); \
        shared->max_##ename##_num_to_throw = max_##ename##_to_throw; \
        shared->server_settings.set(throw_setting_name, max_##ename##_to_throw); \
    }
APPLY_FOR_CONTEXT_LIMITED_ENTITIES_WITH_THROW(IMPLEMENT_ENTITY_LIMIT_WITH_THROW_SETTER)
#undef IMPLEMENT_ENTITY_LIMIT_WITH_THROW_SETTER

double Context::getMinOSCPUWaitTimeRatioToDropConnection() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->min_os_cpu_wait_time_ratio_to_drop_connection;
}

double Context::getMaxOSCPUWaitTimeRatioToDropConnection() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->max_os_cpu_wait_time_ratio_to_drop_connection;
}

void Context::setOSCPUOverloadSettings(double min_os_cpu_wait_time_ratio_to_drop_connection, double max_os_cpu_wait_time_ratio_to_drop_connection)
{
    std::lock_guard lock(shared->mutex);
    shared->min_os_cpu_wait_time_ratio_to_drop_connection = min_os_cpu_wait_time_ratio_to_drop_connection;
    shared->max_os_cpu_wait_time_ratio_to_drop_connection = max_os_cpu_wait_time_ratio_to_drop_connection;
}

bool Context::getS3QueueDisableStreaming() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->server_settings[ServerSetting::s3queue_disable_streaming]
        || shared->server_settings[ServerSetting::disable_insertion_and_mutation];
}

void Context::setS3QueueDisableStreaming(bool s3queue_disable_streaming) const
{
    std::lock_guard lock(shared->mutex);
    shared->server_settings.set("s3queue_disable_streaming", s3queue_disable_streaming);
}

UInt64 Context::getKafkaLocksRefreshPolls() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->server_settings[ServerSetting::stream_kafka_locks_refresh_polls];
}

void Context::setKafkaLocksRefreshPolls(UInt64 stream_kafka_locks_refresh_polls) const
{
    std::lock_guard lock(shared->mutex);
    shared->server_settings.set("stream_kafka_locks_refresh_polls", stream_kafka_locks_refresh_polls);
}

bool Context::getMessageQueueDisableInsertion() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->server_settings[ServerSetting::message_queue_disable_insertion]
        || shared->server_settings[ServerSetting::disable_insertion_and_mutation];
}

bool Context::getReadThroughDistributedCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->server_settings[ServerSetting::enable_read_through_distributed_cache];
}

void Context::setReadThroughDistributedCache(bool read_through_distributed_cache) const
{
    std::lock_guard lock(shared->mutex);
    shared->server_settings.set("enable_read_through_distributed_cache", read_through_distributed_cache);
}

bool Context::getWriteThroughDistributedCache() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->server_settings[ServerSetting::enable_write_through_distributed_cache];
}

void Context::setWriteThroughDistributedCache(bool write_through_distributed_cache) const
{
    std::lock_guard lock(shared->mutex);
    shared->server_settings.set("enable_write_through_distributed_cache", write_through_distributed_cache);
}

DistributedCachePoolBehaviourOnLimit Context::getDistributedCacheTemporaryDataPoolBehaviourOnLimit() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->server_settings[ServerSetting::distributed_cache_temporary_data_pool_behaviour_on_limit];
}

void Context::setDistributedCacheTemporaryDataPoolBehaviourOnLimit(DistributedCachePoolBehaviourOnLimit value) const
{
    std::lock_guard lock(shared->mutex);
    shared->server_settings.set(
        "distributed_cache_temporary_data_pool_behaviour_on_limit", SettingFieldDistributedCachePoolBehaviourOnLimit(value).toString());
}

UInt64 Context::getDistributedCacheTemporaryDataMaxConnectionsBypassingPool() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->server_settings[ServerSetting::distributed_cache_temporary_data_max_connections_bypassing_pool];
}

void Context::setDistributedCacheTemporaryDataMaxConnectionsBypassingPool(UInt64 value) const
{
    std::lock_guard lock(shared->mutex);
    shared->server_settings.set("distributed_cache_temporary_data_max_connections_bypassing_pool", value);
}

bool Context::resolveReadThroughDistributedCache() const
{
    if (isGlobalContext())
        return getReadThroughDistributedCache();
    return getSettingsRef()[Setting::force_read_through_distributed_cache].valueOr(getReadThroughDistributedCache());
}

bool Context::resolveWriteThroughDistributedCache() const
{
    if (isGlobalContext())
        return getWriteThroughDistributedCache();
    return getSettingsRef()[Setting::force_write_through_distributed_cache].valueOr(getWriteThroughDistributedCache());
}

std::shared_ptr<Cluster> Context::getCluster(const std::string & cluster_name) const
{
    if (auto res = tryGetCluster(cluster_name))
        return res;
    throw Exception(ErrorCodes::CLUSTER_DOESNT_EXIST, "Requested cluster '{}' not found", cluster_name);
}


std::shared_ptr<Cluster> Context::getCluster(const std::string & cluster_name, bool treat_local_port_as_remote) const
{
    if (!treat_local_port_as_remote)
        return getCluster(cluster_name);

    /// Follow the resolution order of `tryGetCluster`, so that every cluster name accepted by the
    /// plain overload (which validates the name at `CREATE DATABASE` time for the `Remote` and
    /// `Cluster` database engines) is also accepted here. Only the static `remote_servers` case is
    /// rebuilt from the configuration: the pre-built object treats the replica that matches the
    /// server's own address as a local shard, which is wrong in clickhouse-local. The clusters of
    /// the other sources already account for `treat_local_port_as_remote` on construction (see
    /// `DatabaseReplicated::getClusterImpl`) or describe genuinely remote discovered replicas.
    {
        std::lock_guard lock(shared->clusters_mutex);

        const auto & config = shared->clusters_config ? *shared->clusters_config : getConfigRefSlow();
        const String config_prefix = "remote_servers." + cluster_name;
        if (config.has(config_prefix))
            return std::make_shared<Cluster>(config, *settings, "remote_servers", cluster_name, treat_local_port_as_remote);

        if (auto res = getClustersImpl(lock)->getCluster(cluster_name))
            return res;

        if (shared->cluster_discovery)
        {
            if (auto res = shared->cluster_discovery->getCluster(cluster_name))
                return res;
        }
    }

    if (auto res = tryGetReplicatedDatabaseCluster(cluster_name))
        return res;

    throw Exception(ErrorCodes::CLUSTER_DOESNT_EXIST, "Requested cluster '{}' not found", cluster_name);
}


std::shared_ptr<Cluster> Context::tryGetCluster(const std::string & cluster_name) const
{
    std::shared_ptr<Cluster> res = nullptr;

    {
        std::lock_guard lock(shared->clusters_mutex);
        res = getClustersImpl(lock)->getCluster(cluster_name);

        if (res == nullptr && shared->cluster_discovery)
            res = shared->cluster_discovery->getCluster(cluster_name);
    }

    if (res == nullptr)
        res = tryGetReplicatedDatabaseCluster(cluster_name);

    return res;
}


void Context::reloadClusterConfig() const
{
    while (true)
    {
        ConfigurationPtr cluster_config;
        {
            std::lock_guard lock(shared->clusters_mutex);
            cluster_config = shared->clusters_config;
        }

        const auto & config = cluster_config ? *cluster_config : getConfigRefSlow();
        auto new_clusters = std::make_shared<Clusters>(config, *settings, getMacros());

        {
            std::lock_guard lock(shared->clusters_mutex);
            if (shared->clusters_config.get() == cluster_config.get())
            {
                shared->clusters = std::move(new_clusters);
                return;
            }

            // Clusters config has been suddenly changed, recompute clusters
        }
    }
}

bool Context::isDistributedCacheServer() const
{
    return shared->is_distributed_cache_server.load(std::memory_order_relaxed);
}

UInt16 Context::getStreamingExchangeListenerPort() const
{
    return shared->streaming_exchange_listener_port.load(std::memory_order_relaxed);
}

void Context::setStreamingExchangeListenerPort(UInt16 port)
{
    shared->streaming_exchange_listener_port.store(port);
}

bool Context::getAuthUseForwardedAddress() const
{
    return shared->auth_use_forwarded_address.load(std::memory_order_relaxed);
}

std::unique_ptr<const Context::ServerConnectionConfig> Context::parseServerConnectionConfig(const Poco::Util::AbstractConfiguration & config)
{
    auto connection_config = std::make_unique<ServerConnectionConfig>();
    connection_config->display_name = config.getString("display_name", getFQDNOrHostName());
    connection_config->proto_caps_send = config.getString("proto_caps.send", connection_config->proto_caps_send);
    connection_config->proto_caps_recv = config.getString("proto_caps.recv", connection_config->proto_caps_recv);
    connection_config->default_session_timeout = config.getInt("default_session_timeout", connection_config->default_session_timeout);
    connection_config->max_session_timeout = config.getUInt("max_session_timeout", connection_config->max_session_timeout);
    connection_config->enable_verbose_replicas_status = config.getBool("enable_verbose_replicas_status", true);
    /// `allow_experimental_webterminal` is the former name of `enable_webterminal`.
    connection_config->enable_webterminal = config.getBool("enable_webterminal", config.getBool("allow_experimental_webterminal", true));
    connection_config->webterminal_allowed_origins = config.getString("webterminal_allowed_origins", "");
    connection_config->auth_use_forwarded_address = config.getBool("auth_use_forwarded_address", false);

    connection_config->has_http_options_response = config.has("http_options_response");
    Strings option_keys;
    config.keys("http_options_response", option_keys);
    for (const auto & option_key : option_keys)
    {
        if (option_key != "header" && !option_key.starts_with("header["))
            continue;

        auto name = config.getString("http_options_response." + option_key + ".name", "");
        if (name.empty())
            LOG_WARNING(getLogger("Context"), "Empty header was found in `http_options_response`. It will not be processed.");
        else
            connection_config->http_options_response_headers.emplace_back(name, config.getString("http_options_response." + option_key + ".value", ""));
    }

    return connection_config;
}

void Context::setServerConnectionConfig(std::unique_ptr<const ServerConnectionConfig> connection_config)
{
    shared->auth_use_forwarded_address.store(connection_config->auth_use_forwarded_address);
    shared->server_connection_config.set(std::move(connection_config));
}

std::shared_ptr<const Context::ServerConnectionConfig> Context::getServerConnectionConfig() const
{
    return shared->server_connection_config.get();
}

void Context::setDistributedCacheServer()
{
    /// This is set only once on server startup, so atomic is ok.
    shared->is_distributed_cache_server.store(true);
}

std::map<String, ClusterPtr> Context::getClusters() const
{
    std::lock_guard lock(shared->clusters_mutex);

    auto clusters = getClustersImpl(lock)->getContainer();

    if (shared->cluster_discovery)
    {
        const auto & cluster_discovery_map = shared->cluster_discovery->getClusters();
        for (const auto & [name, cluster] : cluster_discovery_map)
            clusters.emplace(name, cluster);
    }
    return clusters;
}

std::shared_ptr<Clusters> Context::getClustersImpl(std::lock_guard<std::mutex> & /* lock */) const TSA_REQUIRES(shared->clusters_mutex)
{
    if (!shared->clusters)
    {
        const auto & config = shared->clusters_config ? *shared->clusters_config : getConfigRefSlow();
        shared->clusters = std::make_shared<Clusters>(config, *settings, getMacros());
    }

    return shared->clusters;
}

void Context::startClusterDiscovery()
{
    std::lock_guard lock(shared->clusters_mutex);
    if (!shared->cluster_discovery)
        return;
    shared->cluster_discovery->start();
}


/// On repeating calls updates existing clusters and adds new clusters, doesn't delete old clusters
void Context::setClustersConfig(const ConfigurationPtr & config, bool enable_discovery, const String & config_name)
{
    {
        std::lock_guard lock(shared->clusters_mutex);
        if (enable_discovery && !shared->cluster_discovery)
        {
            shared->cluster_discovery = std::make_unique<ClusterDiscovery>(*config, getGlobalContext(), getMacros());
        }

        /// Do not update clusters if this part of config wasn't changed.
        /// Note: clusters_config must be checked for null separately from clusters, because
        /// reloadClusterConfig() (called e.g. from DNSCacheUpdater on startup) can populate
        /// shared->clusters using the fallback getConfigRefSlow() without setting shared->clusters_config.
        /// If setClustersConfig() then runs before the config reloader stores its ConfigurationPtr,
        /// dereferencing shared->clusters_config would throw Poco::NullPointerException.
        if (shared->clusters && shared->clusters_config && isSameConfiguration(*config, *shared->clusters_config, config_name))
            return;

        auto old_clusters_config = shared->clusters_config;
        shared->clusters_config = config;

        if (!shared->clusters)
            shared->clusters = std::make_shared<Clusters>(*shared->clusters_config, *settings, getMacros(), config_name);
        else
            shared->clusters->updateClusters(*shared->clusters_config, *settings, config_name, old_clusters_config);

        ++shared->clusters_version;
    }
    {
        SharedLockGuard lock(shared->mutex);
        if (shared->ddl_worker)
            shared->ddl_worker->notifyHostIDsUpdated();
    }
}

size_t Context::getClustersVersion() const
{
    std::lock_guard lock(shared->clusters_mutex);
    return shared->clusters_version;
}


void Context::setCluster(const String & cluster_name, const std::shared_ptr<Cluster> & cluster)
{
    std::lock_guard lock(shared->clusters_mutex);

    if (!shared->clusters)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Clusters are not set");

    shared->clusters->setCluster(cluster_name, cluster);
}


void Context::initializeSystemLogs()
{
    /// It is required, because the initialization of system logs can be also
    /// triggered from another thread, that is launched while initializing the system logs,
    /// for example, system.filesystem_cache_log will be triggered by parts loading
    /// of any other table if it is stored on a disk with cache.
    callOnce(shared->system_logs_initialized, [&] {
        auto system_logs = std::make_unique<SystemLogs>(getGlobalContext(), getConfigRefSlow());
        std::lock_guard lock(shared->mutex);
        shared->system_logs = std::move(system_logs);
    });
}

void Context::createTraceCollector()
{
    shared->createTraceCollector();
}

void Context::initializeTraceCollector()
{
    shared->initializeTraceCollector(getTraceLog());
}

/// Call after unexpected crash happen.
void Context::handleCrash() const
{
    std::optional<SystemLogs> system_logs;
    {
        std::lock_guard<std::mutex> lock(mutex_shared_context);
        if (!shared)
            return;

        {
            SharedLockGuard lock2(shared->mutex);
            if (!shared->system_logs)
                return;
            system_logs.emplace(*shared->system_logs);
        }
    }

    /// Must be called without mutex_shared_context to avoid deadlock:
    /// handleCrash() -> SystemLog<...>::prepareTable -> keeper -> Context::getZooKeeperLog() -> mutex_shared_context
    system_logs->handleCrash();
}

bool Context::hasTraceCollector() const
{
    return shared->hasTraceCollector();
}


std::shared_ptr<QueryLog> Context::getQueryLog() const
{
    SharedLockGuard lock(shared->mutex);

    if (!shared->system_logs)
        return {};

    return shared->system_logs->query_log;
}

std::shared_ptr<QueryMetricLog> Context::getQueryMetricLog() const
{
    SharedLockGuard lock(shared->mutex);

    if (!shared->system_logs)
        return {};

    return shared->system_logs->query_metric_log;
}

std::shared_ptr<ZooKeeperConnectionLog> Context::getZooKeeperConnectionLog() const
{
    SharedLockGuard lock(shared->mutex);

    if (!shared->system_logs)
        return {};

    return shared->system_logs->zookeeper_connection_log;
}

std::shared_ptr<QueryThreadLog> Context::getQueryThreadLog() const
{
    SharedLockGuard lock(shared->mutex);

    if (!shared->system_logs)
        return {};

    return shared->system_logs->query_thread_log;
}

std::shared_ptr<QueryViewsLog> Context::getQueryViewsLog() const
{
    SharedLockGuard lock(shared->mutex);
    if (!shared->system_logs)
        return {};

    return shared->system_logs->query_views_log;
}

std::shared_ptr<PartLog> Context::getPartLog() const
{
    SharedLockGuard lock(shared->mutex);

    /// No part log or system logs are shutting down.
    if (!shared->system_logs)
        return {};

    return shared->system_logs->part_log;
}

std::shared_ptr<BackgroundSchedulePoolLog> Context::getBackgroundSchedulePoolLog() const
{
    SharedLockGuard lock(shared->mutex);

    if (!shared->system_logs)
        return {};

    return shared->system_logs->background_schedule_pool_log;
}

std::shared_ptr<TraceLog> Context::getTraceLog() const
{
    SharedLockGuard lock(shared->mutex);

    if (!shared->system_logs)
        return {};

    return shared->system_logs->trace_log;
}

std::shared_ptr<TextLog> Context::getTextLog() const
{
    SharedLockGuard lock(shared->mutex);

    if (!shared->system_logs)
        return {};

    return shared->system_logs->text_log;
}


std::shared_ptr<MetricLog> Context::getMetricLog() const
{
    SharedLockGuard lock(shared->mutex);

    if (!shared->system_logs)
        return {};

    return shared->system_logs->metric_log;
}

std::shared_ptr<TransposedMetricLog> Context::getTransposedMetricLog() const
{
     SharedLockGuard lock(shared->mutex);

    if (!shared->system_logs)
        return {};

    return shared->system_logs->transposed_metric_log;
}

std::shared_ptr<AsynchronousMetricLog> Context::getAsynchronousMetricLog() const
{
    SharedLockGuard lock(shared->mutex);

    if (!shared->system_logs)
        return {};

    return shared->system_logs->asynchronous_metric_log;
}


std::shared_ptr<OpenTelemetrySpanLog> Context::getOpenTelemetrySpanLog() const
{
    SharedLockGuard lock(shared->mutex);

    if (!shared->system_logs)
        return {};

    return shared->system_logs->opentelemetry_span_log;
}

std::shared_ptr<SessionLog> Context::getSessionLog() const
{
    SharedLockGuard lock(shared->mutex);

    if (!shared->system_logs)
        return {};

    return shared->system_logs->session_log;
}


bool Context::hasSystemLogs() const
{
    std::lock_guard lock(mutex_shared_context);
    if (!shared)
        return false;

    SharedLockGuard lock2(shared->mutex);
    return shared->system_logs != nullptr;
}

std::shared_ptr<ZooKeeperLog> Context::getZooKeeperLog() const
{
    std::lock_guard lock(mutex_shared_context);
    if (!shared)
        return {};

    SharedLockGuard lock2(shared->mutex);

    if (!shared->system_logs)
        return {};

    return shared->system_logs->zookeeper_log;
}


std::shared_ptr<TransactionsInfoLog> Context::getTransactionsInfoLog() const
{
    SharedLockGuard lock(shared->mutex);

    if (!shared->system_logs)
        return {};

    return shared->system_logs->transactions_info_log;
}


std::shared_ptr<ProcessorsProfileLog> Context::getProcessorsProfileLog() const
{
    SharedLockGuard lock(shared->mutex);

    if (!shared->system_logs)
        return {};

    return shared->system_logs->processors_profile_log;
}

std::shared_ptr<FilesystemCacheLog> Context::getFilesystemCacheLog() const
{
    SharedLockGuard lock(shared->mutex);
    if (!shared->system_logs)
        return {};

    return shared->system_logs->filesystem_cache_log;
}

#if ENABLE_DISTRIBUTED_CACHE
std::shared_ptr<DistributedCacheLog> Context::getDistributedCacheLog() const
{
    SharedLockGuard lock(shared->mutex);
    if (!shared->system_logs)
        return {};

    return shared->system_logs->distributed_cache_log;
}

std::shared_ptr<DistributedCacheServerLog> Context::getDistributedCacheServerLog() const
{
    SharedLockGuard lock(shared->mutex);
    if (!shared->system_logs)
        return {};

    return shared->system_logs->distributed_cache_server_log;
}
#endif

std::shared_ptr<ObjectStorageQueueLog> Context::getS3QueueLog() const
{
    SharedLockGuard lock(shared->mutex);
    if (!shared->system_logs)
        return {};

    return shared->system_logs->s3queue_log;
}

std::shared_ptr<ObjectStorageQueueLog> Context::getAzureQueueLog() const
{
    SharedLockGuard lock(shared->mutex);
    if (!shared->system_logs)
        return {};

    return shared->system_logs->azure_queue_log;
}

std::shared_ptr<FilesystemReadPrefetchesLog> Context::getFilesystemReadPrefetchesLog() const
{
    SharedLockGuard lock(shared->mutex);
    if (!shared->system_logs)
        return {};

    return shared->system_logs->filesystem_read_prefetches_log;
}

std::shared_ptr<AsynchronousInsertLog> Context::getAsynchronousInsertLog() const
{
    SharedLockGuard lock(shared->mutex);

    if (!shared->system_logs)
        return {};

    return shared->system_logs->asynchronous_insert_log;
}

std::shared_ptr<BackupLog> Context::getBackupLog() const
{
    SharedLockGuard lock(shared->mutex);

    if (!shared->system_logs)
        return {};

    return shared->system_logs->backup_log;
}

std::shared_ptr<BlobStorageLog> Context::getBlobStorageLog() const
{
    bool enable_blob_storage_log = getSettingsRef()[Setting::enable_blob_storage_log];
    if (hasQueryContext())
        enable_blob_storage_log = getQueryContext()->getSettingsRef()[Setting::enable_blob_storage_log];

    if (!enable_blob_storage_log)
        return {};

    SharedLockGuard lock(shared->mutex);

    if (!shared->system_logs)
        return {};
    return shared->system_logs->blob_storage_log;
}

std::shared_ptr<IcebergMetadataLog> Context::getIcebergMetadataLog() const
{
    SharedLockGuard lock(shared->mutex);

    if (!shared->system_logs)
        return {};

    return shared->system_logs->iceberg_metadata_log;
}

std::shared_ptr<DeltaMetadataLog> Context::getDeltaMetadataLog() const
{
    SharedLockGuard lock(shared->mutex);

    if (!shared->system_logs)
        return {};

    return shared->system_logs->delta_lake_metadata_log;
}

std::shared_ptr<DeadLetterQueue> Context::getDeadLetterQueue() const
{
    SharedLockGuard lock(shared->mutex);
    if (!shared->system_logs)
        return {};

    return shared->system_logs->dead_letter_queue;
}

std::shared_ptr<AggregatedZooKeeperLog> Context::getAggregatedZooKeeperLog() const
{
    std::lock_guard lock(mutex_shared_context);
    if (!shared)
        return {};

    SharedLockGuard lock2(shared->mutex);
    if (!shared->system_logs)
        return {};

    return shared->system_logs->aggregated_zookeeper_log;
}

std::shared_ptr<PredicateStatisticsLog> Context::getPredicateStatisticsLog() const
{
    SharedLockGuard lock(shared->mutex);

    if (!shared->system_logs)
        return {};

    return shared->system_logs->predicate_statistics_log;
}

SystemLogs Context::getSystemLogs() const
{
    SharedLockGuard lock(shared->mutex);

    if (!shared->system_logs)
        return {};
    return *shared->system_logs;
}

std::optional<Context::Dashboards> Context::getDashboards() const
{
    std::lock_guard lock(shared->dashboard_mutex);

    if (!shared->dashboards)
        return {};
    return shared->dashboards;
}


namespace
{

String trim(const String & text)
{
    std::string_view view(text);
    ::trim(view, '\n');
    return String(view);
}

}

void Context::setDashboardsConfig(const Poco::Util::AbstractConfiguration & config)
{
    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys("dashboards", keys);

    Dashboards dashboards;
    for (const auto & key : keys)
    {
        const auto & prefix = "dashboards." + key + ".";
        dashboards.push_back({
            { "dashboard", config.getString(prefix + "dashboard") },
            { "title",     config.getString(prefix + "title") },
            { "query",     trim(config.getString(prefix + "query")) },
        });
    }

    {
        std::lock_guard lock(shared->dashboard_mutex);
        if (!dashboards.empty())
            shared->dashboards.emplace(std::move(dashboards));
        else
            shared->dashboards.reset();
    }
}

static const CompressionCodecSelector & getCompressionCodecSelector(const ContextSharedPart & shared)
{
    callOnce(shared.compression_codec_selector_initialized, [&]
    {
        constexpr auto config_name = "compression";
        auto config = shared.getConfig();

        if (config->has(config_name))
            shared.compression_codec_selector = std::make_unique<CompressionCodecSelector>(*config, config_name);
        else
            shared.compression_codec_selector = std::make_unique<CompressionCodecSelector>();
    });

    return *shared.compression_codec_selector;
}

CompressionCodecPtr Context::chooseCompressionCodec(size_t part_size, double part_size_ratio) const
{
    return getCompressionCodecSelector(*shared).choose(part_size, part_size_ratio);
}

std::vector<CompressionCodecPtr> Context::getAllCompressionCodecs() const
{
    return getCompressionCodecSelector(*shared).getAllCodecs();
}


DiskPtr Context::getDisk(const String & name) const
{
    std::lock_guard lock(shared->storage_policies_mutex);

    auto disk_selector = getDiskSelector(lock);

    return disk_selector->get(name);
}

std::pair<DiskPtr, CustomDiskRegistrationPtr> Context::getOrCreateCustomDisk(
    const String & name, UInt128 settings_hash, DiskCreator creator, CustomDiskRegistrations & nested, const String & wrapped_disk_name,
    OverlappingDisksFinder find_overlapping_disks) const
{
    bool need_wrapped_disk_registration = !wrapped_disk_name.empty() && !std::ranges::any_of(nested,
        [&](const auto & nested_registration) { return nested_registration->getDiskName() == wrapped_disk_name; });

    /// The registration of the wrapped disk is appended to `nested` under `storage_policies_mutex`. It may be
    /// the last reference to that disk, and destroying it re-enters `storage_policies_mutex`, so the append must
    /// not throw: the memory is reserved beforehand.
    if (need_wrapped_disk_registration)
        nested.reserve(nested.size() + 1);

    /// The released disks with other names, not shut down yet, that the new disk would overlap with, see below.
    /// They are waited for without any lock held.
    std::vector<String> overlapping_retiring_disk_names;

    while (true)
    {
        /// A disk with this name may have just been released by the last table or database using it,
        /// and still be shutting down. A new disk with the same definition would work with the same
        /// metadata and data, so it is created only after the old one is shut down.
        shared->custom_disk_registry.waitForShutdown(name, settings_hash);

        /// A disk that is being shut down is waited for until it is done. Only a disk that is still referenced
        /// by something else after a while is an error. The check is repeated after the wait, because a retiring
        /// disk may still be found while it is being shut down: e.g. the reference taken by `getRetiringDisks`
        /// below may have been the last one when the shutdown was finished.
        for (const auto & retiring_disk_name : overlapping_retiring_disk_names)
        {
            if (!shared->custom_disk_registry.waitForShutdown(retiring_disk_name, /* settings_hash = */ 0))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Cannot create the disk '{}' yet: the disk '{}' stores data in the same place, it is not used "
                    "by any table or database anymore, but it is still referenced and not shut down",
                    name, retiring_disk_name);
        }
        overlapping_retiring_disk_names.clear();

        /// Declared before the lock, so that the references to the retiring disks are dropped after it is unlocked:
        /// one of them may be the last one.
        std::vector<std::pair<String, DiskPtr>> retiring_disks;

        /// The registration of a disk that is not in the selector yet. Declared before the lock as well: if the disk
        /// cannot be created or added to the selector, the registration is destroyed after the lock is unlocked,
        /// and that releases whatever has been done for the disk by then, like for any other last registration.
        CustomDiskRegistrationPtr new_registration;

        std::lock_guard lock(shared->storage_policies_mutex);

        /// A wrapper disk (`cache`, `encrypted`) may refer to the disk it wraps by name instead of a nested
        /// `disk(...)`. If that is a custom disk, keep it registered for as long as the wrapper is, like a
        /// nested one. The registration is taken under `storage_policies_mutex`, so the wrapped disk cannot be
        /// unregistered between the lookup of its registration and its use by the wrapper. If there is no
        /// registration, it is looked up again after a retry: the custom disk may have been created meanwhile.
        if (need_wrapped_disk_registration)
        {
            if (auto wrapped_registration = shared->custom_disk_registry.tryGet(wrapped_disk_name))
            {
                nested.push_back(std::move(wrapped_registration));
                need_wrapped_disk_registration = false;
            }
        }

        auto disk_selector = getDiskSelector(lock);

        auto disk = disk_selector->tryGet(name);
        if (!disk)
        {
            auto released_disk = shared->custom_disk_registry.tryTakeReleasedDisk(name, nested, new_registration);
            /// Released after the wait above, and being shut down.
            if (!released_disk.has_value())
                continue;

            /// The old disk is not shut down yet because something still references it: use it again.
            disk = std::move(*released_disk);
            const bool reused_released_disk = disk != nullptr;
            if (!disk)
            {
                /// `addToDiskMap` rejects a writable disk that stores data in the same place as another disk of the
                /// selector. A released disk is not in the selector anymore, but it may still write
                /// to that storage until it is shut down (e.g. its delayed metadata snapshot, or the flush in its
                /// `shutdown`), and would overwrite the metadata of the new disk. The new disk cannot be discarded
                /// after it is created either: it loads its metadata in the constructor, which may already write to
                /// the storage. So the overlap is checked before the disk is created, and the new disk is created only
                /// after the overlapping released disks are shut down, as for a disk with the same name above.
                /// `releaseCustomDisk` makes a disk retiring under `storage_policies_mutex`, so no disk becomes retiring
                /// between this check and `addToDiskMap`.
                retiring_disks = shared->custom_disk_registry.getRetiringDisks();
                if (find_overlapping_disks)
                {
                    for (auto & retiring_disk_name : find_overlapping_disks(retiring_disks))
                        overlapping_retiring_disk_names.push_back(std::move(retiring_disk_name));

                    if (!overlapping_retiring_disk_names.empty())
                        continue;
                }

                /// The registration is created before the disk, and handed to the caller together with it, so a disk
                /// is never left unregistered - and thus never released - if the registration cannot be allocated.
                new_registration = shared->custom_disk_registry.getOrCreate(name, nested);

                disk = creator(getDisksMap(lock));

                /// In case the new disk stores data in a place that `find_overlapping_disks` could not tell from its definition.
                for (const auto & [retiring_disk_name, retiring_disk] : retiring_disks)
                {
                    if (DiskSelector::areDisksOverlapping(disk, retiring_disk))
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Disks {} and {} store data in the same place "
                            "({} is not used by any table or database anymore, but it is not shut down yet)",
                            backQuote(retiring_disk_name), backQuote(name), backQuote(retiring_disk_name));
                }
            }
            chassert(disk->isCustomDisk());
            const_cast<DiskSelector *>(disk_selector.get())->addToDiskMap(name, disk);
            /// The registry keeps tracking a reused disk until it is in the selector: if it cannot be added there,
            /// `new_registration` is destroyed and the disk stays a released one, to be shut down or used again later.
            if (reused_released_disk)
                shared->custom_disk_registry.finishTakingReleasedDisk(name, disk);
            return {disk, std::move(new_registration)};
        }

        /// The name may belong to a disk from the configuration, which the caller reports as an error.
        /// Such a disk is not ours to unregister, so do not hand out a registration for it.
        if (!disk->isCustomDisk())
            return {disk, nullptr};

        /// The disk is in the selector, so it has a registration, unless its last one is being destroyed.
        /// An existing registration already owns the registrations of the nested disks: the name of a
        /// disk is derived from its definition with the nested definitions replaced by the names of
        /// the disks they describe, so the same name means the same nested disks.
        /// The registrations in `nested` that the registry does not take over are destroyed by the caller,
        /// after `storage_policies_mutex` is unlocked: destroying one may release a disk, which locks it.
        return {disk, shared->custom_disk_registry.getOrCreate(name, nested)};
    }
}

void Context::rememberCustomDiskLoadedFromExistingMetadata(UInt128 settings_hash) const
{
    shared->custom_disk_registry.rememberDefinitionLoadedFromExistingMetadata(settings_hash);
}

bool Context::isCustomDiskLoadedFromExistingMetadata(UInt128 settings_hash) const
{
    return shared->custom_disk_registry.isDefinitionLoadedFromExistingMetadata(settings_hash);
}

void Context::rememberCustomDiskBuilt(UInt128 settings_hash) const
{
    shared->custom_disk_registry.rememberBuiltDefinition(settings_hash);
}

bool Context::isCustomDiskBuilt(UInt128 settings_hash) const
{
    return shared->custom_disk_registry.isBuiltDefinition(settings_hash);
}

CustomDiskRegistrationPtr Context::tryGetCustomDiskRegistration(const String & name) const
{
    std::lock_guard lock(shared->storage_policies_mutex);
    return shared->custom_disk_registry.tryGet(name);
}

std::pair<DiskPtr, CustomDiskRegistrationPtr> Context::getDiskWithCustomDiskRegistration(const String & name) const
{
    std::lock_guard lock(shared->storage_policies_mutex);

    /// `releaseCustomDisk` removes a disk from the selector together with its registration, under
    /// `storage_policies_mutex`, and `getOrCreateCustomDisk` adds it together with the registration.
    auto disk = getDiskSelector(lock)->get(name);
    if (!disk->isCustomDisk())
        return {disk, nullptr};
    return {disk, shared->custom_disk_registry.tryGet(name)};
}

std::pair<DiskPtr, CustomDiskRegistrationPtr> Context::getFirstDiskOfStoragePolicyWithCustomDiskRegistration(const String & policy_name) const
{
    std::lock_guard lock(shared->storage_policies_mutex);

    /// `releaseCustomDisk` removes the implicit policy of a disk together with the disk and its registration, under
    /// `storage_policies_mutex`, so the registration found here belongs to the disk of the policy.
    auto policy = getStoragePolicySelector(lock)->get(policy_name);
    auto disk = policy->getDisks()[0];
    if (!disk->isCustomDisk())
        return {disk, nullptr};
    return {disk, shared->custom_disk_registry.tryGet(disk->getName())};
}

std::pair<DiskPtr, CustomDiskRegistrationPtr> Context::tryGetRegisteredCustomDisk(const String & name, UInt128 settings_hash) const
{
    std::lock_guard lock(shared->storage_policies_mutex);

    /// `releaseCustomDisk` removes a disk from the selector together with its registration, under `storage_policies_mutex`.
    auto disk = getDiskSelector(lock)->tryGet(name);
    if (!disk || !disk->isCustomDisk() || disk->getCustomDiskSettings() != settings_hash)
        return {};
    auto registration = shared->custom_disk_registry.tryGetAlive(name);
    if (!registration)
        return {};
    return {std::move(disk), std::move(registration)};
}

CustomDiskRegistrationPtr Context::getCustomDiskRegistrationOfStoragePolicy(const String & policy_name) const
{
    std::lock_guard lock(shared->storage_policies_mutex);

    /// `releaseCustomDisk` removes the implicit policy of a disk together with its registration, under
    /// `storage_policies_mutex`, and `getOrCreateCustomDisk` creates the registration together with the disk.
    /// So a policy found here is not removed until the returned registration is gone.
    auto policy = getStoragePolicySelector(lock)->get(policy_name);
    for (const auto & disk : policy->getDisks())
    {
        if (disk->isCustomDisk())
            return shared->custom_disk_registry.tryGet(disk->getName());
    }
    return nullptr;
}

DiskPtr Context::getDiskOrWaitForReleasedCustomDisk(const String & name) const
{
    String disk_name = name;
    bool is_wrapped_disk = false;
    while (true)
    {
        {
            std::lock_guard lock(shared->storage_policies_mutex);
            /// A disk found here is not shut down while it is referenced, see `CustomDiskRegistry::scheduleShutdown`.
            if (auto disk = getDiskSelector(lock)->tryGet(disk_name))
                return disk;
        }

        String wrapped_disk_name;
        if (!shared->custom_disk_registry.wasReleased(disk_name, wrapped_disk_name))
        {
            /// The disk wrapped by a released `cache` layer is neither registered nor released, e.g. it was removed
            /// from the configuration: nothing is left to wait for.
            if (is_wrapped_disk)
                return nullptr;
            throw Exception(ErrorCodes::UNKNOWN_DISK, "Unknown disk {}", disk_name);
        }

        if (!shared->custom_disk_registry.waitForShutdown(disk_name, /* settings_hash = */ 0))
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
                "The custom disk '{}' is not used by any table or database anymore, but it is still referenced and not shut down, "
                "so its blobs pending removal are not removed yet", disk_name);

        /// `waitForShutdown` returns as well when a table or database with the same definition took the released disk back
        /// before it was shut down (see `CustomDiskRegistry::tryTakeReleasedDisk`). Its queue of blobs to remove is not drained
        /// then, so the cleanup of the disk is waited for as for any registered disk. If it was released again meanwhile, its
        /// shutdown is waited for again. A disk created anew after the shutdown is waited for too, which does no harm.
        {
            std::lock_guard lock(shared->storage_policies_mutex);
            if (auto disk = getDiskSelector(lock)->tryGet(disk_name))
                return disk;
            /// `releaseCustomDisk` makes a disk retiring together with its removal from the selector, under `storage_policies_mutex`.
            if (shared->custom_disk_registry.isShuttingDown(disk_name))
                continue;
        }

        /// The shutdown of a `cache` layer drains only the queue of its cache entries. The blobs removed through it are queued in
        /// the metadata of the wrapped disk, so wait for that disk as well: for its cleanup if it is still registered (as the
        /// cleanup of a registered `cache` layer does, see `BlobKillerThread::triggerAndWait`), or for its shutdown if it was
        /// released too.
        if (wrapped_disk_name.empty())
            return nullptr;
        disk_name = std::move(wrapped_disk_name);
        is_wrapped_disk = true;
    }
}

void Context::releaseCustomDisk(const String & name) const
{
    std::optional<CustomDiskRegistry::PendingShutdown> pending;

    {
        std::lock_guard lock(shared->storage_policies_mutex);

        /// The disk has been registered again while the last registration was being destroyed.
        if (!shared->custom_disk_registry.canRelease(name))
            return;

        auto disk_selector = getDiskSelector(lock);
        DiskPtr disk = disk_selector->tryGet(name);

        /// The single-disk storage policy implicitly created for this disk in `getStoragePolicyFromDisk`.
        /// A policy from the configuration may have the same name, so remove only a policy consisting of this disk alone.
        auto * policy_selector = const_cast<StoragePolicySelector *>(shared->merge_tree_storage_policy_selector.get());
        String policy_name_to_remove;
        if (disk && policy_selector)
        {
            auto policy_name = StoragePolicySelector::TMP_STORAGE_POLICY_PREFIX + name;
            if (auto policy = policy_selector->tryGet(policy_name))
            {
                const auto policy_disks = policy->getDisks();
                if (policy_disks.size() == 1 && policy_disks.front() == disk)
                    policy_name_to_remove = std::move(policy_name);
            }
        }

        if (disk)
            LOG_INFO(shared->log, "Unregistering custom disk {}, it is not used by any table or database anymore", backQuote(name));

        /// From here on, a new disk with this name is created only after `scheduleShutdown` is done with this one.
        /// The disk becomes retiring here, under `storage_policies_mutex`, together with its removal from the selector,
        /// so that `getOrCreateCustomDisk` always sees it in one of them until it is shut down. Everything that may throw
        /// is done before: if `release` throws, nothing is changed, and nothing throws after it.
        const bool has_disk = disk != nullptr;
        pending.emplace(shared->custom_disk_registry.release(name, std::move(disk)));
        if (has_disk)
            const_cast<DiskSelector *>(disk_selector.get())->removeFromDiskMap(name);
        if (!policy_name_to_remove.empty())
            policy_selector->remove(policy_name_to_remove);
    }

    shared->custom_disk_registry.scheduleShutdown(std::move(*pending));
}

StoragePolicyPtr Context::getStoragePolicy(const String & name) const
{
    std::lock_guard lock(shared->storage_policies_mutex);

    auto policy_selector = getStoragePolicySelector(lock);

    return policy_selector->get(name);
}

StoragePolicyPtr Context::tryGetStoragePolicy(const String & name) const
{
    std::lock_guard lock(shared->storage_policies_mutex);

    auto policy_selector = getStoragePolicySelector(lock);

    return policy_selector->tryGet(name);
}

StoragePolicyPtr Context::getStoragePolicyFromDisk(const String & disk_name) const
{
    std::lock_guard lock(shared->storage_policies_mutex);

    const std::string storage_policy_name = StoragePolicySelector::TMP_STORAGE_POLICY_PREFIX + disk_name;
    auto storage_policy_selector = getStoragePolicySelector(lock);
    StoragePolicyPtr storage_policy = storage_policy_selector->tryGet(storage_policy_name);

    if (!storage_policy)
    {
        auto disk_selector = getDiskSelector(lock);
        auto disk = disk_selector->get(disk_name);
        auto volume = std::make_shared<SingleDiskVolume>("_volume_" + disk_name, disk);

        static const auto move_factor_for_single_disk_volume = 0.0;
        storage_policy = std::make_shared<StoragePolicy>(storage_policy_name, Volumes{volume}, move_factor_for_single_disk_volume);
        const_cast<StoragePolicySelector *>(storage_policy_selector.get())->add(storage_policy);
    }
    /// Note: it is important to put storage policy into disk selector (and not recreate it on each call)
    /// because in some places there are checks that storage policy pointers are the same from different tables.
    /// (We can assume that tables with the same `disk` setting are on the same storage policy).

    return storage_policy;
}

StoragePolicyPtr Context::getOrCreateStoragePolicy(const String & name, StoragePolicyCreator creator) const
{
    std::lock_guard lock(shared->storage_policies_mutex);

    auto storage_policy_selector = getStoragePolicySelector(lock);

    auto storage_policy = storage_policy_selector->tryGet(name);
    if (!storage_policy)
    {
        storage_policy = creator(storage_policy_selector->getPoliciesMap());
        const_cast<StoragePolicySelector *>(storage_policy_selector.get())->add(storage_policy);
    }

    return storage_policy;
}

void Context::addOrReplaceTemporaryStoragePolicy(StoragePolicyPtr storage_policy) const
{
    std::lock_guard lock(shared->storage_policies_mutex);

    auto storage_policy_selector = getStoragePolicySelector(lock);
    const_cast<StoragePolicySelector *>(storage_policy_selector.get())->addOrReplaceTemporary(std::move(storage_policy));
}

DisksMap Context::getDisksMap() const
{
    std::lock_guard lock(shared->storage_policies_mutex);
    return getDisksMap(lock);
}

DisksMap Context::getDisksMap(std::lock_guard<std::mutex> & lock) const
{
    return getDiskSelector(lock)->getDisksMap();
}

StoragePoliciesMap Context::getPoliciesMap() const
{
    std::lock_guard lock(shared->storage_policies_mutex);
    return getStoragePolicySelector(lock)->getPoliciesMap();
}

DiskSelectorPtr Context::getDiskSelector(std::lock_guard<std::mutex> & /* lock */) const TSA_REQUIRES(shared->storage_policies_mutex)
{
    if (!shared->merge_tree_disk_selector)
    {
        constexpr auto config_name = "storage_configuration.disks";
        const auto & config = getConfigRefSlow();
        auto disk_selector = std::make_shared<DiskSelector>();
        disk_selector->initialize(config, config_name, shared_from_this());
        shared->merge_tree_disk_selector = disk_selector;
    }

    return shared->merge_tree_disk_selector;
}

StoragePolicySelectorPtr Context::getStoragePolicySelector(std::lock_guard<std::mutex> & lock) const TSA_REQUIRES(shared->storage_policies_mutex)
{
    if (!shared->merge_tree_storage_policy_selector)
    {
        constexpr auto config_name = "storage_configuration.policies";
        const auto & config = getConfigRefSlow();
        shared->merge_tree_storage_policy_selector = std::make_shared<StoragePolicySelector>(config, config_name, getDiskSelector(lock));
    }

    return shared->merge_tree_storage_policy_selector;
}


void Context::updateStorageConfiguration(const Poco::Util::AbstractConfiguration & config)
{
    /// Before the disks: their reload merges the endpoint settings of the new config.
    {
        std::lock_guard lock(shared->mutex);
        if (shared->storage_s3_settings)
            shared->storage_s3_settings->loadFromConfig(config, /* config_prefix */"s3", getSettingsRef());
    }

    {
        /// Declared before the lock, so that the references to the retiring disks are dropped after it is unlocked:
        /// one of them may be the last one.
        std::vector<std::pair<String, DiskPtr>> retiring_disks;

        std::lock_guard lock(shared->storage_policies_mutex);
        Strings disks_to_reinit;
        if (shared->merge_tree_disk_selector)
        {
            /// A new disk from the configuration must not overlap a released custom disk that is not shut down yet,
            /// see `getOrCreateCustomDisk`. `releaseCustomDisk` makes a disk retiring under `storage_policies_mutex`.
            retiring_disks = shared->custom_disk_registry.getRetiringDisks();
            shared->merge_tree_disk_selector
                = shared->merge_tree_disk_selector->updateFromConfig(config, "storage_configuration.disks", shared_from_this(), retiring_disks);
        }

        if (shared->merge_tree_storage_policy_selector)
        {
            try
            {
                shared->merge_tree_storage_policy_selector = shared->merge_tree_storage_policy_selector->updateFromConfig(
                    config, "storage_configuration.policies", shared->merge_tree_disk_selector, disks_to_reinit);
            }
            catch (Exception & e)
            {
                LOG_ERROR(
                    shared->log, "An error has occurred while reloading storage policies, storage policies were not applied: {}", e.message());
            }
        }

        if (!disks_to_reinit.empty())
        {
            LOG_INFO(shared->log, "Initializing disks: ({}) for all tables", fmt::join(disks_to_reinit, ", "));
            DatabaseCatalog::instance().triggerReloadDisksTask(disks_to_reinit);
        }
    }

    {
        std::lock_guard lock(shared->mutex);
        if (shared->storage_azure_settings)
            shared->storage_azure_settings->loadFromConfig(config, /* config_prefix */"storage_configuration.disks", getSettingsRef());
    }

}


const MergeTreeSettings & Context::getMergeTreeSettings() const
{
    /// Before `shared->mutex`: elsewhere it is locked while the context mutex is held.
    auto constraints_and_profiles = getSettingsConstraintsAndCurrentProfiles();
    std::lock_guard lock(shared->mutex);

    if (!shared->merge_tree_settings)
    {
        const auto & config = shared->getConfigRefWithLock(lock);
        /// Respect compatibility setting from the default profile.
        /// First, we apply compatibility values, and only after apply changes from the config.
        auto mt_settings = mergeTreeSettingsFromCompatibility((*settings)[Setting::compatibility], constraints_and_profiles->constraints);

        mt_settings.loadFromConfig("merge_tree", config);
        shared->merge_tree_settings.emplace(mt_settings);
    }

    return *shared->merge_tree_settings;
}

const MergeTreeSettings & Context::getReplicatedMergeTreeSettings() const
{
    /// Before `shared->mutex`: elsewhere it is locked while the context mutex is held.
    auto constraints_and_profiles = getSettingsConstraintsAndCurrentProfiles();
    std::lock_guard lock(shared->mutex);

    if (!shared->replicated_merge_tree_settings)
    {
        const auto & config = shared->getConfigRefWithLock(lock);
        /// Respect compatibility setting from the default profile.
        /// First, we apply compatibility values, and only after apply changes from the config.
        auto mt_settings = mergeTreeSettingsFromCompatibility((*settings)[Setting::compatibility], constraints_and_profiles->constraints);

        mt_settings.loadFromConfig("merge_tree", config);
        mt_settings.loadFromConfig("replicated_merge_tree", config);
        shared->replicated_merge_tree_settings.emplace(mt_settings);
    }

    return *shared->replicated_merge_tree_settings;
}

const DatabaseReplicatedSettings & Context::getDatabaseReplicatedSettings() const
{
    std::lock_guard lock(shared->mutex);

    if (!shared->database_replicated_settings)
    {
        const auto & config = shared->getConfigRefWithLock(lock);
        DatabaseReplicatedSettings db_replicated_settings;

        db_replicated_settings.loadFromConfig("database_replicated", config);
        shared->database_replicated_settings.emplace(db_replicated_settings);
    }

    return *shared->database_replicated_settings;
}

const DistributedSettings & Context::getDistributedSettings() const
{
    std::lock_guard lock(shared->mutex);

    if (!shared->distributed_settings)
    {
        const auto & config = shared->getConfigRefWithLock(lock);
        DistributedSettings distributed_settings;
        distributed_settings.loadFromConfig("distributed", config);
        shared->distributed_settings.emplace(distributed_settings);
    }

    return *shared->distributed_settings;
}

const S3SettingsByEndpoint & Context::getStorageS3Settings() const
{
    std::lock_guard lock(shared->mutex);

    if (!shared->storage_s3_settings)
    {
        const auto & config = shared->getConfigRefWithLock(lock);
        /// Shared by all queries, so built from the server settings, as on a config reload.
        shared->storage_s3_settings.emplace().loadFromConfig(config, "s3", getGlobalContext()->getSettingsRef());
    }

    return *shared->storage_s3_settings;
}

const AzureSettingsByEndpoint & Context::getStorageAzureSettings() const
{
    std::lock_guard lock(shared->mutex);

    if (!shared->storage_azure_settings)
    {
        const auto & config = shared->getConfigRefWithLock(lock);
        shared->storage_azure_settings.emplace().loadFromConfig(config, "storage_configuration.disks", getSettingsRef());
    }

    return *shared->storage_azure_settings;
}

static thread_local size_t force_drop_flag_consumptions_in_current_thread = 0;

size_t Context::getForceDropFlagConsumptionsInCurrentThread()
{
    return force_drop_flag_consumptions_in_current_thread;
}

void Context::checkCanBeDropped(const String & database, const String & table, const size_t & size, const size_t & max_size_to_drop) const
{
    if (!max_size_to_drop || size <= max_size_to_drop)
        return;

    fs::path force_file(getFlagsPath() + "force_drop_table");
    bool force_file_exists = fs::exists(force_file);

    if (force_file_exists)
    {
        try
        {
            /// The flag permits a single drop: only the check that actually removed the file may pass.
            if (fs::remove(force_file))
            {
                ++force_drop_flag_consumptions_in_current_thread;
                return;
            }
            /// A concurrent check has consumed the flag.
            force_file_exists = false;
        }
        catch (...)
        {
            /// User should recreate force file on each drop, it shouldn't be protected
            tryLogCurrentException("Drop table check", "Can't remove force file to enable table or partition drop");
        }
    }

    String size_str = formatReadableSizeWithDecimalSuffix(size);
    String max_size_to_drop_str = formatReadableSizeWithDecimalSuffix(max_size_to_drop);
    throw Exception(ErrorCodes::TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT,
                    "Table or Partition in {}.{} was not dropped.\nReason:\n"
                    "1. Size ({}) is greater than max_[table/partition]_size_to_drop ({})\n"
                    "2. File '{}' intended to force DROP {}\n"
                    "How to fix this:\n"
                    "1. Either increase (or set to zero) max_[table/partition]_size_to_drop in server config\n"
                    "2. Either pass a bigger (or set to zero) max_[table/partition]_size_to_drop through query settings\n"
                    "3. Either create forcing file {} and make sure that ClickHouse has write permission for it.\n"
                    "Example:\nsudo touch '{}' && sudo chmod 666 '{}'",
                    backQuoteIfNeed(database), backQuoteIfNeed(table),
                    size_str, max_size_to_drop_str,
                    force_file.string(), force_file_exists ? "exists but not writeable (could not be removed)" : "doesn't exist",
                    force_file.string(),
                    force_file.string(), force_file.string());
}


void Context::setMaxTableSizeToDrop(size_t max_size)
{
    // Is initialized at server startup and updated at config reload
    shared->max_table_size_to_drop.store(max_size, std::memory_order_relaxed);
}

size_t Context::getMaxTableSizeToDrop() const
{
    return shared->max_table_size_to_drop.load();
}

void Context::checkTableCanBeDropped(const String & database, const String & table, const size_t & table_size) const
{
    size_t max_table_size_to_drop = shared->max_table_size_to_drop.load();

    checkCanBeDropped(database, table, table_size, max_table_size_to_drop);
}

void Context::checkTableCanBeDropped(const String & database, const String & table, const size_t & table_size, const size_t & max_table_size_to_drop) const
{
    checkCanBeDropped(database, table, table_size, max_table_size_to_drop);
}

void Context::setMaxPartitionSizeToDrop(size_t max_size)
{
    // Is initialized at server startup and updated at config reload
    shared->max_partition_size_to_drop.store(max_size, std::memory_order_relaxed);
}

size_t Context::getMaxPartitionSizeToDrop() const
{
    return shared->max_partition_size_to_drop.load();
}

void Context::checkPartitionCanBeDropped(const String & database, const String & table, const size_t & partition_size) const
{
    size_t max_partition_size_to_drop = shared->max_partition_size_to_drop.load();

    checkCanBeDropped(database, table, partition_size, max_partition_size_to_drop);
}

void Context::checkPartitionCanBeDropped(const String & database, const String & table, const size_t & partition_size, const size_t & max_partition_size_to_drop) const
{
    checkCanBeDropped(database, table, partition_size, max_partition_size_to_drop);
}

void Context::setConfigReloaderInterval(size_t value_ms)
{
    shared->config_reload_interval_ms.store(value_ms, std::memory_order_relaxed);
}

size_t Context::getConfigReloaderInterval() const
{
    return shared->config_reload_interval_ms.load(std::memory_order_relaxed);
}

InputFormatPtr Context::getInputFormat(const String & name, ReadBuffer & buf, const Block & sample, UInt64 max_block_size) const
{
    return getInputFormat(name, buf, sample, max_block_size, std::nullopt);
}

InputFormatPtr Context::getInputFormat(
    const String & name,
    ReadBuffer & buf,
    const Block & sample,
    UInt64 max_block_size,
    const std::optional<FormatSettings> & format_settings,
    const std::optional<UInt64> & max_block_size_bytes,
    const std::optional<UInt64> & min_block_size_rows,
    const std::optional<UInt64> & min_block_size_bytes) const
{
    return FormatFactory::instance().getInput(
        name,
        buf,
        sample,
        shared_from_this(),
        max_block_size,
        format_settings,
        nullptr,
        nullptr,
        false,
        CompressionMethod::None,
        false,
        max_block_size_bytes,
        min_block_size_rows,
        min_block_size_bytes);
}

OutputFormatPtr Context::getOutputFormat(const String & name, WriteBuffer & buf, const Block & sample) const
{
    return getOutputFormat(name, buf, sample, std::nullopt);
}

OutputFormatPtr Context::getOutputFormat(const String & name, WriteBuffer & buf, const Block & sample, const std::optional<FormatSettings> & format_settings) const
{
    return FormatFactory::instance().getOutputFormat(name, buf, sample, shared_from_this(), format_settings);
}

OutputFormatPtr Context::getOutputFormatParallelIfPossible(const String & name, WriteBuffer & buf, const Block & sample) const
{
    return getOutputFormatParallelIfPossible(name, buf, sample, std::nullopt);
}

OutputFormatPtr Context::getOutputFormatParallelIfPossible(const String & name, WriteBuffer & buf, const Block & sample, const std::optional<FormatSettings> & format_settings) const
{
    return FormatFactory::instance().getOutputFormatParallelIfPossible(name, buf, sample, shared_from_this(), format_settings);
}


double Context::getUptimeSeconds() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->uptime_watch.elapsedSeconds();
}


void Context::setConfigReloadCallback(ConfigReloadCallback && callback)
{
    std::lock_guard lock(shared->config_reload_callback_mutex);
    shared->config_reload_callback = std::move(callback);
}

void Context::reloadConfig() const
{
    std::lock_guard lock(shared->config_reload_callback_mutex);
    if (!shared->config_reload_callback)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't reload config because config_reload_callback is not set.");

    shared->config_reload_callback();
}

void Context::setStartServersCallback(StartStopServersCallback && callback)
{
    /// Is initialized at server startup, so lock isn't required. Otherwise use mutex.
    shared->start_servers_callback = std::move(callback);
}

void Context::setStopServersCallback(StartStopServersCallback && callback)
{
    /// Is initialized at server startup, so lock isn't required. Otherwise use mutex.
    shared->stop_servers_callback = std::move(callback);
}

void Context::setStopIntrospectionServersCallback(StopIntrospectionServersCallback && callback)
{
    /// Is initialized at server startup, so lock isn't required.
    shared->stop_introspection_servers_callback = std::move(callback);
}

void Context::startServers(const ServerType & server_type) const
{
    /// Use mutex if callback may be changed after startup.
    if (!shared->start_servers_callback)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't start servers because start_servers_callback is not set.");

    shared->start_servers_callback(server_type);
}

void Context::stopServers(const ServerType & server_type) const
{
    /// Use mutex if callback may be changed after startup.
    if (!shared->stop_servers_callback)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't stop servers because stop_servers_callback is not set.");

    shared->stop_servers_callback(server_type);
}


void Context::shutdown() TSA_NO_THREAD_SAFETY_ANALYSIS
{
    shared->shutdown();
}

bool Context::isShutdownCalled() const
{
    return shared->shutdown_called;
}


Context::ApplicationType Context::getApplicationType() const
{
    return shared->application_type;
}

void Context::setApplicationType(ApplicationType type)
{
    /// Lock isn't required, you should set it at start
    shared->application_type = type;

    if (type == ApplicationType::LOCAL
        || type == ApplicationType::SERVER
        || type == ApplicationType::KEEPER
        || type == ApplicationType::DISKS)
    {
        /// Use the context's own config when it has been set (e.g. keeper-bench, which runs
        /// without a Poco::Util::Application), falling back to the global application config.
        shared->server_settings.loadSettingsFromConfig(getConfigRefSlow());

        /// Initialize the max_* mirrors from server_settings
        /// This ensures limits are enforced even when ConfigReloader is not running (e.g., clickhouse-local)
        shared->max_table_size_to_drop = shared->server_settings[ServerSetting::max_table_size_to_drop];
        shared->max_partition_size_to_drop = shared->server_settings[ServerSetting::max_partition_size_to_drop];
        shared->max_part_num_to_warn = shared->server_settings[ServerSetting::max_part_num_to_warn];
#define INITIALIZE_ENTITY_LIMIT_WITH_WARNING(ename, EName, warn_default, warn_setting, warn_setting_name) \
    shared->max_##ename##_num_to_warn = shared->server_settings.get(warn_setting_name).safeGet<UInt64>();
        APPLY_FOR_CONTEXT_LIMITED_ENTITIES_WITH_WARNING(INITIALIZE_ENTITY_LIMIT_WITH_WARNING)
#undef INITIALIZE_ENTITY_LIMIT_WITH_WARNING
#define INITIALIZE_ENTITY_LIMIT_WITH_THROW(ename, EName, throw_default, throw_setting, throw_setting_name) \
    shared->max_##ename##_num_to_throw = shared->server_settings.get(throw_setting_name).safeGet<UInt64>();
        APPLY_FOR_CONTEXT_LIMITED_ENTITIES_WITH_THROW(INITIALIZE_ENTITY_LIMIT_WITH_THROW)
#undef INITIALIZE_ENTITY_LIMIT_WITH_THROW
    }
}

bool Context::shouldRestrictUserQueryS3Credentials(bool allow_server_credentials_in_user_queries) const
{
    /// Only the server runs untrusted user SQL against shared infrastructure. In clickhouse-local the
    /// user is the operator, so server-managed credentials (e.g. an instance profile) are theirs to use.
    if (getApplicationType() != ApplicationType::SERVER)
        return false;

    return !allow_server_credentials_in_user_queries;
}

bool Context::shouldRestrictUserQueryS3Credentials() const
{
    /// A session setting, so a trusted administrative client can enable it for its own operations while a
    /// settings constraint keeps it disabled for untrusted users.
    return shouldRestrictUserQueryS3Credentials(getSettingsRef()[Setting::s3_allow_server_credentials_in_user_queries]);
}

void Context::setDefaultProfiles(const Poco::Util::AbstractConfiguration & config)
{
    shared->default_profile_name = config.getString("default_profile", "default");
    getAccessControl().setDefaultProfileName(shared->default_profile_name);

    shared->system_profile_name = config.getString("system_profile", shared->default_profile_name);

    /// Don't check for constraints on first load. This makes the default profile consistent with other users, where
    /// the default value set in the config might be outside of the constraints range
    /// It makes it possible to change the value of experimental settings with a restrictive `allow_feature_tier`
    bool check_constraints = false;
    setCurrentProfile(shared->system_profile_name, check_constraints);

    /// Not around `setCurrentProfile` above, which takes the same mutex itself.
    {
        std::lock_guard lock(mutex);
        applySettingsQuirks(*settings, getLogger("SettingsQuirks"));
        adjustSettingsForMakeDistributedPlan(*settings);
        doSettingsSanityCheckClamp(*settings, getLogger("SettingsSanity"));
    }

    makeBackgroundContext(config);

    shared->buffer_profile_name = config.getString("buffer_profile", shared->system_profile_name);
    /// Settle the settings before publishing the context, so that a reader never sees them being changed.
    ContextMutablePtr buffer_context_ptr = Context::createCopy(shared_from_this());
    buffer_context_ptr->setCurrentProfile(shared->buffer_profile_name);
    buffer_context_ptr->resetSettingsToDefaultValue(distributed_cache_force_setting_names);
    buffer_context = buffer_context_ptr;
}

String Context::getDefaultProfileName() const
{
    return shared->default_profile_name;
}

String Context::getSystemProfileName() const
{
    return shared->system_profile_name;
}

String Context::getFormatSchemaPath() const
{
    return shared->format_schema_path;
}

void Context::setFormatSchemaPath(const String & path)
{
    shared->format_schema_path = path;
}

String Context::getGoogleProtosPath() const
{
    return shared->google_protos_path;
}

void Context::setGoogleProtosPath(const String & path)
{
    shared->google_protos_path = path;
}

std::pair<Context::SampleBlockCache *, std::unique_lock<std::mutex>> Context::getSampleBlockCache() const
{
    chassert(hasQueryContext());
    auto query_context = getQueryContext();
    SampleBlockCache * cache = &query_context->sample_block_cache;
    return {cache, std::unique_lock<std::mutex>(query_context->sample_block_cache_mutex)};
}

QueryMetadataCachePtr Context::getQueryMetadataCache() const
{
    chassert(hasQueryContext());
    return getQueryContext()->query_metadata_cache.lock();
}

void Context::setQueryMetadataCache(const QueryMetadataCachePtr & query_metadata_cache_)
{
    query_metadata_cache = query_metadata_cache_;
}

bool Context::hasQueryParameters() const
{
    return !query_parameters.empty();
}


const NameToNameMap & Context::getQueryParameters() const
{
    return query_parameters;
}


NameToNameMap Context::getQueryParametersCopy() const
{
    SharedLockGuard lock(mutex);
    return query_parameters;
}


void Context::setQueryParameter(const String & name, const String & value)
{
    std::lock_guard lock(mutex);
    if (!query_parameters.emplace(name, value).second)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Duplicate name {} of query parameter", backQuote(name));
}

void Context::setQueryParameters(const NameToNameMap & parameters)
{
    std::lock_guard lock(mutex);
    query_parameters = parameters;
}

void Context::addQueryParameters(const NameToNameMap & parameters)
{
    /// The session context is shared by the subqueries of a `PARALLEL WITH` query, which run in different threads,
    /// and each `SET param_name = value` of them gets here.
    std::lock_guard lock(mutex);
    for (const auto & [name, value] : parameters)
        query_parameters.insert_or_assign(name, value);
}


IHostContextPtr & Context::getHostContext()
{
    return host_context;
}


const IHostContextPtr & Context::getHostContext() const
{
    return host_context;
}


std::shared_ptr<ActionLocksManager> Context::getActionLocksManager() const
{
    callOnce(shared->action_locks_manager_initialized, [&] {
        shared->action_locks_manager = std::make_shared<ActionLocksManager>(shared_from_this());
    });

    return shared->action_locks_manager;
}


void Context::setExternalTablesInitializer(ExternalTablesInitializer && initializer)
{
    if (external_tables_initializer_callback)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "External tables initializer is already set");

    external_tables_initializer_callback = std::move(initializer);
}

void Context::initializeExternalTablesIfSet()
{
    if (external_tables_initializer_callback)
    {
        external_tables_initializer_callback(shared_from_this());
        /// Reset callback
        external_tables_initializer_callback = {};
    }
}

void Context::setQueryPlanDeserializationCallback(QueryPlanDeserializationCallback && callback)
{
    query_plan_deserialization_callback = std::move(callback);
}

std::shared_ptr<QueryPlanAndSets> Context::getDeserializedQueryPlan()
{
    if (!query_plan_deserialization_callback.get())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Query plan deserialization callback is not set");

    return query_plan_deserialization_callback.get()();
}

void Context::setInputInitializer(InputInitializer && initializer)
{
    if (input_initializer_callback)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Input initializer is already set");

    input_initializer_callback = std::move(initializer);
}


void Context::initializeInput(const ColumnsDescription & columns, const Block & header)
{
    if (!input_initializer_callback)
    {
        /// The server sets both callbacks together and resets only the initializer once `input` is read, so the
        /// blocks reader without the initializer means a second read of the same input, e.g. from a view in RETURNING.
        if (input_blocks_reader)
            throw Exception(ErrorCodes::INVALID_USAGE_OF_INPUT, "The `input` table function can be read only once per query");
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Input initializer is not set");
    }

    input_initializer_callback(shared_from_this(), columns, header);
    /// Reset callback
    input_initializer_callback = {};
}


void Context::setInputBlocksReaderCallback(InputBlocksReader && reader)
{
    if (input_blocks_reader)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Input blocks reader is already set");

    input_blocks_reader = std::move(reader);
}


InputBlocksReader Context::getInputBlocksReaderCallback() const
{
    return input_blocks_reader;
}


void Context::resetInputCallbacks()
{
    if (input_initializer_callback)
        input_initializer_callback = {};

    if (input_blocks_reader)
        input_blocks_reader = {};
}

void Context::resetClientRequestCallbacks()
{
    resetInputCallbacks();
    external_tables_initializer_callback = {};
    query_plan_deserialization_callback = nullptr;
    progress_callback = {};
    file_progress_callback = {};
    interactive_cancel_callback = nullptr;
    client_connected_callback = nullptr;
    next_task_callback.reset();
    merge_tree_read_task_callback.reset();
    merge_tree_all_ranges_callback.reset();
    block_marshalling_callback = {};
}

void Context::clearTableFunctionResults()
{
    std::lock_guard lock(table_function_results.mutex);
    table_function_results.tables.clear();
}


void Context::setClientInfo(const ClientInfo & client_info_)
{
    client_info = client_info_;
    need_recalculate_access = true;
}

void Context::setClientName(const String & client_name)
{
    client_info.client_name = client_name;
}

void Context::setClientInterface(ClientInfo::Interface interface)
{
    client_info.interface = interface;
    need_recalculate_access = true;
}

void Context::setClientVersion(UInt64 client_version_major, UInt64 client_version_minor, UInt64 client_version_patch, unsigned client_tcp_protocol_version)
{
    client_info.setClientVersion(client_version_major, client_version_minor, client_version_patch, client_tcp_protocol_version);
}

void Context::setInitiatorVersionIfUnset()
{
    client_info.setInitiatorVersionIfUnset();
}

void Context::setScriptQueryAndLineNumber(uint32_t query_number, uint32_t line_number)
{
    client_info.script_query_number = query_number;
    client_info.script_line_number = line_number;
}

void Context::setClientConnectionId(uint32_t connection_id_)
{
    client_info.connection_id = connection_id_;
}

void Context::setHTTPClientInfo(const Poco::Net::HTTPRequest & request)
{
    client_info.setFromHTTPRequest(request);
    need_recalculate_access = true;
}

void Context::setTLSServerNameIndication(const String & tls_sni)
{
    client_info.tls_sni = tls_sni;
}

void Context::setTLSConnectionParameters(const TLSConnectionParameters & tls)
{
    client_info.tls_version = tls.version;
    client_info.tls_cipher = tls.cipher;
    client_info.tls_group = tls.group;
}

void Context::setForwardedFor(const String & forwarded_for)
{
    client_info.forwarded_for = forwarded_for;
    need_recalculate_access = true;
}

void Context::setQueryKind(ClientInfo::QueryKind query_kind)
{
    client_info.query_kind = query_kind;
}

void Context::setQueryKindInitial()
{
    /// TODO: Try to combine this function with setQueryKind().
    client_info.setInitialQuery();
}

void Context::setQueryKindReplicatedDatabaseInternal()
{
    /// TODO: Try to combine this function with setQueryKind().
    client_info.is_replicated_database_internal = true;
}

void Context::setCurrentUserName(const String & current_user_name)
{
    /// TODO: Try to combine this function with setUser().
    client_info.current_user = current_user_name;
    need_recalculate_access = true;
}

void Context::setCurrentAddress(const Poco::Net::SocketAddress & current_address)
{
    client_info.current_address = Poco::Net::SocketAddress(current_address);
    need_recalculate_access = true;
}

void Context::setInitialUserName(const String & initial_user_name)
{
    /// The forwarded current roles are the roles of the initial user, so they cannot be kept for another user.
    if (client_info.initial_user != initial_user_name)
        client_info.current_roles.reset();
    client_info.initial_user = initial_user_name;
    need_recalculate_access = true;
}

void Context::setAuthenticatedUserName(const String & authenticated_user_name)
{
    client_info.authenticated_user = authenticated_user_name;
    need_recalculate_access = true;
}

void Context::setInitialAddress(const Poco::Net::SocketAddress & initial_address)
{
    client_info.initial_address = Poco::Net::SocketAddress(initial_address);
}

void Context::setInitialQueryId(const String & initial_query_id)
{
    client_info.initial_query_id = initial_query_id;
}

void Context::setInitialQueryStartTime(std::chrono::time_point<std::chrono::system_clock> initial_query_start_time)
{
    client_info.initial_query_start_time = timeInSeconds(initial_query_start_time);
    client_info.initial_query_start_time_microseconds = timeInMicroseconds(initial_query_start_time);
}

void Context::setQuotaClientKey(const String & quota_key_)
{
    client_info.quota_key = quota_key_;
    need_recalculate_access = true;
}

void Context::setConnectionClientVersion(UInt64 client_version_major, UInt64 client_version_minor, UInt64 client_version_patch, unsigned client_tcp_protocol_version)
{
    client_info.connection_client_version_major = client_version_major;
    client_info.connection_client_version_minor = client_version_minor;
    client_info.connection_client_version_patch = client_version_patch;
    client_info.connection_tcp_protocol_version = client_tcp_protocol_version;
}

void Context::increaseDistributedDepth()
{
    ++client_info.distributed_depth;
}

void Context::setClientTraceContext(const OpenTelemetry::TracingContext & trace_context)
{
    client_info.client_trace_context = trace_context;
}


StorageID Context::resolveStorageID(StorageID storage_id, StorageNamespace where) const
{
    if (storage_id.uuid != UUIDHelpers::Nil)
        return storage_id;

    StorageID resolved = StorageID::createEmpty();
    std::optional<Exception> exc;
    {
        SharedLockGuard lock(mutex);
        resolved = resolveStorageIDImpl(std::move(storage_id), where, &exc);
    }
    if (exc)
        throw Exception(*exc);
    if (!resolved.hasUUID() && resolved.database_name != DatabaseCatalog::TEMPORARY_DATABASE)
        resolved.uuid = DatabaseCatalog::instance().getDatabase(resolved.database_name)->tryGetTableUUID(resolved.table_name);
    return resolved;
}

StorageID Context::tryResolveStorageID(StorageID storage_id, StorageNamespace where) const
{
    if (storage_id.uuid != UUIDHelpers::Nil)
        return storage_id;

    StorageID resolved = StorageID::createEmpty();
    {
        SharedLockGuard lock(mutex);
        resolved = resolveStorageIDImpl(std::move(storage_id), where, nullptr);
    }
    if (resolved && !resolved.hasUUID() && resolved.database_name != DatabaseCatalog::TEMPORARY_DATABASE)
    {
        auto db = DatabaseCatalog::instance().tryGetDatabase(resolved.database_name);
        if (db)
            resolved.uuid = db->tryGetTableUUID(resolved.table_name);
    }
    return resolved;
}

StorageID Context::resolveStorageIDImpl(StorageID storage_id, StorageNamespace where, std::optional<Exception> * exception) const
{
    if (storage_id.uuid != UUIDHelpers::Nil)
        return storage_id;

    if (!storage_id)
    {
        if (exception)
            exception->emplace(Exception(ErrorCodes::UNKNOWN_TABLE, "Both table name and UUID are empty"));
        return storage_id;
    }

    bool look_for_external_table = where & StorageNamespace::ResolveExternal;
    /// Global context should not contain temporary tables
    if (isGlobalContext())
        look_for_external_table = false;

    bool in_current_database = where & StorageNamespace::ResolveCurrentDatabase;
    bool in_specified_database = where & StorageNamespace::ResolveGlobal;

    if (!storage_id.database_name.empty())
    {
        /// A temporary table is resolved below, by its name alone, to the table of this session, and it gets its UUID there.
        /// So this is a name as it was written in a query, and the database of temporary tables holds the tables
        /// of all sessions: nothing is resolved inside it. `DatabaseCatalog::getTableImpl` refuses such a name as well,
        /// but not every caller goes there (some ask the database object directly).
        if (storage_id.database_name == DatabaseCatalog::TEMPORARY_DATABASE)
        {
            if (exception)
                exception->emplace(Exception(ErrorCodes::DATABASE_ACCESS_DENIED,
                    "Direct access to `{}` database is not allowed", DatabaseCatalog::TEMPORARY_DATABASE));
            return StorageID::createEmpty();
        }

        if (in_specified_database)
            return storage_id;     /// NOTE There is no guarantees that table actually exists in database.
        if (exception)
            exception->emplace(Exception(ErrorCodes::UNKNOWN_TABLE, "External and temporary tables have no database, but {} is specified",
                               storage_id.database_name));
        return StorageID::createEmpty();
    }

    /// Database name is not specified. It's temporary table or table in current database.

    if (look_for_external_table)
    {
        auto resolved_id = StorageID::createEmpty();
        auto try_resolve = [&](ContextPtr context) -> bool
        {
            const auto & tables = context->external_tables_mapping;
            auto it = tables.find(storage_id.getTableName());
            if (it == tables.end())
                return false;
            resolved_id = it->second->getGlobalTableID();
            return true;
        };

        /// Firstly look for temporary table in current context
        if (try_resolve(shared_from_this()))
            return resolved_id;

        /// If not found and current context was created from some query context, look for temporary table in query context
        auto query_context_ptr = query_context.lock();
        bool is_local_context = query_context_ptr && query_context_ptr.get() != this;
        if (is_local_context && try_resolve(query_context_ptr))
            return resolved_id;

        /// If not found and current context was created from some session context, look for temporary table in session context
        auto session_context_ptr = session_context.lock();
        bool is_local_or_query_context = session_context_ptr && session_context_ptr.get() != this;
        if (is_local_or_query_context && try_resolve(session_context_ptr))
            return resolved_id;
    }

    /// Temporary table not found. It's table in current database.

    if (in_current_database)
    {
        if (current_database.empty())
        {
            if (exception)
                exception->emplace(Exception(ErrorCodes::UNKNOWN_DATABASE, "Default database is not selected"));
            return StorageID::createEmpty();
        }
        storage_id.database_name = current_database;
        /// NOTE There is no guarantees that table actually exists in database.
        return storage_id;
    }

    if (exception)
        exception->emplace(Exception(ErrorCodes::UNKNOWN_TABLE, "Cannot resolve database name for table {}", storage_id.getNameForLogs()));
    return StorageID::createEmpty();
}

void Context::initZooKeeperMetadataTransaction(ZooKeeperMetadataTransactionPtr txn, bool attach_existing)
{
    chassert(!metadata_transaction);
    chassert(attach_existing || query_context.lock().get() == this);
    metadata_transaction = std::move(txn);
}

ZooKeeperMetadataTransactionPtr Context::getZooKeeperMetadataTransaction() const
{
    chassert(!metadata_transaction || hasQueryContext());
    return metadata_transaction;
}

void Context::resetZooKeeperMetadataTransaction()
{
    metadata_transaction.reset();
}

void Context::setParentTable(UUID uuid)
{
    chassert(!parent_table_uuid.has_value());
    parent_table_uuid = uuid;
}

std::optional<UUID> Context::getParentTable() const
{
    return parent_table_uuid;
}

void Context::setDDLQueryCancellation(StopToken cancel)
{
    chassert(!ddl_query_cancellation.stop_possible());
    ddl_query_cancellation = std::move(cancel);
}

StopToken Context::getDDLQueryCancellation() const
{
    return ddl_query_cancellation;
}

void Context::setDDLAdditionalChecksOnEnqueue(Coordination::Requests requests)
{
    ddl_additional_checks_on_enqueue = std::move(requests);
}

Coordination::Requests Context::getDDLAdditionalChecksOnEnqueue() const
{
    return ddl_additional_checks_on_enqueue;
}

void Context::setQueryExecutionStartedCallback(QueryExecutionStartedCallback callback)
{
    query_execution_started_callback = std::move(callback);
}

const QueryExecutionStartedCallback & Context::getQueryExecutionStartedCallback() const
{
    return query_execution_started_callback;
}

void Context::onQueryExecutionStarted() const
{
    if (query_execution_started_callback)
        query_execution_started_callback();
}


void Context::checkTransactionsAreAllowed(bool explicit_tcl_query /* = false */) const
{
    if (getConfigRefSlow().getInt("allow_experimental_transactions", 0))
        return;

    if (explicit_tcl_query)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Transactions are not supported");

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Experimental support for transactions is disabled, "
                    "however, some query or background task tried to access TransactionLog. "
                    "If you have not enabled this feature explicitly, then it's a bug.");
}

void Context::initCurrentTransaction(MergeTreeTransactionPtr txn)
{
    merge_tree_transaction_holder = MergeTreeTransactionHolder(txn, false, this);
    setCurrentTransaction(std::move(txn));
}

void Context::setCurrentTransaction(MergeTreeTransactionPtr txn)
{
    chassert(!merge_tree_transaction || !txn);
    chassert(this == session_context.lock().get() || this == query_context.lock().get());
    merge_tree_transaction = std::move(txn);
    if (!merge_tree_transaction)
        merge_tree_transaction_holder = {};
}

void Context::resetCurrentTransactionOfCopy()
{
    chassert(this != session_context.lock().get() && this != query_context.lock().get());
    merge_tree_transaction.reset();
}

MergeTreeTransactionPtr Context::getCurrentTransaction() const
{
    return merge_tree_transaction;
}

bool Context::isServerCompletelyStarted() const
{
    /// Only the server ever sets the flag, so every other application reads it as "not started yet".
    SharedLockGuard lock(shared->mutex);
    return shared->is_server_completely_started;
}

void Context::setServerCompletelyStarted()
{
    {
        {
            std::lock_guard lock(shared->zookeeper_mutex);
            shared->zookeeper_server_started = true;
            if (shared->zookeeper)
                shared->zookeeper->setServerCompletelyStarted();
        }

        {
            std::lock_guard lock(shared->auxiliary_zookeepers_mutex);
            shared->auxiliary_zookeepers_server_started = true;
            for (auto & zk : shared->auxiliary_zookeepers)
                zk.second->setServerCompletelyStarted();
        }
    }

    std::lock_guard lock(shared->mutex);
    chassert(global_context.lock().get() == this);
    chassert(!shared->is_server_completely_started);
    chassert(getApplicationType() == ApplicationType::SERVER);
    shared->is_server_completely_started = true;
}

ClusterFunctionReadTaskCallback Context::getClusterFunctionReadTaskCallback() const
{
    if (!next_task_callback.has_value())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Next task callback is not set for query {}", getInitialQueryId());
    return next_task_callback.value();
}


void Context::setClusterFunctionReadTaskCallback(ClusterFunctionReadTaskCallback && callback)
{
    next_task_callback = callback;
}


bool Context::hasClusterFunctionReadTaskCallback() const
{
    return next_task_callback.has_value();
}


MergeTreeReadTaskCallback Context::getMergeTreeReadTaskCallback() const
{
    if (!merge_tree_read_task_callback.has_value())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Next task callback for is not set for query {}", getInitialQueryId());

    return merge_tree_read_task_callback.value();
}

void Context::setMergeTreeReadTaskCallback(MergeTreeReadTaskCallback && callback)
{
    merge_tree_read_task_callback = callback;
}

bool Context::hasMergeTreeAllRangesCallback() const
{
    return merge_tree_all_ranges_callback.has_value();
}

MergeTreeAllRangesCallback Context::getMergeTreeAllRangesCallback() const
{
    if (!merge_tree_all_ranges_callback.has_value())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Next task callback is not set for query with id: {}", getInitialQueryId());

    return merge_tree_all_ranges_callback.value();
}


void Context::setMergeTreeAllRangesCallback(MergeTreeAllRangesCallback && callback)
{
    merge_tree_all_ranges_callback = callback;
}

BlockMarshallingCallback Context::getBlockMarshallingCallback() const
{
    return block_marshalling_callback;
}

void Context::setBlockMarshallingCallback(BlockMarshallingCallback && callback)
{
    block_marshalling_callback = std::move(callback);
}

void Context::setParallelReplicasGroupUUID(UUID uuid)
{
    parallel_replicas_group_uuid = uuid;
}

UUID Context::getParallelReplicasGroupUUID() const
{
    return parallel_replicas_group_uuid;
}

AsynchronousInsertQueue * Context::tryGetAsynchronousInsertQueue() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->async_insert_queue.get();
}

void Context::setAsynchronousInsertQueue(const std::shared_ptr<AsynchronousInsertQueue> & ptr)
{
    AsynchronousInsertQueue::validateSettings(*settings, getLogger("Context"));

    std::lock_guard lock(shared->mutex);

    if (std::chrono::milliseconds(getSettingsRef()[Setting::async_insert_poll_timeout_ms].totalMilliseconds()) == std::chrono::milliseconds::zero())
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Setting async_insert_poll_timeout_ms can't be zero");

    shared->async_insert_queue = ptr;
}

void Context::initializeBackgroundExecutorsIfNeeded()
{
    std::lock_guard lock(shared->background_executors_mutex);

    if (shared->are_background_executors_initialized)
        return;

    const ServerSettings & server_settings = shared->server_settings;
    size_t background_pool_size = server_settings[ServerSetting::background_pool_size];
    auto background_merges_mutations_concurrency_ratio = server_settings[ServerSetting::background_merges_mutations_concurrency_ratio];

    /// On low-memory systems, limit concurrent merges to avoid OOM.
    /// Each merge can use 40-80 MiB; with the default pool_size=16 and ratio=2,
    /// 32 concurrent merges would need 1.3-2.6 GiB just for merge buffers.
    /// Only apply this cap when the user hasn't explicitly configured `background_pool_size`.
    bool background_pool_auto_lowered = false;
    size_t available_memory = getMemoryAmount();
    if (available_memory > 0 && available_memory < (4uz << 30)
        && !server_settings[ServerSetting::background_pool_size].changed)
    {
        size_t max_pool = std::max<size_t>(1, available_memory / (1uz << 30)); /// 1 per GiB
        if (background_pool_size > max_pool)
        {
            LOG_INFO(getLogger("Context"),
                "Lowered background_pool_size from {} to {} because the system has limited RAM ({})",
                background_pool_size, max_pool, formatReadableSizeWithBinarySuffix(available_memory));
            background_pool_size = max_pool;
            /// Clamp the concurrency ratio to at most 1 to avoid increasing it beyond what the user configured.
            if (!server_settings[ServerSetting::background_merges_mutations_concurrency_ratio].changed)
                background_merges_mutations_concurrency_ratio = std::min(static_cast<float>(background_merges_mutations_concurrency_ratio), 1.0f);
            background_pool_auto_lowered = true;
            /// Update shared settings so the MergeTree sanity check sees the lowered values.
            /// Writes to shared->server_settings must be synchronized with other readers via shared->mutex.
            {
                std::lock_guard shared_lock(shared->mutex);
                shared->server_settings.set("background_pool_size", max_pool);
                shared->server_settings.set("background_merges_mutations_concurrency_ratio", static_cast<double>(background_merges_mutations_concurrency_ratio));
                shared->background_pool_auto_lowered = true;
            }
        }
    }
    size_t background_pool_max_tasks_count = static_cast<size_t>(static_cast<double>(background_pool_size) * static_cast<double>(background_merges_mutations_concurrency_ratio));
    /// After auto-lowering, a small `background_pool_size` combined with a user-configured
    /// fractional `background_merges_mutations_concurrency_ratio` (e.g. `1 * 0.5 = 0`) can
    /// produce zero task count, which fails the `MergeTreeBackgroundExecutor` startup check.
    /// Clamp to at least 1 in the auto-lowered path so the server can still start.
    if (background_pool_auto_lowered && background_pool_max_tasks_count == 0)
        background_pool_max_tasks_count = 1;
    String background_merges_mutations_scheduling_policy = server_settings[ServerSetting::background_merges_mutations_scheduling_policy];
    size_t background_move_pool_size = server_settings[ServerSetting::background_move_pool_size];
    size_t background_fetches_pool_size = server_settings[ServerSetting::background_fetches_pool_size];
    size_t background_common_pool_size = server_settings[ServerSetting::background_common_pool_size];

    /// With this executor we can execute more tasks than threads we have
    shared->merge_mutate_executor = std::make_shared<MergeMutateBackgroundExecutor>
    (
        ThreadName::MERGE_MUTATE,
        /*max_threads_count*/background_pool_size,
        /*max_tasks_count*/background_pool_max_tasks_count,
        CurrentMetrics::BackgroundMergesAndMutationsPoolTask,
        CurrentMetrics::BackgroundMergesAndMutationsPoolSize,
        ProfileEvents::MergeMutateBackgroundExecutorTaskExecuteStepMicroseconds,
        ProfileEvents::MergeMutateBackgroundExecutorTaskCancelMicroseconds,
        ProfileEvents::MergeMutateBackgroundExecutorTaskResetMicroseconds,
        ProfileEvents::MergeMutateBackgroundExecutorWaitMicroseconds,
        background_merges_mutations_scheduling_policy
    );
    LOG_INFO(shared->log, "Initialized background executor for merges and mutations with num_threads={}, num_tasks={}, scheduling_policy={}",
        background_pool_size, background_pool_max_tasks_count, background_merges_mutations_scheduling_policy);

    shared->moves_executor = std::make_shared<OrdinaryBackgroundExecutor>
    (
        ThreadName::MERGETREE_MOVE,
        background_move_pool_size,
        background_move_pool_size,
        CurrentMetrics::BackgroundMovePoolTask,
        CurrentMetrics::BackgroundMovePoolSize,
        ProfileEvents::MoveBackgroundExecutorTaskExecuteStepMicroseconds,
        ProfileEvents::MoveBackgroundExecutorTaskCancelMicroseconds,
        ProfileEvents::MoveBackgroundExecutorTaskResetMicroseconds,
        ProfileEvents::MoveBackgroundExecutorWaitMicroseconds
    );
    LOG_INFO(shared->log, "Initialized background executor for move operations with num_threads={}, num_tasks={}", background_move_pool_size, background_move_pool_size);

    shared->fetch_executor = std::make_shared<OrdinaryBackgroundExecutor>
    (
        ThreadName::MERGETREE_FETCH,
        background_fetches_pool_size,
        background_fetches_pool_size,
        CurrentMetrics::BackgroundFetchesPoolTask,
        CurrentMetrics::BackgroundFetchesPoolSize,
        ProfileEvents::FetchBackgroundExecutorTaskExecuteStepMicroseconds,
        ProfileEvents::FetchBackgroundExecutorTaskCancelMicroseconds,
        ProfileEvents::FetchBackgroundExecutorTaskResetMicroseconds,
        ProfileEvents::FetchBackgroundExecutorWaitMicroseconds
    );
    LOG_INFO(shared->log, "Initialized background executor for fetches with num_threads={}, num_tasks={}", background_fetches_pool_size, background_fetches_pool_size);

    shared->common_executor = std::make_shared<OrdinaryBackgroundExecutor>
    (
        ThreadName::MERGETREE_COMMON,
        background_common_pool_size,
        background_common_pool_size,
        CurrentMetrics::BackgroundCommonPoolTask,
        CurrentMetrics::BackgroundCommonPoolSize,
        ProfileEvents::CommonBackgroundExecutorTaskExecuteStepMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskCancelMicroseconds,
        ProfileEvents::CommonBackgroundExecutorTaskResetMicroseconds,
        ProfileEvents::CommonBackgroundExecutorWaitMicroseconds
    );
    LOG_INFO(shared->log, "Initialized background executor for common operations (e.g. clearing old parts) with num_threads={}, num_tasks={}", background_common_pool_size, background_common_pool_size);

    shared->are_background_executors_initialized = true;
}

bool Context::areBackgroundExecutorsInitialized() const
{
    SharedLockGuard lock(shared->background_executors_mutex);
    return shared->are_background_executors_initialized;
}

bool Context::wasBackgroundPoolAutoLowered() const
{
    SharedLockGuard lock(shared->mutex);
    return shared->background_pool_auto_lowered;
}

MergeMutateBackgroundExecutorPtr Context::getMergeMutateExecutor() const
{
    SharedLockGuard lock(shared->background_executors_mutex);
    return shared->merge_mutate_executor;
}

OrdinaryBackgroundExecutorPtr Context::getMovesExecutor() const
{
    SharedLockGuard lock(shared->background_executors_mutex);
    return shared->moves_executor;
}

OrdinaryBackgroundExecutorPtr Context::getFetchesExecutor() const
{
    SharedLockGuard lock(shared->background_executors_mutex);
    return shared->fetch_executor;
}

OrdinaryBackgroundExecutorPtr Context::getCommonExecutor() const
{
    SharedLockGuard lock(shared->background_executors_mutex);
    return shared->common_executor;
}

StatelessWorkersProviderPtr Context::getStatelessWorkersProvider() const
{
    auto query_context_ptr = getQueryContext();
    std::lock_guard lock(query_context_ptr->stateless_worker_allocation_mutex);
    if (!query_context_ptr->stateless_worker_provider)
    {
        auto provider = query_context_ptr->getStatelessWorkersProvider(
            query_context_ptr->getSettingsRef()[Setting::distributed_plan_worker_cluster]);
        String log_name = StatelessWorkersProviderRegistry::getClusterLogName(getConfigRefSlow(), provider->getClusterName());
        /// Taken one time, so that the planning and the allocation of the query see the same workers.
        if (auto query_snapshot = provider->tryGetQuerySnapshot())
            provider = std::move(query_snapshot);
        query_context_ptr->stateless_worker_provider = std::move(provider);
        query_context_ptr->stateless_worker_cluster_log_name = std::move(log_name);
    }
    return query_context_ptr->stateless_worker_provider;
}

StatelessWorkerAllocationPtr Context::getOrCreateStatelessWorkerAllocation() const
{
    /// Sized from the query context's settings, as planning is, so a subquery's `SETTINGS` cannot change it.
    auto query_context_ptr = getQueryContext();

    /// Resolve the provider before locking (it takes the same mutex).
    auto provider = query_context_ptr->getStatelessWorkersProvider();

    /// Held across the blocking allocation: a concurrent caller waits, then reuses the stored handle.
    std::lock_guard lock(query_context_ptr->stateless_worker_allocation_mutex);
    if (!query_context_ptr->stateless_worker_allocation)
    {
        const auto & settings = query_context_ptr->getSettingsRef();
        UInt64 workers_num = settings[Setting::distributed_plan_workers_num];
        /// The plans are built for at most this many nodes, so `TaskToHostMap` uses no more workers.
        if (const size_t node_count = getCascadesClusterNodeCountParam(query_context_ptr); node_count > 0)
            workers_num = std::min<UInt64>(workers_num, node_count);
        query_context_ptr->stateless_worker_allocation
            = provider->allocate(workers_num, settings[Setting::distributed_plan_workers_provisioning_timeout_ms]);
    }
    return query_context_ptr->stateless_worker_allocation;
}

String Context::getStatelessWorkerClusterForQueryLog() const
{
    auto query_context_ptr = query_context.lock();
    if (!query_context_ptr)
        return {};

    std::lock_guard lock(query_context_ptr->stateless_worker_allocation_mutex);
    if (!query_context_ptr->stateless_worker_allocation)
        return {};

    return query_context_ptr->stateless_worker_cluster_log_name;
}

StatelessWorkersProviderRegistryPtr Context::getStatelessWorkersProviderRegistry() const
{
    std::lock_guard lock(shared->stateless_worker_provider_mutex);
    if (!shared->stateless_workers_registry)
        shared->stateless_workers_registry = std::make_shared<StatelessWorkersProviderRegistry>();
    return shared->stateless_workers_registry;
}

StatelessWorkersProviderPtr Context::getStatelessWorkersProvider(const String & cluster_name) const
{
    return getStatelessWorkersProviderRegistry()->getProvider(cluster_name);
}

void Context::reloadStatelessWorkersConfig(const Poco::Util::AbstractConfiguration & config) const
{
    getStatelessWorkersProviderRegistry()->reloadConfig(config);
}

IAsynchronousReader & Context::getThreadPoolReader(FilesystemReaderType type) const
{
    callOnce(
        shared->readers_initialized,
        [&]
        {
            const auto & server_settings = getServerSettings();
            shared->asynchronous_remote_fs_reader
                = createThreadPoolReader(FilesystemReaderType::ASYNCHRONOUS_REMOTE_FS_READER, server_settings);
            shared->asynchronous_local_fs_reader
                = createThreadPoolReader(FilesystemReaderType::ASYNCHRONOUS_LOCAL_FS_READER, server_settings);
            shared->synchronous_local_fs_reader
                = createThreadPoolReader(FilesystemReaderType::SYNCHRONOUS_LOCAL_FS_READER, server_settings);
        });

    switch (type)
    {
        case FilesystemReaderType::ASYNCHRONOUS_REMOTE_FS_READER:
            return *shared->asynchronous_remote_fs_reader;
        case FilesystemReaderType::ASYNCHRONOUS_LOCAL_FS_READER:
            return *shared->asynchronous_local_fs_reader;
        case FilesystemReaderType::SYNCHRONOUS_LOCAL_FS_READER:
            return *shared->synchronous_local_fs_reader;
    }
}

#if USE_LIBURING
IOUringReader & Context::getIOUringReader() const
{
    callOnce(shared->io_uring_reader_initialized, [&] {
        shared->io_uring_reader = createIOUringReader();
    });

    return *shared->io_uring_reader;
}
#endif

ThreadPool & Context::getThreadPoolWriter() const
{
    callOnce(shared->threadpool_writer_initialized, [&] {
        auto pool_size = shared->server_settings[ServerSetting::threadpool_writer_pool_size];
        auto queue_size = shared->server_settings[ServerSetting::threadpool_writer_queue_size];

        shared->threadpool_writer = std::make_unique<ThreadPool>(
            CurrentMetrics::IOWriterThreads, CurrentMetrics::IOWriterThreadsActive, CurrentMetrics::IOWriterThreadsScheduled, pool_size, pool_size, queue_size);
    });

    return *shared->threadpool_writer;
}

std::shared_ptr<LongConnectionLimit> Context::getLongConnectionLimit() const
{
    callOnce(shared->long_connection_limit_initialized, [&]
    {
        const auto & server_settings = getServerSettings();
        shared->long_connection_limit
            = std::make_shared<LongConnectionLimit>(server_settings[ServerSetting::max_remote_read_connections]);
    });
    return shared->long_connection_limit;
}

void Context::reloadLongConnectionLimitConfig(size_t max_remote_read_connections) const
{
    /// Routed through `getLongConnectionLimit` so there is a single creation path and a first use
    /// racing a reload can never both construct the limit.
    getLongConnectionLimit()->setCapacity(max_remote_read_connections);
}

ReadSettings Context::getReadSettings() const
{
    ReadSettings res;

    /// This mutex cannot be upgraded and the throttler getters below re-enter it exclusively, so it is
    /// released as soon as the settings have been copied; nothing after the unlock reads `settings_ref`.
    SharedLockGuard lock(mutex);
    const auto & settings_ref = getSettingsRef();

    std::string_view read_method_str = getSettingsRef()[Setting::local_filesystem_read_method].value;

    if (auto opt_method = magic_enum::enum_cast<LocalFSReadMethod>(read_method_str))
        res.local_fs_settings.method = *opt_method;
    else
        throw Exception(ErrorCodes::UNKNOWN_READ_METHOD, "Unknown read method '{}' for local filesystem", read_method_str);

    read_method_str = getSettingsRef()[Setting::remote_filesystem_read_method].value;

    if (auto opt_method = magic_enum::enum_cast<RemoteFSReadMethod>(read_method_str))
        res.remote_fs_settings.method = *opt_method;
    else
        throw Exception(ErrorCodes::UNKNOWN_READ_METHOD, "Unknown read method '{}' for remote filesystem", read_method_str);

    res.local_fs_settings.prefetch = settings_ref[Setting::local_filesystem_read_prefetch];
    res.remote_fs_settings.prefetch = settings_ref[Setting::remote_filesystem_read_prefetch];

    res.enable_filesystem_read_prefetches_log = settings_ref[Setting::enable_filesystem_read_prefetches_log];

    res.remote_fs_settings.max_backoff_ms = settings_ref[Setting::remote_fs_read_max_backoff_ms];
    res.remote_fs_settings.max_retries = settings_ref[Setting::remote_fs_read_backoff_max_tries];
    res.enable_filesystem_cache = settings_ref[Setting::enable_filesystem_cache];
    const bool bypass_filesystem_cache = settings_ref[Setting::read_from_filesystem_cache_if_exists_otherwise_bypass_cache];
    /// A variant of the bypass: readers without the temporary mode bypass the cache. The plain bypass wins.
    res.filesystem_cache_settings.cache_temporarily
        = !bypass_filesystem_cache && settings_ref[Setting::read_from_filesystem_cache_if_exists_otherwise_cache_temporarily];
    res.filesystem_cache_settings.read_if_exists_otherwise_bypass
        = bypass_filesystem_cache || res.filesystem_cache_settings.cache_temporarily;
    res.filesystem_cache_settings.enable_log = settings_ref[Setting::enable_filesystem_cache_log];
    res.filesystem_cache_settings.verbose_logging = settings_ref[Setting::filesystem_cache_verbose_logging];
    res.filesystem_cache_settings.segments_batch_size = settings_ref[Setting::filesystem_cache_segments_batch_size];
    res.filesystem_cache_settings.reserve_space_wait_lock_timeout_milliseconds
        = settings_ref[Setting::filesystem_cache_reserve_space_wait_lock_timeout_milliseconds];
    res.filesystem_cache_settings.wait_for_concurrent_download_timeout_milliseconds
        = settings_ref[Setting::filesystem_cache_wait_for_concurrent_download_timeout_milliseconds];
    res.filesystem_cache_settings.allow_background_download = settings_ref[Setting::filesystem_cache_allow_background_download];
    res.filesystem_cache_settings.allow_background_download_for_metadata_files_in_packed_storage
        = settings_ref[Setting::filesystem_cache_enable_background_download_for_metadata_files_in_packed_storage];
    res.filesystem_cache_settings.allow_background_download_during_fetch
        = settings_ref[Setting::filesystem_cache_enable_background_download_during_fetch];
    res.filesystem_cache_settings.prefer_bigger_buffer_size = settings_ref[Setting::filesystem_cache_prefer_bigger_buffer_size];

    if (settings_ref[Setting::filesystem_cache_boundary_alignment])
        res.filesystem_cache_settings.boundary_alignment = settings_ref[Setting::filesystem_cache_boundary_alignment];

    res.use_page_cache_for_disks_without_file_cache = settings_ref[Setting::use_page_cache_for_disks_without_file_cache];
    res.use_page_cache_with_distributed_cache = settings_ref[Setting::use_page_cache_with_distributed_cache];
    res.use_page_cache_for_local_disks = settings_ref[Setting::use_page_cache_for_local_disks];
    res.use_page_cache_for_object_storage = settings_ref[Setting::use_page_cache_for_object_storage];
    res.reader_executor.enabled = settings_ref[Setting::use_reader_executor];
    res.reader_executor.use_long_connections = settings_ref[Setting::reader_executor_use_long_connections];
    res.reader_executor.window_size = settings_ref[Setting::reader_executor_window_size];
    res.reader_executor.block_size = settings_ref[Setting::reader_executor_block_size];
    res.reader_executor.plan_look_ahead = settings_ref[Setting::reader_executor_plan_look_ahead];
    /// Below the floor the executor serves near-empty windows and stalls on tiny source reads; above
    /// the ceiling one reader holds that much in buffers and cache pins. One band for the three sizes
    /// keeps `plan_look_ahead >= block_size` satisfiable at every legal `block_size`.
    static constexpr UInt64 min_reader_executor_size = MIN_READER_EXECUTOR_SIZE;
    static constexpr UInt64 max_reader_executor_size = MAX_READER_EXECUTOR_SIZE;
    auto validate_reader_executor_size = [](std::string_view name, UInt64 value)
    {
        if (value < min_reader_executor_size)
            throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Invalid value {} for {}: must be at least {} bytes",
                value, name, min_reader_executor_size);
        if (value > max_reader_executor_size)
            throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Invalid value {} for {}: must be at most {} bytes",
                value, name, max_reader_executor_size);
    };
    validate_reader_executor_size("reader_executor_window_size", res.reader_executor.window_size);
    validate_reader_executor_size("reader_executor_block_size", res.reader_executor.block_size);
    validate_reader_executor_size("reader_executor_plan_look_ahead", res.reader_executor.plan_look_ahead);
    /// Looking ahead less than one source block is meaningless, so reject the combination rather than
    /// silently run at `block_size` and let the setting report a value the executor ignores.
    if (res.reader_executor.plan_look_ahead < res.reader_executor.block_size)
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
            "Invalid value {} for reader_executor_plan_look_ahead: must be at least reader_executor_block_size ({} bytes)",
            res.reader_executor.plan_look_ahead, res.reader_executor.block_size);
    /// The plan refills once half of it is left, so twice the window keeps a whole fetch resolved ahead.
    if (res.reader_executor.plan_look_ahead < 2 * res.reader_executor.window_size)
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
            "Invalid value {} for reader_executor_plan_look_ahead: must be at least twice reader_executor_window_size ({} bytes)",
            res.reader_executor.plan_look_ahead, res.reader_executor.window_size);
    res.reader_executor.min_bytes_for_seek = settings_ref[Setting::reader_executor_min_bytes_for_seek];
    res.reader_executor.max_tail_for_drain = settings_ref[Setting::reader_executor_max_tail_for_drain];
    res.page_cache_settings.read_if_exists_otherwise_bypass
        = settings_ref[Setting::read_from_page_cache_if_exists_otherwise_bypass_cache];
    res.page_cache_settings.random_eviction_for_tests = settings_ref[Setting::page_cache_inject_eviction];
    res.page_cache_settings.block_size = settings_ref[Setting::page_cache_block_size];
    res.page_cache_settings.lookahead_blocks = settings_ref[Setting::page_cache_lookahead_blocks];
    res.page_cache_settings.max_coalesced_bytes = settings_ref[Setting::page_cache_max_coalesced_bytes];

    res.remote_fs_settings.min_bytes_for_seek = getSettingsRef()[Setting::remote_read_min_bytes_for_seek];

    /// Zero read buffer will not make progress.
    if (!getSettingsRef()[Setting::max_read_buffer_size])
    {
        throw Exception(
            ErrorCodes::INVALID_SETTING_VALUE, "Invalid value '{}' for max_read_buffer_size", getSettingsRef()[Setting::max_read_buffer_size].value);
    }

    res.local_fs_settings.buffer_size
        = settings_ref[Setting::max_read_buffer_size_local_fs] ? settings_ref[Setting::max_read_buffer_size_local_fs] : settings_ref[Setting::max_read_buffer_size];
    res.remote_fs_settings.buffer_size
        = settings_ref[Setting::max_read_buffer_size_remote_fs] ? settings_ref[Setting::max_read_buffer_size_remote_fs] : settings_ref[Setting::max_read_buffer_size];
    res.remote_fs_settings.large_buffer_size = settings_ref[Setting::prefetch_buffer_size];
    res.local_fs_settings.direct_io_threshold = settings_ref[Setting::min_bytes_to_use_direct_io];
    res.local_fs_settings.mmap_threshold = settings_ref[Setting::min_bytes_to_use_mmap_io];
    res.priority = Priority{settings_ref[Setting::read_priority]};

    res.http_settings.max_tries = settings_ref[Setting::http_max_tries];
    res.http_settings.retry_initial_backoff_ms = settings_ref[Setting::http_retry_initial_backoff_ms];
    res.http_settings.retry_max_backoff_ms = settings_ref[Setting::http_retry_max_backoff_ms];
    res.http_settings.skip_not_found_url_for_globs = settings_ref[Setting::http_skip_not_found_url_for_globs];
    res.http_settings.make_head_request = settings_ref[Setting::http_make_head_request];
    res.http_settings.max_fields = settings_ref[Setting::http_max_fields];
    res.http_settings.max_field_name_size = settings_ref[Setting::http_max_field_name_size];
    res.http_settings.max_field_value_size = settings_ref[Setting::http_max_field_value_size];

    res.remote_fs_settings.enable_hdfs_pread = settings_ref[Setting::enable_hdfs_pread];
    res.remote_fs_settings.enable_blob_storage_log = settings_ref[Setting::enable_blob_storage_log_for_read_operations];

    res.read_through_distributed_cache = resolveReadThroughDistributedCache();
#if ENABLE_DISTRIBUTED_CACHE
    res.distributed_cache_settings.load(settings_ref);
    res.distributed_cache_settings.validate();
#endif

    /// Read here so that the throttler getters below do not have to take this lock again.
    const UInt64 remote_bandwidth = settings_ref[Setting::max_remote_read_network_bandwidth];
    const UInt64 local_bandwidth = settings_ref[Setting::max_local_read_bandwidth];

    lock.unlock();

    res.page_cache_settings.cache = getPageCache();
    res.local_fs_settings.mmap_cache = getMMappedFileCache().get();
    res.remote_throttler = getRemoteReadThrottler(remote_bandwidth);
    res.local_throttler = getLocalReadThrottler(local_bandwidth);

    return res;
}

WriteSettings Context::getWriteSettings() const
{
    WriteSettings res;

    /// The shared lock is released before the throttler getters, which take it exclusively.
    SharedLockGuard lock(mutex);
    const auto & settings_ref = getSettingsRef();

    res.enable_filesystem_cache_on_write_operations = settings_ref[Setting::enable_filesystem_cache_on_write_operations];
    res.enable_filesystem_cache_log = settings_ref[Setting::enable_filesystem_cache_log];
    res.throw_on_error_from_cache = settings_ref[Setting::throw_on_error_from_cache_on_write_operations];
    res.filesystem_cache_reserve_space_wait_lock_timeout_milliseconds
        = settings_ref[Setting::filesystem_cache_reserve_space_wait_lock_timeout_milliseconds];

    res.s3_allow_parallel_part_upload = settings_ref[Setting::s3_allow_parallel_part_upload];
    res.azure_allow_parallel_part_upload = settings_ref[Setting::azure_allow_parallel_part_upload];

    res.write_through_distributed_cache = resolveWriteThroughDistributedCache();
#if ENABLE_DISTRIBUTED_CACHE
    res.distributed_cache_settings.load(settings_ref);
#endif

    /// Read here so that the throttler getters below do not have to take this lock again.
    const UInt64 remote_bandwidth = settings_ref[Setting::max_remote_write_network_bandwidth];
    const UInt64 local_bandwidth = settings_ref[Setting::max_local_write_bandwidth];

    lock.unlock();

    res.remote_throttler = getRemoteWriteThrottler(remote_bandwidth);
    res.local_throttler = getLocalWriteThrottler(local_bandwidth);

    return res;
}

std::shared_ptr<AsyncReadCounters> Context::getAsyncReadCounters() const
{
    return async_read_counters;
}

QueryExecutionCountersPtr Context::getQueryExecutionCounters() const
{
    return query_execution_counters;
}

UInt64 Context::getAutomaticParallelReplicasMode(const Settings & settings_ref)
{
    if (settings_ref[Setting::allow_experimental_parallel_reading_from_replicas] >= 2)
        return 0;
    return settings_ref[Setting::automatic_parallel_replicas_mode];
}

UInt64 Context::getAutomaticParallelReplicasMode() const
{
    if (is_automatic_parallel_replicas_probe || getClientInfo().collaborate_with_initiator)
        return 0;
    return getAutomaticParallelReplicasMode(getSettingsRef());
}

bool Context::forcesPrimaryKey() const
{
    return getSettingsRef()[Setting::force_primary_key] && !is_automatic_parallel_replicas_probe;
}

bool Context::isParallelReplicasEnabled() const
{
    const auto & settings_ref = getSettingsRef();
    return settings_ref[Setting::allow_experimental_parallel_reading_from_replicas] > 0
        && !(settings_ref[Setting::parallel_replicas_mode] == ParallelReplicasMode::READ_TASKS
             && !getClientInfo().collaborate_with_initiator
             && getAutomaticParallelReplicasMode() != 0);
}

bool Context::canUseTaskBasedParallelReplicasImpl(bool ignore_automatic_parallel_replicas, bool ignore_transaction) const
{
    const auto & settings_ref = getSettingsRef();

    /// Only this server has the transaction of the query: other replicas would read without its snapshot. A query that
    /// does not use parallel replicas is not rejected by their checks either, also with `enable_parallel_replicas = 2`.
    return settings_ref[Setting::allow_experimental_parallel_reading_from_replicas] > 0
        && settings_ref[Setting::parallel_replicas_mode] == ParallelReplicasMode::READ_TASKS
        && (settings_ref[Setting::max_parallel_replicas] > 1
            || !settings_ref[Setting::parallel_replicas_prefer_local_replica])
        && (ignore_automatic_parallel_replicas || getAutomaticParallelReplicasMode() == 0)
        && (ignore_transaction || !merge_tree_transaction);
}

bool Context::mayUseTaskBasedParallelReplicas() const
{
    return canUseTaskBasedParallelReplicasImpl(/*ignore_automatic_parallel_replicas=*/true)
        && !getSettingsRef()[Setting::cluster_for_parallel_replicas].value.empty();
}

bool Context::canUseTaskBasedParallelReplicas() const
{
    /// A follower's own automatic mode can differ from the initiator's, e.g. `allow_feature_tier` drops the shipped change.
    return canUseTaskBasedParallelReplicasImpl(/*ignore_automatic_parallel_replicas=*/getClientInfo().collaborate_with_initiator);
}

bool Context::canReplaceClusterEngineWithClusterVariant() const
{
    const auto & settings_ref = getSettingsRef();
    /// A replica matches `additional_table_filters` by the table name or alias in the query it receives, and the shipped
    /// query renames the table expression (`__table1`), so the replica would silently read unfiltered data.
    /// `serialize_query_plan` does not help here: cluster engines ship the query text, not the plan.
    return !settings_ref[Setting::cluster_for_parallel_replicas].value.empty()
        && settings_ref[Setting::parallel_replicas_for_cluster_engines]
        && canUseTaskBasedParallelReplicasImpl(/*ignore_automatic_parallel_replicas=*/true)
        && settings_ref[Setting::additional_table_filters].value.empty()
        && !isDistributed();
}

bool Context::canUseParallelReplicasOnInitiatorImpl(bool ignore_transaction) const
{
    const bool collaborate_with_initiator = getClientInfo().collaborate_with_initiator;
    return canUseTaskBasedParallelReplicasImpl(/*ignore_automatic_parallel_replicas=*/collaborate_with_initiator, ignore_transaction)
        && !collaborate_with_initiator
        && (!is_sql_security_overridden_body || getSettingsRef()[Setting::parallel_replicas_plan_based]);
}

bool Context::canUseParallelReplicasOnInitiator() const
{
    return canUseParallelReplicasOnInitiatorImpl(/*ignore_transaction=*/false);
}

bool Context::canUseParallelReplicasOnInitiatorIgnoringTransaction() const
{
    return canUseParallelReplicasOnInitiatorImpl(/*ignore_transaction=*/true);
}

bool Context::canUseParallelReplicasOnFollower() const
{
    return canUseTaskBasedParallelReplicas() && getClientInfo().collaborate_with_initiator;
}

bool Context::canUseParallelReplicasCustomKey() const
{
    const auto & settings_ref = getSettingsRef();

    const bool has_enough_servers = settings_ref[Setting::max_parallel_replicas] > 1;
    const bool parallel_replicas_enabled = settings_ref[Setting::allow_experimental_parallel_reading_from_replicas] > 0;
    const bool is_parallel_replicas_with_custom_key =
        settings_ref[Setting::parallel_replicas_mode] == ParallelReplicasMode::CUSTOM_KEY_SAMPLING ||
        settings_ref[Setting::parallel_replicas_mode] == ParallelReplicasMode::CUSTOM_KEY_RANGE;

    return has_enough_servers && parallel_replicas_enabled && is_parallel_replicas_with_custom_key;
}

bool Context::canUseParallelReplicasCustomKeyForCluster(const Cluster & cluster) const
{
    return canUseParallelReplicasCustomKey() && cluster.getShardCount() == 1 && cluster.getShardsInfo()[0].getAllNodeCount() > 1
        && !is_sql_security_overridden_body && !merge_tree_transaction;
}

bool Context::canUseOffsetParallelReplicas() const
{
    const auto & settings_ref = getSettingsRef();

    /**
     * Offset parallel replicas algorithm is not only the one which relies on native SAMPLING KEY,
     * but also those which rely on customer-provided "custom" key.
     * We combine them together into one group for convenience.
     */
    const bool has_enough_servers = settings_ref[Setting::max_parallel_replicas] > 1;
    const bool parallel_replicas_enabled = settings_ref[Setting::allow_experimental_parallel_reading_from_replicas] > 0;
    const bool is_parallel_replicas_with_custom_key_or_native_sampling_key =
        settings_ref[Setting::parallel_replicas_mode] == ParallelReplicasMode::SAMPLING_KEY ||
        settings_ref[Setting::parallel_replicas_mode] == ParallelReplicasMode::CUSTOM_KEY_SAMPLING ||
        settings_ref[Setting::parallel_replicas_mode] == ParallelReplicasMode::CUSTOM_KEY_RANGE;
    return offset_parallel_replicas_enabled &&
           has_enough_servers &&
           parallel_replicas_enabled &&
           is_parallel_replicas_with_custom_key_or_native_sampling_key;
}

void Context::restrictParallelReplicasInSQLSecurityOverriddenBody()
{
    chassert(is_sql_security_overridden_body);

    /// The body is read locally unless plan-based parallel replicas ship its already resolved plan, see `canUseParallelReplicasOnInitiator`.
    /// Turn the other modes off in the body itself, so that the checks rejecting what parallel replicas do not support
    /// (`FINAL`, `JOIN` with a custom key, ...) do not fire for a body that does not use them.
    /// A follower keeps task-based parallel replicas to read its part.
    if (getClientInfo().collaborate_with_initiator)
        return;

    const auto & settings_ref = getSettingsRef();

    /// A `sampling_key` follower reads the slice it is assigned by `parallel_replicas_count` / `parallel_replica_offset`.
    /// Without the setting it would read the whole table, and the result would be multiplied by the number of replicas.
    /// The body cannot fan out on its own: `updateSettingsAndClientInfoForCluster` keeps only the assigned slice for its shards.
    if (isSamplingKeyParallelReplicasFollower())
        return;

    if (!settings_ref[Setting::parallel_replicas_custom_key].value.empty())
    {
        setSetting("allow_experimental_parallel_reading_from_replicas", Field(0));
        setSetting("parallel_replicas_custom_key", String{});
    }

    if (settings_ref[Setting::allow_experimental_parallel_reading_from_replicas] > 0
        && !(canUseTaskBasedParallelReplicas() && settings_ref[Setting::parallel_replicas_plan_based]))
        setSetting("allow_experimental_parallel_reading_from_replicas", Field(0));
}

bool Context::isSamplingKeyParallelReplicasFollower() const
{
    const auto & settings_ref = getSettingsRef();
    return getClientInfo().query_kind == ClientInfo::QueryKind::SECONDARY_QUERY
        && settings_ref[Setting::allow_experimental_parallel_reading_from_replicas] > 0
        && settings_ref[Setting::parallel_replicas_mode] == ParallelReplicasMode::SAMPLING_KEY
        && settings_ref[Setting::parallel_replicas_count] > 1;
}

void Context::disableOffsetParallelReplicas()
{
    offset_parallel_replicas_enabled = false;
}

ClusterPtr Context::getClusterForParallelReplicas() const
{
    const auto & settings_ref = getSettingsRef();
    /// check cluster for parallel replicas
    if (settings_ref[Setting::cluster_for_parallel_replicas].value.empty())
        throw Exception(
            ErrorCodes::CLUSTER_DOESNT_EXIST,
            "Reading in parallel from replicas is enabled but cluster to execute query is not provided. Please set "
            "'cluster_for_parallel_replicas' setting");

    return getCluster(settings_ref[Setting::cluster_for_parallel_replicas]);
}

void Context::setPreparedSetsCache(const PreparedSetsCachePtr & cache)
{
    prepared_sets_cache = cache;
}

PreparedSetsCachePtr Context::getPreparedSetsCache() const
{
    return prepared_sets_cache;
}

ReverseLookupCache & Context::getReverseLookupCache() const
{
    auto query_context = getQueryContext();

    const auto & settings_ref = getSettingsRef();

    std::lock_guard<ContextSharedMutex> lock(query_context->mutex);
    if (!query_context->reverse_lookup_cache)
    {
        query_context->reverse_lookup_cache = std::make_shared<ReverseLookupCache>(
            "LRU",
            CurrentMetrics::end(),
            CurrentMetrics::end(),
            settings_ref[Setting::max_reverse_dictionary_lookup_cache_size_bytes],
            ReverseLookupCache::NO_MAX_COUNT,
            ReverseLookupCache::DEFAULT_SIZE_RATIO);
    }
    return *query_context->reverse_lookup_cache;
}

FormatEncodingRunnerPtr Context::getFormatEncodingRunner() const
{
    auto query_context = getQueryContext();

    std::lock_guard<ContextSharedMutex> lock(query_context->mutex);
    auto runner = query_context->format_encoding_runner.lock();
    if (!runner)
    {
        runner = std::make_shared<FormatEncodingRunner>(query_context->getSettingsRef());
        query_context->format_encoding_runner = runner;
    }
    return runner;
}

AIQuotaTrackerPtr Context::getAIQuotaTracker() const
{
    auto query_context = getQueryContext();

    const auto & settings_ref = query_context->getSettingsRef();

    std::lock_guard<ContextSharedMutex> lock(query_context->mutex);
    if (!query_context->ai_quota_tracker)
    {
        query_context->ai_quota_tracker = std::make_shared<AIQuotaTracker>(
            settings_ref[Setting::ai_function_max_input_tokens_per_query],
            settings_ref[Setting::ai_function_max_output_tokens_per_query],
            settings_ref[Setting::ai_function_max_api_calls_per_query],
            settings_ref[Setting::ai_function_throw_on_quota_exceeded],
            query_context->process_list_elem);
    }
    return query_context->ai_quota_tracker;
}

void Context::setRuntimeFilterLookup(const RuntimeFilterLookupPtr & filter_lookup)
{
    runtime_filter_lookup = filter_lookup;
}

RuntimeFilterLookupPtr Context::getRuntimeFilterLookup() const
{
    return runtime_filter_lookup;
}

ColumnsCacheWriteBudgetPtr Context::getColumnsCacheWriteBudget() const
{
    return columns_cache_write_budget;
}

const QueryMaxThreadsSnapshotPtr & Context::getQueryMaxThreadsSnapshot() const
{
    return query_max_threads_snapshot;
}

void Context::shareQueryMaxThreadsSnapshot(const Context & from)
{
    if (from.query_max_threads_snapshot)
        query_max_threads_snapshot = from.query_max_threads_snapshot;
}

UInt64 Context::getClientProtocolVersion() const
{
    return client_protocol_version;
}

void Context::setClientProtocolVersion(UInt64 version)
{
    client_protocol_version = version;
}

void Context::setPartitionIdToMaxBlock(const UUID & table_uuid, PartitionIdToMaxBlockPtr partitions)
{
    partition_id_to_max_block[table_uuid] = std::move(partitions);
}

PartitionIdToMaxBlockPtr Context::getPartitionIdToMaxBlock(const UUID & table_uuid) const
{
    auto it = partition_id_to_max_block.find(table_uuid);
    return it != partition_id_to_max_block.end() ? it->second : nullptr;
}

void Context::setPinnedStorageSnapshot(const UUID & table_uuid, StorageSnapshotPtr snapshot)
{
    pinned_storage_snapshots[table_uuid] = std::move(snapshot);
}

StorageSnapshotPtr Context::getPinnedStorageSnapshot(const UUID & table_uuid) const
{
    /// The population's reads run under contexts derived from the query context, not under the context the
    /// pin was set on, so the query context is consulted too.
    if (auto it = pinned_storage_snapshots.find(table_uuid); it != pinned_storage_snapshots.end())
        return it->second;
    if (!hasQueryContext())
        return nullptr;
    const auto & query_pins = getQueryContext()->pinned_storage_snapshots;
    auto it = query_pins.find(table_uuid);
    return it != query_pins.end() ? it->second : nullptr;
}

const ServerSettings & Context::getServerSettings() const
{
    return shared->server_settings;
}

void Context::enablePlanLogCapture(const CollectedStatistics & collected)
{
    query_plan_log_capture = std::make_shared<QueryPlanLogCapture>(collected);
    setJoinAnalyzeMode(collected.join_matches ? JoinAnalyzeMode::Exact : JoinAnalyzeMode::Derived);
}

QueryPlanLogCapturePtr Context::getPlanLogCapture() const
{
    if (!hasQueryContext())
        return nullptr;
    return getQueryContext()->query_plan_log_capture;
}

ServerSettings Context::getServerSettingsCopy() const
{
    /// Synchronize with the runtime writers of `shared->server_settings`
    /// (e.g. `setS3QueueDisableStreaming`), which write under `shared->mutex`.
    SharedLockGuard lock(shared->mutex);
    return shared->server_settings;
}

uint64_t HTTPContext::getMaxHstsAge() const
{
    return context->getSettingsRef()[Setting::hsts_max_age];
}

    uint64_t HTTPContext::getMaxUriSize() const
{
    return context->getSettingsRef()[Setting::http_max_uri_size];
}

uint64_t HTTPContext::getMaxFields() const
{
    return context->getSettingsRef()[Setting::http_max_fields];
}

uint64_t HTTPContext::getMaxFieldNameSize() const
{
    return context->getSettingsRef()[Setting::http_max_field_name_size];
}

uint64_t HTTPContext::getMaxFieldValueSize() const
{
    return context->getSettingsRef()[Setting::http_max_field_value_size];
}

uint64_t HTTPContext::getMaxRequestHeaderSize() const
{
    return context->getSettingsRef()[Setting::http_max_request_header_size];
}

Poco::Timespan HTTPContext::getHeadersReadTimeout() const
{
    return context->getSettingsRef()[Setting::http_headers_read_timeout];
}

Poco::Timespan HTTPContext::getReceiveTimeout() const
{
    return context->getSettingsRef()[Setting::http_receive_timeout];
}

Poco::Timespan HTTPContext::getSendTimeout() const
{
    return context->getSettingsRef()[Setting::http_send_timeout];
}

}
