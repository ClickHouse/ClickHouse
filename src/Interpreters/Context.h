#pragma once

#include <base/types.h>
#include <Common/CopyPolicy.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Access/QueryPrivilegesInfo.h>
#include <Access/Common/SQLSecurityDefs.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Core/Block_fwd.h>
#include <Core/InsertProfileEventsSource.h>
#include <Core/Joins.h>
#include <Common/Exception.h>
#include <Common/MultiVersion.h>
#include <Common/ThreadPool_fwd.h>
#include <Common/IThrottler.h>
#include <Common/SettingSource.h>
#include <Common/SharedMutex.h>
#include <Common/SharedMutexHelper.h>
#include <Common/StopToken.h>
#include <Core/UUID.h>
#include <Core/Defines.h>
#include <Core/Names.h>
#include <base/unit.h>
#include <IO/ReadSettings.h>
#include <IO/DistributedCachePoolBehaviourOnLimit.h>
#include <IO/WriteSettings.h>
#include <Disks/IO/getThreadPoolReader.h>
#include <Interpreters/ClientInfo.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/StorageID.h>
#include <Interpreters/DistributedPlanLocalObject.h>
#include <Interpreters/MergeTreeTransactionHolder.h>
#include <Parsers/IAST_fwd.h>
#include <Server/HTTP/HTTPContext.h>
#include <Storages/IStorage_fwd.h>
#include <Backups/BackupsInMemoryHolder.h>
#include <Server/StatelessWorker/StatelessWorkerAllocation_fwd.h>

#include <Poco/AutoPtr.h>

#include "config.h"

#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>


namespace Poco::Net
{
class IPAddress;
class SocketAddress;
}

namespace Poco::Util
{
class AbstractConfiguration;
}

namespace zkutil
{
    class ZooKeeper;
    using ZooKeeperPtr = std::shared_ptr<ZooKeeper>;
}
namespace Coordination
{
    struct Request;
    using RequestPtr = std::shared_ptr<Request>;
    using Requests = std::vector<RequestPtr>;
}

struct OvercommitTracker;

namespace DB
{

struct FormatSettings;
struct CollectedStatistics;
class ASTSelectQuery;

class SystemLogs;
class DirectoryWatchReactor;

class ColumnsDescription;
struct ContextSharedPart;
class ContextAccess;
class ContextAccessWrapper;
class Field;
struct User;
struct TLSConnectionParameters;
struct IAccessEntity;
using UserPtr = std::shared_ptr<const User>;
struct SettingsProfilesInfo;
struct EnabledRolesInfo;
struct RowPolicyFilter;
using RowPolicyFilterPtr = std::shared_ptr<const RowPolicyFilter>;
class EnabledQuota;
struct QuotaUsage;
class AccessFlags;
struct AccessRightsElement;
class AccessRightsElements;
enum class RowPolicyFilterType : uint8_t;
struct RolesOrUsersSet;
class EmbeddedDictionaries;
class ExternalDictionariesLoader;
class ExternalUserDefinedExecutableFunctionsLoader;
class IUserDefinedSQLObjectsStorage;
class IWorkloadEntityStorage;
class InterserverCredentials;
using InterserverCredentialsPtr = std::shared_ptr<const InterserverCredentials>;
class InterserverIOHandler;
class AsynchronousMetrics;
class MergeList;
class MovesList;
class ReplicatedFetchList;
class RefreshSet;
class Cluster;
class IStatelessWorkersProvider;
using StatelessWorkersProviderPtr = std::shared_ptr<IStatelessWorkersProvider>;
class StatelessWorkersProviderRegistry;
class Compiler;
class MarkCache;
class UniqueKeyIndexCache;
class DeleteBitmapCache;
class UniqueKeySSTReaderCache;
class PrimaryIndexCache;
class StatisticsCache;
class PageCache;
class MMappedFileCache;
class UncompressedCache;
class ColumnsCache;
using ColumnsCachePtr = std::shared_ptr<ColumnsCache>;
struct ColumnsCacheWriteBudget;
using ColumnsCacheWriteBudgetPtr = std::shared_ptr<ColumnsCacheWriteBudget>;
class QueryMaxThreadsSnapshot;
using QueryMaxThreadsSnapshotPtr = std::shared_ptr<QueryMaxThreadsSnapshot>;
class IcebergMetadataFilesCache;
class PaimonMetadataFilesCache;
class ParquetMetadataCache;
namespace Vortex
{
class VortexMetadataCache;
}
#if USE_GPU
namespace GPU
{
class GPUDevice;
}
#endif
class VectorSimilarityIndexCache;
class TextIndexTokensCache;
class TextIndexHeaderCache;
class TextIndexPostingsCache;
class ProcessList;
class QueryFoldedConstantsCache;
class QueryStatus;
using QueryStatusPtr = std::shared_ptr<QueryStatus>;
class Macros;
struct Progress;
struct FileProgress;
class Clusters;
class QueryResultCache;
class QueryConditionCache;
class IQueryConditionCacheSink;
using QueryConditionCacheSinkPtr = std::shared_ptr<IQueryConditionCacheSink>;
class AICallResultCache;
class EncryptionHeaderCache;
class ISystemLog;
class QueryLog;
class QueryMetricLog;
class QueryThreadLog;
class QueryViewsLog;
class PartLog;
class BackgroundSchedulePoolLog;
class TextLog;
class TraceLog;
class MetricLog;
class TransposedMetricLog;
class AsynchronousMetricLog;
class OpenTelemetrySpanLog;
class ZooKeeperLog;
class ZooKeeperConnectionLog;
class AggregatedZooKeeperLog;
class IcebergMetadataLog;
class DeltaMetadataLog;
class PredicateStatisticsLog;
class SessionLog;
class BackupsWorker;
class TransactionsInfoLog;
class ProcessorsProfileLog;
class FilesystemCacheLog;
class DistributedCacheLog;
class DistributedCacheServerLog;
class FilesystemReadPrefetchesLog;
class ObjectStorageQueueLog;
class AsynchronousInsertLog;
class BackupLog;
class BlobStorageLog;
class DeadLetterQueue;
class HypotheticalObjectStore;
class SessionQueryIdsHistory;
class IAsynchronousReader;
class IOUringReader;
struct MergeTreeSettings;
struct DatabaseReplicatedSettings;
struct DistributedSettings;
struct InitialAllRangesAnnouncement;
struct InitialAllRangesAnnouncementResponse;
struct ParallelReadRequest;
struct ParallelReadResponse;
class S3SettingsByEndpoint;
class AzureSettingsByEndpoint;
class IDatabase;
class DDLWorker;
class ITableFunction;
using TableFunctionPtr = std::shared_ptr<ITableFunction>;
class Block;
/// An entry of the query scalar map: the scalar block plus whether it came from the client.
/// Defined in Context.cpp, where `Block` is complete; here `std::map` only needs the forward
/// declaration, the same way `Scalars` is a `std::map` over the forward-declared `Block`.
struct ScalarEntry;
class ActionLocksManager;
using ActionLocksManagerPtr = std::shared_ptr<ActionLocksManager>;
class ShellCommand;
class ICompressionCodec;
class AccessControl;
class GSSAcceptorContext;
struct Settings;
struct SettingChange;
class SettingsChanges;
struct NestedQuerySettings;
struct SettingsConstraintsAndProfileIDs;
struct AlterSettingsProfileElements;
class RemoteHostFilter;
class IDisk;
using DiskPtr = std::shared_ptr<IDisk>;
class DiskSelector;
using DiskSelectorPtr = std::shared_ptr<const DiskSelector>;
using DisksMap = std::map<String, DiskPtr, std::less<>>;
class IStoragePolicy;
using StoragePolicyPtr = std::shared_ptr<const IStoragePolicy>;
using StoragePoliciesMap = std::map<String, StoragePolicyPtr>;
class StoragePolicySelector;
using StoragePolicySelectorPtr = std::shared_ptr<const StoragePolicySelector>;
class CustomDiskRegistration;
using CustomDiskRegistrationPtr = std::shared_ptr<CustomDiskRegistration>;
using CustomDiskRegistrations = std::vector<CustomDiskRegistrationPtr>;
class IObjectStorage;
using ObjectStoragePtr = std::shared_ptr<IObjectStorage>;
class ServerType;
template <class Queue>
class MergeTreeBackgroundExecutor;
class AsyncLoader;
class LongConnectionLimit;
class HTTPHeaderFilter;
struct AsyncReadCounters;
struct QueryExecutionCounters;
using QueryExecutionCountersPtr = std::shared_ptr<QueryExecutionCounters>;
struct ICgroupsReader;
class WasmModuleManager;

struct TemporaryTableHolder;
using TemporaryTablesMapping = std::map<String, std::shared_ptr<TemporaryTableHolder>>;

using ClusterPtr = std::shared_ptr<Cluster>;

class LoadTask;
using LoadTaskPtr = std::shared_ptr<LoadTask>;
using LoadTaskPtrs = std::vector<LoadTaskPtr>;

class IClassifier;
using ClassifierPtr = std::shared_ptr<IClassifier>;
class QuerySchedulingGroup;
using QuerySchedulingGroupPtr = std::shared_ptr<QuerySchedulingGroup>;
class IResourceManager;
using ResourceManagerPtr = std::shared_ptr<IResourceManager>;

/// Scheduling policy can be changed using `background_merges_mutations_scheduling_policy` config option.
/// By default concurrent merges are scheduled using "round_robin" to ensure fair and starvation-free operation.
/// Previously in heavily overloaded shards big merges could possibly be starved by smaller
/// merges due to the use of strict priority scheduling "shortest_task_first".
class DynamicRuntimeQueue;
using MergeMutateBackgroundExecutor = MergeTreeBackgroundExecutor<DynamicRuntimeQueue>;
using MergeMutateBackgroundExecutorPtr = std::shared_ptr<MergeMutateBackgroundExecutor>;

class RoundRobinRuntimeQueue;
using OrdinaryBackgroundExecutor = MergeTreeBackgroundExecutor<RoundRobinRuntimeQueue>;
using OrdinaryBackgroundExecutorPtr = std::shared_ptr<OrdinaryBackgroundExecutor>;
class KeeperDispatcher;
struct WriteSettings;

class IInputFormat;
class IOutputFormat;
using InputFormatPtr = std::shared_ptr<IInputFormat>;
using OutputFormatPtr = std::shared_ptr<IOutputFormat>;
class IVolume;
using VolumePtr = std::shared_ptr<IVolume>;
struct NamedSession;
struct BackgroundTaskSchedulingSettings;

#if USE_NLP
    class Lemmatizers;
#endif

class ZooKeeperMetadataTransaction;
using ZooKeeperMetadataTransactionPtr = std::shared_ptr<ZooKeeperMetadataTransaction>;

class AsynchronousInsertQueue;

/// Callback for external tables initializer
using ExternalTablesInitializer = std::function<void(ContextPtr)>;

/// Callback for initialize input(): sends the description of the columns and the structure of the blocks to the client
using InputInitializer = std::function<void(ContextPtr, const ColumnsDescription &, const Block &)>;
/// Callback for reading blocks of data from client for function input()
using InputBlocksReader = std::function<Block(ContextPtr)>;

/// Used in distributed task processing
struct ClusterFunctionReadTaskResponse;
using ClusterFunctionReadTaskResponsePtr = std::shared_ptr<ClusterFunctionReadTaskResponse>;
using ClusterFunctionReadTaskCallback = std::function<ClusterFunctionReadTaskResponsePtr()>;

using MergeTreeAllRangesCallback = std::function<std::optional<InitialAllRangesAnnouncementResponse>(InitialAllRangesAnnouncement)>;
using MergeTreeReadTaskCallback = std::function<std::optional<ParallelReadResponse>(ParallelReadRequest)>;

using BlockMarshallingCallback = std::function<Block(const Block & block)>;

class RuntimeDataflowStatisticsCacheUpdater;
using RuntimeDataflowStatisticsCacheUpdaterPtr = std::shared_ptr<RuntimeDataflowStatisticsCacheUpdater>;

struct QueryPlanAndSets;
using QueryPlanDeserializationCallback = std::function<std::shared_ptr<QueryPlanAndSets>()>;

class TemporaryDataOnDiskScope;
using TemporaryDataOnDiskScopePtr = std::shared_ptr<TemporaryDataOnDiskScope>;

class PreparedSetsCache;
using PreparedSetsCachePtr = std::shared_ptr<PreparedSetsCache>;

class ReverseLookupCache;
using ReverseLookupCachePtr = std::shared_ptr<ReverseLookupCache>;

class FormatEncodingRunner;
using FormatEncodingRunnerPtr = std::shared_ptr<FormatEncodingRunner>;

class AIQuotaTracker;
using AIQuotaTrackerPtr = std::shared_ptr<AIQuotaTracker>;

/// IRuntimeFilterLookup stores and finds per-query join runtime-filter handles under (random) names.
/// Runtime filters optimize some JOINs by building a filter from the right side and pre-filtering the left side.
struct IRuntimeFilterLookup;
using RuntimeFilterLookupPtr = std::shared_ptr<IRuntimeFilterLookup>;
RuntimeFilterLookupPtr createRuntimeFilterLookup();

class ContextTimeSeriesTagsCollector;

using PartitionIdToMaxBlock = UnorderedMapWithMemoryTracking<String, Int64>;
using PartitionIdToMaxBlockPtr = std::shared_ptr<const PartitionIdToMaxBlock>;

class SessionTracker;

struct ServerSettings;

struct StorageInMemoryMetadata;
using StorageMetadataPtr = std::shared_ptr<const StorageInMemoryMetadata>;

struct StorageSnapshot;
using StorageSnapshotPtr = std::shared_ptr<StorageSnapshot>;

class SystemAllocatedMemoryHolder;
using SystemAllocatedMemoryHolderPtr = std::shared_ptr<SystemAllocatedMemoryHolder>;

class QueryMetadataCache;
using QueryMetadataCachePtr = std::shared_ptr<QueryMetadataCache>;
using QueryMetadataCacheWeakPtr = std::weak_ptr<QueryMetadataCache>;

using DatabasePtr = std::shared_ptr<IDatabase>;
using DatabaseAndTable = std::pair<DatabasePtr, StoragePtr>;

/// An empty interface for an arbitrary object that may be attached by a shared pointer
/// to query context, when using ClickHouse as a library.
struct IHostContext
{
    virtual ~IHostContext() = default;
};

using IHostContextPtr = std::shared_ptr<IHostContext>;

/// A small class which owns ContextShared.
/// We don't use something like unique_ptr directly to allow ContextShared type to be incomplete.
struct SharedContextHolder
{
    ~SharedContextHolder();
    SharedContextHolder();
    explicit SharedContextHolder(std::unique_ptr<ContextSharedPart> shared_context);
    SharedContextHolder(SharedContextHolder &&) noexcept;

    SharedContextHolder & operator=(SharedContextHolder &&) noexcept;

    [[nodiscard]] ContextSharedPart * get() const { return shared.get(); }
    void reset();

private:
    std::unique_ptr<ContextSharedPart> shared;
};

class ContextSharedMutex : public SharedMutexHelper<ContextSharedMutex>
{
private:
    using Base = SharedMutexHelper<ContextSharedMutex, SharedMutex>;
    friend class SharedMutexHelper<ContextSharedMutex, SharedMutex>;

    void lockImpl();

    void lockSharedImpl();
};

class ContextData
{
protected:
    ContextSharedPart * shared{};

    ClientInfo client_info;
    ExternalTablesInitializer external_tables_initializer_callback;
    ResetOnCopy<QueryPlanDeserializationCallback> query_plan_deserialization_callback;

    InputInitializer input_initializer_callback;
    InputBlocksReader input_blocks_reader;

    std::optional<UUID> user_id;
    std::shared_ptr<std::vector<UUID>> current_roles;
    std::shared_ptr<std::vector<UUID>> external_roles;
    /// If not null, the access rights are limited to the intersection with these elements.
    /// This comes from the GRANTS clause of the authentication method the user logged in with.
    std::shared_ptr<const AccessRightsElements> authentication_grants;
    /// Expiry (VALID UNTIL) of the authentication method the user logged in with, 0 if none.
    /// Carried alongside `authentication_grants` so deferred-execution paths (asynchronous insert
    /// flush, `QueryRunner` invoker jobs) can fail closed if the credential has expired between
    /// enqueue and execution; the synchronous path re-checks it per query in
    /// `Session::makeQueryContextImpl` (via `Session::checkIfUserIsStillValid`) for every protocol.
    time_t authentication_valid_until = 0;
    std::shared_ptr<const SettingsConstraintsAndProfileIDs> settings_constraints_and_current_profiles;
    mutable std::shared_ptr<const ContextAccess> access;
    mutable bool need_recalculate_access = true;
    String current_database;
    /// The SQL-defined HTTP handler name and the HTTP request URL are stored in `client_info` (see
    /// `ClientInfo::http_handler_name` / `http_request_url`) so that they are serialized on distributed
    /// fan-out and remain visible to `currentHandler()` / `currentRequestURL()` on remote shards.
    bool can_use_query_result_cache = false;
    DeepCopyPtr<std::unique_ptr<Settings>> settings;  /// Setting for query execution.

    using ProgressCallback = std::function<void(const Progress & progress)>;
    ProgressCallback progress_callback;  /// Callback for tracking progress of query execution.

    using FileProgressCallback = std::function<void(const FileProgress & progress)>;
    FileProgressCallback file_progress_callback; /// Callback for tracking progress of file loading.

    using InteractiveCancelCallback = std::function<bool()>;
    ResetOnCopy<InteractiveCancelCallback> interactive_cancel_callback; /// Callback for usage in interactive sessions with CompletedPipelineExecutor

    using ClientConnectedCallback = std::function<bool()>;
    ResetOnCopy<ClientConnectedCallback> client_connected_callback; /// Returns false once the client has disconnected.

    std::weak_ptr<QueryStatus> process_list_elem;  /// For tracking total resource usage for query.
    bool has_process_list_elem = false;     /// It's impossible to check if weak_ptr was initialized or not
    UInt64 normalized_query_hash = 0;       /// Hash of the normalized query text, used for `NORMALIZED_QUERY_HASH` quotas.
    struct InsertionTableInfo
    {
        StorageID table = StorageID::createEmpty();
        std::optional<Names> column_names;
        std::shared_ptr<ColumnsDescription> columns_description;
    };

    InsertionTableInfo insertion_table_info;  /// Saved information about insertion table in query context
    std::optional<InsertSource> insert_source; /// Logical source preserved across nested insert pipelines.
    bool is_distributed = false;  /// Whether the current context it used for distributed query

    String default_format;  /// Format, used when server formats data by itself and if query does not have FORMAT specification.
                            /// Thus, used in HTTP interface. If not specified - then some globally default format is used.

    String insert_format; /// Format, used in insert query.

    /// Filters supplied out-of-band by the HTTP interface (URL path filters, repeated `?filter=`
    /// parameters, unrecognized URL parameters as filters), already combined with `AND`. Kept
    /// separate from the `filter` setting so it composes with — rather than being overwritten by —
    /// an in-query `SETTINGS filter = ...` clause when query-construction settings are applied.
    String http_combined_filter;

    TemporaryTablesMapping external_tables_mapping;
    /// History of query ids for `system.session_query_ids`, lives on the session context.
    mutable ResetOnCopy<std::shared_ptr<SessionQueryIdsHistory>> session_query_ids_history;
    mutable ResetOnCopy<std::shared_ptr<HypotheticalObjectStore>> hypothetical_object_store;
    /// Query scalars. Each entry carries whether it was supplied by the client over the wire (the
    /// `Scalar` packet, i.e. the `clickhouse-client --external ... --scalar` feature or an initiator
    /// shipping scalars to a shard) rather than computed by the server itself. The origin travels with
    /// the block so that the analyzer's scalar-subquery cache (which keys on the query-tree hash) never
    /// mistakes a client-supplied block for an already-computed subquery result; without this a client
    /// could forge the result of a scalar subquery used in a row policy and bypass the policy.
    std::map<String, ScalarEntry> scalars;
    /// Used to store constant values which are different on each instance during distributed plan, such as _shard_num.
    Scalars special_scalars;

    /// Mapping between identifiers and time series tags collected in the context of the currently executed query.
    ResetOnCopy<std::shared_ptr<ContextTimeSeriesTagsCollector>> time_series_tags_collector;

    /// Used in s3Cluster table function. With this callback, a worker node could ask an initiator
    /// about next file to read from s3.
    std::optional<ClusterFunctionReadTaskCallback> next_task_callback;
    /// Used in parallel reading from replicas. A replica tells about its intentions to read
    /// some ranges from some part and initiator will tell the replica about whether it is accepted or denied.
    std::optional<MergeTreeReadTaskCallback> merge_tree_read_task_callback;
    std::optional<MergeTreeAllRangesCallback> merge_tree_all_ranges_callback;
    UUID parallel_replicas_group_uuid{UUIDHelpers::Nil};

    /// On a stateless worker, collects query condition cache entries to send back to the coordinator.
    QueryConditionCacheSinkPtr query_condition_cache_sink;

    BlockMarshallingCallback block_marshalling_callback;

    bool is_under_restore = false;

    /// This parameter can be set by the HTTP client to tune the behavior of output formats for compatibility.
    UInt64 client_protocol_version = 0;

    /// Max block numbers in partitions to read from MergeTree tables.
    /// Saved separately for each table uuid used in the query.
    std::unordered_map<UUID, PartitionIdToMaxBlockPtr> partition_id_to_max_block;

    /// A pinned point-in-time storage snapshot to read instead of taking a fresh one, keyed by table uuid.
    /// Used by atomic `CREATE MATERIALIZED VIEW ... POPULATE` to populate the view from the exact data
    /// captured at the moment the view was subscribed to new inserts. See InterpreterCreateQuery.
    ResetOnCopy<std::unordered_map<UUID, StorageSnapshotPtr>> pinned_storage_snapshots;

public:
    struct SQLSecurityOverriddenBody;

    /// Record entities accessed by current query, and store this information in system.query_log.
    struct QueryAccessInfo
    {
        QueryAccessInfo() = default;

        QueryAccessInfo(const QueryAccessInfo & rhs)
        {
            std::lock_guard<std::mutex> lock(rhs.mutex);
            databases = rhs.databases;
            tables = rhs.tables;
            columns = rhs.columns;
            partitions = rhs.partitions;
            projections = rhs.projections;
            data_skipping_indices = rhs.data_skipping_indices;
            views = rhs.views;
            row_policies = rhs.row_policies;
        }

        QueryAccessInfo(QueryAccessInfo && rhs) = delete;

        QueryAccessInfo & operator=(QueryAccessInfo rhs)
        {
            swap(rhs);
            return *this;
        }

        void swap(QueryAccessInfo & rhs) noexcept TSA_NO_THREAD_SAFETY_ANALYSIS
        {
            /// TSA_NO_THREAD_SAFETY_ANALYSIS because it doesn't support scoped_lock
            std::scoped_lock lck{mutex, rhs.mutex};
            std::swap(databases, rhs.databases);
            std::swap(tables, rhs.tables);
            std::swap(columns, rhs.columns);
            std::swap(partitions, rhs.partitions);
            std::swap(projections, rhs.projections);
            std::swap(data_skipping_indices, rhs.data_skipping_indices);
            std::swap(views, rhs.views);
            std::swap(row_policies, rhs.row_policies);
            std::swap(sql_security_overridden_bodies, rhs.sql_security_overridden_bodies);
        }

        /// To prevent a race between copy-constructor and other uses of this structure.
        mutable std::mutex mutex{};
        std::set<std::string> databases TSA_GUARDED_BY(mutex){};
        std::set<std::string> tables TSA_GUARDED_BY(mutex){};
        std::set<std::string> columns TSA_GUARDED_BY(mutex){};
        std::set<std::string> partitions TSA_GUARDED_BY(mutex){};
        std::set<std::string> projections TSA_GUARDED_BY(mutex){};
        std::set<std::string> data_skipping_indices TSA_GUARDED_BY(mutex){};
        std::set<std::string> views TSA_GUARDED_BY(mutex){};
        std::set<std::string> row_policies TSA_GUARDED_BY(mutex){};
        /// Child rows of the query, see `Context::addSQLSecurityOverriddenBody`. Not copied by the copy constructor.
        std::vector<std::shared_ptr<const SQLSecurityOverriddenBody>> sql_security_overridden_bodies TSA_GUARDED_BY(mutex){};
    };
    using QueryAccessInfoPtr = std::shared_ptr<QueryAccessInfo>;

    struct SQLSecurityOverriddenBody
    {
        StorageID view = StorageID::createEmpty();
        std::pair<UInt64, UInt64> query_hash;
        String user;
        String current_database;
        ASTPtr query;
        QueryAccessInfoPtr access_info;
    };

protected:
    /// In some situations, we want to be able to transfer the access info from children back to parents (e.g. definers context).
    /// Therefore, query_access_info must be a pointer.
    DeepCopyPtr<QueryAccessInfoPtr> query_access_info;

public:
    /// Record names of created objects of factories (for testing, etc)
    struct QueryFactoriesInfo
    {
        QueryFactoriesInfo() = default;

        QueryFactoriesInfo(const QueryFactoriesInfo & rhs)
        {
            std::lock_guard<std::mutex> lock(rhs.mutex);
            aggregate_functions = rhs.aggregate_functions;
            aggregate_function_combinators = rhs.aggregate_function_combinators;
            database_engines = rhs.database_engines;
            data_type_families = rhs.data_type_families;
            dictionaries = rhs.dictionaries;
            formats = rhs.formats;
            functions = rhs.functions;
            storages = rhs.storages;
            table_functions = rhs.table_functions;
            executable_user_defined_functions = rhs.executable_user_defined_functions;
            sql_user_defined_functions = rhs.sql_user_defined_functions;
        }

        QueryFactoriesInfo(QueryFactoriesInfo && rhs) = delete;

        std::unordered_set<std::string> aggregate_functions TSA_GUARDED_BY(mutex);
        std::unordered_set<std::string> aggregate_function_combinators TSA_GUARDED_BY(mutex);
        std::unordered_set<std::string> database_engines TSA_GUARDED_BY(mutex);
        std::unordered_set<std::string> data_type_families TSA_GUARDED_BY(mutex);
        std::unordered_set<std::string> dictionaries TSA_GUARDED_BY(mutex);
        std::unordered_set<std::string> formats TSA_GUARDED_BY(mutex);
        std::unordered_set<std::string> functions TSA_GUARDED_BY(mutex);
        std::unordered_set<std::string> storages TSA_GUARDED_BY(mutex);
        std::unordered_set<std::string> table_functions TSA_GUARDED_BY(mutex);
        std::unordered_set<std::string> executable_user_defined_functions TSA_GUARDED_BY(mutex);
        std::unordered_set<std::string> sql_user_defined_functions TSA_GUARDED_BY(mutex);

        mutable std::mutex mutex;
    };

    using QueryPrivilegesInfo = DB::QueryPrivilegesInfo;
    using QueryPrivilegesInfoPtr = DB::QueryPrivilegesInfoPtr;

protected:
    /// Needs to be changed while having const context in factories methods
    mutable QueryFactoriesInfo query_factories_info;
    /// Created by `makeQueryContext` and shared by every context copied from the query context.
    DistributedPlanLocalObjectPtr distributed_plan_local_object;
    /// Set by the interpreter of a query that automatic parallel replicas consider, and shared by every context copied
    /// from its context.
    std::shared_ptr<QueryFoldedConstantsCache> query_folded_constants_cache;
    QueryPrivilegesInfoPtr query_privileges_info;
    /// Query metrics for reading data asynchronously with IAsynchronousReader.
    mutable std::shared_ptr<AsyncReadCounters> async_read_counters;
    /// Query metrics about the execution of a query.
    mutable QueryExecutionCountersPtr query_execution_counters;

    /// TODO: maybe replace with temporary tables?
    StoragePtr view_source;                 /// Temporary StorageValues used to generate alias columns for materialized views
    /// The `additional_table_filters` in the settings are the caller's, not the view's own, so they do not apply to `view_source`.
    bool view_source_ignores_additional_table_filters = false;
    /// Temporary tables obtained by execution of table functions. Keyed by AST tree id.
    struct TableFunctionResults
    {
        mutable std::mutex mutex;
        Tables tables TSA_GUARDED_BY(mutex);

        TableFunctionResults() = default;
        /// Under the lock of the source: `Context::executeTableFunction` may write to it concurrently.
        TableFunctionResults(const TableFunctionResults & other)
        {
            std::lock_guard lock(other.mutex);
            tables = other.tables;
        }
        TableFunctionResults & operator=(const TableFunctionResults &) = delete;
    };
    TableFunctionResults table_function_results;

    ContextWeakMutablePtr query_context;
    ContextWeakMutablePtr session_context;      /// Session context or nullptr. Could be equal to this.
    ContextWeakMutablePtr global_context;       /// Global context. Could be equal to this.

    /// XXX: move this stuff to shared part instead.
    ContextMutablePtr buffer_context;  /// Buffer context. Could be equal to this.

    /// A flag, used to distinguish between user query and internal query to a database engine (MaterializedPostgreSQL).
    bool is_internal_query = false;
    /// True for a query that originates from server-owned SQL text. It must be inherited by interpreters
    /// which serialize and reparse a part of that text.
    bool parse_server_owned_query_without_limits = false;
    /// A flag, used to detect sub-operations of background operations - in this case we won't need to build another background contexts
    bool is_background_operation = false;
    /// Set for queries created internally by the server for DDL replication (ON CLUSTER, DatabaseReplicated)
    /// and internal backup coordination.
    /// Unlike query_kind == SECONDARY_QUERY (which comes from the client and can be spoofed),
    /// this flag can only be set server-side and is safe to use for security-sensitive checks.
    bool is_ddl_or_on_cluster_internal = false;
    /// Set for a query replayed without its user (`ON CLUSTER`, a `Replicated` database): its rights to use and to see named
    /// collections, see `ContextAccessParams::replay_named_collection_rights`.
    std::shared_ptr<const AccessRightsElements> replay_named_collection_rights;
    /// Set for CREATE queries a Replicated database replays from a definition it already stored.
    /// Such a definition describes existing state, so validation that may reject a new one must not run.
    bool is_recovery_from_stored_metadata = false;
    /// Set while analyzing expressions that are executed later in the background, without a user:
    /// mutations and the expressions stored in a table definition.
    bool is_analyzing_background_expressions = false;
    /// Set for the plans of `EXPLAIN WHATIF`.
    bool is_explain_whatif = false;
    /// `EXPLAIN WHATIF` plans the query without the hypothetical indexes, so a read does not fail if one of its table is forced
    bool skip_forced_hypothetical_index_check = false;
    /// The hypothetical objects that `EXPLAIN WHATIF` validates in this query, outermost first. Used in the query context only
    mutable std::vector<String> hypothetical_objects_in_validation;
    /// True when this context belongs to the inner query of an expanded view.
    bool is_view_inner_query = false;

    /// Whether a compound table identifier `a.b` may also be read as table `a.b` of the current database.
    /// False in contexts of stored definitions such as view bodies and mutations: table names in them are read as written.
    /// The analyzer can also take the restriction as an argument (`QueryAnalysisPass`); then only nested query contexts get it.
    bool allow_compound_table_identifier_qualification = true;
    /// False in contexts that analyze a stored definition (a default, a projection, a TTL), which was checked against the settings
    /// of the query that defined it: the aggregates in it are not checked against the settings of the current query
    /// (`IAggregateFunction::checkAllowedBySettings`). The settings themselves are kept, they are visible to the expression.
    bool check_aggregate_functions_against_settings = true;
    /// Set for the query of a `SQL SECURITY DEFINER` / `NONE` view or materialized view. It must not hand its reads to parallel
    /// replicas (including the replicas of a `Distributed` shard) or a `-Cluster` storage: a replica cannot run them with its
    /// privileges. Plan-based local reads stay allowed.
    bool is_sql_security_overridden_body = false;
    /// The value of `sql_security_view_isolation` that decides how the body of a `SQL SECURITY DEFINER` / `NONE` view is read:
    /// the one of its definer (or of the profile of a `NONE` view). It is kept apart from the settings on purpose: the settings
    /// of the body take the invoker's `compatibility`, which would change the value, and they are sent to other servers,
    /// which may not know every value.
    std::optional<SQLSecurityViewIsolation> sql_security_view_isolation_of_body;
    /// Which join statistics EXPLAIN ANALYZE needs. It is a context field rather than a setting on
    /// purpose: only Interpreter may turn it on, but it must reach every join of the
    /// query, including joins in nested plans, which EXPLAIN also prints.
    JoinAnalyzeMode join_analyze_mode = JoinAnalyzeMode::None;
    /// True while building the plan with parallel replicas that `automatic_parallel_replicas_mode` costs against the
    /// single-node plan. It is a context field rather than a setting, because it must reach every planning of that
    /// plan, including views analyzed later by their own interpreters, and no `SETTINGS` clause there may undo it.
    /// That plan can replace the single-node plan as a whole, so it keeps the query's settings, which `getSetting` and
    /// the replicas see, and the code that must act differently for it asks this mark instead.
    bool is_automatic_parallel_replicas_probe = false;
    /// Set below a nested `SETTINGS` clause that changes a value; unlike a setting, no deeper `SETTINGS` clause can undo it.
    bool settings_differ_from_enclosing_scope = false;
    /// Set for the query that `EXPLAIN` describes: its plan is shown to the user, see `StorageView::readImpl`.
    bool is_explain = false;
    /// Set for the context `system.tables` reads table totals with: a storage that would have to read remote
    /// storage (e.g. data lake metadata) to compute `totalRows`/`totalBytes` returns nullopt instead.
    bool totals_without_storage_access = false;
    /// Whether an input format may interpret SQL expressions in the data it reads (see `ValuesBlockInputFormat`): only where
    /// the access rights of a user apply to them (`setUser`, or the client side of a program reading its own user's data).
    /// Elsewhere (a streaming engine consuming, a dictionary source) there is no user, so they would run with full access.
    /// It is a context field rather than a setting on purpose: no setting of a table or a profile may turn it on.
    bool allow_expressions_in_input_data = false;

    /// Defined out of line: a definition in the header gives every shared object its own copy.
    static ContextPtr global_context_instance;

    /// Temporary data for query execution accounting.
    TemporaryDataOnDiskScopePtr temp_data_on_disk;

    /// Scheduling group of the query. Its classifier keeps the `ResourceLink`s of the query valid. Not copied.
    mutable QuerySchedulingGroupPtr scheduling_group;
    /// Group of the query this query context is a part of, see `setParentSchedulingGroup`.
    QuerySchedulingGroupPtr parent_scheduling_group;

    /// The query changes only metadata (see `isMetadataQuery`), so it is exempt from workload scheduling.
    /// Copied to child contexts, so the sub-queries it runs are exempt too.
    bool is_metadata_query = false;

    /// Prepared sets that can be shared between different queries. One use case is when is to share prepared sets between
    /// mutation tasks of one mutation executed against different parts of the same table.
    PreparedSetsCachePtr prepared_sets_cache;

    struct StorageCache
    {
        static constexpr size_t NumShards = 6;

        struct Shard
        {
            std::mutex mutex;
            std::unordered_set<
                StorageID,
                StorageID::DatabaseAndTableNameHash,
                StorageID::DatabaseAndTableNameEqual
            > set;
        };

        std::array<Shard, NumShards> shards;

        static size_t shardIndex(const StorageID & id)
        {
            return StorageID::DatabaseAndTableNameHash{}(id) % NumShards;
        }
    };

    mutable ResetOnCopy<StorageCache> storage_cache;
    /// Cache for reverse lookups of serialized dictionary keys used in `dictGetKeys` function.
    /// This is a per query cache and not shared across queries.
    mutable ResetOnCopy<ReverseLookupCachePtr> reverse_lookup_cache;
    /// The encoding threads of the output formats of the query. The formats own them.
    /// The context keeps no ownership, because a thread of the runner can be the last owner of the context.
    mutable ResetOnCopy<std::weak_ptr<FormatEncodingRunner>> format_encoding_runner;

    /// AI-function quota usage for the current query, shared by every AI function call in it.
    mutable ResetOnCopy<AIQuotaTrackerPtr> ai_quota_tracker;

    /// this is a mode of parallel replicas where we set parallel_replicas_count and parallel_replicas_offset
    /// and generate specific filters on the replicas (e.g. when using parallel replicas with sample key)
    /// if we already use a different mode of parallel replicas we want to disable this mode
    bool offset_parallel_replicas_enabled = true;

    /// Used at query runtime to save per-query runtime-filter handles and find them by (random) names.
    RuntimeFilterLookupPtr runtime_filter_lookup;

    /// Per-query shared accounting for columns cache writes. Created in
    /// makeQueryContext and shared across all of the query's read pools so the
    /// columns-cache write budgets apply per query rather than per pool.
    ColumnsCacheWriteBudgetPtr columns_cache_write_budget;

    QueryMaxThreadsSnapshotPtr query_max_threads_snapshot;

public:
    /// Some counters for current query execution.
    /// Most of them are workarounds and should be removed in the future.
    struct KitchenSink
    {
        std::atomic<size_t> analyze_counter = 0;

        KitchenSink() = default;

        KitchenSink(const KitchenSink & rhs)
            : analyze_counter(rhs.analyze_counter.load())
        {}

        KitchenSink & operator=(const KitchenSink & rhs)
        {
            if (&rhs == this)
                return *this;
            analyze_counter = rhs.analyze_counter.load();
            return *this;
        }
    };

    KitchenSink kitchen_sink;

    void resetSharedContext();

    /// Returns the global configuration, or nullptr after resetSharedContext()
    /// (late shutdown), when the global Context object may still be reachable
    /// via getGlobalContextInstance() while its shared part is already
    /// destroyed. The check and the config copy happen under one lock, and the
    /// returned pointer keeps the configuration alive afterwards - unlike
    /// getConfigRefSlow, this cannot race with the shutdown thread.
    Poco::AutoPtr<Poco::Util::AbstractConfiguration> tryGetConfig() const;

protected:
    using SampleBlockCache = std::unordered_map<std::string, SharedHeader>;
    mutable ResetOnCopy<SampleBlockCache> sample_block_cache;
    mutable ResetOnCopy<std::mutex> sample_block_cache_mutex;

    ResetOnCopy<QueryMetadataCacheWeakPtr> query_metadata_cache;
    ResetOnCopy<QueryPlanLogCapturePtr> query_plan_log_capture;

    NameToNameMap query_parameters;   /// Dictionary with query parameters for prepared statements.
                                                     /// (key=name, value)

    IHostContextPtr host_context;  /// Arbitrary object that may used to attach some host specific information to query context,
                                   /// when using ClickHouse as a library in some project. For example, it may contain host
                                   /// logger, some query identification information, profiling guards, etc. This field is
                                   /// to be customized in HTTP and TCP servers by overloading the customizeContext(DB::ContextPtr)
                                   /// methods.

    ZooKeeperMetadataTransactionPtr metadata_transaction;    /// Distributed DDL context. I'm not sure if it's a suitable place for this,
                                                    /// but it's the easiest way to pass this through the whole stack from executeQuery(...)
                                                    /// to DatabaseOnDisk::commitCreateTable(...) or IStorage::alter(...) without changing
                                                    /// thousands of signatures.
                                                    /// And I hope it will be replaced with more common Transaction sometime.
    ResetOnCopy<std::optional<UUID>> parent_table_uuid; /// See comment on setParentTable().
    ResetOnCopy<StopToken> ddl_query_cancellation; // See comment on setDDLQueryCancellation().
    ResetOnCopy<Coordination::Requests> ddl_additional_checks_on_enqueue; // See comment on setDDLAdditionalChecksOnEnqueue().

    MergeTreeTransactionPtr merge_tree_transaction;     /// Current transaction context. Can be inside session or query context.
                                                        /// It's shared with all children contexts.
    MergeTreeTransactionHolder merge_tree_transaction_holder;   /// It will rollback or commit transaction on Context destruction.

    ResetOnCopy<std::shared_ptr<BackupsInMemoryHolder>> backups_in_memory; /// Backups stored in memory (see "BACKUP ... TO Memory()" statement)

    QueryExecutionStartedCallback query_execution_started_callback;

    /// Use copy constructor or createGlobal() instead
    ContextData();
    ContextData(const ContextData &);

    mutable ThrottlerPtr remote_read_query_throttler;       /// A query-wide throttler for remote IO reads
    mutable ThrottlerPtr remote_write_query_throttler;      /// A query-wide throttler for remote IO writes

    mutable ThrottlerPtr local_read_query_throttler;        /// A query-wide throttler for local IO reads
    mutable ThrottlerPtr local_write_query_throttler;       /// A query-wide throttler for local IO writes

    mutable ThrottlerPtr backups_query_throttler;           /// A query-wide throttler for BACKUPs

    mutable ResetOnCopy<std::mutex> mutex_shared_context;    /// mutex to avoid accessing destroyed shared context pointer
                                                /// some Context methods can be called after the shared context is destroyed
                                                /// example, Context::handleCrash() method - called from signal handler
};

/** A set of known objects that can be used in the query.
  * Consists of a shared part (always common to all sessions and queries)
  *  and copied part (which can be its own for each session or query).
  *
  * Everything is encapsulated for all sorts of checks and locks.
  */
class Context: public ContextData, public std::enable_shared_from_this<Context>
{
private:
    /// ContextData mutex
    mutable ContextSharedMutex mutex;

    /// Held across the blocking allocation, so separate from `mutex`.
    mutable std::mutex stateless_worker_allocation_mutex;
    mutable StatelessWorkerAllocationPtr stateless_worker_allocation;
    mutable StatelessWorkersProviderPtr stateless_worker_provider;
    mutable String stateless_worker_cluster_log_name;

    Context();
    Context(const Context &);

#if USE_NURAFT
    void setKeeperDispatcher(std::shared_ptr<KeeperDispatcher> dispatcher) const;
#endif

public:
    /// Create initial Context with ContextShared and etc.
    static ContextMutablePtr createGlobal(ContextSharedPart * shared_part);
    static ContextMutablePtr createCopy(const ContextWeakPtr & other);
    static ContextMutablePtr createCopy(const ContextMutablePtr & other);
    static ContextMutablePtr createCopy(const ContextPtr & other);
    static SharedContextHolder createShared();


    ~Context();

    String getPath() const;
    String getFlagsPath() const;
    String getUserFilesPath() const;
    String getUserScriptsPath() const;
    String getDynamicUserDefinedExecutableFunctionsPath() const;
    String getFilesystemCachesPath() const;
    String getFilesystemCacheUser() const;

    DatabaseAndTable getOrCacheStorage(const StorageID & id, std::function<DatabaseAndTable()> storage_getter) const;

    /// Remove a qualified name from the per-query storage cache. Called after this query renames or
    /// exchanges a table so its own later lookups of the affected names re-resolve to the current
    /// tables instead of the version pinned before the swap.
    void dropStorageCacheEntry(const StorageID & id) const;

    // Get the disk used by databases to store metadata files.
    std::shared_ptr<IDisk> getDatabaseDisk() const;

    /// Different kinds of warnings available for use with the `system.warnings` table.
    /// More can be added as necessary. These are used to track if a warning is already
    /// present to be able to add, remove or update warnings from the table
    enum class WarningType
    {
        AI_FUNCTION_IN_BACKGROUND_OPERATION,
        AST_FUZZER_IS_ENABLED,
        AVAILABLE_DISK_SPACE_TOO_LOW_FOR_DATA,
        AVAILABLE_DISK_SPACE_TOO_LOW_FOR_LOGS,
        AVAILABLE_MEMORY_TOO_LOW,
        DB_ORDINARY_DEPRECATED,
        DELAY_ACCOUNTING_DISABLED,
        LINUX_FAST_CLOCK_SOURCE_NOT_USED,
        LINUX_MDRAID_IS_BEING_RESYNCHRONIZED,
        LINUX_MDRAID_IS_DEGRADED,
        LINUX_MAX_PID_TOO_LOW,
        LINUX_MAX_THREADS_COUNT_TOO_LOW,
        LINUX_MEMORY_OVERCOMMIT_DISABLED,
        LINUX_RSEQ_UNAVAILABLE,
        LINUX_TRANSPARENT_HUGEPAGES_SET_TO_ALWAYS,
        MAX_ACTIVE_PARTS,
        MAX_ATTACHED_DATABASES,
        MAX_ATTACHED_DICTIONARIES,
        MAX_ATTACHED_TABLES,
        MAX_ATTACHED_REPLICATED_TABLES,
        MAX_ATTACHED_VIEWS,
        MAX_NAMED_COLLECTIONS,
        MAX_NUM_THREADS_LOWER_THAN_LIMIT,
        MEMORY_THREAD_STACKS_METRIC_UNAVAILABLE,
        MAX_PENDING_MUTATIONS_EXCEEDS_LIMIT,
        MAX_PENDING_MUTATIONS_OVER_THRESHOLD,
        MAYBE_BROKEN_TABLES,
        MERGE_TREE_JEMALLOC_ARENA_POOL_DEGRADED,
        JEMALLOC_PERCPU_ARENA_DISABLED,
        OBSOLETE_MONGO_TABLE_DEFINITION,
        OBSOLETE_SETTINGS,
        OBSOLETE_SETTINGS_USED,
        PROCESS_USER_MATCHES_DATA_OWNER,
        RABBITMQ_UNSUPPORTED_COLUMNS,
        REPLICATED_DB_WITH_ALL_GROUPS_CLUSTER_PREFIX,
        ROTATIONAL_DISK_WITH_DISABLED_READHEAD,
        CLICKHOUSE_BUILT_IN_DEBUG_MODE,
        CLICKHOUSE_BUILT_WITH_COVERAGE,
        CLICKHOUSE_BUILT_WITH_SANITIZERS,
        CLICKHOUSE_LOGGING_LEVEL_TEST,
        CUSTOM_DISK_NOT_ALLOWED_BY_REMOTE_URL_ALLOW_HOSTS,
        SERVER_CPU_OVERLOAD,
        SERVER_MEMORY_OVERLOAD,
        SERVER_RUN_UNDER_DEBUGGER,
        SETTING_ZERO_COPY_REPLICATION_ENABLED,
        SKIPPING_CONDITION_QUERY,
        THREAD_FUZZER_IS_ENABLED,
        USERS_WITHOUT_PASSWORD,
    };

    std::unordered_map<WarningType, PreformattedMessage> getWarnings() const;
    void addOrUpdateWarningMessage(WarningType warning, const PreformattedMessage & message) const;
    void addOrUpdateWarningMessage(WarningType warning, std::optional<PreformattedMessage> message) const;
    void addWarningMessageAboutDatabaseOrdinary(const String & database_name) const;
    void removeWarningMessage(WarningType warning) const;
    void removeAllWarnings() const;


    TemporaryDataOnDiskScopePtr getTempDataOnDisk() const;
    TemporaryDataOnDiskScopePtr getSharedTempDataOnDisk() const;
    void setTempDataOnDisk(TemporaryDataOnDiskScopePtr temp_data_on_disk_);

    /// The temporary-data scope under which every part write creates the scope of its serialization spills: a child of
    /// the root scope whose limit is the server's limit of all those spills together, or the root scope when that limit
    /// was not set.
    TemporaryDataOnDiskScopePtr getSerializationSpillsParentScope() const;
    /// Creates that scope with the limit: `max_size` bytes, or when they are 0 `max_size_ratio` of the total size of the
    /// temporary storage. Called once, after the temporary storage is set.
    void setSerializationSpillsLimit(size_t max_size, double max_size_ratio);

    void setFilesystemCachesPath(const String & path);
    void setFilesystemCacheUser(const String & user) const;

    void setPath(const String & path);
    void setFlagsPath(const String & path);
    void setUserFilesPath(const String & path);
    void setUserScriptsPath(const String & path);
    void setDynamicUserDefinedExecutableFunctionsPath(const String & path);

    /// Captures the plan of this query for `system.query_log`, collecting what `collected` asks for.
    void enablePlanLogCapture(const CollectedStatistics & collected);
    QueryPlanLogCapturePtr getPlanLogCapture() const;

    /// With `fallback_policy_name`, the temporary data that the cache has no space for is written to the volume of that policy.
    void setTemporaryStorageInCache(const String & cache_disk_name, size_t max_size, const String & fallback_policy_name = {});
    void setTemporaryStoragePolicy(const String & policy_name, size_t max_size);
    void setTemporaryStoragePath(const String & path, size_t max_size);
#if !ENABLE_DISTRIBUTED_CACHE
    [[noreturn]]
#endif
    void setTemporaryStorageInDistributedCache(size_t max_size);
    /// Spilling to disk throws `NOT_IMPLEMENTED` with `reason`, for a process that has no temporary storage.
    void setTemporaryStorageDisabled(const String & reason);

    /// The object storage for the temporary files of distributed queries, one for all queries. `creator` makes it
    /// on the first call and on the first call after a reset.
    /// The context owns the storage, so it is destroyed together with the context and not by the destructor of
    /// a global variable at exit: the storage can be S3, and its client must not outlive the AWS SDK.
    ObjectStoragePtr getOrCreateDistributedQueryTemporaryFilesStorage(const std::function<ObjectStoragePtr()> & creator) const;
    /// Makes the next `getOrCreateDistributedQueryTemporaryFilesStorage` create the storage again, from the current config.
    void resetDistributedQueryTemporaryFilesStorage() const;

    using ConfigurationPtr = Poco::AutoPtr<Poco::Util::AbstractConfiguration>;

    /// Global application configuration settings.
    void setConfig(const ConfigurationPtr & config);
    /// Slow: every read takes the mutex of the configuration and walks the XML tree. Do not call it for every
    /// connection or query: load the value at startup and on config reload instead, see `ServerConnectionConfig`.
    const Poco::Util::AbstractConfiguration & getConfigRefSlow() const;

    AccessControl & getAccessControl();
    const AccessControl & getAccessControl() const;

    /// Sets external authenticators config (LDAP, Kerberos).
    void setExternalAuthenticatorsConfig(const Poco::Util::AbstractConfiguration & config);

    /// Creates GSSAcceptorContext instance based on external authenticator params.
    std::unique_ptr<GSSAcceptorContext> makeGSSAcceptorContext() const;

    /** Take the list of users, quotas and configuration profiles from this config.
      * The list of users is completely replaced.
      * The accumulated quota values are not reset if the quota is not deleted.
      */
    void setUsersConfig(const ConfigurationPtr & config);
    ConfigurationPtr getUsersConfig();

    /// Sets the current user, assuming they are already authenticated.
    /// WARNING: This function doesn't check the password!
    /// `authentication_grants_` limits the access rights to the intersection with these elements
    /// (it comes from the GRANTS clause of the authentication method the user logged in with);
    /// it is reset if not specified, because it is a property of the authentication, not of the user.
    /// `authentication_valid_until_` records the method's expiry (0 = none) for the same reason; it is
    /// likewise reset if not specified, so switching the principal never keeps a stale expiry.
    /// Callers that switch the principal within the SAME authenticated session (e.g. `EXECUTE AS`)
    /// must read both limits back from the source context and pass them here, so the session cannot
    /// escape its credential's limit by impersonating a less restricted principal.
    void setUser(const UUID & user_id_, const std::vector<UUID> & external_roles_ = {}, const std::shared_ptr<const AccessRightsElements> & authentication_grants_ = nullptr, time_t authentication_valid_until_ = 0);
    UserPtr getUser() const;

    /// Limits the access rights to the intersection with the elements (or resets the limit if null).
    /// See the GRANTS clause of the authentication methods in CREATE USER.
    void setAuthenticationGrants(const std::shared_ptr<const AccessRightsElements> & authentication_grants_);

    /// Returns the credential grant limit of the current session (null if the session is not limited).
    /// Deferred executors that re-create a context for the same session (asynchronous insert flush,
    /// the `QueryRunner` invoker) must carry this over, otherwise a limited credential would regain
    /// full rights when its work is replayed under a freshly-built context.
    std::shared_ptr<const AccessRightsElements> getAuthenticationGrants() const;

    /// Records the expiry (VALID UNTIL) of the authentication method used to log in (0 = no expiry).
    /// Like `authentication_grants`, deferred executors carry this over so a credential's queued work
    /// can be failed closed if the credential has expired before the deferred job runs.
    void setAuthenticationValidUntil(time_t authentication_valid_until_);
    time_t getAuthenticationValidUntil() const;

    std::optional<UUID> getUserID() const;
    String getUserName() const;

    void setCurrentRoles(const Strings & new_current_roles, bool check_grants = true);
    void setCurrentRoles(const std::vector<UUID> & new_current_roles, bool check_grants = true);
    void setCurrentRoles(const RolesOrUsersSet & new_current_roles, bool check_grants = true);
    void setCurrentRolesDefault();
    std::vector<UUID> getCurrentRoles() const;
    /// The external (pushed) roles received from another node over the interserver protocol.
    /// Deferred executors that re-create a context for the same session (asynchronous insert flush,
    /// the `QueryRunner` invoker) must carry these over and re-apply them via `setUser`, otherwise a
    /// role that exists only as an external role fails revalidation with `SET_NON_GRANTED_ROLE`.
    std::vector<UUID> getExternalRoles() const;
    std::vector<UUID> getEnabledRoles() const;
    std::shared_ptr<const EnabledRolesInfo> getRolesInfo() const;

    void setCurrentProfile(const String & profile_name, bool check_constraints = true);
    void setCurrentProfile(const UUID & profile_id, bool check_constraints = true);
    void setCurrentProfiles(const SettingsProfilesInfo & profiles_info, bool check_constraints = true);
    UUIDs getCurrentProfiles() const;
    UUIDs getEnabledProfiles() const;

    /// Checks access rights.
    /// Empty database means the current database.
    void checkAccess(const AccessFlags & flags) const;
    void checkAccess(const AccessFlags & flags, std::string_view database) const;
    void checkAccess(const AccessFlags & flags, std::string_view database, std::string_view table) const;
    void checkAccess(const AccessFlags & flags, std::string_view database, std::string_view table, std::string_view column) const;
    void checkAccess(const AccessFlags & flags, std::string_view database, std::string_view table, const std::vector<std::string_view> & columns) const;
    void checkAccess(const AccessFlags & flags, std::string_view database, std::string_view table, const Strings & columns) const;
    void checkAccess(const AccessFlags & flags, const StorageID & table_id) const;
    void checkAccess(const AccessFlags & flags, const StorageID & table_id, std::string_view column) const;
    void checkAccess(const AccessFlags & flags, const StorageID & table_id, const std::vector<std::string_view> & columns) const;
    void checkAccess(const AccessFlags & flags, const StorageID & table_id, const Strings & columns) const;
    void checkAccess(const AccessRightsElement & element) const;
    void checkAccess(const AccessRightsElements & elements) const;

    std::shared_ptr<const ContextAccessWrapper> getAccess() const;

    RowPolicyFilterPtr getRowPolicyFilter(const String & database, const String & table_name, RowPolicyFilterType filter_type) const;
    /// Whether a row policy filter of the specified type restricts the rows of some table for the current user.
    bool hasRestrictingRowPolicyFilter(RowPolicyFilterType filter_type) const;

    std::shared_ptr<const EnabledQuota> getQuota() const;
    std::vector<QuotaUsage> getQuotaUsages() const;

    /// Resource management related
    ResourceManagerPtr getResourceManager() const;
    ClassifierPtr getWorkloadClassifier() const;
    /// Scheduling group of the query, created on first use. A copy of a query context uses the group of that
    /// context, a part of a query the group of its query. NOTE: Workload cannot be changed after the group is created.
    QuerySchedulingGroupPtr getSchedulingGroup() const;
    /// Makes this query context a part of the query that owns `group`, scheduled under the settings of that
    /// query, not its own. Call after `makeQueryContext` and before the group is created.
    void setParentSchedulingGroup(QuerySchedulingGroupPtr group);
    /// Marks the query as a metadata query (see `is_metadata_query`).
    /// Must be called before the workload classifier is first acquired.
    void setMetadataQuery();
    /// Release the query slot early so the client can reuse it for its next query.
    /// Only the query slot is released, not the memory reservation: pipeline threads still hold raw
    /// pointers to it, so it is released later by `BlockIO::onFinish` after the pipeline is finalized.
    void releaseQuerySlot() const;
    String getMergeWorkload() const;
    void setMergeWorkload(const String & value);
    String getLicenseFile() const;
    void setLicenseFile(const String & value);
    bool getShowLicenseExpirationWarnings() const;
    void setShowLicenseExpirationWarnings(bool value);
    String getMutationWorkload() const;
    void setMutationWorkload(const String & value);
    bool getThrowOnUnknownWorkload() const;
    void setThrowOnUnknownWorkload(bool value);
    UInt64 getCPUSlotQuantum() const;
    UInt64 getCPUSlotPreemptionTimeout() const;
    void setCPUSlotPreemption(UInt64 cpu_slot_quantum_ns, UInt64 cpu_slot_preemption_timeout_ms);
    bool getCPUSlotParking() const;
    void setCPUSlotParking(bool value);
    UInt64 getConcurrentThreadsSoftLimitNum() const;
    UInt64 getConcurrentThreadsSoftLimitRatioToCores() const;
    String getConcurrentThreadsScheduler() const;
    bool getConcurrentThreadsLazyAllocation() const;
    std::pair<UInt64, String> setConcurrentThreadsSoftLimit(UInt64 num, UInt64 ratio_to_cores, const String & scheduler, bool lazy_allocation);

    /// We have to copy external tables inside executeQuery() to track limits. Therefore, set callback for it. Must set once.
    void setExternalTablesInitializer(ExternalTablesInitializer && initializer);
    /// This method is called in executeQuery() and will call the external tables initializer.
    void initializeExternalTablesIfSet();

    /// This is a callback which returns deserialized QueryPlan if the packet with QueryPlan was received.
    void setQueryPlanDeserializationCallback(QueryPlanDeserializationCallback && callback);
    /// This method is called in executeQuery() and will call the query plan deserialization callback.
    std::shared_ptr<QueryPlanAndSets> getDeserializedQueryPlan();

    /// When input() is present we have to send columns structure to client
    void setInputInitializer(InputInitializer && initializer);
    /// This method is called in StorageInput::read while executing query,
    /// and while building the pipeline of INSERT ... RETURNING with the data sent by the client separately.
    void initializeInput(const ColumnsDescription & columns, const Block & header);

    /// Callback for read data blocks from client one by one for function input()
    void setInputBlocksReaderCallback(InputBlocksReader && reader);
    /// Get callback for reading data for input()
    InputBlocksReader getInputBlocksReaderCallback() const;
    void resetInputCallbacks();

    /// Clears the callbacks that a protocol handler sets for one request: they can refer to the stack of the handler.
    /// Call it for a context copy that works after the request has ended, for example for `BACKUP ... ASYNC`.
    void resetClientRequestCallbacks();

    /// Clear cached table function results (e.g. StorageInput) to avoid stale state across queries.
    void clearTableFunctionResults();

    /// Returns information about the client executing a query.
    const ClientInfo & getClientInfo() const { return client_info; }
    ClientInfo & getClientInfo() { return client_info; }

    /// Modify stored in the context information about the client executing a query.
    void setClientInfo(const ClientInfo & client_info_);
    void setClientName(const String & client_name);
    void setClientInterface(ClientInfo::Interface interface);
    void setClientVersion(UInt64 client_version_major, UInt64 client_version_minor, UInt64 client_version_patch, unsigned client_tcp_protocol_version);
    void setInitiatorVersionIfUnset();
    void setClientConnectionId(uint32_t connection_id);
    void setScriptQueryAndLineNumber(uint32_t query_number, uint32_t line_number);
    void setHTTPClientInfo(const Poco::Net::HTTPRequest & request);
    void setTLSServerNameIndication(const String & tls_sni);
    void setTLSConnectionParameters(const TLSConnectionParameters & tls);
    void setForwardedFor(const String & forwarded_for);
    void setQueryKind(ClientInfo::QueryKind query_kind);
    void setQueryKindInitial();
    void setQueryKindReplicatedDatabaseInternal();
    void setCurrentUserName(const String & current_user_name);
    void setCurrentAddress(const Poco::Net::SocketAddress & current_address);
    void setInitialUserName(const String & initial_user_name);
    void setAuthenticatedUserName(const String & authenticated_user_name);
    void setInitialAddress(const Poco::Net::SocketAddress & initial_address);
    void setInitialQueryId(const String & initial_query_id);
    void setInitialQueryStartTime(std::chrono::time_point<std::chrono::system_clock> initial_query_start_time);
    void setQuotaClientKey(const String & quota_key);
    void setConnectionClientVersion(UInt64 client_version_major, UInt64 client_version_minor, UInt64 client_version_patch, unsigned client_tcp_protocol_version);
    void increaseDistributedDepth();
    const OpenTelemetry::TracingContext & getClientTraceContext() const { return client_info.client_trace_context; }
    OpenTelemetry::TracingContext & getClientTraceContext() { return client_info.client_trace_context; }
    void setClientTraceContext(const OpenTelemetry::TracingContext & trace_context);

    enum StorageNamespace
    {
         ResolveGlobal = 1u,                                           /// Database name must be specified
         ResolveCurrentDatabase = 2u,                                  /// Use current database
         ResolveOrdinary = ResolveGlobal | ResolveCurrentDatabase,     /// If database name is not specified, use current database
         ResolveExternal = 4u,                                         /// Try get external table
         ResolveAll = ResolveExternal | ResolveOrdinary                /// If database name is not specified, try get external table,
                                                                       ///    if external table not found use current database.
    };

    String resolveDatabase(const String & database_name) const;
    StorageID resolveStorageID(StorageID storage_id, StorageNamespace where = StorageNamespace::ResolveAll) const;
    StorageID tryResolveStorageID(StorageID storage_id, StorageNamespace where = StorageNamespace::ResolveAll) const;
    StorageID resolveStorageIDImpl(StorageID storage_id, StorageNamespace where, std::optional<Exception> * exception) const;

    Tables getExternalTables() const;
    void addExternalTable(const String & table_name, TemporaryTableHolder && temporary_table);
    void updateExternalTable(const String & table_name, TemporaryTableHolder && temporary_table);
    void addOrUpdateExternalTable(const String & table_name, TemporaryTableHolder && temporary_table);
    void addExternalTable(const String & table_name, std::shared_ptr<TemporaryTableHolder> temporary_table);
    void updateExternalTable(const String & table_name, std::shared_ptr<TemporaryTableHolder> temporary_table);
    void addOrUpdateExternalTable(const String & table_name, std::shared_ptr<TemporaryTableHolder> temporary_table);
    std::shared_ptr<TemporaryTableHolder> findExternalTable(const String & table_name) const;
    std::shared_ptr<TemporaryTableHolder> removeExternalTable(const String & table_name);

    /// Per-session history of query ids for `system.session_query_ids`.
    SessionQueryIdsHistory & getSessionQueryIdsHistory() const;

    HypotheticalObjectStore & getHypotheticalObjectStore() const;

    Scalars getScalars() const;
    Block getScalar(const String & name) const;
    void addScalar(const String & name, const Block & block);
    bool hasScalar(const String & name) const;

    /// Add a scalar received from the client over the wire (the `Scalar` packet). Unlike `addScalar`,
    /// the entry is marked as client-supplied so that `hasComputedScalar` will not report it as a
    /// server-computed subquery result. Explicit readers (`__getScalar`, `_shard_num`, forwarding to
    /// shards) still see it through `getScalar` / `hasScalar` / `getScalars`.
    void addClientScalar(const String & name, const Block & block);
    /// Like `hasScalar`, but returns true only for scalars the server computed itself, never for
    /// client-supplied ones. The analyzer's scalar-subquery cache must use this so that a forged
    /// client scalar cannot stand in for the result of a (e.g. row-policy) scalar subquery.
    bool hasComputedScalar(const String & name) const;

    std::optional<Block> tryGetSpecialScalar(const String & name) const;
    void addSpecialScalar(const String & name, const Block & block);

    /// Mapping between identifiers and time series tags collected in the context of the currently executed query.
    std::shared_ptr<const ContextTimeSeriesTagsCollector> getTimeSeriesTagsCollector() const;
    std::shared_ptr<ContextTimeSeriesTagsCollector> getTimeSeriesTagsCollector();
    /// Whether a function of the query took the collector: the functions over time series tags do so when they are built.
    bool hasTimeSeriesTagsCollector() const;

    const QueryAccessInfo & getQueryAccessInfo() const { return *getQueryAccessInfoPtr(); }
    QueryAccessInfoPtr getQueryAccessInfoPtr() const { return query_access_info; }
    void setQueryAccessInfo(QueryAccessInfoPtr other) { query_access_info = other; }

    void addQueryAccessInfo(
        const StorageID & table_id,
        const Names & column_names);

    void addQueryAccessInfo(
        const String & quoted_database_name,
        const String & full_quoted_table_name,
        const Names & column_names);

    /// Remove a table (and any columns recorded under it) from the query access info. Used to drop an
    /// internal temporary table that was accessed while executing the query but should not be exposed to
    /// the user (e.g. the temporary table used to publish a `CREATE ... AS SELECT` atomically).
    void removeQueryAccessInfoTable(const String & full_quoted_table_name);

    void addQueryAccessInfo(const Names & partition_names);
    void addUsedDataSkippingIndex(const StorageID & storage_id, const String & index_name);
    void addViewAccessInfo(const String & view_name);
    /// The body `body_query` of the view `view_id`, run in `body_context` under the view's identity, is logged as a child row of this query.
    /// No-op unless `body_context` has a query context other than this one.
    void addSQLSecurityOverriddenBody(const StorageID & view_id, const ContextPtr & body_context, const ASTPtr & body_query);
    void addUsedRowPolicy(const String & policy_name);

    struct QualifiedProjectionName
    {
        StorageID storage_id = StorageID::createEmpty();
        String projection_name;
        explicit operator bool() const { return !projection_name.empty(); }
    };

    void addQueryAccessInfo(const QualifiedProjectionName & qualified_projection_name);

    /// Supported factories for records in query_log
    enum class QueryLogFactories : uint8_t
    {
        AggregateFunction,
        AggregateFunctionCombinator,
        Database,
        DataType,
        Dictionary,
        Format,
        Function,
        Storage,
        TableFunction,
        ExecutableUserDefinedFunction,
        SQLUserDefinedFunction
    };

    QueryFactoriesInfo getQueryFactoriesInfo() const;
    void addQueryFactoriesInfo(QueryLogFactories factory_type, const String & created_object) const;

    /// Records that the query resolved an object of this server by name (see `DistributedPlanLocalObject`). Written by
    /// the resolvers, read by the `make_distributed_plan` fallback decision. No-op outside a query.
    void addDistributedPlanLocalObject(DistributedPlanLocalObject::Kind kind, const String & name) const;
    std::shared_ptr<const DistributedPlanLocalObject> getDistributedPlanLocalObject() const;
    /// For a query context made for a part of the query of `from`.
    void shareDistributedPlanLocalObject(const Context & from);
    /// For a part of the query that decides `make_distributed_plan` for itself, e.g. a child of a `Merge` read: a record
    /// of its own that starts with the entry of the current one.
    void forkDistributedPlanLocalObject();

    /// What the analyses of this query folded its non-deterministic constants to (see `QueryFoldedConstantsCache`).
    /// Null unless automatic parallel replicas consider the query.
    const std::shared_ptr<QueryFoldedConstantsCache> & getQueryFoldedConstantsCache() const { return query_folded_constants_cache; }
    void setQueryFoldedConstantsCache(std::shared_ptr<QueryFoldedConstantsCache> cache) { query_folded_constants_cache = std::move(cache); }

    /// RAII scope that suppresses calls to addQueryFactoriesInfo() on the current thread.
    /// Use it in introspection paths (e.g. reading system.functions) where instantiating
    /// every function — and the helper functions they construct internally — must not
    /// pollute query_log.used_functions for the user's query.
    class SuppressQueryFactoriesInfoScope
    {
    public:
        SuppressQueryFactoriesInfoScope();
        ~SuppressQueryFactoriesInfoScope();

        SuppressQueryFactoriesInfoScope(const SuppressQueryFactoriesInfoScope &) = delete;
        SuppressQueryFactoriesInfoScope & operator=(const SuppressQueryFactoriesInfoScope &) = delete;

    private:
        bool prev;
    };

    const QueryPrivilegesInfo & getQueryPrivilegesInfo() const { return *getQueryPrivilegesInfoPtr(); }
    QueryPrivilegesInfoPtr getQueryPrivilegesInfoPtr() const { return query_privileges_info; }
    /// Share the privilege-accounting object with another context, so privileges checked on this context are
    /// reported for the same query in `system.query_log`. Used when a background worker (e.g. RESTORE) runs on
    /// a copy of the original query context but should still account its access checks to the original query.
    void setQueryPrivilegesInfo(const QueryPrivilegesInfoPtr & query_privileges_info_) { query_privileges_info = query_privileges_info_; }
    void addQueryPrivilegesInfo(const String & privilege, bool granted) const;

    /// For table functions s3/file/url/hdfs/input we can use structure from
    /// insertion table depending on select expression.
    StoragePtr executeTableFunction(const ASTPtr & table_expression, const ASTSelectQuery * select_query_hint = nullptr);
    /// Overload for the analyzer. Structure inference is performed in QueryAnalysisPass.
    /// The execution_context is used for the actual table function execution
    /// (to respect per-subquery SETTINGS), while `this` context is used for caching.
    /// The cache key incorporates a hash of the settings changes so that identical table functions
    /// with the same settings are still reused from cache.
    StoragePtr executeTableFunction(
        const ASTPtr & table_expression,
        const TableFunctionPtr & table_function_ptr,
        const ContextPtr & execution_context);

    StoragePtr buildParameterizedViewStorage(const String & database_name, const String & table_name, const NameToNameMap & param_values) const;

    void addViewSource(const StoragePtr & storage);
    StoragePtr getViewSource() const;
    void clearViewSource();
    void ignoreCallerFiltersForViewSource() { view_source_ignores_additional_table_filters = true; }
    bool ignoresAdditionalTableFilters(const IStorage & storage) const;

    String getCurrentDatabase() const;
    String getCurrentQueryId() const { return client_info.current_query_id; }

    /// The name of the SQL-defined HTTP handler that invoked the query, if any (see `currentHandler`).
    /// Stored in `client_info` so it is serialized on distributed fan-out (visible on remote shards).
    String getHTTPHandlerName() const { return client_info.http_handler_name; }
    void setHTTPHandlerName(const String & name) { client_info.http_handler_name = name; }
    /// The HTTP request URL (path and query string) that invoked the query, if any (see `currentRequestURL`).
    /// Stored in `client_info` so it is serialized on distributed fan-out (visible on remote shards).
    String getHTTPRequestURL() const { return client_info.http_request_url; }
    void setHTTPRequestURL(const String & url) { client_info.http_request_url = url; }

    /// Id of initiating query for distributed queries; or current query id if it's not a distributed query.
    String getInitialQueryId() const;

    void setCurrentDatabase(const String & name);
    /// Set current_database without validating that database exists.
    /// Use during bootstrap/restore scenarios where database may not be loaded yet.
    /// With `allow_empty`, an empty name leaves the context without a current database.
    void setCurrentDatabaseUnchecked(const String & name, bool allow_empty = false);
    /// Set current_database for global context. We don't validate that database
    /// exists because it should be set before databases loading.
    void setCurrentDatabaseNameInGlobalContext(const String & name);
    void setCurrentQueryId(const String & query_id);

    void killCurrentQuery() const;
    bool isCurrentQueryKilled() const;

    bool hasInsertionTable() const { return !insertion_table_info.table.empty(); }
    bool hasInsertionTableColumnNames() const { return insertion_table_info.column_names.has_value(); }
    bool hasInsertionTableColumnsDescription() const { return insertion_table_info.columns_description != nullptr; }
    void setInsertionTable(StorageID db_and_table, std::optional<Names> column_names = std::nullopt, std::shared_ptr<ColumnsDescription> column_description = nullptr);
    const StorageID & getInsertionTable() const { return insertion_table_info.table; }
    const std::optional<Names> & getInsertionTableColumnNames() const{ return insertion_table_info.column_names; }
    const std::shared_ptr<ColumnsDescription> & getInsertionTableColumnsDescription() const { return insertion_table_info.columns_description; }

    void setInsertSource(std::optional<InsertSource> source) { insert_source = source; }
    const std::optional<InsertSource> & getInsertSource() const { return insert_source; }

    void setDistributed(bool is_distributed_) { is_distributed = is_distributed_; }
    bool isDistributed() const { return is_distributed; }

    bool isUnderRestore() const { return is_under_restore; }
    void setUnderRestore(bool under_restore) { is_under_restore = under_restore; }

    String getDefaultFormat() const;    /// If default_format is not specified, some global default format is returned.
    void setDefaultFormat(const String & name);

    String getInsertFormat() const;
    void setInsertFormat(const String & name);

    const String & getHTTPCombinedFilter() const;
    void setHTTPCombinedFilter(const String & filter);

    MultiVersion<Macros>::Version getMacros() const;
    void setMacros(std::unique_ptr<Macros> && macros);

    bool displaySecretsInShowAndSelect() const;
    Settings getSettingsCopy() const;
    const Settings & getSettingsRef() const { return *settings; }
    void setSettings(const Settings & settings_);

    /// Set settings by name.
    void setSetting(std::string_view name, const String & value);
    void setSetting(std::string_view name, const Field & value);
    void setServerSetting(std::string_view name, const Field & value);
    void applySettingChange(const SettingChange & change);
    void applySettingsChanges(const SettingsChanges & changes);

    /// Checks the constraints.
    void checkSettingsConstraints(const AlterSettingsProfileElements & profile_elements, SettingSource source);
    /// A write which overwrites users, roles or settings profiles must not remove a setting the current user
    /// is constrained on: `ALTER` gives each new definition by `update`, `CREATE ... OR REPLACE` by `new_entities`.
    using AccessEntityUpdate
        = std::function<std::shared_ptr<const IAccessEntity>(const std::shared_ptr<const IAccessEntity> &, const UUID &)>;
    void checkSettingsConstraintsForOverwrite(const std::vector<UUID> & ids, const AccessEntityUpdate & update) const;
    void checkSettingsConstraintsForOverwrite(
        const std::vector<std::shared_ptr<const IAccessEntity>> & new_entities, const String & storage_name) const;
    void checkSettingsConstraints(const SettingChange & change, SettingSource source);
    void checkSettingsConstraints(const SettingsChanges & changes, SettingSource source);
    void checkSettingsConstraints(SettingsChanges & changes, SettingSource source);
    void checkSettingsConstraintsForSettingsReset(const std::vector<String> & names, SettingSource source);
    /// Clamping counterpart of `checkSettingsConstraintsForSettingsReset`: reduces `names` to the resets
    /// allowed by the constraints and returns in `clamped_changes` the assignments replacing the clamped ones,
    /// and in `unchanged_names` the allowed resets that keep the current value.
    void clampSettingsConstraintsForSettingsReset(
        std::vector<String> & names, SettingsChanges & clamped_changes, std::vector<String> & unchanged_names, SettingSource source);
    /// For the resets of a statement that also changes `profile`: `changes_applied_first` decides their constraints.
    void checkSettingsConstraintsForSettingsReset(const std::vector<String> & names, const SettingsChanges & changes_applied_first, SettingSource source);
    void clampToSettingsConstraints(SettingsChanges & changes, SettingSource source);
    void clampToSettingsConstraintsRejectingInvalidChanges(SettingsChanges & changes, SettingSource source);
    /// Applies the `SETTINGS` clause of a nested (sub)query - `changes` and the `SETTINGS name = DEFAULT`
    /// resets - clamped to the settings constraints instead of throwing, as for other settings crossing
    /// execution contexts; an unknown name or an uncastable value throws, as for a top-level clause.
    /// Changes are applied one at a time, each clamped against the settings the preceding ones left, so
    /// that the clause reads last-wins. A change that keeps the value is still applied, so that an explicit
    /// assignment is not overridden by a `compatibility` in the same clause. Returns what took effect:
    /// the surviving changes with their clamped values (a reset clamped by `MIN` / `MAX` among them, as the
    /// assignment it became), and the resets the constraints do not refuse.
    NestedQuerySettings applyNestedQuerySettingsClamped(const SettingsChanges & changes, const std::vector<String> & default_settings);
    void checkMergeTreeSettingsConstraints(const MergeTreeSettings & merge_tree_settings, const SettingsChanges & changes) const;

    /// Reset settings to the default in effect for them, which under an active `compatibility` is the value of that version.
    void resetSettingsToDefaultValue(const std::vector<String> & names);

    /// Reports the obsolete settings among the ones a query reset to the default (e.g. `SET name = DEFAULT`),
    /// as `applySettingChange` does for the changed ones. Not done by `resetSettingsToDefaultValue` itself,
    /// because it is also used for internal resets, such as on scratch copies during constraint checks.
    void reportObsoleteSettingsReset(const std::vector<String> & names) const;

    /// Returns the current constraints (can return null).
    std::shared_ptr<const SettingsConstraintsAndProfileIDs> getSettingsConstraintsAndCurrentProfiles() const;
    void setSettingsConstraintsAndCurrentProfiles(std::shared_ptr<const SettingsConstraintsAndProfileIDs> constraints_and_profiles);

    AsyncLoader & getAsyncLoader() const;

    /// Global limit on source connections `ReaderExecutor` keeps open for sequential-read
    /// reuse (lazily created from `max_remote_read_connections`).
    std::shared_ptr<LongConnectionLimit> getLongConnectionLimit() const;

    const ExternalDictionariesLoader & getExternalDictionariesLoader() const;
    ExternalDictionariesLoader & getExternalDictionariesLoader();
    const EmbeddedDictionaries & getEmbeddedDictionaries() const;
    EmbeddedDictionaries & getEmbeddedDictionaries();
    void tryCreateEmbeddedDictionaries() const;
    /// Registers the dictionaries from the configuration files without loading them, so the tables referring to them can be attached.
    void registerDictionariesBeforeLoadingMetadata(const Poco::Util::AbstractConfiguration & config);
    void loadOrReloadDictionaries(const Poco::Util::AbstractConfiguration & config);
    void waitForDictionariesLoad() const;

    const ExternalUserDefinedExecutableFunctionsLoader & getExternalUserDefinedExecutableFunctionsLoader() const;
    ExternalUserDefinedExecutableFunctionsLoader & getExternalUserDefinedExecutableFunctionsLoader();
    const IUserDefinedSQLObjectsStorage & getUserDefinedSQLObjectsStorage() const;
    IUserDefinedSQLObjectsStorage & getUserDefinedSQLObjectsStorage();
    void loadOrReloadUserDefinedExecutableFunctions(const Poco::Util::AbstractConfiguration & config);

    /// Load driver definitions from configuration files matching `<user_defined_executable_function_drivers_config>` patterns.
    void loadUserDefinedExecutableFunctionDrivers(const Poco::Util::AbstractConfiguration & config) const;

    std::shared_ptr<IWorkloadEntityStorage> getWorkloadEntityStoragePtr() const;

    bool hasWasmModuleManager() const;
    WasmModuleManager & getWasmModuleManager() const;

#if USE_NLP
    Lemmatizers & getLemmatizers() const;
#endif

    BackupsWorker & getBackupsWorker() const;

    /// Makes further BACKUP and RESTORE queries fail instead of starting a new operation.
    void stopAcceptingNewBackupsAndRestores() const;

    void waitAllBackupsAndRestores() const;

    /// Stopping the DDL worker first registers every part of an ON CLUSTER backup or restore it runs, so that the wait covers them.
    void stopDDLWorkerAndWaitAllBackupsAndRestores() const;

    /// Returns false if `deadline` was reached while some operation was still running.
    bool cancelAllBackupsAndRestores(std::optional<std::chrono::steady_clock::time_point> deadline = {}) const;

    /// Returns true if some backup or restore has not reached a final status yet. Never waits.
    bool hasUnfinishedBackupsAndRestores() const;

    std::shared_ptr<BackupsInMemoryHolder> getBackupsInMemory();
    std::shared_ptr<const BackupsInMemoryHolder> getBackupsInMemory() const;

    /// I/O formats.
    /// The overloads without FormatSettings exist so that this header does not need its definition.
    InputFormatPtr getInputFormat(const String & name, ReadBuffer & buf, const Block & sample, UInt64 max_block_size) const;
    InputFormatPtr getInputFormat(
        const String & name,
        ReadBuffer & buf,
        const Block & sample,
        UInt64 max_block_size,
        const std::optional<FormatSettings> & format_settings,
        const std::optional<UInt64> & max_block_size_bytes = std::nullopt,
        const std::optional<UInt64> & min_block_size_rows = std::nullopt,
        const std::optional<UInt64> & min_block_size_bytes = std::nullopt) const;

    OutputFormatPtr getOutputFormat(const String & name, WriteBuffer & buf, const Block & sample) const;
    OutputFormatPtr getOutputFormat(const String & name, WriteBuffer & buf, const Block & sample, const std::optional<FormatSettings> & format_settings) const;
    OutputFormatPtr getOutputFormatParallelIfPossible(const String & name, WriteBuffer & buf, const Block & sample) const;
    OutputFormatPtr getOutputFormatParallelIfPossible(const String & name, WriteBuffer & buf, const Block & sample, const std::optional<FormatSettings> & format_settings) const;

    InterserverIOHandler & getInterserverIOHandler();
    const InterserverIOHandler & getInterserverIOHandler() const;

    /// How other servers can access this for downloading replicated data.
    void setInterserverIOAddress(const String & host, UInt16 port);
    std::pair<String, UInt16> getInterserverIOAddress() const;

    /// Credentials which server will use to communicate with others
    void updateInterserverCredentials(const Poco::Util::AbstractConfiguration & config);
    InterserverCredentialsPtr getInterserverCredentials() const;

    /// Interserver requests scheme (http or https)
    void setInterserverScheme(const String & scheme);
    String getInterserverScheme() const;

    /// Storage of allowed hosts from config.xml
    void setRemoteHostFilter(const Poco::Util::AbstractConfiguration & config);
    const RemoteHostFilter & getRemoteHostFilter() const;

    /// Storage of forbidden HTTP headers from config.xml
    void setHTTPHeaderFilter(const Poco::Util::AbstractConfiguration & config);
    const HTTPHeaderFilter & getHTTPHeaderFilter() const;

    size_t getMaxPartNumToWarn() const;
    size_t getMaxPendingMutationsToWarn() const;
    size_t getMaxPendingMutationsExecutionTimeToWarn() const;

#define APPLY_FOR_CONTEXT_LIMITED_ENTITIES_WITH_WARNING(M) \
    M(named_collection, NamedCollection, 1000lu, max_named_collection_num_to_warn, "max_named_collection_num_to_warn") \
    M(table, Table, 5000lu, max_table_num_to_warn, "max_table_num_to_warn") \
    M(replicated_table, ReplicatedTable, 3000lu, max_replicated_table_num_to_warn, "max_replicated_table_num_to_warn") \
    M(view, View, 10000lu, max_view_num_to_warn, "max_view_num_to_warn") \
    M(dictionary, Dictionary, 1000lu, max_dictionary_num_to_warn, "max_dictionary_num_to_warn") \
    M(database, Database, 1000lu, max_database_num_to_warn, "max_database_num_to_warn")

#define APPLY_FOR_CONTEXT_LIMITED_ENTITIES_WITH_THROW(M) \
    M(named_collection, NamedCollection, 0lu, max_named_collection_num_to_throw, "max_named_collection_num_to_throw") \
    M(table, Table, 0lu, max_table_num_to_throw, "max_table_num_to_throw") \
    M(view, View, 0lu, max_view_num_to_throw, "max_view_num_to_throw") \
    M(dictionary, Dictionary, 0lu, max_dictionary_num_to_throw, "max_dictionary_num_to_throw") \
    M(database, Database, 0lu, max_database_num_to_throw, "max_database_num_to_throw") \
    M(replicated_table, ReplicatedTable, 0lu, max_replicated_table_num_to_throw, "max_replicated_table_num_to_throw")

#define DECLARE_ENTITY_LIMIT_WITH_WARNING(ename, EName, warn_default, warn_setting, warn_setting_name) \
    size_t getMax##EName##NumToWarn() const; \
    void setMax##EName##NumToWarn(size_t max_##ename##_to_warn);
    APPLY_FOR_CONTEXT_LIMITED_ENTITIES_WITH_WARNING(DECLARE_ENTITY_LIMIT_WITH_WARNING)
#undef DECLARE_ENTITY_LIMIT_WITH_WARNING

#define DECLARE_ENTITY_LIMIT_WITH_THROW(ename, EName, throw_default, throw_setting, throw_setting_name) \
    size_t getMax##EName##NumToThrow() const; \
    void setMax##EName##NumToThrow(size_t max_##ename##_to_throw);
    APPLY_FOR_CONTEXT_LIMITED_ENTITIES_WITH_THROW(DECLARE_ENTITY_LIMIT_WITH_THROW)
#undef DECLARE_ENTITY_LIMIT_WITH_THROW

    void setMaxPartNumToWarn(size_t max_part_to_warn);
    // Based on asynchronous metrics
    void setMaxPendingMutationsToWarn(size_t max_pending_mutations_to_warn);
    void setMaxPendingMutationsExecutionTimeToWarn(size_t max_pending_mutations_execution_time_to_warn);

    double getMinOSCPUWaitTimeRatioToDropConnection() const;
    double getMaxOSCPUWaitTimeRatioToDropConnection() const;
    void setOSCPUOverloadSettings(double min_os_cpu_wait_time_ratio_to_drop_connection, double max_os_cpu_wait_time_ratio_to_drop_connection);

    bool getS3QueueDisableStreaming() const;
    void setS3QueueDisableStreaming(bool s3queue_disable_streaming) const;

    bool getMessageQueueDisableInsertion() const;

    /// How many extra poll cycles a Keeper-backed Kafka consumer keeps its assignment before
    /// refreshing its Keeper locks. Mutated at runtime by the config reloader, so read it per use.
    UInt64 getKafkaLocksRefreshPolls() const;
    void setKafkaLocksRefreshPolls(UInt64 stream_kafka_locks_refresh_polls) const;

    /// The server-level distributed cache switches. They live in `shared`, which is common to every context
    /// (including the background and buffer contexts created once at startup), so a config reload is observed
    /// by background operations as well. A query may deviate from them with the `force_*` settings.
    bool getReadThroughDistributedCache() const;
    void setReadThroughDistributedCache(bool read_through_distributed_cache) const;

    bool getWriteThroughDistributedCache() const;
    void setWriteThroughDistributedCache(bool write_through_distributed_cache) const;

    /// Settings of the distributed cache connections for temporary data, applied without a restart.
    DistributedCachePoolBehaviourOnLimit getDistributedCacheTemporaryDataPoolBehaviourOnLimit() const;
    void setDistributedCacheTemporaryDataPoolBehaviourOnLimit(DistributedCachePoolBehaviourOnLimit value) const;

    UInt64 getDistributedCacheTemporaryDataMaxConnectionsBypassingPool() const;
    void setDistributedCacheTemporaryDataMaxConnectionsBypassingPool(UInt64 value) const;

    /// The switches with this context's `force_*` setting applied. The global context ignores that setting:
    /// it is the startup snapshot serving operations without a query context, which follow the server switch.
    bool resolveReadThroughDistributedCache() const;
    bool resolveWriteThroughDistributedCache() const;

    /// The port that the server listens for executing SQL queries.
    UInt16 getTCPPort() const;

    std::optional<UInt16> getTCPPortSecure() const;

    /// Register a server listener port. May be called concurrently from
    /// `SYSTEM START LISTEN` at runtime (in `clickhouse-local`); re-registering
    /// the same `port_name` overwrites the previous value, e.g. when an
    /// ephemeral port-0 listener is stopped and started again on a new port.
    void registerServerPort(String port_name, UInt16 port);

    UInt16 getServerPort(const String & port_name) const;

    /// For methods below you may need to acquire the context lock by yourself.

    ContextMutablePtr getQueryContext() const;
    bool hasQueryContext() const { return !query_context.expired(); }
    bool isInternalSubquery() const;

    ContextMutablePtr getSessionContext() const;
    bool hasSessionContext() const { return !session_context.expired(); }

    ContextMutablePtr getGlobalContext() const;

    static ContextPtr getGlobalContextInstance() { return global_context_instance; }

    bool hasGlobalContext() const { return !global_context.expired(); }
    bool isGlobalContext() const
    {
        auto ptr = global_context.lock();
        return ptr && ptr.get() == this;
    }

    bool hasBackgroundContext() const;
    bool isBackgroundContext() const
    {
        return is_background_operation;
    }
    void setBackgroundOperation() { is_background_operation = true; }
    ContextMutablePtr getBackgroundContext() const;

    ContextMutablePtr getBufferContext() const;

    void setQueryContext(ContextMutablePtr context_) { query_context = context_; }
    void setSessionContext(ContextMutablePtr context_) { session_context = context_; }

    void makeQueryContext();
    void makeQueryContextForMerge(const MergeTreeSettings & merge_tree_settings);
    void makeQueryContextForMutate(const MergeTreeSettings & merge_tree_settings);
    void makeSessionContext();
    void makeGlobalContext();
    void makeBackgroundContext(const Poco::Util::AbstractConfiguration & config);

    void setProgressCallback(ProgressCallback callback);
    /// Used in executeQuery() to pass it to the QueryPipeline.
    ProgressCallback getProgressCallback() const;

    void setFileProgressCallback(FileProgressCallback && callback) { file_progress_callback = callback; }
    FileProgressCallback getFileProgressCallback() const { return file_progress_callback; }

    void setInteractiveCancelCallback(InteractiveCancelCallback && callback) { interactive_cancel_callback = callback; }
    InteractiveCancelCallback getInteractiveCancelCallback() const { return interactive_cancel_callback.get(); }

    void setClientConnectedCallback(ClientConnectedCallback && callback) { client_connected_callback = callback; }
    ClientConnectedCallback getClientConnectedCallback() const { return client_connected_callback.get(); }

    /** Set in executeQuery and InterpreterSelectQuery. Then it is used in QueryPipeline,
      *  to update and monitor information about the total number of resources spent for the query.
      */
    void setProcessListElement(QueryStatusPtr elem);
    /// Can return nullptr if the query was not inserted into the ProcessList.
    QueryStatusPtr getProcessListElement() const;
    QueryStatusPtr getProcessListElementSafe() const;

    /// Hash of the normalized query text. Set once before execution; used to account resources of
    /// `NORMALIZED_QUERY_HASH` quotas (e.g. on the insert path, where the hash is not otherwise available).
    void setNormalizedQueryHash(UInt64 normalized_query_hash_);
    UInt64 getNormalizedQueryHash() const;

    /// List all queries.
    ProcessList & getProcessList();
    const ProcessList & getProcessList() const;

    OvercommitTracker * getGlobalOvercommitTracker() const;

    SessionTracker & getSessionTracker();

    MergeList & getMergeList();
    const MergeList & getMergeList() const;

    MovesList & getMovesList();
    const MovesList & getMovesList() const;

    ReplicatedFetchList & getReplicatedFetchList();
    const ReplicatedFetchList & getReplicatedFetchList() const;

    RefreshSet & getRefreshSet();
    const RefreshSet & getRefreshSet() const;

    /// If the current session is expired at the time of the call, synchronously creates and returns a new session with the startNewSession() call.
    /// If no ZooKeeper configured, throws an exception.
    std::shared_ptr<zkutil::ZooKeeper> getZooKeeper() const;
    /// Same as above but return a zookeeper connection from auxiliary_zookeepers configuration entry.
    std::shared_ptr<zkutil::ZooKeeper> getAuxiliaryZooKeeper(const String & name) const;
    /// If name == "default", same as getZooKeeper(), otherwise same as getAuxiliaryZooKeeper().
    std::shared_ptr<zkutil::ZooKeeper> getDefaultOrAuxiliaryZooKeeper(const String & name) const;
    /// return Auxiliary Zookeeper map
    std::map<String, zkutil::ZooKeeperPtr> getAuxiliaryZooKeepers() const;

    int64_t getZooKeeperLastZXIDSeen() const;

    /// Try to connect to Keeper using get(Auxiliary)ZooKeeper. Useful for
    /// internal Keeper start (check connection to some other node). Return true
    /// if connected successfully (without exception) or our zookeeper client
    /// connection configured for some other cluster without our node.
    bool tryCheckClientConnectionToMyKeeperCluster() const;

    UInt32 getZooKeeperSessionUptime() const;
    UInt64 getClientProtocolVersion() const;
    void reconnectZooKeeper(const String & reason) const;
    void setClientProtocolVersion(UInt64 version);

#if USE_NURAFT
    std::shared_ptr<KeeperDispatcher> getKeeperDispatcher() const;
    std::shared_ptr<KeeperDispatcher> tryGetKeeperDispatcher() const;
#endif
    void initializeKeeperDispatcher(bool start_async) const;
    void signalKeeperDispatcherShutdown() const;
    void shutdownKeeperDispatcherBeforeConnectionsFinish() const;
    void shutdownKeeperDispatcherAfterConnectionsFinish(bool closed_all_connections) const;
    void updateKeeperConfiguration(const Poco::Util::AbstractConfiguration & config) const;

    /// The provider for the named worker cluster (empty = default), built on first use.
    StatelessWorkersProviderPtr getStatelessWorkersProvider(const String & cluster_name) const;
    std::shared_ptr<StatelessWorkersProviderRegistry> getStatelessWorkersProviderRegistry() const;
    void reloadStatelessWorkersConfig(const Poco::Util::AbstractConfiguration & config) const;
    /// The query's provider, resolved once so plan sizing and the allocation use the same workers.
    StatelessWorkersProviderPtr getStatelessWorkersProvider() const;
    /// The query's allocation, shared by all of its distributed plans.
    StatelessWorkerAllocationPtr getOrCreateStatelessWorkerAllocation() const;
    /// The name `system.query_log` shows for the cluster the query allocated workers from, empty if it allocated none.
    String getStatelessWorkerClusterForQueryLog() const;

    /// Set auxiliary zookeepers configuration at server starting or configuration reloading.
    void reloadAuxiliaryZooKeepersConfigIfChanged(const ConfigurationPtr & config);
    /// Has ready or expired ZooKeeper
    bool hasZooKeeper() const;
    /// Has ready or expired auxiliary ZooKeeper
    bool hasAuxiliaryZooKeeper(const String & name) const;
    // Reload Zookeeper
    void reloadZooKeeperIfChanged(const ConfigurationPtr & config) const;

    void reloadQueryMaskingRulesIfChanged(const ConfigurationPtr & config) const;

    void handleSystemZooKeeperConnectionLogAfterInitializationIfNeeded();

    /// --- Caches ------------------------------------------------------------------------------------------

    void setUncompressedCache(const String & cache_policy, size_t max_size_in_bytes, double size_ratio);
    void updateUncompressedCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size);
    std::shared_ptr<UncompressedCache> getUncompressedCache() const;
    void clearUncompressedCache() const;

    void setPageCache(
        std::chrono::milliseconds history_window, const String & cache_policy, double size_ratio,
        size_t min_size_in_bytes, size_t max_size_in_bytes, double free_memory_ratio,
        size_t num_shards);
    std::shared_ptr<PageCache> getPageCache() const;
    void clearPageCache() const;

#if USE_GPU
    /// Takes the GPU with the `gpu_*` server settings. It is called at the start of the server when `enable_gpu` is
    /// set, before any query, and the device is released at shutdown.
    void setGPU(const ServerSettings & server_settings);
    /// Throws when `enable_gpu` is not set.
    GPU::GPUDevice & getGPU() const;
    /// Applies the limits of the cache of the kernels compiled for expressions from the reloaded `server_settings`.
    /// Without a GPU there is no cache to resize, as `enable_gpu` takes effect only at the start of the server.
    void updateGPUKernelCacheConfiguration(const ServerSettings & server_settings);
    /// The limits of that cache, in bytes and in kernels, or zeros without a GPU.
    std::pair<size_t, size_t> getGPUKernelCacheLimits() const;
#endif

    void setMarkCache(const String & cache_policy, size_t max_cache_size_in_bytes, double size_ratio);
    void updateMarkCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size);
    std::shared_ptr<MarkCache> getMarkCache() const;
    void clearMarkCache() const;
    ThreadPool & getLoadMarksThreadpool() const;

    /// UNIQUE KEY index cache: ClickHouse-side `CacheBase` adapter
    /// over the RocksDB block cache used by SST-backed UNIQUE KEY indexes.
    void setUniqueKeyIndexCache(const String & cache_policy, size_t max_cache_size_in_bytes, double size_ratio);
    void updateUniqueKeyIndexCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size);
    std::shared_ptr<UniqueKeyIndexCache> getUniqueKeyIndexCache() const;
    void clearUniqueKeyIndexCache() const;

    /// UNIQUE KEY delete-bitmap cache. Registration mirrors `setMarkCache` /
    /// `setPrimaryIndexCache`. `max_cache_size_in_bytes == 0` leaves the
    /// cache unregistered — callers get `nullptr` from `getDeleteBitmapCache`.
    void setDeleteBitmapCache(const String & cache_policy, size_t max_cache_size_in_bytes, double size_ratio);
    void updateDeleteBitmapCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size);
    std::shared_ptr<DeleteBitmapCache> getDeleteBitmapCache() const;
    void clearDeleteBitmapCache() const;

    /// UNIQUE KEY SST reader cache: shares opened SST readers across INSERT dedup
    /// probes. Size 0 leaves it unregistered (callers get `nullptr`).
    void setUniqueKeySSTReaderCache(const String & cache_policy, size_t max_cache_size_in_bytes, double size_ratio);
    void updateUniqueKeySSTReaderCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size);
    std::shared_ptr<UniqueKeySSTReaderCache> getUniqueKeySSTReaderCache() const;
    void clearUniqueKeySSTReaderCache() const;

    void setPrimaryIndexCache(const String & cache_policy, size_t max_cache_size_in_bytes, double size_ratio);
    void updatePrimaryIndexCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size);
    std::shared_ptr<PrimaryIndexCache> getPrimaryIndexCache() const;
    void clearPrimaryIndexCache() const;

    void setStatisticsCache(const String & cache_policy, size_t max_cache_size_in_bytes, double size_ratio);
    void updateStatisticsCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size);
    std::shared_ptr<StatisticsCache> getStatisticsCache() const;
    void clearStatisticsCache() const;
    void setColumnsCache(const String & cache_policy, size_t max_size_in_bytes, double size_ratio);
    /// `default_size` is the size to use when `columns_cache_size` is absent from `config`, see `getDefaultColumnsCacheSize`.
    void updateColumnsCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t default_size, size_t max_cache_size);
    ColumnsCachePtr getColumnsCache() const;
    void clearColumnsCache() const;

    /// Untracked memory holder for SYSTEM ALLOCATE UNTRACKED MEMORY / SYSTEM FREE UNTRACKED MEMORY
    SystemAllocatedMemoryHolderPtr getSystemAllocatedMemoryHolder() const;
    void allowSystemAllocateMemory(bool allow);

    /// See users_to_ignore_early_memory_limit_check in ServerSettings
    std::shared_ptr<std::unordered_set<std::string>> getUsersToIgnoreEarlyMemoryLimitCheck() const;
    void setUsersToIgnoreEarlyMemoryLimitCheck(std::string users);

    void setIndexUncompressedCache(const String & cache_policy, size_t max_size_in_bytes, double size_ratio);
    void updateIndexUncompressedCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size);
    std::shared_ptr<UncompressedCache> getIndexUncompressedCache(bool only_if_enabled = true) const;
    void clearIndexUncompressedCache() const;

    void setIndexMarkCache(const String & cache_policy, size_t max_cache_size_in_bytes, double size_ratio);
    void updateIndexMarkCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size);
    std::shared_ptr<MarkCache> getIndexMarkCache() const;
    void clearIndexMarkCache() const;

    void setVectorSimilarityIndexCache(const String & cache_policy, size_t max_size_in_bytes, size_t max_entries, double size_ratio);
    void updateVectorSimilarityIndexCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size);
    std::shared_ptr<VectorSimilarityIndexCache> getVectorSimilarityIndexCache() const;
    void clearVectorSimilarityIndexCache(const StorageID & table_id = StorageID::createEmpty()) const;

    void setTextIndexTokensCache(const String & cache_policy, size_t max_size_in_bytes, size_t max_entries, double size_ratio);
    void updateTextIndexTokensCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size);
    std::shared_ptr<TextIndexTokensCache> getTextIndexTokensCache() const;
    void clearTextIndexTokensCache() const;

    void setTextIndexHeaderCache(const String & cache_policy, size_t max_size_in_bytes, size_t max_entries, double size_ratio);
    void updateTextIndexHeaderCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size);
    std::shared_ptr<TextIndexHeaderCache> getTextIndexHeaderCache() const;
    void clearTextIndexHeaderCache() const;

    void setTextIndexPostingsCache(const String & cache_policy, size_t max_size_in_bytes, size_t max_entries, double size_ratio);
    void updateTextIndexPostingsCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size);
    std::shared_ptr<TextIndexPostingsCache> getTextIndexPostingsCache() const;
    void clearTextIndexPostingsCache() const;

    void setMMappedFileCache(size_t max_cache_size_in_num_entries);
    void updateMMappedFileCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size);
    std::shared_ptr<MMappedFileCache> getMMappedFileCache() const;
    void clearMMappedFileCache() const;

    void setQueryResultCache(size_t max_size_in_bytes, size_t max_entries, size_t max_entry_size_in_bytes, size_t max_entry_size_in_rows);
    void updateQueryResultCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size);
    std::shared_ptr<QueryResultCache> getQueryResultCache() const;
    void clearQueryResultCache(const std::optional<String> & tag) const;
    bool getCanUseQueryResultCache() const;
    void setCanUseQueryResultCache(bool can_use_query_result_cache_);

#if USE_AVRO
    void setIcebergMetadataFilesCache(const String & cache_policy, size_t max_size_in_bytes, size_t max_entries, double size_ratio);
    void updateIcebergMetadataFilesCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size);
    std::shared_ptr<IcebergMetadataFilesCache> getIcebergMetadataFilesCache() const;
    void clearIcebergMetadataFilesCache() const;

    void setPaimonMetadataFilesCache(const String & cache_policy, size_t max_size_in_bytes, size_t max_entries, double size_ratio);
    void updatePaimonMetadataFilesCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size);
    std::shared_ptr<PaimonMetadataFilesCache> getPaimonMetadataFilesCache() const;
    void clearPaimonMetadataFilesCache() const;
#endif

#if USE_PARQUET
    void setParquetMetadataCache(const String & cache_policy, size_t max_size_in_bytes, size_t max_entries, double size_ratio);
    void updateParquetMetadataCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size);
    std::shared_ptr<ParquetMetadataCache> getParquetMetadataCache() const;
    /// Same as `getParquetMetadataCache`, but returns nullptr if the cache has not been
    /// initialised (e.g. on the client side of `INSERT ... FROM INFILE`) instead of throwing.
    /// Use this from code paths that can run in such contexts.
    std::shared_ptr<ParquetMetadataCache> tryGetParquetMetadataCache() const;
    void clearParquetMetadataCache() const;
#endif

#if USE_VORTEX
    void setVortexMetadataCache(size_t max_size_in_bytes, size_t max_entries);
    void updateVortexMetadataCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size);
    /// Null if the cache has not been created, as on the client side of `INSERT ... FROM INFILE`.
    std::shared_ptr<Vortex::VortexMetadataCache> tryGetVortexMetadataCache() const;
    void clearVortexMetadataCache() const;
#endif

    void setAllowedDisksForTableEngines(std::unordered_set<String> && allowed_disks_) { allowed_disks = std::move(allowed_disks_); }
    const std::unordered_set<String> & getAllowedDisksForTableEngines() const { return allowed_disks; }

    void setQueryConditionCache(const String & cache_policy, size_t max_size_in_bytes, double size_ratio);
    void updateQueryConditionCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size);
    std::shared_ptr<QueryConditionCache> getQueryConditionCache() const;
    void clearQueryConditionCache() const;

    void setAICallResultCache(size_t max_size_in_bytes, UInt64 ttl_seconds);
    void updateAICallResultCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size);
    std::shared_ptr<AICallResultCache> getAICallResultCache() const;
    void clearAICallResultCache() const;

    /// Where a stateless worker task records query condition cache entries for the coordinator (nullptr elsewhere).
    void setQueryConditionCacheSink(QueryConditionCacheSinkPtr sink);
    QueryConditionCacheSinkPtr getQueryConditionCacheSink() const;

    void setEncryptionHeaderCache(const String & cache_policy, size_t max_size_in_bytes, double size_ratio);
    void updateEncryptionHeaderCacheConfiguration(const Poco::Util::AbstractConfiguration & config, size_t max_cache_size);
    std::shared_ptr<EncryptionHeaderCache> getEncryptionHeaderCache() const;
    void clearEncryptionHeaderCache() const;

    /** Clear the caches of the uncompressed blocks and marks.
      * This is usually done when renaming tables, changing the type of columns, deleting a table.
      *  - since caches are linked to file names, and become incorrect.
      *  (when deleting a table - it is necessary, since in its place another can appear)
      * const - because the change in the cache is not considered significant.
      */
    void clearCaches() const;

    /// -----------------------------------------------------------------------------------------------------

    void setAsynchronousMetrics(AsynchronousMetrics * asynchronous_metrics_);
    AsynchronousMetrics * getAsynchronousMetrics() const;

    ThreadPool & getPrefetchThreadpool() const;

    /// Note: prefetchThreadpool is different from threadpoolReader
    /// in the way that its tasks are - wait for marks to be loaded
    /// and make a prefetch by putting a read task to threadpoolReader.
    size_t getPrefetchThreadpoolSize() const;

    ThreadPool & getBuildVectorSimilarityIndexThreadPool() const;
    ThreadPool & getIcebergCatalogThreadpool() const;
    ThreadPool & getCacheDictionaryUpdateThreadPool() const;
    ThreadPool & getBackgroundQueryPool() const;

    /// Settings for MergeTree background tasks stored in config.xml
    BackgroundTaskSchedulingSettings getBackgroundProcessingTaskSchedulingSettings() const;
    BackgroundTaskSchedulingSettings getBackgroundMoveTaskSchedulingSettings() const;
    BackgroundTaskSchedulingSettings getBackgroundStreamingTaskSchedulingSettings() const;

    /// Create the pool if needed and return it. Returns a `shared_ptr` (not a reference) so a
    /// caller keeping the pool around cannot outlive it: `shutdown` clears the members while
    /// background tasks may still hold their pool.
    BackgroundSchedulePoolPtr getBufferFlushSchedulePool() const;
    BackgroundSchedulePoolPtr getSchedulePool() const;
    BackgroundSchedulePoolPtr getMessageBrokerSchedulePool() const;
    BackgroundSchedulePoolPtr getDistributedSchedulePool() const;
    BackgroundSchedulePoolPtr getIcebergSchedulePool() const;
    BackgroundSchedulePoolPtr getStreamingSchedulePool() const;

#if defined(OS_LINUX) || defined(OS_DARWIN)
    /// The one thread that watches the directories of all `FileLog` tables, created on the first call. Returns a
    /// `shared_ptr` that the watchers keep, so that the reactor outlives all of them even if `shutdown` runs first.
    std::shared_ptr<DirectoryWatchReactor> getDirectoryWatchReactor() const;
#endif

    /// Return the pool only if it has already been created, null otherwise, so that reading
    /// `system.background_schedule_pool` does not instantiate one.
    BackgroundSchedulePoolPtr getBufferFlushSchedulePoolIfExists() const;
    BackgroundSchedulePoolPtr getSchedulePoolIfExists() const;
    BackgroundSchedulePoolPtr getMessageBrokerSchedulePoolIfExists() const;
    BackgroundSchedulePoolPtr getDistributedSchedulePoolIfExists() const;
    BackgroundSchedulePoolPtr getIcebergSchedulePoolIfExists() const;
    BackgroundSchedulePoolPtr getStreamingSchedulePoolIfExists() const;

    /// Has distributed_ddl configuration or not.
    bool hasDistributedDDL() const;
    void setDDLWorker(std::unique_ptr<DDLWorker> ddl_worker, const LoadTaskPtrs & startup_after);
    DDLWorker & getDDLWorker() const;

    std::map<String, std::shared_ptr<Cluster>> getClusters() const;
    std::shared_ptr<Cluster> getCluster(const std::string & cluster_name) const;
    std::shared_ptr<Cluster> getCluster(const std::string & cluster_name, bool treat_local_port_as_remote) const;
    std::shared_ptr<Cluster> tryGetCluster(const std::string & cluster_name) const;
    void setClustersConfig(const ConfigurationPtr & config, bool enable_discovery = false, const String & config_name = "remote_servers");
    size_t getClustersVersion() const;

    void startClusterDiscovery();

    /// Sets custom cluster, but doesn't update configuration
    void setCluster(const String & cluster_name, const std::shared_ptr<Cluster> & cluster);
    void reloadClusterConfig() const;

    bool isDistributedCacheServer() const;
    void setDistributedCacheServer();

    /// The port of the listener of streaming exchanges of distributed queries, 0 if it is not started.
    /// The listener is started only at server startup, so a config reload does not change it.
    UInt16 getStreamingExchangeListenerPort() const;
    void setStreamingExchangeListenerPort(UInt16 port);

    /// Values of the server config that every connection needs. Loaded at startup and on every config reload,
    /// so that connections and queries do not read the config.
    struct ServerConnectionConfig
    {
        String display_name;
        String proto_caps_send = "notchunked";
        String proto_caps_recv = "notchunked";
        unsigned default_session_timeout = 60;
        unsigned max_session_timeout = 3600;
        bool has_http_options_response = false;
        std::vector<std::pair<String, String>> http_options_response_headers;
        bool enable_verbose_replicas_status = true;
        bool enable_webterminal = true;
        String webterminal_allowed_origins;
        bool auth_use_forwarded_address = false;
    };
    /// Parse the new values before the live config is replaced: a config reload does not roll back.
    static std::unique_ptr<const ServerConnectionConfig> parseServerConnectionConfig(const Poco::Util::AbstractConfiguration & config);
    void setServerConnectionConfig(std::unique_ptr<const ServerConnectionConfig> connection_config);
    std::shared_ptr<const ServerConnectionConfig> getServerConnectionConfig() const;
    bool getAuthUseForwardedAddress() const;

    Compiler & getCompiler();

    /// Call after initialization before using system logs. Call for global context.
    void initializeSystemLogs();
    bool hasSystemLogs() const;

    /// Call after initialization before using trace collector.
    void createTraceCollector();

    void initializeTraceCollector();

    /// Call after unexpected crash happen.
    void handleCrash() const;

    bool hasTraceCollector() const;

    /// Nullptr if the query log is not ready for this moment.
    std::shared_ptr<QueryLog> getQueryLog() const;
    std::shared_ptr<QueryThreadLog> getQueryThreadLog() const;
    std::shared_ptr<QueryViewsLog> getQueryViewsLog() const;
    std::shared_ptr<TraceLog> getTraceLog() const;
    std::shared_ptr<TextLog> getTextLog() const;
    std::shared_ptr<MetricLog> getMetricLog() const;
    std::shared_ptr<TransposedMetricLog> getTransposedMetricLog() const;
    std::shared_ptr<AsynchronousMetricLog> getAsynchronousMetricLog() const;
    std::shared_ptr<OpenTelemetrySpanLog> getOpenTelemetrySpanLog() const;
    std::shared_ptr<ZooKeeperLog> getZooKeeperLog() const;
    std::shared_ptr<SessionLog> getSessionLog() const;
    std::shared_ptr<TransactionsInfoLog> getTransactionsInfoLog() const;
    std::shared_ptr<ProcessorsProfileLog> getProcessorsProfileLog() const;
    std::shared_ptr<FilesystemCacheLog> getFilesystemCacheLog() const;
    std::shared_ptr<ObjectStorageQueueLog> getS3QueueLog() const;
    std::shared_ptr<ObjectStorageQueueLog> getAzureQueueLog() const;
#if ENABLE_DISTRIBUTED_CACHE
    std::shared_ptr<DistributedCacheLog> getDistributedCacheLog() const;
    std::shared_ptr<DistributedCacheServerLog> getDistributedCacheServerLog() const;
#endif
    std::shared_ptr<FilesystemReadPrefetchesLog> getFilesystemReadPrefetchesLog() const;
    std::shared_ptr<AsynchronousInsertLog> getAsynchronousInsertLog() const;
    std::shared_ptr<BackupLog> getBackupLog() const;
    std::shared_ptr<BlobStorageLog> getBlobStorageLog() const;
    std::shared_ptr<QueryMetricLog> getQueryMetricLog() const;
    std::shared_ptr<DeadLetterQueue> getDeadLetterQueue() const;
    std::shared_ptr<ZooKeeperConnectionLog> getZooKeeperConnectionLog() const;
    std::shared_ptr<AggregatedZooKeeperLog> getAggregatedZooKeeperLog() const;
    std::shared_ptr<IcebergMetadataLog> getIcebergMetadataLog() const;
    std::shared_ptr<DeltaMetadataLog> getDeltaMetadataLog() const;
    std::shared_ptr<PredicateStatisticsLog> getPredicateStatisticsLog() const;

    SystemLogs getSystemLogs() const;

    using Dashboards = std::vector<std::map<String, String>>;
    std::optional<Dashboards> getDashboards() const;
    void setDashboardsConfig(const Poco::Util::AbstractConfiguration & config);

    /// Returns an object used to log operations with parts if it possible.
    /// Provide table name to make required checks.
    std::shared_ptr<PartLog> getPartLog() const;

    std::shared_ptr<BackgroundSchedulePoolLog> getBackgroundSchedulePoolLog() const;

    const MergeTreeSettings & getMergeTreeSettings() const;
    const MergeTreeSettings & getReplicatedMergeTreeSettings() const;
    const DatabaseReplicatedSettings & getDatabaseReplicatedSettings() const;
    const DistributedSettings & getDistributedSettings() const;
    const S3SettingsByEndpoint & getStorageS3Settings() const;
    const AzureSettingsByEndpoint & getStorageAzureSettings() const;

    /// Prevents DROP TABLE if its size is greater than max_size (50GB by default, max_size=0 turn off this check)
    void setMaxTableSizeToDrop(size_t max_size);
    size_t getMaxTableSizeToDrop() const;
    void checkTableCanBeDropped(const String & database, const String & table, const size_t & table_size) const;
    void checkTableCanBeDropped(const String & database, const String & table, const size_t & table_size, const size_t & max_table_size_to_drop) const;

    /// Prevents DROP PARTITION if its size is greater than max_size (50GB by default, max_size=0 turn off this check)
    void setMaxPartitionSizeToDrop(size_t max_size);
    size_t getMaxPartitionSizeToDrop() const;
    void checkPartitionCanBeDropped(const String & database, const String & table, const size_t & partition_size) const;
    void checkPartitionCanBeDropped(const String & database, const String & table, const size_t & partition_size, const size_t & max_partition_size_to_drop) const;
    /// How many size checks on the current thread have passed by consuming the `force_drop_table` flag.
    /// Comparing the value before and after a check tells whether that particular check consumed the flag.
    static size_t getForceDropFlagConsumptionsInCurrentThread();
    /// Only for system.server_settings, actual value is stored in ConfigReloader
    void setConfigReloaderInterval(size_t value_ms);
    size_t getConfigReloaderInterval() const;

    /// Lets you select the compression codec according to the conditions described in the configuration file.
    std::shared_ptr<ICompressionCodec> chooseCompressionCodec(size_t part_size, double part_size_ratio) const;
    /// Every codec that `chooseCompressionCodec` can return.
    std::vector<std::shared_ptr<ICompressionCodec>> getAllCompressionCodecs() const;


    /// Provides storage disks
    DiskPtr getDisk(const String & name) const;
    using DiskCreator = std::function<DiskPtr(const DisksMap & disks_map)>;
    /// Returns the names of the given disks that a disk not created yet would overlap with, see
    /// `DiskSelector::findDisksOverlappingNewDisk`.
    using OverlappingDisksFinder = std::function<std::vector<String>(const std::vector<std::pair<String, DiskPtr>> & disks)>;

    /// Provides a disk defined inline with `disk(...)` in a table or database definition, creating
    /// it if it does not exist yet. The returned registration keeps the disk registered: the disk
    /// is unregistered and shut down once every table and database using it is gone.
    /// `nested` are the registrations of the disks nested in the definition of this one; a new
    /// registration takes them over, so that they outlive it. If the disk already has a registration,
    /// they stay in `nested`, and the caller destroys them.
    /// `settings_hash` identifies the definition, see `IDisk::markDiskAsCustom`.
    /// `wrapped_disk_name` is the disk a wrapper disk refers to by name (`disk = '<name>'`), or empty. If it is a
    /// custom disk not in `nested`, its registration is added to `nested`.
    /// `find_overlapping_disks` finds the released disks, not shut down yet, that the disk created by `creator` would overlap with.
    std::pair<DiskPtr, CustomDiskRegistrationPtr> getOrCreateCustomDisk(
        const String & name, UInt128 settings_hash, DiskCreator creator, CustomDiskRegistrations & nested,
        const String & wrapped_disk_name, OverlappingDisksFinder find_overlapping_disks) const;
    /// See `CustomDiskRegistry::rememberDefinitionLoadedFromExistingMetadata`.
    void rememberCustomDiskLoadedFromExistingMetadata(UInt128 settings_hash) const;
    bool isCustomDiskLoadedFromExistingMetadata(UInt128 settings_hash) const;
    /// See `CustomDiskRegistry::rememberBuiltDefinition`.
    void rememberCustomDiskBuilt(UInt128 settings_hash) const;
    bool isCustomDiskBuilt(UInt128 settings_hash) const;
    /// A registration for a custom disk that already exists, or nullptr if `name` is not one.
    /// Throws if the disk is being unregistered, see `CustomDiskRegistry::tryGet`.
    CustomDiskRegistrationPtr tryGetCustomDiskRegistration(const String & name) const;
    /// The disk `name` together with a registration for it if it is a custom disk, or nullptr otherwise.
    /// Throws if there is no such disk. The disk and the registration are looked up together, so a custom
    /// disk cannot appear between the lookup of the registration and the lookup of the disk.
    std::pair<DiskPtr, CustomDiskRegistrationPtr> getDiskWithCustomDiskRegistration(const String & name) const;
    /// The first disk of the storage policy `policy_name` together with a registration for it if it is a custom disk,
    /// or nullptr otherwise. Throws if there is no such policy. The policy, the disk and the registration are looked up
    /// together, so the disk cannot be replaced by another custom disk with the same name in between.
    std::pair<DiskPtr, CustomDiskRegistrationPtr> getFirstDiskOfStoragePolicyWithCustomDiskRegistration(const String & policy_name) const;
    /// The custom disk `name` created from the definition `settings_hash`, together with a registration for it.
    /// Both are nullptr if there is no such disk, or if its last registration is being destroyed: then the disk is
    /// about to be unregistered, and a new registration for it would not own the registrations of its nested disks.
    std::pair<DiskPtr, CustomDiskRegistrationPtr> tryGetRegisteredCustomDisk(const String & name, UInt128 settings_hash) const;
    /// A registration for the custom disk of the storage policy `policy_name`, or nullptr if it has none.
    /// Throws if there is no such policy, or if its disk is being unregistered. The policy and the
    /// registration are looked up together, so the policy cannot appear or disappear in between.
    CustomDiskRegistrationPtr getCustomDiskRegistrationOfStoragePolicy(const String & policy_name) const;
    /// The disk `name`, for `SYSTEM WAIT BLOBS CLEANUP`. If there is no such disk, but a custom disk with this name has been
    /// released (the last table or database using it is gone), waits until it is shut down, which drains its queue of blobs
    /// to remove (`BlobKillerThread::shutdown`), and returns nullptr. For a released `cache` layer, continues with the disk it
    /// wrapped: returns it if it is registered, so that its cleanup is waited for, or waits for its shutdown if it was released.
    /// Throws `UNKNOWN_DISK` if there is no such disk otherwise.
    DiskPtr getDiskOrWaitForReleasedCustomDisk(const String & name) const;
    /// Unregisters a custom disk. Called by ~CustomDiskRegistration, do not call directly.
    void releaseCustomDisk(const String & name) const;

    StoragePoliciesMap getPoliciesMap() const;
    DisksMap getDisksMap() const;
    void updateStorageConfiguration(const Poco::Util::AbstractConfiguration & config);

    /// Provides storage politics schemes
    StoragePolicyPtr getStoragePolicy(const String & name) const;
    /// Returns `nullptr` instead of throwing when the policy is not configured.
    StoragePolicyPtr tryGetStoragePolicy(const String & name) const;

    StoragePolicyPtr getStoragePolicyFromDisk(const String & disk_name) const;

    using StoragePolicyCreator = std::function<StoragePolicyPtr(const StoragePoliciesMap & storage_policies_map)>;
    StoragePolicyPtr getOrCreateStoragePolicy(const String & name, StoragePolicyCreator creator) const;
    /// Installs the policy, replacing any policy already cached under its name. The name must be temporary
    /// (`StoragePolicySelector::TMP_STORAGE_POLICY_PREFIX`), otherwise this throws.
    void addOrReplaceTemporaryStoragePolicy(StoragePolicyPtr storage_policy) const;

    /// Get the server uptime in seconds.
    double getUptimeSeconds() const;

    using ConfigReloadCallback = std::function<void()>;
    void setConfigReloadCallback(ConfigReloadCallback && callback);
    void reloadConfig() const;

    using StartStopServersCallback = std::function<void(const ServerType &)>;
    void setStartServersCallback(StartStopServersCallback && callback);
    void setStopServersCallback(StartStopServersCallback && callback);

    void startServers(const ServerType & server_type) const;
    void stopServers(const ServerType & server_type) const;

    using StopIntrospectionServersCallback = std::function<void()>;
    void setStopIntrospectionServersCallback(StopIntrospectionServersCallback && callback);

    void shutdown();
    bool isShutdownCalled() const;

    bool isInternalQuery() const { return is_internal_query; }
    void setInternalQuery(bool internal) { is_internal_query = internal; }

    bool shouldParseServerOwnedQueryWithoutLimits() const { return parse_server_owned_query_without_limits; }
    void setParseServerOwnedQueryWithoutLimits(bool value) { parse_server_owned_query_without_limits = value; }

    bool isDDLOrOnClusterInternal() const { return is_ddl_or_on_cluster_internal; }
    void setDDLOrOnClusterInternal(bool value) { is_ddl_or_on_cluster_internal = value; }

    /// A host that replays a query without its user (`ON CLUSTER`, a `Replicated` database) has full access, except for the
    /// rights to use and to see named collections: it has only `rights`, derived from the query (see `getNamedCollectionRightsOfQuery`).
    void setReplayNamedCollectionRights(AccessRightsElements rights);
    /// For a replay, adds the rights of definitions that it takes from elsewhere than its query: a backup (the initiator
    /// checked the same definitions), or the server's metadata for a short `ATTACH`. Does nothing for another query.
    void addReplayNamedCollectionRights(const AccessRightsElements & rights);
    bool isReplayWithNamedCollectionRights() const;

    bool isRecoveryFromStoredMetadata() const { return is_recovery_from_stored_metadata; }

    bool isExplainWhatIf() const { return is_explain_whatif; }
    void setExplainWhatIf() { is_explain_whatif = true; }
    bool skipsForcedHypotheticalIndexCheck() const { return skip_forced_hypothetical_index_check; }
    void setSkipForcedHypotheticalIndexCheck() { skip_forced_hypothetical_index_check = true; }
    /// A scalar subquery of a hypothetical object can run `EXPLAIN WHATIF`, whose table function runs with the query context.
    /// Returns false when the object is in validation already.
    bool tryAddHypotheticalObjectInValidation(const String & object) const;
    void removeHypotheticalObjectInValidation(const String & object) const;
    std::vector<String> getHypotheticalObjectsInValidation() const;
    void setRecoveryFromStoredMetadata(bool value) { is_recovery_from_stored_metadata = value; }

    bool isAnalyzingBackgroundExpressions() const { return is_analyzing_background_expressions; }
    void setAnalyzingBackgroundExpressions(bool value) { is_analyzing_background_expressions = value; }

    bool isCompoundTableIdentifierQualificationAllowed() const { return allow_compound_table_identifier_qualification; }
    void setAllowCompoundTableIdentifierQualification(bool value) { allow_compound_table_identifier_qualification = value; }

    /// Whether the aggregates analyzed in this context are checked against its settings (`IAggregateFunction::checkAllowedBySettings`).
    /// Not without a query context: key and default expressions of a table are analyzed under the global context.
    bool shouldCheckAggregateFunctionsAgainstSettings() const { return check_aggregate_functions_against_settings && hasQueryContext(); }
    void setCheckAggregateFunctionsAgainstSettings(bool value) { check_aggregate_functions_against_settings = value; }

    bool isViewInnerQuery() const { return is_view_inner_query; }
    void setIsViewInnerQuery(bool value) { is_view_inner_query = value; }

    bool isSQLSecurityOverriddenBody() const { return is_sql_security_overridden_body; }
    void setSQLSecurityOverriddenBody(bool value) { is_sql_security_overridden_body = value; }
    std::optional<SQLSecurityViewIsolation> getSQLSecurityViewIsolationOfBody() const { return sql_security_view_isolation_of_body; }
    void setSQLSecurityViewIsolationOfBody(SQLSecurityViewIsolation value) { sql_security_view_isolation_of_body = value; }
    /// Turns off in the body of a `SQL SECURITY DEFINER` / `NONE` view the parallel replicas modes that would hand its reads
    /// to other replicas. Called once the settings of the body are applied, and again after each `SETTINGS` clause inside it.
    void restrictParallelReplicasInSQLSecurityOverriddenBody();
    /// True for a secondary query that reads the slice of a `sampling_key` parallel replicas query
    /// assigned to it by `parallel_replicas_count` / `parallel_replica_offset`.
    bool isSamplingKeyParallelReplicasFollower() const;

    JoinAnalyzeMode getJoinAnalyzeMode() const { return join_analyze_mode; }
    void setJoinAnalyzeMode(JoinAnalyzeMode value) { join_analyze_mode = value; }

    bool isAutomaticParallelReplicasProbe() const { return is_automatic_parallel_replicas_probe; }
    void setIsAutomaticParallelReplicasProbe(bool value) { is_automatic_parallel_replicas_probe = value; }

    bool settingsDifferFromEnclosingScope() const { return settings_differ_from_enclosing_scope; }
    void setSettingsDifferFromEnclosingScope(bool value) { settings_differ_from_enclosing_scope = value; }

    [[nodiscard]] bool isExplain() const { return is_explain; }
    void setIsExplain(bool value) { is_explain = value; }

    [[nodiscard]] bool totalsWithoutStorageAccess() const { return totals_without_storage_access; }
    void setTotalsWithoutStorageAccess(bool value) { totals_without_storage_access = value; }

    /// See `allow_expressions_in_input_data`. Copies of the context inherit it.
    [[nodiscard]] bool areExpressionsInInputDataAllowed() const { return allow_expressions_in_input_data; }
    void allowExpressionsInInputData() { allow_expressions_in_input_data = true; }

    ActionLocksManagerPtr getActionLocksManager() const;

    enum class ApplicationType : uint8_t
    {
        SERVER,         /// The program is run as clickhouse-server daemon (default behavior)
        CLIENT,         /// clickhouse-client
        LOCAL,          /// clickhouse-local
        KEEPER,         /// clickhouse-keeper (also daemon)
        DISKS,          /// clickhouse-disks
        DISTRIBUTED_CACHE, /// clickhouse-distributed-cache
    };

    ApplicationType getApplicationType() const;
    void setApplicationType(ApplicationType type);

    /// Whether S3 access originating from user SQL must be denied the server's own ambient credentials
    /// (environment, IMDS/IRSA, ECS, instance profile, SSO, AWS config files, role_arn-based STS, and the
    /// GCP OAuth metadata service). Explicitly supplied credentials (in the query, or static keys in a
    /// named collection or the server `<s3>` config) are unaffected.
    /// True only in clickhouse-server with the `s3_allow_server_credentials_in_user_queries` setting
    /// disabled (the default). Always false in clickhouse-local, where the user is the operator.
    bool shouldRestrictUserQueryS3Credentials() const;

    /// Same, but uses an explicitly captured value of `s3_allow_server_credentials_in_user_queries` instead of
    /// this context's live setting. For callers whose context no longer reflects the creating session -- e.g.
    /// a cached DataLake catalog that runs against the global context -- so a permissive global/default profile
    /// cannot override the stricter value that applied when the object was created.
    bool shouldRestrictUserQueryS3Credentials(bool allow_server_credentials_in_user_queries) const;

    /// Sets default_profile and system_profile, must be called once during the initialization
    void setDefaultProfiles(const Poco::Util::AbstractConfiguration & config);
    String getDefaultProfileName() const;
    String getSystemProfileName() const;

    /// Base path for format schemas
    String getFormatSchemaPath() const;
    void setFormatSchemaPath(const String & path);

    /// Path to the folder containing the proto files for the well-known Protobuf types
    String getGoogleProtosPath() const;
    void setGoogleProtosPath(const String & path);

    std::pair<Context::SampleBlockCache *, std::unique_lock<std::mutex>> getSampleBlockCache() const;
    QueryMetadataCachePtr getQueryMetadataCache() const;
    void setQueryMetadataCache(const QueryMetadataCachePtr & query_metadata_cache_);

    /// Query parameters for prepared statements.
    /// The writers below take `mutex`, and so does `createCopy`.
    /// `getQueryParameters` returns a reference without taking it, so it is only for a context
    /// that no other thread modifies, such as the context of the current query.
    /// For a context that is shared between threads (the session context), use `getQueryParametersCopy`.
    bool hasQueryParameters() const;
    const NameToNameMap & getQueryParameters() const;
    NameToNameMap getQueryParametersCopy() const;

    /// Throws if parameter with the given name already set.
    void setQueryParameter(const String & name, const String & value);
    void setQueryParameters(const NameToNameMap & parameters);

    /// Overrides values of existing parameters.
    void addQueryParameters(const NameToNameMap & parameters);


    IHostContextPtr & getHostContext();
    const IHostContextPtr & getHostContext() const;

    /// Initialize context of distributed DDL query with Replicated database.
    void initZooKeeperMetadataTransaction(ZooKeeperMetadataTransactionPtr txn, bool attach_existing = false);
    /// Returns context of current distributed DDL query or nullptr.
    ZooKeeperMetadataTransactionPtr getZooKeeperMetadataTransaction() const;
    /// Detaches a copy of a query context from the transaction of that query.
    /// The transaction can be committed only once, so a nested query that must not commit it runs without it.
    void resetZooKeeperMetadataTransaction();

    /// Tells DatabaseReplicated to make this query conditional: it'll only succeed if table with the given UUID exists.
    /// Used by refreshable materialized views to prevent creating inner tables after the MV is dropped.
    /// A CREATE with a parent table re-creates the view's inner table from its stored definition.
    /// A RENAME moves only a table created with the same parent.
    void setParentTable(UUID uuid);
    std::optional<UUID> getParentTable() const;
    /// Allows cancelling DDL query in DatabaseReplicated. Usage:
    ///  1. Call this.
    ///  2. Do a query that goes through DatabaseReplicated's DDL queue (e.g. CREATE TABLE).
    ///  3. The query will wait to complete all previous queries in DDL queue before running this one.
    ///     You can interrupt this wait (and cancel the query from step 2) by cancelling the StopToken.
    ///     (In particular, such cancellation can be done from DDL worker thread itself.
    ///      We do it when dropping refreshable materialized views.)
    ///  4. If the query was interrupted, it'll throw a QUERY_WAS_CANCELLED and will have no effect.
    ///     If the query already started execution, interruption won't happen, and the query will complete normally.
    void setDDLQueryCancellation(StopToken cancel);
    StopToken getDDLQueryCancellation() const;
    /// Allows adding extra zookeeper operations to the transaction that enqueues a DDL query in DatabaseReplicated.
    void setDDLAdditionalChecksOnEnqueue(Coordination::Requests requests);
    Coordination::Requests getDDLAdditionalChecksOnEnqueue() const;

    /// Called by the interpreter after the query has passed its checks,
    /// right before it starts its main work.
    void onQueryExecutionStarted() const;
    void setQueryExecutionStartedCallback(QueryExecutionStartedCallback callback);
    const QueryExecutionStartedCallback & getQueryExecutionStartedCallback() const;

    void checkTransactionsAreAllowed(bool explicit_tcl_query = false) const;
    void initCurrentTransaction(MergeTreeTransactionPtr txn);
    void setCurrentTransaction(MergeTreeTransactionPtr txn);
    MergeTreeTransactionPtr getCurrentTransaction() const;
    /// Detaches a copy of a query context from the transaction of that query: a nested query runs outside of it.
    /// The transaction itself is owned by the session or query context and is not affected.
    void resetCurrentTransactionOfCopy();

    bool isServerCompletelyStarted() const;
    void setServerCompletelyStarted();

    AsynchronousInsertQueue * tryGetAsynchronousInsertQueue() const;
    void setAsynchronousInsertQueue(const std::shared_ptr<AsynchronousInsertQueue> & ptr);

    ClusterFunctionReadTaskCallback getClusterFunctionReadTaskCallback() const;
    void setClusterFunctionReadTaskCallback(ClusterFunctionReadTaskCallback && callback);
    bool hasClusterFunctionReadTaskCallback() const;

    MergeTreeReadTaskCallback getMergeTreeReadTaskCallback() const;
    void setMergeTreeReadTaskCallback(MergeTreeReadTaskCallback && callback);

    bool hasMergeTreeAllRangesCallback() const;
    MergeTreeAllRangesCallback getMergeTreeAllRangesCallback() const;
    void setMergeTreeAllRangesCallback(MergeTreeAllRangesCallback && callback);

    BlockMarshallingCallback getBlockMarshallingCallback() const;
    void setBlockMarshallingCallback(BlockMarshallingCallback && callback);

    UUID getParallelReplicasGroupUUID() const;
    void setParallelReplicasGroupUUID(UUID uuid);

    /// Background executors related methods
    void initializeBackgroundExecutorsIfNeeded();
    bool areBackgroundExecutorsInitialized() const;

    /// True if the low-memory auto-tuning heuristic lowered background_pool_size at startup.
    bool wasBackgroundPoolAutoLowered() const;

    MergeMutateBackgroundExecutorPtr getMergeMutateExecutor() const;
    OrdinaryBackgroundExecutorPtr getMovesExecutor() const;
    OrdinaryBackgroundExecutorPtr getFetchesExecutor() const;
    OrdinaryBackgroundExecutorPtr getCommonExecutor() const;

    IAsynchronousReader & getThreadPoolReader(FilesystemReaderType type) const;
#if USE_LIBURING
    IOUringReader & getIOUringReader() const;
#endif

    std::shared_ptr<AsyncReadCounters> getAsyncReadCounters() const;

    QueryExecutionCountersPtr getQueryExecutionCounters() const;

    ThreadPool & getThreadPoolWriter() const;

    /** Get settings for reading from filesystem. */
    ReadSettings getReadSettings() const;

    /** Get settings for writing to filesystem. */
    WriteSettings getWriteSettings() const;

    /** There are multiple conditions that have to be met to be able to use parallel replicas */
    /// Whether parallel replicas are enabled, in any `parallel_replicas_mode`. Use it rather than reading
    /// `enable_parallel_replicas`: in `read_tasks` mode `automatic_parallel_replicas_mode` decides instead on the initiator, so they do
    /// not count as enabled there, although the setting stays on for cluster engines.
    bool isParallelReplicasEnabled() const;
    /// `automatic_parallel_replicas_mode`, except that forcing parallel replicas (`enable_parallel_replicas = 2`) turns the
    /// automatic mode off. Read the mode through it rather than from the setting.
    static UInt64 getAutomaticParallelReplicasMode(const Settings & settings_ref);
    /// The same for this context, where the automatic mode is off as well
    /// * in the plan with parallel replicas it builds
    /// * on a follower, which reads what the initiator asks.
    UInt64 getAutomaticParallelReplicasMode() const;
    /// `force_primary_key`, which the plan with parallel replicas of the automatic mode does not check: it does not
    /// analyze the primary key, and takes the index analysis over from the single-node plan, which checks it.
    bool forcesPrimaryKey() const;
    bool canUseTaskBasedParallelReplicas() const;
    /// Whether the settings let a query read with parallel replicas, if the automatic mode (when it is on) decides so.
    bool mayUseTaskBasedParallelReplicas() const;
    /// Whether a cluster engine (`s3`, `url`, a table of a data lake catalog, ...) may be replaced by its `*Cluster`
    /// variant over `cluster_for_parallel_replicas`, which ships the query text to the replicas.
    bool canReplaceClusterEngineWithClusterVariant() const;
    bool canUseParallelReplicasOnInitiator() const;
    /// Whether the initiator would use parallel replicas if the query were not inside a transaction.
    bool canUseParallelReplicasOnInitiatorIgnoringTransaction() const;
    bool canUseParallelReplicasOnFollower() const;
    bool canUseParallelReplicasCustomKey() const;
    bool canUseParallelReplicasCustomKeyForCluster(const Cluster & cluster) const;
    bool canUseOffsetParallelReplicas() const;

    void disableOffsetParallelReplicas();

    ClusterPtr getClusterForParallelReplicas() const;

    void setPreparedSetsCache(const PreparedSetsCachePtr & cache);
    PreparedSetsCachePtr getPreparedSetsCache() const;

    ReverseLookupCache & getReverseLookupCache() const;

    /// One for all the output formats of the query, so that they share the threads.
    FormatEncodingRunnerPtr getFormatEncodingRunner() const;

    AIQuotaTrackerPtr getAIQuotaTracker() const;

    /// IRuntimeFilterLookup stores and finds per-query join runtime-filter handles by (random) names,
    /// used to optimize some JOINs by early pre-filtering the left side with a filter built from the right.
    void setRuntimeFilterLookup(const RuntimeFilterLookupPtr & filter_lookup);
    RuntimeFilterLookupPtr getRuntimeFilterLookup() const;

    /// Per-query shared accounting for columns cache writes (see ColumnsCacheWriteBudget).
    /// Shared across all read pools of the query so the write budgets apply per query.
    ColumnsCacheWriteBudgetPtr getColumnsCacheWriteBudget() const;

    const QueryMaxThreadsSnapshotPtr & getQueryMaxThreadsSnapshot() const;
    /// For a query context made for a part of the query of `from`.
    void shareQueryMaxThreadsSnapshot(const Context & from);

    void setPartitionIdToMaxBlock(const UUID & table_uuid, PartitionIdToMaxBlockPtr partitions);
    PartitionIdToMaxBlockPtr getPartitionIdToMaxBlock(const UUID & table_uuid) const;

    /// A pinned storage snapshot to be returned by the table's getStorageSnapshot instead of a fresh one.
    /// Used by atomic `CREATE MATERIALIZED VIEW ... POPULATE`.
    void setPinnedStorageSnapshot(const UUID & table_uuid, StorageSnapshotPtr snapshot);
    /// Looks in this context, then in its query context. Returns nullptr if the table has no pin.
    StorageSnapshotPtr getPinnedStorageSnapshot(const UUID & table_uuid) const;

    const ServerSettings & getServerSettings() const;

    /// Returns a consistent snapshot (copy) of the server settings taken under `shared->mutex`.
    /// A few server settings are mutated at runtime on config reload (e.g. `s3queue_disable_streaming`),
    /// so reading the whole struct without synchronization races with those writers. Use this accessor
    /// whenever a copy of the settings is needed; the reference returned by `getServerSettings` must only
    /// be used to read fields that are never changed after startup.
    ServerSettings getServerSettingsCopy() const;

private:
    /// `ignore_automatic_parallel_replicas` is for cluster engines (`s3`, `url`, a table of a data lake catalog, ...):
    /// `automatic_parallel_replicas_mode` only decides for `MergeTree` reads, so they use parallel replicas whenever
    /// they are enabled. It is also set for a follower, which reads the way the initiator decided.
    bool canUseTaskBasedParallelReplicasImpl(bool ignore_automatic_parallel_replicas, bool ignore_transaction = false) const;
    bool canUseParallelReplicasOnInitiatorImpl(bool ignore_transaction) const;

    std::shared_ptr<const SettingsConstraintsAndProfileIDs> getSettingsConstraintsAndCurrentProfilesWithLock() const;

    ContextMutablePtr buildBackgroundContext(String & profile_name) const;

    void setCurrentProfileWithLock(const String & profile_name, bool check_constraints, const std::lock_guard<ContextSharedMutex> & lock);

    void setCurrentProfileWithLock(const UUID & profile_id, bool check_constraints, const std::lock_guard<ContextSharedMutex> & lock);

    void setCurrentProfilesWithLock(const SettingsProfilesInfo & profiles_info, bool check_constraints, const std::lock_guard<ContextSharedMutex> & lock);
    void restrictSettingsChangedByCompatibilityWithLock(const std::lock_guard<ContextSharedMutex> & lock);

    void setCurrentRolesWithLock(const std::vector<UUID> & new_current_roles, const std::lock_guard<ContextSharedMutex> & lock);

    void setExternalRolesWithLock(const std::vector<UUID> & new_external_roles, const std::lock_guard<ContextSharedMutex> & lock);

    void setAuthenticationGrantsWithLock(const std::shared_ptr<const AccessRightsElements> & authentication_grants_, const std::lock_guard<ContextSharedMutex> & lock);

    void setAuthenticationValidUntilWithLock(time_t authentication_valid_until_, const std::lock_guard<ContextSharedMutex> & lock);

    void setSettingWithLock(std::string_view name, const String & value, const std::lock_guard<ContextSharedMutex> & lock);

    void setSettingWithLock(std::string_view name, const Field & value, const std::lock_guard<ContextSharedMutex> & lock);

    void applySettingChangeWithLock(const SettingChange & change, const std::lock_guard<ContextSharedMutex> & lock);

    /// Remembers an obsolete setting changed by a query or a settings profile for `system.warnings`, and logs a warning.
    void reportObsoleteSettingChange(const SettingChange & change) const;
    void reportObsoleteSettingUse(const String & name, const String & new_value) const;

    void applySettingsChangesWithLock(const SettingsChanges & changes, const std::lock_guard<ContextSharedMutex> & lock);

    void setUserIDWithLock(const UUID & user_id_, const std::lock_guard<ContextSharedMutex> & lock);

    /// Whether the given / current user is defined in the server config (`users.xml`) rather than via SQL.
    /// Config-defined identities are the admin's root configuration and are trusted to manage settings/profiles.
    bool isUserDefinedInConfig(const UUID & user_id_) const;
    bool isCurrentUserDefinedInConfigWithLock() const;
    void checkRemovedSettings(const std::shared_ptr<const IAccessEntity> & old_entity, const std::shared_ptr<const IAccessEntity> & new_entity) const;

    void setCurrentDatabaseWithLock(const String & name, const std::lock_guard<ContextSharedMutex> & lock);

    /// Keep the `database` setting in sync with an out-of-band change of the current database.
    /// Must be called with the context mutex held.
    void mirrorCurrentDatabaseIntoSetting(const String & name);

    void checkSettingsConstraintsWithLock(const AlterSettingsProfileElements & profile_elements, SettingSource source);

    void checkSettingsConstraintsWithLock(const SettingChange & change, SettingSource source);

    void checkSettingsConstraintsWithLock(const SettingsChanges & changes, SettingSource source);

    void checkSettingsConstraintsWithLock(SettingsChanges & changes, SettingSource source);

    void clampToSettingsConstraintsWithLock(SettingsChanges & changes, SettingSource source);
    void clampToSettingsConstraintsRejectingInvalidChangesWithLock(SettingsChanges & changes, SettingSource source);
    void checkSettingsConstraintsWithLock(const AlterSettingsProfileElements & profile_elements, SettingSource source) const;

    void clampToSettingsConstraintsWithLock(SettingsChanges & changes, SettingSource source) const;

    void checkMergeTreeSettingsConstraintsWithLock(const MergeTreeSettings & merge_tree_settings, const SettingsChanges & changes) const;

    ExternalDictionariesLoader & getExternalDictionariesLoaderWithLock(const std::lock_guard<std::mutex> & lock);
    void addDictionariesConfigRepository(const Poco::Util::AbstractConfiguration & config, const std::lock_guard<std::mutex> & lock);

    ExternalUserDefinedExecutableFunctionsLoader & getExternalUserDefinedExecutableFunctionsLoaderWithLock(const std::lock_guard<std::mutex> & lock);

    void setUserID(const UUID & user_id_);
    void setCurrentRolesImpl(const std::vector<UUID> & new_current_roles, bool throw_if_not_granted, bool skip_if_not_granted, const std::shared_ptr<const User> & user);

    template <typename... Args>
    void checkAccessImpl(const Args &... args) const;

    EmbeddedDictionaries & getEmbeddedDictionariesImpl(bool throw_on_error) const;

    void checkCanBeDropped(const String & database, const String & table, const size_t & size, const size_t & max_size_to_drop) const;

    StoragePolicySelectorPtr getStoragePolicySelector(std::lock_guard<std::mutex> & lock) const;

    /// The volume of a storage policy for temporary data, with the old temporary files removed from its disks.
    VolumePtr getVolumeForTemporaryData(const String & policy_name) const;

    DiskSelectorPtr getDiskSelector(std::lock_guard<std::mutex> & lock) const;

    DisksMap getDisksMap(std::lock_guard<std::mutex> & lock) const;

    /// Expect lock for shared->clusters_mutex
    std::shared_ptr<Clusters> getClustersImpl(std::lock_guard<std::mutex> & lock) const;

    WasmModuleManager * initWasmModuleManager();

    std::unordered_set<String> allowed_disks;
    /// Throttling
public:
    /// Does not hold the lock, should be called once at the startup.
    void configureServerWideThrottling();
    ThrottlerPtr getReplicatedFetchesThrottler() const;
    ThrottlerPtr getReplicatedSendsThrottler() const;

    /// `bandwidth` is the matching `max_*_bandwidth` setting, read by the caller under the settings
    /// lock and passed in once that lock is released, never while it is held: these getters take
    /// `mutex` exclusively themselves. Without it the setting is read here under a shared lock.
    ThrottlerPtr getRemoteReadThrottler(std::optional<UInt64> bandwidth = {}) const;
    ThrottlerPtr getRemoteWriteThrottler(std::optional<UInt64> bandwidth = {}) const;

    ThrottlerPtr getLocalReadThrottler(std::optional<UInt64> bandwidth = {}) const;
    ThrottlerPtr getLocalWriteThrottler(std::optional<UInt64> bandwidth = {}) const;

    /// The server-wide throttlers, without the per-query limit (and, for the remote pair, the per-user
    /// limit) that the getters above compose on top of them. Use these to report a server-wide limit, not
    /// to throttle a request.
    ThrottlerPtr getServerWideRemoteReadThrottler() const;
    ThrottlerPtr getServerWideRemoteWriteThrottler() const;
    ThrottlerPtr getServerWideLocalReadThrottler() const;
    ThrottlerPtr getServerWideLocalWriteThrottler() const;

    ThrottlerPtr getBackupsThrottler() const;

    ThrottlerPtr getMutationsThrottler() const;
    ThrottlerPtr getMergesThrottler() const;

    ThrottlerPtr getDistributedCacheReadThrottler() const;
    ThrottlerPtr getDistributedCacheWriteThrottler() const;

    /// The bare server-wide distributed-cache throttlers, for reporting a server-wide limit rather than
    /// throttling: getDistributedCacheReadThrottler() may compose a request-scoped throttler (e.g. the
    /// per-user network limit) on top of the server-wide one; these return it unwrapped.
    ThrottlerPtr getServerWideDistributedCacheReadThrottler() const;
    ThrottlerPtr getServerWideDistributedCacheWriteThrottler() const;

    void reloadRemoteThrottlerConfig(size_t read_bandwidth, size_t write_bandwidth) const;
    void reloadLocalThrottlerConfig(size_t read_bandwidth, size_t write_bandwidth) const;
    void reloadLongConnectionLimitConfig(size_t max_remote_read_connections) const;
    void reloadDistributedCacheThrottlerConfig(size_t read_bandwidth, size_t write_bandwidth) const;

    /// Kitchen sink
    using ContextData::KitchenSink;
    using ContextData::kitchen_sink;
};

struct HTTPContext : public IHTTPContext
{
    explicit HTTPContext(ContextPtr context_)
        : context(Context::createCopy(context_))
    {}

    [[nodiscard]] uint64_t getMaxHstsAge() const override;

    [[nodiscard]] uint64_t getMaxUriSize() const override;

    [[nodiscard]] uint64_t getMaxFields() const override;

    [[nodiscard]] uint64_t getMaxFieldNameSize() const override;

    [[nodiscard]] uint64_t getMaxFieldValueSize() const override;

    [[nodiscard]] uint64_t getMaxRequestHeaderSize() const override;

    [[nodiscard]] Poco::Timespan getHeadersReadTimeout() const override;

    [[nodiscard]] Poco::Timespan getReceiveTimeout() const override;

    [[nodiscard]] Poco::Timespan getSendTimeout() const override;

    ContextPtr context;
};

}
