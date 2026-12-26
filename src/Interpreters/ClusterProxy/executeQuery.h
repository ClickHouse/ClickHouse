#pragma once

#include <Common/ListWithMemoryTracking.h>
#include <Client/ConnectionPool_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block_fwd.h>
#include <Core/QueryProcessingStage.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Common/Logger_fwd.h>

#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

namespace DB
{

struct Settings;
struct DistributedSettings;
class Cluster;
using ClusterPtr = std::shared_ptr<Cluster>;
struct SelectQueryInfo;

class ColumnsDescription;
struct StorageSnapshot;

using StorageSnapshotPtr = std::shared_ptr<StorageSnapshot>;

class Pipe;
class QueryPlan;
using QueryPlanPtr = std::unique_ptr<QueryPlan>;

class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;

struct StorageID;

struct StorageLimits;
using StorageLimitsList = ListWithMemoryTracking<StorageLimits>;

class IQueryTreeNode;
using QueryTreeNodePtr = std::shared_ptr<IQueryTreeNode>;

class PlannerContext;
using PlannerContextPtr = std::shared_ptr<PlannerContext>;

class IQueryPlanStep;
using QueryPlanStepPtr = std::unique_ptr<IQueryPlanStep>;

class ASTInsertQuery;

class QueryPipeline;

class ParallelReplicasReadingCoordinator;
using ParallelReplicasReadingCoordinatorPtr = std::shared_ptr<ParallelReplicasReadingCoordinator>;

namespace ClusterProxy
{

class SelectStreamFactory;

/// `database` is an initiator-only setting: it selects the default database for the user's query
/// (the equivalent of `USE`), and a remote server applies it the same way. But a query sent to a
/// remote server as part of a distributed query (a `Distributed` fan-out, a cluster table function,
/// parallel replicas) must resolve an unqualified table against the server's own default database —
/// set from the cluster config (`default_database` per replica) or from the connection. Forwarding
/// `database` would make the remote server `USE` the initiator's database first, reading the wrong
/// same-named table or failing with `UNKNOWN_TABLE` (and would also attribute the secondary queries
/// to the initiator's database in `system.query_log`). Strip it from every set of settings that is
/// sent along with such a query.
void stripDatabaseSetting(Settings & settings);

/// Reset every "initiator-only" setting — the query-shaping settings (`select`, `order`, `sort`,
/// `filter`, `limit`, `offset`, `page`, `additional_result_filter`), the result-serialisation
/// settings (`format`, `output_format`, `default_format`, `compression`), and the HTTP/path-only
/// settings (`http_allow_database_as_path`, `http_allow_table_as_file`, `http_allow_filters_as_path`,
/// `http_allow_filters_as_unrecognized_url_parameters`, `implicit_table_at_top_level`), plus
/// `database` (via `stripDatabaseSetting`). These are materialized on the initiator and must not be
/// forwarded to remote servers, where they would re-shape the per-shard subquery a second time, break
/// it (see the `format = 'Null'` case in the implementation), or — for the settings new to this
/// feature — be rejected as `UNKNOWN_SETTING` by an older shard during a rolling upgrade. Shared by
/// the `Distributed` fan-out, the `*Cluster` table functions (`IStorageCluster`), and the optimized
/// `parallel_distributed_insert_select` paths in `StorageDistributed`.
void stripInitiatorOnlySettings(Settings & settings);

/// Bake an explicit `use_uncompressed_cache = 0` into the settings forwarded to a secondary query.
///
/// The opt-out is carried only by the `changed` flag of a setting whose value equals the default, and that
/// flag does not survive the hop to another server (see `automaticUncompressedCacheIsOverriddenByOptOut`),
/// so the initiator has to resolve it and switch `enable_automatic_use_uncompressed_cache` off itself.
/// Every carrier that builds the settings of a secondary query must apply this, otherwise the automatic
/// mode silently overrides the user's opt-out on that carrier. The server of the secondary query also marks
/// the passed opt-out as explicit again (`preserveUncompressedCacheOptOut` in `TCPHandler`), so that a
/// `SETTINGS enable_automatic_use_uncompressed_cache = 1` replayed from the forwarded query text does not
/// switch the automatic mode back on there.
void resolveAutomaticUncompressedCacheOptOut(Settings & settings);

/// True for exactly the settings reset by `stripInitiatorOnlySettings`. Used to also strip those
/// settings from a query's own `SETTINGS` clause before the query *text* is forwarded to a shard (the
/// optimized `parallel_distributed_insert_select` paths in `StorageDistributed` send a formatted query
/// string, not just a settings packet).
bool isInitiatorOnlySettingName(std::string_view name);

/// Exactly the settings reset by `stripInitiatorOnlySettings`, for the carriers that strip them from a
/// `SettingsChanges` themselves (e.g. `DDLLogEntry::setSettingsIfRequired`).
std::span<const std::string_view> getInitiatorOnlySettingNames();

/// Strip the initiator-only settings (the `isInitiatorOnlySettingName` names, in both the `name = value`
/// and `name = DEFAULT` forms) from a query's own query-level `SETTINGS` clauses, so they are not carried
/// in the forwarded query *text*. Used by `IStorageCluster::read`, whose `ReadFromCluster` sends the query
/// via `formatWithSecretsOneLine()` in addition to the (already stripped) inter-server settings packet.
void stripInitiatorOnlySettingsFromQuery(const ASTPtr & query);

/// Like `stripInitiatorOnlySettingsFromQuery`, for the text of a distributed DDL query.
void stripInitiatorOnlySettingsFromDDLQuery(const ASTPtr & query);

/// Update settings for Distributed query.
///
/// - Removes different restrictions (like max_concurrent_queries_for_user, max_memory_usage_for_user, etc.)
///   (but only if cluster does not have secret, since if it has, the user is the same)
/// - Update some settings depends on force_optimize_skip_unused_shards and:
///   - force_optimize_skip_unused_shards_nesting
///   - optimize_skip_unused_shards_nesting
///
/// @return new Context with adjusted settings
ContextMutablePtr updateSettingsForCluster(const Cluster & cluster, ContextPtr context, const Settings & settings, const StorageID & main_table);

using AdditionalShardFilterGenerator = std::function<ASTPtr(uint64_t)>;
AdditionalShardFilterGenerator
getShardFilterGeneratorForCustomKey(const Cluster & cluster, ContextPtr context, const ColumnsDescription & columns);

bool isSuitableForInsertSelectWithParallelReplicas(const ASTPtr & select, const ContextPtr & context);
bool canUseParallelReplicasOnInitiator(const ContextPtr & context);

/// The functions over time series tags share the tags collector of the query context: `timeSeriesStoreTags` stores the
/// tags of a series, and the others look them up by the series id or group. A replica does not have the tags stored on
/// another server and fails with `Unknown identifier`, so a query that uses them is not executed with parallel replicas
/// until the tags travel with the data: https://github.com/ClickHouse/ClickHouse/issues/136090. Such a function takes the
/// collector when it is built, during the analysis, so the query has it before parallel replicas are decided.
bool queryUsesTimeSeriesTags(const ContextPtr & context);

/// Whether 'max_execution_time_leaf' requires all leaf reading of a parallel-replicas query to happen on
/// remote replicas. The local replica executes inside the initiator's pipeline and shares the initiator's
/// 'QueryStatus', so it cannot be bounded by the leaf timeout separately - the leaf timeout is substituted
/// into 'max_execution_time' only for remote replicas, which build their own 'QueryStatus' from the shipped
/// settings. Remote-only reading is therefore needed exactly when the leaf timeout is stricter than the
/// initiator's own 'max_execution_time': when the initiator's timeout is at most the leaf timeout, it already
/// bounds the local reading at least as tightly (a profile that caps both settings to the same value, like the
/// one used by the Fast test job, must not disable the local plan for every query).
bool leafTimeoutRequiresRemoteOnlyLeafReading(const Settings & settings);

/// Returns per-replica liveness of `cluster` (resolved from `cluster_name`), in the cluster's replica order.
/// It is the same `is_active` signal that `system.clusters` reports. Returns an empty vector when the
/// liveness is unknown; the caller must then treat all replicas as usable.
std::vector<bool> getReplicasLiveness(const String & cluster_name, const ClusterPtr & cluster);

/// Number of replicas a parallel replicas query over `cluster` reads from, as the reading coordinator counts them:
/// the active replicas (all of them when the liveness is unknown), at most `max_parallel_replicas`.
size_t getReplicasCountForParallelReplicas(const ContextPtr & context, const ClusterPtr & cluster);

/// Builds the `_shard_num` scalar shipped to a shard, recording which shard numbering the number belongs
/// to: `Cluster::getShardScopeIdentity`, not the name, since a derived cluster keeps the name and may
/// renumber the shards. Both live in one block so that overwriting `_shard_num` replaces number and
/// provenance atomically; a separate scalar would survive a hop that replaced only the number.
Block makeShardNumScalar(UInt32 shard_num, const String & shard_scope_identity);

enum class ShardScopeKind : uint8_t
{
    None, /// no `_shard_num` scalar: the query is not running inside a distributed sub-query
    Scoped, /// the scalar indexes this cluster's shards, so parallel replicas are scoped to that shard
    Foreign, /// the scalar indexes another numbering and says nothing about this cluster's shards
};

struct ShardScope
{
    ShardScopeKind kind = ShardScopeKind::None;
    UInt64 shard_num = 0; /// 1-based; meaningful only for Scoped and Foreign
};

/// Decides whether the `_shard_num` scalar in `context` may be used to scope parallel replicas to a shard
/// of `cluster`. Exposed for testing the wire-compatibility cases, which SQL cannot construct.
ShardScope getShardScopeForCluster(const ContextPtr & context, const Cluster & cluster);

/// True when the shipped `_shard_num` indexes a numbering other than `cluster_for_parallel_replicas`'s, so
/// it cannot scope this read. Returns false rather than throwing when that cluster cannot be resolved.
bool hasForeignShardScope(const ContextPtr & context);

/// Parallel-replicas state captured from the `ReadFromParallelRemoteReplicasStep` removed from the local
/// INSERT SELECT plan. Carrying it into the remote-pool pass lets that pass reuse the exact coordinator,
/// connection pools, and local replica numbering decided while building the local pipeline, instead of
/// recomputing the active replica set from a fresh liveness snapshot (which may have drifted in between).
struct LocalPlanParallelReplicasInfo
{
    ParallelReplicasReadingCoordinatorPtr coordinator;
    /// Sized to the coordinator's replica count, with the local replica at `local_replica_index`.
    VectorWithMemoryTracking<ConnectionPoolPtr> connection_pools;
    /// The local replica's number; matches the coordinator's snapshot replica number.
    std::optional<size_t> local_replica_index;
};

/// Predicate gating the local-plan branch of `executeQueryWithParallelReplicas`. Also evaluated
/// on followers in `ReadFromMergeTree` so they take the same topology decision as the initiator.
bool canUseLocalPlanForParallelReplicas(const ContextPtr & context);
/// Returns nothing and leaves the plan intact unless the plan has both a local part and a remote reading step.
std::optional<LocalPlanParallelReplicasInfo> dropReadFromRemoteInPlan(QueryPlan & query_plan);

/// Execute a distributed query, creating a query plan, from which the query pipeline can be built.
/// `stream_factory` object encapsulates the logic of creating plans for a different type of query
/// (currently SELECT, DESCRIBE).
void executeQuery(
    QueryPlan & query_plan,
    SharedHeader header,
    QueryProcessingStage::Enum processed_stage,
    const StorageID & main_table,
    const ASTPtr & table_func_ptr,
    SelectStreamFactory & stream_factory,
    LoggerPtr log,
    ContextPtr context,
    const SelectQueryInfo & query_info,
    const ExpressionActionsPtr & sharding_key_expr,
    const std::string & sharding_key_column_name,
    const DistributedSettings & distributed_settings,
    AdditionalShardFilterGenerator shard_filter_generator,
    bool is_remote_function);

std::optional<QueryPipeline> executeInsertSelectWithParallelReplicas(
    const ASTInsertQuery & query_ast,
    const ContextPtr & context,
    std::optional<QueryPipeline> pipeline = std::nullopt,
    std::optional<ParallelReplicasReadingCoordinatorPtr> coordinator = std::nullopt,
    VectorWithMemoryTracking<ConnectionPoolPtr> reused_connection_pools = {},
    std::optional<size_t> reused_local_replica_index = std::nullopt);

void executeQueryWithParallelReplicas(
    QueryPlan & query_plan,
    const StorageID & storage_id,
    SharedHeader header,
    QueryProcessingStage::Enum processed_stage,
    const ASTPtr & query_ast,
    QueryTreeNodePtr query_tree,
    PlannerContextPtr planner_context,
    ContextPtr context,
    std::shared_ptr<const StorageLimitsList> storage_limits,
    QueryPlanStepPtr read_from_merge_tree);

void executeQueryWithParallelReplicas(
    QueryPlan & query_plan,
    const StorageID & storage_id,
    QueryProcessingStage::Enum processed_stage,
    const QueryTreeNodePtr & query_tree,
    const PlannerContextPtr & planner_context,
    ContextPtr context,
    std::shared_ptr<const StorageLimitsList> storage_limits,
    QueryPlanStepPtr read_from_merge_tree);

/// `plan_fragment` is shipped to the remote replicas. `make_local_plan_fragment` makes the plan that the local replica executes; it is
/// called only if the local replica takes part.
QueryPlanPtr createParallelReplicasPlan(
    QueryPlanPtr plan_fragment, ContextPtr context, const std::function<QueryPlanPtr()> & make_local_plan_fragment);

void executeQueryWithParallelReplicasCustomKey(
    QueryPlan & query_plan,
    const StorageID & storage_id,
    const SelectQueryInfo & query_info,
    const ColumnsDescription & columns,
    const StorageSnapshotPtr & snapshot,
    QueryProcessingStage::Enum processed_stage,
    SharedHeader header,
    ContextPtr context);

void executeQueryWithParallelReplicasCustomKey(
    QueryPlan & query_plan,
    const StorageID & storage_id,
    const SelectQueryInfo & query_info,
    const ColumnsDescription & columns,
    const StorageSnapshotPtr & snapshot,
    QueryProcessingStage::Enum processed_stage,
    const QueryTreeNodePtr & query_tree,
    ContextPtr context);

}

}
