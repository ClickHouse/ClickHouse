#pragma once

#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Core/QueryProcessingStage.h>
#include <Client/IConnections.h>
#include <Common/GetPriorityForLoadBalancing.h>
#include <Storages/IStorage_fwd.h>
#include <Interpreters/StorageID.h>
#include <Interpreters/ClusterProxy/SelectStreamFactory.h>
#include <Core/UUID.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{
class IThrottler;
using ThrottlerPtr = std::shared_ptr<IThrottler>;

struct UnavailableShardTracker;
using UnavailableShardTrackerPtr = std::shared_ptr<UnavailableShardTracker>;

class ParallelReplicasReadingCoordinator;
using ParallelReplicasReadingCoordinatorPtr = std::shared_ptr<ParallelReplicasReadingCoordinator>;

class StorageDistributed;

/// Metadata about the originating `Distributed` read, attached to `ReadFromRemote` by
/// `StorageDistributed::read` so query-plan optimizations (such as co-located `INTERSECT`
/// pushdown) can inspect the original branch query and storage without coupling into `Planner`.
struct DistributedReadMetadata
{
    std::shared_ptr<const StorageDistributed> storage;
    StorageSnapshotPtr storage_snapshot;
    ClusterPtr cluster;
    QueryTreeNodePtr query_tree;
    PlannerContextPtr planner_context;
    ContextPtr query_context;
};

/// Reading step from remote servers.
/// Unite query results from several shards.
class ReadFromRemote final : public SourceStepWithFilterBase
{
public:
    /// @param main_table_ if Shards contains main_table then this parameter will be ignored
    ReadFromRemote(
        ClusterProxy::SelectStreamFactory::Shards shards_,
        SharedHeader header_,
        QueryProcessingStage::Enum stage_,
        StorageID main_table_,
        ASTPtr table_func_ptr_,
        ContextMutablePtr context_,
        ThrottlerPtr throttler_,
        Scalars scalars_,
        Tables external_tables_,
        LoggerPtr log_,
        UInt32 shard_count_,
        std::shared_ptr<const StorageLimitsList> storage_limits_,
        const String & cluster_name_,
        const String & shard_scope_identity_,
        UnavailableShardTrackerPtr unavailable_shard_tracker_ = nullptr);

    String getName() const override { return "ReadFromRemote"; }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void describeDistributedPlan(FormatSettings & settings, const ExplainPlanOptions & options) override;
    void describeDistributedPipeline(FormatSettings & settings, bool distributed) override;

    void enableMemoryBoundMerging();
    void enforceAggregationInOrder(const SortDescription & sort_description, bool use_explicit_sorting);

    bool hasSerializedPlan() const;

    [[nodiscard]] bool hasTotals() const;

    void allowReadingShardFromSeveralReplicas(bool allow) { allow_reading_shard_from_several_replicas = allow; }

    const ClusterProxy::SelectStreamFactory::Shards & getShards() const { return shards; }
    QueryProcessingStage::Enum getStage() const { return stage; }
    const std::shared_ptr<const StorageLimitsList> & getStorageLimits() const { return storage_limits; }

    void setDistributedReadMetadata(DistributedReadMetadata metadata) { distributed_read_metadata = std::move(metadata); }
    const std::optional<DistributedReadMetadata> & getDistributedReadMetadata() const { return distributed_read_metadata; }

private:
    ClusterProxy::SelectStreamFactory::Shards shards;
    QueryProcessingStage::Enum stage;
    StorageID main_table;
    ASTPtr table_func_ptr;
    ContextMutablePtr context;
    ThrottlerPtr throttler;
    Scalars scalars;
    Tables external_tables;
    std::shared_ptr<const StorageLimitsList> storage_limits;
    LoggerPtr log;
    UInt32 shard_count;
    /// A resolvable cluster name, also assigned to `cluster_for_parallel_replicas`.
    const String cluster_name;
    /// Identifies the shard numbering the shipped `_shard_num` belongs to; not necessarily a cluster name.
    const String shard_scope_identity;
    UnavailableShardTrackerPtr unavailable_shard_tracker;
    std::optional<GetPriorityForLoadBalancing> priority_func_factory;
    bool allow_reading_shard_from_several_replicas = false;
    /// Set once the shard plans are sorted for aggregation in order: a plan can be optimized more than once (a child plan of `Merge`).
    bool aggregation_in_order_enforced = false;
    std::optional<DistributedReadMetadata> distributed_read_metadata;

    /// An EXPLAIN runs extra executors of its own, whose skips are not the query's: it passes no tracker.
    Pipes addPipes(
        const ClusterProxy::SelectStreamFactory::Shards & used_shards,
        const SharedHeader & out_header,
        const UnavailableShardTrackerPtr & tracker);

    void addLazyPipe(
        Pipes & pipes,
        const ClusterProxy::SelectStreamFactory::Shard & shard,
        const SharedHeader & out_header,
        size_t parallel_marshalling_threads,
        const UnavailableShardTrackerPtr & tracker);

    void addPipe(
        Pipes & pipes,
        const ClusterProxy::SelectStreamFactory::Shard & shard,
        const SharedHeader & out_header,
        size_t parallel_marshalling_threads,
        const UnavailableShardTrackerPtr & tracker);
};


class ReadFromParallelRemoteReplicasStep : public SourceStepWithFilterBase
{
public:
    ReadFromParallelRemoteReplicasStep(
        ASTPtr query_ast_,
        const QueryTreeNodePtr & query_tree_,
        const PlannerContextPtr & planner_context,
        ClusterPtr cluster_,
        const StorageID & storage_id_,
        ParallelReplicasReadingCoordinatorPtr coordinator_,
        SharedHeader header_,
        QueryProcessingStage::Enum stage_,
        ContextMutablePtr context_,
        /// Whose settings decide whether a pushed-down condition is spliced into the replicas' query:
        /// the fragment's, which the initiator's copy of the fragment is optimized with too.
        ContextPtr filter_rewrite_context_,
        ThrottlerPtr throttler_,
        Scalars scalars_,
        Tables external_tables_,
        LoggerPtr log_,
        std::shared_ptr<const StorageLimitsList> storage_limits_,
        VectorWithMemoryTracking<ConnectionPoolPtr> pools_to_use,
        std::optional<size_t> exclude_pool_index_ = std::nullopt,
        ConnectionPoolWithFailoverPtr connection_pool_with_failover_ = nullptr,
        std::shared_ptr<const QueryPlan> query_plan_ = nullptr);

    [[nodiscard]] String getName() const override { return "ReadFromRemoteParallelReplicas"; }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void describeDistributedPlan(FormatSettings & settings, const ExplainPlanOptions & options) override;
    void describeDistributedPipeline(FormatSettings & settings, bool distributed) override;

    void enableMemoryBoundMerging();
    void enforceAggregationInOrder(const SortDescription & sort_description, bool use_explicit_sorting);
    /// See `distributed_group_by_top_k`.
    void enableGroupByTopK(size_t top_k_limit);

    [[nodiscard]] StorageID getStorageID() const { return storage_id; }
    [[nodiscard]] ParallelReplicasReadingCoordinatorPtr getCoordinator() const { return coordinator; }

    /// The connection pools (sized to the coordinator's replica count) and the local replica's index
    /// within them. Captured before this step is dropped from the local INSERT SELECT plan so the
    /// remote-pool pass can reuse the exact same replica set the coordinator was created with.
    [[nodiscard]] const VectorWithMemoryTracking<ConnectionPoolPtr> & getPools() const { return pools_to_use; }
    [[nodiscard]] std::optional<size_t> getExcludePoolIndex() const { return exclude_pool_index; }

    [[nodiscard]] const QueryTreeNodePtr & getQueryTree() const { return query_tree; }

private:
    Pipes addPipes(ASTPtr ast, const SharedHeader & out_header);

    Pipe createPipeForSingeReplica(const ConnectionPoolPtr & pool, ASTPtr ast, IConnections::ReplicaInfo replica_info, const SharedHeader & out_header,
                                   size_t parallel_marshalling_threads);

    ClusterPtr cluster;
    ASTPtr query_ast;
    QueryTreeNodePtr query_tree;
    PlannerContextPtr planner_context;
    StorageID storage_id;
    ParallelReplicasReadingCoordinatorPtr coordinator;
    QueryProcessingStage::Enum stage;
    ContextMutablePtr context;
    ContextPtr filter_rewrite_context;
    ThrottlerPtr throttler;
    Scalars scalars;
    Tables external_tables;
    std::shared_ptr<const StorageLimitsList> storage_limits;
    LoggerPtr log;
    VectorWithMemoryTracking<ConnectionPoolPtr> pools_to_use;
    std::optional<size_t> exclude_pool_index;
    ConnectionPoolWithFailoverPtr connection_pool_with_failover;
    std::shared_ptr<const QueryPlan> query_plan;
};

ASTPtr tryBuildAdditionalFilterAST(
    const ActionsDAG & dag,
    const NameSet & projection_names,
    const UnorderedMapWithMemoryTracking<std::string, QueryTreeNodePtr> & execution_name_to_projection_query_tree,
    Tables * external_tables,
    ContextMutablePtr & context,
    /// The conjuncts the conversion leaves out of a positive `AND`, when asked.
    VectorWithMemoryTracking<const ActionsDAG::Node *> * dropped_conjuncts = nullptr,
    bool convert_sets_from_subqueries = true);

/// The conjuncts of `condition` (`ActionsDAG::extractConjunctionAtoms`) the splice would leave out of the
/// remote query - all of them where it does not run.
ActionsDAG::NodeRawConstPtrs conjunctsLeftOutOfRemoteQuery(
    const ActionsDAG::Node & condition,
    const ASTPtr & query_ast,
    const QueryTreeNodePtr & query_tree,
    const PlannerContextPtr & planner_context,
    const ContextPtr & rewrite_context);

}
