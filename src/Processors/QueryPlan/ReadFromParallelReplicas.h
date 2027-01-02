#pragma once

#include <Client/IConnections.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/QueryProcessingStage.h>
#include <Core/SortDescription.h>
#include <Core/UUID.h>
#include <Interpreters/ClusterProxy/SelectStreamFactory.h>
#include <Parsers/StorageID.h>
#include <Processors/QueryPlan/ISourceStep.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Storages/IStorage_fwd.h>
#include <Common/GetPriorityForLoadBalancing.h>

namespace DB
{
class IThrottler;
using ThrottlerPtr = std::shared_ptr<IThrottler>;

class ParallelReplicasReadingCoordinator;
using ParallelReplicasReadingCoordinatorPtr = std::shared_ptr<ParallelReplicasReadingCoordinator>;

class ReadFromParallelReplicasStep : public ISourceStep
{
public:
    ReadFromParallelReplicasStep(
        std::shared_ptr<QueryPlan> query_plan_,
        ClusterPtr cluster_,
        ParallelReplicasReadingCoordinatorPtr coordinator_,
        ContextPtr context_,
        VectorWithMemoryTracking<ConnectionPoolPtr> pools_to_use,
        std::shared_ptr<const StorageLimitsList> storage_limits_,
        std::optional<size_t> exclude_pool_index_ = std::nullopt,
        ConnectionPoolWithFailoverPtr connection_pool_with_failover_ = nullptr);

    [[nodiscard]] String getName() const override { return "ReadFromParallelReplicas"; }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void describeDistributedPlan(FormatSettings & settings, const ExplainPlanOptions & options) override;
    [[nodiscard]] bool hasDistributedPlan() const override { return true; }
    void describeDistributedPipeline(FormatSettings & settings, bool distributed) override;

    [[nodiscard]] ParallelReplicasReadingCoordinatorPtr getCoordinator() const { return coordinator; }

    /// See `distributed_group_by_top_k`.
    void enableGroupByTopK(size_t top_k_limit);

    /// Memory-bound merging of the aggregation results on the initiator (see `enableMemoryBoundMerging` in
    /// `enableMemoryBoundMerging.cpp`). They change the plan fragment, which is serialized when the read starts: the partial
    /// aggregation sends its results in bucket order, and sorting by `sort_description` makes them come in the order the
    /// merge expects, as for `ReadFromRemote`.
    void enableMemoryBoundMerging();
    void enforceAggregationInOrder(const SortDescription & sort_description);

private:
    Pipes addPipes(const SharedHeader & out_header);

    Pipe createPipeForSingeReplica(
        const ConnectionPoolPtr & pool,
        IConnections::ReplicaInfo replica_info,
        const SharedHeader & out_header,
        size_t parallel_marshalling_threads);

    std::shared_ptr<QueryPlan> query_plan;
    ClusterPtr cluster;
    ParallelReplicasReadingCoordinatorPtr coordinator;
    ContextPtr context;
    /// Checked on the initiator against the progress that all remote replicas report, so a limit applies to the
    /// total read and not only to the share of each replica, which checks its own read.
    std::shared_ptr<const StorageLimitsList> storage_limits;
    LoggerPtr log;
    VectorWithMemoryTracking<ConnectionPoolPtr> pools_to_use;
    std::optional<size_t> exclude_pool_index;
    ConnectionPoolWithFailoverPtr connection_pool_with_failover;
};

}
