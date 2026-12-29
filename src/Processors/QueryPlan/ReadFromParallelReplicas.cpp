#include <memory>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/DataTypeString.h>
#include <Processors/QueryPlan/ReadFromParallelReplicas.h>

#include <Analyzer/QueryNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>
#include <Client/ConnectionPool.h>
#include <Client/ConnectionPoolWithFailover.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnSet.h>
#include <Columns/ColumnString.h>
#include <Core/QueryProcessingStage.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunction.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/JoinedTables.h>
#include <Interpreters/PredicateRewriteVisitor.h>
#include <Interpreters/PreparedSets.h>
#include <Parsers/ASTExplainQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Planner/PlannerActionsVisitor.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/BlocksMarshallingStep.h>
#include <Processors/QueryPlan/DistributedCreateLocalPlan.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/TotalsHavingStep.h>
#include <Processors/Sources/DelayedSource.h>
#include <Processors/Sources/RemoteSource.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/Transforms/MaterializingTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <QueryPipeline/RemoteQueryExecutor.h>
#include <Storages/MergeTree/ParallelReplicasReadingCoordinator.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Common/FailPoint.h>
#include <Common/logger_useful.h>

#include <fmt/format.h>

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 query_plan_max_step_description_length;
    extern const SettingsBool async_query_sending_for_remote;
    extern const SettingsBool async_socket_for_remote;
    extern const SettingsMaxThreads max_threads;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace FailPoints
{
    extern const char use_delayed_remote_source[];
    extern const char parallel_replicas_wait_for_unused_replicas[];
}

namespace
{
/// Formats the fragment for the step description and for the text that names the query on the
/// replica. `actions` and `indexes` are off on purpose: they make `describeActions` and
/// `describeIndexes` ask every MergeTree read for its analysis result, so building a description
/// string would run index analysis, which is expensive and can throw (for example when the analysis
/// exceeds `max_rows_to_read`) even though nothing is being read yet.
String dumpQueryPlanShape(const QueryPlan & query_plan)
{
    WriteBufferFromOwnString buffer;
    query_plan.explainPlan(buffer, ExplainPlanOptions{.header = true, .description = true, .actions = false, .indexes = false});
    return buffer.str();
}
}

ReadFromParallelReplicasStep::ReadFromParallelReplicasStep(
    std::shared_ptr<QueryPlan> query_plan_,
    ClusterPtr cluster_,
    ParallelReplicasReadingCoordinatorPtr coordinator_,
    ContextPtr context_,
    VectorWithMemoryTracking<ConnectionPoolPtr> pools_to_use_,
    std::shared_ptr<const StorageLimitsList> storage_limits_,
    std::optional<size_t> exclude_pool_index_,
    ConnectionPoolWithFailoverPtr connection_pool_with_failover_)
    : ISourceStep(query_plan_->getRootNode()->step->getOutputHeader())
    , query_plan(std::move(query_plan_))
    , cluster(cluster_)
    , coordinator(std::move(coordinator_))
    , context(context_)
    , storage_limits(std::move(storage_limits_))
    , log(getLogger("ReadFromParallelReplicas"))
    , pools_to_use(std::move(pools_to_use_))
    , exclude_pool_index(exclude_pool_index_)
    , connection_pool_with_failover(connection_pool_with_failover_)
{
    chassert(cluster->getShardCount() == 1);

    VectorWithMemoryTracking<String> replicas;
    replicas.reserve(pools_to_use.size());

    for (size_t i = 0, l = pools_to_use.size(); i < l; ++i)
    {
        if (exclude_pool_index.has_value() && i == exclude_pool_index)
            continue;

        replicas.push_back(pools_to_use[i]->getAddress());
    }

    auto description = fmt::format("QueryPlan: {} Replicas: {}", dumpQueryPlanShape(*query_plan), fmt::join(replicas, ", "));
    setStepDescription(std::move(description), context->getSettingsRef()[Setting::query_plan_max_step_description_length]);
}

void ReadFromParallelReplicasStep::enableGroupByTopK(size_t top_k_limit)
{
    auto new_context = Context::createCopy(context);
    new_context->setSetting("distributed_group_by_top_k", top_k_limit);
    context = std::move(new_context);
}

/// The fragment ends with the partial aggregation, under `BlocksMarshallingStep` if the blocks are marshalled.
static QueryPlan::Node & getFragmentTopNode(const QueryPlan & query_plan)
{
    auto * node = query_plan.getRootNode();
    if (typeid_cast<const BlocksMarshallingStep *>(node->step.get()))
        node = node->children.front();
    return *node;
}

/// The partial aggregation, under the sorting that `enforceAggregationInOrder` adds, if it was called.
static AggregatingStep & getFragmentAggregatingStep(const QueryPlan & query_plan)
{
    auto * node = &getFragmentTopNode(query_plan);
    if (typeid_cast<const SortingStep *>(node->step.get()))
        node = node->children.front();

    auto * aggregating_step = typeid_cast<AggregatingStep *>(node->step.get());
    if (!aggregating_step)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot enable memory bound merging because the plan fragment does not end with Aggregating ({})",
            node->step->getName());
    return *aggregating_step;
}

void ReadFromParallelReplicasStep::enableMemoryBoundMerging()
{
    auto & aggregating_step = getFragmentAggregatingStep(*query_plan);
    aggregating_step.enableMemoryBoundMerging();
    aggregating_step.setProduceResultsInBucketOrder(true);
}

void ReadFromParallelReplicasStep::enforceAggregationInOrder(const SortDescription & sort_description)
{
    /// The plan can be optimized more than once.
    if (typeid_cast<const SortingStep *>(getFragmentTopNode(*query_plan).step.get()))
        return;

    const auto & aggregating_step = getFragmentAggregatingStep(*query_plan);
    auto sorting = std::make_unique<SortingStep>(
        aggregating_step.getOutputHeader(), sort_description, 0, SortingStep::Settings(context->getSettingsRef()));
    sorting->setStepDescription("Enforce aggregation in order");

    /// The blocks are marshalled after the sorting, so the sorting takes the place of the marshalling, which is added again.
    auto * root = query_plan->getRootNode();
    if (typeid_cast<const BlocksMarshallingStep *>(root->step.get()))
    {
        root->step = std::move(sorting);
        query_plan->addStep(std::make_unique<BlocksMarshallingStep>(query_plan->getCurrentHeader()));
    }
    else
        query_plan->addStep(std::move(sorting));
}

void ReadFromParallelReplicasStep::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    /// Serialize the fragment once, after the plan is optimized, so that the optimizations can still change it, and
    /// before the connections are made: every replica gets the same data, and a replica that cannot read it is not used
    /// (see `RemoteQueryExecutor`). An `IN` subquery set that the fragment ships as its plan keeps a copy of the plan for
    /// this, as the plan itself is consumed to build the set here, see `FutureSetFromSubquery::keepQueryPlanForShipping`.
    query_plan->ensureSerialized();

    Pipes pipes = addPipes(output_header);

    auto pipe = Pipe::unitePipes(std::move(pipes));

    for (const auto & processor : pipe.getProcessors())
        processor->setStorageLimits(storage_limits);

    pipeline.init(std::move(pipe));
}

Pipes ReadFromParallelReplicasStep::addPipes(const SharedHeader & out_header)
{
    Pipes pipes;

    VectorWithMemoryTracking<std::string_view> addresses;
    addresses.reserve(pools_to_use.size());
    for (size_t i = 0, l = pools_to_use.size(); i < l; ++i)
    {
        if (exclude_pool_index.has_value() && i == exclude_pool_index)
            continue;

        addresses.emplace_back(pools_to_use[i]->getAddress());
    }
    LOG_DEBUG(getLogger("ReadFromParallelReplicas"), "Addresses to use: {}", fmt::join(addresses, ", "));

    using ProcessorWeakPtr = std::weak_ptr<IProcessor>;
    UnorderedMapWithMemoryTracking<size_t, ProcessorWeakPtr> remote_sources;
    for (size_t i = 0, l = pools_to_use.size(); i < l; ++i)
    {
        if (exclude_pool_index.has_value() && i == exclude_pool_index)
            continue;

        IConnections::ReplicaInfo replica_info{
            /// we should use this number specifically because efficiency of data distribution by consistent hash depends on it.
            .number_of_current_replica = i,
        };

        LOG_DEBUG(
            getLogger("ReadFromParallelReplicas"),
            "Replica number {} assigned to address {}",
            replica_info.number_of_current_replica,
            pools_to_use[i]->getAddress());

        const size_t parallel_marshalling_threads
            = context->getSettingsRef()[Setting::max_threads] / pools_to_use.size()
            + (context->getSettingsRef()[Setting::max_threads] % pools_to_use.size() != 0);
        Pipe pipe = createPipeForSingeReplica(pools_to_use[i], replica_info, out_header, parallel_marshalling_threads);
        remote_sources.emplace(replica_info.number_of_current_replica, pipe.getProcessors().front());
        pipes.emplace_back(std::move(pipe));
    }

    bool wait_for_unused_replicas = false;
    fiu_do_on(FailPoints::parallel_replicas_wait_for_unused_replicas,
    {
        wait_for_unused_replicas = true;
    });
    if (!wait_for_unused_replicas)
    {
        coordinator->setReadCompletedCallback(
            [sources = std::move(remote_sources)](const SetWithMemoryTracking<size_t> & used_replicas)
            {
                for (const auto & [replica_num, processor] : sources)
                {
                    if (used_replicas.contains(replica_num))
                        continue;

                    auto proc = processor.lock();
                    if (proc)
                        proc->cancel();
                }
            });
    }

    return pipes;
}

Pipe ReadFromParallelReplicasStep::createPipeForSingeReplica(
    const ConnectionPoolPtr & pool,
    IConnections::ReplicaInfo replica_info,
    const SharedHeader & out_header,
    size_t parallel_marshalling_threads)
{
    /// A fragment ending in a partial AggregatingStep emits intermediate aggregate state that a
    /// MergingAggregated merges, so its chunks must carry AggregatedChunkInfo. A `BlocksMarshalling`
    /// step only changes how the blocks are put on the wire, so look through it: what it wraps is
    /// still what decides the chunk info.
    bool add_agg_info = false;
    if (const auto * root = query_plan->getRootNode())
    {
        if (typeid_cast<const BlocksMarshallingStep *>(root->step.get()))
        {
            /// Throws rather than skipping the step: getting this wrong drops `AggregatedChunkInfo`
            /// from every chunk of an aggregating fragment, which is silently wrong results.
            if (root->children.size() != 1)
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "BlocksMarshalling is a unary step, but the fragment root has {} children",
                    root->children.size());
            root = root->children.front();
        }

        if (const auto * agg = typeid_cast<const AggregatingStep *>(root->step.get()))
            add_agg_info = !agg->getFinal();
    }

    /// The fragment is what lies below the `ParallelReplicasSplitStep`, which is moved up the plan but never above a
    /// `TotalsHavingStep`. So when an aggregation is divided between the replicas and the initiator, its totals are
    /// computed on the initiator, after the merge, and a fragment has totals only in a part that every replica reads
    /// whole, e.g. the broadcast side of a join with `WITH TOTALS`. Every replica then computes the same totals.
    /// With a local plan (`exclude_pool_index`), the local branch runs this fragment too and produces those totals,
    /// so the ones the replicas send are not used: the totals of the result have that single source.
    bool add_totals = false;
    if (const auto * root = query_plan->getRootNode(); root && !exclude_pool_index.has_value())
    {
        VectorWithMemoryTracking<const QueryPlan::Node *> stack{root};
        while (!stack.empty() && !add_totals)
        {
            const auto * node = stack.back();
            stack.pop_back();
            const auto * step = node->step.get();
            add_totals = typeid_cast<const TotalsHavingStep *>(step) != nullptr;
            /// An aggregation drops the totals of its input, so a `WITH TOTALS` below it does not reach the output.
            if (typeid_cast<const AggregatingStep *>(step) || typeid_cast<const MergingAggregatedStep *>(step))
                continue;
            for (const auto * child : node->children)
                stack.push_back(child);
        }
    }

    bool add_extremes = false;
    bool async_read = context->getSettingsRef()[Setting::async_socket_for_remote];
    bool async_query_sending = context->getSettingsRef()[Setting::async_query_sending_for_remote];

    chassert(output_header);

    /// Only the shard scalars: scalar subquery values are already constants in the plan.
    /// `_shard_num` of an enclosing distributed query is needed: without it a follower assumes the initiator
    /// runs a local plan (see `canUseLocalPlanForParallelReplicas`) and skips its own index analysis.
    Scalars scalars;
    if (context->hasQueryContext())
    {
        for (const auto * name : {"_shard_num", "_shard_count"})
            if (context->getQueryContext()->hasScalar(name))
                scalars.emplace(name, context->getQueryContext()->getScalar(name));
    }

    const size_t replica_number = replica_info.number_of_current_replica;
    auto remote_query_executor = std::make_shared<RemoteQueryExecutor>(
        pool,
        dumpQueryPlanShape(*query_plan),
        out_header,
        context,
        getThrottler(context),
        scalars,
        context->getExternalTables(),
        QueryProcessingStage::QueryPlan,
        RemoteQueryExecutor::Extension{
            .parallel_reading_coordinator = coordinator, .replica_info = std::move(replica_info), .skip_replica_that_cannot_read_table = true},
        connection_pool_with_failover,
        query_plan);

    /// For the attributes of the fragment span, as `ReadFromParallelRemoteReplicasStep` does.
    remote_query_executor->setShardScope({.cluster = cluster->getName(), .replica_num = replica_number});
    remote_query_executor->setLogger(log);
    remote_query_executor->setDistributedFanout(pools_to_use.size() - (exclude_pool_index.has_value() ? 1 : 0));

    return createRemoteSourcePipe(
        std::move(remote_query_executor),
        add_agg_info,
        add_totals,
        add_extremes,
        async_read,
        async_query_sending,
        parallel_marshalling_threads);
}

void ReadFromParallelReplicasStep::describeDistributedPlan(FormatSettings & settings, const ExplainPlanOptions & options)
{
    query_plan->explainPlan(
        settings.out,
        options,
        settings.offset / std::max<size_t>(settings.base_indent, 1) + 1,
        /*max_description_length=*/ 0,
        /*precomputed_pretty_names=*/ nullptr,
        settings.child_plan_prefix);
}

void ReadFromParallelReplicasStep::describeDistributedPipeline(FormatSettings &, bool)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "EXPLAIN PIPELINE distributed is not supported");
}

}
