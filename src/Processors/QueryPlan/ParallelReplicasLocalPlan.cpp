#include <memory>
#include <Common/VectorWithMemoryTracking.h>
#include <optional>
#include <Processors/QueryPlan/ParallelReplicasLocalPlan.h>

#include <base/sleep.h>
#include <Common/checkStackSize.h>
#include <Common/FailPoint.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/UnionNode.h>
#include <Core/ProtocolDefines.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/TableJoin.h>
#include <Planner/Utils.h>
#include <Processors/QueryPlan/BlocksMarshallingStep.h>
#include <Processors/QueryPlan/ConvertingActions.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadFromTableStep.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/RequestResponse.h>
#include <Processors/QueryPlan/ReadFromLocalReplica.h>
#include <Processors/QueryPlan/ReadFromParallelReplicas.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool parallel_replicas_allow_view_over_mergetree;
}

namespace FailPoints
{
    extern const char slowdown_parallel_replicas_local_plan_read[];
}

/// Finds and returns the first QueryPlan node containing the specified ReadingStep type or nullptr
template <class ReadingStep>
static QueryPlan::Node * findReadingStep(QueryPlan::Node * node)
{
    ReadingStep * reading_step = nullptr;
    while (node)
    {
        reading_step = typeid_cast<ReadingStep *>(node->step.get());
        if (reading_step)
            break;

        if (!node->children.empty())
        {
            // in case of RIGHT JOIN, - reading from right table is parallelized among replicas
            const JoinStep * join = typeid_cast<JoinStep *>(node->step.get());
            const JoinStepLogical * join_logical = typeid_cast<JoinStepLogical *>(node->step.get());
            if ((join && join->getJoin()->getTableJoin().kind() == JoinKind::Right)
                || (join_logical && join_logical->getJoinOperator().kind == JoinKind::Right))
                node = node->children.at(1);
            else
                node = node->children.at(0);
        }
        else
            node = nullptr;
    }

    return node;
}

/// Walk the plan using the same traversal as findReadingStep (following LEFT/RIGHT JOIN logic),
/// but look for a UnionStep. If found, collect all ReadFromMergeTree steps from each child branch,
/// recursively handling nested views with their own UNION ALL.
///
/// `right_branch_selected` (optional out-param) is set to true if the descent to any returned
/// reading step went through the right child of a `RIGHT JOIN`.
VectorWithMemoryTracking<QueryPlan::Node *> findReadingSteps(QueryPlan::Node * root, bool allow_view_over_mergetree, bool * right_branch_selected)
{
    auto * node = root;
    while (node)
    {
        if (typeid_cast<const ReadFromMergeTree *>(node->step.get()))
        {
            /// Single reading step, not under a union — return it as a single-element vector.
            return {node};
        }

        /// A UnionStep that is NOT the plan root comes from a view expansion (e.g. UNION ALL view).
        /// If it IS the root, it's the outer query's UNION and should not be treated as a view.
        /// Only consider union steps when parallel_replicas_allow_view_over_mergetree is enabled.
        if (allow_view_over_mergetree && node != root && typeid_cast<UnionStep *>(node->step.get()))
        {
            /// Found a UnionStep from a view — recursively collect ReadFromMergeTree from each
            /// child branch. This handles nested views whose inner queries also contain UNION ALL.
            VectorWithMemoryTracking<QueryPlan::Node *> result;
            for (auto * child : node->children)
            {
                auto child_results = findReadingSteps(child, allow_view_over_mergetree, right_branch_selected);
                result.insert(result.end(), child_results.begin(), child_results.end());
            }
            return result;
        }

        if (!node->children.empty())
        {
            const JoinStep * join = typeid_cast<JoinStep *>(node->step.get());
            const JoinStepLogical * join_logical = typeid_cast<JoinStepLogical *>(node->step.get());
            if ((join && join->getJoin()->getTableJoin().kind() == JoinKind::Right)
                || (join_logical && join_logical->getJoinOperator().kind == JoinKind::Right))
            {
                if (right_branch_selected)
                    *right_branch_selected = true;
                node = node->children.at(1);
            }
            else
                node = node->children.at(0);
        }
        else
            node = nullptr;
    }

    return {};
}

std::shared_ptr<const QueryPlan> createRemotePlanForParallelReplicas(
    const QueryTreeNodePtr & query_tree,
    const Block & header,
    ContextPtr context,
    QueryProcessingStage::Enum processed_stage)
{
    checkStackSize();

    auto new_context = Context::createCopy(context);

    auto select_query_options = SelectQueryOptions(processed_stage);
    select_query_options.build_logical_plan = true;

    new_context->setSetting("allow_experimental_parallel_reading_from_replicas", Field(0));

    /// Disable parallel replicas in every nested QueryNode/UnionNode context — otherwise
    /// nested subqueries would re-enter parallel-replicas execution. Mirrors `createLocalPlanForParallelReplicas`.
    auto remote_query_tree = query_tree->clone();
    {
        VectorWithMemoryTracking<IQueryTreeNode *> nodes_to_visit;
        nodes_to_visit.push_back(remote_query_tree.get());
        while (!nodes_to_visit.empty())
        {
            auto * current = nodes_to_visit.back();
            nodes_to_visit.pop_back();

            if (auto * query_node = current->as<QueryNode>())
            {
                auto node_context = Context::createCopy(query_node->getContext());
                node_context->increaseDistributedDepth();
                node_context->setSetting("allow_experimental_parallel_reading_from_replicas", Field(0));
                query_node->getMutableContext() = std::move(node_context);
            }
            else if (auto * union_node = current->as<UnionNode>())
            {
                auto node_context = Context::createCopy(union_node->getContext());
                node_context->increaseDistributedDepth();
                node_context->setSetting("allow_experimental_parallel_reading_from_replicas", Field(0));
                union_node->getMutableContext() = std::move(node_context);
            }

            for (auto & child : current->getChildren())
            {
                if (child)
                    nodes_to_visit.push_back(child.get());
            }
        }
    }

    auto interpreter = InterpreterSelectQueryAnalyzer(remote_query_tree, new_context, select_query_options);
    auto query_plan = std::make_shared<QueryPlan>(std::move(interpreter).extractQueryPlan());
    addConvertingActions(*query_plan, header, context);

    // TODO: fix view with UNION case for enabled serialize_query_plan separately (use findReadingSteps() instead)
    auto * node = findReadingStep<ReadFromTableStep>(query_plan->getRootNode());
    if (!node)
    {
        /// Nothing in the shipped plan would be marked as the coordinated read, so every replica would read
        /// the whole table and the initiator would union the duplicates. Ship no plan instead: the caller then
        /// sends the query text, which the replicas plan themselves. This is the case for a read through a
        /// table function, whose reading step is a `ReadFromTableFunctionStep` and which cannot carry the flag
        /// without a query-plan serialization version that older replicas would have to be excluded for.
        return nullptr;
    }

    typeid_cast<ReadFromTableStep *>(node->step.get())->useParallelReplicas() = true;

    return query_plan;
}

std::pair<QueryPlanPtr, bool> createLocalPlanForParallelReplicas(
    const QueryTreeNodePtr & query_tree,
    const Block & header,
    ContextPtr context,
    QueryProcessingStage::Enum processed_stage,
    ParallelReplicasReadingCoordinatorPtr coordinator,
    QueryPlanStepPtr analyzed_read_from_merge_tree,
    size_t replica_number)
{
    checkStackSize();

    /// Since we're passing a pre-analyzed query tree (not AST), the interpreter won't run
    /// query tree passes anyway. We must NOT set ignoreASTOptimizations() here because it
    /// causes isASTLevelOptimizationAllowed() to return false in PlannerContext, which changes
    /// how constant node names are generated (using source expression instead of _CAST wrapper),
    /// leading to column name mismatches with the expected header.
    auto select_query_options = SelectQueryOptions(processed_stage);
    /// Both stages leave the query's final LIMIT to the initiator, so a LIMIT here only bounds this replica's share.
    select_query_options.is_local_shard_plan = processed_stage == QueryProcessingStage::WithMergeableState
        || processed_stage == QueryProcessingStage::WithMergeableStateAfterAggregationAndLimit;
    /// The local replica's plan is united into the parent pipeline in this process.
    select_query_options.is_local_plan_for_distributed_query = true;

    auto new_context = Context::createCopy(context);
    new_context->setSetting("allow_experimental_parallel_reading_from_replicas", Field(0));

    /// Clone the query tree and disable parallel replicas in ALL QueryNode/UnionNode contexts.
    /// Each node gets a copy of its own context with parallel replicas disabled.
    /// This is necessary because the Planner extracts the context from each QueryNode,
    /// and the original query_tree has contexts with parallel replicas enabled.
    /// Without updating all nodes, nested subqueries (e.g. in JOINs) would still have
    /// parallel replicas enabled in their contexts, causing the Planner to create
    /// additional `ParallelReplicasReadingCoordinator` instances.
    auto local_query_tree = query_tree->clone();
    {
        VectorWithMemoryTracking<IQueryTreeNode *> nodes_to_visit;
        nodes_to_visit.push_back(local_query_tree.get());
        while (!nodes_to_visit.empty())
        {
            auto * current = nodes_to_visit.back();
            nodes_to_visit.pop_back();

            if (auto * query_node = current->as<QueryNode>())
            {
                auto node_context = Context::createCopy(query_node->getContext());
                node_context->increaseDistributedDepth();
                node_context->setSetting("allow_experimental_parallel_reading_from_replicas", Field(0));
                query_node->getMutableContext() = std::move(node_context);
            }
            else if (auto * union_node = current->as<UnionNode>())
            {
                auto node_context = Context::createCopy(union_node->getContext());
                node_context->increaseDistributedDepth();
                node_context->setSetting("allow_experimental_parallel_reading_from_replicas", Field(0));
                union_node->getMutableContext() = std::move(node_context);
            }

            for (auto & child : current->getChildren())
            {
                if (child)
                    nodes_to_visit.push_back(child.get());
            }
        }
    }

    auto interpreter = InterpreterSelectQueryAnalyzer(local_query_tree, new_context, select_query_options);
    auto query_plan = std::make_unique<QueryPlan>(std::move(interpreter).extractQueryPlan());

    const bool allow_view_over_mergetree = context->getSettingsRef()[Setting::parallel_replicas_allow_view_over_mergetree];
    bool right_branch_selected = false;
    auto reading_nodes = findReadingSteps(query_plan->getRootNode(), allow_view_over_mergetree, &right_branch_selected);
    if (reading_nodes.empty())
    {
        /// it can happen if merge tree table is empty — it'll be replaced with ReadFromPreparedSource
        return {std::move(query_plan), false};
    }

    /// Pin the snapshot replica to the initiator-local replica_num BEFORE any announcement
    /// is sent (either locally from here or from remote replicas over the network).
    coordinator->setSnapshotReplicaNum(replica_number);

    /// `analyzed_read_from_merge_tree` is always the leftmost leaf's scan, so it must not be reused
    /// for a scan reached through a `RIGHT JOIN` right branch: that is a different table expression.
    /// Passing no analysis makes the scan analyze itself.
    ReadFromMergeTree::AnalysisResultPtr analyzed_result_ptr;
    if (!right_branch_selected && analyzed_read_from_merge_tree.get())
    {
        auto * analyzed_merge_tree = typeid_cast<ReadFromMergeTree *>(analyzed_read_from_merge_tree.get());
        if (analyzed_merge_tree)
        {
            /// Best-effort bug catcher, not an invariant: the analysis is built by the caller from a
            /// different plan, and a storage id cannot tell two occurrences of one table apart.
            const auto * reused_by = typeid_cast<const ReadFromMergeTree *>(reading_nodes.front()->step.get());
            /// NOLINT(storage-live-name): read steps of the plan, not storages
            chassert(reused_by && reused_by->getStorageID() == analyzed_merge_tree->getStorageID(),
                     "pre-analyzed result belongs to a different table than the scan that reuses it");
            analyzed_result_ptr = analyzed_merge_tree->getAnalyzedResult();
        }
    }

    for (auto * reading_node : reading_nodes)
    {
        auto * reading = typeid_cast<ReadFromMergeTree *>(reading_node->step.get());

        MergeTreeAllRangesCallback all_ranges_cb
            = [coordinator](InitialAllRangesAnnouncement announcement) -> std::optional<InitialAllRangesAnnouncementResponse>
        { return coordinator->handleInitialAllRangesAnnouncement(std::move(announcement)); };

        MergeTreeReadTaskCallback read_task_cb = [coordinator](ParallelReadRequest req) -> std::optional<ParallelReadResponse>
        {
            fiu_do_on(FailPoints::slowdown_parallel_replicas_local_plan_read,
            {
                sleepForMilliseconds(20);
            });
            return coordinator->handleRequest(std::move(req));
        };

        auto read_from_merge_tree_parallel_replicas = reading->createLocalParallelReplicasReadingStep(
            context, analyzed_result_ptr, std::move(all_ranges_cb), std::move(read_task_cb), replica_number);
        reading_node->step = std::move(read_from_merge_tree_parallel_replicas);

        /// Only the first reading step can reuse the pre-analyzed result.
        analyzed_result_ptr = nullptr;
    }

    addConvertingActions(*query_plan, header, context);

    return {std::move(query_plan), true};
}

/// Collect every ReadFromMergeTree in a shipped fragment. Unlike findReadingSteps, this descends into a
/// UnionStep even when it is the fragment root: in a fragment a root UNION is a view expansion whose
/// branches must all be coordinated. This matches how the remote fragment marks its reads
/// (ConvertToDistributedVisitor::buildPlanFragment); otherwise a non-aggregating `SELECT * FROM view`
/// leaves later union branches as plain local reads whose rows are also returned by the remote fragment.
static void collectReadFromMergeTreeSteps(QueryPlan::Node * node, VectorWithMemoryTracking<QueryPlan::Node *> & result)
{
    if (!node)
        return;

    if (typeid_cast<ReadFromMergeTree *>(node->step.get()))
    {
        result.push_back(node);
        return;
    }

    for (auto * child : node->children)
        collectReadFromMergeTreeSteps(child, result);
}

/// The fragment was planned before it became a read on a replica, so its reads have no leaf limits.
/// A remote replica derives them from its context when it deserializes the fragment; do the same here.
static void addLeafLimits(QueryPlan::Node * node, const SizeLimits & leaf_limits)
{
    if (auto * source = dynamic_cast<SourceStepWithFilter *>(node->step.get()))
    {
        const auto & current = source->getQueryInfo().storage_limits;
        auto storage_limits = current ? std::make_shared<StorageLimitsList>(*current) : std::make_shared<StorageLimitsList>();
        StorageLimits limits;
        limits.leaf_limits = leaf_limits;
        storage_limits->push_back(std::move(limits));
        source->setStorageLimits(std::move(storage_limits));
    }

    for (auto * child : node->children)
        addLeafLimits(child, leaf_limits);
}

QueryPlanPtr createLocalPlanFragmentForParallelReplicas(
    ContextPtr context, QueryPlanPtr plan_fragment, ParallelReplicasReadingCoordinatorPtr coordinator, size_t replica_number)
{
    if (auto leaf_limits = buildStorageLimits(*context, SelectQueryOptions(QueryProcessingStage::FetchColumns)).leaf_limits; leaf_limits.hasLimits())
        addLeafLimits(plan_fragment->getRootNode(), leaf_limits);

    VectorWithMemoryTracking<QueryPlan::Node *> reading_nodes;
    collectReadFromMergeTreeSteps(plan_fragment->getRootNode(), reading_nodes);
    if (reading_nodes.empty())
    {
        /// it can happen if merge tree table is empty — it'll be replaced with ReadFromPreparedSource
        return plan_fragment;
    }

    for (auto * reading_node : reading_nodes)
    {
        auto * reading = typeid_cast<ReadFromMergeTree *>(reading_node->step.get());

        /// Only the coordinated read (marked for parallel reading) is split across replicas. A JOIN's other side is
        /// left as a plain full local read (broadcast), matching how it is read on remote replicas.
        if (!reading->isParallelReadingFromReplicas())
            continue;

        MergeTreeAllRangesCallback all_ranges_cb = [coordinator](InitialAllRangesAnnouncement announcement) -> std::optional<InitialAllRangesAnnouncementResponse>
        { return coordinator->handleInitialAllRangesAnnouncement(std::move(announcement)); };

        MergeTreeReadTaskCallback read_task_cb = [coordinator](ParallelReadRequest req) -> std::optional<ParallelReadResponse>
        {
            fiu_do_on(FailPoints::slowdown_parallel_replicas_local_plan_read, { sleepForMilliseconds(20); });
            return coordinator->handleRequest(std::move(req));
        };

        auto read_from_merge_tree_parallel_replicas = reading->createLocalParallelReplicasReadingStep(
            context, nullptr, std::move(all_ranges_cb), std::move(read_task_cb), replica_number);
        reading_node->step = std::move(read_from_merge_tree_parallel_replicas);
    }

    auto query_plan = std::make_unique<QueryPlan>();
    auto read_from_local = std::make_unique<ReadFromLocalParallelReplicaStep>(std::move(plan_fragment), std::move(context));
    query_plan->addStep(std::move(read_from_local));

    return query_plan;
}

QueryPlanPtr createRemotePlanFragmentForParallelReplicas(
    ContextPtr context,
    QueryPlanPtr plan_fragment,
    ParallelReplicasReadingCoordinatorPtr coordinator,
    const ClusterPtr & cluster,
    const VectorWithMemoryTracking<ConnectionPoolPtr> & connection_pools,
    std::optional<size_t> exclude_pool_index)
{
    /// The replica runs this fragment from the plan alone, so nothing there repeats the decision
    /// `Planner::buildPlanForQueryNode` makes for a shard that plans its own secondary query: the step
    /// has to be put on the fragment here. The structural conditions of that gate hold by construction:
    /// this fragment always runs as a secondary query on a replica, and its blocks always go back to the
    /// initiator over the network. The branch that is executed in this process, where nothing unmarshalls
    /// the blocks, is the sibling `createLocalPlanFragmentForParallelReplicas`.
    ///
    /// `context` is the per-replica context, so the depth `contextAllowsBlocksMarshalling` reads is the
    /// one the replica will see.
    if (contextAllowsBlocksMarshalling(*context))
        plan_fragment->addStep(std::make_unique<BlocksMarshallingStep>(plan_fragment->getCurrentHeader()));

    /// Serialize the fragment now, while a referenced `FutureSetFromSubquery` (e.g. `WHERE x IN (SELECT ...)`)
    /// still holds its query plan. This runs during `applyParallelReplicas`, before `addStepsToBuildSets`
    /// moves that plan out (`QueryPlan::optimize`), so the shipped fragment captures the subquery plan; at
    /// execution `Connection::sendQueryPlan` reuses these cached bytes. Mirrors the eager `ensureSerialized`
    /// on the query-tree-based path in `ClusterProxy::executeQueryWithParallelReplicas`.
    plan_fragment->ensureSerialized(DBMS_QUERY_PLAN_SERIALIZATION_VERSION);

    /// The limits of all reads split across replicas, checked against the progress the remote replicas report.
    /// Not of a JOIN's broadcast side: without parallel replicas it is read first, so its limits miss the other side.
    auto storage_limits = std::make_shared<StorageLimitsList>();
    VectorWithMemoryTracking<QueryPlan::Node *> reading_nodes;
    collectReadFromMergeTreeSteps(plan_fragment->getRootNode(), reading_nodes);
    for (auto * reading_node : reading_nodes)
    {
        const auto & reading = typeid_cast<const ReadFromMergeTree &>(*reading_node->step);
        if (!reading.isParallelReadingFromReplicas())
            continue;
        if (const auto & limits = reading.getQueryInfo().storage_limits)
            storage_limits->insert(storage_limits->end(), limits->begin(), limits->end());
    }

    auto read_from_remote = std::make_unique<ReadFromParallelReplicasStep>(
        std::move(plan_fragment),
        cluster,
        coordinator,
        context,
        connection_pools,
        std::move(storage_limits),
        exclude_pool_index,
        cluster->getShardsInfo().at(0).pool);

    auto query_plan = std::make_unique<QueryPlan>();
    query_plan->addStep(std::move(read_from_remote));
    return query_plan;
}
}
