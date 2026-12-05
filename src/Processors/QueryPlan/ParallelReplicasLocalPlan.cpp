#include <array>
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

ContextPtr getShippedFragmentContext(const QueryTreeNodePtr & query_tree, ContextPtr fallback)
{
    if (const auto * query_node = query_tree->as<QueryNode>())
        return query_node->getContext();
    if (const auto * union_node = query_tree->as<UnionNode>())
        return union_node->getContext();
    return fallback;
}

/// The initiator-local fragment is the initiator's share of the very same fragment the remote replicas run, so
/// the settings that shape the read-in-order pipeline must be the ones the fragment is shipped with. The step is
/// built with the outer query context (`buildQueryPlanForParallelReplicas` passes `planner_context->getQueryContext()`,
/// which is the outer context even when the fragment is a subquery with its own `SETTINGS`), and that context is
/// also the one every runtime setting lookup in `ReadFromMergeTree` goes through. So a subquery-scoped
/// `read_in_order_use_virtual_row_per_block` would be honoured by the remote replicas, which re-plan the shipped
/// fragment under it, but not by the initiator-local fragment, which would keep evaluating the per-part
/// `PrefetchingConcat` guard under the outer value.
///
/// The outer context still has to be the base: it carries the parallel-replicas plumbing the reading step needs
/// (the cluster for parallel replicas, `max_parallel_replicas`, the client info identifying the local replica).
/// So copy over exactly the read-in-order settings that `ReadFromMergeTree` consults at pipeline-build time.
/// This mirrors the optimizer-side override in `optimizeTree` (`ReadFromLocalParallelReplicaStep`): if a new
/// setting starts gating the in-order read path from the step context, it must be added here too.
///
/// The stream-budget pair is on the list because the `ReadFromMergeTree` constructor re-derives the stream
/// budget from the supplied context: it clamps (or, with the asynchronous-read pool, re-expands)
/// `requested_num_streams` by `max_streams_for_merge_tree_reading` before `copyReadInOrderContractFrom` runs,
/// and `output_streams_limit` is re-computed the same way. The rebuilt step is handed the shipped fragment's
/// already-budgeted stream count, so re-clamping it by the *outer* value would make the initiator-local
/// rebuild disagree with the remote replicas on how many read streams the fragment has - and for an in-order
/// read the per-part split streams are a coordinator contract: only the snapshot replica may introduce
/// stream ids, so streams the initiator did not build are dropped as unknown.
///
/// The `merge_tree_min_*_for_concurrent_read` family (with the `_for_remote_filesystem` variants) and
/// `merge_tree_min_read_task_size` are on the list for the same reason: together they derive
/// `PartRangesReadInfo::min_marks_for_concurrent_read`, which `spreadMarkRangesAmongStreamsWithOrder` uses both
/// to shrink the global stream count and to cap the per-part split count. A branch-scoped override of any of
/// them would make the initiator-local rebuild and the remote replicas choose different `#split_i` topologies
/// for the same shipped fragment.
///
/// `merge_tree_determine_task_size_by_prewhere_columns` and `merge_tree_min_bytes_per_task_for_remote_reading`
/// are on the list because `MergeTreeReadPoolBase::calculateMinMarksPerTask` consults them (for parts stored on
/// remote disks) when the reading pipeline is built, and the derived `min_marks_per_task` is not local to the
/// replica: the snapshot replica writes it into the coordinator's first announcement and the followers reuse it.
/// Under the outer value the initiator-local fragment would announce a task size that disagrees with what the
/// remote replicas derive from the shipped fragment's own settings.
///
/// `read_in_order_use_buffering` and `prefer_external_sort_block_bytes` are on the list because
/// `spreadMarkRangesAmongStreamsWithOrder` derives the per-part `PrefetchingConcat` read-ahead budget from
/// them at pipeline-build time. A branch-scoped `read_in_order_use_buffering = 0` would switch the read-ahead
/// off on the remote replicas while the initiator-local fragment kept the outer budget and went on
/// prefetching. The row half of that budget is taken from the step's own `block_size.max_block_size_rows`,
/// which the shipped fragment already carries, so `max_block_size` does not have to be on this list.
///
/// `fragment_context` is taken per reading step, not once for the whole fragment: with
/// `parallel_replicas_allow_view_over_mergetree` a view can expand into a `UNION ALL` whose branches carry their
/// own `SETTINGS`, and the analyzer gives each branch its own `QueryNode` context. Each branch is planned by its
/// own `Planner` under that context (`buildPlannerContext` takes the node's context), so on a remote replica each
/// branch's `ReadFromMergeTree` looks these settings up in the branch context. Deriving one context from the
/// fragment root would flatten those branches on the initiator only. Optimizer-level gates are not affected:
/// a plan is optimized once, under the top-level context, on the initiator and on the replicas alike.
static ContextPtr makeShippedFragmentReadingContext(const ContextPtr & context, const ContextPtr & fragment_context)
{
    static constexpr std::array read_in_order_runtime_settings{
        "read_in_order_use_virtual_row",
        "read_in_order_use_virtual_row_per_block",
        "read_in_order_two_level_merge_threshold",
        "max_streams_for_merge_tree_reading",
        "allow_asynchronous_read_from_io_pool_for_merge_tree",
        "merge_tree_min_rows_for_concurrent_read",
        "merge_tree_min_bytes_for_concurrent_read",
        "merge_tree_min_rows_for_concurrent_read_for_remote_filesystem",
        "merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem",
        "merge_tree_min_read_task_size",
        "merge_tree_determine_task_size_by_prewhere_columns",
        "merge_tree_min_bytes_per_task_for_remote_reading",
        "read_in_order_use_buffering",
        "prefer_external_sort_block_bytes",
    };

    if (!fragment_context || fragment_context.get() == context.get())
        return context;

    const auto & settings = context->getSettingsRef();
    const auto & fragment_settings = fragment_context->getSettingsRef();

    ContextMutablePtr reading_context;
    for (const auto * name : read_in_order_runtime_settings)
    {
        auto fragment_value = fragment_settings.get(name);
        if (fragment_value == settings.get(name))
            continue;

        if (!reading_context)
            reading_context = Context::createCopy(context);
        reading_context->setSetting(name, fragment_value);
    }

    if (!reading_context)
        return context;
    return reading_context;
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
            chassert(reused_by && reused_by->getStorageID() == analyzed_merge_tree->getStorageID(),
                     "pre-analyzed result belongs to a different table than the scan that reuses it");
            analyzed_result_ptr = analyzed_merge_tree->getAnalyzedResult();
        }
    }

    for (auto * reading_node : reading_nodes)
    {
        auto * reading = typeid_cast<ReadFromMergeTree *>(reading_node->step.get());

        /// The step was planned under the context of the query node it belongs to, which is the branch context
        /// for a view expanded into `UNION ALL`, so it is the shipped scope of this particular read.
        auto reading_context = makeShippedFragmentReadingContext(context, reading->getContext());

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
            reading_context, analyzed_result_ptr, std::move(all_ranges_cb), std::move(read_task_cb), replica_number);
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
