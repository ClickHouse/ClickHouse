#include <functional>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <memory>
#include <optional>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnSet.h>
#include <Core/Joins.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/ClusterProxy/executeQuery.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/Set.h>
#include <Parsers/StorageID.h>
#include <Interpreters/TableJoin.h>
#include <Parsers/IAST.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Processors/QueryPlan/BuildRuntimeFilterStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FillingStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/LimitRangeStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/ParallelReplicasLocalPlan.h>
#include <Processors/QueryPlan/ParallelReplicasSplitStep.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/QueryPlanVisitor.h>
#include <Processors/QueryPlan/ReadFromLocalReplica.h>
#include <Processors/QueryPlan/ReadFromMemoryStorageStep.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadFromParallelReplicas.h>
#include <Processors/QueryPlan/ReadFromRemote.h>
#include <Processors/QueryPlan/ReadFromTableStep.h>
#include <Processors/QueryPlan/executeQueryPlanIntoTemporaryTable.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/QueryPlan/TotalsHavingStep.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Storages/MaterializedView/RefreshSet.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/StorageFromMergeTreeProjection.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageLog.h>
#include <Storages/StorageMemory.h>
#include <Storages/StorageMerge.h>
#include <Common/logger_useful.h>


namespace DB
{
namespace Setting
{
extern const SettingsBool parallel_replicas_allow_merge_tables;
extern const SettingsUInt64 max_rows_to_transfer;
extern const SettingsUInt64 max_bytes_to_transfer;
extern const SettingsBool parallel_replicas_for_non_replicated_merge_tree;
}

namespace QueryPlanOptimizations
{

/// Placeholder kept in a distributed fragment whose own output columns were all pruned away.
constexpr std::string_view fragment_dummy_result_name = "__parallel_replicas_fragment_dummy";

/// Plan-wide collector of the MergeTree reads to distribute (defined below; used by buildPlanFragment).
/// A `MergeTree` read the pass would distribute, and the table it reads. A `Merge` read contributes one
/// entry per underlying table while `consider_merges` is set - all sharing that one node - which is what the
/// duplicate check of a union needs in order to judge a plan before any `Merge` is expanded.
struct ReadToDistribute
{
    QueryPlan::Node * node;
    StorageID storage_id;
};

static VectorWithMemoryTracking<ReadToDistribute> collectReadsToDistribute(QueryPlan::Node * node, bool consider_merges = false);

/// Side of a JOIN; `Left`/`Right` double as the join node's child indices.
enum class JoinSide : size_t
{
    Left = 0,
    Right = 1,
    None = 2,
};

/// Coordinated side of an eligible JOIN (the side split across replicas): left for INNER (ALL) and LEFT,
/// right for RIGHT; `None` otherwise (FULL/CROSS/COMMA/PASTE, INNER non-ALL). The other side is read in
/// full by every replica.
static JoinSide coordinatedJoinSide(const QueryPlan::Node * node)
{
    /// The pass runs before logical joins are converted to physical (see optimizeTreeSecondPass), so an
    /// eligible join is always a JoinStepLogical here.
    const auto * join = typeid_cast<const JoinStepLogical *>(node->step.get());
    if (!join)
        return JoinSide::None;

    /// A set-operation join removes duplicates only among the rows it sees, so neither side may be split.
    if (join->getJoinOperator().set_operation != JoinSetOperation::None)
        return JoinSide::None;

    const JoinKind kind = join->getJoinOperator().kind;
    const JoinStrictness strictness = join->getJoinOperator().strictness;

    if ((kind == JoinKind::Inner && strictness == JoinStrictness::All) || kind == JoinKind::Left)
        return JoinSide::Left;
    if (kind == JoinKind::Right)
        return JoinSide::Right;

    return JoinSide::None;
}

/// Can this MergeTree read be part of a shipped fragment?
bool mergeTreeReadCanBeShipped(const ReadFromMergeTree & read)
{
    /// A refreshable MaterializedView that swaps its target on each refresh (non-APPEND) must stay
    /// local: the target read is shipped by name and re-resolved per replica without RefreshTask's
    /// sync/lock, so a refresh could swap or drop it under the remote read. RefreshSet registers
    /// exactly these swap targets. An APPEND refreshable MV reads a fixed target (like a regular MV)
    /// and is safe to distribute.
    const auto & mergetree_data = read.getMergeTreeData();
    if (read.getContext()->getRefreshSet().tryGetTaskForInnerTable(mergetree_data.getStorageID()))
        return false;

    /// A temporary table exists only in the session of the initiator: a replica refuses a read of the temporary
    /// database with `DATABASE_ACCESS_DENIED`. Rejecting the read keeps it out of every fragment - no split marker
    /// is planted above it, and a join whose broadcast side reads it is not lifted into one - while the other
    /// subtrees of the query can still be distributed.
    if (mergetree_data.getStorageID().database_name == DatabaseCatalog::TEMPORARY_DATABASE)
        return false;

    /// A read through `mergeTreeProjection` reads the parts of a projection, but it is serialized as a read of the
    /// parent table, so a replica would read the parent's own parts instead: a wrong result, or `NOT_FOUND_COLUMN_IN_BLOCK`
    /// for a column only the projection has. Query-based parallel replicas does not distribute such a read either.
    /// A projection the optimizer picks for a read of the table keeps the table's storage, so it is not affected.
    if (typeid_cast<const StorageFromMergeTreeProjection *>(&read.getStorageSnapshot()->storage))
        return false;

    /// Direct read from a text index (`query_plan_direct_read_from_text_index`) rewrites the text-search
    /// functions of the read's PREWHERE into `__text_index_*` virtual columns, which only this read's
    /// index read tasks materialize. `ReadFromMergeTree::serialize` does not carry that task map, so a
    /// replica deserializing the fragment fails with `Column '__text_index_...' not found in table`
    /// while building the read step. Shipping it also breaks execution when PREWHERE and WHERE carry
    /// different text-search queries, see https://github.com/ClickHouse/ClickHouse/issues/113664.
    /// `supportsBucketedRead` refuses a bucketed distributed read for the same reason, but nothing
    /// rejects an ordinary shipped fragment - `isSerializable` is unconditionally true for this step -
    /// so the read has to be kept local here, as for Top-K above. `optimizeTreeSecondPass` applies the direct read only after
    /// `applyParallelReplicas`, so that the replicas apply it themselves: a read has the tasks only if its plan is optimized
    /// again with the setting turned on.
    if (!read.getIndexReadTasks().empty())
        return false;

    /// The pinned block-number boundary is not serialized: a follower rebuilds the read with
    /// max_block_numbers_to_read = nullptr and would read past the initiator's snapshot boundary.
    if (read.hasPinnedBlockNumbers())
        return false;

    /// A read of a `UNIQUE KEY` table cannot be serialized, see `ReadFromMergeTree::serialize`. Query-based parallel
    /// replicas does not distribute such a read either (`isStorageEligibleForParallelReplicas`).
    if (read.getStorageMetadata()->hasUniqueKey())
        return false;

    /// A non-replicated table can hold different data on each replica, so reading it remotely is opt-in.
    return mergetree_data.supportsReplication()
        || read.getContext()->getSettingsRef()[Setting::parallel_replicas_for_non_replicated_merge_tree];
}

static bool mergeTreeReadCanBeCoordinated(const ReadFromMergeTree & read)
{
    /// `createParallelReplicasPlan` checks the read's context, where the planner may have disabled parallel replicas.
    /// Only a coordinated read has to pass it: a read which is only shipped, like the broadcast side of a join or the
    /// read of an `IN` set, is executed whole by every replica.
    /// It also keeps a query that uses time series tags from being distributed, see `ClusterProxy::queryUsesTimeSeriesTags`.
    return mergeTreeReadCanBeShipped(read) && ClusterProxy::canUseParallelReplicasOnInitiator(read.getContext());
}

/// The broadcast side of a shipped join is executed in full by every replica, so its MergeTree reads must
/// pass the same rules as the coordinated ones - otherwise each replica would join against its own data.
static bool subtreeHasUnshippableRead(const QueryPlan::Node * node)
{
    if (!node)
        return false;
    if (const auto * read = typeid_cast<const ReadFromMergeTree *>(node->step.get()))
        return !mergeTreeReadCanBeShipped(*read);
    for (const auto * child : node->children)
        if (subtreeHasUnshippableRead(child))
            return true;
    return false;
}

static bool subtreeHasStep(const QueryPlan::Node * node, const std::function<bool(const IQueryPlanStep &)> & predicate)
{
    if (predicate(*node->step))
        return true;
    for (const auto * child : node->children)
        if (subtreeHasStep(child, predicate))
            return true;
    return false;
}


static bool isSplitMarker(const IQueryPlanStep & step)
{
    return typeid_cast<const ParallelReplicasSplitStep *>(&step) != nullptr;
}

/// A fragment is cloned and then serialized, so every step in it must be serializable. Checking that
/// generically (instead of enumerating step types) keeps new non-serializable steps out automatically:
/// a prepared-lookup join (JoinStepLogicalLookup) and correlated-subquery decorrelation (which buffers a
/// subplan through an in-process ChunkBuffer) are both rejected this way. Split markers are exempt: they
/// are consumed when the fragment is built (see ConvertToDistributedVisitor) and never get serialized.
static bool subtreeIsShippable(const QueryPlan::Node * node)
{
    const auto * offending = findNonSerializableStep(node, isSplitMarker);
    if (!offending)
        return true;

    LOG_DEBUG(
        getLogger("ApplyParallelReplicas"),
        "Not distributing the read: step '{}' is not serializable for remote execution",
        offending->step->getName());
    return false;
}

/// True if `predicate` holds for any `ActionsDAG` a step in this subtree hands to its `serialize` - a
/// filter, an expression, a join's `ON` conditions, a `HAVING` over totals, a filter fused into `ARRAY JOIN`, or a
/// source step's row-level filter and PREWHERE. Only those DAGs are visited, because only they reach a replica; a step which
/// serializes a DAG not listed here would escape every check built on this walk. Child plans are walked
/// too, so a subplan held by a step (`ReadFromMerge`) is not invisible.
static bool checkQueryPlanActionDAGs(const QueryPlan::Node * node, const std::function<bool(const ActionsDAG &)> & predicate);

/// A set that is already built here with all its values, e.g. for index analysis, is shipped as the values: the replicas do
/// not run the subquery again, and all of them use the set of the initiator. A set that is too big for `max_rows_to_transfer`
/// and `max_bytes_to_transfer` is shipped as its plan.
static bool setCanBeShippedAsValues(const FutureSetFromSubquery & future_set, const SizeLimits & transfer_limits)
{
    const auto set = future_set.get();
    if (!set || !set->hasExplicitSetElements() || set->isTruncated())
        return false;

    const auto columns = set->getSetElements();
    const UInt64 num_rows = columns.empty() ? 0 : columns.front()->size();
    UInt64 num_bytes = 0;
    for (const auto & column : columns)
        num_bytes += column->byteSize();
    /// A complete set at a limit is within it, as for the sets that `make_distributed_plan` ships. `SizeLimits::softCheck`
    /// tells a stream to stop at the limit instead.
    return (!transfer_limits.max_rows || num_rows <= transfer_limits.max_rows)
        && (!transfer_limits.max_bytes || num_bytes <= transfer_limits.max_bytes);
}

static String formatSetForLogging(const FutureSetFromSubquery & future_set, const ActionsDAG::Node & node)
{
    const auto ast = future_set.getSourceAST();
    return ast ? ast->formatForLogging(/*max_length=*/ 1000) : node.result_name;
}

/// True if the DAG references an `IN`/`NOT IN` subquery set which cannot be shipped. A set that is already built with
/// its values is shipped as them, see `setCanBeShippedAsValues`. Any other set is shipped as its subquery plan, and every
/// replica rebuilds the set from it, so it is unshippable in three cases:
/// - the plan is missing: an in-place build consumed it (the subquery source is non-clonable, or the set was built for
///   `PREWHERE`, a row policy or a filter by virtual columns) and the set is not shipped as its values, e.g. it is bigger
///   than `max_rows_to_transfer`, which throws `Cannot serialize FutureSetFromSubquery with no query plan`;
/// - the plan is there but holds a step with no `serialize`. `generateRandom()` is such a source: it is
///   read through `ReadFromStorageStep`, whose `isSerializable` accepts only `system.one`, and shipping it
///   throws `Method serialize is not implemented`. A present plan says nothing about serializability, so
///   the plan itself has to be checked;
/// - the plan is serializable but not deterministic. Rebuilding it per replica would then give each one a
///   different set, and an `IN` is supposed to compare against a single set - wrong rows, no exception.
///   `rand()` is the example: unlike `now()`, it is not constant-folded (folding needs a `ColumnConst`
///   result), so it reaches the replicas as a live function and each evaluates it itself.
/// `visited` holds the sets already checked: a set can be referenced from several places, and the sets nested in
/// a set's plan are checked recursively.
static bool dagReferencesUnshippableSubquerySet(
    const ActionsDAG & dag, const SizeLimits & transfer_limits, UnorderedSetWithMemoryTracking<const FutureSetFromSubquery *> & visited)
{
    for (const auto & node : dag.getNodes())
    {
        if (!node.column || !WhichDataType(node.result_type).isSet())
            continue;
        const auto * column_set = typeid_cast<const ColumnSet *>(node.column->getDataColumnPtr().get());
        if (!column_set)
            continue;
        const auto future_set = column_set->getData();
        auto * from_subquery = typeid_cast<FutureSetFromSubquery *>(future_set.get());
        if (!from_subquery || !visited.insert(from_subquery).second)
            continue;

        if (setCanBeShippedAsValues(*from_subquery, transfer_limits))
        {
            from_subquery->markShippedAsValues();
            continue;
        }

        const auto * subquery_plan = from_subquery->getQueryPlanForShipping();
        if (!subquery_plan)
        {
            LOG_DEBUG(
                getLogger("ApplyParallelReplicas"),
                "Not distributing the read: IN-subquery set {} can be shipped neither as its values nor as its plan",
                formatSetForLogging(*from_subquery, node));
            return true;
        }

        if (const auto * offending = findNonSerializableStep(subquery_plan->getRootNode()))
        {
            LOG_DEBUG(
                getLogger("ApplyParallelReplicas"),
                "Not distributing the read: step '{}' of an IN-subquery set is not serializable for "
                "remote execution",
                offending->step->getName());
            return true;
        }

        /// Every replica runs this plan to build the set, so its reads must pass the rules of the fragment's own reads.
        if (subtreeHasUnshippableRead(subquery_plan->getRootNode()))
        {
            LOG_DEBUG(
                getLogger("ApplyParallelReplicas"),
                "Not distributing the read: an IN-subquery set reads a table that cannot be read on a replica");
            return true;
        }

        /// `dagContainsNonDeterministicFunction` asks for determinism *within* one query, which is the right
        /// question here: `now()` and friends are folded to their value on the initiator and the value is
        /// what gets serialized, so only a function which is recomputed per row - and therefore per replica -
        /// is rejected.
        if (checkQueryPlanActionDAGs(subquery_plan->getRootNode(), dagContainsNonDeterministicFunction))
        {
            LOG_DEBUG(
                getLogger("ApplyParallelReplicas"),
                "Not distributing the read: an IN-subquery set is not deterministic, so every replica "
                "would build a different one");
            return true;
        }

        /// The sets the plan of this set uses are shipped with it, so they have to pass the same checks.
        if (checkQueryPlanActionDAGs(
                subquery_plan->getRootNode(),
                [&](const ActionsDAG & nested_dag) { return dagReferencesUnshippableSubquerySet(nested_dag, transfer_limits, visited); }))
            return true;

        /// The fragment is serialized when its read starts, and by then the plan was consumed to build the set here.
        if (!from_subquery->keepQueryPlanForShipping())
        {
            LOG_DEBUG(
                getLogger("ApplyParallelReplicas"),
                "Not distributing the read: the plan of IN-subquery set {} cannot be copied for shipping",
                formatSetForLogging(*from_subquery, node));
            return true;
        }
    }
    return false;
}

static bool checkQueryPlanActionDAGs(const QueryPlan::Node * node, const std::function<bool(const ActionsDAG &)> & predicate)
{
    if (!node)
        return false;

    auto * step = node->step.get();
    if (const auto * filter = typeid_cast<const FilterStep *>(step))
    {
        if (predicate(filter->getExpression()))
            return true;
    }
    else if (const auto * expression = typeid_cast<const ExpressionStep *>(step))
    {
        if (predicate(expression->getExpression()))
            return true;
    }
    else if (const auto * join = typeid_cast<const JoinStepLogical *>(step))
    {
        /// `JoinStepLogical::serialize` writes this one DAG; `join_operator` (the `ON` conditions and the
        /// residual filter) and `actions_after_join` are only node ids into it. An `ON` conjunct which reads
        /// the preserved side of an outer join stays here instead of being pushed down to that side - see
        /// `canPushDownFromOn` - so this is where such a set is found.
        if (predicate(join->getActionsDAG()))
            return true;
    }
    else if (const auto * totals_having = typeid_cast<const TotalsHavingStep *>(step))
    {
        /// A fragment never holds the outer query's `HAVING` - it ends at the partial aggregation, and
        /// `HAVING` runs above the merge on the initiator. A set's subquery plan is shipped whole, though,
        /// so `IN (SELECT ... GROUP BY ... WITH TOTALS HAVING ...)` does put one in the walked plan.
        if (const auto * actions = totals_having->getActions())
            if (predicate(*actions))
                return true;
    }
    else if (const auto * array_join = typeid_cast<const ArrayJoinStep *>(step))
    {
        /// `ArrayJoinStep::serialize` writes the element filter fused into it from a `FilterStep` above.
        if (const auto & element_filter = array_join->getElementFilter())
            if (predicate(*element_filter))
                return true;
    }
    else if (const auto * limit_range = typeid_cast<const LimitRangeStep *>(step))
    {
        /// The conditions of `LIMIT ... AFTER` and `LIMIT ... UNTIL` are serialized with the step.
        if (predicate(limit_range->getConditions()))
            return true;
    }
    else if (const auto * filling = typeid_cast<const FillingStep *>(step))
    {
        /// The `INTERPOLATE` expressions of `WITH FILL` are serialized with the step.
        if (const auto & interpolate = filling->getInterpolateDescription())
            if (predicate(interpolate->actions))
                return true;
    }
    else if (const auto * source_with_filter = dynamic_cast<const SourceStepWithFilter *>(step))
    {
        /// Both are serialized with the read (`ReadFromMergeTree::serialize` writes `row_level_filter` and
        /// `prewhere_info`), and index analysis builds the sets of both in place, so either can carry a set
        /// whose plan is gone. A row policy (`USING k IN (SELECT ...)`) reaches the read this way.
        if (const auto row_level_filter = source_with_filter->getRowLevelFilter())
            if (predicate(row_level_filter->actions))
                return true;

        if (const auto prewhere_info = source_with_filter->getPrewhereInfo())
            if (predicate(prewhere_info->prewhere_actions))
                return true;
    }

    for (auto * child_plan : step->getChildPlans(/*for_explain=*/ false))
        if (child_plan && checkQueryPlanActionDAGs(child_plan->getRootNode(), predicate))
            return true;

    for (const auto * child : node->children)
        if (checkQueryPlanActionDAGs(child, predicate))
            return true;
    return false;
}

/// True if any step in the fragment references a subquery set which cannot be shipped: the fragment is not shipped then,
/// and the read is not distributed. Marks the sets that the fragment ships as their values, and keeps a copy of the plans
/// of those it ships as their plans.
static bool fragmentHasUnshippableSubquerySet(const QueryPlan::Node * node, const SizeLimits & transfer_limits)
{
    UnorderedSetWithMemoryTracking<const FutureSetFromSubquery *> visited;
    return checkQueryPlanActionDAGs(
        node, [&](const ActionsDAG & dag) { return dagReferencesUnshippableSubquerySet(dag, transfer_limits, visited); });
}

/// A broadcast side that `runIntoTemporaryTable` runs: a read of a `Memory`, temporary, `Log` or `TinyLog` table, with only
/// expressions and filters above it. Such a side reads only the rows that are already in the table, so running it during the
/// plan optimization gives the same rows as running it with the query.
static bool sideCanRunIntoTemporaryTable(const QueryPlan::Node * node)
{
    const auto & step = *node->step;
    if (node->children.empty())
    {
        if (typeid_cast<const ReadFromStorageLogStep *>(&step))
            return true;
        const auto * read = typeid_cast<const ReadFromMemoryStorageStep *>(&step);
        if (!read || read->isDelayedReadForGlobalSubqueries())
            return false;
        const auto * memory = typeid_cast<const StorageMemory *>(read->getStorage().get());
        return memory && !memory->getMaterializedCTE();
    }

    if (node->children.size() != 1 || (!typeid_cast<const ExpressionStep *>(&step) && !typeid_cast<const FilterStep *>(&step)))
        return false;
    return sideCanRunIntoTemporaryTable(node->children.front());
}

/// True if an expression of the subtree uses the set of a subquery that is not built yet. Such a set is built when the query
/// runs, by a step above the subtree.
static bool usesSetNotBuiltYet(const QueryPlan::Node * node)
{
    return checkQueryPlanActionDAGs(node, [](const ActionsDAG & dag)
    {
        for (const auto & dag_node : dag.getNodes())
        {
            if (!dag_node.column || !WhichDataType(dag_node.result_type).isSet())
                continue;
            const auto * column_set = typeid_cast<const ColumnSet *>(dag_node.column->getDataColumnPtr().get());
            if (!column_set)
                continue;
            const auto * from_subquery = typeid_cast<const FutureSetFromSubquery *>(column_set->getData().get());
            if (from_subquery && !from_subquery->get())
                return true;
        }
        return false;
    });
}

class ApplyParallelReplicasVisitor : public QueryPlanVisitor<ApplyParallelReplicasVisitor>
{
    QueryPlan & query_plan;
    QueryPlan::Nodes & nodes;
    const QueryPlanOptimizationSettings & optimization_settings;
    const Optimization::ExtraSettings & extra_settings;
    /// The temporary tables made by `runIntoTemporaryTable`, with the query contexts that hold them.
    MapWithMemoryTracking<String, ContextPtr> temporary_tables;

public:
    ApplyParallelReplicasVisitor(
        QueryPlan & query_plan_,
        QueryPlan::Nodes & nodes_,
        const QueryPlanOptimizationSettings & optimization_settings_,
        const Optimization::ExtraSettings & extra_settings_)
        : QueryPlanVisitor<ApplyParallelReplicasVisitor>(query_plan_.getRootNode())
        , query_plan(query_plan_)
        , nodes(nodes_)
        , optimization_settings(optimization_settings_)
        , extra_settings(extra_settings_)
    {
    }

    [[nodiscard]] const MapWithMemoryTracking<String, ContextPtr> & getTemporaryTables() const { return temporary_tables; }

    bool visitTopDownImpl(QueryPlan::Node * current_node, QueryPlan::Node *)
    {
        /// A set of a subquery that returns no rows is not built, see `removeSetsOfAlwaysFalseScope`. Before any split is lifted, so
        /// that a fragment does not ship such a set.
        removeSetsOfAlwaysFalseScope(*current_node, nodes);
        return true;
    }

    /// If `node` is a UnionStep whose every branch is a split marker, pull a single split above the
    /// union (the union then operates on the reads directly). `node` becomes that split, so the split
    /// keeps lifting through the code below (e.g. to a partial aggregation above the union) and the whole
    /// union ships as one fragment. Branches are left untouched if not all of them are split markers
    /// (e.g. a mixed view over MergeTree + non-MergeTree), so those distribute per branch instead.
    void liftSplitsAboveUnion(QueryPlan::Node * node)
    {
        if (!typeid_cast<UnionStep *>(node->step.get()) || node->children.empty())
            return;

        for (const auto * child : node->children)
            if (!typeid_cast<const ParallelReplicasSplitStep *>(child->step.get()))
                return;

        auto & union_node = nodes.emplace_back();
        union_node.step = std::move(node->step);
        union_node.children.reserve(node->children.size());
        for (auto * child : node->children)
            union_node.children.push_back(child->children.front());

        node->step = std::make_unique<ParallelReplicasSplitStep>(union_node.step->getOutputHeader());
        node->children = {&union_node};
    }

    /// Runs the subtree here and writes its result into a temporary table of the query, which is sent to the replicas with
    /// the query. Returns a node that reads the table by its name, which a replica resolves to the table it received, or
    /// nullptr if the subtree cannot be written into a table.
    QueryPlan::Node * runIntoTemporaryTable(QueryPlan::Node * subtree, QueryPlan::Node * coordinated)
    {
        /// The fragment is sent and resolved with the context of the coordinated read, which may have a query context of its
        /// own, e.g. in a view with `SQL SECURITY DEFINER`.
        const auto reads = collectReadsToDistribute(coordinated);
        if (reads.empty())
            return nullptr;
        const auto query_context = typeid_cast<const ReadFromMergeTree &>(*reads.front().node->step).getContext()->getQueryContext();

        /// The read finds the columns of the table by the names of the header. The table stores the columns that are not
        /// constant, and the constant ones are added back after the read, with their values from the header.
        const auto header = subtree->step->getOutputHeader();
        NameSet names;
        ColumnsWithTypeAndName stored_columns;
        for (const auto & column : *header)
        {
            if (!names.insert(column.name).second)
                return nullptr;
            if (!column.column || !isColumnConst(*column.column))
                stored_columns.push_back(column);
        }
        if (stored_columns.empty())
            return nullptr;
        const auto stored_header = std::make_shared<const Block>(stored_columns);
        const bool has_constants = stored_columns.size() != header->columns();

        static std::atomic<UInt64> table_number = 0;
        const auto table_name = fmt::format("_data_parallel_replicas_{}", table_number.fetch_add(1));

        auto subtree_plan = QueryPlan::extractSubplan(subtree, nodes, query_plan);
        if (has_constants)
        {
            ActionsDAG keep_stored(header->getNamesAndTypesList());
            ActionsDAG::NodeRawConstPtrs outputs;
            for (const auto * input : keep_stored.getInputs())
                if (stored_header->has(input->result_name))
                    outputs.push_back(input);
            keep_stored.getOutputs() = std::move(outputs);
            subtree_plan.addStep(std::make_unique<ExpressionStep>(subtree_plan.getCurrentHeader(), std::move(keep_stored)));
        }

        auto subtree_optimization_settings = optimization_settings;
        subtree_optimization_settings.enable_parallel_replicas = false;
        auto table = executeQueryPlanIntoTemporaryTable(
            subtree_plan, subtree_optimization_settings, stored_header->getNamesAndTypesList(), query_context);
        query_context->addExternalTable(table_name, std::move(table));
        temporary_tables.emplace(table_name, query_context);

        auto & read_node = nodes.emplace_back();
        read_node.step = std::make_unique<ReadFromTableStep>(stored_header, table_name, TableExpressionModifiers{});
        if (!has_constants)
            return &read_node;

        ActionsDAG add_constants(stored_header->getNamesAndTypesList());
        ActionsDAG::NodeRawConstPtrs outputs;
        for (const auto & column : *header)
        {
            if (stored_header->has(column.name))
                outputs.push_back(&add_constants.findInOutputs(column.name));
            else
                outputs.push_back(&add_constants.addColumn(
                    typeid_cast<const ColumnConst &>(*column.column).getPtr(), column.type, column.name));
        }
        add_constants.getOutputs() = std::move(outputs);

        auto & constants_node = nodes.emplace_back();
        constants_node.step = std::make_unique<ExpressionStep>(stored_header, std::move(add_constants));
        constants_node.children = {&read_node};
        return &constants_node;
    }

    /// If `node` is an eligible JOIN whose coordinated-side child is a split marker, pull the split above the
    /// join so the whole join ships as one fragment (coordinated side read directly, other side
    /// broadcast). `node` becomes the split and keeps lifting through the code below.
    void liftSplitAboveJoin(QueryPlan::Node * node)
    {
        const auto coordinated_side = coordinatedJoinSide(node);
        if (coordinated_side == JoinSide::None)
            return;

        /// RightAny picks one right row per left row out of the whole right table, so the join must see all of it.
        if (coordinated_side == JoinSide::Right
            && typeid_cast<const JoinStepLogical *>(node->step.get())->getJoinOperator().strictness == JoinStrictness::RightAny)
            return;

        auto * coordinated_child = node->children[static_cast<size_t>(coordinated_side)];
        if (!typeid_cast<const ParallelReplicasSplitStep *>(coordinated_child->step.get()))
            return;

        const auto broadcast_side = coordinated_side == JoinSide::Left ? JoinSide::Right : JoinSide::Left;
        auto *& broadcast_child = node->children[static_cast<size_t>(broadcast_side)];

        /// A broadcast side that reads a `Memory`, temporary or `Log` table, which cannot be serialized, runs here into a
        /// temporary table, as for a `GLOBAL JOIN`. The table goes to the replicas with the query, which lets the join run on
        /// the replicas. Only the right side, from which the join builds its hash table: the left side streams through the join.
        /// The build of a runtime filter on top of the side stays in the plan, so that every replica builds the filter from the
        /// table.
        QueryPlan::Node ** side = &broadcast_child;
        while (typeid_cast<const BuildRuntimeFilterStep *>((*side)->step.get()) && (*side)->children.size() == 1)
            side = &(*side)->children.front();
        if (const auto * offending = findNonSerializableStep(*side); offending && broadcast_side == JoinSide::Right
            && sideCanRunIntoTemporaryTable(*side) && !usesSetNotBuiltYet(*side)
            && node->step->isSerializable() && !findNonSerializableStep(coordinated_child, isSplitMarker))
        {
            /// Running the side consumes its nodes.
            const auto offending_step_name = offending->step->getName();
            if (auto * read_of_table = runIntoTemporaryTable(*side, coordinated_child))
            {
                LOG_DEBUG(
                    getLogger("ApplyParallelReplicas"),
                    "The broadcast side of the join with step '{}' is sent to the replicas as a temporary table",
                    offending_step_name);
                *side = read_of_table;
            }
        }

        /// Do not lift a split into a fragment with a non-serializable step. Not lifting keeps the split
        /// below the join, so the coordinated read is still distributed - only the join stays local.
        if (!subtreeIsShippable(node))
            return;

        /// Only the broadcast side needs this: everything under a split marker was already validated when
        /// the marker was planted, or by a nested lift.
        if (subtreeHasUnshippableRead(broadcast_child))
            return;

        /// A set that cannot be shipped would make the whole fragment local, see `ConvertToDistributedVisitor`, so the join
        /// stays local and the coordinated read is distributed.
        if (fragmentHasUnshippableSubquerySet(broadcast_child, optimization_settings.network_transfer_limits))
            return;

        auto & join_node = nodes.emplace_back();
        join_node.step = std::move(node->step);
        join_node.children = node->children;
        join_node.children[static_cast<size_t>(coordinated_side)] = coordinated_child->children.front();

        node->step = std::make_unique<ParallelReplicasSplitStep>(join_node.step->getOutputHeader());
        node->children = {&join_node};
    }

    /// A split marker passes `BuildRuntimeFilterStep` on the build side of a join so that it can be lifted
    /// above the join next. If the join stays local, the filter has to be built on the initiator from the
    /// whole build side: inside the fragment, every replica builds a filter from its own share of the rows,
    /// and the initiator would prune the probe side with a partial filter. Move the split back below the
    /// lowest `BuildRuntimeFilterStep` it has passed.
    static void moveBuildRuntimeFiltersAboveSplit(QueryPlan::Node * split_node)
    {
        size_t steps_to_move = 0;
        size_t depth = 0;
        for (const auto * node = split_node->children.front();; node = node->children.front())
        {
            ++depth;
            const auto * step = node->step.get();
            if (typeid_cast<const BuildRuntimeFilterStep *>(step))
                steps_to_move = depth;
            else if (!typeid_cast<const ExpressionStep *>(step) && !typeid_cast<const FilterStep *>(step)
                     && !typeid_cast<const ArrayJoinStep *>(step))
                break;
        }

        auto * node = split_node;
        for (size_t i = 0; i < steps_to_move; ++i)
        {
            auto * child = node->children.front();
            std::swap(node->step, child->step);
            child->step->updateInputHeader(child->children.front()->step->getOutputHeader());
            node = child;
        }
    }

    void visitBottomUpImpl(QueryPlan::Node * current_node, QueryPlan::Node * parent_node)
    {
        liftSplitsAboveUnion(current_node);
        liftSplitAboveJoin(current_node);

        /// The split was not lifted above this join, so the join stays local.
        if (typeid_cast<const JoinStepLogical *>(current_node->step.get()))
            for (auto * child : current_node->children)
                if (typeid_cast<const ParallelReplicasSplitStep *>(child->step.get()))
                    moveBuildRuntimeFiltersAboveSplit(child);

        if (!parent_node)
            return;

        auto * original_split_step = typeid_cast<ParallelReplicasSplitStep *>(current_node->step.get());
        if (!original_split_step)
            return;

        auto * original_split_node = current_node;
        const auto * parent_step = parent_node->step.get();

        /// BuildRuntimeFilterStep sits above the join's build side, which for a RIGHT join is the coordinated
        /// side, so the split step has to pass it too. The step becomes part of the plan fragment, where it
        /// does nothing: a deserialized step cannot publish its filter, so every replica builds its own.
        /// If the split is not lifted above the join after all, it moves back below the step, see
        /// `moveBuildRuntimeFiltersAboveSplit`. `ArrayJoinStep` works row by row like an expression, so an aggregation
        /// above `ARRAY JOIN` runs on the replicas too.
        if (typeid_cast<const ExpressionStep *>(parent_step) || typeid_cast<const FilterStep *>(parent_step)
            || typeid_cast<const BuildRuntimeFilterStep *>(parent_step) || typeid_cast<const ArrayJoinStep *>(parent_step))
        {
            /// Move the split step above the expression/filter step and update its header to match
            /// the new child, since the split step just passes data through.
            std::swap(current_node->step, parent_node->step);
            parent_node->step->updateInputHeader(current_node->step->getOutputHeader());
            return;
        }

        /// The step that builds the sets of a subquery goes to the fragment, so that the split goes on to the aggregation, the
        /// join or the sort above the subquery. The local replica builds the sets in its copy of the fragment, and every remote
        /// replica builds its own from the plans that the fragment carries, see `QueryPlan::serializeSets`. A fragment with a set
        /// that cannot be shipped stays local, see `ConvertToDistributedVisitor`, so the split is not lifted then.
        if (typeid_cast<const DelayedCreatingSetsStep *>(parent_step)
            && !fragmentHasUnshippableSubquerySet(current_node->children.front(), optimization_settings.network_transfer_limits))
        {
            std::swap(current_node->step, parent_node->step);
            parent_node->step->updateInputHeader(current_node->step->getOutputHeader());
            return;
        }

        /// Run preliminary DISTINCT on replicas; the final DISTINCT stays on the initiator.
        const auto * distinct_step = typeid_cast<const DistinctStep *>(parent_step);
        if (distinct_step && distinct_step->isPreliminary())
        {
            std::swap(current_node->step, parent_node->step);
            parent_node->step->updateInputHeader(current_node->step->getOutputHeader());

            /// The limit hint only makes the preliminary DISTINCT stop reading its streams once each has enough distinct rows.
            /// The last chunk still passes through whole, so the hint does not bound what a replica sends. A final DISTINCT and
            /// a LIMIT, added below, limit the number of rows sent to the initiator: the final DISTINCT deduplicates the rows of
            /// all streams, and the LIMIT cuts them to the hint.
            if (const UInt64 limit_hint = distinct_step->getLimitHint())
            {
                const auto & header = current_node->step->getOutputHeader();

                auto & final_distinct_node = nodes.emplace_back();
                final_distinct_node.step = std::make_unique<DistinctStep>(
                    header, distinct_step->getSettings(), limit_hint, distinct_step->getColumnNames(), /*pre_distinct_=*/ false);
                final_distinct_node.step->setStepDescription("local DISTINCT");
                final_distinct_node.children = {current_node};

                auto & local_limit_node = nodes.emplace_back();
                local_limit_node.step = std::make_unique<LimitStep>(header, limit_hint, 0);
                local_limit_node.step->setStepDescription("local LIMIT");
                local_limit_node.children = {&final_distinct_node};

                parent_node->children = {&local_limit_node};
            }
            return;
        }

        const auto * aggregating_step = typeid_cast<const AggregatingStep *>(parent_step);
        if (aggregating_step)
        {
            /// Params will be used by merge step
            Aggregator::Params aggregator_params = aggregating_step->getParams();
            GroupingSetsParamsList grouping_sets_params = aggregating_step->getGroupingSetsParamsList();

            const bool should_produce_results_in_order_of_bucket_number = aggregating_step->shouldProduceResultsInBucketOrder();
            const bool memory_bound_merging_of_aggregation_results_enabled = aggregating_step->usingMemoryBoundMerging();
            const bool original_step_was_final
                = aggregating_step->getFinal(); /// Save whether the original AggregatingStep was final or partial

            /// Merging the results of the replicas is the same as merging the results of the shards of a
            /// `Distributed` table, so it obeys the same setting. Note that this is not only about the memory:
            /// the ordinary merging transform returns the two-level buckets in an arbitrary order, which the
            /// node above cannot merge memory efficiently.
            /// Grouping sets are not supported by the memory efficient merging, see `MergingAggregatedStep`.
            const bool memory_efficient_aggregation = optimization_settings.distributed_aggregation_memory_efficient
                && grouping_sets_params.empty() && !aggregating_step->getOutputHeader()->has("__grouping_set");

            /// The memory-efficient merge consumes each input as a stream of buckets in ascending
            /// order, so the partial aggregation must produce its result in bucket order.
            auto & partial_aggregation_node = nodes.emplace_back();
            partial_aggregation_node.step = aggregating_step->clone();
            auto * partial_aggregation_step = typeid_cast<AggregatingStep *>(partial_aggregation_node.step.get());
            partial_aggregation_step->setFinal(false);
            /// The remote replicas get the step without the kept-keys cutoff (see `AggregatingStep::serializeSettings`), but
            /// the local replica runs this copy as is: with the cutoff it would drop its rows of the keys it did not keep,
            /// which the merge could still return.
            partial_aggregation_step->disableKeptKeysCutoff();
            /// Keep the bucket order when the original step already promised it to its consumer. Memory-bound merging
            /// needs it too: `enableMemoryBoundMerging` merges in order only when this partial aggregation will use it,
            /// the same condition as for query-based parallel replicas (`aggregation_should_produce_results_in_order_of_bucket_number`).
            partial_aggregation_step->setProduceResultsInBucketOrder(
                should_produce_results_in_order_of_bucket_number || memory_efficient_aggregation
                || memory_bound_merging_of_aggregation_results_enabled);
            partial_aggregation_node.step->setStepDescription("partial");
            partial_aggregation_node.children = {original_split_node->children.front()};

            /// The heap the aggregation would get under `ORDER BY ... LIMIT`, before the fragment is serialized, so that the
            /// replicas run it too.
            if (auto * limit_node = stack.size() >= 3 ? limitAbove(stack.size() - 3) : nullptr)
                applyOrderedGroupByTopKToSplit(limit_node, parent_node, *partial_aggregation_step, nodes, extra_settings);

            /// Add gather
            auto & new_split_node = nodes.emplace_back();
            new_split_node.step = std::make_unique<ParallelReplicasSplitStep>(partial_aggregation_node.step->getOutputHeader());
            new_split_node.children = {&partial_aggregation_node};

            /// Replace original aggregation step with MergingAggregated step
            aggregator_params.only_merge = true; /// Merge partial aggregation results
            QueryPlanStepPtr final_aggregation_step = std::make_unique<MergingAggregatedStep>(
                new_split_node.step->getOutputHeader(),
                aggregator_params,
                grouping_sets_params,
                /* final */ original_step_was_final,
                memory_efficient_aggregation,
                aggregating_step->getTemporaryDataMergeThreads(),
                should_produce_results_in_order_of_bucket_number,
                aggregating_step->getMaxBlockSize(),
                aggregating_step->getMaxBlockSizeForAggregationInOrder(),
                memory_bound_merging_of_aggregation_results_enabled);

            final_aggregation_step->setStepDescription("merge");
            parent_node->step = std::move(final_aggregation_step);
            parent_node->children = {&new_split_node};
            return;
        }

        /// Ship the sort with the fragment and merge the already sorted streams on the initiator
        const auto * sorting_step = typeid_cast<const SortingStep *>(parent_step);
        if (sorting_step && sortingCanBeShipped(*sorting_step) && subtreeIsShippable(parent_node))
        {
            const auto sort_description = sorting_step->getSortDescription();
            const UInt64 limit = sorting_step->getLimit();
            const bool read_till_end = mustReadTillEnd();

            /// Per-replica sort. Still a full sort here: read-in-order runs later, separately on each side.
            auto & partial_sorting_node = nodes.emplace_back();
            partial_sorting_node.step = sorting_step->clone();
            partial_sorting_node.step->setStepDescription("partial");
            partial_sorting_node.children = {original_split_node->children.front()};

            QueryPlan::Node * fragment_root = &partial_sorting_node;

            /// The top-N is restated as a step: the sort's own limit is not applied to an in-order read with one stream.
            /// The offset is deliberately not shipped: it applies once, globally, above the merge. As a shard limit, it
            /// lets `rows_before_limit_at_least` count the rows of the local replica, all of them with `exact_rows_before_limit`.
            if (limit)
            {
                auto & limit_node = nodes.emplace_back();
                auto limit_step = std::make_unique<LimitStep>(partial_sorting_node.step->getOutputHeader(), limit, 0, read_till_end);
                limit_step->markAsShardLimit();
                limit_node.step = std::move(limit_step);
                limit_node.step->setStepDescription("local top-N");
                limit_node.children = {&partial_sorting_node};
                fragment_root = &limit_node;
            }

            auto & new_split_node = nodes.emplace_back();
            new_split_node.step = std::make_unique<ParallelReplicasSplitStep>(fragment_root->step->getOutputHeader());
            new_split_node.children = {fragment_root};

            /// Each replica returns one sorted stream, so the initiator only has to merge them.
            auto merging_sorted_step = std::make_unique<SortingStep>(
                new_split_node.step->getOutputHeader(), sort_description, sorting_step->getSettings(), limit, read_till_end);
            merging_sorted_step->setStepDescription("merge sorted streams from replicas");
            parent_node->step = std::move(merging_sorted_step);
            parent_node->children = {&new_split_node};
            return;
        }

        /// A `LIMIT` without `ORDER BY` can take any rows, so a `LimitStep` of `limit + offset` rows is added to the
        /// plan fragment: each replica stops after that many rows. The query's `LIMIT` stays on the initiator and
        /// applies the offset and the final limit. With `exact_rows_before_limit`, the `Limit` in the plan fragment reads
        /// all rows but returns only `limit + offset` of them, and `markAsShardLimit` makes `rows_before_limit_at_least`
        /// count all the rows it read.
        const auto * limit_step = typeid_cast<const LimitStep *>(parent_step);
        if (limit_step && !limit_step->withTies())
        {
            const auto local_limit = limit_step->getLimitWithOffset();
            if (!local_limit || *local_limit == 0)
                return;

            const bool read_till_end = limit_step->alwaysReadTillEnd();
            auto * fragment_child = original_split_node->children.front();
            auto & local_limit_node = nodes.emplace_back();
            auto local_limit_step = std::make_unique<LimitStep>(fragment_child->step->getOutputHeader(), *local_limit, 0, read_till_end);
            local_limit_step->markAsShardLimit();
            local_limit_node.step = std::move(local_limit_step);
            local_limit_node.step->setStepDescription("local LIMIT");
            local_limit_node.children = {fragment_child};
            original_split_node->children = {&local_limit_node};
            return;
        }
    }

private:
    /// The `Limit` of `GROUP BY ... ORDER BY ... LIMIT`: the node of the frame `index`, or of one of the two frames above it,
    /// with the sort and the expression in between.
    [[nodiscard]] QueryPlan::Node * limitAbove(size_t index) const
    {
        for (size_t i = 0; i < 3 && i <= index; ++i)
            if (auto * node = stack[index - i].node; typeid_cast<const LimitStep *>(node->step.get()))
                return node;
        return nullptr;
    }

    /// True if any ancestor LIMIT must read till the end (`exact_rows_before_limit`).
    [[nodiscard]] bool mustReadTillEnd() const
    {
        for (const auto & frame : stack)
            if (const auto * limit = typeid_cast<const LimitStep *>(frame.node->step.get()))
                if (limit->alwaysReadTillEnd())
                    return true;
        return false;
    }

    /// The sort is cloned into the fragment and serialized, so it must be serializable - which for a
    /// `SortingStep` means a plain full sort. That holds for an ordinary ORDER BY here, because this pass runs
    /// before `optimizeReadInOrder` and `applyOrder` convert sorts to `FinishSorting`. A sort feeding a full
    /// sorting merge join is excluded separately: its output is consumed by a join on the initiator rather
    /// than merged, so replacing it with a merge of per-replica sorts would change what the join sees.
    ///
    /// A partitioned sort is a window pre-sort, and it is serializable, but its contract is one stream per
    /// PARTITION BY group rather than one sorted stream: it scatters by the partition keys and skips the final
    /// merge, so `WindowStep` above it runs one `WindowTransform` per stream. The `MergingSorted` step put on
    /// the initiator cannot express that, so shipping such a sort collapses both the sort and the window to a
    /// single stream. Keeping the split below it loses nothing - read-in-order does not apply to a partitioned
    /// sort unless `query_plan_reuse_storage_ordering_for_window_functions` is enabled - and matches classic
    /// parallel replicas, which computes windows on the initiator. See
    /// https://github.com/ClickHouse/ClickHouse/issues/115174
    static bool sortingCanBeShipped(const SortingStep & sorting_step)
    {
        return sorting_step.isSerializable() && !sorting_step.isSortingForMergeJoin() && !sorting_step.hasPartitions();
    }
};

class ConvertToDistributedVisitor : public QueryPlanVisitor<ConvertToDistributedVisitor>
{
    QueryPlan & query_plan;
    QueryPlan::Nodes & nodes;

public:
    ConvertToDistributedVisitor(QueryPlan & query_plan_, QueryPlan::Nodes & nodes_)
        : QueryPlanVisitor<ConvertToDistributedVisitor>(query_plan_.getRootNode())
        , query_plan(query_plan_)
        , nodes(nodes_)
    {
    }

    bool visitTopDownImpl(QueryPlan::Node *, QueryPlan::Node *)
    {
        return true;
    }

    void visitBottomUpImpl(QueryPlan::Node * current_node, QueryPlan::Node *)
    {
        auto * split_step = typeid_cast<ParallelReplicasSplitStep *>(current_node->step.get());
        if (!split_step)
            return;

        // build plan fragment
        auto [plan_fragment, context] = buildPlanFragment(current_node);
        /// No read of the fragment can use parallel replicas anymore, e.g. after a read of a system table disabled them. The
        /// split is left as a pass-through, and the subtree runs here.
        if (!context)
            return;

        /// The fragment is serialized and shipped to the replicas. An `IN` set is shipped as its values if it is already
        /// built with them, and otherwise as its subquery plan, so a referenced set with neither makes the whole
        /// fragment unserializable. Then the fragment is dropped: leaving the split marker unconverted makes it a
        /// pass-through, so the original plan runs single-node.
        const auto & settings = context->getSettingsRef();
        const SizeLimits transfer_limits(
            settings[Setting::max_rows_to_transfer], settings[Setting::max_bytes_to_transfer], OverflowMode::BREAK);
        if (fragmentHasUnshippableSubquerySet(plan_fragment->getRootNode(), transfer_limits))
            return;

        /// The local replica executes the original subtree, which holds the steps that build the sets of the subqueries in it.
        const auto make_local_plan_fragment = [&]
        {
            auto local_plan_fragment
                = std::make_unique<QueryPlan>(QueryPlan::extractSubplan(current_node->children.front(), nodes, query_plan));
            moveCreatingSetsAboveFragment(*local_plan_fragment);
            prepareFragment(*local_plan_fragment);
            /// The local replica reads a broadcast side sent as a temporary table from the table itself, see `runIntoTemporaryTable`.
            if (subtreeHasStep(
                    local_plan_fragment->getRootNode(),
                    [](const IQueryPlanStep & step) { return typeid_cast<const ReadFromTableStep *>(&step) != nullptr; }))
                local_plan_fragment->resolveStorages(context);
            return local_plan_fragment;
        };

        auto parallel_replicas_plan = ClusterProxy::createParallelReplicasPlan(std::move(plan_fragment), context, make_local_plan_fragment);
        if (!parallel_replicas_plan)
            return;

        query_plan.replaceNodeWithPlan(current_node, std::move(*parallel_replicas_plan));
    }

private:
    /// A replica builds the sets in one step above the whole fragment, see `QueryPlan::makeSets`. The local plan needs them at the same
    /// place: an optimization that does not go through the step would otherwise give the coordinated read another filter than on the replicas.
    static void moveCreatingSetsAboveFragment(QueryPlan & fragment)
    {
        PreparedSets::Subqueries sets;
        SizeLimits limits;
        PreparedSetsCachePtr cache;
        const auto take_sets = [&](DelayedCreatingSetsStep & delayed)
        {
            limits = delayed.getNetworkTransferLimits();
            cache = delayed.getPreparedSetsCache();
            auto step_sets = delayed.detachSets();
            std::move(step_sets.begin(), step_sets.end(), std::back_inserter(sets));
        };

        VectorWithMemoryTracking<QueryPlan::Node *> stack{fragment.getRootNode()};
        while (!stack.empty())
        {
            auto * node = stack.back();
            stack.pop_back();
            for (auto & child : node->children)
            {
                while (auto * delayed = typeid_cast<DelayedCreatingSetsStep *>(child->step.get()))
                {
                    take_sets(*delayed);
                    child = child->children.front();
                }
                stack.push_back(child);
            }
        }

        if (!sets.empty())
            fragment.addStep(std::make_unique<DelayedCreatingSetsStep>(fragment.getCurrentHeader(), std::move(sets), limits, cache));
    }

    std::pair<QueryPlanPtr, ContextPtr> buildPlanFragment(QueryPlan::Node * split_node)
    {
        /// The split marker is a unary pass-through; the fragment to distribute is the subtree below
        /// it. Clone it structurally: `QueryPlan::addStep` can only replay a linear chain and would
        /// throw on a branching fragment (e.g. a view expanding to UNION ALL, or a JOIN). The fragment is only serialized, so the
        /// copy leaves out the steps that build the sets of subqueries: every replica builds them from the plans that the
        /// fragment carries, see `QueryPlan::serializeSets`.
        auto plan_fragment = std::make_unique<QueryPlan>(QueryPlan::cloneSubtreeForShipping(split_node->children.front(), query_plan));
        auto context = prepareFragment(*plan_fragment);
        return {std::move(plan_fragment), context};
    }

    /// Returns the context of the coordinated reads.
    static ContextPtr prepareFragment(QueryPlan & plan_fragment)
    {
        /// A fragment's result travels back from the replicas as a Block, whose row count is the size of
        /// its first column, so a fragment with no output columns cannot report how many rows it produced.
        /// Keep one materialized column so that count is always representable.
        if (plan_fragment.getCurrentHeader()->columns() == 0)
        {
            auto adding_dummy = ActionsDAG::makeAddingConstantColumnActions(
                String(fragment_dummy_result_name), make_intrusive<DataTypeUInt8>(), Field(0));
            auto dummy_step = std::make_unique<ExpressionStep>(plan_fragment.getCurrentHeader(), std::move(adding_dummy));
            dummy_step->setStepDescription("Materialize dummy column of a distributed plan fragment");
            plan_fragment.addStep(std::move(dummy_step));
        }

        ContextPtr context;
        /// Mark only the coordinated reads (collectReadsToDistribute follows a join's coordinated side) so they
        /// are deserialized in parallel-reading mode; the other side stays unmarked and is broadcast.
        for (const auto & read : collectReadsToDistribute(plan_fragment.getRootNode()))
        {
            auto * read_step = typeid_cast<ReadFromMergeTree *>(read.node->step.get());
            read_step->enableParallelReadingFromReplicasForSerialization();
            context = read_step->getContext();
        }

        return context;
    }
};


/// Plan-wide collector of the MergeTree reads to distribute. Unlike findReadingSteps (the
/// view-expansion helper), this descends into every UnionStep -- including one at the plan root (a
/// top-level UNION ALL) -- so all of its branches ship as a single fragment. For a JOIN it follows the
/// single parallelized side. A union whose branches read the same table more than once is rejected (its
/// reads are left local): the parallel-replicas coordinator drives every read of a shipped fragment and
/// cannot distinguish duplicate announcements for one table, so such a union must not become a single
/// distributed fragment (mirrors StorageView::getUnderlyingMergeTreeStorageForParallelReplicas).
static VectorWithMemoryTracking<ReadToDistribute> collectReadsToDistribute(QueryPlan::Node * node, bool consider_merges)
{
    if (!node)
        return {};

    if (auto * read = typeid_cast<ReadFromMergeTree *>(node->step.get()))
    {
        if (!mergeTreeReadCanBeCoordinated(*read))
            return {};
        return {{node, read->getMergeTreeData().getStorageID()}};
    }

    /// A `Merge` read is still opaque at this point, so answer for the union it would be expanded into: the
    /// reads of its underlying tables, all attributed to this node. That makes the verdict below - including
    /// the duplicate check of an enclosing union - the same one the expanded plan would get, so the plan is
    /// rewritten only when the rewrite is of use.
    if (consider_merges)
    {
        if (auto * merge = typeid_cast<ReadFromMerge *>(node->step.get()))
        {
            if (!merge->getContext()->getSettingsRef()[Setting::parallel_replicas_allow_merge_tables])
                return {};

            /// The reads of the underlying tables do not exist yet, so ask the context of the `Merge` read itself.
            if (!ClusterProxy::canUseParallelReplicasOnInitiator(merge->getContext()))
                return {};

            const auto & storage_ids = merge->getExpandableReads(mergeTreeReadCanBeShipped);

            VectorWithMemoryTracking<ReadToDistribute> reads;
            reads.reserve(storage_ids.size());
            for (const auto & storage_id : storage_ids)
                reads.push_back({node, storage_id});
            return reads;
        }
    }

    if (typeid_cast<UnionStep *>(node->step.get()))
    {
        VectorWithMemoryTracking<ReadToDistribute> reads;
        for (auto * child : node->children)
        {
            auto child_reads = collectReadsToDistribute(child, consider_merges);
            reads.insert(reads.end(), child_reads.begin(), child_reads.end());
        }

        UnorderedSetWithMemoryTracking<StorageID, StorageID::DatabaseAndTableNameHash, StorageID::DatabaseAndTableNameEqual> seen;
        for (const auto & read : reads)
            if (!seen.insert(read.storage_id).second)
                return {};

        return reads;
    }

    if (node->children.empty())
        return {};

    if (typeid_cast<const JoinStepLogical *>(node->step.get()))
    {
        /// Distribute only the join kinds where splitting one side across replicas and concatenating the
        /// per-replica results yields the correct join (see coordinatedJoinSide): INNER (ALL) and
        /// LEFT coordinate the left side, RIGHT coordinates the right side. FULL/CROSS/COMMA/PASTE are kept local.
        /// Whether the join itself can ship is decided later, by liftSplitAboveJoin: this runs before any
        /// split marker exists, and rejecting the join here would leave the coordinated read unmarked, so
        /// nothing at all would be distributed.
        const auto coordinated_side = coordinatedJoinSide(node);
        if (coordinated_side == JoinSide::None)
            return {};

        return collectReadsToDistribute(node->children.at(static_cast<size_t>(coordinated_side)), consider_merges);
    }

    /// Non-join single-input step (Expression/Filter/Sorting/...): follow the only input.
    return collectReadsToDistribute(node->children.at(0), consider_merges);
}

/// FINAL is incompatible with parallel-replica reading (the FINAL merge path requires the read not to be
/// in parallel-reading mode). Classic parallel replicas disables PR for the whole query when FINAL is
/// present; do the same here, so a plan with any FINAL MergeTree read is executed locally.
static bool planHasFinalMergeTreeRead(const QueryPlan::Node * node)
{
    if (!node)
        return false;
    if (const auto * read = typeid_cast<const ReadFromMergeTree *>(node->step.get()); read && read->isQueryWithFinal())
        return true;
    for (const auto * child : node->children)
        if (planHasFinalMergeTreeRead(child))
            return true;
    return false;
}

/// A `Merge` table is opaque to the collectors above: `ReadFromMerge` unites the pipelines of its
/// per-table subplans instead of their plans, so the underlying `MergeTree` reads do not exist yet while
/// the plan is transformed. Expand every eligible `ReadFromMerge` into a plan-level union of those reads
/// first, so that the rest of the pass treats a `Merge` exactly like a `UNION ALL` over its underlying
/// tables. Ineligible ones (a child which is not a plain `MergeTree` read, a `FINAL` read, nothing to read)
/// are left as they are and read by a single replica. Call it only once the plan is known to distribute
/// something - see the caller.
static void expandMergeReadsForParallelReplicas(QueryPlan & query_plan)
{
    auto * root = query_plan.getRootNode();
    if (!root)
        return;

    /// Collect first: the expansion replaces the step of a visited node.
    VectorWithMemoryTracking<QueryPlan::Node *> merge_nodes;
    Stack stack;
    traverseQueryPlan(
        stack,
        *root,
        [&](QueryPlan::Node & node)
        {
            const auto * merge = typeid_cast<const ReadFromMerge *>(node.step.get());
            if (merge && merge->getContext()->getSettingsRef()[Setting::parallel_replicas_allow_merge_tables])
                merge_nodes.push_back(&node);
        });

    for (auto * node : merge_nodes)
    {
        auto & merge = typeid_cast<ReadFromMerge &>(*node->step);
        if (!merge.getExpandableReads(mergeTreeReadCanBeShipped).empty())
            query_plan.replaceNodeWithPlan(node, merge.expandForParallelReplicas());
    }
}

/// Insertion phase: put a ParallelReplicasSplitStep directly above every eligible MergeTree read.
/// Raising the markers up the plan (through expressions, aggregation and unions) and rewriting them
/// into a distributed read is done by the phases below. The planner now builds only a plain local plan.
static void insertParallelReplicasSplit(QueryPlan & query_plan, QueryPlan::Nodes & nodes)
{
    auto * root = query_plan.getRootNode();
    if (!root)
        return;

    /// TODO: distribute the non-FINAL reads and keep only the FINAL ones local.
    /// Union with a mix of local and distributed branches currently is not supported,
    /// it can produce wrong results
    if (planHasFinalMergeTreeRead(root))
        return;

    /// Ask first whether anything would be distributed once the `Merge` reads are expanded into unions of
    /// the reads of their underlying tables. The answer is not a property of one read: a `FULL`/`CROSS` join
    /// yields nothing, and a union is rejected outright when two of its branches read the same table - which
    /// the expansion itself can cause, by turning a `Merge` into a union of the very tables a sibling branch
    /// reads. Deciding up front is what keeps a query which is not distributed on the plan it would have
    /// without the feature, instead of on a union nothing distributes.
    if (collectReadsToDistribute(root, /*consider_merges=*/ true).empty())
        return;

    /// Now the same union and aggregation splitting as for a plain `MergeTree` table applies to a `Merge`.
    /// Every eligible one is expanded, including a `Merge` on the broadcast side of a join, which has no read
    /// of its own to distribute but is shipped inside the fragment and read in full by every replica.
    expandMergeReadsForParallelReplicas(query_plan);

    UnorderedSetWithMemoryTracking<const QueryPlan::Node *> eligible;
    for (const auto & read : collectReadsToDistribute(root))
        eligible.insert(read.node);
    if (eligible.empty())
        return;

    /// The split step is created directly above the read. When converting the split marker into a
    /// distributed fragment, the fragment's execution context is taken from the ReadFromMergeTree step.
    auto make_split_above = [&](QueryPlan::Node * read_node) -> QueryPlan::Node *
    {
        auto & split_node = nodes.emplace_back();
        split_node.step = std::make_unique<ParallelReplicasSplitStep>(read_node->step->getOutputHeader());
        split_node.children = {read_node};
        return &split_node;
    };

    if (eligible.contains(root))
    {
        query_plan.replaceRootNode(make_split_above(root));
        return;
    }

    /// Collect (parent, child index) of every eligible read first, then wrap — avoids mutating the tree
    /// while traversing it.
    VectorWithMemoryTracking<std::pair<QueryPlan::Node *, size_t>> to_wrap;
    Stack stack;
    traverseQueryPlan(
        stack,
        *root,
        [&](QueryPlan::Node & node)
        {
            for (size_t i = 0; i < node.children.size(); ++i)
                if (eligible.contains(node.children[i]))
                    to_wrap.emplace_back(&node, i);
        });

    for (auto & [parent, i] : to_wrap)
        parent->children[i] = make_split_above(parent->children[i]);
}

void applyParallelReplicas(
    QueryPlan & query_plan, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings &, const Optimization::ExtraSettings &);

/// A split that is not converted, e.g. because of a set that cannot be shipped, leaves its subtree to run here. A broadcast
/// side sent as a temporary table is then read from the table here, see `runIntoTemporaryTable`.
static void resolveLocalReadsOfTemporaryTables(QueryPlan & query_plan, const MapWithMemoryTracking<String, ContextPtr> & temporary_tables)
{
    VectorWithMemoryTracking<QueryPlan::Node *> reads;
    VectorWithMemoryTracking<QueryPlan::Node *> stack{query_plan.getRootNode()};
    while (!stack.empty())
    {
        auto * node = stack.back();
        stack.pop_back();
        if (const auto * read = typeid_cast<const ReadFromTableStep *>(node->step.get()); read && temporary_tables.contains(read->getTable()))
            reads.push_back(node);
        for (auto * child : node->children)
            stack.push_back(child);
    }

    for (auto * node : reads)
    {
        QueryPlan read_plan;
        read_plan.addStep(node->step->clone());
        read_plan.resolveStorages(temporary_tables.at(typeid_cast<const ReadFromTableStep &>(*node->step).getTable()));
        query_plan.replaceNodeWithPlan(node, std::move(read_plan));
    }
}

void applyParallelReplicas(
    QueryPlan & query_plan,
    QueryPlan::Nodes & nodes,
    const QueryPlanOptimizationSettings & settings,
    const Optimization::ExtraSettings & extra_settings)
{
    if (!settings.enable_parallel_replicas)
        return;

    insertParallelReplicasSplit(query_plan, nodes);

    ApplyParallelReplicasVisitor visitor(query_plan, nodes, settings, extra_settings);
    visitor.visit();

    ConvertToDistributedVisitor(query_plan, nodes).visit();

    if (!visitor.getTemporaryTables().empty())
        resolveLocalReadsOfTemporaryTables(query_plan, visitor.getTemporaryTables());
}

}

}
