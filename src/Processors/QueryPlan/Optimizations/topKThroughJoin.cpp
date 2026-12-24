#include <Core/Joins.h>
#include <Core/SortDescription.h>
#include <DataTypes/IDataType.h>
#include <Functions/FunctionTopKFilter.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/FullSortingMergeJoin.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/JoinOperator.h>
#include <Interpreters/TableJoin.h>
#include <Processors/QueryPlan/BuildRuntimeFilterStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/RelationStatisticsEstimator.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/Optimizations/optimizeReadInOrder.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/TopKThresholdTracker.h>
#include <Interpreters/Context.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageMerge.h>
#include <Common/typeid_cast.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <Common/VectorWithMemoryTracking.h>

namespace DB::QueryPlanOptimizations
{

namespace
{
/// Extract `(kind, strictness)` from either JoinStep (physical) or JoinStepLogical
/// (analyzer's logical plan, which is what we typically see in the first pass).
struct JoinSemantics
{
    JoinKind kind;
    JoinStrictness strictness;
};

std::optional<JoinSemantics> getJoinSemanticsFromStep(IQueryPlanStep * step)
{
    if (auto * physical = typeid_cast<JoinStep *>(step))
    {
        if (auto join_ptr = physical->getJoin())
        {
            const auto & table_join = join_ptr->getTableJoin();
            return JoinSemantics{table_join.kind(), table_join.strictness()};
        }
        return {};
    }
    if (auto * logical = typeid_cast<JoinStepLogical *>(step))
    {
        /// a stateful join key would see other rows above a moved sort
        if (isSensitiveToEvaluationCount(logical->getActionsDAG()))
            return {};
        const auto & op = logical->getJoinOperator();
        /// a filter after the join drops rows of the preserved side
        if (!op.residual_filter.empty())
            return {};
        return JoinSemantics{op.kind, op.strictness};
    }
    return {};
}

/// sort columns whose ties are equal values, only these can prove a prefix unique
NameSet getExactSortColumns(const SortDescription & description, const Block & header)
{
    NameSet columns;
    for (const auto & column : description)
        if (!column.collator && !comparisonCanMergeDistinctValues(*header.getByName(column.column_name).type))
            columns.insert(column.column_name);
    return columns;
}

struct PreservedInput
{
    QueryPlan::Node * join_node;
    size_t idx;
    JoinSemantics semantics;
};

/// the join below node that keeps every row of one side, description is cut to the leading sort columns of that side
std::optional<PreservedInput> findPreservedInput(QueryPlan::Node * node, SortDescription & description, size_t & depth)
{
    /// an `arrayJoin` above the join changes the row count of the preserved side, so its top-n is not the result's (#82279)
    const auto * peeled = node;
    if (!peelPassThroughExpressions(node, description))
        return {};
    for (; peeled != node; peeled = peeled->children.front())
        ++depth;
    ++depth;

    auto semantics = getJoinSemanticsFromStep(node->step.get());
    if (!semantics || node->children.size() != 2)
        return {};

    size_t idx = 0;
    if (semantics->kind == JoinKind::Left)
        idx = 0;
    else if (semantics->kind == JoinKind::Right)
        idx = 1;
    else
        return {};

    /// `SEMI` and `ANTI` strictnesses do not preserve the "every row from the preserved
    /// side produces at least one output row" invariant the soundness sketch relies on:
    /// `LEFT SEMI` drops unmatched preserved-side rows, `LEFT ANTI` drops matched ones
    /// (mirrored for `RIGHT`). Truncating the preserved input to its top-n by sort key
    /// could discard rows that survive the join while keeping rows that get filtered out,
    /// changing the final top-n result.
    if (semantics->strictness == JoinStrictness::Semi || semantics->strictness == JoinStrictness::Anti)
        return {};

    /// the old any join keeps one right row per key, so it drops right rows
    if (semantics->strictness == JoinStrictness::RightAny && idx == 1)
        return {};

    const auto & preserved_input_header = node->step->getInputHeaders().at(idx);
    const auto & other_input_header = node->step->getInputHeaders().at(1 - idx);
    const auto & join_output_header = node->step->getOutputHeader();

    /// a column of both inputs is ambiguous, the analyzer would have renamed one
    const auto prefix_end = std::ranges::find_if(description, [&](const auto & sort_col)
    {
        const auto * preserved_column = preserved_input_header->findByName(sort_col.column_name);
        if (!preserved_column || other_input_header->has(sort_col.column_name))
            return true;
        /// `USING` outputs its key cast to the supertype of both sides under the input's name, and the input does not sort like
        /// the cast: `Enum8` sorts by value code, `String` by bytes.
        const auto * output_column = join_output_header->findByName(sort_col.column_name);
        return !output_column || !output_column->type->equals(*preserved_column->type);
    });
    description.erase(prefix_end, description.end());
    if (description.empty())
        return {};

    return PreservedInput{node, idx, *semantics};
}

/// Return `true` when the eventual physical join could have `hasDelayedBlocks()` that the
/// second pass cannot eliminate, in which case `optimizeReadInOrder`'s second-pass traversal
/// will not propagate read-in-order through the join (see `findReadingStep` in
/// `optimizeReadInOrder.cpp`). Used to gate the deferral: if such delayed blocks are possible
/// the deferral would silently disable both `topKThroughJoin` and the second-pass through-join
/// pass.
///
/// For a physical `JoinStep`, a join that `canPreserveLeftBlockOrder` loses its delayed blocks
/// when the second pass pins it with `keepLeftPipelineInOrder` (`SpillingHashJoin` then spills
/// through `MergeJoin` instead of `GraceHashJoin`), so only joins without that ability count.
/// For `JoinStepLogical` the algorithm is picked later from `JoinSettings::join_algorithms`,
/// so we conservatively assume delayed blocks are possible when the configured settings
/// allow `JoinAlgorithm::GRACE_HASH` / `JoinAlgorithm::AUTO` (`JoinSwitcher`), or when
/// automatic spilling is configured via `max_bytes_*_before_external_join` (which can
/// wrap the chosen hash join in `SpillingHashJoin`). Whether the eventual `SpillingHashJoin`
/// can be pinned depends on physical-level details (one disjunct, no mixed `ON` condition,
/// the in-memory join's own order guarantee), so the logical branch stays fail-closed:
/// `topKThroughJoin` then injects its own `Sort + Limit` instead of deferring.
bool joinMayHaveDelayedBlocks(const IQueryPlanStep & step)
{
    if (const auto * physical = typeid_cast<const JoinStep *>(&step))
    {
        const auto & join_ptr = physical->getJoin();
        return !join_ptr || (join_ptr->hasDelayedBlocks() && !join_ptr->canPreserveLeftBlockOrder());
    }
    if (const auto * logical = typeid_cast<const JoinStepLogical *>(&step))
    {
        const auto & js = logical->getJoinSettings();
        if (js.max_bytes_before_external_join > 0 || js.max_bytes_ratio_before_external_join > 0.0)
            return true;
        return std::ranges::any_of(js.join_algorithms, [](JoinAlgorithm a)
        {
            return a == JoinAlgorithm::GRACE_HASH || a == JoinAlgorithm::AUTO;
        });
    }
    /// Unknown step kind - be conservative.
    return true;
}

/// Return `true` when deferring to `optimizeReadInOrder`'s second-pass through-join
/// traversal would fail because the eventual physical join breaks the read-in-order
/// chain on the preserved side. Two distinct failure modes are covered:
///
///  1. The join can neither emit left rows in their original stream order
///     (`preservesLeftBlockOrder`) nor be pinned to do so on request
///     (`canPreserveLeftBlockOrder`; the second pass pins with `keepLeftPipelineInOrder`).
///     `findReadingStep` rejects such joins directly.
///  2. The join's physicalization inserts a `Sort ... before JOIN` on the preserved input
///     (`FullSortingMergeJoin`, `full_sorting_merge`; see
///     `addSortingForMergeJoin` in `JoinStepLogical.cpp`). `findReadingStep` only
///     descends through `Expression`/`Filter`/`ArrayJoin`/preliminary `Distinct`/
///     `CreatingSets` steps, so it stops at that `SortingStep` and never installs
///     `requestReadingInOrder`.
///
/// In both modes deferring would silently disable BOTH `topKThroughJoin` and the second
/// pass, so we must NOT defer and instead let `topKThroughJoin` inject its own
/// `Sort + Limit`.
///
/// For a physical `JoinStep` we read `canPreserveLeftBlockOrder()` directly and also flag
/// `FullSortingMergeJoin` explicitly (mode 2). For
/// `JoinStepLogical` the algorithm is chosen later from `JoinSettings::join_algorithms`,
/// so we conservatively flag any configured `PARTIAL_MERGE` / `PREFER_PARTIAL_MERGE` /
/// `FULL_SORTING_MERGE` / `PARALLEL_FULL_SORTING_MERGE` (the parallel variant
/// physicalizes to the same `FullSortingMergeJoin` with the same pre-JOIN sort).
/// A physical `PartialMergeJoin` can be pinned to the order-preserving probe for
/// INNER/LEFT ANY/ALL joins, but whether the pin applies depends on physical-level
/// details, so the logical branch stays fail-closed.
/// `GRACE_HASH` / `AUTO` are already covered by `joinMayHaveDelayedBlocks`.
///
/// The `JoinStepLogical` check is by *list membership*, so listing a merge join as a
/// lower-priority fallback (e.g. `join_algorithm = 'hash,parallel_full_sorting_merge'`)
/// already disables the deferral even though the selected join is plain `hash`: the
/// query then gets `topKThroughJoin`'s own `Sort + Limit` instead of preserved-side
/// read-in-order. This is a plan-shape pessimization, not a wrong result, and it is
/// exactly the pre-existing behavior of `join_algorithm = 'hash,full_sorting_merge'` -
/// adding the new algorithm to the list introduces no divergence from it. Pinned by
/// `04651_parallel_full_sorting_merge_join_fallback_top_k`; the analogous strict-key
/// fallback side effect is pinned by
/// `04602_parallel_full_sorting_merge_join_fallback_strict_keys`.
bool joinDefeatsReadInOrderThroughJoin(const IQueryPlanStep & step)
{
    if (const auto * physical = typeid_cast<const JoinStep *>(&step))
    {
        const auto & join_ptr = physical->getJoin();
        if (!join_ptr || !(join_ptr->preservesLeftBlockOrder() || join_ptr->canPreserveLeftBlockOrder()))
            return true;
        return typeid_cast<const FullSortingMergeJoin *>(join_ptr.get()) != nullptr;
    }
    if (const auto * logical = typeid_cast<const JoinStepLogical *>(&step))
    {
        if (logical->getPlannedAlgorithm() == JoinAlgorithm::FULL_SORTING_MERGE)
            return true;
        return std::ranges::any_of(logical->getJoinSettings().join_algorithms, [](JoinAlgorithm a)
        {
            return a == JoinAlgorithm::PARTIAL_MERGE
                || a == JoinAlgorithm::PREFER_PARTIAL_MERGE
                || a == JoinAlgorithm::FULL_SORTING_MERGE
                || a == JoinAlgorithm::PARALLEL_FULL_SORTING_MERGE;
        });
    }
    /// Unknown step kind - be conservative.
    return true;
}

}

/// Push `Limit + Sort` down through a Join when the sort key only references
/// columns from the side preserved by the join (left of LEFT JOIN, right of RIGHT JOIN).
///
/// Soundness sketch
/// ----------------
/// Consider `Limit(n) <- Sort(K) <- Join(L, R)` where `K` only references columns from `L`
/// and the join is `LEFT` (so every L row produces at least one output row).
/// Output rows have K values exclusively drawn from L. The top-n rows by K of the join
/// output are therefore drawn from the rows of L that have the n largest (or smallest)
/// K values - that is, the top-n rows of L by K. Pre-sorting L by K and limiting to n
/// before the join restricts the set of L rows we expand without changing the final
/// top-n result. The outer Sort+Limit is preserved because LEFT JOIN may multiply
/// each L row into several output rows.
///
/// Mirror reasoning applies to RIGHT JOIN with K from R.
///
/// We do not apply this optimization to INNER joins: an L row with no R match produces
/// zero output rows, so limiting L to its top-n by K may cause every L survivor to drop
/// out, leaving fewer than n output rows even when the query has more.
///
/// `SEMI` and `ANTI` strictnesses on `LEFT`/`RIGHT` are also rejected: they break the
/// "every preserved-side row produces at least one output row" invariant by filtering
/// the preserved side based on match/non-match against the other side, so truncating
/// to top-n by K may drop rows that actually survive the join.
///
/// a leading part of K, or a limit with ties, needs that part to be unique at the input, also below a chain of such joins
///
/// a limit that reads till the end (with totals, exact_rows_before_limit) is skipped, it needs every row
///
/// Pattern matched: `LimitStep -> SortingStep -> [ExpressionStep] -> JoinStep`.
/// The optional ExpressionStep is allowed only when every sort key column passes
/// through it unchanged. We verify pass-through at the ActionsDAG level: the output
/// node for the sort column must be either an INPUT or a chain of ALIASes ending at
/// an INPUT. Header-name presence alone is too weak - an output named like an input
/// could still be a computed expression (e.g. `SELECT l.k + r.b AS k ORDER BY k`),
/// and pushing the sort below the join using the input column would change results.
size_t tryTopKThroughJoin(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings)
{
    auto * limit_step = typeid_cast<LimitStep *>(parent_node->step.get());
    if (!limit_step)
        return 0;

    /// Skip when `always_read_till_end` is set (e.g. `WITH TOTALS`, `exact_rows_before_limit`).
    /// Truncating the preserved input would make the upstream operator see fewer JOIN rows
    /// than it should, breaking `rows_before_limit_at_least` and totals semantics.
    if (limit_step->alwaysReadTillEnd())
        return 0;

    if (parent_node->children.size() != 1)
        return 0;

    auto * sort_node = parent_node->children.front();
    auto * sort_step = typeid_cast<SortingStep *>(sort_node->step.get());
    if (!sort_step)
        return 0;

    /// Only Full sort is meaningful here. PartialSorting/MergingSorted indicate
    /// the input was already sorted, in which case there is nothing to push down.
    if (sort_step->getType() != SortingStep::Type::Full)
        return 0;

    if (sort_node->children.size() != 1)
        return 0;

    /// the ties must be those of the whole sort key
    if (limit_step->withTies() && limit_step->getTiesDescription() != sort_step->getSortDescription())
        return 0;

    SortDescription description = sort_step->getSortDescription();
    const size_t sort_key_size = description.size();
    /// the outer limit and sort
    size_t depth = 2;
    bool requires_unique_prefix = false;
    auto input = findPreservedInput(sort_node->children.front(), description, depth);
    while (input)
    {
        /// a cut inside a tie of the prefix may drop a row the result needs
        requires_unique_prefix = limit_step->withTies() || description.size() < sort_key_size;
        auto * preserved = input->join_node->children.at(input->idx);
        if (!requires_unique_prefix
            || isUniqueByColumns(*preserved, getExactSortColumns(description, *input->join_node->step->getInputHeaders().at(input->idx))))
            break;

        /// a join below that keeps every row may have an input where the prefix is unique
        input = findPreservedInput(preserved, description, depth);
    }
    if (!input)
        return 0;

    QueryPlan::Node * join_node = input->join_node;
    const size_t preserved_idx = input->idx;
    const JoinKind join_kind = input->semantics.kind;
    const JoinStrictness join_strictness = input->semantics.strictness;
    const auto & preserved_input_header = join_node->step->getInputHeaders().at(preserved_idx);

    /// `n` is the maximum number of L rows we need to consider on the preserved side.
    /// Any output row we keep after the outer LIMIT has its sort-key value drawn from
    /// one of the top-(limit+offset) L rows.
    const size_t n = limit_step->getLimitForSorting();
    if (n == 0)
        return 0;

    /// Reuse the cap that already gates `tryOptimizeTopK`. If the user disabled
    /// large-N TopK optimization there, do not work around it here.
    if (settings.max_limit_for_top_k_optimization && n > settings.max_limit_for_top_k_optimization)
        return 0;

    QueryPlan::Node * preserved_input_node = join_node->children.at(preserved_idx);

    /// Avoid re-applying: if the immediate child is already a LimitStep with a
    /// limit no larger than `n`, the optimization has already fired (or there is a
    /// user-supplied LIMIT we should not weaken).
    if (auto * existing_limit = typeid_cast<LimitStep *>(preserved_input_node->step.get()))
    {
        if (existing_limit->getLimit() <= n && existing_limit->getOffset() == 0)
            return 0;
    }

    /// Do not push `Sort + Limit` below the join when the preserved input is read with
    /// parallel replicas. Each replica reads a coordinated subset of rows; per-replica
    /// `Limit n` after a per-replica sort would emit each replica's local top-n instead
    /// of the global top-n. Furthermore, the inserted `Sort` would let `optimizeReadInOrder`
    /// (which has no through-join guard once the join is no longer between sort and read)
    /// turn the preserved-side scan into `WithOrder` mode, conflicting with the existing
    /// `read_in_order_through_join` skip for parallel replicas and causing coordination
    /// mode mismatch ("Replica decided to read in Default mode, not in WithOrder").
    if (const auto * reading = findMergeTreeRead(preserved_input_node))
    {
        if (reading->isParallelReadingFromReplicas())
            return 0;
    }

    /// Defer to `optimizeReadInOrder` (second-pass) when the preserved input can stream
    /// rows in the requested sort order from MergeTree's primary key. That path scans
    /// only the rows the LIMIT will keep, without materializing a sort - strictly better
    /// than what we would do here. This mirrors the soundness sketch in the file header
    /// without the cost of an explicit Sort + Limit on top of the storage step.
    ///
    /// The second pass only traverses INNER/LEFT joins via the left child with ANY/ALL
    /// strictness (see `optimizeReadInOrder`); for `RIGHT` joins or non-ANY/ALL strictness
    /// it would not pick the read-in-order through the join, so deferring would silently
    /// disable both optimizations. Likewise, both `read_in_order` and
    /// `read_in_order_through_join` must be enabled for the second pass to apply at all.
    ///
    /// We also require `join_swap_table` to be explicitly `false`. The kind and strictness
    /// we see now are from the logical (or not-yet-optimized physical) join; `optimizeJoinLegacy`
    /// runs later and can swap `LEFT` to `RIGHT` (via `TableJoin::swapSides`) when the swap is
    /// allowed by setting and the left side is smaller. After the swap, `optimizeReadInOrder`
    /// rejects the join (`isInnerOrLeft(JoinKind::Right)` is false), so deferring would silently
    /// disable both optimizations. Only when the user (or test harness) has pinned the setting
    /// off is the join side stable enough to commit to the deferral.
    ///
    /// We additionally require that the eventual physical join cannot have delayed blocks
    /// (`Grace`/`SpillingHashJoin`, legacy `JoinSwitcher`). `optimizeReadInOrder`'s join
    /// traversal also rejects those (`!join->hasDelayedBlocks()` in `findReadingStep`), so
    /// deferring when a delayed-block algorithm is possible would silently disable both
    /// optimizations whenever the planner picks one - which is the steady state today,
    /// because `max_bytes_ratio_before_external_join` defaults to `0.5` and wraps every
    /// hash join in `SpillingHashJoin`.
    ///
    /// Finally, the eventual physical join must keep the read-in-order chain intact on the
    /// preserved side. Two merge-join algorithms break it: `partial_merge` builds a
    /// `PartialMergeJoin` that re-sorts left blocks (`preservesLeftBlockOrder() == false`,
    /// rejected directly by `findReadingStep`), and `full_sorting_merge` builds a
    /// `FullSortingMergeJoin` whose physicalization inserts a `Sort ... before JOIN` on the
    /// preserved input (`addSortingForMergeJoin`), which `findReadingStep` will not descend
    /// through. In either case deferring would silently disable both optimizations.
    const bool second_pass_can_apply
        = !requires_unique_prefix
        && settings.read_in_order
        && settings.read_in_order_through_join
        && settings.join_swap_table.has_value() && !settings.join_swap_table.value()
        && join_kind == JoinKind::Left
        && (join_strictness == JoinStrictness::All || join_strictness == JoinStrictness::Any)
        && !joinMayHaveDelayedBlocks(*join_node->step)
        && !joinDefeatsReadInOrderThroughJoin(*join_node->step);
    if (second_pass_can_apply)
    {
        /// Probe full read-in-order applicability (direction, nulls direction,
        /// collator, key-expression mapping) rather than just matching column names.
        /// A name-only match defers even when `optimizeReadInOrder` cannot actually
        /// satisfy the `SortingStep` (e.g. `ORDER BY ... COLLATE`), which would
        /// silently disable both optimizations.
        ///
        /// A matching input order is not enough: pass 2's `requestReadingInOrder` also
        /// rejects a reverse direction when the read cannot be performed in that direction
        /// (with `FINAL`, only some engines can). If we deferred in that case, the second pass
        /// would reject the read and both optimizations would silently disable. The direction
        /// is the one computed for the storage's sorting key: a descending sorting key read by an
        /// ascending sort description is a reverse read, and by a descending one a direct read.
        SortingStep probe_sort_step(
            preserved_input_node->step->getOutputHeader(),
            description,
            n,
            sort_step->getSettings());

        /// Look for the read the same way pass 2 does: it descends only through some steps (expressions,
        /// filters, preliminary `DISTINCT`, ...), so a read below any other step, e.g. a final `DISTINCT`
        /// of a subquery, is not reached by it, and deferring there would silently disable both optimizations.
        ///
        /// Looking for the read and probing a `Merge` read create its child plans, while the filters are applied to
        /// the read only in the second pass: children created now would read the tables that a filter on `_table`
        /// excludes, because they are created only once. So drop the child plans this probe creates; they are created
        /// again when they are needed. The probe asks a superset of the tables the second pass sees, so its verdict
        /// stays conservative.
        VectorWithMemoryTracking<ReadFromMerge *> merges_without_child_plans;
        {
            VectorWithMemoryTracking<QueryPlan::Node *> stack{preserved_input_node};
            while (!stack.empty())
            {
                auto * current = stack.back();
                stack.pop_back();
                if (auto * merge = typeid_cast<ReadFromMerge *>(current->step.get()); merge && !merge->hasChildPlans())
                    merges_without_child_plans.push_back(merge);
                stack.insert(stack.end(), current->children.begin(), current->children.end());
            }
        }
        SCOPE_EXIT(
            for (auto * merge : merges_without_child_plans)
                merge->resetChildPlans();
        );

        QueryPlan::Node * reading_node = findReadingStepForReadInOrder(*preserved_input_node, settings.read_in_order_through_join);
        IQueryPlanStep * reading_step = reading_node ? reading_node->step.get() : nullptr;

        if (const auto * reading = typeid_cast<const ReadFromMergeTree *>(reading_step))
        {
            const auto order_info = getInputOrderIfReadInOrderIsUseful(
                probe_sort_step,
                reading->getStorageMetadata()->getSortingKey(),
                *preserved_input_node);

            const bool reverse_read_blocks_pass2
                = order_info && order_info->direction != 1 && !reading->canReadInReverseOrder();

            if (order_info && !reverse_read_blocks_pass2)
                return 0;
        }
        else if (auto * merge = typeid_cast<ReadFromMerge *>(reading_step))
        {
            /// A `Merge` table is read through its own step and pass 2 asks every child table
            /// (`ReadFromMerge::requestReadingInOrder`), so the probe asks them all the same way.
            /// The plan-based parallel replicas may expand the `Merge` read into its tables later
            /// (`applyParallelReplicas` runs right before pass 2), after which pass 2 does not see this
            /// step any more, so keep the explicit `Sort + Limit` then. The read is never expanded when
            /// `getExpandableReads` rejects it (a `FINAL` read, `parallel_replicas_allow_merge_tables = 0`,
            /// a child which is not a plain `MergeTree` read, or a read `mergeTreeReadCanBeShipped` refuses,
            /// such as a non-replicated table with `parallel_replicas_for_non_replicated_merge_tree = 0`),
            /// and the classic parallel replicas read every child without them, so pass 2 still sees this
            /// step in those cases. A read which passes these checks may still stay unexpanded because of
            /// the rest of the plan; the explicit `Sort + Limit` is then kept, which is correct, only slower.
            if (!settings.enable_parallel_replicas || !merge->mayBeExpandedForParallelReplicas(mergeTreeReadCanBeShipped))
            {
                const auto order_info = getInputOrderIfReadInOrderIsUseful(
                    probe_sort_step,
                    *merge,
                    *preserved_input_node);

                const bool read_blocks_pass2 = order_info && !merge->canReadInOrder(*order_info);

                if (order_info && !read_blocks_pass2)
                    return 0;
            }
        }
    }

    /// Build `Limit(n) <- Sort(K, limit=n)` and graft it on top of the preserved input.
    auto new_sort_step = std::make_unique<SortingStep>(
        preserved_input_header,
        description,
        n,
        sort_step->getSettings());

    auto & new_sort_node = nodes.emplace_back();
    new_sort_node.children.push_back(preserved_input_node);
    new_sort_node.step = std::move(new_sort_step);

    auto new_limit_step = std::make_unique<LimitStep>(
        new_sort_node.step->getOutputHeader(),
        n,
        /*offset_=*/ 0);

    auto & new_limit_node = nodes.emplace_back();
    new_limit_node.children.push_back(&new_sort_node);
    new_limit_node.step = std::move(new_limit_step);

    join_node->children[preserved_idx] = &new_limit_node;

    /// Re-run optimizations down to the inserted Limit so it can
    /// be picked up by tryOptimizeTopK / tryPushDownLimit etc.
    return depth + 1;
}

void tryFilterTopKBelowJoin(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings)
{
    const auto * limit_step = typeid_cast<const LimitStep *>(node.step.get());
    if (!limit_step || limit_step->alwaysReadTillEnd() || node.children.size() != 1 || settings.enable_parallel_replicas)
        return;

    const size_t n = limit_step->getLimitForSorting();
    if (n == 0 || (settings.max_limit_for_top_k_optimization && n > settings.max_limit_for_top_k_optimization))
        return;

    auto * sort_node = node.children.front();
    const auto * sort_step = typeid_cast<const SortingStep *>(sort_node->step.get());
    if (!sort_step || sort_step->getType() != SortingStep::Type::Full || sort_node->children.size() != 1)
        return;

    SortDescription description = sort_step->getSortDescription();
    if (limit_step->withTies() && limit_step->getTiesDescription() != description)
        return;

    /// a whole key is the case of the first pass, the hash table side is the right one
    const size_t sort_key_size = description.size();
    size_t depth = 0;
    const auto input = findPreservedInput(sort_node->children.front(), description, depth);
    if (!input || description.size() == sort_key_size || input->idx != 1)
        return;

    auto * build_node = input->join_node->children[1];
    if (!typeid_cast<const BuildRuntimeFilterStep *>(build_node->step.get()) || build_node->children.size() != 1)
        return;

    auto & filter_input = build_node->children.front();
    const auto & header = filter_input->step->getOutputHeader();
    const auto & key = description.front();
    const auto * column = header->findByName(key.column_name);
    if (!column || key.collator || !(isNativeInteger(column->type) || isString(column->type)))
        return;

    /// the first pass cuts an input where the prefix is unique
    if (isUniqueByColumns(*filter_input, getExactSortColumns(description, *header)))
        return;

    /// a constant key filters nothing
    const auto stats = estimateReadRowsCount(*filter_input, {.analyze_reads = false});
    if (const auto it = stats.column_stats.find(key.column_name); it != stats.column_stats.end())
        if (const auto range = it->second.valueRange(ValueRangeGuarantee::Superset); range && range->min == range->max)
            return;

    /// rows equal to the threshold stay, the columns of the other side order them
    ActionsDAG dag(header->getNamesAndTypesList());
    auto resolver = createTopKFilterBelowJoinResolver(createTopKThresholdTracker(key, *column->type), n);
    const auto * filter_column = &dag.addFunction(resolver, {&dag.findInOutputs(key.column_name)}, {});
    if (header->has(filter_column->result_name))
        return;
    dag.getOutputs().push_back(filter_column);

    auto & filter_node = nodes.emplace_back();
    filter_node.children.push_back(filter_input);
    filter_node.step = std::make_unique<FilterStep>(header, std::move(dag), filter_column->result_name, true);
    filter_node.step->setStepDescription("Top-K filter before JOIN");
    filter_input = &filter_node;
}

}
