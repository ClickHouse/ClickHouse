#pragma once
#include <Core/Joins.h>
#include <Core/SortDescription.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <array>
#include <expected>
#include <unordered_map>

class SipHash;

namespace DB
{

class AggregatingStep;
class JoinStepLogical;
class QueryFoldedConstantsCache;
class ReadFromMergeTree;
struct JoinRuntimeFilterPlaces;
struct MergeTreeSettings;

struct StorageInMemoryMetadata;
using StorageMetadataPtr = std::shared_ptr<const StorageInMemoryMetadata>;

class FutureSetFromSubquery;
using FutureSetFromSubqueryPtr = std::shared_ptr<FutureSetFromSubquery>;

namespace QueryPlanOptimizations
{

/// Main functions which optimize QueryPlan tree.
/// First pass (ideally) apply local idempotent operations on top of Plan.
void optimizeTreeFirstPass(
    const QueryPlanOptimizationSettings & optimization_settings,
    QueryPlan::Node & root,
    QueryPlan::Nodes & nodes,
    const QueryPlan & query_plan);
/// Second pass is used to apply read-in-order and attach a predicate to PK.
void optimizeTreeSecondPass(const QueryPlanOptimizationSettings & optimization_settings, QueryPlan::Node & root, QueryPlan::Nodes & nodes, QueryPlan & query_plan);
/// Third pass is used to apply filters such as key conditions and skip indexes to the storages that support them.
/// After that it add CreateSetsStep for the subqueries that has not be used in the filters.
void addStepsToBuildSets(const QueryPlanOptimizationSettings & optimization_settings, QueryPlan & plan, QueryPlan::Node & root, QueryPlan::Nodes & nodes);

/// Optimization (first pass) is a function applied to QueryPlan::Node.
/// It can read and update subtree of specified node.
/// It return the number of updated layers of subtree if some change happened.
/// It must guarantee that the structure of tree is correct.
///
/// New nodes should be added to QueryPlan::Nodes list.
/// It is not needed to remove old nodes from the list.
struct Optimization
{
    struct ExtraSettings
    {
        size_t max_step_description_length{};

        /// Vector-search-related settings
        size_t max_limit_for_vector_search_queries{};
        bool vector_search_with_rescoring{};
        VectorSearchFilterStrategy vector_search_filter_strategy{};

        /// Other settings
        FutureSetSettings set_settings;
        SizeLimits network_transfer_limits;
        bool optimize_prewhere{};
        bool remove_unused_columns{};

        bool use_skip_indexes_for_top_k{};
        bool use_top_k_dynamic_filtering{};
        bool use_top_k_dynamic_filtering_for_variable_length_types{};
        bool use_top_k_dynamic_filtering_for_single_string_sort_column{};
        size_t max_limit_for_top_k_optimization{};
        bool use_skip_indexes_on_data_read{};
        bool read_in_order{};
        bool read_in_order_through_join{};

        /// Mirrors `QueryPlanOptimizationSettings::join_swap_table`. `std::nullopt` means
        /// "auto" (swap decided by `optimizeJoinLogical` from per-side row estimations);
        /// `true`/`false` are explicit. `topKThroughJoin` consults it because deferring to
        /// the second-pass read-in-order would silently disable both optimizations if the
        /// join is swapped from `LEFT` to `RIGHT` after we returned.
        std::optional<bool> join_swap_table;

        bool enable_group_by_top_k_optimization{};
        UInt64 top_k_optimization_observation_rows{};
        bool top_k_optimization_shared_boundary{};
        /// The heap refuses it, and `MergingAggregatedStep` does not carry it.
        UInt64 max_rows_to_group_by{};
        bool enable_group_by_top_k_dynamic_filtering{};
        bool use_query_condition_cache_for_top_k{};
        bool is_explain{};

        size_t max_block_size{};

        /// The plan being optimized. Standalone plans extracted by optimizations inherit its execution
        /// limits and its resource holder (table locks, storage holders, interpreter contexts), because
        /// they may be executed after the outer plan has been consumed into a pipeline.
        const QueryPlan * source_plan = nullptr;

        /// Mirrors `QueryPlanOptimizationSettings::push_down_volume_reducing_functions`.
        /// `tryExecuteFunctionsAfterSorting` consults it to avoid pinging volume-reducing
        /// functions back above a `SortingStep` that `tryPushDownVolumeReducingFunction`
        /// pushed below it.
        bool push_down_volume_reducing_functions = false;
        /// Top-K optimizations rely on a runtime `TopKThresholdTracker` shared between
        /// `SortingStep` and `ReadFromMergeTree`, and the dynamic-filtering path adds
        /// an internal `__topKFilter` function that is not registered in `FunctionFactory`.
        /// Neither can survive serialization to remote workers, so we suppress the
        /// optimization when the plan is going to be distributed or serialized.
        bool make_distributed_plan = false;
        bool serialize_query_plan = false;
        /// Plan-based parallel replicas also ships plan fragments to the replicas, so the same
        /// optimizations have to be suppressed as for the two settings above.
        bool enable_parallel_replicas = false;
        /// When short-circuit is off, a FilterStep still masks a throwing atom by splitting the AND into
        /// sequential filters. fuseFilterIntoArrayJoin can't reproduce that, so it won't fuse a multi-atom
        /// AND in this mode.
        bool short_circuit_function_evaluation_disabled = false;
        bool lower_array_join_function = false;
        bool enable_lazy_columns_replication = false;
        bool filter_push_down_below_limit_by = true;
    };

    using Function = size_t (*)(QueryPlan::Node *, QueryPlan::Nodes &, const ExtraSettings &);
    const Function apply = nullptr;
    const char * name = "";
    const bool QueryPlanOptimizationSettings::* const is_enabled{};
};

/// Move ARRAY JOIN up if possible
size_t tryLiftUpArrayJoin(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings &);

/// Lower an `arrayJoin` function inside an Expression/Filter into a real ArrayJoinStep.
size_t tryLowerArrayJoinFunction(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings &);

/// Plans each `arrayJoin` function in Expression/Filter steps as a real ArrayJoinStep. Runs also without plan optimizations.
void lowerArrayJoinFunctions(QueryPlan::Node & root, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings);

/// Move LimitStep down if possible
size_t tryPushDownLimit(QueryPlan::Node * parent_node, QueryPlan::Nodes &, const Optimization::ExtraSettings &);

/// Pushes `ORDER BY` on an aggregate with `LIMIT` into the merge and conversion of each bucket.
/// Additional sort keys require every group tied at the cutoff to reach the final sort.
size_t tryPushBucketTopKIntoAggregation(QueryPlan::Node * parent_node, QueryPlan::Nodes &, const Optimization::ExtraSettings & settings);

/// Split FilterStep into chain `ExpressionStep -> FilterStep`, where FilterStep contains minimal number of nodes.
size_t trySplitFilter(QueryPlan::Node * node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings &);

/// Replace chain `ExpressionStep -> ExpressionStep` to single ExpressionStep
/// Replace chain `FilterStep -> ExpressionStep` to single FilterStep
size_t tryMergeExpressions(QueryPlan::Node * parent_node, QueryPlan::Nodes &, const Optimization::ExtraSettings &);

/// replace a dropped always-true filter with an expression
size_t tryReplaceAlwaysTrueFilter(QueryPlan::Node * node, QueryPlan::Nodes &, const Optimization::ExtraSettings &);

/// Replace chain `FilterStep -> FilterStep` to single FilterStep
/// Note: this breaks short-circuit logic, so it is disabled for now.
size_t tryMergeFilters(QueryPlan::Node * parent_node, QueryPlan::Nodes &, const Optimization::ExtraSettings &);

/// Remove a redundant call from nested calls of an idempotent function or an involution: `lower(lower(x))` -> `lower(x)`,
/// `reverse(reverse(x))` -> `x`.
size_t trySimplifyNestedFunctions(QueryPlan::Node * node, QueryPlan::Nodes &, const Optimization::ExtraSettings &);

/// Move FilterStep down if possible.
/// May split FilterStep and push down only part of it.
size_t tryPushDownFilter(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings &);

/// Moves the filter of `parent_node` below the filter of its child and keeps them as two steps. `tryMergeFilters` makes one
/// step of them.
size_t tryPushFilterBelowFilter(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes);

/// Fuse a FilterStep directly above an ArrayJoinStep: element-only conjuncts become the ArrayJoinStep's
/// element filter, applied before expansion so filtered elements are never expanded or replicated.
size_t tryFuseFilterIntoArrayJoin(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings &);
/// Move volume-reducing functions down if possible.
size_t tryPushDownVolumeReducingFunction(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings &);

/// Volume-reducing function nodes (`length`, `lengthUTF8`, `empty`, `notEmpty`) of `actions`,
/// grouped by their argument node and restricted to arguments that nothing else in the DAG needs.
/// For such an argument, computing the functions *replaces* the wide column instead of adding to
/// it, which is what `tryPushDownVolumeReducingFunction` requires to be worth doing.
/// `tryExecuteFunctionsAfterSorting` uses the same set to avoid lifting those functions back above
/// a `SortingStep` they have been pushed below.
UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, ActionsDAG::NodeRawConstPtrs>
collectVolumeReducingFunctionsReplacingTheirArgument(const ActionsDAG & actions);

/// Volume-reducing function nodes of `actions` (and their aliases among the outputs) that must stay
/// in the lower part when the DAG is split in two by `trySplitFilter` or
/// `tryExecuteFunctionsAfterSorting`. Lifting such a function would make its wide argument cross
/// the step again, undoing `tryPushDownVolumeReducingFunction` and re-triggering it, so the three
/// optimizations would move the same nodes in opposite directions forever. This is a wider set than
/// `collectVolumeReducingFunctionsReplacingTheirArgument`: after `tryMergeExpressions` merges the
/// pushed step into its neighbor, the argument may be a computed column or have other readers
/// (a `Filter` condition), yet the function still has to stay below. Functions whose argument is
/// surfaced by the DAG anyway are not collected — the wide column crosses the step regardless, so
/// lifting them loses nothing. `low_part_roots` are the nodes a caller keeps below its barrier anyway
/// (a `FilterStep` predicate, the sort columns of a `SortingStep`), so their reads of an argument do not
/// make it cross the barrier. `is_filter` adds the conditions under which `tryPushDownVolumeReducingFunction`
/// moves a function below a `FilterStep`.
UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> collectVolumeReducingFunctionsToKeepBelow(
    const ActionsDAG & actions, const ActionsDAG::NodeRawConstPtrs & low_part_roots, bool is_filter);

/// Convert OUTER JOIN to INNER JOIN if filter after JOIN always filters default values
size_t tryConvertOuterJoinToInnerJoin(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings &);

/// Short-circuit a JOIN whose ON condition folds to a constant false: replace each input side that
/// cannot contribute a row (both sides for INNER/CROSS/SEMI, the non-preserved side for LEFT/RIGHT)
/// with an empty source, so the non-contributing side is not read. The JoinStep is kept in place so
/// join validation still runs.
size_t tryShortCircuitConstantFalseJoin(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings &);

/// Replace a LEFT or RIGHT JOIN by the side it preserves if nothing of the other side is read and the join outputs
/// every preserved row exactly once: an ANY join, or a join whose other side is unique by the join keys.
size_t tryRemoveUnusedJoin(QueryPlan::Node * node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings &);

/// Convert ANY JOIN to SEMI or ANTI JOIN if filter after JOIN always evaluates to false for not-matched or matched rows
size_t tryConvertAnyJoinToSemiOrAntiJoin(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings &);

/// Merge filter into JOIN step and convert CROSS JOIN to INNER.
size_t tryMergeFilterIntoJoinCondition(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings &);

/// Move ExpressionStep after SortingStep if possible.
/// May split ExpressionStep and lift up only a part of it.
size_t tryExecuteFunctionsAfterSorting(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings &);

/// Remove redundant sorting
void tryRemoveRedundantSorting(QueryPlan::Node * root);

/// True if the result of the aggregation can depend on the order of its input rows.
bool aggregationDependsOnInputOrder(const AggregatingStep & aggregating);

/// Remove redundant distinct steps
size_t tryRemoveRedundantDistinct(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings &);

/// Whether the rows that node returns are distinct by these columns of its output.
bool areRowsDistinctBy(const QueryPlan::Node & node, const Names & columns);

/// Replace uniq and its variants with count when the rows of the aggregation are distinct by the arguments.
size_t tryConvertUniqToCount(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings &);

/// Extract limit and reference vector for vector similarity index
size_t tryUseVectorSearchWithVectorIndexFirstPass(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings &);

/// Convert join to subquery with IN if output columns tied to only one table
size_t tryConvertJoinToIn(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings &);

/// Put some steps under union, so that plan optimization could be applied to union parts separately.
/// For example, the plan can be rewritten like:
///                      - Something -                    - Expression - Something -
/// - Expression - Union - Something -     =>     - Union - Expression - Something -
///                      - Something -                    - Expression - Something -
size_t tryLiftUpUnion(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings &);

/// Removes unused columns from the query plan. Unused columns can appear after other optimizations, such as filter
/// push down over JOINs. If a column is only used for filtering after a JOIN, and the filter is pushed down into
/// the JOIN condition, then the column may become unused in the plan.
/// One walk over the plan: going down, each step that supports it (canRemoveUnusedColumns) is asked what it does
/// not need of its children once its parent does not need some of its columns; coming back up, it removes those,
/// its children already pruned. A column a child keeps beyond what it was asked for is consumed by the step above
/// it. A step that does not support it needs everything of its children. `root` keeps all its outputs.
enum class RemoveUnusedColumnsMode : uint8_t
{
    /// Walks the whole subtree.
    Global,
    /// Walks down only while a step leaves something of a child unneeded, and not at all if `root` cannot prune.
    /// For a local optimization: it finds the columns that a change of `root` left unread.
    Local,
};

/// Returns the number of layers below `root` that changed, counting `root` as the first, or 0 when nothing did.
size_t removeUnusedColumns(QueryPlan::Node & root, RemoveUnusedColumnsMode mode);

/// reads t.a instead of t when the plan only uses t.a of a subquery's t, returns true if the plan changed
bool removeUnusedSubcolumns(QueryPlan::Node & root);

/// The local mode as a local optimization. Not in `getOptimizations`: it runs only after the global mode, which
/// finds the unused columns of the whole plan at once.
size_t tryRemoveUnusedColumns(QueryPlan::Node * node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings &);

/// Build BloomFilter from right side of JOIN and add condition that looks up into this BloomFilter to the left side of the JOIN.
/// This condition can potentially be pushed down all the way to the storage and filter unmatched rows very early.
bool tryAddJoinRuntimeFilter(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings);

Optimization::ExtraSettings makeExtraSettings(const QueryPlanOptimizationSettings & optimization_settings, const QueryPlan & query_plan);

/// Adds runtime filters to the joins of the plan and moves them down to their places. The other steps keep their places.
/// Removes the joins of this plan from `places`.
void addJoinRuntimeFilters(
    const QueryPlanOptimizationSettings & optimization_settings,
    QueryPlan::Node & root,
    QueryPlan::Nodes & nodes,
    const QueryPlan & query_plan,
    JoinRuntimeFilterPlaces & places);

/// For an equi-join, copy filter conjuncts from one side onto the other via equi-key substitution
/// so that index pruning (MergeTree primary key) on the other side picks them up
size_t tryPropagatePredicateAcrossEquiJoin(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings);

/// Optimize ORDER BY ... LIMIT n query by using skip index or Prewhere threshold filtering
size_t tryOptimizeTopK(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings);

/// Push LIMIT into GROUP BY via bounded heap when GROUP BY matches or is a prefix of ORDER BY keys
size_t tryOptimizeGroupByTopK(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings);

/// On a parallel replicas follower, the heap of `distributed_group_by_top_k` on the partial aggregation.
void applyGroupByTopKOfInitiator(
    QueryPlan::Node & root, QueryPlan::Nodes & nodes, size_t limit, const Optimization::ExtraSettings & settings);

/// When plan-based parallel replicas split the aggregation of `GROUP BY ... ORDER BY ... LIMIT n` below `limit_node`, gives
/// the partial aggregation the heap `tryOptimizeGroupByTopK` would give the whole one, so that the shipped fragment runs it.
void applyOrderedGroupByTopKToSplit(
    QueryPlan::Node * limit_node,
    QueryPlan::Node * aggregating_node,
    AggregatingStep & partial_aggregating_step,
    QueryPlan::Nodes & nodes,
    const Optimization::ExtraSettings & settings);

/// Let an aggregation's output conversion skip the keys of the groups a HAVING count() bound above it rejects
size_t tryPushHavingPrefilterIntoAggregation(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings);

/// push top-k below a LEFT/RIGHT join by the sort key or its unique prefix
size_t tryTopKThroughJoin(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings);

/// move `ORDER BY ... LIMIT n` below an `ARRAY JOIN` whose joined columns are not sort keys, so fewer rows are expanded
size_t tryTopKThroughArrayJoin(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings);
/// Let a format source answer key-less, unfiltered `min` / `max` of its columns from format statistics.
size_t tryMinMaxFromFormatStatistics(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings);

/// Whether the plan-based parallel replicas may make this `MergeTree` read part of a shipped fragment.
bool mergeTreeReadCanBeShipped(const ReadFromMergeTree & read);

inline const auto & getOptimizations()
{
    /// Deduce the size from the initializer: a hard-coded one silently value-initializes the
    /// entries an edit leaves over, and `is_enabled` is then a null pointer-to-member that
    /// `optimizeTreeFirstPass` dereferences for every query.
    static const auto optimizations = std::to_array<Optimization>({
        /// Run first, before splitFilter/pushDownFilter/mergeFilterIntoJoinCondition, so the
        /// constant-false ON condition is still intact on the JoinStepLogical (those passes would
        /// otherwise lower it into a CROSS + Filter on one input and hide it from this optimization).
        {tryShortCircuitConstantFalseJoin,
         "shortCircuitConstantFalseJoin",
         &QueryPlanOptimizationSettings::short_circuit_constant_false_join},
        {tryRemoveUnusedJoin, "removeUnusedJoin", &QueryPlanOptimizationSettings::remove_unused_joins},
        /// the steps that other optimizations create after `lowerArrayJoinFunctions`
        {tryLowerArrayJoinFunction, "lowerArrayJoinFunction", &QueryPlanOptimizationSettings::lower_array_join_function},
        {tryLiftUpArrayJoin, "liftUpArrayJoin", &QueryPlanOptimizationSettings::lift_up_array_join},
        {tryPushDownLimit, "pushDownLimit", &QueryPlanOptimizationSettings::push_down_limit},
        {tryPushBucketTopKIntoAggregation, "aggregationBucketTopK", &QueryPlanOptimizationSettings::aggregation_bucket_top_k},
        {trySplitFilter, "splitFilter", &QueryPlanOptimizationSettings::split_filter},
        {tryMergeExpressions, "mergeExpressions", &QueryPlanOptimizationSettings::merge_expressions},
        {tryReplaceAlwaysTrueFilter, "replaceAlwaysTrueFilter", &QueryPlanOptimizationSettings::replace_always_true_filter},
        {tryMergeFilters, "mergeFilters", &QueryPlanOptimizationSettings::merge_filters},
        {trySimplifyNestedFunctions, "simplifyNestedFunctions", &QueryPlanOptimizationSettings::simplify_nested_functions},
        {tryPushDownFilter, "pushDownFilter", &QueryPlanOptimizationSettings::filter_push_down},
        {tryFuseFilterIntoArrayJoin, "fuseFilterIntoArrayJoin", &QueryPlanOptimizationSettings::fuse_filter_into_array_join},
        {tryConvertOuterJoinToInnerJoin, "convertOuterJoinToInnerJoin", &QueryPlanOptimizationSettings::convert_outer_join_to_inner_join},
        {tryPushDownVolumeReducingFunction, "pushDownVolumeReducingFunction", &QueryPlanOptimizationSettings::push_down_volume_reducing_functions},
        {tryExecuteFunctionsAfterSorting, "liftUpFunctions", &QueryPlanOptimizationSettings::execute_functions_after_sorting},
        {tryLiftUpUnion, "liftUpUnion", &QueryPlanOptimizationSettings::lift_up_union},
        {tryRemoveRedundantDistinct, "removeRedundantDistinct", &QueryPlanOptimizationSettings::remove_redundant_distinct},
        {tryConvertUniqToCount, "convertUniqToCount", &QueryPlanOptimizationSettings::convert_uniq_to_count},
        {tryUseVectorSearchWithVectorIndexFirstPass, "useVectorSearch", &QueryPlanOptimizationSettings::try_use_vector_search},
        {tryConvertJoinToIn, "convertJoinToIn", &QueryPlanOptimizationSettings::convert_join_to_in},
        {tryMergeFilterIntoJoinCondition, "mergeFilterIntoJoinCondition", &QueryPlanOptimizationSettings::merge_filter_into_join_condition},
        {tryConvertAnyJoinToSemiOrAntiJoin,
         "convertAnyJoinToSemiOrAntiJoin",
         &QueryPlanOptimizationSettings::convert_any_join_to_semi_or_anti_join},
        {tryOptimizeTopK, "tryOptimizeTopK", &QueryPlanOptimizationSettings::try_use_top_k_optimization},
        {tryTopKThroughJoin, "topKThroughJoin", &QueryPlanOptimizationSettings::top_k_through_join},
        /// after `liftUpArrayJoin`, so the sort keys are already computed below the `ARRAY JOIN`
        {tryTopKThroughArrayJoin, "topKThroughArrayJoin", &QueryPlanOptimizationSettings::top_k_through_array_join},
        {tryMinMaxFromFormatStatistics, "minMaxFromFormatStatistics", &QueryPlanOptimizationSettings::min_max_from_files},
    });

    return optimizations;
}

struct Frame
{
    QueryPlan::Node * node = nullptr;
    size_t next_child = 0;
};

using Stack = VectorWithMemoryTracking<Frame>;

/// What the steps above a source step filter and limit its rows by.
struct FiltersAndLimitOfSource
{
    struct Filter
    {
        ActionsDAG dag;
        String column_name;
    };
    VectorWithMemoryTracking<Filter> filters;
    std::optional<size_t> limit;
    /// A `LIMIT 0` that does not read till the end.
    bool no_rows_needed = false;
};

/// Collects them for the source step at the top of the stack; `optimizePrimaryKeyConditionAndLimit` hands them to it.
FiltersAndLimitOfSource collectFiltersAndLimitOfSource(const Stack & stack);

/// Second pass optimizations
void optimizePrimaryKeyConditionAndLimit(const Stack & stack, const QueryPlanOptimizationSettings & optimization_settings);

/// Moves the expressions of an `Expression` step above `Window` steps that read a `String` / `FixedString` column
/// and have a small fixed-size result below the `Window` steps (above the lowest `Sorting` step for them, like with
/// the old query analysis), so that they buffer the result instead of the column. It is a second pass optimization,
/// so that it sees the plan after the first pass moved and merged the expressions: the first pass optimizes a step
/// before the steps above it, which can merge a `Filter` with an `and` condition into it after the expressions moved.
void tryPushDownExpressionsBelowWindow(QueryPlan::Node & parent, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings);
/// Register the applied `__applyFilter` conjuncts on the reading step at the top of the stack.
void collectAppliedJoinRuntimeFilters(const Stack & stack);
void collectDeliveredJoinRuntimeFilters(QueryPlan::Node & root, const NameSet & delivered_filter_ids);
/// Call after the runtime filters are pushed down and before `optimizePrewhere` moves them into the reading steps.
void markRuntimeFiltersCheckingProbedRows(QueryPlan::Node & node);
/// `rewrite_read_filters`: whether the read's PREWHERE and the filters and expressions right above it are rewritten (the text
/// index injection and the direct read). The steps above them are rewritten either way.
/// With `stream_reads`, rewrites only above `StreamFromMergeTree` scans; it runs after PREWHERE optimization.
void processAndOptimizeTextIndexFunctions(
    const Stack & stack,
    QueryPlan::Nodes & nodes,
    bool direct_read_from_text_index,
    bool rewrite_read_filters,
    const FindSingleNodeRead & find_single_node_read,
    const Optimization::ExtraSettings & settings,
    bool stream_reads);
/// Applies the text index tokenizers, preprocessors and postprocessors to the text-search functions of `dag`. Outputs keep their names.
void applyTextIndexTransforms(
    ActionsDAG & dag, const StorageMetadataPtr & metadata_snapshot, const MergeTreeSettings & merge_tree_settings, const ContextPtr & context);
void optimizeReadInOrder(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings);
/// A full sorting without LIMIT or PARTITION BY merges all its streams in one thread, so a small read all of whose streams
/// reach it keeps its default stream count.
void disableSpreadingSmallReadUnderFullSorting(QueryPlan::Node & node);
/// Compiling the expressions of a step cannot pay off when its input has at most one row.
void disableCompilationOverAtMostOneRow(QueryPlan::Node & root);
/// `find_single_node_read` is set only while the probe plan of automatic parallel replicas is optimized: its reads have no
/// index analysis of their own and take the one of the single-node read they stand for.
/// true if it left a filter above a final read, which trySplitFilter can make smaller
bool optimizePrewhere(
    QueryPlan::Node & parent_node,
    bool remove_unused_columns,
    bool suppress_for_vector_search = true,
    const FindSingleNodeRead * find_single_node_read = nullptr);
/// Calls `optimizePrewhere` for all reads of the plan.
void optimizePrewhereOfReads(
    const QueryPlanOptimizationSettings & optimization_settings,
    QueryPlan::Node & root,
    QueryPlan::Nodes & nodes,
    const Optimization::ExtraSettings & extra_settings);

/// Makes the filter of the node the `PREWHERE` of the table read below it, merging it with the expressions and filters in between.
/// Returns false if the read cannot execute the whole filter as `PREWHERE`, and the plan is not usable then.
bool tryMoveFilterToPrewhere(QueryPlan::Node & node, QueryPlan::Nodes & nodes);
void installTopKDynamicFilter(QueryPlan::Node & node, QueryPlan::Nodes & nodes);
void optimizeAggregationInOrder(QueryPlan::Node & node, QueryPlan::Nodes &, const QueryPlanOptimizationSettings &, bool before_projections);
/// Splits the read of a single `uniqExact` in order (see `optimizeAggregationInOrder`) into layers by its key, or gives up
/// the order if the read has several streams that would have to be merged into one.
/// Splits the read of a `GROUP BY` in order into layers by a sorting key prefix of its keys, so that its streams are not merged.
void optimizeAggregationInOrderLayers(QueryPlan::Node & node);
bool optimizeLazyMaterialization2(QueryPlan::Node & root, QueryPlan & query_plan, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & settings, const Optimization::ExtraSettings & extra_settings, size_t max_limit_for_lazy_materialization);

/// Lazy materialization over joins, decided on one merged `ActionsDAG` for the whole subtree below the
/// `LIMIT` rather than by splitting each step's expressions on its own. Enabled by
/// `query_plan_lazy_materialization_for_join`. Runs while the joins are still `JoinStepLogical`, after
/// PREWHERE optimization. Returns false for a plan it does not handle.
bool optimizeLazyMaterialization3(QueryPlan::Node & root, QueryPlan & query_plan, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & settings);
void optimizeLazyFinal(const Stack & stack, QueryPlan & query_plan, const QueryPlanOptimizationSettings & optimization_settings);
/// Replace a subtree of `full_sorting_merge` inner joins on one key by one merge join of all its inputs.
void optimizeMultiwayMergeJoin(QueryPlan::Node & root);
void optimizeJoinByShards(QueryPlan::Node & root);
/// Mark hash joins with a probe-side MergeTree read prunable by the join's runtime filter:
/// the reading is then gated on the build completion seal which delivers the filter for
/// primary key range pruning (see SealGatedReadTransform).
void markSealGatedReading(QueryPlan::Node & root);
void optimizeJoinByPartitions(QueryPlan::Node & root);
void optimizeParallelFullSortingMergeJoin(QueryPlan::Node & root, size_t num_shards);
void optimizeDistinctInOrder(const Stack & stack, QueryPlan::Nodes &, const QueryPlanOptimizationSettings &);
void optimizeLimitForAggregationInOrder(QueryPlan::Node & root);
/// Execute `ORDER BY rand()` by `ShuffleStep` instead of `SortingStep`.
void useShuffleForOrderByRand(QueryPlan::Node & node);
void optimizeLimitByInOrder(QueryPlan::Node & node, QueryPlan::Nodes &, const QueryPlanOptimizationSettings &);
void pushLimitByIntoSort(const Stack & stack, bool push_down_limit);
void optimizeAggregationPerPartition(QueryPlan::Node & node, QueryPlan::Nodes &, const QueryPlanOptimizationSettings &);
void optimizeLimitByPerPartition(QueryPlan::Node & node, QueryPlan::Nodes &, const QueryPlanOptimizationSettings &);
void optimizeDistinctPerPartition(QueryPlan::Node & node, QueryPlan::Nodes &, const QueryPlanOptimizationSettings &);
void optimizeWindowPerPartition(QueryPlan::Node & node, QueryPlan::Nodes &, const QueryPlanOptimizationSettings &);
/// Whether `optimizeWindowPerPartition` would make every table partition of the reading below the window
/// sorting at `node` be processed by its own window.
bool canOptimizeWindowPerPartition(QueryPlan::Node & node);
/// A window sorting that reads in order (`query_plan_reuse_storage_ordering_for_window_functions`) and whose
/// `PARTITION BY` determines a prefix of the primary key reads the table by ranges of that prefix: every range
/// holds whole window partitions, so the sorting and the window functions run for each range independently.
void optimizeWindowByLayers(QueryPlan::Node & root);
/// Finds the reading below `node` through steps that keep every row in its stream; `dag` maps its columns to the output of `node`.
ReadFromMergeTree * findReading(QueryPlan::Node & node, std::optional<ActionsDAG> & dag);
void optimizeCreatingSetPerPartition(QueryPlan::Node & node, QueryPlan::Nodes &, const QueryPlanOptimizationSettings &);
void updateQueryConditionCache(const Stack & stack, const QueryPlanOptimizationSettings & optimization_settings);
void disableTopKQueryConditionCacheUnderNonDeterministicFilters(const Stack & stack, const QueryPlanOptimizationSettings & optimization_settings);
bool optimizeVectorSearchWithVectorIndexSecondPass(QueryPlan::Node & root, Stack & stack, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings &);
bool optimizeVectorSearchWithQuantizedCodes(QueryPlan::Node & root, Stack & stack, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings, size_t max_limit_for_lazy_materialization);
/// Replaces a `CommonSubplanReferenceStep` with a clone of the subplan it references. The subplan's
/// IN-subquery sets are appended to `extracted_sets` and removed from the plan, because a
/// `FutureSetFromSubquery` source can be claimed only once; the caller attaches one builder for them
/// above a node that dominates every copy.
void materializeQueryPlanReferences(
    QueryPlan::Node & node, QueryPlan::Nodes & nodes, std::vector<FutureSetFromSubqueryPtr> & extracted_sets); // STYLE_CHECK_ALLOW_STD_CONTAINERS -- this is `PreparedSets::Subqueries`; naming it here would need the full PreparedSets header
void optimizeUnusedCommonSubplans(QueryPlan::Node & node);
void useMemoryBufferForCommonSubplanResult(QueryPlan::Node & node, const QueryPlanOptimizationSettings & settings);
void optimizeJoinLazyIndexing(QueryPlan::Node & node, QueryPlan::Nodes &, const QueryPlanOptimizationSettings &);

// Should be called once the query plan tree structure is finalized, i.e. no nodes addition, deletion or pushing down should happen after that call.
// Since those hashes are used for join optimization, the calculation performed before join optimization.
/// With `folded_constants`, a constant the query folded from a non-deterministic expression such as `now()` is
/// hashed as that expression (see `ActionsDAG::updateHash`), so that the next execution of the query gets the same keys.
/// `for_autopr_plan_matching` is only for automatic parallel replicas matching their two plans of one query: a constant
/// that the keys leave out for being large (see `ActionsDAG::updateHash`) is then identified by the column holding it,
/// so the keys tell apart two plans that hold different values. The keys stored beyond the query do without.
UnorderedMapWithMemoryTracking<const QueryPlan::Node *, UInt64>
calculateHashTableCacheKeys(
    const QueryPlan::Node & root, bool for_autopr_plan_matching = false, const QueryFoldedConstantsCache * folded_constants = nullptr);

/// Stamp every AggregatingStep in the plan with a hash-table preallocation cache key derived from
/// the query plan (the node's bottom-up hash from calculateHashTableCacheKeys), instead of from the
/// AST. Mirrors how join steps get their keys. No-op unless collect_hash_table_stats_during_aggregation.
void setAggregationHashTableCacheKeys(const QueryPlanOptimizationSettings & optimization_settings, QueryPlan::Node & root);

/// Populates two maps in lock-step:
///   raw_hashes[N]  = bottom-up hash of the sub-plan rooted at N, independent of N's parent,
///                    or zero if the sub-plan reads query-local data and gets no `HashTablesStatistics` entry.
///   cache_keys[N]  = raw_hashes[N] XOR (the per-side contribution of N's parent join step).
/// `raw_hashes` is what the join reorder pass needs to derive cache keys for sub-join nodes
/// it builds itself; `cache_keys` matches the value `HashTablesStatistics` is keyed by.
void calculateHashTableCacheKeys(
    const QueryPlan::Node & root,
    UnorderedMapWithMemoryTracking<const QueryPlan::Node *, UInt64> & cache_keys,
    UnorderedMapWithMemoryTracking<const QueryPlan::Node *, UInt64> & raw_hashes,
    bool for_autopr_plan_matching = false,
    const QueryFoldedConstantsCache * folded_constants = nullptr);

/// Per-side join-step hash used to derive HashTablesStatistics cache keys after join reorder.
UInt64 calculateJoinStepCacheKeyContribution(
    const JoinStepLogical & join_step, JoinTableSide side, bool for_autopr_plan_matching = false);

bool convertLogicalJoinToPhysical(
    QueryPlan::Node & node,
    QueryPlan::Nodes &,
    const QueryPlanOptimizationSettings & optimization_settings);

void optimizeJoinLogical(QueryPlan::Node & node, QueryPlan::Nodes &, const QueryPlanOptimizationSettings &);

/// Marks a logical join whose inputs are both stored sorted by one of its equality keys.
void markJoinInputsSortedByKey(QueryPlan::Node & node);

/// Skip the deduplication of the `DISTINCT` after `EXCEPT DISTINCT` executed as RIGHT ANTI. Needs the physical join.
void skipDeduplicationAfterSetOperationJoin(QueryPlan::Node & node);

/// Convert an OUTER join whose null-extended rows cannot survive above it, when the proof comes from
/// arbitrarily higher in the plan (a filter, or the conditions of an enclosing INNER/SEMI join).
/// This pass is complementary to `tryConvertOuterJoinToInnerJoin`, which only sees the filter directly
/// above but handles all filter shapes where this one matches a subset. Returns whether it converted a join.
bool convertOuterJoinToInnerJoinTransitively(const QueryPlanOptimizationSettings & optimization_settings, QueryPlan::Node & root);

struct SortingProperty
{
    /// Sorting scope.
    enum class SortScope : uint8_t
    {
        Stream = 0, /// Each data steam is sorted
        Global = 1, /// Data is globally sorted
    };

    SortDescription sort_description = {};
    SortScope sort_scope = SortScope::Stream;
};

/// A separate tree traverse to apply sorting properties after *InOrder optimizations.
void applyOrder(const QueryPlanOptimizationSettings & optimization_settings, QueryPlan::Node & root);

/// The sorting property that `applyOrder` finds for the rows that `root` returns. It changes no step. The property
/// is the one that the rows have after `applyOrder` ran on the plan: some steps keep the order only on its request.
SortingProperty getSortingProperty(QueryPlan::Node & root);

/// A separate tree traverse that propagates the stream-disjointness property (no two output streams
/// carry the same key value).
void applyStreamDisjointness(const QueryPlanOptimizationSettings & optimization_settings, QueryPlan::Node & root);

/// Whether `applyStreamDisjointness` finds that all rows with the same values of `keys` are in one of the streams
/// that `root` returns. It changes no step.
bool hasWholeGroupsInEachStream(QueryPlan::Node & root, const Names & keys);

/// Whether the streams of the plan of `node`, in their order, are consecutive ranges of one data part: a `ReadFromMergeTree`
/// reads one part in order, and the steps above it keep every stream.
bool givesConsecutiveRangesOfOnePart(const QueryPlan::Node & node);

/// Tells a sorting that merges streams read in order that they are consecutive ranges of one data part, if
/// `givesConsecutiveRangesOfOnePart` holds for its input. Then the sorting concatenates them.
/// If the input is a `UnionStep` or a `Merge` table, every branch or table that reads one data part concatenates its own streams,
/// but only if the sorting uses buffering, has a prefetch budget, and has no limit and no `LIMIT BY` pre-filter.
/// For a `Merge` table, the steps between it and the sorting must also compute nothing.
void useConcatForReadInOrderOfSinglePart(QueryPlan::Node & node);

/// Lets an offset based parallel replicas read use several replicas of a shard only if no consumer needs stream order.
void allowReadingShardsFromSeveralReplicas(QueryPlan::Node & root);

struct UseProjectionsResult
{
    std::optional<String> applied_projection;
    UnorderedMapWithMemoryTracking<String, String> projection_reject_reasons;
};

UseProjectionsResult optimizeUseAggregateProjections(
    QueryPlan::Node & node,
    QueryPlan::Nodes & nodes,
    const QueryPlanOptimizationSettings & optimization_settings);

UseProjectionsResult optimizeUseNormalProjections(
    Stack & stack,
    QueryPlan::Nodes & nodes,
    const QueryPlanOptimizationSettings & optimization_settings);

/// Returns `COUNT()` query directly from the text index posting metadata.
bool optimizeTrivialCountFromTextIndex(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings);

bool addPlansForSets(const QueryPlanOptimizationSettings & optimization_settings, QueryPlan & plan, QueryPlan::Node & node, QueryPlan::Nodes & nodes);
void removeSetsOfAlwaysFalseScope(QueryPlan::Node & node, QueryPlan::Nodes & nodes);

/// Resolve all DelayedMaterializingCTEsStep nodes in the plan tree.
/// Must be called after the second optimization pass so that is_planned flags
/// set by buildOrderedSetInplace are already visible.
void resolveMaterializingCTEs(const QueryPlanOptimizationSettings & optimization_settings, QueryPlan & root_plan, QueryPlan::Node & root, QueryPlan::Nodes & nodes);

/// Enable memory bound merging of aggregation states for remote queries
/// in case it was enabled for local plan
void enableMemoryBoundMerging(QueryPlan::Node & node);

}

}
