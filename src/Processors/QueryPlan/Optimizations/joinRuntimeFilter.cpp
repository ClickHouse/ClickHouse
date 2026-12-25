#include <algorithm>
#include <memory>
#include <span>
#include <string_view>
#include <Columns/ColumnConst.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Core/ColumnWithTypeAndName.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/getLeastSupertype.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/tuple.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/HashTablesStatistics.h>
#include <Interpreters/JoinUtils.h>
#include <Interpreters/SplitBlockBloomFilter.h>
#include <Processors/QueryPlan/BuildRuntimeFilterStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadFromObjectStorageStep.h>
#include <Processors/QueryPlan/RuntimeFilterBloomSizing.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/RelationStatisticsEstimator.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/QueryPlan/Optimizations/optimizePrewhere.h>
#include <fmt/format.h>
#include <Common/Exception.h>
#include <Common/SipHash.h>
#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace QueryPlanOptimizations
{

/// For ANTI JOIN exclusion filters, rows with any NULL key can never match in the join (since NULL = NULL is false in SQL)
/// and must always pass the runtime filter. This wraps the filter condition with OR isNull(key1) OR isNull(key2) OR ...
static const ActionsDAG::Node * addNullBypassForAntiJoin(
    ActionsDAG & dag,
    const ActionsDAG::Node * filter_condition,
    const ColumnsWithTypeAndName & keys)
{
    ActionsDAG::NodeRawConstPtrs or_conditions;
    or_conditions.push_back(filter_condition);

    auto is_null_func = FunctionFactory::instance().get("isNull", Context::getGlobalContextInstance());
    for (const auto & key : keys)
    {
        if (isNullableOrLowCardinalityNullable(key.type))
        {
            const auto * key_node = &dag.findInOutputs(key.name);
            or_conditions.push_back(&dag.addFunction(is_null_func, {key_node}, {}));
        }
    }

    if (or_conditions.size() == 1)
        return filter_condition;

    FunctionOverloadResolverPtr or_func = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionOr>());
    return &dag.addFunction(or_func, std::move(or_conditions), {});
}

/// Build a `tuple(key1, key2, ...)` node in the given DAG, casting each key to the corresponding common type if needed.
static const ActionsDAG::Node & addTupleOfKeys(
    ActionsDAG & dag,
    const ColumnsWithTypeAndName & keys,
    const DataTypes & common_types,
    const FunctionOverloadResolverPtr & tuple_func)
{
    ActionsDAG::NodeRawConstPtrs key_nodes;
    for (size_t i = 0; i < keys.size(); ++i)
    {
        const auto * key_node = &dag.findInOutputs(keys[i].name);
        if (!keys[i].type->equals(*common_types[i]))
            key_node = &dag.addCast(*key_node, common_types[i], {}, nullptr);
        key_nodes.push_back(key_node);
    }
    return dag.addFunction(tuple_func, key_nodes, {});
}

/// Identity of one join runtime filter. `name` is the STABLE structural id (`_runtime_filter_<hash>`),
/// used as the `__applyFilter` argument's DAG result NAME, the EXPLAIN label, and the plan-step hash
/// input — it is identical across the two Auto-PR plan builds. `key` is a fresh RANDOM string used
/// only as the `IRuntimeFilterLookup` lookup key (the build/probe rendezvous), so every plan build —
/// including recursive-CTE iterations and MV blocks — gets its own RFL slot.
struct RuntimeFilterId
{
    String name;
    String key;
};

/// Prefix of `runtimeFilterName`, by which `collectRuntimeFilterKeys` recognizes the `__applyFilter` label.
static constexpr std::string_view runtime_filter_name_prefix = "_runtime_filter_";

static String runtimeFilterName(UInt64 structural_hash)
{
    return String(runtime_filter_name_prefix) + std::to_string(structural_hash);
}

/// Add the const String argument for `__applyFilter`. Its VALUE is the per-plan-build rendezvous
/// `id.key` (what the build and probe sides agree on, and what `__applyFilter` reads at execution);
/// its DAG result NAME is the STABLE structural `id.name` — the filter's stable identity and what
/// EXPLAIN renders (the pretty printer keys on the name via `getRuntimeFilterId`, never on the value).
///
/// The value is a fresh random key per plan build, so the const is genuinely non-deterministic and is
/// marked `is_deterministic_constant=false` (which keeps the query condition cache from caching a
/// per-granule result that a later execution with a different key would read as stale — `__applyFilter`
/// is non-deterministic too, so `Node::isDeterministic` reports the whole filter expression as such).
///
/// It is additionally marked `is_runtime_filter_id=true`, which makes `Node::updateHash` skip its VALUE
/// while still hashing its stable NAME - in an exact hash; a build-independent hash drops derived names
/// altogether, so there two carriers are told apart by the DAG around them.
static const ActionsDAG::Node & addRuntimeFilterLabelColumn(ActionsDAG & actions_dag, const RuntimeFilterId & id)
{
    auto string_type = make_intrusive<DataTypeString>();
    auto id_column = string_type->createColumnConst(0, id.key);
    return actions_dag.addColumn(
        std::move(id_column), std::move(string_type), id.name,
        /*is_deterministic_constant=*/false, /*is_masked_secret=*/false, /*is_runtime_filter_id=*/true);
}

static const ActionsDAG::Node & createRuntimeFilterCondition(
    ActionsDAG & actions_dag,
    const RuntimeFilterId & id,
    const ColumnWithTypeAndName & key_column,
    const DataTypePtr & filter_element_type)
{
    const auto & filter_label_node = addRuntimeFilterLabelColumn(actions_dag, id);

    const auto & key_column_node = actions_dag.findInOutputs(key_column.name);
    const auto * filter_argument = &key_column_node;

    /// Cast to the type of filter element if needed
    if (!key_column.type->equals(*filter_element_type))
        filter_argument = &actions_dag.addCast(key_column_node, filter_element_type, {}, nullptr);

    auto filter_function = FunctionFactory::instance().get("__applyFilter", /*context*/ nullptr);
    return actions_dag.addFunction(filter_function, {&filter_label_node, filter_argument}, {});
}

/// Match the split-block sizing in `AdaptiveSetRuntimeFilter::switchToApproximateFilter`.
static UInt64 streamBloomFilterBytesIfLeftToJoin(
    const RuntimeFilterGeometry & geometry,
    std::optional<UInt64> distinct_keys_hint,
    std::optional<UInt64> build_rows_estimate,
    JoinRuntimeBloomFilterBuiltByJoin built_by_join)
{
    const UInt64 bits_set_per_key = SplitBlockBloomFilter::BITS_PER_KEY;
    const Float64 max_ratio_of_set_bits = maxRatioOfSetBitsAtBitsPerKey(
        geometry.max_ratio_of_set_bits_in_bloom_filter, geometry.bloom_filter_hash_functions, bits_set_per_key);
    const UInt64 bytes = distinct_keys_hint
        ? growRuntimeBloomFilterBytesFromStats(*distinct_keys_hint, bits_set_per_key, geometry.bloom_filter_bytes, max_ratio_of_set_bits)
        : geometry.bloom_filter_bytes;
    /// Use the estimated distinct tuple count as an upper estimate for each key column.
    const auto expected_keys = distinct_keys_hint ? distinct_keys_hint : build_rows_estimate;
    /// Keep the stream filter when the estimated keys fit, so it can filter the first probe block.
    if (built_by_join != JoinRuntimeBloomFilterBuiltByJoin::FORCED && expected_keys
        && estimateRuntimeBloomFilterSetBitsRatio(static_cast<Float64>(*expected_keys), {bytes, bits_set_per_key}) <= max_ratio_of_set_bits)
        return 0;
    /// One key is enough to check the join's bits-per-key limit.
    return joinBloomFilterBytesForKeys(1, max_ratio_of_set_bits) ? bytes : 0;
}

/// Assume that the probe values are equally frequent and that the smaller set of distinct values is contained in the larger one.
static void estimatePassRatios(
    QueryPlan::Node & probe_node,
    QueryPlan::Node & build_node,
    const ColumnsWithTypeAndName & probe_keys,
    std::span<SharedRuntimeFilterDescriptor> descriptors,
    const QueryPlanOptimizationSettings & optimization_settings)
{
    chassert(descriptors.size() == probe_keys.size());
    /// The distinct counts below need only column statistics. With a throwing `max_rows_to_read`, an index analysis here
    /// would be for the estimate only, and the read would run it again.
    const RelationStatsOptions options{.find_single_node_read = &optimization_settings.find_single_node_read, .analyze_reads = false};
    const auto probe_stats = estimateReadRowsCount(probe_node, options).column_stats;
    const auto build_stats = estimateReadRowsCount(build_node, options).column_stats;
    /// Ranking keys can use estimates that `ColumnStats::distinctCount` rejects, including counts clamped to estimated rows.
    auto distinct_values = [](const auto & stats, const String & name) -> std::optional<UInt64>
    {
        const auto it = stats.find(name);
        if (it == stats.end())
            return {};
        const auto origin = it->second.ndv_provenance.origin;
        if (origin != ColumnStatsOrigin::MeasuredStatistics && origin != ColumnStatsOrigin::SyntheticOverride)
            return {};
        return it->second.num_distinct_values;
    };

    for (size_t i = 0; i < descriptors.size(); ++i)
    {
        const auto probe = distinct_values(probe_stats, probe_keys[i].name);
        const auto build = distinct_values(build_stats, descriptors[i].build_key_name);
        if (probe && build && *probe)
            descriptors[i].estimated_pass_ratio = std::min(1.0, static_cast<Float64>(*build) / static_cast<Float64>(*probe));
    }
}

static const ActionsDAG::Node & addJoinKeyRuntimeFilter(
    ActionsDAG & filter_dag,
    QueryPlan::Node *& build_filter_node,
    QueryPlan::Nodes & nodes,
    JoinStepLogical & join_step,
    const RuntimeFilterId & id,
    const ColumnWithTypeAndName & join_key_probe_side,
    const ColumnWithTypeAndName & join_key_build_side,
    const DataTypePtr & common_type,
    const QueryPlanOptimizationSettings & optimization_settings,
    const RuntimeFilterGeometry & filter_geometry,
    bool check_left_does_not_contain,
    std::optional<UInt64> distinct_keys_hint,
    bool distinct_keys_hint_matches_filter_key)
{
    LOG_TRACE(
        getLogger("joinRuntimeFilter"),
        "Runtime filter '{}' will be built from `{}` and applied to `{}`",
        id.name,
        join_key_build_side.name,
        join_key_probe_side.name);

    /// Add filter lookup to the probe subtree.
    const auto & filter_condition = createRuntimeFilterCondition(filter_dag, id, join_key_probe_side, common_type);

    /// Add building filter to the build subtree of join.
    QueryPlan::Node * new_build_filter_node = &nodes.emplace_back();
    auto build_step = std::make_unique<BuildRuntimeFilterStep>(
        build_filter_node->step->getOutputHeader(),
        join_key_build_side.name,
        common_type,
        id.name,
        id.key,
        RuntimeFilterBuildOptions{
            .geometry = filter_geometry,
            .polarity = check_left_does_not_contain ? RuntimeFilterPolarity::NotContains : RuntimeFilterPolarity::Contains,
            .track_key_range = optimization_settings.enable_join_runtime_filters_index_analysis,
            .distinct_keys_hint = distinct_keys_hint,
            .distinct_keys_hint_matches_filter_key = distinct_keys_hint_matches_filter_key});
    build_step->setStepDescription(fmt::format("Build runtime join filter on {}", join_key_build_side.name), 200);
    const auto & stream_geometry = build_step->getGeometry();
    new_build_filter_node->step = std::move(build_step);
    new_build_filter_node->children = {build_filter_node};
    build_filter_node = new_build_filter_node;

    const auto & join_settings = join_step.getJoinSettings();
    const auto built_by_join = join_settings.join_runtime_bloom_filter_built_by_join;
    const bool built_by_join_enabled = built_by_join != JoinRuntimeBloomFilterBuiltByJoin::OFF;
    if ((join_settings.join_runtime_filter_from_fixed_hash_table || built_by_join_enabled) && !check_left_does_not_contain)
    {
        SharedRuntimeFilterDescriptor descriptor;
        descriptor.filter_key = id.key;
        descriptor.build_key_name = join_key_build_side.name;
        descriptor.common_type = common_type;
        descriptor.filter_type = common_type;
        if (built_by_join_enabled)
        {
            descriptor.probe_rows_estimate = join_step.getInputRowsEstimation(JoinTableSide::Left);
            descriptor.build_rows_estimate = join_step.getInputRowsEstimation(JoinTableSide::Right);
            descriptor.stream_bloom_filter_bytes_if_left_to_join
                = streamBloomFilterBytesIfLeftToJoin(stream_geometry, distinct_keys_hint, descriptor.build_rows_estimate, built_by_join);
            descriptor.build_without_cost_check = built_by_join == JoinRuntimeBloomFilterBuiltByJoin::FORCED;
        }
        join_step.getJoinOperator().shared_runtime_filter_descriptors.push_back(std::move(descriptor));
    }

    return filter_condition;
}

static bool supportsRuntimeFilter(JoinAlgorithm join_algorithm, bool can_run_grace_hash, JoinStrictness join_strictness)
{
    /// Runtime filter can only be applied to join algorithms that first read the right side and only after that read the left side.
    /// A `grace_hash` that the join pickers pass over for lack of a spill threshold does not count: the list is cut down to
    /// these algorithms below, and `grace_hash` left alone in it is no longer passed over but refused.
    /// `GraceHashJoin` never executes an `ASOF` join (see `GraceHashJoin::isSupported`), so it must not be treated as a viable
    /// runtime-filter target for one: keeping it would let this pass prune away the algorithms that could actually run the join.
    return
        join_algorithm == JoinAlgorithm::HASH ||
        (join_algorithm == JoinAlgorithm::GRACE_HASH && can_run_grace_hash && join_strictness != JoinStrictness::Asof);
}

/// Deterministic structural fingerprint of this join's runtime filters. Unlike a random name, it is
/// identical across the two Auto-PR plan builds (single-replica and parallel-replicas), so their
/// plans hash equally with no special-casing.
static UInt64 calculateJoinFingerprint(
    const JoinStepLogical & join_step,
    bool check_left_does_not_contain,
    size_t total_join_on_predicates_count,
    const ColumnsWithTypeAndName & join_keys_probe_side,
    const ColumnsWithTypeAndName & join_keys_build_side)
{
    const auto & join_operator = join_step.getJoinOperator();

    SipHash fingerprint_hash;
    fingerprint_hash.update(join_step.getSerializationName());
    fingerprint_hash.update(static_cast<uint8_t>(join_operator.kind));
    fingerprint_hash.update(static_cast<uint8_t>(join_operator.strictness));
    fingerprint_hash.update(static_cast<uint8_t>(join_operator.locality));
    fingerprint_hash.update(check_left_does_not_contain);
    fingerprint_hash.update(total_join_on_predicates_count);
    auto hash_update_keys = [&](const ColumnsWithTypeAndName & keys)
    {
        fingerprint_hash.update(keys.size());
        for (const auto & key : keys)
        {
            fingerprint_hash.update(key.name);
            fingerprint_hash.update(key.type->getName());
        }
    };
    hash_update_keys(join_keys_probe_side);
    hash_update_keys(join_keys_build_side);
    return fingerprint_hash.get64();
}

/// Use the cached hash table size in hash-table-statistics as a hint for sizing the runtime filter.
static std::optional<UInt64> getBuildSideDistinctKeys(const JoinStepLogical & join_step, const QueryPlanOptimizationSettings & optimization_settings)
{
    if (!optimization_settings.join_runtime_filter_size_from_hash_table_stats
        || !optimization_settings.collect_hash_table_stats_during_joins)
        return std::nullopt;

    const UInt64 cache_key = join_step.getRightHashTableCacheKey();
    if (!cache_key)
        return std::nullopt;

    const StatsCollectingParams params{
        cache_key,
        /*enable_=*/true,
        optimization_settings.max_entries_for_hash_table_stats,
        optimization_settings.max_size_to_preallocate_for_joins};

    auto hint = getHashTablesStatistics<HashJoinEntry>().getSizeHint(params);
    if (!hint || hint->ht_size == 0)
        return std::nullopt;
    return hint->ht_size;
}

/// Number of key columns of the join hash table, whose distinct count `getBuildSideDistinctKeys` returns.
/// Mirrors `addJoinPredicatesToTableJoin`: every `Equals` and `NullSafeEquals` pair between the two sides is a hash table key,
/// while runtime filters are built only from the `Equals` pairs (see `JoinStepLogical::preCalculateKeys`).
static size_t countHashTableKeys(const JoinStepLogical & join_step)
{
    size_t count = 0;
    for (const auto & condition : join_step.getJoinOperator().expression)
    {
        auto [predicate_op, lhs, rhs] = condition.asBinaryPredicate();
        if (predicate_op != JoinConditionOperator::Equals && predicate_op != JoinConditionOperator::NullSafeEquals)
            continue;
        if ((lhs.fromLeft() && rhs.fromRight()) || (lhs.fromRight() && rhs.fromLeft()))
            ++count;
    }
    return count;
}

/// Build steps on a join input, ignoring intervening expression and filter steps.
static VectorWithMemoryTracking<BuildRuntimeFilterStep *> getBuildStepChain(QueryPlan::Node * input)
{
    VectorWithMemoryTracking<BuildRuntimeFilterStep *> chain;
    for (auto * node = input; node && node->children.size() == 1; node = node->children.front())
    {
        if (auto * build_step = typeid_cast<BuildRuntimeFilterStep *>(node->step.get()))
            chain.push_back(build_step);
        else if (!typeid_cast<const ExpressionStep *>(node->step.get()) && !typeid_cast<const FilterStep *>(node->step.get()))
            break;
    }
    return chain;
}

/// Do not add a second set of filters to a shipped build side.
static bool hasRuntimeFilterBuilders(QueryPlan::Node * build_node)
{
    return std::ranges::any_of(getBuildStepChain(build_node),
        [](const BuildRuntimeFilterStep * build_step) { return !build_step->getFilterKey().empty(); });
}

bool tryAddJoinRuntimeFilter(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings)
{
    /// Is this a join step?
    auto * join_step = typeid_cast<JoinStepLogical *>(node.step.get());
    if (!join_step)
        return false;

    /// Joining two sources?
    if (node.children.size() != 2)
        return false;

    /// If right table is already filled and will be used for lookups directly (e.g. StorageJoin) then runtime filter cannot be constructed
    if (typeid_cast<JoinStepLogicalLookup *>(node.children[1]->step.get()))
        return false;

    /// There are cases when either or both joined tables are replaced with const data at optimization time, e.g. when they are (SELECT 1 AS col).
    /// In such cases a header can be empty and all the const data is in the ActionsDAG in the Join step. There is no need (and no way) to build
    /// runtime filter in this scenario.
    if (node.children[0]->step->getOutputHeader()->empty() ||
        node.children[1]->step->getOutputHeader()->empty())
        return false;

    if (hasRuntimeFilterBuilders(node.children[1]))
        return false;

    /// Check if join can do runtime filtering on left table
    const auto & join_operator = join_step->getJoinOperator();
    auto & join_settings = join_step->getJoinSettings();
    auto & join_algorithms = join_settings.join_algorithms;
    /// Decided on the list as the user gave it, before it is cut down below.
    const bool can_run_grace_hash = join_settings.canRunGraceHash();
    const auto supports_runtime_filter = [can_run_grace_hash, join_strictness = join_operator.strictness](JoinAlgorithm join_algorithm)
    {
        return supportsRuntimeFilter(join_algorithm, can_run_grace_hash, join_strictness);
    };
    const bool can_use_runtime_filter =
        (
            (join_operator.kind == JoinKind::Inner && (join_operator.strictness == JoinStrictness::All || join_operator.strictness == JoinStrictness::Any || join_operator.strictness == JoinStrictness::Asof))
            || ((join_operator.kind == JoinKind::Left || join_operator.kind == JoinKind::Right) && join_operator.strictness == JoinStrictness::Semi)
            || ((join_operator.kind == JoinKind::Left || join_operator.kind == JoinKind::Right) && join_operator.strictness == JoinStrictness::Anti)
            || (join_operator.kind == JoinKind::Right && (join_operator.strictness == JoinStrictness::All || join_operator.strictness == JoinStrictness::Any))
        ) &&
        (join_operator.locality == JoinLocality::Unspecified || join_operator.locality == JoinLocality::Local) &&
        /// A runtime filter would drop `full_sorting_merge`, which the join order optimizer chose for sorted inputs.
        join_step->getPlannedAlgorithm() != JoinAlgorithm::FULL_SORTING_MERGE &&
        std::ranges::any_of(join_algorithms, supports_runtime_filter);

    if (!can_use_runtime_filter)
        return false;

    /// When InequalityJoin takes this join (`inequality` listed first in `join_algorithm` with a suitable
    /// ON expression), it is not executed by a hash-family algorithm: a runtime filter cannot
    /// be attached, and the algorithm list must not be pinned to hash-family ones below.
    if (isInequalityJoinPreferred(join_operator, join_step->getJoinSettings()))
        return false;

    /// For `ASOF`, pruning `join_algorithms` below would force `hash` even if the user picked
    /// `full_sorting_merge`: unlike other strictnesses, `HashJoin` can't run every `ASOF` join (narrower column
    /// types, no spill). Skip the filter if pruning would change the algorithm actually chosen; the algorithms
    /// excluded below never run `ASOF`, so they fall through regardless of list order.
    if (join_operator.strictness == JoinStrictness::Asof)
    {
        const auto first_candidate = std::ranges::find_if(
            join_algorithms,
            [](JoinAlgorithm algorithm)
            {
                return algorithm != JoinAlgorithm::DIRECT && algorithm != JoinAlgorithm::INEQUALITY
                    && algorithm != JoinAlgorithm::GRACE_HASH && algorithm != JoinAlgorithm::PARTIAL_MERGE
                    && algorithm != JoinAlgorithm::PREFER_PARTIAL_MERGE && algorithm != JoinAlgorithm::DEFAULT;
            });
        if (first_candidate == join_algorithms.end()
            || *first_candidate != JoinAlgorithm::HASH)
            return false;
    }

    /// Sometimes cross join can be represented by inner join without expressions
    if (join_operator.expression.empty())
        return false;

    /// Skip if the probe side is known to produce at most `join_runtime_filter_min_probe_rows` rows
    /// Planning and pipeline overhead outweighs any saving on a tiny probe.
    ///
    /// The decision is recorded on the step and travels with a copy of it. Estimates are not part of the
    /// plan format, so on a step taken over the wire `getInputRowsEstimation` is always empty. A receiver
    /// re-deciding from that empty estimate would add the filter its sender declined, and adding one erases
    /// every non-hash algorithm below, which takes the sorting step with it. Under plan-based parallel
    /// replicas that turns the coordinated side's read from `InOrder` into `Default`, whose stream identity
    /// the initiator never registered with the coordinator, and the coordinator then rejects the replica's
    /// read request with a logical error.
    if (join_step->isRuntimeFilterDeclinedForSmallProbe())
        return false;

    if (optimization_settings.join_runtime_filter_min_probe_rows > 0)
    {
        auto probe_size = join_step->getInputRowsEstimation(JoinTableSide::Left);
        if (probe_size && *probe_size <= optimization_settings.join_runtime_filter_min_probe_rows)
        {
            join_step->setRuntimeFilterDeclinedForSmallProbe();
            return false;
        }
    }

    /// In the case of LEFT ANTI JOIN we need to add a filter that filters out rows
    /// that would have matches in the right table. This means we need to add something like NOT IN filter.
    const bool check_left_does_not_contain = (join_operator.kind == JoinKind::Left && join_operator.strictness == JoinStrictness::Anti);

    QueryPlan::Node * apply_filter_node = node.children[0];
    QueryPlan::Node * build_filter_node = node.children[1];

    /// The runtime filter is built on the build (right) side and is addressed by name
    /// (BuildRuntimeFilterStep on the key name, findInOutputs, name-keyed permutations). If a join
    /// KEY column name occurs more than once in the build input header (e.g. a correlated subquery
    /// decorrelated from `SELECT c, *` where the join key itself is the duplicated column), the
    /// name-keyed machinery cannot disambiguate the two identically-named key columns; the resulting
    /// filter then changes a downstream step's stream multiplicity and aborts with
    /// 'Block structure mismatch in JoinStep'. A duplicated NON-key build column, or a duplicated key
    /// on the probe side (where the filter is only applied and preserves the header), is harmless, so
    /// guard the build-side keys specifically. Skipping the filter is always correctness-safe. Mirrors
    /// `JoinStepLogical::analyzeUnneededColumns`, which keeps duplicated join-condition inputs when it
    /// removes the unused columns.
    {
        NameSet build_key_names;
        for (const auto & condition : join_operator.expression)
        {
            auto [predicate_op, lhs, rhs] = condition.asBinaryPredicate();
            if (predicate_op != JoinConditionOperator::Equals)
                continue;
            /// Mirror preCalculateKeys(): only a genuine left/right equi-join PAIR contributes a build
            /// key. A single-side local filter such as `r.c = 1` (build column vs constant) is not a
            /// runtime-filter key, so it must not enlist `c` into the duplicate-key check — otherwise a
            /// duplicated NON-key build column guarded by such a filter would needlessly disable the
            /// filter (which is only ever built on the real key).
            if (lhs.fromLeft() && rhs.fromRight())
                build_key_names.insert(rhs.getColumnName());
            else if (lhs.fromRight() && rhs.fromLeft())
                build_key_names.insert(lhs.getColumnName());
        }

        const auto & build_header = *build_filter_node->step->getOutputHeader();
        for (const auto & key_name : build_key_names)
        {
            size_t count = 0;
            for (const auto & column : build_header)
            {
                if (column.name == key_name && ++count > 1)
                    return false;
            }
        }
    }

    ColumnsWithTypeAndName join_keys_probe_side;
    ColumnsWithTypeAndName join_keys_build_side;

    /// Collect equality predicates for runtime filter construction.
    /// Non-equality predicates (e.g. range conditions) are skipped for non-ANTI-JOIN:
    /// the runtime filter is an over-approximation, so skipping them only lets extra rows
    /// through the filter, which the join then rejects — no false negatives.
    ///
    /// For LEFT ANTI JOIN (check_left_does_not_contain) the all-equality requirement is
    /// kept: the runtime filter is a NOT IN exclusion, so an over-broad set (built from
    /// right-side rows that a post-condition would have excluded) produces false exclusions
    /// — wrong results.
    for (const auto & condition : join_operator.expression)
    {
        auto [predicate_op, lhs, rhs] = condition.asBinaryPredicate();
        if (predicate_op != JoinConditionOperator::Equals)
        {
            if (check_left_does_not_contain)
                return false;
            continue;
        }

        /// For the case of ANTI JOIN (more specifically for check_left_does_not_contain) the hash table in JOIN can have extra rows that can be filtered
        /// out by post-condition. In this case we cannot build set of keys for runtime filter from right-side rows because the set will contain more rows
        /// and thus 'NOT IN set' operation will filter out rows that should not be filtered.
        /// So in this case we check that all JOIN predicates are equality between expr from left columns and expr from right columns, but not something
        /// like "func(left, right) = const"
        if (check_left_does_not_contain &&
            !(lhs.fromLeft() && rhs.fromRight()) &&
            !(lhs.fromRight() && rhs.fromLeft()))
        {
            return false;
        }
    }

    /// Save original number of expression before extracting key DAGs
    const auto total_join_on_predicates_count = join_operator.expression.size();

    {
        /// Extract expressions for calculating join on keys
        auto key_dags = join_step->preCalculateKeys(apply_filter_node->step->getOutputHeader(), build_filter_node->step->getOutputHeader());
        if (key_dags)
        {
            auto get_node_column_with_type_and_name = [](const auto * e) { return ColumnWithTypeAndName(e->result_type, e->result_name); };
            join_keys_probe_side = std::ranges::to<ColumnsWithTypeAndName>(key_dags->first.keys | std::views::transform(get_node_column_with_type_and_name));
            join_keys_build_side = std::ranges::to<ColumnsWithTypeAndName>(key_dags->second.keys | std::views::transform(get_node_column_with_type_and_name));
            if (!isPassthroughActions(key_dags->first.actions_dag))
                makeExpressionNodeOnTopOf(*apply_filter_node, std::move(key_dags->first.actions_dag), nodes, makeDescription("Calculate left join keys"));
            if (!isPassthroughActions(key_dags->second.actions_dag))
                makeExpressionNodeOnTopOf(*build_filter_node, std::move(key_dags->second.actions_dag), nodes, makeDescription("Calculate right join keys"));
        }
    }

    // Skip runtime filters if there are no join keys
    if (join_keys_build_side.empty())
    {
        return false;
    }

    /// When negation will be use for the set of rows in filter, double check that all original predicates were transformed into equality predicates
    /// between left and right side
    if (check_left_does_not_contain &&
        (join_keys_build_side.size() != total_join_on_predicates_count ||
        join_keys_probe_side.size() != total_join_on_predicates_count))
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Original predicate count {} does not match the number of JOIN ON keys, left: {}, right: {}",
            total_join_on_predicates_count, join_keys_probe_side.size(), join_keys_build_side.size());
    }

    const UInt64 base_fingerprint = calculateJoinFingerprint(
        *join_step, check_left_does_not_contain, total_join_on_predicates_count, join_keys_probe_side, join_keys_build_side);

    auto make_id = [&](size_t i) -> RuntimeFilterId
    {
        SipHash h;
        h.update(base_fingerprint);
        h.update(i);
        const UInt64 structural_hash = h.get64();
        const String random_key = fmt::format("_rf_rnd_{:016x}_{:016x}", thread_local_rng(), thread_local_rng());
        return RuntimeFilterId{.name = runtimeFilterName(structural_hash), .key = random_key};
    };

    const RuntimeFilterGeometry filter_geometry{
        .exact_values_limit = optimization_settings.join_runtime_filter_exact_values_limit,
        .bloom_filter_bytes = optimization_settings.join_runtime_bloom_filter_bytes,
        .bloom_filter_hash_functions = optimization_settings.join_runtime_bloom_filter_hash_functions,
        .pass_ratio_threshold_for_disabling = optimization_settings.join_runtime_filter_pass_ratio_threshold_for_disabling,
        .blocks_to_skip_before_reenabling = optimization_settings.join_runtime_filter_blocks_to_skip_before_reenabling,
        .max_ratio_of_set_bits_in_bloom_filter = optimization_settings.join_runtime_bloom_filter_max_ratio_of_set_bits,
    };

    /// Compute common types for each key pair
    DataTypes common_types;
    common_types.reserve(join_keys_build_side.size());
    for (size_t i = 0; i < join_keys_build_side.size(); ++i)
    {
        const auto & join_key_build_side = join_keys_build_side[i];
        const auto & join_key_probe_side = join_keys_probe_side[i];

        DataTypePtr common_type = join_key_build_side.type;
        if (!join_key_build_side.type->equals(*join_key_probe_side.type))
        {
            common_type = tryGetLeastSupertype(DataTypes{join_key_build_side.type, join_key_probe_side.type});
            if (!common_type)
            {
                /// The keys still can be joined by the values that they have in common, see
                /// `JoinCommon::tryGetCommonSubtypeForJoinKeys`, but a runtime filter cannot be built this way:
                /// the values that are out of the common range become NULL, and for `NOT IN` that would
                /// filter out the rows that have to be preserved. Give up on the filter, it is only an optimization.
                /// If the JOIN itself cannot be performed, it will report this type mismatch on its own.
                ///
                /// The types compared here are always the ORIGINAL key types: the subtype fallback rewrites the
                /// keys to `accurateCastOrNull` in `JoinStepLogical::predicateOperandsToCommonType`, which runs
                /// from `addJoinPredicatesToTableJoin` while the logical step is converted to a physical one —
                /// that is, after every query plan optimization pass, including this one. So the rewrite can
                /// never hide the mismatch from this check, and a fallback JOIN never keeps a runtime filter
                /// (`04669_join_key_no_supertype` asserts this for `LEFT ANTI`, where it would change results).
                return false;
            }
        }
        common_types.push_back(JoinCommon::compareBoolKeysAsUInt8(std::move(common_type), join_key_build_side.type, join_key_probe_side.type));
    }

    const auto distinct_keys_hint = getBuildSideDistinctKeys(*join_step, optimization_settings);
    const size_t hash_table_keys_count = countHashTableKeys(*join_step);

    /// For LEFT ANTI JOIN with multiple keys, per-column NOT IN filters combined with AND are incorrect:
    /// NOT_IN(a, set_a) AND NOT_IN(b, set_b) would incorrectly drop rows where one key is in its per-column set
    /// but the full tuple has no match in the right table.
    /// Instead, wrap all keys into a single Tuple and build one NOT IN filter on the tuple for exact tuple membership check.
    const bool use_tuple_filter = check_left_does_not_contain && join_keys_build_side.size() > 1;

    /// Filter that will be applied on the probe side
    ActionsDAG filter_dag(apply_filter_node->step->getOutputHeader()->getColumnsWithTypeAndName(), false);
    String filter_column_name;

    if (use_tuple_filter)
    {
        auto id = make_id(0);
        const String filter_name = id.name;
        auto tuple_type = make_intrusive<DataTypeTuple>(common_types);
        FunctionOverloadResolverPtr tuple_func = std::make_shared<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionTuple>());

        /// Build side: compute tuple(key1, key2, ...) and build a single runtime filter on the tuple column.
        /// The tuple column is a temporary column that must be stripped before the join step sees the right-side header.
        {
            /// Remember the original header before adding the tuple column
            auto original_build_header = build_filter_node->step->getOutputHeader();

            ActionsDAG build_tuple_dag(build_filter_node->step->getOutputHeader()->getColumnsWithTypeAndName(), false);
            const auto & tuple_node = addTupleOfKeys(build_tuple_dag, join_keys_build_side, common_types, tuple_func);
            const String tuple_column_name = tuple_node.result_name;
            build_tuple_dag.addOrReplaceInOutputs(tuple_node);

            makeExpressionNodeOnTopOf(*build_filter_node, std::move(build_tuple_dag), nodes, makeDescription("Calculate right join key tuple"));

            LOG_TRACE(getLogger("joinRuntimeFilter"), "Runtime filter '{}' will be built from tuple of right keys and applied to tuple of left keys", filter_name);

            QueryPlan::Node * new_build_filter_node = &nodes.emplace_back();
            new_build_filter_node->step = std::make_unique<BuildRuntimeFilterStep>(
                build_filter_node->step->getOutputHeader(),
                tuple_column_name,
                tuple_type,
                filter_name,
                id.key,
                RuntimeFilterBuildOptions{
                    .geometry = filter_geometry,
                    .polarity = RuntimeFilterPolarity::NotContains,
                    .track_key_range = optimization_settings.enable_join_runtime_filters_index_analysis,
                    .distinct_keys_hint = distinct_keys_hint,
                    .distinct_keys_hint_matches_filter_key = join_keys_build_side.size() == hash_table_keys_count});
            new_build_filter_node->step->setStepDescription("Build runtime join filter on key tuple", 200);
            new_build_filter_node->children = {build_filter_node};
            build_filter_node = new_build_filter_node;

            /// Strip the temporary tuple column so the join step sees only the original columns
            ActionsDAG strip_tuple_dag(build_filter_node->step->getOutputHeader()->getColumnsWithTypeAndName(), false);
            strip_tuple_dag.removeUnusedActions(original_build_header->getNames(), /*allow_remove_inputs=*/false);
            makeExpressionNodeOnTopOf(*build_filter_node, std::move(strip_tuple_dag), nodes, makeDescription("Remove temporary tuple column"));
        }

        /// Apply side: compute tuple(key1, key2, ...) and apply the filter
        {
            const auto & tuple_node = addTupleOfKeys(filter_dag, join_keys_probe_side, common_types, tuple_func);

            /// Build __applyFilter(label, tuple_node) condition directly,
            /// since the tuple node is freshly created and not yet in the DAG outputs
            const auto & filter_label_node = addRuntimeFilterLabelColumn(filter_dag, id);
            auto filter_function = FunctionFactory::instance().get("__applyFilter", /*context*/ nullptr);
            const auto & condition = filter_dag.addFunction(filter_function, {&filter_label_node, &tuple_node}, {});

            const auto * final_condition = addNullBypassForAntiJoin(filter_dag, &condition, join_keys_probe_side);
            filter_dag.addOrReplaceInOutputs(*final_condition);

            filter_column_name = final_condition->result_name;
        }
    }
    else
    {
        /// Standard per-column runtime filters (for INNER, SEMI, RIGHT, and single-key ANTI joins)
        ActionsDAG::NodeRawConstPtrs all_filter_conditions;
        auto & descriptors = join_step->getJoinOperator().shared_runtime_filter_descriptors;
        const size_t first_descriptor = descriptors.size();
        for (size_t i = 0; i < join_keys_build_side.size(); ++i)
        {
            auto id = make_id(i);

            const auto & join_key_build_side = join_keys_build_side[i];
            const auto & join_key_probe_side = join_keys_probe_side[i];
            const auto & common_type = common_types[i];

            const auto & filter_condition = addJoinKeyRuntimeFilter(
                filter_dag,
                build_filter_node,
                nodes,
                *join_step,
                id,
                join_key_probe_side,
                join_key_build_side,
                common_type,
                optimization_settings,
                filter_geometry,
                check_left_does_not_contain,
                distinct_keys_hint,
                /*distinct_keys_hint_matches_filter_key=*/hash_table_keys_count == 1);
            all_filter_conditions.push_back(
                check_left_does_not_contain ? addNullBypassForAntiJoin(filter_dag, &filter_condition, {join_key_probe_side})
                                            : &filter_condition);
        }

        /// `node.children` are replaced only below, so the estimates see the join's inputs without the runtime filter steps.
        const auto added = std::span(descriptors).subspan(first_descriptor);
        if (added.size() > 1
            && std::ranges::any_of(
                added, [](const auto & descriptor) { return descriptor.stream_bloom_filter_bytes_if_left_to_join != 0; }))
            estimatePassRatios(*node.children[0], *node.children[1], join_keys_probe_side, added, optimization_settings);

        if (all_filter_conditions.size() == 1)
        {
            filter_dag.addOrReplaceInOutputs(*all_filter_conditions.front());
            filter_column_name = all_filter_conditions.front()->result_name;
        }
        else if (all_filter_conditions.size() > 1)
        {
            FunctionOverloadResolverPtr func_builder_and = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionAnd>());

            const auto & combined_filter_condition = filter_dag.addFunction(func_builder_and, std::move(all_filter_conditions), {});
            filter_dag.addOrReplaceInOutputs(combined_filter_condition);
            filter_column_name = combined_filter_condition.result_name;
        }
    }

    QueryPlan::Node * new_apply_filter_node = &nodes.emplace_back();
    new_apply_filter_node->step = std::make_unique<FilterStep>(
        apply_filter_node->step->getOutputHeader(), std::move(filter_dag), filter_column_name, true);
    new_apply_filter_node->step->setStepDescription("Apply runtime join filter");
    new_apply_filter_node->children = {apply_filter_node};
    apply_filter_node = new_apply_filter_node;

    node.children = {apply_filter_node, build_filter_node};

    /// Remove algorithms that are not compatible with runtime filters
    std::erase_if(join_algorithms, [&](auto join_algorithm) { return !supports_runtime_filter(join_algorithm); });

    join_step->setHasRuntimeFilters();

    /// A packed long key is hashed for every row that reaches the join, so only a filter that passes mostly the rows
    /// which match saves that. A `LEFT ANTI` filter passes the misses.
    if (!check_left_does_not_contain)
        join_step->setRuntimeFilterKeepsMatchingRows();
    return true;
}

namespace
{

void collectAppliedJoinRuntimeFiltersImpl(const Stack & stack, const NameSet * delivered_filter_ids)
{
    const auto & frame = stack.back();

    auto * read_step = typeid_cast<ReadFromMergeTree *>(frame.node->step.get());
    auto * object_storage_read_step = typeid_cast<ReadFromObjectStorageStep *>(frame.node->step.get());
    if (!read_step && !object_storage_read_step)
        return;

    /// The index must not skip the rows that a stateful function sees before the filter.
    if (hasRowDependentFilters(*static_cast<const SourceStepWithFilterBase *>(frame.node->step.get())))
        return;

    auto register_filter = [delivered_filter_ids, read_step, object_storage_read_step](const RuntimeFilterIndexAnalysisDescriptor & descr)
    {
        if (delivered_filter_ids && !delivered_filter_ids->contains(descr.filter_id))
            return;
        if (read_step)
            read_step->addJoinRuntimeFilterIndexAnalysisOnDataRead(descr);
        else if (object_storage_read_step && descr.tryGetKeyColumn())
            object_storage_read_step->addJoinRuntimeFilterIndexAnalysisOnDataRead(descr);
    };

    if (delivered_filter_ids)
    {
        const auto & source_step = *static_cast<const SourceStepWithFilter *>(frame.node->step.get());
        if (const auto & prewhere_info = source_step.getPrewhereInfo())
            for (const auto & descr : findAppliedRuntimeFilters(prewhere_info->prewhere_actions, prewhere_info->prewhere_column_name))
                register_filter(descr);
    }

    /// Walk up from the reading step composing the filters through the expression steps,
    /// exactly like optimizePrimaryKeyConditionAndLimit does for the index analysis, so a
    /// renamed key resolves to its physical column and a computed one becomes a function
    /// (which then fails the bare-column check) instead of colliding with a physical
    /// column's name. Unlike that pass, nothing is attached to the step's filter and no
    /// index analysis is redone: only the applied `__applyFilter` conjuncts are registered.
    VectorWithMemoryTracking<const ActionsDAG *> expression_dags;
    for (auto iter = stack.rbegin() + 1; iter != stack.rend(); ++iter)
    {
        if (const auto * filter_step = typeid_cast<FilterStep *>(iter->node->step.get()))
        {
            if (hasRowDependentFunctions(filter_step->getExpression()))
                break;
            auto filter_dag = filter_step->getExpression().clone();
            for (auto it = expression_dags.rbegin(); it != expression_dags.rend(); ++it)
                filter_dag = ActionsDAG::merge((*it)->clone(), std::move(filter_dag));

            for (const auto & descr : findAppliedRuntimeFilters(filter_dag, filter_step->getFilterColumnName()))
                register_filter(descr);
        }
        else if (const auto * expression_step = typeid_cast<ExpressionStep *>(iter->node->step.get()))
        {
            /// Composing filters through `arrayJoin` is unsound (see optimizePrimaryKeyConditionAndLimit).
            if (expression_step->getExpression().hasArrayJoin() || hasRowDependentFunctions(expression_step->getExpression()))
                break;
            expression_dags.push_back(&expression_step->getExpression());
        }
        else
            break;
    }

    /// A re-optimized shipped plan can already hold the filters in `PREWHERE`, which the walk above does not see.
    /// `collectDeliveredJoinRuntimeFilters` scans `PREWHERE` itself and keeps only the ids that task received.
    if (!delivered_filter_ids && read_step)
    {
        if (const auto & prewhere_info = read_step->getPrewhereInfo())
            for (const auto & descr : findAppliedRuntimeFilters(prewhere_info->prewhere_actions, prewhere_info->prewhere_column_name))
                register_filter(descr);
    }
}

}

/// Collect every `__applyFilter` rendezvous key in the DAG.
static void collectRuntimeFilterKeys(const ActionsDAG & dag, UnorderedSetWithMemoryTracking<String> & keys)
{
    for (const auto & node : dag.getNodes())
    {
        if (node.type != ActionsDAG::ActionType::FUNCTION || !node.function_base
            || node.function_base->getName() != "__applyFilter" || node.children.empty())
            continue;
        const auto * label = node.children.front();
        /// `is_runtime_filter_id` is not serialized, so recognize the label by its name.
        if (!label->column || !isColumnConst(*label->column) || !isString(label->result_type)
            || !label->result_name.starts_with(runtime_filter_name_prefix))
            continue;
        keys.emplace(String(label->column->getDataAt(0)));
    }
}

static void collectRuntimeFilterKeys(const IQueryPlanStep & step, UnorderedSetWithMemoryTracking<String> & keys)
{
    if (const auto * expression_step = typeid_cast<const ExpressionStep *>(&step))
        collectRuntimeFilterKeys(expression_step->getExpression(), keys);
    else if (const auto * filter_step = typeid_cast<const FilterStep *>(&step))
        collectRuntimeFilterKeys(filter_step->getExpression(), keys);
    else if (const auto * source_step = dynamic_cast<const SourceStepWithFilterBase *>(&step))
    {
        if (const auto & prewhere_info = source_step->getPrewhereInfo())
            collectRuntimeFilterKeys(prewhere_info->prewhere_actions, keys);
    }
}

bool pairJoinRuntimeFilters(QueryPlan::Node & root, bool allow_pairing, bool track_key_range)
{
    /// Keep a local build only beside an optimized join whose probe subtree uses the same unique key.
    /// Make all other deserialized local builds inert so normal optimization can rebuild them if needed.
    /// Exchange builds are never paired, but count toward key uniqueness.
    VectorWithMemoryTracking<QueryPlan::Node *> join_nodes;
    VectorWithMemoryTracking<BuildRuntimeFilterStep *> steps_to_pair;
    UnorderedMapWithMemoryTracking<String, size_t> build_steps_per_key;
    for (VectorWithMemoryTracking<QueryPlan::Node *> stack{&root}; !stack.empty();)
    {
        auto * node = stack.back();
        stack.pop_back();
        stack.insert(stack.end(), node->children.begin(), node->children.end());
        if (auto * build_step = typeid_cast<BuildRuntimeFilterStep *>(node->step.get()); build_step && !build_step->getFilterKey().empty())
        {
            ++build_steps_per_key[build_step->getFilterKey()];
            if (build_step->needsPairing())
                steps_to_pair.push_back(build_step);
        }
        else if (auto * join_step = typeid_cast<JoinStepLogical *>(node->step.get());
                 allow_pairing && join_step && join_step->isOptimized() && node->children.size() == 2)
            join_nodes.push_back(node);
    }

    bool kept_any = false;
    for (auto * node : join_nodes)
    {
        auto candidates = getBuildStepChain(node->children[1]);
        std::erase_if(candidates, [&](const BuildRuntimeFilterStep * build_step)
        {
            return !build_step->needsPairing() || build_steps_per_key[build_step->getFilterKey()] != 1;
        });
        if (candidates.empty())
            continue;

        UnorderedSetWithMemoryTracking<String> probe_keys;
        for (VectorWithMemoryTracking<const QueryPlan::Node *> stack{node->children[0]}; !stack.empty();)
        {
            const auto * probe_node = stack.back();
            stack.pop_back();
            stack.insert(stack.end(), probe_node->children.begin(), probe_node->children.end());
            collectRuntimeFilterKeys(*probe_node->step, probe_keys);
        }

        auto & join_step = typeid_cast<JoinStepLogical &>(*node->step);
        for (auto * build_step : candidates)
        {
            if (!probe_keys.contains(build_step->getFilterKey()))
                continue;

            /// Restore state that is not serialized with the build step.
            auto & descriptors = join_step.getJoinOperator().shared_runtime_filter_descriptors;
            if (join_step.getJoinSettings().join_runtime_filter_from_fixed_hash_table
                && build_step->allowsNotExactFilter()
                && !std::ranges::contains(descriptors, build_step->getFilterKey(), &SharedRuntimeFilterDescriptor::filter_key))
                descriptors.push_back(SharedRuntimeFilterDescriptor{
                    .filter_key = build_step->getFilterKey(),
                    .build_key_name = build_step->getFilterColumnName(),
                    .common_type = build_step->getFilterColumnType(),
                    .filter_type = build_step->getFilterColumnType()});
            if (track_key_range)
                build_step->enableKeyRangeTracking();

            build_step->finishPairing(/*keep_key=*/true);
            kept_any = true;
        }
    }

    for (auto * build_step : steps_to_pair)
        if (build_step->needsPairing())
            build_step->finishPairing(/*keep_key=*/false);
    return kept_any;
}

void collectAppliedJoinRuntimeFilters(const Stack & stack)
{
    collectAppliedJoinRuntimeFiltersImpl(stack, nullptr);
}

void collectDeliveredJoinRuntimeFilters(QueryPlan::Node & root, const NameSet & delivered_filter_ids)
{
    Stack stack;
    traverseQueryPlan(stack, root, [&](auto &) { collectAppliedJoinRuntimeFiltersImpl(stack, &delivered_filter_ids); });
}

void markRuntimeFiltersCheckingProbedRows(QueryPlan::Node & node)
{
    auto * join_step = typeid_cast<JoinStepLogical *>(node.step.get());
    if (!join_step)
        return;

    auto & descriptors = join_step->getJoinOperator().shared_runtime_filter_descriptors;
    if (std::ranges::none_of(
            descriptors, [](const auto & descriptor) { return descriptor.stream_bloom_filter_bytes_if_left_to_join != 0; }))
        return;

    /// A copy pushed below a join or aggregation can check rows that never reach the probe.
    UnorderedSetWithMemoryTracking<std::string_view> keys_at_join_input;
    UnorderedSetWithMemoryTracking<std::string_view> keys_below;
    VectorWithMemoryTracking<std::pair<const QueryPlan::Node *, bool>> pending{{node.children.front(), true}};
    while (!pending.empty())
    {
        const auto [current, at_join_input] = pending.back();
        pending.pop_back();

        const auto * step = current->step.get();
        const ActionsDAG * dag = nullptr;
        if (const auto * filter_step = typeid_cast<const FilterStep *>(step))
            dag = &filter_step->getExpression();
        else if (const auto * expression_step = typeid_cast<const ExpressionStep *>(step))
            dag = &expression_step->getExpression();
        const bool passes_rows_on = dag ? !dag->hasArrayJoin() : typeid_cast<const UnionStep *>(step) != nullptr;

        if (dag)
        {
            auto & keys = at_join_input ? keys_at_join_input : keys_below;
            for (const auto & [_, filter_key] : findApplyFilterCalls(*dag))
                keys.emplace(filter_key);
        }

        for (const auto * child : current->children)
            pending.emplace_back(child, at_join_input && passes_rows_on);
    }

    for (auto & descriptor : descriptors)
        descriptor.checks_probed_rows = keys_at_join_input.contains(descriptor.filter_key) && !keys_below.contains(descriptor.filter_key);
}

}

}
