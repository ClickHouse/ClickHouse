#include <Interpreters/Cache/PartialAggregateCacheQueryHash.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Interpreters/Cache/PartialAggregateCache.h>
#include <Core/Settings.h>
#include <Core/SettingsEnums.h>
#include <Common/FieldVisitorHash.h>
#include <Common/FieldVisitorToString.h>
#include <Common/SipHash.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>

#include <algorithm>
#include <vector>

namespace DB
{

namespace Setting
{
extern const SettingsBool use_partial_aggregate_cache;
}

namespace
{

template <typename Predicate>
bool nodeHasStep(const QueryPlan::Node * node, const Predicate & predicate)
{
    if (!node)
        return false;

    if (predicate(*node->step))
        return true;

    for (const QueryPlan::Node * child : node->children)
    {
        if (nodeHasStep(child, predicate))
            return true;
    }

    return false;
}

/// `SipHash::update(String)` appends raw bytes without a boundary, so `sum(a), count()` would hash the same as
/// `sum(acount)`. Prefix every string with its length.
void updateHashWithString(SipHash & hash, const String & str)
{
    hash.update(str.size());
    hash.update(str);
}

}

bool planHasArrayJoinStep(const QueryPlan & query_plan)
{
    return nodeHasStep(query_plan.getRootNode(), [](const IQueryPlanStep & step) { return typeid_cast<const ArrayJoinStep *>(&step) != nullptr; });
}

namespace
{

void collectAggregatingNodes(const QueryPlan::Node * node, std::vector<const QueryPlan::Node *> & out)
{
    if (!node)
        return;
    if (typeid_cast<const AggregatingStep *>(node->step.get()))
        out.push_back(node);
    for (const QueryPlan::Node * child : node->children)
        collectAggregatingNodes(child, out);
}

size_t countReadsFromMergeTree(const QueryPlan::Node * node)
{
    if (!node)
        return 0;
    size_t count = typeid_cast<const ReadFromMergeTree *>(node->step.get()) ? 1 : 0;
    for (const QueryPlan::Node * child : node->children)
        count += countReadsFromMergeTree(child);
    return count;
}

}

bool planCanConsumePartialAggregatePlanHits(const QueryPlan & query_plan, bool optimize_uniq_exact_radix_partitioning)
{
    std::vector<const QueryPlan::Node *> aggregating_nodes;
    collectAggregatingNodes(query_plan.getRootNode(), aggregating_nodes);
    if (aggregating_nodes.size() != 1)
        return false;

    const auto & aggregating_step = typeid_cast<const AggregatingStep &>(*aggregating_nodes.front()->step);
    if (aggregating_step.getParams().top_k.has_value() || aggregating_step.inOrder())
        return false;

    /// The radix partitioned `uniqExact` and the in-order `uniqExact` replace `AggregatingTransform` and do not
    /// consume the hit chunks. The same condition as in `AggregatingStep::transformPipeline`.
    if (aggregating_step.canUseRadixUniqExact() && (optimize_uniq_exact_radix_partitioning || aggregating_step.hasUniqExactInOrder()))
        return false;

    /// Every probing read must feed this aggregation: a read in another branch of the plan (e.g. the raw arm of
    /// `SELECT k, sum(v) FROM t GROUP BY k UNION ALL SELECT k, v FROM t`) would replace its rows with hit chunks
    /// that nothing consumes.
    return countReadsFromMergeTree(query_plan.getRootNode()) == countReadsFromMergeTree(aggregating_nodes.front());
}

std::optional<IASTHash> computePartialAggregateCacheQueryHash(
    const PartialAggregateCachePtr & cache,
    const Aggregator::Params & params,
    bool group_by_use_nulls,
    bool has_sort_description_for_merging,
    const Names * grouping_set_missing_keys,
    std::optional<size_t> grouping_set_index)
{
    if (has_sort_description_for_merging || !cache)
        return std::nullopt;

    /// The GROUP BY top-K heap (`enable_group_by_top_k_optimization`) skips the keys of a part that are beyond
    /// the boundary derived from the rows of other parts, so the state of a part depends on the whole part set
    /// and cannot be keyed by the part identity alone. See `planCanConsumePartialAggregatePlanHits`.
    if (params.top_k)
        return std::nullopt;

    const bool partial_cache_is_compatible_with_group_by_limits
        = params.max_rows_to_group_by == 0 || params.group_by_overflow_mode == OverflowMode::THROW;
    if (!partial_cache_is_compatible_with_group_by_limits)
        return std::nullopt;

    /// The states of the parts are merged in an order of the cache, not in the order of the rows, so a function
    /// whose state must receive its rows in order (e.g. `deltaSum`) would give a wrong result. The factory gives
    /// a combinator the properties of its nested function, and -Merge the properties of the function of its states.
    for (const auto & aggregate : params.aggregates)
    {
        const auto properties = AggregateFunctionFactory::instance().tryGetProperties(
            aggregate.function->getName(), NullsAction::EMPTY, aggregate.function->getArgumentTypes());
        if (properties && properties->requires_ordered_rows_per_state)
            return std::nullopt;
    }

    const UInt64 semantic_query_key = params.query_semantic_hash_for_partial_cache;
    if (semantic_query_key == 0)
        return std::nullopt;

    const bool grouping_set_tail = grouping_set_missing_keys != nullptr || grouping_set_index.has_value();
    if (grouping_set_tail && (grouping_set_missing_keys == nullptr || !grouping_set_index.has_value()))
        return std::nullopt;

    SipHash hash;
    hash.update(semantic_query_key);
    hash.update(static_cast<UInt8>(group_by_use_nulls));
    hash.update(static_cast<UInt8>(params.serialize_string_with_zero_byte));
    hash.update(static_cast<UInt8>(params.overflow_row));
    hash.update(static_cast<UInt8>(params.group_by_overflow_mode));
    hash.update(params.max_rows_to_group_by);
    hash.update(params.keys.size());
    for (const auto & key : params.keys)
        updateHashWithString(hash, key);
    hash.update(params.aggregates.size());
    for (const auto & aggregate : params.aggregates)
    {
        updateHashWithString(hash, aggregate.function->getName());
        hash.update(aggregate.parameters.size());
        for (const auto & parameter : aggregate.parameters)
        {
            /// `FieldVisitorHash` hashes the type and the raw value of a decimal but not its scale, so
            /// `toDecimal32(5, 0)` and `toDecimal32(0.5, 1)` would hash the same. The textual form includes the
            /// scale, also for decimals nested in arrays, tuples and maps.
            applyVisitor(FieldVisitorHash(hash), parameter);
            updateHashWithString(hash, applyVisitor(FieldVisitorToString(), parameter));
        }
        hash.update(aggregate.argument_names.size());
        for (const auto & arg : aggregate.argument_names)
            updateHashWithString(hash, arg);
    }

    if (grouping_set_missing_keys)
    {
        Names missing_sorted = *grouping_set_missing_keys;
        std::sort(missing_sorted.begin(), missing_sorted.end());
        hash.update(missing_sorted.size());
        for (const auto & k : missing_sorted)
            updateHashWithString(hash, k);
        hash.update(static_cast<UInt64>(*grouping_set_index));
    }

    return getSipHash128AsPair(hash);
}

std::optional<IASTHash> tryComputePartialAggregateCacheQueryHash(
    const Settings & settings,
    const PartialAggregateCachePtr & cache,
    const Aggregator::Params & params,
    bool group_by_use_nulls,
    bool has_sort_description_for_merging)
{
    if (!settings[Setting::use_partial_aggregate_cache])
        return std::nullopt;
    return computePartialAggregateCacheQueryHash(
        cache,
        params,
        group_by_use_nulls,
        has_sort_description_for_merging,
        nullptr,
        std::nullopt);
}

}
