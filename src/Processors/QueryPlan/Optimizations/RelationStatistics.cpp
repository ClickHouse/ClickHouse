#include <Processors/QueryPlan/Optimizations/RelationStatistics.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <algorithm>
#include <limits>

#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>

namespace DB::QueryPlanOptimizations
{

ColumnStats makeGroupingKeyStats(const ColumnStats & input, const RelationStats & input_relation)
{
    ColumnStats result = input;
    result.null_fraction.reset();
    if (input_relation.estimated_rows && result.num_distinct_values > *input_relation.estimated_rows)
    {
        result.num_distinct_values = *input_relation.estimated_rows;
        if (!input_relation.exactRows())
            result.ndv_provenance.add(EstimatedRowCountClamp);
    }
    return result;
}

void keepOnlyEnclosingValueRange(ColumnStats & stats)
{
    if (stats.valueRange(ValueRangeGuarantee::Superset))
        return;
    stats.min_value.reset();
    stats.max_value.reset();
}

void keepOnlyEnclosingValueRanges(UnorderedMapWithMemoryTracking<String, ColumnStats> & column_stats)
{
    for (auto & [_, stats] : column_stats)
        keepOnlyEnclosingValueRange(stats);
}

void updateJoinKeyDistinctCounts(
    ColumnStats & left_stats,
    ColumnStats & right_stats,
    JoinKind kind,
    JoinStrictness strictness)
{
    bool update_left = false;
    bool update_right = false;
    if (strictness == JoinStrictness::Semi)
    {
        /// Only the output side is filtered to matching keys; the other side is not in the output.
        update_left = kind == JoinKind::Left;
        update_right = kind == JoinKind::Right;
    }
    else if (strictness != JoinStrictness::Anti)
    {
        /// An outer join preserves the named side, so only the non-preserved side can lose key values.
        update_left = kind == JoinKind::Inner || kind == JoinKind::Right
            || kind == JoinKind::Cross || kind == JoinKind::Comma;
        update_right = kind == JoinKind::Inner || kind == JoinKind::Left
            || kind == JoinKind::Cross || kind == JoinKind::Comma;
    }

    const UInt64 minimum = std::min(left_stats.num_distinct_values, right_stats.num_distinct_values);
    /// A minimum that is not known - estimated from metadata or guessed (`ColumnStatsOrigin::SyntheticFallback`) -
    /// stays marked as such on the updated side, so that the estimate of a join on this key still takes the row count
    /// of the relation along with it, see `KeyDistinctValues`. When both are equal, either may be the one not known;
    /// its origin is taken then, as it only makes that estimate more conservative. An estimate from metadata takes
    /// precedence, as it is the one that makes `KeyDistinctValues` take the row counts.
    const auto has_minimum_of_origin = [&](const ColumnStats & stats, ColumnStatsOrigin origin)
    {
        return minimum > 0 && stats.num_distinct_values == minimum && stats.ndv_provenance.origin == origin;
    };
    const bool minimum_from_metadata = has_minimum_of_origin(left_stats, ColumnStatsOrigin::EstimatedFromMetadata)
        || has_minimum_of_origin(right_stats, ColumnStatsOrigin::EstimatedFromMetadata);
    const bool minimum_guessed = has_minimum_of_origin(left_stats, ColumnStatsOrigin::SyntheticFallback)
        || has_minimum_of_origin(right_stats, ColumnStatsOrigin::SyntheticFallback);

    const auto update = [&](ColumnStats & stats)
    {
        stats.num_distinct_values = minimum;
        if (minimum_from_metadata)
            stats.ndv_provenance.origin = ColumnStatsOrigin::EstimatedFromMetadata;
        else if (minimum_guessed && stats.ndv_provenance.origin != ColumnStatsOrigin::EstimatedFromMetadata)
            stats.ndv_provenance.origin = ColumnStatsOrigin::SyntheticFallback;
    };
    if (update_left)
        update(left_stats);
    if (update_right)
        update(right_stats);
}

void remapColumnStats(UnorderedMapWithMemoryTracking<String, ColumnStats> & mapped, const ActionsDAG & actions)
{
    /// Column statistics are usually absent; do not pay for a full lineage walk of the
    /// `ActionsDAG` when there is nothing to remap.
    if (mapped.empty())
        return;

    UnorderedMapWithMemoryTracking<String, ColumnStats> original;
    original.swap(mapped);

    const auto lineage = traceActionsDAGLineage(actions);
    const auto & inputs = actions.getInputs();
    const auto & outputs = actions.getOutputs();
    for (const auto & output_lineage : lineage)
    {
        if (!output_lineage.input)
            continue;

        const auto stats_it = original.find(inputs[output_lineage.input->input_position]->result_name);
        if (stats_it == original.end())
            continue;

        ColumnStats stats = stats_it->second;
        /// Add the offset, guarding against overflow when the source NDV is near the maximum.
        if (stats.num_distinct_values <= std::numeric_limits<UInt64>::max() - output_lineage.input->ndv_delta)
            stats.num_distinct_values += output_lineage.input->ndv_delta;
        if (output_lineage.input->kind == ActionsDAGLineageKind::DistinctValuesBound)
        {
            /// The measured range does not describe the values of a function that may change them (e.g. `negate(k)`),
            /// and `NDVBoundExpression` keeps no value-range guarantee, so this clears the range. The NULL fraction
            /// stays with its provenance: a `CAST` can turn NULL rows into values, which the provenance records.
            stats.addTransformation(NDVBoundExpression);
            keepOnlyEnclosingValueRange(stats);
        }
        /// A hop that changes the type (e.g. `toString(k)`) changes the value bytes, so drop the
        /// width to unknown.
        if (!output_lineage.input->preserves_width)
            stats.avg_bytes = 0;
        mapped[outputs[output_lineage.output_position]->result_name] = stats;
    }
}

UInt64 toUInt64Saturating(Float64 estimate)
{
    if (!(estimate > 0))
        return 0;
    if (estimate >= static_cast<Float64>(std::numeric_limits<UInt64>::max()))
        return std::numeric_limits<UInt64>::max();
    return static_cast<UInt64>(estimate);
}

}
