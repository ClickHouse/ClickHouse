#pragma once

#include "config.h"

#if USE_GPU

#include <GPU/GPUTypes.cuh>

#include <Interpreters/HashTablesStatistics.h>
#include <Processors/QueryPlan/ITransformingStep.h>

#include <optional>
#include <vector>

namespace DB
{

/** A `GROUP BY` on the device, as `AggregatingStep` on the CPU of final values: one row per group, of the keys and then the
  * result of each aggregate, in the header it is given. Without keys, the rows are one group, and with `result_over_no_rows`
  * it is one row also where no row came.
  *
  * As `AggregatingStep` on the CPU, each of a few streams aggregates the rows of the chunks it takes into groups of its own,
  * through `CudfGroupBy`, split into buckets by a hash of the keys, and once all are done, each bucket of the groups of all
  * of them is merged on its own, as the buckets of a two-level aggregation are.
  *
  * Or else, with keys of integers, at most 8 bytes together, and aggregates `CucoGroupBy` takes, all the streams add their rows
  * to one hash table on the device at once, which the first merge finalizes, and each merge emits a slice of its groups.
  */
class GPUAggregatingStep : public ITransformingStep
{
public:
    /// Of a column of the input, or of none for a `count`.
    struct Aggregate
    {
        GPU::GPUAggregationKind aggregation;
        std::optional<String> argument;
        /// The aggregate as the plan names it.
        String description;
    };

    GPUAggregatingStep(
        SharedHeader input_header_,
        SharedHeader output_header_,
        Names keys_,
        std::vector<Aggregate> aggregates_,
        std::optional<Columns> result_over_no_rows_,
        StatsCollectingParams stats_collecting_params_ = {},
        bool use_hash_table_ = true);

    String getName() const override { return "GPUAggregating"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

    void describeActions(FormatSettings & format_settings) const override;
    void describeActions(JSONBuilder::JSONMap & map) const override;

    /// What `CudfGroupBy` groups: the element types of the keys, of each column an aggregate is of, once, and the
    /// aggregates of them; and where in the input the keys and those columns are.
    struct Layout
    {
        std::vector<size_t> key_positions;
        std::vector<GPU::GPUElementType> key_types;
        std::vector<size_t> value_positions;
        std::vector<GPU::GPUElementType> value_types;
        std::vector<GPU::GPUGroupByAggregate> aggregates;
    };

private:
    /// The output is the aggregation's, which the input does not change.
    void updateOutputHeader() override { }

    const Names keys;
    const std::vector<Aggregate> aggregates;
    /// Of an aggregation without keys, the row it emits where no row is aggregated: none under
    /// `empty_result_for_aggregation_by_empty_set`.
    const std::optional<Columns> result_over_no_rows;
    /// Of the aggregation this one replaces: the groups of a hash table are remembered by its key, see `GPUGroupByEntry`.
    const StatsCollectingParams stats_collecting_params;
    /// Whether keys `CucoGroupBy` takes go into its hash table: `gpu_aggregation_hash_table`.
    const bool use_hash_table;
    Layout layout;
};

}

#endif
