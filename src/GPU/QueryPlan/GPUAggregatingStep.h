#pragma once

#include "config.h"

#if USE_GPU

#include <GPU/GPUTypes.cuh>

#include <GPU/QueryPlan/GPUGroupsStatistics.h>
#include <Processors/QueryPlan/ITransformingStep.h>

#include <optional>
#include <vector>

namespace DB
{

/** A `GROUP BY` on the device, as `AggregatingStep` on the CPU of final values: one row per group, of the keys and then the
  * result of each aggregate, in the header it is given. Without keys, the rows are one group, and with `result_over_no_rows`
  * it is one row also where no row came.
  *
  * As `AggregatingStep` on the CPU, a few streams add the rows of the chunks they take to the groups of the step, a
  * `GPU::IGroupByStrategy`, and once all are done, its parts are finalized each on its own. `GPU::makeGroupByStrategy`
  * chooses how. Of an input in order, each stream emits the groups of each batch as soon as it is grouped instead, and
  * the last one done the groups at the ends of the batches.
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
        GPUGroupsStatistics statistics_ = {},
        bool use_hash_table_ = true,
        bool in_order_ = false);

    String getName() const override { return "GPUAggregating"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

    void describeActions(FormatSettings & format_settings) const override;
    void describeActions(JSONBuilder::JSONMap & map) const override;

    /// What the `GROUP BY` groups: the element types of the keys, of each column an aggregate is of, once, and the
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
    /// Of the aggregation this one replaces, by its key.
    const GPUGroupsStatistics statistics;
    /// See `GPU::GroupByOptions::allow_hash_table`.
    const bool use_hash_table;
    /// Whether the input comes in batches sorted by the keys, of which no two have a key in common but at their ends, see
    /// `GPU::CudfSortedGroupBy`: of parts sorted by the keys, of ranges of them that do not overlap.
    const bool in_order;
    Layout layout;
};

}

#endif
