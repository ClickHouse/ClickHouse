#pragma once

#include <Processors/Merges/IMergingTransform.h>
#include <Processors/Merges/Algorithms/AggregatingSortedAlgorithm.h>

namespace ProfileEvents
{
    extern const Event AggregatingSortedMilliseconds;
}

namespace DB
{

class ColumnAggregateFunction;

/// Implementation of IMergingTransform via AggregatingSortedAlgorithm.
class AggregatingSortedTransform final : public IMergingTransform<AggregatingSortedAlgorithm>
{
public:
    AggregatingSortedTransform(
        SharedHeader header,
        size_t num_inputs,
        PositionalSortDescription description_,
        size_t max_block_size_rows,
        size_t max_block_size_bytes,
        std::optional<size_t> max_dynamic_subcolumns_,
        bool allow_tuple_element_aggregation,
        UInt64 limit_ = 0)
        : IMergingTransform(
            num_inputs, header, header, /*have_all_inputs_=*/ true, /*limit_hint_=*/ limit_, /*always_read_till_end_=*/ false,
            header,
            num_inputs,
            std::move(description_),
            max_block_size_rows,
            max_block_size_bytes,
            max_dynamic_subcolumns_,
            allow_tuple_element_aggregation,
            limit_)
    {
    }

    String getName() const override { return "AggregatingSortedTransform"; }

    void onFinish() override
    {
        logMergedStats(ProfileEvents::AggregatingSortedMilliseconds, "Aggregated sorted", getLogger("AggregatingSortedTransform"));
    }
};

}
