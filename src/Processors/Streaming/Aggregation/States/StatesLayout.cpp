#include <Processors/Streaming/Aggregation/States/StatesLayout.h>

#include <AggregateFunctions/IAggregateFunction.h>

#include <algorithm>

namespace DB
{

namespace
{

VectorWithMemoryTracking<size_t> calculateStateOffsets(const AggregateDescriptions & aggregates)
{
    VectorWithMemoryTracking<size_t> offsets;
    size_t offset = 0;

    for (const auto & aggregate : aggregates)
    {
        const size_t alignment = aggregate.function->alignOfData();
        offset = (offset + alignment - 1) / alignment * alignment;
        offsets.push_back(offset);
        offset += aggregate.function->sizeOfData();
    }

    return offsets;
}

size_t calculateSize(const AggregateDescriptions & aggregates, const VectorWithMemoryTracking<size_t> & state_offsets)
{
    const size_t states_size = aggregates.empty() ? 0 : state_offsets.back() + aggregates.back().function->sizeOfData();
    return std::max<size_t>(states_size, 1);
}

size_t calculateAlignment(const AggregateDescriptions & aggregates)
{
    size_t alignment = 1;
    for (const auto & aggregate : aggregates)
        alignment = std::max(alignment, aggregate.function->alignOfData());

    return alignment;
}

}

StatesLayout StatesLayout::create(const AggregateDescriptions & aggregates)
{
    auto state_offsets = calculateStateOffsets(aggregates);
    auto size = calculateSize(aggregates, state_offsets);
    auto alignment = calculateAlignment(aggregates);

    return StatesLayout{
        std::move(size),
        std::move(alignment),
        std::move(state_offsets),
    };
}

}
