#include <Processors/Streaming/Aggregation/StreamingAggregationParams.h>

#include <AggregateFunctions/IAggregateFunction.h>

#include <DataTypes/DataTypeAggregateFunction.h>

#include <Core/Settings.h>

#include <ranges>

namespace DB
{

namespace Setting
{
    extern const SettingsNonZeroUInt64 max_block_size;
    extern const SettingsUInt64 max_rows_to_group_by;
}

namespace
{

Block makeStatesHeader(const Block & input_header, const Names & keys, const AggregateDescriptions & aggregates)
{
    Block header;

    for (const auto & key : keys)
    {
        const auto & column = input_header.getByName(key);
        header.insert({column.type->createColumn(), column.type, column.name});
    }

    for (const auto & aggregate : aggregates)
    {
        const auto argument_types = aggregate.argument_names
            | std::views::transform([&](const String & name) { return input_header.getByName(name).type; })
            | std::ranges::to<DataTypes>();

        const DataTypePtr state_type = make_intrusive<DataTypeAggregateFunction>(aggregate.function, argument_types, aggregate.parameters);
        header.insert({state_type->createColumn(), state_type, aggregate.column_name});
    }

    return header;
}

Block makeFinalizedHeader(const Block & input_header, const Names & keys, const AggregateDescriptions & aggregates)
{
    Block header;

    for (const auto & key : keys)
    {
        const auto & column = input_header.getByName(key);
        header.insert({column.type->createColumn(), column.type, column.name});
    }

    for (const auto & aggregate : aggregates)
    {
        const auto value_type = aggregate.function->getResultType();
        header.insert({value_type->createColumn(), value_type, aggregate.column_name});
    }

    return header;
}

VectorWithMemoryTracking<size_t> findPositions(const Block & header, const Names & names)
{
    return names
        | std::views::transform([&](const String & name) { return header.getPositionByName(name); })
        | std::ranges::to<VectorWithMemoryTracking<size_t>>();
}

VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> findArgumentPositions(const Block & header, const AggregateDescriptions & aggregates)
{
    return aggregates
        | std::views::transform([&](const AggregateDescription & aggregate) { return findPositions(header, aggregate.argument_names); })
        | std::ranges::to<VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>>>();
}

}

StreamingAggregationParams StreamingAggregationParams::create(Block input_header, Names keys, AggregateDescriptions aggregates, const Settings & settings)
{
    auto states_header = makeStatesHeader(input_header, keys, aggregates);
    auto finalized_header = makeFinalizedHeader(input_header, keys, aggregates);
    auto key_positions = findPositions(input_header, keys);
    auto states_key_positions = findPositions(states_header, keys);
    auto argument_positions = findArgumentPositions(input_header, aggregates);
    auto states_layout = StatesLayout::create(aggregates);
    auto max_rows_to_group_by = settings[Setting::max_rows_to_group_by];
    auto max_block_size = settings[Setting::max_block_size];

    return StreamingAggregationParams{
        std::move(input_header),
        std::move(states_header),
        std::move(finalized_header),
        std::move(max_rows_to_group_by),
        std::move(max_block_size),
        std::move(keys),
        std::move(key_positions),
        std::move(states_key_positions),
        std::move(aggregates),
        std::move(argument_positions),
        std::move(states_layout),
    };
}

}
