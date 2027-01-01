#include <Processors/QueryPlan/Streaming/Aggregation/describeStreamingAggregation.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/Streaming/Aggregation/StreamingAggregationParams.h>

#include <IO/Operators.h>

#include <Common/JSONBuilder.h>

namespace DB
{

namespace
{

void describeKeys(const Names & keys, IQueryPlanStep::FormatSettings & settings)
{
    settings.out << settings.detail_prefix << "Keys:";
    for (size_t i = 0; i < keys.size(); ++i)
        settings.out << (i == 0 ? " " : ", ") << keys[i];
    settings.out << '\n';
}

void describeKeys(const Names & keys, JSONBuilder::JSONMap & map)
{
    auto keys_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & key : keys)
        keys_array->add(key);

    map.add("Keys", std::move(keys_array));
}

void describeAggregates(const AggregateDescriptions & aggregates, IQueryPlanStep::FormatSettings & settings)
{
    if (aggregates.empty())
        return;

    settings.out << settings.detail_prefix << "Aggregates:\n";
    for (const auto & aggregate : aggregates)
        aggregate.explain(settings.out, settings.detail_prefix, 4);
}

void describeAggregates(const AggregateDescriptions & aggregates, JSONBuilder::JSONMap & map)
{
    if (aggregates.empty())
        return;

    auto aggregates_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & aggregate : aggregates)
    {
        auto aggregate_map = std::make_unique<JSONBuilder::JSONMap>();
        aggregate.explain(*aggregate_map);
        aggregates_array->add(std::move(aggregate_map));
    }

    map.add("Aggregates", std::move(aggregates_array));
}

}

void describeStreamingAggregation(const StreamingAggregationParams & params, IQueryPlanStep::FormatSettings & settings)
{
    describeKeys(params.keys, settings);
    describeAggregates(params.aggregates, settings);
}

void describeStreamingAggregation(const StreamingAggregationParams & params, JSONBuilder::JSONMap & map)
{
    describeKeys(params.keys, map);
    describeAggregates(params.aggregates, map);
}

}
