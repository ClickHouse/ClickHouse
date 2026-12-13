#include <GPU/GroupByStrategy.h>

#include <GPU/CucoGroupBy.cuh>
#include <GPU/CudfGroupBy.cuh>

#include <base/defines.h>

namespace DB::GPU
{

GroupByMethod chooseGroupByMethod(
    GPUSpan<GPUElementType> keys,
    GPUSpan<GPUElementType> values,
    GPUSpan<GPUGroupByAggregate> aggregates,
    bool in_order,
    bool allow_hash_table)
{
    if (in_order)
        return GroupByMethod::InOrder;
    if (allow_hash_table && CucoGroupBy::canGroup(keys, values, aggregates))
        return GroupByMethod::HashTable;
    return GroupByMethod::Buckets;
}

bool canGroupBy(
    GroupByMethod method, GPUSpan<GPUElementType> keys, GPUSpan<GPUElementType> values, GPUSpan<GPUGroupByAggregate> aggregates)
{
    switch (method)
    {
        case GroupByMethod::InOrder:
            return !keys.empty();
        case GroupByMethod::HashTable:
            return CucoGroupBy::canGroup(keys, values, aggregates);
        case GroupByMethod::Buckets:
            return true;
    }
    UNREACHABLE();
}

const char * toString(GroupByMethod method)
{
    switch (method)
    {
        case GroupByMethod::InOrder:
            return "in the order of the keys";
        case GroupByMethod::HashTable:
            return "one hash table";
        case GroupByMethod::Buckets:
            return "by buckets";
    }
    UNREACHABLE();
}

std::unique_ptr<IGroupByStrategy> makeGroupByStrategy(
    GPUSpan<GPUElementType> keys, GPUSpan<GPUElementType> values, GPUSpan<GPUGroupByAggregate> aggregates, const GroupByOptions & options)
{
    switch (options.method)
    {
        case GroupByMethod::InOrder:
            return std::make_unique<CudfSortedGroupBy>(keys, values, aggregates, options.num_lanes);
        case GroupByMethod::HashTable:
            return std::make_unique<CucoGroupBy>(
                keys, values, aggregates, options.expected_groups, options.num_lanes, options.num_part_streams, options.stream);
        case GroupByMethod::Buckets:
            return std::make_unique<CudfGroupBy>(keys, values, aggregates, options.num_lanes, options.num_part_streams);
    }
    UNREACHABLE();
}
}
