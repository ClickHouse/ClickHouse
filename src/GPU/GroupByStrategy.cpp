#include <GPU/GroupByStrategy.h>

#include <GPU/CucoGroupBy.cuh>
#include <GPU/CudfGroupBy.cuh>

namespace DB::GPU
{

std::unique_ptr<IGroupByStrategy> makeGroupByStrategy(
    GPUSpan<GPUElementType> keys, GPUSpan<GPUElementType> values, GPUSpan<GPUGroupByAggregate> aggregates, const GroupByOptions & options)
{
    if (options.in_order)
        return std::make_unique<CudfSortedGroupBy>(keys, values, aggregates, options.num_lanes);
    if (options.allow_hash_table && CucoGroupBy::canGroup(keys, values, aggregates))
        return std::make_unique<CucoGroupBy>(
            keys, values, aggregates, options.expected_groups, options.num_lanes, options.num_part_streams, options.stream);
    return std::make_unique<CudfGroupBy>(keys, values, aggregates, options.num_lanes, options.num_part_streams);
}

}
