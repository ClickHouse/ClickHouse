#include <GPU/IGroupByStrategy.cuh>

#include <GPU/CucoGroupBy.cuh>
#include <GPU/CudfGroupBy.cuh>

namespace DB::GPU
{

IGroupByStrategy * makeGroupByStrategy(
    GPUSpan<GPUElementType> keys, GPUSpan<GPUElementType> values, GPUSpan<GPUGroupByAggregate> aggregates, const GroupByOptions & options)
{
    if (options.allow_hash_table && CucoGroupBy::canGroup(keys, values, aggregates))
        return new CucoGroupBy(
            keys, values, aggregates, options.expected_groups, options.num_lanes, options.num_buckets, options.stream);
    return new CudfGroupBy(keys, values, aggregates, options.num_lanes, options.num_buckets);
}

}
