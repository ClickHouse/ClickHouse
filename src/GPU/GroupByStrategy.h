#pragma once

#include <GPU/IGroupByStrategy.cuh>

#include <cuda/stream_ref>

#include <memory>

namespace DB::GPU
{

/// What a step knows of its `GROUP BY` that the choice of a strategy for it takes.
struct GroupByOptions
{
    size_t num_lanes = 1;
    /// The streams after the step, which finalize parts of the groups at once: as many parts as `CudfGroupBy` splits the
    /// groups of each lane into by a hash of the keys, for each to be merged on its own.
    size_t num_part_streams = 1;
    /// Of the earlier runs of the query, or 0 where none is known.
    size_t expected_groups = 0;
    /// Whether the groups may be in one hash table of all the lanes, where it takes the keys and aggregates:
    /// `gpu_aggregation_hash_table`.
    bool allow_hash_table = true;
    /// Whether the batches are sorted by the keys, of which no two have a key in common but at their ends, see
    /// `CudfSortedGroupBy`: of parts sorted by the keys, of ranges of them that do not overlap. Then no other strategy is.
    bool in_order = false;
    /// Of the object itself, apart from the streams of the lanes and parts: not the device's default stream.
    cuda::stream_ref stream;
};

/// The strategy for a `GROUP BY` of these keys and aggregates: of batches in order, groups finished batch by batch; else one
/// hash table of all the lanes where it takes them and it is allowed, else groups of each lane merged by buckets. On the side of ClickHouse, not of the cuDF island, which has another
/// standard library to return a `std::unique_ptr` with.
std::unique_ptr<IGroupByStrategy> makeGroupByStrategy(
    GPUSpan<GPUElementType> keys, GPUSpan<GPUElementType> values, GPUSpan<GPUGroupByAggregate> aggregates, const GroupByOptions & options);

}
