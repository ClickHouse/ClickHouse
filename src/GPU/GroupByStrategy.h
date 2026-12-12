#pragma once

#include <GPU/IGroupByStrategy.cuh>

#include <cuda/stream_ref>

#include <memory>

namespace DB::GPU
{

/// How a `GROUP BY` on the device groups, of which strategy.
enum class GroupByMethod : uint8_t
{
    /// Of batches sorted by the keys, of which no two have a key in common but at their ends: of parts sorted by the keys,
    /// of ranges of them that do not overlap. The groups of each batch are finished at once, see `CudfSortedGroupBy`.
    InOrder,
    /// In one hash table of all the lanes, see `CucoGroupBy`.
    HashTable,
    /// Of each lane apart, merged by buckets of a hash of the keys, see `CudfGroupBy`.
    Buckets,
};

/// Of batches in order, `InOrder`; else `HashTable` where it is allowed, `gpu_aggregation_hash_table`, and takes the keys
/// and aggregates; else `Buckets`.
GroupByMethod chooseGroupByMethod(
    GPUSpan<GPUElementType> keys,
    GPUSpan<GPUElementType> values,
    GPUSpan<GPUGroupByAggregate> aggregates,
    bool in_order,
    bool allow_hash_table);

/// Whether `method` groups these keys and aggregates.
bool canGroupBy(
    GroupByMethod method, GPUSpan<GPUElementType> keys, GPUSpan<GPUElementType> values, GPUSpan<GPUGroupByAggregate> aggregates);

const char * toString(GroupByMethod method);

/// What a step knows of its `GROUP BY` that the choice of a strategy for it takes.
struct GroupByOptions
{
    size_t num_lanes = 1;
    /// The streams after the step, which finalize parts of the groups at once: as many parts as `CudfGroupBy` splits the
    /// groups of each lane into by a hash of the keys, for each to be merged on its own.
    size_t num_part_streams = 1;
    /// Of the earlier runs of the query, or 0 where none is known.
    size_t expected_groups = 0;
    GroupByMethod method = GroupByMethod::Buckets;
    /// Of the object itself, apart from the streams of the lanes and parts: not the device's default stream.
    cuda::stream_ref stream;
};

/// The strategy of `options.method` for a `GROUP BY` of these keys and aggregates. On the side of ClickHouse, not of the
/// cuDF island, which has another standard library to return a `std::unique_ptr` with.
std::unique_ptr<IGroupByStrategy> makeGroupByStrategy(
    GPUSpan<GPUElementType> keys, GPUSpan<GPUElementType> values, GPUSpan<GPUGroupByAggregate> aggregates, const GroupByOptions & options);

}
