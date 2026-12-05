#pragma once

#include <GPU/GPUTypes.cuh>

#include <cuda/stream_ref>

namespace DB::GPU
{

/** A device `GROUP BY` of one step, which the batches of several lanes go into at once, and whose groups come out in
  * buckets, finalized each on its own, of several at once. A lane is one of the `num_lanes` the object is made for, as the
  * streams of the pipeline of a step are: one thread at a time adds its batches, in order, always on the same CUDA stream.
  * A CUDA stream may be that of several lanes, and of other work, see `GPUDevice::nextStream`. Of plain types, as both
  * ClickHouse and the cuDF island include it.
  */
class IGroupByStrategy
{
public:
    virtual ~IGroupByStrategy() = default;

    /// Leaves out the rows that `kept` leaves out. The columns and the mask must stay alive until the next batch of `lane`,
    /// or its `finishLane`.
    virtual void addBatch(
        size_t lane, GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept, cuda::stream_ref stream)
        = 0;

    /// After the last batch of `lane`: its columns may go.
    virtual void finishLane(size_t lane) = 0;

    /// Once every lane is finished: the groups of bucket `bucket`, on `stream`, which `key` and `value` view until the
    /// object goes. Every stream given must outlive the object.
    virtual size_t finalizeBucket(size_t bucket, cuda::stream_ref stream) = 0;

    virtual DeviceColumnView key(size_t bucket, size_t index) const = 0;
    virtual DeviceColumnView value(size_t bucket, size_t index) const = 0;
};

/// What a step knows of its `GROUP BY` that the choice of a strategy for it takes.
struct GroupByOptions
{
    size_t num_lanes = 1;
    size_t num_buckets = 1;
    /// Of the earlier runs of the query, or 0 where none is known.
    size_t expected_groups = 0;
    /// Whether the groups may be in one hash table of all the lanes, where it takes the keys and aggregates:
    /// `gpu_aggregation_hash_table`.
    bool allow_hash_table = true;
    /// Of the object itself, apart from the streams of the lanes and buckets: not the device's default stream.
    cuda::stream_ref stream;
};

/// The strategy for a `GROUP BY` of these keys and aggregates: one hash table of all the lanes where it takes them and it is
/// allowed, else groups of each lane merged by buckets. The caller owns it. Not a `std::unique_ptr`, which the island, of
/// libstdc++, would return otherwise than ClickHouse, of libc++, takes it.
IGroupByStrategy * makeGroupByStrategy(
    GPUSpan<GPUElementType> keys, GPUSpan<GPUElementType> values, GPUSpan<GPUGroupByAggregate> aggregates, const GroupByOptions & options);

}
