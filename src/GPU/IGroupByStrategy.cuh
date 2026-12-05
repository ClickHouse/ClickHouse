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

}
