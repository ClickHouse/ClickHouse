#pragma once

#include <GPU/GPUTypes.cuh>

#include <cuda/stream_ref>

namespace DB::GPU
{

/** A device `GROUP BY` of one step, which the batches of several streams go into at once, and whose groups come out in
  * buckets, finalized each on its own, of several at once. Of plain types, as both ClickHouse and the cuDF island include it.
  */
class IGroupByStrategy
{
public:
    virtual ~IGroupByStrategy() = default;

    /// Leaves out the rows that `kept` leaves out. The columns and the mask must stay alive until the next batch of `stream`,
    /// or its `finishStream`.
    virtual void addBatch(GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept, cuda::stream_ref stream) = 0;

    /// After the last batch of `stream`: its columns may go.
    virtual void finishStream(cuda::stream_ref stream) = 0;

    /// Once every stream is finished: the groups of bucket `bucket`, on `stream`, which `key` and `value` view until the
    /// object goes. Every stream given must outlive the object.
    virtual size_t finalizeBucket(size_t bucket, cuda::stream_ref stream) = 0;

    virtual DeviceColumnView key(size_t bucket, size_t index) const = 0;
    virtual DeviceColumnView value(size_t bucket, size_t index) const = 0;
};

}
