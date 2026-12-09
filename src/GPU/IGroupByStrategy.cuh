#pragma once

#include <GPU/GPUTypes.cuh>

#include <cuda/stream_ref>

namespace DB::GPU
{

/** A device `GROUP BY` of one step, which the batches of several lanes go into at once, and whose groups come out in
  * parts, finalized each on its own, several at once, as many as the strategy makes. A lane is one of the `num_lanes` the object is made for, as the
  * streams of the pipeline of a step are: one thread at a time adds its batches, in order, always on the same CUDA stream.
  * A CUDA stream may be that of several lanes, and of other work, see `GPUDevice::nextStream`. Of plain types, as both
  * ClickHouse and the cuDF island include it.
  */
/// The device memory of the groups of a `GROUP BY`, for its profile events.
struct GroupByMemory
{
    /// The most bytes its table of groups took at once, apart from the memory of a growth.
    size_t table_bytes = 0;
    /// How many times the table grew, and of them, how many through the host, as the device had no room for both tables.
    size_t growths = 0;
    size_t growths_through_host = 0;
    /// How long the growths took on the device: the merges of the old tables into the new ones.
    size_t growth_microseconds = 0;
};

class IGroupByStrategy
{
public:
    virtual ~IGroupByStrategy() = default;

    /// Of the strategies that keep a table of their own, after `finalize`.
    virtual GroupByMemory memory() const { return {}; }

    /// Leaves out the rows that `kept` leaves out. The columns and the mask must stay alive until the next batch of `lane`,
    /// or its `finishLane`.
    virtual void addBatch(
        size_t lane, GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept, cuda::stream_ref stream)
        = 0;

    /// After the last batch of `lane`: its columns may go.
    virtual void finishLane(size_t lane) = 0;

    /// Once every lane is finished: how many parts the groups come out in, at least one.
    virtual size_t finalize() = 0;

    /// After `finalize`: the groups of part `part`, on `stream`, which `key` and `value` view until the object goes. Every
    /// stream given must outlive the object.
    virtual size_t finalizePart(size_t part, cuda::stream_ref stream) = 0;

    virtual DeviceColumnView key(size_t part, size_t index) const = 0;
    virtual DeviceColumnView value(size_t part, size_t index) const = 0;
};

}
