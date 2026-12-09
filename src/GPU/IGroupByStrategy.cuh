#pragma once

#include <GPU/GPUTypes.cuh>

#include <cuda/stream_ref>

namespace DB::GPU
{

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

/// Groups that a batch finished, see `IGroupByStrategy::takeFinishedGroups`, which own their columns on the device: they go
/// with the object, in the order of the stream of its lane, of whatever thread destroys it.
class IFinishedGroups
{
public:
    virtual ~IFinishedGroups() = default;

    virtual size_t rows() const = 0;
    /// On the stream of the lane.
    virtual DeviceColumnView key(size_t index) const = 0;
    virtual DeviceColumnView value(size_t index) const = 0;
};

/** A device `GROUP BY` of one step, which the batches of several lanes go into at once, and whose groups come out in
  * parts, finalized each on its own, several at once, as many as the strategy makes; of some strategies, also parts of the
  * groups that batches finish as they come, see `takeFinishedGroups`. A lane is one of the `num_lanes` the object is made
  * for, as the streams of the pipeline of a step are: one thread at a time adds its batches, in order, always on the same
  * CUDA stream. A CUDA stream may be that of several lanes, and of other work, see `GPUDevice::nextStream`. Of plain
  * types, as both ClickHouse and the cuDF island include it.
  */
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

    /// Of a strategy whose batches finish groups as they come, see `CudfSortedGroupBy`: after `addBatch` of `lane`, the groups
    /// its batch finished, which no later batch adds to, apart from those of `finalize`, or nullptr if none. The caller owns
    /// them, a raw pointer, as the island and ClickHouse have their standard libraries of their own.
    virtual IFinishedGroups * takeFinishedGroups(size_t /*lane*/) { return nullptr; }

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
