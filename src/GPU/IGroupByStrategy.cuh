#pragma once

#include <GPU/GPUTypes.cuh>

#include <cuda/stream_ref>

#include <string>

namespace DB::GPU
{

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

/// That `lane` is one of the `num_lanes` of a `GROUP BY`.
__host__ inline void checkLane(size_t lane, size_t num_lanes)
{
    if (lane >= num_lanes)
        throwGPUError(("lane " + std::to_string(lane) + " of a `GROUP BY` of " + std::to_string(num_lanes)).c_str());
}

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

    /// Leaves out the rows that `kept` leaves out. The columns and the mask must stay alive until the next batch of `lane`,
    /// or after its last batch until the lane is done.
    virtual void addBatch(
        size_t lane, GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept, cuda::stream_ref stream)
        = 0;

    /// Of a strategy whose batches finish groups as they come, see `CudfSortedGroupBy`: after `addBatch` of `lane`, the groups
    /// its batch finished, which no later batch adds to, apart from those of `finalize`, or nullptr if none. The caller owns
    /// them, a raw pointer, as the island and ClickHouse have their standard libraries of their own.
    virtual IFinishedGroups * takeFinishedGroups(size_t /*lane*/) { return nullptr; }

    /// Once every lane has added its last batch: how many parts the groups come out in, at least one.
    virtual size_t finalize() = 0;

    /// After `finalize`: the groups of part `part`, on `stream`, which `key` and `value` view until the object goes. Every
    /// stream given must outlive the object.
    virtual size_t finalizePart(size_t part, cuda::stream_ref stream) = 0;

    virtual DeviceColumnView key(size_t part, size_t index) const = 0;
    virtual DeviceColumnView value(size_t part, size_t index) const = 0;
};

}
