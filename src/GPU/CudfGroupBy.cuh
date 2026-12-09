#pragma once

#include <GPU/GPUTypes.cuh>
#include <GPU/IGroupByStrategy.cuh>

#include <cuda/stream_ref>

#include <cuda_runtime_api.h>

#include <memory>

namespace DB::GPU
{

/** A device `GROUP BY` through cuDF: each lane aggregates its batches into groups of its own, split by a hash of the keys
  * into `num_buckets` buckets, and a bucket of the groups of every lane is merged on its own, as the buckets of a two-level
  * aggregation are: its parts are the buckets. Of plain types, as both ClickHouse and the cuDF island include it.
  */
class CudfGroupBy final : public IGroupByStrategy
{
public:
    __host__ CudfGroupBy(
        GPUSpan<GPUElementType> keys,
        GPUSpan<GPUElementType> values,
        GPUSpan<GPUGroupByAggregate> aggregates,
        size_t num_lanes,
        size_t num_buckets);
    __host__ ~CudfGroupBy() override;

    CudfGroupBy(const CudfGroupBy &) = delete;
    CudfGroupBy & operator=(const CudfGroupBy &) = delete;

    __host__ void addBatch(
        size_t lane, GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept, cuda::stream_ref stream)
        override;
    __host__ void finishLane(size_t lane) override;
    /// The buckets: `num_buckets`.
    __host__ size_t finalize() override;
    __host__ size_t finalizePart(size_t part, cuda::stream_ref stream) override;
    __host__ DeviceColumnView key(size_t part, size_t index) const override;
    __host__ DeviceColumnView value(size_t part, size_t index) const override;

private:
    class Impl;
    std::unique_ptr<Impl> impl;
};

/** A device `GROUP BY` of batches sorted by the keys, of which no two have a key in common but where one ends and another
  * starts: of the parts of a table sorted by the keys, of ranges of them that do not overlap. A batch is aggregated by
  * the runs of its keys, and its groups are finished at once, see `takeFinishedGroups`, but its first and its last, the
  * open groups, which another batch may go on with: they are kept as partial results, and merged into the one part of
  * `finalize`. The device keeps no groups but those, and the finished ones not destroyed yet. Each lane keeps its own, of
  * the thread of the lane: no lock.
  */
class CudfSortedGroupBy final : public IGroupByStrategy
{
public:
    __host__ CudfSortedGroupBy(
        GPUSpan<GPUElementType> keys, GPUSpan<GPUElementType> values, GPUSpan<GPUGroupByAggregate> aggregates, size_t num_lanes);
    __host__ ~CudfSortedGroupBy() override;

    CudfSortedGroupBy(const CudfSortedGroupBy &) = delete;
    CudfSortedGroupBy & operator=(const CudfSortedGroupBy &) = delete;

    /// Every stream given must outlive the object.
    __host__ void addBatch(
        size_t lane, GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept, cuda::stream_ref stream)
        override;
    __host__ IFinishedGroups * takeFinishedGroups(size_t lane) override;
    __host__ void finishLane(size_t lane) override;
    /// One part: the open groups of the batches, merged by `finalizePart`.
    __host__ size_t finalize() override;
    __host__ size_t finalizePart(size_t part, cuda::stream_ref stream) override;
    __host__ DeviceColumnView key(size_t part, size_t index) const override;
    __host__ DeviceColumnView value(size_t part, size_t index) const override;

private:
    class Impl;
    std::unique_ptr<Impl> impl;
};

/// The rows of a batch that a mask keeps, compacted.
class CudfRowFilter
{
public:
    __host__ CudfRowFilter(GPUSpan<GPUElementType> values, cuda::stream_ref stream);
    __host__ ~CudfRowFilter();

    CudfRowFilter(const CudfRowFilter &) = delete;
    CudfRowFilter & operator=(const CudfRowFilter &) = delete;

    /// Returns how many rows `kept` keeps, waiting for the stream to count them, which `value` views until the next call:
    /// the columns of the batch themselves if it keeps them all, which must stay alive until then.
    __host__ size_t filter(GPUSpan<DeviceColumnView> values, DeviceBitmask kept);

    __host__ DeviceColumnView value(size_t index) const;

private:
    class Impl;
    std::unique_ptr<Impl> impl;
};

}
