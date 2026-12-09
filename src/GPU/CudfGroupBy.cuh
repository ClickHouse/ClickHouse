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

/// Finished groups on the device, which own their columns: of a batch of `CudfSortedGroupBy`.
class CudfGroups
{
public:
    __host__ CudfGroups();
    __host__ ~CudfGroups();

    CudfGroups(const CudfGroups &) = delete;
    CudfGroups & operator=(const CudfGroups &) = delete;

    __host__ size_t rows() const;
    __host__ DeviceColumnView key(size_t index) const;
    __host__ DeviceColumnView value(size_t index) const;

    /// Of the island alone, which makes them.
    class Impl;
    std::unique_ptr<Impl> impl;
};

/** A device `GROUP BY` of batches sorted by the keys, of which no two have a key in common but where one ends and another
  * starts: of the parts of a table sorted by the keys, of ranges of them that do not overlap. A batch is aggregated by
  * the runs of its keys, and its groups are finished at once, but its first and its last, which another batch may go
  * on with: they are kept as partial results, and merged once every batch is in. The device keeps no groups but those.
  */
class CudfSortedGroupBy
{
public:
    __host__ CudfSortedGroupBy(GPUSpan<GPUElementType> keys, GPUSpan<GPUElementType> values, GPUSpan<GPUGroupByAggregate> aggregates);
    __host__ ~CudfSortedGroupBy();

    CudfSortedGroupBy(const CudfSortedGroupBy &) = delete;
    CudfSortedGroupBy & operator=(const CudfSortedGroupBy &) = delete;

    /// Of several threads at once. Leaves out the rows that `kept` leaves out, and puts the finished groups of the batch
    /// into `groups`, on `stream`, which must outlive the object. The columns and the mask must stay alive until the
    /// stream is done with them.
    __host__ void addBatch(
        GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept, cuda::stream_ref stream, CudfGroups & groups);

    /// Once every batch is in: the groups at the ends of the batches, merged and finished into `groups`, on `stream`.
    __host__ void finalize(cuda::stream_ref stream, CudfGroups & groups);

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
