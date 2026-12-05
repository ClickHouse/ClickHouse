#pragma once

#include <GPU/GPUTypes.cuh>
#include <GPU/IGroupByStrategy.cuh>

#include <cuda/stream_ref>

#include <cuda_runtime_api.h>

namespace DB::GPU
{

namespace cudf_group_by
{
class GroupByOfLanes;
class RowFilter;
}

/** A device `GROUP BY` through cuDF: each lane aggregates its batches into groups of its own, split by a hash of the keys
  * into `num_buckets` buckets, and a bucket of the groups of every lane is merged on its own, as the buckets of a two-level
  * aggregation are. Of plain types, as both ClickHouse and the cuDF island include it.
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
    __host__ size_t finalizeBucket(size_t bucket, cuda::stream_ref stream) override;
    __host__ DeviceColumnView key(size_t bucket, size_t index) const override;
    __host__ DeviceColumnView value(size_t bucket, size_t index) const override;

private:
    cudf_group_by::GroupByOfLanes * impl = nullptr;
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
    cudf_group_by::RowFilter * impl = nullptr;
};

}
