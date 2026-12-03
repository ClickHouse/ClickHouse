#pragma once

#include <GPU/GPUTypes.cuh>
#include <GPU/IGroupByStrategy.cuh>

#include <cuda/stream_ref>

#include <cuda_runtime_api.h>

namespace DB::GPU
{

namespace cuco_group_by
{
class GroupBy;
struct Buckets;
}

/** A device `GROUP BY` of integer keys, at most 8 bytes together, in one hash table of cuco that the batches of several
  * streams go into at once, by atomics. A row whose key does not fit within the load of the table is kept aside and added
  * once the table has grown. Its groups come out in slices of the table, as many as there are buckets at most. Of plain types,
  * as both ClickHouse and the cuDF island include it.
  */
class CucoGroupBy final : public IGroupByStrategy
{
public:
    /// Keys of integers, at most 8 bytes together; `count`, `sum` and `avg` of numbers, `min` and `max` of integers.
    __host__ static bool canGroup(GPUSpan<GPUElementType> keys, GPUSpan<GPUElementType> values, GPUSpan<GPUGroupByAggregate> aggregates);

    /// Grows the table and finalizes the groups on `stream`, with room for `expected_groups` at first.
    __host__ CucoGroupBy(
        GPUSpan<GPUElementType> keys,
        GPUSpan<GPUElementType> values,
        GPUSpan<GPUGroupByAggregate> aggregates,
        size_t expected_groups,
        size_t num_buckets,
        cuda::stream_ref stream);
    __host__ ~CucoGroupBy() override;

    CucoGroupBy(const CucoGroupBy &) = delete;
    CucoGroupBy & operator=(const CucoGroupBy &) = delete;

    __host__ void addBatch(
        GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept, cuda::stream_ref stream) override;
    /// Adds what the last batch of `stream` kept aside.
    __host__ void finishStream(cuda::stream_ref stream) override;
    /// The first call finalizes the groups.
    __host__ size_t finalizeBucket(size_t bucket, cuda::stream_ref stream) override;
    __host__ DeviceColumnView key(size_t bucket, size_t index) const override;
    __host__ DeviceColumnView value(size_t bucket, size_t index) const override;

private:
    cuco_group_by::GroupBy * impl = nullptr;
    cuco_group_by::Buckets * buckets = nullptr;
};
}
