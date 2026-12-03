#pragma once

#include <GPU/GPUTypes.cuh>

#include <cuda/stream_ref>

#include <cuda_runtime_api.h>

namespace DB::GPU
{

namespace cuco_group_by
{
class GroupBy;
}

/** A device `GROUP BY` of integer keys, at most 8 bytes together, in one hash table of cuco that the batches of several
  * streams go into at once, by atomics. A row whose key does not fit within the load of the table is kept aside and added
  * once the table has grown. Of plain types, as both ClickHouse and the cuDF island include it.
  */
class CucoGroupBy
{
public:
    /// Keys of integers, at most 8 bytes together; `count`, `sum` and `avg` of numbers, `min` and `max` of integers.
    __host__ static bool canGroup(GPUSpan<GPUElementType> keys, GPUSpan<GPUElementType> values, GPUSpan<GPUGroupByAggregate> aggregates);

    /// On `stream`, with room for `expected_groups` at first.
    __host__ CucoGroupBy(
        GPUSpan<GPUElementType> keys,
        GPUSpan<GPUElementType> values,
        GPUSpan<GPUGroupByAggregate> aggregates,
        size_t expected_groups,
        cuda::stream_ref stream);
    __host__ ~CucoGroupBy();

    CucoGroupBy(const CucoGroupBy &) = delete;
    CucoGroupBy & operator=(const CucoGroupBy &) = delete;

    /// Of several streams at once. The columns and `kept` must stay alive until the next batch of `batch_stream`, or its
    /// `finishStream`.
    __host__ void addBatch(
        GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept, cuda::stream_ref batch_stream);

    /// Adds what the last batch of `batch_stream` kept aside: its columns may go after it.
    __host__ void finishStream(cuda::stream_ref batch_stream);

    /// Once every stream is finished.
    __host__ size_t finalize();

    __host__ DeviceColumnView key(size_t index) const;
    __host__ DeviceColumnView value(size_t index) const;

private:
    cuco_group_by::GroupBy * impl = nullptr;
};

}
