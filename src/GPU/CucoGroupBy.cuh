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

/** A device `GROUP BY` of keys of a fixed width, at most 8 bytes together, in one hash table of cuco, which the batches of
  * several streams go into at once: a row finds the slot of its key, made if there is none, and adds itself to the
  * aggregates of the slot by atomics. The rows of a warp with one key are added by one of them. So no batch is grouped
  * apart and merged, which with many groups is most of the work of `CudfGroupBy`.
  *
  * The table grows as the keys come: a row whose key would fill the table past its load is kept aside, and added once
  * the table is grown, when the next batch of its stream comes or the stream is finished.
  *
  * Of plain types, as both ClickHouse and the cuDF island include it.
  */
class CucoGroupBy
{
public:
    /// Whether it groups by `keys` and aggregates `aggregates` of `values` as `CudfGroupBy` does: keys of integers, at most
    /// 8 bytes together, and a `count`, a `sum` or an `avg` of numbers, or a `min` or a `max` of integers.
    __host__ static bool canGroup(GPUSpan<GPUElementType> keys, GPUSpan<GPUElementType> values, GPUSpan<GPUGroupByAggregate> aggregates);

    /// Grows the table, and finalizes the groups, on `stream`. The table starts with room for `expected_groups`, as the same
    /// query had before, or for a few, and grows past them.
    __host__ CucoGroupBy(
        GPUSpan<GPUElementType> keys,
        GPUSpan<GPUElementType> values,
        GPUSpan<GPUGroupByAggregate> aggregates,
        size_t expected_groups,
        cuda::stream_ref stream);
    __host__ ~CucoGroupBy();

    CucoGroupBy(const CucoGroupBy &) = delete;
    CucoGroupBy & operator=(const CucoGroupBy &) = delete;

    /// Adds the rows of a batch that `kept` keeps, on `batch_stream`; of several streams at once. The columns and the mask
    /// must stay alive until the next batch of `batch_stream`, or `finishStream` of it: the rows kept aside are added
    /// from them then.
    __host__ void addBatch(
        GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept, cuda::stream_ref batch_stream);

    /// Adds the rows of the last batch of `batch_stream` that were kept aside: after it, its columns may go.
    __host__ void finishStream(cuda::stream_ref batch_stream);

    /// Once every stream is finished: the groups, in the order of the stream of the table, which `key` and `value` view.
    __host__ size_t finalize();

    __host__ DeviceColumnView key(size_t index) const;
    __host__ DeviceColumnView value(size_t index) const;

private:
    cuco_group_by::GroupBy * impl = nullptr;
};

}
