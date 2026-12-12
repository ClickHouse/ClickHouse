#pragma once

#include <GPU/GPUTypes.cuh>
#include <GPU/IGroupByStrategy.cuh>

#include <cuda/stream_ref>

#include <memory>

namespace DB::GPU
{

/** A device `GROUP BY` of integer keys, at most 8 bytes together, in one hash table of cuco that the batches of several
  * lanes go into at once, by atomics. A row whose key does not fit within the load of the table is kept aside and added
  * once the table has grown. Its groups are gathered at once, and come out in parts of up to `rows_per_part` rows. Of plain
  * types, as both ClickHouse and the cuDF island include it.
  */
class CucoGroupBy final : public IGroupByStrategy
{
public:
    /// Keys of integers, at most 8 bytes together; `count`, `sum` and `avg` of numbers, `min` and `max` of integers.
    static bool canGroup(GPUSpan<GPUElementType> keys, GPUSpan<GPUElementType> values, GPUSpan<GPUGroupByAggregate> aggregates);

    /// Grows the table and finalizes the groups on `stream`, with room for `expected_groups` at first.
    CucoGroupBy(
        GPUSpan<GPUElementType> keys,
        GPUSpan<GPUElementType> values,
        GPUSpan<GPUGroupByAggregate> aggregates,
        size_t expected_groups,
        size_t num_lanes,
        cuda::stream_ref stream);
    ~CucoGroupBy() override;

    void addBatch(
        size_t lane, GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept, cuda::stream_ref stream)
        override;
    /// Nothing: `addBatch` returns once its rows are in.
    void finishLane(size_t lane) override;
    /// Gathers the groups, waiting for their count.
    size_t finalize() override;
    /// A view of the gathered groups: nothing to finalize.
    size_t finalizePart(size_t part, cuda::stream_ref stream) override;
    DeviceColumnView key(size_t part, size_t index) const override;
    DeviceColumnView value(size_t part, size_t index) const override;

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

}
