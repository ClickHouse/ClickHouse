#pragma once

#include <GPU/GPUTypes.cuh>

#include <cuda/stream_ref>

#include <cuda_runtime_api.h>

namespace DB::GPU
{

namespace cudf_group_by
{
class GroupBy;
class RowFilter;
}

/// A device `GROUP BY` split by a hash of the keys into parts; of plain types, as both ClickHouse and the cuDF island include it.
class CudfGroupBy
{
public:
    __host__ CudfGroupBy(
        GPUSpan<GPUElementType> keys,
        GPUSpan<GPUElementType> values,
        GPUSpan<GPUGroupByAggregate> aggregates,
        size_t num_parts,
        cuda::stream_ref stream);
    __host__ ~CudfGroupBy();

    CudfGroupBy(const CudfGroupBy &) = delete;
    CudfGroupBy & operator=(const CudfGroupBy &) = delete;

    /// Leaves out the rows that `kept` leaves out. The columns and the mask must stay alive in the order of the stream.
    __host__ void addBatch(GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept = {});

    /// Takes part `part` of `other`, which takes no more batches; several may absorb parts of one `other` at once.
    __host__ void absorbPart(const CudfGroupBy & other, size_t part);

    __host__ size_t finalize();

    __host__ DeviceColumnView key(size_t index) const;
    __host__ DeviceColumnView value(size_t index) const;

private:
    cudf_group_by::GroupBy * impl = nullptr;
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
