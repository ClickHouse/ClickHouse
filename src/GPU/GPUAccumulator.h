#pragma once

#include "config.h"

#if USE_GPU

#include <GPU/CudfReduction.cuh>
#include <GPU/GPUDeviceBatch.h>
#include <GPU/GPUMemory.h>
#include <GPU/GPUTypes.cuh>

#include <Columns/IColumn.h>
#include <Core/Field.h>
#include <DataTypes/IDataType.h>

#include <memory>
#include <vector>

namespace DB::GPU
{

/// Aggregates without `GROUP BY`: each of the columns of a batch, in order.
class GPUAccumulator
{
public:
    GPUAccumulator(const DataTypes & argument_types, const DataTypes & result_types, const std::vector<GPUAggregationKind> & aggregations);

    void add(GPUFuture<GPUDeviceBatch> future);

    /// The default of the result type where there were no rows.
    std::vector<Field> finalize();

private:
    const DataTypes result_types;

    StreamPtr reduce_stream;
    std::vector<std::unique_ptr<CudfReduction>> reductions;
};

}

#endif
