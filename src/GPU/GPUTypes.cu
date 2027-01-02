#include <GPU/GPUTypes.cuh>

#include <GPU/Cudf.cuh>

#include <cuda/__stream/stream_ref.h>
#include <cudf/column/column_view.hpp>
#include <cudf/table/table_view.hpp>

#include <memory>
#include <string>
#include <vector>

namespace DB::GPU
{

__host__ std::unique_ptr<cudf::table_view> DeviceBlock::convertBlock() const
{
    std::vector<cudf::column_view> views;
    views.reserve(columns.size());
    for (const DeviceColumnView & column : columns)
    {
        if (column.rows() != columns[0].rows())
            throwGPUError(
                ("a column of " + std::to_string(column.rows()) + " rows in a block of " + std::to_string(columns[0].rows())).c_str());
        views.push_back(columnViewOf(column, column.type()));
    }
    return std::make_unique<cudf::table_view>(views);
}

}
