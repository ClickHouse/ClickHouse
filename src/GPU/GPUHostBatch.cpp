#include <GPU/GPUHostBatch.h>

#if USE_GPU

namespace DB::GPU
{

void GPUHostColumn::clear()
{
    values.clear();
    sizes.clear();
}

void GPUHostBatch::clear()
{
    for (auto & column : columns)
        column.clear();
    rows = 0;
}

std::unique_ptr<GPUHostBatch> GPUHostBatchPool::take(const std::vector<GPUElementType> & column_types)
{
    std::unique_ptr<GPUHostBatch> batch;
    {
        std::lock_guard lock(mutex);
        if (!free_batches.empty())
        {
            batch = std::move(free_batches.back());
            free_batches.pop_back();
        }
    }
    if (!batch)
        batch = std::make_unique<GPUHostBatch>();
    batch->clear();
    batch->columns.resize(column_types.size());
    for (size_t i = 0; i < column_types.size(); ++i)
        batch->columns[i].type = column_types[i];
    return batch;
}

void GPUHostBatchPool::give(std::unique_ptr<GPUHostBatch> batch)
{
    std::lock_guard lock(mutex);
    free_batches.push_back(std::move(batch));
}

}

#endif
