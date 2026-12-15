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

}

#endif
