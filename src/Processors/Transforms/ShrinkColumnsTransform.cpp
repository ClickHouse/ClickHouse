#include <Processors/Transforms/ShrinkColumnsTransform.h>

#include <Columns/shrinkColumnToFit.h>
#include <Processors/Chunk.h>

namespace DB
{

ShrinkColumnsTransform::ShrinkColumnsTransform(SharedHeader header, double min_waste_ratio_, size_t min_waste_bytes_)
    : ISimpleTransform(header, header, false)
    , min_waste_ratio(min_waste_ratio_)
    , min_waste_bytes(min_waste_bytes_)
{
}

void ShrinkColumnsTransform::transform(Chunk & chunk)
{
    if (min_waste_ratio <= 1.0 || !chunk.hasColumns())
        return;

    const size_t num_rows = chunk.getNumRows();
    Columns columns = chunk.detachColumns();
    for (auto & column : columns)
    {
        if (column && column->use_count() == 1)
            shrinkColumnToFit(column, min_waste_bytes, min_waste_ratio);
    }
    chunk.setColumns(std::move(columns), num_rows);
}

}
