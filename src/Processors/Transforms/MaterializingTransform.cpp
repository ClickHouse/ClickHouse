#include <Processors/Transforms/MaterializingTransform.h>
#include <Columns/ColumnSparse.h>
#include <Processors/QueryResultPreview.h>


namespace DB
{

MaterializingTransform::MaterializingTransform(SharedHeader header, bool remove_special_representations_)
    : ISimpleTransform(header, std::make_shared<const Block>(materializeBlock(*header)), false)
    , remove_special_representations(remove_special_representations_)
{
}

void MaterializingTransform::transform(Chunk & chunk)
{
    /// Materializing a preview can need much more memory than the result does, e.g. for a constant
    /// next to the interim rows that the result will not have (see `QueryResultPreview.h`).
    if (isQueryResultPreview(chunk))
    {
        if (!tryEvaluateQueryResultPreview(chunk, *this, [&] { materialize(chunk); }))
            dropOutput();
        return;
    }

    materialize(chunk);
}

void MaterializingTransform::materialize(Chunk & chunk) const
{
    auto num_rows = chunk.getNumRows();
    auto columns = chunk.detachColumns();

    for (auto & col : columns)
    {
        col = col->convertToFullColumnIfConst();
        if (remove_special_representations)
            col = removeSpecialRepresentations(col);
    }

    chunk.setColumns(std::move(columns), num_rows);
}

}
