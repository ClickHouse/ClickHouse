#include <Processors/Formats/Impl/Puffin/PuffinColumnSketch.h>

#include <Columns/ColumnNullable.h>
#include <IO/WriteHelpers.h>

namespace DB
{

void IPuffinColumnSketch::update(const IColumn & column)
{
    const ColumnPtr full_column = column.convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(full_column.get()))
        updateNotNull(nullable->getNestedColumnPtr(), nullable->tryGetNullMapData());
    else
        updateNotNull(full_column, std::nullopt);
}

PuffinBlob makeSketchBlobMetadata(const String & type, Int32 field_id, Int64 snapshot_id, Int64 sequence_number, UInt64 ndv)
{
    PuffinBlob blob;
    blob.type = type;
    blob.fields = {field_id};
    blob.snapshot_id = snapshot_id;
    blob.sequence_number = sequence_number;
    blob.properties.emplace("ndv", toString(ndv));
    return blob;
}

}
