#include <Processors/Formats/Impl/Puffin/PuffinColumnSketch.h>

#include <Columns/ColumnNullable.h>
#include <IO/WriteHelpers.h>

namespace DB
{

PuffinSketchInput::PuffinSketchInput(const IColumn & column)
    : full_column(column.convertToFullIfWrapped()->convertToFullColumnIfLowCardinality())
    , nested(full_column)
{
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(full_column.get()))
    {
        nested = nullable->getNestedColumnPtr();
        null_map = nullable->tryGetNullMapData();
    }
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
