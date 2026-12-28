#pragma once

#include <Processors/Formats/Impl/Puffin/PuffinCommon.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/IColumn_fwd.h>

#include <optional>

namespace DB
{

struct PuffinSerializedSketch
{
    String bytes;
    UInt64 ndv = 0;
};

struct PuffinSketchInput
{
    explicit PuffinSketchInput(const IColumn & column);

    ColumnPtr full_column;
    ColumnPtr nested;
    std::optional<ColumnUInt8::ContainerView> null_map;
};

PuffinBlob makeSketchBlobMetadata(const String & type, Int32 field_id, Int64 snapshot_id, Int64 sequence_number, UInt64 ndv);

}
