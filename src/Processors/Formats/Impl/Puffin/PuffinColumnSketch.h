#pragma once

#include <Processors/Formats/Impl/Puffin/PuffinCommon.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/IColumn_fwd.h>

#include <optional>

namespace DB
{

class IPuffinColumnSketch
{
public:
    struct Serialized
    {
        String bytes;
        UInt64 ndv = 0;
    };

    virtual ~IPuffinColumnSketch() = default;

    void update(const IColumn & column);
    [[nodiscard]] virtual Serialized serialize() const = 0;
    virtual void reset() = 0;

protected:
    IPuffinColumnSketch() = default;
    IPuffinColumnSketch(IPuffinColumnSketch &&) noexcept = default;
    IPuffinColumnSketch & operator=(IPuffinColumnSketch &&) noexcept = default;

    virtual void updateNotNull(const ColumnPtr & column, std::optional<ColumnUInt8::ContainerView> null_map) = 0;
};

PuffinBlob makeSketchBlobMetadata(const String & type, Int32 field_id, Int64 snapshot_id, Int64 sequence_number, UInt64 ndv);

}
