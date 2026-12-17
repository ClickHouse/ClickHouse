#pragma once

#include <Processors/Formats/Impl/Puffin/PuffinCommon.h>
#include <DataTypes/IDataType.h>

#include <memory>
#include <string_view>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

class IColumn;

class PuffinColumnHllSketch
{
public:
    struct Serialized
    {
        String bytes;
        UInt64 ndv = 0;
    };

    static bool isSupportedType(const DataTypePtr & type);

    explicit PuffinColumnHllSketch(const DataTypePtr & type);
    PuffinColumnHllSketch(PuffinColumnHllSketch && other) noexcept;
    PuffinColumnHllSketch & operator=(PuffinColumnHllSketch && other) noexcept;
    ~PuffinColumnHllSketch();

    void update(const IColumn & column);
    [[nodiscard]] Serialized serialize() const;
    void reset();

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

PuffinColumnHllSketch::Serialized unionHllSketches(const VectorWithMemoryTracking<std::string_view> & sketches);

PuffinBlob makeHllSketchBlobMetadata(Int32 field_id, Int64 snapshot_id, Int64 sequence_number, UInt64 ndv);

}
