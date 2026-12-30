#pragma once

#include <Processors/Formats/Impl/Puffin/PuffinColumnSketch.h>
#include <DataTypes/IDataType.h>

#include <memory>
#include <string_view>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

class PuffinColumnHllSketch
{
public:
    static bool isSupportedType(const DataTypePtr & type);

    explicit PuffinColumnHllSketch(const DataTypePtr & type);
    PuffinColumnHllSketch(PuffinColumnHllSketch && other) noexcept;
    PuffinColumnHllSketch & operator=(PuffinColumnHllSketch && other) noexcept;
    ~PuffinColumnHllSketch();

    void update(const IColumn & column);
    [[nodiscard]] PuffinSerializedSketch serialize() const;

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

PuffinSerializedSketch unionHllSketches(const VectorWithMemoryTracking<std::string_view> & sketches);

PuffinBlob makeHllSketchBlobMetadata(Int32 field_id, Int64 snapshot_id, Int64 sequence_number, UInt64 ndv);

}
