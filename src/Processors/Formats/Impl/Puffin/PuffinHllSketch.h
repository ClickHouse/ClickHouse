#pragma once

#include <Processors/Formats/Impl/Puffin/PuffinColumnSketch.h>
#include <DataTypes/IDataType.h>

#include <memory>
#include <string_view>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

class PuffinColumnHllSketch final : public IPuffinColumnSketch
{
public:
    static bool isSupportedType(const DataTypePtr & type);

    explicit PuffinColumnHllSketch(const DataTypePtr & type);
    PuffinColumnHllSketch(PuffinColumnHllSketch && other) noexcept;
    PuffinColumnHllSketch & operator=(PuffinColumnHllSketch && other) noexcept;
    ~PuffinColumnHllSketch() override;

    [[nodiscard]] Serialized serialize() const override;
    void reset() override;

private:
    void updateNotNull(const ColumnPtr & column, std::optional<ColumnUInt8::ContainerView> null_map) override;

    struct Impl;
    std::unique_ptr<Impl> impl;
};

PuffinColumnHllSketch::Serialized unionHllSketches(const VectorWithMemoryTracking<std::string_view> & sketches);

PuffinBlob makeHllSketchBlobMetadata(Int32 field_id, Int64 snapshot_id, Int64 sequence_number, UInt64 ndv);

}
