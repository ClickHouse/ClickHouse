#pragma once

#include <Processors/Formats/Impl/Puffin/PuffinBlobBuilder.h>
#include <Processors/Formats/Impl/Puffin/PuffinColumnSketch.h>
#include <DataTypes/IDataType.h>

#include <memory>
#include <string_view>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

class PuffinColumnThetaSketch
{
public:
    static bool isSupportedType(const DataTypePtr & type);

    explicit PuffinColumnThetaSketch(const DataTypePtr & type);
    PuffinColumnThetaSketch(PuffinColumnThetaSketch && other) noexcept;
    PuffinColumnThetaSketch & operator=(PuffinColumnThetaSketch && other) noexcept;
    ~PuffinColumnThetaSketch();

    void update(const IColumn & column);
    [[nodiscard]] PuffinSerializedSketch serialize() const;
    void reset();

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

/// Unions serialized Theta sketches, e.g. a snapshot's with its parent's. Throws `INCORRECT_DATA` on a malformed one.
PuffinSerializedSketch unionThetaSketches(const VectorWithMemoryTracking<std::string_view> & sketches);

PuffinBlob makeThetaSketchBlobMetadata(Int32 field_id, Int64 snapshot_id, Int64 sequence_number, UInt64 ndv);

struct PuffinThetaSketchBlobOptions
{
    VectorWithMemoryTracking<Int32> field_ids;
    Int64 snapshot_id;
    Int64 sequence_number;
};

PuffinBlobBuilderPtr createPuffinThetaSketchBuilder(const Block & header, PuffinThetaSketchBlobOptions options);

}
