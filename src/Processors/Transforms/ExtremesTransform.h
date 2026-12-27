#pragma once
#include <Processors/ISimpleTransform.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

/// For each column of `header`, whether its type is comparable: extremes of multiple chunks
/// can be merged only for comparable types.
VectorWithMemoryTracking<UInt8> getComparableColumnsMask(const Block & header);

/// Merges the per-column min/max of `chunk` into `extremes_columns`, which is either empty (nothing
/// accumulated yet) or fully populated with size-2 columns at every index.
/// `is_comparable_column` is the result of `getComparableColumnsMask` for the header of the chunks.
void accumulateExtremes(MutableColumns & extremes_columns, const Chunk & chunk, const VectorWithMemoryTracking<UInt8> & is_comparable_column);

class ExtremesTransform final : public ISimpleTransform
{

public:
    explicit ExtremesTransform(SharedHeader header);

    String getName() const override { return "ExtremesTransform"; }

    OutputPort & getExtremesPort() { return outputs.back(); }

    Status prepare() override;
    void work() override;

protected:
    void transform(Chunk & chunk) override;

    bool finished_transform = false;
    Chunk extremes;

private:
    MutableColumns extremes_columns;
    VectorWithMemoryTracking<UInt8> is_comparable_column;
};

}

