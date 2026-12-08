#pragma once

#include <base/types.h>
#include <Processors/Transforms/Window/SlidingBlocks.h>

namespace DB
{

struct PartitionBounds;
struct WindowTransformParams;

}


namespace DB
{

struct FrameBounds
{
    RowPoint start;
    RowPoint end;
    bool start_visible = false;
    bool end_visible = false;
};

class Frame
{
public:
    explicit Frame(const WindowTransformParams & params_);

    void enterPartition(RowNumber partition_start);
    void advance(const SlidingBlocks & blocks, const RowPoint & current, const PartitionBounds & partition);

    [[nodiscard]] const FrameBounds & bounds() const;
    [[nodiscard]] Int64 firstRowToRead() const;

private:
    const WindowTransformParams & params;
    FrameBounds frame_bounds;
};

}
