#pragma once

#include <Processors/Chunk.h>

#include <Core/Block.h>

namespace DB
{

struct PaneStartColumn
{
    static constexpr const char * name = "__pane_start";
};

Block makeHeaderWithPaneStart(Block header);
void validateHeaderHasPaneStartColumn(const Block & header);

void addPaneStartColumn(Chunk & chunk, Int64 pane);
ColumnPtr extractPaneStartColumn(Chunk & chunk);
Int64 extractPaneStart(Chunk & chunk);

}
