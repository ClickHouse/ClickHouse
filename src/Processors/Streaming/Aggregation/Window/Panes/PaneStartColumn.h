#pragma once

#include <Processors/Chunk.h>

#include <Core/Block.h>

namespace DB
{

struct PaneStartColumn
{
    static constexpr const char * name = "__pane_start";
    static constexpr size_t position_in_panes_header = 0;
};

void validateHeaderHasPaneStartColumn(const Block & header);
void addPaneStartColumn(Chunk & chunk, Int64 pane);
Int64 extractPaneStart(Chunk & chunk);

}
