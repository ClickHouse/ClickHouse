#include <Processors/Streaming/Aggregation/Windows/Panes/PaneStartColumn.h>

#include <Columns/ColumnsNumber.h>

#include <Common/Exception.h>
#include <Common/assert_cast.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

void validateHeaderHasPaneStartColumn(const Block & header)
{
    const bool has_pane_start = header.columns() > PaneStartColumn::position_in_panes_header
                             && header.getByPosition(PaneStartColumn::position_in_panes_header).name == PaneStartColumn::name;
    if (!has_pane_start)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "A header of panes must have the column {} at position {}: {}",
            PaneStartColumn::name,
            PaneStartColumn::position_in_panes_header,
            header.dumpStructure());
}

void addPaneStartColumn(Chunk & chunk, Int64 pane)
{
    chunk.addColumn(PaneStartColumn::position_in_panes_header, ColumnInt64::create(chunk.getNumRows(), pane));
}

Int64 extractPaneStart(Chunk & chunk)
{
    chassert(chunk.hasRows());

    const Int64 pane = assert_cast<const ColumnInt64 &>(*chunk.getColumns()[PaneStartColumn::position_in_panes_header]).getElement(0);
    chunk.erase(PaneStartColumn::position_in_panes_header);

    return pane;
}

}
