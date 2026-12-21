#include <Processors/Streaming/Aggregation/Panes/PaneStartColumn.h>

#include <Columns/ColumnsNumber.h>

#include <Common/assert_cast.h>

namespace DB
{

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
