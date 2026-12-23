#include <Processors/Streaming/Aggregation/Window/Panes/PaneStartColumn.h>

#include <DataTypes/DataTypesNumber.h>

#include <Columns/ColumnsNumber.h>

#include <Common/Exception.h>
#include <Common/assert_cast.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

Block makeHeaderWithPaneStart(Block header)
{
    const DataTypePtr type = make_intrusive<DataTypeInt64>();
    header.insert({type->createColumn(), type, PaneStartColumn::name});
    return header;
}

void validateHeaderHasPaneStartColumn(const Block & header)
{
    const bool has_pane_start = header.columns() > 0
                             && header.getByPosition(header.columns() - 1).name == PaneStartColumn::name;
    if (!has_pane_start)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "A header of panes must have the column {} at the end: {}",
            PaneStartColumn::name,
            header.dumpStructure());
}

void addPaneStartColumn(Chunk & chunk, Int64 pane)
{
    chunk.addColumn(ColumnInt64::create(chunk.getNumRows(), pane));
}

ColumnPtr extractPaneStartColumn(Chunk & chunk)
{
    const size_t position = chunk.getNumColumns() - 1;
    auto pane_starts = chunk.getColumns()[position];
    chunk.erase(position);
    return pane_starts;
}

Int64 extractPaneStart(Chunk & chunk)
{
    chassert(chunk.hasRows());
    return assert_cast<const ColumnInt64 &>(*extractPaneStartColumn(chunk)).getElement(0);
}

}
