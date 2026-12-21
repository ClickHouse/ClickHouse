#include <Processors/Streaming/Aggregation/Window/AssignPanesTransform.h>
#include <Processors/Streaming/Aggregation/Window/Panes/PaneStartColumn.h>

#include <Core/Streaming/StreamColumns.h>

#include <DataTypes/IDataType.h>

#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnsNumber.h>

#include <Common/Exception.h>
#include <Common/assert_cast.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

template <typename ColumnType>
ColumnPtr calculatePaneStartsTyped(const IColumn & times, const PaneGrid & grid)
{
    const auto data = assert_cast<const ColumnType &>(times).getData();

    auto pane_starts = ColumnInt64::create(data.size());
    auto & result = pane_starts->getData();
    for (size_t row = 0; row < data.size(); ++row)
        result[row] = paneStart(grid, static_cast<Int64>(data[row]));

    return pane_starts;
}

ColumnPtr calculatePaneStarts(const IDataType & type, const IColumn & times, const PaneGrid & grid)
{
    switch (type.getTypeId())
    {
        case TypeIndex::Date:
            return calculatePaneStartsTyped<ColumnUInt16>(times, grid);
        case TypeIndex::Date32:
            return calculatePaneStartsTyped<ColumnInt32>(times, grid);
        case TypeIndex::DateTime:
            return calculatePaneStartsTyped<ColumnUInt32>(times, grid);
        case TypeIndex::DateTime64:
            return calculatePaneStartsTyped<ColumnDecimal<DateTime64>>(times, grid);
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected time attribute type {}", type.getName());
    }
}

}

String AssignPanesTransform::getName() const
{
    return "AssignPanesTransform";
}

void AssignPanesTransform::transform(Chunk & chunk)
{
    const auto times = chunk.getColumns()[time_attribute_position]->convertToFullIfWrapped();
    chunk.addColumn(calculatePaneStarts(*time_attribute_type, *times, grid));
}

AssignPanesTransform::AssignPanesTransform(SharedHeader input_header_, SharedHeader output_header_, const PaneGrid & grid_)
    : ISimpleTransform(input_header_, output_header_, /*skip_empty_chunks_=*/false)
    , grid(grid_)
    , time_attribute_type(input_header_->getByName(getStreamColumnName(StreamColumn::TimeAttribute)).type)
    , time_attribute_position(input_header_->getPositionByName(getStreamColumnName(StreamColumn::TimeAttribute)))
{
    validateHeaderHasPaneStartColumn(*output_header_);
}

Block AssignPanesTransform::transformHeader(Block input_header)
{
    return makeHeaderWithPaneStart(std::move(input_header));
}

}
