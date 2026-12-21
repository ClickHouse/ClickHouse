#include <Processors/Streaming/Aggregation/Windows/Panes/AssignPanesTransform.h>
#include <Processors/Streaming/Aggregation/Windows/Panes/PaneStartColumn.h>

#include <DataTypes/DataTypesNumber.h>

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

AssignPanesTransform::AssignPanesTransform(SharedHeader input_header_, SharedHeader output_header_, const PaneGrid & grid_, const String & time_attribute_column_)
    : ISimpleTransform(input_header_, output_header_, /*skip_empty_chunks_=*/false)
    , grid(grid_)
    , time_attribute_type(input_header_->getByName(time_attribute_column_).type)
    , time_attribute_position(input_header_->getPositionByName(time_attribute_column_))
{
}

Block AssignPanesTransform::transformHeader(Block input_header)
{
    const DataTypePtr type = make_intrusive<DataTypeInt64>();
    input_header.insert({type->createColumn(), type, PaneStartColumn::name});
    return input_header;
}

}
