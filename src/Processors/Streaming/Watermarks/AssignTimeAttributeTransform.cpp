#include <Processors/Streaming/Watermarks/AssignTimeAttributeTransform.h>

#include <Core/Block.h>
#include <Core/Streaming/StreamColumns.h>

namespace DB
{

AssignTimeAttributeTransform::AssignTimeAttributeTransform(SharedHeader input_header_, const String & time_attribute_column_)
    : ISimpleTransform(input_header_, std::make_shared<const Block>(transformHeader(*input_header_, time_attribute_column_)), /*skip_empty_chunks_=*/false)
    , time_attribute_column_position(input_header_->getPositionByName(time_attribute_column_))
{
}

String AssignTimeAttributeTransform::getName() const
{
    return "AssignTimeAttributeTransform";
}

Block AssignTimeAttributeTransform::transformHeader(Block input_header, const String & time_attribute_column)
{
    auto time_attribute = input_header.getByName(time_attribute_column);
    time_attribute.name = getStreamColumnName(StreamColumn::TimeAttribute);
    input_header.insert(std::move(time_attribute));
    return input_header;
}

void AssignTimeAttributeTransform::transform(Chunk & chunk)
{
    const size_t num_rows = chunk.getNumRows();
    auto columns = chunk.detachColumns();

    auto time_attribute = columns[time_attribute_column_position];
    columns.push_back(std::move(time_attribute));

    chunk.setColumns(std::move(columns), num_rows);
}

}
