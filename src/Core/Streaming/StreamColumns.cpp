#include <Core/Streaming/StreamColumns.h>

#include <DataTypes/DataTypeTuple.h>

#include <base/EnumReflection.h>

#include <algorithm>

namespace DB
{

bool isStreamColumnName(const String & name)
{
    const auto has_name = [&](StreamColumn column) { return getStreamColumnName(column) == name; };
    return std::ranges::any_of(magic_enum::enum_values<StreamColumn>(), has_name);
}

String getStreamColumnName(StreamColumn column)
{
    switch (column)
    {
        case StreamColumn::TimeAttribute:
            return "__time_attribute";
        case StreamColumn::Window:
            return "__window";
    }
}

String getStreamColumnAccessorName(StreamColumn column)
{
    switch (column)
    {
        case StreamColumn::TimeAttribute:
            return "timeAttribute";
        case StreamColumn::Window:
            return "window";
    }
}

DataTypePtr getStreamColumnType(StreamColumn column, const DataTypePtr & time_attribute_type)
{
    switch (column)
    {
        case StreamColumn::TimeAttribute:
            return time_attribute_type;
        case StreamColumn::Window:
            return std::make_shared<DataTypeTuple>(DataTypes{time_attribute_type, time_attribute_type}, Strings{"start", "end"});
    }
}

}
