#include <Core/Streaming/StreamColumns.h>

#include <base/EnumReflection.h>

#include <algorithm>

namespace DB
{

String getStreamColumnName(StreamColumn column)
{
    switch (column)
    {
        case StreamColumn::TimeAttribute:
            return "__time_attribute";
    }
}

String getStreamColumnAccessorName(StreamColumn column)
{
    switch (column)
    {
        case StreamColumn::TimeAttribute:
            return "timeAttribute";
    }
}

bool isStreamColumnName(const String & name)
{
    return std::ranges::any_of(magic_enum::enum_values<StreamColumn>(), [&](StreamColumn column) { return getStreamColumnName(column) == name; });
}

}
