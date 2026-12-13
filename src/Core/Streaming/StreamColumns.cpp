#include <Core/Streaming/StreamColumns.h>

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
        case StreamColumn::WindowStart:
            return "__window_start";
        case StreamColumn::WindowEnd:
            return "__window_end";
    }
}

String getStreamColumnAccessorName(StreamColumn column)
{
    switch (column)
    {
        case StreamColumn::TimeAttribute:
            return "timeAttribute";
        case StreamColumn::WindowStart:
            return "windowStart";
        case StreamColumn::WindowEnd:
            return "windowEnd";
    }
}

}
