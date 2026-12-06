#include <Core/Streaming/StreamColumns.h>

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

}
