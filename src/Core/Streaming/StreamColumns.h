#pragma once

#include <base/types.h>

namespace DB
{

/// A column that the step which makes the rows of a stream writes into them.
enum class StreamColumn : uint8_t
{
    TimeAttribute,
};

/// Returns the name that the column has in a query plan.
String getStreamColumnName(StreamColumn column);

/// Returns the name of the function that reads the column in a query.
String getStreamColumnAccessorName(StreamColumn column);

/// Returns whether a column of a query plan with this name is a stream column.
bool isStreamColumnName(const String & name);

}
