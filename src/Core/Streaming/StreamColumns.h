#pragma once

#include <base/types.h>

namespace DB
{

/// A column produced during query execution and not read from tables.
enum class StreamColumn : uint8_t
{
    TimeAttribute,
};

/// Returns the name that the column has in a query plan.
String getStreamColumnName(StreamColumn column);

/// Returns the name of the function that reads the column in a query.
String getStreamColumnAccessorName(StreamColumn column);

}
