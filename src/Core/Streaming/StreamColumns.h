#pragma once

#include <base/types.h>

namespace DB
{

/// A column of the rows of a stream at a point of a query plan, written by the step that makes the rows.
/// Unlike a virtual column, it belongs to no table: a query reads it by a function, not by a name.
enum class StreamColumn : uint8_t
{
    TimeAttribute,
    WindowStart,
    WindowEnd,
};

/// Returns whether name is the name that a stream column has in a query plan.
bool isStreamColumnName(const String & name);

/// Returns the name that the column has in a query plan.
String getStreamColumnName(StreamColumn column);

/// Returns the name of the function that reads the column in a query.
String getStreamColumnAccessorName(StreamColumn column);

}
