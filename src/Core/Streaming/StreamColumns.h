#pragma once

#include <DataTypes/IDataType_fwd.h>

#include <base/types.h>

namespace DB
{

/// A column of the rows of a stream at a point of a query plan, written by the step that makes the rows.
/// Unlike a virtual column, it belongs to no table: a query reads it by a function, not by a name.
enum class StreamColumn : uint8_t
{
    TimeAttribute,
    Window,
};

/// Returns whether name is the name that a stream column has in a query plan.
bool isStreamColumnName(const String & name);

/// Returns the name that the column has in a query plan.
String getStreamColumnName(StreamColumn column);

/// Returns the name of the function that reads the column in a query.
String getStreamColumnAccessorName(StreamColumn column);

/// Returns the type that the column has in a stream whose time attribute has the type time_attribute_type.
DataTypePtr getStreamColumnType(StreamColumn column, const DataTypePtr & time_attribute_type);

}
