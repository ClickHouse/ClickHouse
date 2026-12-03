#pragma once

#include <DataTypes/IDataType_fwd.h>

#include <base/types.h>

namespace DB
{

/// A column produced during query execution and not read from tables.
enum class StreamColumn : uint8_t
{
    TimeAttribute,
    Window,
};

/// Returns the name that the column has in a query plan.
String getStreamColumnName(StreamColumn column);

/// Returns the name of the function that reads the column in a query.
String getStreamColumnAccessorName(StreamColumn column);

/// Returns the type that the column has in a stream whose time attribute has the type time_attribute_type.
DataTypePtr getStreamColumnType(StreamColumn column, const DataTypePtr & time_attribute_type);

}
