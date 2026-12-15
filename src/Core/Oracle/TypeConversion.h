#pragma once

#include <Core/Oracle/Connection.h>
#include <DataTypes/IDataType.h>

#include <functional>

class DateLUTImpl;

namespace DB
{

class IColumn;

namespace Oracle
{

/** The mapping between the types of Oracle and ClickHouse.
  *
  * The conversions are exact: a value that cannot be represented in the ClickHouse type of a column raises
  * an exception instead of being rounded or saturated. The exceptions are the conversions that are lossy by
  * their nature and that the user asks for with the type of the column: any number to a floating point type,
  * a `NUMBER` with more fractional digits than the scale of a `Decimal`, a timestamp to a type with a lower
  * precision or to a date.
  */

/// The type that a column of a query result is read into by default.
DataTypePtr getDefaultDataType(const ColumnInfo & column, bool use_nulls);

/// Appends a value of a column of a result, in the encoding of the wire protocol, to a ClickHouse column.
using ValueReader = std::function<void(IColumn &, std::string_view)>;

/// `type` is the type of the ClickHouse column without `Nullable`. Throws if there is no conversion.
ValueReader createValueReader(const ColumnInfo & column, const DataTypePtr & type, UInt16 national_charset);

/** Whether a comparison of the column with a constant gives the same result in Oracle and in ClickHouse
  * for every value, so that the comparison can be done by Oracle. It requires that the conversion of
  * the values is exact and keeps their order, and that a `NULL` is a `NULL` on both sides.
  *
  * It holds for the integer and fixed point numbers and for the dates and timestamps without a time zone.
  * It does not hold for the strings (the empty string is `NULL` in Oracle, `CHAR` is compared with blank
  * padding, the order depends on the character set and on the collation), for the floating point numbers,
  * and for the types whose literals ClickHouse and Oracle write differently.
  */
bool isPushdownSafe(const ColumnInfo & column, const DataTypePtr & type, const DateLUTImpl & session_time_zone);

/// Fills a bind variable with the values `[offset, offset + limit)` of a ClickHouse column.
/// The type of the remote column tells how to send them where the server does not convert them itself
/// in the way they are read: bytes to `RAW` and `BLOB`, numbers to the intervals.
/// Throws if values of the type cannot be sent to Oracle.
void fillBindColumn(BindColumn & bind, const IColumn & column, const DataTypePtr & type, const ColumnInfo & remote_column, size_t offset, size_t limit);

}

}
