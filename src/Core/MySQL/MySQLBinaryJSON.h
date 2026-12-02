#pragma once

#include <string_view>

#include <base/types.h>


namespace DB
{

class WriteBuffer;

namespace MySQLReplication
{

/** Converts a value of the `JSON` type of MySQL from its binary form, in which it is stored in the tables
  * and is written to the binary log, to the text.
  *
  * The text is formatted in the same way as MySQL formats it when a value of the `JSON` type is returned
  * by a query: with a space after the commas and the colons, the keys of an object in the order in which they are
  * stored. So a value which is read from the binary log and the same value which is read by a query
  * are the same strings.
  */
void convertBinaryJSONToText(std::string_view data, WriteBuffer & out);

/// Writes a floating point number as MySQL does in the result of a query.
void writeDoubleAsMySQL(Float64 value, WriteBuffer & out);

/// The value of a `DECIMAL` in the binary form of MySQL as text. Returns the number of bytes which the value takes.
size_t writeBinaryDecimalAsText(std::string_view data, UInt32 precision, UInt32 scale, WriteBuffer & out);

}

}
