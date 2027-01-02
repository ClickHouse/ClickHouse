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
  *
  * A floating point number which is a whole number is written with `.0` by the newer versions of MySQL (`1.0`)
  * and without it by the older ones (`1`): `whole_doubles_with_fraction` tells which way the server has.
  */
void convertBinaryJSONToText(std::string_view data, WriteBuffer & out, bool whole_doubles_with_fraction);

/// Writes a floating point number of a `JSON` value as MySQL does in the result of a query.
/// The number must be finite.
void writeDoubleAsMySQL(Float64 value, WriteBuffer & out);

/// The value of a `DECIMAL` in the binary form of MySQL as text. `data` is the value: all the bytes of it and no other ones.
void writeBinaryDecimalAsText(std::string_view data, UInt32 precision, UInt32 scale, WriteBuffer & out);

}

}
