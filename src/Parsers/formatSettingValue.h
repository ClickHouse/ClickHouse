#pragma once

#include <base/types.h>


namespace DB
{

class Field;

/// Writes the value of a setting in the form that `ParserSetQuery::parseNameValuePair` reads.
/// It is what `FieldVisitorToString` writes, except for a `Map`: the parser reads a map as `{'a':'b'}`
/// and does not accept `[('a', 'b')]`, so a query that was formatted with the latter cannot be parsed again.
String formatSettingValue(const Field & value);

/// Whether `ParserSetQuery::parseNameValuePair` reads back the same value from what `formatSettingValue` writes.
/// A JSON AST can have a value that the parser never produces, such as a map with a number in it.
bool isSettingValueParseable(const Field & value);

/// The value of a setting as the text that is kept in a configuration, from which the setting is set
/// later as from a string: a string goes without quotes, and a `Map` in the form above, which is also the
/// one that a setting of the `Map` type parses.
String convertSettingValueToString(const Field & value);

}
