#pragma once

#include <base/types.h>


namespace DB
{

class Field;

/// Writes the value of a setting in the form that `ParserSetQuery::parseNameValuePair` reads.
/// It is what `FieldVisitorToString` writes, except for a `Map`: the parser reads a map as `{'a':'b'}`
/// and does not accept `[('a', 'b')]`, so a query that was formatted with the latter cannot be parsed again.
String formatSettingValue(const Field & value);

/// Whether `ParserSetQuery::parseNameValuePair` can read the value at all: a literal (`NULL`, a number,
/// a boolean, a string), a map from strings to strings, or `disk(...)`. A value of another kind, such as
/// an array, a tuple or a map with a key or a value that is not a string, does not come from the parser,
/// and `formatSettingValue` has no form for it that is parsed back.
bool isSettingValueParseable(const Field & value);

/// The value of a setting as the text that is kept in a configuration, from which the setting is set
/// later as from a string: a string goes without quotes, and a `Map` in the form above, which is also the
/// one that a setting of the `Map` type parses.
String convertSettingValueToString(const Field & value);

}
