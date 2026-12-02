#pragma once

#include <Columns/IColumn_fwd.h>
#include <DataTypes/IDataType.h>

#include <optional>
#include <string_view>


namespace DB
{

struct FormatSettings;

/// A `String` value parsed for a conversion to a type.
struct StringParsedForConversion
{
    /// A size-1 column holding the parsed value.
    MutableColumnPtr column;
    /// The type of `column` when the text was parsed as the wider type a number or a `Decimal` is promoted to, so that
    /// a large value does not wrap - the caller then converts the value from it to the target type. nullptr when the
    /// text was parsed as the target type itself.
    DataTypePtr promoted_type;
};

/** The parse step of converting a `String` value to `type`, shared by `convertFieldToType` and the column-native
  * `convertColumnToType`, so that both read text the same way. An integer literal outside the range of `type` is not
  * representable. Otherwise the text is parsed with the default text serialization of `type`, or of its promoted
  * numeric type, and a text that does not parse throws: `TYPE_MISMATCH` when it ends early or has data after the
  * value, otherwise the parse error with the text and the type added to its message.
  * Returns std::nullopt when the value is not representable in `type`.
  */
std::optional<StringParsedForConversion> parseStringForConversion(
    std::string_view text, const IDataType & type, const FormatSettings & format_settings);

}
