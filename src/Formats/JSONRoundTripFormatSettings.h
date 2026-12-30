#pragma once

#include <Formats/FormatSettings.h>

namespace DB
{

/// Settings for writing values as JSON text that is parsed back right away: numbers are written unquoted
/// so they are read back as numbers, and inf and nan, which JSON has no number for, are quoted instead of
/// being written as null. Decimals keep the user's quoting: an unquoted decimal is read back through Float64.
inline FormatSettings getJSONRoundTripFormatSettings(const FormatSettings & format_settings)
{
    FormatSettings result = format_settings;
    result.useDefaultValueOutputSettings();
    result.json.quote_64bit_integers = false;
    result.json.quote_64bit_floats = false;
    result.json.quote_denormals = true;
    /// An internal round trip must be lossless and independent of the user's presentation settings, which
    /// would otherwise change the stored value.
    result.float_precision = 0;
    result.decimal_trailing_zeros = false;
    result.trim_fixed_string = false;
    result.always_write_decimal_point_in_float_and_decimal = false;
    result.interval_output_format = FormatSettings::IntervalOutputFormat::Numeric;
    result.bool_true_representation = "true";
    result.bool_false_representation = "false";
    result.json.write_named_tuples_as_objects = true;
    result.json.skip_null_value_in_named_tuples = false;
    result.json.write_map_as_array_of_tuples = false;
    /// The text holds stored values, not user input, so a date/time is read back in its type's zone.
    result.session_time_zone = nullptr;
    /// The object is written, as the stored text of a value is not always what parsing it gives.
    result.json.json_type_use_source = false;
    return result;
}

}
