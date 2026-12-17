#include <Formats/FormatSettings.h>

#include <tuple>


namespace DB
{

namespace
{

auto getValueOutputSettings(auto & settings)
{
    return std::tie(
        settings.bool_true_representation,
        settings.bool_false_representation,
        settings.float_precision,
        settings.always_write_decimal_point_in_float_and_decimal,
        settings.decimal_trailing_zeros,
        settings.date_time_output_format,
        settings.date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands,
        settings.interval_output_format,
        settings.trim_fixed_string,
        settings.values.escape_quote_with_quote,
        /// An object value is written as JSON.
        settings.json.quote_64bit_integers,
        settings.json.quote_64bit_floats,
        settings.json.escape_forward_slashes,
        settings.json.write_named_tuples_as_objects,
        settings.json.skip_null_value_in_named_tuples,
        settings.json.write_map_as_array_of_tuples);
}

const FormatSettings & defaultFormatSettings()
{
    static const FormatSettings settings;
    return settings;
}

}

void FormatSettings::useDefaultValueOutputSettings()
{
    getValueOutputSettings(*this) = getValueOutputSettings(defaultFormatSettings());
}

bool FormatSettings::hasDefaultValueOutputSettings() const
{
    return getValueOutputSettings(*this) == getValueOutputSettings(defaultFormatSettings());
}

}
