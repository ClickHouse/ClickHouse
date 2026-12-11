#include <Formats/FormatSettings.h>

#include <tuple>


namespace DB
{

namespace
{

auto valueTextOutputFields(auto & settings)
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
        settings.values.escape_quote_with_quote);
}

const FormatSettings & defaultFormatSettings()
{
    static const FormatSettings settings;
    return settings;
}

}

void FormatSettings::resetValueTextOutput()
{
    valueTextOutputFields(*this) = valueTextOutputFields(defaultFormatSettings());
}

bool FormatSettings::hasDefaultValueTextOutput() const
{
    return valueTextOutputFields(*this) == valueTextOutputFields(defaultFormatSettings());
}

}
