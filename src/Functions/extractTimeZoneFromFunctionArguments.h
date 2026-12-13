#pragma once

#include <Common/DateLUT.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Functions/FunctionStability.h>

#include <string>


namespace DB
{

class Block;

std::string extractTimeZoneNameFromColumn(const IColumn * column, const String & column_name);

/// Determine working timezone either from optional argument with time zone name or from time zone in DateTime type of argument.
/// Returns empty string if default time zone should be used.
///
/// Parameter allow_nonconst_timezone_arguments toggles if non-const timezone function arguments are accepted (legacy behavior) or not. The
/// problem with the old behavior is that the timezone is part of the type, and not part of the value. This lead to confusion and unexpected
/// results.
/// - For new functions, set allow_nonconst_timezone_arguments = false.
/// - For existing functions
///    - which disallow non-const timezone arguments anyways (e.g. getArgumentsThatAreAlwaysConstant()), set allow_nonconst_timezone_arguments = false,
///    - which allow non-const timezone arguments, set allow_nonconst_timezone_arguments according to the corresponding setting.
std::string extractTimeZoneNameFromFunctionArguments(
    const ColumnsWithTypeAndName & arguments, size_t time_zone_arg_num, size_t datetime_arg_num, bool allow_nonconst_timezone_arguments);

const DateLUTImpl & extractTimeZoneFromFunctionArguments(
    const ColumnsWithTypeAndName & arguments, size_t time_zone_arg_num, size_t datetime_arg_num);

/// Whether the time zone is UTC or has a fixed offset from it, such as `Etc/GMT-3`. Such a time zone has no rules,
/// so an update of the time zone database cannot change the result of a calculation in it.
bool isTimeZoneWithFixedOffset(std::string_view time_zone);

/// The stability of a function whose result depends on the time zone that `extractTimeZoneFromFunctionArguments`
/// takes for the same arguments: `Stable` for a time zone with a fixed offset, `DependsOnTimeZoneRules` for another
/// explicitly specified one, and `DependsOnDefaultTimeZone` when the default time zone is used.
/// Empty `arguments` stand for any arguments, so the answer is for the default time zone.
FunctionStability getStabilityOfTimeZoneFromFunctionArguments(
    const ColumnsWithTypeAndName & arguments, size_t time_zone_arg_num, size_t datetime_arg_num);

/// The same for a function of a date or a date with time, which converts with the time zone only the values that are points
/// in time. A `Date` or a `Date32` is a calendar date, so unless `uses_time_zone_for_dates` is set (the function turns
/// a date into a point in time, as `toStartOfDay` does), the function is stable for it. An `Interval` has no time zone.
FunctionStability getStabilityOfDateTimeFunction(
    const ColumnsWithTypeAndName & arguments, size_t time_zone_arg_num, size_t datetime_arg_num, bool uses_time_zone_for_dates);

/// What a conversion function produces, as far as the time zone is concerned.
enum class ConversionTarget : uint8_t
{
    DateTime,       /// A point in time: `DateTime`, `DateTime64`.
    Date,           /// A calendar date: `Date`, `Date32`.
    Time,           /// A time of day: `Time`, `Time64`.
    Text,           /// `String`, `FixedString`.
    UnixTimestamp,  /// The number of seconds, as `toUnixTimestamp` returns.
    Other,          /// Numbers and everything else: no time zone takes part.
};

/// The stability of a conversion function such as `toDate`, `toDateTime` or `toString`. A conversion takes a time zone
/// when it goes between a point in time and a calendar date, a time of day or a text: `toDate` of a `DateTime` does,
/// and `toDateTime` of a `DateTime64` or of a number of seconds does not. The first argument is the value,
/// and the last one, if it is a string, is the time zone.
/// `uses_cast_settings` is set for the functions that convert with the session settings of `CAST`, such as `toDateTime`
/// and `toString`: then a conversion whose result for a valid value depends on these settings is `DependsOnConfiguration`.
/// These are a text parsed into a point in time (`cast_string_to_date_time_mode`), the text of a `DateTime64`
/// (`date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands`), and the text of a value
/// that is written by its serialization with the session `FormatSettings`, such as an `Array` or a `Bool`.
FunctionStability getStabilityOfConversionFunction(const ColumnsWithTypeAndName & arguments, ConversionTarget target, bool uses_cast_settings);

/// The stability of the text of the arguments, written by their serializations with the default `FormatSettings`,
/// as `concat`, `concatWithSeparator` and `format` write the arguments that are not strings. A point in time is written
/// in its time zone. Empty `arguments` stand for any arguments.
FunctionStability getStabilityOfTextOfArguments(const ColumnsWithTypeAndName & arguments);

/// The same for a conversion from one type to another, as `CAST` does it. The elements of arrays, tuples and maps
/// are converted pairwise. The conversion uses the settings of `CAST`, see `getStabilityOfConversionFunction`.
FunctionStability getStabilityOfConversion(const DataTypePtr & from_type, const DataTypePtr & to_type);

/// The same for `CAST` of the argument `from`, whose value is taken into account if it is a constant: a text of a date or
/// a date with time in the format `YYYY-MM-DD[ hh:mm:ss[.fff]]` is parsed in the same way with any `cast_string_to_date_time_mode`.
FunctionStability getStabilityOfConversion(const ColumnWithTypeAndName & from, const DataTypePtr & to_type);

}
