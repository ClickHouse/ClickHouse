#pragma once

#include <type_traits>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnQBit.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnStringHelpers.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnsCommon.h>
#include <Core/AccurateComparison.h>
#include <Core/Settings.h>
#include <Core/Types.h>
#include <Core/callOnTypeIndex.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeTime.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeIPv4andIPv6.h>
#include <DataTypes/DataTypeInterval.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNested.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeQBit.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypeUUID2.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <DataTypes/Serializations/SerializationBool.h>
#include <DataTypes/Serializations/SerializationDecimal.h>
#include <DataTypes/Serializations/SerializationQBit.h>
#include <DataTypes/getLeastSupertype.h>
#include <DataTypes/hasNullable.h>
#include <Formats/FormatSettings.h>
#include <Formats/FormatFactory.h>
#include <Functions/CastOverloadResolver.h>
#include <Functions/DateTimeTransforms.h>
#include <Functions/FieldInterval.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionsCodingIP.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/TransformDateTime64.h>
#include <Functions/TransformTime64.h>
#include <Functions/castTypeToEither.h>
#include <Functions/toFixedString.h>
#include <IO/Operators.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/readFloatText.h>
#include <IO/WriteBufferFromVector.h>
#include <IO/parseDateTimeBestEffort.h>
#include <Interpreters/Context.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/Concepts.h>
#include <Common/Exception.h>
#include <Common/HashTable/HashMap.h>
#include <Common/IPv6ToBinary.h>
#include <Common/StringUtils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/digits10.h>
#include <Common/escapeString.h>
#include <Common/quoteString.h>
#include <base/wide_integer_to_string.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool cast_ipv4_ipv6_default_on_conversion_error;
    extern const SettingsBool cast_keep_nullable;
    extern const SettingsBool cast_string_to_dynamic_use_inference;
    extern const SettingsBool cast_string_to_variant_use_inference;
    extern const SettingsDateTimeOverflowBehavior date_time_overflow_behavior;
    extern const SettingsBool input_format_ipv4_default_on_conversion_error;
    extern const SettingsBool input_format_ipv6_default_on_conversion_error;
    extern const SettingsBool json_use_optimized_type_conversion;
    extern const SettingsBool check_conversion_from_numbers_to_enum;
    extern const SettingsBool precise_float_parsing;
    extern const SettingsBool date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands;
    extern const SettingsDateTimeInputFormat cast_string_to_date_time_mode;
}

namespace ErrorCodes
{
    extern const int ATTEMPT_TO_READ_AFTER_EOF;
    extern const int CANNOT_PARSE_NUMBER;
    extern const int CANNOT_READ_ARRAY_FROM_TEXT;
    extern const int CANNOT_PARSE_INPUT_ASSERTION_FAILED;
    extern const int CANNOT_PARSE_QUOTED_STRING;
    extern const int CANNOT_PARSE_ESCAPE_SEQUENCE;
    extern const int CANNOT_PARSE_DATE;
    extern const int CANNOT_PARSE_DATETIME;
    extern const int CANNOT_PARSE_TEXT;
    extern const int CANNOT_PARSE_UUID;
    extern const int CANNOT_PARSE_IPV4;
    extern const int CANNOT_PARSE_IPV6;
    extern const int TOO_FEW_ARGUMENTS_FOR_FUNCTION;
    extern const int LOGICAL_ERROR;
    extern const int CANNOT_CONVERT_TYPE;
    extern const int ILLEGAL_COLUMN;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NOT_IMPLEMENTED;
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
}

struct FunctionConvertSettings
{
    FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior;
    const bool precise_float_parsing;
    const bool cast_ipv4_ipv6_default_on_conversion_error;
    const bool cast_string_to_variant_use_inference;
    const bool cast_string_to_dynamic_use_inference;
    const bool input_format_ipv4_default_on_conversion_error;
    const bool input_format_ipv6_default_on_conversion_error;
    const bool check_conversion_from_numbers_to_enum;
    const bool date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands;
    const bool cast_keep_nullable;
    const bool json_use_optimized_type_conversion;
    const FormatSettings::DateTimeInputFormat cast_string_to_date_time_mode;
    FormatSettings format_settings;
    /// `format_settings` has too many members to hash one by one; this hashes the session settings it
    /// was derived from instead (see `getFormatSettingsHash`).
    const UInt64 format_settings_hash;
    const TupleElementsMatching tuple_elements_matching;
    /// Without a context, the format settings of the input format reader the cast converts a read column for
    /// (`InternalCastSettings::format_settings`). Only a `String` is parsed with them: a value the cast writes as
    /// text, into a `String` or for the round trip of a `Tuple` or `Map` to `JSON`, keeps the defaults in
    /// `format_settings`, because the output settings of the query are for its output, not for a read column.
    std::optional<FormatSettings> reader_format_settings;

    /// Note: context may be nullptr (i.e. via castColumn())
    explicit FunctionConvertSettings(const ContextPtr & context, FormatSettings::DateTimeOverflowBehavior datetime_overflow_behavior_,
        const InternalCastSettings & internal_settings = {})
        /// Only use context settings if the overflow behavior was not explicitly via createFromSettings
        : date_time_overflow_behavior(context && datetime_overflow_behavior_ == default_date_time_overflow_behavior ? context->getSettingsRef()[Setting::date_time_overflow_behavior].value : datetime_overflow_behavior_)
        , precise_float_parsing(context && context->getSettingsRef()[Setting::precise_float_parsing])
        , cast_ipv4_ipv6_default_on_conversion_error(context && context->getSettingsRef()[Setting::cast_ipv4_ipv6_default_on_conversion_error])
        , cast_string_to_variant_use_inference(context && context->getSettingsRef()[Setting::cast_string_to_variant_use_inference])
        , cast_string_to_dynamic_use_inference(context && context->getSettingsRef()[Setting::cast_string_to_dynamic_use_inference])
        , input_format_ipv4_default_on_conversion_error(context && context->getSettingsRef()[Setting::input_format_ipv4_default_on_conversion_error])
        , input_format_ipv6_default_on_conversion_error(context && context->getSettingsRef()[Setting::input_format_ipv6_default_on_conversion_error])
        , check_conversion_from_numbers_to_enum(context ? context->getSettingsRef()[Setting::check_conversion_from_numbers_to_enum] : internal_settings.check_conversion_from_numbers_to_enum)
        , date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands(context && context->getSettingsRef()[Setting::date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands])
        , cast_keep_nullable(context && context->getSettingsRef()[Setting::cast_keep_nullable])
        , json_use_optimized_type_conversion(!context || context->getSettingsRef()[Setting::json_use_optimized_type_conversion])
        , cast_string_to_date_time_mode(context ? context->getSettingsRef()[Setting::cast_string_to_date_time_mode] : FormatSettings::DateTimeInputFormat::Basic)
        , format_settings(context ? getFormatSettings(context) : FormatSettings{})
        , format_settings_hash(format_settings.source_settings_hash.value_or(0))
        , tuple_elements_matching(internal_settings.tuple_elements_matching)
    {
        if (!context && internal_settings.format_settings)
            reader_format_settings = *internal_settings.format_settings;
    }

    /// The format settings to parse a `String` with.
    [[nodiscard]] const FormatSettings & getFormatSettingsForParsing() const
    {
        return reader_format_settings ? *reader_format_settings : format_settings;
    }

    /// A value a nested JSON CAST writes as text must not depend on the user's presentation settings
    /// (they would change the stored value and diverge from the parser route), so normalize them to
    /// shortest-lossless float text and canonical Boolean tokens.
    static FormatSettings normalizeNestedConversionFormatSettings(FormatSettings fs)
    {
        fs.float_precision = 0;
        fs.bool_true_representation = "true";
        fs.bool_false_representation = "false";
        return fs;
    }

    /// Copy of `base` for a CAST nested inside another conversion: the settings that describe the
    /// user's own top-level CAST are replaced by what the enclosing conversion needs.
    FunctionConvertSettings(
        const FunctionConvertSettings & base,
        FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior_,
        FormatSettings::DateTimeInputFormat cast_string_to_date_time_mode_,
        bool cast_keep_nullable_)
        : date_time_overflow_behavior(date_time_overflow_behavior_)
        , precise_float_parsing(base.precise_float_parsing)
        /// The JSON parser rejects a malformed address, and a string reaches the nested CAST only when
        /// the parser would not infer a type for it (see needsFormatParseFallback). All these flags
        /// describe the user's own CAST, so leaving them on would store a default address for invalid
        /// input, or a number where the parser keeps a string.
        , cast_ipv4_ipv6_default_on_conversion_error(false)
        , cast_string_to_variant_use_inference(base.cast_string_to_variant_use_inference)
        , cast_string_to_dynamic_use_inference(false)
        , input_format_ipv4_default_on_conversion_error(false)
        , input_format_ipv6_default_on_conversion_error(false)
        , check_conversion_from_numbers_to_enum(base.check_conversion_from_numbers_to_enum)
        , date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands(
              base.date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands)
        , cast_keep_nullable(cast_keep_nullable_)
        , json_use_optimized_type_conversion(base.json_use_optimized_type_conversion)
        , cast_string_to_date_time_mode(cast_string_to_date_time_mode_)
        , format_settings(normalizeNestedConversionFormatSettings(base.format_settings))
        , format_settings_hash(base.format_settings_hash)
        , tuple_elements_matching(base.tuple_elements_matching)
    {
    }

    /** The settings a conversion captured decide the values it produces, while its name and the
      * types it was resolved for do not mention them, so whatever keys an expression by a hash has
      * to see them: without this, two sessions that differ only in `precise_float_parsing` build the
      * same key and one serves the other its granule-skip verdicts.
      *
      * Every member is hashed: the captured settings one by one, and `format_settings` through the hash
      * of the session settings it was derived from, which covers each member the text (de)serialization
      * of a converted value can read. A setting added to this struct has to be added here too.
      */
    void updateHash(SipHash & hash) const
    {
        hash.update(date_time_overflow_behavior);
        hash.update(precise_float_parsing);
        hash.update(cast_ipv4_ipv6_default_on_conversion_error);
        hash.update(cast_string_to_variant_use_inference);
        hash.update(cast_string_to_dynamic_use_inference);
        hash.update(input_format_ipv4_default_on_conversion_error);
        hash.update(input_format_ipv6_default_on_conversion_error);
        hash.update(check_conversion_from_numbers_to_enum);
        hash.update(date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands);
        hash.update(cast_keep_nullable);
        hash.update(json_use_optimized_type_conversion);
        hash.update(cast_string_to_date_time_mode);
        hash.update(format_settings_hash);
        hash.update(static_cast<UInt8>(tuple_elements_matching));
        hash.update(reader_format_settings.has_value());
        if (reader_format_settings)
            hash.update(reader_format_settings->source_settings_hash.value_or(0));
    }
};

using FunctionConvertSettingsPtr = std::shared_ptr<const FunctionConvertSettings>;

namespace detail
{

/** Type conversion functions.
  * toType - conversion in "natural way";
  */

UInt32 extractToDecimalScale(const ColumnWithTypeAndName & named_column);


/** Renders the source value of an out-of-range conversion for the exception message.
  * `fmt` cannot format `BFloat16` and refuses to format `UInt8` (which is `char8_t`) as a number,
  * and a cast of a wide integer to `Int64` would wrap around and report a different value.
  */
template <typename FromType>
auto conversionSourceForMessage(const FromType & from)
{
    if constexpr (std::is_same_v<FromType, BFloat16>)
        return static_cast<Float32>(from);
    else if constexpr (std::is_same_v<FromType, UInt8>)
        return static_cast<UInt16>(from);
    else
        return from;
}


/** Conversion of Date to DateTime: adding 00:00:00 time component.
  */
template <FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior = default_date_time_overflow_behavior>
struct ToDateTimeImpl
{
    static constexpr auto name = "toDateTime";

    static UInt32 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
        {
            if (d > MAX_DATETIME_DAY_NUM) [[unlikely]]
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Day number {} is out of bounds of type DateTime", d);
        }
        else if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Saturate)
        {
            d = static_cast<UInt16>(std::min<time_t>(d, MAX_DATETIME_DAY_NUM));
        }
        return static_cast<UInt32>(time_zone.fromDayNum(DayNum(d)));
    }

    static UInt32 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Saturate)
        {
            if (d < 0)
                return 0;
            else if (d > MAX_DATETIME_DAY_NUM)
                d = MAX_DATETIME_DAY_NUM;
        }
        else if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
        {
            if (d < 0 || d > MAX_DATETIME_DAY_NUM) [[unlikely]]
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Value {} is out of bounds of type DateTime", d);
        }
        /// The start of 1970-01-01 is negative ahead of UTC. Even `throw` clamps it to the epoch:
        /// day 0 is also the value behind a NULL, and conversions run on those values too.
        const Int64 seconds = time_zone.fromDayNum(ExtendedDayNum(d));
        if constexpr (date_time_overflow_behavior != FormatSettings::DateTimeOverflowBehavior::Ignore)
            return static_cast<UInt32>(std::max<Int64>(seconds, 0));
        return static_cast<UInt32>(seconds);
    }

    static UInt32 execute(UInt32 dt, const DateLUTImpl & /*time_zone*/)
    {
        return dt;
    }

    static UInt32 execute(Int64 dt64, const DateLUTImpl & /*time_zone*/)
    {
        if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Ignore)
            return static_cast<UInt32>(dt64);
        else
        {
            if (dt64 < 0 || dt64 > MAX_DATETIME_TIMESTAMP)
            {
                if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Saturate)
                    return dt64 < 0 ? 0 : std::numeric_limits<UInt32>::max();
                else
                    throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Value {} is out of bounds of type DateTime", dt64);
            }
            else
                return static_cast<UInt32>(dt64);
        }
    }
};

/** Conversion of Date to Time: adding 00:00:00 time component.
  */
template <FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior = default_date_time_overflow_behavior>
struct ToTimeImpl
{
    static constexpr auto name = "toTime";

    static Int32 execute(UInt16 d, const DateLUTImpl & time_zone)
    {
        if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
        {
            if (d > MAX_DATETIME_DAY_NUM) [[unlikely]]
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Day number {} is out of bounds of type Time", d);
        }
        else if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Saturate)
        {
            d = static_cast<UInt16>(std::min<time_t>(d, MAX_DATETIME_DAY_NUM));
        }
        return static_cast<Int32>(time_zone.fromDayNum(DayNum(static_cast<UInt16>(time_zone.toTime(d)))));
    }

    static Int32 execute(Int32 d, const DateLUTImpl & time_zone)
    {
        if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Saturate)
        {
            d = static_cast<Int32>(std::min<time_t>(d, MAX_DATETIME_DAY_NUM));
        }
        else if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
        {
            if (d > MAX_DATETIME_DAY_NUM) [[unlikely]]
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Value {} is out of bounds of type Time", d);
        }
        return static_cast<Int32>(time_zone.fromDayNum(ExtendedDayNum(static_cast<Int32>(time_zone.toTime(d)))));
    }

    static Int32 execute(UInt32 dt, const DateLUTImpl & time_zone)
    {
        return static_cast<Int32>(time_zone.fromDayNum(ExtendedDayNum(static_cast<Int32>(time_zone.toTime(static_cast<Int32>(dt))))));
    }

    static Int32 execute(Int64 dt64, const DateLUTImpl & time_zone)
    {
        /// Compute local seconds-of-day using timezone offset (aligned with DateTime64 -> Time64).
        /// Reduce modulo 86400 before adding the offset so the sum cannot overflow for extreme dt64 (e.g. INT64_MIN).
        Int64 offset = time_zone.timezoneOffset(dt64);
        Int64 local_seconds = (dt64 % 86400 + offset) % 86400;
        if (local_seconds < 0)
            local_seconds += 86400;

        if (local_seconds > MAX_TIME_TIMESTAMP) [[unlikely]]
        {
            if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
            {
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Value {} is out of bounds of type Time", dt64);
            }
            else if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Saturate)
            {
                return MAX_TIME_TIMESTAMP;
            }
        }

        return static_cast<Int32>(local_seconds);
    }
};

/// Implementation of toDate function.

template <typename FromType, FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior>
requires is_arithmetic_v<FromType>
struct ToDateTransformFromSecondsOrDays
{
    static constexpr auto name = "toDate";

    static NO_SANITIZE_UNDEFINED UInt16 execute(const FromType & from, const DateLUTImpl & time_zone)
    {
        constexpr bool overflow_throw = date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw;

        if constexpr (is_floating_point<FromType>)
        {
            if (!isFinite(from)) [[unlikely]]
                throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Unexpected inf or nan to integer conversion");
        }

        if constexpr (overflow_throw && std::numeric_limits<FromType>::max() > MAX_DATETIME_TIMESTAMP)
        {
            if (accurate::greaterOp(from, MAX_DATETIME_TIMESTAMP)) [[unlikely]]
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Value {} is out of bounds of type Date", conversionSourceForMessage(from));
        }

        if constexpr (is_signed_v<FromType>)
            if (from < 0)
            {
                if constexpr (!overflow_throw)
                    return 0;
                else
                    throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Value {} is out of bounds of type Date", conversionSourceForMessage(from));
            }

        /// if value is smaller (or equal) than maximum day value for Date, than treat it as day num,
        /// otherwise treat it as unix timestamp. This is a bit weird, but we leave this behavior.
        if constexpr (std::numeric_limits<FromType>::max() > DATE_LUT_MAX_DAY_NUM)
            if (from > DATE_LUT_MAX_DAY_NUM) [[unlikely]]
            {
                if constexpr (is_floating_point<FromType>)
                {
                    /// A float-to-integer cast of a value outside the range of `time_t` is undefined behavior
                    /// (the hardware result differs between x86-64 and AArch64), so clamp in the floating-point
                    /// domain first. `Float64` represents every `BFloat16` and `Float32` value
                    /// and `MAX_DATETIME_TIMESTAMP` exactly.
                    if (static_cast<Float64>(from) > static_cast<Float64>(MAX_DATETIME_TIMESTAMP))
                        return static_cast<UInt16>(time_zone.toDayNum(MAX_DATETIME_TIMESTAMP));
                }
                if constexpr (is_integer<FromType> && std::numeric_limits<FromType>::max() > MAX_DATETIME_TIMESTAMP)
                {
                    /// An integer above `Int64::max` (`UInt64` as well as every wide integer) wraps when it is
                    /// cast to `time_t`, escaping the `std::min` clamp below, so compare in the source domain
                    /// before the cast.
                    if (from > static_cast<FromType>(MAX_DATETIME_TIMESTAMP))
                        return static_cast<UInt16>(time_zone.toDayNum(MAX_DATETIME_TIMESTAMP));
                }
                return static_cast<UInt16>(time_zone.toDayNum(std::min(static_cast<time_t>(from), MAX_DATETIME_TIMESTAMP)));
            }

        return static_cast<UInt16>(from);
    }
};

/// Implementation of toDate32 function.

template <typename FromType, FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior>
requires is_arithmetic_v<FromType>
struct ToDate32TransformFromSecondsOrDays
{
    static constexpr auto name = "toDate32";

    static NO_SANITIZE_UNDEFINED Int32 execute(const FromType & from, const DateLUTImpl & time_zone)
    {
        constexpr bool overflow_throw = date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw;

        if constexpr (is_signed_v<FromType>)
        {
            bool is_nan = false;
            if constexpr (is_floating_point<FromType>)
                 is_nan = isNaN(from);
            if (is_nan || from < DATE_LUT_MIN_EXTEND_DAY_NUM)
            {
                if constexpr (overflow_throw)
                    throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Timestamp value {} is out of bounds of type Date32", conversionSourceForMessage(from));
                return DATE_LUT_MIN_EXTEND_DAY_NUM;
            }
        }

        if constexpr (overflow_throw && std::numeric_limits<FromType>::max() > MAX_DATE32_TIMESTAMP)
            if (accurate::greaterOp(from, MAX_DATE32_TIMESTAMP)) [[unlikely]]
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Timestamp value {} is out of bounds of type Date32", conversionSourceForMessage(from));

        if constexpr (std::numeric_limits<FromType>::max() > DATE_LUT_MAX_EXTEND_DAY_NUM)
            if (from > DATE_LUT_MAX_EXTEND_DAY_NUM)
            {
                /// Casting a huge floating-point value directly to Int64 is undefined behaviour and yields
                /// different results across architectures (e.g. INT64_MIN on x86 vs saturation on AArch64),
                /// which would then map far outside the Date32 range. Cap it in the floating-point domain first.
                /// Note: pass DateLUTImpl::Time, not time_t - on Darwin time_t is a different type (long vs
                /// long long), so the out-of-LUT-range escape path in toDayNum would not be taken and
                /// timestamps beyond 2299 would saturate to the LUT end instead of 9999-12-31.
                if constexpr (is_floating_point<FromType>)
                    return time_zone.toDayNum(static_cast<DateLUTImpl::Time>(std::min(static_cast<double>(from), static_cast<double>(MAX_DATE32_TIMESTAMP))));
                /// Compare in the source domain: `toDate32` also accepts UInt128 / UInt256, and narrowing a value
                /// above INT64_MAX to DateLUTImpl::Time first wraps around, which would map it near the epoch
                /// instead of saturating at the upper boundary of Date32.
                if (accurate::greaterOp(from, MAX_DATE32_TIMESTAMP))
                    return time_zone.toDayNum(static_cast<DateLUTImpl::Time>(MAX_DATE32_TIMESTAMP));
                return time_zone.toDayNum(static_cast<DateLUTImpl::Time>(from));
            }

        return static_cast<Int32>(from);
    }
};

/// Implementation of toDateTime function.

template <typename FromType, typename ToType, FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior>
struct ToDateTimeTransform64
{
    static constexpr auto name = "toDateTime";

    static NO_SANITIZE_UNDEFINED ToType execute(const FromType & from, const DateLUTImpl &)
    {
        if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
        {
            if (from > MAX_DATETIME_TIMESTAMP) [[unlikely]]
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Timestamp value {} is out of bounds of type DateTime", conversionSourceForMessage(from));
        }

        /// `from` is unsigned: compare in the unsigned domain before any signed cast. Otherwise a value above
        /// `Int64::max` wraps to a negative `time_t` and passes the clamp unchanged instead of saturating.
        if (from > MAX_DATETIME_TIMESTAMP)
            return static_cast<ToType>(MAX_DATETIME_TIMESTAMP);
        return static_cast<ToType>(from);
    }
};

template <typename FromType, typename ToType, FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior>
struct ToDateTimeTransformSigned
{
    static constexpr auto name = "toDateTime";

    static NO_SANITIZE_UNDEFINED ToType execute(const FromType & from, const DateLUTImpl &)
    {
        if (from < 0)
        {
            if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Timestamp value {} is out of bounds of type DateTime", conversionSourceForMessage(from));
            else
                return 0;
        }
        return from;
    }
};

template <typename FromType, typename ToType, FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior>
struct ToDateTimeTransform64Signed
{
    static constexpr auto name = "toDateTime";

    static NO_SANITIZE_UNDEFINED ToType execute(const FromType & from, const DateLUTImpl &)
    {
        if constexpr (is_floating_point<FromType>)
        {
            if (!isFinite(from)) [[unlikely]]
                throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Unexpected inf or nan to integer conversion");
        }

        if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
        {
            if (from < 0 || accurate::greaterOp(from, MAX_DATETIME_TIMESTAMP)) [[unlikely]]
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Timestamp value {} is out of bounds of type DateTime", conversionSourceForMessage(from));
        }

        if (from < 0)
            return 0;

        if constexpr (is_floating_point<FromType>)
        {
            /// A float-to-integer cast of a value outside the range of `time_t` is undefined behavior
            /// (the hardware result differs between x86-64 and AArch64), so clamp in the floating-point
            /// domain first. `Float64` represents every `BFloat16` and `Float32` value
            /// and `MAX_DATETIME_TIMESTAMP` exactly.
            if (static_cast<Float64>(from) > static_cast<Float64>(MAX_DATETIME_TIMESTAMP))
                return static_cast<ToType>(MAX_DATETIME_TIMESTAMP);
        }

        if constexpr (is_big_int_v<FromType>)
        {
            /// Compared in the source domain: casting a 128- or 256-bit value to `time_t` first
            /// truncates it, and a value far above the range would pass the clamp as a small timestamp.
            if (from > FromType(MAX_DATETIME_TIMESTAMP))
                return static_cast<ToType>(MAX_DATETIME_TIMESTAMP);
            return static_cast<ToType>(static_cast<time_t>(from));
        }
        else
            return static_cast<ToType>(std::min(time_t(from), time_t(MAX_DATETIME_TIMESTAMP)));
    }
};

template <FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior>
struct ToDateTransformFromTime64
{
    static constexpr auto name = "toDate";

    static UInt16 execute(Int64 seconds, const DateLUTImpl &)
    {
        /// `Time64` has no timezone. Preserve the historical Parquet `TIME` conversion,
        /// which used a `DateTime64` value in UTC before converting to `Date`.
        return ToDateImpl<date_time_overflow_behavior>::execute(seconds, DateLUT::instance("UTC"));
    }
};

struct ToDate32TransformFromTime64
{
    static constexpr auto name = "toDate32";

    static Int32 execute(Int64 seconds, const DateLUTImpl &)
    {
        return ToDate32Impl::execute(seconds, DateLUT::instance("UTC"));
    }
};

template <FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior>
struct ToDateTimeTransformFromTime
{
    static constexpr auto name = "toDateTime";

    /// `Time` is a timezone-unaware count of seconds of a clock reading. Reinterpret the value as
    /// seconds since the epoch - the same convention as the `Time64` path - instead of letting the
    /// `Int32` overload of `ToDateTimeImpl` read it as a day number.
    static UInt32 execute(Int32 seconds, const DateLUTImpl &)
    {
        return ToDateTimeImpl<date_time_overflow_behavior>::execute(static_cast<Int64>(seconds), DateLUT::instance("UTC"));
    }
};


struct ToDateTime64TransformFromTime
{
    static constexpr auto name = "toDateTime64";

    const DateTime64::NativeType scale_multiplier;

    ToDateTime64TransformFromTime(UInt32 scale) /// NOLINT
        : scale_multiplier(DecimalUtils::scaleMultiplier<DateTime64::NativeType>(scale))
    {}

    [[nodiscard]] DateTime64::NativeType execute(Int32 d, const DateLUTImpl & /*time_zone*/) const
    {
        /// An `Int32` multiplied by at most 10^9 always fits, so it is a plain multiplication, see `ToDateTime64Transform`.
        return static_cast<DateTime64::NativeType>(d) * scale_multiplier;
    }
};

/** Conversion of numeric to Time
  */

template <typename FromType, typename ToType, FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior>
struct ToTimeTransformFromDateTime
{
    static constexpr auto name = "toTime";

    static NO_SANITIZE_UNDEFINED ToType execute(const FromType & from, const DateLUTImpl & time_zone)
    {
        auto utc_seconds = from;
        /// Compute local seconds-of-day using timezone offset (aligned with DateTime64 -> Time64)
        Int64 offset = time_zone.timezoneOffset(utc_seconds);
        /// compute local time-of-day in seconds
        Int64 local_seconds = (static_cast<Int64>(utc_seconds) + offset) % 86400;
        if (local_seconds < 0)
            local_seconds += 86400;

        if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
        {
            if (local_seconds > MAX_TIME_TIMESTAMP) [[unlikely]]
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Timestamp value {} is out of bounds of type Time", conversionSourceForMessage(from));
        }

        return static_cast<ToType>(std::min(time_t(local_seconds), time_t(MAX_TIME_TIMESTAMP)));
    }
};

template <typename FromType, typename ToType, FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior>
struct ToTimeTransform64
{
    static constexpr auto name = "toTime";

    static NO_SANITIZE_UNDEFINED ToType execute(const FromType & from, const DateLUTImpl &)
    {
        /// This transform is used for unsigned sources only, so no lower-bound check is needed.
        if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
        {
            if (from > MAX_TIME_TIMESTAMP) [[unlikely]]
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Timestamp value {} is out of bounds of type Time", conversionSourceForMessage(from));
        }

        /// `from` is unsigned: compare in the unsigned domain before any signed cast. Otherwise a value above
        /// `Int64::max` wraps to a negative `time_t` and passes the clamp unchanged instead of saturating.
        if (from > MAX_TIME_TIMESTAMP)
            return static_cast<ToType>(MAX_TIME_TIMESTAMP);
        return static_cast<ToType>(from);
    }
};

template <typename FromType, typename ToType, FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior>
struct ToTimeTransform64Signed
{
    static constexpr auto name = "toTime";

    static NO_SANITIZE_UNDEFINED ToType execute(const FromType & from, const DateLUTImpl &)
    {
        if constexpr (is_floating_point<FromType>)
        {
            if (!isFinite(from)) [[unlikely]]
                throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Unexpected inf or nan to integer conversion");
        }

        if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
        {
            if (from < (-1 * MAX_TIME_TIMESTAMP) || from > MAX_TIME_TIMESTAMP) [[unlikely]]
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Timestamp value {} is out of bounds of type Time", conversionSourceForMessage(from));
        }

        if constexpr (is_floating_point<FromType>)
        {
            /// A float-to-integer cast of a value outside the range of `time_t` is undefined behavior
            /// (the hardware result differs between x86-64 and AArch64), so clamp in the floating-point
            /// domain first. `Float64` represents every `BFloat16` and `Float32` value
            /// and `MAX_TIME_TIMESTAMP` exactly.
            if (static_cast<Float64>(from) > static_cast<Float64>(MAX_TIME_TIMESTAMP))
                return static_cast<ToType>(MAX_TIME_TIMESTAMP);
            if (static_cast<Float64>(from) < static_cast<Float64>(-1 * MAX_TIME_TIMESTAMP))
                return static_cast<ToType>(-1 * MAX_TIME_TIMESTAMP);
        }

        /// Compare in the domain of the source type: a cast to `time_t` would truncate wide integers
        /// (`(U)Int128`, `(U)Int256`) and let an out-of-range value pass the clamp.
        if (from > MAX_TIME_TIMESTAMP)
            return static_cast<ToType>(MAX_TIME_TIMESTAMP);
        if (from < -MAX_TIME_TIMESTAMP)
            return static_cast<ToType>(-MAX_TIME_TIMESTAMP);
        return static_cast<ToType>(from);
    }
};

/** Conversion of numeric to DateTime64
  */

template <typename FromType, FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior>
struct ToDateTime64TransformUnsigned
{
    static constexpr auto name = "toDateTime64";

    const DateTime64::NativeType scale_multiplier;
    /// The upper bound is scale-dependent because ticks are stored in an Int64 (see maxWholeSecondsForDateTime64).
    /// The source is a count of whole seconds, so that is the bound an unrepresentable value is detected
    /// against, while saturation goes to the greatest value of the target - the last representable tick.
    /// Both are computed once here rather than for every row: the bound involves an integer division.
    const time_t max_whole;
    const DateTime64::NativeType max_ticks;

    ToDateTime64TransformUnsigned(UInt32 scale) /// NOLINT
        : scale_multiplier(DecimalUtils::scaleMultiplier<DateTime64::NativeType>(scale))
        , max_whole(maxWholeSecondsForDateTime64(scale_multiplier))
        , max_ticks(maxTicksForDateTime64(scale_multiplier))
    {}

    [[nodiscard]] NO_SANITIZE_UNDEFINED DateTime64::NativeType execute(FromType from, const DateLUTImpl &) const
    {
        /// `from` is unsigned: compare in the unsigned domain before any signed cast. Otherwise a value above
        /// `Int64::max` (e.g. `18446744073709551615`) would first be converted to a negative `time_t` and
        /// produce a pre-epoch value instead of saturating.
        if (accurate::greaterOp(from, max_whole)) [[unlikely]]
        {
            if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Timestamp value {} is out of bounds of type DateTime64", conversionSourceForMessage(from));
            else
                return max_ticks;
        }
        /// The value is within the bound, so the narrowing cast is well defined (a wide integer has no implicit
        /// conversion to `Int64` anyway) and the product cannot overflow, which makes a checked multiplication redundant.
        return static_cast<time_t>(from) * scale_multiplier;
    }
};

template <typename FromType, FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior>
struct ToDateTime64TransformSigned
{
    static constexpr auto name = "toDateTime64";

    const DateTime64::NativeType scale_multiplier;
    /// The bounds are scale-dependent because ticks are stored in an Int64 (see maxWholeSecondsForDateTime64).
    /// The source is a count of whole seconds, so that is the bound an unrepresentable value is detected
    /// against, while saturation goes to the extreme value of the target - the last representable tick.
    /// All of them are computed once here rather than for every row: the bounds involve an integer division.
    const time_t min_whole;
    const time_t max_whole;
    const DateTime64::NativeType min_ticks;
    const DateTime64::NativeType max_ticks;

    ToDateTime64TransformSigned(UInt32 scale) /// NOLINT
        : scale_multiplier(DecimalUtils::scaleMultiplier<DateTime64::NativeType>(scale))
        , min_whole(minWholeSecondsForDateTime64(scale_multiplier))
        , max_whole(maxWholeSecondsForDateTime64(scale_multiplier))
        , min_ticks(minTicksForDateTime64(scale_multiplier))
        , max_ticks(maxTicksForDateTime64(scale_multiplier))
    {}

    [[nodiscard]] NO_SANITIZE_UNDEFINED DateTime64::NativeType execute(FromType from, const DateLUTImpl &) const
    {
        const bool below = accurate::lessOp(from, min_whole);
        const bool above = accurate::greaterOp(from, max_whole);
        if (below || above) [[unlikely]]
        {
            if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Timestamp value {} is out of bounds of type DateTime64", conversionSourceForMessage(from));
            else
                return below ? min_ticks : max_ticks;
        }
        /// Within `[min_whole, max_whole]` the product fits the `Int64` ticks by construction of the bounds.
        return static_cast<time_t>(from) * scale_multiplier;
    }
};

template <typename FromDataType, typename FromType, FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior>
struct ToDateTime64TransformFloat
{
    static constexpr auto name = "toDateTime64";

    const UInt32 scale;
    const DateTime64::NativeType scale_multiplier;
    /// The representable window in ticks, in the domain of the source: a floating-point source can land inside
    /// the last representable second, so a whole-seconds bound would reject a representable value. Clamping to
    /// the calendar-wide [MIN_DATETIME64_TIMESTAMP, MAX_DATETIME64_TIMESTAMP] window instead would still let
    /// precision 8/9 inputs overflow the Int64 in convertToDecimal and surface DECIMAL_OVERFLOW rather than
    /// saturating, so the bounds have to be scale-dependent.
    const Int64 min_ticks;
    const Int64 max_ticks;
    const FromType min_ticks_in_source_domain;
    const FromType max_ticks_in_source_domain;

    ToDateTime64TransformFloat(UInt32 scale_) /// NOLINT
        : scale(scale_)
        , scale_multiplier(DecimalUtils::scaleMultiplier<DateTime64::NativeType>(scale))
        , min_ticks(minTicksForDateTime64(scale_multiplier))
        , max_ticks(maxTicksForDateTime64(scale_multiplier))
        , min_ticks_in_source_domain(floatBoundNotBelow<FromType>(min_ticks))
        , max_ticks_in_source_domain(floatBoundNotAbove<FromType>(max_ticks))
    {}

    [[nodiscard]] NO_SANITIZE_UNDEFINED DateTime64::NativeType execute(FromType from, const DateLUTImpl &) const
    {
        /// Compare in the tick domain, the same way convertToDecimal computes the result below. Every comparison
        /// with a NaN is false, so a NaN falls through to convertToDecimal, which reports it as before.
        const FromType ticks = from * static_cast<FromType>(scale_multiplier);
        const bool below = ticks < min_ticks_in_source_domain;
        const bool above = ticks > max_ticks_in_source_domain;

        if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
        {
            if (below || above) [[unlikely]]
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Timestamp value {} is out of bounds of type DateTime64", conversionSourceForMessage(from));
        }

        if (below)
            return min_ticks;
        if (above)
            return max_ticks;
        if (isNaN(ticks)) [[unlikely]]
            /// Not representable at all; convertToDecimal reports it, as it did before this check existed.
            return convertToDecimal<FromDataType, DataTypeDateTime64>(from, scale);
        /// Both bounds are inside the Int64, so the truncating cast is well defined; it truncates towards zero,
        /// exactly like convertToDecimal.
        return static_cast<DateTime64::NativeType>(ticks);
    }

    /// A `BFloat16` source is widened to the carrier type the transform computes in; the conversion is exact.
    [[nodiscard]] DateTime64::NativeType execute(BFloat16 from, const DateLUTImpl & time_zone) const
    {
        return execute(static_cast<FromType>(from), time_zone);
    }
};

template <FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior>
struct ToDateTime64Transform
{
    static constexpr auto name = "toDateTime64";

    const DateTime64::NativeType scale_multiplier;
    /// The bounds for a `Date32`, as in `ToDateTime64TransformSigned`: computed once here rather than for every row,
    /// because they involve an integer division.
    const time_t min_whole;
    const time_t max_whole;
    const DateTime64::NativeType min_ticks;
    const DateTime64::NativeType max_ticks;

    ToDateTime64Transform(UInt32 scale) /// NOLINT
        : scale_multiplier(DecimalUtils::scaleMultiplier<DateTime64::NativeType>(scale))
        , min_whole(minWholeSecondsForDateTime64(scale_multiplier))
        , max_whole(maxWholeSecondsForDateTime64(scale_multiplier))
        , min_ticks(minTicksForDateTime64(scale_multiplier))
        , max_ticks(maxTicksForDateTime64(scale_multiplier))
    {}

    [[nodiscard]] DateTime64::NativeType execute(UInt16 d, const DateLUTImpl & time_zone) const
    {
        /*
         * Previous implementation delegated to ToDateTimeImpl, which returns a
         * UInt32 unix timestamp and therefore saturates at 0xFFFFFFFF (2106-02-07).
         * This caused overflows when casting Date values beyond that day to
         * DateTime64.
         *
         * Compute the timestamp directly in 64-bit space from the day number so we
         * can represent the full range supported by DateTime64.
         */
        Int64 dt = static_cast<Int64>(time_zone.fromDayNum(DayNum(d)));
        /// A `Date` ends in 2149 and the scale is at most 9, so the product always fits, and it is a plain multiplication.
        /// `decimalFromComponentsWithMultiplier` would spend a division and two overflow checks on every value
        /// (the division is the remainder of the fractional part, which is zero here).
        return dt * scale_multiplier;
    }

    [[nodiscard]] DateTime64::NativeType execute(Int32 d, const DateLUTImpl & time_zone) const
    {
        Int64 dt = static_cast<Int64>(time_zone.fromDayNum(ExtendedDayNum(d)));
        /// Date32 reaches 9999-12-31, whose whole-seconds value (253402214400) overflows the Int64 DateTime64 ticks
        /// at high precision (e.g. * 10^9 at scale 9 exceeds Int64::max). Reject or clamp to the scale-dependent
        /// bounds before multiplying, matching the numeric ToDateTime64Transform* transforms; otherwise
        /// the multiplication overflows. The Date (UInt16, up to 2149) and DateTime (UInt32, up to
        /// 2106) source overloads stay below these bounds at every scale, so only the Date32 overload needs this.
        if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
        {
            if (dt < min_whole || dt > max_whole) [[unlikely]]
                throw Exception(
                    ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                    "Timestamp value {} is out of bounds of type DateTime64 with this precision", dt);
        }
        /// The source is a whole day, so the bound is in whole seconds, while saturation goes to the extreme
        /// value of the target - the last representable tick.
        if (dt < min_whole)
            return min_ticks;
        if (dt > max_whole)
            return max_ticks;
        /// Within `[min_whole, max_whole]` the product fits the `Int64` ticks by construction of the bounds.
        return dt * scale_multiplier;
    }

    [[nodiscard]] DateTime64::NativeType execute(UInt32 dt, const DateLUTImpl & /*time_zone*/) const
    {
        /// A `DateTime` ends in 2106, so the product always fits as well.
        return static_cast<DateTime64::NativeType>(dt) * scale_multiplier;
    }
};

/** Conversion of numeric to Time64
  */

template <typename FromType, FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior>
struct ToTime64TransformUnsigned
{
    static constexpr auto name = "toTime64";

    const Time64::NativeType scale_multiplier;

    ToTime64TransformUnsigned(UInt32 scale) /// NOLINT
        : scale_multiplier(DecimalUtils::scaleMultiplier<Time64::NativeType>(scale))
    {}

    [[nodiscard]] NO_SANITIZE_UNDEFINED Time64::NativeType execute(FromType from, const DateLUTImpl & /*time_zone*/) const
    {
        if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
        {
            if (from > MAX_TIME_TIMESTAMP) [[unlikely]]
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Timestamp value {} is out of bounds of type Time64", conversionSourceForMessage(from));
        }

        /// clamp in unsigned domain to avoid wrong when casting UInt64 above INT64_MAX to time_t
        if (accurate::greaterOp(from, MAX_TIME_TIMESTAMP))
            return maxTicksForTime64(scale_multiplier);
        /// At most `MAX_TIME_TIMESTAMP` here, so the product always fits, and it is a plain multiplication.
        return static_cast<time_t>(from) * scale_multiplier;
    }
};

template <typename FromType, FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior>
struct ToTime64TransformSigned
{
    static constexpr auto name = "toTime64";

    const Time64::NativeType scale_multiplier;

    ToTime64TransformSigned(UInt32 scale) /// NOLINT
        : scale_multiplier(DecimalUtils::scaleMultiplier<Time64::NativeType>(scale))
    {}

    [[nodiscard]] NO_SANITIZE_UNDEFINED Time64::NativeType execute(FromType from, const DateLUTImpl & /*time_zone*/) const
    {
        if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
        {
            if (from < (-1 * MAX_TIME_TIMESTAMP) || from > MAX_TIME_TIMESTAMP) [[unlikely]]
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Timestamp value {} is out of bounds of type Time64", conversionSourceForMessage(from));
        }

        /// For Saturate / Ignore overflow modes the value still has to be clamped to the representable
        /// Time64 range. Otherwise two casts can produce Time64 values that render identically as e.g.
        /// '999:59:59.000' but compare as different, because the underlying decimal stores the raw input.
        /// The source is a count of whole seconds, so that is the bound, while saturation goes to the extreme
        /// value of the target - the last representable tick.
        if (accurate::lessOp(from, -static_cast<Int64>(MAX_TIME_TIMESTAMP)))
            return -maxTicksForTime64(scale_multiplier);
        if (accurate::greaterOp(from, MAX_TIME_TIMESTAMP))
            return maxTicksForTime64(scale_multiplier);
        /// Within `[-MAX_TIME_TIMESTAMP, MAX_TIME_TIMESTAMP]` here, so the product always fits, and it is a plain multiplication.
        return static_cast<Int64>(from) * scale_multiplier;
    }
};

template <typename FromDataType, typename FromType, FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior>
struct ToTime64TransformFloat
{
    static constexpr auto name = "toTime64";

    const UInt32 scale;
    const Time64::NativeType scale_multiplier;
    /// Time64 has a much narrower representable range than DateTime64; clamping to the DateTime64 bounds would
    /// let casts pass values up to ~MAX_DATETIME64_TIMESTAMP through to the underlying decimal, producing Time64
    /// values that display correctly but compare as different from the saturated maximum. The bound is expressed
    /// in ticks rather than in whole seconds, because a floating-point source can land inside the last
    /// representable second: `999:59:59.5` is a perfectly good Time64(1) value.
    const Int64 max_ticks;
    const FromType min_ticks_in_source_domain;
    const FromType max_ticks_in_source_domain;

    ToTime64TransformFloat(UInt32 scale_) /// NOLINT
        : scale(scale_)
        , scale_multiplier(DecimalUtils::scaleMultiplier<Time64::NativeType>(scale))
        , max_ticks(maxTicksForTime64(scale_multiplier))
        , min_ticks_in_source_domain(floatBoundNotBelow<FromType>(-max_ticks))
        , max_ticks_in_source_domain(floatBoundNotAbove<FromType>(max_ticks))
    {}

    [[nodiscard]] NO_SANITIZE_UNDEFINED Time64::NativeType execute(FromType from, const DateLUTImpl &) const
    {
        /// Compare in the tick domain, the same way convertToDecimal computes the result below. Every comparison
        /// with a NaN is false, so a NaN falls through to convertToDecimal, which reports it as before.
        const FromType ticks = from * static_cast<FromType>(scale_multiplier);
        const bool below = ticks < min_ticks_in_source_domain;
        const bool above = ticks > max_ticks_in_source_domain;

        if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
        {
            if (below || above) [[unlikely]]
                throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE, "Timestamp value {} is out of bounds of type Time64", conversionSourceForMessage(from));
        }

        if (below)
            return -max_ticks;
        if (above)
            return max_ticks;
        if (isNaN(ticks)) [[unlikely]]
            /// Not representable at all; convertToDecimal reports it, as it did before this check existed.
            return convertToDecimal<FromDataType, DataTypeTime64>(from, scale);
        /// Both bounds are inside the Int64, so the truncating cast is well defined; it truncates towards zero,
        /// exactly like convertToDecimal.
        return static_cast<Time64::NativeType>(ticks);
    }

    /// A `BFloat16` source is widened to the carrier type the transform computes in; the conversion is exact.
    [[nodiscard]] Time64::NativeType execute(BFloat16 from, const DateLUTImpl & time_zone) const
    {
        return execute(static_cast<FromType>(from), time_zone);
    }
};

struct ToTime64Transform
{
    static constexpr auto name = "toTime64";

    const Time64::NativeType scale_multiplier;

    ToTime64Transform(UInt32 scale) /// NOLINT
        : scale_multiplier(DecimalUtils::scaleMultiplier<Time64::NativeType>(scale))
    {}

    [[nodiscard]] Time64::NativeType execute(UInt16 d, const DateLUTImpl & time_zone) const
    {
        const auto dt = ToTimeImpl<>::execute(d, time_zone);
        return execute(dt, time_zone);
    }

    [[nodiscard]] Time64::NativeType execute(Int32 d, const DateLUTImpl & /*time_zone*/) const
    {
        /// `Time` stores seconds (or total seconds for hhh:mm:ss). Preserve the value and add the scale.
        /// An `Int32` multiplied by at most 10^9 always fits, so it is a plain multiplication.
        return static_cast<Time64::NativeType>(d) * scale_multiplier;
    }

    [[nodiscard]] Time64::NativeType execute(UInt32 dt, const DateLUTImpl & time_zone) const
    {
        /// Compute local seconds-of-day using timezone offset at this moment.
        Int64 offset = time_zone.timezoneOffset(dt);
        Int64 local_seconds = (static_cast<Int64>(dt) + offset) % 86400;
        if (local_seconds < 0)
            local_seconds += 86400;
        /// Less than a day, so the product always fits, and it is a plain multiplication.
        return local_seconds * scale_multiplier;
    }
};

/** Transformation of numbers, dates, datetimes to strings: through formatting.
  */
template <typename DataType>
struct FormatImpl
{
    /// Inlined into the per-value loops of every conversion, whichever translation unit instantiates them.
    template <typename ReturnType = void>
    ALWAYS_INLINE static ReturnType execute(IntTextArgument<typename DataType::FieldType> x, WriteBuffer & wb, const DataType *, const DateLUTImpl *)
    {
        if constexpr (is_floating_point<typename DataType::FieldType>)
            writeFloatText(x, wb);
        else
            writeText(x, wb);
        return ReturnType(true);
    }
};

template <>
struct FormatImpl<DataTypeUUID2>
{
    template <typename ReturnType = void>
    static ReturnType execute(const DataTypeUUID2::FieldType x, WriteBuffer & wb, const DataTypeUUID2 *, const DateLUTImpl *)
    {
        /// `UUID2` stores the value in the big-endian (correctly-sorting) layout; convert to the logical `UUID`
        /// layout before formatting to the canonical textual representation.
        writeText(UUIDHelpers::swapHalves(x), wb);
        return ReturnType(true);
    }
};

template <>
struct FormatImpl<DataTypeDate>
{
    template <typename ReturnType = void>
    static ReturnType execute(const DataTypeDate::FieldType x, WriteBuffer & wb, const DataTypeDate *, const DateLUTImpl * time_zone)
    {
        writeDateText(DayNum(x), wb, *time_zone);
        return ReturnType(true);
    }
};

template <>
struct FormatImpl<DataTypeDate32>
{
    template <typename ReturnType = void>
    static ReturnType execute(const DataTypeDate32::FieldType x, WriteBuffer & wb, const DataTypeDate32 *, const DateLUTImpl * time_zone)
    {
        writeDateText(ExtendedDayNum(x), wb, *time_zone);
        return ReturnType(true);
    }
};

template <>
struct FormatImpl<DataTypeDateTime>
{
    template <typename ReturnType = void>
    static ReturnType execute(const DataTypeDateTime::FieldType x, WriteBuffer & wb, const DataTypeDateTime *, const DateLUTImpl * time_zone)
    {
        writeDateTimeText(x, wb, *time_zone);
        return ReturnType(true);
    }
};

template <>
struct FormatImpl<DataTypeDateTime64>
{
    template <typename ReturnType = void>
    static ReturnType execute(const DataTypeDateTime64::FieldType x, WriteBuffer & wb, const DataTypeDateTime64 * type, const DateLUTImpl * time_zone)
    {
        writeDateTimeText(DateTime64(x), type->getScale(), wb, *time_zone);
        return ReturnType(true);
    }
};

template <>
struct FormatImpl<DataTypeTime>
{
    template <typename ReturnType = void>
    static ReturnType execute(const DataTypeTime::FieldType x, WriteBuffer & wb, const DataTypeTime *, const DateLUTImpl * time_zone)
    {
        writeTimeText(x, wb, *time_zone);
        return ReturnType(true);
    }
};

template <>
struct FormatImpl<DataTypeTime64>
{
    template <typename ReturnType = void>
    static ReturnType execute(const DataTypeTime64::FieldType x, WriteBuffer & wb, const DataTypeTime64 * type, const DateLUTImpl *)
    {
        writeTime64Text(Time64(x), type->getScale(), wb);
        return ReturnType(true);
    }
};


template <typename FieldType>
struct FormatImpl<DataTypeEnum<FieldType>>
{
    template <typename ReturnType = void>
    static ReturnType execute(const FieldType x, WriteBuffer & wb, const DataTypeEnum<FieldType> * type, const DateLUTImpl *)
    {
        static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

        if constexpr (throw_exception)
        {
            writeString(type->getNameForValue(x), wb);
        }
        else
        {
            std::string_view res;
            bool is_ok = type->getNameForValue(x, res);
            if (is_ok)
                writeString(res, wb);
            return ReturnType(is_ok);
        }
    }
};

template <typename FieldType>
struct FormatImpl<DataTypeDecimal<FieldType>>
{
    template <typename ReturnType = void>
    static ReturnType execute(const FieldType x, WriteBuffer & wb, const DataTypeDecimal<FieldType> * type, const DateLUTImpl *)
    {
        writeText(x, type->getScale(), wb, false);
        return ReturnType(true);
    }
};

ColumnUInt8::MutablePtr copyNullMap(ColumnPtr col);

/// Creates the `Nullable` result of a conversion. The null map is not kept if it has no NULLs.
ColumnPtr createNullableResult(IColumn::MutablePtr col_to, ColumnUInt8::MutablePtr null_map);

/// Whether the conversion of a value of `from` to `to` can throw, like `CAST` of `nan` to an integer.
/// The value under a NULL is converted too, and `if` or `nullIf` can leave such a value there.
bool conversionCanRejectValue(const IDataType & from, const IDataType & to, FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior);


/// Generic conversion of any type to String or FixedString via serialization to text.
template <typename StringColumnType>
struct ConvertImplGenericToString
{
    static ColumnPtr execute(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t /*input_rows_count*/, const FormatSettings & format_settings)
    {
        static_assert(std::is_same_v<StringColumnType, ColumnString> || std::is_same_v<StringColumnType, ColumnFixedString>,
                "Can be used only to serialize to ColumnString or ColumnFixedString");

        ColumnUInt8::MutablePtr null_map = copyNullMap(arguments[0].column);

        const auto & col_with_type_and_name = columnGetNested(arguments[0]);
        const IDataType & type = *col_with_type_and_name.type;
        const IColumn & col_from = *col_with_type_and_name.column;

        size_t size = col_from.size();
        auto col_to = removeNullable(result_type)->createColumn();

        {
            ColumnStringHelpers::WriteHelper<StringColumnType> write_helper(
                    assert_cast<StringColumnType &>(*col_to),
                    size);

            auto & write_buffer = write_helper.getWriteBuffer();

            auto serialization = type.getDefaultSerialization();
            for (size_t row = 0; row < size; ++row)
            {
                if (!null_map || !null_map->getData()[row])
                    serialization->serializeText(col_from, row, write_buffer, format_settings);
                write_helper.finishRow();
            }

            write_helper.finalize();
        }

        if (result_type->isNullable() && null_map)
            return createNullableResult(std::move(col_to), std::move(null_map));
        return col_to;
    }
};

/** Conversion of time_t to UInt16, Int32, UInt32
  */
template <typename DataType>
void convertFromTime(typename DataType::FieldType & x, time_t & time)
{
    x = time;
}

template <>
inline void convertFromTime<DataTypeDateTime>(DataTypeDateTime::FieldType & x, time_t & time)
{
    if (unlikely(time < 0))
        x = 0;
    else if (unlikely(time > MAX_DATETIME_TIMESTAMP))
        x = MAX_DATETIME_TIMESTAMP;
    else
        x = static_cast<UInt32>(time);
}

template <>
inline void convertFromTime<DataTypeTime>(DataTypeTime::FieldType & x, time_t & time)
{
    if (unlikely(time > MAX_TIME_TIMESTAMP))
        x = MAX_TIME_TIMESTAMP;
    else
        x = static_cast<Int32>(time);
}

/** Conversion of strings to numbers, dates, datetimes: through parsing.
  */
template <typename DataType>
void parseImpl(typename DataType::FieldType & x, ReadBuffer & rb, const DateLUTImpl *, bool precise_float_parsing, bool)
{
    if constexpr (is_floating_point<typename DataType::FieldType>)
    {
        if (precise_float_parsing)
            readFloatTextPrecise(x, rb);
        else
            readFloatImpreciseForCompatibility(x, rb);
    }
    else
        readText(x, rb);
}

template <>
inline void parseImpl<DataTypeDate>(DataTypeDate::FieldType & x, ReadBuffer & rb, const DateLUTImpl * time_zone, bool, bool saturate_on_overflow)
{
    DayNum tmp(0);
    readDateText(tmp, rb, *time_zone, saturate_on_overflow);
    x = tmp;
}

template <>
inline void parseImpl<DataTypeDate32>(DataTypeDate32::FieldType & x, ReadBuffer & rb, const DateLUTImpl * time_zone, bool, bool saturate_on_overflow)
{
    ExtendedDayNum tmp(0);
    readDateText(tmp, rb, *time_zone, saturate_on_overflow);
    x = tmp;
}


// NOTE: no need of extra overload of DateTime64, since readDateTimeText64 has different signature and that case is explicitly handled in the calling code.
template <>
inline void parseImpl<DataTypeDateTime>(DataTypeDateTime::FieldType & x, ReadBuffer & rb, const DateLUTImpl * time_zone, bool, bool saturate_on_overflow)
{
    time_t time = 0;
    readDateTimeText(time, rb, *time_zone, saturate_on_overflow);
    convertFromTime<DataTypeDateTime>(x, time);
}

template <>
inline void parseImpl<DataTypeTime>(DataTypeTime::FieldType & x, ReadBuffer & rb, const DateLUTImpl * time_zone, bool, bool)
{
    time_t time = 0;
    readTimeText(time, rb, *time_zone);
    convertFromTime<DataTypeTime>(x, time);
}

template <>
inline void parseImpl<DataTypeUUID>(DataTypeUUID::FieldType & x, ReadBuffer & rb, const DateLUTImpl *, bool, bool)
{
    UUID tmp;
    readUUIDText(tmp, rb);
    x = tmp.toUnderType();
}

template <>
inline void parseImpl<DataTypeUUID2>(DataTypeUUID2::FieldType & x, ReadBuffer & rb, const DateLUTImpl *, bool, bool)
{
    UUID tmp;
    readUUIDText(tmp, rb);
    /// `UUID2` stores the value in the big-endian (correctly-sorting) layout.
    x = UUIDHelpers::swapHalves(tmp);
}

template <>
inline void parseImpl<DataTypeIPv4>(DataTypeIPv4::FieldType & x, ReadBuffer & rb, const DateLUTImpl *, bool, bool)
{
    IPv4 tmp;
    readIPv4Text(tmp, rb);
    x = tmp.toUnderType();
}

template <>
inline void parseImpl<DataTypeIPv6>(DataTypeIPv6::FieldType & x, ReadBuffer & rb, const DateLUTImpl *, bool, bool)
{
    IPv6 tmp;
    readIPv6Text(tmp, rb);
    x = tmp;
}

template <typename DataType>
bool tryParseImpl(typename DataType::FieldType & x, ReadBuffer & rb, const DateLUTImpl *, bool precise_float_parsing, bool)
{
    if constexpr (is_floating_point<typename DataType::FieldType>)
    {
        if (precise_float_parsing)
            return tryReadFloatTextPrecise(x, rb);
        else
            return tryReadFloatImpreciseForCompatibility(x, rb);
    }
    else /*if constexpr (is_integral_v<typename DataType::FieldType>)*/
        return tryReadIntText(x, rb);
}

template <>
inline bool tryParseImpl<DataTypeDate>(DataTypeDate::FieldType & x, ReadBuffer & rb, const DateLUTImpl * time_zone, bool, bool saturate_on_overflow)
{
    DayNum tmp(0);
    if (!tryReadDateText(tmp, rb, *time_zone, nullptr, saturate_on_overflow))
        return false;
    x = tmp;
    return true;
}

template <>
inline bool tryParseImpl<DataTypeDate32>(DataTypeDate32::FieldType & x, ReadBuffer & rb, const DateLUTImpl * time_zone, bool, bool saturate_on_overflow)
{
    ExtendedDayNum tmp(0);
    if (!tryReadDateText(tmp, rb, *time_zone, nullptr, saturate_on_overflow))
        return false;
    x = tmp;
    return true;
}

template <>
inline bool tryParseImpl<DataTypeDateTime>(DataTypeDateTime::FieldType & x, ReadBuffer & rb, const DateLUTImpl * time_zone, bool, bool saturate_on_overflow)
{
    time_t time = 0;
    if (!tryReadDateTimeText(time, rb, *time_zone, nullptr, nullptr, saturate_on_overflow))
        return false;
    convertFromTime<DataTypeDateTime>(x, time);
    return true;
}

template <>
[[maybe_unused]]inline bool tryParseImpl<DataTypeTime>(DataTypeTime::FieldType & x, ReadBuffer & rb, const DateLUTImpl * time_zone, bool, bool)
{
    time_t time = 0;
    if (!tryReadTimeText(time, rb, *time_zone))
        return false;
    convertFromTime<DataTypeTime>(x, time);
    return true;
}

template <>
inline bool tryParseImpl<DataTypeUUID>(DataTypeUUID::FieldType & x, ReadBuffer & rb, const DateLUTImpl *, bool, bool)
{
    UUID tmp;
    if (!tryReadUUIDText(tmp, rb))
        return false;

    x = tmp.toUnderType();
    return true;
}

template <>
inline bool tryParseImpl<DataTypeUUID2>(DataTypeUUID2::FieldType & x, ReadBuffer & rb, const DateLUTImpl *, bool, bool)
{
    UUID tmp;
    if (!tryReadUUIDText(tmp, rb))
        return false;

    /// `UUID2` stores the value in the big-endian (correctly-sorting) layout.
    x = UUIDHelpers::swapHalves(tmp);
    return true;
}

template <>
inline bool tryParseImpl<DataTypeIPv4>(DataTypeIPv4::FieldType & x, ReadBuffer & rb, const DateLUTImpl *, bool, bool)
{
    IPv4 tmp;
    if (!tryReadIPv4Text(tmp, rb))
        return false;

    x = tmp.toUnderType();
    return true;
}

template <>
inline bool tryParseImpl<DataTypeIPv6>(DataTypeIPv6::FieldType & x, ReadBuffer & rb, const DateLUTImpl *, bool, bool)
{
    IPv6 tmp;
    if (!tryReadIPv6Text(tmp, rb))
        return false;

    x = tmp;
    return true;
}


/** Throw exception with verbose message when string value is not parsed completely.
  */
[[noreturn]] inline void throwExceptionForIncompletelyParsedValue(ReadBuffer & read_buffer, const IDataType & result_type)
{
    WriteBufferFromOwnString message_buf;
    message_buf << "Cannot parse string " << escapeNonPrintableCharacters(quoteString({read_buffer.buffer().begin(), read_buffer.buffer().size()}))
                << " as " << result_type.getName()
                << ": syntax error";

    if (read_buffer.offset())
        message_buf << " at position " << read_buffer.offset()
                    << " (parsed just " << escapeNonPrintableCharacters(quoteString({read_buffer.buffer().begin(), read_buffer.offset()})) << ")";
    else
        message_buf << " at begin of string";

    // Currently there are no functions toIPv{4,6}Or{Null,Zero}
    if (isNativeNumber(result_type) && !(result_type.getName() == "IPv4" || result_type.getName() == "IPv6"))
        message_buf << ". Note: there are to" << result_type.getName() << "OrZero and to" << result_type.getName() << "OrNull functions, which returns zero/NULL instead of throwing exception.";

    throw Exception(PreformattedMessage{message_buf.str(), "Cannot parse string {} as {}: syntax error {}", {String(read_buffer.buffer().begin(), read_buffer.buffer().size()), result_type.getName()}}, ErrorCodes::CANNOT_PARSE_TEXT);
}


enum class ConvertFromStringExceptionMode : uint8_t
{
    Throw,  /// Throw exception if value cannot be parsed.
    Zero,   /// Fill with zero or default if value cannot be parsed.
    Null    /// Return ColumnNullable with NULLs when value cannot be parsed.
};

enum class ConvertFromStringParsingMode : uint8_t
{
    Basic,
    BestEffort,  /// Only applicable for DateTime. Will use sophisticated method, that is slower.
    BestEffortUS
};

/// Only `DateTime` and `DateTime64` are parsed differently in the best effort modes.
template <typename ToDataType>
constexpr bool has_best_effort_parsing_modes = is_any_of<ToDataType, DataTypeDateTime, DataTypeDateTime64>;

/** Conversion of a string by parsing. Use it as `ConvertThroughParsing`, see below.
  *
  * It is not a template of the function that does the conversion (`toUInt8`, `CAST`, `toIntervalDay` and so on):
  * the name of the function is needed only for the messages of exceptions, so it is an argument,
  * and the code for a pair of types is compiled once for all functions.
  */
template <typename FromDataType, typename ToDataType,
    ConvertFromStringExceptionMode exception_mode, ConvertFromStringParsingMode parsing_mode>
struct ConvertThroughParsingImpl
{
    static_assert(std::is_same_v<FromDataType, DataTypeString> || std::is_same_v<FromDataType, DataTypeFixedString>,
        "ConvertThroughParsing is only applicable for String or FixedString data types");

    static_assert(parsing_mode == ConvertFromStringParsingMode::Basic || has_best_effort_parsing_modes<ToDataType>,
        "Use ConvertThroughParsing, which does not compile the best effort modes for the types that do not have them");

    static constexpr bool to_datetime = std::is_same_v<ToDataType, DataTypeDateTime>;
    static constexpr bool to_datetime64 = std::is_same_v<ToDataType, DataTypeDateTime64>;
    static constexpr bool to_time64 = std::is_same_v<ToDataType, DataTypeTime64>;
    static constexpr bool to_decimal = IsDataTypeDecimal<ToDataType> && !(to_datetime64 || to_time64);

    static bool isAllRead(ReadBufferFromMemory & in)
    {
        const auto * parsed_end = in.position();

        /// In case of FixedString, skip zero padding at the end.
        if constexpr (std::is_same_v<FromDataType, DataTypeFixedString>)
        {
            char * pos = in.position();
            char * end = in.buffer().end();
            while (pos < end && *pos == 0)
                ++pos;
            in.position() = pos;
        }

        if (!in.hasPendingData())
            return true;

        /// Special case, that allows to parse string with DateTime or DateTime64 as Date or Date32.
        if constexpr (std::is_same_v<ToDataType, DataTypeDate> || std::is_same_v<ToDataType, DataTypeDate32>)
        {
            if (*parsed_end == ' ' || *parsed_end == 'T')
            {
                const char * begin = in.buffer().begin();
                size_t size = in.buffer().size();
                if constexpr (std::is_same_v<FromDataType, DataTypeFixedString>)
                {
                    while (size > 0 && begin[size - 1] == 0)
                        --size;
                }

                if (isDateTimeText({begin, size}))
                    return true;
            }
        }

        return false;
    }

    template <typename Additions = void *>
    static ColumnPtr execute(
        const char * function_name, const ColumnsWithTypeAndName & arguments, const DataTypePtr & res_type, size_t input_rows_count,
        const FunctionConvertSettings & settings, Additions additions = Additions(),
        const UInt8 * source_null_map = nullptr)
    {
        using ColVecTo = typename ToDataType::ColumnType;

        const DateLUTImpl * local_time_zone [[maybe_unused]] = nullptr;
        const DateLUTImpl * utc_time_zone [[maybe_unused]] = nullptr;

        /// For conversion to Date/Time or DateTime type, second argument with time zone could be specified.
        if constexpr (to_datetime || std::is_same_v<ToDataType, DataTypeTime> || to_datetime64 || to_time64)
        {
            const auto result_type = removeNullable(res_type);
            // Time zone is already figured out during result type resolution, no need to do it here.
            if (const auto dt_col = checkAndGetDataType<ToDataType>(result_type.get()))
                local_time_zone = &dt_col->getTimeZone();
            else
                local_time_zone = &extractTimeZoneFromFunctionArguments(arguments, 1, 0);

            if constexpr (parsing_mode == ConvertFromStringParsingMode::BestEffort || parsing_mode == ConvertFromStringParsingMode::BestEffortUS)
                utc_time_zone = &DateLUT::instance("UTC");
        }
        else if constexpr (std::is_same_v<ToDataType, DataTypeDate> || std::is_same_v<ToDataType, DataTypeDate32>)
        {
            // Timezone is more or less dummy when parsing Date/Date32 from string.
            local_time_zone = &DateLUT::instance();
            utc_time_zone = &DateLUT::instance("UTC");
        }

        /// Nothing to wrap around when parsing text, so `ignore` behaves like `saturate`
        const bool saturate_on_overflow [[maybe_unused]]
            = settings.date_time_overflow_behavior != FormatSettings::DateTimeOverflowBehavior::Throw;
        const auto overflow [[maybe_unused]] = saturate_on_overflow ? DateTimeOverflow::Saturate : DateTimeOverflow::Report;

        const IColumn * col_from = arguments[0].column.get();
        const ColumnString * col_from_string = checkAndGetColumn<ColumnString>(col_from);
        const ColumnFixedString * col_from_fixed_string = checkAndGetColumn<ColumnFixedString>(col_from);

        if (std::is_same_v<FromDataType, DataTypeString> && !col_from_string)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}",
                col_from->getName(), function_name);

        if (std::is_same_v<FromDataType, DataTypeFixedString> && !col_from_fixed_string)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}",
                col_from->getName(), function_name);

        size_t size = input_rows_count;
        typename ColVecTo::MutablePtr col_to = nullptr;

        if constexpr (IsDataTypeDecimal<ToDataType>)
        {
            UInt32 scale = additions;
            if constexpr (to_datetime64)
            {
                ToDataType check_bounds_in_ctor(scale, local_time_zone ? local_time_zone->getTimeZone() : String{});
            }
            else if constexpr (to_time64)
            {
                ToDataType check_bounds_in_ctor(scale);
            }
            else
            {
                ToDataType check_bounds_in_ctor(ToDataType::maxPrecision(), scale);
            }
            col_to = ColVecTo::create(size, scale);
        }
        else
            col_to = ColVecTo::create(size);

        typename ColVecTo::Container & vec_to = col_to->getData();

        ColumnUInt8::MutablePtr col_null_map_to;
        ColumnUInt8::Container * vec_null_map_to [[maybe_unused]] = nullptr;
        if constexpr (exception_mode == ConvertFromStringExceptionMode::Null)
        {
            col_null_map_to = ColumnUInt8::create(size);
            vec_null_map_to = &col_null_map_to->getData();
        }

        std::optional<ColumnString::CharsView> chars;
        std::optional<IColumn::OffsetsView> offsets;
        size_t fixed_string_size = 0;

        if constexpr (std::is_same_v<FromDataType, DataTypeString>)
        {
            chars = col_from_string->getChars();
            offsets = col_from_string->getOffsets();
        }
        else
        {
            chars = col_from_fixed_string->getChars();
            fixed_string_size = col_from_fixed_string->getN();
        }

        size_t current_offset = 0;

        for (size_t i = 0; i < size; ++i)
        {
            size_t next_offset = std::is_same_v<FromDataType, DataTypeString> ? (*offsets)[i] : (current_offset + fixed_string_size);
            size_t string_size = std::is_same_v<FromDataType, DataTypeString> ? next_offset - current_offset : fixed_string_size;

            const char * string_begin = reinterpret_cast<const char *>(chars->data()) + current_offset;

            if constexpr (exception_mode == ConvertFromStringExceptionMode::Throw)
            {
                /// The text under a NULL of the source is any text.
                if (source_null_map && source_null_map[i])
                {
                    vec_to[i] = typename ColVecTo::ValueType{};
                    current_offset = next_offset;
                    continue;
                }
            }

            /// Fast path for canonical IPv4 addresses; anything else (e.g. leading zeros) falls back to the generic parser.
            if constexpr (std::is_same_v<FromDataType, DataTypeString> && std::is_same_v<ToDataType, DataTypeIPv4>)
            {
                if (tryParseIPv4(string_begin, string_begin + string_size, vec_to[i].toUnderType()))
                {
                    if constexpr (exception_mode == ConvertFromStringExceptionMode::Null)
                        (*vec_null_map_to)[i] = false;
                    current_offset = next_offset;
                    continue;
                }
            }

            std::string_view text(string_begin, string_size);
            if constexpr (std::is_same_v<FromDataType, DataTypeFixedString> && to_decimal
                && exception_mode != ConvertFromStringExceptionMode::Throw)
            {
                /// The non-throwing `Decimal` parser rejects any byte that is not part of the number,
                /// including the zero padding of a `FixedString`. Every other parser stops at the padding,
                /// and `isAllRead` skips it.
                trimRight(text, '\0');
            }
            if constexpr (IsDataTypeNumber<ToDataType> && is_integer<typename ToDataType::FieldType>)
            {
                std::string_view digits = text;
                if constexpr (std::is_same_v<FromDataType, DataTypeFixedString>)
                    trimRight(digits, '\0');
                /// The generic path below reads a `FixedString` of only zero bytes as 0.
                if (std::is_same_v<FromDataType, DataTypeString> || !digits.empty())
                {
                    /// Same verdict and value as the generic path, which a rejected row reaches only in `Throw` mode.
                    constexpr auto check_overflow
                        = (exception_mode != ConvertFromStringExceptionMode::Throw || std::is_same_v<Additions, AccurateConvertStrategyAdditions>)
                        ? ReadIntTextCheckOverflow::CHECK_OVERFLOW
                        : ReadIntTextCheckOverflow::DO_NOT_CHECK_OVERFLOW;
                    const bool parsed = tryParseIntInBase<10, check_overflow>(vec_to[i], digits);
                    if (parsed || exception_mode != ConvertFromStringExceptionMode::Throw)
                    {
                        if (!parsed)
                            vec_to[i] = static_cast<typename ToDataType::FieldType>(0);
                        if constexpr (exception_mode == ConvertFromStringExceptionMode::Null)
                            (*vec_null_map_to)[i] = !parsed;
                        current_offset = next_offset;
                        continue;
                    }
                }
            }
            if constexpr (std::is_same_v<FromDataType, DataTypeString> && is_floating_point<typename ToDataType::FieldType>)
            {
                if (settings.precise_float_parsing)
                {
                    /// Same verdict as the generic path below; a rejected row goes there only in `Throw` mode, for the message.
                    if constexpr (exception_mode != ConvertFromStringExceptionMode::Throw)
                        vec_to[i] = static_cast<typename ToDataType::FieldType>(0);
                    const bool parsed = tryParseFloatFromPaddedRange(vec_to[i], PaddedRange(*chars, current_offset, text.size()));
                    if (parsed || exception_mode != ConvertFromStringExceptionMode::Throw)
                    {
                        if constexpr (exception_mode == ConvertFromStringExceptionMode::Null)
                            (*vec_null_map_to)[i] = !parsed;
                        current_offset = next_offset;
                        continue;
                    }
                }
            }

            ReadBufferFromMemory read_buffer(text);
            read_buffer.setPaddedStorage(*chars, current_offset, text.size());

            if constexpr (exception_mode == ConvertFromStringExceptionMode::Throw)
            {
                if constexpr (parsing_mode == ConvertFromStringParsingMode::BestEffort && (to_datetime || to_datetime64))
                {
                    if constexpr (to_datetime64)
                    {
                        DateTime64 res = 0;
                        parseDateTime64BestEffort(res, col_to->getScale(), read_buffer, *local_time_zone, *utc_time_zone);
                        vec_to[i] = res;
                    }
                    else if constexpr (to_time64)
                    {
                        Time64 res = 0;
                        parseTime64BestEffort(res, col_to->getScale(), read_buffer, *local_time_zone, *utc_time_zone);
                        vec_to[i] = res;
                    }
                    else if constexpr (std::is_same_v<ToDataType, DataTypeTime>)
                    {
                        time_t res = 0;
                        parseTimeBestEffort(res, read_buffer, *local_time_zone, *utc_time_zone);
                        convertFromTime<ToDataType>(vec_to[i], res);
                    }
                    else
                    {
                        time_t res = 0;
                        parseDateTimeBestEffort(res, read_buffer, *local_time_zone, *utc_time_zone, overflow);
                        convertFromTime<ToDataType>(vec_to[i], res);
                    }
                }
                else if constexpr (parsing_mode == ConvertFromStringParsingMode::BestEffortUS && (to_datetime || to_datetime64))
                {
                    if constexpr (to_datetime64)
                    {
                        DateTime64 res = 0;
                        parseDateTime64BestEffortUS(res, col_to->getScale(), read_buffer, *local_time_zone, *utc_time_zone);
                        vec_to[i] = res;
                    }
                    else if constexpr (to_time64)
                    {
                        Time64 res = 0;
                        parseTime64BestEffortUS(res, col_to->getScale(), read_buffer, *local_time_zone, *utc_time_zone);
                        vec_to[i] = res;
                    }
                    else if constexpr (std::is_same_v<ToDataType, DataTypeTime>)
                    {
                        time_t res = 0;
                        parseTimeBestEffortUS(res, read_buffer, *local_time_zone, *utc_time_zone);
                        convertFromTime<ToDataType>(vec_to[i], res);
                    }
                    else
                    {
                        time_t res = 0;
                        parseDateTimeBestEffortUS(res, read_buffer, *local_time_zone, *utc_time_zone, overflow);
                        convertFromTime<ToDataType>(vec_to[i], res);
                    }
                }
                else
                {
                    if constexpr (to_datetime64)
                    {
                        DateTime64 value = 0;
                        readDateTime64Text(value, col_to->getScale(), read_buffer, *local_time_zone);
                        vec_to[i] = value;
                    }
                    else if constexpr (to_time64)
                    {
                        Time64 value = 0;
                        readTime64Text(value, col_to->getScale(), read_buffer, *local_time_zone);
                        vec_to[i] = value;
                    }
                    else if constexpr (IsDataTypeDecimal<ToDataType>)
                    {
                        SerializationDecimal<typename ToDataType::FieldType>::readText(
                            vec_to[i], read_buffer, ToDataType::maxPrecision(), col_to->getScale());
                    }
                    else
                    {
                        /// we want to utilize constexpr condition here, which is not mixable with value comparison
                        do
                        {
                            if constexpr (std::is_same_v<FromDataType, DataTypeFixedString> && std::is_same_v<ToDataType, DataTypeIPv6>)
                            {
                                if (fixed_string_size == IPV6_BINARY_LENGTH)
                                {
                                    readBinary(vec_to[i], read_buffer);
                                    break;
                                }
                            }
                            if constexpr (std::is_same_v<FromDataType, DataTypeFixedString> && std::is_same_v<ToDataType, DataTypeUUID>)
                            {
                                if (fixed_string_size == UUID_BINARY_LENGTH)
                                {
                                    readBinary(vec_to[i], read_buffer);
                                    break;
                                }
                            }
                            if constexpr (std::is_same_v<FromDataType, DataTypeFixedString> && std::is_same_v<ToDataType, DataTypeUUID2>)
                            {
                                if (fixed_string_size == UUID_BINARY_LENGTH)
                                {
                                    /// The 16 bytes are the canonical (big-endian) byte order of the UUID.
                                    readBinaryBigEndian(vec_to[i], read_buffer);
                                    break;
                                }
                            }
                            if constexpr (std::is_same_v<Additions, AccurateConvertStrategyAdditions>)
                            {
                                if (!tryParseImpl<ToDataType>(vec_to[i], read_buffer, local_time_zone, settings.precise_float_parsing, saturate_on_overflow))
                                    throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Cannot parse string '{}' as type {}",
                                        String(read_buffer.buffer().begin(), read_buffer.buffer().size()), TypeName<typename ToDataType::FieldType>);
                            }
                            else
                                parseImpl<ToDataType>(vec_to[i], read_buffer, local_time_zone, settings.precise_float_parsing, saturate_on_overflow);
                        } while (false);
                    }
                }

                if (!isAllRead(read_buffer))
                    throwExceptionForIncompletelyParsedValue(read_buffer, *res_type);
            }
            else
            {
                bool parsed = false;

                if constexpr (parsing_mode == ConvertFromStringParsingMode::BestEffort && (to_datetime || to_datetime64))
                {
                    if constexpr (to_datetime64)
                    {
                        DateTime64 res = 0;
                        parsed = tryParseDateTime64BestEffort(res, col_to->getScale(), read_buffer, *local_time_zone, *utc_time_zone);
                        vec_to[i] = res;
                    }
                    else if constexpr (to_time64)
                    {
                        Time64 res = 0;
                        parsed = tryParseTime64BestEffort(res, col_to->getScale(), read_buffer, *local_time_zone, *utc_time_zone);
                        vec_to[i] = res;
                    }
                    else if constexpr (std::is_same_v<ToDataType, DataTypeTime>)
                    {
                        time_t res = 0;
                        parsed = tryParseTimeBestEffort(res, read_buffer, *local_time_zone, *utc_time_zone);
                        convertFromTime<ToDataType>(vec_to[i],res);
                    }
                    else
                    {
                        time_t res = 0;
                        parsed = tryParseDateTimeBestEffort(res, read_buffer, *local_time_zone, *utc_time_zone, overflow);
                        convertFromTime<ToDataType>(vec_to[i],res);
                    }
                }
                else if constexpr (parsing_mode == ConvertFromStringParsingMode::BestEffortUS && (to_datetime || to_datetime64))
                {
                    if constexpr (to_datetime64)
                    {
                        DateTime64 res = 0;
                        parsed = tryParseDateTime64BestEffortUS(res, col_to->getScale(), read_buffer, *local_time_zone, *utc_time_zone);
                        vec_to[i] = res;
                    }
                    else if constexpr (to_time64)
                    {
                        Time64 res = 0;
                        parsed = tryParseTime64BestEffortUS(res, col_to->getScale(), read_buffer, *local_time_zone, *utc_time_zone);
                        vec_to[i] = res;
                    }
                    else if constexpr (std::is_same_v<ToDataType, DataTypeTime>)
                    {
                        time_t res = 0;
                        parsed = tryParseTimeBestEffortUS(res, read_buffer, *local_time_zone, *utc_time_zone);
                        convertFromTime<ToDataType>(vec_to[i],res);
                    }
                    else
                    {
                        time_t res = 0;
                        parsed = tryParseDateTimeBestEffortUS(res, read_buffer, *local_time_zone, *utc_time_zone, overflow);
                        convertFromTime<ToDataType>(vec_to[i],res);
                    }
                }
                else
                {
                    if constexpr (to_datetime64)
                    {
                        DateTime64 value = 0;
                        parsed = tryReadDateTime64Text(value, col_to->getScale(), read_buffer, *local_time_zone);
                        vec_to[i] = value;
                    }
                    else if constexpr (to_time64)
                    {
                        Time64 value = 0;
                        parsed = tryReadTime64Text(value, col_to->getScale(), read_buffer, *local_time_zone);
                        vec_to[i] = value;
                    }
                    else if constexpr (IsDataTypeDecimal<ToDataType>)
                    {
                        parsed = SerializationDecimal<typename ToDataType::FieldType>::tryReadText(
                            vec_to[i], read_buffer, ToDataType::maxPrecision(), col_to->getScale());
                    }
                    else if (
                        std::is_same_v<FromDataType, DataTypeFixedString>
                        && ((std::is_same_v<ToDataType, DataTypeIPv6> && fixed_string_size == IPV6_BINARY_LENGTH)
                            || (std::is_same_v<ToDataType, DataTypeUUID> && fixed_string_size == UUID_BINARY_LENGTH)))
                    {
                        readBinary(vec_to[i], read_buffer);
                        parsed = true;
                    }
                    else if (
                        std::is_same_v<FromDataType, DataTypeFixedString> && std::is_same_v<ToDataType, DataTypeUUID2>
                        && fixed_string_size == UUID_BINARY_LENGTH)
                    {
                        /// The 16 bytes are the canonical (big-endian) byte order of the UUID.
                        readBinaryBigEndian(vec_to[i], read_buffer);
                        parsed = true;
                    }
                    else
                    {
                        parsed = tryParseImpl<ToDataType>(vec_to[i], read_buffer, local_time_zone, settings.precise_float_parsing, saturate_on_overflow);
                    }
                }

                if (!isAllRead(read_buffer))
                    parsed = false;

                if (!parsed)
                {
                    if constexpr (std::is_same_v<ToDataType, DataTypeDate32>)
                    {
                        vec_to[i] = -static_cast<Int32>(DateLUT::instance().getDayNumOffsetEpoch()); /// NOLINT(readability-static-accessed-through-instance)
                    }
                    else
                    {
                        vec_to[i] = static_cast<typename ToDataType::FieldType>(0);
                    }
                }

                if constexpr (exception_mode == ConvertFromStringExceptionMode::Null)
                    (*vec_null_map_to)[i] = !parsed;
            }

            current_offset = next_offset;
        }

        if constexpr (exception_mode == ConvertFromStringExceptionMode::Null)
            return ColumnNullable::create(std::move(col_to), std::move(col_null_map_to));
        else
            return col_to;
    }
};

/// The callers choose the parsing mode by a setting, for any type of the result. The types that do not have
/// the best effort modes are parsed in the same way in every mode, so they are compiled only for the basic one.
template <typename FromDataType, typename ToDataType,
    ConvertFromStringExceptionMode exception_mode, ConvertFromStringParsingMode parsing_mode>
using ConvertThroughParsing = ConvertThroughParsingImpl<FromDataType, ToDataType, exception_mode,
    has_best_effort_parsing_modes<ToDataType> ? parsing_mode : ConvertFromStringParsingMode::Basic>;


/// Function toUnixTimestamp has exactly the same implementation as toDateTime of String type.
struct NameToUnixTimestamp
{
    static constexpr auto name = "toUnixTimestamp";
    static constexpr auto signature = "(Any, [const String]) -> UInt32";
    static constexpr bool authoritative = true;
};

enum class BehaviourOnErrorFromString : uint8_t
{
    ConvertDefaultBehaviorTag,
    ConvertReturnNullOnErrorTag,
    ConvertReturnZeroOnErrorTag
};


/// All helper functions below are extracted from `ConvertImpl::execute` which was marked
/// NO_SANITIZE_UNDEFINED. The attribute must be preserved on each extracted function to
/// keep the same UBSan behavior as before the refactoring.
template <typename FromFieldType, typename ColVecToData, typename ColVecFromData>
static void NO_SANITIZE_UNDEFINED convertToBool(ColVecToData & vec_to, ColVecFromData & vec_from, size_t input_rows_count)
{
    for (size_t i = 0; i < input_rows_count; i++)
        vec_to[i] = vec_from[i] != FromFieldType(0);
}

template <typename ColVecToData, typename ColVecFromData>
static void NO_SANITIZE_UNDEFINED convertFromUUIDToUInt128(ColVecToData & vec_to, ColVecFromData & vec_from, size_t input_rows_count)
{
    static_assert(
        std::is_same_v<DataTypeUInt128::FieldType, DataTypeUUID::FieldType::UnderlyingType>,
        "UInt128 and UUID types must be same");

    for (size_t i = 0; i < input_rows_count; i++)
    {
        vec_to[i].items[1] = vec_from[i].toUnderType().items[0];
        vec_to[i].items[0] = vec_from[i].toUnderType().items[1];
    }
}

template <typename ColVecToData, typename ColVecFromData>
static void NO_SANITIZE_UNDEFINED convertFromUInt128toIPv6(ColVecToData & vec_to, ColVecFromData & vec_from, size_t input_rows_count)
{
    static_assert(
        std::is_same_v<DataTypeUInt128::FieldType, DataTypeIPv6::FieldType::UnderlyingType>,
        "IPv6 and UInt128 types must be same");

    for (size_t i = 0; i < input_rows_count; i++)
    {
        if constexpr (std::endian::native == std::endian::little)
        {
            vec_to[i].toUnderType().items[1] = std::byteswap(vec_from[i].items[0]);
            vec_to[i].toUnderType().items[0] = std::byteswap(vec_from[i].items[1]);
        }
        else
        {
            vec_to[i].toUnderType().items[0] = vec_from[i].items[0];
            vec_to[i].toUnderType().items[1] = vec_from[i].items[1];
        }
    }
}

template <typename ColVecToData, typename ColVecFromData>
static void NO_SANITIZE_UNDEFINED convertFromIPv6ToUInt128(ColVecToData & vec_to, ColVecFromData & vec_from, size_t input_rows_count)
{
    static_assert(
        std::is_same_v<DataTypeUInt128::FieldType, DataTypeIPv6::FieldType::UnderlyingType>,
        "UInt128 and IPv6 types must be same");

    for (size_t i = 0; i < input_rows_count; i++)
    {
        if constexpr (std::endian::native == std::endian::little)
        {
            vec_to[i].items[1] = std::byteswap(vec_from[i].toUnderType().items[0]);
            vec_to[i].items[0] = std::byteswap(vec_from[i].toUnderType().items[1]);
        }
        else
        {
            vec_to[i].items[0] = vec_from[i].toUnderType().items[0];
            vec_to[i].items[1] = vec_from[i].toUnderType().items[1];
        }
    }
}

template <typename ToFieldType, typename ColVecToData>
static void NO_SANITIZE_UNDEFINED convertDateTimeToZero(ColVecToData & vec_to, size_t input_rows_count)
{
    for (size_t i = 0; i < input_rows_count; i++)
        vec_to[i] = static_cast<ToFieldType>(0);
}

template <typename ColVecToData, typename ColVecFromData>
static void NO_SANITIZE_UNDEFINED convertFromIPv6ToIPv4(
    ColVecToData & vec_to, ColVecFromData & vec_from, size_t input_rows_count, const ColumnWithTypeAndName & named_from, const UInt8 * source_null_map)
{
    const uint8_t ip4_cidr[] {0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00};

    for (size_t i = 0; i < input_rows_count; i++)
    {
        const uint8_t * src = reinterpret_cast<const uint8_t *>(&vec_from[i].toUnderType());
        if (!matchIPv6Subnet(src, ip4_cidr, 96))
        {
            /// The value under a NULL of the source is any value.
            if (source_null_map && source_null_map[i])
            {
                vec_to[i] = {};
                continue;
            }

            char addr[IPV6_MAX_TEXT_LENGTH + 1] {};
            char * paddr = addr;
            formatIPv6(src, paddr);

            throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "IPv6 {} in column {} is not in IPv4 mapping block", addr, named_from.column->getName());
        }

        uint8_t * dst = reinterpret_cast<uint8_t *>(&vec_to[i].toUnderType());
        if constexpr (std::endian::native == std::endian::little)
        {
            dst[0] = src[15];
            dst[1] = src[14];
            dst[2] = src[13];
            dst[3] = src[12];
        }
        else
        {
            dst[0] = src[12];
            dst[1] = src[13];
            dst[2] = src[14];
            dst[3] = src[15];
        }
    }
}

template <typename ColVecToData, typename ColVecFromData>
static void NO_SANITIZE_UNDEFINED convertFromIPv4ToIPv6(ColVecToData & vec_to, ColVecFromData & vec_from, size_t input_rows_count)
{
    for (size_t i = 0; i < input_rows_count; i++)
    {
        const uint8_t * src = reinterpret_cast<const uint8_t *>(&vec_from[i].toUnderType());
        uint8_t * dst = reinterpret_cast<uint8_t *>(&vec_to[i].toUnderType());
        std::memset(dst, '\0', IPV6_BINARY_LENGTH);
        dst[10] = dst[11] = 0xff;

        if constexpr (std::endian::native == std::endian::little)
        {
            dst[12] = src[3];
            dst[13] = src[2];
            dst[14] = src[1];
            dst[15] = src[0];
        }
        else
        {
            dst[12] = src[0];
            dst[13] = src[1];
            dst[14] = src[2];
            dst[15] = src[3];
        }
    }
}

template <typename ToFieldType, typename ColVecToData, typename ColVecFromData>
static void NO_SANITIZE_UNDEFINED convertFromUInt64ToIPv4(ColVecToData & vec_to, ColVecFromData & vec_from, size_t input_rows_count)
{
    for (size_t i = 0; i < input_rows_count; i++)
        vec_to[i] = static_cast<ToFieldType>(static_cast<IPv4::UnderlyingType>(vec_from[i]));
}

/// Accurate counterpart of convertFromUInt64ToIPv4: the range check runs against IPv4::UnderlyingType,
/// because accurate::convertNumeric cannot be instantiated for a StrongTypedef target.
template <typename Additions, typename FromFieldType, typename ToFieldType, typename ColVecToData, typename ColVecFromData>
static ColumnPtr NO_SANITIZE_UNDEFINED convertToIPv4Accurate(
    typename ColumnVector<ToFieldType>::MutablePtr && col_to,
    ColVecToData & vec_to,
    ColVecFromData & vec_from,
    size_t input_rows_count,
    const ColumnWithTypeAndName & named_from,
    const DataTypePtr & result_type)
{
    ColumnUInt8::MutablePtr col_null_map_to;
    ColumnUInt8::Container * vec_null_map_to = nullptr;

    if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
    {
        col_null_map_to = ColumnUInt8::create(input_rows_count, false);
        vec_null_map_to = &col_null_map_to->getData();
    }

    for (size_t i = 0; i < input_rows_count; ++i)
    {
        IPv4::UnderlyingType value = 0;
        if (accurate::convertNumeric<FromFieldType, IPv4::UnderlyingType>(vec_from[i], value))
        {
            vec_to[i] = static_cast<ToFieldType>(value);
            continue;
        }

        if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
        {
            vec_to[i] = ToFieldType{};
            (*vec_null_map_to)[i] = true;
        }
        else
            throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Value in column {} cannot be safely converted into type {}",
                named_from.column->getName(), result_type->getName());
    }

    if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
        return ColumnNullable::create(std::move(col_to), std::move(col_null_map_to));
    else
        return std::move(col_to);
}

template <typename ToFieldType, typename ColVecToData, typename ColVecFromData>
static void NO_SANITIZE_UNDEFINED convertToUnixTimestampFromDate(ColVecToData & vec_to, ColVecFromData & vec_from, size_t input_rows_count)
{
    for (size_t i = 0; i < input_rows_count; i++)
        vec_to[i] = static_cast<ToFieldType>(vec_from[i] * DATE_SECONDS_PER_DAY);
}

/// `may_have_wide_scale`: see `ConvertImpl`.
template <typename Additions, typename FromDataType, typename ToDataType, bool may_have_wide_scale = false, typename ColTo, typename ColFrom>
static ColumnPtr NO_SANITIZE_UNDEFINED convertDecimal(ColTo && col_to, ColFrom & col_from, size_t input_rows_count, const UInt8 * source_null_map)
{
    const auto & vec_from = col_from->getData();
    auto & vec_to = col_to->getData();

    /// Batch path for decimal-to-decimal. Not for the conversions to DateTime64 and Time64, which need special handling,
    /// and not for `accurateCast` from them, which reports an overflow as `CANNOT_CONVERT_TYPE`.
    if constexpr (IsDataTypeDecimal<FromDataType> && IsDataTypeDecimal<ToDataType>
        && !std::is_same_v<DataTypeDateTime64, ToDataType> && !std::is_same_v<DataTypeTime64, ToDataType>
        && !((std::is_same_v<DataTypeDateTime64, FromDataType> || std::is_same_v<DataTypeTime64, FromDataType>)
            && std::is_same_v<Additions, AccurateConvertStrategyAdditions>))
    {
        if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
        {
            ColumnUInt8::MutablePtr col_null_map_to = ColumnUInt8::create(input_rows_count, false);
            auto & vec_null_map_to = col_null_map_to->getData();
            convertDecimalsBatch<FromDataType, ToDataType, UInt8>(
                vec_from.data(), vec_to.data(), input_rows_count,
                col_from->getScale(), col_to->getScale(),
                vec_null_map_to.data());
            return ColumnNullable::create(std::forward<ColTo>(col_to), std::move(col_null_map_to));
        }
        else
        {
            convertDecimalsBatch<FromDataType, ToDataType, void>(
                vec_from.data(), vec_to.data(), input_rows_count,
                col_from->getScale(), col_to->getScale(),
                nullptr, source_null_map);
            return std::forward<ColTo>(col_to);
        }
    }
    /// Batch path for number-to-decimal (excludes DateTime64 and Time64 which need special handling)
    else if constexpr (IsDataTypeNumber<FromDataType> && IsDataTypeDecimal<ToDataType>
        && !std::is_same_v<DataTypeDateTime64, ToDataType>
        && !std::is_same_v<DataTypeTime64, ToDataType>)
    {
        if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
        {
            ColumnUInt8::MutablePtr col_null_map_to = ColumnUInt8::create(input_rows_count, false);
            auto & vec_null_map_to = col_null_map_to->getData();
            convertToDecimalBatch<FromDataType, ToDataType, UInt8>(
                vec_from.data(), vec_to.data(), input_rows_count,
                col_to->getScale(),
                vec_null_map_to.data());
            return ColumnNullable::create(std::forward<ColTo>(col_to), std::move(col_null_map_to));
        }
        else
        {
            convertToDecimalBatch<FromDataType, ToDataType, void>(
                vec_from.data(), vec_to.data(), input_rows_count,
                col_to->getScale(),
                nullptr, source_null_map);
            return std::forward<ColTo>(col_to);
        }
    }
    /// Scalar fallback for remaining conversions (accurate decimal-to-number, DateTime64, Time64)
    else if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
    {
        using ToFieldType = typename ToDataType::FieldType;
        ColumnUInt8::MutablePtr col_null_map_to = ColumnUInt8::create(input_rows_count, false);
        ColumnUInt8::Container & vec_null_map_to = col_null_map_to->getData();

        for (size_t i = 0; i < input_rows_count; i++)
        {
            ToFieldType result;
            bool convert_result = false;

            if constexpr (IsDataTypeDecimal<FromDataType> && IsDataTypeDecimal<ToDataType>)
                convert_result = tryConvertDecimals<FromDataType, ToDataType>(vec_from[i], col_from->getScale(), col_to->getScale(), result);
            else if constexpr (IsDataTypeDecimal<FromDataType> && IsDataTypeNumber<ToDataType>)
                convert_result = tryConvertFromDecimal<FromDataType, ToDataType>(vec_from[i], col_from->getScale(), result);
            else if constexpr (IsDataTypeNumber<FromDataType> && IsDataTypeDecimal<ToDataType>)
                convert_result = tryConvertToDecimal<FromDataType, ToDataType>(vec_from[i], col_to->getScale(), result);

            if (convert_result)
                vec_to[i] = result;
            else
            {
                vec_to[i] = static_cast<ToFieldType>(0);
                vec_null_map_to[i] = true;
            }
        }

        return ColumnNullable::create(std::forward<ColTo>(col_to), std::move(col_null_map_to));
    }
    else if constexpr (std::is_same_v<Additions, AccurateConvertStrategyAdditions>)
    {
        using ToFieldType = typename ToDataType::FieldType;

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            ToFieldType result;
            bool convert_result = false;

            if constexpr (IsDataTypeDecimal<FromDataType> && IsDataTypeDecimal<ToDataType>)
                convert_result = tryConvertDecimals<FromDataType, ToDataType>(vec_from[i], col_from->getScale(), col_to->getScale(), result);
            else if constexpr (IsDataTypeDecimal<FromDataType> && IsDataTypeNumber<ToDataType>)
                convert_result = tryConvertFromDecimal<FromDataType, ToDataType>(vec_from[i], col_from->getScale(), result);
            else if constexpr (IsDataTypeNumber<FromDataType> && IsDataTypeDecimal<ToDataType>)
                convert_result = tryConvertToDecimal<FromDataType, ToDataType>(vec_from[i], col_to->getScale(), result);

            if (!convert_result)
            {
                const auto value = [&]
                {
                    if constexpr (IsDataTypeDecimal<FromDataType>)
                        return toString(vec_from[i], col_from->getScale());
                    else
                        return toString(vec_from[i]);
                }();

                throw Exception(
                    ErrorCodes::CANNOT_CONVERT_TYPE, "Value {} cannot be safely converted into type {}", value, ToDataType::family_name);
            }

            vec_to[i] = result;
        }

        return std::forward<ColTo>(col_to);
    }
    /// Batch path for decimal-to-number, also from DateTime64 and Time64, with the default overflow behavior (an exception)
    else if constexpr (IsDataTypeDecimal<FromDataType> && IsDataTypeNumber<ToDataType>)
    {
        if constexpr (may_have_wide_scale)
            convertFromDecimal128OfWideScaleBatch<ToDataType>(vec_from.data(), vec_to.data(), input_rows_count, col_from->getScale(), source_null_map);
        else
            convertFromDecimalBatch<FromDataType, ToDataType>(vec_from.data(), vec_to.data(), input_rows_count, col_from->getScale(), source_null_map);
        return std::forward<ColTo>(col_to);
    }
    else
    {
        auto convert = [&]([[maybe_unused]] const auto & from, [[maybe_unused]] size_t i)
        {
            if constexpr (IsDataTypeDecimal<FromDataType> && IsDataTypeDecimal<ToDataType>)
                vec_to[i] = convertDecimals<FromDataType, ToDataType>(from, col_from->getScale(), col_to->getScale());
            else if constexpr (IsDataTypeNumber<FromDataType> && IsDataTypeDecimal<ToDataType>)
                vec_to[i] = convertToDecimal<FromDataType, ToDataType>(from, col_to->getScale());
            else
                throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Unsupported data type in conversion function");
        };

        if (source_null_map)
        {
            /// The value under a NULL of the source is any value, and its conversion may throw.
            using FromFieldType = typename FromDataType::FieldType;
            for (size_t i = 0; i < input_rows_count; ++i)
                convert(source_null_map[i] ? FromFieldType{} : vec_from[i], i);
        }
        else
        {
            for (size_t i = 0; i < input_rows_count; ++i)
                convert(vec_from[i], i);
        }

        return std::forward<ColTo>(col_to);
    }
}


template <typename Additions, typename FromFieldType, typename ToFieldType, typename ColVecToData, typename ColVecFromData>
static ColumnPtr NO_SANITIZE_UNDEFINED convertNumericGeneral(
    typename ColumnVector<ToFieldType>::MutablePtr && col_to,
    ColVecToData & vec_to,
    ColVecFromData & vec_from,
    size_t input_rows_count,
    const ColumnWithTypeAndName & named_from,
    const DataTypePtr & result_type,
    const UInt8 * source_null_map)
{
    ColumnUInt8::MutablePtr col_null_map_to;
    ColumnUInt8::Container * vec_null_map_to = nullptr;

    if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
    {
        col_null_map_to = ColumnUInt8::create(input_rows_count, false);
        vec_null_map_to = &col_null_map_to->getData();
    }

    /// Same-width integer conversions are bit-reinterprets; `memcpy` is faster than the compiler-unrolled
    /// per-element copy at x86-64-v3.
    if constexpr (std::is_integral_v<FromFieldType> && std::is_integral_v<ToFieldType>
        && sizeof(FromFieldType) == sizeof(ToFieldType)
        && !std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>
        && !std::is_same_v<Additions, AccurateConvertStrategyAdditions>)
    {
        if (input_rows_count > 0)
            std::memcpy(vec_to.data(), vec_from.data(), input_rows_count * sizeof(ToFieldType));
        return std::move(col_to);
    }

    /// NaN/Inf cannot be converted from float to integer. Unless they become NULL, look for them in a separate
    /// pass over the column: the check is then a reduction without a branch, and the conversion loop below
    /// has neither a check nor an exit per row (`intDiv` #2, `toUInt32` of `Float64`).
    /// Not for the result types narrower than 32 bits: the conversion of a value outside of their range is undefined,
    /// and without the check per row clang 23 lowers it differently, so `toInt16` of a big `Float64` would return
    /// another value than before (`00950_test_double_delta_codec`).
    constexpr bool is_float_to_int = is_floating_point<FromFieldType> && !is_floating_point<ToFieldType>;
    constexpr bool check_finite_in_separate_pass = is_float_to_int && sizeof(ToFieldType) >= 4
        && !std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>;

    if constexpr (check_finite_in_separate_pass)
    {
        bool all_finite = true;
        for (size_t i = 0; i < input_rows_count; ++i)
            all_finite &= isFinite(vec_from[i]);

        if (!all_finite)
        {
            /// The value under a NULL of the source is any value: only the other rows must be finite.
            if (!source_null_map)
                throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Unexpected inf or nan to integer conversion");

            for (size_t i = 0; i < input_rows_count; ++i)
            {
                if (!source_null_map[i] && !isFinite(vec_from[i]))
                    throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Unexpected inf or nan to integer conversion");
            }

            /// The same conversion as the scalar loop below, with the default value under the NULLs.
            #pragma clang loop vectorize(disable)
            for (size_t i = 0; i < input_rows_count; ++i)
                vec_to[i] = source_null_map[i] ? ToFieldType{} : static_cast<ToFieldType>(vec_from[i]);

            return std::move(col_to);
        }

        if constexpr (!std::is_same_v<Additions, AccurateConvertStrategyAdditions>)
        {
#if defined(__aarch64__)
            /// A vector instruction wraps a `Float64` outside of the range of a 32-bit integer, while the scalar one saturates it.
            /// Clamping gives the saturated value in every row, so this loop can be vectorized.
            if constexpr (std::is_same_v<FromFieldType, Float64> && is_any_of<ToFieldType, Int32, UInt32>)
            {
                constexpr auto lower = static_cast<Float64>(std::numeric_limits<ToFieldType>::min());
                constexpr auto upper = static_cast<Float64>(std::numeric_limits<ToFieldType>::max());
                for (size_t i = 0; i < input_rows_count; ++i)
                    vec_to[i] = static_cast<ToFieldType>(std::fmin(std::fmax(vec_from[i], lower), upper));
                return std::move(col_to);
            }
#endif
            /// The loop must remain scalar. A value outside of the range of the result type wraps around here,
            /// while the vector instructions saturate or return another value, and the result of a row
            /// would depend on whether it is converted by the vectorized body or by the scalar remainder.
            #pragma clang loop vectorize(disable)
            for (size_t i = 0; i < input_rows_count; ++i)
                vec_to[i] = static_cast<ToFieldType>(vec_from[i]);

            return std::move(col_to);
        }
    }

    for (size_t i = 0; i < input_rows_count; ++i)
    {
        /// Handle NaN/Inf when converting from float to integer
        if constexpr (is_float_to_int && !check_finite_in_separate_pass)
        {
            if (!isFinite(vec_from[i]))
            {
                if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
                {
                    vec_to[i] = 0;
                    (*vec_null_map_to)[i] = true;
                    continue;
                }
                else
                {
                    /// The value under a NULL of the source is any value.
                    if (source_null_map && source_null_map[i])
                    {
                        vec_to[i] = 0;
                        continue;
                    }
                    throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Unexpected inf or nan to integer conversion");
                }
            }
        }

        /// Accurate conversion with overflow checks
        if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>
                || std::is_same_v<Additions, AccurateConvertStrategyAdditions>)
        {
            bool convert_result = accurate::convertNumeric(vec_from[i], vec_to[i]);

            if (!convert_result)
            {
                if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
                {
                    vec_to[i] = 0;
                    (*vec_null_map_to)[i] = true;
                }
                else
                {
                    throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Value '{}' in column {} cannot be safely converted into type {}",
                        toString(vec_from[i]), named_from.column->getName(), result_type->getName());
                }
            }
        }
#if defined(__aarch64__)
        /// ARM64 optimized conversion: UInt64 -> BFloat16
        else if constexpr (std::is_same_v<FromFieldType, UInt64> && std::is_same_v<ToFieldType, BFloat16>)
        {
            const UInt64* __restrict s = &vec_from[i];
            BFloat16* __restrict d = &vec_to[i];
            size_t remaining = input_rows_count - i;

#if !defined(OS_DARWIN)
            _Pragma("clang diagnostic push")
            _Pragma("clang diagnostic ignored \"-Wpass-failed\"")
            _Pragma("clang loop vectorize_width(4) interleave_count(2)")
#endif
            for (size_t j = 0; j < remaining; ++j)
            {
                double tmp = static_cast<double>(s[j]);
                float f = static_cast<float>(tmp);
                d[j] = BFloat16(f);
            }
#if !defined(OS_DARWIN)
            _Pragma("clang diagnostic pop")
#endif

            i += remaining - 1;
        }
#endif
        else if constexpr (std::is_same_v<FromFieldType, UInt64> && std::is_same_v<ToFieldType, Float32>)
        {
            const UInt64* __restrict s = &vec_from[i];
            Float32* __restrict d = &vec_to[i];
            size_t remaining = input_rows_count - i;

#if defined(__aarch64__) && !defined(OS_DARWIN)
            _Pragma("clang diagnostic push")
            _Pragma("clang diagnostic ignored \"-Wpass-failed\"")
            _Pragma("clang loop vectorize_width(4) interleave_count(2)")
            for (size_t j = 0; j < remaining; ++j)
            {
                double tmp = static_cast<double>(s[j]);
                d[j] = Float32(tmp);
            }
            _Pragma("clang diagnostic pop")
#elif defined(__x86_64__)
            /// Prevent auto-vectorization on x86: the compiler's attempt to semi-vectorize
            /// UInt64->Float32 with AVX2 is slower than scalar code, because there is no
            /// vector instruction for this conversion before AVX-512.
            /// Also disable unrolling: with LTO on v3, the compiler unrolls this scalar
            /// loop 2-4x, bloating the function by ~2KB with no throughput benefit
            /// (vcvtsi2ss is inherently serial).
            _Pragma("clang loop vectorize(disable) unroll(disable)")
            for (size_t j = 0; j < remaining; ++j)
                d[j] = static_cast<Float32>(s[j]);
#else
            for (size_t j = 0; j < remaining; ++j)
                d[j] = static_cast<Float32>(s[j]);
#endif

            i += remaining - 1;
        }
        /// Default: simple static_cast conversion
        else
        {
            vec_to[i] = static_cast<ToFieldType>(vec_from[i]);
        }
    }

    if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
        return ColumnNullable::create(std::move(col_to), std::move(col_null_map_to));
    else
        return std::move(col_to);
}


/// The overflow behavior is for the conversions between numbers, dates and times, where a date or a time is on one of the sides.
/// The other conversions do not depend on it, and the parsing of a string takes it from the settings.
template <typename FromDataType, typename ToDataType>
constexpr bool conversion_depends_on_date_time_overflow_behavior
    = (IsDataTypeDateOrDateTimeOrTime<FromDataType> || IsDataTypeDateOrDateTimeOrTime<ToDataType>)
        && !is_any_of<FromDataType, DataTypeString, DataTypeFixedString>;

/// `toUnixTimestamp` differs from `toUInt32` only for these types of the argument.
template <typename FromDataType>
constexpr bool to_unix_timestamp_is_special_for = is_any_of<FromDataType, DataTypeString, DataTypeDate, DataTypeDate32>;

/** Conversion of number types to each other, enums to numbers, dates and datetimes to numbers and back: done by straight assignment.
  *  (Date is represented internally as number of days from some day; DateTime - as unix timestamp)
  *
  * Use it as `ConvertImpl`, see below.
  *
  * It is not a template of the function that does the conversion (`toUInt8`, `CAST`, `toIntervalDay` and so on):
  * the name of the function is needed only for the messages of exceptions, so it is an argument, and the only function
  * that converts differently is `toUnixTimestamp`, for some types (`to_unix_timestamp`). So the code for a pair of types
  * is compiled once for all functions. For the same reason there is one instantiation for all overflow behaviors
  * if the conversion does not depend on it.
  */
template <typename FromDataType, typename ToDataType, bool to_unix_timestamp, FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior>
struct ConvertTypesImpl
{
    static_assert(!to_unix_timestamp || to_unix_timestamp_is_special_for<FromDataType>,
        "Use ConvertImpl, which does not compile a separate conversion for toUnixTimestamp where it is the same");

    static_assert(date_time_overflow_behavior == default_date_time_overflow_behavior
        || conversion_depends_on_date_time_overflow_behavior<FromDataType, ToDataType>,
        "Use ConvertImpl, which does not compile the conversion for every overflow behavior where it does not depend on it");

    /// The scale of a `DateTime64` / `Time64` result, which its numeric transforms are constructed from.
    /// A plain conversion passes the scale itself as the additions, while `accurateCast` and `accurateCastOrNull`
    /// pass their strategy additions, which carry the scale.
    template <typename Additions>
    static UInt32 targetScale(const Additions & additions)
    {
        if constexpr (is_any_of<Additions, AccurateConvertStrategyAdditions, AccurateOrNullConvertStrategyAdditions>)
            return additions.scale;
        else
            return additions;
    }

    static constexpr auto source_nulls_check
        = date_time_overflow_behavior != FormatSettings::DateTimeOverflowBehavior::Throw && is_any_of<FromDataType, DataTypeBFloat16, DataTypeFloat32, DataTypeFloat64>
        ? SourceNullsCheck::NonFinite
        : SourceNullsCheck::All;

    /// `may_have_wide_scale`: see `ConvertImpl`.
    template <typename Additions = void *, bool may_have_wide_scale = false>
    static ColumnPtr NO_SANITIZE_UNDEFINED execute(
        const char * function_name,
        const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count,
        BehaviourOnErrorFromString from_string_tag, const FunctionConvertSettings & settings, Additions additions = Additions(),
        const UInt8 * source_null_map = nullptr)
    {
        const ColumnWithTypeAndName & named_from = arguments[0];

        if constexpr ((std::is_same_v<FromDataType, ToDataType> && !FromDataType::is_parametric)
            || (std::is_same_v<FromDataType, DataTypeEnum8> && std::is_same_v<ToDataType, DataTypeInt8>)
            || (std::is_same_v<FromDataType, DataTypeEnum16> && std::is_same_v<ToDataType, DataTypeInt16>))
        {
            /// If types are the same, reuse the columns.
            /// Conversions between Enum and the underlying type are also free.
            return named_from.column;
        }
        else if constexpr ((std::is_same_v<FromDataType, DataTypeDateTime> || std::is_same_v<FromDataType, DataTypeDate32>)
            && std::is_same_v<ToDataType, DataTypeDate>)
        {
            /// Conversion of DateTime to Date: throw off time component.
            /// Conversion of Date32 to Date.
            return DateTimeTransformImpl<FromDataType, ToDataType, ToDateImpl<date_time_overflow_behavior>, false>::template execute<Additions, source_nulls_check>(
                arguments, result_type, input_rows_count, {}, source_null_map);
        }
        else if constexpr (std::is_same_v<FromDataType, DataTypeDateTime> && std::is_same_v<ToDataType, DataTypeDate32>)
        {
            /// Conversion of DateTime to Date: throw off time component.
            return DateTimeTransformImpl<FromDataType, ToDataType, ToDate32Impl, false>::template execute<Additions, source_nulls_check>(
                arguments, result_type, input_rows_count, {}, source_null_map);
        }
        else if constexpr ((std::is_same_v<FromDataType, DataTypeDate> || std::is_same_v<FromDataType, DataTypeDate32>)
            && std::is_same_v<ToDataType, DataTypeDateTime>)
        {
            /// Conversion from Date/Date32 to DateTime.
            return DateTimeTransformImpl<FromDataType, ToDataType, ToDateTimeImpl<date_time_overflow_behavior>, false>::template execute<Additions, source_nulls_check>(
                arguments, result_type, input_rows_count, {}, source_null_map);
        }
        else if constexpr (std::is_same_v<FromDataType, DataTypeDateTime64> && std::is_same_v<ToDataType, DataTypeDate32>)
        {
            return DateTimeTransformImpl<DataTypeDateTime64, DataTypeDate32, TransformDateTime64<ToDate32Impl>, false>::template execute<Additions, source_nulls_check>(
                arguments, result_type, input_rows_count, additions, source_null_map);
        }
        /** Special case of converting Int8, Int16, (U)Int32, (U)Int64, (U)Int128 or (U)Int256 (and also, for convenience,
          * Float32, Float64, BFloat16) to Date. If the
          * number is less than 65536, then it is treated as DayNum, and if it's greater or equals to 65536,
          * then treated as unix timestamp. If the number exceeds UInt32, saturate to MAX_UINT32 then as DayNum.
          * It's a bit illogical, as we actually have two functions in one.
          * But allows to support frequent case,
          *  when user write toDate(UInt32), expecting conversion of unix timestamp to Date.
          *  (otherwise such usage would be frequent mistake).
          *
          * Same for converting to Date32, but the threshold is 2932896 (DATE_LUT_MAX_EXTEND_DAY_NUM, i.e. 9999-12-31)
          * instead of 65536.
          */
        else if constexpr ((
            std::is_same_v<FromDataType, DataTypeUInt16>
            || std::is_same_v<FromDataType, DataTypeUInt32>
            || std::is_same_v<FromDataType, DataTypeUInt64>
            || std::is_same_v<FromDataType, DataTypeUInt128>
            || std::is_same_v<FromDataType, DataTypeUInt256>
            || std::is_same_v<FromDataType, DataTypeUInt512>
            || std::is_same_v<FromDataType, DataTypeInt8>
            || std::is_same_v<FromDataType, DataTypeInt16>
            || std::is_same_v<FromDataType, DataTypeInt32>
            || std::is_same_v<FromDataType, DataTypeInt64>
            || std::is_same_v<FromDataType, DataTypeInt128>
            || std::is_same_v<FromDataType, DataTypeInt256>
            || std::is_same_v<FromDataType, DataTypeInt512>
            || std::is_same_v<FromDataType, DataTypeFloat32>
            || std::is_same_v<FromDataType, DataTypeFloat64>
            || std::is_same_v<FromDataType, DataTypeBFloat16>
            || std::is_same_v<FromDataType, DataTypeEnum8>
            || std::is_same_v<FromDataType, DataTypeEnum16>
            ) && std::is_same_v<ToDataType, DataTypeDate>)
        {
            return DateTimeTransformImpl<FromDataType, ToDataType, ToDateTransformFromSecondsOrDays<typename FromDataType::FieldType, date_time_overflow_behavior>, false>::template execute<Additions, source_nulls_check>(
                arguments, result_type, input_rows_count, {}, source_null_map);
        }
        else if constexpr ((
            std::is_same_v<FromDataType, DataTypeUInt16>
            || std::is_same_v<FromDataType, DataTypeUInt32>
            || std::is_same_v<FromDataType, DataTypeUInt64>
            || std::is_same_v<FromDataType, DataTypeUInt128>
            || std::is_same_v<FromDataType, DataTypeUInt256>
            || std::is_same_v<FromDataType, DataTypeUInt512>
            || std::is_same_v<FromDataType, DataTypeInt16>
            || std::is_same_v<FromDataType, DataTypeInt32>
            || std::is_same_v<FromDataType, DataTypeInt64>
            || std::is_same_v<FromDataType, DataTypeInt128>
            || std::is_same_v<FromDataType, DataTypeInt256>
            || std::is_same_v<FromDataType, DataTypeInt512>
            || std::is_same_v<FromDataType, DataTypeFloat32>
            || std::is_same_v<FromDataType, DataTypeFloat64>
            || std::is_same_v<FromDataType, DataTypeBFloat16>
            ) && std::is_same_v<ToDataType, DataTypeDate32>)
        {
            return DateTimeTransformImpl<FromDataType, ToDataType, ToDate32TransformFromSecondsOrDays<typename FromDataType::FieldType, date_time_overflow_behavior>, false>::template execute<Additions, source_nulls_check>(
                arguments, result_type, input_rows_count, {}, source_null_map);
        }
        else if constexpr (std::is_same_v<FromDataType, DataTypeDateTime> && std::is_same_v<ToDataType, DataTypeTime>)
        {
            return DateTimeTransformImpl<FromDataType, ToDataType, ToTimeTransformFromDateTime<typename FromDataType::FieldType, Int32, date_time_overflow_behavior>, false>::template execute<Additions, source_nulls_check>(
                    arguments, result_type, input_rows_count, {}, source_null_map);
        }
        /// Conversion of any number to Time. `Time` is a signed count of seconds of a clock reading, capped to
        /// `[-MAX_TIME_TIMESTAMP, MAX_TIME_TIMESTAMP]`, so every numeric source has to go through the saturating
        /// transforms. Otherwise an out-of-range value is stored as-is (and only clamped when it is printed),
        /// and the accurate cast cannot see that the value does not fit into the type.
        else if constexpr (IsDataTypeNumber<FromDataType> && std::is_same_v<ToDataType, DataTypeTime>)
        {
            if constexpr (is_signed_v<typename FromDataType::FieldType> || is_floating_point<typename FromDataType::FieldType>)
                return DateTimeTransformImpl<FromDataType, ToDataType, ToTimeTransform64Signed<typename FromDataType::FieldType, Int32, date_time_overflow_behavior>, false>::template execute<Additions, source_nulls_check>(
                    arguments, result_type, input_rows_count, {}, source_null_map);
            else
                return DateTimeTransformImpl<FromDataType, ToDataType, ToTimeTransform64<typename FromDataType::FieldType, Int32, date_time_overflow_behavior>, false>::template execute<Additions, source_nulls_check>(
                    arguments, result_type, input_rows_count, {}, source_null_map);
        }
        /// Special case of converting Int8, Int16, Int32, (U)Int64, (U)Int128 or (U)Int256 (and also, for
        /// convenience, Float32, Float64, BFloat16) to DateTime. Without the wide integers here the
        /// conversion would fall through to the generic numeric path, which narrows to `UInt32` modulo
        /// 2^32 instead of saturating - and the monotonicity `toDateTime` claims would not hold.
        /// `Enum8`/`Enum16` are stored as `Int8`/`Int16`, so they take the same saturating transform.
        else if constexpr ((
                std::is_same_v<FromDataType, DataTypeInt8>
                || std::is_same_v<FromDataType, DataTypeInt16>
                || std::is_same_v<FromDataType, DataTypeInt32>
                || std::is_same_v<FromDataType, DataTypeEnum8>
                || std::is_same_v<FromDataType, DataTypeEnum16>)
            && std::is_same_v<ToDataType, DataTypeDateTime>)
        {
            return DateTimeTransformImpl<FromDataType, ToDataType, ToDateTimeTransformSigned<typename FromDataType::FieldType, UInt32, date_time_overflow_behavior>, false>::template execute<Additions, source_nulls_check>(
                arguments, result_type, input_rows_count, {}, source_null_map);
        }
        else if constexpr ((
                std::is_same_v<FromDataType, DataTypeUInt64>
                || std::is_same_v<FromDataType, DataTypeUInt128>
                || std::is_same_v<FromDataType, DataTypeUInt256>
                || std::is_same_v<FromDataType, DataTypeUInt512>)
            && std::is_same_v<ToDataType, DataTypeDateTime>)
        {
            return DateTimeTransformImpl<FromDataType, ToDataType, ToDateTimeTransform64<typename FromDataType::FieldType, UInt32, date_time_overflow_behavior>, false>::template execute<Additions, source_nulls_check>(
                arguments, result_type, input_rows_count, {}, source_null_map);
        }
        else if constexpr ((
                std::is_same_v<FromDataType, DataTypeInt64>
                || std::is_same_v<FromDataType, DataTypeInt128>
                || std::is_same_v<FromDataType, DataTypeInt256>
                || std::is_same_v<FromDataType, DataTypeInt512>
                || std::is_same_v<FromDataType, DataTypeFloat32>
                || std::is_same_v<FromDataType, DataTypeFloat64>
                || std::is_same_v<FromDataType, DataTypeBFloat16>)
            && std::is_same_v<ToDataType, DataTypeDateTime>)
        {
            return DateTimeTransformImpl<FromDataType, ToDataType, ToDateTimeTransform64Signed<typename FromDataType::FieldType, UInt32, date_time_overflow_behavior>, false>::template execute<Additions, source_nulls_check>(
                arguments, result_type, input_rows_count, {}, source_null_map);
        }
        else if constexpr ((
                std::is_same_v<FromDataType, DataTypeInt8>
                || std::is_same_v<FromDataType, DataTypeInt16>
                || std::is_same_v<FromDataType, DataTypeInt32>
                || std::is_same_v<FromDataType, DataTypeInt64>
                || std::is_same_v<FromDataType, DataTypeInt128>
                || std::is_same_v<FromDataType, DataTypeInt256>
                || std::is_same_v<FromDataType, DataTypeInt512>)
            && (std::is_same_v<ToDataType, DataTypeDateTime64> || std::is_same_v<ToDataType, DataTypeTime64>))
        {
            if constexpr (std::is_same_v<ToDataType, DataTypeDateTime64>)
                return DateTimeTransformImpl<FromDataType, ToDataType, ToDateTime64TransformSigned<typename FromDataType::FieldType, date_time_overflow_behavior>, false>::template execute<Additions, source_nulls_check>(
                    arguments, result_type, input_rows_count, targetScale(additions), source_null_map);
            else
                return DateTimeTransformImpl<FromDataType, ToDataType, ToTime64TransformSigned<typename FromDataType::FieldType, date_time_overflow_behavior>, false>::template execute<Additions, source_nulls_check>(
                    arguments, result_type, input_rows_count, targetScale(additions), source_null_map);
        }
        /// Every unsigned carrier goes through the saturating transforms, not only the wide ones: without this
        /// `UInt32` skips them for `Time64` and stores an out-of-range value raw, and the narrow types would
        /// report the overflow mode differently from their signed counterparts. `UInt8` and `UInt16` cannot
        /// exceed either target, so for them the transform is only a (free) pass-through.
        else if constexpr ((std::is_same_v<FromDataType, DataTypeUInt8>
                || std::is_same_v<FromDataType, DataTypeUInt16>
                || std::is_same_v<FromDataType, DataTypeUInt32>
                || std::is_same_v<FromDataType, DataTypeUInt64>
                || std::is_same_v<FromDataType, DataTypeUInt128>
                || std::is_same_v<FromDataType, DataTypeUInt256>
                || std::is_same_v<FromDataType, DataTypeUInt512>)
            && (std::is_same_v<ToDataType, DataTypeDateTime64> || std::is_same_v<ToDataType, DataTypeTime64>))
        {
            if constexpr (std::is_same_v<ToDataType, DataTypeDateTime64>)
                return DateTimeTransformImpl<FromDataType, ToDataType, ToDateTime64TransformUnsigned<typename FromDataType::FieldType, date_time_overflow_behavior>, false>::template execute<Additions, source_nulls_check>(
                    arguments, result_type, input_rows_count, targetScale(additions), source_null_map);
            else
                return DateTimeTransformImpl<FromDataType, ToDataType, ToTime64TransformUnsigned<typename FromDataType::FieldType, date_time_overflow_behavior>, false>::template execute<Additions, source_nulls_check>(
                    arguments, result_type, input_rows_count, targetScale(additions), source_null_map);
        }
        else if constexpr ((
                std::is_same_v<FromDataType, DataTypeBFloat16>
                || std::is_same_v<FromDataType, DataTypeFloat32>
                || std::is_same_v<FromDataType, DataTypeFloat64>)
            && (std::is_same_v<ToDataType, DataTypeDateTime64> || std::is_same_v<ToDataType, DataTypeTime64>))
        {
            /// `BFloat16` is a `Float32` truncated to its top 16 bits, so every `BFloat16` value is exactly
            /// representable in a `Float32`; the transform computes in that carrier, whose arithmetic and bounds
            /// are exact enough for the tick domain, instead of in the 8-bit mantissa of the source.
            using FloatCarrierDataType = std::conditional_t<std::is_same_v<FromDataType, DataTypeBFloat16>, DataTypeFloat32, FromDataType>;
            using FloatCarrierType = typename FloatCarrierDataType::FieldType;
            if constexpr (std::is_same_v<ToDataType, DataTypeDateTime64>)
                return DateTimeTransformImpl<FromDataType, ToDataType, ToDateTime64TransformFloat<FloatCarrierDataType, FloatCarrierType, date_time_overflow_behavior>, false>::template execute<Additions, source_nulls_check>(
                    arguments, result_type, input_rows_count, targetScale(additions), source_null_map);
            else
                return DateTimeTransformImpl<FromDataType, ToDataType, ToTime64TransformFloat<FloatCarrierDataType, FloatCarrierType, date_time_overflow_behavior>, false>::template execute<Additions, source_nulls_check>(
                    arguments, result_type, input_rows_count, targetScale(additions), source_null_map);
        }
        /// Conversion of DateTime64 to Date or DateTime: discards fractional part.
        else if constexpr (std::is_same_v<FromDataType, DataTypeDateTime64>
            && std::is_same_v<ToDataType, DataTypeDate>)
        {
            using DateTransform = TransformDateTime64<ToDateImpl<date_time_overflow_behavior>>;
            const UInt32 from_scale = assert_cast<const DataTypeDateTime64 &>(*arguments[0].type).getScale();
            return DateTimeTransformImpl<FromDataType, ToDataType, DateTransform, false>::template execute<Additions, source_nulls_check>(
                arguments, result_type, input_rows_count, DateTransform(from_scale), source_null_map);
        }
        else if constexpr (std::is_same_v<FromDataType, DataTypeDateTime64>
            && std::is_same_v<ToDataType, DataTypeDateTime>)
        {
            using DateTimeTransform = TransformDateTime64<ToDateTimeImpl<date_time_overflow_behavior>>;
            const UInt32 from_scale = assert_cast<const DataTypeDateTime64 &>(*arguments[0].type).getScale();
            return DateTimeTransformImpl<FromDataType, ToDataType, DateTimeTransform, false>::template execute<Additions, source_nulls_check>(
                arguments, result_type, input_rows_count, DateTimeTransform(from_scale), source_null_map);
        }
        else if constexpr (std::is_same_v<FromDataType, DataTypeDateTime64>
            && std::is_same_v<ToDataType, DataTypeTime>)
        {
            return DateTimeTransformImpl<FromDataType, ToDataType, TransformDateTime64<ToTimeImpl<date_time_overflow_behavior>>, false>::template execute<Additions, source_nulls_check>(
                arguments, result_type, input_rows_count, additions, source_null_map);
        }
        else if constexpr (std::is_same_v<FromDataType, DataTypeTime64>
            && std::is_same_v<ToDataType, DataTypeTime>)
        {
            /// Time64 -> Time: drop the sub-second part. Both are timezone-unaware seconds-of-day, so
            /// no timezone offset is applied (that would silently shift values, cf. issue #104038).
            /// `TransformTime64` floors towards negative infinity (`-00:00:00.5` -> `-00:00:01`);
            /// `ToTimeTransform64Signed` clamps to the `Time` range honoring `date_time_overflow_behavior`.
            using TimeTransform = TransformTime64<ToTimeTransform64Signed<Int64, Int32, date_time_overflow_behavior>>;
            const UInt32 from_scale = assert_cast<const DataTypeTime64 &>(*arguments[0].type).getScale();
            return DateTimeTransformImpl<FromDataType, ToDataType, TimeTransform, false>::template execute<Additions, source_nulls_check>(
                arguments, result_type, input_rows_count, TimeTransform(from_scale), source_null_map);
        }
        else if constexpr (std::is_same_v<FromDataType, DataTypeTime64>
            && std::is_same_v<ToDataType, DataTypeDateTime>)
        {
            /// Time64 -> DateTime: reinterpret the whole-second part as seconds-since-epoch (1970-01-01),
            /// timezone-independent, matching the established Parquet `TIME` -> `DateTime` convention.
            /// `TransformTime64` floors towards negative infinity; `ToDateTimeImpl` applies the
            /// `DateTime` range handling honoring `date_time_overflow_behavior`.
            using DateTimeTransform = TransformTime64<ToDateTimeImpl<date_time_overflow_behavior>>;
            const UInt32 from_scale = assert_cast<const DataTypeTime64 &>(*arguments[0].type).getScale();
            return DateTimeTransformImpl<FromDataType, ToDataType, DateTimeTransform, false>::template execute<Additions, source_nulls_check>(
                arguments, result_type, input_rows_count, DateTimeTransform(from_scale), source_null_map);
        }
        else if constexpr (std::is_same_v<FromDataType, DataTypeTime>
            && std::is_same_v<ToDataType, DataTypeDateTime>)
        {
            /// Keep `Time` consistent with the scale-zero `Time64` path: the whole-second value is
            /// reinterpreted as seconds since the epoch, honoring `date_time_overflow_behavior`.
            return DateTimeTransformImpl<FromDataType, ToDataType, ToDateTimeTransformFromTime<date_time_overflow_behavior>, false>::template execute<Additions, source_nulls_check>(
                arguments, result_type, input_rows_count, {}, source_null_map);
        }
        else if constexpr (std::is_same_v<FromDataType, DataTypeTime>
            && std::is_same_v<ToDataType, DataTypeDate>)
        {
            /// Keep `Time` consistent with the scale-zero `Time64` path: both represent
            /// timezone-unaware seconds since the epoch for this conversion.
            return DateTimeTransformImpl<FromDataType, ToDataType, ToDateTransformFromTime64<date_time_overflow_behavior>, false>::template execute<Additions, source_nulls_check>(
                arguments, result_type, input_rows_count, {}, source_null_map);
        }
        else if constexpr (std::is_same_v<FromDataType, DataTypeTime>
            && std::is_same_v<ToDataType, DataTypeDate32>)
        {
            return DateTimeTransformImpl<FromDataType, ToDataType, ToDate32TransformFromTime64, false>::template execute<Additions, source_nulls_check>(
                arguments, result_type, input_rows_count, {}, source_null_map);
        }
        else if constexpr (std::is_same_v<FromDataType, DataTypeTime64>
            && std::is_same_v<ToDataType, DataTypeDate>)
        {
            using DateTransform = TransformTime64<ToDateTransformFromTime64<date_time_overflow_behavior>>;
            const UInt32 from_scale = assert_cast<const DataTypeTime64 &>(*arguments[0].type).getScale();
            return DateTimeTransformImpl<FromDataType, ToDataType, DateTransform, false>::template execute<Additions, source_nulls_check>(
                arguments, result_type, input_rows_count, DateTransform(from_scale), source_null_map);
        }
        else if constexpr (std::is_same_v<FromDataType, DataTypeTime64>
            && std::is_same_v<ToDataType, DataTypeDate32>)
        {
            using DateTransform = TransformTime64<ToDate32TransformFromTime64>;
            const UInt32 from_scale = assert_cast<const DataTypeTime64 &>(*arguments[0].type).getScale();
            return DateTimeTransformImpl<FromDataType, ToDataType, DateTransform, false>::template execute<Additions, source_nulls_check>(
                arguments, result_type, input_rows_count, DateTransform(from_scale), source_null_map);
        }
        else if constexpr (std::is_same_v<FromDataType, DataTypeTime64>
            && std::is_same_v<ToDataType, DataTypeTime64>)
        {
            using ToFieldType = typename ToDataType::FieldType;
            using ColVecFrom = typename FromDataType::ColumnType;
            using ColVecTo = typename ToDataType::ColumnType;

            const auto * col_from = checkAndGetColumn<ColVecFrom>(named_from.column.get());
            UInt32 scale = 0;
            if constexpr (std::is_same_v<Additions, AccurateConvertStrategyAdditions>
                || std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
                scale = additions.scale;
            else
                scale = additions;

            auto col_to = ColVecTo::create(0, scale);
            const auto & vec_from = col_from->getData();
            auto & vec_to = col_to->getData();
            vec_to.resize(input_rows_count);

            const auto can_convert_exactly = [&](const auto & value)
            {
                if (col_from->getScale() <= col_to->getScale())
                    return true;

                const auto divisor = DecimalUtils::scaleMultiplier<Time64::NativeType>(col_from->getScale() - col_to->getScale());
                return value.value % divisor == 0;
            };

            /// A `Time64` value is not necessarily inside the clock window: arithmetic such as
            /// `addSeconds(toTime64('00:00:00', 0), 4000000)` can produce one beyond 999:59:59. Check the window of the
            /// target like the numeric and `Decimal` sources do, so that such a value is rejected by the accurate casts
            /// and follows `date_time_overflow_behavior` otherwise, instead of being rescaled as is.
            const Int64 to_scale_multiplier = DecimalUtils::scaleMultiplier<Time64::NativeType>(col_to->getScale());
            const Int64 max_ticks = maxTicksForTime64(to_scale_multiplier);
            const Int64 min_ticks = minTicksForTime64(to_scale_multiplier);

            const auto try_convert = [&](const auto & value, ToFieldType & result)
            {
                return tryConvertDecimals<FromDataType, ToDataType>(value, col_from->getScale(), col_to->getScale(), result)
                    && result.value >= min_ticks && result.value <= max_ticks;
            };

            if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
            {
                auto col_null_map_to = ColumnUInt8::create(input_rows_count, false);
                auto & vec_null_map_to = col_null_map_to->getData();
                for (size_t i = 0; i < input_rows_count; ++i)
                {
                    ToFieldType result;
                    if (can_convert_exactly(vec_from[i]) && try_convert(vec_from[i], result))
                    {
                        vec_to[i] = result;
                    }
                    else
                    {
                        /// The value under a NULL must still be initialized: the nested column is
                        /// read as a whole (serialization, further conversions), so leaving the
                        /// element untouched would use uninitialized memory.
                        vec_to[i] = static_cast<ToFieldType>(0);
                        vec_null_map_to[i] = true;
                    }
                }
                return ColumnNullable::create(std::move(col_to), std::move(col_null_map_to));
            }
            else if constexpr (std::is_same_v<Additions, AccurateConvertStrategyAdditions>)
            {
                for (size_t i = 0; i < input_rows_count; ++i)
                {
                    ToFieldType result;
                    if (!can_convert_exactly(vec_from[i]) || !try_convert(vec_from[i], result))
                        throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Value {} cannot be safely converted into type {}", static_cast<double>(vec_from[i]), ToDataType::family_name);
                    vec_to[i] = result;
                }
            }
            else
            {
                for (size_t i = 0; i < input_rows_count; ++i)
                {
                    ToFieldType result;
                    if (try_convert(vec_from[i], result))
                    {
                        vec_to[i] = result;
                    }
                    else if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
                    {
                        /// The value under a NULL of the source is any value.
                        if (source_null_map && source_null_map[i])
                        {
                            vec_to[i] = static_cast<ToFieldType>(0);
                            continue;
                        }
                        throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                            "Value {} is out of bounds of type {} with scale {}",
                            vec_from[i].value, ToDataType::family_name, col_to->getScale());
                    }
                    else
                    {
                        /// Both the `saturate` and the (default) `ignore` mode clamp instead of failing.
                        vec_to[i] = static_cast<ToFieldType>(vec_from[i].value > 0 ? max_ticks : min_ticks);
                    }
                }
            }

            return col_to;
        }
        /// Conversion of Date or DateTime to DateTime64: add zero sub-second part.
        else if constexpr ((
                std::is_same_v<FromDataType, DataTypeDate>
                || std::is_same_v<FromDataType, DataTypeDate32>
                || std::is_same_v<FromDataType, DataTypeDateTime>)
            && std::is_same_v<ToDataType, DataTypeDateTime64>)
        {
            return DateTimeTransformImpl<FromDataType, ToDataType, ToDateTime64Transform<date_time_overflow_behavior>, false>::template execute<Additions, source_nulls_check>(
                arguments, result_type, input_rows_count, targetScale(additions), source_null_map);
        }
        /// Conversion of Time to DateTime64: treat seconds since midnight as seconds since 1970-01-01
        else if constexpr (std::is_same_v<FromDataType, DataTypeTime>
            && std::is_same_v<ToDataType, DataTypeDateTime64>)
        {
            return DateTimeTransformImpl<FromDataType, ToDataType, ToDateTime64TransformFromTime, false>::template execute<Additions, source_nulls_check>(
                arguments, result_type, input_rows_count, additions, source_null_map);
        }
        else if constexpr ((std::is_same_v<FromDataType, DataTypeDateTime> || std::is_same_v<FromDataType, DataTypeTime>)
                            && std::is_same_v<ToDataType, DataTypeTime64>)
        {
            return DateTimeTransformImpl<FromDataType, ToDataType, ToTime64Transform, false>::template execute<Additions, source_nulls_check>(
                arguments, result_type, input_rows_count, additions, source_null_map);
        }
        else if constexpr (std::is_same_v<FromDataType, DataTypeDateTime64>
                        && std::is_same_v<ToDataType, DataTypeTime64>)
        {
            using ToFieldType = typename ToDataType::FieldType;
            using ColVecFrom = typename FromDataType::ColumnType;
            using ColVecTo = typename ToDataType::ColumnType;

            const ColVecFrom * col_from = checkAndGetColumn<ColVecFrom>(named_from.column.get());
            typename ColVecTo::MutablePtr col_to = nullptr;

            const DateLUTImpl * time_zone = nullptr;

            UInt32 scale = 0;

            if constexpr (std::is_same_v<Additions, AccurateConvertStrategyAdditions>
                        || std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
                scale = additions.scale;
            else
                scale = additions;

            col_to = ColVecTo::create(0, scale);
            const auto & vec_from = col_from->getData();
            auto & vec_to = col_to->getData();
            vec_to.resize(input_rows_count);

            ColumnUInt8::MutablePtr col_null_map_to;
            ColumnUInt8::Container * vec_null_map_to = nullptr;
            if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
            {
                col_null_map_to = ColumnUInt8::create(input_rows_count, false);
                vec_null_map_to = &col_null_map_to->getData();
            }

            // Prefer the source DateTime64's timezone so Time64 reflects the same wall-clock time
            const auto & from_type = static_cast<const DataTypeDateTime64 &>(*arguments[0].type);
            time_zone = &from_type.getTimeZone();

            const auto can_convert_exactly = [&](const auto & value)
            {
                if (col_from->getScale() <= col_to->getScale())
                    return true;

                const auto divisor = DecimalUtils::scaleMultiplier<Time64::NativeType>(col_from->getScale() - col_to->getScale());
                return value.value % divisor == 0;
            };

            for (size_t i = 0; i < input_rows_count; ++i)
            {
                if (arguments.size() > 2 && !arguments[2].column.get()->getDataAt(i).empty())
                    time_zone = &DateLUT::instance(arguments[2].column.get()->getDataAt(i));

                /// The projection to the seconds of the local day always fits the target, so the only way for
                /// the conversion to be inexact is a reduction of the scale that drops a part of the fraction.
                /// The accurate casts reject such a value (as NULL or as an exception) instead of truncating it.
                if constexpr (std::is_same_v<Additions, AccurateConvertStrategyAdditions>
                    || std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
                {
                    if (!can_convert_exactly(vec_from[i]))
                    {
                        if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
                        {
                            vec_to[i] = static_cast<ToFieldType>(0);
                            (*vec_null_map_to)[i] = true;
                            continue;
                        }
                        else
                        {
                            throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Value {} cannot be safely converted into type {}",
                                static_cast<double>(vec_from[i]), ToDataType::family_name);
                        }
                    }
                }

                auto from_scale_mult = DecimalUtils::scaleMultiplier<Time64>(col_from->getScale());
                auto to_scale_mult = DecimalUtils::scaleMultiplier<Time64>(col_to->getScale());

                /// Split and localize at the SOURCE scale, where the sub-second fraction is intact. Rescaling
                /// to the target scale first can truncate a negative fraction across the second boundary, so
                /// timezoneOffset() would read the offset of the next second instead of the floor second.
                auto utc_seconds = vec_from[i] / from_scale_mult;
                auto fraction = vec_from[i] % from_scale_mult;
                if (fraction < 0)
                {
                    utc_seconds -= 1;
                    fraction += from_scale_mult;
                }
                Int64 offset = time_zone->timezoneOffset(static_cast<Int64>(utc_seconds));
                /// Reduce modulo 86400 before adding the offset: the sum overflows Int64 for extreme
                /// inputs such as INT64_MIN, and reducing first leaves the seconds-of-day unchanged.
                Int64 local_seconds = (static_cast<Int64>(utc_seconds) % 86400 + offset) % 86400;
                if (local_seconds < 0)
                    local_seconds += 86400;

                /// Reduce/expand the non-negative fraction to the target scale (truncating a positive value floors).
                Int64 fraction_i = static_cast<Int64>(fraction);
                Int64 fraction_to = col_to->getScale() >= col_from->getScale()
                    ? fraction_i * (to_scale_mult / from_scale_mult)
                    : fraction_i / (from_scale_mult / to_scale_mult);
                vec_to[i] = local_seconds * to_scale_mult + fraction_to;
            }

            if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
                return ColumnNullable::create(std::move(col_to), std::move(col_null_map_to));
            else
                return col_to;
        }
        /// Conversion of Time64 to DateTime64: Time64 stores sub-seconds since midnight
        /// which equals sub-seconds since epoch for 1970-01-01
        else if constexpr (std::is_same_v<FromDataType, DataTypeTime64>
                        && std::is_same_v<ToDataType, DataTypeDateTime64>)
        {
            using ToFieldType = typename ToDataType::FieldType;
            using ColVecFrom = typename FromDataType::ColumnType;
            using ColVecTo = typename ToDataType::ColumnType;

            const ColVecFrom * col_from = checkAndGetColumn<ColVecFrom>(named_from.column.get());

            UInt32 scale = 0;
            if constexpr (std::is_same_v<Additions, AccurateConvertStrategyAdditions>
                        || std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
                scale = additions.scale;
            else
                scale = additions;

            auto col_to = ColVecTo::create(0, scale);
            const auto & vec_from = col_from->getData();
            auto & vec_to = col_to->getData();
            vec_to.resize(input_rows_count);

            ColumnUInt8::MutablePtr col_null_map_to;
            ColumnUInt8::Container * vec_null_map_to = nullptr;
            if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
            {
                col_null_map_to = ColumnUInt8::create(input_rows_count, false);
                vec_null_map_to = &col_null_map_to->getData();
            }

            const auto can_convert_exactly = [&](const auto & value)
            {
                if (col_from->getScale() <= col_to->getScale())
                    return true;

                const auto divisor = DecimalUtils::scaleMultiplier<Time64::NativeType>(col_from->getScale() - col_to->getScale());
                return value.value % divisor == 0;
            };

            for (size_t i = 0; i < input_rows_count; ++i)
            {
                if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
                {
                    ToFieldType result;
                    if (can_convert_exactly(vec_from[i]) && tryConvertDecimals<FromDataType, ToDataType>(vec_from[i], col_from->getScale(), col_to->getScale(), result))
                        vec_to[i] = result;
                    else
                    {
                        vec_to[i] = static_cast<ToFieldType>(0);
                        (*vec_null_map_to)[i] = true;
                    }
                }
                else if constexpr (std::is_same_v<Additions, AccurateConvertStrategyAdditions>)
                {
                    ToFieldType result;
                    if (!can_convert_exactly(vec_from[i]) || !tryConvertDecimals<FromDataType, ToDataType>(vec_from[i], col_from->getScale(), col_to->getScale(), result))
                        throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Value {} cannot be safely converted into type {}", static_cast<double>(vec_from[i]), ToDataType::family_name);
                    vec_to[i] = result;
                }
                else if (source_null_map && source_null_map[i])
                {
                    /// The value under a NULL of the source is any value, and its conversion may throw.
                    vec_to[i] = static_cast<ToFieldType>(0);
                }
                else
                {
                    vec_to[i] = convertDecimals<FromDataType, ToDataType>(vec_from[i], col_from->getScale(), col_to->getScale());
                }
            }

            if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
                return ColumnNullable::create(std::move(col_to), std::move(col_null_map_to));
            else
                return col_to;
        }
        /// Conversion of a `Decimal` (including the rescaling of a `DateTime64`) to `DateTime64` or `Time64`.
        /// Both of these carry their value in `Int64` ticks, so a source outside the window of the target - a
        /// `Decimal64` counting more seconds than `Time64` can hold, or a scale-0 `DateTime64` in the year 2299
        /// that has no scale-9 representation - cannot be converted. Plain `convertDecimals` reports that as
        /// `DECIMAL_OVERFLOW`, which neither honours `date_time_overflow_behavior` nor lets `accurateCastOrNull`
        /// report the value as `NULL`, so these conversions follow the same rules as the numeric ones here: the
        /// accurate casts reject an unrepresentable value, and the overflow modes throw or clamp to the extreme
        /// representable tick of the target.
        else if constexpr ((std::is_same_v<ToDataType, DataTypeDateTime64> || std::is_same_v<ToDataType, DataTypeTime64>)
                        && ((IsDataTypeDecimal<FromDataType> && !IsDataTypeDateOrDateTimeOrTime<FromDataType>)
                            || (std::is_same_v<FromDataType, DataTypeDateTime64> && std::is_same_v<ToDataType, DataTypeDateTime64>)))
        {
            using ToFieldType = typename ToDataType::FieldType;
            using ColVecFrom = typename FromDataType::ColumnType;
            using ColVecTo = typename ToDataType::ColumnType;

            const ColVecFrom * col_from = checkAndGetColumn<ColVecFrom>(named_from.column.get());

            UInt32 scale = 0;
            if constexpr (std::is_same_v<Additions, AccurateConvertStrategyAdditions>
                        || std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
                scale = additions.scale;
            else
                scale = additions;

            /// With the same scale only the time zone can differ, which keeps the ticks.
            if constexpr (std::is_same_v<FromDataType, DataTypeDateTime64> && std::is_same_v<ToDataType, DataTypeDateTime64>)
            {
                if (col_from->getScale() == scale)
                {
                    if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
                        return ColumnNullable::create(named_from.column, ColumnUInt8::create(input_rows_count, false));
                    else
                        return named_from.column;
                }
            }

            auto col_to = ColVecTo::create(0, scale);
            const auto & vec_from = col_from->getData();
            auto & vec_to = col_to->getData();
            vec_to.resize(input_rows_count);

            ColumnUInt8::MutablePtr col_null_map_to;
            ColumnUInt8::Container * vec_null_map_to = nullptr;
            if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
            {
                col_null_map_to = ColumnUInt8::create(input_rows_count, false);
                vec_null_map_to = &col_null_map_to->getData();
            }

            const Int64 to_scale_multiplier = DecimalUtils::scaleMultiplier<typename ToDataType::FieldType::NativeType>(col_to->getScale());
            const Int64 max_ticks = std::is_same_v<ToDataType, DataTypeTime64>
                ? maxTicksForTime64(to_scale_multiplier) : maxTicksForDateTime64(to_scale_multiplier);
            const Int64 min_ticks = std::is_same_v<ToDataType, DataTypeTime64>
                ? minTicksForTime64(to_scale_multiplier) : minTicksForDateTime64(to_scale_multiplier);

            for (size_t i = 0; i < input_rows_count; ++i)
            {
                ToFieldType result{};
                /// `tryConvertDecimals` only reports an overflow of the `Int64` ticks, while the target also has a
                /// calendar (or clock) window inside them: a `Decimal64(3)` of 10^12 seconds rescales without
                /// overflowing yet is no `DateTime64`, so the window is checked here as well.
                if (tryConvertDecimals<FromDataType, ToDataType>(vec_from[i], col_from->getScale(), col_to->getScale(), result)
                    && result.value >= min_ticks && result.value <= max_ticks)
                {
                    vec_to[i] = result;
                    continue;
                }

                if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
                {
                    vec_to[i] = static_cast<ToFieldType>(0);
                    (*vec_null_map_to)[i] = true;
                }
                else if constexpr (std::is_same_v<Additions, AccurateConvertStrategyAdditions>)
                {
                    throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Value {} cannot be safely converted into type {}",
                        vec_from[i].value, ToDataType::family_name);
                }
                else if constexpr (date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Throw)
                {
                    /// The value under a NULL of the source is any value.
                    if (source_null_map && source_null_map[i])
                    {
                    vec_to[i] = static_cast<ToFieldType>(0);
                    continue;
                    }
                    throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                        "Value {} is out of bounds of type {} with scale {}",
                        vec_from[i].value, ToDataType::family_name, col_to->getScale());
                }
                else
                {
                    /// Both the `saturate` and the (default) `ignore` mode clamp instead of failing.
                    vec_to[i] = static_cast<ToFieldType>(vec_from[i].value > 0 ? max_ticks : min_ticks);
                }
            }

            if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
                return ColumnNullable::create(std::move(col_to), std::move(col_null_map_to));
            else
                return col_to;
        }
        else if constexpr (IsDataTypeDateOrDateTimeOrTime<FromDataType>
            && std::is_same_v<ToDataType, DataTypeString>)
        {
            /// Date or DateTime to String

            using FromFieldType = typename FromDataType::FieldType;
            using ColVecType = ColumnVectorOrDecimal<FromFieldType>;

            auto datetime_arg = arguments[0];

            const DateLUTImpl * time_zone = nullptr;
            const ColumnConst * time_zone_column = nullptr;

            if (arguments.size() == 1)
            {
                auto non_null_args = createBlockWithNestedColumns(arguments);
                time_zone = &extractTimeZoneFromFunctionArguments(non_null_args, 1, 0);
            }
            else /// When we have a column for timezone
            {
                datetime_arg.column = datetime_arg.column->convertToFullColumnIfConst();

                if constexpr (std::is_same_v<FromDataType, DataTypeDate> || std::is_same_v<FromDataType, DataTypeDate32>)
                    time_zone = &DateLUT::instance();
                /// For argument of Date or DateTime type, second argument with time zone could be specified.
                if constexpr (std::is_same_v<FromDataType, DataTypeDateTime> || std::is_same_v<FromDataType, DataTypeDateTime64>)
                {
                    if (time_zone_column = checkAndGetColumnConst<ColumnString>(arguments[1].column.get()); time_zone_column)
                    {
                        auto non_null_args = createBlockWithNestedColumns(arguments);
                        time_zone = &extractTimeZoneFromFunctionArguments(non_null_args, 1, 0);
                    }
                }
            }
            const auto & col_with_type_and_name = columnGetNested(datetime_arg);

            if (const auto col_from = checkAndGetColumn<ColVecType>(col_with_type_and_name.column.get()))
            {
                auto col_to = ColumnString::create();

                typename ColVecType::ContainerView vec_from = col_from->getData();
                ColumnString::Chars & data_to = col_to->getChars();
                ColumnString::Offsets & offsets_to = col_to->getOffsets();
                size_t size = vec_from.size();

                if constexpr (std::is_same_v<FromDataType, DataTypeDate>)
                    data_to.resize(size * strlen("YYYY-MM-DD"));
                else if constexpr (std::is_same_v<FromDataType, DataTypeDate32>)
                    data_to.resize(size * strlen("YYYY-MM-DD"));
                else if constexpr (std::is_same_v<FromDataType, DataTypeTime>)
                    data_to.resize(size * strlen("hhh:mm:ss"));
                else if constexpr (std::is_same_v<FromDataType, DataTypeTime64>)
                    data_to.resize(size * (strlen("hhh:mm:ss.") + col_from->getScale()));
                else if constexpr (std::is_same_v<FromDataType, DataTypeDateTime>)
                    data_to.resize(size * strlen("YYYY-MM-DD hh:mm:ss"));
                else if constexpr (std::is_same_v<FromDataType, DataTypeDateTime64>)
                    data_to.resize(size * (strlen("YYYY-MM-DD hh:mm:ss.") + col_from->getScale()));
                else
                    data_to.resize(size * 3);   /// Arbitrary

                offsets_to.resize(size);

                WriteBufferFromVector<ColumnString::Chars> write_buffer(data_to);
                const FromDataType & type = static_cast<const FromDataType &>(*col_with_type_and_name.type);

                ColumnUInt8::MutablePtr null_map = copyNullMap(datetime_arg.column);

                bool cut_trailing_zeros_align_to_groups_of_thousands = settings.date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands;

                if (arguments.size() > 1 && arguments[1].type->isNullable())
                {
                    if (auto tz_null_map = copyNullMap(arguments[1].column->convertToFullColumnIfConst()))
                    {
                        if (null_map)
                        {
                            auto & dst = null_map->getData();
                            const auto & src = tz_null_map->getData();
                            for (size_t i = 0; i < dst.size(); ++i)
                                dst[i] |= src[i];
                        }
                        else
                        {
                            null_map = std::move(tz_null_map);
                        }
                    }
                }

                if (null_map)
                {
                    for (size_t i = 0; i < size; ++i)
                    {
                        if (!null_map->getData()[i] && !time_zone_column && arguments.size() > 1)
                        {
                            if (!arguments[1].column.get()->getDataAt(i).empty())
                                time_zone = &DateLUT::instance(arguments[1].column.get()->getDataAt(i));
                            else
                                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Provided time zone must be non-empty");
                        }
                        const DateLUTImpl * effective_tz = time_zone ? time_zone : &DateLUT::instance("UTC");
                        bool is_ok = true;
                        if constexpr (std::is_same_v<FromDataType, DataTypeDateTime64>)
                        {
                            if (cut_trailing_zeros_align_to_groups_of_thousands)
                                writeDateTimeTextCutTrailingZerosAlignToGroupOfThousands(DateTime64(vec_from[i]), type.getScale(), write_buffer, *effective_tz);
                            else
                                is_ok = FormatImpl<FromDataType>::template execute<bool>(vec_from[i], write_buffer, &type, effective_tz);
                        }
                        else if constexpr (std::is_same_v<FromDataType, DataTypeTime64>)
                        {
                            if (cut_trailing_zeros_align_to_groups_of_thousands)
                                writeTime64TextCutTrailingZerosAlignToGroupOfThousands(Time64(vec_from[i]), type.getScale(), write_buffer);
                            else
                                is_ok = FormatImpl<FromDataType>::template execute<bool>(vec_from[i], write_buffer, &type, effective_tz);
                        }
                        else
                        {
                            is_ok = FormatImpl<FromDataType>::template execute<bool>(vec_from[i], write_buffer, &type, effective_tz);
                        }
                        null_map->getData()[i] |= !is_ok;
                        offsets_to[i] = write_buffer.count();
                    }
                }
                else
                {
                    for (size_t i = 0; i < size; ++i)
                    {
                        if (!time_zone_column && arguments.size() > 1)
                        {
                            if (!arguments[1].column.get()->getDataAt(i).empty())
                                time_zone = &DateLUT::instance(arguments[1].column.get()->getDataAt(i));
                            else
                                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Provided time zone must be non-empty");
                        }
                        if constexpr (std::is_same_v<FromDataType, DataTypeDateTime64>)
                        {
                            if (cut_trailing_zeros_align_to_groups_of_thousands)
                                writeDateTimeTextCutTrailingZerosAlignToGroupOfThousands(DateTime64(vec_from[i]), type.getScale(), write_buffer, *time_zone);
                            else
                                FormatImpl<FromDataType>::template execute<bool>(vec_from[i], write_buffer, &type, time_zone);
                        }
                        else if constexpr (std::is_same_v<FromDataType, DataTypeTime64>)
                        {
                            if (cut_trailing_zeros_align_to_groups_of_thousands)
                                writeTime64TextCutTrailingZerosAlignToGroupOfThousands(Time64(vec_from[i]), type.getScale(), write_buffer);
                            else
                                FormatImpl<FromDataType>::template execute<bool>(vec_from[i], write_buffer, &type, time_zone);
                        }
                        else
                        {
                            FormatImpl<FromDataType>::template execute<bool>(vec_from[i], write_buffer, &type, time_zone);
                        }
                        offsets_to[i] = write_buffer.count();
                    }
                }

                write_buffer.finalize();

                if (null_map)
                    return createNullableResult(std::move(col_to), std::move(null_map));
                return col_to;
            }
            else
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}",
                        arguments[0].column->getName(), function_name);
        }
        /// Conversion from FixedString to String.
        /// Cutting sequences of zero bytes from end of strings.
        else if constexpr (std::is_same_v<ToDataType, DataTypeString>
            && std::is_same_v<FromDataType, DataTypeFixedString>)
        {
            ColumnUInt8::MutablePtr null_map = copyNullMap(arguments[0].column);
            const auto & nested =  columnGetNested(arguments[0]);
            if (const ColumnFixedString * col_from = checkAndGetColumn<ColumnFixedString>(nested.column.get()))
            {
                auto col_to = ColumnString::create();

                ColumnFixedString::CharsView data_from = col_from->getChars();
                ColumnString::Chars & data_to = col_to->getChars();
                ColumnString::Offsets & offsets_to = col_to->getOffsets();
                size_t size = col_from->size();
                size_t n = col_from->getN();
                data_to.resize(size * n);
                offsets_to.resize(size);

                size_t offset_from = 0;
                size_t offset_to = 0;
                for (size_t i = 0; i < size; ++i)
                {
                    if (!null_map || !null_map->getData()[i])
                    {
                        size_t bytes_to_copy = n;
                        while (bytes_to_copy > 0 && data_from[offset_from + bytes_to_copy - 1] == 0)
                            --bytes_to_copy;

                        memcpy(&data_to[offset_to], &data_from[offset_from], bytes_to_copy);
                        offset_to += bytes_to_copy;
                    }
                    offsets_to[i] = offset_to;
                    offset_from += n;
                }

                data_to.resize(offset_to);
                if (result_type->isNullable() && null_map)
                    return createNullableResult(std::move(col_to), std::move(null_map));
                return col_to;
            }
            else
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}",
                        arguments[0].column->getName(), function_name);
        }
        else if constexpr (std::is_same_v<ToDataType, DataTypeString>)
        {
            /// Anything else to String.

            using FromFieldType = typename FromDataType::FieldType;
            using ColVecType = ColumnVectorOrDecimal<FromFieldType>;

            ColumnUInt8::MutablePtr null_map = copyNullMap(arguments[0].column);

            const auto & col_with_type_and_name = columnGetNested(arguments[0]);
            const auto & type = static_cast<const FromDataType &>(*col_with_type_and_name.type);

            if (const auto col_from = checkAndGetColumn<ColVecType>(col_with_type_and_name.column.get()))
            {
                auto col_to = ColumnString::create();

                typename ColVecType::ContainerView vec_from = col_from->getData();
                ColumnString::Chars & data_to = col_to->getChars();
                ColumnString::Offsets & offsets_to = col_to->getOffsets();
                size_t size = vec_from.size();

                data_to.resize(size * 3); /// A guess (arbitrary).
                offsets_to.resize(size);

                WriteBufferFromVector<ColumnString::Chars> write_buffer(data_to);

                if (null_map)
                {
                    for (size_t i = 0; i < size; ++i)
                    {
                        bool is_ok = FormatImpl<FromDataType>::template execute<bool>(vec_from[i], write_buffer, &type, nullptr);
                        /// We don't use timezones in this branch
                        null_map->getData()[i] |= !is_ok;
                        offsets_to[i] = write_buffer.count();
                    }
                }
                else
                {
                    for (size_t i = 0; i < size; ++i)
                    {
                        FormatImpl<FromDataType>::template execute<void>(vec_from[i], write_buffer, &type, nullptr);
                        offsets_to[i] = write_buffer.count();
                    }
                }

                write_buffer.finalize();

                if (null_map)
                    return createNullableResult(std::move(col_to), std::move(null_map));
                return col_to;
            }
            else
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}",
                        arguments[0].column->getName(), function_name);
        }
        else if constexpr (to_unix_timestamp
            && std::is_same_v<FromDataType, DataTypeString>
            && std::is_same_v<ToDataType, DataTypeUInt32>)
        {
            /// The string is parsed as `DateTime`, and this is the same for `toUnixTimestamp` and for `toDateTime`.
            return ConvertTypesImpl<FromDataType, DataTypeDateTime, false, date_time_overflow_behavior>::template execute<Additions>(
                function_name, arguments, result_type, input_rows_count, from_string_tag, settings);
        }
        else if constexpr ((std::is_same_v<FromDataType, DataTypeString> || std::is_same_v<FromDataType, DataTypeFixedString>))
        {
#define GENERATE_PARSING_MODE_CASE(PARSING_MODE, EXCEPTION_MODE) \
    case FormatSettings::DateTimeInputFormat::PARSING_MODE: \
    { \
        return ConvertThroughParsing<FromDataType, \
                                     ToDataType, \
                                     ConvertFromStringExceptionMode::EXCEPTION_MODE, \
                                     ConvertFromStringParsingMode::PARSING_MODE>::execute( \
                                         function_name, arguments, result_type, input_rows_count, settings, additions, source_null_map); \
    }

            switch (from_string_tag)
            {
                case BehaviourOnErrorFromString::ConvertDefaultBehaviorTag:
                {
                    switch (settings.cast_string_to_date_time_mode)
                    {
                        GENERATE_PARSING_MODE_CASE(Basic, Throw)
                        GENERATE_PARSING_MODE_CASE(BestEffort, Throw)
                        GENERATE_PARSING_MODE_CASE(BestEffortUS, Throw)
                    }
                }
                case BehaviourOnErrorFromString::ConvertReturnNullOnErrorTag:
                {
                    switch (settings.cast_string_to_date_time_mode)
                    {
                        GENERATE_PARSING_MODE_CASE(Basic, Null)
                        GENERATE_PARSING_MODE_CASE(BestEffort, Null)
                        GENERATE_PARSING_MODE_CASE(BestEffortUS, Null)
                    }
                }
                case BehaviourOnErrorFromString::ConvertReturnZeroOnErrorTag:
                {
                    switch (settings.cast_string_to_date_time_mode)
                    {
                        GENERATE_PARSING_MODE_CASE(Basic, Zero)
                        GENERATE_PARSING_MODE_CASE(BestEffort, Zero)
                        GENERATE_PARSING_MODE_CASE(BestEffortUS, Zero)
                    }
                }
            }

#undef GENERATE_PARSING_MODE_CASE
        }
        else if constexpr (std::is_same_v<FromDataType, DataTypeInterval> && std::is_same_v<ToDataType, DataTypeInterval>)
        {
            IntervalKind to = typeid_cast<const DataTypeInterval *>(result_type.get())->getKind();
            IntervalKind from = typeid_cast<const DataTypeInterval *>(arguments[0].type.get())->getKind();

            if (from == to || arguments[0].column->empty())
                return arguments[0].column;

            Int64 conversion_factor = 1;

            int from_position = from.toBinary();
            int to_position = to.toBinary(); /// Positions of each interval according to granularity map

            bool is_const = isColumnConst(*arguments[0].column);
            size_t calc_num_rows = is_const ? 1 : input_rows_count;
            auto res_col = IColumn::mutate(ColumnInt64::create(calc_num_rows));
            auto & res_data = assert_cast<ColumnInt64 &>(*res_col).getData();

            /// interval_conversions[i] holds the factor between kind i and kind i-1,
            /// so every boundary crossing between kinds i-1 and i uses interval_conversions[i]
            if (from_position < to_position)
            {
                for (int i = from_position + 1; i <= to_position; ++i)
                    conversion_factor *= interval_conversions[i];
                for (size_t row = 0; row < calc_num_rows; ++row)
                    res_data[row] = arguments[0].column->getInt(row) / conversion_factor;
            }
            else
            {
                for (int i = from_position; i > to_position; --i)
                    conversion_factor *= interval_conversions[i];
                for (size_t row = 0; row < calc_num_rows; ++row)
                    res_data[row] = arguments[0].column->getInt(row) * conversion_factor;
            }

            if (is_const)
                res_col = ColumnConst::create(std::move(res_col), input_rows_count);
            return std::move(res_col);
        }
        else
        {
            using FromFieldType = typename FromDataType::FieldType;
            using ToFieldType = typename ToDataType::FieldType;
            using ColVecFrom = typename FromDataType::ColumnType;
            using ColVecTo = typename ToDataType::ColumnType;

            if constexpr ((IsDataTypeDecimal<FromDataType> || IsDataTypeDecimal<ToDataType>)
                && !(std::is_same_v<DataTypeDateTime64, FromDataType> || std::is_same_v<DataTypeDateTime64, ToDataType>)
                && !(std::is_same_v<DataTypeTime64, FromDataType> || std::is_same_v<DataTypeTime64, ToDataType>)
                && (!IsDataTypeDecimalOrNumber<FromDataType> || !IsDataTypeDecimalOrNumber<ToDataType>))
            {
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}",
                    named_from.column->getName(), function_name);
            }

            const ColVecFrom * col_from = checkAndGetColumn<ColVecFrom>(named_from.column.get());
            if (!col_from)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}",
                    named_from.column->getName(), function_name);

            typename ColVecTo::MutablePtr col_to = nullptr;

            if constexpr (IsDataTypeDecimal<ToDataType>)
            {
                UInt32 scale = 0;

                if constexpr (std::is_same_v<Additions, AccurateConvertStrategyAdditions>
                    || std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>)
                {
                    scale = additions.scale;
                }
                else
                {
                    scale = additions;
                }

                col_to = ColVecTo::create(0, scale);
            }
            else
                col_to = ColVecTo::create();

            const auto & vec_from = col_from->getData();
            auto & vec_to = col_to->getData();
            vec_to.resize(input_rows_count);

            /// Helper macro to wrap result in Nullable if needed (creates empty null map for special conversions)
            #define RETURN_NULLABLE_IF_NEEDED(col_name) \
                do { \
                    if constexpr (std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>) \
                    { \
                        ColumnUInt8::MutablePtr col_null_map_to = ColumnUInt8::create(input_rows_count, false); \
                        return ColumnNullable::create(std::move(col_name), std::move(col_null_map_to)); \
                    } \
                    else \
                        return col_name; \
                } while (false)

            /// Bool conversion
            if constexpr (std::is_same_v<ToDataType, DataTypeUInt8>)
            {
                if (isBool(result_type) || isSimpleAggregateFunctionOfBool(*result_type))
                {
                    convertToBool<FromFieldType>(vec_to, vec_from, input_rows_count);
                    RETURN_NULLABLE_IF_NEEDED(col_to);
                }
            }

            /// UUID <-> UInt128 conversions
            if constexpr (std::is_same_v<FromDataType, DataTypeUUID> && std::is_same_v<ToDataType, DataTypeUInt128>)
            {
                convertFromUUIDToUInt128(vec_to, vec_from, input_rows_count);
                RETURN_NULLABLE_IF_NEEDED(col_to);
            }

            /// UUID2 <-> UInt128 conversions. `UUID2` stores the value as a plain big-endian integer equal to the
            /// UInt128 value, so this is a bit-for-bit identity (unlike `UUID`, which needs a half-swap).
            if constexpr (std::is_same_v<FromDataType, DataTypeUUID2> && std::is_same_v<ToDataType, DataTypeUInt128>)
            {
                for (size_t i = 0; i < input_rows_count; ++i)
                    vec_to[i] = vec_from[i].toUnderType();
                RETURN_NULLABLE_IF_NEEDED(col_to);
            }
            if constexpr (std::is_same_v<FromDataType, DataTypeUInt128> && std::is_same_v<ToDataType, DataTypeUUID2>)
            {
                for (size_t i = 0; i < input_rows_count; ++i)
                    vec_to[i] = ToFieldType(vec_from[i]);
                RETURN_NULLABLE_IF_NEEDED(col_to);
            }

            /// UUID <-> UUID2 conversions differ only by swapping the two 64-bit halves.
            if constexpr ((std::is_same_v<FromDataType, DataTypeUUID> && std::is_same_v<ToDataType, DataTypeUUID2>)
                || (std::is_same_v<FromDataType, DataTypeUUID2> && std::is_same_v<ToDataType, DataTypeUUID>))
            {
                for (size_t i = 0; i < input_rows_count; ++i)
                    vec_to[i] = UUIDHelpers::swapHalves(vec_from[i]);
                RETURN_NULLABLE_IF_NEEDED(col_to);
            }

            /// IPv6 <-> UInt128 conversions
            if constexpr (std::is_same_v<FromDataType, DataTypeIPv6> && std::is_same_v<ToDataType, DataTypeUInt128>)
            {
                convertFromIPv6ToUInt128(vec_to, vec_from, input_rows_count);
                RETURN_NULLABLE_IF_NEEDED(col_to);
            }
            else if constexpr (std::is_same_v<FromDataType, DataTypeUInt128> && std::is_same_v<ToDataType, DataTypeIPv6>)
            {
                convertFromUInt128toIPv6(vec_to, vec_from, input_rows_count);
                RETURN_NULLABLE_IF_NEEDED(col_to);
            }

            /// Date/Time conversions
            else if constexpr (
                ((std::is_same_v<FromDataType, DataTypeDate> || std::is_same_v<FromDataType, DataTypeDate32>)
                    && (std::is_same_v<ToDataType, DataTypeTime> || std::is_same_v<ToDataType, DataTypeTime64>))
                || ((std::is_same_v<ToDataType, DataTypeDate> || std::is_same_v<ToDataType, DataTypeDate32>)
                    && (std::is_same_v<FromDataType, DataTypeTime> || std::is_same_v<FromDataType, DataTypeTime64>)))
            {
                convertDateTimeToZero<ToFieldType>(vec_to, input_rows_count);
                RETURN_NULLABLE_IF_NEEDED(col_to);
            }

            /// IPv4 <-> IPv6 conversions
            else if constexpr (std::is_same_v<ToDataType, DataTypeIPv4> && std::is_same_v<FromDataType, DataTypeIPv6>)
            {
                convertFromIPv6ToIPv4(vec_to, vec_from, input_rows_count, named_from, source_null_map);
                RETURN_NULLABLE_IF_NEEDED(col_to);
            }
            else if constexpr (std::is_same_v<ToDataType, DataTypeIPv6> && std::is_same_v<FromDataType, DataTypeIPv4>)
            {
                convertFromIPv4ToIPv6(vec_to, vec_from, input_rows_count);
                RETURN_NULLABLE_IF_NEEDED(col_to);
            }

            /// Accurate unsigned integer -> IPv4 conversion. Must precede the arms below, which truncate.
            else if constexpr (std::is_same_v<ToDataType, DataTypeIPv4>
                && is_any_of<FromDataType, DataTypeUInt8, DataTypeUInt16, DataTypeUInt32, DataTypeUInt64>
                && (std::is_same_v<Additions, AccurateConvertStrategyAdditions>
                    || std::is_same_v<Additions, AccurateOrNullConvertStrategyAdditions>))
            {
                return convertToIPv4Accurate<Additions, FromFieldType, ToFieldType>(
                    std::move(col_to), vec_to, vec_from, input_rows_count, named_from, result_type);
            }

            /// UInt64 -> IPv4 conversion
            else if constexpr (std::is_same_v<ToDataType, DataTypeIPv4> && std::is_same_v<FromDataType, DataTypeUInt64>)
            {
                convertFromUInt64ToIPv4<ToFieldType>(vec_to, vec_from, input_rows_count);
                RETURN_NULLABLE_IF_NEEDED(col_to);
            }

            /// Date to Unix timestamp conversion
            else if constexpr (to_unix_timestamp
                && (std::is_same_v<FromDataType, DataTypeDate> || std::is_same_v<FromDataType, DataTypeDate32>))
            {
                convertToUnixTimestampFromDate<ToFieldType>(vec_to, vec_from, input_rows_count);
                RETURN_NULLABLE_IF_NEEDED(col_to);
            }

            /// Type compatibility checks
            else if constexpr (std::is_same_v<FromDataType, DataTypeUUID> != std::is_same_v<ToDataType, DataTypeUUID>)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                                "Conversion between numeric types and UUID is not supported. "
                                "Probably the passed UUID is unquoted");
            /// UUID2 <-> UInt128 and UUID2 <-> UUID are handled above (and return early); any other mix with a
            /// non-UUID2 type is an unsupported numeric conversion.
            else if constexpr (std::is_same_v<FromDataType, DataTypeUUID2> != std::is_same_v<ToDataType, DataTypeUUID2>)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                                "Conversion between numeric types and UUID2 is not supported. "
                                "Probably the passed UUID2 is unquoted");
            else if constexpr (
                (std::is_same_v<FromDataType, DataTypeIPv4> != std::is_same_v<ToDataType, DataTypeIPv4>)
                && !(is_any_of<FromDataType, DataTypeUInt8, DataTypeUInt16, DataTypeUInt32, DataTypeUInt64, DataTypeIPv6>
                    || is_any_of<ToDataType, DataTypeUInt32, DataTypeUInt64, DataTypeUInt128, DataTypeUInt256, DataTypeUInt512, DataTypeIPv6>))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Conversion from {} to {} is not supported",
                                TypeName<typename FromDataType::FieldType>, TypeName<typename ToDataType::FieldType>);
            else if constexpr (std::is_same_v<FromDataType, DataTypeIPv6> != std::is_same_v<ToDataType, DataTypeIPv6>
                && !(std::is_same_v<ToDataType, DataTypeIPv4> || std::is_same_v<FromDataType, DataTypeIPv4>))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                                "Conversion between numeric types and IPv6 is not supported. "
                                "Probably the passed IPv6 is unquoted");

            /// All decimal conversions (decimal-to-decimal, number-to-decimal, decimal-to-number)
            /// Batch path for eligible types is handled inside convertDecimal.
            else if constexpr (IsDataTypeDecimal<FromDataType> || IsDataTypeDecimal<ToDataType>)
                return convertDecimal<Additions, FromDataType, ToDataType, may_have_wide_scale>(std::move(col_to), col_from, input_rows_count, source_null_map);

            /// General numeric conversion
            else
                return convertNumericGeneral<Additions, FromFieldType, ToFieldType>(std::move(col_to), vec_to, vec_from, input_rows_count, named_from, result_type, source_null_map);

#undef RETURN_NULLABLE_IF_NEEDED
        }
    }
};

/// The conversion that the function `Name` does: `ConvertTypesImpl` with the name of the function as an argument,
/// instantiated only for what the code of the conversion depends on.
template <typename FromDataType, typename ToDataType, typename Name,
    FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior = default_date_time_overflow_behavior>
struct ConvertImpl
{
    using Impl = ConvertTypesImpl<
        FromDataType,
        ToDataType,
        std::is_same_v<Name, NameToUnixTimestamp> && to_unix_timestamp_is_special_for<FromDataType>,
        conversion_depends_on_date_time_overflow_behavior<FromDataType, ToDataType>
            ? date_time_overflow_behavior
            : default_date_time_overflow_behavior>;

    template <typename Additions = void *>
    ALWAYS_INLINE static ColumnPtr execute(
        const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count,
        BehaviourOnErrorFromString from_string_tag, const FunctionConvertSettings & settings, Additions additions = Additions(),
        const UInt8 * source_null_map = nullptr)
    {
        /// A `Decimal128` scale with a multiplier wider than 64 bits (see `DecimalUtils::getWholePart`) has a conversion to
        /// integers of its own, chosen once for the column, so that the conversion of the other scales keeps its code.
        if constexpr (std::is_same_v<FromDataType, DataTypeDecimal<Decimal128>> && std::is_same_v<Additions, void *>
            && IsDataTypeNumber<ToDataType> && !is_floating_point<typename ToDataType::FieldType>)
        {
            const auto * column = checkAndGetColumn<ColumnDecimal<Decimal128>>(arguments[0].column.get());
            if (column && DecimalUtils::hasWideMultiplier128(column->getScale()))
                return Impl::template execute<Additions, true>(
                    Name::name, arguments, result_type, input_rows_count, from_string_tag, settings, additions, source_null_map);
        }

        return Impl::template execute<Additions>(
            Name::name, arguments, result_type, input_rows_count, from_string_tag, settings, additions, source_null_map);
    }
};


/// Generic conversion of any type from String. Used for complex types: Array and Tuple or types with custom serialization.
template <bool throw_on_error>
struct ConvertImplGenericFromString
{
    static ColumnPtr execute(ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable * column_nullable, size_t input_rows_count, const FunctionConvertSettings & settings)
    {
        const IColumn & column_from = *arguments[0].column;
        const IDataType & data_type_to = *result_type;
        auto res = data_type_to.createColumn();
        auto serialization = data_type_to.getDefaultSerialization();
        std::optional<NullMapView> null_map;
        if (column_nullable)
            null_map = column_nullable->tryGetNullMapData();

        executeImpl(column_from, *res, *serialization, input_rows_count, null_map, result_type.get(), settings);
        return res;
    }

    static void executeImpl(
        const IColumn & column_from,
        IColumn & column_to,
        const ISerialization & serialization_from,
        size_t input_rows_count,
        std::optional<NullMapView> null_map,
        const IDataType * result_type,
        const FunctionConvertSettings & settings)
    {
        column_to.reserve(input_rows_count);

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            if (null_map && (*null_map)[i])
            {
                column_to.insertDefault();
                continue;
            }

            const auto val = column_from.getDataAt(i);
            ReadBufferFromMemory read_buffer(val);
            try
            {
                serialization_from.deserializeWholeText(column_to, read_buffer, settings.getFormatSettingsForParsing());
            }
            catch (const Exception &)
            {
                if constexpr (throw_on_error)
                    throw;
                /// Check if exception happened after we inserted the value
                /// (deserializeWholeText should not do it, but let's check anyway).
                if (column_to.size() > i)
                    column_to.popBack(column_to.size() - i);
                column_to.insertDefault();
            }

            /// Usually deserializeWholeText checks for eof after parsing, but let's check one more time just in case.
            if (!read_buffer.eof())
            {
                if constexpr (throw_on_error)
                {
                    if (result_type)
                        throwExceptionForIncompletelyParsedValue(read_buffer, *result_type);
                    else
                        throw Exception(
                            ErrorCodes::CANNOT_PARSE_TEXT, "Cannot parse string to column {}. Expected eof", column_to.getName());
                }
                else
                {
                    if (column_to.size() > i)
                        column_to.popBack(column_to.size() - i);
                    column_to.insertDefault();
                }
            }
        }
    }
};

struct ConvertImplFromDynamicToColumn
{
    /// Returns true when a NULL in Dynamic/Variant must cause an exception
    /// rather than being silently replaced with a default value.
    /// This only fires when cast_keep_nullable is on AND the result type
    /// is neither nullable-like nor wrappable in Nullable (e.g. Array).
    static bool shouldThrowOnNull(bool keep_nullable, const DataTypePtr & result_type)
    {
        return keep_nullable && !canContainNull(*result_type) && !result_type->canBeInsideNullable();
    }

    static ColumnPtr execute(
        const ColumnsWithTypeAndName & arguments,
        const DataTypePtr & result_type,
        size_t input_rows_count,
        const std::function<ColumnPtr(ColumnsWithTypeAndName &, const DataTypePtr &)> & nested_convert,
        bool throw_on_null = false);
};

struct ConvertImplFromVariantToColumn
{
    static ColumnPtr execute(
        const ColumnsWithTypeAndName & arguments,
        const DataTypePtr & result_type,
        size_t input_rows_count,
        const std::function<ColumnPtr(ColumnsWithTypeAndName &, const DataTypePtr &)> & nested_convert,
        bool throw_on_null = false);
};

/// Declared early because used below.
struct NameToDate
{
    static constexpr auto name = "toDate";
    static constexpr auto signature = "(Any, [const String]) -> Date";
    static constexpr bool authoritative = true;
};
struct NameToDate32
{
    static constexpr auto name = "toDate32";
    static constexpr auto signature = "(Any, [const String]) -> Date32";
    static constexpr bool authoritative = true;
};
struct NameToDateTime
{
    static constexpr auto name = "toDateTime";
    /// The second argument is either a timezone (String) or a scale (UInt); with a scale the result
    /// widens to DateTime64 unless the scale is 0 (see the dateTimeFromScale type function).
    /// Without an explicit timezone argument the timezone of the value is inherited, so
    /// `toDateTime(dt)` keeps the timezone of a `DateTime`/`DateTime64` argument.
    static constexpr auto signature =
        "(V : Any) -> DateTime(timezoneOf(V))"
        " OR (Any, const tz String) -> DateTime(tz)"
        " OR (V : Any, const scale NativeUInt) -> dateTimeFromScale(scale, timezoneOf(V))"
        " OR (Any, const scale NativeUInt, const tz String) -> dateTimeFromScale(scale, tz)";
    static constexpr bool authoritative = true;
};
struct NameToTime
{
    static constexpr auto name = "toTime";
    /// Like toDateTime, but Time/Time64 carry no timezone, so — unlike `toDateTime` — no
    /// timezone argument is accepted; a scale widens to Time64 unless it is 0 (see the
    /// timeFromScale type function).
    static constexpr auto signature =
        "(Any) -> Time"
        " OR (Any, const scale NativeUInt) -> timeFromScale(scale)";
    static constexpr bool authoritative = true;
};
struct NameToTime64
{
    static constexpr auto name = "toTime64";
    static constexpr auto signature = "(Any, const S NativeUInt) -> Time64(S)";
    static constexpr bool authoritative = true;
};
struct NameToDateTime32
{
    static constexpr auto name = "toDateTime32";
    static constexpr auto signature = "(V : Any) -> DateTime(timezoneOf(V)) OR (Any, const tz String) -> DateTime(tz)";
    static constexpr bool authoritative = true;
};
struct NameToDateTime64
{
    static constexpr auto name = "toDateTime64";
    static constexpr auto signature =
        "(V : Any, const S NativeUInt) -> DateTime64(S, timezoneOf(V))"
        " OR (Any, const S NativeUInt, const tz String) -> DateTime64(S, tz)";
    static constexpr bool authoritative = true;
};
struct NameToString
{
    static constexpr auto name = "toString";
    /// The optional timezone argument is accepted only when the value is a DateTime/DateTime64
    /// (it is ignored for the result type, which is always String).
    static constexpr auto signature = "(DateTime | DateTime64, [String]) -> String OR (Any) -> String";
    static constexpr bool authoritative = true;
};
struct NameToDecimal32
{
    static constexpr auto name = "toDecimal32";
    static constexpr auto signature = "(Any, const S NativeUInt) -> Decimal(9, S)";
    static constexpr bool authoritative = true;
};
struct NameToDecimal64
{
    static constexpr auto name = "toDecimal64";
    static constexpr auto signature = "(Any, const S NativeUInt) -> Decimal(18, S)";
    static constexpr bool authoritative = true;
};
struct NameToDecimal128
{
    static constexpr auto name = "toDecimal128";
    static constexpr auto signature = "(Any, const S NativeUInt) -> Decimal(38, S)";
    static constexpr bool authoritative = true;
};
struct NameToDecimal256
{
    static constexpr auto name = "toDecimal256";
    static constexpr auto signature = "(Any, const S NativeUInt) -> Decimal(76, S)";
    static constexpr bool authoritative = true;
};
struct NameToDecimal512
{
    static constexpr auto name = "toDecimal512";
    static constexpr auto signature = "(Any, const S NativeUInt) -> Decimal(153, S)";
    static constexpr bool authoritative = true;
};


#define DEFINE_NAME_TO_INTERVAL(INTERVAL_KIND) \
    struct NameToInterval ## INTERVAL_KIND \
    { \
        static constexpr auto name = "toInterval" #INTERVAL_KIND; \
        static constexpr auto kind = IntervalKind::Kind::INTERVAL_KIND; \
        /* Like the other conversion functions, `toInterval*` converts from any type — from a \
           number, from a `String` (`INTERVAL '1' DAY`), from another interval kind, from a \
           `Dynamic`, … — and lets the conversion itself reject what it cannot handle. The only \
           type refused up front is `Decimal`, mirroring the legacy `getReturnTypeImpl`. */ \
        static constexpr auto signature = "(Not(Decimal)) -> Interval" #INTERVAL_KIND; \
        static constexpr bool authoritative = true; \
    };

DEFINE_NAME_TO_INTERVAL(Nanosecond)
DEFINE_NAME_TO_INTERVAL(Microsecond)
DEFINE_NAME_TO_INTERVAL(Millisecond)
DEFINE_NAME_TO_INTERVAL(Second)
DEFINE_NAME_TO_INTERVAL(Minute)
DEFINE_NAME_TO_INTERVAL(Hour)
DEFINE_NAME_TO_INTERVAL(Day)
DEFINE_NAME_TO_INTERVAL(Week)
DEFINE_NAME_TO_INTERVAL(Month)
DEFINE_NAME_TO_INTERVAL(Quarter)
DEFINE_NAME_TO_INTERVAL(Year)

#undef DEFINE_NAME_TO_INTERVAL

struct NameParseDateTimeBestEffort;
struct NameParseDateTimeBestEffortOrZero;
struct NameParseDateTimeBestEffortOrNull;

template <typename Name, typename ToDataType>
constexpr bool mightBeDateTime()
{
    if constexpr (std::is_same_v<ToDataType, DataTypeDateTime64>)
        return true;
    else if constexpr (
        std::is_same_v<Name, NameToDateTime> || std::is_same_v<Name, NameParseDateTimeBestEffort>
        || std::is_same_v<Name, NameParseDateTimeBestEffortOrZero> || std::is_same_v<Name, NameParseDateTimeBestEffortOrNull>)
        return true;

    return false;
}

template <typename Name, typename ToDataType>
constexpr bool mightBeTime()
{
    if constexpr (std::is_same_v<ToDataType, DataTypeTime64>)
        return true;
    else if constexpr (
        std::is_same_v<Name, NameToTime> || std::is_same_v<Name, NameParseDateTimeBestEffort>
        || std::is_same_v<Name, NameParseDateTimeBestEffortOrZero> || std::is_same_v<Name, NameParseDateTimeBestEffortOrNull>)
        return true;

    return false;
}

template<typename Name, typename ToDataType>
inline bool isDateTime64(const ColumnsWithTypeAndName & arguments)
{
    if constexpr (std::is_same_v<ToDataType, DataTypeDateTime64>)
        return true;
    else if constexpr (std::is_same_v<Name, NameToDateTime> || std::is_same_v<Name, NameParseDateTimeBestEffort>
        || std::is_same_v<Name, NameParseDateTimeBestEffortOrZero> || std::is_same_v<Name, NameParseDateTimeBestEffortOrNull>)
    {
        return (arguments.size() == 2 && isUInt(arguments[1].type)) || arguments.size() == 3;
    }

    return false;
}

template <typename Name, typename ToDataType>
inline bool isTime64(const ColumnsWithTypeAndName & arguments)
{
    if constexpr (std::is_same_v<ToDataType, DataTypeTime64>)
        return true;
    else if constexpr (std::is_same_v<Name, NameToTime>)
    {
        return (arguments.size() == 2 && isUInt(arguments[1].type)) || arguments.size() == 3;
    }

    return false;
}

#if USE_EMBEDDED_COMPILER
bool convertIsCompilableImpl(const DataTypes & types, const DataTypePtr & result_type);
llvm::Value * convertCompileImpl(llvm::IRBuilderBase & builder, const ValuesWithType & arguments, const DataTypePtr & result_type);
#endif

/// Whether rendering a value of this type as text maps distinct values onto the same string:
///
/// - a date-time in a time zone with a UTC offset transition: in a fall-back hour two distinct
///   instants have the same local wall-clock representation;
/// - a floating-point number, also as a `QBit` element, because every `NaN` payload is rendered as the
///   same `nan`, while hash tables compare floating-point keys bitwise and keep distinct payloads apart;
/// - a `Date32`, because day numbers out of the type range are saturated to `0000-01-01` and
///   `9999-12-31` when formatted (see `ToStringMonotonicity`);
/// - a `Time` or `Time64`, saturated to `-999:59:59`..`999:59:59` when formatted;
/// - a `DateTime64`, saturated to `0000-01-01`..`9999-12-31` when formatted;
/// - a type-erased type such as `Variant`, `Dynamic` or `Object`, whose alternatives render into a
///   common text space: `toString(1::Variant(Int64, String))` equals `toString('1'::Variant(Int64, String))`;
/// - a `Bool`, also as the storage type of `SimpleAggregateFunction(f, Bool)`: it can hold bytes other than
///   0 and 1, and every non-zero byte is rendered as `true`.
///
/// An unknown type is assumed to collapse, so that an undecidable case is never claimed to be injective.
inline bool renderingCollapsesDistinctValues(const DataTypePtr & type)
{
    if (!type)
        return true;

    bool collapses = false;
    auto check = [&](const IDataType & nested)
    {
        if (const auto * date_time = typeid_cast<const DataTypeDateTime *>(&nested))
            collapses = collapses || !date_time->getTimeZone().hasFixedOffset();
        else if (isFloat(nested) || isDate32(nested) || isDateTime64(nested) || isTime(nested) || isTime64(nested)
                 || isVariant(nested) || isDynamic(nested) || isObject(nested))
            collapses = true;
        else if (const auto * qbit = typeid_cast<const DataTypeQBit *>(&nested))
            collapses = collapses || isFloat(qbit->getElementType());
        else if (typeid_cast<const SerializationBool *>(nested.getCustomSerialization()))
            collapses = true;
    };

    forEachInTypeTree(*type, check);
    return collapses;
}

template <typename ToDataType, typename Name, typename MonotonicityImpl>
class FunctionConvert : public IFunction
{
public:
    using Monotonic = MonotonicityImpl;

    static constexpr auto name = Name::name;
    static constexpr bool to_datetime64 = std::is_same_v<ToDataType, DataTypeDateTime64>;
    static constexpr bool to_time64 = std::is_same_v<ToDataType, DataTypeTime64>;
    static constexpr bool to_decimal = IsDataTypeDecimal<ToDataType> && !(to_datetime64 || to_time64);

    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionConvert>(context, default_date_time_overflow_behavior);
    }

    static FunctionPtr createFromSettings(const FunctionConvertSettings & settings)
    {
        return std::make_shared<FunctionConvert>(settings);
    }

    /// For `CAST`, which removes the `Nullable` of the argument itself: converts the nested column of a `Nullable` source.
    [[nodiscard]] ColumnPtr executeNestedOfNullable(
        const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count, const UInt8 * source_null_map) const
    {
        return executeInternal(arguments, result_type, input_rows_count, /*to_nullable=*/ false, source_null_map);
    }

    FunctionConvert(ContextPtr context, FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior)
        : settings(context, date_time_overflow_behavior)
    {
    }

    explicit FunctionConvert(const FunctionConvertSettings & settings_)
        : settings(settings_)
    {
    }

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] const FunctionConvertSettings & getSettings() const { return settings; }

    void updateHash(SipHash & hash) const override { settings.updateHash(hash); }

    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool isInjective(const ColumnsWithTypeAndName & sample_columns) const override
    {
        if constexpr (std::is_same_v<Name, NameToString>)
        {
            /// Only the single-argument form is claimed. A caller that passes no arguments gets no
            /// claim, because the answer depends on them, and the multi-argument forms are rendered
            /// in the time zone given by the second argument - `toString(dt, 'Europe/Amsterdam')`
            /// folds even for a fixed-offset `dt`, and `toString(x, NULL)` maps every row to `NULL`.
            if (sample_columns.size() != 1)
                return false;

            return !renderingCollapsesDistinctValues(sample_columns.front().type);
        }
        else
            return false;
    }
    [[nodiscard]] bool isIdempotent(const ColumnsWithTypeAndName & sample_columns) const override
    {
        /// The second call converts a type to itself. The forms with a time zone are not claimed.
        if constexpr (to_decimal || to_datetime64)
            return sample_columns.size() == 2 && isInteger(removeLowCardinalityAndNullable(sample_columns[1].type));
        else if constexpr (
            (IsDataTypeNumber<ToDataType> && !std::is_same_v<Name, NameToUnixTimestamp>) || std::is_same_v<ToDataType, DataTypeDate>
            || std::is_same_v<ToDataType, DataTypeDate32> || std::is_same_v<ToDataType, DataTypeDateTime>
            || std::is_same_v<ToDataType, DataTypeUUID> || std::is_same_v<ToDataType, DataTypeIPv4>
            || std::is_same_v<ToDataType, DataTypeIPv6> || std::is_same_v<ToDataType, DataTypeString>)
            return sample_columns.size() == 1;
        else
            return false;
    }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & arguments) const override
    {
        return !(IsDataTypeDateOrDateTime<ToDataType> && isNumber(*arguments[0].type));
    }

    /// Documentation-only — `FunctionConvert::getReturnTypeImpl(ColumnsWithTypeAndName)`
    /// is overridden below, so the DSL is bypassed at type-check time. The string is
    /// surfaced via `system.functions`. Opt-in is per-`Name`: an Impl exposes a
    /// `signature` constant describing the simple non-Nullable shape; the override
    /// continues to handle Nullable propagation and the (optional) trailing
    /// scale/timezone arguments.
    [[nodiscard]] String getSignatureString() const override
    {
        if constexpr (requires { Name::signature; })
            return Name::signature;
        else
            return {};
    }

    /// Return the pointee rather than the `DataTypePtr` parameter itself: handing back a
    /// `const &` to a by-reference parameter trips `bugprone-return-const-ref-from-parameter`.
    static const IDataType & extractType(const DataTypePtr & type) { return *type; }
    static const IDataType & extractType(const ColumnWithTypeAndName & argument) { return *argument.type; }

    /// `toTime` is the one conversion whose declarative signature is wider than the legacy
    /// contract. Its second arm `(Any, const scale NativeUInt)` puts *every* two-argument call in
    /// range, so a timezone-like call such as `toTime(x, 'UTC')` would be reported as a type
    /// mismatch (`ILLEGAL_TYPE_OF_ARGUMENT`). Historically the second argument was admitted only
    /// as the `Time64` scale -- `Time` carries no timezone -- and anything else was a wrong number
    /// of arguments. Preserve that error code, which users match on.
    template <typename Arguments>
    void checkLegacyToTimeArity(const Arguments & arguments) const
    {
        if constexpr (std::is_same_v<Name, NameToTime>)
        {
            if (arguments.size() == 2 && !isUInt(extractType(arguments[1])))
                throw Exception(
                    ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                    "An incorrect number of arguments was specified for function '{}'. Expected 1 argument, got 2 arguments",
                    getName());
        }
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        /// Every conversion `Name` is authoritative: the per-`Name` declarative signature owns the
        /// (non-Nullable) result type, and signaturePropagatesNullability() re-wraps Nullable /
        /// only-NULL arguments. The one rule the signature cannot express is conversion-specific:
        /// under `cast_keep_nullable` a Variant or Dynamic argument keeps the result Nullable (they
        /// can contain NULL). Apply just that, then defer to the declarative path.
        checkLegacyToTimeArity(arguments);

        if (settings.cast_keep_nullable)
        {
            for (const auto & arg : arguments)
            {
                if (isDynamic(*arg.type) || isVariant(*arg.type))
                    return makeNullable(IFunction::getReturnTypeImpl(arguments));
            }
        }
        return IFunction::getReturnTypeImpl(arguments);
    }

    /// The types-only entry point must agree with the column-aware one above, so it applies the
    /// same `cast_keep_nullable` rule before deferring to the declarative path.
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        checkLegacyToTimeArity(arguments);

        if (settings.cast_keep_nullable)
        {
            for (const auto & type : arguments)
            {
                if (isDynamic(*type) || isVariant(*type))
                    return makeNullable(IFunction::getReturnTypeImpl(arguments));
            }
        }
        return IFunction::getReturnTypeImpl(arguments);
    }

    /// See IFunction::signaturePropagatesNullability. The conversion functions do not use
    /// useDefaultImplementationForNulls, so the declarative path must propagate Nullable itself
    /// for the authoritative `Name`s.
    [[nodiscard]] bool signaturePropagatesNullability() const override
    {
        return requires { Name::authoritative; };
    }


    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    /// A NULL input converts to NULL only when the target is Nullable.
    [[nodiscard]] bool isNullPropagating(const DataTypePtr & result_type) const override { return isNullableOrLowCardinalityNullable(result_type); }
    /// For a Nullable result, the nested columns of the arguments are converted, so `toDate(toNullable(d))` is
    /// `toNullable(toDate(d))`. Except:
    /// - from a string, where a value that does not parse becomes NULL: `toInt64(toNullable('abc'))` is NULL, but `toInt64('abc')` throws;
    /// - in `toString`, which does not convert the nested columns: it handles Nullable arguments in its own code.
    [[nodiscard]] bool isResultIndependentOfNullability(const DataTypes & arguments, const DataTypePtr & result_type) const override
    {
        return !std::is_same_v<ToDataType, DataTypeString> && isNullableOrLowCardinalityNullable(result_type)
            && !arguments.empty() && !isStringOrFixedString(removeLowCardinalityAndNullable(arguments[0]));
    }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override
    {
        if constexpr (std::is_same_v<ToDataType, DataTypeString>)
            return {};
        /// Note: If ToDataType is DateTime, return type may be either DateTime or DateTime64, determined at runtime.
        ///       Then why is ToDataType == DataTypeDateTime64 allowed, instead of always using DateTime? I don't know.
        else if constexpr (std::is_same_v<ToDataType, DataTypeDateTime64> || std::is_same_v<ToDataType, DataTypeDateTime>)
            return {1, 2};
        return {1};
    }
    [[nodiscard]] bool canBeExecutedOnDefaultArguments() const override { return false; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & weird_result_type, size_t input_rows_count) const override
    {
        /// FunctionCast does something complicated and sometimes ends up calling FunctionConvert::executeImpl
        /// with `result_type` argument that doesn't come from a corresponding getReturnTypeImpl call.
        /// In particular, with non-nullable result_type when arguments are nullable; it then expects
        /// executeImpl to return a ColumnNullable anyway.
        /// Maybe it's a bug, or maybe there's some logic behind it that I couldn't comprehend.
        /// For now, here's a workaround.
        DataTypePtr result_type = weird_result_type;
        auto null_presence = getNullPresense(arguments);
        /// When cast_keep_nullable is enabled, treat Dynamic and Variant
        /// as Nullable because they can contain nulls.
        bool has_dynamic_or_variant = false;
        if (settings.cast_keep_nullable)
        {
            for (const auto & arg : arguments)
            {
                if (isDynamic(*arg.type) || isVariant(*arg.type))
                {
                    null_presence.has_nullable = true;
                    has_dynamic_or_variant = true;
                    break;
                }
            }
        }
        if (null_presence.has_nullable && !isNullableOrLowCardinalityNullable(result_type))
            result_type = make_intrusive<DataTypeNullable>(std::move(result_type));

        try
        {
            /// Do something like IExecutableFunction::defaultImplementationForNulls.
            /// We can't just enable default implementation for nulls because we need to know
            /// whether the result is nullable (`to_nullable`).
            /// For DataTypeString we normally skip this branch (toString handles nullable
            /// arguments itself, e.g. nullable timezone), but for Dynamic/Variant we must
            /// enter it to extract their null map.
            if (result_type->isNullable() && (!std::is_same_v<ToDataType, DataTypeString> || has_dynamic_or_variant))
            {
                if (result_type->onlyNull())
                    return result_type->createColumnConstWithDefaultValue(input_rows_count);

                ColumnPtr result_null_map;
                for (const auto & arg : arguments)
                {
                    if (arg.type->isNullable())
                    {
                        if (isColumnConst(*arg.column))
                        {
                            if (arg.column->onlyNull())
                                return result_type->createColumnConstWithDefaultValue(input_rows_count);

                            continue;
                        }
                        const auto & arg_nullable = assert_cast<const ColumnNullable &>(*arg.column);
                        if (!arg_nullable.hasNullMap())
                            continue;
                        if (result_null_map)
                        {
                            MutableColumnPtr mut = IColumn::mutate(std::move(result_null_map));
                            auto & result_null_map_data = assert_cast<ColumnUInt8 &>(*mut).getData();
                            NullMapView null_map = *arg_nullable.tryGetNullMapData();
                            for (size_t i = 0; i < input_rows_count; ++i)
                                result_null_map_data[i] |= null_map[i];
                            result_null_map = std::move(mut);
                        }
                        else
                        {
                            result_null_map = arg_nullable.tryGetNullMapColumnPtr();
                        }
                    }
                    else if (isDynamic(*arg.type))
                    {
                        if (isColumnConst(*arg.column))
                        {
                            if (arg.column->onlyNull())
                                return result_type->createColumnConstWithDefaultValue(input_rows_count);

                            continue;
                        }
                        const auto & column_dynamic = assert_cast<const ColumnDynamic &>(*arg.column);
                        auto dynamic_null_map = column_dynamic.getVariantColumn().createNullMap();
                        if (result_null_map)
                        {
                            MutableColumnPtr mut = IColumn::mutate(std::move(result_null_map));
                            auto & result_null_map_data = assert_cast<ColumnUInt8 &>(*mut).getData();
                            const auto & null_map_data = assert_cast<const ColumnUInt8 &>(*dynamic_null_map).getData();
                            for (size_t i = 0; i < input_rows_count; ++i)
                                result_null_map_data[i] |= null_map_data[i];
                            result_null_map = std::move(mut);
                        }
                        else
                        {
                            result_null_map = std::move(dynamic_null_map);
                        }
                    }
                    else if (isVariant(*arg.type))
                    {
                        if (isColumnConst(*arg.column))
                        {
                            if (arg.column->onlyNull())
                                return result_type->createColumnConstWithDefaultValue(input_rows_count);

                            continue;
                        }
                        const auto & column_variant = assert_cast<const ColumnVariant &>(*arg.column);
                        auto variant_null_map = column_variant.createNullMap();
                        if (result_null_map)
                        {
                            MutableColumnPtr mut = IColumn::mutate(std::move(result_null_map));
                            auto & result_null_map_data = assert_cast<ColumnUInt8 &>(*mut).getData();
                            const auto & null_map_data = assert_cast<const ColumnUInt8 &>(*variant_null_map).getData();
                            for (size_t i = 0; i < input_rows_count; ++i)
                                result_null_map_data[i] |= null_map_data[i];
                            result_null_map = std::move(mut);
                        }
                        else
                        {
                            result_null_map = std::move(variant_null_map);
                        }
                    }
                }

                ColumnsWithTypeAndName temporary_columns = createBlockWithNestedColumns(arguments);
                auto temporary_result_type = removeNullable(result_type);

                /// The string behind a NULL row is arbitrary, and parsing it to DateTime64 or Time64 may throw.
                WhichDataType which_result(temporary_result_type);
                if (result_null_map && (which_result.isDateTime64() || which_result.isTime64())
                    && isStringOrFixedString(removeNullable(arguments[0].type)))
                {
                    const auto & null_map_data = assert_cast<const ColumnUInt8 &>(*result_null_map).getData();
                    size_t rows_without_nulls = input_rows_count - countBytesInFilter(null_map_data.data(), 0, input_rows_count);
                    if (rows_without_nulls == 0)
                        return result_type->createColumnConstWithDefaultValue(input_rows_count)->convertToFullColumnIfConst();

                    if (rows_without_nulls < input_rows_count)
                    {
                        IColumn::Filter filter_mask(input_rows_count);
                        for (size_t i = 0; i < input_rows_count; ++i)
                            filter_mask[i] = !null_map_data[i];
                        for (auto & column : temporary_columns)
                            column.column = column.column->filter(filter_mask, rows_without_nulls);

                        auto res = IColumn::mutate(executeInternal(temporary_columns, temporary_result_type, rows_without_nulls, /*to_nullable=*/ true));
                        res->expand(filter_mask, /*inverted=*/ false);
                        return wrapInNullable(std::move(res), std::move(result_null_map));
                    }
                }

                /// The value of a NULL row is converted too, and it must not throw.
                const UInt8 * source_null_map = nullptr;
                if (result_null_map && !isColumnConst(*temporary_columns[0].column)
                    && conversionCanRejectValue(*temporary_columns[0].type, *temporary_result_type, settings.date_time_overflow_behavior))
                    source_null_map = assert_cast<const ColumnUInt8 &>(*result_null_map).getData().data();

                ColumnPtr res = executeInternal(temporary_columns, temporary_result_type, input_rows_count, /*to_nullable=*/ true, source_null_map);
                return wrapInNullable(res, std::move(result_null_map));
            }
            else
            {
                return executeInternal(arguments, result_type, input_rows_count, result_type->isNullable());
            }
        }
        catch (Exception & e)
        {
            /// More convenient error message.
            if (e.code() == ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF)
            {
                e.addMessage("Cannot parse "
                    + result_type->getName() + " from "
                    + arguments[0].type->getName()
                    + ", because value is too short");
            }
            else if (e.code() == ErrorCodes::CANNOT_PARSE_NUMBER
                || e.code() == ErrorCodes::CANNOT_READ_ARRAY_FROM_TEXT
                || e.code() == ErrorCodes::CANNOT_PARSE_INPUT_ASSERTION_FAILED
                || e.code() == ErrorCodes::CANNOT_PARSE_QUOTED_STRING
                || e.code() == ErrorCodes::CANNOT_PARSE_ESCAPE_SEQUENCE
                || e.code() == ErrorCodes::CANNOT_PARSE_DATE
                || e.code() == ErrorCodes::CANNOT_PARSE_DATETIME
                || e.code() == ErrorCodes::CANNOT_PARSE_UUID
                || e.code() == ErrorCodes::CANNOT_PARSE_IPV4
                || e.code() == ErrorCodes::CANNOT_PARSE_IPV6)
            {
                e.addMessage("Cannot parse "
                    + result_type->getName() + " from "
                    + arguments[0].type->getName());
            }

            throw;
        }
    }

#if USE_EMBEDDED_COMPILER
    [[nodiscard]] bool isCompilableImpl(const DataTypes & types, const DataTypePtr & result_type) const override
    {
        return convertIsCompilableImpl(types, result_type);
    }

    llvm::Value * compileImpl(llvm::IRBuilderBase & builder, const ValuesWithType & arguments, const DataTypePtr & result_type) const override
    {
        return convertCompileImpl(builder, arguments, result_type);
    }
#endif

    [[nodiscard]] bool hasInformationAboutMonotonicity() const override
    {
        return Monotonic::has();
    }

    [[nodiscard]] Monotonicity getMonotonicityForRange(const IDataType & type, const Field & left, const Field & right) const override
    {
        return Monotonic::get(type, left, right);
    }

    [[nodiscard]] bool hasInformationAboutPreimage() const override
    {
        return std::is_same_v<ToDataType, DataTypeDate>;
    }

    [[nodiscard]] FieldIntervalPtr getPreimage(const IDataType & type, const Field & point) const override
    {
        if constexpr (std::is_same_v<ToDataType, DataTypeDate>)
            return Monotonic::getPreimage(type, point);

        return IFunction::getPreimage(type, point);
    }

private:
    const FunctionConvertSettings settings;

    [[nodiscard]] ColumnPtr executeInternal(
        const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count, bool to_nullable,
        const UInt8 * source_null_map = nullptr) const
    {
        if (arguments.empty())
            throw Exception(ErrorCodes::TOO_FEW_ARGUMENTS_FOR_FUNCTION, "Function {} expects at least 1 argument", getName());

        if (result_type->onlyNull())
            return result_type->createColumnConstWithDefaultValue(input_rows_count);

        const DataTypePtr from_type = removeNullable(arguments[0].type);
        ColumnPtr result_column;

        if (isDynamic(from_type))
        {
            auto nested_convert = [this](ColumnsWithTypeAndName & args, const DataTypePtr & to_type) -> ColumnPtr
            {
                /// Types without values are not converted, so they cannot fail the conversion.
                if (args[0].column->empty())
                    return nullptr;
                return executeInternal(args, to_type, args[0].column->size(), /*to_nullable=*/ false);
            };

            return ConvertImplFromDynamicToColumn::execute(
                arguments, result_type, input_rows_count, nested_convert,
                ConvertImplFromDynamicToColumn::shouldThrowOnNull(settings.cast_keep_nullable, result_type));
        }

        if (isVariant(from_type))
        {
            auto nested_convert = [this](ColumnsWithTypeAndName & args, const DataTypePtr & to_type) -> ColumnPtr
            {
                return executeInternal(args, to_type, args[0].column->size(), /*to_nullable=*/ false);
            };

            return ConvertImplFromVariantToColumn::execute(
                arguments, result_type, input_rows_count, nested_convert,
                ConvertImplFromDynamicToColumn::shouldThrowOnNull(settings.cast_keep_nullable, result_type));
        }

        auto call = [&](const auto & types, BehaviourOnErrorFromString from_string_tag) -> bool
        {
            using Types = std::decay_t<decltype(types)>;
            using LeftDataType = typename Types::LeftType;
            using RightDataType = typename Types::RightType;

            if constexpr (IsDataTypeDecimal<RightDataType>)
            {
                if constexpr (std::is_same_v<RightDataType, DataTypeDateTime64> || std::is_same_v<RightDataType, DataTypeTime64>)
                {
                    /// Account for optional timezone argument.
                    if (arguments.size() != 2 && arguments.size() != 3)
                        throw Exception(ErrorCodes::TOO_FEW_ARGUMENTS_FOR_FUNCTION, "Function {} expects 2 or 3 arguments for DataTypeDateTime64.", getName());
                }
                else if (arguments.size() != 2)
                {
                    throw Exception(ErrorCodes::TOO_FEW_ARGUMENTS_FOR_FUNCTION, "Function {} expects 2 arguments for Decimal.", getName());
                }

                const ColumnWithTypeAndName & scale_column = arguments[1];
                UInt32 scale = extractToDecimalScale(scale_column);

                switch (settings.date_time_overflow_behavior)
                {
                    case FormatSettings::DateTimeOverflowBehavior::Throw:
                        result_column = ConvertImpl<LeftDataType, RightDataType, Name, FormatSettings::DateTimeOverflowBehavior::Throw>::execute(arguments, result_type, input_rows_count, from_string_tag, settings, scale, source_null_map);
                        break;
                    case FormatSettings::DateTimeOverflowBehavior::Ignore:
                        result_column = ConvertImpl<LeftDataType, RightDataType, Name, FormatSettings::DateTimeOverflowBehavior::Ignore>::execute(arguments, result_type, input_rows_count, from_string_tag, settings, scale, source_null_map);
                        break;
                    case FormatSettings::DateTimeOverflowBehavior::Saturate:
                        result_column = ConvertImpl<LeftDataType, RightDataType, Name, FormatSettings::DateTimeOverflowBehavior::Saturate>::execute(arguments, result_type, input_rows_count, from_string_tag, settings, scale, source_null_map);
                        break;
                }
            }
            else if constexpr (IsDataTypeDateOrDateTimeOrTime<RightDataType> && std::is_same_v<LeftDataType, DataTypeDateTime64>)
            {
                const auto * dt64 = assert_cast<const DataTypeDateTime64 *>(arguments[0].type.get());
                switch (settings.date_time_overflow_behavior)
                {
                    case FormatSettings::DateTimeOverflowBehavior::Throw:
                        result_column = ConvertImpl<LeftDataType, RightDataType, Name, FormatSettings::DateTimeOverflowBehavior::Throw>::execute(arguments, result_type, input_rows_count, from_string_tag, settings, dt64->getScale(), source_null_map);
                        break;
                    case FormatSettings::DateTimeOverflowBehavior::Ignore:
                        result_column = ConvertImpl<LeftDataType, RightDataType, Name, FormatSettings::DateTimeOverflowBehavior::Ignore>::execute(arguments, result_type, input_rows_count, from_string_tag, settings, dt64->getScale(), source_null_map);
                        break;
                    case FormatSettings::DateTimeOverflowBehavior::Saturate:
                        result_column = ConvertImpl<LeftDataType, RightDataType, Name, FormatSettings::DateTimeOverflowBehavior::Saturate>::execute(arguments, result_type, input_rows_count, from_string_tag, settings, dt64->getScale(), source_null_map);
                        break;
                }
            }
            /// `Enum8`/`Enum16` are stored as `Int8`/`Int16` and take the same transforms in `ConvertImpl`,
            /// so they must honour `date_time_overflow_behavior` the same way.
            else if constexpr ((IsDataTypeNumber<LeftDataType>
                                || std::is_same_v<LeftDataType, DataTypeEnum8>
                                || std::is_same_v<LeftDataType, DataTypeEnum16>
                                || IsDataTypeDateOrDateTimeOrTime<LeftDataType>)&&IsDataTypeDateOrDateTimeOrTime<RightDataType>)
            {
#define GENERATE_OVERFLOW_MODE_CASE(OVERFLOW_MODE) \
    case FormatSettings::DateTimeOverflowBehavior::OVERFLOW_MODE: \
        result_column = ConvertImpl<LeftDataType, RightDataType, Name, FormatSettings::DateTimeOverflowBehavior::OVERFLOW_MODE>::template execute<void *>( \
            arguments, result_type, input_rows_count, from_string_tag, settings, nullptr, source_null_map); \
        break;
                switch (settings.date_time_overflow_behavior)
                {
                    GENERATE_OVERFLOW_MODE_CASE(Throw)
                    GENERATE_OVERFLOW_MODE_CASE(Ignore)
                    GENERATE_OVERFLOW_MODE_CASE(Saturate)
                }

#undef GENERATE_OVERFLOW_MODE_CASE
            }
            else if constexpr (IsDataTypeDecimalOrNumber<LeftDataType> && IsDataTypeDecimalOrNumber<RightDataType>)
            {
                using LeftT = typename LeftDataType::FieldType;
                using RightT = typename RightDataType::FieldType;

                static constexpr bool bad_left =
                    is_decimal<LeftT> || is_floating_point<LeftT> || is_big_int_v<LeftT> || is_signed_v<LeftT>;
                static constexpr bool bad_right =
                    is_decimal<RightT> || is_floating_point<RightT> || is_big_int_v<RightT> || is_signed_v<RightT>;

                /// Disallow int vs UUID conversion (but support int vs UInt128 conversion)
                if constexpr ((bad_left && std::is_same_v<RightDataType, DataTypeUUID>) ||
                              (bad_right && std::is_same_v<LeftDataType, DataTypeUUID>))
                {
                    throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Wrong UUID conversion");
                }
                else if constexpr ((bad_left && std::is_same_v<RightDataType, DataTypeUUID2>) ||
                              (bad_right && std::is_same_v<LeftDataType, DataTypeUUID2>))
                {
                    throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Wrong UUID2 conversion");
                }
                else
                {
                    result_column = ConvertImpl<LeftDataType, RightDataType, Name>::template execute<void *>(
                        arguments, result_type, input_rows_count, from_string_tag, settings, nullptr, source_null_map);
                }
            }
            else
                result_column = ConvertImpl<LeftDataType, RightDataType, Name>::template execute<void *>(
                    arguments, result_type, input_rows_count, from_string_tag, settings, nullptr, source_null_map);

            return true;
        };

        if constexpr (mightBeDateTime<Name, ToDataType>())
        {
            if (isDateTime64<Name, ToDataType>(arguments))
            {
                /// For toDateTime('xxxx-xx-xx xx:xx:xx.00', 2[, 'timezone']) we need to it convert to DateTime64
                const ColumnWithTypeAndName & scale_column = arguments[1];
                UInt32 scale = extractToDecimalScale(scale_column);

                if (to_datetime64 || scale != 0) /// When scale = 0, the data type is DateTime otherwise the data type is DateTime64
                {
                    if (!callOnIndexAndDataType<DataTypeDateTime64>(
                            from_type->getTypeId(), call, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag))
                        throw Exception(
                            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Illegal type {} of argument of function {}",
                            arguments[0].type->getName(),
                            getName());

                    return result_column;
                }
            }
        }

        if  constexpr (mightBeTime<Name, ToDataType>())
        {
            if (isTime64<Name, ToDataType>(arguments))
            {
                const ColumnWithTypeAndName & scale_column = arguments[1];
                UInt32 scale = extractToDecimalScale(scale_column);

                if (to_time64 || scale != 0) /// When scale = 0, the data type is Time otherwise the data type is Time64
                {
                    if (!callOnIndexAndDataType<DataTypeTime64>(
                            from_type->getTypeId(), call, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag))
                        throw Exception(
                            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Illegal type {} of argument of function {}",
                            arguments[0].type->getName(),
                            getName());

                    return result_column;
                }
            }
        }

        if constexpr (std::is_same_v<ToDataType, DataTypeString>)
        {
            if (from_type->getCustomSerialization())
                return ConvertImplGenericToString<ColumnString>::execute(arguments, result_type, input_rows_count, settings.format_settings);
        }

        bool done = false;
        if constexpr (is_any_of<ToDataType, DataTypeString, DataTypeFixedString>)
        {
            done = callOnIndexAndDataType<ToDataType>(from_type->getTypeId(), call, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag);
        }
        else
        {
            bool cast_ipv4_ipv6_default_on_conversion_error = false;
            if constexpr (is_any_of<ToDataType, DataTypeIPv4, DataTypeIPv6>)
            {
                cast_ipv4_ipv6_default_on_conversion_error = settings.cast_ipv4_ipv6_default_on_conversion_error;
                if (cast_ipv4_ipv6_default_on_conversion_error)
                    done = callOnIndexAndDataType<ToDataType>(from_type->getTypeId(), call, BehaviourOnErrorFromString::ConvertReturnZeroOnErrorTag);
            }

            if (!cast_ipv4_ipv6_default_on_conversion_error)
            {
                /// We should use ConvertFromStringExceptionMode::Null mode when converting from String (or FixedString)
                /// to Nullable type, to avoid 'value is too short' error on attempt to parse empty string from NULL values.
                if (to_nullable && WhichDataType(from_type).isStringOrFixedString())
                    done = callOnIndexAndDataType<ToDataType>(from_type->getTypeId(), call, BehaviourOnErrorFromString::ConvertReturnNullOnErrorTag);
                else
                    done = callOnIndexAndDataType<ToDataType>(from_type->getTypeId(), call, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag);
            }

            if constexpr (std::is_same_v<ToDataType, DataTypeInterval>)
                if (WhichDataType(from_type).isInterval())
                    done = callOnIndexAndDataType<ToDataType>(from_type->getTypeId(), call, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag);
        }

        if (!done)
        {
            /// Generic conversion of any type to String.
            if (std::is_same_v<ToDataType, DataTypeString>)
            {
                return ConvertImplGenericToString<ColumnString>::execute(arguments, result_type, input_rows_count, settings.format_settings);
            }
            else
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of argument of function {}",
                    arguments[0].type->getName(), getName());
        }

        return result_column;
    }
};


/** Function toTOrZero (where T is number of date or datetime type):
  *  try to convert from String to type T through parsing,
  *  if cannot parse, return default value instead of throwing exception.
  * Function toTOrNull will return Nullable type with NULL when cannot parse.
  * Functions toDateOrNull, toDateTimeOrNull and toDateTime64OrNull also accept native integer
  *  arguments (interpreted the same way as by toDate, toDateTime and toDateTime64) and return
  *  NULL only for values that are out of range of the result type.
  * NOTE Also need to implement tryToUnixTimestamp with timezone.
  */
template <typename ToDataType, typename Name,
    ConvertFromStringExceptionMode exception_mode,
    ConvertFromStringParsingMode parsing_mode = ConvertFromStringParsingMode::Basic>
class FunctionConvertFromString final : public IFunction
{
public:
    static constexpr auto name = Name::name;
    static constexpr bool to_datetime64 = std::is_same_v<ToDataType, DataTypeDateTime64>;
    static constexpr bool to_time64 = std::is_same_v<ToDataType, DataTypeTime64>;
    static constexpr bool to_decimal = IsDataTypeDecimal<ToDataType> && !(to_datetime64 || to_time64);
    static constexpr bool support_integer_input = exception_mode == ConvertFromStringExceptionMode::Null
        && parsing_mode == ConvertFromStringParsingMode::Basic
        && (std::is_same_v<ToDataType, DataTypeDate> || std::is_same_v<ToDataType, DataTypeDateTime> || to_datetime64);

    static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionConvertFromString>(context); }

    static FunctionPtr createFromSettings(const FunctionConvertSettings & settings) { return std::make_shared<FunctionConvertFromString>(settings); }

    explicit FunctionConvertFromString(ContextPtr context) : settings(context, default_date_time_overflow_behavior) {}

    explicit FunctionConvertFromString(const FunctionConvertSettings & settings_) : settings(settings_) {}

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    void updateHash(SipHash & hash) const override { settings.updateHash(hash); }

    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool canBeExecutedOnDefaultArguments() const override { return false; }

    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }

    /// Documentation-only — same opt-in mechanism as `FunctionConvert`:
    /// the `Name` may expose a `signature` constant. The override below
    /// retains authoritative control over Nullable / scale / timezone
    /// argument handling; the string is surfaced via `system.functions`.
    [[nodiscard]] String getSignatureString() const override
    {
        if constexpr (requires { Name::signature; })
            return Name::signature;
        else
            return {};
    }

    static bool isStringOrFixedStringOrNativeInteger(const IDataType & type)
    {
        return isStringOrFixedString(type) || isNativeInteger(type);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        /// The toX*OrZero / toX*OrNull / parse*BestEffort* names are authoritative: their declarative
        /// signature drives the result type (the framework propagates a Nullable argument around it;
        /// `OrNull` bakes the Nullable into the signature). This template is ALSO instantiated with
        /// `FunctionCastName` by the CAST implementation for the String -> Nullable(T) conversion —
        /// that name carries no signature, so keep the legacy computation for it.
        if constexpr (requires { Name::authoritative; })
            return IFunction::getReturnTypeImpl(arguments);

        DataTypePtr res;

        if (isDateTime64<Name, ToDataType>(arguments) || isTime64<Name, ToDataType>(arguments))
        {
            const auto required = support_integer_input
                ? FunctionArgumentDescriptors{
                    {"value", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isStringOrFixedStringOrNativeInteger), nullptr, "String, FixedString or integer"}}
                : FunctionArgumentDescriptors{
                    {"string", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isStringOrFixedString), nullptr, "String or FixedString"}};
            const auto precision_opt = FunctionArgumentDescriptors{
                {"precision", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isUInt8), &isConstArgumentColumn, "const UInt8"}
            };
            const auto precision_with_timezone_opt = FunctionArgumentDescriptors{
                {"precision", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isUInt8), &isConstArgumentColumn, "const UInt8"},
                {"timezone", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isStringOrFixedString), &isConstArgumentColumn, "const String or FixedString"}
            };

            if (isTime64<Name, ToDataType>(arguments))
                validateFunctionArguments(*this, arguments, required, precision_opt);
            else
                validateFunctionArguments(*this, arguments, required, precision_with_timezone_opt);

            UInt64 scale = (to_datetime64 || to_time64) ? DataTypeDateTime64::default_scale : 0;
            if (arguments.size() > 1)
                scale = extractToDecimalScale(arguments[1]);

            const auto timezone = extractTimeZoneNameFromFunctionArguments(arguments, 2, 0, false);

            if (isTime64<Name, ToDataType>(arguments))
            {
                if (to_time64 || scale != 0)
                    res = make_intrusive<DataTypeTime64>(static_cast<UInt32>(scale));
                else
                    res = make_intrusive<DataTypeTime>();
            }
            else if (to_datetime64 || scale != 0)
                res = make_intrusive<DataTypeDateTime64>(static_cast<UInt32>(scale), timezone);
            else
                res = make_intrusive<DataTypeDateTime>(timezone);
        }
        else
        {
            if ((arguments.size() != 1 && arguments.size() != 2) || (to_decimal && arguments.size() != 2))
                throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                    "Number of arguments for function {} doesn't match: passed {}, should be 1 or 2. "
                    "Second argument only make sense for DateTime (time zone, optional) and Decimal (scale).",
                    getName(), arguments.size());

            bool is_first_argument_valid = isStringOrFixedString(arguments[0].type);
            if constexpr (support_integer_input)
                is_first_argument_valid = is_first_argument_valid || isNativeInteger(arguments[0].type);

            if (!is_first_argument_valid)
            {
                if (this->getName().contains("OrZero") || this->getName().contains("OrNull"))
                    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of first argument of function {}. "
                            "Conversion functions with postfix 'OrZero' or 'OrNull' should take String{} argument",
                            arguments[0].type->getName(), getName(), support_integer_input ? " or integer" : "");
                else
                    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of first argument of function {}",
                            arguments[0].type->getName(), getName());
            }

            if (arguments.size() == 2)
            {
                if constexpr (std::is_same_v<ToDataType, DataTypeDateTime>)
                {
                    if (!isString(arguments[1].type))
                        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of 2nd argument of function {}",
                            arguments[1].type->getName(), getName());
                }
                else if constexpr (to_decimal)
                {
                    if (!isInteger(arguments[1].type))
                        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of 2nd argument of function {}",
                            arguments[1].type->getName(), getName());
                    if (!arguments[1].column)
                        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Second argument for function {} must be constant", getName());
                }
                else
                {
                    throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                        "Number of arguments for function {} doesn't match: passed {}, should be 1. "
                        "Second argument makes sense only for DateTime and Decimal.",
                        getName(), arguments.size());
                }
            }

            if constexpr (std::is_same_v<ToDataType, DataTypeDateTime>)
                res = make_intrusive<DataTypeDateTime>(extractTimeZoneNameFromFunctionArguments(arguments, 1, 0, false));
            else if constexpr (std::is_same_v<ToDataType, DataTypeDateTime64>)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected behavior for function {}: DataTypeDateTime64 is not expected here.", getName());
            else if constexpr (to_decimal)
            {
                UInt64 scale = extractToDecimalScale(arguments[1]);
                res = createDecimalMaxPrecision<typename ToDataType::FieldType>(scale);
                if (!res)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected behavior for function {}: createDecimalMaxPrecision didn't return any value.", getName());
            }
            else
                res = make_intrusive<ToDataType>();
        }

        if constexpr (exception_mode == ConvertFromStringExceptionMode::Null)
            res = make_intrusive<DataTypeNullable>(res);

        return res;
    }

    template <typename FromDataType, typename ConvertToDataType, ConvertFromStringParsingMode mode = parsing_mode>
    [[nodiscard]] ColumnPtr parse(
        const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count, UInt32 scale) const
    {
        /// Same as in ConvertImpl: toDateTimeOrNull and similar functions parse according to cast_string_to_date_time_mode, like toDateTime.
        if constexpr (mode == ConvertFromStringParsingMode::Basic && has_best_effort_parsing_modes<ConvertToDataType>)
        {
            switch (settings.cast_string_to_date_time_mode)
            {
                case FormatSettings::DateTimeInputFormat::Basic:
                    break;
                case FormatSettings::DateTimeInputFormat::BestEffort:
                    return parse<FromDataType, ConvertToDataType, ConvertFromStringParsingMode::BestEffort>(arguments, result_type, input_rows_count, scale);
                case FormatSettings::DateTimeInputFormat::BestEffortUS:
                    return parse<FromDataType, ConvertToDataType, ConvertFromStringParsingMode::BestEffortUS>(arguments, result_type, input_rows_count, scale);
            }
        }

        using Convert = ConvertThroughParsing<FromDataType, ConvertToDataType, exception_mode, mode>;

        /// Only the decimal types (`DateTime64` and `Time64` are among them) take the scale. Without it, the other types
        /// share the code with the conversions of `CAST` and of the functions that throw an exception, which do not pass it.
        if constexpr (IsDataTypeDecimal<ConvertToDataType>)
            return Convert::execute(Name::name, arguments, result_type, input_rows_count, settings, scale);
        else
            return Convert::execute(Name::name, arguments, result_type, input_rows_count, settings);
    }

    template <typename ConvertToDataType>
    [[nodiscard]] ColumnPtr executeInternal(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count, UInt32 scale) const
    {
        const IDataType * from_type = arguments[0].type.get();

        if (checkAndGetDataType<DataTypeString>(from_type))
            return parse<DataTypeString, ConvertToDataType>(arguments, result_type, input_rows_count, scale);
        else if (checkAndGetDataType<DataTypeFixedString>(from_type))
            return parse<DataTypeFixedString, ConvertToDataType>(arguments, result_type, input_rows_count, scale);

        if constexpr (support_integer_input)
        {
            if (isNativeInteger(*from_type))
                return executeIntegerInput<ConvertToDataType>(arguments, result_type, input_rows_count, scale);
        }

        return nullptr;
    }

    /** Conversion of a native integer argument for toDateOrNull, toDateTimeOrNull and toDateTime64OrNull.
      * The value is interpreted the same way as by toDate, toDateTime and toDateTime64,
      * but values out of range of the result type produce NULL instead of saturation or an exception.
      */
    template <typename ConvertToDataType>
    [[nodiscard]] ColumnPtr executeIntegerInput(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count, UInt32 scale) const
    {
        auto convert = [&]<typename FromDataType>(const FromDataType *) -> ColumnPtr
        {
            if constexpr (std::is_same_v<ConvertToDataType, DataTypeDateTime64>)
            {
                /// ConvertImpl saturates out of range values for DateTime64 even with the accurate
                /// conversion additions, so the conversion is implemented separately here.
                return convertIntegerToDateTime64OrNull<FromDataType>(arguments, input_rows_count, scale);
            }
            else
            {
                /// The same conversion as accurateCastOrNull: NULL for values out of range of the result type.
                ColumnPtr res = ConvertImpl<FromDataType, ConvertToDataType, Name>::execute(
                    arguments, removeNullable(result_type), input_rows_count,
                    BehaviourOnErrorFromString::ConvertDefaultBehaviorTag, settings,
                    DateTimeAccurateOrNullConvertStrategyAdditions{});

                /// Conversions that cannot fail (e.g. UInt8 to Date) take a generic code path
                /// that returns a non-Nullable column.
                if (!checkAndGetColumn<ColumnNullable>(res.get()))
                    res = ColumnNullable::create(res, ColumnUInt8::create(res->size(), false));

                return res;
            }
        };

        const IDataType * from_type = arguments[0].type.get();

        if (const auto * type_uint8 = checkAndGetDataType<DataTypeUInt8>(from_type))
            return convert(type_uint8);
        if (const auto * type_uint16 = checkAndGetDataType<DataTypeUInt16>(from_type))
            return convert(type_uint16);
        if (const auto * type_uint32 = checkAndGetDataType<DataTypeUInt32>(from_type))
            return convert(type_uint32);
        if (const auto * type_uint64 = checkAndGetDataType<DataTypeUInt64>(from_type))
            return convert(type_uint64);
        if (const auto * type_int8 = checkAndGetDataType<DataTypeInt8>(from_type))
            return convert(type_int8);
        if (const auto * type_int16 = checkAndGetDataType<DataTypeInt16>(from_type))
            return convert(type_int16);
        if (const auto * type_int32 = checkAndGetDataType<DataTypeInt32>(from_type))
            return convert(type_int32);
        if (const auto * type_int64 = checkAndGetDataType<DataTypeInt64>(from_type))
            return convert(type_int64);

        return nullptr;
    }

    /// Conversion of a native integer (Unix timestamp in whole seconds) to Nullable(DateTime64):
    /// NULL for values out of the [MIN_DATETIME64_TIMESTAMP, MAX_DATETIME64_TIMESTAMP] range of DateTime64.
    template <typename FromDataType>
    [[nodiscard]] ColumnPtr convertIntegerToDateTime64OrNull(const ColumnsWithTypeAndName & arguments, size_t input_rows_count, UInt32 scale) const
    {
        using FromFieldType = typename FromDataType::FieldType;

        const auto * col_from = checkAndGetColumn<typename FromDataType::ColumnType>(arguments[0].column.get());
        if (!col_from)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}",
                arguments[0].column->getName(), getName());

        const auto & vec_from = col_from->getData();

        auto col_to = DataTypeDateTime64::ColumnType::create(input_rows_count, scale);
        auto & vec_to = col_to->getData();

        auto col_null_map_to = ColumnUInt8::create(input_rows_count, false);
        auto & vec_null_map_to = col_null_map_to->getData();

        const auto scale_multiplier = DecimalUtils::scaleMultiplier<DateTime64::NativeType>(scale);

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            /// UInt8, UInt16 and UInt32 always fit into the DateTime64 range.
            bool is_out_of_range = false;
            if constexpr (std::is_same_v<FromFieldType, UInt64>)
                is_out_of_range = vec_from[i] > static_cast<UInt64>(MAX_DATETIME64_TIMESTAMP);
            else if constexpr (is_signed_v<FromFieldType>)
                is_out_of_range = vec_from[i] < MIN_DATETIME64_TIMESTAMP || vec_from[i] > MAX_DATETIME64_TIMESTAMP;

            DateTime64::NativeType scaled_value = 0;
            /// The scaled value can overflow DateTime64::NativeType for large scales.
            if (is_out_of_range
                || common::mulOverflow(static_cast<DateTime64::NativeType>(vec_from[i]), scale_multiplier, scaled_value))
            {
                vec_to[i] = DateTime64(0);
                vec_null_map_to[i] = true;
            }
            else
            {
                vec_to[i] = DateTime64(scaled_value);
            }
        }

        return ColumnNullable::create(std::move(col_to), std::move(col_null_map_to));
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        ColumnPtr result_column;

        if constexpr (to_decimal)
        {
            result_column = executeInternal<ToDataType>(arguments, result_type, input_rows_count,
                assert_cast<const ToDataType &>(*removeNullable(result_type)).getScale());
        }
        else if constexpr (mightBeDateTime<Name, ToDataType>())
        {
            if (isDateTime64<Name, ToDataType>(arguments))
            {
                UInt64 scale = to_datetime64 ? DataTypeDateTime64::default_scale : 0;
                if (arguments.size() > 1)
                    scale = extractToDecimalScale(arguments[1]);

                if (!to_datetime64 && scale == 0)
                {
                    result_column = executeInternal<DataTypeDateTime>(arguments, result_type, input_rows_count, 0);
                }
                else
                {
                    result_column
                        = executeInternal<DataTypeDateTime64>(arguments, result_type, input_rows_count, static_cast<UInt32>(scale));
                }
            }
            else
            {
                result_column = executeInternal<ToDataType>(arguments, result_type, input_rows_count, 0);
            }
        }
        else if constexpr (mightBeTime<Name, ToDataType>())
        {
            if (isTime64<Name, ToDataType>(arguments))
            {
                UInt64 scale = to_time64 ? DataTypeTime64::default_scale : 0;
                if (arguments.size() > 1)
                    scale = extractToDecimalScale(arguments[1]);

                if (!to_time64 && scale == 0)
                {
                    result_column = executeInternal<DataTypeTime>(arguments, result_type, input_rows_count, 0);
                }
                else
                {
                    result_column
                        = executeInternal<DataTypeTime64>(arguments, result_type, input_rows_count, static_cast<UInt32>(scale));
                }
            }
            else
            {
                result_column = executeInternal<ToDataType>(arguments, result_type, input_rows_count, 0);
            }
        }
        else
        {
            result_column = executeInternal<ToDataType>(arguments, result_type, input_rows_count, 0);
        }

        if (!result_column)
        {
            if constexpr (support_integer_input)
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of argument of function {}. "
                    "Only String, FixedString or native integer arguments are accepted for try-conversion function. For other arguments, "
                    "use function without 'orZero' or 'orNull'.", arguments[0].type->getName(), getName());
            else
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of argument of function {}. "
                    "Only String or FixedString argument is accepted for try-conversion function. For other arguments, "
                    "use function without 'orZero' or 'orNull'.", arguments[0].type->getName(), getName());
        }

        return result_column;
    }

private:
    const FunctionConvertSettings settings;
};


/// Monotonicity.

struct PositiveMonotonicity
{
    static bool has() { return true; }
    static IFunction::Monotonicity get(const IDataType & type, const Field & left, const Field & right)
    {
        /// Interval values are stored as Int64. If the source type is wider than Int64
        /// (e.g., UInt128, Int128, UInt256, Int256) or unsigned and wider than Int64's
        /// positive range, the conversion can overflow, breaking monotonicity.
        if (!type.isValueRepresentedByNumber())
            return {};

        size_t size_of_from = type.getSizeOfValueInMemory();

        /// Types wider than 8 bytes (Int128, UInt128, Int256, UInt256) can overflow Int64.
        if (size_of_from > sizeof(Int64))
            return {};

        /// UInt64 can overflow Int64 for values > INT64_MAX.
        if (size_of_from == sizeof(Int64) && type.isValueRepresentedByUnsignedInteger())
        {
            if (left.isNull() || right.isNull())
                return {};

            /// Only monotonic if both values fit in Int64 (i.e., are non-negative when cast to Int64).
            Int64 left_val = static_cast<Int64>(left.safeGet<UInt64>());
            Int64 right_val = static_cast<Int64>(right.safeGet<UInt64>());
            if (left_val < 0 || right_val < 0)
                return {};
        }

        return { .is_monotonic = true };
    }
};

struct UnknownMonotonicity
{
    static bool has() { return false; }
    static IFunction::Monotonicity get(const IDataType &, const Field &, const Field &)
    {
        return { };
    }
};

template <typename T>
struct ToNumberMonotonicity
{
    static bool has() { return true; }

    static UInt64 divideByRangeOfType(UInt64 x)
    {
        if constexpr (sizeof(T) < sizeof(UInt64))
            return x >> (sizeof(T) * 8);
        else
            return 0;
    }

    static IFunction::Monotonicity get(const IDataType & type, const Field & left, const Field & right)
    {
        const auto * low_cardinality = typeid_cast<const DataTypeLowCardinality *>(&type);
        const IDataType * inner_type = low_cardinality ? low_cardinality->getDictionaryType().get() : &type;
        if (const auto * nullable = typeid_cast<const DataTypeNullable *>(inner_type))
            inner_type = nullable->getNestedType().get();

        if (!inner_type->isValueRepresentedByNumber())
            return {};

        /// If type is same, the conversion is always monotonic.
        /// (Enum has separate case, because it is different data type)
        if (checkAndGetDataType<DataTypeNumber<T>>(inner_type) ||
            checkAndGetDataType<DataTypeEnum<T>>(inner_type))
            return { .is_monotonic = true, .is_always_monotonic = true, .is_strict = true };

        /// Float cases.

        WhichDataType which_inner_type(*inner_type);

        /// When converting to Float, the conversion is always monotonic.
        if constexpr (is_floating_point<T>)
        {
            if (std::is_same_v<T, BFloat16> && (which_inner_type.isInt8() || which_inner_type.isUInt8()))
                return {.is_monotonic = true, .is_always_monotonic = true, .is_strict = true};

            if (std::is_same_v<T, Float32> && (which_inner_type.isBFloat16() || which_inner_type.isInt8() || which_inner_type.isInt16()
                || which_inner_type.isUInt8() || which_inner_type.isUInt16()))
                return {.is_monotonic = true, .is_always_monotonic = true, .is_strict = true};

            if (std::is_same_v<T, Float64> && (which_inner_type.isBFloat16() || which_inner_type.isFloat32()
                || which_inner_type.isInt8() || which_inner_type.isInt16() || which_inner_type.isInt32()
                || which_inner_type.isUInt8() || which_inner_type.isUInt16() || which_inner_type.isUInt32()))
                return {.is_monotonic = true, .is_always_monotonic = true, .is_strict = true};

            return { .is_monotonic = true, .is_always_monotonic = true };
        }

        /// If converting from Float, for monotonicity, arguments must fit in range of result type.
        if (which_inner_type.isFloat())
        {
            if (left.isNull() || right.isNull())
                return {};

            Float64 left_float = left.safeGet<Float64>();
            Float64 right_float = right.safeGet<Float64>();

            if (accurate::greaterOrEqualsOp(left_float, std::numeric_limits<T>::min())
                && accurate::lessOrEqualsOp(left_float, std::numeric_limits<T>::max())
                && accurate::greaterOrEqualsOp(right_float, std::numeric_limits<T>::min())
                && accurate::lessOrEqualsOp(right_float, std::numeric_limits<T>::max()))
                return { .is_monotonic = true };

            return {};
        }

        /// From DateTime64: it is represented by an Int64 number of ticks, 10^scale ticks per second.
        /// The conversion to an integer (e.g. `toUnixTimestamp`) takes the whole number of seconds,
        /// truncating the fractional part toward zero, and throws a `DECIMAL_OVERFLOW` exception when
        /// the result does not fit into the target type - it never wraps around (see `DecimalUtils::convertTo`).
        /// Truncation preserves order, so the conversion is monotonic everywhere it is defined.
        if (which_inner_type.isDateTime64())
        {
            /// With zero scale the conversion is an identity mapping of the seconds, so it is strict.
            const bool is_strict = assert_cast<const DataTypeDateTime64 &>(*inner_type).getScale() == 0;

            /// A signed target of at least 64 bits fits the whole number of seconds of any DateTime64
            /// (the ticks are Int64), so the conversion is total and monotonic on any range.
            if constexpr (is_integer<T> && sizeof(T) >= sizeof(Int64) && !is_unsigned_v<T>)
                return { .is_monotonic = true, .is_always_monotonic = true, .is_strict = is_strict };

            /// Other targets cover only a part of the DateTime64 domain, and the conversion throws
            /// an exception for the rest. Claiming monotonicity for a concrete range would make index
            /// analysis execute the conversion over whole columns of index values, which may contain
            /// out-of-range values next to the checked range (see `applyFunction` in `KeyCondition.cpp`),
            /// and the batched conversion would throw. Claiming `is_always_monotonic` would additionally
            /// let `KeyCondition` promise an exactly continuous key range that the per-range analysis
            /// cannot confirm (see `matchesExactContinuousRange`). So only claim monotonicity on defined
            /// values, which lets `KeyCondition` push a comparison of a raw `DateTime64` column with a
            /// constant through the sorting key expression (e.g. `ORDER BY toUnixTimestamp(ts)` with
            /// `WHERE ts >= c`): stored keys cannot correspond to out-of-range values, because computing
            /// the sorting key at insert time would have thrown, and an unrepresentable constant is
            /// rejected gracefully by the guards in `applyFunctionChainToColumn`.
            return { .is_strict = is_strict, .is_always_monotonic_where_defined = true };
        }

        /// Integer cases.

        /// Only support types represented by native integers.
        /// It can be extended to big integers and decimals later.
        /// By the way, NULLs are representing unbounded ranges.
        /// For null Field, check if the type is valid.
        /// See : https://github.com/ClickHouse/ClickHouse/issues/80742
        auto is_valid_uint64_or_int64_or_null = [&](const Field & f)
        {
            /// allow NULL only when inner type is a nativeInteger/enum/date/date32/datetime
            if (f.isNull())
                return which_inner_type.isNativeInteger() || which_inner_type.isEnum() || which_inner_type.isDateOrDate32()
                    || which_inner_type.isDateTime();

            /// otherwise must be one of the two 64-bit types
            auto t = f.getType();
            return t == Field::Types::UInt64
                || t == Field::Types::Int64;
        };

        if (!is_valid_uint64_or_int64_or_null(left)
            || !is_valid_uint64_or_int64_or_null(right))
            return {};

        const bool from_is_unsigned = inner_type->isValueRepresentedByUnsignedInteger();
        const bool to_is_unsigned = is_unsigned_v<T>;

        const size_t size_of_from = inner_type->getSizeOfValueInMemory();
        const size_t size_of_to = sizeof(T);

        const bool left_in_first_half = left.isNull()
            ? from_is_unsigned
            : (left.safeGet<Int64>() >= 0);

        const bool right_in_first_half = right.isNull()
            ? !from_is_unsigned
            : (right.safeGet<Int64>() >= 0);

        /// Size of type is the same.
        if (size_of_from == size_of_to)
        {
            if (from_is_unsigned == to_is_unsigned)
                return { .is_monotonic = true, .is_always_monotonic = true, .is_strict = true };

            /// When converting between signed and unsigned of the same size,
            /// monotonicity holds only when both endpoints are in the same "half"
            /// of the type's range (i.e., the conversion does not wrap around).
            /// For unsigned->signed: values in [0, 2^(N-1)-1] map monotonically,
            /// and values in [2^(N-1), 2^N-1] also map monotonically (to negative),
            /// but crossing the boundary breaks monotonicity.
            if (from_is_unsigned && !to_is_unsigned)
            {
                if (left.isNull() || right.isNull())
                    return {};

                /// Check if both values, when reinterpreted as signed T, have the same sign.
                const bool is_monotonic = (T(left.safeGet<UInt64>()) >= 0) == (T(right.safeGet<UInt64>()) >= 0);
                return { .is_monotonic = is_monotonic };
            }

            /// signed -> unsigned of the same size
            /// `left_in_first_half` already handles NULL bounds via a heuristic.
            if (left_in_first_half == right_in_first_half)
                return { .is_monotonic = true };

            return {};
        }

        /// Size of type is expanded.
        if (size_of_from < size_of_to)
        {
            if (from_is_unsigned == to_is_unsigned)
                return { .is_monotonic = true, .is_always_monotonic = true, .is_strict = true };

            if (!to_is_unsigned)
                return { .is_monotonic = true, .is_always_monotonic = true, .is_strict = true };

            /// signed -> unsigned. If arguments from the same half, then function is monotonic.
            if (left_in_first_half == right_in_first_half)
                return { .is_monotonic = true };

            return {};
        }

        /// Size of type is shrunk.
        if (size_of_from > size_of_to)
        {
            /// Function cannot be monotonic on unbounded ranges.
            if (left.isNull() || right.isNull())
                return {};

            /// Function cannot be monotonic when left and right are not on the same ranges.
            if (divideByRangeOfType(left.safeGet<UInt64>()) != divideByRangeOfType(right.safeGet<UInt64>()))
                return {};

            if (to_is_unsigned)
                return { .is_monotonic = true };
            else
            {
                // If To is signed, it's possible that the signedness is different after conversion. So we check it explicitly.
                const bool is_monotonic = (T(left.safeGet<UInt64>()) >= 0) == (T(right.safeGet<UInt64>()) >= 0);

                return { .is_monotonic = is_monotonic };
            }
        }

        UNREACHABLE();
    }
};

/** At the default `date_time_overflow_behavior = 'ignore'` a `Date`, `Date32` or `DateTime64` argument
  * is narrowed to the result type by a plain cast, so a value the result type cannot represent wraps
  * around. A wrapping conversion is not monotonic, and index analysis must not be told otherwise:
  * it would prune granules that do contain matching rows, and count granules that do not.
  *
  * Returns whether the whole range converts without wrapping, given the closed window of whole
  * seconds since the epoch the result type can represent. An unbounded or unrecognized bound cannot
  * be proven to fit.
  *
  * The conversions go through the time zone: `toDate` takes the local calendar day of a `DateTime64`
  * instant, and `toDateTime` takes the instant of local midnight of a `Date` or `Date32` day, so the
  * instant that wraps differs between time zones (`2106-02-07` still fits `DateTime` in `UTC` but not
  * in `America/Hermosillo`; a late `2149-06-06` instant is already `2149-06-07` in `Pacific/Kiritimati`
  * and does not fit `Date`). The time zone is not known here, but every offset is smaller than a day
  * in magnitude, so the window is shrunk by a whole day on each side: that is enough for any time zone
  * and only costs pruning for a range that touches the very edges of the result type. The comparisons
  * are strict on top of that, which covers the truncation of a decimal bound below.
  *
  * A range that may wrap is reported as not monotonic: the stored values of a key expression such as
  * `toDate(ts)` went through the same wrapping conversion, so they are not ordered like the argument.
  * Other argument types cannot wrap here and are always accepted: `DateTime` is narrower than every
  * result type by design, and a numeric argument goes through a saturating conversion instead.
  */
inline bool dateTimeConversionRangeCannotWrap(
    const IDataType & type, const Field & left, const Field & right, Int128 min_seconds, Int128 max_seconds)
{
    WhichDataType which(type);
    const bool counts_days = which.isDateOrDate32();
    if (!counts_days && !which.isDateTime64())
        return true;

    /// A range that starts at `+inf` or ends at `-inf` holds no finite value (for a `Nullable` key it is
    /// a run of `NULL`s, which are stored last and stand for `+inf`), so there is nothing to wrap.
    if (left.isPositiveInfinity() || right.isNegativeInfinity())
        return true;

    auto to_seconds = [&](const Field & bound) -> std::optional<Int128>
    {
        switch (bound.getType())
        {
            case Field::Types::UInt64:
            case Field::Types::Int64:
            case Field::Types::Float64:
            case Field::Types::Decimal32:
            case Field::Types::Decimal64:
            case Field::Types::Decimal128:
            case Field::Types::Decimal256:
                break;
            default:
                /// Includes `Null`, which stands for an unbounded side of the range.
                return {};
        }

        /// The visitor divides a decimal by its scale, so a `DateTime64` bound arrives as whole
        /// seconds; a `Date` or `Date32` bound is a day number.
        const Int128 value = applyVisitor(FieldVisitorConvertToNumber<Int128>(), bound);
        return counts_days ? value * DATE_SECONDS_PER_DAY : value;
    };

    const auto left_seconds = to_seconds(left);
    const auto right_seconds = to_seconds(right);
    if (!left_seconds || !right_seconds)
        return false;

    /// A time zone offset is smaller than a day in magnitude, see above.
    constexpr Int128 time_zone_slack = DATE_SECONDS_PER_DAY;
    return *left_seconds > min_seconds + time_zone_slack && *right_seconds < max_seconds - time_zone_slack;
}

/** `toUnixTimestamp` rides on `ToNumberMonotonicity` for most of its arguments, but its `Date` and `Date32`
  * arms are not a cast of the day number: they multiply the day number by the number of seconds in a day and
  * wrap the product around the result type (see `convertToUnixTimestampFromDate`). The conversion is therefore
  * monotonic only over the days whose product fits, and a range reaching beyond them is reordered.
  */
template <typename T>
struct ToUnixTimestampMonotonicity
{
    static bool has() { return true; }

    static IFunction::Monotonicity get(const IDataType & type, const Field & left, const Field & right)
    {
        const IDataType * inner_type = &type;
        if (const auto * low_cardinality = typeid_cast<const DataTypeLowCardinality *>(inner_type))
            inner_type = low_cardinality->getDictionaryType().get();
        if (const auto * nullable = typeid_cast<const DataTypeNullable *>(inner_type))
            inner_type = nullable->getNestedType().get();

        if (!WhichDataType(*inner_type).isDateOrDate32())
            return ToNumberMonotonicity<T>::get(type, left, right);

        /// An unbounded side of the range reaches the days where the product wraps around.
        if (left.isNull() || right.isNull())
            return {};

        auto day_number_of = [](const Field & field) -> std::optional<Int64>
        {
            if (field.getType() == Field::Types::UInt64)
                return static_cast<Int64>(field.safeGet<UInt64>());
            if (field.getType() == Field::Types::Int64)
                return field.safeGet<Int64>();
            return {};
        };

        const auto left_day = day_number_of(left);
        const auto right_day = day_number_of(right);
        if (!left_day || !right_day)
            return {};

        /// A negative day number wraps to the top of the result type, and so does a day whose product
        /// exceeds it. In between the multiplication is an order-preserving bijection.
        static constexpr Int64 max_day_number = static_cast<Int64>(std::numeric_limits<T>::max()) / DATE_SECONDS_PER_DAY;

        if (*left_day < 0 || *right_day > max_day_number)
            return {};

        return { .is_monotonic = true, .is_strict = true };
    }
};

template <typename T>
struct ToDateMonotonicity
{
    static bool has() { return true; }

    static FieldIntervalPtr getPreimage(const IDataType & type, const Field & point)
    {
        /// The helper only accepts `DateTime`: with `date_time_overflow_behavior=ignore` a
        /// `DateTime64` or `Date32` source can wrap and have several disjoint preimages.
        return getPreimageForDateRounding(type, point, DateRoundingInterval::Day);
    }

    static IFunction::Monotonicity get(const IDataType & type_with_wrappers, const Field & left, const Field & right)
    {
        const IDataType * type_without_wrappers = &type_with_wrappers;
        if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(type_without_wrappers))
            type_without_wrappers = low_cardinality_type->getDictionaryType().get();
        if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(type_without_wrappers))
            type_without_wrappers = nullable_type->getNestedType().get();
        const IDataType & type = *type_without_wrappers;
        auto which = WhichDataType(type);
        /// Converting Time/Time64 to Date drops at zero. Negative values are converted through
        /// a signed day number and wrap when represented as Date, so this conversion is not
        /// monotonic with the default date_time_overflow_behavior = 'ignore'.
        if (std::is_same_v<T, DataTypeDate> && which.isTimeOrTime64())
            return {};

        if (which.isDateOrDate32() || which.isTime() || which.isTime64() || which.isDateTime() || which.isDateTime64() || which.isInt8() || which.isInt16() || which.isUInt8()
            || which.isUInt16())
        {
            if (std::is_same_v<T, DataTypeDate> && (which.isDate() || which.isInt8() || which.isUInt8() || which.isUInt16()))
                return {.is_monotonic = true, .is_always_monotonic = true, .is_strict = true};

            if (std::is_same_v<T, DataTypeDate32> && (which.isDateOrDate32() || which.isInt8() || which.isInt16() || which.isUInt8()
                || which.isUInt16()))
                return {.is_monotonic = true, .is_always_monotonic = true, .is_strict = true};

            /// `Date` holds day numbers up to `DATE_LUT_MAX_DAY_NUM`; a `Date32` or `DateTime64`
            /// argument outside that window wraps. `Date32` is wide enough for every argument type
            /// reaching this point, so only the `Date` result needs the check.
            if constexpr (std::is_same_v<T, DataTypeDate>)
            {
                if (!dateTimeConversionRangeCannotWrap(
                        type, left, right, 0, (Int128(DATE_LUT_MAX_DAY_NUM) + 1) * DATE_SECONDS_PER_DAY - 1))
                    return {};
            }

            return {.is_monotonic = true, .is_always_monotonic = true};
        }
        constexpr UInt64 max_day_num = std::is_same_v<T, DataTypeDate32> ? DATE_LUT_MAX_EXTEND_DAY_NUM : DATE_LUT_MAX_DAY_NUM;

        if (((left.getType() == Field::Types::UInt64 || left.isNull()) && (right.getType() == Field::Types::UInt64 || right.isNull())
             && ((left.isNull() || left.safeGet<UInt64>() <= max_day_num) && (right.isNull() || right.safeGet<UInt64>() > max_day_num)))
            || ((left.getType() == Field::Types::Int64 || left.isNull()) && (right.getType() == Field::Types::Int64 || right.isNull())
                && ((left.isNull() || left.safeGet<Int64>() <= static_cast<Int64>(max_day_num)) && (right.isNull() || right.safeGet<Int64>() > static_cast<Int64>(max_day_num))))
            || (
                (left.getType() == Field::Types::Float64 || left.isNull())
                && (right.getType() == Field::Types::Float64 || right.isNull())
                && ((left.isNull() || left.safeGet<Float64>() <= static_cast<Float64>(max_day_num)) && (right.isNull() || right.safeGet<Float64>() > static_cast<Float64>(max_day_num))))
            || !isNativeNumber(type))
        {
            return {};
        }

        return {.is_monotonic = true, .is_always_monotonic = true};
    }
};

template <typename T>
struct ToDateTimeMonotonicity
{
    static bool has() { return true; }

    static IFunction::Monotonicity get(const IDataType & type_with_wrappers, const Field & left, const Field & right)
    {
        const IDataType * type_without_wrappers = &type_with_wrappers;
        if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(type_without_wrappers))
            type_without_wrappers = low_cardinality_type->getDictionaryType().get();
        if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(type_without_wrappers))
            type_without_wrappers = nullable_type->getNestedType().get();
        const IDataType & type = *type_without_wrappers;
        if (type.isValueRepresentedByNumber())
        {
            auto which = WhichDataType(type);

            /// Rescaling a day number to seconds wraps the `UInt32` result outside a bounded window, and
            /// this trait cannot read `date_time_overflow_behavior`, so the window must hold for the
            /// wrapping default. `Date32` also needs a floor: its raw day 0 is negative ahead of UTC.
            if constexpr (std::is_same_v<T, DataTypeDateTime>)
            {
                if (which.isDateOrDate32())
                {
                    const Int64 min_day_num = which.isDate32() ? 1 : 0;

                    /// An absent or non-integer bound is outside the window: the range may then hold any day.
                    auto is_within_window = [&](const Field & bound)
                    {
                        if (bound.getType() == Field::Types::UInt64)
                        {
                            const UInt64 day_num = bound.safeGet<UInt64>();
                            return day_num <= static_cast<UInt64>(MAX_DATETIME_DAY_NUM)
                                && static_cast<Int64>(day_num) >= min_day_num;
                        }
                        if (bound.getType() == Field::Types::Int64)
                        {
                            const Int64 day_num = bound.safeGet<Int64>();
                            return day_num >= min_day_num && day_num <= static_cast<Int64>(MAX_DATETIME_DAY_NUM);
                        }
                        return false;
                    };

                    if (!is_within_window(left) || !is_within_window(right))
                        return {};

                    /// Not strict: a timezone may skip a civil day, mapping two day numbers to one instant.
                    return {.is_monotonic = true};
                }
            }

            /// `DateTime` holds whole seconds up to the `UInt32` maximum; a `DateTime64` argument outside that
            /// window wraps. `DateTime64` is wide enough for every argument type reaching this point, so only
            /// the `DateTime` result needs the check.
            if constexpr (std::is_same_v<T, DataTypeDateTime>)
            {
                if (!dateTimeConversionRangeCannotWrap(
                        type, left, right, 0, Int128(std::numeric_limits<UInt32>::max())))
                    return {};
            }

            if (std::is_same_v<T, DataTypeDateTime> && (which.isDateTime() || which.isUInt8() || which.isUInt16()
                || which.isUInt32()))
                return {.is_monotonic = true, .is_always_monotonic = true, .is_strict = true};

            if (std::is_same_v<T, DataTypeDateTime64> && (which.isDateOrDate32OrDateTimeOrDateTime64() || which.isNativeInteger()))
                return {.is_monotonic = true, .is_always_monotonic = true, .is_strict = true};

            /// Converting to Time/Time64 is only monotonic from Time/Time64.
            /// Converting from other types (integers, DateTime, etc.) extracts the time-of-day
            /// component using toTime, which is not monotonic.
            if ((std::is_same_v<T, DataTypeTime> || std::is_same_v<T, DataTypeTime64>) && !which.isTimeOrTime64())
                return {};

            /// Converting Time/Time64 to DateTime reinterprets seconds-of-day as seconds since
            /// the epoch, and Time/Time64 values can be negative. With the default
            /// date_time_overflow_behavior = 'ignore', negative values wrap to the end of the
            /// DateTime range (e.g. -1 becomes 2106-02-07 06:28:15), so the conversion is not
            /// monotonic across zero.
            if (std::is_same_v<T, DataTypeDateTime> && which.isTimeOrTime64())
                return {};

            return {.is_monotonic = true, .is_always_monotonic = true};
        }
        else
            return {};
    }
};

struct ToStringMonotonicity
{
    static bool has() { return true; }

    static IFunction::Monotonicity get(const IDataType & type, const Field & left, const Field & right)
    {
        IFunction::Monotonicity positive{ .is_monotonic = true };
        IFunction::Monotonicity not_monotonic;

        const auto * type_ptr = &type;
        if (const auto * low_cardinality_type = checkAndGetDataType<DataTypeLowCardinality>(type_ptr))
            type_ptr = low_cardinality_type->getDictionaryType().get();

        if (const auto * nullable_type = checkAndGetDataType<DataTypeNullable>(type_ptr))
            type_ptr = nullable_type->getNestedType().get();

        /// Enum values are ordered by their numeric codes.
        /// Their string labels need not have the same order.
        if (WhichDataType(*type_ptr).isEnum())
            return not_monotonic;

        if (checkDataTypes<DataTypeFixedString>(type_ptr))
        {
            /// `toString(FixedString(N))` removes trailing zero bytes. For example, with `N = 4`,
            /// `['a', 'b', '\0', '\0']` becomes `'ab'`, and `['a', 'b', '\1', '\0']` becomes `'ab\1'`.
            /// This preserves lexicographic order on `FixedString(N)`, so the transformation is
            /// strictly monotonic on the whole type range.
            return {.is_monotonic = true, .is_always_monotonic = true, .is_strict = true};
        }

        /// `toString(String)` is the identity.
        if (checkDataTypes<DataTypeString>(type_ptr))
            return {.is_monotonic = true, .is_always_monotonic = true, .is_strict = true};

        /// `Date` is formatted as a zero-padded `YYYY-MM-DD` of a fixed width independently of the time zone,
        /// and the whole type range falls into the years 1970-2149, so the order is preserved exactly.
        if (checkDataTypes<DataTypeDate>(type_ptr))
            return {.is_monotonic = true, .is_always_monotonic = true, .is_strict = true};

        /// The same holds for `Date32`, except that day numbers out of the type range are saturated
        /// to `0000-01-01` and `9999-12-31` when formatted, which makes the transformation non-injective.
        if (checkDataTypes<DataTypeDate32>(type_ptr))
            return {.is_monotonic = true, .is_always_monotonic = true};

        /// `DateTime` is formatted in the time zone of the type, and local time decreases when the clocks are
        /// turned back, so the order is preserved only if the time zone never changes its offset.
        if (const auto * date_time_type = checkAndGetDataType<DataTypeDateTime>(type_ptr))
        {
            if (!date_time_type->getTimeZone().hasFixedOffset())
                return not_monotonic;
            return {.is_monotonic = true, .is_always_monotonic = true, .is_strict = true};
        }

        /// `Time` and `Time64` are formatted with a sign and a variable number of digits for hours,
        /// so, for example, `'99:00:00'` is greater than `'100:00:00'` as a string.
        if (checkDataTypes<DataTypeTime, DataTypeTime64>(type_ptr))
            return not_monotonic;

        if (left.isNull() || right.isNull())
            return {};

        /// `toString` is monotonous for non-negative numbers with the same number of symbols.
        if (left.getType() == Field::Types::UInt64
            && right.getType() == Field::Types::UInt64)
        {
            /// 0 stays apart from 1..9: a `Bool` renders 0 and 1 as configurable strings.
            const UInt64 left_value = left.safeGet<UInt64>();
            const UInt64 right_value = right.safeGet<UInt64>();
            return (left_value == 0 && right_value == 0)
                || (left_value > 0 && right_value > 0 && common::digits10(left_value) == common::digits10(right_value))
                ? positive : not_monotonic;
        }

        if (left.getType() == Field::Types::Int64
            && right.getType() == Field::Types::Int64)
        {
            const Int64 left_value = left.safeGet<Int64>();
            const Int64 right_value = right.safeGet<Int64>();
            return (left_value == 0 && right_value == 0)
                || (left_value > 0 && right_value > 0
                    && common::digits10(static_cast<UInt64>(left_value)) == common::digits10(static_cast<UInt64>(right_value)))
                ? positive : not_monotonic;
        }

        return not_monotonic;
    }
};


/// `authoritative` opts the `Name` into the declarative-signature path in `FunctionConvert`
/// (see its getReturnTypeImpl / signaturePropagatesNullability). These conversions have a fixed
/// single-argument shape `(Any) -> T`; Nullable/LowCardinality propagation and the Variant/Dynamic
/// under-cast_keep_nullable rule are handled around the signature, not by it.
struct NameToUInt8 { static constexpr auto name = "toUInt8"; static constexpr auto signature = "(Any) -> UInt8"; static constexpr bool authoritative = true; };
struct NameToUInt16 { static constexpr auto name = "toUInt16"; static constexpr auto signature = "(Any) -> UInt16"; static constexpr bool authoritative = true; };
struct NameToUInt32 { static constexpr auto name = "toUInt32"; static constexpr auto signature = "(Any) -> UInt32"; static constexpr bool authoritative = true; };
struct NameToUInt64 { static constexpr auto name = "toUInt64"; static constexpr auto signature = "(Any) -> UInt64"; static constexpr bool authoritative = true; };
struct NameToUInt128 { static constexpr auto name = "toUInt128"; static constexpr auto signature = "(Any) -> UInt128"; static constexpr bool authoritative = true; };
struct NameToUInt256 { static constexpr auto name = "toUInt256"; static constexpr auto signature = "(Any) -> UInt256"; static constexpr bool authoritative = true; };
struct NameToUInt512 { static constexpr auto name = "toUInt512"; static constexpr auto signature = "(Any) -> UInt512"; static constexpr bool authoritative = true; };
struct NameToInt8 { static constexpr auto name = "toInt8"; static constexpr auto signature = "(Any) -> Int8"; static constexpr bool authoritative = true; };
struct NameToInt16 { static constexpr auto name = "toInt16"; static constexpr auto signature = "(Any) -> Int16"; static constexpr bool authoritative = true; };
struct NameToInt32 { static constexpr auto name = "toInt32"; static constexpr auto signature = "(Any) -> Int32"; static constexpr bool authoritative = true; };
struct NameToInt64 { static constexpr auto name = "toInt64"; static constexpr auto signature = "(Any) -> Int64"; static constexpr bool authoritative = true; };
struct NameToInt128 { static constexpr auto name = "toInt128"; static constexpr auto signature = "(Any) -> Int128"; static constexpr bool authoritative = true; };
struct NameToInt256 { static constexpr auto name = "toInt256"; static constexpr auto signature = "(Any) -> Int256"; static constexpr bool authoritative = true; };
struct NameToInt512 { static constexpr auto name = "toInt512"; static constexpr auto signature = "(Any) -> Int512"; static constexpr bool authoritative = true; };
struct NameToBFloat16 { static constexpr auto name = "toBFloat16"; static constexpr auto signature = "(Any) -> BFloat16"; static constexpr bool authoritative = true; };
struct NameToFloat32 { static constexpr auto name = "toFloat32"; static constexpr auto signature = "(Any) -> Float32"; static constexpr bool authoritative = true; };
struct NameToFloat64 { static constexpr auto name = "toFloat64"; static constexpr auto signature = "(Any) -> Float64"; static constexpr bool authoritative = true; };
struct NameToUUID { static constexpr auto name = "toUUID"; static constexpr auto signature = "(Any) -> UUID"; static constexpr bool authoritative = true; };
struct NameToUUID2 { static constexpr auto name = "toUUID2"; static constexpr auto signature = "(Any) -> UUID2"; static constexpr bool authoritative = true; };
struct NameToIPv4 { static constexpr auto name = "toIPv4"; static constexpr auto signature = "(Any) -> IPv4"; static constexpr bool authoritative = true; };
struct NameToIPv6 { static constexpr auto name = "toIPv6"; static constexpr auto signature = "(Any) -> IPv6"; static constexpr bool authoritative = true; };

extern template class FunctionConvert<DataTypeUInt8, NameToUInt8, ToNumberMonotonicity<UInt8>>;
extern template class FunctionConvert<DataTypeUInt16, NameToUInt16, ToNumberMonotonicity<UInt16>>;
extern template class FunctionConvert<DataTypeUInt32, NameToUInt32, ToNumberMonotonicity<UInt32>>;
extern template class FunctionConvert<DataTypeUInt64, NameToUInt64, ToNumberMonotonicity<UInt64>>;
extern template class FunctionConvert<DataTypeUInt128, NameToUInt128, ToNumberMonotonicity<UInt128>>;
extern template class FunctionConvert<DataTypeUInt256, NameToUInt256, ToNumberMonotonicity<UInt256>>;
extern template class FunctionConvert<DataTypeUInt512, NameToUInt512, ToNumberMonotonicity<UInt512>>;
extern template class FunctionConvert<DataTypeInt8, NameToInt8, ToNumberMonotonicity<Int8>>;
extern template class FunctionConvert<DataTypeInt16, NameToInt16, ToNumberMonotonicity<Int16>>;
extern template class FunctionConvert<DataTypeInt32, NameToInt32, ToNumberMonotonicity<Int32>>;
extern template class FunctionConvert<DataTypeInt64, NameToInt64, ToNumberMonotonicity<Int64>>;
extern template class FunctionConvert<DataTypeInt128, NameToInt128, ToNumberMonotonicity<Int128>>;
extern template class FunctionConvert<DataTypeInt256, NameToInt256, ToNumberMonotonicity<Int256>>;
extern template class FunctionConvert<DataTypeInt512, NameToInt512, ToNumberMonotonicity<Int512>>;
extern template class FunctionConvert<DataTypeBFloat16, NameToBFloat16, ToNumberMonotonicity<BFloat16>>;
extern template class FunctionConvert<DataTypeFloat32, NameToFloat32, ToNumberMonotonicity<Float32>>;
extern template class FunctionConvert<DataTypeFloat64, NameToFloat64, ToNumberMonotonicity<Float64>>;

extern template class FunctionConvert<DataTypeDate, NameToDate, ToDateMonotonicity<DataTypeDate>>;

extern template class FunctionConvert<DataTypeDate32, NameToDate32, ToDateMonotonicity<DataTypeDate32>>;

extern template class FunctionConvert<DataTypeTime, NameToTime, ToDateTimeMonotonicity<DataTypeTime>>;

extern template class FunctionConvert<DataTypeTime64, NameToTime64, ToDateTimeMonotonicity<DataTypeTime64>>;

extern template class FunctionConvert<DataTypeDateTime, NameToDateTime, ToDateTimeMonotonicity<DataTypeDateTime>>;

extern template class FunctionConvert<DataTypeDateTime, NameToDateTime32, ToDateTimeMonotonicity<DataTypeDateTime>>;

extern template class FunctionConvert<DataTypeDateTime64, NameToDateTime64, ToDateTimeMonotonicity<DataTypeDateTime64>>;

extern template class FunctionConvert<DataTypeUUID, NameToUUID, ToNumberMonotonicity<UInt128>>;
extern template class FunctionConvert<DataTypeUUID2, NameToUUID2, ToNumberMonotonicity<UInt128>>;
extern template class FunctionConvert<DataTypeIPv4, NameToIPv4, ToNumberMonotonicity<UInt32>>;
extern template class FunctionConvert<DataTypeIPv6, NameToIPv6, ToNumberMonotonicity<UInt128>>;
extern template class FunctionConvert<DataTypeString, NameToString, ToStringMonotonicity>;
extern template class FunctionConvert<DataTypeUInt32, NameToUnixTimestamp, ToUnixTimestampMonotonicity<UInt32>>;
extern template class FunctionConvert<DataTypeDecimal<Decimal32>, NameToDecimal32, UnknownMonotonicity>;
extern template class FunctionConvert<DataTypeDecimal<Decimal64>, NameToDecimal64, UnknownMonotonicity>;
extern template class FunctionConvert<DataTypeDecimal<Decimal128>, NameToDecimal128, UnknownMonotonicity>;
extern template class FunctionConvert<DataTypeDecimal<Decimal256>, NameToDecimal256, UnknownMonotonicity>;

using FunctionToUInt8 = FunctionConvert<DataTypeUInt8, NameToUInt8, ToNumberMonotonicity<UInt8>>;
using FunctionToUInt16 = FunctionConvert<DataTypeUInt16, NameToUInt16, ToNumberMonotonicity<UInt16>>;
using FunctionToUInt32 = FunctionConvert<DataTypeUInt32, NameToUInt32, ToNumberMonotonicity<UInt32>>;
using FunctionToUInt64 = FunctionConvert<DataTypeUInt64, NameToUInt64, ToNumberMonotonicity<UInt64>>;
using FunctionToUInt128 = FunctionConvert<DataTypeUInt128, NameToUInt128, ToNumberMonotonicity<UInt128>>;
using FunctionToUInt256 = FunctionConvert<DataTypeUInt256, NameToUInt256, ToNumberMonotonicity<UInt256>>;
using FunctionToUInt512 = FunctionConvert<DataTypeUInt512, NameToUInt512, ToNumberMonotonicity<UInt512>>;

using FunctionToInt8 = FunctionConvert<DataTypeInt8, NameToInt8, ToNumberMonotonicity<Int8>>;
using FunctionToInt16 = FunctionConvert<DataTypeInt16, NameToInt16, ToNumberMonotonicity<Int16>>;
using FunctionToInt32 = FunctionConvert<DataTypeInt32, NameToInt32, ToNumberMonotonicity<Int32>>;
using FunctionToInt64 = FunctionConvert<DataTypeInt64, NameToInt64, ToNumberMonotonicity<Int64>>;
using FunctionToInt128 = FunctionConvert<DataTypeInt128, NameToInt128, ToNumberMonotonicity<Int128>>;
using FunctionToInt256 = FunctionConvert<DataTypeInt256, NameToInt256, ToNumberMonotonicity<Int256>>;
using FunctionToInt512 = FunctionConvert<DataTypeInt512, NameToInt512, ToNumberMonotonicity<Int512>>;
using FunctionToBFloat16 = FunctionConvert<DataTypeBFloat16, NameToBFloat16, ToNumberMonotonicity<BFloat16>>;
using FunctionToFloat32 = FunctionConvert<DataTypeFloat32, NameToFloat32, ToNumberMonotonicity<Float32>>;
using FunctionToFloat64 = FunctionConvert<DataTypeFloat64, NameToFloat64, ToNumberMonotonicity<Float64>>;

using FunctionToDate = FunctionConvert<DataTypeDate, NameToDate, ToDateMonotonicity<DataTypeDate>>;

using FunctionToDate32 = FunctionConvert<DataTypeDate32, NameToDate32, ToDateMonotonicity<DataTypeDate32>>;

using FunctionToTime = FunctionConvert<DataTypeTime, NameToTime, ToDateTimeMonotonicity<DataTypeTime>>;

using FunctionToTime64 = FunctionConvert<DataTypeTime64, NameToTime64, ToDateTimeMonotonicity<DataTypeTime64>>;

using FunctionToDateTime = FunctionConvert<DataTypeDateTime, NameToDateTime, ToDateTimeMonotonicity<DataTypeDateTime>>;

using FunctionToDateTime32 = FunctionConvert<DataTypeDateTime, NameToDateTime32, ToDateTimeMonotonicity<DataTypeDateTime>>;

using FunctionToDateTime64 = FunctionConvert<DataTypeDateTime64, NameToDateTime64, ToDateTimeMonotonicity<DataTypeDateTime64>>;

using FunctionToUUID = FunctionConvert<DataTypeUUID, NameToUUID, ToNumberMonotonicity<UInt128>>;
using FunctionToUUID2 = FunctionConvert<DataTypeUUID2, NameToUUID2, ToNumberMonotonicity<UInt128>>;
using FunctionToIPv4 = FunctionConvert<DataTypeIPv4, NameToIPv4, ToNumberMonotonicity<UInt32>>;
using FunctionToIPv6 = FunctionConvert<DataTypeIPv6, NameToIPv6, ToNumberMonotonicity<UInt128>>;
using FunctionToString = FunctionConvert<DataTypeString, NameToString, ToStringMonotonicity>;
using FunctionToUnixTimestamp = FunctionConvert<DataTypeUInt32, NameToUnixTimestamp, ToUnixTimestampMonotonicity<UInt32>>;
using FunctionToDecimal32 = FunctionConvert<DataTypeDecimal<Decimal32>, NameToDecimal32, UnknownMonotonicity>;
using FunctionToDecimal64 = FunctionConvert<DataTypeDecimal<Decimal64>, NameToDecimal64, UnknownMonotonicity>;
using FunctionToDecimal128 = FunctionConvert<DataTypeDecimal<Decimal128>, NameToDecimal128, UnknownMonotonicity>;
using FunctionToDecimal256 = FunctionConvert<DataTypeDecimal<Decimal256>, NameToDecimal256, UnknownMonotonicity>;
using FunctionToDecimal512 = FunctionConvert<DataTypeDecimal<Decimal512>, NameToDecimal512, UnknownMonotonicity>;

template <typename DataType, FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior = default_date_time_overflow_behavior> struct FunctionTo;

template <> struct FunctionTo<DataTypeUInt8> { using Type = FunctionToUInt8; };
template <> struct FunctionTo<DataTypeUInt16> { using Type = FunctionToUInt16; };
template <> struct FunctionTo<DataTypeUInt32> { using Type = FunctionToUInt32; };
template <> struct FunctionTo<DataTypeUInt64> { using Type = FunctionToUInt64; };
template <> struct FunctionTo<DataTypeUInt128> { using Type = FunctionToUInt128; };
template <> struct FunctionTo<DataTypeUInt256> { using Type = FunctionToUInt256; };
template <> struct FunctionTo<DataTypeUInt512> { using Type = FunctionToUInt512; };
template <> struct FunctionTo<DataTypeInt8> { using Type = FunctionToInt8; };
template <> struct FunctionTo<DataTypeInt16> { using Type = FunctionToInt16; };
template <> struct FunctionTo<DataTypeInt32> { using Type = FunctionToInt32; };
template <> struct FunctionTo<DataTypeInt64> { using Type = FunctionToInt64; };
template <> struct FunctionTo<DataTypeInt128> { using Type = FunctionToInt128; };
template <> struct FunctionTo<DataTypeInt256> { using Type = FunctionToInt256; };
template <> struct FunctionTo<DataTypeInt512> { using Type = FunctionToInt512; };
template <> struct FunctionTo<DataTypeBFloat16> { using Type = FunctionToBFloat16; };
template <> struct FunctionTo<DataTypeFloat32> { using Type = FunctionToFloat32; };
template <> struct FunctionTo<DataTypeFloat64> { using Type = FunctionToFloat64; };

template <> struct FunctionTo<DataTypeDate> { using Type = FunctionToDate; };
template <> struct FunctionTo<DataTypeDate32> { using Type = FunctionToDate32; };
template <> struct FunctionTo<DataTypeTime> { using Type = FunctionToTime; };
template <> struct FunctionTo<DataTypeTime64> { using Type = FunctionToTime64; };
template <> struct FunctionTo<DataTypeDateTime> { using Type = FunctionToDateTime; };
template <> struct FunctionTo<DataTypeDateTime64> { using Type = FunctionToDateTime64; };

template <> struct FunctionTo<DataTypeUUID> { using Type = FunctionToUUID; };
template <> struct FunctionTo<DataTypeUUID2> { using Type = FunctionToUUID2; };
template <> struct FunctionTo<DataTypeIPv4> { using Type = FunctionToIPv4; };
template <> struct FunctionTo<DataTypeIPv6> { using Type = FunctionToIPv6; };
template <> struct FunctionTo<DataTypeString> { using Type = FunctionToString; };
template <> struct FunctionTo<DataTypeFixedString> { using Type = FunctionToFixedString; };
template <> struct FunctionTo<DataTypeDecimal<Decimal32>> { using Type = FunctionToDecimal32; };
template <> struct FunctionTo<DataTypeDecimal<Decimal64>> { using Type = FunctionToDecimal64; };
template <> struct FunctionTo<DataTypeDecimal<Decimal128>> { using Type = FunctionToDecimal128; };
template <> struct FunctionTo<DataTypeDecimal<Decimal256>> { using Type = FunctionToDecimal256; };
template <> struct FunctionTo<DataTypeDecimal<Decimal512>> { using Type = FunctionToDecimal512; };

template <typename FieldType> struct FunctionTo<DataTypeEnum<FieldType>>
    : FunctionTo<DataTypeNumber<FieldType>>
{
};

struct NameToUInt8OrZero { static constexpr auto name = "toUInt8OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> UInt8"; static constexpr bool authoritative = true; };
struct NameToUInt16OrZero { static constexpr auto name = "toUInt16OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> UInt16"; static constexpr bool authoritative = true; };
struct NameToUInt32OrZero { static constexpr auto name = "toUInt32OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> UInt32"; static constexpr bool authoritative = true; };
struct NameToUInt64OrZero { static constexpr auto name = "toUInt64OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> UInt64"; static constexpr bool authoritative = true; };
struct NameToUInt128OrZero { static constexpr auto name = "toUInt128OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> UInt128"; static constexpr bool authoritative = true; };
struct NameToUInt256OrZero { static constexpr auto name = "toUInt256OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> UInt256"; static constexpr bool authoritative = true; };
struct NameToUInt512OrZero { static constexpr auto name = "toUInt512OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> UInt512"; static constexpr bool authoritative = true; };
struct NameToInt8OrZero { static constexpr auto name = "toInt8OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Int8"; static constexpr bool authoritative = true; };
struct NameToInt16OrZero { static constexpr auto name = "toInt16OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Int16"; static constexpr bool authoritative = true; };
struct NameToInt32OrZero { static constexpr auto name = "toInt32OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Int32"; static constexpr bool authoritative = true; };
struct NameToInt64OrZero { static constexpr auto name = "toInt64OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Int64"; static constexpr bool authoritative = true; };
struct NameToInt128OrZero { static constexpr auto name = "toInt128OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Int128"; static constexpr bool authoritative = true; };
struct NameToInt256OrZero { static constexpr auto name = "toInt256OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Int256"; static constexpr bool authoritative = true; };
struct NameToInt512OrZero { static constexpr auto name = "toInt512OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Int512"; static constexpr bool authoritative = true; };
struct NameToBFloat16OrZero { static constexpr auto name = "toBFloat16OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> BFloat16"; static constexpr bool authoritative = true; };
struct NameToFloat32OrZero { static constexpr auto name = "toFloat32OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Float32"; static constexpr bool authoritative = true; };
struct NameToFloat64OrZero { static constexpr auto name = "toFloat64OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Float64"; static constexpr bool authoritative = true; };
struct NameToDateOrZero { static constexpr auto name = "toDateOrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Date"; static constexpr bool authoritative = true; };
struct NameToDate32OrZero { static constexpr auto name = "toDate32OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Date32"; static constexpr bool authoritative = true; };
struct NameToTimeOrZero { static constexpr auto name = "toTimeOrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Time"; static constexpr bool authoritative = true; };
struct NameToTime64OrZero { static constexpr auto name = "toTime64OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Time64(3) OR (MaybeNullable(StringOrFixedString), const scale UInt8) -> Time64(scale)"; static constexpr bool authoritative = true; };
struct NameToDateTimeOrZero { static constexpr auto name = "toDateTimeOrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> DateTime OR (MaybeNullable(StringOrFixedString), const tz StringOrFixedString) -> DateTime(tz)"; static constexpr bool authoritative = true; };
struct NameToDateTime64OrZero { static constexpr auto name = "toDateTime64OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> DateTime64(3) OR (MaybeNullable(StringOrFixedString), const scale UInt8) -> DateTime64(scale) OR (MaybeNullable(StringOrFixedString), const scale UInt8, const tz StringOrFixedString) -> DateTime64(scale, tz)"; static constexpr bool authoritative = true; };
struct NameToDecimal32OrZero { static constexpr auto name = "toDecimal32OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString), const Sc NativeUInt) -> Decimal(9, Sc)"; static constexpr bool authoritative = true; };
struct NameToDecimal64OrZero { static constexpr auto name = "toDecimal64OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString), const Sc NativeUInt) -> Decimal(18, Sc)"; static constexpr bool authoritative = true; };
struct NameToDecimal128OrZero { static constexpr auto name = "toDecimal128OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString), const Sc NativeUInt) -> Decimal(38, Sc)"; static constexpr bool authoritative = true; };
struct NameToDecimal256OrZero { static constexpr auto name = "toDecimal256OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString), const Sc NativeUInt) -> Decimal(76, Sc)"; static constexpr bool authoritative = true; };
struct NameToDecimal512OrZero { static constexpr auto name = "toDecimal512OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString), const Sc NativeUInt) -> Decimal(153, Sc)"; static constexpr bool authoritative = true; };
struct NameToUUIDOrZero { static constexpr auto name = "toUUIDOrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> UUID"; static constexpr bool authoritative = true; };
struct NameToUUID2OrZero { static constexpr auto name = "toUUID2OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> UUID2"; static constexpr bool authoritative = true; };
struct NameToIPv4OrZero { static constexpr auto name = "toIPv4OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> IPv4"; static constexpr bool authoritative = true; };
struct NameToIPv6OrZero { static constexpr auto name = "toIPv6OrZero"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> IPv6"; static constexpr bool authoritative = true; };

extern template class FunctionConvertFromString<DataTypeUInt8, NameToUInt8OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeUInt16, NameToUInt16OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeUInt32, NameToUInt32OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeUInt64, NameToUInt64OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeUInt128, NameToUInt128OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeUInt256, NameToUInt256OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeUInt512, NameToUInt512OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeInt8, NameToInt8OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeInt16, NameToInt16OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeInt32, NameToInt32OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeInt64, NameToInt64OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeInt128, NameToInt128OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeInt256, NameToInt256OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeInt512, NameToInt512OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeBFloat16, NameToBFloat16OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeFloat32, NameToFloat32OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeFloat64, NameToFloat64OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeDate, NameToDateOrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeDate32, NameToDate32OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeTime, NameToTimeOrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeTime64, NameToTime64OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeDateTime, NameToDateTimeOrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeDateTime64, NameToDateTime64OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeDecimal<Decimal32>, NameToDecimal32OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeDecimal<Decimal64>, NameToDecimal64OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeDecimal<Decimal128>, NameToDecimal128OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeDecimal<Decimal256>, NameToDecimal256OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeUUID, NameToUUIDOrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeUUID2, NameToUUID2OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeIPv4, NameToIPv4OrZero, ConvertFromStringExceptionMode::Zero>;
extern template class FunctionConvertFromString<DataTypeIPv6, NameToIPv6OrZero, ConvertFromStringExceptionMode::Zero>;

using FunctionToUInt8OrZero = FunctionConvertFromString<DataTypeUInt8, NameToUInt8OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToUInt16OrZero = FunctionConvertFromString<DataTypeUInt16, NameToUInt16OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToUInt32OrZero = FunctionConvertFromString<DataTypeUInt32, NameToUInt32OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToUInt64OrZero = FunctionConvertFromString<DataTypeUInt64, NameToUInt64OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToUInt128OrZero = FunctionConvertFromString<DataTypeUInt128, NameToUInt128OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToUInt256OrZero = FunctionConvertFromString<DataTypeUInt256, NameToUInt256OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToUInt512OrZero = FunctionConvertFromString<DataTypeUInt512, NameToUInt512OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToInt8OrZero = FunctionConvertFromString<DataTypeInt8, NameToInt8OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToInt16OrZero = FunctionConvertFromString<DataTypeInt16, NameToInt16OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToInt32OrZero = FunctionConvertFromString<DataTypeInt32, NameToInt32OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToInt64OrZero = FunctionConvertFromString<DataTypeInt64, NameToInt64OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToInt128OrZero = FunctionConvertFromString<DataTypeInt128, NameToInt128OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToInt256OrZero = FunctionConvertFromString<DataTypeInt256, NameToInt256OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToInt512OrZero = FunctionConvertFromString<DataTypeInt512, NameToInt512OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToBFloat16OrZero = FunctionConvertFromString<DataTypeBFloat16, NameToBFloat16OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToFloat32OrZero = FunctionConvertFromString<DataTypeFloat32, NameToFloat32OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToFloat64OrZero = FunctionConvertFromString<DataTypeFloat64, NameToFloat64OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToDateOrZero = FunctionConvertFromString<DataTypeDate, NameToDateOrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToDate32OrZero = FunctionConvertFromString<DataTypeDate32, NameToDate32OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToTimeOrZero = FunctionConvertFromString<DataTypeTime, NameToTimeOrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToTime64OrZero = FunctionConvertFromString<DataTypeTime64, NameToTime64OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToDateTimeOrZero = FunctionConvertFromString<DataTypeDateTime, NameToDateTimeOrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToDateTime64OrZero = FunctionConvertFromString<DataTypeDateTime64, NameToDateTime64OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToDecimal32OrZero = FunctionConvertFromString<DataTypeDecimal<Decimal32>, NameToDecimal32OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToDecimal64OrZero = FunctionConvertFromString<DataTypeDecimal<Decimal64>, NameToDecimal64OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToDecimal128OrZero = FunctionConvertFromString<DataTypeDecimal<Decimal128>, NameToDecimal128OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToDecimal256OrZero = FunctionConvertFromString<DataTypeDecimal<Decimal256>, NameToDecimal256OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToDecimal512OrZero = FunctionConvertFromString<DataTypeDecimal<Decimal512>, NameToDecimal512OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToUUIDOrZero = FunctionConvertFromString<DataTypeUUID, NameToUUIDOrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToUUID2OrZero = FunctionConvertFromString<DataTypeUUID2, NameToUUID2OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToIPv4OrZero = FunctionConvertFromString<DataTypeIPv4, NameToIPv4OrZero, ConvertFromStringExceptionMode::Zero>;
using FunctionToIPv6OrZero = FunctionConvertFromString<DataTypeIPv6, NameToIPv6OrZero, ConvertFromStringExceptionMode::Zero>;

struct NameToUInt8OrNull { static constexpr auto name = "toUInt8OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(UInt8)"; static constexpr bool authoritative = true; };
struct NameToUInt16OrNull { static constexpr auto name = "toUInt16OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(UInt16)"; static constexpr bool authoritative = true; };
struct NameToUInt32OrNull { static constexpr auto name = "toUInt32OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(UInt32)"; static constexpr bool authoritative = true; };
struct NameToUInt64OrNull { static constexpr auto name = "toUInt64OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(UInt64)"; static constexpr bool authoritative = true; };
struct NameToUInt128OrNull { static constexpr auto name = "toUInt128OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(UInt128)"; static constexpr bool authoritative = true; };
struct NameToUInt256OrNull { static constexpr auto name = "toUInt256OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(UInt256)"; static constexpr bool authoritative = true; };
struct NameToUInt512OrNull { static constexpr auto name = "toUInt512OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(UInt512)"; static constexpr bool authoritative = true; };
struct NameToInt8OrNull { static constexpr auto name = "toInt8OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(Int8)"; static constexpr bool authoritative = true; };
struct NameToInt16OrNull { static constexpr auto name = "toInt16OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(Int16)"; static constexpr bool authoritative = true; };
struct NameToInt32OrNull { static constexpr auto name = "toInt32OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(Int32)"; static constexpr bool authoritative = true; };
struct NameToInt64OrNull { static constexpr auto name = "toInt64OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(Int64)"; static constexpr bool authoritative = true; };
struct NameToInt128OrNull { static constexpr auto name = "toInt128OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(Int128)"; static constexpr bool authoritative = true; };
struct NameToInt256OrNull { static constexpr auto name = "toInt256OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(Int256)"; static constexpr bool authoritative = true; };
struct NameToInt512OrNull { static constexpr auto name = "toInt512OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(Int512)"; static constexpr bool authoritative = true; };
struct NameToBFloat16OrNull { static constexpr auto name = "toBFloat16OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(BFloat16)"; static constexpr bool authoritative = true; };
struct NameToFloat32OrNull { static constexpr auto name = "toFloat32OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(Float32)"; static constexpr bool authoritative = true; };
struct NameToFloat64OrNull { static constexpr auto name = "toFloat64OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(Float64)"; static constexpr bool authoritative = true; };
struct NameToDateOrNull { static constexpr auto name = "toDateOrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString | NativeInteger)) -> Nullable(Date)"; static constexpr bool authoritative = true; };
struct NameToDate32OrNull { static constexpr auto name = "toDate32OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(Date32)"; static constexpr bool authoritative = true; };
struct NameToTimeOrNull { static constexpr auto name = "toTimeOrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(Time)"; static constexpr bool authoritative = true; };
struct NameToTime64OrNull { static constexpr auto name = "toTime64OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(Time64(3)) OR (MaybeNullable(StringOrFixedString), const scale UInt8) -> Nullable(Time64(scale))"; static constexpr bool authoritative = true; };
struct NameToDateTimeOrNull { static constexpr auto name = "toDateTimeOrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString | NativeInteger)) -> Nullable(DateTime) OR (MaybeNullable(StringOrFixedString | NativeInteger), const tz StringOrFixedString) -> Nullable(DateTime(tz))"; static constexpr bool authoritative = true; };
struct NameToDateTime64OrNull { static constexpr auto name = "toDateTime64OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString | NativeInteger)) -> Nullable(DateTime64(3)) OR (MaybeNullable(StringOrFixedString | NativeInteger), const scale UInt8) -> Nullable(DateTime64(scale)) OR (MaybeNullable(StringOrFixedString | NativeInteger), const scale UInt8, const tz StringOrFixedString) -> Nullable(DateTime64(scale, tz))"; static constexpr bool authoritative = true; };
struct NameToDecimal32OrNull { static constexpr auto name = "toDecimal32OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString), const Sc NativeUInt) -> Nullable(Decimal(9, Sc))"; static constexpr bool authoritative = true; };
struct NameToDecimal64OrNull { static constexpr auto name = "toDecimal64OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString), const Sc NativeUInt) -> Nullable(Decimal(18, Sc))"; static constexpr bool authoritative = true; };
struct NameToDecimal128OrNull { static constexpr auto name = "toDecimal128OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString), const Sc NativeUInt) -> Nullable(Decimal(38, Sc))"; static constexpr bool authoritative = true; };
struct NameToDecimal256OrNull { static constexpr auto name = "toDecimal256OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString), const Sc NativeUInt) -> Nullable(Decimal(76, Sc))"; static constexpr bool authoritative = true; };
struct NameToDecimal512OrNull { static constexpr auto name = "toDecimal512OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString), const Sc NativeUInt) -> Nullable(Decimal(153, Sc))"; static constexpr bool authoritative = true; };
struct NameToUUIDOrNull { static constexpr auto name = "toUUIDOrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(UUID)"; static constexpr bool authoritative = true; };
struct NameToUUID2OrNull { static constexpr auto name = "toUUID2OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(UUID2)"; static constexpr bool authoritative = true; };
struct NameToIPv4OrNull { static constexpr auto name = "toIPv4OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(IPv4)"; static constexpr bool authoritative = true; };
struct NameToIPv6OrNull { static constexpr auto name = "toIPv6OrNull"; static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(IPv6)"; static constexpr bool authoritative = true; };

extern template class FunctionConvertFromString<DataTypeUInt8, NameToUInt8OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeUInt16, NameToUInt16OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeUInt32, NameToUInt32OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeUInt64, NameToUInt64OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeUInt128, NameToUInt128OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeUInt256, NameToUInt256OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeUInt512, NameToUInt512OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeInt8, NameToInt8OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeInt16, NameToInt16OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeInt32, NameToInt32OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeInt64, NameToInt64OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeInt128, NameToInt128OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeInt256, NameToInt256OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeInt512, NameToInt512OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeBFloat16, NameToBFloat16OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeFloat32, NameToFloat32OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeFloat64, NameToFloat64OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeDate, NameToDateOrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeDate32, NameToDate32OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeTime, NameToTimeOrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeTime64, NameToTime64OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeDateTime, NameToDateTimeOrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeDateTime64, NameToDateTime64OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeDecimal<Decimal32>, NameToDecimal32OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeDecimal<Decimal64>, NameToDecimal64OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeDecimal<Decimal128>, NameToDecimal128OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeDecimal<Decimal256>, NameToDecimal256OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeUUID, NameToUUIDOrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeUUID2, NameToUUID2OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeIPv4, NameToIPv4OrNull, ConvertFromStringExceptionMode::Null>;
extern template class FunctionConvertFromString<DataTypeIPv6, NameToIPv6OrNull, ConvertFromStringExceptionMode::Null>;

using FunctionToUInt8OrNull = FunctionConvertFromString<DataTypeUInt8, NameToUInt8OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToUInt16OrNull = FunctionConvertFromString<DataTypeUInt16, NameToUInt16OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToUInt32OrNull = FunctionConvertFromString<DataTypeUInt32, NameToUInt32OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToUInt64OrNull = FunctionConvertFromString<DataTypeUInt64, NameToUInt64OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToUInt128OrNull = FunctionConvertFromString<DataTypeUInt128, NameToUInt128OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToUInt256OrNull = FunctionConvertFromString<DataTypeUInt256, NameToUInt256OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToUInt512OrNull = FunctionConvertFromString<DataTypeUInt512, NameToUInt512OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToInt8OrNull = FunctionConvertFromString<DataTypeInt8, NameToInt8OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToInt16OrNull = FunctionConvertFromString<DataTypeInt16, NameToInt16OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToInt32OrNull = FunctionConvertFromString<DataTypeInt32, NameToInt32OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToInt64OrNull = FunctionConvertFromString<DataTypeInt64, NameToInt64OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToInt128OrNull = FunctionConvertFromString<DataTypeInt128, NameToInt128OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToInt256OrNull = FunctionConvertFromString<DataTypeInt256, NameToInt256OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToInt512OrNull = FunctionConvertFromString<DataTypeInt512, NameToInt512OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToBFloat16OrNull = FunctionConvertFromString<DataTypeBFloat16, NameToBFloat16OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToFloat32OrNull = FunctionConvertFromString<DataTypeFloat32, NameToFloat32OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToFloat64OrNull = FunctionConvertFromString<DataTypeFloat64, NameToFloat64OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToDateOrNull = FunctionConvertFromString<DataTypeDate, NameToDateOrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToDate32OrNull = FunctionConvertFromString<DataTypeDate32, NameToDate32OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToTimeOrNull = FunctionConvertFromString<DataTypeTime, NameToTimeOrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToTime64OrNull = FunctionConvertFromString<DataTypeTime64, NameToTime64OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToDateTimeOrNull = FunctionConvertFromString<DataTypeDateTime, NameToDateTimeOrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToDateTime64OrNull = FunctionConvertFromString<DataTypeDateTime64, NameToDateTime64OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToDecimal32OrNull = FunctionConvertFromString<DataTypeDecimal<Decimal32>, NameToDecimal32OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToDecimal64OrNull = FunctionConvertFromString<DataTypeDecimal<Decimal64>, NameToDecimal64OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToDecimal128OrNull = FunctionConvertFromString<DataTypeDecimal<Decimal128>, NameToDecimal128OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToDecimal256OrNull = FunctionConvertFromString<DataTypeDecimal<Decimal256>, NameToDecimal256OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToDecimal512OrNull = FunctionConvertFromString<DataTypeDecimal<Decimal512>, NameToDecimal512OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToUUIDOrNull = FunctionConvertFromString<DataTypeUUID, NameToUUIDOrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToUUID2OrNull = FunctionConvertFromString<DataTypeUUID2, NameToUUID2OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToIPv4OrNull = FunctionConvertFromString<DataTypeIPv4, NameToIPv4OrNull, ConvertFromStringExceptionMode::Null>;
using FunctionToIPv6OrNull = FunctionConvertFromString<DataTypeIPv6, NameToIPv6OrNull, ConvertFromStringExceptionMode::Null>;

struct NameParseDateTimeBestEffort
{
    static constexpr auto name = "parseDateTimeBestEffort";
    static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> DateTime OR (MaybeNullable(StringOrFixedString), const tz StringOrFixedString) -> DateTime(tz) OR (MaybeNullable(StringOrFixedString), const scale UInt8) -> dateTimeFromScale(scale) OR (MaybeNullable(StringOrFixedString), const scale UInt8, const tz StringOrFixedString) -> dateTimeFromScale(scale, tz)";
    static constexpr bool authoritative = true;
};
struct NameParseDateTimeBestEffortOrZero
{
    static constexpr auto name = "parseDateTimeBestEffortOrZero";
    static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> DateTime OR (MaybeNullable(StringOrFixedString), const tz StringOrFixedString) -> DateTime(tz) OR (MaybeNullable(StringOrFixedString), const scale UInt8) -> dateTimeFromScale(scale) OR (MaybeNullable(StringOrFixedString), const scale UInt8, const tz StringOrFixedString) -> dateTimeFromScale(scale, tz)";
    static constexpr bool authoritative = true;
};
struct NameParseDateTimeBestEffortOrNull
{
    static constexpr auto name = "parseDateTimeBestEffortOrNull";
    static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(DateTime) OR (MaybeNullable(StringOrFixedString), const tz StringOrFixedString) -> Nullable(DateTime(tz)) OR (MaybeNullable(StringOrFixedString), const scale UInt8) -> Nullable(dateTimeFromScale(scale)) OR (MaybeNullable(StringOrFixedString), const scale UInt8, const tz StringOrFixedString) -> Nullable(dateTimeFromScale(scale, tz))";
    static constexpr bool authoritative = true;
};
struct NameParseDateTimeBestEffortUS
{
    static constexpr auto name = "parseDateTimeBestEffortUS";
    static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> DateTime OR (MaybeNullable(StringOrFixedString), const tz StringOrFixedString) -> DateTime(tz)";
    static constexpr bool authoritative = true;
};
struct NameParseDateTimeBestEffortUSOrZero
{
    static constexpr auto name = "parseDateTimeBestEffortUSOrZero";
    static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> DateTime OR (MaybeNullable(StringOrFixedString), const tz StringOrFixedString) -> DateTime(tz)";
    static constexpr bool authoritative = true;
};
struct NameParseDateTimeBestEffortUSOrNull
{
    static constexpr auto name = "parseDateTimeBestEffortUSOrNull";
    static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(DateTime) OR (MaybeNullable(StringOrFixedString), const tz StringOrFixedString) -> Nullable(DateTime(tz))";
    static constexpr bool authoritative = true;
};
struct NameParseDateTime32BestEffort
{
    static constexpr auto name = "parseDateTime32BestEffort";
    static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> DateTime OR (MaybeNullable(StringOrFixedString), const tz StringOrFixedString) -> DateTime(tz)";
    static constexpr bool authoritative = true;
};
struct NameParseDateTime32BestEffortOrZero
{
    static constexpr auto name = "parseDateTime32BestEffortOrZero";
    static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> DateTime OR (MaybeNullable(StringOrFixedString), const tz StringOrFixedString) -> DateTime(tz)";
    static constexpr bool authoritative = true;
};
struct NameParseDateTime32BestEffortOrNull
{
    static constexpr auto name = "parseDateTime32BestEffortOrNull";
    static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(DateTime) OR (MaybeNullable(StringOrFixedString), const tz StringOrFixedString) -> Nullable(DateTime(tz))";
    static constexpr bool authoritative = true;
};
struct NameParseDateTime64BestEffort
{
    static constexpr auto name = "parseDateTime64BestEffort";
    static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> DateTime64(3) OR (MaybeNullable(StringOrFixedString), const scale UInt8) -> DateTime64(scale) OR (MaybeNullable(StringOrFixedString), const scale UInt8, const tz StringOrFixedString) -> DateTime64(scale, tz)";
    static constexpr bool authoritative = true;
};
struct NameParseDateTime64BestEffortOrZero
{
    static constexpr auto name = "parseDateTime64BestEffortOrZero";
    static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> DateTime64(3) OR (MaybeNullable(StringOrFixedString), const scale UInt8) -> DateTime64(scale) OR (MaybeNullable(StringOrFixedString), const scale UInt8, const tz StringOrFixedString) -> DateTime64(scale, tz)";
    static constexpr bool authoritative = true;
};
struct NameParseDateTime64BestEffortOrNull
{
    static constexpr auto name = "parseDateTime64BestEffortOrNull";
    static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(DateTime64(3)) OR (MaybeNullable(StringOrFixedString), const scale UInt8) -> Nullable(DateTime64(scale)) OR (MaybeNullable(StringOrFixedString), const scale UInt8, const tz StringOrFixedString) -> Nullable(DateTime64(scale, tz))";
    static constexpr bool authoritative = true;
};
struct NameParseDateTime64BestEffortUS
{
    static constexpr auto name = "parseDateTime64BestEffortUS";
    static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> DateTime64(3) OR (MaybeNullable(StringOrFixedString), const scale UInt8) -> DateTime64(scale) OR (MaybeNullable(StringOrFixedString), const scale UInt8, const tz StringOrFixedString) -> DateTime64(scale, tz)";
    static constexpr bool authoritative = true;
};
struct NameParseDateTime64BestEffortUSOrZero
{
    static constexpr auto name = "parseDateTime64BestEffortUSOrZero";
    static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> DateTime64(3) OR (MaybeNullable(StringOrFixedString), const scale UInt8) -> DateTime64(scale) OR (MaybeNullable(StringOrFixedString), const scale UInt8, const tz StringOrFixedString) -> DateTime64(scale, tz)";
    static constexpr bool authoritative = true;
};
struct NameParseDateTime64BestEffortUSOrNull
{
    static constexpr auto name = "parseDateTime64BestEffortUSOrNull";
    static constexpr auto signature = "(MaybeNullable(StringOrFixedString)) -> Nullable(DateTime64(3)) OR (MaybeNullable(StringOrFixedString), const scale UInt8) -> Nullable(DateTime64(scale)) OR (MaybeNullable(StringOrFixedString), const scale UInt8, const tz StringOrFixedString) -> Nullable(DateTime64(scale, tz))";
    static constexpr bool authoritative = true;
};

extern template class FunctionConvertFromString<
    DataTypeDateTime, NameParseDateTimeBestEffort, ConvertFromStringExceptionMode::Throw, ConvertFromStringParsingMode::BestEffort>;
extern template class FunctionConvertFromString<
    DataTypeDateTime, NameParseDateTimeBestEffortOrZero, ConvertFromStringExceptionMode::Zero, ConvertFromStringParsingMode::BestEffort>;
extern template class FunctionConvertFromString<
    DataTypeDateTime, NameParseDateTimeBestEffortOrNull, ConvertFromStringExceptionMode::Null, ConvertFromStringParsingMode::BestEffort>;

extern template class FunctionConvertFromString<
    DataTypeDateTime, NameParseDateTimeBestEffortUS, ConvertFromStringExceptionMode::Throw, ConvertFromStringParsingMode::BestEffortUS>;
extern template class FunctionConvertFromString<
    DataTypeDateTime, NameParseDateTimeBestEffortUSOrZero, ConvertFromStringExceptionMode::Zero, ConvertFromStringParsingMode::BestEffortUS>;
extern template class FunctionConvertFromString<
    DataTypeDateTime, NameParseDateTimeBestEffortUSOrNull, ConvertFromStringExceptionMode::Null, ConvertFromStringParsingMode::BestEffortUS>;

extern template class FunctionConvertFromString<
    DataTypeDateTime, NameParseDateTime32BestEffort, ConvertFromStringExceptionMode::Throw, ConvertFromStringParsingMode::BestEffort>;
extern template class FunctionConvertFromString<
    DataTypeDateTime, NameParseDateTime32BestEffortOrZero, ConvertFromStringExceptionMode::Zero, ConvertFromStringParsingMode::BestEffort>;
extern template class FunctionConvertFromString<
    DataTypeDateTime, NameParseDateTime32BestEffortOrNull, ConvertFromStringExceptionMode::Null, ConvertFromStringParsingMode::BestEffort>;

extern template class FunctionConvertFromString<
    DataTypeDateTime64, NameParseDateTime64BestEffort, ConvertFromStringExceptionMode::Throw, ConvertFromStringParsingMode::BestEffort>;
extern template class FunctionConvertFromString<
    DataTypeDateTime64, NameParseDateTime64BestEffortOrZero, ConvertFromStringExceptionMode::Zero, ConvertFromStringParsingMode::BestEffort>;
extern template class FunctionConvertFromString<
    DataTypeDateTime64, NameParseDateTime64BestEffortOrNull, ConvertFromStringExceptionMode::Null, ConvertFromStringParsingMode::BestEffort>;

extern template class FunctionConvertFromString<
    DataTypeDateTime64, NameParseDateTime64BestEffortUS, ConvertFromStringExceptionMode::Throw, ConvertFromStringParsingMode::BestEffortUS>;
extern template class FunctionConvertFromString<
    DataTypeDateTime64, NameParseDateTime64BestEffortUSOrZero, ConvertFromStringExceptionMode::Zero, ConvertFromStringParsingMode::BestEffortUS>;
extern template class FunctionConvertFromString<
    DataTypeDateTime64, NameParseDateTime64BestEffortUSOrNull, ConvertFromStringExceptionMode::Null, ConvertFromStringParsingMode::BestEffortUS>;

using FunctionParseDateTimeBestEffort = FunctionConvertFromString<
    DataTypeDateTime, NameParseDateTimeBestEffort, ConvertFromStringExceptionMode::Throw, ConvertFromStringParsingMode::BestEffort>;
using FunctionParseDateTimeBestEffortOrZero = FunctionConvertFromString<
    DataTypeDateTime, NameParseDateTimeBestEffortOrZero, ConvertFromStringExceptionMode::Zero, ConvertFromStringParsingMode::BestEffort>;
using FunctionParseDateTimeBestEffortOrNull = FunctionConvertFromString<
    DataTypeDateTime, NameParseDateTimeBestEffortOrNull, ConvertFromStringExceptionMode::Null, ConvertFromStringParsingMode::BestEffort>;

using FunctionParseDateTimeBestEffortUS = FunctionConvertFromString<
    DataTypeDateTime, NameParseDateTimeBestEffortUS, ConvertFromStringExceptionMode::Throw, ConvertFromStringParsingMode::BestEffortUS>;
using FunctionParseDateTimeBestEffortUSOrZero = FunctionConvertFromString<
    DataTypeDateTime, NameParseDateTimeBestEffortUSOrZero, ConvertFromStringExceptionMode::Zero, ConvertFromStringParsingMode::BestEffortUS>;
using FunctionParseDateTimeBestEffortUSOrNull = FunctionConvertFromString<
    DataTypeDateTime, NameParseDateTimeBestEffortUSOrNull, ConvertFromStringExceptionMode::Null, ConvertFromStringParsingMode::BestEffortUS>;

using FunctionParseDateTime32BestEffort = FunctionConvertFromString<
    DataTypeDateTime, NameParseDateTime32BestEffort, ConvertFromStringExceptionMode::Throw, ConvertFromStringParsingMode::BestEffort>;
using FunctionParseDateTime32BestEffortOrZero = FunctionConvertFromString<
    DataTypeDateTime, NameParseDateTime32BestEffortOrZero, ConvertFromStringExceptionMode::Zero, ConvertFromStringParsingMode::BestEffort>;
using FunctionParseDateTime32BestEffortOrNull = FunctionConvertFromString<
    DataTypeDateTime, NameParseDateTime32BestEffortOrNull, ConvertFromStringExceptionMode::Null, ConvertFromStringParsingMode::BestEffort>;

using FunctionParseDateTime64BestEffort = FunctionConvertFromString<
    DataTypeDateTime64, NameParseDateTime64BestEffort, ConvertFromStringExceptionMode::Throw, ConvertFromStringParsingMode::BestEffort>;
using FunctionParseDateTime64BestEffortOrZero = FunctionConvertFromString<
    DataTypeDateTime64, NameParseDateTime64BestEffortOrZero, ConvertFromStringExceptionMode::Zero, ConvertFromStringParsingMode::BestEffort>;
using FunctionParseDateTime64BestEffortOrNull = FunctionConvertFromString<
    DataTypeDateTime64, NameParseDateTime64BestEffortOrNull, ConvertFromStringExceptionMode::Null, ConvertFromStringParsingMode::BestEffort>;

using FunctionParseDateTime64BestEffortUS = FunctionConvertFromString<
    DataTypeDateTime64, NameParseDateTime64BestEffortUS, ConvertFromStringExceptionMode::Throw, ConvertFromStringParsingMode::BestEffortUS>;
using FunctionParseDateTime64BestEffortUSOrZero = FunctionConvertFromString<
    DataTypeDateTime64, NameParseDateTime64BestEffortUSOrZero, ConvertFromStringExceptionMode::Zero, ConvertFromStringParsingMode::BestEffortUS>;
using FunctionParseDateTime64BestEffortUSOrNull = FunctionConvertFromString<
    DataTypeDateTime64, NameParseDateTime64BestEffortUSOrNull, ConvertFromStringExceptionMode::Null, ConvertFromStringParsingMode::BestEffortUS>;


class ExecutableFunctionCast final : public IExecutableFunction
{
public:
    using WrapperType = std::function<ColumnPtr(ColumnsWithTypeAndName &, const DataTypePtr &, const ColumnNullable *, size_t)>;

    explicit ExecutableFunctionCast(
            WrapperType && wrapper_function_, const char * name_, std::optional<CastDiagnostic> diagnostic_)
            : wrapper_function(std::move(wrapper_function_)), name(name_), diagnostic(std::move(diagnostic_)) {}

    String getName() const override { return name; }

protected:
    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        /// drop second argument, pass others
        ColumnsWithTypeAndName new_arguments{arguments.front()};
        if (arguments.size() > 2)
            new_arguments.insert(std::end(new_arguments), std::next(std::begin(arguments), 2), std::end(arguments));

        try
        {
            return wrapper_function(new_arguments, result_type, nullptr, input_rows_count);
        }
        catch (Exception & e)
        {
            if (diagnostic)
                e.addMessage("while converting source column " + backQuoteIfNeed(diagnostic->column_from) +
                             " to destination column " + backQuoteIfNeed(diagnostic->column_to));
            throw;
        }
    }

    bool useDefaultImplementationForNulls() const override { return false; }
    /// A NULL input converts to NULL only when the target is Nullable; otherwise the conversion
    /// throws rather than returning a NULL, so it must not be treated as propagating.
    bool isNullPropagating(const DataTypePtr & result_type) const override { return isNullableOrLowCardinalityNullable(result_type); }
    /// CAST(Nothing, T) -> T
    bool useDefaultImplementationForNothing() const override { return false; }
    bool useDefaultImplementationForConstants() const override { return true; }
    bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }

private:
    WrapperType wrapper_function;
    const char * name;
    std::optional<CastDiagnostic> diagnostic;
};


struct FunctionCastName
{
    static constexpr auto name = "CAST";
};

class FunctionCast final : public IFunctionBase
{
public:
    using MonotonicityForRange = std::function<Monotonicity(const IDataType &, const Field &, const Field &)>;
    using WrapperType = std::function<ColumnPtr(ColumnsWithTypeAndName &, const DataTypePtr &, const ColumnNullable *, size_t)>;

    FunctionCast(const FunctionConvertSettings & settings_
            , const char * cast_name_
            , MonotonicityForRange && monotonicity_for_range_
            , const DataTypes & argument_types_
            , const DataTypePtr & return_type_
            , std::optional<CastDiagnostic> diagnostic_
            , CastType cast_type_
            , bool nulls_from_source_only_)
        : settings(settings_)
        , cast_name(cast_name_)
        , monotonicity_for_range(std::move(monotonicity_for_range_))
        , argument_types(argument_types_)
        , return_type(return_type_)
        , diagnostic(std::move(diagnostic_))
        , cast_type(cast_type_)
        , nulls_from_source_only(nulls_from_source_only_)
    {
    }

    const DataTypes & getArgumentTypes() const override { return argument_types; }
    const DataTypePtr & getResultType() const override { return return_type; }

    ExecutableFunctionPtr prepare(const ColumnsWithTypeAndName & /*sample_columns*/) const override;

    String getName() const override { return cast_name; }

    void updateHash(SipHash & hash) const override
    {
        settings.updateHash(hash);
        hash.update(nulls_from_source_only);
    }

    bool isIdempotent(const ColumnsWithTypeAndName & /*sample_columns*/) const override
    {
        return cast_type == CastType::nonAccurate && !hasRuntimeTypedType(argument_types[0]) && !hasRuntimeTypedType(return_type);
    }

    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    bool hasInformationAboutMonotonicity() const override
    {
        return static_cast<bool>(monotonicity_for_range);
    }

    Monotonicity getMonotonicityForRange(const IDataType & type, const Field & left, const Field & right) const override
    {
        return monotonicity_for_range(type, left, right);
    }

#if USE_EMBEDDED_COMPILER
    ColumnNumbers getArgumentsThatDontParticipateInCompilation(const DataTypes & /*types*/) const override { return {1}; }

    bool isCompilable() const override;
    llvm::Value * compile(llvm::IRBuilderBase & builder, const ValuesWithType & arguments) const override;
#endif

private:
    const FunctionConvertSettings settings;

    const char * cast_name;
    MonotonicityForRange monotonicity_for_range;

    DataTypes argument_types;
    DataTypePtr return_type;

    std::optional<CastDiagnostic> diagnostic;
    CastType cast_type;
    bool nulls_from_source_only;

    static WrapperType createFunctionAdaptor(FunctionPtr function, const DataTypePtr & from_type)
    {
        auto function_adaptor = std::make_unique<FunctionToOverloadResolverAdaptor>(function)->build({ColumnWithTypeAndName{nullptr, from_type, ""}});

        return [function_adaptor](
                   ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable *, size_t input_rows_count)
        { return function_adaptor->execute(arguments, result_type, input_rows_count, /* dry_run = */ false); };
    }

    /// `adaptor` of `function`, which converts the nested column of a `Nullable` source with its null map when `skips_source_nulls`:
    /// the conversion can throw on a value, and the value under a NULL is any value.
    template <typename Function>
    static WrapperType createConvertFunctionAdaptor(std::shared_ptr<Function> function, WrapperType adaptor, bool skips_source_nulls)
    {
        if (!skips_source_nulls)
            return adaptor;

        return [adaptor, function](ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable * nullable_source, size_t input_rows_count) -> ColumnPtr
        {
            if (nullable_source)
            {
                if (auto null_map = nullable_source->tryGetNullMapData())
                    return function->executeNestedOfNullable(arguments, result_type, input_rows_count, null_map->data());
            }
            return adaptor(arguments, result_type, nullable_source, input_rows_count);
        };
    }

    static WrapperType createToNullableColumnWrapper()
    {
        return [] (ColumnsWithTypeAndName &, const DataTypePtr & result_type, const ColumnNullable *, size_t input_rows_count)
        {
            ColumnPtr res = result_type->createColumn();
            ColumnUInt8::Ptr col_null_map_to = ColumnUInt8::create(input_rows_count, true);
            return ColumnNullable::create(res->cloneResized(input_rows_count), std::move(col_null_map_to));
        };
    }

    template <typename ToDataType>
    WrapperType createWrapper(const DataTypePtr & from_type, const ToDataType * to_type, bool requested_result_is_nullable) const;

    /// Parses text with the text serialization of the result type. `requested_result_is_nullable` parses into
    /// a `Nullable` result, in which `accurateCastOrNull` turns malformed input into NULL; otherwise it
    /// throws.
    WrapperType createStringParsingWrapper(bool requested_result_is_nullable) const;

    WrapperType createUInt8ToBoolWrapper(const DataTypePtr & from_type, const DataTypePtr & to_type) const;

    WrapperType createStringWrapper(const DataTypePtr & from_type) const;

    WrapperType createFixedStringWrapper(const DataTypePtr & from_type, size_t N, bool requested_result_is_nullable) const;


    WrapperType createIntervalWrapper(const DataTypePtr & from_type, IntervalKind kind) const;

    template <typename ToDataType>
    requires IsDataTypeDecimal<ToDataType>
    WrapperType createDecimalWrapper(const DataTypePtr & from_type, const ToDataType * to_type, bool requested_result_is_nullable) const;

    WrapperType createAggregateFunctionWrapper(
        const DataTypePtr & from_type_untyped, const DataTypeAggregateFunction * to_type, bool requested_result_is_nullable) const;

    WrapperType createArrayWrapper(const DataTypePtr & from_type_untyped, const DataTypeArray & to_type) const;

    using ElementWrappers = VectorWithMemoryTracking<WrapperType>;

    ElementWrappers getElementWrappers(const DataTypes & from_element_types, const DataTypes & to_element_types) const;

    WrapperType createTupleWrapper(const DataTypePtr & from_type_untyped, const DataTypeTuple * to_type, bool requested_result_is_nullable) const;

    WrapperType createQBitWrapper(const DataTypePtr & from_type_untyped, const DataTypeQBit & to_type, bool requested_result_is_nullable) const;

    template <typename FloatType>
    static ColumnPtr convertArrayToQBit(
        ColumnsWithTypeAndName & arguments,
        const DataTypePtr &,
        const ColumnNullable * nullable_source,
        size_t n,
        size_t size,
        size_t stride);

    template <typename T>
    WrapperType createArrayToQBitWrapper(const DataTypeArray & from_array_type, const DataTypeQBit & to_qbit_type, bool reports_failures) const;

    template <typename FloatType>
    static ColumnPtr convertQBitToArray(ColumnsWithTypeAndName & arguments, const ColumnNullable * nullable_source, size_t dimension, size_t stride);

    template <typename T>
    WrapperType createQBitToArrayWrapper(const DataTypeQBit & from_qbit_type, const DataTypeArray & to_type) const;

    /// CAST between two QBit types. Keeps the dimension; may change the element type and/or the stride.
    WrapperType createQBitToQBitWrapper(const DataTypeQBit & from_qbit_type, const DataTypeQBit & to_qbit_type, bool reports_failures) const;

    /// Repack a QBit into a different stride and/or between the Float32/BFloat16 pair as a pure byte operation on the
    /// bit-plane FixedStrings, without reconstructing the vector through floats (see the definition).
    static ColumnPtr repackQBit(
        const ColumnQBit & src, size_t from_element_size, size_t to_element_size, size_t dimension, size_t from_stride, size_t to_stride);

    /// The case of: tuple([key1, key2, ..., key_n], [value1, value2, ..., value_n])
    WrapperType createTupleToMapWrapper(const DataTypes & from_kv_types, const DataTypes & to_kv_types) const;

    WrapperType createMapToMapWrapper(const DataTypes & from_kv_types, const DataTypes & to_kv_types) const;

    /// The case of: [(key1, value1), (key2, value2), ...]
    WrapperType createArrayToMapWrapper(const DataTypes & from_kv_types, const DataTypes & to_kv_types) const;

    WrapperType createMapWrapper(const DataTypePtr & from_type_untyped, const DataTypeMap * to_type) const;

    WrapperType createObjectWrapper(const DataTypePtr & from_type, const DataTypeObject * to_object, bool requested_result_is_nullable) const;

    WrapperType createVariantToVariantWrapper(const DataTypeVariant & from_variant, const DataTypeVariant & to_variant) const;

    /// Create wrapper only if we support this conversion. `report_failures_as_null` is as in
    /// `prepareUnpackDictionaries`.
    WrapperType createWrapperIfCanConvert(const DataTypePtr & from, const DataTypePtr & to, bool report_failures_as_null) const;

    WrapperType createVariantToColumnWrapper(const DataTypeVariant & from_variant, const DataTypePtr & to_type, bool report_failures_as_null) const;

    static ColumnPtr createVariantFromDescriptorsAndOneNonEmptyVariant(const DataTypes & variant_types, const ColumnPtr & discriminators, const ColumnPtr & variant, ColumnVariant::Discriminator variant_discr);

    WrapperType createStringToVariantWrapper() const;

    WrapperType createColumnToVariantWrapper(const DataTypePtr & from_type, const DataTypeVariant & to_variant) const;

    /// Wrapper for conversion to/from Variant type. `report_failures_as_null` is as in
    /// `prepareUnpackDictionaries`.
    WrapperType createVariantWrapper(const DataTypePtr & from_type, const DataTypePtr & to_type, bool report_failures_as_null) const;

    WrapperType createDynamicToColumnWrapper(const DataTypePtr &, bool report_failures_as_null) const;

    WrapperType createStringToDynamicThroughParsingWrapper() const;

    WrapperType createVariantToDynamicWrapper(const DataTypeVariant & from_variant_type, const DataTypeDynamic & dynamic_type) const;

    WrapperType createColumnToDynamicWrapper(const DataTypePtr & from_type, const DataTypeDynamic & dynamic_type) const;

    WrapperType createDynamicToDynamicWrapper(const DataTypeDynamic & from_dynamic, const DataTypeDynamic & to_dynamic) const;

    /// Wrapper for conversion to/from Dynamic type. `report_failures_as_null` is as in
    /// `prepareUnpackDictionaries`.
    WrapperType createDynamicWrapper(const DataTypePtr & from_type, const DataTypePtr & to_type, bool report_failures_as_null) const;

    template <typename FieldType>
    WrapperType createEnumWrapper(const DataTypePtr & from_type, const DataTypeEnum<FieldType> * to_type, bool requested_result_is_nullable) const;

    template <typename EnumTypeFrom, typename EnumTypeTo>
    void checkEnumToEnumConversion(const EnumTypeFrom * from_type, const EnumTypeTo * to_type) const;

    template <typename ColumnStringType, typename EnumType>
    WrapperType createStringToEnumWrapper(bool requested_result_is_nullable) const;

    template <typename ColumnNumberType, typename EnumType>
    WrapperType createNumberToEnumWrapper(bool requested_result_is_nullable) const;

    template <typename EnumType>
    WrapperType createEnumToStringWrapper() const;

    static WrapperType createIdentityWrapper(const DataTypePtr &)
    {
        return [] (ColumnsWithTypeAndName & arguments, const DataTypePtr &, const ColumnNullable *, size_t /*input_rows_count*/)
        {
            return arguments.front().column;
        };
    }

    static WrapperType createNothingWrapper(const IDataType * to_type)
    {
        ColumnPtr res = to_type->createColumnConstWithDefaultValue(1);
        return [res] (ColumnsWithTypeAndName &, const DataTypePtr &, const ColumnNullable *, size_t input_rows_count)
        {
            /// Column of Nothing type is trivially convertible to any other column
            return res->cloneResized(input_rows_count)->convertToFullColumnIfConst();
        };
    }

    /// `report_failures_as_null` asks the conversion to report a value that it cannot convert as NULL in a
    /// nullable result, even when `to_type` cannot hold NULL. Under `accurateCastOrNull`, a tuple asks this
    /// of the conversions of its elements and takes the NULLs out into its own null map (see
    /// `createTupleWrapper`). The elements of an array or a map could not keep such NULLs, so their
    /// conversions are not asked and convert strictly.
    /// With `result_nulls_from_source_only`, a Nullable `to_type` holds only the NULLs of `from_type`: any
    /// other value converts as for the non-Nullable type. Only the outermost conversion is asked this.
    WrapperType prepareUnpackDictionaries(
        const DataTypePtr & from_type,
        const DataTypePtr & to_type,
        bool report_failures_as_null = false,
        bool result_nulls_from_source_only = false) const;

    WrapperType prepareRemoveNullable(
        const DataTypePtr & from_type,
        const DataTypePtr & to_type,
        bool skip_not_null_check,
        bool report_failures_as_null,
        bool result_nulls_from_source_only) const;

    /// `from_type` and `to_type` have their outer `Nullable` wrappers removed.
    /// `requested_result_is_nullable` includes declared nullable targets and intermediate
    /// `accurateCastOrNull` results that use NULL to report conversion failures.
    WrapperType prepareImpl(const DataTypePtr & from_type, const DataTypePtr & to_type, bool requested_result_is_nullable) const;
};

}


/// `context` may be nullptr.
FunctionConvertSettingsPtr createFunctionConvertSettings(
    const ContextPtr & context,
    FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior,
    const InternalCastSettings & internal_settings = {});

FunctionBasePtr createFunctionBaseCast(
    const FunctionConvertSettingsPtr & settings,
    const char * name,
    const ColumnsWithTypeAndName & arguments,
    const DataTypePtr & return_type,
    const std::optional<CastDiagnostic> & diagnostic,
    CastType cast_type,
    bool nulls_from_source_only);

}
