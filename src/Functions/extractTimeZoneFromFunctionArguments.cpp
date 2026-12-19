#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/TypeTree.h>
#include <Functions/CastOverloadResolver.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/extractTimeZoneFromFunctionArguments.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/StringUtils.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <optional>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}


std::string extractTimeZoneNameFromColumn(const IColumn * column, const String & column_name)
{
    /// The name can arrive wrapped, e.g. from `now(toLowCardinality('UTC'))`. The column is absent
    /// when the argument is not a constant, and the check below reports that.
    const auto full_column = column ? column->convertToFullColumnIfLowCardinality() : nullptr;
    /// The callers that validate this argument - `now`, `now64`, `toTimezone` and the shared
    /// date/time helpers - accept `String` or `FixedString`, so accept both here as well.
    const ColumnConst * time_zone_column = full_column ? checkAndGetColumnConstStringOrFixedString(full_column.get()) : nullptr;

    if (!time_zone_column)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                        "Illegal column {} of time zone argument of function, must be a constant string",
                        column_name);

    return time_zone_column->getValue<String>();
}


std::string extractTimeZoneNameFromFunctionArguments(const ColumnsWithTypeAndName & arguments, size_t time_zone_arg_num, size_t datetime_arg_num, bool allow_nonconst_timezone_arguments)
{
    /// Explicit time zone may be passed in last argument.
    if ((arguments.size() == time_zone_arg_num + 1)
       && (!allow_nonconst_timezone_arguments || arguments[time_zone_arg_num].column))
    {
        return extractTimeZoneNameFromColumn(arguments[time_zone_arg_num].column.get(), arguments[time_zone_arg_num].name);
    }

    if (arguments.size() <= datetime_arg_num)
        return {};

    const auto & dt_arg = arguments[datetime_arg_num].type.get();
    /// If time zone is attached to an argument of type DateTime.
    if (const auto * type = checkAndGetDataType<DataTypeDateTime>(dt_arg))
        return type->hasExplicitTimeZone() ? type->getTimeZone().getTimeZone() : std::string();
    if (const auto * type = checkAndGetDataType<DataTypeDateTime64>(dt_arg))
        return type->hasExplicitTimeZone() ? type->getTimeZone().getTimeZone() : std::string();

    return {};
}

const DateLUTImpl & extractTimeZoneFromFunctionArguments(const ColumnsWithTypeAndName & arguments, size_t time_zone_arg_num, size_t datetime_arg_num)
{
    if (arguments.size() == time_zone_arg_num + 1)
    {
        std::string time_zone = extractTimeZoneNameFromColumn(arguments[time_zone_arg_num].column.get(), arguments[time_zone_arg_num].name);
        if (time_zone.empty())
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Provided time zone must be non-empty and be a valid time zone");
        return DateLUT::instance(time_zone);
    }

    if (arguments.size() <= datetime_arg_num)
        return DateLUT::instance();

    const auto & dt_arg = arguments[datetime_arg_num].type.get();
    /// If time zone is attached to an argument of type DateTime.
    if (const auto * type = checkAndGetDataType<DataTypeDateTime>(dt_arg))
        return type->getTimeZone();
    if (const auto * type = checkAndGetDataType<DataTypeDateTime64>(dt_arg))
        return type->getTimeZone();

    return DateLUT::instance();
}

bool isTimeZoneWithFixedOffset(std::string_view time_zone)
{
    /// The `Etc` area of the time zone database holds UTC and the zones with a whole number of hours of offset from it,
    /// and `Fixed/UTC+hh:mm:ss` is a fixed offset by its name.
    if (time_zone.starts_with("Etc/") || time_zone.starts_with("Fixed/UTC"))
        return true;

    /// The other names of UTC.
    static constexpr std::string_view names[] = {"UTC", "UCT", "GMT", "GMT0", "GMT+0", "GMT-0", "Greenwich", "Universal", "Zulu"};
    return std::ranges::contains(names, time_zone);
}

FunctionStability getStabilityOfTimeZoneFromFunctionArguments(
    const ColumnsWithTypeAndName & arguments, size_t time_zone_arg_num, size_t datetime_arg_num)
{
    std::string time_zone;

    if (arguments.size() == time_zone_arg_num + 1)
    {
        const auto & column = arguments[time_zone_arg_num].column;

        /// A time zone that is not a constant can be any time zone.
        if (!column || !isColumnConst(*column))
            return FunctionStability::DependsOnTimeZoneRules;

        /// The constant can be `Nullable` or `LowCardinality`.
        const Field value = assert_cast<const ColumnConst &>(*column).getField();

        /// With a constant `NULL` time zone the result is `NULL` for every row: the functions propagate it.
        if (value.isNull())
            return FunctionStability::Stable;

        if (value.getType() != Field::Types::String)
            return FunctionStability::DependsOnTimeZoneRules;

        time_zone = value.safeGet<String>();
    }
    else if (arguments.size() > datetime_arg_num)
    {
        /// The functions get the type without these wrappers, but the arguments of a node of an expression have them.
        const auto type = removeNullable(removeLowCardinality(arguments[datetime_arg_num].type));
        if (const auto * type_with_time_zone = dynamic_cast<const TimezoneMixin *>(type.get());
            type_with_time_zone && type_with_time_zone->hasExplicitTimeZone())
            time_zone = type_with_time_zone->getTimeZone().getTimeZone();
    }

    if (time_zone.empty())
        return FunctionStability::DependsOnDefaultTimeZone;

    return isTimeZoneWithFixedOffset(time_zone) ? FunctionStability::Stable : FunctionStability::DependsOnTimeZoneRules;
}

FunctionStability getStabilityOfDateTimeFunction(
    const ColumnsWithTypeAndName & arguments, size_t time_zone_arg_num, size_t datetime_arg_num, bool uses_time_zone_for_dates)
{
    if (arguments.size() > datetime_arg_num)
    {
        const auto type = removeNullable(removeLowCardinality(arguments[datetime_arg_num].type));

        if (isInterval(type))
            return FunctionStability::Stable;

        /// A calendar function of a date gives the same result in every time zone, even with an explicit time zone
        /// argument: it is only validated then (as in `toStartOfInterval` and `dateTrunc` that round a date to a date).
        if (isDateOrDate32(type) && !uses_time_zone_for_dates)
            return FunctionStability::Stable;
    }

    return getStabilityOfTimeZoneFromFunctionArguments(arguments, time_zone_arg_num, datetime_arg_num);
}

namespace
{

/// The stability of the time zone of a type that is a point in time.
FunctionStability getStabilityOfTimeZoneOfType(const IDataType & type)
{
    const auto * type_with_time_zone = dynamic_cast<const TimezoneMixin *>(&type);
    if (!type_with_time_zone || !type_with_time_zone->hasExplicitTimeZone())
        return FunctionStability::DependsOnDefaultTimeZone;

    return isTimeZoneWithFixedOffset(type_with_time_zone->getTimeZone().getTimeZone())
        ? FunctionStability::Stable
        : FunctionStability::DependsOnTimeZoneRules;
}

/// The least stable time zone of the points in time inside a type: its values are written and read as text with them.
/// A `Dynamic` and the dynamic paths of a `JSON` have no declared children: they can hold a point in time without
/// a time zone, which is written in the default time zone, as for a `Dynamic` at the top (see `getStabilityOfConversionImpl`).
FunctionStability getStabilityOfTimeZonesInTypeTree(const IDataType & type)
{
    FunctionStability res = FunctionStability::Stable;
    forEachInTypeTree(type, [&](const IDataType & nested)
    {
        if (isDateTimeOrDateTime64(nested))
            res |= getStabilityOfTimeZoneOfType(nested);
        else if (isDynamic(nested) || isObject(nested))
            res |= FunctionStability::DependsOnDefaultTimeZone;
    });
    return res;
}

/// Whether the text of a value of the type, written by its serialization, depends on the session `FormatSettings`:
/// `date_time_output_format` for a point in time, the precision and the decimal point of a floating point number
/// or a `Decimal`, the representation of a `Bool` or of another type with a custom serialization, and the
/// `output_format_json_*` settings for a `JSON`.
/// A `Dynamic` is not counted: a cast of a path of a `JSON` to `String`, such as `json.a::String`, is the documented
/// way to build a skip index on it, and the nested conversion normalizes the presentation settings
/// (see `FunctionConvertSettings::normalizeNestedConversionFormatSettings`).
bool isTextOfTypeDependentOnFormatSettings(const IDataType & type)
{
    const WhichDataType which(type);
    return type.getCustomSerialization() || which.isDateTime() || which.isDateTime64() || which.isFloat() || which.isDecimal()
        || which.isObject();
}

/// Whether `toString` and `CAST` to `String` write a value of the type with the session `FormatSettings`. The types
/// without a dedicated conversion, such as `Array`, `Tuple` or `Map`, and the types with a custom serialization,
/// such as `Bool`, are written by their serialization: a value depends on the settings if any of its parts does.
/// A scalar type with a dedicated conversion, such as a `DateTime` or a `Float64`, is written without them.
bool isWrittenWithFormatSettings(const IDataType & type)
{
    if (type.getCustomSerialization())
        return true;

    const WhichDataType which(type);
    if (which.isNumber() || which.isDateOrDate32() || which.isDateTime()
        || which.isDateTime64() || which.isTime() || which.isTime64() || which.isStringOrFixedString() || which.isEnum()
        || which.isUUID() || which.isIPv4() || which.isIPv6() || which.isInterval())
        return false;

    return anyInTypeTree(type, isTextOfTypeDependentOnFormatSettings);
}

/// The dependency of a conversion on the settings that `FunctionConvertSettings` takes from the session and that change
/// the result for a valid value: `cast_string_to_date_time_mode` chooses the parser of a text into a point in time,
/// `date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands` changes the text of a `DateTime64`
/// and of a `Time64`, and the `FormatSettings` change the text of the types written by their serialization.
/// Only `CAST` and the conversion functions such as `toDateTime` and `toString` use them: `parseDateTimeBestEffort`,
/// `toDateTimeOrNull` and the like have a fixed parser.
FunctionStability getSettingsDependencyOfConversion(const IDataType & from, ConversionTarget target)
{
    switch (target)
    {
        case ConversionTarget::DateTime:
        case ConversionTarget::UnixTimestamp:
            return isStringOrFixedString(from) ? FunctionStability::DependsOnConfiguration : FunctionStability::Stable;

        case ConversionTarget::Text:
            return isDateTime64(from) || isTime64(from) || isWrittenWithFormatSettings(from) ? FunctionStability::DependsOnConfiguration
                                                                                             : FunctionStability::Stable;

        case ConversionTarget::Date:
        case ConversionTarget::Time:
        case ConversionTarget::Other:
            return FunctionStability::Stable;
    }
}

/// The part of `getStabilityOfConversionImpl` for a type that is not a `Variant` or a `Dynamic`, which depends on the time zone.
FunctionStability getStabilityOfTimeZoneOfConversion(
    const IDataType & from_type, ConversionTarget target, std::optional<FunctionStability> target_time_zone)
{
    const IDataType & from = from_type;

    const bool from_is_date_time = isDateTimeOrDateTime64(from);
    const auto time_zone_for_date_time = [&] { return target_time_zone ? *target_time_zone : getStabilityOfTimeZoneOfType(from); };
    const auto time_zone_for_others = target_time_zone.value_or(FunctionStability::DependsOnDefaultTimeZone);

    switch (target)
    {
        case ConversionTarget::DateTime:
        case ConversionTarget::UnixTimestamp:
            /// A point in time and a number of seconds are the same in every time zone,
            /// and a date, a time of day or a text is taken in the time zone of the conversion.
            if (from_is_date_time || isNumber(from))
                return FunctionStability::Stable;
            /// Except that the number of seconds of a date is the number of days multiplied by 86400,
            /// as `toUnixTimestamp` calculates it, without a time zone.
            if (target == ConversionTarget::UnixTimestamp && isDateOrDate32(from))
                return FunctionStability::Stable;
            return time_zone_for_others;

        case ConversionTarget::Date:
            if (isDateOrDate32(from) || isStringOrFixedString(from))
                return FunctionStability::Stable;
            if (from_is_date_time)
                return time_zone_for_date_time();
            /// A small number is a number of days. A larger one can be a number of seconds, which is a point in time.
            if (isUInt8(from) || isUInt16(from) || isInt8(from) || isInt16(from))
                return FunctionStability::Stable;
            return time_zone_for_others;

        case ConversionTarget::Time:
            return from_is_date_time ? time_zone_for_date_time() : FunctionStability::Stable;

        case ConversionTarget::Text:
            if (from_is_date_time)
                return time_zone_for_date_time();
            return getStabilityOfTimeZonesInTypeTree(from);

        case ConversionTarget::Other:
            return FunctionStability::Stable;
    }
}

/// Whether a text is a date or a date with time in the format `YYYY-MM-DD[ hh:mm:ss[.f...]]`, which every mode of
/// `cast_string_to_date_time_mode` parses in the same way.
bool isTextOfDateTimeInCanonicalFormat(std::string_view text)
{
    auto is_digits = [&](size_t begin, size_t end)
    {
        for (size_t i = begin; i < end; ++i)
            if (!isNumericASCII(text[i]))
                return false;
        return true;
    };

    if (text.size() < 10 || !is_digits(0, 4) || text[4] != '-' || !is_digits(5, 7) || text[7] != '-' || !is_digits(8, 10))
        return false;
    if (text.size() == 10)
        return true;

    if (text.size() < 19 || text[10] != ' ' || !is_digits(11, 13) || text[13] != ':' || !is_digits(14, 16) || text[16] != ':'
        || !is_digits(17, 19))
        return false;
    if (text.size() == 19)
        return true;

    return text.size() > 20 && text[19] == '.' && is_digits(20, text.size());
}

/// Whether the argument is a constant text of a date or a date with time, see `isTextOfDateTimeInCanonicalFormat`.
bool isConstantTextOfDateTimeInCanonicalFormat(const ColumnWithTypeAndName & argument)
{
    if (!argument.column || !isColumnConst(*argument.column) || !isString(removeNullable(removeLowCardinality(argument.type))))
        return false;

    const Field value = assert_cast<const ColumnConst &>(*argument.column).getField();
    return value.getType() == Field::Types::String && isTextOfDateTimeInCanonicalFormat(value.safeGet<String>());
}

/// `target_time_zone` is the stability of the time zone that is specified for the conversion: by the argument of a function
/// or by the type of the result. Without it, a point in time is converted in its own time zone, and anything else
/// in the default one. `uses_cast_settings` tells if the conversion depends on the settings of `CAST`,
/// see `getSettingsDependencyOfConversion`.
FunctionStability getStabilityOfConversionImpl(
    const DataTypePtr & from_type, ConversionTarget target, std::optional<FunctionStability> target_time_zone, bool uses_cast_settings)
{
    const auto from = removeNullable(removeLowCardinality(from_type));

    /// A value of a `Variant` is converted by the conversion for its alternative.
    if (const auto * from_variant = typeid_cast<const DataTypeVariant *>(from.get()))
    {
        FunctionStability res = FunctionStability::Stable;
        for (const auto & alternative : from_variant->getVariants())
            res |= getStabilityOfConversionImpl(alternative, target, target_time_zone, uses_cast_settings);
        return res;
    }

    /// A `Dynamic` can hold a value of any type: a point in time without a time zone or a text are the least stable cases.
    /// A text parsed into a point in time depends on `cast_string_to_date_time_mode`. The text of a `Dynamic` is not
    /// counted as dependent on the `FormatSettings`, see `isTextOfTypeDependentOnFormatSettings`.
    if (isDynamic(from))
        return getStabilityOfConversionImpl(make_intrusive<DataTypeDateTime>(), target, target_time_zone, uses_cast_settings)
            | getStabilityOfConversionImpl(make_intrusive<DataTypeString>(), target, target_time_zone, uses_cast_settings);

    const FunctionStability settings_dependency
        = uses_cast_settings ? getSettingsDependencyOfConversion(*from, target) : FunctionStability::Stable;
    return settings_dependency | getStabilityOfTimeZoneOfConversion(*from, target, target_time_zone);
}

}

FunctionStability getStabilityOfConversionFunction(const ColumnsWithTypeAndName & arguments, ConversionTarget target, bool uses_cast_settings)
{
    if (target == ConversionTarget::Other)
        return FunctionStability::Stable;

    /// For any arguments: there is a type that is converted in the default time zone,
    /// and with the settings of `CAST`, there is a text that is parsed or written with them.
    if (arguments.empty())
    {
        const bool depends_on_cast_settings = uses_cast_settings
            && (target == ConversionTarget::DateTime || target == ConversionTarget::UnixTimestamp || target == ConversionTarget::Text);
        return depends_on_cast_settings ? FunctionStability::DependsOnConfiguration : FunctionStability::DependsOnDefaultTimeZone;
    }

    /// The text of a constant can be parsed in the same way with any settings.
    if (uses_cast_settings && isConstantTextOfDateTimeInCanonicalFormat(arguments.front()))
        uses_cast_settings = false;

    std::optional<FunctionStability> time_zone_argument;
    if (arguments.size() > 1 && isStringOrFixedString(removeNullable(removeLowCardinality(arguments.back().type))))
        time_zone_argument = getStabilityOfTimeZoneFromFunctionArguments(arguments, arguments.size() - 1, arguments.size());

    return getStabilityOfConversionImpl(arguments.front().type, target, time_zone_argument, uses_cast_settings);
}

FunctionStability getStabilityOfTextOfArguments(const ColumnsWithTypeAndName & arguments)
{
    if (arguments.empty())
        return getStabilityOfConversionFunction({}, ConversionTarget::Text, /*uses_cast_settings=*/ false);

    FunctionStability res = FunctionStability::Stable;
    for (const auto & argument : arguments)
        res |= getStabilityOfConversionFunction({argument}, ConversionTarget::Text, /*uses_cast_settings=*/ false);
    return res;
}

FunctionStability getStabilityOfConversion(const DataTypePtr & from_type, const DataTypePtr & to_type)
{
    const auto from = removeNullable(removeLowCardinality(from_type));
    const auto to = removeNullable(removeLowCardinality(to_type));

    const auto * from_variant = typeid_cast<const DataTypeVariant *>(from.get());
    const auto * to_variant = typeid_cast<const DataTypeVariant *>(to.get());

    /// `CAST` between two `Variant` types only extends the set of alternatives: it keeps every value in its alternative
    /// and renumbers the discriminators (see `FunctionCast::createVariantToVariantWrapper`). Nothing is converted.
    if (from_variant && to_variant)
        return FunctionStability::Stable;

    /// `CAST` of a `Variant` to a `Dynamic` keeps every value in its type as well (see `FunctionCast::createVariantToDynamicWrapper`).
    /// A text is either kept as it is or parsed with the inference of its type, depending on `cast_string_to_dynamic_use_inference`
    /// and on the settings of the inference (see `FunctionCast::createColumnToDynamicWrapper`). The inference can give
    /// a `DateTime` without a time zone, which is parsed in the default time zone. A value of any other type, including
    /// a `Dynamic` with another limit of types, is kept in its type as well (see `FunctionCast::createDynamicToDynamicWrapper`).
    if (isDynamic(to))
    {
        if (isStringOrFixedString(from))
            return FunctionStability::DependsOnConfiguration | getStabilityOfTimeZonesInTypeTree(*to);
        return FunctionStability::Stable;
    }

    /// A value of a `Variant` is converted by the conversion for its alternative.
    if (from_variant)
    {
        FunctionStability res = FunctionStability::Stable;
        for (const auto & alternative : from_variant->getVariants())
            res |= getStabilityOfConversion(alternative, to);
        return res;
    }

    /// A value of a type that is an alternative of a `Variant` is put into it as it is, unless it is a text
    /// that is parsed with the inference of its type (see `FunctionCast::createColumnToVariantWrapper`), which depends
    /// on `cast_string_to_variant_use_inference` and on the settings of the inference. The text is parsed by the serialization
    /// of an alternative (see `FunctionCast::createStringToVariantWrapper`), which reads a point in time in its time zone.
    if (to_variant)
    {
        const bool is_alternative = to_variant->tryGetVariantDiscriminator(from->getName()).has_value();
        if (isStringOrFixedString(from) && (!is_alternative || to_variant->getVariants().size() > 1))
            return FunctionStability::DependsOnConfiguration | getStabilityOfTimeZonesInTypeTree(*to);
        if (is_alternative)
            return FunctionStability::Stable;

        FunctionStability res = FunctionStability::Stable;
        for (const auto & alternative : to_variant->getVariants())
            res |= getStabilityOfConversion(from, alternative);
        return res;
    }

    if (const auto * to_array = typeid_cast<const DataTypeArray *>(to.get()))
    {
        if (const auto * from_array = typeid_cast<const DataTypeArray *>(from.get()))
            return getStabilityOfConversion(from_array->getNestedType(), to_array->getNestedType());

        /// A `Map` is converted to an `Array` as its nested `Array(Tuple(K, V))` with an unnamed tuple, so the elements
        /// are matched by position, not by the names `keys` and `values` (see `FunctionCast::createArrayWrapper`).
        if (const auto * from_map = typeid_cast<const DataTypeMap *>(from.get()))
            return getStabilityOfConversion(from_map->getNestedTypeWithUnnamedTuple(), to);
    }

    if (const auto * to_map = typeid_cast<const DataTypeMap *>(to.get()))
    {
        /// The keys and the values are converted pairwise, also from an `Array(Tuple(K, V))` and a `Tuple(Array(K), Array(V))`
        /// (see `FunctionCast::createMapWrapper`).
        auto get_stability_of_keys_and_values = [&](const DataTypePtr & from_key, const DataTypePtr & from_value)
        {
            return getStabilityOfConversion(from_key, to_map->getKeyType()) | getStabilityOfConversion(from_value, to_map->getValueType());
        };

        if (const auto * from_map = typeid_cast<const DataTypeMap *>(from.get()))
            return get_stability_of_keys_and_values(from_map->getKeyType(), from_map->getValueType());

        if (const auto * from_array = typeid_cast<const DataTypeArray *>(from.get()))
            if (const auto * from_tuple = typeid_cast<const DataTypeTuple *>(from_array->getNestedType().get());
                from_tuple && from_tuple->getElements().size() == 2)
                return get_stability_of_keys_and_values(from_tuple->getElement(0), from_tuple->getElement(1));

        if (const auto * from_tuple = typeid_cast<const DataTypeTuple *>(from.get()); from_tuple && from_tuple->getElements().size() == 2)
        {
            const auto * from_keys = typeid_cast<const DataTypeArray *>(from_tuple->getElement(0).get());
            const auto * from_values = typeid_cast<const DataTypeArray *>(from_tuple->getElement(1).get());
            if (from_keys && from_values)
                return get_stability_of_keys_and_values(from_keys->getNestedType(), from_values->getNestedType());
        }
    }

    if (const auto * to_tuple = typeid_cast<const DataTypeTuple *>(to.get()))
    {
        /// The elements are matched as `CAST` matches them: by name for named tuples, otherwise by position.
        /// An element of the result without a counterpart is filled with the default value.
        const auto * from_tuple = typeid_cast<const DataTypeTuple *>(from.get());
        if (from_tuple)
        {
            if (const auto positions = tryGetTupleCastElementPositions(*from_tuple, *to_tuple))
            {
                FunctionStability res = FunctionStability::Stable;
                for (size_t i = 0; i < to_tuple->getElements().size(); ++i)
                    if ((*positions)[i])
                        res |= getStabilityOfConversion(from_tuple->getElement(*(*positions)[i]), to_tuple->getElement(i));
                return res;
            }
        }
    }

    if (isDateTimeOrDateTime64(to))
        return getStabilityOfConversionImpl(from, ConversionTarget::DateTime, getStabilityOfTimeZoneOfType(*to), /* uses_cast_settings */ true);
    if (isDateOrDate32(to))
        return getStabilityOfConversionImpl(from, ConversionTarget::Date, {}, /* uses_cast_settings */ true);
    if (isTime(to) || isTime64(to))
        return getStabilityOfConversionImpl(from, ConversionTarget::Time, {}, /* uses_cast_settings */ true);
    if (isStringOrFixedString(to))
        return getStabilityOfConversionImpl(from, ConversionTarget::Text, {}, /* uses_cast_settings */ true);

    /// A text is parsed into an `Array`, a `Tuple`, a `Map`, a `Dynamic` or a `Bool` by the serialization of the type,
    /// with the session `FormatSettings`, such as `date_time_input_format`, and the points in time inside the type are
    /// read in their time zones.
    if (isStringOrFixedString(from) && isWrittenWithFormatSettings(*to))
        return FunctionStability::DependsOnConfiguration | getStabilityOfTimeZonesInTypeTree(*to);

    /// A `Dynamic` cast to a type that is not handled above, such as an `Array`, a `Tuple` or a `Map`, is converted by
    /// the conversion of the type of its value (see `FunctionCast::createDynamicToColumnWrapper`): a text is parsed with
    /// the settings, and a point in time without a time zone is converted in the default time zone.
    /// As for the cast of a `Dynamic` to `String` (see `isTextOfTypeDependentOnFormatSettings`), the text of a `DateTime64`
    /// inside the value is not counted, so a cast of a path of a `JSON` to `Array(String)`, such as
    /// `INDEX idx json.tags::Array(String) TYPE bloom_filter`, is accepted.
    if (isDynamic(from) && !isDynamic(to))
        return getStabilityOfConversion(make_intrusive<DataTypeString>(), to) | getStabilityOfConversion(make_intrusive<DataTypeDateTime>(), to);

    /// A number, or a type whose structure differs from the source, such as a text that is parsed into an array:
    /// the points in time on both sides are written and read in their time zones. Between two points in time
    /// it is only a guess that errs on the side of caution.
    if (isNumber(to) || isNumber(from))
        return FunctionStability::Stable;
    return getStabilityOfTimeZonesInTypeTree(*from) | getStabilityOfTimeZonesInTypeTree(*to);
}

FunctionStability getStabilityOfConversion(const ColumnWithTypeAndName & from, const DataTypePtr & to_type)
{
    const auto to = removeNullable(removeLowCardinality(to_type));
    if (isDateTimeOrDateTime64(to) && isConstantTextOfDateTimeInCanonicalFormat(from))
        return getStabilityOfConversionImpl(from.type, ConversionTarget::DateTime, getStabilityOfTimeZoneOfType(*to), /* uses_cast_settings */ false);

    return getStabilityOfConversion(from.type, to_type);
}

}
