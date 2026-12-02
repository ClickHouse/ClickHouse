#pragma once

#include <Functions/FunctionsConversion.h>

/// The definitions of `FunctionCast::createWrapper` and `FunctionCast::createDecimalWrapper`, the
/// wrappers of `CAST` to each number, date and time, decimal, `UUID` and IP type. They are instantiated
/// in the `FunctionsConversion_wrap*.cpp` files, a few types each, because together they made
/// `FunctionsConversion.cpp` one of the slowest files to compile.

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_CONVERT_TYPE;
}

namespace detail
{

template <typename ToDataType>
FunctionCast::WrapperType FunctionCast::createWrapper(const DataTypePtr & from_type, const ToDataType * const to_type, bool requested_result_is_nullable) const
{
    TypeIndex from_type_index = from_type->getTypeId();
    WhichDataType which(from_type_index);
    TypeIndex to_type_index = to_type->getTypeId();
    WhichDataType to(to_type_index);
    bool can_apply_accurate_cast = (cast_type == CastType::accurate || cast_type == CastType::accurateOrNull)
        && (which.isInt() || which.isUInt() || which.isFloat());
    /// `Time` and `Time64` share the accurate temporal path: widening an exact `Time` value to
    /// `Time64(0)` must not change what `accurateCast` accepts.
    can_apply_accurate_cast |= (cast_type == CastType::accurate || cast_type == CastType::accurateOrNull)
        && which.isTimeOrTime64() && (to.isTime() || to.isDateOrDate32() || to.isDateTimeOrDateTime64());
    can_apply_accurate_cast |= (cast_type == CastType::accurate || cast_type == CastType::accurateOrNull)
        && ((to.isDateTime() && (which.isDateOrDate32() || which.isDateTime64()))
            || (to.isDate() && (which.isDate32() || which.isDateTime() || which.isDateTime64())));
    can_apply_accurate_cast |= cast_type == CastType::accurate && which.isStringOrFixedString() && to.isInteger();

    if (requested_result_is_nullable && (which.isString() || (cast_type == CastType::accurateOrNull && which.isFixedString())))
    {
        /// A text cast asked for a `Nullable` result reports parse failures as NULL, and a `FixedString` one
        /// does so only under `accurateCastOrNull`.
        FunctionPtr function;
        switch (settings.cast_string_to_date_time_mode)
        {
            case FormatSettings::DateTimeInputFormat::Basic:
                function = FunctionConvertFromString<ToDataType, FunctionCastName, ConvertFromStringExceptionMode::Null, ConvertFromStringParsingMode::Basic>::createFromSettings(settings);
                break;
            case FormatSettings::DateTimeInputFormat::BestEffort:
                function = FunctionConvertFromString<ToDataType, FunctionCastName, ConvertFromStringExceptionMode::Null, ConvertFromStringParsingMode::BestEffort>::createFromSettings(settings);
                break;
            case FormatSettings::DateTimeInputFormat::BestEffortUS:
                function = FunctionConvertFromString<ToDataType, FunctionCastName, ConvertFromStringExceptionMode::Null, ConvertFromStringParsingMode::BestEffortUS>::createFromSettings(settings);
                break;
        }
        return createFunctionAdaptor(function, from_type);
    }
    else if (!can_apply_accurate_cast)
    {
        if constexpr (std::is_same_v<ToDataType, DataTypeDateTime>)
        {
            FunctionPtr function = FunctionTo<DataTypeDateTime>::Type::createFromSettings(settings);
            return createFunctionAdaptor(function, from_type);
        }
        else
        {
            FunctionPtr function = FunctionTo<ToDataType>::Type::createFromSettings(settings);
            return createFunctionAdaptor(function, from_type);
        }
    }

    return [this, from_type_index, to_type]
        (ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable * column_nullable, size_t input_rows_count)
    {
        ColumnPtr result_column;
        auto res = callOnIndexAndDataType<ToDataType>(from_type_index, [&](const auto & types) -> bool
        {
            using Types = std::decay_t<decltype(types)>;
            using LeftDataType = typename Types::LeftType;
            using RightDataType = typename Types::RightType;

            if constexpr (IsDataTypeNumber<LeftDataType> || is_any_of<LeftDataType, DataTypeTime, DataTypeTime64>)
            {
                if constexpr (IsDataTypeDateOrDateTimeOrTime<RightDataType>)
                {
#define GENERATE_OVERFLOW_MODE_CASE(OVERFLOW_MODE, ADDITIONS) \
case FormatSettings::DateTimeOverflowBehavior::OVERFLOW_MODE: \
    result_column \
        = ConvertImpl<LeftDataType, RightDataType, FunctionCastName, FormatSettings::DateTimeOverflowBehavior::OVERFLOW_MODE>:: \
            execute(arguments, result_type, input_rows_count, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag, settings, ADDITIONS()); \
    break;
                    if (cast_type == CastType::accurate)
                    {
                        switch (settings.date_time_overflow_behavior)
                        {
                            GENERATE_OVERFLOW_MODE_CASE(Throw, DateTimeAccurateConvertStrategyAdditions)
                            GENERATE_OVERFLOW_MODE_CASE(Ignore, DateTimeAccurateConvertStrategyAdditions)
                            GENERATE_OVERFLOW_MODE_CASE(Saturate, DateTimeAccurateConvertStrategyAdditions)
                        }
                    }
                    else
                    {
                        switch (settings.date_time_overflow_behavior)
                        {
                            GENERATE_OVERFLOW_MODE_CASE(Throw, DateTimeAccurateOrNullConvertStrategyAdditions)
                            GENERATE_OVERFLOW_MODE_CASE(Ignore, DateTimeAccurateOrNullConvertStrategyAdditions)
                            GENERATE_OVERFLOW_MODE_CASE(Saturate, DateTimeAccurateOrNullConvertStrategyAdditions)
                        }
                    }
#undef GENERATE_OVERFLOW_MODE_CASE

                    return true;
                }
                else if constexpr (IsDataTypeNumber<RightDataType>)
                {
                    if (cast_type == CastType::accurate)
                    {
                        result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName>::execute(
                            arguments,
                            result_type,
                            input_rows_count,
                            BehaviourOnErrorFromString::ConvertDefaultBehaviorTag,
                            settings,
                            AccurateConvertStrategyAdditions());
                    }
                    else
                    {
                        result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName>::execute(
                            arguments,
                            result_type,
                            input_rows_count,
                            BehaviourOnErrorFromString::ConvertDefaultBehaviorTag,
                            settings,
                            AccurateOrNullConvertStrategyAdditions());
                    }

                    return true;
                }
                /// IPv4/IPv6 are not DataTypeNumber, so without this arm the accurate casts fall through
                /// below and never examine the value, unlike the plain CAST of the same pair.
                else if constexpr (
                    (std::is_same_v<RightDataType, DataTypeIPv4>
                        && is_any_of<LeftDataType, DataTypeUInt8, DataTypeUInt16, DataTypeUInt32, DataTypeUInt64>)
                    || (std::is_same_v<RightDataType, DataTypeIPv6> && std::is_same_v<LeftDataType, DataTypeUInt128>))
                {
                    if (cast_type == CastType::accurate)
                    {
                        result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName>::execute(
                            arguments,
                            result_type,
                            input_rows_count,
                            BehaviourOnErrorFromString::ConvertDefaultBehaviorTag,
                            settings,
                            AccurateConvertStrategyAdditions());
                    }
                    else
                    {
                        result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName>::execute(
                            arguments,
                            result_type,
                            input_rows_count,
                            BehaviourOnErrorFromString::ConvertDefaultBehaviorTag,
                            settings,
                            AccurateOrNullConvertStrategyAdditions());
                    }

                    return true;
                }
            }
            else if constexpr (is_any_of<LeftDataType, DataTypeDate, DataTypeDate32, DataTypeDateTime, DataTypeDateTime64>
                && is_any_of<RightDataType, DataTypeDate, DataTypeDateTime> && !std::is_same_v<LeftDataType, RightDataType>)
            {
                /// The range is checked up front, and only `Ignore` converts every value in range exactly.
                using Convert = ConvertImpl<LeftDataType, RightDataType, FunctionCastName, FormatSettings::DateTimeOverflowBehavior::Ignore>;
                if (cast_type == CastType::accurate)
                    result_column = Convert::execute(
                        arguments, result_type, input_rows_count, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag, settings,
                        DateTimeAccurateConvertStrategyAdditions());
                else
                    result_column = Convert::execute(
                        arguments, result_type, input_rows_count, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag, settings,
                        DateTimeAccurateOrNullConvertStrategyAdditions());

                return true;
            }
            else if constexpr (IsDataTypeStringOrFixedString<LeftDataType>)
            {
                if constexpr (IsDataTypeNumber<RightDataType>)
                {
                    chassert(cast_type == CastType::accurate);
                    result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName>::execute(
                        arguments,
                        result_type,
                        input_rows_count,
                        BehaviourOnErrorFromString::ConvertDefaultBehaviorTag,
                        settings,
                        AccurateConvertStrategyAdditions());
                }
                return true;
            }

            return false;
        });

        /// Additionally check if callOnIndexAndDataType wasn't called at all.
        if (!res)
        {
            if (cast_type == CastType::accurateOrNull)
            {
                auto nullable_column_wrapper = FunctionCast::createToNullableColumnWrapper();
                return nullable_column_wrapper(arguments, result_type, column_nullable, input_rows_count);
            }
            else
            {
                throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE,
                    "Conversion from {} to {} is not supported",
                    from_type_index, to_type->getName());
            }
        }

        return result_column;
    };
}

template <typename ToDataType>
requires IsDataTypeDecimal<ToDataType>
FunctionCast::WrapperType FunctionCast::createDecimalWrapper(const DataTypePtr & from_type, const ToDataType * to_type, bool requested_result_is_nullable) const
{
    TypeIndex type_index = from_type->getTypeId();
    UInt32 scale = to_type->getScale();

    WhichDataType which(type_index);
    /// A 128- or 256-bit integer is a count of whole seconds like every other integer, and `ConvertImpl` routes it
    /// through the same overflow-aware transforms as the native widths, so the `CAST` / `accurateCast*` surface to
    /// `DateTime64` and `Time64` admits it too. Otherwise `CAST(toUInt128(1), 'DateTime64(3)')` is rejected while
    /// `toDateTime64(toUInt128(1), 3)` succeeds, and `accurateCastOrNull` / `accurateCastOrDefault` report a
    /// representable value as NULL / the default. The plain `Decimal` targets keep their native-integer admission.
    static constexpr bool to_date_time = std::is_same_v<ToDataType, DataTypeDateTime64> || std::is_same_v<ToDataType, DataTypeTime64>;
    bool ok = which.isNativeInt() || which.isNativeUInt() || (to_date_time && (which.isInt() || which.isUInt()))
        || which.isDecimal() || which.isFloat() || which.isDateOrDate32() || which.isDateTime() || which.isDateTime64()
        || which.isTime() || which.isTime64() || which.isStringOrFixedString();
    if (!ok)
    {
        if (cast_type == CastType::accurateOrNull)
            return createToNullableColumnWrapper();
        else
            throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Conversion from {} to {} is not supported",
                from_type->getName(), to_type->getName());
    }

    return [this, type_index, scale, to_type, requested_result_is_nullable]
        (ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const ColumnNullable *column_nullable, size_t input_rows_count)
    {
        ColumnPtr result_column;
        auto res = callOnIndexAndDataType<ToDataType>(type_index, [&](const auto & types) -> bool
        {
            using Types = std::decay_t<decltype(types)>;
            using LeftDataType = typename Types::LeftType;
            using RightDataType = typename Types::RightType;

            /// `DateTime64` and `Time64` are `Decimal` carriers, so tell a plain `Decimal` source apart from them.
            static constexpr bool left_is_plain_decimal
                = IsDataTypeDecimal<LeftDataType> && !IsDataTypeDateOrDateTimeOrTime<LeftDataType>;

            if constexpr (IsDataTypeDecimalOrNumber<LeftDataType> && IsDataTypeDecimalOrNumber<RightDataType> && !(std::is_same_v<DataTypeDateTime64, RightDataType> || std::is_same_v<DataTypeTime64, RightDataType>))
            {
                if (cast_type == CastType::accurate)
                {
                    AccurateConvertStrategyAdditions additions;
                    additions.scale = scale;
                    result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName>::execute(
                        arguments, result_type, input_rows_count, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag, settings, additions);

                    return true;
                }
                else if (cast_type == CastType::accurateOrNull)
                {
                    AccurateOrNullConvertStrategyAdditions additions;
                    additions.scale = scale;
                    result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName>::execute(
                        arguments, result_type, input_rows_count, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag, settings, additions);

                    return true;
                }
            }
            else if constexpr ((IsDataTypeNumber<LeftDataType> || left_is_plain_decimal || IsDataTypeDateOrDateTimeOrTime<LeftDataType>)
                && (std::is_same_v<RightDataType, DataTypeDateTime64> || std::is_same_v<RightDataType, DataTypeTime64>))
            {
                /// These are the conversions handled by this wrapper that can overflow the target: the whole-seconds
                /// value of the source does not always fit the `Int64` ticks of the target (a scale-9 `DateTime64`
                /// ends at 2262-04-11, and `Time64` holds at most 999:59:59), so `date_time_overflow_behavior` has to
                /// reach the transform - unlike the other branches here, which cannot lose a value and therefore use
                /// the default mode.
                if constexpr (IsDataTypeNumber<LeftDataType> || left_is_plain_decimal
                    || (std::is_same_v<LeftDataType, DataTypeDate32> && std::is_same_v<RightDataType, DataTypeDateTime64>)
                    || (std::is_same_v<LeftDataType, DataTypeDateTime64> && std::is_same_v<RightDataType, DataTypeDateTime64>)
                    || (std::is_same_v<LeftDataType, DataTypeDateTime64> && std::is_same_v<RightDataType, DataTypeTime64>)
                    || std::is_same_v<LeftDataType, DataTypeTime64>)
                {
                    /// `accurateCast` rejects an unrepresentable value regardless of the overflow mode, and
                    /// `accurateCastOrNull` reports it as NULL, so neither of them may reach the mode-specific
                    /// transform, which would throw or clamp: the accurate additions check the range up front.
                    /// `Date32` is the only whole-day or whole-second source that can overflow the target - the
                    /// others stay inside the representable window of every scale - so it needs the same treatment.
                    /// A `DateTime64` source needs it as well: widening the scale of a value outside the target's
                    /// window (a scale-0 value in the year 2299 has no scale-9 representation) overflows the ticks.
                    /// A plain `Decimal` source is a count of seconds just like a number, only with a fractional
                    /// part, so it belongs to the same family: `CAST('10500000000.1' AS Decimal64(1))` has no
                    /// scale-9 `DateTime64` representation either.
                    /// A `Time64` source needs it for the same reason as a `DateTime64` one - widening the scale of
                    /// a large value overflows the ticks - and it is also the path that keeps an accurate `Time64`
                    /// cast parameterized by the target scale.
                    /// `DateTime64` to `Time64` projects the value to the seconds of the local day, which always fits,
                    /// but a reduction of the scale drops a part of the fraction, and an accurate cast must reject
                    /// such a lossy conversion instead of truncating it like `CAST` does.
                    if (cast_type == CastType::accurate)
                    {
                        AccurateConvertStrategyAdditions additions;
                        additions.scale = scale;
                        result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName>::execute(
                            arguments, result_type, input_rows_count, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag, settings, additions);

                        return true;
                    }
                    else if (cast_type == CastType::accurateOrNull)
                    {
                        AccurateOrNullConvertStrategyAdditions additions;
                        additions.scale = scale;
                        result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName>::execute(
                            arguments, result_type, input_rows_count, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag, settings, additions);

                        return true;
                    }
                }

                /// The remaining date and time sources cannot lose a value, so the overflow mode is irrelevant
                /// for them; still, keep `accurateCastOrNull` out of the `throw` mode, which reports an
                /// unrepresentable value as an exception instead of NULL.
                if (cast_type != CastType::accurateOrNull)
                {
#define GENERATE_OVERFLOW_MODE_CASE(OVERFLOW_MODE) \
    case FormatSettings::DateTimeOverflowBehavior::OVERFLOW_MODE: \
        result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName, FormatSettings::DateTimeOverflowBehavior::OVERFLOW_MODE>::execute( \
            arguments, result_type, input_rows_count, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag, settings, scale); \
        break;
                    switch (settings.date_time_overflow_behavior)
                    {
                        GENERATE_OVERFLOW_MODE_CASE(Throw)
                        GENERATE_OVERFLOW_MODE_CASE(Ignore)
                        GENERATE_OVERFLOW_MODE_CASE(Saturate)
                    }
#undef GENERATE_OVERFLOW_MODE_CASE

                    return true;
                }
            }
            else if constexpr (is_any_of<LeftDataType, DataTypeString, DataTypeFixedString>)
            {
                if (requested_result_is_nullable
                    && (cast_type == CastType::accurateOrNull || std::is_same_v<LeftDataType, DataTypeString>))
                {
                    /// Consistent with `CAST(Nullable(String) AS Nullable(Numbers))`: when converting to a
                    /// `Nullable` type, we apply a different parsing rule, which does not throw an exception
                    /// but returns NULL in case of malformed input. Ordinary `FixedString` casts retain
                    /// strict parsing even for nullable destinations, and only `accurateCastOrNull` parses
                    /// them this way.
                    result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName>::execute(
                        arguments, result_type, input_rows_count, BehaviourOnErrorFromString::ConvertReturnNullOnErrorTag, settings, scale);

                    return true;
                }
            }

            result_column = ConvertImpl<LeftDataType, RightDataType, FunctionCastName>::execute(arguments, result_type, input_rows_count, BehaviourOnErrorFromString::ConvertDefaultBehaviorTag, settings, scale);

            return true;
        });

        /// Additionally check if callOnIndexAndDataType wasn't called at all.
        if (!res)
        {
            if (cast_type == CastType::accurateOrNull)
            {
                auto nullable_column_wrapper = FunctionCast::createToNullableColumnWrapper();
                return nullable_column_wrapper(arguments, result_type, column_nullable, input_rows_count);
            }
            else
                throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE,
                    "Conversion from {} to {} is not supported",
                    type_index, to_type->getName());
        }

        return result_column;
    };
}

extern template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeUInt8>(const DataTypePtr &, const DataTypeUInt8 *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeUInt16>(const DataTypePtr &, const DataTypeUInt16 *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeUInt32>(const DataTypePtr &, const DataTypeUInt32 *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeUInt64>(const DataTypePtr &, const DataTypeUInt64 *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeUInt128>(const DataTypePtr &, const DataTypeUInt128 *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeUInt256>(const DataTypePtr &, const DataTypeUInt256 *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeInt8>(const DataTypePtr &, const DataTypeInt8 *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeInt16>(const DataTypePtr &, const DataTypeInt16 *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeInt32>(const DataTypePtr &, const DataTypeInt32 *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeInt64>(const DataTypePtr &, const DataTypeInt64 *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeInt128>(const DataTypePtr &, const DataTypeInt128 *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeInt256>(const DataTypePtr &, const DataTypeInt256 *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeBFloat16>(const DataTypePtr &, const DataTypeBFloat16 *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeFloat32>(const DataTypePtr &, const DataTypeFloat32 *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeFloat64>(const DataTypePtr &, const DataTypeFloat64 *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeUUID>(const DataTypePtr &, const DataTypeUUID *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeIPv4>(const DataTypePtr &, const DataTypeIPv4 *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeIPv6>(const DataTypePtr &, const DataTypeIPv6 *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeDate>(const DataTypePtr &, const DataTypeDate *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeDate32>(const DataTypePtr &, const DataTypeDate32 *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeDateTime>(const DataTypePtr &, const DataTypeDateTime *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeTime>(const DataTypePtr &, const DataTypeTime *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createDecimalWrapper<DataTypeDecimal<Decimal32>>(const DataTypePtr &, const DataTypeDecimal<Decimal32> *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createDecimalWrapper<DataTypeDecimal<Decimal64>>(const DataTypePtr &, const DataTypeDecimal<Decimal64> *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createDecimalWrapper<DataTypeDecimal<Decimal128>>(const DataTypePtr &, const DataTypeDecimal<Decimal128> *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createDecimalWrapper<DataTypeDecimal<Decimal256>>(const DataTypePtr &, const DataTypeDecimal<Decimal256> *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createDecimalWrapper<DataTypeDateTime64>(const DataTypePtr &, const DataTypeDateTime64 *, bool) const;
extern template FunctionCast::WrapperType FunctionCast::createDecimalWrapper<DataTypeTime64>(const DataTypePtr &, const DataTypeTime64 *, bool) const;

}

}
