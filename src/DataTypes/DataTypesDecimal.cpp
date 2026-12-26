#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/Serializations/SerializationDecimal.h>

#include <Common/typeid_cast.h>
#include <Common/NaNUtils.h>
#include <Core/DecimalFunctions.h>
#include <Core/DecimalScaleBounds.h>
#include <DataTypes/DataTypeFactory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <IO/readDecimalText.h>
#include <Parsers/ASTLiteral.h>

#include <string_view>
#include <type_traits>

namespace DB
{

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int DECIMAL_OVERFLOW;
    extern const int NOT_IMPLEMENTED;
}


template <is_decimal T>
std::string DataTypeDecimal<T>::doGetName() const
{
    return fmt::format("Decimal({}, {})", this->precision, this->scale);
}

template <is_decimal T>
bool DataTypeDecimal<T>::equals(const IDataType & rhs) const
{
    if (auto * ptype = typeid_cast<const DataTypeDecimal<T> *>(&rhs))
        return this->scale == ptype->getScale();
    return false;
}

template <is_decimal T>
DataTypePtr DataTypeDecimal<T>::promoteNumericType() const
{
    if (sizeof(T) <= sizeof(Decimal128))
        return make_intrusive<DataTypeDecimal<Decimal128>>(static_cast<UInt32>(DataTypeDecimal<Decimal128>::maxPrecision()), this->scale);
    if (sizeof(T) <= sizeof(Decimal256))
        return make_intrusive<DataTypeDecimal<Decimal256>>(static_cast<UInt32>(DataTypeDecimal<Decimal256>::maxPrecision()), this->scale);
    return make_intrusive<DataTypeDecimal<Decimal512>>(static_cast<UInt32>(DataTypeDecimal<Decimal512>::maxPrecision()), this->scale);
}

template <is_decimal T>
T DataTypeDecimal<T>::parseFromString(const String & str) const
{
    ReadBufferFromMemory buf(str);
    T x{};
    UInt32 unread_scale = this->scale;
    readDecimalText(buf, x, this->precision, unread_scale, true);

    if (common::mulOverflow(x.value, DecimalUtils::scaleMultiplier<T>(unread_scale), x.value))
        throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Decimal math overflow");

    return x;
}

template <is_decimal T>
SerializationPtr DataTypeDecimal<T>::doGetSerialization(const SerializationInfoSettings &) const
{
    return SerializationDecimal<T>::create(this->precision, this->scale);
}


static DataTypePtr create(const ASTPtr & arguments)
{
    UInt64 precision = 10;
    UInt64 scale = 0;
    if (arguments)
    {
        if (arguments->children.empty() || arguments->children.size() > 2)
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Decimal data type family must have precision and optional scale arguments");

        const auto * precision_arg = arguments->children[0]->as<ASTLiteral>();
        if (!precision_arg || precision_arg->value.getType() != Field::Types::UInt64)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Decimal argument precision is invalid");
        precision = precision_arg->value.safeGet<UInt64>();

        if (arguments->children.size() == 2)
        {
            const auto * scale_arg = arguments->children[1]->as<ASTLiteral>();
            if (!scale_arg || !isInt64OrUInt64FieldType(scale_arg->value.getType()))
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Decimal argument scale is invalid");
            scale = scale_arg->value.safeGet<UInt64>();
        }
    }

    return createDecimal<DataTypeDecimal>(precision, scale);
}

template <typename T>
static DataTypePtr createExact(const ASTPtr & arguments)
{
    if (!arguments || arguments->children.size() != 1)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
        "Decimal32 | Decimal64 | Decimal128 | Decimal256 | Decimal512 data type family must have exactly one arguments: scale");
    const auto * scale_arg = arguments->children[0]->as<ASTLiteral>();

    if (!scale_arg || !(scale_arg->value.getType() == Field::Types::Int64 || scale_arg->value.getType() == Field::Types::UInt64))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
        "Decimal32 | Decimal64 | Decimal128 | Decimal256 | Decimal512 data type family must have a one number as its argument");

    UInt64 precision = DecimalUtils::max_precision<T>;
    UInt64 scale = scale_arg->value.safeGet<UInt64>();

    return createDecimal<DataTypeDecimal>(precision, scale);
}

namespace
{

/// Out of line: an inlined `throw` gives the per-element conversions below a
/// `-fstack-protector-strong` canary. Values by value, so no local's address escapes.
template <typename T, typename U>
[[noreturn]] NO_INLINE void throwDecimalScaleOverflow(std::string_view to_family_name, T value, U multiplier)
{
    throw Exception(
        ErrorCodes::DECIMAL_OVERFLOW,
        "{} convert overflow while multiplying {} by scale {}",
        to_family_name,
        toString(value),
        toString(multiplier));
}

template <typename T, typename U>
[[noreturn]] NO_INLINE void throwDecimalRangeOverflow(std::string_view to_family_name, T value, U min, U max)
{
    throw Exception(
        ErrorCodes::DECIMAL_OVERFLOW,
        "{} convert overflow: {} is not in range ({}, {})",
        to_family_name,
        toString(value),
        toString(min),
        toString(max));
}

[[noreturn]] NO_INLINE void throwDecimalConvertOverflow(std::string_view to_family_name, std::string_view reason)
{
    throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "{} convert overflow. {}", to_family_name, reason);
}

/// Whether the integer `value` keeps its value when cast to the signed intermediate type `To`.
template <typename To, typename From>
bool fitsIntermediate(From value)
{
    if constexpr (is_unsigned_v<From> && sizeof(From) >= sizeof(To))
        return value <= static_cast<From>(std::numeric_limits<To>::max());
    else
        return true;
}

/// The integers of type `From` whose product with the positive `multiplier` fits into `To`.
template <typename From, typename To, typename Wide>
std::pair<From, From> scaledSourceBounds(Wide multiplier)
{
    Wide min_value = static_cast<Wide>(std::numeric_limits<To>::min()) / multiplier;
    Wide max_value = static_cast<Wide>(std::numeric_limits<To>::max()) / multiplier;
    if constexpr (sizeof(From) < sizeof(To))
    {
        min_value = std::max(min_value, static_cast<Wide>(std::numeric_limits<From>::min()));
        max_value = std::min(max_value, static_cast<Wide>(std::numeric_limits<From>::max()));
    }
    else if constexpr (is_unsigned_v<From>)
        min_value = 0;
    return {static_cast<From>(min_value), static_cast<From>(max_value)};
}

}

template <typename FromDataType, typename ToDataType, typename ReturnType>
requires (IsDataTypeDecimal<FromDataType> && IsDataTypeDecimal<ToDataType>)
ReturnType convertDecimalsImpl(const typename FromDataType::FieldType & value, UInt32 scale_from, UInt32 scale_to, typename ToDataType::FieldType & result)
{
    using FromFieldType = typename FromDataType::FieldType;
    using ToFieldType = typename ToDataType::FieldType;
    using MaxFieldType = std::conditional_t<(sizeof(FromFieldType) > sizeof(ToFieldType)), FromFieldType, ToFieldType>;
    using MaxNativeType = typename MaxFieldType::NativeType;

    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    MaxNativeType converted_value;
    if (scale_to > scale_from)
    {
        const auto & bounds = DecimalScaleBounds<MaxNativeType>::ofScale(scale_to - scale_from);
        if (bounds.mulOverflow(static_cast<MaxNativeType>(value.value), converted_value))
        {
            if constexpr (throw_exception)
                throwDecimalScaleOverflow(ToDataType::family_name, value.value, bounds.multiplier);
            else
                return ReturnType(false);
        }
    }
    else if (scale_to == scale_from)
    {
        converted_value = value.value;
    }
    else
    {
        converted_value = value.value / DecimalUtils::scaleMultiplier<MaxNativeType>(scale_from - scale_to);
    }

    if constexpr (sizeof(FromFieldType) > sizeof(ToFieldType))
    {
        if (converted_value < std::numeric_limits<typename ToFieldType::NativeType>::min() ||
            converted_value > std::numeric_limits<typename ToFieldType::NativeType>::max())
        {
            if constexpr (throw_exception)
                throwDecimalRangeOverflow(
                    ToDataType::family_name,
                    converted_value,
                    std::numeric_limits<typename ToFieldType::NativeType>::min(),
                    std::numeric_limits<typename ToFieldType::NativeType>::max());
            else
                return ReturnType(false);
        }
    }

    result = static_cast<typename ToFieldType::NativeType>(converted_value);

    return ReturnType(true);
}

template <bool has_source_null_map, typename FromDataType, typename ToDataType, typename ReturnType>
requires (IsDataTypeDecimal<FromDataType> && IsDataTypeDecimal<ToDataType>)
static NO_SANITIZE_UNDEFINED void convertDecimalsBatchImpl(
    const typename FromDataType::FieldType * __restrict from,
    typename ToDataType::FieldType * __restrict to,
    size_t size,
    UInt32 scale_from,
    UInt32 scale_to,
    ReturnType * __restrict nullmap,
    [[maybe_unused]] const UInt8 * __restrict source_null_map)
{
    using FromFieldType = typename FromDataType::FieldType;
    using ToFieldType = typename ToDataType::FieldType;
    using MaxFieldType = std::conditional_t<(sizeof(FromFieldType) > sizeof(ToFieldType)), FromFieldType, ToFieldType>;
    using MaxNativeType = typename MaxFieldType::NativeType;
    using ToNativeType = typename ToFieldType::NativeType;

    static constexpr bool has_nullmap = !std::is_same_v<ReturnType, void>;
    static constexpr bool check_overflow = sizeof(FromFieldType) > sizeof(ToFieldType);

    if (scale_to > scale_from)
    {
        const DecimalScaleBounds<MaxNativeType> bounds = DecimalScaleBounds<MaxNativeType>::ofScale(scale_to - scale_from);
        const MaxNativeType multiplier = bounds.multiplier;
        for (size_t i = 0; i < size; ++i)
        {
            MaxNativeType converted_value;
            bool mul_overflow = bounds.mulOverflow(static_cast<MaxNativeType>(from[i].value), converted_value);

            bool range_overflow = false;
            if constexpr (check_overflow)
                range_overflow = converted_value < std::numeric_limits<ToNativeType>::min()
                              || converted_value > std::numeric_limits<ToNativeType>::max();

            bool overflow = mul_overflow | range_overflow;

            if constexpr (has_nullmap)
            {
                nullmap[i] = overflow;
                to[i] = overflow ? static_cast<ToNativeType>(0) : static_cast<ToNativeType>(converted_value);
            }
            else
            {
                /// The value under a NULL of the source is any value.
                if (has_source_null_map && overflow && source_null_map[i])
                {
                    to[i] = static_cast<ToNativeType>(0);
                    continue;
                }
                if (mul_overflow)
                    throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "{} convert overflow while multiplying {} by scale {}",
                                    std::string(ToDataType::family_name), toString(from[i].value), toString(multiplier));
                if (range_overflow)
                    throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "{} convert overflow: {} is not in range ({}, {})",
                                    std::string(ToDataType::family_name), toString(converted_value),
                                    toString(std::numeric_limits<ToNativeType>::min()),
                                    toString(std::numeric_limits<ToNativeType>::max()));
                to[i] = static_cast<ToNativeType>(converted_value);
            }
        }
    }
    else if (scale_to == scale_from)
    {
        for (size_t i = 0; i < size; ++i)
        {
            MaxNativeType converted_value = from[i].value;

            if constexpr (check_overflow)
            {
                bool overflow = converted_value < std::numeric_limits<ToNativeType>::min()
                             || converted_value > std::numeric_limits<ToNativeType>::max();

                if constexpr (has_nullmap)
                {
                    nullmap[i] = overflow;
                    to[i] = overflow ? static_cast<ToNativeType>(0) : static_cast<ToNativeType>(converted_value);
                }
                else
                {
                    if (overflow)
                    {
                        /// The value under a NULL of the source is any value.
                        if (has_source_null_map && source_null_map[i])
                        {
                            to[i] = static_cast<ToNativeType>(0);
                            continue;
                        }
                        throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "{} convert overflow: {} is not in range ({}, {})",
                                        std::string(ToDataType::family_name), toString(converted_value),
                                        toString(std::numeric_limits<ToNativeType>::min()),
                                        toString(std::numeric_limits<ToNativeType>::max()));
                    }
                    to[i] = static_cast<ToNativeType>(converted_value);
                }
            }
            else
            {
                if constexpr (has_nullmap)
                    nullmap[i] = false;
                to[i] = static_cast<ToNativeType>(converted_value);
            }
        }
    }
    else
    {
        const MaxNativeType divisor = DecimalUtils::scaleMultiplier<MaxNativeType>(scale_from - scale_to);
        for (size_t i = 0; i < size; ++i)
        {
            MaxNativeType converted_value = static_cast<MaxNativeType>(from[i].value) / divisor;

            if constexpr (check_overflow)
            {
                bool overflow = converted_value < std::numeric_limits<ToNativeType>::min()
                             || converted_value > std::numeric_limits<ToNativeType>::max();

                if constexpr (has_nullmap)
                {
                    nullmap[i] = overflow;
                    to[i] = overflow ? static_cast<ToNativeType>(0) : static_cast<ToNativeType>(converted_value);
                }
                else
                {
                    if (overflow)
                    {
                        /// The value under a NULL of the source is any value.
                        if (has_source_null_map && source_null_map[i])
                        {
                            to[i] = static_cast<ToNativeType>(0);
                            continue;
                        }
                        throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "{} convert overflow: {} is not in range ({}, {})",
                                        std::string(ToDataType::family_name), toString(converted_value),
                                        toString(std::numeric_limits<ToNativeType>::min()),
                                        toString(std::numeric_limits<ToNativeType>::max()));
                    }
                    to[i] = static_cast<ToNativeType>(converted_value);
                }
            }
            else
            {
                if constexpr (has_nullmap)
                    nullmap[i] = false;
                to[i] = static_cast<ToNativeType>(converted_value);
            }
        }
    }
}

template <typename FromDataType, typename ToDataType, typename ReturnType>
requires (IsDataTypeDecimal<FromDataType> && IsDataTypeDecimal<ToDataType>)
NO_SANITIZE_UNDEFINED void convertDecimalsBatch(
    const typename FromDataType::FieldType * __restrict from,
    typename ToDataType::FieldType * __restrict to,
    size_t size,
    UInt32 scale_from,
    UInt32 scale_to,
    ReturnType * __restrict nullmap,
    const UInt8 * __restrict source_null_map)
{
    if (source_null_map)
        convertDecimalsBatchImpl<true, FromDataType, ToDataType, ReturnType>(from, to, size, scale_from, scale_to, nullmap, source_null_map);
    else
        convertDecimalsBatchImpl<false, FromDataType, ToDataType, ReturnType>(from, to, size, scale_from, scale_to, nullmap, nullptr);
}

#define DISPATCH(FROM_DATA_TYPE, TO_DATA_TYPE) \
    template void convertDecimalsImpl<FROM_DATA_TYPE, TO_DATA_TYPE, void>(const typename FROM_DATA_TYPE::FieldType & value, UInt32 scale_from, UInt32 scale_to, typename TO_DATA_TYPE::FieldType & result); \
    template bool convertDecimalsImpl<FROM_DATA_TYPE, TO_DATA_TYPE, bool>(const typename FROM_DATA_TYPE::FieldType & value, UInt32 scale_from, UInt32 scale_to, typename TO_DATA_TYPE::FieldType & result);
#define INVOKE(X) FOR_EACH_DECIMAL_TYPE_PASS(DISPATCH, X)
FOR_EACH_DECIMAL_TYPE(INVOKE);
#undef INVOKE
#undef DISPATCH

#define DISPATCH(FROM_DATA_TYPE, TO_DATA_TYPE) \
    template void convertDecimalsBatch<FROM_DATA_TYPE, TO_DATA_TYPE, void>(const typename FROM_DATA_TYPE::FieldType * __restrict, typename TO_DATA_TYPE::FieldType * __restrict, size_t, UInt32, UInt32, void *, const UInt8 * __restrict); \
    template void convertDecimalsBatch<FROM_DATA_TYPE, TO_DATA_TYPE, UInt8>(const typename FROM_DATA_TYPE::FieldType * __restrict, typename TO_DATA_TYPE::FieldType * __restrict, size_t, UInt32, UInt32, UInt8 *, const UInt8 * __restrict);
#define INVOKE(X) FOR_EACH_DECIMAL_TYPE_PASS(DISPATCH, X)
FOR_EACH_DECIMAL_TYPE(INVOKE);
#undef INVOKE
#undef DISPATCH


template <typename FromDataType, typename ToDataType>
requires (IsDataTypeDecimal<FromDataType> && IsDataTypeDecimal<ToDataType>)
typename ToDataType::FieldType convertDecimals(const typename FromDataType::FieldType & value, UInt32 scale_from, UInt32 scale_to)
{
    using ToFieldType = typename ToDataType::FieldType;
    ToFieldType result;

    convertDecimalsImpl<FromDataType, ToDataType, void>(value, scale_from, scale_to, result);

    return result;
}

#define DISPATCH(FROM_DATA_TYPE, TO_DATA_TYPE) \
    template typename TO_DATA_TYPE::FieldType convertDecimals<FROM_DATA_TYPE, TO_DATA_TYPE>(const typename FROM_DATA_TYPE::FieldType & value, UInt32 scale_from, UInt32 scale_to);
#define INVOKE(X) FOR_EACH_DECIMAL_TYPE_PASS(DISPATCH, X)
FOR_EACH_DECIMAL_TYPE(INVOKE);
#undef DISPATCH


template <typename FromDataType, typename ToDataType>
requires (IsDataTypeDecimal<FromDataType> && IsDataTypeDecimal<ToDataType>)
bool tryConvertDecimals(const typename FromDataType::FieldType & value, UInt32 scale_from, UInt32 scale_to, typename ToDataType::FieldType & result)
{
    return convertDecimalsImpl<FromDataType, ToDataType, bool>(value, scale_from, scale_to, result);
}

#define DISPATCH(FROM_DATA_TYPE, TO_DATA_TYPE) \
    template bool tryConvertDecimals<FROM_DATA_TYPE, TO_DATA_TYPE>(const typename FROM_DATA_TYPE::FieldType & value, UInt32 scale_from, UInt32 scale_to, typename TO_DATA_TYPE::FieldType & result);
#define INVOKE(X) FOR_EACH_DECIMAL_TYPE_PASS(DISPATCH, X)
FOR_EACH_DECIMAL_TYPE(INVOKE);
#undef DISPATCH


template <typename FromDataType, typename ToDataType, typename ReturnType>
requires (IsDataTypeDecimal<FromDataType> && is_arithmetic_v<typename ToDataType::FieldType>)
ReturnType convertFromDecimalImpl(const typename FromDataType::FieldType & value, UInt32 scale, typename ToDataType::FieldType & result)
{
    using FromFieldType = typename FromDataType::FieldType;
    using ToFieldType = typename ToDataType::FieldType;

    return DecimalUtils::convertToImpl<ToFieldType, FromFieldType, ReturnType>(value, scale, result);
}

#define DISPATCH(FROM_DATA_TYPE, TO_DATA_TYPE) \
    template void convertFromDecimalImpl<FROM_DATA_TYPE, TO_DATA_TYPE>(const typename FROM_DATA_TYPE::FieldType & value, UInt32 scale, typename TO_DATA_TYPE::FieldType & result); \
    template bool convertFromDecimalImpl<FROM_DATA_TYPE, TO_DATA_TYPE>(const typename FROM_DATA_TYPE::FieldType & value, UInt32 scale, typename TO_DATA_TYPE::FieldType & result);
#define INVOKE(X) FOR_EACH_DECIMAL_TYPE_PASS(DISPATCH, X)
FOR_EACH_ARITHMETIC_TYPE(INVOKE);
#undef INVOKE
#undef DISPATCH


template <typename FromDataType, typename ToDataType>
requires (IsDataTypeDecimal<FromDataType> && is_arithmetic_v<typename ToDataType::FieldType>)
inline typename ToDataType::FieldType convertFromDecimal(const typename FromDataType::FieldType & value, UInt32 scale)
{
    typename ToDataType::FieldType result;
    convertFromDecimalImpl<FromDataType, ToDataType, void>(value, scale, result);
    return result;
}

#define DISPATCH(FROM_DATA_TYPE, TO_DATA_TYPE) \
    template typename TO_DATA_TYPE::FieldType convertFromDecimal<FROM_DATA_TYPE, TO_DATA_TYPE>(const typename FROM_DATA_TYPE::FieldType & value, UInt32 scale);
#define INVOKE(X) FOR_EACH_DECIMAL_TYPE_PASS(DISPATCH, X)
FOR_EACH_ARITHMETIC_TYPE(INVOKE);
#undef INVOKE
#undef DISPATCH


template <typename FromDataType, typename ToDataType>
requires (IsDataTypeDecimal<FromDataType> && is_arithmetic_v<typename ToDataType::FieldType>)
inline bool tryConvertFromDecimal(const typename FromDataType::FieldType & value, UInt32 scale, typename ToDataType::FieldType& result)
{
    return convertFromDecimalImpl<FromDataType, ToDataType, bool>(value, scale, result);
}

#define DISPATCH(FROM_DATA_TYPE, TO_DATA_TYPE) \
    template bool tryConvertFromDecimal<FROM_DATA_TYPE, TO_DATA_TYPE>(const typename FROM_DATA_TYPE::FieldType & value, UInt32 scale, typename TO_DATA_TYPE::FieldType& result);
#define INVOKE(X) FOR_EACH_DECIMAL_TYPE_PASS(DISPATCH, X)
FOR_EACH_ARITHMETIC_TYPE(INVOKE);
#undef INVOKE
#undef DISPATCH


/// With `ReturnType` bool, returns whether every value converts, and does not throw.
template <typename ReturnType, typename FromDataType, typename ToDataType>
requires (IsDataTypeDecimal<FromDataType> && is_arithmetic_v<typename ToDataType::FieldType>)
static ReturnType convertFromDecimalBatchImpl(
    const typename FromDataType::FieldType * __restrict from,
    typename ToDataType::FieldType * __restrict to,
    size_t size,
    UInt32 scale)
{
    using FromFieldType = typename FromDataType::FieldType;
    using NativeType = typename FromFieldType::NativeType;
    using ToFieldType = typename ToDataType::FieldType;

    [[maybe_unused]] bool all_converted = true;
    auto convert = [&] <typename DecimalType> [[gnu::always_inline]] (const DecimalType & value, ToFieldType & result)
    {
        if constexpr (std::is_void_v<ReturnType>)
            [[clang::always_inline]] DecimalUtils::convertToImpl<ToFieldType, DecimalType, void>(value, scale, result);
        else
            [[clang::always_inline]] all_converted &= DecimalUtils::convertToImpl<ToFieldType, DecimalType, bool>(value, scale, result);
    };

    /// `convertToImpl`'s formula with the multiplier converted once.
    if constexpr (std::is_same_v<NativeType, Int256> && is_floating_point<ToFieldType>)
    {
        const Float64 divisor = static_cast<Float64>(DecimalUtils::scaleMultiplier<NativeType>(scale));
        for (size_t i = 0; i < size; ++i)
            to[i] = static_cast<ToFieldType>(static_cast<Float64>(from[i].value) / divisor);
        return ReturnType(true);
    }

    /// A wide value that fits into Int64 has the same whole part in 64 bits.
    if constexpr (is_big_int_v<NativeType> && !is_floating_point<ToFieldType>)
    {
        if (scale <= DecimalUtils::max_precision<Decimal64>)
        {
            for (size_t i = 0; i < size; ++i)
            {
                const auto value64 = static_cast<Int64>(from[i].value);
                if (NativeType(value64) == from[i].value)
                    convert(Decimal64(value64), to[i]);
                else
                    convert(from[i], to[i]);
            }
            return ReturnType(all_converted);
        }
    }

    for (size_t i = 0; i < size; ++i)
        convert(from[i], to[i]);
    return ReturnType(all_converted);
}

template <typename FromDataType, typename ToDataType>
requires (IsDataTypeDecimal<FromDataType> && is_arithmetic_v<typename ToDataType::FieldType>)
void convertFromDecimalBatch(
    const typename FromDataType::FieldType * __restrict from,
    typename ToDataType::FieldType * __restrict to,
    size_t size,
    UInt32 scale,
    const UInt8 * __restrict source_null_map)
{
    if (!source_null_map)
    {
        convertFromDecimalBatchImpl<void, FromDataType, ToDataType>(from, to, size, scale);
        return;
    }

    /// The value under a NULL of the source is any value, and its conversion may fail. The null map is read only
    /// after a failure, which saves memory bandwidth.
    if (convertFromDecimalBatchImpl<bool, FromDataType, ToDataType>(from, to, size, scale))
        return;

    using ToFieldType = typename ToDataType::FieldType;
    for (size_t i = 0; i < size; ++i)
    {
        if (source_null_map[i])
            to[i] = ToFieldType{};
        else
            DecimalUtils::convertToImpl<ToFieldType, typename FromDataType::FieldType, void>(from[i], scale, to[i]);
    }
}

#define DISPATCH(FROM_DATA_TYPE, TO_DATA_TYPE) \
    template void convertFromDecimalBatch<FROM_DATA_TYPE, TO_DATA_TYPE>(const typename FROM_DATA_TYPE::FieldType * __restrict, typename TO_DATA_TYPE::FieldType * __restrict, size_t, UInt32, const UInt8 * __restrict);
#define INVOKE(X) FOR_EACH_DECIMAL_TYPE_PASS(DISPATCH, X)
FOR_EACH_ARITHMETIC_TYPE(INVOKE);
#undef INVOKE
#undef DISPATCH

template <typename ToDataType>
void convertFromDecimal128OfWideScaleBatch(
    const Decimal128 * __restrict from,
    typename ToDataType::FieldType * __restrict to,
    size_t size,
    UInt32 scale,
    const UInt8 * __restrict source_null_map)
{
    using ToFieldType = typename ToDataType::FieldType;

    if (!source_null_map)
    {
        for (size_t i = 0; i < size; ++i)
            [[clang::always_inline]] DecimalUtils::convertToImpl<ToFieldType, Decimal128, void, true>(from[i], scale, to[i]);
        return;
    }

    /// See `convertFromDecimalBatch`.
    bool all_converted = true;
    for (size_t i = 0; i < size; ++i)
        [[clang::always_inline]] all_converted &= DecimalUtils::convertToImpl<ToFieldType, Decimal128, bool, true>(from[i], scale, to[i]);
    if (all_converted)
        return;

    for (size_t i = 0; i < size; ++i)
    {
        if (source_null_map[i])
            to[i] = ToFieldType{};
        else
            DecimalUtils::convertToImpl<ToFieldType, Decimal128, void, true>(from[i], scale, to[i]);
    }
}

#define DISPATCH(TO_DATA_TYPE) \
    template void convertFromDecimal128OfWideScaleBatch<TO_DATA_TYPE>(const Decimal128 * __restrict, typename TO_DATA_TYPE::FieldType * __restrict, size_t, UInt32, const UInt8 * __restrict);
FOR_EACH_INTEGER_DATA_TYPE(DISPATCH)
#undef DISPATCH


template <typename FromDataType, typename ToDataType, typename ReturnType>
requires (is_arithmetic_v<typename FromDataType::FieldType> && IsDataTypeDecimal<ToDataType>)
ReturnType convertToDecimalImpl(const typename FromDataType::FieldType & value, UInt32 scale, typename ToDataType::FieldType & result)
{
    using FromFieldType = typename FromDataType::FieldType;
    using ToFieldType = typename ToDataType::FieldType;
    using ToNativeType = typename ToFieldType::NativeType;

    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    if constexpr (std::is_same_v<typename FromDataType::FieldType, BFloat16>)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Conversion from BFloat16 to Decimal is not implemented");
    }
    else if constexpr (is_floating_point<FromFieldType>)
    {
        if (!isFinite(value))
        {
            if constexpr (throw_exception)
                throwDecimalConvertOverflow(ToDataType::family_name, "Cannot convert infinity or NaN to decimal");
            else
                return ReturnType(false);
        }

        auto out = value * static_cast<FromFieldType>(DecimalUtils::scaleMultiplier<ToNativeType>(scale));

        if (out <= static_cast<FromFieldType>(std::numeric_limits<ToNativeType>::min()) ||
            out >= static_cast<FromFieldType>(std::numeric_limits<ToNativeType>::max()))
        {
            if constexpr (throw_exception)
                throwDecimalConvertOverflow(ToDataType::family_name, "Float is out of Decimal range");
            else
                return ReturnType(false);
        }

        result = static_cast<ToNativeType>(out);
        return ReturnType(true);
    }
    else
    {
        if constexpr (is_big_int_v<FromFieldType>)
        {
            /// The 512-bit integers need an intermediate of their own width, the rest fit into 256 bits.
            using Intermediate = std::conditional_t<(sizeof(FromFieldType) > sizeof(Int256)), Int512, Int256>;
            using IntermediateDecimal = Decimal<Intermediate>;

            if (!fitsIntermediate<Intermediate>(value))
            {
                if constexpr (throw_exception)
                    throwDecimalRangeOverflow(
                        ToDataType::family_name, value, std::numeric_limits<ToNativeType>::min(), std::numeric_limits<ToNativeType>::max());
                else
                    return ReturnType(false);
            }
            return ReturnType(convertDecimalsImpl<DataTypeDecimal<IntermediateDecimal>, ToDataType, ReturnType>(static_cast<Intermediate>(value), 0, scale, result));
        }
        else if constexpr (std::is_same_v<FromFieldType, UInt64>)
            return ReturnType(convertDecimalsImpl<DataTypeDecimal<Decimal128>, ToDataType, ReturnType>(static_cast<Int128>(value), 0, scale, result));
        else
            return ReturnType(convertDecimalsImpl<DataTypeDecimal<Decimal64>, ToDataType, ReturnType>(static_cast<Int64>(value), 0, scale, result));
    }
}

template <bool has_source_null_map, typename FromDataType, typename ToDataType, typename ReturnType>
requires (is_arithmetic_v<typename FromDataType::FieldType> && IsDataTypeDecimal<ToDataType>)
static NO_SANITIZE_UNDEFINED void convertToDecimalBatchImpl(
    const typename FromDataType::FieldType * __restrict from,
    typename ToDataType::FieldType * __restrict to,
    size_t size,
    UInt32 scale,
    ReturnType * __restrict nullmap,
    [[maybe_unused]] const UInt8 * __restrict source_null_map)
{
    using FromFieldType = typename FromDataType::FieldType;
    using ToNativeType = typename ToDataType::FieldType::NativeType;

    static constexpr bool has_nullmap = !std::is_same_v<ReturnType, void>;

    if constexpr (std::is_same_v<FromFieldType, BFloat16>)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Conversion from BFloat16 to Decimal is not implemented");
    }
    else if constexpr (is_floating_point<FromFieldType>)
    {
        const auto multiplier = static_cast<FromFieldType>(DecimalUtils::scaleMultiplier<ToNativeType>(scale));
        for (size_t i = 0; i < size; ++i)
        {
            bool overflow = !isFinite(from[i]);
            FromFieldType out = from[i] * multiplier;

            overflow |= out <= static_cast<FromFieldType>(std::numeric_limits<ToNativeType>::min())
                     || out >= static_cast<FromFieldType>(std::numeric_limits<ToNativeType>::max());

            if constexpr (has_nullmap)
            {
                nullmap[i] = overflow;
                to[i] = overflow ? static_cast<ToNativeType>(0) : static_cast<ToNativeType>(out);
            }
            else
            {
                if (overflow)
                {
                    /// The value under a NULL of the source is any value.
                    if (has_source_null_map && source_null_map[i])
                    {
                        to[i] = static_cast<ToNativeType>(0);
                        continue;
                    }
                    if (!isFinite(from[i]))
                        throw Exception(ErrorCodes::DECIMAL_OVERFLOW,
                            "{} convert overflow. Cannot convert infinity or NaN to decimal",
                            ToDataType::family_name);
                    else
                        throw Exception(ErrorCodes::DECIMAL_OVERFLOW,
                            "{} convert overflow. Float is out of Decimal range",
                            ToDataType::family_name);
                }
                to[i] = static_cast<ToNativeType>(out);
            }
        }
    }
    else
    {
        /// For integer types, widen to match convertToDecimalImpl which delegates to
        /// convertDecimalsImpl. The intermediate type must be at least as wide as both:
        ///   1. The source intermediate: 512-bit ints → Int512, other big ints → Int256, UInt64 → Int128, else → Int64
        ///   2. The target ToNativeType (e.g. Int128 for Decimal128)
        /// convertDecimalsImpl picks MaxNativeType = max(sizeof(From), sizeof(To)).
        using FromIntermediate = std::conditional_t<(sizeof(FromFieldType) > sizeof(Int256)), Int512,
                                 std::conditional_t<is_big_int_v<FromFieldType>, Int256,
                                 std::conditional_t<std::is_same_v<FromFieldType, UInt64>, Int128, Int64>>>;
        using WideType = std::conditional_t<(sizeof(FromIntermediate) > sizeof(ToNativeType)),
                                            FromIntermediate, ToNativeType>;

        if (scale == 0)
        {
            /// Fast path: scale 0 means multiplier is 1, just widen and bounds-check.
            /// This avoids expensive wide multiplication (especially for Int256).
            for (size_t i = 0; i < size; ++i)
            {
                WideType converted_value = static_cast<WideType>(from[i]);
                bool overflow = !fitsIntermediate<WideType>(from[i])
                             || converted_value < std::numeric_limits<ToNativeType>::min()
                             || converted_value > std::numeric_limits<ToNativeType>::max();

                if constexpr (has_nullmap)
                {
                    nullmap[i] = overflow;
                    to[i] = overflow ? static_cast<ToNativeType>(0) : static_cast<ToNativeType>(converted_value);
                }
                else
                {
                    if (overflow)
                    {
                        /// The value under a NULL of the source is any value.
                        if (has_source_null_map && source_null_map[i])
                        {
                            to[i] = static_cast<ToNativeType>(0);
                            continue;
                        }
                        throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "{} convert overflow", std::string(ToDataType::family_name));
                    }
                    to[i] = static_cast<ToNativeType>(converted_value);
                }
            }
        }
        else
        {
            const WideType multiplier = DecimalUtils::scaleMultiplier<WideType>(scale);
            const auto [min_value, max_value] = scaledSourceBounds<FromFieldType, ToNativeType>(multiplier);
            const auto to_multiplier = static_cast<ToNativeType>(multiplier);
            /// At x86-64-v3 with `__AVX2__` the loop and SLP vectorizers widen the per-row Int128
            /// stores into YMM/XMM packs (`vmovq`/`vpunpcklqdq`/`vmovdqu`) wrapping the BMI2
            /// `mulxq`, regressing `sum #16`/`decimal_casts #2` ~7-12%. Plain GPR stores keep the
            /// `mulxq` v3 win.
#if defined(__clang__) && defined(__AVX2__)
#pragma clang loop vectorize(disable) interleave(disable)
#endif
            for (size_t i = 0; i < size; ++i)
            {
                bool overflow = from[i] > max_value;
                if constexpr (is_signed_v<FromFieldType>)
                    overflow |= from[i] < min_value;
                ToNativeType converted_value = common::mulIgnoreOverflow(static_cast<ToNativeType>(from[i]), to_multiplier);

                if constexpr (has_nullmap)
                {
                    nullmap[i] = overflow;
                    to[i] = overflow ? static_cast<ToNativeType>(0) : converted_value;
                }
                else
                {
                    if (overflow)
                    {
                        /// The value under a NULL of the source is any value.
                        if (has_source_null_map && source_null_map[i])
                        {
                            to[i] = static_cast<ToNativeType>(0);
                            continue;
                        }
                        throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "{} convert overflow", std::string(ToDataType::family_name));
                    }
                    to[i] = converted_value;
                }
            }
        }
    }
}

template <typename FromDataType, typename ToDataType, typename ReturnType>
requires (is_arithmetic_v<typename FromDataType::FieldType> && IsDataTypeDecimal<ToDataType>)
NO_SANITIZE_UNDEFINED void convertToDecimalBatch(
    const typename FromDataType::FieldType * __restrict from,
    typename ToDataType::FieldType * __restrict to,
    size_t size,
    UInt32 scale,
    ReturnType * __restrict nullmap,
    const UInt8 * __restrict source_null_map)
{
    if (source_null_map)
        convertToDecimalBatchImpl<true, FromDataType, ToDataType, ReturnType>(from, to, size, scale, nullmap, source_null_map);
    else
        convertToDecimalBatchImpl<false, FromDataType, ToDataType, ReturnType>(from, to, size, scale, nullmap, nullptr);
}

#define DISPATCH(FROM_DATA_TYPE, TO_DATA_TYPE) \
    template void convertToDecimalImpl<FROM_DATA_TYPE, TO_DATA_TYPE>(const typename FROM_DATA_TYPE::FieldType & value, UInt32 scale, typename TO_DATA_TYPE::FieldType & result);  \
    template bool convertToDecimalImpl<FROM_DATA_TYPE, TO_DATA_TYPE>(const typename FROM_DATA_TYPE::FieldType & value, UInt32 scale, typename TO_DATA_TYPE::FieldType & result);
#define INVOKE(X) FOR_EACH_ARITHMETIC_TYPE_PASS(DISPATCH, X)
FOR_EACH_DECIMAL_TYPE(INVOKE);
#undef INVOKE
#undef DISPATCH

#define DISPATCH(FROM_DATA_TYPE, TO_DATA_TYPE) \
    template void convertToDecimalBatch<FROM_DATA_TYPE, TO_DATA_TYPE, void>(const typename FROM_DATA_TYPE::FieldType * __restrict, typename TO_DATA_TYPE::FieldType * __restrict, size_t, UInt32, void *, const UInt8 * __restrict); \
    template void convertToDecimalBatch<FROM_DATA_TYPE, TO_DATA_TYPE, UInt8>(const typename FROM_DATA_TYPE::FieldType * __restrict, typename TO_DATA_TYPE::FieldType * __restrict, size_t, UInt32, UInt8 *, const UInt8 * __restrict);
#define INVOKE(X) FOR_EACH_ARITHMETIC_TYPE_PASS(DISPATCH, X)
FOR_EACH_DECIMAL_TYPE(INVOKE);
#undef INVOKE
#undef DISPATCH


template <typename FromDataType, typename ToDataType>
requires (is_arithmetic_v<typename FromDataType::FieldType> && IsDataTypeDecimal<ToDataType>)
inline typename ToDataType::FieldType convertToDecimal(const typename FromDataType::FieldType & value, UInt32 scale)
{
    typename ToDataType::FieldType result;
    convertToDecimalImpl<FromDataType, ToDataType, void>(value, scale, result);
    return result;
}

#define DISPATCH(FROM_DATA_TYPE, TO_DATA_TYPE) \
    template typename TO_DATA_TYPE::FieldType convertToDecimal<FROM_DATA_TYPE, TO_DATA_TYPE>(const typename FROM_DATA_TYPE::FieldType & value, UInt32 scale);
#define INVOKE(X) FOR_EACH_ARITHMETIC_TYPE_PASS(DISPATCH, X)
FOR_EACH_DECIMAL_TYPE(INVOKE);
#undef INVOKE
#undef DISPATCH


template <typename FromDataType, typename ToDataType>
requires (is_arithmetic_v<typename FromDataType::FieldType> && IsDataTypeDecimal<ToDataType>)
inline bool tryConvertToDecimal(const typename FromDataType::FieldType & value, UInt32 scale, typename ToDataType::FieldType& result)
{
    return convertToDecimalImpl<FromDataType, ToDataType, bool>(value, scale, result);
}

#define DISPATCH(FROM_DATA_TYPE, TO_DATA_TYPE) \
    template bool tryConvertToDecimal<FROM_DATA_TYPE, TO_DATA_TYPE>(const typename FROM_DATA_TYPE::FieldType & value, UInt32 scale, typename TO_DATA_TYPE::FieldType& result);
#define INVOKE(X) FOR_EACH_ARITHMETIC_TYPE_PASS(DISPATCH, X)
FOR_EACH_DECIMAL_TYPE(INVOKE);
#undef INVOKE
#undef DISPATCH


template <typename T>
DataTypePtr createDecimalMaxPrecision(UInt64 scale)
{
    return make_intrusive<DataTypeDecimal<T>>(static_cast<UInt32>(DecimalUtils::max_precision<T>), static_cast<UInt32>(scale));
}

template DataTypePtr createDecimalMaxPrecision<Decimal32>(UInt64 scale);
template DataTypePtr createDecimalMaxPrecision<Decimal64>(UInt64 scale);
template DataTypePtr createDecimalMaxPrecision<Decimal128>(UInt64 scale);
template DataTypePtr createDecimalMaxPrecision<Decimal256>(UInt64 scale);
template DataTypePtr createDecimalMaxPrecision<Decimal512>(UInt64 scale);

size_t getDecimalMinimalByteSize(UInt32 precision)
{
    UInt512 max_value = 1;
    for (UInt32 i = 0; i < precision; ++i)
        max_value *= 10;
    max_value -= 1;

    /// One bit is taken by the sign, hence `8 * bytes - 1`.
    size_t bytes = 1;
    while (bytes < sizeof(UInt512) && (max_value >> (8 * bytes - 1)) != 0)
        ++bytes;
    return bytes;
}

/// Explicit template instantiations.
template class DataTypeDecimal<Decimal32>;
template class DataTypeDecimal<Decimal64>;
template class DataTypeDecimal<Decimal128>;
template class DataTypeDecimal<Decimal256>;
template class DataTypeDecimal<Decimal512>;

void registerDataTypeDecimal(DataTypeFactory & factory)
{
    factory.registerDataType("Decimal32", createExact<Decimal32>, DataTypeFactory::Case::Insensitive,
        Documentation{
            .description = "A fixed-point decimal with a fixed bit width; equivalent to `Decimal(P, S)` with a fixed precision range. See the `Decimal` entry for full documentation.",
            .syntax = "Decimal32(S)",
            .related = {"Decimal"},
        });
    factory.registerDataType("Decimal64", createExact<Decimal64>, DataTypeFactory::Case::Insensitive,
        Documentation{
            .description = "A fixed-point decimal with a fixed bit width; equivalent to `Decimal(P, S)` with a fixed precision range. See the `Decimal` entry for full documentation.",
            .syntax = "Decimal64(S)",
            .related = {"Decimal"},
        });
    factory.registerDataType("Decimal128", createExact<Decimal128>, DataTypeFactory::Case::Insensitive,
        Documentation{
            .description = "A fixed-point decimal with a fixed bit width; equivalent to `Decimal(P, S)` with a fixed precision range. See the `Decimal` entry for full documentation.",
            .syntax = "Decimal128(S)",
            .related = {"Decimal"},
        });
    factory.registerDataType("Decimal256", createExact<Decimal256>, DataTypeFactory::Case::Insensitive,
        Documentation{
            .description = "A fixed-point decimal with a fixed bit width; equivalent to `Decimal(P, S)` with a fixed precision range. See the `Decimal` entry for full documentation.",
            .syntax = "Decimal256(S)",
            .related = {"Decimal"},
        });
    factory.registerDataType("Decimal512", createExact<Decimal512>, DataTypeFactory::Case::Insensitive,
        Documentation{
            .description = "A fixed-point decimal with a fixed bit width; equivalent to `Decimal(P, S)` with a fixed precision range. See the `Decimal` entry for full documentation.",
            .syntax = "Decimal512(S)",
            .related = {"Decimal"},
        });

    factory.registerDataType("Decimal", create, DataTypeFactory::Case::Insensitive,
        Documentation{
            .description = R"DOCS_MD(
Signed fixed-point numbers that keep precision during add, subtract and multiply operations. For division least significant digits are discarded (not rounded).

## Parameters {#parameters}

- P - precision. Valid range: \[ 1 : 153 \]. Determines how many decimal digits number can have (including fraction). By default, the precision is 10.
- S - scale. Valid range: \[ 0 : P \]. Determines how many decimal digits fraction can have.

Decimal(P) is equivalent to Decimal(P, 0). Similarly, the syntax Decimal is equivalent to Decimal(10, 0).

Depending on P parameter value Decimal(P, S) is a synonym for:
- P from \[ 1 : 9 \] - for Decimal32(S)
- P from \[ 10 : 18 \] - for Decimal64(S)
- P from \[ 19 : 38 \] - for Decimal128(S)
- P from \[ 39 : 76 \] - for Decimal256(S)
- P from \[ 77 : 153 \] - for Decimal512(S)

## Decimal Value Ranges {#decimal-value-ranges}

- Decimal(P, S) - (-1 \* 10^(P - S), 1 \* 10^(P - S))
- Decimal32(S) - (-1 \* 10^(9 - S), 1 \* 10^(9 - S))
- Decimal64(S) - (-1 \* 10^(18 - S), 1 \* 10^(18 - S))
- Decimal128(S) - (-1 \* 10^(38 - S), 1 \* 10^(38 - S))
- Decimal256(S) - (-1 \* 10^(76 - S), 1 \* 10^(76 - S))
- Decimal512(S) - (-1 \* 10^(153 - S), 1 \* 10^(153 - S))

For example, Decimal32(4) can contain numbers from -99999.9999 to 99999.9999 with 0.0001 step.

## Internal Representation {#internal-representation}

Internally data is represented as normal signed integers with respective bit width. Real value ranges that can be stored in memory are a bit larger than specified above, which are checked only on conversion from a string.

Modern CPUs have no arithmetic on 256-bit and 512-bit integers, so the operations on `Decimal256` and `Decimal512` are emulated, and these types work significantly slower than `Decimal32` and `Decimal64`. 128-bit arithmetic is often supported in part (addition with carry, multiplication of 64-bit numbers with a 128-bit result), so `Decimal128` is slower than `Decimal64`, but not by as much.

## Operations and Result Type {#operations-and-result-type}

Addition, subtraction and division of Decimals result in the wider of the types of the arguments (with any order of arguments).

- `Decimal64(S1) <op> Decimal32(S2) -> Decimal64(S)`
- `Decimal128(S1) <op> Decimal32(S2) -> Decimal128(S)`
- `Decimal128(S1) <op> Decimal64(S2) -> Decimal128(S)`
- `Decimal256(S1) <op> Decimal<32|64|128>(S2) -> Decimal256(S)`
- `Decimal512(S1) <op> Decimal<32|64|128|256>(S2) -> Decimal512(S)`

Rules for scale:

- add, subtract: S = max(S1, S2).
- divide: S = S1.

Multiplication of Decimals is exact. The precision of the result is the sum of the precisions of the arguments, and the scale is the sum of the scales, so every product fits into the result type:

- `Decimal(P1, S1) * Decimal(P2, S2) -> Decimal(P1 + P2, S1 + S2)`

The result can be wider than both arguments: `Decimal64(S1) * Decimal64(S2)` is `Decimal(36, S1 + S2)`, which is stored in 128 bits, because `Decimal64` has the precision of 18. With lesser declared precisions the result stays narrow: `Decimal(12, 2) * Decimal(6, 4)` is `Decimal(18, 6)`, which is stored in 64 bits. The precision of the result is limited by 153, the maximum for Decimal, so only a product with Decimal512 can overflow.

```sql
SELECT toDecimal64(12.5, 2) AS a, toDecimal64(1.075, 6) AS b, a * b AS c, toTypeName(c)
```

```text
┌────a─┬─────b─┬───────c─┬─toTypeName(c)──┐
│ 12.5 │ 1.075 │ 13.4375 │ Decimal(36, 8) │
└──────┴───────┴─────────┴────────────────┘
```

To get the product in a narrower type or with another scale, convert it explicitly, for example `CAST(a * b AS Decimal(18, 4))`, or use the function [multiplyDecimal](/reference/functions/regular-functions/arithmetic-functions#multiplyDecimal). The excessive digits of the fraction are discarded.

Before version 27.1, the product had the wider of the types of the arguments with the scale `S1 + S2`, and it often did not fit there: `Decimal64(9) * Decimal64(9)` was `Decimal(18, 18)`, which holds only numbers below ten. The setting [decimal_multiplication_extends_precision](/reference/settings/session-settings#decimal_multiplication_extends_precision) can be disabled to return this result type.

For similar operations between Decimal and integers, the result is Decimal of the same size as an argument.

Operations between Decimal and Float32/Float64 are not defined. If you need them, you can explicitly cast one of argument using toDecimal32, toDecimal64, toDecimal128, toDecimal256, toDecimal512 or toFloat32, toFloat64 builtins. Keep in mind that the result will lose precision and type conversion is a computationally expensive operation.

Some functions on Decimal return result as Float64 (for example, var or stddev). Intermediate calculations might still be performed in Decimal, which might lead to different results between Float64 and Decimal inputs with the same values.

## Overflow Checks {#overflow-checks}

During calculations on Decimal, integer overflows might happen. Excessive digits in a fraction are discarded (not rounded). Excessive digits in integer part will lead to an exception.

<Warning>
For Decimal128, Decimal256 and Decimal512, the overflow is not checked in division, and in the multiplication that brings the operands of an addition or a subtraction to a common scale: an incorrect result is returned, and no exception is thrown. The multiplication, and the addition and the subtraction of operands of the same scale are checked.
</Warning>

```sql
SELECT toDecimal32(2, 4) AS x, x / 3
```

```text
┌──────x─┬─divide(toDecimal32(2, 4), 3)─┐
│ 2.0000 │                       0.6666 │
└────────┴──────────────────────────────┘
```

```sql
SELECT toDecimal32(4.2, 8) AS x, x * x
```

```text
┌───x─┬─multiply(x, x)─┐
│ 4.2 │          17.64 │
└─────┴────────────────┘
```

```sql
SELECT toDecimal32(4.2, 8) AS x, 6 * x
```

```text
DB::Exception: Decimal math overflow.
```

Overflow checks lead to operations slowdown. If it is known that overflows are not possible, it makes sense to disable checks using `decimal_check_overflow` setting. When checks are disabled and overflow happens, the result will be incorrect:

```sql
SET decimal_check_overflow = 0;
SELECT toDecimal32(4.2, 8) AS x, 6 * x
```

```text
┌──────────x─┬─multiply(6, toDecimal32(4.2, 8))─┐
│ 4.20000000 │                     -17.74967296 │
└────────────┴──────────────────────────────────┘
```

With `decimal_check_overflow` enabled (the default), a comparison of values with different scales is exact, even when a value does not fit into the type at the common scale:

```sql
SELECT toDecimal32(1, 8) < 100
```

```text
1
```

**See also**
- [isDecimalOverflow](/reference/functions/regular-functions/other-functions#isDecimalOverflow)
- [countDigits](/reference/functions/regular-functions/other-functions#countDigits)
)DOCS_MD",
            .syntax = "Decimal(P, S)",
            .related = {"Decimal32", "Decimal64", "Decimal128", "Decimal256", "Decimal512"},
        });
    factory.registerAlias("DEC", "Decimal", DataTypeFactory::Case::Insensitive);
    factory.registerAlias("NUMERIC", "Decimal", DataTypeFactory::Case::Insensitive);
    factory.registerAlias("FIXED", "Decimal", DataTypeFactory::Case::Insensitive);
}

}
