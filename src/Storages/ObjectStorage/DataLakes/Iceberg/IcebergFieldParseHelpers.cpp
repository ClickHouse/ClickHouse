#include "config.h"
#if USE_AVRO

#include <cctype>
#include <limits>

#include <base/arithmeticOverflow.h>
#include <base/unaligned.h>
#include <Common/Exception.h>
#include <Core/UUID.h>
#include <Core/DecimalFunctions.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromString.h>
#include <Storages/TimeSeries/parseTimeSeriesTypes.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergFieldParseHelpers.h>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
}

namespace Iceberg
{

Int64 fieldToInt64(const Field & value, std::string_view context, std::string_view arg_name)
{
    if (value.getType() == Field::Types::Int64)
        return value.safeGet<Int64>();
    if (value.getType() == Field::Types::UInt64)
    {
        UInt64 v = value.safeGet<UInt64>();
        if (v > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} '{}' is too large: {}", context, arg_name, v);
        return static_cast<Int64>(v);
    }
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} expects '{}' to be an integer literal", context, arg_name);
}

bool fieldToBool(const Field & value, std::string_view context, std::string_view arg_name)
{
    if (value.getType() == Field::Types::Bool)
        return value.safeGet<bool>();
    if (value.getType() == Field::Types::UInt64)
        return value.safeGet<UInt64>() != 0;
    if (value.getType() == Field::Types::Int64)
        return value.safeGet<Int64>() != 0;
    if (value.getType() == Field::Types::String)
    {
        String lower = value.safeGet<String>();
        for (auto & ch : lower)
            ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));

        if (lower == "true")
            return true;
        if (lower == "false")
            return false;
    }
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} expects '{}' to be a boolean or integer literal", context, arg_name);
}

Int64 fieldToPeriodMs(const Field & value, std::string_view context, std::string_view arg_name)
{
    if (value.getType() != Field::Types::String)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "{} expects '{}' to be a duration string like '3d', '12h', '30m', '15s' or '250ms'",
            context, arg_name);

    const String & input = value.safeGet<String>();
    if (input.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} '{}' cannot be empty", context, arg_name);

    Decimal64 parsed_duration_ms;
    try
    {
        /// Scale=3 means the decimal stores milliseconds in the integer payload.
        parsed_duration_ms = parseTimeSeriesDuration(input, /* duration_scale */ 3);
    }
    catch (const Exception &)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}: invalid duration '{}' for '{}'", context, input, arg_name);
    }

    Int64 milliseconds = parsed_duration_ms.value;
    if (milliseconds < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} expects '{}' to be non-negative", context, arg_name);

    return milliseconds;
}

std::vector<Int64> fieldToInt64Array(const Field & value, std::string_view context, std::string_view arg_name)
{
    if (value.getType() != Field::Types::Array)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} expects '{}' to be an array literal", context, arg_name);

    const auto & src = value.safeGet<Array>();
    std::vector<Int64> result;
    result.reserve(src.size());
    for (const auto & elem : src)
        result.push_back(fieldToInt64(elem, context, arg_name));
    return result;
}

namespace
{

/// Iceberg store decimal values as unscaled value with two's-complement big-endian binary
/// using the minimum number of bytes for the value
/// Our decimal binary representation is little endian
/// so we cannot reuse our default code for parsing it.
///
/// NOTE: It's very weird, but Decimal values for lower bound and upper bound
/// are stored rounded, without fractional part. What is more strange
/// the integer part is rounded mathematically correctly according to fractional part.
/// Example: 17.22 -> 17, 8888.999 -> 8889, 1423.77 -> 1424.
/// I've checked two implementations: Spark and Amazon Athena and both of them
/// do this.
///
/// The problem is -- we cannot use rounded values for lower bounds and upper bounds.
/// Example: upper_bound(x) = 17.22, but it's rounded 17.00, now condition WHERE x >= 17.21 will
/// check rounded value and say: "Oh largest value is 17, so values bigger than 17.21 cannot be in this file,
/// let's skip it". But it will produce incorrect result since actual value (17.22 >= 17.21) is stored in this file.
///
/// To handle this issue we subtract 1 from the integral part for lower_bound and add 1 to integral
/// part of upper_bound. This produces: 17.22 -> [16.0, 18.0]. So this is more rough boundary,
/// but at least it doesn't lead to incorrect results.
template <typename DecimalType>
std::optional<Field> deserializeDecimalBound(const String & str, UInt32 scale, bool lower_bound, bool compensate_rounding)
{
    using NativeType = typename DecimalType::NativeType;
    using UnsignedType = make_unsigned_t<NativeType>;

    if (str.empty() || str.size() > sizeof(NativeType))
        return std::nullopt;

    /// Accumulate into the unsigned counterpart, pre-filled with the sign bits,
    /// so that the sign extension comes out of the shifts themselves.
    UnsignedType unscaled = (str[0] & 0x80) ? ~UnsignedType(0) : UnsignedType(0);
    for (const auto byte : str)
        unscaled = (unscaled << 8) | static_cast<UInt8>(byte);

    NativeType unscaled_value = static_cast<NativeType>(unscaled);

    if (compensate_rounding && scale)
    {
        /// Rounding a value that fits the precision to its integral part gives at most `10^max_precision`.
        /// A bound beyond that comes from values outside the precision or a malformed manifest.
        const NativeType rounding_limit = DecimalUtils::scaleMultiplier<NativeType>(DecimalUtils::max_precision<DecimalType>);
        if (unscaled_value > rounding_limit || unscaled_value < -rounding_limit)
            return std::nullopt;

        NativeType scaler = lower_bound ? -10 : 10;
        for (UInt32 i = 1; i < scale; ++i)
            scaler *= 10;

        /// A widened bound outside the precision is unbounded: the data can exceed the precision, and
        /// decimal functions such as `round` and `negate` overflow on such an endpoint.
        NativeType widened_value;
        if (common::addOverflow(unscaled_value, scaler, widened_value) || widened_value >= rounding_limit
            || widened_value <= -rounding_limit)
            return lower_bound ? Field(NEGATIVE_INFINITY) : Field(POSITIVE_INFINITY);

        unscaled_value = widened_value;
    }

    return DecimalField<DecimalType>(unscaled_value, scale);
}

}

std::optional<Field> deserializeDecimalFromBinaryRepr(
    const String & str, const IDataType & decimal_type, bool lower_bound, bool compensate_rounding)
{
    if (!WhichDataType(decimal_type).isDecimal())
        return std::nullopt;

    const UInt32 scale = getDecimalScale(decimal_type);
    if (checkDecimal<Decimal32>(decimal_type))
        return deserializeDecimalBound<Decimal32>(str, scale, lower_bound, compensate_rounding);
    if (checkDecimal<Decimal64>(decimal_type))
        return deserializeDecimalBound<Decimal64>(str, scale, lower_bound, compensate_rounding);
    if (checkDecimal<Decimal128>(decimal_type))
        return deserializeDecimalBound<Decimal128>(str, scale, lower_bound, compensate_rounding);
    if (checkDecimal<Decimal256>(decimal_type))
        return deserializeDecimalBound<Decimal256>(str, scale, lower_bound, compensate_rounding);
    return std::nullopt;
}

std::optional<Field> deserializeFieldFromBinaryRepr(
    const String & str, const DataTypePtr & expected_type, bool lower_bound, bool compensate_rounding)
{
    auto non_nullable_type = removeNullable(expected_type);
    if (WhichDataType(non_nullable_type).isDecimal())
        return deserializeDecimalFromBinaryRepr(str, *non_nullable_type, lower_bound, compensate_rounding);
    if (non_nullable_type->getTypeId() == TypeIndex::Variant || non_nullable_type->getTypeId() == TypeIndex::Dynamic)
        return std::nullopt;
    /// The spec serializes a `uuid` bound as 16 big-endian bytes and orders the pair by unsigned
    /// byte comparison, while ClickHouse orders `UUID` by its second half. The two orders
    /// disagree, so even a byte-swapped pair can exclude a value the file holds.
    if (non_nullable_type->getTypeId() == TypeIndex::UUID)
        return std::nullopt;
    /// `UUID2` orders by the canonical big-endian bytes, which is the order of the spec. Its binary
    /// serialization reads exactly these 16 bytes, whereas `insertData` would copy them as the raw
    /// in-memory value.
    if (non_nullable_type->getTypeId() == TypeIndex::UUID2)
    {
        if (str.size() != sizeof(UUID))
            return std::nullopt;
        ReadBufferFromString buf(str);
        Field result;
        non_nullable_type->getDefaultSerialization()->deserializeBinary(result, buf, FormatSettings{});
        return result;
    }

    /// `insertData` of a fixed-size column ignores the length and reads the width of the type, so a
    /// shorter bound would read past the buffer. Iceberg keeps the bound as written, which for a
    /// promoted column (`int` -> `long`) is narrower than the column is now.
    if (non_nullable_type->haveMaximumSizeOfValue() && str.size() < non_nullable_type->getSizeOfValueInMemory())
        return std::nullopt;

    auto column = non_nullable_type->createColumn();
    column->insertData(str.data(), str.length());
    Field result;
    column->get(0, result);
    return result;
}

std::optional<Field> deserializeUUIDFromBinaryRepr(const String & str)
{
    if (str.size() != sizeof(UUID))
        return std::nullopt;

    UUID uuid;
    UUIDHelpers::getHighBytes(uuid) = unalignedLoadBigEndian<UInt64>(str.data());
    UUIDHelpers::getLowBytes(uuid) = unalignedLoadBigEndian<UInt64>(str.data() + sizeof(UInt64));
    return Field(uuid);
}

std::optional<Field> deserializeUUIDPointFromBinaryRepr(const String & lower, const String & upper)
{
    if (lower != upper)
        return std::nullopt;
    return deserializeUUIDFromBinaryRepr(lower);
}

}

}

#endif
