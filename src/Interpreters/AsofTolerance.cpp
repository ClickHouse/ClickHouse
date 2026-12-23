#include <Interpreters/AsofTolerance.h>

#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnVector.h>
#include <Common/FieldBinaryEncoding.h>
#include <Common/assert_cast.h>
#include <Common/intExp10.h>
#include <Core/callOnTypeIndex.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/convertFieldToType.h>

#include <cmath>

#include <fmt/format.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

template <typename T>
static bool columnsContain(const AsofToleranceLimit & limit, const IColumn & hi, size_t hi_row, const IColumn & lo, size_t lo_row)
{
    using Column = ColumnVectorOrDecimal<T>;
    return limit.contains(assert_cast<const Column &>(hi).getElement(hi_row), assert_cast<const Column &>(lo).getElement(lo_row));
}

/// the scaled integer and the text of a decimal
static std::pair<Int512, String> decimalParts(const Field & field)
{
    return Field::dispatch([](const auto & decimal) -> std::pair<Int512, String>
    {
        if constexpr (requires { decimal.getValue().value; })
            return {decimal.getValue().value, toString(decimal)};
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected a Decimal for ASOF JOIN TOLERANCE");
    }, field);
}

AsofToleranceLimit AsofTolerance::prepare(const DataTypePtr & key_type) const
{
    const auto type = removeLowCardinalityAndNullable(key_type);
    const WhichDataType which(type);

    /// nanoseconds in one unit of a date or time key
    UInt64 unit = 0;
    if (which.isDate() || which.isDate32())
        unit = 86400 * 1'000'000'000ULL;
    else if (which.isDateTime() || which.isTime())
        unit = 1'000'000'000;
    else if (which.isDateTime64() || which.isTime64())
        unit = intExp10(9 - getDecimalScale(*type));

    const auto invalid = [&]
    {
        return Exception(ErrorCodes::BAD_ARGUMENTS,
            "ASOF JOIN TOLERANCE {}{} is not valid for the key of type {}: expected a non-negative number in the units of the key, "
            "or an interval of fixed length that is a whole number of units of a date or time key",
            value.dump(), interval_kind ? fmt::format(" {}", interval_kind->toKeyword()) : "", type->getName());
    };

    const bool is_integer = unit || which.isInt() || which.isUInt();
    if (!(is_integer || which.isFloat() || which.isDecimal()) || (interval_kind && !(unit && interval_kind->isFixedLength())))
        throw invalid();

    const bool decimal_value = Field::isDecimal(value.getType());

    /// between a float and a decimal go through decimal text, it rounds correctly
    Field source = value;
    DataTypePtr target = type;
    if (which.isFloat())
    {
        /// a decimal becomes the nearest float, like a float literal
        if (decimal_value)
            source = decimalParts(value).second;
        target = make_intrusive<DataTypeFloat64>();
    }
    else if (is_integer)
    {
        /// a decimal has to be a whole number
        target = decimal_value ? createDecimalMaxPrecision<Decimal512>(0) : DataTypePtr(make_intrusive<DataTypeUInt512>());
    }
    else if (value.getType() == Field::Types::Float64)
    {
        /// the nearest value of the key scale, it must read back as the same float
        const Float64 number = value.safeGet<Float64>();
        String text = fmt::format("{:.{}f}", number, getDecimalScale(*type));
        if (parseFromString<Float64>(text) != number)
            throw invalid();
        source = std::move(text);
    }

    /// strict: a value that the target cannot hold exactly gives null
    const Field converted = tryConvertFieldToType(source, *target, nullptr, {}, /*strict=*/ true);
    if (converted.isNull())
        throw invalid();

    AsofToleranceLimit limit;
    callOnBasicType<void, true, true, true, true>(type->getTypeId(), [&](const auto & types)
    {
        limit.columns_contain = columnsContain<typename std::decay_t<decltype(types)>::RightType>;
        return true;
    });

    if (which.isFloat())
    {
        limit.fraction = converted.safeGet<Float64>();
        if (!(limit.fraction >= 0 && std::isfinite(limit.fraction)))
            throw invalid();
        return limit;
    }

    if (Field::isDecimal(converted.getType()))
    {
        const Int512 ticks = decimalParts(converted).first;
        if (ticks < 0)
            throw invalid();
        limit.ticks = static_cast<UInt512>(ticks);
    }
    else
        limit.ticks = converted.safeGet<UInt512>();

    if (is_integer)
    {
        if (interval_kind)
        {
            limit.ticks *= static_cast<UInt64>(interval_kind->toAvgNanoseconds());
            if (limit.ticks % unit != 0)
                throw invalid();
            limit.ticks /= unit;
        }

        /// more than the largest gap between two keys
        const size_t bits = 8 * type->getSizeOfValueInMemory();
        if (bits < 512 && (limit.ticks >> bits) != 0)
            throw invalid();
    }
    return limit;
}

void AsofTolerance::serialize(WriteBuffer & out) const
{
    writeFieldBinary(value, out);
    writeIntBinary(static_cast<UInt8>(interval_kind.has_value()), out);
    if (interval_kind)
        writeIntBinary(interval_kind->toBinary(), out);
}

AsofTolerance AsofTolerance::deserialize(ReadBuffer & in)
{
    AsofTolerance tolerance;
    tolerance.value = readFieldBinary(in);

    UInt8 kind = 0;
    readIntBinary(kind, in);
    if (kind)
    {
        readIntBinary(kind, in);
        tolerance.interval_kind = IntervalKind::fromBinary(kind);
    }
    return tolerance;
}

}
