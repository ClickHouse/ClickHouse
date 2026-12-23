#include <Interpreters/AsofTolerance.h>

#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnVector.h>
#include <Common/FieldBinaryEncoding.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/assert_cast.h>
#include <Common/intExp10.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/convertFieldToType.h>

#include <cmath>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

bool AsofToleranceLimit::contains(const IColumn & hi, size_t hi_row, const IColumn & lo, size_t lo_row) const
{
    switch (hi.getDataType())
    {
#define M(TYPE) \
        case TypeIndex::TYPE: \
        { \
            using Column = ColumnVectorOrDecimal<TYPE>; \
            return contains(assert_cast<const Column &>(hi).getElement(hi_row), assert_cast<const Column &>(lo).getElement(lo_row)); \
        }
        FOR_NUMERIC_TYPES(M)
        M(Decimal32)
        M(Decimal64)
        M(Decimal128)
        M(Decimal256)
        M(Decimal512)
        M(DateTime64)
        M(Time64)
#undef M
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected column {} for ASOF JOIN TOLERANCE", hi.getName());
    }
}

/// the scaled integer of a decimal
static Int512 decimalTicks(const Field & field, bool & exact_in_float)
{
    return Field::dispatch([&](const auto & decimal) -> Int512
    {
        if constexpr (requires { decimal.getValue().value; })
        {
            /// then the integer and the power of ten are exact in Float64, and the division rounds once
            exact_in_float = decimal.getValue().value < Int512(intExp10(15)) && decimal.getScale() <= 22;
            return decimal.getValue().value;
        }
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
            "ASOF JOIN TOLERANCE {}{} is not valid for the key of type {}: expected a non-negative number in the units of the key "
            "(at most 15 digits and a scale of 22 between Float64 and Decimal), or an interval of fixed length that is a whole number of units of a date or time key",
            value.dump(), interval_kind ? fmt::format(" {}", interval_kind->toKeyword()) : "", type->getName());
    };

    const bool is_integer = unit || which.isInt() || which.isUInt();
    if (!(is_integer || which.isFloat() || which.isDecimal()) || (interval_kind && !(unit && interval_kind->isFixedLength())))
        throw invalid();

    const bool float_value = value.getType() == Field::Types::Float64;
    const bool decimal_value = Field::isDecimal(value.getType());
    bool exact_in_float = false;

    Field source = value;
    DataTypePtr target = type;
    if (which.isFloat())
    {
        /// a decimal becomes the nearest float, like a float literal
        if (decimal_value)
        {
            decimalTicks(value, exact_in_float);
            if (!exact_in_float)
                throw invalid();
            source = applyVisitor(FieldVisitorConvertToNumber<Float64>(), value);
        }
        target = make_intrusive<DataTypeFloat64>();
    }
    else if (is_integer)
    {
        /// a decimal has to be a whole number
        target = decimal_value ? createDecimalMaxPrecision<Decimal512>(0) : DataTypePtr(make_intrusive<DataTypeUInt512>());
    }
    else if (float_value)
    {
        /// through the text of the float: 0.29 * 100 is not 29
        source = toString(value.safeGet<Float64>());
    }

    /// strict: a value that the target cannot hold exactly gives null
    const Field converted = tryConvertFieldToType(source, *target, nullptr, {}, /*strict=*/ true);
    if (converted.isNull())
        throw invalid();

    AsofToleranceLimit limit;
    if (which.isFloat())
    {
        limit.fraction = converted.safeGet<Float64>();
        if (!(limit.fraction >= 0 && std::isfinite(limit.fraction)))
            throw invalid();
        return limit;
    }

    if (Field::isDecimal(converted.getType()))
    {
        const Int512 ticks = decimalTicks(converted, exact_in_float);
        if (ticks < 0)
            throw invalid();

        /// the text of a float can have more digits than the scale of the key
        if (float_value && (!exact_in_float || applyVisitor(FieldVisitorConvertToNumber<Float64>(), converted) != value.safeGet<Float64>()))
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
