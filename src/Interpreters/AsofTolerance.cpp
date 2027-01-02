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

#include <fmt/format.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

template <typename T>
static bool columnsContain(const AsofToleranceLimit & limit, const IColumn & hi, size_t hi_row, const IColumn & lo, size_t lo_row)
{
    using Column = ColumnVectorOrDecimal<T>;
    return limit.contains(assert_cast<const Column &>(hi).getElement(hi_row), assert_cast<const Column &>(lo).getElement(lo_row));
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
            "ASOF JOIN TOLERANCE {}{} is not valid for the key of type {}: expected a non-negative integer in the units of "
            "an integer, date or time key, or an interval of fixed length that is a whole number of units of a date or time key",
            value.dump(), interval_kind ? fmt::format(" {}", interval_kind->toKeyword()) : "", type->getName());
    };

    /// float and decimal keys are future work, their bounds need exact conversions
    if (!(unit || which.isInt() || which.isUInt()) || (interval_kind && !(unit && interval_kind->isFixedLength())))
        throw invalid();

    /// strict: a negative or fractional value gives null
    const Field converted = tryConvertFieldToType(value, DataTypeUInt512(), nullptr, {}, /*strict=*/ true);
    if (converted.isNull())
        throw invalid();

    AsofToleranceLimit limit;
    limit.ticks = converted.safeGet<UInt512>();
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

    callOnBasicType<void, true, false, false, true>(type->getTypeId(), [&](const auto & types)
    {
        limit.columns_contain = columnsContain<typename std::decay_t<decltype(types)>::RightType>;
        return true;
    });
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
