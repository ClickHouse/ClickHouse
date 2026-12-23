#pragma once

#include <Common/Geometry/Predicates.h>
#include <Common/IntervalKind.h>
#include <Core/Field.h>
#include <DataTypes/IDataType.h>
#include <base/Decimal.h>
#include <base/extended_types.h>

#include <optional>

namespace DB
{

class IColumn;
class ReadBuffer;
class WriteBuffer;

/// max gap between the keys of an ASOF JOIN, in the units of the common key type
struct AsofToleranceLimit
{
    /// for integer, decimal, date and time keys
    UInt512 ticks = 0;
    /// for float keys
    Float64 fraction = 0;

    /// the check for two rows of key columns, chosen once for the key type
    bool (*columns_contain)(const AsofToleranceLimit &, const IColumn &, size_t, const IColumn &, size_t) = nullptr;

    /// expects hi >= lo
    template <typename T>
    bool contains(const T & hi, const T & lo) const
    {
        if constexpr (is_floating_point<T>)
        {
            const auto high = static_cast<Float64>(hi);
            const auto low = static_cast<Float64>(lo);
            const Float64 gap = high - low;
            if (gap != fraction)
                return gap < fraction;

            /// the gap is rounded, so its rounding error decides
            return Geo::Expansion::twoDiffTail(high, low, gap) <= 0;
        }
        else if constexpr (is_decimal<T>)
        {
            return contains(hi.value, lo.value);
        }
        else
        {
            /// the unsigned difference cannot overflow
            using Gap = make_unsigned_t<T>;
            return static_cast<Gap>(static_cast<Gap>(hi) - static_cast<Gap>(lo)) <= static_cast<Gap>(ticks);
        }
    }

    bool contains(const IColumn & hi, size_t hi_row, const IColumn & lo, size_t lo_row) const
    {
        return columns_contain(*this, hi, hi_row, lo, lo_row);
    }
};

/// TOLERANCE of an ASOF JOIN as written in the query
struct AsofTolerance
{
    /// a number in the units of the key, or the count of an interval
    Field value;
    std::optional<IntervalKind> interval_kind;

    AsofToleranceLimit prepare(const DataTypePtr & key_type) const;

    void serialize(WriteBuffer & out) const;
    static AsofTolerance deserialize(ReadBuffer & in);
};

}
