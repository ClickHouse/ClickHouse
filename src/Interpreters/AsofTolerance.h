#pragma once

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
    UInt512 ticks = 0;

    /// the check for two rows of key columns, chosen once for the key type
    bool (*columns_contain)(const AsofToleranceLimit &, const IColumn &, size_t, const IColumn &, size_t) = nullptr;

    /// expects hi >= lo
    template <typename T>
    [[nodiscard]] bool contains(const T & hi, const T & lo) const
    {
        if constexpr (is_decimal<T>)
        {
            return contains(hi.value, lo.value);
        }
        else if constexpr (is_integer<T>)
        {
            /// the unsigned difference cannot overflow
            using Gap = make_unsigned_t<T>;
            return static_cast<Gap>(static_cast<Gap>(hi) - static_cast<Gap>(lo)) <= static_cast<Gap>(ticks);
        }
        else
        {
            /// float keys do not get here, see prepare
            return false;
        }
    }

    [[nodiscard]] bool contains(const IColumn & hi, size_t hi_row, const IColumn & lo, size_t lo_row) const
    {
        return columns_contain(*this, hi, hi_row, lo, lo_row);
    }
};

/// TOLERANCE of an ASOF JOIN as written in the query
struct AsofTolerance
{
    /// an integer in the units of the key, or the count of an interval
    Field value;
    std::optional<IntervalKind> interval_kind;

    [[nodiscard]] AsofToleranceLimit prepare(const DataTypePtr & key_type) const;

    void serialize(WriteBuffer & out) const;
    static AsofTolerance deserialize(ReadBuffer & in);
};

}
