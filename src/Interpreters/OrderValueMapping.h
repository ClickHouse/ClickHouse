#pragma once

#include <Core/SortDescription.h>
#include <Core/Types.h>

#include <optional>

namespace DB
{

class IColumn;
class IDataType;

/// Maps the values of a sort column to unsigned 64-bit numbers that keep its order: a value that comes
/// earlier in the order never maps to a larger number, and values that tie map to one number. The direction
/// of the sort column decides which values come first, and its NULLs direction decides whether a NULL or a
/// NaN maps to the first or the last number. A mapping is lossy when different values can map to one number,
/// so that their rows tie, as strings that share their first 8 bytes do.
///
/// It supports integers, dates, times, enums and decimals of up to 8 bytes; floats, where `-0.` and `0.` map
/// to one number; integers and decimals of 16 or 32 bytes by their top 8 bytes, and `String` and
/// `FixedString` by their first 8 bytes, which are lossy; and each of them inside `Nullable`, which is lossy
/// because a NULL takes the first or the last number, which a value can take as well, and inside
/// `LowCardinality`. It does not support a collation, which sorts strings in another order than their bytes.
///
/// Example: for `ORDER BY t DESC`, the `Int8` values 1 and -1 map to 0x7FFF'FFFF'FFFF'FFFE and
/// 0x8000'0000'0000'0000, so 1 comes first.
class OrderValueMapping
{
public:
    /// The mapping of the values of `type` sorted by `sort_column`, or nothing when it is not supported.
    static std::optional<OrderValueMapping> tryCreate(const IDataType & type, const SortColumnDescription & sort_column);

    /// Maps the values of the first `num_rows` rows of `column` into `out`. The caller guarantees that
    /// `column` has the type of `tryCreate` and holds its values in place: it is not constant, sparse or
    /// replicated.
    void map(const IColumn & column, size_t num_rows, UInt64 * out) const;

    /// Whether different values can map to one number, so that their rows tie.
    [[nodiscard]] bool isLossy() const { return lossy; }

private:
    enum class Kind : uint8_t
    {
        /// Integers of up to 8 bytes, and the types that they represent: dates, times, enums and decimals.
        Integer,
        Float,
        /// Integers and decimals of 16 or 32 bytes, by their top 8 bytes.
        WideInteger,
        /// `String` and `FixedString`, by their first 8 bytes.
        StringPrefix,
    };

    OrderValueMapping() = default;

    /// Maps the values of a column of the type inside `LowCardinality`: its NULLs to `null_value`, and the
    /// other values by `mapNested`.
    void mapWithNulls(const IColumn & column, size_t num_rows, UInt64 * out) const;
    /// Maps the values of a column of the type inside `Nullable` and `LowCardinality`.
    void mapNested(const IColumn & column, size_t num_rows, UInt64 * out) const;

    Kind kind = Kind::Integer;
    /// The size of a value of the nested type, for the kinds of numbers.
    size_t size = 0;
    bool is_signed = false;
    bool nullable = false;
    bool low_cardinality = false;
    bool lossy = false;
    /// Flips the sign bit of signed integers, so that they compare as unsigned ones, and all bits for a
    /// descending order.
    UInt64 mask = 0;
    /// The number of a NULL and of a NaN.
    UInt64 null_value = 0;
};

}
