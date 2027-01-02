#pragma once

#include <Columns/IColumn_fwd.h>
#include <Columns/ColumnNullable.h>
#include <base/types.h>
#include <Common/VectorWithMemoryTracking.h>

#include <limits>
#include <optional>
#include <span>

namespace DB
{

/// The bounds are converted to `UInt64` with `sign_bit` flipped, so the values of a signed column keep their order.
struct JoinKeyValueRange
{
    UInt64 min = std::numeric_limits<UInt64>::max();
    UInt64 max = 0;
    /// The top bit for a signed column, 0 for an unsigned one.
    UInt64 sign_bit = 0;
    /// In bytes.
    size_t width = 0;

    [[nodiscard]] bool empty() const { return min > max; }
    void merge(const JoinKeyValueRange & other);
};

/// Skips rows with a `NULL` key. Returns false if a column does not hold integers of at most 64 bits, or if the ranges do not fit.
bool updateJoinKeyValueRanges(const ColumnRawPtrs & key_columns, std::optional<NullMapView> null_map, std::span<JoinKeyValueRange> ranges);

/// Packs the integer keys of a row into one `UInt64`: the offset of each key from the minimum of its range, side by side.
class PackedIntegerJoinKeys
{
public:
    /// The packed key of a row with a value outside its range.
    static constexpr UInt64 out_of_range = std::numeric_limits<UInt64>::max();

    /// Returns nothing if a range is empty or the ranges do not fit.
    static std::optional<PackedIntegerJoinKeys> tryCreate(std::span<const JoinKeyValueRange> ranges);

    /// The columns must have the types that the ranges were made from.
    [[nodiscard]] ColumnPtr pack(const ColumnRawPtrs & key_columns) const;

    /// The value of key `position` in `packed`, zero-extended from the width of its column.
    [[nodiscard]] UInt64 unpack(UInt64 packed, size_t position) const;

    [[nodiscard]] size_t numKeys() const { return keys.size(); }
    [[nodiscard]] size_t bits() const { return total_bits; }

private:
    struct Key
    {
        /// The bits of the minimum as the column stores it, extended to `UInt64`.
        UInt64 min_value;
        UInt64 span;
        UInt64 offset_mask;
        UInt64 value_mask;
        size_t shift;
    };

    VectorWithMemoryTracking<Key> keys;
    size_t total_bits = 0;
};

}
