#pragma once

#include <Columns/IColumn.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/ChunkHints.h>
#include <base/defines.h>
#include <base/types.h>

#include <optional>


namespace DB
{

/// What is known about the `GROUP BY` keys of a block without looking at its data. Parallel to the keys.
struct AggregationKeyHints
{
    VectorWithMemoryTracking<std::optional<IntegerRangeHint>> ranges;
};

/// Whether the column holds integers of at most 64 bits in a contiguous array: numbers, dates, enums, decimals.
/// Floating point numbers are not, because `-0.` and `0.` are the same key with different bits.
bool isIntegerLikeColumn(const IColumn & column, bool & is_signed);

/// The bounds of the values of the rows `[row_begin, row_end)` of an integer-like column. The range must not be empty.
IntegerRangeHint calculateIntegerRange(const IColumn & column, size_t row_begin, size_t row_end);

/** Speculative aggregation by narrow keys.
  *
  * If the values of every `GROUP BY` key of the blocks seen so far lie in a narrow range, the keys of a row are
  * packed into one number of 8 or 16 bits: the difference of every key with a base takes a few bits of it. This number
  * is the key of a lookup table (`key8` or `key16` method), which is several times faster than a hash table with the
  * keys of the declared types, and many times faster if there are several keys.
  *
  * The choice is speculative: the range is known only for the blocks seen so far. A block out of the range either makes
  * the table repacked with a wider layout, or, if 16 bits are not enough, converted to the hash table of the method
  * chosen by the types of the keys. Both conversions move at most 65536 pointers to the states.
  */
struct AggregationNarrowKeys
{
    static constexpr size_t max_bits = 16;

    struct Key
    {
        /// The size of the values of the key column in bytes.
        UInt8 value_size = 0;
        bool is_signed = false;
        /// The packed part of the key is `value - base`.
        UInt64 base = 0;
        UInt8 bits = 0;
        UInt8 shift = 0;
        /// The values of the key did not fit in a layout: the next layouts keep a reserve of bits for it.
        bool grows = false;

        /// The values and the base are two's complement bits (see `IntegerRangeHint`): the differences with the base
        /// wrap on purpose, and a value below the base gives a difference that is not less than the span.
        [[nodiscard]] NO_SANITIZE_UNSIGNED_OVERFLOW bool fits(const IntegerRangeHint & range) const
        {
            const UInt64 low = range.min - base;
            const UInt64 high = range.max - base;
            return low <= high && (high >> bits) == 0;
        }

        [[nodiscard]] NO_SANITIZE_UNSIGNED_OVERFLOW UInt64 unpack(UInt16 packed) const
        {
            return base + ((static_cast<UInt64>(packed) >> shift) & ((1ULL << bits) - 1));
        }
    };

    VectorWithMemoryTracking<Key> keys;
    /// The width of the packed key: 8 or 16 bits.
    UInt8 packed_bits = 0;
    /// The widest packed key that is better than the keys of the method chosen by the types of the keys:
    /// 8 bits if that method is already a lookup table of 65536 cells for one key.
    UInt8 max_packed_bits = max_bits;
    /// The bits of the packed key that the keys take: the table holds at most `1 << used_bits` keys.
    UInt8 used_bits = 0;
    /// Whether a lookup table of 256 cells is preferred when the keys fit in 8 bits. It adds the rows with
    /// `addBatchLookupTable8`, one aggregate function after another and without the compiled functions, which
    /// is faster than the table of 65536 cells for one function, and slower for several.
    bool prefer_8_bits = true;
    /// Empty columns of the types of the keys.
    Columns key_column_samples;

    /// Calculates the layout for the ranges of the keys. Returns false if the keys do not fit in `max_packed_bits`.
    bool setLayout(const VectorWithMemoryTracking<IntegerRangeHint> & ranges);

    /// Packs the keys of the rows `[row_begin, row_end)`. The result has `row_end` rows, the rows before `row_begin` are
    /// not filled. If `checked`, returns nullptr when a value is out of the layout.
    [[nodiscard]] ColumnPtr pack(const ColumnRawPtrs & key_columns, size_t row_begin, size_t row_end, bool checked) const;

    /// The key columns of the declared types for the packed keys.
    [[nodiscard]] MutableColumns unpack(const PaddedPODArray<UInt16> & packed) const;

    /// The bounds of the keys among the packed keys. `packed` must not be empty.
    [[nodiscard]] VectorWithMemoryTracking<IntegerRangeHint> getRanges(const PaddedPODArray<UInt16> & packed) const;

    /// The packed key of another layout for the same key values.
    [[nodiscard]] NO_SANITIZE_UNSIGNED_OVERFLOW UInt16 repack(UInt16 packed, const AggregationNarrowKeys & to) const
    {
        UInt64 res = 0;
        for (size_t i = 0; i < keys.size(); ++i)
            res |= (keys[i].unpack(packed) - to.keys[i].base) << to.keys[i].shift;
        return static_cast<UInt16>(res);
    }
};

/// The starts of the runs of equal keys in the rows `[row_begin, row_end)`: `starts_mask[i]` is 1 if the keys of the row
/// `i` differ from the keys of the row `i - 1`, or `i == row_begin`. Returns the number of the runs, or 0 if a key column
/// is of a type that is not supported.
size_t findRunsOfEqualKeys(const ColumnRawPtrs & key_columns, size_t row_begin, size_t row_end, IColumn::Filter & starts_mask);

/// The per-thread state of the speculative choices of the aggregation algorithm, which are made for each block.
struct AggregationSpeculation
{
    /// Present while the table is a lookup table of packed keys.
    std::unique_ptr<AggregationNarrowKeys> narrow_keys;
    /// The keys did not fit, there will be no other attempt.
    bool narrow_keys_rejected = false;

    /// Blocks without long runs of equal keys make the next attempts rarer.
    size_t runs_blocks_to_skip = 0;
    size_t runs_failures_in_a_row = 0;
};

}
