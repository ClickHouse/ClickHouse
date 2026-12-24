#pragma once

#include <DataTypes/Serializations/ISerialization.h>
#include <Common/StringRangeFilter.h>
#include <Common/StringSizePredicate.h>
#include <span>

namespace DB
{
class ColumnString;
class StringAggregateBounds;

/// Guards a size stream against requesting an unbounded `String` data allocation.
inline constexpr UInt64 MAX_TOTAL_STRING_SIZE = 1ULL << 48;

/// Appends offsets for the next batch of string lengths and checks that their sum fits in memory.
void appendStringSizesToColumnStringOffsets(ColumnString & column, std::span<const UInt64> sizes);

/// The last offsets of `column` already describe the bytes about to be read. A filter can
/// replace rows rejected by `PREWHERE` with empty strings and adjust those offsets in place.
void readStringBytes(ColumnString & column, ReadBuffer & in, size_t first_row, const StringValueFilter * filter);

namespace StringGranules
{

struct LengthTotals
{
    UInt64 bytes = 0;
    UInt64 nonempty = 0;
};

/// The caller seeks to the beginning of each granule in the layout stream.
LengthTotals readLengthTotals(ReadBuffer & layout, size_t expected_rows);

/// Compaction can release at least half the keys, or keep a short result from retaining a large
/// dictionary. A reader that knows only the number of rows can use it as the upper bound.
bool shouldCompactDictionary(const IColumn & values, size_t rows, size_t max_referenced_keys);

/// A `Wide` part stores headers and packed IDs in `.layout`. Each granule in a group points
/// to the same size and data marks, so a seek can load the dictionary without replaying earlier
/// additions. Reading `s.size` needs only the layout and the dictionary lengths. A `Compact`
/// part stores each granule's layout, sizes and characters together in that order.
///
/// One call to the `Wide` reader can start at a mark or continue inside a granule. The cursor,
/// including the current mark number, belongs to the deserialize state of this column.
struct ReadOptions
{
    size_t first_mark = 0;
    std::function<size_t(size_t)> rows_in_mark;
    std::function<bool(const ISerialization::SubstreamPath &)> has_single_payload;
    std::function<void(const ISerialization::SubstreamPath &, size_t)> seek_to_mark;

    /// An empty destination can adopt a `ColumnReplicated` or a block-local `ColumnConst`.
    ColumnPtr * encoded_result = nullptr;

    /// The caller drops rows marked zero before evaluating any expressions on them.
    std::span<const StringRangeFilterPtr> filters;
    PaddedPODArray<UInt8> * needed_rows = nullptr;

    /// Only `min` and `max` consume the result and every row participates.
    StringAggregateBounds * aggregate_bounds = nullptr;

    /// Merges keep dictionary IDs and can reuse the layout of an unchanged direct granule.
    bool for_merge = false;

    /// The caller guarantees that every row participates and only these aggregates use the lengths.
    /// `TotalBytes` preserves the sum and count for `sum` and `avg`. `MinMax` preserves both extrema
    /// for queries that use `min`, `max` or both.
    enum class SizeAggregation : UInt8
    {
        None,
        TotalBytes,
        MinMax,
    };
    SizeAggregation size_aggregation = SizeAggregation::None;
    const StringSizePredicate * size_predicate = nullptr;
};

void write(
    const IColumn & column, size_t offset, size_t limit,
    ISerialization::SerializeBinaryBulkSettings & settings, ISerialization::SerializeBinaryBulkStatePtr & state);

void readPrefix(
    ISerialization::DeserializeBinaryBulkSettings & settings,
    ISerialization::DeserializeBinaryBulkStatePtr & state,
    ISerialization::SubstreamsDeserializeStatesCache * cache,
    bool sizes_only);

void read(
    IColumn & column, size_t limit,
    ISerialization::DeserializeBinaryBulkSettings & settings, ISerialization::DeserializeBinaryBulkStatePtr & state,
    ISerialization::SubstreamsCache * cache, bool sizes_only);

}
}
