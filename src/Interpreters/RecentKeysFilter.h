#pragma once

#include <Columns/IColumn.h>
#include <Core/ColumnNumbers.h>
#include <Core/SortDescription.h>
#include <Core/Types.h>
#include <Interpreters/AggregationCommon.h>
#include <Interpreters/RecentKeysFilterGate.h>
#include <base/defines.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>

#include <optional>
#include <string_view>

namespace DB
{

class Block;

/// Drops rows that a consumer which keeps only some rows of every key would drop, so that the consumer
/// receives fewer of them. It recognizes the keys with a small fixed-size cache of the keys seen last instead
/// of a hash table that grows with the keys. The cache is a table of entries in sets of two. The low bits of
/// a row's hash pick its set, and the set keeps the two keys that used it last, each with the state of the
/// rows of the key that passed since it took the entry.
///
/// The consumer keeps the first `rows` rows of every key, in the order of arrival or in a sort order (see
/// `Window`). `LIMIT n OFFSET m BY` keeps `m + n`, and a `DISTINCT` would keep 1:
/// - In the order of arrival, the consumer does not need a row whose key already passed `rows` rows through
///   its entry. Example: with `rows` 2, the keys `a a b a a` pass as `a a b`, and the last two rows of `a`
///   are dropped.
/// - In a sort order (`LIMIT BY` after `ORDER BY`), the consumer does not need a row whose key already passed
///   `rows` rows that come earlier in the order. The entry keeps the best `rows` values of the first sort
///   column that passed, in a heap, and drops a row whose value is worse than all of them. A row with the
///   same value as the worst of them is dropped too, unless more sort columns can put it first. Example: for
///   `ORDER BY t DESC` and `rows` 2, the rows of key `a` with `t` 3, 5, 4 and 1 pass as the first three,
///   because 5 and 4 come before 1.
///
/// The filter looks the rows up only while it drops enough of them, as its gate decides (see
/// `RecentKeysFilterGate`). The state of an entry covers only rows that passed, though not always all of
/// them: a key that loses its entry to other keys starts again when it comes back, and a paused filter lets
/// rows pass that no entry sees. Both only let more rows through. The filter compares keys bit for bit, and
/// a consumer sees bit-equal keys as one key, so a row is never dropped for another key. Keys that differ in
/// bits only, such as `-0.` and `0.`, only pass more rows. The filter supports keys of fixed-size values of
/// 1, 2, 4, 8 or 16 bytes, at most 16 bytes together, and a single `String` key, without `Nullable` or
/// `LowCardinality`. A sort order must start with a column of integers, dates, times, enums or decimals of
/// up to 8 bytes (see `supports`).
class RecentKeysFilter
{
public:
    /// The rows of every key that the consumer keeps: the first `rows` rows in the order of arrival, or in
    /// the sort order `order` when it is not empty.
    struct Window
    {
        UInt64 rows = 1;
        SortDescription order = {};
    };

    /// Whether the filter supports the key columns of `header` at `key_columns`, and `window`. The caller
    /// guarantees that `header` has the first column of the order of `window`.
    static bool supports(const Block & header, const ColumnNumbers & key_columns, const Window & window);

    /// The caller guarantees that `supports` holds. The filter allocates its sets when the first block comes,
    /// so a stream that receives no block does not pay for them.
    RecentKeysFilter(const Block & header, ColumnNumbers key_columns_, const Window & window);

    /// Sets `keep[row]` to 0 for every row that the consumer does not need, as the entry of its key tells,
    /// and to 1 for the other rows. A row that passes a lookup updates the entry of its key. `columns` are
    /// the columns of a block with the header of the constructor, and `hashes` hold a 32-bit hash of the key
    /// of every row. The caller guarantees that equal keys have equal hashes. The rows are looked up in
    /// chunks, after each of which the gate decides whether the filter stays active, and the rows after the
    /// filter pauses pass without a lookup. A paused filter drops no row and only watches a sample of its
    /// sets (see `watch`). Returns the number of dropped rows; `keep` holds an answer for every row only when
    /// it is not zero.
    size_t filter(const Columns & columns, size_t num_rows, const UInt32 * hashes, IColumn::Filter & keep);

private:
    enum class KeyLayout : uint8_t
    {
        /// Fixed-size keys packed into 8 or 16 bytes.
        Fixed64,
        Fixed128,
        /// A single `String` key, whose bytes the filter copies into `string_bytes`.
        String,
    };

    struct Entry
    {
        UInt32 hash = 0;
        /// The size of a `String` key, at most `MAX_STRING_KEY_BYTES`.
        UInt16 string_size = 0;
        UInt8 used : 1 = 0;
        /// In a sort order: whether the entry holds the best `window_rows` values, and which of the two heaps
        /// of its set holds them when `window_rows` is above 1.
        UInt8 full : 1 = 0;
        UInt8 heap_slot : 1 = 0;
        /// In the order of arrival, the rows of the key that passed since it took the entry. In a sort order,
        /// the worst of the best values of the first sort column that passed when the entry is full, and the
        /// number of values in its heap otherwise (see `keepOrderValue`).
        UInt64 state = 0;
        /// The packed fixed-size key, or the offset of the bytes of a `String` key in `string_bytes`.
        UInt128 key = 0;
    };

    /// The two entries of a set fill one cache line. The entry of the key used last comes first, so a new key
    /// replaces the second one. With heaps, each of the two entries owns one of the two heaps of the set.
    struct alignas(64) EntrySet
    {
        Entry entries[2];
    };
    static_assert(sizeof(EntrySet) == 64);

    using Lookups = RecentKeysFilterGate::Lookups;

    /// The number of sets for `window`, or 0 when its heaps do not fit `MAX_BYTES`.
    static size_t numSets(const Window & window);

    /// The layout of the keys of `header` at `key_columns`, with the sizes of fixed-size keys in
    /// `key_sizes_`, or nothing when the filter does not support the keys.
    static std::optional<KeyLayout> chooseLayout(const Block & header, const ColumnNumbers & key_columns, Sizes & key_sizes_);

    /// Allocates the sets, and their heaps in a sort order.
    void allocate();

    /// The lookups after which `num_entries` entries of `window_rows` rows are full, at most
    /// `MAX_FILL_LOOKUPS`.
    static size_t fillLookups(size_t num_entries, UInt64 window_rows);

    /// Looks up the rows whose key falls in a watched set, one set in `watch_mask + 1`, as `filter` would,
    /// but drops no row, and returns what the lookups would do. A paused filter measures with it how many
    /// rows an active filter would drop, at the cost of a sample of the lookups. The watched sets see all of
    /// their keys, so their lookups go as they would if the filter were active. The arguments are as for
    /// `filter`.
    Lookups watch(const Columns & columns, size_t num_rows, const UInt32 * hashes);

    /// Looks the row with `hash` and the packed fixed-size `key`, or the `String` key `value`, up in the set
    /// at `set_index`, and returns whether it passes. A passing row updates the entries. A `String` key
    /// longer than `MAX_STRING_KEY_BYTES` passes without a lookup, because it never takes an entry.
    /// `order_value` is the value of the row in the sort order, unused in the order of arrival.
    template <bool by_sort_order>
    ALWAYS_INLINE bool lookUpFixed(size_t set_index, UInt32 hash, UInt128 key, UInt64 order_value);
    template <bool by_sort_order>
    ALWAYS_INLINE bool lookUpString(size_t set_index, UInt32 hash, std::string_view value, UInt64 order_value);

    /// Whether a row of the key that holds `entry` in the set at `set_index` passes. A passing row updates
    /// the state of the entry.
    template <bool by_sort_order>
    bool passesHeldKey(Entry & entry, size_t set_index, UInt64 order_value);

    /// Gives the first entry of the set at `set_index` to a new key, whose row passes, and moves the key that
    /// used the set before to the second entry. Returns the entry, whose key the caller fills.
    template <bool by_sort_order>
    Entry & takeFirstEntry(size_t set_index, UInt32 hash, UInt64 order_value);

    /// Adds `order_value` of a passing row to the best values of `entry`. The caller guarantees that the
    /// value is better than the worst of them when the entry is full.
    void keepOrderValue(Entry & entry, size_t set_index, UInt64 order_value);

    /// The lookups of `filter` for the layout of the keys, and those of `watch`. `keys` are the key columns
    /// from `materializeKeys`.
    template <bool by_sort_order>
    size_t filterKeys(const ColumnRawPtrs & keys, const UInt32 * hashes, UInt8 * keep, size_t num_rows);
    template <bool by_sort_order, typename Key>
    size_t filterFixed(const PaddedPODArray<Key> & keys, const UInt32 * hashes, UInt8 * keep, size_t num_rows);
    template <bool by_sort_order>
    size_t filterStrings(const IColumn & column, const UInt32 * hashes, UInt8 * keep, size_t num_rows);
    template <bool by_sort_order>
    Lookups watchKeys(const ColumnRawPtrs & keys, const IColumn * order, const UInt32 * hashes, size_t num_rows);

    /// The key columns of `columns`, expanded so that every row holds its value in place, into `keys`.
    /// Returns the columns that own them.
    Columns materializeKeys(const Columns & columns, ColumnRawPtrs & keys) const;

    /// Maps the values of rows `begin` to `begin + num_rows` of the first sort column into `out`, so that a
    /// smaller value comes first.
    void mapOrderValues(const IColumn & column, size_t begin, size_t num_rows, UInt64 * out) const;

    /// Compacts the store of `String` bytes when replaced keys hold enough of it.
    void compactStringBytesIfNeeded();

    /// Moves the bytes of the `String` keys that hold entries into a new store, leaving the bytes of replaced
    /// keys behind.
    void compactStringBytes();

    /// The memory of the sets and their heaps. Without heaps, `MAX_SETS` sets take half of it. The heaps of
    /// a larger window leave fewer sets, and a window that leaves fewer than `MIN_SETS` is not supported.
    static constexpr size_t MAX_BYTES = 1 << 20;
    static constexpr size_t MAX_SETS = 8192;
    static constexpr size_t MIN_SETS = 64;
    /// A paused filter watches one set in this many, but at least `MIN_WATCHED_SETS` sets, so that fewer sets
    /// do not leave the watch without keys.
    static constexpr size_t WATCH_STRIDE = 64;
    static constexpr size_t MIN_WATCHED_SETS = 8;
    /// The gate judges the lookups after the filter starts only after this many at most, about a block of the
    /// default size, even if more are needed to fill every entry.
    static constexpr size_t MAX_FILL_LOOKUPS = 1 << 16;
    /// Longer `String` keys never take an entry, which bounds the bytes that the filter keeps.
    static constexpr size_t MAX_STRING_KEY_BYTES = 256;
    /// The store of `String` bytes is compacted when it exceeds twice the bytes of the keys in the entries by
    /// this much.
    static constexpr size_t MIN_COMPACTION_BYTES = 1024 * 1024;

    const ColumnNumbers key_columns;
    const UInt64 window_rows;
    KeyLayout layout;
    /// The sizes of the fixed-size keys, as `packFixedBatch` and `packFixedLongestFirst` take them.
    Sizes key_sizes;
    const size_t num_sets;
    /// Empty until `allocate`.
    VectorWithMemoryTracking<EntrySet> sets;
    const size_t set_mask;
    /// The low bits of the index of a set, which are zero for a watched set. The set mask keeps them all.
    const size_t watch_mask;
    RecentKeysFilterGate gate;

    /// Whether the window follows a sort order, which the private methods take as the template parameter
    /// `by_sort_order`. Then: the position of its first column, the size and the signedness of its values,
    /// and the mask that maps them to unsigned values in the order. Rows with the worst of the best values
    /// pass when more sort columns can put any of them first.
    bool in_sort_order = false;
    size_t order_column = 0;
    size_t order_value_size = 0;
    bool order_value_is_signed = false;
    UInt64 order_value_mask = 0;
    bool order_ties_can_pass = false;
    /// The mapped values of the first sort column of the block that `filter` looks up.
    PaddedPODArray<UInt64> order_values;
    /// With a sort order and `window_rows` above 1: two heaps of `window_rows` values for every set, the heap
    /// of slot `s` of set `i` at `(2 * i + s) * window_rows`. A heap puts the worst of its values first.
    VectorWithMemoryTracking<UInt64> order_heaps;

    /// The packed fixed-size keys of the block that `filter` looks up, for `KeyLayout::Fixed64` and
    /// `KeyLayout::Fixed128`.
    PaddedPODArray<UInt64> packed_keys64;
    PaddedPODArray<UInt128> packed_keys128;

    PaddedPODArray<char> string_bytes;
    /// The bytes of the `String` keys that hold entries. The rest of `string_bytes` belongs to replaced keys.
    size_t live_string_bytes = 0;
};

}
