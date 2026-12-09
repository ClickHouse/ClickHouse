#pragma once

#include <Columns/IColumn.h>
#include <Core/ColumnNumbers.h>
#include <Core/OrderValueMapping.h>
#include <Core/SortDescription.h>
#include <Core/Types.h>
#include <Processors/Transforms/RecentKeysFilterGate.h>
#include <Processors/Transforms/RecentKeysFilterWindow.h>
#include <base/defines.h>
#include <Common/PODArray.h>

#include <absl/functional/function_ref.h>
#include <Common/VectorWithMemoryTracking.h>

#include <optional>
#include <string_view>
#include <vector>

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
///   column that passed, as the numbers of `OrderValueMapping`, in a heap, and drops a row whose value is
///   worse than all of them. A row with the same number as the worst of them is dropped too, unless more
///   sort columns, or the part of the value that a lossy mapping drops, can put it first. Example: for
///   `ORDER BY t DESC` and `rows` 2, the rows of key `a` with `t` 3, 5, 4 and 1 pass as the first three,
///   because 5 and 4 come before 1.
///
/// The filter looks the rows up only while it drops enough of them, as its gate decides (see
/// `RecentKeysFilterGate`). The state of an entry covers only rows that passed, though not always all of
/// them: a key that loses its entry to other keys starts again when it comes back, and a paused filter lets
/// rows pass that no entry sees. Both only let more rows through. The filter compares keys bit for bit, and a
/// consumer sees bit-equal keys as one key, so a row is never dropped for another key. Keys that differ in
/// bits only, such as `-0.` and `0.`, only pass more rows. Fixed-size keys are packed into 8 or 16 bytes,
/// after a bitmap of their NULLs when some of them are `Nullable`; a single `String` or
/// `LowCardinality(String)` key is compared by its bytes, and any other keys by the bytes of their
/// serialization (see `KeyLayout`). A sort order must start with a column whose values have an
/// `OrderValueMapping`.
class RecentKeysFilter
{
public:
    using Window = RecentKeysFilterWindow;

    /// Whether the filter supports the key columns of `header` at `key_columns` and `window`. It supports
    /// keys of every type, so a window in the order of arrival is supported whenever it has rows and there
    /// is a key. A window in a sort order is also supported only when its first column has an
    /// `OrderValueMapping` and the heaps of its rows fit the memory of the filter. The caller guarantees that
    /// `header` has the first column of the order of `window`.
    static bool supports(const Block & header, const ColumnNumbers & key_columns, const Window & window);

    /// The caller guarantees that `supports` holds. The filter allocates its sets when the first block comes,
    /// for the rows that it has received (see `allocate`), so a stream that receives no block or few rows
    /// does not pay for a full table.
    RecentKeysFilter(const Block & header, ColumnNumbers key_columns_, const Window & window);

    /// Returns the 32-bit hashes of the keys of the rows from `first_row` to the end of the block, the first
    /// at index 0. The hash of a row picks its set.
    using HashRows = absl::FunctionRef<const UInt32 *(size_t first_row)>;

    /// Sets `keep[row]` to 0 for every row that the consumer does not need, as the entry of its key tells,
    /// and to 1 for the other rows. A row that passes a lookup updates the entry of its key. `columns` are
    /// the columns of a block with the header of the constructor, and `hash_rows` gives the hashes of the rows
    /// that the filter looks up, so that a caller that hashes only for the filter hashes no other row. Rows
    /// of one key with different hashes do not find each other's entries, which only lets more rows pass.
    /// The rows are looked up in chunks, after each of which the gate decides whether the filter stays
    /// active, and the rows after the filter pauses pass without a lookup. A paused filter drops no row and
    /// only watches a sample of its sets in the last rows of the block (see `watch`). Returns the number of
    /// dropped rows; `keep` holds an answer for every row only when it is not zero.
    size_t filter(const Columns & columns, size_t num_rows, HashRows hash_rows, IColumn::Filter & keep);

private:
    /// How the filter compares keys: packed into 8 or 16 bytes, or by their bytes, which an entry keeps in
    /// `key_bytes`.
    struct KeyLayout
    {
        enum class Kind : uint8_t
        {
            /// Fixed-size keys packed into 8 or 16 bytes by `HashMethodKeysFixed`, as the aggregation packs
            /// them: after a bitmap of their NULLs when some of them are `Nullable`.
            Fixed64,
            Fixed128,
            /// A single `String` or `LowCardinality(String)` key, by its bytes.
            String,
            /// Any other keys, by the bytes of their serialization.
            Serialized,
        };

        Kind kind = Kind::Serialized;
        /// The sizes of the values of the fixed-size keys, as `HashMethodKeysFixed` takes them.
        std::vector<size_t> sizes = {}; // STYLE_CHECK_ALLOW_STD_CONTAINERS
        /// Whether some fixed-size keys are `Nullable`.
        bool nullable = false;
    };

    struct Entry
    {
        UInt32 hash = 0;
        /// The size of the bytes of a `String` or serialized key, at most `MAX_KEY_BYTES`.
        UInt16 key_size = 0;
        UInt8 used : 1 = 0;
        /// In a sort order: whether the entry holds the best `window_rows` values, and which of the two heaps
        /// of its set holds them when `window_rows` is above 1.
        UInt8 full : 1 = 0;
        UInt8 heap_slot : 1 = 0;
        /// In the order of arrival, the rows of the key that passed since it took the entry. In a sort order,
        /// the worst of the best values of the first sort column that passed when the entry is full, and the
        /// number of values in its heap otherwise (see `keepOrderValue`).
        UInt64 state = 0;
        /// The packed fixed-size key, or the offset of the bytes of a `String` or serialized key in
        /// `key_bytes`.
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

    /// The sets of a filter for `window` that has received enough rows, or 0 when its heaps do not fit
    /// `MAX_BYTES`.
    static size_t numSets(const Window & window);

    /// The layout of the keys of `header` at `key_columns`.
    static KeyLayout chooseLayout(const Block & header, const ColumnNumbers & key_columns);

    /// Allocates `num_sets_` sets, and their heaps in a sort order. A larger table forgets what the entries of
    /// the smaller one held, which only lets more rows pass, and starts the gate again, whose first lookups
    /// fill the entries.
    void allocate(size_t num_sets_);

    /// The lookups after which `num_entries` entries of `window_rows` rows are full, at most
    /// `MAX_FILL_LOOKUPS`.
    static size_t fillLookups(size_t num_entries, UInt64 window_rows);

    /// Prepares the rows from `first_row` to `num_rows` of the block of `columns` for their lookups: their
    /// keys into `keys`, with every row holding its value in place, and their sort values into `order_values`,
    /// both from index 0. Returns the columns that own the keys.
    Columns prepareRows(const Columns & columns, size_t first_row, size_t num_rows, ColumnRawPtrs & keys);

    /// Calls `f(key_of_row)` and returns its result. `key_of_row(row)` returns the key of `row` of `keys`,
    /// which come from `prepareRows`, as `lookUp` takes it: a packed fixed-size key, or the bytes of a
    /// `String` or serialized key. The fixed-size keys of all rows are packed before the call, and the other
    /// keys are read when they are asked for.
    template <typename F>
    auto withKeyOfRow(const ColumnRawPtrs & keys, F && f) const;
    template <typename Key, typename F>
    auto withPackedKeyOfRow(const ColumnRawPtrs & keys, F && f) const;

    /// The lookups of an active filter (see `filter`).
    template <bool by_sort_order>
    size_t filterKeys(const ColumnRawPtrs & keys, const UInt32 * hashes, UInt8 * keep, size_t num_rows);

    /// The lookups of a paused filter, which measure how many rows an active filter would drop at the cost of
    /// a sample of the lookups. As `AdaptiveTailsGate::watchClosedBatch` watches the last records of a batch,
    /// the watch takes only the last rows of the block, as many as hold about one window of watched lookups.
    /// So it costs the same for every long block, and it sees what the data has just turned into. The
    /// arguments are as for `filter`.
    void watch(const Columns & columns, size_t num_rows, HashRows hash_rows);

    /// Looks up the rows whose key falls in a watched set, one set in `watch_mask + 1`, as `filterKeys`
    /// would, but drops no row, and returns what the lookups would do. The watched sets see all of their keys
    /// in the watched rows, so their lookups go as they would if the filter were active, though their
    /// entries miss the rows before, which only lets more rows pass. The arguments are as for `filterKeys`.
    template <bool by_sort_order>
    Lookups watchKeys(const ColumnRawPtrs & keys, const UInt32 * hashes, size_t num_rows);

    /// Looks the row with `hash` and a packed fixed-size `key`, or the bytes `key` of a `String` or
    /// serialized key, up in its set, and returns whether it passes. A passing row updates the entries. A key
    /// of more than `MAX_KEY_BYTES` bytes passes without a lookup, because it never takes an entry.
    /// `order_value` is the number of the row in the sort order, unused in the order of arrival.
    template <bool by_sort_order>
    ALWAYS_INLINE bool lookUp(UInt32 hash, UInt128 key, UInt64 order_value);
    template <bool by_sort_order>
    ALWAYS_INLINE bool lookUp(UInt32 hash, std::string_view key, UInt64 order_value);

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

    /// Compacts `key_bytes` when replaced keys hold enough of it.
    void compactKeyBytesIfNeeded();

    /// Moves the bytes of the keys that hold entries into a new store, leaving the bytes of replaced keys
    /// behind.
    void compactKeyBytes();

    /// The memory of the sets and their heaps. Without heaps, `MAX_SETS` sets take half of it. The heaps of
    /// a larger window leave fewer sets, and a window that leaves fewer than `MIN_SETS` is not supported.
    static constexpr size_t MAX_BYTES = 1 << 20;
    static constexpr size_t MAX_SETS = 8192;
    static constexpr size_t MIN_SETS = 64;
    /// A paused filter watches one set in this many, but at least `MIN_WATCHED_SETS` sets, so that fewer sets
    /// do not leave the watch without keys. With one set in 8, the watch of a block takes its last 2048 rows.
    static constexpr size_t WATCH_STRIDE = 8;
    static constexpr size_t MIN_WATCHED_SETS = 8;
    /// The gate judges the lookups after the filter starts only after this many at most, about a block of the
    /// default size, even if more are needed to fill every entry.
    static constexpr size_t MAX_FILL_LOOKUPS = 1 << 16;
    /// Longer `String` and serialized keys never take an entry, which bounds the bytes that the filter keeps.
    static constexpr size_t MAX_KEY_BYTES = 256;
    /// `key_bytes` is compacted when it exceeds twice the bytes of the keys in the entries by this much.
    static constexpr size_t MIN_COMPACTION_BYTES = 1024 * 1024;

    const ColumnNumbers key_columns;
    const KeyLayout layout;
    const UInt64 window_rows;
    /// The sets of the table once the filter has received enough rows.
    const size_t max_sets;
    /// The rows of all blocks that the filter has received, which bound the sets that it allocates.
    size_t input_rows = 0;
    /// The sets of the table, 0 until `allocate`.
    size_t num_sets = 0;
    VectorWithMemoryTracking<EntrySet> sets;
    size_t set_mask = 0;
    /// The low bits of the index of a set, which are zero for a watched set. The set mask keeps them all.
    size_t watch_mask = 0;
    /// Empty until `allocate`, which starts it for the size of the table.
    std::optional<RecentKeysFilterGate> gate;

    /// With a sort order, which the private methods take as the template parameter `by_sort_order`: the
    /// position of its first column, and the mapping of its values. Rows that tie with the worst of the best
    /// values pass when more sort columns, or the part of the value that a lossy mapping drops, can put any
    /// of them first.
    size_t order_column = 0;
    std::optional<OrderValueMapping> order_mapping;
    bool order_ties_can_pass = false;
    /// The mapped values of the first sort column of the block that `filter` looks up.
    PaddedPODArray<UInt64> order_values;
    /// With a sort order and `window_rows` above 1: two heaps of `window_rows` values for every set, the heap
    /// of slot `s` of set `i` at `(2 * i + s) * window_rows`. A heap puts the worst of its values first.
    VectorWithMemoryTracking<UInt64> order_heaps;

    /// The bytes of the `String` and serialized keys that took entries.
    PaddedPODArray<char> key_bytes;
    /// The bytes of the keys that hold entries. The rest of `key_bytes` belongs to replaced keys.
    size_t live_key_bytes = 0;
};

}
