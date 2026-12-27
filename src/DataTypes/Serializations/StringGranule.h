#pragma once

#include <DataTypes/Serializations/StringGranuleFormat.h>
#include <Common/Arena.h>
#include <Common/PODArray.h>
#include <Common/HashTable/ClearableHashMap.h>
#include <Common/VectorWithMemoryTracking.h>

#include <limits>
#include <optional>
#include <span>
#include <string_view>

namespace DB
{
class WriteBuffer;
}

/// The writer chooses a `Layout` for one granule at a time. `Granule` holds its statistics and
/// candidate encodings. `Dictionary` keeps shared keys alive after the writer releases the input
/// blocks. A merge can supply ordinary strings (`ColumnSlice`) or positions in a values column
/// (`IndexedSlice`).
namespace DB::StringGranules
{

using Rows = std::span<const std::string_view>;

/// A slice of a `ColumnString` includes the offset before its first row. For ["a", "", "bc"]
/// the four offsets are [0, 1, 1, 3]. The first offset points to the start of the slice in `chars`.
struct ColumnSlice
{
    const char * chars;
    std::span<const UInt64> offsets;

    [[nodiscard]] size_t size() const { return offsets.size() - 1; }
    std::string_view operator[](size_t i) const { return {chars + offsets[i], offsets[i + 1] - offsets[i]}; }
    [[nodiscard]] ColumnSlice subspan(size_t start) const { return {chars, offsets.subspan(start)}; }
};

/// Positions refer to the source values used by this slice in first-reference order. Two
/// positions can still hold equal strings when the merge combined different dictionaries.
struct IndexedSlice
{
    Rows values;
    std::span<const UInt32> positions;

    [[nodiscard]] size_t size() const { return positions.size(); }
    std::string_view operator[](size_t i) const { return values[positions[i]]; }
    [[nodiscard]] IndexedSlice subspan(size_t start) const { return {values, positions.subspan(start)}; }
};

using Positions = ClearableHashMap<
    std::string_view,
    UInt32,
    DefaultHash<std::string_view>,
    ClearableHashMapCellWithSavedHash<std::string_view, UInt32, DefaultHash<std::string_view>>>;

struct Policy
{
    /// Limits how much later keys can increase the cost of reading the smallest granule in a group.
    /// For example, a granule that costs 8 KiB by itself can share a dictionary of up to 80 KiB.
    size_t growth_allowance = 65536;
    size_t sample = 256;
    bool probe_tail = true;
    bool protect_incoming = true;
    bool share = true;
    bool translate = true;

    /// Keep one dictionary from the start of a `Wide` part, even for disjoint granules such as
    /// `[A, B]` and `[C, D]`. Limit the number of keys to bound lookup work and charge the keys
    /// and their offsets to `growth_allowance` so a single seek stays cheap.
    static constexpr size_t small_dictionary_max_keys = 1024;
    bool keep_small_dictionary = false;
};

/// `Stop` records why the writer stopped collecting local keys. `Reuse` records whether the granule
/// can continue the open dictionary. Hitting the group's key limit can still leave a complete local
/// dictionary that is worth writing as the start of a new group.
enum class Stop : UInt8 { Complete, Sample, KeyLimit, ByteLimit };
enum class Reuse : UInt8 { None, NoHits, KeyLimit, ByteLimit, Growth, Incoming, Eligible };

/// A candidate costs the uncompressed bytes it adds across all three streams. `layout_bytes`
/// includes the header, selection and codes. `payload_bytes` covers lengths and characters.
/// Reusing every key can cost zero payload bytes even when thousands of rows refer to them.
struct Choice
{
    Layout layout;
    size_t layout_bytes = 0;
    size_t payload_bytes = 0;

    [[nodiscard]] size_t cost() const { return layout_bytes + payload_bytes; }
};

struct Key
{
    std::string_view value;
    size_t hash;
    UInt32 shared_id;
};

class Dictionary;

/// `analyze` builds candidates without changing the open dictionary. The caller writes the layout
/// selected by `best` and keeps the input bytes alive until it has written or copied the keys.
///
/// With an open dictionary `["FR", "IT"]`, the rows `["IT", "USA", "IT"]` have local keys
/// `["IT", "USA"]` and local `ids` of `[0, 1, 0]`. If the group continues, the keys' `shared_id`
/// fields are `[1, 2]`, so those same rows refer to dictionary entries `[1, 2, 1]`.
class Granule
{
public:
    void analyze(auto rows, const Dictionary & dictionary, const Policy & policy);
    [[nodiscard]] const Choice & best() const;
    [[nodiscard]] std::optional<UInt32> emptyKey(DictionaryUsage usage) const;
    [[nodiscard]] size_t allocatedBytes() const;

    /// A sparse translation table keeps local key order and omits the empty key. For
    /// `["FR", "", "IT"]` the caller supplies local ID 0 or 2 and gets table index 0 or 1.
    [[nodiscard]] UInt32 nonEmptyKeyIndex(UInt32 id) const
    {
        chassert(stats.empty && id != empty_id);
        return id - (id > empty_id);
    }

    Statistics stats;
    VectorWithMemoryTracking<Choice> choices;
    VectorWithMemoryTracking<Key> keys;
    PaddedPODArray<UInt32> ids;
    PaddedPODArray<UInt64> lengths;
    Stop stop = Stop::Complete;
    Reuse reuse = Reuse::None;
    bool fits_small_dictionary = false;
    size_t hashed = 0;
    size_t hits = 0;
    size_t lookups = 0;

    /// The cheapest way to store this granule independently sets a limit on the cost of a seek.
    size_t standalone = 0;

    /// The memory limits charge each key for its characters and one `UInt64` offset. `new_bytes`
    /// counts only additions to the open dictionary. `all_bytes` counts every local key once.
    size_t new_bytes = 0;
    size_t all_bytes = 0;

private:
    Positions positions;
    PaddedPODArray<UInt32> source_ids;
    UInt32 empty_id = 0;
    size_t new_payload = 0;
    size_t all_payload = 0;
    UInt32 lowest_shared = max_keys;
    UInt32 highest_shared = 0;

    [[nodiscard]] size_t nonEmptyKeys() const { return keys.size() - (stats.empty != 0); }
    void mapKeys(const Dictionary & dictionary, const Policy & policy);
    bool tailHasRepeats(auto tail, const Dictionary * active);
    [[nodiscard]] size_t nonEmptyHits(const Dictionary & dictionary) const;
    UInt32 findOrAdd(std::string_view value);
    void collectDirect(ColumnSlice rows, size_t first);
    void collectRepeatedKeys(ColumnSlice rows, size_t & index);
    bool collectIndexed(IndexedSlice rows, size_t sample);
    void collect(auto rows, const Dictionary & dictionary, const Policy & policy);
    bool trySmallDictionary(auto rows, const Dictionary & dictionary, const Policy & policy);
    [[nodiscard]] Choice dictionaryChoice(Selection selection, DictionaryUsage usage, bool translate) const;
    void price(Selection selection, bool translate);
};

/// Keeps the keys of consecutive granules in first-seen order. For example, a granule containing
/// `[Paris, Rome, Paris]` uses IDs `[0, 1, 0]`. If the next granule shares the dictionary, its rows
/// `[Rome, Berlin, Rome]` use `[1, 2, 1]`. Appending `Berlin` leaves all earlier IDs valid.
/// Only `commit` extends a shared group, so trying another encoding cannot change a group about to close.
class Dictionary
{
public:
    void clear();
    [[nodiscard]] size_t additionalBytes(const Granule & granule, DictionaryUsage usage) const;
    void commit(const Granule & granule, DictionaryUsage usage);

    /// Borrows one granule's keys for immediate serialization. The caller clears the dictionary
    /// before the source column goes out of scope. Only `commit` builds an index for later lookups.
    void borrowKeys(const Granule & granule);

    [[nodiscard]] std::optional<UInt32> find(std::string_view value, size_t hash) const;
    [[nodiscard]] Rows values() const { return ordered; }
    [[nodiscard]] size_t characterBytes() const { return bytes - ordered.size() * sizeof(UInt64); }
    [[nodiscard]] size_t allocatedBytes() const;

    size_t bytes = 0;
    size_t granules = 0;

    DictionaryLayout layout;
    size_t smallest = std::numeric_limits<size_t>::max();

private:
    [[nodiscard]] DictionaryLayout layoutAfter(const Granule & granule, DictionaryUsage usage) const;

    VectorWithMemoryTracking<std::string_view> ordered;
    Positions positions;
    std::optional<Arena> arena;
};

/// For ["", "x", "", "yz"] both the layout and the payload need rows [1, 3].
/// Build this list only after a sparse encoding wins, then reuse it for lengths and IDs.
void selectNonEmpty(auto rows, PaddedPODArray<UInt32> & selected);
Layout directLayout(Selection selection, const Statistics & stats);
void writeLayout(WriteBuffer & out, const Granule & granule, const Layout & layout, const PaddedPODArray<UInt32> & selected);

void writeLengths(WriteBuffer & out, UInt8 width, std::span<const UInt64> lengths);

void writeDictionaryLengths(WriteBuffer & lengths, const Dictionary & dictionary);
void writeDictionaryStrings(WriteBuffer & strings, const Dictionary & dictionary);
void writeDictionary(WriteBuffer & lengths, WriteBuffer & strings, const Dictionary & dictionary);

}
