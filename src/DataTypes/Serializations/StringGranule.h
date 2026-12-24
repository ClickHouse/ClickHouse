#pragma once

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

/// A seek to any granule can load its entire dictionary. The format limits both the number of
/// keys and the bytes in the decoded strings, including one `UInt64` offset per key.
inline constexpr size_t max_keys = 10000;
inline constexpr size_t max_bytes = 4 << 20;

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

/// The layout header stores the form in bits 0..2 and the selection in bits 3..4. For example,
/// 32 consecutive IDs starting at 9000 take five bits each with `Offset`. For IDs 1 and 9000,
/// `Translated` stores both shared IDs once and uses one bit per row to choose between them.
enum class Form : UInt8 { Plain = 0, Fixed = 1, Constant = 2, Fresh = 3, Shared = 4, Translated = 5, Offset = 6 };
enum class Selection : UInt8 { Dense = 0, Bitmap = 1, Positions = 2 };
enum class Stop : UInt8 { Complete, Sample, KeyLimit, ByteLimit };
enum class Reuse : UInt8 { None, NoHits, KeyLimit, ByteLimit, Growth, Incoming, Eligible };

struct Statistics
{
    size_t rows = 0;
    size_t empty = 0;
    size_t bytes = 0;
    size_t longest = 0;
    std::string_view minimum;
    std::string_view maximum;

    /// A merge can receive just the stored prefixes. Preserve the distinction between
    /// an exact 64-byte bound and the first 64 bytes of a longer string.
    bool minimum_truncated = false;
    bool maximum_truncated = false;
    bool equal_width = true;
    bool constant = false;
    UInt64 low_prefix = 0;
    UInt64 high_prefix = 0;

    void observe(std::string_view value);

    /// Updates existing bounds when the caller already knows the lengths. The big-endian word
    /// `head` holds the first eight bytes of `value`, padded on the right with zeros if shorter.
    void observeBounds(std::string_view value, UInt64 head);
    [[nodiscard]] size_t headerBytes() const;
    static constexpr size_t prefix = 64;
};

/// The writer prices several layouts. The reader decodes the one stored in the header.
/// The form describes the values and the selection describes which rows have a payload.
struct Layout
{
    Form form = Form::Plain;
    Selection selection = Selection::Dense;

    [[nodiscard]] bool usesDictionary() const { return form == Form::Fresh || reusesDictionary(); }
    [[nodiscard]] bool reusesDictionary() const { return form == Form::Shared || form == Form::Translated || form == Form::Offset; }
    [[nodiscard]] bool sparse() const { return selection != Selection::Dense; }
};

struct Choice : Layout
{
    Choice() = default;
    Choice(Form form_, Selection selection_) : Layout{form_, selection_} {}

    UInt8 width = 0;
    UInt8 translation_width = 0;
    UInt8 length_width = 0;
    UInt32 empty_id = 0;

    /// Shared IDs [9000, 9002, 9001] cost two bits each with base 9000. A single shared key
    /// stores its ID as the base and needs no bits per row.
    UInt32 base_id = 0;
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

/// The input bytes stay alive until the caller has encoded the chosen layout and committed its keys.
class Granule
{
public:
    void analyze(auto rows, const Dictionary & dictionary, const Policy & policy);
    [[nodiscard]] const Choice & best() const;
    [[nodiscard]] size_t allocatedBytes() const;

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
    size_t standalone = 0;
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
    void price(Selection selection, size_t position_bytes, bool translate);
};

/// Keeps the keys of consecutive granules in first-seen order. For example, a granule containing
/// `[Paris, Rome, Paris]` uses IDs `[0, 1, 0]`. If the next granule shares the dictionary, its rows
/// `[Rome, Berlin, Rome]` use `[1, 2, 1]`. Appending `Berlin` leaves all earlier IDs valid.
/// Only `commit` extends a shared group, so trying another encoding cannot change a group about to close.
class Dictionary
{
public:
    void clear();
    [[nodiscard]] UInt32 widthAfter(const Statistics & stats) const;
    void commit(const Granule & granule, const Choice & choice);

    /// Borrows one granule's keys for immediate serialization. The caller clears the dictionary
    /// before the source column goes out of scope. Only `commit` builds an index for later lookups.
    void borrowKeys(const Granule & granule);

    [[nodiscard]] std::optional<UInt32> find(std::string_view value, size_t hash) const;
    [[nodiscard]] Rows values() const { return ordered; }
    [[nodiscard]] size_t characterBytes() const { return bytes - ordered.size() * sizeof(UInt64); }
    [[nodiscard]] size_t allocatedBytes() const;

    size_t bytes = 0;
    size_t granules = 0;

    /// Zero means variable lengths. An empty key has its own slot and does not change the
    /// common width of non-empty keys, so ["AB", "", "CD"] still has width two.
    UInt32 key_width = 0;
    size_t longest = 0;
    UInt32 empty_id = max_keys;
    size_t smallest = std::numeric_limits<size_t>::max();

private:
    VectorWithMemoryTracking<std::string_view> ordered;
    Positions positions;
    std::optional<Arena> arena;
};

/// For ["", "x", "", "yz"] both the layout and the payload need rows [1, 3].
/// Build this list only after a sparse encoding wins, then reuse it for lengths and IDs.
void selectNonEmpty(auto rows, PaddedPODArray<UInt32> & selected);
void writeLayout(WriteBuffer & out, const Granule & granule, const Choice & choice, const PaddedPODArray<UInt32> & selected);

/// The longest string determines the width of every length in a plain granule or dictionary.
/// For ["A", "BC", ""] the size stream contains just three bytes, [1, 2, 0].
constexpr UInt8 lengthWidth(size_t longest)
{
    return longest <= UINT8_MAX ? 1 : longest <= UINT16_MAX ? 2 : longest <= UINT32_MAX ? 4 : 8;
}

/// The caller checks the width once when reading the layout or dictionary descriptor.
decltype(auto) withLengthType(UInt8 width, auto && action)
{
    switch (width)
    {
        case 1: return action.template operator()<UInt8>();
        case 2: return action.template operator()<UInt16>();
        case 4: return action.template operator()<UInt32>();
        default:
            chassert(width == 8);
            return action.template operator()<UInt64>();
    }
}

void writeLengths(WriteBuffer & out, UInt8 width, std::span<const UInt64> lengths);

/// The first word of the size payload stores the final key count in its low 16 bits. The writer
/// learns this count only when the group closes. Putting it in the first layout would require
/// buffering all intervening IDs. Even a dictionary of just 128 keys can span 100 million rows
/// and require 87.5 MB of packed IDs. Every mark can seek directly to this size payload.
///
/// For variable lengths, bits 16..30 hold the number of bytes per length (1, 2 or 4).
/// For a fixed width, bit 31 is set and bits 16..30 store the empty key's ID plus one, or zero
/// if all keys are non-empty. For `["AA", "", "BB"]` the header is `0x80020003` followed by
/// width 2, and the character stream contains `"AABB"`.
inline constexpr UInt32 fixed_dictionary = 1U << 31;
static_assert(max_keys < 1U << 15);
void writeDictionaryLengths(WriteBuffer & lengths, const Dictionary & dictionary);
void writeDictionaryStrings(WriteBuffer & strings, const Dictionary & dictionary);
void writeDictionary(WriteBuffer & lengths, WriteBuffer & strings, const Dictionary & dictionary);

}
