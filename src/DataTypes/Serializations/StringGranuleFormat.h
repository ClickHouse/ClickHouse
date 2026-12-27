#pragma once

#include <Compression/PFor/common.h>
#include <base/types.h>
#include <bit>
#include <limits>
#include <optional>
#include <string_view>
#include <variant>

namespace DB
{
class ReadBuffer;
class WriteBuffer;
}

/// A `String` column can contain runs of repeated values and stretches of unique strings in the
/// same part. Adaptive serialization lets `MergeTree` choose between dictionary IDs and direct
/// strings for each granule, the slice of the column that starts at a mark.
///
/// A column `s` has three logical streams. The reader starts with `s.layout`.
///
///   `s.layout`   Each granule with rows has a header followed by any selection, translation and IDs.
///   `s.size`     Direct strings can have one length per stored value. A dictionary stores its final
///                key count and either the lengths of the keys or their common width here.
///   `s`          The character bytes follow row order for direct strings and ID order for keys.
///
/// `Layout::selection` says which rows have stored values. `Layout::values` says how to recover them.
/// For example, a bitmap can select non-empty rows for both fixed-width strings and dictionary IDs.
/// With IDs, `DictionaryUsage` says whether the granule starts a dictionary or continues the previous
/// one. `IdEncoding` tells the reader how to turn row codes into positions in that dictionary.
///
/// In a `Wide` part, consecutive granules can point to the same key lengths and characters. Each
/// granule has its own codes, so adding keys never widens codes already written. A `Compact` part
/// interleaves the three streams for each granule and closes any dictionary at the end of that granule.
///
/// `Granule::analyze` and `Granule::best` in `StringGranule.cpp` choose the layout. The comment above
/// `WireForm` in `StringGranuleFormat.cpp` describes the bytes on disk. `ReadState` in
/// `SerializationStringGranule.cpp` decodes the requested rows.
namespace DB::StringGranules
{

/// Match the maximum number of elements accepted by `SerializationArray` in a single read.
inline constexpr size_t max_rows = 1ULL << 40;
inline constexpr size_t max_indexed_rows = std::numeric_limits<UInt32>::max();

/// A seek to any granule can load its entire dictionary. The format limits both the number of
/// keys and the bytes in the decoded strings, including one `UInt64` offset per key.
inline constexpr size_t max_keys = 10000;
inline constexpr size_t max_bytes = 4 << 20;
static_assert(max_indexed_rows <= std::numeric_limits<UInt64>::max() / max_bytes);

enum class Selection : UInt8 { Dense = 0, Bitmap = 1, Positions = 2 };

/// A sparse granule stores only non-empty rows. For ["", "FR", "", "IT"] the bitmap is
/// [0, 1, 0, 1] and the equivalent list of positions is [1, 3].
constexpr size_t storedRows(Selection selection, size_t rows, size_t empty)
{
    return selection == Selection::Dense ? rows : rows - empty;
}

constexpr UInt8 positionWidth(size_t rows)
{
    return static_cast<UInt8>(std::bit_width(rows - 1));
}

constexpr size_t selectionBytes(Selection selection, size_t rows, size_t empty)
{
    if (selection == Selection::Dense)
        return 0;
    return selection == Selection::Bitmap ? PFor::detail::packedBytes(rows, 1)
        : PFor::detail::packedBytes(rows - empty, positionWidth(rows));
}

struct VariableLengths
{
    UInt8 bytes_per_length;
};

struct FixedWidth
{
    UInt64 bytes_per_value;
};

/// A sparse granule can store "FR" once and still produce both "" and "FR".
struct RepeatedString
{
    UInt64 bytes;
};

/// A `RepeatedString` stores the string itself once. A `SingleId` names one dictionary key for all
/// stored rows, so neither representation needs a code per row.
struct SingleId
{
    UInt32 id;
};

/// Add `base` to each code. Both [0, 3, 2] and [9000, 9003, 9002] need just two bits
/// per row, with bases 0 and 9000 respectively.
struct PackedIds
{
    UInt32 base;
    UInt8 bits_per_row;
};

/// With shared IDs `[42, 9000, 42]`, subtracting 42 still leaves a range that needs 14 bits.
/// The translation table `[42, 9000]` stores both IDs once at 14 bits each. The row codes
/// `[0, 1, 0]` then need one bit each, so the table saves space when the two keys occur many times.
struct TranslatedIds
{
    UInt8 bits_per_entry;
};

using IdEncoding = std::variant<SingleId, PackedIds, TranslatedIds>;
enum class DictionaryUsage : UInt8 { Start, Continue };

/// Suppose an earlier granule created the dictionary `["FR", "", "IT"]`. In the next 8,192 rows,
/// row 137 contains `"IT"` and all other rows are empty. The writer can use the following layout.
///
///   `selection       = Positions [137]`
///   `usage           = Continue`
///   `encoding        = SingleId{2}`
///   `referenced_keys = 1`
///   `sparse_empty_id = 1`
///
/// The reader places ID 2 at row 137 and fills the gaps with ID 1. Thus `distinctKeys` counts two
/// values in the granule, while `DictionaryLayout::key_count` also counts the unused `"FR"`.
/// The selection still matters even though the row codes occupy zero bits.
struct DictionaryIds
{
    DictionaryUsage usage;

    /// Distinct keys among the stored rows. Only a sparse selection omits the empty key.
    UInt32 referenced_keys;
    std::optional<UInt32> sparse_empty_id;
    IdEncoding encoding;

    [[nodiscard]] bool startsDictionary() const { return usage == DictionaryUsage::Start; }
    [[nodiscard]] size_t distinctKeys() const { return referenced_keys + sparse_empty_id.has_value(); }

    [[nodiscard]] UInt8 rowBitWidth() const
    {
        if (const auto * packed = std::get_if<PackedIds>(&encoding))
            return packed->bits_per_row;
        if (std::holds_alternative<TranslatedIds>(encoding))
            return static_cast<UInt8>(std::bit_width(referenced_keys - 1));
        return 0;
    }

    /// The table and the row codes each start on a byte boundary.
    [[nodiscard]] size_t translationBytes() const
    {
        if (const auto * table = std::get_if<TranslatedIds>(&encoding))
            return PFor::detail::packedBytes(referenced_keys, table->bits_per_entry);
        return 0;
    }

    [[nodiscard]] size_t rowIdBytes(size_t stored_rows) const
    {
        return PFor::detail::packedBytes(stored_rows, rowBitWidth());
    }
};

/// Shared by the writer's candidates and the decoded header. The encoding of the dictionary
/// keys belongs to the whole group and can still change after this granule has been written.
struct Layout
{
    Selection selection = Selection::Dense;
    std::variant<VariableLengths, FixedWidth, RepeatedString, DictionaryIds> values;

    [[nodiscard]] bool sparse() const { return selection != Selection::Dense; }
    [[nodiscard]] const DictionaryIds * dictionary() const { return std::get_if<DictionaryIds>(&values); }
    [[nodiscard]] bool continuesDictionary() const
    {
        const auto * ids = dictionary();
        return ids && !ids->startsDictionary();
    }

    [[nodiscard]] bool isConstant() const
    {
        const auto * ids = dictionary();
        return !sparse() && (std::holds_alternative<RepeatedString>(values) || (ids && std::holds_alternative<SingleId>(ids->encoding)));
    }
};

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
    static constexpr size_t prefix = 64;
};

/// Direct strings have a separate payload at every mark. The writer uses these same byte counts
/// to price the layout and to tell the `Compact` part writer how much each stream will write.
struct DirectPayloadSize
{
    size_t lengths;
    size_t characters;
};

inline DirectPayloadSize directPayloadSize(const Layout & layout, const Statistics & stats)
{
    chassert(!layout.dictionary());
    if (const auto * variable = std::get_if<VariableLengths>(&layout.values))
        return {storedRows(layout.selection, stats.rows, stats.empty) * variable->bytes_per_length, stats.bytes};
    if (const auto * repeated = std::get_if<RepeatedString>(&layout.values))
        return {0, repeated->bytes};
    return {0, stats.bytes};
}

size_t layoutBytes(const Layout & layout, const Statistics & stats);
void writeHeader(WriteBuffer & out, const Layout & layout, const Statistics & stats);

/// `total_bytes` counts the bytes of every occurrence of a string. `low` and `high` hold the minimum
/// and maximum non-empty strings or their prefixes. Counting empty rows separately lets the reader
/// answer `min(s)` when any row is empty and still use `low` to filter non-empty values.
struct Header
{
    Layout layout;
    size_t rows = 0;
    size_t empty = 0;
    UInt64 total_bytes = 0;
    String low;
    String high;
    bool low_prefix = false;
    bool high_prefix = false;

    [[nodiscard]] size_t encoded() const { return storedRows(layout.selection, rows, empty); }
    [[nodiscard]] std::optional<size_t> nonEmptyLength() const;

    /// `read` stops before the selection. Each skip consumes the rest of this granule's layout
    /// from a different starting point. Use `skipCodes` after the header, `skipIds` after the
    /// selection, or `skipRowIds` after reading a dictionary's translation table, if present.
    void read(ReadBuffer & in);
    void skipCodes(ReadBuffer & in) const;
    void skipIds(ReadBuffer & in) const;
    void skipRowIds(ReadBuffer & in) const;
};

/// The writer learns the final key count and widths only when the group closes. Putting them
/// in the first layout would require buffering all intervening IDs. Even a dictionary of just
/// 128 keys can span 100 million rows and require 87.5 MB of packed IDs. Every mark can seek
/// directly to this descriptor in the size stream.
///
/// For example, `["FR", "IT"]` initially needs one bit per ID and a common key width of two.
/// Appending `"USA"` changes the final lengths to `[2, 2, 3]`. The first granule still uses one bit
/// per ID, and a later granule can refer to ID 2 without rewriting the first granule.
struct DictionaryLayout
{
    UInt32 key_count = 0;
    std::variant<VariableLengths, FixedWidth> lengths = VariableLengths{1};
    std::optional<UInt32> empty_id;

    [[nodiscard]] size_t sizeStreamBytes() const;
    void writeDescriptor(WriteBuffer & out) const;
    static DictionaryLayout readDescriptor(ReadBuffer & in);
};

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

[[noreturn]] void throwInvalidGranule(std::string_view field);

inline void check(bool valid, std::string_view field)
{
    if (unlikely(!valid))
        throwInvalidGranule(field);
}

}
