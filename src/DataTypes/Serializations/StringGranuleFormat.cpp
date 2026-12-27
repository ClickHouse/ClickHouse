#include <DataTypes/Serializations/StringGranuleFormat.h>

#include <DataTypes/Serializations/SerializationString.h>
#include <IO/ReadHelpers.h>
#include <IO/VarInt.h>
#include <IO/WriteHelpers.h>

namespace DB::ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace DB::StringGranules
{

void throwInvalidGranule(std::string_view field)
{
    throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid String granule {}", field);
}

namespace
{
/// Each record in `s.layout` describes one granule. The fields below appear in order. Counts, byte
/// totals, string widths and individual IDs in the header use `VarUInt` unless specified otherwise.
///
/// 1. The flag byte holds `WireForm` in bits 0..2 and `Selection` in bits 3..4. Bits 5 and 6 say
///    whether the minimum and maximum were truncated. Bit 7 must be set exactly for forms 3..6.
/// 2. The row count and empty count precede the minimum and maximum non-empty strings. Each bound
///    has a one-byte length followed by up to 64 bytes. An all-empty granule omits both bounds.
/// 3. The form determines the remaining header fields.
///
///    `Plain`      Total string bytes, then a byte giving the length width in `s.size` (1, 2, 4 or 8).
///    `Fixed`      Common string width. The character stream stores every selected value.
///    `Constant`   Length of the single string stored in the character stream.
///    Forms 3..6   Referenced key count, total string bytes, then one byte giving the bit width.
///                 A sparse selection adds the empty key's ID. `Offset` then adds the base, while
///                 `Shared` with just one referenced key adds its ID. For a single key in `Fresh`,
///                 the ID is zero for dense rows or the slot opposite the empty key for sparse rows.
///
/// 4. `Dense` needs no selection bytes. `Bitmap` has one bit per row, set for non-empty rows.
///    `Positions` lists their zero-based row numbers using `bit_width(rows - 1)` bits each.
/// 5. For `Translated` the header width applies to the shared IDs in the translation table.
///    The row codes index that table using `bit_width(referenced_keys - 1)` bits each. For other
///    dictionary forms the width applies directly to the row codes. A zero width omits them.
///
/// The selection, table and row codes each start on a byte boundary. Packing fills low bits first,
/// so the two-bit codes `[2, 0, 2, 1]` occupy one byte, `0x62`.
///
/// `Fresh` starts a dictionary. `Shared`, `Translated` and `Offset` continue it, so only `Wide` parts
/// can use these three forms. `Fresh` and `Shared` use dictionary IDs directly. `Offset` stores the
/// difference between each ID and the base.
///
/// Direct values use `s.size` only for `Plain`, with one little-endian length per stored row.
/// Each dictionary writes one little-endian `UInt32` descriptor in `s.size` for the whole group.
/// Its low 16 bits give the final key count. The remaining bits have two interpretations.
///
///   Bit 31 clear   Bits 16..30 give the bytes per key length (1, 2 or 4). The lengths follow in ID order.
///   Bit 31 set     Bits 16..30 give the empty ID plus one, or zero if absent. One `VarUInt` follows
///                  with the common byte width of the non-empty keys.
enum class WireForm : UInt8 { Plain = 0, Fixed = 1, Constant = 2, Fresh = 3, Shared = 4, Translated = 5, Offset = 6 };

WireForm wireForm(const Layout & layout)
{
    if (const auto * ids = layout.dictionary())
    {
        if (ids->startsDictionary())
            return WireForm::Fresh;
        if (std::holds_alternative<TranslatedIds>(ids->encoding))
            return WireForm::Translated;
        if (const auto * packed = std::get_if<PackedIds>(&ids->encoding); packed && packed->base)
            return WireForm::Offset;
        return WireForm::Shared;
    }
    if (std::holds_alternative<VariableLengths>(layout.values))
        return WireForm::Plain;
    if (std::holds_alternative<FixedWidth>(layout.values))
        return WireForm::Fixed;
    return WireForm::Constant;
}

/// The writer counts and emits the same fields. For example, a single shared ID of zero
/// still takes one byte, while a single ID in a new dictionary is implicit.
void writeParameters(const Layout & layout, size_t total_bytes, auto var_uint, auto byte)
{
    if (const auto * ids = layout.dictionary())
    {
        /// For ["ab", "ab", "x"] the total is five, even though the keys occupy three bytes.
        var_uint(ids->referenced_keys);
        var_uint(total_bytes);
        const auto * table = std::get_if<TranslatedIds>(&ids->encoding);
        byte(table ? table->bits_per_entry : ids->rowBitWidth());
        if (ids->sparse_empty_id)
            var_uint(*ids->sparse_empty_id);
        if (ids->startsDictionary())
            return;
        if (const auto * single = std::get_if<SingleId>(&ids->encoding))
            var_uint(single->id);
        else if (const auto * packed = std::get_if<PackedIds>(&ids->encoding); packed && packed->base)
            var_uint(packed->base);
    }
    else if (const auto * variable = std::get_if<VariableLengths>(&layout.values))
    {
        var_uint(total_bytes);
        byte(variable->bytes_per_length);
    }
    else if (const auto * fixed = std::get_if<FixedWidth>(&layout.values))
        var_uint(fixed->bytes_per_value);
    else
        var_uint(std::get<RepeatedString>(layout.values).bytes);
}

UInt64 number(ReadBuffer & in)
{
    UInt64 result = 0;
    readVarUInt(result, in);
    return result;
}

UInt8 byte(ReadBuffer & in)
{
    UInt8 result = 0;
    readBinary(result, in);
    return result;
}

DictionaryIds readDictionaryIds(ReadBuffer & in, WireForm form, Header & header)
{
    const size_t keys = number(in);
    const bool sparse = header.layout.sparse();
    check(keys && keys <= header.encoded() && keys + sparse <= max_keys, "cardinality");
    check(header.empty != header.rows || keys == 1, "empty cardinality");
    check(form != WireForm::Translated || keys > 1, "translation count");

    header.total_bytes = number(in);
    const size_t non_empty = header.rows - header.empty;
    check(header.total_bytes >= non_empty && header.total_bytes <= non_empty * max_bytes, "dictionary byte count");

    const UInt8 width = byte(in);
    check(width >= std::bit_width(keys - 1) && width <= std::bit_width(max_keys - 1), "ID width");
    const auto usage = form == WireForm::Fresh ? DictionaryUsage::Start : DictionaryUsage::Continue;
    DictionaryIds ids{usage, static_cast<UInt32>(keys), {}, PackedIds{0, width}};
    if (sparse)
    {
        const size_t id = number(in);
        check(id < max_keys, "empty ID");
        ids.sparse_empty_id = static_cast<UInt32>(id);
    }
    if (form == WireForm::Translated)
        ids.encoding = TranslatedIds{width};
    else if (form == WireForm::Offset)
    {
        const size_t base = number(in);
        check(base && keys > 1 && base <= max_keys - keys, "base ID");
        ids.encoding = PackedIds{static_cast<UInt32>(base), width};
    }
    else if (keys == 1)
    {
        check(!width, "constant ID width");
        UInt32 id = 0;
        if (form == WireForm::Shared)
        {
            const size_t shared_id = number(in);
            check(shared_id < max_keys, "constant ID");
            id = static_cast<UInt32>(shared_id);
        }
        else if (ids.sparse_empty_id)
        {
            /// A fresh ["", "Paris"] or ["Paris", ""] has just one non-empty ID.
            check(*ids.sparse_empty_id < 2, "constant empty ID");
            id = 1 - *ids.sparse_empty_id;
        }
        ids.encoding = SingleId{id};
    }
    return ids;
}

/// For `["AA", "", "BB"]` the descriptor is `0x80020003` followed by width 2, and the character
/// stream contains `"AABB"`.
constexpr UInt32 fixed_dictionary = 1U << 31;
static_assert(max_keys < 1U << 15);
}

size_t layoutBytes(const Layout & layout, const Statistics & stats)
{
    size_t bytes = 1 + getLengthOfVarUInt(stats.rows) + getLengthOfVarUInt(stats.empty);
    if (stats.empty != stats.rows)
        bytes += 2 + std::min(stats.minimum.size(), Statistics::prefix) + std::min(stats.maximum.size(), Statistics::prefix);
    writeParameters(layout, stats.bytes, [&](UInt64 value) { bytes += getLengthOfVarUInt(value); }, [&](UInt8) { ++bytes; });
    bytes += selectionBytes(layout.selection, stats.rows, stats.empty);
    if (const auto * ids = layout.dictionary())
        bytes += ids->translationBytes() + ids->rowIdBytes(storedRows(layout.selection, stats.rows, stats.empty));
    return bytes;
}

void writeHeader(WriteBuffer & out, const Layout & layout, const Statistics & stats)
{
    const auto flags = static_cast<UInt8>(wireForm(layout)) | (static_cast<UInt8>(layout.selection) << 3)
        | ((stats.minimum_truncated || stats.minimum.size() > Statistics::prefix) << 5)
        | ((stats.maximum_truncated || stats.maximum.size() > Statistics::prefix) << 6)
        | ((layout.dictionary() != nullptr) << 7);
    writeBinary(static_cast<UInt8>(flags), out);
    writeVarUInt(stats.rows, out);
    writeVarUInt(stats.empty, out);
    if (stats.empty != stats.rows)
    {
        for (auto bound : {stats.minimum, stats.maximum})
        {
            auto prefix = bound.substr(0, Statistics::prefix);
            writeBinary(static_cast<UInt8>(prefix.size()), out);
            out.write(prefix.data(), prefix.size());
        }
    }
    writeParameters(layout, stats.bytes, [&](UInt64 value) { writeVarUInt(value, out); }, [&](UInt8 value) { writeBinary(value, out); });
}

/// For ["Paris", "", "Paris"] the length is 10 / 2, even if the dictionary has other keys.
std::optional<size_t> Header::nonEmptyLength() const
{
    if (const auto * fixed = std::get_if<FixedWidth>(&layout.values))
        return fixed->bytes_per_value;
    if (const auto * repeated = std::get_if<RepeatedString>(&layout.values))
        return repeated->bytes;
    if (const auto * ids = layout.dictionary(); ids && std::holds_alternative<SingleId>(ids->encoding))
        return empty == rows ? 0 : total_bytes / (rows - empty);
    return {};
}

void Header::skipCodes(ReadBuffer & in) const
{
    if (layout.sparse())
        in.ignore(selectionBytes(layout.selection, rows, empty));
    skipIds(in);
}

void Header::skipIds(ReadBuffer & in) const
{
    if (const auto * ids = layout.dictionary())
        in.ignore(ids->translationBytes() + ids->rowIdBytes(encoded()));
}

void Header::skipRowIds(ReadBuffer & in) const
{
    in.ignore(layout.dictionary()->rowIdBytes(encoded()));
}

void Header::read(ReadBuffer & in)
{
    const UInt8 flags = byte(in);
    const auto form = static_cast<WireForm>(flags & 7);
    layout.selection = static_cast<Selection>((flags >> 3) & 3);
    low_prefix = flags & 32;
    high_prefix = flags & 64;
    const bool indexed = flags & 128;
    check(form <= WireForm::Offset && layout.selection <= Selection::Positions && indexed == (form >= WireForm::Fresh), "flags");
    rows = number(in);
    empty = number(in);
    check(rows && rows <= max_rows && empty <= rows, "row count");
    check((!layout.sparse() && !indexed) || rows <= max_indexed_rows, "indexed row count");
    check(!layout.sparse() || (empty && empty != rows), "sparse count");
    if (empty != rows)
    {
        auto read_bound = [&](String & bound, bool truncated)
        {
            size_t length = byte(in);
            check(length && length <= Statistics::prefix && (!truncated || length == Statistics::prefix), "bound length");
            bound.resize(length);
            in.readStrict(bound.data(), length);
        };
        read_bound(low, low_prefix);
        read_bound(high, high_prefix);
        check(low <= high, "bound order");
    }
    else
    {
        check(!low_prefix && !high_prefix && (form == WireForm::Constant || indexed), "empty granule");
        low.clear();
        high.clear();
    }

    if (indexed)
        layout.values = readDictionaryIds(in, form, *this);
    else if (form == WireForm::Plain)
    {
        total_bytes = number(in);
        const UInt8 width = byte(in);
        check(std::has_single_bit(static_cast<unsigned>(width)) && width <= 8, "length width");
        layout.values = VariableLengths{width};
    }
    else
    {
        const UInt64 length = number(in);
        check(length <= SerializationString::MAX_STRING_SIZE && (length == 0) == (empty == rows), "width");
        check(!empty || layout.sparse() || empty == rows, "fixed-width empty count");
        check(!length || rows - empty <= std::numeric_limits<UInt64>::max() / length, "fixed byte count");
        total_bytes = length * (rows - empty);
        if (form == WireForm::Fixed)
            layout.values = FixedWidth{length};
        else
            layout.values = RepeatedString{length};
    }
}

size_t DictionaryLayout::sizeStreamBytes() const
{
    if (const auto * fixed = std::get_if<FixedWidth>(&lengths))
        return sizeof(UInt32) + getLengthOfVarUInt(fixed->bytes_per_value);
    return sizeof(UInt32) + key_count * std::get<VariableLengths>(lengths).bytes_per_length;
}

void DictionaryLayout::writeDescriptor(WriteBuffer & out) const
{
    if (const auto * fixed = std::get_if<FixedWidth>(&lengths))
    {
        const UInt32 empty_slot = empty_id ? *empty_id + 1 : 0;
        writeBinaryLittleEndian(fixed_dictionary | (empty_slot << 16) | key_count, out);
        writeVarUInt(fixed->bytes_per_value, out);
    }
    else
    {
        const UInt32 width = std::get<VariableLengths>(lengths).bytes_per_length;
        writeBinaryLittleEndian((width << 16) | key_count, out);
    }
}

DictionaryLayout DictionaryLayout::readDescriptor(ReadBuffer & in)
{
    UInt32 descriptor = 0;
    readBinaryLittleEndian(descriptor, in);
    DictionaryLayout result;
    result.key_count = descriptor & 0xffff;
    check(result.key_count && result.key_count <= max_keys, "dictionary count");
    if (descriptor & fixed_dictionary)
    {
        const UInt32 empty_slot = (descriptor & ~fixed_dictionary) >> 16;
        const UInt64 width = number(in);
        const size_t nonempty = result.key_count - (empty_slot != 0);
        const size_t limit = max_bytes - result.key_count * sizeof(UInt64);
        check(empty_slot <= result.key_count && width && nonempty && width <= limit / nonempty, "dictionary width");
        result.lengths = FixedWidth{width};
        if (empty_slot)
            result.empty_id = empty_slot - 1;
    }
    else
    {
        const UInt32 width = descriptor >> 16;
        check(std::has_single_bit(width) && width <= 4, "dictionary length width");
        result.lengths = VariableLengths{static_cast<UInt8>(width)};
    }
    return result;
}

}
