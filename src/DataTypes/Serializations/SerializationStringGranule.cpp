#include <DataTypes/Serializations/SerializationStringGranule.h>
#include <DataTypes/Serializations/SerializationString.h>
#include <DataTypes/Serializations/StringGranule.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/ProfileEvents.h>
#include <Common/StringAggregateBounds.h>
#include <Common/StringRangeFilter.h>
#include <Common/memcpySmall.h>
#include <Compression/PFor/bitpack.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <base/constexpr_helpers.h>
#include <base/simd.h>
#include <base/unaligned.h>
#include <algorithm>
#include <bit>
#include <functional>
#include <mutex>
#include <numeric>
#include <ranges>

namespace ProfileEvents
{
    extern const Event StringGranulesReadFromBounds;
    extern const Event StringGranulesReusedInMerge;
    extern const Event StringGranulesReadForSizePredicate;
    extern const Event StringDictionariesRead;
    extern const Event StringRangeFilterGranulesChecked;
    extern const Event StringRangeFilterGranulesSkipped;
}

namespace DB
{
namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace StringGranules
{
using Substream = ISerialization::Substream;
using WriteSettings = ISerialization::SerializeBinaryBulkSettings;
using ReadSettings = ISerialization::DeserializeBinaryBulkSettings;
using StatePtr = ISerialization::DeserializeBinaryBulkStatePtr;

bool shouldCompactDictionary(const IColumn & values, size_t rows, size_t max_referenced_keys)
{
    return values.size() > 2 * max_referenced_keys || (rows < 256 && values.byteSize() > 65536);
}

/// A single direct granule in a merge. Bounds belong to this object because the reader
/// can already be on a later mark when the merged block reaches the writer.
struct DirectEncoding
{
    String low;
    String high;
    Statistics stats;
    Choice choice;
    PaddedPODArray<UInt32> selected;
};

namespace
{
/// Match the maximum number of elements accepted by `SerializationArray` in a single read.
constexpr size_t max_rows = 1ULL << 40;
constexpr size_t max_indexed_rows = std::numeric_limits<UInt32>::max();
static_assert(max_indexed_rows <= std::numeric_limits<UInt64>::max() / max_bytes);

template <typename Settings>
auto * stream(Settings & settings, Substream::Type type, size_t uncompressed_bytes = 0)
{
    settings.path.push_back(type);
    if (uncompressed_bytes)
        settings.path.back().size_hint = Substream::SizeHint{.uncompressed = uncompressed_bytes};
    auto * result = settings.getter(settings.path);
    settings.path.pop_back();
    return result;
}

struct WriteState final : ISerialization::SerializeBinaryBulkState
{
    explicit WriteState(bool share) : policy{.share = share, .keep_small_dictionary = share} {}

    Policy policy;
    Dictionary dictionary;
    Granule granule;
    ColumnString::MutablePtr pending;
    PaddedPODArray<UInt32> positions;
    PaddedPODArray<UInt32> selected;
    VectorWithMemoryTracking<std::string_view> values;

    void encode(const IColumn & column, size_t offset, size_t count, WriteSettings & settings)
    {
        if (unlikely(count > max_rows))
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too many strings in one granule: {} (maximum {})", count, max_rows);
        if (unlikely(count > max_indexed_rows))
        {
            policy.keep_small_dictionary = false;

            /// A flattened `Array(String)` can have more than 2^32 elements. Skip the position
            /// and ID buffers entirely, including the remapping of an indexed input.
            auto rows = std::views::iota(offset, offset + count)
                | std::views::transform([&column](size_t row) { return column.getDataAt(row); });
            auto & stats = granule.stats;
            stats = {};
            stats.rows = count;
            granule.lengths.clear();
            unsigned __int128 bytes = 0;
            const auto first = rows.front();
            bool constant = true;
            for (auto value : rows)
            {
                bytes += value.size();
                stats.empty += value.empty();
                constant = constant && value == first;
                stats.observe(value);
            }
            if (bytes > MAX_TOTAL_STRING_SIZE)
                throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Total string bytes in one granule exceed {}", MAX_TOTAL_STRING_SIZE);
            stats.bytes = static_cast<size_t>(bytes);
            auto form = constant ? Form::Constant : !stats.empty && stats.equal_width ? Form::Fixed : Form::Plain;
            Choice choice{form, Selection::Dense};
            choice.length_width = lengthWidth(stats.longest);
            encodeChoice(rows, settings, choice, selected);
            return;
        }
        if (const auto * indexed = typeid_cast<const ColumnReplicated *>(&column))
        {
            const auto & strings = assert_cast<const ColumnString &>(*indexed->getNestedColumn());
            auto used = indexed->getIndexes().getUsedRows(offset, offset + count, strings.size(), &positions);
            values.clear();
            for (UInt64 row : assert_cast<const ColumnUInt64 &>(*used.rows).getData())
                values.push_back(strings.getDataAt(row));
            encodeRows(IndexedSlice{values, positions}, settings);
            return;
        }

        const auto & strings = assert_cast<const ColumnString &>(column);
        encodeRows(ColumnSlice{
            reinterpret_cast<const char *>(strings.getChars().data()),
            {strings.getOffsets().data() + offset - 1, count + 1}}, settings,
            !offset && count == strings.size() ? strings.getDirectEncoding().get() : nullptr);
    }

    void encodeRows(auto rows, WriteSettings & settings, const DirectEncoding * direct = nullptr)
    {
        /// A different preceding dictionary could change the decision even for identical input.
        /// Reconsider sharing in that case, and analyze any slice or joined granule from scratch.
        if (direct && !policy.keep_small_dictionary && !dictionary.granules && direct->stats.rows == rows.size())
        {
            granule.stats = direct->stats;
            granule.lengths.clear();
            ProfileEvents::increment(ProfileEvents::StringGranulesReusedInMerge);
            encodeChoice(rows, settings, direct->choice, direct->selected);
            return;
        }

        granule.analyze(rows, dictionary, policy);
        policy.keep_small_dictionary = granule.fits_small_dictionary;
        const Choice & choice = granule.best();
        if (choice.sparse())
        {
            selected.reserve(granule.stats.rows - granule.stats.empty);
            selectNonEmpty(rows, selected);
        }
        encodeChoice(rows, settings, choice, selected);
    }

    void flushDictionary(WriteSettings & settings)
    {
        writeDictionaryLengths(*stream(settings, Substream::StringSizes), dictionary);
        writeDictionaryStrings(*stream(settings, Substream::Regular, dictionary.characterBytes()), dictionary);
        dictionary.clear();
    }

    static void adjustPayloadMarks(WriteSettings & settings, WriteSettings::MarkAction action)
    {
        for (auto type : {Substream::StringSizes, Substream::Regular})
        {
            settings.path.push_back(type);
            settings.adjust_mark(settings.path, action);
            settings.path.pop_back();
        }
    }

    void closeDictionaryBeforeMark(WriteSettings & settings)
    {
        /// The previous group has reserved the start of both payload streams. Its last key is
        /// known only now. Write it before taking the mark for the next group or direct granule.
        flushDictionary(settings);
        adjustPayloadMarks(settings, WriteSettings::MarkAction::Refresh);
    }

    void encodeChoice(auto rows, WriteSettings & settings, const Choice & choice, const PaddedPODArray<UInt32> & non_empty)
    {
        if (dictionary.granules && !choice.reusesDictionary())
            closeDictionaryBeforeMark(settings);

        /// In a `Compact` part each call to the getter writes a mark into one shared file.
        /// Finish each stream before opening the next one, even if the next stream is empty.
        writeLayout(*stream(settings, Substream::StringLayout, choice.layout_bytes), granule, choice, non_empty);
        if (choice.usesDictionary())
        {
            /// A `Compact` dictionary ends at this granule. Write its keys while the source
            /// column is alive, without copying them or building a lookup for the next granule.
            if (settings.data_part_type == MergeTreeDataPartType::Compact)
            {
                dictionary.borrowKeys(granule);
                flushDictionary(settings);
            }
            else
                dictionary.commit(granule, choice);
            return;
        }

        const size_t stored = choice.sparse() ? non_empty.size() : rows.size();
        const size_t size_bytes = choice.form == Form::Plain ? stored * choice.length_width : 0;
        auto & sizes = *stream(settings, Substream::StringSizes, size_bytes);
        if (choice.form == Form::Plain)
        {
            const size_t count = rows.size();
            auto & lengths = granule.lengths;
            if (choice.sparse())
            {
                lengths.resize(non_empty.size());
                for (size_t i = 0; i < non_empty.size(); ++i)
                    lengths[i] = rows[non_empty[i]].size();
            }
            if (!lengths.empty())
                writeLengths(sizes, choice.length_width, lengths);
            else
            {
                /// A flattened array can be far larger than an ordinary granule. Limit the
                /// temporary length buffer when analysis did not already produce one.
                constexpr size_t batch = 65536;
                for (size_t start = 0; start < count; start += batch)
                {
                    lengths.resize(std::min(batch, count - start));
                    for (size_t i = 0; i < lengths.size(); ++i)
                        lengths[i] = rows[start + i].size();
                    writeLengths(sizes, choice.length_width, lengths);
                }
            }
        }

        const size_t chars = choice.form == Form::Constant ? granule.stats.minimum.size() : granule.stats.bytes;
        auto & data = *stream(settings, Substream::Regular, chars);
        if (choice.form == Form::Constant)
        {
            auto value = granule.stats.minimum;
            if (!value.empty())
                data.write(value.data(), value.size());
            return;
        }
        if constexpr (std::is_same_v<decltype(rows), ColumnSlice>)
        {
            /// Omitting empty rows does not change the contiguous character range.
            data.write(rows.chars + rows.offsets.front(), granule.stats.bytes);
        }
        else
        {
            for (size_t i = 0; i < rows.size(); ++i)
                data.write(rows[i].data(), rows[i].size());
        }
    }
};

}

void write(
    const IColumn & column, size_t offset, size_t limit, WriteSettings & settings,
    ISerialization::SerializeBinaryBulkStatePtr & state)
{
    auto & writer = assert_cast<WriteState &>(*state);
    size_t count = limit ? std::min(limit, column.size() - offset) : column.size() - offset;
    if (settings.granule_is_complete && (!writer.pending || writer.pending->empty()))
    {
        if (count)
            writer.encode(column, offset, count, settings);
        else if (writer.dictionary.granules)
        {
            /// Empty arrays write no string header. A seek here must find the next header's
            /// dictionary. Only the next non-empty granule tells us whether it still fits.
            if (writer.policy.keep_small_dictionary)
                WriteState::adjustPayloadMarks(settings, WriteSettings::MarkAction::Defer);
            else
                writer.closeDictionaryBeforeMark(settings);
        }
        else
        {
            /// The part writer discovers physical streams by serializing an empty slice.
            for (auto type : {Substream::StringLayout, Substream::StringSizes, Substream::Regular})
                stream(settings, type);
        }
        return;
    }

    /// A granule may span input blocks. Copy just the unfinished slice so the writer can release
    /// the rest of each block immediately, including when the granule ends with a zero-row call.
    if (!writer.pending)
        writer.pending = ColumnString::create();
    if (count)
    {
        if (const auto * indexed = typeid_cast<const ColumnReplicated *>(&column))
        {
            const auto & strings = *indexed->getNestedColumn();
            indexed->getIndexes().callForIndexes(
                [&](size_t, size_t row) { writer.pending->insertFrom(strings, row); }, offset, offset + count);
        }
        else
            writer.pending->insertRangeFrom(column, offset, count);
    }
    if (settings.granule_is_complete)
    {
        writer.encode(*writer.pending, 0, writer.pending->size(), settings);

        /// When input parts end on different mark boundaries, every subsequent granule can span
        /// two blocks. Reuse the buffer, but keep at most 1 MiB per column between granules.
        static constexpr size_t max_retained_buffer_bytes = 1 << 20;
        if (writer.pending->allocatedBytes() > max_retained_buffer_bytes)
            writer.pending.reset();
        else
            writer.pending->popBack(writer.pending->size());
    }
}

}

void SerializationString::serializeBinaryBulkStatePrefix(
    const IColumn &, SerializeBinaryBulkSettings & settings, SerializeBinaryBulkStatePtr & state) const
{
    if (!usesAdaptiveSerialization())
        return;
    if (settings.data_part_type == MergeTreeDataPartType::Unknown)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Adaptive strings require a MergeTree part");
    state = std::make_shared<StringGranules::WriteState>(settings.data_part_type == MergeTreeDataPartType::Wide);
}

void SerializationString::serializeBinaryBulkStateSuffix(SerializeBinaryBulkSettings & settings, SerializeBinaryBulkStatePtr & state) const
{
    if (!usesAdaptiveSerialization())
        return;
    auto & writer = *checkAndGetState<StringGranules::WriteState>(state);
    if (writer.pending && !writer.pending->empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unfinished String granule before the final mark");
    if (writer.dictionary.granules)
        writer.flushDictionary(settings);
    state.reset();
}

namespace StringGranules
{
namespace
{

void check(bool valid, std::string_view field)
{
    if (unlikely(!valid))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid String granule {}", field);
}

UInt64 number(ReadBuffer & in)
{
    UInt64 result = 0;
    readVarUInt(result, in);
    return result;
}

/// Widen directly from the input buffer into offsets, dictionary lengths or `s.size`.
template <typename Transform = std::identity>
void readLengths(ReadBuffer & in, UInt8 width, std::span<UInt64> dest, Transform transform = {})
{
    withLengthType(width, [&]<typename T>
    {
        while (!dest.empty())
        {
            const size_t batch = std::min(dest.size(), in.available() / sizeof(T));
            if (!batch)
            {
                T length;
                readBinaryLittleEndian(length, in);
                dest.front() = transform(length);
                dest = dest.subspan(1);
                continue;
            }
            const char * src = in.position();
            for (size_t i = 0; i < batch; ++i)
                dest[i] = transform(unalignedLoadLittleEndian<T>(src + i * sizeof(T)));
            in.position() += batch * sizeof(T);
            dest = dest.subspan(batch);
        }
    });
}

UInt8 byte(ReadBuffer & in)
{
    UInt8 result = 0;
    readBinary(result, in);
    return result;
}

using Codes = PaddedPODArray<UInt32>;

/// Eight IDs occupy exactly `bits` bytes. Start each 32-bit lane at the first byte of
/// its ID, then shift away the preceding bits. For 13-bit IDs the first three lanes start
/// at bytes [0, 1, 3] and discard [0, 5, 2] bits. Even at width 14 one load covers all lanes.
template <size_t bits, size_t... i>
ALWAYS_INLINE void unpackEight(const uint8_t * in, UInt32 * out, std::index_sequence<i...>)
{
    static_assert(bits <= 14);
    UInt8x16 bytes;
    SIMD::load(bytes, in);
    const auto lanes = __builtin_shufflevector(bytes, bytes, ((i / 4) * bits / 8 + i % 4)...);
    constexpr UInt32x8 shifts{
        0, bits % 8, 2 * bits % 8, 3 * bits % 8, 4 * bits % 8, 5 * bits % 8, 6 * bits % 8, 7 * bits % 8};
    SIMD::store(out, (__builtin_bit_cast(UInt32x8, lanes) >> shifts) & ((1U << bits) - 1));
}

void unpackCodes(const uint8_t * in, size_t count, UInt8 width, UInt32 * out)
{
    chassert(width <= 32);
    if (width == 8)
    {
        std::copy_n(in, count, out);
        return;
    }
    static_for<size_t{1}, std::bit_width(max_keys - 1) + 1>([&](auto bits)
    {
        if (width != bits)
            return false;
        if constexpr (std::endian::native == std::endian::little)
        {
            /// The last load must stay inside the packed range, including for one-bit IDs.
            while (count * bits >= 128)
            {
                unpackEight<bits>(in, out, std::make_index_sequence<32>{});
                in += bits;
                out += 8;
                count -= 8;
            }
        }
        return true;
    });
    PFor::detail::unpackBits(in, count, width, out);
}

/// A packed range can straddle two compression blocks. Keep the input cursor valid until
/// the consumer has finished with the bytes, including when it can use them in place.
void readPacked(ReadBuffer & in, size_t bytes, auto consume)
{
    if (bytes <= in.available())
    {
        consume(reinterpret_cast<const uint8_t *>(in.position()));
        in.position() += bytes;
    }
    else
    {
        PaddedPODArray<uint8_t> buffer(bytes);
        in.readStrict(reinterpret_cast<char *>(buffer.data()), bytes);
        consume(buffer.data());
    }
}

void unpack(ReadBuffer & in, size_t count, UInt8 width, Codes & result)
{
    result.resize(count);
    readPacked(in, PFor::detail::packedBytes(count, width), [&](const uint8_t * packed)
    {
        unpackCodes(packed, count, width, result.data());
    });
}

struct Header : Layout
{
    size_t rows = 0;
    size_t empty = 0;
    UInt64 total_bytes = 0;
    UInt64 fixed_length = 0;
    size_t key_count = 0;
    UInt8 id_width = 0;
    UInt8 length_width = 0;
    UInt32 empty_id = 0;
    UInt32 base_id = 0;
    String low;
    String high;
    bool low_prefix = false;
    bool high_prefix = false;

    [[nodiscard]] size_t encoded() const { return rows - (sparse() ? empty : 0); }

    /// A constant can be stored directly or name a key in a new or shared dictionary. Sparse granules
    /// also need the positions of the non-empty rows, so they cannot use a single ID for all rows.
    [[nodiscard]] bool constant() const { return !sparse() && (form == Form::Constant || (usesDictionary() && key_count == 1)); }

    /// With one non-empty key the logical byte count includes every occurrence. For
    /// ["Paris", "", "Paris"] the length is 10 / 2, even if the dictionary has other keys.
    [[nodiscard]] std::optional<size_t> nonEmptyLength() const
    {
        if (form == Form::Fixed || form == Form::Constant)
            return fixed_length;
        if (usesDictionary() && key_count == 1)
            return empty == rows ? 0 : total_bytes / (rows - empty);
        return {};
    }

    void skipCodes(ReadBuffer & in) const
    {
        if (sparse())
        {
            if (selection == Selection::Bitmap)
                in.ignore(PFor::detail::packedBytes(rows, 1));
            else
                in.ignore(PFor::detail::packedBytes(encoded(), std::bit_width(rows - 1)));
        }
        skipIds(in);
    }

    /// In a translated granule, `id_width` describes the translation table. The rows
    /// index that table, so a translation such as [42, 9000] needs just one bit per row.
    [[nodiscard]] UInt8 rowIdWidth() const
    {
        return form == Form::Translated ? static_cast<UInt8>(std::bit_width(key_count - 1)) : id_width;
    }

    void skipRowIds(ReadBuffer & in) const
    {
        in.ignore(PFor::detail::packedBytes(encoded(), rowIdWidth()));
    }

    void skipIds(ReadBuffer & in) const
    {
        if (form == Form::Translated)
            in.ignore(PFor::detail::packedBytes(key_count, id_width));
        if (usesDictionary())
            skipRowIds(in);
    }

    void read(ReadBuffer & in)
    {
        UInt8 flags = byte(in);
        form = static_cast<Form>(flags & 7);
        selection = static_cast<Selection>((flags >> 3) & 3);
        low_prefix = flags & 32;
        high_prefix = flags & 64;
        const bool has_total = flags & 128;
        check(form <= Form::Offset && selection <= Selection::Positions && has_total == usesDictionary(), "flags");
        rows = number(in);
        empty = number(in);
        check(rows && rows <= max_rows && empty <= rows, "row count");
        check((!sparse() && !usesDictionary()) || rows <= max_indexed_rows, "indexed row count");
        check(!sparse() || (empty && empty != rows), "sparse count");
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
            check(!low_prefix && !high_prefix && (form == Form::Constant || usesDictionary()), "empty granule");
            low.clear();
            high.clear();
        }

        base_id = 0;
        if (usesDictionary())
            readDictionaryHeader(in);
        else if (form == Form::Plain)
        {
            total_bytes = number(in);
            length_width = byte(in);
            check(std::has_single_bit(static_cast<unsigned>(length_width)) && length_width <= 8, "length width");
        }
        else
        {
            fixed_length = number(in);
            check(fixed_length <= SerializationString::MAX_STRING_SIZE && (fixed_length == 0) == (empty == rows), "width");
            check(!empty || sparse() || empty == rows, "fixed-width empty count");
            check(!fixed_length || rows - empty <= std::numeric_limits<UInt64>::max() / fixed_length, "fixed byte count");
            total_bytes = fixed_length * (rows - empty);
        }
    }

private:
    void readDictionaryHeader(ReadBuffer & in)
    {
        key_count = number(in);
        check(key_count && key_count <= encoded() && key_count + sparse() <= max_keys, "cardinality");
        check(empty != rows || key_count == 1, "empty cardinality");
        check(form != Form::Translated || key_count > 1, "translation count");

        total_bytes = number(in);
        check(total_bytes >= rows - empty && total_bytes <= (rows - empty) * max_bytes, "dictionary byte count");

        id_width = byte(in);
        check(id_width >= std::bit_width(key_count - 1) && id_width <= std::bit_width(max_keys - 1), "ID width");
        if (sparse())
        {
            size_t id = number(in);
            check(id < max_keys, "empty ID");
            empty_id = static_cast<UInt32>(id);
        }
        if (form == Form::Offset)
        {
            size_t id = number(in);
            check(id && key_count > 1 && id <= max_keys - key_count, "base ID");
            base_id = static_cast<UInt32>(id);
        }
        else if (key_count == 1)
        {
            check(!id_width, "constant ID width");
            if (form == Form::Shared)
            {
                size_t id = number(in);
                check(id < max_keys, "constant ID");
                base_id = static_cast<UInt32>(id);
            }
            else if (sparse())
            {
                /// A fresh ["", "Paris"] or ["Paris", ""] has just one non-empty ID.
                check(empty_id < 2, "constant empty ID");
                base_id = 1 - empty_id;
            }
        }
    }
};

struct Input
{
    Input(ReadSettings & settings_, ReadBuffer & layout_, const ReadOptions & options_)
        : settings(settings_), layout(layout_), options(options_)
    {
    }

    ReadSettings & settings;
    ReadBuffer & layout;
    const ReadOptions & options;
    ReadBuffer * lengths = nullptr;
    ReadBuffer * data = nullptr;

    /// In a `Wide` part, consecutive plain and fixed-width granules share a range of the character stream.
    /// The reader validates offsets per mark, then allocates and reads the characters once.
    void deferCharacters(ColumnString & strings, size_t first)
    {
        if (!pending_strings)
        {
            pending_strings = &strings;
            first_row = first;
        }
    }

    void finishCharacters()
    {
        if (pending_strings)
        {
            readStringBytes(*pending_strings, *data, first_row, settings.string_value_filter.get());
            pending_strings = nullptr;
        }
    }

    /// A block can start with indexed rows and end with plain or fixed-width strings.
    /// If only the offsets of the suffix have been read, inserting the prefix now lets the
    /// reader write the remaining bytes directly to their final positions.
    bool tryFinishCharactersWithPrefix(const ColumnString & prefix)
    {
        if (!pending_strings || first_row)
            return false;

        auto & offsets = pending_strings->getOffsets();
        auto & chars = pending_strings->getChars();
        const size_t bytes = prefix.getChars().size();
        check(bytes <= MAX_TOTAL_STRING_SIZE - offsets.back(), "mixed string size");
        first_row = prefix.size();
        const size_t rows = offsets.size();
        offsets.resize(rows + first_row);
        for (size_t i = rows; i; --i)
            offsets[first_row + i - 1] = offsets[i - 1] + bytes;
        std::copy_n(prefix.getOffsets().data(), first_row, offsets.data());

        /// A selective `PREWHERE` grows the buffer only for strings that pass the filter.
        if (!settings.string_value_filter)
            chars.reserve_exact(offsets.back());
        chars.insert(prefix.getChars().begin(), prefix.getChars().end());
        finishCharacters();
        return true;
    }

    [[nodiscard]] bool compact() const { return settings.data_part_type == MergeTreeDataPartType::Compact; }

    void openPayload(bool values)
    {
        if (lengths)
            return;
        if (compact())
        {
            /// All three streams share a cursor in a `Compact` part. Once the layout has
            /// been read, lengths and characters follow in order without any further seeks.
            lengths = &layout;
            if (values)
                data = &layout;
            return;
        }
        lengths = stream(settings, Substream::StringSizes);
        if (values)
            data = stream(settings, Substream::Regular);
        check(lengths && (!values || data), "payload streams");
    }

    void seekPayload(size_t mark)
    {
        for (auto type : {Substream::StringSizes, Substream::Regular})
        {
            if (type == Substream::Regular && !data)
                continue;
            settings.path.push_back(type);
            options.seek_to_mark(settings.path, mark);
            settings.path.pop_back();
        }
    }

private:
    ColumnString * pending_strings = nullptr;
    size_t first_row = 0;
};

/// Readers taking different mark ranges of one part clone the same prefix state. Each reader
/// has its own cursor, but they share this object for one physical column. A dictionary always
/// advances the size stream, so equal first and last size marks allow at most one dictionary.
/// Load it only on demand, since a query answered from the layout never needs the keys.
struct PartDictionary
{
    std::once_flag once;
    PaddedPODArray<UInt64> lengths;
    UInt64 fixed_key_width = 0;
    ColumnPtr values;
};

/// The selection for a range inside a sparse granule. Positions are relative to the granule,
/// so a read starting at row 3 maps positions [4, 6] to output rows [1, 3].
struct SparseRange
{
    size_t first = 0;
    size_t count = 0;
    std::span<const UInt32> selected;

    /// Expands the last `selected.size()` entries in place. Sorted positions never move an entry left,
    /// so copying backwards preserves unread values. With positions [1, 4] and [A, B, _, _, _],
    /// moving B to row 4 first leaves row 1 free for A.
    template <typename T>
    void expand(PaddedPODArray<T> & data, T empty) const
    {
        const size_t nonempty = selected.size();
        if (nonempty == count)
            return;

        const size_t start = data.size() - nonempty;
        data.resize_fill(start + count, empty);
        auto * out = data.data() + start;
        for (size_t i = nonempty; i; --i)
            std::swap(out[i - 1], out[selected[i - 1] - first]);
    }
};

/// A partial read resumes the same granule in the next block. Direct strings come from the
/// payload, indexed strings and constants come from a values column, and a skipped range only
/// contributes to the row mask. Bounds stand in for the values of a complete granule.
enum class ReadMode : UInt8 { Direct, Indexed, Skip, Bounds };

struct ReadState final : ISerialization::DeserializeBinaryBulkState
{
    explicit ReadState(std::shared_ptr<PartDictionary> dictionary = std::make_shared<PartDictionary>())
        : part_dictionary(std::move(dictionary))
    {
    }

    bool needs_values = false;
    bool needs_sizes = false;
    std::shared_ptr<PartDictionary> part_dictionary;
    Header header;
    size_t offset = 0;
    size_t mark = 0;
    ReadMode mode = ReadMode::Direct;
    std::optional<UInt32> empty_key;
    bool seek_payload = false;
    size_t remaining_bytes = 0;
    Codes selected;

    /// Each key caches the predicate result and a separate empty-key flag. This lets a
    /// length-only read verify the empty count without looking up each length again.
    static constexpr UInt8 comparison_mask = 1;
    static constexpr UInt8 empty_key_flag = 2;
    PaddedPODArray<UInt8> classes;
    ColumnUInt32::MutablePtr codes = ColumnUInt32::create();
    PaddedPODArray<UInt64> lengths;
    UInt64 fixed_key_width = 0;
    ColumnPtr values;

    DeserializeBinaryBulkStatePtr cloneImpl(DeserializeBinaryBulkStateCloneContext &) const override
    {
        auto result = std::make_shared<ReadState>(part_dictionary);
        result->needs_values = needs_values;
        result->needs_sizes = needs_sizes;
        return result;
    }

    void reset(size_t first_mark)
    {
        header.rows = offset = 0;
        mark = first_mark;
        seek_payload = false;
        lengths.clear();
        values.reset();
    }

    void readPositions(ReadBuffer & in)
    {
        if (!header.sparse())
            return;
        if (header.selection == Selection::Bitmap)
        {
            /// Both sparse layouts yield the same ordered list. For the bitmap 0b10010
            /// visit just bits 1 and 4 instead of allocating a flag for every row.
            selected.clear();
            selected.reserve(header.encoded());
            readPacked(in, PFor::detail::packedBytes(header.rows, 1), [&](const uint8_t * packed)
            {
                for (size_t row = 0; row < header.rows; row += 64)
                {
                    const auto * word = packed + row / 8;
                    const auto bits = static_cast<unsigned>(std::min<size_t>(64, header.rows - row));
                    UInt64 mask = bits == 64
                        ? unalignedLoadLittleEndian<UInt64>(word)
                        : unalignedLoadLittleEndian<UInt64>(word, (bits + 7) / 8) & PFor::detail::lowMask<UInt64>(bits);
                    for (; mask; mask &= mask - 1)
                        selected.push_back(static_cast<UInt32>(row + std::countr_zero(mask)));
                }
            });
            check(selected.size() == header.encoded(), "bitmap");
        }
        else
        {
            unpack(in, header.encoded(), static_cast<UInt8>(std::bit_width(header.rows - 1)), selected);
            size_t next = 0;
            for (auto pos : selected)
            {
                check(pos >= next && pos < header.rows, "sparse position");
                next = size_t(pos) + 1;
            }
        }
    }

    [[nodiscard]] SparseRange sparseRange(size_t first, size_t count) const
    {
        if (count == header.rows)
            return {first, count, selected};
        const auto * begin = std::lower_bound(selected.begin(), selected.end(), first);
        const auto * end = std::lower_bound(begin, selected.end(), first + count);
        return {first, count, {begin, end}};
    }

    void keepDirectEncoding(ColumnString & strings)
    {
        auto encoding = std::make_shared<DirectEncoding>();
        encoding->choice = Choice{header.form, header.selection};
        encoding->choice.length_width = header.length_width;
        encoding->low = header.low;
        encoding->high = header.high;
        encoding->stats = Statistics{
            .rows = header.rows,
            .empty = header.empty,
            .bytes = header.total_bytes,
            .minimum = encoding->low,
            .maximum = encoding->high,
            .minimum_truncated = header.low_prefix,
            .maximum_truncated = header.high_prefix};
        if (header.sparse())
            encoding->selected.swap(selected);
        strings.setDirectEncoding(std::move(encoding));
    }

    void readCodes(Input & input, bool whole)
    {
        auto & in = input.layout;
        auto & ids = codes->getData();
        Codes translation;
        if (header.form == Form::Translated)
            unpack(in, header.key_count, header.id_width, translation);
        if (header.key_count == 1)
        {
            ids.clear();
            ids.resize_fill(header.encoded(), header.base_id);
            return;
        }
        const UInt8 width = header.rowIdWidth();
        const size_t count = header.encoded();
        const size_t bytes = PFor::detail::packedBytes(count, width);
        readPacked(in, bytes, [&](const uint8_t * packed)
        {
            /// Maps often repeat the same ordered keys. Compare whole bytes before unpacking
            /// so a flat read can expand just one period. For three keys with two-bit IDs,
            /// eight map rows form a six-byte period. Partial and indexed reads need all IDs.
            size_t rows = count;
            const bool flat_read = !needs_sizes && !input.options.encoded_result;
            if (whole && flat_read && !header.empty && count >= 2 * header.key_count)
            {
                const size_t period = std::lcm(header.key_count, size_t{8});
                const size_t period_bytes = period / 8 * width;
                if (count >= 2 * period && !memcmp(packed, packed + period_bytes, bytes - period_bytes))
                    rows = period;
            }
            ids.resize(rows);
            unpackCodes(packed, ids.size(), width, ids.data());
        });
        if (header.form == Form::Offset)
        {
            for (auto & id : ids)
                id += header.base_id;
        }
        else if (header.form == Form::Translated)
        {
            for (auto & id : ids)
            {
                check(id < translation.size(), "local ID");
                id = translation[id];
            }
        }
    }

    void validateEmptyCount(size_t empty) const
    {
        /// Sparse granules omit every empty row, so none of the stored IDs can name the empty key.
        check(empty == (header.sparse() ? 0 : header.empty), "dictionary empty count");
    }

    void validateCodes(size_t available) const
    {
        const auto & ids = codes->getData();
        check(std::ranges::max(ids) < available, "dictionary ID");

        /// A dictionary has at most one empty key. Counting its ID avoids an indirect
        /// length lookup for every row, including when the dictionary spans many granules.
        validateEmptyCount(empty_key ? std::count(ids.begin(), ids.end(), *empty_key) : 0);
    }

    [[nodiscard]] bool rejected(const ReadOptions & options) const
    {
        if (options.filters.empty())
            return false;
        ProfileEvents::increment(ProfileEvents::StringRangeFilterGranulesChecked);
        bool need_empty = header.empty != 0;
        bool need_other = header.empty != header.rows;
        for (const auto & filter : options.filters)
        {
            if (need_empty && filter->rejects("", "", false))
                need_empty = false;
            if (need_other && filter->rejects(header.low, header.high, header.high_prefix))
                need_other = false;
        }
        if (need_empty || need_other)
            return false;
        ProfileEvents::increment(ProfileEvents::StringRangeFilterGranulesSkipped);
        return true;
    }

    void loadDictionary(Input & input)
    {
        classes.clear();
        if (input.options.has_single_payload && !input.settings.string_value_filter)
        {
            std::call_once(part_dictionary->once, [&]
            {
                input.settings.path.push_back(Substream::StringSizes);
                const bool single = input.options.has_single_payload(input.settings.path);
                input.settings.path.pop_back();
                if (single)
                {
                    readDictionary(input);
                    part_dictionary->lengths.assign(lengths.begin(), lengths.end());
                    part_dictionary->fixed_key_width = fixed_key_width;
                    part_dictionary->values = values;
                }
            });
            if (!part_dictionary->lengths.empty())
            {
                lengths.assign(part_dictionary->lengths.begin(), part_dictionary->lengths.end());
                fixed_key_width = part_dictionary->fixed_key_width;
                values = part_dictionary->values;
                return;
            }
        }
        readDictionary(input);
    }

    void readDictionary(Input & input)
    {
        ProfileEvents::increment(ProfileEvents::StringDictionariesRead);
        UInt32 descriptor = 0;
        readBinaryLittleEndian(descriptor, *input.lengths);
        bool fixed = descriptor & fixed_dictionary;
        UInt32 count = descriptor & 0xffff;
        check(count && count <= max_keys, "dictionary count");
        size_t bytes = 0;
        lengths.resize_exact(count);
        size_t limit = max_bytes - count * sizeof(UInt64);
        fixed_key_width = 0;
        if (fixed)
        {
            UInt32 empty_slot = (descriptor & ~fixed_dictionary) >> 16;
            UInt64 width = number(*input.lengths);
            size_t nonempty = count - (empty_slot != 0);
            check(empty_slot <= count && width && nonempty && width <= limit / nonempty, "dictionary width");
            fixed_key_width = width;
            bytes = width * nonempty;
            std::fill(lengths.begin(), lengths.end(), width);
            if (empty_slot)
                lengths[empty_slot - 1] = 0;
        }
        else
        {
            const UInt32 width = descriptor >> 16;
            check(std::has_single_bit(width) && width <= 4, "dictionary length width");
            readLengths(*input.lengths, static_cast<UInt8>(width), lengths);

            /// At most 10,000 lengths of at most 32 bits each fit in the accumulator.
            bytes = std::accumulate(lengths.begin(), lengths.end(), UInt64{0});
            check(bytes <= limit, "dictionary bytes");
        }
        if (input.data)
        {
            auto dictionary = ColumnString::create();

            /// Both sizes are already known. Rounding each buffer up to a power of two can
            /// nearly double the retained memory of a dictionary shared by many blocks.
            dictionary->getChars().reserve_exact(bytes);
            auto & offsets = dictionary->getOffsets();
            offsets.resize_exact(count);
            std::partial_sum(lengths.begin(), lengths.end(), offsets.begin());

            /// A private dictionary can drop bytes rejected by `PREWHERE` before it becomes
            /// immutable. Only unfiltered dictionaries enter the shared prefix cache.
            readStringBytes(*dictionary, *input.data, 0, input.settings.string_value_filter.get());
            values = std::move(dictionary);
        }
    }

    void loadConstant(Input & input)
    {
        lengths.clear();
        if (header.sparse())
        {
            /// The presence bits are the row IDs into `["", value]`.
            lengths.push_back(0);
            auto & ids = codes->getData();
            ids.clear();
            appendByPresence(ids, UInt32{0}, UInt32{1});
        }
        lengths.push_back(header.fixed_length);
        if (input.data)
        {
            auto dictionary = ColumnString::create();
            if (header.sparse())
                dictionary->insertDefault();
            auto & chars = dictionary->getChars();
            chars.resize_exact(header.fixed_length);
            input.data->readStrict(reinterpret_cast<char *>(chars.data()), header.fixed_length);
            dictionary->getOffsets().push_back(header.fixed_length);
            values = std::move(dictionary);
        }
    }

    /// Maps local IDs to lengths or predicate results and returns the appended rows.
    /// For shared lengths [4, 6, 9] and translation [2, 0], local IDs look up [9, 4].
    /// Each batch reuses the same scratch space, regardless of the granule size.
    template <typename T>
    [[nodiscard]] std::span<T> decodeLookup(ReadBuffer & in, PaddedPODArray<T> & data, std::span<const T> lookup)
    {
        const size_t start = data.size();
        const size_t rows = header.encoded();
        data.resize(start + rows);
        auto * const first = data.data() + start;
        auto & scratch = codes->getData();
        PaddedPODArray<T> local;
        if (header.form == Form::Offset)
        {
            check(header.base_id < lookup.size(), "base ID");
            lookup = lookup.subspan(header.base_id);
        }
        else if (header.form == Form::Translated)
        {
            unpack(in, header.key_count, header.id_width, scratch);
            local.resize(scratch.size());
            for (size_t i = 0; i < scratch.size(); ++i)
            {
                check(scratch[i] < lookup.size(), "translated ID");
                local[i] = lookup[scratch[i]];
            }
            lookup = local;
        }

        const UInt8 width = header.rowIdWidth();
        auto gather = [&](T * out, const auto * ids, size_t count)
        {
            check(std::ranges::max(std::span(ids, count)) < lookup.size(), "dictionary ID");
            #pragma clang loop unroll_count(4)
            for (size_t i = 0; i < count; ++i)
                out[i] = lookup[ids[i]];
        };

        /// Eight rows always end at a byte boundary for every packed width. Byte-wide IDs
        /// already form an array suitable for direct lookups, even in a nested column.
        constexpr size_t batch_size = 1024;
        for (size_t i = 0; i < rows; i += batch_size)
        {
            const size_t count = std::min(batch_size, rows - i);
            if (width == 8)
                readPacked(in, count, [&](const uint8_t * ids) { gather(first + i, ids, count); });
            else
            {
                unpack(in, count, width, scratch);
                gather(first + i, scratch.data(), count);
            }
        }

        return {first, rows};
    }

    /// Writes one value per row when only the distinction between empty and non-empty matters.
    /// The caller has read any sparse positions and ruled out a dense mix of both kinds of row.
    template <typename T>
    void appendByPresence(PaddedPODArray<T> & data, T absent, T present) const
    {
        size_t start = data.size();
        if (!header.sparse() || absent == present)
            data.resize_fill(start + header.rows, header.empty ? absent : present);
        else
        {
            data.resize_fill(start + header.rows, absent);
            for (auto pos : selected)
                data[start + pos] = present;
        }
    }

    /// For an emptiness check, the header can prove every row is present or absent. For
    /// ["", "abc", ""] the sparse map [0, 1, 0] already answers the comparison. Neither
    /// case needs lengths or IDs. Fixed-width values also have a known non-empty length.
    bool classifyFromLayout(Input & input, ColumnUInt8 & result)
    {
        const auto & predicate = *input.options.size_predicate;
        const auto length = header.nonEmptyLength();
        if (!length && !predicate.testsEmptiness())
            return false;
        if (header.empty && header.empty != header.rows && !header.sparse())
            return false;

        readPositions(input.layout);
        header.skipIds(input.layout);
        appendByPresence(result.getData(), UInt8(predicate.classify(0)), UInt8(predicate.classify(length.value_or(1))));
        lengths.clear();
        seek_payload = true;
        return true;
    }

    /// Cache the result per shared key, even when consecutive granules have different
    /// local IDs. A new dictionary invalidates the lookup in `loadDictionary`.
    void classifyKeys(const StringSizePredicate & predicate)
    {
        if (!classes.empty())
            return;
        classes.resize(lengths.size());
        for (size_t i = 0; i < lengths.size(); ++i)
            classes[i] = predicate.classify(lengths[i]);

        if (empty_key)
            classes[*empty_key] |= empty_key_flag;
    }

    void readHeader(Input & input, size_t remaining_rows)
    {
        const bool first = !header.rows;
        const bool previous_indexed = header.usesDictionary();
        if (!first)
            ++mark;
        header.read(input.layout);
        if (input.compact())
        {
            check(header.rows == remaining_rows, "row count in Compact granule");
            check(!header.reusesDictionary(), "dictionary continuation in Compact granule");
        }
        check(first || previous_indexed || !header.reusesDictionary(), "dictionary continuation");
        if (input.options.rows_in_mark)
            check(header.rows == input.options.rows_in_mark(mark), "row count in mark");
    }

    void skipPayload(Input & input)
    {
        input.finishCharacters();
        header.skipCodes(input.layout);
        seek_payload = true;
        lengths.clear();
        values.reset();
    }

    bool tryReadBounds(Input & input, StringAggregateBounds & bounds)
    {
        const std::string_view minimum = header.empty ? "" : std::string_view(header.low);
        if (!bounds.observe(minimum, !header.empty && header.low_prefix, header.high, header.high_prefix))
            return false;

        /// An empty row fixes the minimum. A truncated prefix is safe only if an earlier granule
        /// already determines that side of the aggregate, or the query does not need it.
        skipPayload(input);
        auto extrema = ColumnString::create();
        std::string_view first = bounds.need_min ? minimum : header.high;
        std::string_view second = bounds.need_max ? header.high : minimum;
        extrema->insertData(first.data(), first.size());
        extrema->insertData(second.data(), second.size());
        values = std::move(extrema);
        mode = ReadMode::Bounds;
        ProfileEvents::increment(ProfileEvents::StringGranulesReadFromBounds);
        return true;
    }

    /// For `min` and `max`, each referenced key need only occur once. A fresh granule uses the
    /// dictionary prefix that it created. A translated granule lists its keys explicitly. For
    /// example, a translation [2, 0] into lengths [4, 100, 9] excludes the unused length 100.
    /// For other shared dictionaries, only a full ID range proves that no key in it is missing.
    bool tryReadLengthExtremes(ReadBuffer & layout, ColumnUInt64 & sizes, size_t available)
    {
        const bool translated = header.form == Form::Translated;
        const size_t keys = header.key_count + (header.form == Form::Fresh && header.sparse());
        if (!translated && header.form != Form::Fresh && keys != (size_t{1} << header.id_width))
            return false;

        auto & data = sizes.getData();
        const size_t start = data.size();
        data.resize(start + header.rows);
        auto * out = data.data() + start;
        if (translated)
        {
            auto & translation = codes->getData();
            unpack(layout, keys, header.id_width, translation);
            check(std::ranges::max(translation) < available, "translated ID");
            for (size_t i = 0; i < keys; ++i)
                out[i] = lengths[translation[i]];
        }
        else
        {
            /// A fresh sparse granule with one non-empty key can use ID 1. Its prefix
            /// starts at ID 0 because it also includes the empty key.
            const size_t first = header.form == Form::Fresh ? 0 : header.base_id;
            check(first + keys <= available, "dictionary range");
            std::copy_n(lengths.data() + first, keys, out);
        }
        header.skipRowIds(layout);

        /// Repeating a known length preserves the row count and both extrema. Sparse granules
        /// also contribute the empty string, even when it is absent from the translation.
        std::fill(out + keys, out + header.rows, header.empty ? 0 : out[0]);
        return true;
    }

    /// A complete `Wide` granule can skip IDs or decode them straight into the result.
    /// In `Compact` parts the IDs precede the dictionary and still need to be validated.
    void readDictionarySizes(Input & input, ColumnUInt64 & sizes, ColumnUInt8 * comparison, size_t available)
    {
        if (input.options.size_aggregation == ReadOptions::SizeAggregation::MinMax
            && tryReadLengthExtremes(input.layout, sizes, available))
            return;

        /// A fixed-width dictionary may also have one empty key. For ["", "Paris", "Tokyo"]
        /// and a sparse map [1, 0, 1], the lengths are [5, 0, 5] regardless of the two IDs.
        if (fixed_key_width && (!header.empty || header.sparse()))
        {
            header.skipIds(input.layout);
            if (comparison)
            {
                const auto & predicate = *input.options.size_predicate;
                appendByPresence(comparison->getData(), UInt8(predicate.classify(0)), UInt8(predicate.classify(fixed_key_width)));
            }
            else
                appendByPresence(sizes.getData(), UInt64{0}, fixed_key_width);
            return;
        }

        /// A sparse dictionary with one non-empty key stores no row IDs. A predicate on
        /// this granule was already answered by `classifyFromLayout`.
        if (header.key_count == 1)
        {
            chassert(!comparison && header.sparse());
            check(header.base_id < available && lengths[header.base_id], "nonempty ID");
            appendByPresence(sizes.getData(), UInt64{0}, lengths[header.base_id]);
            return;
        }

        if (comparison)
        {
            const auto & predicate = *input.options.size_predicate;
            classifyKeys(predicate);
            auto & data = comparison->getData();
            auto results = decodeLookup(input.layout, data, {classes.data(), available});
            if (header.empty || empty_key)
            {
                size_t empty = 0;
                for (auto & result : results)
                {
                    empty += (result & empty_key_flag) != 0;
                    result &= comparison_mask;
                }
                validateEmptyCount(empty);
            }
            if (header.sparse())
                sparseRange(0, header.rows).expand(data, UInt8(predicate.classify(0)));
        }
        else
        {
            auto & data = sizes.getData();
            const auto decoded = decodeLookup(input.layout, data, {lengths.data(), available});
            if (header.empty || empty_key)
                validateEmptyCount(std::ranges::count(decoded, 0));
            if (header.sparse())
                sparseRange(0, header.rows).expand(data, UInt64{0});
        }
    }

    size_t prepareDictionary(Input & input, bool whole, ColumnUInt64 * sizes, ColumnUInt8 * comparison)
    {
        if (header.form == Form::Fresh || lengths.empty())
        {
            values.reset();
            loadDictionary(input);
            auto * const it = std::find(lengths.begin(), lengths.end(), 0);
            empty_key.reset();
            if (it != lengths.end())
            {
                check(std::find(it + 1, lengths.end(), 0) == lengths.end(), "duplicate empty key");
                empty_key = static_cast<UInt32>(it - lengths.begin());
            }
        }
        if (header.constant())
        {
            check(header.base_id < lengths.size(), "constant ID");
            check((lengths[header.base_id] ? 0 : header.rows) == header.empty, "constant empty count");
            return 0;
        }

        const size_t local_count = header.key_count + header.sparse();
        check(local_count <= lengths.size(), "local count");
        if (header.sparse())
            check(empty_key == header.empty_id, "empty key");
        const size_t available = header.form == Form::Fresh ? local_count : lengths.size();

        if (!input.compact() && whole && !needs_values)
        {
            readDictionarySizes(input, *sizes, comparison, available);
            return header.rows;
        }

        if (!input.compact())
            readCodes(input, whole);
        validateCodes(available);
        if (header.sparse())
            sparseRange(0, header.rows).expand(codes->getData(), header.empty_id);
        return 0;
    }

    /// Returns the number of rows already written to the output. Some length queries consume
    /// a whole granule here. Otherwise the caller reads ranges using the selected mode.
    [[nodiscard]] size_t beginGranule(Input & input, size_t remaining_rows, ColumnUInt64 * sizes, ColumnUInt8 * comparison)
    {
        readHeader(input, remaining_rows);
        if (rejected(input.options))
        {
            skipPayload(input);
            mode = ReadMode::Skip;
            return 0;
        }

        const bool whole = remaining_rows >= header.rows;
        if (whole && !needs_sizes && input.options.aggregate_bounds && tryReadBounds(input, *input.options.aggregate_bounds))
            return 0;
        if (whole && !needs_values && input.options.size_aggregation == ReadOptions::SizeAggregation::TotalBytes)
        {
            /// The sum and row count determine both `sum` and `avg`. Preserve the row count
            /// and contribute the entire granule's bytes exactly once.
            skipPayload(input);
            auto & data = sizes->getData();
            const size_t start = data.size();
            data.resize_fill(start + header.rows, 0);
            data[start] = header.total_bytes;
            return header.rows;
        }

        if (header.usesDictionary() || header.form == Form::Constant || header.sparse())
            input.finishCharacters();
        if (comparison)
        {
            ProfileEvents::increment(ProfileEvents::StringGranulesReadForSizePredicate);
            if (whole && classifyFromLayout(input, *comparison))
                return header.rows;
        }
        readPositions(input.layout);

        /// A `Compact` dictionary follows the packed IDs in the same file. Decode them now,
        /// then validate them once the dictionary lengths are known.
        if (input.compact() && header.usesDictionary())
            readCodes(input, whole);

        /// The next mark may point to the same group or to the first payload after it.
        input.openPayload(needs_values);
        if (seek_payload)
        {
            input.seekPayload(mark);
            seek_payload = false;
        }

        if (header.usesDictionary())
        {
            mode = ReadMode::Indexed;
            return prepareDictionary(input, whole, sizes, comparison);
        }
        values.reset();
        lengths.clear();
        if (header.form == Form::Constant)
        {
            mode = ReadMode::Indexed;
            loadConstant(input);
        }
        else
        {
            mode = ReadMode::Direct;
            remaining_bytes = header.total_bytes;
            if (comparison && whole && header.sparse())
            {
                /// Classify the stored lengths first so only a byte per row needs expansion.
                const auto & predicate = *input.options.size_predicate;
                readDirect(input, header.encoded(), nullptr, sizes, true);
                consumeLengthsForComparison(*comparison, predicate, *sizes);
                sparseRange(0, header.rows).expand(comparison->getData(), UInt8(predicate.classify(0)));
                return header.rows;
            }
        }
        return 0;
    }

    static void consumeLengthsForComparison(ColumnUInt8 & result, const StringSizePredicate & predicate, ColumnUInt64 & scratch)
    {
        auto & data = result.getData();
        const size_t start = data.size();
        data.resize(start + scratch.size());
        for (size_t i = 0; i < scratch.size(); ++i)
            data[start + i] = predicate.classify(scratch.getData()[i]);
        scratch.getData().clear();
    }

    void appendComparison(ColumnUInt8 & result, const StringSizePredicate & predicate, size_t count)
    {
        classifyKeys(predicate);
        auto & data = result.getData();
        const size_t start = data.size();
        data.resize(start + count);
        const auto & ids = codes->getData();
        for (size_t i = 0; i < count; ++i)
            data[start + i] = classes[ids[offset + i]] & comparison_mask;
    }

    void appendValues(ColumnString & strings, size_t count) const
    {
        const auto & dictionary = assert_cast<const ColumnString &>(*values);
        if (mode == ReadMode::Bounds)
        {
            strings.insertFrom(dictionary, 0);
            strings.insertManyFrom(dictionary, 1, count - 1);
        }
        else if (header.constant())
            strings.insertManyFrom(dictionary, header.base_id, count);
        else
        {
            const auto & ids = codes->getData();

            /// Only a whole-granule read can hold just one repeated period (see `readCodes`).
            chassert(ids.size() == header.rows || (offset == 0 && count == header.rows));
            std::span<const UInt32> range(ids.data() + offset, std::min(count, ids.size()));

            /// A partial read needs the full ID buffer for later blocks. The current range can
            /// still repeat a shorter pattern, for example [2, 0, 1, 2, 0, 1, 2] starting mid-map.
            const size_t keys = header.usesDictionary() ? header.key_count : 0;
            if (range.size() == count && keys && count >= 2 * keys
                && std::equal(range.begin() + keys, range.end(), range.begin()))
                range = range.first(keys);
            appendIndexedStrings(strings, dictionary, range, count);
        }
    }

    /// Sizes both buffers once per range. A filter can replace rejected keys with empty strings,
    /// so the decoded dictionary determines the actual number of bytes to append.
    static void appendIndexedStrings(
        ColumnString & strings, const ColumnString & dictionary, std::span<const UInt32> ids, size_t count)
    {
        const size_t period = ids.size();
        auto & chars = strings.getChars();
        auto & offsets = strings.getOffsets();
        const size_t start = offsets.size();
        offsets.reserve(start + count);
        auto * dest = offsets.data() + start;
        const size_t base = chars.size();
        UInt64 end = base;
        for (size_t i = 0; i < period; ++i)
        {
            end += dictionary.getDataAt(ids[i]).size();
            dest[i] = end;
        }

        /// Doubling the initialized prefix also handles a partial last period, such as [A, B, A, B, A].
        for (size_t filled = period; filled < count; filled *= 2)
        {
            const size_t bytes = dest[filled - 1] - base;
            const size_t rows = std::min(filled, count - filled);
            for (size_t i = 0; i < rows; ++i)
                dest[filled + i] = dest[i] + bytes;
        }

        /// The expanded bytes of one granule fit in `UInt64`. Adding the preceding rows
        /// can still wrap the last offset, so check both bounds before publishing the rows.
        const size_t total = dest[count - 1];
        check(total >= base && total <= MAX_TOTAL_STRING_SIZE, "dictionary offsets");
        chars.resize(total);
        offsets.resize_assume_reserved(start + count);
        size_t pos = base;
        for (size_t i = 0; i < period; ++i)
        {
            const auto value = dictionary.getDataAt(ids[i]);
            memcpySmallAllowReadWriteOverflow15(chars.data() + pos, value.data(), value.size());
            pos += value.size();
        }
        for (size_t filled = end - base; filled && filled < chars.size() - base; filled *= 2)
            memcpy(chars.data() + base + filled, chars.data() + base, std::min(filled, chars.size() - base - filled));
    }

    void appendLengths(ColumnUInt64 & sizes, size_t count) const
    {
        auto & data = sizes.getData();
        const size_t start = data.size();
        data.resize(start + count);
        auto * out = data.data() + start;
        if (header.constant())
            std::fill_n(out, count, lengths[header.base_id]);
        else
        {
            const auto & ids = codes->getData();
            for (size_t i = 0; i < count; ++i)
                out[i] = lengths[ids[offset + i]];
        }
    }

    /// Accumulates plain lengths as they are widened so each offset is written once.
    /// The caller limits the batch so the sum of valid lengths fits in 64 bits.
    void readPlainOffsets(Input & input, ColumnString & strings, size_t count)
    {
        auto & offsets = strings.getOffsets();
        const size_t first = offsets.size();
        const UInt64 base = offsets.back();
        offsets.resize(first + count);
        UInt64 end = base;
        readLengths(*input.lengths, header.length_width, {offsets.data() + first, count}, [&](auto length)
        {
            if constexpr (sizeof(length) == sizeof(UInt64))
                check(length <= SerializationString::MAX_STRING_SIZE, "length");
            end += length;
            return end;
        });
        check(end <= MAX_TOTAL_STRING_SIZE, "plain offsets");
        consumePlainBytes(end - base, offset + count == header.rows);
        input.deferCharacters(strings, first);
    }

    void consumePlainBytes(unsigned __int128 bytes, bool final_range)
    {
        check(bytes <= remaining_bytes, "plain length");
        remaining_bytes -= static_cast<size_t>(bytes);
        if (final_range)
            check(!remaining_bytes, "plain byte count");
    }

    /// A complete sparse granule can supply the values of a `ColumnReplicated` directly.
    /// In that case only the non-empty rows consume offsets, exactly as in a dense payload.
    void readDirect(Input & input, size_t count, ColumnString * strings, ColumnUInt64 * sizes, bool nonempty_only = false)
    {
        constexpr size_t max_plain_rows
            = (std::numeric_limits<UInt64>::max() - MAX_TOTAL_STRING_SIZE) / SerializationString::MAX_STRING_SIZE;
        if (header.form == Form::Plain && !header.sparse() && !sizes && !input.compact() && count <= max_plain_rows)
        {
            readPlainOffsets(input, *strings, count);
            return;
        }
        const bool dense = !header.sparse() || nonempty_only;
        if (header.form == Form::Fixed && dense && !sizes)
        {
            /// The offsets of fixed-width strings are an arithmetic progression. Once the
            /// last offset is checked, every intermediate multiply and addition fits as well.
            auto & offsets = strings->getOffsets();
            const size_t start = offsets.size();
            const UInt64 base = offsets.back();
            check(count <= (MAX_TOTAL_STRING_SIZE - base) / header.fixed_length, "fixed offsets");
            offsets.resize(start + count);
            for (size_t i = 0; i < count; ++i)
                offsets[start + i] = base + (i + 1) * header.fixed_length;
            if (!input.compact() && !nonempty_only)
                input.deferCharacters(*strings, start);
            else
                readStringBytes(*strings, *input.data, start, input.settings.string_value_filter.get());
            return;
        }

        input.finishCharacters();

        /// Length-only queries widen a dense payload directly into the result.
        auto & data = sizes ? sizes->getData() : lengths;
        if (!sizes)
            data.clear();
        size_t start = data.size();

        /// The length stream contains only non-empty rows for both sparse layouts.
        std::optional<SparseRange> range;
        if (!dense)
            range = sparseRange(offset, count);
        const size_t stored = range ? range->selected.size() : count;
        if (header.form == Form::Plain)
        {
            data.resize(start + stored);
            readLengths(*input.lengths, header.length_width, {data.data() + start, stored});
            if (header.sparse())
                check(std::find(data.begin() + start, data.end(), 0) == data.end(), "sparse length");
        }
        else
            data.resize_fill(start + stored, header.fixed_length);
        if (range)
            range->expand(data, UInt64{0});

        const std::span batch(data.data() + start, count);
        static_assert(SerializationString::MAX_STRING_SIZE >= std::numeric_limits<UInt32>::max());
        if (header.form == Form::Plain && header.length_width == sizeof(UInt64))
            check(std::ranges::max(batch) <= SerializationString::MAX_STRING_SIZE, "length");
        if (strings)
            appendStringSizesToColumnStringOffsets(*strings, batch);

        if (header.form == Form::Plain)
        {
            /// Length-only reads have no offsets to subtract. Each length is at most 16 GiB, so
            /// even a billion rows fit in a 64-bit sum. Larger batches need a wider accumulator.
            unsigned __int128 bytes = 0;
            if (strings)
                bytes = strings->getOffsets().back() - strings->getChars().size();
            else if (count <= std::numeric_limits<UInt64>::max() / SerializationString::MAX_STRING_SIZE)
                bytes = std::accumulate(batch.begin(), batch.end(), UInt64{0});
            else
                bytes = std::accumulate(batch.begin(), batch.end(), static_cast<unsigned __int128>(0));
            consumePlainBytes(bytes, nonempty_only || offset + count == header.rows);
        }
        if (strings)
            readStringBytes(*strings, *input.data, strings->size() - count, input.settings.string_value_filter.get());
    }

    /// The payload for ["", "A", "", "BC"] already contains ["A", "BC"]. Reserve ID 0
    /// for the empty string and number the other rows as they occur, giving [0, 1, 0, 2].
    void readSparseValues(Input & input, ColumnString & dictionary)
    {
        dictionary.insertDefault();
        readDirect(input, header.encoded(), &dictionary, nullptr, true);

        auto & ids = codes->getData();
        ids.clear();
        ids.resize_fill(header.rows, 0);
        for (size_t i = 0; i < selected.size(); ++i)
            ids[selected[i]] = static_cast<UInt32>(i + 1);
    }

};

/// Consecutive blocks from the same group can keep the very same immutable values. If a block
/// straddles two groups, copy each set of keys once and shift the second group's IDs by the size of
/// the first. For example, IDs [1, 0] and [0, 0] into two pairs of keys become [1, 0, 2, 2].
class IndexedResult
{
public:
    explicit IndexedResult(ColumnPtr * result_, bool for_merge_) : result(result_), for_merge(for_merge_) {}

    [[nodiscard]] bool keepSparse(const Header & header, size_t count) const
    {
        if (!result || !header.sparse() || count != header.rows)
            return false;

        /// One empty key replaces all empty-row offsets. The characters cost the same either way.
        return (header.empty - 1) * sizeof(UInt64) > count * indexWidth(header.encoded() + 1);
    }

    void appendSparse(ReadState & reader, Input & input, size_t direct_rows)
    {
        /// Sparse values are private to this block. Read them straight into the combined
        /// column so a sequence of sparse granules never copies their character buffers.
        finishConstantPrefix();
        if (last)
        {
            flushDictionary();
            indexes.reset();
            last.reset();
        }
        startCombination();
        size_t base = combined->size();
        reader.readSparseValues(input, *combined);
        size_t count = reader.header.rows;
        recordRows(direct_rows, count, reader.header.total_bytes);
        combined_indexes->insertIndexesRangeWithShift(*reader.codes, 0, count, base, combined->size() - 1);
    }

    bool append(const ReadState & reader, size_t count, size_t direct_rows, bool final_range)
    {
        if (!result)
            return false;

        /// Partial reads count only known bytes, so the estimate favors a flat block on close calls.
        size_t chars = count == reader.header.rows ? reader.header.total_bytes : 0;
        if (count != reader.header.rows && reader.header.constant())
            chars = count * reader.values->getDataAt(reader.header.base_id).size();

        /// After a long plain prefix, expand an unprofitable dictionary straight into it.
        /// A later dictionary can still justify indexing the block on its own.
        if (direct_rows && !indexed_rows && (final_range || direct_rows >= 2 * count)
            && !savesSpace(*reader.values, direct_rows, count, chars))
            return false;

        if (!direct_rows && !for_merge && reader.mode != ReadMode::Bounds && reader.header.constant()
            && extendConstantPrefix(reader.values, reader.header.base_id))
        {
            recordRows(0, count, chars);
            return true;
        }
        finishConstantPrefix();
        recordRows(direct_rows, count, chars);
        if (last != reader.values)
        {
            if (last)
                flushDictionary();
            indexes.emplace();
            last = reader.values;
            referenced_upper_bound = 0;
        }

        /// A partial read of a shared dictionary can have thousands of rows but very few
        /// keys. Sum the per-granule cardinalities as a cheap upper bound before scanning IDs.
        size_t keys = reader.header.usesDictionary() ? reader.header.key_count + reader.header.sparse() : last->size();
        referenced_upper_bound += std::min(count, keys);

        if (reader.mode == ReadMode::Bounds)
        {
            indexes->insertIndex(0);
            indexes->insertManyIndexes(1, count - 1);
        }
        else if (reader.header.constant())
            indexes->insertManyIndexes(reader.header.base_id, count);
        else
            indexes->insertIndexesRangeWithShift(*reader.codes, reader.offset, count, 0, last->size() - 1);
        return true;
    }

    void finish(ColumnString * strings, Input & input)
    {
        if (constant_id && !combined && strings->empty())
        {
            auto value = last->size() == 1 ? last : last->cut(*constant_id, 1);
            *result = ColumnConst::create(std::move(value), indexed_rows);
            return;
        }
        finishConstantPrefix();
        finishCombination();
        if (indexes && !strings->empty() && !savesSpace(*last, strings->size(), indexed_rows, expanded_chars))
        {
            expandInto(*strings, input);
            return;
        }
        input.finishCharacters();
        if (!indexes)
            return;
        if (!strings->empty())
            combineWith(*strings);
        *result = ColumnReplicated::create(last, std::move(*indexes));
    }

private:
    ColumnPtr * result;
    const bool for_merge;
    ColumnPtr last;
    std::optional<UInt32> constant_id;
    ColumnString::MutablePtr combined;
    std::optional<ColumnIndex> indexes;
    std::optional<ColumnIndex> combined_indexes;
    size_t referenced_upper_bound = 0;

    /// For [Paris, Paris] followed by [Paris] only the row count changes. If London follows,
    /// store three Paris IDs and keep London pending. A block that ends before the change can
    /// return a `ColumnConst` without allocating any IDs.
    bool extendConstantPrefix(const ColumnPtr & values, UInt32 id)
    {
        if (!indexed_rows)
        {
            last = values;
            constant_id = id;
            return true;
        }
        if (!constant_id)
            return false;
        if (last != values)
            return last->getDataAt(*constant_id) == values->getDataAt(id);
        if (*constant_id == id)
            return true;

        /// Two cities out of 256 need only two values in this block. Copy one value per run
        /// while that halves the dictionary, keeps IDs one byte wide and copies at most 64 KiB.
        const size_t runs_after_append = (combined ? combined->size() : 0) + 2;
        if (2 * runs_after_append > last->size() || runs_after_append > 256)
            return false;
        const size_t bytes = (combined ? combined->byteSize() : 0) + last->byteSizeAt(*constant_id) + last->byteSizeAt(id);
        if (bytes > 65536)
            return false;

        startCombination();
        appendConstantRun();
        constant_id = id;
        return true;
    }

    void appendConstantRun()
    {
        combined->insertFrom(*last, *constant_id);
        combined_indexes->insertManyIndexes(combined->size() - 1, indexed_rows - combined_indexes->size());
    }

    void finishConstantPrefix()
    {
        if (!constant_id)
            return;
        if (combined)
        {
            appendConstantRun();
            last.reset();
        }
        else
        {
            indexes.emplace();
            indexes->insertManyIndexes(*constant_id, indexed_rows);
            referenced_upper_bound = 1;
        }
        constant_id.reset();
    }

    /// Direct rows accumulate in the caller's string column. Record a boundary only when
    /// switching back to indexed rows, so homogeneous blocks allocate no run list.
    struct Boundary
    {
        size_t indexed;
        size_t direct;
    };
    VectorWithMemoryTracking<Boundary> runs;
    size_t indexed_rows = 0;
    size_t expanded_chars = 0;

    static size_t indexWidth(size_t values)
    {
        return std::bit_ceil((std::bit_width(values - 1) + 7U) / 8);
    }

    /// Direct rows cost the same either way. Keeping the dictionary adds one ID per row,
    /// including all direct rows. Expanding it adds an offset and characters per indexed row.
    static bool savesSpace(const IColumn & values, size_t direct, size_t indexed, size_t chars)
    {
        size_t id_bytes = (direct + indexed) * indexWidth(direct + values.size());
        return values.byteSize() + id_bytes < chars + indexed * sizeof(UInt64);
    }

    void recordRows(size_t direct, size_t count, size_t chars)
    {
        if (direct && (runs.empty() || runs.back().direct != direct))
            runs.push_back({indexed_rows, direct});
        indexed_rows += count;
        expanded_chars += chars;
    }

    void interleave(size_t direct_rows, auto add_indexed, auto add_direct) const
    {
        Boundary previous{};
        auto append_until = [&](Boundary end)
        {
            if (end.indexed > previous.indexed)
                add_indexed(previous.indexed, end.indexed - previous.indexed);
            if (end.direct > previous.direct)
                add_direct(previous.direct, end.direct - previous.direct);
            previous = end;
        };
        for (auto end : runs)
            append_until(end);
        append_until({indexed_rows, direct_rows});
    }

    void expandInto(ColumnString & strings, Input & input) const
    {
        auto expanded = last->index(*indexes->getIndexes(), 0);
        if (runs.empty() && input.tryFinishCharactersWithPrefix(assert_cast<const ColumnString &>(*expanded)))
            return;

        input.finishCharacters();
        if (runs.size() == 1 && !runs.front().indexed && runs.front().direct == strings.size())
        {
            strings.insertRangeFrom(*expanded, 0, indexed_rows);
            return;
        }

        auto flat = ColumnString::create();
        flat->getChars().reserve_exact(strings.getChars().size() + assert_cast<const ColumnString &>(*expanded).getChars().size());
        flat->getOffsets().reserve_exact(strings.size() + indexed_rows);
        interleave(strings.size(),
            [&](size_t start, size_t count) { flat->insertRangeFrom(*expanded, start, count); },
            [&](size_t start, size_t count) { flat->insertRangeFrom(strings, start, count); });
        flat->getChars().swap(strings.getChars());
        flat->getOffsets().swap(strings.getOffsets());
    }

    /// For direct rows ["P", "Q"] between IDs [0, 1] and [1, 0] into ["A", "B"], keep
    /// ["P", "Q", "A", "B"] as the values and emit [2, 3, 0, 1, 3, 2] in row order.
    void combineWith(ColumnString & strings)
    {
        size_t base = strings.size();
        auto values = ColumnString::create();
        values->getChars().swap(strings.getChars());
        values->getOffsets().swap(strings.getOffsets());
        values->insertRangeFrom(*last, 0, last->size());
        ColumnIndex ids;
        interleave(base,
            [&](size_t start, size_t count)
            {
                ids.insertIndexesRangeWithShift(*indexes->getIndexes(), start, count, base, values->size() - 1);
            },
            [&](size_t start, size_t count) { ids.insertIndexesRange(start, count); });
        indexes.emplace(std::move(ids));
        last = std::move(values);
    }

    void startCombination()
    {
        if (!combined)
        {
            combined = ColumnString::create();
            combined_indexes.emplace();
        }
    }

    /// Wait for the whole run of equal dictionaries before deciding what to copy. A read wholly
    /// inside one dictionary never comes here. At a boundary, 20 rows from 10,000 keys should
    /// carry just those 20 references into the combined block, even if each key is a long URL.
    void flushDictionary()
    {
        startCombination();
        size_t rows = indexes->getIndexes()->size();
        if (shouldCompactDictionary(*last, rows, referenced_upper_bound))
            last = indexes->removeUnusedRowsInIndexedData(last);

        size_t base = combined->size();
        combined->insertRangeFrom(*last, 0, last->size());
        combined_indexes->insertIndexesRangeWithShift(*indexes->getIndexes(), 0, rows, base, combined->size() - 1);
    }

    void finishCombination()
    {
        if (!combined)
            return;
        if (last)
            flushDictionary();
        last = std::move(combined);
        indexes.emplace(std::move(*combined_indexes));
    }
};
}

LengthTotals readLengthTotals(ReadBuffer & layout, size_t expected_rows)
{
    Header header;
    header.read(layout);
    check(header.rows == expected_rows, "row count in mark");
    return {header.total_bytes, header.rows - header.empty};
}

void readPrefix(
    ReadSettings & settings, StatePtr & state, ISerialization::SubstreamsDeserializeStatesCache * cache, bool sizes_only)
{
    settings.path.push_back(Substream::StringLayout);
    state = ISerialization::getFromSubstreamsDeserializeStatesCache(cache, settings.path);
    if (!state)
    {
        state = std::make_shared<ReadState>();
        ISerialization::addToSubstreamsDeserializeStatesCache(cache, settings.path, state);
    }
    auto & reader = assert_cast<ReadState &>(*state);
    reader.needs_values |= !sizes_only;
    reader.needs_sizes |= sizes_only;
    settings.path.pop_back();
}

void read(
    IColumn & column, size_t limit, ReadSettings & settings, StatePtr & state,
    ISerialization::SubstreamsCache * cache, bool sizes_only)
{
    auto & reader = assert_cast<ReadState &>(*state);

    /// Both subcolumns consume the same layout. Decode the sibling at the same time if requested.
    const bool both = reader.needs_values && reader.needs_sizes;

    /// Reading `t` and `t.x` requests the same nested string twice. Only the first request
    /// can advance its streams. Keep its rows in the same cache as the other tuple elements.
    const bool cache_nested = cache && !settings.path.empty();
    if (both || cache_nested)
    {
        settings.path.push_back(sizes_only ? Substream::StringSizes : Substream::Regular);
        bool cached = ISerialization::insertDataFromSubstreamsCacheIfAny(cache, settings, column);
        settings.path.pop_back();
        if (cached)
            return;
    }
    auto * layout = stream(settings, Substream::StringLayout);
    if (!layout)
        return;
    const ReadOptions defaults;
    const auto & options = settings.string_granules && settings.path.empty() ? *settings.string_granules : defaults;
    Input input{settings, *layout, options};
    if (!settings.continuous_reading)
    {
        reader.reset(options.first_mark);

        /// A seek may start with a block of empty arrays. Position the payload streams now
        /// because the next block resumes from their current cursors without seeking.
        if (!limit)
            input.openPayload(reader.needs_values);
    }

    auto sibling_sizes = both && !sizes_only ? ColumnUInt64::create() : nullptr;
    auto sibling_values = both && sizes_only ? ColumnString::create() : nullptr;
    auto * strings = sizes_only ? sibling_values.get() : &assert_cast<ColumnString &>(column);
    auto * sizes = sizes_only ? &assert_cast<ColumnUInt64 &>(column) : sibling_sizes.get();
    IndexedResult indexed(sizes ? nullptr : options.encoded_result, options.for_merge);
    const auto * predicate = sizes_only && !both ? options.size_predicate : nullptr;
    auto comparison = predicate ? ColumnUInt8::create() : nullptr;

    size_t read_rows = 0;
    while (read_rows < limit)
    {
        if (reader.offset == reader.header.rows)
        {
            if (layout->eof())
                break;
            reader.offset = reader.beginGranule(input, limit - read_rows, sizes, comparison.get());
            if (reader.offset)
            {
                read_rows += reader.offset;
                continue;
            }
        }
        size_t count = std::min(limit - read_rows, reader.header.rows - reader.offset);
        if (reader.mode == ReadMode::Skip)
        {
            auto & filter = *options.needed_rows;
            filter.resize_fill(read_rows, 1);
            filter.resize_fill(read_rows + count, 0);
            if (strings)
                strings->insertManyDefaults(count);
            if (sizes)
                sizes->insertManyDefaults(count);
        }
        else if (reader.mode == ReadMode::Indexed || reader.mode == ReadMode::Bounds)
        {
            if (comparison && reader.header.usesDictionary() && !reader.header.constant())
                reader.appendComparison(*comparison, *predicate, count);
            else if (sizes)
                reader.appendLengths(*sizes, count);
            if (strings && !indexed.append(reader, count, strings->size(), count == limit - read_rows))
                reader.appendValues(*strings, count);
        }
        else
        {
            input.openPayload(reader.needs_values);
            if (!options.for_merge && indexed.keepSparse(reader.header, count))
                indexed.appendSparse(reader, input, strings->size());
            else
            {
                /// Several granules may append offsets to one block. Bound the reservation
                /// because a flattened array can request far more rows than a normal block.
                if (strings && strings->empty() && count < limit && limit <= (1 << 20))
                    strings->getOffsets().reserve_exact(limit);
                reader.readDirect(input, count, strings, sizes);
            }
            if (options.for_merge && strings && !sizes && count == reader.header.rows
                && count == limit && count == strings->size() && !settings.string_value_filter)
            {
                /// Reading the deferred bytes takes mutable access, which invalidates the encoding.
                input.finishCharacters();
                reader.keepDirectEncoding(*strings);
            }
        }

        /// Plain lengths and split granules pass through the usual validated decoder.
        /// Reuse one granule of scratch rather than retaining the lengths of the whole block.
        if (comparison && !sizes->empty())
            ReadState::consumeLengthsForComparison(*comparison, *predicate, *sizes);

        reader.offset += count;
        read_rows += count;
    }

    indexed.finish(strings, input);
    if (comparison)
    {
        /// The plan proved that only this comparison observes the lengths. For `s.size > 5`
        /// and sizes [4, 9, 7], return representatives [0, 6] with indexes [0, 1, 1].
        /// The ordinary comparison runs on two values and preserves the original row order.
        auto representatives = ColumnUInt64::create();
        representatives->getData().push_back(predicate->representative(false));
        representatives->getData().push_back(predicate->representative(true));
        *options.encoded_result = ColumnReplicated::create(
            MutableColumnPtr(std::move(representatives)), MutableColumnPtr(std::move(comparison)));
    }
    if (cache_nested)
    {
        settings.path.push_back(sizes_only ? Substream::StringSizes : Substream::Regular);
        ISerialization::addColumnWithNumReadRowsToSubstreamsCache(cache, settings.path, column.getPtr(), read_rows);
        settings.path.pop_back();
    }
    if (both)
    {
        settings.path.push_back(sizes_only ? Substream::Regular : Substream::StringSizes);
        ColumnPtr sibling = sizes_only ? ColumnPtr(std::move(sibling_values)) : ColumnPtr(std::move(sibling_sizes));
        ISerialization::addColumnWithNumReadRowsToSubstreamsCache(cache, settings.path, std::move(sibling), read_rows);
        settings.path.pop_back();
    }
}

}
}
