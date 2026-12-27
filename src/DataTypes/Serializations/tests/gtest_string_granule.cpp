#include <Columns/ColumnString.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Compression/PFor/bitpack.h>
#include <DataTypes/Serializations/SerializationStringGranule.h>
#include <DataTypes/Serializations/StringGranule.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/WriteBufferFromString.h>

#include <fmt/format.h>
#include <gtest/gtest.h>
#include <algorithm>
#include <array>

namespace DB::StringGranules
{
namespace
{

using Views = VectorWithMemoryTracking<std::string_view>;

class StringGranule : public testing::Test
{
protected:
    Dictionary dictionary;
    Granule granule;
    Granule column;
    Granule indexed;
    PaddedPODArray<UInt32> selected;
    size_t payload = 0;

    const DictionaryIds & dictionaryIds() const { return std::get<DictionaryIds>(granule.best().layout.values); }

    /// Lengths are written only when a group closes. After each append, check what closing the
    /// group now would cost against the sum charged to the granules that built it.
    void commit(DictionaryUsage usage)
    {
        const auto & choice = granule.best();
        ASSERT_EQ(dictionaryIds().usage, usage);
        if (usage == DictionaryUsage::Start)
            payload = 0;
        payload += choice.payload_bytes;
        dictionary.commit(granule, usage);
        WriteBufferFromOwnString lengths;
        WriteBufferFromOwnString strings;
        writeDictionary(lengths, strings, dictionary);
        ASSERT_EQ(lengths.count() + strings.count(), payload);

        /// A seek can start at any mark in a `Wide` part. Decode just this granule with the
        /// group's dictionary, without replaying the granules that assigned the shared IDs.
        WriteBufferFromOwnString layout;
        writeLayout(layout, granule, choice.layout, selected);
        ReadBufferFromMemory layout_in(layout.str());
        ReadBufferFromMemory lengths_in(lengths.str());
        ReadBufferFromMemory strings_in(strings.str());
        ISerialization::DeserializeBinaryBulkSettings settings;
        settings.data_part_type = MergeTreeDataPartType::Wide;
        settings.getter = [&](const auto & path) -> ReadBuffer *
        {
            if (path.back().type == ISerialization::Substream::StringLayout)
                return &layout_in;
            if (path.back().type == ISerialization::Substream::StringSizes)
                return &lengths_in;
            return &strings_in;
        };
        ISerialization::DeserializeBinaryBulkStatePtr state;
        auto decoded = ColumnString::create();
        readPrefix(settings, state, nullptr, false);
        read(*decoded, granule.ids.size(), settings, state, nullptr, false);
        ASSERT_EQ(decoded->size(), granule.ids.size());
        for (size_t i = 0; i < decoded->size(); ++i)
            ASSERT_EQ(decoded->getDataAt(i), granule.keys[granule.ids[i]].value) << i;
        ASSERT_TRUE(layout_in.eof() && lengths_in.eof() && strings_in.eof());
    }

    /// Compares the writer's three input representations with a full scan of the logical strings.
    /// A merge can join two parts whose dictionaries give different IDs to the same string.
    void check(Rows rows, Stop stop = Stop::Complete)
    {
        String chars = "before the slice";
        VectorWithMemoryTracking<UInt64> offsets{chars.size()};
        Views values;
        VectorWithMemoryTracking<UInt32> positions;
        UnorderedMapWithMemoryTracking<std::string_view, UInt32> ids;
        std::string_view minimum;
        std::string_view maximum;
        size_t empty = 0;
        size_t bytes = 0;
        size_t longest = 0;
        for (size_t i = 0; i < rows.size(); ++i)
        {
            auto value = rows[i];
            chars.append(value);
            offsets.push_back(chars.size());
            if (i == rows.size() / 2)
                ids.clear();
            auto [it, inserted] = ids.emplace(value, static_cast<UInt32>(values.size()));
            if (inserted)
                values.push_back(value);
            positions.push_back(it->second);

            if (value.empty())
                ++empty;
            else
            {
                bytes += value.size();
                longest = std::max(longest, value.size());
                minimum = minimum.empty() ? value : std::min(minimum, value);
                maximum = std::max(maximum, value);
            }
        }
        bool equal_width = std::ranges::all_of(rows, [&](auto value) { return value.empty() || value.size() == minimum.size(); });
        granule.analyze(rows, dictionary, {});
        column.analyze(ColumnSlice{chars.data(), offsets}, dictionary, {});
        indexed.analyze(IndexedSlice{values, positions}, dictionary, {});

        selectNonEmpty(rows, selected);
        String expected_layout;
        for (const Granule * actual : {&granule, &column, &indexed})
        {
            const auto & stats = actual->stats;
            ASSERT_EQ(actual->stop, stop);
            ASSERT_EQ(stats.rows, rows.size());
            ASSERT_EQ(stats.empty, empty);
            ASSERT_EQ(stats.bytes, bytes);
            ASSERT_EQ(stats.longest, longest);
            ASSERT_EQ(stats.equal_width, equal_width);
            ASSERT_EQ(stats.constant, minimum == maximum);
            if (stop == Stop::Complete)
            {
                ASSERT_EQ(actual->ids.size(), rows.size());
                for (size_t i = 0; i < rows.size(); ++i)
                {
                    ASSERT_LT(actual->ids[i], actual->keys.size());
                    ASSERT_EQ(actual->keys[actual->ids[i]].value, rows[i]);
                }
            }

            WriteBufferFromOwnString layout;
            for (const auto & choice : actual->choices)
            {
                size_t before = layout.count();
                writeLayout(layout, *actual, choice.layout, selected);
                ASSERT_EQ(layout.count() - before, choice.layout_bytes);
            }
            if (actual == &granule)
                expected_layout = layout.str();
            else
                ASSERT_EQ(layout.str(), expected_layout);
            ASSERT_EQ(actual->best().cost(), granule.best().cost());
        }

        /// A query answered from the header must reach the next record even when the selection,
        /// translation table and row IDs each end partway through a byte. Writing the decoded
        /// layout must reproduce all three sections, including their individual bit widths.
        ReadBufferFromMemory input(expected_layout);
        WriteBufferFromOwnString round_trip;
        Header header;
        for (const auto & choice : granule.choices)
        {
            const size_t before = input.count();
            header.read(input);
            ASSERT_EQ(header.rows, rows.size());
            ASSERT_EQ(header.empty, empty);
            ASSERT_EQ(header.total_bytes, bytes);
            ASSERT_EQ(header.low, minimum.substr(0, Statistics::prefix));
            ASSERT_EQ(header.high, maximum.substr(0, Statistics::prefix));
            ASSERT_EQ(header.low_prefix, minimum.size() > Statistics::prefix);
            ASSERT_EQ(header.high_prefix, maximum.size() > Statistics::prefix);

            writeLayout(round_trip, granule, header.layout, selected);
            header.skipCodes(input);
            ASSERT_EQ(input.count() - before, choice.layout_bytes);
        }
        ASSERT_TRUE(input.eof());
        ASSERT_EQ(round_trip.str(), expected_layout);
    }
};

TEST(StringGranuleReader, CompactDictionary)
{
    auto decode = [](std::span<const UInt8> bytes)
    {
        ReadBufferFromMemory input(bytes.data(), bytes.size());
        ISerialization::DeserializeBinaryBulkSettings settings;
        settings.data_part_type = MergeTreeDataPartType::Compact;
        settings.getter = [&](const auto &) -> ReadBuffer * { return &input; };
        ISerialization::DeserializeBinaryBulkStatePtr state;
        auto column = ColumnString::create();
        readPrefix(settings, state, nullptr, false);
        read(*column, 4, settings, state, nullptr, false);
        return column;
    };

    /// A `Compact` granule stores the layout, lengths and characters in one stream. The four
    /// two-bit IDs [2, 0, 2, 1] occupy one byte (0x62), followed by three one-byte keys.
    std::array<UInt8, 19> bytes{
        0x83, 4, 0, 1, 'a', 1, 'c', 3, 4, 2, 0x62,
        3, 0, 0, 0x80, 1,
        'a', 'b', 'c'};
    auto values = decode(bytes);
    ASSERT_EQ(values->size(), 4);
    EXPECT_EQ(values->getDataAt(0), "c");
    EXPECT_EQ(values->getDataAt(3), "b");

    for (size_t length = 1; length < bytes.size(); ++length)
        EXPECT_THROW(decode(std::span(bytes).first(length)), Exception);

    /// The same IDs can continue a dictionary in a `Wide` part. Every `Compact` mark starts fresh.
    bytes[0] = 0x84;
    EXPECT_THROW(decode(bytes), Exception);
    bytes[0] = 0x83;

    /// The fourth code fits in two bits, but the dictionary has no key with ID 3.
    bytes[10] = 0xe2;
    EXPECT_THROW(decode(bytes), Exception);
}

TEST_F(StringGranule, ExhaustiveSmallGranules)
{
    /// Only a fresh dictionary omits the single ID. Put `"FR"` at row 0 or 1 so its slot in
    /// the new dictionary is 0 or 1 respectively. The reader must infer it from the empty slot.
    for (UInt32 row : {0U, 1U})
    {
        Views sparse(32, "");
        sparse[row] = "FR";
        check(sparse);
        commit(DictionaryUsage::Start);
        ASSERT_EQ(granule.best().layout.selection, Selection::Positions);
        ASSERT_EQ(std::get<SingleId>(dictionaryIds().encoding).id, row);
        dictionary.clear();
    }

    /// Padded prefixes tie for "\0" and "\0\0". The last three keys tie on all 64 stored bytes,
    /// but only the first is an exact bound. Different suffixes must still get distinct IDs.
    const String prefix(Statistics::prefix, 'x');
    const String first = prefix + 'A';
    const String second = prefix + 'B';
    const std::array<std::string_view, 7> alphabet{"", {"\0", 1}, {"\0\0", 2}, "\xff", prefix, first, second};
    check(Views{first, "", prefix, first, prefix});
    commit(DictionaryUsage::Start);

    size_t combinations = 1;
    for (size_t length = 1; length <= 5; ++length)
    {
        Views rows(length);
        combinations *= alphabet.size();
        for (size_t sequence = 0; sequence < combinations; ++sequence)
        {
            SCOPED_TRACE(fmt::format("length {} sequence {}", length, sequence));
            size_t digits = sequence;
            for (auto & row : rows)
            {
                row = alphabet[digits % alphabet.size()];
                digits /= alphabet.size();
            }
            check(rows);
            if (HasFatalFailure())
                return;
        }
    }
}

TEST_F(StringGranule, SampleAndTail)
{
    constexpr size_t sample = Policy{}.sample;
    VectorWithMemoryTracking<String> keys;
    for (size_t i = 0; i < sample + 256; ++i)
        keys.push_back(fmt::format("{:08}xxxxxxxx", i));
    Views rows(keys.begin(), keys.end());
    check(Rows(rows).first(sample - 1));
    check(Rows(rows).first(sample));
    check(Rows(rows).first(sample + 1), Stop::Sample);
    check(rows, Stop::Sample);
    ASSERT_TRUE(std::holds_alternative<FixedWidth>(granule.best().layout.values));

    rows[1] = rows[2] = rows[0];
    check(rows, Stop::Sample);
    rows[3] = rows[0];
    check(rows);
    rows.assign(keys.begin(), keys.end());

    /// Equal average width does not imply that the writer can omit the lengths.
    rows[sample] = "one byte short!";
    rows[sample + 1] = "one byte too long";
    check(rows, Stop::Sample);
    ASSERT_TRUE(std::holds_alternative<VariableLengths>(granule.best().layout.values));

    /// The first two tail keys are new. No adjacent pair repeats, even in the dense case.
    for (size_t i = sample; i < rows.size(); ++i)
        rows[i] = keys[sample + i % 2];
    check(rows);
    ASSERT_TRUE(dictionaryIds().startsDictionary());

    /// After the sample and at most 64 probes, only the first occurrence of either key needs the map.
    ASSERT_LE(column.hashed, sample + 64 + 2);
    for (size_t i = sample; i < rows.size(); i += 2)
        rows[i] = "";
    check(rows);
    ASSERT_TRUE(dictionaryIds().startsDictionary());

    /// A stride of four would sample 64 distinct keys from this cycle of 65.
    for (size_t i = sample; i < rows.size(); ++i)
        rows[i] = keys[sample + i % 65];
    check(rows);
    ASSERT_TRUE(dictionaryIds().startsDictionary());

    /// Only non-empty rows count towards the sample.
    rows.clear();
    for (const auto & key : keys)
    {
        rows.insert(rows.end(), 16, "");
        rows.push_back(key);
    }
    check(rows, Stop::Sample);
    ASSERT_EQ(granule.best().layout.selection, Selection::Positions);
    ASSERT_TRUE(std::holds_alternative<FixedWidth>(granule.best().layout.values));

    /// Even a three-key input needs the tail probe. Here all non-empty keys occur in the sample.
    rows.assign(5 * sample, "");
    for (size_t i = 0; i < sample; ++i)
        rows[i] = i % 2 ? "tag-10" : "tag-11";
    check(rows, Stop::Sample);
    ASSERT_TRUE(std::holds_alternative<FixedWidth>(granule.best().layout.values));

    /// The first 256 copies alone would admit a dictionary for 1024 distinct trailing rows.
    keys.clear();
    for (size_t i = 0; i < 4 * sample; ++i)
        keys.push_back(fmt::format("path-{:08}", i));
    rows.assign(sample, "tag-10");
    rows.insert(rows.end(), keys.begin(), keys.end());
    check(rows, Stop::Sample);
    ASSERT_TRUE(std::holds_alternative<VariableLengths>(granule.best().layout.values));
    ASSERT_LE(column.hashed, sample + 64);

    /// The sample still determines the minimum and the width of the length stream when
    /// the remaining paths are all shorter than 256 bytes.
    const String long_key(256, 'a');
    rows.front() = long_key;
    check(rows, Stop::Sample);
}

TEST_F(StringGranule, RepeatedKeyLookup)
{
    /// Short keys can share a suffix. Longer identifiers may differ only in the middle.
    /// Check that a collision, an empty string and a one-byte value all get the right ID.
    for (size_t width : {2U, 16U})
    {
        const String first(width, 'a');
        const String second(width, 'b');
        const String collision = first.substr(0, width / 2) + 'x' + first;
        Views rows(Policy{}.sample + 16);
        for (size_t i = 0; i < rows.size(); ++i)
            rows[i] = i % 2 ? first : second;
        rows[rows.size() - 4] = collision;
        rows[rows.size() - 3] = "";
        rows[rows.size() - 2] = "x";
        check(rows);
        ASSERT_EQ(granule.keys.size(), 5);
    }

    /// Three keys share one slot. Evictions only cause more probes into the ordinary map.
    Views rows(Policy{}.sample + 512);
    constexpr std::array<std::string_view, 3> names{"north", "south", "berth"};
    for (size_t i = 0; i < rows.size(); ++i)
        rows[i] = names[i % names.size()];
    check(rows);
}

TEST_F(StringGranule, DirectBounds)
{
    /// The first eight bytes agree until a late key changes the minimum. The two largest
    /// values agree on the next eight bytes as well, so the suffix decides the maximum.
    VectorWithMemoryTracking<String> keys;
    for (size_t i = 0; i < Policy{}.sample + 10; ++i)
        keys.push_back(fmt::format("80000000{:08}", i));
    Views rows(keys.begin(), keys.end());
    check(rows, Stop::Sample);
    rows.insert(rows.end(), {"8000000099999999a", "8000000099999999b", "0000000000000000"});
    check(rows, Stop::Sample);

    /// A different prefix at the end must still change the result after a long run of ties.
    const String prefix(Statistics::prefix, 'm');
    for (auto & key : keys)
        key.insert(0, prefix);
    rows.assign(keys.begin(), keys.end());
    check(rows, Stop::Sample);
    String greater = prefix + 'z';
    greater[Statistics::prefix - 1] = 'n';
    rows.push_back(greater);
    check(rows, Stop::Sample);
    rows.push_back(prefix);
    check(rows, Stop::Sample);
}

TEST_F(StringGranule, PackedIDs)
{
    /// Each group of eight IDs and the trailing rows must use the same bit order as `PFor`.
    VectorWithMemoryTracking<String> keys;
    constexpr unsigned max_bits = std::bit_width(max_keys - 1);
    for (unsigned bits = 1; bits <= max_bits; ++bits)
    {
        size_t count = (1U << (bits - 1)) + 1;
        while (keys.size() < count)
            keys.push_back(fmt::format("key-{:08}", keys.size()));
        Views rows;
        for (size_t i = 0; i < 3 * count + 7; ++i)
            rows.push_back(keys[i % count]);
        granule.analyze(Rows(rows), dictionary, Policy{.sample = 0});
        const auto & choice = granule.best();
        ASSERT_TRUE(dictionaryIds().startsDictionary());
        ASSERT_EQ(dictionaryIds().rowBitWidth(), bits);
        WriteBufferFromOwnString layout;
        writeLayout(layout, granule, choice.layout, {});
        String expected(PFor::detail::packedBytes(rows.size(), bits), '\0');
        PFor::detail::packBits(granule.ids.data(), rows.size(), bits, reinterpret_cast<uint8_t *>(expected.data()));
        auto bytes = layout.str();
        ASSERT_EQ(bytes.size(), choice.layout_bytes);
        ASSERT_TRUE(bytes.ends_with(expected)) << bits;
    }
}

TEST_F(StringGranule, SharedDictionaryCosts)
{
    /// Width 128 takes two bytes as a `VarUInt`. Initially all keys share this single width.
    VectorWithMemoryTracking<String> keys;
    for (size_t i = 0; i <= 256; ++i)
        keys.push_back(fmt::format("{:0128}", i));
    Views rows;
    for (size_t i = 0; i < 256; ++i)
        rows.insert(rows.end(), 2, keys[i]);
    check(rows);
    commit(DictionaryUsage::Start);
    ASSERT_EQ(std::get<FixedWidth>(dictionary.layout.lengths).bytes_per_value, 128);
    ASSERT_EQ(payload, sizeof(UInt32) + 2 + 256 * 128);

    /// IDs [250, 256] need nine bits per row, or three bits with an offset of 250.
    for (size_t i = 0; i < rows.size(); ++i)
        rows[i] = keys[250 + i % 7];
    check(rows);
    commit(DictionaryUsage::Continue);
    ASSERT_EQ(std::get<PackedIds>(dictionaryIds().encoding).base, 250);
    ASSERT_EQ(dictionaryIds().rowBitWidth(), 3);
    ASSERT_EQ(granule.best().payload_bytes, 128);

    for (size_t i = 0; i < rows.size(); ++i)
        if (i % 4)
            rows[i] = "";
    check(rows);
    commit(DictionaryUsage::Continue);
    ASSERT_EQ(std::get<PackedIds>(dictionaryIds().encoding).base, 250);
    ASSERT_EQ(granule.best().layout.selection, Selection::Bitmap);
    ASSERT_EQ(granule.best().payload_bytes, 0);
    ASSERT_EQ(dictionary.layout.empty_id, 257);
    ASSERT_EQ(std::get<FixedWidth>(dictionary.layout.lengths).bytes_per_value, 128);

    /// The local keys have shared IDs [250, 257, 0]. Omitting the empty key in the middle
    /// leaves the translation [250, 0], so the last local key needs row code 1.
    for (size_t i = 0; i < rows.size(); i += 4)
        rows[i] = keys[i % 8 ? 0 : 250];
    check(rows);
    commit(DictionaryUsage::Continue);
    ASSERT_EQ(granule.best().layout.selection, Selection::Bitmap);
    ASSERT_EQ(std::get<TranslatedIds>(dictionaryIds().encoding).bits_per_entry, 8);
    ASSERT_EQ(dictionaryIds().rowBitWidth(), 1);

    /// Shared ID zero still needs an explicit ID and a position for its only occurrence.
    rows.assign(rows.size(), "");
    rows[137] = keys[0];
    check(rows);
    commit(DictionaryUsage::Continue);
    ASSERT_EQ(granule.best().layout.selection, Selection::Positions);
    ASSERT_EQ(std::get<SingleId>(dictionaryIds().encoding).id, 0);

    check(Views(128, keys[250]));
    commit(DictionaryUsage::Continue);
    ASSERT_EQ(std::get<SingleId>(dictionaryIds().encoding).id, 250);
    ASSERT_EQ(dictionaryIds().rowBitWidth(), 0);

    /// Appending a wider key restores lengths for all 257 earlier keys and the empty string.
    const String wider(129, 'w');
    for (size_t i = 0; i < rows.size(); ++i)
        rows[i] = i % 17 == 16 ? wider : keys[i % 17];
    check(rows);
    commit(DictionaryUsage::Continue);
    ASSERT_TRUE(std::holds_alternative<TranslatedIds>(dictionaryIds().encoding));
    ASSERT_TRUE(std::holds_alternative<VariableLengths>(dictionary.layout.lengths));
    ASSERT_EQ(granule.best().payload_bytes, dictionary.values().size() - 2 + wider.size());
}

TEST_F(StringGranule, ConstantDictionary)
{
    check(Views(512, ""));
    commit(DictionaryUsage::Start);
    ASSERT_EQ(dictionaryIds().rowBitWidth(), 0);
    check(Views(512, "Paris"));
    commit(DictionaryUsage::Continue);
    ASSERT_EQ(std::get<SingleId>(dictionaryIds().encoding).id, 1);
    ASSERT_EQ(std::get<FixedWidth>(dictionary.layout.lengths).bytes_per_value, 5);
    check(Views(512, "Rome"));
    commit(DictionaryUsage::Continue);
    ASSERT_TRUE(std::holds_alternative<VariableLengths>(dictionary.layout.lengths));
    ASSERT_EQ(std::get<SingleId>(dictionaryIds().encoding).id, 2);
    check(Views(512, "Paris"));
    commit(DictionaryUsage::Continue);
    ASSERT_EQ(std::get<SingleId>(dictionaryIds().encoding).id, 1);
    ASSERT_EQ(dictionaryIds().rowBitWidth(), 0);
    ASSERT_EQ(granule.best().payload_bytes, 0);
    ASSERT_EQ(dictionary.values().size(), 3);
}

TEST_F(StringGranule, LengthWidths)
{
    ASSERT_EQ(lengthWidth(1ULL << 32), 8);
    for (size_t size : {255U, 256U, 65535U, 65536U})
    {
        const String value(size, 'x');
        check(Views{"x", value});
        ASSERT_TRUE(std::holds_alternative<VariableLengths>(granule.best().layout.values));
        ASSERT_EQ(std::get<VariableLengths>(granule.best().layout.values).bytes_per_length, size == 255 ? 1 : size == 65536 ? 4 : 2);
        check(Views{"x", value, "x", value});
        commit(DictionaryUsage::Start);
        ASSERT_EQ(payload, sizeof(UInt32) + size + 1 + 2 * lengthWidth(size));
        dictionary.clear();
    }
    check(Views{"a", "bb", "a", "bb", "a", "bb", "a", "bb"});
    commit(DictionaryUsage::Start);
    const String wider(256, 'x');
    check(Views{"a", wider, "a", wider});
    commit(DictionaryUsage::Continue);
    ASSERT_EQ(std::get<PackedIds>(dictionaryIds().encoding).base, 0);
    ASSERT_EQ(granule.best().payload_bytes, wider.size() + 3 * 2 - 2);
}

TEST_F(StringGranule, KeyLimit)
{
    VectorWithMemoryTracking<String> keys;
    for (size_t i = 0; i <= max_keys; ++i)
        keys.push_back(fmt::format("{:08}", i));
    Views rows;
    for (size_t i = 0; i < max_keys; ++i)
        rows.insert(rows.end(), 2, keys[i]);
    check(rows);
    commit(DictionaryUsage::Start);
    ASSERT_EQ(dictionary.values().size(), max_keys);

    check(Views{keys.front(), keys.back(), keys.front(), keys.back()});
    ASSERT_EQ(granule.reuse, Reuse::KeyLimit);
    rows.push_back(keys.back());
    rows.push_back("");
    check(rows, Stop::KeyLimit);
    ASSERT_FALSE(granule.best().layout.dictionary());
}

TEST_F(StringGranule, SharingBudget)
{
    const String first(128, 'a');
    const String second(128, 'b');
    check(Views{first, second, "", first, second});
    commit(DictionaryUsage::Start);
    check(Views{"", "other", "another", "other"});
    ASSERT_EQ(granule.reuse, Reuse::NoHits);

    /// Protect earlier granules from the cost of adding a large key, and a small incoming granule
    /// from the cost of reading a large existing dictionary even when all its keys match.
    const size_t budget = Policy{}.growth_allowance + 2 * dictionary.smallest;
    String large(budget - dictionary.bytes - sizeof(UInt64), 'c');
    check(Views{first, large, first, large});
    ASSERT_EQ(granule.reuse, Reuse::Eligible);
    large.push_back('c');
    check(Views{first, large, first, large});
    ASSERT_EQ(granule.reuse, Reuse::Growth);
    commit(DictionaryUsage::Start);
    check(Views{first, first});
    ASSERT_EQ(granule.reuse, Reuse::Incoming);
}

TEST_F(StringGranule, ByteLimit)
{
    /// The decoded dictionary also owns an offset for each key, including the empty string.
    String large(max_bytes - 2 * sizeof(UInt64), 'a');
    check(Views{"", large});
    ASSERT_EQ(granule.all_bytes, max_bytes);
    large.push_back('a');
    check(Views{"", large}, Stop::ByteLimit);

    large.resize(max_bytes - 2 * sizeof(UInt64) - 1);
    check(Views{"a", large, "a", large});
    commit(DictionaryUsage::Start);
    check(Views{"a", "b", "a", "b"});
    ASSERT_EQ(granule.reuse, Reuse::ByteLimit);

    /// Equality of truncated bounds alone must never make a granule constant.
    large.resize(max_bytes, 'a');
    Views rows(Policy{}.sample, "short");
    rows.insert(rows.end(), {large, "last"});
    check(rows, Stop::ByteLimit);

    String other = large;
    other.back() = 'b';
    check(Views{large, large}, Stop::ByteLimit);
    ASSERT_TRUE(std::holds_alternative<RepeatedString>(granule.best().layout.values));
    check(Views{large, other}, Stop::ByteLimit);
    ASSERT_TRUE(std::holds_alternative<FixedWidth>(granule.best().layout.values));
}

}
}
