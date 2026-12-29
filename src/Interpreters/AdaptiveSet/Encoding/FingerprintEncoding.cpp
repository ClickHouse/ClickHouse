#include <Interpreters/AdaptiveSet/Encoding/FingerprintEncoding.h>

#include <Columns/ColumnString.h>
#include <Columns/ColumnVector.h>
#include <Interpreters/AdaptiveSet/Encoding/FingerprintHashes.h>
#include <Interpreters/AdaptiveSet/Encoding/RowTags.h>
#include <Interpreters/AdaptiveSet/Prefilter/TagFilter.h>
#include <Interpreters/DiskSet/Keys.h>
#include <Interpreters/PackedStringKey.h>
#include <Interpreters/Set.h>
#include <Interpreters/SetVariants.h>
#include <Common/ColumnsHashing/Hash128ManyRows.h>
#include <Common/HashTable/Hash.h>
#include <Common/PODArray.h>
#include <Common/assert_cast.h>
#include <Common/thread_local_rng.h>
#include <Common/wyhash.h>
#include <base/memcmpSmall.h>
#include <base/unaligned.h>

#include <algorithm>
#include <bit>
#include <cstring>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// The bits of the second word of a `PackedStringKey` outside its last byte, which holds the length of a
/// short string and the flag of a hashed one.
constexpr UInt64 second_word_mask = ~(UInt64(0xFF) << (std::endian::native == std::endian::little ? 56 : 0));

using StringHashes = PrehashedStringFingerprintHashes;
using TaggedRowHashes = PrehashedTaggedRowFingerprintHashes;

/// Returns the prehashed fingerprint of a string of at most 15 bytes with the `PackedStringKey` `key`. Two
/// rounds each fold a hash of one word into the other word, which is a bijection, so the fingerprint is as
/// exact as the key. The first word then depends on every byte of the string.
ALWAYS_INLINE UInt128 prehashedShortStringFingerprint(UInt128 key, UInt64 seed)
{
    UInt128 fingerprint;
    fingerprint.items[1] = key.items[1] ^ (intHash64(key.items[0] ^ seed) & second_word_mask);
    fingerprint.items[0] = key.items[0] ^ intHash64(fingerprint.items[1]);
    return fingerprint;
}

/// Returns the tag of a string of 16 bytes or more: a hash of its length and of three windows of 16 bytes, at
/// its start, its middle and its end. The windows cover a string of up to 48 bytes whole and overlap in a
/// shorter one, so no branch depends on the length. Longer strings that differ only between the windows
/// share a tag, so the filter passes them; that costs them only the test of the filter.
ALWAYS_INLINE UInt32 longStringTag(const char * data, size_t size, UInt64 seed)
{
    const auto window = [&](size_t offset, UInt64 secret)
    {
        return wyhash_detail::mix(unalignedLoad<UInt64>(data + offset) ^ secret, unalignedLoad<UInt64>(data + offset + 8) ^ seed);
    };
    const UInt64 ends = window(0, wyhash_detail::secret[0]) ^ window(size - 16, wyhash_detail::secret[1]);
    const UInt64 middle = window(size / 2 - 8, wyhash_detail::secret[2]);
    return static_cast<UInt32>(wyhash_detail::mix(ends ^ size, middle ^ wyhash_detail::secret[3]));
}

/// Turns the `PackedStringKey` `key` of the string at `data` into its prehashed fingerprint. The tag of a
/// string of 16 bytes or more takes 32 bits of its hash.
ALWAYS_INLINE UInt128 prehashedStringFingerprint(UInt128 key, const char * data, size_t size, UInt64 seed)
{
    if (!StringHashes::hasTag(key))
        return prehashedShortStringFingerprint(key, seed);
    return StringHashes::withTag(key, longStringTag(data, size, seed));
}

/// Sets `fingerprints[0, n)` to the fingerprints of the rows [begin, end) of `strings` that `skip` does not
/// mark, with their tags, in row order, and returns n. `skip` is indexed by the row, and without it
/// `fingerprints[row - begin]` is the fingerprint of row `row`. The packed keys are built where the
/// fingerprints go, and each one is turned into its fingerprint in place: a fingerprint is written at or
/// before the place of its key, so no key is overwritten before it is read. The chars of a `ColumnString` are
/// padded, so the first bytes of a short string can be read too.
size_t computeStringRangeFingerprints(
    const ColumnString & strings, size_t begin, size_t end, const UInt8 * skip, UInt128 * fingerprints, SipHashKey hash_key)
{
    const char * chars = reinterpret_cast<const char *>(strings.getChars().data());
    const IColumn::Offset * offsets = strings.getOffsets().data();
    PackedStringKey::buildRange(chars, offsets, begin, end, fingerprints, skip, hash_key);
    size_t num_kept = 0;
    for (size_t row = begin; row < end; ++row)
    {
        if (skip && skip[row])
            continue;
        const size_t string_begin = offsets[ssize_t(row) - 1];
        fingerprints[num_kept] = prehashedStringFingerprint(
            fingerprints[row - begin], chars + string_begin, offsets[row] - string_begin, hash_key.key0);
        ++num_kept;
    }
    return num_kept;
}

/// The rows that the steps of keys with tags handle at a time: a build computes their tags right after their
/// hashes, while the bytes of the keys are still in the cache, and a probe keeps their keys and fingerprints
/// in the cache between its steps.
constexpr size_t tag_block_rows = 1024;

/// Marks in `skip` the rows [begin + 1, end) of `strings` whose string has 16 bytes or more and is the string
/// of the row before them, unless `skip` marks one of the two. `skip` is indexed by the row. Such a row is
/// the key of the row before it, and comparing the two strings costs less than the SipHash and the tag of
/// one: a subquery over a table sorted by the key gives long runs of equal strings. A shorter string is not
/// compared, because packing it costs no more than the comparison. Returns the number of rows that it
/// marked.
size_t markRepeatedLongStrings(const ColumnString & strings, size_t begin, size_t end, UInt8 * skip)
{
    const char * chars = reinterpret_cast<const char *>(strings.getChars().data());
    const IColumn::Offset * offsets = strings.getOffsets().data();

    /// From the last row down, so that `skip[row - 1]` is still what the caller set.
    size_t marked = 0;
    for (size_t row = end - 1; row > begin; --row)
    {
        const size_t string_begin = offsets[row - 1];
        const size_t previous_begin = offsets[ssize_t(row) - 2];
        const size_t size = offsets[row] - string_begin;
        if (size > PackedStringKey::max_inline_size
            && !skip[row - 1]
            && !skip[row]
            && memequalSmallAllowOverflow15(chars + string_begin, size, chars + previous_begin, string_begin - previous_begin))
        {
            skip[row] = 1;
            ++marked;
        }
    }
    return marked;
}

/// Decides, block by block, whether a probe of keys with tags tests the filter of tags. The filter pays for a
/// block when it settles more than half of the rows that it tests. Otherwise it mostly adds its test, or the
/// block has no rows with tags: the next `blocks_without_filter` blocks then get their fingerprints at once,
/// and the block after them tells whether that still holds.
class TagFilterGate
{
public:
    /// Starts a block, and returns whether it skips the filter: one of the `blocks_without_filter` blocks after
    /// a block in which the filter did not pay. The caller calls it once per block.
    bool startBlock()
    {
        if (!blocks_left)
            return false;
        --blocks_left;
        return true;
    }

    /// Records that the filter passed `passed` of the `tested` rows of a block.
    void recordBlock(size_t tested, size_t passed)
    {
        if (2 * passed >= tested)
            blocks_left = blocks_without_filter;
    }

private:
    static constexpr size_t blocks_without_filter = 15;
    size_t blocks_left = 0;
};

/// Marks the rows of the block [begin, end) that repeat the row before them, as `mark(marks)` finds them, and
/// records the count in `repeat_skipping`. `mark` sets `marks[row]` for each such row that it finds and
/// returns their number. The marks start as the copy of `null_rows`, which may be null, in `block_marks`, a
/// buffer of at least `end - begin` flags. Returns the rows that get no fingerprint, indexed by the row: the
/// marks when `mark` found a repeat, and otherwise `null_rows`.
template <typename Mark>
const UInt8 * markRepeatsOfBlock(
    size_t begin,
    size_t end,
    const UInt8 * null_rows,
    UInt8 * block_marks,
    FingerprintEncoding::RepeatSkipping & repeat_skipping,
    Mark && mark)
{
    UInt8 * marks = block_marks - begin;
    if (null_rows)
        memcpy(block_marks, null_rows + begin, end - begin);
    else
        memset(block_marks, 0, end - begin);
    const size_t marked = mark(marks);
    repeat_skipping.recordBlock(marked, end - begin);
    return marked ? marks : null_rows;
}

/// Returns how many of `fingerprints` equal the fingerprint before them and have a tag, as `has_tag` tells:
/// while the comparison of rows is off, they show whether it would pay again (see `RepeatSkipping`).
template <typename HasTag>
size_t countRepeatedFingerprints(std::span<const UInt128> fingerprints, HasTag && has_tag)
{
    size_t repeats = 0;
    for (size_t i = 1; i < fingerprints.size(); ++i)
        repeats += UInt8(fingerprints[i] == fingerprints[i - 1]) & UInt8(has_tag(fingerprints[i]));
    return repeats;
}

/// Gives each row of a probe block that `skip` marks the answer of the row before it, so a run of equal rows
/// takes the answer of its first row. `skip` is indexed by the row, and `found_block` holds the answers of the
/// rows from `begin`. The caller guarantees that `skip` does not mark the first row of the block.
void copyAnswersOfRepeats(const UInt8 * skip, size_t begin, std::span<UInt8> found_block)
{
    chassert(!skip[begin]);
    for (size_t i = 1; i < found_block.size(); ++i)
        if (skip[begin + i])
            found_block[i] = found_block[i - 1];
}

/// Sets the answers of the rows of a probe block from `begin`, where `kept_found` holds the answers of the rows
/// that `skip` does not mark, in row order. A marked row takes the answer of the row before it. The caller
/// guarantees that `skip` does not mark the first row of the block.
void scatterKeptAnswers(const UInt8 * skip, size_t begin, const UInt8 * kept_found, std::span<UInt8> found_block)
{
    chassert(!skip[begin]);
    for (size_t i = 0; i < found_block.size(); ++i)
    {
        if (skip[begin + i])
            found_block[i] = found_block[i - 1];
        else
        {
            found_block[i] = *kept_found;
            ++kept_found;
        }
    }
}

/// The numbers of the rows of a block that `computeStringFingerprintsOrTags` lists, by their kind.
struct StringRowCounts
{
    size_t num_short = 0;
    size_t num_long = 0;
};

/// Computes what is cheap for each of the rows [begin, end) of `strings`, at most `tag_block_rows`. A
/// string of up to 15 bytes gets its fingerprint and a longer string gets its tag. The rows that `skip` marks
/// get neither; `skip` is indexed by the row and may be null. The two lists of row numbers are relative to
/// `begin` and in row order.
StringRowCounts computeStringFingerprintsOrTags(
    const ColumnString & strings,
    size_t begin,
    size_t end,
    const UInt8 * skip,
    UInt32 * short_rows,
    UInt128 * short_fingerprints,
    UInt32 * long_rows,
    UInt32 * long_tags,
    SipHashKey hash_key)
{
    chassert(end - begin <= tag_block_rows);
    const char * chars = reinterpret_cast<const char *>(strings.getChars().data());
    const IColumn::Offset * offsets = strings.getOffsets().data() + begin;

    /// The rows are listed by their kind first: every row is written to the next place of both lists, and
    /// only the count of its kind grows. So no loop has a branch on the length, which is mispredicted when
    /// the lengths mix, and each row gets only the work of its kind.
    StringRowCounts listed;
    for (size_t row = 0; row < end - begin; ++row)
    {
        const bool is_long = offsets[row] - offsets[ssize_t(row) - 1] > PackedStringKey::max_inline_size;
        const bool kept = !skip || !skip[begin + row];
        short_rows[listed.num_short] = static_cast<UInt32>(row);
        long_rows[listed.num_long] = static_cast<UInt32>(row);
        listed.num_short += kept & !is_long;
        listed.num_long += kept & is_long;
    }

    for (size_t i = 0; i < listed.num_short; ++i)
    {
        const size_t row = short_rows[i];
        const size_t string_begin = offsets[ssize_t(row) - 1];
        const auto key = std::bit_cast<UInt128>(UnhashedPackedStringRef::buildShort(chars + string_begin, offsets[row] - string_begin));
        short_fingerprints[i] = prehashedShortStringFingerprint(key, hash_key.key0);
    }

    for (size_t i = 0; i < listed.num_long; ++i)
    {
        const size_t row = long_rows[i];
        const size_t string_begin = offsets[ssize_t(row) - 1];
        long_tags[i] = longStringTag(chars + string_begin, offsets[row] - string_begin, hash_key.key0);
    }
    return listed;
}

/// Sets `fingerprints[j]` to the fingerprint of the string of row `begin + rows[j]`, whose tag is `tags[j]`.
/// The caller guarantees that every listed string has at least 16 bytes, and that `rows` lists ascending
/// offsets in one probe block.
void computeLongStringFingerprints(
    const ColumnString & strings,
    size_t begin,
    const UInt32 * rows,
    const UInt32 * tags,
    size_t num_rows,
    UInt128 * fingerprints,
    SipHashKey hash_key)
{
    chassert(num_rows <= tag_block_rows);
    PackedStringKey::buildLongRows(
        reinterpret_cast<const char *>(strings.getChars().data()),
        strings.getOffsets().data() + begin,
        rows,
        num_rows,
        fingerprints,
        hash_key);
    for (size_t j = 0; j < num_rows; ++j)
        fingerprints[j] = StringHashes::withTag(fingerprints[j], tags[j]);
}

/// Returns whether the rows of the key types of `set` can carry tags (see `Kind::TaggedRowHashes`).
bool canTagRows(const Set & set)
{
    Columns columns;
    ColumnRawPtrs key_columns;
    for (const auto & type : set.getDataTypes())
    {
        columns.push_back(type->createColumn());
        key_columns.push_back(columns.back().get());
    }
    return RowTags(key_columns).canTag();
}

/// Returns the tags of the rows of `key_columns`, which the caller guarantees to be of a set whose rows carry
/// tags: the build gives the columns as the set keeps them, and a probe prepares them as the keys.
RowTags rowTagsOf(const ColumnRawPtrs & key_columns)
{
    RowTags tags(key_columns);
    if (!tags.canTag())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The key columns of a set whose rows carry tags cannot be tagged");
    return tags;
}

/// Sets `fingerprints[0, n)` to the fingerprints of the tagged rows [begin, begin + count) that `skip` does
/// not mark, in row order, and returns n. `skip` is indexed by the row and may be null, the rows are at most
/// `tag_block_rows`, and `fingerprints` has room for `count` of them. The SipHash runs first, so that the
/// tags read the bytes of the keys from the cache. When few rows are skipped, hashing and tagging them too
/// costs less than listing the other rows, as in `Hash128ManyRows::buildRange`.
size_t computeTaggedRowRangeFingerprints(
    ColumnsHashing::Hash128ManyRows & key,
    const RowTags & row_tags,
    size_t begin,
    size_t count,
    const UInt8 * skip,
    UInt128 * fingerprints,
    UInt64 seed)
{
    chassert(count <= tag_block_rows);
    UInt32 tags[tag_block_rows];
    size_t num_skipped = 0;
    if (skip)
        for (size_t i = 0; i < count; ++i)
            num_skipped += skip[begin + i] != 0;

    if (num_skipped * 8 < count)
    {
        key.buildRange(begin, begin + count, fingerprints, /*skip=*/nullptr);
        row_tags.buildRange(begin, begin + count, tags, seed);

        /// A kept row is at or after its place among the kept ones, so its fingerprint moves down in place.
        size_t kept = 0;
        for (size_t i = 0; i < count; ++i)
        {
            fingerprints[kept] = TaggedRowHashes::withTag(fingerprints[i], tags[i]);
            kept += !(skip && skip[begin + i]);
        }
        return kept;
    }

    UInt32 kept_rows[tag_block_rows];
    size_t num_kept = 0;
    for (size_t i = 0; i < count; ++i)
    {
        kept_rows[num_kept] = static_cast<UInt32>(i);
        num_kept += !skip[begin + i];
    }
    key.buildListedRows(begin, kept_rows, num_kept, fingerprints);
    row_tags.buildListedRows(begin, kept_rows, num_kept, tags, seed);
    for (size_t j = 0; j < num_kept; ++j)
        fingerprints[j] = TaggedRowHashes::withTag(fingerprints[j], tags[j]);
    return num_kept;
}

/// The rows of a `String` key column, as the steps of keys with tags take them block by block. A long string
/// that repeats the string of the row before it is the key of that row (see `markRepeatedLongStrings`).
struct StringBlocks
{
    using Hashes = StringHashes;

    const ColumnString & strings;
    SipHashKey hash_key;

    [[nodiscard]] static bool canCompareRows() { return true; }
    size_t markRepeats(size_t begin, size_t end, UInt8 * marks) const { return markRepeatedLongStrings(strings, begin, end, marks); }
    size_t compute(size_t begin, size_t end, const UInt8 * skip, UInt128 * fingerprints) const
    {
        return computeStringRangeFingerprints(strings, begin, end, skip, fingerprints, hash_key);
    }
};

/// The rows of key columns whose fingerprints carry tags, as the steps of keys with tags take them block by
/// block. A row with the bytes of the row before it is the key of that row, but only the bytes of rows hashed
/// in batches can be compared (see `Hash128ManyRows::markRepeatedRows`).
struct TaggedRowBlocks
{
    using Hashes = TaggedRowHashes;

    ColumnsHashing::Hash128ManyRows & key;
    const RowTags & row_tags;
    UInt64 seed;

    [[nodiscard]] bool canCompareRows() const { return key.hashesRowsInBatches(); }
    size_t markRepeats(size_t begin, size_t end, UInt8 * marks) const { return key.markRepeatedRows(begin, end, marks); }
    size_t compute(size_t begin, size_t end, const UInt8 * skip, UInt128 * fingerprints) const
    {
        return computeTaggedRowRangeFingerprints(key, row_tags, begin, end - begin, skip, fingerprints, seed);
    }
};

/// Computes the fingerprints of the rows of `blocks` (`StringBlocks` or `TaggedRowBlocks`), and skips the rows
/// marked in `null_rows`, which may be null. With `repeat_skipping` on, a row that repeats the row before it gets
/// no fingerprint either. It goes block by block, and the kept fingerprints of a block follow those of the blocks
/// before it.
template <typename Blocks>
ColumnPtr computeFingerprintsByBlock(
    const Blocks & blocks, size_t rows, const UInt8 * null_rows, FingerprintEncoding::RepeatSkipping * repeat_skipping)
{
    FingerprintEncoding::RepeatSkipping * const skipping = blocks.canCompareRows() ? repeat_skipping : nullptr;
    UInt8 block_marks[tag_block_rows];
    auto fingerprints = ColumnVector<UInt128>::create(rows);
    auto & data = fingerprints->getData();
    size_t num_kept = 0;
    for (size_t begin = 0; begin < rows; begin += tag_block_rows)
    {
        const size_t end = std::min(rows, begin + tag_block_rows);
        const bool compares = skipping && skipping->isOn();
        const UInt8 * skip = compares
            ? markRepeatsOfBlock(begin, end, null_rows, block_marks, *skipping,
                [&](UInt8 * marks) { return blocks.markRepeats(begin, end, marks); })
            : null_rows;
        const size_t block_kept = blocks.compute(begin, end, skip, data.data() + num_kept);
        if (skipping && !compares)
            skipping->recordBlock(countRepeatedFingerprints({data.data() + num_kept, block_kept}, Blocks::Hashes::hasTag), end - begin);
        num_kept += block_kept;
    }
    data.resize(num_kept);
    return fingerprints;
}


}

SipHashKey FingerprintEncoding::randomHashKey()
{
    return SipHashKey{thread_local_rng(), thread_local_rng()};
}

bool FingerprintEncoding::canDecodeKeysOf(const Set & set)
{
    return set.getTable().callOnMethod([]<typename Method>(const Method &) { return set_method_has_fixed_size_keys<Method>; });
}

FingerprintEncoding FingerprintEncoding::forSet(const Set & set)
{
    return set.getTable().callOnMethod([&]<typename Method>(const Method &)
    {
        FingerprintEncoding encoding;
        encoding.bytes = sizeof(DiskSetKey<Method>);
        encoding.key_sizes = set.getKeySizes();
        if constexpr (set_method_has_fixed_size_keys<Method>)
        {
            encoding.kind = Kind::FixedSize;
            encoding.compute_disk_set_keys = DB::computeDiskSetKeys<Method>;
            encoding.decode_fixed_size_keys = decodeFixedSizeKeys<DiskSetKey<Method>>;
        }
        else if constexpr (set_method_has_string_column_keys<Method>)
        {
            encoding.kind = Kind::Strings;
            encoding.hash_key = randomHashKey();
        }
        else if (canTagRows(set)) /// It also takes a single `FixedString` that is too long to pack.
        {
            encoding.kind = Kind::TaggedRowHashes;
            encoding.hash_key = randomHashKey();
        }
        else
        {
            encoding.kind = Kind::RowHashes;
            encoding.compute_disk_set_keys = DB::computeDiskSetKeys<Method>;
        }
        return encoding;
    });
}

ColumnPtr FingerprintEncoding::computeFingerprints(
    const ColumnRawPtrs & key_columns, size_t rows, std::optional<NullMapView> null_map, RepeatSkipping * repeat_skipping) const
{
    switch (kind)
    {
        case Kind::FixedSize:
        case Kind::RowHashes:
            return compute_disk_set_keys(key_columns, key_sizes, rows, null_map);
        case Kind::TaggedRowHashes:
        {
            ColumnsHashing::Hash128ManyRows key(key_columns);
            const RowTags row_tags = rowTagsOf(key_columns);
            return computeFingerprintsByBlock(
                TaggedRowBlocks{key, row_tags, hash_key.key0}, rows, null_map ? null_map->data() : nullptr, repeat_skipping);
        }
        case Kind::Strings:
            chassert(key_columns.size() == 1);
            return computeFingerprintsByBlock(
                StringBlocks{assert_cast<const ColumnString &>(*key_columns.front()), hash_key},
                rows,
                null_map ? null_map->data() : nullptr,
                repeat_skipping);
    }
    UNREACHABLE();
}

void FingerprintEncoding::decode(const IColumn & fingerprints, MutableColumns & key_columns) const
{
    chassert(canDecode());
    decode_fixed_size_keys(fingerprints, key_sizes, key_columns);
}

void FingerprintEncoding::containsTagged(
    const TagFilter & tag_filter, const ColumnRawPtrs & key_columns, std::span<UInt8> found, const LookUp & look_up) const
{
    if (kind == Kind::TaggedRowHashes)
    {
        containsRows(tag_filter, key_columns, found, look_up);
        return;
    }
    chassert(kind == Kind::Strings && key_columns.size() == 1);
    containsStrings(tag_filter, assert_cast<const ColumnString &>(*key_columns.front()), found, look_up);
}

void FingerprintEncoding::containsStrings(
    const TagFilter & tag_filter, const ColumnString & strings, std::span<UInt8> found, const LookUp & look_up) const
{
    const size_t rows = found.size();
    const StringBlocks blocks{strings, hash_key};
    PaddedPODArray<UInt128> fingerprint_data;
    UInt32 short_rows[tag_block_rows];
    UInt32 long_rows[tag_block_rows];
    UInt32 long_tags[tag_block_rows];
    UInt8 may_contain[tag_block_rows];
    UInt8 block_found[tag_block_rows];
    UInt8 block_marks[tag_block_rows];

    /// A long string equal to the string of the row before it gets no fingerprint and takes the answer of that
    /// row, as `RepeatSkipping` decides.
    RepeatSkipping repeat_skipping;
    TagFilterGate gate;
    for (size_t begin = 0; begin < rows; begin += tag_block_rows)
    {
        const size_t count = std::min(tag_block_rows, rows - begin);
        const auto found_block = found.subspan(begin, count);
        const bool compares = repeat_skipping.isOn();
        const UInt8 * skip = compares /// The flags are indexed by the row.
            ? markRepeatsOfBlock(begin, begin + count, /*null_rows=*/nullptr, block_marks, repeat_skipping,
                [&](UInt8 * marks) { return blocks.markRepeats(begin, begin + count, marks); })
            : nullptr;

        if (gate.startBlock())
        {
            fingerprint_data.resize(count);
            const size_t num_kept = blocks.compute(begin, begin + count, skip, fingerprint_data.data());
            if (!compares)
                repeat_skipping.recordBlock(countRepeatedFingerprints({fingerprint_data.data(), num_kept}, StringHashes::hasTag), count);
            if (skip)
            {
                look_up({fingerprint_data.data(), num_kept}, {block_found, num_kept});
                scatterKeptAnswers(skip, begin, block_found, found_block);
            }
            else
                look_up({fingerprint_data.data(), count}, found_block);
            continue;
        }

        /// Each row gets what is cheap for it: a string of up to 15 bytes its fingerprint, a longer one its
        /// tag.
        fingerprint_data.resize(count);
        const auto [num_short, num_long] = computeStringFingerprintsOrTags(
            strings, begin, begin + count, skip, short_rows, fingerprint_data.data(), long_rows, long_tags, hash_key);

        fingerprint_data.resize(num_short);
        look_up({fingerprint_data.data(), num_short}, {block_found, num_short});
        for (size_t i = 0; i < num_short; ++i)
            found_block[short_rows[i]] = block_found[i];

        /// Neighboring long strings with equal tags.
        if (!compares)
        {
            size_t repeats = 0;
            for (size_t j = 1; j < num_long; ++j)
                repeats += (long_rows[j] == long_rows[j - 1] + 1) & (long_tags[j] == long_tags[j - 1]);
            repeat_skipping.recordBlock(repeats, count);
        }

        /// A long string whose tag no key has is not in the set. The others are candidates, whose rows and
        /// tags move to the front of their lists: only they get their SipHash and a lookup.
        tag_filter.test({long_tags, num_long}, {may_contain, num_long});
        size_t num_candidates = 0;
        for (size_t j = 0; j < num_long; ++j)
        {
            const UInt32 row = long_rows[j];
            found_block[row] = 0;
            long_rows[num_candidates] = row;
            long_tags[num_candidates] = long_tags[j];
            num_candidates += may_contain[j];
        }
        gate.recordBlock(num_long, num_candidates);

        fingerprint_data.resize(num_candidates);
        computeLongStringFingerprints(strings, begin, long_rows, long_tags, num_candidates, fingerprint_data.data(), hash_key);
        look_up({fingerprint_data.data(), num_candidates}, {block_found, num_candidates});
        for (size_t j = 0; j < num_candidates; ++j)
            found_block[long_rows[j]] = block_found[j];

        if (skip)
            copyAnswersOfRepeats(skip, begin, found_block);
    }
}

void FingerprintEncoding::containsRows(
    const TagFilter & tag_filter, const ColumnRawPtrs & key_columns, std::span<UInt8> found, const LookUp & look_up) const
{
    ColumnsHashing::Hash128ManyRows key(key_columns);
    const RowTags row_tags = rowTagsOf(key_columns);
    const size_t rows = found.size();

    const TaggedRowBlocks blocks{key, row_tags, hash_key.key0};
    const bool can_compare_rows = blocks.canCompareRows();
    PaddedPODArray<UInt128> fingerprints(tag_block_rows);
    UInt32 tags[tag_block_rows];
    UInt8 may_contain[tag_block_rows];
    UInt32 kept_rows[tag_block_rows];
    UInt32 candidate_rows[tag_block_rows];
    UInt32 candidate_tags[tag_block_rows];
    UInt8 block_found[tag_block_rows];
    UInt8 block_marks[tag_block_rows];

    /// Repeated rows take the answer of the row before them, as in `containsStrings`.
    RepeatSkipping repeat_skipping;
    TagFilterGate gate;
    for (size_t begin = 0; begin < rows; begin += tag_block_rows)
    {
        const size_t count = std::min(tag_block_rows, rows - begin);
        const auto found_block = found.subspan(begin, count);
        const bool compares = can_compare_rows && repeat_skipping.isOn();
        const UInt8 * skip = compares /// The flags are indexed by the row.
            ? markRepeatsOfBlock(begin, begin + count, /*null_rows=*/nullptr, block_marks, repeat_skipping,
                [&](UInt8 * marks) { return blocks.markRepeats(begin, begin + count, marks); })
            : nullptr;

        if (gate.startBlock())
        {
            const size_t num_kept = blocks.compute(begin, begin + count, skip, fingerprints.data());
            if (can_compare_rows && !compares)
                repeat_skipping.recordBlock(countRepeatedFingerprints({fingerprints.data(), num_kept}, TaggedRowHashes::hasTag), count);
            if (skip)
            {
                look_up({fingerprints.data(), num_kept}, {block_found, num_kept});
                scatterKeptAnswers(skip, begin, block_found, found_block);
            }
            else
                look_up({fingerprints.data(), count}, found_block);
            continue;
        }

        /// A row whose tag no key has is not in the set. The others are candidates, whose rows and tags move to
        /// the front of their lists: only they get their SipHash and a lookup.
        size_t num_kept = count;
        if (skip)
        {
            num_kept = 0;
            for (size_t i = 0; i < count; ++i)
            {
                kept_rows[num_kept] = static_cast<UInt32>(i);
                num_kept += !skip[begin + i];
            }
            row_tags.buildListedRows(begin, kept_rows, num_kept, tags, hash_key.key0);
        }
        else
            row_tags.buildRange(begin, begin + count, tags, hash_key.key0);

        /// Neighboring rows with equal tags.
        if (can_compare_rows && !compares)
        {
            size_t repeats = 0;
            for (size_t i = 1; i < count; ++i)
                repeats += tags[i] == tags[i - 1];
            repeat_skipping.recordBlock(repeats, count);
        }

        tag_filter.test({tags, num_kept}, {may_contain, num_kept});
        size_t num_candidates = 0;
        for (size_t j = 0; j < num_kept; ++j)
        {
            const UInt32 row = skip ? kept_rows[j] : static_cast<UInt32>(j);
            found_block[row] = 0;
            candidate_rows[num_candidates] = row;
            candidate_tags[num_candidates] = tags[j];
            num_candidates += may_contain[j];
        }
        gate.recordBlock(num_kept, num_candidates);

        key.buildListedRows(begin, candidate_rows, num_candidates, fingerprints.data());
        for (size_t j = 0; j < num_candidates; ++j)
            fingerprints[j] = TaggedRowHashes::withTag(fingerprints[j], candidate_tags[j]);
        look_up({fingerprints.data(), num_candidates}, {block_found, num_candidates});
        for (size_t j = 0; j < num_candidates; ++j)
            found_block[candidate_rows[j]] = block_found[j];

        if (skip)
            copyAnswersOfRepeats(skip, begin, found_block);
    }
}

}
