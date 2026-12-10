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
#include <base/unaligned.h>

#include <wyhash.h>

#include <algorithm>
#include <bit>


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
        return _wymix(unalignedLoad<UInt64>(data + offset) ^ secret, unalignedLoad<UInt64>(data + offset + 8) ^ seed);
    };
    const UInt64 ends = window(0, _wyp[0]) ^ window(size - 16, _wyp[1]);
    const UInt64 middle = window(size / 2 - 8, _wyp[2]);
    return static_cast<UInt32>(_wymix(ends ^ size, middle ^ _wyp[3]));
}

/// Turns the `PackedStringKey` `key` of the string at `data` into its prehashed fingerprint. The tag of a
/// string of 16 bytes or more takes 32 bits of its hash.
ALWAYS_INLINE UInt128 prehashedStringFingerprint(UInt128 key, const char * data, size_t size, UInt64 seed)
{
    if (!StringHashes::hasTag(key))
        return prehashedShortStringFingerprint(key, seed);
    return StringHashes::withTag(key, longStringTag(data, size, seed));
}

/// Turns the `PackedStringKey` `key` of a string into its stored fingerprint (see `StringHashes::storedKey`).
/// A string of 16 bytes or more gets no tag, so no byte of it is read again.
ALWAYS_INLINE UInt128 storedStringFingerprint(UInt128 key, UInt64 seed)
{
    if (!StringHashes::hasTag(key))
        return prehashedShortStringFingerprint(key, seed);
    return StringHashes::withoutTag(key);
}

/// Sets `fingerprints[0, n)` to the fingerprints of the rows [begin, end) of `strings` that `skip` does not
/// mark, in row order, and returns n: with their tags when `with_tags`, and otherwise the stored
/// fingerprints. `skip` is indexed by the row, and without it
/// `fingerprints[row - begin]` is the fingerprint of row `row`. The packed keys are built where the
/// fingerprints go, and each one is turned into its fingerprint in place: a fingerprint is written at or
/// before the place of its key, so no key is overwritten before it is read. The chars of a `ColumnString` are
/// padded, so the first bytes of a short string can be read too.
template <bool with_tags>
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
        if constexpr (with_tags)
        {
            const size_t string_begin = offsets[ssize_t(row) - 1];
            fingerprints[num_kept] = prehashedStringFingerprint(
                fingerprints[row - begin], chars + string_begin, offsets[row] - string_begin, hash_key.key0);
        }
        else
            fingerprints[num_kept] = storedStringFingerprint(fingerprints[row - begin], hash_key.key0);
        ++num_kept;
    }
    return num_kept;
}

/// The rows that the steps of keys with tags handle at a time: a build computes their tags right after their
/// hashes, while the bytes of the keys are still in the cache, and a probe keeps their keys and fingerprints
/// in the cache between its steps.
constexpr size_t tag_block_rows = 1024;

/// Computes the fingerprints of a `String` column, with tags when `with_tags` (see
/// `computeStringRangeFingerprints`), skipping rows marked in `null_map`. Without a null map, the
/// fingerprints retain their input positions. It goes block by block, and the kept fingerprints of a block
/// follow those of the blocks before it.
template <bool with_tags>
ColumnPtr computeStringFingerprints(const ColumnString & strings, size_t rows, ConstNullMapPtr null_map, SipHashKey hash_key)
{
    auto fingerprints = ColumnVector<UInt128>::create(rows);
    auto & fingerprint_data = fingerprints->getData();
    const UInt8 * skip = null_map ? null_map->data() : nullptr;
    size_t num_kept = 0;
    for (size_t begin = 0; begin < rows; begin += tag_block_rows)
    {
        const size_t end = std::min(rows, begin + tag_block_rows);
        num_kept += computeStringRangeFingerprints<with_tags>(strings, begin, end, skip, fingerprint_data.data() + num_kept, hash_key);
    }
    fingerprint_data.resize(num_kept);
    return fingerprints;
}

/// Decides, block by block, whether a probe of keys with tags tests the filter of tags. The filter pays for a
/// block when it settles more than half of the rows that it tests. Otherwise it mostly adds its test, or the
/// block has no rows with tags: the next `blocks_without_filter` blocks then get their fingerprints at once,
/// and the block after them tells whether that still holds.
class TagFilterGate
{
public:
    /// Whether the next block skips the filter.
    bool skipsBlock()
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

/// Computes what is cheap for each of the rows [begin, end) of `strings`, at most `tag_block_rows`. A
/// string of up to 15 bytes gets its fingerprint and a longer string gets its tag. The two lists of row
/// numbers are relative to `begin` and in row order. Returns the number of the longer strings.
size_t computeStringFingerprintsOrTags(
    const ColumnString & strings,
    size_t begin,
    size_t end,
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
    size_t num_short = 0;
    size_t num_long = 0;
    for (size_t row = 0; row < end - begin; ++row)
    {
        const bool is_long = offsets[row] - offsets[ssize_t(row) - 1] > PackedStringKey::max_inline_size;
        short_rows[num_short] = static_cast<UInt32>(row);
        long_rows[num_long] = static_cast<UInt32>(row);
        num_short += !is_long;
        num_long += is_long;
    }

    for (size_t i = 0; i < num_short; ++i)
    {
        const size_t row = short_rows[i];
        const size_t string_begin = offsets[ssize_t(row) - 1];
        const auto key = std::bit_cast<UInt128>(UnhashedPackedStringRef::buildShort(chars + string_begin, offsets[row] - string_begin));
        short_fingerprints[i] = prehashedShortStringFingerprint(key, hash_key.key0);
    }

    for (size_t i = 0; i < num_long; ++i)
    {
        const size_t row = long_rows[i];
        const size_t string_begin = offsets[ssize_t(row) - 1];
        long_tags[i] = longStringTag(chars + string_begin, offsets[row] - string_begin, hash_key.key0);
    }
    return num_long;
}

/// Sets `fingerprints[j]` to the stored fingerprint of the string of row `begin + rows[j]`. The caller
/// guarantees that every listed string has at least 16 bytes, and that `rows` lists ascending offsets in one
/// probe block.
void computeLongStringStoredFingerprints(
    const ColumnString & strings, size_t begin, const UInt32 * rows, size_t num_rows, UInt128 * fingerprints, SipHashKey hash_key)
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
        fingerprints[j] = StringHashes::withoutTag(fingerprints[j]);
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

/// Sets `fingerprints[i]` to the fingerprint of the tagged row `begin + i` for the rows [begin, begin +
/// count), at most `tag_block_rows`. The rows that `skip` marks may be left unset. The SipHash runs first,
/// so that the tags read the bytes of the keys from the cache.
void computeTaggedRowRangeFingerprints(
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
    key.buildRange(begin, begin + count, fingerprints, skip);
    row_tags.build(begin, begin + count, tags, seed);
    for (size_t i = 0; i < count; ++i)
        fingerprints[i] = TaggedRowHashes::withTag(fingerprints[i], tags[i]);
}

/// Computes the fingerprints of rows that carry tags, and skips the rows marked in `null_map`. It goes block
/// by block (see `computeTaggedRowRangeFingerprints`).
ColumnPtr computeTaggedRowFingerprints(const ColumnRawPtrs & key_columns, size_t rows, ConstNullMapPtr null_map, UInt64 seed)
{
    ColumnsHashing::Hash128ManyRows key(key_columns);
    const RowTags row_tags = rowTagsOf(key_columns);
    const UInt8 * skip = null_map ? null_map->data() : nullptr;
    auto fingerprints = ColumnVector<UInt128>::create(rows);
    auto & data = fingerprints->getData();

    /// The skipped rows have no fingerprint, so the others move to the front.
    size_t kept = 0;
    for (size_t begin = 0; begin < rows; begin += tag_block_rows)
    {
        const size_t count = std::min(tag_block_rows, rows - begin);
        computeTaggedRowRangeFingerprints(key, row_tags, begin, count, skip, data.data() + begin, seed);
        if (!skip)
            continue;
        for (size_t i = 0; i < count; ++i)
        {
            data[kept] = data[begin + i];
            kept += !skip[begin + i];
        }
    }
    data.resize(skip ? kept : rows);
    return fingerprints;
}

/// Sets `fingerprints[0, count)` to the stored fingerprints of the tagged rows [begin, begin + count): their
/// SipHashes with the bits of the tag cleared, so no tag is computed.
void computeTaggedRowRangeStoredFingerprints(ColumnsHashing::Hash128ManyRows & key, size_t begin, size_t count, UInt128 * fingerprints)
{
    key.buildRange(begin, begin + count, fingerprints, /*skip=*/nullptr);
    for (size_t i = 0; i < count; ++i)
        fingerprints[i] = TaggedRowHashes::withoutTag(fingerprints[i]);
}

/// Computes the stored fingerprints of rows that carry tags, in the positions of their rows.
ColumnPtr computeTaggedRowStoredFingerprints(const ColumnRawPtrs & key_columns, size_t rows)
{
    ColumnsHashing::Hash128ManyRows key(key_columns);
    auto fingerprints = ColumnVector<UInt128>::create(rows);
    computeTaggedRowRangeStoredFingerprints(key, 0, rows, fingerprints->getData().data());
    return fingerprints;
}

}

SipHashKey FingerprintEncoding::randomHashKey()
{
    return SipHashKey{thread_local_rng(), thread_local_rng()};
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
        else if constexpr (set_method_has_string_keys<Method> && !set_method_has_fixed_string_keys<Method>)
        {
            encoding.kind = Kind::Strings;
            encoding.hash_key = randomHashKey();
        }
        else if (canTagRows(set)) /// Also one `FixedString` too long to pack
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

ColumnPtr FingerprintEncoding::computeFingerprints(const ColumnRawPtrs & key_columns, size_t rows, ConstNullMapPtr null_map) const
{
    switch (kind)
    {
        case Kind::FixedSize:
        case Kind::RowHashes:
            return compute_disk_set_keys(key_columns, key_sizes, rows, null_map);
        case Kind::TaggedRowHashes:
            return computeTaggedRowFingerprints(key_columns, rows, null_map, hash_key.key0);
        case Kind::Strings:
            chassert(key_columns.size() == 1);
            return computeStringFingerprints</*with_tags=*/true>(
                assert_cast<const ColumnString &>(*key_columns.front()), rows, null_map, hash_key);
    }
    UNREACHABLE();
}

ColumnPtr FingerprintEncoding::computeStoredFingerprints(const ColumnRawPtrs & key_columns, size_t rows) const
{
    switch (kind)
    {
        case Kind::FixedSize:
        case Kind::RowHashes:
            return compute_disk_set_keys(key_columns, key_sizes, rows, /*null_map=*/nullptr);
        case Kind::TaggedRowHashes:
            return computeTaggedRowStoredFingerprints(key_columns, rows);
        case Kind::Strings:
            chassert(key_columns.size() == 1);
            return computeStringFingerprints</*with_tags=*/false>(
                assert_cast<const ColumnString &>(*key_columns.front()), rows, /*null_map=*/nullptr, hash_key);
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
    PaddedPODArray<UInt128> fingerprint_data;
    UInt32 short_rows[tag_block_rows];
    UInt32 long_rows[tag_block_rows];
    UInt32 long_tags[tag_block_rows];
    UInt8 may_contain[tag_block_rows];
    UInt8 block_found[tag_block_rows];

    TagFilterGate gate;
    for (size_t begin = 0; begin < rows; begin += tag_block_rows)
    {
        const size_t count = std::min(tag_block_rows, rows - begin);
        const auto found_block = found.subspan(begin, count);
        fingerprint_data.resize(count);
        if (gate.skipsBlock())
        {
            computeStringRangeFingerprints</*with_tags=*/false>(
                strings, begin, begin + count, /*skip=*/nullptr, fingerprint_data.data(), hash_key);
            look_up({fingerprint_data.data(), count}, found_block);
            continue;
        }

        /// Each row gets what is cheap for it: a string of up to 15 bytes its fingerprint, a longer one its
        /// tag.
        const size_t num_long = computeStringFingerprintsOrTags(
            strings, begin, begin + count, short_rows, fingerprint_data.data(), long_rows, long_tags, hash_key);
        const size_t num_short = count - num_long;

        fingerprint_data.resize(num_short);
        look_up({fingerprint_data.data(), num_short}, {block_found, num_short});
        for (size_t i = 0; i < num_short; ++i)
            found_block[short_rows[i]] = block_found[i];

        /// A long string whose tag no key has is not in the set. The others are candidates, whose rows move
        /// to the front of `long_rows`: only they get their SipHash and a lookup.
        tag_filter.test({long_tags, num_long}, {may_contain, num_long});
        size_t num_candidates = 0;
        for (size_t j = 0; j < num_long; ++j)
        {
            const UInt32 row = long_rows[j];
            found_block[row] = 0;
            long_rows[num_candidates] = row;
            num_candidates += may_contain[j];
        }
        gate.recordBlock(num_long, num_candidates);

        fingerprint_data.resize(num_candidates);
        computeLongStringStoredFingerprints(strings, begin, long_rows, num_candidates, fingerprint_data.data(), hash_key);
        look_up({fingerprint_data.data(), num_candidates}, {block_found, num_candidates});
        for (size_t j = 0; j < num_candidates; ++j)
            found_block[long_rows[j]] = block_found[j];
    }
}

void FingerprintEncoding::containsRows(
    const TagFilter & tag_filter, const ColumnRawPtrs & key_columns, std::span<UInt8> found, const LookUp & look_up) const
{
    ColumnsHashing::Hash128ManyRows key(key_columns);
    const RowTags row_tags = rowTagsOf(key_columns);
    const size_t rows = found.size();
    PaddedPODArray<UInt128> fingerprints(tag_block_rows);
    UInt32 tags[tag_block_rows];
    UInt8 may_contain[tag_block_rows];
    UInt32 candidate_rows[tag_block_rows];
    UInt8 block_found[tag_block_rows];

    TagFilterGate gate;
    for (size_t begin = 0; begin < rows; begin += tag_block_rows)
    {
        const size_t count = std::min(tag_block_rows, rows - begin);
        const auto found_block = found.subspan(begin, count);
        if (gate.skipsBlock())
        {
            computeTaggedRowRangeStoredFingerprints(key, begin, count, fingerprints.data());
            look_up({fingerprints.data(), count}, found_block);
            continue;
        }

        /// A row whose tag no key has is not in the set. The others are candidates, whose rows move to the
        /// front of `candidate_rows`: only they get their SipHash and a lookup.
        row_tags.build(begin, begin + count, tags, hash_key.key0);
        tag_filter.test({tags, count}, {may_contain, count});
        size_t num_candidates = 0;
        for (size_t i = 0; i < count; ++i)
        {
            found_block[i] = 0;
            candidate_rows[num_candidates] = static_cast<UInt32>(i);
            num_candidates += may_contain[i];
        }
        gate.recordBlock(count, num_candidates);

        key.buildListedRows(begin, candidate_rows, num_candidates, fingerprints.data());
        for (size_t j = 0; j < num_candidates; ++j)
            fingerprints[j] = TaggedRowHashes::withoutTag(fingerprints[j]);
        look_up({fingerprints.data(), num_candidates}, {block_found, num_candidates});
        for (size_t j = 0; j < num_candidates; ++j)
            found_block[candidate_rows[j]] = block_found[j];
    }
}

}
