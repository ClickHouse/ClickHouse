#include <Columns/ColumnString.h>

#include <algorithm>
#include <cstring>
#include <functional>
#include <Columns/Collator.h>
#include <Columns/findEqualRangeEndAssumeSorted.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnCompressed.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnMemoryHolder.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Arena.h>
#include <Common/HashTable/StringHashSet.h>
#include <Common/HashTable/Hash.h>
#include <Common/SipHash.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <base/PackedStringRef.h>
#include <base/unaligned.h>
#include <base/arithmeticOverflow.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

#if USE_EMBEDDED_COMPILER
#    include <llvm/IR/Function.h>
#    include <llvm/IR/IRBuilder.h>
#    include <llvm/IR/Module.h>
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int SIZES_OF_COLUMNS_DOESNT_MATCH;
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_DATA;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int TOO_LARGE_STRING_SIZE;
}


ColumnString::ColumnString(const ColumnString & src)
    : COWHelper<IColumnHelper<ColumnString>, ColumnString>(src),
    offsets(src.offsets.begin(), src.offsets.end()),
    chars(src.chars.begin(), src.chars.end())
{
    Offset last_offset = offsets.empty() ? 0 : offsets.back();
    /// This will also prevent possible overflow in offset.
    if (last_offset != chars.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "String offsets has data inconsistent with chars array. Last offset: {}, array length: {}",
            last_offset, chars.size());
}

void ColumnString::getValueNameImpl(WriteBufferFromOwnString & name_buf, size_t n, const Options & options) const
{
    if (options.notFull(name_buf))
        writeQuoted(std::string_view{reinterpret_cast<const char *>(&chars[offsetAt(n)]), sizeAt(n)}, name_buf);
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnString::insertManyFrom(const IColumn & src, size_t position, size_t length)
#else
void ColumnString::doInsertManyFrom(const IColumn & src, size_t position, size_t length)
#endif
{
    /// Inserting zero copies is a no-op regardless of `position`. Returning early avoids
    /// eagerly reading `offsets[position - 1]` below, which would go out of bounds on
    /// a caller-side garbage `position` (e.g. from a `size_t` underflow).
    if (length == 0)
        return;

    const ColumnString & src_concrete = assert_cast<const ColumnString &>(src);
    const size_t src_offset = src_concrete.offsets[static_cast<ssize_t>(position) - 1];
    const size_t src_buf_size
        = src_concrete.offsets[position] - src_concrete.offsets[static_cast<ssize_t>(position) - 1]; /// -1th index is Ok, see PaddedPODArray.

    const size_t old_rows = offsets.size();
    size_t new_rows = 0;
    if (common::addOverflow(old_rows, length, new_rows))
        throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Too many rows in string column: {} + {}", old_rows, length);

    const size_t old_size = chars.size();
    size_t added_size = 0;
    size_t new_size = 0;
    if (common::mulOverflow(src_buf_size, length, added_size) || common::addOverflow(old_size, added_size, new_size))
        throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE,
            "Too many bytes in string column: {} + {} * {}", old_size, src_buf_size, length);

    /// Reserve offsets before changing chars to keep the column consistent if allocation fails.
    offsets.reserve(new_rows);
    chars.resize(new_size);

    const UInt8 * src_buf = &src_concrete.chars[src_offset];

    offsets.resize_assume_reserved(new_rows);

    for (size_t current_offset = old_size; current_offset < new_size; current_offset += src_buf_size)
        memcpySmallAllowReadWriteOverflow15(&chars[current_offset], src_buf, src_buf_size);

    for (size_t i = 0, current_offset = old_size + src_buf_size; i < length; ++i, current_offset += src_buf_size)
        offsets[old_rows + i] = current_offset;
}


MutableColumnPtr ColumnString::cloneResized(size_t to_size) const
{
    auto res = ColumnString::create();

    if (to_size == 0)
        return res;

    size_t from_size = size();

    if (to_size <= from_size)
    {
        /// Just cut the column.

        res->offsets.assign(offsets.begin(), offsets.begin() + to_size);
        res->chars.assign(chars.begin(), chars.begin() + offsetAt(to_size));
    }
    else
    {
        /// Copy column and append empty strings for extra elements.

        if (from_size > 0)
        {
            res->offsets.assign(offsets.begin(), offsets.end());
            res->chars.assign(chars.begin(), chars.end());
        }

        /// Empty strings.
        res->offsets.resize_fill(to_size, offsets.back());
    }

    return res;
}

void ColumnString::computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const
{
    /// Each row seeds with `WEAK_HASH32_INITIAL_VALUE` and combines its finalized hash via
    /// `combineWeakHash32`. CRC32C is a hardware dependency chain with no packed form, so a
    /// plain scalar loop is used. See IColumn::computeHashInto.
    Offset prev_offset = row_begin == 0 ? 0 : offsets[static_cast<ssize_t>(row_begin) - 1];
    const UInt8 * pos = chars.data() + prev_offset;

    for (size_t i = row_begin; i < row_end; ++i)
    {
        const auto offset = offsets[i];
        const auto str_size = offset - prev_offset;
        const UInt32 h = ::updateWeakHash32(pos, str_size, WEAK_HASH32_INITIAL_VALUE);
        UInt32 & out = hash_out[i - row_begin];
        out = initial ? h : combineWeakHash32(h, out);

        pos += str_size;
        prev_offset = offset;
    }
}


namespace
{

[[noreturn]] NO_INLINE void throwInconsistentOffsets(size_t nested_offset, size_t nested_end, size_t chars_size)
{
    throw Exception(ErrorCodes::INCORRECT_DATA,
        "ColumnString::insertRangeFrom: source offsets inconsistent with chars array. "
        "nested_offset: {}, nested_end: {}, source chars size: {}",
        nested_offset, nested_end, chars_size);
}

[[noreturn]] NO_INLINE void throwNonMonotonicOffset(size_t offset, size_t position, size_t previous_offset)
{
    throw Exception(ErrorCodes::INCORRECT_DATA,
        "ColumnString::insertRangeFrom: source offsets inconsistent with chars array. "
        "non-monotonic offset {} at position {} (previous offset {})",
        offset, position, previous_offset);
}

}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnString::insertRangeFrom(const IColumn & src, size_t start, size_t length)
#else
void ColumnString::doInsertRangeFrom(const IColumn & src, size_t start, size_t length)
#endif
{
    if (length == 0)
        return;

    const ColumnString & src_concrete = assert_cast<const ColumnString &>(src);

    if (start > src_concrete.offsets.size() || length > src_concrete.offsets.size() - start)
        throwInsertRangeFromOutOfBound("ColumnString", start, length, src_concrete.offsets.size());

    size_t nested_offset = src_concrete.offsetAt(start);
    size_t nested_end = src_concrete.offsetAt(start + length);

    /// Diagnostic guard: the source column must keep offsets consistent with its chars array
    /// (the same invariant the copy constructor enforces). Validate the end offset before computing
    /// the length: the offsets must be monotonic (nested_end >= nested_offset) and must stay within
    /// chars, otherwise the memcpy below would read out of bounds. Computing nested_length first would
    /// underflow for decreasing offsets and wrap nested_offset + nested_length back below chars.size(),
    /// silently bypassing the check.
    if (nested_end < nested_offset || nested_end > src_concrete.chars.size())
        throwInconsistentOffsets(nested_offset, nested_end, src_concrete.chars.size());

    size_t nested_length = nested_end - nested_offset;

    /// Reserve offsets before to make it more exception safe (in case of MEMORY_LIMIT_EXCEEDED)
    offsets.reserve(offsets.size() + length);

    size_t old_chars_size = chars.size();
    chars.resize(old_chars_size + nested_length);
    memcpy(&chars[old_chars_size], &src_concrete.chars[nested_offset], nested_length);

    if (start == 0 && offsets.empty())
    {
        offsets.assign(src_concrete.offsets.begin(), src_concrete.offsets.begin() + length);
    }
    else
    {
        const size_t old_size = offsets.size();
        const size_t prev_max_offset = offsets.back();    /// -1th index is Ok, see PaddedPODArray
        offsets.resize(old_size + length);

        size_t prev_src_offset = nested_offset;
        for (size_t i = 0; i < length; ++i)
        {
            const size_t src_offset = src_concrete.offsets[start + i];

            // Intermediate offsets can still be non-monotonic
            /// A copied offset that dips below the previous one (in particular below nested_offset) would underflow the subtraction and
            /// store a corrupt destination offset, so reject it here.
            if (src_offset < prev_src_offset)
                throwNonMonotonicOffset(src_offset, start + i, prev_src_offset);

            offsets[old_size + i] = src_offset - nested_offset + prev_max_offset;
            prev_src_offset = src_offset;
        }
    }
}


namespace
{

template <bool src_true_is_const, bool src_false_is_const>
void insertStringsFromEither(
    ColumnString::Chars & res_chars,
    ColumnString::Offsets & res_offsets,
    const ColumnString & src_true,
    const ColumnString & src_false,
    IColumn::FilterView condition)
{
    const size_t rows = condition.size();
    const UInt8 * condition_data = condition.data();
    ColumnString::OffsetsView true_offsets = src_true.getOffsets();
    ColumnString::OffsetsView false_offsets = src_false.getOffsets();

    /// The first pass computes the offsets, so that `res_chars` is resized once.
    const size_t old_rows = res_offsets.size();
    res_offsets.resize(old_rows + rows);
    ColumnString::Offset * out_offsets = res_offsets.data() + old_rows;
    ColumnString::Offset offset = res_chars.size();
    for (size_t i = 0; i < rows; ++i)
    {
        const size_t true_row = src_true_is_const ? 0 : i;
        const size_t false_row = src_false_is_const ? 0 : i;
        const size_t size_true = true_offsets[true_row] - true_offsets[ssize_t(true_row) - 1];
        const size_t size_false = false_offsets[false_row] - false_offsets[ssize_t(false_row) - 1];
        offset += condition_data[i] ? size_true : size_false;
        out_offsets[i] = offset;
    }

    const size_t old_chars_size = res_chars.size();
    res_chars.resize(offset);

    const UInt8 * true_chars = src_true.getChars().data();
    const UInt8 * false_chars = src_false.getChars().data();
    UInt8 * out_chars = res_chars.data();
    ColumnString::Offset start = old_chars_size;
    /// The writes overflow into the next strings, which are written later, and into the padding of `chars`.
    for (size_t i = 0; i < rows; ++i)
    {
        const size_t true_row = src_true_is_const ? 0 : i;
        const size_t false_row = src_false_is_const ? 0 : i;
        /// Both are computed so that the select is a `cmov`: a branch on a random condition is mispredicted.
        const UInt8 * value_if_true = true_chars + true_offsets[ssize_t(true_row) - 1];
        const UInt8 * value_if_false = false_chars + false_offsets[ssize_t(false_row) - 1];
        const UInt8 * value = condition_data[i] ? value_if_true : value_if_false;
        memcpySmallAllowReadWriteOverflow15(out_chars + start, value, out_offsets[i] - start);
        start = out_offsets[i];
    }
}

}

void ColumnString::insertRangesFrom(std::span<const SourceRange> ranges)
{
    size_t num_rows = 0;
    size_t num_chars = 0;
    for (const auto & range : ranges)
    {
        const ColumnString & src = assert_cast<const ColumnString &>(*range.column);
        num_rows += range.length;
        num_chars += src.offsetAt(range.start + range.length) - src.offsetAt(range.start);
    }
    offsets.reserve(offsets.size() + num_rows);
    chars.reserve(chars.size() + num_chars);

    for (const auto & range : ranges)
    {
        const ColumnString & src = assert_cast<const ColumnString &>(*range.column);
        chassert(range.start + range.length <= src.offsets.size());

        const size_t src_begin = src.offsetAt(range.start);
        const size_t num_bytes = src.offsetAt(range.start + range.length) - src_begin;
        const size_t old_chars_size = chars.size();
        chars.resize(old_chars_size + num_bytes);
        if (range.length == 1)
            memcpySmallAllowReadWriteOverflow15(chars.data() + old_chars_size, src.chars.data() + src_begin, num_bytes);
        else
            memcpy(chars.data() + old_chars_size, src.chars.data() + src_begin, num_bytes);

        for (size_t row = range.start; row < range.start + range.length; ++row)
            offsets.push_back(old_chars_size + (src.offsets[row] - src_begin));
    }
}

void ColumnString::insertFromEither(
    const IColumn & src_true_, bool src_true_is_const, const IColumn & src_false_, bool src_false_is_const, IColumn::FilterView condition)
{
    const ColumnString & src_true = assert_cast<const ColumnString &>(src_true_);
    const ColumnString & src_false = assert_cast<const ColumnString &>(src_false_);

    if (src_true_is_const && src_false_is_const)
        insertStringsFromEither<true, true>(chars, offsets, src_true, src_false, condition);
    else if (src_true_is_const)
        insertStringsFromEither<true, false>(chars, offsets, src_true, src_false, condition);
    else if (src_false_is_const)
        insertStringsFromEither<false, true>(chars, offsets, src_true, src_false, condition);
    else
        insertStringsFromEither<false, false>(chars, offsets, src_true, src_false, condition);
}

namespace
{

/// `filterArraysImpl` and `filterArraysImplInPlace` size their copies from differences of `offsets`,
/// so the last offset must match `chars` and the offsets must not decrease.
void checkOffsetsBeforeFilter(ColumnString::OffsetsView offsets, size_t chars_size)
{
    if (offsets.back() != chars_size)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "ColumnString::filter: offsets inconsistent with chars array. Last offset: {}, chars size: {}",
            offsets.back(), chars_size);

#ifdef DEBUG_OR_SANITIZER_BUILD
    /// A linear scan, so debug and sanitizer builds only, as in the `ColumnArray` constructor.
    const auto * non_monotonic = std::adjacent_find(offsets.begin(), offsets.end(), std::greater<>());
    if (non_monotonic != offsets.end())
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "ColumnString::filter: offsets inconsistent with chars array. Offset {} at position {} is greater than the next offset {}",
            *non_monotonic, non_monotonic - offsets.begin(), *(non_monotonic + 1));
#endif
}

}

ColumnPtr ColumnString::filter(FilterView filt, ssize_t result_size_hint) const
{
    if (offsets.empty())
        return ColumnString::create();

    checkOffsetsBeforeFilter(offsets, chars.size());

    auto res = ColumnString::create();

    Chars & res_chars = res->chars;
    Offsets & res_offsets = res->offsets;

    filterArraysImpl<UInt8>(chars, offsets, res_chars, res_offsets, filt, result_size_hint);

    return res;
}

void ColumnString::filter(FilterView filt)
{
    if (offsets.empty())
        return;

    checkOffsetsBeforeFilter(offsets, chars.size());

    filterArraysImplInPlace<UInt8>(chars, offsets, filt);
}

ColumnPtr ColumnString::sliceImpl(size_t start, size_t length, const IColumn & owner) const
{
    size_t rows = offsets.size();
    if (start > rows || length > rows - start)
        throwSliceOutOfBound("ColumnString", start, length, rows);

    if (start == 0 && length == rows && &owner == this)
        return getPtr();

    auto res = ColumnString::create();
    if (length == 0)
        return res;

    size_t chars_begin = offsetAt(start);
    size_t chars_end = offsetAt(start + length);

    /// The same check as in `insertRangeFrom`: the offsets must not decrease and must stay within the bytes.
    if (chars_end < chars_begin || chars_end > chars.size())
        throwInconsistentOffsets(chars_begin, chars_end, chars.size());

    borrowRangeOfColumnArray(res->chars, chars, chars_begin, chars_end - chars_begin, owner);

    if (start == 0)
    {
        /// The element before the first offset is the zero that precedes the offsets of this column.
        borrowRangeOfColumnArray(res->offsets, offsets, 0, length, owner);
    }
    else
    {
        res->offsets.resize_exact(length);
        for (size_t i = 0; i < length; ++i)
        {
            const size_t offset = offsets[start + i];
            if (offset < chars_begin || offset > chars_end)
                throwInconsistentOffsets(chars_begin, offset, chars.size());
            res->offsets[i] = offset - chars_begin;
        }
    }

    return res;
}

void ColumnString::expand(IColumn::FilterView mask, bool inverted)
{
    /// The offsets are moved in place, so they must not be in the memory of another column (see `slice`).
    offsets.makeOwned();
    auto & offsets_data = offsets;
    if (mask.size() < offsets_data.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mask size should be no less than data size.");

    ssize_t index = static_cast<ssize_t>(mask.size()) - 1;
    ssize_t from = static_cast<ssize_t>(offsets_data.size()) - 1;
    offsets_data.resize_exact(mask.size());
    UInt64 last_offset = offsets_data[from];
    while (index >= 0)
    {
        offsets_data[index] = last_offset;
        if (!!mask[index] ^ inverted)
        {
            if (from < 0)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Too many bytes in mask");

            --from;
            last_offset = offsets_data[from];
        }

        --index;
    }

    if (from != -1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Not enough bytes in mask");
}


ColumnPtr ColumnString::permute(PermutationView perm, size_t limit) const
{
    return permuteImpl(*this, perm, limit);
}

ColumnCheckpointPtr ColumnString::getCheckpoint() const
{
    auto nested = std::make_shared<ColumnCheckpoint>(chars.size());
    return std::make_shared<ColumnCheckpointWithNested>(size(), std::move(nested));
}

void ColumnString::updateCheckpoint(ColumnCheckpoint & checkpoint) const
{
    checkpoint.size = size();
    assert_cast<ColumnCheckpointWithNested &>(checkpoint).nested->size = chars.size();
}

void ColumnString::rollback(const ColumnCheckpoint & checkpoint)
{
    offsets.resize_assume_reserved(checkpoint.size);
    chars.resize_assume_reserved(assert_cast<const ColumnCheckpointWithNested &>(checkpoint).nested->size);
}

void ColumnString::collectSerializedValueSizes(PaddedPODArray<UInt64> & sizes, const UInt8 * is_null, const IColumn::SerializationSettings * settings) const
{
    if (empty())
        return;

    size_t rows = size();
    if (sizes.empty())
        sizes.resize_fill(rows);
    else if (sizes.size() != rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Size of sizes: {} doesn't match rows_num: {}. It is a bug", sizes.size(), rows);

    bool serialize_string_with_zero_byte = settings && settings->serialize_string_with_zero_byte;
    if (is_null)
    {
        for (size_t i = 0; i < rows; ++i)
        {
            size_t string_size = sizeAt(i) + serialize_string_with_zero_byte;
            sizes[i] += 1 + !is_null[i] * (sizeof(string_size) + string_size);
        }
    }
    else
    {
        for (size_t i = 0; i < rows; ++i)
        {
            size_t string_size = sizeAt(i) + serialize_string_with_zero_byte;
            sizes[i] += sizeof(string_size) + string_size;
        }
    }
}

std::optional<size_t> ColumnString::getSerializedValueSize(size_t n, const IColumn::SerializationSettings * settings) const
{
    bool serialize_string_with_zero_byte = settings && settings->serialize_string_with_zero_byte;
    return byteSizeAt(n) + serialize_string_with_zero_byte;
}

std::string_view ColumnString::serializeValueIntoArena(size_t n, Arena & arena, char const *& begin, const IColumn::SerializationSettings * settings) const
{
    bool serialize_string_with_zero_byte = settings && settings->serialize_string_with_zero_byte;

    size_t string_size = sizeAt(n) + serialize_string_with_zero_byte;
    size_t offset = offsetAt(n);

    auto result_size = sizeof(string_size) + string_size;
    char * pos = arena.allocContinue(result_size, begin);
    unalignedStoreLittleEndian<size_t>(pos, string_size);
    memcpy(pos + sizeof(string_size), &chars[offset], string_size - serialize_string_with_zero_byte);
    if (serialize_string_with_zero_byte)
        *(pos + sizeof(string_size) + string_size - 1) = 0;
    return {pos, result_size};
}

ALWAYS_INLINE char * ColumnString::serializeValueIntoMemory(size_t n, char * memory, const IColumn::SerializationSettings * settings) const
{
    bool serialize_string_with_zero_byte = settings && settings->serialize_string_with_zero_byte;
    size_t string_size = sizeAt(n) + serialize_string_with_zero_byte;
    size_t offset = offsetAt(n);

    unalignedStoreLittleEndian<size_t>(memory, string_size);
    memory += sizeof(string_size);
    memcpy(memory, &chars[offset], string_size - serialize_string_with_zero_byte);
    if (serialize_string_with_zero_byte)
        *(memory + string_size - 1) = 0;
    return memory + string_size;
}

void ColumnString::batchSerializeValueIntoMemory(
    std::span<char *> memories, size_t start_row, const IColumn::SerializationSettings * settings) const
{
    chassert(start_row + memories.size() <= size());
    bool serialize_string_with_zero_byte = settings && settings->serialize_string_with_zero_byte;
    for (size_t i = 0; i < memories.size(); ++i)
    {
        size_t string_size = sizeAt(start_row + i) + serialize_string_with_zero_byte;
        size_t offset = offsetAt(start_row + i);

        unalignedStoreLittleEndian<size_t>(memories[i], string_size);
        memories[i] += sizeof(string_size);
        memcpy(memories[i], &chars[offset], string_size - serialize_string_with_zero_byte);
        if (serialize_string_with_zero_byte)
            *(memories[i] + string_size - 1) = 0;
        memories[i] += string_size;
    }
}

void ColumnString::deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings * settings)
{
    size_t string_size = 0;
    readBinaryLittleEndian<size_t>(string_size, in);

    bool serialize_string_with_zero_byte = settings && settings->serialize_string_with_zero_byte;
    if (string_size < serialize_string_with_zero_byte)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Malformed serialized string in aggregation state: size {} is smaller than the zero-byte terminator", string_size);

    /// Callers wrap one complete in-memory record, never a refillable stream, so a size past its end can never be satisfied.
    if (string_size - serialize_string_with_zero_byte > in.available())
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
            "Cannot read all data. Bytes read: {}. Bytes expected: {}.",
            in.available(), string_size - serialize_string_with_zero_byte);

    const size_t old_size = chars.size();
    const size_t new_size = old_size + string_size - serialize_string_with_zero_byte;
    chars.resize(new_size);
    in.readStrict(reinterpret_cast<char *>(chars.data() + old_size), string_size - serialize_string_with_zero_byte);
    in.ignore(serialize_string_with_zero_byte);

    offsets.push_back(new_size);
}

void ColumnString::gatherRangeIntoRows(char * rows, size_t row_length, size_t field_offset, size_t start, size_t count, char *& overflow_cursor, const UInt8 * null_map) const
{
    const auto gather = [&]<bool has_null_map>
    {
        /// The ref of a value is written right after its null byte.
        const size_t ref_offset = field_offset + has_null_map;
        const char * src_chars = reinterpret_cast<const char *>(chars.data());
        constexpr size_t chunk_rows = 256;
        UInt32 long_rows[chunk_rows];
        for (size_t chunk_begin = 0; chunk_begin < count; chunk_begin += chunk_rows)
        {
            const size_t chunk_end = std::min(count, chunk_begin + chunk_rows);
            size_t num_long = 0;
            for (size_t row = chunk_begin; row < chunk_end; ++row)
            {
                char * dst = rows + row * row_length + field_offset;
                const size_t source_row = start + row;
                if constexpr (has_null_map)
                    *dst = static_cast<char>(null_map[source_row]);

                const UInt64 begin = offsets[static_cast<ssize_t>(source_row) - 1];
                const size_t value_size = offsets[source_row] - begin;
                /// Every row is written to the next place in `long_rows`, and `num_long` moves past the long rows only. So the
                /// loop has no branch on the length: with mixed lengths such a branch would often be mispredicted.
                long_rows[num_long] = static_cast<UInt32>(row);
                num_long += value_size > UnhashedPackedStringRef::MAX_SMALL_LEN;
                /// The loop below overwrites the refs of the long rows, so for them `% 16` only has to keep the index into
                /// `short_string_masks` in range. `% 16` is one AND, while `std::min` would need a compare and a select.
                unalignedStore<UnhashedPackedStringRef>(dst + has_null_map, UnhashedPackedStringRef::buildShort(src_chars + begin, value_size % 16));
            }

            /// The store owns its bytes: a long value is copied to the overflow buffer and the ref points there.
            for (size_t i = 0; i < num_long; ++i)
            {
                const size_t row = long_rows[i];
                const size_t source_row = start + row;
                const UInt64 begin = offsets[static_cast<ssize_t>(source_row) - 1];
                const size_t value_size = offsets[source_row] - begin;
                memcpy(overflow_cursor, src_chars + begin, value_size);
                unalignedStore<UnhashedPackedStringRef>(rows + row * row_length + ref_offset, UnhashedPackedStringRef::buildLong(overflow_cursor, value_size));
                overflow_cursor += value_size;
            }
        }
    };

    if (null_map)
        gather.template operator()<true>();
    else
        gather.template operator()<false>();
}

size_t ColumnString::rowStoreOverflowBytes(size_t start, size_t count) const
{
    size_t bytes = 0;
    for (size_t row = start; row < start + count; ++row)
    {
        const size_t value_size = sizeAt(row);
        if (value_size > UnhashedPackedStringRef::MAX_SMALL_LEN)
            bytes += value_size;
    }
    return bytes;
}

ColumnPtr ColumnString::index(const IColumn & indexes, size_t limit) const
{
    return selectIndexImpl(*this, indexes, limit);
}

template <typename Type>
ColumnPtr ColumnString::indexImpl(PaddedSpan<const Type> indexes, size_t limit) const
{
    chassert(limit <= indexes.size());
    if (limit == 0)
        return ColumnString::create();

    auto res = ColumnString::create();

    Chars & res_chars = res->chars;
    Offsets & res_offsets = res->offsets;

    size_t new_chars_size = 0;
    for (size_t i = 0; i < limit; ++i)
        new_chars_size += sizeAt(indexes[i]);
    res_chars.resize_exact(new_chars_size);

    res_offsets.resize_exact(limit);

    Offset current_new_offset = 0;

    for (size_t i = 0; i < limit; ++i)
    {
        size_t j = indexes[i];
        size_t string_offset = offsets[static_cast<ssize_t>(j) - 1];
        size_t string_size = offsets[j] - string_offset;

        memcpySmallAllowReadWriteOverflow15(&res_chars[current_new_offset], &chars[string_offset], string_size);

        current_new_offset += string_size;
        res_offsets[i] = current_new_offset;
    }

    return res;
}

struct ColumnString::ComparatorBase
{
    const ColumnString & parent;

    explicit ComparatorBase(const ColumnString & parent_)
        : parent(parent_)
    {
    }

    [[nodiscard]] ALWAYS_INLINE int compare(size_t lhs, size_t rhs) const
    {
        int res = memcmpSmallAllowOverflow15(
            parent.chars.data() + parent.offsetAt(lhs), parent.sizeAt(lhs),
            parent.chars.data() + parent.offsetAt(rhs), parent.sizeAt(rhs));

        return res;
    }
};

struct ColumnString::ComparatorCollationBase
{
    const ColumnString & parent;
    const Collator * collator;

    explicit ComparatorCollationBase(const ColumnString & parent_, const Collator * collator_)
        : parent(parent_), collator(collator_)
    {
    }

    [[nodiscard]] ALWAYS_INLINE int compare(size_t lhs, size_t rhs) const
    {
        int res = collator->compare(
            reinterpret_cast<const char *>(&parent.chars[parent.offsetAt(lhs)]), parent.sizeAt(lhs),
            reinterpret_cast<const char *>(&parent.chars[parent.offsetAt(rhs)]), parent.sizeAt(rhs));

        return res;
    }
};

void ColumnString::getPermutation(PermutationSortDirection direction, PermutationSortStability stability,
                                size_t limit, int /*nan_direction_hint*/, Permutation & res) const
{
    if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Unstable)
        getPermutationImpl(limit, res, ComparatorAscendingUnstable(*this), DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Stable)
        getPermutationImpl(limit, res, ComparatorAscendingStable(*this), DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Unstable)
        getPermutationImpl(limit, res, ComparatorDescendingUnstable(*this), DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Stable)
        getPermutationImpl(limit, res, ComparatorDescendingStable(*this), DefaultSort(), DefaultPartialSort());
}

void ColumnString::updatePermutation(PermutationSortDirection direction, PermutationSortStability stability,
                                size_t limit, int /*nan_direction_hint*/, Permutation & res, EqualRanges & equal_ranges) const
{
    auto comparator_equal = ComparatorEqual(*this);

    if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Unstable)
        updatePermutationImpl(limit, res, equal_ranges, ComparatorAscendingUnstable(*this), comparator_equal, DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Stable)
        updatePermutationImpl(limit, res, equal_ranges, ComparatorAscendingStable(*this), comparator_equal, DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Unstable)
        updatePermutationImpl(limit, res, equal_ranges, ComparatorDescendingUnstable(*this), comparator_equal, DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Stable)
        updatePermutationImpl(limit, res, equal_ranges, ComparatorDescendingStable(*this), comparator_equal, DefaultSort(), DefaultPartialSort());
}

void ColumnString::getPermutationWithCollation(const Collator & collator, PermutationSortDirection direction, PermutationSortStability stability,
                                size_t limit, int /*nan_direction_hint*/, Permutation & res) const
{
    if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Unstable)
        getPermutationImpl(limit, res, ComparatorCollationAscendingUnstable(*this, &collator), DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Stable)
        getPermutationImpl(limit, res, ComparatorCollationAscendingStable(*this, &collator), DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Unstable)
        getPermutationImpl(limit, res, ComparatorCollationDescendingUnstable(*this, &collator), DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Stable)
        getPermutationImpl(limit, res, ComparatorCollationDescendingStable(*this, &collator), DefaultSort(), DefaultPartialSort());
}

void ColumnString::updatePermutationWithCollation(const Collator & collator, PermutationSortDirection direction, PermutationSortStability stability,
                                size_t limit, int /*nan_direction_hint*/, Permutation & res, EqualRanges & equal_ranges) const
{
    auto comparator_equal = ComparatorCollationEqual(*this, &collator);

    if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Unstable)
        updatePermutationImpl(
            limit,
            res,
            equal_ranges,
            ComparatorCollationAscendingUnstable(*this, &collator),
            comparator_equal,
            DefaultSort(),
            DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Stable)
        updatePermutationImpl(
            limit,
            res,
            equal_ranges,
            ComparatorCollationAscendingStable(*this, &collator),
            comparator_equal,
            DefaultSort(),
            DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Unstable)
        updatePermutationImpl(
            limit,
            res,
            equal_ranges,
            ComparatorCollationDescendingUnstable(*this, &collator),
            comparator_equal,
            DefaultSort(),
            DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Stable)
        updatePermutationImpl(
            limit,
            res,
            equal_ranges,
            ComparatorCollationDescendingStable(*this, &collator),
            comparator_equal,
            DefaultSort(),
            DefaultPartialSort());
}

size_t ColumnString::estimateCardinalityInPermutedRange(PermutationView permutation, const EqualRange & equal_range) const
{
    const size_t range_size = equal_range.size();
    if (range_size <= 1)
        return range_size;

    /// TODO use sampling if the range is too large (e.g. 16k elements, but configurable)
    StringHashSet elements;
    bool inserted = false;
    for (size_t i = equal_range.from; i < equal_range.to; ++i)
    {
        size_t permuted_i = permutation[i];
        auto value = getDataAt(permuted_i);
        elements.emplace(value, inserted);
    }
    return elements.size();
}

ColumnPtr ColumnString::replicate(OffsetsView replicate_offsets) const
{
    size_t col_size = size();
    if (col_size != replicate_offsets.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of offsets doesn't match size of column.");

    auto res = ColumnString::create();

    if (col_size == 0 || replicate_offsets.back() == 0)
        return res;

    Offsets & res_offsets = res->offsets;
    res_offsets.resize_exact(replicate_offsets.back());

    Chars & res_chars = res->chars;
    size_t res_chars_size = 0;
    for (size_t i = 0; i < col_size; ++i)
    {
        size_t size_to_replicate = replicate_offsets[i] - replicate_offsets[static_cast<ssize_t>(i) - 1];
        size_t string_size = offsets[i] - offsets[static_cast<ssize_t>(i) - 1];
        size_t replicated_size = 0;
        if (common::mulOverflow(size_to_replicate, string_size, replicated_size)
            || common::addOverflow(res_chars_size, replicated_size, res_chars_size))
            throw Exception(
                ErrorCodes::TOO_LARGE_STRING_SIZE,
                "Too large size of String column after replication: {} rows",
                replicate_offsets.back());
    }
    res_chars.resize_exact(res_chars_size);

    /// Many copies of one string are written by copying the written part with `memcpy`, in blocks that fit in L1 cache.
    static constexpr size_t min_copies_to_replicate_by_blocks = 16;
    static constexpr size_t min_bytes_to_replicate_by_blocks = 1024;
    static constexpr size_t max_bytes_to_copy_at_once = 16384;

    size_t curr_row = 0;
    size_t curr_offset = 0;
    for (size_t i = 0; i < col_size; ++i)
    {
        const size_t size_to_replicate = replicate_offsets[i] - replicate_offsets[static_cast<ssize_t>(i) - 1];
        const size_t string_size = offsets[i] - offsets[static_cast<ssize_t>(i) - 1];
        const UInt8 * src = &chars[offsets[static_cast<ssize_t>(i) - 1]];

        if (size_to_replicate >= min_copies_to_replicate_by_blocks
            && size_to_replicate * string_size >= min_bytes_to_replicate_by_blocks)
        {
            /// Cannot overflow: the sizes were checked above.
            const size_t replicated_size = size_to_replicate * string_size;
            UInt8 * dst = &res_chars[curr_offset];
            memcpySmallAllowReadWriteOverflow15(dst, src, string_size);

            /// `dst` begins with `copied` bytes of whole copies, the first `source_size` of which are copied next.
            size_t copied = string_size;
            size_t source_size = string_size;
            while (copied < replicated_size)
            {
                const size_t size_to_copy = std::min(source_size, replicated_size - copied);
                memcpy(dst + copied, dst, size_to_copy);
                copied += size_to_copy;
                if (copied <= max_bytes_to_copy_at_once)
                    source_size = copied;
            }

            for (size_t j = 0; j < size_to_replicate; ++j)
            {
                curr_offset += string_size;
                res_offsets[curr_row] = curr_offset;
                ++curr_row;
            }
            continue;
        }

        for (size_t j = 0; j < size_to_replicate; ++j)
        {
            memcpySmallAllowReadWriteOverflow15(
                &res_chars[curr_offset], src, string_size);

            curr_offset += string_size;
            res_offsets[curr_row] = curr_offset;
            ++curr_row;
        }
    }

    return res;
}

void ColumnString::reserve(size_t n)
{
    offsets.reserve_exact(n);
}

size_t ColumnString::capacity() const
{
    return offsets.capacity();
}

void ColumnString::prepareForSquashing(const VectorWithMemoryTracking<ColumnPtr> & source_columns, size_t factor)
{
    size_t new_size = size();
    size_t new_chars_size = chars.size();
    for (const auto & source_column : source_columns)
    {
        const auto * source_string_column = typeid_cast<const ColumnString *>(source_column.get());
        if (!source_string_column)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Source column for squashing of {} is not String, but {}", getName(), source_column->getName());

        new_size += source_string_column->size();
        new_chars_size += source_string_column->chars.size();
    }

    offsets.reserve_exact(new_size * factor);
    chars.reserve_exact(new_chars_size * factor);
}

void ColumnString::shrinkToFit()
{
    chars.shrink_to_fit();
    offsets.shrink_to_fit();
}

void ColumnString::getExtremes(Field & min, Field & max, size_t start, size_t end) const
{
    min = String();
    max = String();

    if (start >= end)
        return;

    size_t min_idx = start;
    size_t max_idx = start;

    ComparatorBase cmp_op(*this);

    for (size_t i = start + 1; i < end; ++i)
    {
        if (cmp_op.compare(i, min_idx) < 0)
            min_idx = i;
        else if (cmp_op.compare(max_idx, i) < 0)
            max_idx = i;
    }

    get(min_idx, min);
    get(max_idx, max);
}

namespace
{

void restoreOffsets(const Memory<> & offsets_compressed, bool offsets_were_compressed, IColumn::Offsets & offsets)
{
    if (offsets_were_compressed)
        ColumnCompressed::decompressBuffer(
            offsets_compressed.data(), offsets.data(), offsets_compressed.size(), offsets.size() * sizeof(IColumn::Offset));
    else
        memcpy(offsets.data(), offsets_compressed.data(), offsets_compressed.size());
}

}

ColumnPtr ColumnString::compress(bool force_compression) const
{
    const size_t source_chars_size = chars.size();
    const size_t source_offsets_elements = offsets.size();
    const size_t source_offsets_size = source_offsets_elements * sizeof(Offset);

    /// Don't compress small blocks.
    if (source_chars_size < min_size_to_compress)
    {
        return ColumnCompressed::wrap(this->getPtr());
    }

    auto chars_compressed = ColumnCompressed::compressBuffer(chars.data(), source_chars_size, force_compression);

    /// Return original column if not compressible.
    if (!chars_compressed)
    {
        return ColumnCompressed::wrap(this->getPtr());
    }

    auto offsets_compressed = ColumnCompressed::compressBuffer(offsets.data(), source_offsets_size, force_compression);
    const bool offsets_were_compressed = !!offsets_compressed;

    /// Offsets are not compressible. Use the source data.
    if (!offsets_compressed)
    {
        offsets_compressed = std::make_shared<Memory<>>(source_offsets_size);
        memcpy(offsets_compressed->data(), offsets.data(), source_offsets_size);
    }

    const size_t chars_compressed_size = chars_compressed->size();
    const size_t offsets_compressed_size = offsets_compressed->size();

    ColumnPtr offsets_part = ColumnCompressed::create(
        source_offsets_elements,
        offsets_compressed_size,
        [my_offsets_compressed = offsets_compressed, source_offsets_elements, offsets_were_compressed]
        {
            auto res = ColumnUInt64::create();
            res->getData().reserve_exact(source_offsets_elements + ColumnCompressed::decompress_padding_bytes / sizeof(Offset));
            res->getData().resize(source_offsets_elements);
            restoreOffsets(*my_offsets_compressed, offsets_were_compressed, res->getData());
            return res;
        });

    return ColumnCompressed::create(
        source_offsets_elements,
        chars_compressed_size + offsets_compressed_size,
        [my_chars_compressed = std::move(chars_compressed),
         my_offsets_compressed = std::move(offsets_compressed),
         source_chars_size,
         source_offsets_elements,
         offsets_were_compressed]
        {
            auto res = ColumnString::create();

            res->getChars().reserve(source_chars_size + ColumnCompressed::decompress_padding_bytes);
            res->getChars().resize(source_chars_size);
            res->getOffsets().reserve(source_offsets_elements + ColumnCompressed::decompress_padding_bytes / sizeof(Offset));
            res->getOffsets().resize(source_offsets_elements);

            ColumnCompressed::decompressBuffer(
                my_chars_compressed->data(), res->getChars().data(), my_chars_compressed->size(), source_chars_size);
            restoreOffsets(*my_offsets_compressed, offsets_were_compressed, res->getOffsets());

            return res;
        },
        Columns{std::move(offsets_part)});
}

#if USE_EMBEDDED_COMPILER
bool ColumnString::isComparatorCompilable() const
{
    return true;
}

llvm::Value * ColumnString::compileComparator(llvm::IRBuilderBase & b, llvm::Value * lhs, llvm::Value * rhs, llvm::Value * /*nan_direction_hint*/) const
{
    llvm::Value * lhs_chars_ptr = b.CreateExtractValue(lhs, {0});
    llvm::Value * lhs_offset_ptr = b.CreateExtractValue(lhs, {1});
    llvm::Value * lhs_index = b.CreateExtractValue(lhs, {2});

    llvm::Value * rhs_chars_ptr = b.CreateExtractValue(rhs, {0});
    llvm::Value * rhs_offset_ptr = b.CreateExtractValue(rhs, {1});
    llvm::Value * rhs_index = b.CreateExtractValue(rhs, {2});

    auto * size_type = b.getInt64Ty();

    llvm::Value * const_one = llvm::ConstantInt::get(size_type, 1);

    auto load_offset = [&](llvm::Value * offset_array, llvm::Value * index)
    {
        /// Not inbounds: for row 0 the index is -1 (wrapped unsigned), accessing
        /// the PaddedPODArray padding element before the start of the array.
        auto * element_ptr = b.CreateGEP(size_type, offset_array, index);
        return b.CreateLoad(size_type, element_ptr);
    };
    auto * lhs_prev_index = b.CreateSub(lhs_index, const_one);
    auto * lhs_current_start_offset = load_offset(lhs_offset_ptr, lhs_prev_index);
    auto * lhs_current_end_offset = load_offset(lhs_offset_ptr, lhs_index);
    auto * lhs_current_size = b.CreateSub(lhs_current_end_offset, lhs_current_start_offset);
    auto * lhs_current_ptr = b.CreateInBoundsGEP(b.getInt8Ty(), lhs_chars_ptr, lhs_current_start_offset);

    auto * rhs_prev_index = b.CreateSub(rhs_index, const_one);
    auto * rhs_current_start_offset = load_offset(rhs_offset_ptr, rhs_prev_index);
    auto * rhs_current_end_offset = load_offset(rhs_offset_ptr, rhs_index);
    auto * rhs_current_size = b.CreateSub(rhs_current_end_offset, rhs_current_start_offset);
    auto * rhs_current_ptr = b.CreateInBoundsGEP(b.getInt8Ty(), rhs_chars_ptr, rhs_current_start_offset);

    // Call memcmpSmallAllowOverflow15, same as in ColumnString::compareAt
    llvm::Module * module = b.GetInsertBlock()->getModule();
    llvm::FunctionType * memcmp_func_type = llvm::FunctionType::get(
        b.getInt32Ty(),
        {b.getInt8Ty()->getPointerTo(), b.getInt64Ty(), b.getInt8Ty()->getPointerTo(), b.getInt64Ty()},
        false
    );

    llvm::Function * memcmp_func = llvm::dyn_cast<llvm::Function>(
        module->getOrInsertFunction("memcmpSmallCharsAllowOverflow15", memcmp_func_type).getCallee()
    );

    auto * compare_result = b.CreateCall(memcmp_func, {lhs_current_ptr, lhs_current_size, rhs_current_ptr, rhs_current_size});

    /// memcmpSmallAllowOverflow15 returns -1/0/1, so truncating i32 to i8 is safe
    return b.CreateTrunc(compare_result, b.getInt8Ty());
}
#endif

int ColumnString::compareAtWithCollation(size_t n, size_t m, const IColumn & rhs_, int, const Collator & collator) const
{
    const ColumnString & rhs = assert_cast<const ColumnString &>(rhs_);

    return collator.compare(
        reinterpret_cast<const char *>(&chars[offsetAt(n)]), sizeAt(n),
        reinterpret_cast<const char *>(&rhs.chars[rhs.offsetAt(m)]), rhs.sizeAt(m));
}

size_t ColumnString::getEqualRangeEndAssumeSorted(size_t begin, size_t end, int /*nan_direction_hint*/) const
{
    if (begin >= end)
        return begin;

    /// Compare length first then bytes if needed.
    const size_t ref_size = sizeAt(begin);
    const UInt8 * ref_data = chars.data() + offsetAt(begin);
    auto equals = [&](size_t i) { return memequalSmallAllowOverflow15(chars.data() + offsetAt(i), sizeAt(i), ref_data, ref_size); };

    /// A string comparison reads offsets and bytes, which is relatively expensive, so keep the linear probe short.
    static constexpr size_t linear_probe = 8;
    return findEqualRangeEndAssumeSorted(begin, end, linear_probe, equals);
}

void ColumnString::protect()
{
    /// The arrays themselves, not the non-constant accessors, which are for a column that owns its memory.
    chars.protect();
    offsets.protect();
}

void ColumnString::validate() const
{
    Offset last_offset = offsets.empty() ? 0 : offsets.back();
    if (last_offset != chars.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "ColumnString validation failed: size mismatch (internal logical error) {} != {}",
                        last_offset, chars.size());
}

void ColumnString::updateHashWithValue(size_t n, SipHash & hash) const
{
    size_t string_size = sizeAt(n);
    size_t offset = offsetAt(n);
    /// For compatibility, which is required in certain aggregate function states.
    size_t size_used_in_hash = string_size + 1;

    hash.update(size_used_in_hash);
    hash.update(reinterpret_cast<const char *>(&chars[offset]), string_size);
    /// This is for compatibility
    hash.update(UInt8(0));
}

void ColumnString::updateHashWithValueRange(size_t begin, size_t end, SipHash & hash) const
{
    size_t chars_begin = offsetAt(begin);
    size_t chars_end = offsetAt(end);
    hash.update(reinterpret_cast<const char *>(&chars[chars_begin]), chars_end - chars_begin);
    /// Relative offsets so equal data hashes equally regardless of position (insert deduplication).
    for (size_t i = begin; i < end; ++i)
    {
        UInt64 relative_offset = offsets[i] - chars_begin;
        hash.update(relative_offset);
    }
}

void ColumnString::updateHashFast(SipHash & hash) const
{
    hash.update(reinterpret_cast<const char *>(offsets.data()), offsets.size() * sizeof(offsets[0]));
    hash.update(reinterpret_cast<const char *>(chars.data()), chars.size() * sizeof(chars[0]));
}

ColumnPtr ColumnString::createSizeSubcolumn() const
{
    MutableColumnPtr column_sizes = ColumnUInt64::create();
    size_t rows = offsets.size();
    if (rows == 0)
        return column_sizes;

    auto & sizes_data = assert_cast<ColumnUInt64 &>(*column_sizes).getData();
    sizes_data.resize(rows);

    IColumn::Offset prev_offset = 0;
    for (size_t i = 0; i < rows; ++i)
    {
        auto current_offset = offsets[i];
        sizes_data[i] = current_offset - prev_offset;
        prev_offset = current_offset;
    }

    return column_sizes;
}

bool ColumnString::hasOnlyTypeDefaults() const
{
    return chars.empty();
}

ColumnPtr ColumnString::createWithOffsets(
    OffsetsView positions, const ColumnConst & column_with_default_value, size_t total_rows, size_t shift) const
{
    const size_t num_values = positions.size();
    if (num_values + shift != size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Incompatible sizes of offsets ({}), shift ({}) and size of column {}", num_values, shift, size());

    if (num_values > total_rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "{} non-default values do not fit into {} rows", num_values, total_rows);

    const auto & default_column = assert_cast<const ColumnString &>(column_with_default_value.getDataColumn());
    const size_t default_size = default_column.sizeAt(0);
    const UInt8 * default_data = &default_column.chars[default_column.offsetAt(0)];

    const size_t values_begin = offsetAt(shift);
    const size_t values_bytes = chars.size() - values_begin;

    auto res = ColumnString::create();
    res->chars.resize(values_bytes + default_size * (total_rows - num_values));
    res->offsets.resize(total_rows);

    UInt8 * res_chars = res->chars.data();
    Offset * res_offsets = res->offsets.data();
    size_t row = 0;
    size_t res_size = 0;

    /// The writes below go through raw pointers, so every position is checked before it is used.
    auto check_position = [&](size_t position, size_t next_row)
    {
        if (position < next_row || position >= total_rows) [[unlikely]]
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Offset of a non-default value {} is out of range [{}, {})", position, next_row, total_rows);
    };

    if (default_size == 0)
    {
        /// Defaults add no bytes, so the values keep their relative offsets.
        if (values_bytes)
            memcpy(res_chars, &chars[values_begin], values_bytes);

        for (size_t i = 0; i < num_values; ++i)
        {
            const size_t position = positions[i];
            check_position(position, row);
            std::fill(res_offsets + row, res_offsets + position, res_size);
            res_size = offsets[i + shift] - values_begin;
            res_offsets[position] = res_size;
            row = position + 1;
        }
        std::fill(res_offsets + row, res_offsets + total_rows, res_size);
    }
    else
    {
        auto insert_defaults = [&](size_t end)
        {
            for (; row < end; ++row)
            {
                memcpySmallAllowReadWriteOverflow15(res_chars + res_size, default_data, default_size);
                res_size += default_size;
                res_offsets[row] = res_size;
            }
        };

        for (size_t i = 0; i < num_values; ++i)
        {
            const size_t position = positions[i];
            check_position(position, row);
            insert_defaults(position);
            const size_t value_size = sizeAt(i + shift);
            memcpySmallAllowReadWriteOverflow15(res_chars + res_size, &chars[offsetAt(i + shift)], value_size);
            res_size += value_size;
            res_offsets[position] = res_size;
            row = position + 1;
        }
        insert_defaults(total_rows);
    }

    chassert(res_size == res->chars.size());
    return res;
}

/// Byte-comparable encoding: 0x00 → [0x00, 0x01]; terminated with [0x00, 0x00].
/// Uses memchr+append fast path: no-NUL strings are copied in one append call.
void ColumnString::serializeAsComparable(size_t n, String & out) const
{
    const size_t string_size = sizeAt(n);
    const auto string_offset = offsetAt(n);
    const char * src = reinterpret_cast<const char *>(&chars[string_offset]);
    const char * const end = src + string_size;

    out.reserve(out.size() + string_size + 2);

    const char * p = static_cast<const char *>(std::memchr(src, '\0', string_size));
    if (p == nullptr)
    {
        out.append(src, string_size);
    }
    else
    {
        const char * cursor = src;
        do
        {
            out.append(cursor, p - cursor);
            out.append("\0\x01", 2);
            cursor = p + 1;
            p = static_cast<const char *>(std::memchr(cursor, '\0', end - cursor));
        }
        while (p != nullptr);
        out.append(cursor, end - cursor);
    }

    out.append("\0\x00", 2);
}

void ColumnString::batchSerializeAsComparable(
    size_t num_rows,
    VectorWithMemoryTracking<String> & out,
    const IColumn::Permutation * permutation,
    const UInt8 * null_map) const
{
    batchSerializeAsComparableImpl(
        num_rows, out, permutation, null_map,
        [this](size_t src, String & dst) { serializeAsComparable(src, dst); });
}

ColumnPlanes ColumnString::getPlanes() const
{
    return ColumnPlanes(ColumnPlanes::Shape::String, offsets.data(), chars.data());
}
}
