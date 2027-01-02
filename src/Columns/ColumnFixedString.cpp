#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnCompressed.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnMemoryHolder.h>
#include <Columns/findEqualRangeEndAssumeSorted.h>
#include <Columns/findEqualRangeEndOfValuesAssumeSorted.h>

#include <IO/WriteHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <Common/HashTable/Hash.h>
#include <Common/HashTable/StringHashSet.h>
#include <Common/SipHash.h>
#include <Common/assert_cast.h>
#include <base/memcmpSmall.h>
#include <Common/memcpySmall.h>
#include <base/arithmeticOverflow.h>

#if USE_EMBEDDED_COMPILER
#    include <llvm/IR/Function.h>
#    include <llvm/IR/IRBuilder.h>
#    include <llvm/IR/Module.h>
#endif


namespace DB
{

namespace ErrorCodes
{
    extern const int TOO_LARGE_STRING_SIZE;
    extern const int SIZE_OF_FIXED_STRING_DOESNT_MATCH;
    extern const int SIZES_OF_COLUMNS_DOESNT_MATCH;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// Returns `n * num_elements` - the number of bytes occupied by `num_elements` values of `FixedString(n)`.
/// The number of elements may come from array sizes (e.g. in `replicate` for `ARRAY JOIN`), which can be
/// arbitrarily large without allocating memory, so the multiplication must not silently wrap around.
size_t fixedStringBytes(size_t n, size_t num_elements)
{
    size_t res = 0;
    if (common::mulOverflow(n, num_elements, res))
        throw Exception(
            ErrorCodes::TOO_LARGE_STRING_SIZE,
            "Too large size of FixedString column: {} elements of size {}",
            num_elements, n);
    return res;
}

}


void ColumnFixedString::resize(size_t size)
{
    chars.resize(fixedStringBytes(n, size));
}

MutableColumnPtr ColumnFixedString::cloneResized(size_t size) const
{
    MutableColumnPtr new_col_holder = ColumnFixedString::create(n);

    if (size > 0)
    {
        auto & new_col = assert_cast<ColumnFixedString &>(*new_col_holder);
        new_col.chars.resize_exact(fixedStringBytes(n, size));

        size_t count = std::min(this->size(), size);
        memcpy(new_col.chars.data(), chars.data(), count * n * sizeof(chars[0]));

        if (size > count)
            memset(&(new_col.chars[count * n]), '\0', (size - count) * n);
    }

    return new_col_holder;
}

void ColumnFixedString::getValueNameImpl(WriteBufferFromOwnString & name_buf, size_t index, const Options &options) const
{
    if (options.notFull(name_buf))
        writeQuoted(std::string_view{reinterpret_cast<const char *>(&chars[n * index]), n}, name_buf);
}


bool ColumnFixedString::isDefaultAt(size_t index) const
{
    chassert(index < size());
    return memoryIsZero(chars.data() + index * n, 0, n);
}

void ColumnFixedString::insert(const Field & x)
{
    const String & s = x.safeGet<String>();
    insertData(s.data(), s.size());
}

bool ColumnFixedString::tryInsert(const Field & x)
{
    if (x.getType() != Field::Types::Which::String)
        return false;
    const String & s = x.safeGet<String>();
    if (s.size() > n)
        return false;
    insertData(s.data(), s.size());
    return true;
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnFixedString::insertFrom(const IColumn & src_, size_t index)
#else
void ColumnFixedString::doInsertFrom(const IColumn & src_, size_t index)
#endif
{
    const ColumnFixedString & src = assert_cast<const ColumnFixedString &>(src_);

    if (n != src.getN())
        throw Exception(ErrorCodes::SIZE_OF_FIXED_STRING_DOESNT_MATCH, "Size of FixedString doesn't match");

    size_t old_size = chars.size();
    chars.resize(old_size + n);
    memcpySmallAllowReadWriteOverflow15(chars.data() + old_size, &src.chars[n * index], n);
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnFixedString::insertManyFrom(const IColumn & src, size_t position, size_t length)
#else
void ColumnFixedString::doInsertManyFrom(const IColumn & src, size_t position, size_t length)
#endif
{
    const ColumnFixedString & src_concrete = assert_cast<const ColumnFixedString &>(src);
    if (n != src_concrete.getN())
        throw Exception(ErrorCodes::SIZE_OF_FIXED_STRING_DOESNT_MATCH, "Size of FixedString doesn't match");

    const size_t old_size = chars.size();
    size_t new_size = 0;
    if (common::addOverflow(old_size, fixedStringBytes(n, length), new_size))
        throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Too large size of FixedString column");
    chars.resize(new_size);

    for (size_t offset = old_size; offset < new_size; offset += n)
        memcpySmallAllowReadWriteOverflow15(&chars[offset], &src_concrete.chars[n * position], n);
}

void ColumnFixedString::insertData(const char * pos, size_t length)
{
    if (length > n)
        throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Too large string for FixedString column");

    size_t old_size = chars.size();
    chars.resize(old_size + n);
    memcpy(chars.data() + old_size, pos, length);
    memset(chars.data() + old_size + length, 0, n - length);
}

void ColumnFixedString::deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings *)
{
    size_t old_size = chars.size();
    chars.resize(old_size + n);
    in.readStrict(reinterpret_cast<char *>(chars.data() + old_size), n);
}

void ColumnFixedString::updateHashWithValue(size_t index, SipHash & hash) const
{
    hash.update(reinterpret_cast<const char *>(&chars[n * index]), n);
}

void ColumnFixedString::updateHashWithValueRange(size_t begin, size_t end, SipHash & hash) const
{
    hash.update(reinterpret_cast<const char *>(&chars[n * begin]), n * (end - begin));
}

void ColumnFixedString::computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const
{
    /// The per-row hash seeds with `WEAK_HASH32_INITIAL_VALUE` (mixing the width in, so rows of
    /// different widths never collide) and combines the finalized hash via `combineWeakHash32`.
    /// CRC32C is a hardware dependency chain with no packed form, so a plain scalar loop is used.
    /// See IColumn::computeHashInto.
    const UInt8 * pos = chars.data() + row_begin * n;
    for (size_t row = row_begin; row < row_end; ++row)
    {
        const UInt32 h = ::updateWeakHash32(pos, n, WEAK_HASH32_INITIAL_VALUE);
        UInt32 & out = hash_out[row - row_begin];
        out = initial ? h : combineWeakHash32(h, out);
        pos += n;
    }
}

void ColumnFixedString::updateHashFast(SipHash & hash) const
{
    hash.update(n);
    hash.update(reinterpret_cast<const char *>(chars.data()), size() * n);
}

#if USE_EMBEDDED_COMPILER
bool ColumnFixedString::isComparatorCompilable() const { return true; }
llvm::Value * ColumnFixedString::compileComparator(llvm::IRBuilderBase & b, llvm::Value * lhs, llvm::Value * rhs, llvm::Value * /*nan_direction_hint*/) const
{
    llvm::Value * lhs_chars_ptr = b.CreateExtractValue(lhs, {0});
    llvm::Value * lhs_row_index = b.CreateExtractValue(lhs, {1});
    llvm::Value * rhs_chars_ptr = b.CreateExtractValue(rhs, {0});
    llvm::Value * rhs_row_index = b.CreateExtractValue(rhs, {1});

    auto * size_type = b.getInt64Ty();
    auto * n_value = llvm::ConstantInt::get(size_type, n);

    auto * lhs_current_ptr = b.CreateInBoundsGEP(b.getInt8Ty(), lhs_chars_ptr, b.CreateMul(lhs_row_index, n_value));
    auto * rhs_current_ptr = b.CreateInBoundsGEP(b.getInt8Ty(), rhs_chars_ptr, b.CreateMul(rhs_row_index, n_value));

    llvm::Module * module = b.GetInsertBlock()->getModule();
    auto * memcmp_func_type = llvm::FunctionType::get(b.getInt32Ty(),
        {lhs_current_ptr->getType(), n_value->getType(), rhs_current_ptr->getType(), n_value->getType()}, false);
    llvm::Function * memcmp_func = llvm::dyn_cast<llvm::Function>(
        module->getOrInsertFunction("memcmpSmallCharsAllowOverflow15", memcmp_func_type).getCallee()
    );
    auto * compare_result = b.CreateCall(memcmp_func, {lhs_current_ptr, n_value, rhs_current_ptr, n_value});

    /// memcmpSmallAllowOverflow15 returns -1/0/1, so truncating i32 to i8 is safe
    return b.CreateTrunc(compare_result, b.getInt8Ty());
}
#endif

struct ColumnFixedString::ComparatorBase
{
    const ColumnFixedString & parent;

    explicit ComparatorBase(const ColumnFixedString & parent_)
        : parent(parent_)
    {
    }

    [[nodiscard]] ALWAYS_INLINE int compare(size_t lhs, size_t rhs) const
    {
        int res = memcmpSmallAllowOverflow15(parent.chars.data() + lhs * parent.n, parent.chars.data() + rhs * parent.n, parent.n);

        return res;
    }
};

void ColumnFixedString::getPermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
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

size_t ColumnFixedString::getEqualRangeEndAssumeSorted(size_t begin, size_t end, int /*nan_direction_hint*/) const
{
    switch (n)
    {
        case 1:
            return findEqualRangeEndOfValuesAssumeSorted<UInt8>(chars.data(), begin, end);
        case 2:
            return findEqualRangeEndOfValuesAssumeSorted<UInt16>(chars.data(), begin, end);
        case 4:
            return findEqualRangeEndOfValuesAssumeSorted<UInt32>(chars.data(), begin, end);
        case 8:
            return findEqualRangeEndOfValuesAssumeSorted<UInt64>(chars.data(), begin, end);
        case 16:
            return findEqualRangeEndOfValuesAssumeSorted<UInt128>(chars.data(), begin, end);
        case 32:
            return findEqualRangeEndOfValuesAssumeSorted<UInt256>(chars.data(), begin, end);
        case 64:
            return findEqualRangeEndOfValuesAssumeSorted<UInt512>(chars.data(), begin, end);
        default:
            break;
    }

    if (begin >= end)
        return begin;

    const UInt8 * ref = chars.data() + begin * n;
    auto equals = [&](size_t i) { return memequalSmallAllowOverflow15(chars.data() + i * n, n, ref, n); };

    /// A fixed-size comparison is cheap, so use a longer linear probe (the default is 8).
    static constexpr size_t linear_probe = 16;
    return findEqualRangeEndAssumeSorted(begin, end, linear_probe, equals);
}

Int64 ColumnFixedString::compareTrackAt(size_t p1, size_t p2, const IColumn & rhs_, int /*nan_direction_hint*/) const
{
    const ColumnFixedString & rhs = assert_cast<const ColumnFixedString &>(rhs_);
    chassert(this->n == rhs.n);

    const UInt8 * lhs_data = chars.data();
    const UInt8 * rhs_data = rhs.chars.data();
    const UInt8 * lhs_value = lhs_data + p1 * n;
    const UInt8 * rhs_value = rhs_data + p2 * n;
    static constexpr size_t linear_probe = 16;

    return compareTrackAtImpl(
        memcmpSmallAllowOverflow15(lhs_value, rhs_value, n),
        p1, p2, size(), rhs.size(), linear_probe,
        [&](size_t row) { return memcmpSmallAllowOverflow15(lhs_data + row * n, rhs_value, n) < 0; },
        [&](size_t row) { return memcmpSmallAllowOverflow15(lhs_value, rhs_data + row * n, n) > 0; });
}

void ColumnFixedString::updatePermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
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

size_t ColumnFixedString::estimateCardinalityInPermutedRange(PermutationView permutation, const EqualRange & equal_range) const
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

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnFixedString::insertRangeFrom(const IColumn & src, size_t start, size_t length)
#else
void ColumnFixedString::doInsertRangeFrom(const IColumn & src, size_t start, size_t length)
#endif
{
    const ColumnFixedString & src_concrete = assert_cast<const ColumnFixedString &>(src);
    chassert(this->n == src_concrete.n);

    if (start > src_concrete.size() || length > src_concrete.size() - start)
        throwInsertRangeFromOutOfBound("ColumnFixedString", start, length, src_concrete.size());

    size_t old_size = chars.size();
    chars.resize(old_size + length * n);
    memcpy(chars.data() + old_size, &src_concrete.chars[start * n], length * n);
}

void ColumnFixedString::insertRangesFrom(std::span<const SourceRange> ranges)
{
    size_t num_rows = 0;
    for (const auto & range : ranges)
        num_rows += range.length;

    const size_t old_size = chars.size();
    chars.resize(old_size + num_rows * n);
    UInt8 * dst = chars.data() + old_size;
    for (const auto & range : ranges)
    {
        const ColumnFixedString & src = assert_cast<const ColumnFixedString &>(*range.column);
        chassert(src.n == n && range.start + range.length <= src.size());

        const UInt8 * src_data = src.chars.data() + range.start * n;
        if (range.length == 1)
            memcpySmallAllowReadWriteOverflow15(dst, src_data, n);
        else
            memcpy(dst, src_data, range.length * n);
        dst += range.length * n;
    }
}

void ColumnFixedString::insertFromEither(
    const IColumn & src_true_, bool src_true_is_const, const IColumn & src_false_, bool src_false_is_const, IColumn::FilterView condition)
{
    const ColumnFixedString & src_true = assert_cast<const ColumnFixedString &>(src_true_);
    const ColumnFixedString & src_false = assert_cast<const ColumnFixedString &>(src_false_);

    if (n != src_true.getN() || n != src_false.getN())
        throw Exception(ErrorCodes::SIZE_OF_FIXED_STRING_DOESNT_MATCH, "Size of FixedString doesn't match");

    const size_t rows = condition.size();
    const size_t old_size = chars.size();
    chars.resize(old_size + rows * n);

    UInt8 * out = chars.data() + old_size;
    const UInt8 * true_data = src_true.chars.data();
    const UInt8 * false_data = src_false.chars.data();
    const size_t true_step = src_true_is_const ? 0 : n;
    const size_t false_step = src_false_is_const ? 0 : n;
    const UInt8 * condition_data = condition.data();

    /// The writes overflow into the next values, which are written later, and into the padding of `chars`.
    for (size_t i = 0; i < rows; ++i)
    {
        const UInt8 * value_true = true_data + i * true_step;
        const UInt8 * value_false = false_data + i * false_step;
        memcpySmallAllowReadWriteOverflow15(out + i * n, condition_data[i] ? value_true : value_false, n);
    }
}

ColumnPtr ColumnFixedString::filter(IColumn::FilterView filt, ssize_t result_size_hint) const
{
    size_t col_size = size();
    if (col_size != filt.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of filter ({}) doesn't match size of column ({})", filt.size(), col_size);

    auto res = ColumnFixedString::create(n);

    if (result_size_hint)
        res->chars.reserve_exact(result_size_hint > 0 ? result_size_hint * n : chars.size());

    const UInt8 * filt_pos = filt.data();
    const UInt8 * filt_end = filt_pos + col_size;
    const UInt8 * data_pos = chars.data();

    /** A slightly more optimized version.
        * Based on the assumption that often pieces of consecutive values
        *  completely pass or do not pass the filter.
        * Therefore, we will optimistically check the parts of `SIMD_BYTES` values.
        */
    static constexpr size_t SIMD_BYTES = 64;
    const UInt8 * filt_end_aligned = filt_pos + col_size / SIMD_BYTES * SIMD_BYTES;
    const size_t chars_per_simd_elements = SIMD_BYTES * n;

    while (filt_pos < filt_end_aligned)
    {
        uint64_t mask = bytes64MaskToBits64Mask(filt_pos);

        if (0xffffffffffffffff == mask)
        {
            res->chars.insert(data_pos, data_pos + chars_per_simd_elements);
        }
        else
        {
            size_t res_chars_size = res->chars.size();
            while (mask)
            {
                size_t index = std::countr_zero(mask);
                res->chars.resize(res_chars_size + n);
                memcpySmallAllowReadWriteOverflow15(&res->chars[res_chars_size], data_pos + index * n, n);
                res_chars_size += n;
                mask = mask & (mask - 1);
            }
        }
        data_pos += chars_per_simd_elements;
        filt_pos += SIMD_BYTES;
    }

    size_t res_chars_size = res->chars.size();
    while (filt_pos < filt_end)
    {
        if (*filt_pos)
        {
            res->chars.resize(res_chars_size + n);
            memcpySmallAllowReadWriteOverflow15(&res->chars[res_chars_size], data_pos, n);
            res_chars_size += n;
        }

        ++filt_pos;
        data_pos += n;
    }

    return res;
}

void ColumnFixedString::filter(IColumn::FilterView filt)
{
    size_t col_size = size();
    if (col_size != filt.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of filter ({}) doesn't match size of column ({})", filt.size(), col_size);

    /// The bytes are moved in place, so they must not be in the memory of another column (see `slice`).
    chars.makeOwned();

    const UInt8 * filt_pos = filt.data();
    const UInt8 * filt_end = filt_pos + col_size;
    const auto * data_pos = chars.data();
    auto * res_data_pos = chars.data();
    size_t res_chars_size = 0;

    /** A slightly more optimized version.
        * Based on the assumption that often pieces of consecutive values
        *  completely pass or do not pass the filter.
        * Therefore, we will optimistically check the parts of `SIMD_BYTES` values.
        */
    static constexpr size_t SIMD_BYTES = 64;
    const UInt8 * filt_end_aligned = filt_pos + col_size / SIMD_BYTES * SIMD_BYTES;
    const size_t chars_per_simd_elements = SIMD_BYTES * n;

    while (filt_pos < filt_end_aligned)
    {
        uint64_t mask = bytes64MaskToBits64Mask(filt_pos);

        if (0xffffffffffffffff == mask)
        {
            memmove(res_data_pos + res_chars_size, data_pos, chars_per_simd_elements);
            res_chars_size += chars_per_simd_elements;
        }
        else
        {
            while (mask)
            {
                size_t index = std::countr_zero(mask);
                memmove(res_data_pos + res_chars_size, data_pos + index * n, n);
                res_chars_size += n;
                mask = mask & (mask - 1);
            }
        }
        data_pos += chars_per_simd_elements;
        filt_pos += SIMD_BYTES;
    }

    while (filt_pos < filt_end)
    {
        if (*filt_pos)
        {
            memmove(res_data_pos + res_chars_size, data_pos, n);
            res_chars_size += n;
        }

        ++filt_pos;
        data_pos += n;
    }

    chars.resize_assume_reserved(res_chars_size);
}

void ColumnFixedString::expand(IColumn::FilterView mask, bool inverted)
{
    if (mask.size() < size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mask size should be no less than data size.");

    ssize_t index = static_cast<ssize_t>(mask.size()) - 1;
    ssize_t from = static_cast<ssize_t>(size()) - 1;
    /// The bytes are moved in place.
    chars.makeOwned();
    chars.resize_fill(mask.size() * n);
    while (index >= 0)
    {
        if (!!mask[index] ^ inverted)
        {
            if (from < 0)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Too many bytes in mask");

            memcpy(&chars[index * n], &chars[from * n], n);
            --from;
        }
        else
            memset(&chars[index * n], 0, n);

        --index;
    }

    if (from != -1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Not enough bytes in mask");
}

ColumnPtr ColumnFixedString::permute(PermutationView perm, size_t limit) const
{
    return permuteImpl(*this, perm, limit);
}


ColumnPtr ColumnFixedString::index(const IColumn & indexes, size_t limit) const
{
    return selectIndexImpl(*this, indexes, limit);
}


template <typename Type>
ColumnPtr ColumnFixedString::indexImpl(PaddedSpan<const Type> indexes, size_t limit) const
{
    chassert(limit <= indexes.size());
    if (limit == 0)
        return ColumnFixedString::create(n);

    auto res = ColumnFixedString::create(n);

    Chars & res_chars = res->chars;

    res_chars.resize(n * limit);

    size_t offset = 0;
    for (size_t i = 0; i < limit; ++i, offset += n)
        memcpySmallAllowReadWriteOverflow15(&res_chars[offset], &chars[indexes[i] * n], n);

    return res;
}

ColumnPtr ColumnFixedString::replicate(OffsetsView offsets) const
{
    size_t col_size = size();
    if (col_size != offsets.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of offsets doesn't match size of column.");

    auto res = ColumnFixedString::create(n);

    if (col_size == 0 || offsets.back() == 0)
        return res;

    Chars & res_chars = res->chars;
    res_chars.resize_exact(fixedStringBytes(n, offsets.back()));

    Offset curr_offset = 0;
    for (size_t i = 0; i < col_size; ++i)
        for (size_t next_offset = offsets[i]; curr_offset < next_offset; ++curr_offset)
            memcpySmallAllowReadWriteOverflow15(&res->chars[curr_offset * n], &chars[i * n], n);

    return res;
}

void ColumnFixedString::getExtremes(Field & min, Field & max, size_t start, size_t end) const
{
    min = String();
    max = String();

    if (start >= end)
        return;

    size_t min_idx = start;
    size_t max_idx = start;

    auto cmp_less = ComparatorAscendingUnstable(*this);
    for (size_t i = start + 1; i < end; ++i)
    {
        if (cmp_less(i, min_idx))
            min_idx = i;
        else if (cmp_less(max_idx, i))
            max_idx = i;
    }

    get(min_idx, min);
    get(max_idx, max);
}

ColumnPtr ColumnFixedString::compress(bool force_compression) const
{
    size_t source_size = chars.size();

    /// Don't compress small blocks.
    if (source_size < 4096) /// A wild guess.
        return ColumnCompressed::wrap(this->getPtr());

    auto compressed = ColumnCompressed::compressBuffer(chars.data(), source_size, force_compression);

    if (!compressed)
        return ColumnCompressed::wrap(this->getPtr());

    const size_t column_size = size();
    const size_t compressed_size = compressed->size();
    return ColumnCompressed::create(column_size, compressed_size,
        [my_compressed = std::move(compressed), column_size, my_n = n]
        {
            size_t chars_size = my_n * column_size;
            auto res = ColumnFixedString::create(my_n);
            res->getChars().reserve(chars_size + ColumnCompressed::decompress_padding_bytes);
            res->getChars().resize(chars_size);
            ColumnCompressed::decompressBuffer(
                my_compressed->data(), res->getChars().data(), my_compressed->size(), chars_size);
            return res;
        });
}

void ColumnFixedString::updateAt(const IColumn & src, size_t dst_pos, size_t src_pos)
{
    const auto & src_fixed = assert_cast<const ColumnFixedString &>(src);
    if (n != src_fixed.getN())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Size of FixedString doesn't match");

    /// Before the bytes of the source are located: the source can be this column.
    chars.makeOwned();
    memcpy(chars.data() + dst_pos * n, src_fixed.chars.data() + src_pos * n, n);
}

ColumnPtr ColumnFixedString::sliceImpl(size_t start, size_t length, const IColumn & owner) const
{
    size_t rows = size();
    if (start > rows || length > rows - start)
        throwSliceOutOfBound("ColumnFixedString", start, length, rows);

    if (start == 0 && length == rows && &owner == this)
        return getPtr();

    auto res = ColumnFixedString::create(n);
    borrowRangeOfColumnArray(res->chars, chars, start * n, length * n, owner);
    return res;
}

std::span<char> ColumnFixedString::insertRawUninitialized(size_t count)
{
    size_t start = chars.size();
    chars.resize(start + count * n);
    return {reinterpret_cast<char *>(chars.data() + start), count * n};
}

bool ColumnFixedString::hasOnlyTypeDefaults() const
{
    return memoryIsZero(chars.data(), 0, chars.size());
}

ColumnPtr ColumnFixedString::createWithOffsets(OffsetsView offsets, const ColumnConst & column_with_default_value, size_t total_rows, size_t shift) const
{
    if (offsets.size() + shift != size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Incompatible sizes of offsets ({}), shift ({}) and size of column {}", offsets.size(), shift, size());

    const auto & default_column = assert_cast<const ColumnFixedString &>(column_with_default_value.getDataColumn());
    if (default_column.getN() != n)
        throw Exception(ErrorCodes::SIZE_OF_FIXED_STRING_DOESNT_MATCH, "Size of FixedString doesn't match");

    const size_t total_bytes = fixedStringBytes(n, total_rows);
    auto res = ColumnFixedString::create(n);
    auto & res_chars = res->getChars();
    res_chars.reserve_exact(total_bytes);

    if (default_column.isDefaultAt(0))
    {
        res_chars.resize_fill(total_bytes);
    }
    else
    {
        res_chars.resize(total_bytes);
        for (size_t pos = 0; pos < res_chars.size(); pos += n)
            memcpySmallAllowReadWriteOverflow15(&res_chars[pos], default_column.chars.data(), n);
    }

    /// Plain memcpy: an overflowing copy would overwrite the following rows.
    for (size_t i = 0; i < offsets.size(); ++i)
    {
        const size_t position = offsets[i];
        if (position >= total_rows) [[unlikely]]
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Offset of a non-default value {} is out of range [0, {})", position, total_rows);
        memcpy(&res_chars[position * n], &chars[(i + shift) * n], n);
    }

    return res;
}

void ColumnFixedString::serializeAsComparable(size_t row, String & out) const
{
    out.append(reinterpret_cast<const char *>(&chars[row * n]), n);
}

void ColumnFixedString::batchSerializeAsComparable(
    size_t num_rows,
    VectorWithMemoryTracking<String> & out,
    const IColumn::Permutation * permutation,
    const UInt8 * null_map) const
{
    batchSerializeAsComparableImpl(
        num_rows, out, permutation, null_map,
        [this](size_t src, String & dst)
        { dst.append(reinterpret_cast<const char *>(&chars[src * n]), n); });
}

}
