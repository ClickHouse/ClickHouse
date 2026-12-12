#include <algorithm>
#include <iterator>

#include <Common/Arena.h>
#include <Common/HashTable/Hash.h>
#include <Common/HashTable/StringHashSet.h>
#include <Common/SipHash.h>
#include <Common/assert_cast.h>
#include <Columns/ColumnNullable.h>
#include <Columns/IColumnImpl.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnCompressed.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/MaskOperations.h>
#include <Columns/findEqualRangeEndAssumeSorted.h>
#include <DataTypes/DataTypeNullable.h>
#include <IO/Operators.h>

#if USE_EMBEDDED_COMPILER
#include <DataTypes/Native.h>
#include <llvm/IR/IRBuilder.h>
#endif


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int ILLEGAL_COLUMN;
    extern const int NOT_IMPLEMENTED;
    extern const int BAD_ARGUMENTS;
}


ColumnNullable::ColumnNullable(MutableColumnPtr && nested_column_, MutableColumnPtr && null_map_)
    : nested_column(std::move(nested_column_)), null_map(std::move(null_map_))
{
    /// ColumnNullable cannot have constant nested column. But constant argument could be passed. Materialize it.
    /// Use the const `ColumnPtr` accessors (`getNestedColumnPtr`, `getNullMapColumnPtr`) so we go through
    /// `immutable_ptr::operator->`/`operator*` rather than the `WrappedPtr`'s mutable accessors. The latter
    /// call `assumeMutableRef`, which now `chassert(use_count() == 1)`. When this constructor is reached via
    /// `ColumnNullable::create(const ColumnPtr &, const ColumnPtr &)`, the caller still holds an immutable
    /// reference to the underlying column, so `use_count()` is at least 2 and the assertion would fire.
    nested_column = getNestedColumnPtr()->convertToFullColumnIfConst();

    if (!getNestedColumnPtr()->canBeInsideNullable())
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "{} cannot be inside Nullable column", getNestedColumnPtr()->getName());

    if (isColumnConst(*getNullMapColumnPtr()))
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "ColumnNullable cannot have constant null map");
}

std::string_view ColumnNullable::getDataAt(size_t n) const
{
    if (!isNullAt(n))
        return getNestedColumn().getDataAt(n);

    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method getDataAt is not supported for {} in case if value is NULL", getName());
}

void ColumnNullable::updateHashWithValue(size_t n, SipHash & hash) const
{
    const auto & arr = getNullMapData();
    hash.update(arr[n]);
    if (arr[n] == 0)
        getNestedColumn().updateHashWithValue(n, hash);
}

void ColumnNullable::updateHashWithValueRange(size_t begin, size_t end, SipHash & hash) const
{
    const auto & arr = getNullMapData();
    getNestedColumn().updateHashWithValueRange(begin, end, hash);
    hash.update(reinterpret_cast<const char *>(&arr[begin]), (end - begin) * sizeof(arr[0]));
}

void ColumnNullable::computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const
{
    /// A NULL row must hash to a fixed value, independent of the bytes that happen to sit in the
    /// nested column for that row, so two SQL-equal NULL keys route identically. The nested hash of
    /// null rows is replaced with `WEAK_HASH32_INITIAL_VALUE`. See IColumn::computeHashInto.
    const UInt8 * null_map_data = getNullMapData().data() + row_begin;
    const size_t n = row_end - row_begin;

    if (initial)
    {
        nested_column->computeHashInto(row_begin, row_end, hash_out, /*initial=*/true);
        for (size_t i = 0; i < n; ++i)
            if (null_map_data[i])
                hash_out[i] = WEAK_HASH32_INITIAL_VALUE;
        return;
    }

    /// Non-initial: `hash_out` holds the prior key columns' hash, so the nested hash is produced
    /// into a transient scratch buffer, null-selected, then combined into `hash_out`.
    PaddedPODArray<UInt32> nested_hash(n);
    nested_column->computeHashInto(row_begin, row_end, nested_hash.data(), /*initial=*/true);
    for (size_t i = 0; i < n; ++i)
    {
        const UInt32 base = null_map_data[i] ? WEAK_HASH32_INITIAL_VALUE : nested_hash[i];
        hash_out[i] = combineWeakHash32(base, hash_out[i]);
    }
}

void ColumnNullable::updateHashFast(SipHash & hash) const
{
    null_map->updateHashFast(hash);
    nested_column->updateHashFast(hash);
}

ColumnPtr ColumnNullable::sliceImpl(size_t start, size_t length, const IColumn & owner) const
{
    if (start == 0 && length == size() && &owner == this)
        return getPtr();

    /// The null map goes first: it is a plain array of numbers, so it checks the range.
    ColumnPtr res_null_map = null_map->sliceImpl(start, length, owner);
    return ColumnNullable::create(nested_column->sliceImpl(start, length, owner), res_null_map);
}

MutableColumnPtr ColumnNullable::cloneResized(size_t new_size) const
{
    MutableColumnPtr new_nested_col = getNestedColumn().cloneResized(new_size);
    auto new_null_map = ColumnUInt8::create(new_size);

    if (new_size > 0)
    {
        new_null_map->getData().resize_exact(new_size);

        size_t count = std::min(size(), new_size);
        memcpy(new_null_map->getData().data(), getNullMapData().data(), count * sizeof(getNullMapData()[0]));

        /// If resizing to bigger one, set all new values to NULLs.
        if (new_size > count)
            memset(&new_null_map->getData()[count], 1, new_size - count);
    }

    return ColumnNullable::create(std::move(new_nested_col), std::move(new_null_map));
}


Field ColumnNullable::operator[](size_t n) const
{
    return isNullAt(n) ? Null() : getNestedColumn()[n];
}


void ColumnNullable::get(size_t n, Field & res) const
{
    if (isNullAt(n))
        res = Null();
    else
        getNestedColumn().get(n, res);
}

void ColumnNullable::getValueNameImpl(WriteBufferFromOwnString & name_buf, size_t n, const Options & options) const
{
    if (isNullAt(n))
    {
        if (options.notFull(name_buf))
            name_buf << "NULL";
        return;
    }

    getNestedColumn().getValueNameImpl(name_buf, n, options);
}

Float64 ColumnNullable::getFloat64(size_t n) const
{
    if (isNullAt(n))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of {} at {} is NULL while calling method getFloat64", getName(), n);
    return getNestedColumn().getFloat64(n);
}

Float32 ColumnNullable::getFloat32(size_t n) const
{
    if (isNullAt(n))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of {} at {} is NULL while calling method getFloat32", getName(), n);
    return getNestedColumn().getFloat32(n);
}

UInt64 ColumnNullable::getUInt(size_t n) const
{
    if (isNullAt(n))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of {} at {} is NULL while calling method getUInt", getName(), n);
    return getNestedColumn().getUInt(n);
}

Int64 ColumnNullable::getInt(size_t n) const
{
    if (isNullAt(n))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of {} at {} is NULL while calling method getInt", getName(), n);
    return getNestedColumn().getInt(n);
}

void ColumnNullable::insertData(const char * pos, size_t length)
{
    if (pos == nullptr)
    {
        getNestedColumn().insertDefault();
        getNullMapData().push_back(true);
    }
    else
    {
        getNestedColumn().insertData(pos, length);
        getNullMapData().push_back(false);
    }
}

std::string_view ColumnNullable::serializeValueIntoArena(size_t n, Arena & arena, char const *& begin, const IColumn::SerializationSettings * settings) const
{
    const auto & arr = getNullMapData();

    /// First serialize the NULL map byte.
    auto * pos = arena.allocContinue(1, begin);
    *pos = arr[n];

    /// If the value is NULL, that's it.
    if (arr[n])
        return std::string_view(pos, 1);

    /// Now serialize the nested value. Note that it also uses allocContinue so that the memory range remains contiguous.
    auto nested_ref = getNestedColumn().serializeValueIntoArena(n, arena, begin, settings);

    /// serializeValueIntoArena may reallocate memory. Have to use ptr from nested_ref.data and move it back.
    return std::string_view(nested_ref.data() - 1, nested_ref.size() + 1);
}

char * ColumnNullable::serializeValueIntoMemory(size_t n, char * memory, const IColumn::SerializationSettings * settings) const
{
    const auto & arr = getNullMapData();

    *memory = arr[n];
    ++memory;

    if (arr[n])
        return memory;

    return getNestedColumn().serializeValueIntoMemory(n, memory, settings);
}

std::optional<size_t> ColumnNullable::getSerializedValueSize(size_t n, const IColumn::SerializationSettings * settings) const
{
    if (isNullAt(n))
        return 1; /// Just the null mask byte for NULL values.

    auto nested_size = getNestedColumn().getSerializedValueSize(n, settings);
    if (!nested_size)
        return std::nullopt;
    return 1 + *nested_size; /// +1 for null mask byte.
}

void ColumnNullable::deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings * settings)
{
    UInt8 val = 0;
    readBinaryLittleEndian<UInt8>(val, in);

    getNullMapData().push_back(val);

    if (val == 0)
        getNestedColumn().deserializeAndInsertFromArena(in, settings);
    else
        getNestedColumn().insertDefault();
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnNullable::insertRangeFrom(const IColumn & src, size_t start, size_t length)
#else
void ColumnNullable::doInsertRangeFrom(const IColumn & src, size_t start, size_t length)
#endif
{
    const ColumnNullable & nullable_col = assert_cast<const ColumnNullable &>(src);
    getNullMapColumn().insertRangeFrom(*nullable_col.null_map, start, length);
    getNestedColumn().insertRangeFrom(*nullable_col.nested_column, start, length);
}

void ColumnNullable::insert(const Field & x)
{
    if (x.isNull())
    {
        getNestedColumn().insertDefault();
        getNullMapData().push_back(true);
    }
    else
    {
        getNestedColumn().insert(x);
        getNullMapData().push_back(false);
    }
}

bool ColumnNullable::tryInsert(const Field & x)
{
    if (x.isNull())
    {
        getNestedColumn().insertDefault();
        getNullMapData().push_back(true);
        return true;
    }

    if (!getNestedColumn().tryInsert(x))
        return false;

    getNullMapData().push_back(false);
    return true;
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnNullable::insertFrom(const IColumn & src, size_t n)
#else
void ColumnNullable::doInsertFrom(const IColumn & src, size_t n)
#endif
{
    const ColumnNullable & src_concrete = assert_cast<const ColumnNullable &>(src);
    getNestedColumn().insertFrom(src_concrete.getNestedColumn(), n);
    const UInt8 is_null = src_concrete.getNullMapData()[n];
    getNullMapData().push_back(is_null);
}


#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnNullable::insertManyFrom(const IColumn & src, size_t position, size_t length)
#else
void ColumnNullable::doInsertManyFrom(const IColumn & src, size_t position, size_t length)
#endif
{
    const ColumnNullable & src_concrete = assert_cast<const ColumnNullable &>(src);
    getNestedColumn().insertManyFrom(src_concrete.getNestedColumn(), position, length);
    getNullMapColumn().insertManyFrom(src_concrete.getNullMapColumn(), position, length);
}

void ColumnNullable::insertFromNotNullable(const IColumn & src, size_t n)
{
    getNestedColumn().insertFrom(src, n);
    getNullMapData().push_back(false);
}

void ColumnNullable::insertRangeFromNotNullable(const IColumn & src, size_t start, size_t length)
{
    getNestedColumn().insertRangeFrom(src, start, length);
    getNullMapData().resize_fill(getNullMapData().size() + length);
}

void ColumnNullable::insertManyFromNotNullable(const IColumn & src, size_t position, size_t length)
{
    for (size_t i = 0; i < length; ++i)
        insertFromNotNullable(src, position);
}

void ColumnNullable::insertManyDefaults(size_t length)
{
    if (length == 0)
        return;

    /// Reserved first, so that filling the null map cannot throw.
    reserve(size() + length);
    auto & null_map_data = getNullMapData();
    try
    {
        getNestedColumn().insertManyDefaults(length);
    }
    catch (...)
    {
        /// Keep the null map in sync with the rows the nested column appended before throwing.
        null_map_data.resize_fill(getNestedColumn().size(), 1);
        throw;
    }
    null_map_data.resize_fill(null_map_data.size() + length, 1);
}

void ColumnNullable::popBack(size_t n)
{
    getNestedColumn().popBack(n);
    getNullMapColumn().popBack(n);
}

ColumnCheckpointPtr ColumnNullable::getCheckpoint() const
{
    return std::make_shared<ColumnCheckpointWithNested>(size(), nested_column->getCheckpoint());
}

void ColumnNullable::updateCheckpoint(ColumnCheckpoint & checkpoint) const
{
    checkpoint.size = size();
    nested_column->updateCheckpoint(*assert_cast<ColumnCheckpointWithNested &>(checkpoint).nested);
}

void ColumnNullable::rollback(const ColumnCheckpoint & checkpoint)
{
    getNullMapData().resize_assume_reserved(checkpoint.size);
    nested_column->rollback(*assert_cast<const ColumnCheckpointWithNested &>(checkpoint).nested);
}

ColumnPtr ColumnNullable::filter(FilterView filt, ssize_t result_size_hint) const
{
    ColumnPtr filtered_data = getNestedColumn().filter(filt, result_size_hint);
    ColumnPtr filtered_null_map = getNullMapColumn().filter(filt, result_size_hint);
    return ColumnNullable::create(filtered_data, filtered_null_map);
}

void ColumnNullable::filter(FilterView filt)
{
    getNestedColumn().filter(filt);
    getNullMapColumn().filter(filt);
}

void ColumnNullable::expand(IColumn::FilterView mask, bool inverted)
{
    nested_column->expand(mask, inverted);
    /// The null map is expanded in place, so it must not be in the memory of another column (see `slice`).
    getNullMapColumn().copyBorrowedMemory();
    /// Use 1 as default value so column will contain NULLs on rows where filter has 0.
    expandDataByMask<UInt8>(getNullMapData(), mask, inverted, 1);
}

ColumnPtr ColumnNullable::permute(PermutationView perm, size_t limit) const
{
    ColumnPtr permuted_data = getNestedColumn().permute(perm, limit);
    ColumnPtr permuted_null_map = getNullMapColumn().permute(perm, limit);
    return ColumnNullable::create(permuted_data, permuted_null_map);
}

ColumnPtr ColumnNullable::index(const IColumn & indexes, size_t limit) const
{
    ColumnPtr indexed_data = getNestedColumn().index(indexes, limit);
    ColumnPtr indexed_null_map = getNullMapColumn().index(indexes, limit);
    return ColumnNullable::create(indexed_data, indexed_null_map);
}

#if USE_EMBEDDED_COMPILER

bool ColumnNullable::isComparatorCompilable() const
{
    return nested_column->isComparatorCompilable();
}

llvm::Value * ColumnNullable::compileComparator(llvm::IRBuilderBase & builder, llvm::Value * lhs, llvm::Value * rhs,
                                            llvm::Value * nan_direction_hint) const
{
    llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);
    auto * head = b.GetInsertBlock();

    llvm::Value * lhs_unwrapped_value = b.CreateExtractValue(lhs, {0});
    llvm::Value * lhs_is_null_value = b.CreateExtractValue(lhs, {1});

    llvm::Value * rhs_unwrapped_value = b.CreateExtractValue(rhs, {0});
    llvm::Value * rhs_is_null_value = b.CreateExtractValue(rhs, {1});

    llvm::Value * lhs_or_rhs_are_null = b.CreateOr(lhs_is_null_value, rhs_is_null_value);

    auto * lhs_or_rhs_are_null_block = llvm::BasicBlock::Create(head->getContext(), "lhs_or_rhs_are_null_block", head->getParent());
    auto * lhs_rhs_are_not_null_block = llvm::BasicBlock::Create(head->getContext(), "lhs_and_rhs_are_not_null_block", head->getParent());
    auto * join_block = llvm::BasicBlock::Create(head->getContext(), "join_block", head->getParent());

    b.CreateCondBr(lhs_or_rhs_are_null, lhs_or_rhs_are_null_block, lhs_rhs_are_not_null_block);

    b.SetInsertPoint(lhs_or_rhs_are_null_block);
    auto * lhs_equals_rhs_result = llvm::ConstantInt::getSigned(b.getInt8Ty(), 0);
    llvm::Value * lhs_and_rhs_are_null = b.CreateAnd(lhs_is_null_value, rhs_is_null_value);
    llvm::Value * lhs_is_null_result = b.CreateSelect(lhs_is_null_value, nan_direction_hint, b.CreateNeg(nan_direction_hint));
    llvm::Value * lhs_or_rhs_are_null_block_result = b.CreateSelect(lhs_and_rhs_are_null, lhs_equals_rhs_result, lhs_is_null_result);
    b.CreateBr(join_block);

    b.SetInsertPoint(lhs_rhs_are_not_null_block);
    llvm::Value * lhs_rhs_are_not_null_block_result
        = nested_column->compileComparator(builder, lhs_unwrapped_value, rhs_unwrapped_value, nan_direction_hint);
    b.CreateBr(join_block);

    b.SetInsertPoint(join_block);

    auto * result = b.CreatePHI(b.getInt8Ty(), 2);
    result->addIncoming(lhs_or_rhs_are_null_block_result, lhs_or_rhs_are_null_block);
    result->addIncoming(lhs_rhs_are_not_null_block_result, lhs_rhs_are_not_null_block);

    return result;
}

#endif

int ColumnNullable::compareAtImpl(size_t n, size_t m, const IColumn & rhs_, int null_direction_hint, const Collator * collator) const
{
    /// NULL values share the properties of NaN values.
    /// Here the last parameter of compareAt is called null_direction_hint
    /// instead of the usual nan_direction_hint and is used to implement
    /// the ordering specified by either NULLS FIRST or NULLS LAST in the
    /// ORDER BY construction.

    const ColumnNullable & nullable_rhs = assert_cast<const ColumnNullable &>(rhs_);

    bool lval_is_null = isNullAt(n);
    bool rval_is_null = nullable_rhs.isNullAt(m);

    if (unlikely(lval_is_null || rval_is_null))
    {
        if (lval_is_null && rval_is_null)
            return 0;
        return lval_is_null ? null_direction_hint : -null_direction_hint;
    }

    const IColumn & nested_rhs = nullable_rhs.getNestedColumn();
    if (collator)
        return getNestedColumn().compareAtWithCollation(n, m, nested_rhs, null_direction_hint, *collator);

    return getNestedColumn().compareAt(n, m, nested_rhs, null_direction_hint);
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
int ColumnNullable::compareAt(size_t n, size_t m, const IColumn & rhs_, int null_direction_hint) const
#else
int ColumnNullable::doCompareAt(size_t n, size_t m, const IColumn & rhs_, int null_direction_hint) const
#endif
{
    return compareAtImpl(n, m, rhs_, null_direction_hint);
}

int ColumnNullable::compareAtWithCollation(size_t n, size_t m, const IColumn & rhs_, int null_direction_hint, const Collator & collator) const
{
    return compareAtImpl(n, m, rhs_, null_direction_hint, &collator);
}

void ColumnNullable::compareColumn(
    const IColumn & rhs,
    size_t rhs_row_num,
    PaddedPODArray<UInt64> * row_indexes,
    PaddedPODArray<Int8> & compare_results,
    int direction,
    int nan_direction_hint) const
{
    const auto & rhs_nullable = assert_cast<const ColumnNullable &>(rhs);
    const bool rhs_is_null = rhs_nullable.isNullAt(rhs_row_num);

    /// A zero hint makes NULL tie every value. The generic loop skips NULL rows, so it is cheaper unless the nested column
    /// is a number of at most 8 bytes.
    const IColumn & nested = getNestedColumn();
    const bool compare_every_row = nested.isNumeric() && nested.sizeOfValueIfFixed() <= 8;
    if (nan_direction_hint == 0 || (!row_indexes && !rhs_is_null && !compare_every_row))
    {
        IColumnHelper<ColumnNullable>::compareColumn(rhs, rhs_row_num, row_indexes, compare_results, direction, nan_direction_hint);
        return;
    }

    const size_t num_rows = size();
    if (compare_results.empty())
        compare_results.resize(num_rows);
    else if (compare_results.size() != num_rows)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Size of compare_results: {} doesn't match rows_num: {}", compare_results.size(), num_rows);

    const UInt8 * null_bytes = getNullMapData().data();
    Int8 * results = compare_results.data();
    /// The result of a NULL row against a value, as `compareAtImpl` returns the hint for it.
    const Int8 null_result = static_cast<Int8>((nan_direction_hint > 0) == (direction >= 0) ? 1 : -1);

    if (rhs_is_null)
    {
        if (!row_indexes)
        {
            for (size_t row = 0; row < num_rows; ++row)
                results[row] = null_bytes[row] ? 0 : -null_result;
            return;
        }
        UInt64 * next = row_indexes->data();
        for (UInt64 row : *row_indexes)
        {
            const bool is_null = null_bytes[row] != 0;
            results[row] = is_null ? 0 : -null_result;
            *next = row;
            next += is_null;
        }
        row_indexes->resize(next - row_indexes->data());
        return;
    }

    const IColumn & rhs_nested = rhs_nullable.getNestedColumn();
    if (!row_indexes)
    {
        getNestedColumn().compareColumn(rhs_nested, rhs_row_num, nullptr, compare_results, direction, nan_direction_hint);
        for (size_t row = 0; row < num_rows; ++row)
            results[row] = null_bytes[row] ? null_result : results[row];
        return;
    }

    UInt64 * next = row_indexes->data();
    for (UInt64 row : *row_indexes)
    {
        results[row] = null_result;
        *next = row;
        next += !null_bytes[row];
    }
    row_indexes->resize(next - row_indexes->data());
    if (!row_indexes->empty())
        getNestedColumn().compareColumn(rhs_nested, rhs_row_num, row_indexes, compare_results, direction, nan_direction_hint);
}

size_t ColumnNullable::getEqualRangeEndAssumeSorted(size_t begin, size_t end, int nan_direction_hint) const
{
    if (begin >= end)
        return begin;

    /// In a sorted Nullable column the NULLs are grouped at one end, so null-ness forms a run within this
    /// range. Rows must be compared by null-ness, not by the raw null map byte: any non-zero byte means
    /// NULL, so the bytes within the NULL group may be arbitrary non-zero values in arbitrary order.
    const UInt8 * null_bytes = getNullMapData().data();
    const bool ref_is_null = null_bytes[begin] != 0;

    /// A null-ness comparison is cheap, so use a longer linear probe (the default is 8).
    static constexpr size_t linear_probe = 16;
    size_t run_end = findEqualRangeEndAssumeSorted(
        begin, end, linear_probe, [&](size_t i) { return (null_bytes[i] != 0) == ref_is_null; });

    /// When the start row is non-NULL the run is additionally bounded by where the nested value changes.
    /// That nested scan stays within `[begin, run_end)`, which is entirely non-NULL, so it never reads NULL slots.
    if (!ref_is_null)
        run_end = getNestedColumn().getEqualRangeEndAssumeSorted(begin, run_end, nan_direction_hint);

    return run_end;
}

void ColumnNullable::getPermutationImpl(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                                    size_t limit, int null_direction_hint, Permutation & res, const Collator * collator) const
{
    /// Cannot pass limit because of unknown amount of NULLs.

    if (collator)
        getNestedColumn().getPermutationWithCollation(*collator, direction, stability, 0, null_direction_hint, res);
    else
        getNestedColumn().getPermutation(direction, stability, 0, null_direction_hint, res);

    bool reverse = direction == IColumn::PermutationSortDirection::Descending;
    const auto is_nulls_last = ((null_direction_hint > 0) != reverse);

    size_t res_size = res.size();

    if (!limit)
        limit = res_size;
    else
        limit = std::min(res_size, limit);

    /// For stable sort we must process all NULL values
    if (unlikely(stability == IColumn::PermutationSortStability::Stable))
        limit = res_size;

    if (is_nulls_last)
    {
        /// Shift all NULL values to the end.

        size_t read_idx = 0;
        size_t write_idx = 0;
        size_t end_idx = res_size;

        while (read_idx < limit && !isNullAt(res[read_idx]))
        {
            ++read_idx;
            ++write_idx;
        }

        ++read_idx;

        /// Invariants:
        ///  write_idx < read_idx
        ///  write_idx points to NULL
        ///  read_idx will be incremented to position of next not-NULL
        ///  there are range of NULLs between write_idx and read_idx - 1,
        /// We are moving elements from end to begin of this range,
        ///  so range will "bubble" towards the end.
        /// Relative order of NULL elements could be changed,
        ///  but relative order of non-NULLs is preserved.

        while (read_idx < end_idx && write_idx < limit)
        {
            if (!isNullAt(res[read_idx]))
            {
                std::swap(res[read_idx], res[write_idx]);
                ++write_idx;
            }
            ++read_idx;
        }

        if (unlikely(stability == IColumn::PermutationSortStability::Stable) && write_idx != res_size)
        {
            ::sort(res.begin() + write_idx, res.begin() + res_size);
        }
    }
    else
    {
        /// Shift all NULL values to the beginning.

        ssize_t read_idx = static_cast<ssize_t>(res.size()) - 1;
        ssize_t write_idx = static_cast<ssize_t>(res.size()) - 1;

        while (read_idx >= 0 && !isNullAt(res[read_idx]))
        {
            --read_idx;
            --write_idx;
        }

        --read_idx;

        while (read_idx >= 0 && write_idx >= 0)
        {
            if (!isNullAt(res[read_idx]))
            {
                std::swap(res[read_idx], res[write_idx]);
                --write_idx;
            }
            --read_idx;
        }

        if (unlikely(stability == IColumn::PermutationSortStability::Stable) && write_idx != 0)
        {
            ::sort(res.begin(), res.begin() + write_idx + 1);
        }
    }
}

void ColumnNullable::updatePermutationImpl(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                                        size_t limit, int null_direction_hint, Permutation & res, EqualRanges & equal_ranges, const Collator * collator) const
{
    if (equal_ranges.empty())
        return;

    /// We will sort nested columns into `new_ranges` and call updatePermutation in next columns with `null_ranges`.
    EqualRanges new_ranges;
    EqualRanges null_ranges;

    bool reverse = direction == IColumn::PermutationSortDirection::Descending;
    const auto is_nulls_last = ((null_direction_hint > 0) != reverse);

    if (is_nulls_last)
    {
        /// Shift all NULL values to the end.
        for (const auto & [first, last] : equal_ranges)
        {
            /// Current interval is righter than limit.
            if (limit && first > limit)
                break;

            /// Consider a half interval [first, last)
            size_t read_idx = first;
            size_t write_idx = first;
            size_t end_idx = last;

            /// We can't check the limit here because the interval is not sorted by nested column.
            while (read_idx < end_idx && !isNullAt(res[read_idx]))
            {
                ++read_idx;
                ++write_idx;
            }

            ++read_idx;

            /// Invariants:
            ///  write_idx < read_idx
            ///  elements at [write_idx, min(read_idx, end_idx)) are all NULL
            /// We are moving elements from end to begin of this range,
            ///  so range will "bubble" towards the end.
            /// Relative order of NULL elements could be changed,
            ///  but relative order of non-NULLs is preserved.

            while (read_idx < end_idx && write_idx < end_idx)
            {
                if (!isNullAt(res[read_idx]))
                {
                    std::swap(res[read_idx], res[write_idx]);
                    ++write_idx;
                }
                ++read_idx;
            }

            /// We have a range [first, write_idx) of non-NULL values
            if (first + 1 < write_idx)
                new_ranges.emplace_back(first, write_idx);

            /// We have a range [write_idx, last) of NULL values
            if (write_idx + 1 < last)
                null_ranges.emplace_back(write_idx, last);
        }
    }
    else
    {
        /// Shift all NULL values to the beginning.
        /// This code is an exact mirror image of the is_nulls_last case above.
        for (const auto & [first, last] : equal_ranges)
        {
            /// Current interval is righter than limit.
            if (limit && first > limit)
                break;

            ssize_t read_idx = static_cast<ssize_t>(last) - 1;
            ssize_t write_idx = static_cast<ssize_t>(last) - 1;
            ssize_t begin_idx = static_cast<ssize_t>(first) - 1;

            while (read_idx > begin_idx && !isNullAt(res[read_idx]))
            {
                --read_idx;
                --write_idx;
            }

            --read_idx;

            while (read_idx > begin_idx && write_idx > begin_idx)
            {
                if (!isNullAt(res[read_idx]))
                {
                    std::swap(res[read_idx], res[write_idx]);
                    --write_idx;
                }
                --read_idx;
            }

            /// We have a range [write_idx+1, last) of non-NULL values.
            /// Only emit ranges with >= 2 elements (single-element ranges are already sorted).
            if (write_idx + 1 + 1 < static_cast<ssize_t>(last))
                new_ranges.emplace_back(write_idx + 1, last);

            /// We have a range [first, write_idx+1) of NULL values.
            if (static_cast<ssize_t>(first) + 1 < write_idx + 1)
                null_ranges.emplace_back(first, write_idx + 1);
        }
    }

    if (collator)
        getNestedColumn().updatePermutationWithCollation(*collator, direction, stability, limit, null_direction_hint, res, new_ranges);
    else
        getNestedColumn().updatePermutation(direction, stability, limit, null_direction_hint, res, new_ranges);

    if (unlikely(stability == PermutationSortStability::Stable))
    {
        for (auto & null_range : null_ranges)
            ::sort(std::ranges::next(res.begin(), null_range.from), std::ranges::next(res.begin(), null_range.to));
    }

    /// `equal_ranges` must stay sorted by `from` (downstream limit handling relies on it). Both
    /// `new_ranges` and `null_ranges` are individually sorted, but concatenating them is not, so
    /// merge the two sorted lists instead.
    EqualRanges merged;
    merged.reserve(new_ranges.size() + null_ranges.size());
    std::merge(
        std::make_move_iterator(new_ranges.begin()), std::make_move_iterator(new_ranges.end()),
        std::make_move_iterator(null_ranges.begin()), std::make_move_iterator(null_ranges.end()),
        std::back_inserter(merged),
        [](const EqualRange & lhs, const EqualRange & rhs) { return lhs.from < rhs.from; });
    equal_ranges = std::move(merged);
}

void ColumnNullable::getPermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                                size_t limit, int null_direction_hint, Permutation & res) const
{
    getPermutationImpl(direction, stability, limit, null_direction_hint, res);
}

void ColumnNullable::updatePermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                                    size_t limit, int null_direction_hint, IColumn::Permutation & res, EqualRanges & equal_ranges) const
{
    updatePermutationImpl(direction, stability, limit, null_direction_hint, res, equal_ranges);
}

void ColumnNullable::getPermutationWithCollation(const Collator & collator, IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                                            size_t limit, int null_direction_hint, Permutation & res) const
{
    getPermutationImpl(direction, stability, limit, null_direction_hint, res, &collator);
}

void ColumnNullable::updatePermutationWithCollation(const Collator & collator, IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                                            size_t limit, int null_direction_hint, Permutation & res, EqualRanges & equal_ranges) const
{
    updatePermutationImpl(direction, stability, limit, null_direction_hint, res, equal_ranges, &collator);
}


size_t ColumnNullable::estimateCardinalityInPermutedRange(PermutationView permutation, const EqualRange & equal_range) const
{
    const size_t range_size = equal_range.size();
    if (range_size <= 1)
        return range_size;

    /// Some nested column types (e.g. Tuple, Object, Array of non-fixed elements) do not implement getDataAt.
    /// For them, return the upper-bound estimate from the base implementation - the same estimate
    /// such columns produce when they are not wrapped in Nullable.
    if (!nested_column->supportsGetDataAt())
        return IColumn::estimateCardinalityInPermutedRange(permutation, equal_range);

    /// TODO use sampling if the range is too large (e.g. 16k elements, but configurable)
    StringHashSet elements;
    bool has_null = false;
    bool inserted = false;
    for (size_t i = equal_range.from; i < equal_range.to; ++i)
    {
        size_t permuted_i = permutation[i];
        if (isNullAt(permuted_i))
        {
            has_null = true;
        }
        else
        {
            auto value = getDataAt(permuted_i);
            elements.emplace(value, inserted);
        }
    }
    return elements.size() + (has_null ? 1 : 0);
}

void ColumnNullable::reserve(size_t n)
{
    getNestedColumn().reserve(n);
    getNullMapData().reserve(n);
}

size_t ColumnNullable::capacity() const
{
    return getNullMapColumn().capacity();
}

void ColumnNullable::prepareForSquashing(const VectorWithMemoryTracking<ColumnPtr> & source_columns, size_t factor)
{
    size_t new_size = size();
    VectorWithMemoryTracking<ColumnPtr> nested_source_columns;
    nested_source_columns.reserve(source_columns.size());
    for (const auto & source_column : source_columns)
    {
        const auto * source_nullable_column = typeid_cast<const ColumnNullable *>(source_column.get());
        if (!source_nullable_column)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Source column for squashing of {} is not Nullable, but {}", getName(), source_column->getName());

        new_size += source_nullable_column->size();
        nested_source_columns.push_back(source_nullable_column->getNestedColumnPtr());
    }

    nested_column->prepareForSquashing(nested_source_columns, factor);
    getNullMapData().reserve(new_size * factor);
}

void ColumnNullable::shrinkToFit()
{
    /// `shrinkToFit` is best-effort. Skip subcolumns that are still shared
    /// to avoid violating the `assumeMutableRef` deep ownership check.
    if (std::as_const(nested_column)->use_count() == 1)
        getNestedColumn().shrinkToFit();
    if (std::as_const(null_map)->use_count() == 1)
        getNullMapColumn().shrinkToFit();
}

void ColumnNullable::ensureOwnership()
{
    getNestedColumn().ensureOwnership();
    getNullMapColumn().ensureOwnership();
}

size_t ColumnNullable::byteSize() const
{
    return getNestedColumn().byteSize() + getNullMapColumn().byteSize();
}

size_t ColumnNullable::byteSizeAt(size_t n) const
{
    return sizeof(getNullMapData()[0]) + getNestedColumn().byteSizeAt(n);
}

size_t ColumnNullable::allocatedBytes() const
{
    return getNestedColumn().allocatedBytes() + getNullMapColumn().allocatedBytes();
}

void ColumnNullable::protect()
{
    getNestedColumn().protect();
    getNullMapColumn().protect();
}

ColumnPtr ColumnNullable::compress(bool force_compression) const
{
    ColumnPtr nested_compressed = nested_column->compress(force_compression);
    ColumnPtr null_map_compressed = null_map->compress(force_compression);

    size_t byte_size = nested_column->byteSize() + null_map->byteSize();
    Columns parts{nested_compressed, null_map_compressed};

    return ColumnCompressed::create(size(), byte_size,
        [my_nested_column = std::move(nested_compressed), my_null_map = std::move(null_map_compressed)]
        {
            return ColumnNullable::create(my_nested_column->decompress(), my_null_map->decompress());
        },
        std::move(parts));
}


namespace
{

/// The following function implements a slightly more general version
/// of getExtremes() than the implementation from Not-Null IColumns.
/// It takes into account the possible presence of nullable values.
void getExtremesWithNulls(const IColumn & nested_column, NullMapView null_array, Field & min, Field & max, size_t start, size_t end, bool null_last = false)
{
    size_t number_of_nulls = 0;
    size_t n = end - start;
    NullMap not_null_array(n);
    for (size_t i = 0; i < n; ++i)
    {
        if (null_array[start + i])
        {
            ++number_of_nulls;
            not_null_array[i] = 0;
        }
        else
        {
            not_null_array[i] = 1;
        }
    }
    if (number_of_nulls == 0)
    {
        nested_column.getExtremes(min, max, start, end);
    }
    else if (number_of_nulls == n)
    {
        min = POSITIVE_INFINITY;
        max = POSITIVE_INFINITY;
    }
    else
    {
        auto sub_column = nested_column.cut(start, n);
        auto filtered_column = sub_column->filter(not_null_array, -1);
        filtered_column->getExtremes(min, max, 0, filtered_column->size());
        if (null_last)
            max = POSITIVE_INFINITY;
    }
}
}


void ColumnNullable::getExtremes(Field & min, Field & max, size_t start, size_t end) const
{
    getExtremesWithNulls(getNestedColumn(), getNullMapData(), min, max, start, end);
}


void ColumnNullable::getExtremesNullLast(Field & min, Field & max, size_t start, size_t end) const
{
    getExtremesWithNulls(getNestedColumn(), getNullMapData(), min, max, start, end, true);
}


ColumnPtr ColumnNullable::replicate(OffsetsView offsets) const
{
    ColumnPtr replicated_data = getNestedColumn().replicate(offsets);
    ColumnPtr replicated_null_map = getNullMapColumn().replicate(offsets);
    return ColumnNullable::create(replicated_data, replicated_null_map);
}


template <bool negative>
void ColumnNullable::applyNullMapImpl(NullMapView map, size_t offset)
{
    /// The null map is modified in place, so it must not be in the memory of another column (see `slice`).
    getNullMapColumn().copyBorrowedMemory();
    NullMap & arr = getNullMapData();

    if (offset + map.size() != arr.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Null map of size {} at offset {} does not match ColumnNullable of size {}",
            map.size(), offset, arr.size());

    /// Any non-zero byte means NULL, so reduce the map before negating it: `negative ^ 2` would
    /// yield 3 and mark a row the map leaves present.
    for (size_t i = 0, size = map.size(); i < size; ++i)
        arr[offset + i] |= negative ^ !!map[i];
}

void ColumnNullable::applyNullMap(NullMapView map)
{
    applyNullMapImpl<false>(map);
}

void ColumnNullable::applyNullMap(const ColumnUInt8 & map)
{
    applyNullMapImpl<false>(map.getData());
}

void ColumnNullable::applyNegatedNullMap(NullMapView map, size_t offset)
{
    applyNullMapImpl<true>(map, offset);
}

void ColumnNullable::applyNegatedNullMap(const ColumnUInt8 & map)
{
    applyNullMapImpl<true>(map.getData());
}


void ColumnNullable::applyNullMap(const ColumnNullable & other)
{
    applyNullMap(other.getNullMapColumn());
}

void ColumnNullable::checkConsistency() const
{
    if (null_map->size() != getNestedColumn().size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Sizes of nested column and null map of Nullable column are not equal (null map size = {}, nested column size = {})",
            null_map->size(),
            getNestedColumn().size());
}

ColumnPtr ColumnNullable::createWithOffsets(IColumn::OffsetsView offsets, const ColumnConst & column_with_default_value, size_t total_rows, size_t shift) const
{
    if (empty())
        return cloneEmpty();

    ColumnPtr new_values;
    ColumnPtr new_null_map;

    const ColumnNullable & nullable_column_with_default_value = assert_cast<const ColumnNullable &>(column_with_default_value.getDataColumn());
    if (nullable_column_with_default_value.isNullAt(0))
    {
        /// Value in main column, when null map is 1 is implementation defined. So, take any value.
        new_values = nested_column->createWithOffsets(offsets, *createColumnConstWithDefaultValue(nested_column), total_rows, shift);
        new_null_map = null_map->createWithOffsets(offsets, *createColumnConst(null_map, Field(1u)), total_rows, shift);
    }
    else
    {
        new_values = nested_column->createWithOffsets(offsets, *ColumnConst::create(nullable_column_with_default_value.getNestedColumnPtr(), 1), total_rows, shift);
        new_null_map = null_map->createWithOffsets(offsets, *createColumnConst(null_map, Field(0u)), total_rows, shift);
    }

    return ColumnNullable::create(new_values, new_null_map);
}

void ColumnNullable::updateAt(const IColumn & src, size_t dst_pos, size_t src_pos)
{
    const auto & src_nullable = assert_cast<const ColumnNullable &>(src);
    nested_column->updateAt(src_nullable.getNestedColumn(), dst_pos, src_pos);
    null_map->updateAt(src_nullable.getNullMapColumn(), dst_pos, src_pos);
}

ColumnPtr ColumnNullable::getNestedColumnWithDefaultOnNull() const
{
    auto res = nested_column->cloneEmpty();
    const auto & null_map_data = getNullMapData();
    size_t start = 0;
    size_t end = null_map->size();
    while (start < nested_column->size())
    {
        size_t next_null_index = start;
        while (next_null_index < end && !null_map_data[next_null_index])
            ++next_null_index;

        if (next_null_index != start)
            res->insertRangeFrom(*nested_column, start, next_null_index - start);

        size_t next_none_null_index = next_null_index;
        while (next_none_null_index < end && null_map_data[next_none_null_index])
            ++next_none_null_index;

        if (next_null_index != next_none_null_index)
            res->insertManyDefaults(next_none_null_index - next_null_index);

        start = next_none_null_index;
    }
    return res;
}

void ColumnNullable::chooseDynamicStructureForMerge(const VectorWithMemoryTracking<ColumnPtr> & source_columns, std::optional<size_t> max_dynamic_subcolumns)
{
    VectorWithMemoryTracking<ColumnPtr> nested_source_columns;
    nested_source_columns.reserve(source_columns.size());
    for (const auto & source_column : source_columns)
    {
        const auto * source_nullable = typeid_cast<const ColumnNullable *>(source_column.get());
        if (!source_nullable)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Source column for merge of {} is not Nullable, but {}", getName(), source_column->getName());

        nested_source_columns.push_back(source_nullable->getNestedColumnPtr());
    }
    nested_column->chooseDynamicStructureForMerge(nested_source_columns, max_dynamic_subcolumns);
}

void ColumnNullable::takeExactDynamicStructureFrom(const IColumn & source)
{
    const auto * source_nullable = typeid_cast<const ColumnNullable *>(&source);
    if (!source_nullable)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot take dynamic structure for {} from {}: it is not Nullable", getName(), source.getName());

    nested_column->takeExactDynamicStructureFrom(source_nullable->getNestedColumn());
}

bool ColumnNullable::dynamicStructureEquals(const IColumn & rhs) const
{
    const auto * rhs_nullable = typeid_cast<const ColumnNullable *>(&rhs);
    return rhs_nullable && nested_column->dynamicStructureEquals(rhs_nullable->getNestedColumn());
}

void ColumnNullable::takeOrCalculateStatisticsFrom(const VectorWithMemoryTracking<ColumnPtr> & source_columns)
{
    VectorWithMemoryTracking<ColumnPtr> nested_source_columns;
    nested_source_columns.reserve(source_columns.size());
    for (const auto & source_column : source_columns)
    {
        const auto * source_nullable = typeid_cast<const ColumnNullable *>(source_column.get());
        if (!source_nullable)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Source column for statistics of {} is not Nullable, but {}", getName(), source_column->getName());

        nested_source_columns.push_back(source_nullable->getNestedColumnPtr());
    }
    nested_column->takeOrCalculateStatisticsFrom(nested_source_columns);
}

void ColumnNullable::gatherFromRows(const RowPointers & rows, size_t field_offset, size_t field_size, size_t begin, size_t count, PaddedPODArray<UInt8> *)
{
    getNestedColumn().gatherFromRows(rows, field_offset, field_size, begin, count, &getNullMapData());
}

void ColumnNullable::gatherRangeIntoRows(char * rows, size_t row_length, size_t field_offset, size_t start, size_t count, char *& overflow_cursor, const UInt8 *) const
{
    getNestedColumn().gatherRangeIntoRows(rows, row_length, field_offset, start, count, overflow_cursor, getNullMapData().data());
}

void ColumnNullable::gatherSelectedIntoRows(std::span<const UInt32> source_rows, std::span<char * const> destination_rows, size_t field_offset, const UInt8 *) const
{
    getNestedColumn().gatherSelectedIntoRows(source_rows, destination_rows, field_offset, getNullMapData().data());
}

/// A NULL row emits only the flag byte and never touches the nested column, so an
/// unsupported nested type (e.g. LowCardinality, Array) would slip through silently.
/// Probe row 0 once so every row rejects the same types a non-NULL row would, even
/// in an all-NULL block. Not on the hot path.
void ColumnNullable::validateNestedComparable() const
{
    String probe;
    nested_column->serializeAsComparable(0, probe);
}

/// Leading flag byte of a Nullable row's comparable encoding. `\x00` (non-NULL)
/// sorts before `\x01` (NULL), so NULLs compare greater, matching compareAt with
/// null_direction_hint = 1. A non-NULL row is `\x00` followed by the nested value's
/// encoding; a NULL row is just `\x01`.
void ColumnNullable::serializeAsComparable(size_t n, String & out) const
{
    const auto & null_map_data = getNullMapData();
    if (null_map_data[n])
    {
        validateNestedComparable();
        out.push_back('\x01');
        return;
    }
    out.push_back('\x00');
    nested_column->serializeAsComparable(n, out);
}

void ColumnNullable::batchSerializeAsComparable(
    size_t num_rows,
    VectorWithMemoryTracking<String> & out,
    const Permutation * permutation,
    const UInt8 * outer_null_map) const
{
    if (num_rows == 0)
        return;

    validateNestedComparable();

    /// Write the null flag for every row: NULL=0x01 (sorts after), non-NULL=0x00.
    const auto & null_map_data = getNullMapData();
    batchSerializeAsComparableImpl(
        num_rows, out, permutation, outer_null_map,
        [&](size_t src, String & dst) { dst.push_back(null_map_data[src] ? '\x01' : '\x00'); });

    /// Encode the nested values with one virtual dispatch; the merged null map
    /// lets the nested loop skip NULL rows.
    const UInt8 * effective_null_map = null_map_data.data();
    PaddedPODArray<UInt8> merged_null_map;
    if (outer_null_map)
    {
        merged_null_map.resize(null_map_data.size());
        for (size_t i = 0; i < null_map_data.size(); ++i)
            merged_null_map[i] = null_map_data[i] | outer_null_map[i];
        effective_null_map = merged_null_map.data();
    }
    nested_column->batchSerializeAsComparable(num_rows, out, permutation, effective_null_map);
}

ColumnPtr makeNullable(const ColumnPtr & column)
{
    if (isColumnNullable(*column))
        return column;

    if (isColumnConst(*column))
        return ColumnConst::create(makeNullable(assert_cast<const ColumnConst &>(*column).getDataColumnPtr()), column->size());

    return ColumnNullable::create(column, ColumnUInt8::create(column->size(), static_cast<UInt8>(0)));
}

ColumnPtr makeNullableOrLowCardinalityNullable(const ColumnPtr & column)
{
    if (isColumnNullableOrLowCardinalityNullable(*column))
        return column;

    if (isColumnConst(*column))
        return ColumnConst::create(makeNullable(assert_cast<const ColumnConst &>(*column).getDataColumnPtr()), column->size());

    if (column->lowCardinality())
        return assert_cast<const ColumnLowCardinality &>(*column).cloneNullable();

    return ColumnNullable::create(column, ColumnUInt8::create(column->size(), static_cast<UInt8>(0)));
}

ColumnConstPtr makeNullableSafe(const ColumnConstPtr & column)
{
    if (isColumnNullable(column->getDataColumn()))
        return column;

    return ColumnConst::create(makeNullableSafe(column->getDataColumnPtr()), column->size());
}

ColumnPtr makeNullableSafe(const ColumnPtr & column)
{
    if (isColumnNullable(*column))
        return column;

    if (const auto * column_const = typeid_cast<const ColumnConst *>(column.get()))
        return makeNullableSafe(column_const->getPtr());

    if (column->canBeInsideNullable())
        return makeNullable(column);

    return column;
}

ColumnPtr makeNullableOrLowCardinalityNullableSafe(const ColumnPtr & column)
{
    if (isColumnNullableOrLowCardinalityNullable(*column))
        return column;

    if (isColumnConst(*column))
        return ColumnConst::create(makeNullableOrLowCardinalityNullableSafe(assert_cast<const ColumnConst &>(*column).getDataColumnPtr()), column->size());

    if (column->lowCardinality())
        return assert_cast<const ColumnLowCardinality &>(*column).cloneNullable();

    if (column->canBeInsideNullable())
        return makeNullable(column);

    return column;
}

ColumnPtr removeNullable(const ColumnPtr & column)
{
    if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(column.get()))
        return column_nullable->getNestedColumnPtr();
    return column;
}

ColumnPtr removeNullableOrLowCardinalityNullable(const ColumnPtr & column)
{
    if (const auto * column_low_cardinality = typeid_cast<const ColumnLowCardinality *>(column.get()))
    {
        if (!column_low_cardinality->nestedIsNullable())
            return column;
        return column_low_cardinality->cloneWithDefaultOnNull();
    }

    return removeNullable(column);
}

bool ColumnNullable::hasOnlyTypeDefaults() const
{
    const auto & data = getNullMapData();
    if (data.empty())
        return true;
    return memoryIsByte(data.data(), 0, data.size(), 1);
}

ColumnPlanes ColumnNullable::getPlanes() const
{
    ColumnPlanes planes(ColumnPlanes::Shape::Nullable, getNullMapData().data());
    planes.children = {&getNestedColumn()};
    return planes;
}
}
