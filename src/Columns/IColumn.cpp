#include <Columns/IColumn.h>

#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnBLOB.h>
#include <Columns/ColumnCompressed.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnFunction.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnQBit.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/findEqualRangeEndAssumeSorted.h>
#include <Columns/IColumnDummy.h>
#include <Columns/IColumn_fwd.h>
#include <Core/Block.h>
#include <Core/Field.h>
#include <DataTypes/Serializations/SerializationInfo.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/HashJoin/ScatteredBlock.h>
#include <Interpreters/RowDataStore.h>
#include <Processors/Transforms/ColumnGathererTransform.h>
#include <base/types.h>
#include <Common/Exception.h>
#include <Common/SipHash.h>

using Hash = CityHash_v1_0_2::uint128;
using HashState = SipHash;

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_COLLATION;
extern const int CANNOT_GET_SIZE_OF_FIELD;
extern const int LOGICAL_ERROR;
extern const int NOT_IMPLEMENTED;
}

void throwCannotPopBack(size_t n, const std::string & column_name, size_t column_size)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot pop {} rows from {}: there are only {} rows", n, column_name, column_size);
}

void throwColumnConvertNotSupported(std::string_view type_name, const char * as_type)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot get the value of {} as {}", type_name, as_type);
}

bool IColumn::Options::notFull(WriteBufferFromOwnString & buf) const
{
    return optimize_const_name_size < 0 || static_cast<Int64>(buf.count()) <= optimize_const_name_size;
}

String IColumn::getValueName(size_t n, const Options & options) const
{
    WriteBufferFromOwnString name_buf;
    getValueNameImpl(name_buf, n, options);
    if (options.notFull(name_buf))
        return name_buf.str();

    HashState h;
    updateHashWithValue(n, h);
    auto p = getSipHash128AsPair(h);
    return fmt::format("{}_{}", p.high64, p.low64);
}

String IColumn::dumpStructure() const
{
    WriteBufferFromOwnString res;
    res << getFamilyName() << "(size = " << size();

    forEachSubcolumn([&](const auto & subcolumn)
    {
        res << ", " << subcolumn->dumpStructure();
    });

    res << ")";
    return res.str();
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void IColumn::insertFrom(const IColumn & src, size_t n)
#else
void IColumn::doInsertFrom(const IColumn & src, size_t n)
#endif
{
    insert(src[n]);
}

void IColumn::updateHashWithValueRange(size_t begin, size_t end, SipHash & hash) const
{
    for (size_t i = begin; i < end; ++i)
        updateHashWithValue(i, hash);
}

ColumnPtr IColumn::createWithOffsets(OffsetsView offsets, const ColumnConst & column_with_default_value, size_t total_rows, size_t shift) const
{
    if (offsets.size() + shift != size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Incompatible sizes of offsets ({}), shift ({}) and size of column {}",
            offsets.size(),
            shift,
            size());

    auto res = cloneEmpty();
    res->reserve(total_rows);

    ssize_t current_offset = -1;
    for (size_t i = 0; i < offsets.size(); ++i)
    {
        ssize_t offsets_diff = static_cast<ssize_t>(offsets[i]) - current_offset;
        current_offset = offsets[i];

        if (offsets_diff > 1)
            res->insertManyFrom(column_with_default_value.getDataColumn(), 0, offsets_diff - 1);

        res->insertFrom(*this, i + shift);
    }

    ssize_t offsets_diff = static_cast<ssize_t>(total_rows) - current_offset;
    if (offsets_diff > 1)
        res->insertManyFrom(column_with_default_value.getDataColumn(), 0, offsets_diff - 1);

    return res;
}

size_t IColumn::estimateCardinalityInPermutedRange(IColumn::PermutationView /*permutation*/, const EqualRange & equal_range) const
{
    return equal_range.size();
}

IColumn::MutablePtr IColumn::cloneResized(size_t /*size*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot cloneResized() column {}", getName());
}

UInt64 IColumn::get64(size_t /*n*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method get64 is not supported for {}", getName());
}

Float64 IColumn::getFloat64(size_t /*n*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method getFloat64 is not supported for {}", getName());
}

Float32 IColumn::getFloat32(size_t /*n*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method getFloat32 is not supported for {}", getName());
}

UInt64 IColumn::getUInt(size_t /*n*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method getUInt is not supported for {}", getName());
}

Int64 IColumn::getInt(size_t /*n*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method getInt is not supported for {}", getName());
}

bool IColumn::getBool(size_t /*n*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method getBool is not supported for {}", getName());
}

std::string_view IColumn::serializeValueIntoArena(size_t /* n */, Arena & /* arena */, char const *& /* begin */, const IColumn::SerializationSettings * /* settings */) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method serializeValueIntoArena is not supported for {}", getName());
}

char * IColumn::serializeValueIntoMemory(size_t /* n */, char * /* memory */, const IColumn::SerializationSettings * /* settings */) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method serializeValueIntoMemory is not supported for {}", getName());
}

void IColumn::batchSerializeValueIntoMemory(std::span<char *> /* memories */, size_t /* start_row */, const IColumn::SerializationSettings * /* settings */) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method batchSerializeValueIntoMemory is not supported for {}", getName());
}

std::string_view IColumn::serializeValueIntoArenaWithNull(
    size_t /* n */,
    Arena & /* arena */,
    char const *& /* begin */,
    const UInt8 * /* is_null */,
    const IColumn::SerializationSettings * /* settings */) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method serializeValueIntoArenaWithNull is not supported for {}", getName());
}

char * IColumn::serializeValueIntoMemoryWithNull(
    size_t /* n */, char * /* memory */, const UInt8 * /* is_null */, const IColumn::SerializationSettings * /* settings */) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method serializeValueIntoMemoryWithNull is not supported for {}", getName());
}

void IColumn::batchSerializeValueIntoMemoryWithNull(
    std::span<char *> /* memories */, size_t /* start_row */, const UInt8 * /* is_null */, const IColumn::SerializationSettings * /* settings */) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method batchSerializeValueIntoMemoryWithNull is not supported for {}", getName());
}

void IColumn::collectSerializedValueSizes(PaddedPODArray<UInt64> & sizes, const UInt8 * is_null, const SerializationSettings *) const
{
    size_t rows = size();
    if (sizes.empty())
        sizes.resize_fill(rows);
    else if (sizes.size() != rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Size of sizes: {} doesn't match rows_num: {}. It is a bug", sizes.size(), rows);

    if (is_null)
    {
        for (size_t i = 0; i < rows; ++i)
            sizes[i] += 1 + !is_null[i] * byteSizeAt(i);
    }
    else
    {
        for (size_t i = 0; i < rows; ++i)
            sizes[i] += byteSizeAt(i);
    }
}

void IColumn::serializeAsComparable(size_t /* n */, String & /* out */) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method serializeAsComparable is not supported for {}", getName());
}

void IColumn::batchSerializeAsComparable(
    size_t num_rows,
    VectorWithMemoryTracking<String> & out,
    const Permutation * permutation,
    const UInt8 * null_map) const
{
    batchSerializeAsComparableImpl(
        num_rows, out, permutation, null_map,
        [this](size_t src, String & dst) { serializeAsComparable(src, dst); });
}

void IColumn::updateAt(const IColumn &, size_t, size_t)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method updateAt is not supported for {}", getName());
}

size_t IColumn::getEqualRangeEndAssumeSorted(size_t begin, size_t end, int nan_direction_hint) const
{
    /// Every probe is a virtual compareAt call, which is expensive, so keep the linear probe short.
    static constexpr size_t linear_probe = 8;
    return findEqualRangeEndAssumeSorted(
        begin, end, linear_probe, [&](size_t r) { return compareAt(r, begin, *this, nan_direction_hint) == 0; });
}

#if USE_EMBEDDED_COMPILER
llvm::Value * IColumn::compileComparator(
    llvm::IRBuilderBase & /*builder*/, llvm::Value * /*lhs*/, llvm::Value * /*rhs*/, llvm::Value * /*nan_direction_hint*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method compileComparator is not supported for {}", getName());
}
#endif

namespace
{

/// The plain column that holds row `row` of `column`, and the number of that row in it. Wrappers nest, for example
/// `Replicated(Sparse)`, so it unwraps until it reaches a column that is none of them.
std::pair<const IColumn *, size_t> resolveRow(const IColumn & column, size_t row)
{
    const IColumn * current = &column;
    while (true)
    {
        if (const auto * column_const = typeid_cast<const ColumnConst *>(current))
        {
            current = &column_const->getDataColumn();
            row = 0;
        }
        else if (const auto * column_replicated = typeid_cast<const ColumnReplicated *>(current))
        {
            row = column_replicated->getIndexes().getIndexAt(row);
            current = column_replicated->getNestedColumn().get();
        }
        else if (const auto * column_sparse = typeid_cast<const ColumnSparse *>(current))
        {
            row = column_sparse->getValueIndex(row);
            current = &column_sparse->getValuesColumn();
        }
        else
            return {current, row};
    }
}

}

ColumnPtr IColumn::getFullRow(size_t row) const
{
    const auto [plain, plain_row] = resolveRow(*this, row);
    auto result = plain->cloneEmpty();
    result->insertFrom(*plain, plain_row);
    return result->convertToFullIfWrapped();
}

int IColumn::compareAtWithDifferentRepresentations(
    size_t n, size_t m, const IColumn & rhs, int nan_direction_hint, const Collator * collator) const
{
    const auto [lhs_plain, lhs_plain_row] = resolveRow(*this, n);
    const auto [rhs_plain, rhs_plain_row] = resolveRow(rhs, m);

    /// Tuple fields can have different wrappers in different chunks. Resolve just the compared rows.
    if (const auto * tuple = typeid_cast<const ColumnTuple *>(lhs_plain))
    {
        const auto & other = assert_cast<const ColumnTuple &>(*rhs_plain);
        for (size_t i = 0; i < tuple->tupleSize(); ++i)
        {
            const int result = tuple->getColumn(i).compareAtWithDifferentRepresentations(
                lhs_plain_row, rhs_plain_row, other.getColumn(i), nan_direction_hint, collator);
            if (result)
                return result;
        }
        return 0;
    }

    if (collator && lhs_plain->isCollationSupported())
        return lhs_plain->compareAtWithCollation(lhs_plain_row, rhs_plain_row, *rhs_plain, nan_direction_hint, *collator);
    return lhs_plain->compareAt(lhs_plain_row, rhs_plain_row, *rhs_plain, nan_direction_hint);
}

int IColumn::compareAtWithCollation(size_t, size_t, const IColumn &, int, const Collator &) const
{
    throw Exception(
        ErrorCodes::BAD_COLLATION,
        "Collations could be specified only for String, LowCardinality(String), Nullable(String) "
        "or for Array or Tuple, containing it.");
}

void IColumn::getPermutationWithCollation(
    const Collator & /*collator*/,
    PermutationSortDirection /*direction*/,
    PermutationSortStability /*stability*/,
    size_t /*limit*/,
    int /*nan_direction_hint*/,
    Permutation & /*res*/) const
{
    throw Exception(
        ErrorCodes::BAD_COLLATION,
        "Collations could be specified only for String, LowCardinality(String), Nullable(String) "
        "or for Array or Tuple, containing them.");
}

void IColumn::updatePermutationWithCollation(
    const Collator & /*collator*/,
    PermutationSortDirection /*direction*/,
    PermutationSortStability /*stability*/,
    size_t /*limit*/,
    int /*nan_direction_hint*/,
    Permutation & /*res*/,
    EqualRanges & /*equal_ranges*/) const
{
    throw Exception(
        ErrorCodes::BAD_COLLATION,
        "Collations could be specified only for String, LowCardinality(String), Nullable(String) "
        "or for Array or Tuple, containing them.");
}

bool IColumn::structureEquals(const IColumn &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method structureEquals is not supported for {}", getName());
}

std::string_view IColumn::getRawData() const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Column {} is not a contiguous block of memory", getName());
}

size_t IColumn::sizeOfValueIfFixed() const
{
    throw Exception(ErrorCodes::CANNOT_GET_SIZE_OF_FIELD, "Values of column {} are not fixed size.", getName());
}

std::span<char> IColumn::insertRawUninitialized(size_t)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method insertRawUninitialized is not supported for {}.", getName());
}

bool isColumnNullable(const IColumn & column)
{
    return checkColumn<ColumnNullable>(column);
}

bool isColumnNullableOrLowCardinalityNullable(const IColumn & column)
{
    return isColumnNullable(column) || isColumnLowCardinalityNullable(column);
}

bool canContainNull(const IColumn & column)
{
    return isColumnNullableOrLowCardinalityNullable(column) || checkColumn<ColumnVariant>(column) || checkColumn<ColumnDynamic>(column);
}

bool isColumnConst(const IColumn & column)
{
    return checkColumn<ColumnConst>(column);
}

template <typename Derived, typename Parent>
VectorWithMemoryTracking<MutableColumnPtr> IColumnHelper<Derived, Parent>::scatter(size_t num_columns, IColumn::SelectorView selector) const
{
    const auto & self = static_cast<const Derived &>(*this);
    size_t num_rows = self.size();

    if (num_rows != selector.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Size of selector: {} doesn't match size of column: {}", selector.size(), num_rows);

    VectorWithMemoryTracking<MutableColumnPtr> columns(num_columns);
    for (auto & column : columns)
        column = self.cloneEmpty();

    const auto counts = countColumnsSizeInSelector(num_columns, selector);
    for (size_t i = 0; i < num_columns; ++i)
    {
        if (counts[i] != 0)
            columns[i]->reserve(counts[i]);
    }

    for (size_t i = 0; i < num_rows; ++i)
        static_cast<Derived &>(*columns[selector[i]]).insertFrom(*this, i);

    return columns;
}

template <typename Derived, typename Parent>
void IColumnHelper<Derived, Parent>::gather(ColumnGathererStream & gatherer)
{
    gatherer.gather(static_cast<Derived &>(*this));
}

void IColumn::insertFromEither(
    const IColumn & src_true, bool src_true_is_const, const IColumn & src_false, bool src_false_is_const, FilterView condition)
{
    for (size_t row = 0; row < condition.size(); ++row)
    {
        if (condition[row])
            insertFrom(src_true, src_true_is_const ? 0 : row);
        else
            insertFrom(src_false, src_false_is_const ? 0 : row);
    }
}

void IColumn::insertRangesFrom(std::span<const SourceRange> ranges)
{
    for (const auto & range : ranges)
    {
        if (range.length == 1)
            insertFrom(*range.column, range.start);
        else
            insertRangeFrom(*range.column, range.start, range.length);
    }
}

template <bool src_true_is_const, bool src_false_is_const, typename Derived>
static void insertFromEitherImpl(Derived & dst, const IColumn & src_true, const IColumn & src_false, IColumn::FilterView condition)
{
    static constexpr size_t chunk_size = 64;

    const UInt8 * condition_data = condition.data();
    const size_t rows = condition.size();

    auto insert_rows = [&](bool from_true, size_t start, size_t length)
    {
        const IColumn & src = from_true ? src_true : src_false;
        if (from_true ? src_true_is_const : src_false_is_const)
            dst.insertManyFrom(src, 0, length);
        else
            dst.insertRangeFrom(src, start, length);
    };

    auto insert_row = [&](size_t row)
    {
        if (condition_data[row])
            dst.insertFrom(src_true, src_true_is_const ? 0 : row);
        else
            dst.insertFrom(src_false, src_false_is_const ? 0 : row);
    };

    size_t row = 0;
    while (row + chunk_size <= rows)
    {
        const UInt64 mask = bytes64MaskToBits64Mask(condition_data + row);
        if (mask == 0 || mask == std::numeric_limits<UInt64>::max())
        {
            /// Consecutive chunks taken entirely from the same source are inserted with one call.
            size_t end = row + chunk_size;
            while (end + chunk_size <= rows && bytes64MaskToBits64Mask(condition_data + end) == mask)
                end += chunk_size;

            insert_rows(mask != 0, row, end - row);
            row = end;
        }
        else
        {
            for (size_t i = row; i < row + chunk_size; ++i)
                insert_row(i);
            row += chunk_size;
        }
    }

    for (; row < rows; ++row)
        insert_row(row);
}

template <typename Derived, typename Parent>
void IColumnHelper<Derived, Parent>::insertFromEither(
    const IColumn & src_true, bool src_true_is_const, const IColumn & src_false, bool src_false_is_const, IColumn::FilterView condition)
{
    auto & dst = static_cast<Derived &>(*this);
    if (src_true_is_const && src_false_is_const)
        insertFromEitherImpl<true, true>(dst, src_true, src_false, condition);
    else if (src_true_is_const)
        insertFromEitherImpl<true, false>(dst, src_true, src_false, condition);
    else if (src_false_is_const)
        insertFromEitherImpl<false, true>(dst, src_true, src_false, condition);
    else
        insertFromEitherImpl<false, false>(dst, src_true, src_false, condition);
}

template <typename Derived, typename Parent>
void IColumnHelper<Derived, Parent>::insertRangesFrom(std::span<const IColumn::SourceRange> ranges)
{
    auto & dst = static_cast<Derived &>(*this);
    for (const auto & range : ranges)
    {
        if (range.length == 1)
            dst.insertFrom(*range.column, range.start);
        else
            dst.insertRangeFrom(*range.column, range.start, range.length);
    }
}

template <typename Derived, bool reversed>
void compareColumnImpl(
    const Derived & lhs,
    const IColumn & rhs,
    size_t rhs_row_num,
    PaddedPODArray<UInt64> * row_indexes [[maybe_unused]],
    PaddedPODArray<Int8> & compare_results,
    int nan_direction_hint)
{
    size_t num_rows = lhs.size();
    if (compare_results.empty())
        compare_results.resize(num_rows);
    else if (compare_results.size() != num_rows)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Size of compare_results: {} doesn't match rows_num: {}",
            compare_results.size(),
            num_rows);

    for (size_t row = 0; row < num_rows; ++row)
    {
        /// `compareAt` promises only the sign: the generic `memcmpSmallAllowOverflow15` returns the byte difference.
        int res = lhs.compareAt(row, rhs_row_num, rhs, nan_direction_hint);
        compare_results[row] = static_cast<Int8>((res > 0) - (res < 0));

        if constexpr (reversed)
            compare_results[row] = -compare_results[row];
    }
}

template <typename Derived, bool reversed>
void compareWithIndexImpl(
    const Derived & lhs,
    const IColumn & rhs,
    size_t rhs_row_num,
    PaddedPODArray<UInt64> * row_indexes [[maybe_unused]],
    PaddedPODArray<Int8> & compare_results,
    int nan_direction_hint)
{
    size_t num_rows = lhs.size();
    if (compare_results.empty())
        compare_results.resize(num_rows);
    else if (compare_results.size() != num_rows)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Size of compare_results: {} doesn't match rows_num: {}",
            compare_results.size(),
            num_rows);

    UInt64 * next_index = row_indexes->data();
    for (auto row : *row_indexes)
    {
        /// `compareAt` promises only the sign: the generic `memcmpSmallAllowOverflow15` returns the byte difference.
        int res = lhs.compareAt(row, rhs_row_num, rhs, nan_direction_hint);
        compare_results[row] = static_cast<Int8>((res > 0) - (res < 0));

        if constexpr (reversed)
            compare_results[row] = -compare_results[row];

        if (compare_results[row] == 0)
        {
            *next_index = row;
            ++next_index;
        }
    }

    size_t equal_row_indexes_size = next_index - row_indexes->data();
    row_indexes->resize(equal_row_indexes_size);
}

template <typename Derived, typename Parent>
void IColumnHelper<Derived, Parent>::compareColumn(
    const IColumn & rhs_base,
    size_t rhs_row_num,
    PaddedPODArray<UInt64> * row_indexes,
    PaddedPODArray<Int8> & compare_results,
    int direction,
    int nan_direction_hint) const
{
    const auto & lhs = static_cast<const Derived &>(*this);
    if (direction < 0)
    {
        if (row_indexes)
            compareWithIndexImpl<Derived, true>(lhs, rhs_base, rhs_row_num, row_indexes, compare_results, nan_direction_hint);
        else
            compareColumnImpl<Derived, true>(lhs, rhs_base, rhs_row_num, row_indexes, compare_results, nan_direction_hint);
    }
    else if (row_indexes)
    {
        compareWithIndexImpl<Derived, false>(lhs, rhs_base, rhs_row_num, row_indexes, compare_results, nan_direction_hint);
    }
    else
    {
        compareColumnImpl<Derived, false>(lhs, rhs_base, rhs_row_num, row_indexes, compare_results, nan_direction_hint);
    }
}

template <typename Derived, typename Parent>
bool IColumnHelper<Derived, Parent>::hasEqualValues() const
{
    const auto & self = static_cast<const Derived &>(*this);
    size_t num_rows = self.size();
    for (size_t i = 1; i < num_rows; ++i)
    {
        if (self.compareAt(i, 0, self, 1) != 0)
            return false;
    }
    return true;
}

/// Compare once, then find the end of the run of lesser rows on the lesser side by galloping.
/// Both sides are cast to the concrete column type (rhs must match by the compareAt contract),
/// so the probes and the size calls devirtualize, and compareAt inlines when its definition is
/// visible — hence the linear probe can be fairly long.
template <typename Derived, typename Parent>
Int64 IColumnHelper<Derived, Parent>::compareTrackAt(size_t n, size_t m, const IColumn & rhs_, int nan_direction_hint) const
{
    constexpr size_t linear_probe = 16;
    const auto & lhs = static_cast<const Derived &>(*this);
    const auto & rhs = assert_cast<const Derived &>(rhs_);

    return compareTrackAtImpl(
        lhs.compareAt(n, m, rhs, nan_direction_hint),
        n, m, lhs.size(), rhs.size(), linear_probe,
        [&](size_t row) { return lhs.compareAt(row, m, rhs, nan_direction_hint) < 0; },
        [&](size_t row) { return lhs.compareAt(n, row, rhs, nan_direction_hint) > 0; });
}

template <typename Derived, typename Parent>
double IColumnHelper<Derived, Parent>::getRatioOfDefaultRows(double sample_ratio) const
{
    if (sample_ratio <= 0.0 || sample_ratio > 1.0)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Value of 'sample_ratio' must be in interval (0.0; 1.0], but got: {}", sample_ratio);

    static constexpr auto max_number_of_rows_for_full_search = 1000;

    const auto & self = static_cast<const Derived &>(*this);
    size_t num_rows = self.size();
    size_t num_sampled_rows = std::min(static_cast<size_t>(static_cast<double>(num_rows) * sample_ratio), num_rows);
    size_t num_checked_rows = 0;
    size_t res = 0;

    if (num_sampled_rows == num_rows || num_rows <= max_number_of_rows_for_full_search)
    {
        for (size_t i = 0; i < num_rows; ++i)
            res += self.isDefaultAt(i);
        num_checked_rows = num_rows;
    }
    else if (num_sampled_rows != 0)
    {
        for (size_t i = 0; i < num_rows; ++i)
        {
            if (num_checked_rows * num_rows <= i * num_sampled_rows)
            {
                res += self.isDefaultAt(i);
                ++num_checked_rows;
            }
        }
    }

    if (num_checked_rows == 0)
        return 0.0;

    return static_cast<double>(res) / static_cast<double>(num_checked_rows);
}

template <typename Derived, typename Parent>
UInt64 IColumnHelper<Derived, Parent>::getNumberOfDefaultRows() const
{
    const auto & self = static_cast<const Derived &>(*this);
    UInt64 res = 0;
    size_t num_rows = self.size();
    for (size_t i = 0; i < num_rows; ++i)
        res += self.isDefaultAt(i);
    return res;
}

template <typename Derived, typename Parent>
bool IColumnHelper<Derived, Parent>::hasOnlyTypeDefaults() const
{
    const auto & self = static_cast<const Derived &>(*this);
    size_t num_rows = self.size();
    for (size_t i = 0; i < num_rows; ++i)
        if (!self.isDefaultAt(i))
            return false;
    return true;
}

template <typename Derived, typename Parent>
void IColumnHelper<Derived, Parent>::getIndicesOfNonDefaultRows(IColumn::Offsets & indices, size_t from, size_t limit) const
{
    const auto & self = static_cast<const Derived &>(*this);
    size_t to = limit && from + limit < self.size() ? from + limit : self.size();
    indices.reserve_exact(indices.size() + to - from);

    for (size_t i = from; i < to; ++i)
    {
        if (!self.isDefaultAt(i))
            indices.push_back(i);
    }
}

/// Appends a field of each row to a column. Fixed-size columns without missing rows grow once,
/// so the copy loop does not update their size or check capacity for every value.
template <bool with_null_map, typename ColumnType>
static void gatherColumnFromRows(ColumnType * col, const RowPointers & rows, size_t field_offset, size_t field_size, PaddedPODArray<UInt8> * null_map, size_t begin, size_t count)
{
    size_t value_offset = with_null_map ? field_offset + 1 : field_offset;
    size_t value_size = with_null_map ? field_size - 1 : field_size;

    UInt8 * null_dst = nullptr;
    if constexpr (with_null_map)
    {
        size_t old_size = null_map->size();
        null_map->resize(old_size + count);
        null_dst = null_map->data() + old_size;
    }

    constexpr bool copy_fixed_values = std::is_base_of_v<ColumnFixedSizeHelper, ColumnType>;
    char * values_dst = nullptr;
    if constexpr (copy_fixed_values)
    {
        const size_t column_value_size = col->sizeOfValueIfFixed();
        chassert(value_size == column_value_size);
        value_size = column_value_size;
        values_dst = col->insertRawUninitialized(count).data();
    }
    else
        col->reserve(col->size() + count);
    /// Check the range once, not for every row.
    const char * const * selected_rows = std::span(rows).subspan(begin, count).data();
    for (size_t i = 0; i < count; ++i)
    {
        /// TODO: try prefetching the rows.
        const char * row = selected_rows[i];
        chassert(row != nullptr);

        if constexpr (with_null_map)
            null_dst[i] = *reinterpret_cast<const UInt8 *>(row + field_offset);
        if constexpr (copy_fixed_values)
            memcpy(values_dst + i * value_size, row + value_offset, value_size);
        else
            col->insertData(row + value_offset, value_size);
    }
}

template <typename ColumnType>
static void dispatchGatherColumnFromRows(ColumnType * col, const RowPointers & rows, size_t field_offset, size_t field_size, PaddedPODArray<UInt8> * null_map, size_t begin, size_t count)
{
    if (null_map)
        gatherColumnFromRows</*with_null_map=*/ true>(col, rows, field_offset, field_size, null_map, begin, count);
    else
        gatherColumnFromRows</*with_null_map=*/ false>(col, rows, field_offset, field_size, nullptr, begin, count);
}

#define APPLY_FOR_FIELD_SIZES(M) \
    M(1) M(2) M(3) M(4) M(5) M(6) M(7) M(8) \
    M(9) M(10) M(11) M(12) M(13) M(14) M(15) M(16) \
    M(17) M(18) M(19) M(20) M(21) M(22) M(23) M(24) \
    M(25) M(26) M(27) M(28) M(29) M(30) M(31) M(32)

template <size_t value_size, bool nullable, typename SourceRow, typename DestinationRow>
static void gatherField(
    const char * __restrict values,
    const UInt8 * __restrict null_map,
    size_t runtime_value_size,
    size_t count,
    SourceRow source_row,
    DestinationRow destination_row)
{
    const size_t bytes = value_size ? value_size : runtime_value_size;
    for (size_t i = 0; i < count; ++i)
    {
        const size_t row = source_row(i);
        char * dst = destination_row(i);
        if constexpr (nullable)
        {
            *dst = static_cast<char>(null_map[row]);
            ++dst;
        }
        memcpy(dst, values + row * bytes, bytes);
    }
}

template <bool nullable, typename SourceRow, typename DestinationRow>
static void gatherColumn(const IColumn & values, const UInt8 * null_map, size_t count, SourceRow source_row, DestinationRow destination_row)
{
    chassert(values.isFixedAndContiguous());
    const size_t value_size = values.sizeOfValueIfFixed();
    const char * data = values.getRawData().data();
    switch (value_size)
    {
#define M(N) \
        case N: \
            gatherField<N, nullable>(data, null_map, value_size, count, source_row, destination_row); \
            break;
        APPLY_FOR_FIELD_SIZES(M)
#undef M
        default:
            gatherField<0, nullable>(data, null_map, value_size, count, source_row, destination_row);
    }
}

#undef APPLY_FOR_FIELD_SIZES

void IColumn::gatherFromRows(const RowPointers & rows, size_t field_offset, size_t field_size, size_t begin, size_t count, PaddedPODArray<UInt8> * null_map)
{
    dispatchGatherColumnFromRows<IColumn>(this, rows, field_offset, field_size, null_map, begin, count);
}

void IColumn::gatherRangeIntoRows(char * rows, size_t row_length, size_t field_offset, size_t start, size_t count, char *&, const UInt8 * null_map) const
{
    if (!isFixedAndContiguous())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Column {} cannot be stored in the hash join row store", getName());
    auto source_row = [start](size_t row) { return start + row; };
    auto destination_row = [rows, row_length, field_offset](size_t row) { return rows + row * row_length + field_offset; };
    if (null_map)
        gatherColumn<true>(*this, null_map, count, source_row, destination_row);
    else
        gatherColumn<false>(*this, nullptr, count, source_row, destination_row);
}

void IColumn::gatherSelectedIntoRows(std::span<const UInt32> source_rows, std::span<char * const> destination_rows, size_t field_offset, const UInt8 * null_map) const
{
    if (!isFixedAndContiguous())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Column {} cannot be gathered into rows", getName());
    chassert(source_rows.size() == destination_rows.size());
    auto source_row = [source_rows](size_t row) { return source_rows[row]; };
    auto destination_row = [destination_rows, field_offset](size_t row) { return destination_rows[row] + field_offset; };
    if (null_map)
        gatherColumn<true>(*this, null_map, source_rows.size(), source_row, destination_row);
    else
        gatherColumn<false>(*this, nullptr, source_rows.size(), source_row, destination_row);
}

template <typename Derived, typename Parent>
void IColumnHelper<Derived, Parent>::gatherFromRows(const RowPointers & rows, size_t field_offset, size_t field_size, size_t begin, size_t count, PaddedPODArray<UInt8> * null_map)
{
    auto & self = static_cast<Derived &>(*this);
    dispatchGatherColumnFromRows<Derived>(&self, rows, field_offset, field_size, null_map, begin, count);
}

template <typename Derived, typename Parent>
std::string_view IColumnHelper<Derived, Parent>::serializeValueIntoArenaWithNull(
    size_t n, Arena & arena, char const *& begin, const UInt8 * is_null, const IColumn::SerializationSettings * settings) const
{
    const auto & self = static_cast<const Derived &>(*this);
    if (is_null)
    {
        char * memory = nullptr;
        if (is_null[n])
        {
            memory = arena.allocContinue(1, begin);
            *memory = 1;
            return {memory, 1};
        }

        auto serialized_value_size = self.getSerializedValueSize(n, settings);
        if (serialized_value_size)
        {
            size_t total_size = *serialized_value_size + 1 /* null map byte */;
            memory = arena.allocContinue(total_size, begin);
            *memory = 0;
            self.serializeValueIntoMemory(n, memory + 1, settings);
            return {memory, total_size};
        }

        memory = arena.allocContinue(1, begin);
        *memory = 0;
        auto res = self.serializeValueIntoArena(n, arena, begin, settings);
        return std::string_view(res.data() - 1, res.size() + 1);
    }

    return self.serializeValueIntoArena(n, arena, begin, settings);
}

template <typename Derived, typename Parent>
std::string_view IColumnHelper<Derived, Parent>::serializeValueIntoArena(size_t n, Arena & arena, char const *& begin, const IColumn::SerializationSettings * settings) const
{
    if constexpr (!std::is_base_of_v<ColumnFixedSizeHelper, Derived>)
        return IColumn::serializeValueIntoArena(n, arena, begin, settings);

    const auto & self = static_cast<const Derived &>(*this);
    size_t sz = self.byteSizeAt(n);
    char * memory = arena.allocContinue(sz, begin);
    self.serializeValueIntoMemory(n, memory, settings);
    return {memory, sz};
}

template <typename Derived, typename Parent>
ALWAYS_INLINE char * IColumnHelper<Derived, Parent>::serializeValueIntoMemoryWithNull(
    size_t n, char * memory, const UInt8 * is_null, const IColumn::SerializationSettings * settings) const
{
    const auto & self = static_cast<const Derived &>(*this);
    if (is_null)
    {
        *memory = is_null[n];
        ++memory;
        if (is_null[n])
            return memory;
    }

    return self.serializeValueIntoMemory(n, memory, settings);
}

template <typename Derived, typename Parent>
void IColumnHelper<Derived, Parent>::batchSerializeValueIntoMemoryWithNull(
    std::span<char *> memories, size_t start_row, const UInt8 * is_null, const IColumn::SerializationSettings * settings) const
{
    const auto & self = static_cast<const Derived &>(*this);
    chassert(start_row + memories.size() <= self.size());

    if (!is_null)
    {
        self.batchSerializeValueIntoMemory(memories, start_row, settings);
        return;
    }

    for (size_t i = 0; i < memories.size(); ++i)
    {
        const size_t row = start_row + i;
        *memories[i] = is_null[row];
        ++memories[i];
        if (!is_null[row])
            memories[i] = self.serializeValueIntoMemory(row, memories[i], settings);
    }
}

template <typename Derived, typename Parent>
ALWAYS_INLINE char * IColumnHelper<Derived, Parent>::serializeValueIntoMemory(size_t n, char * memory, const IColumn::SerializationSettings * settings) const
{
    if constexpr (!std::is_base_of_v<ColumnFixedSizeHelper, Derived>)
        return IColumn::serializeValueIntoMemory(n, memory, settings);

    const auto & self = static_cast<const Derived &>(*this);
    auto raw_data = self.getDataAt(n);
    if constexpr (std::endian::native != std::endian::little && EndianSerialization<Derived>)
        reverseMemcpy(memory, raw_data.data(), raw_data.size());
    else
        memcpy(memory, raw_data.data(), raw_data.size());

    return memory + raw_data.size();
}

template <typename Derived, typename Parent>
void IColumnHelper<Derived, Parent>::batchSerializeValueIntoMemory(
    std::span<char *> memories, size_t start_row, const IColumn::SerializationSettings * settings) const
{
    const auto & self = static_cast<const Derived &>(*this);
    chassert(start_row + memories.size() <= self.size());
    for (size_t i = 0; i < memories.size(); ++i)
        memories[i] = self.serializeValueIntoMemory(start_row + i, memories[i], settings);
}

template <typename Derived, typename Parent>
void IColumnHelper<Derived, Parent>::collectSerializedValueSizes(PaddedPODArray<UInt64> & sizes, const UInt8 * is_null, const IColumn::SerializationSettings * settings) const
{
    if constexpr (!std::is_base_of_v<ColumnFixedSizeHelper, Derived>)
        return IColumn::collectSerializedValueSizes(sizes, is_null, settings);

    const auto & self = static_cast<const Derived &>(*this);
    size_t rows = self.size();
    if (sizes.empty())
        sizes.resize_fill(rows);
    else if (sizes.size() != rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Size of sizes: {} doesn't match rows_num: {}. It is a bug", sizes.size(), rows);

    if (rows == 0)
        return;

    size_t element_size = self.byteSizeAt(0);
    if (is_null)
    {
        for (size_t i = 0; i < rows; ++i)
            sizes[i] += 1 + !is_null[i] * element_size;
    }
    else
    {
        for (auto & sz : sizes)
            sz += element_size;
    }
}

template <bool one_source>
static UInt64 getColumnIndex(const IColumn::Patch & patch, size_t i)
{
    if constexpr (one_source)
    {
        return 0;
    }
    else
    {
        chassert(patch.src_col_indices);
        return (*patch.src_col_indices)[i];
    }
}

template <bool one_source, typename Derived>
static ColumnPtr updateFrom(const Derived & dst, const IColumn::Patch & patch)
{
    size_t num_patched_rows = patch.dst_row_indices.size();
    if (num_patched_rows == 0)
        return dst.getPtr();

    auto res = dst.cloneEmpty();
    auto & res_typed = assert_cast<Derived &>(*res);
    res_typed.reserve(dst.size());

    size_t current_row = 0;
    for (size_t i = 0; i < num_patched_rows; ++i)
    {
        UInt64 dst_row = patch.dst_row_indices[i];
        UInt64 src_col = getColumnIndex<one_source>(patch, i);
        UInt64 src_row = patch.src_row_indices[i];
        UInt64 src_version = patch.sources[src_col].versions[src_row];

        if (src_version > patch.dst_versions[dst_row])
        {
            /// Destination indices originate from on-disk data (_part_offset of a patch part).
            /// A duplicate or descending index would make the range below negative, so it must
            /// be rejected before the subtraction wraps around and reads out of bounds.
            if (dst_row < current_row)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Destination row indices in patch must be strictly increasing, got {} after {}",
                    dst_row, current_row - 1);

            patch.dst_versions[dst_row] = src_version;

            res_typed.insertRangeFrom(dst, current_row, dst_row - current_row);
            res_typed.insertFrom(patch.sources[src_col].column, src_row);

            current_row = dst_row + 1;
        }
    }

    res_typed.insertRangeFrom(dst, current_row, dst.size() - current_row);
    return res;
}

template <bool one_source, typename Derived>
static void updateInplaceFrom(Derived & dst, const IColumn::Patch & patch)
{
    size_t num_patched_rows = patch.dst_row_indices.size();

    for (size_t i = 0; i < num_patched_rows; ++i)
    {
        UInt64 dst_row = patch.dst_row_indices[i];
        UInt64 src_col = getColumnIndex<one_source>(patch, i);
        UInt64 src_row = patch.src_row_indices[i];
        UInt64 src_version = patch.sources[src_col].versions[src_row];

        if (src_version > patch.dst_versions[dst_row])
        {
            patch.dst_versions[dst_row] = src_version;
            dst.updateAt(patch.sources[src_col].column, dst_row, src_row);
        }
    }
}

template <typename Derived>
static void assertPatch(const Derived & dst, const IColumn::Patch & patch)
{
    if (patch.sources.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Patch has no sources");

    if (patch.dst_row_indices.size() != patch.src_row_indices.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Size of destination indices ({}) doesn't match the size of source indices ({})",
            patch.dst_row_indices.size(), patch.src_row_indices.size());

    if (patch.dst_versions.size() != dst.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Size of destination versions ({}) doesn't match the size of destination column ({})",
            patch.dst_versions.size(), dst.size());

    /// Indices originate from on-disk data (_part_offset of a patch part), so validate
    /// their contents and not only their sizes: updateAt and dst_versions are written
    /// with these indices without any further bounds check.
    for (auto dst_row : patch.dst_row_indices)
    {
        if (dst_row >= dst.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Destination row index {} in patch is out of bounds of destination column with {} rows",
                dst_row, dst.size());
    }

    if (patch.sources.size() != 1 && !patch.src_col_indices)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Have {} sources for patch, but column indices are not provided",
            patch.sources.size());
}

template <typename Derived, typename Parent>
ColumnPtr IColumnHelper<Derived, Parent>::updateFrom(const IColumn::Patch & patch) const
{
    const auto & dst = static_cast<const Derived &>(*this);
    assertPatch(dst, patch);

    if (patch.sources.size() == 1)
        return updateFrom<true>(dst, patch);

    return updateFrom<false>(dst, patch);
}


template <typename Derived, typename Parent>
void IColumnHelper<Derived, Parent>::updateInplaceFrom(const IColumn::Patch & patch)
{
    auto & dst = static_cast<Derived &>(*this);
    assertPatch(dst, patch);

    if (patch.sources.size() == 1)
        updateInplaceFrom<true>(dst, patch);
    else
        updateInplaceFrom<false>(dst, patch);
}


template class IColumnHelper<ColumnVector<UInt8>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnVector<UInt16>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnVector<UInt32>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnVector<UInt64>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnVector<UInt128>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnVector<UInt256>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnVector<UInt512>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnVector<Int8>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnVector<Int16>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnVector<Int32>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnVector<Int64>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnVector<Int128>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnVector<Int256>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnVector<Int512>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnVector<BFloat16>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnVector<Float32>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnVector<Float64>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnVector<UUID>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnVector<IPv4>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnVector<IPv6>, ColumnFixedSizeHelper>;

template class IColumnHelper<ColumnDecimal<Decimal32>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnDecimal<Decimal64>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnDecimal<Decimal128>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnDecimal<Decimal256>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnDecimal<Decimal512>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnDecimal<DateTime64>, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnDecimal<Time64>, ColumnFixedSizeHelper>;

template class IColumnHelper<ColumnFixedString, ColumnFixedSizeHelper>;
template class IColumnHelper<ColumnString, IColumn>;

template class IColumnHelper<ColumnLowCardinality, IColumn>;
template class IColumnHelper<ColumnNullable, IColumn>;
template class IColumnHelper<ColumnConst, IColumn>;
template class IColumnHelper<ColumnArray, IColumn>;
template class IColumnHelper<ColumnTuple, IColumn>;
template class IColumnHelper<ColumnQBit, IColumn>;
template class IColumnHelper<ColumnMap, IColumn>;
template class IColumnHelper<ColumnSparse, IColumn>;
template class IColumnHelper<ColumnReplicated, IColumn>;
template class IColumnHelper<ColumnAggregateFunction, IColumn>;
template class IColumnHelper<ColumnFunction, IColumn>;
template class IColumnHelper<ColumnCompressed, IColumn>;
template class IColumnHelper<ColumnVariant, IColumn>;
template class IColumnHelper<ColumnDynamic, IColumn>;
template class IColumnHelper<ColumnObject, IColumn>;

template class IColumnHelper<IColumnDummy, IColumn>;

template class IColumnHelper<ColumnBLOB, IColumn>;

void intrusive_ptr_add_ref(const IColumn * c)
{
    c->incrementRefCount();
}

namespace
{

NO_INLINE void deleteColumn(const IColumn * c) noexcept
{
    delete c;
}

}

void intrusive_ptr_release(const IColumn * c)
{
    if (c->decrementRefCount())
        deleteColumn(c);
}

ColumnPlanes IColumn::getPlanes() const
{
    if (!isFixedAndContiguous())
        return ColumnPlanes(ColumnPlanes::Shape::Rows, this);
    return ColumnPlanes(ColumnPlanes::Shape::Fixed, getRawData().data(), nullptr, sizeOfValueIfFixed());
}
}
