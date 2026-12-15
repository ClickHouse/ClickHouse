#include <Processors/Transforms/FilterSortedStreamByRange.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnTuple.h>
#include <Columns/IColumn.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/Merges/Algorithms/MergeTreeReadInfo.h>
#include <Common/assert_cast.h>

namespace DB
{

namespace
{

void markRangesInfoDroppedRows(Chunk & chunk)
{
    auto mark_ranges_info = chunk.getChunkInfos().extract<MarkRangesInfo>();
    if (!mark_ranges_info)
        return;

    /// `ChunkInfo` objects are held by `shared_ptr` and may be aliased: `get` returns the pointer
    /// itself and a collection copy shares it. Follow the copy-on-write convention instead of
    /// mutating in place.
    auto updated_info = std::static_pointer_cast<MarkRangesInfo>(mark_ranges_info->clone());
    updated_info->has_dropped_rows = true;
    chunk.getChunkInfos().add(std::move(updated_info));
}

bool isSupportedLeafColumnType(TypeIndex type_id)
{
    switch (type_id)
    {
        case TypeIndex::UInt8:
        case TypeIndex::UInt16:
        case TypeIndex::UInt32:
        case TypeIndex::UInt64:
        case TypeIndex::UInt128:
        case TypeIndex::UInt256:
        case TypeIndex::Int8:
        case TypeIndex::Int16:
        case TypeIndex::Int32:
        case TypeIndex::Int64:
        case TypeIndex::Int128:
        case TypeIndex::Int256:
        case TypeIndex::DateTime64:
        case TypeIndex::Decimal32:
        case TypeIndex::Decimal64:
        case TypeIndex::Decimal128:
        case TypeIndex::Decimal256:
        case TypeIndex::UUID:
        case TypeIndex::IPv4:
        case TypeIndex::IPv6:
        case TypeIndex::String:
        case TypeIndex::FixedString:
            return true;
        default:
            return false;
    }
}

bool isCompatibleBoundColumn(const IDataType & key_type, const IColumn & bound)
{
    if (const auto * bound_const = typeid_cast<const ColumnConst *>(&bound))
        return isCompatibleBoundColumn(key_type, bound_const->getDataColumn());
    if (const auto * bound_sparse = typeid_cast<const ColumnSparse *>(&bound))
        return isCompatibleBoundColumn(key_type, bound_sparse->getValuesColumn());
    if (const auto * bound_replicated = typeid_cast<const ColumnReplicated *>(&bound))
        return isCompatibleBoundColumn(key_type, *bound_replicated->getNestedColumn());

    if (const auto * lc_type = typeid_cast<const DataTypeLowCardinality *>(&key_type))
    {
        const auto * bound_lc = typeid_cast<const ColumnLowCardinality *>(&bound);
        return bound_lc && isCompatibleBoundColumn(*lc_type->getDictionaryType(), *bound_lc->getDictionary().getNestedColumn());
    }

    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(&key_type))
    {
        const auto * bound_tuple = typeid_cast<const ColumnTuple *>(&bound);
        const auto & elements = tuple_type->getElements();
        if (!bound_tuple || bound_tuple->tupleSize() != elements.size())
            return false;
        for (size_t i = 0; i < elements.size(); ++i)
        {
            if (!isCompatibleBoundColumn(*elements[i], bound_tuple->getColumn(i)))
                return false;
        }
        return true;
    }

    auto proto = key_type.createColumn();
    const IColumn & proto_col = *proto;
    return isSupportedLeafColumnType(bound.getDataType()) && typeid(proto_col) == typeid(bound) && proto_col.structureEquals(bound);
}

/// Compare `col[row]` against `bound[bound_row]` directly without allocating temporary columns.
/// Unwraps runtime storage encodings (`Const`, `Sparse`, `Replicated`, `LowCardinality`, `Tuple`)
/// so comparisons work safely across dictionary index widths and column wrappers, including under
/// `DEBUG_OR_SANITIZER_BUILD`'s `assertTypeEquality`. Returns `std::nullopt` if the runtime column
/// cannot be compared directly (caller falls back to `filter_transform`).
std::optional<int> tryCompareKeyAt(const IColumn & col, size_t row, const IColumn & bound, size_t bound_row = 0)
{
    if (const auto * col_const = typeid_cast<const ColumnConst *>(&col))
        return tryCompareKeyAt(col_const->getDataColumn(), 0, bound, bound_row);

    if (const auto * bound_const = typeid_cast<const ColumnConst *>(&bound))
        return tryCompareKeyAt(col, row, bound_const->getDataColumn(), 0);

    if (const auto * col_sparse = typeid_cast<const ColumnSparse *>(&col))
        return tryCompareKeyAt(col_sparse->getValuesColumn(), col_sparse->getValueIndex(row), bound, bound_row);

    if (const auto * bound_sparse = typeid_cast<const ColumnSparse *>(&bound))
        return tryCompareKeyAt(col, row, bound_sparse->getValuesColumn(), bound_sparse->getValueIndex(bound_row));

    if (const auto * col_replicated = typeid_cast<const ColumnReplicated *>(&col))
        return tryCompareKeyAt(*col_replicated->getNestedColumn(), col_replicated->getIndexes().getIndexAt(row), bound, bound_row);

    if (const auto * bound_replicated = typeid_cast<const ColumnReplicated *>(&bound))
        return tryCompareKeyAt(col, row, *bound_replicated->getNestedColumn(), bound_replicated->getIndexes().getIndexAt(bound_row));

    if (const auto * col_lc = typeid_cast<const ColumnLowCardinality *>(&col))
        return tryCompareKeyAt(*col_lc->getDictionary().getNestedColumn(), col_lc->getIndexes().getUInt(row), bound, bound_row);

    if (const auto * bound_lc = typeid_cast<const ColumnLowCardinality *>(&bound))
        return tryCompareKeyAt(col, row, *bound_lc->getDictionary().getNestedColumn(), bound_lc->getIndexes().getUInt(bound_row));

    if (const auto * col_tuple = typeid_cast<const ColumnTuple *>(&col))
    {
        const auto * bound_tuple = typeid_cast<const ColumnTuple *>(&bound);
        if (!bound_tuple || col_tuple->tupleSize() != bound_tuple->tupleSize())
            return std::nullopt;

        for (size_t i = 0; i < col_tuple->tupleSize(); ++i)
        {
            auto cmp = tryCompareKeyAt(col_tuple->getColumn(i), row, bound_tuple->getColumn(i), bound_row);
            if (!cmp)
                return std::nullopt;
            if (*cmp != 0)
                return *cmp;
        }
        return 0;
    }

    if (!isSupportedLeafColumnType(col.getDataType()))
        return std::nullopt;

    if (typeid(col) != typeid(bound) || !col.structureEquals(bound))
        return std::nullopt;

    return col.compareAt(row, bound_row, bound, 1);
}

}

bool FilterSortedStreamByRange::isSupportedKeyType(const IDataType & data_type)
{
    switch (data_type.getTypeId())
    {
        case TypeIndex::UInt8:
        case TypeIndex::UInt16:
        case TypeIndex::UInt32:
        case TypeIndex::UInt64:
        case TypeIndex::UInt128:
        case TypeIndex::UInt256:
        case TypeIndex::Int8:
        case TypeIndex::Int16:
        case TypeIndex::Int32:
        case TypeIndex::Int64:
        case TypeIndex::Int128:
        case TypeIndex::Int256:
        case TypeIndex::Date:
        case TypeIndex::Date32:
        case TypeIndex::DateTime:
        case TypeIndex::DateTime64:
        case TypeIndex::Decimal32:
        case TypeIndex::Decimal64:
        case TypeIndex::Decimal128:
        case TypeIndex::Decimal256:
        case TypeIndex::UUID:
        case TypeIndex::IPv4:
        case TypeIndex::IPv6:
        case TypeIndex::Enum8:
        case TypeIndex::Enum16:
        case TypeIndex::String:
        case TypeIndex::FixedString:
            return true;
        case TypeIndex::LowCardinality:
            return isSupportedKeyType(*assert_cast<const DataTypeLowCardinality &>(data_type).getDictionaryType());
        case TypeIndex::Tuple:
        {
            const auto & elements = assert_cast<const DataTypeTuple &>(data_type).getElements();
            if (elements.empty())
                return false;
            for (const auto & element : elements)
            {
                if (!isSupportedKeyType(*element))
                    return false;
            }
            return true;
        }
        default:
            return false;
    }
}

FilterSortedStreamByRange::FilterSortedStreamByRange(
    SharedHeader header_,
    ExpressionActionsPtr expression_,
    String filter_column_name_,
    bool remove_filter_column_,
    bool on_totals_,
    std::optional<KeyRange> key_range_)
    : ISimpleTransform(
          header_,
          std::make_shared<const Block>(
              FilterTransform::transformHeader(*header_, &expression_->getActionsDAG(), filter_column_name_, remove_filter_column_)),
          true)
    , filter_transform(header_, expression_, filter_column_name_, remove_filter_column_, on_totals_)
{
    assertBlocksHaveEqualStructure(
        *header_, getOutputPort().getHeader(), "Expression for FilterSortedStreamByRange should not change header");

    if (key_range_ && !on_totals_ && key_range_->column_pos < header_->columns())
    {
        const auto & key_type = header_->getByPosition(key_range_->column_pos).type;
        const bool has_bound = key_range_->lower != nullptr || key_range_->upper != nullptr;
        const bool bounds_valid = key_type && isSupportedKeyType(*key_type)
            && (!key_range_->lower || (key_range_->lower->size() == 1 && isCompatibleBoundColumn(*key_type, *key_range_->lower)))
            && (!key_range_->upper || (key_range_->upper->size() == 1 && isCompatibleBoundColumn(*key_type, *key_range_->upper)));
        if (has_bound && bounds_valid)
            key_range = std::move(key_range_);
    }
}

void FilterSortedStreamByRange::onCancel() noexcept
{
    ISimpleTransform::onCancel();
    /// The pipeline cancels only this outer processor, so forward the cancellation
    /// into the inner FilterTransform to interrupt long-running functions in its expression.
    filter_transform.cancel();
}

bool FilterSortedStreamByRange::stopIfCancelled(Chunk & chunk)
{
    if (!isCancelled())
        return false;

    chunk.clear();
    stopReading();
    return true;
}

FilterSortedStreamByRange::KeyRangeDecision FilterSortedStreamByRange::classifyByKeyRange(const Chunk & chunk) const
{
    const UInt64 rows = chunk.getNumRows();
    if (!key_range || rows == 0 || isVirtualRow(chunk))
        return KeyRangeDecision::NotApplicable;

    const auto & columns = chunk.getColumns();
    if (key_range->column_pos >= columns.size())
        return KeyRangeDecision::NotApplicable;

    const IColumn & key = *columns[key_range->column_pos];
    const size_t last = rows - 1;

    /// A layer with an ascending table key (`SplitPartsByRanges::in_reverse_order == false`) can still
    /// read chunks in descending key order under `ReadType::InReverseOrder` (e.g. `FINAL` with
    /// `optimize_read_in_reverse_order_final = 1`). Every chunk is monotonic in `key`, so `{0, last}`
    /// are always its minimum and maximum rows; when `key[0] == key[last]`, all rows share one key.
    size_t min_row = 0;
    size_t max_row = 0;
    if (rows > 1)
    {
        auto cmp_endpoints = tryCompareKeyAt(key, 0, key, last);
        if (!cmp_endpoints)
            return KeyRangeDecision::NotApplicable;

        if (*cmp_endpoints < 0)
        {
            min_row = 0;
            max_row = last;
        }
        else if (*cmp_endpoints > 0)
        {
            min_row = last;
            max_row = 0;
        }
    }

    if (key_range->lower)
    {
        auto cmp_min_lower = tryCompareKeyAt(key, min_row, *key_range->lower);
        if (!cmp_min_lower)
            return KeyRangeDecision::NotApplicable;

        if (*cmp_min_lower <= 0)
        {
            if (min_row == max_row)
                return KeyRangeDecision::AllDropped;

            auto cmp_max_lower = tryCompareKeyAt(key, max_row, *key_range->lower);
            if (!cmp_max_lower)
                return KeyRangeDecision::NotApplicable;

            if (*cmp_max_lower <= 0)
                return KeyRangeDecision::AllDropped;

            return KeyRangeDecision::Straddles;
        }
    }

    if (key_range->upper)
    {
        auto cmp_max_upper = tryCompareKeyAt(key, max_row, *key_range->upper);
        if (!cmp_max_upper)
            return KeyRangeDecision::NotApplicable;

        if (*cmp_max_upper <= 0)
            return KeyRangeDecision::AllPass;

        if (min_row == max_row)
            return KeyRangeDecision::AllDropped;

        auto cmp_min_upper = tryCompareKeyAt(key, min_row, *key_range->upper);
        if (!cmp_min_upper)
            return KeyRangeDecision::NotApplicable;

        if (*cmp_min_upper > 0)
            return KeyRangeDecision::AllDropped;

        return KeyRangeDecision::Straddles;
    }

    return KeyRangeDecision::AllPass;
}

void FilterSortedStreamByRange::filterFullChunk(Chunk & chunk, UInt64 rows_before_filtration)
{
    filter_transform.transform(chunk);
    /// The query was killed during the evaluation: the inner transform returned an empty chunk,
    /// and this outer transform must stop pulling further input.
    if (stopIfCancelled(chunk))
        return;
    if (chunk.getNumRows() != rows_before_filtration)
        markRangesInfoDroppedRows(chunk);
}

void FilterSortedStreamByRange::transform(Chunk & chunk)
{
    /// A task that was already dispatched by the executor when the cancellation landed still runs,
    /// so a chunk buffered in the input port can still arrive here after `KILL QUERY`. Do not enter
    /// the filter expression while cancelled: drop the chunk and stop reading. The inner
    /// `FilterTransform` observes the cancellation only once it is already inside
    /// `ExpressionActions::execute`, so without this the killed query would evaluate at least
    /// one action of the filter expression for this chunk.
    if (stopIfCancelled(chunk))
        return;

    const UInt64 rows_before_filtration = chunk.getNumRows();

    switch (classifyByKeyRange(chunk))
    {
        case KeyRangeDecision::AllPass:
            return;
        case KeyRangeDecision::AllDropped:
            /// Detach columns while preserving `ChunkInfos`, then mark dropped rows on a CoW copy of `MarkRangesInfo`.
            chunk.detachColumns();
            markRangesInfoDroppedRows(chunk);
            return;
        case KeyRangeDecision::Straddles:
            filterFullChunk(chunk, rows_before_filtration);
            return;
        case KeyRangeDecision::NotApplicable:
            break;
    }

    if (rows_before_filtration < 2)
    {
        filterFullChunk(chunk, rows_before_filtration);
        return;
    }

    // Evaluate expression on just the first and the last row.
    // If both of them satisfies conditions, then skip calculation for all the rows in between.
    auto quick_check_columns = chunk.cloneEmptyColumns();
    auto src_columns = chunk.detachColumns();
    for (auto row : {static_cast<UInt64>(0), rows_before_filtration - 1})
    {
        for (size_t col = 0; col < quick_check_columns.size(); ++col)
            quick_check_columns[col]->insertFrom(*src_columns[col].get(), row);
    }
    chunk.setColumns(std::move(quick_check_columns), 2);
    filter_transform.transform(chunk);

    /// The query was killed while the probe was being evaluated: the inner transform returned
    /// an empty chunk, which must not be mistaken for a failed quick check — that would re-run
    /// the full expression on the whole chunk just to unwind. Return an empty chunk instead.
    if (stopIfCancelled(chunk))
        return;

    const bool all_rows_will_pass_filter = chunk.getNumRows() == 2;

    chunk.setColumns(std::move(src_columns), rows_before_filtration);

    // Not all rows satisfy conditions.
    if (!all_rows_will_pass_filter)
    {
        /// Same as before the probe: the cancellation can land while the range predicate of the
        /// probe is being evaluated, and the fallback call re-evaluates the predicate for the whole
        /// chunk — do not start it when cancelled.
        if (stopIfCancelled(chunk))
            return;

        filterFullChunk(chunk, rows_before_filtration);
    }
}

}
