#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/replaceNegativeZeros.h>
#include <Core/SortCursor.h>
#include <DataTypes/DataTypeNullable.h>
#include <Interpreters/sortBlock.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Transforms/PartialSortingTransform.h>
#include <Common/HashTable/Hash.h>
#include <Common/PODArray.h>
#include <Common/iota.h>
#include <Common/logger_useful.h>

namespace DB
{

namespace
{

/// Sort key columns can be constant only at runtime (e.g. after `optimize_constant_columns_after_filter`),
/// and a column can be constant in one chunk and full in another. Materialize them for the comparison with the threshold:
/// `ColumnConst::compareColumn` ignores `row_indexes`, which breaks the multi-column comparison, and `ColumnConst::compareAt`
/// expects the other column to be `ColumnConst` as well, which a threshold saved from a full column is not.
/// `holder` keeps the materialized columns alive while the raw pointers are used.
ColumnRawPtrs extractRawColumns(const Block & block, const PositionalSortDescription & description, Columns & holder)
{
    size_t size = description.size();
    ColumnRawPtrs result(size);
    holder.resize(size);

    for (size_t i = 0; i < size; ++i)
    {
        holder[i] = block.safeGetByPosition(description[i].column_number).column->convertToFullColumnIfConst();
        result[i] = holder[i].get();
    }

    return result;
}

size_t getFilterMask(const ColumnRawPtrs & raw_block_columns, const Columns & threshold_columns,
                     const PositionalSortDescription & description, size_t num_rows, IColumn::Filter & filter,
                     PaddedPODArray<UInt64> & rows_to_compare, PaddedPODArray<Int8> & compare_results, bool keep_equal)
{
    filter.resize(num_rows);
    compare_results.resize(num_rows);

    if (description.size() == 1)
    {
        /// Fast path for single column
        raw_block_columns[0]->compareColumn(*threshold_columns[0], 0, nullptr, compare_results,
                              description[0].direction, description[0].nulls_direction);
    }
    else
    {
        rows_to_compare.resize(num_rows);
        iota(rows_to_compare.data(), num_rows, UInt64(0));

        size_t size = description.size();
        for (size_t i = 0; i < size; ++i)
        {
            raw_block_columns[i]->compareColumn(*threshold_columns[i], 0, &rows_to_compare, compare_results,
                                  description[i].direction, description[i].nulls_direction);

            if (rows_to_compare.empty())
                break;
        }
    }

    size_t result_size_hint = 0;

    for (size_t i = 0; i < num_rows; ++i)
    {
        /// Leave only rows that are less then row from rhs.
        filter[i] = compare_results[i] < (keep_equal ? 1 : 0);
        result_size_hint += filter[i];
    }

    return result_size_hint;
}

int compareWithThreshold(
    const ColumnRawPtrs & raw_block_columns,
    size_t row,
    const Columns & threshold_columns,
    const PositionalSortDescription & sort_description,
    size_t num_columns)
{
    chassert(raw_block_columns.size() == threshold_columns.size());
    chassert(raw_block_columns.size() == sort_description.size());
    chassert(num_columns <= raw_block_columns.size());

    for (size_t i = 0; i < num_columns; ++i)
    {
        int res = sort_description[i].direction * raw_block_columns[i]->compareAt(row, 0, *threshold_columns[i], sort_description[i].nulls_direction);

        if (res != 0)
            return res;
    }

    return 0;
}

}

TopKThresholdCollector::TopKThresholdCollector(
    TopKThresholdTrackerPtr tracker_,
    const SortColumnOrder & description_,
    size_t limit_,
    ColumnNumbers group_columns_,
    UInt64 group_length_)
    : tracker(std::move(tracker_))
    , description(description_)
    , limit(limit_)
    , group_columns(std::move(group_columns_))
    , group_length(group_length_)
{
    chassert(tracker);
    chassert(limit > 0);
}

bool TopKThresholdCollector::isSupportedType(const IDataType & type)
{
    const IDataType * value_type = &type;
    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(value_type))
        value_type = nullable_type->getNestedType().get();

    /// `__topKFilter` drops `nan` rows (https://github.com/ClickHouse/ClickHouse/issues/116705).
    if (isFloat(*value_type))
        return false;

    return value_type->isValueRepresentedByNumber() || isStringOrFixedString(*value_type);
}

int TopKThresholdCollector::compare(const IColumn & lhs, size_t lhs_row, const IColumn & rhs, size_t rhs_row) const
{
    if (description.collator)
        return description.direction
            * lhs.compareAtWithCollation(lhs_row, rhs_row, rhs, description.nulls_direction, *description.collator);
    return description.direction * lhs.compareAt(lhs_row, rhs_row, rhs, description.nulls_direction);
}

ColumnPtr TopKThresholdCollector::getBoundary()
{
    std::lock_guard lock(mutex);
    return boundary;
}

void TopKThresholdCollector::compactAndPublish()
{
    ColumnPtr kept;
    PaddedPODArray<UInt32> kept_groups;
    if (group_length)
        kept = takeGroupValues(kept_groups);
    else
        kept = std::move(values);

    IColumn::Permutation perm;
    if (kept->size() >= limit)
    {
        auto direction = description.direction == -1 ? IColumn::PermutationSortDirection::Descending
                                                     : IColumn::PermutationSortDirection::Ascending;
        if (description.collator)
            kept->getPermutationWithCollation(
                *description.collator, direction, IColumn::PermutationSortStability::Unstable, limit, description.nulls_direction, perm);
        else
            kept->getPermutation(direction, IColumn::PermutationSortStability::Unstable, limit, description.nulls_direction, perm);

        kept = kept->permute(perm, limit);

        Field value;
        kept->get(limit - 1, value);
        tracker->testAndSet(value);
        boundary = kept->cut(limit - 1, 1);
        boundary_version.fetch_add(1, std::memory_order_relaxed);
    }

    if (group_length)
    {
        values = kept->cloneEmpty();
        values->reserve(2 * limit);
        for (size_t row = 0; row < kept->size(); ++row)
            addToGroup(*kept, row, kept_groups[perm.empty() ? row : perm[row]]);
    }
    else
        values = IColumn::mutate(std::move(kept));
    rows_after_compaction = values->size();
}

void TopKThresholdCollector::add(const IColumn & sorted, const Block & sorted_block, const IColumn * last_boundary)
{
    size_t rows = sorted.size();

    /// Only values before the published one can change it; `sorted` is sorted, so they are a prefix of it.
    if (last_boundary)
    {
        size_t lo = 0;
        size_t hi = rows;
        while (lo < hi)
        {
            size_t mid = lo + (hi - lo) / 2;
            if (compare(sorted, mid, *last_boundary, 0) < 0)
                lo = mid + 1;
            else
                hi = mid;
        }
        rows = lo;
    }
    if (rows == 0)
        return;

    PaddedPODArray<UInt32> groups;
    if (group_length)
    {
        /// `LimitByGroupFilter` groups by these columns, so rows of one of its groups have one hash here.
        groups.assign(rows, WEAK_HASH32_INITIAL_VALUE);
        for (size_t position : group_columns)
        {
            auto column = removeSpecialRepresentations(sorted_block.getByPosition(position).column->convertToFullColumnIfConst());
            replaceNegativeZeros(column)->computeHashInto(0, rows, groups.data(), false);
        }
    }

    if (!last_boundary)
        mutex.lock();
    else if (!mutex.try_lock())
        return;
    std::lock_guard lock(mutex, std::adopt_lock);

    /// An exception like `MEMORY_LIMIT_EXCEEDED` can leave the groups inconsistent while other streams still add
    /// values. The collector then stays `failed` and adds no more values.
    if (failed)
        return;
    failed = true;

    if (!values)
        values = sorted.cloneEmpty();

    if (group_length)
    {
        for (size_t row = 0; row < rows; ++row)
            addToGroup(sorted, row, groups[row]);
    }
    else
        values->insertRangeFrom(sorted, 0, rows);

    const bool can_publish = values->size() - replaced_rows >= limit && values->size() >= rows_after_compaction + limit;
    if (can_publish || replaced_rows >= std::max<size_t>(limit, 1024))
        compactAndPublish();

    failed = false;
}

void TopKThresholdCollector::addToGroup(const IColumn & source, size_t source_row, UInt32 group)
{
    GroupSlots::LookupResult it = nullptr;
    bool inserted = false;
    group_slots.emplace(group, it, inserted);
    if (inserted)
    {
        it->getMapped() = static_cast<UInt32>(slot_rows.size() / group_length);
        slot_rows.resize(slot_rows.size() + group_length);
        slot_counts.push_back(0);
    }

    UInt32 * rows = &slot_rows[it->getMapped() * group_length];
    UInt32 & count = slot_counts[it->getMapped()];
    if (count < group_length)
    {
        rows[count] = static_cast<UInt32>(values->size());
        ++count;
    }
    else
    {
        size_t last = 0;
        for (size_t i = 1; i < group_length; ++i)
            if (compare(*values, rows[i], *values, rows[last]) > 0)
                last = i;

        if (compare(source, source_row, *values, rows[last]) >= 0)
            return;
        rows[last] = static_cast<UInt32>(values->size());
        ++replaced_rows;
    }

    values->insertFrom(source, source_row);
    value_groups.push_back(group);
}

ColumnPtr TopKThresholdCollector::takeGroupValues(PaddedPODArray<UInt32> & groups)
{
    IColumn::Permutation rows;
    rows.reserve(values->size() - replaced_rows);
    for (size_t slot = 0; slot < slot_counts.size(); ++slot)
        for (size_t i = 0; i < slot_counts[slot]; ++i)
            rows.push_back(slot_rows[slot * group_length + i]);

    groups.resize(rows.size());
    for (size_t i = 0; i < rows.size(); ++i)
        groups[i] = value_groups[rows[i]];
    ColumnPtr kept = values->permute(rows, rows.size());

    values = nullptr;
    value_groups.clear();
    group_slots.clear();
    slot_rows.clear();
    slot_counts.clear();
    replaced_rows = 0;
    return kept;
}

PartialSortingTransform::PartialSortingTransform(
    SharedHeader header_, const PositionalSortDescription & description_, UInt64 limit_,
    TopKThresholdTrackerPtr threshold_tracker_, TopKThresholdCollectorPtr threshold_collector_, bool with_ties_, size_t sorted_prefix_size_)
    : ISimpleTransform(header_, header_, false)
    , description(description_)
    , limit(limit_)
    , with_ties(with_ties_)
    , has_collation(std::ranges::any_of(description_, [](const auto & column) { return column.collator != nullptr; }))
    , sorted_prefix_size(sorted_prefix_size_)
    , threshold_tracker(threshold_tracker_)
    , threshold_collector(threshold_collector_)
{
    // Sorting by no columns doesn't make sense.
    chassert(!description_.empty());
    chassert(sorted_prefix_size <= description.size());
}

void PartialSortingTransform::transform(Chunk & chunk)
{
    if (chunk.getNumRows())
    {
        // The following code works with Blocks and will lose the number of
        // rows when there are no columns. We shouldn't get such block, because
        // we have to sort by at least one column.
        chassert(chunk.getNumColumns());
    }

    if (read_rows)
        read_rows->add(chunk.getNumRows());

    /// Sorting reorders the rows, so source row numbers no longer describe them.
    chunk.getChunkInfos().extract<ChunkInfoRowNumbers>();

    auto block = getInputPort().getHeader().cloneWithColumns(chunk.detachColumns());

    /// Materialize sort key columns that are ColumnReplicated to avoid index indirection during comparison and sorting.
    for (const auto & col_desc : description)
    {
        auto & column_entry = block.getByPosition(col_desc.column_number);
        column_entry.column = convertToFullColumnIfReplicationNotUseful(column_entry.column);
    }

    /** If we've saved columns from previously blocks we could filter all rows from current block
      * which are unnecessary for sortBlock(...) because they obviously won't be in the top LIMIT rows.
      */
    if (!sort_description_threshold_columns.empty() && !threshold_tracker)
    {
        UInt64 rows_num = block.rows();
        Columns block_columns_holder;
        auto block_columns = extractRawColumns(block, description, block_columns_holder);

        size_t result_size_hint = getFilterMask(
                block_columns, sort_description_threshold_columns,
                description, rows_num, filter, rows_to_compare, compare_results, with_ties);

        /// FinishSortingTransform outputs a group of rows with an equal sorted prefix only when it receives a row of
        /// the next group. Keep such a row (the last one, the input is sorted by the prefix) although it is not needed.
        if (sorted_prefix_size && rows_num
            && compareWithThreshold(block_columns, rows_num - 1, sort_description_threshold_columns, description, sorted_prefix_size) > 0)
        {
            filter[rows_num - 1] = 1;
            ++result_size_hint;
        }

        /// Everything was filtered. Skip whole chunk.
        if (result_size_hint == 0)
            return;

        if (result_size_hint < rows_num)
        {
            for (auto & column : block)
                column.column = column.column->filter(filter, result_size_hint);
        }
    }

    /// a partial sort of most of a block is slower than a full one, the merge cuts it
    const bool sort_fully = with_ties && limit > block.rows() / 3;
    sortBlock(block, description, sort_fully ? 0 : limit, IColumn::PermutationSortStability::Unstable, with_ties);

    if (threshold_collector && block.rows())
    {
        auto sorted = removeSpecialRepresentations(
            block.safeGetByPosition(description[0].column_number).column->convertToFullColumnIfConst());

        if (UInt64 version = threshold_collector->getBoundaryVersion(); version != collector_boundary_version)
        {
            collector_boundary = threshold_collector->getBoundary();
            collector_boundary_version = version;
        }

        if (!collector_boundary || threshold_collector->isBefore(*sorted, *collector_boundary))
            threshold_collector->add(*sorted, block, collector_boundary.get());
    }

    /// Check if we can use this block for optimization.
    if (!has_collation && (min_limit_for_partial_sort_optimization <= limit || threshold_tracker) && limit <= block.rows())
    {
        /** If we filtered more than limit rows from block take block last row.
          * Otherwise take last limit row.
          *
          * If current threshold value is empty, update current threshold value.
          * If min block value is less than current threshold value, update current threshold value.
          */
        size_t min_row_to_compare = limit - 1;
        Columns raw_block_columns_holder;
        auto raw_block_columns = extractRawColumns(block, description, raw_block_columns_holder);

        if (sort_description_threshold_columns.empty() ||
            compareWithThreshold(raw_block_columns, min_row_to_compare, sort_description_threshold_columns, description, description.size()) < 0)
        {
            size_t raw_block_columns_size = raw_block_columns.size();
            Columns sort_description_threshold_columns_updated(raw_block_columns_size);

            for (size_t i = 0; i < raw_block_columns_size; ++i)
            {
                MutableColumnPtr sort_description_threshold_column_updated = raw_block_columns[i]->cloneEmpty();
                sort_description_threshold_column_updated->insertFrom(*raw_block_columns[i], min_row_to_compare);
                /// Without this, `assertTypeEquality` may fail when comparing a ColumnNullable against a ColumnReplicated (received from JOIN).
                sort_description_threshold_columns_updated[i]
                    = removeSpecialRepresentations(sort_description_threshold_column_updated->getPtr());
            }

            sort_description_threshold_columns = std::move(sort_description_threshold_columns_updated);
            if (threshold_tracker)
            {
                Field value;
                sort_description_threshold_columns[0]->get(0, value);
                threshold_tracker->testAndSet(value);
            }
        }
    }

    chunk.setColumns(block.getColumns(), block.rows());
}

}
