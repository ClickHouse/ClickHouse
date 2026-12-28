#include <Columns/ColumnBatch.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Common/assert_cast.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <ranges>

namespace DB
{

ColumnPtr ColumnBatch::Transform::apply(const ColumnPtr & column)
{
    const auto * replicated = typeid_cast<const ColumnReplicated *>(column.get());
    if (!replicated)
        return select(column);

    const auto & indexes = replicated->getIndexesColumn();
    auto it = transformed_indexes.find(indexes);
    if (it == transformed_indexes.end())
        it = transformed_indexes.emplace(indexes, select(indexes)).first;

    return ColumnReplicated::create(replicated->getNestedColumn(), it->second);
}

void ColumnBatch::apply(std::function<ColumnPtr(const ColumnPtr &)> select)
{
    Transform transform(std::move(select));
    forEach([&](ColumnPtr & column) { column = transform.apply(column); });
}

void ColumnBatch::cut(size_t start, size_t length)
{
    apply([=](const ColumnPtr & column) { return column->cut(start, length); });
}

void ColumnBatch::filter(IColumn::FilterView filter, size_t result_size)
{
    apply([&](const ColumnPtr & column)
    {
        return column->isConst() ? column->cut(0, result_size) : column->filter(filter, result_size);
    });
}

void ColumnBatch::index(const IColumn & indexes, size_t limit)
{
    apply([&](const ColumnPtr & column) { return column->index(indexes, limit); });
}

void ColumnBatch::indexLazily(const ColumnPtr & indexes)
{
    Transform gather([&](const ColumnPtr & column) { return column->index(*indexes, 0); });
    forEach([&](ColumnPtr & column)
    {
        if (column->isConst() || column->isReplicated())
            column = gather.apply(column);
        else
            column = ColumnReplicated::create(column, indexes);
    });
}

void ColumnBatch::permute(IColumn::PermutationView permutation, size_t limit)
{
    apply([&](const ColumnPtr & column) { return column->permute(permutation, limit); });
}

ColumnBatch::Replicator::Replicator(IColumn::OffsetsView offsets_, Replication mode_)
    : offsets(offsets_)
    , mode(mode_)
    , is_identity(offsets.empty() || (offsets.back() == offsets.size()
        && std::ranges::equal(offsets, std::views::iota(size_t{1}, offsets.size() + 1))))
    , replicate([offsets_](const ColumnPtr & column) { return column->replicate(offsets_); })
{
}

ColumnPtr ColumnBatch::Replicator::apply(const ColumnPtr & column)
{
    if (is_identity)
        return column;

    if (mode == Replication::Eager || column->isReplicated() || column->isConst()
        || (mode == Replication::Lazy && !ColumnReplicated::isUsefulFor(*column)))
        return replicate.apply(column);

    if (!indexes)
        indexes = ColumnIndex::createFromOffsets(offsets);
    return ColumnReplicated::create(column, indexes);
}

VectorWithMemoryTracking<Columns> ColumnBatch::scatter(const Columns & source, size_t num_parts, IColumn::SelectorView selector)
{
    VectorWithMemoryTracking<Columns> parts(num_parts);
    for (auto & part : parts)
        part.reserve(source.size());

    UnorderedMapWithMemoryTracking<const IColumn *, Columns> scattered_indexes;
    for (const auto & column : source)
    {
        if (const auto * replicated = typeid_cast<const ColumnReplicated *>(column.get()))
        {
            const auto & indexes = replicated->getIndexesColumn();
            auto [it, inserted] = scattered_indexes.try_emplace(indexes.get());
            if (inserted)
            {
                it->second.reserve(num_parts);
                for (auto & indexes_part : indexes->scatter(num_parts, selector))
                    it->second.push_back(std::move(indexes_part));
            }
            for (size_t i = 0; i < num_parts; ++i)
                parts[i].push_back(ColumnReplicated::create(replicated->getNestedColumn(), it->second[i]));
        }
        else
        {
            auto column_parts = column->scatter(num_parts, selector);
            for (size_t i = 0; i < num_parts; ++i)
                parts[i].push_back(std::move(column_parts[i]));
        }
    }
    return parts;
}

namespace
{

/// For each input slice, two columns must use the same index buffer and number of stored
/// values to share a compaction. Even then, the output indexes can differ. For example,
/// city and price might share indexes after a `JOIN`, but only city reuses its values
/// across chunks. Price must add an offset to the indexes of the second chunk.
struct ReplicatedGroup
{
    VectorWithMemoryTracking<ColumnReplicated::IndexLayout> layouts;
    bool shared_values = true;

    auto operator<=>(const ReplicatedGroup &) const = default;
};

using ReplicatedGroups = MapWithMemoryTracking<ReplicatedGroup, VectorWithMemoryTracking<size_t>>;

ReplicatedGroups findReplicatedGroups(std::span<const ColumnBatch::Slice> slices)
{
    ReplicatedGroups groups;
    const auto & first_columns = slices.front().columns;
    for (size_t position = 0; position < first_columns.size(); ++position)
    {
        const auto * first = typeid_cast<const ColumnReplicated *>(first_columns[position].get());
        if (!first)
            continue;

        ReplicatedGroup group;
        group.layouts.reserve(slices.size());
        for (const auto & slice : slices)
        {
            const auto * column = typeid_cast<const ColumnReplicated *>(slice.columns[position].get());

            /// Mixed representations, including sparse fields of tuples, need ordinary normalization.
            if (!column || !column->structureEquals(*first))
                break;

            group.layouts.push_back(column->getIndexLayout());
            group.shared_values &= column->sharesValuesWith(*first);
        }

        if (group.layouts.size() == slices.size())
            groups[std::move(group)].push_back(position);
    }
    return groups;
}

const ColumnReplicated & replicated(const ColumnBatch::Slice & slice, size_t position)
{
    return assert_cast<const ColumnReplicated &>(*slice.columns[position]);
}

/// Filtering copies each selected value twice, first into a temporary column and then
/// into the result. Copying all values once can be cheaper when most are used.
bool canKeepValues(const ColumnBatch::Slice & slice, std::span<const size_t> positions)
{
    const auto & first = replicated(slice, positions.front());
    const size_t values = first.getNestedColumn()->size();
    if (slice.length != first.size() || values / 2 > slice.length)
        return false;

    const auto used = first.getIndexes().getUsedRows(values);
    if (!used.filter)
        return true;
    if (used.count < values - used.count)
        return false;

    /// With values ['a', 1 MiB string] and indexes [0, 0], half the positions account
    /// for almost none of the bytes. All columns sharing this mapping must agree to keep it.
    for (size_t position : positions)
    {
        const auto & data = replicated(slice, position).getNestedColumn();
        if (data->isFixedAndContiguous())
            continue;

        size_t unused_bytes = 0;
        const size_t budget = data->byteSize() / 2;
        for (size_t i = 0; i < values; ++i)
        {
            if ((*used.filter)[i])
                continue;
            unused_bytes += data->byteSizeAt(i);
            if (unused_bytes > budget)
                return false;
        }
    }
    return true;
}

void concatenateReplicatedGroup(
    std::span<ColumnBatch::Slice> slices, std::span<const size_t> positions, bool shared_values, Columns & result)
{
    if (shared_values)
    {
        ColumnIndex indexes;
        for (const auto & slice : slices)
            indexes.insertIndexesRange(*replicated(slice, positions.front()).getIndexesColumn(), slice.offset, slice.length);
        for (size_t position : positions)
            result[position] = ColumnReplicated::create(replicated(slices.front(), position).getNestedColumn(), indexes.getIndexes());
        return;
    }

    const bool keep_values = std::ranges::all_of(slices, [&](const auto & slice) { return canKeepValues(slice, positions); });
    const auto select = [&](const ColumnBatch::Slice & slice)
    {
        const auto & first = replicated(slice, positions.front());
        return keep_values
            ? first.getIndexes().keepAllValues(first.getNestedColumn()->size())
            : first.buildCompaction(slice.offset, slice.length);
    };

    /// Release the first slice's wrappers so we can append directly to its values
    /// and indexes when they have no other owners.
    auto & front = slices.front();
    auto initial = select(front);
    slices = slices.subspan(1);
    MutableColumns nested_columns;
    nested_columns.reserve(positions.size());
    VectorWithMemoryTracking<ColumnPtr> sources;
    for (size_t position : positions)
    {
        auto values = initial.apply(replicated(front, position).getNestedColumn());
        front.columns[position].reset();
        auto column = IColumn::mutate(std::move(values));
        if (keep_values)
        {
            sources.clear();
            for (const auto & slice : slices)
                sources.push_back(replicated(slice, position).getNestedColumn());
            column->prepareForSquashing(sources, /* factor */ 1);
        }
        nested_columns.push_back(std::move(column));
    }
    ColumnIndex indexes(IColumn::mutate(std::move(initial.compact_indexes)));

    /// Shift each slice's indexes past the values already appended. After `[Paris, Rome]`,
    /// a slice with values `[London]` and indexes `[0, 0]` appends indexes `[2, 2]`.
    for (const auto & slice : slices)
    {
        const auto & first = replicated(slice, positions.front());
        const auto compact = select(slice);
        if (!compact.compact_size)
            continue;

        /// Only one compacted column needs to be alive while appending this slice.
        const size_t shift = nested_columns.front()->size();
        for (size_t i = 0; i < positions.size(); ++i)
        {
            const auto & values = replicated(slice, positions[i]).getNestedColumn();
            chassert(values->size() == first.getNestedColumn()->size());
            nested_columns[i]->insertRangeFrom(*compact.apply(values), 0, compact.compact_size);
        }
        indexes.insertIndexesRangeWithShift(*compact.compact_indexes, 0, slice.length, shift, shift + compact.compact_size - 1);
    }

    for (size_t i = 0; i < positions.size(); ++i)
        result[positions[i]] = ColumnReplicated::create(ColumnPtr(std::move(nested_columns[i])), indexes.getIndexes());
}

}

Columns ColumnBatch::concatenate(VectorWithMemoryTracking<Slice> slices)
{
    if (slices.empty())
        return {};

    auto & front = slices.front();
    const size_t num_columns = front.columns.size();
    if (!num_columns)
        return {};

    const bool front_is_whole = front.offset == 0 && front.length == front.columns.front()->size();
    Columns result(num_columns);
    for (const auto & [group, positions] : findReplicatedGroups(slices))
        concatenateReplicatedGroup(slices, positions, group.shared_values, result);

    for (size_t position = 0; position != num_columns; ++position)
    {
        if (result[position])
            continue;

        auto & front_column = front.columns[position];
        ColumnPtr first_part = front_is_whole ? std::move(front_column) : front_column->cut(front.offset, front.length);

        VectorWithMemoryTracking<ColumnPtr> source_columns;
        source_columns.reserve(slices.size() - 1);
        bool same_structure = true;
        for (size_t slice_index = 1; slice_index < slices.size(); ++slice_index)
        {
            /// A tuple can have sparse fields even when `isSparse` is false for the tuple.
            auto & slice = slices[slice_index];
            auto & source = slice.columns[position];
            same_structure &= source->structureEquals(*first_part);

            /// A single row can complete an insert block. Cut before expanding a replicated
            /// source so both conversion and `prepareForSquashing` see just the requested rows.
            if (slice.length != source->size())
                source = source->cut(slice.offset, slice.length);
            source_columns.emplace_back(std::move(source));
        }

        if (!same_structure)
        {
            first_part = removeSpecialRepresentations(first_part->convertToFullColumnIfConst());
            for (auto & column : source_columns)
                column = removeSpecialRepresentations(column->convertToFullColumnIfConst());
        }
        else if (first_part->isConst())
        {
            /// Consecutive constants can differ. `ColumnConst::insertRangeFrom` only
            /// increments the row count and ignores the incoming value.
            first_part = first_part->convertToFullColumnIfConst();
            for (auto & column : source_columns)
                column = column->convertToFullColumnIfConst();
        }

        MutableColumnPtr column = IColumn::mutate(std::move(first_part));
        column->prepareForSquashing(source_columns, /* factor */ 1);
        for (auto & source : source_columns)
        {
            column->insertRangeFrom(*source, 0, source->size());
            source.reset();
        }
        result[position] = std::move(column);
    }

    return result;
}

void ColumnBatch::materializeIfNotUseful()
{
    optimizeReplicatedColumns(ReplicatedValues::Keep);
}

void ColumnBatch::compactReplicatedColumns()
{
    optimizeReplicatedColumns(ReplicatedValues::DropUnused);
}

void ColumnBatch::compactForBuffering()
{
    optimizeReplicatedColumns(ReplicatedValues::KeepSharedIfSmaller);
}

void ColumnBatch::optimizeReplicatedColumns(ReplicatedValues policy)
{
    MapWithMemoryTracking<ColumnReplicated::IndexLayout, VectorWithMemoryTracking<ColumnPtr *>> groups;
    forEach([&](ColumnPtr & column)
    {
        const auto * replicated = typeid_cast<const ColumnReplicated *>(column.get());
        if (!replicated)
            return;

        const auto & values = replicated->getNestedColumn();
        if (!ColumnReplicated::isUsefulFor(*values))
        {
            column = replicated->convertToFullColumnIfReplicated();
            return;
        }

        /// Chunks with indexes [0, 2, 0, 2] and [0, 1, 0, 1] can share [Paris, London, Rome].
        /// Compacting each separately would turn one dictionary into two. Another owner is
        /// only a hint that sharing is possible, so bound the retained rows and bytes too.
        if (policy == ReplicatedValues::KeepSharedIfSmaller && values->use_count() > 1
            && values->size() <= replicated->size() && values->byteSize() <= replicated->estimateByteSizeOfFull())
            return;

        /// More rows than stored values guarantees a repeat without scanning the indexes.
        if (policy != ReplicatedValues::Keep || values->size() >= replicated->size())
            groups[replicated->getIndexLayout()].push_back(&column);
    });

    /// Both the repetition check and the selection depend on the mapping alone.
    for (const auto & [_, group] : groups)
    {
        const auto & first = assert_cast<const ColumnReplicated &>(**group.front());
        if (!first.empty() && !first.referencesAtMost(first.size() - 1))
        {
            for (auto * column : group)
                *column = (*column)->convertToFullColumnIfReplicated();
            continue;
        }
        if (policy == ReplicatedValues::Keep)
            continue;

        const auto compaction = first.buildCompaction();
        if (compaction.keepsAllRows())
            continue;

        for (auto * column : group)
        {
            const auto & values = assert_cast<const ColumnReplicated &>(**column).getNestedColumn();
            *column = ColumnReplicated::create(compaction.apply(values), compaction.compact_indexes);
        }
    }
}

void ColumnBatch::shareEqualIndexes()
{
    VectorWithMemoryTracking<const ColumnReplicated *> groups;
    forEach([&](ColumnPtr & column)
    {
        const auto * replicated = typeid_cast<const ColumnReplicated *>(column.get());
        if (!replicated)
            return;

        auto it = std::ranges::find_if(groups, [&](const auto * first) { return first->hasSameIndexesAs(*replicated); });
        if (it == groups.end())
            groups.push_back(replicated);
        else if ((*it)->getIndexesColumn().get() != replicated->getIndexesColumn().get())
            column = ColumnReplicated::create(replicated->getNestedColumn(), (*it)->getIndexesColumn());
    });
}

}
