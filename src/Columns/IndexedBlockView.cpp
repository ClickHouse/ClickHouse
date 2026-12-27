#include <Columns/IndexedBlockView.h>

#include <Common/typeid_cast.h>

#include <algorithm>
#include <ranges>


namespace DB
{

IndexedBlockView::CachedColumn & IndexedBlockView::cacheAt(size_t position)
{
    if (cache.empty())
        cache.resize(columns.size());
    return cache[position];
}

const ColumnPtr & IndexedBlockView::full(size_t position)
{
    const ColumnPtr & column = columns.at(position);
    if (!column->isReplicated())
        return column;
    auto & full_column = cacheAt(position).full;
    if (!full_column)
        full_column = column->convertToFullColumnIfReplicated();
    return full_column;
}

IndexedBlockView::Group & IndexedBlockView::groupOf(size_t position)
{
    auto & cached = cacheAt(position).group;
    if (cached)
        return *cached;

    const auto & replicated = typeid_cast<const ColumnReplicated &>(*columns[position]);

    /// Check for a shared index before comparing any indexes by content.
    auto it = std::ranges::find_if(groups, [&](const Group & group)
    {
        return group.first.getIndexLayout() == replicated.getIndexLayout();
    });
    if (it == groups.end())
        it = std::ranges::find_if(groups, [&](const Group & group) { return group.first.hasSameIndexesAs(replicated); });

    if (it == groups.end())
        cached = &groups.emplace_back(replicated);
    else
        cached = &*it;
    return *cached;
}

std::optional<IndexedValues> IndexedBlockView::findValues(std::span<const size_t> positions)
{
    return findValuesImpl(positions, /*referenced_only=*/false);
}

std::optional<IndexedValues> IndexedBlockView::findReferencedValues(size_t first, size_t count)
{
    return findValuesImpl(std::views::iota(first, first + count), /*referenced_only=*/true);
}

template <typename Positions>
std::optional<IndexedValues> IndexedBlockView::findValuesImpl(Positions positions, bool referenced_only)
{
    Columns values;
    auto * group = findGroup(positions, values);
    if (!group)
        return {};

    /// A caller that follows the indexes can reuse the dictionary. If it has more entries
    /// than this block has rows, compact it anyway. A hash lookup cache with one slot per
    /// position should need at most as many slots as there are input rows.
    if (!referenced_only && values.front()->size() <= group->first.size())
        return IndexedValues{.values = std::move(values), .indexes = group->first.getIndexes()};

    if (!group->compaction)
        group->compaction = group->first.buildCompaction();

    selectValues(positions, values, *group->compaction);
    return IndexedValues{.values = std::move(values), .indexes = ColumnIndex(group->compaction->compact_indexes)};
}

std::optional<Columns> IndexedBlockView::findReferencedValuesOnly(size_t first, size_t count)
{
    const auto positions = std::views::iota(first, first + count);
    Columns values;
    auto * group = findGroup(positions, values);
    if (!group)
        return {};

    if (group->compaction)
        selectValues(positions, values, *group->compaction);
    else
        selectValues(positions, values, group->first.getIndexes().buildSelection(values.front()->size()));
    return values;
}

template <typename Positions>
IndexedBlockView::Group * IndexedBlockView::findGroup(Positions positions, Columns & values)
{
    if (positions.empty())
        return nullptr;
    for (const size_t position : positions)
    {
        if (!columns.at(position)->isReplicated())
            return nullptr;
    }

    Group & group = groupOf(positions.front());
    values.reserve(positions.size());
    for (const size_t position : positions)
    {
        if (&groupOf(position) != &group)
            return nullptr;
        values.push_back(typeid_cast<const ColumnReplicated &>(*columns[position]).getNestedColumn());
    }

    /// Require at least two rows per referenced position on average to offset the index reads.
    /// With six rows, up to three positions qualify even in a dictionary of 10,000 entries.
    if (!group.references_few_values)
        group.references_few_values = group.first.referencesAtMost(group.first.size() / 2);
    return *group.references_few_values ? &group : nullptr;
}

template <typename Positions>
void IndexedBlockView::selectValues(Positions positions, Columns & values, const ColumnIndex::Selection & selection)
{
    for (size_t i = 0; i < positions.size(); ++i)
    {
        auto & compact = cache[positions[i]].compact;
        if (!compact)
            compact = selection.apply(values[i]);
        values[i] = compact;
    }
}

bool IndexedBlockView::readSameRows(size_t lhs, size_t rhs)
{
    if (!columns.at(lhs)->isReplicated() || !columns.at(rhs)->isReplicated())
        return false;
    return &groupOf(lhs) == &groupOf(rhs);
}

}
