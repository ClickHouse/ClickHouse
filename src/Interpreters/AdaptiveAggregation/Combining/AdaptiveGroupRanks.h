#pragma once

#include <array>
#include <span>

#include <base/defines.h>
#include <base/types.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveRowSelection.h>

namespace DB
{

/// How many ordering groups the records of a row selection keep the best rows of (see
/// `AdaptiveRowSelection::ordering_groups`). The kernels of one group run without a loop over the groups,
/// which those of several groups take from the selection.
enum class AdaptiveMissOrdering : UInt8
{
    none,
    one,
    several,
};

/// The ranks of the current block's rows in the ordering groups of a row selection, as a frozen kernel
/// compares them (see `AdaptiveMissCombiner` and `AdaptiveRunCombiner`). A group reads the ranks of its
/// ordering column, which the column's groups share (see `AdaptiveRowSelectionRanks`), complemented when its
/// direction is not that of the column's ranks. The kernel ranks the rows as far as it compares them, and then
/// takes the ranks: a column's ranks take their place at its first ranked row of the block, so the kernel
/// takes them once a row is ranked in every column. Group 0 reads its column's ranks as they are, so a kernel
/// of one group keeps one pointer and never complements, and a kernel without groups keeps nothing. Every
/// member is inlined, the constructor too: the kernel keeps the ranks in the registers of its loop.
template <AdaptiveMissOrdering ordering>
class AdaptiveGroupRanks
{
public:
    /// The most groups of the kind, by which a combiner sizes what it keeps per group.
    static constexpr size_t max_groups
        = ordering == AdaptiveMissOrdering::several ? adaptive_max_ordering_groups : (ordering == AdaptiveMissOrdering::one ? 1 : 0);

    /// `column_ranks_` are the producer's ranks of the ordering columns, of which the first ones serve
    /// `selection`, the aggregation's row selection, which a kind with ordering groups requires.
    ALWAYS_INLINE AdaptiveGroupRanks(std::span<AdaptiveRowSelectionRanks> column_ranks_, const AdaptiveRowSelection * selection)
        : column_ranks(selection ? column_ranks_.first(selection->ordering_columns.size()) : std::span<AdaptiveRowSelectionRanks>{})
        , group_count(selection ? selection->ordering_groups.size() : 0)
    {
        chassert((ordering == AdaptiveMissOrdering::none) == (group_count == 0));
        chassert((ordering == AdaptiveMissOrdering::one) == (group_count == 1));
        if constexpr (ordering == AdaptiveMissOrdering::several)
        {
            for (size_t group = 0; group < group_count; ++group)
            {
                group_columns[group] = selection->ordering_groups[group].column;
                group_complements[group] = selection->ordering_groups[group].complemented ? -1 : 0;
            }
        }
    }

    /// The number of groups: a constant for the kernels of one group, so that their loops over the groups
    /// compile to the code of one group.
    [[nodiscard]] size_t ALWAYS_INLINE groups() const
    {
        if constexpr (ordering == AdaptiveMissOrdering::one)
            return 1;
        else
            return group_count;
    }

    /// Ranks the rows of the block before `end` in every column (see `AdaptiveRowSelectionRanks::rankUpTo`).
    void ALWAYS_INLINE rankUpTo(size_t end)
    {
        for (auto & ranks : column_ranks)
            ranks.rankUpTo(end);
    }

    /// Ranks all the rows of the block in every column.
    void ALWAYS_INLINE rankAll()
    {
        for (auto & ranks : column_ranks)
            ranks.rankAll();
    }

    /// Ranks the chunk of `row` in every column (see `AdaptiveRowSelectionRanks::rankChunkOf`).
    void ALWAYS_INLINE rankChunkOf(size_t row)
    {
        for (auto & ranks : column_ranks)
            ranks.rankChunkOf(row);
    }

    /// Takes the ranks of every group from its column. The caller guarantees that a row of the block is
    /// ranked in every column.
    void ALWAYS_INLINE take()
    {
        for (size_t group = 0; group < groups(); ++group)
            group_ranks[group] = column_ranks[columnOf(group)].data();
    }

    /// Whether the ranks are taken. They stay null until then, so the test needs no flag of its own, which
    /// would take a register of the kernel's loop.
    [[nodiscard]] bool ALWAYS_INLINE taken() const { return group_ranks[0] != nullptr; }

    /// The rank of `row` in group `group`. The caller guarantees that the row is ranked and the ranks are
    /// taken.
    [[nodiscard]] Int64 ALWAYS_INLINE of([[maybe_unused]] size_t group, size_t row) const
    {
        if constexpr (ordering == AdaptiveMissOrdering::one)
            return group_ranks[0][row];
        else
            return group_ranks[group][row] ^ group_complements[group];
    }

private:
    static constexpr size_t max_several_groups = ordering == AdaptiveMissOrdering::several ? adaptive_max_ordering_groups : 0;

    [[nodiscard]] size_t ALWAYS_INLINE columnOf([[maybe_unused]] size_t group) const
    {
        if constexpr (ordering == AdaptiveMissOrdering::one)
            return 0;
        else
            return group_columns[group];
    }

    const std::span<AdaptiveRowSelectionRanks> column_ranks;
    const size_t group_count;
    std::array<const Int64 *, max_groups> group_ranks{};
    /// The column and the complement of each group of a kernel of several groups: -1 for a group that reads
    /// its column's ranks complemented, and 0 for the others.
    std::array<size_t, max_several_groups> group_columns{};
    std::array<Int64, max_several_groups> group_complements{};
};

}
