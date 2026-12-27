#pragma once

#include <Columns/ColumnIndex.h>
#include <Columns/ColumnReplicated.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <optional>
#include <span>


namespace DB
{

/// A set of columns with one row mapping. For requested column `k`, logical row `i`
/// reads `values[k][indexes[i]]`. Different positions can hold equal values.
struct IndexedValues
{
    Columns values;
    ColumnIndex indexes;
};

/// Read one or more columns of an immutable block. Keep the block alive for the life
/// of the view. Here `positions` selects columns in the block, and `indexes` selects
/// stored values within those columns.
///
///     city values = [Paris, London, Rome]
///     indexes     = [2, 0, 2, 0]
///
/// For this city column, choose how to read the result.
///   - `findValues` can reuse the original values and indexes. A `GROUP BY` follows
///     the indexes and never creates a group for London.
///   - `findReferencedValues` gives `[Paris, Rome]` and `[1, 0, 1, 0]`. A caller
///     probing a join can look up each key once and replay matches in row order.
///   - `findReferencedValuesOnly` gives just `[Paris, Rome]` for insertion into a set.
///   - `full` expands the rows to `[Rome, Paris, Rome, Paris]`.
///
/// Reuse the view across consumers to expand each column at most once and to share
/// one compaction across columns with the same row mapping.
class IndexedBlockView
{
public:
    explicit IndexedBlockView(const Columns & columns_) : columns(columns_) {}
    IndexedBlockView(Columns &&) = delete;

    /// Entries of `cache` point into this view's list of groups.
    IndexedBlockView(const IndexedBlockView &) = delete;
    IndexedBlockView & operator=(const IndexedBlockView &) = delete;

    [[nodiscard]] const Columns & getColumns() const { return columns; }

    /// Expand a `ColumnReplicated` once and cache it. Other columns pass through unchanged.
    [[nodiscard]] const ColumnPtr & full(size_t position);

    /// The find methods return `std::nullopt` if the selection is empty, any requested
    /// column is not replicated, the mappings differ, or too few rows repeat.
    /// Callers needing one value per row can then use `full`.
    /// With `findValues`, follow the returned indexes since unused values may remain.
    [[nodiscard]] std::optional<IndexedValues> findValues(std::span<const size_t> positions);

    /// Read `count` consecutive columns starting at `first` and keep only referenced positions,
    /// in storage order. Use this when visiting every returned value would affect the result,
    /// e.g. when casting keys for a runtime filter.
    [[nodiscard]] std::optional<IndexedValues> findReferencedValues(size_t first, size_t count);

    /// As above, without building remapped indexes. The caller visits each stored position once.
    [[nodiscard]] std::optional<Columns> findReferencedValuesOnly(size_t first, size_t count);

    /// True for replicated columns with the same mapping and number of stored values.
    /// Separate index buffers must match in width and contents (see `hasSameIndexesAs`).
    [[nodiscard]] bool readSameRows(size_t lhs, size_t rhs);

private:
    template <typename Positions>
    std::optional<IndexedValues> findValuesImpl(Positions positions, bool referenced_only);

    struct Group
    {
        explicit Group(const ColumnReplicated & first_) : first(first_) {}

        const ColumnReplicated & first;

        /// Unset until the first cost check. All columns with these indexes reuse its result.
        std::optional<bool> references_few_values;

        /// The positions to keep and the remapped indexes depend only on the common mapping.
        std::optional<ColumnIndex::Compaction> compaction;
    };

    template <typename Positions>
    Group * findGroup(Positions positions, Columns & values);

    template <typename Positions>
    void selectValues(Positions positions, Columns & values, const ColumnIndex::Selection & selection);

    struct CachedColumn
    {
        ColumnPtr full;
        ColumnPtr compact;
        Group * group = nullptr;
    };

    /// Defer the per-column caches so a block without replicated columns needs no allocations.
    CachedColumn & cacheAt(size_t position);

    /// Find or create the group for a replicated column. Equal mappings can use different values.
    Group & groupOf(size_t position);

    const Columns & columns;
    VectorWithMemoryTracking<CachedColumn> cache;
    ListWithMemoryTracking<Group> groups;
};

}
