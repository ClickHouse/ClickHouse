#pragma once

#include <Columns/IColumn.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Core/ColumnWithTypeAndName.h>

#include <functional>
#include <span>

namespace DB
{

/// Apply one row operation to a borrowed collection, replacing its column pointers in place.
/// For example, after a `JOIN`, city and country can share a single index column.
///
///     city values        = [Paris, London, Rome]
///     country values     = [France, UK, Italy]
///     shared indexes     = [2, 0, 2, 0]
///     filter             = [1, 0, 1, 1]
///     new shared indexes = [2, 2, 0]
///
/// `ColumnBatch(columns).filter(filter, 3)` filters the indexes once and reuses the
/// stored cities and countries. Columns sharing only their values keep independent indexes.
/// Plain columns undergo the same row operation directly.
class ColumnBatch
{
public:
    explicit ColumnBatch(std::span<ColumnPtr> columns_) : columns(columns_) {}
    explicit ColumnBatch(std::span<ColumnWithTypeAndName> columns_) : named_columns(columns_) {}

    void cut(size_t start, size_t length);

    /// Pass the number of selected rows as `result_size` so constants can skip scanning the filter.
    void filter(IColumn::FilterView filter, size_t result_size);

    /// Gather logical rows in the requested order. A row can occur more than once.
    void index(const IColumn & indexes, size_t limit = 0);

    /// Keep ordinary columns as values and share the requested row numbers as their indexes.
    /// For already replicated columns, compose the mappings to avoid a second wrapper.
    /// Picking rows `[1, 0, 1]` from the original indexes above gives `[0, 2, 0]`.
    void indexLazily(const ColumnPtr & indexes);
    void permute(IColumn::PermutationView permutation, size_t limit);

    /// Send row `i` to part `selector[i]`. Split each shared index column once.
    /// Parts can still share the original values even though they contain different rows.
    [[nodiscard]] static VectorWithMemoryTracking<Columns> scatter(
        const Columns & source, size_t num_parts, IColumn::SelectorView selector);

    struct Slice
    {
        Columns columns;
        size_t offset;
        size_t length;
    };

    /// Concatenate the slices in order, reusing the first slice's storage when possible.
    /// For columns sharing values across slices, append only the indexes. Columns needing
    /// the same remapping share a single output index column.
    [[nodiscard]] static Columns concatenate(VectorWithMemoryTracking<Slice> slices);

    /// Expand columns that no longer benefit from replication. Test how many values
    /// survive once per shared mapping without copying the dictionaries that remain.
    void materializeIfNotUseful();

    /// Before retaining or sending a batch, drop values that no remaining row reads.
    /// This avoids keeping an entire dictionary alive for a small slice. Expand columns
    /// where storing indexes no longer saves copies.
    void compactReplicatedColumns();

    /// Keep shared dictionaries that fit in the space of the selected rows. A later merge
    /// can copy just the indexes if several buffered chunks still point to the same values.
    void compactForBuffering();

    /// Restore sharing after a format such as `Native` wrote separate copies of equal indexes.
    void shareEqualIndexes();

    /// Use one `Transform` per operation when an operator visits columns individually.
    /// `apply` calls `select` on a plain column or on the indexes of a replicated one.
    /// The latter result is reused for every column sharing those indexes, so `select`
    /// must choose rows independently of the column's contents (e.g. use a fixed mask).
    class Transform
    {
    public:
        explicit Transform(std::function<ColumnPtr(const ColumnPtr &)> select_) : select(std::move(select_)) {}

        [[nodiscard]] ColumnPtr apply(const ColumnPtr & column);

    private:
        std::function<ColumnPtr(const ColumnPtr &)> select;

        /// Hold the source indexes so their addresses cannot be reused while applying the operation.
        UnorderedMapWithMemoryTracking<ColumnPtr, ColumnPtr, std::hash<boost::intrusive_ptr<const IColumn>>> transformed_indexes;
    };

    /// Controls how to repeat ordinary columns. Every mode returns the original columns
    /// when each row occurs exactly once. Otherwise, constants stay constant and already
    /// replicated columns repeat their indexes.
    enum class Replication
    {
        Eager,
        Lazy,
        ForceLazy,
    };

    /// Use one instance for all columns repeated with the same offsets. In an inner `JOIN`,
    /// match counts `[2, 0, 3]` give cumulative offsets `[2, 2, 5]`. `Eager` copies the rows.
    /// `Lazy` builds indexes `[0, 0, 2, 2, 2]` once for columns accepted by
    /// `ColumnReplicated::isUsefulFor`. `ForceLazy` also wraps the other ordinary columns.
    /// The offsets must remain valid through the last call to `apply`.
    class Replicator
    {
    public:
        Replicator(IColumn::OffsetsView offsets_, Replication mode_);
        [[nodiscard]] ColumnPtr apply(const ColumnPtr & column);

    private:
        IColumn::OffsetsView offsets;
        Replication mode;
        bool is_identity;
        ColumnPtr indexes;
        Transform replicate;
    };

private:
    template <typename F>
    void forEach(F && operation)
    {
        for (auto & column : columns)
            operation(column);
        for (auto & column : named_columns)
            operation(column.column);
    }

    void apply(std::function<ColumnPtr(const ColumnPtr &)> select);
    enum class ReplicatedValues
    {
        Keep,
        KeepSharedIfSmaller,
        DropUnused,
    };
    void optimizeReplicatedColumns(ReplicatedValues policy);

    /// Only one of the two spans is populated.
    std::span<ColumnPtr> columns;
    std::span<ColumnWithTypeAndName> named_columns;
};

}
