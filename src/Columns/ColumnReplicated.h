#pragma once

#include <Columns/IColumn.h>
#include <Columns/ColumnIndex.h>

#include <memory>
#include <optional>
#include <span>

class Collator;

namespace DB
{

/** Column for replicated representation.
 *  It stores original column and indexes in this column.
 *  Used to perform lazy column replication.
 */
class ColumnReplicated final : public COWHelper<IColumnHelper<ColumnReplicated>, ColumnReplicated>
{
private:
    friend class COWHelper<IColumnHelper<ColumnReplicated>, ColumnReplicated>;

    explicit ColumnReplicated(MutableColumnPtr && nested_column_);
    ColumnReplicated(MutableColumnPtr && nested_column_, MutableColumnPtr && indexes_);
    ColumnReplicated(MutableColumnPtr && nested_column_, ColumnIndex && indexes_);
    ColumnReplicated(const ColumnReplicated & other);

public:
    using Base = COWHelper<IColumnHelper<ColumnReplicated>, ColumnReplicated>;

    ~ColumnReplicated() override;

    static Ptr create(const ColumnPtr & nested_column_, const ColumnPtr & indexes_)
    {
        /// The underlying columns may be shared with the caller (the nested
        /// column is in particular intentionally shared with the source block
        /// during lazy join replication). `assumeMutable` here would
        /// `chassert(use_count() == 1)` and abort. Bypass via `const_cast` +
        /// `getPtr` — equivalent to the old `assumeMutable` fast path. The
        /// result is returned as `Ptr` (immutable), and any mutation must go
        /// through `IColumn::mutate`, which deep-clones shared sub-columns at
        /// the proper time.
        return Base::create(
            const_cast<IColumn *>(nested_column_.get())->getPtr(),
            const_cast<IColumn *>(indexes_.get())->getPtr());
    }

    static Ptr create(const ColumnPtr & nested_column_)
    {
        /// Same rationale as the two-argument overload above.
        return Base::create(const_cast<IColumn *>(nested_column_.get())->getPtr());
    }

    static MutablePtr create(MutableColumnPtr && nested_column_, MutableColumnPtr && indexes_)
    {
        return Base::create(std::move(nested_column_), std::move(indexes_));
    }

    static MutablePtr create(MutableColumnPtr && nested_column_)
    {
        return Base::create(std::move(nested_column_));
    }

    static MutablePtr create(MutableColumnPtr && nested_column_, ColumnIndex && indexes_)
    {
        return Base::create(std::move(nested_column_), std::move(indexes_));
    }

    static Ptr create(const ColumnPtr & nested_column_, ColumnIndex && indexes_)
    {
        /// The nested column may be shared with the caller; same rationale as the
        /// `create(const ColumnPtr &, const ColumnPtr &)` overload above.
        return Base::create(const_cast<IColumn *>(nested_column_.get())->getPtr(), std::move(indexes_));
    }

    bool isReplicated() const override { return true; }
    const char * getFamilyName() const override { return "Replicated"; }
    std::string getName() const override { return "Replicated(" + nested_column->getName() + ")"; }
    TypeIndex getDataType() const override { return nested_column->getDataType(); }
    MutableColumnPtr cloneResized(size_t new_size) const override;
    MutableColumnPtr cloneEmpty() const override;
    size_t size() const override { return indexes.getIndexes()->size(); }
    bool isDefaultAt(size_t n) const override;
    bool isNullAt(size_t n) const override;
    Field operator[](size_t n) const override;
    void get(size_t n, Field & res) const override;
    void getValueNameImpl(WriteBufferFromOwnString & name_buf, size_t n, const IColumn::Options & options) const override;
    bool getBool(size_t n) const override;
    Float64 getFloat64(size_t n) const override;
    Float32 getFloat32(size_t n) const override;
    UInt64 getUInt(size_t n) const override;
    Int64 getInt(size_t n) const override;
    UInt64 get64(size_t n) const override;
    std::string_view getDataAt(size_t n) const override;
    bool supportsGetDataAt() const override { return nested_column->supportsGetDataAt(); }

    ColumnPtr convertToFullColumnIfReplicated() const override;

    void insertData(const char * pos, size_t length) override;
    std::string_view serializeValueIntoArena(size_t n, Arena & arena, char const *& begin, const IColumn::SerializationSettings * settings) const override;
    char * serializeValueIntoMemory(size_t n, char * memory, const IColumn::SerializationSettings * settings) const override;
    std::optional<size_t> getSerializedValueSize(size_t n, const IColumn::SerializationSettings * settings) const override;
    void deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings * settings) override;
#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertRangeFrom(const IColumn & src, size_t start, size_t length) override;
#else
    void doInsertRangeFrom(const IColumn & src, size_t start, size_t length) override;
#endif
    void insert(const Field & x) override;
    bool tryInsert(const Field & x) override;
#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertFrom(const IColumn & src, size_t n) override;
#else
    void doInsertFrom(const IColumn & src, size_t n) override;
#endif
#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertManyFrom(const IColumn & src, size_t n, size_t length) override;
#else
    void doInsertManyFrom(const IColumn & src, size_t n, size_t length) override;
#endif
    void insertDefault() override;
    void insertManyDefaults(size_t length) override;

    void popBack(size_t n) override;
    ColumnPtr filter(FilterView filt, ssize_t result_size_hint) const override;
    void filter(FilterView filt) override;
    void expand(FilterView mask, bool inverted) override;
    ColumnPtr permute(PermutationView perm, size_t limit) const override;

    ColumnPtr index(const IColumn & res_indexes, size_t limit) const override;

#if !defined(DEBUG_OR_SANITIZER_BUILD)
    int compareAt(size_t n, size_t m, const IColumn & rhs_, int nan_direction_hint) const override;
#else
    int doCompareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const override;
#endif

    int compareAtWithCollation(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint, const Collator & collator) const override;
    bool hasEqualValues() const override;


    struct ComparatorBase;

    using ComparatorAscendingUnstable = ComparatorAscendingUnstableImpl<ComparatorBase>;
    using ComparatorAscendingStable = ComparatorAscendingStableImpl<ComparatorBase>;
    using ComparatorDescendingUnstable = ComparatorDescendingUnstableImpl<ComparatorBase>;
    using ComparatorDescendingStable = ComparatorDescendingStableImpl<ComparatorBase>;
    using ComparatorEqual = ComparatorEqualImpl<ComparatorBase>;

    struct ComparatorCollationBase;

    using ComparatorCollationAscendingUnstable = ComparatorAscendingUnstableImpl<ComparatorCollationBase>;
    using ComparatorCollationAscendingStable = ComparatorAscendingStableImpl<ComparatorCollationBase>;
    using ComparatorCollationDescendingUnstable = ComparatorDescendingUnstableImpl<ComparatorCollationBase>;
    using ComparatorCollationDescendingStable = ComparatorDescendingStableImpl<ComparatorCollationBase>;
    using ComparatorCollationEqual = ComparatorEqualImpl<ComparatorCollationBase>;

    void getPermutation(PermutationSortDirection direction, PermutationSortStability stability,
                        size_t limit, int nan_direction_hint, Permutation & res) const override;

    void updatePermutation(PermutationSortDirection direction, PermutationSortStability stability,
                        size_t limit, int nan_direction_hint, Permutation & res, EqualRanges & equal_ranges) const override;

    void getPermutationWithCollation(const Collator & collator, PermutationSortDirection direction, PermutationSortStability stability,
                        size_t limit, int nan_direction_hint, Permutation & res) const override;

    void updatePermutationWithCollation(const Collator & collator, PermutationSortDirection direction, PermutationSortStability stability,
                        size_t limit, int nan_direction_hint, Permutation & res, EqualRanges& equal_ranges) const override;

    size_t byteSize() const override;
    size_t byteSizeAt(size_t n) const override;
    size_t allocatedBytes() const override;
    void protect() override;
    ColumnPtr replicate(OffsetsView offsets) const override;
    void updateHashWithValue(size_t n, SipHash & hash) const override;
    void computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const override;
    void updateHashFast(SipHash & hash) const override;
    void getExtremes(Field & min, Field & max, size_t start, size_t end) const override;

    void getIndicesOfNonDefaultRows(Offsets & result_indexes, size_t from, size_t limit) const override;
    UInt64 getNumberOfDefaultRows() const override;

    ColumnPtr compress(bool force_compression) const override;

    ColumnCheckpointPtr getCheckpoint() const override;
    void updateCheckpoint(ColumnCheckpoint & checkpoint) const override;
    void rollback(const ColumnCheckpoint & checkpoint) override;

    void forEachMutableSubcolumn(MutableColumnCallback callback) override;
    void forEachMutableSubcolumnRecursively(RecursiveMutableColumnCallback callback) override;
    void forEachSubcolumn(ColumnCallback callback) const override;
    void forEachSubcolumnRecursively(RecursiveColumnCallback callback) const override;

    bool structureEquals(const IColumn & rhs) const override;

    bool isNullable() const override { return nested_column->isNullable(); }
    bool isFixedAndContiguous() const override { return false; }
    bool valuesHaveFixedSize() const override { return nested_column->valuesHaveFixedSize(); }
    size_t sizeOfValueIfFixed() const override { return nested_column->sizeOfValueIfFixed(); }
    bool isCollationSupported() const override { return nested_column->isCollationSupported(); }

    bool hasDynamicStructure() const override { return nested_column->hasDynamicStructure(); }
    void takeExactDynamicStructureFrom(const IColumn & source) override;
    void chooseDynamicStructureForMerge(const VectorWithMemoryTracking<ColumnPtr> & source_columns, std::optional<size_t> max_dynamic_subcolumns) override;
    void fixDynamicStructure() override { nested_column->fixDynamicStructure(); }
    bool hasStatistics() const override { return nested_column->hasStatistics(); }
    void takeOrCalculateStatisticsFrom(const VectorWithMemoryTracking<ColumnPtr> & source_columns) override;

    const ColumnIndex & getIndexes() const { return indexes; }
    ColumnIndex & getIndexes() { return indexes; }

    const ColumnPtr & getIndexesColumn() const { return indexes.getIndexes(); }

    const ColumnPtr & getNestedColumn() const { return nested_column; }
    WrappedPtr & getNestedColumn() { return nested_column; }

    /// The values of the nested column that the rows `[start, start + length)` refer to: each row of the nested column once,
    /// in the order of the first row that refers to it. A consumer that does not care how many times a value occurs
    /// (`uniq`, `min`, a set) takes them instead of the rows.
    [[nodiscard]] ColumnPtr getUsedValues(size_t start, size_t length) const;

    /// Whether it is worth asking for the used values of the rows `[start, start + length)` instead of the rows:
    /// an estimate, see `ColumnIndex::hasManyRepeatedRows`.
    [[nodiscard]] bool hasManyRepeatedRows(size_t start, size_t length) const
    {
        return indexes.hasManyRepeatedRows(start, start + length, nested_column->size());
    }

    /// Frees the insertion cache once no more inserts from other ColumnReplicated are expected.
    void dropInsertionCache();

private:
    struct InsertionCache;

    InsertionCache & getInsertionCache();
    /// Returns the row of `nested_column` holding row `src_row` of the nested column of `src`,
    /// copying the value on the first request.
    size_t getOrInsertSourceRow(const ColumnReplicated & src, size_t src_row);

    /// Sorts the rows by sorting the rows of the nested column and placing next to each of them the rows that refer
    /// to it, so a value that many rows repeat takes part in the comparisons once, and the comparisons are those of
    /// the nested column, without the indexes in between. If a large part of the nested column is not referred to,
    /// only the referenced rows of it are sorted. `collator` is null for a sort without a collation,
    /// `limit` is less than the number of rows. If `equal_ranges` is not null, it gets the ranges of two or more
    /// equal rows of the result. Returns false, and leaves `res` as it was, when the rows have to be sorted themselves:
    /// for a stable sort, and when this is not going to be cheaper.
    [[nodiscard]] bool getPermutationByNestedRows(
        const Collator * collator, PermutationSortDirection direction, PermutationSortStability stability,
        size_t limit, int nan_direction_hint, Permutation & res, EqualRanges * equal_ranges) const;

    /// The same for the first key of a sort by several keys. Returns false for the other keys.
    [[nodiscard]] bool updatePermutationByNestedRows(
        const Collator * collator, PermutationSortDirection direction, PermutationSortStability stability,
        size_t limit, int nan_direction_hint, Permutation & res, EqualRanges & equal_ranges) const;

    WrappedPtr nested_column;
    ColumnIndex indexes;

    /// Unique id taken from static global_id_counter field at creation.
    /// It's used as the key in the insertion cache.
    UInt64 id;
    /// During inserts into ColumnReplicated from another ColumnReplicated we remember
    /// what values at what index we already inserted to avoid copying of these values on each call
    /// of insertFrom/insertRangeFrom/insertManyFrom.
    /// It helps to reduce memory usage during sorting/merge-sorting of replicated columns where
    /// we create empty ColumnReplicated and do insertFrom/insertRangeFrom/insertManyFrom from
    /// source columns. Created on the first such insert.
    std::unique_ptr<InsertionCache> insertion_cache;

    /// Global counter used to create a unique id for each ColumnReplicated instance.
    static std::atomic<UInt64> global_id_counter;
};

ColumnPtr convertOffsetsToIndexes(IColumn::OffsetsView offsets);

/// For some columns like Const/LowCardinality/Int* lazy replication is useless and can lead to worse performance.
bool isLazyReplicationUseful(const ColumnPtr & column);
/// Apply transformation on replicated columns with shared index only once.
void transformColumnsWithSharedIndex(
    Columns & columns,
    std::function<ColumnPtr(const ColumnPtr &)> index_transform,
    std::function<void(ColumnPtr &)> non_replicated_transform,
    std::span<size_t> positions = {});
/// Same as above, but apply the same transformation to replicated and non replicated columns.
void transformColumnsWithSharedIndex(
    Columns & columns,
    std::function<ColumnPtr(const ColumnPtr &)> transform,
    std::span<size_t> positions = {});
/// Materializes ColumnReplicated where lazy replication is not useful:
/// - `isLazyReplicationUseful` returns false.
/// - index size <= nested data size, when size check is enabled.
ColumnPtr convertToFullColumnIfReplicationNotUseful(const ColumnPtr & column, bool with_size_check = true);
/// Optimize ColumnReplicated columns memory layout:
/// 1. Materializes columns where replication provides no benefit.
/// 2. Compacts remaining ColumnReplicated columns by removing unreferenced nested rows.
/// For a chunk that is squashed with others: step 1 checks only the type, so all chunks keep one representation, and step 2
/// compacts only when the referenced rows are at most a quarter of the nested rows and about a third of the nested bytes,
/// because the squash copies the compacted rows again.
void compactReplicatedColumns(Columns & columns, bool for_squashing = false);
/// For a column a merge has finished filling: drops the insertion cache and, when the indexes are
/// 0, 1, ..., size - 1 (nothing was deduplicated), replaces it with its nested column at no copy cost.
void finishMergedReplicatedColumn(MutableColumnPtr & column);

/// The rows of a block, grouped by the rows of the nested columns that its replicated key columns refer to.
/// The rows of a group have equal keys, and a consumer of the keys finds it out without looking at the values.
/// The rows of different groups may have equal keys as well: a nested column may hold a value more than once.
struct ReplicatedRowsGroups
{
    /// The group of every row. The groups are numbered in the order of their first rows.
    PaddedPODArray<UInt32> group_of_row;
    size_t num_groups = 0;
    /// The row of the nested columns that the rows of every group refer to.
    ColumnPtr rows_of_groups;
    /// The rows of the groups are all the rows of the nested columns in their own order.
    bool rows_of_groups_are_identity = false;
};

/// Groups the rows by the columns at `key_positions`, if every one of them is either constant or replicated,
/// there is a replicated one, all the replicated ones have common indexes, and many of the rows are estimated to repeat
/// (see `ColumnIndex::hasManyRepeatedRows`): otherwise the grouping would cost more than it saves.
std::optional<ReplicatedRowsGroups> groupRowsOfReplicatedColumns(const Columns & columns, size_t num_rows, std::span<const size_t> key_positions);

/// The value of a key column (constant or replicated, see `groupRowsOfReplicatedColumns`) for every group: one row per group.
ColumnPtr getKeyOfGroups(const ColumnPtr & key, const ReplicatedRowsGroups & groups);

/// Leaves the first `max_rows_in_group` rows of every group, in all the columns. Returns the number of the rows left.
size_t filterRowsOfGroups(Columns & columns, const ReplicatedRowsGroups & groups, UInt64 max_rows_in_group);
}
