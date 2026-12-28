#pragma once

#include <Columns/IColumn.h>
#include <Columns/ColumnIndex.h>
#include <Common/VectorWithMemoryTracking.h>

#include <memory>
#include <optional>
#include <utility>

class Collator;

namespace DB
{

/// Represents repeated rows without copying their values. Row `i` reads `nested_column[indexes[i]]`.
///
///     nested_column = [Paris, London, Rome]
///     indexes       = [2, 0, 2, 0]
///     logical rows  = [Rome, Paris, Rome, Paris]
///
/// Stored values may repeat or go unused. Filtering out Paris can leave all three cities
/// in place and give the result its own indexes `[2, 2]`. This shares the values.
/// A `JOIN` can also share the indexes. With countries `[France, UK, Italy]` the same
/// indexes `[2, 0, 2, 0]` give `[Italy, France, Italy, France]`, aligned with the cities.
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

    /// Decide whether to wrap a column based on its representation alone. Copying small
    /// fixed-width values is cheap, and constants and indexed columns already avoid repeated copies.
    [[nodiscard]] static bool isUsefulFor(const IColumn & column);

    /// Replaces a replicated column with its full form when `isUsefulFor` rejects the type.
    /// With `with_size_check`, also expands a nonempty column if we cannot establish that
    /// two rows share a position. Other columns keep their original representation.
    static void materializeIfNotUseful(ColumnPtr & column, bool with_size_check = true);

    /// Release the insertion cache after the final merge insert. If the indexes are
    /// `[0, 1, ...]` and cover all stored values, the nested column is already the result.
    static void finishMerge(MutableColumnPtr & column);

    /// Chunks with the same stored column can reuse its values even when their indexes differ.
    [[nodiscard]] bool sharesValuesWith(const ColumnReplicated & other) const { return nested_column == other.nested_column; }

    /// A shared index buffer alone is enough for a row operation, but compaction also needs
    /// the number of stored values. Indexes `[0, 0, 1, 1]` can address both `[Paris, Rome]`
    /// and `[France, Italy, Spain]`. Only the second column needs to drop an unused value.
    using IndexLayout = std::pair<const IColumn *, size_t>;
    [[nodiscard]] IndexLayout getIndexLayout() const { return {getIndexesColumn().get(), nested_column->size()}; }

    /// Can we process the two columns at matching stored positions, as in the city and
    /// country example? Separate index objects (e.g. after a `Native` round trip) can
    /// still match if their widths and contents agree and the value counts are equal.
    [[nodiscard]] bool hasSameIndexesAs(const ColumnReplicated & other) const;

    /// Can we establish that the rows read at most `limit` distinct positions?
    /// `[2, 0, 2, 0]` uses two positions even though no adjacent indexes match.
    /// For very large dictionaries we use an upper bound to limit scratch memory,
    /// so a false result can also mean that the bound was inconclusive.
    [[nodiscard]] bool referencesAtMost(size_t limit) const;

    /// The same compaction can be applied to all columns with this row mapping.
    [[nodiscard]] ColumnIndex::Compaction buildCompaction() const { return indexes.buildCompaction(nested_column->size()); }
    [[nodiscard]] ColumnIndex::Compaction buildCompaction(size_t offset, size_t length) const;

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
    void collectSerializedValueSizes(PaddedPODArray<UInt64> & sizes, const UInt8 * is_null, const IColumn::SerializationSettings * settings) const override;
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
    ColumnPtr cut(size_t start, size_t length) const override;
    ColumnPtr filter(FilterView filt, ssize_t result_size_hint) const override;
    void filter(FilterView filt) override;
    void expand(FilterView mask, bool inverted) override;
    ColumnPtr permute(PermutationView perm, size_t limit) const override;

    /// Reorders the stored values by runs of equal indexes, preserving the logical rows.
    /// Returns null if the indexes are already in order or a position occurs in several runs.
    [[nodiscard]] ColumnPtr tryOrderValuesByRuns() const;

    ColumnPtr index(const IColumn & res_indexes, size_t limit) const override;

#if !defined(DEBUG_OR_SANITIZER_BUILD)
    int compareAt(size_t n, size_t m, const IColumn & rhs_, int nan_direction_hint) const override;
#else
    int doCompareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const override;
#endif

    int compareAtWithCollation(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint, const Collator & collator) const override;
    void compareColumn(const IColumn & rhs, size_t rhs_row_num, PaddedPODArray<UInt64> * row_indexes, PaddedPODArray<Int8> & compare_results,
                       int direction, int nan_direction_hint) const override;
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

    /// Compute the full column's size without expanding it. For indexes `[2, 0, 2, 0]`,
    /// count `Rome` and `Paris` twice each and skip `London`. Use this for hard byte limits.
    /// The result saturates at the maximum of `size_t`.
    [[nodiscard]] size_t byteSizeOfFull() const;

    /// For block sizing, sample about 256 logical rows so frequently used values weigh more.
    [[nodiscard]] size_t estimateByteSizeOfFull() const override;

    /// When merging rows from this source, are the stored values large enough on average
    /// to justify a hash lookup to reuse a previously copied value?
    [[nodiscard]] bool insertsKeepOneCopyOfNestedRows() const;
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
    void takeOrCalculateStatisticsFrom(const VectorWithMemoryTracking<ColumnPtr> & source_columns, const CalculateStatisticsSettings & settings) override;

    const ColumnIndex & getIndexes() const { return indexes; }

    const ColumnPtr & getIndexesColumn() const { return indexes.getIndexes(); }

    const ColumnPtr & getNestedColumn() const { return nested_column; }

    /// For a single serialized row, `read_value` appends one value. Point the new row at it.
    template <typename ReadValue>
    void insertDeserializedValue(ReadValue && read_value)
    {
        read_value(*nested_column);
        indexes.insertIndex(std::as_const(nested_column)->size() - 1);
    }

    /// Bulk input supplies indexes and values separately. Attach the indexes to an empty
    /// column and let `read_nested` fill the values they reference.
    template <typename ReadNested>
    void deserializeIntoEmpty(MutableColumnPtr indexes_, ReadNested && read_nested)
    {
        indexes.attachIndexes(std::move(indexes_));
        read_nested(*nested_column);
    }

private:
    struct InsertionCache;
    void dropInsertionCache();

    /// Ranking sorts the referenced values once, then orders logical rows by integer rank.
    /// Sorting rows directly can be cheaper after a selective filter or with a small `LIMIT`.
    [[nodiscard]] bool sortsByNestedRanks(size_t limit) const;

    /// Only referenced positions have a rank. Stable sorts and multi-key sorts keep equal
    /// values tied so the input order or the next key in `ORDER BY` can break the tie.
    /// For example, `[Rome, Paris, Rome]` gets ranks `[1, 0, 1]` and `count = 2` in ascending
    /// order. A single unstable key can give the two occurrences of `Rome` different ranks.
    struct NestedRanks
    {
        PaddedPODArray<UInt32> by_position;
        size_t count;
    };

    [[nodiscard]] NestedRanks getNestedRanks(
        PermutationSortDirection direction, int nan_direction_hint, const Collator * collator, bool merge_equal = true) const;

    /// A stable counting sort of the rows by the ranks of their nested rows.
    void getPermutationByRanks(const NestedRanks & ranks, Permutation & res, EqualRanges * equal_ranges = nullptr) const;

    /// Selects the first `limit` rows for an unstable sort. The caller guarantees that
    /// `0 < limit < size()` and that the row count fits in `UInt32`.
    void getPartialPermutation(PermutationSortDirection direction, size_t limit, int nan_direction_hint, Permutation & res) const;

    /// Sorts each of `equal_ranges` by the ranks of the nested rows and splits it into the ranges of equal values.
    void updatePermutationByRanks(
        PermutationSortStability stability, size_t limit, const NestedRanks & ranks, Permutation & res, EqualRanges & equal_ranges) const;

    InsertionCache & getInsertionCache();
    /// Returns the row of `nested_column` holding row `src_row` of the nested column of `src`,
    /// copying the value on the first request.
    size_t getOrInsertSourceRow(const ColumnReplicated & src, size_t src_row);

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
}
