#pragma once

#include <Columns/IColumn.h>

namespace DB
{

class ColumnArray;
class ColumnTuple;

/** Column, that stores a nested Array(Tuple(key, value)) column.
 */
class ColumnMap final : public COWHelper<IColumnHelper<ColumnMap>, ColumnMap>
{
public:
    /// Statistics about the average number of key-value pairs per map row.
    struct Statistics
    {
        Statistics() = default;
        Statistics(Float64 avg_, UInt64 count_) : avg(avg_), count(count_) {}

        /// Incrementally updates the running weighted average with statistics from another batch.
        void merge(const Statistics & other);

        /// Average number of key-value pairs across all map rows seen so far.
        Float64 avg = 0;
        /// Number of map rows that contributed to `avg`.
        UInt64 count = 0;
    };

    using StatisticsPtr = std::shared_ptr<const Statistics>;

private:
    friend class COWHelper<IColumnHelper<ColumnMap>, ColumnMap>;

    WrappedPtr nested;
    StatisticsPtr statistics;

    explicit ColumnMap(MutableColumnPtr && nested_, const StatisticsPtr & statistics_ = {});

    ColumnMap(const ColumnMap &) = default;

public:
    /** Create immutable column using immutable arguments. This arguments may be shared with other columns.
      * Use IColumn::mutate in order to make mutable column and mutate shared nested columns.
      */
    using Base = COWHelper<IColumnHelper<ColumnMap>, ColumnMap>;

    static Ptr create(const ColumnPtr & keys, const ColumnPtr & values, const ColumnPtr & offsets, const StatisticsPtr & statistics_ = {});
    static Ptr create(const ColumnPtr & column, const StatisticsPtr & statistics_ = {})
    {
        /// Per the doc comment above, callers may keep their own immutable reference — the
        /// underlying column may be shared. `assumeMutable` would `chassert(use_count() == 1)`
        /// and abort. Bypass the assertion via `const_cast` + `getPtr` — equivalent to the old
        /// `assumeMutable` fast path. The result is returned as `Ptr` (immutable), and any
        /// mutation must go through `IColumn::mutate`, which deep-clones shared sub-columns.
        return ColumnMap::create(const_cast<IColumn *>(column.get())->getPtr(), statistics_);
    }
    static Ptr create(ColumnPtr && arg, const StatisticsPtr & statistics_ = {}) { return create(arg, statistics_); }

    static MutablePtr create(MutableColumnPtr && nested_, const StatisticsPtr & statistics_ = {}) { return Base::create(std::move(nested_), statistics_); }

    std::string getName() const override;
    const char * getFamilyName() const override { return "Map"; }
    TypeIndex getDataType() const override { return TypeIndex::Map; }

    MutableColumnPtr cloneEmpty() const override;
    MutableColumnPtr cloneResized(size_t size) const override;

    size_t size() const override { return nested->size(); }

    Field operator[](size_t n) const override;
    void get(size_t n, Field & res) const override;
    void getValueNameImpl(WriteBufferFromOwnString &, size_t n, const Options &) const override;

    bool isDefaultAt(size_t n) const override;
    UInt64 getNumberOfDefaultRows() const override;
    bool hasOnlyTypeDefaults() const override;
    std::string_view getDataAt(size_t n) const override;
    bool supportsGetDataAt() const override { return false; }
    void insertData(const char * pos, size_t length) override;
    void insert(const Field & x) override;
    bool tryInsert(const Field & x) override;
    void insertDefault() override;
    void popBack(size_t n) override;
    std::string_view serializeValueIntoArena(size_t n, Arena & arena, char const *& begin, const IColumn::SerializationSettings * settings) const override;
    char * serializeValueIntoMemory(size_t n, char * memory, const IColumn::SerializationSettings * settings) const override;
    std::optional<size_t> getSerializedValueSize(size_t n, const IColumn::SerializationSettings * settings) const override;
    void deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings * settings) override;
    void updateHashWithValue(size_t n, SipHash & hash) const override;
    void updateHashWithValueRange(size_t begin, size_t end, SipHash & hash) const override;
    void computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const override;
    void updateHashFast(SipHash & hash) const override;

#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertFrom(const IColumn & src_, size_t n) override;
    void insertManyFrom(const IColumn & src, size_t position, size_t length) override;
    void insertRangeFrom(const IColumn & src, size_t start, size_t length) override;
#else
    void doInsertFrom(const IColumn & src_, size_t n) override;
    void doInsertManyFrom(const IColumn & src, size_t position, size_t length) override;
    void doInsertRangeFrom(const IColumn & src, size_t start, size_t length) override;
#endif

    ColumnPtr filter(const Filter & filt, ssize_t result_size_hint) const override;
    void filter(const Filter & filt) override;
    void expand(const Filter & mask, bool inverted) override;
    ColumnPtr permute(const Permutation & perm, size_t limit) const override;
    ColumnPtr index(const IColumn & indexes, size_t limit) const override;
    ColumnPtr replicate(const Offsets & offsets) const override;
#if !defined(DEBUG_OR_SANITIZER_BUILD)
    int compareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const override;
#else
    int doCompareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const override;
#endif
    void getExtremes(Field & min, Field & max, size_t start, size_t end) const override;
    void getPermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                        size_t limit, int nan_direction_hint, IColumn::Permutation & res) const override;
    void updatePermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                        size_t limit, int nan_direction_hint, IColumn::Permutation & res, EqualRanges & equal_ranges) const override;
    void reserve(size_t n) override;
    size_t capacity() const override;
    void prepareForSquashing(const VectorWithMemoryTracking<ColumnPtr> & source_columns, size_t factor) override;
    void shrinkToFit() override;
    void ensureOwnership() override;
    size_t byteSize() const override;
    size_t byteSizeAt(size_t n) const override;
    size_t allocatedBytes() const override;
    void protect() override;
    ColumnCheckpointPtr getCheckpoint() const override;
    void updateCheckpoint(ColumnCheckpoint & checkpoint) const override;
    void rollback(const ColumnCheckpoint & checkpoint) override;
    void forEachMutableSubcolumn(MutableColumnCallback callback) override;
    void forEachMutableSubcolumnRecursively(RecursiveMutableColumnCallback callback) override;
    ColumnPlanes getPlanes() const override;
    void forEachSubcolumn(ColumnCallback callback) const override;
    void forEachSubcolumnRecursively(RecursiveColumnCallback callback) const override;
    bool structureEquals(const IColumn & rhs) const override;
    void finalize() override
    {
        /// `nested` can be shared by a row-input format serializer that retains a `ColumnPtr` to it
        /// between rows of the same chunk; the format then calls `finalize()` on the owning column
        /// while the borrowed reference is still alive. Go through the const dereference so that
        /// `WrappedPtr` does not trigger its `use_count() == 1` assertion in this safe case.
        const auto & nested_ref = nested;
        const_cast<IColumn &>(*nested_ref).finalize();
    }
    bool isFinalized() const override { return nested->isFinalized(); }

    const ColumnArray & getNestedColumn() const;
    ColumnArray & getNestedColumn();

    const ColumnPtr & getNestedColumnPtr() const { return nested; }
    ColumnPtr & getNestedColumnPtr() { return nested; }

    const ColumnTuple & getNestedData() const;
    ColumnTuple & getNestedData();

    ColumnPtr compress(bool force_compression) const override;

    bool hasDynamicStructure() const override { return nested->hasDynamicStructure(); }
    bool dynamicStructureEquals(const IColumn & rhs) const override;
    void takeExactDynamicStructureFrom(const IColumn & source) override;
    void chooseDynamicStructureForMerge(const VectorWithMemoryTracking<ColumnPtr> & source_columns, std::optional<size_t> max_dynamic_subcolumns) override;
    void fixDynamicStructure() override { nested->fixDynamicStructure(); }

    const StatisticsPtr & getStatistics() const { return statistics; }
    StatisticsPtr getOrCalculateStatistics() const;
    void setStatistics(const StatisticsPtr & statistics_) { statistics = statistics_; }
    Statistics calculateStatisticsForRange(size_t start, size_t end) const;
    bool hasStatistics() const override { return true; }
    void takeOrCalculateStatisticsFrom(const VectorWithMemoryTracking<ColumnPtr> & source_columns) override;

protected:
    VectorWithMemoryTracking<MutableColumnPtr> doScatter(const Selector & selector, std::span<const size_t> counts) const override;
    VectorWithMemoryTracking<MutableColumnPtr> doScatter(const SmallSelector & selector, std::span<const size_t> counts) const override;

private:
    template <typename SelectorType>
    VectorWithMemoryTracking<MutableColumnPtr> scatterImpl(const SelectorType & selector, std::span<const size_t> counts) const;
};

}
