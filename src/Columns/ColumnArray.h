#pragma once

#include <Columns/IColumn.h>
#include <Columns/IColumnImpl.h>
#include <Columns/ColumnVector.h>
#include <Core/Defines.h>
#include <Common/typeid_cast.h>
#include <Common/assert_cast.h>


namespace DB
{

/** A column of array values.
  * In memory, it is represented as one column of a nested type, whose size is equal to the sum of the sizes of all arrays,
  *  and as an array of offsets in it, which allows you to get each element.
  */
class ColumnArray final : public COWHelper<IColumnHelper<ColumnArray>, ColumnArray>
{
private:
    friend class COWHelper<IColumnHelper<ColumnArray>, ColumnArray>;

    /** Create an array column with specified values and offsets. */
    ColumnArray(MutableColumnPtr && nested_column, MutableColumnPtr && offsets_column);

    /** Create an empty column of arrays with the type of values as in the column `nested_column` */
    explicit ColumnArray(MutableColumnPtr && nested_column);

    ColumnArray(const ColumnArray &) = default;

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

public:
    using Base = COWHelper<IColumnHelper<ColumnArray>, ColumnArray>;

    /** Create immutable column using immutable arguments. This arguments may be shared with other columns.
      * Use IColumn::mutate in order to make mutable column and mutate shared nested columns.
      */
    static Ptr create(const ColumnPtr & nested_column, const ColumnPtr & offsets_column)
    {
        /// Per the doc comment above, the underlying columns may be shared. `assumeMutable` here
        /// would `chassert(use_count() == 1)` and abort, while `IColumn::mutate` would deep-clone
        /// and break callers like `recursiveRemoveLowCardinality` that rely on offsets aliasing the
        /// original `ColumnArray`. Bypass the assertion via `const_cast` + `getPtr` — equivalent to
        /// the old `assumeMutable` fast path. The result is returned as `Ptr` (immutable), and any
        /// mutation must go through `IColumn::mutate`, which deep-clones shared sub-columns at the
        /// proper time.
        return ColumnArray::create(
            const_cast<IColumn *>(nested_column.get())->getPtr(),
            const_cast<IColumn *>(offsets_column.get())->getPtr());
    }

    static Ptr create(const ColumnPtr & nested_column)
    {
        return ColumnArray::create(const_cast<IColumn *>(nested_column.get())->getPtr());
    }

    template <typename ... Args>
    requires (IsMutableColumns<Args ...>::value)
    static MutablePtr create(Args &&... args) { return Base::create(std::forward<Args>(args)...); }

    /** On the index i there is an offset to the beginning of the i + 1 -th element. */
    using ColumnOffsets = ColumnVector<Offset>;

    std::string getName() const override;
    const char * getFamilyName() const override { return "Array"; }
    TypeIndex getDataType() const override { return TypeIndex::Array; }
    MutableColumnPtr cloneResized(size_t size) const override;
    size_t size() const override;
    Field operator[](size_t n) const override;
    void get(size_t n, Field & res) const override;
    void getValueNameImpl(WriteBufferFromOwnString &, size_t n, const Options &) const override;
    std::string_view getDataAt(size_t n) const override;
    bool supportsGetDataAt() const override { return data->isFixedAndContiguous(); }
    bool isDefaultAt(size_t n) const override;
    UInt64 getNumberOfDefaultRows() const override;

    /// All arrays are empty iff every offset is zero.
    bool hasOnlyTypeDefaults() const override;
    void insertData(const char * pos, size_t length) override;
    std::string_view serializeValueIntoArena(size_t n, Arena & arena, char const *& begin, const IColumn::SerializationSettings * settings) const override;
    char * serializeValueIntoMemory(size_t, char * memory, const IColumn::SerializationSettings * settings) const override;
    std::optional<size_t> getSerializedValueSize(size_t n, const IColumn::SerializationSettings * settings) const override;
    void deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings * settings) override;
    void updateHashWithValue(size_t n, SipHash & hash) const override;
    void updateHashWithValueRange(size_t begin, size_t end, SipHash & hash) const override;
    void computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const override;
    void updateHashFast(SipHash & hash) const override;
#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertRangeFrom(const IColumn & src, size_t start, size_t length) override;
#else
    void doInsertRangeFrom(const IColumn & src, size_t start, size_t length) override;
#endif

    void insertFromEither(
        const IColumn & src_true,
        bool src_true_is_const,
        const IColumn & src_false,
        bool src_false_is_const,
        IColumn::FilterView condition) override;
    void insert(const Field & x) override;
    bool tryInsert(const Field & x) override;
    /// Append one array with these elements. An `Array` and a `Map` keep them in the same container.
    void insertElements(const VectorWithMemoryTracking<Field> & elements);
    bool tryInsertElements(const VectorWithMemoryTracking<Field> & elements);
#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertFrom(const IColumn & src_, size_t n) override;
    void insertManyFrom(const IColumn & src, size_t position, size_t length) override;
#else
    void doInsertFrom(const IColumn & src_, size_t n) override;
    void doInsertManyFrom(const IColumn & src, size_t position, size_t length) override;
#endif
    void insertDefault() override;
    void insertManyDefaults(size_t length) override;
    void popBack(size_t n) override;
    ColumnPtr filter(FilterView filt, ssize_t result_size_hint) const override;
    void filter(FilterView filt) override;
    void expand(FilterView mask, bool inverted) override;
    ColumnPtr permute(PermutationView perm, size_t limit) const override;
    ColumnPtr index(const IColumn & indexes, size_t limit) const override;
    template <typename Type> ColumnPtr indexImpl(PaddedSpan<const Type> indexes, size_t limit) const;
#if !defined(DEBUG_OR_SANITIZER_BUILD)
    int compareAt(size_t n, size_t m, const IColumn & rhs_, int nan_direction_hint) const override;
#else
    int doCompareAt(size_t n, size_t m, const IColumn & rhs_, int nan_direction_hint) const override;
#endif
    int compareAtWithCollation(size_t n, size_t m, const IColumn & rhs_, int nan_direction_hint, const Collator & collator) const override;
    void getPermutation(PermutationSortDirection direction, PermutationSortStability stability,
                            size_t limit, int nan_direction_hint, Permutation & res) const override;
    void updatePermutation(PermutationSortDirection direction, PermutationSortStability stability,
                            size_t limit, int nan_direction_hint, Permutation & res, EqualRanges & equal_ranges) const override;
    void getPermutationWithCollation(const Collator & collator, PermutationSortDirection direction, PermutationSortStability stability,
                                    size_t limit, int nan_direction_hint, Permutation & res) const override;
    void updatePermutationWithCollation(const Collator & collator, PermutationSortDirection direction, PermutationSortStability stability,
                                    size_t limit, int nan_direction_hint, Permutation & res, EqualRanges& equal_ranges) const override;
    void reserve(size_t n) override;
    size_t capacity() const override;
    void prepareForSquashing(const VectorWithMemoryTracking<ColumnPtr> & source_columns, size_t factor) override;
    void shrinkToFit() override;
    void ensureOwnership() override;
    size_t byteSize() const override;
    size_t byteSizeAt(size_t n) const override;
    size_t allocatedBytes() const override;
    void protect() override;
    ColumnPtr replicate(OffsetsView replicate_offsets) const override;
    void getExtremes(Field & min, Field & max, size_t start, size_t end) const override;

    bool hasEqualOffsets(const ColumnArray & other) const;

    /** More efficient methods of manipulation */
    IColumn & getData() { return *data; }
    const IColumn & getData() const { return *data; }

    size_t getSize(size_t n) const { return sizeAt(n); }

    size_t getOffset(size_t n) const { return offsetAt(n); }

    IColumn & getOffsetsColumn() { return *offsets; }
    const IColumn & getOffsetsColumn() const { return *offsets; }

    Offsets & ALWAYS_INLINE getOffsets()
    {
        return assert_cast<ColumnOffsets &>(*offsets).getData();
    }

    OffsetsView ALWAYS_INLINE getOffsets() const
    {
        return assert_cast<const ColumnOffsets &>(*offsets).getData();
    }

    const ColumnPtr & getDataPtr() const { return data; }
    ColumnPtr & getDataPtr() { return data; }

    const ColumnPtr & getOffsetsPtr() const { return offsets; }
    ColumnPtr & getOffsetsPtr() { return offsets; }

    /// Returns a copy of the data column's part corresponding to a specified range of rows.
    /// For example, `getDataInRange(0, size())` is the same as `getDataPtr()->clone()`.
    MutableColumnPtr getDataInRange(size_t start, size_t length) const;

    ColumnPtr compress(bool force_compression) const override;

    ColumnCheckpointPtr getCheckpoint() const override;
    void updateCheckpoint(ColumnCheckpoint & checkpoint) const override;
    void rollback(const ColumnCheckpoint & checkpoint) override;

    void forEachMutableSubcolumn(MutableColumnCallback callback) override
    {
        callback(offsets);
        callback(data);
    }

    void forEachMutableSubcolumnRecursively(RecursiveMutableColumnCallback callback) override
    {
        callback(*offsets);
        offsets->forEachMutableSubcolumnRecursively(callback);
        callback(*data);
        data->forEachMutableSubcolumnRecursively(callback);
    }

    ColumnPlanes getPlanes() const override;
    void forEachSubcolumn(ColumnCallback callback) const override
    {
        callback(offsets);
        callback(data);
    }

    void forEachSubcolumnRecursively(RecursiveColumnCallback callback) const override
    {
        callback(*offsets);
        offsets->forEachSubcolumnRecursively(callback);
        callback(*data);
        data->forEachSubcolumnRecursively(callback);
    }

    bool structureEquals(const IColumn & rhs) const override
    {
        if (const auto * rhs_concrete = typeid_cast<const ColumnArray *>(&rhs))
            return data->structureEquals(*rhs_concrete->data);
        return false;
    }

    void finalize() override
    {
        /// A row-input format serializer can retain a `ColumnPtr` to `data` while the
        /// owning `ColumnArray` is finalized. Mutating the slot through `IColumn::mutate`
        /// would replace it with a clone and leave that retained reference pointing to a
        /// different column. The serializer owns this bounded sharing and mutates the
        /// nested column in place.
        const auto & data_ref = data;
        const_cast<IColumn &>(*data_ref).finalize();
    }
    bool isFinalized() const override { return data->isFinalized(); }

    bool isCollationSupported() const override { return getData().isCollationSupported(); }

    size_t getNumberOfDimensions() const;

    bool hasDynamicStructure() const override { return getData().hasDynamicStructure(); }
    void takeExactDynamicStructureFrom(const IColumn & source) override;
    void chooseDynamicStructureForMerge(const VectorWithMemoryTracking<ColumnPtr> & source_columns, std::optional<size_t> max_dynamic_subcolumns) override;
    void fixDynamicStructure() override { data->fixDynamicStructure(); }

    bool dynamicStructureEquals(const IColumn & rhs) const override
    {
        if (const auto * rhs_concrete = typeid_cast<const ColumnArray *>(&rhs))
            return data->dynamicStructureEquals(*rhs_concrete->data);
        return false;
    }

    bool hasStatistics() const override { return data->hasStatistics(); }
    void takeOrCalculateStatisticsFrom(const VectorWithMemoryTracking<ColumnPtr> & source_columns, const CalculateStatisticsSettings & settings) override;

private:
    WrappedPtr data;
    WrappedPtr offsets;

    size_t ALWAYS_INLINE offsetAt(ssize_t i) const { return getOffsets()[i - 1]; }
    size_t ALWAYS_INLINE sizeAt(ssize_t i) const { return getOffsets()[i] - getOffsets()[i - 1]; }

    /// Multiply values if the nested column is ColumnVector<T>.
    template <typename T>
    ColumnPtr replicateNumber(OffsetsView replicate_offsets) const;

    /// Multiply the values if the nested column is ColumnString. The code is too complicated.
    ColumnPtr replicateString(OffsetsView replicate_offsets) const;

    /** The following is done by simply replicating of nested columns.
      */
    ColumnPtr replicateTuple(OffsetsView replicate_offsets) const;
    ColumnPtr replicateNullable(OffsetsView replicate_offsets) const;
    ColumnPtr replicateGeneric(OffsetsView replicate_offsets) const;


    /// Specializations for the filter function.
    template <typename T>
    ColumnPtr filterNumber(FilterView filt, ssize_t result_size_hint) const;

    ColumnPtr filterString(FilterView filt, ssize_t result_size_hint) const;
    ColumnPtr filterTuple(FilterView filt, ssize_t result_size_hint) const;
    ColumnPtr filterNullable(FilterView filt, ssize_t result_size_hint) const;
    ColumnPtr filterLowCardinality(FilterView filt, ssize_t result_size_hint) const;
    ColumnPtr filterGeneric(FilterView filt, ssize_t result_size_hint) const;

    template <typename T>
    void filterNumber(FilterView filt);

    void filterString(FilterView filt);
    void filterTuple(FilterView filt);
    void filterNullable(FilterView filt);
    void filterLowCardinality(FilterView filt);
    void filterGeneric(FilterView filt);

    int compareAtImpl(size_t n, size_t m, const IColumn & rhs_, int nan_direction_hint, const Collator * collator=nullptr) const;
};


}
