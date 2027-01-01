#pragma once

#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnNullable.h>
#include <Columns/IColumn.h>
#include <Columns/IColumnUnique.h>
#include <Columns/ColumnIndex.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>


namespace DB
{

[[noreturn]] void throwUnexpectedLowCardinalityIndexType(size_t size);

/**
 * How data is stored (in a nutshell):
 * we have a dictionary @e reverse_index in ColumnUnique that holds pairs (DataType, UIntXX) and a column
 * with UIntXX holding actual data indices.
 * To obtain the value's index, call #getOrFindIndex.
 * To operate on the data (so called indices column), call #getIndexes.
 *
 * @note The indices column always contains the default value (empty std::string_view) with the first index.
 */
class ColumnLowCardinality final : public COWHelper<IColumnHelper<ColumnLowCardinality>, ColumnLowCardinality>
{
    friend class COWHelper<IColumnHelper<ColumnLowCardinality>, ColumnLowCardinality>;

    ColumnLowCardinality(
        MutableColumnPtr && column_unique,
        MutableColumnPtr && indexes,
        bool is_shared,
        bool has_single_dictionary_for_part);
    ColumnLowCardinality(const ColumnLowCardinality & other) = default;

public:
    /** Create immutable column using immutable arguments. This arguments may be shared with other columns.
      * Use IColumn::mutate in order to make mutable column and mutate shared nested columns.
      */
    using Base = COWHelper<IColumnHelper<ColumnLowCardinality>, ColumnLowCardinality>;
    static Ptr create(
        const ColumnPtr & column_unique_,
        const ColumnPtr & indexes_,
        bool is_shared,
        bool has_single_dictionary_for_part = false)
    {
        /// Per the doc comment above, callers may keep their own immutable references — the
        /// underlying `ColumnUnique`/indexes columns may be shared (e.g. with the source dictionary
        /// in `replicate`). `assumeMutable` would `chassert(use_count() == 1)` and abort, while
        /// `IColumn::mutate` would deep-clone the dictionary and break sharing semantics expected
        /// by callers like `ColumnUnique::forEachMutableSubcolumn`. Bypass the assertion via
        /// `const_cast` + `getPtr` — equivalent to the old `assumeMutable` fast path. The result is
        /// returned as `Ptr` (immutable), and any mutation must go through `IColumn::mutate`,
        /// which deep-clones shared sub-columns at the proper time.
        return ColumnLowCardinality::create(
            const_cast<IColumn *>(column_unique_.get())->getPtr(),
            const_cast<IColumn *>(indexes_.get())->getPtr(),
            is_shared,
            has_single_dictionary_for_part);
    }

    static MutablePtr create(
        MutableColumnPtr && column_unique,
        MutableColumnPtr && indexes,
        bool is_shared,
        bool has_single_dictionary_for_part = false)
    {
        return Base::create(std::move(column_unique), std::move(indexes), is_shared, has_single_dictionary_for_part);
    }

    std::string getName() const override { return "LowCardinality(" + getDictionary().getNestedColumn()->getName() + ")"; }
    const char * getFamilyName() const override { return "LowCardinality"; }
    TypeIndex getDataType() const override { return TypeIndex::LowCardinality; }

    ColumnPtr convertToFullColumn() const { return getDictionary().getNestedColumn()->index(getIndexes(), 0); }
    ColumnPtr convertToFullColumnIfLowCardinality() const override { return convertToFullColumn(); }

    MutableColumnPtr cloneResized(size_t size) const override;
    size_t size() const override { return getIndexes().size(); }

    Field operator[](size_t n) const override { return getDictionary()[getIndexes().getUInt(n)]; }
    void get(size_t n, Field & res) const override { getDictionary().get(getIndexes().getUInt(n), res); }
    void getValueNameImpl(WriteBufferFromOwnString & name_buf, size_t n, const Options & options) const override
    {
        getDictionary().getValueNameImpl(name_buf, getIndexes().getUInt(n), options);
    }

    std::string_view getDataAt(size_t n) const override { return getDictionary().getDataAt(getIndexes().getUInt(n)); }
    bool supportsGetDataAt() const override { return getDictionary().supportsGetDataAt(); }

    bool isDefaultAt(size_t n) const override { return getDictionary().isDefaultAt(getIndexes().getUInt(n)); }
    UInt64 get64(size_t n) const override { return getDictionary().get64(getIndexes().getUInt(n)); }
    UInt64 getUInt(size_t n) const override { return getDictionary().getUInt(getIndexes().getUInt(n)); }
    Int64 getInt(size_t n) const override { return getDictionary().getInt(getIndexes().getUInt(n)); }
    Float64 getFloat64(size_t n) const override { return getDictionary().getFloat64(getIndexes().getUInt(n)); }
    Float32 getFloat32(size_t n) const override { return getDictionary().getFloat32(getIndexes().getUInt(n)); }
    bool getBool(size_t n) const override { return getDictionary().getBool(getIndexes().getUInt(n)); }
    bool isNullAt(size_t n) const override { return getDictionary().isNullAt(getIndexes().getUInt(n)); }
    ColumnPtr cut(size_t start, size_t length) const override
    {
        if (start == 0 && length == size())
            return getPtr();
        return ColumnLowCardinality::create(
            dictionary.getColumnUniquePtr(), getIndexes().cut(start, length), isSharedDictionary(), hasSingleDictionaryForPart());
    }

    void insert(const Field & x) override;
    bool tryInsert(const Field & x) override;
    void insertDefault() override;

#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertFrom(const IColumn & src, size_t n) override;
#else
    void doInsertFrom(const IColumn & src, size_t n) override;
#endif
#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertManyFrom(const IColumn & src, size_t position, size_t length) override;
#else
    void doInsertManyFrom(const IColumn & src, size_t position, size_t length) override;
#endif
    void insertFromFullColumn(const IColumn & src, size_t n);

#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertRangeFrom(const IColumn & src, size_t start, size_t length) override;
#else
    void doInsertRangeFrom(const IColumn & src, size_t start, size_t length) override;
#endif
    void insertRangeFromFullColumn(const IColumn & src, size_t start, size_t length);
    void insertRangeFromDictionaryEncodedColumn(const IColumn & keys, const IColumn & indexes);
    static void checkIndexesAreLimited(const IColumn & indexes, UInt64 limit);

    void insertData(const char * pos, size_t length) override;

    void popBack(size_t n) override { idx.popBack(n); }

    std::string_view serializeValueIntoArena(size_t n, Arena & arena, char const *& begin, const IColumn::SerializationSettings * settings) const override;
    char * serializeValueIntoMemory(size_t n, char * memory, const IColumn::SerializationSettings * settings) const override;
    void batchSerializeValueIntoMemory(std::span<char *> memories, size_t start_row, const IColumn::SerializationSettings * settings) const override;

    void serializeAsComparable(size_t n, String & out) const override;
    void batchSerializeAsComparable(size_t num_rows, VectorWithMemoryTracking<String> & out, const Permutation * permutation, const UInt8 * null_map) const override;

    std::optional<size_t> getSerializedValueSize(size_t n, const IColumn::SerializationSettings * settings) const override;

    void collectSerializedValueSizes(PaddedPODArray<UInt64> & sizes, const UInt8 * is_null, const IColumn::SerializationSettings * settings) const override;

    void deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings * settings) override;

    void updateHashWithValue(size_t n, SipHash & hash) const override
    {
        getDictionary().updateHashWithValue(getIndexes().getUInt(n), hash);
    }

    void computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const override;

    void updateHashFast(SipHash &) const override;

    ColumnPtr filter(FilterView filt, ssize_t result_size_hint) const override
    {
        return ColumnLowCardinality::create(
            dictionary.getColumnUniquePtr(),
            getIndexes().filter(filt, result_size_hint),
            isSharedDictionary(),
            hasSingleDictionaryForPart());
    }

    void filter(FilterView filt) override
    {
        idx.getIndexesPtr()->filter(filt);
    }

    void expand(FilterView mask, bool inverted) override
    {
        idx.expand(mask, inverted);
    }

    ColumnPtr permute(PermutationView perm, size_t limit) const override
    {
        return ColumnLowCardinality::create(
            dictionary.getColumnUniquePtr(), getIndexes().permute(perm, limit), isSharedDictionary(), hasSingleDictionaryForPart());
    }

    ColumnPtr index(const IColumn & indexes_, size_t limit) const override
    {
        return ColumnLowCardinality::create(
            dictionary.getColumnUniquePtr(), getIndexes().index(indexes_, limit), isSharedDictionary(), hasSingleDictionaryForPart());
    }

#if !defined(DEBUG_OR_SANITIZER_BUILD)
    int compareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const override;
#else
    int doCompareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const override;
#endif

    int compareAtWithCollation(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint, const Collator &) const override;

    void compareColumn(const IColumn & rhs, size_t rhs_row_num, PaddedPODArray<UInt64> * row_indexes,
                       PaddedPODArray<Int8> & compare_results, int direction, int nan_direction_hint) const override;

    size_t getEqualRangeEndAssumeSorted(size_t begin, size_t end, int nan_direction_hint) const override;

    bool hasEqualValues() const override;

    void getPermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                        size_t limit, int nan_direction_hint, Permutation & res) const override;

    void updatePermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                        size_t limit, int, IColumn::Permutation & res, EqualRanges & equal_ranges) const override;

    void getPermutationWithCollation(const Collator & collator, IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                        size_t limit, int nan_direction_hint, Permutation & res) const override;

    void updatePermutationWithCollation(const Collator & collator, IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                        size_t limit, int nan_direction_hint, Permutation & res, EqualRanges& equal_ranges) const override;

    size_t estimateCardinalityInPermutedRange(PermutationView permutation, const EqualRange & equal_range) const override;

    ColumnPtr replicate(OffsetsView offsets) const override
    {
        return ColumnLowCardinality::create(
            dictionary.getColumnUniquePtr(), getIndexes().replicate(offsets), isSharedDictionary(), hasSingleDictionaryForPart());
    }

    VectorWithMemoryTracking<MutableColumnPtr> scatter(size_t num_columns, SelectorView selector) const override;

    void getExtremes(Field & min, Field & max, size_t start, size_t end) const override
    {
        /// TODO: optimize to avoid materializing the full indexed column
        auto indexed = dictionary.getColumnUnique().getNestedColumn()->index(getIndexes(), 0);
        indexed->getExtremes(min, max, start, end);
    }

    void reserve(size_t n) override { idx.reserve(n); }
    size_t capacity() const override { return idx.capacity(); }
    void shrinkToFit() override { idx.shrinkToFit(); }

    /// Don't count the dictionary size as it can be shared between different blocks.
    size_t byteSize() const override { return idx.getIndexes()->byteSize() + (isSharedDictionary() ? 0 : getDictionary().byteSize()); }

    size_t byteSizeAt(size_t n) const override { return getDictionary().byteSizeAt(getIndexes().getUInt(n)); }
    size_t allocatedBytes() const override { return idx.getIndexes()->allocatedBytes() + getDictionary().allocatedBytes(); }

    void forEachSubcolumn(ColumnCallback callback) const override
    {
        callback(idx.getIndexesPtr());

        /// Column doesn't own dictionary if it's shared.
        if (!dictionary.isShared())
            callback(dictionary.getColumnUniquePtr());
    }

    void forEachMutableSubcolumn(MutableColumnCallback callback) override
    {
        callback(idx.getIndexesPtr());

        /// Column doesn't own dictionary if it's shared.
        if (!dictionary.isShared())
            callback(dictionary.getColumnUniquePtr());
    }

    void forEachSubcolumnRecursively(RecursiveColumnCallback callback) const override
    {
        /** It is important to have both const and non-const versions here.
          * The behavior of ColumnUnique::forEachSubcolumnRecursively differs between const and non-const versions.
          * The non-const version will update a field in ColumnUnique.
          * In the meantime, the default implementation IColumn::forEachSubcolumnRecursively uses const_cast,
          * so when the const version is called, the field will still be mutated.
          * This can lead to a data race if constness is expected.
          */
        callback(*idx.getIndexesPtr());
        idx.getIndexesPtr()->forEachSubcolumnRecursively(callback);

        /// Column doesn't own dictionary if it's shared.
        if (!dictionary.isShared())
        {
            callback(*dictionary.getColumnUniquePtr());
            dictionary.getColumnUniquePtr()->forEachSubcolumnRecursively(callback);
        }
    }

    void forEachMutableSubcolumnRecursively(RecursiveMutableColumnCallback callback) override
    {
        callback(*idx.getIndexesPtr());
        idx.getIndexesPtr()->forEachMutableSubcolumnRecursively(callback);

        /// Column doesn't own dictionary if it's shared.
        if (!dictionary.isShared())
        {
            callback(*dictionary.getColumnUniquePtr());
            dictionary.getColumnUniquePtr()->forEachMutableSubcolumnRecursively(callback);
        }
    }

    bool structureEquals(const IColumn & rhs) const override
    {
        if (const auto * rhs_low_cardinality = typeid_cast<const ColumnLowCardinality *>(&rhs))
            return idx.getIndexes()->structureEquals(*rhs_low_cardinality->idx.getIndexes())
                && dictionary.getColumnUnique().structureEquals(rhs_low_cardinality->dictionary.getColumnUnique());
        return false;
    }

    /// The type of the indexes depends on the size of the dictionary of each block and does not change the set of
    /// streams of the column. Otherwise a writer would rebuild every block of a `JSON` column with a `LowCardinality`
    /// typed path to the structure of its first block, see `MergeTreeDataPartWriterOnDisk::prepareBlockForWriting`.
    bool dynamicStructureEquals(const IColumn & rhs) const override
    {
        if (const auto * rhs_low_cardinality = typeid_cast<const ColumnLowCardinality *>(&rhs))
            return dictionary.getColumnUnique().dynamicStructureEquals(rhs_low_cardinality->dictionary.getColumnUnique());
        return false;
    }

    double getRatioOfDefaultRows(double sample_ratio) const override
    {
        return getIndexes().getRatioOfDefaultRows(sample_ratio);
    }

    UInt64 getNumberOfDefaultRows() const override
    {
        return getIndexes().getNumberOfDefaultRows();
    }

    bool hasOnlyTypeDefaults() const override
    {
        return getIndexes().hasOnlyTypeDefaults();
    }

    void getIndicesOfNonDefaultRows(Offsets & indices, size_t from, size_t limit) const override
    {
        getIndexes().getIndicesOfNonDefaultRows(indices, from, limit);
    }

    bool valuesHaveFixedSize() const override { return getDictionary().valuesHaveFixedSize(); }
    bool isFixedAndContiguous() const override { return false; }
    size_t sizeOfValueIfFixed() const override { return getDictionary().sizeOfValueIfFixed(); }
    bool isNumeric() const override { return getDictionary().isNumeric(); }
    bool lowCardinality() const override { return true; }
    bool isCollationSupported() const override { return getDictionary().getNestedColumn()->isCollationSupported(); }

    /**
     * Checks if the dictionary column is Nullable(T).
     * So LC(Nullable(T)) would return true, LC(U) -- false.
     */
    bool nestedIsNullable() const { return isColumnNullable(*dictionary.getColumnUnique().getNestedColumn()); }

    /// When `offset` is given, only the rows in `[offset, offset + map.size())` are affected and `map`
    /// covers just that range; otherwise it must cover the whole column.
    void applyNegatedNullMap(NullMapView map, size_t offset = 0);
    bool nestedCanBeInsideNullable() const { return dictionary.getColumnUnique().getNestedColumn()->canBeInsideNullable(); }
    void nestedToNullable() { dictionary.getColumnUnique().nestedToNullable(); }
    void nestedRemoveNullable() { dictionary.getColumnUnique().nestedRemoveNullable(); }
    MutableColumnPtr cloneNullable() const;

    /// Promote a non-nullable dictionary to `Nullable(T)` in place, rebuilding it with a NULL placeholder
    /// and remapping the indexes accordingly. Unlike `nestedToNullable()`, this keeps existing values valid.
    void convertDictionaryToNullableInplace() { compactInplaceToNullable(); }

    void compactDictionaryInplace() { compactInplace(); }

    ColumnPtr cloneWithDefaultOnNull() const;

    const IColumnUnique & getDictionary() const { return dictionary.getColumnUnique(); }
    IColumnUnique & getDictionary() { return dictionary.getColumnUnique(); }
    const ColumnPtr & getDictionaryPtr() const { return dictionary.getColumnUniquePtr(); }
    ColumnPtr & getDictionaryPtr() { return dictionary.getColumnUniquePtr(); }
    /// IColumnUnique & getUnique() { return static_cast<IColumnUnique &>(*column_unique); }
    /// ColumnPtr getUniquePtr() const { return column_unique; }

    /// IColumn & getIndexes() { return *idx.getIndexes(); }
    const IColumn & getIndexes() const { return *idx.getIndexes(); }
    const ColumnPtr & getIndexesPtr() const { return idx.getIndexes(); }
    size_t getSizeOfIndexType() const { return idx.getSizeOfIndexType(); }

    ALWAYS_INLINE size_t getIndexAt(size_t row) const
    {
        const IColumn * indexes = &getIndexes();

        switch (idx.getSizeOfIndexType())
        {
            case sizeof(UInt8): return assert_cast<const ColumnUInt8 *>(indexes)->getElement(row);
            case sizeof(UInt16): return assert_cast<const ColumnUInt16 *>(indexes)->getElement(row);
            case sizeof(UInt32): return assert_cast<const ColumnUInt32 *>(indexes)->getElement(row);
            case sizeof(UInt64): return assert_cast<const ColumnUInt64 *>(indexes)->getElement(row);
            default: throwUnexpectedLowCardinalityIndexType(idx.getSizeOfIndexType());
        }
    }

    /// The distinct dictionary positions used by rows [offset, offset + limit) of
    /// getIndexes(), in unspecified order. Requires offset + limit <= getIndexes().size().
    PaddedPODArray<UInt64> getDistinctIndexes(size_t offset, size_t limit) const;

    /// Filters the rows of this column as the elements of arrays delimited by `offsets`, in place, as
    /// `ColumnArray::filter` does, and `offsets` too. The dictionary does not change.
    void filterArrayElements(IColumn::Offsets & offsets, FilterView filt);

    ///void setIndexes(MutableColumnPtr && indexes_) { indexes = std::move(indexes_); }

    /// Set shared ColumnUnique for empty low cardinality column.
    void setSharedDictionary(const ColumnPtr & column_unique);
    bool isSharedDictionary() const { return dictionary.isShared(); }

    /// Set only after the `MergeTree` reader has verified that the entire part uses one dictionary.
    /// Unlike `isSharedDictionary`, this guarantees that dictionary indexes have the same meaning
    /// in every block read from the part.
    void setHasSingleDictionaryForPart(bool value) { has_single_dictionary_for_part = value; }
    bool hasSingleDictionaryForPart() const { return has_single_dictionary_for_part; }

    /// Append an index whose dictionary is already bound to this column.
    void insertDictionaryIndex(UInt64 index);

    /// Create column with new dictionary from column part.
    /// Dictionary will have only keys that are mentioned in index.
    MutablePtr cutAndCompact(size_t start, size_t length) const;

    /// Like `cutAndCompact(0, size())`, but keeps the binary representation of every value. Inserting a range
    /// into a dictionary replaces every `NaN` by one canonical `NaN`, and so it would make one value of the
    /// different `NaN` values that a legacy dictionary can hold.
    MutablePtr compactPreservingEncodings() const;

    struct DictionaryEncodedColumn
    {
        ColumnPtr dictionary;
        ColumnPtr indexes;
    };

    DictionaryEncodedColumn getMinimalDictionaryEncodedColumn(UInt64 offset, UInt64 limit) const;

    /// Returns `getMinimalDictionaryEncodedColumn(offset, limit).dictionary` without building the indexes.
    ColumnPtr getMinimalDictionary(UInt64 offset, UInt64 limit) const;

    ColumnPtr countKeys() const;

    bool containsNull() const;

private:
    class Dictionary
    {
    public:
        Dictionary(const Dictionary & other) = default;
        explicit Dictionary(MutableColumnPtr && column_unique, bool is_shared);
        explicit Dictionary(ColumnPtr column_unique, bool is_shared);

        [[nodiscard]] const WrappedPtr & getColumnUniquePtr() const { return column_unique; }
        WrappedPtr & getColumnUniquePtr() { return column_unique; }

        [[nodiscard]] const IColumnUnique & getColumnUnique() const { return static_cast<const IColumnUnique &>(*column_unique); }
        IColumnUnique & getColumnUnique() { return static_cast<IColumnUnique &>(*column_unique); }

        /// Dictionary may be shared for several mutable columns.
        /// Immutable columns may have the same column unique, which isn't necessarily shared dictionary.
        void setShared(const ColumnPtr & column_unique_);
        [[nodiscard]] bool isShared() const { return shared; }

        /// Create new dictionary with only keys that are mentioned in indexes.
        void compact(MutableColumnPtr & indexes);
        /// Create nullable dictionary with only keys that are mentioned in indexes.
        void compactToNullable(MutableColumnPtr & indexes);

        static MutableColumnPtr compact(const IColumnUnique & column_unique, MutableColumnPtr & indexes);
        static MutableColumnPtr compactToNullable(const IColumnUnique & column_unique, MutableColumnPtr & indexes);

    private:
        WrappedPtr column_unique;
        bool shared = false;
    };

    Dictionary dictionary;
    ColumnIndex idx;
    bool has_single_dictionary_for_part = false;

    void tryAdoptSharedDictionary(const ColumnLowCardinality & source);

    void compactInplace();
    void compactInplaceToNullable();
    void compactIfSharedDictionary();

    int compareAtImpl(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint, const Collator * collator=nullptr) const;

    void getPermutationImpl(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability, size_t limit, int nan_direction_hint, Permutation & res, const Collator * collator = nullptr) const;

    template <typename IndexColumn>
    void updatePermutationWithIndexType(
        IColumn::PermutationSortStability stability, size_t limit, const PaddedPODArray<UInt64> & rank_by_index,
        bool has_value_equal_entries, IColumn::Permutation & res, EqualRanges & equal_ranges) const;
};

bool isColumnLowCardinalityNullable(const IColumn & column);


}
