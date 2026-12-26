#pragma once

#include <Columns/IColumn.h>
#include <Columns/ColumnVector.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <base/unaligned.h>


namespace DB
{
struct FormatSettings;

/**
 * Column for storing Variant(...) type values.
 * Variant type represents a union of other data types.
 * For example, type Variant(T1, T2, ..., TN) means that each row of this type
 * has a value of either type T1 or T2 or ... or TN or none of them (NULL value)
 *
 * ColumnVariant stores:
 *   - The discriminators column, which determines which variant is stored in each row.
 *   - The offsets column, which determines the offset in the corresponding variant column in each row.
 *   - The list of variant columns with only real values (so the sizes of variant columns can be different).
 * Discriminator is an index of a variant in the variants list, it also has special value called NULL_DISCRIMINATOR
 * that indicates that the value in the row is NULL.
 *
 * We want to be able to extend Variant column for free without rewriting the data, but as we don't care about the
 * order of variants during Variant creation (we want Variant(T1, T2) to be the same as Variant(T2, T1)), we support
 * some global order of nested types inside Variant during type creation, so after extension the order of variant types
 * (and so their discriminators) can change. For example: Variant(T1, T3) -> Variant(T1, T2, T3).
 * To avoid full rewrite of discriminators column on Variant extension, we differentiate local order of variants
 * inside a column and global order of variants created during type creation. So, ColumnVariant stores only local
 * discriminators and additionally stores the mapping between global and local discriminators.
 * So, when we need to extend Variant column with new variant, we can just append it to a list of variant columns
 * with new local discriminator and update mapping from global to local orders.
 *
 * Note that two instances of ColumnVariant can have different local orders, so we should always use global
 * discriminators during inter-column interactions.
 *
 * Let's take an example with type Variant(UInt32, String, Array(UInt32)):
 * During type creation we will sort types by their names and get the global order: Array(UInt32), String, UInt32.
 * So, type Array(UInt32) will have global discriminator 0, String - 1 and UInt32 - 2.
 * Let's say we have a column with local order (String, UInt32, Array(UInt32)) and values:
 * 'Hello', 42, NULL, 'World', 43, [1, 2, 3], NULL, 44
 *
 * Let's see how these values will be stored in ColumnVariant:
 *
 * local_to_global_discriminators: {0 : 1, 1 : 2, 2 : 0}
 * global_to_local_discriminators: {0 : 2, 1 : 0, 2 : 1}
 * local_discriminators    offsets    String    UInt32    Array(UInt32)
 *         0                  0       'Hello'     42        [1, 2, 3]
 *         1                  0       'World'     43
 *  NULL_DISCRIMINATOR        0                   44
 *         0                  1
 *         1                  1
 *         2                  0
 *  NULL_DISCRIMINATOR        0
 *         1                  2
 *
 */
class ColumnVariant final : public COWHelper<IColumnHelper<ColumnVariant>, ColumnVariant>
{
public:
    using Discriminator = UInt8;
    using Discriminators = PaddedPODArray<Discriminator>;
    using DiscriminatorsView = PaddedSpan<const Discriminator>;
    using ColumnDiscriminators = ColumnVector<Discriminator>;
    using ColumnOffsets = ColumnVector<Offset>;

    static constexpr UInt8 NULL_DISCRIMINATOR = std::numeric_limits<Discriminator>::max(); /// 255
    static constexpr size_t MAX_NESTED_COLUMNS = std::numeric_limits<Discriminator>::max(); /// 255

    static constexpr size_t DISCRIMINATORS_BLOCK_SIZE = 32;

    /// Whether the DISCRIMINATORS_BLOCK_SIZE discriminators starting at `data` are all NULL_DISCRIMINATOR.
    static bool isBlockOfNullDiscriminators(const Discriminator * data)
    {
        static_assert(NULL_DISCRIMINATOR == 0xFF && DISCRIMINATORS_BLOCK_SIZE == 4 * sizeof(UInt64));
        UInt64 all_bits = unalignedLoad<UInt64>(data) & unalignedLoad<UInt64>(data + 8)
            & unalignedLoad<UInt64>(data + 16) & unalignedLoad<UInt64>(data + 24);
        return all_bits == std::numeric_limits<UInt64>::max();
    }

    struct ComparatorBase;

    using ComparatorAscendingUnstable = ComparatorAscendingUnstableImpl<ComparatorBase>;
    using ComparatorAscendingStable = ComparatorAscendingStableImpl<ComparatorBase>;
    using ComparatorDescendingUnstable = ComparatorDescendingUnstableImpl<ComparatorBase>;
    using ComparatorDescendingStable = ComparatorDescendingStableImpl<ComparatorBase>;
    using ComparatorEqual = ComparatorEqualImpl<ComparatorBase>;

private:
    friend class COWHelper<IColumnHelper<ColumnVariant>, ColumnVariant>;

    using NestedColumns = VectorWithMemoryTracking<WrappedPtr>;

    /// Create an empty column with provided variants.
    /// Variants are in global order.
    explicit ColumnVariant(MutableColumns && variants_);
    /// Variants are in local order according to provided mapping.
    explicit ColumnVariant(MutableColumns && variants_, const VectorWithMemoryTracking<Discriminator> & local_to_global_discriminators_);

    /// Create column from discriminators column and list of variant columns.
    /// Offsets column should be constructed according to the discriminators.
    /// Variants are in global order.
    ColumnVariant(MutableColumnPtr local_discriminators_, MutableColumns && variants_);
    /// Variants are in local order according to provided mapping.
    ColumnVariant(MutableColumnPtr local_discriminators_, MutableColumns && variants_, const VectorWithMemoryTracking<Discriminator> & local_to_global_discriminators_);

    /// Create column from discriminators column, offsets column and list of variant columns.
    /// Variants are in global order.
    ColumnVariant(MutableColumnPtr local_discriminators_, MutableColumnPtr offsets_, MutableColumns && variants_);
    /// Variants are in local order according to provided mapping.
    ColumnVariant(MutableColumnPtr local_discriminators_, MutableColumnPtr offsets_, MutableColumns && variants_, const VectorWithMemoryTracking<Discriminator> & local_to_global_discriminators_);

    ColumnVariant(const ColumnVariant &) = default;

public:
    /** Create immutable column using immutable arguments. This arguments may be shared with other variants.
      * Use IColumn::mutate in order to make mutable column and mutate shared nested variants.
      */
    using Base = COWHelper<IColumnHelper<ColumnVariant>, ColumnVariant>;
    static Ptr create(const Columns & variants_) { return create(variants_, VectorWithMemoryTracking<Discriminator>{}); }
    static Ptr create(const Columns & variants_, const VectorWithMemoryTracking<Discriminator> & local_to_global_discriminators_);
    static Ptr create(const ColumnPtr & local_discriminators_, const Columns & variants_) { return create(local_discriminators_, variants_, VectorWithMemoryTracking<Discriminator>{}); }
    static Ptr create(const ColumnPtr & local_discriminators_, const Columns & variants_, const VectorWithMemoryTracking<Discriminator> & local_to_global_discriminators_);
    static Ptr create(const ColumnPtr & local_discriminators_, const DB::ColumnPtr & offsets_, const Columns & variants_) { return create(local_discriminators_, offsets_, variants_, VectorWithMemoryTracking<Discriminator>{}); }
    static Ptr create(const ColumnPtr & local_discriminators_, const DB::ColumnPtr & offsets_, const Columns & variants_, const VectorWithMemoryTracking<Discriminator> & local_to_global_discriminators_);

    static MutablePtr create(MutableColumns && variants_)
    {
        return Base::create(std::move(variants_));
    }

    static MutablePtr create(MutableColumns && variants_, const VectorWithMemoryTracking<Discriminator> & local_to_global_discriminators_)
    {
        return Base::create(std::move(variants_), local_to_global_discriminators_);
    }


    static MutablePtr create(MutableColumnPtr local_discriminators_, MutableColumns && variants_)
    {
        return Base::create(std::move(local_discriminators_), std::move(variants_));
    }

    static MutablePtr create(MutableColumnPtr local_discriminators_, MutableColumns && variants_, const VectorWithMemoryTracking<Discriminator> & local_to_global_discriminators_)
    {
        return Base::create(std::move(local_discriminators_), std::move(variants_), local_to_global_discriminators_);
    }


    static MutablePtr create(MutableColumnPtr local_discriminators_, MutableColumnPtr offsets_, MutableColumns && variants_)
    {
        return Base::create(std::move(local_discriminators_), std::move(offsets_), std::move(variants_));
    }

    static MutablePtr create(MutableColumnPtr local_discriminators_, MutableColumnPtr offsets_, MutableColumns && variants_, const VectorWithMemoryTracking<Discriminator> & local_to_global_discriminators_)
    {
        return Base::create(std::move(local_discriminators_), std::move(offsets_), std::move(variants_), local_to_global_discriminators_);
    }


    std::string getName() const override;
    const char * getFamilyName() const override { return "Variant"; }
    TypeIndex getDataType() const override { return TypeIndex::Variant; }

    MutableColumnPtr cloneEmpty() const override;
    MutableColumnPtr cloneResized(size_t size) const override;

    size_t ALWAYS_INLINE offsetAt(size_t i) const { return getOffsets()[i]; }
    Discriminator ALWAYS_INLINE localDiscriminatorAt(size_t i) const { return getLocalDiscriminators()[i]; }
    Discriminator ALWAYS_INLINE globalDiscriminatorAt(size_t i) const { return globalDiscriminatorByLocal(getLocalDiscriminators()[i]); }

    Discriminator ALWAYS_INLINE globalDiscriminatorByLocal(Discriminator local_discr) const
    {
        /// NULL_DISCRIMINATOR is always the same in local and global orders.
        return local_discr == NULL_DISCRIMINATOR ? NULL_DISCRIMINATOR : local_to_global_discriminators[local_discr];
    }

    Discriminator ALWAYS_INLINE localDiscriminatorByGlobal(Discriminator global_discr) const
    {
        /// NULL_DISCRIMINATOR is always the same in local and global orders.
        return global_discr == NULL_DISCRIMINATOR ? NULL_DISCRIMINATOR : global_to_local_discriminators[global_discr];
    }

    size_t size() const override
    {
        return getOffsets().size();
    }

    Field operator[](size_t n) const override;
    void get(size_t n, Field & res) const override;
    void getValueNameImpl(WriteBufferFromOwnString &, size_t n, const Options &) const override;

    bool isDefaultAt(size_t n) const override;
    bool isNullAt(size_t n) const override;
    bool hasOnlyTypeDefaults() const override;
    std::string_view getDataAt(size_t n) const override;
    bool supportsGetDataAt() const override { return false; }

    void insertData(const char * pos, size_t length) override;
    void insert(const Field & x) override;
    bool tryInsert(const Field & x) override;

#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertFrom(const IColumn & src_, size_t n) override;
    void insertRangeFrom(const IColumn & src_, size_t start, size_t length) override;
    void insertManyFrom(const IColumn & src_, size_t position, size_t length) override;
#else
    using IColumn::insertFrom;
    using IColumn::insertManyFrom;
    using IColumn::insertRangeFrom;

    void doInsertFrom(const IColumn & src_, size_t n) override;
    void doInsertRangeFrom(const IColumn & src_, size_t start, size_t length) override;
    void doInsertManyFrom(const IColumn & src_, size_t position, size_t length) override;
#endif

    /// Methods for insertion from another Variant but with known mapping between global discriminators.
    void insertFrom(const IColumn & src_, size_t n, const VectorWithMemoryTracking<ColumnVariant::Discriminator> & global_discriminators_mapping);
    /// Don't insert data into variant with skip_discriminator global discriminator, it will be processed separately.
    void insertRangeFrom(const IColumn & src_, size_t start, size_t length, const VectorWithMemoryTracking<ColumnVariant::Discriminator> & global_discriminators_mapping, Discriminator skip_discriminator);
    void insertManyFrom(const IColumn & src_, size_t position, size_t length, const VectorWithMemoryTracking<ColumnVariant::Discriminator> & global_discriminators_mapping);

    /// Methods for insertion into a specific variant.
    void insertIntoVariantFrom(Discriminator global_discr, const IColumn & src_, size_t n);
    void insertRangeIntoVariantFrom(Discriminator global_discr, const IColumn & src_, size_t start, size_t length);
    void insertManyIntoVariantFrom(Discriminator global_discr, const IColumn & src_, size_t position, size_t length);
    void deserializeBinaryIntoVariant(Discriminator global_discr, const SerializationPtr & serialization, ReadBuffer & buf, const FormatSettings & format_settings);

    void insertDefault() override;
    void insertManyDefaults(size_t length) override;

    /// Insert a default value (NULL) if the column has exactly `expected_size` rows.
    void ALWAYS_INLINE insertDefaultIfSizeIs(size_t expected_size)
    {
        auto & offsets_data = getOffsets();
        if (offsets_data.size() != expected_size)
            return;

        auto & local_discriminators_data = getLocalDiscriminators();
        local_discriminators_data.push_back(NULL_DISCRIMINATOR);
        try
        {
            offsets_data.emplace_back();
        }
        catch (...)
        {
            local_discriminators_data.pop_back();
            throw;
        }
    }

    void popBack(size_t n) override;
    std::string_view serializeValueIntoArena(size_t n, Arena & arena, char const *& begin, const IColumn::SerializationSettings * settings) const override;
    void deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings * settings) override;
    char * serializeValueIntoMemory(size_t n, char * memory, const IColumn::SerializationSettings * settings) const override;
    std::optional<size_t> getSerializedValueSize(size_t n, const IColumn::SerializationSettings * settings) const override;

    void updateHashWithValue(size_t n, SipHash & hash) const override;
    void updateHashWithValueRange(size_t begin, size_t end, SipHash & hash) const override;
    void computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const override;
    void updateHashFast(SipHash & hash) const override;
    ColumnPtr filter(FilterView filt, ssize_t result_size_hint) const override;
    void filter(FilterView filt) override;
    void expand(FilterView mask, bool inverted) override;
    ColumnPtr permute(PermutationView perm, size_t limit) const override;
    ColumnPtr index(const IColumn & indexes, size_t limit) const override;
    template <typename Type>
    ColumnPtr indexImpl(PaddedSpan<const Type> indexes, size_t limit) const;
    ColumnPtr replicate(OffsetsView replicate_offsets) const override;
    VectorWithMemoryTracking<MutableColumnPtr> scatter(size_t num_columns, SelectorView selector) const override;
#if !defined(DEBUG_OR_SANITIZER_BUILD)
    int compareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const override;
#else
    int doCompareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const override;
#endif
    bool hasEqualValues() const override;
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
    ColumnPtr compress(bool force_compression) const override;
    double getRatioOfDefaultRows(double sample_ratio) const override;
    UInt64 getNumberOfDefaultRows() const override;
    void getIndicesOfNonDefaultRows(Offsets & indices, size_t from, size_t limit) const override;
    void finalize() override;
    bool isFinalized() const override;

    const IColumn & getVariantByLocalDiscriminator(size_t discr) const { return *variants[discr]; }
    const IColumn & getVariantByGlobalDiscriminator(size_t discr) const { return *variants[global_to_local_discriminators.at(discr)]; }
    IColumn & getVariantByLocalDiscriminator(size_t discr) { return *variants[discr]; }
    IColumn & getVariantByGlobalDiscriminator(size_t discr) { return *variants[global_to_local_discriminators.at(discr)]; }

    const ColumnPtr & getVariantPtrByLocalDiscriminator(size_t discr) const { return variants[discr]; }
    const ColumnPtr & getVariantPtrByGlobalDiscriminator(size_t discr) const { return variants[global_to_local_discriminators.at(discr)]; }
    ColumnPtr & getVariantPtrByLocalDiscriminator(size_t discr) { return variants[discr]; }
    ColumnPtr & getVariantPtrByGlobalDiscriminator(size_t discr) { return variants[global_to_local_discriminators.at(discr)]; }

    const NestedColumns & getVariants() const { return variants; }
    NestedColumns & getVariants() { return variants; }

    const IColumn & getLocalDiscriminatorsColumn() const { return *local_discriminators; }
    IColumn & getLocalDiscriminatorsColumn() { return *local_discriminators; }

    const ColumnPtr & getLocalDiscriminatorsPtr() const { return local_discriminators; }
    ColumnPtr & getLocalDiscriminatorsPtr() { return local_discriminators; }

    DiscriminatorsView ALWAYS_INLINE getLocalDiscriminators() const { return assert_cast<const ColumnDiscriminators &>(*local_discriminators).getData(); }
    Discriminators & ALWAYS_INLINE getLocalDiscriminators() { return assert_cast<ColumnDiscriminators &>(*local_discriminators).getData(); }

    const IColumn & getOffsetsColumn() const { return *offsets; }
    IColumn & getOffsetsColumn() { return *offsets; }

    const ColumnPtr & getOffsetsPtr() const { return offsets; }
    ColumnPtr & getOffsetsPtr() { return offsets; }

    OffsetsView ALWAYS_INLINE getOffsets() const { return assert_cast<const ColumnOffsets &>(*offsets).getData(); }
    Offsets & ALWAYS_INLINE getOffsets() { return assert_cast<ColumnOffsets &>(*offsets).getData(); }

    size_t getNumVariants() const { return variants.size(); }

    bool hasOnlyNulls() const
    {
        /// If all variants are empty, we have only NULL values.
        return std::all_of(variants.begin(), variants.end(), [](const WrappedPtr & v){ return v->empty(); });
    }

    /// Check if local and global order is the same.
    bool hasGlobalVariantsOrder() const
    {
        for (size_t i = 0; i != local_to_global_discriminators.size(); ++i)
        {
            if (local_to_global_discriminators[i] != i)
                return false;
        }

        return true;
    }

    VectorWithMemoryTracking<Discriminator> getLocalToGlobalDiscriminatorsMapping() const { return local_to_global_discriminators; }

    /// Check if we have only 1 non-empty variant and no NULL values,
    /// and if so, return the discriminator of this non-empty column.
    std::optional<Discriminator> getLocalDiscriminatorOfOneNoneEmptyVariantNoNulls() const;
    std::optional<Discriminator> getGlobalDiscriminatorOfOneNoneEmptyVariantNoNulls() const;

    /// Check if we have only 1 non-empty variant,
    /// and if so, return the discriminator of this non-empty column.
    std::optional<Discriminator> getGlobalDiscriminatorOfOneNoneEmptyVariant() const;


    /// Apply null map to a Variant column.
    /// Replace corresponding discriminators with NULL_DISCRIMINATOR
    /// and filter out rows in variants if needed.
    void applyNullMap(ColumnVector<UInt8>::ContainerView null_map);
    /// When `offset` is given, `null_map` covers the suffix `[offset, size())`: the affected range must end
    /// at the last row. Otherwise `null_map` must cover the whole column.
    void applyNegatedNullMap(ColumnVector<UInt8>::ContainerView null_map, size_t offset = 0);

    /// Create a null map column from the discriminators: 1 for NULL_DISCRIMINATOR rows, 0 otherwise.
    ColumnPtr createNullMap() const;

    /// Extend current column with new variants. Change global discriminators of current variants to the new
    /// according to the mapping and add new variants with new global discriminators.
    /// This extension doesn't rewrite any data, just adds new empty variants and modifies global/local discriminators matching.
    void extend(const VectorWithMemoryTracking<Discriminator> & old_to_new_global_discriminators, VectorWithMemoryTracking<std::pair<MutableColumnPtr, Discriminator>> && new_variants_and_discriminators);

    bool hasDynamicStructure() const override;
    bool dynamicStructureEquals(const IColumn & rhs) const override;
    void takeExactDynamicStructureFrom(const IColumn & source) override;
    void chooseDynamicStructureForMerge(const VectorWithMemoryTracking<ColumnPtr> & source_columns, std::optional<size_t> max_dynamic_subcolumns) override;
    void fixDynamicStructure() override;
    bool hasStatistics() const override;
    void takeOrCalculateStatisticsFrom(const VectorWithMemoryTracking<ColumnPtr> & source_columns, const CalculateStatisticsSettings & settings) override;

    void validateState(bool allow_logical_error = true) const;

private:
    void insertFromImpl(const IColumn & src_, size_t n, const VectorWithMemoryTracking<ColumnVariant::Discriminator> * global_discriminators_mapping);
    void insertRangeFromImpl(const IColumn & src_, size_t start, size_t length, const VectorWithMemoryTracking<ColumnVariant::Discriminator> * global_discriminators_mapping, const Discriminator * skip_discriminator);
    void insertManyFromImpl(const IColumn & src_, size_t position, size_t length, const VectorWithMemoryTracking<ColumnVariant::Discriminator> * global_discriminators_mapping);

    void initIdentityGlobalToLocalDiscriminatorsMapping();
    void constructOffsetsFromDiscriminators();

    /// When `offset` is given, `null_map` covers the suffix `[offset, size())` (the range must end at the
    /// last row); otherwise it must cover the whole column.
    template <bool inverted>
    void applyNullMapImpl(ColumnVector<UInt8>::ContainerView null_map, size_t offset = 0);

    WrappedPtr local_discriminators;
    WrappedPtr offsets;
    NestedColumns variants;

    VectorWithMemoryTracking<Discriminator> global_to_local_discriminators;
    VectorWithMemoryTracking<Discriminator> local_to_global_discriminators;
};


}
