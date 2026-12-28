#pragma once

#include <Columns/IColumn.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnString.h>

#include <DataTypes/IDataType.h>
#include <DataTypes/Serializations/SerializationDynamic.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/StringHashForHeterogeneousLookup.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <base/sanitizer_defs.h>

namespace DB
{

class ColumnObject final : public COWHelper<IColumnHelper<ColumnObject>, ColumnObject>
{
public:
    struct Statistics
    {
        using SharedDataPathsStatistics = UnorderedMapWithMemoryTracking<String, size_t, StringHashForHeterogeneousLookup, StringHashForHeterogeneousLookup::transparent_key_equal>;

        /// The limit of `shared_data_paths_statistics` when nothing sets one.
        static constexpr size_t DEFAULT_MAX_SHARED_DATA_PATHS = 10000;

        /// Statistics for dynamic paths: (path) -> (total number of not-null values).
        UnorderedMapWithMemoryTracking<String, size_t> dynamic_paths_statistics;
        /// Statistics for the most frequent paths in shared data: (path) -> (total number of not-null values).
        SharedDataPathsStatistics shared_data_paths_statistics;
        /// The limit on the number of paths in `shared_data_paths_statistics` these statistics were built under.
        size_t max_shared_data_paths = DEFAULT_MAX_SHARED_DATA_PATHS;
    };

    using StatisticsPtr = std::shared_ptr<const Statistics>;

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

private:
    friend class COWHelper<IColumnHelper<ColumnObject>, ColumnObject>;

    ColumnObject(UnorderedMapWithMemoryTracking<String, MutableColumnPtr> typed_paths_, size_t max_dynamic_paths_, size_t max_dynamic_types_, const DataTypePtr & default_path_type_ = nullptr);
    ColumnObject(
        UnorderedMapWithMemoryTracking<String, MutableColumnPtr> typed_paths_,
        UnorderedMapWithMemoryTracking<String, MutableColumnPtr> dynamic_paths_,
        MutableColumnPtr shared_data_,
        size_t max_dynamic_paths_,
        size_t max_dynamic_paths_upper_bound_,
        size_t global_max_dynamic_paths_,
        size_t max_dynamic_types_,
        const StatisticsPtr & statistics_ = {},
        const DataTypePtr & default_path_type_ = nullptr,
        UInt64 dynamic_structure_id_ = 0);

    ColumnObject(const ColumnObject & other);

    /// Use StringHashForHeterogeneousLookup hash for hash maps to be able to use std::string_view in find() method.
    using PathToColumnMap = UnorderedMapWithMemoryTracking<String, WrappedPtr, StringHashForHeterogeneousLookup, StringHashForHeterogeneousLookup::transparent_key_equal>;
    using PathToDynamicColumnPtrMap = UnorderedMapWithMemoryTracking<String, ColumnDynamic *, StringHashForHeterogeneousLookup, StringHashForHeterogeneousLookup::transparent_key_equal>;
    using PathToVariantColumnPtrMap = UnorderedMapWithMemoryTracking<String, ColumnVariant *, StringHashForHeterogeneousLookup, StringHashForHeterogeneousLookup::transparent_key_equal>;
public:
    /** Create immutable column using immutable arguments. This arguments may be shared with other columns.
      * Use mutate in order to make mutable column and mutate shared nested columns.
      */
    using Base = COWHelper<IColumnHelper<ColumnObject>, ColumnObject>;

    static Ptr create(
        const UnorderedMapWithMemoryTracking<String, ColumnPtr> & typed_paths_,
        const UnorderedMapWithMemoryTracking<String, ColumnPtr> & dynamic_paths_,
        const ColumnPtr & shared_data_,
        size_t max_dynamic_paths_,
        size_t max_dynamic_paths_upper_bound_,
        size_t global_max_dynamic_paths_,
        size_t max_dynamic_types_,
        const StatisticsPtr & statistics_ = {},
        const DataTypePtr & default_path_type_ = nullptr,
        UInt64 dynamic_structure_id_ = 0);

    static MutablePtr create(
        UnorderedMapWithMemoryTracking<String, MutableColumnPtr> typed_paths_,
        UnorderedMapWithMemoryTracking<String, MutableColumnPtr> dynamic_paths_,
        MutableColumnPtr shared_data_,
        size_t max_dynamic_paths_,
        size_t max_dynamic_paths_upper_bound_,
        size_t global_max_dynamic_paths_,
        size_t max_dynamic_types_,
        const StatisticsPtr & statistics_ = {},
        const DataTypePtr & default_path_type_ = nullptr,
        UInt64 dynamic_structure_id_ = 0);

    static MutablePtr create(UnorderedMapWithMemoryTracking<String, MutableColumnPtr> typed_paths_, size_t max_dynamic_paths_, size_t max_dynamic_types_, const DataTypePtr & default_path_type_ = nullptr);

    std::string getName() const override;

    const char * getFamilyName() const override
    {
        return "Object";
    }

    TypeIndex getDataType() const override
    {
        return TypeIndex::Object;
    }

    MutableColumnPtr cloneEmpty() const override;
    MutableColumnPtr cloneResized(size_t size) const override;

    size_t size() const override
    {
        return shared_data->size();
    }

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
#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertFrom(const IColumn & src, size_t n) override;
    void insertRangeFrom(const IColumn & src, size_t start, size_t length) override;
#else
    void doInsertFrom(const IColumn & src, size_t n) override;
    void doInsertRangeFrom(const IColumn & src, size_t start, size_t length) override;
#endif
    /// TODO: implement more optimal insertManyFrom
    void insertDefault() override;
    void insertManyDefaults(size_t length) override;

    void popBack(size_t n) override;

    std::string_view serializeValueIntoArena(size_t n, Arena & arena, char const *& begin, const IColumn::SerializationSettings * settings) const override;
    void deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings * settings) override;
    std::optional<size_t> getSerializedValueSize(size_t, const IColumn::SerializationSettings *) const override { return std::nullopt; }

    void updateHashWithValue(size_t n, SipHash & hash) const override;

    /// Used for deduplication: hashes the raw in-memory representation of typed paths,
    /// dynamic paths and shared data. The hash is the same for the same INSERT data,
    /// but NOT necessarily the same for logically equivalent data with different path
    /// distribution between dynamic paths and shared data.
    void updateHashWithValueRange(size_t begin, size_t end, SipHash & hash) const override;

    NO_SANITIZE_UNSIGNED_OVERFLOW
    void computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const override;
    void updateHashFast(SipHash & hash) const override;

    ColumnPtr filter(FilterView filt, ssize_t result_size_hint) const override;
    void filter(FilterView filt) override;
    void expand(FilterView mask, bool inverted) override;
    ColumnPtr permute(PermutationView perm, size_t limit) const override;
    ColumnPtr index(const IColumn & indexes, size_t limit) const override;
    ColumnPtr replicate(OffsetsView replicate_offsets) const override;
    VectorWithMemoryTracking<MutableColumnPtr> scatter(size_t num_columns, SelectorView selector) const override;

    void getPermutation(PermutationSortDirection direction, PermutationSortStability stability,
                        size_t limit, int nan_direction_hint, Permutation & res) const override;
    void updatePermutation(PermutationSortDirection direction, PermutationSortStability stability,
                           size_t limit, int nan_direction_hint, Permutation & res, EqualRanges & equal_ranges) const override;

#if !defined(DEBUG_OR_SANITIZER_BUILD)
    int compareAt(size_t, size_t, const IColumn &, int nan_direction_hint) const override;
#else
    int doCompareAt(size_t, size_t, const IColumn &, int nan_direction_hint) const override;
#endif
    void getExtremes(Field & min, Field & max, size_t start, size_t end) const override;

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

    void forEachSubcolumn(ColumnCallback callback) const override;

    void forEachSubcolumnRecursively(RecursiveColumnCallback callback) const override;

    bool structureEquals(const IColumn & rhs) const override;

    ColumnPtr compress(bool force_compression) const override;

    void finalize() override;
    bool isFinalized() const override;
    bool canBeInsideNullable() const override { return true; }

    bool hasDynamicStructure() const override { return true; }
    bool dynamicStructureEquals(const IColumn & rhs) const override;
    void takeExactDynamicStructureFrom(const IColumn & source) override;
    void chooseDynamicStructureForMerge(const VectorWithMemoryTracking<ColumnPtr> & source_columns, std::optional<size_t> max_dynamic_subcolumns) override;
    void fixDynamicStructure() override;

    /// Non-zero if the dynamic structure is fixed: dynamic paths cannot be added or removed while the column has data.
    /// Copies and clones keep the id, so columns with the same id have the same set of dynamic paths.
    UInt64 getDynamicStructureId() const { return dynamic_structure_id; }

    const PathToColumnMap & getTypedPaths() const { return typed_paths; }
    PathToColumnMap & getTypedPaths() { return typed_paths; }

    /// Flat vector of typed path column pointers in the same order as sorted_typed_paths.
    /// Used for cache-friendly iteration in hot loops (e.g., default filling).
    const VectorWithMemoryTracking<IColumn *> & getSortedTypedPathColumns() const { return sorted_typed_path_columns; }

    const PathToColumnMap & getDynamicPaths() const { return dynamic_paths; }
    PathToColumnMap & getDynamicPaths() { return dynamic_paths; }

    /// Only for JSON without default path type, where dynamic paths are `Dynamic` columns.
    const PathToDynamicColumnPtrMap & getDynamicPathsPtrs() const { chassert(!default_path_type); return dynamic_paths_ptrs; }
    PathToDynamicColumnPtrMap & getDynamicPathsPtrs() { chassert(!default_path_type); return dynamic_paths_ptrs; }

    /// Only for `JSON(DEFAULT PATH TYPE T)`, where dynamic paths are single-alternative `Variant` columns.
    const PathToVariantColumnPtrMap & getDefaultTypeDynamicPathsPtrs() const { chassert(default_path_type); return default_type_dynamic_paths_ptrs; }
    PathToVariantColumnPtrMap & getDefaultTypeDynamicPathsPtrs() { chassert(default_path_type); return default_type_dynamic_paths_ptrs; }

    /// `JSON(DEFAULT PATH TYPE T)`: all non-typed paths have type `T`.
    /// Every dynamic path is a single-alternative `Variant(X)` column (where `X` is `removeNullableOrLowCardinalityNullable(T)`),
    /// with `NULL` marking an absent path and explicit default values preserved.
    /// Shared data has type `Array(Tuple(String, X))` and stores only present values.
    const DataTypePtr & getDefaultPathType() const { return default_path_type; }
    bool hasDefaultPathType() const { return default_path_type != nullptr; }

    /// Helpers for single-alternative `Variant(X)` dynamic path columns of `JSON(DEFAULT PATH TYPE T)`.
    /// All discriminator-0 access is encapsulated here so callers never manipulate `ColumnVariant` internals directly.

    /// Global discriminator of the single alternative in every `DEFAULT PATH TYPE` `Variant(X)` dynamic path column.
    static constexpr ColumnVariant::Discriminator DEFAULT_TYPE_VARIANT_DISCRIMINATOR = 0;

    /// The local discriminator of the single alternative in a `Variant(X)` dynamic path column.
    static ColumnVariant::Discriminator getDefaultTypeDynamicPathLocalDiscriminator(const ColumnVariant & path_column)
    {
        return path_column.localDiscriminatorByGlobal(DEFAULT_TYPE_VARIANT_DISCRIMINATOR);
    }

    /// The underlying values column (`X`) stored inside a `Variant(X)` dynamic path column.
    static ColumnPtr getDefaultTypeDynamicPathValuesColumn(const ColumnVariant & path_column);
    /// The underlying values column (`X`) and row offset for row `n` of a `Variant(X)` dynamic path column.
    /// The path must be present (non-NULL) at row `n`.
    static std::pair<const IColumn *, size_t> getDefaultTypeDynamicPathValue(const ColumnVariant & path_column, size_t n);
    /// Same as `getDefaultTypeDynamicPathValue`, returning `{nullptr, 0}` if the path is absent (NULL) at row `n`.
    static std::pair<ColumnPtr, size_t> getDefaultTypeDynamicPathValuePtr(const ColumnPtr & path_column, size_t n);
    /// Appends value `n` from column `src` (of type `X`) to a `Variant(X)` dynamic path column.
    static void insertDefaultTypeDynamicPathValueFrom(ColumnVariant & path_column, const IColumn & src, size_t n);
    /// Appends a value to a `Variant(X)` dynamic path column: `insert_value` receives the mutable values column `X`
    /// and should either append one value and return true, or leave it unchanged and return false.
    template <typename InsertValue>
    static bool insertDefaultTypeDynamicPathValue(ColumnVariant & path_column, InsertValue && insert_value)
    {
        auto & values_column = path_column.getVariantByGlobalDiscriminator(DEFAULT_TYPE_VARIANT_DISCRIMINATOR);
        const size_t prev_values_size = values_column.size();
        if (!insert_value(values_column))
            return false;

        auto & discriminators = path_column.getLocalDiscriminators();
        const size_t prev_discriminators_size = discriminators.size();
        try
        {
            discriminators.push_back(getDefaultTypeDynamicPathLocalDiscriminator(path_column));
            path_column.getOffsets().push_back(prev_values_size);
        }
        catch (...)
        {
            if (discriminators.size() != prev_discriminators_size)
                discriminators.pop_back();
            if (values_column.size() != prev_values_size)
                values_column.popBack(values_column.size() - prev_values_size);
            throw;
        }
        return true;
    }

    /// Type and serialization of shared data / variant values (`X = removeNullableOrLowCardinalityNullable(T)`).
    const DataTypePtr & getDefaultPathValuesType() const { return default_path_values_type; }
    const SerializationPtr & getDefaultPathValuesSerialization() const { return default_path_values_serialization; }

    /// Binary serialization/deserialization of a single value of `X` (without null flag) for a `Variant(X)` dynamic path.
    /// For `serializeDefaultTypeDynamicPathValueBinary`, the path must be present (non-NULL) at row `n`.
    void serializeDefaultTypeDynamicPathValueBinary(const ColumnVariant & path_column, size_t n, WriteBuffer & ostr, const FormatSettings & settings) const;
    void deserializeDefaultTypeDynamicPathValueBinary(ColumnVariant & path_column, ReadBuffer & istr, const FormatSettings & settings) const;

    /// Dynamic path names in sorted order, so that all paths under a prefix form one range.
    const SetWithMemoryTracking<std::string_view> & getSortedDynamicPaths() const { return sorted_dynamic_paths; }

    const StatisticsPtr & getStatistics() const { return statistics; }
    /// Calculated statistics keep at most `max_shared_data_paths` shared data paths, `DEFAULT_MAX_SHARED_DATA_PATHS` if not set.
    StatisticsPtr getOrCalculateStatistics(std::optional<size_t> max_shared_data_paths = {}) const;
    /// Whether the statistics have shared data paths, without calculating them.
    bool hasSharedDataPathsStatistics() const;
    bool hasStatistics() const override { return true; }
    void takeOrCalculateStatisticsFrom(const VectorWithMemoryTracking<ColumnPtr> & source_columns, const CalculateStatisticsSettings & settings) override;

    const ColumnPtr & getSharedDataPtr() const { return shared_data; }
    ColumnPtr & getSharedDataPtr() { return shared_data; }
    IColumn & getSharedDataColumn() { return *shared_data; }

    const ColumnArray & getSharedDataNestedColumn() const { return assert_cast<const ColumnArray &>(*shared_data); }
    ColumnArray & getSharedDataNestedColumn() { return assert_cast<ColumnArray &>(*shared_data); }

    ColumnArray::Offsets & getSharedDataOffsets() { return assert_cast<ColumnArray &>(*shared_data).getOffsets(); }
    ColumnArray::OffsetsView getSharedDataOffsets() const { return assert_cast<const ColumnArray &>(*shared_data).getOffsets(); }

    std::pair<ColumnString *, ColumnString *> getSharedDataPathsAndValues()
    {
        auto & column_array = assert_cast<ColumnArray &>(*shared_data);
        auto & column_tuple = assert_cast<ColumnTuple &>(column_array.getData());
        return {assert_cast<ColumnString *>(&column_tuple.getColumn(0)), assert_cast<ColumnString *>(&column_tuple.getColumn(1))};
    }

    static std::tuple<ColumnString *, ColumnString *, Offsets *> getSharedDataPathsValuesAndOffsets(IColumn & shared_data_column)
    {
        auto & column_array = assert_cast<ColumnArray &>(shared_data_column);
        auto & column_tuple = assert_cast<ColumnTuple &>(column_array.getData());
        return {assert_cast<ColumnString *>(&column_tuple.getColumn(0)), assert_cast<ColumnString *>(&column_tuple.getColumn(1)), &column_array.getOffsets()};
    }

    std::pair<const ColumnString *, const ColumnString *> getSharedDataPathsAndValues() const
    {
        const auto & column_array = assert_cast<const ColumnArray &>(*shared_data);
        const auto & column_tuple = assert_cast<const ColumnTuple &>(column_array.getData());
        return {assert_cast<const ColumnString *>(&column_tuple.getColumn(0)), assert_cast<const ColumnString *>(&column_tuple.getColumn(1))};
    }

    static std::tuple<const ColumnString *, const ColumnString *, OffsetsView> getSharedDataPathsValuesAndOffsets(const IColumn & shared_data_column)
    {
        const auto & column_array = assert_cast<const ColumnArray &>(shared_data_column);
        const auto & column_tuple = assert_cast<const ColumnTuple &>(column_array.getData());
        return {assert_cast<const ColumnString *>(&column_tuple.getColumn(0)), assert_cast<const ColumnString *>(&column_tuple.getColumn(1)), column_array.getOffsets()};
    }

    /// For `JSON(DEFAULT PATH TYPE T)`, where shared data values have type `T` or `X`.
    std::pair<ColumnString *, IColumn *> getSharedDataPathsAndDefaultTypeValues()
    {
        auto & column_tuple = assert_cast<ColumnTuple &>(getSharedDataNestedColumn().getData());
        return {assert_cast<ColumnString *>(&column_tuple.getColumn(0)), &column_tuple.getColumn(1)};
    }

    std::pair<const ColumnString *, const IColumn *> getSharedDataPathsAndDefaultTypeValues() const
    {
        const auto & column_tuple = assert_cast<const ColumnTuple &>(getSharedDataNestedColumn().getData());
        return {assert_cast<const ColumnString *>(&column_tuple.getColumn(0)), &column_tuple.getColumn(1)};
    }

    static std::tuple<ColumnString *, IColumn *, Offsets *> getSharedDataPathsDefaultTypeValuesAndOffsets(IColumn & shared_data_column)
    {
        auto & column_array = assert_cast<ColumnArray &>(shared_data_column);
        auto & column_tuple = assert_cast<ColumnTuple &>(column_array.getData());
        return {assert_cast<ColumnString *>(&column_tuple.getColumn(0)), &column_tuple.getColumn(1), &column_array.getOffsets()};
    }

    static std::tuple<const ColumnString *, const IColumn *, OffsetsView> getSharedDataPathsDefaultTypeValuesAndOffsets(const IColumn & shared_data_column)
    {
        const auto & column_array = assert_cast<const ColumnArray &>(shared_data_column);
        const auto & column_tuple = assert_cast<const ColumnTuple &>(column_array.getData());
        return {assert_cast<const ColumnString *>(&column_tuple.getColumn(0)), &column_tuple.getColumn(1), column_array.getOffsets()};
    }

    /// Paths of shared data, for JSON with and without default path type.
    const ColumnString & getSharedDataPaths() const
    {
        return assert_cast<const ColumnString &>(assert_cast<const ColumnTuple &>(getSharedDataNestedColumn().getData()).getColumn(0));
    }

    size_t getMaxDynamicTypes() const { return max_dynamic_types; }
    size_t getMaxDynamicPaths() const { return max_dynamic_paths; }
    size_t getMaxDynamicPathsUpperBound() const { return max_dynamic_paths_upper_bound; }
    size_t getGlobalMaxDynamicPaths() const { return global_max_dynamic_paths; }
    DataTypePtr getDynamicType() const { return make_intrusive<DataTypeDynamic>(max_dynamic_types); }

    /// Try to add new dynamic path. Returns pointer to the new dynamic
    /// path column or nullptr if limit on dynamic paths is reached.
    ColumnDynamic * tryToAddNewDynamicPath(std::string_view path);
    /// The same for JSON with default path type (`Variant` dynamic path).
    ColumnVariant * tryToAddNewDefaultTypeDynamicPath(std::string_view path);
    /// Throws an exception if cannot add.
    void addNewDynamicPath(std::string_view path);
    void addNewDynamicPath(std::string_view path, MutableColumnPtr column);
    bool canAddNewDynamicPath() const { return dynamic_paths.size() < max_dynamic_paths; }

    void setDynamicPaths(const VectorWithMemoryTracking<String> & paths);
    void setDynamicPaths(const VectorWithMemoryTracking<std::pair<String, ColumnPtr>> & paths);
    void setMaxDynamicPaths(size_t max_dynamic_paths_);
    /// Lowers the upper bound on max_dynamic_paths (and max_dynamic_paths with it).
    void setMaxDynamicPathsUpperBound(size_t max_dynamic_paths_upper_bound_);
    /// Lowers this column's upper bound to the source's, so a parsing limit travels with the data.
    void takeMaxDynamicPathsUpperBoundFrom(const ColumnObject & src);
    void setStatistics(const StatisticsPtr & statistics_) { statistics = statistics_; }

    static void serializePathAndValueIntoSharedData(ColumnString * shared_data_paths, ColumnString * shared_data_values, std::string_view path, const ColumnDynamic & column, size_t n);
    static void serializePathAndValueIntoSharedData(ColumnString * shared_data_paths, IColumn * shared_data_values, std::string_view path, const ColumnVariant & column, size_t n);
    static void deserializeValueFromSharedData(const ColumnString * shared_data_values, size_t n, IColumn & column);
    static void deserializeValueFromSharedData(const IColumn * shared_data_values, size_t n, ColumnVariant & column);

    /// Paths in shared data are sorted in each row. Use this method to find the lower bound for specific path in the row.
    static size_t findPathLowerBoundInSharedData(std::string_view path, const ColumnString & shared_data_paths, size_t start, size_t end);
    /// Insert all the data from shared data with specified path into a `ColumnDynamic` (plain JSON)
    /// or `ColumnVariant` (`JSON(DEFAULT PATH TYPE T)`).
    static void fillPathColumnFromSharedData(
        IColumn & path_column, std::string_view path, const ColumnPtr & shared_data_column, size_t start, size_t end);

    /// Due to previous bugs we can have an invalid state where we have some path
    /// both in shared data and in dynamic paths and only one value is not NULL.
    /// This methods repairs the column and removes this duplicate by removing path
    /// and value from shared data and keeping only dynamic path containing non-Null value.
    /// offset argument - is the offset from which we should check for duplicates.
    /// native_format argument - is the column read from a Native block and not from a data part.
    void repairDuplicatesInDynamicPathsAndSharedData(size_t offset = 0, bool native_format = false);

    void validateDynamicPathsSizes() const;

    /// Returns true if the object is empty on the specified row (has no typed paths, no real values dynamic paths and no paths in shared data).
    /// When skip_null_typed_paths is true, typed paths with NULL values are not considered present.
    bool isEmptyAt(size_t n, bool skip_null_typed_paths = false) const;

    /// Returns true if the object has at least one non-empty path on at least one row.
    /// When skip_null_typed_paths is true, typed paths with all NULL values are not considered present.
    bool hasNonEmptyRows(bool skip_null_typed_paths = false) const;

    /// Class that allows to iterate over paths inside single row in ColumnObject in sorted order.
    class SortedPathsIterator
    {
    public:
        enum class PathType
        {
            TYPED,
            DYNAMIC,
            SHARED_DATA,
        };

        struct PathInfo
        {
            PathType type{};
            std::string_view path;
            ColumnPtr column;
            size_t row{};
        };

        SortedPathsIterator(const ColumnObject & column_object_, size_t row_, bool skip_typed_nulls_ = false);

        void next();
        bool end();

        /// Compare paths and values of 2 iterators.
        /// Returns -1, 0, 1 if this iterator is less, equal or greater than rhs.
        [[nodiscard]] int compare(const SortedPathsIterator & rhs, int nan_direction_hint) const;

        /// If `materialize_shared_data_value` is false, `column` is not set for a path in shared data; use `getCurrentSharedDataValue`.
        [[nodiscard]] PathInfo getCurrentPathInfo(bool materialize_shared_data_value = true) const;

        /// Path string of the current entry.
        [[nodiscard]] std::string_view getCurrentPath() const;

        /// Raw serialized value of the current path when it is stored in shared data.
        /// Only valid when current_path_type == PathType::SHARED_DATA.
        [[nodiscard]] std::string_view getCurrentSharedDataValue() const;

        /// Serialize the current path's value into `buf`.
        ///
        /// For TYPED paths, writes the bare value using the declared serialization from
        /// `typed_path_serializations` (no type tag). For DYNAMIC paths, writes Dynamic binary
        /// (encodeDataType + value). For SHARED_DATA, copies the bytes verbatim.
        ///
        /// All path types are serialized as atomic leaves — Map and JSON typed paths are
        /// never flattened into child paths.
        void serializeCurrentValueBinary(
            const UnorderedMapWithMemoryTracking<String, SerializationPtr> & typed_path_serializations,
            WriteBuffer & buf) const;

    private:
        void setCurrentPath();
        [[nodiscard]] std::pair<ColumnPtr, size_t> getCurrentPathColumnAndRow() const;

        const ColumnObject & column_object;
        VectorWithMemoryTracking<std::string_view>::const_iterator typed_paths_it;
        VectorWithMemoryTracking<std::string_view>::const_iterator typed_paths_end;
        SetWithMemoryTracking<std::string_view>::const_iterator dynamic_paths_it;
        SetWithMemoryTracking<std::string_view>::const_iterator dynamic_paths_end;
        size_t shared_data_it;
        size_t shared_data_end;
        const ColumnString * shared_data_paths{};
        const IColumn * shared_data_values{};
        PathType current_path_type{};
        size_t row;
        bool skip_typed_nulls;
    };

    /// Dispatch helper compiling `func` separately for plain JSON (`std::false_type`, `ColumnDynamic`)
    /// and `DEFAULT PATH TYPE` (`std::true_type`, `ColumnVariant`), keeping hot paths devirtualized
    /// and branch-free inside loops without duplicating code.
    template <typename Func>
    decltype(auto) dispatchDefaultPathType(Func && func) const
    {
        if (unlikely(default_path_type != nullptr))
            return func(std::true_type{});
        return func(std::false_type{});
    }

    template <bool is_default_path_type>
    auto & getDynamicPathsPtrsForMode()
    {
        if constexpr (is_default_path_type)
            return default_type_dynamic_paths_ptrs;
        else
            return dynamic_paths_ptrs;
    }

    template <bool is_default_path_type>
    const auto & getDynamicPathsPtrsForMode() const
    {
        if constexpr (is_default_path_type)
            return default_type_dynamic_paths_ptrs;
        else
            return dynamic_paths_ptrs;
    }

    template <bool is_default_path_type>
    auto * tryToAddNewDynamicPathForMode(std::string_view path)
    {
        if constexpr (is_default_path_type)
            return tryToAddNewDefaultTypeDynamicPath(path);
        else
            return tryToAddNewDynamicPath(path);
    }

    /// Calls `func(path, column)` (or `func(column)` when unary) for each dynamic path.
    /// Uses concrete `ColumnDynamic` / `ColumnVariant` pointer maps to avoid virtual calls in hot loops.
    template <typename Func>
    void forEachDynamicPath(Func && func)
    {
        dispatchDefaultPathType([&](auto is_default_path_type)
        {
            for (auto & [path, column] : getDynamicPathsPtrsForMode<is_default_path_type>())
            {
                if constexpr (std::is_invocable_v<Func, decltype(*column)>)
                    func(*column);
                else
                    func(std::string_view(path), *column);
            }
        });
    }

    template <typename Func>
    void forEachDynamicPath(Func && func) const
    {
        dispatchDefaultPathType([&](auto is_default_path_type)
        {
            for (const auto & [path, column] : getDynamicPathsPtrsForMode<is_default_path_type>())
            {
                if constexpr (std::is_invocable_v<Func, decltype(std::as_const(*column))>)
                    func(std::as_const(*column));
                else
                    func(std::string_view(path), std::as_const(*column));
            }
        });
    }

private:
    using SortedDynamicPathColumns = VectorWithMemoryTracking<std::pair<std::string_view, ColumnDynamic *>>;
    using SortedDefaultTypeDynamicPathColumns = VectorWithMemoryTracking<std::pair<std::string_view, ColumnVariant *>>;

    template <bool is_default_path_type>
    auto & getSortedDynamicPathColumnsForMode()
    {
        if constexpr (is_default_path_type)
            return sorted_default_type_dynamic_path_columns;
        else
            return sorted_dynamic_path_columns;
    }

    template <bool is_default_path_type>
    const auto & getSortedDynamicPathColumnsForMode() const
    {
        if constexpr (is_default_path_type)
            return sorted_default_type_dynamic_path_columns;
        else
            return sorted_dynamic_path_columns;
    }

    template <bool is_default_path_type>
    auto getSharedDataPathsAndValuesForMode()
    {
        if constexpr (is_default_path_type)
            return getSharedDataPathsAndDefaultTypeValues();
        else
            return getSharedDataPathsAndValues();
    }

    template <bool is_default_path_type>
    auto getSharedDataPathsAndValuesForMode() const
    {
        if constexpr (is_default_path_type)
            return getSharedDataPathsAndDefaultTypeValues();
        else
            return getSharedDataPathsAndValues();
    }

    /// Correspondence between the dynamic paths of a source column and of this column, both with fixed dynamic structure.
    /// Holds positions in `sorted_dynamic_path_columns`, so it depends only on the two dynamic structures.
    struct InsertFromMapping
    {
        /// Pairs (source position, our position) of the common dynamic paths.
        VectorWithMemoryTracking<std::pair<size_t, size_t>> common_dynamic_paths;
        /// Positions of the source dynamic paths we don't have, they go to our shared data.
        VectorWithMemoryTracking<size_t> src_dynamic_paths_for_shared_data;
        /// Positions of our dynamic paths the source doesn't have.
        VectorWithMemoryTracking<size_t> dynamic_paths_missing_in_src;

        [[nodiscard]] bool sameDynamicPaths() const { return src_dynamic_paths_for_shared_data.empty() && dynamic_paths_missing_in_src.empty(); }
        bool operator==(const InsertFromMapping &) const = default;
    };

    template <bool is_default_path_type>
    void doInsertFromImpl(const ColumnObject & src_object_column, size_t n);
    template <bool is_default_path_type>
    void doInsertRangeFromImpl(const ColumnObject & src_object_column, size_t start, size_t length);
    const InsertFromMapping & getInsertFromMapping(const ColumnObject & src_object_column);
    InsertFromMapping buildInsertFromMapping(const ColumnObject & src_object_column) const;
    template <bool is_default_path_type>
    InsertFromMapping buildInsertFromMappingImpl(const ColumnObject & src_object_column) const;
    /// Inserts dynamic paths and shared data when both columns have fixed dynamic structure.
    void insertDynamicPathsAndSharedDataFromFixedStructure(const ColumnObject & src_object_column, size_t start, size_t length);
    template <bool is_default_path_type>
    void insertDynamicPathsAndSharedDataFromFixedStructureImpl(const ColumnObject & src_object_column, size_t start, size_t length);

    void unfixDynamicStructure();
    void rebuildSortedDynamicPathColumns();
    void setDynamicPathPtr(std::string_view path, IColumn * column);
    void setDynamicPathPtr(std::string_view path, IColumn * column, size_t sorted_index);
    void eraseDynamicPathPtr(std::string_view path);
    void clearDynamicPaths();
    void rollbackInsertedRow(
        size_t prev_size, size_t prev_paths_size, size_t prev_values_size, const UnorderedSetWithMemoryTracking<String> & new_dynamic_paths);

    /// `src_dynamic_paths_for_shared_data` - sorted source dynamic paths that go to our shared data, indexable, elements are
    /// pairs (path, column). `for_each_dynamic_path_to_fill` - calls its argument for each our dynamic path that may still
    /// lack the inserted rows and must be filled with defaults.
    template <bool with_default_path_type, typename SrcDynamicPathsForSharedData, typename ForEachDynamicPathToFill>
    void insertFromSharedDataAndFillRemainingDynamicPaths(
        const ColumnObject & src_object_column,
        const SrcDynamicPathsForSharedData & src_dynamic_paths_for_shared_data,
        ForEachDynamicPathToFill && for_each_dynamic_path_to_fill,
        size_t start,
        size_t length);
    void serializePathAndValueIntoArena(Arena & arena, const char *& begin, std::string_view path, std::string_view value, std::string_view & res) const;
    void serializeDynamicPathsAndSharedDataIntoArena(size_t n, Arena & arena, const char *& begin, std::string_view & res) const;
    template <bool is_default_path_type>
    void serializeDynamicPathsAndSharedDataIntoArenaImpl(size_t n, Arena & arena, const char *& begin, std::string_view & res) const;
    void deserializeDynamicPathsAndSharedDataFromArena(ReadBuffer & in);
    template <bool is_default_path_type>
    void updateHashWithValueImpl(size_t n, size_t start, size_t end, SipHash & hash) const;

    MutableColumnPtr createDynamicPathColumn() const;
    MutableColumnPtr createSharedDataColumn() const;
    void checkSharedDataColumn() const;
    void checkDynamicPathColumn(std::string_view path, const IColumn & column) const;
    IColumn * tryToAddNewDynamicPathImpl(std::string_view path);

    /// Rebuild sorted_typed_path_columns from current typed_paths pointers.
    /// Must be called after any operation that can replace typed path column pointers
    /// (e.g. forEachMutableSubcolumn).
    void rebuildSortedTypedPathColumns();

    /// Map path -> column for paths with explicitly specified types.
    /// This set of paths is constant and cannot be changed.
    PathToColumnMap typed_paths;
    /// Sorted list of typed paths. Used to avoid sorting paths every time in some methods.
    VectorWithMemoryTracking<std::string_view> sorted_typed_paths;
    /// Flat vector of typed path column pointers in the same order as sorted_typed_paths.
    /// Used for cache-friendly iteration in hot loops (e.g., default filling).
    VectorWithMemoryTracking<IColumn *> sorted_typed_path_columns;
    /// Map path -> column for dynamically added paths. All columns here are `Dynamic`
    /// (or single-alternative `Variant` with `DEFAULT PATH TYPE`). This set of paths
    /// can be extended during inserts into the column.
    PathToColumnMap dynamic_paths;
    /// Sorted list of dynamic paths. Used to avoid sorting paths every time in some methods.
    SetWithMemoryTracking<std::string_view> sorted_dynamic_paths;

    /// Store and use concrete pointers to ColumnDynamic / ColumnVariant to avoid virtual calls.
    /// With hundreds of dynamic paths these virtual calls are noticeable.
    /// Mutually exclusive: plain JSON populates `dynamic_paths_ptrs`, `DEFAULT PATH TYPE` populates `default_type_dynamic_paths_ptrs`.
    PathToDynamicColumnPtrMap dynamic_paths_ptrs;
    PathToVariantColumnPtrMap default_type_dynamic_paths_ptrs;
    /// Shared storage for all other paths and values. It's filled
    /// when the number of dynamic paths reaches the limit.
    /// It has type Array(Tuple(String, String)) and stores
    /// an array of pairs (path, binary serialized dynamic value) for each row.
    /// With default path type values have type `X = removeNullableOrLowCardinalityNullable(T)`.
    WrappedPtr shared_data;

    /// Type `T` of all non-typed paths in `JSON(DEFAULT PATH TYPE T)`, nullptr if not specified.
    DataTypePtr default_path_type;
    /// Type and serialization of shared data / variant values: `X = removeNullableOrLowCardinalityNullable(T)`.
    DataTypePtr default_path_values_type;
    SerializationPtr default_path_values_serialization;

    /// Maximum number of dynamic paths. If this limit is reached, all new paths will be inserted into shared data.
    /// This limit can be different for different instances of Object column. For example, we can decrease it
    /// in `chooseDynamicStructureForMerge` or `takeExactDynamicStructureFrom` before merge.
    size_t max_dynamic_paths;
    /// The value max_dynamic_paths is restored to when it is raised back (see `prepareForSquashing`).
    /// Usually equal to global_max_dynamic_paths, but a parsing setting can lower it for this instance.
    size_t max_dynamic_paths_upper_bound;
    /// Global limit on number of dynamic paths for all column instances of this Object type. It's the limit specified
    /// in the type definition (for example 'JSON(max_dynamic_paths=N)').
    /// Never narrowed: it takes part in `getName`/`structureEquals`/`dynamicStructureEquals`, so narrowing it would
    /// make a column mismatch the header built from its own type. Narrow max_dynamic_paths_upper_bound instead.
    /// Invariant: max_dynamic_paths <= max_dynamic_paths_upper_bound <= global_max_dynamic_paths.
    size_t global_max_dynamic_paths;
    /// Maximum number of dynamic types for each dynamic path. Used while creating Dynamic columns for new dynamic paths.
    size_t max_dynamic_types;
    /// Statistics on the number of non-null values for each dynamic path and for some shared data paths in the MergeTree data part.
    /// Calculated during serializing of data part in MergeTree. Used to determine the set of dynamic paths for the merged part.
    StatisticsPtr statistics;

    /// See `getDynamicStructureId`. If it's non-zero, max_dynamic_paths == dynamic_paths.size().
    UInt64 dynamic_structure_id = 0;
    /// Dynamic paths and their columns in sorted order. Filled only while the dynamic structure is fixed.
    /// Mutually exclusive: plain JSON populates `sorted_dynamic_path_columns`,
    /// `DEFAULT PATH TYPE` populates `sorted_default_type_dynamic_path_columns`.
    SortedDynamicPathColumns sorted_dynamic_path_columns;
    SortedDefaultTypeDynamicPathColumns sorted_default_type_dynamic_path_columns;
    /// Mappings for inserts while both columns have fixed dynamic structure: (source dynamic structure id) -> mapping.
    UnorderedMapWithMemoryTracking<UInt64, InsertFromMapping> insert_from_mappings;
};

}
