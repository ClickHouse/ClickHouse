#pragma once

#include <utility>

#include <Columns/IColumnUnique.h>
#include <Columns/ReverseIndex.h>

#include <Columns/ColumnVector.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnFixedString.h>

#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/NumberTraits.h>

#include <Common/Exception.h>
#include <Common/typeid_cast.h>
#include <Common/assert_cast.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/NaNUtils.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>

#include <base/range.h>
#include <base/unaligned.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ATTEMPT_TO_READ_AFTER_EOF;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int ILLEGAL_COLUMN;
    extern const int NOT_IMPLEMENTED;
}

/** Stores another column with unique values
  * and also an index that allows to find position by value.
  *
  * This column is not used on it's own but only as implementation detail of ColumnLowCardinality.
  */
template <typename ColumnType>
class ColumnUnique final : public COWHelper<IColumnUnique, ColumnUnique<ColumnType>>
{
    friend class COWHelper<IColumnUnique, ColumnUnique<ColumnType>>;

private:
    ColumnUnique(MutableColumnPtr && holder, bool is_nullable);
    explicit ColumnUnique(const IDataType & type);
    ColumnUnique(const ColumnUnique & other);

public:
    std::string getName() const override { return "Unique(" + getNestedColumn()->getName() + ")"; }

    MutableColumnPtr cloneEmpty() const override;
    MutableColumnPtr cloneEmptyNullable() const override;

    const ColumnPtr & getNestedColumn() const override;
    const ColumnPtr & getNestedNotNullableColumn() const override { return column_holder; }
    bool nestedColumnIsNullable() const override { return is_nullable; }
    void nestedToNullable() override;
    void nestedRemoveNullable() override;

    size_t uniqueInsert(const Field & x) override;
    bool tryUniqueInsert(const Field & x, size_t & index) override;
    size_t uniqueInsertFrom(const IColumn & src, size_t n) override;
    void uniqueInsertRowsFrom(const IColumn & src, std::span<UInt64> rows) override;
    MutableColumnPtr uniqueInsertRangeFrom(const IColumn & src, size_t start, size_t length) override;
    IColumnUnique::IndexesWithOverflow uniqueInsertRangeWithOverflow(const IColumn & src, size_t start, size_t length,
                                                                     size_t max_dictionary_size) override;
    size_t uniqueInsertData(const char * pos, size_t length) override;

    /// The hash of the value for `uniqueInsertDataWithHash`.
    UInt64 hashForInsert(const char * pos, size_t length) const { return reverse_index.hashOf({pos, length}); }
    /// The value to insert for `pos`, with every NaN replaced by the NaN of `NaNOrZero`.
    std::string_view valueForInsert(const char * pos, size_t length) const;
    void prefetchInsertCell(UInt64 value_hash) const { reverse_index.prefetchCell(value_hash); }
    void prefetchInsertCellValue(UInt64 value_hash) const { reverse_index.prefetchCellValue(value_hash); }

    size_t uniqueInsertDataWithHash(const char * pos, size_t length, UInt64 value_hash)
    {
        const size_t default_index = getNestedTypeDefaultValueIndex();
        const std::string_view default_value = getRawColumnPtr()->getDataAt(default_index);
        if (default_value.size() == length && (length == 0 || (default_value[0] == pos[0] && default_value == std::string_view(pos, length))))
            return default_index;

        auto insertion_point = reverse_index.insert({pos, length}, value_hash);
        updateNullMask();
        return insertion_point;
    }

    size_t uniqueDeserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings * settings) override;
    size_t uniqueDeserializeAndInsertAggregationStateValueFromArena(ReadBuffer & in) override;

    size_t getDefaultValueIndex() const override { return 0; }
    size_t getNullValueIndex() const override;
    size_t getNestedTypeDefaultValueIndex() const override { return is_nullable ? 1 : 0; }
    bool canContainNulls() const override { return is_nullable; }

    Field operator[](size_t n) const override { return (*getNestedColumn())[n]; }
    void get(size_t n, Field & res) const override { getNestedColumn()->get(n, res); }
    void getValueNameImpl(WriteBufferFromOwnString & name_buf, size_t n, const IColumn::Options & options) const override
    {
        getNestedColumn()->getValueNameImpl(name_buf, n, options);
    }
    bool isDefaultAt(size_t n) const override { return n == 0; }
    std::string_view getDataAt(size_t n) const override { return getNestedColumn()->getDataAt(n); }
    bool supportsGetDataAt() const override { return getNestedColumn()->supportsGetDataAt(); }
    UInt64 get64(size_t n) const override { return getNestedColumn()->get64(n); }
    UInt64 getUInt(size_t n) const override { return getNestedColumn()->getUInt(n); }
    Int64 getInt(size_t n) const override { return getNestedColumn()->getInt(n); }
    Float64 getFloat64(size_t n) const override { return getNestedColumn()->getFloat64(n); }
    Float32 getFloat32(size_t n) const override { return getNestedColumn()->getFloat32(n); }
    bool getBool(size_t n) const override { return getNestedColumn()->getBool(n); }
    bool isNullAt(size_t n) const override { return is_nullable && n == getNullValueIndex(); }
    void collectSerializedValueSizes(PaddedPODArray<UInt64> & sizes, const UInt8 * is_null, const IColumn::SerializationSettings * settings) const override;
    std::optional<size_t> getSerializedValueSize(size_t n, const IColumn::SerializationSettings * settings) const override;
    std::string_view serializeValueIntoArena(size_t n, Arena & arena, char const *& begin, const IColumn::SerializationSettings * settings) const override;
    char * serializeValueIntoMemory(size_t n, char * memory, const IColumn::SerializationSettings * settings) const override;
    void updateHashWithValue(size_t n, SipHash & hash_func) const override;

#if !defined(DEBUG_OR_SANITIZER_BUILD)
    int compareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const override;
#else
    int doCompareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const override;
#endif

    void getExtremes(Field & min, Field & max, size_t start, size_t end) const override { column_holder->getExtremes(min, max, start, end); }
    bool valuesHaveFixedSize() const override { return column_holder->valuesHaveFixedSize(); }
    bool isFixedAndContiguous() const override { return column_holder->isFixedAndContiguous(); }
    size_t sizeOfValueIfFixed() const override { return column_holder->sizeOfValueIfFixed(); }
    bool isNumeric() const override { return column_holder->isNumeric(); }

    size_t byteSize() const override { return column_holder->byteSize(); }
    size_t byteSizeAt(size_t n) const override
    {
        return getNestedColumn()->byteSizeAt(n);
    }
    void protect() override { column_holder->protect(); }
    size_t allocatedBytes() const override
    {
        return column_holder->allocatedBytes() + reverse_index.allocatedBytes()
            + (nested_null_mask ? nested_null_mask->allocatedBytes() : 0);
    }

    void forEachSubcolumn(IColumn::ColumnCallback callback) const override
    {
        /// When `is_nullable`, `column_holder` is intentionally shared with
        /// `nested_column_nullable` (see `createNullMask`), so its `use_count` is
        /// normally `>= 2`. Exposing it here would make `IColumn::mutate`'s deep
        /// `chassert(sub->use_count() == 1)` fire on an invariant that `ColumnUnique`
        /// maintains by design. `ColumnUnique` is the sole writer of `column_holder`;
        /// the shared reference held by `nested_column_nullable` is read-only and
        /// managed through `updateNullMask`.
        if (!is_nullable)
            callback(column_holder);
    }

    void forEachMutableSubcolumn(IColumn::MutableColumnCallback callback) override
    {
        mutateWithoutNullableView([&] { callback(column_holder); });
    }

    void forEachSubcolumnRecursively(IColumn::RecursiveColumnCallback callback) const override
    {
        /// Mirror the guard in `forEachSubcolumn`: when `is_nullable`, `column_holder`
        /// is shared with `nested_column_nullable` by design (see `createNullMask`), so
        /// its `use_count` is `>= 2`. Exposing it here would make `IColumn::mutate`'s deep
        /// `chassert(sub.use_count() == 1)` walk fire on an invariant `ColumnUnique`
        /// maintains internally.
        if (!is_nullable)
            callback(*column_holder);
        column_holder->forEachSubcolumnRecursively(callback);
    }

    void forEachMutableSubcolumnRecursively(IColumn::RecursiveMutableColumnCallback callback) override
    {
        /// When `is_nullable`, `nested_column_nullable` keeps a second reference to
        /// `column_holder` (see `createNullMask`), so `column_holder->use_count() >= 2`.
        /// Drop that internal reference before exposing `column_holder` for mutation so the
        /// `assumeMutableRef` ownership check passes; re-create `nested_column_nullable`
        /// after the in-place mutations are done. Clone `nested_null_mask` because the
        /// original dictionary's nullable view keeps it shared and `updateNullMask` can
        /// later resize it. See `mutateWithoutNullableView`.
        mutateWithoutNullableView([&]
        {
            callback(*column_holder);
            column_holder->forEachMutableSubcolumnRecursively(callback);
        });
    }

    bool structureEquals(const IColumn & rhs) const override
    {
        if (auto rhs_concrete = typeid_cast<const ColumnUnique *>(&rhs))
            return column_holder->structureEquals(*rhs_concrete->column_holder);
        return false;
    }

    double getRatioOfDefaultRows(double) const override
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method 'getRatioOfDefaultRows' not implemented for ColumnUnique");
    }

    UInt64 getNumberOfDefaultRows() const override
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method 'getNumberOfDefaultRows' not implemented for ColumnUnique");
    }

    bool hasOnlyTypeDefaults() const override
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method 'hasOnlyTypeDefaults' not implemented for ColumnUnique");
    }

    void getIndicesOfNonDefaultRows(IColumn::Offsets &, size_t, size_t) const override
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method 'getIndicesOfNonDefaultRows' not implemented for ColumnUnique");
    }

    std::span<const UInt64> tryGetSavedHash() const override { return reverse_index.tryGetSavedHash(); }

    UInt128 getHash() const override { return hash.getHash(*getRawColumnPtr()); }

    /// This is strange. Please remove this method as soon as possible.
    std::optional<UInt64> getOrFindValueIndex(std::string_view value) const override
    {
        /// The reserved prefix slots are not in the reverse index, so match the default value here.
        if (auto index = getNestedTypeDefaultValueIndex(); getRawColumnPtr()->getDataAt(index) == value)
            return index;

        if (std::optional<UInt64> res = reverse_index.getIndex(value); res)
            return res;

        const IColumn & nested = *getNestedColumn();

        for (size_t i = 0; i < nested.size(); ++i)
            if (!nested.isNullAt(i) && nested.getDataAt(i) == value)
                return i;

        return {};
    }

private:
    IColumn::WrappedPtr column_holder;
    bool is_nullable;
    size_t size_of_value_if_fixed = 0;

    ReverseIndex<UInt64, ColumnType> reverse_index;

    /// For DataTypeNullable, stores null map.
    IColumn::WrappedPtr nested_null_mask;
    IColumn::WrappedPtr nested_column_nullable;

    class IncrementalHash
    {
    private:
        UInt128 hash{};
        std::atomic<size_t> num_added_rows;

        std::mutex mutex;
    public:
        IncrementalHash() : num_added_rows(0) {}

        UInt128 getHash(const ColumnType & column);
    };

    mutable IncrementalHash hash;

    void createNullMask();
    /// Runs once per inserted value, so the work stays out of line behind the flag.
    void updateNullMask()
    {
        if (is_nullable)
            updateNullMaskImpl();
    }
    void updateNullMaskImpl();

    static size_t numSpecialValues(bool is_nullable) { return is_nullable ? 2 : 1; }

    /// Re-creates `reverse_index` and the nullable view after `column_holder` was exposed for mutation.
    void restoreNullableView()
    {
        reverse_index.setColumn(getRawColumnPtr());
        if (is_nullable)
            nested_column_nullable = ColumnNullable::create(column_holder, nested_null_mask);
    }

    /// Drops the nullable view (it keeps a second reference to `column_holder`, see `createNullMask`),
    /// runs `mutate_subcolumns` and re-creates the view. The view is re-created in ordinary control
    /// flow, so an exception from that allocation (e.g. `MEMORY_LIMIT_EXCEEDED`) propagates to the
    /// caller. If anything throws, the view is re-created with the memory limit check disabled before
    /// rethrowing, so the dictionary never stays without its nullable view or with a stale `reverse_index`.
    template <typename F>
    void mutateWithoutNullableView(F && mutate_subcolumns)
    {
        try
        {
            if (is_nullable)
            {
                nested_column_nullable = nullptr;
                nested_null_mask = IColumn::mutate(nested_null_mask);
            }

            mutate_subcolumns();
            restoreNullableView();
        }
        catch (...)
        {
            LockMemoryExceptionInThread lock(VariableContext::Global);
            restoreNullableView();
            throw;
        }
    }
    size_t numSpecialValues() const { return numSpecialValues(is_nullable); }

    /// `column_holder` is intentionally shared with `nested_column_nullable` for `is_nullable`
    /// dictionaries (see `createNullMask`), so its `use_count` is normally `>= 2`. The
    /// non-const overload of `chameleon_ptr::get` would route through `assumeMutableRef`
    /// and trip `chassert(use_count() == 1)`. Bypass via the const overload + `const_cast`
    /// — `ColumnUnique` keeps strong ownership of `column_holder` and is the sole writer.
    ColumnType * getRawColumnPtr() { return const_cast<ColumnType *>(std::as_const(*this).getRawColumnPtr()); }
    const ColumnType * getRawColumnPtr() const { return assert_cast<const ColumnType *>(column_holder.get()); }

    /// `src` must be `ColumnType` or `Nullable(ColumnType)`.
    std::pair<const ColumnType *, std::optional<NullMapView>> getValuesAndNullMap(const IColumn & src) const;

    /// The NULL and default value rules of `uniqueInsertRangeFrom`. Returns nothing for any other value.
    ALWAYS_INLINE std::optional<size_t> getSpecialValueIndex(const ColumnType & src, std::optional<NullMapView> null_map, size_t row) const;

    template <typename IndexType>
    MutableColumnPtr uniqueInsertRangeImpl(
        const IColumn & src,
        size_t start,
        size_t length,
        size_t num_added_rows,
        typename ColumnVector<IndexType>::MutablePtr && positions_column,
        ReverseIndex<UInt64, ColumnType> * secondary_index,
        size_t max_dictionary_size);
};

template <typename ColumnType>
MutableColumnPtr ColumnUnique<ColumnType>::cloneEmpty() const
{
    return ColumnUnique<ColumnType>::create(column_holder->cloneResized(numSpecialValues()), is_nullable);
}

template <typename ColumnType>
MutableColumnPtr ColumnUnique<ColumnType>::cloneEmptyNullable() const
{
    auto holder = column_holder->cloneEmpty();
    holder->insertDefault();
    holder->insertDefault();
    return ColumnUnique<ColumnType>::create(std::move(holder), true);
}

template <typename ColumnType>
ColumnUnique<ColumnType>::ColumnUnique(const ColumnUnique & other)
    : column_holder(other.column_holder)
    , is_nullable(other.is_nullable)
    , size_of_value_if_fixed(other.size_of_value_if_fixed)
    , reverse_index(numSpecialValues(is_nullable), 0)
{
    reverse_index.setColumn(getRawColumnPtr());
    createNullMask();
}

template <typename ColumnType>
ColumnUnique<ColumnType>::ColumnUnique(const IDataType & type)
    : is_nullable(type.isNullable()), reverse_index(numSpecialValues(is_nullable), 0)
{
    const auto & holder_type = is_nullable ? *static_cast<const DataTypeNullable &>(type).getNestedType() : type;
    column_holder = holder_type.createColumn()->cloneResized(numSpecialValues());
    reverse_index.setColumn(getRawColumnPtr());

    /// Read fixed-size info before `createNullMask`, which shares `column_holder`
    /// via `nested_column_nullable` and would trip the `use_count() == 1` assertion
    /// on the next non-const `column_holder->` access.
    if (column_holder->valuesHaveFixedSize())
        size_of_value_if_fixed = column_holder->sizeOfValueIfFixed();

    createNullMask();
}

template <typename ColumnType>
ColumnUnique<ColumnType>::ColumnUnique(MutableColumnPtr && holder, bool is_nullable_)
    : column_holder(std::move(holder)), is_nullable(is_nullable_), reverse_index(numSpecialValues(is_nullable_), 0)
{
    if (column_holder->size() < numSpecialValues())
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Too small holder column for ColumnUnique.");
    if (isColumnNullable(*column_holder))
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Holder column for ColumnUnique can't be nullable.");

    reverse_index.setColumn(getRawColumnPtr());

    /// See the matching note above: read fixed-size info before `createNullMask`.
    if (column_holder->valuesHaveFixedSize())
        size_of_value_if_fixed = column_holder->sizeOfValueIfFixed();

    createNullMask();
}

template <typename ColumnType>
void ColumnUnique<ColumnType>::createNullMask()
{
    if (is_nullable)
    {
        size_t size = getRawColumnPtr()->size();
        if (!nested_null_mask)
        {
            ColumnUInt8::MutablePtr null_mask = ColumnUInt8::create(size, UInt8(0));
            null_mask->getData()[getNullValueIndex()] = 1;
            nested_null_mask = std::move(null_mask);
            nested_column_nullable = ColumnNullable::create(column_holder, nested_null_mask);
        }
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Null mask for ColumnUnique is already created.");
    }
}

template <typename ColumnType>
void ColumnUnique<ColumnType>::updateNullMaskImpl()
{
    if (!nested_null_mask)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Null mask for ColumnUnique is was not created.");

    size_t size = getRawColumnPtr()->size();

    /// `nested_null_mask` is intentionally shared with `nested_column_nullable`
    /// (see `createNullMask`), so its `use_count` is normally `>= 2`. Access via
    /// the const overload to bypass the `use_count() == 1` assertion in
    /// `assumeMutableRef`. `ColumnUnique` is the sole writer.
    const auto & const_null_mask = std::as_const(*this).nested_null_mask;
    if (const_null_mask->size() != size)
    {
        auto & null_mask_data = const_cast<ColumnUInt8 &>(assert_cast<const ColumnUInt8 &>(*const_null_mask)).getData();
        null_mask_data.resize_fill(size);
    }
}

template <typename ColumnType>
void ColumnUnique<ColumnType>::nestedToNullable()
{
    is_nullable = true;
    createNullMask();
}

template <typename ColumnType>
void ColumnUnique<ColumnType>::nestedRemoveNullable()
{
    is_nullable = false;
    nested_null_mask = nullptr;
    nested_column_nullable = nullptr;
}

template <typename ColumnType>
const ColumnPtr & ColumnUnique<ColumnType>::getNestedColumn() const
{
    if (is_nullable)
        return nested_column_nullable;

    return column_holder;
}

template <typename ColumnType>
size_t ColumnUnique<ColumnType>::getNullValueIndex() const
{
    if (!is_nullable)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ColumnUnique can't contain null values.");

    return 0;
}

template <typename>
struct is_float_vector : std::false_type {};

template <typename T>
requires is_floating_point<T>
struct is_float_vector<ColumnVector<T>> : std::true_type {};

template <typename T>
inline constexpr bool is_float_vector_v = is_float_vector<T>::value;

template <typename ColumnType>
inline std::string_view ColumnUnique<ColumnType>::valueForInsert(const char * pos, size_t length) const
{
    if constexpr (is_float_vector_v<ColumnType>)
    {
        using Float = typename ColumnType::ValueType;
        if (isNaN(unalignedLoad<Float>(pos)))
        {
            static const Float nan = NaNOrZero<Float>();
            return {reinterpret_cast<const char *>(&nan), sizeof(nan)};
        }
    }
    return {pos, length};
}

template <typename ColumnType>
size_t ColumnUnique<ColumnType>::uniqueInsert(const Field & x)
{
    if (x.isNull())
        return getNullValueIndex();

    // NaN can contain different sign or mantissa bits, but we need to consider all NaNs equal.
    if constexpr (is_float_vector_v<ColumnType>)
    {
        if (isNaN(x.safeGet<typename ColumnType::ValueType>()))
        {
            auto nan = NaNOrZero<typename ColumnType::ValueType>();
            return uniqueInsertData(reinterpret_cast<char *>(&nan), sizeof(nan));
        }
    }

    /// `column_holder` is shared with `nested_column_nullable` after `createNullMask`
    /// (for nullable dictionaries), so the non-const `WrappedPtr::operator->` would
    /// trip `assumeMutableRef`'s `chassert(use_count() == 1)`. `cloneEmpty` is a
    /// `const` method, so use the const overload via `std::as_const`.
    auto single_value_column = std::as_const(column_holder)->cloneEmpty();
    single_value_column->insert(x);
    auto single_value_data = single_value_column->getDataAt(0);

    return uniqueInsertData(single_value_data.data(), single_value_data.size());
}

template <typename ColumnType>
bool ColumnUnique<ColumnType>::tryUniqueInsert(const Field & x, size_t & index)
{
    if (x.isNull())
    {
        if (!is_nullable)
            return false;
        index = getNullValueIndex();
        return true;
    }

    /// See `uniqueInsert` for why `column_holder` is read via the `const` overload.
    auto single_value_column = std::as_const(column_holder)->cloneEmpty();
    if (!single_value_column->tryInsert(x))
        return false;

    // NaN can contain different sign or mantissa bits, but we need to consider all NaNs equal.
    if constexpr (is_float_vector_v<ColumnType>)
        if (isNaN(x.safeGet<typename ColumnType::ValueType>()))
        {
            auto nan = NaNOrZero<typename ColumnType::ValueType>();
            index = uniqueInsertData(reinterpret_cast<char *>(&nan), sizeof(nan));
            return true;
        }

    auto single_value_data = single_value_column->getDataAt(0);
    index = uniqueInsertData(single_value_data.data(), single_value_data.size());
    return true;
}

template <typename ColumnType>
size_t ColumnUnique<ColumnType>::uniqueInsertFrom(const IColumn & src, size_t n)
{
    if (is_nullable && src.isNullAt(n))
        return getNullValueIndex();

    if (const auto * nullable = checkAndGetColumn<ColumnNullable>(&src))
        return uniqueInsertFrom(nullable->getNestedColumn(), n);

    // NaN can contain different sign or mantissa bits, but we need to consider all NaNs equal.
    if constexpr (is_float_vector_v<ColumnType>)
        if (isNaN(src.getFloat64(n)))
        {
            auto nan = NaNOrZero<typename ColumnType::ValueType>();
            return uniqueInsertData(reinterpret_cast<char *>(&nan), sizeof(nan));
        }

    auto ref = src.getDataAt(n);
    return uniqueInsertData(ref.data(), ref.size());
}

template <typename ColumnType>
void ColumnUnique<ColumnType>::uniqueInsertRowsFrom(const IColumn & src, std::span<UInt64> rows)
{
    const auto [src_column, null_map] = getValuesAndNullMap(src);
    UInt64 previous_row = std::numeric_limits<UInt64>::max();
    UInt64 previous_index = 0;
    for (UInt64 & row : rows)
    {
        if (row != previous_row)
        {
            previous_row = row;
            if (auto special_index = getSpecialValueIndex(*src_column, null_map, row))
                previous_index = *special_index;
            else
                previous_index = uniqueInsertFrom(*src_column, row);
        }
        row = previous_index;
    }
}

template <typename ColumnType>
std::pair<const ColumnType *, std::optional<NullMapView>> ColumnUnique<ColumnType>::getValuesAndNullMap(const IColumn & src) const
{
    const ColumnType * src_column = nullptr;
    std::optional<NullMapView> null_map;

    if (const auto * nullable_column = checkAndGetColumn<ColumnNullable>(&src))
    {
        src_column = typeid_cast<const ColumnType *>(&nullable_column->getNestedColumn());
        null_map = nullable_column->tryGetNullMapData();
    }
    else
        src_column = typeid_cast<const ColumnType *>(&src);

    if (src_column == nullptr)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Invalid column type for ColumnUnique::insertRangeFrom. "
                        "Expected {}, got {}", column_holder->getName(), src.getName());

    return {src_column, null_map};
}

template <typename ColumnType>
std::optional<size_t> ColumnUnique<ColumnType>::getSpecialValueIndex(const ColumnType & src, std::optional<NullMapView> null_map, size_t row) const
{
    if (null_map && (*null_map)[row])
        return getNullValueIndex();
    if (src.getDataAt(row) == getRawColumnPtr()->getDataAt(getNestedTypeDefaultValueIndex()))
        return getNestedTypeDefaultValueIndex();
    return std::nullopt;
}

template <typename ColumnType>
size_t ColumnUnique<ColumnType>::uniqueInsertData(const char * pos, size_t length)
{
    /// The reserved prefix slots are not in the reverse index, so the default value is matched here.
    /// Comparing the first byte first keeps the `memcmp` call out of this path for the values that
    /// are not the default, which is all of them in a typical dictionary.
    const size_t default_index = getNestedTypeDefaultValueIndex();
    const std::string_view default_value = getRawColumnPtr()->getDataAt(default_index);
    if (default_value.size() == length && (length == 0 || (default_value[0] == pos[0] && default_value == std::string_view(pos, length))))
        return default_index;

    auto insertion_point = reverse_index.insert({pos, length});

    updateNullMask();

    return insertion_point;
}

template <typename ColumnType>
void ColumnUnique<ColumnType>::collectSerializedValueSizes(PaddedPODArray<UInt64> & sizes, const UInt8 * is_null, const IColumn::SerializationSettings * settings) const
{
    /// nullable is handled internally.
    chassert(is_null == nullptr);
    if (IColumn::empty())
        return;

    if (is_nullable)
        column_holder->collectSerializedValueSizes(sizes, assert_cast<const ColumnUInt8 &>(*nested_null_mask).getData().data(), settings);
    else
        column_holder->collectSerializedValueSizes(sizes, nullptr, settings);
}

template <typename ColumnType>
std::optional<size_t> ColumnUnique<ColumnType>::getSerializedValueSize(
    size_t n, const IColumn::SerializationSettings * settings) const
{
    if (is_nullable)
    {
        if (n == getNullValueIndex())
            return 1;
        auto nested_size = column_holder->getSerializedValueSize(n, settings);
        if (!nested_size)
            return std::nullopt;
        return 1 + *nested_size;
    }
    return column_holder->getSerializedValueSize(n, settings);
}

template <typename ColumnType>
std::string_view ColumnUnique<ColumnType>::serializeValueIntoArena(
    size_t n, Arena & arena, char const *& begin, const IColumn::SerializationSettings * settings) const
{
    if (is_nullable)
    {
        static constexpr auto s = sizeof(UInt8);

        auto * pos = arena.allocContinue(s, begin);
        UInt8 flag = (n == getNullValueIndex() ? 1 : 0);
        unalignedStore<UInt8>(pos, flag);

        if (n == getNullValueIndex())
            return std::string_view(pos, s);

        auto nested_ref = column_holder->serializeValueIntoArena(n, arena, begin, settings);

        /// serializeValueIntoArena may reallocate memory. Have to use ptr from nested_ref.data and move it back.
        return std::string_view(nested_ref.data() - s, nested_ref.size() + s);
    }


    return column_holder->serializeValueIntoArena(n, arena, begin, settings);
}

template <typename ColumnType>
char * ColumnUnique<ColumnType>::serializeValueIntoMemory(size_t n, char * memory, const IColumn::SerializationSettings * settings) const
{
    if (is_nullable)
    {
        UInt8 flag = (n == getNullValueIndex() ? 1 : 0);
        unalignedStore<UInt8>(memory, flag);
        ++memory;

        if (n == getNullValueIndex())
            return memory;
    }

    return column_holder->serializeValueIntoMemory(n, memory, settings);
}

template <typename ColumnType>
size_t ColumnUnique<ColumnType>::uniqueDeserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings * settings)
{
    if (is_nullable)
    {
        UInt8 val = 0;
        readBinaryLittleEndian<UInt8>(val, in);

        if (val)
            return getNullValueIndex();
    }

    /// Numbers, FixedString
    if (size_of_value_if_fixed)
    {
        if (in.available() < size_of_value_if_fixed)
            throw Exception(ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF, "Not enough data to deserialize fixed size value in ColumnUnique.");

        if constexpr (std::endian::native != std::endian::little && EndianSerialization<ColumnType>)
        {
            char buffer[sizeof(typename ColumnType::ValueType)];
            reverseMemcpy(buffer, in.position(), size_of_value_if_fixed);
            in.ignore(size_of_value_if_fixed);
            return uniqueInsertData(buffer, size_of_value_if_fixed);
        }

        size_t ret = uniqueInsertData(in.position(), size_of_value_if_fixed);
        in.ignore(size_of_value_if_fixed);
        return ret;
    }

    /// String
    bool serialize_string_with_zero_byte = settings && settings->serialize_string_with_zero_byte;
    size_t string_size = 0;
    readBinaryLittleEndian<size_t>(string_size, in);
    if (in.available() < string_size)
        throw Exception(ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF, "Not enough data to deserialize string value in ColumnUnique.");

    if (unlikely(string_size < serialize_string_with_zero_byte))
        throw Exception(ErrorCodes::INCORRECT_DATA, "String size is smaller than its zero-byte terminator");

    size_t ret = uniqueInsertData(in.position(), string_size - serialize_string_with_zero_byte);
    in.ignore(string_size);
    return ret;
}

template <typename ColumnType>
size_t ColumnUnique<ColumnType>::uniqueDeserializeAndInsertAggregationStateValueFromArena(ReadBuffer & in)
{
    const auto settings = IColumn::SerializationSettings::createForAggregationState();
    return uniqueDeserializeAndInsertFromArena(in, &settings);
}

template <typename ColumnType>
#if !defined(DEBUG_OR_SANITIZER_BUILD)
int ColumnUnique<ColumnType>::compareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const
#else
int ColumnUnique<ColumnType>::doCompareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const
#endif
{
    const auto & rhs_unique = assert_cast<const ColumnUnique<ColumnType> &>(rhs);
    chassert(is_nullable == rhs_unique.is_nullable);

    if (is_nullable)
    {
        /// See ColumnNullable::compareAt
        bool lval_is_null = n == getNullValueIndex();
        bool rval_is_null = m == getNullValueIndex();

        if (unlikely(lval_is_null || rval_is_null))
        {
            if (lval_is_null && rval_is_null)
                return 0;
            return lval_is_null ? nan_direction_hint : -nan_direction_hint;
        }
    }

    /// A nullable dictionary keeps NULL only at index 0, so the other indexes compare as the values of `column_holder`.
    return getRawColumnPtr()->compareAt(n, m, *rhs_unique.getRawColumnPtr(), nan_direction_hint);
}

template <typename IndexType>
static void checkIndexes(const ColumnVector<IndexType> & indexes, size_t max_dictionary_size)
{
    auto & data = indexes.getData();
    for (size_t i = 0; i < data.size(); ++i)
    {
        if (data[i] >= max_dictionary_size)
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Found index {} at position {} which is greater or equal "
                            "than dictionary size {}", toString(data[i]), toString(i), toString(max_dictionary_size));
        }
    }
}

template <typename ColumnType>
template <typename IndexType>
MutableColumnPtr ColumnUnique<ColumnType>::uniqueInsertRangeImpl(
    const IColumn & src,
    size_t start,
    size_t length,
    size_t num_added_rows,
    typename ColumnVector<IndexType>::MutablePtr && positions_column,
    ReverseIndex<UInt64, ColumnType> * secondary_index,
    size_t max_dictionary_size)
{
    auto & positions = positions_column->getData();

    auto update_position = [&](UInt64 & next_position) -> MutableColumnPtr
    {
        constexpr auto next_size = NumberTraits::nextSize(sizeof(IndexType));
        using SuperiorIndexType = typename NumberTraits::Construct<false, false, next_size>::Type;

        ++next_position;

        if (next_position > std::numeric_limits<IndexType>::max())
        {
            if (sizeof(SuperiorIndexType) == sizeof(IndexType))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't find superior index type for type {}",
                                demangle(typeid(IndexType).name()));

            auto expanded_column = ColumnVector<SuperiorIndexType>::create(length);
            auto & expanded_data = expanded_column->getData();
            for (size_t i = 0; i < num_added_rows; ++i)
                expanded_data[i] = positions[i];

            return uniqueInsertRangeImpl<SuperiorIndexType>(
                    src,
                    start,
                    length,
                    num_added_rows,
                    std::move(expanded_column),
                    secondary_index,
                    max_dictionary_size);
        }

        return nullptr;
    };

    const auto [src_column, null_map] = getValuesAndNullMap(src);

    auto column = getRawColumnPtr();

    UInt64 next_position = column->size();
    if (secondary_index)
        next_position += secondary_index->size();

    auto insert_key = [&](std::string_view ref, ReverseIndex<UInt64, ColumnType> & cur_index) -> MutableColumnPtr
    {
        auto inserted_pos = cur_index.insert(ref);
        positions[num_added_rows] = static_cast<IndexType>(inserted_pos);
        if (inserted_pos == next_position)
            return update_position(next_position);

        return nullptr;
    };

    for (; num_added_rows < length; ++num_added_rows)
    {
        auto row = start + num_added_rows;

        if (auto special_index = getSpecialValueIndex(*src_column, null_map, row))
            positions[num_added_rows] = static_cast<IndexType>(*special_index);
        else
        {
            auto ref = src_column->getDataAt(row);

            // NaN can contain different sign or mantissa bits, but we need to consider all NaNs equal.
            if constexpr (is_float_vector_v<ColumnType>)
            {
                auto value = unalignedLoad<typename ColumnType::ValueType>(ref.data());
                if (isNaN(value))
                {
                    auto nan = NaNOrZero<typename ColumnType::ValueType>();
                    auto nan_ref = std::string_view(reinterpret_cast<const char *>(&nan), sizeof(nan));
                    MutableColumnPtr res = nullptr;

                    if (secondary_index && next_position >= max_dictionary_size)
                    {
                        auto insertion_point = reverse_index.getInsertionPoint(nan_ref);
                        if (insertion_point == reverse_index.lastInsertionPoint())
                            res = insert_key(nan_ref, *secondary_index);
                        else
                            positions[num_added_rows] = static_cast<IndexType>(insertion_point);
                    }
                    else
                        res = insert_key(nan_ref, reverse_index);

                    if (res)
                        return res;
                    continue;
                }
            }

            MutableColumnPtr res = nullptr;

            if (secondary_index && next_position >= max_dictionary_size)
            {
                auto insertion_point = reverse_index.getInsertionPoint(ref);
                if (insertion_point == reverse_index.lastInsertionPoint())
                    res = insert_key(ref, *secondary_index);
                else
                    positions[num_added_rows] = static_cast<IndexType>(insertion_point);
            }
            else
                res = insert_key(ref, reverse_index);

            if (res)
                return res;
        }
    }

    return std::move(positions_column);
}

template <typename ColumnType>
MutableColumnPtr ColumnUnique<ColumnType>::uniqueInsertRangeFrom(const IColumn & src, size_t start, size_t length)
{
    auto call_for_type = [this, &src, start, length](auto x) -> MutableColumnPtr
    {
        size_t size = getRawColumnPtr()->size();

        using IndexType = decltype(x);
        if (size <= std::numeric_limits<IndexType>::max())
        {
            auto positions = ColumnVector<IndexType>::create(length);
            return this->uniqueInsertRangeImpl<IndexType>(src, start, length, 0, std::move(positions), nullptr, 0);
        }

        return nullptr;
    };

    MutableColumnPtr positions_column;
    if (!positions_column)
        positions_column = call_for_type(UInt8());
    if (!positions_column)
        positions_column = call_for_type(UInt16());
    if (!positions_column)
        positions_column = call_for_type(UInt32());
    if (!positions_column)
        positions_column = call_for_type(UInt64());
    if (!positions_column)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't find index type for ColumnUnique");

    updateNullMask();

    return positions_column;
}

template <typename ColumnType>
IColumnUnique::IndexesWithOverflow ColumnUnique<ColumnType>::uniqueInsertRangeWithOverflow(
    const IColumn & src,
    size_t start,
    size_t length,
    size_t max_dictionary_size)
{
    /// See `uniqueInsert` for why `column_holder` is read via the `const` overload.
    auto overflowed_keys = std::as_const(column_holder)->cloneEmpty();
    auto * overflowed_keys_ptr = typeid_cast<ColumnType *>(overflowed_keys.get());
    if (!overflowed_keys_ptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid keys type for ColumnUnique.");

    auto call_for_type = [this, &src, start, length, overflowed_keys_ptr, max_dictionary_size](auto x) -> MutableColumnPtr
    {
        size_t size = getRawColumnPtr()->size();

        using IndexType = decltype(x);
        if (size <= std::numeric_limits<IndexType>::max())
        {
            auto positions = ColumnVector<IndexType>::create(length);
            ReverseIndex<UInt64, ColumnType> secondary_index(0, max_dictionary_size);
            secondary_index.setColumn(overflowed_keys_ptr);
            return this->uniqueInsertRangeImpl<IndexType>(src, start, length, 0, std::move(positions),
                                                          &secondary_index, max_dictionary_size);
        }

        return nullptr;
    };

    MutableColumnPtr positions_column;
    if (!positions_column)
        positions_column = call_for_type(UInt8());
    if (!positions_column)
        positions_column = call_for_type(UInt16());
    if (!positions_column)
        positions_column = call_for_type(UInt32());
    if (!positions_column)
        positions_column = call_for_type(UInt64());
    if (!positions_column)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't find index type for ColumnUnique");

    updateNullMask();

    IColumnUnique::IndexesWithOverflow indexes_with_overflow;
    indexes_with_overflow.indexes = std::move(positions_column);
    indexes_with_overflow.overflowed_keys = std::move(overflowed_keys);
    return indexes_with_overflow;
}

extern template class ColumnUnique<ColumnInt8>;
extern template class ColumnUnique<ColumnUInt8>;
extern template class ColumnUnique<ColumnInt16>;
extern template class ColumnUnique<ColumnUInt16>;
extern template class ColumnUnique<ColumnInt32>;
extern template class ColumnUnique<ColumnUInt32>;
extern template class ColumnUnique<ColumnInt64>;
extern template class ColumnUnique<ColumnUInt64>;
extern template class ColumnUnique<ColumnInt128>;
extern template class ColumnUnique<ColumnUInt128>;
extern template class ColumnUnique<ColumnInt256>;
extern template class ColumnUnique<ColumnUInt256>;
extern template class ColumnUnique<ColumnInt512>;
extern template class ColumnUnique<ColumnUInt512>;
extern template class ColumnUnique<ColumnBFloat16>;
extern template class ColumnUnique<ColumnFloat32>;
extern template class ColumnUnique<ColumnFloat64>;
extern template class ColumnUnique<ColumnString>;
extern template class ColumnUnique<ColumnFixedString>;
extern template class ColumnUnique<ColumnDateTime64>;
extern template class ColumnUnique<ColumnTime64>;
extern template class ColumnUnique<ColumnIPv4>;
extern template class ColumnUnique<ColumnIPv6>;
extern template class ColumnUnique<ColumnUUID>;
extern template class ColumnUnique<ColumnDecimal<Decimal32>>;
extern template class ColumnUnique<ColumnDecimal<Decimal64>>;
extern template class ColumnUnique<ColumnDecimal<Decimal128>>;
extern template class ColumnUnique<ColumnDecimal<Decimal256>>;
extern template class ColumnUnique<ColumnDecimal<Decimal512>>;

}
