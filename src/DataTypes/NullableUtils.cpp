#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnsCommon.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/NullableUtils.h>
#include <DataTypes/Serializations/SerializationNullable.h>
#include <DataTypes/Serializations/SerializationNullableWithParentNullMap.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Common/assert_cast.h>

#include <optional>


namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

namespace Setting
{
extern const SettingsBool allow_nullable_tuple_in_extracted_subcolumns;
}

static bool isNullableTupleInExtractedSubcolumnsEnabledByGlobalSetting()
{
    auto context = Context::getGlobalContextInstance();
    return context && context->getSettingsRef()[Setting::allow_nullable_tuple_in_extracted_subcolumns];
}

static bool canExtractedSubcolumnsBeInsideNullable(const ColumnPtr & column)
{
    if (checkAndGetColumn<ColumnTuple>(column.get()))
        return isNullableTupleInExtractedSubcolumnsEnabledByGlobalSetting();

    return column->canBeInsideNullable();
}

bool canExtractedSubcolumnsBeInsideNullable(const DataTypePtr & type)
{
    if (isTuple(type))
        return isNullableTupleInExtractedSubcolumnsEnabledByGlobalSetting();

    return type->canBeInsideNullable();
}

bool canExtractedSubcolumnsBeInsideNullableOrLowCardinalityNullable(const DataTypePtr & type)
{
    return canExtractedSubcolumnsBeInsideNullable(removeLowCardinality(type));
}

DataTypePtr makeExtractedSubcolumnsNullableOrLowCardinalityNullableSafe(const DataTypePtr & type)
{
    if (!canExtractedSubcolumnsBeInsideNullableOrLowCardinalityNullable(type))
        return type;

    /// `Nullable` cannot wrap a `SimpleAggregateFunction`, so the subcolumn of one has its storage type.
    return makeNullableOrLowCardinalityNullableSafe(removeSimpleAggregateFunction(type));
}

ColumnPtr mergeNullMaps(ColumnPtr lhs, const ColumnPtr & rhs)
{
    if (!lhs)
        return rhs;
    if (!rhs)
        return lhs;

    if (lhs->size() != rhs->size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot merge null maps with different sizes: {} and {}", lhs->size(), rhs->size());

    MutableColumnPtr result = IColumn::mutate(std::move(lhs));
    auto & result_null_map = assert_cast<ColumnUInt8 &>(*result).getData();
    const auto & rhs_null_map = assert_cast<const ColumnUInt8 &>(*rhs).getData();

    for (size_t i = 0, size = result_null_map.size(); i < size; ++i)
        result_null_map[i] |= rhs_null_map[i];

    return result;
}

template <typename IndexType>
static void fillNullMapFromIndexes(PaddedSpan<const IndexType> indexes, size_t null_index, PaddedPODArray<UInt8> & null_map)
{
    const IndexType null_position = static_cast<IndexType>(null_index);
    const IndexType * __restrict src = indexes.data();
    UInt8 * __restrict dst = null_map.data();
    const size_t size = indexes.size();
    for (size_t i = 0; i < size; ++i)
        dst[i] = src[i] == null_position;
}

ColumnPtr getOuterNullMap(const IColumn & column)
{
    if (const auto * column_nullable = checkAndGetColumn<ColumnNullable>(&column))
        return column_nullable->tryGetNullMapColumnPtr();
    if (const auto * column_dynamic = checkAndGetColumn<ColumnDynamic>(&column))
        return column_dynamic->getVariantColumn().createNullMap();
    if (const auto * column_variant = checkAndGetColumn<ColumnVariant>(&column))
        return column_variant->createNullMap();
    if (const auto * column_low_cardinality = checkAndGetColumn<ColumnLowCardinality>(&column);
        column_low_cardinality && column_low_cardinality->nestedIsNullable())
    {
        const size_t null_index = column_low_cardinality->getDictionary().getNullValueIndex();
        const IColumn & indexes = column_low_cardinality->getIndexes();
        auto null_map = ColumnUInt8::create(indexes.size());
        auto & null_map_data = null_map->getData();
        switch (column_low_cardinality->getSizeOfIndexType())
        {
            case sizeof(UInt8):
                fillNullMapFromIndexes(assert_cast<const ColumnUInt8 &>(indexes).getData(), null_index, null_map_data);
                break;
            case sizeof(UInt16):
                fillNullMapFromIndexes(assert_cast<const ColumnUInt16 &>(indexes).getData(), null_index, null_map_data);
                break;
            case sizeof(UInt32):
                fillNullMapFromIndexes(assert_cast<const ColumnUInt32 &>(indexes).getData(), null_index, null_map_data);
                break;
            case sizeof(UInt64):
                fillNullMapFromIndexes(assert_cast<const ColumnUInt64 &>(indexes).getData(), null_index, null_map_data);
                break;
            default:
                throwUnexpectedLowCardinalityIndexType(column_low_cardinality->getSizeOfIndexType());
        }
        return null_map;
    }
    return nullptr;
}

ColumnPtr extractNestedColumnsAndNullMap(ColumnRawPtrs & key_columns, std::optional<NullMapView> & null_map)
{
    ColumnPtr null_map_holder;
    for (auto & column : key_columns)
    {
        if (const auto * column_nullable = checkAndGetColumn<ColumnNullable>(column))
        {
            /// A column without a null map has no NULLs and contributes nothing.
            null_map_holder = mergeNullMaps(std::move(null_map_holder), column_nullable->tryGetNullMapColumnPtr());

            /** Only the top-level null map says whether the key of a row is NULL. Folding in the null
              * maps of the elements of a `Nullable(Tuple(Nullable(T), ...))` would make a row whose tuple
              * merely *contains* a NULL a NULL key: the hash-family joins would drop it, while the merge
              * algorithms - which compare the nested tuples - keep it, so the result of a join would depend
              * on `join_algorithm`, and `IN` would never match such a row. The NULLs of the elements are
              * part of the key and are compared as any other value, exactly as they are for a
              * `Tuple(Nullable(T), ...)` that is not wrapped in `Nullable`.
              */
            column = &column_nullable->getNestedColumn();
        }
    }

    null_map.reset();
    if (null_map_holder)
        null_map = assert_cast<const ColumnUInt8 &>(*null_map_holder).getData();
    return null_map_holder;
}


void applyParentNullMapToExtractedSubcolumn(
    IColumn & column, NullMapView parent_null_map, size_t column_offset, size_t parent_null_map_offset)
{
    chassert(column_offset <= column.size());
    const size_t length = column.size() - column_offset;
    chassert(parent_null_map_offset + length <= parent_null_map.size());

    /// A non-nullable `LowCardinality(T)` read from disk has no NULL placeholder in its dictionary, so
    /// promote it to `LowCardinality(Nullable(T))` in place. The extracted subcolumn's type is
    /// `LowCardinality(Nullable(T))` (see `create(DataTypePtr)`), so this keeps the (type, column) pair
    /// consistent even for ranges that contain no parent NULLs (handled before the early-out below).
    if (auto * low_cardinality_to_promote = typeid_cast<ColumnLowCardinality *>(&column);
        low_cardinality_to_promote && !low_cardinality_to_promote->nestedIsNullable())
        low_cardinality_to_promote->convertDictionaryToNullableInplace();

    /// When no row of the range is NULL in the parent, the subcolumn already holds the correct values and
    /// nothing needs to be marked NULL.
    if (memoryIsZero(parent_null_map.data(), parent_null_map_offset, parent_null_map_offset + length))
        return;

    /// Build a keep-mask that covers only the applied range: zero for the rows that are NULL in the parent
    /// and one elsewhere.
    IColumn::Filter keep_mask(length);
    for (size_t i = 0; i < length; ++i)
        keep_mask[i] = !parent_null_map[parent_null_map_offset + i];

    if (auto * nullable = typeid_cast<ColumnNullable *>(&column))
    {
        nullable->applyNegatedNullMap(keep_mask, column_offset);
        return;
    }

    if (auto * variant = typeid_cast<ColumnVariant *>(&column))
    {
        variant->applyNegatedNullMap(keep_mask, column_offset);
        return;
    }

    if (auto * dynamic = typeid_cast<ColumnDynamic *>(&column))
    {
        dynamic->applyNegatedNullMap(keep_mask, column_offset);
        return;
    }

    if (auto * low_cardinality = typeid_cast<ColumnLowCardinality *>(&column))
    {
        low_cardinality->applyNegatedNullMap(keep_mask, column_offset);
        return;
    }

    throw Exception(
        ErrorCodes::LOGICAL_ERROR, "Cannot apply the parent null map to subcolumn {} that cannot represent NULL values", column.getName());
}


DataTypePtr NullableSubcolumnCreator::create(const DataTypePtr & prev) const
{
    /// Wrap into `Nullable(...)` when possible, or `LowCardinality(Nullable(T))` for a non-nullable
    /// `LowCardinality(T)` element (which cannot be wrapped in plain `Nullable`) so it can still
    /// represent the outer column's NULLs. Returns `prev` unchanged for types that can do neither.
    return makeExtractedSubcolumnsNullableOrLowCardinalityNullableSafe(prev);
}

SerializationPtr NullableSubcolumnCreator::create(const SerializationPtr & prev_serialization, const DataTypePtr & prev_type) const
{
    if (prev_type && !canExtractedSubcolumnsBeInsideNullable(prev_type))
    {
        /// The extracted subcolumn cannot be wrapped into Nullable, but some types can represent NULL
        /// themselves: Nullable (possibly inside LowCardinality), Dynamic and Variant. For them return a
        /// serialization that also reads the outer null map and marks the corresponding rows as NULL in
        /// the subcolumn's own null representation.
        ///
        /// A non-nullable `LowCardinality(T)` cannot represent NULL as-is, but its extracted subcolumn's
        /// type is promoted to `LowCardinality(Nullable(T))` (see `create(DataTypePtr)`). Wrap the original
        /// (non-nullable) serialization so the on-disk stream layout is unchanged; the wrapper reads the
        /// `LowCardinality(T)` column and `applyParentNullMapToExtractedSubcolumn` promotes it to
        /// `LowCardinality(Nullable(T))` before folding in the outer null map, keeping the read
        /// (type, column) pair consistent with the in-memory one. `prev_type` is passed to the wrapper in
        /// that case, because the promoted result column is not the on-disk representation to deserialize
        /// into.
        if (canContainNull(*prev_type))
            return SerializationNullableWithParentNullMap::create(prev_serialization, nullptr, compact_null_map);
        if (prev_type->lowCardinality())
            return SerializationNullableWithParentNullMap::create(prev_serialization, prev_type, compact_null_map);
        return prev_serialization;
    }

    return SerializationNullable::create(prev_serialization, /*use_default_null_map_=*/ false, compact_null_map);
}

ColumnPtr NullableSubcolumnCreator::create(const ColumnPtr & prev, const DataTypePtr &) const
{
    if (canExtractedSubcolumnsBeInsideNullable(prev))
        return ColumnNullable::create(prev, null_map);

    /// No null map means that the outer column has no NULLs.
    /// The extracted subcolumn cannot be wrapped into Nullable, but if it can already represent NULL
    /// itself, mark rows that are NULL in the outer column as NULL in it.
    if (canContainNull(*prev))
    {
        if (!null_map)
            return prev;

        auto mutable_column = IColumn::mutate(prev);
        applyParentNullMapToExtractedSubcolumn(*mutable_column, assert_cast<const ColumnUInt8 &>(*null_map).getData(), 0, 0);
        return mutable_column;
    }

    /// A non-nullable `LowCardinality(T)` cannot represent NULL as-is, but it can once promoted to
    /// `LowCardinality(Nullable(T))` -- which is what the type `create(DataTypePtr)` returns. Promote the
    /// column the same way with `cloneNullable()` before folding in the outer null map, so the extracted
    /// (type, column) pair stays consistent. The column is promoted even if there are no NULLs.
    if (const auto * prev_lc = checkAndGetColumn<ColumnLowCardinality>(prev.get()))
    {
        auto mutable_column = prev_lc->cloneNullable();
        if (null_map)
            applyParentNullMapToExtractedSubcolumn(*mutable_column, assert_cast<const ColumnUInt8 &>(*null_map).getData(), 0, 0);
        return mutable_column;
    }

    return prev;
}

}
