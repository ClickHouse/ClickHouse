#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFunction.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnTuple.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>

#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>


namespace DB
{

namespace ErrorCodes
{
extern const int ILLEGAL_COLUMN;
extern const int TYPE_MISMATCH;
extern const int LOGICAL_ERROR;
}

DataTypePtr recursiveRemoveLowCardinality(const DataTypePtr & type)
{
    checkStackSize();

    if (!type)
        return type;

    /// In each branch below, return the original type when nothing changed,
    /// to preserve custom names (e.g. `LineString` vs `Ring` ->
    /// both are `Array(Tuple(Float64, Float64))`).

    /// To support entering Nullable(Tuple)
    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(type.get()))
    {
        const auto & nested = nullable_type->getNestedType();
        auto nested_no_lc = recursiveRemoveLowCardinality(nested);
        if (nested_no_lc.get() == nested.get())
            return type;
        return make_intrusive<DataTypeNullable>(std::move(nested_no_lc));
    }

    if (const auto * array_type = typeid_cast<const DataTypeArray *>(type.get()))
    {
        const auto & nested = array_type->getNestedType();
        auto nested_no_lc = recursiveRemoveLowCardinality(nested);
        if (nested_no_lc.get() == nested.get())
            return type;
        return make_intrusive<DataTypeArray>(std::move(nested_no_lc));
    }

    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type.get()))
    {
        const auto & old_elements = tuple_type->getElements();
        DataTypes elements = old_elements;
        bool changed = false;
        for (auto & element : elements)
        {
            auto element_no_lc = recursiveRemoveLowCardinality(element);
            if (element_no_lc.get() != element.get())
            {
                element = std::move(element_no_lc);
                changed = true;
            }
        }
        if (!changed)
            return type;

        if (tuple_type->hasExplicitNames())
            return make_intrusive<DataTypeTuple>(elements, tuple_type->getElementNames());
        return make_intrusive<DataTypeTuple>(elements);
    }

    if (const auto * map_type = typeid_cast<const DataTypeMap *>(type.get()))
    {
        const auto & key = map_type->getKeyType();
        const auto & value = map_type->getValueType();
        auto key_no_lc = recursiveRemoveLowCardinality(key);
        auto value_no_lc = recursiveRemoveLowCardinality(value);
        if (key_no_lc.get() == key.get() && value_no_lc.get() == value.get())
            return type;
        return make_intrusive<DataTypeMap>(std::move(key_no_lc), std::move(value_no_lc));
    }

    if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(type.get()))
        return low_cardinality_type->getDictionaryType();

    return type;
}

/// When remove_native is true, all LowCardinality columns are converted to full columns.
/// When false, only non-native LowCardinality columns (automatic LowCardinality serialization) are converted,
/// leaving genuine LowCardinality(T) columns intact.
static ColumnPtr recursiveRemoveLowCardinalityImpl(const ColumnPtr & column, bool remove_native)
{
    checkStackSize();

    ColumnPtr res = column;

    /// To support entering Nullable(Tuple)
    if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(column.get()))
    {
        const auto & nested = column_nullable->getNestedColumnPtr();
        auto nested_no_lc = recursiveRemoveLowCardinalityImpl(nested, remove_native);
        if (nested.get() != nested_no_lc.get())
            res = ColumnNullable::create(nested_no_lc, column_nullable->tryGetNullMapColumnPtr());
    }
    else if (const auto * column_array = typeid_cast<const ColumnArray *>(column.get()))
    {
        const auto & data = column_array->getDataPtr();
        auto data_no_lc = recursiveRemoveLowCardinalityImpl(data, remove_native);
        if (data.get() != data_no_lc.get())
            res = ColumnArray::create(data_no_lc, column_array->getOffsetsPtr());
    }
    else if (const auto * column_const = typeid_cast<const ColumnConst *>(column.get()))
    {
        const auto & nested = column_const->getDataColumnPtr();
        auto nested_no_lc = recursiveRemoveLowCardinalityImpl(nested, remove_native);
        if (nested.get() != nested_no_lc.get())
            res = ColumnConst::create(nested_no_lc, column_const->size());
    }
    else if (const auto * column_tuple = typeid_cast<const ColumnTuple *>(column.get()))
    {
        /// Do not copy the elements and do not create a new `ColumnTuple` until an element changes:
        /// this is called for every column of every chunk on some paths (for example, in `PullingOutputFormat`),
        /// and rebuilding every level of a deeply nested `Tuple` that has nothing to convert is expensive for small chunks.
        const auto & elements = column_tuple->getColumns();
        std::remove_cvref_t<decltype(elements)> converted_elements;
        for (size_t i = 0; i < elements.size(); ++i)
        {
            auto element_no_lc = recursiveRemoveLowCardinalityImpl(elements[i], remove_native);
            if (element_no_lc.get() == elements[i].get())
                continue;

            if (converted_elements.empty())
                converted_elements = elements;
            converted_elements[i] = std::move(element_no_lc);
        }

        if (!converted_elements.empty())
            res = ColumnTuple::create(converted_elements);
    }
    else if (const auto * column_map = typeid_cast<const ColumnMap *>(column.get()))
    {
        const auto & nested = column_map->getNestedColumnPtr();
        auto nested_no_lc = recursiveRemoveLowCardinalityImpl(nested, remove_native);
        if (nested.get() != nested_no_lc.get())
            res = ColumnMap::create(nested_no_lc);
    }
    /// Special case when column is a lazy argument of short circuit function.
    /// We should call recursiveRemoveLowCardinality on the result column
    /// when function will be executed.
    else if (const auto * column_function = typeid_cast<const ColumnFunction *>(column.get()))
    {
        /// Only for the `remove_native` variant: the conversion applies to the future result column
        /// indiscriminately, so it cannot be restricted to non-native LowCardinality. Leaving it out
        /// keeps `recursiveRemoveNonNativeLowCardinality` from materializing genuine LowCardinality(T)
        /// results of short circuit arguments.
        if (remove_native && column_function->isShortCircuitArgument())
            res = column_function->recursivelyConvertResultToFullColumnIfLowCardinality();
    }
    else if (const auto * column_low_cardinality = typeid_cast<const ColumnLowCardinality *>(column.get()))
    {
        if (remove_native || !column_low_cardinality->isNativeLowCardinality())
            res = column_low_cardinality->convertToFullColumn();
    }
    else if (const auto * column_sparse = typeid_cast<const ColumnSparse *>(column.get()))
    {
        /// The values of a sparse column follow the same rule as any other nested column.
        const auto & values = column_sparse->getValuesPtr();
        auto values_no_lc = recursiveRemoveLowCardinalityImpl(values, remove_native);
        if (values.get() != values_no_lc.get())
            res = ColumnSparse::create(values_no_lc, column_sparse->getOffsetsPtr(), column_sparse->size());
    }
    else if (const auto * column_replicated = typeid_cast<const ColumnReplicated *>(column.get()))
    {
        const auto & nested = column_replicated->getNestedColumn();
        /// The nested column must follow the same rule: materializing the non-native representation
        /// must not touch a genuine LowCardinality(T) column, or the result stops matching its data type.
        auto nested_no_lc = recursiveRemoveLowCardinalityImpl(nested, remove_native);
        if (nested.get() != nested_no_lc.get())
            res = ColumnReplicated::create(nested_no_lc, column_replicated->getIndexesColumn());
    }

    if (res != column)
    {
        /// recursiveRemoveLowCardinality() must not change the size of a passed column!
        if (res->size() != column->size())
        {
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "recursiveRemoveLowCardinality() somehow changed the size of column {}. Old size={}, new size={}. It's a bug",
                column->getName(),
                column->size(),
                res->size());
        }
    }

    return res;
}

ColumnPtr recursiveRemoveLowCardinality(const ColumnPtr & column)
{
    return recursiveRemoveLowCardinalityImpl(column, /*remove_native=*/true);
}

ColumnPtr recursiveRemoveNonNativeLowCardinality(const ColumnPtr & column)
{
    return recursiveRemoveLowCardinalityImpl(column, /*remove_native=*/false);
}

bool hasNonNativeLowCardinality(const IColumn & column)
{
    /// Follows the same traversal as recursiveRemoveLowCardinalityImpl.
    if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(&column))
        return hasNonNativeLowCardinality(column_nullable->getNestedColumn());
    if (const auto * column_array = typeid_cast<const ColumnArray *>(&column))
        return hasNonNativeLowCardinality(column_array->getData());
    if (const auto * column_const = typeid_cast<const ColumnConst *>(&column))
        return hasNonNativeLowCardinality(column_const->getDataColumn());
    if (const auto * column_tuple = typeid_cast<const ColumnTuple *>(&column))
    {
        for (const auto & element : column_tuple->getColumns())
            if (hasNonNativeLowCardinality(*element))
                return true;
        return false;
    }
    if (const auto * column_map = typeid_cast<const ColumnMap *>(&column))
        return hasNonNativeLowCardinality(column_map->getNestedColumn());
    if (const auto * column_low_cardinality = typeid_cast<const ColumnLowCardinality *>(&column))
        return !column_low_cardinality->isNativeLowCardinality();
    if (const auto * column_sparse = typeid_cast<const ColumnSparse *>(&column))
        return hasNonNativeLowCardinality(column_sparse->getValuesColumn());
    if (const auto * column_replicated = typeid_cast<const ColumnReplicated *>(&column))
        return hasNonNativeLowCardinality(*column_replicated->getNestedColumn());
    return false;
}

ColumnPtr recursiveLowCardinalityTypeConversion(const ColumnPtr & column, const DataTypePtr & from_type, const DataTypePtr & to_type)
{
    if (!column)
        return column;

    if (from_type->equals(*to_type))
        return column;

    /// We can allow insert enum column if it's numeric type is the same as the column's type in table.
    if (WhichDataType(to_type).isEnum() && from_type->getTypeId() == to_type->getTypeId())
        return column;

    /// To support entering Nullable(Tuple)
    if (const auto * from_nullable_type = typeid_cast<const DataTypeNullable *>(from_type.get()))
    {
        if (const auto * to_nullable_type = typeid_cast<const DataTypeNullable *>(to_type.get()))
        {
            const auto * column_nullable = typeid_cast<const ColumnNullable *>(column.get());
            if (!column_nullable)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Unexpected column {} for type {}", column->getName(), from_type->getName());

            const auto & nested_from = from_nullable_type->getNestedType();
            const auto & nested_to = to_nullable_type->getNestedType();

            auto nested_result = recursiveLowCardinalityTypeConversion(column_nullable->getNestedColumnPtr(), nested_from, nested_to);

            if (nested_result.get() == column_nullable->getNestedColumnPtr().get())
                return column;

            /// Keep the original null map, only change the nested data.
            return ColumnNullable::create(nested_result, column_nullable->tryGetNullMapColumnPtr());
        }
    }

    if (const auto * column_const = typeid_cast<const ColumnConst *>(column.get()))
    {
        const auto & nested = column_const->getDataColumnPtr();
        auto nested_no_lc = recursiveLowCardinalityTypeConversion(nested, from_type, to_type);
        if (nested.get() == nested_no_lc.get())
            return column;

        return ColumnConst::create(nested_no_lc, column_const->size());
    }

    if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(from_type.get()))
    {
        if (to_type->equals(*low_cardinality_type->getDictionaryType()))
            return column->convertToFullColumnIfLowCardinality();
    }

    if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(to_type.get()))
    {
        if (from_type->equals(*low_cardinality_type->getDictionaryType()))
        {
            auto col = low_cardinality_type->createColumn();
            assert_cast<ColumnLowCardinality &>(*col).insertRangeFromFullColumn(*column, 0, column->size());
            return col;
        }
    }

    if (const auto * from_array_type = typeid_cast<const DataTypeArray *>(from_type.get()))
    {
        if (const auto * to_array_type = typeid_cast<const DataTypeArray *>(to_type.get()))
        {
            const auto * column_array = typeid_cast<const ColumnArray *>(column.get());
            if (!column_array)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Unexpected column {} for type {}", column->getName(), from_type->getName());

            const auto & nested_from = from_array_type->getNestedType();
            const auto & nested_to = to_array_type->getNestedType();

            return ColumnArray::create(
                recursiveLowCardinalityTypeConversion(column_array->getDataPtr(), nested_from, nested_to), column_array->getOffsetsPtr());
        }
    }

    if (const auto * from_tuple_type = typeid_cast<const DataTypeTuple *>(from_type.get()))
    {
        if (const auto * to_tuple_type = typeid_cast<const DataTypeTuple *>(to_type.get());
            to_tuple_type && to_tuple_type->getElements().size() == from_tuple_type->getElements().size())
        {
            const auto * column_tuple = typeid_cast<const ColumnTuple *>(column.get());
            if (!column_tuple)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Unexpected column {} for type {}", column->getName(), from_type->getName());

            auto columns = column_tuple->getColumns();
            const auto & from_elements = from_tuple_type->getElements();
            const auto & to_elements = to_tuple_type->getElements();

            bool has_converted = false;

            for (size_t i = 0; i < columns.size(); ++i)
            {
                auto & element = columns[i];
                auto element_no_lc = recursiveLowCardinalityTypeConversion(element, from_elements.at(i), to_elements.at(i));
                /// Only compare pointer identity here: go through the const `get` so a shared
                /// tuple element is not treated as mutable (`assumeMutableRef`) just for a read.
                if (std::as_const(element).get() != element_no_lc.get())
                {
                    element = element_no_lc;
                    has_converted = true;
                }
            }

            if (!has_converted)
                return column;

            return ColumnTuple::create(columns);
        }
    }

    if (const auto * from_map_type = typeid_cast<const DataTypeMap *>(from_type.get()))
    {
        if (const auto * to_map_type = typeid_cast<const DataTypeMap *>(to_type.get()))
        {
            const auto * column_map = typeid_cast<const ColumnMap *>(column.get());
            if (!column_map)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Unexpected column {} for type {}", column->getName(), from_type->getName());

            /// A Map is stored as Array(Tuple(key, value)); delegate to that nested
            /// representation so the Array/Tuple/LowCardinality branches above rebuild
            /// the key and value types (recursing through nested Maps as well).
            const auto & nested_from = from_map_type->getNestedType();
            const auto & nested_to = to_map_type->getNestedType();

            auto nested_result = recursiveLowCardinalityTypeConversion(column_map->getNestedColumnPtr(), nested_from, nested_to);

            if (nested_result.get() == column_map->getNestedColumnPtr().get())
                return column;

            return ColumnMap::create(nested_result);
        }
    }

    throw Exception(ErrorCodes::TYPE_MISMATCH, "Cannot convert: {} to {}", from_type->getName(), to_type->getName());
}

}
