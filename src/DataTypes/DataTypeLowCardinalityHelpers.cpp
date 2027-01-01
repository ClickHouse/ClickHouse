#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedArray.h>
#include <Columns/ColumnFunction.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnTuple.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedArray.h>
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

    if (const auto * fixed_array_type = typeid_cast<const DataTypeFixedArray *>(type.get()))
    {
        const auto & nested = fixed_array_type->getNestedType();
        auto nested_no_lc = recursiveRemoveLowCardinality(nested);
        if (nested_no_lc.get() == nested.get())
            return type;
        return make_intrusive<DataTypeFixedArray>(
            fixed_array_type->getArraySize(), std::move(nested_no_lc), fixed_array_type->getDimensionName(), fixed_array_type->getStride());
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

ColumnPtr recursiveRemoveLowCardinality(const ColumnPtr & column)
{
    checkStackSize();

    ColumnPtr res = column;

    /// To support entering Nullable(Tuple)
    if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(column.get()))
    {
        const auto & nested = column_nullable->getNestedColumnPtr();
        auto nested_no_lc = recursiveRemoveLowCardinality(nested);
        if (nested.get() != nested_no_lc.get())
            res = ColumnNullable::create(nested_no_lc, column_nullable->tryGetNullMapColumnPtr());
    }
    else if (const auto * column_array = typeid_cast<const ColumnArray *>(column.get()))
    {
        const auto & data = column_array->getDataPtr();
        auto data_no_lc = recursiveRemoveLowCardinality(data);
        if (data.get() != data_no_lc.get())
            res = ColumnArray::create(data_no_lc, column_array->getOffsetsPtr());
    }
    else if (const auto * column_fixed_array = typeid_cast<const ColumnFixedArray *>(column.get()))
    {
        const auto & data = column_fixed_array->getDataPtr();
        auto data_no_lc = recursiveRemoveLowCardinality(data);
        if (data.get() != data_no_lc.get())
            res = ColumnFixedArray::create(data_no_lc, column_fixed_array->getArraySize());
    }
    else if (const auto * column_const = typeid_cast<const ColumnConst *>(column.get()))
    {
        const auto & nested = column_const->getDataColumnPtr();
        auto nested_no_lc = recursiveRemoveLowCardinality(nested);
        if (nested.get() != nested_no_lc.get())
            res = ColumnConst::create(nested_no_lc, column_const->size());
    }
    else if (const auto * column_tuple = typeid_cast<const ColumnTuple *>(column.get()))
    {
        auto columns = column_tuple->getColumns();
        if (columns.empty())
            return column;

        for (auto & element : columns)
            element = recursiveRemoveLowCardinality(element);
        res = ColumnTuple::create(columns);
    }
    else if (const auto * column_map = typeid_cast<const ColumnMap *>(column.get()))
    {
        const auto & nested = column_map->getNestedColumnPtr();
        auto nested_no_lc = recursiveRemoveLowCardinality(nested);
        if (nested.get() != nested_no_lc.get())
            res = ColumnMap::create(nested_no_lc);
    }
    /// Special case when column is a lazy argument of short circuit function.
    /// We should call recursiveRemoveLowCardinality on the result column
    /// when function will be executed.
    else if (const auto * column_function = typeid_cast<const ColumnFunction *>(column.get()))
    {
        if (column_function->isShortCircuitArgument())
            res = column_function->recursivelyConvertResultToFullColumnIfLowCardinality();
    }
    else if (const auto * column_low_cardinality = typeid_cast<const ColumnLowCardinality *>(column.get()))
    {
        res = column_low_cardinality->convertToFullColumn();
    }
    else if (const auto * column_replicated = typeid_cast<const ColumnReplicated *>(column.get()))
    {
        const auto & nested = column_replicated->getNestedColumn();
        auto nested_no_lc = recursiveRemoveLowCardinality(nested);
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

    if (const auto * from_fixed_array_type = typeid_cast<const DataTypeFixedArray *>(from_type.get()))
    {
        if (const auto * to_fixed_array_type = typeid_cast<const DataTypeFixedArray *>(to_type.get());
            to_fixed_array_type && to_fixed_array_type->getArraySize() == from_fixed_array_type->getArraySize())
        {
            const auto * column_fixed_array = typeid_cast<const ColumnFixedArray *>(column.get());
            if (!column_fixed_array)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Unexpected column {} for type {}", column->getName(), from_type->getName());

            return ColumnFixedArray::create(
                recursiveLowCardinalityTypeConversion(
                    column_fixed_array->getDataPtr(), from_fixed_array_type->getNestedType(), to_fixed_array_type->getNestedType()),
                column_fixed_array->getArraySize());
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
