#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/hasNullable.h>

namespace DB
{

bool hasNullable(const DataTypePtr & type)
{
    if (isNullableOrLowCardinalityNullable(type))
        return true;

    if (const DataTypeArray * type_array = typeid_cast<const DataTypeArray *>(type.get()))
        return hasNullable(type_array->getNestedType());
    if (const DataTypeFixedArray * type_fixed_array = typeid_cast<const DataTypeFixedArray *>(type.get()))
        return hasNullable(type_fixed_array->getNestedType());
    if (const DataTypeTuple * type_tuple = typeid_cast<const DataTypeTuple *>(type.get()))
    {
        for (const auto & subtype : type_tuple->getElements())
        {
            if (hasNullable(subtype))
                return true;
        }
        return false;
    }
    if (const DataTypeMap * type_map = typeid_cast<const DataTypeMap *>(type.get()))
    {
        // Key type cannot be nullable. We only check value type.
        return hasNullable(type_map->getValueType());
    }
    return false;
}

bool hasTypeThatCanContainNulls(const DataTypePtr & type)
{
    if (canContainNull(*type))
        return true;

    if (const DataTypeArray * type_array = typeid_cast<const DataTypeArray *>(type.get()))
        return hasTypeThatCanContainNulls(type_array->getNestedType());
    if (const DataTypeFixedArray * type_fixed_array = typeid_cast<const DataTypeFixedArray *>(type.get()))
        return hasTypeThatCanContainNulls(type_fixed_array->getNestedType());
    if (const DataTypeTuple * type_tuple = typeid_cast<const DataTypeTuple *>(type.get()))
    {
        for (const auto & subtype : type_tuple->getElements())
        {
            if (hasTypeThatCanContainNulls(subtype))
                return true;
        }
        return false;
    }
    if (const DataTypeMap * type_map = typeid_cast<const DataTypeMap *>(type.get()))
        return hasTypeThatCanContainNulls(type_map->getKeyType()) || hasTypeThatCanContainNulls(type_map->getValueType());
    return false;
}

bool hasTypeThatCanContainFloat(const DataTypePtr & type)
{
    return anyInTypeTree(*type, [](const IDataType & node) { return isFloat(node); });
}

bool hasRuntimeTypedType(const DataTypePtr & type)
{
    return anyInTypeTree(*type, [](const IDataType & node) { return isObject(node) || isVariant(node) || isDynamic(node); });
}

bool hasMeaningfulFieldExtremes(const IDataType & type)
{
    return !anyInTypeTree(type, [](const IDataType & subtype) { return isDynamic(subtype) || isVariant(subtype); });
}

}
