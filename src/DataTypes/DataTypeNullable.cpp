#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/NullableUtils.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/Serializations/SerializationInfoSettings.h>
#include <DataTypes/Serializations/SerializationNullable.h>
#include <DataTypes/Serializations/SerializationNamed.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/TypeTree.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Core/Field.h>
#include <Parsers/IAST.h>
#include <Common/typeid_cast.h>
#include <Common/assert_cast.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}


DataTypeNullable::DataTypeNullable(const DataTypePtr & nested_data_type_)
    : nested_data_type{nested_data_type_}
{
    if (!nested_data_type->canBeInsideNullable())
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Nested type {} cannot be inside Nullable type", nested_data_type->getName());
}

DataTypeNullable::DataTypeNullable(const DataTypePtr & nested_data_type_, AllowArrayTag)
    : nested_data_type{nested_data_type_}
{
    if (!nested_data_type->canBeInsideNullable() && !isArray(nested_data_type))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Nested type {} cannot be inside Nullable type", nested_data_type->getName());
}


bool DataTypeNullable::onlyNull() const
{
    return typeid_cast<const DataTypeNothing *>(nested_data_type.get());
}


/// The columns of this type go through `ColumnNullable::createAllowingArray`: if the nested type is an `Array`,
/// this type was built through `makeNullableAllowingArray`, so its column may hold a `ColumnArray`.

MutableColumnPtr DataTypeNullable::createColumn() const
{
    /// The null map is created when the first NULL is inserted.
    return ColumnNullable::createAllowingArray(nested_data_type->createColumn());
}

MutableColumnPtr DataTypeNullable::createUninitializedColumnWithSize(size_t size) const
{
    return ColumnNullable::createAllowingArray(nested_data_type->createUninitializedColumnWithSize(size), ColumnUInt8::create(size));
}

Field DataTypeNullable::getDefault() const
{
    return Null();
}

size_t DataTypeNullable::getSizeOfValueInMemory() const
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Value of type {} in memory is not of fixed size.", getName());
}


bool DataTypeNullable::equals(const IDataType & rhs) const
{
    return rhs.isNullable() && nested_data_type->equals(*static_cast<const DataTypeNullable &>(rhs).nested_data_type);
}

void DataTypeNullable::updateHashImpl(SipHash & hash) const
{
    nested_data_type->updateHash(hash);
}

MutableColumnConstPtr DataTypeNullable::createColumnConst(size_t size, const Field & field) const
{
    if (onlyNull())
    {
        auto column = createColumn();
        column->reserve(1);
        column->insert(field);
        return ColumnConst::create(std::move(column), size);
    }

    auto column = nested_data_type->createColumn();
    column->reserve(1);
    bool is_null = field.isNull();

    if (is_null)
        nested_data_type->insertDefaultInto(*column);
    else
        column->insert(field);

    auto null_mask = ColumnUInt8::create(1, is_null ? static_cast<UInt8>(1) : static_cast<UInt8>(0));

    auto res = ColumnNullable::createAllowingArray(std::move(column), std::move(null_mask));
    return ColumnConst::create(std::move(res), size);
}

SerializationPtr DataTypeNullable::doGetSerialization(const SerializationInfoSettings & settings) const
{
    if (settings.propagate_types_serialization_versions_to_nested_types)
        return SerializationNullable::create(nested_data_type->getSerialization(settings));
    return SerializationNullable::create(nested_data_type->getDefaultSerialization());
}

DataTypePtr DataTypeNullable::doCloneWithChildren(const DataTypes & new_children) const
{
    /// A `Nullable(Array)` was built through `makeNullableAllowingArray`, so its clone is built the same way.
    if (isArray(nested_data_type))
        return DataTypePtr(new DataTypeNullable(new_children[0], AllowArrayTag{}));
    return make_intrusive<DataTypeNullable>(new_children[0]);
}


/// The data of the nested values, which a subcolumn of the nullable is resolved against.
static IDataType::SubstreamData getNullableElementsData(const IDataType::SubstreamData & data)
{
    const auto & nullable_serialization = removeNamedSerializationAndCast<SerializationNullable>(data.serialization);
    IDataType::SubstreamData nested_data(nullable_serialization.getNested());
    nested_data.type = assert_cast<const DataTypeNullable &>(*data.type).getNestedType();
    nested_data.column = data.column ? assert_cast<const ColumnNullable &>(*data.column).getNestedColumnPtr() : nullptr;
    return nested_data;
}

/// Completes a subcolumn of the nested values to a subcolumn of the nullable.
static std::unique_ptr<IDataType::SubcolumnInfo> wrapNullableElementsSubcolumn(
    const IDataType::SubstreamData & data, std::unique_ptr<IDataType::SubcolumnInfo> nested_subcolumn_info)
{
    if (!nested_subcolumn_info)
        return nullptr;

    /// As in `SerializationNullable::enumerateStreams`: below the experimental `Nullable(Array)`, an array subcolumn
    /// becomes a `Nullable(Array)` too, so that it keeps the NULLs of the outer column.
    const bool nested_is_array = isArray(assert_cast<const DataTypeNullable &>(*data.type).getNestedType());
    auto creator = NullableSubcolumnCreator(
        data.column ? assert_cast<const ColumnNullable &>(*data.column).tryGetNullMapColumnPtr() : nullptr, nested_is_array);
    auto res = std::make_unique<IDataType::SubcolumnInfo>();
    res->data.serialization = creator.create(nested_subcolumn_info->data.serialization, nested_subcolumn_info->data.type);
    res->data.type = creator.create(nested_subcolumn_info->data.type);
    if (data.column)
        res->data.column = creator.create(nested_subcolumn_info->data.column, nested_subcolumn_info->data.type);

    /// Reached through the nullable elements, exactly as the static enumeration would reach it.
    res->substreams_path.emplace_back(ISerialization::Substream::NullableElements);
    res->substreams_path.insert(
        res->substreams_path.end(), nested_subcolumn_info->substreams_path.begin(), nested_subcolumn_info->substreams_path.end());

    return res;
}

std::unique_ptr<IDataType::SubcolumnInfo> DataTypeNullable::getDynamicSubcolumnInfo(std::string_view subcolumn_name, const SubstreamData & data, size_t initial_array_level, bool throw_if_null) const
{
    auto nested_data = getNullableElementsData(data);
    return wrapNullableElementsSubcolumn(data, DB::IDataType::getSubcolumnInfo(subcolumn_name, nested_data, initial_array_level, throw_if_null));
}

std::unique_ptr<IDataType::SubcolumnInfo> DataTypeNullable::getKnownDynamicSubcolumnInfo(std::string_view subcolumn_name, const SubstreamData & data, size_t initial_array_level) const
{
    auto nested_data = getNullableElementsData(data);
    return wrapNullableElementsSubcolumn(data, nested_data.type->getKnownDynamicSubcolumnInfo(subcolumn_name, nested_data, initial_array_level));
}

static DataTypePtr create(const ASTPtr & arguments)
{
    if (!arguments || arguments->children.size() != 1)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Nullable data type family must have exactly one argument - nested type");

    DataTypePtr nested_type = DataTypeFactory::instance().get(arguments->children[0]);

    /// The factory accepts `Nullable(Array(T))`, because a type name reaches it from many places that must be able
    /// to read one back, such as table metadata and the native protocol. `allow_experimental_nullable_array_type` is
    /// enforced where a user's query introduces the type: `validateDataType` and the function checks.
    if (isArray(nested_type))
        return makeNullableAllowingArray(nested_type);

    return make_intrusive<DataTypeNullable>(nested_type);
}


void registerDataTypeNullable(DataTypeFactory & factory)
{
    factory.registerDataType("Nullable", create, DataTypeFactory::Case::Sensitive, Documentation{
            .description = R"DOCS_MD(
Allows to store special marker ([NULL](/reference/syntax)) that denotes "missing value" alongside normal values allowed by `T`. For example, a `Nullable(Int8)` type column can store `Int8` type values, and the rows that do not have a value will store `NULL`.

`T` can't be any of the following composite data types:
- [Array](/reference/data-types/array), unless the experimental setting `allow_experimental_nullable_array_type` is enabled. `Nullable(Array(T))` is an array that can itself be `NULL`, distinct from an empty array. Its support is limited for now: only tables with the `Memory` engine can have such a column, and most functions do not accept it yet.
- [Map](/reference/data-types/map)

However, composite data types **can contain** `Nullable` type values, e.g. `Array(Nullable(Int8))` or `Tuple(Nullable(String), Nullable(Int64))`.

A `Nullable` type field can't be included in table indexes.

`NULL` is the default value for any `Nullable` type, unless specified otherwise in the ClickHouse server configuration.

## Storage Features {#storage-features}

To store `Nullable` type values in a table column, ClickHouse uses a separate file with `NULL` masks in addition to normal file with values. Entries in masks file allow ClickHouse to distinguish between `NULL` and a default value of corresponding data type for each table row. Because of an additional file, `Nullable` column consumes additional storage space compared to a similar normal one.

<Note>
Using `Nullable` almost always negatively affects performance, keep this in mind when designing your databases.
</Note>

## Finding NULL {#finding-null}

It is possible to find `NULL` values in a column by using `null` subcolumn without reading the whole column. It returns the stored `NULL` mask byte: `0` if the corresponding value is present, and a non-zero byte, canonically `1`, if it is `NULL`. Use `isNull` where a strict `0` or `1` is needed.

**Example**

```sql title="Query"
CREATE TABLE nullable (`n` Nullable(UInt32)) ENGINE = MergeTree ORDER BY tuple();

INSERT INTO nullable VALUES (1) (NULL) (2) (NULL);

SELECT n.null FROM nullable;
```

```text title="Response"
┌─n.null─┐
│      0 │
│      1 │
│      0 │
│      1 │
└────────┘
```

## Usage Example {#usage-example}

```sql
CREATE TABLE t_null(x Int8, y Nullable(Int8)) ENGINE TinyLog
```

```sql
INSERT INTO t_null VALUES (1, NULL), (2, 3)
```

```sql
SELECT x + y FROM t_null
```

```text
┌─plus(x, y)─┐
│       ᴺᵁᴸᴸ │
│          5 │
└────────────┘
```
)DOCS_MD",
            .syntax = "Nullable(T)",
            .examples = {},
            .related = {},
        });
}


DataTypePtr makeNullable(const DataTypePtr & type)
{
    if (type->isNullable())
        return type;
    return make_intrusive<DataTypeNullable>(type);
}

DataTypePtr makeNullableAllowingArray(const DataTypePtr & type)
{
    if (type->isNullable())
        return type;
    return DataTypePtr(new DataTypeNullable(type, DataTypeNullable::AllowArrayTag{}));
}

bool isNullableArray(const IDataType & type)
{
    const auto * nullable_type = typeid_cast<const DataTypeNullable *>(&type);
    return nullable_type && isArray(nullable_type->getNestedType());
}

bool hasNullableArray(const IDataType & type)
{
    return anyInTypeTree(type, [](const IDataType & node) { return isNullableArray(node); });
}

DataTypePtr makeNullableSafe(const DataTypePtr & type)
{
    if (type->canBeInsideNullable())
        return makeNullable(type);
    return type;
}

DataTypePtr removeNullable(const DataTypePtr & type)
{
    if (type->isNullable())
        return static_cast<const DataTypeNullable &>(*type).getNestedType();
    return type;
}

const IDataType & removeNullable(const IDataType & type)
{
    if (type.isNullable())
        return *static_cast<const DataTypeNullable &>(type).getNestedType();
    return type;
}

DataTypePtr makeNullableOrLowCardinalityNullable(const DataTypePtr & type)
{
    if (isNullableOrLowCardinalityNullable(type))
        return type;

    if (type->lowCardinality())
    {
        const auto & dictionary_type = assert_cast<const DataTypeLowCardinality &>(*type).getDictionaryType();
        return make_intrusive<DataTypeLowCardinality>(makeNullable(dictionary_type));
    }

    return make_intrusive<DataTypeNullable>(type);
}

DataTypePtr makeNullableOrLowCardinalityNullableSafe(const DataTypePtr & type)
{
    if (isNullableOrLowCardinalityNullable(type))
        return type;

    if (type->lowCardinality())
    {
        const auto & dictionary_type = assert_cast<const DataTypeLowCardinality &>(*type).getDictionaryType();
        return make_intrusive<DataTypeLowCardinality>(makeNullable(dictionary_type));
    }

    return makeNullableSafe(type);
}

DataTypePtr removeNullableOrLowCardinalityNullable(const DataTypePtr & type)
{
    if (type->isNullable())
        return static_cast<const DataTypeNullable &>(*type).getNestedType();

    if (type->isLowCardinalityNullable())
    {
        auto dict_type = removeNullable(static_cast<const DataTypeLowCardinality &>(*type).getDictionaryType());
        return make_intrusive<DataTypeLowCardinality>(dict_type);
    }

    return type;

}

bool canContainNull(const IDataType & type)
{
    return type.isNullable() || type.isLowCardinalityNullable() || isDynamic(type) || isVariant(type);
}

}
