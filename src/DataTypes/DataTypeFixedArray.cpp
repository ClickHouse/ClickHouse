#include <DataTypes/DataTypeFixedArray.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/Serializations/SerializationFixedArray.h>
#include <DataTypes/Serializations/SerializationNamed.h>
#include <DataTypes/Serializations/SerializationInfoSettings.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Common/SipHash.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/quoteString.h>
#include <Common/assert_cast.h>
#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int BAD_ARGUMENTS;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int UNEXPECTED_AST_STRUCTURE;
}

static size_t getNumberOfElements(const IDataType & type)
{
    if (const auto * fixed_array = typeid_cast<const DataTypeFixedArray *>(&type))
        return fixed_array->getArraySize() * getNumberOfElements(*fixed_array->getNestedType());
    return 1;
}

static size_t getRank(const IDataType & type)
{
    size_t rank = 0;
    for (const IDataType * element = &type; const auto * fixed_array = typeid_cast<const DataTypeFixedArray *>(element);
         element = fixed_array->getNestedType().get())
        ++rank;
    return rank;
}

static DataTypePtr removeStride(const DataTypePtr & type)
{
    const auto * fixed_array = typeid_cast<const DataTypeFixedArray *>(type.get());
    if (!fixed_array || !fixed_array->getStride())
        return type;
    return make_intrusive<DataTypeFixedArray>(fixed_array->getArraySize(), fixed_array->getNestedType(), fixed_array->getDimensionName());
}

DataTypeFixedArray::DataTypeFixedArray(size_t n_, const DataTypePtr & nested_, String dimension_name_, size_t stride_)
    : n(n_), nested(removeStride(nested_)), dimension_name(std::move(dimension_name_)), stride(stride_ == n_ ? 0 : stride_)
{
    if (n == 0)
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "The size of FixedArray cannot be zero");

    /// The nested type already satisfies the limit, so this is bounded by `MAX_RANK`.
    if (getRank(*nested) + 1 > MAX_RANK)
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND,
            "FixedArray has too many dimensions, the maximum is {}", MAX_RANK);

    size_t nested_elements = getNumberOfElements(*nested);
    if (n > MAX_ELEMENTS / nested_elements)
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND,
            "FixedArray is too large: it would contain {} * {} elements, the maximum is {}", n, nested_elements, MAX_ELEMENTS);

    if (!stride)
        return;
    if (stride > n || n % stride != 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The stride of FixedArray must be a divisor of its size {}, got {}", n, stride);
    if (n / stride > MAX_GROUPS)
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND,
            "The stride {} splits FixedArray of the size {} into {} parts, the maximum is {}", stride, n, n / stride, MAX_GROUPS);
    const IDataType * element = nested.get();
    while (const auto * fixed_array = typeid_cast<const DataTypeFixedArray *>(element))
        element = fixed_array->nested.get();
    if (!element->isValueRepresentedByNumber())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "FixedArray with a stride must have numbers as elements, got {}", element->getName());
}

std::pair<String, const IDataType *> DataTypeFixedArray::getDimensionsAndElement() const
{
    WriteBufferFromOwnString s;
    const IDataType * element = this;
    while (const auto * fixed_array = typeid_cast<const DataTypeFixedArray *>(element))
    {
        if (fixed_array != this)
            s << ", ";
        if (!fixed_array->dimension_name.empty())
            s << quote << fixed_array->dimension_name << " = ";
        s << fixed_array->n;
        element = fixed_array->nested.get();
    }
    return {s.str(), element};
}

VectorWithMemoryTracking<String> getDimensionNames(const DataTypePtr & type)
{
    VectorWithMemoryTracking<String> names;
    for (const IDataType * element = type.get(); const auto * fixed_array = typeid_cast<const DataTypeFixedArray *>(element);
         element = fixed_array->getNestedType().get())
        names.push_back(fixed_array->getDimensionName());
    return names;
}

/// The dimensions are listed together: `FixedArray(N, M, T)` instead of `FixedArray(N, FixedArray(M, T))`.
std::string DataTypeFixedArray::doGetName() const
{
    const auto [dimensions, element] = getDimensionsAndElement();
    WriteBufferFromOwnString s;
    s << "FixedArray(" << dimensions << ", " << element->getName();
    if (stride)
        s << ", " << stride;
    s << ")";
    return s.str();
}

std::string DataTypeFixedArray::doGetPrettyName(size_t indent) const
{
    const auto [dimensions, element] = getDimensionsAndElement();
    WriteBufferFromOwnString s;
    s << "FixedArray(" << dimensions << ", " << element->getPrettyName(indent);
    if (stride)
        s << ", " << stride;
    s << ")";
    return s.str();
}

MutableColumnPtr DataTypeFixedArray::createColumn() const
{
    return ColumnFixedArray::create(nested->createColumn(), n);
}

Field DataTypeFixedArray::getDefault() const
{
    return Array(n, nested->getDefault());
}

void DataTypeFixedArray::insertDefaultInto(IColumn & column) const
{
    if (nested->isDefaultInsertTrivial())
    {
        column.insertDefault();
        return;
    }

    auto & data = assert_cast<ColumnFixedArray &>(column).getData();
    const size_t old_size = data.size();
    try
    {
        for (size_t i = 0; i < n; ++i)
            nested->insertDefaultInto(data);
    }
    catch (...)
    {
        /// Keep the number of elements a multiple of `n`.
        data.popBack(data.size() - old_size);
        throw;
    }
}

bool DataTypeFixedArray::equals(const IDataType & rhs) const
{
    if (typeid(rhs) != typeid(*this))
        return false;
    const auto & rhs_fixed_array = static_cast<const DataTypeFixedArray &>(rhs);
    return n == rhs_fixed_array.n && dimension_name == rhs_fixed_array.dimension_name && stride == rhs_fixed_array.stride
        && nested->equals(*rhs_fixed_array.nested);
}

void DataTypeFixedArray::updateHashImpl(SipHash & hash) const
{
    hash.update(n);
    hash.update(dimension_name);
    hash.update(stride);
    nested->updateHash(hash);
}

SerializationPtr DataTypeFixedArray::doGetSerialization(const SerializationInfoSettings & settings) const
{
    if (settings.propagate_types_serialization_versions_to_nested_types)
        return SerializationFixedArray::create(nested->getSerialization(settings), nested, n, stride);
    return SerializationFixedArray::create(nested->getDefaultSerialization(), nested, n, stride);
}

DataTypePtr DataTypeFixedArray::doCloneWithChildren(const DataTypes & new_children) const
{
    return make_intrusive<DataTypeFixedArray>(n, new_children[0], dimension_name, stride);
}

/// The data of the elements of a `FixedArray`, to resolve their dynamic subcolumns.
static IDataType::SubstreamData getFixedArrayElementsData(const IDataType::SubstreamData & data)
{
    const auto & fixed_array_type = assert_cast<const DataTypeFixedArray &>(*data.type);
    const auto & fixed_array_serialization = assert_cast<const SerializationFixedArray &>(*removeNamedSerialization(data.serialization));
    IDataType::SubstreamData nested_data(fixed_array_serialization.getNestedSerialization());
    nested_data.type = fixed_array_type.getNestedType();
    nested_data.column = data.column ? assert_cast<const ColumnFixedArray &>(*data.column).getDataPtr() : nullptr;
    return nested_data;
}

/// Completes a subcolumn of the elements to a subcolumn of the `FixedArray`, like `wrapArrayElementsSubcolumn` for `Array`.
static std::unique_ptr<IDataType::SubcolumnInfo> wrapFixedArrayElementsSubcolumn(
    const IDataType::SubstreamData & data, std::unique_ptr<IDataType::SubcolumnInfo> nested_subcolumn_info)
{
    if (!nested_subcolumn_info)
        return nullptr;

    auto creator = SerializationFixedArray::SubcolumnCreator(assert_cast<const DataTypeFixedArray &>(*data.type).getArraySize());
    auto res = std::make_unique<IDataType::SubcolumnInfo>();
    res->data.serialization = creator.create(nested_subcolumn_info->data.serialization, nested_subcolumn_info->data.type);
    res->data.type = creator.create(nested_subcolumn_info->data.type);
    if (data.column)
        res->data.column = creator.create(nested_subcolumn_info->data.column, nested_subcolumn_info->data.type);

    /// Reached through the elements, exactly as `SerializationFixedArray::enumerateStreams` reaches it.
    res->substreams_path.emplace_back(ISerialization::Substream::ArrayElements);
    res->substreams_path.insert(res->substreams_path.end(), nested_subcolumn_info->substreams_path.begin(), nested_subcolumn_info->substreams_path.end());

    return res;
}

std::unique_ptr<IDataType::SubcolumnInfo> DataTypeFixedArray::getDynamicSubcolumnInfo(
    std::string_view subcolumn_name, const SubstreamData & data, size_t initial_array_level, bool throw_if_null) const
{
    auto nested_data = getFixedArrayElementsData(data);
    return wrapFixedArrayElementsSubcolumn(data, getSubcolumnInfo(subcolumn_name, nested_data, initial_array_level + 1, throw_if_null));
}

std::unique_ptr<IDataType::SubcolumnInfo> DataTypeFixedArray::getKnownDynamicSubcolumnInfo(
    std::string_view subcolumn_name, const SubstreamData & data, size_t initial_array_level) const
{
    auto nested_data = getFixedArrayElementsData(data);
    return wrapFixedArrayElementsSubcolumn(data, nested_data.type->getKnownDynamicSubcolumnInfo(subcolumn_name, nested_data, initial_array_level + 1));
}

DataTypePtr recursiveRemoveFixedArray(const DataTypePtr & type)
{
    if (const auto * fixed_array = typeid_cast<const DataTypeFixedArray *>(type.get()))
        return make_intrusive<DataTypeArray>(recursiveRemoveFixedArray(fixed_array->getNestedType()));

    WhichDataType which(type);
    if (!which.isArray() && !which.isTuple() && !which.isMap() && !which.isNullable())
        return type;

    DataTypes children = type->getChildren();
    bool changed = false;
    for (auto & child : children)
    {
        auto converted = recursiveRemoveFixedArray(child);
        changed |= converted.get() != child.get();
        child = std::move(converted);
    }

    return changed ? type->cloneWithChildren(children) : type;
}


static DataTypePtr create(const ASTPtr & arguments)
{
    if (!arguments || arguments->children.size() < 2)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "FixedArray data type family must have at least two arguments: the size (or several sizes) and the type of elements");

    auto children = arguments->children;

    /// The type of the elements is the last argument, or the one before the stride.
    UInt64 stride = 0;
    if (const auto * literal = children.back()->as<ASTLiteral>(); literal && children.size() > 2 && literal->value.getType() == Field::Types::UInt64)
    {
        stride = literal->value.safeGet<UInt64>();
        if (stride == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The stride of FixedArray cannot be zero");
        children.pop_back();
    }

    /// Checked before the types are created, so that a long list of dimensions is rejected immediately.
    if (children.size() - 1 > DataTypeFixedArray::MAX_RANK)
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND,
            "FixedArray has too many dimensions: {}, the maximum is {}", children.size() - 1, DataTypeFixedArray::MAX_RANK);

    DataTypePtr result = DataTypeFactory::instance().get(children.back());
    if (const auto * fixed_array = typeid_cast<const DataTypeFixedArray *>(result.get()); fixed_array && fixed_array->getStride())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Only the first dimension of FixedArray can have a stride");

    const auto inner_names = getDimensionNames(result);
    UnorderedSetWithMemoryTracking<String> names(inner_names.begin(), inner_names.end());

    /// FixedArray(N, M, T) is FixedArray(N, FixedArray(M, T)), so the type is built from the innermost dimension.
    for (size_t i = children.size() - 1; i > 0; --i)
    {
        /// `'name' = size` or `size`.
        const auto * argument = children[i - 1]->as<ASTLiteral>();
        String name;
        if (const auto * function = children[i - 1]->as<ASTFunction>();
            function && function->name == "equals" && function->arguments && function->arguments->children.size() == 2)
        {
            const auto * name_literal = function->arguments->children[0]->as<ASTLiteral>();
            if (!name_literal || name_literal->value.getType() != Field::Types::String || name_literal->value.safeGet<String>().empty())
                throw Exception(ErrorCodes::UNEXPECTED_AST_STRUCTURE,
                    "The name of a dimension of FixedArray must be a non-empty string literal, got {}", children[i - 1]->formatForErrorMessage());
            name = name_literal->value.safeGet<String>();
            if (!names.insert(name).second)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "FixedArray has several dimensions with the name {}", quoteString(name));
            argument = function->arguments->children[1]->as<ASTLiteral>();
        }
        if (!argument || argument->value.getType() != Field::Types::UInt64)
            throw Exception(ErrorCodes::UNEXPECTED_AST_STRUCTURE,
                "The sizes of FixedArray must be positive integer literals, got {}", children[i - 1]->formatForErrorMessage());

        result = make_intrusive<DataTypeFixedArray>(argument->value.safeGet<UInt64>(), result, std::move(name), i == 1 ? stride : 0);
    }

    return result;
}


void registerDataTypeFixedArray(DataTypeFactory & factory)
{
    factory.registerDataType("FixedArray", create, DataTypeFactory::Case::Sensitive, Documentation{
        .description = R"DOCS_MD(
An array of exactly `N` items of type `T`. The size is a part of the type.

<Note>
`FixedArray` is an experimental feature. Creating columns of this type in tables (with `CREATE TABLE` or `ALTER TABLE`) requires
the setting [allow_experimental_fixed_array_type](/reference/settings/session-settings#allow_experimental_fixed_array_type) to be enabled.
Values of this type can be used in queries without it, and the tables that already have such columns can be attached regardless of the setting.
</Note>

A multidimensional array (a tensor) can be written by listing all its dimensions: `FixedArray(N, M, T)` is the same type as `FixedArray(N, FixedArray(M, T))`.
The name of the type is always written in the first form.

## Use cases {#use-cases}

`FixedArray` is designed for tensors: images, raster data, vector embeddings, and the weights of small models.
For example, a screenshot of 720 rows of 1280 pixels with three color channels is `FixedArray(720, 1280, 3, UInt8)`.
The last dimension changes fastest in memory, so the color components of a pixel are adjacent,
and the pixels of a row are adjacent as well.

## Storage {#storage}

The values are stored as the values of the elements, one after another, without any sizes:
a column of `FixedArray(720, 1280, 3, UInt8)` takes exactly `720 * 1280 * 3` bytes per row, both in memory and in a table before compression.
`Array(Array(Array(UInt8)))` with the same data needs additional 8 bytes for every one of the `720 * 1280` innermost arrays.

## Creating a FixedArray {#creating-a-fixed-array}

A value of `FixedArray` is written in the same way as a value of `Array`, but the number of elements must match the size of the type:

```sql
SELECT [1, 2, 3]::FixedArray(3, UInt8) AS x, toTypeName(x);
```

```text
┌─x───────┬─toTypeName(x)────────┐
│ [1,2,3] │ FixedArray(3, UInt8) │
└─────────┴──────────────────────┘
```

```sql
SELECT [[1, 2, 3], [4, 5, 6]]::FixedArray(2, 3, Float32) AS m, m[2, 3] AS a, m[2][3] AS b, m[2] AS c, toTypeName(c);
```

```text
┌─m─────────────────┬─a─┬─b─┬─c───────┬─toTypeName(c)──────────┐
│ [[1,2,3],[4,5,6]] │ 6 │ 6 │ [4,5,6] │ FixedArray(3, Float32) │
└───────────────────┴───┴───┴─────────┴────────────────────────┘
```

Converting an array of a different size to `FixedArray` throws an exception.

## Working with FixedArray {#working-with-fixed-array}

Every function that accepts an [Array](/reference/data-types/array) accepts a `FixedArray` as well: it processes the value as an `Array` with the same elements,
and returns the same result as for `Array`. A few functions keep the fixed size:

- the subscript operator `arr[i]` returns the element, which is a `FixedArray` for a multidimensional array, and `arr[i, j]` is the same as `arr[i][j]`;
- [arrayMap](/reference/functions/regular-functions/array-functions#arrayMap) returns a `FixedArray` of the same size, so `arr[][1]`, which is a shorthand for `arrayMap(x -> x[1], arr)`, returns a `FixedArray` as well;
- [einsum](/reference/functions/regular-functions/array-functions#einsum) returns a `FixedArray` when the sizes of all dimensions of the result are known from the types of its arguments.

## Names of dimensions {#names-of-dimensions}

The dimensions can have names, which are a part of the type. In a subscript, a name selects the dimension, so the others can be omitted:

```sql
WITH [[[1, 2], [3, 4], [5, 6]]]::FixedArray('y' = 1, 'x' = 3, 'color' = 2, UInt8) AS image
SELECT image['y' = 1, 'x' = 3] AS pixel, image['color' = 1] AS red, toTypeName(red);
```

```text
┌─pixel─┬─red───────┬─toTypeName(red)────────────────────┐
│ [5,6] │ [[1,3,5]] │ FixedArray('y' = 1, 'x' = 3, UInt8) │
└───────┴───────────┴────────────────────────────────────┘
```

`dotProduct` and `arrayDotProduct` of arrays whose dimensions all have names sum over the dimensions with the same names. The other
dimensions remain in the result, first the ones of the first argument:

```sql
WITH [[1, 2], [3, 4]]::FixedArray('row' = 2, 'k' = 2, Float32) AS a, [[1, 0], [1, 1]]::FixedArray('k' = 2, 'column' = 2, Float32) AS b
SELECT dotProduct(a, b) AS product, toTypeName(product);
```

```text
┌─product───────┬─toTypeName(product)──────────────────────────┐
│ [[3,2],[7,4]] │ FixedArray('row' = 2, 'column' = 2, Float32) │
└───────────────┴──────────────────────────────────────────────┘
```

Arrays with different names of dimensions can be converted to each other if their sizes are the same.

## Reading a part of the elements {#reading-a-part-of-the-elements}

`FixedArray(N, T, S)` is stored in a table as `N / S` groups of `S` elements, each in a separate file. A query that needs only the first
elements, for example, `arraySlice(embedding, 1, 512)` of a column of `FixedArray(1536, Float32, 128)`, reads only the groups with them.
This is useful for embeddings of the Matryoshka representation learning. `S` must be a divisor of `N`, and `T` must be a number.
The groups are also available as the subcolumns `stride1`, `stride2`, and so on. If `T` is a `FixedArray` of numbers, or if there are several
sizes, the first dimension is split.

A `FixedArray` cannot be inside [Nullable](/reference/data-types/nullable), like an `Array`.
)DOCS_MD",
        .syntax = "FixedArray(N, T), FixedArray(N1, N2, ..., T), FixedArray('name1' = N1, 'name2' = N2, ..., T), FixedArray(N, T, stride)",
        .examples = {},
        .related = {"Array"},
    });
}

}
