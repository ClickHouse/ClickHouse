#include <base/range.h>
#include <Common/StringUtils.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnReplicated.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <Common/SipHash.h>
#include <DataTypes/Serializations/SerializationInfo.h>
#include <DataTypes/Serializations/SerializationTuple.h>
#include <DataTypes/Serializations/SerializationNamed.h>
#include <DataTypes/Serializations/SerializationInfoTuple.h>
#include <DataTypes/NestedUtils.h>
#include <Parsers/IAST.h>
#include <Parsers/ASTNameTypePair.h>
#include <Common/assert_cast.h>
#include <Common/quoteString.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <IO/WriteHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>
#include <boost/algorithm/string.hpp>

#include <ranges>

namespace DB
{

namespace ErrorCodes
{
    extern const int AMBIGUOUS_COLUMN_NAME;
    extern const int BAD_ARGUMENTS;
    extern const int DUPLICATE_COLUMN;
    extern const int NOT_FOUND_COLUMN_IN_BLOCK;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int SIZES_OF_COLUMNS_IN_TUPLE_DOESNT_MATCH;
    extern const int ARGUMENT_OUT_OF_BOUND;
}


DataTypeTuple::DataTypeTuple(const DataTypes & elems_)
    : elems(elems_), has_explicit_names(false)
{
    /// Automatically assigned names in form of '1', '2', ...
    size_t size = elems.size();
    names.resize(size);
    for (size_t i = 0; i < size; ++i)
        names[i] = std::to_string(i + 1);
}

static std::optional<Exception> checkTupleNames(const Strings & names)
{
    std::unordered_set<String> names_set;
    for (const auto & name : names)
    {
        if (name.empty())
            return Exception(ErrorCodes::BAD_ARGUMENTS, "Names of tuple elements cannot be empty");

        if (name == "null")
            return Exception(ErrorCodes::BAD_ARGUMENTS,
                "Tuple element name 'null' is reserved because it would conflict with the subcolumn name "
                "used for Nullable null maps if such a tuple is wrapped in Nullable. Please use a different name");

        if (!names_set.insert(name).second)
            return Exception(ErrorCodes::DUPLICATE_COLUMN, "Names of tuple elements must be unique. Duplicate name: {}", name);
    }

    return {};
}

bool DataTypeTuple::hasValidElementNames(const Strings & names)
{
    return !checkTupleNames(names).has_value();
}

DataTypeTuple::DataTypeTuple(const DataTypes & elems_, const Strings & names_)
    : elems(elems_), names(names_), has_explicit_names(true)
{
    size_t size = elems.size();
    if (names.size() != size)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Wrong number of names passed to constructor of DataTypeTuple");

    if (auto exception = checkTupleNames(names))
        throw std::move(*exception);
}

std::string DataTypeTuple::doGetName() const
{
    size_t size = elems.size();
    WriteBufferFromOwnString s;

    s << "Tuple(";
    for (size_t i = 0; i < size; ++i)
    {
        if (i != 0)
            s << ", ";

        if (has_explicit_names)
            s << backQuoteIfNeed(names[i]) << ' ';

        s << elems[i]->getName();
    }
    s << ")";

    return s.str();
}

std::string DataTypeTuple::doGetPrettyName(size_t indent) const
{
    size_t size = elems.size();
    WriteBufferFromOwnString s;

    /// If the Tuple is named, we will output it in multiple lines with indentation.
    if (has_explicit_names)
    {
        s << "Tuple(\n";

        for (size_t i = 0; i != size; ++i)
        {
            if (i != 0)
                s << ",\n";

            s << fourSpaceIndent(indent + 1)
                << backQuoteIfNeed(names[i]) << ' '
                << elems[i]->getPrettyName(indent + 1);
        }

        s << ')';
    }
    else
    {
        s << "Tuple(";

        for (size_t i = 0; i != size; ++i)
        {
            if (i != 0)
                s << ", ";
            s << elems[i]->getPrettyName(indent);
        }

        s << ')';
    }

    return s.str();
}

DataTypePtr DataTypeTuple::getNormalizedType() const
{
    DataTypes normalized_elems;
    normalized_elems.reserve(elems.size());
    for (const auto & elem : elems)
        normalized_elems.emplace_back(elem->getNormalizedType());
    return std::make_shared<DataTypeTuple>(normalized_elems);
}

static inline IColumn & extractElementColumn(IColumn & column, size_t idx)
{
    return assert_cast<ColumnTuple &>(column).getColumn(idx);
}

template <typename F>
static void addElementSafe(const DataTypes & elems, IColumn & column, F && impl)
{
    /// We use the assumption that tuples of zero size do not exist.
    size_t old_size = column.size();

    try
    {
        impl();

        // Check that all columns now have the same size.
        size_t new_size = column.size();

        for (auto i : collections::range(0, elems.size()))
        {
            const auto & element_column = extractElementColumn(column, i);
            if (element_column.size() != new_size)
            {
                // This is not a logical error because it may work with
                // user-supplied data.
                throw Exception(ErrorCodes::SIZES_OF_COLUMNS_IN_TUPLE_DOESNT_MATCH,
                    "Cannot read a tuple because not all elements are present");
            }
        }
    }
    catch (...)
    {
        for (const auto & i : collections::range(0, elems.size()))
        {
            auto & element_column = extractElementColumn(column, i);

            if (element_column.size() > old_size)
                element_column.popBack(1);
        }

        throw;
    }
}

MutableColumnPtr DataTypeTuple::createColumn() const
{
    if (elems.empty())
        return ColumnTuple::create(0);

    size_t size = elems.size();
    MutableColumns tuple_columns(size);
    for (size_t i = 0; i < size; ++i)
        tuple_columns[i] = elems[i]->createColumn();
    return ColumnTuple::create(std::move(tuple_columns));
}

Field DataTypeTuple::getDefault() const
{
    return Tuple(std::from_range_t{}, elems | std::views::transform([](const DataTypePtr & elem) { return elem->getDefault(); }));
}

void DataTypeTuple::insertDefaultInto(IColumn & column) const
{
    if (elems.empty())
    {
        column.insertDefault();
        return;
    }

    addElementSafe(elems, column, [&]
    {
        for (const auto & i : collections::range(0, elems.size()))
            elems[i]->insertDefaultInto(extractElementColumn(column, i));
    });
}

bool DataTypeTuple::isDefaultInsertTrivial() const
{
    return elems.empty()
        || std::ranges::all_of(elems.begin(), elems.end(),
            [](const DataTypePtr & elem) { return elem->isDefaultInsertTrivial(); });
}

MutableColumnConstPtr DataTypeTuple::createColumnConst(size_t size, const Field & field) const
{
    /// `ColumnTuple::insert` skips the elements' `createColumnConst`, which for `JSON` gives the typed paths absent from an empty `Object` their type default.
    if (isDefaultInsertTrivial() || field.getType() != Field::Types::Tuple || field.safeGet<Tuple>().size() != elems.size())
        return IDataType::createColumnConst(size, field);

    const auto & tuple = field.safeGet<Tuple>();
    Columns columns;
    columns.reserve(elems.size());
    for (size_t i = 0; i < elems.size(); ++i)
    {
        if (elems[i]->isDefaultInsertTrivial())
        {
            auto column = elems[i]->createColumn();
            column->insert(tuple[i]);
            columns.push_back(std::move(column));
        }
        else
            columns.push_back(elems[i]->createColumnConst(1, tuple[i])->getDataColumnPtr());
    }
    return ColumnConst::create(ColumnTuple::create(columns), size);
}

bool DataTypeTuple::equals(const IDataType & rhs) const
{
    if (!typeidEquals(typeid(rhs), typeid(*this)))
        return false;

    const DataTypeTuple & rhs_tuple = static_cast<const DataTypeTuple &>(rhs);

    size_t size = elems.size();
    if (size != rhs_tuple.elems.size())
        return false;

    for (size_t i = 0; i < size; ++i)
        if (!elems[i]->equals(*rhs_tuple.elems[i]) || names[i] != rhs_tuple.names[i])
            return false;

    return true;
}


size_t DataTypeTuple::getPositionByName(std::string_view name, bool case_insensitive) const
{
    for (size_t i = 0; i < elems.size(); ++i)
    {
        if (case_insensitive)
        {
            if (boost::iequals(names[i], name))
                return i;
        }
        else
        {
            if (boost::equals(names[i], name))
                return i;
        }
    }
    throw Exception(ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK, "Tuple doesn't have element with name '{}'", name);
}

std::optional<size_t> DataTypeTuple::tryGetPositionByName(std::string_view name, bool case_insensitive) const
{
    for (size_t i = 0; i < elems.size(); ++i)
    {
        if (case_insensitive)
        {
            if (boost::iequals(names[i], name))
                return i;
        }
        else
        {
            if (boost::equals(names[i], name))
                return i;
        }
    }
    return std::nullopt;
}

VectorWithMemoryTracking<std::optional<size_t>> DataTypeTuple::matchElementsByName(const DataTypeTuple & to, bool case_insensitive) const
{
    return matchElementsByName(names, to.names, case_insensitive);
}

VectorWithMemoryTracking<std::optional<size_t>> DataTypeTuple::matchElementsByName(
    const Strings & from_names, const Strings & to_names, bool case_insensitive, bool * ambiguous)
{
    UnorderedMapWithMemoryTracking<std::string_view, size_t> positions_by_name;
    positions_by_name.reserve(from_names.size());
    for (size_t i = 0; i < from_names.size(); ++i)
        positions_by_name.emplace(from_names[i], i);

    VectorWithMemoryTracking<std::optional<size_t>> positions(to_names.size());
    VectorWithMemoryTracking<UInt8> taken(from_names.size());
    for (size_t i = 0; i < to_names.size(); ++i)
    {
        if (auto it = positions_by_name.find(to_names[i]); it != positions_by_name.end())
        {
            positions[i] = it->second;
            taken[it->second] = true;
        }
    }

    if (!case_insensitive)
        return positions;

    for (size_t i = 0; i < to_names.size(); ++i)
    {
        if (positions[i])
            continue;
        std::optional<size_t> match;
        for (size_t j = 0; j < from_names.size(); ++j)
        {
            if (!boost::iequals(from_names[j], to_names[i]))
                continue;
            if (match)
            {
                if (!ambiguous)
                    throwAmbiguousCaseInsensitiveName(to_names[i], from_names[*match], from_names[j]);
                *ambiguous = true;
                match.reset();
                break;
            }
            match = j;
        }
        if (match && !taken[*match])
        {
            positions[i] = match;
            taken[*match] = true;
        }
    }
    return positions;
}

void DataTypeTuple::throwAmbiguousCaseInsensitiveName(std::string_view name, std::string_view first, std::string_view second)
{
    throw Exception(
        ErrorCodes::AMBIGUOUS_COLUMN_NAME,
        "Name '{}' matches both '{}' and '{}' case-insensitively, and neither is spelled the same",
        name, first, second);
}

String DataTypeTuple::getNameByPosition(size_t i) const
{
    if (i == 0 || i > names.size())
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Index of tuple element ({}) is out range ([1, {}])", i, names.size());

    return names[i - 1];
}


bool DataTypeTuple::textCanContainOnlyValidUTF8() const
{
    return std::all_of(elems.begin(), elems.end(), [](auto && elem) { return elem->textCanContainOnlyValidUTF8(); });
}

bool DataTypeTuple::hasDynamicStructure() const
{
    return std::ranges::any_of(elems, [](auto && elem) { return elem->hasDynamicStructure(); });
}

bool DataTypeTuple::haveMaximumSizeOfValue() const
{
    return std::all_of(elems.begin(), elems.end(), [](auto && elem) { return elem->haveMaximumSizeOfValue(); });
}

bool DataTypeTuple::isComparable() const
{
    return std::all_of(elems.begin(), elems.end(), [](auto && elem) { return elem->isComparable(); });
}

size_t DataTypeTuple::getMaximumSizeOfValueInMemory() const
{
    size_t res = 0;
    for (const auto & elem : elems)
        res += elem->getMaximumSizeOfValueInMemory();
    return res;
}

size_t DataTypeTuple::getSizeOfValueInMemory() const
{
    size_t res = 0;
    for (const auto & elem : elems)
        res += elem->getSizeOfValueInMemory();
    return res;
}

SerializationPtr DataTypeTuple::doGetSerialization(const SerializationInfoSettings & settings) const
{
    SerializationTuple::ElementSerializations serializations(elems.size());

    for (size_t i = 0; i < elems.size(); ++i)
    {
        String elem_name = has_explicit_names ? names[i] : std::to_string(i + 1);
        auto serialization = elems[i]->getSerialization(settings);
        serializations[i] = std::static_pointer_cast<const SerializationNamed>(SerializationNamed::create(serialization, elem_name, SubstreamType::TupleElement));
    }

    return SerializationTuple::create(std::move(serializations), elems, has_explicit_names);
}

SerializationPtr DataTypeTuple::getSerialization(const SerializationInfo & info) const
{
    SerializationTuple::ElementSerializations serializations(elems.size());
    const auto & info_tuple = assert_cast<const SerializationInfoTuple &>(info);

    for (size_t i = 0; i < elems.size(); ++i)
    {
        String elem_name = has_explicit_names ? names[i] : std::to_string(i + 1);
        auto serialization = elems[i]->getSerialization(*info_tuple.getElementInfo(i));
        serializations[i] = std::static_pointer_cast<const SerializationNamed>(SerializationNamed::create(serialization, elem_name, SubstreamType::TupleElement));
    }

    auto kinds = info.getKindStack();
    /// Compatibility with older version that may propagate Sparse serialization for Tuple itself (in serialization.json)
    std::erase(kinds, ISerialization::Kind::SPARSE);
    return wrapSerializationBasedOnKindStack(SerializationTuple::create(std::move(serializations), elems, has_explicit_names), kinds, info.getSettings());
}

MutableSerializationInfoPtr DataTypeTuple::createSerializationInfo(const SerializationInfoSettings & settings) const
{
    MutableSerializationInfos infos;
    infos.reserve(elems.size());
    for (const auto & elem : elems)
        infos.push_back(elem->createSerializationInfo(settings));

    return std::make_shared<SerializationInfoTuple>(std::move(infos), names);
}

SerializationInfoPtr DataTypeTuple::getSerializationInfo(const IColumn & column, const SerializationInfoSettings & settings) const
{
    if (const auto * column_const = checkAndGetColumn<ColumnConst>(&column))
        return getSerializationInfo(column_const->getDataColumn(), settings);
    return getSerializationInfoImpl(column, settings);
}

SerializationInfoMutablePtr DataTypeTuple::getSerializationInfoImpl(const IColumn & column, const SerializationInfoSettings & settings) const
{
    if (const auto * column_replicated = checkAndGetColumn<ColumnReplicated>(&column))
    {
        auto info = getSerializationInfoImpl(*column_replicated->getNestedColumn(), settings);
        info->appendToKindStack(ISerialization::Kind::REPLICATED);
        return info;
    }

    MutableSerializationInfos infos;
    infos.reserve(elems.size());

    const auto & column_tuple = assert_cast<const ColumnTuple &>(column);
    chassert(elems.size() == column_tuple.getColumns().size());

    for (size_t i = 0; i < elems.size(); ++i)
    {
        auto element_info = elems[i]->getSerializationInfo(column_tuple.getColumn(i), settings);
        infos.push_back(const_pointer_cast<SerializationInfo>(element_info));
    }

    return std::make_shared<SerializationInfoTuple>(std::move(infos), names);
}


DataTypePtr DataTypeTuple::doCloneWithChildren(const DataTypes & new_children) const
{
    if (has_explicit_names)
        return std::make_shared<DataTypeTuple>(new_children, names);
    return std::make_shared<DataTypeTuple>(new_children);
}

void DataTypeTuple::updateHashImpl(SipHash & hash) const
{
    hash.update(elems.size());
    for (const auto & elem : elems)
        elem->updateHash(hash);

    hash.update(has_explicit_names);
    // Include names in the hash if they are explicitly set
    if (has_explicit_names)
    {
        hash.update(names.size());
        for (const auto & name : names)
            hash.update(name);
    }
}

static DataTypePtr create(const ASTPtr & arguments)
{
    if (!arguments || arguments->children.empty())
        return std::make_shared<DataTypeTuple>(DataTypes{});

    DataTypes nested_types;
    nested_types.reserve(arguments->children.size());

    Strings names;
    names.reserve(arguments->children.size());

    for (const ASTPtr & child : arguments->children)
    {
        if (const auto * name_and_type_pair = child->as<ASTNameTypePair>())
        {
            if (name_and_type_pair->default_expression)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Data type Tuple cannot have a DEFAULT expression for element '{}'. "
                    "DEFAULT inside a data type is only allowed in a column declaration, "
                    "where it is pulled up to the column level.",
                    name_and_type_pair->name);
            nested_types.emplace_back(DataTypeFactory::instance().get(name_and_type_pair->type));
            names.emplace_back(name_and_type_pair->name);
        }
        else
            nested_types.emplace_back(DataTypeFactory::instance().get(child));
    }

    if (names.empty())
        return std::make_shared<DataTypeTuple>(nested_types);
    if (names.size() != nested_types.size())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Names are specified not for all elements of Tuple type");
    return std::make_shared<DataTypeTuple>(nested_types, names);
}


void registerDataTypeTuple(DataTypeFactory & factory)
{
    factory.registerDataType("Tuple", create, DataTypeFactory::Case::Sensitive, Documentation{
            .description = R"DOCS_MD(
A tuple of elements, each having an individual [type](/reference/data-types/index). Tuple must contain at least one element.

Tuples are used for temporary column grouping. Columns can be grouped when an IN expression is used in a query, and for specifying certain formal parameters of lambda functions. For more information, see the sections [IN operators](/reference/statements/in) and [Higher order functions](/reference/functions/regular-functions/overview#higher-order-functions).

Tuples can be the result of a query. In this case, for text formats other than JSON, values are comma-separated in `()`. In JSON formats, tuples are output as arrays (in `[]`).

## Creating Tuples {#creating-tuples}

You can use a function to create a tuple:

```sql
tuple(T1, T2, ...)
```

Example of creating a tuple:

```sql
SELECT tuple(1, 'a') AS x, toTypeName(x)
```

```text
┌─x───────┬─toTypeName(tuple(1, 'a'))─┐
│ (1,'a') │ Tuple(UInt8, String)      │
└─────────┴───────────────────────────┘
```

A Tuple can contain a single element

Example:

```sql
SELECT tuple('a') AS x;
```

```text
┌─x─────┐
│ ('a') │
└───────┘
```

Syntax `(tuple_element1, tuple_element2)` may be used to create a tuple of several elements without calling the `tuple()` function.

Example:

```sql
SELECT (1, 'a') AS x, (today(), rand(), 'someString') AS y, ('a') AS not_a_tuple;
```

```text
┌─x───────┬─y──────────────────────────────────────┬─not_a_tuple─┐
│ (1,'a') │ ('2022-09-21',2006973416,'someString') │ a           │
└─────────┴────────────────────────────────────────┴─────────────┘
```

## Data Type Detection {#data-type-detection}

When creating tuples on the fly, ClickHouse interferes the type of the tuples arguments as the smallest types which can hold the provided argument value. If the value is [NULL](/reference/settings/formats/input-format#input_format_null_as_default), the interfered type is [Nullable](/reference/data-types/nullable).

Example of automatic data type detection:

```sql
SELECT tuple(1, NULL) AS x, toTypeName(x)
```

```text
┌─x─────────┬─toTypeName(tuple(1, NULL))──────┐
│ (1, NULL) │ Tuple(UInt8, Nullable(Nothing)) │
└───────────┴─────────────────────────────────┘
```

## Referring to Tuple Elements {#referring-to-tuple-elements}

Tuple elements can be referred to by name or by index:

```sql title="Query"
CREATE TABLE named_tuples (`a` Tuple(s String, i Int64)) ENGINE = Memory;
INSERT INTO named_tuples VALUES (('y', 10)), (('x',-10));

SELECT a.s FROM named_tuples; -- by name
SELECT a.2 FROM named_tuples; -- by index
```

```text title="Response"
┌─a.s─┐
│ y   │
│ x   │
└─────┘

┌─tupleElement(a, 2)─┐
│                 10 │
│                -10 │
└────────────────────┘
```

## DEFAULT expressions for Tuple elements {#default-expressions-for-tuple-elements}

A named element of a `Tuple` may carry a `DEFAULT` expression in a column declaration:

```sql
CREATE TABLE t
(
    id UInt8,
    c Tuple(a UInt8, s String DEFAULT 'Hello')
)
ENGINE = MergeTree ORDER BY id;
```

Such a `DEFAULT` exists only at the syntax level. When the table is created, all defaults inside the type are pulled up to the column level, so the stored type carries no `DEFAULT`. The column above is stored as type `Tuple(a UInt8, s String)` with a column-level default `tuple(defaultValueOfTypeName('UInt8'), 'Hello')`. Elements without an explicit `DEFAULT` are filled with the default value of their type:

```sql
SELECT name, type, default_kind, default_expression
FROM system.columns
WHERE table = 't' AND name = 'c';
```

```text
┌─name─┬─type─────────────────────┬─default_kind─┬─default_expression───────────────────────────────┐
│ c    │ Tuple(a UInt8, s String) │ DEFAULT      │ tuple(defaultValueOfTypeName('UInt8'), 'Hello')  │
└──────┴──────────────────────────┴──────────────┴───────────────────────────────────────────────────┘
```

A `DEFAULT` expression may reference other columns of the table, but not other elements of the same tuple or of an enclosing tuple; a reference that collides with such an element name is rejected as ambiguous. Elements of unrelated tuples (a sibling element's tuple, or a tuple nested deeper) are not visible at the `DEFAULT` expression, so their names may be reused freely. A locally-scoped lambda parameter (for example `x` in `arrayMap(x -> x + 1, ...)`) is not such a reference, so it may share a name with an element. Nested tuples are supported, and the defaults are pulled up recursively. A `DEFAULT` inside a `Nullable(Tuple(...))` (enabled by the `enable_nullable_tuple_type` setting) is also supported: it is pulled up as the same column-level `tuple(...)` default and cast to the nullable tuple type. The same holds for a `Tuple` alternative of a `Variant`, for example `Variant(UInt64, Tuple(a UInt32 DEFAULT 1, b UInt32))`: the pulled-up default is cast to the type of that alternative, which is then converted to the `Variant`. Since a column has a single default value, at most one alternative of a `Variant` may define one. A `DEFAULT` inside the storage type of a `SimpleAggregateFunction`, for example `SimpleAggregateFunction(any, Tuple(a UInt8 DEFAULT 1, b UInt8))`, is supported as well: such a column stores plain values of its storage type, so the pulled-up `tuple(...)` default applies directly.

`DEFAULT` inside a `Nested` type (which is `Array(Tuple(...))`) or inside an `Array` is not supported: a scalar element default cannot be represented as a static array column default, so it is rejected with a `NOT_IMPLEMENTED` error. Building an actual data type while a `DEFAULT` is set (for example via `CAST` or `defaultValueOfTypeName`) is also rejected, because `DEFAULT` is only meaningful in a column declaration.

## Comparison operations with Tuple {#comparison-operations-with-tuple}

Two tuples are compared by sequentially comparing their elements from the left to the right. If first tuples element is greater (smaller) than the second tuples corresponding element, then the first tuple is greater (smaller) than the second, otherwise (both elements are equal), the next element is compared.

Example:

```sql
SELECT (1, 'z') > (1, 'a') c1, (2022, 01, 02) > (2023, 04, 02) c2, (1,2,3) = (3,2,1) c3;
```

```text
┌─c1─┬─c2─┬─c3─┐
│  1 │  0 │  0 │
└────┴────┴────┘
```

Real world examples:

```sql
CREATE TABLE test
(
    `year` Int16,
    `month` Int8,
    `day` Int8
)
ENGINE = Memory AS
SELECT *
FROM values((2022, 12, 31), (2000, 1, 1));

SELECT * FROM test;

┌─year─┬─month─┬─day─┐
│ 2022 │    12 │  31 │
│ 2000 │     1 │   1 │
└──────┴───────┴─────┘

SELECT *
FROM test
WHERE (year, month, day) > (2010, 1, 1);

┌─year─┬─month─┬─day─┐
│ 2022 │    12 │  31 │
└──────┴───────┴─────┘
CREATE TABLE test
(
    `key` Int64,
    `duration` UInt32,
    `value` Float64
)
ENGINE = Memory AS
SELECT *
FROM values((1, 42, 66.5), (1, 42, 70), (2, 1, 10), (2, 2, 0));

SELECT * FROM test;

┌─key─┬─duration─┬─value─┐
│   1 │       42 │  66.5 │
│   1 │       42 │    70 │
│   2 │        1 │    10 │
│   2 │        2 │     0 │
└─────┴──────────┴───────┘

-- Let's find a value for each key with the biggest duration, if durations are equal, select the biggest value

SELECT
    key,
    max(duration),
    argMax(value, (duration, value))
FROM test
GROUP BY key
ORDER BY key ASC;

┌─key─┬─max(duration)─┬─argMax(value, tuple(duration, value))─┐
│   1 │            42 │                                    70 │
│   2 │             2 │                                     0 │
└─────┴───────────────┴───────────────────────────────────────┘
```

## Nullable(Tuple(T1, T2, ...)) {#nullable-tuple}

Allows the entire tuple to be `NULL`, as opposed to `Tuple(Nullable(T1), Nullable(T2), ...)` where only individual elements can be `NULL`.

| Type                                       | Tuple can be NULL | Elements can be NULL |
| ------------------------------------------ | ----------------- | -------------------- |
| `Nullable(Tuple(String, Int64))`           | ✅                | ❌                   |
| `Tuple(Nullable(String), Nullable(Int64))` | ❌                | ✅                   |

Example:

```sql
CREATE TABLE test (
    id UInt32,
    data Nullable(Tuple(String, Int64))
) ENGINE = Memory;

INSERT INTO test VALUES (1, ('hello', 42)), (2, NULL);

SELECT * FROM test WHERE data IS NULL;
```

```txt
┌─id─┬─data─┐
│  2 │ ᴺᵁᴸᴸ │
└────┴──────┘
```
)DOCS_MD",
            .syntax = "Tuple(T1, T2, ...)",
            .examples = {},
            .related = {"Array", "Map"},
        });
}

}
