#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/Serializations/SerializationEnum.h>
#include <DataTypes/DataTypeFactory.h>
#include <IO/WriteHelpers.h>
#include <Parsers/IAST.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Common/typeid_cast.h>
#include <Common/assert_cast.h>
#include <Common/UTF8Helpers.h>
#include <Common/SipHash.h>
#include <Columns/ColumnSparse.h>
#include <Interpreters/Context.h>
#include <Core/Settings.h>

#include <base/arithmeticOverflow.h>

#include <algorithm>
#include <limits>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_TYPE_OF_FIELD;
    extern const int EMPTY_DATA_PASSED;
    extern const int UNEXPECTED_AST_STRUCTURE;
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_ELEMENT_OF_ENUM;
}

template <typename FieldType> struct EnumName;
template <> struct EnumName<Int8> { static constexpr auto value = "Enum8"; };
template <> struct EnumName<Int16> { static constexpr auto value = "Enum16"; };

template <typename Type>
const char * DataTypeEnum<Type>::getFamilyName() const
{
    return EnumName<FieldType>::value;
}

template <typename Type>
std::string DataTypeEnum<Type>::generateName(const Values & values)
{
    WriteBufferFromOwnString out;

    writeString(EnumName<FieldType>::value, out);
    writeChar('(', out);

    auto first = true;
    for (const auto & name_and_value : values)
    {
        if (!first)
            writeString(", ", out);

        first = false;

        writeQuotedString(name_and_value.first, out);
        writeString(" = ", out);
        writeText(name_and_value.second, out);
    }

    writeChar(')', out);

    return out.str();
}

template <typename Type>
DataTypeEnum<Type>::DataTypeEnum(const Values & values_, bool is_add_, RelativeFlags relative_flags_)
    : EnumValues<Type>(values_, is_add_ ? EnumValues<Type>::ValidationMode::TemporaryAdd : EnumValues<Type>::ValidationMode::Normal)
    , type_name(generateName(this->getValues()))
    , is_add(is_add_)
    , relative_flags(is_add_ ? std::move(relative_flags_) : std::vector<UInt8>{})
    , serialization_hash(SerializationEnum<Type>::getHash(this->getValues()))
{
    if (is_add && relative_flags.size() != this->getValues().size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Temporary Enum for `ADD ENUM VALUES` must have {} relative flags, got {}",
            this->getValues().size(),
            relative_flags.size());
}

template <typename Type>
Field DataTypeEnum<Type>::getDefault() const
{
    return this->getValues().front().second;
}

template <typename Type>
Type DataTypeEnum<Type>::getDefaultValue() const
{
    return this->getValues().front().second;
}

template <typename Type>
void DataTypeEnum<Type>::insertDefaultInto(IColumn & column) const
{
    const auto & default_value = this->getValues().front().second;

    /// This code is actually bad, but unfortunately, `IDataType::insertDefaultInto`
    /// breaks the abstraction of the separation of data types, serializations, and columns.
    /// Since this method is overridden only for `DataTypeEnum` and this code
    /// has remained unchanged for years, so it should be okay.
    if (auto * sparse_column = typeid_cast<ColumnSparse *>(&column))
    {
        if (default_value == Type{})
            sparse_column->insertDefault();
        else
            sparse_column->insert(default_value);
    }
    else
    {
        assert_cast<ColumnType &>(column).getData().push_back(default_value);
    }
}

template <typename Type>
bool DataTypeEnum<Type>::equals(const IDataType & rhs) const
{
    return typeidEquals(typeid(rhs), typeid(*this)) && type_name == static_cast<const DataTypeEnum<Type> &>(rhs).type_name;
}

template <typename Type>
void DataTypeEnum<Type>::updateHashImpl(SipHash & hash) const
{
    hash.update(type_name);
}

template <typename Type>
bool DataTypeEnum<Type>::textCanContainOnlyValidUTF8() const
{
    for (const auto & elem : this->getValues())
    {
        const char * pos = elem.first.data();
        const char * end = pos + elem.first.size();
        while (pos < end)
        {
            size_t length = UTF8::seqLength(*pos);
            if (static_cast<size_t>(end - pos) < length)
                return false;

            if (UTF8::isLegalSequence(reinterpret_cast<const UInt8 *>(pos), length))
                pos += length;
            else
                return false;
        }
    }
    return true;
}

/// The value of an integer `field` if `Type` can hold it. No element of the enum has any other value.
template <typename Type>
static Int64 checkOverflow(const Field & field)
{
    /// `safeGet<Int64>` would read a `UInt64` above the `Int64` range as a negative number.
    if (field.getType() == Field::Types::UInt64 && field.safeGet<UInt64>() > static_cast<UInt64>(std::numeric_limits<Type>::max()))
        throw Exception(ErrorCodes::UNKNOWN_ELEMENT_OF_ENUM, "Unexpected value {} in enum", field.safeGet<UInt64>());

    const Int64 value = field.safeGet<Int64>();
    if (value < std::numeric_limits<Type>::min() || value > std::numeric_limits<Type>::max())
        throw Exception(ErrorCodes::UNKNOWN_ELEMENT_OF_ENUM, "Unexpected value {} in enum", value);
    return value;
}


template <typename Type>
Field DataTypeEnum<Type>::castToName(const Field & value_or_name) const
{
    if (value_or_name.getType() == Field::Types::String)
    {
        (void)this->getValue(value_or_name.safeGet<String>()); /// Check correctness
        return value_or_name.safeGet<String>();
    }
    if (value_or_name.getType() == Field::Types::Int64)
    {
        Int64 value = checkOverflow<Type>(value_or_name);
        return std::string{this->getNameForValue(static_cast<Type>(value))};
    }
    throw Exception(ErrorCodes::BAD_TYPE_OF_FIELD, "DataTypeEnum: Unsupported type of field {}", value_or_name.getTypeName());
}

template <typename Type>
Field DataTypeEnum<Type>::castToValue(const Field & value_or_name) const
{
    if (value_or_name.getType() == Field::Types::String)
    {
        return this->getValue(value_or_name.safeGet<String>());
    }
    if (value_or_name.getType() == Field::Types::Int64 || value_or_name.getType() == Field::Types::UInt64)
    {
        Int64 value = checkOverflow<Type>(value_or_name);
        (void)this->getNameForValue(static_cast<Type>(value)); /// Check correctness
        return value;
    }
    throw Exception(ErrorCodes::BAD_TYPE_OF_FIELD, "DataTypeEnum: Unsupported type of field {}", value_or_name.getTypeName());
}


template <typename Type>
bool DataTypeEnum<Type>::contains(const IDataType & rhs) const
{
    if (const auto * rhs_enum8 = typeid_cast<const DataTypeEnum8 *>(&rhs))
        return this->containsAll(rhs_enum8->getValues());
    if (const auto * rhs_enum16 = typeid_cast<const DataTypeEnum16 *>(&rhs))
        return this->containsAll(rhs_enum16->getValues());
    return false;
}

template <typename Type>
SerializationPtr DataTypeEnum<Type>::doGetSerialization(const SerializationInfoSettings &) const
{
    return SerializationEnum<Type>::create(boost::static_pointer_cast<const DataTypeEnum<Type>>(getPtr()));
}


/// Explicit instantiations.
template class DataTypeEnum<Int8>;
template class DataTypeEnum<Int16>;

bool isUnknownEnumElement(const IDataType & type, const Field & value)
{
    if (value.getType() != Field::Types::String)
        return false;

    const auto & name = value.safeGet<String>();
    if (const auto * enum8 = typeid_cast<const DataTypeEnum8 *>(&type))
    {
        Int8 res = 0;
        return !enum8->tryGetValue(res, name);
    }
    if (const auto * enum16 = typeid_cast<const DataTypeEnum16 *>(&type))
    {
        Int16 res = 0;
        return !enum16->tryGetValue(res, name);
    }
    return false;
}

static void checkASTStructure(const ASTPtr & child)
{
    const auto * func = child->as<ASTFunction>();
    if (!func
        || func->name != "equals"
        || func->parameters
        || !func->arguments
        || func->arguments->children.size() != 2)
        throw Exception(ErrorCodes::UNEXPECTED_AST_STRUCTURE, "Elements of Enum data type must be of form: "
                        "'name' = number, where name is string literal and number is an integer");
}

struct EnumElementLiterals
{
    const ASTLiteral * name_literal = nullptr;
    const ASTLiteral * value_literal = nullptr;
};

static EnumElementLiterals getEnumElementLiterals(const ASTPtr & child)
{
    checkASTStructure(child);

    const auto * func = child->as<ASTFunction>();
    const auto * name_literal = func->arguments->children[0]->as<ASTLiteral>();
    const auto * value_literal = func->arguments->children[1]->as<ASTLiteral>();

    if (!name_literal || !value_literal || name_literal->value.getType() != Field::Types::String
        || (value_literal->value.getType() != Field::Types::UInt64 && value_literal->value.getType() != Field::Types::Int64))
    {
        throw Exception(
            ErrorCodes::UNEXPECTED_AST_STRUCTURE,
            "Elements of Enum data type must be of form: "
            "'name' = number or 'name', where name is string literal and number is an integer");
    }

    return {name_literal, value_literal};
}

static std::vector<UInt8> autoAssignNumberForEnum(const ASTPtr & arguments, bool allow_relative)
{
    Int64 literal_child_assign_num = 1;
    ASTs assign_number_child;
    assign_number_child.reserve(arguments->children.size());
    /// Each rewritten element keeps a flag that tells `mergeEnumTypes` whether its assigned
    /// number is a temporary relative placeholder or an explicit final value.
    std::vector<UInt8> relative_flags;
    if (allow_relative)
        relative_flags.reserve(arguments->children.size());
    bool is_first_child = true;
    size_t assign_count= 0;
    bool leading_implicit = true;

    for (const ASTPtr & child : arguments->children)
    {
        if (child->as<ASTLiteral>())
        {
            assign_count += !is_first_child;
            /// Keep the addition signed and checked: Int64 + size_t would run unsigned (negative
            /// base wraps to a huge UInt64), and a plain signed add overflows near Int64 max.
            Int64 assign_num = 0;
            if (common::addOverflow(literal_child_assign_num, static_cast<Int64>(assign_count), assign_num))
                throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND,
                    "Auto-assigned value for Enum element overflows Int64 (base {} + offset {})",
                    literal_child_assign_num, assign_count);
            ASTPtr func = makeASTOperator("equals", child, make_intrusive<ASTLiteral>(assign_num));
            assign_number_child.emplace_back(func);
            if (allow_relative)
                relative_flags.push_back(leading_implicit);
        }
        else if (child->as<ASTFunction>())
        {
            if (is_first_child)
            {
                const auto literals = getEnumElementLiterals(child);
                const auto * value_literal = literals.value_literal;
                literal_child_assign_num = value_literal->value.safeGet<Int64>();
            }
            assign_number_child.emplace_back(child);
            if (allow_relative)
                relative_flags.push_back(0);
            leading_implicit = false;
        }
        else
            throw Exception(ErrorCodes::UNEXPECTED_AST_STRUCTURE,
                                    "Elements of Enum data type must be of form: "
                                    "'name' = number or 'name', where name is string literal and number is an integer");

        is_first_child = false;
    }

    if (assign_count != 0 && assign_count != arguments->children.size() - 1)
        throw Exception(ErrorCodes::UNEXPECTED_AST_STRUCTURE,
                        "All elements of Enum data type after the first one must be of the same form: "
                        "either all 'name' = number, or all 'name'");

    arguments->children = assign_number_child;
    return relative_flags;
}

template <typename DataTypeEnum>
static DataTypePtr createExact(const ASTPtr & arguments, bool is_add = false, bool auto_assign = true, std::vector<UInt8> relative_flags = {})
{
    if (!arguments || arguments->children.empty())
        throw Exception(ErrorCodes::EMPTY_DATA_PASSED, "Enum data type cannot be empty");

    typename DataTypeEnum::Values values;
    values.reserve(arguments->children.size());

    using FieldType = typename DataTypeEnum::FieldType;

    if (auto_assign)
        relative_flags = autoAssignNumberForEnum(arguments, is_add);

    /// Children must be functions 'equals' with string literal as left argument and numeric literal as right argument.
    for (const ASTPtr & child : arguments->children)
    {
        const auto literals = getEnumElementLiterals(child);
        const String & field_name = literals.name_literal->value.safeGet<String>();

        /// safeGet<FieldType>() reinterprets the stored bits as Int64, so a UInt64 literal above
        /// Int64 max becomes negative (e.g. 18446744073709551615 -> -1) and would slip past the
        /// range check below. Reject such a value up front against the Enum's range.
        if (literals.value_literal->value.getType() == Field::Types::UInt64)
        {
            const UInt64 unsigned_value = literals.value_literal->value.safeGet<UInt64>();
            if (unsigned_value > static_cast<UInt64>(std::numeric_limits<FieldType>::max()))
                throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Value {} for element '{}' exceeds range of {}",
                    toString(unsigned_value), field_name, EnumName<FieldType>::value);
        }

        const auto value = literals.value_literal->value.safeGet<FieldType>();

        if (value > std::numeric_limits<FieldType>::max() || value < std::numeric_limits<FieldType>::min())
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Value {} for element '{}' exceeds range of {}",
                toString(value), field_name, EnumName<FieldType>::value);

        values.emplace_back(field_name, value);
    }

    return make_intrusive<DataTypeEnum>(values, is_add, std::move(relative_flags));
}

static DataTypePtr create(const ASTPtr & arguments, bool is_add = false)
{
    if (!arguments || arguments->children.empty())
        throw Exception(ErrorCodes::EMPTY_DATA_PASSED, "Enum data type cannot be empty");

    std::vector<UInt8> relative_flags = autoAssignNumberForEnum(arguments, is_add);
    /// Children must be functions 'equals' with string literal as left argument and numeric literal as right argument.
    for (const ASTPtr & child : arguments->children)
    {
        checkASTStructure(child);

        const auto * func = child->as<ASTFunction>();
        const auto * value_literal = func->arguments->children[1]->as<ASTLiteral>();

        if (!value_literal
            || (value_literal->value.getType() != Field::Types::UInt64 && value_literal->value.getType() != Field::Types::Int64))
            throw Exception(ErrorCodes::UNEXPECTED_AST_STRUCTURE,
                                    "Elements of Enum data type must be of form: "
                                    "'name' = number or 'name', where name is string literal and number is an integer");

        Int64 value = value_literal->value.safeGet<Int64>();

        if (value > std::numeric_limits<Int8>::max() || value < std::numeric_limits<Int8>::min())
            return createExact<DataTypeEnum16>(arguments, is_add, false /*auto_assign*/, std::move(relative_flags));
    }

    return createExact<DataTypeEnum8>(arguments, is_add, false /*auto_assign*/, std::move(relative_flags));
}

// Used by ADD ENUM VALUES
template <typename TypeBase>
DataTypePtr mergeEnumTypes(const DataTypeEnum<TypeBase> & base, const DataTypeEnum<TypeBase> & add)
{
    auto merged_values = base.getValues();
    std::unordered_map<String, TypeBase> name_to_value;
    std::unordered_map<TypeBase, String> value_to_name;
    TypeBase max_base = std::numeric_limits<TypeBase>::min();

    name_to_value.reserve(merged_values.size());
    value_to_name.reserve(merged_values.size());

    for (const auto & [name, val] : merged_values)
    {
        name_to_value.emplace(name, val);
        value_to_name.emplace(val, name);
        max_base = std::max(max_base, val);
    }

    const Int64 max_base64 = static_cast<Int64>(max_base);
    if (add.getRelativeFlagsSize() != add.getValues().size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Temporary Enum for `ADD ENUM VALUES` must keep {} relative flags aligned with its values, got {}",
            add.getValues().size(),
            add.getRelativeFlagsSize());

    for (size_t index = 0; index < add.getValues().size(); ++index)
    {
        const auto & [name, val] = add.getValues()[index];
        const Int64 val64 = static_cast<Int64>(val);
        /// Temporary `ADD ENUM VALUES` entries keep parser order, so the per-element flag
        /// still refers to the same element after `autoAssignNumberForEnum`.
        const Int64 candidate64 = add.isRelativeAt(index) ? max_base64 + val64 : val64;
        if (candidate64 < std::numeric_limits<TypeBase>::min() || candidate64 > std::numeric_limits<TypeBase>::max())
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Value {} for element '{}' exceeds range of {}",
                candidate64, name, EnumName<TypeBase>::value);

        const auto val_base_type = static_cast<TypeBase>(candidate64);
        auto name_it = name_to_value.find(name);
        auto value_it = value_to_name.find(val_base_type);

        if (name_it != name_to_value.end() && name_it->second != val_base_type)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Enum element '{}' has old value {}, but new value is {}",
                name, name_it->second, val_base_type);

        if (value_it != value_to_name.end() && value_it->second != name)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Enum value {} already used by '{}', cannot use it for '{}'",
                val_base_type, value_it->second, name);

        if (name_it == name_to_value.end() && value_it == value_to_name.end())
        {
            merged_values.push_back({name, val_base_type});
            name_to_value.emplace(name, val_base_type);
            value_to_name.emplace(val_base_type, name);
        }
    }

    return make_intrusive<DataTypeEnum<TypeBase>>(merged_values);
}

template DataTypePtr mergeEnumTypes(const DataTypeEnum8 & base, const DataTypeEnum8 & add);
template DataTypePtr mergeEnumTypes(const DataTypeEnum16 & base, const DataTypeEnum16 & add);

DataTypePtr createEnumAdd(const ASTPtr & arguments, bool is_enum16)
{
    return is_enum16 ? createExact<DataTypeEnum16>(arguments, true /*is_add*/) : createExact<DataTypeEnum8>(arguments, true /*is_add*/);
}

void registerDataTypeEnum(DataTypeFactory & factory)
{
    factory.registerDataType("Enum8", [](const ASTPtr & arguments)
    {
        return createExact<DataTypeEnum8>(arguments, false);
    }, DataTypeFactory::Case::Sensitive,
        Documentation{
            .description = R"DOCS_MD(
An enumeration type that stores values as 8-bit signed integers (`Int8`), allowing up to 256 named values in the range `[-128, 127]`. Each `'string' = integer` pair maps a human-readable name to its stored numeric value. Use it instead of `Enum16` when the set of values is small to save space.
)DOCS_MD",
            .syntax = "Enum8('name1' = num1, 'name2' = num2, ...)",
            .related = {"Enum"},
        });
    factory.registerDataType("Enum16", [](const ASTPtr & arguments)
    {
        return createExact<DataTypeEnum16>(arguments, false);
    }, DataTypeFactory::Case::Sensitive,
        Documentation{
            .description = R"DOCS_MD(
An enumeration type that stores values as 16-bit signed integers (`Int16`), allowing up to 65536 named values in the range `[-32768, 32767]`. Each `'string' = integer` pair maps a human-readable name to its stored numeric value. Use it when the set of named values is too large to fit in `Enum8`.
)DOCS_MD",
            .syntax = "Enum16('name1' = num1, 'name2' = num2, ...)",
            .related = {"Enum"},
        });
    factory.registerDataType("Enum", [](const ASTPtr & arguments)
    {
        return create(arguments, false);
    }, DataTypeFactory::Case::Sensitive,
        Documentation{
            .description = R"DOCS_MD(
Enumerated type consisting of named values.

Named values can be declared as `'string' = integer` pairs or `'string'` names . ClickHouse stores only numbers, but supports operations with the values through their names.

ClickHouse supports:

- 8-bit `Enum`. It can contain up to 256 values enumerated in the `[-128, 127]` range.
- 16-bit `Enum`. It can contain up to 65536 values enumerated in the `[-32768, 32767]` range.

ClickHouse automatically chooses the type of `Enum` when data is inserted. You can also use `Enum8` or `Enum16` types to be sure in the size of storage.

## Usage Examples {#usage-examples}

Here we create a table with an `Enum8('hello' = 1, 'world' = 2)` type column:

```sql
CREATE TABLE t_enum
(
    x Enum('hello' = 1, 'world' = 2)
)
ENGINE = TinyLog
```

Similarly, you could omit numbers. ClickHouse will assign consecutive numbers automatically. Numbers are assigned starting from 1 by default.

```sql
CREATE TABLE t_enum
(
    x Enum('hello', 'world')
)
ENGINE = TinyLog
```

You can also specify legal starting number for the first name.

```sql
CREATE TABLE t_enum
(
    x Enum('hello' = 1, 'world')
)
ENGINE = TinyLog
```

```sql
CREATE TABLE t_enum
(
    x Enum8('hello' = -129, 'world')
)
ENGINE = TinyLog
```

```text
Exception on server:
Code: 69. DB::Exception: Value -129 for element 'hello' exceeds range of Enum8.
```

Column `x` can only store values that are listed in the type definition: `'hello'` or `'world'`. If you try to save any other value, ClickHouse will raise an exception. 8-bit size for this `Enum` is chosen automatically.

```sql
INSERT INTO t_enum VALUES ('hello'), ('world'), ('hello')
```

```text
Ok.
```

```sql
INSERT INTO t_enum VALUES('a')
```

```text
Exception on client:
Code: 49. DB::Exception: Unknown element 'a' for type Enum('hello' = 1, 'world' = 2)
```

When you query data from the table, ClickHouse outputs the string values from `Enum`.

```sql
SELECT * FROM t_enum
```

```text
┌─x─────┐
│ hello │
│ world │
│ hello │
└───────┘
```

If you need to see the numeric equivalents of the rows, you must cast the `Enum` value to integer type.

```sql
SELECT CAST(x, 'Int8') FROM t_enum
```

```text
┌─CAST(x, 'Int8')─┐
│               1 │
│               2 │
│               1 │
└─────────────────┘
```

To create an Enum value in a query, you also need to use `CAST`.

```sql
SELECT toTypeName(CAST('a', 'Enum(\'a\' = 1, \'b\' = 2)'))
```

```text
┌─toTypeName(CAST('a', 'Enum(\'a\' = 1, \'b\' = 2)'))─┐
│ Enum8('a' = 1, 'b' = 2)                             │
└─────────────────────────────────────────────────────┘
```

## General Rules and Usage {#general-rules-and-usage}

Each of the values is assigned a number in the range `-128 ... 127` for `Enum8` or in the range `-32768 ... 32767` for `Enum16`. All the strings and numbers must be different. An empty string is allowed. If this type is specified (in a table definition), numbers can be in an arbitrary order. However, the order does not matter.

Neither the string nor the numeric value in an `Enum` can be [NULL](/reference/syntax).

An `Enum` can be contained in [Nullable](/reference/data-types/nullable) type. So if you create a table using the query

```sql
CREATE TABLE t_enum_nullable
(
    x Nullable(Enum8('hello' = 1, 'world' = 2))
)
ENGINE = TinyLog
```

it can store not only `'hello'` and `'world'`, but `NULL`, as well.

```sql
INSERT INTO t_enum_nullable VALUES('hello'),('world'),(NULL)
```

In RAM, an `Enum` column is stored in the same way as `Int8` or `Int16` of the corresponding numerical values.

When reading in text form, ClickHouse parses the value as a string and searches for the corresponding string from the set of Enum values. If it is not found, an exception is thrown. When reading in text format, the string is read and the corresponding numeric value is looked up. An exception will be thrown if it is not found.
When writing in text form, it writes the value as the corresponding string. If column data contains garbage (numbers that are not from the valid set), an exception is thrown. When reading and writing in binary form, it works the same way as for Int8 and Int16 data types.
The implicit default value is the value with the lowest number.

During `ORDER BY`, `GROUP BY`, `IN`, `DISTINCT` and so on, Enums behave the same way as the corresponding numbers. For example, ORDER BY sorts them numerically. Equality and comparison operators between two values of the same `Enum` type work the same way as on the underlying numeric values.

When you compare an `Enum` value with a number, ClickHouse compares the numeric value. You can also compare an `Enum` value with a `String` or a `FixedString`:

- The operators `=` and `!=` compare the `Enum` name with the string. A constant string is converted to the `Enum` type first, so it can also be a numeric value as text, for example `e = '1'`. If a constant string is not a valid `Enum` value, the result is `0` for `=` and `1` for `!=`. If you enable the setting `validate_enum_literals_in_operators`, ClickHouse throws an exception instead.
- The operators `<`, `>`, `<=` and `>=` convert the string to the `Enum` type and compare the numeric values. This is the same order that `ORDER BY` uses. If the string is not a valid `Enum` value, ClickHouse throws an exception. To compare the names as strings, convert the `Enum` value with `toString`, for example `toString(e) < 'b'`.

The IN operator is supported with the Enum on the left-hand side and a set of strings on the right-hand side. The strings are the values of the corresponding Enum.

Most numeric and string operations are not defined for Enum values, e.g. adding a number to an Enum or concatenating a string to an Enum.
However, the Enum has a natural `toString` function that returns its string value.

Enum values are also convertible to numeric types using the `toT` function, where T is a numeric type. When T corresponds to the enum's underlying numeric type, this conversion is zero-cost.
The Enum type can be changed without cost using ALTER, if only the set of values is changed. It is possible to both add and remove members of the Enum using ALTER (removing is safe only if the removed value has never been used in the table). As a safeguard, changing the numeric value of a previously defined Enum member will throw an exception.

Using ALTER, it is possible to change an Enum8 to an Enum16 or vice versa, just like changing an Int8 to Int16.

## ADD ENUM VALUES {#add-enum-values}

There is a syntactic sugar to add new values to enum using ALTER [MODIFY COLUMN ADD ENUM VALUES](/reference/statements/alter/column#modify-column-add-enum-values)

```sql
CREATE TABLE enum
(
    x Enum('One' = 1, 'Two', 'Three')
) ENGINE = Memory;
ALTER TABLE enum MODIFY COLUMN x ADD ENUM VALUES ('Zero' = 0, 'Four' = 4);
SHOW CREATE TABLE enum;
```

```text
┌─statement────────────────────────────────────────────────────────────────┐
│CREATE TABLE default.enum                                                 │
│(                                                                         │
│    `x` Enum8('Zero' = 0, 'One' = 1, 'Two' = 2, 'Three' = 3, 'Four' = 4)  │
│)                                                                         │
│ENGINE = Memory                                                           │
└──────────────────────────────────────────────────────────────────────────┘
```
)DOCS_MD",
            .syntax = "Enum(...)",
            .related = {"Enum8", "Enum16"},
        });

    /// MySQL
    factory.registerAlias("ENUM", "Enum", DataTypeFactory::Case::Insensitive);
}

}
