#include <Common/FieldVisitorToString.h>
#include <Common/typeid_cast.h>
#include <Core/Defines.h>

#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/NestedUtils.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Functions/CastOverloadResolver.h>
#include <Parsers/ASTDataType.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTNameTypePair.h>
#include <Parsers/ASTObjectTypeArgument.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ParserDataType.h>
#include <Parsers/parseQuery.h>

#include <boost/algorithm/string/join.hpp>

#include <array>


namespace DB
{

namespace ErrorCodes
{
    extern const int SYNTAX_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int PARAMETERS_TO_AGGREGATE_FUNCTIONS_MUST_BE_LITERALS;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int LOGICAL_ERROR;
}

namespace
{

struct SupportedFunction
{
    std::string_view name;
    /// The result over a single value is that value itself. The other functions normalize even a single input
    /// (sort and merge keys, deduplicate, truncate), and inserted data is not normalized.
    bool identity_on_single_value;
};

/// TODO Make it sane.
constexpr std::array supported_functions{
    SupportedFunction{"any", true},
    SupportedFunction{"any_respect_nulls", true},
    SupportedFunction{"anyLast", true},
    SupportedFunction{"anyLast_respect_nulls", true},
    SupportedFunction{"min", true},
    SupportedFunction{"max", true},
    SupportedFunction{"sum", true},
    SupportedFunction{"sumWithOverflow", true},
    SupportedFunction{"groupBitAnd", true},
    SupportedFunction{"groupBitOr", true},
    SupportedFunction{"groupBitXor", true},
    SupportedFunction{"sumMap", false},
    SupportedFunction{"minMap", false},
    SupportedFunction{"maxMap", false},
    SupportedFunction{"groupArrayArray", false},
    SupportedFunction{"groupArrayLastArray", false},
    SupportedFunction{"groupUniqArrayArray", false},
    SupportedFunction{"groupUniqArrayArrayMap", false},
    SupportedFunction{"sumMappedArrays", false},
    SupportedFunction{"minMappedArrays", false},
    SupportedFunction{"maxMappedArrays", false},
    SupportedFunction{"timeSeriesGroupArray", false},
};

const SupportedFunction * findSupportedFunction(const String & name)
{
    for (const auto & function : supported_functions)
        if (function.name == name)
            return &function;
    return nullptr;
}

}

void DataTypeCustomSimpleAggregateFunction::checkSupportedFunctions(const AggregateFunctionPtr & function)
{
    if (!findSupportedFunction(function->getName()))
    {
        Strings names;
        for (const auto & supported : supported_functions)
            names.emplace_back(supported.name);
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported aggregate function {}, supported functions are {}",
                function->getName(), boost::algorithm::join(names, ","));
    }
}

bool DataTypeCustomSimpleAggregateFunction::isIdentityOnSingleValue(const AggregateFunctionPtr & function)
{
    const auto * supported = findSupportedFunction(function->getName());
    if (!supported)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unsupported aggregate function {} in SimpleAggregateFunction", function->getName());
    return supported->identity_on_single_value;
}

String DataTypeCustomSimpleAggregateFunction::getName() const
{
    WriteBufferFromOwnString stream;
    stream << "SimpleAggregateFunction(" << function->getName();

    if (!parameters.empty())
    {
        stream << "(";
        for (size_t i = 0; i < parameters.size(); ++i)
        {
            if (i)
                stream << ", ";
            stream << applyVisitor(FieldVisitorToString(), parameters[i]);
        }
        stream << ")";
    }

    for (const auto & argument_type : argument_types)
        stream << ", " << argument_type->getName();

    stream << ")";
    return stream.str();
}


static std::pair<DataTypePtr, DataTypeCustomDescPtr> create(const ASTPtr & arguments)
{
    String function_name;
    AggregateFunctionPtr function;
    DataTypes argument_types;
    Array params_row;

    if (!arguments || arguments->children.empty())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                        "Data type SimpleAggregateFunction requires parameters: "
                        "name of aggregate function and list of data types for arguments");

    if (const ASTFunction * parametric = arguments->children[0]->as<ASTFunction>())
    {
        if (parametric->parameters)
            throw Exception(ErrorCodes::SYNTAX_ERROR, "Unexpected level of parameters to aggregate function");
        function_name = parametric->name;

        if (parametric->arguments)
        {
            const ASTs & parameters = parametric->arguments->as<ASTExpressionList &>().children;
            params_row.resize(parameters.size());

            for (size_t i = 0; i < parameters.size(); ++i)
            {
                const ASTLiteral * lit = parameters[i]->as<ASTLiteral>();
                if (!lit)
                    throw Exception(
                        ErrorCodes::PARAMETERS_TO_AGGREGATE_FUNCTIONS_MUST_BE_LITERALS,
                        "Parameters to aggregate functions must be literals. "
                        "Got parameter '{}' for function '{}'",
                        parameters[i]->formatForErrorMessage(),
                        function_name);

                params_row[i] = lit->value;
            }
        }
    }
    else if (auto opt_name = tryGetIdentifierName(arguments->children[0]))
    {
        function_name = *opt_name;
    }
    else if (arguments->children[0]->as<ASTLiteral>())
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Aggregate function name for data type SimpleAggregateFunction must "
                        "be passed as identifier (without quotes) or function");
    }
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Unexpected AST element passed as aggregate function name for data type "
                        "SimpleAggregateFunction. Must be identifier or function.");

    for (size_t i = 1; i < arguments->children.size(); ++i)
        argument_types.push_back(DataTypeFactory::instance().get(arguments->children[i]));

    if (function_name.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Empty name of aggregate function passed");

    AggregateFunctionProperties properties;
    /// NullsAction is not part of the type definition, instead it will have transformed the function into a different one
    auto action = NullsAction::EMPTY;
    function = AggregateFunctionFactory::instance().get(function_name, action, argument_types, params_row, properties);

    DataTypeCustomSimpleAggregateFunction::checkSupportedFunctions(function);

    DataTypePtr storage_type = DataTypeFactory::instance().get(argument_types[0]->getName());

    if (!function->getResultType()->equals(*removeLowCardinality(storage_type)))
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incompatible data types between aggregate function '{}' "
                        "which returns {} and column storage type {}",
                        function->getName(), function->getResultType()->getName(), storage_type->getName());
    }

    DataTypeCustomNamePtr custom_name = std::make_unique<DataTypeCustomSimpleAggregateFunction>(function, argument_types, params_row);

    return std::make_pair(storage_type, std::make_unique<DataTypeCustomDesc>(std::move(custom_name), nullptr));
}

String DataTypeCustomSimpleAggregateFunction::getFunctionName() const
{
    return function->getName();
}

DataTypeCustomDescPtr DataTypeCustomSimpleAggregateFunction::rederiveFor(
    const DataTypePtr &, const RewriteNestedFn & rewrite_nested) const
{
    /// This name keeps its own copy of the argument types, and both the printed name and the binary
    /// type encoding are built from that copy rather than from the storage type. It has to go through
    /// the same rewrite as the storage type: for an aggregate state below a wrapper, announcing the
    /// copy untouched would name one state version while the payload is written with another.
    DataTypes new_argument_types = argument_types;
    for (auto & argument_type : new_argument_types)
    {
        auto rewritten = rewrite_nested(argument_type);
        if (!rewritten)
            return nullptr;
        argument_type = std::move(rewritten);
    }

    return std::make_unique<DataTypeCustomDesc>(
        std::make_unique<DataTypeCustomSimpleAggregateFunction>(function, new_argument_types, parameters));
}

DataTypePtr createSimpleAggregateFunctionType(const AggregateFunctionPtr & function, const DataTypes & argument_types, const Array & parameters)
{
    auto custom_desc = std::make_unique<DataTypeCustomDesc>(
        std::make_unique<DataTypeCustomSimpleAggregateFunction>(function, argument_types, parameters));

    return DataTypeFactory::instance().getCustom(std::move(custom_desc));
}

DataTypePtr getSimpleAggregateFunctionStorageType(const DataTypePtr & type)
{
    DataTypePtr result = type;
    while (const auto * simple = typeid_cast<const DataTypeCustomSimpleAggregateFunction *>(result->getCustomName()))
        result = simple->getArgumentsDataTypes()[0];
    return result;
}

DataTypePtr removeSimpleAggregateFunction(const DataTypePtr & type, const DataTypePtr & from_type)
{
    DataTypePtr result = getSimpleAggregateFunctionStorageType(type);
    if (result != type && isBool(result) && !isSimpleAggregateFunctionOfBool(*type)
        && !(from_type && isStringOrFixedString(removeLowCardinalityAndNullable(from_type))))
        return make_intrusive<DataTypeUInt8>();
    return result;
}

bool isSimpleAggregateFunctionOfBool(const IDataType & type)
{
    const auto * simple = typeid_cast<const DataTypeCustomSimpleAggregateFunction *>(type.getCustomName());
    return simple && isBool(simple->getArgumentsDataTypes().front()) && isBool(simple->getFunction()->getResultType());
}

namespace
{

bool isSimpleAggregateFunctionAST(const IAST & ast)
{
    const auto * type = ast.as<ASTDataType>();
    return type && type->name == "SimpleAggregateFunction" && type->getArguments() && type->getArguments()->children.size() == 2;
}

/// The `SimpleAggregateFunction(f, T)` node of `Nullable(SimpleAggregateFunction(f, T))` or `LowCardinality(...)`.
ASTDataType * getWrappedSimpleAggregateFunction(const IAST & ast)
{
    const auto * wrapper = ast.as<ASTDataType>();
    if (!wrapper || (wrapper->name != "Nullable" && wrapper->name != "LowCardinality"))
        return nullptr;
    const auto arguments = wrapper->getArguments();
    if (!arguments || arguments->children.size() != 1)
        return nullptr;
    if (!isSimpleAggregateFunctionAST(*arguments->children[0]))
        return nullptr;
    return arguments->children[0]->as<ASTDataType>();
}

/// The name of a `Variant` alternative names its streams and orders its discriminators.
bool isVariantAST(const IAST & ast)
{
    const auto * type = ast.as<ASTDataType>();
    return type && type->name == "Variant";
}

bool hasWrappedSimpleAggregateFunction(const IAST & ast)
{
    if (getWrappedSimpleAggregateFunction(ast))
        return true;
    if (isVariantAST(ast))
        return false;
    for (const auto & child : ast.children)
        if (hasWrappedSimpleAggregateFunction(*child))
            return true;
    return false;
}

void moveWrappersIntoSimpleAggregateFunction(ASTPtr & ast)
{
    if (isVariantAST(*ast))
        return;

    for (auto & child : ast->children)
    {
        const ASTPtr old_child = child;
        moveWrappersIntoSimpleAggregateFunction(child);
        if (child == old_child)
            continue;

        /// These nodes also keep the type in a named member, which is what the type creators read
        /// (a typed path of `JSON`, an element of `Nested` or of a named `Tuple`).
        if (auto * typed_path = ast->as<ASTObjectTypedPathArgument>(); typed_path && typed_path->type == old_child)
            typed_path->type = child;
        else if (auto * name_type_pair = ast->as<ASTNameTypePair>(); name_type_pair && name_type_pair->type == old_child)
            name_type_pair->type = child;
    }

    if (auto * simple = getWrappedSimpleAggregateFunction(*ast))
    {
        ASTPtr * argument = &simple->getArguments()->children[1];
        while (isSimpleAggregateFunctionAST(**argument))
            argument = &(*argument)->as<ASTDataType &>().getArguments()->children[1];
        *argument = makeASTDataType(ast->as<ASTDataType &>().name, *argument);
        ASTPtr inner = ast->as<ASTDataType &>().getArguments()->children[0];
        ast = std::move(inner);
    }
}

}

bool isRewrittenStoredDataType(const String & name)
{
    if (!name.contains("SimpleAggregateFunction"))
        return false;

    ParserDataType parser;
    return hasWrappedSimpleAggregateFunction(
        *parseQuery(parser, name, 0, DataTypeFactory::data_type_max_parse_depth, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS));
}

ASTPtr getStoredDataTypeAST(const ASTPtr & ast)
{
    if (!hasWrappedSimpleAggregateFunction(*ast))
        return ast;

    ASTPtr rewritten = ast->clone();
    moveWrappersIntoSimpleAggregateFunction(rewritten);
    return rewritten;
}

DataTypePtr getStoredDataType(const ASTPtr & ast)
{
    return DataTypeFactory::instance().get(getStoredDataTypeAST(ast));
}

DataTypePtr getStoredDataType(const String & name)
{
    if (!name.contains("SimpleAggregateFunction"))
        return DataTypeFactory::instance().get(name);

    ParserDataType parser;
    return getStoredDataType(parseQuery(parser, name, 0, DataTypeFactory::data_type_max_parse_depth, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS));
}

DataTypePtr tryGetStoredDataType(const String & name)
{
    if (!name.contains("SimpleAggregateFunction"))
        return DataTypeFactory::instance().tryGet(name);

    ParserDataType parser;
    String error;
    const char * begin = name.data();
    ASTPtr ast = tryParseQuery(parser, begin, begin + name.size(), error, false, "data type", false,
        DBMS_DEFAULT_MAX_QUERY_SIZE, DataTypeFactory::data_type_max_parse_depth, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS, true);
    return ast ? DataTypeFactory::instance().tryGet(getStoredDataTypeAST(ast)) : nullptr;
}

bool hasSimpleAggregateFunction(const DataTypePtr & type)
{
    if (typeid_cast<const DataTypeCustomSimpleAggregateFunction *>(type->getCustomName()))
        return true;

    const auto * tuple = Nested::tryGetFlattenableTuple(type);
    if (!tuple)
        return false;

    for (const auto & element : tuple->getElements())
        if (hasSimpleAggregateFunction(element))
            return true;
    return false;
}

bool haveSameSimpleAggregateFunctions(const DataTypePtr & from, const DataTypePtr & to)
{
    const auto * from_simple = typeid_cast<const DataTypeCustomSimpleAggregateFunction *>(from->getCustomName());
    const auto * to_simple = typeid_cast<const DataTypeCustomSimpleAggregateFunction *>(to->getCustomName());
    if (from_simple && to_simple)
        return from_simple->getFunctionName() == to_simple->getFunctionName() && from_simple->getParameters() == to_simple->getParameters();

    /// A plain type on the other side is allowed, a tuple with aggregated elements is not.
    if (from_simple || to_simple)
        return !hasSimpleAggregateFunction(from_simple ? to : from);

    const auto * from_tuple = Nested::tryGetFlattenableTuple(from);
    const auto * to_tuple = Nested::tryGetFlattenableTuple(to);
    if (!from_tuple || !to_tuple)
        return true;

    const auto positions = tryGetTupleCastElementPositions(*from_tuple, *to_tuple);
    if (!positions)
        return true;

    for (size_t i = 0; i < positions->size(); ++i)
    {
        const auto & position = (*positions)[i];
        if (position && !haveSameSimpleAggregateFunctions(from_tuple->getElements()[*position], to_tuple->getElements()[i]))
            return false;
    }
    return true;
}

void registerDataTypeDomainSimpleAggregateFunction(DataTypeFactory & factory)
{
    factory.registerDataTypeCustom("SimpleAggregateFunction", create, DataTypeFactory::Case::Sensitive, Documentation{
            .description = R"DOCS_MD(
## Description {#description}

The `SimpleAggregateFunction` data type stores the intermediate state of an
aggregate function, but not its full state as the [`AggregateFunction`](/reference/data-types/aggregatefunction)
type does.

This optimization can be applied to functions for which the following property
holds:

> the result of applying a function `f` to a row set `S1 UNION ALL S2` can
be obtained by applying `f` to parts of the row set separately, and then again
applying `f` to the results: `f(S1 UNION ALL S2) = f(f(S1) UNION ALL f(S2))`.

This property guarantees that partial aggregation results are enough to compute
the combined one, so we do not have to store and process any extra data. For
example, the result of the `min` or `max` functions require no extra steps to
calculate the final result from the intermediate steps, whereas the `avg` function
requires keeping track of a sum and a count, which will be divided to get the
average in a final `Merge` step which combines the intermediate states.

Aggregate function values are commonly produced by calling an aggregate function
with the [`-SimpleState`](/reference/functions/aggregate-functions/combinators#-simplestate) combinator appended to the function name.

## Syntax {#syntax}

```sql
SimpleAggregateFunction(aggregate_function_name, types_of_arguments...)
```

**Parameters**

- `aggregate_function_name` - The name of an aggregate function.
- `Type` - Types of the aggregate function arguments.

## Supported functions {#supported-functions}

The following aggregate functions are supported:

- [`any`](/reference/functions/aggregate-functions/any)
- [`any_respect_nulls`](/reference/functions/aggregate-functions/any)
- [`anyLast`](/reference/functions/aggregate-functions/anyLast)
- [`anyLast_respect_nulls`](/reference/functions/aggregate-functions/anyLast)
- [`min`](/reference/functions/aggregate-functions/min)
- [`max`](/reference/functions/aggregate-functions/max)
- [`sum`](/reference/functions/aggregate-functions/sum)
- [`sumWithOverflow`](/reference/functions/aggregate-functions/sumWithOverflow)
- [`groupBitAnd`](/reference/functions/aggregate-functions/groupBitAnd)
- [`groupBitOr`](/reference/functions/aggregate-functions/groupBitOr)
- [`groupBitXor`](/reference/functions/aggregate-functions/groupBitXor)
- [`groupArrayArray`](/reference/functions/aggregate-functions/groupArrayArray)
- [`groupUniqArrayArray`](/reference/functions/aggregate-functions/groupUniqArray)
- [`groupUniqArrayArrayMap`](/reference/functions/aggregate-functions/combinators#-map)
- [`sumMap` (`sumMappedArrays`)](/reference/functions/aggregate-functions/sumMap)
- [`minMap` (`minMappedArrays`)](/reference/functions/aggregate-functions/minMap)
- [`maxMap` (`maxMappedArrays`)](/reference/functions/aggregate-functions/maxMap)
- [`timeSeriesGroupArray`](/reference/functions/aggregate-functions/timeSeriesGroupArray) (with a single argument of type `Array(Tuple(timestamp, value))` or of the type of the `histograms` column of a `TimeSeries` table)

<Note>
Values of the `SimpleAggregateFunction(func, Type)` have the same `Type`,
so unlike with the `AggregateFunction` type there is no need to apply
`-Merge`/`-State` combinators.

The `SimpleAggregateFunction` type has better performance than the `AggregateFunction`
for the same aggregate functions.

Like `AggregateFunction`, a `SimpleAggregateFunction` cannot be inside `Nullable` or `LowCardinality`. To store `NULL`
values, use a `Nullable` argument type, for example `SimpleAggregateFunction(sum, Nullable(UInt64))`.
</Note>

## Example {#example}

```sql
CREATE TABLE simple (id UInt64, val SimpleAggregateFunction(sum, Double)) ENGINE=AggregatingMergeTree ORDER BY id;
```

## Changing the type with `ALTER` {#changing-the-type-with-alter}

Since version 27.1, `ALTER TABLE ... MODIFY COLUMN` refuses to change the aggregate function of a `SimpleAggregateFunction` column or its parameters.
It also refuses a change between a `SimpleAggregateFunction` of a whole `Tuple` and a `Tuple` with `SimpleAggregateFunction` elements.
It fails with the `CANNOT_CONVERT_TYPE` error.
The stored values are results of the old function, so merges with the new function would return wrong results.

The following changes are allowed:

- A change of only the argument types, for example from `SimpleAggregateFunction(max, UInt32)` to `SimpleAggregateFunction(max, UInt64)`. The values are converted as for the plain type.
- A change to the plain type, for example from `SimpleAggregateFunction(sum, UInt64)` to `UInt64`, and back.

A change to the plain type and then to another function is accepted too, in two `ALTER` queries or in two `MODIFY COLUMN` commands of one query.
It does not recompute the stored values: they keep the results of the old function, and merges apply the new function to them.

`MODIFY COLUMN ... ADD ENUM VALUES` is refused for a `SimpleAggregateFunction` column, since the new type would be a plain `Enum`.
Use `MODIFY COLUMN` with the full new type instead, for example `SimpleAggregateFunction(min, Enum8('a' = 1, 'b' = 2, 'c' = 3))`.

## Moving partitions between tables {#moving-partitions-between-tables}

Since version 27.1, `ALTER TABLE ... ATTACH PARTITION ... FROM`, `REPLACE PARTITION ... FROM` and `MOVE PARTITION ... TO TABLE` refuse two tables whose `SimpleAggregateFunction` columns have different functions or parameters, also for a `Tuple` element.
They also refuse a `SimpleAggregateFunction` of a whole `Tuple` on one side and a `Tuple` with `SimpleAggregateFunction` elements on the other.
They fail with the `INCOMPATIBLE_COLUMNS` error, since merges in the destination table would apply its function to values aggregated by the function of the source table.
The same function, or a plain type of the same argument type on the other side, is allowed as before.

`ATTACH PART` and `ATTACH PARTITION` from the `detached` directory refuse a part whose `SimpleAggregateFunction` columns have other functions than the table, with the same error.
Such a part stays in `detached`.

This also refuses a part of the same table that was detached after the function changed, if no merge has rewritten the part since.
An `ALTER TABLE ... MODIFY COLUMN` of an earlier version changes the function this way, and so does a change through a plain type.
A transfer through a table with the plain type has the same result.
For example, `ATTACH PARTITION ... FROM` a `sum` table into a `UInt64` table and `MOVE PARTITION ... TO TABLE` a `max` table are both allowed.
The moved part still records `sum`.
To attach such a part, change the column to the plain type first.
`SYSTEM RESTORE REPLICA` still attaches all active parts of the table.

To copy the data of such a table, use `INSERT INTO ... SELECT`.

## Related Content {#related-content}

- Blog: [Using Aggregate Combinators in ClickHouse](https://clickhouse.com/blog/aggregate-functions-combinators-in-clickhouse-for-arrays-maps-and-states)
- [AggregateFunction](/reference/data-types/aggregatefunction) type.
)DOCS_MD",
            .syntax = "SimpleAggregateFunction(name, types...)",
            .examples = {},
            .related = {"AggregateFunction"},
        });
}

}
