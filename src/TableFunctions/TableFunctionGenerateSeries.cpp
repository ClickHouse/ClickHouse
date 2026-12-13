#include <Columns/IColumn.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/convertColumnToType.h>
#include <Core/ConstantValue.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTFunction.h>
#include <Storages/System/StorageSystemNumbers.h>
#include <TableFunctions/ITableFunction.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <Common/FieldVisitorToString.h>
#include <Common/typeid_cast.h>
#include <TableFunctions/registerTableFunctions.h>
#include <base/arithmeticOverflow.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int BAD_ARGUMENTS;
}

namespace
{

constexpr std::array<const char *, 2> names = {"generate_series", "generateSeries"};

struct StepWithSign
{
    UInt64 abs_value;
    bool negative;
};

template <size_t alias_num>
class TableFunctionGenerateSeries : public ITableFunction
{
public:
    static_assert(alias_num < names.size());
    static constexpr auto name = names[alias_num];
    std::string getName() const override { return name; }
    bool hasStaticStructure() const override { return true; }

    /// The arguments are evaluated in `executeImpl`.
    void evaluateArgumentsOfTableDefinition(ASTFunction & ast_function, const ContextPtr & context) const override
    {
        if (ast_function.arguments)
            evaluateConstantArguments(ast_function.arguments->children, context);
    }

private:
    StoragePtr executeImpl(
        const ASTPtr & ast_function,
        ContextPtr context,
        const std::string & table_name,
        ColumnsDescription cached_columns,
        bool is_insert_query) const override;
    const char * getStorageEngineName() const override
    {
        /// No underlying storage engine
        return "";
    }

    UInt64 evaluateArgument(ContextPtr context, ASTPtr & argument) const;
    StepWithSign parseStep(ContextPtr context, ASTPtr & argument) const;

    ColumnsDescription getActualTableStructure(ContextPtr context, bool is_insert_query) const override;
};

template <size_t alias_num>
ColumnsDescription TableFunctionGenerateSeries<alias_num>::getActualTableStructure(ContextPtr /*context*/, bool /*is_insert_query*/) const
{
    /// NOTE: https://bugs.llvm.org/show_bug.cgi?id=47418
    return ColumnsDescription{{{"generate_series", make_intrusive<DataTypeUInt64>()}}};
}

template <size_t alias_num>
StoragePtr TableFunctionGenerateSeries<alias_num>::executeImpl(
    const ASTPtr & ast_function,
    ContextPtr context,
    const std::string & table_name,
    ColumnsDescription /*cached_columns*/,
    bool /*is_insert_query*/) const
{
    if (const auto * function = ast_function->as<ASTFunction>())
    {
        auto arguments = function->arguments->children;

        if (arguments.size() != 2 && arguments.size() != 3)
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Table function '{}' requires 'length' or 'offset, length'.", getName());

        UInt64 start = evaluateArgument(context, arguments[0]);
        UInt64 stop = evaluateArgument(context, arguments[1]);
        StepWithSign step = (arguments.size() == 3) ? parseStep(context, arguments[2]) : StepWithSign{1, false};

        StorageID storage_id(getDatabaseName(), table_name);

        /// Check whether the series direction matches the step sign.
        /// Otherwise, nothing to generate.
        bool empty = step.negative ? (start < stop) : (start > stop);

        /// Domain window size: the number of consecutive integers between start and stop (inclusive).
        /// Stored as UInt128 so that `generate_series(0, UInt64_MAX)` (domain size = 2^64) is representable.
        UInt128 domain_size = empty ? UInt128(0) : (step.negative ? UInt128(start - stop) + 1 : UInt128(stop - start) + 1);

        /// Guard against generating more values than can be represented in UInt64.
        if (!empty)
        {
            UInt128 count = (domain_size + step.abs_value - 1) / step.abs_value;
            if (count > std::numeric_limits<UInt64>::max())
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Table function '{}' would generate more values than can be represented in UInt64",
                    getName());
        }

        auto res = std::make_shared<StorageSystemNumbers>(
            storage_id, false, std::string{"generate_series"}, domain_size, start, step.abs_value, step.negative);
        res->startup();
        return res;
    }
    throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Table function '{}' requires 'limit' or 'offset, limit'.", getName());
}

template <size_t alias_num>
UInt64 TableFunctionGenerateSeries<alias_num>::evaluateArgument(ContextPtr context, ASTPtr & argument) const
{
    const auto constant = evaluateConstantExpressionAsColumn(argument, context);
    const auto & column = constant.getColumn();
    const auto & type = constant.getType();

    if (!isNativeNumber(type))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} expression, must be numeric type", type->getName());

    ColumnPtr converted = convertColumnToTypeOrNull(*column, type, make_intrusive<DataTypeUInt64>());
    if (!converted)
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "The value {} is not representable as UInt64",
            applyVisitor(FieldVisitorToString(), (*column)[0]));

    return converted->getUInt(0);
}

/// Parse the step argument, detecting whether it's negative.
/// Try Int64 first: if it succeeds and the value is negative, we have a descending series.
/// If the value doesn't fit into Int64 (e.g. a large UInt64), fall back to UInt64.
template <size_t alias_num>
StepWithSign TableFunctionGenerateSeries<alias_num>::parseStep(ContextPtr context, ASTPtr & argument) const
{
    const auto constant = evaluateConstantExpressionAsColumn(argument, context);
    const auto & column = constant.getColumn();
    const auto & type = constant.getType();

    if (!isNativeNumber(type))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} expression, must be numeric type", type->getName());

    /// Try converting to Int64 first to detect negative values.
    ColumnPtr as_signed = convertColumnToTypeOrNull(*column, type, make_intrusive<DataTypeInt64>());
    if (as_signed)
    {
        Int64 step_val = as_signed->getInt(0);
        if (step_val == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function '{}' requires step to be a non-zero number", getName());

        if (step_val < 0)
        {
            /// Avoid signed overflow during conversion (e.g. -INT64_MIN overflows Int64).
            /// Instead, cast to UInt64 first (preserving the bit pattern), then negate in
            /// unsigned arithmetic where overflow is well-defined.
            return {common::negateIgnoreOverflow(static_cast<UInt64>(step_val)), true};
        }
        return {static_cast<UInt64>(step_val), false};
    }

    /// Value too large for Int64 — must be a large positive UInt64.
    ColumnPtr as_unsigned = convertColumnToTypeOrNull(*column, type, make_intrusive<DataTypeUInt64>());
    if (!as_unsigned)
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "The value {} is not representable as UInt64",
            applyVisitor(FieldVisitorToString(), (*column)[0]));

    UInt64 abs_step = as_unsigned->getUInt(0);
    if (abs_step == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function '{}' requires step to be a non-zero number", getName());

    return {abs_step, false};
}

}

void registerTableFunctionGenerateSeries(TableFunctionFactory & factory)
{
    factory.registerFunction<TableFunctionGenerateSeries<0>>({.description = R"DOC(Returns a table with a single 'generate_series' column of integers from a start value to a stop value inclusive; an optional third argument sets the step (default 1). Same as generateSeries.)DOC", .category = FunctionDocumentation::Category::TableFunction}, SecretArgumentsSpec{}, {.allow_readonly = true});
    factory.registerFunction<TableFunctionGenerateSeries<1>>({.description = R"DOCS_MD(
Alias: `generateSeries`

## Syntax {#syntax}

Returns a table with the single 'generate_series' column (`UInt64`) that contains integers from start to stop inclusively:

```sql
generate_series(START, STOP)
```

Returns a table with the single 'generate_series' column (`UInt64`) that contains integers from start to stop inclusively with spacing between values given by `STEP`:

```sql
generate_series(START, STOP, STEP)
```

`STEP` can be negative, in which case the series is generated in descending order from `START` down to `STOP`. If `STEP` is negative and `START < STOP`, the result is empty.

## Examples {#examples}

The following queries return tables with the same content but different column names:

```sql
SELECT * FROM numbers(10, 5);
```

```response
┌─number─┐
│     10 │
│     11 │
│     12 │
│     13 │
│     14 │
└────────┘
```

```sql
SELECT * FROM generate_series(10, 14);
```

```response
┌─generate_series─┐
│              10 │
│              11 │
│              12 │
│              13 │
│              14 │
└─────────────────┘
```

And the following queries return tables with the same content but different column names (but the second option is more efficient):

```sql
SELECT * FROM numbers(10, 11) WHERE number % 3 == (10 % 3);
```

```response
┌─number─┐
│     10 │
│     13 │
│     16 │
│     19 │
└────────┘
```

```sql
SELECT * FROM generate_series(10, 20, 3);
```

```response
┌─generate_series─┐
│              10 │
│              13 │
│              16 │
│              19 │
└─────────────────┘
```

Generate a descending series:

```sql
SELECT * FROM generate_series(9, 0, -1);
```

```response
┌─generate_series─┐
│               9 │
│               8 │
│               7 │
│               6 │
│               5 │
│               4 │
│               3 │
│               2 │
│               1 │
│               0 │
└─────────────────┘
```
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction}, SecretArgumentsSpec{}, {.allow_readonly = true});
}

}
