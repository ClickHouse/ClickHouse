#include <Columns/IColumn.h>
#include <Columns/ColumnTuple.h>

#include <Common/typeid_cast.h>
#include <Common/assert_cast.h>
#include <Common/Exception.h>

#include <Core/Block.h>
#include <Storages/StorageValues.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/getLeastSupertype.h>

#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>

#include <Analyzer/ConstantNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>

#include <TableFunctions/TableFunctionFactory.h>
#include <Interpreters/parseColumnsListForTableFunction.h>

#include <Interpreters/convertColumnToType.h>
#include <Formats/FormatFactory.h>
#include <Core/ConstantValue.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/Context.h>
#include <TableFunctions/registerTableFunctions.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int TOO_FEW_ARGUMENTS_FOR_FUNCTION;
    extern const int CANNOT_EXTRACT_TABLE_STRUCTURE;
}

namespace
{

/** Evaluates the arguments of the table function, each of them is a row.
  *
  * The arguments come from the resolved query tree, where every row is already a constant, and a constant is converted
  * to AST as `_CAST(<literal>, '<type name>')` if it has a compound type (a row with several columns is a tuple)
  * or if it is a result of constant folding, see `ConstantNode::toASTImpl`. Evaluated as a generic constant expression,
  * such an argument takes a separate query analysis, which is about a hundred microseconds for every row,
  * so it took longer to analyze a table of ten thousand rows than to do anything else with it.
  *
  * Here such a cast is evaluated directly instead. It gives the same result as the generic evaluation, because it does
  * the same: the literal becomes a constant of the same type as in the query tree, and the same function is executed on it.
  */
class ArgumentsEvaluator
{
public:
    explicit ArgumentsEvaluator(ContextPtr context_)
        : context(std::move(context_))
    {
    }

    EvaluateConstantExpressionColumnResult evaluate(const ASTPtr & argument)
    {
        if (auto result = tryEvaluateCastOfLiteral(argument))
            return std::move(*result);

        return evaluateConstantExpressionAsColumn(argument, context);
    }

private:
    std::optional<EvaluateConstantExpressionColumnResult> tryEvaluateCastOfLiteral(const ASTPtr & argument)
    {
        const auto * function = argument->as<ASTFunction>();
        if (!function || function->name != "_CAST" || !function->arguments || function->arguments->children.size() != 2
            || function->parameters || function->isWindowFunction() || function->getNullsAction() != NullsAction::EMPTY)
            return {};

        const auto * value_literal = function->arguments->children[0]->as<ASTLiteral>();
        const auto * type_literal = function->arguments->children[1]->as<ASTLiteral>();
        if (!value_literal || !type_literal || type_literal->value.getType() != Field::Types::String)
            return {};

        const auto & type_name = type_literal->value.safeGet<String>();

        auto constant = buildConstantNodeFromLiteral(value_literal->value, context);
        const auto & value_type = constant->getResultType();
        auto value_type_name = value_type->getName();

        ColumnsWithTypeAndName cast_arguments{
            {constant->getColumn(), value_type, ""},
            {string_type->createColumnConst(1, type_name), string_type, ""}};

        /// The cast is executed even if the literal already has a type of this name, because the type of the result
        /// is the one that the function makes of the name, and it is not always the type of the literal: the type
        /// of the literal `4294967296` is `UInt64` with a note that the value fits `Int64`, which the common type
        /// of this type and of a signed one depends on (see `getLeastSupertype`), and the type of the cast is plain `UInt64`.
        ///
        /// Rows of a table mostly have the same types, so the function built for the previous row fits.
        if (!cast_function || type_name != cast_type_name || value_type_name != cast_value_type_name)
        {
            cast_function = FunctionFactory::instance().get("_CAST", context)->build(cast_arguments);
            cast_type_name = type_name;
            cast_value_type_name = std::move(value_type_name);
        }

        const auto & result_type = cast_function->getResultType();
        auto result_column = cast_function->execute(cast_arguments, result_type, 1, /*dry_run=*/ false);
        return ConstantValue(ConstantValue::wrapToColumnConst(result_column), result_type);
    }

    ContextPtr context;
    const DataTypePtr string_type = make_intrusive<DataTypeString>();

    FunctionBasePtr cast_function;
    String cast_type_name;
    String cast_value_type_name;
};

void parseAndInsertValues(
    MutableColumns & res_columns, const ASTs & args, const Block & sample_block, size_t start, bool tuple_arguments_are_rows, ContextPtr context)
{
    /// The query's format settings, so that a constant outside the window of a `DateTime64` / `Time64` column
    /// follows `date_time_overflow_behavior` exactly as the same constant does in `INSERT ... VALUES`.
    const FormatSettings format_settings = getFormatSettings(context);

    ArgumentsEvaluator evaluator(context);

    if (res_columns.size() == 1) /// Parsing arguments as single values
    {
        for (size_t i = start; i < args.size(); ++i)
        {
            const auto value = evaluator.evaluate(args[i]);
            ColumnPtr value_column = value.getColumn();
            DataTypePtr value_type = value.getType();

            /// The structure was inferred from the elements of the tuple (`getTypesFromArgument`), possibly with other settings.
            const auto * type_tuple = typeid_cast<const DataTypeTuple *>(value_type.get());
            if (tuple_arguments_are_rows && type_tuple)
            {
                if (type_tuple->getElements().size() != 1)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Values size should match with the number of columns");

                ColumnPtr full_tuple = value_column->convertToFullColumnIfConst();
                value_column = assert_cast<const ColumnTuple &>(*full_tuple).getColumnPtr(0);
                value_type = type_tuple->getElement(0);
            }

            ColumnPtr converted = convertColumnToTypeOrThrow(
                *value_column, value_type, sample_block.getByPosition(0).type, format_settings, /*convert_inexact_floats=*/true);
            res_columns[0]->insertRangeFrom(*converted, 0, 1);
        }
    }
    else /// Parsing arguments as Tuples
    {
        for (size_t i = start; i < args.size(); ++i)
        {
            const auto value = evaluator.evaluate(args[i]);
            const auto & value_column = value.getColumn();
            const auto & value_type = value.getType();

            const DataTypeTuple * type_tuple = typeid_cast<const DataTypeTuple *>(value_type.get());
            if (!type_tuple)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Table function VALUES requires all but the first argument (rows specification) to be either tuples or single values");

            const DataTypes & value_types_tuple = type_tuple->getElements();

            if (value_types_tuple.size() != sample_block.columns())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Values size should match with the number of columns");

            /// Convert each tuple element to the corresponding column's type independently (same
            /// per-element semantics as the previous `Field` path), without materializing a `Field`.
            const ColumnTuple & value_tuple = assert_cast<const ColumnTuple &>(value_column->getDataColumn());
            for (size_t j = 0; j < value_types_tuple.size(); ++j)
            {
                ColumnPtr converted = convertColumnToTypeOrThrow(
                    value_tuple.getColumn(j), value_types_tuple[j], sample_block.getByPosition(j).type, format_settings, /*convert_inexact_floats=*/true);
                res_columns[j]->insertRangeFrom(*converted, 0, 1);
            }
        }
    }
}

DataTypes getTypesFromArgument(const ASTPtr & arg, ArgumentsEvaluator & evaluator)
{
    const auto value_type = evaluator.evaluate(arg).getType();
    if (const DataTypeTuple * type_tuple = typeid_cast<const DataTypeTuple *>(value_type.get()))
        return type_tuple->getElements();

    return {value_type};
}

Block evaluateRows(const ColumnsDescription & structure, const ASTs & args, size_t start, bool tuple_arguments_are_rows, ContextPtr context)
{
    Block sample_block;
    for (const auto & name_type : structure.getOrdinary())
        sample_block.insert({ name_type.type->createColumn(), name_type.type, name_type.name });

    MutableColumns res_columns = sample_block.cloneEmptyColumns();
    parseAndInsertValues(res_columns, args, sample_block, start, tuple_arguments_are_rows, context);
    return sample_block.cloneWithColumns(std::move(res_columns));
}

/* values(structure, values...) - creates a temporary storage filling columns with values
 * values is case-insensitive table function.
 *
 * When interpret_first_argument_as_structure is true (default), the first string argument
 * may be interpreted as a column schema definition (e.g. 'x UInt8, y String').
 * When false (used by SQL standard VALUES clause rewrite), the first argument is always
 * treated as row data, never as a schema.
 */
template <bool interpret_first_argument_as_structure>
class TableFunctionValues : public ITableFunction
{
public:
    static constexpr auto name = interpret_first_argument_as_structure ? "values" : "SQLStandardValues";
    std::string getName() const override { return name; }
    bool hasStaticStructure() const override { return true; }
private:
    StoragePtr executeImpl(const ASTPtr & ast_function, ContextPtr context, const std::string & table_name, ColumnsDescription cached_columns, bool is_insert_query) const override;
    const char * getStorageEngineName() const override
    {
        /// It'd be StorageValues but it's not registered as a table engine
        return "";
    }

    ColumnsDescription getActualTableStructure(ContextPtr context, bool is_insert_query) const override;
    void parseArguments(const ASTPtr & ast_function, ContextPtr context) override;

    ColumnsDescription structure;
    Block data;
};

template <bool interpret_first_argument_as_structure>
void TableFunctionValues<interpret_first_argument_as_structure>::parseArguments(const ASTPtr & ast_function, ContextPtr context)
{
    ASTs & args_func = ast_function->children;

    if (args_func.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table function '{}' must have arguments", getName());

    ASTs & args = args_func.at(0)->children;

    if (args.empty())
        throw Exception(ErrorCodes::TOO_FEW_ARGUMENTS_FOR_FUNCTION, "Table function '{}' requires at least 1 argument", getName());

    /// A stored definition was validated on creation, do not apply the settings of the attaching query to it: neither to the types
    /// in its structure nor to the expressions in it (the defaults of the structure, the values that the types are inferred from).
    ContextPtr types_context = arguments_from_stored_definition ? createContextForStoredDefinition(context) : context;

    if constexpr (interpret_first_argument_as_structure)
    {
        const auto & literal = args[0]->as<const ASTLiteral>();
        String value;
        String error;
        if (args.size() > 1 && literal && literal->value.tryGet(value) && tryParseColumnsListFromString(value, structure, types_context, error))
        {
            data = evaluateRows(structure, args, 1, /*tuple_arguments_are_rows=*/ false, getContextToEvaluateArguments(types_context));
            return;
        }
    }

    ArgumentsEvaluator evaluator(types_context);
    DataTypes data_types = getTypesFromArgument(args[0], evaluator);
    for (size_t i = 1; i < args.size(); ++i)
    {
        auto arg_types = getTypesFromArgument(args[i], evaluator);
        if (data_types.size() != arg_types.size())
            throw Exception(
                ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE,
                "Cannot determine a common structure for {} function arguments: the amount of columns is different for different arguments",
                getName());
        for (size_t j = 0; j != arg_types.size(); ++j)
            data_types[j] = getLeastSupertype(DataTypes{data_types[j], arg_types[j]});
    }

    NamesAndTypesList names_and_types;
    for (size_t i = 0; i != data_types.size(); ++i)
        names_and_types.emplace_back("c" + std::to_string(i + 1), data_types[i]);
    structure = ColumnsDescription(names_and_types);
    data = evaluateRows(structure, args, 0, /*tuple_arguments_are_rows=*/ true, getContextToEvaluateArguments(types_context));
}

template <bool interpret_first_argument_as_structure>
ColumnsDescription TableFunctionValues<interpret_first_argument_as_structure>::getActualTableStructure(ContextPtr /*context*/, bool /*is_insert_query*/) const
{
    return structure;
}

template <bool interpret_first_argument_as_structure>
StoragePtr TableFunctionValues<interpret_first_argument_as_structure>::executeImpl(const ASTPtr & /*ast_function*/, ContextPtr /*context*/, const std::string & table_name, ColumnsDescription /*cached_columns*/, bool /*is_insert_query*/) const
{
    auto res = std::make_shared<StorageValues>(StorageID(getDatabaseName(), table_name), structure, data);
    res->startup();
    return res;
}

}

void registerTableFunctionValues(TableFunctionFactory & factory)
{
    factory.registerFunction<TableFunctionValues<true>>({.description = R"DOCS_MD(
The `Values` table function allows you to create temporary storage which fills 
columns with values. It is useful for quick testing or generating sample data.

<Note>
Values is a case-insensitive function. I.e. `VALUES` or `values` are both valid.
</Note>

## Syntax {#syntax}

The basic syntax of the `VALUES` table function is:

```sql
VALUES([structure,] values...)
```

It is commonly used as:

```sql
VALUES(
    ['column1_name Type1, column2_name Type2, ...'],
    (value1_row1, value2_row1, ...),
    (value1_row2, value2_row2, ...),
    ...
)
```

## Arguments {#arguments}

- `column1_name Type1, ...` (optional). [String](/reference/data-types/string) 
  specifying the column names and types. If this argument is omitted columns will
  be named as `c1`, `c2`, etc.
- `(value1_row1, value2_row1)`. [Tuples](/reference/data-types/tuple) 
   containing values of any type.

<Note>
Comma separated tuples can be replaced by single values as well. In this case
each value is taken to be a new row. See the [examples](#examples) section for
details.
</Note>

## Returned value {#returned-value}

- Returns a temporary table containing the provided values.

## Examples {#examples}

```sql title="Query"
SELECT *
FROM VALUES(
    'person String, place String',
    ('Noah', 'Paris'),
    ('Emma', 'Tokyo'),
    ('Liam', 'Sydney'),
    ('Olivia', 'Berlin'),
    ('Ilya', 'London'),
    ('Sophia', 'London'),
    ('Jackson', 'Madrid'),
    ('Alexey', 'Amsterdam'),
    ('Mason', 'Venice'),
    ('Isabella', 'Prague')
)
```

```response title="Response"
    ┌─person───┬─place─────┐
 1. │ Noah     │ Paris     │
 2. │ Emma     │ Tokyo     │
 3. │ Liam     │ Sydney    │
 4. │ Olivia   │ Berlin    │
 5. │ Ilya     │ London    │
 6. │ Sophia   │ London    │
 7. │ Jackson  │ Madrid    │
 8. │ Alexey   │ Amsterdam │
 9. │ Mason    │ Venice    │
10. │ Isabella │ Prague    │
    └──────────┴───────────┘
```

`VALUES` can also be used with single values rather than tuples. For example:

```sql title="Query"
SELECT *
FROM VALUES(
    'person String',
    'Noah',
    'Emma',
    'Liam',
    'Olivia',
    'Ilya',
    'Sophia',
    'Jackson',
    'Alexey',
    'Mason',
    'Isabella'
)
```

```response title="Response"
    ┌─person───┐
 1. │ Noah     │
 2. │ Emma     │
 3. │ Liam     │
 4. │ Olivia   │
 5. │ Ilya     │
 6. │ Sophia   │
 7. │ Jackson  │
 8. │ Alexey   │
 9. │ Mason    │
10. │ Isabella │
    └──────────┘
```

Or without providing a row specification (`'column1_name Type1, column2_name Type2, ...'`
in the [syntax](#syntax)), in which case the columns are automatically named. 

For example:

```sql title="Query"
-- tuples as values
SELECT *
FROM VALUES(
    ('Noah', 'Paris'),
    ('Emma', 'Tokyo'),
    ('Liam', 'Sydney'),
    ('Olivia', 'Berlin'),
    ('Ilya', 'London'),
    ('Sophia', 'London'),
    ('Jackson', 'Madrid'),
    ('Alexey', 'Amsterdam'),
    ('Mason', 'Venice'),
    ('Isabella', 'Prague')
)
```

```response title="Response"
    ┌─c1───────┬─c2────────┐
 1. │ Noah     │ Paris     │
 2. │ Emma     │ Tokyo     │
 3. │ Liam     │ Sydney    │
 4. │ Olivia   │ Berlin    │
 5. │ Ilya     │ London    │
 6. │ Sophia   │ London    │
 7. │ Jackson  │ Madrid    │
 8. │ Alexey   │ Amsterdam │
 9. │ Mason    │ Venice    │
10. │ Isabella │ Prague    │
    └──────────┴───────────┘
```   

```sql title="Query"
-- single values
SELECT *
FROM VALUES(
    'Noah',
    'Emma',
    'Liam',
    'Olivia',
    'Ilya',
    'Sophia',
    'Jackson',
    'Alexey',
    'Mason',
    'Isabella'
)
```

```response title="Response"
    ┌─c1───────┐
 1. │ Noah     │
 2. │ Emma     │
 3. │ Liam     │
 4. │ Olivia   │
 5. │ Ilya     │
 6. │ Sophia   │
 7. │ Jackson  │
 8. │ Alexey   │
 9. │ Mason    │
10. │ Isabella │
    └──────────┘
```

## SQL Standard VALUES Clause {#sql-standard-values-clause}

From version 26.3, ClickHouse also supports the SQL standard `VALUES` clause as a table expression
in `FROM`, as used in PostgreSQL, MySQL, DuckDB, and SQL Server. This syntax is
rewritten internally to use the `values` table function described above.

```sql title="Query"
SELECT * FROM (VALUES (1, 'a'), (2, 'b'), (3, 'c')) AS t(id, val);
```

```response title="Response"
┌─id─┬─val─┐
│  1 │ a   │
│  2 │ b   │
│  3 │ c   │
└────┴─────┘
```

It can be used in CTEs:

```sql title="Query"
WITH cte AS (SELECT * FROM (VALUES (1, 'one'), (2, 'two')) AS t(id, name))
SELECT * FROM cte;
```

And in JOINs:

```sql title="Query"
SELECT t1.id, t1.val, t2.val2
FROM (VALUES (1, 'a'), (2, 'b')) AS t1(id, val)
JOIN (VALUES (1, 'x'), (2, 'y')) AS t2(id, val2) ON t1.id = t2.id;
```

<Note>
Column aliases after `AS t(col1, col2, ...)` follow the standard SQL syntax for
naming columns of derived tables. If omitted, columns are named `c1`, `c2`, etc.
</Note>

## See also {#see-also}

- [Values format](/reference/formats/Values)
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction}, SecretArgumentsSpec{}, {.allow_readonly = true}, TableFunctionFactory::Case::Insensitive);
    factory.registerFunction<TableFunctionValues<false>>({.description = R"(
Internal table function used to implement SQL standard VALUES clause syntax.
Created automatically by the parser when it encounters (VALUES (row1), (row2), ...) in a FROM clause.
)", .category = FunctionDocumentation::Category::Internal}, SecretArgumentsSpec{}, {.allow_readonly = true});
}

}
