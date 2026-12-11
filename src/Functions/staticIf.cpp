#include <Columns/ColumnConst.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/IDataType.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
}

namespace
{

/** staticIf(condition, then, else) - a choice between two expressions that is made during the analysis of the query.
  *
  * In a query, the analyzer replaces the function by the chosen argument and does not analyze the other one
  * (see `QueryAnalyzer::resolveFunction`), so this implementation is not reached from there.
  * It serves the expressions that are built in other ways, such as the expressions of a table definition.
  * There both arguments have to be valid, and the chosen one is returned as is, with its own type.
  */
class FunctionStaticIf final : public IFunction
{
public:
    static constexpr auto name = "staticIf";

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionStaticIf>(); }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 3; }

    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForNothing() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForSparseColumns() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForReplicatedColumns() const override { return false; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        return arguments[chosenArgument(arguments)].type;
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t /*input_rows_count*/) const override
    {
        return arguments[chosenArgument(arguments)].column;
    }

private:
    /// The same reading of the condition as in the analyzer: a constant `UInt8` or `Bool`, and `NULL` is false.
    static size_t chosenArgument(const ColumnsWithTypeAndName & arguments)
    {
        const auto & condition = arguments[0];
        const auto condition_type = removeNullable(removeLowCardinality(condition.type));
        const WhichDataType which_condition_type(condition_type);

        if (!condition.column || !isColumnConst(*condition.column) || (!which_condition_type.isUInt8() && !which_condition_type.isNothing()))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                "The first argument of function '{}' must be a constant expression of type UInt8, Bool, or NULL. Actual type {}",
                name, condition.type->getName());

        const Field value = (*condition.column)[0];
        return !value.isNull() && value.safeGet<UInt8>() > 0 ? 1 : 2;
    }
};

}

REGISTER_FUNCTION(StaticIf)
{
    FunctionDocumentation::Description description = R"(
Chooses one of two expressions during the analysis of the query, by a constant condition.

The function is replaced by the chosen expression, and the other expression is not analyzed.
The other expression can be invalid for the types at hand: it can compare a `String` with a number or refer to a column that does not exist.
The chosen expression is the same as if it was written alone.
It keeps its own type, as the types of the two expressions are not unified.
It is visible to the analysis of the primary key and of the other indexes.
If both expressions are aggregate functions, only the chosen one is calculated.

This is different from the function [`if`](/reference/functions/regular-functions/conditional-functions#if) with a constant condition,
which is replaced by one of its branches only if the other branch is invalid, and otherwise calculates the common type of the branches.

The condition is evaluated every time the query is analyzed.
If the query is analyzed without execution, to find the structure of a view or of a table created by `CREATE TABLE ... AS SELECT`,
its scalar subqueries and `EXISTS` are not executed, and the condition could depend on a result that is not known.
So the function cannot be used along with a scalar subquery or `EXISTS` in such a query: it is an exception.
A query that is executed has no such restriction.

A view keeps the structure that its query had when the view was created, and its query is analyzed again by every `SELECT` from it.
`CREATE TABLE ... AS SELECT` also analyzes its query once more to execute it.
If the condition gives another value there, the other expression is chosen, and its result is converted to the structure that was found before,
as for any expression whose type depends on a constant.
It can happen if the condition is calculated by a function that is not deterministic, such as `now` or `randConstant`,
or, in a view, if it depends on what has changed since the view was created: a setting, or the columns of a table that `hasColumnInTable` checks.

The function is useful in a query that is generated for a table with unknown column types,
in combination with functions like [`toTypeName`](/reference/functions/regular-functions/other-functions#toTypeName)
or [`hasColumnInTable`](/reference/functions/regular-functions/other-functions#hasColumnInTable).
    )";
    FunctionDocumentation::Syntax syntax = "staticIf(condition, then, else)";
    FunctionDocumentation::Arguments arguments = {
        {"condition", "The condition. A constant expression. `NULL` is the same as `0`.", {"const UInt8", "const Bool", "const Nullable(UInt8)", "const Nullable(Bool)"}},
        {"then", "The expression to choose if the condition is true.", {"Any"}},
        {"else", "The expression to choose if the condition is false or `NULL`.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the value of the chosen expression, with its type.", {"Any"}};
    FunctionDocumentation::Examples examples = {
    {
        "A comparison that depends on the type of a column",
        R"(
SELECT number, staticIf(toTypeName(number) = 'String', number = '2', number = 2) AS found FROM numbers(3)
        )",
        R"(
┌─number─┬─found─┐
│      0 │     0 │
│      1 │     0 │
│      2 │     1 │
└────────┴───────┘
        )"
    },
    {
        "The types of the expressions are not unified",
        R"(
SELECT staticIf(1, 1, 'text') AS a, toTypeName(a), staticIf(0, 1, 'text') AS b, toTypeName(b)
        )",
        R"(
┌─a─┬─toTypeName(a)─┬─b────┬─toTypeName(b)─┐
│ 1 │ UInt8         │ text │ String        │
└───┴───────────────┴──────┴───────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Conditional;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionStaticIf>(documentation);
}

}
