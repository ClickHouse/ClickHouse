#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/Combinators/AggregateFunctionCombinatorFactory.h>
#include <AggregateFunctions/Combinators/AggregateFunctionMerge.h>
#include <AggregateFunctions/FactoryHelpers.h>

#include <Columns/ColumnAggregateFunction.h>
#include <DataTypes/DataTypeAggregateFunction.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

void AggregateFunctionMerge::add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const
{
    nested_func->merge(place, assert_cast<const ColumnAggregateFunction &>(*columns[0]).getData()[row_num], arena);
}

namespace
{

class AggregateFunctionCombinatorMerge final : public IAggregateFunctionCombinator
{
public:
    [[nodiscard]] String getName() const override { return "Merge"; }

    [[nodiscard]] bool transformsArgumentTypes() const override { return true; }

    [[nodiscard]] bool consumesStatesOfNestedFunction() const override { return true; }

    [[nodiscard]] DataTypes transformArguments(const DataTypes & arguments) const override
    {
        if (arguments.size() != 1)
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Incorrect number of arguments for aggregate function with {} suffix",
                getName());

        const DataTypePtr & argument = arguments[0];

        const DataTypeAggregateFunction * function = typeid_cast<const DataTypeAggregateFunction *>(argument.get());
        if (!function)
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of argument for aggregate function with {} suffix. It must be AggregateFunction(...)",
                argument->getName(),
                getName());

        return function->getArgumentsDataTypes();
    }

    [[nodiscard]] AggregateFunctionPtr transformAggregateFunction(
        const AggregateFunctionPtr & nested_function,
        const AggregateFunctionProperties &,
        const DataTypes & arguments,
        const Array & params) const override
    {
        const DataTypePtr & argument = arguments[0];

        const DataTypeAggregateFunction * function = typeid_cast<const DataTypeAggregateFunction *>(argument.get());
        if (!function)
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of argument for aggregate function with {} suffix. It must be AggregateFunction(...)",
                argument->getName(),
                getName());

        if (!nested_function->haveSameStateRepresentation(*function->getFunction()))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of argument for aggregate function with {} suffix. because it corresponds to different aggregate "
                "function: {} instead of {}",
                argument->getName(),
                getName(),
                function->getFunctionName(),
                nested_function->getName());

        return std::make_shared<AggregateFunctionMerge>(nested_function, argument, params);
    }
    };

/// The aggregate function `merge`: the nested function is the function of the argument type.
AggregateFunctionPtr createAggregateFunctionMerge(
    const std::string & name, const DataTypes & argument_types, const Array & parameters, const Settings *)
{
    assertNoParameters(name, parameters);
    assertUnary(name, argument_types);

    const DataTypePtr & argument = argument_types[0];
    const auto * state_type = typeid_cast<const DataTypeAggregateFunction *>(argument.get());
    if (!state_type)
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Illegal type {} of argument for aggregate function {}. It must be AggregateFunction(...)",
            argument->getName(),
            name);

    return std::make_shared<AggregateFunctionMerge>(
        state_type->getFunction(), argument, parameters, AggregateFunctionMerge::Kind::Function);
}

}

void registerAggregateFunctionCombinatorMerge(AggregateFunctionCombinatorFactory & factory);
void registerAggregateFunctionCombinatorMerge(AggregateFunctionCombinatorFactory & factory)
{
    factory.registerCombinator(std::make_shared<AggregateFunctionCombinatorMerge>(), Documentation{
        .description = "Applied as a suffix to an aggregate function name (e.g. `uniqMerge`), it merges intermediate aggregation states produced by the `State` combinator and returns the final result.",
        .syntax = "<aggregate_function>Merge",
        .related = {"State"}});
}

void registerAggregateFunctionMerge(AggregateFunctionFactory & factory);
void registerAggregateFunctionMerge(AggregateFunctionFactory & factory)
{
    FunctionDocumentation::Description description = R"(
Merges the intermediate states of an aggregate function and returns the final result of that aggregate function.

The aggregate function and its parameters are taken from the type of the argument, so there is no need to repeat them in the query,
as it is required by the [`-Merge`](/reference/functions/aggregate-functions/combinators#-merge) combinator:
for an argument of type `AggregateFunction(quantiles(0.5, 0.9), UInt64)`, `merge(state)` returns the same result as `quantilesMerge(0.5, 0.9)(state)`.

Combinators can be applied to the function: for example, `mergeIf(state, cond)` merges the states of the rows matching the condition,
and `mergeState(state)` returns the merged state instead of the final result.

<Note>
An aggregate function also merges the states of itself if a state is passed as its only argument: `sum(state)` is the same as `sumMerge(state)`.
See the setting [`implicit_merge_of_aggregate_function_states`](/reference/settings/session-settings#implicit_merge_of_aggregate_function_states).
</Note>
    )";
    FunctionDocumentation::Syntax syntax = "merge(state)";
    FunctionDocumentation::Arguments arguments = {
        {"state", "Intermediate state of an aggregate function, as returned by the [`-State`](/reference/functions/aggregate-functions/combinators#-state) combinator or stored in a table.", {"AggregateFunction"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the result of the aggregate function of the argument type, calculated from the merged states. The type is the result type of that aggregate function.", {"Any"}};
    FunctionDocumentation::Examples examples = {
    {
        "Merging states of different aggregate functions",
        R"(
SELECT merge(s), merge(q), toTypeName(s), toTypeName(q)
FROM
(
    SELECT sumState(number) AS s, quantilesExactState(0.5, 0.9)(number) AS q
    FROM numbers(100)
    GROUP BY number % 10
)
        )",
        R"(
┌─merge(s)─┬─merge(q)─┬─toTypeName(s)──────────────────┬─toTypeName(q)───────────────────────────────────────┐
│     4950 │ [50,90]  │ AggregateFunction(sum, UInt64) │ AggregateFunction(quantilesExact(0.5, 0.9), UInt64) │
└──────────┴──────────┴────────────────────────────────┴─────────────────────────────────────────────────────┘
        )"
    },
    {
        "Reading from an AggregatingMergeTree table",
        R"(
CREATE TABLE visits_agg (day Date, users AggregateFunction(uniq, UInt64), duration AggregateFunction(avg, UInt64))
ENGINE = AggregatingMergeTree ORDER BY day;

INSERT INTO visits_agg
SELECT toDate('2026-01-01') + number % 2 AS day, uniqState(intDiv(number, 10)), avgState(number)
FROM numbers(100)
GROUP BY day;

SELECT day, merge(users), merge(duration) FROM visits_agg GROUP BY day ORDER BY day;
        )",
        R"(
┌────────day─┬─merge(users)─┬─merge(duration)─┐
│ 2026-01-01 │           10 │              49 │
│ 2026-01-02 │           10 │              50 │
└────────────┴──────────────┴─────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    /// The properties of the nested function are unknown until the type of the argument is known, so they are the most restrictive ones:
    /// the states of functions like `groupArray` and `deltaSum` can be merged. These are the properties found by the name.
    /// If the argument is known, the function has the properties of the function of the states, as the function with
    /// the -Merge combinator has: see `AggregateFunctionFactory::get` and `AggregateFunctionFactory::tryGetProperties` with the arguments.
    AggregateFunctionProperties properties = { .is_order_dependent = true, .requires_ordered_rows_per_state = true };
    factory.registerFunction("merge", {createAggregateFunctionMerge, documentation, properties});
}

}
