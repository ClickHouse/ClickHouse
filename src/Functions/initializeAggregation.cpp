#include <Common/SipHash.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Functions/IFunction.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnAggregateFunction.h>
#include <Columns/IColumn.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/Combinators/AggregateFunctionState.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/parseAggregateFunctionParameters.h>
#include <Common/Arena.h>
#include <Common/VectorWithMemoryTracking.h>

#include <Common/scope_guard_safe.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool cast_fixed_string_to_string_strip_trailing_zeros;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int BAD_ARGUMENTS;
}

namespace
{

class FunctionInitializeAggregation final : public IFunction
{
public:
    static constexpr auto name = "initializeAggregation";

    explicit FunctionInitializeAggregation(AggregateFunctionPtr aggregate_function_)
        : aggregate_function(std::move(aggregate_function_)) {}

    [[nodiscard]] String getName() const override { return name; }

    /// The parameters of the aggregate are evaluated from the constant name in the scope that parsed it, and the
    /// aggregate may capture settings that change its result, see `updateHashOfAggregateFunctionWithParameters`.
    void updateHash(SipHash & hash) const override { updateHashOfAggregateFunctionWithParameters(hash, *aggregate_function); }

    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return aggregate_function->isDeterministic(); }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0}; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & /*arguments*/) const override
    {
        return aggregate_function->getResultType();
    }

    [[nodiscard]] bool isDeterministic() const override { return aggregate_function->isDeterministic(); }
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return aggregate_function->isDeterministic(); }
    [[nodiscard]] bool isSuitableForConstantFolding() const override { return aggregate_function->isDeterministic(); }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        const IAggregateFunction & agg_func = *aggregate_function;
        std::unique_ptr<Arena> arena = std::make_unique<Arena>();

        const size_t num_arguments_columns = arguments.size() - 1;

        VectorWithMemoryTracking<ColumnPtr> materialized_columns(num_arguments_columns);
        VectorWithMemoryTracking<const IColumn *> aggregate_arguments_vec(num_arguments_columns);

        for (size_t i = 0; i < num_arguments_columns; ++i)
        {
            const IColumn * col = arguments[i + 1].column.get();
            materialized_columns.emplace_back(col->convertToFullColumnIfConst());
            aggregate_arguments_vec[i] = &(*materialized_columns.back());
        }

        const IColumn ** aggregate_arguments = aggregate_arguments_vec.data();

        MutableColumnPtr result_holder = result_type->createColumn();
        IColumn & res_col = *result_holder;

        /// The states of the `-State` combinator itself are created in the arena of the result column and moved into it,
        /// if the arena holds nothing else than the states.
        const bool move_states = typeid_cast<const AggregateFunctionState *>(&agg_func) && !agg_func.allocatesMemoryInArena();
        auto * column_of_states = move_states ? &assert_cast<ColumnAggregateFunction &>(res_col) : nullptr;
        Arena * states_arena = column_of_states ? &column_of_states->createOrGetArena() : arena.get();

        PODArray<AggregateDataPtr> places(input_rows_count);
        size_t size_of_data = 0;
        size_t align_of_data = 0;
        if (input_rows_count != 0)
        {
            size_of_data = agg_func.sizeOfData();
            align_of_data = agg_func.alignOfData();
        }
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            try
            {
                places[i] = states_arena->alignedAlloc(size_of_data, align_of_data);
                agg_func.create(places[i]);
            }
            catch (...)
            {
                for (size_t j = 0; j < i; ++j)
                    agg_func.destroy(places[j]);
                throw;
            }
        }

        bool destroy_states = !agg_func.hasTrivialDestructor();
        SCOPE_EXIT_MEMORY_SAFE({
            if (destroy_states)
            {
                for (size_t i = 0; i < input_rows_count; ++i)
                    agg_func.destroy(places[i]);
            }
        });

        {
            const auto * that = &agg_func;
            /// Unnest consecutive trailing -State combinators
            while (const auto * func = typeid_cast<const AggregateFunctionState *>(that))
                that = func->getNestedFunction().get();
            that->addBatch(0, input_rows_count, places.data(), 0, aggregate_arguments, states_arena);
        }

        if (column_of_states)
        {
            /// `insertResultIntoBatch` destroys the states that it did not move, also on exception.
            destroy_states = false;
            agg_func.insertResultIntoBatch(0, input_rows_count, places.data(), 0, res_col, states_arena);
        }
        else if (agg_func.isState())
        {
            /// We should use insertMergeResultInto to insert result into ColumnAggregateFunction
            /// correctly if result contains AggregateFunction's states
            for (size_t i = 0; i < input_rows_count; ++i)
                agg_func.insertMergeResultInto(places[i], res_col, arena.get());
        }
        else
        {
            for (size_t i = 0; i < input_rows_count; ++i)
                agg_func.insertResultInto(places[i], res_col, arena.get());
        }

        return result_holder;
    }

private:
    AggregateFunctionPtr aggregate_function;
};


class FunctionInitializeAggregationOverloadResolver final : public IFunctionOverloadResolver, private WithContext
{
public:
    static constexpr auto name = "initializeAggregation";
    static FunctionOverloadResolverPtr create(ContextPtr context_) { return std::make_unique<FunctionInitializeAggregationOverloadResolver>(context_); }
    explicit FunctionInitializeAggregationOverloadResolver(ContextPtr context_)
        : WithContext(context_)
        , cast_fixed_string_to_string_strip_trailing_zeros(AggregateFunctionFactory::getCastFixedStringToStringStripTrailingZeros())
        , parameters_cast_fixed_string_to_string_strip_trailing_zeros(
              context_ && context_->getSettingsRef()[Setting::cast_fixed_string_to_string_strip_trailing_zeros])
    {
    }

    /// The adaptors for `Dynamic` and `Variant` arguments hash the resolver rather than the built function, see
    /// `IFunctionOverloadResolver::updateHash`. The aggregate built from it captures the conversion mode of
    /// `FixedString` to `String`, see `IAggregateFunction::updateHash`. Hash the mode the aggregate is created with,
    /// which is not the one of the scope of this function if a subquery overrides the setting. Also hash the mode
    /// of the scope of this function: the parameters of the aggregate are evaluated from its constant name in this
    /// scope, e.g. the delimiter `toString(toFixedString('x', 2))` of `groupConcat`.
    void updateHash(SipHash & hash) const override
    {
        hash.update(cast_fixed_string_to_string_strip_trailing_zeros);
        hash.update(parameters_cast_fixed_string_to_string_strip_trailing_zeros);
    }

    String getName() const override { return name; }
    bool isVariadic() const override { return true; }
    size_t getNumberOfArguments() const override { return 0; }
    bool useDefaultImplementationForNulls() const override { return false; }
    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0}; }

    /// Documentation-only — the result type is the aggregate function's result
    /// type, derived dynamically from the const-string first argument and the
    /// trailing data-column types. The DSL doesn't resolve aggregate functions,
    /// so the override below is authoritative.
    String getSignatureString() const override
    {
        return "(const String, Any, ...) -> Any";
    }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        if (arguments.size() < 2)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function {} requires at least 2 arguments", getName());

        auto aggregate_function = resolveAggregateFunction(arguments);
        return aggregate_function->getResultType();
    }

    FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & return_type) const override
    {
        /// buildImpl receives original arguments which may still have LowCardinality wrappers.
        /// Strip them so that the aggregate function is resolved with the same types that
        /// executeImpl will see (the framework strips LC before calling executeImpl).
        /// useDefaultImplementationForNulls() is false, so Nullable stays as-is — matching
        /// what both getReturnTypeImpl and executeImpl see.
        ColumnsWithTypeAndName args = arguments;
        for (auto & arg : args)
        {
            arg.type = recursiveRemoveLowCardinality(arg.type);
            arg.column = recursiveRemoveLowCardinality(arg.column);
        }
        auto aggregate_function = resolveAggregateFunction(args);
        auto function = std::make_shared<FunctionInitializeAggregation>(std::move(aggregate_function));

        DataTypes data_types(arguments.size());
        for (size_t i = 0; i < arguments.size(); ++i)
            data_types[i] = arguments[i].type;

        return std::make_unique<FunctionToFunctionBaseAdaptor>(function, data_types, return_type);
    }

private:
    const bool cast_fixed_string_to_string_strip_trailing_zeros;
    const bool parameters_cast_fixed_string_to_string_strip_trailing_zeros;
    CachedAggregateFunctionNameAndParameters parsed_aggregate_function_name;

    AggregateFunctionPtr resolveAggregateFunction(const ColumnsWithTypeAndName & arguments) const
    {
        const ColumnConst * aggregate_function_name_column = checkAndGetColumnConst<ColumnString>(arguments[0].column.get());
        if (!aggregate_function_name_column)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "First argument for function {} must be constant string: "
                "name of aggregate function.", getName());

        DataTypes argument_types(arguments.size() - 1);
        for (size_t i = 1, size = arguments.size(); i < size; ++i)
            argument_types[i - 1] = arguments[i].type;

        String aggregate_function_name_with_params = aggregate_function_name_column->getValue<String>();

        if (aggregate_function_name_with_params.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "First argument for function {} (name of aggregate function) cannot be empty.", getName());

        String aggregate_function_name;
        Array params_row;
        parsed_aggregate_function_name.get(
            aggregate_function_name_with_params, aggregate_function_name, params_row, "function " + getName(),
            [this] { return getContext(); });

        auto action = NullsAction::EMPTY; /// It is already embedded in the function name itself
        AggregateFunctionProperties properties;
        auto aggregate_function = AggregateFunctionFactory::instance().get(aggregate_function_name, action, argument_types, params_row, properties);
        parsed_aggregate_function_name.checkAllowedBySettings(
            aggregate_function_name_with_params, *aggregate_function, [this] { return getContext(); });
        return aggregate_function;
    }
};

}

REGISTER_FUNCTION(InitializeAggregation)
{
    FunctionDocumentation::Description description = R"(
Calculates the result of an aggregate function based on a single value.
This function can be used to initialize aggregate functions with combinator [-State](/reference/functions/aggregate-functions/combinators#-state).
You can create states of aggregate functions and insert them to columns of type [`AggregateFunction`](/reference/data-types/aggregatefunction) or use initialized aggregates as default values.
    )";
    FunctionDocumentation::Syntax syntax = "initializeAggregation(aggregate_function, arg1[, arg2, ...])";
    FunctionDocumentation::Arguments arguments = {
        {"aggregate_function", "Name of the aggregation function to initialize.", {"String"}},
        {"arg1[, arg2, ...]", "Arguments of the aggregate function.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the result of aggregation for every row passed to the function. The return type is the same as the return type of the function that `initializeAggregation` takes as a first argument.", {"Any"}};
    FunctionDocumentation::Examples examples = {
    {
        "Basic usage with uniqState",
        R"(
SELECT uniqMerge(state) FROM (SELECT initializeAggregation('uniqState', number % 3) AS state FROM numbers(10000));
        )",
        R"(
┌─uniqMerge(state)─┐
│                3 │
└──────────────────┘
        )"
    },
    {
        "Usage with sumState and finalizeAggregation",
        R"(
SELECT finalizeAggregation(state), toTypeName(state) FROM (SELECT initializeAggregation('sumState', number % 3) AS state FROM numbers(5));
        )",
        R"(
┌─finalizeAggregation(state)─┬─toTypeName(state)─────────────┐
│                          0 │ AggregateFunction(sum, UInt8) │
│                          1 │ AggregateFunction(sum, UInt8) │
│                          2 │ AggregateFunction(sum, UInt8) │
│                          0 │ AggregateFunction(sum, UInt8) │
│                          1 │ AggregateFunction(sum, UInt8) │
└────────────────────────────┴───────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {20, 6};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionInitializeAggregationOverloadResolver>(documentation);
}

}
