#include <Common/SipHash.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/Combinators/AggregateFunctionState.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/parseAggregateFunctionParameters.h>
#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Functions/IFunctionAdaptors.h>
#include <Common/Arena.h>
#include <Common/VectorWithMemoryTracking.h>

#include <Common/scope_guard_safe.h>

#include <optional>


namespace DB
{

namespace Setting
{
    extern const SettingsBool cast_fixed_string_to_string_strip_trailing_zeros;
}

namespace ErrorCodes
{
    extern const int SIZES_OF_ARRAYS_DONT_MATCH;
    extern const int TOO_FEW_ARGUMENTS_FOR_FUNCTION;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int BAD_ARGUMENTS;
}


/** Applies an aggregate function to array and returns its result.
  * If aggregate function has multiple arguments, then this function can be applied to multiple arrays of the same size.
  *
  * arrayReduce('agg', arr1, ...) - apply the aggregate function `agg` to arrays `arr1...`
  *  If multiple arrays passed, then elements on corresponding positions are passed as multiple arguments to the aggregate function.
  */
class FunctionArrayReduce final : public IFunction
{
public:
    static constexpr auto name = "arrayReduce";

    explicit FunctionArrayReduce(AggregateFunctionPtr aggregate_function_)
        : aggregate_function(std::move(aggregate_function_)) {}

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    /// With a non-deterministic aggregate this must stay off: the default implementation executes the
    /// function on a single row and replicates the result to the whole block, which turns per-row draws
    /// into one draw for the query. `executeImpl` materializes a constant array argument itself.
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return aggregate_function->isDeterministic(); }
    /// As we parse the function name and deal with arrays we don't want to default NULL handler, which will hide
    /// nullability from us (which also means hidden from the aggregate functions)
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    /// Same for low cardinality. We want to return exactly what the aggregate function returns, no meddling
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0}; }

    /// Documentation-only — the result type is the named aggregate function's
    /// result type, resolved at query time from the const-string first argument.
    [[nodiscard]] String getSignatureString() const override
    {
        return "(const String, Array, ...) -> Any";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & /*arguments*/) const override
    {
        return aggregate_function->getResultType();
    }

    /// The aggregate that the string argument names decides this: a `groupArraySample` without a seed
    /// makes the expression non-deterministic, and both the filter push-down and constant folding have
    /// to see that. A deterministic aggregate - the overwhelmingly common case - is unaffected.
    [[nodiscard]] bool isDeterministic() const override { return aggregate_function->isDeterministic(); }
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return aggregate_function->isDeterministic(); }
    [[nodiscard]] bool isSuitableForConstantFolding() const override { return aggregate_function->isDeterministic(); }

    /// The parameters of the aggregate are evaluated from the constant name in the scope that parsed it, and the
    /// aggregate may capture settings that change its result, see `updateHashOfAggregateFunctionWithParameters`.
    void updateHash(SipHash & hash) const override { updateHashOfAggregateFunctionWithParameters(hash, *aggregate_function); }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override;

private:
    AggregateFunctionPtr aggregate_function;
};


ColumnPtr FunctionArrayReduce::executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const
{
    const IAggregateFunction & agg_func = *aggregate_function;
    std::unique_ptr<Arena> arena = std::make_unique<Arena>();

    /// Aggregate functions do not support constant or lowcardinality columns. Therefore, we materialize them and
    /// keep a reference so they are alive until we finish using their nested columns (array data/offset)
    VectorWithMemoryTracking<ColumnPtr> materialized_columns;

    const size_t num_arguments_columns = arguments.size() - 1;

    VectorWithMemoryTracking<const IColumn *> aggregate_arguments_vec(num_arguments_columns);
    std::optional<ColumnArray::OffsetsView> offsets;

    for (size_t i = 0; i < num_arguments_columns; ++i)
    {
        const IColumn * col = arguments[i + 1].column.get();
        auto col_no_lowcardinality = recursiveRemoveLowCardinality(arguments[i + 1].column);
        if (col_no_lowcardinality != arguments[i + 1].column)
        {
            materialized_columns.emplace_back(col_no_lowcardinality);
            col = col_no_lowcardinality.get();
        }

        std::optional<ColumnArray::OffsetsView> offsets_i;
        if (const ColumnArray * arr = checkAndGetColumn<ColumnArray>(col))
        {
            aggregate_arguments_vec[i] = &arr->getData();
            offsets_i = arr->getOffsets();
        }
        else if (const ColumnConst * const_arr = checkAndGetColumnConst<ColumnArray>(col))
        {
            materialized_columns.emplace_back(const_arr->convertToFullColumn());
            const auto & materialized_arr = typeid_cast<const ColumnArray &>(*materialized_columns.back());
            aggregate_arguments_vec[i] = &materialized_arr.getData();
            offsets_i = materialized_arr.getOffsets();
        }
        else
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} as argument of function {}", col->getName(), getName());

        if (i == 0)
            offsets = offsets_i;
        else if (*offsets_i != *offsets)
            throw Exception(ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH, "Lengths of all arrays passed to {} must be equal.",
                getName());
    }
    const IColumn ** aggregate_arguments = aggregate_arguments_vec.data();

    MutableColumnPtr result_holder = result_type->createColumn();
    IColumn & res_col = *result_holder;

    PODArray<AggregateDataPtr> places(input_rows_count);
    for (size_t i = 0; i < input_rows_count; ++i)
    {
        try
        {
            places[i] = arena->alignedAlloc(agg_func.sizeOfData(), agg_func.alignOfData());
            agg_func.create(places[i]);
        }
        catch (...)
        {
            for (size_t j = 0; j < i; ++j)
                agg_func.destroy(places[j]);
            throw;
        }
    }

    SCOPE_EXIT_MEMORY_SAFE({
        for (size_t i = 0; i < input_rows_count; ++i)
            agg_func.destroy(places[i]);
    });

    {
        const auto * that = &agg_func;
        /// Unnest consecutive trailing -State combinators
        while (const auto * func = typeid_cast<const AggregateFunctionState *>(that))
            that = func->getNestedFunction().get();

        that->addBatchArray(0, input_rows_count, places.data(), 0, aggregate_arguments, offsets->data(), arena.get());
    }

    if (agg_func.isState())
    {
        for (size_t i = 0; i < input_rows_count; ++i)
            /// We should use insertMergeResultInto to insert result into ColumnAggregateFunction
            /// correctly if result contains AggregateFunction's states
            agg_func.insertMergeResultInto(places[i], res_col, arena.get());
    }
    else
    {
        for (size_t i = 0; i < input_rows_count; ++i)
            agg_func.insertResultInto(places[i], res_col, arena.get());
    }

    return result_holder;
}


namespace
{

class FunctionArrayReduceOverloadResolver final : public IFunctionOverloadResolver, private WithContext
{
public:
    static constexpr auto name = "arrayReduce";
    static FunctionOverloadResolverPtr create(ContextPtr context_) { return std::make_unique<FunctionArrayReduceOverloadResolver>(context_); }
    explicit FunctionArrayReduceOverloadResolver(ContextPtr context_)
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
    bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0}; }

    /// Declarative signature — the result is the named aggregator's
    /// finalised return type computed over the array element types:
    /// `AggregateFunction(name, T1, T2, ...)` builds the aggregator state,
    /// `aggregateFunctionReturnType` extracts what `finalizeAggregation`
    /// of that state would produce.
    String getSignatureString() const override
    {
        return "(const a String, Array(T1 : Any), ...) -> aggregateFunctionReturnType(AggregateFunction(a, T1, ...))";
    }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        return resolveAggregateFunction(arguments)->getResultType();
    }

    FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & return_type) const override
    {
        /// useDefaultImplementationForNulls() is false, so buildImpl receives Nullable arguments
        /// just like getReturnTypeImpl does. Resolve the aggregate function with the original types
        /// so it matches what executeImpl will receive (also Nullable, since the IFunction also
        /// has useDefaultImplementationForNulls() = false).
        auto aggregate_function = resolveAggregateFunction(arguments);
        auto function = std::make_shared<FunctionArrayReduce>(std::move(aggregate_function));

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
        if (arguments.size() < 2)
            throw Exception(ErrorCodes::TOO_FEW_ARGUMENTS_FOR_FUNCTION,
                "Number of arguments for function {} doesn't match: passed {}, should be at least 2.",
                getName(), arguments.size());

        const ColumnConst * aggregate_function_name_column = checkAndGetColumnConst<ColumnString>(arguments[0].column.get());
        if (!aggregate_function_name_column)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "First argument for function {} must be constant string: "
                "name of aggregate function.", getName());

        DataTypes argument_types(arguments.size() - 1);
        for (size_t i = 1, size = arguments.size(); i < size; ++i)
        {
            const DataTypeArray * arg = checkAndGetDataType<DataTypeArray>(arguments[i].type.get());
            if (!arg)
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                                "Argument {} for function {} must be an array but it has type {}.",
                                i, getName(), arguments[i].type->getName());

            argument_types[i - 1] = arg->getNestedType();
        }

        String aggregate_function_name_with_params = aggregate_function_name_column->getValue<String>();

        if (aggregate_function_name_with_params.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "First argument for function {} (name of aggregate function) cannot be empty.", getName());

        String aggregate_function_name;
        Array params_row;
        parsed_aggregate_function_name.get(
            aggregate_function_name_with_params, aggregate_function_name, params_row, "function " + getName(),
            [this] { return getContext(); });

        auto action = NullsAction::EMPTY;
        AggregateFunctionProperties properties;
        auto aggregate_function = AggregateFunctionFactory::instance().get(aggregate_function_name, action, argument_types, params_row, properties);
        parsed_aggregate_function_name.checkAllowedBySettings(
            aggregate_function_name_with_params, *aggregate_function, [this] { return getContext(); });
        return aggregate_function;
    }
};

}


REGISTER_FUNCTION(ArrayReduce)
{
    FunctionDocumentation::Description description = R"(
Applies an aggregate function to array elements and returns its result.
The name of the aggregation function is passed as a string in single quotes `'max'`, `'sum'`.
When using parametric aggregate functions, the parameter is indicated after the function name in parentheses `'uniqUpTo(6)'`.
)";
    FunctionDocumentation::Syntax syntax = "arrayReduce(agg_f, arr1[, arr2, ... , arrN])";
    FunctionDocumentation::Arguments arguments = {
        {"agg_f", "The name of an aggregate function which should be a constant.", {"String"}},
        {"arr1[, arr2, ... , arrN]", "N arrays corresponding to the arguments of `agg_f`.", {"Array(T)"}},
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the result of the aggregate function"};
    FunctionDocumentation::Examples examples = {{"Usage example", "SELECT arrayReduce('max', [1, 2, 3]);", R"(
┌─arrayReduce('max', [1, 2, 3])─┐
│                             3 │
└───────────────────────────────┘
)"},{"Example with aggregate function using multiple arguments", R"(--If an aggregate function takes multiple arguments, then this function must be applied to multiple arrays of the same size.

SELECT arrayReduce('maxIf', [3, 5], [1, 0]);
)", R"(
┌─arrayReduce('maxIf', [3, 5], [1, 0])─┐
│                                    3 │
└──────────────────────────────────────┘
)"},{"Example with a parametric aggregate function", R"(
SELECT arrayReduce('uniqUpTo(3)', [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
)", R"(
┌─arrayReduce('uniqUpTo(3)', [1, 2, 3, 4, 5, 6, 7, 8, 9, 10])─┐
│                                                           4 │
└─────────────────────────────────────────────────────────────┘
)"}};
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Array;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionArrayReduceOverloadResolver>(documentation);
}

}
