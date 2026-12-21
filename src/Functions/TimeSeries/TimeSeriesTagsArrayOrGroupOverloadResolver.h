#pragma once

#include <DataTypes/DataTypeLowCardinality.h>
#include <Functions/IFunction.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/TimeSeries/TimeSeriesTagsFunctionHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/ContextTimeSeriesTagsCollector.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int THERE_IS_NO_QUERY;
}

/// Overload resolver for a time series function accepting a set of tags specified either as the tags themselves or as a group.
/// It uses a separate function object for each of these two kinds of the argument,
/// so the properties of the function can depend on the kind:
/// with a group the function uses the tags collector stored in the query context, with the tags themselves it doesn't.
///
/// `Function` must be derived from `IFunction` and it must have
/// - a constructor `Function(bool has_group_argument, std::shared_ptr<ContextTimeSeriesTagsCollector> tags_collector = nullptr)`,
///   where `tags_collector` is required if `has_group_argument` is true;
/// - a constant `tags_argument_index`: the index of the argument containing either the tags or a group.
template <typename Function>
class TimeSeriesTagsArrayOrGroupOverloadResolver final : public IFunctionOverloadResolver
{
public:
    static constexpr auto name = Function::name;

    static FunctionOverloadResolverPtr create(ContextPtr context) { return std::make_shared<TimeSeriesTagsArrayOrGroupOverloadResolver>(context); }

    explicit TimeSeriesTagsArrayOrGroupOverloadResolver(ContextPtr context)
        : function_with_tags_array(std::make_shared<Function>(/* has_group_argument = */ false))
        , context_in_query(context->hasQueryContext() ? context : nullptr)
    {
    }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return function_with_tags_array->getNumberOfArguments(); }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return function_with_tags_array->getArgumentsThatAreAlwaysConstant(); }
    [[nodiscard]] String getSignatureString() const override { return function_with_tags_array->getSignatureString(); }

    /// The kind of the argument isn't known before the function is built, so here the properties are those of a function accepting a group:
    /// it uses information stored in the query context, so it's stateful and deterministic only in the scope of the current query.
    [[nodiscard]] bool isDeterministic() const override { return false; }
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return true; }
    [[nodiscard]] bool isStateful() const override { return true; }

protected:
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        return getFunction(arguments)->getReturnTypeImpl(arguments);
    }

    [[nodiscard]] FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type) const override
    {
        DataTypes argument_types;
        argument_types.reserve(arguments.size());
        for (const auto & argument : arguments)
            argument_types.push_back(argument.type);

        return std::make_shared<FunctionToFunctionBaseAdaptor>(getFunction(arguments), std::move(argument_types), result_type);
    }

private:
    [[nodiscard]] std::shared_ptr<Function> getFunction(const ColumnsWithTypeAndName & arguments) const
    {
        if (!hasGroupArgument(arguments))
            return function_with_tags_array;

        auto context = context_in_query.lock();
        if (!context || !context->hasQueryContext())
            throw Exception(ErrorCodes::THERE_IS_NO_QUERY, "Function {} can be used with a group of tags only in a query", name);

        return std::make_shared<Function>(/* has_group_argument = */ true, TimeSeriesTagsFunctionHelpers::getQueryTagsCollector(context));
    }

    [[nodiscard]] static bool hasGroupArgument(const ColumnsWithTypeAndName & arguments)
    {
        /// If the number of arguments is wrong the function throws an exception while checking them.
        if (Function::tags_argument_index >= arguments.size())
            return true;

        return isUInt64(removeLowCardinalityAndNullable(arguments[Function::tags_argument_index].type));
    }

    const std::shared_ptr<Function> function_with_tags_array;

    /// The tags collector is stored in the query context. It's taken only for a function accepting a group,
    /// so a query passing only the tags themselves gets no tags collector.
    /// The context the function was created with, empty if there is no query context.
    const ContextWeakPtr context_in_query;
};

}
