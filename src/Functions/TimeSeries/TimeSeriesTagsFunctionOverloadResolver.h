#pragma once

#include <Functions/IFunction.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/TimeSeries/TimeSeriesTagsFunctionHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/ContextTimeSeriesTagsCollector.h>


namespace DB
{

/// Base class for a time series function accepting a set of tags specified either as a group or as the tags themselves,
/// see `TimeSeriesTagsFunctionHelpers::TagsArgumentKind`.
/// With a group the function uses the tags collector stored in the query context.
/// With the tags themselves the function depends only on its arguments.
class TimeSeriesTagsFunctionBase : public IFunction
{
public:
    using TagsArgumentKind = TimeSeriesTagsFunctionHelpers::TagsArgumentKind;

    /// `tags_collector_` is used only if `kind_` is `Group`.
    TimeSeriesTagsFunctionBase(std::shared_ptr<ContextTimeSeriesTagsCollector> tags_collector_, TagsArgumentKind kind_)
        : tags_collector(std::move(tags_collector_))
        , kind(kind_)
    {
    }

    /// With a group the function is deterministic only in the scope of the current query.
    [[nodiscard]] bool isDeterministic() const override { return kind == TagsArgumentKind::Tags; }
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return true; }

    /// With a group the result depends on the per-query tags collector populated by timeSeriesStoreTags().
    [[nodiscard]] bool isStateful() const override { return kind == TagsArgumentKind::Group; }

    /// With a group constant folding is disabled: the per-query tags collector is not populated at analysis time.
    [[nodiscard]] bool isSuitableForConstantFolding() const override { return kind == TagsArgumentKind::Tags; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return kind == TagsArgumentKind::Tags; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

protected:
    const std::shared_ptr<ContextTimeSeriesTagsCollector> tags_collector;
    const TagsArgumentKind kind;
};


/// Chooses the kind of the tags argument of a time series function by the type of the argument #`Function::tags_argument_index`.
/// `Function` must be derived from `TimeSeriesTagsFunctionBase`.
template <typename Function>
class TimeSeriesTagsFunctionOverloadResolver final : public IFunctionOverloadResolver
{
public:
    using TagsArgumentKind = TimeSeriesTagsFunctionHelpers::TagsArgumentKind;

    static constexpr auto name = Function::name;

    static FunctionOverloadResolverPtr create(ContextPtr context) { return std::make_shared<TimeSeriesTagsFunctionOverloadResolver>(context); }

    explicit TimeSeriesTagsFunctionOverloadResolver(ContextPtr context)
        : function_with_group(std::make_shared<Function>(context->getQueryContext()->getTimeSeriesTagsCollector(), TagsArgumentKind::Group))
    {
    }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return function_with_group->getNumberOfArguments(); }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return function_with_group->getArgumentsThatAreAlwaysConstant(); }

    /// The kind of the tags argument isn't known before the function is built, so here the properties are those of a function with a group.
    [[nodiscard]] bool isDeterministic() const override { return function_with_group->isDeterministic(); }
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return function_with_group->isDeterministicInScopeOfQuery(); }
    [[nodiscard]] bool isStateful() const override { return function_with_group->isStateful(); }

    [[nodiscard]] String getSignatureString() const override { return function_with_group->getSignatureString(); }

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
        auto kind = TimeSeriesTagsFunctionHelpers::getTagsArgumentKind(arguments, Function::tags_argument_index);
        if (kind == TagsArgumentKind::Group)
            return function_with_group;
        return std::make_shared<Function>(/* tags_collector = */ nullptr, kind);
    }

    std::shared_ptr<Function> function_with_group;
};

}
