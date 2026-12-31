#include <Functions/FunctionFactory.h>

#include <Columns/ColumnsNumber.h>
#include <Functions/TimeSeries/TimeSeriesTagsFunctionHelpers.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/ContextTimeSeriesTagsCollector.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

/// Function timeSeriesIdToGroup(id) converts the specified identifier of a time series to its group index.
/// Group indices are numbers 0, 1, 2, 3 associated with each unique set of tags in the context of the currently executed query.
/// Function timeSeriesIdToGroupWithoutMetricName() uses the tags stored by function timeSeriesStoreTagsWithoutMetricName().
template <bool without_metric_name>
class FunctionTimeSeriesIdToGroup final : public IFunction
{
public:
    static constexpr auto name = without_metric_name ? "timeSeriesIdToGroupWithoutMetricName" : "timeSeriesIdToGroup";

    static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionTimeSeriesIdToGroup>(context); }
    explicit FunctionTimeSeriesIdToGroup(ContextPtr context) : tags_collector(TimeSeriesTagsFunctionHelpers::getQueryTagsCollector(context)) {}

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }

    /// Function timeSeriesIdToGroup returns information stored in the query context, it's deterministic in the scope of the current query.
    [[nodiscard]] bool isDeterministic() const override { return false; }
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return true; }

    /// Stateful: result depends on the per-query tags collector populated by timeSeriesStoreTags().
    [[nodiscard]] bool isStateful() const override { return true; }

    /// Disable constant folding: the per-query tags collector is not populated at analysis time.
    [[nodiscard]] bool isSuitableForConstantFolding() const override { return false; }

    /// The collector handles dictionary-encoded identifiers itself, resolving only the dictionary
    /// keys referenced by some row. The default implementation would run the function over the
    /// whole dictionary, and a shared dictionary can contain identifiers whose rows were all
    /// filtered out and which are therefore unknown to the collector.
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }

    /// `timeSeriesStoreTags` skips NULL identifiers, so the value behind a NULL is unknown to the collector.
    [[nodiscard]] bool canBeExecutedOnDefaultArguments() const override { return false; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    /// The declarative signature below is documentation-only — the exact accepted shapes
    /// aren't expressible in the DSL yet: it advertises any `FixedString` (the helper
    /// `checkArgumentTypeForID` accepts only `FixedString(16)`) and omits the
    /// helper-accepted `LowCardinality` wrappers (`LowCardinality(UUID)` /
    /// `LowCardinality(FixedString(16))`). The `ColumnsWithTypeAndName` override below is
    /// authoritative (it runs the helper). Route the types-only path to it too, so the base
    /// `IFunction::getReturnTypeImpl(DataTypes)` fallback never applies the approximate
    /// signature string as a validator.
    [[nodiscard]] String getSignatureString() const override
    {
        return "(UInt64 | UInt128 | UUID | FixedString) -> UInt64";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        ColumnsWithTypeAndName columns;
        columns.reserve(arguments.size());
        for (const auto & type : arguments)
            columns.emplace_back(nullptr, type, String{});
        return getReturnTypeImpl(columns);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        checkArgumentTypes(arguments);
        return make_intrusive<DataTypeUInt64>();
    }

    static void checkArgumentTypes(const ColumnsWithTypeAndName & arguments)
    {
        if (arguments.size() != 1)
        {
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Function {} must be called with one argument: {}(id)",
                            name, name);
        }
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForID(name, arguments, 0);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /* result_type */, size_t input_rows_count) const override
    {
        auto res = ColumnUInt64::create();
        tags_collector->getGroupByID(arguments[0].column, res->getData(), without_metric_name);
        chassert(res->size() == input_rows_count);
        return res;
    }

private:
    std::shared_ptr<const ContextTimeSeriesTagsCollector> tags_collector;
};


REGISTER_FUNCTION(TimeSeriesIdToGroup)
{
    FunctionDocumentation::Description description = R"(
Returns the names and values of the tags associated with a specified identifier of a time series.
See also function [timeSeriesStoreTags()](/reference/functions/regular-functions/time-series-functions#timeSeriesStoreTags).
    )";
    FunctionDocumentation::Syntax syntax = "timeSeriesIdToGroup(id)";
    FunctionDocumentation::Arguments arguments = {
        {"id", "Identifier of a time series. Must be of the same type which was used when calling [timeSeriesStoreTags()](/reference/functions/regular-functions/time-series-functions#timeSeriesStoreTags).", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {
        "Returns a group of tags associated with the identifier `id` of a time series.", {"UInt64"}
    };
    FunctionDocumentation::Examples examples = {
    {
        "Example",
        R"(
SELECT 8374283493092 AS id,
       timeSeriesStoreTags(id, [('region', 'eu'), ('env', 'dev')], '__name__', 'http_requests_count') AS same_id,
       throwIf(same_id != id),
       timeSeriesIdToGroup(same_id) AS group,
       timeSeriesGroupToTags(group)
        )",
        R"(
┌────────────id─┬───────same_id─┬─throwIf(notEquals(same_id, id))─┬─group─┬─timeSeriesGroupToTags(group)─────────────────────────────────┐
│ 8374283493092 │ 8374283493092 │                               0 │     1 │ {'__name__':'http_requests_count','env':'dev','region':'eu'} │
└───────────────┴───────────────┴─────────────────────────────────┴───────┴──────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::TimeSeries;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionTimeSeriesIdToGroup</* without_metric_name = */ false>>(documentation);
    factory.registerFunction<FunctionTimeSeriesIdToGroup</* without_metric_name = */ true>>(FunctionDocumentation::INTERNAL_FUNCTION_DOCS);
    factory.registerAlias("timeSeriesIdToTagsGroup", "timeSeriesIdToGroup");
}

}
