#include <Functions/FunctionFactory.h>

#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/IFunction.h>
#include <Functions/TimeSeries/TimeSeriesTagsFunctionHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/ContextTimeSeriesTagsCollector.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

/// Function timeSeriesGroupToSamplingKey(group) returns a stable UInt64 hash derived from the tags
/// of a specified group. The value is intended as a deterministic sort key for sampling operations
/// like `limitk` and `limit_ratio`, where Prometheus requires a "deterministic pseudo-random" order.
/// Function timeSeriesTagsToSamplingKey(tags) returns the same hash for the tags themselves.
class FunctionTimeSeriesGroupToSamplingKey final : public IFunction
{
public:
    static constexpr auto name = "timeSeriesGroupToSamplingKey";

    static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionTimeSeriesGroupToSamplingKey>(context); }
    explicit FunctionTimeSeriesGroupToSamplingKey(ContextPtr context) : tags_collector(TimeSeriesTagsFunctionHelpers::getQueryTagsCollector(context)) {}

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }

    /// Function timeSeriesGroupToSamplingKey returns information stored in the query context, it's deterministic in the scope of the current query.
    [[nodiscard]] bool isDeterministic() const override { return false; }
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return true; }

    /// Stateful: result depends on the per-query tags collector populated by timeSeriesStoreTags().
    [[nodiscard]] bool isStateful() const override { return true; }

    /// Disable constant folding: the per-query tags collector is not populated at analysis time.
    [[nodiscard]] bool isSuitableForConstantFolding() const override { return false; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(UInt64) -> UInt64";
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
                            "Function {} must be called with one argument: {}(group)",
                            name, name);
        }
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForGroup(name, arguments, 0);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /* result_type */, size_t input_rows_count) const override
    {
        auto groups = TimeSeriesTagsFunctionHelpers::extractGroupFromArgument(name, arguments, 0);

        auto result_column = ColumnUInt64::create();
        tags_collector->getSamplingKeyByGroup(groups, result_column->getData());
        chassert(result_column->size() == input_rows_count);
        return result_column;
    }

private:
    std::shared_ptr<const ContextTimeSeriesTagsCollector> tags_collector;
};


REGISTER_FUNCTION(TimeSeriesGroupToSamplingKey)
{
    FunctionDocumentation::Description description = R"(
Returns a stable `UInt64` sampling key derived from the tags of a specified group.

The value is deterministic: identical input tags always produce the same key.
It's intended as a sort key for sampling operators like `limitk` and `limit_ratio`.

The function [timeSeriesTagsToSamplingKey](/reference/functions/regular-functions/time-series-functions#timeSeriesTagsToSamplingKey) returns the same sampling key for the tags themselves.
    )";
    FunctionDocumentation::Syntax syntax = "timeSeriesGroupToSamplingKey(group)";
    FunctionDocumentation::Arguments arguments = {{"group", "A group of tags, see [timeSeriesTagsToGroup](/reference/functions/regular-functions/time-series-functions#timeSeriesTagsToGroup).", {"UInt64"}}};
    FunctionDocumentation::ReturnedValue returned_value = {
        "A stable `UInt64` hash derived from the tags of the group.",
        {"UInt64"}
    };
    FunctionDocumentation::Examples examples = {
    {
        "Example",
        R"(
SELECT timeSeriesTagsToGroup([('region', 'eu'), ('env', 'dev')], '__name__', 'http_requests_count') AS group,
       timeSeriesGroupToSamplingKey(group) AS sampling_key
        )",
        R"(
┌─group─┬─────────sampling_key─┐
│     1 │ 15511321834549144507 │
└───────┴──────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 4};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::TimeSeries;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionTimeSeriesGroupToSamplingKey>(documentation);
}

}
