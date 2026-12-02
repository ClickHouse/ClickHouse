#include <Functions/FunctionFactory.h>

#include <Columns/ColumnsNumber.h>
#include <Core/TimeSeries/getTimeSeriesTagsSamplingKey.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/TimeSeries/TimeSeriesTagsArrayOrGroupOverloadResolver.h>
#include <Functions/TimeSeries/TimeSeriesTagsFunctionHelpers.h>
#include <Interpreters/ContextTimeSeriesTagsCollector.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

/// Function timeSeriesGroupToSamplingKey(tags) returns a stable UInt64 hash derived from the specified tags.
/// The value is intended as a deterministic sort key for sampling operations
/// like `limitk` and `limit_ratio`, where Prometheus requires a "deterministic pseudo-random" order.
/// The function also accepts a group of tags instead of the tags.
class FunctionTimeSeriesGroupToSamplingKey final : public IFunction
{
public:
    static constexpr auto name = "timeSeriesGroupToSamplingKey";

    /// The index of the argument containing either the tags or a group.
    static constexpr size_t tags_argument_index = 0;

    /// `tags_collector_` is required only with a group.
    explicit FunctionTimeSeriesGroupToSamplingKey(bool has_group_argument_, std::shared_ptr<ContextTimeSeriesTagsCollector> tags_collector_ = nullptr)
        : has_group_argument(has_group_argument_)
        , tags_collector(std::move(tags_collector_))
    {
        chassert(!has_group_argument || tags_collector);
    }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }

    /// With a group the function uses information stored in the query context, so it's deterministic only in the scope of the current query.
    [[nodiscard]] bool isDeterministic() const override { return !has_group_argument; }
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return true; }

    /// With a group the result depends on the per-query tags collector populated by timeSeriesStoreTags().
    [[nodiscard]] bool isStateful() const override { return has_group_argument; }

    /// With a group constant folding is disabled: the per-query tags collector is not populated at analysis time.
    [[nodiscard]] bool isSuitableForConstantFolding() const override { return !has_group_argument; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return !has_group_argument; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(UInt64 | Map(String, String) | Array(Tuple(String, String))) -> UInt64";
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
                            "Function {} must be called with one argument: {}(tags)",
                            name, name);
        }
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForTagsArrayOrGroup(name, arguments, 0);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /* result_type */, size_t input_rows_count) const override
    {
        auto result_column = ColumnUInt64::create();

        if (!has_group_argument)
        {
            auto tags_vector = TimeSeriesTagsFunctionHelpers::extractTagsArrayFromArgument(name, arguments, 0);
            auto & sampling_keys = result_column->getData();
            sampling_keys.reserve(tags_vector.size());
            for (const auto & tags : tags_vector)
                sampling_keys.push_back(getTimeSeriesTagsSamplingKey(*tags));
        }
        else
        {
            auto groups = TimeSeriesTagsFunctionHelpers::extractGroupFromArgument(name, arguments, 0);
            tags_collector->getSamplingKeyByGroup(groups, result_column->getData());
        }

        chassert(result_column->size() == input_rows_count);
        return result_column;
    }

private:
    /// Whether the tags are specified as a group.
    const bool has_group_argument;

    const std::shared_ptr<const ContextTimeSeriesTagsCollector> tags_collector;
};


REGISTER_FUNCTION(TimeSeriesGroupToSamplingKey)
{
    FunctionDocumentation::Description description = R"(
Returns a stable `UInt64` sampling key derived from a set of tags.

The value is deterministic: identical input tags always produce the same key.
It's intended as a sort key for sampling operators like `limitk` and `limit_ratio`.

The tags can also be passed as a group of tags (see [timeSeriesTagsToGroup](/reference/functions/regular-functions/time-series-functions#timeSeriesTagsToGroup)), the sampling key is the same.
    )";
    FunctionDocumentation::Syntax syntax = "timeSeriesGroupToSamplingKey(tags)";
    FunctionDocumentation::Arguments arguments = {{"tags", "A set of tags: a map of tag names to tag values or an array of pairs (tag_name, tag_value). A group of tags is also accepted.", {"Map(String, String)", "Array(Tuple(String, String))", "UInt64"}}};
    FunctionDocumentation::ReturnedValue returned_value = {
        "A stable `UInt64` hash derived from the tags.",
        {"UInt64"}
    };
    FunctionDocumentation::Examples examples = {
    {
        "Example",
        R"(
SELECT timeSeriesGroupToSamplingKey(map('__name__', 'http_requests_count', 'env', 'dev', 'region', 'eu')) AS sampling_key
        )",
        R"(
┌─────────sampling_key─┐
│ 15511321834549144507 │
└──────────────────────┘
        )"
    },
    {
        "Tags passed as a group",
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

    factory.registerFunction<TimeSeriesTagsArrayOrGroupOverloadResolver<FunctionTimeSeriesGroupToSamplingKey>>(documentation);
}

}
