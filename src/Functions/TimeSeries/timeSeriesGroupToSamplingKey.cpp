#include <Functions/FunctionFactory.h>

#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/TimeSeries/TimeSeriesTagsFunctionHelpers.h>
#include <Functions/TimeSeries/TimeSeriesTagsFunctionOverloadResolver.h>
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
/// The function also accepts a set of tags instead of a group.
class FunctionTimeSeriesGroupToSamplingKey final : public TimeSeriesTagsFunctionBase
{
public:
    static constexpr auto name = "timeSeriesGroupToSamplingKey";

    /// The index of the argument containing either a group or a set of tags.
    static constexpr size_t tags_argument_index = 0;

    using TimeSeriesTagsFunctionBase::TimeSeriesTagsFunctionBase;

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(UInt64 | Map(String, String) | Array(Tuple(String, String))) -> UInt64";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        checkArgumentTypes(arguments);
        return std::make_shared<DataTypeUInt64>();
    }

    static void checkArgumentTypes(const ColumnsWithTypeAndName & arguments)
    {
        if (arguments.size() != 1)
        {
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Function {} must be called with one argument: {}(group)",
                            name, name);
        }
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForGroupOrTags(name, arguments, 0);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /* result_type */, size_t input_rows_count) const override
    {
        auto result_column = ColumnUInt64::create();

        if (kind == TagsArgumentKind::Tags)
        {
            auto tags_vector = TimeSeriesTagsFunctionHelpers::extractTagsFromArgument(name, arguments, 0);
            auto & sampling_keys = result_column->getData();
            sampling_keys.reserve(tags_vector.size());
            for (const auto & tags : tags_vector)
                sampling_keys.push_back(ContextTimeSeriesTagsCollector::getSamplingKeyForTags(*tags));
        }
        else
        {
            auto groups = TimeSeriesTagsFunctionHelpers::extractGroupFromArgument(name, arguments, 0);
            tags_collector->getSamplingKeyByGroup(groups, result_column->getData());
        }

        chassert(result_column->size() == input_rows_count);
        return result_column;
    }
};


REGISTER_FUNCTION(TimeSeriesGroupToSamplingKey)
{
    FunctionDocumentation::Description description = R"(
Returns a stable `UInt64` sampling key derived from the tags of a specified group.

The value is deterministic: identical input tags always produce the same key.
It's intended as a sort key for sampling operators like `limitk` and `limit_ratio`.

Instead of a group the function also accepts the tags themselves: a map of tag names to tag values or an array of pairs (tag_name, tag_value).
In that case the function doesn't use the tags stored in the query context.
The sampling key calculated for the tags themselves is equal to the sampling key calculated for a group of the same tags.
    )";
    FunctionDocumentation::Syntax syntax = "timeSeriesGroupToSamplingKey(group)";
    FunctionDocumentation::Arguments arguments = {{"group", "A group of tags, or the tags themselves.", {"UInt64", "Map(String, String)", "Array(Tuple(String, String))"}}};
    FunctionDocumentation::ReturnedValue returned_value = {
        "A stable `UInt64` hash derived from the tags associated with the group.",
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
    },
    {
        "Tags passed as a map",
        R"(
SELECT timeSeriesGroupToSamplingKey(map('__name__', 'http_requests_count', 'env', 'dev', 'region', 'eu')) AS sampling_key
        )",
        R"(
┌─────────sampling_key─┐
│ 15511321834549144507 │
└──────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 4};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::TimeSeries;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<TimeSeriesTagsFunctionOverloadResolver<FunctionTimeSeriesGroupToSamplingKey>>(documentation);
}

}
