#include <Functions/FunctionFactory.h>

#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/TimeSeries/TimeSeriesTagsArrayOrGroupOverloadResolver.h>
#include <Functions/TimeSeries/TimeSeriesTagsFunctionHelpers.h>
#include <Interpreters/ContextTimeSeriesTagsCollector.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

/// Function timeSeriesExtractTag(tags, tag_to_extract) returns a Nullable(String) containing either the value of a specified tag
/// or NULL if there is no such tag in the specified tags.
/// The function also accepts a group of tags instead of the tags.
class FunctionTimeSeriesExtractTag final : public IFunction
{
public:
    static constexpr auto name = "timeSeriesExtractTag";

    /// The index of the argument containing either the tags or a group.
    static constexpr size_t tags_argument_index = 0;

    /// `tags_collector_` is required only with a group.
    explicit FunctionTimeSeriesExtractTag(bool has_group_argument_, std::shared_ptr<ContextTimeSeriesTagsCollector> tags_collector_ = nullptr)
        : has_group_argument(has_group_argument_)
        , tags_collector(std::move(tags_collector_))
    {
        chassert(!has_group_argument || tags_collector);
    }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }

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
        return "(UInt64 | Map(String, String) | Array(Tuple(String, String)), const String) -> Nullable(String)";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        checkArgumentTypes(arguments);
        return make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>());
    }

    static void checkArgumentTypes(const ColumnsWithTypeAndName & arguments)
    {
        if (arguments.size() != 2)
        {
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Function {} must be called with two arguments: {}(tags, tag_to_extract)",
                            name, name);
        }
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForTagsArrayOrGroup(name, arguments, 0);
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForConstTagName(name, arguments, 1);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /* result_type */, size_t input_rows_count) const override
    {
        auto tag_to_extract = TimeSeriesTagsFunctionHelpers::extractConstTagNameFromArgument(name, arguments, 1);

        auto tag_values = ColumnString::create();
        auto null_map = ColumnUInt8::create();

        if (!has_group_argument)
        {
            auto tags_vector = TimeSeriesTagsFunctionHelpers::extractTagsArrayFromArgument(name, arguments, 0);
            tag_values->reserve(tags_vector.size());
            null_map->reserve(tags_vector.size());

            for (const auto & tags : tags_vector)
            {
                auto it = std::find_if(tags->begin(), tags->end(), [&](const auto & tag) { return tag.first == tag_to_extract; });
                bool found = (it != tags->end());
                if (found)
                    tag_values->insertData(it->second.data(), it->second.size());
                else
                    tag_values->insertDefault();
                null_map->insertValue(!found);
            }
        }
        else
        {
            auto groups = TimeSeriesTagsFunctionHelpers::extractGroupFromArgument(name, arguments, 0);
            tags_collector->extractTag(groups, tag_to_extract, *tag_values, null_map->getData());
        }

        chassert(tag_values->size() == input_rows_count);
        chassert(null_map->size() == input_rows_count);

        return ColumnNullable::create(std::move(tag_values), std::move(null_map));
    }

private:
    /// Whether the tags are specified as a group.
    const bool has_group_argument;

    const std::shared_ptr<const ContextTimeSeriesTagsCollector> tags_collector;
};


REGISTER_FUNCTION(TimeSeriesExtractTag)
{
    FunctionDocumentation::Description description = R"(
Extracts the value of a specified tag from a set of tags. Returns NULL if not found.
The tags can also be passed as a group of tags (see [timeSeriesTagsToGroup](/reference/functions/regular-functions/time-series-functions#timeSeriesTagsToGroup)).
See also function [timeSeriesGroupToTags()](/reference/functions/regular-functions/time-series-functions#timeSeriesGroupToTags).
    )";
    FunctionDocumentation::Syntax syntax = "timeSeriesExtractTag(tags, tag_to_extract)";
    FunctionDocumentation::Arguments arguments = {
        {"tags", "A set of tags: a map of tag names to tag values or an array of pairs (tag_name, tag_value). A group of tags is also accepted.", {"Map(String, String)", "Array(Tuple(String, String))", "UInt64"}},
        {"tag_to_extract", "The name of a tag to extract.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {
        "Returns the value of a specified tag.", {"Nullable(String)"}
    };
    FunctionDocumentation::Examples examples = {
    {
        "Example",
        R"(
SELECT map('__name__', 'http_requests_count', 'env', 'dev') AS tags,
       timeSeriesExtractTag(tags, 'env') AS env,
       timeSeriesExtractTag(tags, 'instance') AS instance
        )",
        R"(
┌─tags───────────────────────────────────────────┬─env─┬─instance─┐
│ {'__name__':'http_requests_count','env':'dev'} │ dev │ ᴺᵁᴸᴸ     │
└────────────────────────────────────────────────┴─────┴──────────┘
        )"
    },
    {
        "Tags passed as a group",
        R"(
SELECT timeSeriesTagsToGroup([('region', 'eu'), ('env', 'dev')], '__name__', 'http_requests_count') AS group,
       timeSeriesExtractTag(group, '__name__'),
       timeSeriesExtractTag(group, 'env'),
       timeSeriesExtractTag(group, 'instance')
        )",
        R"(
┌─group─┬─timeSeriesExtractTag(group, '__name__')─┬─timeSeriesExtractTag(group, 'env')─┬─timeSeriesExtractTag(group, 'instance')─┐
│     1 │ http_requests_count                     │ dev                                │ ᴺᵁᴸᴸ                                    │
└───────┴─────────────────────────────────────────┴────────────────────────────────────┴─────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::TimeSeries;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<TimeSeriesTagsArrayOrGroupOverloadResolver<FunctionTimeSeriesExtractTag>>(documentation);
}

}
