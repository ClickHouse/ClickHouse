#include <Functions/FunctionFactory.h>

#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/TimeSeries/TimeSeriesTagsFunctionHelpers.h>
#include <Functions/TimeSeries/TimeSeriesTagsFunctionOverloadResolver.h>
#include <Interpreters/ContextTimeSeriesTagsCollector.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

/// Function timeSeriesExtractTag(group, tag_to_extract) returns a Nullable(String) containing either the value of a specified tag
/// or NULL if there is no such tag in the specified group.
/// The function also accepts a set of tags instead of a group.
class FunctionTimeSeriesExtractTag final : public TimeSeriesTagsFunctionBase
{
public:
    static constexpr auto name = "timeSeriesExtractTag";

    /// The index of the argument containing either a group or a set of tags.
    static constexpr size_t tags_argument_index = 0;

    using TimeSeriesTagsFunctionBase::TimeSeriesTagsFunctionBase;

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(UInt64 | Map(String, String) | Array(Tuple(String, String)), const String) -> Nullable(String)";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        checkArgumentTypes(arguments);
        return std::make_shared<DataTypeNullable>(std::make_shared<DataTypeString>());
    }

    static void checkArgumentTypes(const ColumnsWithTypeAndName & arguments)
    {
        if (arguments.size() != 2)
        {
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Function {} must be called with two arguments: {}(group, tag_to_extract)",
                            name, name);
        }
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForGroupOrTags(name, arguments, 0);
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForConstTagName(name, arguments, 1);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /* result_type */, size_t input_rows_count) const override
    {
        auto tag_to_extract = TimeSeriesTagsFunctionHelpers::extractConstTagNameFromArgument(name, arguments, 1);

        auto tag_values = ColumnString::create();
        auto null_map = ColumnUInt8::create();

        if (kind == TagsArgumentKind::Tags)
        {
            auto tags_vector = TimeSeriesTagsFunctionHelpers::extractTagsFromArgument(name, arguments, 0);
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
};


REGISTER_FUNCTION(TimeSeriesExtractTag)
{
    FunctionDocumentation::Description description = R"(
Extracts the value of a specified tag from the group. Returns NULL if not found.
Instead of a group the function also accepts the tags themselves: a map of tag names to tag values or an array of pairs (tag_name, tag_value).
In that case the function doesn't use the tags stored in the query context.
See also function [timeSeriesGroupToTags()](/reference/functions/regular-functions/time-series-functions#timeSeriesGroupToTags).
    )";
    FunctionDocumentation::Syntax syntax = "timeSeriesExtractTag(group, tag_to_extract)";
    FunctionDocumentation::Arguments arguments = {
        {"group", "A group of tags, or the tags themselves.", {"UInt64", "Map(String, String)", "Array(Tuple(String, String))"}},
        {"tag_to_extract", "The name of a tag to extract from the group", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {
        "Returns the value of a specified tag.", {"Nullable(String)"}
    };
    FunctionDocumentation::Examples examples = {
    {
        "Example",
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
    },
    {
        "Tags passed as a map",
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
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::TimeSeries;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<TimeSeriesTagsFunctionOverloadResolver<FunctionTimeSeriesExtractTag>>(documentation);
}

}
