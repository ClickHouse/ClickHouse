#include <Functions/FunctionFactory.h>

#include <DataTypes/DataTypesNumber.h>
#include <Functions/TimeSeries/TimeSeriesTagsFunctionHelpers.h>
#include <Functions/TimeSeries/TimeSeriesTagsFunctionOverloadResolver.h>
#include <Interpreters/ContextTimeSeriesTagsCollector.h>
#include <Interpreters/TimeSeriesTagsTransforms.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

/// Function timeSeriesRemoveTag(group, 'tag_name') removes a specified tag from a tags group,
/// and returns the new tags group.
/// The function also accepts a set of tags instead of a group, and then it returns a set of tags.
class FunctionTimeSeriesRemoveTag final : public TimeSeriesTagsFunctionBase
{
public:
    static constexpr auto name = "timeSeriesRemoveTag";

    /// The index of the argument containing either a group or a set of tags.
    static constexpr size_t tags_argument_index = 0;

    using TimeSeriesTagsFunctionBase::TimeSeriesTagsFunctionBase;

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(UInt64, const String) -> UInt64"
               " OR (Map(String, String) | Array(Tuple(String, String)), const String) -> Map(String, String)";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        checkArgumentTypes(arguments);
        if (kind == TagsArgumentKind::Tags)
            return TimeSeriesTagsFunctionHelpers::getDataTypeForTagNamesAndValues();
        return std::make_shared<DataTypeUInt64>();
    }

    static void checkArgumentTypes(const ColumnsWithTypeAndName & arguments)
    {
        if (arguments.size() != 2)
        {
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Function {} must be called with two arguments: {}(group, tag_to_remove)",
                            name, name);
        }
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForGroupOrTags(name, arguments, 0);
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForConstTagName(name, arguments, 1);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /* result_type */, size_t input_rows_count) const override
    {
        auto tag_to_remove = TimeSeriesTagsFunctionHelpers::extractConstTagNameFromArgument(name, arguments, 1);

        if (kind == TagsArgumentKind::Tags)
            return TimeSeriesTagsFunctionHelpers::transformTagsFromArgument(name, arguments, 0, TimeSeriesTagsTransforms::RemoveTag{tag_to_remove});

        auto old_groups = TimeSeriesTagsFunctionHelpers::extractGroupFromArgument(name, arguments, 0);
        auto new_groups = tags_collector->removeTag(old_groups, tag_to_remove);
        chassert(new_groups.size() == input_rows_count);

        return TimeSeriesTagsFunctionHelpers::makeColumnForGroup(new_groups);
    }
};


REGISTER_FUNCTION(TimeSeriesRemoveTag)
{
    FunctionDocumentation::Description description = R"(
Removes a specified tag from a group of tags.
If there is no such tag in the group then the group is returned unchanged.
Instead of a group the function also accepts the tags themselves: a map of tag names to tag values or an array of pairs (tag_name, tag_value).
In that case the function returns the tags as a map and doesn't use the tags stored in the query context.
See also function [timeSeriesRemoveTags()](/reference/functions/regular-functions/time-series-functions#timeSeriesRemoveTags),
[timeSeriesRemoveAllTagsExcept()](/reference/functions/regular-functions/time-series-functions#timeSeriesRemoveAllTagsExcept).
)";
    FunctionDocumentation::Syntax syntax = "timeSeriesRemoveTag(group, tag_to_remove)";
    FunctionDocumentation::Arguments arguments = {
        {"group", "A group of tags, or the tags themselves.", {"UInt64", "Map(String, String)", "Array(Tuple(String, String))"}},
        {"tag_to_remove", "The name of a tag to remove from the group.", {"String"}}};
    FunctionDocumentation::ReturnedValue returned_value = {
        "A new group of tags without the specified tag, or the tags themselves if the tags were passed instead of a group.", {"UInt64", "Map(String, String)"}
    };
    FunctionDocumentation::Examples examples = {
    {
        "Example",
        R"(
SELECT timeSeriesTagsToGroup([('region', 'eu'), ('env', 'dev')], '__name__', 'http_requests_count') AS group_of_3,
       timeSeriesRemoveTag(group_of_3, '__name__') AS group_of_2,
       timeSeriesGroupToTags(group_of_2),
       timeSeriesRemoveTag(group_of_2, 'env') AS group_of_1,
       timeSeriesGroupToTags(group_of_1),
       timeSeriesRemoveTag(group_of_1, 'region') AS empty_group,
       timeSeriesGroupToTags(empty_group)
        )",
        R"(
┌─group_of_3─┬─group_of_2─┬─timeSeriesGroupToTags(group_of_2)─┬─group_of_1─┬─timeSeriesGroupToTags(group_of_1)─┬─empty_group─┬─timeSeriesGroupToTags(empty_group)─┐
│          1 │          2 │ {'env':'dev','region':'eu'}       │          3 │ {'region':'eu'}                   │           0 │ {}                                 │
└────────────┴────────────┴───────────────────────────────────┴────────────┴───────────────────────────────────┴─────────────┴────────────────────────────────────┘
        )"
    },
    {
        "Tags passed as a map",
        R"(
SELECT timeSeriesRemoveTag(map('__name__', 'http_requests_count', 'env', 'dev', 'region', 'eu'), 'env') AS tags
        )",
        R"(
┌─tags─────────────────────────────────────────────┐
│ {'__name__':'http_requests_count','region':'eu'} │
└──────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::TimeSeries;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<TimeSeriesTagsFunctionOverloadResolver<FunctionTimeSeriesRemoveTag>>(documentation);
}

}
