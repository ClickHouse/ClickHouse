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

/// Function timeSeriesRemoveAllTagsExcept(group, ['tag_name_1', 'tag_name_2', ...])
/// removes all tags from a tags group except specified ones, and returns the new tags group.
/// The function also accepts a set of tags instead of a group, and then it returns a set of tags.
class FunctionTimeSeriesRemoveAllTagsExcept final : public TimeSeriesTagsFunctionBase
{
public:
    static constexpr auto name = "timeSeriesRemoveAllTagsExcept";

    /// The index of the argument containing either a group or a set of tags.
    static constexpr size_t tags_argument_index = 0;

    using TimeSeriesTagsFunctionBase::TimeSeriesTagsFunctionBase;

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(UInt64, const Array(String | IsNothing)) -> UInt64"
               " OR (Map(String, String) | Array(Tuple(String, String)), const Array(String | IsNothing)) -> Map(String, String)";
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
                            "Function {} must be called with two arguments: {}(group, tags_to_keep)",
                            name, name);
        }
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForGroupOrTags(name, arguments, 0);
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForConstTagNames(name, arguments, 1);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /* result_type */, size_t input_rows_count) const override
    {
        auto tags_to_keep = TimeSeriesTagsFunctionHelpers::extractConstTagNamesFromArgument(name, arguments, 1);

        if (kind == TagsArgumentKind::Tags)
            return TimeSeriesTagsFunctionHelpers::transformTagsFromArgument(name, arguments, 0, TimeSeriesTagsTransforms::RemoveAllTagsExcept{tags_to_keep});

        auto old_groups = TimeSeriesTagsFunctionHelpers::extractGroupFromArgument(name, arguments, 0);
        auto new_groups = tags_collector->removeAllTagsExcept(old_groups, tags_to_keep);
        chassert(new_groups.size() == input_rows_count);

        return TimeSeriesTagsFunctionHelpers::makeColumnForGroup(new_groups);
    }
};


REGISTER_FUNCTION(TimeSeriesRemoveAllTagsExcept)
{
    FunctionDocumentation::Description description = R"(
Removes all tags except specified ones from a group of tags.
Instead of a group the function also accepts the tags themselves: a map of tag names to tag values or an array of pairs (tag_name, tag_value).
In that case the function returns the tags as a map and doesn't use the tags stored in the query context.
See also function [timeSeriesRemoveTag()](/reference/functions/regular-functions/time-series-functions#timeSeriesRemoveTag),
[timeSeriesRemoveTags()](/reference/functions/regular-functions/time-series-functions#timeSeriesRemoveTags).
)";
    FunctionDocumentation::Syntax syntax = "timeSeriesRemoveAllTagsExcept(group, tags_to_keep)";
    FunctionDocumentation::Arguments arguments = {
        {"group", "A group of tags, or the tags themselves.", {"UInt64", "Map(String, String)", "Array(Tuple(String, String))"}},
        {"tags_to_keep", "The names of tags to keep in the group.", {"Array(String)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {
        "A new group of tags with only the specified tags kept, or the tags themselves if the tags were passed instead of a group.", {"UInt64", "Map(String, String)"}
    };
    FunctionDocumentation::Examples examples = {
    {
        "Example",
        R"(
SELECT timeSeriesTagsToGroup([('region', 'eu'), ('env', 'dev')], '__name__', 'http_requests_count') AS group,
       timeSeriesRemoveAllTagsExcept(group, ['env']) AS result_group,
       timeSeriesGroupToTags(result_group)
        )",
        R"(
┌─group─┬─result_group─┬─timeSeriesGroupToTags(result_group)─┐
│     1 │            2 │ {'env':'dev'}                       │
└───────┴──────────────┴─────────────────────────────────────┘
        )"
    },
    {
        "Tags passed as a map",
        R"(
SELECT timeSeriesRemoveAllTagsExcept(map('__name__', 'http_requests_count', 'env', 'dev', 'region', 'eu'), ['env']) AS tags
        )",
        R"(
┌─tags──────────┐
│ {'env':'dev'} │
└───────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::TimeSeries;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<TimeSeriesTagsFunctionOverloadResolver<FunctionTimeSeriesRemoveAllTagsExcept>>(documentation);
}

}
