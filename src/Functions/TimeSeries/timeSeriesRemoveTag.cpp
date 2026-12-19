#include <Functions/FunctionFactory.h>

#include <Core/TimeSeries/TimeSeriesTagsTransforms.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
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

/// Function timeSeriesRemoveTag(tags, 'tag_name') removes a specified tag from a set of tags,
/// and returns the new set of tags.
/// The function also accepts a group of tags instead of the tags, and then it returns a group.
class FunctionTimeSeriesRemoveTag final : public IFunction
{
public:
    static constexpr auto name = "timeSeriesRemoveTag";

    /// The index of the argument containing either the tags or a group.
    static constexpr size_t tags_argument_index = 0;

    /// `tags_collector_` is required only with a group.
    explicit FunctionTimeSeriesRemoveTag(bool has_group_argument_, std::shared_ptr<ContextTimeSeriesTagsCollector> tags_collector_ = nullptr)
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
        return "(UInt64, const String) -> UInt64"
               " OR (Map(String, String) | Array(Tuple(String, String)), const String) -> Map(String, String)";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        checkArgumentTypes(arguments);
        if (!has_group_argument)
            return make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeString>());
        return make_intrusive<DataTypeUInt64>();
    }

    static void checkArgumentTypes(const ColumnsWithTypeAndName & arguments)
    {
        if (arguments.size() != 2)
        {
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Function {} must be called with two arguments: {}(tags, tag_to_remove)",
                            name, name);
        }
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForTagsArrayOrGroup(name, arguments, 0);
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForConstTagName(name, arguments, 1);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /* result_type */, size_t input_rows_count) const override
    {
        auto tag_to_remove = TimeSeriesTagsFunctionHelpers::extractConstTagNameFromArgument(name, arguments, 1);

        if (!has_group_argument)
            return TimeSeriesTagsFunctionHelpers::transformTagsArrayFromArgument(name, arguments, 0, TimeSeriesTagsTransforms::RemoveTag{tag_to_remove});

        auto old_groups = TimeSeriesTagsFunctionHelpers::extractGroupFromArgument(name, arguments, 0);
        auto new_groups = tags_collector->removeTag(old_groups, tag_to_remove);
        chassert(new_groups.size() == input_rows_count);

        return TimeSeriesTagsFunctionHelpers::makeColumnForGroup(new_groups);
    }

private:
    /// Whether the tags are specified as a group.
    const bool has_group_argument;

    const std::shared_ptr<ContextTimeSeriesTagsCollector> tags_collector;
};


REGISTER_FUNCTION(TimeSeriesRemoveTag)
{
    FunctionDocumentation::Description description = R"(
Removes a specified tag from a set of tags.
If there is no such tag then the tags are returned unchanged.
The tags can also be passed as a group of tags (see [timeSeriesTagsToGroup](/reference/functions/regular-functions/time-series-functions#timeSeriesTagsToGroup)), then the function returns a group too.
See also function [timeSeriesRemoveTags()](/reference/functions/regular-functions/time-series-functions#timeSeriesRemoveTags),
[timeSeriesRemoveAllTagsExcept()](/reference/functions/regular-functions/time-series-functions#timeSeriesRemoveAllTagsExcept).
)";
    FunctionDocumentation::Syntax syntax = "timeSeriesRemoveTag(tags, tag_to_remove)";
    FunctionDocumentation::Arguments arguments = {
        {"tags", "A set of tags: a map of tag names to tag values or an array of pairs (tag_name, tag_value). A group of tags is also accepted.", {"Map(String, String)", "Array(Tuple(String, String))", "UInt64"}},
        {"tag_to_remove", "The name of a tag to remove.", {"String"}}};
    FunctionDocumentation::ReturnedValue returned_value = {
        "The tags without the specified tag. If a group was passed then a group is returned.", {"Map(String, String)", "UInt64"}
    };
    FunctionDocumentation::Examples examples = {
    {
        "Example",
        R"(
SELECT timeSeriesRemoveTag(map('__name__', 'http_requests_count', 'env', 'dev', 'region', 'eu'), 'env') AS tags
        )",
        R"(
┌─tags─────────────────────────────────────────────┐
│ {'__name__':'http_requests_count','region':'eu'} │
└──────────────────────────────────────────────────┘
        )"
    },
    {
        "Tags passed as a group",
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
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::TimeSeries;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<TimeSeriesTagsArrayOrGroupOverloadResolver<FunctionTimeSeriesRemoveTag>>(documentation);
}

}
