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

/// Function timeSeriesRemoveTags(tags, ['tag_name_1', 'tag_name_2', ...]) removes specified tags from a set of tags,
/// and returns the new set of tags.
/// The function also accepts a group of tags instead of the tags, and then it returns a group.
class FunctionTimeSeriesRemoveTags final : public IFunction
{
public:
    static constexpr auto name = "timeSeriesRemoveTags";

    /// The index of the argument containing either the tags or a group.
    static constexpr size_t tags_argument_index = 0;

    /// `tags_collector_` is required only with a group.
    explicit FunctionTimeSeriesRemoveTags(bool has_group_argument_, std::shared_ptr<ContextTimeSeriesTagsCollector> tags_collector_ = nullptr)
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
        return "(UInt64, const Array(String | IsNothing)) -> UInt64"
               " OR (Map(String, String) | Array(Tuple(String, String)), const Array(String | IsNothing)) -> Map(String, String)";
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
                            "Function {} must be called with two arguments: {}(tags, tags_to_remove)",
                            name, name);
        }
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForTagsArrayOrGroup(name, arguments, 0);
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForConstTagNames(name, arguments, 1);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /* result_type */, size_t input_rows_count) const override
    {
        auto tags_to_remove = TimeSeriesTagsFunctionHelpers::extractConstTagNamesFromArgument(name, arguments, 1);

        if (!has_group_argument)
            return TimeSeriesTagsFunctionHelpers::transformTagsArrayFromArgument(name, arguments, 0, TimeSeriesTagsTransforms::RemoveTags{tags_to_remove});

        auto old_groups = TimeSeriesTagsFunctionHelpers::extractGroupFromArgument(name, arguments, 0);
        auto new_groups = tags_collector->removeTags(old_groups, tags_to_remove);
        chassert(new_groups.size() == input_rows_count);

        return TimeSeriesTagsFunctionHelpers::makeColumnForGroup(new_groups);
    }

private:
    /// Whether the tags are specified as a group.
    const bool has_group_argument;

    const std::shared_ptr<ContextTimeSeriesTagsCollector> tags_collector;
};


REGISTER_FUNCTION(TimeSeriesRemoveTags)
{
    FunctionDocumentation::Description description = R"(
Removes specified tags from a set of tags.
If some of the specified tags are not in the set of tags the function ignores them.
The tags can also be passed as a group of tags (see [timeSeriesTagsToGroup](/reference/functions/regular-functions/time-series-functions#timeSeriesTagsToGroup)), then the function returns a group too.
See also function [timeSeriesRemoveTag()](/reference/functions/regular-functions/time-series-functions#timeSeriesRemoveTag),
[timeSeriesRemoveAllTagsExcept()](/reference/functions/regular-functions/time-series-functions#timeSeriesRemoveAllTagsExcept).
    )";
    FunctionDocumentation::Syntax syntax = "timeSeriesRemoveTags(tags, tags_to_remove)";
    FunctionDocumentation::Arguments arguments = {
        {"tags", "A set of tags: a map of tag names to tag values or an array of pairs (tag_name, tag_value). A group of tags is also accepted.", {"Map(String, String)", "Array(Tuple(String, String))", "UInt64"}},
        {"tags_to_remove", "The names of tags to remove.", {"Array(String)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {
        "The tags without the specified tags. If a group was passed then a group is returned.", {"Map(String, String)", "UInt64"}
    };
    FunctionDocumentation::Examples examples = {
    {
        "Example",
        R"(
SELECT timeSeriesRemoveTags(map('__name__', 'http_requests_count', 'env', 'dev', 'region', 'eu'), ['env', 'region']) AS tags
        )",
        R"(
┌─tags───────────────────────────────┐
│ {'__name__':'http_requests_count'} │
└────────────────────────────────────┘
        )"
    },
    {
        "Tags passed as a group",
        R"(
SELECT timeSeriesTagsToGroup([('region', 'eu'), ('env', 'dev')], '__name__', 'http_requests_count') AS group_of_3,
       timeSeriesRemoveTags(group_of_3, ['env', 'region']) AS group_of_1,
       timeSeriesGroupToTags(group_of_1),
       timeSeriesRemoveTags(group_of_1, ['__name__', 'nonexistent']) AS empty_group,
       timeSeriesGroupToTags(empty_group)
        )",
        R"(
┌─group_of_3─┬─group_of_1─┬─timeSeriesGroupToTags(group_of_1)──┬─empty_group─┬─timeSeriesGroupToTags(empty_group)─┐
│          1 │          2 │ {'__name__':'http_requests_count'} │           0 │ {}                                 │
└────────────┴────────────┴────────────────────────────────────┴─────────────┴────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::TimeSeries;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<TimeSeriesTagsArrayOrGroupOverloadResolver<FunctionTimeSeriesRemoveTags>>(documentation);
}

}
