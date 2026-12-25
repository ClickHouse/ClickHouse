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

/// Function timeSeriesCopyTag(dest_tags, src_tags, 'tag_name')
/// copies the specified tag from `src_tags` to `dest_tags`, and returns the new set of tags.
/// The function also accepts two groups of tags instead of the tags, and then it returns a group.
class FunctionTimeSeriesCopyTag final : public IFunction
{
public:
    static constexpr auto name = "timeSeriesCopyTag";

    /// The index of the argument containing either the tags or a group.
    static constexpr size_t tags_argument_index = 0;

    /// `tags_collector_` is required only with groups.
    explicit FunctionTimeSeriesCopyTag(bool has_group_arguments_, std::shared_ptr<ContextTimeSeriesTagsCollector> tags_collector_ = nullptr)
        : has_group_arguments(has_group_arguments_)
        , tags_collector(std::move(tags_collector_))
    {
        chassert(!has_group_arguments || tags_collector);
    }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 3; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {2}; }

    /// With a group the function uses information stored in the query context, so it's deterministic only in the scope of the current query.
    [[nodiscard]] bool isDeterministic() const override { return !has_group_arguments; }
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return true; }

    /// With a group the result depends on the per-query tags collector populated by timeSeriesStoreTags().
    [[nodiscard]] bool isStateful() const override { return has_group_arguments; }

    /// With a group constant folding is disabled: the per-query tags collector is not populated at analysis time.
    [[nodiscard]] bool isSuitableForConstantFolding() const override { return !has_group_arguments; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return !has_group_arguments; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(UInt64, UInt64, const String) -> UInt64"
               " OR (Map(String, String) | Array(Tuple(String, String)), Map(String, String) | Array(Tuple(String, String)), const String) -> Map(String, String)";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        checkArgumentTypes(arguments);
        if (!has_group_arguments)
            return make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeString>());
        return make_intrusive<DataTypeUInt64>();
    }

    static void checkArgumentTypes(const ColumnsWithTypeAndName & arguments)
    {
        if (arguments.size() != 3)
        {
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Function {} must be called with three arguments: {}(dest_tags, src_tags, tag_to_copy)",
                            name, name);
        }
        TimeSeriesTagsFunctionHelpers::checkArgumentTypesForTagsArrayOrGroup(name, arguments, 0, 1);
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForConstTagName(name, arguments, 2);
    }

    using Group = ContextTimeSeriesTagsCollector::Group;

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /* result_type */, size_t input_rows_count) const override
    {
        auto tag_to_copy = TimeSeriesTagsFunctionHelpers::extractConstTagNameFromArgument(name, arguments, 2);

        if (!has_group_arguments)
        {
            auto dest_tags_vector = TimeSeriesTagsFunctionHelpers::extractTagsArrayFromArgument(name, arguments, 0);
            auto src_tags_vector = TimeSeriesTagsFunctionHelpers::extractTagsArrayFromArgument(name, arguments, 1);
            chassert(dest_tags_vector.size() == src_tags_vector.size());

            TimeSeriesTagsTransforms::CopyTag transform{tag_to_copy};
            for (size_t i = 0; i != dest_tags_vector.size(); ++i)
                dest_tags_vector[i] = transform(dest_tags_vector[i], src_tags_vector[i]);

            return TimeSeriesTagsFunctionHelpers::makeColumnForTagNamesAndValues(dest_tags_vector);
        }

        auto dest_groups = TimeSeriesTagsFunctionHelpers::extractGroupFromArgument(name, arguments, 0, /* return_single_element_if_const_column = */ true);
        auto src_groups = TimeSeriesTagsFunctionHelpers::extractGroupFromArgument(name, arguments, 1, /* return_single_element_if_const_column = */ true);
        chassert((dest_groups.size() == input_rows_count) || (dest_groups.size() == 1));
        chassert((src_groups.size() == input_rows_count) || (src_groups.size() == 1));

        VectorWithMemoryTracking<Group> new_groups;

        if ((dest_groups.size() == 1) && (src_groups.size() == 1))
            new_groups.assign(input_rows_count, tags_collector->copyTag(dest_groups[0], src_groups[0], tag_to_copy));
        else if (dest_groups.size() == 1)
            new_groups = tags_collector->copyTag(dest_groups[0], src_groups, tag_to_copy);
        else if (src_groups.size() == 1)
            new_groups = tags_collector->copyTag(dest_groups, src_groups[0], tag_to_copy);
        else
            new_groups = tags_collector->copyTag(dest_groups, src_groups, tag_to_copy);

        chassert(new_groups.size() == input_rows_count);
        return TimeSeriesTagsFunctionHelpers::makeColumnForGroup(new_groups);
    }

private:
    /// Whether the tags are specified as groups.
    const bool has_group_arguments;

    const std::shared_ptr<ContextTimeSeriesTagsCollector> tags_collector;
};


REGISTER_FUNCTION(TimeSeriesCopyTag)
{
    FunctionDocumentation::Description description = R"(
Copies a specified tag from one set of tags (`src_tags`) to another (`dest_tags`).
The function replaces any previous value of the copied tag in `dest_tags`.
If the copied tag is not present in `src_tags`, then the function will remove it from `dest_tags` as well.
The tags can also be passed as groups of tags (see [timeSeriesTagsToGroup](/reference/functions/regular-functions/time-series-functions#timeSeriesTagsToGroup)), then the function returns a group too.
Both `dest_tags` and `src_tags` must be passed the same way: either both as tags or both as groups.
The function mimics the copying logic of the prometheus
[group left/group right](https://prometheus.io/docs/prometheus/latest/querying/operators/#group-modifiers) modifiers.
    )";
    FunctionDocumentation::Syntax syntax = "timeSeriesCopyTag(dest_tags, src_tags, tag_to_copy)";
    FunctionDocumentation::Arguments arguments = {
        {"dest_tags", "The destination set of tags: a map of tag names to tag values or an array of pairs (tag_name, tag_value). A group of tags is also accepted.", {"Map(String, String)", "Array(Tuple(String, String))", "UInt64"}},
        {"src_tags", "The source set of tags, passed the same way as `dest_tags`.", {"Map(String, String)", "Array(Tuple(String, String))", "UInt64"}},
        {"tag_to_copy", "The name of a tag to copy.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {
        "The tags from `dest_tags` along with the tag copied from `src_tags`. If groups were passed then a group is returned.", {"Map(String, String)", "UInt64"}
    };
    FunctionDocumentation::Examples examples = {
    {
        "Example",
        R"(
SELECT timeSeriesCopyTag(map('__name__', 'http_requests_count', 'env', 'dev'),
                         map('__name__', 'http_codes', 'code', '404'),
                         '__name__') AS tags
        )",
        R"(
┌─tags──────────────────────────────────┐
│ {'__name__':'http_codes','env':'dev'} │
└───────────────────────────────────────┘
        )"
    },
    {
        "Tags passed as a group",
        R"(
SELECT timeSeriesTagsToGroup([('region', 'eu'), ('env', 'dev')], '__name__', 'http_requests_count') AS dest_group,
       timeSeriesTagsToGroup([('code', '404'), ('message', 'Page not found')], '__name__', 'http_codes') AS src_group,
       timeSeriesCopyTag(dest_group, src_group, '__name__') AS result_group,
       timeSeriesGroupToTags(result_group)
        )",
        R"(
┌─dest_group─┬─src_group─┬─result_group─┬─timeSeriesGroupToTags(result_group)─────────────────┐
│          1 │         2 │            3 │ {'__name__':'http_codes','env':'dev','region':'eu'} │
└────────────┴───────────┴──────────────┴─────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::TimeSeries;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<TimeSeriesTagsArrayOrGroupOverloadResolver<FunctionTimeSeriesCopyTag>>(documentation);
}

}
