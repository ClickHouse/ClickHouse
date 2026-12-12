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

/// Function timeSeriesReplaceTag(tags, 'dest_tag', 'replacement', 'src_tag', 'regex')
/// matches the regular expression `regex` against the value of the tag `src_tag`.
/// If it matches, the value of the tag `dest_tag` in the returned tags will be the expansion of `replacement`,
/// together with the original tags in the input.
/// The function also accepts a group of tags instead of the tags, and then it returns a group.
class FunctionTimeSeriesReplaceTag final : public IFunction
{
public:
    static constexpr auto name = "timeSeriesReplaceTag";

    /// The index of the argument containing either the tags or a group.
    static constexpr size_t tags_argument_index = 0;

    /// `tags_collector_` is required only with a group.
    explicit FunctionTimeSeriesReplaceTag(bool has_group_argument_, std::shared_ptr<ContextTimeSeriesTagsCollector> tags_collector_ = nullptr)
        : has_group_argument(has_group_argument_)
        , tags_collector(std::move(tags_collector_))
    {
        chassert(!has_group_argument || tags_collector);
    }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 5; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1, 2, 3, 4}; }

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
        return "(UInt64, const String, const String, const String, const String) -> UInt64"
               " OR (Map(String, String) | Array(Tuple(String, String)), const String, const String, const String, const String) -> Map(String, String)";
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
        if (arguments.size() != 5)
        {
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Function {} must be called with five arguments: {}(tags, dest_tag, replacement, src_tag, regex)",
                            name, name);
        }
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForTagsArrayOrGroup(name, arguments, 0);
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForConstTagName(name, arguments, 1);
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForConstString(name, arguments, 2);
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForConstTagName(name, arguments, 3);
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForConstString(name, arguments, 4);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /* result_type */, size_t input_rows_count) const override
    {
        auto dest_tag = TimeSeriesTagsFunctionHelpers::extractConstTagNameFromArgument(name, arguments, 1);
        auto replacement = TimeSeriesTagsFunctionHelpers::extractConstStringFromArgument(name, arguments, 2);

        /// We need to allow empty src_tag here.
        /// Empty src_tag is allowed in PromQL label_replace() — Prometheus validates only the
        /// destination label name, but not the source label name, and reads a missing source label as "".
        /// Also there is a known trick - label_replace(v, new_tag_name, new_tag_value, "", "")
        /// adds a new tag with constant value.
        auto src_tag = TimeSeriesTagsFunctionHelpers::extractConstStringFromArgument(name, arguments, 3);

        auto regex = TimeSeriesTagsFunctionHelpers::extractConstStringFromArgument(name, arguments, 4);

        if (!has_group_argument)
            return TimeSeriesTagsFunctionHelpers::transformTagsArrayFromArgument(name, arguments, 0, TimeSeriesTagsTransforms::ReplaceTag{dest_tag, replacement, src_tag, regex});

        auto old_groups = TimeSeriesTagsFunctionHelpers::extractGroupFromArgument(name, arguments, 0);
        auto new_groups = tags_collector->replaceTag(old_groups, dest_tag, replacement, src_tag, regex);
        chassert(new_groups.size() == input_rows_count);

        return TimeSeriesTagsFunctionHelpers::makeColumnForGroup(new_groups);
    }

private:
    /// Whether the tags are specified as a group.
    const bool has_group_argument;

    const std::shared_ptr<ContextTimeSeriesTagsCollector> tags_collector;
};


REGISTER_FUNCTION(TimeSeriesReplaceTag)
{
    FunctionDocumentation::Description description = R"(
Matches the regular expression `regex` against the value of the tag `src_tag`.
If it matches, the value of the tag `dest_tag` in the returned tags will be the expansion of `replacement`,
together with the original tags in the input.
The tags can also be passed as a group of tags (see [timeSeriesTagsToGroup](/reference/functions/regular-functions/time-series-functions#timeSeriesTagsToGroup)), then the function returns a group too.
This function mimics the logic of the prometheus function
[label_replace()](https://prometheus.io/docs/prometheus/latest/querying/functions/#label_replace).
    )";
    FunctionDocumentation::Syntax syntax = "timeSeriesReplaceTag(tags, dest_tag, replacement, src_tag, regex)";
    FunctionDocumentation::Arguments arguments = {
        {"tags", "A set of tags: a map of tag names to tag values or an array of pairs (tag_name, tag_value). A group of tags is also accepted.", {"Map(String, String)", "Array(Tuple(String, String))", "UInt64"}},
        {"dest_tag", "The name of a destination tag.", {"String"}},
        {"replacement", "A replacement pattern, can contain $1, $2 or $name to refer capturing groups in the regular expression 'regex'.", {"String"}},
        {"src_tag", "The name of a tag which value is used to match the regular expression 'regex'.", {"String"}},
        {"regex", "A regular expression.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {
        "The tags with maybe `dest_tag` added. If a group was passed then a group is returned.", {"Map(String, String)", "UInt64"}
    };
    FunctionDocumentation::Examples examples = {
    {
        "Example",
        R"(
SELECT timeSeriesReplaceTag(map('__name__', 'up', 'service', 'a:c'), 'foo', '$1', 'service', '(.*):.*') AS tags
        )",
        R"(
┌─tags────────────────────────────────────────┐
│ {'__name__':'up','foo':'a','service':'a:c'} │
└─────────────────────────────────────────────┘
        )"
    },
    {
        "Tags passed as a group",
        R"(
SELECT timeSeriesTagsToGroup([('__name__', 'up'), ('job', 'api-server'), ('service', 'a:c')]) AS group,
       timeSeriesReplaceTag(group, 'foo', '$1', 'service', '(.*):.*') AS result_group,
       timeSeriesGroupToTags(result_group)
        )",
        R"(
┌─group─┬─result_group─┬─timeSeriesGroupToTags(result_group)────────────────────────────┐
│     1 │            2 │ {'__name__':'up','foo':'a','job':'api-server','service':'a:c'} │
└───────┴──────────────┴────────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::TimeSeries;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<TimeSeriesTagsArrayOrGroupOverloadResolver<FunctionTimeSeriesReplaceTag>>(documentation);
}

}
