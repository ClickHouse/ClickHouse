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

/// Function timeSeriesReplaceTag(group, 'dest_tag', 'replacement', 'src_tag', 'regex')
/// matches the regular expression `regex` against the value of the tag `src_tag`.
/// If it matches, the value of the tag `dest_tag` in the returned group will be the expansion of `replacement`,
/// together with the original tags in the input.
/// The function also accepts a set of tags instead of a group, and then it returns a set of tags.
class FunctionTimeSeriesReplaceTag final : public TimeSeriesTagsFunctionBase
{
public:
    static constexpr auto name = "timeSeriesReplaceTag";

    /// The index of the argument containing either a group or a set of tags.
    static constexpr size_t tags_argument_index = 0;

    using TimeSeriesTagsFunctionBase::TimeSeriesTagsFunctionBase;

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 5; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(UInt64, const String, const String, const String, const String) -> UInt64"
               " OR (Map(String, String) | Array(Tuple(String, String)), const String, const String, const String, const String) -> Map(String, String)";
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
        if (arguments.size() != 5)
        {
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Function {} must be called with five arguments: {}(group, dest_tag, replacement, src_tag, regex)",
                            name, name);
        }
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForGroupOrTags(name, arguments, 0);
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

        if (kind == TagsArgumentKind::Tags)
            return TimeSeriesTagsFunctionHelpers::transformTagsFromArgument(name, arguments, 0, TimeSeriesTagsTransforms::ReplaceTag{dest_tag, replacement, src_tag, regex});

        auto old_groups = TimeSeriesTagsFunctionHelpers::extractGroupFromArgument(name, arguments, 0);
        auto new_groups = tags_collector->replaceTag(old_groups, dest_tag, replacement, src_tag, regex);
        chassert(new_groups.size() == input_rows_count);

        return TimeSeriesTagsFunctionHelpers::makeColumnForGroup(new_groups);
    }
};


REGISTER_FUNCTION(TimeSeriesReplaceTag)
{
    FunctionDocumentation::Description description = R"(
Matches the regular expression `regex` against the value of the tag `src_tag`.
If it matches, the value of the tag `dest_tag` in the returned group will be the expansion of `replacement`,
together with the original tags in the input.
Instead of a group the function also accepts the tags themselves: a map of tag names to tag values or an array of pairs (tag_name, tag_value).
In that case the function returns the tags as a map and doesn't use the tags stored in the query context.
This function mimics the logic of the prometheus function
[label_replace()](https://prometheus.io/docs/prometheus/latest/querying/functions/#label_replace).
    )";
    FunctionDocumentation::Syntax syntax = "timeSeriesReplaceTag(group, dest_tag, replacement, src_tag, regex)";
    FunctionDocumentation::Arguments arguments = {
        {"group", "A group of tags, or the tags themselves.", {"UInt64", "Map(String, String)", "Array(Tuple(String, String))"}},
        {"dest_tag", "The name of a destination tag to get the result group.", {"String"}},
        {"replacement", "A replacement pattern, can contain $1, $2 or $name to refer capturing groups in the regular expression 'regex'.", {"String"}},
        {"src_tag", "The name of a tag which value is used to match the regular expression 'regex'.", {"String"}},
        {"regex", "A regular expression.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {
        "A new group of tags with maybe `dest_tag` added, or the tags themselves if the tags were passed instead of a group.", {"UInt64", "Map(String, String)"}
    };
    FunctionDocumentation::Examples examples = {
    {
        "Example",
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
    },
    {
        "Tags passed as a map",
        R"(
SELECT timeSeriesReplaceTag(map('__name__', 'up', 'service', 'a:c'), 'foo', '$1', 'service', '(.*):.*') AS tags
        )",
        R"(
┌─tags────────────────────────────────────────┐
│ {'__name__':'up','foo':'a','service':'a:c'} │
└─────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::TimeSeries;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<TimeSeriesTagsFunctionOverloadResolver<FunctionTimeSeriesReplaceTag>>(documentation);
}

}
