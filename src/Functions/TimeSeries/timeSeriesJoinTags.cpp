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

/// Function timeSeriesJoinTags(<group>, 'dest_tag', 'separator', ['src_tag_1', 'src_tag_2', ...])
/// joins all the values of all the `src_tags` using `separator` and returns a new group with the tag `dest_tag` set to the joined value.
/// The function also accepts a set of tags instead of a group, and then it returns a set of tags.
class FunctionTimeSeriesJoinTags final : public TimeSeriesTagsFunctionBase
{
public:
    static constexpr auto name = "timeSeriesJoinTags";

    /// The index of the argument containing either a group or a set of tags.
    static constexpr size_t tags_argument_index = 0;

    using TimeSeriesTagsFunctionBase::TimeSeriesTagsFunctionBase;

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 4; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(UInt64, const String, const String, const Array(String | IsNothing)) -> UInt64"
               " OR (Map(String, String) | Array(Tuple(String, String)), const String, const String, const Array(String | IsNothing)) -> Map(String, String)";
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
        if (arguments.size() != 4)
        {
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Function {} must be called with four arguments: {}(group, dest_tag, separator, src_tags)",
                            name, name);
        }
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForGroupOrTags(name, arguments, 0);
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForConstTagName(name, arguments, 1);
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForConstString(name, arguments, 2);
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForConstTagNames(name, arguments, 3);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /* result_type */, size_t input_rows_count) const override
    {
        auto dest_tag = TimeSeriesTagsFunctionHelpers::extractConstTagNameFromArgument(name, arguments, 1);
        auto separator = TimeSeriesTagsFunctionHelpers::extractConstStringFromArgument(name, arguments, 2);
        auto src_tags = TimeSeriesTagsFunctionHelpers::extractConstTagNamesFromArgument(name, arguments, 3);

        if (kind == TagsArgumentKind::Tags)
            return TimeSeriesTagsFunctionHelpers::transformTagsFromArgument(name, arguments, 0, TimeSeriesTagsTransforms::JoinTags{dest_tag, separator, src_tags});

        auto old_groups = TimeSeriesTagsFunctionHelpers::extractGroupFromArgument(name, arguments, 0);
        auto new_groups = tags_collector->joinTags(old_groups, dest_tag, separator, src_tags);
        chassert(new_groups.size() == input_rows_count);

        return TimeSeriesTagsFunctionHelpers::makeColumnForGroup(new_groups);
    }
};


REGISTER_FUNCTION(TimeSeriesJoinTags)
{
    FunctionDocumentation::Description description = R"(
Joins the values of specified tags extracted from a group of tags.
The function inserts a separator between joined values and returns a new group of tags
with the tag `dest_tag` set to the joined value.
Instead of a group the function also accepts the tags themselves: a map of tag names to tag values or an array of pairs (tag_name, tag_value).
In that case the function returns the tags as a map and doesn't use the tags stored in the query context.
This function mimics the logic of the prometheus function
[label_join()](https://prometheus.io/docs/prometheus/latest/querying/functions/#label_join).
)";
    FunctionDocumentation::Syntax syntax = "timeSeriesJoinTags(group, dest_tag, separator, src_tags)";
    FunctionDocumentation::Arguments arguments = {
        {"group", "A group of tags, or the tags themselves.", {"UInt64", "Map(String, String)", "Array(Tuple(String, String))"}},
        {"dest_tag", "The name of a tag with the joined result which will be added to the `group`.", {"String"}},
        {"separator", "A separator to insert between joined values.", {"String"}},
        {"src_tags", "The names of source tags with values which will be joined.", {"Array(String)"}}};
    FunctionDocumentation::ReturnedValue returned_value = {
        "Returns a new group of tags with the `dest_tag` tag set to the joined result, or the tags themselves if the tags were passed instead of a group.", {"UInt64", "Map(String, String)"}
    };
    FunctionDocumentation::Examples examples = {
    {
        "Example",
        R"(
SELECT timeSeriesTagsToGroup([('__name__', 'up'), ('job', 'api-server'), ('src1', 'a'), ('src2', 'b'), ('src3', 'c')]) AS group,
       timeSeriesJoinTags(group, 'foo', ',', ['src1', 'src2', 'src3']) AS result_group,
       timeSeriesGroupToTags(result_group)
        )",
        R"(
┌─group─┬─result_group─┬─timeSeriesGroupToTags(result_group)─────────────────────────────────────────────────┐
│     1 │            2 │ {'__name__':'up','foo':'a,b,c','job':'api-server','src1':'a','src2':'b','src3':'c'} │
└───────┴──────────────┴─────────────────────────────────────────────────────────────────────────────────────┘
        )"
    },
    {
        "Tags passed as a map",
        R"(
SELECT timeSeriesJoinTags(map('__name__', 'up', 'src1', 'a', 'src2', 'b'), 'foo', ',', ['src1', 'src2']) AS tags
        )",
        R"(
┌─tags────────────────────────────────────────────────┐
│ {'__name__':'up','foo':'a,b','src1':'a','src2':'b'} │
└─────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::TimeSeries;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<TimeSeriesTagsFunctionOverloadResolver<FunctionTimeSeriesJoinTags>>(documentation);
}

}
