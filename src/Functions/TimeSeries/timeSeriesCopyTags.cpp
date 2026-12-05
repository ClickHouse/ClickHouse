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

/// Function timeSeriesCopyTags(dest_group, src_group, ['tag_name_1', 'tag_name_2', ...])
/// copies specified tags from the `src` group to the `dest` group, and returns the new tags group.
/// The function also accepts two sets of tags instead of two groups, and then it returns a set of tags.
class FunctionTimeSeriesCopyTags final : public TimeSeriesTagsFunctionBase
{
public:
    static constexpr auto name = "timeSeriesCopyTags";

    /// The index of the argument containing either a group or a set of tags.
    static constexpr size_t tags_argument_index = 0;

    using TimeSeriesTagsFunctionBase::TimeSeriesTagsFunctionBase;

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 3; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {2}; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(UInt64, UInt64, const Array(String | IsNothing)) -> UInt64"
               " OR (Map(String, String) | Array(Tuple(String, String)), Map(String, String) | Array(Tuple(String, String)), const Array(String | IsNothing)) -> Map(String, String)";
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
        if (arguments.size() != 3)
        {
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Function {} must be called with three arguments: {}(dest_group, src_group, tags_to_copy)",
                            name, name);
        }
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForGroupOrTags(name, arguments, 0);
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForGroupOrTags(name, arguments, 1);
        TimeSeriesTagsFunctionHelpers::checkArgumentTypesForSameTagsArgumentKind(name, arguments, 0, 1);
        TimeSeriesTagsFunctionHelpers::checkArgumentTypeForConstTagNames(name, arguments, 2);
    }

    using Group = ContextTimeSeriesTagsCollector::Group;

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /* result_type */, size_t input_rows_count) const override
    {
        auto tags_to_copy = TimeSeriesTagsFunctionHelpers::extractConstTagNamesFromArgument(name, arguments, 2);

        if (kind == TagsArgumentKind::Tags)
        {
            auto dest_tags_vector = TimeSeriesTagsFunctionHelpers::extractTagsFromArgument(name, arguments, 0);
            auto src_tags_vector = TimeSeriesTagsFunctionHelpers::extractTagsFromArgument(name, arguments, 1);
            chassert(dest_tags_vector.size() == src_tags_vector.size());

            TimeSeriesTagsTransforms::CopyTags transform{tags_to_copy};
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
            new_groups.assign(input_rows_count, tags_collector->copyTags(dest_groups[0], src_groups[0], tags_to_copy));
        else if (dest_groups.size() == 1)
            new_groups = tags_collector->copyTags(dest_groups[0], src_groups, tags_to_copy);
        else if (src_groups.size() == 1)
            new_groups = tags_collector->copyTags(dest_groups, src_groups[0], tags_to_copy);
        else
            new_groups = tags_collector->copyTags(dest_groups, src_groups, tags_to_copy);

        chassert(new_groups.size() == input_rows_count);
        return TimeSeriesTagsFunctionHelpers::makeColumnForGroup(new_groups);
    }
};


REGISTER_FUNCTION(TimeSeriesCopyTags)
{
    FunctionDocumentation::Description description = R"(
Copies specified tags from one group of tags (`src_group`) to another (`dest_group`).
The function replaces any previous values of the copied tags in `dest_group`.
If some of the copied tags don't present in `src_group` then the function will remove them in `dest_group` as well.
Instead of two groups the function also accepts the tags themselves: maps of tag names to tag values or arrays of pairs (tag_name, tag_value).
In that case the function returns the tags as a map and doesn't use the tags stored in the query context.
Both `dest_group` and `src_group` must be specified the same way: either both as groups or both as tags.
The function mimics the copying logic of the prometheus
[group left/group right](https://prometheus.io/docs/prometheus/latest/querying/operators/#group-modifiers) modifiers.
    )";
    FunctionDocumentation::Syntax syntax = "timeSeriesCopyTags(dest_group, src_group, tags_to_copy)";
    FunctionDocumentation::Arguments arguments = {
        {"dest_group", "The destination group of tags, or the destination tags themselves.", {"UInt64", "Map(String, String)", "Array(Tuple(String, String))"}},
        {"src_group", "The source group of tags, or the source tags themselves.", {"UInt64", "Map(String, String)", "Array(Tuple(String, String))"}},
        {"tags_to_copy", "The names of tags to copy.", {"Array(String)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {
        "Returns a group of tags containing the tags from `dest_group` along with the copied tags from `src_group`. The tags themselves are returned if the tags were passed instead of groups.", {"UInt64", "Map(String, String)"}
    };
    FunctionDocumentation::Examples examples = {
    {
        "Example",
        R"(
SELECT timeSeriesTagsToGroup([('region', 'eu'), ('env', 'dev')], '__name__', 'http_requests_count') AS dest_group,
       timeSeriesTagsToGroup([('code', '404'), ('message', 'Page not found')], '__name__', 'http_codes') AS src_group,
       timeSeriesCopyTags(dest_group, src_group, ['__name__', 'code', 'env']) AS result_group,
       timeSeriesGroupToTags(result_group)
        )",
        R"(
┌─dest_group─┬─src_group─┬─result_group─┬─timeSeriesGroupToTags(result_group)──────────────────┐
│          1 │         2 │            3 │ {'__name__':'http_codes','code':'404','region':'eu'} │
└────────────┴───────────┴──────────────┴──────────────────────────────────────────────────────┘
        )"
    },
    {
        "Tags passed as a map",
        R"(
SELECT timeSeriesCopyTags(map('__name__', 'http_requests_count', 'env', 'dev', 'region', 'eu'),
                          map('__name__', 'http_codes', 'code', '404'),
                          ['__name__', 'code', 'env']) AS tags
        )",
        R"(
┌─tags─────────────────────────────────────────────────┐
│ {'__name__':'http_codes','code':'404','region':'eu'} │
└──────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::TimeSeries;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<TimeSeriesTagsFunctionOverloadResolver<FunctionTimeSeriesCopyTags>>(documentation);
}

}
