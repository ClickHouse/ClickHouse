#include <Functions/FunctionFactory.h>

#include <Functions/TimeSeries/TimeSeriesTagsFunctionHelpers.h>
#include <Columns/IColumn.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/ContextTimeSeriesTagsCollector.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int THERE_IS_NO_QUERY;
}

/// Function timeSeriesTagsToGroup([('tag_name_1', 'tag_value_1'), ...], 'tag_name_2', 'tag_value_2', ...)
/// returns a group assigned to the specified set of tags.
class FunctionTimeSeriesTagsToGroup final : public IFunction
{
public:
    static constexpr auto name = "timeSeriesTagsToGroup";

    static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionTimeSeriesTagsToGroup>(context); }
    /// The creation context may expire before execution; without a query context only the signature is usable.
    explicit FunctionTimeSeriesTagsToGroup(const ContextPtr & context)
        : tags_collector(context->hasQueryContext() ? TimeSeriesTagsFunctionHelpers::getQueryTagsCollector(context) : nullptr)
    {
    }

    [[nodiscard]] String getName() const override { return name; }

    /// There should be 1 or more arguments.
    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }

    /// Function timeSeriesTagsToGroup uses information stored in the query context, it's deterministic in the scope of the current query.
    [[nodiscard]] bool isDeterministic() const override { return false; }
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return true; }

    /// This function allows NULLs as a way to specify that some tags don't have values.
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }

    /// The default value of a `LowCardinality` dictionary is an empty string, which isn't a valid tag name.
    [[nodiscard]] bool canBeExecutedOnDefaultArguments() const override { return false; }

    /// Stateful: result depends on the per-query tags collector populated by timeSeriesStoreTags().
    [[nodiscard]] bool isStateful() const override { return true; }

    /// Disable constant folding: the per-query tags collector is not populated at analysis time.
    [[nodiscard]] bool isSuitableForConstantFolding() const override { return false; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    /// Declarative signature — accepts an array of (tag_name, tag_value)
    /// pairs followed by zero or more loose (name, value) string pairs. The
    /// mandatory prefix is just `tags_array`; the loose pairs are an optional
    /// group repeated by the ellipsis. Writing the pair as a bracketed
    /// `[T1, V1]` group keeps the preceding `tags_array` argument out of the
    /// repeated unit (the ellipsis-walk-back would otherwise fold the adjacent
    /// `Array(...) | Nothing` argument into it), so the accepted arities are
    /// `1 + 2 * N` and a call like `timeSeriesTagsToGroup([])` is valid.
    [[nodiscard]] String getSignatureString() const override
    {
        return "(Array(Tuple(String, String)) | Map(String, String) | Nothing,"
               " [T1 : MaybeNullable(StringOrFixedString | IsNothing),"
               " V1 : MaybeNullable(StringOrFixedString | IsNothing)], ...) -> UInt64";
    }

    /// The declarative signature above is documentation-only — the `tags_array` matcher is
    /// narrower than the helper's accepted shapes (`FixedString`-element / `Nullable` /
    /// `LowCardinality` wrappers), which the DSL cannot yet express. The `ColumnsWithTypeAndName`
    /// override below is authoritative (it runs the helper). Route the types-only path to it too,
    /// so the base `IFunction::getReturnTypeImpl(DataTypes)` fallback never applies the
    /// approximate signature string as a validator.
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        ColumnsWithTypeAndName columns;
        columns.reserve(arguments.size());
        for (const auto & type : arguments)
            columns.emplace_back(nullptr, type, String{});
        return getReturnTypeImpl(columns);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        checkArgumentTypes(arguments);
        return make_intrusive<DataTypeUInt64>();
    }

    static void checkArgumentTypes(const ColumnsWithTypeAndName & arguments)
    {
        if (arguments.empty())
        {
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Function {} must be called with at least 1 arguments: {}([('tag_name_1', 'tag_value_1), ...], 'tag_name_2', 'tag_value_2', ...)",
                            name, name);
        }
        TimeSeriesTagsFunctionHelpers::checkArgumentTypesForTagNamesAndValues(name, arguments, 0);
    }

    /// A dry run is used to compute headers / partial results during query planning
    /// (e.g. constant folding in `tryMergeExpressions`). The real group lookup only needs to happen
    /// at execution time, so the dry run returns a column of the right type without consulting
    /// the collector.
    [[nodiscard]] ColumnPtr executeImplDryRun(const ColumnsWithTypeAndName & /*arguments*/, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        return result_type->createColumn()->cloneResized(input_rows_count);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /* result_type */, size_t input_rows_count) const override
    {
        if (!tags_collector)
            throw Exception(ErrorCodes::THERE_IS_NO_QUERY, "Function {} can be executed only in a query", name);

        auto tags_vector = TimeSeriesTagsFunctionHelpers::extractTagNamesAndValuesFromArguments(name, arguments, 0);

        auto groups = tags_collector->getGroupForTags(tags_vector);
        chassert(groups.size() == input_rows_count);

        return TimeSeriesTagsFunctionHelpers::makeColumnForGroup(groups);
    }

private:
    const std::shared_ptr<ContextTimeSeriesTagsCollector> tags_collector;
};


REGISTER_FUNCTION(TimeSeriesTagsToGroup)
{
    FunctionDocumentation::Description description = R"(
Returns a group of tags associated with specified tags.
If the same group of tags is found multiple times during the query execution, the function returns the same group.
For an empty set of tags the function always returns 0.
See also function [timeSeriesGroupToTags()](/reference/functions/regular-functions/time-series-functions#timeSeriesGroupToTags).
    )";
    FunctionDocumentation::Syntax syntax = "timeSeriesTagsToGroup(tags_array, tag_name_1, tag_value_1, tag_name2, tag_value2, ...)";
    FunctionDocumentation::Arguments arguments = {
        {"tags_array", "Array of pairs (tag_name, tag_value) or a map of tag names to tag values.", {"Array(Tuple(String, String))", "Map(String, String)", "NULL"}},
        {"tag_name_i", "The name of a tag.", {"String", "FixedString"}},
        {"tag_value_i", "The value of a tag.", {"String", "FixedString", "Nullable(String)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {
        "Returns a group of tags associated with the specified tags.", {"UInt64"}
    };
    FunctionDocumentation::Examples examples = {
    {
        "Example",
        R"(
SELECT timeSeriesTagsToGroup([('region', 'eu'), ('env', 'dev')], '__name__', 'http_requests_count') AS group1,
       timeSeriesTagsToGroup([], '__name__', 'http_failures') AS group2,
       timeSeriesTagsToGroup([]) AS empty_group,
       timeSeriesTagsToGroup([], '__name__', 'http_failures') AS same_group2,
       throwIf(same_group2 != group2),
       timeSeriesGroupToTags(group2)
        )",
        R"(
┌─group1─┬─group2─┬─empty_group─┬─same_group2─┬─throwIf(notEquals(same_group2, group2))─┬─timeSeriesGroupToTags(group2)─┐
│      1 │      2 │           0 │           2 │                                       0 │ {'__name__':'http_failures'}  │
└────────┴────────┴─────────────┴─────────────┴─────────────────────────────────────────┴───────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::TimeSeries;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionTimeSeriesTagsToGroup>(documentation);
}

}
