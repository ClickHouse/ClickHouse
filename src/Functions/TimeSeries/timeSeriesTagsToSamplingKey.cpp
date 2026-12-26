#include <Functions/FunctionFactory.h>

#include <Columns/ColumnsNumber.h>
#include <Core/TimeSeries/getTimeSeriesTagsSamplingKey.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/IFunction.h>
#include <Functions/TimeSeries/TimeSeriesTagsFunctionHelpers.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace
{

/// Function timeSeriesTagsToSamplingKey([('tag_name_1', 'tag_value_1'), ...], 'tag_name_2', 'tag_value_2', ...)
/// returns a stable UInt64 hash derived from the specified tags.
/// The value is intended as a deterministic sort key for sampling operations
/// like `limitk` and `limit_ratio`, where Prometheus requires a "deterministic pseudo-random" order.
class FunctionTimeSeriesTagsToSamplingKey final : public IFunction
{
public:
    static constexpr auto name = "timeSeriesTagsToSamplingKey";

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionTimeSeriesTagsToSamplingKey>(); }

    [[nodiscard]] String getName() const override { return name; }

    /// The first argument is the tags array, optionally followed by separate (name, value) pairs.
    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }

    [[nodiscard]] bool isDeterministic() const override { return true; }

    /// Allows NULLs as a way to specify that some tags don't have values.
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }

    /// The default value of a `LowCardinality` dictionary is an empty string, which isn't a valid tag name.
    [[nodiscard]] bool canBeExecutedOnDefaultArguments() const override { return false; }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(Array(Tuple(String, String)) | Map(String, String) | Nothing,"
               " [T1 : MaybeNullable(StringOrFixedString | IsNothing),"
               " V1 : MaybeNullable(StringOrFixedString | IsNothing)], ...) -> UInt64";
    }

    /// The signature above is only for documentation: it can't express all the accepted types of tags
    /// (`FixedString`, `Nullable`, `LowCardinality`). The arguments are checked by the function itself,
    /// also when only their types are known.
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
                            "Function {} must be called with at least one argument: "
                            "{}([('tag_name_1', 'tag_value_1'), ...], 'tag_name_2', 'tag_value_2', ...)",
                            name, name);
        }
        TimeSeriesTagsFunctionHelpers::checkArgumentTypesForTagNamesAndValues(name, arguments, 0);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /* result_type */, size_t input_rows_count) const override
    {
        auto tags_vector = TimeSeriesTagsFunctionHelpers::extractTagNamesAndValuesFromArguments(name, arguments, 0);

        auto result_column = ColumnUInt64::create();
        auto & sampling_keys = result_column->getData();
        sampling_keys.reserve(tags_vector.size());
        for (const auto & tags : tags_vector)
            sampling_keys.push_back(getTimeSeriesTagsSamplingKey(*tags));

        chassert(result_column->size() == input_rows_count);
        return result_column;
    }
};

}


REGISTER_FUNCTION(TimeSeriesTagsToSamplingKey)
{
    FunctionDocumentation::Description description = R"(
Returns a stable `UInt64` sampling key derived from a set of tags.
The tags are specified as an array of `(tag_name, tag_value)` pairs or a map, optionally followed by separate tag name/value arguments.
Tags with empty values are ignored.

The value is deterministic: identical input tags always produce the same key.
It's intended as a sort key for sampling operators like `limitk` and `limit_ratio`.

The function [timeSeriesGroupToSamplingKey](/reference/functions/regular-functions/time-series-functions#timeSeriesGroupToSamplingKey) returns the same sampling key for a group of tags.
    )";
    FunctionDocumentation::Syntax syntax = "timeSeriesTagsToSamplingKey(tags, tag_name_1, tag_value_1, tag_name_2, tag_value_2, ...)";
    FunctionDocumentation::Arguments arguments = {
        {"tags", "A set of tags: a map of tag names to tag values or an array of pairs (tag_name, tag_value).", {"Map(String, String)", "Array(Tuple(String, String))", "NULL"}},
        {"tag_name_i", "The name of a tag.", {"String", "FixedString"}},
        {"tag_value_i", "The value of a tag.", {"String", "FixedString", "Nullable(String)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {
        "A stable `UInt64` hash derived from the tags.",
        {"UInt64"}
    };
    FunctionDocumentation::Examples examples = {
    {
        "Example",
        R"(
SELECT timeSeriesTagsToSamplingKey(map('__name__', 'http_requests_count', 'env', 'dev', 'region', 'eu')) AS sampling_key
        )",
        R"(
┌─────────sampling_key─┐
│ 15511321834549144507 │
└──────────────────────┘
        )"
    },
    {
        "Tags passed as separate arguments",
        R"(
SELECT timeSeriesTagsToSamplingKey([('region', 'eu'), ('env', 'dev')], '__name__', 'http_requests_count') AS sampling_key
        )",
        R"(
┌─────────sampling_key─┐
│ 15511321834549144507 │
└──────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {27, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::TimeSeries;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionTimeSeriesTagsToSamplingKey>(documentation);
}

}
