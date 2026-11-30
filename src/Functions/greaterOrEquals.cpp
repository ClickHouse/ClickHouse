#include <Functions/FunctionFactory.h>
#include <Functions/FunctionResultSetting.h>
#include <Core/Settings.h>
#include <Functions/FunctionsComparison.h>
#include <Functions/FunctionsLogical.h>

namespace DB
{

using FunctionGreaterOrEquals = FunctionComparison<GreaterOrEqualsOp, NameGreaterOrEquals>;
using FunctionGreater = FunctionComparison<GreaterOp, NameGreater>;
using FunctionEquals = FunctionComparison<EqualsOp, NameEquals>;

/// Instantiated in greater.cpp and equals.cpp.
extern template class FunctionComparison<GreaterOp, NameGreater>;
extern template class FunctionComparison<EqualsOp, NameEquals>;

namespace Setting
{
extern const SettingsBool decimal_check_overflow;
extern const SettingsBool validate_enum_literals_in_operators;
extern const SettingsBool use_variant_default_implementation_for_comparisons;
extern const SettingsDateTimeInputFormat cast_string_to_date_time_mode;
extern const SettingsDateTimeOverflowBehavior date_time_overflow_behavior;
extern const SettingsTimezone session_timezone;
extern const SettingsString bool_true_representation;
extern const SettingsString bool_false_representation;
extern const SettingsBool precise_float_parsing;
}

constexpr FunctionResultSetting result_settings[] = {Setting::decimal_check_overflow, Setting::validate_enum_literals_in_operators, Setting::use_variant_default_implementation_for_comparisons, Setting::cast_string_to_date_time_mode, Setting::date_time_overflow_behavior, Setting::session_timezone,
    Setting::bool_true_representation, Setting::bool_false_representation, Setting::precise_float_parsing};

REGISTER_FUNCTION(GreaterOrEquals)
{
    // Documentation for greaterOrEquals
    FunctionDocumentation::Description description = "Compares two values for greater-than-or-equal-to relation.";
    FunctionDocumentation::Syntax syntax = R"(
    greaterOrEquals(a, b)
    -- a >= b
)";
    FunctionDocumentation::Arguments arguments = {
        {"a", "First value.<sup>[*](#comparison-rules)</sup>"},
        {"b", "Second value.<sup>[*](#comparison-rules)</sup>"}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns `1` if `a` is greater than or equal to `b`, otherwise `0`", {"UInt8"}};
    FunctionDocumentation::Examples examples = {
        {"Usage example", "SELECT 2 >= 1, 2 >= 2, 1 >= 2;", R"(
┌─greaterOrEquals(2, 1)─┬─greaterOrEquals(2, 2)─┬─greaterOrEquals(1, 2)─┐
│                     1 │                     1 │                     0 │
└───────────────────────┴───────────────────────┴───────────────────────┘
)"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Comparison;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
    factory.registerFunction(FunctionGreaterOrEquals::name, &FunctionGreaterOrEquals::create, documentation, FunctionFactory::Case::Sensitive, result_settings);
}

template <>
ColumnPtr FunctionComparison<GreaterOrEqualsOp, NameGreaterOrEquals>::executeTupleImpl(
    const ColumnsWithTypeAndName & x, const ColumnsWithTypeAndName & y, size_t tuple_size, size_t input_rows_count) const
{

    FunctionOverloadResolverPtr greater
        = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionGreater>(params));

    FunctionOverloadResolverPtr greater_or_equals
        = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionGreaterOrEquals>(params));

    FunctionOverloadResolverPtr func_builder_or
        = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionOr>());

    FunctionOverloadResolverPtr func_builder_and
        = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionAnd>());

    FunctionOverloadResolverPtr func_builder_equals
        = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionEquals>(params));

    return executeTupleLessGreaterImpl(
        greater,
        greater_or_equals,
        func_builder_and,
        func_builder_or,
        func_builder_equals,
        x, y, tuple_size, input_rows_count);
}

template <>
ColumnPtr FunctionComparison<GreaterOrEqualsOp, NameGreaterOrEquals>::executeArrayLexicographic(
    const ColumnWithTypeAndName & column_type_name0,
    const ColumnWithTypeAndName & column_type_name1,
    size_t input_rows_count) const
{
    FunctionOverloadResolverPtr equals_resolver
        = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionEquals>(params));
    FunctionOverloadResolverPtr order_resolver
        = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionGreater>(params));

    return executeArrayLexicographicLessGreaterImpl(
        equals_resolver,
        order_resolver,
        column_type_name0,
        column_type_name1,
        input_rows_count);
}

}
