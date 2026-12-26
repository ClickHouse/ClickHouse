#pragma once

#include <Core/Field.h>
#include <Core/Names.h>
#include <Core/SettingIndex.h>
#include <Common/VectorWithMemoryTracking.h>

#include <span>

namespace DB
{

struct Settings;
class Context;

/// A setting that changes the result of a function for the same arguments, e.g. `formatdatetime_parsedatetime_m_is_month_name`
/// for `formatDateTime`. A function lists them in `static constexpr FunctionResultSetting result_settings[]`, or passes them to
/// `FunctionFactory::registerFunction`. Built from `Setting::...`, so a setting that does not exist or belongs to another settings
/// class does not compile.
struct FunctionResultSetting
{
    /// `DateLUT` reads `session_timezone` from the current query. A parser that uses `FormatSettings` instead
    /// gets the time zone of the context that created the function, which can be the global context.
    enum class Source : uint8_t
    {
        Default,
        FormatSettings
    };

    template <typename FieldType>
    constexpr FunctionResultSetting( /// NOLINT(google-explicit-constructor)
        const SettingIndex<Settings, FieldType> & setting, Source source_ = Source::Default)
        : offset(&setting.offset), source(source_)
    {
    }

    /// A check for a particular setting applies to all its sources.
    bool operator==(const FunctionResultSetting & other) const { return offset == other.offset; }

    /// Points to the offset in `setting`: the offset itself is not known at compile time outside the definition of the setting.
    const size_t * offset;
    Source source;
};

using FunctionResultSettings = std::span<const FunctionResultSetting>;

/// The result settings of a function as `FunctionFactory` registered them. Lives as long as the factory.
struct RegisteredResultSettings
{
    /// Distinct names for `system.functions`. The remaining arrays have one entry per setting and source.
    Names names;
    VectorWithMemoryTracking<FunctionResultSetting> settings;
    /// For `Settings::getByIndex`: creating a function must not look up the names.
    VectorWithMemoryTracking<size_t> indices;
    VectorWithMemoryTracking<Field> defaults;

    [[nodiscard]] Field getValue(size_t i, const Context & context) const;
};

/// The settings of `registered` that differed from their defaults when the function was created, by position.
struct CapturedResultSettings
{
    const RegisteredResultSettings * registered = nullptr;
    VectorWithMemoryTracking<std::pair<size_t, Field>> changed;
};

}

/// The settings of writing a `JSON` value as text, all `SettingsBool`. See `conversionResultDependsOnSetting`.
#define JSON_WRITING_RESULT_SETTINGS(M) \
    M(output_format_json_quote_64bit_integers) \
    M(output_format_json_quote_64bit_floats) \
    M(output_format_json_quote_denormals) \
    M(output_format_json_quote_decimals) \
    M(output_format_json_escape_forward_slashes) \
    M(output_format_json_named_tuples_as_objects) \
    M(output_format_json_skip_null_value_in_named_tuples) \
    M(output_format_json_map_as_array_of_tuples)

#define DECLARE_JSON_WRITING_RESULT_SETTING(NAME) extern const SettingsBool NAME;

/// The settings of writing a value as text. See `conversionResultDependsOnSetting`.
#define TEXT_WRITING_RESULT_SETTINGS(M) \
    M(DateTimeOutputFormat, date_time_output_format) \
    M(Bool, date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands) \
    M(IntervalOutputFormat, interval_output_format) \
    M(Bool, output_format_decimal_trailing_zeros) \
    M(Bool, output_format_always_write_decimal_point_in_float_and_decimal) \
    M(UInt64, output_format_float_precision) \
    M(Bool, output_format_trim_fixed_string) \
    M(Bool, output_format_values_escape_quote_with_quote)

/// The settings of comparisons, also of the functions that compare their arguments, e.g. `nullIf`. See `comparisonResultDependsOnSetting`.
#define COMPARISON_RESULT_SETTINGS(M) \
    M(Bool, decimal_check_overflow) \
    M(Bool, validate_enum_literals_in_operators) \
    M(Bool, use_variant_default_implementation_for_comparisons) \
    M(DateTimeInputFormat, cast_string_to_date_time_mode) \
    M(DateTimeOverflowBehavior, date_time_overflow_behavior) \
    M(Timezone, session_timezone) \
    M(String, bool_true_representation) \
    M(String, bool_false_representation) \
    M(Bool, precise_float_parsing) \
    M(Bool, input_format_read_datetime_number_as_raw_value) \
    M(Bool, json_type_escape_dots_in_keys) \
    M(Bool, type_json_use_partial_match_to_skip_paths_by_regexp) \
    M(Bool, input_format_json_try_infer_numbers_from_strings) \
    M(Bool, allow_simdjson) \
    M(Bool, type_json_skip_duplicated_paths) \
    M(Bool, type_json_allow_duplicated_key_with_literal_and_nested_object) \
    M(Bool, type_json_skip_duplicate_key_detection) \
    M(Bool, type_json_skip_null_typed_paths) \
    M(Bool, type_json_skip_invalid_typed_paths) \
    M(UInt64, input_format_json_max_depth) \
    M(Bool, input_format_try_infer_integers) \
    M(Bool, input_format_try_infer_dates) \
    M(Bool, input_format_try_infer_datetimes) \
    M(Bool, input_format_try_infer_datetimes_only_datetime64) \
    M(Bool, input_format_try_infer_exponent_floats) \
    M(Bool, input_format_try_infer_variants) \
    M(Bool, allow_special_bool_values_inside_variant) \
    M(Bool, input_format_null_as_default) \
    M(Bool, input_format_json_infer_array_of_dynamic_from_array_of_different_types) \
    M(Bool, input_format_json_infer_incomplete_types_as_strings) \
    M(UInt64Auto, schema_inference_make_columns_nullable) \
    M(Bool, cast_string_to_dynamic_use_inference) \
    M(Bool, cast_string_to_variant_use_inference) \
    M(Bool, output_format_json_escape_forward_slashes) \
    JSON_INFERENCE_RESULT_SETTINGS(M)

/// More settings of inferring the type of a value from `JSON` text, for a `Dynamic`, `Variant` or `JSON` result. See
/// `conversionResultDependsOnSetting`.
#define JSON_INFERENCE_RESULT_SETTINGS(M) \
    M(Bool, input_format_json_read_bools_as_numbers) \
    M(Bool, input_format_json_read_bools_as_strings) \
    M(Bool, input_format_json_read_numbers_as_strings) \
    M(Bool, input_format_json_read_objects_as_strings) \
    M(Bool, input_format_json_try_infer_named_tuples_from_objects) \
    M(Bool, input_format_json_use_string_type_for_ambiguous_paths_in_named_tuples_inference_from_objects) \
    M(Bool, enable_nullable_tuple_type) \
    M(Bool, schema_inference_make_json_columns_nullable)

/// For the lists of settings of the form `M(TYPE, NAME)`.
#define DECLARE_RESULT_SETTING(TYPE, NAME) extern const Settings##TYPE NAME;
#define LIST_RESULT_SETTING(TYPE, NAME) Setting::NAME,

#define DECLARE_TEXT_WRITING_RESULT_SETTING(TYPE, NAME) extern const Settings##TYPE NAME;
#define LIST_TEXT_WRITING_RESULT_SETTING(TYPE, NAME) Setting::NAME,
#define LIST_JSON_WRITING_RESULT_SETTING(NAME) Setting::NAME,
