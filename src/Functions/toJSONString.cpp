#include <Columns/ColumnString.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/TimezoneMixin.h>
#include <DataTypes/TypeTree.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>
#include <Formats/FormatFactory.h>
#include <IO/WriteBufferFromVector.h>
#include <IO/WriteHelpers.h>
#include <DataTypes/Serializations/ISerialization.h>

namespace DB
{
namespace Setting
{
    extern const SettingsString bool_false_representation;
    extern const SettingsString bool_true_representation;
    extern const SettingsBool date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands;
    extern const SettingsDateTimeOutputFormat date_time_output_format;
    extern const SettingsIntervalOutputFormat interval_output_format;
    extern const SettingsTimezone session_timezone;
    extern const SettingsBool json_type_escape_dots_in_keys;
    extern const SettingsBool output_format_always_write_decimal_point_in_float_and_decimal;
    extern const SettingsBool output_format_decimal_trailing_zeros;
    extern const SettingsUInt64 output_format_float_precision;
    extern const SettingsBool output_format_json_escape_forward_slashes;
    extern const SettingsBool output_format_json_map_as_array_of_tuples;
    extern const SettingsBool output_format_json_named_tuples_as_objects;
    extern const SettingsBool output_format_json_pretty_print;
    extern const SettingsBool output_format_json_quote_64bit_floats;
    extern const SettingsBool output_format_json_quote_64bit_integers;
    extern const SettingsBool output_format_json_quote_decimals;
    extern const SettingsBool output_format_json_quote_denormals;
    extern const SettingsBool output_format_json_skip_null_value_in_named_tuples;
    extern const SettingsBool output_format_json_validate_utf8;
    extern const SettingsBool output_format_trim_fixed_string;
    extern const SettingsBool type_json_skip_null_typed_paths;
}

namespace
{
    class FunctionToJSONString final : public IFunction
    {
    public:
        static constexpr auto name = "toJSONString";
        static constexpr FunctionResultSetting result_settings[] = {
            Setting::output_format_json_quote_64bit_integers, Setting::output_format_json_quote_64bit_floats,
            Setting::output_format_json_quote_denormals, Setting::output_format_json_quote_decimals,
            Setting::output_format_json_escape_forward_slashes, Setting::output_format_json_named_tuples_as_objects,
            Setting::output_format_json_skip_null_value_in_named_tuples, Setting::output_format_json_validate_utf8,
            Setting::output_format_json_map_as_array_of_tuples, Setting::output_format_json_pretty_print, Setting::date_time_output_format,
            Setting::date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands, Setting::interval_output_format,
            Setting::bool_true_representation, Setting::bool_false_representation, Setting::output_format_decimal_trailing_zeros,
            Setting::output_format_always_write_decimal_point_in_float_and_decimal, Setting::output_format_float_precision,
            Setting::output_format_trim_fixed_string, Setting::type_json_skip_null_typed_paths, Setting::json_type_escape_dots_in_keys,
            Setting::session_timezone};
        static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionToJSONString>(context); }

        explicit FunctionToJSONString(ContextPtr context)
            : format_settings(getFormatSettings(context))
            , format_settings_hash(getFormatSettingsHash(context->getSettingsRef()))
        {
        }

        [[nodiscard]] String getName() const override { return name; }

        /// The captured settings decide the text produced for the same value, see `IFunctionBase::updateHash`.
        void updateHash(SipHash & hash) const override { hash.update(format_settings_hash); }

        [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }

        /// `session_timezone` writes only a time without an explicit time zone, and the spellings of `Bool` only a `Bool`. A `Dynamic`,
        /// `Variant` or `JSON` value can hold either.
        [[nodiscard]] bool resultDependsOnSetting(
            const FunctionResultSetting & setting, const DataTypes & arguments, const DataTypePtr & /*result_type*/) const override
        {
            if (arguments.empty())
                return true;
            auto may_hold_any = [](const IDataType & type) { return isDynamic(type) || isVariant(type) || isObject(type); };
            if (setting == FunctionResultSetting(Setting::session_timezone))
                return anyInTypeTree(*arguments[0], [&](const IDataType & type)
                {
                    const auto * time_zone = dynamic_cast<const TimezoneMixin *>(&type);
                    return may_hold_any(type) || (time_zone && !time_zone->hasExplicitTimeZone());
                });
            if (setting == FunctionResultSetting(Setting::bool_true_representation)
                || setting == FunctionResultSetting(Setting::bool_false_representation))
                return anyInTypeTree(*arguments[0], [&](const IDataType & type) { return may_hold_any(type) || type.getName() == "Bool"; });
            return true;
        }

        [[nodiscard]] String getSignatureString() const override
        {
            return "(Any) -> String";
        }

        [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
        {
            return make_intrusive<DataTypeString>();
        }

        [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

        [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

        [[nodiscard]] ColumnPtr
        executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/, size_t input_rows_count) const override
        {
            auto res = ColumnString::create();
            ColumnString::Chars & data_to = res->getChars();
            ColumnString::Offsets & offsets_to = res->getOffsets();
            offsets_to.resize(input_rows_count);

            auto serializer = arguments[0].type->getDefaultSerialization();
            WriteBufferFromVector<ColumnString::Chars> json(data_to);
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                serializer->serializeTextJSON(*arguments[0].column, i, json, format_settings);
                offsets_to[i] = json.count();
            }

            json.finalize();
            return res;
        }

    private:
        /// Affects only subset of part of settings related to json.
        const FormatSettings format_settings;
        /// The hash of the session settings `format_settings` was derived from (see `getFormatSettingsHash`).
        const UInt64 format_settings_hash;
    };
}

REGISTER_FUNCTION(ToJSONString)
{
    /// toJSONString documentation
    FunctionDocumentation::Description description = R"(
Serializes a value to its JSON representation. Various data types and nested structures are supported.
64-bit [integers](/reference/data-types/int-uint) or bigger (like `UInt64` or `Int128`) are output without quotes by default. [output_format_json_quote_64bit_integers](/reference/settings/formats/output-format#output_format_json_quote_64bit_integers) controls this behavior.
Special values `NaN` and `inf` are replaced with `null`. Enable [output_format_json_quote_denormals](/reference/settings/formats/output-format#output_format_json_quote_denormals) setting to show them.
When serializing an [Enum](/reference/data-types/enum) value, the function outputs its name.

See also:
- [output_format_json_quote_64bit_integers](/reference/settings/formats/output-format#output_format_json_quote_64bit_integers)
- [output_format_json_quote_denormals](/reference/settings/formats/output-format#output_format_json_quote_denormals)
    )";
    FunctionDocumentation::Syntax syntax = "toJSONString(value)";
    FunctionDocumentation::Arguments arguments = {
        {"value", "Value to serialize. Value may be of any data type.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the JSON representation of the value.", {"String"}};
    FunctionDocumentation::Examples examples = {
    {
        "Map serialization",
        R"(
SELECT toJSONString(map('key1', 1, 'key2', 2));
        )",
        R"(
┌─toJSONString(map('key1', 1, 'key2', 2))─┐
│ {"key1":1,"key2":2}                     │
└─────────────────────────────────────────┘
        )"
    },
    {
        "Special values",
        R"(
SELECT toJSONString(tuple(1.25, NULL, NaN, +inf, -inf, [])) SETTINGS output_format_json_quote_denormals = 1;
        )",
        R"(
┌─toJSONString((1.25, NULL, nan, inf, -inf, []))─┐
│ [1.25,null,"nan","inf","-inf",[]]              │
└────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {21, 7};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionToJSONString>(documentation);
}

}
