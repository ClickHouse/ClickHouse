#include <Columns/ColumnString.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeString.h>
#include <Core/FormatFactorySettings.h>
#include <Core/Settings.h>
#include <Formats/FormatFactory.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Functions/IFunctionAdaptors.h>
#include <Common/VectorWithMemoryTracking.h>
#include <IO/WriteBufferFromVector.h>
#include <IO/WriteHelpers.h>
#include <Processors/Formats/IOutputFormat.h>
#include <Processors/Formats/IRowOutputFormat.h>

#include <memory>
#include <ranges>


namespace DB
{
namespace Setting
{
#define DECLARE_FORMAT_EXTERN(TYPE, NAME, ...) \
    extern const Settings ## TYPE NAME;
FORMAT_FACTORY_SETTINGS(DECLARE_FORMAT_EXTERN, DECLARE_FORMAT_EXTERN)
#undef DECLARE_FORMAT_EXTERN

    extern const SettingsTimezone session_timezone;
    extern const SettingsBool allow_special_serialization_kinds_in_output_formats;
    extern const SettingsBool enable_nullable_tuple_type;
    extern const SettingsBool http_write_exception_in_output_format;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int BAD_ARGUMENTS;
}

namespace
{

struct NamedFormatSetting
{
    FunctionResultSetting setting;
    std::string_view name;
};

/// The format is an argument, so every setting that `getFormatSettings` reads for writing can change the result.
#define LIST_FORMAT_SETTING(TYPE, NAME, ...) {Setting::NAME, #NAME},
constexpr NamedFormatSetting format_factory_settings[] = {FORMAT_FACTORY_SETTINGS(LIST_FORMAT_SETTING, LIST_FORMAT_SETTING)};
#undef LIST_FORMAT_SETTING

/// The settings of reading a format: the function only writes. `HiveText` writes with the delimiters of `input_format_hive_text_*`.
bool isFormatInputSetting(std::string_view name)
{
    if (name.starts_with("input_format_hive_text_"))
        return false;
    return name.starts_with("input_format_") || name.contains("schema_inference") || name == "date_time_input_format"
        || name == "precise_float_parsing";
}

VectorWithMemoryTracking<FunctionResultSetting> getFormatRowResultSettings()
{
    VectorWithMemoryTracking<FunctionResultSetting> result;
    for (const auto & [setting, name] : format_factory_settings)
    {
        if (!isFormatInputSetting(name))
            result.push_back(setting);
    }

    result.push_back(Setting::allow_special_serialization_kinds_in_output_formats);
    result.push_back(Setting::enable_nullable_tuple_type);
    result.push_back(Setting::http_write_exception_in_output_format);
    /// A time without an explicit time zone is written in the time zone of the session.
    result.push_back(Setting::session_timezone);
    return result;
}

/** formatRow(<format>, x, y, ...) is a function that allows you to use RowOutputFormat over
  * several columns to generate a string per row, such as CSV, TSV, JSONEachRow, etc.
  * formatRowNoNewline(...) trims the newline character of each row.
  */
class FunctionFormatRow final : public IFunction
{
public:
    FunctionFormatRow(const char * name_, bool no_newline_, String format_name_, Names arguments_column_names_, ContextPtr context_)
        : function_name(name_)
        , no_newline(no_newline_)
        , format_name(std::move(format_name_))
        , arguments_column_names(std::move(arguments_column_names_))
        , context(std::move(context_))
        , format_settings(getFormatSettings(context))
    {
        FormatFactory::instance().checkFormatName(format_name);

        /// We don't need handling exceptions while formatting as a row.
        /// But it can be enabled in query sent via http interface.
        format_settings.json.valid_output_on_exception = false;
        format_settings.xml.valid_output_on_exception = false;
        format_settings.write_utf8_bom = false;
    }

    [[nodiscard]] String getName() const override { return function_name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0}; }
    /// The output formats with a header write the names of the columns, e.g. `TabSeparatedWithNames` and `JSONEachRow`.
    /// It is true also for formats without names, e.g. `RowBinary`: `formatRow` is not useful in a key or an index,
    /// and one rule for all formats is simpler than a list of formats that must be kept up to date.
    [[nodiscard]] bool dependsOnArgumentNames(const DataTypePtr & /*result_type*/) const override { return true; }
    [[nodiscard]] std::optional<Names> getUsedArgumentNames(const DataTypePtr & /*result_type*/) const override { return arguments_column_names; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        auto col_str = ColumnString::create();
        ColumnString::Chars & vec = col_str->getChars();
        WriteBufferFromVector<ColumnString::Chars> buffer(vec);
        ColumnString::Offsets & offsets = col_str->getOffsets();
        offsets.resize(input_rows_count);

        Block arg_columns;

        size_t arguments_size = arguments.size();
        for (size_t i = 1; i < arguments_size; ++i)
        {
            auto argument_column = arguments[i];
            argument_column.name = arguments_column_names[i];
            arg_columns.insert(std::move(argument_column));
        }

        materializeBlockInplace(arg_columns);
        auto out = FormatFactory::instance().getOutputFormat(format_name, buffer, arg_columns, context, format_settings);

        /// This function make sense only for row output formats.
        auto * row_output_format = dynamic_cast<IRowOutputFormat *>(out.get());
        if (!row_output_format)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Cannot turn rows into a {} format strings. {} function supports only row output formats",
                            format_name, getName());

        auto columns = arg_columns.getColumns();
        for (size_t i = 0; i != input_rows_count; ++i)
        {
            row_output_format->writePrefixIfNeeded();
            row_output_format->writeRow(columns, i);
            row_output_format->finalizeUnlocked();
            if (no_newline)
            {
                /// Strip a single trailing newline, but only when this row actually emitted at least one byte.
                /// `buffer.count()` is the absolute number of bytes written; the current row starts at the
                /// previous row's end offset (0 for the first row). Comparing against it prevents rewinding into
                /// the previous row when this row is empty, which would make `offsets` non-monotonic and cause a
                /// `size_t` underflow in `ColumnString::sizeAt`. The check against `buffer.buffer().begin()`
                /// additionally keeps the position within the current working buffer so `--buffer.position()`
                /// never moves the cursor before it.
                const size_t row_start = i == 0 ? 0 : offsets[static_cast<ssize_t>(i) - 1];
                if (buffer.count() > row_start && buffer.position() > buffer.buffer().begin()
                    && buffer.position()[-1] == '\n')
                    --buffer.position();
            }

            offsets[i] = buffer.count();
            row_output_format->resetFormatter();
        }

        return col_str;
    }

private:
    const char * function_name;
    bool no_newline;
    String format_name;
    Names arguments_column_names;
    ContextPtr context;
    FormatSettings format_settings;
};

class FormatRowOverloadResolver final : public IFunctionOverloadResolver, private WithContext
{
public:
    FormatRowOverloadResolver(const char * name_, bool no_newline_, ContextPtr context_)
        : WithContext(context_), function_name(name_), no_newline(no_newline_) {}

    static FunctionOverloadResolverPtr create(const char * name, bool no_newline, ContextPtr context_)
    {
        return std::make_unique<FormatRowOverloadResolver>(name, no_newline, std::move(context_));
    }

    String getName() const override { return function_name; }
    bool isVariadic() const override { return true; }
    size_t getNumberOfArguments() const override { return 0; }
    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0}; }
    bool useDefaultImplementationForNulls() const override { return false; }

    FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & return_type) const override
    {
        if (arguments.size() < 2)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Function {} requires at least two arguments: the format name and its output expression(s)", getName());

        Names arguments_column_names;
        arguments_column_names.reserve(arguments.size());
        for (const auto & argument : arguments)
            arguments_column_names.push_back(argument.name);

        /// The format name can arrive wrapped, e.g. from `formatRow(toLowCardinality('CSV'), ...)`.
        const auto & format_name_argument = arguments.at(0).column;
        const auto format_name_column
            = format_name_argument ? format_name_argument->convertToFullColumnIfLowCardinality() : nullptr;
        if (const auto * name_col = checkAndGetColumnConst<ColumnString>(format_name_column.get()))
            return std::make_unique<FunctionToFunctionBaseAdaptor>(
                std::make_shared<FunctionFormatRow>(function_name, no_newline, name_col->getValue<String>(), std::move(arguments_column_names), getContext()),
                DataTypes{std::from_range_t{}, arguments | std::views::transform([](auto & elem) { return elem.type; })},
                return_type);
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "First argument to {} must be a format name", getName());
    }

    String getSignatureString() const override { return "(const String, Any, ...) -> String"; }

private:
    const char * function_name;
    bool no_newline;
};

}

REGISTER_FUNCTION(FormatRow)
{
    /// formatRow documentation
    FunctionDocumentation::Description formatRow_description = R"(
Converts arbitrary expressions into a string via given format.

<Note>
If the format contains a suffix/prefix, it will be written in each row.
Only row-based formats are supported in this function.
</Note>
    )";
    FunctionDocumentation::Syntax formatRow_syntax = "formatRow(format, x, y, ...)";
    FunctionDocumentation::Arguments formatRow_arguments =
    {
        {"format", "Text format. For example, CSV, TSV.", {"String"}},
        {"x, y, ...", "Expressions.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue formatRow_returned_value = {"A formatted string. (for text formats it's usually terminated with the new line character).", {"String"}};
    FunctionDocumentation::Examples formatRow_examples =
    {
    {
        "Basic usage",
        R"(
SELECT formatRow('CSV', number, 'good')
FROM numbers(3)
        )",
        R"(
┌─formatRow('CSV', number, 'good')─┐
│ 0,"good"                        ↴│
│ 1,"good"                        ↴│
│ 2,"good"                        ↴│
└──────────────────────────────────┘
        )"
    },
    {
        "With custom format",
        R"(
SELECT formatRow('CustomSeparated', number, 'good')
FROM numbers(3)
SETTINGS format_custom_result_before_delimiter='<prefix>\n', format_custom_result_after_delimiter='<suffix>'
        )",
        R"DOCS_MD(
┌─formatRow('CustomSeparated', number, 'good')─┐
│ <prefix>                                    ↴│
│↳0	good                                  ↴│
│↳<suffix>                                     │
│ <prefix>                                    ↴│
│↳1	good                                  ↴│
│↳<suffix>                                     │
│ <prefix>                                    ↴│
│↳2	good                                  ↴│
│↳<suffix>                                     │
└──────────────────────────────────────────────┘
        )DOCS_MD"
    }
    };
    FunctionDocumentation::IntroducedIn formatRow_introduced_in = {20, 7};
    FunctionDocumentation::Category formatRow_category = FunctionDocumentation::Category::TypeConversion;
    FunctionDocumentation formatRow_documentation = {formatRow_description, formatRow_syntax, formatRow_arguments, {}, formatRow_returned_value, formatRow_examples, formatRow_introduced_in, formatRow_category};

    /// formatRowNoNewline documentation
    FunctionDocumentation::Description formatRowNoNewline_description = R"(
Same as [`formatRow`](#formatRow), but trims the newline character of each row.

Converts arbitrary expressions into a string via given format, but removes any trailing newline characters from the result.
    )";
    FunctionDocumentation::Syntax formatRowNoNewline_syntax = "formatRowNoNewline(format, x, y, ...)";
    FunctionDocumentation::Arguments formatRowNoNewline_arguments =
    {
        {"format", "Text format. For example, CSV, TSV.", {"String"}},
        {"x, y, ...", "Expressions.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue formatRowNoNewline_returned_value = {"Returns a formatted string with newlines removed.", {"String"}};
    FunctionDocumentation::Examples formatRowNoNewline_examples =
    {
    {
        "Basic usage",
        R"(
SELECT formatRowNoNewline('CSV', number, 'good')
FROM numbers(3)
        )",
        R"(
┌─formatRowNoNewline('CSV', number, 'good')─┐
│ 0,"good"                                  │
│ 1,"good"                                  │
│ 2,"good"                                  │
└───────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn formatRowNoNewline_introduced_in = {20, 7};
    FunctionDocumentation::Category formatRowNoNewline_category = FunctionDocumentation::Category::TypeConversion;
    FunctionDocumentation formatRowNoNewline_documentation = {formatRowNoNewline_description, formatRowNoNewline_syntax, formatRowNoNewline_arguments, {}, formatRowNoNewline_returned_value, formatRowNoNewline_examples, formatRowNoNewline_introduced_in, formatRowNoNewline_category};

    /// The factory copies the settings.
    const auto format_row_result_settings = getFormatRowResultSettings();
    factory.registerFunction("formatRow",
        [](ContextPtr ctx){ return FormatRowOverloadResolver::create("formatRow", false, std::move(ctx)); },
        formatRow_documentation, FunctionFactory::Case::Sensitive, format_row_result_settings);
    factory.registerFunction("formatRowNoNewline",
        [](ContextPtr ctx){ return FormatRowOverloadResolver::create("formatRowNoNewline", true, std::move(ctx)); },
        formatRowNoNewline_documentation, FunctionFactory::Case::Sensitive, format_row_result_settings);
}

}
