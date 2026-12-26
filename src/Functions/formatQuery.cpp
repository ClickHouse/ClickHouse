#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/CancellationBudget.h>
#include <Interpreters/Context.h>
#include <Parsers/IAST.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_query_size;
    extern const SettingsBool print_pretty_type_names;
    extern const SettingsBool implicit_select;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
}

namespace
{

enum class OutputFormatting : uint8_t
{
    SingleLine,
    MultiLine
};

enum class ErrorHandling : uint8_t
{
    Exception,
    Null
};

class FunctionFormatQuery final : public IFunction
{
public:
    FunctionFormatQuery(ContextPtr context, String name_, OutputFormatting output_formatting_, ErrorHandling error_handling_)
        : name(std::move(name_)), output_formatting(output_formatting_), error_handling(error_handling_)
    {
        const Settings & settings = context->getSettingsRef();
        max_query_size = settings[Setting::max_query_size];
        max_parser_depth = settings[Setting::max_parser_depth];
        max_parser_backtracks = settings[Setting::max_parser_backtracks];
        print_pretty_type_names = settings[Setting::print_pretty_type_names];
        implicit_select = settings[Setting::implicit_select];
    }

    [[nodiscard]] String getName() const override { return name; }

    /// The captured parser settings decide whether a query is formatted or rejected, and how the
    /// data types in it are rendered, see `IFunctionBase::updateHash`.
    void updateHash(SipHash & hash) const override
    {
        hash.update(max_query_size);
        hash.update(max_parser_depth);
        hash.update(max_parser_backtracks);
        hash.update(print_pretty_type_names);
        hash.update(implicit_select);
    }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    /// An empty string is not a query.
    [[nodiscard]] bool canBeExecutedOnDefaultArguments() const override { return error_handling != ErrorHandling::Exception; }

    [[nodiscard]] String getSignatureString() const override
    {
        return error_handling == ErrorHandling::Null
            ? "(String) -> Nullable(String)"
            : "(String) -> String";
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const ColumnPtr col_query = arguments[0].column;

        ColumnUInt8::MutablePtr col_null_map;
        if (error_handling == ErrorHandling::Null)
            col_null_map = ColumnUInt8::create(input_rows_count, false);

        if (const ColumnString * col_query_string = checkAndGetColumn<ColumnString>(col_query.get()))
        {
            auto col_res = ColumnString::create();
            formatVector(col_query_string->getChars(), col_query_string->getOffsets(), col_res->getChars(), col_res->getOffsets(), col_null_map, input_rows_count);

            if (error_handling == ErrorHandling::Null)
                return ColumnNullable::create(std::move(col_res), std::move(col_null_map));
            return col_res;
        }
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of argument of function {}", col_query->getName(), getName());
    }

private:
    void formatVector(
        ColumnString::CharsView data,
        ColumnString::OffsetsView offsets,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets,
        ColumnUInt8::MutablePtr & res_null_map,
        size_t input_rows_count) const
    {
        res_offsets.resize(input_rows_count);
        res_data.resize(data.size());

        const std::function<void()> check_cancellation = makeCancellationCheck(name);
        CancellationBudget budget(check_cancellation);

        size_t prev_offset = 0;
        size_t res_data_size = 0;

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            /// Outside the `try` below, whose `ErrorHandling::Null` handler would turn a cancellation into a NULL.
            budget.chargeParsedBytes(offsets[i] - prev_offset);

            const char * begin = reinterpret_cast<const char *>(&data[prev_offset]);
            const char * end = begin + offsets[i] - prev_offset;

            ParserQuery parser(end, false, implicit_select);
            ASTPtr ast;
            WriteBufferFromOwnString buf;

            try
            {
                ast = parseQuery(parser, begin, end, /*query_description*/ {}, max_query_size, max_parser_depth, max_parser_backtracks);
            }
            catch (...)
            {
                if (error_handling == ErrorHandling::Null)
                {
                    const size_t res_data_new_size = res_data_size + 1;
                    if (res_data_new_size > res_data.size())
                        res_data.resize(2 * res_data_new_size);

                    res_offsets[i] = res_data_size;
                    prev_offset = offsets[i];

                    res_null_map->getData()[i] = 1;

                    continue;
                }

                throw;
            }

            IAST::FormatSettings settings(output_formatting == OutputFormatting::SingleLine);
            settings.show_secrets = true;
            settings.print_pretty_type_names = print_pretty_type_names;
            ast->format(buf, settings);

            auto formatted = buf.stringView();

            const size_t res_data_new_size = res_data_size + formatted.size();
            if (res_data_new_size > res_data.size())
                res_data.resize(2 * res_data_new_size);

            memcpy(&res_data[res_data_size], formatted.data(), formatted.size());
            res_data_size += formatted.size();
            res_offsets[i] = res_data_size;
            prev_offset = offsets[i];
        }

        res_data.resize(res_data_size);
    }

    String name;
    OutputFormatting output_formatting;
    ErrorHandling error_handling;

    size_t max_query_size;
    size_t max_parser_depth;
    size_t max_parser_backtracks;
    bool print_pretty_type_names;
    bool implicit_select;
};

constexpr FunctionResultSetting format_query_result_settings[] = {Setting::print_pretty_type_names, Setting::implicit_select};
constexpr FunctionResultSetting format_query_or_null_result_settings[]
    = {Setting::print_pretty_type_names,
       Setting::implicit_select,
       Setting::max_query_size,
       Setting::max_parser_depth,
       Setting::max_parser_backtracks};

}

REGISTER_FUNCTION(formatQuery)
{
    factory.registerFunction(
        "formatQuery",
        [](ContextPtr context) { return std::make_shared<FunctionFormatQuery>(context, "formatQuery", OutputFormatting::MultiLine, ErrorHandling::Exception); },
        FunctionDocumentation{
            .description = "Returns a formatted, possibly multi-line, version of the given SQL query. Throws in case of a parsing error.\n[example:multiline]",
            .syntax = "formatQuery(query)",
            .arguments = {{"query", "The SQL query to be formatted. [String](/reference/data-types/string)"}},
            .returned_value = {"The formatted query", {"String"}},
            .examples{
                {"multiline",
                 "SELECT formatQuery('select a,    b FRom tab WHERE a > 3 and  b < 3');",
                 R"(SELECT\n    a,\n    b\nFROM tab\nWHERE (a > 3) AND (b < 3))"}},
            .introduced_in = {23, 10},
            .category = FunctionDocumentation::Category::Other},
        FunctionFactory::Case::Sensitive,
        format_query_result_settings);
}

REGISTER_FUNCTION(formatQueryOrNull)
{
    factory.registerFunction(
        "formatQueryOrNull",
        [](ContextPtr context) { return std::make_shared<FunctionFormatQuery>(context, "formatQueryOrNull", OutputFormatting::MultiLine, ErrorHandling::Null); },
        FunctionDocumentation{
            .description = "Returns a formatted, possibly multi-line, version of the given SQL query. Returns NULL in case of a parsing error.\n[example:multiline]",
            .syntax = "formatQueryOrNull(query)",
            .arguments = {{"query", "The SQL query to be formatted. [String](/reference/data-types/string)"}},
            .returned_value = {"The formatted query", {"String"}},
            .examples{
                {"multiline",
                 "SELECT formatQuery('select a,    b FRom tab WHERE a > 3 and  b < 3');",
                 R"(SELECT\n    a,\n    b\nFROM tab\nWHERE (a > 3) AND (b < 3))"}},
            .introduced_in = {23, 11},
            .category = FunctionDocumentation::Category::Other},
        FunctionFactory::Case::Sensitive,
        format_query_or_null_result_settings);
}

REGISTER_FUNCTION(formatQuerySingleLine)
{
    factory.registerFunction(
        "formatQuerySingleLine",
        [](ContextPtr context) { return std::make_shared<FunctionFormatQuery>(context, "formatQuerySingleLine", OutputFormatting::SingleLine, ErrorHandling::Exception); },
        FunctionDocumentation{
            .description = "Like formatQuery() but the returned formatted string contains no line breaks. Throws in case of a parsing error.\n[example:multiline]",
            .syntax = "formatQuerySingleLine(query)",
            .arguments = {{"query", "The SQL query to be formatted. [String](/reference/data-types/string)"}},
            .returned_value = {"The formatted query", {"String"}},
            .examples{
                {"multiline",
                 "SELECT formatQuerySingleLine('select a,    b FRom tab WHERE a > 3 and  b < 3');",
                 "SELECT a, b FROM tab WHERE (a > 3) AND (b < 3)"}},
            .introduced_in = {23, 10},
            .category = FunctionDocumentation::Category::Other},
        FunctionFactory::Case::Sensitive,
        format_query_result_settings);
}

REGISTER_FUNCTION(formatQuerySingleLineOrNull)
{
    factory.registerFunction(
        "formatQuerySingleLineOrNull",
        [](ContextPtr context) { return std::make_shared<FunctionFormatQuery>(context, "formatQuerySingleLineOrNull", OutputFormatting::SingleLine, ErrorHandling::Null); },
        FunctionDocumentation{
            .description = "Like formatQuery() but the returned formatted string contains no line breaks. Returns NULL in case of a parsing error.\n[example:multiline]",
            .syntax = "formatQuerySingleLineOrNull(query)",
            .arguments = {{"query", "The SQL query to be formatted.", {"String"}}},
            .returned_value = {"The formatted query", {"String"}},
            .examples{
                {"multiline",
                 "SELECT formatQuerySingleLine('select a,    b FRom tab WHERE a > 3 and  b < 3');",
                 "SELECT a, b FROM tab WHERE (a > 3) AND (b < 3)"}},
            .introduced_in = {23, 11},
            .category = FunctionDocumentation::Category::Other},
        FunctionFactory::Case::Sensitive,
        format_query_or_null_result_settings);
}

}
