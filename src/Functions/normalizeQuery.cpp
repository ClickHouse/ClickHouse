#include <DataTypes/DataTypeString.h>
#include <Columns/ColumnString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionStringToString.h>
#include <Interpreters/CancellationBudget.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>
#include <Parsers/queryNormalization.h>
#include <Common/assert_cast.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int ILLEGAL_COLUMN;
    extern const int LOGICAL_ERROR;
    extern const int MEMORY_LIMIT_EXCEEDED;
}

namespace
{

template <bool keep_names>
struct Impl
{
    static constexpr auto name = keep_names ? "normalizeQueryKeepNames" : "normalizeQuery";

    static void vector(
        ColumnString::CharsView data,
        ColumnString::OffsetsView offsets,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets,
        size_t input_rows_count)
    {
        res_offsets.resize(input_rows_count);
        res_data.reserve(data.size());

        ColumnString::Offset prev_src_offset = 0;
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            ColumnString::Offset curr_src_offset = offsets[i];

            normalizeQueryToPODArray(
                reinterpret_cast<const char *>(&data[prev_src_offset]),
                reinterpret_cast<const char *>(&data[curr_src_offset]),
                res_data, keep_names);

            prev_src_offset = offsets[i];
            res_offsets[i] = res_data.size();
        }
    }

    [[noreturn]] static void vectorFixed(ColumnString::CharsView, size_t, ColumnString::Chars &, size_t)
    {
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot apply function normalizeQuery to fixed string.");
    }
};

/// normalizeQuery(query[, rename_identifiers])
class FunctionNormalizeQuery final : public IFunction
{
public:
    static constexpr auto name = Impl<false>::name;
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionNormalizeQuery>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] String getSignatureString() const override { return "(String, [const UInt8]) -> String"; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return true; }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeString>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const auto & col_query = assert_cast<const ColumnString &>(*arguments[0].column);
        auto col_res = ColumnString::create();

        if (arguments.size() > 1 && arguments[1].column->getBool(0))
            normalizeRenamingIdentifiers(col_query, *col_res, input_rows_count);
        else
            Impl<false>::vector(col_query.getChars(), col_query.getOffsets(), col_res->getChars(), col_res->getOffsets(), input_rows_count);

        return col_res;
    }

private:
    static void normalizeRenamingIdentifiers(const ColumnString & col_query, ColumnString & col_res, size_t input_rows_count)
    {
        auto & res_data = col_res.getChars();
        auto & res_offsets = col_res.getOffsets();
        res_data.reserve(col_query.getChars().size());
        res_offsets.resize(input_rows_count);

        const std::function<void()> check_cancellation = makeCancellationCheck(name);
        CancellationBudget budget(check_cancellation);
        const std::function<void(const Token &)> on_token = [&budget](const Token & token) { budget.chargeParsedBytes(token.size()); };
        PaddedPODArray<UInt8> renamed;

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            budget.chargeUnits(1);

            const std::string_view query = col_query.getDataAt(i);
            const char * begin = query.data();
            const char * end = begin + query.size();

            renamed.clear();
            renameIdentifiers(begin, end, collectHighlights(begin, end, budget), renamed, on_token);

            budget.chargeParsedBytes(renamed.size());

            /// The new names have to be kept: `id100` looks like a complex alias.
            const char * renamed_begin = reinterpret_cast<const char *>(renamed.data());
            normalizeQueryToPODArray(renamed_begin, renamed_begin + renamed.size(), res_data, /* keep_names = */ true);
            res_offsets[i] = res_data.size();
        }
    }

    static SetWithMemoryTracking<HighlightedRange> collectHighlights(const char * begin, const char * end, CancellationBudget & budget)
    {
        Tokens tokens(begin, end, /* max_query_size = */ 0, /* skip_insignificant = */ true);
        bool interrupted = false;
        tokens.setOnTokenLexed([&](const Token & token)
        {
            interrupted = true;
            budget.chargeParsedBytes(token.size());
            interrupted = false;
        });

        /// The limits do not come from the settings, so the result depends only on the text.
        IParser::Pos pos(tokens, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
        ParserQuery parser(end, /* allow_settings_after_format_in_insert = */ false, /* implicit_select = */ false);

        Expected expected;
        expected.enable_highlighting = true;
        ASTPtr ast;

        try
        {
            parseQueriesForHighlighting(parser, pos, ast, expected);
        }
        catch (const Poco::Exception & e)
        {
            /// The parser reports a malformed text with many different codes, and a malformed IP address with an exception of Poco.
            /// The ranges collected before the error are enough then.
            if (interrupted || e.code() == ErrorCodes::MEMORY_LIMIT_EXCEEDED || e.code() == ErrorCodes::CANNOT_ALLOCATE_MEMORY
                || e.code() == ErrorCodes::LOGICAL_ERROR)
                throw;
        }

        return std::move(expected.highlights);
    }
};

}

REGISTER_FUNCTION(NormalizeQuery)
{
    FunctionDocumentation::Description normalizeQuery_description = R"(
Replaces literals, sequences of literals and complex aliases (containing whitespace, more than two digits or at least 36 bytes long such as UUIDs) with placeholder `?`.

If `rename_identifiers` is `true`, the function also replaces identifiers with the names `id1`, `id2`, and so on.
Names with the same spelling get the same number.
Complex aliases are numbered as well, instead of being replaced with `?`.

These names are not replaced:

- Keywords.
- Query parameters, such as `{name:String}`.
- Function names, including the names of user-defined functions, and parameterized views that are called like a function: `db.view(param = 1)`.
- Names of data types, engines, formats, and settings, including custom settings.
- Keys that `CREATE NAMED COLLECTION` or `ALTER NAMED COLLECTION` sets, and keys of dictionary sources and layouts.

The name of a function, data type, engine, or format is replaced if it is written as a plain argument.
An example is `CSV` in `ENGINE = File(CSV)`: there it looks like a column name.
The same is true for a key in an argument, such as `url` in `s3(my_collection, url = '...')`.

If the query has a syntax error or is truncated, the result is approximate after the place of the error.
There, some of the names listed above can be replaced, and a name that is also a keyword, such as `name` or `type`, can stay as it is.
    )";
    FunctionDocumentation::Syntax normalizeQuery_syntax = "normalizeQuery(x[, rename_identifiers])";
    FunctionDocumentation::Arguments normalizeQuery_arguments = {
        {"x", "Sequence of characters.", {"String"}},
        {"rename_identifiers", "Optional. If `true`, replaces identifiers with numbered names. Must be a constant. Default: `false`. Available since version 27.1.", {"const Bool", "const UInt8"}}
    };
    FunctionDocumentation::ReturnedValue normalizeQuery_returned_value = {"Returns the given sequence of characters with placeholders.", {"String"}};
    FunctionDocumentation::Examples normalizeQuery_examples = {
    {
        "Usage example",
        R"(
SELECT normalizeQuery('[1, 2, 3, x]') AS query
        )",
        R"(
┌─query────┐
│ [?.., x] │
└──────────┘
        )"
    },
    {
        "Rename identifiers",
        R"(
SELECT normalizeQuery('SELECT a, b, a FROM t WHERE b = 1', true) AS query
        )",
        R"(
┌─query───────────────────────────────────────┐
│ SELECT id1, id2, id1 FROM id3 WHERE id2 = ? │
└─────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn normalizeQuery_introduced_in = {20, 8};
    FunctionDocumentation::Category normalizeQuery_category = FunctionDocumentation::Category::Other;
    FunctionDocumentation normalizeQuery_documentation = {normalizeQuery_description, normalizeQuery_syntax, normalizeQuery_arguments, {}, normalizeQuery_returned_value, normalizeQuery_examples, normalizeQuery_introduced_in, normalizeQuery_category};

    FunctionDocumentation::Description normalizeQueryKeepNames_description = R"(
Replaces literals and sequences of literals with placeholder `?` but does not replace complex aliases (containing whitespace, more than two digits or at least 36 bytes long such as UUIDs).
This helps better analyze complex query logs.
    )";
    FunctionDocumentation::Syntax normalizeQueryKeepNames_syntax = "normalizeQueryKeepNames(x)";
    FunctionDocumentation::Arguments normalizeQueryKeepNames_arguments = {
        {"x", "Sequence of characters.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue normalizeQueryKeepNames_returned_value = {"Returns the given sequence of characters with placeholders.", {"String"}};
    FunctionDocumentation::Examples normalizeQueryKeepNames_examples = {
    {
        "Usage example",
        R"(
SELECT normalizeQuery('SELECT 1 AS aComplexName123'), normalizeQueryKeepNames('SELECT 1 AS aComplexName123')
        )",
        R"(
┌─normalizeQuery('SELECT 1 AS aComplexName123')─┬─normalizeQueryKeepNames('SELECT 1 AS aComplexName123')─┐
│ SELECT ? AS `?`                               │ SELECT ? AS aComplexName123                            │
└───────────────────────────────────────────────┴────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn normalizeQueryKeepNames_introduced_in = {21, 2};
    FunctionDocumentation::Category normalizeQueryKeepNames_category = FunctionDocumentation::Category::Other;
    FunctionDocumentation normalizeQueryKeepNames_documentation = {normalizeQueryKeepNames_description, normalizeQueryKeepNames_syntax, normalizeQueryKeepNames_arguments, {}, normalizeQueryKeepNames_returned_value, normalizeQueryKeepNames_examples, normalizeQueryKeepNames_introduced_in, normalizeQueryKeepNames_category};

    factory.registerFunction<FunctionStringToString<Impl<true>, Impl<true>>>(normalizeQueryKeepNames_documentation);
    factory.registerFunction<FunctionNormalizeQuery>(normalizeQuery_documentation);
}

}
