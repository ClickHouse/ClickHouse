#include <Parsers/Polyglot/ParserPolyglotQuery.h>

#include "config.h"

#if USE_POLYGLOT
#    include <polyglot.h>
#endif

#include <Parsers/CommonParsers.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/ParserSetQuery.h>
#include <Parsers/ParserTransactionControl.h>
#include <Parsers/Access/ParserSetRoleQuery.h>
#include <Parsers/parseQuery.h>
#include <base/scope_guard.h>
#include <Common/StringUtils.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int SYNTAX_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

/// Words that MySQL and PostgreSQL put right after `SET` and that are not ClickHouse settings:
/// scope modifiers (`SET SESSION sql_mode = ...`, `SET GLOBAL x = 1`, `SET LOCAL x TO 1`) and
/// special forms (`SET NAMES utf8mb4`, `SET CHARACTER SET utf8mb4`). `TIME` is not here: `ParserSetQuery`
/// parses `SET TIME ZONE 'tz'` itself, so a shorthand `SET TIME` followed by junk is a malformed ClickHouse SET.
bool isForeignSetPrefix(const ASTPtr & name)
{
    const auto * identifier = name ? name->as<ASTIdentifier>() : nullptr;
    if (!identifier || identifier->compound())
        return false;

    static constexpr std::string_view prefixes[]
        = {"SESSION", "GLOBAL", "LOCAL", "PERSIST", "PERSIST_ONLY", "NAMES", "CHARACTER"};
    const String & word = identifier->name();
    for (const auto prefix : prefixes)
        if (equalsCaseInsensitive(word, prefix))
            return true;
    return false;
}

}

bool ParserPolyglotQuery::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    /// SET queries are standard ClickHouse SQL and must be handled normally
    /// so that settings like `dialect` and `polyglot_dialect` can be changed.
    /// This is checked before the feature gate so users can recover from
    /// misconfigured profiles (e.g. `SET dialect = 'clickhouse'`). Only an input that
    /// unambiguously starts a SET statement is taken from the foreign text, so that the
    /// `SET <setting>` shorthand does not swallow statements merely starting with `set`.
    /// Falling through on failure matters here: ParserSetQuery declines `SET TRANSACTION ...` and
    /// ParserTransactionControl takes only `SET TRANSACTION SNAPSHOT <number>`, so e.g.
    /// `SET TRANSACTION ISOLATION LEVEL ...` still goes to the transpiler. A SET that stops right after the
    /// `SET <word>` shorthand with more input left falls through as well when `<word>` is a foreign
    /// prefix (see `isForeignSetPrefix`): e.g. MySQL `SET SESSION sql_mode = ...` would otherwise be
    /// taken as the shorthand `SET SESSION` (`SESSION = true`) followed by junk. Any other SET that
    /// leaves trailing input, like `SET max_threads = 1 garbage`, `SET max_threads garbage` or
    /// `SET ROLE NONE garbage`, stays a ClickHouse SET, so the caller reports the ordinary syntax
    /// error at the trailing token.
    if (isCommittedToSetQuery(pos))
    {
        const auto set_begin = pos;

        /// SET ROLE / SET DEFAULT ROLE are role statements: ParserSetQuery would take the leading
        /// ROLE / DEFAULT as a setting-name shorthand, so they go first, as in ParserQuery.
        ParserSetRoleQuery set_role_p;
        if (set_role_p.parse(pos, node, expected))
            return true;

        ParserSetQuery set_p;
        if (set_p.parse(pos, node, expected))
        {
            if (pos->isEnd() || pos->type == TokenType::Semicolon)
                return true;

            auto shorthand_end = set_begin;
            Expected shorthand_expected;
            ASTPtr shorthand_name;
            ParserKeyword(Keyword::SET).ignore(shorthand_end, shorthand_expected);
            ParserCompoundIdentifier().parse(shorthand_end, shorthand_name, shorthand_expected);
            if (pos != shorthand_end || !isForeignSetPrefix(shorthand_name))
                return true;

            pos = set_begin;
            node = nullptr;
        }

        /// SET TRANSACTION SNAPSHOT is a transaction statement, which ParserSetQuery declines,
        /// so it goes next, as in ParserQuery.
        ParserTransactionControl transaction_control_p;
        if (transaction_control_p.parse(pos, node, expected))
            return true;
    }

    if (!feature_enabled)
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED,
            "Support for polyglot SQL transpiler is disabled (turn on setting 'enable_polyglot_dialect')");

    if (source_dialect.empty())
        throw Exception(
            ErrorCodes::SYNTAX_ERROR,
            "The `polyglot_dialect` setting must not be empty. "
            "Please specify the source SQL dialect (e.g. 'sqlite', 'mysql', 'postgresql').");

#if !USE_POLYGLOT
    throw Exception(
        ErrorCodes::SUPPORT_IS_DISABLED,
        "Polyglot SQL transpiler is not available. "
        "Rust code or polyglot itself may be disabled. Use another dialect.");
#else
    /// Pass the entire remaining input to polyglot as an opaque string.
    /// Foreign dialects may contain syntax that the ClickHouse Lexer cannot
    /// tokenize correctly, so we do not use the token stream at all.
    const char * begin = pos->begin;

    /// Advance the token iterator to the end so the caller knows we
    /// consumed all remaining input.
    /// Stop on `ErrorMaxQuerySizeExceeded` too: the lexer returns it forever once the input crosses
    /// `max_query_size`, and the size check below rejects such a query.
    while (!pos->isEnd() && pos->type != TokenType::ErrorMaxQuerySizeExceeded)
        ++pos;

    /// Reject oversized queries before passing them to the transpiler
    /// to prevent memory/CPU amplification.
    const size_t input_size = static_cast<size_t>(raw_end - begin);
    if (max_query_size && input_size > max_query_size)
        throw Exception(
            ErrorCodes::SYNTAX_ERROR,
            "Query size {} exceeds max_query_size {}",
            input_size,
            max_query_size);

    /// Transpile the foreign SQL to ClickHouse SQL.
    uint8_t * sql_query_ptr{nullptr};
    uint64_t sql_query_size{0};

    const auto res = polyglot_transpile(
        reinterpret_cast<const uint8_t *>(begin),
        static_cast<uint64_t>(input_size),
        reinterpret_cast<const uint8_t *>(source_dialect.data()),
        static_cast<uint64_t>(source_dialect.size()),
        &sql_query_ptr,
        &sql_query_size);

    SCOPE_EXIT(
    {
        if (sql_query_ptr)
            polyglot_free_pointer(sql_query_ptr);
    });

    const auto * sql_query_char_ptr = reinterpret_cast<char *>(sql_query_ptr);
    const auto * const original_sql_query_ptr = sql_query_char_ptr;

    if (res != 0)
        throw Exception(
            ErrorCodes::SYNTAX_ERROR,
            "Polyglot SQL transpilation error: '{}'",
            sql_query_char_ptr ? std::string_view(sql_query_char_ptr, sql_query_size > 0 ? sql_query_size - 1 : 0) : "unknown error");

    chassert(sql_query_size > 0);

    /// Parse the transpiled ClickHouse SQL with the standard parser.
    ParserQuery query_p(sql_query_char_ptr + sql_query_size - 1, false);
    String error_message;
    node = tryParseQuery(
        query_p,
        sql_query_char_ptr,
        sql_query_char_ptr + sql_query_size - 1,
        error_message,
        false,
        "",
        false,
        max_query_size,
        max_parser_depth,
        max_parser_backtracks,
        true);

    if (!node)
        throw Exception(
            ErrorCodes::SYNTAX_ERROR,
            "Error while parsing the SQL query generated by polyglot transpiler: '{}'.\n"
            "Original query: '{}'\nTranspiled SQL: '{}'",
            error_message,
            std::string_view(begin, raw_end - begin),
            std::string_view(original_sql_query_ptr, sql_query_size > 0 ? sql_query_size - 1 : 0));

    /// The transpiled text is freed on return, so an AST that keeps raw pointers into it (`INSERT` or
    /// `EXPLAIN INSERT` with inline data) must not escape.
    if (getInsertData(node))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "INSERT with inline data is not supported in the polyglot dialect");

    /// Reject multi-statement input: if the transpiled SQL contains more
    /// than one statement, `tryParseQuery` only parses the first one and
    /// silently dropping the rest would be surprising.  Detect leftover
    /// non-whitespace content after the parsed statement.
    /// Note: `tryParseQuery` advances `sql_query_char_ptr` past the parsed statement.
    const char * transpiled_end = original_sql_query_ptr + sql_query_size - 1;
    while (sql_query_char_ptr < transpiled_end && (*sql_query_char_ptr == ' ' || *sql_query_char_ptr == '\t' || *sql_query_char_ptr == '\r' || *sql_query_char_ptr == '\n'))
        ++sql_query_char_ptr;
    if (sql_query_char_ptr < transpiled_end)
        throw Exception(
            ErrorCodes::SYNTAX_ERROR,
            "Multi-statement queries are not supported in polyglot dialect mode. "
            "Please submit one statement at a time.");

    return true;
#endif
}

}
