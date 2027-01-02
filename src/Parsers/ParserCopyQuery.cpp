#include <Parsers/ParserCopyQuery.h>

#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTCopyQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTInterpolateElement.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTOrderByElement.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTWithElement.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/IAST_fwd.h>
#include <Parsers/IParserBase.h>
#include <Parsers/ParserSampleRatio.h>
#include <Parsers/ParserSelectQuery.h>
#include <Parsers/ParserSetQuery.h>
#include <Parsers/ParserTablesInSelectQuery.h>
#include <Parsers/ParserWithElement.h>

#include <Common/quoteString.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>

#include <algorithm>
#include <memory>
#include <optional>

#include <fmt/format.h>

namespace DB
{

namespace
{

/// `psql` and libpq clients terminate the statement with `;`, which `parseQuery` accepts after the
/// parsed query, so it ends the command here as well.
bool isEndOfStatement(IParser::Pos & pos)
{
    return pos->isEnd() || pos->type == TokenType::Semicolon;
}

}

bool ParserCopyQuery::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserIdentifier s_ident;
    ParserKeyword s_copy(Keyword::COPY);
    ParserKeyword s_to(Keyword::TO);
    ParserKeyword s_from(Keyword::FROM);
    ParserToken open_bracket(TokenType::OpeningRoundBracket);
    ParserToken close_bracket(TokenType::ClosingRoundBracket);

    ParserSubquery s_subquery;

    auto copy_element = make_intrusive<ASTCopyQuery>();
    node = copy_element;

    if (!s_copy.ignore(pos, expected))
        return false;

    auto saved_pos = pos;

    if (!open_bracket.ignore(pos, expected))
    {
        ParserCompoundIdentifier s_table_identifier;
        ASTPtr table_name;
        if (!s_table_identifier.parse(pos, table_name, expected))
            return false;

        if (open_bracket.ignore(pos, expected))
        {
            ParserList columns_p(std::make_unique<ParserIdentifier>(), std::make_unique<ParserToken>(TokenType::Comma), false);
            ASTPtr columns;
            if (!columns_p.parse(pos, columns, expected))
                return false;
            if (!close_bracket.ignore(pos, expected))
                return false;

            /// Store each column already rendered as valid SQL, like `table_name` below. `full_name` alone
            /// would drop the original quoting, and the handler splices these strings verbatim into
            /// `INSERT INTO ... (...)` / `SELECT ... FROM ...`, so a quoted column such as `"a.b"` or
            /// `"select"` (pqxx's `stream_to` always quotes the column list) must stay a single identifier.
            for (const auto & column_ast : columns->children)
                copy_element->column_names.push_back(backQuoteIfNeed(column_ast->as<ASTIdentifier>()->full_name));
        }
        saved_pos = pos;
        /// Store the table name already rendered as valid SQL: a compound `database.table` must keep its
        /// parts separately quoted (`` `database`.`table` ``) rather than becoming one quoted identifier
        /// (`` `database.table` ``), which would resolve to a single table whose name contains a dot.
        {
            const auto & id = table_name->as<ASTIdentifier &>();
            String rendered;
            for (const auto & part : id.name_parts)
            {
                if (!rendered.empty())
                    rendered += '.';
                rendered += backQuoteIfNeed(part);
            }
            copy_element->table_name = rendered;
        }

        if (s_to.ignore(pos, expected))
        {
            copy_element->type = ASTCopyQuery::QueryType::COPY_TO;
        }
        else if (pos = saved_pos; s_from.ignore(pos, expected))
        {
            copy_element->type = ASTCopyQuery::QueryType::COPY_FROM;
        }
        else
        {
            return false;
        }

        /// `STDOUT` or `STDIN` is still to come, so neither the end of the query nor the terminating `;`
        /// is accepted here: `parseOptions` requires the endpoint.
        return parseOptions(pos, copy_element, expected);
    }

    pos = saved_pos;
    ASTPtr name_or_expr;
    if (!(s_ident.parse(pos, name_or_expr, expected) || ParserExpressionWithOptionalAlias(false).parse(pos, name_or_expr, expected)))
    {
        return false;
    }

    /// PostgreSQL has no alias in this form, and the alias of a subquery would be dropped below, so
    /// `COPY (SELECT 1) AS junk TO STDOUT` would silently run as `COPY (SELECT 1) TO STDOUT`.
    if (name_or_expr->hasAlias())
        return false;

    /// `COPY (query) TO STDOUT` - remember the inner query so that it can be executed as-is. Unwrap the
    /// subquery node so that the stored text is a runnable top-level query rather than `(SELECT ...)`.
    /// The inner query is kept as the child too: it is what the `COPY` is formatted and logged from.
    ASTPtr inner_query = name_or_expr;
    if (const auto * subquery_node = name_or_expr->as<ASTSubquery>())
        inner_query = subquery_node->children.at(0);
    copy_element->subquery = inner_query->formatWithSecretsOneLine();
    copy_element->setSubquery(inner_query);

    saved_pos = pos;
    if (s_to.ignore(pos, expected))
    {
        copy_element->type = ASTCopyQuery::QueryType::COPY_TO;
    }
    else
    {
        return false;
    }

    return parseOptions(pos, copy_element, expected);
}

namespace
{

/// Set the output format from a `COPY` option value. PostgreSQL keywords are case-insensitive, so match
/// against a normalized (lower-cased) spelling. `binary` is parsed but not supported: PostgreSQL binary
/// `COPY` has its own wire format and is rejected in the handler (see `PostgreSQLHandler::processCopyQuery`);
/// parsing it here yields a clear error there instead of the query silently falling through to the regular
/// query path. Likewise, a format we do not recognize (`JSONEachRow`, ...) is not thrown for here - it is
/// recorded in `unsupported_option` so the handler rejects it with a clean `ErrorResponse`. Throwing in the
/// parser would make `PostgreSQLHandler::processCopyQuery` fall through to the regular-query path, whose
/// error tears the connection down instead of returning a clean `0A000` plus `ReadyForQuery`.
void setCopyFormat(boost::intrusive_ptr<ASTCopyQuery> node, const String & raw_format)
{
    String format_name = raw_format;
    std::transform(format_name.begin(), format_name.end(), format_name.begin(), [](unsigned char c){ return std::tolower(c); });
    if (format_name == "csv")
        node->format = ASTCopyQuery::Formats::CSV;
    else if (format_name == "tsv" || format_name == "text")
        node->format = ASTCopyQuery::Formats::TSV;
    else if (format_name == "binary")
        node->format = ASTCopyQuery::Formats::Binary;
    else
        node->unsupported_option = fmt::format("the \"{}\" format", raw_format);
}

/// A bare identifier that names an output format in the legacy `COPY ... CSV` / `WITH BINARY` grammar.
bool isCopyFormatKeyword(const String & lowercased_word)
{
    return lowercased_word == "csv" || lowercased_word == "tsv" || lowercased_word == "text" || lowercased_word == "binary";
}

String toLowerCopy(const String & word)
{
    String result = word;
    std::transform(result.begin(), result.end(), result.begin(), [](unsigned char c){ return std::tolower(c); });
    return result;
}

/// The value of a string-literal option. The handler converts PostgreSQL string constants (`'...'`, `E'...'`,
/// dollar quotes) into ClickHouse literals with `convertPostgreSQLQuoting` before parsing, so ClickHouse unescaping
/// gives the value the client meant, e.g. `\N` for `NULL '\N'`. Returns nothing for a token in another syntax.
std::optional<String> stringLiteralValue(const char * begin, const char * end)
{
    ReadBufferFromMemory buf(begin, end - begin);
    String value;
    if (!tryReadQuotedStringWithSQLStyle(value, buf) || !buf.eof())
        return {};
    return value;
}

}

bool ParserCopyQuery::parseOptions(Pos & pos, boost::intrusive_ptr<ASTCopyQuery> node, Expected & expected)
{
    /// The copy endpoint token right after `TO`/`FROM`. It is normally an identifier (`STDOUT`/`STDIN`, or
    /// an unsupported `PROGRAM`), but a file-path endpoint is a string literal (`COPY t TO '/path'`).
    String target;
    if (pos->type == TokenType::StringLiteral)
    {
        /// A file-path endpoint - unsupported; consume the literal, `target` stays empty so the mismatch
        /// check below rejects it.
        ++pos;
    }
    else
    {
        ParserIdentifier s_output_identifier(false, Highlight::builtin_name);
        ASTPtr output_name;
        if (!s_output_identifier.parse(pos, output_name, expected))
            return false;
        target = toLowerCopy(output_name->as<ASTIdentifier &>().full_name);
    }

    /// The only copy endpoints we implement are the client stream: `COPY ... TO STDOUT` and
    /// `COPY ... FROM STDIN`. Any other destination or source - a file path, `PROGRAM '...'`, or a
    /// mismatched `TO STDIN` / `FROM STDOUT` - is rejected: serving it as the client stream would make the
    /// handler drive the wrong side of the protocol (for a `FROM PROGRAM` it would send a `CopyInResponse`
    /// and then wait for `CopyData` frames a client performing a server-side copy never sends, hanging the
    /// connection). Record the reason in `unsupported_option` so the handler answers with a clean
    /// `ErrorResponse`; the remaining tokens are consumed so the command still parses as a `COPY` (an
    /// unconsumed tail would make `parseQuery` fail and the handler fall through to the regular-query path,
    /// tearing the connection down). Like the option handling below, the parser must not throw here.
    const bool is_copy_to = node->type == ASTCopyQuery::QueryType::COPY_TO;
    if (is_copy_to && target != "stdout")
    {
        while (!pos->isEnd())
            ++pos;
        node->unsupported_option = "a destination other than STDOUT";
        return true;
    }
    if (!is_copy_to && target != "stdin")
    {
        while (!pos->isEnd())
            ++pos;
        node->unsupported_option = "a source other than STDIN";
        return true;
    }

    /// No options at all: PostgreSQL defaults to the text format, which we map to TSV. This is also the
    /// shape that libpq/pqxx use to read a result set (`COPY (query) TO STDOUT`).
    if (isEndOfStatement(pos))
        return true;

    /// The `COPY` option we act on directly is the output format: an explicit `FORMAT <name>` (PostgreSQL's
    /// `WITH (FORMAT csv)` and our own `WITH FORMAT csv`) or, in the legacy grammar, a bare keyword (`CSV`,
    /// `TEXT`, `BINARY`), possibly surrounded by `WITH`, parentheses and commas. `binary` in any spelling is
    /// carried through so the handler rejects it with a clean message.
    ///
    /// The data-formatting options are handled as follows so that a client's request is never silently
    /// disregarded (which would emit output that does not match what it asked for). A `DELIMITER` and a
    /// `QUOTE` that match our defaults for the chosen format (a tab for text/TSV, a comma for CSV, and a
    /// double quote for CSV) are no-ops and accepted - this is exactly what real clients append, e.g. psycopg2's
    /// `copy_to`/`copy_from` always send `DELIMITER AS '\t' NULL AS '\N'`, and PostgreSQL's
    /// escape-string spellings of the same values (`DELIMITER E'\t' NULL E'\\N'`) are decoded and
    /// accepted the same way. The `NULL` marker follows
    /// PostgreSQL's per-format defaults: `\N` for the text format (which is also ClickHouse's TSV default,
    /// so nothing needs wiring) and an empty unquoted field for CSV, which is carried in `csv_null_marker`
    /// and applied by the handler through `format_csv_null_representation`; an explicit `NULL '\N'` for CSV
    /// selects the `\N` marker the same way. `HEADER` (optionally followed by `true`/`on`/`1` or
    /// `false`/`off`/`0`) is carried in `header`, and the handler reads and writes the column names line
    /// through the `*WithNames` formats. A non-default `DELIMITER`, any other `NULL` marker, a non-default
    /// `QUOTE`, or any option we do not interpret (`ESCAPE`, `ENCODING`, ...) is recorded in
    /// `unsupported_option`; the handler then rejects the command with an `ErrorResponse`.
    ///
    /// The parser must not throw for these options: an exception here makes
    /// `PostgreSQLHandler::processCopyQuery` fall through to the regular-query path, whose error tears the
    /// connection down mid-COPY (a driver such as psycopg2 then reports a lost connection instead of a clean
    /// error), which is why the rejection is deferred to the handler.
    enum class PendingOption : uint8_t { None, Delimiter, Null, Quote, Header };
    PendingOption pending = PendingOption::None;
    std::optional<String> delimiter_value;
    std::optional<String> null_value;
    std::optional<String> quote_value;
    bool format_seen = false;
    bool header_seen = false;
    bool header_requested = false;
    bool stray_literal = false;
    String unknown_option;
    /// In `CSV WHERE (a > 1)` the brackets are not a list of options.
    bool after_options = false;
    /// Nesting depth of parentheses: inside the parenthesized option list (`WITH (HEADER true, ...)`)
    /// every option is a name followed by its own optional value, while the legacy unparenthesized
    /// grammar has a bare `HEADER` that takes no value and may be followed directly by another option
    /// (`CSV HEADER DELIMITER ';'`).
    size_t paren_depth = 0;
    /// Punctuation or a keyword in a position where the option grammar does not allow it, e.g. an unmatched
    /// parenthesis, a boolean with no `HEADER` before it or an `AS` with no option before it. The command is
    /// rejected rather than run with whatever options were understood.
    bool malformed = false;
    auto parse_format = [&](const String & name)
    {
        if (format_seen)
            malformed = true;
        else
            setCopyFormat(node, name);
        format_seen = true;
        pending = PendingOption::None;
    };

    /// `WITH` may only introduce the option list.
    bool is_first_token = true;

    while (!isEndOfStatement(pos))
    {
        if (pos->type == TokenType::BareWord)
        {
            /// Only an option that is not supported has names of columns: `FORCE_QUOTE (a, b)` or, in the legacy grammar, `FORCE NOT NULL a, b`.
            if (!after_options)
                expected.highlight({pos->begin, pos->end, paren_depth > 1 ? Highlight::identifier : Highlight::keyword});
            String word(pos->begin, pos->end);
            String lower = toLowerCopy(word);
            /// `DELIMITER`, `NULL` and `QUOTE` accept only string-literal values. In particular, do not let a
            /// bare word that is expected as their value be reinterpreted as the legacy format keyword:
            /// `DELIMITER csv` is malformed, not `DELIMITER` followed by `CSV`.
            if ((pending == PendingOption::Delimiter || pending == PendingOption::Null || pending == PendingOption::Quote)
                && lower != "as")
            {
                stray_literal = true;
                pending = PendingOption::None;
            }
            /// Likewise, inside the parenthesized option list a bare word right after `HEADER` is its
            /// value, and the only valid values are booleans: `WITH (HEADER csv)` is malformed, not
            /// `HEADER` followed by `FORMAT csv`.
            else if (pending == PendingOption::Header && paren_depth > 0
                && lower != "true" && lower != "on" && lower != "false" && lower != "off")
            {
                stray_literal = true;
                pending = PendingOption::None;
            }
            else if (lower == "format")
            {
                ++pos;
                if (pos->isEnd() || pos->type != TokenType::BareWord)
                {
                    /// A `FORMAT` with no name is malformed; record it (rather than throwing, which would
                    /// tear the connection down) so the handler rejects it with a clean `ErrorResponse`.
                    node->unsupported_option = "a FORMAT without a name";
                    break;
                }
                expected.highlight({pos->begin, pos->end, Highlight::builtin_name});
                parse_format(String(pos->begin, pos->end));
            }
            else if (isCopyFormatKeyword(lower))
            {
                parse_format(lower);
            }
            else if (lower == "with")
            {
                if (!is_first_token)
                    malformed = true;
            }
            else if (lower == "as")
            {
                /// A filler keyword: keep the pending option so `DELIMITER AS '...'` still binds.
                if (pending != PendingOption::Delimiter && pending != PendingOption::Null && pending != PendingOption::Quote)
                    malformed = true;
            }
            else if (lower == "delimiter")
            {
                if (delimiter_value)
                    malformed = true;
                pending = PendingOption::Delimiter;
            }
            else if (lower == "null")
            {
                if (null_value)
                    malformed = true;
                pending = PendingOption::Null;
            }
            else if (lower == "quote")
            {
                if (quote_value)
                    malformed = true;
                pending = PendingOption::Quote;
            }
            else if (lower == "header")
            {
                if (header_seen)
                {
                    malformed = true;
                    pending = PendingOption::None;
                }
                else
                {
                    header_seen = true;
                    header_requested = true;
                    pending = PendingOption::Header;
                }
            }
            else if (lower == "true" || lower == "on" || lower == "false" || lower == "off")
            {
                /// The only boolean option is `HEADER`.
                if (pending == PendingOption::Header)
                    header_requested = lower == "true" || lower == "on";
                else
                    malformed = true;
                pending = PendingOption::None;
            }
            else
            {
                if (unknown_option.empty())
                    unknown_option = word;
                if (paren_depth == 0)
                    after_options = true;
                pending = PendingOption::None;
            }
            ++pos;
        }
        else if (pos->type == TokenType::StringLiteral)
        {
            const auto value = stringLiteralValue(pos->begin, pos->end);
            if (value && pending == PendingOption::Delimiter)
                delimiter_value = value;
            else if (value && pending == PendingOption::Null)
                null_value = value;
            else if (value && pending == PendingOption::Quote)
                quote_value = value;
            else
                stray_literal = true;
            pending = PendingOption::None;
            ++pos;
        }
        else if (pos->type == TokenType::Number)
        {
            /// The only numeric option value is the `1` / `0` spelling of a boolean `HEADER`.
            const std::string_view number(pos->begin, pos->end);
            if (pending == PendingOption::Header && (number == "1" || number == "0"))
                header_requested = number == "1";
            else
                stray_literal = true;
            pending = PendingOption::None;
            ++pos;
        }
        else
        {
            const auto type = pos->type;
            if (type == TokenType::OpeningRoundBracket)
                ++paren_depth;
            else if (type == TokenType::ClosingRoundBracket && paren_depth > 0)
                --paren_depth;
            else if (type != TokenType::Comma)
                malformed = true;
            else if (paren_depth > 0)
            {
                /// A comma ends a bare HEADER, but cannot separate an option from its required value.
                if (pending != PendingOption::None && pending != PendingOption::Header)
                    stray_literal = true;
                pending = PendingOption::None;
            }
            ++pos;
            if (paren_depth > 0 && (type == TokenType::OpeningRoundBracket || type == TokenType::Comma)
                && (pos->type == TokenType::Comma || pos->type == TokenType::ClosingRoundBracket))
                malformed = true;
        }
        is_first_token = false;
    }

    if (paren_depth != 0)
        malformed = true;

    /// `setCopyFormat` (or the `FORMAT` handling above) may already have recorded an unsupported format; keep
    /// that reason rather than overwriting it with a data-formatting-option reason - either is enough to
    /// reject the command, and the format is the more relevant one to report.
    if (!node->unsupported_option.empty())
    {
    }
    else if (!unknown_option.empty())
        node->unsupported_option = fmt::format("the \"{}\" option", unknown_option);
    else if (malformed)
        node->unsupported_option = "malformed option syntax";
    else if (pending == PendingOption::Delimiter || pending == PendingOption::Null || pending == PendingOption::Quote
        || stray_literal)
        node->unsupported_option = "an option with a missing or unexpected value";
    else
    {
        const bool is_csv = node->format == ASTCopyQuery::Formats::CSV;
        const String default_delimiter = is_csv ? "," : "\t";
        /// The `NULL` marker. With `standard_conforming_strings = on` the client spells the `\N` marker as a
        /// plain `'\N'` or as the escape string `E'\\N'`; both arrive here as `\N`. A plain `'\\N'` is a
        /// different, three-byte marker and is rejected below like any other non-default marker.
        ///
        /// For the text format PostgreSQL's default marker is `\N`, which is also ClickHouse's TSV default,
        /// so both an absent `NULL` option and an explicit `NULL '\N'` (what libpq/psycopg2 append) are
        /// no-ops. For CSV PostgreSQL's default is an empty unquoted field; `csv_null_marker` already
        /// defaults to that, and an explicit `NULL ''` restates it, while an explicit `NULL '\N'` selects
        /// the `\N` marker instead - the handler applies the marker to the CSV reader/writer through
        /// `format_csv_null_representation`. Any other marker is rejected rather than silently ignored.
        const String backslash_n = "\\N";
        if (delimiter_value && *delimiter_value != default_delimiter)
            node->unsupported_option = "a non-default DELIMITER";
        else if (quote_value && !is_csv)
            node->unsupported_option = "QUOTE for a format other than CSV";
        else if (quote_value && *quote_value != "\"")
            node->unsupported_option = "a non-default QUOTE";
        else if (null_value && *null_value == backslash_n)
        {
            if (is_csv)
                node->csv_null_marker = backslash_n;
        }
        else if (null_value && null_value->empty())
        {
            if (!is_csv)
                node->unsupported_option = "a non-default NULL marker";
        }
        else if (null_value)
            node->unsupported_option = "a non-default NULL marker";
    }

    node->header = header_requested;
    return true;
}

}
