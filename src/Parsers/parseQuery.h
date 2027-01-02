#pragma once

#include <Core/Types_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <Parsers/IParser.h>

#include <vector>

namespace DB
{

class ASTInsertQuery;

/** Machine-readable details of a parse, for callers that need more than the message in
  * 'out_error_message': the token the error message points at, and - when the caller sets
  * `expected.enable_highlighting` before the call - the syntax highlighting ranges accumulated
  * during parsing (which cover the successfully parsed prefix even when parsing fails).
  */
struct ParserDiagnostics
{
    Expected expected;

    /// The token the error message points at ("failed at position N" counts from its begin).
    /// Only filled in when parsing fails; for an empty query it is the end-of-stream token.
    Token error_token{};

    /// How many times the parser has backtracked: it is limited by `max_parser_backtracks`.
    size_t backtracks = 0;
};

/// Parse query or set 'out_error_message'.
ASTPtr tryParseQuery(
    IParser & parser,
    const char * & _out_query_end, // query start as input parameter, query end as output
    const char * end,
    std::string & out_error_message,
    bool hilite,
    const std::string & description,
    bool allow_multi_statements,    /// If false, check for non-space characters after semicolon and set error message if any.
    size_t max_query_size,          /// If (end - pos) > max_query_size and query is longer than max_query_size then throws "Max query size exceeded".
                                    /// Disabled if zero. Is used in order to check query size if buffer can contains data for INSERT query.
    size_t max_parser_depth,
    size_t max_parser_backtracks,
    bool skip_insignificant,   /// If true, lexer will skip all insignificant tokens (e.g. whitespaces)
    ParserDiagnostics * diagnostics = nullptr);


/// Parse query or throw an exception with error message.
ASTPtr parseQueryAndMovePosition(
    IParser & parser,
    const char * & pos,                /// Moved to end of parsed fragment.
    const char * end,
    const std::string & description,
    bool allow_multi_statements,
    size_t max_query_size,
    size_t max_parser_depth,
    size_t max_parser_backtracks);

ASTPtr parseQuery(
    IParser & parser,
    const char * begin,
    const char * end,
    const std::string & description,
    size_t max_query_size,
    size_t max_parser_depth,
    size_t max_parser_backtracks);

ASTPtr parseQuery(
    IParser & parser,
    const std::string & query,
    const std::string & query_description,
    size_t max_query_size,
    size_t max_parser_depth,
    size_t max_parser_backtracks);

ASTPtr parseQuery(
    IParser & parser,
    const std::string & query,
    size_t max_query_size,
    size_t max_parser_depth,
    size_t max_parser_backtracks);

ASTPtr parseQueryFromText(IParser & parser, std::string_view query);


/** Split queries separated by ; on to list of single queries
  * Returns pointer to the end of last successfully parsed query (first), and true if all queries are successfully parsed (second)
  * NOTE: INSERT's data should be placed in single line.
  */
std::pair<const char *, bool> splitMultipartQuery(
    const std::string & queries,
    Strings & queries_list,
    size_t max_query_size,
    size_t max_parser_depth,
    size_t max_parser_backtracks,
    bool allow_settings_after_format_in_insert,
    bool implicit_select);

/** Return the `INSERT` that owns the inline (raw) data section of a parsed statement, if any.
  * This is either the statement itself or the `INSERT` explained by an `EXPLAIN INSERT ...`.
  * All the places that locate the inline-data boundary must use this function, so that every
  * inline-data carrier is treated the same way.
  */
ASTInsertQuery * getInsertAST(const ASTPtr & ast);

/** If the query contains raw data part, such as INSERT ... FORMAT ..., return a pointer to it.
  * The SQL parser stops at the raw data part, which is parsed by a separate parser.
  */
const char * getInsertData(const ASTPtr & ast);

}
