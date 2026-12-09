#pragma once

#include <base/types.h>

#include <string_view>


namespace DB
{

/** Hides what can be a secret in the text of a query that was not parsed.
  *
  * The secrets of a parsed query are found in its AST: the password of a user, the credentials in the
  * arguments of a table function or an engine, and so on (see `IAST::formatForLogging`). A query with
  * a syntax error has no AST, while its text still goes to the server log, to `system.query_log` and
  * into the message of the syntax error. It is unknown where the secrets are in such a text, so
  * everything that is likely to be one is hidden:
  *
  * - every string literal: secrets are written as string literals;
  * - everything from the first quote, if the quotes do not pair the way the author of the query meant them to:
  *   some quote, heredoc or multiline comment is not closed, or a word touches a quote.
  *   It is unknown then where the string literals are
  *   (in `SELECT 'a FROM t WHERE password = 'qwerty'` the lexer takes `qwerty` for a name);
  * - a value that is not a string literal, if it is assigned to a name that speaks of a secret
  *   (`password = "qwerty"`, `secret_access_key = qwerty`, `ssl_key_passphrase = qwerty`), or written after
  *   such a name without `=` (`password qwerty` in the source of a dictionary), or follows `IDENTIFIED BY`.
  *   A value without quotes has no end of its own, and it is not necessarily one token,
  *   so it is hidden up to the next whitespace: `IDENTIFIED BY abc-qwerty`, `password = @qwerty`,
  *   and `abc--qwerty`, the rest of which is a comment for the lexer;
  * - every name in double quotes or backticks, if `hide_quoted_identifiers` is set. It is for the
  *   dialects other than SQL, which quote string literals this way.
  *
  * The rest is kept, so the structure of the query - where the syntax error is - survives.
  * This is a deliberate limit, not a guarantee: a name cannot be told from a mistyped keyword,
  * so a secret written as a name stays in the text unless one of the rules above applies.
  *
  * The whole text from `begin` to `end` is looked at, and the part of it from `from` to `to` is returned:
  * the tokens that begin there, so these two are to be the boundaries of tokens.
  * `hidden_parts` is set if anything was hidden in the returned part. If `max_size` is not zero,
  * the result is cut after the token that makes it this long: it is for a caller that shows only the beginning.
  */
String hideSecretsInUnparsedQuery(
    const char * begin,
    const char * end,
    const char * from,
    const char * to,
    bool hide_quoted_identifiers = false,
    bool * hidden_parts = nullptr,
    size_t max_size = 0);

String hideSecretsInUnparsedQuery(std::string_view query, bool hide_quoted_identifiers = false, bool * hidden_parts = nullptr);


/** Hides the secrets in the text of an SQL query that has a syntax error.
  *
  * The query is cut where the parser stops, and the part before that is completed to a valid query:
  * the brackets that are left open are closed, the keyword `VALUES` is added to an `INSERT` that has stopped
  * before its data, and a few tokens at the end are dropped if it does not parse still.
  * The AST of that query tells what is secret in this part: the values that are hidden in a query
  * without a syntax error are hidden, and so are the string literals that the parser has read
  * and the AST does not have (the value of a setting that is set once more after that):
  * the AST tells nothing about them. Nothing else is:
  *
  *     SELECT * FROM mysql('host:3306', 'db', 'table', 'user', 'qwerty') WHERE name = 'Alice' ORDER name
  *     SELECT * FROM mysql('host:3306', 'db', 'table', 'user', '[HIDDEN]') WHERE name = 'Alice' ORDER name
  *
  * The rest of the query, starting from where the parser stops, is not parsed,
  * and `hideSecretsInUnparsedQuery` hides what is likely to be a secret there:
  *
  *     SELECT * FROM t WHERE name = 'Alice' ORDER name SETTINGS additional_table_filters = 'qwerty'
  *     SELECT * FROM t WHERE name = 'Alice' ORDER name SETTINGS additional_table_filters = '[HIDDEN]'
  *
  * If the part before the error cannot be completed to a query, or a secret of its AST is not found
  * among its tokens, the whole query is treated as its rest. The text between the tokens
  * (whitespace and comments) is kept as it is.
  *
  * It parses the query a few times and can throw whatever the parser throws when it hits its limits.
  */
String hideSecretsInQueryWithSyntaxError(
    std::string_view query,
    bool allow_settings_after_format_in_insert,
    bool implicit_select,
    size_t max_parser_depth,
    size_t max_parser_backtracks);

}
