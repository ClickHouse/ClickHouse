#include <Server/MySQLHandler.h>
#include <Server/MySQLHandlerFactory.h>

#include <algorithm>
#include <array>
#include <limits>
#include <optional>
#include <Access/AccessControl.h>
#include <Access/Authentication.h>
#include <Access/Common/AccessFlags.h>
#include <Access/Credentials.h>
#include <Access/User.h>
#include <Core/MySQL/Authentication.h>
#include <Core/MySQL/ClientCharsets.h>
#include <Core/MySQL/PacketsConnection.h>
#include <Core/MySQL/PacketsGeneric.h>
#include <Core/MySQL/PacketsPreparedStatements.h>
#include <Core/MySQL/PacketsProtocolText.h>
#include <Core/NamesAndTypes.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Core/SettingsEnums.h>
#include <Core/UUID.h>
#include <IO/LimitReadBuffer.h>
#include <IO/ReadBufferFromPocoSocket.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromPocoSocket.h>
#include <IO/WriteBuffer.h>
#include <IO/copyData.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/Session.h>
#include <Interpreters/executeQuery.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectIntersectExceptQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTShowColumnsQuery.h>
#include <Parsers/ASTShowIndexesQuery.h>
#include <Parsers/ASTShowTablesQuery.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/IParser.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>
#include <Parsers/TablePropertiesQueriesASTs.h>
#include <Parsers/TokenIterator.h>
#include <Server/TCPServer.h>
#include <Storages/IStorage.h>
#include <Storages/StorageAlias.h>
#include <base/scope_guard.h>
#include <Common/CurrentThread.h>
#include <Common/FieldVisitorToString.h>
#include <Common/QueryScope.h>
#include <Common/NetException.h>
#include <Common/OpenSSLHelpers.h>
#include <Common/SettingSource.h>
#include <Common/SettingsChanges.h>
#include <Common/StringUtils.h>
#include <Common/config_version.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Poco/String.h>
#include <Common/re2.h>
#include <Common/setThreadName.h>

#if USE_SSL
#    include <Poco/Net/SSLManager.h>
#    include <Poco/Net/SecureStreamSocket.h>
#endif

namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_settings_after_format_in_insert;
    extern const SettingsDialect dialect;
    extern const SettingsBool implicit_select;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_query_size;
    extern const SettingsSeconds receive_timeout;
    extern const SettingsSeconds send_timeout;
}

namespace ServerSetting
{
    extern const ServerSettingsString default_session_user;
    extern const ServerSettingsUInt64 handshake_timeout_milliseconds;
}

using namespace MySQLProtocol;
using namespace MySQLProtocol::Generic;
using namespace MySQLProtocol::ProtocolText;
using namespace MySQLProtocol::ConnectionPhase;
using namespace MySQLProtocol::PreparedStatements;

#if USE_SSL
using Poco::Net::SecureStreamSocket;
using Poco::Net::SSLManager;
#endif

namespace ErrorCodes
{
    extern const int AUTHENTICATION_FAILED;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int NOT_IMPLEMENTED;
    extern const int MYSQL_CLIENT_INSUFFICIENT_CAPABILITIES;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNSUPPORTED_METHOD;
    extern const int OPENSSL_ERROR;
    extern const int SOCKET_TIMEOUT;
    extern const int SYNTAX_ERROR;
    extern const int TOO_MANY_COLUMNS;
    extern const int UNKNOWN_PACKET_FROM_CLIENT;
    extern const int UNSUPPORTED_PARAMETER;
}

static const size_t PACKET_HEADER_SIZE = 4;
static const size_t SSL_REQUEST_PAYLOAD_SIZE = 32;

/** The handshake response is read before the client is authenticated, so its size has to be bounded.
  * The fields it carries are a user name, a database name, an authentication plugin name and an
  * authentication response, so this is generous: a real client sends a few hundred bytes.
  * Without a bound, a peer can make the server grow memory while sending a response that never ends:
  * `MySQLPacketPayloadReadBuffer` follows a chain of maximum-size (16 MiB) packets as one logical
  * message, and the fields inside the response are read up to a terminator.
  */
static const size_t MAX_HANDSHAKE_RESPONSE_PAYLOAD_SIZE = 64 * 1024;

static bool checkShouldReplaceQuery(const String & query, const String & prefix)
{
    return query.length() >= prefix.length()
        && std::equal(prefix.begin(), prefix.end(), query.begin(), [](char a, char b) { return std::tolower(a) == std::tolower(b); });
}

static constexpr auto MYSQL_SETUP_SESSION_SCOPE = R"((?:@@(?:(?:SESSION|LOCAL)\.)?|(?:SESSION|LOCAL)[[:space:]]+)?)";
static constexpr auto MYSQL_SETUP_ASSIGNMENT = R"((?:autocommit|character_set_results|foreign_key_checks|sql_mode|wait_timeout))";

static bool mentionsClientCharset(re2::StringPiece text)
{
    /// Check raw text, including comments. MySQL executes the text inside version comments.
    static const re2::RE2 expr(R"((?i)^SET[[:space:]]+NAMES|character_set_client|\b(?:NAMES|CHARACTER|CHARSET)\b)");
    chassert(expr.ok());
    return re2::RE2::PartialMatch(text, expr);
}

static bool isFederatedServerSetupSetCommand(const String & query)
{
    re2::RE2::Options regexp_options;
    regexp_options.set_case_sensitive(false);
    static const re2::RE2 expr(
        "(^(SET NAMES(.*)))"
        "|(^(SET character_set_results(.*)))"
        "|(^(SET FOREIGN_KEY_CHECKS(.*)))"
        "|(^(SET AUTOCOMMIT(.*)))"
        "|(^(SET sql_mode(.*)))"
        "|(^(SET @@(.*)))"
        "|(^(SET SESSION TRANSACTION ISOLATION LEVEL(.*)))", regexp_options);
    chassert(expr.ok());
    return re2::RE2::FullMatch(query, expr);
}

static bool isCharsetSetupSetCommand(const String & query)
{
    /// Keep other forms of `SET` on the normal execution path unless they declare a client charset.
    static const re2::RE2 charset_setup_prefix(
        fmt::format(
            R"((?i)^SET[[:space:]]+(?:NAMES\b|CHARACTER[[:space:]]+SET\b|CHARSET\b|{}(?:character_set_client|{})[[:space:]]*=))",
            MYSQL_SETUP_SESSION_SCOPE,
            MYSQL_SETUP_ASSIGNMENT));
    chassert(charset_setup_prefix.ok());
    return re2::RE2::PartialMatch(query, charset_setup_prefix) && mentionsClientCharset(query);
}

static void validateSetupStatement(const String & query)
{
    Tokens tokens(query.data(), query.data() + query.size());
    IParser::Pos pos(tokens, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    const auto begin = pos;
    while (pos.isValid() && pos->type != TokenType::Semicolon)
        ++pos;
    const auto end = pos;

    ParserToken(TokenType::Semicolon).ignore(pos);
    if (begin == end || !pos->isEnd())
        throw Exception(ErrorCodes::SYNTAX_ERROR, "Expected a single MySQL setup statement");
}

static Exception unsupportedClientCharsetException(std::string_view charset)
{
    return Exception(
        ErrorCodes::UNSUPPORTED_PARAMETER,
        "The MySQL interface does not support the character set '{}' of the client. Use utf8mb4",
        charset);
}

static bool validateCharsetSetupAssignment(re2::StringPiece assignment)
{
    /// Restrict charset names to a bare word or a word enclosed in matching quotes.
    static constexpr auto name = R"((?:\w+|'\w+'|"\w+"|`\w+`))";
    static const re2::RE2 set_names(
        fmt::format(
            R"((?i)[[:space:]]*NAMES(?:[[:space:]]*=[[:space:]]*|[[:space:]]+)({0}))"
            R"((?:[[:space:]]+COLLATE[[:space:]]+{0})?[[:space:]]*)",
            name));
    static const re2::RE2 set_charset(
        fmt::format(
            R"((?i)[[:space:]]*(?:(?:CHARACTER[[:space:]]+SET|CHARSET)[[:space:]]+)"
            R"(|{}character_set_client[[:space:]]*=[[:space:]]*)({})[[:space:]]*)",
            MYSQL_SETUP_SESSION_SCOPE,
            name));
    static const re2::RE2 setup_assignment(
        fmt::format(R"((?is)[[:space:]]*{}{}[[:space:]]*=(.*))", MYSQL_SETUP_SESSION_SCOPE, MYSQL_SETUP_ASSIGNMENT));
    chassert(set_names.ok() && set_charset.ok() && setup_assignment.ok());

    String value;
    if (re2::RE2::FullMatch(assignment, set_names, &value) || re2::RE2::FullMatch(assignment, set_charset, &value))
    {
        std::string_view charset = value;
        if (!isWordCharASCII(charset.front()))
            charset = charset.substr(1, charset.size() - 2);
        if (!equalsCaseInsensitive(charset, "DEFAULT") && !isClientCharsetSupported(charset))
            throw unsupportedClientCharsetException(charset);
        return true;
    }

    /// Validate companion setup assignments before acknowledging the entire statement.
    if (mentionsClientCharset(assignment) || !re2::RE2::FullMatch(assignment, setup_assignment, &value))
        return false;

    Tokens tokens(value.data(), value.data() + value.size());
    IParser::Pos pos(tokens, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    return ParserExpression().ignore(pos) && pos->isEnd();
}

static bool validateSetupStatementClientCharsets(const String & query, bool require_charset)
{
    if (!mentionsClientCharset(query))
        /// The initial routing check can see only part of the packet. A word boundary in that
        /// fragment may disappear after the rest of the query is read.
        return !require_charset;

    Lexer lexer(query.data(), query.data() + query.size());
    const char * begin = lexer.nextToken().end; /// Skip `SET`.
    size_t depth = 0;
    for (auto token = lexer.nextToken(); !token.isEnd(); token = lexer.nextToken())
    {
        if (token.isError() || token.type == TokenType::Comment)
            return false;
        if (token.type == TokenType::OpeningRoundBracket)
            ++depth;
        else if (token.type == TokenType::ClosingRoundBracket)
        {
            if (!depth)
                return false;
            --depth;
        }
        else if (token.type == TokenType::Comma && depth == 0)
        {
            if (!validateCharsetSetupAssignment({begin, static_cast<size_t>(token.begin - begin)}))
                return false;
            begin = token.end;
        }
        else if (token.type == TokenType::Semicolon)
        {
            /// A single statement was already checked by `validateSetupStatement`. Keep rejecting comments
            /// on charset statements, including after the optional trailing semicolon.
            const auto tail = lexer.nextToken();
            return depth == 0
                && (tail.isEnd() || (tail.type == TokenType::Whitespace && lexer.nextToken().isEnd()))
                && validateCharsetSetupAssignment({begin, static_cast<size_t>(token.begin - begin)});
        }
    }
    return depth == 0
        && validateCharsetSetupAssignment({begin, static_cast<size_t>(query.data() + query.size() - begin)});
}

/// Always return an empty set with appropriate column definitions for SHOW WARNINGS queries
/// See also: https://dev.mysql.com/doc/refman/8.0/en/show-warnings.html
static String showWarningsReplacementQuery([[maybe_unused]] const String & query)
{
    return "SELECT '' AS Level, 0::UInt32 AS Code, '' AS Message WHERE false";
}

static String showCountWarningsReplacementQuery([[maybe_unused]] const String & query)
{
    return "SELECT 0::UInt64 AS `@@session.warning_count`";
}

/// Replace "[query(such as SHOW VARIABLES...)]" into "".
static String selectEmptyReplacementQuery(const String & query)
{
    std::ignore = query;
    return "select ''";
}

/// Parse `text` as exactly one string literal (and nothing else) and return its unescaped value.
/// Returns nullopt if `text` is not a single string literal, so callers can reject client input
/// instead of concatenating it into a query (which would allow SQL injection over the MySQL wire).
static std::optional<String> tryParseSingleStringLiteral(const String & text)
{
    Tokens tokens(text.data(), text.data() + text.size(), DBMS_DEFAULT_MAX_QUERY_SIZE);
    IParser::Pos pos(tokens, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    Expected expected;
    ASTPtr ast;
    if (!ParserStringLiteral().parse(pos, ast, expected))
        return std::nullopt;
    /// Accept one optional trailing ';' then end-of-stream: executeQuery treats ';' as
    /// end-of-query, so a benign programmatic client may send "SHOW TABLE STATUS LIKE 'x';".
    /// A second statement after the ';' leaves pos before end -> rejected, so this stays injection-safe.
    ParserToken(TokenType::Semicolon).ignore(pos, expected);
    if (!pos->isEnd())
        return std::nullopt;
    return ast->as<ASTLiteral &>().value.safeGet<String>();
}

/// Replace "SHOW TABLE STATUS LIKE 'xx'" into a SELECT from INFORMATION_SCHEMA.TABLES.
/// Both statements describe the same MySQL metadata family, so they must share one mapping:
/// a client mixing the two introspection paths has to see identical values for one object.
static String showTableStatusReplacementQuery(const String & query)
{
    const String prefix = "SHOW TABLE STATUS LIKE ";
    String pattern;
    /// The dispatcher matched the key "SHOW TABLE STATUS LIKE" (22 chars, no separator) but we slice
    /// at prefix.length() (23, includes the space). Require that separator byte to be whitespace,
    /// else "SHOW TABLE STATUS LIKEx'a'" would skip the stray byte and be coerced into a lookup.
    if (query.size() > prefix.size() && isWhitespaceASCII(query[prefix.size() - 1]))
    {
        /// Parse the LIKE argument as a single string literal and re-quote it. The raw client
        /// suffix must never be concatenated verbatim: that allowed injecting an arbitrary tail
        /// (e.g. "" UNION SELECT ... FROM system.users) into the generated query. If the suffix
        /// is not exactly one string literal, match nothing rather than risk injection.
        if (auto parsed = tryParseSingleStringLiteral(query.data() + prefix.length()))
            pattern = *parsed;
    }
    return (
        "SELECT"
        " table_name AS Name,"
        " engine AS Engine,"
        " version AS Version,"
        " row_format AS Row_format,"
        " table_rows AS Rows,"
        " avg_row_length AS Avg_row_length,"
        " data_length AS Data_length,"
        " max_data_length AS Max_data_length,"
        " index_length AS Index_length,"
        " data_free AS Data_free,"
        " auto_increment AS Auto_increment,"
        " create_time AS Create_time,"
        " update_time AS Update_time,"
        " check_time AS Check_time,"
        " table_collation AS Collation,"
        " checksum AS Checksum,"
        " create_options AS Create_options,"
        " table_comment AS Comment"
        " FROM INFORMATION_SCHEMA.TABLES"
        /// MySQL scopes SHOW TABLE STATUS to the session's default database, so the translation
        /// must constrain table_schema too, or a lookup would also return same-named tables from
        /// other databases. The replacement is executed with the session's query context, so
        /// currentDatabase() resolves to that session database (it also tracks later USE
        /// statements). MySQL's "No database selected" state cannot arise here: a ClickHouse
        /// session always has a current database (the server default when the client sent none).
        " WHERE table_schema = currentDatabase() AND table_name LIKE "
        + quoteString(pattern));
}

static std::optional<String> setSettingReplacementQuery(const String & query, const String & mysql_setting, const String & clickhouse_setting)
{
    const String prefix = "SET " + mysql_setting;
    if (!checkShouldReplaceQuery(query, prefix))
        return std::nullopt;

    /// checkShouldReplaceQuery is only a byte-prefix check, so it also matches a longer variable
    /// that merely starts with the mapped name (e.g. "SET SQL_SELECT_LIMITED=1" matches the
    /// "SET SQL_SELECT_LIMIT" prefix). Require a word boundary after the name: the next character
    /// must not continue an identifier. Otherwise this is a different variable, so leave the query
    /// untranslated (it passes through and errors safely as an unknown setting) instead of resetting
    /// the unrelated mapped setting below.
    if (query.length() > prefix.length() && isWordCharASCII(query[prefix.length()]))
        return std::nullopt;

    /// Parse the "= <value>" tail and re-serialize the value rather than concatenating the raw
    /// client suffix. Concatenation let a client smuggle a tail into the generated query
    /// (e.g. "SET SQL_SELECT_LIMIT=1, max_threads=42" became "SET limit=1, max_threads=42").
    /// Only translate when the full tail is exactly "= <literal|DEFAULT>" with an optional single
    /// trailing ';' (executeQuery treats ';' as end-of-query, so a benign programmatic client may
    /// send "SET SQL_SELECT_LIMIT=2;"). Anything else (a malformed value, or an injected tail such
    /// as ", max_threads=42" or a second statement after ';') is rejected: throw instead of
    /// silently resetting the mapped setting to DEFAULT, which would change the caller's session
    /// state on a malformed input and report success.
    const String tail = query.data() + prefix.length();
    Tokens tokens(tail.data(), tail.data() + tail.size(), DBMS_DEFAULT_MAX_QUERY_SIZE);
    IParser::Pos pos(tokens, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    Expected expected;

    if (!ParserToken(TokenType::Equals).ignore(pos, expected))
        throw Exception(ErrorCodes::SYNTAX_ERROR, "Expected '=' after '{}'", prefix);

    String value;
    ASTPtr ast;
    if (ParserKeyword(Keyword::DEFAULT).ignore(pos, expected))
        value = "DEFAULT";
    else if (ParserLiteral().parse(pos, ast, expected))
        value = applyVisitor(FieldVisitorToString(), ast->as<ASTLiteral &>().value);
    else
        throw Exception(ErrorCodes::SYNTAX_ERROR, "Expected a single value after '{} ='", prefix);

    ParserToken(TokenType::Semicolon).ignore(pos, expected);
    if (!pos->isEnd())
        throw Exception(ErrorCodes::SYNTAX_ERROR, "Unexpected trailing tokens after '{} = <value>'", prefix);

    return "SET " + clickhouse_setting + " = " + value;
}

/// Replace "KILL QUERY [connection_id]" into "KILL QUERY WHERE query_id LIKE 'mysql:[connection_id]:xxx'".
static String killConnectionIdReplacementQuery(const String & query)
{
    const String prefix = "KILL QUERY ";
    /// The dispatcher matched the key "KILL QUERY" (10 chars, no separator) but we slice at
    /// prefix.length() (11, includes the space). Require that separator byte to be whitespace,
    /// else "KILL QUERY;12"/"KILL QUERYx12" would skip the stray byte and be coerced into a cancel.
    if (query.size() > prefix.size() && isWhitespaceASCII(query[prefix.size() - 1]))
    {
        String suffix = query.data() + prefix.length();
        /// Capture the digits of the connection id and accept one optional trailing ';' plus
        /// surrounding whitespace: "^[0-9]" accepted only a single digit and silently dropped every
        /// multi-digit id (e.g. "KILL QUERY 12"), and a benign programmatic client may send
        /// "KILL QUERY 12;" (executeQuery treats ';' as end-of-query). Only the captured digits are
        /// substituted, so any other tail (a non-numeric id, or a second statement after ';') fails
        /// the match and stays injection-safe.
        static const re2::RE2 expr(R"(^\s*([0-9]+)\s*;?\s*$)");
        String connection_id_str;
        if (re2::RE2::FullMatch(suffix, expr, &connection_id_str))
        {
            String replacement = fmt::format("KILL QUERY WHERE query_id LIKE 'mysql:{}:%'", connection_id_str);
            return replacement;
        }
    }
    return query;
}

/// Lowercase every string literal reachable through this node (a plain literal, a literal
/// tuple/array, or a tuple/array function of literals, as on the right side of IN).
/// Returns whether at least one string was lowercased.
static bool lowercaseStringLiterals(ASTPtr & node)
{
    if (auto * literal = node->as<ASTLiteral>())
    {
        if (literal->value.getType() == Field::Types::String)
        {
            literal->value = Poco::toLower(literal->value.safeGet<String>());
            return true;
        }
        if (literal->value.getType() == Field::Types::Tuple || literal->value.getType() == Field::Types::Array)
        {
            bool lowered = false;
            auto lower_elements = [&](auto & elements)
            {
                for (auto & element : elements)
                {
                    if (element.getType() == Field::Types::String)
                    {
                        element = Poco::toLower(element.template safeGet<String>());
                        lowered = true;
                    }
                }
            };
            if (literal->value.getType() == Field::Types::Tuple)
            {
                auto elements = literal->value.safeGet<Tuple>();
                lower_elements(elements);
                literal->value = std::move(elements);
            }
            else
            {
                auto elements = literal->value.safeGet<Array>();
                lower_elements(elements);
                literal->value = std::move(elements);
            }
            return lowered;
        }
        return false;
    }

    if (const auto * function = node->as<ASTFunction>();
        function && (function->name == "tuple" || function->name == "array") && function->arguments)
    {
        bool lowered = false;
        for (auto & argument : function->arguments->children)
            lowered |= lowercaseStringLiterals(argument);
        return lowered;
    }

    return false;
}

/// Whether this column of the synthetic SHOW COLLATION result set is string-valued.
/// Only these participate in case-insensitive matching: wrapping a numeric column
/// (`Id`, `Sortlen`) in `lower` would throw instead of comparing.
static bool isStringValuedCollationColumn(const String & name)
{
    static constexpr std::array string_columns{"Collation", "Charset", "Default", "Compiled", "Pad_attribute"};
    return std::any_of(string_columns.begin(), string_columns.end(), [&](const auto * column) { return name == column; });
}

/// MySQL matches collation and charset names case-insensitively and resolves column names in the
/// WHERE clause of SHOW statements case-insensitively, while ClickHouse compares strings bytewise
/// and resolves identifiers case-sensitively. Rewrite the parsed "SHOW COLLATION WHERE ..." filter
/// so that the comparison forms MySQL clients use keep their MySQL semantics: canonicalize
/// identifiers to the column names of the synthetic result set, and for "=", "!=", "LIKE" and "IN"
/// comparisons of a string-valued column against string literals, lowercase both sides (every
/// string value in the synthetic set has a single known spelling, so this is lossless). Numeric
/// columns are left untouched: ClickHouse already coerces string literals to numbers there.
static void makeShowCollationsFilterCaseInsensitive(ASTPtr & node)
{
    if (auto * identifier = node->as<ASTIdentifier>())
    {
        static constexpr std::array canonical_columns{"Collation", "Charset", "Id", "Default", "Compiled", "Sortlen", "Pad_attribute"};
        for (const auto * column : canonical_columns)
        {
            if (Poco::icompare(identifier->name(), column) == 0)
            {
                node = make_intrusive<ASTIdentifier>(String(column));
                break;
            }
        }
        return;
    }

    if (auto * function = node->as<ASTFunction>();
        function && function->arguments && function->arguments->children.size() == 2
        && (function->name == "equals" || function->name == "notEquals" || function->name == "like"
            || function->name == "notLike" || function->name == "ilike" || function->name == "notILike"
            || function->name == "in" || function->name == "notIn"))
    {
        /// Canonicalize identifiers first, then decide by the canonical name whether this
        /// comparison targets a string-valued column.
        for (auto & argument : function->arguments->children)
            makeShowCollationsFilterCaseInsensitive(argument);

        bool string_column = false;
        for (const auto & argument : function->arguments->children)
            if (const auto * argument_identifier = argument->as<ASTIdentifier>();
                argument_identifier && isStringValuedCollationColumn(argument_identifier->name()))
                string_column = true;

        if (string_column)
        {
            bool lowered_literal = false;
            for (auto & argument : function->arguments->children)
                lowered_literal |= lowercaseStringLiterals(argument);
            if (lowered_literal)
                for (auto & argument : function->arguments->children)
                    if (argument->as<ASTIdentifier>())
                        argument = makeASTFunction("lower", argument);
        }
        return;
    }

    for (auto & child : node->children)
        makeShowCollationsFilterCaseInsensitive(child);
}

/// Replace "SHOW COLLATION [LIKE 'pattern' | WHERE <expr>]" with a response enumerating every
/// collation the server actually puts on the wire, in the shape MySQL uses for this statement:
/// `utf8mb4_0900_ai_ci` (advertised in the handshake and stamped on string columns in result-set
/// metadata) and `binary` (stamped on numeric and other non-string columns). The set must be
/// complete: MySQL Connector/NET builds its charset-id dictionary from this result and fails on
/// any `ColumnDefinition41.character_set` id missing from it (an empty result makes it skip the
/// lookup, a partial one makes it throw).
static String showCollationsReplacementQuery(const String & query)
{
    static constexpr auto collations = "SELECT"
        " 'utf8mb4_0900_ai_ci' AS `Collation`,"
        " 'utf8mb4' AS `Charset`,"
        " 255 AS `Id`,"
        " 'Yes' AS `Default`,"
        " 'Yes' AS `Compiled`,"
        " 0 AS `Sortlen`,"
        " 'NO PAD' AS `Pad_attribute`"
        " UNION ALL SELECT"
        " 'binary' AS `Collation`,"
        " 'binary' AS `Charset`,"
        " 63 AS `Id`,"
        " 'Yes' AS `Default`,"
        " 'Yes' AS `Compiled`,"
        " 1 AS `Sortlen`,"
        " 'NO PAD' AS `Pad_attribute`";

    const String prefix = "SHOW COLLATION";
    const String tail = query.size() > prefix.size() ? String(query.data() + prefix.size()) : String();

    /// The dispatcher is only a byte-prefix check; a word character right after the prefix means
    /// a different statement (e.g. "SHOW COLLATIONX"), so leave it untranslated to error naturally.
    if (!tail.empty() && isWordCharASCII(tail[0]))
        return query;

    /// The dispatcher routes every prefix match here, so the filtered forms of the statement
    /// ("SHOW COLLATION LIKE 'pattern'", "SHOW COLLATION WHERE <expr>") also land in this
    /// function and their filter must be honored, not dropped. Parse the tail and re-serialize
    /// the filter instead of concatenating the raw client suffix (which would allow SQL injection
    /// over the MySQL wire). Any malformed tail is left untranslated so the client gets a syntax
    /// error rather than a silently unfiltered result.
    Tokens tokens(tail.data(), tail.data() + tail.size(), DBMS_DEFAULT_MAX_QUERY_SIZE);
    IParser::Pos pos(tokens, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    Expected expected;

    String filter;
    if (ParserKeyword(Keyword::LIKE).ignore(pos, expected))
    {
        ASTPtr ast;
        if (!ParserStringLiteral().parse(pos, ast, expected))
            return query;
        /// MySQL matches collation names case-insensitively, so use ILIKE.
        filter = " WHERE `Collation` ILIKE " + quoteString(ast->as<ASTLiteral &>().value.safeGet<String>());
    }
    else if (ParserKeyword(Keyword::WHERE).ignore(pos, expected))
    {
        ASTPtr ast;
        if (!ParserExpression().parse(pos, ast, expected))
            return query;
        makeShowCollationsFilterCaseInsensitive(ast);
        filter = " WHERE " + ast->formatWithSecretsOneLine();
    }

    /// Accept one optional trailing ';' then end-of-stream (executeQuery treats ';' as
    /// end-of-query). Anything else is a tail this translation does not understand.
    ParserToken(TokenType::Semicolon).ignore(pos, expected);
    if (!pos->isEnd())
        return query;

    return "SELECT * FROM (" + String(collations) + ")" + filter;
}


/** MySQL returns this error code, HY000, so should we.
  *
  * These error codes represent the worst legacy practices in software engineering from 1970s
  * (fixed-size fields, short variable names, cryptic abbreviations, lack of documentation, made-up alphabets)
  * We should never ever fall into these practices, and having this compatibility error code is probably the only exception.
  *
  * You might be wondering, why it is HY000, and more precisely, what do the letters H and Y mean?
  * The history does not know. The best answer I found is:
  * https://dba.stackexchange.com/questions/241506/what-does-hy-stand-for-in-error-code
  * Also, https://en.wikipedia.org/wiki/SQLSTATE
  *
  * Apparently, they decide to allocate alphanumeric characters for some meaning,
  * then split their range (0..9A..Z) to some intervals for the system, user, and other categories,
  * and the letter H appeared to be the first in some category.
  *
  * Also, the letter Y is chosen, because it is the highest, but someone afraid to took letter Z,
  * and decided that the second highest letter is good enough.
  *
  * This will forever remind us about the mistakes made by previous generations of software engineers.
  */
static constexpr const char * mysql_error_code = "HY000";


MySQLHandler::MySQLHandler(
    IServer & server_,
    TCPServer & tcp_server_,
    const Poco::Net::StreamSocket & socket_,
    bool ssl_enabled, bool secure_required_,
     uint32_t connection_id_,
    std::optional<String> default_session_user_,
    const ProfileEvents::Event & read_event_,
    const ProfileEvents::Event & write_event_)
    : Poco::Net::TCPServerConnection(socket_)
    , server(server_)
    , tcp_server(tcp_server_)
    , log(getLogger("MySQLHandler"))
    , secure_required(secure_required_)
    , connection_id(connection_id_)
    , default_session_user(std::move(default_session_user_))
    , auth_plugin(new MySQLProtocol::Authentication::Native41())
    , read_event(read_event_)
    , write_event(write_event_)
{
    server_capabilities = CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA | CLIENT_CONNECT_WITH_DB | CLIENT_DEPRECATE_EOF | CLIENT_CONNECT_ATTRS;
    if (ssl_enabled)
        server_capabilities |= CLIENT_SSL;

    queries_replacements.emplace("SHOW WARNINGS", showWarningsReplacementQuery);
    queries_replacements.emplace("SHOW COUNT(*) WARNINGS", showCountWarningsReplacementQuery);
    queries_replacements.emplace("KILL QUERY", killConnectionIdReplacementQuery);
    queries_replacements.emplace("SHOW TABLE STATUS LIKE", showTableStatusReplacementQuery);
    queries_replacements.emplace("SHOW VARIABLES", selectEmptyReplacementQuery);
    queries_replacements.emplace("SHOW COLLATION", showCollationsReplacementQuery);
    settings_replacements.emplace("SQL_SELECT_LIMIT", "limit");
    settings_replacements.emplace("NET_WRITE_TIMEOUT", "send_timeout");
    settings_replacements.emplace("NET_READ_TIMEOUT", "receive_timeout");
}

MySQLHandler::~MySQLHandler() = default;

void MySQLHandler::run()
{
    DB::setThreadName(ThreadName::MYSQL_HANDLER);

    session = std::make_unique<Session>(server.context(), ClientInfo::Interface::MYSQL);
    SCOPE_EXIT({ session.reset(); });

    session->setClientConnectionId(connection_id);

    const Settings & settings = server.context()->getSettingsRef();
    socket().setReceiveTimeout(settings[Setting::receive_timeout]);
    socket().setSendTimeout(settings[Setting::send_timeout]);

    in = std::make_shared<ReadBufferFromPocoSocket>(socket(), read_event);
    out = std::make_shared<AutoCanceledWriteBuffer<WriteBufferFromPocoSocket>>(socket(), write_event);
    packet_endpoint = std::make_shared<MySQLProtocol::PacketEndpoint>(*in, *out, sequence_id);

    in->setHandshakeTimeout(server.context()->getServerSettings()[ServerSetting::handshake_timeout_milliseconds]);

    try
    {
        Handshake handshake(server_capabilities, connection_id, VERSION_STRING + String("-") + VERSION_NAME,
            auth_plugin->getName(), auth_plugin->getAuthPluginData(), CharacterSet::utf8mb4_0900_ai_ci);
        packet_endpoint->sendPacket<Handshake>(handshake);

        LOG_TRACE(log, "Sent handshake");

        HandshakeResponse handshake_response;
        finishHandshake(handshake_response);
        /// Keep only the capabilities negotiated with the client: a client can set flags the server
        /// did not advertise (e.g. `CLIENT_SESSION_TRACK`), and they must not affect the packet layout.
        client_capabilities = handshake_response.capability_flags & server_capabilities;
        max_packet_size = handshake_response.max_packet_size ? handshake_response.max_packet_size : MAX_PACKET_LENGTH;

        LOG_TRACE(log,
            "Capabilities: {}, max_packet_size: {}, character_set: {}, user: {}, auth_response length: {}, database: {}, auth_plugin_name: {}",
            handshake_response.capability_flags,
            handshake_response.max_packet_size,
            static_cast<int>(handshake_response.character_set),
            handshake_response.username,
            handshake_response.auth_response.length(),
            handshake_response.database,
            handshake_response.auth_plugin_name);

        if (!(client_capabilities & CLIENT_PROTOCOL_41))
            throw Exception(ErrorCodes::MYSQL_CLIENT_INSUFFICIENT_CAPABILITIES, "Required capability: CLIENT_PROTOCOL_41.");

        /// Check the actual state of the transport, not the capability bit advertised by the client:
        /// a client can set `CLIENT_SSL` in a plaintext `HandshakeResponse` without ever sending an
        /// `SSLRequest`, and then the connection stays unencrypted.
        if (secure_required && !secure_connection)
            throw Exception(ErrorCodes::OPENSSL_ERROR, "SSL connection required.");

        /// See `ClientCharsets.h`.
        if (const std::string_view charset = getCharsetOfCollation(handshake_response.character_set);
            !isClientCharsetSupported(charset))
        {
            auto exception = charset.empty()
                ? Exception(
                      ErrorCodes::UNSUPPORTED_PARAMETER,
                      "The MySQL interface does not support the collation {} of the client. Use utf8mb4",
                      static_cast<int>(handshake_response.character_set))
                : unsupportedClientCharsetException(charset);
            packet_endpoint->sendPacket(ERRPacket(exception.code(), mysql_error_code, exception.message()));
            return;
        }

        /// An empty user name means the default session user: the `default_session_user`
        /// server setting, possibly overridden for this listener in the `protocols` section.
        /// If the resolved name is empty too (explicitly configured to prohibit connections
        /// without a user name), authentication fails on the empty user name below.
        if (handshake_response.username.empty())
            handshake_response.username = default_session_user
                ? *default_session_user
                : String(server.context()->getServerSettings()[ServerSetting::default_session_user]);

        if (handshake_response.username.empty())
        {
            auto exception = Exception(ErrorCodes::AUTHENTICATION_FAILED, "Got an empty user name from MySQL handshake");
            session->onAuthenticationFailure(handshake_response.username, socket().peerAddress(), exception);
            packet_endpoint->sendPacket(ERRPacket(exception.code(), mysql_error_code, exception.message()));
            return;
        }

        authenticate(handshake_response.username, handshake_response.auth_plugin_name, handshake_response.auth_response);
        handshake_response.auth_response = {};

        in->clearHandshakeTimeout();

        try
        {
            session->makeSessionContext();
            session->sessionContext()->setDefaultFormat("MySQLWire");
            if (!handshake_response.database.empty())
            {
                /// `database` is a real setting, so enforce its constraints on the handshake database
                /// too, consistently with `USE`, `SET database = ...` and the HTTP `?database=...`
                /// parameter.
                SettingsChanges database_change;
                database_change.setSetting("database", handshake_response.database);
                session->sessionContext()->checkSettingsConstraints(database_change, SettingSource::QUERY);
                session->sessionContext()->setCurrentDatabase(handshake_response.database);
            }
        }
        catch (const Exception & exc)
        {
            log->log(exc);
            packet_endpoint->sendPacket(ERRPacket(exc.code(), mysql_error_code, exc.message()));
            /// The session can be incomplete, so close the connection, as MySQL does after an error in the connection phase.
            return;
        }

        OKPacket ok_packet(0, client_capabilities, 0, 0, 0);
        packet_endpoint->sendPacket(ok_packet);

        while (tcp_server.isOpen())
        {
            packet_endpoint->resetSequenceId();
            MySQLPacketPayloadReadBuffer payload = packet_endpoint->getPayload();

            while (!in->poll(1000000))
                if (!tcp_server.isOpen())
                    return;
            char command = 0;
            payload.readStrict(command);

            // For commands which are executed without MemoryTracker.
            LimitReadBuffer limited_payload(payload, {.read_no_more = 1000, .expect_eof = true, .excetion_hint = "too long MySQL packet."});

            LOG_DEBUG(log, "Received command: {}. Connection id: {}.",
                static_cast<int>(static_cast<unsigned char>(command)), connection_id);

            if (!tcp_server.isOpen())
                return;

            try
            {
                switch (command)
                {
                    case COM_QUIT:
                        return;
                    case COM_INIT_DB:
                        comInitDB(limited_payload);
                        break;
                    case COM_QUERY:
                        comQuery(payload, false);
                        break;
                    case COM_FIELD_LIST:
                        comFieldList(limited_payload);
                        break;
                    case COM_PING:
                        comPing();
                        break;
                    case COM_STMT_PREPARE:
                        comStmtPrepare(payload);
                        break;
                    case COM_STMT_EXECUTE:
                        comStmtExecute(payload);
                        break;
                    case COM_STMT_CLOSE:
                        comStmtClose(payload);
                        break;
                    case COM_STMT_RESET:
                        comStmtReset(payload);
                        break;
                    default:
                        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Command {} is not implemented.",
                            static_cast<int>(static_cast<unsigned char>(command)));
                }
            }
            catch (const NetException & exc)
            {
                log->log(exc);
                throw;
            }
            catch (...)
            {
                tryLogCurrentException(log, "MySQLHandler: Cannot read packet: ");
                packet_endpoint->sendPacket(ERRPacket(getCurrentExceptionCode(), mysql_error_code, getCurrentExceptionMessage(false)));
                if (!payload.isFullyReceived())
                    return;
            }
        }
    }
    catch (const Poco::Exception & exc)
    {
        log->log(exc);
    }
}

/** Reads 3 bytes, finds out whether it is SSLRequest or HandshakeResponse packet, starts secure connection, if it is SSLRequest.
 *  Reading is performed from socket instead of ReadBuffer to prevent reading part of SSL handshake.
 *  If we read it from socket, it will be impossible to start SSL connection using Poco. Size of SSLRequest packet payload is 32 bytes, thus we can read at most 36 bytes.
 */
void MySQLHandler::finishHandshake(MySQLProtocol::ConnectionPhase::HandshakeResponse & packet)
{
    size_t packet_size = PACKET_HEADER_SIZE + SSL_REQUEST_PAYLOAD_SIZE;

    /// Buffer for SSLRequest or part of HandshakeResponse.
    std::vector<char> buf(packet_size);
    size_t pos = 0;

    /// Reads at least count and at most packet_size bytes.
    auto read_bytes = [this, &buf, &pos, &packet_size](size_t count) -> void {
        while (pos < count)
        {
            /// Per call: `receiveBytes` restarts the socket timeout.
            in->applyHandshakeDeadlineToSocket();

            int ret = 0;
            try
            {
                ret = socket().receiveBytes(buf.data() + pos, static_cast<uint32_t>(packet_size - pos));
            }
            catch (const Poco::TimeoutException &)
            {
                /// Report it the way the buffer does, not as Poco's bare "Timeout".
                throw NetException(
                    ErrorCodes::SOCKET_TIMEOUT,
                    "Timeout exceeded while reading from socket (peer: {}, local: {}, {} ms)",
                    socket().peerAddress().toString(),
                    socket().address().toString(),
                    socket().getReceiveTimeout().totalMilliseconds());
            }
            if (ret == 0)
            {
                throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Cannot read all data. Bytes read: {}. Bytes expected: 3", std::to_string(pos));
            }
            pos += ret;
        }
    };
    read_bytes(3); /// We can find out whether it is SSLRequest of HandshakeResponse by first 3 bytes.

    size_t payload_size = unalignedLoad<uint32_t>(buf.data()) & 0xFFFFFFu;
    LOG_TRACE(log, "payload size: {}", payload_size);

    if (payload_size == SSL_REQUEST_PAYLOAD_SIZE)
    {
        finishHandshakeSSL(packet_size, buf.data(), pos, read_bytes, packet);
    }
    else
    {
        if (payload_size > MAX_HANDSHAKE_RESPONSE_PAYLOAD_SIZE)
            throw Exception(ErrorCodes::UNKNOWN_PACKET_FROM_CLIENT,
                "Handshake response declares a payload of {} bytes, while it must be at most {} bytes",
                payload_size, MAX_HANDSHAKE_RESPONSE_PAYLOAD_SIZE);

        /// Reading rest of HandshakeResponse.
        packet_size = PACKET_HEADER_SIZE + payload_size;

        /// A well-formed client never sends more than the packet it declared in the
        /// header. Without this check `packet_size - pos` underflows when pos > packet_size,
        /// turning the copyData() below into an unbounded pre-auth read (read until EOF).
        if (pos > packet_size)
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Malformed MySQL handshake packet: received {} bytes, but packet declares {}", pos, packet_size);
        WriteBufferFromOwnString buf_for_handshake_response;
        buf_for_handshake_response.write(buf.data(), pos);
        copyData(*packet_endpoint->in, buf_for_handshake_response, packet_size - pos);
        ReadBufferFromString payload(buf_for_handshake_response.str());
        payload.ignore(PACKET_HEADER_SIZE);
        packet.readPayloadWithUnpacked(payload);
        packet_endpoint->sequence_id++;
    }
}

void MySQLHandler::authenticate(const String & user_name, const String & auth_plugin_name, const String & initial_auth_response)
{
    try
    {
        /// The reply to the client's first answer depends only on whether that answer logs the user in, never on the user,
        /// so it does not reveal whether the user exists or how it is identified. Native41 (needed by the JavaScript MySQL
        /// client) checks it only for a user it can verify (see `Authentication::mysqlNative41CannotVerify`); every other
        /// case, a failed check included, gets the `sha256_password` exchange, which transmits the actual password.
        /// A name that no storage has yet gets it too: an external user directory (`ldap`) can create the user on authentication.
        std::exception_ptr native41_failure;
        /// A client without `CLIENT_PLUGIN_AUTH` (the JavaScript MySQL client) names no plugin: it answers for the plugin of the Handshake.
        if (auth_plugin_name.empty() || auth_plugin_name == auth_plugin->getName())
        {
            const auto credentials = auth_plugin->readCredentials(user_name, initial_auth_response, packet_endpoint, secure_connection);
            const auto user = session->globalContext()->getAccessControl().tryRead<User>(user_name);
            if (user && !std::ranges::any_of(user->authentication_methods, DB::Authentication::mysqlNative41CannotVerify))
            {
                try
                {
                    session->authenticate(*credentials, socket().peerAddress());
                    LOG_DEBUG(log, "Authentication for user {} succeeded.", user_name);
                    return;
                }
                catch (const Exception &)
                {
                    /// Already logged and counted: it is rethrown after the exchange below, without authenticating again.
                    native41_failure = std::current_exception();
                }
            }
        }

        authPluginSSL();
        const auto credentials = auth_plugin->readCredentials(user_name, std::nullopt, packet_endpoint, secure_connection);
        if (native41_failure)
            std::rethrow_exception(native41_failure);
        session->authenticate(*credentials, socket().peerAddress());
    }
    catch (const Exception &)
    {
        LOG_ERROR(log, "Authentication for user {} failed.", user_name);
        /// Reply as `AccessControl::authenticate` does, whatever failed (e.g. no such user, or a missing one-time password),
        /// so the reply does not reveal whether the user exists.
        packet_endpoint->sendPacket(ERRPacket(ErrorCodes::AUTHENTICATION_FAILED, mysql_error_code, AccessControl::getAuthenticationFailedMessage(user_name)));
        throw;
    }
    LOG_DEBUG(log, "Authentication for user {} succeeded.", user_name);
}

void MySQLHandler::comInitDB(ReadBuffer & payload)
{
    String database;
    readStringUntilEOF(database, payload);
    LOG_DEBUG(log, "Setting current database to {}", database);
    /// Mirror the access check of the SQL `USE database` statement (InterpreterUseQuery).
    session->sessionContext()->checkAccess(AccessType::SHOW_DATABASES, database);
    /// ... and its settings-constraint check on the `database` setting.
    SettingsChanges database_change;
    database_change.setSetting("database", database);
    session->sessionContext()->checkSettingsConstraints(database_change, SettingSource::QUERY);
    session->sessionContext()->setCurrentDatabase(database);
    packet_endpoint->sendPacket(OKPacket(0, client_capabilities, 0, 0, 1));
}

void MySQLHandler::comFieldList(ReadBuffer & payload)
{
    ComFieldList packet;
    packet.readPayloadWithUnpacked(payload);
    const auto session_context = session->sessionContext();
    String database = session_context->getCurrentDatabase();
    /// Mirror the access check of the SQL `DESCRIBE`/`SHOW COLUMNS` statements (InterpreterDescribeQuery).
    /// Check before getTable() so this command does not become a table-existence oracle.
    session_context->checkAccess(AccessType::SHOW_COLUMNS, database, packet.table);
    StoragePtr table_ptr = DatabaseCatalog::instance().getTable({database, packet.table}, session_context);
    StorageAlias::checkTargetGrantedIfAlias(table_ptr, session_context, AccessType::SHOW_COLUMNS, StorageID{database, packet.table});
    auto metadata_snapshot = table_ptr->getInMemoryMetadataPtr(session_context, false);
    for (const NameAndTypePair & column : metadata_snapshot->getColumns().getAll())
    {
        /// Describe the column with `getColumnDefinition`, as result-set metadata does,
        /// so `COM_FIELD_LIST` and a plain `SELECT` of the column describe it identically.
        ResultColumnOrigin origin{.database = database, .table = packet.table, .org_table = packet.table, .column = column.name};
        ColumnDefinition column_definition = getColumnDefinition(column.name, column.type, &origin);
        column_definition.is_comm_field_list_response = true;
        packet_endpoint->sendPacket(column_definition);
    }
    packet_endpoint->sendPacket(OKPacket(0xfe, client_capabilities, 0, 0, 0));
}

void MySQLHandler::comPing()
{
    packet_endpoint->sendPacket(OKPacket(0x0, client_capabilities, 0, 0, 0));
}

void MySQLHandler::comQuery(ReadBuffer & payload, bool binary_protocol)
{
    String query = String(payload.position(), payload.buffer().end());

    // This is a workaround in order to support adding ClickHouse to MySQL using federated server.
    // As ClickHouse doesn't support these statements, we just send OK packet in response.
    const bool is_federated_setup = isFederatedServerSetupSetCommand(query);
    if (is_federated_setup || isCharsetSetupSetCommand(query))
    {
        const size_t max_query_size = session->sessionContext()->getSettingsRef()[Setting::max_query_size];
        LimitReadBuffer setup_payload(payload,
        {
            .read_no_more = max_query_size ? max_query_size : std::numeric_limits<size_t>::max(),
            .expect_eof = true,
            .excetion_hint = "MySQL setup query exceeds max_query_size"
        });
        readStringUntilEOF(query, setup_payload);

        validateSetupStatement(query);
        if (!validateSetupStatementClientCharsets(query, /*require_charset=*/ !is_federated_setup))
            throw Exception(ErrorCodes::UNSUPPORTED_PARAMETER, "Unsupported character set declaration or assignment in MySQL setup statement");

        packet_endpoint->sendPacket(OKPacket(0x00, client_capabilities, 0, 0, 0));
    }
    else
    {
        std::optional<String> replacement_query = getReplacementQuery(query);
        bool with_output = false;

        auto query_context = session->makeQueryContext();
        query_context->setCurrentQueryId(fmt::format("mysql:{}:{}", connection_id, toString(UUIDHelpers::generateV4())));

        const auto & settings = query_context->getSettingsRef();

        /// Update timeouts
        socket().setReceiveTimeout(settings[Setting::receive_timeout]);
        socket().setSendTimeout(settings[Setting::send_timeout]);

        QueryScope query_scope = QueryScope::create(query_context);

        std::atomic<size_t> affected_rows {0};
        auto prev = query_context->getProgressCallback();
        query_context->setProgressCallback([&, my_prev = prev](const Progress & progress)
        {
            if (my_prev)
                my_prev(progress);

            affected_rows += progress.written_rows;
        });

        FormatSettings format_settings;
        format_settings.mysql_wire.client_capabilities = client_capabilities;
        format_settings.mysql_wire.max_packet_size = max_packet_size;
        format_settings.mysql_wire.sequence_id = &sequence_id;
        format_settings.mysql_wire.binary_protocol = binary_protocol;

        /// Filled by `set_result_details`, which is called before the output format writes the column definitions.
        ResultColumnOrigins result_column_origins;
        format_settings.mysql_wire.result_column_origins = &result_column_origins;

        auto set_result_details = [&with_output, &result_column_origins](const QueryResultDetails & details)
        {
            if (details.format)
            {
                if (*details.format != "MySQLWire")
                    throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "MySQL protocol does not support custom output formats");

                with_output = true;
            }

            result_column_origins = details.result_column_origins;
        };

        QueryFlags query_flags{.collect_result_column_origins = true};

        if (replacement_query)
        {
            ReadBufferFromString replacement(*replacement_query);
            executeQuery(replacement, *out, query_context, set_result_details, query_flags, format_settings);
        }
        else
            executeQuery(payload, *out, query_context, set_result_details, query_flags, format_settings);


        if (!with_output)
            packet_endpoint->sendPacket(OKPacket(0x00, client_capabilities, affected_rows, 0, 0));
    }
}

std::optional<String> MySQLHandler::getReplacementQuery(const String & query) const
{
    for (const auto & [query_to_replace, replacement_fn] : queries_replacements)
        if (checkShouldReplaceQuery(query, query_to_replace))
            return replacement_fn(query);

    for (const auto & [mysql_setting, clickhouse_setting] : settings_replacements)
        if (auto replacement_query = setSettingReplacementQuery(query, mysql_setting, clickhouse_setting))
            return replacement_query;

    return {};
}

Block MySQLHandler::describePreparedStatement(const String & statement, ResultColumnOrigins & result_column_origins)
{
    /// Answered with an OK packet by `comQuery`.
    if (isFederatedServerSetupSetCommand(statement) || isCharsetSetupSetCommand(statement))
        return {};

    std::optional<String> replacement_query = getReplacementQuery(statement);
    const String & query = replacement_query ? *replacement_query : statement;

    auto query_context = session->makeQueryContext();
    query_context->setCurrentQueryId(fmt::format("mysql:{}:{}", connection_id, toString(UUIDHelpers::generateV4())));
    QueryScope query_scope = QueryScope::create(query_context);

    const auto & settings = query_context->getSettingsRef();

    /// Only queries in the ClickHouse dialect can be analyzed here; for others the result is described at execution.
    if (settings[Setting::dialect] != Dialect::clickhouse)
        return {};

    /// Only read-only queries returning a result set are described, as mutations must not be executed here.
    const char * begin = query.data();
    const char * end = begin + query.size();
    ParserQuery parser(end, settings[Setting::allow_settings_after_format_in_insert], settings[Setting::implicit_select]);
    ASTPtr ast = parseQuery(parser, begin, end, "", settings[Setting::max_query_size], settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);

    const bool returns_result_set = ast->as<ASTSelectWithUnionQuery>() || ast->as<ASTSelectQuery>() || ast->as<ASTSelectIntersectExceptQuery>()
        || ast->as<ASTShowTablesQuery>() || ast->as<ASTShowColumnsQuery>() || ast->as<ASTShowIndexesQuery>() || ast->as<ASTDescribeQuery>()
        || ast->as<ASTShowCreateTableQuery>() || ast->as<ASTShowCreateViewQuery>() || ast->as<ASTShowCreateDatabaseQuery>()
        || ast->as<ASTShowCreateDictionaryQuery>() || ast->as<ASTExistsTableQuery>() || ast->as<ASTExistsViewQuery>()
        || ast->as<ASTExistsDatabaseQuery>() || ast->as<ASTExistsDictionaryQuery>();
    if (!returns_result_set)
        return {};

    /// Build the query the same way its execution does (with the settings, the access checks, the limits and an entry
    /// in the process list), but don't run it: only the header of its result is needed here.
    QueryResultDetails result_details;
    BlockIO io = executeQuery(query, query_context, QueryFlags{.collect_result_column_origins = true}, QueryProcessingStage::Complete, &result_details).second;
    Block header = io.pipeline.getHeader();
    result_column_origins = std::move(result_details.result_column_origins);

    /// The pipeline is reset before `onFinish`, so nothing is written into the query result cache.
    io.resetPipeline(/*cancel=*/ true);
    io.onFinish();
    return header;
}

void MySQLHandler::comStmtPrepare(DB::ReadBuffer & payload)
{
    String statement;
    readStringUntilEOF(statement, payload);

    /// Like MySQL, describe the result columns in the response, so clients know the shape of the result before executing the statement.
    ResultColumnOrigins result_column_origins;
    Block header = describePreparedStatement(statement, result_column_origins);
    if (header.columns() > std::numeric_limits<uint16_t>::max())
        throw Exception(ErrorCodes::TOO_MANY_COLUMNS, "The prepared statement returns {} columns, while the MySQL protocol supports at most {}",
            header.columns(), std::numeric_limits<uint16_t>::max());

    auto statement_id_opt = emplacePreparedStatement(std::move(statement));
    if (!statement_id_opt.has_value())
    {
        packet_endpoint->sendPacket(ERRPacket());
        return;
    }

    packet_endpoint->sendPacket(PreparedStatementResponseOK(statement_id_opt.value(), static_cast<uint16_t>(header.columns()), 0, 0));

    for (size_t i = 0; i < header.columns(); ++i)
    {
        const auto & column = header.getByPosition(i);
        const ResultColumnOrigin * origin = result_column_origins.size() == header.columns() ? &result_column_origins[i] : nullptr;
        packet_endpoint->sendPacket(getColumnDefinition(column.name, column.type, origin));
    }

    if (header.columns() && !(client_capabilities & Capability::CLIENT_DEPRECATE_EOF))
        packet_endpoint->sendPacket(EOFPacket(0, 0));
}

void MySQLHandler::comStmtExecute(ReadBuffer & payload)
{
    uint32_t statement_id = 0;
    payload.readStrict(reinterpret_cast<char *>(&statement_id), 4);

    auto statement_opt = getPreparedStatement(statement_id);
    if (statement_opt.has_value())
        MySQLHandler::comQuery(statement_opt.value(), true);
    else
        packet_endpoint->sendPacket(ERRPacket());
};

void MySQLHandler::comStmtClose(ReadBuffer & payload)
{
    uint32_t statement_id = 0;
    payload.readStrict(reinterpret_cast<char *>(&statement_id), 4);

    // https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_com_stmt_close.html
    // No response packet is sent back to the client.
    erasePreparedStatement(statement_id);
};

void MySQLHandler::comStmtReset(ReadBuffer & payload)
{
    uint32_t statement_id = 0;
    payload.readStrict(reinterpret_cast<char *>(&statement_id), 4);

    // https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_com_stmt_reset.html
    // Resets the data sent with `COM_STMT_SEND_LONG_DATA` and closes the cursor of the statement.
    // Neither is supported, so there is nothing to reset, but the statement must exist.
    {
        std::lock_guard<std::mutex> lock(prepared_statements_mutex);
        if (!prepared_statements.contains(statement_id))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown prepared statement with id {}", statement_id);
    }

    packet_endpoint->sendPacket(OKPacket(0x00, client_capabilities, 0, 0, 0));
}

std::optional<UInt32> MySQLHandler::emplacePreparedStatement(String statement)
{
    static constexpr size_t MAX_PREPARED_STATEMENTS = 10'000;
    std::lock_guard<std::mutex> lock(prepared_statements_mutex);
    if (prepared_statements.size() > MAX_PREPARED_STATEMENTS) /// Shouldn't happen in reality as COM_STMT_CLOSE cleans up the elements
    {
        LOG_ERROR(log, "Too many prepared statements");
        current_prepared_statement_id = 0;
        prepared_statements.clear();
        return {};
    }

    uint32_t statement_id = current_prepared_statement_id;
    ++current_prepared_statement_id;

    // Key collisions should not happen here, as we remove the elements from the map with COM_STMT_CLOSE,
    // and we have quite a big range of available identifiers with 32-bit unsigned integer
    if (prepared_statements.contains(statement_id))
    {
        LOG_ERROR(
            log,
            "Failed to store a new statement `{}` with id {}; it is already taken by `{}`",
            statement,
            statement_id,
            prepared_statements.at(statement_id));
        return {};
    }

    prepared_statements.emplace(statement_id, statement);
    return std::make_optional(statement_id);
};

std::optional<ReadBufferFromString> MySQLHandler::getPreparedStatement(UInt32 statement_id)
{
    std::lock_guard<std::mutex> lock(prepared_statements_mutex);
    if (!prepared_statements.contains(statement_id))
    {
        LOG_ERROR(log, "Could not find prepared statement with id {}", statement_id);
        return {};
    }
    // Temporary workaround as we work only with queries that do not bind any parameters atm
    return std::make_optional<ReadBufferFromString>(prepared_statements.at(statement_id));
}

void MySQLHandler::erasePreparedStatement(UInt32 statement_id)
{
    std::lock_guard<std::mutex> lock(prepared_statements_mutex);
    prepared_statements.erase(statement_id);
}

void MySQLHandler::authPluginSSL()
{
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                    "ClickHouse was built without SSL support. Try specifying password using double SHA1 in users.xml.");
}

void MySQLHandler::finishHandshakeSSL(
    [[maybe_unused]] size_t packet_size, [[maybe_unused]] char * buf, [[maybe_unused]] size_t pos,
    [[maybe_unused]] std::function<void(size_t)> read_bytes, [[maybe_unused]] MySQLProtocol::ConnectionPhase::HandshakeResponse & packet)
{
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Client requested SSL, while it is disabled.");
}

#if USE_SSL
MySQLHandlerSSL::MySQLHandlerSSL(
    IServer & server_,
    TCPServer & tcp_server_,
    const Poco::Net::StreamSocket & socket_,
    bool ssl_enabled,
    bool secure_required_,
    uint32_t connection_id_,
    std::optional<String> default_session_user_,
    MySQLKeyPairHolder & private_key_,
    const ProfileEvents::Event & read_event_,
    const ProfileEvents::Event & write_event_)
    : MySQLHandler(server_, tcp_server_, socket_, ssl_enabled, secure_required_, connection_id_, std::move(default_session_user_), read_event_, write_event_)
    , private_key(private_key_)
{}

void MySQLHandlerSSL::authPluginSSL()
{
    auth_plugin = std::make_unique<MySQLProtocol::Authentication::Sha256Password>(private_key.get(), log);
}

void MySQLHandlerSSL::finishHandshakeSSL(
    size_t packet_size, char *buf, size_t pos, std::function<void(size_t)> read_bytes,
    MySQLProtocol::ConnectionPhase::HandshakeResponse & packet)
{
    read_bytes(packet_size); /// Reading rest SSLRequest.
    SSLRequest ssl_request;
    ReadBufferFromMemory payload(buf, pos);
    payload.ignore(PACKET_HEADER_SIZE);
    ssl_request.readPayloadWithUnpacked(payload);
    client_capabilities = ssl_request.capability_flags;
    max_packet_size = ssl_request.max_packet_size ? ssl_request.max_packet_size : MAX_PACKET_LENGTH;
    secure_connection = true;

    const std::shared_ptr<ReadBufferFromPocoSocket> previous_in = in;

    ss = std::make_shared<SecureStreamSocket>(SecureStreamSocket::attach(socket(), SSLManager::instance().defaultServerContext()));
    /// Not from the plaintext socket: the deadline clamped those, and they would be restored later.
    const Settings & handshake_settings = server.context()->getSettingsRef();
    ss->setReceiveTimeout(handshake_settings[Setting::receive_timeout]);
    ss->setSendTimeout(handshake_settings[Setting::send_timeout]);

    in = std::make_shared<ReadBufferFromPocoSocket>(*ss);
    out = std::make_shared<AutoCanceledWriteBuffer<WriteBufferFromPocoSocket>>(*ss);
    sequence_id = 2;
    packet_endpoint = std::make_shared<MySQLProtocol::PacketEndpoint>(*in, *out, sequence_id);

    in->adoptHandshakeDeadlineFrom(*previous_in);

    /// Reading HandshakeResponse from the secure socket, bounded the same way as on the plaintext
    /// path: read the packet header, reject an oversized declared payload before reading it, and
    /// then read exactly as many bytes as it declares. The bound has to be applied to the logical
    /// MySQL payload rather than to the underlying stream: `MySQLPacketPayloadReadBuffer` reports
    /// end of file as soon as the stream under it ends, so a stream cut off at the limit would make
    /// a truncated packet look like a complete one.
    char header[PACKET_HEADER_SIZE];
    in->readStrict(header, PACKET_HEADER_SIZE);

    size_t payload_size = unalignedLoad<uint32_t>(header) & 0xFFFFFFu;
    if (payload_size > MAX_HANDSHAKE_RESPONSE_PAYLOAD_SIZE)
        throw Exception(ErrorCodes::UNKNOWN_PACKET_FROM_CLIENT,
            "Handshake response declares a payload of {} bytes, while it must be at most {} bytes",
            payload_size, MAX_HANDSHAKE_RESPONSE_PAYLOAD_SIZE);

    size_t packet_sequence_id = static_cast<uint8_t>(header[3]);
    if (packet_sequence_id != sequence_id)
        throw Exception(ErrorCodes::UNKNOWN_PACKET_FROM_CLIENT,
            "Received packet with wrong sequence-id: {}. Expected: {}.",
            packet_sequence_id, static_cast<unsigned int>(sequence_id));

    WriteBufferFromOwnString buf_for_handshake_response;
    copyData(*in, buf_for_handshake_response, payload_size);
    ReadBufferFromString handshake_response_payload(buf_for_handshake_response.str());
    packet.readPayloadWithUnpacked(handshake_response_payload);
    packet_endpoint->sequence_id++;
}

#endif
}
