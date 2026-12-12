#include <Client/Autocomplete.h>

#include <Client/AI/AIAgentQueryMarkers.h>
#include <Client/ClientBaseHelpers.h>
#include <Client/Connection.h>
#include <Client/LocalConnection.h>
#include <Columns/ColumnString.h>
#include <Common/Exception.h>
#include <Common/QueryScope.h>
#include <Common/StringUtils.h>
#include <Common/setThreadName.h>
#include <Common/typeid_cast.h>
#include <Core/Defines.h>
#include <Core/Protocol.h>
#include <Core/Settings.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromFileDescriptor.h>
#include <Interpreters/Context.h>
#include <Parsers/Lexer.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int OK;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_PACKET_FROM_SERVER;
    extern const int DEADLOCK_AVOIDED;
    extern const int USER_SESSION_LIMIT_EXCEEDED;
    extern const int UNKNOWN_TABLE;
}

namespace
{

/// How many of the newest queries of the history the model is seeded from.
constexpr size_t QUERY_HISTORY_LIMIT = 700;

/// How far back the history is read. The query log can hold years of queries of many users, and
/// the query of the history is run at every start of an interactive session, so it must not read
/// the whole of it to find the few hundred newest queries of one user. The condition on the date
/// is pushed down into the read of the query log by `system.user_query_log`.
constexpr size_t QUERY_HISTORY_DAYS = 30;

/// How many predictions to give for a token whose beginning is typed. They only reorder the words
/// that complete what is typed, so the less probable ones are useful as well.
constexpr size_t TYPED_TOKEN_PREDICTIONS = 10;

/// When nothing of the next token is typed (the cursor is right after a word break), the predictions
/// are shown without being asked for, so there are only a few of them, and each has to be probable
/// enough to be worth a row on the screen. On a corpus of example queries, a rule of at most three
/// words with at least this probability showed something at four out of five of such positions,
/// with the next token among the shown words at about a half of them. A fourth word would be the
/// next token at three of a hundred positions where it is shown, and a fifth one at two.
constexpr size_t NEXT_TOKEN_PREDICTIONS = 3;
constexpr double NEXT_TOKEN_MIN_PROBABILITY = 0.02;

/// A word that the model is confident in is shown alone: a single hint is drawn in the line and is
/// taken with one key. On the same corpus, the most probable word had this probability at about
/// three positions out of ten, and it was the next token at about nine out of ten of them.
constexpr double NEXT_TOKEN_CONFIDENT_PROBABILITY = 0.8;

/// The history is read from `system.user_query_log`: it shows only the current user's records of
/// the query log (matching them by the initiating user, which is also correct for queries that
/// arrived through an initiator), and reading it requires no grants, so any user can seed the
/// model from their own history. Servers without `system.user_query_log` (older versions, or
/// `query_log.enable_user_query_log = 0`) make this query fail with `UNKNOWN_TABLE`; `load`
/// handles that quietly.
///
/// The queries that the client sends by itself are in that history too, as normal queries of the
/// user, and the model must not learn them: they are not what the user types, and those that are
/// sent at every start of an interactive session are the most repeated queries of such a user by
/// far, so training on them badly skews the model (e.g. towards `DISTINCT` right after `SELECT`).
///  - This query. It would be re-read (and used to train the model) by the next session. It
///    excludes itself with the `query NOT LIKE '%...%'` filter below: the pattern literal of the
///    filter contains the marker string, so the text of the query matches the pattern. We
///    deliberately do not use `SETTINGS log_queries = 0` for this: readonly users cannot modify any
///    setting, and that would make the whole query fail (`READONLY`).
///  - The query of the suggestions (see `Suggest`) and the query of the server warnings (see
///    `Client::loadWarningMessages`). They carry no marker, so they are excluded by their
///    distinctive beginnings.
///  - The queries of the AI agent, which are marked in two ways (see `AIAgentQueryMarkers.h`).
///
/// Only the queries in ClickHouse SQL are selected (the `dialect` setting is unchanged or
/// `clickhouse`): the model tokenizes the queries with the ClickHouse SQL `Lexer`, which does not
/// recognize the literals of other dialects (e.g. it takes a double-quoted string of `kusto` for a
/// quoted identifier), so the model would replay their values as predictions. Without logged
/// settings, the dialect is unknown, so the client also drops the queries that do not parse as
/// ClickHouse SQL (see `isClickHouseSQL`).
///
/// The newest queries are selected, but returned oldest-first: the model weights its statistics
/// by an internal timestamp that grows with every added query, so the newest query must be added
/// last to end up with the largest recency weight.
String getHistoryQuery()
{
    return fmt::format(
        "SELECT query FROM (SELECT query, query_start_time_microseconds FROM system.user_query_log "
        "WHERE event_date >= today() - {} AND type = 'QueryFinish' AND is_initial_query "
        "AND query NOT LIKE '%-- clickhouse-client autocomplete history seed%' "
        "AND query NOT LIKE 'SELECT DISTINCT arrayJoin(extractAll(%' "
        "AND query NOT LIKE 'SELECT * FROM viewIfPermitted(SELECT message FROM system.warnings%' "
        "AND Settings['dialect'] IN ('', 'clickhouse') "
        "AND log_comment != '{}' AND NOT startsWith(query_id, '{}') "
        "ORDER BY event_time_microseconds DESC LIMIT {}) AS recent_queries "
        "ORDER BY query_start_time_microseconds ASC",
        QUERY_HISTORY_DAYS,
        AI_AGENT_LOG_COMMENT,
        AI_AGENT_QUERY_ID_PREFIX,
        QUERY_HISTORY_LIMIT);
}

/// Whether a query of the history is in ClickHouse SQL. The filter on the logged `dialect` in the
/// query of the history is not enough: the settings of a query are not logged with
/// `log_query_settings = 0`, and then a query of e.g. `kusto` looks like one in ClickHouse SQL.
/// A query that finished successfully in ClickHouse SQL parses as ClickHouse SQL again, while the
/// queries of other dialects (e.g. `print "literal"` of `kusto`) generally do not.
bool isClickHouseSQL(const String & query)
{
    const char * begin = query.data();
    const char * end = query.data() + query.size();
    ParserQuery parser(end, /*allow_settings_after_format_in_insert_=*/ true);
    String error_message;
    return tryParseQuery(
               parser,
               begin,
               end,
               error_message,
               /*hilite=*/ false,
               "query of the history",
               /*allow_multi_statements=*/ false,
               /*max_query_size=*/ 0,
               DBMS_DEFAULT_MAX_PARSER_DEPTH,
               DBMS_DEFAULT_MAX_PARSER_BACKTRACKS,
               /*skip_insignificant=*/ true)
        != nullptr;
}

/// The history is unavailable for a reason that needs no message: the model stays empty and still
/// learns from this session. A server without `system.user_query_log` (an older version, or
/// `query_log.enable_user_query_log = 0`) fails with `UNKNOWN_TABLE`, and a server that allows
/// only one session per user rejects the second session with `USER_SESSION_LIMIT_EXCEEDED`
/// (`ClientBase` then retries the seeding through the main session). Reading
/// `system.user_query_log` itself requires no grants, so unlike a direct read of
/// `system.query_log` there is no expected `ACCESS_DENIED` to hide.
bool isQuietSeedingFailure(int code)
{
    return code == ErrorCodes::USER_SESSION_LIMIT_EXCEEDED || code == ErrorCodes::UNKNOWN_TABLE;
}

}

std::vector<std::string> Autocomplete::predictNextTokens(const String & prefix, std::string_view typed_word)
{
    if (!loading_finished)
        return {};

    /// A quoted identifier that is not closed yet is a part of the token that is being typed, not
    /// of the context to predict from: the lexer cannot take it for a token at all.
    /// The context is the query that is being typed: in a line with several queries, the one after
    /// the last semicolon, because the model learns the queries one by one.
    const char * context_begin = prefix.data();
    const char * context_end = prefix.data() + prefix.size();
    std::string_view open_quoted_identifier;
    bool context_is_empty = true;
    {
        Lexer lexer(prefix.data(), prefix.data() + prefix.size());
        while (true)
        {
            const Token token = lexer.nextToken();
            if (token.isEnd())
                break;

            if (token.type == TokenType::ErrorBackQuoteIsNotClosed || token.type == TokenType::ErrorDoubleQuoteIsNotClosed)
            {
                context_end = token.begin;
                open_quoted_identifier = std::string_view(token.begin, prefix.data() + prefix.size() - token.begin);
                break;
            }

            /// E.g. inside a string literal or a comment: there is nothing to predict.
            if (token.isError())
                return {};

            if (token.type == TokenType::Semicolon)
            {
                context_begin = token.end;
                context_is_empty = true;
            }
            else if (token.isSignificant())
                context_is_empty = false;
        }
    }

    String required_prefix;
    required_prefix.reserve(open_quoted_identifier.size() + typed_word.size());
    required_prefix += open_quoted_identifier;
    required_prefix += typed_word;

    /// No prediction is shown on an empty line: it would be there at every prompt.
    const bool unasked = required_prefix.empty();
    if (unasked && context_is_empty)
        return {};

    std::vector<AutocompleteModel::Prediction> predictions;
    {
        Lexer lexer(context_begin, context_end);
        std::lock_guard lock(mutex);
        if (!model)
            return {};
        predictions = model->predictNextWords(lexer, required_prefix, TYPED_TOKEN_PREDICTIONS);
    }

    if (unasked)
    {
        if (!predictions.empty() && predictions.front().probability >= NEXT_TOKEN_CONFIDENT_PROBABILITY)
            predictions.resize(1);

        /// The model keeps the words as they were typed, so it can give `FROM` and `from` both.
        /// The hints for a word that is being typed are compared case-insensitively as well.
        std::vector<AutocompleteModel::Prediction> shown;
        for (auto & prediction : predictions)
        {
            if (shown.size() == NEXT_TOKEN_PREDICTIONS || prediction.probability < NEXT_TOKEN_MIN_PROBABILITY)
                break;
            if (std::none_of(shown.begin(), shown.end(), [&](const auto & other) { return equalsCaseInsensitive(other.word, prediction.word); }))
                shown.push_back(std::move(prediction));
        }
        predictions = std::move(shown);
    }

    std::vector<std::string> result;
    result.reserve(predictions.size());
    for (auto & prediction : predictions)
    {
        /// The part of a quoted identifier that is in the text already is not repeated.
        if (prediction.word.size() > open_quoted_identifier.size())
            result.push_back(prediction.word.substr(open_quoted_identifier.size()));
    }
    return result;
}

void Autocomplete::addQuery(const String & query)
{
    std::lock_guard lock(mutex);
    if (!seeding_is_final)
        session_queries.push_back(query);
    if (loading_finished)
        addQueryToModel(query);
}

void Autocomplete::addQueryToModel(const String & query)
{
    if (!model)
        model.emplace();
    Lexer lexer(query.data(), query.data() + query.size());
    model->addQuery(lexer);
}

void Autocomplete::seed(const std::vector<String> & history, bool final)
{
    std::lock_guard lock(mutex);

    model.emplace();
    for (const auto & query : history)
        addQueryToModel(query);
    for (const auto & query : session_queries)
        addQueryToModel(query);

    if (final)
    {
        seeding_is_final = true;
        session_queries = {};
    }

    loading_finished = true;
}

void Autocomplete::fetch(
    IServerConnection & connection,
    const ConnectionTimeouts & timeouts,
    const ClientInfo & client_info,
    const Settings & settings,
    std::vector<String> & history)
{
    /// Like the query of the suggestions (see `Suggest::fetch`), this query of the client itself
    /// honors the network compression settings of the session and is parsed as ClickHouse SQL
    /// whatever the `dialect` of the session or of the user is, and nothing else of the session
    /// leaks into it.
    const Settings helper_query_settings = networkCompressionSettings(settings);
    connection.sendQuery(
        timeouts,
        getHistoryQuery(),
        {} /* query_parameters */,
        "" /* query_id */,
        QueryProcessingStage::Complete,
        &helper_query_settings,
        &client_info,
        false,
        {} /* external_roles */,
        {});

    while (true)
    {
        Packet packet = connection.receivePacket();
        switch (packet.type)
        {
            case Protocol::Server::Data:
            {
                const Block & block = packet.block;
                if (block.empty())
                    continue;

                if (block.columns() != 1)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of columns received for query to read the query history");

                const ColumnString & column = typeid_cast<const ColumnString &>(*block.getByPosition(0).column);
                const size_t rows = block.rows();
                history.reserve(history.size() + rows);
                for (size_t i = 0; i < rows; ++i)
                {
                    String query{column.getDataAt(i)};
                    if (isClickHouseSQL(query))
                        history.push_back(std::move(query));
                }
                continue;
            }

            case Protocol::Server::TimezoneUpdate:
            case Protocol::Server::Progress:
            case Protocol::Server::ProfileInfo:
            case Protocol::Server::Totals:
            case Protocol::Server::Extremes:
            case Protocol::Server::Log:
            case Protocol::Server::ProfileEvents:
                continue;

            case Protocol::Server::Exception:
                /// A server exception is the terminal packet of a protocol-consistent exchange
                /// (see `Suggest::fetch`): unlike a transport failure, it leaves the connection in sync.
                last_exchange_ended_in_sync = true;
                packet.exception->rethrow();
                return;

            case Protocol::Server::EndOfStream:
                last_exchange_ended_in_sync = true;
                last_error = ErrorCodes::OK;
                return;

            default:
                throw Exception(
                    ErrorCodes::UNKNOWN_PACKET_FROM_SERVER, "Unknown packet {} from server {}", packet.type, connection.getDescription());
        }
    }
}

template <typename ConnectionType>
void Autocomplete::load(ContextPtr context, const ConnectionParameters & connection_parameters)
{
    loading_thread = LoadingThread(
        [my_context = Context::createCopy(context), connection_parameters, this]
        {
            /// Creates new QueryScope/ThreadStatus to avoid sharing global context, which settings can be modified by the client in another thread.
            ThreadStatus thread_status;
            QueryScope query_scope;
            /// LocalConnection creates QueryScope for each query
            if constexpr (!std::is_same_v<ConnectionType, LocalConnection>)
                query_scope = QueryScope::create(my_context);

            setThreadName(ThreadName::AUTOCOMPLETE);

            /// The history counts only if the whole of it is read: a part of it would be the
            /// oldest queries, and a retry would add them twice.
            std::vector<String> history;
            for (size_t retry = 0; retry < 10; ++retry)
            {
                history.clear();
                try
                {
                    auto connection = ConnectionType::createConnection(connection_parameters, my_context);
                    fetch(*connection, connection_parameters.timeouts, my_context->getClientInfo(), my_context->getSettingsRef(), history);
                }
                catch (const Exception & e)
                {
                    history.clear();
                    last_error = e.code();
                    if (e.code() == ErrorCodes::DEADLOCK_AVOIDED)
                        continue;
                    if (!isQuietSeedingFailure(e.code()))
                    {
                        /// We should not use std::cerr here, because this method works concurrently with the main thread.
                        /// WriteBufferFromFileDescriptor will write directly to the file descriptor, avoiding data race on std::cerr.
                        WriteBufferFromFileDescriptor out(STDERR_FILENO, 4096);
                        out << "Cannot load data for command line autocomplete: " << getCurrentExceptionMessage(false, true) << "\n";
                        out.finalize();
                    }
                }
                catch (...)
                {
                    history.clear();
                    last_error = getCurrentExceptionCode();
                    WriteBufferFromFileDescriptor out(STDERR_FILENO, 4096);
                    out << "Cannot load data for command line autocomplete: " << getCurrentExceptionMessage(false, true) << "\n";
                    out.finalize();
                }

                break;
            }

            /// When a separate session is not allowed, the client reads the history once more,
            /// through the main session.
            seed(history, /*final=*/ last_error != ErrorCodes::USER_SESSION_LIMIT_EXCEEDED);
        });
}

void Autocomplete::load(
    IServerConnection & connection,
    const ConnectionTimeouts & timeouts,
    const ClientInfo & client_info,
    const Settings & settings,
    std::ostream & error_stream)
{
    /// The background thread, if there was one, has ended: its error is what brought the client here.
    if (loading_thread.joinable())
        loading_thread.join();

    std::vector<String> history;
    try
    {
        last_exchange_ended_in_sync = false;
        fetch(connection, timeouts, client_info, settings, history);
    }
    catch (...)
    {
        history.clear();
        last_error = getCurrentExceptionCode();
        if (!isQuietSeedingFailure(last_error))
            error_stream << "Cannot load data for command line autocomplete: " << getCurrentExceptionMessage(false, true) << std::endl;
    }

    seed(history, /*final=*/ true);
}

template void Autocomplete::load<Connection>(ContextPtr context, const ConnectionParameters & connection_parameters);
template void Autocomplete::load<LocalConnection>(ContextPtr context, const ConnectionParameters & connection_parameters);

}
