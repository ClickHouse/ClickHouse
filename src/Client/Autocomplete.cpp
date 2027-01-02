#include <Client/Autocomplete.h>

#include <Client/AI/AIAgentQueryMarkers.h>
#include <Client/ClientBaseHelpers.h>
#include <Client/Connection.h>
#include <Client/LocalConnection.h>
#include <Columns/ColumnString.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/QueryScope.h>
#include <Common/Stopwatch.h>
#include <Common/StringUtils.h>
#include <Common/setThreadName.h>
#include <Common/typeid_cast.h>
#include <Core/Defines.h>
#include <Core/Protocol.h>
#include <Core/Settings.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromFileDescriptor.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTExplainQuery.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/Lexer.h>
#include <Parsers/ParseMemo.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/TokenIterator.h>
#include <Parsers/parseQuery.h>
#include <base/scope_guard.h>


namespace DB
{

namespace FailPoints
{
    extern const char autocomplete_pause_before_parsing_history_query[];
}

namespace Setting
{
    extern const SettingsBool allow_settings_after_format_in_insert;
    extern const SettingsBool implicit_select;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
}

namespace ErrorCodes
{
    extern const int OK;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_PACKET_FROM_SERVER;
    extern const int DEADLOCK_AVOIDED;
    extern const int USER_SESSION_LIMIT_EXCEEDED;
    extern const int UNKNOWN_TABLE;
    extern const int ACCESS_DENIED;
}

namespace
{

/// How many of the newest queries of the history the model is seeded from.
constexpr size_t QUERY_HISTORY_LIMIT = 700;

/// How many of the newest queries of the user are looked at to find them. Not every query of the
/// user is learned (see `getHistoryQuery`): e.g. every interactive session adds three queries of
/// the client itself to the history.
constexpr size_t QUERY_HISTORY_CANDIDATES = 4 * QUERY_HISTORY_LIMIT;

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
/// enough to be worth a row on the screen. The next token can be anything: a word, a punctuation
/// mark, a literal. On a corpus of example queries, a rule of at most three tokens with at least
/// this probability showed something at nearly every such position, with the next token among the
/// shown ones at about six of ten of them. A fourth row would add one and a half of a hundred, and
/// a fifth one two more.
constexpr size_t NEXT_TOKEN_PREDICTIONS = 3;
constexpr double NEXT_TOKEN_MIN_PROBABILITY = 0.02;

/// The model gives more candidates than there are predictions to give, most probable first: the
/// parser does not read some of them (see `ContinuationsOfText`), and the next ones are given
/// in their place. The parser is asked about a candidate only until there are enough predictions,
/// so this is also the most runs of the parser that a keystroke costs.
constexpr size_t PREDICTION_CANDIDATES = 2 * TYPED_TOKEN_PREDICTIONS;

/// The parser checks the candidates at every keystroke, so nothing is predicted in a text that
/// is longer than this. The same limit as for the highlighting (see `highlight`), which is not done
/// for such a text either.
constexpr size_t MAX_TEXT_SIZE_TO_PREDICT_IN = 10000;

/// How often the loader of the history looks whether it has to stop, while it waits for the server.
constexpr size_t STOP_CHECK_INTERVAL_MICROSECONDS = 100000;

/// How long the loader waits for the server to end the cancelled query of the history.
/// A server looks for the cancellation about ten times a second.
constexpr UInt64 CANCEL_WAIT_MILLISECONDS = 1000;

/// How long the first prompt of the embedded client may wait for the history.
constexpr UInt64 HISTORY_READ_TIME_LIMIT_MILLISECONDS = 3000;

/// The model is on by default, so a failure to read the history is reported to users who have
/// never asked for the model: the message tells how to turn it off.
constexpr std::string_view SEEDING_FAILURE_MESSAGE = "Cannot load data for command line autocomplete (turn it off with --autocomplete_model 0): ";

/// A token that the model is confident in is shown alone: a single hint is drawn in the line and is
/// taken with one key. On the same corpus, the most probable token had this probability at about
/// four positions out of ten, and it was the next token at about nine out of ten of them.
constexpr double NEXT_TOKEN_CONFIDENT_PROBABILITY = 0.8;

/// The history is read from `system.user_query_log`: it shows only the current user's records of
/// the query log (matching them by the initiating user, which is also correct for queries that
/// arrived through an initiator), and reading it requires no grants, so any user can seed the
/// model from their own history. A server that is older than this table is not asked at all (see
/// `Autocomplete::MIN_SERVER_REVISION`). On a newer server the table can still be absent or closed
/// to the session, and this query fails with `UNKNOWN_TABLE` or `ACCESS_DENIED`; `load` handles
/// that quietly (see `isQuietSeedingFailure`).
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
/// recognize the tokens of other dialects (e.g. it takes a double-quoted string of `kusto` for a
/// quoted identifier), so the model would predict what is not ClickHouse SQL. Without logged
/// settings, the dialect is unknown, so the client also drops the queries that do not parse as
/// ClickHouse SQL (see `textOfHistoryQueryToLearn`).
///
/// The model predicts the literals with their values, so a query with a secret (a password, a key
/// of a storage) is not learned. The server writes `[HIDDEN]` in place of a secret into the query
/// log, and such queries are not selected: a hint with `'[HIDDEN]'` is of no use, and the queries
/// of the session with a secret are not learned either (see `ClientBase::processParsedSingleQuery`).
///
/// The newest queries are selected, but returned oldest-first: the model weights its statistics
/// by an internal timestamp that grows with every added query, so the newest query must be added
/// last to end up with the largest recency weight.
///
/// The query is run at every start of an interactive session of every user, so its cost must not
/// grow with the history of the user. A user can have millions of queries in these days (e.g. an
/// application works under the same name), and what is checked above is in the large columns of
/// the query log: the text of a query and its settings. So the query first finds the time since
/// which the user has run the newest `QUERY_HISTORY_CANDIDATES` queries, from a few narrow columns,
/// and reads the large columns only of the queries since that time: `system.user_query_log` pushes
/// the condition on `event_time` down into the read of the query log, where it selects a range of
/// the primary key. `event_time` has a resolution of a second, so the candidates can be more than
/// `QUERY_HISTORY_CANDIDATES`: every query of the second they begin in is one of them.
String getHistoryQuery()
{
    return fmt::format(
        "SELECT query FROM (SELECT query, query_start_time_microseconds FROM system.user_query_log "
        "WHERE event_date >= today() - {0} AND type = 'QueryFinish' AND is_initial_query "
        "AND event_time >= (SELECT min(event_time) FROM (SELECT event_time FROM system.user_query_log "
        "WHERE event_date >= today() - {0} AND type = 'QueryFinish' AND is_initial_query "
        "ORDER BY event_time DESC LIMIT {1})) "
        "AND query NOT LIKE '%-- clickhouse-client autocomplete history seed%' "
        "AND query NOT LIKE 'SELECT DISTINCT arrayJoin(extractAll(%' "
        "AND query NOT LIKE 'SELECT * FROM viewIfPermitted(SELECT message FROM system.warnings%' "
        "AND Settings['dialect'] IN ('', 'clickhouse') "
        "AND query NOT LIKE '%[HIDDEN]%' "
        "AND log_comment != '{2}' AND NOT startsWith(query_id, '{3}') "
        "ORDER BY event_time_microseconds DESC LIMIT {4}) AS recent_queries "
        "ORDER BY query_start_time_microseconds ASC",
        QUERY_HISTORY_DAYS,
        QUERY_HISTORY_CANDIDATES,
        AI_AGENT_LOG_COMMENT,
        AI_AGENT_QUERY_ID_PREFIX,
        QUERY_HISTORY_LIMIT);
}

/// What the model learns of a query of the history: nothing, if the query is not in ClickHouse SQL.
/// The filter on the logged `dialect` in the query of the history is not enough: the settings of
/// a query are not logged with `log_query_settings = 0`, and then a query of e.g. `kusto` looks
/// like one in ClickHouse SQL. A query that finished successfully in ClickHouse SQL parses as
/// ClickHouse SQL again, while the queries of other dialects (e.g. `print "literal"` of `kusto`)
/// generally do not.
///
/// The query log has a plain `INSERT` without its data, but an `INSERT` under `EXPLAIN` with it,
/// so the data is cut off here, like it is for the queries of the session.
std::optional<String> textOfHistoryQueryToLearn(const String & query)
{
    FailPointInjection::pauseFailPoint(FailPoints::autocomplete_pause_before_parsing_history_query);

    const char * begin = query.data();
    const char * end = query.data() + query.size();
    ParserQuery parser(end, /*allow_settings_after_format_in_insert_=*/ true);
    String error_message;
    ASTPtr parsed_query;
    try
    {
        parsed_query = tryParseQuery(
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
            /*skip_insignificant=*/ true);
    }
    catch (const Exception &)
    {
        /// E.g. the query is nested deeper than the default `max_parser_depth`, which its session has raised.
        return {};
    }
    if (!parsed_query)
        return {};
    return String(Autocomplete::withoutInsertData(query, *parsed_query));
}

/// The `INSERT` whose data is written in the text right after the query, also when it is under
/// `EXPLAIN`: the same queries as in `ClientBase::analyzeMultiQueryText`, which finds where the
/// data ends.
const ASTInsertQuery * getInsertWithInlineData(const IAST & parsed_query)
{
    const auto * insert = parsed_query.as<ASTInsertQuery>();
    if (const auto * explain = parsed_query.as<ASTExplainQuery>(); !insert && explain && explain->getExplainedQuery())
        insert = explain->getExplainedQuery()->as<ASTInsertQuery>();
    return insert && insert->data ? insert : nullptr;
}

/// What the parser has found at the end of a query of a text.
struct EndOfQuery
{
    /// Another query follows, from here. Otherwise it is the last query of the text.
    const char * next_query = nullptr;
    /// For the last query: whether the parser has got to the end of the text.
    bool parser_reached_end = false;
    /// For the last query: the text ends inside the data of an `INSERT`, which the parser does not read.
    bool inside_insert_data = false;
};

/// Reads a query of a text the way the client does (see `ClientBase::analyzeMultiQueryText`): the queries are
/// separated by semicolons, and the data of an `INSERT` goes on to where the client finds its end, also over the
/// semicolons inside it. The tokens are of the text from the end of the previous query on, and `end` is the end of
/// the text.
///
/// The text is parsed in ClickHouse SQL, which is all that the model learns, with the settings that the queries
/// of the session are parsed with (see `ClientBase::parseQuery`).
EndOfQuery readQuery(Tokens & tokens, const char * end, const Settings & settings)
{
    IParser::Pos token(
        tokens,
        static_cast<uint32_t>(settings[Setting::max_parser_depth]),
        static_cast<uint32_t>(settings[Setting::max_parser_backtracks]));

    /// The semicolons between the queries. With nothing after them, the text is queries.
    while (token->type == TokenType::Semicolon)
        ++token;
    if (token->isEnd())
        return {.next_query = nullptr, .parser_reached_end = true, .inside_insert_data = false};

    ParserQuery parser(end, settings[Setting::allow_settings_after_format_in_insert], settings[Setting::implicit_select]);
    Expected expected;
    ASTPtr query;
    if (parser.parse(token, query, expected))
    {
        if (const ASTInsertQuery * insert = getInsertWithInlineData(*query))
        {
            const char * end_of_data = findEndOfInlineInsertData(*insert, end);
            if (end_of_data == end)
                return {.next_query = nullptr, .parser_reached_end = false, .inside_insert_data = true};
            return {.next_query = end_of_data, .parser_reached_end = false, .inside_insert_data = false};
        }

        if (token->type == TokenType::Semicolon)
            return {.next_query = token->begin, .parser_reached_end = false, .inside_insert_data = false};
    }

    /// The last query of the text: it is complete, or the parser has stopped inside it.
    return {.next_query = nullptr, .parser_reached_end = tokens.max().isEnd(), .inside_insert_data = false};
}

#if defined(DEBUG_OR_SANITIZER_BUILD)
/// What `ContinuationsOfText::isQueryOrItsBeginning` tells, found without the memo: every query of the text is
/// parsed from its beginning. Nothing if the parser refuses the text with an exception.
std::optional<bool> isQueryOrItsBeginningWithoutMemo(const String & text, const Settings & settings)
{
    const char * pos = text.data();
    const char * end = text.data() + text.size();

    try
    {
        while (true)
        {
            Tokens tokens(pos, end);
            const EndOfQuery end_of_query = readQuery(tokens, end, settings);
            if (!end_of_query.next_query)
                return end_of_query.parser_reached_end;
            pos = end_of_query.next_query;
        }
    }
    catch (const Exception &)
    {
        return {};
    }
}
#endif

/// A text with different continuations: the text that is typed, with every token that the model predicts after it.
/// It tells whether the parser gets to the end of the text with a continuation: the client reads it as queries,
/// one after another, and the last of them is a query, or the beginning of one, which the parser fails on only at
/// the end of the text, for the lack of what comes next.
///
/// Otherwise the parser stops at a token of the text, and it does so whatever follows that token,
/// because it has not looked at anything after it: no continuation of the text is a query. And
/// the other way round, the parser looks at the end of every text that can be continued to
/// a query, because up to there it reads that query the same way. So the check never rejects
/// a token that can continue the query. What it compares is the position that a syntax error is
/// reported at: the rightmost token that the parser has looked at (see `tryParseQuery`).
///
/// The check is one-sided. Where a parser looks ahead of a token to choose how to read what is
/// before it (the comma that may be the last one of a `SELECT` list, the `COMMENT` that may belong
/// to a view), the tokens that it has looked at count as well, although nothing has read them, so
/// a few tokens that cannot continue the query pass. `Expected::max_parsed_pos` does not count
/// such looks, but it cannot be asked instead: the parsers of expressions and of data types do
/// not record what they expect at the end of the text, so it would reject the beginnings of many
/// valid queries, inside every expression.
///
/// The parser does not read the data of an `INSERT`: it is not SQL, and the model does not learn it
/// (see `Autocomplete::withoutInsertData`). A text that ends inside the data is rejected, so nothing
/// is predicted there.
///
/// The text is parsed once as it is, and its last query is parsed again with every continuation. The results of
/// the parsers are remembered the first time and used again (see `ParseMemo`), so only the parsers that have looked
/// at the end of the text are run for a continuation: in a long query, most of it is not read again.
///
/// The queries before the last one are read again with every continuation, without the memo: the text is usually
/// one query, and a continuation can change where a query before the last one ends (`$tag$` in it is the beginning
/// of a heredoc if the continuation has `$tag$`).
class ContinuationsOfText
{
public:
    /// No continuation is longer than `max_continuation_size`.
    ContinuationsOfText(std::string_view text_, size_t max_continuation_size, const Settings & settings_)
        : settings(settings_)
        , text_size(text_.size())
    {
        /// The tokens point to the text, so it stays where it is when a continuation is added to it.
        text.reserve(text_size + max_continuation_size);
        text = text_;

        last_query = text.data();
        const char * end = text.data() + text.size();
        try
        {
            while (true)
            {
                tokens_of_last_query.emplace(last_query, end);
                const EndOfQuery end_of_query = readQuery(tokens_of_last_query->get(), end, settings);
                if (!end_of_query.next_query)
                {
                    end_of_last_query = end_of_query;
                    break;
                }
                last_query = end_of_query.next_query;
            }
        }
        catch (const Exception &) // NOLINT(bugprone-empty-catch)
        {
            /// The parser refuses the text with an exception: e.g. it is nested too deep. It is known how far it
            /// has looked by then, so a continuation is checked the same way as after a parser that has stopped.
        }
    }

    [[nodiscard]] bool isQueryOrItsBeginning(std::string_view continuation)
    {
        chassert(text_size + continuation.size() <= text.capacity());
        text.resize(text_size);
        text += continuation;

        const bool res = isQueryOrItsBeginningImpl();

#if defined(DEBUG_OR_SANITIZER_BUILD)
        /// The memo does not change what the parser tells.
        if (const auto without_memo = isQueryOrItsBeginningWithoutMemo(text, settings))
            chassert(res == *without_memo);
#endif
        return res;
    }

private:
    [[nodiscard]] bool isQueryOrItsBeginningImpl()
    {
        const char * pos = text.data();
        const char * end = text.data() + text.size();
        try
        {
            while (true)
            {
                EndOfQuery end_of_query;
                if (pos == last_query)
                {
                    /// If the parser has looked only at the tokens that the continuation does not change, it does
                    /// the same again: it has stopped inside the text, or has thrown an exception. The data of
                    /// an `INSERT` is another matter: it is looked at after the parser, to find its end
                    /// (a semicolon can end the rows of `VALUES`).
                    if (!tokens_of_last_query->replaceEnd(end) && !end_of_last_query.inside_insert_data)
                        return end_of_last_query.parser_reached_end;

                    end_of_query = readQuery(tokens_of_last_query->get(), end, settings);
                }
                else
                {
                    /// A query before the last one of the text, or after it: the continuation has ended the last
                    /// query and has begun another one.
                    Tokens tokens(pos, end);
                    end_of_query = readQuery(tokens, end, settings);
                }

                if (!end_of_query.next_query)
                    return end_of_query.parser_reached_end;
                pos = end_of_query.next_query;
            }
        }
        catch (const Exception &)
        {
            /// The parser refuses the text with an exception: e.g. it is nested too deep.
            return false;
        }
    }

    const Settings & settings;
    String text;
    const size_t text_size;

    /// Where the last query of the text begins, or the query that the parser refuses with an exception,
    /// its tokens, and what the parser has found at its end, if it has not thrown.
    const char * last_query = nullptr;
    std::optional<TokensWithMemo> tokens_of_last_query;
    EndOfQuery end_of_last_query;
};

/// The history is unavailable for a reason that needs no message: the model stays empty and still
/// learns from this session. The model is on by default, so a message here would be printed at
/// every start of the client, to a user who has not asked for anything and cannot do anything
/// about it.
///  - `UNKNOWN_TABLE`: the server has no `system.user_query_log`
///    (`query_log.enable_user_query_log = 0`, or no query log at all, as in `clickhouse-local`).
///  - `ACCESS_DENIED`: the session may not read it. The table needs no grants, but a session
///    whose authentication method has a `GRANTS` clause does not get that implicit right, and on a
///    server where the feature is disabled the name can belong to an ordinary table.
///  - `USER_SESSION_LIMIT_EXCEEDED`: the server allows only one session per user and rejects the
///    second one (`ClientBase` then retries the seeding through the main session).
bool isQuietSeedingFailure(int code)
{
    return code == ErrorCodes::USER_SESSION_LIMIT_EXCEEDED
        || code == ErrorCodes::UNKNOWN_TABLE
        || code == ErrorCodes::ACCESS_DENIED;
}

}

std::vector<std::string> Autocomplete::predictNextTokens(const String & prefix, std::string_view typed_word)
{
    if (!loading_finished)
        return {};

    if (prefix.size() > MAX_TEXT_SIZE_TO_PREDICT_IN)
        return {};

    /// A quoted identifier or a string literal that is not closed yet is a part of the token that is
    /// being typed, not of the context to predict from: the lexer cannot take it for a token at all.
    /// The context is the query that is being typed: in a line with several queries, the one after
    /// the last semicolon, because the model learns the queries one by one.
    const char * context_begin = prefix.data();
    const char * context_end = prefix.data() + prefix.size();
    std::string_view open_quoted_token;
    bool context_is_empty = true;
    {
        Lexer lexer(prefix.data(), prefix.data() + prefix.size());
        while (true)
        {
            const Token token = lexer.nextToken();
            if (token.isEnd())
                break;

            if (token.type == TokenType::ErrorBackQuoteIsNotClosed || token.type == TokenType::ErrorDoubleQuoteIsNotClosed
                || token.type == TokenType::ErrorSingleQuoteIsNotClosed)
            {
                context_end = token.begin;
                open_quoted_token = std::string_view(token.begin, prefix.data() + prefix.size() - token.begin);
                break;
            }

            /// E.g. inside a comment: there is nothing to predict.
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
    required_prefix.reserve(open_quoted_token.size() + typed_word.size());
    required_prefix += open_quoted_token;
    required_prefix += typed_word;

    /// No prediction is shown on an empty line: it would be there at every prompt.
    const bool unasked = required_prefix.empty();
    if (unasked && context_is_empty)
        return {};

    std::vector<AutocompleteModel::Prediction> candidates;
    {
        Lexer lexer(context_begin, context_end);
        std::lock_guard lock(mutex);
        if (!model)
            return {};
        candidates = model->predictNextWords(lexer, required_prefix, PREDICTION_CANDIDATES);
    }

    if (unasked)
    {
        /// The context is compared without regard to the case, so for a user who types the keywords
        /// both ways `FROM` and `from` follow the same contexts, each with a part of the probability
        /// of the word. They are one prediction, in the form that is the more probable of the two.
        /// The hints for a word that is being typed are compared without regard to the case as well.
        /// It is so only for the bare words: a literal or a quoted identifier is what it is.
        std::vector<AutocompleteModel::Prediction> merged;
        merged.reserve(candidates.size());
        for (auto & candidate : candidates)
        {
            auto same_word = std::find_if(merged.begin(), merged.end(), [&](const auto & other)
            {
                return isWordCharASCII(candidate.word.front()) && equalsCaseInsensitive(other.word, candidate.word);
            });
            if (same_word == merged.end())
                merged.push_back(std::move(candidate));
            else
                same_word->probability += candidate.probability;
        }
        std::stable_sort(merged.begin(), merged.end(), [](const auto & lhs, const auto & rhs) { return lhs.probability > rhs.probability; });
        candidates = std::move(merged);
    }

    /// A prediction can be shown right after a punctuation mark, with no whitespace typed after it:
    /// `SELECT *` or `count(`. It continues the text the way the user has typed this before: after
    /// a space in the first case (`SELECT * FROM`), and with none in the second one (`count(*)`).
    const bool right_after_token = unasked && context_end != context_begin && !isWhitespaceASCII(context_end[-1]);

    /// The model predicts what has followed the last few tokens of the context before, and where it
    /// has not seen all of them, what has followed fewer of them, in another place of a query. So
    /// some of its candidates do not belong where the cursor is: `FROM` after `ORDER BY a, b`, from
    /// `SELECT a, b FROM`. A candidate is given only if the parser reads it: the text is typed up
    /// to it, with it in place of what is typed of it, and the parser has to get to the end. It is
    /// the whole text and not only its last query: the client decides where the queries begin, e.g.
    /// a semicolon inside the data of an `INSERT` does not begin one.
    size_t max_candidate_size = 0;
    for (const auto & candidate : candidates)
        max_candidate_size = std::max(max_candidate_size, candidate.word.size());
    ContinuationsOfText continuations(std::string_view(prefix.data(), context_end), max_candidate_size + 1, get_settings());

    String continuation;
    auto is_read_by_parser = [&](const AutocompleteModel::Prediction & candidate)
    {
        continuation.clear();
        if (right_after_token && candidate.after_space)
            continuation += ' ';
        continuation += candidate.word;
        return continuations.isQueryOrItsBeginning(continuation);
    };

    std::vector<std::string> result;
    for (const auto & candidate : candidates)
    {
        if (unasked)
        {
            if (result.size() == NEXT_TOKEN_PREDICTIONS || candidate.probability < NEXT_TOKEN_MIN_PROBABILITY)
                break;
        }
        else if (result.size() == TYPED_TOKEN_PREDICTIONS)
            break;

        /// The part of a quoted identifier or of a string literal that is in the text already is not repeated.
        if (candidate.word.size() <= open_quoted_token.size())
            continue;

        if (!is_read_by_parser(candidate))
            continue;

        /// A token that the model is confident in is shown alone.
        const bool confident = unasked && result.empty() && candidate.probability >= NEXT_TOKEN_CONFIDENT_PROBABILITY;

        if (right_after_token && candidate.after_space)
            result.push_back(" " + candidate.word);
        else
            result.push_back(candidate.word.substr(open_quoted_token.size()));

        if (confident)
            break;
    }
    return result;
}

std::string_view Autocomplete::withoutInsertData(std::string_view query, const IAST & parsed_query)
{
    const auto * insert = getInsertWithInlineData(parsed_query);
    if (insert && insert->data >= query.data() && insert->data <= query.data() + query.size())
        return query.substr(0, insert->data - query.data());
    return query;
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
    /// The model of the history is built without the lock: it takes a while, and a query of the
    /// session that finishes in the meantime does not wait for it (see `addQuery`).
    AutocompleteModel history_model;
    for (const auto & query : history)
    {
        /// The client is leaving: it does not wait for a model that nobody is going to ask.
        if (stop_requested)
            return;
        const auto text = textOfHistoryQueryToLearn(query);
        if (!text)
            continue;
        Lexer lexer(text->data(), text->data() + text->size());
        history_model.addQuery(lexer);
    }

    std::lock_guard lock(mutex);

    model.emplace(std::move(history_model));
    for (const auto & query : session_queries)
        addQueryToModel(query);

    if (final)
    {
        seeding_is_final = true;
        session_queries = {};
    }

    loading_finished = true;
}

bool Autocomplete::fetch(
    IServerConnection & connection,
    const ConnectionTimeouts & timeouts,
    const ClientInfo & client_info,
    const Settings & settings,
    const std::function<bool()> & must_stop,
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

    /// The server can take a while to answer if its query log is large. If `must_stop` is true in the
    /// meantime, the query is cancelled, and the rest of the exchange is read and dropped. The
    /// connection is not just closed in the middle of the query: the server reports that as an error
    /// in its log, while a query cancelled by its client is not an error for it. A query that does not
    /// end in `CANCEL_WAIT_MILLISECONDS` is abandoned.
    std::optional<Stopwatch> cancelled;

    const UInt64 receive_timeout_microseconds = static_cast<UInt64>(timeouts.receive_timeout.totalMicroseconds());

    while (true)
    {
        /// The packet is waited for in short intervals, to check `must_stop`. A server
        /// that is silent for longer than the receive timeout is left to `receivePacket`, which
        /// reports it.
        Stopwatch silence;
        do
        {
            if (must_stop())
            {
                if (!cancelled)
                {
                    connection.sendCancel();
                    cancelled.emplace();
                }
                else if (cancelled->elapsedMilliseconds() > CANCEL_WAIT_MILLISECONDS)
                    return false;
            }
        } while (!connection.poll(STOP_CHECK_INTERVAL_MICROSECONDS) && silence.elapsedMicroseconds() < receive_timeout_microseconds);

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
                    history.emplace_back(column.getDataAt(i));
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
                if (cancelled)
                    return false;
                packet.exception->rethrow();
                return true;

            case Protocol::Server::EndOfStream:
                last_exchange_ended_in_sync = true;
                if (cancelled)
                    return false;
                last_error = ErrorCodes::OK;
                return true;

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
                    if (stop_requested)
                        return;
                    auto connection = ConnectionType::createConnection(connection_parameters, my_context);
                    if (!fetch(*connection, connection_parameters.timeouts, my_context->getClientInfo(), my_context->getSettingsRef(), [this] { return stop_requested.load(); }, history))
                        return;
                }
                catch (const Exception & e)
                {
                    history.clear();
                    last_error = e.code();
                    if (e.code() == ErrorCodes::DEADLOCK_AVOIDED)
                        continue;
                    if (!isQuietSeedingFailure(e.code()))
                    {
                        /// This method works concurrently with the main thread, so it does not share a buffer with it:
                        /// `WriteBufferFromFileDescriptor` writes directly to the file descriptor.
                        WriteBufferFromFileDescriptor out(STDERR_FILENO, 4096);
                        out << SEEDING_FAILURE_MESSAGE << getCurrentExceptionMessage(false, true) << "\n";
                        out.finalize();
                    }
                }
                catch (...)
                {
                    history.clear();
                    last_error = getCurrentExceptionCode();
                    WriteBufferFromFileDescriptor out(STDERR_FILENO, 4096);
                    out << SEEDING_FAILURE_MESSAGE << getCurrentExceptionMessage(false, true) << "\n";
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
    WriteBuffer & error_stream,
    bool has_time_limit)
{
    /// The background thread, if there was one, has ended: its error is what brought the client here.
    if (loading_thread.joinable())
        loading_thread.join();

    std::vector<String> history;
    try
    {
        last_exchange_ended_in_sync = false;

        /// Captures nothing by reference: the context of the query keeps a copy, which can outlive the model.
        const auto must_stop = [has_time_limit, watch = Stopwatch()]
        {
            return has_time_limit && watch.elapsedMilliseconds() >= HISTORY_READ_TIME_LIMIT_MILLISECONDS;
        };

        /// The scalar subquery of the query of the history runs inside `sendQuery` of a `LocalConnection`.
        connection.setCancelCallback(must_stop);
        SCOPE_EXIT({ connection.setCancelCallback({}); });

        if (!fetch(connection, timeouts, client_info, settings, must_stop, history))
        {
            history.clear();
            /// Otherwise the history is read again at every prompt.
            last_error = ErrorCodes::OK;
        }
    }
    catch (...)
    {
        history.clear();
        last_error = getCurrentExceptionCode();
        if (!isQuietSeedingFailure(last_error))
            error_stream << SEEDING_FAILURE_MESSAGE << getCurrentExceptionMessage(false, true) << "\n" << flush;
    }

    loading_thread = LoadingThread(
        [my_history = std::move(history), this]
        {
            try
            {
                ThreadStatus thread_status;
                setThreadName(ThreadName::AUTOCOMPLETE);
                seed(my_history, /*final=*/ true);
            }
            catch (...)
            {
                tryLogCurrentException("Autocomplete");
            }
        });
}

void Autocomplete::startWithoutHistory()
{
    seed({}, /*final=*/ true);
}

template void Autocomplete::load<Connection>(ContextPtr context, const ConnectionParameters & connection_parameters);
template void Autocomplete::load<LocalConnection>(ContextPtr context, const ConnectionParameters & connection_parameters);

}
