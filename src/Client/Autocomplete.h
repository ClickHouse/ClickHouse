#pragma once

#include <atomic>
#include <functional>
#include <mutex>
#include <optional>
#include <thread>
#include <vector>

#include <Client/AutocompleteModel.h>
#include <Client/ConnectionParameters.h>
#include <Client/IServerConnection.h>
#include <Common/ThreadWithStackSize.h>
#include <Core/ProtocolDefines.h>
#include <IO/ConnectionTimeouts.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <base/defines.h>
#include <base/types.h>

#include <boost/noncopyable.hpp>


namespace DB
{

struct Settings;

/// Predictive autocomplete for the interactive client: seeds a Markov model from the user's recent
/// query history (loaded in the background) and updates it with every query that finishes in this
/// session, then predicts the next tokens for the line being typed. It is a separate source, on by
/// default, layered on top of the static `Suggest` dictionary that drives Tab completion and inline hints.
///
/// The model knows only which tokens have followed each other, not the grammar, so in a place of
/// a query that it has not seen it predicts what has followed the last few tokens somewhere else:
/// `FROM` after `ORDER BY a, b`, because `SELECT a, b FROM` is in the history. Every prediction is
/// therefore checked by the parser, and it is given only if the query with it is still a query or
/// the beginning of one (see `predictNextTokens`).
class Autocomplete : boost::noncopyable
{
public:
    /// `get_settings_` gives the settings of the session at the time of a prediction. The parser
    /// that checks the predictions is the one that parses the queries of the session, and its
    /// settings (e.g. `implicit_select`) can change from one query to another.
    explicit Autocomplete(std::function<const Settings &()> get_settings_) : get_settings(std::move(get_settings_)) {}

    ~Autocomplete()
    {
        /// The client is leaving, and it does not wait for a history that it will not use.
        stop_requested = true;
        if (loading_thread.joinable())
            loading_thread.join();
    }

    /// The history is read from `system.user_query_log`, which the servers have since version 26.8.
    /// They speak this revision of the protocol or a newer one, while the servers of version 26.7
    /// and older speak an older one. The client does not ask such a server for the history, because
    /// the query can only fail there (see `startWithoutHistory`).
    static constexpr UInt64 MIN_SERVER_REVISION = DBMS_MIN_REVISION_WITH_HTTP_HANDLER_IN_CLIENT_INFO;

    /// Seed the model from the query history in a background thread, through a connection of its own.
    template <typename ConnectionType>
    void load(ContextPtr context, const ConnectionParameters & connection_parameters);

    /// Start with an empty model, without reading the history: for a server that does not have it
    /// (see `MIN_SERVER_REVISION`). The model learns the queries of this session, as it does when
    /// the history is unavailable for another reason.
    void startWithoutHistory();

    /// Seed the model from the query history through an already established connection. The history is
    /// read synchronously, because the connection is not used by two queries at once, but only for
    /// a few seconds: if this is not enough, the model starts without it. The model is built in
    /// a background thread. Errors are reported to `error_stream` (inside the embedded client, the standard
    /// error stream belongs to the server process, not to the user's terminal).
    void load(
        IServerConnection & connection,
        const ConnectionTimeouts & timeouts,
        const ClientInfo & client_info,
        const Settings & settings,
        WriteBuffer & error_stream);

    int getLastError() const { return last_error.load(); }

    /// Whether the last exchange of `load(IServerConnection &, ...)`, which shares the connection
    /// with the regular queries of the session, ended with the protocol in sync: with `EndOfStream`
    /// or with a server exception. The same as `Suggest::lastExchangeEndedInSync`.
    bool lastExchangeEndedInSync() const { return last_exchange_ended_in_sync.load(); }

    /// Predict the token that follows `prefix` (the text up to the cursor, without the word that
    /// is being typed), most likely first. Returns an empty list until the model is loaded or when
    /// there is nothing to predict. The text is all that is typed of the input: with the lines
    /// that were entered before the one with the cursor, if it is typed in several lines.
    ///
    /// `typed_word` is what is typed of that token already, if anything: only the tokens that begin
    /// with it are predicted (the comparison ignores the case if it has no upper case letters, like
    /// the completion does). If nothing is typed, the predictions are shown without being asked for,
    /// so there are only a few, each of them probable enough, and a single one if the model is
    /// confident in it; nothing is predicted for an empty query. Such a prediction begins with
    /// a space if `prefix` ends with a punctuation mark and this token was typed after whitespace
    /// there: ` FROM` after `SELECT *`, but `*` after `count(`.
    ///
    /// When `prefix` ends inside a quoted identifier or a string literal that is not closed yet
    /// (`` SELECT `my `` or `WHERE name = 'my`), the predictions are the quoted identifiers or the
    /// string literals that begin this way, without the part that is in `prefix` already, so that
    /// they continue the text like the predictions for a bare word do.
    ///
    /// A token is predicted only if the parser reads it: the query that is being typed, with this
    /// token in place of what is typed of it, is parsed as a query, or the parser fails only at the
    /// end of the text, for the lack of what comes next. A token that the parser stops at, or before,
    /// is a syntax error whatever is typed after it, so it is not predicted. In particular, nothing
    /// is predicted after a syntax error, and inside the data of an `INSERT`, which the parser
    /// does not read. A token that can continue the query is never rejected this way, while a few
    /// that cannot do pass: the ones that a parser has looked at ahead without reading them.
    std::vector<std::string> predictNextTokens(const String & prefix, std::string_view typed_word = {});

    /// Let the model learn a query that has finished in this session.
    void addQuery(const String & query);

    /// The part of the text of a query that the model learns: without the data of an `INSERT` that
    /// follows the query text, also when the `INSERT` is under `EXPLAIN`. The data is not SQL: in
    /// a format like `CSV` the lexer would take the values themselves for tokens to predict.
    /// `parsed_query` is what `query` was parsed to.
    static std::string_view withoutInsertData(std::string_view query, const IAST & parsed_query);

private:
    /// Reads the history through `connection` into `history`, oldest query first. Returns false if
    /// `must_stop` has returned true: the query is cancelled then, and `history` is not complete.
    [[nodiscard]] bool fetch(
        IServerConnection & connection,
        const ConnectionTimeouts & timeouts,
        const ClientInfo & client_info,
        const Settings & settings,
        const std::function<bool()> & must_stop,
        std::vector<String> & history);

    /// Builds the model from `history` followed by the queries of this session. The model weights
    /// its statistics by recency, and the history is older than anything this session has run, so
    /// the queries of the session always come after it, whenever the history arrives.
    /// `final` tells that the history will not be read again.
    void seed(const std::vector<String> & history, bool final);

    void addQueryToModel(const String & query) TSA_REQUIRES(mutex);

    std::function<const Settings &()> get_settings;

    /// The background loader and the foreground (`addQuery`, `predictNextTokens`) both use the
    /// model, whose maps are not thread-safe.
    std::mutex mutex;

    std::optional<AutocompleteModel> model TSA_GUARDED_BY(mutex);

    /// The queries that this session has run, kept until the history is read for good: they are
    /// added to the model after the history (see `seed`).
    std::vector<String> session_queries TSA_GUARDED_BY(mutex);
    bool seeding_is_final TSA_GUARDED_BY(mutex) = false;

    /// Whether the model is built. Predictions are served only afterwards.
    std::atomic<bool> loading_finished{false};

    /// Builds the model, and reads the history for it unless this goes through the connection of the session.
    /// `clickhouse-local` runs the query of the history in this thread, which needs more than macOS' 512 KiB `std::thread` stack.
#if defined(OS_DARWIN)
    using LoadingThread = ThreadWithStackSize;
#else
    using LoadingThread = std::thread;
#endif
    LoadingThread loading_thread;

    /// Set when the client is leaving. The model is on by default, so every interactive session
    /// reads the history, and on a server with a large query log this takes a while: the background
    /// loader checks this flag while it waits for the server and cancels the query, and while it
    /// builds the model, so that the exit of the client is not delayed by a history that nobody
    /// needs anymore.
    std::atomic<bool> stop_requested{false};

    std::atomic<int> last_error{-1};

    std::atomic<bool> last_exchange_ended_in_sync{false};
};

}
