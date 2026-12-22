#pragma once

#include "config.h"

#include <Client/MessageWriteBuffer.h>
#include <Client/ProgressTable.h>
#include <Client/Suggest.h>
#include <IO/CompressionMethod.h>
#include <IO/Operators.h>
#include <IO/WriteBuffer.h>
#include <Common/DNSResolver.h>
#include <Common/InterruptListener.h>
#include <Common/ProgressIndication.h>
#include <Common/QueryFuzzer.h>
#include <Common/ShellCommand.h>
#include <Common/Stopwatch.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/ExternalTable.h>
#include <Core/Field.h>
#include <Interpreters/Context.h>

#if USE_CLIENT_AI
#include <Client/AI/AIAgent.h>
#include <Client/AI/AIConfiguration.h>
#include <Client/AI/AIQueryValidation.h>
#include <Client/AI/QueryContextBuffer.h>
#endif

#include <boost/program_options.hpp>

#include <atomic>
#include <filesystem>
#include <functional>
#include <algorithm>
#include <array>
#include <optional>
#include <set>
#include <string_view>
#include <string>

#include <Poco/Util/LayeredConfiguration.h>

namespace po = boost::program_options;


namespace DB
{

static constexpr std::string_view DEFAULT_CLIENT_NAME = "client";

constexpr std::array<std::string_view, 20> exit_strings
{
    "exit", "quit", "logout", "учше", "йгше", "дщпщге",
    "exit;", "quit;", "logout;", "учшеж", "йгшеж", "дщпщгеж",
    "q", "й", "\\q", "\\Q", "\\й", "\\Й", ":q", "Жй"
};

inline bool isExitString(std::string_view text)
{
    return std::ranges::find(exit_strings, text) != exit_strings.end();
}

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

enum MultiQueryProcessingStage
{
    QUERIES_END,
    PARSING_EXCEPTION,
    CONTINUE_PARSING,
    EXECUTE_QUERY,
    PARSING_FAILED,
};

// On illumos, <curses.h> defines ERR as a macro (error return value).
// Undef it to allow use of ERR as an enum value below.
#ifdef ERR
#  undef ERR
#endif

enum ProgressOption
{
    DEFAULT,
    OFF,
    TTY,
    ERR,
};
ProgressOption toProgressOption(std::string progress);
/// Lets `boost::program_options` parse the value of an option of this type without a `std::istream`.
void validate(boost::any & value, const std::vector<std::string> & values, ProgressOption * target_type, int);

class Autocomplete;
class InternalTextLogs;
class TestHint;
class TerminalKeystrokeInterceptor;
class WriteBufferFromFileDescriptor;
struct Settings;
struct MergeTreeSettings;

/**
 * The base class which encapsulates the core functionality of a client.
 * Can be used in a standalone application (clickhouse-client or clickhouse-local),
 * or be embedded into server.
 * Always keep in mind that there can be several instances of this class within
 * a process. Thus, it cannot keep its state in global shared variables or even use them.
 * The best example - the standard streams: the client reads and writes the descriptors it is given.
 */
class ClientBase
{
protected:
    /// The messages of the client, as opposed to the results of queries, are written to these two buffers:
    /// `output_stream` writes to the standard output and `error_stream` to the standard error stream
    /// (to the descriptors that stand for them in the embedded client).
    ///
    /// The rule of flushing: a message is flushed by the statement that completes it.
    /// Every statement that writes to one of these buffers ends with `<< flush`, with two exceptions.
    /// A statement that leaves a line unfinished does not flush: the one that writes the end of the line does,
    /// whatever is done in between, as it was with `std::cout` on a terminal, where it was line-buffered.
    /// And the statements that write the lines of one message one after another, such as the help,
    /// with nothing else done between them, flush once: the last of them does.
    /// So the output is what `std::cout` gave on a terminal and `std::cerr` gave everywhere.
    ///
    /// So a complete message is never left in these buffers: not when something is written to the same descriptor
    /// or to the same terminal through another buffer (`std_out` for the results, `tty_buf` for the progress,
    /// `out_logs_buf` for the server logs), not when the client waits for input, and not when the process exits
    /// in a way that does not destroy the client (`exit`, `_exit`, a signal). The output appears in the order
    /// in which it was written, whether the descriptors are a terminal, a pipe or a file.
    /// The buffers of the results are flushed by the code that writes the results.
    ///
    /// The buffers are not synchronized: only the thread that runs the client writes to them.
    /// A thread that has something to say makes its own `MessageWriteBuffer` for the descriptor.
    ///
    /// They are the first members, so that they are destroyed last: destructors of other members write to them.
    /// Mutable: writing a message does not change the state of the client, and `const` methods report errors too.
    mutable MessageWriteBuffer output_stream;
    mutable MessageWriteBuffer error_stream;

public:
    using Arguments = std::vector<String>;

    explicit ClientBase
    (
        int in_fd_ = STDIN_FILENO,
        int out_fd_ = STDOUT_FILENO,
        int err_fd_ = STDERR_FILENO
    );
    virtual ~ClientBase();

    bool tryStopQuery() { return query_interrupt_handler.tryStop(); }
    /// Latch a received interrupt before disarming the handler: `setupSignalHandler` (e.g. after
    /// the pager finishes in `resetOutput`) stops the handler before the query's own scope guard
    /// gets the chance to record the signal, and the post-query epilogue relies on it.
    void stopQuery()
    {
        if (query_interrupt_handler.receivedSignalCount() > 0)
            query_received_interrupt = true;
        query_interrupt_handler.stop();
    }

    ASTPtr parseQuery(const char *& pos, const char * end, const Settings & settings, bool allow_multi_statements, const char * raw_query_begin = nullptr);
    /// Returns true if query succeeded
    bool processTextAsSingleQuery(const String & full_query);
    /// The session settings: command-line options and the `SET` queries that succeeded
    const Settings & getClientSettings() const { return client_context->getSettingsRef(); }

    virtual bool tryToReconnect(const uint32_t, const uint32_t)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Reconnection is not implemented");
    }

    /// The callback is called with `true` when the interactive client starts waiting for the user
    /// to type a query, and with `false` when it stops waiting to process the query.
    void setWaitingForQueryInputCallback(std::function<void(bool)> callback) { on_waiting_for_query_input = std::move(callback); }
protected:
    void runInteractive();
    void runNonInteractive();

    char * argv0 = nullptr;
    String app_name; /// Application name for help messages (e.g., "clickhouse client" or "clickhouse-client")
    void runLibFuzzer();

    /// This is the analogue of Poco::Application::config()
    virtual Poco::Util::LayeredConfiguration & getClientConfiguration() = 0;

    virtual bool processWithASTFuzzer(std::string_view)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Query processing with fuzzing is not implemented");
    }

    virtual bool buzzHouse()
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "ClickHouse was compiled without BuzzHouse enabled");
    }

    virtual void connect() = 0;

    /// Make sure the connection is synchronized with the server after a failed query, reconnecting
    /// if it is not. Unlike the check before every query, this one costs a round trip - it is the
    /// only way to observe a connection that the server has already closed but whose close has not
    /// been delivered yet.
    void resynchronizeConnectionAfterError();

    /// Start a query exchange: arm `connection_needs_resynchronization` for its duration and run
    /// `send_query` (a `sendQuery` call on the shared connection). If the call fails before the
    /// first byte of the query packet has been written, the flag is disarmed again: the protocol
    /// never left sync, and the session must not pay for the failure with a round trip.
    void armResynchronizationAndSendQuery(std::function<void()> send_query, const NameSet & settings_always_sent = {});

    virtual void processError(std::string_view query) const = 0;

    /// Print an error report of the last query (the text of processError) to `error_stream`. After a
    /// Ctrl+C `stderr` may be the very terminal that stopped draining, and the interrupt handler is
    /// already stopped here, so a plain blocking write could hang the client right after the
    /// cancellation was handled - see the definition.
    void printErrorReport(std::string_view message) const;
    virtual String getName() const = 0;

    void processOrdinaryQuery(String query, ASTPtr parsed_query);
    void processInsertQuery(String query, ASTPtr parsed_query);

    /// The receiving side re-parses the outbound text with the settings sent along with the query, so the
    /// transport `dialect` has to match the form of `outbound_query` actually being sent. Pin it to the
    /// dialect the client parsed the query with, and in `clickhouse_json` to the form of the text — the
    /// JSON body itself vs. SQL produced by a client-side AST rewrite — together with the experimental
    /// gate. The change is temporary (the caller restores the saved settings after the query).
    void pinOutboundDialect(const String & outbound_query);

    /// Settings to pass to `Connection::sendQuery`: a copy of the client settings with `compatibility`-derived
    /// values kept but marked unchanged. They still select the client-side network codec, but they are not
    /// serialized to the server, which re-derives them from `compatibility` itself and honors its own constraints
    /// (a profile may pin a setting read-only that `compatibility` would otherwise override). Returns nullopt when
    /// nothing was derived from `compatibility`, so the caller can send the client settings without copying them.
    std::optional<Settings> settingsWithoutCompatibilityDerived() const;
    void processParsedSingleQuery(
        std::string_view query_,
        ASTPtr parsed_query,
        bool & is_async_insert_with_inlined_data,
        // to handle INSERT w/o async_insert
        size_t insert_query_without_data_length = 0);

    static void adjustQueryEnd(const char *& this_query_end, const char * all_queries_end, uint32_t max_parser_depth, uint32_t max_parser_backtracks);
    virtual void setupSignalHandler() = 0;

    ASTPtr parseQuery(const char *& pos, const char * end, bool allow_multi_statements) const;

    /// Echo the query before execution, honoring the echo, echo-formatted and highlight settings.
    void echoQuery(std::string_view full_query, const ASTPtr & parsed_query);

    /// Resolve echo, echo-formatted, echo-query-id and highlight settings from the configuration,
    /// using interactive-mode-aware defaults. Must be called after is_interactive is determined.
    /// `clickhouse-local` historically makes `--verbose` imply query echoing; other clients do not,
    /// so the implication is opt-in via `verbose_implies_echo`.
    void setupEchoAndHighlightSettings(bool verbose_implies_echo = false);

    bool executeMultiQuery(const String & all_queries_text);
    MultiQueryProcessingStage analyzeMultiQueryText(
        const char *& this_query_begin, const char *& this_query_end, const char * all_queries_end,
        ASTPtr & parsed_query,
        std::unique_ptr<Exception> & current_exception);
    /// The test hints (`-- { serverError ... }`, `-- { echo }`, `-- { retry ... }`) in the text of a query.
    /// None for a query of the AI agent: the hints make the client repeat the query, change the settings
    /// and print the query text unsanitized, none of which the validation of the agent's queries covers.
    [[nodiscard]] TestHint parseTestHint(std::string_view text) const;

    void clearTerminal();
    void showClientVersion();

    /// The questions about what this session effectively is, asked of the server rather than read
    /// from the client context, and the guarantees derived from them. Not guarded by
    /// `USE_CLIENT_AI`: `fetchInternalQueryResult` serves the `help` command as well as the AI
    /// agent, and it needs the dialect question in every build.

    /// The effective value of a setting of this session as the server reports it, or `nullopt`
    /// when the server does not know the setting at all, answered something unexpected, or there
    /// is no server to ask yet. Asked once per setting name and cached. A question that fails to
    /// be asked throws, and the failure is not cached.
    ///
    /// The client context is not the answer: a user with `apply_settings_from_server = 0` asked
    /// for the settings of the server not to reach the client, so it keeps its own defaults while
    /// the server runs the session under the settings profile of the user. Every guarantee that
    /// the client installs for the queries of the agent has to be decided on the effective value
    /// rather than on the local one.
    std::optional<String> serverEffectiveSettingValue(const String & name);

    /// Drops the cached answers about the server session, to be called once a new session is
    /// established: a reconnect can land on a different server, which may not know a setting the
    /// previous one knew, or may run the session under a different settings profile. The sticky
    /// flags are kept, because they fail closed: `settings_may_be_changed_by_profile` only makes the
    /// client ask the server for the effective `dialect` and `readonly`, and the rows the agent may have left unmarked in
    /// the query log stay there after a reconnect, so `read_query_log` must not come back.
    void resetServerSessionCaches();

    /// The connection can be established again below the client, without `connect` being called:
    /// `Connection::sendQuery` does it when the connection was closed, or to use a renewed access
    /// token. That is a new session too, possibly on another server, and this is where the client
    /// learns about it: when the connection has been established more times than the client knows
    /// of, the session is reset like after a `connect`.
    void noticeSessionReplacedByConnection();

    /// Whether the connected server knows a setting at all. The isolation the internal queries and
    /// the unconfirmed read-only tool install is only real when the server enforces it: a setting
    /// that is not `IMPORTANT` is silently ignored by a server that predates it, and one that is
    /// fails the query with `UNKNOWN_SETTING` instead.
    bool serverSupportsSetting(const String & name);

    /// Whether a table definition rendered for this session may show the secrets of an
    /// external-engine table (`format_display_secrets_in_show_and_select`). Fails closed: a
    /// session whose effective value cannot be established is treated as one that displays them.
    bool sessionMayDisplaySecrets();

    /// Whether the internal queries (of the `help` command and of the AI agent) need the
    /// `dialect = 'clickhouse'` pin: they are ClickHouse SQL, and the server parses them with the
    /// effective dialect of the session, which a settings profile may set to another one - or
    /// back to ClickHouse SQL - without the client seeing it. The queries of the agent that the
    /// user sees carry the settings of the client as well, so they are also pinned when the copy
    /// of the client holds another dialect - see `runQueryForAI`.
    bool internalQueriesRequireDialectPin();

    /// The effective value of the `readonly` setting of the session. The client context has it
    /// unless a `SET profile` or `apply_settings_from_server = 0` hides it from the client, and
    /// then the server is asked - see `serverEffectiveSettingValue`. Empty only while that very
    /// question is being asked: it is an internal query itself, and those need the answer to
    /// decide which settings may travel with them.
    std::optional<UInt64> sessionReadonlyIfKnown();

#if USE_CLIENT_AI
    /// Create the AI agent on the first use of the `?` command: from a configured or
    /// environment-provided AI API provider, or, failing that, from the server-side
    /// `aiGenerate` function when the connected server has credentials for it.
    void initAIAgent();

    /// Handle one turn of the interactive AI chat (the `?`/`??` command).
    bool processAIChat(const String & text);

    /// Check if AI provider usage needs acknowledgment from user
    /// Returns false if user declined, true otherwise
    bool checkAIProviderAcknowledgment();

    /// Let the user choose an AI provider interactively: `? login`, and the first `?` of a
    /// session in which no provider is configured anywhere. Returns whether a provider was set up.
    bool setUpAIProvider(std::string_view header);

    /// `? logout`: forget the provider that was set up with `? login`, and the model that was
    /// chosen with `? model`.
    void forgetAIProvider();

    /// Whether the `?` command has an AI provider to use without one being set up first: the
    /// agent of this session exists already, or a provider is set in the client configuration,
    /// was chosen with `? login` (in this session, or in an earlier one and saved), or has its
    /// credential in the environment. The server is not asked whether its `aiGenerate` function
    /// can be used, so that one counts only once the agent uses it.
    bool aiProviderIsSetUp();

    /// Called after an input of the SQL mode was processed: when it has failed, tell how to have
    /// the AI agent fix it (`? fix`), and how to set the agent up first when it has no provider
    /// to use (`? login`). `context_seqno_before_input` is `QueryContextBuffer::latestSeqno` as it
    /// was before the input: the hint is shown only for a failure that the context of the agent
    /// holds as the last query of the user, which is the query that `? fix` is about.
    void suggestAIFix(UInt64 context_seqno_before_input);

    /// `? model`: let the user choose the model of the AI agent among the ones the provider lists
    /// for the credential. With `name_part` (`? model <name>`), the model of that name is set, or
    /// the choice is among the models with it in their names; when the models cannot be listed,
    /// the name is taken as it is. `reason` is said first when the choice is offered because the
    /// model in use turned out to be unavailable. Returns whether another model was set.
    bool chooseAIModel(const String & name_part, const String & reason = {});

    /// Let `model` answer from now on, and keep the choice where the provider it belongs to is kept.
    void setAIModel(const String & model);

    /// Execute a query internally for the AI agent (not displayed to the user) and return
    /// the result as tab-separated text with a header line. Throws on error.
    String executeInternalQueryForAI(const String & query, const NameToNameMap & params);

    /// The same, for a query whose result can render the credentials of an external-engine table
    /// (`SHOW CREATE`): the display of secrets is turned off for it, which the other internal
    /// queries must not pay for - it is a setting change, and a session that rejects it would
    /// then fail a harmless schema or documentation lookup as well. Returns the first cell of the
    /// result whole, like `executeScalarQueryForAI`: a table definition does not fit the per-row
    /// cap of `formatBlockAsTextForAI`.
    String executeInternalQueryForAIMaskingSecrets(const String & query, const NameToNameMap & params);

    /// Execute a query internally for the AI agent and return the first cell of the result as
    /// unescaped text (empty when no rows). For free-form values with their own newlines.
    String executeScalarQueryForAI(const String & query, const NameToNameMap & params);
    /// Whether the session the running turn of the agent started on is gone - see
    /// `ai_turn_session_generation`.
    bool aiTurnSessionWasReplaced();
    /// The first cell of the result as unescaped text, or an empty string for an empty result.
    static String firstCellAsTextForAI(const Block & result);

    /// Run a query for the AI agent through the normal query processing path: the query is
    /// echoed and executed, and its output is displayed exactly as if the user typed it.
    /// When `readonly` is set, the query is validated to be a single read-only statement
    /// and executed with `readonly = 1`, 30 seconds and 10 GiB limits - unless the session
    /// forbids changing settings, which already restricts the query to reading.
    /// Returns a text summary of the outcome for the model.
    String runQueryForAI(const String & query, bool readonly, bool allow_schema_access = true);

    /// Decide whether a query the AI agent wants to run through the confirmed tool can run in this
    /// session at all, and whether the user has to confirm it. Also syntax-checks the query.
    AIQueryRunDecision checkAIQuery(const String & query);

    /// Parse the statements of a query of the AI agent as ClickHouse SQL (the dialect its queries
    /// are executed under, whatever the session dialect is), passing each of them to
    /// `on_statement`. Returns the parse error message when the query is malformed.
    std::optional<String> parseAIQueryStatements(const String & query, const std::function<void(const IAST &)> & on_statement);

    /// The effective value of the `readonly` setting for the queries of this session: 1 forbids
    /// everything but read-only queries, including every setting change; 2 forbids the writes but
    /// allows changing settings.
    UInt64 aiSessionReadonly();

    /// Whether the agent may mark its queries in the query log (which takes a `log_comment`
    /// setting change the session has to accept).
    bool aiQueryLogMarkerAllowed();

    /// The description of the restrictions of the session for the model (empty when there are
    /// none), so it does not attempt what the session rejects.
    String aiSessionRestrictions();

    /// Resolve the tables named in a query of the unconfirmed read-only tool against
    /// `system.tables` and refuse the query unless every one of them is a plain table of this
    /// server - see `isAllowedTableEngineForAIAgent`. A name is only a name; what reading it does
    /// is decided by the engine it resolves to, and that takes a query to the server, which the
    /// static validation cannot make. Throws Exception(BAD_ARGUMENTS) with a message for the
    /// model when a table does not qualify. Without `allow_schema_access`, a name resolving to a
    /// database the server owns is refused as well, including through the current database.
    /// `implicit_sources` are the tables the query reads without naming them (see
    /// `collectImplicitSourcesForAIAgent`): only their row policies are checked, and
    /// `allow_schema_access` does not apply to them.
    void checkNamedTablesForAIReadOnlyTool(
        const std::vector<AIQueryTableReference> & tables,
        bool allow_schema_access,
        const std::vector<AIQueryTableReference> & implicit_sources);
    /// Refuses the query when a function it calls is a user-defined function on the server.
    void checkFunctionsForAIReadOnlyTool(const Strings & functions);
    /// Refuses the query when a table function it calls is not a table function of the server.
    void checkTableFunctionsForAIReadOnlyTool(const Strings & table_functions);

    /// The text of a query to record into the AI context buffer. The buffer is sent to the provider
    /// of the model with a later `?` turn, so the text is masked like `query_for_logging` on the
    /// server: the secret parts of the AST (passwords, credentials of table engines and table
    /// functions) are hidden, and the rules of `SensitiveDataMasker` are applied.
    static String queryTextForAIContext(std::string_view query, const ASTPtr & parsed_query);

    /// The text of an error to record into the AI context buffer, masked for the same reason as the
    /// query: the masking rules are applied, and when the query has secret parts, which the message
    /// may quote, only the code and the name of the error are kept.
    static String errorMessageForAIContext(const String & message, int code, const ASTPtr & parsed_query);

    /// Record an error of the current or just-failed query into the AI context buffer.
    void recordErrorForAIContext(std::string_view query_or_input, const ASTPtr & parsed_query);

    /// Make the error of a query that the AI agent runs without asking the user safe to print: its
    /// message is chosen by the model (`throwIf(1, <escape sequence>)`), and `processError` writes
    /// it to the terminal as it is. Called after the error is recorded into the AI context, so the
    /// model still sees the message unchanged.
    void sanitizeErrorOfUnconfirmedAIQuery();

    /// The same, for a query that failed to parse. In interactive mode the parse error is only
    /// printed - no exception is set and no query is ever started - so there is nothing for
    /// `recordErrorForAIContext` to pick up, and the agent would not see the failed query at all.
    /// The string literals of the query are hidden, and with them the message, which may quote them.
    void recordParseErrorForAIContext(std::string_view query, const String & message);

    /// The same, for an exception of the interactive loop: the AST of the input, if it was parsed
    /// at all, is not available there, so the input is masked like a query that failed to parse.
    void recordUnparsedErrorForAIContext(std::string_view input, const Exception & e);
#endif

    using ProgramOptionsDescription = boost::program_options::options_description;
    using CommandLineOptions = boost::program_options::variables_map;

    struct OptionsDescription
    {
        std::optional<ProgramOptionsDescription> main_description;
        std::optional<ProgramOptionsDescription> external_description;
        std::optional<ProgramOptionsDescription> hosts_and_ports_description;
    };

    virtual void updateLoggerLevel(const String &) {}

    void printHelpOrVersionIfNeeded(const CommandLineOptions & options);
    /// Prints the help message. The fact whether it is verbose or not depends on the contents of
    /// the OptionsDescription object.
    virtual void printHelpMessage(const OptionsDescription & options_description) = 0;
    /// Add options that are common for the embedded client, regular client or clickhouse-local.
    void addCommonOptions(OptionsDescription & options_description);
    /// Add user-level or MergeTree-level settings to the list of possible command line options.
    /// In case if any of that will appear during options parsing the corresponding setting will be
    /// changed in the cmd_settings or in cmd_merge_tree_settings object.
    void addSettingsToProgramOptionsAndSubscribeToChanges(OptionsDescription & options_description);
    /// Add extra options depending on the application (e.g. clickhouse-local or clickhouse-client)
    virtual void addExtraOptions(OptionsDescription & options_description) = 0;
    /// Move options from the boost::program_options structure to the one returned by
    /// getClientConfiguration(). Missing options are filled in with the defaults.
    /// NB: This happens only for options that are common for the embedded client,
    /// regular client and clickhouse-local. For any other specific option
    /// please use processOptions method.
    void addOptionsToTheClientConfiguration(const CommandLineOptions & options);
    /// Remap the underscore XML spellings of some boolean keys (e.g. <echo_query_id/>) to the
    /// dashed keys the read sites use, unless the dashed key is already set (e.g. by a CLI
    /// flag). Call it right after the config file is merged into the client configuration,
    /// before validateClientConfiguration.
    void remapClientConfigurationAliases();
    /// Fail-fast validation of option values that may come from the client config file rather
    /// than the command line. The config file is loaded after the command line is processed,
    /// so the CLI-side validation in `addOptionsToTheClientConfiguration` never sees these
    /// values. Call it right after the config file is merged into the client configuration,
    /// so that an invalid value cannot let a query start before the error is reported.
    void validateClientConfiguration();
    virtual void processOptions(const OptionsDescription & options_description,
                                const CommandLineOptions & options,
                                const std::vector<Arguments> & external_tables_arguments,
                                const std::vector<Arguments> & hosts_and_ports_arguments) = 0;
    virtual void processConfig() = 0;

    /// Returns true if query processing was successful.
    bool processQueryText(const String & text);

    void setInsertionTable(const ASTInsertQuery & insert_query);

    /// Used to check certain things that are considered unsafe for the embedded client
    virtual bool isEmbeeddedClient() const = 0;

    /// Called after each query to reset the client context: by default, to the settings it had before the query.
    virtual void resetClientContextAfterQuery(const Settings & settings_before_query);

    /// Throws if `pager_command` is not empty on a platform where a pager cannot be started.
    static void checkPagerIsSupported(const String & pager_command);

    /// The setting that the `--format` option and the `format` config key are mirrored into.
    /// In `clickhouse-local`, `--format` has always set both the default input and the default output
    /// format, so it maps to the bidirectional `format` setting. In `clickhouse-client` (including the
    /// embedded client), `--format` is documented as output-only, so it maps to `output_format`:
    /// mirroring it into `format` would make it override the `FORMAT` clause of `INSERT` queries
    /// on the input side.
    virtual std::string_view mappedFormatOptionSetting() const { return "output_format"; }

    static std::filesystem::path getHistoryFilePath();
private:
    /// Runs a small service query with the given query parameters and returns the concatenated
    /// result (used by `processHelpCommand` and by the tools of the AI agent). The query bypasses
    /// the normal output path, so it neither prints anything nor disturbs the visible query state.
    /// `from_ai_agent` marks the query in the query log as one the AI agent ran on its own.
    /// `needs_secret_masking` turns off the display of secrets for the query, for the queries
    /// whose result can render them.
    Block fetchInternalQueryResult(
        const String & query, const NameToNameMap & params, bool from_ai_agent = false, bool needs_secret_masking = false);

    void receiveResult(ASTPtr parsed_query, Int32 signals_before_stop, bool partial_result_on_first_cancel);
    bool receiveAndProcessPacket(ASTPtr parsed_query, bool cancelled_);
    void receiveLogsAndProfileEvents(ASTPtr parsed_query);
    bool receiveSampleBlock(Block & out, ColumnsDescription & columns_description, ASTPtr parsed_query, bool wait_for_timezone_update);
    bool receiveEndOfQueryForInsert(ASTPtr parsed_query);
    void cancelQuery();

    /// Print an interactive message (a line to output_stream) through the bounded best-effort
    /// path of std_out, so a terminal that stopped draining cannot hang the client on an
    /// out-of-band print - see the definition.
    void printMessageBestEffort(std::string_view message);

    /// Print an interactive cancellation diagnostic (e.g. "Query was cancelled.") without risking
    /// a hang when the sink of output_stream is itself the stuck terminal the cancellation is
    /// fighting with - see the definition.
    void printCancellationMessage(std::string_view message);

    bool sendCancel(const std::exception_ptr & exception_ptr = nullptr);

    void onProgress(const Progress & value);
    void onTimezoneUpdate(const String & tz);
    void onData(Block & block, ASTPtr parsed_query);
    void onLogData(Block & block);
    void onTotals(Block & block, ASTPtr parsed_query);
    void onExtremes(Block & block, ASTPtr parsed_query);
    void onReceiveExceptionFromServer(std::unique_ptr<Exception> && e);
    void onProfileInfo(const ProfileInfo & profile_info);
    void onEndOfStream();
    void onProfileEvents(Block & block);

    void sendData(Block & sample, const ColumnsDescription & columns_description, ASTPtr parsed_query);
    void sendDataFrom(ReadBuffer & buf, Block & sample,
                      const ColumnsDescription & columns_description, ASTPtr parsed_query, bool have_more_data = false);
    void sendDataFromPipe(Pipe && pipe, ASTPtr parsed_query, bool have_more_data = false);
    void sendDataFromStdin(Block & sample, const ColumnsDescription & columns_description, ASTPtr parsed_query);
    void sendExternalTables(ASTPtr parsed_query);

    void initOutputFormat(const Block & block, ASTPtr parsed_query);
    /// Returns false when the log sink is unavailable because the interruptible open of an explicit
    /// --server_logs_file was abandoned on Ctrl+C; the caller then skips the diagnostics, but the
    /// query keeps going - this sink is not the result of the query.
    /// `wait_for_sink = false` makes acquiring an explicit --server_logs_file fail-close: the open
    /// becomes a plain availability check that never waits for a FIFO reader. It must be used from
    /// every call site that runs with the interrupt handler stopped (the post-query epilogue),
    /// where a wait could not be abandoned by a Ctrl+C and would hang the client forever.
    bool initLogsOutputStream(bool wait_for_sink = true);

    /// Arm an output sink with the pair of predicates that keep it responsive to Ctrl+C, see
    /// WriteBufferFromFileDescriptor::setCancellationHook.
    void armResponsiveOutput(WriteBufferFromFileDescriptor & buf);

    /// Arm `tty_buf`, which only carries the decorative progress indication, so that its writes
    /// give up on a stuck terminal as soon as the query is interrupted, see armDecorativeOutput.
    void armDecorativeOutput(WriteBufferFromFileDescriptor & buf);

    bool outputCancelledWhileRunning() const;
    bool outputInterruptedWhileRunning() const;

    String getPrompt() const;

    void resetOutput(std::optional<Int32> signals_before_teardown = {});

    void updateSuggest(const ASTPtr & ast);

    void initQueryIdFormats();
    bool addMergeTreeSettings(ASTCreateQuery & ast_create);

    void applySettingsFromServerIfNeeded();

    void startKeystrokeInterceptorIfExists();
    void stopKeystrokeInterceptorIfExists();

#if USE_CLIENT_AI
    /// Print a query the AI agent is about to run, highlighted after the prompt,
    /// so it looks the same as a query typed by the user.
    void echoQueryForAI(const String & query);
#endif

    virtual bool supportsLocalMetaCommands() const { return false; }

    /// Implements the interactive `help`/`man` meta-command: looks `word` up in `system.documentation`
    /// and renders its embedded documentation, formatted from Markdown, in the terminal. When nothing
    /// matches exactly, lists similar names and entities whose documentation mentions the word.
    /// Always returns true: the input was consumed as a meta-command.
    bool processHelpCommand(const String & word);

protected:

    class QueryInterruptHandler : private boost::noncopyable
    {
    public:
        /// Store how much interrupt signals can be before stopping the query
        /// by default stop after the first interrupt signal.
        void start(Int32 signals_before_stop = 1)
        {
            state.store(pack(signals_before_stop, 0));
        }

        /// Disarm the handler: the query is no longer in flight.
        void stop()
        {
            state.store(NOT_RUNNING);
        }

        /// Return true while the handler is armed for an in-flight query, i.e. between start() and
        /// stop().
        bool isRunning() const { return state.load() != NOT_RUNNING; }

        /// Return true if the query was stopped.
        /// Query was stopped if it received at least "signals_before_stop" interrupt signals.
        /// A disarmed handler also reports the query as stopped.
        bool cancelled() const
        {
            const Int64 current = state.load();
            return current == NOT_RUNNING || receivedSignals(current) >= signalsBeforeStop(current);
        }

        /// Return true only for a genuine Ctrl+C on an in-flight query: the handler is armed and
        /// it has received enough interrupt signals. This is what the output cancellation hooks
        /// use to tell a real cancellation apart from a handler that has merely been stopped
        /// during query teardown - where cancelled() also becomes true, see ClientBase::resetOutput.
        /// The armed flag and the signal count live in a single atomic, so a concurrent reader (the
        /// parallel-formatting collector) always observes one coherent state and can never mistake
        /// a handler being stopped for a cancellation, which would discard already-produced output.
        bool cancelledWhileRunning() const
        {
            const Int64 current = state.load();
            return current != NOT_RUNNING && receivedSignals(current) >= signalsBeforeStop(current);
        }

        /// Return true as soon as an in-flight query has received at least one interrupt signal,
        /// even when it is not cancelled yet because more signals are expected
        /// (`partial_result_on_first_cancel`). This is what tells a blocked `open()` or `write()` on
        /// a stuck output sink to give up: control has to return to receiveResult() for the first
        /// Ctrl+C to be turned into the stage-one `Cancel` sent to the server, otherwise that
        /// setting would silently do nothing on exactly the paths this handling is about. Only the
        /// *discarding* of already buffered bytes waits for cancelledWhileRunning(), so a sink that
        /// still accepts data keeps receiving the partial result.
        bool interruptedWhileRunning() const
        {
            const Int64 current = state.load();
            return current != NOT_RUNNING && receivedSignals(current) > 0;
        }

        /// How many interrupt signals the in-flight query has received so far; 0 for a disarmed
        /// handler. Used to take a baseline before query teardown starts, see
        /// cancelledOrInterruptedSince().
        Int32 receivedSignalCount() const
        {
            const Int64 current = state.load();
            return current == NOT_RUNNING ? 0 : static_cast<Int32>(receivedSignals(current));
        }

        /// The latch predicate of query teardown: true when the in-flight query is fully cancelled,
        /// or when it has received a new interrupt signal since `signals_before_teardown` of them
        /// were counted. Once the receive loop is gone there is no stage-one `Cancel` left to send
        /// to the server, so any *fresh* signal has to stop the teardown right away instead of
        /// waiting for the full signal budget - the responsive write path already gives up on the
        /// first one (see interruptedWhileRunning), and requiring a second Ctrl+C to leave e.g. a
        /// stuck pager wait would contradict that. Signals counted *before* teardown are
        /// deliberately not latched here: with `partial_result_on_first_cancel` the first one only
        /// requested the partial result, which was received and formatted normally, so its output
        /// must still be published and shown in the pager.
        /// A single load, so a concurrent reader can never stitch together a stopped handler and a
        /// signal count, see cancelledWhileRunning().
        bool cancelledOrInterruptedSince(Int32 signals_before_teardown) const
        {
            const Int64 current = state.load();
            if (current == NOT_RUNNING)
                return false;
            const Int64 received = receivedSignals(current);
            return received >= signalsBeforeStop(current) || received > signals_before_teardown;
        }

        /// Account for one interrupt signal. Called from a signal handler, hence only lock-free
        /// atomic operations. Returns true when the query has already been cancelled by earlier
        /// signals (the caller then makes the client exit abruptly); a disarmed handler is left
        /// alone and also reports the query as stopped.
        bool tryStop()
        {
            Int64 current = state.load();
            while (true)
            {
                if (current == NOT_RUNNING)
                    return true;
                const Int64 received = receivedSignals(current);
                if (received >= signalsBeforeStop(current))
                    return true;
                if (state.compare_exchange_weak(current, pack(signalsBeforeStop(current), received + 1)))
                    return false;
            }
        }

        /// Return how much interrupt signals remain before stop.
        Int32 cancelled_status() const
        {
            const Int64 current = state.load();
            return current == NOT_RUNNING ? 0 : static_cast<Int32>(signalsBeforeStop(current) - receivedSignals(current));
        }

    private:
        /// The state of a disarmed handler. Distinct from every armed value, whose high half is the
        /// (positive) number of signals needed to stop the query.
        static constexpr Int64 NOT_RUNNING = -1;

        /// An armed state packs how many interrupt signals stop the query and how many have been
        /// received so far into a single atomic, so that a concurrent reader (the parallel
        /// formatting collector) always observes one coherent state and can never mistake a handler
        /// being stopped for a cancellation, which would discard already-produced output.
        static constexpr Int64 pack(Int64 signals_before_stop, Int64 received_signals)
        {
            return (signals_before_stop << 32) | received_signals;
        }
        static constexpr Int64 signalsBeforeStop(Int64 packed) { return packed >> 32; }
        static constexpr Int64 receivedSignals(Int64 packed) { return packed & 0xFFFFFFFF; }

        std::atomic<Int64> state = NOT_RUNNING;
        static_assert(std::atomic<Int64>::is_always_lock_free);
    };

    QueryInterruptHandler query_interrupt_handler;

    /// Once result processing reaches teardown, only interrupt signals received after this
    /// baseline may abandon an output flush. This lets a stage-one interrupt request a partial
    /// result without truncating its footer. It is read by parallel-formatting worker threads.
    std::atomic<Int32> output_teardown_signal_baseline = -1;

    static bool isSyncInsertWithData(const ASTInsertQuery & insert_query, const ContextPtr & context);
    bool processMultiQueryFromFile(const String & file_name);

    static bool isFileDescriptorSuitableForInput(int fd);

    /// Adjust some settings after command line options and config had been processed.
    void adjustSettings(ContextMutablePtr context);

    /// Initializes the client context.
    void initClientContext(ContextMutablePtr context);

    void setDefaultFormatsAndCompressionFromConfiguration();

    void initTTYBuffer(ProgressOption progress_option, ProgressOption progress_table_option);
    void initKeystrokeInterceptor();

    static String appendSmileyIfNeeded(const String & prompt);

    /// Should be one of the first, to be destroyed the last,
    /// since other members can use them.
    /// This holder may not be initialized in case if we run the client in the embedded mode (SSH).
    SharedContextHolder shared_context;
    ContextMutablePtr global_context;
    ContextMutablePtr client_context;

    /// The client local time zone, captured on the first connect() before it may switch the
    /// process default to the server time zone. Used to seed `session_timezone` per query when
    /// `use_client_time_zone` is set, so server-side literal parsing matches the client side.
    String client_local_timezone;

    String default_database;
    String query_id;
    Int32 suggestion_limit{};
    bool enable_highlight = true;
    bool multiline = false;
    bool rainbow_parentheses = true;

    std::unique_ptr<TerminalKeystrokeInterceptor> keystroke_interceptor;

    bool is_interactive = false; /// Use either interactive line editing interface or batch mode.
    bool delayed_interactive = false;

    bool echo_queries = false; /// Print queries before execution (defaults to on in interactive mode, off in batch mode).
    bool echo_query_formatted = false; /// Format echoed queries (defaults to on in interactive mode, off in batch mode).
    bool echo_query_id = false; /// Print query_id before execution (defaults to on in interactive mode, off in batch mode).
    String echo_query_separator; /// Optional separator printed before the formatted echoed query (empty = disabled).
    bool highlight_queries = true; /// Highlight the command prompt and the echoed queries.
    bool ignore_error = false; /// In case of errors, report the error, continue to the next query and do not fail the run. Only applicable for non-interactive mode.
    bool inline_insert_data = false; /// Send INSERT data as is in the query text instead of converting to native blocks.

    std::optional<Suggest> suggest;
    bool load_suggestions = false;
    bool wait_for_suggestions_to_load = false;

    /// Predictive next-token model (on by default, see --autocomplete_model), layered on top of
    /// `suggest`. A member so it outlives the line reader, which holds a pointer to it. Held by
    /// pointer (with a forward declaration) to keep the heavy model/connection headers out of the
    /// widely-included ClientBase.h.
    std::unique_ptr<Autocomplete> autocomplete;

    std::vector<String> queries; /// Queries passed via '--query'
    std::vector<String> queries_files; /// If not empty, queries will be read from these files
    std::vector<String> interleave_queries_files; /// If not empty, run queries from these files before processing every file from 'queries_files'.

    int stdin_fd;
    int stdout_fd;
    int stderr_fd;
    bool stdin_is_a_tty = false; /// stdin is a terminal.
    bool stdout_is_a_tty = false; /// stdout is a terminal.
    bool stderr_is_a_tty = false; /// stderr is a terminal.
    uint16_t terminal_width = 0;

    String pager;

    String default_output_format; /// Query results output format.
    CompressionMethod default_output_compression_method = CompressionMethod::None;
    String default_input_format; /// Tables' format for clickhouse-local.
    CompressionMethod default_input_compression_method = CompressionMethod::None;

    bool select_into_file = false; /// If writing result INTO OUTFILE. It affects progress rendering.
    bool select_into_file_and_stdout = false; /// If writing result INTO OUTFILE AND STDOUT. It affects progress rendering.
    bool is_default_format = true; /// false, if format is set in the config or command line.
    std::optional<size_t> insert_format_max_block_size_rows_from_config; /// Max block size in rows when reading INSERT data.
    std::optional<size_t> insert_format_max_block_size_bytes_from_config; /// Max block size in bytes when reading INSERT data.
    std::optional<size_t> insert_format_min_block_size_rows_from_config; /// Min block size in rows when reading INSERT data.
    std::optional<size_t> insert_format_min_block_size_bytes_from_config; /// Min block size in bytes when reading INSERT data.
    size_t max_client_network_bandwidth = 0; /// The maximum speed of data exchange over the network for the client in bytes per second.

    bool has_vertical_output_suffix = false; /// Is \G present at the end of the query string?

    /// We will format query_id in interactive mode in various ways, the default is just to print Query id: ...
    std::vector<std::pair<String, String>> query_id_formats;

    /// Settings specified via command line args
    std::unique_ptr<Settings> cmd_settings;
    std::unique_ptr<MergeTreeSettings> cmd_merge_tree_settings;

    ServerConnectionPtr connection;
    ConnectionParameters connection_parameters;

    /// Buffer that reads from stdin in batch mode.
    std::unique_ptr<ReadBuffer> std_in;
    /// The reader of the console output went away (a write to it failed with `EPIPE`), as in
    /// `clickhouse-client -q '...' | head -1`. Then the client stops quietly, without an error
    /// message and with a zero exit code. Set from the thread that writes the output.
    /// Declared before `std_out`, which references it.
    std::atomic<bool> stdout_is_broken = false;
    /// Console output.
    std::unique_ptr<WriteBufferFromFileDescriptor> std_out;
    std::unique_ptr<ShellCommand> pager_cmd;

    /// Set when a buffer the query output ends in (`std_out_wrapper`, the `INTO OUTFILE` file) is canceled.
    std::atomic<bool> output_buffer_canceled = false;
    /// Wrapper for hooking into the flush event.
    std::unique_ptr<WriteBuffer> std_out_wrapper;

    /// The user can specify to redirect query output to a file.
    std::unique_ptr<WriteBuffer> out_file_buf;
    /// The stdout buffer used by `INTO OUTFILE ... AND STDOUT` (wrapped inside out_file_buf).
    /// Kept separately so its cancellation hook remains valid during teardown, exactly like
    /// std_out's.
    std::shared_ptr<WriteBufferFromFileDescriptor> select_into_file_and_stdout_buf;
    std::shared_ptr<IOutputFormat> output_format;

    /// The user could specify special file for server logs (stderr by default)
    std::unique_ptr<WriteBuffer> out_logs_buf;
    String server_logs_file;
    std::unique_ptr<InternalTextLogs> logs_out_stream;

    /// The terminal-facing WriteBufferFromFileDescriptor that logs_out_stream flushes through: the
    /// dedicated stderr buffer (out_logs_buf) by default, or std_out in --server_logs_file=- mode.
    /// Tracked so the server-log / profile-events flushes can be kept responsive to cancellation on a
    /// stuck terminal, like the result-set (std_out) and progress (tty_buf) paths. Null when server
    /// logs go to a real file, which never blocks on write. Points into out_logs_buf / std_out and is
    /// cleared in resetOutput() before out_logs_buf is reset.
    WriteBufferFromFileDescriptor * logs_out_terminal_buf = nullptr;

    /// /dev/tty if accessible or the standard error stream - for progress bar.
    /// But running embedded into server, we write the progress to given tty file dexcriptor.
    /// We prefer to output progress bar directly to tty to allow user to redirect stdout and stderr and still get the progress indication.
    std::unique_ptr<WriteBufferFromFileDescriptor> tty_buf;
    std::mutex tty_mutex;

    std::filesystem::path home_path;
    std::filesystem::path history_file; /// Path to a file containing command history.
    UInt32 history_max_entries{}; /// Maximum number of entries in the history file.

    UInt64 server_revision = 0;
    String server_version;
    /// A template for the prompt rendered by getPrompt: the `{display_name}` placeholder
    /// is substituted there on every call (the current dialect is appended to it when
    /// it is not the default one), and the `:) ` smiley is appended if missing.
    String prompt;
    String server_display_name;

    /// Settings received from the server, if any. Populated by connect().
    SettingsChanges settings_from_server;

    ProgressIndication progress_indication;
    /// Progress received before the output format was created (e.g. from scalar subqueries during analysis).
    /// Replayed into output_format once it's available.
    Progress pending_progress;
    ProgressTable progress_table;
    bool need_render_progress = true;
    bool need_render_progress_table = true;
    bool progress_table_toggle_enabled = true;
    std::atomic_bool progress_table_toggle_on = false;
    bool need_render_profile_events = true;
    bool written_first_block = false;
    /// How many rows have been read or written. `processed_rows_from_blocks` does not increment when data does not flow through client,
    /// like with `INSERT ... SELECT`. We can use progress reports by server in that case to track processed rows.
    size_t processed_rows_from_blocks = 0;
    size_t processed_rows_from_progress = 0;

    bool print_stack_trace = false;
    /// The last exception that was received from the server. Is used for the
    /// return code in batch mode.
    std::unique_ptr<Exception> server_exception;
    /// Likewise, the last exception that occurred on the client.
    std::unique_ptr<Exception> client_exception;

    /// If the last query resulted in exception. `server_exception` or
    /// `client_exception` must be set.
    bool have_error = false;

    /// A failed query can leave the protocol desynchronized: the server can throw before it reads
    /// the block of external data of that query, and then close the connection. The close can
    /// arrive with an arbitrary delay, so looking at the socket is not enough to notice it - the
    /// connection has to be checked with a round trip before the next query of the same session.
    /// The flag is armed when a query exchange starts (right before the query is sent) and cleared
    /// when the exchange completes cleanly, so a purely local error that happens before anything
    /// has been sent to the server does not force the round trip: the protocol never left sync,
    /// and a reconnection could needlessly lose the session state (temporary tables, the current
    /// database, session settings).
    bool connection_needs_resynchronization = false;

    /// The settings that the query being run relies on, so they are sent with it whatever their
    /// values are (see `IServerConnection::setSettingsAlwaysSent`). Empty for the queries of the
    /// user: it holds the settings the AI agent installs for a query it runs - see `runQueryForAI`.
    NameSet settings_pinned_for_running_query;

    std::list<ExternalTable> external_tables; /// External tables info.
    std::list<ExternalTable> external_scalars; /// External scalars info.
    bool send_external_tables = false;
    NameToNameMap query_parameters; /// Dictionary with query parameters for prepared statements.

    QueryFuzzer fuzzer;
    int query_fuzzer_runs = 0;
    int create_query_fuzzer_runs = 0;

    /// Options for BuzzHouse
    String buzz_house_options_path;

    bool buzz_house = false;
    int error_code = 0;

    /// A settings profile is applied on the server without its constituent settings being sent
    /// back to the client. The same goes for a connection established again below the client
    /// (see `noticeSessionReplacedByConnection`): the settings of its handshake are not applied to
    /// the client. Once either has happened, ask the server for the effective `dialect` (whether
    /// the internal queries of the `help` command and of the AI agent need the pin to the
    /// ClickHouse dialect - see `internalQueriesRequireDialectPin`) and `readonly` (see
    /// `sessionReadonlyIfKnown`) instead of trusting the stale local values. Not guarded by `USE_CLIENT_AI`: `help` needs it in every build.
    bool settings_may_be_changed_by_profile = false;

    /// Whether the client changed `readonly` itself (with a `SET`) after the last `SET profile`.
    /// A profile may replace `readonly` on the server unseen, so a local value changed before it
    /// is not authoritative any more - see `sessionReadonlyIfKnown`.
    bool readonly_changed_after_profile = false;

    /// Counts the sessions this client has established: incremented by `resetServerSessionCaches`
    /// on every successful connection, which can be to another server than the previous one (the
    /// client fails over between the configured hosts). Whatever was learned on one session - see
    /// `ai_turn_session_generation` - is not valid for the next one.
    UInt64 server_session_generation = 0;

    /// How many times the connection had been established when the session was last reset - see
    /// `noticeSessionReplacedByConnection`.
    UInt64 connections_established_in_session = 0;

    /// The effective values of the settings of this session as the server reports them, asked one
    /// by one and cached - see `serverEffectiveSettingValue`. A `nullopt` value means the server
    /// does not know that setting. A `SET` of a setting drops the answer about it, and a
    /// `SET profile` drops all of them: it changes a set of settings the client is not told.
    /// Not guarded by `USE_CLIENT_AI`: `help` needs the dialect question in every build.
    std::map<String, std::optional<String>> server_effective_setting_values;
    /// The settings such a question is in flight for. It is an internal query itself, and those
    /// ask the question before they are sent, so it must not be asked again while being answered.
    /// The questions nest: the one about `dialect` needs the answer about `readonly` first.
    std::set<String> server_setting_probes_in_progress;

#if USE_CLIENT_AI
    /// The AI agent behind the interactive `?` command
    std::unique_ptr<AIAgent> ai_agent;
    /// Set when an agent query may have been logged without its marker. It is deliberately
    /// sticky for the session, because those old rows cannot be separated from user history.
    /// A `SET profile` sets it too: the server applies a profile without reporting it to the
    /// client, unlike the settings of the handshake, so the value of `readonly` - and with it the
    /// promise that the marker was accepted - cannot be proven any more.
    bool ai_query_log_access_permanently_disabled = false;
    /// Whether the server accepts a `log_comment` change in this session, asked once. A settings
    /// profile can make that one setting `const` while leaving the session otherwise writable,
    /// which the `readonly` setting does not show.
    std::optional<bool> ai_query_log_marker_writable;
    /// Set while the question above is in flight. Asking it is an internal query of the agent like
    /// any other, and every one of those asks whether the marker may be attached before attaching
    /// it - this one must not, both because there is no answer yet and because a session that
    /// rejects the marker would then fail the question instead of answering it.
    bool ai_query_log_marker_probe_in_progress = false;
    /// The line reader of the interactive loop while it is running, so the queries the agent runs
    /// can be added to its history like typed ones. Not owned; cleared when the loop returns.
    LineReader * ai_line_reader = nullptr;
    /// Recent queries with truncated results and errors: the context of the AI agent
    std::shared_ptr<QueryContextBuffer> ai_query_context;
    /// Whether the user has acknowledged AI provider usage
    bool ai_provider_acknowledged = false;
    /// Whether the AI API key was inferred from environment
    bool ai_inferred_from_env = false;
    /// Set when the client connected to the server again while an AI agent exists: its conversation
    /// belongs to the previous session, possibly on another server, and the way it reaches the model
    /// (a server-side `aiGenerate`) was chosen for that server. The agent is dropped at the start of
    /// the next `?` turn rather than in `connect`, which can run in the middle of a turn, from a
    /// query the agent itself runs.
    bool ai_agent_reset_pending = false;
    /// Set while a query that has an entry in `ai_query_context` is being processed. When the
    /// connection is established again during that time, it is for this query, which then runs on
    /// the new session, so its entry stays; an entry left open by a failed query does not.
    bool ai_query_context_entry_is_running = false;
    /// The AI provider name (e.g., "openai", "anthropic")
    std::string ai_provider_name;
    /// The environment variable the credential of the AI provider was taken from
    std::string ai_environment_variable;
    /// Where the requests to the AI provider go, when it is not its default endpoint
    std::string ai_base_url;
    /// The AWS Region of the AI provider, when it is Amazon Bedrock
    std::string ai_aws_region;
    /// The provider chosen with `? login` in this session, whether it was saved or not. Like a
    /// saved one, it is used when the client configuration does not select a provider.
    std::optional<AIConfiguration> ai_session_provider;
    /// Whether `ai_session_provider` was saved for the future sessions.
    bool ai_session_provider_saved = false;
    /// The saved provider that `ai_agent` uses, as this session has read it from its file or
    /// written it there: another session can change the file at any time.
    std::optional<AIConfiguration> ai_saved_provider;
    /// Where the provider of `ai_agent` comes from, which is also where a model chosen with
    /// `? model` belongs: the client configuration is not written by the client, a provider of
    /// `? login` is kept with its model, and for a credential of the environment the user is asked.
    enum class AIProviderOrigin : uint8_t
    {
        /// `ai.provider` of the client configuration.
        Configuration,
        /// `? login` in this session.
        Login,
        /// The file that `? login` or `? model` of an earlier session saved.
        Saved,
        /// A credential in the environment.
        Environment,
        /// The `aiGenerate` function of the server.
        Server,
    };
    AIProviderOrigin ai_provider_origin = AIProviderOrigin::Server;
    /// The model chosen with `? model` in this session. It outlives the agent, which is created
    /// anew when the client connects again.
    std::optional<String> ai_session_model;
    /// The interactive setup was offered in this session because no provider is configured.
    /// It is offered by itself once: after that, `? login` runs it.
    bool ai_provider_setup_offered = false;
    /// The environment variables of the other providers whose credentials are also set but
    /// not used (e.g. "ANTHROPIC_API_KEY" when both it and OPENAI_API_KEY are present)
    VectorWithMemoryTracking<std::string> ai_unused_environment_keys;
    /// Set while the AI agent runs a query through the normal query path, so the
    /// query context buffer can attribute the entry to the agent
    bool ai_running_query = false;
    /// Set while that query is one of the read-only tool, which the user did not confirm.
    bool ai_running_unconfirmed_query = false;
    /// The `server_session_generation` the running turn of the agent started on, set for the time
    /// of the turn. A turn is bound to it: the conversation holds what the agent learned on that
    /// session, and the checks of the read-only tool were done on it, while a reconnect can land
    /// on another server, where the same table names can mean something else. So while it is set,
    /// every query the client sends is sent on that session or fails instead of being sent (see
    /// `armResynchronizationAndSendQuery`), and the agent stops the turn when the session is gone
    /// (see `AIAgentHooks::session_was_replaced`).
    std::optional<UInt64> ai_turn_session_generation;
    /// Set when a confirmed agent query successfully changes `dialect`, so cleanup does not undo
    /// a real session setting change while removing the temporary ClickHouse-dialect pin.
    bool ai_running_query_changed_dialect = false;
#endif

    struct
    {
        bool print = false;
        /// UINT64_MAX -- print only last
        UInt64 delay_ms = 0;
        Stopwatch watch;
        /// For printing only last (delay_ms == 0).
        Block last_block;
    } profile_events;

    QueryProcessingStage::Enum query_processing_stage{};
    ClientInfo::QueryKind query_kind{ClientInfo::QueryKind::INITIAL_QUERY};

    struct HostAndPort
    {
        String host;
        std::optional<UInt16> port;
        /// Whether TLS has to be used for this address. It is unset unless it was specified explicitly
        /// for this address or it was determined by the automatic choice between the plain and the
        /// secure port, which remembers its outcome here (and not in the global configuration,
        /// so that the other addresses keep choosing their transport on their own).
        std::optional<bool> secure;
        /// Which of the addresses this host resolves to is known to answer. A host can resolve to several
        /// addresses, and the connection tries them one by one, so an unresponsive address in front of the
        /// list costs a whole connection timeout. The automatic choice between the plain and the secure
        /// port learns the answering address and remembers it here, because a reconnect to this address
        /// does not probe the ports again and would otherwise start from the first address once more.
        std::optional<Poco::Net::SocketAddress> address;
        /// Whether `port` and `secure` above were determined by the automatic choice between the plain
        /// and the secure port rather than specified by the user. Such a choice is only valid for the
        /// endpoints the host resolved to at the time of the probe, so it and the address above are
        /// forgotten after a failed connection attempt, and the next attempt probes the ports again.
        bool transport_auto_detected = false;
    };

    std::vector<HostAndPort> hosts_and_ports{};

    bool allow_repeated_settings = false;
    bool allow_merge_tree_settings = false;

    /// Whether the current query text was parsed on the `clickhouse_json` JSON path. Captured before
    /// any in-query `SET` is applied, so `pinOutboundDialect` can keep the outbound transport dialect
    /// consistent with the outbound text even if the query changed it.
    bool current_query_parsed_as_json_dialect = false;
    /// The settings selecting the dialect of the current query text (`dialect` and its gates) that
    /// the `SETTINGS` clause of the query changed, with the values the text was parsed with. Only
    /// these changes are undone for the transport: the settings of the session, which the server
    /// sends to the client for it to know (`apply_settings_from_server`), are the ones the server
    /// parses with and must not be overridden - see `pinOutboundDialect`.
    SettingsChanges current_query_parse_settings_changed_by_query;

    /// True when the current query is a SQL `SET` escape parsed with `ParserQuery` while a
    /// non-ClickHouse dialect was active. Its outbound transport dialect must be `clickhouse`.
    bool current_query_is_set_escape = false;

    std::atomic_bool cancelled = false;
    std::atomic_bool cancelled_printed = false;
    /// True when the current query received at least one interrupt signal while the interrupt
    /// handler was armed, even if it did not stop the query (`partial_result_on_first_cancel`).
    /// The handler is already stopped by the time the post-query epilogue is printed, so this is
    /// what tells the epilogue that an output sink may be stuck and its writes must be bounded.
    bool query_received_interrupt = false;

    /// The output of the current query result failed (`LocalFormatError`): the query is cancelled,
    /// and the rest of its result is only drained.
    bool local_format_error_happened = false;

    std::function<void(bool)> on_waiting_for_query_input;
};

}
