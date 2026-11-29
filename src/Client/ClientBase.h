#pragma once

#include "config.h"

#include <Client/ProgressTable.h>
#include <Client/Suggest.h>
#include <IO/CompressionMethod.h>
#include <IO/WriteBuffer.h>
#include <Common/DNSResolver.h>
#include <Common/InterruptListener.h>
#include <Common/ProgressIndication.h>
#include <Common/QueryFuzzer.h>
#include <Common/ShellCommand.h>
#include <Common/Stopwatch.h>
#include <Core/ExternalTable.h>
#include <Core/Field.h>
#include <Interpreters/Context.h>

#if USE_CLIENT_AI
#include <Client/AI/AISQLGenerator.h>
#endif

#include <boost/program_options.hpp>

#include <atomic>
#include <filesystem>
#include <functional>
#include <algorithm>
#include <array>
#include <optional>
#include <span>
#include <string>
#include <string_view>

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
std::istream& operator>> (std::istream & in, ProgressOption & progress);

class InternalTextLogs;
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
 * The best example - std::cin, std::cout and std::cerr.
 */
class ClientBase
{
public:
    using Arguments = std::vector<String>;

    explicit ClientBase
    (
        int in_fd_ = STDIN_FILENO,
        int out_fd_ = STDOUT_FILENO,
        int err_fd_ = STDERR_FILENO,
        std::istream & input_stream_ = std::cin,
        std::ostream & output_stream_ = std::cout,
        std::ostream & error_stream_ = std::cerr
    );
    virtual ~ClientBase();

    bool tryStopQuery() { return query_interrupt_handler.tryStop(); }
    void stopQuery() { query_interrupt_handler.stop(); }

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
    void armResynchronizationAndSendQuery(std::function<void()> send_query);

    virtual void processError(std::string_view query) const = 0;
    virtual String getName() const = 0;

    void processOrdinaryQuery(String query, ASTPtr parsed_query);
    void processInsertQuery(String query, ASTPtr parsed_query);

    /// The other side re-parses the outbound query text using the `dialect` it receives, so that
    /// dialect must be the one the client accepted the text with. Pin the outbound `dialect` (and the
    /// experimental JSON gate) to match the form of `outbound_query` actually being sent — a JSON body,
    /// SQL produced by a client-side AST rewrite, or the text as it was typed — undoing a query-local
    /// `SETTINGS dialect = ...` that only applies to the statements that follow. The change is
    /// temporary (the caller restores the saved settings after the query).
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

    void clearTerminal();
    void showClientVersion();

#if USE_CLIENT_AI
    void initAIProvider();

    /// Check if AI provider usage needs acknowledgment from user
    /// Returns false if user declined, true otherwise
    bool checkAIProviderAcknowledgment();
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

    /// Lets a concrete interactive client consume remote-only meta-commands before SQL parsing.
    virtual bool tryProcessInteractiveClientCommand(std::string_view) { return false; }
    virtual std::span<const std::string_view> getInteractiveClientCommandNames() const { return {}; }

    /// A client whose query is owned by another thread can use this to close the
    /// race between publishing itself and arming the per-query interrupt handler.
    virtual bool isQueryCancellationRequested() const { return false; }

    /// Called after format selection and before result bytes are written.
    virtual void onOutputFormatSelected(std::string_view, bool) { }

    void setInsertionTable(const ASTInsertQuery & insert_query);

    /// Used to check certain things that are considered unsafe for the embedded client
    virtual bool isEmbeeddedClient() const = 0;

    /// The setting that the `--format` option and the `format` config key are mirrored into.
    /// In `clickhouse-local`, `--format` has always set both the default input and the default output
    /// format, so it maps to the bidirectional `format` setting. In `clickhouse-client` (including the
    /// embedded client), `--format` is documented as output-only, so it maps to `output_format`:
    /// mirroring it into `format` would make it override the `FORMAT` clause of `INSERT` queries
    /// on the input side.
    virtual std::string_view mappedFormatOptionSetting() const { return "output_format"; }

    static std::filesystem::path getHistoryFilePath();
private:
    /// Runs a small service query against `system.documentation` (used by `processHelpCommand`),
    /// substituting `{word:String}`, and returns the concatenated result. The query bypasses the normal
    /// output path, so it neither prints anything nor disturbs the visible query state.
    Block fetchDocumentation(const String & query, const String & word);

    void receiveResult(ASTPtr parsed_query, Int32 signals_before_stop, bool partial_result_on_first_cancel);
    bool receiveAndProcessPacket(ASTPtr parsed_query, bool cancelled_);
    void receiveLogsAndProfileEvents(ASTPtr parsed_query);
    bool receiveSampleBlock(Block & out, ColumnsDescription & columns_description, ASTPtr parsed_query, bool wait_for_timezone_update);
    bool receiveEndOfQueryForInsert(ASTPtr parsed_query);
    void cancelQuery();
    bool sendCancel(std::exception_ptr exception_ptr = nullptr);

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
    void initLogsOutputStream();

    String getPrompt() const;

    void resetOutput();

    void updateSuggest(const ASTPtr & ast);

    void initQueryIdFormats();
    bool addMergeTreeSettings(ASTCreateQuery & ast_create);

    void applySettingsFromServerIfNeeded();

    /// Execute a query and collect all results as a single string (rows separated by newlines)
    /// Returns empty string on exception
    std::string executeQueryForSingleString(const std::string & query);
    virtual bool supportsLocalMetaCommands() const { return false; }

    /// Gives an interactive client a chance to execute a query on a worker
    /// that can later be detached without moving a live receive stack.
    virtual bool tryExecuteDetachableQuery(std::string_view, const ASTPtr &, size_t) { return false; }

    /// Ctrl+B requests detachment; the owning worker acknowledges it at a checkpoint.
    virtual bool supportsQueryDetachment() const { return false; }
    virtual void requestQueryDetachment() { }
    virtual void checkQueryDetachment() { }
    virtual void onQueryProgress(const Progress &) { }
    virtual void onQueryProfileEvents() { }

    /// Specialized clients can redirect logs with query output and observe sink resets.
    virtual std::unique_ptr<WriteBuffer> createDefaultLogsOutputBuffer();
    virtual void onLogsOutputBufferReset() { }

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
        void start(Int32 signals_before_stop = 1) { exit_after_signals.store(signals_before_stop); }

        /// Set value not greater then 0 to mark the query as stopped.
        void stop() { exit_after_signals.store(0); }

        /// Return true if the query was stopped.
        /// Query was stopped if it received at least "signals_before_stop" interrupt signals.
        bool tryStop() { return exit_after_signals.fetch_sub(1) <= 0; }
        bool cancelled() { return exit_after_signals.load() <= 0; }

        /// Return how much interrupt signals remain before stop.
        Int32 cancelled_status() { return exit_after_signals.load(); }

    private:
        std::atomic<Int32> exit_after_signals = 0;
    };

    QueryInterruptHandler query_interrupt_handler;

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
    void startKeystrokeInterceptorIfExists();
    void stopKeystrokeInterceptorIfExists();
    void replaceOutputBuffer(std::unique_ptr<WriteBuffer> output_buffer_) { std_out = std::move(output_buffer_); }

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
    /// true, if the default format was chosen for an interactive terminal by a client that runs in batch mode itself,
    /// e.g. a background job. Results written INTO OUTFILE then use the same default as in the foreground.
    bool default_format_is_for_terminal = false;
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
    std::unique_ptr<WriteBuffer> std_out;
    std::unique_ptr<ShellCommand> pager_cmd;

    /// Set when a buffer the query output ends in (`std_out_wrapper`, the `INTO OUTFILE` file) is canceled.
    std::atomic<bool> output_buffer_canceled = false;
    /// Wrapper for hooking into the flush event.
    std::unique_ptr<WriteBuffer> std_out_wrapper;

    /// The user can specify to redirect query output to a file.
    std::unique_ptr<WriteBuffer> out_file_buf;
    std::shared_ptr<IOutputFormat> output_format;

    /// The user could specify special file for server logs (stderr by default)
    std::unique_ptr<WriteBuffer> out_logs_buf;
    String server_logs_file;
    std::unique_ptr<InternalTextLogs> logs_out_stream;

    /// /dev/tty if accessible or std::cerr - for progress bar.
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
    /// Only an attached worker needs the shorter receive-poll interval.
    bool poll_for_query_detachment = false;
    /// Attached workers retain interactive summaries despite batch parsing semantics.
    bool print_interactive_query_summary = false;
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

    std::list<ExternalTable> external_tables; /// External tables info.
    std::list<ExternalTable> external_scalars; /// External scalars info.
    bool send_external_tables = false;
    NameToNameMap query_parameters; /// Dictionary with query parameters for prepared statements.

    QueryFuzzer fuzzer;
    int query_fuzzer_runs = 0;
    int create_query_fuzzer_runs = 0;

    /// Options for BuzzHouse
    String buzz_house_options_path;

    /// Text to prepopulate in the next query prompt
    String next_query_to_prepopulate;
    bool buzz_house = false;
    int error_code = 0;

#if USE_CLIENT_AI
    /// Cached AI SQL generator
    std::unique_ptr<AISQLGenerator> ai_generator;
    /// Whether the user has acknowledged AI provider usage
    bool ai_provider_acknowledged = false;
    /// Whether the AI API key was inferred from environment
    bool ai_inferred_from_env = false;
    /// The AI provider name (e.g., "openai", "anthropic")
    std::string ai_provider_name;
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

    /// True when the current query text was parsed via the `clickhouse_json` dialect JSON path. Captured
    /// before any in-query `SET` is applied, so `pinOutboundDialect` can keep the outbound
    /// transport dialect consistent with the outbound text even if a JSON `SET dialect=...` changed it.
    bool current_query_parsed_as_json_dialect = false;

    /// The `dialect`, `enable_json_ast_dialect`, `enable_trino_dialect` and `enable_logsql_dialect`
    /// values the current query text was accepted with, kept only when the query's own `SETTINGS` clause changed them.
    /// `pinOutboundDialect` restores them for the outbound settings, so a query-local
    /// `SETTINGS dialect = ...` cannot change how this very query text is parsed on the other side.
    /// Empty when the query left the setting alone: the client must not override values that arrive
    /// from elsewhere in the meantime, such as the user's profile applied by
    /// `applySettingsFromServerIfNeeded`, which the server is entitled to parse with.
    std::optional<Field> current_query_parse_dialect;
    std::optional<Field> current_query_parse_json_ast_gate;
    std::optional<Field> current_query_parse_trino_gate;
    std::optional<Field> current_query_parse_logsql_gate;

    /// True when the current query is a SQL `SET` escape parsed with `ParserQuery` while a
    /// non-ClickHouse dialect was active. Its outbound transport dialect must be `clickhouse`.
    bool current_query_is_set_escape = false;

    std::atomic_bool cancelled = false;
    std::atomic_bool cancelled_printed = false;

    /// The output of the current query result failed (`LocalFormatError`): the query is cancelled,
    /// and the rest of its result is only drained.
    bool local_format_error_happened = false;

    std::function<void(bool)> on_waiting_for_query_input;

    /// Unpacked descriptors and streams for the ease of use.
    std::istream & input_stream;
    std::ostream & output_stream;
    std::ostream & error_stream;

};

}
