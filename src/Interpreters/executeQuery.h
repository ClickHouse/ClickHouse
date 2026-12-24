#pragma once

#include <Common/OpenTelemetryTraceContext.h>
#include <Core/QueryProcessingStage.h>
#include <Core/ResultColumnOrigin.h>
#include <Formats/FormatSettings.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/QueryFlags.h>
#include <Interpreters/QueryLogElement.h>
#include <QueryPipeline/BlockIO.h>

#include <future>
#include <memory>
#include <mutex>
#include <optional>

namespace DB
{

class QueryFuzzer;

class IInterpreter;
class ReadBuffer;
class WriteBuffer;
class IOutputFormat;
struct QueryStatusInfo;
struct QueryPlanAndSets;
struct Settings;
struct Map;

struct QueryResultDetails
{
    String query_id;
    std::optional<String> content_type = {};
    std::optional<String> format = {};
    std::optional<String> timezone = {};
    std::optional<std::chrono::time_point<std::chrono::system_clock>> query_cache_entry_created_at = {};
    std::optional<std::chrono::time_point<std::chrono::system_clock>> query_cache_entry_expires_at = {};
    std::unordered_map<String, String> additional_headers = {};
    /// The file name of the query's `INTO OUTFILE` clause when the result is sent as that file (HTTP only).
    std::optional<String> out_file = {};
    /// Whether the response is a stream of packets produced by a framing format (see
    /// `framing_output_format`). The HTTP handler uses it to fail closed: once such a response
    /// has started closing, nothing may be appended to it (see `HTTPHandler::trySendExceptionToClient`).
    bool framed = false;
    /// The content type of the output format of a framed response. There `content_type` is the one of the
    /// framing format, so it does not tell what the payload of the `data` packets is. The name of the format
    /// does not tell it either if the content type depends on the settings: the `Chart` format writes
    /// an image or a text. The HTTP handler sends it in the `X-ClickHouse-Format-Content-Type` header.
    std::optional<String> format_content_type = {};
    /// The table columns the result columns come from, one per result column. Filled only for `SELECT` queries
    /// executed with `QueryFlags::collect_result_column_origins`, and empty if they are unknown.
    ResultColumnOrigins result_column_origins = {};
};

/// Adds the headers of a value of the `http_response_headers` setting to `result_details`.
/// If they are not valid HTTP headers, throws BAD_ARGUMENTS, or adds none and returns false if `throw_if_invalid` is false.
bool fillHTTPResponseHeaders(const Map & additional_http_headers, QueryResultDetails & result_details, bool throw_if_invalid = true);

using SetResultDetailsFunc = std::function<void(const QueryResultDetails &)>;
using HandleExceptionInOutputFormatFunc = std::function<void(IOutputFormat & output_format, const String & format_name, const ContextPtr & context, const std::optional<FormatSettings> & format_settings)>;
using QueryFinishCallback = std::function<void()>;
/// Called after the quota checks, before the query reads its data and before the interpreter of an `INSERT`
/// resolves its table. The HTTP handler uses it to send a deferred HTTP 100 Continue response, so that a request
/// rejected by a quota does not transfer its body, and to create the destination table of a path upload.
using HTTPContinueCallback = std::function<void()>;


/// Parse and execute a query.
void executeQuery(
    ReadBufferUniquePtr istr,                  /// Where to read query from (and data for INSERT, if present).
    WriteBuffer & ostr,                 /// Where to write query output to.
    ContextMutablePtr context,          /// DB, tables, data types, storage engines, functions, aggregate functions...
    SetResultDetailsFunc set_result_details, /// If a non-empty callback is passed, it will be called with the query id, the content-type, the format, and the timezone, as well as additional headers.
    QueryFlags flags = {},
    const std::optional<FormatSettings> & output_format_settings = std::nullopt, /// Format settings for output format, will be calculated from the context if not set.
    HandleExceptionInOutputFormatFunc handle_exception_in_output_format = {}, /// If a non-empty callback is passed, it will be called on exception with created output format.
    QueryFinishCallback query_finish_callback = {}, /// Use it to do everything you need to before the QueryFinish entry will be dumped to query_log.
                                                   /// NOTE: It will not be called in case of exception (i.e. ExceptionWhileProcessing).
                                                   /// NOTE: For a framed response (`framing_output_format`) it is instead called after the QueryFinish
                                                   /// entry: the stream must include the trailing `log` / `profile_events` packets emitted by the
                                                   /// query-finish logging and end with the final `progress` packet, and closing the response stream
                                                   /// must come after that. Consequently the network-send counters of the response tail (and, when the
                                                   /// response is buffered, of the delayed-results push) are not part of the QueryFinish snapshot -
                                                   /// the same semantics as the native protocol, which sends its trailing logs and profile events
                                                   /// after the query log entry too.
    HTTPContinueCallback http_continue_callback = {} /// If a non-empty callback is passed, it will be called after quota checks to send HTTP 100 Continue.
);

void executeQuery(
    ReadBuffer & istr,                  /// Where to read query from (and data for INSERT, if present).
    WriteBuffer & ostr,                 /// Where to write query output to.
    ContextMutablePtr context,          /// DB, tables, data types, storage engines, functions, aggregate functions...
    SetResultDetailsFunc set_result_details, /// If a non-empty callback is passed, it will be called with the query id, the content-type, the format, and the timezone, as well as additional headers.
    QueryFlags flags = {},
    const std::optional<FormatSettings> & output_format_settings = std::nullopt, /// Format settings for output format, will be calculated from the context if not set.
    HandleExceptionInOutputFormatFunc handle_exception_in_output_format = {}, /// If a non-empty callback is passed, it will be called on exception with created output format.
    QueryFinishCallback query_finish_callback = {}, /// Use it to do everything you need to before the QueryFinish entry will be dumped to query_log.
                                                    /// NOTE: It will not be called in case of exception (i.e. ExceptionWhileProcessing).
                                                    /// NOTE: For a framed response (`framing_output_format`) it is instead called after the QueryFinish
                                                    /// entry: the stream must include the trailing `log` / `profile_events` packets emitted by the
                                                    /// query-finish logging and end with the final `progress` packet, and closing the response stream
                                                    /// must come after that. Consequently the network-send counters of the response tail (and, when the
                                                    /// response is buffered, of the delayed-results push) are not part of the QueryFinish snapshot -
                                                    /// the same semantics as the native protocol, which sends its trailing logs and profile events
                                                    /// after the query log entry too.
    HTTPContinueCallback http_continue_callback = {} /// If a non-empty callback is passed, it will be called after quota checks to send HTTP 100 Continue.
);


/// More low-level function for server-to-server interaction.
/// Prepares a query for execution but doesn't execute it.
/// Returns a pair of parsed query and BlockIO which, when used, will result in query execution.
/// This means that the caller can to the extent control the query execution pipeline.
///
/// To execute:
/// * if present, write INSERT data into BlockIO::out
/// * then read the results from BlockIO::in.
///
/// If the query doesn't involve data insertion or returning of results, out and in respectively
/// will be equal to nullptr.
///
/// Correctly formatting the results (according to INTO OUTFILE and FORMAT sections)
/// must be done separately.
std::pair<ASTPtr, BlockIO> executeQuery(
    std::string_view query, /// Query text without INSERT data. The latter must be written to BlockIO::out.
    ContextMutablePtr context,       /// DB, tables, data types, storage engines, functions, aggregate functions...
    QueryFlags flags = {},
    QueryProcessingStage::Enum stage = QueryProcessingStage::Complete,    /// To which stage the query must be executed.
    QueryResultDetails * result_details = nullptr    /// If not null, filled with the details of the result.
);

/// Schedules the query on the background query pool. The returned future becomes ready once the query
/// passes all the checks and starts its execution, or holds the exception thrown before that.
/// `rewritten_query_origin` is set when `query` is the result of a rewrite rule (see `RewrittenQueryOrigin`).
std::future<void> executeQueryInBackground(
    std::string_view query, ContextMutablePtr context, std::shared_ptr<const RewrittenQueryOrigin> rewritten_query_origin = nullptr);

/// Executes BlockIO returned from executeQuery(...)
/// if built pipeline does not require any input and does not produce any output.
void executeTrivialBlockIO(BlockIO & streams, ContextPtr context, bool with_interactive_cancel = false);

/// Finishes a query whose pipeline has already been fully executed: releases the query slot early,
/// runs query_finish_callback (used to flush the HTTP response), and then calls io.onFinish()
/// which records QueryFinish and releases the memory reservation.
/// If the callback throws, its exception is rethrown after io.onFinish().
void finishExecutedQuery(BlockIO & io, const QueryFinishCallback & query_finish_callback);

/// Rewrites `allow_experimental_analyzer = 0` (`enable_analyzer = 0`) to `1` in every SETTINGS clause
/// and `SET` query anywhere in the AST. The setting is obsolete and frozen at `1`; a disabling value is
/// accepted for backward compatibility and replaced by the only supported one, so that it is neither
/// applied to a subquery context nor stored in the definition of a view. Applied to every query at the
/// start of processing; also used for generated queries that bypass `executeQuery`, such as in the
/// `eval` table function.
void normalizeAnalyzerSettings(ASTPtr ast);

/// Parses the query only to produce text with secrets hidden; returns an empty string if the query does not parse.
String formatQueryForLogging(const String & query, const Settings & settings);

/// `log_comment` for logging, masked as the query text that sets it, before it is cut to `max_query_size`.
String logCommentForLogging(const Settings & settings);

/// Prepares a QueryLogElement and, if enabled, logs it to system.query_log
QueryLogElement logQueryStart(
    const std::chrono::time_point<std::chrono::system_clock> & query_start_time,
    const ContextMutablePtr & context,
    const String & query_for_logging,
    UInt64 normalized_query_hash,
    const ASTPtr & query_ast,
    const QueryPipeline & pipeline,
    const IInterpreter * interpreter,
    bool internal,
    bool log_as_internal,
    const String & query_database,
    const String & query_table,
    bool async_insert,
    const std::vector<String> & applied_rewrite_rules,
    /// The AST to use for the `formatted_query` column. Defaults to `query_ast`. When a rewrite
    /// rule changed the query, pass the original (pre-rewrite) AST so `formatted_query` matches
    /// the original `query` column and does not expose secrets from the result template.
    const ASTPtr & ast_for_formatted_query = {},
    bool * added_to_query_log = nullptr);

/// If `added_to_query_log` is set, it is set to true when the element is added to `system.query_log`, and the element keeps
/// its `profile_counters`, so that the caller can take the element as it was logged.
void logQueryFinish(
    QueryLogElement & elem,
    const ContextMutablePtr & context,
    const ASTPtr & query_ast,
    QueryPipeline && query_pipeline,
    bool pulling_pipeline,
    std::shared_ptr<OpenTelemetry::SpanHolder> query_span,
    QueryResultCacheUsage query_result_cache_usage,
    bool internal,
    bool log_as_internal,
    bool * added_to_query_log = nullptr);

void logQueryException(
    QueryLogElement & elem,
    const ContextMutablePtr & context,
    const Stopwatch & start_watch,
    const ASTPtr & query_ast,
    std::shared_ptr<OpenTelemetry::SpanHolder> query_span,
    bool internal,
    bool log_as_internal,
    bool log_error,
    bool charge_quota_profile_events = true,
    bool * added_to_query_log = nullptr);

void logExceptionBeforeStart(
    const String & query_for_logging,
    UInt64 normalized_query_hash,
    ContextPtr context,
    ASTPtr ast,
    const std::shared_ptr<OpenTelemetry::SpanHolder> & query_span,
    UInt64 elapsed_milliseconds,
    bool internal,
    bool log_as_internal,
    const std::vector<String> & applied_rewrite_rules,
    /// The AST to use for the `formatted_query` column. Defaults to `ast`. When a rewrite rule
    /// changed the query, pass the original (pre-rewrite) AST so `formatted_query` matches the
    /// original `query` column and does not expose secrets from the result template.
    const ASTPtr & ast_for_formatted_query = {},
    bool charge_quota = true);

/// Returns the global AST fuzzer instance with a lock held.
std::pair<std::shared_ptr<QueryFuzzer>, std::unique_lock<std::mutex>> getGlobalASTFuzzer();
}
