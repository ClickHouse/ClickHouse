#include <Core/ProtocolDefines.h>
#include "config.h"

#include <Client/ClientBase.h>
#include <Client/ClientBaseHelpers.h>
#include <Client/ClientSlashCommands.h>
#include <Client/InternalTextLogs.h>
#include <Client/LineReader.h>
#include <Client/TerminalKeystrokeInterceptor.h>
#include <Client/TerminalMarkdownRenderer.h>
#include <Client/TestHint.h>
#include <Client/TestTags.h>
#include <Core/SortDescription.h>
#include <Core/UUID.h>
#include <Interpreters/sortBlock.h>
#include <boost/algorithm/string/predicate.hpp>
#include <fmt/format.h>
#include <cstdio>

#if USE_CLIENT_AI
#include <Client/AI/AISQLGenerator.h>
#include <Client/AI/AIClientFactory.h>
#include <Client/AI/AIConfiguration.h>
#endif

#include <Core/Block.h>
#include <Core/Protocol.h>
#include <Core/Settings.h>
#include <Common/Config/ConfigHelper.h>
#include <Common/DateLUT.h>
#include <Common/MemoryTracker.h>
#include <Common/formatReadable.h>
#include <Common/scope_guard_safe.h>
#include <Common/Exception.h>
#include <Common/ErrnoException.h>
#include <Common/ErrorCodes.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>
#include <Common/TerminalSize.h>
#include <Common/StringUtils.h>
#include <Common/filesystemHelpers.h>
#include <Common/NetException.h>
#include <Common/quoteString.h>
#include <Common/SignalHandlers.h>
#include <Common/tryGetFileNameByFileDescriptor.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Formats/FormatFactory.h>

#include <Parsers/parseQuery.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/ASTFromJSON.h>
#include <Parsers/IAST.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTCreateSQLFunctionQuery.h>
#include <Parsers/ASTCreateWasmFunctionQuery.h>
#include <Parsers/Access/ASTCreateUserQuery.h>
#include <Parsers/ASTDropQuery.h>
#include <Parsers/ASTExplainQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTUseQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTQueryWithOutput.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/Kusto/parseKQLQuery.h>
#include <Parsers/PRQL/ParserPRQLQuery.h>
#include <Parsers/Polyglot/ParserPolyglotQuery.h>
#include <Parsers/Trino/ParserTrinoQuery.h>
#include <Parsers/Prometheus/ParserPrometheusQuery.h>
#include <Parsers/LogsQL/LogsQLLexer.h>
#include <Parsers/LogsQL/ParserLogsQLQuery.h>
#include <Parsers/LogsQL/parseLogsQLQuery.h>

#include <IO/Ask.h>
#include <IO/CompressionMethod.h>
#include <IO/ForkWriteBuffer.h>
#include <IO/Operators.h>
#include <IO/ReadHelpers.h>
#include <IO/SharedThreadPools.h>
#include <IO/WriteBufferDecorator.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteBufferFromFileDescriptor.h>
#include <IO/WriteBufferFromOStream.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/InterpreterSetQuery.h>
#include <Interpreters/ProfileEventsExt.h>
#include <Interpreters/ReplaceQueryParameterVisitor.h>
#include <Interpreters/processColumnTransformers.h>
#include <Processors/Executors/PullingAsyncPipelineExecutor.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Formats/Impl/NullFormat.h>
#include <Processors/Formats/Impl/ValuesBlockInputFormat.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/Transforms/AddingDefaultsTransform.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageFile.h>

#include <Access/AccessControl.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/SelectQueryInfo.h>
#include <TableFunctions/ITableFunction.h>

#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <filesystem>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <csignal>
#include <poll.h>
#include <boost/algorithm/string/case_conv.hpp>
#include <boost/algorithm/string/replace.hpp>
#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string.hpp>

#include <Common/config_version.h>
#include <Common/XDGBaseDirectories.h>
#include <base/find_symbols.h>
#include <base/sleep.h>


namespace fs = std::filesystem;
using namespace std::literals;

#if USE_FUZZING_MODE
int clickhouseMain(int argc_, char ** argv_);
#endif

namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_settings_after_format_in_insert;
    extern const SettingsBool async_insert;
    extern const SettingsBool send_table_structure_on_insert_with_inline_data;
    extern const SettingsDialect dialect;
    extern const SettingsString format;
    extern const SettingsString output_format;
    extern const SettingsString input_format;
    extern const SettingsString default_format;
    extern const SettingsNonZeroUInt64 max_block_size;
    extern const SettingsNonZeroUInt64 max_insert_block_size;
    extern const SettingsUInt64 max_insert_block_size_bytes;
    extern const SettingsMaxThreads max_generic_compression_threads;
    extern const SettingsUInt64 min_insert_block_size_rows;
    extern const SettingsUInt64 min_insert_block_size_bytes;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_query_size;
    extern const SettingsUInt64 output_format_pretty_max_rows;
    extern const SettingsUInt64 output_format_pretty_max_value_width;
    extern const SettingsString output_format_pretty_grid_charset;
    extern const SettingsBool partial_result_on_first_cancel;
    extern const SettingsBool throw_if_no_data_to_insert;
    extern const SettingsBool implicit_select;
    extern const SettingsBool apply_settings_from_server;
    extern const SettingsBool enable_polyglot_dialect;
    extern const SettingsBool enable_trino_dialect;
    extern const SettingsBool enable_json_ast_dialect;
    extern const SettingsUInt64 max_ast_depth;
    extern const SettingsUInt64 max_ast_elements;
    extern const SettingsString polyglot_dialect;
    extern const SettingsBool enable_logsql_dialect;
    extern const SettingsString logsql_database;
    extern const SettingsString logsql_table;
    extern const SettingsString logsql_time_column;
    extern const SettingsString logsql_message_column;
    extern const SettingsString promql_database;
    extern const SettingsString promql_table;
    extern const SettingsDoubleAuto promql_evaluation_time;
    extern const SettingsBool into_outfile_create_parent_directories;
    extern const SettingsBool ignore_format_null_for_explain;
    extern const SettingsSnappyMode snappy_mode;
    extern const SettingsBool use_client_time_zone;
    extern const SettingsTimezone session_timezone;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int SYNTAX_ERROR;
    extern const int DEADLOCK_AVOIDED;
    extern const int CLIENT_OUTPUT_FORMAT_SPECIFIED;
    extern const int UNKNOWN_PACKET_FROM_SERVER;
    extern const int NO_DATA_TO_INSERT;
    extern const int UNEXPECTED_PACKET_FROM_SERVER;
    extern const int INVALID_USAGE_OF_INPUT;
    extern const int CANNOT_SET_SIGNAL_HANDLER;
    extern const int LOGICAL_ERROR;
    extern const int CANNOT_OPEN_FILE;
    extern const int FILE_ALREADY_EXISTS;
    extern const int USER_SESSION_LIMIT_EXCEEDED;
    extern const int NOT_IMPLEMENTED;
    extern const int CANNOT_READ_FROM_FILE_DESCRIPTOR;
    extern const int CANNOT_POLL;
    extern const int USER_EXPIRED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int CANNOT_WRITE_TO_FILE;
    extern const int CANNOT_CREATE_DIRECTORY;
    extern const int TIMEOUT_EXCEEDED;
    extern const int FILE_DOESNT_EXIST;
    extern const int QUERY_WAS_CANCELLED;
    extern const int CANNOT_APPEND_TO_FILE;
}

}

namespace ProfileEvents
{
    extern const Event UserTimeMicroseconds;
    extern const Event SystemTimeMicroseconds;
    extern const Event ThrottlerSleepMicroseconds;
    extern const Event SchedulerIOReadWaitMicroseconds;
    extern const Event SchedulerIOWriteWaitMicroseconds;
    extern const Event OSReadBytes;
    extern const Event OSWriteBytes;
    extern const Event ReadBufferFromS3Bytes;
    extern const Event WriteBufferFromS3Bytes;
    extern const Event ReadBufferFromAzureBytes;
    extern const Event WriteBufferFromAzureBytes;
    extern const Event ReadWriteBufferFromHTTPBytes;
    extern const Event WriteBufferFromHTTPBytes;
    extern const Event NetworkSendBytes;
    extern const Event NetworkReceiveBytes;
    extern const Event StreamingExchangeSendBytes;
    extern const Event StreamingExchangeReceiveBytes;
}

namespace
{

constexpr UInt64 THREAD_GROUP_ID = 0;

/// The console output of the client. If the reader of the output goes away, as `head` does in
/// `clickhouse-local -q '...' | head -1`, the write fails with `EPIPE` (`SIGPIPE` is blocked).
/// The buffer remembers that, so the client can stop quietly, like `cat` and other tools do.
/// It is done here and not in `WriteBufferFromFileDescriptor`, because only the client's own
/// stdout is special: a broken pipe anywhere else (e.g. a pipe to a child process) is an error.
class WriteBufferToStdout : public DB::WriteBufferFromFileDescriptor
{
public:
    WriteBufferToStdout(int fd_, std::atomic<bool> & stdout_is_broken_)
        : DB::WriteBufferFromFileDescriptor(fd_)
        , stdout_is_broken(stdout_is_broken_)
    {
    }

private:
    std::atomic<bool> & stdout_is_broken;

    void nextImpl() override
    {
        try
        {
            DB::WriteBufferFromFileDescriptor::nextImpl();
        }
        catch (const DB::ErrnoException & e)
        {
            if (e.getErrno() == EPIPE)
                stdout_is_broken = true;
            throw;
        }
    }
};

/// Returns true if any `ASTTableExpression` in the query tree carries a `STREAM` modifier.
bool hasStreamingTableExpression(const DB::IAST & ast)
{
    if (const auto * table_expression = ast.as<DB::ASTTableExpression>())
        if (table_expression->stream_settings)
            return true;

    for (const auto & child : ast.children)
        if (hasStreamingTableExpression(*child))
            return true;

    return false;
}

void cleanupTempFile(const DB::ASTPtr & parsed_query, const String & tmp_file)
{
    if (const auto * query_with_output = dynamic_cast<const DB::ASTQueryWithOutput *>(parsed_query.get()))
    {
        if (query_with_output->isOutfileTruncate() && query_with_output->out_file)
        {
            if (fs::exists(tmp_file))
                fs::remove(tmp_file);
        }
    }
}

/// Whether the argument of the interactive `\d` command is the name of a table, as in `\d hits`,
/// rather than a continuation of the `SHOW TABLES` query that a bare `\d` expands to, as in
/// `\d FROM system` or `\d NOT LIKE 'hits%'`. A table named after one of these clauses has to be
/// quoted, which is also what tells it apart from the clause.
bool isTableNameArgument(std::string_view argument)
{
    static constexpr auto show_tables_clauses = std::to_array<std::string_view>(
        {"FROM", "IN", "NOT", "LIKE", "ILIKE", "WHERE", "LIMIT", "INTO", "FORMAT", "SETTINGS", "PARALLEL"});

    while (!argument.empty() && isWhitespaceASCII(argument.front()))
        argument.remove_prefix(1);

    /// An unquoted name begins an identifier, a quoted one starts with a backtick or a double
    /// quote. Anything else is not a name: no argument at all, or the `;` of a bare command.
    if (argument.empty()
        || !(isValidIdentifierBegin(argument.front()) || argument.front() == '`' || argument.front() == '"'))
        return false;

    const std::string_view first_word(argument.begin(), std::ranges::find_if(argument, isWhitespaceASCII));

    return std::ranges::none_of(show_tables_clauses, [&](std::string_view clause) { return boost::iequals(first_word, clause); });
}

/// The failed query printed next to its error hides secrets, as `system.query_log` does. The inline data of an
/// INSERT is outside the AST, so its secrets can't be hidden: it is left out.
String queryTextForErrorMessage(std::string_view query, const DB::ASTPtr & parsed_query)
{
    if (parsed_query && (parsed_query->hasSecretParts() || DB::getInsertData(parsed_query)))
        return parsed_query->formatForErrorMessage();
    return String(query);
}

void performAtomicRename(const DB::ASTPtr & parsed_query, const String & out_file)
{
    if (const auto * query_with_output = dynamic_cast<const DB::ASTQueryWithOutput *>(parsed_query.get()))
    {
        if (query_with_output->isOutfileTruncate() && query_with_output->out_file)
        {
            const auto & tmp_file_node = query_with_output->out_file->as<DB::ASTLiteral &>();
            String tmp_file = tmp_file_node.value.safeGet<std::string>();

            try
            {
                fs::rename(tmp_file, out_file);
            }
            catch (const fs::filesystem_error & e)
            {
                /// Clean up temporary file
                if (fs::exists(tmp_file))
                    fs::remove(tmp_file);

                throw DB::Exception(DB::ErrorCodes::CANNOT_WRITE_TO_FILE,
                    "Cannot rename temporary file {} to {}: {}",
                    tmp_file, out_file, e.what());
            }
        }
    }
}

}

namespace DB
{

class ClientEmbedded;

ProgressOption toProgressOption(std::string progress)
{
    boost::to_upper(progress);

    if (progress == "OFF" || progress == "FALSE" || progress == "0" || progress == "NO")
        return ProgressOption::OFF;
    if (progress == "TTY" || progress == "ON" || progress == "TRUE" || progress == "1" || progress == "YES")
        return ProgressOption::TTY;
    if (progress == "ERR")
        return ProgressOption::ERR;
    if (progress == "DEFAULT")
        return ProgressOption::DEFAULT;

    throw boost::program_options::validation_error(boost::program_options::validation_error::invalid_option_value);
}

std::istream& operator>> (std::istream & in, ProgressOption & progress)
{
    std::string token;
    in >> token;
    progress = toProgressOption(token);
    return in;
}

/// Validate the `print-memory-to-stderr` mode. The same values are accepted for the `--memory-usage`
/// CLI option and for the `<print-memory-to-stderr>` client config key, so both paths validate here
/// (an empty value means the feature is off). Without this a typo in the config file would silently
/// disable memory reporting instead of throwing, unlike `--memory-usage=unknown`.
static void assertMemoryUsageMode(const std::string & mode)
{
    if (!mode.empty() && mode != "none" && mode != "default" && mode != "readable")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown memory-usage mode: {}", mode);
}

static void incrementProfileEventsBlock(Block & dst, const Block & src)
{
    if (dst.empty())
    {
        dst = src.cloneEmpty();
    }

    assertBlocksHaveEqualStructure(src, dst, "ProfileEvents");

    std::unordered_map<String, size_t> name_pos;
    for (size_t i = 0; i < dst.columns(); ++i)
        name_pos[dst.getByPosition(i).name] = i;

    size_t dst_rows = dst.rows();
    MutableColumns mutable_columns = dst.mutateColumns();

    auto & dst_column_host_name = typeid_cast<ColumnString &>(*mutable_columns[name_pos["host_name"]]);
    auto & dst_array_current_time = typeid_cast<ColumnUInt32 &>(*mutable_columns[name_pos["current_time"]]).getData();
    auto & dst_array_type = typeid_cast<ColumnInt8 &>(*mutable_columns[name_pos["type"]]).getData();
    auto & dst_column_name = typeid_cast<ColumnString &>(*mutable_columns[name_pos["name"]]);
    auto & dst_array_value = typeid_cast<ColumnInt64 &>(*mutable_columns[name_pos["value"]]).getData();

    const auto & src_column_host_name = typeid_cast<const ColumnString &>(*src.getByName("host_name").column);
    const auto & src_array_current_time = typeid_cast<const ColumnUInt32 &>(*src.getByName("current_time").column).getData();
    const auto & src_array_thread_id = typeid_cast<const ColumnUInt64 &>(*src.getByName("thread_id").column).getData();
    const auto & src_column_name = typeid_cast<const ColumnString &>(*src.getByName("name").column);
    const auto & src_array_value = typeid_cast<const ColumnInt64 &>(*src.getByName("value").column).getData();

    struct Id
    {
        std::string_view name;
        std::string_view host_name;

        bool operator<(const Id & rhs) const
        {
            return std::tie(name, host_name)
                 < std::tie(rhs.name, rhs.host_name);
        }
    };
    std::map<Id, UInt64> rows_by_name;

    for (size_t src_row = 0; src_row < src.rows(); ++src_row)
    {
        /// Filter out threads stats, use stats from thread group
        /// Exactly stats from thread group is stored to the table system.query_log
        /// The stats from threads are less useful.
        /// They take more records, they need to be combined,
        /// there even could be several records from one thread.
        /// Server doesn't send it any more to the clients, so this code left for compatible
        auto thread_id = src_array_thread_id[src_row];
        if (thread_id != THREAD_GROUP_ID)
            continue;

        Id id{
            src_column_name.getDataAt(src_row),
            src_column_host_name.getDataAt(src_row),
        };
        rows_by_name[id] = src_row;
    }

    /// Merge src into dst.
    for (size_t dst_row = 0; dst_row < dst_rows; ++dst_row)
    {
        Id id{
            dst_column_name.getDataAt(dst_row),
            dst_column_host_name.getDataAt(dst_row),
        };

        if (auto it = rows_by_name.find(id); it != rows_by_name.end())
        {
            size_t src_row = it->second;

            dst_array_current_time[dst_row] = src_array_current_time[src_row];

            switch (static_cast<ProfileEvents::Type>(dst_array_type[dst_row]))
            {
                case ProfileEvents::Type::INCREMENT:
                    dst_array_value[dst_row] += src_array_value[src_row];
                    break;
                case ProfileEvents::Type::GAUGE:
                    dst_array_value[dst_row] = src_array_value[src_row];
                    break;
            }

            rows_by_name.erase(it);
        }
    }

    /// Copy rows from src that dst does not contain.
    for (const auto & [id, pos] : rows_by_name)
    {
        for (size_t col = 0; col < src.columns(); ++col)
        {
            mutable_columns[col]->insert((*src.getByPosition(col).column)[pos]);
        }
    }

    dst.setColumns(std::move(mutable_columns));
}

/// To cancel the query on local format error.
class LocalFormatError : public Exception
{
public:
    using Exception::Exception;

    LocalFormatError * clone() const override { return new LocalFormatError(*this); }
    void rethrow() const override { throw *this; } /// NOLINT(bugprone-exception-copy-constructor-throws,cert-err60-cpp)
};

/// Wrapper for write buffer to execute callback before flush.
/// Used to prevent progress flickering.
/// The nested buffer is treated as a borrowed reference: this wrapper
/// neither finalizes nor cancels it, because the nested buffer (e.g. the client's
/// persistent `std_out`) is shared and reused across queries.
class FlushCallbackWriteBuffer : public WriteBufferWithOwnMemoryDecorator
{
public:
    template <typename WriteBufferT>
    FlushCallbackWriteBuffer(WriteBufferT && out_, std::function<void()> on_flush_callback_)
        : WriteBufferWithOwnMemoryDecorator(std::forward<WriteBufferT>(out_))
        , on_flush_callback(std::move(on_flush_callback_))
    {
    }

    void nextImpl() override
    {
        if (on_flush_callback)
            on_flush_callback();

        if (out->isCanceled())
            return;

        out->write(working_buffer.begin(), offset());
        /// Propagate the explicit flush to the nested buffer so that small result blocks
        /// are streamed to the underlying sink immediately instead of waiting for the
        /// nested buffer to fill up.
        out->next();
    }

    void finalizeImpl() override { next(); }

    /// Do not propagate cancellation to the nested buffer.
    void cancelImpl() noexcept override {}

private:
    std::function<void()> on_flush_callback;
};

/// Sets the flag when the buffer is canceled, e.g. on a write error. Unlike `isCanceled`, the flag can be read
/// while a background formatting thread may still write into the buffer.
template <typename Base>
class CancellationReportingWriteBuffer : public Base
{
public:
    template <typename... Args>
    explicit CancellationReportingWriteBuffer(std::atomic<bool> & canceled_flag_, Args &&... args)
        : Base(std::forward<Args>(args)...), canceled_flag(canceled_flag_)
    {
    }

private:
    void cancelImpl() noexcept override
    {
        canceled_flag.store(true);
        Base::cancelImpl();
    }

    std::atomic<bool> & canceled_flag;
};

ClientBase::~ClientBase() = default;

ClientBase::ClientBase(
    int in_fd_,
    int out_fd_,
    int err_fd_,
    std::istream & input_stream_,
    std::ostream & output_stream_,
    std::ostream & error_stream_
)
    : stdin_fd(in_fd_)
    , stdout_fd(out_fd_)
    , stderr_fd(err_fd_)
    , cmd_settings(std::make_unique<Settings>())
    , cmd_merge_tree_settings(std::make_unique<MergeTreeSettings>())
    , std_in(std::make_unique<ReadBufferFromFileDescriptor>(in_fd_))
    , std_out(std::make_unique<AutoCanceledWriteBuffer<WriteBufferToStdout>>(out_fd_, stdout_is_broken))
    , progress_indication(in_fd_, err_fd_)
    , progress_table(in_fd_, err_fd_)
    , input_stream(input_stream_)
    , output_stream(output_stream_)
    , error_stream(error_stream_)
{
    stdin_is_a_tty = isatty(in_fd_);
    stdout_is_a_tty = isatty(out_fd_);
    stderr_is_a_tty = isatty(err_fd_);
    terminal_width = getTerminalWidth(in_fd_, err_fd_);
}

ASTPtr ClientBase::parseQuery(const char *& pos, const char * end, const Settings & settings, bool allow_multi_statements, const char * raw_query_begin)
{
    std::unique_ptr<IParserBase> parser;
    ASTPtr res;

    size_t max_length = 0;

    if (!allow_multi_statements)
        max_length = settings[Setting::max_query_size];

    const Dialect dialect = settings[Setting::dialect];
    /// The Trino parser handles every `SET` form itself (including `SET SESSION` and `SET ROLE`),
    /// and the LogsQL parser has its own `SET` escape that keeps word filters such as `set error`,
    /// so they do not take the escape.
    const bool is_set_escape = dialect != Dialect::clickhouse && dialect != Dialect::trino && dialect != Dialect::logsql
        && isClickHouseJSONSetEscape(
            pos, end, settings[Setting::max_query_size], settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);

    /// A plain `SET` query is an escape hatch from every non-ClickHouse dialect. Parse it
    /// with `ParserQuery` so users can switch back to another dialect.
    if (dialect == Dialect::clickhouse_json && !is_set_escape)
    {
        if (!settings[Setting::enable_json_ast_dialect])
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Support for clickhouse_json dialect is disabled "
                "(turn on setting 'enable_json_ast_dialect')");

        if (max_length != 0 && static_cast<size_t>(end - pos) > max_length)
            throw Exception(ErrorCodes::SYNTAX_ERROR,
                "Max query size exceeded (can be increased with the `max_query_size` setting)");

        try
        {
            /// In multiquery mode `end` points to the end of the whole script, not the end of
            /// the current statement, so we must not feed the entire remainder to the JSON parser
            /// (it would choke on the trailing `;` and subsequent statements with "excess input").
            /// Scan for exactly one balanced top-level JSON object starting at `pos`, parse only
            /// that substring, and advance `pos` to just past it so the usual `;` handling and the
            /// following statements are processed normally.
            const char * json_end = end;
            if (allow_multi_statements)
            {
                const char * p = pos;

                /// Bound every byte we walk before the per-statement size guard (which only runs once
                /// `json_end` is known in multiquery mode) by `max_query_size`, starting with the
                /// leading-whitespace skip: an input that is a huge run of whitespace before the JSON
                /// would otherwise be walked in full here.
                const size_t scan_max_query_size = settings[Setting::max_query_size];

                /// Skip leading whitespace before the JSON value.
                while (p < end && isWhitespaceASCII(*p))
                {
                    if (scan_max_query_size != 0 && static_cast<size_t>(p - pos) > scan_max_query_size)
                        throw Exception(ErrorCodes::SYNTAX_ERROR,
                            "Max query size exceeded (can be increased with the `max_query_size` setting)");
                    ++p;
                }

                if (p < end && *p == '{')
                {
                    size_t depth = 0;
                    bool in_string = false;
                    bool escaped = false;
                    const char * q = p;
                    /// Bound the JSON-object scan by `max_query_size` too, for the same reason.
                    for (; q < end; ++q)
                    {
                        if (scan_max_query_size != 0 && static_cast<size_t>(q - p) > scan_max_query_size)
                            throw Exception(ErrorCodes::SYNTAX_ERROR,
                                "Max query size exceeded (can be increased with the `max_query_size` setting)");
                        const char c = *q;
                        if (in_string)
                        {
                            if (escaped)
                                escaped = false;
                            else if (c == '\\')
                                escaped = true;
                            else if (c == '"')
                                in_string = false;
                        }
                        else if (c == '"')
                        {
                            in_string = true;
                        }
                        else if (c == '{')
                        {
                            ++depth;
                        }
                        else if (c == '}')
                        {
                            --depth;
                            if (depth == 0)
                            {
                                ++q;
                                break;
                            }
                        }
                    }

                    if (depth == 0)
                    {
                        json_end = q;

                        /// Require the next significant token after the balanced JSON object to be a
                        /// statement delimiter (`;`) or the end of input. Without this, multiquery
                        /// input like `<json ast> garbage;` would deserialize and send the JSON prefix
                        /// and only fail on `garbage` in the next iteration, whereas the SQL path
                        /// rejects the same shape as excessive input before executing the prefix.
                        Tokens after_json_tokens(json_end, end, settings[Setting::max_query_size]);
                        IParser::Pos after_json_iterator(
                            after_json_tokens,
                            static_cast<uint32_t>(settings[Setting::max_parser_depth]),
                            static_cast<uint32_t>(settings[Setting::max_parser_backtracks]));
                        /// Require the next significant token to be `;` or end of input. Compare the
                        /// token type directly rather than via `isValid()`, which is false for both
                        /// `EndOfStream` and lexer-error tokens — so a trailing invalid token (e.g.
                        /// `<json ast> #`) would otherwise slip through and execute the prefix.
                        if (after_json_iterator->type != TokenType::Semicolon
                            && after_json_iterator->type != TokenType::EndOfStream)
                            throw Exception(ErrorCodes::SYNTAX_ERROR,
                                "Excessive input after the JSON AST object: expected end of query or ';' "
                                "during clickhouse_json deserialization");
                    }
                }
            }
            else
            {
                /// Single-statement mode: the balanced-object scanner above does not run, so a trailing
                /// `;` delimiter would otherwise reach `Poco::JSON::Parser` and be rejected as excess
                /// input. Strip one optional trailing `;` (and surrounding whitespace) before parsing,
                /// mirroring the SQL path and the server `executeQuery` clickhouse_json branch.
                while (json_end > pos && isWhitespaceASCII(json_end[-1]))
                    --json_end;
                if (json_end > pos && json_end[-1] == ';')
                {
                    --json_end;
                    while (json_end > pos && isWhitespaceASCII(json_end[-1]))
                        --json_end;
                }
            }

            /// In multiquery mode `max_length` is 0 above, so the early guard is skipped even
            /// though this branch scans and deserializes the JSON client-side. Enforce
            /// `max_query_size` against the actual JSON slice now that its end is known, so the
            /// JSON path matches the single-statement, server, and `clickhouse-local` paths.
            if (const size_t max_query_size = settings[Setting::max_query_size];
                max_query_size != 0 && static_cast<size_t>(json_end - pos) > max_query_size)
                throw Exception(ErrorCodes::SYNTAX_ERROR,
                    "Max query size exceeded (can be increased with the `max_query_size` setting)");

            res = IAST::createFromJSON(String(pos, json_end),
                settings[Setting::max_ast_depth],
                settings[Setting::max_ast_elements]);

            /// `createFromJSON` enforces depth/element limits via counters during construction,
            /// but some `readJSON` implementations build extra AST nodes (e.g. `ASTIdentifier`
            /// children from strings) that bypass those counters. Re-check the assembled AST,
            /// mirroring the server path (`checkASTSizeLimits` in `executeQuery`).
            if (settings[Setting::max_ast_depth])
                res->checkDepth(settings[Setting::max_ast_depth]);
            if (settings[Setting::max_ast_elements])
                res->checkSize(settings[Setting::max_ast_elements]);

            pos = json_end;
        }
        catch (const Exception & e)
        {
            if (is_interactive || ignore_error)
            {
                error_stream << "Exception on client:" << std::endl << getExceptionMessage(e, print_stack_trace, true) << std::endl << std::endl;
                client_exception.reset(e.clone());
                return nullptr;
            }
            throw;
        }
    }
    else if (dialect == Dialect::kusto && !is_set_escape)
    {
        /// KQL is lexically a different language, so it does not go through the SQL
        /// tokenizer at all. Any failure is thrown; the interactive path below already
        /// reports a thrown exception the same way it reports a returned message.
        /// A plain `SET` query is still parsed with `ParserQuery` below, as in every other dialect.
        res = parseKQLQuery(
            pos, end, allow_multi_statements, max_length, settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);
    }
    else
    {
        if (is_set_escape)
            parser = std::make_unique<ParserQuery>(end, settings[Setting::allow_settings_after_format_in_insert], settings[Setting::implicit_select]);
        else if (dialect == Dialect::prql)
            parser = std::make_unique<ParserPRQLQuery>(max_length, settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);
        else if (dialect == Dialect::promql)
            parser = std::make_unique<ParserPrometheusQuery>(settings[Setting::promql_database], settings[Setting::promql_table], Field{settings[Setting::promql_evaluation_time]});
        else if (dialect == Dialect::polyglot)
            parser = std::make_unique<ParserPolyglotQuery>(max_length, settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks], settings[Setting::polyglot_dialect], end, settings[Setting::enable_polyglot_dialect]);
        else if (dialect == Dialect::logsql)
            parser = std::make_unique<ParserLogsQLQuery>(
                settings[Setting::logsql_database], settings[Setting::logsql_table],
                settings[Setting::logsql_time_column], settings[Setting::logsql_message_column],
                raw_query_begin ? raw_query_begin : pos, end, settings[Setting::enable_logsql_dialect], settings[Setting::max_parser_depth],
                settings[Setting::max_query_size]);
        else if (dialect == Dialect::trino)
            parser = std::make_unique<ParserTrinoQuery>(max_length, settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks], end, settings[Setting::enable_trino_dialect], settings[Setting::allow_settings_after_format_in_insert], settings[Setting::implicit_select]);
        else
            parser = std::make_unique<ParserQuery>(end, settings[Setting::allow_settings_after_format_in_insert], settings[Setting::implicit_select]);

        if (is_interactive || ignore_error)
        {
            String message;
            try
            {
                if (dialect == Dialect::logsql)
                    res = tryParseLogsQLQuery(*parser, pos, end, message, nullptr, allow_multi_statements, max_length, settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);
                else
                    res = tryParseQuery(*parser, pos, end, message, true, "", allow_multi_statements, max_length, settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks], true);
            }
            catch (const Exception & e)
            {
                error_stream << "Exception on client:" << std::endl << getExceptionMessage(e, print_stack_trace, true) << std::endl << std::endl;
                client_exception.reset(e.clone());
                return nullptr;
            }

            if (!res)
            {
                error_stream << std::endl << message << std::endl << std::endl;
                return nullptr;
            }
        }
        else
        {
            if (dialect == Dialect::logsql)
                res = parseLogsQLQueryAndMovePosition(*parser, pos, end, allow_multi_statements, max_length, settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);
            else
                res = parseQueryAndMovePosition(*parser, pos, end, "", allow_multi_statements, max_length, settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);
        }
    }

    return res;
}


/// Consumes trailing semicolons and tries to consume the same-line trailing comment.
void ClientBase::adjustQueryEnd(
    const char *& this_query_end, const char * all_queries_end, uint32_t max_parser_depth, uint32_t max_parser_backtracks)
{
    // We have to skip the trailing semicolon that might be left
    // after VALUES parsing or just after a normal semicolon-terminated query.
    Tokens after_query_tokens(this_query_end, all_queries_end);
    IParser::Pos after_query_iterator(after_query_tokens, max_parser_depth, max_parser_backtracks);
    while (after_query_iterator.isValid() && after_query_iterator->type == TokenType::Semicolon)
    {
        this_query_end = after_query_iterator->end;
        ++after_query_iterator;
    }

    // Now we have to do some extra work to add the trailing
    // same-line comment to the query, but preserve the leading
    // comments of the next query. The trailing comment is important
    // because the test hints are usually written this way, e.g.:
    // select nonexistent_column; -- { serverError 12345 }.
    // The token iterator skips comments and whitespace, so we have
    // to find the newline in the string manually. If it's earlier
    // than the next significant token, it means that the text before
    // newline is some trailing whitespace or comment, and we should
    // add it to our query. There are also several special cases
    // that are described below.
    const auto * newline = find_first_symbols<'\n'>(this_query_end, all_queries_end);
    const char * next_query_begin = after_query_iterator->begin;

    // We include the entire line if the next query starts after
    // it. This is a generic case of trailing in-line comment.
    // The "equals" condition is for case of end of input (they both equal
    // all_queries_end);
    if (newline <= next_query_begin)
    {
        chassert(newline >= this_query_end);
        this_query_end = newline;
    }
    else
    {
        // Many queries on one line, can't do anything. By the way, this
        // syntax is probably going to work as expected:
        // select nonexistent /* { serverError 12345 } */; select 1
    }
}


/// Convert external tables to ExternalTableData and send them using the connection.
void ClientBase::sendExternalTables(ASTPtr parsed_query)
{
    const auto * select = parsed_query->as<ASTSelectWithUnionQuery>();
    bool has_external_data = !external_tables.empty() || !external_scalars.empty();
    if (!select && has_external_data)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "External tables could be sent only with select query");

    if (isEmbeeddedClient() && has_external_data)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "External tables are not allowed in embedded more");

    Scalars scalars;
    std::vector<ExternalTableDataPtr> tables;
    for (auto & table : external_tables)
        tables.emplace_back(table.getData(client_context));
    for (auto & table : external_scalars)
        scalars[table.name] = table.getScalar(client_context);

    if (!scalars.empty())
        connection->sendScalarsData(scalars);
    connection->sendExternalTablesData(tables);
}


void ClientBase::onData(Block & block, ASTPtr parsed_query)
{
    if (block.empty() || local_format_error_happened)
        return;

    processed_rows_from_blocks += block.rows();
    /// Even if all blocks are empty, we still need to initialize the output stream to write empty resultset.
    initOutputFormat(block, parsed_query);

    /// The header block containing zero rows was used to initialize
    /// output_format, do not output it.
    /// Also do not output too much data if we're fuzzing.
    if (block.rows() == 0 || (query_fuzzer_runs != 0 && processed_rows_from_blocks >= 100))
        return;

    try
    {
        output_format->write(materializeBlock(
            block,
            !output_format->supportsSpecialSerializationKinds()));
        written_first_block = true;
    }
    catch (const NetException &)
    {
        throw;
    }
    catch (const ErrnoException &)
    {
        throw;
    }
    catch (const Exception &)
    {
        //this is a bad catch. It catches too much cases unrelated to LocalFormatError
        /// Catch client errors like NO_ROW_DELIMITER
        local_format_error_happened = true;
        throw LocalFormatError(getCurrentExceptionMessageAndPattern(print_stack_trace), getCurrentExceptionCode());
    }

    /// Received data block is immediately displayed to the user.
    output_format->flush();

    /// Restore progress bar and progress table after data block - but not after a Ctrl+C, when a
    /// stuck terminal must not delay the cancellation drain; see `onProfileEvents`.
    const bool interrupted = cancelled || query_interrupt_handler.interruptedWhileRunning();
    if (need_render_progress && tty_buf && !interrupted)
    {
        std::unique_lock lock(tty_mutex);
        /// Route the carriage return through tty_buf (the bounded, cancellable progress path) instead
        /// of a plain blocking error_stream write: for an interactive SELECT ... INTO OUTFILE (without
        /// AND STDOUT) tty_buf is the same terminal, so a stuck terminal could otherwise hang the
        /// client here on the first Ctrl+C, before the responsive writeProgress() is even reached. See
        /// #22426.
        if (select_into_file && !select_into_file_and_stdout)
            writeChar('\r', *tty_buf);
        progress_indication.writeProgress(*tty_buf, lock);
    }
    if (need_render_progress_table && tty_buf && !interrupted)
    {
        std::unique_lock lock(tty_mutex);
        if (!need_render_progress && select_into_file && !select_into_file_and_stdout)
            writeChar('\r', *tty_buf);
        progress_table.writeTable(*tty_buf, lock, progress_table_toggle_on.load(), progress_table_toggle_enabled, false);
    }
}


void ClientBase::onLogData(Block & block)
{
    /// The log sink can be unavailable when its open was interrupted by a `Ctrl+C`; drop the
    /// diagnostics rather than the query - see `initLogsOutputStream`.
    if (!initLogsOutputStream())
        return;

    if (need_render_progress && tty_buf)
    {
        std::unique_lock lock(tty_mutex);
        progress_indication.clearProgressOutput(*tty_buf, lock);
    }
    if (need_render_progress_table && tty_buf)
    {
        std::unique_lock lock(tty_mutex);
        progress_table.clearTableOutput(*tty_buf, lock);
    }
    /// Logs can be unsorted, i.e. if they were combined from multiple servers (in case of distributed queries)
    {
        SortDescription desc;
        desc.push_back(SortColumnDescription("event_time"));
        desc.push_back(SortColumnDescription("event_time_microseconds"));
        sortBlock(block, desc, 0, IColumn::PermutationSortStability::Stable);
    }
    logs_out_stream->writeLogs(block);
    logs_out_stream->flush();
}


void ClientBase::onTotals(Block & block, ASTPtr parsed_query)
{
    if (local_format_error_happened)
        return;
    initOutputFormat(block, parsed_query);
    output_format->setTotals(materializeBlock(block, !output_format->supportsSpecialSerializationKinds()));
}


void ClientBase::onExtremes(Block & block, ASTPtr parsed_query)
{
    if (local_format_error_happened)
        return;
    initOutputFormat(block, parsed_query);
    output_format->setExtremes(materializeBlock(block, !output_format->supportsSpecialSerializationKinds()));
}


void ClientBase::onReceiveExceptionFromServer(std::unique_ptr<Exception> && e)
{
    have_error = true;
    connection_needs_resynchronization = true;
    server_exception = std::move(e);
    resetOutput();
}


void ClientBase::resynchronizeConnectionAfterError()
{
    connection_needs_resynchronization = false;
    if (!connection->checkConnected(connection_parameters.timeouts))
        connect();
}


void ClientBase::armResynchronizationAndSendQuery(std::function<void()> send_query)
{
    /// The query exchange starts here. If it does not complete cleanly, the protocol may be
    /// desynchronized, and a session that continues after the error has to resynchronize the
    /// connection with a round trip. The flag is cleared on the clean completion of the exchange
    /// (see `onEndOfStream` and the callers).
    connection_needs_resynchronization = true;
    try
    {
        send_query();
    }
    catch (...)
    {
        /// `sendQuery` can also fail during its local preflight - for example, on the validation
        /// of `network_compression_method` - before the first byte of the query packet has been
        /// written. Such a failure leaves the protocol in sync, and resynchronizing it with a
        /// round trip could time out on a slow server and silently reconnect away the session
        /// state. A failure after `Connection::sendQuery` has started writing always disconnects
        /// the connection (see the `SCOPE_EXIT` there), so a connection that is still alive
        /// means that nothing has been sent.
        if (connection->isConnected())
            connection_needs_resynchronization = false;
        throw;
    }
}


void ClientBase::onProfileInfo(const ProfileInfo & profile_info)
{
    if (profile_info.hasAppliedLimit() && output_format)
        output_format->setRowsBeforeLimit(profile_info.getRowsBeforeLimit());
    if (profile_info.hasAppliedAggregation() && output_format)
        output_format->setRowsBeforeAggregation(profile_info.getRowsBeforeAggregation());
}


namespace
{

/// Open a client output sink (the `INTO OUTFILE` target, an explicit `--server_logs_file`) in a way
/// that a `Ctrl+C` can interrupt.
///
/// A blocking special file - most notably a FIFO opened for writing while no reader is attached -
/// parks `open(O_WRONLY)` until a reader appears. Doing that inside the `WriteBufferFromFile`
/// constructor would happen before any cancellation hook can be installed on the resulting
/// descriptor, so the first `Ctrl+C` would appear to do nothing and the client would stay stuck.
///
/// Instead, open with `O_NONBLOCK`: for a reader-less FIFO that fails immediately with `ENXIO`,
/// which lets us wait for the sink in an interruptible loop rather than inside the kernel. The
/// waiting semantics of a blocking `open` are preserved (a FIFO target still waits for its reader),
/// only now the wait is abandoned as soon as the query is interrupted - already on the first signal,
/// even with `partial_result_on_first_cancel`. For every other target -
/// including a regular file - the very first `open` succeeds and the loop is not entered at all.
///
/// Returns -1 when the wait was abandoned because the query was interrupted. What that means is left
/// to the caller: for the primary `INTO OUTFILE` sink it is a cancellation, because there is nothing
/// to deliver into a sink that could not be opened; for an auxiliary sink such as `--server_logs_file`
/// it only means that this sink is unavailable, and the query itself must keep going - otherwise the
/// first signal of a `partial_result_on_first_cancel` query would become a hard client-side cancel.
/// An empty `is_interrupted` turns the call into a plain availability check: nothing would ever be
/// able to abandon the wait, so a FIFO without a reader is reported as unavailable immediately.
///
/// `O_NONBLOCK` is cleared afterwards so that writes keep their usual semantics;
/// `WriteBufferFromFileDescriptor::setCancellationHook` arranges responsive writes on its own.
int openFileCancellable(const String & file_name, int flags, const std::function<bool()> & is_interrupted)
{
    while (true)
    {
        int fd = ::open(file_name.c_str(), flags | O_CLOEXEC | O_NONBLOCK, 0666);

        if (fd == -1)
        {
            /// `ENXIO` is also how an unattached character device reports that it cannot be opened,
            /// and a blocking `open` would have failed there instead of waiting - so only a FIFO is
            /// worth retrying.
            const int open_errno = errno;

            struct stat file_stat{};
            const bool wait_for_reader
                = open_errno == ENXIO && ::stat(file_name.c_str(), &file_stat) == 0 && S_ISFIFO(file_stat.st_mode);

            if (!wait_for_reader)
            {
                errno = open_errno;
                ErrnoException::throwFromPath(
                    open_errno == ENOENT ? ErrorCodes::FILE_DOESNT_EXIST : ErrorCodes::CANNOT_OPEN_FILE,
                    file_name,
                    "Cannot open file {}",
                    file_name);
            }

            /// An empty predicate means the caller cannot wait at all (nothing could ever abandon
            /// the wait, e.g. after the interrupt handler has been stopped): report the sink as
            /// unavailable right away instead of retrying forever.
            if (!is_interrupted || is_interrupted())
                return -1;

            /// Nothing to poll on here: the descriptor does not exist yet, so waiting for a reader
            /// to show up is inherently a retry loop. The interval only bounds the reaction time to
            /// `Ctrl+C`; it does not guard any race.
            sleepForMilliseconds(20);
            continue;
        }

        int file_status_flags = ::fcntl(fd, F_GETFL, 0);
        if (file_status_flags == -1 || ::fcntl(fd, F_SETFL, file_status_flags & ~O_NONBLOCK) == -1)
        {
            int saved_errno = errno;
            [[maybe_unused]] int err = ::close(fd);
            chassert(!(err && errno == EBADF));
            errno = saved_errno;
            ErrnoException::throwFromPath(
                ErrorCodes::CANNOT_OPEN_FILE, file_name, "Cannot reset the non-blocking mode for file {}", file_name);
        }

        return fd;
    }
}

/// Whether writes into this descriptor can block indefinitely, i.e. whether the sink needs the
/// lossy best-effort discipline at all. The classification must match the one
/// `WriteBufferFromFileDescriptor::initializeResponsiveWriteState` makes, because that is what
/// decides whether the responsive write path is used at all: only a FIFO, a socket or a terminal
/// can park a write forever. Everything else - a regular file, a block device, and a non-terminal
/// character device such as `/dev/null` or `/dev/full` - always completes the write and reports real
/// errors such as `ENOSPC` or `EIO`, so it must stay on the ordinary throwing path: for such a sink
/// the cancellation hook would be a no-op anyway, while the epilogue best-effort budget would
/// silently swallow the error and drop the tail of a diagnostic file the user explicitly asked for.
/// If `fstat` fails, assume the sink can block, which is the safe (responsive) side.
bool isBlockingCapableSink(int fd)
{
    struct stat file_stat{};
    if (::fstat(fd, &file_stat) != 0)
        return true;
    return S_ISFIFO(file_stat.st_mode) || S_ISSOCK(file_stat.st_mode) || (0 != ::isatty(fd));
}

}


void ClientBase::armResponsiveOutput(WriteBufferFromFileDescriptor & buf)
{
    /// Two predicates, both keyed on the interrupt handler being armed for an in-flight query, so
    /// that a handler merely stopped during teardown is never mistaken for a cancellation (which
    /// would discard already-produced output, see resetOutput):
    /// - already-buffered bytes are discarded only once the query is genuinely cancelled;
    /// - a write that finds the sink with no room gives up as soon as the first interrupt signal
    ///   arrives, so that even with `partial_result_on_first_cancel` a stuck sink cannot keep the
    ///   client from reacting to the first Ctrl+C.
    buf.setCancellationHook(
        [this]() { return outputCancelledWhileRunning(); },
        [this]() { return outputInterruptedWhileRunning(); });
}


void ClientBase::armDecorativeOutput(WriteBufferFromFileDescriptor & buf)
{
    /// Unlike the result output, the progress indication has nothing that must survive a stage-one
    /// interrupt, so these predicates do not use `output_teardown_signal_baseline`. That baseline
    /// is advanced by onEndOfStream() and resetOutput() while a progress clear may still be running
    /// in the parallel-formatting collector (the flush callback of `std_out_wrapper`) and holding
    /// `tty_mutex`: with the shared predicates, that in-flight clear would stop recognizing the first
    /// Ctrl+C and wait for a stuck terminal, while the main thread waits for `tty_mutex` to install
    /// the bounded flush budget. With these, any progress write gives up on a terminal with no room
    /// as soon as the query is interrupted, and drops the buffered bytes once it is cancelled.
    buf.setCancellationHook(
        [this]() { return query_interrupt_handler.cancelledWhileRunning(); },
        [this]() { return query_interrupt_handler.interruptedWhileRunning(); });
}


bool ClientBase::outputCancelledWhileRunning() const
{
    const Int32 signals_before_teardown = output_teardown_signal_baseline.load();
    if (signals_before_teardown >= 0)
        return query_interrupt_handler.cancelledOrInterruptedSince(signals_before_teardown);
    return query_interrupt_handler.cancelledWhileRunning();
}


bool ClientBase::outputInterruptedWhileRunning() const
{
    const Int32 signals_before_teardown = output_teardown_signal_baseline.load();
    if (signals_before_teardown >= 0)
        return query_interrupt_handler.cancelledOrInterruptedSince(signals_before_teardown);
    return query_interrupt_handler.interruptedWhileRunning();
}


void ClientBase::initOutputFormat(const Block & block, ASTPtr parsed_query)
try
{
    if (!output_format)
    {
        output_buffer_canceled = false;

        if (connection)
            connection->onQueryOutputCreated();

        /// Ignore all results when fuzzing as they can be huge.
        if (query_fuzzer_runs)
        {
            output_format = std::make_shared<NullOutputFormat>(std::make_shared<const Block>(block));
            return;
        }

        WriteBuffer * underlying_buf = nullptr;
        if (!pager.empty() && !isEmbeeddedClient())
        {
            if (SIG_ERR == signal(SIGPIPE, SIG_IGN))
                throw ErrnoException(ErrorCodes::CANNOT_SET_SIGNAL_HANDLER, "Cannot set signal handler for SIGPIPE");
            if (SIG_ERR == signal(SIGQUIT, SIG_IGN))
                throw ErrnoException(ErrorCodes::CANNOT_SET_SIGNAL_HANDLER, "Cannot set signal handler for SIGQUIT");

            ShellCommand::Config config(pager);
            config.pipe_stdin_only = true;
            config.terminate_in_destructor_strategy.terminate_in_destructor = true;
            config.terminate_in_destructor_strategy.termination_signal = SIGTERM;
            pager_cmd = ShellCommand::execute(config);
            underlying_buf = &pager_cmd->in;

            /// With `--pager` the result set is written through the pager's stdin pipe rather than
            /// through `std_out`, so install the cancellation hook here too. Otherwise a stuck or
            /// slow pager could fill its stdin pipe and the first Ctrl+C would appear to have no
            /// effect. The `cancelledWhileRunning()` guard keeps this hook honest for its whole lifetime: once
            /// the interrupt handler is stopped during teardown, cancelled() becomes unconditionally
            /// true, so without the guard the final flush in resetOutput() would discard
            /// already-produced output on an exception path (where the query was never cancelled).
            armResponsiveOutput(pager_cmd->in);
        }
        else
        {
            underlying_buf = std_out.get();
        }

        /// The data written to stdout can mix with the progress only if it is displayed on the terminal,
        /// either directly or through a pager. Otherwise (e.g., stdout is redirected to a pipe or a file),
        /// clearing the progress on every flush only makes it flicker.
        const bool output_goes_to_terminal = stdout_is_a_tty || !pager.empty();

        /// Use the flush callback wrapper to prevent progress flickering
        std_out_wrapper = std::make_unique<CancellationReportingWriteBuffer<FlushCallbackWriteBuffer>>(
            output_buffer_canceled,
            underlying_buf,
            [this, output_goes_to_terminal]()
            {
                /// If results are written INTO OUTFILE, we can avoid clearing progress to avoid flicker.
                bool output_may_mix_with_progress = output_goes_to_terminal && (!select_into_file || select_into_file_and_stdout);

                if (need_render_progress && tty_buf && output_may_mix_with_progress)
                {
                    std::unique_lock lock(tty_mutex);
                    progress_indication.clearProgressOutput(*tty_buf, lock);
                }
                if (need_render_progress_table && tty_buf && output_may_mix_with_progress)
                {
                    std::unique_lock lock(tty_mutex);
                    progress_table.clearTableOutput(*tty_buf, lock);
                }
            }
        );

        WriteBuffer * out_buf = std_out_wrapper.get();

        select_into_file = false;
        select_into_file_and_stdout = false;
        String current_format = default_output_format;
        bool has_format_clause = false;
        /// True when the output format was derived from an `INTO OUTFILE` file extension; like an explicit
        /// format, it must not be overridden by the `default_format` setting fallback below.
        bool outfile_format_from_extension = false;
        String non_empty_appended_file;
        /// The query can specify output format or output file.
        if (const auto * query_with_output = dynamic_cast<const ASTQueryWithOutput *>(parsed_query.get()))
        {
            if (query_with_output->out_file && isEmbeeddedClient())
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Out files are disabled when you are running client embedded into server.");

            String out_file;
            if (query_with_output->out_file)
            {
                select_into_file = true;

                const auto & out_file_node = query_with_output->out_file->as<ASTLiteral &>();
                out_file = out_file_node.value.safeGet<std::string>();

                std::string compression_method_string;

                if (query_with_output->compression)
                {
                    const auto & compression_method_node = query_with_output->compression->as<ASTLiteral &>();
                    compression_method_string = compression_method_node.value.safeGet<std::string>();
                }

                CompressionMethod compression_method = chooseCompressionMethod(out_file, compression_method_string);
                UInt64 compression_level = 3;

                if (query_with_output->compression_level)
                {
                    const auto & compression_level_node = query_with_output->compression_level->as<ASTLiteral &>();
                    compression_level_node.value.tryGet<UInt64>(compression_level);
                }

                auto flags = O_WRONLY | O_EXCL;

                auto file_exists = fs::exists(out_file);
                if (file_exists && query_with_output->isOutfileAppend())
                    flags |= O_APPEND;
                else if (file_exists && query_with_output->isOutfileTruncate())
                    flags |= O_TRUNC;
                else
                    flags |= O_CREAT;

                chassert(out_file_buf.get() == nullptr);

                /// Acquire the descriptor before handing it over to `WriteBufferFromFile`, so that a
                /// sink whose `open()` blocks (a reader-less FIFO) does not park the client where no
                /// cancellation hook exists yet. See `openFileCancellable`.
                int out_file_fd = openFileCancellable(
                    out_file, flags, [this]() { return query_interrupt_handler.interruptedWhileRunning(); });

                if (out_file_fd == -1)
                {
                    /// `AND STDOUT` retains a deliverable result sink. Do not turn the interrupted
                    /// outfile open into a local format error: with `partial_result_on_first_cancel`
                    /// the first signal must still reach the server and its partial result must be
                    /// printed to stdout.
                    if (query_with_output->isIntoOutfileWithStdout())
                    {
                        select_into_file = false;
                    }
                    else
                    {
                        /// The result set has nowhere to go, so this is a cancellation of the query
                        /// itself - including with `partial_result_on_first_cancel`, where the partial
                        /// result would have been written to this very sink.
                        throw Exception(
                            ErrorCodes::QUERY_WAS_CANCELLED,
                            "Query was cancelled while waiting for {} to be opened for writing",
                            out_file);
                    }
                }

                if (out_file_fd != -1)
                {
                    /// The constructor below takes ownership and resets `out_file_fd` to -1; this only
                    /// covers the case when it throws before doing so.
                    SCOPE_EXIT({
                        if (out_file_fd != -1)
                        {
                            [[maybe_unused]] int err = ::close(out_file_fd);
                            chassert(!(err && errno == EBADF));
                        }
                    });

                    /// A canceled compression buffer or ForkWriteBuffer above cancels the file too.
                    auto out_file_write_buf = std::make_unique<CancellationReportingWriteBuffer<WriteBufferFromFile>>(
                        output_buffer_canceled, out_file_fd, out_file, DBMS_DEFAULT_BUFFER_SIZE);
                    if ((flags & O_APPEND) && out_file_write_buf->size() > 0)
                        non_empty_appended_file = out_file;

                /// Keep the primary `INTO OUTFILE` sink responsive to cancellation, just like the
                /// `std_out` result-set path and the `AND STDOUT` mirror below. A non-regular target
                /// (a FIFO, character device or socket path) can block in `write()` the same way a
                /// stuck terminal does, so without a hook the first `Ctrl+C` would not promptly abort
                /// the output. For a regular file `setCancellationHook` is a no-op (`fstat` marks it
                /// as non-blocking), so nothing is dropped and the complete file is preserved. The
                /// `cancelledWhileRunning()` guard keeps the final flush in `resetOutput()` from discarding
                /// already-produced output on an exception path, where the query was never cancelled.
                    armResponsiveOutput(*out_file_write_buf);

                    out_file_buf = wrapWriteBufferWithCompressionMethod(
                        std::move(out_file_write_buf),
                        compression_method,
                        static_cast<int>(compression_level),
                        /*zstd_window_log=*/ 0,
                        client_context->getSettingsRef()[Setting::snappy_mode],
                        DBMS_DEFAULT_BUFFER_SIZE, /* existing_memory */ nullptr, /* alignment */ 0, /* compress_empty */ true,
                        client_context->getSettingsRef()[Setting::max_generic_compression_threads]
                    );

                    if (query_with_output->isIntoOutfileWithStdout())
                    {
                        select_into_file_and_stdout = true;

                    /// In `INTO OUTFILE ... AND STDOUT` mode the result is written to this separate
                    /// stdout buffer rather than through `std_out`, so install the same cancellation
                    /// hook here. Otherwise Ctrl+C would not promptly abort the output when the
                    /// stdout sink (e.g. a slow terminal) is blocked. The `cancelledWhileRunning()` guard keeps
                    /// the hook honest for its whole lifetime: once the interrupt handler is stopped
                    /// during teardown, cancelled() becomes unconditionally true, so without the
                    /// guard the final flush in resetOutput() would discard already-produced output
                    /// on an exception path (where the query was never cancelled).
                    auto stdout_buf = std::make_shared<WriteBufferToStdout>(stdout_fd, stdout_is_broken);
                    armResponsiveOutput(*stdout_buf);

                    /// Keep a handle so resetOutput() can re-point the hook before finalizing it.
                    select_into_file_and_stdout_buf = stdout_buf;

                        out_file_buf = std::make_unique<ForkWriteBuffer>(
                            ForkWriteBuffer::WriteBufferPtrs{std::move(out_file_buf), std::move(stdout_buf)});
                    }
                }

                // We are writing to file, so default format is the same as in non-interactive mode.
                if (is_interactive && is_default_format)
                    current_format = "TabSeparated";
            }
            if (query_with_output->format_ast != nullptr)
            {
                has_format_clause = true;
                if (has_vertical_output_suffix)
                    throw Exception(ErrorCodes::CLIENT_OUTPUT_FORMAT_SPECIFIED, "Output format already specified");
                const auto & id = query_with_output->format_ast->as<ASTIdentifier &>();
                current_format = id.name();

                const bool ignore_null_for_explain = client_context->getSettingsRef()[Setting::ignore_format_null_for_explain];
                if (boost::iequals(current_format, "Null") && parsed_query->as<ASTExplainQuery>() && ignore_null_for_explain)
                    current_format = default_output_format;
            }
            else if (query_with_output->out_file)
            {
                auto format_name = FormatFactory::instance().tryGetFormatFromFileName(out_file);
                if (format_name)
                {
                    current_format = *format_name;
                    outfile_format_from_extension = true;
                }
            }
        }

        /// Mirror the server-side output-format precedence (`resolveOutputFormatName`): an explicit
        /// `output_format` / `format` setting wins over the query `FORMAT` clause, and a
        /// `default_format` setting is the fallback when the query has neither a `FORMAT` clause nor
        /// an override. Without this, these settings (set via an in-query `SETTINGS` clause) were
        /// ignored by the native client, which formatted from its own `default_output_format`.
        {
            const auto & format_settings_ref = client_context->getSettingsRef();
            if (!format_settings_ref[Setting::output_format].value.empty())
                current_format = format_settings_ref[Setting::output_format];
            else if (!format_settings_ref[Setting::format].value.empty())
                current_format = format_settings_ref[Setting::format];
            /// ... only when the client itself was not given an explicit output format. `--output-format`,
            /// `--format` and `--vertical` all set `is_default_format = false` (the last via
            /// `default_output_format = "Vertical"`), and such an explicit choice must win over the
            /// `default_format` *setting* — e.g. the display default the local client now seeds as a
            /// setting. Without this guard, `clickhouse-local --vertical` is silently overridden by that
            /// setting and prints TSV instead of Vertical.
            else if (is_default_format && !has_format_clause && !outfile_format_from_extension
                && !format_settings_ref[Setting::default_format].value.empty())
                current_format = format_settings_ref[Setting::default_format];
        }

        if (has_vertical_output_suffix)
            current_format = "Vertical";

        bool logs_into_stdout = server_logs_file == "-";
        bool extras_into_stdout = need_render_progress || logs_into_stdout;
        bool select_only_into_file = select_into_file && !select_into_file_and_stdout;

        if (!out_file_buf && default_output_compression_method != CompressionMethod::None)
            out_file_buf = wrapWriteBufferWithCompressionMethod(
                out_buf, default_output_compression_method, 3, 0, client_context->getSettingsRef()[Setting::snappy_mode],
                DBMS_DEFAULT_BUFFER_SIZE, /* existing_memory */ nullptr, /* alignment */ 0, /* compress_empty */ true,
                client_context->getSettingsRef()[Setting::max_generic_compression_threads]);

        auto format_settings = getFormatSettings(client_context);
        format_settings.is_writing_to_terminal = stdout_is_a_tty && !select_into_file;

        /// If the result is written to a terminal that does not support UTF-8 (e.g. with LANG=C),
        /// fall back to ASCII for the Pretty formats. Otherwise Unicode box-drawing characters
        /// would corrupt the terminal. Respect an explicit choice of the charset by the user, and
        /// do not change the output when it goes only into a file (the file should keep UTF-8).
        if (stdout_is_a_tty
            && !select_only_into_file
            && !client_context->getSettingsRef()[Setting::output_format_pretty_grid_charset].changed
            && !terminalSupportsUTF8())
        {
            format_settings.pretty.charset = FormatSettings::Pretty::Charset::ASCII;
        }

        /// We need to disable output format squashing semantics for streaming queries
        /// because otherwise data may not be disaplayed forever.
        if (parsed_query && hasStreamingTableExpression(*parsed_query))
        {
            format_settings.pretty.squash_consecutive_ms = 0;
            format_settings.pretty.squash_max_wait_ms = 0;
        }

        if (!non_empty_appended_file.empty()
            && !FormatFactory::instance().checkIfFormatSupportAppend(current_format, client_context, format_settings))
            throw Exception(
                ErrorCodes::CANNOT_APPEND_TO_FILE,
                "Data cannot be appended to file {} because the {} format doesn't support appends. "
                "Use TRUNCATE instead of APPEND, or write into a new file",
                non_empty_appended_file, current_format);

        /// It is not clear how to write progress and logs
        /// intermixed with data with parallel formatting.
        /// It may increase code complexity significantly.
        if (!extras_into_stdout || select_only_into_file)
            output_format = client_context->getOutputFormatParallelIfPossible(
                current_format, out_file_buf ? *out_file_buf : *out_buf, block, format_settings);
        else
            output_format = client_context->getOutputFormat(
                current_format, out_file_buf ? *out_file_buf : *out_buf, block, format_settings);

        /// The file already starts with the prefix of the format, e.g. the header of `CSVWithNames`.
        if (!non_empty_appended_file.empty())
            output_format->doNotWritePrefix();

        output_format->setAutoFlush();

        /// Replay progress that was accumulated before the output format was created
        /// (e.g. from scalar subqueries evaluated during query analysis on the server).
        auto replayed = pending_progress.fetchAndResetPiecewiseAtomically();
        if (replayed.read_rows || replayed.read_bytes)
            output_format->onProgress(replayed);

        if ((!select_into_file || select_into_file_and_stdout)
            && stdout_is_a_tty
            && stdin_is_a_tty
            && !FormatFactory::instance().checkIfOutputFormatIsTTYFriendly(current_format))
        {
            stopKeystrokeInterceptorIfExists();
            SCOPE_EXIT({ startKeystrokeInterceptorIfExists(); });

            const auto question = fmt::format(R"(The requested output format `{}` is binary and could produce side-effects when output directly into the terminal.
If you want to output it into a file, use the "INTO OUTFILE" modifier in the query or redirect the output of the shell command.
Do you want to output it anyway? [y/N] )", current_format);

            if (!ask(question, *std_in, *std_out))
                output_format = std::make_shared<NullOutputFormat>(std::make_shared<const Block>(block));

            *std_out << '\n';
        }
    }
}
catch (...)
{
    /// The format refers to the buffers reset below.
    output_format.reset();

    if (out_file_buf)
        out_file_buf->cancel();
    out_file_buf.reset();

    if (std_out_wrapper)
        std_out_wrapper->cancel();
    std_out_wrapper.reset();

    local_format_error_happened = true;
    throw LocalFormatError(getCurrentExceptionMessageAndPattern(print_stack_trace), getCurrentExceptionCode());
}


bool ClientBase::initLogsOutputStream(bool wait_for_sink)
{
    if (!logs_out_stream)
    {
        if (connection)
            connection->onQueryOutputCreated();

        WriteBuffer * wb = out_logs_buf.get();

        bool color_logs = false;
        if (!out_logs_buf)
        {
            if (server_logs_file.empty())
            {
                /// Use stderr by default.
                /// The owning member is assigned first and the raw pointer is taken from it: taking
                /// the pointer out of a local `unique_ptr` that is then moved into the member is
                /// flagged by clang 24 (`-Wlifetime-safety-use-after-scope-moved`, seen only in the
                /// wasm64 build). The downcast is `static_cast` to the exact type that was created -
                /// `assert_cast` compares typeid for an exact match and rejects the derived
                /// `AutoCanceledWriteBuffer` wrapper.
                using StderrLogsBuffer = AutoCanceledWriteBuffer<WriteBufferFromFileDescriptor>;
                out_logs_buf = std::make_unique<StderrLogsBuffer>(stderr_fd);
                /// Same classification as for an explicit --server_logs_file below: stderr is a
                /// terminal only in an interactive run, and when it is redirected to a regular file
                /// the responsive hook would be a no-op while the epilogue best-effort budget would
                /// swallow a real write error.
                if (isBlockingCapableSink(stderr_fd))
                    logs_out_terminal_buf = static_cast<StderrLogsBuffer *>(out_logs_buf.get());
                wb = out_logs_buf.get();
                color_logs = stderr_is_a_tty;
            }
            else if (server_logs_file == "-")
            {
                /// Use stdout if --server_logs_file=- specified.
                /// Same classification as for the other two sinks: std_out is already armed for the
                /// query as the result-set sink (and that hook is a no-op for a sink that cannot
                /// block), so the only effect of tracking it here is the epilogue best-effort budget
                /// on the deferred `ProfileEvents` flush. When stdout is redirected to a regular file
                /// or to a non-terminal character device such as `/dev/full`, that budget would
                /// swallow a real write error (`ENOSPC`, `EIO`) and drop the last diagnostics block,
                /// so such a sink is not tracked at all.
                wb = std_out.get();
                if (isBlockingCapableSink(stdout_fd))
                    logs_out_terminal_buf = std_out.get();
                color_logs = stdout_is_a_tty;
            }
            else
            {
                /// The user-specified path is not necessarily a regular file: it can be a FIFO,
                /// terminal or socket, which can block in write() just like a terminal, and
                /// a reader-less FIFO blocks already in open(). So acquire the descriptor with the
                /// interruptible open (this runs from onLogData / onProfileEvents, i.e. with the
                /// interrupt handler armed for the query) and track the buffer as the terminal-facing
                /// sink so it is armed on the responsive path below; for a regular file both are a
                /// no-op (the open succeeds at once and fstat marks the sink as non-blocking).
                /// `wait_for_sink` is false when this runs after the query, with the interrupt
                /// handler already stopped: no signal could abandon the wait there, so the open is
                /// reduced to an availability check and the diagnostics are dropped if the sink is
                /// not ready - it must never hang the client once the result has been delivered.
                std::function<bool()> is_interrupted;
                if (wait_for_sink)
                    is_interrupted = [this]() { return query_interrupt_handler.interruptedWhileRunning(); };

                int logs_fd = openFileCancellable(server_logs_file, O_WRONLY | O_APPEND | O_CREAT, is_interrupted);

                /// This sink is auxiliary: the server logs and profile events are diagnostics, not the
                /// result of the query. Interrupting its open must therefore not throw - the packet
                /// handlers this runs from are called from `receiveResult`, and an exception here would
                /// escape before the stage-one `Cancel` is sent, turning the first `Ctrl+C` of a
                /// `partial_result_on_first_cancel` query into a hard client-side cancellation instead
                /// of a request for the partial result. Report the sink as unavailable instead; the
                /// caller skips the diagnostics and lets the query reach its normal cancellation path.
                if (logs_fd == -1)
                    return false;

                /// The constructor below takes ownership and resets `logs_fd` to -1; this only
                /// covers the case when it throws before doing so.
                SCOPE_EXIT({
                    if (logs_fd != -1)
                    {
                        [[maybe_unused]] int err = ::close(logs_fd);
                        chassert(!(err && errno == EBADF));
                    }
                });

                /// Only a sink that can actually block is treated as terminal-facing: an ordinary
                /// file - and likewise a non-terminal character device such as `/dev/full` - must
                /// keep the plain throwing write path, so that a real write error (`ENOSPC`, `EIO`)
                /// surfaces instead of being swallowed by the lossy best-effort discipline that the
                /// responsive hook and the epilogue budget apply.
                const bool sink_can_block = isBlockingCapableSink(logs_fd);

                /// See the note above on why the member is assigned first and downcast with
                /// `static_cast`.
                using FileLogsBuffer = AutoCanceledWriteBuffer<WriteBufferFromFile>;
                out_logs_buf = std::make_unique<FileLogsBuffer>(logs_fd, server_logs_file, DBMS_DEFAULT_BUFFER_SIZE);
                if (sink_can_block)
                    logs_out_terminal_buf = static_cast<FileLogsBuffer *>(out_logs_buf.get());
                wb = out_logs_buf.get();
            }
        }

        logs_out_stream = std::make_unique<InternalTextLogs>(*wb, color_logs);

        /// Keep the server-log / profile-events output responsive to cancellation on a stuck terminal,
        /// like the result-set (std_out) and progress (tty_buf) paths: onLogData / onProfileEvents
        /// flush this stream while the query runs, and in the default case it is a separate
        /// WriteBufferFromFileDescriptor on stderr - typically the same terminal as the progress
        /// output - so without a hook the first Ctrl+C could still hang in a log/profile-events flush.
        /// In --server_logs_file=- mode the sink is std_out, which is already armed for the query (and
        /// whose hook resetOutput() re-points during teardown), so it must not be re-armed from here.
        /// An explicit --server_logs_file=<path> naming a sink that can block (a FIFO, a terminal,
        /// a socket) is armed here as well so it stays interruptible; any other sink - a regular file
        /// or a non-terminal character device - is not tracked at all, because it cannot block and
        /// its write errors must not be swallowed.
        if (server_logs_file != "-" && logs_out_terminal_buf)
            armResponsiveOutput(*logs_out_terminal_buf);
    }

    return true;
}

void ClientBase::adjustSettings(ContextMutablePtr context)
{
    /// NOTE: Do not forget to set changed=false to avoid sending it to the server (to avoid breakage read only profiles)

    /// Do not limit pretty format output when pager is active or stdout is not a tty.
    /// When the pager is cleared at runtime (e.g. `nopager`) and stdout is a tty,
    /// restore the defaults so values are truncated again — otherwise the limits
    /// stay at UInt64::max for the rest of the session.
    const bool raise = !pager.empty() || !stdout_is_a_tty;

    Settings settings = context->getSettingsCopy();
    const Settings defaults;

    if (!context->getSettingsRef()[Setting::output_format_pretty_max_rows].changed)
    {
        const UInt64 default_value = defaults[Setting::output_format_pretty_max_rows];
        settings[Setting::output_format_pretty_max_rows] = raise ? std::numeric_limits<UInt64>::max() : default_value;
        settings[Setting::output_format_pretty_max_rows].changed = false;
    }

    if (!context->getSettingsRef()[Setting::output_format_pretty_max_value_width].changed)
    {
        const UInt64 default_value = defaults[Setting::output_format_pretty_max_value_width];
        settings[Setting::output_format_pretty_max_value_width] = raise ? std::numeric_limits<UInt64>::max() : default_value;
        settings[Setting::output_format_pretty_max_value_width].changed = false;
    }

    context->setSettings(settings);
}

void ClientBase::initClientContext(ContextMutablePtr context)
{
    client_context = context;

    client_context->setClientName(std::string(DEFAULT_CLIENT_NAME));
    client_context->setQuotaClientKey(getClientConfiguration().getString("quota_key", ""));
    client_context->setQueryKindInitial();
    client_context->setQueryKind(query_kind);
    client_context->setQueryParameters(query_parameters);
}

bool ClientBase::isFileDescriptorSuitableForInput(int fd)
{
    struct stat file_stat{};
    return fstat(fd, &file_stat) == 0
        && (S_ISREG(file_stat.st_mode) || S_ISLNK(file_stat.st_mode));
}

void ClientBase::setDefaultFormatsAndCompressionFromConfiguration()
{
    /// `format` / `output_format` / `input_format` may have been set in the client config file
    /// (or a named connection) rather than passed on the command line. Mirror the configured
    /// values into `cmd_settings` so the corresponding settings ship with every query the client
    /// runs, matching the `--format`/`-f` CLI behavior.
    /// The mirrored values must reach not only `cmd_settings` (which ships with each query) but also the
    /// already-created `global_context` / `client_context`: this method runs from `processConfig`, after
    /// `processOptions` has copied `cmd_settings` into those contexts, and the native client's INSERT
    /// readers consult `client_context`'s `input_format` when parsing client-side data. Without applying
    /// to the live contexts a config / named-connection `input-format=CSV` would be ignored, while the
    /// equivalent `--input-format CSV` (which is on `cmd_settings` before the contexts are created) works.
    auto mirror_format_setting = [&](const char * config_key, std::string_view setting_name)
    {
        if (getClientConfiguration().has(config_key) && !cmd_settings->isChanged(setting_name))
        {
            const String value = getClientConfiguration().getString(config_key);
            cmd_settings->set(setting_name, value);
            if (global_context)
                global_context->setSetting(setting_name, value);
            if (client_context)
                client_context->setSetting(setting_name, value);
        }
    };
    mirror_format_setting("format", mappedFormatOptionSetting());
    mirror_format_setting("output-format", "output_format");
    mirror_format_setting("input-format", "input_format");

    if (getClientConfiguration().has("output-format"))
    {
        default_output_format = getClientConfiguration().getString("output-format");
        is_default_format = false;
    }
    else if (getClientConfiguration().has("format"))
    {
        default_output_format = getClientConfiguration().getString("format");
        is_default_format = false;
    }
    else if (getClientConfiguration().has("vertical"))
    {
        default_output_format = "Vertical";
        is_default_format = false;
    }
    else if (isFileDescriptorSuitableForInput(stdout_fd))
    {
        std::optional<String> format_from_file_name = FormatFactory::instance().tryGetFormatFromFileDescriptor(stdout_fd);
        if (format_from_file_name)
        {
            default_output_format = *format_from_file_name;
            /// A format autodetected from the output file (e.g. stdout redirected to `x.jsonl.gz`) is an
            /// explicit format choice, like `--output-format`; the `default_format` setting must not
            /// override it in the per-query resolution below.
            is_default_format = false;
        }
        else
            default_output_format = "TSV";
    }
    else if (is_interactive)
    {
        default_output_format = "PrettyCompact";
    }
    else
    {
        default_output_format = "TSV";
    }

    /// Detect output compression independently of format selection.
    /// Even when the user specifies --output-format or --format explicitly,
    /// stdout may still be redirected to a compressed file (e.g., output.gz).
    if (default_output_compression_method == CompressionMethod::None
        && isFileDescriptorSuitableForInput(stdout_fd))
    {
        std::optional<String> file_name = tryGetFileNameFromFileDescriptor(stdout_fd);
        if (file_name)
            default_output_compression_method = chooseCompressionMethod(*file_name, "");
    }

    if (getClientConfiguration().has("input-format"))
    {
        default_input_format = getClientConfiguration().getString("input-format");
    }
    else if (getClientConfiguration().has("format"))
    {
        default_input_format = getClientConfiguration().getString("format");
    }
    else if (getClientConfiguration().getString("table-file", "-") != "-")
    {
        auto file_name = getClientConfiguration().getString("table-file");
        std::optional<String> format_from_file_name = FormatFactory::instance().tryGetFormatFromFileName(file_name);
        if (format_from_file_name)
            default_input_format = *format_from_file_name;
        else
            default_input_format = "auto";
    }
    else
    {
        std::optional<String> format_from_file_name = FormatFactory::instance().tryGetFormatFromFileDescriptor(stdin_fd);
        if (format_from_file_name)
            default_input_format = *format_from_file_name;
        else
            default_input_format = "auto";
    }

    /// Detect input compression independently of format selection.
    /// Even when the user specifies --input-format or --format explicitly,
    /// stdin may still be redirected from a compressed file (e.g., input.gz).
    if (default_input_compression_method == CompressionMethod::None)
    {
        std::optional<String> file_name = tryGetFileNameFromFileDescriptor(stdin_fd);
        if (file_name)
            default_input_compression_method = chooseCompressionMethod(*file_name, "");
    }

    if (getClientConfiguration().has("insert_format_max_block_size"))
        insert_format_max_block_size_rows_from_config = getClientConfiguration().getUInt64("insert_format_max_block_size");

    if (getClientConfiguration().has("insert_format_max_block_size_bytes"))
        insert_format_max_block_size_bytes_from_config = getClientConfiguration().getUInt64("insert_format_max_block_size_bytes");

    if (getClientConfiguration().has("insert_format_min_block_size_rows"))
        insert_format_min_block_size_rows_from_config = getClientConfiguration().getUInt64("insert_format_min_block_size_rows");

    if (getClientConfiguration().has("insert_format_min_block_size_bytes"))
        insert_format_min_block_size_bytes_from_config = getClientConfiguration().getUInt64("insert_format_min_block_size_bytes");
}

void ClientBase::initTTYBuffer(ProgressOption progress_option, ProgressOption progress_table_option)
{
    if (tty_buf)
        return;

    if (progress_option == ProgressOption::OFF || (!is_interactive && progress_option == ProgressOption::DEFAULT))
        need_render_progress = false;

    if (progress_table_option == ProgressOption::OFF || (!is_interactive && progress_table_option == ProgressOption::DEFAULT))
        need_render_progress_table = false;

    if (!need_render_progress && !need_render_progress_table)
        return;

    progress_table_toggle_enabled = getClientConfiguration().getBool("enable-progress-table-toggle", true);
    progress_table_toggle_on = !progress_table_toggle_enabled;

    /// If need_render_progress and need_render_progress_table are enabled,
    /// use ProgressOption that was set for the progress bar for progress table as well.
    ProgressOption progress = progress_option ? progress_option : progress_table_option;

    /// Output all progress bar commands to terminal at once to avoid flicker.
    /// This size is usually greater than the window size.
    static constexpr size_t buf_size = 1024;

    /// Prefer to use an existing fd for the tty, from stdin/stdout/stderr, to allow redirecting
    /// progress indication to a different terminal.
    int tty_fd = -1;

    if (stderr_is_a_tty || progress == ProgressOption::ERR)
    {
        tty_fd = stderr_fd;
    }
    else if (stdout_is_a_tty || isEmbeeddedClient())
    {
        // If we are embedded into server, there is no need to access terminal device via opening a file.
        // Actually we need to pass tty's name, if we don't want this condition statement,
        // because /dev/tty stands for controlling terminal of the process, thus a client will not see progress line.
        // So it's easier to just pass a descriptor, without the terminal name.
        tty_fd = stdout_fd;
    }
    else if (stdin_is_a_tty)
    {
        /// If stdin is a tty, it's writable, tty can't be readonly.
        tty_fd = stdin_fd;
    }

    if (tty_fd != -1)
    {
        tty_buf = std::make_unique<AutoCanceledWriteBuffer<WriteBufferFromFileDescriptor>>(tty_fd, buf_size);
        return;
    }

    /// If none of stdin/stdout/stderr are tty but progress rendering was requested, open /dev/tty.

    static constexpr auto tty_file_name = "/dev/tty";

    std::error_code ec;
    std::filesystem::file_status tty = std::filesystem::status(tty_file_name, ec);

    if (!ec && exists(tty) && is_character_file(tty)
        && (tty.permissions() & std::filesystem::perms::others_write) != std::filesystem::perms::none)
    {
        try
        {
            tty_buf = std::make_unique<AutoCanceledWriteBuffer<WriteBufferFromFile>>(tty_file_name, buf_size);

            /// It is possible that the terminal file has writeable permissions
            /// but we cannot write anything there. Check it with invisible character.
            tty_buf->write('\0');
            tty_buf->next();

            return;
        }
        catch (const Exception & e)
        {
            tty_buf.reset();

            if (e.code() != ErrorCodes::CANNOT_OPEN_FILE)
                throw;

            /// It is normal if file exists, indicated as writeable but still cannot be opened.
            /// Fallback to other options.
        }
    }

    /// Failed to open /dev/tty.
    need_render_progress = false;
    need_render_progress_table = false;
}

void ClientBase::initKeystrokeInterceptor()
{
    if (is_interactive && need_render_progress_table && progress_table_toggle_enabled)
    {
        keystroke_interceptor = std::make_unique<TerminalKeystrokeInterceptor>(stdin_fd, error_stream);
        keystroke_interceptor->registerCallback(' ', [this]() { progress_table_toggle_on = !progress_table_toggle_on; });

        if (isEmbeeddedClient())
            keystroke_interceptor->registerCallback(0x03, [this]() { tryStopQuery(); });
    }
}


String ClientBase::appendSmileyIfNeeded(const String & prompt_)
{
    static constexpr String smiley = ":) ";

    if (prompt_.empty())
        return smiley;

    if (prompt_.ends_with(smiley))
        return prompt_;

    return prompt_ + " " + smiley;
}


void ClientBase::updateSuggest(const ASTPtr & ast)
{
    std::vector<std::string> new_words;

    if (auto * create = ast->as<ASTCreateQuery>())
    {
        if (create->database)
            new_words.push_back(create->getDatabase());
        new_words.push_back(create->getTable());

        if (create->columns_list && create->columns_list->columns)
        {
            for (const auto & elem : create->columns_list->columns->children)
            {
                if (const auto * column = elem->as<ASTColumnDeclaration>())
                    new_words.push_back(column->name);
            }
        }
    }

    if (const auto * create_function = ast->as<ASTCreateSQLFunctionQuery>())
    {
        new_words.push_back(create_function->getFunctionName());
    }
    if (const auto * create_function = ast->as<ASTCreateWasmFunctionQuery>())
    {
        new_words.push_back(create_function->getFunctionName());
    }

    if (!new_words.empty())
        suggest->addWords(std::move(new_words));
}

bool ClientBase::processTextAsSingleQuery(const String & full_query)
{
    /// Some parts of a query (result output and formatting) are executed
    /// client-side. Thus we need to parse the query.
    const char * begin = full_query.data();
    auto parsed_query = parseQuery(begin, begin + full_query.size(),
        client_context->getSettingsRef(),
        /*allow_multi_statements=*/ false);

    if (!parsed_query)
        return false;

    /// Query will be parsed before checking the result because error does not
    /// always means a problem, i.e. if table already exists, and it is no a
    /// huge problem if suggestion will be added even on error, since this is
    /// just suggestion.
    ///
    /// Do not update suggest, until suggestion will be ready
    /// (this will avoid extra complexity)
    if (suggest)
        updateSuggest(parsed_query);

    try
    {
        bool is_async_insert_with_inlined_data = false;
        processParsedSingleQuery(full_query, parsed_query, is_async_insert_with_inlined_data);
    }
    catch (Exception & e)
    {
        if (server_exception)
            server_exception->rethrow();
        if (!is_interactive)
            e.addMessage("(in query: {})", queryTextForErrorMessage(full_query, parsed_query));
        throw;
    }

    if (have_error)
        processError(queryTextForErrorMessage(full_query, parsed_query));
    return !have_error;
}

void ClientBase::pinOutboundDialect(const String & outbound_query)
{
    if (current_query_is_set_escape && !current_query_parsed_as_json_dialect)
    {
        /// The client parsed this SQL `SET` escape with `ParserQuery` while the session used
        /// another dialect. Make the server parse the same SQL before the setting takes effect.
        client_context->setSetting("dialect", String("clickhouse"));
        return;
    }

    if (!current_query_parsed_as_json_dialect)
    {
        /// The text is sent exactly as the client accepted it. A query-local `SETTINGS dialect = ...`
        /// (or `SETTINGS enable_json_ast_dialect = ...`, `SETTINGS enable_trino_dialect = ...`,
        /// `SETTINGS enable_logsql_dialect = ...`) has already
        /// been folded into the client context by `InterpreterSetQuery::applySettingsFromQuery`, but it must
        /// not change how this very query text is parsed on the other side - it only applies to the
        /// statements that follow it. Only a value the query itself changed is restored (the others are
        /// empty, see `processParsedSingleQuery`), so settings the user never touched are not forced onto
        /// the server: a `dialect` the server pushed from the user's profile stays as the server set it.
        if (current_query_parse_dialect)
            client_context->setSetting("dialect", *current_query_parse_dialect);
        if (current_query_parse_json_ast_gate)
            client_context->setSetting("enable_json_ast_dialect", *current_query_parse_json_ast_gate);
        if (current_query_parse_trino_gate)
            client_context->setSetting("enable_trino_dialect", *current_query_parse_trino_gate);
        if (current_query_parse_logsql_gate)
            client_context->setSetting("enable_logsql_dialect", *current_query_parse_logsql_gate);
        return;
    }

    /// The client parsed this query as JSON (`clickhouse_json` dialect), but the server re-parses the
    /// outbound text using the session `dialect`. Determine the form of the text actually being sent:
    /// the original JSON body starts with `{` (after optional leading whitespace), whereas a client-side
    /// AST->SQL rewrite (`formatWithSecretsOneLine` for old-server query parameters or
    /// `allow_merge_tree_settings`) and the `SET` escape produce SQL. Pin the transport dialect so the
    /// server parses the text the same way the client did.
    size_t i = 0;
    while (i < outbound_query.size() && isWhitespaceASCII(outbound_query[i]))
        ++i;
    const bool outbound_is_json = i < outbound_query.size() && outbound_query[i] == '{';

    if (outbound_is_json)
    {
        /// Keep the JSON body parsed as JSON even if a JSON `SET dialect = ...` or
        /// `SET enable_json_ast_dialect = 0` in this very query already changed the session
        /// settings on the client side. The SET still takes effect for subsequent queries (it is applied
        /// to the server session and re-applied to the client context after this query completes).
        client_context->setSetting("dialect", String("clickhouse_json"));
        client_context->setSetting("enable_json_ast_dialect", true);
    }
    else
    {
        /// The client serialized the AST back to SQL; tell the server to parse SQL, not JSON.
        client_context->setSetting("dialect", String("clickhouse"));
    }
}

std::optional<Settings> ClientBase::settingsWithoutCompatibilityDerived() const
{
    const Settings & settings = client_context->getSettingsRef();
    if (!settings.hasSettingsChangedByCompatibility())
        return {};
    Settings result = settings;
    /// Keep the derived values but clear their `changed` flags: `Connection::sendQuery` picks the
    /// client-side network codec from the values (so `compatibility` rolls back the codec of the
    /// compressed packets this client sends), while only changed settings are serialized (so the
    /// server re-derives them from `compatibility` itself and honors its own constraints).
    result.markSettingsChangedByCompatibilityAsUnchanged();
    return result;
}

void ClientBase::processOrdinaryQuery(String query, ASTPtr parsed_query)
{
    /// Rewrite query only when we have query parameters.
    /// Note that if query is rewritten, comments in query are lost.
    /// But the user often wants to see comments in server logs, query log, processlist, etc.
    /// For recent versions of the server query parameters will be transferred by network and applied on the server side.
    if (!query_parameters.empty()
        && connection->getServerRevision(connection_parameters.timeouts) < DBMS_MIN_PROTOCOL_VERSION_WITH_PARAMETERS)
    {
        /// Replace ASTQueryParameter with ASTLiteral for prepared statements.
        ReplaceQueryParameterVisitor visitor(query_parameters);
        visitor.visit(parsed_query);

        /// Get new query after substitutions.
        if (visitor.getNumberOfReplacedParameters())
            query = parsed_query->formatWithSecretsOneLine();
        chassert(!query.empty());
    }

    if (allow_merge_tree_settings && parsed_query->as<ASTCreateQuery>())
    {
        /// Rewrite query if new settings were added.
        if (addMergeTreeSettings(*parsed_query->as<ASTCreateQuery>()))
        {
            /// Replace query parameters because AST cannot be serialized otherwise.
            if (!query_parameters.empty())
            {
                ReplaceQueryParameterVisitor visitor(query_parameters);
                visitor.visit(parsed_query);
            }

            query = parsed_query->formatWithSecretsOneLine();
        }
    }

    String out_file;
    String out_file_if_truncated;

    // Run some local checks to make sure queries into output file will work before sending to server.
    if (const auto * query_with_output = dynamic_cast<const ASTQueryWithOutput *>(parsed_query.get()))
    {
        if (query_with_output->out_file)
        {
            if (isEmbeeddedClient())
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Out files are disabled when you are running client embedded into server.");

            const auto & out_file_node = query_with_output->out_file->as<ASTLiteral &>();
            out_file = out_file_node.value.safeGet<std::string>();

            if (query_with_output->isOutfileTruncate() && fs::is_regular_file(out_file))
            {
                out_file_if_truncated = out_file;
                fs::path out_file_path(out_file);
                out_file = (out_file_path.parent_path() / fmt::format("tmp_{}.{}", UUIDHelpers::generateV4(), out_file_path.filename().string())).string();

                /// Update the AST literal so that initOutputFormat writes to the temp file
                /// and performAtomicRename reads the temp path from the AST.
                auto & out_file_node_mutable = query_with_output->out_file->as<ASTLiteral &>();
                out_file_node_mutable.value = out_file;
            }

            if (client_context->getSettingsRef()[Setting::into_outfile_create_parent_directories])
            {
                fs::path file_path(out_file);
                fs::path parent_dir = file_path.parent_path();

                if (!parent_dir.empty() && !fs::exists(parent_dir))
                {
                    try
                    {
                        fs::create_directories(parent_dir);
                    }
                    catch (const fs::filesystem_error & e)
                    {
                        throw Exception(
                            ErrorCodes::CANNOT_CREATE_DIRECTORY,
                            "Cannot create parent directories for INTO OUTFILE '{}': {}",
                            parent_dir.string(),
                            e.what());
                    }
                }
            }

            std::string compression_method_string;

            if (query_with_output->compression)
            {
                const auto & compression_method_node = query_with_output->compression->as<ASTLiteral &>();
                compression_method_string = compression_method_node.value.safeGet<std::string>();
            }

            CompressionMethod compression_method = chooseCompressionMethod(out_file, compression_method_string);
            UInt64 compression_level = 3;

            if (query_with_output->isOutfileAppend() && query_with_output->isOutfileTruncate())
            {
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Cannot use INTO OUTFILE with APPEND and TRUNCATE simultaneously.");
            }

            if (query_with_output->isOutfileAppend() && compression_method != CompressionMethod::None)
            {
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Cannot append to compressed file. Please use uncompressed file or remove APPEND keyword.");
            }

            if (query_with_output->compression_level)
            {
                const auto & compression_level_node = query_with_output->compression_level->as<ASTLiteral &>();
                bool res = compression_level_node.value.tryGet<UInt64>(compression_level);
                auto range = getCompressionLevelRange(compression_method);

                if (!res || compression_level < range.first || compression_level > range.second)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Invalid compression level, must be positive integer in range {}-{}",
                        range.first,
                        range.second);
            }

            if (fs::exists(out_file))
            {
                if (!query_with_output->isOutfileAppend() && !query_with_output->isOutfileTruncate())
                {
                    throw Exception(
                        ErrorCodes::FILE_ALREADY_EXISTS,
                        "File {} exists, consider using APPEND or TRUNCATE.",
                        out_file);
                }
            }
        }
    }

    const auto & settings = client_context->getSettingsRef();
    const Int32 signals_before_stop = settings[Setting::partial_result_on_first_cancel] ? 2 : 1;

    /// `query` may have been rewritten from JSON to SQL above; pin the transport dialect to match
    /// before sending so the server parses it the same way the client did. Must run before
    /// `settingsWithoutCompatibilityDerived` snapshots the settings, so the pinned `dialect` is
    /// included in the settings sent to the server.
    pinOutboundDialect(query);

    const auto settings_without_compat = settingsWithoutCompatibilityDerived();
    const Settings * settings_to_send = settings_without_compat ? &*settings_without_compat : &settings;

    int retries_left = 10;
    while (retries_left)
    {
        try
        {
            query_interrupt_handler.start(signals_before_stop);
            SCOPE_EXIT({
                if (query_interrupt_handler.receivedSignalCount() > 0)
                    query_received_interrupt = true;
                query_interrupt_handler.stop();
            });

            /// Abort writing the result set to the output promptly when the query is cancelled.
            /// Without this, a write to a slow or stuck sink (e.g. a slow terminal) blocks the
            /// client, so the first Ctrl+C appears to have no effect until the whole block is
            /// written. The hook lets the output buffer stop waiting and discard the rest. The
            /// `cancelledWhileRunning()` guard keeps it honest for its whole lifetime: once the interrupt handler
            /// is stopped during teardown, cancelled() becomes unconditionally true, so without the
            /// guard the output_format->finalize() flush in resetOutput() (which runs before the hook
            /// can be safely re-pointed - that has to wait until the parallel-formatting collector
            /// reading the hook is joined) would discard already-produced output on an exception path
            /// where the query was never cancelled. It is finally cleared in resetOutput() after that
            /// collector has been joined, so the hook is never mutated while that thread reads it.
            armResponsiveOutput(*std_out);

            /// The progress indication renders to the terminal through `tty_buf`, so those writes
            /// must stay responsive to cancellation as well: on a terminal that stopped draining,
            /// the first Ctrl+C would otherwise hang in a progress-bar write, or in the progress
            /// clear that precedes every output flush (see initOutputFormat), instead of
            /// cancelling the query. Once cancellation is requested, further progress rendering is
            /// discarded - it is decorative and nothing is reading the stuck terminal anyway. The
            /// hook shares std_out's lifetime discipline: re-pointed and finally cleared in
            /// resetOutput().
            if (tty_buf)
                armDecorativeOutput(*tty_buf);

            /// Allow cancellation during query analysis (e.g. scalar subqueries).
            /// For TCP connections this is handled by receivePacketsExpectCancel;
            /// for local connections this callback checks the signal handler flag.
            connection->setCancelCallback([this]() { return query_interrupt_handler.cancelled(); });

            /// A non-`LocalFormatError` from receiveResult() otherwise unwinds out of this scope
            /// and disarms query_interrupt_handler before processParsedSingleQuery() performs its
            /// outer resetOutput(). Keep the handler armed for that reset: it may still have to
            /// flush a format footer through a slow terminal, pager, or `INTO OUTFILE ... AND
            /// STDOUT` sink, and its cancellation hooks are what make that flush interruptible.
            /// The normal EndOfStream path already calls resetOutput() itself.
            auto receiveResultAndResetOutputOnException = [&]
            {
                try
                {
                    receiveResult(parsed_query, signals_before_stop, settings[Setting::partial_result_on_first_cancel]);
                }
                catch (...)
                {
                    try
                    {
                        resetOutput();
                    }
                    catch (...)
                    {
                        /// Ok: preserve the exception from receiveResult(). resetOutput() records
                        /// its own output error in client_exception when appropriate.
                        tryLogCurrentException(__PRETTY_FUNCTION__);
                    }
                    throw;
                }
            };

            try
            {
                /// A failure before this point is purely local and leaves the connection in
                /// sync. The flag is cleared on the successful completion of the query
                /// (see `processParsedSingleQuery`).
                armResynchronizationAndSendQuery([&]
                {
                    connection->sendQuery(
                        connection_parameters.timeouts,
                        query,
                        query_parameters,
                        client_context->getCurrentQueryId(),
                        query_processing_stage,
                        settings_to_send,
                        &client_context->getClientInfo(),
                        true,
                        {},
                        [&](const Progress & progress) { onProgress(progress); });
                });

                if (send_external_tables)
                    sendExternalTables(parsed_query);
            }
            catch (const NetException &)
            {
                if (!out_file_if_truncated.empty())
                    cleanupTempFile(parsed_query, out_file);

                // We still want to attempt to process whatever we already received or can receive (socket receive buffer can be not empty)
                receiveResultAndResetOutputOnException();

                /// receiveResult() can return without an EndOfStream when the connection has
                /// already been torn down. Flush while the handler is still armed before
                /// propagating the original network exception.
                resetOutput();
                throw;
            }

            receiveResultAndResetOutputOnException();

            /// The teardown flushes in resetOutput() honor a late Ctrl+C (discarding the rest of
            /// the pending output) and latch it into `cancelled` there, while the output can still
            /// be affected. Do not sample the interrupt handler again here: the teardown has
            /// already finished, so a signal arriving at this point cannot touch any output, and
            /// treating it as a cancellation would only send the fully written temporary file of
            /// `INTO OUTFILE ... TRUNCATE` below into cleanupTempFile, silently discarding a
            /// successful result without even printing "Query was cancelled.".
            if (!out_file_if_truncated.empty())
            {
                /// Replace the target file only on success. On an error the result is incomplete,
                /// and on a cancellation the write hooks may have discarded a part of the output,
                /// so the temporary file can be torn - do not publish it over the existing target.
                if (have_error || cancelled)
                    cleanupTempFile(parsed_query, out_file);
                else
                    performAtomicRename(parsed_query, out_file_if_truncated);
            }

            break;
        }
        catch (const Exception & e)
        {
            if (!out_file_if_truncated.empty())
                cleanupTempFile(parsed_query, out_file);

            /// Retry when the server said "Client should retry" and no rows
            /// has been received yet.
            if (!cancelled && processed_rows_from_blocks == 0 && e.code() == ErrorCodes::DEADLOCK_AVOIDED && --retries_left)
            {
                error_stream << "Got a transient error from the server, will"
                        << " retry (" << retries_left << " retries left)";
            }
            else
            {
                throw;
            }
        }
    }
    chassert(retries_left > 0);
}


/// Receives and processes packets coming from server.
/// Also checks if query execution should be cancelled.
void ClientBase::receiveResult(ASTPtr parsed_query, Int32 signals_before_stop, bool partial_result_on_first_cancel)
{
    /// The connection may already be torn down — e.g. `sendQuery` failed to
    /// write the query to a server that died mid-transfer and called
    /// `disconnect()`, after which `processOrdinaryQuery` calls us in a
    /// best-effort attempt to drain remaining data. With the receive side
    /// gone there is nothing to poll for; bail out so we don't call
    /// `connection->poll()` (and friends) on a disconnected connection.
    if (!connection->isConnected())
        return;

    // TODO: get the poll_interval from commandline.
    const auto receive_timeout = connection_parameters.timeouts.receive_timeout;
    constexpr size_t default_poll_interval = 1000000; /// in microseconds
    constexpr size_t min_poll_interval = 5000; /// in microseconds
    const size_t poll_interval
        = std::max(min_poll_interval, std::min<size_t>(receive_timeout.totalMicroseconds(), default_poll_interval));

    bool break_on_timeout = connection->getConnectionType() != IServerConnection::Type::LOCAL;

    std::exception_ptr local_format_error;

    startKeystrokeInterceptorIfExists();
    SCOPE_EXIT({ stopKeystrokeInterceptorIfExists(); });

    while (true)
    {
        Stopwatch receive_watch(CLOCK_MONOTONIC_COARSE);

        while (true)
        {
            /// Has the Ctrl+C been pressed and thus the query should be cancelled?
            /// If this is the case, inform the server about it and receive the remaining packets
            /// to avoid losing sync.
            if (!cancelled)
            {
                if (partial_result_on_first_cancel && query_interrupt_handler.cancelled_status() == signals_before_stop - 1)
                {
                    sendCancel();
                    /// First cancel reading request was sent. Next requests will only be with a full cancel
                    partial_result_on_first_cancel = false;
                }
                else if (query_interrupt_handler.cancelled())
                {
                    cancelQuery();
                }
                else
                {
                    double elapsed = receive_watch.elapsedSeconds();
                    if (break_on_timeout && elapsed > receive_timeout.totalSeconds())
                    {
                        PreformattedMessage error_message = PreformattedMessage::create
                        (
                            "Timeout exceeded while receiving data from server. Waited for {} seconds, timeout is {} seconds.",
                            static_cast<size_t>(elapsed),
                            receive_timeout.totalSeconds()
                        );

                        client_exception = std::make_unique<Exception>(error_message, ErrorCodes::TIMEOUT_EXCEEDED);
                        have_error = true;

                        cancelQuery();
                    }
                }
            }

            /// The output format may write in a background thread (squashing in `Pretty` formats). If that
            /// write has failed (for example, the output pipe is broken), stop now: the query may have
            /// produced all of its output already, and the next write would happen only at its end.
            /// Handle it like any other local format error: cancel the query on the server and keep
            /// receiving packets until the end, otherwise the query keeps running on the server.
            if (output_format && !local_format_error)
            {
                try
                {
                    output_format->checkBackgroundError();
                }
                catch (...)
                {
                    local_format_error_happened = true;
                    local_format_error = std::make_exception_ptr(
                        LocalFormatError(getCurrentExceptionMessageAndPattern(print_stack_trace), getCurrentExceptionCode()));
                    sendCancel(local_format_error);
                }
            }

            /// Poll for changes after a cancellation check, otherwise it never reached
            /// because of progress updates from server.

            if (connection->poll(poll_interval))
                break;
        }

        try
        {
            if (!receiveAndProcessPacket(parsed_query, cancelled))
                break;
        }
        catch (const LocalFormatError & e)
        {
            /// Remember the first exception.
            if (!local_format_error)
                local_format_error = std::current_exception();

            /// Failing to open the primary INTO OUTFILE sink after an interrupt is a hard local
            /// cancellation. In particular, with partial_result_on_first_cancel the first signal
            /// would otherwise only send the stage-one Cancel and onEndOfStream() would still run
            /// the success epilogue despite there being no result sink left to receive that partial
            /// result.
            if (e.code() == ErrorCodes::QUERY_WAS_CANCELLED)
                cancelled = true;

            sendCancel(std::current_exception());
        }
    }

    if (local_format_error)
        std::rethrow_exception(local_format_error);

    if (cancelled && is_interactive && !cancelled_printed.exchange(true))
        printCancellationMessage("Query was cancelled.");
}


/// Receive a part of the result, or progress info or an exception and process it.
/// Returns true if one should continue receiving packets.
/// Output of result is suppressed if query was cancelled.
bool ClientBase::receiveAndProcessPacket(ASTPtr parsed_query, bool cancelled_)
{
    Packet packet = connection->receivePacket();

    switch (packet.type)
    {
        case Protocol::Server::Data:
            if (!cancelled_)
                onData(packet.block, parsed_query);
            return true;

        case Protocol::Server::Progress:
            onProgress(packet.progress);
            return true;

        case Protocol::Server::ProfileInfo:
            onProfileInfo(packet.profile_info);
            return true;

        case Protocol::Server::Totals:
            if (!cancelled_)
                onTotals(packet.block, parsed_query);
            return true;

        case Protocol::Server::Extremes:
            if (!cancelled_)
                onExtremes(packet.block, parsed_query);
            return true;

        case Protocol::Server::Exception:
            onReceiveExceptionFromServer(std::move(packet.exception));
            return false;

        case Protocol::Server::Log:
            onLogData(packet.block);
            return true;

        case Protocol::Server::EndOfStream:
            onEndOfStream();
            return false;

        case Protocol::Server::ProfileEvents:
            onProfileEvents(packet.block);
            return true;

        case Protocol::Server::TimezoneUpdate:
            onTimezoneUpdate(packet.server_timezone);
            return true;

        default:
            throw Exception(
                ErrorCodes::UNKNOWN_PACKET_FROM_SERVER, "Unknown packet {} from server {}", packet.type, connection->getDescription());
    }
}


void ClientBase::onProgress(const Progress & value)
{
    if (!progress_indication.updateProgress(value))
    {
        // Just a keep-alive update.
        return;
    }

    /// Tracks inserted rows for server-side operations like INSERT ... SELECT where data bypasses the client and thus isn't captured in
    // `processed_rows_from_blocks`. We exclude `read_rows` to avoid incorrect counting:
    ///   - INSERT ... SELECT is an INSERT operation, so counting read rows would be misleading.
    ///   - Pure SELECT would show internal scan count rather than actual results returned to client. SELECT queries already track correct
    //      row count in `processed_rows_from_blocks` and we want `processed_rows_from_progress` to be 0 in such scenario.
    processed_rows_from_progress += value.written_rows;

    if (output_format)
        output_format->onProgress(value);
    else
        pending_progress.incrementPiecewiseAtomically(value);

    /// After a Ctrl+C, do not let a stuck terminal delay the cancellation drain with progress
    /// redraws; see `onProfileEvents`.
    if (need_render_progress && tty_buf && !cancelled && !query_interrupt_handler.interruptedWhileRunning())
    {
        std::unique_lock lock(tty_mutex);
        progress_indication.writeProgress(*tty_buf, lock);
    }
}

void ClientBase::onTimezoneUpdate(const String & tz)
{
    client_context->setSetting("session_timezone", tz);
}


void ClientBase::onEndOfStream()
{
    /// `EndOfStream` terminates the query exchange with the protocol in sync, whatever happens
    /// below or afterwards. This also covers the failures that are recovered by draining the
    /// exchange: a `LocalFormatError` in the middle of a result (`receiveResult` sends `Cancel`
    /// and keeps receiving until the end of the stream) and a client-side failure while sending
    /// the data of an `INSERT` (`processInsertQuery` sends `Cancel` and calls
    /// `receiveEndOfQueryForInsert`). Such a session must not resynchronize the connection with
    /// a round trip: a `Pong` that does not arrive within `sync_request_timeout` is
    /// indistinguishable from a closed connection, and the client would silently reconnect,
    /// losing its temporary tables, current database and session settings.
    connection_needs_resynchronization = false;

    /// resetOutput() must distinguish an interrupt received while the EndOfStream teardown is
    /// flushing its footer from an earlier partial-result interrupt. Take this before the first
    /// teardown write: output_format->finalize() below runs before resetOutput() and can itself
    /// block on a pager or stdout sink.
    const Int32 signals_before_teardown = query_interrupt_handler.receivedSignalCount();
    output_teardown_signal_baseline.store(signals_before_teardown);

    /// The progress display is decorative, unlike the result footer below. If a stage-one
    /// interrupt was already received, do not let clearing a stuck interactive terminal hold up
    /// the cancellation just to preserve a progress escape sequence.
    const bool bound_progress_clear = tty_buf && query_interrupt_handler.interruptedWhileRunning();
    if (bound_progress_clear)
    {
        std::unique_lock lock(tty_mutex);
        tty_buf->setBestEffortFlushBudget(1000);
    }
    SCOPE_EXIT({
        if (bound_progress_clear)
        {
            std::unique_lock lock(tty_mutex);
            tty_buf->setBestEffortFlushBudget(std::nullopt);
        }
    });

    if (need_render_progress && tty_buf)
    {
        std::unique_lock lock(tty_mutex);
        progress_indication.clearProgressOutput(*tty_buf, lock);
    }
    if (need_render_progress_table && tty_buf)
    {
        std::unique_lock lock(tty_mutex);
        progress_table.clearTableOutput(*tty_buf, lock);
    }

    if (output_format)
    {
        /// Do our best to estimate the start of the query so the output format matches the one reported by the server
        bool is_running = false;
        output_format->setStartTime(
            clock_gettime_ns(CLOCK_MONOTONIC) - static_cast<UInt64>(progress_indication.elapsedSeconds() * 1000000000), is_running);

        try
        {
            output_format->finalize();
        }
        catch (...)
        {
            /// Format should be reset to make it work for subsequent query
            /// (otherwise it will throw again in resetOutput())
            output_format.reset();
            throw;
        }
    }

    resetOutput(signals_before_teardown);

    if (is_interactive)
    {
        if (cancelled && !cancelled_printed.exchange(true))
            printCancellationMessage("Query was cancelled.");
        else if (!written_first_block)
        {
            /// A query that produced no result blocks (an `INSERT`, a DDL statement, an empty
            /// `SELECT`) still prints its success epilogue to the interactive terminal - which
            /// may be exactly what is stuck. After a Ctrl+C, route it through the same bounded
            /// best-effort path as the cancellation diagnostics. Otherwise this is ordinary
            /// success output and must not be lossy - a slow-but-draining sink (e.g. a pipe whose
            /// reader starts late) has to receive it - so write it through `std_out` with the
            /// responsive hook armed: it waits for the sink as long as needed, and a Ctrl+C
            /// received while it waits (the interrupt handler is still armed here) discards the
            /// line instead of hanging the client on a stuck terminal. The pager cleanup in
            /// `resetOutput` disarms the handler, but `stopQuery` latches an earlier Ctrl+C into
            /// `query_received_interrupt`, so consult it as well.
            if (cancelled || query_received_interrupt || query_interrupt_handler.interruptedWhileRunning() || !std_out)
            {
                printMessageBestEffort("Ok.");
            }
            else
            {
                output_stream.flush();
                const auto interrupted = [this]() { return query_interrupt_handler.interruptedWhileRunning(); };
                std_out->setCancellationHook(interrupted, interrupted);
                SCOPE_EXIT({ std_out->setCancellationHook({}); });
                writeCString("Ok.\n", *std_out);
                std_out->next();
            }
        }
    }
}


void ClientBase::onProfileEvents(Block & block)
{
    const auto rows = block.rows();
    if (rows == 0)
        return;

    if (getName() == "local" || isEmbeeddedClient() || server_revision >= DBMS_MIN_PROTOCOL_VERSION_WITH_INCREMENTAL_PROFILE_EVENTS)
    {
        const auto & array_thread_id = typeid_cast<const ColumnUInt64 &>(*block.getByName("thread_id").column).getData();
        const auto & names = typeid_cast<const ColumnString &>(*block.getByName("name").column);
        const auto & host_names = typeid_cast<const ColumnString &>(*block.getByName("host_name").column);
        const auto & array_values = typeid_cast<const ColumnInt64 &>(*block.getByName("value").column).getData();

        std::string_view user_time_name = ProfileEvents::getName(ProfileEvents::UserTimeMicroseconds);
        std::string_view system_time_name = ProfileEvents::getName(ProfileEvents::SystemTimeMicroseconds);
        std::string_view throttler_sleep_name = ProfileEvents::getName(ProfileEvents::ThrottlerSleepMicroseconds);
        std::string_view scheduler_io_read_wait_name = ProfileEvents::getName(ProfileEvents::SchedulerIOReadWaitMicroseconds);
        std::string_view scheduler_io_write_wait_name = ProfileEvents::getName(ProfileEvents::SchedulerIOWriteWaitMicroseconds);
        std::string_view os_read_bytes_name = ProfileEvents::getName(ProfileEvents::OSReadBytes);
        std::string_view os_write_bytes_name = ProfileEvents::getName(ProfileEvents::OSWriteBytes);
        std::string_view s3_read_bytes_name = ProfileEvents::getName(ProfileEvents::ReadBufferFromS3Bytes);
        std::string_view s3_write_bytes_name = ProfileEvents::getName(ProfileEvents::WriteBufferFromS3Bytes);
        std::string_view azure_read_bytes_name = ProfileEvents::getName(ProfileEvents::ReadBufferFromAzureBytes);
        std::string_view azure_write_bytes_name = ProfileEvents::getName(ProfileEvents::WriteBufferFromAzureBytes);
        std::string_view http_rw_bytes_name = ProfileEvents::getName(ProfileEvents::ReadWriteBufferFromHTTPBytes);
        std::string_view http_write_bytes_name = ProfileEvents::getName(ProfileEvents::WriteBufferFromHTTPBytes);
        std::string_view network_send_bytes_name = ProfileEvents::getName(ProfileEvents::NetworkSendBytes);
        std::string_view network_receive_bytes_name = ProfileEvents::getName(ProfileEvents::NetworkReceiveBytes);
        /// `NetworkSendBytes` and `NetworkReceiveBytes` do not count the sockets of streaming exchanges.
        std::string_view exchange_send_bytes_name = ProfileEvents::getName(ProfileEvents::StreamingExchangeSendBytes);
        std::string_view exchange_receive_bytes_name = ProfileEvents::getName(ProfileEvents::StreamingExchangeReceiveBytes);

        HostToTimesMap thread_times;
        for (size_t i = 0; i < rows; ++i)
        {
            auto thread_id = array_thread_id[i];
            std::string host_name{host_names.getDataAt(i)};

            /// In ProfileEvents packets thread id 0 specifies common profiling information
            /// for all threads executing current query on specific host. So instead of summing per thread
            /// consumption it's enough to look for data with thread id 0.
            if (thread_id != THREAD_GROUP_ID)
                continue;

            auto event_name = names.getDataAt(i);
            auto value = array_values[i];

            /// Ignore negative time delta or memory usage just in case.
            if (value < 0)
                continue;

            /// These are `INCREMENT` rows, and the server may coalesce several queued
            /// snapshots of the same remote host into one packet, so sum them up:
            /// keeping only the last delta would understate the CPU time relative to
            /// the "waited" figure below, which covers the whole interval.
            if (event_name == user_time_name)
                thread_times[host_name].user_ms += value;
            else if (event_name == system_time_name)
                thread_times[host_name].system_ms += value;
            /// Time the query spent blocked in throttlers or waiting for the IO scheduler
            /// (workload resource requests), summed up into a single "waited" figure.
            else if (event_name == throttler_sleep_name || event_name == scheduler_io_read_wait_name || event_name == scheduler_io_write_wait_name)
                thread_times[host_name].waited_us += value;
            else if (
                event_name == os_read_bytes_name || event_name == s3_read_bytes_name || event_name == azure_read_bytes_name
                || event_name == os_write_bytes_name || event_name == s3_write_bytes_name || event_name == azure_write_bytes_name
                || event_name == http_rw_bytes_name || event_name == http_write_bytes_name
                || event_name == network_send_bytes_name || event_name == network_receive_bytes_name
                || event_name == exchange_send_bytes_name || event_name == exchange_receive_bytes_name)
                thread_times[host_name].io_bytes += value;
            /// The rows below are `GAUGE` snapshots and can also come in several rows for one host:
            /// from several queued snapshots of one source, or from several shards on one server.
            /// Summing would multiply one source's usage by the number of coalesced snapshots,
            /// and the packet carries no per-source identifier to tell the two cases apart, so
            /// keep the gauge semantics and take the maximum. For several shards on one host this
            /// shows the usage of the largest one.
            else if (event_name == MemoryTracker::USAGE_EVENT_NAME)
                thread_times[host_name].memory_usage = std::max(thread_times[host_name].memory_usage, static_cast<UInt64>(value));
            else if (event_name == MemoryTracker::PEAK_USAGE_EVENT_NAME)
                thread_times[host_name].peak_memory_usage = std::max(thread_times[host_name].peak_memory_usage, value);
            /// Keep the literal in sync with TemporaryDataOnDiskScope::USAGE_EVENT_NAME.
            else if (event_name == "TemporaryDataOnDiskUsage")
                thread_times[host_name].temp_data_on_disk_usage = std::max(thread_times[host_name].temp_data_on_disk_usage, static_cast<UInt64>(value));
        }
        progress_indication.updateThreadEventData(thread_times);
        progress_table.updateTable(block);

        /// After a Ctrl+C, keep updating the counters above but skip the periodic decorative writes
        /// (here and for the deferred profile events below): the terminal may be exactly what is
        /// stuck, and a write that waits for it can take as long as the period of these packets, so
        /// `LocalConnection` would always have the next one due and never advance the cancelled query.
        const bool interrupted = cancelled || query_interrupt_handler.interruptedWhileRunning();

        if (need_render_progress && tty_buf && !interrupted)
        {
            std::unique_lock lock(tty_mutex);
            progress_indication.writeProgress(*tty_buf, lock);
        }
        if (need_render_progress_table && tty_buf && !interrupted)
        {
            bool toggle_enabled = getClientConfiguration().getBool("enable-progress-table-toggle", true);
            std::unique_lock lock(tty_mutex);
            progress_table.writeTable(*tty_buf, lock, progress_table_toggle_on.load(), toggle_enabled, false);
        }

        /// Read at the use site: the client config file is loaded after the command line
        /// options are processed, so an early read would miss the value from the file.
        /// `print-profile-events` is an enable-only flag (no CLI form to disable it), so the
        /// CLI-derived `profile_events.print` and the config value combine with OR; the config
        /// layer already carries the CLI flag (see `addOptionsToTheClientConfiguration`).
        if (profile_events.print || getClientConfiguration().getBool("print-profile-events", false))
        {
            profile_events.delay_ms = getClientConfiguration().getUInt64("profile-events-delay-ms", 0);
            /// When the log sink is unavailable - its open was interrupted by a `Ctrl+C`, see
            /// `initLogsOutputStream` - keep accumulating the events instead of printing them, so
            /// nothing is lost if the sink becomes available again before the query ends.
            /// After a Ctrl+C, defer them as well, for the same reason as the progress writes above.
            /// The deferred events are printed by the bounded flush after the query.
            if (!interrupted && profile_events.watch.elapsedMilliseconds() >= profile_events.delay_ms && initLogsOutputStream())
            {
                /// We need to restart the watch each time we flushed these events
                profile_events.watch.restart();
                if (need_render_progress && tty_buf)
                {
                    std::unique_lock lock(tty_mutex);
                    progress_indication.clearProgressOutput(*tty_buf, lock);
                }
                if (need_render_progress_table && tty_buf)
                {
                    std::unique_lock lock(tty_mutex);
                    progress_table.clearTableOutput(*tty_buf, lock);
                }
                /// The accumulator may hold events deferred while the sink was unavailable (or
                /// while the delay had not elapsed): merge the current packet into it and print
                /// the whole accumulator, so a recovered sink emits the deferred events instead
                /// of silently dropping them.
                if (!profile_events.last_block.empty())
                {
                    incrementProfileEventsBlock(profile_events.last_block, block);
                    logs_out_stream->writeProfileEvents(profile_events.last_block);
                }
                else
                {
                    logs_out_stream->writeProfileEvents(block);
                }
                logs_out_stream->flush();

                profile_events.last_block = {};
            }
            else
            {
                incrementProfileEventsBlock(profile_events.last_block, block);
            }
        }
    }
}


/// Flush all buffers.
void ClientBase::resetOutput(std::optional<Int32> signals_before_teardown)
{
    /// Capture the fallback baseline before *any* teardown write. Some exceptional callers enter
    /// here without an explicit baseline, and both the progress clear below and formatter
    /// finalization can block on an output sink. A Ctrl+C in that window must be treated as a
    /// teardown cancellation rather than folded into the baseline.
    const Int32 teardown_signal_baseline = signals_before_teardown.value_or(query_interrupt_handler.receivedSignalCount());
    output_teardown_signal_baseline.store(teardown_signal_baseline);
    SCOPE_EXIT({ output_teardown_signal_baseline.store(-1); });

    /// When resetOutput() runs as the outer teardown in processParsedSingleQuery(), the interrupt
    /// handler is already stopped (its SCOPE_EXIT in processOrdinaryQuery()/processInsertQuery()
    /// fires when those return, before this call) and the per-query cancellation hook on tty_buf has
    /// already been cleared by the inner resetOutput(). The decorative progress writes to tty_buf
    /// below (the clearTableOutput() here and the progress-clearing callback reached from
    /// std_out_wrapper->finalize()) would then use a plain blocking write and could hang the client
    /// on a stuck terminal, with the first Ctrl+C no longer honored (it can only force an abrupt
    /// exit once the handler is stopped). These writes are purely decorative, so bound them with a
    /// best-effort budget - as cancelQuery() does for its clears: they still erase the progress
    /// indication on a live terminal and are dropped after a short wait on a stuck one. Only tty_buf
    /// is budgeted; the real output through std_out (including the format footer) keeps its
    /// responsive cancellation hook, so nothing already produced is lost. The armed in-query path
    /// The same treatment is needed while the handler is still armed but a stage-one interrupt
    /// has already been counted before this teardown started - the exceptional teardown paths
    /// (onReceiveExceptionFromServer() and the receiveResult() cleanup catch) reach here in
    /// exactly that state with `partial_result_on_first_cancel`. The hook on tty_buf (see
    /// armDecorativeOutput) already stops waiting for a terminal with no room in that state, but
    /// it does not drop the buffered bytes before the query is cancelled, so a terminal that
    /// accepts data slowly could still hold the decorative clears. onEndOfStream() bounds its own
    /// progress clear for the same reason; there is nothing to lose here either, because tty_buf
    /// only ever carries the progress indication, never result data.
    const bool bound_teardown_tty_writes
        = tty_buf && (!query_interrupt_handler.isRunning() || query_interrupt_handler.interruptedWhileRunning());
    /// onEndOfStream() may have installed a budget already and still needs it after this call
    /// returns, so restore the previous value instead of dropping the budget outright.
    std::optional<UInt64> previous_tty_flush_budget;
    if (bound_teardown_tty_writes)
    {
        std::unique_lock lock(tty_mutex);
        previous_tty_flush_budget = tty_buf->getBestEffortFlushBudget();
        tty_buf->setBestEffortFlushBudget(1000);
    }
    SCOPE_EXIT({
        if (bound_teardown_tty_writes)
        {
            std::unique_lock lock(tty_mutex);
            tty_buf->setBestEffortFlushBudget(previous_tty_flush_budget);
        }
    });

    auto handle_exception = [this]
    {
        if (!have_error)
        {
            client_exception
                = std::make_unique<Exception>(getCurrentExceptionMessageAndPattern(print_stack_trace), getCurrentExceptionCode());
            have_error = true;
        }
    };

    try
    {
        if (need_render_progress_table && tty_buf)
        {
            std::unique_lock lock(tty_mutex);
            progress_table.clearTableOutput(*tty_buf, lock);
        }
    }
    catch (...)
    {
        /// The terminal may be gone, e.g. a closed session of the client embedded into the server.
        handle_exception();
    }

    /// Order is important: format, compression, file

    /// This finalize() flushes any pending formatted bytes through std_out / the pager / the
    /// `INTO OUTFILE ... AND STDOUT` stdout buffer, all of which still carry the live cancellation
    /// hook installed for the query (it cannot be re-pointed yet: the parallel-formatting collector
    /// that also reads it is only joined by this very finalize()/the reset() below, and re-pointing
    /// it while that thread reads it would be a data race). On an exception path the interrupt
    /// handler is already stopped, so the hook must not treat that as a cancellation and discard the
    /// already-produced output - that is exactly what the hook's cancelledWhileRunning() guard ensures.
    try
    {
        /// The format takes no more writes once a buffer it writes into is canceled, e.g. after the terminal of the embedded client is gone.
        if (output_format && !output_buffer_canceled)
            output_format->finalize();
    }
    catch (...)
    {
        /// We need to make sure we continue resetting output_format (will stop threads on parallel output)
        /// as well as cleaning other output related setup
        handle_exception();
    }

    output_format.reset();
    pending_progress.reset();

    /// The cancellation-hook predicates read output_teardown_signal_baseline, which was recorded
    /// before output_format->finalize() above. Thus an earlier stage-one interrupt cannot abort a
    /// footer or another teardown flush, while a fresh Ctrl+C remains responsive. Keeping the same
    /// hook object is also necessary until output_format.reset() joins the parallel formatter.
    SCOPE_EXIT({
        if (std_out)
            std_out->setCancellationHook({});
        if (tty_buf)
            tty_buf->setCancellationHook({});
        select_into_file_and_stdout_buf.reset();
    });

    /// out_file_buf wraps std_out_wrapper (via a raw pointer), so it must be finalized
    /// first to flush remaining data (e.g. the gzip footer) into std_out_wrapper.
    if (out_file_buf)
    {
        if (out_file_buf->isCanceled() || output_buffer_canceled)
            out_file_buf->cancel();
        else
            out_file_buf->finalize();
    }
    out_file_buf.reset();

    if (std_out_wrapper)
    {
        if (std_out_wrapper->isCanceled())
            std_out_wrapper.reset();
        else
            std_out_wrapper->finalize();
    }
    std_out_wrapper.reset();

    logs_out_stream.reset();

    /// Drop the tracked terminal-facing log sink before the buffer it points into is destroyed; the
    /// next initLogsOutputStream() (including the trailing profile-events flush) re-establishes it.
    logs_out_terminal_buf = nullptr;

    out_logs_buf.reset();

    /// A Ctrl+C that arrived during the teardown flushes above (or during the format finalize
    /// preceding them) was honored by the write hooks - the rest of the pending output was
    /// discarded - but it never became query state: the receive loop that promotes an interrupt
    /// into `cancelled` via cancelQuery() has already finished by the time these flushes run.
    /// Promote it here, before the later logic consults `cancelled`. Otherwise the pager wait
    /// below would block as if nothing was cancelled, processOrdinaryQuery() would publish a
    /// partially flushed `INTO OUTFILE ... TRUNCATE` target as a success, and the
    /// "Query was cancelled." message would not be printed.
    /// A signal received *during* the teardown counts even when it does not exhaust the signal
    /// budget: the responsive write path already gave up on it, and no stage-one `Cancel` can be
    /// sent from here anymore, so waiting for a second Ctrl+C would leave the client stuck.
    if (!cancelled && query_interrupt_handler.cancelledOrInterruptedSince(teardown_signal_baseline))
        cancelled = true;

    if (pager_cmd)
    {
        pager_cmd->in.close();

        /// Wait for the pager to finish by polling, not with the blocking ShellCommand::wait():
        /// that call sits in waitpid() and retries on EINTR (see ShellCommand::tryWaitImpl), so a
        /// first Ctrl+C arriving once the wait has started would not be observed until a second
        /// signal or an external kill. Between the non-blocking checks, sample the live interrupt
        /// state and latch it into `cancelled`, which also stops the wait - the pager process
        /// itself is then terminated by the ShellCommand destructor (see
        /// terminate_in_destructor_strategy). A Ctrl+C that raced in before this loop is caught by
        /// its first iteration, so no separate pre-wait re-check is needed.
        while (!cancelled && !pager_cmd->waitIfProccesTerminated())
        {
            if (query_interrupt_handler.cancelledOrInterruptedSince(teardown_signal_baseline))
            {
                cancelled = true;
                break;
            }

            sleepForMilliseconds(50);
        }

        if (SIG_ERR == signal(SIGPIPE, SIG_DFL))
            throw ErrnoException(ErrorCodes::CANNOT_SET_SIGNAL_HANDLER, "Cannot set signal handler for SIGPIPE");
        if (SIG_ERR == signal(SIGQUIT, SIG_DFL))
            throw ErrnoException(ErrorCodes::CANNOT_SET_SIGNAL_HANDLER, "Cannot set signal handler for SIGQUIT");

        setupSignalHandler();
    }
    const bool had_pager = pager_cmd != nullptr;
    pager_cmd = nullptr;

    /// With a pager the result went to the pager's input, so `std_out` only holds diagnostics
    /// still buffered for it (e.g. profile events with `--server_logs_file=-`). Their cancellation
    /// hook is inert by now: `setupSignalHandler` above has disarmed the interrupt handler. After a
    /// Ctrl+C the terminal may be exactly what is stuck, so bound this flush like the post-query
    /// epilogue does instead of waiting for the terminal indefinitely.
    const bool bound_final_flush = had_pager && (cancelled || query_received_interrupt) && isBlockingCapableSink(std_out->getFD());
    std::optional<UInt64> previous_std_out_flush_budget;
    if (bound_final_flush)
    {
        previous_std_out_flush_budget = std_out->getBestEffortFlushBudget();
        std_out->setBestEffortFlushBudget(1000);
    }
    SCOPE_EXIT({
        if (bound_final_flush)
            std_out->setBestEffortFlushBudget(previous_std_out_flush_budget);
    });

    if (connection)
        connection->onQueryOutputReleased();

    std_out->next();
}


/// Receive the block that serves as an example of the structure of table where data will be inserted.
bool ClientBase::receiveSampleBlock(Block & out, ColumnsDescription & columns_description, ASTPtr parsed_query, bool wait_for_timezone_update)
{
    bool received_sample = false;
    while (true)
    {
        Packet packet = connection->receivePacket();

        switch (packet.type)
        {
            case Protocol::Server::Data:
                out = packet.block;
                if (!wait_for_timezone_update)
                    return true;
                received_sample = true;
                break;

            case Protocol::Server::Exception:
                onReceiveExceptionFromServer(std::move(packet.exception));
                return false;

            case Protocol::Server::Log:
                onLogData(packet.block);
                break;

            case Protocol::Server::TableColumns:
                columns_description = ColumnsDescription::parse(packet.columns_description);
                return receiveSampleBlock(out, columns_description, parsed_query, wait_for_timezone_update);

            case Protocol::Server::TimezoneUpdate:
                onTimezoneUpdate(packet.server_timezone);
                if (received_sample)
                    return true;
                wait_for_timezone_update = false;
                break;

            /// A subquery executed while the server is still analysing the query reports progress and
            /// profile events, so these can arrive before the header block. They are informational here.
            case Protocol::Server::Progress:
                onProgress(packet.progress);
                break;

            case Protocol::Server::ProfileEvents:
                onProfileEvents(packet.block);
                break;

            default:
                throw NetException(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                    "Unexpected packet from server (expected Data, Exception, Log, TableColumns, TimezoneUpdate, "
                    "Progress or ProfileEvents, got {})",
                    Protocol::Server::toString(packet.type));
        }
    }
}


void ClientBase::setInsertionTable(const ASTInsertQuery & insert_query)
{
    if (!client_context->hasInsertionTable())
    {
        if  (insert_query.table)
        {
            String table = insert_query.table->as<ASTIdentifier &>().shortName();
            if (!table.empty())
            {
                String database = insert_query.database ? insert_query.database->as<ASTIdentifier &>().shortName() : "";
                client_context->setInsertionTable(StorageID(database, table));
            }
        }
        else if (insert_query.table_function)
        {
            String table_function = insert_query.table_function->as<ASTFunction &>().name;
            client_context->setInsertionTable(StorageID(ITableFunction::getDatabaseName(), table_function));
        }
    }
}


namespace
{
/// Returns false when stdin is unreadable (closed fd, broken pipe, etc.)
/// because callers use this as a probe: "is there extra stdin data for this INSERT?"
/// An unreadable stdin simply means there is no extra data, not an error to report.
bool isStdinNotEmptyAndValid(ReadBuffer & std_in)
{
    try
    {
        return !std_in.eof();
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR)
            return false;
        throw;
    }
}

enum class StdinState
{
    Data,
    EndOfFile,
    Ambiguous,
};

/// Checks stdin without blocking. An open pipe/socket with neither data nor EOF is
/// ambiguous: it can be an intentionally unused inherited stdin or a delayed writer.
/// Callers decide whether that is valid for their particular INSERT source.
///
/// Error handling mirrors `isStdinNotEmptyAndValid`: an unreadable stdin (closed fd,
/// `POLLNVAL`, or `POLLERR` without `POLLIN`) is reported as end of file rather than
/// failing the INSERT.
/// Genuine `poll` failures (`ret < 0` after retrying `EINTR`) indicate system-level
/// problems (`EFAULT`/`EINVAL`/`ENOMEM`) and are surfaced as exceptions instead of
/// being silently swallowed.
StdinState getStdinStateNonBlocking(ReadBuffer & std_in, int fd)
{
    if (std_in.hasPendingData())
        return StdinState::Data;

    struct pollfd pfd{};
    pfd.fd = fd;
    pfd.events = POLLIN;
    pfd.revents = 0;

    int ret = 0;
    do
    {
        ret = poll(&pfd, 1, 0);
    }
    while (ret < 0 && errno == EINTR);

    if (ret < 0)
        throw ErrnoException(ErrorCodes::CANNOT_POLL, "Cannot poll stdin");

    if (ret == 0)
        return StdinState::Ambiguous;

    if (pfd.revents & POLLNVAL)
        return StdinState::EndOfFile;

    /// `POLLERR` or `POLLHUP` do not imply that no bytes remain readable: e.g. a socket
    /// whose peer sent data and then reset the connection reports `POLLIN | POLLERR | POLLHUP`,
    /// and the data is still readable. Check `POLLIN` first, so such data is not ignored.
    if (pfd.revents & POLLIN)
        return StdinState::Data;

    if (pfd.revents & (POLLERR | POLLHUP))
        return StdinState::EndOfFile;

    return StdinState::Ambiguous;
}
}


void ClientBase::processInsertQuery(String query, ASTPtr parsed_query)
{
    if (!query_parameters.empty()
        && connection->getServerRevision(connection_parameters.timeouts) < DBMS_MIN_PROTOCOL_VERSION_WITH_PARAMETERS)
    {
        /// Replace ASTQueryParameter with ASTLiteral for prepared statements.
        ReplaceQueryParameterVisitor visitor(query_parameters);
        visitor.visit(parsed_query);

        /// Get new query after substitutions.
        if (visitor.getNumberOfReplacedParameters())
            query = parsed_query->formatWithSecretsOneLine();
        chassert(!query.empty());
    }

    /// Process the query that requires transferring data blocks to the server.
    const auto & parsed_insert_query = parsed_query->as<ASTInsertQuery &>();
    if ((!parsed_insert_query.data && !parsed_insert_query.infile) && (is_interactive || (!stdin_is_a_tty && !isStdinNotEmptyAndValid(*std_in))))
    {
        const auto & settings = client_context->getSettingsRef();
        if (settings[Setting::throw_if_no_data_to_insert])
            throw Exception(ErrorCodes::NO_DATA_TO_INSERT, "No data to insert");
        return;
    }

    if (isEmbeeddedClient() && parsed_insert_query.infile)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Reading from INFILE is disabled when you are running client embedded into server.");

    query_interrupt_handler.start();
    SCOPE_EXIT({
        if (query_interrupt_handler.receivedSignalCount() > 0)
            query_received_interrupt = true;
        query_interrupt_handler.stop();
    });

    /// Arm the cancellation hook on `std_out` as well, even though an INSERT streams no result set
    /// through it: the interactive `Cancelling query.` / `Query was cancelled.` diagnostics are
    /// written best-effort through `std_out` (see printCancellationMessage), and on a terminal that
    /// bounded write is only guaranteed not to block when `std_out` holds its private non-blocking
    /// descriptor - which is created the first time a cancellation hook is installed on it (see
    /// WriteBufferFromFileDescriptor::setCancellationHook). Without arming it here, the very first
    /// interactive INSERT into a terminal that stopped draining would have no such descriptor yet,
    /// so the diagnostic would fall back to the blocking tty path and could re-hang the first
    /// Ctrl+C - exactly the stuck-terminal case the PR fixes for SELECT. The hook shares the same
    /// lifetime discipline as in processOrdinaryQuery: it goes inert once query_interrupt_handler is
    /// stopped and is finally cleared by the next resetOutput().
    if (std_out)
        armResponsiveOutput(*std_out);

    /// Progress for an INSERT (e.g. reading an INFILE) is rendered through `tty_buf` as well -
    /// keep it responsive to cancellation, for the same reason as in processOrdinaryQuery.
    if (tty_buf)
        armDecorativeOutput(*tty_buf);

    /// `query` may have been rewritten from JSON to SQL above; pin the transport dialect to match
    /// before sending so the server parses it the same way the client did.
    /// Must run before `settingsWithoutCompatibilityDerived` snapshots the settings, so the pinned
    /// `dialect` is included in the settings sent to the server.
    pinOutboundDialect(query);

    const auto settings_without_compat = settingsWithoutCompatibilityDerived();
    const Settings * settings_to_send
        = settings_without_compat ? &*settings_without_compat : &client_context->getSettingsRef();

    /// The query exchange starts here - see the comment at the same place of `processOrdinaryQuery`.
    armResynchronizationAndSendQuery([&]
    {
        connection->sendQuery(
            connection_parameters.timeouts,
            query,
            query_parameters,
            client_context->getCurrentQueryId(),
            query_processing_stage,
            settings_to_send,
            &client_context->getClientInfo(),
            true,
            {},
            [&](const Progress & progress) { onProgress(progress); });
    });

    try
    {
        if (send_external_tables)
            sendExternalTables(parsed_query);

        startKeystrokeInterceptorIfExists();
        SCOPE_EXIT({ stopKeystrokeInterceptorIfExists(); });

        /// The server sends its `session_timezone` with the structure of the data it reads through `input`
        /// (also for RETURNING); it must be applied before the data is parsed in other threads.
        ASTPtr input_function;
        if (parsed_insert_query.select)
            parsed_insert_query.tryFindInputFunction(input_function);
        const bool wait_for_timezone_update = (input_function || parsed_insert_query.returning)
            && connection->getConnectionType() != IServerConnection::Type::LOCAL
            && connection->getServerRevision(connection_parameters.timeouts) >= DBMS_MIN_PROTOCOL_VERSION_WITH_TIMEZONE_UPDATES;

        /// Receive description of table structure.
        Block sample;
        ColumnsDescription columns_description;
        if (receiveSampleBlock(sample, columns_description, parsed_query, wait_for_timezone_update))
        {
            /// If structure was received (thus, server has not thrown an exception),
            /// send our data with that structure.
            setInsertionTable(parsed_insert_query);

            sendData(sample, columns_description, parsed_query);
            receiveEndOfQueryForInsert(parsed_query);
        }
    }
    catch (...)
    {
        /// Wrap cleanup in try-catch to prevent connection errors
        /// (e.g., NETWORK_ERROR from sendCancel) from replacing
        /// the original exception (e.g., a parsing error with row number).
        try
        {
            if (sendCancel(std::current_exception()))
                receiveEndOfQueryForInsert(parsed_query);
        }
        catch (const std::exception &) // NOLINT(bugprone-empty-catch)
        {
        }

        /// The result of `INSERT ... RETURNING` may have left `output_format` alive with a pending
        /// footer. Flush it here, while `query_interrupt_handler` is still armed, as
        /// `processOrdinaryQuery` does in `receiveResultAndResetOutputOnException`: otherwise the
        /// outer `resetOutput` in `processParsedSingleQuery` would flush it after the handler is
        /// stopped, and a Ctrl+C could no longer interrupt that flush to a stuck sink.
        try
        {
            resetOutput();
        }
        catch (...)
        {
            /// Ok: preserve the original exception. `resetOutput` records its own output error
            /// in `client_exception` when appropriate.
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
        throw;
    }
}


void ClientBase::sendData(Block & sample, const ColumnsDescription & columns_description, ASTPtr parsed_query)
{
    /// Get columns description from variable or (if it was empty) create it from sample.
    auto columns_description_for_query = columns_description.empty() ? ColumnsDescription(sample.getNamesAndTypesList()) : columns_description;
    if (columns_description_for_query.empty())
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Column description is empty and it can't be built from sample from table. "
                        "Cannot execute query.");
    }

    /// If INSERT data must be sent.
    auto * parsed_insert_query = parsed_query->as<ASTInsertQuery>();
    if (!parsed_insert_query)
        return;

    /// If it's clickhouse-local, and the input data reading is already baked into the query pipeline,
    /// don't read the data again here. This happens in some cases (e.g. input() table function) but not others (e.g. INFILE).
    if (!connection->isSendDataNeeded())
        return;

    /// `FROM INFILE` names the data source, so stdin is not read for it. Do not even check stdin then: the check waits
    /// for data or EOF, so an open pipe would block the query.
    /// Inline data is a complete payload of an INSERT, so an open inherited stdin must not prevent executing it:
    /// use a non-blocking check and append stdin only when it already has data. When there is no other data source,
    /// use the blocking check as before.
    bool have_data_in_stdin = false;
    if (!parsed_insert_query->infile && !is_interactive && !stdin_is_a_tty)
    {
        if (parsed_insert_query->data)
        {
            const auto stdin_state = getStdinStateNonBlocking(*std_in, stdin_fd);
            have_data_in_stdin = stdin_state == StdinState::Data && isStdinNotEmptyAndValid(*std_in);
        }
        else
            have_data_in_stdin = isStdinNotEmptyAndValid(*std_in);
    }

    if (need_render_progress)
    {
        if (auto * std_in_desc = typeid_cast<ReadBufferFromFileDescriptor *>(std_in.get()))
        {
            /// Set total_bytes_to_read for current fd.
            FileProgress file_progress(0, std_in_desc->getFileSize());
            progress_indication.updateProgress(Progress(file_progress));

            /// Set callback to be called on file progress.
            if (tty_buf)
                progress_indication.setFileProgressCallback(client_context, *tty_buf, tty_mutex);
        }
    }

    /// If data fetched from file (maybe compressed file)
    if (parsed_insert_query->infile)
    {
        if (isEmbeeddedClient())
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Reading from INFILE is disabled when you are running client embedded into server.");

        /// Get name of this file (path to file)
        const auto & in_file_node = parsed_insert_query->infile->as<ASTLiteral &>();
        const auto in_file = in_file_node.value.safeGet<std::string>();

        std::string compression_method;
        /// Compression method can be specified in query
        if (parsed_insert_query->compression)
        {
            const auto & compression_method_node = parsed_insert_query->compression->as<ASTLiteral &>();
            compression_method = compression_method_node.value.safeGet<std::string>();
        }

        String current_format = parsed_insert_query->format;
        if (current_format.empty())
            current_format = FormatFactory::instance().getFormatFromFileName(in_file);
        /// `input_format` / `format` settings override the FORMAT for input (mirrors
        /// `getSourceFromASTInsertQuery`).
        if (const auto & s = client_context->getSettingsRef(); !s[Setting::input_format].value.empty())
            current_format = s[Setting::input_format];
        else if (!s[Setting::format].value.empty())
            current_format = s[Setting::format];

        /// Create temporary storage file, to support globs and parallel reading
        /// StorageFile doesn't support ephemeral/materialized/alias columns.
        /// We should change ephemeral columns to ordinary and ignore materialized/alias columns.
        ColumnsDescription columns_for_storage_file;
        for (const auto & [name, _] : columns_description_for_query.getInsertable())
        {
            ColumnDescription column = columns_description_for_query.get(name);
            column.default_desc.kind = ColumnDefaultKind::Default;
            columns_for_storage_file.add(std::move(column));
        }

        if (parsed_insert_query->columns)
        {
            auto columns = processColumnTransformers(client_context->getCurrentDatabase(), client_context->getInsertionTable(), columns_for_storage_file, parsed_insert_query->columns);
            ColumnsDescription reordered_description{};
            for (const auto & col_name : columns->children)
            {
                auto col = columns_for_storage_file.get(col_name->getColumnName());
                reordered_description.add(std::move(col));
            }

            columns_for_storage_file = std::move(reordered_description);
        }

        StorageFile::CommonArguments args{
            WithContext(client_context),
            parsed_insert_query->table_id,
            current_format,
            getFormatSettings(client_context),
            compression_method,
            columns_for_storage_file,
            ConstraintsDescription{},
            String{},
            {},
        };
        StoragePtr storage = std::make_shared<StorageFile>(StorageFile::FileSource::parse(in_file, client_context), args);
        storage->startup();
        SelectQueryInfo query_info;

        try
        {
            auto metadata = storage->getInMemoryMetadataPtr(client_context, false);
            QueryPlan plan;
            storage->read(
                plan,
                sample.getNames(),
                storage->getStorageSnapshot(metadata, client_context),
                query_info,
                client_context,
                {},
                client_context->getSettingsRef()[Setting::max_block_size],
                getNumberOfCPUCoresToUse());

            auto builder = plan.buildQueryPipeline(QueryPlanOptimizationSettings(client_context), BuildQueryPipelineSettings(client_context));

            QueryPlanResourceHolder resources;
            auto pipe = QueryPipelineBuilder::getPipe(std::move(*builder), resources);

            sendDataFromPipe(
                std::move(pipe),
                parsed_query,
                /*have_more_data=*/ false);
        }
        catch (Exception & e)
        {
            e.addMessage("data for INSERT was parsed from file");
            throw;
        }
    }
    else if (parsed_insert_query->data)
    {
        /// Send data contained in the query.
        ReadBufferFromMemory data_in(parsed_insert_query->data, parsed_insert_query->end - parsed_insert_query->data);
        try
        {
            sendDataFrom(data_in, sample, columns_description_for_query, parsed_query, have_data_in_stdin);
            if (have_data_in_stdin && !cancelled)
                sendDataFromStdin(sample, columns_description_for_query, parsed_query);
        }
        catch (Exception & e)
        {
            /// The following query will use data from input
            //      "INSERT INTO data FORMAT TSV\n " < data.csv
            //  And may be pretty hard to debug, so add information about data source to make it easier.
            e.addMessage("data for INSERT was parsed from query");
            throw;
        }
        // Remember where the data ended. We use this info later to determine
        // where the next query begins.
        parsed_insert_query->end = parsed_insert_query->data + data_in.count();
    }
    else if (!is_interactive)
    {
        sendDataFromStdin(sample, columns_description_for_query, parsed_query);
    }
    else
        throw Exception(ErrorCodes::NO_DATA_TO_INSERT, "No data to insert");
}


void ClientBase::sendDataFrom(ReadBuffer & buf, Block & sample, const ColumnsDescription & columns_description, ASTPtr parsed_query, bool have_more_data)
{
    String current_format = "Values";

    /// Data format can be specified in the INSERT query.
    if (const auto * insert = parsed_query->as<ASTInsertQuery>())
    {
        if (!insert->format.empty())
            current_format = insert->format;
    }

    const Settings & settings = client_context->getSettingsRef();

    /// `input_format` / `format` settings override the FORMAT for input (mirrors
    /// `getSourceFromASTInsertQuery` on the server), so `--input-format` / an in-query
    /// `SETTINGS input_format = ...` take effect on the native client's INSERT-with-data path.
    if (!settings[Setting::input_format].value.empty())
        current_format = settings[Setting::input_format];
    else if (!settings[Setting::format].value.empty())
        current_format = settings[Setting::format];

    /// Setting value from cmd arg overrides one from config.
    size_t insert_format_max_block_size_rows = settings[Setting::max_insert_block_size].changed
        ? settings[Setting::max_insert_block_size]
        : insert_format_max_block_size_rows_from_config.value_or(settings[Setting::max_insert_block_size]);

    size_t insert_format_max_block_size_bytes = settings[Setting::max_insert_block_size_bytes].changed
        ? settings[Setting::max_insert_block_size_bytes]
        : insert_format_max_block_size_bytes_from_config.value_or(settings[Setting::max_insert_block_size_bytes]);

    size_t insert_format_min_block_size_rows = settings[Setting::min_insert_block_size_rows].changed
        ? settings[Setting::min_insert_block_size_rows]
        : insert_format_min_block_size_rows_from_config.value_or(settings[Setting::min_insert_block_size_rows]);

    size_t insert_format_min_block_size_bytes = settings[Setting::min_insert_block_size_bytes].changed
        ? settings[Setting::min_insert_block_size_bytes]
        : insert_format_min_block_size_bytes_from_config.value_or(settings[Setting::min_insert_block_size_bytes]);

    auto source = client_context->getInputFormat(
        current_format,
        buf,
        sample,
        insert_format_max_block_size_rows,
        std::nullopt,
        insert_format_max_block_size_bytes,
        insert_format_min_block_size_rows,
        insert_format_min_block_size_bytes);
    Pipe pipe(source);

    if (columns_description.hasDefaults())
    {
        pipe.addSimpleTransform([&](const SharedHeader & header)
        {
            return std::make_shared<AddingDefaultsTransform>(header, columns_description, *source, client_context);
        });
    }

    sendDataFromPipe(std::move(pipe), parsed_query, have_more_data);
}

void ClientBase::sendDataFromPipe(Pipe && pipe, ASTPtr parsed_query, bool have_more_data)
{
    QueryPipeline pipeline(std::move(pipe));
    PullingAsyncPipelineExecutor executor(pipeline);

    /// Concurrency control in client is not required
    pipeline.setConcurrencyControl(false);

    if (need_render_progress)
    {
        pipeline.setProgressCallback([this](const Progress & progress){ onProgress(progress); });
    }

    Block block;
    while (executor.pull(block))
    {
        if (!cancelled && query_interrupt_handler.cancelled())
        {
            cancelQuery();
            executor.cancel();
            return;
        }

        /// Check if server send Log packet
        receiveLogsAndProfileEvents(parsed_query);

        /// `receiveLogsAndProfileEvents` may have cancelled the query itself (a Ctrl+C while the
        /// result of `INSERT ... RETURNING` was being received). The server has been sent `Cancel`
        /// then, so no more `Data` must follow: stop reading the input and drain the response.
        if (cancelled)
        {
            executor.cancel();
            return;
        }

        /// Check if server send Exception packet
        auto packet_type = connection->checkPacket(0);
        if (packet_type && *packet_type == Protocol::Server::Exception)
        {
            /**
             * We're exiting with error, so it makes sense to kill the
             * input stream without waiting for it to complete.
             */
            executor.cancel();
            return;
        }

        if (!block.empty())
        {
            connection->sendData(block, /* name */"", /* scalar */false);
            processed_rows_from_blocks += block.rows();
        }
    }

    if (!have_more_data)
        connection->sendData({}, "", false);
}

void ClientBase::sendDataFromStdin(Block & sample, const ColumnsDescription & columns_description, ASTPtr parsed_query)
{
    /// Send data read from stdin.
    try
    {
        if (default_input_compression_method != CompressionMethod::None)
            std_in = wrapReadBufferWithCompressionMethod(
                std::move(std_in), default_input_compression_method,
                /*zstd_window_log_max=*/ 0, client_context->getSettingsRef()[Setting::snappy_mode]);
        sendDataFrom(*std_in, sample, columns_description, parsed_query);
    }
    catch (Exception & e)
    {
        e.addMessage("data for INSERT was parsed from stdin");
        throw;
    }
}


/// Process Log packets, used when inserting data by blocks.
/// Also process the result of INSERT ... RETURNING, which is sent by the server while it receives the data.
void ClientBase::receiveLogsAndProfileEvents(ASTPtr parsed_query)
{
    auto packet_type = connection->checkPacket(0);

    while (packet_type && (*packet_type == Protocol::Server::Log
            || *packet_type == Protocol::Server::ProfileEvents
            || *packet_type == Protocol::Server::TimezoneUpdate
            || *packet_type == Protocol::Server::Data
            || *packet_type == Protocol::Server::Totals
            || *packet_type == Protocol::Server::Extremes
            || *packet_type == Protocol::Server::ProfileInfo
            || *packet_type == Protocol::Server::Progress))
    {
        /// The result of `INSERT ... RETURNING` can be large. After Ctrl+C, cancel the query on
        /// the server and stop formatting the result, like `receiveResult` does.
        if (!cancelled && query_interrupt_handler.cancelled())
            cancelQuery();

        receiveAndProcessPacket(parsed_query, cancelled);
        packet_type = connection->checkPacket(0);
    }
}


/// Process Log packets and the result of INSERT ... RETURNING, exit when receive Exception or EndOfStream
bool ClientBase::receiveEndOfQueryForInsert(ASTPtr parsed_query)
{
    /// Wait for packets in bounded intervals, to notice Ctrl+C while the server is still producing
    /// the result of `INSERT ... RETURNING` (see `receiveResult`).
    const auto receive_timeout = connection_parameters.timeouts.receive_timeout;
    /// A zero `receive_timeout` disables the receive deadline (as for a blocking `receivePacket`),
    /// so poll in default intervals only to notice Ctrl+C.
    const bool has_receive_deadline = receive_timeout.totalMicroseconds() > 0;
    constexpr size_t default_poll_interval = 1000000; /// in microseconds
    constexpr size_t min_poll_interval = 5000; /// in microseconds
    const size_t poll_interval = has_receive_deadline
        ? std::max(min_poll_interval, std::min<size_t>(receive_timeout.totalMicroseconds(), default_poll_interval))
        : default_poll_interval;
    Stopwatch receive_watch(CLOCK_MONOTONIC_COARSE);

    while (true)
    {
        /// After Ctrl+C, cancel the query on the server and receive the remaining packets without
        /// formatting the result, to keep the connection in sync. Discarding the output alone (the
        /// cancellation hook of `std_out`) would not stop the query on the server.
        if (!cancelled && query_interrupt_handler.cancelled())
            cancelQuery();

        /// `LocalConnection::poll` advances the query itself and returns `false` once no query is in
        /// flight (e.g. a failure after the query is over), while its `receivePacket` then reports
        /// `EndOfStream` at once - so do not wait on it, and it does not block in `receivePacket`
        /// for longer than an executor timeout anyway.
        /// `Connection::poll` looks only at the socket and the read buffer, not at a packet type
        /// that was already read by `checkPacket` (`receiveLogsAndProfileEvents` peeks at the next
        /// packet this way, and it may be the final `EndOfStream`). Do not wait for more data then,
        /// or the client waits for `receive_timeout` with the packet already in hand.
        if (connection->getConnectionType() != IServerConnection::Type::LOCAL && !connection->hasReadPendingData())
        {
            if (!connection->poll(poll_interval))
            {
                /// Keep the receive timeout that a blocking `receivePacket` would apply.
                double elapsed = receive_watch.elapsedSeconds();
                if (has_receive_deadline && receive_watch.elapsedMicroseconds() > static_cast<UInt64>(receive_timeout.totalMicroseconds()))
                    throw NetException(ErrorCodes::TIMEOUT_EXCEEDED,
                        "Timeout exceeded while receiving data from server. Waited for {} seconds, timeout is {} seconds.",
                        static_cast<size_t>(elapsed), receive_timeout.totalSeconds());
                continue;
            }
        }
        receive_watch.restart();

        Packet packet = connection->receivePacket();

        switch (packet.type)
        {
            case Protocol::Server::Data:
                if (!cancelled)
                    onData(packet.block, parsed_query);
                break;

            case Protocol::Server::Totals:
                if (!cancelled)
                    onTotals(packet.block, parsed_query);
                break;

            case Protocol::Server::Extremes:
                if (!cancelled)
                    onExtremes(packet.block, parsed_query);
                break;

            case Protocol::Server::ProfileInfo:
                onProfileInfo(packet.profile_info);
                break;

            case Protocol::Server::EndOfStream:
                onEndOfStream();
                return true;

            case Protocol::Server::Exception:
                onReceiveExceptionFromServer(std::move(packet.exception));
                /// We cannot be sure that in case of exception all data had been sent to the server
                /// and we either need to send Cancel or disconnect, disconnect is more stable.
                connection->disconnect();
                return false;

            case Protocol::Server::Log:
                onLogData(packet.block);
                break;

            case Protocol::Server::Progress:
                onProgress(packet.progress);
                break;

            case Protocol::Server::ProfileEvents:
                onProfileEvents(packet.block);
                break;

            case Protocol::Server::TimezoneUpdate:
                onTimezoneUpdate(packet.server_timezone);
                break;

            default:
                throw NetException(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                    "Unexpected packet from server (expected Exception, EndOfStream, Log, Progress, ProfileEvents, Data, Totals, Extremes or ProfileInfo. Got {})",
                    Protocol::Server::toString(packet.type));
        }
    }
}

bool ClientBase::sendCancel(std::exception_ptr exception_ptr)
{
    if (!connection->isConnected())
    {
        /// This is a `stderr` diagnostic and must stay on `stderr`: routing it to `std_out` would
        /// mix it into the result data stream of a batch client or an `INTO OUTFILE ... AND STDOUT`
        /// query. But it still must not be a raw blocking `error_stream <<` write: `sendCancel` runs
        /// at the very start of `cancelQuery` (the first Ctrl+C), and on the default interactive
        /// client `stderr` is the same PTY as the stuck output sink, so a plain blocking write here
        /// could park that first Ctrl+C before cancellation is latched. Use a bounded best-effort
        /// write to `stderr` instead: on a live sink it appears immediately, on a stuck one it is
        /// dropped after a short wait (nothing is reading that sink anyway).
        String message = "Cannot send Cancel due to connection is lost";
        if (exception_ptr)
            message += ": " + getExceptionMessage(exception_ptr, /*with_stacktrace=*/ true);
        message += '\n';

        WriteBufferFromFileDescriptor stderr_buf(stderr_fd);
        stderr_buf.writeBestEffort(message, /*timeout_ms*/ 1000);
        stderr_buf.finalize();
        return false;
    }
    else
    {
        connection->sendCancel();
        return true;
    }
}

void ClientBase::printMessageBestEffort(std::string_view message)
{
    /// `std_out` always wraps the same descriptor `output_stream` writes to - the constructor
    /// takes them as a single paired (fd, stream) argument, for both the standalone client
    /// (`STDOUT_FILENO`/`std::cout`) and `ClientEmbedded` (the pty/pipe descriptor and its
    /// matching stream) - so the message is always routed through the best-effort bounded path:
    /// on a live sink it appears immediately, on a stuck one it is dropped after a short wait,
    /// since nothing is reading that sink anyway. A sink that cannot block (a regular file, or a
    /// non-terminal device such as `/dev/full`) stays on the ordinary path, so that a real write
    /// error is not silently swallowed by the lossy best-effort discipline (see isBlockingCapableSink).
    if (std_out && isBlockingCapableSink(std_out->getFD()))
    {
        /// Every interactive print to output_stream ends with std::endl, so this flush is normally
        /// a no-op; it keeps the output ordered if anything is still buffered there.
        output_stream.flush();
        std_out->writeBestEffort(String(message) + '\n', /*timeout_ms*/ 1000);
        return;
    }

    output_stream << message << std::endl;
}

void ClientBase::printCancellationMessage(std::string_view message)
{
    /// These diagnostics accompany a Ctrl+C, when the output sink may be exactly what is stuck
    /// (e.g. a terminal that stopped draining - the very case the cancellation hook on `std_out`
    /// handles, see #22426): an ordinary blocking write of the diagnostic to that sink would then
    /// hang the client right after the result-set write was successfully aborted.
    printMessageBestEffort(message);
}

void ClientBase::printErrorReport(std::string_view message) const
{
    /// Only a query that received an interrupt signal takes the bounded path, exactly like the
    /// post-query epilogue: on a live sink the report appears immediately, on a stuck one it is
    /// dropped after a short wait, since nothing is reading that sink anyway. Otherwise, and for a
    /// sink that cannot block (a regular file, see isBlockingCapableSink), the report is written
    /// with the ordinary blocking write, so that it is never lost.
    if ((cancelled || query_received_interrupt) && isBlockingCapableSink(stderr_fd))
    {
        /// Keep the report ordered after anything still buffered in the streams on `stderr`.
        error_stream.flush();
        /// musl defines `stderr` as `(stderr)` which triggers `-Wdisabled-macro-expansion`.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"
        /// The flush is best-effort: a failure here must not prevent the report below.
        (void)std::fflush(stderr);
#pragma clang diagnostic pop
        WriteBufferFromFileDescriptor stderr_buf(stderr_fd);
        stderr_buf.writeBestEffort(message, /*timeout_ms*/ 1000);
        stderr_buf.finalize();
        return;
    }

    /// `error_stream` is the stream paired with `stderr_fd`: `std::cerr` for the standalone client
    /// and `clickhouse-local`, the session's own stream for `ClientEmbedded`.
    error_stream << message;
    error_stream.flush();
}

void ClientBase::cancelQuery()
{
    sendCancel();

    stopKeystrokeInterceptorIfExists();

    /// Clear the progress indication with bounded writes: the terminal may be exactly what is
    /// stuck (see printCancellationMessage), and these clears run after cancellation has been
    /// requested, so tty_buf's cancellation hook would discard them outright. A bounded
    /// best-effort write still erases the progress bar/table on a live terminal - so the
    /// "Cancelling query." diagnostic below lands on a clean line - and is dropped after a short
    /// wait on a stuck one.
    if ((need_render_progress || need_render_progress_table) && tty_buf)
    {
        std::unique_lock lock(tty_mutex);
        tty_buf->setBestEffortFlushBudget(1000);
        SCOPE_EXIT({ tty_buf->setBestEffortFlushBudget(std::nullopt); });
        if (need_render_progress)
            progress_indication.clearProgressOutput(*tty_buf, lock);
        if (need_render_progress_table)
            progress_table.clearTableOutput(*tty_buf, lock);
    }

    if (is_interactive)
        printCancellationMessage("Cancelling query.");

    cancelled = true;
}

void ClientBase::processParsedSingleQuery(
    std::string_view query_,
    ASTPtr parsed_query,
    bool & is_async_insert_with_inlined_data,
    size_t insert_query_without_data_length)
{
    resetOutput();
    have_error = false;
    error_code = 0;
    cancelled = false;
    cancelled_printed = false;
    query_received_interrupt = false;
    local_format_error_happened = false;
    client_exception.reset();
    server_exception.reset();
    client_context->setInsertionTable(StorageID::createEmpty());

    /// Generate a fresh query_id for each query, unless the user fixed it with `--query_id`.
    /// In batch mode we only do this when we are going to print the query_id, so that the printed
    /// value matches the one actually used for execution (otherwise the server generates its own).
    if (is_interactive || (echo_query_id && query_id.empty()))
        client_context->setCurrentQueryId("");

    if (echo_query_id)
    {
        for (const auto & query_id_format : query_id_formats)
        {
            writeString(query_id_format.first, *std_out);
            writeString(fmt::format(fmt::runtime(query_id_format.second), fmt::arg("query_id", client_context->getCurrentQueryId())), *std_out);
            writeChar('\n', *std_out);
            std_out->next();
        }
    }

    if (const auto * create_user_query = parsed_query->as<ASTCreateUserQuery>())
    {
        if (!create_user_query->attach && !create_user_query->authentication_methods.empty())
        {
            for (const auto & authentication_method : create_user_query->authentication_methods)
            {
                auto password = authentication_method->getPassword();

                if (password)
                    client_context->getAccessControl().checkPasswordComplexityRules(*password);
            }
        }
    }

    processed_rows_from_blocks = 0;
    processed_rows_from_progress = 0;
    written_first_block = false;
    progress_indication.resetProgress();
    progress_table.resetTable();
    profile_events.watch.restart();
    /// The trailing flush at the end of this function clears the accumulator on both of its
    /// paths, but an exception escaping the query can skip it - do not let a stale block from
    /// the failed query be printed under this one.
    profile_events.last_block = {};

    {
        /// Temporarily apply query settings to context.
        Settings old_settings = client_context->getSettingsRef();
        SCOPE_EXIT_SAFE({
            try
            {
                /// We need to park ParallelFormating threads,
                /// because they can use settings from global context
                /// and it can lead to data race with `setSettings`
                resetOutput();
            }
            catch (...)
            {
                if (!have_error)
                {
                    client_exception = std::make_unique<Exception>(getCurrentExceptionMessageAndPattern(print_stack_trace), getCurrentExceptionCode());
                    have_error = true;
                }
            }
            client_context->setSettings(old_settings);
            connection->setFormatSettings(getNativeWireFormatSettings(client_context));
        });
        /// Capture whether this query was parsed via the `clickhouse_json` dialect or a SQL `SET` escape *before* applying any
        /// in-query `SET` (which may change `dialect`/`enable_json_ast_dialect`). The outbound
        /// transport dialect is pinned to match the outbound text in `pinOutboundDialect`.
        current_query_parsed_as_json_dialect = client_context->getSettingsRef()[Setting::dialect] == Dialect::clickhouse_json;
        current_query_is_set_escape = !current_query_parsed_as_json_dialect
            && client_context->getSettingsRef()[Setting::dialect] != Dialect::clickhouse
            && client_context->getSettingsRef()[Setting::dialect] != Dialect::trino
            && client_context->getSettingsRef()[Setting::dialect] != Dialect::logsql
            && parsed_query->as<ASTSetQuery>();
        const Field parse_dialect = client_context->getSettingsRef().get("dialect");
        const Field parse_json_ast_gate = client_context->getSettingsRef().get("enable_json_ast_dialect");
        const Field parse_trino_gate = client_context->getSettingsRef().get("enable_trino_dialect");
        const Field parse_logsql_gate = client_context->getSettingsRef().get("enable_logsql_dialect");
        InterpreterSetQuery::applySettingsFromQuery(parsed_query, client_context);
        /// Remember only the values this query's own `SETTINGS` clause changed: those are pinned back for
        /// the outbound query. A setting the query left alone is not pinned, so what
        /// `applySettingsFromServerIfNeeded` applies below (e.g. the user's profile `dialect`) is sent as is.
        const auto changed_by_query = [&](const String & name, const Field & parse_value) -> std::optional<Field>
        {
            if (client_context->getSettingsRef().get(name) == parse_value)
                return std::nullopt;
            return parse_value;
        };
        current_query_parse_dialect = changed_by_query("dialect", parse_dialect);
        current_query_parse_json_ast_gate = changed_by_query("enable_json_ast_dialect", parse_json_ast_gate);
        current_query_parse_trino_gate = changed_by_query("enable_trino_dialect", parse_trino_gate);
        current_query_parse_logsql_gate = changed_by_query("enable_logsql_dialect", parse_logsql_gate);

        /// Deliberately without a round trip: this runs before every query. The only case that needs
        /// the stronger check is a session that continues after a failed query - the protocol can be
        /// desynchronized then, and the server can be closing the connection without the client
        /// having noticed it yet.
        if (connection_needs_resynchronization)
            resynchronizeConnectionAfterError();
        else if (!connection->checkConnectedWithoutRoundTrip())
            connect();

        connection->setFormatSettings(getNativeWireFormatSettings(client_context));
        applySettingsFromServerIfNeeded(); // after connect() and applySettingsFromQuery()

        /// With `use_client_time_zone`, DateTime string literals must be interpreted in the client time
        /// zone. The client parses synchronous INSERT literals itself, but literals interpreted server-side
        /// (asynchronous INSERT, SELECT) rely on `session_timezone`. Seed it with the client time zone unless
        /// the user set `session_timezone` explicitly. This is transient (reverted with the other query
        /// settings below), so it tracks per-query `use_client_time_zone` changes in both directions.
        if (!client_local_timezone.empty()
            && client_context->getSettingsRef()[Setting::use_client_time_zone]
            && !client_context->getSettingsRef().isChanged("session_timezone"))
            client_context->setSetting("session_timezone", client_local_timezone);

        ASTPtr input_function;
        const auto * insert = parsed_query->as<ASTInsertQuery>();
        if (insert && insert->select)
            insert->tryFindInputFunction(input_function);

        /// When the user explicitly requested inline insert data mode (via `--inline-insert-data` or
        /// `send_table_structure_on_insert_with_inline_data = 0`), it takes precedence over `async_insert`
        /// on the client side: both paths send the data inline with the query, and the explicit user choice
        /// determines which client-side flow (and rejection message) applies.
        bool is_inline_insert_data = (inline_insert_data || !client_context->getSettingsRef()[Setting::send_table_structure_on_insert_with_inline_data])
            && insert && insert->hasInlinedData() && !insert->select;

        /// Update async_insert after applying settings from server
        is_async_insert_with_inlined_data = client_context->getSettingsRef()[Setting::async_insert]
            && insert && insert->hasInlinedData() && !is_inline_insert_data;

        if (is_async_insert_with_inlined_data)
        {
            auto stdin_state = StdinState::EndOfFile;
            if (!is_interactive && !stdin_is_a_tty)
                stdin_state = getStdinStateNonBlocking(*std_in, stdin_fd);

            const bool have_data_in_stdin = stdin_state == StdinState::Data && isStdinNotEmptyAndValid(*std_in);
            bool have_external_data = have_data_in_stdin || insert->infile;

            if (have_external_data)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Processing async inserts with both inlined and external data (from stdin or infile) is not supported");
        }

        if (is_inline_insert_data)
        {
            auto stdin_state = StdinState::EndOfFile;
            if (!is_interactive && !stdin_is_a_tty)
                stdin_state = getStdinStateNonBlocking(*std_in, stdin_fd);

            const bool have_data_in_stdin = stdin_state == StdinState::Data && isStdinNotEmptyAndValid(*std_in);
            bool have_external_data = have_data_in_stdin || insert->infile;

            if (have_external_data)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Processing inline insert data with both inlined and external data (from stdin or infile) is not supported");
        }

        String query;
        /// An INSERT query may have the data that follows query text.
        /// Send part of the query without data, because data will be sent separately.
        /// But for asynchronous inserts or inline insert data mode we don't extract data,
        /// because it's needed to be done on server side.
        if (insert && insert->data && !is_async_insert_with_inlined_data && !is_inline_insert_data && insert_query_without_data_length)
            query = query_.substr(0, insert_query_without_data_length);
        else
            query = query_;

        /// INSERT query for which data transfer is needed (not an INSERT SELECT or input()) is processed separately.
        if (insert && (!insert->select || input_function) && (!is_async_insert_with_inlined_data || input_function) && !is_inline_insert_data)
        {
            /// The reader format for `input()` can come from the query `FORMAT` clause or from the
            /// `input_format` / `format` settings (mirrors `getSourceFromASTInsertQuery`); only reject
            /// when none of them is set.
            if (input_function && insert->format.empty()
                && client_context->getSettingsRef()[Setting::input_format].value.empty()
                && client_context->getSettingsRef()[Setting::format].value.empty())
                throw Exception(ErrorCodes::INVALID_USAGE_OF_INPUT, "FORMAT must be specified for function input()");

            processInsertQuery(query, parsed_query);
        }
        else
            processOrdinaryQuery(query, parsed_query);
    }

    /// Do not change context (current DB, settings) in case of an exception.
    if (!have_error)
    {
        /// The query exchange has completed cleanly, so the protocol is in sync
        /// (the flag was armed when the query was sent).
        connection_needs_resynchronization = false;

        if (const auto * set_query = parsed_query->as<ASTSetQuery>())
        {
            /// Resolve query parameters used as setting values, e.g. `SET max_threads = {threads:UInt64}`.
            SettingsChanges changes = set_query->changes;
            replaceQueryParametersInSettingsChanges(changes, client_context->getQueryParameters());

            /// Save all changes in settings to avoid losing them if the connection is lost.
            for (const auto & change : changes)
            {
                if (change.name != "profile")
                    client_context->applySettingChange(change);
            }
            client_context->resetSettingsToDefaultValue(set_query->default_settings);

            /// Query parameters inside SET queries should be also saved on the client side
            ///  to override their previous definitions set with --param_* arguments
            ///  and for substitutions to work inside INSERT ... VALUES queries
            for (const auto & [name, value] : set_query->query_parameters)
                query_parameters.insert_or_assign(name, value);

            client_context->addQueryParameters(NameToNameMap{set_query->query_parameters.begin(), set_query->query_parameters.end()});
        }
        if (parsed_query->as<ASTUseQuery>())
        {
            /// `USE {db:Identifier}` keeps the database name in a query parameter, so the parsed AST
            /// carries an empty name until the parameters are substituted (which the server does when
            /// it executes the query). Substitute them on the client side as well, otherwise the
            /// client would remember an empty default database and silently reset the current database
            /// when it has to re-establish a lost connection.
            ASTPtr use_query = parsed_query->clone();
            ReplaceQueryParameterVisitor(client_context->getQueryParameters()).visit(use_query);
            const String new_database = use_query->as<ASTUseQuery &>().getDatabase();

            /// If the client initiates the reconnection, it takes the settings from the config.
            /// TODO: Revisit
            default_database = new_database;
            getClientConfiguration().setString("database", new_database);
            /// If the connection initiates the reconnection, it uses its variable.
            connection->setDefaultDatabase(new_database);
            /// `database` can also travel as a per-query setting (e.g. when `--database` or a
            /// config/named-connection database was mirrored into the settings packet that ships with
            /// every query). Keep it in sync with the interactive `USE`; otherwise the stale value
            /// would keep being sent and override the database just selected. Only update it when it
            /// was actually set, so we don't introduce a sticky `database` setting for clients that
            /// rely solely on the connection's default database.
            if (cmd_settings->isChanged("database"))
                cmd_settings->set("database", new_database);
            if (client_context->getSettingsRef().isChanged("database"))
                client_context->setSetting("database", new_database);
        }
    }

    /// The trailing progress/profile-events rendering below runs after the interrupt handler has
    /// been stopped by the settings-block teardown above, so tty_buf no longer has a live
    /// cancellation hook. Bound its decorative writes (clearing the progress indication/table and
    /// the final progress table) with a best-effort budget so a stuck terminal cannot hang the
    /// client here - the same discipline resetOutput() and cancelQuery() use.
    if (tty_buf)
    {
        std::unique_lock lock(tty_mutex);
        tty_buf->setBestEffortFlushBudget(1000);
    }
    SCOPE_EXIT({
        if (tty_buf)
        {
            std::unique_lock lock(tty_mutex);
            tty_buf->setBestEffortFlushBudget(std::nullopt);
        }
    });

    /// Always print last block (if it was not printed already).
    /// The interrupt handler is stopped by now, so a wait for the sink could not be abandoned by a
    /// Ctrl+C: acquire it fail-close (`wait_for_sink = false`). Otherwise an explicit
    /// `--server_logs_file` naming a FIFO that never got a reader - the events were deferred into
    /// `last_block` because of `profile-events-delay-ms`, or an earlier open reported the sink as
    /// unavailable - would retry forever and hang the client after the result is already delivered.
    /// These are diagnostics, so dropping them is the right trade here.
    if (!profile_events.last_block.empty())
    {
        if (initLogsOutputStream(/*wait_for_sink=*/false))
        {
            if (need_render_progress && tty_buf)
            {
                std::unique_lock lock(tty_mutex);
                progress_indication.clearProgressOutput(*tty_buf, lock);
            }
            if (need_render_progress_table && tty_buf)
            {
                std::unique_lock lock(tty_mutex);
                progress_table.clearTableOutput(*tty_buf, lock);
            }
            /// The interrupt handler is already stopped here, so the log stream's cancellation hook
            /// (armed in initLogsOutputStream) is inert; and in --server_logs_file=- mode this flush hits
            /// std_out after resetOutput() already cleared its hook. After a Ctrl+C the terminal-facing
            /// log sink may be exactly what is stuck, so only in that case bound this trailing flush
            /// with a best-effort budget - the same condition the post-query epilogue below uses.
            /// A query that received no interrupt keeps the ordinary non-lossy write: these events
            /// were explicitly requested, and a slow-but-draining sink (e.g. a pipe whose reader
            /// pauses for longer than the budget) must eventually receive them.
            const bool bound_deferred_flush = logs_out_terminal_buf && (cancelled || query_received_interrupt);
            if (bound_deferred_flush)
                logs_out_terminal_buf->setBestEffortFlushBudget(1000);
            SCOPE_EXIT({
                if (bound_deferred_flush)
                    logs_out_terminal_buf->setBestEffortFlushBudget(std::nullopt);
            });
            logs_out_stream->writeProfileEvents(profile_events.last_block);
            logs_out_stream->flush();
        }

        /// Whether the deferred events were flushed above or the sink stayed unavailable and they
        /// were intentionally dropped (fail-close), the accumulator must not outlive its query:
        /// a block inherited by the next query would attribute this query's counters to it.
        profile_events.last_block = {};
    }

    auto processed_rows = std::max(processed_rows_from_blocks, processed_rows_from_progress);

    /// After a Ctrl+C the post-query epilogue goes to the same stdout/stderr that may still be a
    /// stuck terminal (the very case this feature addresses, #22426), and the interrupt handler is
    /// already stopped here, so a plain blocking write could re-hang the client in the epilogue,
    /// right after the result-set write was made interruptible. Only in that case is the epilogue
    /// written through the bounded best-effort path (as printCancellationMessage does) - it appears
    /// immediately on a live sink and is dropped after a short wait on a stuck one. A query that
    /// received no interrupt signal keeps the ordinary non-lossy writes: a slow-but-draining sink
    /// (e.g. a pipe whose reader starts late) must eventually receive the requested output. A sink
    /// that cannot block (a regular file, or a non-terminal device such as `/dev/full`) also keeps
    /// the ordinary writes, so that a real error such as `ENOSPC` is not silently swallowed.
    const bool bounded_epilogue = cancelled || query_received_interrupt;
    const auto write_epilogue = [&](std::ostream & stream, WriteBufferFromFileDescriptor * fd_buf, std::string_view data)
    {
        if (bounded_epilogue && fd_buf && isBlockingCapableSink(fd_buf->getFD()))
        {
            /// Every write to the stream ends with an explicit "\n" or flush, so this flush is
            /// normally a no-op; it keeps the output ordered if anything is still buffered there.
            stream.flush();
            fd_buf->writeBestEffort(data, /*timeout_ms*/ 1000);
        }
        else
        {
            stream << data;
            stream.flush();
        }
    };

    if (is_interactive)
    {
        /// std_out wraps the same descriptor output_stream writes to, and by now std_out's buffer is
        /// already flushed (the inner resetOutput() ran before this epilogue), so the bounded path of
        /// write_epilogue does not reorder against any pending formatted output. The decorative final
        /// progress table goes through tty_buf, already budgeted above.
        /// The elapsed time is printed with fixed 3-decimal precision to match the
        /// `std::fixed << std::setprecision(3)` the clients set on output_stream at startup.
        WriteBufferFromOwnString summary;
        summary << "\n";
        if (!server_exception || processed_rows != 0)
            summary << processed_rows << " row" << (processed_rows == 1 ? "" : "s") << " in set. ";
        summary << "Elapsed: " << fmt::format("{:.3f}", progress_indication.elapsedSeconds()) << " sec. ";
        progress_indication.writeFinalProgress(summary);

        write_epilogue(output_stream, std_out.get(), summary.str());

        bool toggle_enabled = getClientConfiguration().getBool("enable-progress-table-toggle", true);
        bool show_progress_table = !toggle_enabled || progress_table_toggle_on;
        if (need_render_progress_table && show_progress_table)
        {
            std::unique_lock lock(tty_mutex);
            progress_table.writeFinalTable(*tty_buf, lock);
        }

        write_epilogue(output_stream, std_out.get(), "\n\n");
    }
    /// Collect the stderr-side diagnostics into one string and emit it below with a single write,
    /// bounded after a Ctrl+C like the rest of the epilogue.
    /// The elapsed time is printed with fixed 3-decimal precision to match the
    /// `std::fixed << std::setprecision(3)` the clients set on error_stream at startup.
    String stderr_epilogue;

    if (!is_interactive)
    {
        const auto & config = getClientConfiguration();
        if (config.getBool("print-time-to-stderr", false))
            stderr_epilogue += fmt::format("{:.3f}\n", progress_indication.elapsedSeconds());

        const auto & print_memory_mode = config.getString("print-memory-to-stderr", "");
        /// The value may come from the client config file (e.g. `<print-memory-to-stderr>`), which is
        /// not routed through the `--memory-usage` option parser, so validate it here as well.
        assertMemoryUsageMode(print_memory_mode);
        auto peak_memory_usage = std::max<Int64>(progress_indication.getMemoryUsage().peak, 0);
        if (print_memory_mode == "default")
            stderr_epilogue += fmt::format("{}\n", peak_memory_usage);
        else if (print_memory_mode == "readable")
            stderr_epilogue += formatReadableSizeWithBinarySuffix(peak_memory_usage) + "\n";
    }

    if (!is_interactive && getClientConfiguration().getBool("print-num-processed-rows", false))
        write_epilogue(output_stream, std_out.get(), fmt::format("Processed rows: {}\n", processed_rows));

    /// Optional ASCII `BEL` chime when a query finishes after running for at least
    /// `chime-threshold-seconds`. Emitted on both success and error paths so that a
    /// user attending to other work is alerted when a long-running query completes.
    /// The terminal decides whether to make a sound or a visual flash, based on the
    /// user's terminal preferences.
    ///
    /// Only emit `BEL` when stderr is attached to a terminal. When stderr is
    /// redirected to a file or a pipe (for example when running under
    /// `clickhouse-test` or any other automation), there is no terminal to chime
    /// at, and emitting `BEL` would just contaminate the captured stderr stream.
    /// The default lives here (not in the CLI option) so that a value from the
    /// client config file is not clobbered when the flag is omitted.
    ///
    /// The threshold is checked against the client's own clock rather than
    /// `elapsedSeconds`, which prefers the server-reported time. The server-reported time only
    /// advances when a `Progress` packet arrives, and no final `Progress` packet is sent when a query
    /// fails, so on the error path it is stale by an unbounded amount - enough to skip the chime for a
    /// query that clearly ran past the threshold. The wall-clock time the user waited for is also what
    /// the chime is about.
    UInt64 chime_threshold_seconds = getClientConfiguration().getUInt64("chime-threshold-seconds", 5);
    if (chime_threshold_seconds > 0
        && stderr_is_a_tty
        && progress_indication.clientElapsedSeconds() >= static_cast<double>(chime_threshold_seconds))
    {
        stderr_epilogue += '\x07';
    }

    if (!stderr_epilogue.empty())
    {
        WriteBufferFromFileDescriptor stderr_buf(stderr_fd);
        write_epilogue(error_stream, &stderr_buf, stderr_epilogue);
        stderr_buf.finalize();
    }
}


MultiQueryProcessingStage ClientBase::analyzeMultiQueryText(
    const char *& this_query_begin, const char *& this_query_end, const char * all_queries_end,
    ASTPtr & parsed_query,
    std::unique_ptr<Exception> & current_exception)
{
    if (!is_interactive && cancelled)
        return MultiQueryProcessingStage::QUERIES_END;

    if (this_query_begin >= all_queries_end)
        return MultiQueryProcessingStage::QUERIES_END;

    const char * raw_query_begin = this_query_begin;

    // Remove leading empty newlines and other whitespace, because they
    // are annoying to filter in the query log. This is mostly relevant for
    // the tests.
    while (this_query_begin < all_queries_end && isWhitespaceASCII(*this_query_begin))
        ++this_query_begin;

    if (this_query_begin >= all_queries_end)
        return MultiQueryProcessingStage::QUERIES_END;

    unsigned max_parser_depth = static_cast<unsigned>(client_context->getSettingsRef()[Setting::max_parser_depth]);
    unsigned max_parser_backtracks = static_cast<unsigned>(client_context->getSettingsRef()[Setting::max_parser_backtracks]);

    // If there are only comments left until the end of file, we just
    // stop. The parser can't handle this situation because it always
    // expects that there is some query that it can parse.
    // We can get into this situation because the parser also doesn't
    // skip the trailing comments after parsing a query. This is because
    // they may as well be the leading comments for the next query,
    // and it makes more sense to treat them as such.
    {
        Tokens tokens(this_query_begin, all_queries_end);
        IParser::Pos token_iterator(tokens, max_parser_depth, max_parser_backtracks);
        bool only_comments_left = !token_iterator.isValid();
        if (client_context->getSettingsRef()[Setting::dialect] == Dialect::logsql)
        {
            /// LogsQL queries may start with tokens which the ClickHouse lexer considers erroneous,
            /// e.g. `~"regexp"` or `!error`, so additionally check the end of the input
            /// with the lexer of the dialect itself (it also knows about `# ...` comments).
            only_comments_left = token_iterator->isEnd();
            try
            {
                only_comments_left = only_comments_left || LogsQLLexer(this_query_begin, all_queries_end).isEnd();
            }
            catch (const Exception &) // NOLINT(bugprone-empty-catch)
            {
                /// Malformed input (e.g. an unterminated string): let the parser report it properly.
            }
        }
        if (only_comments_left)
            return MultiQueryProcessingStage::QUERIES_END;
    }

    this_query_end = this_query_begin;
    try
    {
        parsed_query = parseQuery(this_query_end, all_queries_end,
            client_context->getSettingsRef(),
            /*allow_multi_statements=*/ true, raw_query_begin);
    }
    catch (const Exception & e)
    {
        current_exception.reset(e.clone());
        return MultiQueryProcessingStage::PARSING_EXCEPTION;
    }

    if (!parsed_query)
    {
        if (ignore_error)
        {
            if (client_context->getSettingsRef()[Setting::dialect] == Dialect::logsql)
            {
                /// The ClickHouse lexer stops at the first LogsQL-only token (`~`, `!`, ...)
                /// as at an erroneous one, which would resume parsing in the middle of the
                /// failed statement. Skip to the next ';' with the lexer of the dialect itself.
                try
                {
                    LogsQLLexer logsql_lexer(this_query_begin, all_queries_end);
                    while (!logsql_lexer.isEnd() && !logsql_lexer.isKeyword(";"))
                        logsql_lexer.nextToken();
                    this_query_begin = logsql_lexer.isEnd() ? all_queries_end : logsql_lexer.backupState().current;
                }
                catch (const Exception &)
                {
                    /// Malformed input (e.g. an unterminated string): nothing more can be lexed.
                    this_query_begin = all_queries_end;
                }
            }
            else
            {
                Tokens tokens(this_query_begin, all_queries_end);
                IParser::Pos token_iterator(tokens, max_parser_depth, max_parser_backtracks);
                while (token_iterator->type != TokenType::Semicolon && token_iterator.isValid())
                    ++token_iterator;
                this_query_begin = token_iterator->end;
            }

            /// Mirror the per-query reset at the top of `processParsedSingleQuery` so the skip
            /// matches the state a successful query would leave behind. Otherwise stale
            /// exceptions from a prior statement (executed under `ignore_error`) survive and
            /// `Client::main` returns their code as the process exit, even though the loop
            /// elected to skip past the failing query and continue.
            have_error = false;
            error_code = 0;
            client_exception.reset();
            server_exception.reset();

            return MultiQueryProcessingStage::CONTINUE_PARSING;
        }

        return MultiQueryProcessingStage::PARSING_FAILED;
    }

    // INSERT queries may have the inserted data in the query text that follow the query itself, e.g. "insert into t format CSV 1,2". They
    // need special handling.
    // - If the INSERT statement FORMAT is VALUES, we use the VALUES format parser to skip the inserted data until we reach the trailing single semicolon.
    // - Other formats (e.g. FORMAT CSV) are arbitrarily more complex and tricky to parse. For example, we may be unable to distinguish if the semicolon
    //   is part of the data or ends the statement. In this case, we simply assume that the end of the INSERT statement is determined by \n\n (two newlines).
    auto * insert_ast = parsed_query->as<ASTInsertQuery>();
    // We also consider the INSERT query in EXPLAIN queries (same as normal INSERT queries)
    if (!insert_ast)
    {
        auto * explain_ast = parsed_query->as<ASTExplainQuery>();
        if (explain_ast && explain_ast->getExplainedQuery())
        {
            insert_ast = explain_ast->getExplainedQuery()->as<ASTInsertQuery>();
        }
    }
    if (insert_ast && insert_ast->data)
    {
        if (insert_ast->format == "Values")
        {
            // Invoke the VALUES format parser to skip the inserted data.
            // Skip SQL comments too (as ValuesBlockInputFormat::read does), not just
            // whitespace: a trailing comment after the last row would otherwise be scanned
            // as row data past the terminating ';', swallowing the following queries.
            ReadBufferFromMemory data_in(insert_ast->data, all_queries_end - insert_ast->data);
            skipBOMIfExists(data_in);
            do
            {
                skipWhitespaceAndSQLComments(data_in);
                if (data_in.eof() || *data_in.position() == ';')
                    break;
            }
            while (ValuesBlockInputFormat::skipToNextRow(&data_in, 1, 0));
            // Handle the case of a comment followed by a semicolon
            //   Example: INSERT INTO tab VALUES xx; -- {serverError xx}
            // If we use this error hint, the next query should not be placed on the same line
            this_query_end = insert_ast->data + data_in.count();
            const auto * pos_newline = find_first_symbols<'\n'>(this_query_end, all_queries_end);
            if (pos_newline != this_query_end)
            {
                TestHint hint(String(this_query_end, pos_newline - this_query_end));
                if (hint.hasClientErrors() || hint.hasServerErrors())
                    this_query_end = pos_newline;
            }
        }
        else
        {
            // Handling of generic formats
            auto pos_newline = String(insert_ast->data, all_queries_end).find("\n\n");
            if (pos_newline != std::string::npos)
                this_query_end = insert_ast->data + pos_newline;
            else
                this_query_end = all_queries_end;
        }
        insert_ast->end = this_query_end;
    }

    return MultiQueryProcessingStage::EXECUTE_QUERY;
}


void ClientBase::setupEchoAndHighlightSettings(bool verbose_implies_echo)
{
    const auto & config = getClientConfiguration();

    /// By default, echoing and formatting are enabled in interactive mode and disabled in batch mode.
    /// In `clickhouse-local`, `--verbose` enables echoing as well (historical behavior, opt-in here).
    /// ConfigHelper::getBool treats the self-closing (empty) tag form (e.g. <echo/>)
    /// as `true`, which raw Poco boolean parsing would reject.
    const bool echo_default = is_interactive || (verbose_implies_echo && config.getBool("verbose", false));
    echo_queries = ConfigHelper::getBool(config, "echo", echo_default);
    echo_query_formatted = ConfigHelper::getBool(config, "echo-formatted", is_interactive);
    echo_query_id = ConfigHelper::getBool(config, "echo-query-id", is_interactive);
    echo_query_separator = config.getString("echo-query-separator", "");
    highlight_queries = ConfigHelper::getBool(config, "highlight", true);
}


void ClientBase::echoQuery(std::string_view full_query, const ASTPtr & parsed_query)
{
    String text;
    if (echo_query_formatted && parsed_query)
    {
        WriteBufferFromOwnString res_buf;
        IAST::FormatSettings format_settings(/* one_line */ false);
        format_settings.show_secrets = true;
        format_settings.print_pretty_type_names = true;
        parsed_query->format(res_buf, format_settings);
        res_buf.finalize();
        text = res_buf.str();
    }
    else
    {
        text = String{full_query};
    }

#if USE_REPLXX
    /// Highlighting produces ANSI escape sequences, so it only makes sense when writing to a terminal.
    if (highlight_queries && stdout_is_a_tty)
        text = highlighted(text, *client_context, rainbow_parentheses);
#endif

    if (echo_query_formatted)
    {
        /// Surround the formatted query with blank lines, as in interactive mode.
        writeChar('\n', *std_out);
        /// Optionally print a separator so the formatted query is easy to tell apart from the
        /// user-typed query that the terminal echoes directly above it in interactive mode.
        if (!echo_query_separator.empty())
        {
            writeString(echo_query_separator, *std_out);
            writeChar('\n', *std_out);
        }
        writeString(text, *std_out);
        writeString("\n\n", *std_out);
    }
    else
    {
        writeString(text, *std_out);
        writeChar('\n', *std_out);
    }
    std_out->next();
}


bool ClientBase::executeMultiQuery(const String & all_queries_text)
{
    bool echo_query = echo_queries;

    {
        /// disable logs if expects errors
        TestHint test_hint(all_queries_text);
        if (test_hint.hasClientErrors() || test_hint.hasServerErrors())
        {
            auto u = processTextAsSingleQuery("SET send_logs_level = 'fatal'");
            UNUSED(u);
        }
    }

    /// Test tags are started with "--" so they are interpreted as comments anyway.
    /// But if the echo is enabled we have to remove the test tags from `all_queries_text`
    /// because we don't want test tags to be echoed.
    size_t test_tags_length = getTestTagsLength(all_queries_text);

    /// Several queries separated by ';'.
    /// INSERT data is ended by the empty line (\n\n), not ';'.
    /// Unnecessary semicolons may cause data to be parsed containing ';'
    /// e.g. 'insert into xx format csv val;' will insert "val;" instead of "val"
    ///      'insert into xx format csv val\n;' will insert "val" and ";"
    /// An exception is VALUES format where we also support semicolon in
    /// addition to end of line.
    const char * this_query_begin = all_queries_text.data() + test_tags_length;
    const char * this_query_end = nullptr;
    const char * all_queries_end = all_queries_text.data() + all_queries_text.size();

    const char * prev_query_begin = all_queries_text.data();
    UInt32 script_query_number = 0;
    UInt32 script_line_number = 0;

    ASTPtr parsed_query;
    std::unique_ptr<Exception> current_exception;
    size_t retries_count = 0;
    bool is_first = true;

    while (true)
    {
        auto stage = analyzeMultiQueryText(this_query_begin, this_query_end, all_queries_end,
                                           parsed_query, current_exception);
        switch (stage)
        {
            case MultiQueryProcessingStage::QUERIES_END:
            {
                /// Compatible with old version when run interactive, e.g. "", "\ld"
                if (is_first && is_interactive)
                {
                    auto u = processTextAsSingleQuery(all_queries_text);
                    UNUSED(u);
                }
                return true;
            }
            case MultiQueryProcessingStage::PARSING_FAILED:
            {
                have_error |= buzz_house;
                error_code = buzz_house ? ErrorCodes::SYNTAX_ERROR : error_code;
                return true;
            }
            case MultiQueryProcessingStage::CONTINUE_PARSING:
            {
                is_first = false;
                have_error |= buzz_house;
                error_code = buzz_house ? ErrorCodes::SYNTAX_ERROR : error_code;
                continue;
            }
            case MultiQueryProcessingStage::PARSING_EXCEPTION:
            {
                is_first = false;
                have_error |= buzz_house;
                error_code = buzz_house ? ErrorCodes::SYNTAX_ERROR : error_code;

                /// The AST fuzzer feeds whole test files to one session, often several files in
                /// a row, so a statement that does not parse is expected rather than a finding -
                /// e.g. SQL DDL of the next file read under a `dialect = 'kusto'` a previous file
                /// left behind. Skip the statement and keep fuzzing (the per-query parse in
                /// `processWithASTFuzzer` tolerates syntax errors the same way).
                if (query_fuzzer_runs && !buzz_house)
                {
                    unsigned max_parser_depth = static_cast<unsigned>(client_context->getSettingsRef()[Setting::max_parser_depth]);
                    unsigned max_parser_backtracks = static_cast<unsigned>(client_context->getSettingsRef()[Setting::max_parser_backtracks]);
                    Tokens tokens(this_query_begin, all_queries_end);
                    IParser::Pos token_iterator(tokens, max_parser_depth, max_parser_backtracks);
                    while (token_iterator->type != TokenType::Semicolon && token_iterator.isValid())
                        ++token_iterator;
                    this_query_begin = token_iterator->end;
                    current_exception.reset();
                    continue;
                }

                this_query_end = find_first_symbols<'\n'>(this_query_end, all_queries_end);

                // Try to find test hint for syntax error. We don't know where
                // the query ends because we failed to parse it, so we consume
                // the entire line.
                TestHint hint(String(this_query_begin, this_query_end - this_query_begin));
                if (hint.hasServerErrors() && !hint.hasClientErrors())
                {
                    // Syntax errors are considered as client errors.
                    // Reject hints that expect only server errors (serverError hint),
                    // but fall through when both are set (error hint) so the
                    // client error check below can handle it.
                    current_exception->addMessage("\nExpected server error: {}.", hint.serverErrors());
                    current_exception->rethrow();
                }

                if (!hint.hasExpectedClientError(current_exception->code()) || buzz_house)
                {
                    if (hint.hasClientErrors())
                        current_exception->addMessage("\nExpected client error: {}.", hint.clientErrors());

                    current_exception->rethrow();
                }

                /// It's expected syntax error, skip the line
                this_query_begin = this_query_end;
                current_exception.reset();

                continue;
            }
            case MultiQueryProcessingStage::EXECUTE_QUERY:
            {
                is_first = false;

                // Save query without trailing comment
                auto query_to_execute = std::string_view(all_queries_text).substr(this_query_begin - all_queries_text.data(), this_query_end - this_query_begin);
                size_t insert_query_without_data_length = 0;
                if (const auto * insert = parsed_query->as<ASTInsertQuery>())
                    insert_query_without_data_length = insert->data - query_to_execute.data();

                // Try to include the trailing comment with test hints. It is just
                // a guess for now, because we don't yet know where the query ends
                // if it is an INSERT query with inline data. We will do it again
                // after we have processed the query. But even this guess is
                // beneficial so that we see proper trailing comments in "echo" and
                // server log.
                {
                    unsigned max_parser_depth = static_cast<unsigned>(client_context->getSettingsRef()[Setting::max_parser_depth]);
                    unsigned max_parser_backtracks = static_cast<unsigned>(client_context->getSettingsRef()[Setting::max_parser_backtracks]);
                    adjustQueryEnd(this_query_end, all_queries_end, max_parser_depth, max_parser_backtracks);
                }
                // query + inline INSERT data + trailing comments (the latter is our best guess for now).
                auto full_query = std::string_view(all_queries_text).substr(this_query_begin - all_queries_text.data(), this_query_end - this_query_begin);

                ++script_query_number;
                script_line_number += std::count(prev_query_begin, this_query_begin, '\n');
                prev_query_begin = this_query_begin;
                client_context->setScriptQueryAndLineNumber(script_query_number, 1 + script_line_number);

                if (query_fuzzer_runs)
                {
                    if (!processWithASTFuzzer(full_query))
                        return false;

                    this_query_begin = this_query_end;
                    continue;
                }
                if (suggest)
                    updateSuggest(parsed_query);

                // Now we know for sure where the query ends.
                // Look for the hint in the text of query + insert data + trailing
                // comments, e.g. insert into t format CSV 'a' -- { serverError 123 }.
                // Use the updated query boundaries we just calculated.
                TestHint test_hint(full_query);

                // Echo all queries if asked; makes for a more readable reference file.
                echo_query = test_hint.echoQueries().value_or(echo_query);
                bool is_async_insert_with_inlined_data = false;

                if (echo_query)
                    echoQuery(full_query, parsed_query);

                try
                {
                    processParsedSingleQuery(query_to_execute,
                        parsed_query,
                        is_async_insert_with_inlined_data,
                        insert_query_without_data_length);
                }
                catch (...)
                {
                    // Surprisingly, this is a client error. A server error would
                    // have been reported without throwing (see onReceiveExceptionFromServer()).
                    // `connection_needs_resynchronization` is not set here: it is armed when the
                    // query exchange starts (see `processOrdinaryQuery`, `processInsertQuery`),
                    // so a purely local failure before anything has been sent to the server does
                    // not force a round trip - and a possible reconnection that would lose the
                    // session state - before the next query.
                    client_exception = std::make_unique<Exception>(getCurrentExceptionMessageAndPattern(print_stack_trace), getCurrentExceptionCode());
                    have_error = true;
                }

                // Check whether the error (or its absence) matches the test hints
                // (or their absence).
                bool error_matches_hint = true;
                bool need_retry = test_hint.needRetry(server_exception, &retries_count);

                if (need_retry)
                {
                    std::this_thread::sleep_for(std::chrono::seconds(1));
                }
                else if (have_error)
                {
                    if (test_hint.hasServerErrors() && test_hint.hasClientErrors())
                    {
                        if (server_exception)
                        {
                            if (!test_hint.hasExpectedServerError(server_exception->code()))
                            {
                                error_matches_hint = false;
                                error_stream << fmt::format(
                                    "Expected one of the server error codes '{}' but got '{}' (query: {}).\n",
                                    test_hint.serverErrors(), server_exception->code(), full_query);
                            }
                        }
                        else if (client_exception)
                        {
                            if (!test_hint.hasExpectedClientError(client_exception->code()))
                            {
                                error_matches_hint = false;
                                error_stream << fmt::format(
                                    "Expected one of the client error codes '{}' but got '{}' (query: {}).\n",
                                    test_hint.clientErrors(), client_exception->code(), full_query);
                            }
                        }
                        else
                        {
                            error_matches_hint = false;
                            error_stream << fmt::format(
                                "Expected either a server or client error, but got none (query: {}).\n",
                                full_query);
                        }
                    }
                    else if (test_hint.hasServerErrors())
                    {
                        if (!server_exception)
                        {
                            error_matches_hint = false;
                            error_stream << fmt::format("Expected server error code '{}' but got no server error (query: {}).\n",
                                       test_hint.serverErrors(), full_query);
                        }
                        else if (!test_hint.hasExpectedServerError(server_exception->code()))
                        {
                            error_matches_hint = false;
                            error_stream << fmt::format("Expected server error code: {} but got: {} (query: {}).\n",
                                              test_hint.serverErrors(), server_exception->code(), full_query);
                        }
                    }
                    else if (test_hint.hasClientErrors())
                    {
                        if (!client_exception)
                        {
                            error_matches_hint = false;
                            error_stream << fmt::format("Expected client error code '{}' but got no client error (query: {}).\n",
                                       test_hint.clientErrors(), full_query);
                        }
                        else if (!test_hint.hasExpectedClientError(client_exception->code()))
                        {
                            error_matches_hint = false;
                            error_stream << fmt::format("Expected client error code '{}' but got '{}' (query: {}).\n",
                                       test_hint.clientErrors(), client_exception->code(), full_query);
                        }
                    }
                    else
                    {
                        // No error was expected but it still occurred. This is the
                        // default case without test hint, doesn't need additional
                        // diagnostics.
                        error_matches_hint = false;
                    }
                }
                else
                {
                    if (test_hint.hasClientErrors() && test_hint.hasServerErrors())
                    {
                        error_matches_hint = false;
                        error_stream << fmt::format(
                                   "The query succeeded but server or client errors '{}' were expected (query: {}).\n",
                                   test_hint.serverErrors(), full_query);
                    }
                    else if (test_hint.hasClientErrors())
                    {
                        error_matches_hint = false;
                        error_stream << fmt::format(
                                   "The query succeeded but the client error '{}' was expected (query: {}).\n",
                                   test_hint.clientErrors(), full_query);
                    }
                    else if (test_hint.hasServerErrors())
                    {
                        error_matches_hint = false;
                        error_stream << fmt::format(
                                   "The query succeeded but the server error '{}' was expected (query: {}).\n",
                                   test_hint.serverErrors(), full_query);
                    }
                }

                // If the error is expected, reconnect if needed and ignore it. Only an error of a
                // query whose exchange with the server has actually started can desynchronize the
                // protocol; a purely local error leaves the connection in sync.
                if (have_error && error_matches_hint)
                {
                    client_exception.reset();
                    server_exception.reset();

                    have_error = false;
                    error_code = 0;

                    if (connection_needs_resynchronization)
                        resynchronizeConnectionAfterError();
                }

                // For INSERTs with inline data: use the end of inline data as
                // reported by the format parser (it is saved in sendData()).
                // This allows us to handle queries like:
                //   insert into t values (1); select 1
                // , where the inline data is delimited by semicolon and not by a
                // newline.
                auto * insert_ast = parsed_query->as<ASTInsertQuery>();
                if (insert_ast && insert_ast->data && !is_async_insert_with_inlined_data)
                {
                    this_query_end = insert_ast->end;
                    adjustQueryEnd(
                        this_query_end,
                        all_queries_end,
                        static_cast<unsigned>(client_context->getSettingsRef()[Setting::max_parser_depth]),
                        static_cast<unsigned>(client_context->getSettingsRef()[Setting::max_parser_backtracks]));
                }

                if (buzz_house && have_error)
                {
                    // Retrieve the right error code for BuzzHouse
                    const auto * exception = server_exception ? server_exception.get() : (client_exception ? client_exception.get() : nullptr);
                    error_code = exception ? exception->code() : 0;
                }

                // Report error.
                if (have_error)
                    processError(queryTextForErrorMessage(full_query, parsed_query));

                // Stop processing queries if needed.
                if (have_error && stdout_is_broken)
                    return false;
                if (have_error && (buzz_house || !ignore_error))
                    return buzz_house || is_interactive;

                if (!need_retry)
                    this_query_begin = this_query_end;
                break;
            }
        }
    }
}


bool ClientBase::processQueryText(const String & text)
{
    auto trimmed_input = trim(text, [](char c) { return isWhitespaceASCII(c) || c == ';'; });

    if (isExitString(trimmed_input))
        return false;

    /// Clear the terminal (POSIX `clear`-style), not SQL. Same entry point as `ls` / `\i` meta-commands.
    /// Only in interactive mode, or in clickhouse-local (including `-q`), so `clickhouse-client` batch
    /// mode still parses `clear` as SQL and errors on mistakes (UNKNOWN_IDENTIFIER).
    /// The `/`-form is also offered by the completion of the line editor - keep the `/`-commands
    /// dispatched here in sync with `clientSlashCommands`.
    if ((boost::iequals(trimmed_input, "clear") || boost::iequals(trimmed_input, "/clear"))
        && (is_interactive || supportsLocalMetaCommands()))
    {
        if (stdout_is_a_tty)
            output_stream << "\033[2J\033[H" << std::flush;
        return true;
    }

    if (trimmed_input.starts_with("\\i"))
    {
        size_t skip_prefix_size = std::strlen("\\i");
        auto file_name = trim(
            trimmed_input.substr(skip_prefix_size, trimmed_input.size() - skip_prefix_size),
            [](char c) { return isWhitespaceASCII(c); });

        return processMultiQueryFromFile(file_name);
    }

    /// mysql-style client-only pager control. Mutates `pager`; the per-query launcher
    /// in onData() picks up the new value on the next query.
    if (is_interactive)
    {
        auto set_pager_to = [&](const String & cmd)
        {
            pager = trim(cmd, [](char c) { return isWhitespaceASCII(c); });
            /// Re-apply pretty-format width/row limits — they need to be raised when the
            /// pager is enabled and restored to defaults when it is cleared. Otherwise a
            /// runtime `pager ...` without `--pager` on the command line would keep the
            /// truncated defaults, and a `pager ... -> nopager` sequence would leave the
            /// limits at UInt64::max for the rest of the session.
            adjustSettings(client_context);
            if (pager.empty())
                output_stream << "PAGER set to stdout" << std::endl;
            else
                output_stream << "PAGER set to '" << pager << "'" << std::endl;
        };

        if (trimmed_input == "nopager" || trimmed_input == "\\n")
        {
            set_pager_to({});
            return true;
        }

        for (const String prefix : {"pager", "\\P"})
        {
            if (trimmed_input == prefix)
            {
                set_pager_to({});
                return true;
            }
            if (trimmed_input.starts_with(prefix)
                && trimmed_input.size() > prefix.size()
                && isWhitespaceASCII(trimmed_input[prefix.size()]))
            {
                set_pager_to(trimmed_input.substr(prefix.size()));
                return true;
            }
        }
    }

    // Handle `ls` metacommand
    if (supportsLocalMetaCommands() && boost::iequals(trimmed_input, "ls"))
    {
        // Rewrites `ls` into a query that returns the list of all files of the current working directory
        // TODO: Use the filesystem table engine once https://github.com/ClickHouse/ClickHouse/pull/53610 is merged
        const String ls_query = "SELECT _file AS file FROM file('*', 'One') ORDER BY file";
        return executeMultiQuery(ls_query);
    }

    /// Interactive `help`/`man` command (in all of the forms `help`, `/help`, `man`, `/man`): render the
    /// embedded documentation for a word from `system.documentation`. Gated like the other meta-commands,
    /// so that batch `clickhouse-client` still parses a query starting with `help`/`man` as SQL.
    /// The `/`-forms are also offered by the completion of the line editor - keep them in sync with
    /// `clientSlashCommands`.
    if (is_interactive || supportsLocalMetaCommands())
    {
        for (const std::string_view prefix : {"help", "/help", "man", "/man"})
        {
            if (boost::iequals(trimmed_input, prefix))
                return processHelpCommand({});
            if (trimmed_input.size() > prefix.size() && boost::istarts_with(trimmed_input, prefix)
                && isWhitespaceASCII(trimmed_input[prefix.size()]))
                return processHelpCommand(trimmed_input.substr(prefix.size()));
        }
    }

    /// Client-side `/dialect <name>` command (also `/lang`, `/language`) - equivalent to `SET dialect = '<name>'`.
    /// A `SET` query is not always expressible in the current dialect: after `SET dialect = 'kusto'` the input
    /// is parsed with the Kusto parser, so a regular `SET dialect = 'clickhouse'` cannot be used to switch back.
    /// Without an argument, prints the current dialect.
    /// Interactive only: a noninteractive script gets the whole input parsed as SQL, and the dialect
    /// for it is selected with the `--dialect` option or a `SET dialect = ...` statement.
    /// The commands are also offered by the completion of the line editor - keep them in sync with
    /// `clientSlashCommands`.
    if (is_interactive)
    {
        for (const std::string_view prefix : {"/dialect", "/language", "/lang"})
        {
            std::optional<String> dialect_name;
            if (boost::iequals(trimmed_input, prefix))
                dialect_name.emplace();
            else if (trimmed_input.size() > prefix.size() && boost::istarts_with(trimmed_input, prefix)
                && isWhitespaceASCII(trimmed_input[prefix.size()]))
                dialect_name = trim(trimmed_input.substr(prefix.size()), [](char c) { return isWhitespaceASCII(c); });

            if (!dialect_name)
                continue;

            if (dialect_name->empty())
            {
                output_stream << "Current dialect: " << client_context->getSettingsRef()[Setting::dialect].toString() << std::endl;
                return true;
            }

            /// Allow `/dialect 'kusto'` in addition to `/dialect kusto`.
            if (dialect_name->size() >= 2 && (dialect_name->front() == '\'' || dialect_name->front() == '"')
                && dialect_name->back() == dialect_name->front())
                dialect_name = dialect_name->substr(1, dialect_name->size() - 2);

            /// Execute the equivalent SQL through the normal query path. Besides validating the
            /// value, this lets the server enforce query-setting constraints. The normal `SET`
            /// bookkeeping persists the setting only after a successful exchange, so a rejected
            /// command leaves the prompt and the parser on the previous dialect, and the user
            /// retries at the next prompt.
            processTextAsSingleQuery("SET dialect = " + quoteString(*dialect_name));
            return true;
        }
    }


#if USE_CLIENT_AI
    // Handle "?? <free_text>" command
    if (text.starts_with("??"))
    {
        size_t skip_prefix_size = 2; // Length of "??"
        auto free_text = text.substr(skip_prefix_size);
        // Trim leading whitespace from the free text
        free_text = trim(free_text, [](char c) { return isWhitespaceASCII(c); });

        if (!ai_generator)
        {
            error_stream << "AI SQL generator is not initialized. "
                         << "Please set OPENAI_API_KEY or ANTHROPIC_API_KEY environment variable, "
                         << "or configure AI settings in your configuration file. "
                         << "See documentation for detailed setup instructions." << std::endl << std::endl;
            return true;
        }

        if (free_text.empty())
        {
            error_stream << "Please provide a natural language query after ??" << std::endl << std::endl;
            return true;
        }

        // Check if AI provider usage needs acknowledgment from user
        if (!checkAIProviderAcknowledgment())
        {
            return true;
        }

        try
        {
            std::string generated_sql = ai_generator->generateSQL(free_text);

            /// Prepopulate the next query with the generated SQL
            next_query_to_prepopulate = generated_sql;
        }
        catch (const std::exception & e)
        {
            error_stream << "AI query generation failed: " << e.what() << std::endl;
        }

        error_stream << std::endl;
        return true;
    }
#endif

    /// A mistake in the name of a `/`-command would otherwise be parsed as SQL and reported as a
    /// syntax error at the `/`, which tells the user nothing about the command they meant. Gated
    /// like the commands themselves, so batch `clickhouse-client` still treats the input as SQL.
    /// In noninteractive `clickhouse-local` the interactive-only commands (`/dialect`, ...) are rejected
    /// with an explicit message and are not suggested for a misspelled name. Like the commands themselves,
    /// this applies only when the whole input is the command: inside a multi-statement script the text
    /// goes to `executeMultiQuery` and is parsed in the current dialect.
    if (is_interactive || supportsLocalMetaCommands())
    {
        if (auto slash_command_error = diagnoseClientSlashCommand(trimmed_input, is_interactive))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}", *slash_command_error);
    }

    /// With the AST fuzzer `executeMultiQuery` fuzzes each statement and returns false when the server is gone.
    return executeMultiQuery(text);
}


String ClientBase::getPrompt() const
{
    String pattern = prompt;

    /// A non-default dialect is shown in parentheses, after the server display name if the prompt
    /// contains it, e.g. `clickhouse-cloud (polyglot) :) `.
    String dialect_indicator;
    if (client_context)
    {
        if (const Dialect dialect = client_context->getSettingsRef()[Setting::dialect]; dialect != Dialect::clickhouse)
            dialect_indicator = "(" + client_context->getSettingsRef()[Setting::dialect].toString() + ")";
    }

    const bool has_display_name = pattern.contains("{display_name}");

    String display_name = server_display_name;
    if (has_display_name && !dialect_indicator.empty())
    {
        if (!display_name.empty())
            display_name += ' ';
        display_name += dialect_indicator;
    }

    boost::replace_all(pattern, "{display_name}", display_name);

    /// A custom prompt does not have to contain the display name (e.g. `--prompt '{user}@{host}'`),
    /// but the active dialect still has to be visible - append it before the trailing smiley, if any.
    if (!has_display_name && !dialect_indicator.empty())
    {
        static constexpr std::string_view smiley = ":) ";
        if (pattern.ends_with(smiley))
            pattern = pattern.substr(0, pattern.size() - smiley.size()) + dialect_indicator + " " + String(smiley);
        else if (pattern.empty())
            pattern = dialect_indicator;
        else
            pattern += " " + dialect_indicator;
    }

    return appendSmileyIfNeeded(pattern);
}


void ClientBase::initQueryIdFormats()
{
    if (!query_id_formats.empty())
        return;

    /// Initialize query_id_formats if any
    if (getClientConfiguration().has("query_id_formats"))
    {
        Poco::Util::AbstractConfiguration::Keys keys;
        getClientConfiguration().keys("query_id_formats", keys);
        for (const auto & name : keys)
            query_id_formats.emplace_back(name + ":", getClientConfiguration().getString("query_id_formats." + name));
    }

    if (query_id_formats.empty())
        query_id_formats.emplace_back("Query id:", " {query_id}\n");
}


bool ClientBase::addMergeTreeSettings(ASTCreateQuery & ast_create)
{
    if (ast_create.attach
        || !ast_create.storage
        || !ast_create.storage->isExtendedStorageDefinition()
        || !ast_create.storage->engine
        || !ast_create.storage->engine->name.contains("MergeTree"))
        return false;

    auto all_changed = cmd_merge_tree_settings->changes();
    if (all_changed.begin() == all_changed.end())
        return false;

    if (!ast_create.storage->settings)
    {
        auto settings_ast = make_intrusive<ASTSetQuery>();
        settings_ast->is_standalone = false;
        ast_create.storage->set(ast_create.storage->settings, settings_ast);
    }

    auto & storage_settings = *ast_create.storage->settings;
    bool added_new_setting = false;

    /// The query may name a setting by its alias, while the changes from the command line use canonical names.
    std::unordered_set<String> settings_in_query;
    for (const auto & change : storage_settings.changes)
        settings_in_query.emplace(MergeTreeSettings::resolveName(change.name));

    for (const auto & change : all_changed)
    {
        if (!settings_in_query.contains(String(MergeTreeSettings::resolveName(change.name))))
        {
            storage_settings.changes.emplace_back(change.name, change.value);
            added_new_setting = true;
        }
    }

    return added_new_setting;
}

void ClientBase::applySettingsFromServerIfNeeded()
{
    const Settings & settings = client_context->getSettingsRef();
    if (!settings[Setting::apply_settings_from_server])
        return;

    SettingsChanges changes_to_apply;
    for (const SettingChange & change : settings_from_server)
    {
        /// Apply settings received from server with lower priority than settings changed from
        /// command line or query.
        if (!settings.isChanged(change.name))
            changes_to_apply.push_back(change);
    }

    client_context->applySettingsChanges(changes_to_apply);
}

void ClientBase::startKeystrokeInterceptorIfExists()
{
    if (keystroke_interceptor)
    {
        progress_table_toggle_on = false;
        try
        {
            keystroke_interceptor->startIntercept();
        }
        catch (const Exception &)
        {
            error_stream << getCurrentExceptionMessage(false);
            keystroke_interceptor.reset();
        }
    }
}

void ClientBase::stopKeystrokeInterceptorIfExists()
{
    if (keystroke_interceptor)
    {
        try
        {
            keystroke_interceptor->stopIntercept();
        }
        catch (...)
        {
            error_stream << getCurrentExceptionMessage(false);
            keystroke_interceptor.reset();
        }
    }
}

#if USE_CLIENT_AI
void ClientBase::initAIProvider()
{
    try {
        AIConfiguration ai_config = AIClientFactory::loadConfiguration(getClientConfiguration());

        // Create the AI client and get metadata about how it was created
        AIClientResult ai_result = AIClientFactory::createClient(ai_config);

        // If no configuration was found, don't initialize the AI generator
        if (ai_result.no_configuration_found || !ai_result.client.has_value())
        {
            return;
        }

        // Store metadata for later use
        ai_inferred_from_env = ai_result.inferred_from_env;
        ai_provider_name = ai_result.provider;

        // Create a query executor that uses the connection
        auto query_executor = [this](const std::string & query) -> std::string
        {
            return executeQueryForSingleString(query);
        };

        ai_generator = std::make_unique<AISQLGenerator>(ai_config, std::move(ai_result.client.value()), query_executor, error_stream);
    }
    catch (const std::exception & e)
    {
        auto logger = getLogger("ClientBase");
        LOG_DEBUG(logger, "Failed to initialize AI SQL generator: {}", e.what());
    }
}

std::string ClientBase::executeQueryForSingleString(const std::string & query)
{
    if (!connection)
        return "";

    try
    {
        std::string result;

        /// Only the compression knobs: the rest of the session settings must not leak into this
        /// client-issued helper query. See `networkCompressionSettings`.
        const Settings compression_settings = networkCompressionSettings(client_context->getSettingsRef());

        /// This is a complete query exchange on the shared connection, so it follows the same
        /// resynchronization discipline as the regular queries: recover from a previous failed
        /// exchange first, arm the flag for the time of the exchange (so that a transport or
        /// client failure here does not leave the connection silently desynchronized for the
        /// next query), and clear it when the exchange terminates in a protocol-consistent way -
        /// with `EndOfStream` or with a server exception.
        if (connection_needs_resynchronization)
            resynchronizeConnectionAfterError();

        /// Send the query
        armResynchronizationAndSendQuery([&]
        {
            connection->sendQuery(
                connection_parameters.timeouts,
                query,
                {},  /// query_parameters
                "",  /// query_id
                QueryProcessingStage::Complete,
                &compression_settings,  /// settings (so the network codec honors `network_compression_method`)
                nullptr,  /// client_info
                false,    /// with_pending_data
                {},       /// external_roles
                {}        /// external_data
            );
        });

        /// Receive and process results
        while (true)
        {
            Packet packet = connection->receivePacket();
            switch (packet.type)
            {
                case Protocol::Server::Data:
                    if (packet.block.columns() != 0 && packet.block.rows() > 0)
                    {
                        /// Convert block to string representation
                        /// For schema queries, we expect single column results
                        const auto & column = packet.block.getByPosition(0).column;
                        for (size_t i = 0; i < column->size(); ++i)
                        {
                            if (!result.empty())
                                result += "\n";
                            result.append(column->getDataAt(i));
                        }
                    }
                    break;

                case Protocol::Server::EndOfStream:
                    connection_needs_resynchronization = false;
                    return result;

                case Protocol::Server::Exception:
                    /// Return empty string on exception. The exchange is complete at this point:
                    /// the query was sent with the terminating empty block (`with_pending_data`
                    /// is false), and a server exception is the last packet of the exchange - the
                    /// server drains the data it has not read yet and preserves the connection.
                    /// The flag is cleared so that the next query of the session does not go
                    /// through the round-trip resynchronization: its ping could time out on a
                    /// slow server and silently reconnect away the session state.
                    connection_needs_resynchronization = false;
                    return "";

                case Protocol::Server::Progress:
                case Protocol::Server::ProfileInfo:
                case Protocol::Server::Log:
                case Protocol::Server::ProfileEvents:
                case Protocol::Server::TimezoneUpdate:
                    /// Ignore these packet types
                    break;

                default:
                    /// Ignore unknown packet types
                    break;
            }
        }
    }
    catch (const std::exception &)
    {
        return "";
    }
}
#endif

Block ClientBase::fetchDocumentation(const String & query, const String & word)
{
    const NameToNameMap query_parameters_for_help{{"word", word}};

    /// Only the compression knobs: the rest of the session settings must not leak into this
    /// client-issued helper query. See `networkCompressionSettings`.
    const Settings compression_settings = networkCompressionSettings(client_context->getSettingsRef());

    /// See the comment in `executeQueryForSingleString`: this exchange follows the same
    /// resynchronization discipline as the regular queries.
    if (connection_needs_resynchronization)
        resynchronizeConnectionAfterError();

    armResynchronizationAndSendQuery([&]
    {
        connection->sendQuery(
            connection_parameters.timeouts,
            query,
            query_parameters_for_help,
            "", /// query_id
            QueryProcessingStage::Complete,
            &compression_settings, /// settings (so the network codec honors `network_compression_method`)
            &client_context->getClientInfo(), /// a valid client info (with a query kind) is required by the TCP server
            false, /// with_pending_data
            {}, /// external_roles
            {} /// process_progress_callback
        );
    });

    Blocks blocks;
    while (true)
    {
        Packet packet = connection->receivePacket();
        switch (packet.type)
        {
            case Protocol::Server::Data:
                /// The first data block is the empty header; only blocks with rows carry results.
                if (packet.block.rows() > 0)
                    blocks.push_back(std::move(packet.block));
                continue;

            case Protocol::Server::EndOfStream:
                connection_needs_resynchronization = false;
                return blocks.empty() ? Block{} : concatenateBlocks(blocks);

            case Protocol::Server::Exception:
                /// A server exception terminates the exchange with the protocol in sync (see the
                /// comment in `executeQueryForSingleString`), so the next query of the session
                /// must not pay for it with a round-trip resynchronization.
                connection_needs_resynchronization = false;
                packet.exception->rethrow();
                break; /// unreachable: `rethrow` always throws

            case Protocol::Server::Progress:
            case Protocol::Server::ProfileInfo:
            case Protocol::Server::ProfileEvents:
            case Protocol::Server::Totals:
            case Protocol::Server::Extremes:
            case Protocol::Server::Log:
            case Protocol::Server::TimezoneUpdate:
            case Protocol::Server::PartUUIDs: continue;

            default:
                throw Exception(
                    ErrorCodes::UNKNOWN_PACKET_FROM_SERVER, "Unknown packet {} from server {}", packet.type, connection->getDescription());
        }
    }
}

bool ClientBase::processHelpCommand(const String & word_arg)
{
    const String word = trim(word_arg, [](char c) { return isWhitespaceASCII(c); });

    if (word.empty())
    {
        output_stream << "\nUsage: help <name>   (also: /help <name>, man <name>, /man <name>)\n"
                         "\n"
                         "Searches the embedded documentation (the system.documentation table) for <name> and\n"
                         "renders it in the terminal, formatted from Markdown. When several entities share the\n"
                         "name (e.g. `file`), all of them are shown. When nothing matches, similar names and\n"
                         "entities whose documentation mentions the word are listed.\n"
                         "\n"
                         "Examples: help MergeTree, help domainWithoutWWW, help max_threads\n"
                      << std::endl;
        return true;
    }

    if (!connection)
    {
        error_stream << "The help command is not available: not connected to a server." << std::endl;
        return true;
    }

    TerminalMarkdownRenderer renderer;
    renderer.ansi = stdout_is_a_tty;
    if (renderer.ansi)
    {
        try
        {
            /// Wrap to the real terminal width (the renderer clamps very narrow terminals to a minimum).
            const uint16_t detected_width = getTerminalWidth();
            if (detected_width >= 20)
                renderer.width = detected_width;
        }
        catch (...) // NOLINT(bugprone-empty-catch)
        {
            /// Ok: if the terminal width cannot be determined, the default is used.
        }
    }
#if USE_REPLXX
    /// Documentation snippets are often query fragments, not complete queries, so fall back to
    /// lexer-based highlighting when the parser cannot parse them.
    if (renderer.ansi && client_context)
        renderer.highlight_sql = [this](const String & sql)
        { return highlighted(sql, *client_context, /*rainbow_parentheses=*/false, /*lexer_fallback=*/true); };
#endif

    try
    {
        const Block exact = fetchDocumentation(
            "SELECT name, toString(type) AS type, description FROM system.documentation "
            "WHERE lower(name) = lower({word:String}) ORDER BY type, name",
            word);

        if (exact.rows() > 0)
        {
            const auto & names = typeid_cast<const ColumnString &>(*exact.getByName("name").column);
            const auto & types = typeid_cast<const ColumnString &>(*exact.getByName("type").column);
            const auto & descriptions = typeid_cast<const ColumnString &>(*exact.getByName("description").column);
            /// Frame the output with blank lines (before, between entries, and after) for readability.
            output_stream << '\n';
            for (size_t i = 0; i < exact.rows(); ++i)
            {
                if (i)
                    output_stream << '\n';
                output_stream << renderer.renderEntry(
                    String(names.getDataAt(i)), String(types.getDataAt(i)), String(descriptions.getDataAt(i)));
            }
            output_stream << '\n';
            output_stream << std::flush;
            return true;
        }

        /// Nothing matched exactly: offer suggestions by similar name (substring or small edit distance),
        /// and by entities whose documentation mentions the word.
        /// `lower` (not `lowerUTF8`) is used deliberately: entity names are ASCII, and `lowerUTF8`
        /// requires ICU, which is not available in every build (e.g. the Fast test build).
        const Block by_name = fetchDocumentation(
            "SELECT DISTINCT name, toString(type) AS type FROM system.documentation "
            "WHERE (lengthUTF8({word:String}) >= 3 AND positionCaseInsensitive(name, {word:String}) > 0) "
            "   OR editDistanceUTF8(lower(name), lower({word:String})) "
            "      <= greatest(1, intDiv(lengthUTF8({word:String}), 3)) "
            "ORDER BY editDistanceUTF8(lower(name), lower({word:String})), lengthUTF8(name), name "
            "LIMIT 30",
            word);

        const Block by_content = fetchDocumentation(
            "SELECT DISTINCT name, toString(type) AS type FROM system.documentation "
            "WHERE lengthUTF8({word:String}) >= 3 AND positionCaseInsensitive(description, {word:String}) > 0 "
            "  AND lower(name) != lower({word:String}) "
            "ORDER BY name LIMIT 30",
            word);

        output_stream << "\nNo documentation found for '" << word << "'.\n";

        std::unordered_set<String> shown_names;
        auto print_suggestions = [&](const Block & block, std::string_view header, bool record)
        {
            if (block.rows() == 0)
                return false;

            const auto & names = typeid_cast<const ColumnString &>(*block.getByName("name").column);
            const auto & types = typeid_cast<const ColumnString &>(*block.getByName("type").column);

            bool printed_header = false;
            for (size_t i = 0; i < block.rows(); ++i)
            {
                String name = String(names.getDataAt(i));
                if (!record && shown_names.contains(name))
                    continue;
                if (record)
                    shown_names.insert(name);

                if (!printed_header)
                {
                    output_stream << '\n' << header << '\n';
                    printed_header = true;
                }

                output_stream << "    ";
                if (stdout_is_a_tty)
                    output_stream << "\033[1m" << name << "\033[0m";
                else
                    output_stream << name;
                output_stream << "  (" << String(types.getDataAt(i)) << ")\n";
            }
            return printed_header;
        };

        const bool any_name = print_suggestions(by_name, "Maybe you meant:", /*record=*/true);
        const bool any_content = print_suggestions(by_content, "Found in the documentation of:", /*record=*/false);

        if (!any_name && !any_content)
            output_stream << "Nothing similar found. Try the name of a function, table engine, data type, format or setting.\n";

        output_stream << '\n';
        output_stream << std::flush;
    }
    catch (...)
    {
        error_stream << "The help command failed: " << getCurrentExceptionMessage(false) << std::endl;
    }

    return true;
}

#if USE_CLIENT_AI
bool ClientBase::checkAIProviderAcknowledgment()
{
    // If API key came from environment and user hasn't acknowledged yet, ask for confirmation
    if (ai_inferred_from_env && !ai_provider_acknowledged && is_interactive)
    {
        // Clear any progress display
        if (need_render_progress && tty_buf)
        {
            std::unique_lock lock(tty_mutex);
            progress_indication.clearProgressOutput(*tty_buf, lock);
        }

        const auto question = fmt::format(
            "AI SQL generation will use {} API key from environment variable.\n"
            "Do you want to continue? [y/N] ",
            ai_provider_name);

        if (!ask(question, *std_in, *std_out))
        {
            // User declined
            error_stream << "AI query cancelled.\n";
            return false;
        }

        // User accepted, remember for this session
        ai_provider_acknowledged = true;
        *std_out << '\n';
    }

    return true;
}
#endif

void ClientBase::addCommonOptions(OptionsDescription & options_description)
{
    chassert(!options_description.main_description.has_value(), "The options_description.main_description should be initialized by the method addCommonOptions().");

    options_description.main_description.emplace(createOptionsDescription("Main options", terminal_width));
    /// Common options for clickhouse-client and clickhouse-local.
    options_description.main_description->add_options()
        ("help", "Print usage summary and exit; combine with --verbose to display all options")
        ("verbose", "Increase output verbosity")
        ("version,V", "Print version and exit")
        ("version-clean", "Print version in machine-readable format and exit")

        ("config-file,C", po::value<std::string>(), "Path to config file")

        ("proto_caps", po::value<std::string>(), "Enable/disable chunked protocol: chunked_optional, notchunked, notchunked_optional, send_chunked, send_chunked_optional, send_notchunked, send_notchunked_optional, recv_chunked, recv_chunked_optional, recv_notchunked, recv_notchunked_optional")

        ("query,q", po::value<std::vector<std::string>>()->multitoken(), R"(Query. Can be specified multiple times (--query "SELECT 1" --query "SELECT 2") or once with multiple semicolon-separated queries (--query "SELECT 1; SELECT 2;"). In the latter case, INSERT queries with non-VALUE format must be separated by empty lines.)")
        ("queries-file", po::value<std::vector<std::string>>()->multitoken(), "File path with queries to execute; multiple files can be specified (--queries-file file1 file2...)")
        ("multiquery,n", "Obsolete, does nothing")
        ("multiline,m", "If specified, allow multi-line queries (Enter does not send the query)")
        ("database,d", po::value<std::string>(), "Database")
        ("query_kind", po::value<std::string>()->default_value("initial_query"), "One of initial_query/secondary_query/no_query")
        ("query_id", po::value<std::string>(), "Query ID")

        ("history_file", po::value<std::string>(), "Path to a file containing command history")
        ("history_max_entries", po::value<UInt32>()->default_value(1000000), "Maximum number of entries in the history file")

        ("stage", po::value<std::string>()->default_value("complete"), "Request query processing up to specified stage: complete,fetch_columns,with_mergeable_state,with_mergeable_state_after_aggregation,with_mergeable_state_after_aggregation_and_limit")

        ("progress", po::value<ProgressOption>()->implicit_value(ProgressOption::TTY, "tty")->default_value(ProgressOption::DEFAULT, "default"), "Print progress of queries execution - to TTY: tty|on|1|true|yes; to STDERR non-interactive mode: err; OFF: off|0|false|no; DEFAULT - interactive to TTY, non-interactive is off")
        ("progress-table", po::value<ProgressOption>()->implicit_value(ProgressOption::TTY, "tty")->default_value(ProgressOption::DEFAULT, "default"), "Print a progress table with changing metrics during query execution - to TTY: tty|on|1|true|yes; to STDERR non-interactive mode: err; OFF: off|0|false|no; DEFAULT - interactive to TTY, non-interactive is off")
        ("enable-progress-table-toggle", po::value<bool>()->default_value(true), "Enable toggling of the progress table by pressing the control key (Space). Only applicable in interactive mode with the progress table enabled.")

        ("disable_suggestion,A", "Disable loading suggestions. Note that suggestions are loaded asynchronously through a second connection to ClickHouse server. Recommended when pasting queries with TAB characters.") /// Shorthand -A like in MySQL client
        ("wait_for_suggestions_to_load", "Load suggestion data synchronously")
        ("suggestion_limit", po::value<int>()->default_value(10000), "Suggestion limit for how many databases, tables and columns to fetch")

        ("time,t", "Print query execution time to stderr in non-interactive mode (for benchmarks)")
        ("memory-usage", po::value<std::string>()->implicit_value("default")->default_value("none"), "Print memory usage to stderr in non-interactive mode (for benchmarks). Values: 'none', 'default', 'readable'")
        ("chime", po::value<UInt64>()->implicit_value(5)->default_value(5), "Emit the ASCII `BEL` control character (`\\x07`) to stderr when a query finishes (on success and on error) after running for at least this many seconds. Useful to alert when a long-running query completes. Default: 5 seconds (also used when `--chime` is passed without a value). Pass `--chime 0` to disable. Only emitted when stderr is attached to a terminal; redirected stderr (file, pipe) is left untouched. Whether the terminal makes a sound or visual flash depends on the terminal's user preferences.")

        ("echo", po::value<bool>()->implicit_value(true), "Print queries before execution. Enabled by default in interactive mode, disabled in batch mode.")
        ("echo-formatted", po::value<bool>()->implicit_value(true), "Format the echoed queries. Enabled by default in interactive mode, disabled in batch mode.")
        ("echo-query-id", po::value<bool>()->implicit_value(true), "Print the query_id before execution. Enabled by default in interactive mode, disabled in batch mode.")
        ("echo-query-separator", po::value<std::string>(), "Print this separator before the formatted echoed query (requires --echo-formatted). Empty by default (disabled).")

        ("log-level", po::value<std::string>(), "Log level")
        ("server_logs_file", po::value<std::string>(), "Write server logs to specified file")

        ("format,f", po::value<std::string>(), "Default input and output format (maps to the generic `format` setting). In clickhouse-client only the default output format (maps to `output_format`). Use --input-format / --output-format to set only one direction.")
        ("output-format", po::value<std::string>(), "Default output format. Takes precedence over --format.")
        ("vertical,E", "Same as --format=Vertical or FORMAT Vertical or \\G at end of command")

        ("highlight,hilite", po::value<bool>()->default_value(true), "Toggle syntax highlighting of the command prompt and the echoed queries (can also use --hilite)")
        ("hints", po::value<bool>()->default_value(true), "Show as-you-type autocompletion hints (ghost text) in interactive mode; navigate with Up/Down or Ctrl-Up/Ctrl-Down. Accept the inline hint with Tab or Right; Enter accepts a hint only after one is explicitly selected, otherwise it runs the query. Requires --highlight (hints need color). The suggestion hints also need the suggestions, so --disable_suggestion turns those off, while the client's /-commands are a static list and stay hinted. Disable with --hints 0.")

        ("ignore-error", "Do not stop processing after an error occurred")
        ("stacktrace", "Print stack traces of exceptions")
        ("hardware-utilization", "Print hardware utilization information in progress bar")
        ("print-profile-events", po::value(&profile_events.print)->zero_tokens(), "Printing ProfileEvents packets")
        ("profile-events-delay-ms", po::value<UInt64>()->default_value(profile_events.delay_ms), "Delay between printing `ProfileEvents` packets (-1 - print only totals, 0 - print every single packet)")
        ("processed-rows", "Print the number of locally processed rows")

        ("interactive", "Process queries-file or --query query and start interactive mode")
        ("pager", po::value<std::string>(), "Pipe all output into this command (less or similar)")
        ("prompt", po::value<std::string>(), "Custom prompt string")

        ("max_memory_usage_in_client", po::value<std::string>(), "Set memory limit in client/local server")

        ("client_logs_file", po::value<std::string>(), "Path to a file for writing client logs. Currently we only have fatal logs (when the client crashes)")
        ("vim", "Use emulated vim editing mode.")
    ;
}

void ClientBase::addSettingsToProgramOptionsAndSubscribeToChanges(OptionsDescription & options_description)
{
    if (allow_repeated_settings)
        cmd_settings->addToProgramOptionsAsMultitokens(options_description.main_description.value());
    else
        cmd_settings->addToProgramOptions(options_description.main_description.value());

    if (allow_merge_tree_settings)
    {
        auto & main_options = options_description.main_description.value();
        cmd_merge_tree_settings->addToProgramOptionsIfNotPresent(main_options, allow_repeated_settings);
    }
}

void ClientBase::addOptionsToTheClientConfiguration(const CommandLineOptions & options)
{
    if (options.contains("verbose"))
        getClientConfiguration().setBool("verbose", true);

    /// Output execution time to stderr in batch mode.
    if (options.contains("time"))
        getClientConfiguration().setBool("print-time-to-stderr", true);

    if (options.contains("memory-usage") && !options["memory-usage"].defaulted())
    {
        const auto & memory_usage_mode = options["memory-usage"].as<std::string>();
        assertMemoryUsageMode(memory_usage_mode);
        getClientConfiguration().setString("print-memory-to-stderr", memory_usage_mode);
    }

    if (options.contains("query"))
        queries = options["query"].as<std::vector<std::string>>();
    if (options.contains("query_id"))
        getClientConfiguration().setString("query_id", options["query_id"].as<std::string>());
    if (options.contains("database"))
    {
        const auto & db = options["database"].as<std::string>();
        getClientConfiguration().setString("database", db);
        /// Mirror the value into the `database` setting so it's also sent with every query
        /// (this is what `?database=` does over HTTP). `Settings::addToProgramOptions` skips
        /// registering the `database` setting as its own CLI option because the client-side
        /// `--database,d` declaration above already owns that name; this is the bridge.
        cmd_settings->set("database", db);
    }
    if (options.contains("config-file"))
        getClientConfiguration().setString("config-file", options["config-file"].as<std::string>());
    if (options.contains("queries-file"))
    {
        if (isEmbeeddedClient())
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Reading queries from file is not allowed, because the client runs in an embedded mode");
        queries_files = options["queries-file"].as<std::vector<std::string>>();
    }
    if (options.contains("multiline"))
        getClientConfiguration().setBool("multiline", true);
    if (options.contains("vim"))
        getClientConfiguration().setBool("vim", true);
    if (options.contains("ignore-error"))
        getClientConfiguration().setBool("ignore-error", true);
    if (options.contains("format"))
    {
        const auto & fmt = options["format"].as<std::string>();
        getClientConfiguration().setString("format", fmt);
        /// Mirror to the corresponding setting (same rationale as `--database` above):
        /// the bidirectional `format` in `clickhouse-local`, the output-only `output_format`
        /// in `clickhouse-client` (see `mappedFormatOptionSetting`).
        cmd_settings->set(mappedFormatOptionSetting(), fmt);
    }
    if (options.contains("output-format"))
    {
        const auto & fmt = options["output-format"].as<std::string>();
        getClientConfiguration().setString("output-format", fmt);
        cmd_settings->set("output_format", fmt);
    }
    if (options.contains("input-format"))
    {
        const auto & fmt = options["input-format"].as<std::string>();
        getClientConfiguration().setString("input-format", fmt);
        cmd_settings->set("input_format", fmt);
    }
    if (options.contains("vertical"))
        getClientConfiguration().setBool("vertical", true);
    if (options.contains("stacktrace"))
        getClientConfiguration().setBool("stacktrace", true);
    if (options.contains("print-profile-events"))
        getClientConfiguration().setBool("print-profile-events", true);
    if (options.contains("profile-events-delay-ms") && !options["profile-events-delay-ms"].defaulted())
        getClientConfiguration().setUInt64("profile-events-delay-ms", options["profile-events-delay-ms"].as<UInt64>());
    if (options.contains("chime") && !options["chime"].defaulted())
        getClientConfiguration().setUInt64("chime-threshold-seconds", options["chime"].as<UInt64>());
    /// Whether to print the number of processed rows at
    if (options.contains("processed-rows"))
        getClientConfiguration().setBool("print-num-processed-rows", true);
    if (options.contains("progress") && !options["progress"].defaulted())
    {
        switch (options["progress"].as<ProgressOption>())
        {
            case DEFAULT:
                getClientConfiguration().setString("progress", "default");
                break;
            case OFF:
                getClientConfiguration().setString("progress", "off");
                break;
            case TTY:
                getClientConfiguration().setString("progress", "tty");
                break;
            case ERR:
                getClientConfiguration().setString("progress", "err");
                break;
        }
    }
    if (options.contains("progress-table") && !options["progress-table"].defaulted())
    {
        switch (options["progress-table"].as<ProgressOption>())
        {
            case DEFAULT:
                getClientConfiguration().setString("progress-table", "default");
                break;
            case OFF:
                getClientConfiguration().setString("progress-table", "off");
                break;
            case TTY:
                getClientConfiguration().setString("progress-table", "tty");
                break;
            case ERR:
                getClientConfiguration().setString("progress-table", "err");
                break;
        }
    }
    if (options.contains("enable-progress-table-toggle") && !options["enable-progress-table-toggle"].defaulted())
        getClientConfiguration().setBool("enable-progress-table-toggle", options["enable-progress-table-toggle"].as<bool>());
    if (options.contains("echo"))
        getClientConfiguration().setBool("echo", options["echo"].as<bool>());
    if (options.contains("echo-formatted"))
        getClientConfiguration().setBool("echo-formatted", options["echo-formatted"].as<bool>());
    if (options.contains("echo-query-id"))
        getClientConfiguration().setBool("echo-query-id", options["echo-query-id"].as<bool>());
    if (options.contains("echo-query-separator"))
        getClientConfiguration().setString("echo-query-separator", options["echo-query-separator"].as<std::string>());
    if (options.contains("disable_suggestion"))
        getClientConfiguration().setBool("disable_suggestion", true);
    if (options.contains("wait_for_suggestions_to_load"))
        getClientConfiguration().setBool("wait_for_suggestions_to_load", true);
    if (options.contains("suggestion_limit") && !options["suggestion_limit"].defaulted())
        getClientConfiguration().setInt("suggestion_limit", options["suggestion_limit"].as<int>());
    if (options.contains("highlight") && !options["highlight"].defaulted())
        getClientConfiguration().setBool("highlight", options["highlight"].as<bool>());
    if (options.contains("hints") && !options["hints"].defaulted())
        getClientConfiguration().setBool("hints", options["hints"].as<bool>());
    if (options.contains("history_file"))
    {
        if (isEmbeeddedClient())
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Specifying custom history file is not allowed, because the client runs in an embedded mode");
        getClientConfiguration().setString("history_file", options["history_file"].as<std::string>());
    }
    if (options.contains("history_max_entries") && !options["history_max_entries"].defaulted())
        getClientConfiguration().setUInt("history_max_entries", options["history_max_entries"].as<UInt32>());
    if (options.contains("interactive"))
        getClientConfiguration().setBool("interactive", true);
    if (options.contains("pager"))
    {
        if (isEmbeeddedClient())
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Specifying custom pager is not allowed, because the client runs in an embedded mode");
        getClientConfiguration().setString("pager", options["pager"].as<std::string>());
    }

    if (options.contains("prompt"))
        getClientConfiguration().setString("prompt", options["prompt"].as<std::string>());

    if (options.contains("oauth-url"))
        getClientConfiguration().setString("oauth-url", options["oauth-url"].as<std::string>());
    if (options.contains("oauth-client-id"))
        getClientConfiguration().setString("oauth-client-id", options["oauth-client-id"].as<std::string>());
    if (options.contains("oauth-client-secret"))
        getClientConfiguration().setString("oauth-client-secret", options["oauth-client-secret"].as<std::string>());
    if (options.contains("oauth-client-auth"))
        getClientConfiguration().setString("oauth-client-auth", options["oauth-client-auth"].as<std::string>());
    if (options.contains("oauth-audience"))
        getClientConfiguration().setString("oauth-audience", options["oauth-audience"].as<std::string>());
    if (options.contains("oauth-scope"))
        getClientConfiguration().setString("oauth-scope", options["oauth-scope"].as<std::string>());
    if (options.contains("oauth-device-uri"))
        getClientConfiguration().setString("oauth-device-uri", options["oauth-device-uri"].as<std::string>());
    if (options.contains("oauth-token-uri"))
        getClientConfiguration().setString("oauth-token-uri", options["oauth-token-uri"].as<std::string>());

    if (options.contains("log-level"))
        Poco::Logger::root().setLevel(options["log-level"].as<std::string>());
    if (options.contains("server_logs_file"))
    {
        if (isEmbeeddedClient())
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Writing server logs to a file is disabled, because the client runs in an embedded mode");
        server_logs_file = options["server_logs_file"].as<std::string>();
    }

    if (options.contains("proto_caps"))
    {
        std::string proto_caps_str = options["proto_caps"].as<std::string>();

        std::vector<std::string_view> proto_caps;
        splitInto<','>(proto_caps, proto_caps_str);

        for (auto cap_str : proto_caps)
        {
            std::string direction;

            if (cap_str.starts_with("send_"))
            {
                direction = "send";
                cap_str = cap_str.substr(std::string_view("send_").size());
            }
            else if (cap_str.starts_with("recv_"))
            {
                direction = "recv";
                cap_str = cap_str.substr(std::string_view("recv_").size());
            }

            if (cap_str != "chunked" && cap_str != "notchunked" && cap_str != "chunked_optional" && cap_str != "notchunked_optional")
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "proto_caps option is incorrect ({})", proto_caps_str);

            if (direction.empty())
            {
                getClientConfiguration().setString("proto_caps.send", std::string(cap_str));
                getClientConfiguration().setString("proto_caps.recv", std::string(cap_str));
            }
            else
                getClientConfiguration().setString("proto_caps." + direction, std::string(cap_str));
        }
    }
}

void ClientBase::remapClientConfigurationAliases()
{
    auto & config = getClientConfiguration();

    /// XML configuration idiomatically uses underscores while the CLI options (and thus the
    /// configuration keys the read sites use) are dashed. Accept the underscore spellings in
    /// the config file, unless the corresponding dashed key is already set (e.g. by a CLI flag).
    /// ConfigHelper::getBool treats the self-closing (empty) tag form (e.g. <echo_query_id/>)
    /// as `true`, which raw Poco boolean parsing would reject.
    static constexpr std::pair<const char *, const char *> boolean_aliases[] =
    {
        {"echo_formatted", "echo-formatted"},
        {"echo_query_id", "echo-query-id"},
        {"enable_progress_table_toggle", "enable-progress-table-toggle"},
    };

    for (const auto & [underscore_key, dashed_key] : boolean_aliases)
    {
        if (!config.has(dashed_key) && config.has(underscore_key))
            config.setBool(dashed_key, ConfigHelper::getBool(config, underscore_key));
    }
}

void ClientBase::validateClientConfiguration()
{
    auto & config = getClientConfiguration();

    /// The same modes are accepted for the `--memory-usage` CLI option; a typo in the config
    /// file must be rejected before any query is sent, not silently ignored.
    assertMemoryUsageMode(config.getString("print-memory-to-stderr", ""));

    /// `print-profile-events` is also read lazily (`onProfileEvents`), so a malformed value
    /// would otherwise throw only after the query has started. The empty form
    /// (`<print-profile-events/>`) idiomatically means "enabled", but `Poco` cannot parse an
    /// empty string as a boolean, so normalize it here.
    if (config.has("print-profile-events"))
    {
        if (config.getString("print-profile-events").empty())
        {
            config.setBool("print-profile-events", true);
        }
        else
        {
            try
            {
                config.getBool("print-profile-events");
            }
            catch (const Poco::Exception &)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Invalid value '{}' for the 'print-profile-events' configuration key: expected a boolean",
                    config.getString("print-profile-events"));
            }
        }
    }

    /// Numeric keys whose values are read lazily at their use sites (the reads there keep
    /// their fallbacks; this check only guarantees they cannot throw mid-query). Each key must be
    /// validated with the same parser (and thus the same range) as its eventual read site,
    /// otherwise a value that is only out of range for the narrower consumer would pass here
    /// and still throw later.
    auto validate_numeric_key = [&](const char * key, auto && parse)
    {
        if (!config.has(key))
            return;
        try
        {
            parse(key);
        }
        catch (const Poco::Exception &)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Invalid value '{}' for the '{}' configuration key: expected a number",
                config.getString(key), key);
        }
    };

    /// Read via getUInt64 in ClientBase::onProfileEvents and ClientBase::processParsedSingleQuery.
    validate_numeric_key("chime-threshold-seconds", [&](const char * key) { config.getUInt64(key); });
    validate_numeric_key("profile-events-delay-ms", [&](const char * key) { config.getUInt64(key); });
    /// Read via getUInt in ClientBase::runInteractive.
    validate_numeric_key("history_max_entries", [&](const char * key) { config.getUInt(key); });
    /// Read via getInt in Client::connect and ClientBase::runInteractive.
    validate_numeric_key("suggestion_limit", [&](const char * key) { config.getInt(key); });
}

void ClientBase::runInteractive()
{
    if (getClientConfiguration().has("query_id"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "query_id could be specified only in non-interactive mode");
    if (getClientConfiguration().getBool("print-time-to-stderr", false))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "time option could be specified only in non-interactive mode");

    initQueryIdFormats();

#if USE_CLIENT_AI
    /// AI SQL generation is disabled for the embedded client (SSH and WebSocket protocols)
    /// because it accesses the environment (API keys) which could be a security concern.
    if (!isEmbeeddedClient())
        initAIProvider();
#endif

    /// Initialize DateLUT here to avoid counting time spent here as query execution time.
    const auto local_tz = DateLUT::instance().getTimeZone();

    suggest.emplace();
    if (load_suggestions)
    {
        /// Load suggestion data from the server.
        if (isEmbeeddedClient())
        {
            /// The embedded client runs inside the server process, and its session was authenticated
            /// externally, e.g. by an SSH key, so a separate connection for loading suggestions cannot
            /// be created: there are no credentials to authenticate it with. (A `LocalConnection`
            /// created from a bare context would try the `default` user with an empty password.)
            /// Load suggestions synchronously through the main connection: it is idle at this point,
            /// and the embedded client always waits for suggestions to load anyway.
            /// This is a query exchange on the shared connection. Keep the same
            /// resynchronization discipline as the fallback below, because `load`
            /// reports failures rather than propagating them.
            if (connection_needs_resynchronization)
                resynchronizeConnectionAfterError();
            connection_needs_resynchronization = true;
            suggest->load(*connection, connection_parameters.timeouts, getClientConfiguration().getInt("suggestion_limit", 10000), client_context->getClientInfo(), client_context->getSettingsRef(), error_stream);
            if (suggest->lastExchangeEndedInSync())
                connection_needs_resynchronization = false;
        }
        else if (client_context->getApplicationType() == Context::ApplicationType::CLIENT)
            suggest->load<Connection>(client_context, connection_parameters, getClientConfiguration().getInt("suggestion_limit", 10000), wait_for_suggestions_to_load);
        else if (client_context->getApplicationType() == Context::ApplicationType::LOCAL || client_context->getApplicationType() == Context::ApplicationType::SERVER)
            suggest->load<LocalConnection>(client_context, connection_parameters, getClientConfiguration().getInt("suggestion_limit", 10000), wait_for_suggestions_to_load);
    }

    if (home_path.empty())
    {
        const char * home_path_cstr = getenv("HOME"); // NOLINT(concurrency-mt-unsafe)
        if (home_path_cstr)
            home_path = home_path_cstr;
    }

    history_max_entries = getClientConfiguration().getUInt("history_max_entries", 1000000);

    LineReader::Patterns query_extenders = {"\\"};
    LineReader::Patterns query_delimiters = {";", "\\G", "\\G;"};
    char word_break_characters[] = " \t\v\f\a\b\r\n`~!@#$%^&*()-=+[{]}\\|;:'\",<.>/?";

    std::unique_ptr<LineReader> lr;


#if USE_REPLXX
    ReplxxLineReader::Highlighter highlight_callback{};

    if (ConfigHelper::getBool(getClientConfiguration(), "highlight", true))
    {
        highlight_callback = [this](const String & query, std::vector<replxx::Replxx::Color> & colors, int pos, bool & last_is_delimiter)
        {
            highlight(query, colors, *client_context, pos, rainbow_parentheses, &last_is_delimiter);
        };
    }

    /// Don't allow embedded client to read from and write to any file on the server's filesystem.
    String actual_history_file_path;
    if (!isEmbeeddedClient())
    {
        /// Load command history if present.
        bool should_create_parent_directories = false;
        if (getClientConfiguration().has("history_file"))
            history_file = getClientConfiguration().getString("history_file");
        else
        {
            history_file = getHistoryFilePath();

            /// Avoid creating parent directories
            /// if history file path was specified explicitly in config.
            should_create_parent_directories = true;
        }

        if (!history_file.empty() && !fs::exists(history_file))
        {
            /// Avoid TOCTOU issue.
            try
            {
                if (should_create_parent_directories && history_file.has_parent_path())
                    fs::create_directories(history_file.parent_path());

                FS::createFile(history_file);
            }
            catch (const ErrnoException & e)
            {
                if (e.getErrno() != EEXIST)
                    error_stream << getCurrentExceptionMessage(false) << '\n';
            }
        }

        actual_history_file_path = history_file;
    }

    auto options = ReplxxLineReader::Options
    {
        .suggest = *suggest,
        .history_file_path = actual_history_file_path,
        .history_max_entries = history_max_entries,
        .multiline = getClientConfiguration().has("multiline"),
        .ignore_shell_suspend = getClientConfiguration().getBool("ignore_shell_suspend", true),
        .embedded_mode = isEmbeeddedClient(),
        .interactive_history_legacy_keymap = getClientConfiguration().getBool("interactive_history_legacy_keymap", false),
        /// Hints need color, so they are enabled only together with highlighting. Client slash
        /// commands have a static list and can therefore remain hinted when suggestions are off.
        .enable_hints = ConfigHelper::getBool(getClientConfiguration(), "hints", true)
            && ConfigHelper::getBool(getClientConfiguration(), "highlight", true),
        .enable_suggestion_hints = !getClientConfiguration().getBool("disable_suggestion", false),
        /// The `/`-commands (`/help`, `/man`, `/clear`) are the client's own; they are dispatched in
        /// `processQueryText`, so offer them here.
        .enable_slash_commands = true,
        .vim = getClientConfiguration().getBool("vim", false),
        .extenders = query_extenders,
        .delimiters = query_delimiters,
        .word_break_characters = word_break_characters,
        .highlighter = highlight_callback,
        .input_stream = input_stream,
        .output_stream = output_stream,
        .in_fd = stdin_fd,
        .out_fd = stdout_fd,
        .err_fd = stderr_fd,
    };

    lr = std::make_unique<ReplxxLineReader>(std::move(options));
#else
    lr = LineReader(
        history_file,
        getClientConfiguration().has("multiline"),
        query_extenders,
        query_delimiters,
        word_break_characters,
        input_stream,
        output_stream,
        stdin_fd
    );
#endif

    /// Enable bracketed-paste-mode so that we are able to paste multiline queries as a whole.
    lr->enableBracketedPaste();

    /// The `psql`-style commands. `\d` follows `psql` in expanding to a listing of the tables when
    /// it is used without an argument and to a description of a table when a table name is given.
    struct BackslashAlias
    {
        std::string_view command;
        std::string_view query;
        /// The query to use when the argument is the name of a table; empty if the command has no
        /// such form and the argument always continues `query`.
        std::string_view query_for_table;
    };

    static const std::initializer_list<BackslashAlias> backslash_aliases =
        {
            { "\\l", "SHOW DATABASES", {} },
            { "\\d", "SHOW TABLES", "DESCRIBE TABLE" },
            { "\\c", "USE", {} },
        };

    static const std::initializer_list<String> repeat_last_input_aliases =
        {
            ".",  /// Vim shortcut
            "/"   /// Oracle SQL Plus shortcut
        };

    String last_input;

    do
    {
        String input;
        {
            /// Enable bracketed-paste-mode so that we are able to paste multiline queries as a whole.
            /// But keep it disabled outside of query input, because it breaks password input
            /// (e.g. if we need to reconnect and show a password prompt).
            /// (Alternatively, we could make the password input ignore the control sequences.)
            lr->enableBracketedPaste();
            SCOPE_EXIT_SAFE({ lr->disableBracketedPaste(); });

            // Check if we have a prepopulated query to show
            if (!next_query_to_prepopulate.empty())
            {
                lr->setInitialText(next_query_to_prepopulate);
                next_query_to_prepopulate.clear();
            }

            if (on_waiting_for_query_input)
                on_waiting_for_query_input(true);
            SCOPE_EXIT_SAFE({
                if (on_waiting_for_query_input)
                    on_waiting_for_query_input(false);
            });

            input = lr->readLine(getPrompt(), ":-] ");
        }

        if (input.empty())
            break;

        has_vertical_output_suffix = false;
        if (input.ends_with("\\G") || input.ends_with("\\G;"))
        {
            if (input.ends_with("\\G"))
                input.resize(input.size() - 2);
            else if (input.ends_with("\\G;"))
                input.resize(input.size() - 3);

            has_vertical_output_suffix = true;
        }

        for (const auto & [command, query, query_for_table] : backslash_aliases)
        {
            auto it = std::search(input.begin(), input.end(), command.begin(), command.end());
            if (it != input.end() && std::all_of(input.begin(), it, isWhitespaceASCII))
            {
                it += command.size();
                if (it == input.end() || isWhitespaceASCII(*it) || *it == ';')
                {
                    const std::string_view argument(it, input.end());

                    String new_input{!query_for_table.empty() && isTableNameArgument(argument) ? query_for_table : query};
                    // append the rest of input to the query
                    // for parameters support, e.g. \c db_name -> USE db_name
                    new_input.append(argument);
                    input = std::move(new_input);
                    break;
                }
            }
        }

        for (const auto & alias : repeat_last_input_aliases)
        {
            if (input == alias)
            {
                input  = last_input;
                break;
            }
        }

        if (suggest && suggest->getLastError() == ErrorCodes::USER_SESSION_LIMIT_EXCEEDED)
        {
            // If a separate connection loading suggestions failed to open a new session,
            // use the main session to receive them.
            /// This is a query exchange on the shared connection, so it follows the same
            /// resynchronization discipline as the regular queries (see the comment in
            /// `executeQueryForSingleString`): a failed query of this session may have left the
            /// protocol desynchronized, and the flag has to stay armed for the time of the
            /// exchange, because `load` swallows its failures - including a transport failure in
            /// the middle of the exchange, which the next query of the session would otherwise
            /// run into. The flag is cleared when the exchange ended with the protocol in sync -
            /// with `EndOfStream` or with a server exception, which is the terminal packet of
            /// the exchange, just like in the `help` exchanges. After a mid-exchange transport
            /// or client failure it stays armed, and the next query resynchronizes the
            /// connection with a round trip.
            if (connection_needs_resynchronization)
                resynchronizeConnectionAfterError();
            connection_needs_resynchronization = true;
            suggest->load(*connection, connection_parameters.timeouts, getClientConfiguration().getInt("suggestion_limit", 10000), client_context->getClientInfo(), client_context->getSettingsRef(), error_stream);
            if (suggest->lastExchangeEndedInSync())
                connection_needs_resynchronization = false;
        }

        try
        {
            if (!processQueryText(input))
                break;
            last_input = input;
        }
        catch (const Exception & e)
        {
            if (e.code() == ErrorCodes::USER_EXPIRED)
                break;

            /// We don't need to handle the test hints in the interactive mode.
            error_stream << "Exception on client:" << std::endl << getExceptionMessage(e, print_stack_trace, true) << std::endl << std::endl;
            client_exception.reset(e.clone());
        }

        if (client_exception && connection_needs_resynchronization)
        {
            /// client_exception may have been set above or elsewhere.
            /// A client-side exception in the middle of a query exchange results in the loss of
            /// sync in the connection protocol, so we reconnect and allow to enter the next query.
            /// An exception before anything has been sent to the server (the flag is not armed
            /// then) leaves the connection in sync, and a reconnection would only lose the
            /// session state.
            resynchronizeConnectionAfterError();
        }
    }
    while (true);

    if (isNewYearMode())
        output_stream << "Happy new year." << std::endl;
    else if (isChineseNewYearMode(local_tz))
        output_stream << "Happy Chinese new year. 春节快乐!" << fmt::format(" {}年快乐.", getChineseZodiac()) << std::endl;
    else
        output_stream << "Bye." << std::endl;
}


bool ClientBase::processMultiQueryFromFile(const String & file_name)
{
    if (isEmbeeddedClient())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Reading queries from file is not supported for an embedded client");

    String queries_from_file;

    ReadBufferFromFile in(file_name);
    readStringUntilEOF(queries_from_file, in);

    /// For `clickhouse-local` only: same entry point as `-q` / stdin so meta-commands (`clear`, `ls`,
    /// `\i`, …) work for whole-file input. Remote `clickhouse-client` keeps `executeMultiQuery` so
    /// `--queries-file` does not apply `exit_strings` and other text-level metas (avoids silent
    /// behavior changes for batch automation).
    if (supportsLocalMetaCommands())
        return processQueryText(queries_from_file);
    return executeMultiQuery(queries_from_file);
}

void ClientBase::runNonInteractive()
{
    if (delayed_interactive || echo_query_id)
        initQueryIdFormats();

#if USE_CLIENT_AI
    if (!isEmbeeddedClient())
        initAIProvider();
#endif

    if (!buzz_house && !queries_files.empty())
    {
        for (const auto & queries_file : queries_files)
        {
            for (const auto & interleave_file : interleave_queries_files)
                if (!processMultiQueryFromFile(interleave_file))
                    return;

            if (!processMultiQueryFromFile(queries_file))
                return;
        }

        return;
    }

    if (buzz_house)
    {
        if (!buzzHouse())
            return;
    }
    else if (!buzz_house && !queries.empty())
    {
        for (const auto & query : queries)
        {
            if (!processQueryText(query))
                return;
        }
    }
    else
    {
        /// If 'query' parameter is not set, read a query from stdin.
        /// The query is read entirely into memory (streaming is disabled).
        ReadBufferFromFileDescriptor in(stdin_fd);
        String text;
        readStringUntilEOF(text, in);
        processQueryText(text);
    }
}

fs::path ClientBase::getHistoryFilePath()
{
    auto * history_file_from_env = getenv("CLICKHOUSE_HISTORY_FILE"); // NOLINT(concurrency-mt-unsafe)
    if (history_file_from_env)
        return history_file_from_env;

    /// Client query history was stored in ~/.clickhouse-client-history
    /// before moving to $XDG_STATE_HOME/clickhouse/client-query-history.
    /// We'll pick up the old file and use it if it is already present.
    auto * home_path = getenv("HOME"); // NOLINT(concurrency-mt-unsafe)
    if (home_path)
    {
        auto path_in_home_dir = fs::path(home_path) / ".clickhouse-client-history";

        if (fs::exists(path_in_home_dir))
            return path_in_home_dir;
    }

    auto xdg_state_home = XDGBaseDirectories::getStateHome();
    if (!xdg_state_home.empty())
        return xdg_state_home / "client-query-history";

    throw Exception(ErrorCodes::CANNOT_OPEN_FILE, "Neither $CLICKHOUSE_HISTORY_FILE, $HOME nor $XDG_STATE_HOME is set; cannot place history file.");
}

#if !USE_FUZZING_MODE
void ClientBase::runLibFuzzer() {}
#endif

void ClientBase::clearTerminal()
{
    /// Move to the beginning of the line
    /// and clear until end of screen.
    /// It is needed if garbage is left in terminal.
    /// Show cursor. It can be left hidden by invocation of previous programs.
    /// A test for this feature: perl -e 'print "x"x100000'; echo -ne '\033[0;0H\033[?25l'; clickhouse-client
    output_stream << "\r" "\033[0J" "\033[?25h";
}

void ClientBase::showClientVersion()
{
    output_stream << VERSION_NAME << " " + getName() + " version " << VERSION_STRING << VERSION_OFFICIAL << "." << std::endl;
}

}
