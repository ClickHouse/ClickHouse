#include <base/pathToString.h>
#include <Core/ProtocolDefines.h>
#include "config.h"

#include <Client/ClientBase.h>
#include <Client/Autocomplete.h>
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

#if USE_CLIENT_AI
#include <Client/AI/AIAgent.h>
#include <Client/AI/AIClientFactory.h>
#include <Client/AI/AIConfiguration.h>
#include <Client/AI/AIPrompts.h>
#include <Client/AI/AIProviderSetup.h>
#include <Client/AI/AIQueryValidation.h>
#endif

#include <Core/Block.h>
#include <Core/Protocol.h>
#include <Core/Settings.h>
#include <Formats/FormatSettings.h>
#include <Common/Config/ConfigHelper.h>
#include <Common/DateLUT.h>
#include <Common/MemoryTracker.h>
#include <Common/formatReadable.h>
#include <Common/scope_guard_safe.h>
#include <Common/Exception.h>
#include <Common/ErrnoException.h>
#include <Common/ErrorCodes.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Common/getUserHomePath.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>
#include <Common/TerminalSize.h>
#include <Common/StringUtils.h>
#include <Common/filesystemHelpers.h>
#include <Common/NetException.h>
#include <Common/SensitiveDataMasker.h>
#include <Common/quoteString.h>
#include <Common/SignalHandlers.h>
#include <Common/tryGetFileNameByFileDescriptor.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Formats/FormatFactory.h>

#include <Parsers/Lexer.h>
#include <Parsers/parseQuery.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/hideSecretsInUnparsedQuery.h>
#include <Parsers/ASTFromJSON.h>
#include <Parsers/IAST.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTCreateSQLFunctionQuery.h>
#include <Parsers/ASTCreateWasmFunctionQuery.h>
#include <Parsers/Access/ASTCreateUserQuery.h>
#include <Parsers/ASTDropQuery.h>
#include <Parsers/ASTExplainQuery.h>
#include <Parsers/TablePropertiesQueriesASTs.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTUseQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTQueryWithOutput.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/Kusto/KQLLexer.h>
#include <Parsers/Kusto/parseKQLQuery.h>
#include <Parsers/Polyglot/ParserPolyglotQuery.h>
#include <Parsers/Trino/ParserTrinoQuery.h>
#include <Parsers/Trino/TrinoSyntaxTranslator.h>
#include <Parsers/Prometheus/ParserPrometheusQuery.h>
#include <Parsers/LogsQL/LogsQLLexer.h>
#include <Parsers/LogsQL/ParserLogsQLQuery.h>
#include <Parsers/LogsQL/parseLogsQLQuery.h>

#include <IO/Ask.h>
#include <IO/CompressionMethod.h>
#include <IO/ForkWriteBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/SharedThreadPools.h>
#include <IO/WriteBufferDecorator.h>
#include <IO/WriteBufferFromFileDescriptor.h>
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

#include <algorithm>
#include <array>
#include <filesystem>
#include <limits>
#include <list>
#include <map>
#include <set>
#include <memory>
#include <mutex>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <csignal>
#include <boost/algorithm/string/case_conv.hpp>
#include <boost/algorithm/string/replace.hpp>
#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string.hpp>

#include <Common/config_version.h>
#include <Common/XDGBaseDirectories.h>
#include <Common/DateLUTImpl.h>
#include <base/find_symbols.h>

#if defined(OS_WINDOWS)
#include <Poco/UnWindows.h>
#include <io.h>
#else
#include <poll.h>
#endif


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
    extern const SettingsString database;
    extern const SettingsDialect dialect;
    extern const SettingsSeconds receive_timeout;
    extern const SettingsSeconds send_timeout;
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
    extern const SettingsBool format_display_secrets_in_show_and_select;
    extern const SettingsSnappyMode snappy_mode;
    extern const SettingsBool use_client_time_zone;
    extern const SettingsTimezone session_timezone;
    extern const SettingsUInt64 readonly;
    extern const SettingsSeconds max_execution_time;
    extern const SettingsSeconds max_execution_time_leaf;
    extern const SettingsUInt64 max_memory_usage;
    extern const SettingsUInt64 max_memory_usage_for_user;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int SYNTAX_ERROR;
    extern const int NETWORK_ERROR;
    extern const int DEADLOCK_AVOIDED;
    extern const int CLIENT_OUTPUT_FORMAT_SPECIFIED;
    extern const int UNKNOWN_PACKET_FROM_SERVER;
    extern const int NO_DATA_TO_INSERT;
    extern const int UNEXPECTED_PACKET_FROM_SERVER;
    extern const int INVALID_USAGE_OF_INPUT;
    extern const int CANNOT_SET_SIGNAL_HANDLER;
    extern const int LOGICAL_ERROR;
    extern const int CANNOT_OPEN_FILE;
    extern const int FILE_DOESNT_EXIST;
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

#if USE_CLIENT_AI
/// Drop the ANSI escape sequences from a message formatted for the terminal, so it can be reused
/// where the markup is not rendered (the prompt of the AI agent).
String stripTerminalEscapeSequences(const String & text)
{
    String result;
    result.reserve(text.size());

    for (size_t i = 0; i < text.size();)
    {
        if (text[i] != '\x1b')
        {
            result += text[i];
            ++i;
            continue;
        }

        ++i;
        /// A CSI sequence (`ESC [`, which is what the highlighting uses) runs until a byte in the
        /// `@`..`~` range; anything else is treated as a two-character escape sequence.
        if (i < text.size() && text[i] == '[')
        {
            ++i;
            while (i < text.size() && !(text[i] >= '@' && text[i] <= '~'))
                ++i;
        }
        if (i < text.size())
            ++i;
    }

    return result;
}
#endif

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
            if (fs::exists(pathFromString(tmp_file)))
                fs::remove(pathFromString(tmp_file));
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
                fs::rename(pathFromString(tmp_file), pathFromString(out_file));
            }
            catch (const fs::filesystem_error & e)
            {
                /// Clean up temporary file
                if (fs::exists(pathFromString(tmp_file)))
                    fs::remove(pathFromString(tmp_file));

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

/// The settings that the server turns into a part of a `SELECT` after parsing it: `select` replaces
/// its projection, `filter` and `order` / `sort` add clauses evaluated over its result, and
/// `implicit_table_at_top_level` supplies the table of a query that names none. A session can hold
/// them unseen by the client (a settings profile with `apply_settings_from_server = 0`, a
/// `SET profile`), and then every query the client sends evaluates them - so they are reset for the
/// queries the client runs on its own (internal queries, the read-only tool of the AI agent). None
/// of them restricts what a query may read, so resetting them does not loosen anything.
static constexpr std::array query_construction_settings{"select", "filter", "order", "sort", "implicit_table_at_top_level"};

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

void validate(boost::any & value, const std::vector<std::string> & values, ProgressOption * /*target_type*/, int)
{
    po::validators::check_first_occurrence(value);
    const std::string & text = po::validators::get_single_string(values);

    /// The value is one word, as when it was read from a stream: what follows the word is an error,
    /// and the word itself is checked first.
    const size_t word_end = text.find_first_of(" \t\n\v\f\r");
    const ProgressOption progress = toProgressOption(text.substr(0, word_end));
    if (word_end != std::string::npos)
        throw po::invalid_option_value(text);

    value = progress;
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

/// Returns true when both descriptors refer to the same open file or pipe.
static bool fileDescriptorsReferToSameFile(int lhs_fd, int rhs_fd)
{
    if (lhs_fd < 0 || rhs_fd < 0)
        return false;

    if (lhs_fd == rhs_fd)
        return true;

#if defined(OS_WINDOWS)
    /// `st_ino` is always zero on Windows, so compare the kernel objects behind the handles instead:
    /// a redirection such as `2>&1` duplicates the handle of stdout, and both handles refer to the same object.
    /// `CompareObjectHandles` (Windows 10 and newer) is resolved at runtime, because not every mingw-w64
    /// import library of `kernel32` has it. It is exported by `KernelBase.dll` (which is always loaded
    /// on Windows 10 and newer); `kernel32.dll` is checked as well in case a future version forwards it there.
    using CompareObjectHandlesFunction = BOOL (WINAPI *)(HANDLE, HANDLE);
    static const auto compare_object_handles = []() -> CompareObjectHandlesFunction
    {
        for (const wchar_t * module_name : {L"KernelBase.dll", L"kernel32.dll"})
        {
            HMODULE module = GetModuleHandleW(module_name);
            if (!module)
                continue;
            if (auto * function = GetProcAddress(module, "CompareObjectHandles"))
                return reinterpret_cast<CompareObjectHandlesFunction>(reinterpret_cast<void *>(function));
        }
        return nullptr;
    }();

    if (!compare_object_handles)
        return false;

    auto * lhs_handle = reinterpret_cast<HANDLE>(_get_osfhandle(lhs_fd));
    auto * rhs_handle = reinterpret_cast<HANDLE>(_get_osfhandle(rhs_fd));
    if (lhs_handle == INVALID_HANDLE_VALUE || rhs_handle == INVALID_HANDLE_VALUE)
        return false;

    return lhs_handle == rhs_handle || compare_object_handles(lhs_handle, rhs_handle);
#else
    struct stat lhs_stat{};
    struct stat rhs_stat{};
    if (fstat(lhs_fd, &lhs_stat) != 0 || fstat(rhs_fd, &rhs_stat) != 0)
        return false;

    return lhs_stat.st_dev == rhs_stat.st_dev
        && lhs_stat.st_ino == rhs_stat.st_ino;
#endif
}

/// Wrapper for write buffer to execute callback before flush.
/// Used to prevent progress flickering.
/// When constructed with a raw pointer the nested buffer is treated as a borrowed reference:
/// this wrapper neither finalizes nor cancels it, because the nested buffer (e.g. the client's
/// persistent `std_out`) is shared and reused across queries.
/// When constructed with an owning pointer, the nested buffer is finalized or canceled with it.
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

    void finalizeImpl() override
    {
        next();
        if (owning_holder)
            out->finalize();
    }

    void cancelImpl() noexcept override
    {
        if (owning_holder)
            out->cancel();
    }

private:
    std::function<void()> on_flush_callback;
};

namespace
{

/// Whether the descriptor is a terminal. On Windows `isatty` is true for every character device,
/// `NUL` included, and treating `NUL` as a terminal would select the interactive mode, which waits
/// for console input that never comes. Only a console handle is a terminal there.
bool isTerminal(int fd)
{
#if defined(OS_WINDOWS)
    const auto handle = reinterpret_cast<HANDLE>(_get_osfhandle(fd));
    DWORD mode = 0;
    return handle != INVALID_HANDLE_VALUE && GetConsoleMode(handle, &mode);
#else
    return isatty(fd);
#endif
}

}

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
    int err_fd_
)
    : output_stream(out_fd_)
    , error_stream(err_fd_)
    , stdin_fd(in_fd_)
    , stdout_fd(out_fd_)
    , stderr_fd(err_fd_)
    , cmd_settings(std::make_unique<Settings>())
    , cmd_merge_tree_settings(std::make_unique<MergeTreeSettings>())
    , std_in(std::make_unique<ReadBufferFromFileDescriptor>(in_fd_))
    , std_out(std::make_unique<AutoCanceledWriteBuffer<WriteBufferToStdout>>(out_fd_, stdout_is_broken))
    , progress_indication(in_fd_, err_fd_)
    , progress_table(in_fd_, err_fd_)
{
    stdin_is_a_tty = isTerminal(in_fd_);
    stdout_is_a_tty = isTerminal(out_fd_);
    stderr_is_a_tty = isTerminal(err_fd_);
    terminal_width = getTerminalWidth(in_fd_, err_fd_);

#if USE_CLIENT_AI
    ai_query_context = std::make_shared<QueryContextBuffer>();
#endif
}

ASTPtr ClientBase::parseQuery(const char *& pos, const char * end, const Settings & settings, bool allow_multi_statements, const char * raw_query_begin)
{
    std::unique_ptr<IParserBase> parser;
    ASTPtr res;

    /// `tryParseQuery` moves `pos` even when the parse fails, so the beginning of the text being
    /// parsed is remembered here, for the AI context buffer to record what the user has typed.
    [[maybe_unused]] const char * const query_begin = pos;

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
                error_stream << "Exception on client:\n" << getExceptionMessage(e, print_stack_trace, true) << "\n\n" << flush;
                client_exception.reset(e.clone());
#if USE_CLIENT_AI
                recordParseErrorForAIContext({query_begin, static_cast<size_t>(end - query_begin)}, getExceptionMessage(e, false));
#endif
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
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "The PRQL dialect was removed. Use `SET dialect = 'clickhouse'` to switch to ClickHouse SQL, which has pipe operators (`|>`)");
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
                error_stream << "Exception on client:\n" << getExceptionMessage(e, print_stack_trace, true) << "\n\n" << flush;
                client_exception.reset(e.clone());
#if USE_CLIENT_AI
                recordParseErrorForAIContext({query_begin, static_cast<size_t>(end - query_begin)}, getExceptionMessage(e, false));
#endif
                return nullptr;
            }

            if (!res)
            {
                error_stream << "\n" << message << "\n\n" << flush;
#if USE_CLIENT_AI
                /// A parse failure is reported without an exception here, so it is recorded now:
                /// otherwise the query the user has just typed and its error would be missing from
                /// the context of the AI agent, which is exactly the case they ask it to fix.
                recordParseErrorForAIContext({query_begin, static_cast<size_t>(end - query_begin)}, message);
#endif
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
    if (client_context->getSettingsRef()[Setting::dialect] == Dialect::promql)
    {
        /// The SQL lexer treats `#` comments differently from PromQL (e.g. it ends them only at LF),
        /// so it can swallow the next PromQL statement after a CR-terminated comment.
        /// Skip the trailing semicolons and find the next statement with PromQL comment rules.
        const char * pos = this_query_end;
        const char * next_query_begin = all_queries_end;
        while (pos < all_queries_end)
        {
            if (isWhitespaceASCII(*pos))
            {
                ++pos;
            }
            else if (*pos == ';')
            {
                ++pos;
                this_query_end = pos;
            }
            else if (*pos == '#')
            {
                pos = find_first_symbols<'\r', '\n'>(pos, all_queries_end);
            }
            else
            {
                next_query_begin = pos;
                break;
            }
        }

        /// Include the trailing same-line comment, as for SQL below.
        const char * newline = find_first_symbols<'\r', '\n'>(this_query_end, all_queries_end);
        if (newline <= next_query_begin)
            this_query_end = newline;
        return;
    }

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


/// `EXPLAIN` must resolve the same sources and destination as the statement it explains.
static const IAST * unwrapExplain(const IAST * query)
{
    while (const auto * explain = query->as<ASTExplainQuery>())
    {
        if (!explain->getExplainedQuery())
            break;
        query = explain->getExplainedQuery().get();
    }
    return query;
}


/// An uploaded table takes precedence over an unqualified destination on the server.
/// `CREATE TABLE` qualifies its destination with the current database, except for temporary tables.
static String getUnqualifiedWriteTarget(const IAST & query, const NameToNameMap & parameters)
{
    const auto * statement = unwrapExplain(&query);
    ASTPtr target;
    if (const auto * insert = statement->as<ASTInsertQuery>())
    {
        if (insert->table_id)
            return insert->table_id.hasDatabase() ? String{} : insert->table_id.table_name;
        if (!insert->database)
            target = insert->table;
    }
    else if (const auto * create = statement->as<ASTCreateQuery>(); create && create->isTemporary())
        target = create->table;

    if (!target)
        return {};
    if (!target->as<ASTIdentifier &>().isParam())
        return getIdentifierName(target);

    /// Substitute on a copy of the whole query, as on the server. `SETTINGS param_*` on the
    /// statement or an enclosing `EXPLAIN` can override the destination for this query only.
    auto resolved = query.clone();
    ReplaceQueryParameterVisitor(parameters).visit(resolved);
    const auto * resolved_statement = unwrapExplain(resolved.get());
    if (const auto * insert = resolved_statement->as<ASTInsertQuery>())
        return insert->getTable();
    return resolved_statement->as<const ASTCreateQuery &>().getTable();
}


/// Convert external tables to ExternalTableData and send them using the connection.
void ClientBase::sendExternalTables(ASTPtr parsed_query)
{
    ExternalTablesData tables;
    if (external_tables.empty() && external_scalars.empty())
    {
        connection->sendExternalTablesData(tables);
        return;
    }

    if (isEmbeeddedClient())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "External tables are not allowed in embedded mode");

    const auto * statement = unwrapExplain(parsed_query.get());
    const auto * insert = statement->as<ASTInsertQuery>();
    const auto * create = statement->as<ASTCreateQuery>();
    const bool can_use_external_data = statement->as<ASTSelectWithUnionQuery>()
        || statement->as<ASTDescribeQuery>()
        || (insert && insert->select)
        || (create && create->select && !create->attach && !create->isView());

    if (!can_use_external_data)
    {
        if (!is_interactive)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "External data requires SELECT, DESCRIBE, INSERT SELECT, CREATE TABLE AS SELECT or EXPLAIN of such a query");

        /// The server still expects the end of external data, even for a query such as `SET`.
        connection->sendExternalTablesData(tables);
        return;
    }

    const auto target = external_tables.empty() ? String{} : getUnqualifiedWriteTarget(*parsed_query, query_parameters);
    for (auto & table : external_tables)
    {
        if (!target.empty() && table.name == target)
        {
            if (!is_interactive)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "External table {} would shadow the destination table. Qualify the destination with its database or rename the external table",
                    backQuoteIfNeed(target));
            continue;
        }
        tables.emplace_back(table.getData(client_context));
    }

    Scalars scalars;
    for (auto & table : external_scalars)
        scalars[table.name] = table.getScalar(client_context);

    if (!scalars.empty())
        connection->sendScalarsData(scalars);
    connection->sendExternalTablesData(tables);
}


/// The output format reads each column with the type of the same column of its header.
static void checkResultBlockStructure(const Block & block, const Block & header, std::string_view kind)
{
    bool matches = block.columns() == header.columns();
    for (size_t i = 0; matches && i < header.columns(); ++i)
    {
        const auto & column = block.getByPosition(i);
        const auto & expected = header.getByPosition(i);
        matches = column.name == expected.name && column.type->equals(*expected.type);
    }

    if (!matches)
        throw Exception(
            ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
            "Unexpected structure of a block of {} from the server: {}, expected: {}",
            kind, block.dumpStructure(), header.cloneEmpty().dumpStructure());
}


void ClientBase::onData(Block & block, ASTPtr parsed_query)
{
    if (block.empty() || local_format_error_happened)
        return;

    processed_rows_from_blocks += block.rows();
    /// Even if all blocks are empty, we still need to initialize the output stream to write empty resultset.
    initOutputFormat(block, parsed_query);
    checkResultBlockStructure(block, output_format->getPort(IOutputFormat::PortKind::Main).getHeader(), "data");

#if USE_CLIENT_AI
    /// Sample the result for the context buffer of the AI agent (blocks without rows contribute the header).
    if (is_interactive && ai_query_context)
        ai_query_context->addBlock(block);
#endif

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

    /// Restore progress bar and progress table after data block.
    if (need_render_progress && tty_buf)
    {
        if (select_into_file && !select_into_file_and_stdout)
            error_stream << "\r" << flush;
        std::unique_lock lock(tty_mutex);
        progress_indication.writeProgress(*tty_buf, lock);
    }
    if (need_render_progress_table && tty_buf && !cancelled)
    {
        if (!need_render_progress && select_into_file && !select_into_file_and_stdout)
            error_stream << "\r" << flush;
        std::unique_lock lock(tty_mutex);
        progress_table.writeTable(*tty_buf, lock, progress_table_toggle_on.load(), progress_table_toggle_enabled, false);
    }
}


void ClientBase::onLogData(Block & block)
{
    initLogsOutputStream();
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
    checkResultBlockStructure(block, output_format->getPort(IOutputFormat::PortKind::Main).getHeader(), "totals");
    if (block.rows() != 1)
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
            "Received totals with {} rows instead of 1 from the server", block.rows());
    output_format->setTotals(materializeBlock(block, !output_format->supportsSpecialSerializationKinds()));
}


void ClientBase::onExtremes(Block & block, ASTPtr parsed_query)
{
    if (local_format_error_happened)
        return;
    initOutputFormat(block, parsed_query);
    checkResultBlockStructure(block, output_format->getPort(IOutputFormat::PortKind::Main).getHeader(), "extremes");
    if (block.rows() != 2)
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
            "Received extremes with {} rows instead of 2 from the server", block.rows());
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


std::unique_ptr<Exception> ClientBase::getCurrentExceptionForClient() const
{
    try
    {
        throw;
    }
    catch (const Exception & e)
    {
        if (e.isRemoteException())
            return std::make_unique<Exception>(Exception::createDeprecated(
                getCurrentExceptionMessage(print_stack_trace), e.code(), /*remote_=*/ true));
    }
    catch (...) // NOLINT(bugprone-empty-catch) Ok: only a DB::Exception can be remote
    {
    }
    return std::make_unique<Exception>(getCurrentExceptionMessageAndPattern(print_stack_trace), getCurrentExceptionCode());
}


void ClientBase::armResynchronizationAndSendQuery(std::function<void()> send_query, const NameSet & settings_always_sent)
{
    /// The settings the caller relies on are sent with this query whatever their values are - see
    /// `IServerConnection::setSettingsAlwaysSent`. Only for this query: the next one names its own.
    connection->setSettingsAlwaysSent(settings_always_sent);
    SCOPE_EXIT({
        if (connection)
            connection->setSettingsAlwaysSent({});
    });

#if USE_CLIENT_AI
    /// A turn of the AI agent is bound to the session it started on - see `ai_turn_session_generation`.
    /// Every query of the client is sent from here, so this is the check that nothing can get past:
    /// a query of the turn is either sent on that session or not sent at all.
    const bool bound_to_session = ai_turn_session_generation.has_value();
    if (bound_to_session)
    {
        noticeSessionReplacedByConnection();
        if (*ai_turn_session_generation != server_session_generation)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The connection to the server was re-established during this turn of the AI agent, "
                "possibly to another server, so the query was not sent to it");

        /// The one reconnect left is the one `Connection::sendQuery` makes by itself right before it
        /// writes the query - for a connection that was closed in the meantime, or to use a renewed
        /// access token. It is forbidden for this query: `sendQuery` throws instead.
        connection->setReconnectInSendQueryAllowed(false);
    }
    SCOPE_EXIT({
        if (bound_to_session && connection)
            connection->setReconnectInSendQueryAllowed(true);
    });
#endif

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

    /// Outside of a turn of the AI agent `sendQuery` may have established the connection again for
    /// this query, and then the query runs on a new session: what the client remembers about the
    /// previous one is dropped before the query completes.
    noticeSessionReplacedByConnection();
}


void ClientBase::onProfileInfo(const ProfileInfo & profile_info)
{
    if (profile_info.hasAppliedLimit() && output_format)
        output_format->setRowsBeforeLimit(profile_info.getRowsBeforeLimit());
    if (profile_info.hasAppliedAggregation() && output_format)
        output_format->setRowsBeforeAggregation(profile_info.getRowsBeforeAggregation());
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
#if !defined(OS_WINDOWS)
            /// Neither signal exists on Windows: a write to a closed pipe fails with an error
            /// rather than raising `SIGPIPE`, and there is no `SIGQUIT`. Nothing to ignore.
            if (SIG_ERR == signal(SIGPIPE, SIG_IGN))
                throw ErrnoException(ErrorCodes::CANNOT_SET_SIGNAL_HANDLER, "Cannot set signal handler for SIGPIPE");
            if (SIG_ERR == signal(SIGQUIT, SIG_IGN))
                throw ErrnoException(ErrorCodes::CANNOT_SET_SIGNAL_HANDLER, "Cannot set signal handler for SIGQUIT");
#endif

            ShellCommand::Config config(pager);
            config.pipe_stdin_only = true;
            config.terminate_in_destructor_strategy.terminate_in_destructor = true;
            config.terminate_in_destructor_strategy.termination_signal = SIGTERM;
            pager_cmd = ShellCommand::execute(config);
            underlying_buf = &pager_cmd->in;
        }
        else
        {
            underlying_buf = std_out.get();
        }

        /// The data written to stdout can mix with the progress if it is displayed on the terminal,
        /// either directly or through a pager, or if the progress is written to the same file or pipe
        /// (e.g. `--progress=err 2>&1`). Otherwise (e.g., stdout is redirected to a different pipe or file),
        /// clearing the progress on every flush only makes it flicker.
        const bool output_goes_to_terminal = stdout_is_a_tty || !pager.empty()
            || (tty_buf && fileDescriptorsReferToSameFile(stdout_fd, tty_buf->getFD()));

        auto clear_progress_before_output = [this, output_goes_to_terminal]()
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
        };

        /// Use the flush callback wrapper to prevent progress flickering
        std_out_wrapper = std::make_unique<CancellationReportingWriteBuffer<FlushCallbackWriteBuffer>>(
            output_buffer_canceled,
            underlying_buf,
            clear_progress_before_output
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

                auto file_exists = fs::exists(pathFromString(out_file));
                if (file_exists && query_with_output->isOutfileAppend())
                    flags |= O_APPEND;
                else if (file_exists && query_with_output->isOutfileTruncate())
                    flags |= O_TRUNC;
                else
                    flags |= O_CREAT;

                chassert(out_file_buf.get() == nullptr);

                /// A canceled compression buffer or ForkWriteBuffer above cancels the file too.
                auto file_buf = std::make_unique<CancellationReportingWriteBuffer<WriteBufferFromFile>>(
                    output_buffer_canceled, out_file, DBMS_DEFAULT_BUFFER_SIZE, flags);
                if ((flags & O_APPEND) && file_buf->size() > 0)
                    non_empty_appended_file = out_file;

                out_file_buf = wrapWriteBufferWithCompressionMethod(
                    std::move(file_buf),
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
                    out_file_buf = std::make_unique<ForkWriteBuffer>(ForkWriteBuffer::WriteBufferPtrs{
                        std::move(out_file_buf),
                        std::make_shared<FlushCallbackWriteBuffer>(
                            std::make_unique<WriteBufferToStdout>(stdout_fd, stdout_is_broken),
                            clear_progress_before_output)});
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
            format_settings.pretty.max_rows = std::numeric_limits<UInt64>::max();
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


void ClientBase::initLogsOutputStream()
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
                /// Use stderr by default
                out_logs_buf = std::make_unique<AutoCanceledWriteBuffer<WriteBufferFromFileDescriptor>>(stderr_fd);
                wb = out_logs_buf.get();
                color_logs = stderr_is_a_tty;
            }
            else if (server_logs_file == "-")
            {
                /// Use stdout if --server_logs_file=- specified
                wb = std_out.get();
                color_logs = stdout_is_a_tty;
            }
            else
            {
                out_logs_buf
                    = std::make_unique<AutoCanceledWriteBuffer<WriteBufferFromFile>>(server_logs_file, DBMS_DEFAULT_BUFFER_SIZE, O_WRONLY | O_APPEND | O_CREAT);
                wb = out_logs_buf.get();
            }
        }

        logs_out_stream = std::make_unique<InternalTextLogs>(*wb, color_logs);
    }
}

void ClientBase::checkPagerIsSupported(const String & pager_command)
{
#if defined(OS_WINDOWS)
    /// The pager is started through `ShellCommand`, which is not implemented on Windows. Reject it
    /// when it is set rather than at the first query result.
    if (!pager_command.empty())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The pager is not supported on Windows");
#else
    UNUSED(pager_command);
#endif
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
    /// The client side parses only the data of its own user, e.g. of an inline `INSERT ... VALUES`.
    client_context->allowExpressionsInInputData();

    client_context->setClientName(std::string(DEFAULT_CLIENT_NAME));
    client_context->setQuotaClientKey(getClientConfiguration().getString("quota_key", ""));
    client_context->setQueryKindInitial();
    client_context->setQueryKind(query_kind);
    client_context->setQueryParameters(query_parameters);
}

void ClientBase::resetClientContextAfterQuery(const Settings & settings_before_query)
{
    client_context->setSettings(settings_before_query);
}

bool ClientBase::isFileDescriptorSuitableForInput(int fd)
{
    struct stat file_stat{};
    if (fstat(fd, &file_stat) != 0)
        return false;
    if (S_ISREG(file_stat.st_mode))
        return true;
#if defined(S_ISLNK)
    /// The Windows CRT's `_stat` has no symlink bit - it follows reparse points and reports the
    /// target - so there is nothing to test for there.
    if (S_ISLNK(file_stat.st_mode))
        return true;
#endif
    return false;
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
#if !defined(OS_WINDOWS)
    else if (stdin_is_a_tty)
    {
        /// If stdin is a tty, it's writable, tty can't be readonly.
        tty_fd = stdin_fd;
    }
#endif

    if (tty_fd != -1)
    {
        tty_buf = std::make_unique<AutoCanceledWriteBuffer<WriteBufferFromFileDescriptor>>(tty_fd, buf_size);
        return;
    }

#if defined(OS_WINDOWS)
    /// A console `stdin` is the console input buffer `CONIN$`, which is not writable, and there is no `/dev/tty`.
    /// Open the active console screen buffer `CONOUT$`: it is there even when `stdout` and `stderr` are redirected.
    try
    {
        tty_buf = std::make_unique<AutoCanceledWriteBuffer<WriteBufferFromFile>>("CONOUT$", buf_size, O_RDWR);
        return;
    }
    catch (const Exception & e)
    {
        tty_buf.reset();

        if (e.code() != ErrorCodes::CANNOT_OPEN_FILE && e.code() != ErrorCodes::FILE_DOESNT_EXIST)
            throw;

        /// The process has no console.
    }
#else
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

#endif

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
    {
#if USE_CLIENT_AI
        recordErrorForAIContext(full_query, parsed_query);
        sanitizeErrorOfUnconfirmedAIQuery();
#endif
        processError(queryTextForErrorMessage(full_query, parsed_query));
    }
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
        /// The `SETTINGS` clause of the query has already been applied to the client context, but the
        /// text was parsed with the `dialect` of the session as it was before that. The settings are
        /// sent along with the query and the receiving side parses that very same text with them, so a
        /// `SETTINGS dialect = 'kusto'` on a ClickHouse SQL `INSERT` would have it parsed as KQL. Keep
        /// the transport dialect on the one the text was accepted with; a `SET dialect = ...` is a
        /// statement of its own and still reaches the session.
        ///
        /// Only that change is undone, which is why it is tracked rather than found by comparing the
        /// value: the settings of the session also reach the client context between the two points
        /// (`apply_settings_from_server`, applied after `connect`), and the `dialect` among them is
        /// the one the server is going to parse with - a settings profile selecting a foreign dialect
        /// must keep working, not be overridden by the client for every query.
        ///
        /// The same holds for the settings gating a dialect: a `SETTINGS enable_trino_dialect = 0`
        /// of a query the client accepted with the gate on must not make the receiving side reject
        /// that very text. The query still runs with its own `SETTINGS`, which are applied from the
        /// parsed query after parsing.
        for (const auto & change : current_query_parse_settings_changed_by_query)
            client_context->setSetting(change.name, change.value);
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

            if (query_with_output->isOutfileTruncate() && fs::is_regular_file(pathFromString(out_file)))
            {
                out_file_if_truncated = out_file;
                fs::path out_file_path = pathFromString(out_file);
                out_file = pathToString(out_file_path.parent_path() / fmt::format("tmp_{}.{}", UUIDHelpers::generateV4(), pathToString(out_file_path.filename())));

                /// Update the AST literal so that initOutputFormat writes to the temp file
                /// and performAtomicRename reads the temp path from the AST.
                auto & out_file_node_mutable = query_with_output->out_file->as<ASTLiteral &>();
                out_file_node_mutable.value = out_file;
            }

            if (client_context->getSettingsRef()[Setting::into_outfile_create_parent_directories])
            {
                fs::path file_path = pathFromString(out_file);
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
                            pathToString(parent_dir),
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

            if (fs::exists(pathFromString(out_file)))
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
            SCOPE_EXIT({ query_interrupt_handler.stop(); });

            /// Allow cancellation during query analysis (e.g. scalar subqueries).
            /// For TCP connections this is handled by receivePacketsExpectCancel;
            /// for local connections this callback checks the signal handler flag.
            connection->setCancelCallback([this]() { return query_interrupt_handler.cancelled(); });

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
                }, settings_pinned_for_running_query);

                if (send_external_tables)
                    sendExternalTables(parsed_query);
            }
            catch (const NetException &)
            {
                if (!out_file_if_truncated.empty())
                    cleanupTempFile(parsed_query, out_file);

                // We still want to attempt to process whatever we already received or can receive (socket receive buffer can be not empty)
                receiveResult(parsed_query, signals_before_stop, settings[Setting::partial_result_on_first_cancel]);
                throw;
            }

            receiveResult(parsed_query, signals_before_stop, settings[Setting::partial_result_on_first_cancel]);

            if (!out_file_if_truncated.empty())
            {
                /// The first Ctrl+C with `partial_result_on_first_cancel` does not set `cancelled`: that partial result is wanted.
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
            if (processed_rows_from_blocks == 0 && e.code() == ErrorCodes::DEADLOCK_AVOIDED)
            {
                --retries_left;
                if (!retries_left)
                    throw;

                error_stream << "Got a transient error from the server, will"
                        << " retry (" << retries_left << " retries left)" << flush;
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
    /// A zero `receive_timeout` disables the receive deadline, as it does for the socket.
    const bool has_receive_deadline = receive_timeout.totalMicroseconds() > 0;
    constexpr size_t default_poll_interval = 1000000; /// in microseconds
    constexpr size_t min_poll_interval = 5000; /// in microseconds
    const size_t poll_interval = has_receive_deadline
        ? std::max(min_poll_interval, std::min<size_t>(receive_timeout.totalMicroseconds(), default_poll_interval))
        : default_poll_interval;
    /// Keep the fractional part of the timeout in the error message, e.g. `receive_timeout = 1.5`.
    const double receive_timeout_seconds = static_cast<double>(receive_timeout.totalMicroseconds()) / 1e6;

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
                    if (break_on_timeout && has_receive_deadline
                        && receive_watch.elapsedMicroseconds() > static_cast<UInt64>(receive_timeout.totalMicroseconds()))
                    {
                        PreformattedMessage error_message = PreformattedMessage::create
                        (
                            "Timeout exceeded while receiving data from server. Waited for {} seconds, timeout is {} seconds.",
                            static_cast<size_t>(elapsed),
                            receive_timeout_seconds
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

            /// Do not sleep past the receive deadline, otherwise the timeout is noticed only after the next poll,
            /// up to `poll_interval` later, and a query finishing within that time is not reported as timed out.
            size_t current_poll_interval = poll_interval;
            if (!cancelled && break_on_timeout && has_receive_deadline)
            {
                const UInt64 elapsed_microseconds = receive_watch.elapsedMicroseconds();
                const UInt64 timeout_microseconds = receive_timeout.totalMicroseconds();
                const UInt64 remaining_microseconds = timeout_microseconds > elapsed_microseconds ? timeout_microseconds - elapsed_microseconds : 0;
                current_poll_interval = std::max(min_poll_interval, std::min<size_t>(poll_interval, remaining_microseconds));
            }

            if (connection->poll(current_poll_interval))
                break;
        }

        try
        {
            if (!receiveAndProcessPacket(parsed_query, cancelled))
                break;
        }
        catch (const LocalFormatError &)
        {
            /// Remember the first exception.
            if (!local_format_error)
                local_format_error = std::current_exception();
            sendCancel(std::current_exception());
        }
    }

    if (local_format_error)
        std::rethrow_exception(local_format_error);

    if (cancelled && is_interactive && !cancelled_printed.exchange(true))
        output_stream << "Query was cancelled.\n" << flush;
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

    if (need_render_progress && tty_buf)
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

    resetOutput();

    if (is_interactive)
    {
        if (cancelled && !cancelled_printed.exchange(true))
            output_stream << "Query was cancelled.\n" << flush;
        else if (!written_first_block)
            output_stream << "Ok.\n" << flush;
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
            /// Of the device memory of a query on the GPU, see `dumpDeviceMemory` of the server. The literals are kept in sync
            /// with it, as a client is built without the GPU too.
            else if (event_name == "GPUMemoryUsage")
                thread_times[host_name].gpu_memory_usage = std::max(thread_times[host_name].gpu_memory_usage, static_cast<UInt64>(value));
            else if (event_name == "GPUMemoryPeakUsage")
                thread_times[host_name].gpu_peak_memory_usage = std::max(thread_times[host_name].gpu_peak_memory_usage, static_cast<UInt64>(value));
        }
        progress_indication.updateThreadEventData(thread_times);
        progress_table.updateTable(block);

        if (need_render_progress && tty_buf)
        {
            std::unique_lock lock(tty_mutex);
            progress_indication.writeProgress(*tty_buf, lock);
        }
        if (need_render_progress_table && tty_buf && !cancelled)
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
            if (profile_events.watch.elapsedMilliseconds() >= profile_events.delay_ms)
            {
                /// We need to restart the watch each time we flushed these events
                profile_events.watch.restart();
                initLogsOutputStream();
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
                logs_out_stream->writeProfileEvents(block);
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
void ClientBase::resetOutput()
{
    auto handle_exception = [this]
    {
        if (!have_error)
        {
            client_exception = getCurrentExceptionForClient();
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

    out_logs_buf.reset();

    if (pager_cmd)
    {
        pager_cmd->in.close();
        try
        {
            /// The process will terminated in destructor anyway (due to terminate_in_destructor_strategy.terminate_in_destructor=true)
            if (!cancelled)
                pager_cmd->wait();
        }
        catch (...)
        {
            /// The process of a failed pager is already reaped and cannot be waited for again, so finish the cleanup.
            handle_exception();
        }

#if !defined(OS_WINDOWS)
        /// Neither signal exists on Windows, so neither was ignored on the way in.
        if (SIG_ERR == signal(SIGPIPE, SIG_DFL))
            throw ErrnoException(ErrorCodes::CANNOT_SET_SIGNAL_HANDLER, "Cannot set signal handler for SIGPIPE");
        if (SIG_ERR == signal(SIGQUIT, SIG_DFL))
            throw ErrnoException(ErrorCodes::CANNOT_SET_SIGNAL_HANDLER, "Cannot set signal handler for SIGQUIT");
#endif

        setupSignalHandler();
    }
    pager_cmd = nullptr;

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
    /// A failed read cancels `std_in`, and nothing can be read from it after that.
    if (std_in.isCanceled())
        return false;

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

#if defined(OS_WINDOWS)
    /// There is no `poll` for a descriptor that is not a socket, so ask by the kind of the handle.
    auto * handle = reinterpret_cast<HANDLE>(_get_osfhandle(fd));
    if (handle == INVALID_HANDLE_VALUE)
        return StdinState::EndOfFile;

    switch (GetFileType(handle))
    {
        case FILE_TYPE_DISK:
            /// `poll` reports a regular file as readable, and the caller finds out whether it is at its end.
            return StdinState::Data;
        case FILE_TYPE_PIPE:
        {
            /// Fails with `ERROR_BROKEN_PIPE` when the pipe is empty and its write end is closed, which is
            /// `POLLHUP` without `POLLIN`. Data that was written before the write end was closed is still reported.
            DWORD bytes_available = 0;
            if (!PeekNamedPipe(handle, nullptr, 0, nullptr, &bytes_available, nullptr))
                return StdinState::EndOfFile;
            return bytes_available ? StdinState::Data : StdinState::Ambiguous;
        }
        default:
            /// A console or another character device: nothing tells whether a read would block.
            return StdinState::Ambiguous;
    }
#else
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
#endif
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
    SCOPE_EXIT({ query_interrupt_handler.stop(); });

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
    }, settings_pinned_for_running_query);

    bool receive_returning_result = false;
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
            if (parsed_insert_query.returning)
                receive_returning_result = true;
            else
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
        throw;
    }

    /// `receiveResult` rethrows a local error after it has received all packets, so the `catch` above must not handle it.
    if (receive_returning_result)
    {
        receiveResult(parsed_query, /*signals_before_stop=*/ 1, /*partial_result_on_first_cancel=*/ false);
        /// The server may have failed before it received all the data, see `receiveEndOfQueryForInsert`.
        if (server_exception)
            connection->disconnect();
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
        /// Check if server send Log packet
        receiveLogsAndProfileEvents(parsed_query);

        if (query_interrupt_handler.cancelled())
        {
            if (!cancelled)
                cancelQuery();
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
    if (std_in->isCanceled())
        throw Exception(ErrorCodes::NO_DATA_TO_INSERT, "No data to insert");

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

    while (!query_interrupt_handler.cancelled() && packet_type && (*packet_type == Protocol::Server::Log
            || *packet_type == Protocol::Server::ProfileEvents
            || *packet_type == Protocol::Server::TimezoneUpdate
            || *packet_type == Protocol::Server::Data
            || *packet_type == Protocol::Server::Totals
            || *packet_type == Protocol::Server::Extremes
            || *packet_type == Protocol::Server::ProfileInfo
            || *packet_type == Protocol::Server::Progress))
    {
        receiveAndProcessPacket(parsed_query, false);
        packet_type = connection->checkPacket(0);
    }
}


/// Process Log packets and the result of INSERT ... RETURNING, exit when receive Exception or EndOfStream
bool ClientBase::receiveEndOfQueryForInsert(ASTPtr parsed_query)
{
    while (true)
    {
        Packet packet = connection->receivePacket();

        switch (packet.type)
        {
            case Protocol::Server::Data:
                onData(packet.block, parsed_query);
                break;

            case Protocol::Server::Totals:
                onTotals(packet.block, parsed_query);
                break;

            case Protocol::Server::Extremes:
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

bool ClientBase::sendCancel(const std::exception_ptr & exception_ptr)
{
    if (!connection->isConnected())
    {
        error_stream << "Cannot send Cancel due to connection is lost";
        if (exception_ptr)
        {
            error_stream << ": ";
            error_stream << getExceptionMessage(exception_ptr, /*with_stacktrace=*/ true);
        }
        error_stream << '\n' << flush;
        return false;
    }
    else
    {
        connection->sendCancel();
        return true;
    }
}

void ClientBase::cancelQuery()
{
    sendCancel();

    stopKeystrokeInterceptorIfExists();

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

    if (is_interactive)
        output_stream << "Cancelling query.\n" << flush;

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
    local_format_error_happened = false;
    client_exception.reset();
    server_exception.reset();
    client_context->setInsertionTable(StorageID::createEmpty());

#if USE_CLIENT_AI
    /// Record the query into the context buffer of the AI agent.
    if (is_interactive && ai_query_context)
        ai_query_context->startQuery(queryTextForAIContext(query_, parsed_query), ai_running_query);
    /// For the time of this query its entry is the one a re-established connection runs - see
    /// `resetServerSessionCaches`. An exception leaves the entry open (the error is attached to it
    /// later), but it is not a running query anymore.
    const bool ai_query_context_entry_was_running = ai_query_context_entry_is_running;
    ai_query_context_entry_is_running = is_interactive && ai_query_context;
    SCOPE_EXIT({ ai_query_context_entry_is_running = ai_query_context_entry_was_running; });
#endif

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

    {
        /// Temporarily apply query settings to context.
        Settings old_settings = client_context->getSettingsRef();
        /// The timeouts are overridden by the query settings below, restore them together with the settings.
        const ConnectionTimeouts old_timeouts = connection_parameters.timeouts;
        /// `applySettingsFromQuery` adds the `param_x` of `INSERT ... SETTINGS` for this query only.
        std::optional<NameToNameMap> old_query_parameters;
        if (InterpreterSetQuery::queryAddsQueryParameters(parsed_query))
            old_query_parameters = client_context->getQueryParameters();
        SCOPE_EXIT_SAFE({
            connection_parameters.timeouts = old_timeouts;
            try
            {
                /// We need to park ParallelFormating threads,
                /// because they can use settings from global context
                /// and it can lead to data race with `setSettings`
                resetOutput();
            }
            catch (...) // Ok: saved as `client_exception`
            {
                if (!have_error)
                {
                    client_exception = getCurrentExceptionForClient();
                    have_error = true;
                }
            }
            resetClientContextAfterQuery(old_settings);
            if (old_query_parameters)
                client_context->setQueryParameters(*old_query_parameters);
            connection->setFormatSettings(getNativeWireFormatSettings(client_context));
        });
        /// Capture the dialect this query was parsed with, and whether it is a SQL `SET` escape, *before*
        /// applying any in-query `SET` (which may change `dialect`/`enable_json_ast_dialect`). The outbound
        /// transport dialect is pinned to match the outbound text in `pinOutboundDialect`.
        static constexpr std::string_view parse_dialect_setting_names[] = {
            "dialect",
            "enable_json_ast_dialect",
            "enable_trino_dialect",
            "enable_logsql_dialect",
            "allow_experimental_polyglot_dialect",
            "polyglot_dialect"};
        SettingsChanges parse_dialect_settings;
        for (const auto name : parse_dialect_setting_names)
            parse_dialect_settings.emplace_back(name, client_context->getSettingsRef().get(name));
        current_query_parsed_as_json_dialect = client_context->getSettingsRef()[Setting::dialect] == Dialect::clickhouse_json;
        const bool query_parsed_as_trino = client_context->getSettingsRef()[Setting::dialect] == Dialect::trino;
        current_query_is_set_escape = !current_query_parsed_as_json_dialect
            && client_context->getSettingsRef()[Setting::dialect] != Dialect::clickhouse
            && client_context->getSettingsRef()[Setting::dialect] != Dialect::trino
            && client_context->getSettingsRef()[Setting::dialect] != Dialect::logsql
            && parsed_query->as<ASTSetQuery>();
        InterpreterSetQuery::applySettingsFromQuery(parsed_query, client_context);
        /// Remember only the values this query's own `SETTINGS` clause changed: those are pinned back for
        /// the outbound query. A setting the query left alone is not pinned, so what
        /// `applySettingsFromServerIfNeeded` applies below (e.g. the user's profile `dialect`) is sent as is.
        current_query_parse_settings_changed_by_query.clear();
        for (auto & change : parse_dialect_settings)
            if (client_context->getSettingsRef().get(change.name) != change.value)
                current_query_parse_settings_changed_by_query.push_back(std::move(change));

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

        /// The client's own timeouts for this connection come from the configuration and the command line.
        /// Let `SET` and the query `SETTINGS` clause extend them as well, otherwise e.g. after
        /// `SET receive_timeout = 3600` the client still gives up on a long query after the default timeout,
        /// while the setting shows up as changed. `Connection::sendQuery` applies them to the socket.
        /// A smaller value is not applied to the client: it is often set to limit the connections
        /// the server opens for the query (e.g. in `remote`), and the query itself may take longer.
        /// Zero means no limit.
        const auto & query_settings = client_context->getSettingsRef();
        auto extend_timeout = [](Poco::Timespan & current, Poco::Timespan requested)
        {
            if (current.totalMicroseconds() == 0)
                return;
            if (requested.totalMicroseconds() == 0 || requested > current)
                current = requested;
        };
        if (query_settings.isChanged("receive_timeout"))
            extend_timeout(connection_parameters.timeouts.receive_timeout, query_settings[Setting::receive_timeout]);
        if (query_settings.isChanged("send_timeout"))
            extend_timeout(connection_parameters.timeouts.send_timeout, query_settings[Setting::send_timeout]);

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
        /// The server applies the `trino` dialect semantics, so it must parse the inline data of such a query itself.
        bool is_inline_insert_data = (inline_insert_data || !client_context->getSettingsRef()[Setting::send_table_structure_on_insert_with_inline_data]
                || query_parsed_as_trino)
            && insert && insert->hasInlinedData() && !insert->select;

        /// Update async_insert after applying settings from server
        is_async_insert_with_inlined_data = client_context->getSettingsRef()[Setting::async_insert]
            && insert && insert->hasInlinedData() && !is_inline_insert_data;

        if (is_async_insert_with_inlined_data || is_inline_insert_data)
        {
            auto stdin_state = StdinState::EndOfFile;
            if (!is_interactive && !stdin_is_a_tty)
                stdin_state = getStdinStateNonBlocking(*std_in, stdin_fd);

            const bool have_data_in_stdin = stdin_state == StdinState::Data && isStdinNotEmptyAndValid(*std_in);
            if (have_data_in_stdin || insert->infile)
            {
                if (is_async_insert_with_inlined_data)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Processing async inserts with both inlined and external data (from stdin or infile) is not supported");
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Processing inline insert data with both inlined and external data (from stdin or infile) is not supported");
            }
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

#if USE_CLIENT_AI
                if (ai_running_query && change.name == "dialect")
                    ai_running_query_changed_dialect = true;
#endif
            }

#if USE_CLIENT_AI
            if (ai_running_query && std::find(set_query->default_settings.begin(), set_query->default_settings.end(), "dialect") != set_query->default_settings.end())
                ai_running_query_changed_dialect = true;
#endif
            client_context->resetSettingsToDefaultValue(set_query->default_settings);

            const auto changes_setting = [&](std::string_view name)
            {
                return std::any_of(changes.begin(), changes.end(), [&](const auto & change) { return change.name == name; })
                    || std::find(set_query->default_settings.begin(), set_query->default_settings.end(), name) != set_query->default_settings.end();
            };

            /// A profile is applied by the server and deliberately not reproduced in the client
            /// context, so after it the client can no longer tell which settings it changed: neither
            /// the dialect the internal queries have to work around, nor `readonly`, which is asked
            /// of the server from now on - and it must not promise that the marker of the queries of
            /// the agent was accepted, either.
            if (changes_setting("profile"))
            {
                settings_may_be_changed_by_profile = true;
                /// Even when the same statement sets `readonly` too: which of them wins is up to the
                /// server, so the server is asked.
                readonly_changed_after_profile = false;
                /// A profile changes an unknown set of settings and the client is not told which,
                /// so no cached answer about the effective value of a setting survives it - see
                /// `serverEffectiveSettingValue`. Without this, a value asked about before the
                /// profile was applied would still be used after it.
                server_effective_setting_values.clear();
#if USE_CLIENT_AI
                ai_query_log_access_permanently_disabled = true;
#endif
            }
            else
            {
                /// The cached answers are the effective values as of the moment the server was
                /// asked, so the settings this statement changes have to be asked again.
                for (const auto & change : changes)
                    server_effective_setting_values.erase(change.name);
                for (const auto & name : set_query->default_settings)
                    server_effective_setting_values.erase(name);
                if (changes_setting("readonly"))
                    readonly_changed_after_profile = true;
            }

            /// Query parameters inside SET queries should be also saved on the client side
            ///  to override their previous definitions set with --param_* arguments
            ///  and for substitutions to work inside INSERT ... VALUES queries
            for (const auto & [name, value] : set_query->query_parameters)
                query_parameters.insert_or_assign(name, value);

            client_context->addQueryParameters(set_query->getQueryParametersMap());

            if (changes_setting("database"))
                has_database_override = !client_context->getSettingsRef()[Setting::database].value.empty();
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
            has_database_override = false;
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

    /// Always print last block (if it was not printed already)
    if (!profile_events.last_block.empty())
    {
        initLogsOutputStream();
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
        logs_out_stream->writeProfileEvents(profile_events.last_block);
        logs_out_stream->flush();

        profile_events.last_block = {};
    }

    auto processed_rows = std::max(processed_rows_from_blocks, processed_rows_from_progress);

    if (is_interactive)
    {
        output_stream << "\n" << flush;
        /// The line of the summary is finished, and so flushed, after the final progress table is drawn:
        /// on a terminal the table is above the last line of the summary, as it was with the line-buffered `std::cout`.
        if (!server_exception || processed_rows != 0)
            output_stream << processed_rows << " row" << (processed_rows == 1 ? "" : "s") << " in set. ";
        output_stream << "Elapsed: " << fmt::format("{:.3f}", progress_indication.elapsedSeconds()) << " sec. ";
        progress_indication.writeFinalProgress(output_stream);
        bool toggle_enabled = getClientConfiguration().getBool("enable-progress-table-toggle", true);
        bool show_progress_table = !toggle_enabled || progress_table_toggle_on;
        if (need_render_progress_table && show_progress_table)
        {
            std::unique_lock lock(tty_mutex);
            progress_table.writeFinalTable(*tty_buf, lock);
        }
        output_stream << "\n\n" << flush;
    }
    else
    {
        const auto & config = getClientConfiguration();
        if (config.getBool("print-time-to-stderr", false))
            error_stream << fmt::format("{:.3f}\n", progress_indication.elapsedSeconds()) << flush;

        const auto & print_memory_mode = config.getString("print-memory-to-stderr", "");
        /// The value may come from the client config file (e.g. `<print-memory-to-stderr>`), which is
        /// not routed through the `--memory-usage` option parser, so validate it here as well.
        assertMemoryUsageMode(print_memory_mode);
        auto peak_memory_usage = std::max<Int64>(progress_indication.getMemoryUsage().peak, 0);
        if (print_memory_mode == "default")
            error_stream << peak_memory_usage << "\n" << flush;
        else if (print_memory_mode == "readable")
            error_stream << formatReadableSizeWithBinarySuffix(peak_memory_usage) << "\n" << flush;
    }

    if (!is_interactive && getClientConfiguration().getBool("print-num-processed-rows", false))
    {
        output_stream << "Processed rows: " << processed_rows << "\n" << flush;
    }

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
        error_stream << '\x07' << flush;
    }

#if USE_CLIENT_AI
    /// A query that has failed without an exception of the client - with an exception of the
    /// server - keeps its entry open for its error, which the caller records right after this
    /// (see `recordErrorForAIContext`). Closed here, the entry would say that the query returned
    /// no rows, and the error would make another entry of the same query after it.
    if (is_interactive && ai_query_context && !have_error)
        ai_query_context->finishQuery(progress_indication.elapsedSeconds(), cancelled);
#endif

    /// The predictive autocomplete model learns the queries of the session one by one as they
    /// finish, the way the next session will find them in `system.user_query_log`: only what ran
    /// as a query (not the commands of the client), every query of a multi-statement input
    /// separately, and not the queries that the AI agent ran. Only ClickHouse SQL is learned: the
    /// model tokenizes the queries with the ClickHouse SQL `Lexer`, which does not recognize the
    /// tokens of other dialects (e.g. it takes a double-quoted string of `kusto` for a quoted
    /// identifier), so the model would predict what is not ClickHouse SQL. A query with a secret
    /// (a password, a key of a storage) is not learned: the model predicts the literals with their
    /// values, and a secret must not be drawn on the screen as a hint.
    bool learn_query = autocomplete && !have_error && !cancelled
        && client_context->getSettingsRef()[Setting::dialect] == Dialect::clickhouse
        && !parsed_query->hasSecretParts();
#if USE_CLIENT_AI
    learn_query = learn_query && !ai_running_query;
#endif
    if (learn_query)
    {
        /// Without the data of an `INSERT` that follows the query text: it is not SQL.
        autocomplete->addQuery(String(Autocomplete::withoutInsertData(query_, *parsed_query)));
    }
}

/// Returns the `INSERT` (possibly under `EXPLAIN`) whose data follows the query in its text,
/// e.g. `INSERT INTO t FORMAT CSV 1,2`, or nullptr.
static ASTInsertQuery * getInsertWithInlineData(const ASTPtr & parsed_query)
{
    auto * insert_ast = parsed_query->as<ASTInsertQuery>();
    // We also consider the INSERT query in EXPLAIN queries (same as normal INSERT queries)
    if (!insert_ast)
    {
        auto * explain_ast = parsed_query->as<ASTExplainQuery>();
        if (explain_ast && explain_ast->getExplainedQuery())
            insert_ast = explain_ast->getExplainedQuery()->as<ASTInsertQuery>();
    }
    if (insert_ast && insert_ast->data)
        return insert_ast;
    return nullptr;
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
        else if (client_context->getSettingsRef()[Setting::dialect] == Dialect::promql)
        {
            /// The SQL lexer rejects PromQL comments without a space after '#'.
            /// Check for comment-only input using PromQL's line comment rules,
            /// but let the PromQL parser handle any other SQL lexer errors.
            const char * pos = this_query_begin;
            while (pos < all_queries_end)
            {
                while (pos < all_queries_end && isWhitespaceASCII(*pos))
                    ++pos;
                if (pos == all_queries_end || *pos != '#')
                    break;
                pos = find_first_symbols<'\r', '\n'>(pos, all_queries_end);
            }
            /// The SQL lexer can consume the query after a CR-terminated '#!' or '# ' comment.
            /// Rely on the PromQL scan, which recognizes both CR and LF as comment terminators.
            only_comments_left = pos == all_queries_end;
            /// Start parsing after leading PromQL comments. Otherwise tryParseQuery still sees the
            /// SQL lexer's EndOfStream token when a comment ends at CR instead of LF.
            if (!only_comments_left)
                this_query_begin = pos;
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

    if (auto * insert_ast = getInsertWithInlineData(parsed_query))
    {
        this_query_end = findEndOfInlineInsertData(*insert_ast, all_queries_end);
        if (insert_ast->format == "Values")
        {
            // Handle the case of a comment followed by a semicolon
            //   Example: INSERT INTO tab VALUES xx; -- {serverError xx}
            // If we use this error hint, the next query should not be placed on the same line
            const auto * pos_newline = find_first_symbols<'\n'>(this_query_end, all_queries_end);
            if (pos_newline != this_query_end)
            {
                TestHint hint = parseTestHint(std::string_view(this_query_end, pos_newline - this_query_end));
                if (hint.hasClientErrors() || hint.hasServerErrors())
                    this_query_end = pos_newline;
            }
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

    /// Highlighting produces ANSI escape sequences, so it only makes sense when writing to a terminal.
    if (highlight_queries && stdout_is_a_tty)
        text = highlighted(text, *client_context, rainbow_parentheses);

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


TestHint ClientBase::parseTestHint(std::string_view text) const
{
#if USE_CLIENT_AI
    if (ai_running_query)
        return TestHint(std::string_view{});
#endif
    return TestHint(text);
}


bool ClientBase::executeMultiQuery(const String & all_queries_text)
{
    bool echo_query = echo_queries;

    {
        /// disable logs if expects errors
        TestHint test_hint = parseTestHint(all_queries_text);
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
                TestHint hint = parseTestHint(std::string_view(this_query_begin, this_query_end - this_query_begin));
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

                const char * parsed_query_end = this_query_end;
                const Dialect query_dialect = client_context->getSettingsRef()[Setting::dialect];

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
                TestHint test_hint = parseTestHint(full_query);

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
                catch (...) // Ok: saved as `client_exception`
                {
                    // Surprisingly, this is a client error. A server error would
                    // have been reported without throwing (see onReceiveExceptionFromServer()).
                    // `connection_needs_resynchronization` is not set here: it is armed when the
                    // query exchange starts (see `processOrdinaryQuery`, `processInsertQuery`),
                    // so a purely local failure before anything has been sent to the server does
                    // not force a round trip - and a possible reconnection that would lose the
                    // session state - before the next query.
                    client_exception = getCurrentExceptionForClient();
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
                                    test_hint.serverErrors(), server_exception->code(), full_query) << flush;
                            }
                        }
                        else if (client_exception)
                        {
                            if (!test_hint.hasExpectedClientError(client_exception->code()))
                            {
                                error_matches_hint = false;
                                error_stream << fmt::format(
                                    "Expected one of the client error codes '{}' but got '{}' (query: {}).\n",
                                    test_hint.clientErrors(), client_exception->code(), full_query) << flush;
                            }
                        }
                        else
                        {
                            error_matches_hint = false;
                            error_stream << fmt::format(
                                "Expected either a server or client error, but got none (query: {}).\n",
                                full_query) << flush;
                        }
                    }
                    else if (test_hint.hasServerErrors())
                    {
                        if (!server_exception)
                        {
                            error_matches_hint = false;
                            error_stream << fmt::format("Expected server error code '{}' but got no server error (query: {}).\n",
                                       test_hint.serverErrors(), full_query) << flush;
                        }
                        else if (!test_hint.hasExpectedServerError(server_exception->code()))
                        {
                            error_matches_hint = false;
                            error_stream << fmt::format("Expected server error code: {} but got: {} (query: {}).\n",
                                              test_hint.serverErrors(), server_exception->code(), full_query) << flush;
                        }
                    }
                    else if (test_hint.hasClientErrors())
                    {
                        if (!client_exception)
                        {
                            error_matches_hint = false;
                            error_stream << fmt::format("Expected client error code '{}' but got no client error (query: {}).\n",
                                       test_hint.clientErrors(), full_query) << flush;
                        }
                        else if (!test_hint.hasExpectedClientError(client_exception->code()))
                        {
                            error_matches_hint = false;
                            error_stream << fmt::format("Expected client error code '{}' but got '{}' (query: {}).\n",
                                       test_hint.clientErrors(), client_exception->code(), full_query) << flush;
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
                                   test_hint.serverErrors(), full_query) << flush;
                    }
                    else if (test_hint.hasClientErrors())
                    {
                        error_matches_hint = false;
                        error_stream << fmt::format(
                                   "The query succeeded but the client error '{}' was expected (query: {}).\n",
                                   test_hint.clientErrors(), full_query) << flush;
                    }
                    else if (test_hint.hasServerErrors())
                    {
                        error_matches_hint = false;
                        error_stream << fmt::format(
                                   "The query succeeded but the server error '{}' was expected (query: {}).\n",
                                   test_hint.serverErrors(), full_query) << flush;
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
                const bool has_inline_data = insert_ast && insert_ast->data && !is_async_insert_with_inlined_data;
                /// SET takes effect after the initial scan. The SQL lexer may have skipped the first
                /// PromQL statement after a CR-terminated comment, so scan again from the parsed end.
                const bool entered_promql = query_dialect != Dialect::promql
                    && client_context->getSettingsRef()[Setting::dialect] == Dialect::promql;
                if (has_inline_data || entered_promql)
                {
                    this_query_end = has_inline_data ? insert_ast->end : parsed_query_end;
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
                {
#if USE_CLIENT_AI
                    recordErrorForAIContext(full_query, parsed_query);
                    sanitizeErrorOfUnconfirmedAIQuery();
#endif
                    processError(queryTextForErrorMessage(full_query, parsed_query));
                }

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


bool ClientBase::queryNeedsContinuation(const String & text) const
{
    /// Returns true if the buffer is an incomplete query, i.e. its last statement
    /// fails to parse specifically because the parser reached the end of input and
    /// expected more tokens. Used in single-line interactive mode to insert a
    /// newline into the same edit buffer instead of submitting the query.
    ///
    /// This runs from the <ENTER> key binding of the line editor, which is outside the
    /// `try`/`catch` around `processQueryText` in `runInteractive`. It must
    /// therefore never throw (some parsers, e.g.
    /// `ParserPrometheusQuery`, throw on invalid input) and must have no side
    /// effects -- on any error it returns false so the line is committed and the
    /// regular query-processing path reports the error and returns to the prompt.
    try
    {
        auto trimmed = trim(text, [](char c) { return isWhitespaceASCII(c); });
        if (trimmed.empty())
            return false;

        /// A trailing `\G` vertical-output delimiter means "submit now" (it is not
        /// a regular token, so it is matched on the raw text). The `;` terminator
        /// is handled below, after tokenization, so it is still recognized when
        /// followed by a comment.
        if (trimmed.ends_with("\\G"))
            return false;

        const auto & settings = client_context->getSettingsRef();

        const char * begin = text.data();
        const char * end = begin + text.size();

        /// The buffer can hold several statements, and one of them may be a `SET`
        /// that changes a parser-shaping setting (most importantly the query
        /// `dialect`) for the statements that follow it. `executeMultiQuery`
        /// reparses each statement under the settings left by the previously
        /// executed ones, so mirror that here: keep a local copy of the settings
        /// and, after each successfully parsed `SET`, apply its changes to that
        /// copy and rebuild the parser before probing the next statement. Nothing
        /// is executed -- the changes are applied only to the local copy.
        /// Only the parser is rebuilt on such a `SET`; the token iterator stays.
        /// (KQL and `clickhouse_json` are lexically their own languages: their
        /// statements are probed on the raw text below, and the shared tokens
        /// only track the position across statements.)
        Settings effective_settings = settings;

        /// A setting value can be a query parameter, e.g. `SET dialect = {d:String}`,
        /// and a `SET param_d = 'kusto'` earlier in the same buffer defines it. The
        /// executor resolves the changes against the query parameters known so far
        /// and then remembers the ones the statement declares, before parsing the
        /// next statement. Mirror that with a local copy of the parameter map, so a
        /// parameterized `SET dialect = ...` shapes the parser for the following
        /// statements here exactly as it does during execution.
        NameToNameMap effective_query_parameters = client_context->getQueryParameters();

        /// The Kusto dialect has no entry here: KQL is lexically a different language and is
        /// not parsed through an `IParser` (see `parseQuery` above) -- the probe loop below
        /// hands it to `parseKQLQuery` directly instead of using this parser.
        auto make_parser = [&]() -> std::unique_ptr<IParserBase>
        {
            const Dialect dialect = effective_settings[Setting::dialect];
            /// The PRQL dialect was removed: throw like `parseQuery` does, so the probe below
            /// commits the line and the regular query-processing path reports the error.
            if (dialect == Dialect::prql)
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "The PRQL dialect was removed");
            if (dialect == Dialect::promql)
                return std::make_unique<ParserPrometheusQuery>(effective_settings[Setting::promql_database], effective_settings[Setting::promql_table], Field{effective_settings[Setting::promql_evaluation_time]});
            if (dialect == Dialect::polyglot)
                return std::make_unique<ParserPolyglotQuery>(0, effective_settings[Setting::max_parser_depth], effective_settings[Setting::max_parser_backtracks], effective_settings[Setting::polyglot_dialect], end, effective_settings[Setting::enable_polyglot_dialect]);
            /// LogsQL is parsed from the raw text, which runs to the end of the buffer (`max_query_size`
            /// is 0 like in the rest of the probe, so the raw begin used for its budget does not matter).
            if (dialect == Dialect::logsql)
                return std::make_unique<ParserLogsQLQuery>(
                    effective_settings[Setting::logsql_database], effective_settings[Setting::logsql_table],
                    effective_settings[Setting::logsql_time_column], effective_settings[Setting::logsql_message_column],
                    begin, end, effective_settings[Setting::enable_logsql_dialect], effective_settings[Setting::max_parser_depth],
                    /*max_query_size_=*/ 0);
            /// Trino has statement shapes of its own, e.g. `SET SESSION dialect = 'kusto'`, which
            /// `ParserQuery` rejects, so the `SET` mirroring below would never see that switch.
            if (dialect == Dialect::trino)
                return std::make_unique<ParserTrinoQuery>(0, effective_settings[Setting::max_parser_depth], effective_settings[Setting::max_parser_backtracks], end, effective_settings[Setting::enable_trino_dialect], effective_settings[Setting::allow_settings_after_format_in_insert], effective_settings[Setting::implicit_select]);
            return std::make_unique<ParserQuery>(end, effective_settings[Setting::allow_settings_after_format_in_insert], effective_settings[Setting::implicit_select]);
        };

        std::unique_ptr<IParserBase> parser = make_parser();

        /// True if the statement that failed to parse at `statement_begin` is still
        /// being typed, judged by an opening bracket that is never closed. The parser
        /// may well stop before the end of input on such a statement, so the
        /// end-of-input test below cannot see it. Only opens trigger it; an excess
        /// or a mismatched closing bracket is a real syntax error.
        ///
        /// A `;` anywhere in what remains of the buffer means the user has already
        /// terminated the statement, so it is a syntax error to report, not an
        /// unfinished one -- `SELECT (; SELECT 1` must be submitted rather than kept
        /// open forever. (A `;` inside a string or a comment is not a token here, so
        /// it does not count.) The scan runs to the end of the buffer because a failed
        /// parse leaves no reliable statement end.
        ///
        /// Under the Kusto dialect the scan runs on the KQL lexer's tokens: the SQL lexer
        /// stops making sense of KQL at the first KQL-only spelling (the negative operators
        /// `!between`, `!in`, ..., or a timespan literal such as `5m`), which could hide both
        /// a `;` and the very brackets to look at.
        auto has_unclosed_opener = [&](const char * statement_begin)
        {
            if (effective_settings[Setting::dialect] == Dialect::kusto)
            {
                /// `KQLLexer` never throws; on a malformed literal it produces an `Error`
                /// token and stops. Neither scan may stop there: in `print (1x; SELECT 1`
                /// the `;` comes after the malformed `1x`, and in `print (1x)` so does the
                /// `)` closing the opener, and both are complete statements with a syntax
                /// error to submit rather than unfinished ones to keep open. Resume lexing
                /// right after each `Error` token until the end of the buffer, and match
                /// the brackets over all the tokens but the errors. A token produced by
                /// resuming in the middle of a broken literal is not trustworthy, but a
                /// misjudgement only changes whether <ENTER> submits or folds the buffer;
                /// the executor reports the real error either way.
                VectorWithMemoryTracking<KQLToken> kql_tokens;
                for (const char * resume_from = statement_begin; resume_from < end;)
                {
                    const VectorWithMemoryTracking<KQLToken> round_tokens = KQLLexer(resume_from, end).tokenize();
                    for (const auto & token : round_tokens)
                    {
                        if (token.type == KQLTokenType::Semicolon)
                            return false;
                        if (!token.isError())
                            kql_tokens.push_back(token);
                    }
                    /// (`KQLLexer::makeError` makes an `Error` token cover at least one character,
                    /// so each round strictly advances.)
                    resume_from = !round_tokens.empty() && round_tokens.back().isError() ? round_tokens.back().end : end;
                }
                std::vector<KQLTokenType> openers;
                for (const auto & token : kql_tokens)
                {
                    if (token.type == KQLTokenType::OpeningRoundBracket || token.type == KQLTokenType::OpeningSquareBracket)
                    {
                        openers.push_back(token.type);
                    }
                    else if (token.type == KQLTokenType::ClosingRoundBracket || token.type == KQLTokenType::ClosingSquareBracket)
                    {
                        /// An excess closing bracket is a real syntax error to submit, and so
                        /// is a closer that does not match the innermost opener (like in the
                        /// SQL check below): no further input can repair `print ([1)]`.
                        if (openers.empty())
                            return false;
                        const KQLTokenType expected_opener = token.type == KQLTokenType::ClosingRoundBracket
                            ? KQLTokenType::OpeningRoundBracket
                            : KQLTokenType::OpeningSquareBracket;
                        if (openers.back() != expected_opener)
                            return false;
                        openers.pop_back();
                    }
                }
                return !openers.empty();
            }

            {
                Tokens terminator_tokens(statement_begin, end, 0, true);
                for (TokenIterator it(terminator_tokens); !it->isEnd(); ++it)
                    if (it->type == TokenType::Semicolon)
                        return false;
            }

            /// Match the brackets over all the tokens up to the end of the buffer, skipping lexer
            /// errors (the lexer goes on after them) instead of stopping at the first one like
            /// `checkUnmatchedParentheses` does: in `SELECT (1!)` the `)` closing the opener comes
            /// after the invalid `!`, and the statement is complete, with a lexical error to report.
            /// An error that runs to the end of the buffer, e.g. the unterminated string in
            /// `SELECT ('abc`, leaves an opener before it unclosed, so that still folds.
            std::vector<TokenType> openers;
            Tokens statement_tokens(statement_begin, end, 0, true);
            for (TokenIterator it(statement_tokens); !it->isEnd(); ++it)
            {
                if (it->type == TokenType::OpeningRoundBracket || it->type == TokenType::OpeningSquareBracket)
                {
                    openers.push_back(it->type);
                }
                else if (it->type == TokenType::ClosingRoundBracket || it->type == TokenType::ClosingSquareBracket)
                {
                    /// An excess closing bracket is a real syntax error to submit, and so is a
                    /// closer that does not match the innermost opener: no further input can
                    /// repair the bracket sequence of `SELECT ([1)]` or `SELECT (1]`, so keeping
                    /// the buffer open would only swallow every <ENTER>.
                    if (openers.empty())
                        return false;
                    const TokenType expected_opener = it->type == TokenType::ClosingRoundBracket
                        ? TokenType::OpeningRoundBracket
                        : TokenType::OpeningSquareBracket;
                    if (openers.back() != expected_opener)
                        return false;
                    openers.pop_back();
                }
            }
            return !openers.empty();
        };

        auto has_statement_terminator = [&](const char * statement_begin)
        {
            Tokens terminator_tokens(statement_begin, end, 0, true);
            for (TokenIterator it(terminator_tokens); !it->isEnd(); ++it)
                if (it->type == TokenType::Semicolon)
                    return true;
            return false;
        };

        unsigned max_parser_depth = static_cast<unsigned>(effective_settings[Setting::max_parser_depth]);
        unsigned max_parser_backtracks = static_cast<unsigned>(effective_settings[Setting::max_parser_backtracks]);

        /// True if the ClickHouse SQL statement in `[sql_begin, sql_end)` stops parsing because the
        /// input ends, i.e. it is still being typed. Probed on its own tokens, so the shared parse
        /// position is left alone.
        ///
        /// `ParserQuery` can succeed on a prefix of the statement after an optional suffix fails:
        /// `SELECT 1 UNION ALL` parses as `SELECT 1` with `UNION ALL` left over. The executor
        /// reports such leftover tokens as a syntax error at the furthest token the parser
        /// reached, so the statement is still being typed exactly when that is the end of input,
        /// like for a failed parse.
        ///
        /// With `implicit_select`, `ParserQuery` falls back to an implicit `SELECT` when the explicit
        /// statement fails, and that `SELECT` can succeed on a prefix of it: `SET max_threads =`
        /// parses as `SELECT SET AS max_threads` with the `=` left over, which hides that the `SET`
        /// failed at the end of input. So a parse that stops short of the end is repeated without
        /// `implicit_select`, which gives the verdict of the explicit statement. (A statement parsed
        /// in full is complete either way: e.g. a lone `show` is a valid implicit `SELECT`.)
        auto sql_needs_more_input = [&](const char * sql_begin, const char * sql_end, bool allow_implicit_select)
        {
            auto probe = [&](bool implicit_select, bool & parsed_in_full)
            {
                Tokens sql_tokens(sql_begin, sql_end, 0, true);
                IParser::Pos sql_pos(sql_tokens, max_parser_depth, max_parser_backtracks);
                ParserQuery sql_parser(sql_end, effective_settings[Setting::allow_settings_after_format_in_insert], implicit_select);
                ASTPtr sql_ast;
                Expected sql_expected;
                parsed_in_full = false;
                if (!sql_parser.parse(sql_pos, sql_ast, sql_expected))
                    return sql_pos.max().type == TokenType::EndOfStream;
                parsed_in_full = sql_pos->isEnd();
                if (parsed_in_full || sql_pos->type == TokenType::Semicolon)
                    return false;
                /// A prefix parsed and tokens are left over (see above).
                return sql_pos.max().type == TokenType::EndOfStream;
            };

            bool parsed_in_full = false;
            if (probe(allow_implicit_select, parsed_in_full))
                return true;
            if (!allow_implicit_select || parsed_in_full)
                return false;
            return probe(/*implicit_select=*/ false, parsed_in_full);
        };

        Tokens tokens(begin, end, 0, true);
        /// Token streams restarted at a statement boundary by `resume_at` (see below).
        std::list<Tokens> resumed_tokens;
        IParser::Pos token_iterator(tokens, max_parser_depth, max_parser_backtracks);

        /// Restart the shared parse position at `resume_pos`, the beginning of the next statement,
        /// when it was found by other means than the SQL tokens: by the KQL parser, by the scan of
        /// a JSON object, or by skipping the inline data of an `INSERT`. Advancing the SQL tokens
        /// up to it instead is not reliable, because a SQL token can straddle the boundary: e.g.
        /// in the KQL `print @'\'; print (` the SQL lexer takes the closing quote of the verbatim
        /// string for an escaped one and swallows the rest of the buffer into one string token.
        /// The new position inherits the limits. The backtracking counter starts from zero: it
        /// is the beginning of a statement, which the executor parses with fresh counters (see
        /// the statement loop below), and moving to the new tokens must not count against it.
        auto resume_at = [&](const char * resume_pos)
        {
            token_iterator.backtracks = 0;
            resumed_tokens.emplace_back(resume_pos, end, 0, true);
            token_iterator = IParser::Pos(resumed_tokens.back(), token_iterator);
        };

        /// Mirror a `SET` that the executor would have run before parsing the next statement:
        /// apply its changes to the local settings copy and rebuild the parser (and the parse
        /// position, which carries the parser limits), so the following statements are probed
        /// exactly as `executeMultiQuery` reparses them. Nothing is executed -- only the local
        /// copies change. Used for a `SET` parsed from SQL and for one deserialized from a
        /// `clickhouse_json` statement alike.
        auto mirror_set_query = [&](const ASTSetQuery & set_query)
        {
            /// Skip `profile` exactly like the real `SET` handling does
            /// (see `processParsedSingleQuery` above): the client never
            /// applies a settings profile to `client_context`, because a
            /// profile is defined by the server's access control and its
            /// contents are unknown to the client. Consequently the
            /// executor's own reparse of the following statements is not
            /// shaped by the profile either, so honoring it here would make
            /// the probe disagree with the executor: a buffer like
            /// `SET profile = '<sets dialect to kusto>'; let x = 1; print`
            /// would be kept open forever as an unfinished Kusto statement,
            /// while submitting it reports a SQL syntax error on `let`.
            /// Mirroring the executor keeps the buffer submittable.
            SettingsChanges changes;
            for (const auto & change : set_query.changes)
                if (change.name != "profile")
                    changes.push_back(change);
            /// Resolve query parameters used as setting values against the
            /// parameters known at this point in the buffer, as the executor
            /// does. This works on the local copy of the changes, so the AST
            /// is left untouched. An unknown parameter throws, which is caught
            /// by the outer handler and commits the buffer -- the executor
            /// throws there too.
            replaceQueryParametersInSettingsChanges(changes, effective_query_parameters);
            effective_settings.applyChanges(changes);
            /// `SET name = DEFAULT` lands in `default_settings`, not `changes`;
            /// the executor resets those via `resetSettingsToDefaultValue`.
            /// Mirror it, so e.g. `SET dialect = 'kusto'; SET dialect = DEFAULT; ...`
            /// probes the trailing statements with the session's parser again.
            for (const auto & name : set_query.default_settings)
                effective_settings.setDefaultValue(name);
            /// `SET param_x = ...` declares a query parameter for the following
            /// statements; remember it for their `SET` resolution above.
            for (const auto & [name, value] : set_query.query_parameters)
                effective_query_parameters.insert_or_assign(name, value);
            parser = make_parser();

            /// The `SET` may also have changed the parser limits, and the
            /// current parse position still carries the old ones. Rebuild it
            /// at the same token with the limits from the updated settings.
            /// (The backtracking counter is reset for the next statement by
            /// the statement loop below.)
            max_parser_depth = static_cast<unsigned>(effective_settings[Setting::max_parser_depth]);
            max_parser_backtracks = static_cast<unsigned>(effective_settings[Setting::max_parser_backtracks]);
            token_iterator = IParser::Pos(token_iterator, max_parser_depth, max_parser_backtracks);
        };

        /// If there are no significant tokens, no continuation needed.
        if (token_iterator->isEnd())
            return false;

        /// An explicit `;` terminator means "submit now", even if the statement is
        /// otherwise incomplete (this is how the user forces an incomplete query to
        /// be submitted to see its syntax error). The last significant token is
        /// inspected, so the terminator is recognized even when followed by a
        /// comment, and independently of the highlighter (with `--highlight 0`
        /// `LineReader` never sets its delimiter flag). Comments and
        /// whitespace are skipped because the tokens are built with skip_insignificant.
        ///
        /// PromQL and LogsQL have comment rules of their own (a `#` comment that the SQL
        /// lexer does not recognize), so a `;` that is the last SQL token can be inside
        /// a comment there, e.g. `sum( #keep ;`. For them the statement loop below finds
        /// the terminator with the dialect's own rules instead. The dialect that matters
        /// is the one of the statement being judged, which a `SET dialect = ...` earlier
        /// in the buffer may have changed, so the terminator is applied by
        /// `unless_terminated` to the verdict of each statement rather than up front:
        /// `SET dialect = 'logsql'; error and #keep ;` typed from SQL must stay open.
        ///
        /// Use a separate `Tokens` instance for this scan. Iterating to
        /// `EndOfStream` advances `Tokens::max_pos`, and the parse loop below
        /// relies on `token_iterator.max()` (which reads the same `max_pos`)
        /// to tell whether a failed parse stopped at end of input. Scanning
        /// the shared `tokens` here would poison that cursor to `EndOfStream`
        /// and make every failed parse -- e.g. `exit` or a plain syntax error
        /// -- look like an end-of-input failure, so Enter would keep inserting
        /// newlines instead of submitting.
        bool ends_with_sql_terminator = false;
        {
            Tokens terminator_tokens(begin, end, 0, true);
            TokenIterator terminator_it(terminator_tokens);
            TokenType last_significant_type = TokenType::Whitespace;
            while (terminator_it->type != TokenType::EndOfStream)
            {
                last_significant_type = terminator_it->type;
                ++terminator_it;
            }
            ends_with_sql_terminator = last_significant_type == TokenType::Semicolon;
        }

        /// Applies the trailing `;` to the verdict of the statement being probed, unless
        /// its dialect is PromQL or LogsQL. Every verdict is given before the `SET`
        /// mirroring of the loop below, so `effective_settings` holds that dialect.
        auto unless_terminated = [&](bool needs_continuation)
        {
            const Dialect statement_dialect = effective_settings[Setting::dialect];
            if (statement_dialect == Dialect::promql || statement_dialect == Dialect::logsql)
                return needs_continuation;
            return needs_continuation && !ends_with_sql_terminator;
        };

        /// Parse statements one by one. The buffer needs continuation only if its
        /// last statement is incomplete because the parser reached the end of
        /// input. Earlier complete statements must not be committed (and executed,
        /// possibly with side effects) just because a later one is unfinished.
        while (true)
        {
            while (token_iterator->type == TokenType::Semicolon)
                ++token_iterator;
            if (token_iterator->isEnd())
                return false;

            /// `executeMultiQuery` parses every statement with a parse position of its own,
            /// so each one gets the whole `max_parser_backtracks` budget. Give each statement
            /// fresh counters here too: with one budget for the whole buffer, a long run of
            /// complete statements would exhaust it, and the resulting exception would submit
            /// the buffer without ever looking at its unfinished last statement.
            token_iterator.backtracks = 0;

            const char * statement_begin = token_iterator->begin;

            /// `clickhouse_json` statements are not parser-based: `parseQuery` above routes
            /// them through `IAST::createFromJSON` after scanning the raw text for one
            /// balanced top-level JSON object (a leading `SET` is still parsed as SQL as an
            /// escape hatch back to the other dialects -- for it, fall through to the regular
            /// parser probe below, which also keeps the `SET dialect = ...` mirroring alive).
            /// Mirror that scan here: an object whose braces (or a string literal) are still
            /// open at the end of input is being typed, so it needs continuation. Everything
            /// else is submitted -- disabled support, a statement that does not start with
            /// `{`, oversized input, malformed JSON and excessive trailing input are all
            /// errors the executor reports on its own.
            if (effective_settings[Setting::dialect] == Dialect::clickhouse_json
                && !isClickHouseJSONSetEscape(
                    statement_begin, end, effective_settings[Setting::max_query_size],
                    effective_settings[Setting::max_parser_depth], effective_settings[Setting::max_parser_backtracks]))
            {
                if (!effective_settings[Setting::enable_json_ast_dialect])
                    return false;

                /// Bound the scan by `max_query_size` like the executor does; exceeding it
                /// there is an error, so the buffer is submitted to report it.
                const size_t scan_max_query_size = effective_settings[Setting::max_query_size];

                const char * json_begin = statement_begin;
                while (json_begin < end && isWhitespaceASCII(*json_begin))
                {
                    if (scan_max_query_size != 0 && static_cast<size_t>(json_begin - statement_begin) > scan_max_query_size)
                        return false;
                    ++json_begin;
                }

                if (json_begin == end || *json_begin != '{')
                    return false;

                size_t depth = 0;
                bool in_string = false;
                bool escaped = false;
                const char * json_end = json_begin;
                for (; json_end < end; ++json_end)
                {
                    if (scan_max_query_size != 0 && static_cast<size_t>(json_end - json_begin) > scan_max_query_size)
                        return false;
                    const char c = *json_end;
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
                            ++json_end;
                            break;
                        }
                    }
                }

                /// The object is still open at the end of input: the user is typing it.
                if (depth != 0)
                    return unless_terminated(true);

                /// A complete JSON object. The executor accepts only `;` or the end of input
                /// after it (anything else is "excessive input" to report), so submit unless
                /// a `;` introduces another statement to probe.
                Tokens after_json_tokens(json_end, end, 0, true);
                TokenIterator after_json_iterator(after_json_tokens);
                if (after_json_iterator->isEnd() || after_json_iterator->type != TokenType::Semicolon)
                    return false;

                /// More statements follow, so this object has to be interpreted before them:
                /// a JSON AST can be an `ASTSetQuery` just like SQL text can (it is what
                /// `parseQueryToJSON('SET dialect = ...')` produces), and the executor applies
                /// its changes before parsing the next statement. Deserialize it and mirror a
                /// `SET`, so e.g. a JSON `SET dialect = 'clickhouse'` followed by an
                /// incomplete `SELECT` keeps probing that `SELECT` as SQL -- otherwise it
                /// would still be probed as JSON, judged complete, and the buffer committed
                /// with the `SET` executed while its last statement is still being typed.
                /// A malformed object throws and the outer handler commits the buffer, which
                /// is what the executor reports on its own anyway.
                ASTPtr json_ast = IAST::createFromJSON(
                    String(json_begin, json_end),
                    effective_settings[Setting::max_ast_depth],
                    effective_settings[Setting::max_ast_elements]);
                if (const auto * json_set_query = json_ast->as<ASTSetQuery>())
                    mirror_set_query(*json_set_query);

                /// Move the shared parse position past the object, up to its terminator.
                resume_at(json_end);
                continue;
            }

            ASTPtr ast;
            Expected expected;
            bool parsed = false;
            /// Captured before the `SET` mirroring below can change the dialect: it says how
            /// this statement is parsed, and the catch and the tail of the loop still need
            /// that after a `SET dialect = ...` has been applied.
            const bool kql_statement = effective_settings[Setting::dialect] == Dialect::kusto;
            /// Likewise: whether this statement is parsed by `ParserQuery`, and with `implicit_select`.
            const bool sql_statement = !kql_statement && dynamic_cast<const ParserQuery *>(parser.get()) != nullptr;
            const bool implicit_select_statement = sql_statement && effective_settings[Setting::implicit_select];
            try
            {
                if (kql_statement)
                {
                    /// KQL is lexically a different language and is not parsed through an
                    /// `IParser`: mirror `parseQuery` above and hand the raw text to
                    /// `parseKQLQuery` (`max_query_size` is 0 like in the rest of the probe;
                    /// exceeding it is an error for the executor to report). Its
                    /// `SET name = ...` fast path returns an `ASTSetQuery`, so a dialect
                    /// switch flows into the mirroring below like in any other dialect.
                    const char * kql_pos = statement_begin;
                    ast = parseKQLQuery(
                        kql_pos,
                        end,
                        /*allow_multi_statements=*/ true,
                        /*max_query_size=*/ 0,
                        effective_settings[Setting::max_parser_depth],
                        effective_settings[Setting::max_parser_backtracks]);
                    parsed = true;
                    /// Move the shared position past the consumed statement
                    /// (`parseKQLQuery` works on raw characters, not on these tokens).
                    resume_at(kql_pos);
                }
                else
                {
                    parsed = parser->parse(token_iterator, ast, expected);
                }
            }
            catch (...)
            {
                /// Not every parser reports a syntax error by returning false: the KQL
                /// parser reports every failure by throwing, so e.g.
                /// `T | where x !between (` never reaches the checks below and, without
                /// this, would be committed -- executing the statements that precede it
                /// in the buffer while its last one is still being typed.
                if (kql_statement)
                {
                    /// `KQLParser::failAt` ends the message with what it found at the point
                    /// of failure -- "end of query" exactly when that is the end of input, and the
                    /// SQL `SET` fast path of `parseKQLQuery` says the same, e.g. for `SET x =` --
                    /// which substitutes for the `token_iterator.max()` signal of the SQL
                    /// parser. The terminator scan is not
                    /// consulted first: a KQL statement contains `;` legitimately
                    /// (`let x = 1; print (` is one statement still being typed), and a `;`
                    /// the user really typed after the failing point makes the bracket scan
                    /// below submit instead.
                    bool incomplete_at_end_of_query = false;
                    try
                    {
                        throw;
                    }
                    catch (const Exception & e)
                    {
                        incomplete_at_end_of_query = e.message().ends_with("found end of query");
                    }
                    catch (...) /// Ok: anything else is judged by the bracket scan below.
                    {
                        incomplete_at_end_of_query = false;
                    }

                    if (incomplete_at_end_of_query)
                        return unless_terminated(true);
                    return unless_terminated(has_unclosed_opener(statement_begin));
                }

                /// PromQL validates the statement with its own parser, which reports a syntax
                /// error by throwing, and only its own lexical rules tell where the statement
                /// ends: the SQL lexer takes the `;` in `sum( #keep ;` for a terminator, while
                /// for PromQL it is inside a comment and the statement is still unfinished.
                /// So the SQL terminator and bracket scans are not used for it: a statement
                /// with a PromQL `;` after it is submitted, and one running to the end of input
                /// is unfinished exactly when the PromQL parser fails at the end of input.
                if (effective_settings[Setting::dialect] == Dialect::promql)
                {
                    if (ParserPrometheusQuery::findStatementEnd(statement_begin, end) != end)
                        return false;
                    return ParserPrometheusQuery::isIncompleteAtEOF(std::string_view{statement_begin, static_cast<size_t>(end - statement_begin)});
                }

                /// The LogsQL parser reports every syntax error by throwing. It stops at a `;`,
                /// so the statement is unfinished exactly when it fails at the end of input
                /// (e.g. `error and`, which still expects a filter); its own lexer decides that,
                /// for the same reason as for PromQL. A disabled dialect or a missing table is
                /// an error for the executor to report.
                if (effective_settings[Setting::dialect] == Dialect::logsql)
                {
                    if (!effective_settings[Setting::enable_logsql_dialect] || effective_settings[Setting::logsql_table].value.empty())
                        return false;
                    return ParserLogsQLQuery::isIncompleteAtEOF(
                        statement_begin,
                        end,
                        effective_settings[Setting::logsql_database],
                        effective_settings[Setting::logsql_table],
                        effective_settings[Setting::logsql_time_column],
                        effective_settings[Setting::logsql_message_column],
                        effective_settings[Setting::max_parser_depth]);
                }

                /// An unclosed opener is still a reliable "needs continuation" signal
                /// here, but `token_iterator.max()` is not: the parse was abandoned
                /// at an arbitrary point, so anything else is committed and reported
                /// by the regular query-processing path.
                if (has_statement_terminator(statement_begin))
                    return false;

                /// Polyglot hands the foreign-dialect text to the transpiler as one opaque
                /// string -- it is never tokenized by the ClickHouse lexer, so the bracket
                /// heuristic below cannot be trusted on it, and the transpiler reports all
                /// failures as free-form error text with no stable end-of-input marker to
                /// probe. There is no reliable "still being typed" signal, so continuation
                /// is disabled for it: submit, and the executor reports the syntax error,
                /// exactly as it does for any thrown parse error.
                if (effective_settings[Setting::dialect] == Dialect::polyglot)
                    return false;

                /// `ParserTrinoQuery` reports a syntax error in the translated statement by
                /// throwing, so the end-of-input signal of `token_iterator.max()` is lost (and its
                /// statement scan has advanced it to the end anyway). Trino SQL is parsed by
                /// `ParserQuery` after a token-level rewrite, so do the same here: translate the
                /// statement with `translateTrinoSyntax` and judge where the result stops parsing.
                /// The original text would not do, e.g. `SET SESSION max_threads =` is the
                /// unfinished `SET max_threads =` only after the rewrite. With the dialect
                /// disabled, every statement but `SET` throws, which is an error for the executor
                /// to report.
                if (effective_settings[Setting::dialect] == Dialect::trino)
                {
                    if (!effective_settings[Setting::enable_trino_dialect])
                        return false;
                    if (has_unclosed_opener(statement_begin))
                        return unless_terminated(true);

                    /// No `;` follows (see `has_statement_terminator` above), so the statement
                    /// runs to the end of input. A lexer error is for the executor to report.
                    Tokens trino_tokens(statement_begin, end, 0, true);
                    VectorWithMemoryTracking<Token> statement_tokens;
                    for (TokenIterator it(trino_tokens); !it->isEnd(); ++it)
                    {
                        if (it->isError())
                            return false;
                        statement_tokens.push_back(*it);
                    }
                    if (statement_tokens.empty())
                        return false;

                    const std::optional<String> translated
                        = translateTrinoSyntax(statement_tokens, statement_begin, statement_tokens.back().end);
                    const bool needs_more_input = translated
                        ? sql_needs_more_input(translated->data(), translated->data() + translated->size(), effective_settings[Setting::implicit_select])
                        : sql_needs_more_input(statement_begin, end, effective_settings[Setting::implicit_select]);
                    return unless_terminated(needs_more_input);
                }

                return unless_terminated(has_unclosed_opener(statement_begin));
            }

            if (!parsed)
            {
                /// The statement does not parse. Check for an unclosed opening
                /// bracket. The check is done only here, after a failed parse, and
                /// over the current statement's text, so it does not apply bracket
                /// rules to the inline data of a successfully parsed INSERT.
                if (has_unclosed_opener(statement_begin))
                    return unless_terminated(true);

                /// Otherwise continuation only if the failure is at the end of input.
                return unless_terminated(token_iterator.max().type == TokenType::EndOfStream);
            }

            /// The statement parsed. If it is a `SET` that changes parser-shaping
            /// settings, apply it to the local settings copy and rebuild the parser
            /// so the following statements are probed under the new dialect/settings,
            /// mirroring `executeMultiQuery` (which reparses each statement after
            /// running the preceding `SET`). Without this, e.g.
            /// `SET dialect = 'kusto'; let x = 1; print` typed from SQL mode would
            /// keep using the SQL parser, fail on the `let`, and be committed --
            /// running the prefix even though the final `print` is still incomplete.
            if (const auto * set_query = ast->as<ASTSetQuery>())
                mirror_set_query(*set_query);

            /// The parser stops at the inline data of an `INSERT`, e.g. at the `(` of
            /// `INSERT INTO t VALUES (1); SELECT`. The executor skips that data without
            /// interpreting it as SQL and goes on with the statements after it, so do the same
            /// (also keeping the data out of the bracket heuristic): otherwise the unfinished
            /// trailing `SELECT` would be missed and the `INSERT` executed on <ENTER>.
            if (const auto * insert_ast = getInsertWithInlineData(ast))
            {
                resume_at(findEndOfInlineInsertData(*insert_ast, end));
                continue;
            }

            if (token_iterator->isEnd())
                return false;
            if (token_iterator->type == TokenType::Semicolon)
                continue;
            /// `parseKQLQuery` consumed the statement together with its `;` separator (its
            /// `SET` fast path eats the whitespace after it too), so whatever it left is the
            /// next statement to probe, not trailing junk -- exactly what the executor's own
            /// loop resumes on.
            if (kql_statement)
                continue;
            /// Tokens remain after a parsed statement that are not a new statement. `ParserQuery`
            /// can succeed on a prefix of a statement after an optional suffix fails, e.g. on the
            /// `SELECT 1` of `SELECT 1 UNION ALL`, and the executor reports the leftover tokens as
            /// a syntax error at the furthest token the parser reached. When that is the end of
            /// input, the suffix is still being typed, so keep the buffer open rather than
            /// executing the statements before it.
            if (sql_statement && token_iterator.max().type == TokenType::EndOfStream)
                return unless_terminated(true);
            /// With `implicit_select`, the parsed statement can also be an implicit `SELECT` over
            /// a prefix of an explicit statement that is still being typed, e.g. `SET max_threads =`
            /// (see `sql_needs_more_input`); judge that statement without the fallback.
            if (implicit_select_statement && sql_needs_more_input(statement_begin, end, /*allow_implicit_select=*/ false))
                return unless_terminated(true);
            /// Otherwise this is a real syntax error. Submit and let the normal
            /// query-processing path handle it.
            return false;
        }
    }
    catch (...) /// Ok: on any error the line is committed and processQueryText reports it.
    {
        return false;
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
            output_stream << "\033[2J\033[H" << flush;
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
            String new_pager = trim(cmd, [](char c) { return isWhitespaceASCII(c); });
            checkPagerIsSupported(new_pager);
            pager = std::move(new_pager);
            /// Re-apply pretty-format width/row limits — they need to be raised when the
            /// pager is enabled and restored to defaults when it is cleared. Otherwise a
            /// runtime `pager ...` without `--pager` on the command line would keep the
            /// truncated defaults, and a `pager ... -> nopager` sequence would leave the
            /// limits at UInt64::max for the rest of the session.
            adjustSettings(client_context);
            if (pager.empty())
                output_stream << "PAGER set to stdout\n" << flush;
            else
                output_stream << "PAGER set to '" << pager << "'\n" << flush;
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
                output_stream << "Current dialect: " << client_context->getSettingsRef()[Setting::dialect].toString() << "\n" << flush;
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
    /// Handle the AI chat command: "? <free text>".
    if (trimmed_input.starts_with("?"))
    {
        auto free_text = trim(trimmed_input.substr(1), [](char c) { return isWhitespaceASCII(c); });
        return processAIChat(free_text);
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

    const auto & database = has_database_override ? client_context->getSettingsRef()[Setting::database].value : default_database;
    boost::replace_all(pattern, "{display_name}", display_name);
    boost::replace_all(pattern, "{database}", database);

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
            error_stream << getCurrentExceptionMessage(false) << flush;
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
            error_stream << getCurrentExceptionMessage(false) << flush;
            keystroke_interceptor.reset();
        }
    }
}

#if USE_CLIENT_AI
void ClientBase::initAIAgent()
{
    /// Failures below (a config error, an unavailable provider, a failed probe) are not
    /// latched: the next `?` retries the initialization, so the agent becomes available
    /// once the user fixes the configuration or the session state.
    if (ai_agent)
        return;

    AIConfiguration ai_config = AIClientFactory::loadConfiguration(getClientConfiguration());

    AIAgentHooks hooks;
    hooks.execute_internal = [this](const String & query, const NameToNameMap & params) { return executeInternalQueryForAI(query, params); };
    hooks.execute_internal_masking_secrets
        = [this](const String & query, const NameToNameMap & params) { return executeInternalQueryForAIMaskingSecrets(query, params); };
    hooks.execute_scalar = [this](const String & query, const NameToNameMap & params) { return executeScalarQueryForAI(query, params); };
    hooks.run_visible = [this](const String & query, bool readonly, bool allow_schema_access)
    {
        return runQueryForAI(query, readonly, allow_schema_access);
    };
    hooks.confirm_query = [this](const String & query) -> bool
    {
        if (!is_interactive)
            return false;

        if (need_render_progress && tty_buf)
        {
            std::unique_lock lock(tty_mutex);
            progress_indication.clearProgressOutput(*tty_buf, lock);
        }

        /// Show the query the agent wants to run before asking, as if the user typed it.
        echoQueryForAI(query);
        if (ai_run_queries_without_asking)
            return true;

        const auto answer = askOneOf("Run this query? [Y/n/yolo] ", {"y", "n", "yolo"}, *std_in, *std_out);
        if (answer == "yolo")
        {
            ai_run_queries_without_asking = true;
            writeString("The AI agent will run queries without asking until the session ends.\n", *std_out);
            std_out->next();
        }
        return answer && *answer != "n";
    };
    hooks.check_query = [this](const String & query) { return checkAIQuery(query); };
    hooks.session_restrictions = [this] { return aiSessionRestrictions(); };
    hooks.can_read_query_log = [this] { return aiQueryLogMarkerAllowed(); };
    hooks.session_was_replaced = [this] { return aiTurnSessionWasReplaced(); };

    std::unique_ptr<IAIAgentTransport> transport;

    /// Client-side AI providers are disabled for the embedded client (SSH and WebSocket
    /// protocols) because they access the environment (API keys) of the server process,
    /// which could be a security concern.
    if (!isEmbeeddedClient())
    {
        /// A provider that was chosen interactively - in this session, or in an earlier one and
        /// saved - is used when the client configuration does not select one. It takes precedence
        /// over a key in the environment: the key is there for every program, while this choice
        /// was made for the client.
        AIProviderOrigin origin = AIProviderOrigin::Configuration;
        std::optional<AIConfiguration> saved_provider;
        if (ai_config.provider.empty())
        {
            origin = AIProviderOrigin::Environment;
            if (ai_session_provider)
            {
                AIClientFactory::applyProvider(ai_config, *ai_session_provider);
                origin = AIProviderOrigin::Login;
            }
            else if ((saved_provider = AISavedProvider::load()))
            {
                AIClientFactory::applyProvider(ai_config, *saved_provider);
                origin = AIProviderOrigin::Saved;
            }
        }

        /// The model of `? model` is the last word on the model, whatever the provider.
        if (ai_session_model)
            ai_config.model = *ai_session_model;

        AIClientResult ai_result;
        try
        {
            ai_result = AIClientFactory::createClient(ai_config);
        }
        catch (...)
        {
            if (origin != AIProviderOrigin::Saved)
                throw;

            /// The error names a setting or an environment variable, and nothing says that the
            /// provider it is about is the saved one: a saved provider without a credential of
            /// its own (see `setAIModel`) takes it from the environment, where it may be no more.
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot use the AI provider saved in {}: {}. Type `? login` to set a provider up again, or `? logout` to remove the file",
                AISavedProvider::getPath().string(), getCurrentExceptionMessage(false));
        }

        if (ai_result.client.has_value())
        {
            ai_provider_origin = origin;
            ai_saved_provider = std::move(saved_provider);
            ai_inferred_from_env = ai_result.inferred_from_env;
            ai_provider_name = ai_result.provider;
            ai_unused_environment_keys = ai_result.unused_environment_keys;
            ai_environment_variable = ai_result.environment_variable;
            ai_base_url = ai_result.base_url;
            ai_aws_region = ai_result.aws_region;

            /// The Region that the machine is set up with is a part of what the agent is said to use.
            if (ai_config.aws_region.empty())
                ai_config.aws_region = ai_result.aws_region;

            /// A credential that a command prints can be asked for again, when the provider stops
            /// accepting it: an access token is short-lived.
            AIClientTransport::ClientRefresher refresh_client;
            if (ai_config.hasCredentialCommand())
                refresh_client = [ai_config] { return std::move(AIClientFactory::createClient(ai_config).client.value()); };

            transport = std::make_unique<AIClientTransport>(
                std::move(ai_result.client.value()), ai_config, ai_result.base_url, std::move(refresh_client));
        }
    }

    if (!transport && AIServerFunctionTransport::isAvailable(hooks.execute_scalar))
    {
        /// No client-side AI provider: fall back to the `aiGenerate` function configured
        /// on the server we are connected to (or in clickhouse-local). This adds nothing
        /// the user could not do with a plain `SELECT aiGenerate(...)` query.
        ///
        /// The query of the transport carries the whole conversation. Like every query of a turn,
        /// it is sent only on the session the turn started on - see `ai_turn_session_generation`.
        if (ai_session_model)
            ai_config.model = *ai_session_model;
        transport = std::make_unique<AIServerFunctionTransport>(hooks.execute_scalar, ai_config);
        ai_provider_origin = AIProviderOrigin::Server;
    }

    if (!transport)
        return;

    ai_agent = std::make_unique<AIAgent>(
        ai_config, std::move(transport), hooks, ai_query_context, output_stream, stdout_is_a_tty, stdout_is_a_tty ? stdout_fd : -1);
}

bool ClientBase::processAIChat(const String & text_)
{
    /// In the AI mode of the line editor the leading `?` is consumed as the mode switch and the
    /// line arrives only right-trimmed, so the documented `? clear` is passed here as ` clear`.
    /// Trim before matching the commands below (the model does not care about the whitespace).
    String text = trim(text_, [](char c) { return isWhitespaceASCII(c); });

    /// Once a conversation is going, the line editor stays in the AI mode, so a `?` typed at the
    /// start of the line is an ordinary character and the documented `? clear` arrives with it.
    /// Accept that spelling of the local commands too, instead of sending it to the provider as a
    /// question with the old conversation still attached.
    if (text.starts_with('?'))
    {
        const String command = trim(text.substr(1), [](char c) { return isWhitespaceASCII(c); });
        if (command == "clear" || command == "reset" || command == "login" || command == "logout"
            || command == "model" || command.starts_with("model ") || command == "fix")
            text = command;
    }

    /// In batch mode the line is a part of the input to process, not a question to skip: report it
    /// as an error, so that `--query '? ...'` or a script with such a line fails instead of
    /// succeeding without doing anything.
    if (!is_interactive)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The AI chat (the `?` command) is only available in interactive mode");

    /// A known `/`-command runs as the command itself, without involving the agent (and works
    /// even when no AI provider is configured). A misspelled one, or one given an argument it does
    /// not take, is reported here as in the SQL mode: sending it to the model as a question would
    /// leak the typo to the provider and could cost a billed turn. A lone `/` is not a command.
    const String command_input = trim(text, [](char c) { return isWhitespaceASCII(c) || c == ';'; });
    if (isClientSlashCommand(command_input))
        return processQueryText(text);
    if (command_input.size() > 1)
    {
        if (auto slash_command_error = diagnoseClientSlashCommand(command_input, is_interactive))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}", *slash_command_error);
    }

    /// The assistant emits ClickHouse SQL. With `readonly = 1`, the session refuses the dialect
    /// pin that both visible and internal assistant queries need, so fail before probing a
    /// provider (a client-side provider turn is billable) or running an internal query that the
    /// server would reject anyway. The effective dialect is not always knowable from
    /// `client_context` (after a `SET profile`, or with `apply_settings_from_server = 0` and a
    /// settings profile of the user selecting another dialect), so decide it exactly like
    /// `runQueryForAI` and `fetchInternalQueryResult` do. Asking the server can fail - a session
    /// that parses another dialect fails the question itself - and then the turn is refused as well,
    /// with the reason: the messages added to a server exception are not shown without the stack
    /// trace, so the guidance would not reach the user from the exception.
    ///
    /// The help (a bare `?`) and `? clear` / `? reset` are local: they neither call a provider nor
    /// run a query for the model, so they are not refused - `? clear` is the way out of a
    /// conversation, and it must work in exactly such a session too. So are `? login` and
    /// `? logout`, which choose the provider and forget the choice, and `? model`, which asks the
    /// provider for its models and sends it nothing else.
    const bool is_login = text == "login";
    const bool is_logout = text == "logout";

    /// `? model` chooses the model, and `? model <name>` sets it or narrows the choice. The name
    /// of a model is one word, so a longer text is a question ("model the churn of ...").
    std::optional<String> model_name_part;
    if (text == "model")
        model_name_part.emplace();
    else if (text.starts_with("model "))
    {
        String argument = trim(text.substr(strlen("model ")), [](char c) { return isWhitespaceASCII(c); });
        if (!argument.empty() && std::ranges::none_of(argument, [](char c) { return isWhitespaceASCII(c); }))
            model_name_part = std::move(argument);
    }

    const bool is_local_command
        = text.empty() || text == "clear" || text == "reset" || is_login || is_logout || model_name_part.has_value();

    /// A turn of the agent is bound to the session it starts on (see `ai_turn_session_generation`),
    /// so a reconnect that is already due is made before the turn rather than in the middle of it,
    /// where it would end the turn: the client connects again when the connection was closed (e.g.
    /// by the server, after the client was idle), and the connection renews an access token that is
    /// about to expire.
    if (!is_local_command && connection)
    {
        if (connection_needs_resynchronization)
            resynchronizeConnectionAfterError();
        else if (!connection->checkConnectedWithoutRoundTrip())
            connect();
        connection->reconnectIfNeeded(connection_parameters.timeouts);
    }

    /// The connection may have been established again below the client, without `connect` being
    /// called - just above, or since the last query was sent. What the client remembers about the
    /// previous session is dropped before anything is decided on it: the `readonly` and the dialect
    /// of the session below, and whether the conversation is started over.
    noticeSessionReplacedByConnection();

    if (!is_local_command && aiSessionReadonly() == 1)
    {
        bool dialect_pin_required = true;
        String probe_error;
        try
        {
            dialect_pin_required = internalQueriesRequireDialectPin();
        }
        catch (const Exception & e)
        {
            probe_error = getExceptionMessage(e, false);
        }

        if (dialect_pin_required)
        {
            error_stream << "The AI chat requires the ClickHouse SQL dialect: `readonly = 1` does not allow changing "
                            "the `dialect` setting. Run `SET dialect = 'clickhouse'` first.\n" << flush;
            if (!probe_error.empty())
                error_stream << "The effective dialect of the session could not be determined: " << probe_error << "\n" << flush;
            return true;
        }
    }

    if (ai_agent_reset_pending)
    {
        ai_agent_reset_pending = false;
        ai_agent = nullptr;
        output_stream << "The connection to the server was re-established, so the AI conversation was started over.\n" << flush;
    }

    /// From here on, whatever the client sends is sent on this session or not at all, until the
    /// turn is over: the queries of the tools, the questions the client asks the server on behalf
    /// of the agent, and the conversation itself when the model is called on the server.
    ai_turn_session_generation = server_session_generation;
    SCOPE_EXIT({ ai_turn_session_generation.reset(); });

    if (is_login || is_logout)
    {
        if (isEmbeeddedClient())
        {
            error_stream << "The embedded client does not use client-side AI providers (they would read the credentials\n"
                            "of the server process), so there is no provider to choose here.\n\n" << flush;
            return true;
        }

        try
        {
            if (is_login)
                setUpAIProvider("Choose the AI provider of the `?` command.");
            else
                forgetAIProvider();
        }
        catch (...)
        {
            error_stream << "Failed to " << (is_login ? "set up" : "forget") << " the AI provider: "
                         << getCurrentExceptionMessage(false) << "\n\n" << flush;
        }
        return true;
    }

    try
    {
        initAIAgent();
    }
    catch (...)
    {
        error_stream << "Failed to initialize the AI agent: " << getCurrentExceptionMessage(false) << "\n\n" << flush;
        return true;
    }

    if (!ai_agent)
    {
        if (isEmbeeddedClient())
        {
            error_stream << "The AI agent is not available: no AI provider is configured.\n"
                            "The embedded client does not use client-side AI providers (they would read the API keys\n"
                            "from the environment of the server process); configure default credentials for the\n"
                            "`aiGenerate` function on the server (the `ai_function_text_default_credentials` setting)\n"
                            "and make sure that AI functions are not disabled there (the `allow_ai_functions` setting).\n\n" << flush;
            return true;
        }

        static constexpr auto other_ways
            = "The other ways are an environment variable with a credential (`OPENAI_API_KEY`, `ANTHROPIC_API_KEY`,\n"
              "`ANTHROPIC_AUTH_TOKEN`, `GOOGLE_API_KEY`, `GEMINI_API_KEY`, or `AWS_BEARER_TOKEN_BEDROCK` together with\n"
              "`AWS_REGION`), the `ai` section of the client configuration, and default credentials for the `aiGenerate`\n"
              "function on the server (the `ai_function_text_default_credentials` setting; AI functions must not be\n"
              "disabled there with the `allow_ai_functions` setting).";

        /// Nothing is configured anywhere. Instead of leaving the user with a list of things to
        /// configure, offer to set a provider up right here - once in a session, so that a user
        /// who declined is not asked again on every `?`.
        if (ai_provider_setup_offered)
        {
            error_stream << "The AI agent is not available: no AI provider is configured.\n"
                            "Type `? login` to choose one. " << other_ways << "\n\n" << flush;
            return true;
        }

        ai_provider_setup_offered = true;

        bool provider_is_set_up = false;
        try
        {
            provider_is_set_up = setUpAIProvider("The AI agent is not available: no AI provider is configured. Choose one to set it up.");
        }
        catch (...)
        {
            error_stream << "Failed to set up the AI provider: " << AIAgentDisplay::sanitizeForTerminal(getCurrentExceptionMessage(false))
                         << "\n\n" << flush;
            return true;
        }

        if (!provider_is_set_up)
        {
            error_stream << "No AI provider was chosen. Type `? login` to see the choices again.\n" << other_ways << "\n\n" << flush;
            return true;
        }

        /// A provider is set up: go on with what was asked.
    }

    if (text.empty())
    {
        output_stream << "\nUsage: ? <ask anything about your data or ClickHouse>\n"
                         "\n"
                         "The AI agent sees your recent queries with their results and errors, can explore\n"
                         "the schema and the documentation, runs read-only queries on its own (with a 30 second\n"
                         "and 10 GiB limit) and asks for confirmation before anything else. Answer `yolo` to let it\n"
                         "run every query, writes and DDL included, without asking until the session ends.\n"
                         "The conversation keeps its context between questions; type `? clear` to start over.\n"
                         "\n"
                         "After a query has failed, type `? fix` to have the agent fix it.\n"
                         "\n" << flush;

        /// The two claims above hold differently in a read-only session, where the agent cannot
        /// set the limits of its read-only queries and the server refuses the rest outright.
        if (const UInt64 readonly = aiSessionReadonly(); readonly == 1)
            output_stream << "Your session is read-only (readonly = 1): the read-only tool cannot enforce its\n"
                             "execution-time and memory limits, so the agent asks for your confirmation even for\n"
                             "read-only queries, unless you answered `yolo`. Writes, DDL and setting changes are refused\n"
                             "instead of being confirmed.\n"
                             "\n" << flush;
        else if (readonly != 0)
            output_stream << "Your session is read-only (readonly = " << readonly << "): writes and DDL are refused\n"
                             "instead of being confirmed.\n"
                             "\n" << flush;

        if (!isEmbeeddedClient())
            output_stream << "Type `? login` to choose the AI provider, `? logout` to forget the one chosen this way,\n"
                             "and `? model` to choose the model.\n"
                             "\n" << flush;

        output_stream << ai_agent->status() << "\n\n" << flush;
        return true;
    }

    if (text == "clear" || text == "reset")
    {
        (*ai_agent).reset();
        output_stream << "The AI conversation was cleared.\n\n" << flush;
        return true;
    }

    if (!checkAIProviderAcknowledgment())
        return true;

    if (model_name_part)
    {
        try
        {
            chooseAIModel(*model_name_part);
        }
        catch (...)
        {
            error_stream << "Failed to choose the model: " << AIAgentDisplay::sanitizeForTerminal(getCurrentExceptionMessage(false))
                         << "\n\n" << flush;
        }
        return true;
    }

    try
    {
        /// `? fix` is about the last query the user ran, when it has failed: the question is put
        /// to the model in full, and the agent shows it that query and its error together with
        /// the question, whatever of them the conversation has seen before. The query is looked up
        /// here and not earlier, because a reconnect that was due has just forgotten the queries
        /// of the previous session. Without such a query, `fix` is a word like any other, said to
        /// the model as it is: it can be a reply to what the agent has proposed.
        const UInt64 failed_query_seqno = text == "fix" && ai_query_context ? ai_query_context->failedLastUserQuerySeqno() : 0;
        if (failed_query_seqno)
            ai_agent->chat(AIPrompts::FIX_LAST_QUERY_QUESTION, failed_query_seqno);
        else
            ai_agent->chat(text);

        /// The provider does not serve the model to this credential: a default that the account
        /// has no access to, a model that was retired, a name with a typo. Nothing will work until
        /// another model is chosen, so the choice is offered right away, and the question is
        /// asked again when it is made - once, so that a provider that rejects every model does
        /// not keep the user choosing.
        if (AIClientTransport::isModelUnavailableError(ai_agent->lastError()))
        {
            output_stream << "\n" << flush;
            const String model = ai_agent->getModel();
            const String reason = model.empty()
                ? String("The model is not available.")
                : fmt::format("The model `{}` is not available with this credential.", AIAgentDisplay::sanitizeForTerminal(model));

            if (chooseAIModel({}, reason))
                ai_agent->retry();
        }
    }
    catch (...)
    {
        error_stream << "AI chat failed: " << getCurrentExceptionMessage(false) << "\n" << flush;
    }

    output_stream << "\n" << flush;
    return true;
}

bool ClientBase::aiProviderIsSetUp()
{
    /// The agent of the session has what it uses, wherever it comes from. One that is about to be
    /// created anew, after a reconnect, is looked for again below: the `aiGenerate` function it
    /// may have used belongs to the server of the previous session.
    if (ai_agent && !ai_agent_reset_pending)
        return true;

    /// The embedded client uses no client-side provider - see `initAIAgent`.
    if (isEmbeeddedClient())
        return false;

    if (getClientConfiguration().has("ai.provider") || ai_session_provider)
        return true;

    std::error_code ec;
    if (const auto saved_provider_path = AISavedProvider::getPath();
        !saved_provider_path.empty() && std::filesystem::exists(saved_provider_path, ec))
        return true;

    return AIClientFactory::hasCredentialInEnvironment();
}

void ClientBase::suggestAIFix(UInt64 context_seqno_before_input)
{
    if (!is_interactive || !ai_query_context)
        return;

    /// The hint promises that `? fix` fixes the error above it, and `? fix` is about the query the
    /// context of the agent holds as the last one of the user, when it has failed. So the hint is
    /// shown when that query is of this input, and only then. It is not when the input has not
    /// failed, and also when the client has connected again after the failure: the queries of
    /// the previous session are forgotten then, the one that failed among them.
    if (ai_query_context->failedLastUserQuerySeqno() <= context_seqno_before_input)
        return;

    const bool provider_is_set_up = aiProviderIsSetUp();

    /// The embedded client has no provider to choose: the agent works there only through the
    /// `aiGenerate` function of the server, and whether it can is not known before it does (see
    /// `aiProviderIsSetUp`). Until then nothing is suggested, rather than a command that may
    /// well answer that the agent is not available.
    if (isEmbeeddedClient() && !provider_is_set_up)
        return;

    /// The commands to type stand out in the intense color. Where the terminal is not asked for
    /// colors, they are quoted like in the other messages about the agent.
    const bool use_colors = stderr_is_a_tty && ConfigHelper::getBool(getClientConfiguration(), "highlight", true);
    const auto example = [&](std::string_view command)
    {
        return use_colors ? fmt::format("\033[1m{}\033[0m", command) : fmt::format("`{}`", command);
    };

    /// The error message above ends with an empty line, and so does the hint, like everything
    /// that is printed before the prompt.
    if (provider_is_set_up)
        error_stream << "Type " << example("? fix") << " to have the AI agent fix the error.";
    else
        error_stream << "Type " << example("? login") << " to set up the AI agent, and " << example("? fix") << " to have it fix the error.";
    error_stream << "\n\n" << flush;
}

String ClientBase::executeInternalQueryForAI(const String & query, const NameToNameMap & params)
{
    if (!connection)
        throw Exception(ErrorCodes::NETWORK_ERROR, "Not connected to a server");

    const Block result = fetchInternalQueryResult(query, params, /*from_ai_agent=*/ true);
    return formatBlockAsTextForAI(result);
}

String ClientBase::executeInternalQueryForAIMaskingSecrets(const String & query, const NameToNameMap & params)
{
    if (!connection)
        throw Exception(ErrorCodes::NETWORK_ERROR, "Not connected to a server");

    return firstCellAsTextForAI(fetchInternalQueryResult(query, params, /*from_ai_agent=*/ true, /*needs_secret_masking=*/ true));
}

String ClientBase::executeScalarQueryForAI(const String & query, const NameToNameMap & params)
{
    if (!connection)
        throw Exception(ErrorCodes::NETWORK_ERROR, "Not connected to a server");

    return firstCellAsTextForAI(fetchInternalQueryResult(query, params, /*from_ai_agent=*/ true));
}

String ClientBase::firstCellAsTextForAI(const Block & result)
{
    if (result.rows() == 0 || result.columns() == 0)
        return "";

    /// Serialize the cell as unescaped text so any type is rendered faithfully (a `String` keeps
    /// its raw bytes and newlines; a number becomes its decimal text) - not the raw column bytes.
    /// The block is materialized first: a `Const`/`Sparse`/`LowCardinality` column (e.g. from
    /// constant folding) cannot be serialized row by row directly.
    const Block materialized = materializeBlock(result);
    const auto & column_with_type = materialized.getByPosition(0);
    WriteBufferFromOwnString buf;
    FormatSettings format_settings;
    column_with_type.type->getDefaultSerialization()->serializeText(*column_with_type.column, 0, buf, format_settings);
    return buf.str();
}

void ClientBase::echoQueryForAI(const String & query)
{
    String text = AIAgentDisplay::sanitizeForTerminal(query);
    if (highlight_queries && stdout_is_a_tty)
        text = highlighted(text, *client_context, rainbow_parentheses);
    writeString(getPrompt(), *std_out);
    writeString(text, *std_out);
    writeChar('\n', *std_out);
    std_out->next();
}

String ClientBase::runQueryForAI(const String & query, bool readonly, bool allow_schema_access)
{
    if (!is_interactive)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The AI agent can run queries only in interactive mode");

    /// A session with `readonly = 1` rejects every setting change, so the settings this function
    /// would otherwise apply to the query - the sandbox of the read-only tool, the query-log
    /// marker, the dialect pin - cannot be applied and are not even attempted: such a session
    /// already restricts the query to reading, which is what the sandbox is there to guarantee.
    const bool can_change_settings = aiSessionReadonly() != 1;

    /// The checks of the read-only tool below - the validation against `system.tables`, the questions
    /// about the capabilities and the settings of the server - are about the session they ran on. The
    /// client can reconnect at any point, including during those checks, and a reconnect can fail
    /// over to another configured host, where the same table can be a view or have an external
    /// engine. The checks and the query are parts of one turn of the agent, and a turn is bound to
    /// the session it started on (see `ai_turn_session_generation`): after a reconnect neither the
    /// remaining checks nor the query are sent. This is the early exit for a turn whose session is
    /// already gone: its conversation holds what the agent learned there, and it must not go on
    /// with queries on another server.
    if (aiTurnSessionWasReplaced())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The connection to the server was re-established during this turn, possibly to another server, "
            "so no more queries are run in it");

    if (readonly)
    {
        /// A single read-only statement without a way to lift the sandbox settings.
        /// Parse errors are thrown (not printed): they go back to the model as the tool result.
        const Settings & settings = client_context->getSettingsRef();
        const char * begin = query.data();
        const char * end = begin + query.size();
        ParserQuery parser(end, settings[Setting::allow_settings_after_format_in_insert], settings[Setting::implicit_select]);
        ASTPtr ast = parseQueryAndMovePosition(
            parser, begin, end, "", /*allow_multi_statements=*/ false,
            settings[Setting::max_query_size], settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);
        validateReadOnlyQueryForAIAgent(*ast, allow_schema_access);

        /// `readonly = 1` prevents all per-query setting changes. The server's read-only
        /// restriction alone does not enforce the advertised execution-time and memory
        /// limits, so do not run an unconfirmed query when the sandbox cannot be installed.
        /// Checked before the table resolution below, which costs a round trip the query
        /// would not get to use anyway.
        if (!can_change_settings)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The read-only tool cannot enforce its execution-time and memory limits because `readonly = 1` "
                "does not allow changing settings. Use the run_query tool for this query");

        /// The filters that the server adds to the query after the validation above: a `SETTINGS`
        /// clause of the query cannot change them, but the session can have them already, and then
        /// every query of the session evaluates the expressions they hold. Unlike the other settings
        /// of this kind (`query_construction_settings`, which the sandbox below resets), they are
        /// not reset: `additional_table_filters` and `additional_result_filter` can be what restricts
        /// the rows the user sees, so the tool refuses rather than loosening them. The value the
        /// client changed itself travels with the query and is the effective one; otherwise a
        /// settings profile can set it unseen (`apply_settings_from_server = 0`, a `SET profile`),
        /// and then the server is asked, as for the limits below. The question is an internal query,
        /// which resets `query_construction_settings`, so asking does not evaluate those.
        {
            const Settings & session_settings = client_context->getSettingsRef();
            const bool local_values_are_effective = !connection
                || (session_settings[Setting::apply_settings_from_server] && !settings_may_be_changed_by_profile);
            for (const auto * name : {"additional_table_filters", "additional_result_filter"})
            {
                bool is_set = false;
                if (local_values_are_effective || session_settings.isChanged(name))
                {
                    const Field value = session_settings.get(name);
                    is_set = value.getType() == Field::Types::Map ? !value.safeGet<Map>().empty() : !value.safeGet<String>().empty();
                }
                else
                {
                    /// The question is a query of the session, so the filters apply to it as well,
                    /// and a filter can hide the row with the answer: `additional_result_filter = '0'`
                    /// leaves the result empty, and so does a filter on `system.settings` in
                    /// `additional_table_filters`. An empty result therefore does not mean that the
                    /// session has no filter. Every server that has these settings reports them, so
                    /// the absence of the answer is refused like a filter.
                    const std::optional<String> value = serverEffectiveSettingValue(name);
                    if (!value)
                        throw Exception(
                            ErrorCodes::BAD_ARGUMENTS,
                            "The read-only tool cannot find out whether the session has the setting `{}`, which the "
                            "server turns into a part of every query after the tool has validated it: the server did "
                            "not report it. Use the run_query tool for this query",
                            name);
                    is_set = !value->empty() && *value != "{}";
                }
                if (is_set)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "The session has the setting `{}`, which the server turns into a part of every query after the "
                        "read-only tool has validated it. Use the run_query tool for this query",
                        name);
            }
        }

        /// The isolation of an unconfirmed query is made of settings, and a setting only isolates
        /// anything on a server that knows it: `show_remote_databases_in_system_tables` and
        /// `show_data_lake_catalogs_in_system_tables` are not `IMPORTANT`, so a server that
        /// predates them ignores them silently and `system.tables` / `system.columns` go back to
        /// contacting the remote database or the data-lake catalog they enumerate.
        /// `format_display_secrets_in_show_and_select` is `IMPORTANT`, so it cannot even be sent to
        /// such a server, and a server without it renders the secrets of a table definition.
        ///
        /// So the tool refuses rather than running an unconfirmed query whose isolation the server
        /// would ignore - this is checked before the table resolution below, whose own query reads
        /// `system.tables` and would be the first one to leave this server. The confirmed
        /// `run_query` tool stays available, which is what the refusal points the model at.
        for (const auto * isolation_setting :
             {"show_remote_databases_in_system_tables", "show_data_lake_catalogs_in_system_tables"})
            if (!serverSupportsSetting(isolation_setting))
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "The read-only tool cannot keep an unconfirmed query inside this server, because the server does "
                    "not support the `{}` setting, so reading `system.tables` or `system.columns` may contact a remote "
                    "database or a data-lake catalog. Use the run_query tool for this query",
                    isolation_setting);

        if (!serverSupportsSetting("format_display_secrets_in_show_and_select") && sessionMayDisplaySecrets())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The read-only tool cannot prevent the secrets of an external-engine table from being rendered into "
                "the result the assistant is shown, because the server does not support the "
                "`format_display_secrets_in_show_and_select` setting. Use the run_query tool for this query");

        /// The static validation judges what is written in the query; the tables it only collects,
        /// because a name says nothing about what reading it does. Resolve them and check their
        /// engines - this is a round trip, so it is skipped when the query reads no tables. A
        /// `SELECT` without a `FROM` and a `SHOW` statement do read one, although they name none:
        /// `system.one` and the table of `system` behind the statement, whose row policies the
        /// server applies like those of any other table.
        checkNamedTablesForAIReadOnlyTool(
            collectNamedTablesForAIAgent(*ast), allow_schema_access, collectImplicitSourcesForAIAgent(*ast));

        /// The static validation accepts a function that the client knows as a builtin, but the
        /// server resolves the name itself, and expands a user-defined function of that name first.
        /// The server refuses to create one that shadows a builtin of its own, but a server that
        /// predates a builtin of this client can have one (`CREATE FUNCTION lengthCartesian AS s ->
        /// file(s)` on a server without `lengthCartesian`). So the server is asked whether any of
        /// the called names is a user-defined function there; a server that cannot answer fails
        /// the query.
        checkFunctionsForAIReadOnlyTool(collectFunctionNamesForAIAgent(*ast));

        /// The same for the table functions: the static validation accepts the ones the client
        /// knows to stay inside the server, and a server without the builtin of that name reads a
        /// parameterized view of that name instead.
        checkTableFunctionsForAIReadOnlyTool(collectTableFunctionNamesForAIAgent(*ast));

        /// Queries going through the confirmation prompt were already shown there.
        echoQueryForAI(query);
    }

    /// Temporarily adjust the session settings for the query of the agent.
    ///
    /// For the read-only tool the whole `Settings` object is restored on exit: the sandbox
    /// tweaks below must not leak into the session, and a validated read-only statement
    /// cannot change the session state itself. For the confirmed run_query tool nothing is
    /// saved: the query must execute exactly as if the user had typed it, so a confirmed
    /// `SET` must persist in the session (only the dialect pin below is undone).
    std::optional<Settings> saved_settings;
    if (readonly && can_change_settings)
        saved_settings.emplace(client_context->getSettingsRef());
    SCOPE_EXIT_SAFE({
        if (saved_settings)
            client_context->setSettings(*saved_settings);
    });

    /// The agent always emits ClickHouse SQL, so its queries are pinned to the ClickHouse
    /// dialect even when the session was switched to another one (`SET dialect = 'kusto'`,
    /// `'promql'`, ...) - the validation above also parsed the query as ClickHouse SQL.
    /// For run_query the pin is undone afterwards unless the confirmed query changed the
    /// dialect itself. This is tracked from its successfully applied `SET`, rather than by
    /// comparing the final value: setting the dialect to `clickhouse` is a real change too.
    ///
    /// Whether the pin is needed is decided by `internalQueriesRequireDialectPin`, which asks the
    /// server when the client cannot see its effective settings (`apply_settings_from_server = 0`,
    /// or after a `SET profile`) instead of trusting the local value, and fails when the question fails.
    /// The settings installed below have to reach the server whatever their values are.
    /// `Connection::sendQuery` does not send back a setting whose value is the one the server
    /// reported in the handshake, and after a `SET profile` the session can hold another value by
    /// now. A mask or a limit that happens to be the value of the login profile would then be left
    /// out of the query, and the value of the session would apply instead. So every setting the
    /// agent installs for its query is recorded, and named for the connection to send it anyway.
    NameSet pinned_settings;
    const auto pin_setting = [&](std::string_view name, const auto & value)
    {
        client_context->setSetting(name, value);
        pinned_settings.emplace(name);
    };

    /// Unlike an internal query, the query of the agent carries the settings of the client. So it
    /// is pinned also when only the copy of the client holds another dialect, while the session is
    /// back on ClickHouse SQL (a `SET profile` after a `SET dialect`): the pin is then the value
    /// the session already has, which the server accepts with `readonly = 1` too.
    std::optional<Field> dialect_to_restore;
    const bool session_parses_another_dialect = internalQueriesRequireDialectPin();
    const bool client_holds_another_dialect = client_context->getSettingsRef()[Setting::dialect] != Dialect::clickhouse;
    if (session_parses_another_dialect || client_holds_another_dialect)
    {
        /// Without the pin the server would parse ClickHouse SQL as another dialect, so the
        /// query is not sent at all: the model is told what stands in the way instead.
        if (session_parses_another_dialect && !can_change_settings)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The session uses a SQL dialect other than ClickHouse and `readonly = 1` does not allow changing the "
                "`dialect` setting for the query, while the queries of the assistant are ClickHouse SQL. "
                "Ask the user to run `SET dialect = 'clickhouse'`");

        if (!readonly)
            dialect_to_restore = client_context->getSettingsRef().get("dialect");
        pin_setting("dialect", String("clickhouse"));
    }
    /// This guard is the one that consumes `ai_running_query_changed_dialect`, so it is also the one
    /// that clears it: the guards run in reverse order of declaration, and a guard declared below it
    /// would clear the flag before it is read here, restoring the old dialect over a confirmed `SET`.
    SCOPE_EXIT_SAFE({
        if (dialect_to_restore && !ai_running_query_changed_dialect)
            client_context->setSetting("dialect", *dialect_to_restore);
        ai_running_query_changed_dialect = false;
    });

    /// Enforce the sandbox settings of the read-only tool. The query is unable to override
    /// them: the validation above rejects SETTINGS clauses that touch them. The limits are
    /// tighten-only, so a user with a stricter session limit keeps it.
    if (readonly && can_change_settings)
    {
        /// Format-schema settings are interpreted after AST validation. Clear every carrier of
        /// schema content and force the safe source so inherited session state cannot execute
        /// a query, write a cached schema file, or fetch the schema of `AvroConfluent` from a
        /// schema registry through a `FORMAT` clause or the `format` table function.
        pin_setting("format_schema_source", String("file"));
        pin_setting("format_schema", String{});
        pin_setting("format_schema_message_name", String{});
        pin_setting("output_format_schema", String{});
        pin_setting("format_template_resultset", String{});
        pin_setting("format_template_row", String{});
        pin_setting("format_avro_schema_registry_url", String{});

        /// The settings the server turns into a part of a `SELECT` after the validation above would
        /// add expressions and tables to the query that the validation has not seen. A `SETTINGS`
        /// clause of the query cannot set them (the validation refuses it), and the values the
        /// session holds - visible to the client or not - are reset here.
        for (const auto * name : query_construction_settings)
            pin_setting(name, String{});

        /// `SHOW CREATE TABLE` of an external-engine table renders its connection configuration,
        /// including credentials, when the user enabled `format_display_secrets_in_show_and_select`
        /// (and the server allows it). The unconfirmed read-only tool feeds its result straight to
        /// the AI provider, so the secrets are masked for it regardless of the session setting.
        /// The masking is forced without looking at the value the session has: that value is what
        /// the client may be wrong about (`apply_settings_from_server = 0` hides the settings
        /// profile of the user from it). The setting is `IMPORTANT`, so it cannot be sent to a
        /// server that predates it (`UNKNOWN_SETTING`) - such a server made the tool refuse the
        /// query above instead, so here it is only skipped for a session that cannot display
        /// secrets at all - it has nothing to mask.
        if (serverSupportsSetting("format_display_secrets_in_show_and_select"))
            pin_setting("format_display_secrets_in_show_and_select", false);

        /// `system.tables` and `system.columns` enumerate a remote (`MySQL`, `PostgreSQL`)
        /// database or a data-lake catalog when the session lets them, and enumerating one
        /// contacts it. An unconfirmed query must not leave this server, so both switches are
        /// turned off for it; they are protected settings, so the query cannot turn them back on.
        /// Neither is `IMPORTANT`, so a server that predates them ignores them.
        pin_setting("show_remote_databases_in_system_tables", false);
        pin_setting("show_data_lake_catalogs_in_system_tables", false);

        /// With `apply_mutations_on_fly` a read of a `MergeTree` table evaluates the expressions of
        /// its pending mutations, which the validation has not seen: a pending `ALTER TABLE t UPDATE
        /// e = aiEmbed(text, ...)` would send `text` to the embedding provider from an unconfirmed
        /// `SELECT e FROM t`. A settings profile can turn it on unseen, so it is turned off for the
        /// query whatever the session has; it is a protected setting, so the query cannot turn it on.
        pin_setting("apply_mutations_on_fly", false);

        /// The server logs of the query are written to the terminal as they are, and they quote the
        /// text of the query and the messages of its errors, both chosen by the model, so the query
        /// does not ask for them at all; it is a protected setting, so the query cannot ask for them
        /// itself.
        pin_setting("send_logs_level", String("none"));

        /// Parallel replicas would run the validated query on other servers than the tables were
        /// checked on (`cluster_for_parallel_replicas`), and in the custom-key modes they add a filter
        /// parsed from `parallel_replicas_custom_key` - an expression the validation has not seen -
        /// even to a read of a local `Memory` table. A settings profile can enable them unseen, so
        /// they are turned off for the query whatever the session has; the validation refuses a
        /// `SETTINGS` clause that touches them.
        pin_setting("allow_experimental_parallel_reading_from_replicas", static_cast<UInt64>(0));

        /// The distributed query plan (`make_distributed_plan`) is a separate execution engine that
        /// dispatches the tasks of the plan to the stateless workers of the cluster over the network,
        /// which disabling parallel replicas does not prevent. It is turned off the same way; the
        /// validation refuses a `SETTINGS` clause that touches it.
        pin_setting("make_distributed_plan", false);

        /// The distributed index analysis (`distributed_index_analysis`) sends the analysis of the
        /// indexes of a `MergeTree` table to the replicas of `cluster_for_parallel_replicas`, and
        /// neither of the two switches above gates it. It is turned off the same way; the
        /// validation refuses a `SETTINGS` clause that touches it.
        pin_setting("distributed_index_analysis", false);

        /// With `convert_query_to_cnf` the filters of the query are optimized with the `CHECK` and
        /// `ASSUME` constraints of the tables it reads (`optimize_using_constraints`,
        /// `optimize_substitute_columns`, `optimize_append_index`), and analyzing a constraint
        /// evaluates its scalar subqueries - stored SQL the validation has not seen, which can call
        /// anything (`ASSUME x < (SELECT generateSerialID('counter'))`). Every one of those
        /// optimizations is gated by this setting, so it is turned off for the query whatever the
        /// session has; it is a protected setting, so the query cannot turn it back on.
        pin_setting("convert_query_to_cnf", false);

        static constexpr UInt64 max_execution_time_limit = 30;
        static constexpr UInt64 max_memory_usage_limit = 10'000'000'000;

        /// The limits are compared against the effective values of the session, not against the
        /// local copy: after a `SET profile`, or with `apply_settings_from_server = 0`, the settings
        /// profile of the user sets them on the server unseen, and a local `0` read as "no limit"
        /// would send an override that loosens a stricter limit of the profile - a profile default
        /// is not a constraint, so the server would accept it. The condition under which the local
        /// copy is the effective one is the same as for `readonly` in `sessionReadonlyIfKnown`.
        /// Otherwise the server is asked, and the stricter of its answer and the local value is
        /// taken: the question does not carry the settings the client changed itself, which travel
        /// with the query and win over the profile, and being stricter than needed is harmless.
        Settings current = client_context->getSettingsRef();
        if (connection && !(current[Setting::apply_settings_from_server] && !settings_may_be_changed_by_profile))
        {
            Settings server_values;
            for (const char * name : {"max_execution_time", "max_execution_time_leaf", "max_memory_usage", "max_memory_usage_for_user"})
                if (const std::optional<String> value = serverEffectiveSettingValue(name))
                    server_values.set(name, Field(*value));

            const auto stricter = [](auto local_value, auto server_value)
            {
                if (local_value == 0)
                    return server_value;
                if (server_value == 0)
                    return local_value;
                return std::min(local_value, server_value);
            };
            current[Setting::max_execution_time] = Poco::Timespan(stricter(
                current[Setting::max_execution_time].totalMicroseconds(), server_values[Setting::max_execution_time].totalMicroseconds()));
            current[Setting::max_execution_time_leaf] = Poco::Timespan(stricter(
                current[Setting::max_execution_time_leaf].totalMicroseconds(),
                server_values[Setting::max_execution_time_leaf].totalMicroseconds()));
            current[Setting::max_memory_usage] = stricter(
                current[Setting::max_memory_usage].value, server_values[Setting::max_memory_usage].value);
            current[Setting::max_memory_usage_for_user] = stricter(
                current[Setting::max_memory_usage_for_user].value, server_values[Setting::max_memory_usage_for_user].value);
        }

        const auto tighten = [&](std::string_view name, UInt64 current_value, UInt64 limit)
        {
            if (current_value == 0 || current_value > limit)
                pin_setting(name, limit);
            else
                pin_setting(name, current_value);
        };
        /// The execution-time limits only look like whole seconds: they are `Seconds` settings
        /// backed by microseconds, and `0.5` is a value a session can legitimately hold. Compared
        /// in seconds it would round down to zero, be read as "no limit" and have the query of the
        /// agent widened to 30 seconds - the one thing this must never do is loosen a limit of the
        /// session. So the comparison is in microseconds, and only the value written is in seconds.
        const auto tighten_seconds = [&](std::string_view name, Int64 current_microseconds, UInt64 limit_seconds)
        {
            const Int64 limit_microseconds = static_cast<Int64>(limit_seconds) * 1'000'000;
            if (current_microseconds == 0 || current_microseconds > limit_microseconds)
                pin_setting(name, limit_seconds);
            else
                /// The effective value can be stricter than the local one (see above), and the local one
                /// is what the query carries, so the effective one is pinned explicitly.
                pin_setting(name, static_cast<Float64>(current_microseconds) / 1'000'000);
        };
        tighten_seconds("max_execution_time", current[Setting::max_execution_time].totalMicroseconds(), max_execution_time_limit);
        tighten_seconds(
            "max_execution_time_leaf", current[Setting::max_execution_time_leaf].totalMicroseconds(), max_execution_time_limit);
        tighten("max_memory_usage", current[Setting::max_memory_usage], max_memory_usage_limit);
        tighten("max_memory_usage_for_user", current[Setting::max_memory_usage_for_user], max_memory_usage_limit);

        /// Tag the query in the query log as one the agent ran on its own, so it is distinguishable
        /// from the queries the user typed themselves (the `read_query_log` tool filters those out).
        /// Skipped when the session may reject the tag: the query must not fail over a marker that
        /// nothing depends on once `read_query_log` is unavailable anyway. This is the one query
        /// of the agent that can reach the query log without any marker (the hidden ones carry the
        /// marked query id), so it is what takes `read_query_log` away for the rest of the session:
        /// its row cannot be told apart from the history of the user any more.
        if (aiQueryLogMarkerAllowed())
            pin_setting("log_comment", String(AI_AGENT_LOG_COMMENT));
        else
            ai_query_log_access_permanently_disabled = true;

        /// Keep a session that is already read-only as is: `readonly = 2` must not be lowered, and
        /// the server rejects any change of `readonly` in read-only mode anyway. The effective
        /// value is used, not the one in the client context: the server may have applied a profile
        /// the client does not see.
        if (aiSessionReadonly() == 0)
            pin_setting("readonly", static_cast<UInt64>(1));
    }

    /// The result of a confirmed query reaches the model as well: it is recorded into the
    /// recent-query context (`QueryContextBuffer`) and shown to the model as the outcome of the
    /// tool call. So a confirmed `SHOW CREATE TABLE` of an external-engine table would forward the
    /// credentials of its connection configuration to the AI provider in a session that displays
    /// them - the very thing the masking of the unconfirmed paths is there to prevent. The query of
    /// the agent is therefore masked whether it is confirmed or not, and the user sees the masked
    /// definition too: the confirmation is about running the query, not about publishing its
    /// secrets. Rendering the real definition stays an ordinary query the user types themselves.
    ///
    /// The pin is installed for every confirmed query, not only for a session whose effective value
    /// displays secrets: `checkAIQuery` refuses a query that changes the setting itself, and what is
    /// left - a `SET profile` or a `SET compatibility` inside the confirmed query - changes the
    /// session on the server without reaching the client context, so the explicitly pinned value
    /// keeps travelling with every statement and wins over it. Where the pin cannot be installed at
    /// all - `readonly = 1`, or a server that predates the setting - a session that may display
    /// secrets makes the tool refuse instead, exactly like the read-only tool above.
    bool restore_display_secrets = false;
    bool display_secrets_was_set_by_client = false;
    Field display_secrets_to_restore;
    if (!readonly)
    {
        if (!can_change_settings || !serverSupportsSetting("format_display_secrets_in_show_and_select"))
        {
            if (sessionMayDisplaySecrets())
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "The session displays the secrets of a table definition and the assistant cannot turn that off for "
                    "the query it is shown the result of ({}). Ask the user to run this query themselves.",
                    can_change_settings ? "the server does not support the `format_display_secrets_in_show_and_select` "
                                          "setting"
                                        : "`readonly = 1` does not allow changing settings");
        }
        else
        {
            const Settings & current = client_context->getSettingsRef();
            display_secrets_was_set_by_client = current.isChanged("format_display_secrets_in_show_and_select");
            if (display_secrets_was_set_by_client)
                display_secrets_to_restore = current.get("format_display_secrets_in_show_and_select");
            restore_display_secrets = true;
            pin_setting("format_display_secrets_in_show_and_select", false);
        }
    }
    SCOPE_EXIT_SAFE({
        if (!restore_display_secrets)
            return;
        if (display_secrets_was_set_by_client)
            client_context->setSetting("format_display_secrets_in_show_and_select", display_secrets_to_restore);
        else
        {
            /// The client did not hold the setting at all before the query - give it back exactly
            /// that, instead of pinning the value of the mask: an override left behind would apply
            /// to the queries the user types themselves and hide the secrets they asked to see.
            Settings settings_without_pin = client_context->getSettingsRef();
            settings_without_pin.setDefaultValue("format_display_secrets_in_show_and_select");
            client_context->setSettings(settings_without_pin);
        }
    });

    /// Put the query into the history of the line editor, like a query the user typed: it was
    /// displayed as one, and the user may want to recall it with the history navigation to rerun
    /// it or to edit it into a query of their own. Done before running it, so an interrupted or
    /// failed query can be picked up and fixed as well.
    if (ai_line_reader)
        ai_line_reader->addQueryToHistory(query);

    const UInt64 seqno_before = ai_query_context->latestSeqno();

    settings_pinned_for_running_query = std::move(pinned_settings);
    SCOPE_EXIT({ settings_pinned_for_running_query.clear(); });

    ai_running_query_changed_dialect = false;
    ai_running_query = true;
    ai_running_unconfirmed_query = readonly;
    /// The query is displayed exactly once, by `echoQueryForAI` (in the read-only branch above,
    /// or in the confirmation prompt for `run_query`). Suppress the echo of `executeMultiQuery`
    /// (on by default in interactive mode) so it is not shown twice.
    const bool saved_echo_queries = echo_queries;
    echo_queries = false;
    SCOPE_EXIT({
        ai_running_query = false;
        ai_running_unconfirmed_query = false;
        echo_queries = saved_echo_queries;
    });

    try
    {
        executeMultiQuery(query);
    }
    catch (...)
    {
        /// Server-side errors are reported through the normal path; what reaches here are
        /// client-side errors. Record the outcome for the model and restore the connection,
        /// like the interactive loop does after a client-side exception: only an error of a query
        /// whose exchange with the server has actually started can desynchronize the protocol, and
        /// resynchronizing a connection that is in sync would only risk losing the session state.
        ///
        /// The query and the message go back to the model as the result of the tool, so they are
        /// masked like the ones `recordErrorForAIContext` records: a statement with secret parts
        /// (credentials of an external engine, a presigned URL) is shown formatted for logging,
        /// and the error, which may quote them, is reduced to its code.
        const String message = getCurrentExceptionMessage(false);
        const int code = getCurrentExceptionCode();
        ASTPtr statement_with_secrets;
        std::vector<String> masked_statements;
        parseAIQueryStatements(query, [&](const IAST & ast)
        {
            if (!statement_with_secrets && ast.hasSecretParts())
                statement_with_secrets = ast.clone();
            masked_statements.push_back(ast.formatForLogging());
        });
        if (statement_with_secrets)
            ai_query_context->recordError(
                boost::algorithm::join(masked_statements, ";\n"),
                errorMessageForAIContext(message, code, statement_with_secrets),
                /*from_ai=*/ true);
        else
            ai_query_context->recordError(
                queryTextForAIContext(query, nullptr), errorMessageForAIContext(message, code, nullptr), /*from_ai=*/ true);
        if (connection && connection_needs_resynchronization)
            resynchronizeConnectionAfterError();
    }

    /// The query is over, however it has ended: an entry that an exception of the client has left
    /// open is not for the outcome of the next query of the agent.
    ai_query_context->closeEntry();

    String summary = ai_query_context->format(seqno_before, /*skip_ai_initiated=*/ false);
    if (summary.empty())
        summary = "The query finished, but no outcome was recorded.";
    return summary;
}

std::optional<String> ClientBase::parseAIQueryStatements(const String & query, const std::function<void(const IAST &)> & on_statement)
{
    /// Parse with `ParserQuery` directly (the ClickHouse SQL parser), so the parse matches the
    /// dialect the agent's queries are executed under (pinned to ClickHouse in `runQueryForAI`),
    /// regardless of the session dialect. `allow_multi_statements` lets `run_query` contain
    /// several statements; each is parsed in turn.
    const Settings & settings = client_context->getSettingsRef();
    const auto max_parser_depth = static_cast<unsigned>(settings[Setting::max_parser_depth]);
    const auto max_parser_backtracks = static_cast<unsigned>(settings[Setting::max_parser_backtracks]);
    const char * pos = query.data();
    const char * const end = pos + query.size();

    try
    {
        while (pos < end)
        {
            /// Skip whitespace and statement separators between statements.
            while (pos < end && (isWhitespaceASCII(*pos) || *pos == ';'))
                ++pos;
            if (pos >= end)
                break;

            /// If only comments remain, there is nothing more to parse (the parser expects a
            /// query and would otherwise report a false syntax error on a trailing comment).
            Tokens tokens(pos, end);
            IParser::Pos token_iterator(tokens, max_parser_depth, max_parser_backtracks);
            if (!token_iterator.isValid())
                break;

            const char * const before = pos;
            ParserQuery parser(end, settings[Setting::allow_settings_after_format_in_insert], settings[Setting::implicit_select]);
            ASTPtr ast = parseQueryAndMovePosition(
                parser, pos, end, "", /*allow_multi_statements=*/ true,
                settings[Setting::max_query_size], max_parser_depth, max_parser_backtracks);

            if (!ast || pos == before)
                break;

            on_statement(*ast);

            /// An INSERT with inline data (also under `EXPLAIN`): the data that follows the statement
            /// is not SQL. Skip it up to the boundary that `analyzeMultiQueryText` finds when the
            /// query is executed, so the statements after the data are seen too.
            const auto * insert = ast->as<ASTInsertQuery>();
            if (const auto * explain = ast->as<ASTExplainQuery>(); !insert && explain && explain->getExplainedQuery())
                insert = explain->getExplainedQuery()->as<ASTInsertQuery>();
            if (insert && insert->data)
                pos = findEndOfInlineInsertData(*insert, end);
        }
    }
    catch (const Exception & e)
    {
        return e.message();
    }

    return std::nullopt;
}

AIQueryRunDecision ClientBase::checkAIQuery(const String & query)
{
    const UInt64 readonly = aiSessionReadonly();

    /// Whether the session would accept every statement of the query.
    bool accepted_by_session = true;

    /// Whether a statement of the query turns the display of secrets on (or resets it to the
    /// default of the server, which may display them).
    bool changes_secret_display = false;

    const std::optional<String> syntax_error = parseAIQueryStatements(query, [&](const IAST & ast)
    {
        if (changesSecretDisplayForAIAgent(ast))
            changes_secret_display = true;

        /// `USE`, `SET ROLE` and transaction control change only the state of the session and
        /// need no privilege that `readonly` takes away, so the server accepts them at any level.
        if (readonly != 0 && isSessionStateStatementForAISession(ast))
            return;

        if (readonly == 1)
        {
            /// Nothing but reads, and not a single setting change - neither a `SET` statement nor
            /// a SETTINGS clause, which the server rejects the whole query for.
            if (!isReadOnlyStatementForAISession(ast) || changesSettingsForAIAgent(ast))
                accepted_by_session = false;
        }
        else if (readonly >= 2)
        {
            /// Reads, setting changes and session state changes, but no writes.
            if (!isReadOnlyStatementForAISession(ast) && !ast.as<ASTSetQuery>())
                accepted_by_session = false;
        }

    });

    AIQueryRunDecision decision;

    /// A malformed query is reported back for correction instead of bothering the user with a
    /// confirmation for a query that cannot run.
    if (syntax_error)
    {
        decision.refusal = "The query has a syntax error and was not run: " + *syntax_error;
        return decision;
    }

    /// The client pins `format_display_secrets_in_show_and_select = 0` for every query it runs on
    /// behalf of the agent, because the result of a confirmed query is summarized back to the model
    /// through `QueryContextBuffer` as well. The pin is a value of the client context, and a `SET`
    /// of the query is applied to that same context once the statement has run - so a query made of
    /// `SET format_display_secrets_in_show_and_select = 1; SHOW CREATE TABLE ...` would run its
    /// second statement unmasked. It is refused instead: a user who wants to see the real definition
    /// types the query themselves, where it is not forwarded to the provider by the assistant.
    if (changes_secret_display)
    {
        decision.refusal =
            "The query changes the `format_display_secrets_in_show_and_select` setting, and the assistant runs every "
            "query with the display of secrets turned off, because it is shown the result. It was not run and the user "
            "was not asked. Remove the setting change; if the user wants to see the credentials of a table definition, "
            "tell them to run the query themselves.";
        return decision;
    }

    if (readonly != 0 && !accepted_by_session)
    {
        decision.refusal = fmt::format(
            "The session is read-only (the `readonly` setting is {}), so the server would reject this query: {}. "
            "It was not run and the user was not asked. Tell them that their session does not allow it.",
            readonly,
            readonly == 1 ? "it accepts only read-only queries and session state changes (`USE`, `SET ROLE`), and no setting changes"
                          : "it accepts only read-only queries, setting changes and session state changes (`USE`, `SET ROLE`)");
        return decision;
    }

    return decision;
}

UInt64 ClientBase::aiSessionReadonly()
{
    /// The agent never asks while the question about `readonly` is in flight: that question is an
    /// internal query that carries no marker of the agent and no isolation settings.
    const std::optional<UInt64> readonly = sessionReadonlyIfKnown();
    if (!readonly.has_value())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The effective `readonly` of the session is needed while it is being asked");
    return *readonly;
}

bool ClientBase::aiQueryLogMarkerAllowed()
{
    /// The marker is a `log_comment` setting change, so it takes a session that accepts changing
    /// settings. Once the agent has run a visible query unmarked (see `runQueryForAI`), its row
    /// cannot be told apart from the history of the user any more, so the capability does not
    /// come back when the session starts accepting the marker again. Merely asking - e.g. while
    /// refreshing the tool set before a turn - takes nothing away for good.
    if (ai_query_log_access_permanently_disabled || aiSessionReadonly() == 1)
        return false;

    /// `readonly` is not the only way a session can reject the marker: a settings profile can make
    /// `log_comment` alone `const` and leave everything else writable. Attaching the marker then
    /// fails every query of the agent - a schema probe, a documentation lookup, a read-only query -
    /// over a tag that nothing depends on once `read_query_log` is gone with it. So the marker gets
    /// a capability of its own, and the server is asked what it is instead of it being inferred
    /// from `readonly`. The answer belongs to the settings profile of the user, so it is asked
    /// once; the one thing that can replace that profile unseen - a `SET profile` - disables the
    /// marker for good anyway. The question is an internal query of the agent like any other, so
    /// it runs under a marked query id: it is the `log_comment` marker it cannot carry, not the
    /// one `read_query_log` needs to keep it out of the history of the user.
    if (!ai_query_log_marker_writable.has_value())
    {
        /// Without a server there is no query log to mark, and nothing to ask. The question is
        /// left unanswered rather than answered wrongly, so it is asked again once connected.
        if (!connection)
            return false;

        /// Asking can fail for reasons that say nothing about the answer: the session may limit
        /// the execution time of its queries to less than this one takes as the first query of a
        /// cold server, the user may cancel, the connection may break. The marker is optional and
        /// the agent is not, so such a failure must not end the turn - and it would, because the
        /// question is asked from `refreshToolSet`, which is the first thing every turn does.
        /// It is answered with a no instead, which is the fail-closed answer: the marker is
        /// dropped and `read_query_log` goes with it, and nothing else changes. Reported once,
        /// because a tool that is silently missing looks like a model that chose not to use it.
        /// Every internal query of the agent asks whether the marker may be attached before
        /// attaching it, and this one is such a query, so it has to be told not to ask.
        ai_query_log_marker_probe_in_progress = true;
        SCOPE_EXIT(ai_query_log_marker_probe_in_progress = false);

        try
        {
            const Block probe = materializeBlock(fetchInternalQueryResult(
                "SELECT readonly FROM system.settings WHERE name = 'log_comment'", {}, /*from_ai_agent=*/ true));
            /// An answer that is not a plain "the current user can change it" is taken for a no: the
            /// marker is optional, and offering `read_query_log` on top of a guess would report the
            /// activity of the agent itself back as the history of the user.
            ai_query_log_marker_writable
                = probe.rows() == 1 && probe.columns() == 1 && probe.getByPosition(0).column->getUInt(0) == 0;
        }
        catch (...)
        {
            ai_query_log_marker_writable = false;
            error_stream << "The AI agent cannot check whether it may tag its queries in the query log, so the "
                            "query-log tool is unavailable in this session: "
                         << getCurrentExceptionMessage(false) << "\n" << flush;
        }
    }

    return *ai_query_log_marker_writable;
}

String ClientBase::aiSessionRestrictions()
{
    String restrictions;
    if (const UInt64 readonly = aiSessionReadonly(); readonly != 0)
        restrictions = readonly == 1 ? AIPrompts::SESSION_READONLY_NOTE : AIPrompts::SESSION_READ_ONLY_QUERIES_NOTE;

    if (ai_run_queries_without_asking)
    {
        if (!restrictions.empty())
            restrictions += "\n\n";
        restrictions += AIPrompts::SESSION_RUNS_WITHOUT_ASKING_NOTE;
    }

    return restrictions;
}

void ClientBase::checkFunctionsForAIReadOnlyTool(const Strings & functions)
{
    if (functions.empty())
        return;

    Strings name_literals;
    name_literals.reserve(functions.size());
    for (const auto & name : functions)
        name_literals.push_back(quoteString(name));

    /// A user-defined function is any function whose origin is not `System`: a SQL one, which
    /// the server expands into its stored expression, or an executable one, which runs a program.
    const String query = fmt::format(
        "SELECT name FROM system.functions WHERE name IN ({}) AND origin != 'System'",
        fmt::join(name_literals, ", "));

    const Block result = materializeBlock(fetchInternalQueryResult(query, {}, /*from_ai_agent=*/ true));
    if (result.rows() == 0)
        return;
    if (result.columns() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected result of the function resolution query of the AI agent");

    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "The function `{}` is a user-defined function on the server, although the client knows a builtin of that "
        "name, so what it does cannot be verified before execution. Use the run_query tool for this query",
        result.getByPosition(0).column->getDataAt(0));
}

void ClientBase::checkTableFunctionsForAIReadOnlyTool(const Strings & table_functions)
{
    if (table_functions.empty())
        return;

    Strings name_literals;
    name_literals.reserve(table_functions.size());
    for (const auto & name : table_functions)
        name_literals.push_back(quoteString(name));

    const String query = fmt::format("SELECT name FROM system.table_functions WHERE name IN ({})", fmt::join(name_literals, ", "));

    const Block result = materializeBlock(fetchInternalQueryResult(query, {}, /*from_ai_agent=*/ true));
    NameSet known;
    if (result.rows() != 0)
    {
        if (result.columns() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected result of the table function resolution query of the AI agent");
        const auto & column = *result.getByPosition(0).column;
        for (size_t row = 0; row < column.size(); ++row)
            known.emplace(column.getDataAt(row));
    }

    for (const auto & name : table_functions)
        if (!known.contains(name))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The table function `{}` is not a table function of the connected server, although the client knows a "
                "builtin of that name. The server can resolve the name to something else (a parameterized view), so what "
                "it reads cannot be verified before execution. Use the run_query tool for this query",
                name);
}

void ClientBase::checkNamedTablesForAIReadOnlyTool(
    const std::vector<AIQueryTableReference> & tables,
    bool allow_schema_access,
    const std::vector<AIQueryTableReference> & implicit_sources)
{
    if (tables.empty() && implicit_sources.empty())
        return;

    /// What this check is, and is not. It keeps the model from choosing, on its own, a query that
    /// reaches further than the data of this server. It is done on the client before the query is
    /// sent, so it is not bound to the metadata the server resolves at execution: another session
    /// that swaps a table or changes a stored expression in between is not caught. It also takes
    /// the answer of the catalog tables at face value: a row policy on `system.tables`,
    /// `system.columns`, `system.databases` or `system.row_policies` themselves can hide a row
    /// from it, and is evaluated by this lookup like by any other read of those tables (a
    /// `SHOW TABLES` that the user types is one). Closing either needs enforcement by the
    /// server while it executes the query, which does not exist; a confirmation would not do it,
    /// because it shows the text of the query and not what its names resolve to. Both need a
    /// party that can already alter the objects of the user or manage access, and both are
    /// stated in the documentation of the client as the residual risk.
    ///
    /// One more thing is not in the hands of this check: an `Alias` table. The server resolves
    /// the target of an alias whenever a catalog table describes it - `system.tables` does it for
    /// every row of an alias, to tell whether its target is granted, and `system.columns` to list
    /// its columns - so this lookup cannot learn that a table is an alias without the server
    /// opening its target. For an alias that points into a database of an external system
    /// (`PostgreSQL`, ...) that is a request for the definition of a table there. The settings
    /// that keep `system.tables` from enumerating a remote database do not cover an alias in a
    /// local one; that is for the catalog tables of the server to do
    /// (https://github.com/ClickHouse/ClickHouse/issues/134368), and until they do it is stated in
    /// the documentation next to the exception of the schema tools: a definition is fetched, no
    /// data is read.

    /// Ask the server what these names are. `system.tables` only narrows its enumeration by
    /// `database = ...` and `name = ...`, so each table is looked up by a branch of its own
    /// rather than by an `IN` list over all of them: an `IN` would make the server walk every
    /// table of the databases involved, which on a server with many tables is the whole cost of
    /// this check.
    ///
    /// An unqualified name needs two branches. The current database is resolved by the server -
    /// only it knows what a `USE` left behind - and the empty database is how `system.tables`
    /// reports the temporary tables of the session, which an unqualified name resolves to first.
    Strings branches;
    Strings database_expressions;
    NameSet seen_databases;
    NameSet seen_lookups;

    auto add_branch = [&](String branch)
    {
        if (seen_lookups.emplace(branch).second)
            branches.push_back(std::move(branch));
    };

    auto add_lookup = [&](const String & database_expression, const String & name_literal)
    {
        add_branch(fmt::format(
            "SELECT 'table' AS kind, database AS db, name AS tbl, engine AS eng "
            "FROM system.tables WHERE database = {} AND name = {}",
            database_expression,
            name_literal));

        /// The expressions the server evaluates when the table is read, although the query does not
        /// write them: an `ALIAS` column is expanded into its expression, and a `DEFAULT` or
        /// `MATERIALIZED` one is computed for the parts that predate the column.
        add_branch(fmt::format(
            "SELECT 'expression', database, table, default_expression "
            "FROM system.columns WHERE database = {} AND table = {} AND default_expression != ''",
            database_expression,
            name_literal));
    };

    /// The filters of the row policies, which the server adds to the query. A temporary table has
    /// none. Every policy of the table is checked, not only those of the current user: which ones
    /// apply is resolved by the server. Reading `system.row_policies` needs the `SHOW ROW POLICIES`
    /// grant; without it the check fails, and the query has to go through the confirmed tool.
    auto add_row_policy_lookup = [&](const String & database_expression, const String & name_literal)
    {
        add_branch(fmt::format(
            "SELECT 'policy', database, table, assumeNotNull(select_filter) "
            "FROM system.row_policies WHERE database IN ({}, '') AND table IN ({}, '') AND select_filter IS NOT NULL",
            database_expression,
            name_literal));
    };

    for (const auto & table : tables)
    {
        const String database_expression = table.database.empty() ? "currentDatabase()" : quoteString(table.database);

        /// A reference with no table names the database itself (`SHOW TABLES FROM db`): only its
        /// engine is there to look up.
        if (!table.table.empty())
        {
            const String name_literal = quoteString(table.table);
            add_lookup(database_expression, name_literal);
            if (table.database.empty())
                add_lookup("''", name_literal);
            /// The predefined tables of the server-owned databases are judged by name, but the
            /// server still applies the row policies of these real tables, and a policy filter can
            /// call any function, so their policies are looked up like those of any other table.
            add_row_policy_lookup(database_expression, name_literal);
        }

        if (seen_databases.emplace(table.database).second)
            database_expressions.push_back(database_expression);
    }

    /// A `SELECT` without a `FROM` (`SELECT 1`, a scalar subquery `(SELECT 1)`) is read from
    /// `system.one`, and a `SHOW` statement from a table of `system` (`SHOW ENGINES` from
    /// `system.table_engines`), which the query does not name. Nothing about these tables is in
    /// question, but the server applies their row policies to the read, so the policies are
    /// looked up like those of a table that was named.
    for (const auto & source : implicit_sources)
        add_row_policy_lookup(quoteString(source.database), quoteString(source.table));

    if (!database_expressions.empty())
        branches.push_back(fmt::format(
            "SELECT 'database', name, '', engine FROM system.databases WHERE name IN ({})",
            fmt::join(database_expressions, ", ")));
    /// The current database takes a `SELECT` of one row. It is given a `FROM` - a subquery that
    /// always returns one row, over a table this lookup reads anyway - because without one the
    /// server would read it from `system.one`, and evaluate the row policies of that table while
    /// answering the very question whether they may be evaluated.
    branches.emplace_back("SELECT 'current', currentDatabase(), '', '' FROM (SELECT count() FROM system.databases)");

    const String query = fmt::to_string(fmt::join(branches, " UNION ALL "));

    const Block result = materializeBlock(fetchInternalQueryResult(query, {}, /*from_ai_agent=*/ true));
    if (result.columns() < 4)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected result of the table resolution query of the AI agent");

    const auto & kind_column = *result.getByPosition(0).column;
    const auto & database_column = *result.getByPosition(1).column;
    const auto & table_column = *result.getByPosition(2).column;
    const auto & engine_column = *result.getByPosition(3).column;

    String current_database;
    std::map<std::pair<String, String>, String> table_engines;
    std::map<String, String> database_engines;
    std::multimap<std::pair<String, String>, String> column_expressions;
    std::vector<std::tuple<String, String, String>> row_policy_filters;
    for (size_t row = 0; row < result.rows(); ++row)
    {
        const std::string_view kind = kind_column.getDataAt(row);
        String database = String(database_column.getDataAt(row));
        if (kind == "current")
            current_database = std::move(database);
        else if (kind == "database")
            database_engines.emplace(std::move(database), String(engine_column.getDataAt(row)));
        else if (kind == "expression")
            column_expressions.emplace(
                std::pair{std::move(database), String(table_column.getDataAt(row))},
                String(engine_column.getDataAt(row)));
        else if (kind == "policy")
            row_policy_filters.emplace_back(
                std::move(database), String(table_column.getDataAt(row)), String(engine_column.getDataAt(row)));
        else
            table_engines.emplace(
                std::pair{std::move(database), String(table_column.getDataAt(row))},
                String(engine_column.getDataAt(row)));
    }

    /// The table is read through an allowed engine; what is left is what the server evaluates for
    /// the read without the query writing it. The functions these expressions call are resolved by
    /// the server like those of the query, so they are collected for the same check of
    /// `checkFunctionsForAIReadOnlyTool`.
    std::set<String> stored_expression_functions;
    std::set<String> stored_expression_table_functions;
    const auto collect_names = [&](AIStoredExpressionNames names)
    {
        for (auto & function : names.functions)
            stored_expression_functions.insert(std::move(function));
        for (auto & table_function : names.table_functions)
            stored_expression_table_functions.insert(std::move(table_function));
    };
    const auto check_stored_expressions = [&](const String & database, const String & table, std::string_view how_it_is_read = {})
    {
        const auto [begin, end] = column_expressions.equal_range({database, table});
        for (auto it = begin; it != end; ++it)
            collect_names(validateStoredExpressionForAIAgent(
                it->second, fmt::format("a column expression of the table `{}.{}`", database, table), allow_schema_access));

        for (const auto & [policy_database, policy_table, filter] : row_policy_filters)
            if ((policy_database.empty() || policy_database == database) && (policy_table.empty() || policy_table == table))
                collect_names(validateStoredExpressionForAIAgent(
                    filter,
                    fmt::format("the filter of a row policy of the table `{}.{}`{}", database, table, how_it_is_read),
                    allow_schema_access));
    };

    for (const auto & source : implicit_sources)
        check_stored_expressions(source.database, source.table, " (which the query reads without naming it)");

    for (const auto & reference : tables)
    {
        String database = reference.database;
        if (database.empty())
        {
            /// A temporary table shadows a table of the current database, and has no database
            /// of its own to check. A reference naming only a database has no temporary form.
            if (auto it = reference.table.empty() ? table_engines.end() : table_engines.find({"", reference.table});
                it != table_engines.end())
            {
                if (!isAllowedTableEngineForAIAgent(it->second))
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "The temporary table `{}` has the `{}` engine, which does not just hold data of this "
                        "server, so it is not allowed for the read-only tool. Use the run_query tool for this query",
                        reference.table,
                        it->second);
                check_stored_expressions("", reference.table);

                /// Most statements resolve an unqualified name to the temporary table first, but not
                /// all: `SHOW CREATE VIEW`, `EXISTS TABLE` and `EXISTS VIEW` resolve it to a table of
                /// the current database. Which of the two the statement reads is not known here, so
                /// the table of the current database is checked as well, when there is one.
            }
            database = current_database;
        }

        /// The tables the server defines in `system` are judged by name, because their engines are
        /// one per table (`SystemTables`, `SystemNumbers`, ...). The server-owned databases can also
        /// hold objects that a user created there (`CREATE VIEW system.v AS ...`), and those are
        /// checked below like a table of any other database, in addition to the check by name. The
        /// views of `information_schema` are among them: a user can replace one under its predefined
        /// name (`CREATE OR REPLACE VIEW`), so they are refused like any other view.
        if (isServerOwnedDatabaseForAIAgent(database))
        {
            /// The server-owned databases list all of their tables in `system.tables`, so an
            /// unqualified name without a row there is not one of their tables: it is a CTE of the
            /// query or a column on the right-hand side of an `IN` (`USE system` followed by
            /// `WITH c AS (...) SELECT * FROM c`). A CTE that shadows a real table of the database
            /// is still judged as that table: which of the two a name means is not known here.
            if (reference.database.empty() && !reference.table.empty() && !table_engines.contains({database, reference.table}))
                continue;

            /// The static check of `validateReadOnlyQueryForAIAgent` only sees the database written
            /// in the query; an unqualified name reaches a server-owned database through the current
            /// database (e.g. after a confirmed `USE system`), which is only known here.
            if (!allow_schema_access)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Schema access is disabled for the read-only tool. Use the run_query tool for this query");

            if (!reference.table.empty() && !isAllowedServerOwnedTableForAIAgent(database, reference.table))
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "The table `{}.{}` is not allowed for the read-only tool: it reads state outside of this server "
                    "(Keeper or object storage), or it holds the texts of queries or errors, the definitions of "
                    "databases or of server-wide objects, access metadata, or the internals of the server process. "
                    "Use the run_query tool for this query",
                    database,
                    reference.table);

            const auto table_it = reference.table.empty() ? table_engines.end() : table_engines.find({database, reference.table});
            if (table_it == table_engines.end())
                continue;
            if (isPredefinedServerOwnedTableForAIAgent(database, reference.table, table_it->second))
            {
                /// Its engine is judged by name, but its row policies are evaluated by the server
                /// on every read like those of any other table.
                check_stored_expressions(database, reference.table);
                continue;
            }
        }

        const auto database_it = database_engines.find(database);
        if (database_it == database_engines.end())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The database `{}` was not found in `system.databases`, so it could not be checked. "
                "Use the run_query tool for this query",
                database);
        else if (!isAllowedDatabaseEngineForAIAgent(database_it->second))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The database `{}` has the `{}` engine, so its tables are backed by an external catalog rather "
                "than by this server. It is not allowed for the read-only tool; use the run_query tool for this "
                "query",
                database,
                database_it->second);

        /// The reference names the database only; its engine is what was to be checked.
        if (reference.table.empty())
            continue;

        const auto table_it = table_engines.find({database, reference.table});
        if (table_it == table_engines.end())
        {
            /// Not a table of this database: a CTE of the query, a column on the right-hand side
            /// of an `IN`, or a name that does not exist - in which case the server says so. The
            /// database engine was checked above, so a database that lists all of its tables is
            /// what makes this a safe conclusion rather than a guess.
            continue;
        }

        if (!isAllowedTableEngineForAIAgent(table_it->second))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The table `{}.{}` has the `{}` engine, which does not just hold data of this server: reading it "
                "can execute a stored definition or reach another server or an external system. It is not allowed "
                "for the read-only tool; use the run_query tool for this query",
                database,
                reference.table,
                table_it->second);

        check_stored_expressions(database, reference.table);
    }

    checkFunctionsForAIReadOnlyTool(Strings(stored_expression_functions.begin(), stored_expression_functions.end()));
    checkTableFunctionsForAIReadOnlyTool(
        Strings(stored_expression_table_functions.begin(), stored_expression_table_functions.end()));
}

String ClientBase::queryTextForAIContext(std::string_view query, const ASTPtr & parsed_query)
{
    /// `formatForLogging` hides the secret parts and then applies `wipeSensitiveDataAndCutToLength`.
    /// The inline data of an INSERT is outside the AST, so its secrets can't be hidden: it is left out,
    /// as in `queryTextForErrorMessage`.
    if (parsed_query && (parsed_query->hasSecretParts() || getInsertData(parsed_query)))
        return parsed_query->formatForLogging();
    return wipeSensitiveDataAndCutToLength(String(query), /*max_length=*/ 0, /*wipe_sensitive=*/ true);
}

String ClientBase::errorMessageForAIContext(const String & message, int code, const ASTPtr & parsed_query)
{
    /// An error message can quote the query it is about - a syntax error shows the text around its
    /// position, an error of a table engine its arguments - and those are exactly the secret parts
    /// `queryTextForAIContext` hides. They cannot be told apart in the message, so it is not recorded
    /// at all when the query has any: the model gets the code of the error and its name.
    if (parsed_query && parsed_query->hasSecretParts())
        return fmt::format(
            "Code: {}. ({}) The text of the error is not shown, because the query has secret parts it may quote.",
            code,
            ErrorCodes::getName(code));
    return wipeSensitiveDataAndCutToLength(message, /*max_length=*/ 0, /*wipe_sensitive=*/ true);
}

void ClientBase::recordErrorForAIContext(std::string_view query_or_input, const ASTPtr & parsed_query)
{
    if (!is_interactive || !ai_query_context)
        return;

    /// The message of an exception of the server carries the stack trace of the server when it has
    /// sent one. It is recorded as it is shown to the user: without the stack trace, unless the
    /// client was asked for it. Otherwise the stack trace would take the place of the message in
    /// what is kept of an error.
    String message;
    if (server_exception)
        message = errorMessageForAIContext(
            getExceptionMessage(*server_exception, print_stack_trace, /*check_embedded_stacktrace=*/ true),
            server_exception->code(),
            parsed_query);
    else if (client_exception)
        message = errorMessageForAIContext(getExceptionMessage(*client_exception, false), client_exception->code(), parsed_query);
    else
        return;

    /// A query that failed before an entry was opened (e.g. it could not be parsed) is recorded
    /// standalone; it must keep the AI-initiated flag, so a failed query of the agent is not
    /// replayed into the conversation as if the user had typed it.
    ai_query_context->recordError(queryTextForAIContext(query_or_input, parsed_query), message, /*from_ai=*/ ai_running_query);

    /// The query is over, and its entry is complete.
    ai_query_context->closeEntry();
}

void ClientBase::sanitizeErrorOfUnconfirmedAIQuery()
{
    if (!ai_running_unconfirmed_query)
        return;

    /// The message cannot be changed in place, so an exception with the sanitized message replaces
    /// the original one; a server stack trace is a part of the message, so it is kept.
    for (auto * exception : {&server_exception, &client_exception})
    {
        if (!*exception)
            continue;
        const std::string & message = (*exception)->message();
        std::string safe_message = AIAgentDisplay::sanitizeForTerminal(message);
        if (safe_message != message)
            *exception = std::make_unique<Exception>(Exception::createDeprecated(
                safe_message, (*exception)->code(), (*exception)->isRemoteException()));
    }
}

namespace
{

/// The secret parts of a query that was not parsed are hidden for the context of the AI agent by
/// `hideSecretsInUnparsedQuery`. They cannot be found the way `formatForLogging` finds them (the
/// credentials of an external engine or of a user, a presigned URL), but they are written as string
/// literals, so every string literal is hidden. The structure of the query, where the syntax error
/// is, survives.
///
/// What is not a string literal is mostly kept, and this is a deliberate limit rather than a guarantee:
/// a few engines (`MySQL`, ...) also accept a credential written as a name, bare or quoted, and
/// such a name stays in the text. Without a parsed query a name cannot be told from a mistyped
/// keyword (`ELECT`), so hiding every name hides the syntax error as well - the very thing the
/// user asks the agent about. The documentation of the client says so.
///
/// Other dialects quote their string literals with double quotes
/// (KQL, PromQL, the JSON of `clickhouse_json`) or with backticks (LogsQL), which are names in SQL,
/// so those are hidden as well for them.

/// Whether a token that the SQL lexer takes for a quoted name can be a string literal in the
/// dialect. Only the SQL dialects - `clickhouse` and `trino` - quote names and only names with
/// double quotes and backticks; for every other dialect (`polyglot` included, whose source
/// dialect can quote strings with double quotes) such a token is treated as a string literal.
bool dialectCanQuoteStringsAsNames(Dialect dialect)
{
    return dialect != Dialect::clickhouse && dialect != Dialect::trino;
}

}

void ClientBase::recordParseErrorForAIContext(std::string_view query, const String & message)
{
    if (!is_interactive || !ai_query_context)
        return;

    /// The query is in the dialect of the session, which is not necessarily SQL.
    const bool hide_quoted_identifiers = dialectCanQuoteStringsAsNames(client_context->getSettingsRef()[Setting::dialect]);
    bool hidden_parts = false;
    const String masked_query = hideSecretsInUnparsedQuery(query, hide_quoted_identifiers, &hidden_parts);

    /// The message of a parse error quotes the text around the position of the error, literals
    /// included, so it is not recorded when any were hidden. Otherwise it is formatted for the
    /// terminal (it highlights the position of the error), but the recorded text goes into the
    /// prompt of a model, where the escape sequences are noise.
    String masked_message = hidden_parts
        ? String("The query could not be parsed. The text of the error is not shown, because it can quote the string literals of the query, which are hidden.")
        : stripTerminalEscapeSequences(message);

    ai_query_context->recordError(
        wipeSensitiveDataAndCutToLength(masked_query, /*max_length=*/ 0, /*wipe_sensitive=*/ true),
        wipeSensitiveDataAndCutToLength(masked_message, /*max_length=*/ 0, /*wipe_sensitive=*/ true),
        /*from_ai=*/ ai_running_query);
}

void ClientBase::recordUnparsedErrorForAIContext(std::string_view input, const Exception & e)
{
    if (!is_interactive || !ai_query_context)
        return;

    /// The input is in the dialect of the session, which is not necessarily SQL: a KQL query that
    /// fails to parse is thrown from `parseKQLQuery`, and KQL quotes its string literals with
    /// double quotes.
    const bool hide_quoted_identifiers = dialectCanQuoteStringsAsNames(client_context->getSettingsRef()[Setting::dialect]);
    bool hidden_parts = false;
    const String masked_input = hideSecretsInUnparsedQuery(input, hide_quoted_identifiers, &hidden_parts);

    /// The message of the error can quote the input (a parse error quotes the text around its
    /// position), so it is not recorded when anything was hidden: the model gets the code of the
    /// error and its name.
    const String message = hidden_parts
        ? fmt::format(
              "Code: {}. ({}) The text of the error is not shown, because it can quote the string literals of the query, which are hidden.",
              e.code(),
              ErrorCodes::getName(e.code()))
        : errorMessageForAIContext(stripTerminalEscapeSequences(getExceptionMessage(e, false)), e.code(), nullptr);

    ai_query_context->recordError(
        wipeSensitiveDataAndCutToLength(masked_input, /*max_length=*/ 0, /*wipe_sensitive=*/ true), message, /*from_ai=*/ false);
}
#endif

void ClientBase::resetServerSessionCaches()
{
    ++server_session_generation;
    connections_established_in_session = connection ? connection->getNumberOfEstablishedConnections() : 0;
    server_effective_setting_values.clear();
#if USE_CLIENT_AI
    ai_query_log_marker_writable.reset();
    /// Neither the conversation nor the recent queries of the previous session may reach the model
    /// as the context of this one. The only entry that stays is the one of the query being
    /// processed right now: the connection was established again to send it, so it runs on the
    /// new session. An entry that a failed query of the previous session left open is not that.
    if (ai_query_context)
        ai_query_context->dropEntriesOfPreviousSession(/*keep_open_entry=*/ ai_query_context_entry_is_running);
    if (ai_agent)
        ai_agent_reset_pending = true;
    ai_run_queries_without_asking = false;
#endif
}

void ClientBase::noticeSessionReplacedByConnection()
{
    if (!connection || connection->getNumberOfEstablishedConnections() == connections_established_in_session)
        return;

    /// The settings the server reported in the handshake of the new session are not applied to the
    /// client: that is done by `connect`, which did not run. So the copy of the settings the client
    /// holds is the one of the previous session, and the new one can have another login profile
    /// (another server behind the same address). From here on the client asks the server for the
    /// effective values instead of taking its own copy for them, like after a `SET profile`.
    settings_may_be_changed_by_profile = true;
    resetServerSessionCaches();
}

#if USE_CLIENT_AI
bool ClientBase::aiTurnSessionWasReplaced()
{
    noticeSessionReplacedByConnection();
    return ai_turn_session_generation && *ai_turn_session_generation != server_session_generation;
}
#endif

/// The questions below are asked of the server rather than read from the client context, and
/// are not guarded by `USE_CLIENT_AI`: `fetchInternalQueryResult` serves the `help` command as
/// well as the AI agent, and it needs the dialect question in every build.
std::optional<String> ClientBase::serverEffectiveSettingValue(const String & name)
{
    if (const auto it = server_effective_setting_values.find(name); it != server_effective_setting_values.end())
        return it->second;

    /// Without a server there is nothing to ask, and the question must not be answered wrongly, so
    /// it is left unanswered and asked again once connected. A question already in flight is not
    /// asked again: the internal query that asks it is an internal query like any other, and those
    /// ask this question before they are sent.
    if (!connection || server_setting_probes_in_progress.contains(name))
        return {};

    server_setting_probes_in_progress.insert(name);
    SCOPE_EXIT(server_setting_probes_in_progress.erase(name));

    try
    {
        /// `system.settings` reports the value that applies to this session, whatever produced it -
        /// a settings profile of the user, a `SET profile`, or the client. A setting the server does
        /// not know is simply not there.
        const Block probe = materializeBlock(fetchInternalQueryResult(
            "SELECT value FROM system.settings WHERE name = {name:String}", {{"name", name}}, /*from_ai_agent=*/ true));

        std::optional<String> value;
        if (probe.rows() == 1 && probe.columns() == 1)
            value = String(probe.getByPosition(0).column->getDataAt(0));
        server_effective_setting_values[name] = value;
        return value;
    }
    catch (Exception & e)
    {
        /// `system.settings` reports the settings of the query that reads it, so the question about
        /// the dialect travels without the pin to the ClickHouse dialect (see
        /// `fetchInternalQueryResult`) - with it, every session would answer `clickhouse`. A session
        /// that parses another dialect therefore fails the question in the parser of that dialect,
        /// and that failure is the answer: the dialect is not ClickHouse. It is recorded as unknown,
        /// which `internalQueriesRequireDialectPin`, the only one asking, reads as "pin it".
        if (name == "dialect" && (e.code() == ErrorCodes::SYNTAX_ERROR || e.code() == ErrorCodes::SUPPORT_IS_DISABLED))
        {
            server_effective_setting_values[name] = std::nullopt;
            return std::nullopt;
        }

        /// Asking can fail for reasons that say nothing about the answer - a broken connection, an
        /// execution-time limit of the session, a cancelled query - so the failure is neither cached
        /// nor turned into an answer. It propagates, and the tool that asked fails with it: read as
        /// "the server does not know the setting", a timeout of the probe under a sub-second
        /// `max_execution_time` of the session came back to the model as a claim that the server
        /// predates the setting, which sent it looking for the wrong fix.
        e.addMessage("While asking the server for the effective value of the setting `{}`", name);
        throw;
    }
}

bool ClientBase::serverSupportsSetting(const String & name)
{
    return serverEffectiveSettingValue(name).has_value();
}

bool ClientBase::sessionMayDisplaySecrets()
{
    applySettingsFromServerIfNeeded();

    /// What the client set itself is effective regardless of what the server reports.
    if (client_context->getSettingsRef()[Setting::format_display_secrets_in_show_and_select])
        return true;

    /// A server that does not know the setting has no masking to speak of, and without a server
    /// there is no answer that it does - both count as "it may". A question that fails throws.
    const std::optional<String> value = serverEffectiveSettingValue("format_display_secrets_in_show_and_select");
    if (!value.has_value())
        return true;

    /// Otherwise the answer of the server decides, and the local value is not consulted at all.
    /// It used to be, for a session with `apply_settings_from_server = 1`, on the grounds that the
    /// settings of the server reach such a client anyway - but a `SET profile` is applied on the
    /// server without being reported back, so after one the local value is stale in exactly the
    /// direction that matters, and the shortcut answered "it does not display secrets" for a
    /// session that does. Asking costs nothing here: every caller has already asked whether the
    /// server knows the setting, and both questions share one cached answer.
    return *value != "0";
}

std::optional<UInt64> ClientBase::sessionReadonlyIfKnown()
{
    applySettingsFromServerIfNeeded();
    const Settings & settings = client_context->getSettingsRef();

    /// The settings the server applies to the session - `readonly` from the settings profile of
    /// the user in particular - are sent to the client in the handshake and applied to the client
    /// context, so its value is the effective one and no query is needed to learn it. Without a
    /// server there is nothing else to go by.
    ///
    /// Two cases stay invisible to the client: a profile applied by a `SET profile` after the
    /// handshake, and a user with `apply_settings_from_server = 0`, who asked for the settings of
    /// the server not to reach the client. In both the local value may be wrong in either
    /// direction, and every guarantee decided on it with it: the agent would offer to run writes
    /// in a read-only session, and the internal queries would carry settings that such a session
    /// rejects. So the server is asked, once, until a `SET` of `readonly` or of a profile, or a
    /// reconnect, drops the answer.
    ///
    /// A value the client changed itself - `--readonly` on the command line, or a `SET` - travels
    /// with the queries of the session, so it is effective whatever the server would answer: the
    /// question carries no settings of the session and would not see it. But only when it was
    /// changed after the last `SET profile`: a profile can replace `readonly` on the server
    /// behind the client's back, just like the `dialect`.
    const bool readonly_changed_by_client
        = settings.isChanged("readonly") && (!settings_may_be_changed_by_profile || readonly_changed_after_profile);
    if (!connection || readonly_changed_by_client
        || (settings[Setting::apply_settings_from_server] && !settings_may_be_changed_by_profile))
        return settings[Setting::readonly];

    /// The question itself does not know the answer yet - see `fetchInternalQueryResult`.
    if (server_setting_probes_in_progress.contains("readonly"))
        return {};

    const std::optional<String> value = serverEffectiveSettingValue("readonly");
    if (!value.has_value())
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER, "The server does not report the `readonly` setting of the session");
    return parse<UInt64>(*value);
}

bool ClientBase::internalQueriesRequireDialectPin()
{
    applySettingsFromServerIfNeeded();

    const Settings & settings = client_context->getSettingsRef();

    /// The local value is the effective one only when the settings of the server reach the client,
    /// and no settings profile was applied with `SET profile` since: the server applies one without
    /// reporting the settings it changed. With `apply_settings_from_server = 0` the client keeps its
    /// own default while the server parses under the dialect of the settings profile of the user.
    /// In both cases the server has to be asked - and an unanswered question means the pin is
    /// applied (or, where it cannot be, the query is refused). It must not be assumed to be
    /// required without asking: a profile that makes the session `readonly = 1` and leaves the
    /// dialect alone would then take the AI chat and `help` down for nothing.
    ///
    /// That goes for a local value of another dialect as well: after `SET dialect = 'kusto'` a
    /// `SET profile` can have put the session back to ClickHouse SQL, and the internal queries,
    /// which do not carry the settings of the client, are parsed under what the session has.
    if (settings[Setting::apply_settings_from_server] && !settings_may_be_changed_by_profile)
        return settings[Setting::dialect] != Dialect::clickhouse;

    std::optional<String> value;
    try
    {
        value = serverEffectiveSettingValue("dialect");
    }
    catch (Exception & e)
    {
        /// The question is ClickHouse SQL and travels without the pin. The failures of the parser of
        /// another dialect are read as the answer (see `serverEffectiveSettingValue`), but another
        /// failure of the question - one that dialect reports differently - is what the user gets,
        /// and it says nothing about how to get out of it in a session that cannot install the pin.
        /// Only what is already known is consulted: asking the server here would replace this
        /// error with the failure of another question.
        const auto readonly_answer = server_effective_setting_values.find("readonly");
        const bool session_is_readonly = readonly_answer != server_effective_setting_values.end()
            ? readonly_answer->second == "1"
            : settings[Setting::readonly] == 1;
        if (session_is_readonly)
            e.addMessage(
                "The internal queries are ClickHouse SQL and `readonly = 1` does not allow pinning the `dialect` setting "
                "for them. If the session uses another SQL dialect, run `SET dialect = 'clickhouse'` first");
        throw;
    }
    return !value.has_value() || *value != "clickhouse";
}

Block ClientBase::fetchInternalQueryResult(
    const String & query, const NameToNameMap & params, [[maybe_unused]] bool from_ai_agent, [[maybe_unused]] bool needs_secret_masking)
{
    /// The server-side settings profile is applied lazily. Internal queries can be the first
    /// query in a session, so read the effective dialect and `readonly` only after applying it.
    applySettingsFromServerIfNeeded();

    /// The internal queries (of the AI agent and of the `help` command) are ClickHouse SQL and
    /// must not run under the rest of the session, so what travels with them is only the knobs
    /// that select the network codec, together with the pin to the ClickHouse dialect - see
    /// `networkCompressionSettings`.
    ///
    /// `readonly = 1` rejects every setting change, that pin among them. Nothing is sent in such a
    /// session, and one whose dialect is not ClickHouse cannot run these queries at all, so it is
    /// told what to do about it instead of being handed a server error about the `dialect` setting.
    ///
    /// Whether the pin is needed is not read from the client context: with
    /// `apply_settings_from_server = 0` the client keeps its own default while the server parses
    /// under the dialect of the settings profile of the user, so the server is asked - see
    /// `internalQueriesRequireDialectPin`. The question is itself an internal query, and it is the
    /// one query that must not ask it: there is no answer yet, and under `readonly = 1` it would be
    /// refused here instead of being sent. It is ClickHouse SQL, so a session that really parses
    /// another dialect fails it, and the failure of the question then fails the query that asked.
    ///
    /// `readonly` is not read from the client context either, for the same reason - see
    /// `sessionReadonlyIfKnown`. The question about it is the one query that cannot know the
    /// answer, so it carries only the pin to the ClickHouse dialect: a session that already parses
    /// ClickHouse SQL ignores it as an unchanged value at any `readonly` level, and one that does
    /// not accepts it unless it is read-only - where these queries cannot run anyway.
    ///
    /// The question about the dialect itself carries no pin: `system.settings` reports the settings
    /// of the query that reads it, so the pin would be all it measures - see
    /// `serverEffectiveSettingValue`.
    const std::optional<UInt64> session_readonly = sessionReadonlyIfKnown();
    const bool asking_session_readonly = !session_readonly.has_value();
    const bool asking_session_dialect = server_setting_probes_in_progress.contains("dialect");
    const bool session_is_readonly = session_readonly == 1;
    if (session_is_readonly && server_setting_probes_in_progress.empty() && internalQueriesRequireDialectPin())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The internal query requires the ClickHouse SQL dialect, but `readonly = 1` does not allow changing the "
            "`dialect` setting. Run `SET dialect = 'clickhouse'` first");

    /// The question about `readonly` is checked first: it is asked from within the question about
    /// the dialect, while that one is still in progress, and it needs its pin.
    std::optional<Settings> settings_to_send;
    /// The knobs of the network codec, which are the values of the session and not something this
    /// query installs - see where the settings are sent.
    NameSet settings_copied_from_session;
    if (asking_session_readonly)
    {
        settings_to_send.emplace();
        settings_to_send->set("dialect", String("clickhouse"));
    }
    else if (asking_session_dialect)
    {
        /// No pin is sent, see above.
    }
    else if (!session_is_readonly)
    {
        settings_to_send = networkCompressionSettings(client_context->getSettingsRef());
        for (const auto & change : settings_to_send->changes())
            if (change.name != "dialect")
                settings_copied_from_session.insert(change.name);
    }

    /// Left empty for the queries of the `help` command, so the server assigns the query id. This
    /// is not the `query_id` member: that one is the query id of the session, which the queries
    /// running behind the user's back have no business carrying.
    String internal_query_id;

#if USE_CLIENT_AI
    /// Tag the queries the agent runs internally (schema exploration, documentation lookups, the
    /// query-log read itself) so they are distinguishable in the query log from the queries the
    /// user typed themselves - the `read_query_log` tool filters them out, like the in-memory
    /// recent-query context does.
    ///
    /// The tag is the query id, because that is the one thing a session cannot take away:
    /// `readonly = 1` accepts no setting change, and a settings profile can make `log_comment`
    /// alone `const`. None of these queries is displayed, so the id nobody will see is free to
    /// carry the tag, and it is what lets the tool promise that the hidden activity of the agent
    /// stays out of the history of the user - in this session and in every earlier one, whatever
    /// its settings allowed.
    if (from_ai_agent)
        internal_query_id = fmt::format("{}{}", AI_AGENT_QUERY_ID_PREFIX, UUIDHelpers::generateV4());

    /// The `log_comment` marker is kept on top of it: it is the one marker the queries the agent
    /// runs *visibly* on the user's connection can carry, since those keep the query id of a query
    /// the user typed. It is not worth failing a query over, so a session that rejects it keeps
    /// the agent, only without it. The question about whether it may be attached does not attach
    /// it: it is asking, and asking must not fail over the answer.
    if (from_ai_agent && !asking_session_readonly && !asking_session_dialect && !ai_query_log_marker_probe_in_progress
        && aiQueryLogMarkerAllowed())
    {
        if (!settings_to_send)
            settings_to_send.emplace();
        settings_to_send->set("log_comment", String(AI_AGENT_LOG_COMMENT));
    }

    /// The result of an internal query of the agent that renders a table definition
    /// (`show_create_table`) is sent to the AI provider without the user seeing it, so the secrets
    /// of an external-engine table are masked even if the session enabled their display. Only that
    /// query pays for it: the setting change is one more thing the session can reject, and a
    /// profile that does reject it must not take `list_databases`, `list_tables`,
    /// `consult_documentation` and `read_query_log` down with it - none of them can render a
    /// secret in the first place.
    ///
    /// The masking is forced whenever the server knows the setting, without looking at the value
    /// the session has: that value is exactly what the client may be wrong about
    /// (`apply_settings_from_server = 0` hides the settings profile of the user from it), and
    /// sending a value the session already has is a no-op. The setting is `IMPORTANT`, so it cannot
    /// be sent blindly - a server that predates it answers `UNKNOWN_SETTING` - hence the question
    /// to the server about whether it knows it at all.
    ///
    /// When the masking cannot be installed, the query is not sent: under `readonly = 1` no setting
    /// travels with it, and a server that does not know the setting renders the secrets no matter
    /// what. Both cases fail closed, unless the session cannot display secrets in the first place -
    /// which is the default, and what every ordinary session does.
    if (needs_secret_masking)
    {
        if (settings_to_send && serverSupportsSetting("format_display_secrets_in_show_and_select"))
        {
            settings_to_send->set("format_display_secrets_in_show_and_select", false);
        }
        else if (sessionMayDisplaySecrets())
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "This session renders table definitions with their secrets visible and the assistant must not be shown "
                "them, which it cannot be prevented from here: {}. Use the run_query tool, so the user sees the "
                "definition and decides themselves",
                session_is_readonly
                    ? "`readonly = 1` does not allow changing `format_display_secrets_in_show_and_select` for the query"
                    : "the server does not support the `format_display_secrets_in_show_and_select` setting");
        }
    }

    /// None of the internal queries of the agent has any business enumerating a remote database
    /// or a data-lake catalog: `system.tables` and `system.columns` contact one when they do, and
    /// those two tables are what the schema tools and the table resolution of the read-only tool
    /// read. Neither setting is `IMPORTANT`, so a server that predates them ignores them, and
    /// both are sent unconditionally rather than only when the session has them on: an unchanged
    /// value costs nothing, and the value the session has is not the one to trust here.
    ///
    /// Where this isolation cannot be installed - a session with `readonly = 1`, which sends no
    /// settings at all, or a server that predates the settings and ignores them - the schema tools
    /// keep the visibility of the session. That is the documented exception (`client.mdx` and the
    /// descriptions the model reads say so): reading the schema of a database this server does not
    /// own is allowed without confirmation, and the definition it renders is masked either way.
    /// The unconfirmed read-only tool does not get that exception - it refuses to run at all unless
    /// it can install the whole isolation, see `runQueryForAI`.
    if (from_ai_agent && !asking_session_readonly && settings_to_send)
    {
        settings_to_send->set("show_remote_databases_in_system_tables", false);
        settings_to_send->set("show_data_lake_catalogs_in_system_tables", false);
    }
#endif

    /// A session can hold settings that the server evaluates as a part of every `SELECT` (see
    /// `query_construction_settings`), and an internal query must neither run them nor have its
    /// result reshaped by them. They are reset for every internal query, the questions about the
    /// session included: the reset is a no-op where they are not set, which is accepted at any
    /// `readonly` level (where nothing else is sent), and a session that has them and cannot change
    /// them fails the query instead of running them. This comes last: the checks above take a query
    /// that sends no settings for one that cannot change any.
    ///
    /// Parallel replicas are switched off the same way, for the same reason: they would run the
    /// query on other replicas, and evaluate the `parallel_replicas_custom_key` of the session as a
    /// filter of any table, `system.settings` of the questions included - an expression that can
    /// call anything (see the sandbox of the read-only tool in `runQueryForAI`). The switch gates
    /// every mode of parallel replicas, and turning it off where it is already off is accepted at
    /// any `readonly` level, so a session whose settings profile turns it on and that cannot turn
    /// it off fails the query rather than evaluating the key.
    if (!settings_to_send)
        settings_to_send.emplace();
    for (const auto * name : query_construction_settings)
        settings_to_send->set(name, String{});
    settings_to_send->set("allow_experimental_parallel_reading_from_replicas", static_cast<UInt64>(0));
    /// The distributed query plan would dispatch the internal query to the stateless workers of the
    /// cluster in the same way, so it is switched off as well.
    settings_to_send->set("make_distributed_plan", false);
    /// So would the distributed index analysis, which sends the analysis of the indexes of a
    /// `MergeTree` table (some `system` tables are such) to the replicas of the cluster.
    settings_to_send->set("distributed_index_analysis", false);
    /// The pagination of the session (`limit`, `offset`, `page`) would apply to the internal query
    /// as well, and cut rows out of its result: a safety probe of the agent would then see fewer
    /// rows than there are, and take the missing ones for a missing user-defined function or table.
    /// It is reset like the settings above, with the same failure of a session that cannot reset it.
    /// `page` is not `IMPORTANT`, so a server that predates it ignores it.
    settings_to_send->set("limit", Float64(0));
    settings_to_send->set("offset", Float64(0));
    settings_to_send->set("page", Float64(0));
    /// The query result cache of the session (`use_query_cache = 1`, together with
    /// `query_cache_system_table_handling = 'save'`) would answer an internal query with the result
    /// of an earlier one: the key of the cache is the query, not the state it reads, and DDL does
    /// not invalidate it. A safety probe would then judge a table by the engine it had before it
    /// was replaced by a view. No internal query is to be answered from the cache or stored there,
    /// so the cache is switched off, like the settings above: a no-op unless the session turned it
    /// on, and a session that turned it on and cannot turn it off fails the query. With the default
    /// `query_cache_system_table_handling = 'throw'` such a session failed every internal query
    /// that reads a `system` table anyway.
    settings_to_send->set("use_query_cache", false);
    /// A limit of the session with an overflow mode other than `throw` (`max_result_rows = 1,
    /// result_overflow_mode = 'break'`, `max_execution_time` with `timeout_overflow_mode = 'break'`,
    /// `group_by_overflow_mode = 'any'`, ...) makes the server stop early and still finish the
    /// query successfully, with a partial result. A safety probe of the agent cannot tell such a
    /// result from a complete one, and would take the rows it did not get for a table or a function
    /// that is not there. So every overflow mode is set to `throw`: the limits of the session still
    /// apply, but exceeding one fails the internal query instead of truncating it. These are the
    /// defaults, so this is a no-op accepted at any `readonly` level unless the session changed one,
    /// and a session that changed one and cannot change it back fails the query.
    for (const auto * name :
         {"read_overflow_mode",
          "read_overflow_mode_leaf",
          "result_overflow_mode",
          "timeout_overflow_mode",
          "timeout_overflow_mode_leaf",
          "group_by_overflow_mode",
          "sort_overflow_mode",
          "set_overflow_mode",
          "join_overflow_mode",
          "distinct_overflow_mode",
          "transfer_overflow_mode"})
        settings_to_send->set(name, String("throw"));

    /// This is a complete query exchange on the shared connection, so it follows the same
    /// resynchronization discipline as the regular queries: recover from a previous failed
    /// exchange first, arm the flag for the time of the exchange (so that a transport or client
    /// failure here does not leave the connection silently desynchronized for the next query),
    /// and clear it when the exchange terminates in a protocol-consistent way - with
    /// `EndOfStream` or with a server exception.
    if (connection_needs_resynchronization)
        resynchronizeConnectionAfterError();

    /// A setting installed for an internal query is there because the query relies on it: the pin
    /// to the ClickHouse dialect, the mask of the secrets, the overflow modes. So these are sent
    /// whatever their values are. A value that is the one the server reported in the handshake
    /// would otherwise be left out, and after a `SET profile` the value of the session would apply.
    /// The knobs of the network codec are the values of the session itself, so they are sent the
    /// way the queries of the session send them.
    NameSet settings_always_sent;
    if (settings_to_send)
        for (const auto & change : settings_to_send->changes())
            if (!settings_copied_from_session.contains(change.name))
                settings_always_sent.insert(change.name);

    armResynchronizationAndSendQuery([&]
    {
        connection->sendQuery(
            connection_parameters.timeouts,
            query,
            params,
            internal_query_id,
            QueryProcessingStage::Complete,
            settings_to_send ? &*settings_to_send : nullptr,
            &client_context->getClientInfo(), /// a valid client info (with a query kind) is required by the TCP server
            false, /// with_pending_data
            {}, /// external_roles
            {} /// process_progress_callback
        );
    }, settings_always_sent);

    Blocks blocks;
    Block header;
    while (true)
    {
        Packet packet = connection->receivePacket();
        switch (packet.type)
        {
            case Protocol::Server::Data:
                if (packet.block.empty())
                    continue;
                if (header.empty())
                    header = packet.block.cloneEmpty();
                else
                    checkResultBlockStructure(packet.block, header, "data");
                /// The first data block is the empty header; only blocks with rows carry results.
                /// The blocks are concatenated below, and the server may send the same column in a
                /// different representation in each block (constant, sparse, replicated), while
                /// `concatenateBlocks` copies them with `insertRangeFrom` of the column of the first
                /// one. So every block is converted to full columns first.
                if (packet.block.rows() > 0)
                    blocks.push_back(materializeBlock(packet.block, /*remove_special_column_representations=*/ true));
                continue;

            case Protocol::Server::EndOfStream:
                connection_needs_resynchronization = false;
                return blocks.empty() ? Block{} : concatenateBlocks(blocks);

            case Protocol::Server::Exception:
                /// A server exception terminates the exchange with the protocol in sync: the query
                /// was sent with the terminating empty block (`with_pending_data` is false), and a
                /// server exception is the last packet of the exchange - the server drains the data
                /// it has not read yet and preserves the connection. So the next query of the
                /// session must not pay for it with a round-trip resynchronization: the ping could
                /// time out on a slow server and silently reconnect away the session state.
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
                         "Examples: help MergeTree, help domainWithoutWWW, help max_threads\n\n" << flush;
        return true;
    }

    if (!connection)
    {
        error_stream << "The help command is not available: not connected to a server.\n" << flush;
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
    /// Documentation snippets are often query fragments, not complete queries, so fall back to
    /// lexer-based highlighting when the parser cannot parse them.
    if (renderer.ansi && client_context)
        renderer.highlight_sql = [this](const String & sql)
        { return highlighted(sql, *client_context, /*rainbow_parentheses=*/false, /*lexer_fallback=*/true); };

    try
    {
        const Block exact = fetchInternalQueryResult(
            "SELECT name, toString(type) AS type, description FROM system.documentation "
            "WHERE lower(name) = lower({word:String}) ORDER BY type, name",
            {{"word", word}});

        if (exact.rows() > 0)
        {
            const auto & names = typeid_cast<const ColumnString &>(*exact.getByName("name").column);
            const auto & types = typeid_cast<const ColumnString &>(*exact.getByName("type").column);
            const auto & descriptions = typeid_cast<const ColumnString &>(*exact.getByName("description").column);
            /// Frame the output with blank lines (before, between entries, and after) for readability.
            output_stream << '\n' << flush;
            for (size_t i = 0; i < exact.rows(); ++i)
            {
                if (i)
                    output_stream << '\n' << flush;
                output_stream << renderer.renderEntry(
                    String(names.getDataAt(i)), String(types.getDataAt(i)), String(descriptions.getDataAt(i))) << flush;
            }
            output_stream << '\n' << flush;
            return true;
        }

        /// Nothing matched exactly: offer suggestions by similar name (substring or small edit distance),
        /// and by entities whose documentation mentions the word.
        /// `lower` (not `lowerUTF8`) is used deliberately: entity names are ASCII, and `lowerUTF8`
        /// requires ICU, which is not available in every build (e.g. the Fast test build).
        const Block by_name = fetchInternalQueryResult(
            "SELECT DISTINCT name, toString(type) AS type FROM system.documentation "
            "WHERE (lengthUTF8({word:String}) >= 3 AND positionCaseInsensitive(name, {word:String}) > 0) "
            "   OR editDistanceUTF8(lower(name), lower({word:String})) "
            "      <= greatest(1, intDiv(lengthUTF8({word:String}), 3)) "
            "ORDER BY editDistanceUTF8(lower(name), lower({word:String})), lengthUTF8(name), name "
            "LIMIT 30",
            {{"word", word}});

        const Block by_content = fetchInternalQueryResult(
            "SELECT DISTINCT name, toString(type) AS type FROM system.documentation "
            "WHERE lengthUTF8({word:String}) >= 3 AND positionCaseInsensitive(description, {word:String}) > 0 "
            "  AND lower(name) != lower({word:String}) "
            "ORDER BY name LIMIT 30",
            {{"word", word}});

        output_stream << "\nNo documentation found for '" << word << "'.\n" << flush;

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
                    output_stream << '\n' << header << '\n' << flush;
                    printed_header = true;
                }

                output_stream << "    ";
                if (stdout_is_a_tty)
                    output_stream << "\033[1m" << name << "\033[0m";
                else
                    output_stream << name;
                output_stream << "  (" << String(types.getDataAt(i)) << ")\n" << flush;
            }
            return printed_header;
        };

        const bool any_name = print_suggestions(by_name, "Maybe you meant:", /*record=*/true);
        const bool any_content = print_suggestions(by_content, "Found in the documentation of:", /*record=*/false);

        if (!any_name && !any_content)
            output_stream << "Nothing similar found. Try the name of a function, table engine, data type, format or setting.\n" << flush;

        output_stream << '\n' << flush;
    }
    catch (...)
    {
        error_stream << "The help command failed: " << getCurrentExceptionMessage(false) << "\n" << flush;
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

        String unused_key_note;
        if (ai_unused_environment_keys.size() == 1)
            unused_key_note = fmt::format(
                "\n({} is also set but is not used; to use it, set `ai.provider` in the client configuration.)",
                ai_unused_environment_keys.front());
        else if (!ai_unused_environment_keys.empty())
            unused_key_note = fmt::format(
                "\n({} are also set but are not used; to use one of them, set `ai.provider` in the client configuration.)",
                fmt::join(ai_unused_environment_keys, " and "));

        /// A base URL of the environment or of the configuration sends the credential, and
        /// everything the agent sees, somewhere else than to the provider: say where.
        String endpoint_note;
        if (!ai_aws_region.empty())
            endpoint_note = fmt::format(", in the {} Region of AWS", ai_aws_region);
        if (!ai_base_url.empty())
            endpoint_note += fmt::format(", and send its requests to {}", ai_base_url);

        const auto question = fmt::format(
            "The AI agent will use the {} credential from the {} environment variable{}.{}\n"
            "Do you want to continue? [Y/n] ",
            ai_provider_name,
            ai_environment_variable,
            endpoint_note,
            unused_key_note);

        if (!ask(question, *std_in, *std_out, /*default_yes=*/ true))
        {
            // User declined
            error_stream << "AI query cancelled.\n" << flush;
            return false;
        }

        // User accepted, remember for this session
        ai_provider_acknowledged = true;
        *std_out << '\n';
    }

    return true;
}

bool ClientBase::setUpAIProvider(std::string_view header)
{
    if (need_render_progress && tty_buf)
    {
        std::unique_lock lock(tty_mutex);
        progress_indication.clearProgressOutput(*tty_buf, lock);
    }

    /// What the client configuration says takes precedence over what is chosen here, so a choice
    /// that would change nothing is not offered.
    if (!AIClientFactory::loadConfiguration(getClientConfiguration()).provider.empty())
    {
        error_stream << "The AI provider is set in the client configuration (`ai.provider`), which takes precedence.\n"
                        "Remove it from the configuration to choose a provider with `? login`.\n\n" << flush;
        return false;
    }

    auto result = AIProviderSetup(stdin_fd, *std_in, *std_out).run(header);
    std_out->next();
    if (!result)
        return false;

    /// The agent is created anew with the chosen provider, and a conversation with the previous
    /// one is over. If the chosen provider cannot be used, the previous one stays.
    /// A model chosen with `? model` was a model of the previous provider.
    auto previous_provider = std::exchange(ai_session_provider, result->provider);
    auto previous_model = std::exchange(ai_session_model, std::nullopt);
    auto previous_agent = std::exchange(ai_agent, nullptr);
    const auto previous_origin = ai_provider_origin;
    try
    {
        initAIAgent();
    }
    catch (...)
    {
        ai_session_provider = std::move(previous_provider);
        ai_session_model = std::move(previous_model);
        ai_agent = std::move(previous_agent);
        ai_provider_origin = previous_origin;
        throw;
    }

    ai_session_provider_saved = false;
    output_stream << "\nThe AI agent uses " << ai_agent->backend() << ".\n" << flush;

    if (result->save)
    {
        AISavedProvider::save(result->provider);
        ai_session_provider_saved = true;
        output_stream << "It is saved in " << AISavedProvider::getPath().string()
                      << ". Type `? login` to choose another one and `? logout` to forget it.\n" << flush;
    }
    else
        output_stream << "It is not saved: it is used until the client exits. Type `? login` to choose another one.\n" << flush;

    output_stream << "Type `? model` to choose another model.\n\n" << flush;
    return true;
}

void ClientBase::forgetAIProvider()
{
    const bool chosen_in_this_session = ai_session_provider.has_value() || ai_session_model.has_value();
    ai_session_provider.reset();
    ai_session_provider_saved = false;
    ai_session_model.reset();

    const auto path = AISavedProvider::getPath();
    const bool removed = AISavedProvider::remove();

    /// The agent of this session may have taken its provider from the file before another
    /// session removed it: it is forgotten all the same, instead of answering on with a
    /// credential that the user has asked to forget.
    const bool in_use = ai_agent && (ai_provider_origin == AIProviderOrigin::Saved || ai_provider_origin == AIProviderOrigin::Login);

    if (!chosen_in_this_session && !removed && !in_use)
    {
        output_stream << "Nothing was set up with `? login` or `? model`: there is nothing to forget.\n\n" << flush;
        return;
    }

    /// The conversation was with the provider that is forgotten.
    ai_agent = nullptr;

    output_stream << "What was set up with `? login` and `? model` is forgotten";
    if (removed)
        output_stream << ": " << path.string() << " is removed";
    output_stream << ".\n\n" << flush;
}

bool ClientBase::chooseAIModel(const String & name_part, const String & reason)
{
    if (need_render_progress && tty_buf)
    {
        std::unique_lock lock(tty_mutex);
        progress_indication.clearProgressOutput(*tty_buf, lock);
    }

    /// The answer of a provider is not trusted with the terminal, like the answer of a model is
    /// not: its error is printed without the control characters. An error of nothing else is
    /// still an error.
    const auto readable = [](const String & message)
    {
        String text = AIAgentDisplay::sanitizeForTerminal(message);
        return text.empty() ? String("the provider did not say why") : text;
    };

    AIModelList models;
    String list_error;
    try
    {
        models = ai_agent->listModels();
    }
    catch (const Exception & e)
    {
        /// What the provider answered, or why the backend has no list.
        list_error = readable(e.message());
    }
    catch (...)
    {
        list_error = readable(getCurrentExceptionMessage(false));
    }

    if (!reason.empty())
        output_stream << reason << "\n" << flush;

    if (!list_error.empty())
    {
        if (name_part.empty())
        {
            error_stream << "The models to choose from are not known: " << list_error << "\n"
                         << "Type `? model <name>` to set the model by its name.\n\n" << flush;
            return false;
        }

        /// The name is all there is: it is taken as it is typed, and the provider is the one to
        /// say whether it has such a model.
        output_stream << "The name is not checked, because the models are not known: " << list_error << "\n" << flush;
        setAIModel(name_part);
        return true;
    }

    /// The API of OpenAI does not say in which order it lists the models, and it lists everything
    /// the account can use, the models for images and speech included. The newest generation
    /// first is what puts the ones to choose from at the top. The same goes for the Gemini API of
    /// Google, which does not say the order of its list either. Another provider or service is
    /// taken at its word: its order may mean something.
    if (ai_provider_origin != AIProviderOrigin::Server
        && ((ai_provider_name == "openai" && AIClientFactory::isOpenAIItself(ai_base_url))
            || (ai_provider_name == "google" && ai_base_url.empty())))
        AIProviderSetup::sortModelsByVersion(models);

    if (!name_part.empty())
    {
        if (std::ranges::find(models, name_part) != models.end())
        {
            setAIModel(name_part);
            return true;
        }

        AIProviderSetup::keepModelsWithNamePart(models, name_part);

        if (models.empty())
        {
            error_stream << "No model of " << ai_agent->backend() << " has `" << AIAgentDisplay::sanitizeForTerminal(name_part)
                         << "` in its name. Type `? model` to see the models.\n\n" << flush;
            return false;
        }

        if (models.size() == 1)
        {
            setAIModel(models.front());
            return true;
        }
    }

    if (models.empty())
    {
        error_stream << "The provider of " << ai_agent->backend() << " lists no models.\n"
                     << "Type `? model <name>` to set the model by its name.\n\n" << flush;
        return false;
    }

    const String current = ai_agent->getModel();
    const auto chosen = AIProviderSetup(stdin_fd, *std_in, *std_out).chooseModel(
        fmt::format("The AI agent uses {}. The models to choose from:", ai_agent->backend()), models, current);
    std_out->next();

    if (!chosen || *chosen == current)
    {
        output_stream << "The model is not changed.\n\n" << flush;
        return false;
    }

    setAIModel(*chosen);
    return true;
}

void ClientBase::setAIModel(const String & model)
{
    ai_agent->setModel(model);
    ai_session_model = model;

    output_stream << "\nThe AI agent uses " << ai_agent->backend() << ".\n" << flush;

    const auto path = AISavedProvider::getPath();
    bool saved = false;
    /// The file of the saved provider does not hold the provider of this session anymore:
    /// another session has removed it or has saved another provider there.
    bool saved_provider_is_another = false;

    switch (ai_provider_origin)
    {
        case AIProviderOrigin::Login:
        {
            ai_session_provider->model = model;
            if (ai_session_provider_saved)
            {
                saved = AISavedProvider::saveModel(*ai_session_provider, model);
                saved_provider_is_another = !saved;
            }
            break;
        }
        case AIProviderOrigin::Saved:
        {
            saved = ai_saved_provider && AISavedProvider::saveModel(*ai_saved_provider, model);
            saved_provider_is_another = !saved;
            break;
        }
        case AIProviderOrigin::Environment:
        {
            /// The credential is of the environment and stays there. What can be kept is the
            /// choice: this provider, with this model.
            if (!path.empty()
                && ask(fmt::format("Remember this model for future sessions in {}? The credential stays in the environment. [Y/n] ", path.string()),
                    *std_in, *std_out, /*default_yes=*/ true))
            {
                AIConfiguration provider;
                provider.provider = ai_provider_name;
                /// The Region of Amazon Bedrock is a part of the choice: the model is of that Region.
                provider.aws_region = ai_aws_region;
                provider.model = model;
                AISavedProvider::save(provider);
                ai_provider_origin = AIProviderOrigin::Saved;
                ai_saved_provider = std::move(provider);
                saved = true;
            }
            break;
        }
        case AIProviderOrigin::Configuration:
        case AIProviderOrigin::Server:
            break;
    }

    if (saved_provider_is_another)
    {
        output_stream << "It is used until the client exits, and it is not saved: another session has changed or removed the provider saved in "
                      << path.string() << ". Type `? model` to choose another one.\n\n" << flush;
        return;
    }

    if (saved)
        output_stream << "It is saved in " << path.string() << ". Type `? model` to choose another one";
    else
        output_stream << "It is used until the client exits: to keep it, set `ai.model` in the client configuration. "
                         "Type `? model` to choose another one";

    output_stream << (isEmbeeddedClient() ? "." : ", and `? logout` to go back to the default.") << "\n\n" << flush;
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
        ("autocomplete_model", po::value<bool>()->default_value(true), "Predict the next tokens (words, punctuation, literals with their values) from a Markov model seeded from your recent query history (from system.user_query_log, which requires no grants) and updated with the queries you enter this session. The queries with secrets are not learned. Only the tokens that the parser accepts where the cursor is are predicted. The predictions are offered as higher-priority completions, and as inline hints when --hints and --highlight are enabled. It is a part of the suggestions, so --disable_suggestion turns it off as well. Disable with --autocomplete_model 0.")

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
    if (options.contains("autocomplete_model") && !options["autocomplete_model"].defaulted())
        getClientConfiguration().setBool("autocomplete_model", options["autocomplete_model"].as<bool>());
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
        home_path = pathFromString(getUserHomePath());

    history_max_entries = getClientConfiguration().getUInt("history_max_entries", 1000000);

    LineReader::Patterns query_extenders = {"\\"};
    LineReader::Patterns query_delimiters = {";", "\\G", "\\G;"};
    char word_break_characters[] = " \t\v\f\a\b\r\n`~!@#$%^&*()-=+[{]}\\|;:'\",<.>/?";

    /// The predictive autocomplete model (see below) does not outlive the interactive session. Its
    /// background loader runs a query, in `clickhouse-local` in the context of the application
    /// itself, and the application shuts that context down when the session is over: a loader that
    /// is still running then would use databases that are being destroyed (the suggestions are
    /// destroyed before that as well, see `LocalServer::cleanup`). The guard is declared before the
    /// line reader, which holds a pointer to the model, so the model is destroyed after it.
    SCOPE_EXIT({ autocomplete.reset(); });

    std::unique_ptr<LineReader> lr;

    LineReader::Highlighter highlight_callback{};

    if (ConfigHelper::getBool(getClientConfiguration(), "highlight", true))
    {
        highlight_callback = [this](const String & query, std::vector<LineEditor::Color> & colors, int pos, bool & last_is_delimiter)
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
            history_file = pathFromString(getClientConfiguration().getString("history_file"));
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

                FS::createFile(pathToGenericString(history_file));
            }
            catch (const ErrnoException & e)
            {
                if (e.getErrno() != EEXIST)
                    error_stream << getCurrentExceptionMessage(false) << '\n' << flush;
            }
        }

        actual_history_file_path = pathToGenericString(history_file);
    }

    /// Set up the predictive autocomplete model. It is on by default and is turned off with
    /// `--autocomplete_model 0`; it is constructed only when enabled, so the disabled paths pay no
    /// cost. It feeds the completion machinery, so `--disable_suggestion` turns it off too; it does
    /// not need color: without highlighting the predictions still enrich Tab completion, only the
    /// ghost-text hints (gated by `enable_hints` below) are unavailable.
    autocomplete.reset();
    if (getClientConfiguration().getBool("autocomplete_model", true)
        && !getClientConfiguration().getBool("disable_suggestion", false))
    {
        /// The parser checks what the model predicts, with the settings that the session has by then.
        autocomplete = std::make_unique<Autocomplete>([this]() -> const Settings & { return client_context->getSettingsRef(); });
        /// Seed the model from the user's own records of the query log (`system.user_query_log`).
        if (isEmbeeddedClient())
        {
            /// Like the suggestions above: the session of the embedded client was authenticated
            /// externally, and a `LocalConnection` created from a bare context would read the
            /// history of the `default` user instead of the history of this one. So the history is
            /// read through the main connection, synchronously - it is idle at this point - and
            /// with the same resynchronization discipline, because `load` reports failures rather
            /// than propagating them.
            if (connection_needs_resynchronization)
                resynchronizeConnectionAfterError();
            connection_needs_resynchronization = true;
            autocomplete->load(*connection, connection_parameters.timeouts, client_context->getClientInfo(), client_context->getSettingsRef(), error_stream, /*has_time_limit=*/ true);
            if (autocomplete->lastExchangeEndedInSync())
                connection_needs_resynchronization = false;
        }
        else if (client_context->getApplicationType() == Context::ApplicationType::CLIENT)
        {
            /// A server that is older than `system.user_query_log` is not asked for the history:
            /// the model starts empty and learns from this session.
            if (server_revision >= Autocomplete::MIN_SERVER_REVISION)
                autocomplete->load<Connection>(client_context, connection_parameters);
            else
                autocomplete->startWithoutHistory();
        }
        /// `clickhouse-local` reads its own context: usually there is no query log there and the
        /// seeding quietly yields an empty model that then learns from this session, but a
        /// `clickhouse-local` with a persisted path and a configured query log genuinely seeds
        /// from it.
        else if (client_context->getApplicationType() == Context::ApplicationType::LOCAL
            || client_context->getApplicationType() == Context::ApplicationType::SERVER)
            autocomplete->load<LocalConnection>(client_context, connection_parameters);
    }

    /// The command that chooses the AI provider is suggested where none was chosen for the client
    /// yet: neither in its configuration nor with `? login` of an earlier session. A credential
    /// of the environment is not such a choice - it is there for every program.
    bool suggest_ai_login = false;
#if USE_CLIENT_AI
    if (!isEmbeeddedClient() && !getClientConfiguration().has("ai.provider"))
    {
        std::error_code ec;
        const auto saved_provider_path = AISavedProvider::getPath();
        suggest_ai_login = saved_provider_path.empty() || !std::filesystem::exists(saved_provider_path, ec);
    }
#endif

    auto options = LineReader::Options
    {
        .suggest = *suggest,
        .autocomplete = autocomplete.get(),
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
        /// `processQueryText` (and in the AI-chat mode in `processAIChat`), so offer them here.
        .enable_slash_commands = true,
        /// The lines of the AI-chat mode are dispatched to the agent in `processQueryText`.
        .enable_ai_chat = true,
        .suggest_ai_login = suggest_ai_login,
        .vim = getClientConfiguration().getBool("vim", false),
        .extenders = query_extenders,
        .delimiters = query_delimiters,
        .word_break_characters = word_break_characters,
        .highlighter = highlight_callback,
        /// In single-line mode, pressing Enter on an incomplete query inserts a
        /// newline into the same edit buffer (like Alt+Enter) instead of
        /// committing it. This keeps the whole query under one prompt.
        .query_needs_continuation = [this](const String & text) { return queryNeedsContinuation(text); },
        .in_fd = stdin_fd,
        .out_fd = stdout_fd,
        .err_fd = stderr_fd,
    };

    lr = std::make_unique<LineReader>(std::move(options));

#if USE_CLIENT_AI
    /// The AI agent adds the queries it runs to the history through this reader, so they can be
    /// recalled and edited like the queries the user typed themselves.
    /// The reader itself lives on the heap (`lr` merely owns it), and the `SCOPE_EXIT` below is
    /// destroyed before `lr`, clearing the field first - but the lifetime analysis conflates the
    /// owner with the pointee and cannot see through the scope guard, so it reports a dangling
    /// field here. The warning exists only in newer clang, hence `-Wunknown-warning-option`.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wunknown-warning-option"
#pragma clang diagnostic ignored "-Wlifetime-safety-dangling-field"
    ai_line_reader = lr.get();
#pragma clang diagnostic pop
    SCOPE_EXIT({ ai_line_reader = nullptr; });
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

#if USE_CLIENT_AI
    /// A question for the AI agent that is just a repeat alias (`? /` or `/` in the AI mode of the
    /// line editor). The line may carry surrounding whitespace and a trailing `;` there.
    const auto is_repeat_last_input_question = [](const String & question)
    {
        const String text = trim(question, [](char c) { return isWhitespaceASCII(c) || c == ';'; });
        return std::ranges::find(repeat_last_input_aliases, text) != repeat_last_input_aliases.end();
    };

    /// A line of the AI-chat forms that is a `/`-command and not a question: `processAIChat` runs
    /// it as the command itself, without the model. Returns the command as it is run, or nothing.
    const auto slash_command_of_ai_question = [](const String & question) -> std::optional<String>
    {
        String text = trim(question, [](char c) { return isWhitespaceASCII(c); });
        if (isClientSlashCommand(trim(text, [](char c) { return isWhitespaceASCII(c) || c == ';'; })))
            return text;
        return {};
    };
#endif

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

#if USE_CLIENT_AI
        /// Whatever the input does, nothing of it is left open in the context of the AI agent when
        /// the next one is read: a query that has ended with an exception of the client leaves
        /// its entry open, and the error of the next input would be taken for an error of that
        /// query - and dropped, because it has one.
        SCOPE_EXIT({
            if (ai_query_context)
                ai_query_context->closeEntry();
        });

        /// In AI-chat mode (entered with a leading `?`) the whole line is a question for the
        /// agent, not SQL - route it directly, bypassing the SQL conveniences below.
        if (lr->inAIMode())
        {
            /// `last_input` is not updated by a question: it feeds the `.` / `/` repeat aliases
            /// of the SQL mode, which must keep repeating the last SQL query, not an AI question.
            try
            {
                /// A lone repeat alias is not a question: it repeats the last SQL query, like in
                /// the SQL mode, instead of costing a provider turn.
                if (is_repeat_last_input_question(input))
                {
                    if (!processQueryText(last_input))
                        break;
                }
                else
                {
                    processAIChat(input);
                    /// A `/`-command typed here ran as the command itself, so it is what the
                    /// aliases repeat next, like after a `/`-command of the SQL mode. Otherwise a
                    /// `/` after it would run an older SQL query again.
                    if (auto command = slash_command_of_ai_question(input))
                        last_input = std::move(*command);
                }
            }
            catch (const Exception & e)
            {
                if (e.code() == ErrorCodes::USER_EXPIRED)
                    break;

                /// A misspelled `/`-command, or a failure of a `/`-command run from this mode, is
                /// reported like in the SQL mode below instead of ending the session.
                error_stream << "Exception on client:\n" << getExceptionMessage(e, print_stack_trace, true) << "\n\n" << flush;
                client_exception.reset(e.clone());
            }
            continue;
        }
#endif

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

#if USE_CLIENT_AI
        /// The same for the inline `? /` form: repeat the last SQL query rather than asking the model.
        if (const String trimmed_input = trim(input, [](char c) { return isWhitespaceASCII(c); });
            trimmed_input.starts_with("?") && is_repeat_last_input_question(trimmed_input.substr(1)))
            input = last_input;
#endif

        if (suggest && suggest->getLastError() == ErrorCodes::USER_SESSION_LIMIT_EXCEEDED)
        {
            // If a separate connection loading suggestions failed to open a new session,
            // use the main session to receive them.
            /// This is a query exchange on the shared connection, so it follows the same
            /// resynchronization discipline as the regular queries (see the comment in
            /// `fetchInternalQueryResult`): a failed query of this session may have left the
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

        if (autocomplete && autocomplete->getLastError() == ErrorCodes::USER_SESSION_LIMIT_EXCEEDED)
        {
            /// Likewise for the predictive autocomplete model: if its separate connection failed to
            /// open a new session, seed it from the query history through the main session. It is
            /// the same kind of exchange on the shared connection as the one of the suggestions
            /// above, so it follows the same resynchronization discipline.
            if (connection_needs_resynchronization)
                resynchronizeConnectionAfterError();
            connection_needs_resynchronization = true;
            autocomplete->load(*connection, connection_parameters.timeouts, client_context->getClientInfo(), client_context->getSettingsRef(), error_stream, /*has_time_limit=*/ false);
            if (autocomplete->lastExchangeEndedInSync())
                connection_needs_resynchronization = false;
        }

#if USE_CLIENT_AI
        /// What the context of the AI agent holds before this input, to tell afterwards whether a
        /// query of this input has failed (see `suggestAIFix`).
        const UInt64 ai_context_seqno_before_input = ai_query_context ? ai_query_context->latestSeqno() : 0;
#endif

        try
        {
            if (!processQueryText(input))
                break;
#if USE_CLIENT_AI
            /// Like the AI-mode branch above: the inline `? ...` questions must not feed the
            /// `.` / `/` repeat aliases, which repeat the last SQL query, not an AI question. An
            /// inline `? /command` is not a question: it ran as the command, and is repeated.
            const String trimmed_input = trim(input, [](char c) { return isWhitespaceASCII(c); });
            const bool is_inline_ai_question
                = trimmed_input.starts_with("?") && !slash_command_of_ai_question(trimmed_input.substr(1));
            if (!is_inline_ai_question)
                last_input = input;
#else
            last_input = input;
#endif
        }
        catch (const Exception & e)
        {
            if (e.code() == ErrorCodes::USER_EXPIRED)
                break;

            /// We don't need to handle the test hints in the interactive mode.
            error_stream << "Exception on client:\n" << getExceptionMessage(e, print_stack_trace, true) << "\n\n" << flush;
            client_exception.reset(e.clone());

#if USE_CLIENT_AI
            /// The query of the input was not parsed, or its AST is lost here: an exception of a
            /// parser that is not caught where the query is parsed (`parseKQLQuery`) ends up here.
            /// So its secret parts are hidden like those of a query that failed to parse. A question
            /// to the agent (`? ...`) is sent to the AI provider anyway, and it is natural language,
            /// whose apostrophes would hide the whole of it, so it is recorded as it is.
            if (trim(input, [](char c) { return isWhitespaceASCII(c); }).starts_with("?"))
            {
                if (ai_query_context)
                    ai_query_context->recordError(
                        queryTextForAIContext(input, nullptr), errorMessageForAIContext(getExceptionMessage(e, false), e.code(), nullptr), /*from_ai=*/ false);
            }
            else
                recordUnparsedErrorForAIContext(input, e);
#endif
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

#if USE_CLIENT_AI
        /// A query of this input has failed: tell how to have the AI agent fix it. This is said
        /// after the connection was looked at above, because a reconnect makes the agent forget
        /// the query. An inline question to the agent (`? ...`) is not a query to fix, whatever
        /// has failed in it.
        if (!trim(input, [](char c) { return isWhitespaceASCII(c); }).starts_with("?"))
            suggestAIFix(ai_context_seqno_before_input);
#endif
    }
    while (true);

    if (isNewYearMode())
        output_stream << "Happy new year.\n" << flush;
    else if (isChineseNewYearMode(local_tz))
        output_stream << "Happy Chinese new year. 春节快乐!" << fmt::format(" {}年快乐.", getChineseZodiac()) << "\n" << flush;
    else
        output_stream << "Bye.\n" << flush;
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
    auto history_file_from_env = getPathFromEnvironment("CLICKHOUSE_HISTORY_FILE");
    if (!history_file_from_env.empty())
        return pathFromString(history_file_from_env);

    /// Client query history was stored in ~/.clickhouse-client-history
    /// before moving to $XDG_STATE_HOME/clickhouse/client-query-history.
    /// We'll pick up the old file and use it if it is already present.
    auto home_path = getUserHomePath();
    if (!home_path.empty())
    {
        auto path_in_home_dir = pathFromString(home_path) / ".clickhouse-client-history";

        if (fs::exists(path_in_home_dir))
            return path_in_home_dir;
    }

    auto xdg_state_home = XDGBaseDirectories::getStateHome();
    if (!xdg_state_home.empty())
        return xdg_state_home / "client-query-history";

    throw Exception(
        ErrorCodes::CANNOT_OPEN_FILE,
        "None of $CLICKHOUSE_HISTORY_FILE, $XDG_STATE_HOME or a home directory ($HOME"
#if defined(OS_WINDOWS)
        ", %USERPROFILE% or %HOMEDRIVE%%HOMEPATH%"
#endif
        ") is set; cannot place history file.");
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
    output_stream << "\r" "\033[0J" "\033[?25h" << flush;
}

void ClientBase::showClientVersion()
{
    output_stream << VERSION_NAME << " " + getName() + " version " << VERSION_STRING << VERSION_OFFICIAL << ".\n" << flush;
}

}
