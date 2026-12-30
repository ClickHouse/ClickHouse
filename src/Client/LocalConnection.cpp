#include <Core/ProtocolDefines.h>
#include <Client/LocalConnection.h>

#include "config.h"
#include <memory>
#include <Client/ClientBase.h>
#include <Client/ClientApplicationBase.h>
#include <Core/Protocol.h>
#include <Core/Settings.h>
#include <Formats/FormatFactory.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/executeQuery.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/Executors/PullingAsyncPipelineExecutor.h>
#include <Processors/Executors/PushingAsyncPipelineExecutor.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Processors/Transforms/AddingDefaultsTransform.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageFile.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/IAST.h>
#include <Storages/IStorage.h>
#include <base/getThreadId.h>
#include <Common/config_version.h>
#include <Common/ConcurrentBoundedQueue.h>
#include <Common/CurrentThread.h>
#include <Common/StringUtils.h>
#include <Common/ProfileEvents.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Interpreters/InternalTextLogsQueue.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/ASTFromJSON.h>
#include <Parsers/Trino/ParserTrinoQuery.h>
#include <Parsers/Kusto/parseKQLQuery.h>
#if USE_RAPIDJSON
#include <Parsers/Mongo/parseMongoQuery.h>
#include <Parsers/Mongo/ParserMongoQuery.h>
#endif
#include <Parsers/Prometheus/ParserPrometheusQuery.h>
#include <Parsers/LogsQL/ParserLogsQLQuery.h>
#include <Parsers/LogsQL/parseLogsQLQuery.h>

namespace ProfileEvents
{
    extern const Event FileProgressCallbackInvocations;
}

namespace DB
{
namespace FailPoints
{
    extern const char local_connection_receive_packet_throw[];
}

namespace Setting
{
    extern const SettingsBool allow_settings_after_format_in_insert;
    extern const SettingsBool enable_trino_dialect;
    extern const SettingsString database;
    extern const SettingsDialect dialect;
    extern const SettingsString input_format;
    extern const SettingsString format;
    extern const SettingsBool input_format_defaults_for_omitted_fields;
    extern const SettingsUInt64 interactive_delay;
    extern const SettingsNonZeroUInt64 max_block_size;
    extern const SettingsNonZeroUInt64 max_insert_block_size;
    extern const SettingsUInt64 max_insert_block_size_bytes;
    extern const SettingsUInt64 min_insert_block_size_rows;
    extern const SettingsUInt64 min_insert_block_size_bytes;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_query_size;
    extern const SettingsBool implicit_select;
    extern const SettingsBool enable_json_ast_dialect;
    extern const SettingsUInt64 max_ast_depth;
    extern const SettingsUInt64 max_ast_elements;
    extern const SettingsLogsLevel send_logs_level;
    extern const SettingsString send_logs_source_regexp;
    extern const SettingsString promql_database;
    extern const SettingsString promql_table;
    extern const SettingsDoubleAuto promql_evaluation_time;
    extern const SettingsBool enable_logsql_dialect;
    extern const SettingsString logsql_database;
    extern const SettingsString logsql_table;
    extern const SettingsString logsql_time_column;
    extern const SettingsString logsql_message_column;
}

namespace ErrorCodes
{
    extern const int UNKNOWN_PACKET_FROM_SERVER;
    extern const int UNKNOWN_EXCEPTION;
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
    extern const int SYNTAX_ERROR;
    extern const int NO_DATA_TO_INSERT;
    extern const int FAULT_INJECTED;
}

LocalQueryState::~LocalQueryState()
{
    /// The teardown allocates, and an exception must not leave a destructor.
    LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);

    /// The threads of an abandoned query use the fields of the state, so they are stopped before the fields are destroyed.
    executor.reset();
    pushing_executor.reset();
    pushing_async_executor.reset();
    /// The processors can own threads too, and those can read from the input pipeline.
    io.resetPipeline(/*cancel=*/ false);
    input_pipeline_executor.reset();
    input_pipeline.reset();
}

LocalConnection::LocalConnection(ContextPtr context_, ReadBuffer * in_, bool send_progress_, bool send_profile_events_, const String & server_display_name_)
    : WithContext(context_)
    , session(std::make_unique<Session>(getContext(), ClientInfo::Interface::LOCAL))
    , send_progress(send_progress_)
    , send_profile_events(send_profile_events_)
    , server_display_name(server_display_name_)
    , in(in_)
{
    /// Authenticate and create a context to execute queries.
    session->authenticate("default", "", Poco::Net::SocketAddress{});
    ContextMutablePtr session_context = session->makeSessionContext();
    /// Re-apply settings from the command line arguments
    session_context->applySettingsChanges(getContext()->getSettingsRef().changes());
}

LocalConnection::LocalConnection(
    std::unique_ptr<Session> && session_, ReadBuffer * in_, bool send_progress_, bool send_profile_events_, const String & server_display_name_)
    : WithContext(session_->sessionContext())
    , session(std::move(session_))
    , send_progress(send_progress_)
    , send_profile_events(send_profile_events_)
    , server_display_name(server_display_name_)
    , in(in_)
{
}

LocalConnection::~LocalConnection()
{
    /// Last query may not have been finished or cancelled due to exception on client side.
    if (state && !state->is_finished && !state->is_cancelled)
    {
        try
        {
            LocalConnection::sendCancel();
        }
        catch (...) // NOLINT(bugprone-empty-catch)
        {
            /// Just ignore any exception.
        }
    }
    state.reset();
}

bool LocalConnection::hasReadPendingData() const
{
    return !state->is_finished;
}

std::optional<UInt64> LocalConnection::checkPacket(size_t)
{
    /// Unlike `Connection::checkPacket`, `poll` here advances the query state, so it must not be called
    /// while the client is still feeding data: for a pushing pipeline `pollImpl` would mark the query
    /// finished. Refresh the latched packet only once the query has already failed - then `poll` merely
    /// flushes the buffered logs and schedules the `Exception`, which is what lets the client notice the
    /// failure and stop sending data instead of pushing the rest of the input into a dead pipeline.
    if (!next_packet_type && state && state->exception)
        poll(0);

    return next_packet_type;
}

void LocalConnection::updateProgress(const Progress & value)
{
    state->progress.incrementPiecewiseAtomically(value);
}

void LocalConnection::sendProfileEvents()
{
    Block profile_block;
    state->after_send_profile_events.restart();
    next_packet_type = Protocol::Server::ProfileEvents;
    state->block.emplace(ProfileEvents::getProfileEvents(server_display_name, state->profile_queue, last_sent_snapshots));
}

void LocalConnection::captureCurrentException()
{
    /// Stop the executors before `onException`, as `finishQuery` does before `onFinish`:
    /// `onException` logs the processors' profile counters, which the executor threads write.
    state->executor.reset();
    state->pushing_async_executor.reset();
    state->pushing_executor.reset();
    state->io.onException();
    try
    {
        throw;
    }
    catch (const Exception & e)
    {
        state->exception.reset(e.clone());
    }
    catch (const Poco::Exception & e)
    {
        state->exception = std::make_unique<Exception>(Exception::CreateFromPocoTag{}, e);
    }
    catch (const std::exception & e)
    {
        state->exception = std::make_unique<Exception>(Exception::CreateFromSTDTag{}, e);
    }
    catch (...) // Ok: wrap unknown exception for the client
    {
        state->exception = std::make_unique<Exception>(Exception(ErrorCodes::UNKNOWN_EXCEPTION, "Unknown exception"));
    }
}

/// Reads the data of `INSERT ... FROM INFILE` from the file, with globs and compression, the same way as `ClientBase::sendData` does.
static QueryPipeline createPipeFromInsertInfile(
    const ASTInsertQuery & insert, const String & format, const ColumnsDescription & columns_description, const Block & sample, ContextPtr context)
{
    const auto in_file = insert.infile->as<ASTLiteral &>().value.safeGet<String>();

    String compression_method;
    if (insert.compression)
        compression_method = insert.compression->as<ASTLiteral &>().value.safeGet<String>();

    /// `StorageFile` doesn't support ephemeral, materialized and alias columns, so the columns of the block are read as ordinary ones.
    ColumnsDescription columns_for_storage_file;
    for (const auto & column_in_sample : sample)
    {
        ColumnDescription column = columns_description.has(column_in_sample.name)
            ? columns_description.get(column_in_sample.name)
            : ColumnDescription(column_in_sample.name, column_in_sample.type);
        column.type = column_in_sample.type;
        column.default_desc.kind = ColumnDefaultKind::Default;
        columns_for_storage_file.add(std::move(column));
    }

    StorageFile::CommonArguments args{
        WithContext(context),
        insert.table_id,
        format,
        getFormatSettings(context),
        compression_method,
        columns_for_storage_file,
        ConstraintsDescription{},
        String{},
        {},
    };
    StoragePtr storage = std::make_shared<StorageFile>(StorageFile::FileSource::parse(in_file, context), args);
    storage->startup();

    auto metadata = storage->getInMemoryMetadataPtr(context, false);
    SelectQueryInfo query_info;
    QueryPlan plan;
    storage->read(
        plan,
        sample.getNames(),
        storage->getStorageSnapshot(metadata, context),
        query_info,
        context,
        {},
        context->getSettingsRef()[Setting::max_block_size],
        getNumberOfCPUCoresToUse());

    auto builder = plan.buildQueryPipeline(QueryPlanOptimizationSettings(context), BuildQueryPipelineSettings(context));
    QueryPlanResourceHolder resources;
    QueryPipeline pipeline(QueryPipelineBuilder::getPipe(std::move(*builder), resources));
    pipeline.addResources(std::move(resources));
    pipeline.addStorageHolder(storage);
    return pipeline;
}

void LocalConnection::sendQuery(
    const ConnectionTimeouts &,
    const String & query,
    const NameToNameMap & query_parameters,
    const String & query_id,
    UInt64 stage,
    const Settings * query_settings,
    const ClientInfo * client_info,
    bool,
    const std::vector<String> & /*external_roles*/,
    std::function<void(const Progress &)> process_progress_callback)
{
    /// In case the client did not report releasing the output of the previous query.
    finished_query_scope = {};

    /// Last query may not have been finished or cancelled due to exception on client side.
    if (state && !state->is_finished && !state->is_cancelled)
        sendCancel();

    /// Suggestion comes without client_info.
    if (client_info)
        query_context = session->makeQueryContext(*client_info);
    else
        query_context = session->makeQueryContext();

    /// Capture the parse-time parser limits and parser flags before overlaying the client-sent
    /// settings: `ClientBase::processParsedSingleQuery` has already folded the query's own
    /// `SETTINGS` clause into `query_settings`, while the query text was parsed under the session
    /// values. The `input()` initializer below reparses `state->query` and must apply the settings
    /// the text was originally accepted with, not stricter (or looser) query-local ones.
    const auto & parse_time_settings = query_context->getSettingsRef();
    const UInt64 parse_time_max_query_size = parse_time_settings[Setting::max_query_size];
    const UInt64 parse_time_max_parser_depth = parse_time_settings[Setting::max_parser_depth];
    const UInt64 parse_time_max_parser_backtracks = parse_time_settings[Setting::max_parser_backtracks];
    const bool parse_time_allow_settings_after_format_in_insert = parse_time_settings[Setting::allow_settings_after_format_in_insert];
    const bool parse_time_implicit_select = parse_time_settings[Setting::implicit_select];
    const bool parse_time_enable_trino_dialect = parse_time_settings[Setting::enable_trino_dialect];
    const String parse_time_promql_database = parse_time_settings[Setting::promql_database];
    const String parse_time_promql_table = parse_time_settings[Setting::promql_table];
    const Field parse_time_promql_evaluation_time = Field{parse_time_settings[Setting::promql_evaluation_time]};
    const String parse_time_logsql_database = parse_time_settings[Setting::logsql_database];
    const String parse_time_logsql_table = parse_time_settings[Setting::logsql_table];
    const String parse_time_logsql_time_column = parse_time_settings[Setting::logsql_time_column];
    const String parse_time_logsql_message_column = parse_time_settings[Setting::logsql_message_column];
    const bool parse_time_enable_logsql_dialect = parse_time_settings[Setting::enable_logsql_dialect];
    const UInt64 parse_time_max_ast_depth = parse_time_settings[Setting::max_ast_depth];
    const UInt64 parse_time_max_ast_elements = parse_time_settings[Setting::max_ast_elements];

    /// Apply only what the client changed, like `TCPHandler` does. Replacing the whole `Settings`
    /// would drop what the session context holds beyond the client's copy, e.g. the settings of
    /// a `SET profile`, which the client does not track.
    /// The changes must be checked against the constraints, as the session may belong to a restricted
    /// user (the embedded client of the web terminal and the SSH interface).
    if (query_settings)
    {
        SettingsChanges settings_changes = query_settings->changes();
        query_context->checkSettingsConstraints(settings_changes, SettingSource::QUERY);
        query_context->applySettingsChanges(settings_changes);
    }

    query_context->setCurrentQueryId(query_id);
    query_context->setClientInterface(ClientInfo::Interface::LOCAL);

    /// Always track progress so that output formats (e.g. JSON) can report accurate statistics.
    /// The send_progress flag only controls the client-side progress bar, not progress tracking.
    query_context->setProgressCallback([this](const Progress & value) { this->updateProgress(value); });
    query_context->setFileProgressCallback([this](const FileProgress & value)
    {
        ProfileEvents::increment(ProfileEvents::FileProgressCallbackInvocations);
        this->updateProgress(Progress(value));
    });

    if (is_cancelled_callback)
    {
        query_context->setInteractiveCancelCallback(
            [this,
             check_cancelled = is_cancelled_callback,
             progress_callback = process_progress_callback,
             client_thread_id = getThreadId()]() -> bool
        {
            /// Send accumulated progress to the client so the progress bar updates during analysis.
            /// Only from the client's thread: the client is not thread-safe, and this callback also runs on pipeline threads.
            if (progress_callback && getThreadId() == client_thread_id)
            {
                auto progress = state->progress.fetchAndResetPiecewiseAtomically();
                if (progress.read_rows || progress.read_bytes)
                    progress_callback(progress);
            }

            if (!check_cancelled())
                return false;

            state->is_cancelled = true;
            if (auto elem = query_context->getProcessListElement())
                elem->cancelQuery(CancelReason::CANCELLED_BY_USER);
            return true;
        });
    }

    /// Switch the database to the desired one (set by the USE query)
    /// but don't attempt to do it if we are already in that database.
    /// (there is a rare case when it matters - if we deleted the current database,
    // we can still do some queries, but we cannot switch to the same database)
    if (!current_database.empty() && current_database != query_context->getCurrentDatabase())
        query_context->setCurrentDatabase(current_database);

    /// Keep the `database` setting consistent with the connection's current database. The setting is
    /// applied by `executeQuery` (it is documented as equivalent to `USE`), and the per-query context
    /// is rebuilt from the session on every query while the client-sent settings are not forwarded by
    /// `LocalConnection`. Without this, the `database` value inherited from the server's startup
    /// configuration (e.g. from `--database`) would be re-applied by `executeQuery` and override the
    /// database just selected by a `USE` statement (which only updates `current_database` above). But a
    /// standalone `SET database = ...` changes the inherited session setting away from the connection cache
    /// (which only tracks `USE`) while keeping ordinary-setting semantics, so preserve it: write the cache
    /// back only when the session has not diverged the `database` setting from it. A query's own
    /// `SETTINGS database = ...` is applied later and still takes precedence.
    const auto & session_settings = query_context->getSettingsRef();
    const bool session_diverged_database =
        session_settings[Setting::database].changed && session_settings[Setting::database].value != current_database;
    if (!current_database.empty() && !session_diverged_database)
        query_context->setSetting("database", current_database);

    query_context->addQueryParameters(query_parameters);

    state.reset();
    state.emplace();

    state->query_id = query_id;
    state->query = query;
    /// The dialect/gate are taken from the overlaid settings: `pinOutboundDialect` has pinned them
    /// in `query_settings` to the values the query text was accepted with, matching the form of the
    /// outbound text (JSON body vs an AST->SQL rewrite vs the text as typed) and undoing a
    /// query-local `SETTINGS dialect = ...`. That is exactly what the `input()` initializer must
    /// reparse with, rather than the (possibly mutated) live session ones. The parser limits and
    /// parser flags come from the parse-time snapshot above: the overlaid values may already contain
    /// the query's own `SETTINGS` clause, which must not affect the reparse of the query text itself.
    state->parsed_dialect = query_context->getSettingsRef()[Setting::dialect];
    state->enable_json_ast_dialect = query_context->getSettingsRef()[Setting::enable_json_ast_dialect];
    state->max_query_size = parse_time_max_query_size;
    state->max_parser_depth = parse_time_max_parser_depth;
    state->max_parser_backtracks = parse_time_max_parser_backtracks;
    state->allow_settings_after_format_in_insert = parse_time_allow_settings_after_format_in_insert;
    state->implicit_select = parse_time_implicit_select;
    state->enable_trino_dialect = parse_time_enable_trino_dialect;
    state->promql_database = parse_time_promql_database;
    state->promql_table = parse_time_promql_table;
    state->promql_evaluation_time = parse_time_promql_evaluation_time;
    state->logsql_database = parse_time_logsql_database;
    state->logsql_table = parse_time_logsql_table;
    state->logsql_time_column = parse_time_logsql_time_column;
    state->logsql_message_column = parse_time_logsql_message_column;
    state->enable_logsql_dialect = parse_time_enable_logsql_dialect;
    state->json_ast_max_depth = parse_time_max_ast_depth;
    state->json_ast_max_elements = parse_time_max_ast_elements;
    state->query_scope_holder = QueryScope::create(query_context);
    state->stage = QueryProcessingStage::Enum(stage);
    /// Nothing drains the unbounded queue when profile events are not sent.
    if (send_profile_events)
    {
        state->profile_queue = std::make_shared<InternalProfileEventsQueue>(std::numeric_limits<int>::max());
        CurrentThread::attachInternalProfileEventsQueue(state->profile_queue);
    }
    state->logs_queue = std::make_shared<InternalTextLogsQueue>();
    const auto client_logs_level = query_context->getSettingsRef()[Setting::send_logs_level];
    state->logs_queue->max_priority = Poco::Logger::parseLevel(client_logs_level.toString());
    state->logs_queue->setSourceRegexp(query_context->getSettingsRef()[Setting::send_logs_source_regexp]);
    CurrentThread::attachInternalTextLogsQueue(state->logs_queue, client_logs_level);

    if (send_progress)
        state->after_send_progress.restart();

    if (send_profile_events)
        state->after_send_profile_events.restart();

    next_packet_type.reset();

    /// Prepare input() function
    query_context->setInputInitializer([this] (ContextPtr context, const ColumnsDescription & columns_description, const Block & sample)
    {
        if (context != query_context)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected context in Input initializer");

        next_packet_type = Protocol::Server::Data;
        state->block = sample;

        String current_format = "Values";

        const auto & settings = context->getSettingsRef();
        const char * begin = state->query.data();

        const char * end = begin + state->query.size();
        const Dialect dialect = state->parsed_dialect;

        ASTPtr parsed_query;
        /// In `clickhouse_json` dialect, route the query through `IAST::createFromJSON`,
        /// except for plain `SET` queries which are still parsed with `ParserQuery` so
        /// users can switch back to another dialect (e.g. `SET dialect = 'clickhouse'`)
        /// without being locked into JSON-only input.
        if (dialect == Dialect::clickhouse_json
            && !isClickHouseJSONSetEscape(begin, end, state->max_query_size, state->max_parser_depth, state->max_parser_backtracks))
        {
            if (!state->enable_json_ast_dialect)
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                    "Support for clickhouse_json dialect is disabled "
                    "(turn on setting 'enable_json_ast_dialect')");

            const size_t max_query_size = state->max_query_size;
            if (max_query_size != 0 && static_cast<size_t>(end - begin) > max_query_size)
                throw Exception(ErrorCodes::SYNTAX_ERROR,
                    "Max query size exceeded (can be increased with the `max_query_size` setting)");

            /// Strip an optional trailing `;` delimiter (and surrounding whitespace) so a single
            /// statement like `<json>;` parses, mirroring the SQL path and the server `executeQuery`
            /// clickhouse_json branch (`Poco::JSON::Parser` rejects a trailing `;` as excess input).
            const char * json_end = end;
            while (json_end > begin && isWhitespaceASCII(json_end[-1]))
                --json_end;
            if (json_end > begin && json_end[-1] == ';')
            {
                --json_end;
                while (json_end > begin && isWhitespaceASCII(json_end[-1]))
                    --json_end;
            }

            parsed_query = IAST::createFromJSON(String(begin, json_end),
                state->json_ast_max_depth,
                state->json_ast_max_elements);

            /// `createFromJSON` enforces depth/element limits via counters during construction,
            /// but some `readJSON` implementations build extra AST nodes (e.g. `ASTIdentifier`
            /// children from strings) that bypass those counters. Re-check the assembled AST,
            /// mirroring the server path (`checkASTSizeLimits` in `executeQuery`).
            if (state->json_ast_max_depth)
                parsed_query->checkDepth(state->json_ast_max_depth);
            if (state->json_ast_max_elements)
                parsed_query->checkSize(state->json_ast_max_elements);
        }
        else if (dialect == Dialect::kusto)
        {
            const char * kql_pos = begin;
            parsed_query = parseKQLQuery(
                kql_pos,
                end,
                /*allow_multi_statements=*/false,
                state->max_query_size,
                state->max_parser_depth,
                state->max_parser_backtracks);
        }
        else
        {
            /// A plain `SET` is parsed by the ClickHouse parser in the `mongo` dialect, as in
            /// `ClientBase::parseQuery`, so that it does not need the Mongo parser (which a build
            /// without rapidjson does not have) to switch the session back to another dialect.
            const bool is_mongo_set_escape = dialect == Dialect::mongo
                && isClickHouseJSONSetEscape(begin, end, state->max_query_size, state->max_parser_depth, state->max_parser_backtracks);

            std::unique_ptr<IParserBase> parser;
            if (is_mongo_set_escape)
                parser = std::make_unique<ParserQuery>(end, state->allow_settings_after_format_in_insert, state->implicit_select);
            else if (dialect == Dialect::mongo)
#if USE_RAPIDJSON
                parser = std::make_unique<Mongo::ParserMongoQuery>(state->max_query_size, state->max_parser_depth, state->max_parser_backtracks);
#else
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Support for the MongoDB dialect is disabled: ClickHouse is built without rapidjson");
#endif
            else if (dialect == Dialect::promql)
                parser = std::make_unique<ParserPrometheusQuery>(state->promql_database, state->promql_table, state->promql_evaluation_time);
            else if (dialect == Dialect::logsql)
                parser = std::make_unique<ParserLogsQLQuery>(
                    state->logsql_database, state->logsql_table,
                    state->logsql_time_column, state->logsql_message_column,
                    begin, end, state->enable_logsql_dialect, state->max_parser_depth,
                    state->max_query_size);
            else if (dialect == Dialect::trino)
                parser = std::make_unique<ParserTrinoQuery>(state->max_query_size, state->max_parser_depth, state->max_parser_backtracks, end, state->enable_trino_dialect, state->allow_settings_after_format_in_insert, state->implicit_select);
            else
                parser = std::make_unique<ParserQuery>(end, state->allow_settings_after_format_in_insert, state->implicit_select);

#if USE_RAPIDJSON
            if (dialect == Dialect::mongo && !is_mongo_set_escape)
                parsed_query = Mongo::parseMongoQueryAndMovePosition(*parser, begin, end, "", /*allow_multi_statements*/false, state->max_query_size, state->max_parser_depth, state->max_parser_backtracks);
            else
#endif
            if (dialect == Dialect::logsql)
                parsed_query = parseLogsQLQueryAndMovePosition(
                    *parser,
                    begin,
                    end,
                    /*allow_multi_statements*/ false,
                    state->max_query_size,
                    state->max_parser_depth,
                    state->max_parser_backtracks);
            else
                parsed_query = parseQueryAndMovePosition(
                    *parser,
                    begin,
                    end,
                    "",
                    /*allow_multi_statements*/ false,
                    state->max_query_size,
                    state->max_parser_depth,
                    state->max_parser_backtracks);
        }

        const auto * insert = parsed_query->as<ASTInsertQuery>();
        if (insert && !insert->format.empty())
            current_format = insert->format;
        else if (insert && insert->infile)
            current_format = FormatFactory::instance().getFormatFromFileName(insert->infile->as<ASTLiteral &>().value.safeGet<String>());

        /// `input_format` / `format` settings override the FORMAT for input (mirrors
        /// `getSourceFromASTInsertQuery` on the server), so `--input-format` / an in-query
        /// `SETTINGS input_format = ...` take effect on the `clickhouse-local` `input()` path.
        if (!settings[Setting::input_format].value.empty())
            current_format = settings[Setting::input_format];
        else if (!settings[Setting::format].value.empty())
            current_format = settings[Setting::format];

        if (insert && insert->infile)
        {
            /// The data of `INSERT ... RETURNING ... FROM INFILE` is read from the file, the same way as `ClientBase::sendData` does.
            state->input_pipeline = std::make_unique<QueryPipeline>(
                createPipeFromInsertInfile(*insert, current_format, columns_description, sample, context));
            state->input_pipeline_executor = std::make_unique<PullingAsyncPipelineExecutor>(*state->input_pipeline);
            return;
        }

        chassert(in, "ReadBuffer should be initialized");
        if (in->isCanceled())
        {
            /// Deliver the exception instead of the sample block, otherwise the client sends the data itself.
            next_packet_type.reset();
            throw Exception(ErrorCodes::NO_DATA_TO_INSERT, "No data to insert");
        }

        auto source = context->getInputFormat(
            current_format,
            *in,
            sample,
            settings[Setting::max_insert_block_size],
            std::nullopt,
            settings[Setting::max_insert_block_size_bytes],
            settings[Setting::min_insert_block_size_rows],
            settings[Setting::min_insert_block_size_bytes]);
        Pipe pipe(source);

        if (columns_description.hasDefaults())
        {
            pipe.addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<AddingDefaultsTransform>(header, columns_description, *source, context);
            });
        }

        state->input_pipeline = std::make_unique<QueryPipeline>(std::move(pipe));
        state->input_pipeline_executor = std::make_unique<PullingAsyncPipelineExecutor>(*state->input_pipeline);

    });
    query_context->setInputBlocksReaderCallback([this] (ContextPtr context) -> Block
    {
        if (context != query_context)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected context in InputBlocksReader");

        Block block;
        state->input_pipeline_executor->pull(block);
        return block;
    });

    try
    {
        query_context->setSetting("serialize_query_plan", false);
        state->io = executeQuery(state->query, query_context, QueryFlags{}, state->stage).second;

        if (state->io.pipeline.pushing())
        {
            size_t num_threads = state->io.pipeline.getNumThreads();
            if (num_threads > 1)
            {
                state->pushing_async_executor = std::make_unique<PushingAsyncPipelineExecutor>(state->io.pipeline);
                state->pushing_async_executor->start();
                state->block = state->pushing_async_executor->getHeader();
            }
            else
            {
                state->pushing_executor = std::make_unique<PushingPipelineExecutor>(state->io.pipeline);
                state->pushing_executor->start();
                state->block = state->pushing_executor->getHeader();
            }

            if (query_context->getSettingsRef()[Setting::input_format_defaults_for_omitted_fields])
            {
                if (query_context->hasInsertionTableColumnsDescription())
                    state->columns_description = query_context->getInsertionTableColumnsDescription();
            }
        }
        else if (state->io.pipeline.pulling())
        {
            state->block = state->io.pipeline.getHeader();
            state->executor = std::make_unique<PullingAsyncPipelineExecutor>(state->io.pipeline);
            state->io.pipeline.setConcurrencyControl(false);
        }
        else if (state->io.pipeline.completed())
        {
            CompletedPipelineExecutor executor(state->io.pipeline);
            if (process_progress_callback)
            {
                auto callback = [this, &process_progress_callback]()
                {
                    if (state->is_cancelled)
                        return true;

                    process_progress_callback(state->progress.fetchAndResetPiecewiseAtomically());
                    return false;
                };

                executor.setCancelCallback(callback, query_context->getSettingsRef()[Setting::interactive_delay] / 1000);
            }
            executor.execute();
        }

        if (state->columns_description)
            next_packet_type = Protocol::Server::TableColumns;
        else if (state->block)
            next_packet_type = Protocol::Server::Data;
    }
    catch (...) // Ok: wrap the exception for the client
    {
        captureCurrentException();
    }
}

void LocalConnection::sendQueryPlan(const QueryPlan &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Not implemented");
}

void LocalConnection::sendData(const Block & block, const String &, bool)
{
    /// Data sent to the server always has columns.
    if (block.columns() == 0 && block.rows() > 0)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Cannot send a block of {} rows without columns as data to the server",
            block.rows());

    if (block.empty())
        return;

    /// A previous block has already failed; the exception awaits delivery to the client, do not feed the pipeline further.
    if (state->exception)
        return;

    if (!state->pushing_async_executor && !state->pushing_executor)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown executor");

    try
    {
        if (state->pushing_async_executor)
            state->pushing_async_executor->push(block);
        else
            state->pushing_executor->push(block);
    }
    catch (...) // Ok: wrap the exception for the client; `push` can rethrow an exception from a sink
    {
        captureCurrentException();
        /// The client learns about the failure from `checkPacket`, which schedules the buffered logs and
        /// then the `Exception` packet, and stops sending data.
        return;
    }

    if (send_profile_events)
        sendProfileEvents();
}

bool LocalConnection::isSendDataNeeded() const
{
    return !state || state->input_pipeline == nullptr;
}

void LocalConnection::sendCancel()
{
    /// No query is in flight: like the TCP server, ignore the cancel.
    if (!state)
        return;

    state->is_cancelled = true;
    if (state->executor)
        state->executor->cancel();
    if (state->pushing_executor)
        state->pushing_executor->cancel();
    if (state->pushing_async_executor)
        state->pushing_async_executor->cancel();
}

bool LocalConnection::checkConnected(const ConnectionTimeouts &)
{
    /// The client calls it to resynchronize after a failed query exchange: end the query it has abandoned.
    if (state)
    {
        if (!state->is_finished && !state->is_cancelled)
        {
            try
            {
                sendCancel();
            }
            catch (...) // NOLINT(bugprone-empty-catch) Ok: the cancellation can rethrow the failure of the abandoned pipeline
            {
            }
        }
        resetEndedQueryState();
        next_packet_type.reset();
        last_sent_snapshots.clear();
    }
    return true;
}

bool LocalConnection::pullBlock(Block & block)
{
    chassert(state);

    if (state->executor)
        return state->executor->pull(block, query_context->getSettingsRef()[Setting::interactive_delay] / 1000);

    return false;
}

void LocalConnection::finishQuery()
{
    chassert(state);

    next_packet_type = Protocol::Server::EndOfStream;

    if (state->executor)
    {
        state->executor.reset();
    }
    else if (state->pushing_async_executor)
    {
        state->pushing_async_executor->finish();
        state->pushing_async_executor.reset();
    }
    else if (state->pushing_executor)
    {
        state->pushing_executor->finish();
        state->pushing_executor.reset();
    }

    state->io.onFinish();
    resetEndedQueryState();
    last_sent_snapshots.clear();
}

void LocalConnection::resetEndedQueryState()
{
    /// The state of the query is freed while the thread is still attached to it.
    QueryScope query_scope = std::move(state->query_scope_holder);
    const bool client_output_created = state->client_output_created;
    state.reset();
    if (client_output_created)
        finished_query_scope = std::move(query_scope);
}

bool LocalConnection::poll(size_t)
{
    if (!state)
        return false;

    /// Wait for next poll to collect current packet.
    if (next_packet_type)
        return true;

    if (state->exception)
    {
        /// Flush any buffered logs before delivering the exception, otherwise
        /// the user would not see log messages produced before the failure.
        if (needSendLogs())
            return true;

        next_packet_type = Protocol::Server::Exception;
        return true;
    }

    if (!state->is_finished)
    {
        if (needSendProgressOrMetrics())
            return true;

        if (needSendLogs())
            return true;

        try
        {
            while (pollImpl())
            {
                LOG_TEST(&Poco::Logger::get("LocalConnection"), "Executor timeout encountered, will retry");

                if (needSendProgressOrMetrics())
                    return true;

                if (needSendLogs())
                    return true;
            }
        }
        catch (...) // Ok: wrap the exception for the client
        {
            captureCurrentException();
        }
    }

    // pushing executors have to be finished before the final stats are sent
    if (!state->exception && state->is_finished)
    {
        try
        {
            if (state->executor)
            {
                // no op
            }
            else if (state->pushing_async_executor)
            {
                state->pushing_async_executor->finish();
            }
            else if (state->pushing_executor)
            {
                state->pushing_executor->finish();
            }
        }
        catch (...) // Ok: wrap the exception for the client; `finish` can rethrow an exception from a sink
        {
            captureCurrentException();
        }
    }

    if (state->exception)
    {
        if (needSendLogs())
            return true;

        next_packet_type = Protocol::Server::Exception;
        return true;
    }

    if (state->is_finished && !state->sent_totals)
    {
        state->sent_totals = true;
        Block totals;

        if (state->executor)
            totals = state->executor->getTotalsBlock();

        if (!totals.empty())
        {
            next_packet_type = Protocol::Server::Totals;
            state->block.emplace(totals);
            return true;
        }
    }

    if (state->is_finished && !state->sent_extremes)
    {
        state->sent_extremes = true;
        Block extremes;

        if (state->executor)
            extremes = state->executor->getExtremesBlock();

        if (!extremes.empty())
        {
            next_packet_type = Protocol::Server::Extremes;
            state->block.emplace(extremes);
            return true;
        }
    }

    if (state->is_finished && !state->sent_profile_info)
    {
        state->sent_profile_info = true;

        if (state->executor)
        {
            next_packet_type = Protocol::Server::ProfileInfo;
            state->profile_info = state->executor->getProfileInfo();
            return true;
        }
    }

    if (state->is_finished && !state->sent_profile_events)
    {
        state->sent_profile_events = true;

        if (send_profile_events && (state->executor || state->pushing_async_executor || state->pushing_executor))
        {
            sendProfileEvents();
            return true;
        }
    }

    if (state->is_finished && !state->sent_progress)
    {
        state->sent_progress = true;
        next_packet_type = Protocol::Server::Progress;
        return true;
    }

    if (state->is_finished)
    {
        if (needSendLogs())
            return true;

        finishQuery();
        return true;
    }

    if (state->block && !state->block.value().empty())
    {
        next_packet_type = Protocol::Server::Data;
        return true;
    }

    return false;
}

bool LocalConnection::needSendProgressOrMetrics()
{
    if (state->after_send_progress.elapsedMicroseconds() >= query_context->getSettingsRef()[Setting::interactive_delay])
    {
        state->after_send_progress.restart();
        next_packet_type = Protocol::Server::Progress;
        return true;
    }

    if (send_profile_events
        && (state->after_send_profile_events.elapsedMicroseconds() >= query_context->getSettingsRef()[Setting::interactive_delay]))
    {
        sendProfileEvents();
        return true;
    }

    return false;
}

bool LocalConnection::needSendLogs()
{
    if (!state->logs_queue)
        return false;

    MutableColumns logs_columns;
    MutableColumns curr_logs_columns;
    size_t rows = 0;

    for (; state->logs_queue->tryPop(curr_logs_columns); ++rows)
    {
        if (rows == 0)
        {
            logs_columns = std::move(curr_logs_columns);
        }
        else
        {
            for (size_t j = 0; j < logs_columns.size(); ++j)
                logs_columns[j]->insertRangeFrom(*curr_logs_columns[j], 0, curr_logs_columns[j]->size());
        }
    }

    if (rows > 0)
    {
        Block block = InternalTextLogsQueue::getSampleBlock();
        block.setColumns(std::move(logs_columns));

        next_packet_type = Protocol::Server::Log;
        state->block = std::move(block);
        return true;
    }

    return false;
}

bool LocalConnection::pollImpl()
{
    Block block;
    auto next_read = pullBlock(block);

    if (block.empty() && next_read)
    {
        return true;
    }
    if (!block.empty() && !state->io.null_format)
    {
        state->block.emplace(block);
    }
    else if (!next_read)
    {
        state->is_finished = true;
    }

    return false;
}

UInt64 LocalConnection::receivePacketType()
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "receivePacketType is not implemented for LocalConnection");
}

Packet LocalConnection::receivePacket()
{
    Packet packet;
    if (!state)
    {
        packet.type = Protocol::Server::EndOfStream;
        return packet;
    }

    fiu_do_on(FailPoints::local_connection_receive_packet_throw,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault while receiving a packet of a local connection");
    });

    if (!next_packet_type)
        poll(0);

    if (!next_packet_type)
    {
        packet.type = Protocol::Server::EndOfStream;
        return packet;
    }

    packet.type = next_packet_type.value();
    switch (next_packet_type.value())
    {
        case Protocol::Server::Totals:
        case Protocol::Server::Extremes:
        case Protocol::Server::Log:
        case Protocol::Server::Data:
        case Protocol::Server::ProfileEvents:
        {
            if (state->block && !state->block.value().empty())
            {
                packet.block = std::move(state->block.value());
                state->block.reset();
            }
            next_packet_type.reset();
            break;
        }
        case Protocol::Server::ProfileInfo:
        {
            if (state->profile_info)
            {
                packet.profile_info = *state->profile_info;
                state->profile_info.reset();
            }
            next_packet_type.reset();
            break;
        }
        case Protocol::Server::TableColumns:
        {
            if (state->columns_description)
            {
                packet.columns_description = state->columns_description->toString(/* include_comments = */ false);
            }

            if (state->block)
            {
                next_packet_type = Protocol::Server::Data;
            }

            break;
        }
        case Protocol::Server::Exception:
        {
            packet.exception.reset(state->exception->clone());
            next_packet_type.reset();
            /// An exception is the last packet of the query, as `EndOfStream` is.
            resetEndedQueryState();
            last_sent_snapshots.clear();
            break;
        }
        case Protocol::Server::Progress:
        {
            /// Note: no `reset` afterwards - `fetchAndResetPiecewiseAtomically` already zeroes every counter
            /// atomically, and the pipeline keeps incrementing them from its own threads while we are here.
            /// An extra `reset` would silently drop whatever landed in between, under-reporting the progress.
            packet.progress = state->progress.fetchAndResetPiecewiseAtomically();
            next_packet_type.reset();
            break;
        }
        case Protocol::Server::EndOfStream:
        {
            next_packet_type.reset();
            break;
        }
        default:
            throw Exception(ErrorCodes::UNKNOWN_PACKET_FROM_SERVER,
                            "Unknown packet {} for {}", toString(packet.type), getDescription());
    }

    return packet;
}

void LocalConnection::getServerVersion(
    const ConnectionTimeouts & /* timeouts */, String & name,
    UInt64 & version_major, UInt64 & version_minor,
    UInt64 & version_patch, UInt64 & revision)
{
    name = std::string(VERSION_NAME);
    version_major = VERSION_MAJOR;
    version_minor = VERSION_MINOR;
    version_patch = VERSION_PATCH;
    revision = DBMS_TCP_PROTOCOL_VERSION;
}

void LocalConnection::setDefaultDatabase(const String & database)
{
    current_database = database;
}

UInt64 LocalConnection::getServerRevision(const ConnectionTimeouts &)
{
    return DBMS_TCP_PROTOCOL_VERSION;
}

const String & LocalConnection::getServerTimezone(const ConnectionTimeouts &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Not implemented");
}

const String & LocalConnection::getServerDisplayName(const ConnectionTimeouts &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Not implemented");
}

void LocalConnection::sendExternalTablesData(ExternalTablesData &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Not implemented");
}

void LocalConnection::sendScalarsData(Scalars &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Not implemented");
}

void LocalConnection::sendMergeTreeReadTaskResponse(const ParallelReadResponse &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Not implemented");
}

void LocalConnection::sendMergeTreeAllRangesAnnouncementResponse(const InitialAllRangesAnnouncementResponse &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Not implemented");
}

void LocalConnection::sendDataflowStatistics(const ParallelReplicasDataflowStatistics &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Not implemented");
}

ServerConnectionPtr LocalConnection::createConnection(
    const ConnectionParameters &,
    ContextPtr current_context,
    ReadBuffer * in,
    bool send_progress,
    bool send_profile_events,
    const String & server_display_name)
{
    return std::make_unique<LocalConnection>(current_context, in, send_progress, send_profile_events, server_display_name);
}

ServerConnectionPtr LocalConnection::createConnection(
    const ConnectionParameters &,
    std::unique_ptr<Session> && session,
    ReadBuffer * in,
    bool send_progress,
    bool send_profile_events,
    const String & server_display_name)
{
    return std::make_unique<LocalConnection>(std::move(session), in, send_progress, send_profile_events, server_display_name);
}


}
