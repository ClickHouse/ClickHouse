#include <Storages/TimeSeries/PrometheusHTTPProtocolAPI.h>

#include <algorithm>

#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/Hex.h>
#include <Common/StringUtils.h>
#include <Common/UTF8Helpers.h>
#include <Common/isValidUTF8.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadStatus.h>
#include <Core/DecimalFunctions.h>
#include <Core/Field.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Server/PrometheusMetricsWriter.h>
#include <Storages/StoragePrometheusQuery.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/StorageTimeSeriesSelector.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/Prometheus/PrometheusQueryTree.h>
#include <Parsers/Prometheus/PrometheusQueryResultType.h>
#include <Storages/TimeSeries/parseTimeSeriesTypes.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/Converter.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/StepInvariantSubtreesFinder.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <Storages/TimeSeries/TimeSeriesSettings.h>
#include <Storages/TimeSeries/TimeSeriesTagNames.h>
#include <Storages/TimeSeries/checkTimeSeriesVersion.h>
#include <Storages/TimeSeries/getPromQLResultTimestampType.h>
#include <Storages/TimeSeries/makeASTSelectLatestSamples.h>
#include <Storages/TimeSeries/splitTimeSeriesType.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/executeQuery.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Storages/StorageDistributed.h>
#include <Core/Settings.h>
#include <Processors/Executors/PullingAsyncPipelineExecutor.h>
#include <QueryPipeline/ExecutionSpeedLimits.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <Core/Types.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnString.h>

#include <ctime>
#include <fmt/format.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace FailPoints
{
    extern const char prometheus_range_query_pause_before_merge[];
}

namespace Setting
{
    extern const SettingsString additional_result_filter;
    extern const SettingsOverflowMode distinct_overflow_mode;
    extern const SettingsString filter;
    extern const SettingsOverflowModeGroupBy group_by_overflow_mode;
    extern const SettingsOverflowMode join_overflow_mode;
    extern const SettingsDouble limit;
    extern const SettingsUInt64 max_bytes_in_join;
    extern const SettingsUInt64 max_bytes_in_set;
    extern const SettingsUInt64 max_bytes_to_read;
    extern const SettingsInt64 max_partitions_to_read;
    extern const SettingsUInt64 max_bytes_to_read_leaf;
    extern const SettingsUInt64 max_bytes_to_sort;
    extern const SettingsUInt64 max_bytes_to_transfer;
    extern const SettingsSeconds max_estimated_execution_time;
    extern const SettingsUInt64 max_execution_speed;
    extern const SettingsUInt64 max_execution_speed_bytes;
    extern const SettingsSeconds max_execution_time;
    extern const SettingsSeconds max_execution_time_leaf;
    extern const SettingsUInt64 max_local_read_bandwidth;
    extern const SettingsUInt64 max_network_bandwidth;
    extern const SettingsUInt64 max_network_bytes;
    extern const SettingsUInt64 max_remote_read_network_bandwidth;
    extern const SettingsUInt64 max_result_bytes;
    extern const SettingsUInt64 max_result_rows;
    extern const SettingsUInt64 max_rows_in_join;
    extern const SettingsUInt64 max_rows_in_set;
    extern const SettingsUInt64 max_rows_to_group_by;
    extern const SettingsUInt64 max_rows_to_read;
    extern const SettingsUInt64 max_rows_to_read_leaf;
    extern const SettingsUInt64 max_rows_to_sort;
    extern const SettingsUInt64 max_rows_to_transfer;
    extern const SettingsUInt64 min_execution_speed;
    extern const SettingsUInt64 min_execution_speed_bytes;
    extern const SettingsDouble offset;
    extern const SettingsString order;
    extern const SettingsUInt64 promql_max_points_per_series;
    extern const SettingsBool promql_push_down_label_matchers;
    extern const SettingsSeconds promql_range_query_cache_min_age;
    extern const SettingsSeconds promql_range_query_split_interval;
    extern const SettingsOverflowMode read_overflow_mode;
    extern const SettingsOverflowMode read_overflow_mode_leaf;
    extern const SettingsOverflowMode result_overflow_mode;
    extern const SettingsString select;
    extern const SettingsOverflowMode set_overflow_mode;
    extern const SettingsString sort;
    extern const SettingsOverflowMode sort_overflow_mode;
    extern const SettingsOverflowMode timeout_overflow_mode;
    extern const SettingsOverflowMode transfer_overflow_mode;
    extern const SettingsBool use_query_cache;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsInt64 max_partitions_to_read;
}

namespace
{

/// The SQL executed here is generated by the server from the PromQL request, so it is parsed as ClickHouse SQL
/// without parser limits, regardless of the `dialect` and the parser limits a request may set through URL parameters.
QueryFlags serverGeneratedQueryFlags()
{
    return QueryFlags{.parse_server_owned_query_without_limits = true};
}

constexpr UInt32 LOOKBACK_DELTA_SCALE = 9;

/// The maximum number of steps of a range query, the same as MAX_GRID_SIZE of the timeSeries* aggregate functions.
constexpr Int64 MAX_RANGE_QUERY_STEPS = 0xFFFFFF;

Decimal64 parsePrometheusLookbackDelta(const String & value, UInt32 time_scale)
{
    const auto high_precision_value = parseTimeSeriesDuration(value, LOOKBACK_DELTA_SCALE);
    if (high_precision_value <= 0 || time_scale >= LOOKBACK_DELTA_SCALE)
        return high_precision_value;

    const auto divisor = DecimalUtils::scaleMultiplier<Decimal64>(LOOKBACK_DELTA_SCALE - time_scale);
    auto timestamp_ticks = high_precision_value.value / divisor;
    if (high_precision_value.value % divisor)
        ++timestamp_ticks;

    return Decimal64{timestamp_ticks};
}

/// Rounds a timestamp down to a multiple of the interval, also before 1970.
Int128 roundDownToMultiple(Int128 value, Int128 interval)
{
    return value - ((value % interval) + interval) % interval;
}

/// Returns the first step at or after the multiple of the interval that follows `chunk_start`, or nothing if it's after the end.
/// Int128 keeps a huge step from overflowing.
std::optional<Int64> getNextChunkStart(const PrometheusQueryEvaluationSettings & settings, Int128 interval, Int64 chunk_start)
{
    const Int128 start = settings.start_time->value;
    const Int128 step = settings.step->value;
    const Int128 boundary = roundDownToMultiple(chunk_start, interval) + interval;
    const Int128 next_chunk_start = start + (boundary - start + step - 1) / step * step;
    if (next_chunk_start > settings.end_time->value)
        return {};
    return static_cast<Int64>(next_chunk_start);
}

/// Returns true if the query refers to its whole evaluation range, so evaluating it in chunks would change its result.
bool usesWholeEvaluationRange(const PrometheusQueryTree::Node & node)
{
    if (node.node_type == PrometheusQueryTree::NodeType::Offset)
    {
        auto at_modifier = static_cast<const PrometheusQueryTree::Offset &>(node).at_modifier;
        if (at_modifier == PrometheusQueryTree::Offset::AtModifier::Start || at_modifier == PrometheusQueryTree::Offset::AtModifier::End)
            return true;
    }
    else if (node.node_type == PrometheusQueryTree::NodeType::Function)
    {
        const auto & function_name = static_cast<const PrometheusQueryTree::Function &>(node).function_name;
        if (function_name == "start" || function_name == "end" || function_name == "range" || function_name == "step")
            return true;
    }

    for (const auto * child : node.children)
    {
        if (usesWholeEvaluationRange(*child))
            return true;
    }
    return false;
}

/// Returns true for a step-invariant aggregation with a non-step-invariant parameter, e.g. `topk(time() / 3600,
/// vector(1))`: the parameter is read at the first step of the converted range, which differs per chunk.
bool hasStepInvariantAggregationWithVaryingParameter(const PrometheusQueryTree & query_tree)
{
    return PrometheusQueryToSQL::StepInvariantSubtreesFinder(query_tree).hasStepInvariantAggregationWithVaryingParameter();
}

/// Returns true if `max_partitions_to_read` limits a read of a target of the TimeSeries table: each chunk of a split query would
/// count its partitions anew. The setting of the request applies if it's changed, otherwise the one of a MergeTree target,
/// including the remote MergeTree table behind a `Distributed` target. A remote table that is not local cannot be checked,
/// so such a target is treated as limited.
bool limitsPartitionsToRead(const StorageTimeSeries & storage, const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();
    if (settings[Setting::max_partitions_to_read].changed)
        return settings[Setting::max_partitions_to_read] > 0;
    for (auto kind : StorageTimeSeries::getTargetKinds())
    {
        if (auto target = storage.tryGetTargetTable(kind, context))
        {
            if (auto merge_tree = castStorage<MergeTreeData>(target, DeferredTable::Load))
            {
                if ((*merge_tree->getSettings())[MergeTreeSetting::max_partitions_to_read] > 0)
                    return true;
                continue;
            }
            if (auto distributed = castStorage<StorageDistributed>(target, DeferredTable::Load))
            {
                /// A same-named local table proves nothing about the remote table's settings: only look it
                /// up when this server is one of the cluster's shards, and treat remote-only targets as limited.
                auto cluster = distributed->tryGetCluster();
                const bool is_local_cluster = cluster && std::any_of(
                    cluster->getShardsInfo().begin(), cluster->getShardsInfo().end(),
                    [](const auto & shard) { return shard.isLocal(); });
                if (!is_local_cluster)
                    return true;
                auto remote = DatabaseCatalog::instance().tryGetTable(
                    StorageID{distributed->getRemoteDatabaseName(), distributed->getRemoteTableName()}, context);
                if (auto remote_merge_tree = remote ? castStorage<MergeTreeData>(remote, DeferredTable::Load) : nullptr)
                {
                    if ((*remote_merge_tree->getSettings())[MergeTreeSetting::max_partitions_to_read] > 0)
                        return true;
                    continue;
                }
                return true;
            }
        }
    }
    return false;
}

/// Returns true if the query can read samples newer than its evaluation time, because of a negative offset or an `@` modifier.
bool readsSamplesAfterEvaluationTime(const PrometheusQueryTree::Node & node)
{
    if (node.node_type == PrometheusQueryTree::NodeType::Offset)
    {
        const auto & offset_node = static_cast<const PrometheusQueryTree::Offset &>(node);
        if (offset_node.hasAtModifier() || (offset_node.offset_value && (offset_node.offset_value->value < 0)))
            return true;
    }

    for (const auto * child : node.children)
    {
        if (readsSamplesAfterEvaluationTime(*child))
            return true;
    }
    return false;
}

/// Makes a "SELECT [DISTINCT] <expressions> FROM (<subquery>) [LIMIT <limit>]" query.
ASTPtr makeSelectFromSubquery(ASTs select_list, ASTPtr subquery, bool distinct, std::optional<UInt64> limit)
{
    auto select_query = make_intrusive<ASTSelectQuery>();
    select_query->distinct = distinct;

    auto select_list_exp = make_intrusive<ASTExpressionList>();
    select_list_exp->children = std::move(select_list);
    select_query->setExpression(ASTSelectQuery::Expression::SELECT, std::move(select_list_exp));

    /// FROM (<subquery>)
    auto subquery_ast = make_intrusive<ASTSubquery>(std::move(subquery));
    auto table_exp = make_intrusive<ASTTableExpression>();
    table_exp->subquery = subquery_ast;
    table_exp->children.push_back(std::move(subquery_ast));

    auto table = make_intrusive<ASTTablesInSelectQueryElement>();
    table->table_expression = table_exp;
    table->children.push_back(std::move(table_exp));

    auto tables = make_intrusive<ASTTablesInSelectQuery>();
    tables->children.push_back(std::move(table));
    select_query->setExpression(ASTSelectQuery::Expression::TABLES, std::move(tables));

    if (limit)
        select_query->setExpression(ASTSelectQuery::Expression::LIMIT_LENGTH, make_intrusive<ASTLiteral>(*limit));

    /// Wrap the select query into ASTSelectWithUnionQuery, the form produced by the parser.
    auto select_with_union_query = make_intrusive<ASTSelectWithUnionQuery>();
    auto list_of_selects = make_intrusive<ASTExpressionList>();
    list_of_selects->children.push_back(std::move(select_query));
    select_with_union_query->children.push_back(std::move(list_of_selects));
    select_with_union_query->list_of_selects = select_with_union_query->children.back();
    return select_with_union_query;
}

/// Decodes a label name from the /api/v1/label/<name>/values URL path. Prometheus escapes label names
/// that are not legacy names ([a-zA-Z_][a-zA-Z0-9_]*) with the "values" scheme before putting them into
/// the path: a "U__" prefix, then "__" means a literal underscore and "_<hex>_" means the code point
/// with that value (e.g. the label "http.status" is requested as "U__http_2e_status").
/// Like UnescapeName in Prometheus, a name without the "U__" prefix or with a malformed escape sequence
/// is returned unchanged.
String unescapePrometheusLabelName(const String & name)
{
    static constexpr std::string_view prefix = "U__";
    if (!name.starts_with(prefix))
        return name;

    String result;
    result.reserve(name.size());

    size_t pos = prefix.size();
    while (pos < name.size())
    {
        if (name[pos] != '_')
        {
            result += name[pos];
            ++pos;
            continue;
        }

        /// "__" means a literal underscore.
        if (pos + 1 < name.size() && name[pos + 1] == '_')
        {
            result += '_';
            pos += 2;
            continue;
        }

        /// "_<hex>_" means the code point with that value. Prometheus accepts at most six hex digits here,
        /// enough to represent the largest Unicode code point.
        size_t closing = name.find('_', pos + 1);
        if (closing == String::npos || closing == pos + 1 || closing - (pos + 1) > 6)
            return name;

        UInt32 code_point = 0;
        for (size_t i = pos + 1; i < closing; ++i)
        {
            if (!isHexDigit(name[i]))
                return name;
            code_point = code_point * 16 + unhex(name[i]);
        }

        /// convertCodePointToUTF8 doesn't reject values outside the Unicode scalar range,
        /// including UTF-16 surrogate code points, so validate them beforehand.
        if (code_point > 0x10FFFF || UTF8::isSurrogateCodePoint(code_point))
            return name;

        char utf8_bytes[4];
        size_t utf8_length = UTF8::convertCodePointToUTF8(static_cast<int>(code_point), utf8_bytes, sizeof(utf8_bytes));
        result.append(utf8_bytes, utf8_length);
        pos = closing + 1;
    }
    return result;
}
}

PrometheusHTTPProtocolAPI::PrometheusHTTPProtocolAPI(ConstStoragePtr time_series_storage_, const ContextMutablePtr & context_)
    : WithMutableContext{context_}
    , time_series_storage(storagePtrToTimeSeries(time_series_storage_))
    , log(getLogger("PrometheusHTTPProtocolAPI"))
{
    checkTimeSeriesVersionSupportedByPromQL(*time_series_storage);
}

PrometheusHTTPProtocolAPI::~PrometheusHTTPProtocolAPI() = default;

void PrometheusHTTPProtocolAPI::executePromQLQuery(
    WriteBuffer & response,
    const Params & params,
    QueryFinishCallback query_finish_callback)
{
    PrometheusQueryEvaluationSettings evaluation_settings;
    evaluation_settings.time_series_storage_id = time_series_storage->getStorageID();
    evaluation_settings.time_series_version = time_series_storage->getVersion();
    auto time_series_metadata = time_series_storage->getInMemoryMetadataPtr(getContext(), false);
    const auto * samples_column_name = TimeSeriesColumnNames::getOuterSamples(evaluation_settings.time_series_version);
    evaluation_settings.table_timestamp_type = splitTimeSeriesType(time_series_metadata->columns.get(samples_column_name).type).first;
    evaluation_settings.time_scale = getPromQLResultTimestampScale(evaluation_settings.table_timestamp_type);
    evaluation_settings.time_zone = getPromQLResultTimeZone(evaluation_settings.table_timestamp_type);
    evaluation_settings.push_down_label_matchers = getContext()->getSettingsRef()[Setting::promql_push_down_label_matchers];
    const UInt32 time_scale = evaluation_settings.time_scale;

    if (!params.lookback_delta_param.empty())
    {
        const auto lookback_delta = parsePrometheusLookbackDelta(params.lookback_delta_param, time_scale);
        if (lookback_delta > 0)
            evaluation_settings.instant_selector_window = lookback_delta;
    }

    auto query_tree = std::make_shared<PrometheusQueryTree>();
    query_tree->parse(params.promql_query, time_scale);
    LOG_TRACE(log, "Parsed PromQL query: {}. Result type: {}", params.promql_query, query_tree->getResultType());

    if (params.type == Type::Instant)
    {
        evaluation_settings.mode = PrometheusQueryEvaluationMode::QUERY;
        if (params.time_param.empty())
        {
            evaluation_settings.use_current_time = true;
        }
        else
        {
            evaluation_settings.start_time = parseTimeSeriesTimestamp(params.time_param, time_scale);
            evaluation_settings.end_time = evaluation_settings.start_time;
            evaluation_settings.step = 0;
        }
    }
    else if (params.type == Type::Range)
    {
        evaluation_settings.mode = PrometheusQueryEvaluationMode::QUERY_RANGE;
        evaluation_settings.start_time = parseTimeSeriesTimestamp(params.start_param, time_scale);
        evaluation_settings.end_time = parseTimeSeriesTimestamp(params.end_param, time_scale);
        evaluation_settings.step = parseTimeSeriesDuration(params.step_param, time_scale);
        evaluation_settings.max_points_per_series = getContext()->getSettingsRef()[Setting::promql_max_points_per_series];

        /// A query shorter than the split interval isn't split, nor is a query with too many steps, which fails as without splitting.
        /// Settings that apply to the whole result, like result limits or `order`, don't let the query be split either.
        const auto & settings = getContext()->getSettingsRef();
        const auto split_interval_seconds = settings[Setting::promql_range_query_split_interval].totalSeconds();
        const Int128 split_interval = static_cast<Int128>(split_interval_seconds) * DecimalUtils::scaleMultiplier<Int64>(time_scale);
        const Int128 length = static_cast<Int128>(evaluation_settings.end_time->value) - evaluation_settings.start_time->value;
        const Int64 step = evaluation_settings.step->value;
        const bool has_whole_result_settings = settings[Setting::max_result_rows] || settings[Setting::max_result_bytes]
            || settings[Setting::limit] != 0 || settings[Setting::offset] != 0
            || !settings[Setting::select].value.empty() || !settings[Setting::order].value.empty()
            || !settings[Setting::sort].value.empty() || !settings[Setting::filter].value.empty()
            || !settings[Setting::additional_result_filter].value.empty();
        /// A GROUP BY, sorting, JOIN or set limit would see one chunk at a time, a read, network, bandwidth, transfer, speed or leaf time limit would start again for each chunk,
        /// and a time limit with `timeout_overflow_mode = 'break'` would stop elsewhere, so they don't let the query be split either.
        const bool has_whole_query_limits = settings[Setting::max_rows_to_group_by] || settings[Setting::max_rows_to_sort]
            || settings[Setting::max_bytes_to_sort] || settings[Setting::max_rows_in_join] || settings[Setting::max_bytes_in_join]
            || settings[Setting::max_rows_in_set] || settings[Setting::max_bytes_in_set] || settings[Setting::max_network_bytes]
            || settings[Setting::max_rows_to_transfer] || settings[Setting::max_bytes_to_transfer]
            || settings[Setting::max_rows_to_read] || settings[Setting::max_bytes_to_read]
            || settings[Setting::max_rows_to_read_leaf] || settings[Setting::max_bytes_to_read_leaf]
            || settings[Setting::max_execution_time_leaf].totalMicroseconds() != 0
            || settings[Setting::min_execution_speed] || settings[Setting::min_execution_speed_bytes]
            || settings[Setting::max_execution_speed] || settings[Setting::max_execution_speed_bytes]
            || settings[Setting::max_network_bandwidth] || settings[Setting::max_remote_read_network_bandwidth]
            || settings[Setting::max_local_read_bandwidth]
            || settings[Setting::max_estimated_execution_time].totalMicroseconds() != 0
            || (settings[Setting::max_execution_time].totalMicroseconds() != 0
                && settings[Setting::timeout_overflow_mode] != OverflowMode::THROW);
        if (split_interval > 0 && split_interval <= length && step > 0 && length / step < MAX_RANGE_QUERY_STEPS
            && !has_whole_result_settings && !has_whole_query_limits && !limitsPartitionsToRead(*time_series_storage, getContext())
            && getNextChunkStart(evaluation_settings, split_interval, evaluation_settings.start_time->value)
            && !usesWholeEvaluationRange(*query_tree->getRoot())
            && !hasStepInvariantAggregationWithVaryingParameter(*query_tree))
        {
            /// The whole request is converted first, so a check of the converter sees the whole range and not only one chunk.
            (void)PrometheusQueryToSQL::Converter{query_tree, evaluation_settings}.getSQL();
            executeRangeQueryInChunks(response, query_tree, evaluation_settings, split_interval, query_finish_callback);
            return;
        }
    }

    PrometheusQueryToSQL::Converter converter{query_tree, evaluation_settings};
    auto sql_query = converter.getSQL();

    chassert(sql_query);
    LOG_TRACE(log, "SQL query to execute:\n{}", sql_query->formatForLogging());

    auto query_context = makeQueryContext();
    auto [ast, io] = executeQuery(sql_query->formatWithSecretsOneLine(), query_context, serverGeneratedQueryFlags(), QueryProcessingStage::Complete);

    try
    {
        PullingAsyncPipelineExecutor executor(io.pipeline);

        /// Mind using the getResultType() method from PrometheusQueryToSQL::Converter, not from the PrometheusQueryTree.
        writeQueryResponse(response, executor, converter.getResultType());

        /// Store the buffered result in the query result cache now (no-op if no cache writers exist in the pipeline):
        /// the executor's destructor cancels the pipeline processors, after which the pending write would be discarded.
        io.pipeline.finalizeWriteInQueryResultCache();
    }
    catch (...)
    {
        io.onException();
        throw;
    }

    /// Release the query slot early so a slow client draining the response does not keep occupying it,
    /// then flush the response (query_finish_callback) and record QueryFinish.
    finishExecutedQuery(io, query_finish_callback);
}

ContextMutablePtr PrometheusHTTPProtocolAPI::makeQueryContext() const
{
    /// Isolate the settings required by generated PromQL from the request context.
    auto query_context = Context::createCopy(getContext());
    StoragePrometheusQuery::applySettingsForPrometheusQuery(*query_context);
    return query_context;
}

void PrometheusHTTPProtocolAPI::executeRangeQueryInChunks(
    WriteBuffer & response,
    const std::shared_ptr<const PrometheusQueryTree> & query_tree,
    const PrometheusQueryEvaluationSettings & evaluation_settings,
    Int128 interval,
    QueryFinishCallback query_finish_callback)
{
    const auto & settings = getContext()->getSettingsRef();
    const auto scale_multiplier = DecimalUtils::scaleMultiplier<Int64>(evaluation_settings.time_scale);
    const Int64 step = evaluation_settings.step->value;

    const auto cache_min_age = settings[Setting::promql_range_query_cache_min_age].totalSeconds();
    /// `use_query_cache` changed to 0 by the profile or the request caches no chunk.
    /// A limit with a non-throw overflow mode could cut a chunk short, and the query cache refuses such a query.
    const bool can_cache = !(settings[Setting::use_query_cache].changed && !settings[Setting::use_query_cache])
        && !readsSamplesAfterEvaluationTime(*query_tree->getRoot())
        && settings[Setting::read_overflow_mode] == OverflowMode::THROW
        && settings[Setting::read_overflow_mode_leaf] == OverflowMode::THROW
        && settings[Setting::group_by_overflow_mode] == OverflowMode::THROW
        && settings[Setting::sort_overflow_mode] == OverflowMode::THROW
        && settings[Setting::result_overflow_mode] == OverflowMode::THROW
        && settings[Setting::timeout_overflow_mode] == OverflowMode::THROW
        && settings[Setting::set_overflow_mode] == OverflowMode::THROW
        && settings[Setting::join_overflow_mode] == OverflowMode::THROW
        && settings[Setting::transfer_overflow_mode] == OverflowMode::THROW
        && settings[Setting::distinct_overflow_mode] == OverflowMode::THROW;
    const Int64 cache_max_end_seconds = time(nullptr) - cache_min_age;

    /// Each chunk is a separate query with the whole time limit, so the time limit of the request is checked every 100 ms while a chunk runs.
    ExecutionSpeedLimits limits;
    limits.max_execution_time = settings[Setting::max_execution_time];
    const UInt64 pull_timeout_ms = (limits.max_execution_time != 0) ? 100 : 0;
    Stopwatch watch;

    /// A series is written once with the samples of all chunks, so the results of all chunks are kept until the response is written.
    std::vector<Blocks> chunks;
    std::optional<Int64> chunk_start = evaluation_settings.start_time->value;
    while (chunk_start)
    {
        const auto next_chunk_start = getNextChunkStart(evaluation_settings, interval, *chunk_start);
        auto chunk_settings = evaluation_settings;
        chunk_settings.start_time = DateTime64{*chunk_start};
        if (next_chunk_start)
            chunk_settings.end_time = DateTime64{*next_chunk_start - step};

        PrometheusQueryToSQL::Converter converter{query_tree, chunk_settings};
        auto sql_query = converter.getSQL();
        LOG_TRACE(log, "SQL query to execute for chunk {}:\n{}", chunks.size() + 1, sql_query->formatForLogging());

        /// These settings don't change the result of a chunk, so they must not be a part of its key in the query cache.
        auto query_context = makeQueryContext();
        /// A chunk is its own query, so the tags it collects are freed when it finishes.
        query_context->makeQueryContext();
        query_context->resetSettingsToDefaultValue({"promql_range_query_split_interval", "promql_range_query_cache_min_age"});

        /// A chunk uses the query cache only if it's eligible, even if the request sets `use_query_cache = 1`.
        bool use_query_cache = false;
        if (cache_min_age > 0)
        {
            /// Only a chunk covering a whole interval is requested again, a chunk cut by the start or the end of the query is not.
            auto is_first_step_of_interval = [&](Int128 timestamp)
            {
                return roundDownToMultiple(timestamp - step, interval) != roundDownToMultiple(timestamp, interval);
            };
            const Int64 chunk_end = chunk_settings.end_time->value;
            const bool whole_interval
                = is_first_step_of_interval(*chunk_start) && is_first_step_of_interval(static_cast<Int128>(chunk_end) + step);
            use_query_cache = can_cache && whole_interval && (chunk_end / scale_multiplier < cache_max_end_seconds);
        }
        query_context->setSetting("use_query_cache", use_query_cache);
        if (use_query_cache)
        {
            query_context->setSetting("query_cache_nondeterministic_function_handling", String("save"));
            /// A subquery of the generated SQL fills or reads the tags of its own query, so it must not come from the query cache.
            query_context->setSetting("query_cache_for_subqueries", false);
        }

        auto [ast, io] = executeQuery(sql_query->formatWithSecretsOneLine(), query_context, serverGeneratedQueryFlags(), QueryProcessingStage::Complete);

        try
        {
            PullingAsyncPipelineExecutor executor(io.pipeline);
            Blocks & chunk = chunks.emplace_back();
            Block block;
            while (executor.pull(block, pull_timeout_ms))
            {
                if (block.rows() > 0)
                    chunk.push_back(std::move(block));
                limits.checkTimeLimit(watch.elapsedNanoseconds(), OverflowMode::THROW);
            }
            io.pipeline.finalizeWriteInQueryResultCache();
        }
        catch (...)
        {
            io.onException();
            throw;
        }

        if (!next_chunk_start)
        {
            /// The last chunk stays in the process list while the chunks are merged, so `KILL QUERY` can stop the merge.
            const auto query_status = query_context->getProcessListElementSafe();
            auto check_limits = [&]
            {
                limits.checkTimeLimit(watch.elapsedNanoseconds(), OverflowMode::THROW);
                if (query_status)
                    query_status->throwIfKilled();
            };
            try
            {
                FailPointInjection::pauseFailPoint(FailPoints::prometheus_range_query_pause_before_merge);
                check_limits();
                writeQueryResponseHeader(response, PrometheusQueryResultType::RANGE_VECTOR);
                writeQueryResponseRangeVectorChunks(response, chunks, check_limits);
                check_limits();
                writeQueryResponseFooter(response);
            }
            catch (...)
            {
                io.onException();
                throw;
            }
            finishExecutedQuery(io, query_finish_callback);
            return;
        }

        finishExecutedQuery(io, {});

        /// The chunks share the thread group of the request, and a chunk is charged to the quotas with the counters of the group,
        /// so they start from zero for the next chunk. The memory tracker of the group still accounts the whole request.
        /// This thread finalizes its counters again for the next chunk, so its usage there, including the merge, is charged too.
        if (auto thread_group = CurrentThread::getGroup())
        {
            thread_group->performance_counters.resetCounters();
            CurrentThread::get().restartPerformanceCounters();
        }

        limits.checkTimeLimit(watch.elapsedNanoseconds(), OverflowMode::THROW);
        chunk_start = next_chunk_start;
    }
}

void PrometheusHTTPProtocolAPI::writeQueryResponseRangeVectorChunks(
    WriteBuffer & response, const std::vector<Blocks> & chunks, const std::function<void()> & check_time_limit)
{
    struct Position
    {
        size_t block = 0;
        size_t row = 0;
    };
    std::vector<Position> positions(chunks.size());

    auto get_tags = [&](size_t chunk) -> const IColumn &
    {
        const auto & block = chunks[chunk][positions[chunk].block];
        return *block.getByName(TimeSeriesColumnNames::Tags).column;
    };

    bool first_series = true;
    while (true)
    {
        /// Find the chunk whose current series has the smallest tags, like ORDER BY tags in the SQL of each chunk.
        std::optional<size_t> min_chunk;
        for (size_t i = 0; i != chunks.size(); ++i)
        {
            if (positions[i].block == chunks[i].size())
                continue;
            if (!min_chunk || get_tags(i).compareAt(positions[i].row, positions[*min_chunk].row, get_tags(*min_chunk), 1) < 0)
                min_chunk = i;
        }

        if (!min_chunk)
            break;

        const Block & min_block = chunks[*min_chunk][positions[*min_chunk].block];
        const size_t min_row = positions[*min_chunk].row;
        const auto & min_tags = get_tags(*min_chunk);

        if (!first_series)
            writeString(",", response);
        first_series = false;

        writeString(R"({"metric":)", response);
        writeTags(response, min_block, min_row);
        writeString(R"(,"values":[)", response);

        /// Chunks before `min_chunk` have greater tags, the next ones may have the same series.
        bool need_comma = false;
        for (size_t i = *min_chunk; i != chunks.size(); ++i)
        {
            auto & position = positions[i];
            if ((position.block == chunks[i].size()) || (get_tags(i).compareAt(position.row, min_row, min_tags, 1) != 0))
                continue;

            check_time_limit();
            writeSamples(response, chunks[i][position.block], position.row, need_comma);

            if (++position.row == chunks[i][position.block].rows())
            {
                ++position.block;
                position.row = 0;
            }
        }

        writeString("]}", response);
    }
}

void PrometheusHTTPProtocolAPI::writeQueryResponse(
    WriteBuffer & response, PullingAsyncPipelineExecutor & pulling_executor, PrometheusQueryResultType result_type)
{
    /// Pull until the first non-empty block is ready before writing the header
    /// because pulling_executor.pull() can throw an exception and it's better to catch it early and write
    /// the correct error header {"status":"error", ...} in PrometheusRequestHandler::QueryImpl.
    bool has_output = false;
    Block block;
    while (pulling_executor.pull(block))
    {
        if (block.rows() > 0)
        {
            has_output = true;
            break;
        }
    }

    writeQueryResponseHeader(response, result_type);

    if (has_output)
    {
        writeQueryResponseBlock(response, result_type, block, /*first=*/ true);

        while (pulling_executor.pull(block))
        {
            if (block.rows() > 0)
                writeQueryResponseBlock(response, result_type, block, /*first=*/ false);
        }
    }

    writeQueryResponseFooter(response);
}

void PrometheusHTTPProtocolAPI::writeQueryResponseHeader(WriteBuffer & response, PrometheusQueryResultType result_type)
{
    std::string_view result_type_str;
    switch (result_type)
    {
        case PrometheusQueryTree::ResultType::SCALAR:
            result_type_str = "scalar";
            break;
        case PrometheusQueryTree::ResultType::STRING:
            result_type_str = "string";
            break;
        case PrometheusQueryTree::ResultType::INSTANT_VECTOR:
            result_type_str = "vector";
            break;
        case PrometheusQueryTree::ResultType::RANGE_VECTOR:
            result_type_str = "matrix";
            break;
    }
    chassert(!result_type_str.empty());
    writeString(R"({"status":"success","data":{"resultType":")", response);
    writeString(result_type_str, response);
    writeString(R"(","result":[)", response);
}

void PrometheusHTTPProtocolAPI::writeQueryResponseFooter(WriteBuffer & response)
{
    writeString("]}}", response);
}

void PrometheusHTTPProtocolAPI::writeQueryResponseBlock(WriteBuffer & response, PrometheusQueryResultType result_type, const Block & result_block, bool first)
{
    LOG_TRACE(log, "Prometheus: Writing {} result ({} rows)", result_type, result_block.rows());

    switch (result_type)
    {
        case PrometheusQueryTree::ResultType::SCALAR:
        {
            writeQueryResponseScalarBlock(response, result_block, first);
            return;
        }
        case PrometheusQueryTree::ResultType::STRING:
        {
            writeQueryResponseStringBlock(response, result_block, first);
            return;
        }
        case PrometheusQueryTree::ResultType::INSTANT_VECTOR:
        {
            writeQueryResponseInstantVectorBlock(response, result_block, first);
            return;
        }
        case PrometheusQueryTree::ResultType::RANGE_VECTOR:
        {
            writeQueryResponseRangeVectorBlock(response, result_block, first);
            return;
        }
    }
    UNREACHABLE();
}

void PrometheusHTTPProtocolAPI::writeQueryResponseScalarBlock(WriteBuffer & response, const Block & result_block, bool first)
{
    if (!first || (result_block.rows() > 1))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Prometheus query outputs multiple rows but expected to return a scalar");

    // Write timestamp
    const auto & timestamp_column = result_block.getByName(TimeSeriesColumnNames::Timestamp).column;
    auto timestamp_data_type = result_block.getByName(TimeSeriesColumnNames::Timestamp).type;
    UInt32 timestamp_scale = tryGetDecimalScale(*timestamp_data_type).value_or(0);
    DateTime64 timestamp = timestamp_column->getInt(0);
    writeTimestamp(response, timestamp, timestamp_scale);

    writeString(",", response);

    // Write value
    const auto & scalar_column = result_block.getByName(TimeSeriesColumnNames::Value).column;
    Float64 value = scalar_column->getFloat64(0);
    writeString("\"", response);
    writeScalar(response, value);
    writeString("\"", response);
}

void PrometheusHTTPProtocolAPI::writeQueryResponseStringBlock(WriteBuffer & response, const Block & result_block, bool first)
{
    if (!first || (result_block.rows() > 1))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Prometheus query outputs multiple rows but expected to return a string");

    // Write timestamp
    const auto & timestamp_column = result_block.getByName(TimeSeriesColumnNames::Timestamp).column;
    auto timestamp_data_type = result_block.getByName(TimeSeriesColumnNames::Timestamp).type;
    UInt32 timestamp_scale = tryGetDecimalScale(*timestamp_data_type).value_or(0);
    DateTime64 timestamp = timestamp_column->getInt(0);
    writeTimestamp(response, timestamp, timestamp_scale);

    writeString(",", response);

    // Write value
    const auto & string_column = result_block.getByName(TimeSeriesColumnNames::Value).column;
    auto value = string_column->getDataAt(0);
    writeJSONString(value, response, format_settings);
}

void PrometheusHTTPProtocolAPI::writeQueryResponseInstantVectorBlock(WriteBuffer & response, const Block & result_block, bool first)
{
    if (result_block.rows() == 0)
        return;

    const auto & timestamp_column = result_block.getByName(TimeSeriesColumnNames::Timestamp).column;
    auto timestamp_data_type = result_block.getByName(TimeSeriesColumnNames::Timestamp).type;
    UInt32 timestamp_scale = tryGetDecimalScale(*timestamp_data_type).value_or(0);
    const auto & value_column = result_block.getByName(TimeSeriesColumnNames::Value).column;

    WriteBufferFromOwnString timestamp_buffer;
    writeTimestamp(timestamp_buffer, timestamp_column->getInt(0), timestamp_scale);
    const std::string_view timestamp_text = timestamp_buffer.stringView();

    bool need_comma = !first;

    for (size_t i = 0; i < result_block.rows(); ++i)
    {
        if (need_comma)
            writeString(",", response);

        writeString("{", response);

        // Write metric labels
        writeString(R"("metric":)", response);
        writeTags(response, result_block, i);

        writeString(",", response);

        // Write value [timestamp, "value"]
        writeString("\"value\":[", response);

        // Write timestamp
        writeString(timestamp_text, response);

        writeString(",", response);

        // Write value
        Float64 value = value_column->getFloat64(i);
        writeString("\"", response);
        writeScalar(response, value);
        writeString("\"", response);

        writeString("]}", response);
        need_comma = true;
    }
}

void PrometheusHTTPProtocolAPI::writeQueryResponseRangeVectorBlock(WriteBuffer & response, const Block & result_block, bool first)
{
    bool need_comma = !first;

    for (size_t i = 0; i < result_block.rows(); ++i)
    {
        if (need_comma)
            writeString(",", response);

        writeString("{", response);

        // Write labels
        writeString(R"("metric":)", response);
        writeTags(response, result_block, i);
        writeString(",", response);

        // Extract time series data
        writeString(R"("values":[)", response);
        bool need_sample_comma = false;
        writeSamples(response, result_block, i, need_sample_comma);
        writeString("]}", response);
        need_comma = true;
    }
}

void PrometheusHTTPProtocolAPI::writeSamples(WriteBuffer & response, const Block & result_block, size_t row_index, bool & need_comma)
{
    const auto & time_series_column_with_type
        = result_block.getByName(TimeSeriesColumnNames::getOuterSamples(time_series_storage->getVersion()));
    const auto & time_series_column = time_series_column_with_type.column;
    const auto & array_column = typeid_cast<const ColumnArray &>(*time_series_column);
    const auto & offsets = array_column.getOffsets();
    const auto & tuple_column = typeid_cast<const ColumnTuple &>(array_column.getData());
    const auto & timestamp_column = tuple_column.getColumn(0);
    const auto & value_column = tuple_column.getColumn(1);

    auto timestamp_data_type
        = typeid_cast<const DataTypeTuple &>(
              *typeid_cast<const DataTypeArray &>(*time_series_column_with_type.type).getNestedType())
              .getElement(0);

    UInt32 timestamp_scale = tryGetDecimalScale(*timestamp_data_type).value_or(0);

    size_t start = (row_index == 0) ? 0 : offsets[static_cast<ssize_t>(row_index) - 1];
    size_t end = offsets[row_index];

    for (size_t j = start; j < end; ++j)
    {
        if (need_comma)
            writeString(",", response);

        writeString("[", response);
        DateTime64 timestamp = timestamp_column.getInt(j);
        writeTimestamp(response, timestamp, timestamp_scale);
        writeString(",\"", response);
        Float64 value = value_column.getFloat64(j);
        writeScalar(response, value);
        writeString("\"]", response);
        need_comma = true;
    }
}


ASTPtr PrometheusHTTPProtocolAPI::makeSeriesIDsQuery(
    const Strings & match_params,
    const String & start_param,
    const String & end_param)
{
    auto time_series_metadata = time_series_storage->getInMemoryMetadataPtr(getContext(), false);
    const auto * samples_column_name = TimeSeriesColumnNames::getOuterSamples(time_series_storage->getVersion());
    auto table_timestamp_type = splitTimeSeriesType(time_series_metadata->columns.get(samples_column_name).type).first;
    auto tags_table = time_series_storage->getTargetTable(ViewTarget::Tags, getContext());
    auto tags_table_metadata = tags_table->getInMemoryMetadataPtr(getContext(), false);
    auto table_id_type = tags_table_metadata->columns.get(TimeSeriesColumnNames::ID).type;
    const UInt32 time_scale = getPromQLResultTimestampScale(table_timestamp_type);

    /// The optional `start` and `end` parameters are parsed the same way as on the query endpoints.
    std::optional<DateTime64> min_time;
    std::optional<DateTime64> max_time;
    if (!start_param.empty())
        min_time = parseTimeSeriesTimestamp(start_param, time_scale);
    if (!end_param.empty())
        max_time = parseTimeSeriesTimestamp(end_param, time_scale);
    if (min_time && max_time && (*max_time < *min_time))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "'start' must not be greater than 'end'");

    /// Like the query path, the series are filtered by their stored time ranges; without stored time ranges the range is ignored (a superset is allowed).
    auto time_series_settings = time_series_storage->getStorageSettings();

    auto tags_table_id = tags_table->getStorageID();

    /// Each `match[]` value must be an instant selector; the result is the union of the series matched by each selector.
    ASTs selects;
    for (const auto & match_param : match_params)
    {
        PrometheusQueryTree selector;
        String error_message;
        if (!selector.tryParse(match_param, time_scale, &error_message))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse the value {} of the 'match[]' parameter: {}",
                            quoteString(match_param), error_message);

        const auto * root = selector.getRoot();
        if (!root || (root->node_type != PrometheusQueryTree::NodeType::InstantSelector))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value {} of the 'match[]' parameter is not an instant selector",
                            quoteString(match_param));

        const auto & matchers = typeid_cast<const PrometheusQueryTree::InstantSelector &>(*root).matchers;
        if (matchers.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value {} of the 'match[]' parameter must contain at least one matcher",
                            quoteString(match_param));

        selects.push_back(StorageTimeSeriesSelector::makeSelectIDsQuery(
            *time_series_storage, tags_table_id, *time_series_settings, table_timestamp_type, table_id_type, matchers, min_time, max_time, time_scale, getContext()));
    }

    return makeASTUnionAll(std::move(selects));
}


void PrometheusHTTPProtocolAPI::getSeries(
    WriteBuffer & response,
    const Strings & match_params,
    const String & start_param,
    const String & end_param,
    UInt64 limit,
    QueryFinishCallback query_finish_callback)
{
    /// Prometheus requires at least one `match[]` selector here; without it the endpoint would scan the whole tags table.
    if (match_params.empty())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The Prometheus /api/v1/series endpoint requires at least one 'match[]' series selector");

    auto series_ids_query = makeSeriesIDsQuery(match_params, start_param, end_param);

    /// SELECT DISTINCT timeSeriesIdToTags(series_id) AS tags FROM (<series_ids_query>) [LIMIT <limit> + 1]
    /// timeSeriesIdToTags returns the tags registered by the inner query (including `__name__`); `DISTINCT` dedups, and one extra row detects truncation.
    auto tags_expression = makeASTFunction("timeSeriesIdToTags", make_intrusive<ASTIdentifier>("series_id"));
    tags_expression->setAlias(TimeSeriesColumnNames::Tags);

    std::optional<UInt64> sql_limit;
    if (limit)
        sql_limit = limit + 1;

    auto sql_query = makeSelectFromSubquery({std::move(tags_expression)}, std::move(series_ids_query), /* distinct = */ true, sql_limit);

    LOG_TRACE(log, "SQL query to execute:\n{}", sql_query->formatForLogging());

    auto query_context = Context::createCopy(getContext());
    /// The generated query names resolved tables: they are read as written.
    query_context->setAllowCompoundTableIdentifierQualification(false);
    StorageTimeSeriesSelector::applySettingsForSelectIDsQuery(*query_context);
    auto [ast, io] = executeQuery(sql_query->formatWithSecretsOneLine(), query_context, serverGeneratedQueryFlags(), QueryProcessingStage::Complete);

    try
    {
        PullingAsyncPipelineExecutor executor(io.pipeline);

        /// Pull the first non-empty block before writing the header so an early exception still produces the correct error response.
        bool has_output = false;
        Block block;
        while (executor.pull(block))
        {
            if (block.rows() > 0)
            {
                has_output = true;
                break;
            }
        }

        writeString(R"({"status":"success","data":[)", response);

        UInt64 written = 0;
        bool truncated = false;

        auto write_block = [&](const Block & result_block)
        {
            for (size_t i = 0; i < result_block.rows(); ++i)
            {
                if (limit && (written == limit))
                {
                    truncated = true;
                    return;
                }
                if (written)
                    writeString(",", response);
                writeTags(response, result_block, i);
                ++written;
            }
        };

        if (has_output)
        {
            write_block(block);
            while (!truncated && executor.pull(block))
            {
                if (block.rows() > 0)
                    write_block(block);
            }
        }

        if (truncated)
            writeString(R"(],"warnings":["results truncated due to limit"]})", response);
        else
            writeString("]}", response);

        /// Finalize the query result cache write before the executor's destructor cancels the pipeline; a truncated (incomplete) result must not be cached.
        if (!truncated)
            io.pipeline.finalizeWriteInQueryResultCache();
    }
    catch (...)
    {
        io.onException();
        throw;
    }

    /// Release the query slot early, flush the response and record QueryFinish.
    finishExecutedQuery(io, query_finish_callback);
}

void PrometheusHTTPProtocolAPI::getMetadata(
    WriteBuffer & response,
    const String & metric_param,
    Int64 limit,
    Int64 limit_per_metric,
    QueryFinishCallback query_finish_callback)
{
    const auto time_series_storage_id = time_series_storage->getStorageID();

    const char * metric_family_column_name = TimeSeriesColumnNames::getInnerMetricFamily(time_series_storage->getVersion());

    /// The metric families target table may declare its columns as String, LowCardinality(String) or Nullable(String),
    /// so normalize them to plain strings with NULL meaning an empty string.
    auto normalize_column = [](const char * column_name)
    {
        return makeASTFunction(
            "ifNull",
            makeASTFunction("toString", make_intrusive<ASTIdentifier>(column_name)),
            make_intrusive<ASTLiteral>(String{}));
    };

    /// groupUniqArray() deduplicates the metadata entries of each metric family: the metric families target table typically
    /// contains duplicate rows until they're merged. With `limit_per_metric` set it also caps the number of entries
    /// per family, choosing an arbitrary subset like Prometheus does. arraySort() and ORDER BY make the result deterministic.
    auto group_uniq_array = makeASTFunction(
        "groupUniqArray",
        makeASTFunction(
            "tuple",
            normalize_column(TimeSeriesColumnNames::Type),
            normalize_column(TimeSeriesColumnNames::Help),
            normalize_column(TimeSeriesColumnNames::Unit)));
    if (limit_per_metric > 0)
        group_uniq_array = addParametersToAggregateFunction(std::move(group_uniq_array), make_intrusive<ASTLiteral>(limit_per_metric));

    /// The alias must differ from the names of the columns of the metric families target table, otherwise the GROUP BY key
    /// below would refer to the alias instead of the column.
    auto metric_family = normalize_column(metric_family_column_name);
    metric_family->setAlias("__metric_family");
    auto metadata_entries = makeASTFunction("arraySort", std::move(group_uniq_array));
    metadata_entries->setAlias("metadata");

    /// SELECT ifNull(toString(metric_family), '') AS __metric_family, arraySort(groupUniqArray(...)) AS metadata
    /// FROM timeSeriesMetricFamilies(database, table) [WHERE metric_family = metric]
    /// GROUP BY ... ORDER BY ... [LIMIT limit]
    PrometheusQueryToSQL::SelectQueryBuilder builder;
    builder.select_list.push_back(std::move(metric_family));
    builder.select_list.push_back(std::move(metadata_entries));
    builder.from_table_function = makeASTFunction(
        "timeSeriesMetricFamilies",
        make_intrusive<ASTLiteral>(time_series_storage_id.getDatabaseName()),
        make_intrusive<ASTLiteral>(time_series_storage_id.getTableName()));

    /// Filter on the raw column so the primary key of the metric families target table can be used.
    if (!metric_param.empty())
        builder.where = makeASTFunction(
            "equals",
            make_intrusive<ASTIdentifier>(metric_family_column_name),
            make_intrusive<ASTLiteral>(metric_param));

    builder.group_by.push_back(normalize_column(metric_family_column_name));
    builder.order_by.push_back(normalize_column(metric_family_column_name));
    builder.order_direction = 1;

    /// LIMIT 0 returns an empty result, matching how Prometheus handles `limit=0`.
    if (limit >= 0)
        builder.limit = static_cast<size_t>(limit);

    auto sql_query = builder.getSelectQuery();

    LOG_TRACE(log, "SQL query to execute:\n{}", sql_query->formatForLogging());

    auto [ast, io] = executeQuery(sql_query->formatWithSecretsOneLine(), getContext(), serverGeneratedQueryFlags(), QueryProcessingStage::Complete);

    try
    {
        PullingAsyncPipelineExecutor executor(io.pipeline);

        /// Pull the first non-empty block before writing the header so an early exception still produces the correct error response.
        bool has_output = false;
        Block block;
        while (executor.pull(block))
        {
            if (block.rows() > 0)
            {
                has_output = true;
                break;
            }
        }

        writeString(R"({"status":"success","data":{)", response);

        bool first_metric_family = true;

        auto write_block = [&](const Block & result_block)
        {
            const auto & metric_family_column = *result_block.getByName("__metric_family").column;
            const auto & metadata_column = typeid_cast<const ColumnArray &>(*result_block.getByName("metadata").column);
            const auto & offsets = metadata_column.getOffsets();
            const auto & entry_column = typeid_cast<const ColumnTuple &>(metadata_column.getData());
            const auto & type_column = entry_column.getColumn(0);
            const auto & help_column = entry_column.getColumn(1);
            const auto & unit_column = entry_column.getColumn(2);

            for (size_t i = 0; i < result_block.rows(); ++i)
            {
                if (!first_metric_family)
                    writeString(",", response);
                first_metric_family = false;

                writeJSONString(metric_family_column.getDataAt(i), response, format_settings);
                writeString(":[", response);

                size_t start = (i == 0) ? 0 : offsets[static_cast<ssize_t>(i) - 1];
                size_t end = offsets[i];

                for (size_t j = start; j < end; ++j)
                {
                    if (j > start)
                        writeString(",", response);

                    writeString(R"({"type":)", response);
                    writeJSONString(type_column.getDataAt(j), response, format_settings);
                    writeString(R"(,"help":)", response);
                    writeJSONString(help_column.getDataAt(j), response, format_settings);
                    writeString(R"(,"unit":)", response);
                    writeJSONString(unit_column.getDataAt(j), response, format_settings);
                    writeString("}", response);
                }

                writeString("]", response);
            }
        };

        if (has_output)
        {
            write_block(block);
            while (executor.pull(block))
            {
                if (block.rows() > 0)
                    write_block(block);
            }
        }

        writeString("}}", response);

        /// Finalize the query result cache write before the executor's destructor cancels the pipeline.
        io.pipeline.finalizeWriteInQueryResultCache();
    }
    catch (...)
    {
        io.onException();
        throw;
    }

    /// Release the query slot early, flush the response and record QueryFinish.
    finishExecutedQuery(io, query_finish_callback);
}

void PrometheusHTTPProtocolAPI::getLabels(
    WriteBuffer & response,
    const Strings & match_params,
    const String & start_param,
    const String & end_param,
    UInt64 limit,
    QueryFinishCallback query_finish_callback)
{
    /// SELECT arraySort(groupUniqArrayArray(mapKeys(timeSeriesIdToTags(series_id)))) AS labels FROM (<series_ids_query>)
    /// timeSeriesIdToTags returns the tags registered by the inner query (including `__name__`), so the label names
    /// are the keys of the returned map; groupUniqArrayArray dedups them across all the matched series,
    /// and arraySort returns them in sorted order like Prometheus does.
    auto labels_expression = makeASTFunction(
        "arraySort",
        makeASTFunction(
            "groupUniqArrayArray",
            makeASTFunction("mapKeys", makeASTFunction("timeSeriesIdToTags", make_intrusive<ASTIdentifier>("series_id")))));

    getLabelsOrLabelValues(response, std::move(labels_expression), match_params, start_param, end_param, limit, query_finish_callback);
}

void PrometheusHTTPProtocolAPI::getLabelValues(
    WriteBuffer & response,
    const String & label_name_param,
    const Strings & match_params,
    const String & start_param,
    const String & end_param,
    UInt64 limit,
    QueryFinishCallback query_finish_callback)
{
    /// Prometheus escapes label names that are not legacy names in the URL path,
    /// so decode the parameter before comparing it with the stored tag names.
    String label_name = unescapePrometheusLabelName(label_name_param);
    if (label_name.empty() || !UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(label_name.data()), label_name.size()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid label name {}", quoteString(label_name_param));

    /// SELECT arraySort(groupUniqArrayArray(arrayFilter(value -> value != '', [timeSeriesIdToTags(series_id)[<label_name>]]))) AS labels
    /// FROM (<series_ids_query>)
    /// timeSeriesIdToTags returns the map of the tags registered by the inner query (including `__name__`),
    /// so the value of the requested label is the element of this map with the label name as its key.
    /// An empty value means an absent label in Prometheus, so it's never returned.
    auto label_value = makeASTFunction(
        "arrayElement",
        makeASTFunction("timeSeriesIdToTags", make_intrusive<ASTIdentifier>("series_id")),
        make_intrusive<ASTLiteral>(label_name));

    auto non_empty_label_values = makeASTFunction(
        "arrayFilter",
        makeASTLambda(
            {"value"}, makeASTFunction("notEquals", make_intrusive<ASTIdentifier>("value"), make_intrusive<ASTLiteral>(String{}))),
        makeASTFunction("array", std::move(label_value)));

    auto values_expression = makeASTFunction("arraySort", makeASTFunction("groupUniqArrayArray", std::move(non_empty_label_values)));

    getLabelsOrLabelValues(response, std::move(values_expression), match_params, start_param, end_param, limit, query_finish_callback);
}

void PrometheusHTTPProtocolAPI::getLabelsOrLabelValues(
    WriteBuffer & response,
    ASTPtr array_expression,
    const Strings & match_params,
    const String & start_param,
    const String & end_param,
    UInt64 limit,
    QueryFinishCallback query_finish_callback)
{
    /// Unlike /api/v1/series, the `match[]` selectors are optional here: without them the endpoint
    /// returns the label names (or the label values) of all the time series stored in the table.
    Strings selectors = match_params;
    if (selectors.empty())
        selectors.push_back(R"({__name__!=""})");

    auto series_ids_query = makeSeriesIDsQuery(selectors, start_param, end_param);

    array_expression->setAlias("labels");

    auto sql_query = makeSelectFromSubquery({std::move(array_expression)}, std::move(series_ids_query), /* distinct = */ false, {});

    LOG_TRACE(log, "SQL query to execute:\n{}", sql_query->formatForLogging());

    auto query_context = Context::createCopy(getContext());
    /// The generated query names resolved tables: they are read as written.
    query_context->setAllowCompoundTableIdentifierQualification(false);
    StorageTimeSeriesSelector::applySettingsForSelectIDsQuery(*query_context);
    auto [ast, io] = executeQuery(sql_query->formatWithSecretsOneLine(), query_context, serverGeneratedQueryFlags(), QueryProcessingStage::Complete);

    try
    {
        PullingAsyncPipelineExecutor executor(io.pipeline);

        /// Pull the first non-empty block before writing the header so an early exception still produces the correct error response.
        /// The aggregation produces exactly one row holding the array of all the label names.
        bool has_output = false;
        Block block;
        while (executor.pull(block))
        {
            if (block.rows() > 0)
            {
                has_output = true;
                break;
            }
        }

        writeString(R"({"status":"success","data":[)", response);

        UInt64 written = 0;
        bool truncated = false;

        auto write_block = [&](const Block & result_block)
        {
            const auto & array_column = typeid_cast<const ColumnArray &>(*result_block.getByName("labels").column);
            const auto & offsets = array_column.getOffsets();
            const auto & name_column = array_column.getData();

            for (size_t i = 0; i < result_block.rows(); ++i)
            {
                size_t start = (i == 0) ? 0 : offsets[static_cast<ssize_t>(i) - 1];
                for (size_t j = start; j < offsets[i]; ++j)
                {
                    if (limit && (written == limit))
                    {
                        truncated = true;
                        return;
                    }
                    if (written)
                        writeString(",", response);
                    writeJSONString(name_column.getDataAt(j), response, format_settings);
                    ++written;
                }
            }
        };

        if (has_output)
        {
            write_block(block);
            while (!truncated && executor.pull(block))
            {
                if (block.rows() > 0)
                    write_block(block);
            }
        }

        if (truncated)
            writeString(R"(],"warnings":["results truncated due to limit"]})", response);
        else
            writeString("]}", response);

        /// Finalize the query result cache write before the executor's destructor cancels the pipeline.
        /// The SQL query doesn't depend on `limit`, so its result is complete even when the response is truncated.
        io.pipeline.finalizeWriteInQueryResultCache();
    }
    catch (...)
    {
        io.onException();
        throw;
    }

    /// Release the query slot early, flush the response and record QueryFinish.
    finishExecutedQuery(io, query_finish_callback);
}

void PrometheusHTTPProtocolAPI::federate(WriteBuffer & response, const Strings & match_params, QueryFinishCallback query_finish_callback)
{
    /// Like Prometheus, no `match[]` selectors means an empty response.
    if (match_params.empty())
        return;

    /// Prometheus reads the samples in [now - 5m, now] (its default lookback delta).
    constexpr UInt32 time_scale = 3;
    const DateTime64 now{std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count()};
    const Decimal64 lookback_delta{5 * 60 * 1000};

    /// The newest sample of each series, skipping the series whose newest sample is a stale marker, sorted by metric name.
    auto sql_query = makeASTSelectLatestSamples(time_series_storage->getStorageID(), match_params, now, lookback_delta, time_scale)
                         ->formatWithSecretsOneLine();

    LOG_TRACE(log, "SQL query to execute:\n{}", sql_query);

    auto [ast, io] = executeQuery(sql_query, getContext(), serverGeneratedQueryFlags(), QueryProcessingStage::Complete);

    try
    {
        PullingAsyncPipelineExecutor executor(io.pipeline);
        String last_metric_name;
        Block block;
        while (executor.pull(block))
        {
            if (block.rows() == 0)
                continue;
            const auto & tags_column = typeid_cast<const ColumnMap &>(*block.getByName(TimeSeriesColumnNames::Tags).column);
            const auto & offsets = tags_column.getNestedColumn().getOffsets();
            const auto & tag_names = tags_column.getNestedData().getColumn(0);
            const auto & tag_values = tags_column.getNestedData().getColumn(1);
            const auto & value_column = block.getByName("last_value").column;
            const auto & timestamp_column = block.getByName("last_timestamp").column;

            for (size_t row = 0; row < block.rows(); ++row)
            {
                const size_t start = (row == 0) ? 0 : offsets[row - 1];
                std::string_view metric_name;
                for (size_t j = start; j < offsets[row]; ++j)
                    if (tag_names.getDataAt(j) == TimeSeriesTagNames::MetricName)
                        metric_name = tag_values.getDataAt(j);

                /// Like Prometheus, skip nameless series and start a metric family for each new name.
                if (metric_name.empty())
                    continue;
                if (metric_name != last_metric_name)
                {
                    writeString("# TYPE ", response);
                    writePrometheusLabelName(metric_name, response);
                    writeString(" untyped\n", response);
                    last_metric_name = metric_name;
                }

                writePrometheusLabelName(metric_name, response);
                char separator = '{';
                bool has_instance = false;
                for (size_t j = start; j < offsets[row]; ++j)
                {
                    auto name = tag_names.getDataAt(j);
                    auto value = tag_values.getDataAt(j);
                    if (value.empty() || (name == TimeSeriesTagNames::MetricName))
                        continue;
                    writeChar(separator, response);
                    separator = ',';
                    writePrometheusLabelName(name, response);
                    writeChar('=', response);
                    writeChar('"', response);
                    writePrometheusLabelValue(value, response);
                    writeChar('"', response);
                    has_instance |= (name == "instance");
                }

                /// Prometheus adds an empty `instance` label to each series without one.
                if (!has_instance)
                {
                    writeChar(separator, response);
                    writeString("instance=\"\"", response);
                }
                writeString("} ", response);
                writeScalar(response, value_column->getFloat64(row));
                writeChar(' ', response);
                writeIntText(timestamp_column->getInt(row), response);
                writeChar('\n', response);
            }
        }

        io.pipeline.finalizeWriteInQueryResultCache();
    }
    catch (...)
    {
        io.onException();
        throw;
    }

    /// Release the query slot early, flush the response and record QueryFinish.
    finishExecutedQuery(io, query_finish_callback);
}

void PrometheusHTTPProtocolAPI::writeTags(WriteBuffer & response, const Block & result_block, size_t row_index)
{
    const auto & tags_column = typeid_cast<const ColumnMap &>(*result_block.getByName(TimeSeriesColumnNames::Tags).column);
    const auto & offsets = tags_column.getNestedColumn().getOffsets();
    const auto & key_column = tags_column.getNestedData().getColumn(0);
    const auto & value_column = tags_column.getNestedData().getColumn(1);

    writeString("{", response);

    size_t start = (row_index == 0) ? 0 : offsets[static_cast<ssize_t>(row_index) - 1];
    size_t end = offsets[row_index];

    for (size_t j = start; j < end; ++j)
    {
        if (j > start)
            writeString(",", response);

        auto key = key_column.getDataAt(j);
        writeJSONString(key, response, format_settings);

        writeString(":", response);

        auto value = value_column.getDataAt(j);
        writeJSONString(value, response, format_settings);
    }

    writeString("}", response);
}


void PrometheusHTTPProtocolAPI::writeTimestamp(WriteBuffer & response, DateTime64 value, UInt32 scale)
{
    writeText(value, scale, response);
}

void PrometheusHTTPProtocolAPI::writeScalar(WriteBuffer & response, Float64 value)
{
    if (std::isfinite(value))
    {
        writeFloatText(value, response);
    }
    else if (std::isinf(value))
    {
        response.write((value > 0) ? '+' : '-');
        writeString("Inf", response);
    }
    else
    {
        writeString("NaN", response);
    }
}

}
