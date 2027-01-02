#pragma once

#include <Common/Logger_fwd.h>
#include <Core/Names.h>
#include <Formats/FormatSettings.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/executeQuery.h>
#include <Storages/IStorage_fwd.h>
#include <Storages/StorageTimeSeriesSelector.h>
#include <Parsers/IAST_fwd.h>
#include <IO/WriteBuffer.h>
#include <Storages/TimeSeries/resolvePrometheusQueryTarget.h>

#include <base/Decimal.h>

#include <functional>
#include <optional>

namespace DB
{
class PrometheusQueryTree;
struct StorageInMemoryMetadata;
enum class PrometheusQueryResultType;

/// Helper class to support the query and metadata endpoints of the Prometheus HTTP API.
/// Implements /api/v1/query, /api/v1/query_range, /api/v1/series, /api/v1/labels, /api/v1/label/<name>/values, /api/v1/metadata, /federate
class PrometheusHTTPProtocolAPI : public WithMutableContext
{
public:
    PrometheusHTTPProtocolAPI(ConstStoragePtr time_series_storage_, const ContextMutablePtr & context_);
    ~PrometheusHTTPProtocolAPI();

    enum class Type
    {
        Instant,
        Range,
    };

    struct Params
    {
        Type type;
        String promql_query;
        /// Only for Instant query
        String time_param;
        /// Only for Range query
        String start_param;
        String end_param;
        String step_param;
        String lookback_delta_param;
    };

    /// Execute an instant query (/api/v1/query) or range query (/api/v1/query_range) by reading from the table function `prometheusQuery`.
    void executePromQLQuery(
        WriteBuffer & response,
        const Params & params,
        QueryFinishCallback query_finish_callback = {});

    /// Get series metadata (/api/v1/series): the union of the series matched by the `match[]` selectors, capped by `limit` (0 means no limit).
    void getSeries(
        WriteBuffer & response,
        const Strings & match_params,
        const String & start_param,
        const String & end_param,
        UInt64 limit,
        QueryFinishCallback query_finish_callback = {});

    /// Get metric metadata (/api/v1/metadata): the distinct (type, help, unit) entries stored in the metric families target table,
    /// grouped by metric family. `metric` (if not empty) restricts the result to one metric family;
    /// `limit` caps the number of returned metric families (a negative value means no limit, 0 returns an empty result);
    /// `limit_per_metric` caps the number of returned entries per metric family (zero and negative values mean no limit).
    void getMetadata(
        WriteBuffer & response,
        const String & metric_param,
        Int64 limit,
        Int64 limit_per_metric,
        QueryFinishCallback query_finish_callback = {});

    /// Get label names (/api/v1/labels): the sorted unique label names of the series matched by the `match[]`
    /// selectors (or of all series if no selectors are given), capped by `limit` (0 means no limit).
    void getLabels(
        WriteBuffer & response,
        const Strings & match_params,
        const String & start_param,
        const String & end_param,
        UInt64 limit,
        QueryFinishCallback query_finish_callback = {});

    /// Get label values (/api/v1/label/<name>/values): the sorted unique values of the label `label_name_param`
    /// across the series matched by the `match[]` selectors (or across all series if no selectors are given),
    /// capped by `limit` (0 means no limit). `label_name_param` may use the Prometheus "U__..." escaping of
    /// label names that are not legacy ([a-zA-Z_][a-zA-Z0-9_]*).
    void getLabelValues(
        WriteBuffer & response,
        const String & label_name_param,
        const Strings & match_params,
        const String & start_param,
        const String & end_param,
        UInt64 limit,
        QueryFinishCallback query_finish_callback = {});

    /// Federation (/federate): the latest sample of each series matched by the `match[]` selectors within the last 5 minutes,
    /// in the Prometheus text exposition format.
    void federate(WriteBuffer & response, const Strings & match_params, QueryFinishCallback query_finish_callback = {});

private:
    using ReturnColumns = StorageTimeSeriesSelector::ReturnColumns;

    /// A time range with optional bounds, which are expressed with the decimal scale `time_scale`.
    struct TimeRange
    {
        std::optional<DateTime64> start_time;
        std::optional<DateTime64> end_time;
        UInt32 time_scale = 0;
    };

    /// Parses the optional `start` and `end` parameters of a metadata endpoint the same way as on the query endpoints,
    /// with the scale of the timestamps of the TimeSeries table.
    static TimeRange parseTimeRange(
        const String & start_param,
        const String & end_param,
        const StorageInMemoryMetadata & time_series_metadata,
        UInt64 time_series_version);

    /// Parses the `match[]` instant selectors and makes a call of the table function `timeSeriesSelector` reading
    /// the series matched by any of the selectors in `time_range`. `return_columns` chooses what the table function
    /// returns, `tag_name` is its argument for `ReturnColumns::TagValue`, and `store_tags_in_context` makes it register
    /// the tags of the series for `timeSeriesIdToGroup`.
    ASTPtr makeTimeSeriesSelector(
        const Strings & match_params,
        const TimeRange & time_range,
        ReturnColumns return_columns,
        const String & tag_name = {},
        bool store_tags_in_context = false);

    /// Executes a generated SQL query and writes its result to the response; every endpoint uses it.
    /// `write_header` is called once with the header of the result (its columns without rows), after the first non-empty block
    /// is pulled, so an exception thrown before that still produces the correct error response.
    /// `write_block` is called for each non-empty block, then `write_footer` once.
    /// The result is read to the end, so the query result cache can store it.
    void executeSQLQueryAndWriteResponse(
        const ASTPtr & sql_query,
        const ContextMutablePtr & query_context,
        const std::function<void(const Block &)> & write_header,
        const std::function<void(const Block &)> & write_block,
        const std::function<void()> & write_footer,
        QueryFinishCallback query_finish_callback);

    /// Executes a generated SQL query returning one item per row and writes the response `{"status":"success","data":[...]}`
    /// with these items; `write_item` writes the item of one row. /api/v1/series and the two labels endpoints use it.
    /// With a non-zero `limit` the query must return at most `limit + 1` rows: `limit` items are written, and the extra row
    /// makes the response report truncation as a warning.
    void executeSQLQueryAndWriteListWithLimit(
        WriteBuffer & response,
        const ASTPtr & sql_query,
        UInt64 limit,
        const std::function<void(const Block &, size_t)> & write_item,
        QueryFinishCallback query_finish_callback);

    /// Helper methods.
    void writeQueryResponseHeader(WriteBuffer & response, PrometheusQueryResultType result_type);
    void writeQueryResponseFooter(WriteBuffer & response);
    void writeQueryResponseBlock(WriteBuffer & response, PrometheusQueryResultType result_type, const Block & result_block, bool first);
    void writeQueryResponseScalarBlock(WriteBuffer & response, const Block & result_block, bool first);
    void writeQueryResponseStringBlock(WriteBuffer & response, const Block & result_block, bool first);
    void writeQueryResponseInstantVectorBlock(WriteBuffer & response, const Block & result_block, bool first);
    void writeQueryResponseRangeVectorBlock(WriteBuffer & response, const Block & result_block, bool first);
    void writeTags(WriteBuffer & response, const Block & result_block, size_t row_index);
    void writeTimestamp(WriteBuffer & response, DateTime64 value, UInt32 scale);
    void writeScalar(WriteBuffer & response, Float64 value);

    ConstStoragePtr time_series_storage;
    /// Read once: the generated query and the response reader must name the same outer samples column.
    UInt64 time_series_version;
    std::optional<PrometheusQueryDistributedTarget> distributed_target;
    FormatSettings format_settings;
    LoggerPtr log;
};

}
