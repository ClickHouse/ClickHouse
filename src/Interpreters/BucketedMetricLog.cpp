#include <base/getFQDNOrHostName.h>
#include <Common/config_version.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/assert_cast.h>
#include <Common/DateLUTImpl.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/BucketedMetricLog.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>

#include <limits>


namespace DB
{

namespace Setting
{
    extern const SettingsBool system_metric_log_show_zero_values_in_histograms;
}

namespace
{

size_t numberOfMetrics()
{
    return ProfileEvents::end() + CurrentMetrics::end();
}

/// Global index of a metric: profile events come first, then current metrics.
std::string getMetricName(size_t global_index)
{
    if (global_index < ProfileEvents::end())
        return fmt::format("ProfileEvent_{}", ProfileEvents::getName(ProfileEvents::Event(global_index)));
    return fmt::format("CurrentMetric_{}", CurrentMetrics::getName(CurrentMetrics::Metric(global_index - ProfileEvents::end())));
}

std::string getMetricDocumentation(size_t global_index)
{
    if (global_index < ProfileEvents::end())
        return std::string(ProfileEvents::getDocumentation(ProfileEvents::Event(global_index)));
    return std::string(CurrentMetrics::getDocumentation(CurrentMetrics::Metric(global_index - ProfileEvents::end())));
}

}

ColumnsDescription BucketedMetricLogElement::getColumnsDescription()
{
    ColumnsDescription result;

    result.add({"hostname", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Hostname of the server executing the query."});
    result.add({"clickhouse_version", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Version of the ClickHouse server that produced the row."});
    result.add({"system_processor", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "CPU architecture of the ClickHouse server that produced the row."});
    result.add({"event_date", make_intrusive<DataTypeDate>(), "Event date."});
    result.add({"event_time", make_intrusive<DataTypeDateTime>(), "Event time."});
    result.add({"event_time_microseconds", make_intrusive<DataTypeDateTime64>(6), "Event time with microseconds resolution."});

    /// Enum16 values are the global metric indices.
    chassert(numberOfMetrics() <= static_cast<size_t>(std::numeric_limits<Int16>::max()));

    DataTypeEnum16::Values enum_values;
    enum_values.reserve(numberOfMetrics());
    for (size_t i = 0, end = numberOfMetrics(); i < end; ++i)
        enum_values.emplace_back(getMetricName(i), static_cast<Int16>(i));

    auto map_type = make_intrusive<DataTypeMap>(make_intrusive<DataTypeEnum16>(std::move(enum_values)), make_intrusive<DataTypeInt64>());
    result.add({"metrics", std::move(map_type),
        "All profile events (as increments during the collection interval) and current metrics (as values at the moment of collection), "
        "mapped from the metric name to its value. Zero values are not stored; reading a missing key returns 0."});

    auto low_cardinality_string = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
    auto labels_map_type = make_intrusive<DataTypeMap>(low_cardinality_string, low_cardinality_string);
    auto histogram_map_type = make_intrusive<DataTypeMap>(make_intrusive<DataTypeFloat64>(), make_intrusive<DataTypeUInt64>());

    result.add({"histograms.metric", make_intrusive<DataTypeArray>(low_cardinality_string), "Names of histogram families snapshotted in this row."});
    result.add({"histograms.labels", make_intrusive<DataTypeArray>(labels_map_type), "Per-entry label maps."});
    result.add({"histograms.histogram", make_intrusive<DataTypeArray>(histogram_map_type), "Per-entry cumulative bucket counts keyed by upper bound; +Inf is the final entry and equals count."});
    result.add({"histograms.count", make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>()), "Per-entry total observation counts."});
    result.add({"histograms.sum", make_intrusive<DataTypeArray>(make_intrusive<DataTypeFloat64>()), "Per-entry sums of observed values."});

    return result;
}


void BucketedMetricLogElement::addMetricColumns(ColumnsDescription & columns, ColumnDefaultKind kind)
{
    const size_t num_profile_events = ProfileEvents::end();
    const DataTypePtr profile_event_type = make_intrusive<DataTypeUInt64>();
    const DataTypePtr current_metric_type = make_intrusive<DataTypeInt64>();

    /// Build `metrics['...']` directly. Parsing one expression per metric for both
    /// `system.metric_log` and `system.all_metric_log` takes time at every startup.
    for (size_t i = 0, end = numberOfMetrics(); i < end; ++i)
    {
        ColumnDescription column(
            getMetricName(i), i < num_profile_events ? profile_event_type : current_metric_type, getMetricDocumentation(i));
        column.default_desc.kind = kind;
        column.default_desc.expression = makeASTOperator(
            "arrayElement", make_intrusive<ASTIdentifier>("metrics"), make_intrusive<ASTLiteral>(column.name));
        columns.add(std::move(column));
    }
}


void BucketedMetricLogElement::appendToBlock(MutableColumns & columns) const
{
    size_t column_idx = 0;

    columns[column_idx]->insert(getFQDNOrHostName());
    ++column_idx;
    columns[column_idx]->insert(VERSION_STRING);
    ++column_idx;
    columns[column_idx]->insert(SYSTEM_PROCESSOR);
    ++column_idx;
    columns[column_idx]->insert(DateLUT::instance().toDayNum(event_time).toUnderType());
    ++column_idx;
    columns[column_idx]->insert(event_time);
    ++column_idx;
    columns[column_idx]->insert(event_time_microseconds);
    ++column_idx;

    auto & map_column = assert_cast<ColumnMap &>(*columns[column_idx]);
    ++column_idx;
    auto & keys = assert_cast<ColumnInt16 &>(map_column.getNestedData().getColumn(0));
    auto & values = assert_cast<ColumnInt64 &>(map_column.getNestedData().getColumn(1));

    const size_t num_profile_events = ProfileEvents::end();

    for (size_t i = 0, end = numberOfMetrics(); i < end; ++i)
    {
        const Int64 value = i < num_profile_events
            ? static_cast<Int64>(profile_events[i])
            : static_cast<Int64>(current_metrics[i - num_profile_events].toUnderType());

        /// Zero values are not stored: a lookup of a missing key in a Map returns the default value.
        if (value == 0)
            continue;

        keys.insertValue(static_cast<Int16>(i));
        values.insertValue(value);
    }

    map_column.getNestedColumn().getOffsets().push_back(keys.size());

    columns[column_idx]->insert(histogram_metric);
    ++column_idx;
    columns[column_idx]->insert(histogram_labels);
    ++column_idx;
    columns[column_idx]->insert(histogram_histogram);
    ++column_idx;
    columns[column_idx]->insert(histogram_count);
    ++column_idx;
    columns[column_idx]->insert(histogram_sum);
    ++column_idx;
}

void BucketedMetricLog::stepFunction(const std::chrono::system_clock::time_point current_time)
{
    std::lock_guard lock(previous_profile_events_mutex);

    const bool show_zero_values = getContext()->getSettingsRef()[Setting::system_metric_log_show_zero_values_in_histograms];

    add([&](BucketedMetricLogElement & element)
    {
        /// previous_profile_events is guarded by the mutex held above; thread-safety analysis cannot
        /// see the lock through this callback, so suppress the false positive on this access.
        MetricLogElement metric_log_element;
        collectMetricLogElement(
            metric_log_element, current_time, TSA_SUPPRESS_WARNING_FOR_WRITE(previous_profile_events), show_zero_values);

        element.event_time = metric_log_element.event_time;
        element.event_time_microseconds = metric_log_element.event_time_microseconds;
        element.profile_events = std::move(metric_log_element.profile_events);
        element.current_metrics = std::move(metric_log_element.current_metrics);
        element.histogram_metric = std::move(metric_log_element.histogram_metric);
        element.histogram_labels = std::move(metric_log_element.histogram_labels);
        element.histogram_histogram = std::move(metric_log_element.histogram_histogram);
        element.histogram_count = std::move(metric_log_element.histogram_count);
        element.histogram_sum = std::move(metric_log_element.histogram_sum);
    });
}

}
