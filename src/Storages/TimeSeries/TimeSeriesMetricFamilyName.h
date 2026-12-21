#pragma once

#include <Core/SettingsEnums.h>

#include <span>
#include <string_view>


namespace DB
{

/// How the metric family of a time series is named when the time series carries its metadata, as in remote-write 2.0.
enum class TimeSeriesMetricFamilyNameMode : uint8_t
{
    /// As in the Prometheus text format, so without `_bucket`, `_count`, `_sum` for a classic histogram or a summary.
    Prometheus,

    /// Like the time series.
    MetricName,
};

DECLARE_SETTING_ENUM(TimeSeriesMetricFamilyNameMode)

/// The suffixes each Prometheus metric type appends to its family name.
std::span<const std::string_view> getTimeSeriesMetricFamilySuffixes(std::string_view type);

/// The result with one of `getTimeSeriesMetricFamilySuffixes(type)` added is `metric_name`, so a reader finds the family.
std::string_view getTimeSeriesMetricFamilyName(
    std::string_view metric_name, std::string_view type, bool has_native_histograms, TimeSeriesMetricFamilyNameMode mode);

}
