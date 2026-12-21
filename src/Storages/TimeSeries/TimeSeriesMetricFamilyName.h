#pragma once

#include <Core/SettingsEnums.h>

#include <span>
#include <string_view>


namespace DB
{

/// How a `TimeSeries` table names the metric family of a time series which carries the metadata of its metric,
/// as a time series of a remote-write 2.0 request does.
enum class TimeSeriesMetricFamilyNameMode : uint8_t
{
    /// The name the Prometheus text exposition format gives the family: the time series of a classic histogram or of a summary
    /// are named after their family with a suffix (`_bucket`, `_count`, `_sum`), so the family is named without it.
    /// A remote-write 1.0 request of Prometheus names the families this way.
    Prometheus,

    /// The metric name of the time series.
    MetricName,
};

DECLARE_SETTING_ENUM(TimeSeriesMetricFamilyNameMode)

/// Returns the suffixes which a metric family of a Prometheus metric type (`counter`, `histogram`, ...) adds to its name
/// to name its time series. The first suffix is always empty:
/// - For `counter` and `info` it is the classic exposition format, where the name of the family has the suffix already
///   (a counter family `http_requests_total` with a time series of the same name), while the OpenMetrics format adds
///   the suffix to the name of the family (`http_requests` + `_total`).
/// - For the histogram types it is a native histogram, which is one time series named like its family.
std::span<const std::string_view> getTimeSeriesMetricFamilySuffixes(std::string_view type);

/// Returns the name of the metric family of a time series named `metric_name`, where `type` is the type of the family.
/// The result is `metric_name` or its beginning, and `metric_name` is always the result with one of
/// `getTimeSeriesMetricFamilySuffixes(type)` added, so a reader finds the family of the time series.
/// A time series with native histograms is the family itself, whatever its name ends with.
std::string_view getTimeSeriesMetricFamilyName(
    std::string_view metric_name, std::string_view type, bool has_native_histograms, TimeSeriesMetricFamilyNameMode mode);

}
