#include <Storages/TimeSeries/TimeSeriesMetricFamilyName.h>

#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

IMPLEMENT_SETTING_ENUM(
    TimeSeriesMetricFamilyNameMode,
    ErrorCodes::BAD_ARGUMENTS,
    {{"prometheus", TimeSeriesMetricFamilyNameMode::Prometheus},
     {"metric_name", TimeSeriesMetricFamilyNameMode::MetricName}})


std::span<const std::string_view> getTimeSeriesMetricFamilySuffixes(std::string_view type)
{
    /// The empty suffix for `counter` and `info` supports the classic exposition format, where the family name
    /// already includes the type suffix (e.g. a counter family `http_requests_total` with a series of the same
    /// name), while the OpenMetrics format appends the suffix to the family name (`http_requests` + `_total`).
    /// The empty suffix for the histogram types is a native histogram, which is one series named like its family.
    static constexpr std::string_view counter[] = {"", "_total"};
    static constexpr std::string_view histogram[] = {"", "_bucket", "_count", "_sum"};
    static constexpr std::string_view gauge_histogram[] = {"", "_bucket", "_gcount", "_gsum"};
    static constexpr std::string_view summary[] = {"", "_count", "_sum"};
    static constexpr std::string_view info[] = {"", "_info"};
    static constexpr std::string_view empty[] = {""};

    if (type == "counter")
        return counter;
    if (type == "histogram")
        return histogram;
    if (type == "gaugehistogram")
        return gauge_histogram;
    if (type == "summary")
        return summary;
    if (type == "info")
        return info;
    return empty;
}


std::string_view getTimeSeriesMetricFamilyName(
    std::string_view metric_name, std::string_view type, bool has_native_histograms, TimeSeriesMetricFamilyNameMode mode)
{
    switch (mode)
    {
        case TimeSeriesMetricFamilyNameMode::MetricName:
            return metric_name;
        case TimeSeriesMetricFamilyNameMode::Prometheus:
            break;
    }

    if (has_native_histograms)
        return metric_name;

    /// The Prometheus text format keeps the suffix in the name of a counter family and of an info family.
    if ((type != "histogram") && (type != "gaugehistogram") && (type != "summary"))
        return metric_name;

    for (auto suffix : getTimeSeriesMetricFamilySuffixes(type))
    {
        if (!suffix.empty() && (metric_name.size() > suffix.size()) && metric_name.ends_with(suffix))
            return metric_name.substr(0, metric_name.size() - suffix.size());
    }
    return metric_name;
}

}
