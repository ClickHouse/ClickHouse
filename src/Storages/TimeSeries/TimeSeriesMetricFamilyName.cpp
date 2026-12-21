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

    /// The Prometheus text format names a family of counters and an info family with their suffix (`http_requests_total`),
    /// only the OpenMetrics format names them without it.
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
