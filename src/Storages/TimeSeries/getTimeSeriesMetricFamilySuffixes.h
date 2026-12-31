#pragma once

#include <span>
#include <string_view>


namespace DB
{

/// The suffixes each Prometheus metric type appends to its family name.
std::span<const std::string_view> getTimeSeriesMetricFamilySuffixes(std::string_view type);

/// Removes the suffix which a classic histogram or a summary appends to its family name.
std::string_view removeTimeSeriesMetricFamilySuffix(std::string_view metric_name, std::string_view type);

}
