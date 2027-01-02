#pragma once

#include <Parsers/Prometheus/PrometheusQueryTree.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <Storages/TimeSeries/TimeSeriesTagNames.h>
#include <algorithm>
#include <array>
#include <string_view>


namespace DB::PrometheusQueryToSQL
{
    using Node = PrometheusQueryTree::Node;
    using NodeType = PrometheusQueryTree::NodeType;
    using ScalarType = PrometheusQueryTree::ScalarType;
    using TimestampType = PrometheusQueryTree::TimestampType;
    using DurationType = PrometheusQueryTree::DurationType;

    using ResultType = PrometheusQueryResultType;

    using ColumnNames = TimeSeriesColumnNames;
    constexpr const char * kMetricName = TimeSeriesTagNames::MetricName;
    inline constexpr std::array<std::string_view, 3> kMetricLabels = {kMetricName, "__type__", "__unit__"};

    constexpr bool isMetricLabel(std::string_view label)
    {
        return std::ranges::contains(kMetricLabels, label);
    }
}


namespace DB
{
    struct PrometheusQueryEvaluationSettings;
}
