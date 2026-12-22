#pragma once

#include <string_view>
#include <vector>

namespace DB::PrometheusQueryToSQL
{

/// Available PromQL constructs. Some argument forms can have additional limitations.
std::vector<std::string_view> getSupportedFunctions();
std::vector<std::string_view> getSupportedSyntaxFeatures();

std::vector<std::string_view> getSupportedAggregationOperators();
std::vector<std::string_view> getSupportedUnaryOperators();
std::vector<std::string_view> getSupportedBinaryOperators();

/// Aggregation, unary and binary operators, plus regex matchers and the @ modifier, without duplicates.
std::vector<std::string_view> getSupportedOperators();

}
