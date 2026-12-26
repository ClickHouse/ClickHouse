#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterDefs.h>
#include <Storages/TimeSeries/TimeSeriesRollupRange.h>
#include <memory>
#include <optional>
#include <string_view>


namespace DB::PrometheusQueryToSQL
{

struct NodeEvaluationRange;

/// The selector, nodes and operator names below borrow from the input query tree.
struct RollupMatch
{
    const PrometheusQueryTree::RangeSelector * selector;
    bool keeps_metric_name;
    bool is_unaggregated_counter;

    bool canReadAhead() const;

    /// Use the same grid and cutoff for a standalone lookup and a possible rollup subquery.
    std::optional<TimeSeriesRollupGrid> getGrid(const NodeEvaluationRange & range, Int128 cutoff, bool is_subquery) const;
};

/// Match a range function or an aggregation over it. Arithmetic stays in the parent query.
std::optional<RollupMatch> tryMatchRollup(const Node & node, DurationType step);

struct RollupExpression
{
    struct ScalarOperation
    {
        std::string_view operator_name;
        std::optional<ScalarType> scalar; /// Empty for unary minus.
        bool scalar_left = false;
    };

    const Node * root;
    RollupMatch rollup;
    /// Applied from the innermost operator outwards after evaluating `root`.
    VectorWithMemoryTracking<ScalarOperation> operations;

    /// Reuse the original tree unless scalar operations were stripped from its root.
    std::shared_ptr<const PrometheusQueryTree> getQueryTree(const std::shared_ptr<const PrometheusQueryTree> & original) const;

    /// Dropping the name can expose duplicate series. Let the converter check before caching.
    bool shouldDropMetricName() const { return rollup.keeps_metric_name && !operations.empty(); }
};

/// For a standalone range query, also extract pointwise arithmetic with constant scalars.
std::optional<RollupExpression> tryExtractRollup(const PrometheusQueryTree & tree, const PrometheusQueryEvaluationSettings & evaluation);

}
