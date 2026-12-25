#include <Storages/TimeSeries/PrometheusQueryToSQL/transformGroupASTForAggregationOperator.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyAggregationOperatorQuantile.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyOneArgumentAggregationOperator.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>
#include <algorithm>


namespace DB::PrometheusQueryToSQL
{

ASTPtr transformGroupASTForAggregationOperator(
    const PrometheusQueryTree::AggregationOperator * operator_node,
    ASTPtr && group,
    MetricNameCount & metric_name_count,
    bool drop_metric_name)
{
    if ((!operator_node->by && !operator_node->without)
        || (operator_node->by && operator_node->labels.empty()))
    {
        /// No grouping labels: aggregate all series into one with no tags (group 0).
        metric_name_count = MetricNameCount::ZERO;
        return timeSeriesNoTagsGroupToAST();
    }

    if (operator_node->by)
    {
        /// by(labels): keep only the specified labels, removing everything else including __name__.
        std::vector<std::string_view> tags_to_keep{operator_node->labels.begin(), operator_node->labels.end()};
        std::sort(tags_to_keep.begin(), tags_to_keep.end());
        tags_to_keep.erase(std::unique(tags_to_keep.begin(), tags_to_keep.end()), tags_to_keep.end());

        /// The metric name is preserved only if it is explicitly listed in by().
        if (!std::binary_search(tags_to_keep.begin(), tags_to_keep.end(), kMetricName))
            metric_name_count = MetricNameCount::ZERO;

        return makeASTFunction(
            "timeSeriesRemoveAllTagsExcept",
            std::move(group),
            make_intrusive<ASTLiteral>(Array{tags_to_keep.begin(), tags_to_keep.end()}));
    }

    chassert(operator_node->without);

    /// without(labels): remove the specified labels and optionally __name__.
    std::vector<std::string_view> tags_to_remove{operator_node->labels.begin(), operator_node->labels.end()};

    if (drop_metric_name && (metric_name_count != MetricNameCount::ZERO))
    {
        tags_to_remove.push_back(kMetricName);
        metric_name_count = MetricNameCount::ZERO;
    }

    std::sort(tags_to_remove.begin(), tags_to_remove.end());
    tags_to_remove.erase(std::unique(tags_to_remove.begin(), tags_to_remove.end()), tags_to_remove.end());

    if (std::binary_search(tags_to_remove.begin(), tags_to_remove.end(), kMetricName))
        metric_name_count = MetricNameCount::ZERO;

    return makeASTFunction(
        "timeSeriesRemoveTags",
        std::move(group),
        make_intrusive<ASTLiteral>(Array{tags_to_remove.begin(), tags_to_remove.end()}));
}


ASTPtr makeGroupASTForAggregationOperator(const PrometheusQueryTree::AggregationOperator * operator_node, SQLQueryPiece & argument)
{
    ASTPtr group = make_intrusive<ASTIdentifier>(ColumnNames::Group);
    if (argument.is_aggregation_group)
    {
        argument.is_aggregation_group = false;
        return group;
    }
    return transformGroupASTForAggregationOperator(
        operator_node, std::move(group), argument.metric_name_count, /* drop_metric_name = */ true);
}


bool aggregationOperatorKeepsMetricName(const PrometheusQueryTree::AggregationOperator * operator_node)
{
    const auto & labels = operator_node->labels;
    return operator_node->by && (std::find(labels.begin(), labels.end(), kMetricName) != labels.end());
}


const PrometheusQueryTree::AggregationOperator * getParentAggregationOperator(const Node * node)
{
    const auto * parent = node->parent;
    if (!parent || (parent->node_type != NodeType::AggregationOperator))
        return nullptr;
    const auto * aggregation = static_cast<const PrometheusQueryTree::AggregationOperator *>(parent);
    if (!isOneArgumentAggregationOperator(aggregation->operator_name) && !isAggregationOperatorQuantile(aggregation->operator_name))
        return nullptr;
    /// The first argument of `quantile` is its parameter.
    return (aggregation->getArguments().back() == node) ? aggregation : nullptr;
}

}
