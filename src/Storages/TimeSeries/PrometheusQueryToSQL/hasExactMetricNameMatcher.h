#pragma once

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/Prometheus/PrometheusQueryTree.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterDefs.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>


namespace DB::PrometheusQueryToSQL
{

/// Peels off Offset wrappers to return the underlying InstantSelector.
/// Returns nullptr if the node is not an instant or range selector.
inline const PrometheusQueryTree::InstantSelector * peelToInstantSelector(const Node * node)
{
    while (node && node->node_type == NodeType::Offset)
        node = static_cast<const PrometheusQueryTree::Offset *>(node)->getExpression();

    if (node && node->node_type == NodeType::RangeSelector)
        return static_cast<const PrometheusQueryTree::RangeSelector *>(node)->getInstantSelector();

    if (node && node->node_type == NodeType::InstantSelector)
        return static_cast<const PrometheusQueryTree::InstantSelector *>(node);

    return nullptr;
}

/// Checks whether the selector contains an equality matcher for __name__.
/// An exact metric name match guarantees all selected series share that metric name.
inline bool hasExactMetricNameMatcher(const Node * node)
{
    const auto * selector = peelToInstantSelector(node);
    if (!selector)
        return false;

    for (const auto & matcher : selector->matchers)
    {
        if (matcher.label_name == kMetricName && matcher.matcher_type == PrometheusQueryTree::MatcherType::EQ)
            return true;
    }
    return false;
}

/// Adds the `group` column and the GROUP BY by it to the builder, which must already have `from_table` set.
/// If `fuse_drop_metric_name` is true the metric name is removed from the group right there, so no separate dropMetricName step is needed.
inline void addGroupToSelectListAndGroupBy(SelectQueryBuilder & builder, bool fuse_drop_metric_name)
{
    if (fuse_drop_metric_name)
    {
        auto remove_tag = makeASTFunction(
            "timeSeriesRemoveTag",
            make_intrusive<ASTIdentifier>(Strings{builder.from_table, ColumnNames::Group}),
            make_intrusive<ASTLiteral>(kMetricName));
        remove_tag->setAlias(ColumnNames::Group);
        builder.select_list.push_back(std::move(remove_tag));
        builder.group_by.push_back(make_intrusive<ASTIdentifier>(Strings{builder.from_table, ColumnNames::Group}));
    }
    else
    {
        builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));
        builder.group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));
    }
}

}
