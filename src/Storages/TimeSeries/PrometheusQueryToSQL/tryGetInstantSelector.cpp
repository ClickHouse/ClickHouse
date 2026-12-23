#include <Storages/TimeSeries/PrometheusQueryToSQL/tryGetInstantSelector.h>

#include <algorithm>


namespace DB::PrometheusQueryToSQL
{

const PrometheusQueryTree::InstantSelector * tryGetInstantSelector(const Node * node)
{
    if (node->node_type == NodeType::Offset)
        node = static_cast<const PrometheusQueryTree::Offset *>(node)->getExpression();

    if (node->node_type != NodeType::InstantSelector)
        return nullptr;

    return static_cast<const PrometheusQueryTree::InstantSelector *>(node);
}

bool selectsSingleMetric(const PrometheusQueryTree::InstantSelector & selector)
{
    return std::ranges::any_of(selector.matchers, [](const auto & matcher)
    {
        return matcher.label_name == kMetricName && matcher.matcher_type == PrometheusQueryTree::MatcherType::EQ
            && !matcher.label_value.empty();
    });
}

}
