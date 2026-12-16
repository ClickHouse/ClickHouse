#include <Storages/TimeSeries/PrometheusQueryToSQL/tryGetInstantSelector.h>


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

}
