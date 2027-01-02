#include <Storages/TimeSeries/PrometheusQueryToSQL/transformGroupASTForBinaryOperator.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>
#include <algorithm>


namespace DB::PrometheusQueryToSQL
{

bool isNoTagsAST(const ASTPtr & group)
{
    const auto * cast = group->as<const ASTFunction>();
    if (!cast || (cast->name != "CAST") || !cast->arguments || (cast->arguments->children.size() != 2))
        return false;

    const auto * map = cast->arguments->children[0]->as<const ASTFunction>();
    return map && (map->name == "map") && (!map->arguments || map->arguments->children.empty());
}

ASTPtr transformGroupASTForBinaryOperator(
    const PrometheusQueryTree::BinaryOperator * operator_node,
    ASTPtr && group,
    MetricNameCount & metric_name_count,
    bool drop_metric_name)
{
    /// An empty set of tags stays empty.
    if (isNoTagsAST(group))
    {
        metric_name_count = MetricNameCount::ZERO;
        return std::move(group);
    }

    if (operator_node->on)
    {
        if (operator_node->labels.empty())
        {
            /// on() means we ignore all tags.
            metric_name_count = MetricNameCount::ZERO;
            return timeSeriesNoTagsToAST();
        }
        else
        {
            /// on(tags) means we ignore all tags except the specified ones.
            /// If the metric name "__name__" is among the tags in on(tags) we don't remove it from the join group.

            /// timeSeriesRemoveAllTagsExcept(tags, on_tags)
            std::vector<std::string_view> tags_to_keep = {operator_node->labels.begin(), operator_node->labels.end()};
            std::sort(tags_to_keep.begin(), tags_to_keep.end());
            tags_to_keep.erase(std::unique(tags_to_keep.begin(), tags_to_keep.end()), tags_to_keep.end());

            if (!std::binary_search(tags_to_keep.begin(), tags_to_keep.end(), kMetricName))
                metric_name_count = MetricNameCount::ZERO;

            return makeASTFunction(
                "timeSeriesRemoveAllTagsExcept",
                std::move(group),
                make_intrusive<ASTLiteral>(Array{tags_to_keep.begin(), tags_to_keep.end()}));
        }
    }

    if (operator_node->ignoring && !operator_node->labels.empty())
    {
        /// ignoring(tags) means we ignore the specified tags, and also the metric name "__name__".

        /// timeSeriesRemoveTags(tags, ignoring_tags + ['__name__'])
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
            "timeSeriesRemoveTags", std::move(group), make_intrusive<ASTLiteral>(Array{tags_to_remove.begin(), tags_to_remove.end()}));
    }

    /// Neither on() keyword nor ignoring() keyword are specified,
    /// so we use all the tags except the metric name "__name__".
    if (drop_metric_name && (metric_name_count != MetricNameCount::ZERO))
    {
        group = makeASTFunction("timeSeriesRemoveTag", std::move(group), make_intrusive<ASTLiteral>(kMetricName));
        metric_name_count = MetricNameCount::ZERO;
    }

    return std::move(group);
}

}
