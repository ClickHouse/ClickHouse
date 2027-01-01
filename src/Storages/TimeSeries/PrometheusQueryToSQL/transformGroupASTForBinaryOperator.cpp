#include <Storages/TimeSeries/PrometheusQueryToSQL/transformGroupASTForBinaryOperator.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>
#include <algorithm>


namespace DB::PrometheusQueryToSQL
{

bool isZeroGroupAST(const ASTPtr & group)
{
    if (const auto * literal = group->as<const ASTLiteral>())
        return literal->value == Field{0u};
    if (const auto * function = group->as<const ASTFunction>(); function && (function->name == "CAST") && function->arguments
        && (function->arguments->children.size() == 2))
    {
        const auto * value = function->arguments->children[0]->as<const ASTLiteral>();
        const auto * type = function->arguments->children[1]->as<const ASTLiteral>();
        return value && type && (value->value == Field{0u}) && (type->value == Field{"UInt64"});
    }
    return false;
}

ASTPtr removeMetricLabels(ASTPtr group)
{
    return makeASTFunction(
        "timeSeriesRemoveTags", std::move(group), make_intrusive<ASTLiteral>(Array{kMetricLabels.begin(), kMetricLabels.end()}));
}

ASTPtr transformGroupASTForBinaryOperator(
    const PrometheusQueryTree::BinaryOperator * operator_node,
    ASTPtr && group,
    MetricNameCount & metric_name_count,
    bool drop_metric_name)
{
    /// Group #0 always means a group with no tags.
    if (isZeroGroupAST(group))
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
            return timeSeriesNoTagsGroupToAST();
        }
        else
        {
            /// on(tags) means we ignore all tags except the specified ones.
            /// This includes any metric labels listed in `on`.

            /// timeSeriesRemoveAllTagsExcept(group, on_tags)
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
        /// A comparison without `bool` removes only the explicitly ignored labels from its result.
        std::vector<std::string_view> tags_to_remove{operator_node->labels.begin(), operator_node->labels.end()};
        if (drop_metric_name)
            tags_to_remove.insert(tags_to_remove.end(), kMetricLabels.begin(), kMetricLabels.end());

        std::sort(tags_to_remove.begin(), tags_to_remove.end());
        tags_to_remove.erase(std::unique(tags_to_remove.begin(), tags_to_remove.end()), tags_to_remove.end());

        if (std::binary_search(tags_to_remove.begin(), tags_to_remove.end(), kMetricName))
            metric_name_count = MetricNameCount::ZERO;

        return makeASTFunction(
            "timeSeriesRemoveTags", std::move(group), make_intrusive<ASTLiteral>(Array{tags_to_remove.begin(), tags_to_remove.end()}));
    }

    /// Even a group without `__name__` can still have `__type__` or `__unit__`.
    if (drop_metric_name)
    {
        metric_name_count = MetricNameCount::ZERO;
        return removeMetricLabels(std::move(group));
    }

    return std::move(group);
}

}
