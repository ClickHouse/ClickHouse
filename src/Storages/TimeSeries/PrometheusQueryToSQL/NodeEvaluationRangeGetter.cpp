#include <Storages/TimeSeries/PrometheusQueryToSQL/NodeEvaluationRangeGetter.h>

#include <Common/Exception.h>
#include <Common/checkStackSize.h>
#include <Core/DecimalFunctions.h>
#include <DataTypes/DataTypesDecimal.h>
#include <Storages/TimeSeries/PrometheusQueryEvaluationSettings.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/alignTimestampWithStep.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/StepInvariantSubtreesFinder.h>
#include <Storages/TimeSeries/getPromQLResultTimestampType.h>
#include <utility>


namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}


namespace DB::PrometheusQueryToSQL
{

namespace
{
    /// By default the lookback period is 5 minutes.
    constexpr const Int64 DEFAULT_INSTANT_SELECTOR_WINDOW_SECONDS = 5 * 60;

    /// The default subquery step is 15 seconds.
    constexpr const Int64 DEFAULT_SUBQUERY_STEP_SECONDS = 15;
}

NodeEvaluationRangeGetter::NodeEvaluationRangeGetter(std::shared_ptr<const PrometheusQueryTree> promql_tree_,
                                                     const PrometheusQueryEvaluationSettings & settings_)
    : promql_tree(std::move(promql_tree_))
    , time_scale(settings_.time_scale)
    , query_range(calculateQueryRange(*promql_tree, settings_))
{
    /// By default the lookback period is 5 minutes.
    if (settings_.instant_selector_window)
        instant_selector_window = *settings_.instant_selector_window;
    else
        instant_selector_window = DEFAULT_INSTANT_SELECTOR_WINDOW_SECONDS * DecimalUtils::scaleMultiplier<DurationType>(time_scale);

    /// The default subquery step is 15 seconds.
    if (settings_.default_subquery_step)
        default_subquery_step = *settings_.default_subquery_step;
    else
        default_subquery_step = DEFAULT_SUBQUERY_STEP_SECONDS * DecimalUtils::scaleMultiplier<DurationType>(time_scale);

    const auto * root = promql_tree->getRoot();
    if (!root)
        return;

    const StepInvariantSubtreesFinder step_invariant_subtrees_finder(*promql_tree);

    visitNode(root, query_range, step_invariant_subtrees_finder);
    setWindows();
}


NodeEvaluationRange NodeEvaluationRangeGetter::calculateQueryRange(
    const PrometheusQueryTree & tree, const PrometheusQueryEvaluationSettings & settings)
{
    const auto time_scale = settings.time_scale;
    if (tree.getTimeScale() != time_scale)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "PromQL query was parsed with time scale {} but the evaluation settings use time scale {}",
                        tree.getTimeScale(), time_scale);
    }

    const UInt32 min_scale = getPromQLResultTimestampScale(settings.table_timestamp_type);
    if (time_scale < min_scale)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The timestamps in the result of the query have scale {} which is less than the minimum scale {}",
                        time_scale, min_scale);
    }

    if (!tree.getRoot())
        return {};

    NodeEvaluationRange range{};

    if (settings.use_current_time)
    {
        range.start_time = DecimalUtils::getCurrentDateTime64(time_scale);
        range.end_time = range.start_time;
        range.step = 0;
    }
    else
    {
        if (!settings.start_time)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "start_time is not specified");
        if (!settings.end_time)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "end_time is not specified");
        if (*settings.start_time > *settings.end_time)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "start_time must not be greater than end_time");
        const bool has_range = *settings.start_time < *settings.end_time;
        const bool is_query_range = settings.mode == PrometheusQueryEvaluationMode::QUERY_RANGE;
        if (has_range || is_query_range)
        {
            if (!settings.step)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "step is not specified");
            if (*settings.step <= 0)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "step must be positive");

            if (is_query_range && settings.max_points_per_series)
            {
                UInt64 num_steps = (static_cast<UInt64>(settings.end_time->value) - static_cast<UInt64>(settings.start_time->value))
                    / static_cast<UInt64>(settings.step->value);
                if (num_steps > settings.max_points_per_series)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                    "exceeded maximum resolution of {} points per timeseries. "
                                    "Try decreasing the query resolution (?step=XX) or increasing the setting promql_max_points_per_series",
                                    settings.max_points_per_series);
            }
        }
        range.start_time = *settings.start_time;
        range.end_time = *settings.end_time;
        range.step = (has_range || is_query_range) ? *settings.step : DurationType{0};
    }

    return range;
}


void NodeEvaluationRangeGetter::visitNode(const Node * node,
                                          const NodeEvaluationRange & range,
                                          const StepInvariantSubtreesFinder & step_invariant_subtrees_finder)
{
    checkStackSize();

    auto & node_evaluation_range = evaluation_ranges[node];
    node_evaluation_range = range;
    if (step_invariant_subtrees_finder.isStepInvariantSubtreeRoot(node))
    {
        repeat_ranges[node] = node_evaluation_range;
        if (!node_evaluation_range.empty())
            node_evaluation_range.end_time = node_evaluation_range.start_time;
    }

    visitChildren(node, node_evaluation_range, step_invariant_subtrees_finder);
}


void NodeEvaluationRangeGetter::visitChildren(const Node * node,
                                              const NodeEvaluationRange & range,
                                              const StepInvariantSubtreesFinder & step_invariant_subtrees_finder)
{
    switch (node->node_type)
    {
        case NodeType::Offset:
        {
            const auto * offset_node = static_cast<const PrometheusQueryTree::Offset *>(node);
            const auto * expression = offset_node->getExpression();
            NodeEvaluationRange expression_range = range;
            switch (offset_node->at_modifier)
            {
                case PrometheusQueryTree::Offset::AtModifier::None:
                    break;
                case PrometheusQueryTree::Offset::AtModifier::Timestamp:
                    chassert(offset_node->at_timestamp);
                    expression_range.start_time = *offset_node->at_timestamp;
                    expression_range.end_time = *offset_node->at_timestamp;
                    break;
                case PrometheusQueryTree::Offset::AtModifier::Start:
                    expression_range.start_time = query_range.start_time;
                    expression_range.end_time = query_range.start_time;
                    break;
                case PrometheusQueryTree::Offset::AtModifier::End:
                    expression_range.start_time = query_range.end_time;
                    expression_range.end_time = query_range.end_time;
                    break;
            }
            if (auto offset_value = offset_node->offset_value)
            {
                expression_range.start_time -= *offset_value;
                expression_range.end_time -= *offset_value;
            }
            visitNode(expression, expression_range, step_invariant_subtrees_finder);
            break;
        }

        case NodeType::Subquery:
        {
            const auto * subquery_node = static_cast<const PrometheusQueryTree::Subquery *>(node);
            auto subquery_range = subquery_node->range;

            DurationType step;
            if (auto subquery_step = subquery_node->step)
                step = *subquery_step;
            else
                step = default_subquery_step;

            const auto * expression = subquery_node->getExpression();
            NodeEvaluationRange expression_range = range;

            /// Subqueries use times that are aligned with the step.
            expression_range.start_time = alignTimestampWithStep(range.start_time - subquery_range + step, step);
            expression_range.end_time = alignTimestampWithStep(range.end_time, step);
            expression_range.step = step;

            visitNode(expression, expression_range, step_invariant_subtrees_finder);
            break;
        }

        default:
        {
            for (const auto * child : node->children)
                visitNode(child, range, step_invariant_subtrees_finder);
        }
    }
}


void NodeEvaluationRangeGetter::setWindows()
{
    /// Assign windows for instant selectors.
    for (auto & [node, node_range] : evaluation_ranges)
    {
        if (node->node_type == NodeType::InstantSelector)
        {
            /// The following setting may be overwritten later if this instant selector node is a part of a range selector
            /// (see below).
            node_range.window = instant_selector_window;
        }
        else
        {
            /// If the window isn't used we set it to zero.
            node_range.window = 0;
        }
    }

    /// Assign windows for range selectors and subqueries, and propagate these ranges to other nodes.
    for (auto & [node, node_range] : evaluation_ranges)
    {
        if (node->node_type == NodeType::RangeSelector)
        {
            const auto * range_selector_node = static_cast<const PrometheusQueryTree::RangeSelector *>(node);
            auto range = range_selector_node->range;
            node_range.window = range;
            const auto * instant_selector_node = range_selector_node->getInstantSelector();
            evaluation_ranges.at(instant_selector_node).window = range;
            /// We propagate the range of a range selector up to its parents until we meet a range-vector function
            /// (e.g. avg_over_time) if any, so such function could user a proper window.
            propagateRangeToParents(node, range);
        }
        else if (node->node_type == NodeType::Subquery)
        {
            /// We propagate the range of a subquery up to its parents until we meet a range-vector function
            /// (e.g. avg_over_time) if any, so such function could user a proper window.
            const auto * subquery_node = static_cast<const PrometheusQueryTree::Subquery *>(node);
            auto range = subquery_node->range;
            node_range.window = range;
            propagateRangeToParents(node, range);
        }
    }

    for (auto & [node, repeat_range] : repeat_ranges)
        repeat_range.window = evaluation_ranges.at(node).window;
}


void NodeEvaluationRangeGetter::propagateRangeToParents(const PrometheusQueryTree::Node * node, Decimal64 range)
{
    chassert(node->result_type == ResultType::RANGE_VECTOR);
    const auto * parent = node->parent;
    while (parent)
    {
        evaluation_ranges.at(parent).window = range;
        if (parent->result_type != ResultType::RANGE_VECTOR)
            break;
        parent = parent->parent;
    }
}


const NodeEvaluationRange & NodeEvaluationRangeGetter::getEvaluationRange(const Node * node) const
{
    auto it = evaluation_ranges.find(node);
    if (it == evaluation_ranges.end())
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Not found node {} in NodeEvaluationRangeGetter", node->node_type);
    }
    return it->second;
}

const NodeEvaluationRange * NodeEvaluationRangeGetter::tryGetRepeatRange(const Node * node) const
{
    const auto it = repeat_ranges.find(node);
    return it == repeat_ranges.end() ? nullptr : &it->second;
}
}
