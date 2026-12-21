#include <Processors/QueryPlan/Optimizations/Cascades/PlanShapeMatcher.h>

#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/BroadcastExchangeStep.h>
#include <Processors/QueryPlan/GatherExchangeStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/Optimizations/Cascades/ImplementationStrategy.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Memo.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Optimizer.h>
#include <Processors/QueryPlan/Optimizations/Cascades/PlanShape.h>
#include <Processors/QueryPlan/ScatterExchangeStep.h>
#include <Processors/QueryPlan/ShuffleExchangeStep.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Common/Exception.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Common/typeid_cast.h>

#include <boost/functional/hash.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>

#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// A group of the plan that the optimizer got. The groups that the rules of the search add are not such groups.
struct PlanGroup
{
    /// Position of the document node in `PlanShape::nodes`.
    size_t owner = 0;
    const IQueryPlanStep * step = nullptr;
    VectorWithMemoryTracking<GroupId> inputs;
};

/// A key of the memo with the document node that the plan of the key must match.
struct KeyAtNode
{
    DecisionKey key;
    size_t node = 0;

    bool operator==(const KeyAtNode & other) const = default;
};

struct KeyAtNodeHash
{
    size_t operator()(const KeyAtNode & value) const
    {
        size_t hash = DecisionKeyHash()(value.key);
        boost::hash_combine(hash, value.node);
        return hash;
    }
};

using Nodes = VectorWithMemoryTracking<size_t>;

bool haveSameNames(const Names & left, const Names & right)
{
    return NameSet(left.begin(), left.end()) == NameSet(right.begin(), right.end());
}

/// Walks the document and the memo together from the root. At an operator node it takes an alternative that has the
/// inputs of the plan that the optimizer got, so an alternative from a rule that changes the plan (a join with its sides
/// exchanged, an aggregation below a join) does not match. At an exchange node it takes an exchange that the optimizer
/// puts above the first step of the exchange's input node. Nowhere else it takes an exchange. When an alternative does
/// not lead to a match of the whole subtree, the walk tries the next one.
class PlanShapeMatcher
{
public:
    PlanShapeMatcher(CascadesOptimizer & optimizer_, const PlanShape & shape_)
        : optimizer(optimizer_)
        , memo(optimizer_.getMemo())
        , shape(shape_)
    {
    }

    PlanPins match(const DecisionKey & root_key)
    {
        collectPlanGroups(root_key.group_id);

        if (!matchKey(root_key, rootNodeOf(plan_groups.at(root_key.group_id).owner)))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the optimizer cannot build this plan for {} nodes. {}",
                memo.getContext().cluster_node_count, failure ? failure->message : String("The document has no nodes"));

        PlanPins pins;
        for (const auto & choice : choices)
        {
            pins.alternative_of_key.emplace(choice.key, choice.alternative);
            pins.label_of_key.emplace(choice.key, fmt::format("node '{}'", shape.nodes[choice.node].id));
        }
        return pins;
    }

private:
    struct Choice
    {
        DecisionKey key;
        GroupExpressionPtr alternative;
        size_t node = 0;
    };

    /// The failure that the exception shows. The walk fails in many places before it finds a match, so it keeps the
    /// failure of the attempt that matched the most of the document: the one with the most choices made before it.
    struct Failure
    {
        size_t choices_before = 0;
        /// False when the exchange of the document cannot give the distribution that this alternative of the consumer
        /// requires. Another alternative of the consumer can require a distribution that fits, so such a failure tells less.
        bool is_definite = false;
        String message;
    };

    void collectPlanGroups(GroupId group_id)
    {
        checkStackSize();

        const auto & expression = memo.getGroup(group_id)->logical_expressions.front();
        const auto owner = shape.owner_of_step.find(expression->getQueryPlanStep());
        if (owner == shape.owner_of_step.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "The step '{}' in the plan of a plan document belongs to no node of the document", expression->getDescription());

        PlanGroup plan_group;
        plan_group.owner = owner->second;
        plan_group.step = expression->getQueryPlanStep();
        for (const auto & input : expression->inputs)
            plan_group.inputs.push_back(input.group_id);
        plan_groups.emplace(group_id, std::move(plan_group));

        for (const auto & input : expression->inputs)
            collectPlanGroups(input.group_id);
    }

    /// The root of the tree that the plan of the optimizer was built for: the node of the first step of the plan, or
    /// the last of the exchanges above that node.
    [[nodiscard]] size_t rootNodeOf(size_t first_operator) const
    {
        UnorderedMapWithMemoryTracking<size_t, size_t> consumer_of_node;
        for (size_t position = 0; position < shape.nodes.size(); ++position)
            for (const size_t input : shape.nodes[position].inputs)
                consumer_of_node.emplace(input, position);

        size_t node = first_operator;
        for (auto consumer = consumer_of_node.find(node);
             consumer != consumer_of_node.end() && shape.nodes[consumer->second].kind == PlanShape::NodeKind::Exchange;
             consumer = consumer_of_node.find(node))
            node = consumer->second;
        return node;
    }

    [[nodiscard]] size_t operatorBelow(size_t node) const
    {
        while (shape.nodes[node].kind == PlanShape::NodeKind::Exchange)
            node = shape.nodes[node].inputs.front();
        return node;
    }

    /// The input of `node` in the document that leads to the operator `input_operator`: that operator, or the first of
    /// the exchanges above it.
    [[nodiscard]] size_t inputOfNode(size_t node, size_t input_operator) const
    {
        for (const size_t input : shape.nodes[node].inputs)
            if (operatorBelow(input) == input_operator)
                return input;

        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The plan of a plan document has the node '{}' as an input of the node '{}', but the document does not",
            shape.nodes[input_operator].id, shape.nodes[node].id);
    }

    /// The document node that an input of an alternative at `node` must match. Nothing when the input must give an
    /// order to another node: the sort of a `sort` node is done in that node, and an order that the input gives would
    /// put the sort below the border of the two nodes.
    [[nodiscard]] std::optional<size_t> nodeOfInput(const GroupExpression::Input & input, size_t node) const
    {
        const size_t input_owner = plan_groups.at(input.group_id).owner;
        if (input_owner == node)
            return node;
        if (!input.required_properties.sorting.empty())
            return {};
        return inputOfNode(node, input_owner);
    }

    static bool isReadWithMode(const GroupExpression & alternative, PlanShape::ReadMode mode)
    {
        const auto * strategy = alternative.strategy.get();
        switch (mode)
        {
            case PlanShape::ReadMode::Single:
                return strategy == nullptr && alternative.properties.distribution.node_count == 1;
            case PlanShape::ReadMode::Parallel:
                return dynamic_cast<const ParallelReadStrategy *>(strategy) != nullptr;
            case PlanShape::ReadMode::Replicated:
                return dynamic_cast<const ReplicatedReadStrategy *>(strategy) != nullptr;
        }
        UNREACHABLE();
    }

    [[nodiscard]] bool isExchangeOfNode(const GroupExpression & alternative, const PlanShape::Node & node) const
    {
        if (!alternative.isEnforcer())
            return false;

        const auto * step = alternative.getQueryPlanStep();
        switch (node.exchange_kind)
        {
            case PlanShape::ExchangeKind::Gather:
            {
                /// A gather merges sorted rows only above the partial node of a sort in two phases, which sorts the rows
                /// on each node. There a gather that does not keep the order is not the plan of the document.
                const auto * gather = typeid_cast<const GatherExchangeStep *>(step);
                const bool is_above_partial_sort = shape.nodes[node.inputs.front()].kind == PlanShape::NodeKind::PartialSort;
                return gather && gather->getMaintainSortDescription().has_value() == is_above_partial_sort;
            }
            case PlanShape::ExchangeKind::Broadcast:
                return typeid_cast<const BroadcastExchangeStep *>(step) != nullptr;
            case PlanShape::ExchangeKind::Shuffle:
            {
                const auto * shuffle = typeid_cast<const ShuffleExchangeStep *>(step);
                return shuffle && haveSameNames(shuffle->getKeys(), node.exchange_keys);
            }
            case PlanShape::ExchangeKind::Scatter:
            {
                const auto * scatter = typeid_cast<const ScatterExchangeStep *>(step);
                return scatter && haveSameNames(scatter->getKeys(), node.exchange_keys);
            }
        }
        UNREACHABLE();
    }

    /// Whether the exchange gives the kind of distribution that is required.
    static bool canGiveDistribution(const PlanShape::Node & node, const DistributionDescription & required)
    {
        switch (node.exchange_kind)
        {
            case PlanShape::ExchangeKind::Gather:
                return required.node_count == 1;
            case PlanShape::ExchangeKind::Broadcast:
                return required.node_count > 1 && required.is_replicated;
            case PlanShape::ExchangeKind::Shuffle:
                return required.node_count > 1 && !required.is_replicated && !required.columns.empty();
            case PlanShape::ExchangeKind::Scatter:
                return required.node_count > 1 && !required.is_replicated && required.columns.empty() == node.exchange_keys.empty();
        }
        UNREACHABLE();
    }

    /// The distribution of the data that the exchange takes: a gather and a shuffle take the data of all nodes, a
    /// broadcast and a scatter take the data of one node.
    [[nodiscard]] ExpressionProperties sourceOfExchange(const PlanShape::Node & node) const
    {
        ExpressionProperties source;
        if (node.exchange_kind == PlanShape::ExchangeKind::Gather || node.exchange_kind == PlanShape::ExchangeKind::Shuffle)
            source.distribution.node_count = memo.getContext().cluster_node_count;
        return source;
    }

    static const char * exchangeKindName(PlanShape::ExchangeKind kind)
    {
        switch (kind)
        {
            case PlanShape::ExchangeKind::Gather:
                return "gather";
            case PlanShape::ExchangeKind::Shuffle:
                return "shuffle";
            case PlanShape::ExchangeKind::Broadcast:
                return "broadcast";
            case PlanShape::ExchangeKind::Scatter:
                return "scatter";
        }
        UNREACHABLE();
    }

    static String describeNode(const PlanShape::Node & node)
    {
        if (node.kind != PlanShape::NodeKind::Exchange)
            return fmt::format("the node '{}'", node.id);

        String description = fmt::format("the {} exchange '{}'", exchangeKindName(node.exchange_kind), node.id);
        if (!node.exchange_keys.empty())
            description += fmt::format(" by [{}]", fmt::join(node.exchange_keys, ", "));
        return description;
    }

    [[nodiscard]] String describeAlternatives(const DecisionKey & key) const
    {
        Names names;
        for (const auto & alternative : getDecisionAlternatives(memo, key))
        {
            String name = getChoiceName(*alternative);
            const auto * step = alternative->getQueryPlanStep();
            if (const auto * shuffle = typeid_cast<const ShuffleExchangeStep *>(step))
                name += fmt::format(" by [{}]", fmt::join(shuffle->getKeys(), ", "));
            else if (const auto * scatter = typeid_cast<const ScatterExchangeStep *>(step); scatter && !scatter->getKeys().empty())
                name += fmt::format(" by [{}]", fmt::join(scatter->getKeys(), ", "));
            names.push_back(std::move(name));
        }
        return names.empty() ? String("nothing") : fmt::format("{}", fmt::join(names, "; "));
    }

    void noteFailure(bool is_definite, String message)
    {
        const size_t choices_before = choices.size();
        const bool is_better = !failure
            || choices_before > failure->choices_before
            || (choices_before == failure->choices_before && is_definite && !failure->is_definite);
        if (is_better)
            failure = Failure{choices_before, is_definite, std::move(message)};
    }

    void removeChoicesAfter(size_t count)
    {
        while (choices.size() > count)
        {
            chosen_keys.erase(choices.back().key);
            choices.pop_back();
        }
    }

    /// Takes the alternative for the key and matches its inputs. Leaves no choices of this subtree when an input fails.
    bool tryAlternative(const DecisionKey & key, const GroupExpressionPtr & alternative, size_t node, const Nodes & nodes_of_inputs)
    {
        /// A choice is named by its key, so a plan cannot have two different choices for one key. A chain of exchanges
        /// that comes back to a distribution that it had (gather, scatter, gather) would need that.
        if (!chosen_keys.insert(key).second)
            return false;

        const size_t choices_before = choices.size();
        choices.push_back({key, alternative, node});

        for (size_t position = 0; position < alternative->inputs.size(); ++position)
        {
            const auto & input = alternative->inputs[position];
            if (!matchKey(DecisionKey{input.group_id, input.required_properties}, nodes_of_inputs[position]))
            {
                removeChoicesAfter(choices_before);
                return false;
            }
        }
        return true;
    }

    bool matchKey(const DecisionKey & key, size_t node)
    {
        checkStackSize();

        const KeyAtNode key_at_node{key, node};
        if (failed.contains(key_at_node))
            return false;

        const bool matched = shape.nodes[node].kind == PlanShape::NodeKind::Exchange
            ? matchExchange(key, node)
            : matchOperator(key, node);
        if (!matched)
            failed.insert(key_at_node);
        return matched;
    }

    bool tryExchanges(const DecisionKey & key, size_t node)
    {
        const auto & exchange = shape.nodes[node];
        for (const auto & alternative : getDecisionAlternatives(memo, key))
            if (isExchangeOfNode(*alternative, exchange) && tryAlternative(key, alternative, node, exchange.inputs))
                return true;
        return false;
    }

    bool matchExchange(const DecisionKey & key, size_t node)
    {
        const auto & exchange = shape.nodes[node];
        if (!canGiveDistribution(exchange, key.required_properties.distribution))
        {
            noteFailure(/*is_definite=*/ false, fmt::format(
                "The document has {} where the operator above it requires {}", describeNode(exchange), key.required_properties.dump()));
            return false;
        }

        if (tryExchanges(key, node))
            return true;

        /// The search makes the exchanges for a key once, from the implementations that the group has at that time,
        /// so the memo can have no exchange here although the exchange is correct.
        if (enforced.insert(KeyAtNode{key, node}).second)
        {
            optimizer.enforceOverSource(key.group_id, key.required_properties, sourceOfExchange(exchange));
            /// The memo has more alternatives now, so an earlier failure can be a match.
            failed.clear();
            if (tryExchanges(key, node))
                return true;
        }

        noteFailure(/*is_definite=*/ true, fmt::format(
            "The document has {} where the operator above it requires {}; for that the optimizer has: {}",
            describeNode(exchange), key.required_properties.dump(), describeAlternatives(key)));
        return false;
    }

    /// The document nodes that the inputs of the alternative must match. Nothing when the alternative is not the
    /// operator that the document has at `node`.
    std::optional<Nodes> nodesOfInputs(GroupId group_id, const GroupExpression & alternative, size_t node)
    {
        const auto * step = alternative.getQueryPlanStep();

        const auto node_kind = shape.nodes[node].kind;

        if (alternative.isEnforcer())
        {
            /// The sort of a `sort` node: the optimizer keeps a sort without a limit as a required order and adds the
            /// step again. An exchange is taken only at an exchange node. A node of a sort in two phases has a limit,
            /// so its sort is a step of the plan and not a required order.
            const bool is_sort_in_two_phases = node_kind == PlanShape::NodeKind::PartialSort || node_kind == PlanShape::NodeKind::FinalSort;
            if (typeid_cast<const SortingStep *>(step) == nullptr || is_sort_in_two_phases)
                return {};
            return Nodes{node};
        }

        const auto plan_group_it = plan_groups.find(group_id);
        if (plan_group_it == plan_groups.end())
            return nodesOfPartialOperatorInput(group_id, alternative, node);

        const auto & plan_group = plan_group_it->second;
        if (plan_group.owner != node)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "The walk of a plan document is at the node '{}' in a group of the node '{}'",
                shape.nodes[node].id, shape.nodes[plan_group.owner].id);

        /// The final phase of an operator in two phases: the merge of the aggregation states, or the limit over the
        /// merged sorted rows. The rule that splits the operator puts the partial operator into a new group, which the
        /// `partial` node of the document must match.
        const bool is_final_aggregation = node_kind == PlanShape::NodeKind::FinalAggregate
            && typeid_cast<const AggregatingStep *>(plan_group.step);
        const bool is_final_sort = node_kind == PlanShape::NodeKind::FinalSort && typeid_cast<const SortingStep *>(plan_group.step);
        if (is_final_aggregation || is_final_sort)
        {
            const bool is_final_step = is_final_aggregation
                ? typeid_cast<const MergingAggregatedStep *>(step) != nullptr
                : typeid_cast<const LimitStep *>(step) != nullptr;
            if (!is_final_step || alternative.inputs.size() != 1)
                return {};
            const GroupId partial_group_id = alternative.inputs.front().group_id;
            if (plan_groups.contains(partial_group_id))
                return {};
            input_of_partial_operator[partial_group_id] = plan_group.inputs.front();
            return Nodes{shape.nodes[node].inputs.front()};
        }

        if (alternative.inputs.size() != plan_group.inputs.size())
            return {};

        Nodes nodes;
        for (size_t position = 0; position < plan_group.inputs.size(); ++position)
        {
            if (alternative.inputs[position].group_id != plan_group.inputs[position])
                return {};
            const auto input_node = nodeOfInput(alternative.inputs[position], node);
            if (!input_node)
                return {};
            nodes.push_back(*input_node);
        }

        const bool is_read = shape.nodes[node].kind == PlanShape::NodeKind::Read && plan_group.inputs.empty();
        if (is_read && !isReadWithMode(alternative, shape.nodes[node].read_mode))
            return {};

        return nodes;
    }

    /// Whether the alternative is the first phase of the operator that the document has at `node`.
    [[nodiscard]] bool isPartialOperatorOfNode(const GroupExpression & alternative, size_t node) const
    {
        const auto * step = alternative.getQueryPlanStep();
        const auto node_kind = shape.nodes[node].kind;

        if (node_kind == PlanShape::NodeKind::PartialAggregate)
            return typeid_cast<const AggregatingStep *>(step) != nullptr
                && dynamic_cast<const PartialAggregationStrategy *>(alternative.strategy.get()) != nullptr;

        if (node_kind == PlanShape::NodeKind::PartialSort)
        {
            const auto * sorting = typeid_cast<const SortingStep *>(step);
            return sorting && sorting->isPartialTopN();
        }

        return false;
    }

    /// For a group that the split of an operator in two phases added.
    std::optional<Nodes> nodesOfPartialOperatorInput(GroupId group_id, const GroupExpression & alternative, size_t node) const
    {
        const auto operator_input = input_of_partial_operator.find(group_id);
        if (operator_input == input_of_partial_operator.end())
            return {};

        /// Only the partial operator over the input of the operator of the document. The group can also have the
        /// result of other rules, for example a partial aggregation below a join.
        if (!isPartialOperatorOfNode(alternative, node)
            || alternative.inputs.size() != 1
            || alternative.inputs.front().group_id != operator_input->second)
            return {};

        const auto input_node = nodeOfInput(alternative.inputs.front(), node);
        if (!input_node)
            return {};
        return Nodes{*input_node};
    }

    bool matchOperator(const DecisionKey & key, size_t node)
    {
        for (const auto & alternative : getDecisionAlternatives(memo, key))
        {
            const auto nodes_of_inputs = nodesOfInputs(key.group_id, *alternative, node);
            if (nodes_of_inputs && tryAlternative(key, alternative, node, *nodes_of_inputs))
                return true;
        }

        noteFailure(/*is_definite=*/ true, fmt::format(
            "No alternative of the optimizer matches {} and its inputs where {} is required; the optimizer has: {}",
            describeNode(shape.nodes[node]), key.required_properties.dump(), describeAlternatives(key)));
        return false;
    }

    CascadesOptimizer & optimizer;
    const Memo & memo;
    const PlanShape & shape;

    UnorderedMapWithMemoryTracking<GroupId, PlanGroup> plan_groups;
    /// For the group that the split of an aggregation or of a sort in two phases added: the input group of the operator.
    UnorderedMapWithMemoryTracking<GroupId, GroupId> input_of_partial_operator;

    /// The choices of the walk so far, in the order of the walk.
    VectorWithMemoryTracking<Choice> choices;
    UnorderedSetWithMemoryTracking<DecisionKey, DecisionKeyHash> chosen_keys;
    /// Keys that cannot match a node, so the walk does not try them again from another alternative above.
    UnorderedSetWithMemoryTracking<KeyAtNode, KeyAtNodeHash> failed;
    /// Keys for which the optimizer was asked to make the exchanges again.
    UnorderedSetWithMemoryTracking<KeyAtNode, KeyAtNodeHash> enforced;
    std::optional<Failure> failure;
};

}

PlanPins pinPlanShape(CascadesOptimizer & optimizer, const PlanShape & shape, const DecisionKey & root_key)
{
    return PlanShapeMatcher(optimizer, shape).match(root_key);
}

}
