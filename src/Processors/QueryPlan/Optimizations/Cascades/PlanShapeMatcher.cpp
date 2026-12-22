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
    /// For each input: whether the plan has a sort of the rows of that input. The optimizer removes such a sort step
    /// and keeps its order as a requirement for the input.
    VectorWithMemoryTracking<bool> has_sort_of_input;
};

/// A place of the walk: the document node that the plan of a key must match.
struct Place
{
    size_t node = 0;
    /// The document has a sort of the rows of this place, so the plan can have a sort step as its first step. In
    /// other places a sort that the optimizer adds is not a step of the document.
    bool can_start_with_sort = false;
    /// A gather above merges the rows in their order and no node between sorts them, so the order comes from a node
    /// below: the requirement for it can go to the inputs of this place.
    bool gives_order_to_gather = false;

    bool operator==(const Place & other) const = default;
};

struct KeyAtPlace
{
    DecisionKey key;
    Place place;

    bool operator==(const KeyAtPlace & other) const = default;
};

struct KeyAtPlaceHash
{
    size_t operator()(const KeyAtPlace & value) const
    {
        size_t hash = DecisionKeyHash()(value.key);
        boost::hash_combine(hash, value.place.node);
        boost::hash_combine(hash, value.place.can_start_with_sort);
        boost::hash_combine(hash, value.place.gives_order_to_gather);
        return hash;
    }
};

using Places = VectorWithMemoryTracking<Place>;

/// The same names, each the same number of times, in any order. An exchange can have one key two times, and it then
/// sends a row to another node than an exchange with that key one time.
bool haveSameNames(Names left, Names right)
{
    std::ranges::sort(left);
    std::ranges::sort(right);
    return left == right;
}

/// Walks the document and the memo together from the root. At an operator node it takes an alternative that has the
/// inputs of the plan that the optimizer got, so an alternative from a rule that changes the plan (a join with its sides
/// exchanged, an aggregation below a join) does not match. At an exchange node it takes an exchange that the optimizer
/// puts above the first step of the exchange's input node. Nowhere else it takes an exchange. It takes a sort that the
/// optimizer adds only where a node of the document sorts: a `sort` node, or the input of a `window` node. When an
/// alternative does not lead to a match of the whole subtree, the walk tries the next one.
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

        /// The first step of the plan can be a sort: then the optimizer has it as the order of the result.
        const Place root_place{
            rootNodeOf(plan_groups.at(root_key.group_id).owner), !root_key.required_properties.sorting.empty(), false};
        if (!matchKey(root_key, root_place))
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
        {
            plan_group.inputs.push_back(input.group_id);
            plan_group.has_sort_of_input.push_back(!input.required_properties.sorting.empty());
        }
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

    /// The place that an input of an alternative at `place` must match. `has_sort_of_input` says that the plan of the
    /// node has a sort of the rows of this input. Nothing when the input must give an order that no node of the
    /// document makes in that place: then a sort would go below the border of two nodes.
    [[nodiscard]] std::optional<Place> placeOfInput(const GroupExpression::Input & input, const Place & place, bool has_sort_of_input) const
    {
        const size_t node = place.node;
        const bool is_order_required = !input.required_properties.sorting.empty();
        /// The order that a gather above needs goes on to this input when the node has no sort for it.
        const bool gives_order_to_gather = place.gives_order_to_gather && is_order_required && !has_sort_of_input;

        const size_t input_owner = plan_groups.at(input.group_id).owner;
        if (input_owner == node)
            return Place{node, has_sort_of_input, gives_order_to_gather};

        const size_t input_node = inputOfNode(node, input_owner);
        if (!is_order_required)
            return Place{input_node, false, false};

        const auto & input_shape = shape.nodes[input_node];
        const bool is_exchange = input_shape.kind == PlanShape::NodeKind::Exchange;
        /// A gather that merges sorted rows gives the order. Its input must have the order without a sort here.
        if (is_exchange && input_shape.merges_sorted_rows)
            return Place{input_node, false, false};
        /// The `window` node below gives the order, so the requirement for it goes to that node.
        if (!has_sort_of_input && shape.nodes[node].takes_order_of_input)
            return Place{input_node, false, false};
        if (!has_sort_of_input)
            return gives_order_to_gather && !is_exchange ? std::optional<Place>(Place{input_node, false, true}) : std::nullopt;

        if (!is_exchange)
            return Place{input_node, true, false};
        /// The rows lose their order in any other exchange. Only a `window` node sorts the rows that it gets from it.
        if (shape.nodes[node].kind == PlanShape::NodeKind::Window)
            return Place{input_node, true, false};
        return {};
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
                const bool merges_sorted_rows = is_above_partial_sort || node.merges_sorted_rows;
                return gather && gather->getMaintainSortDescription().has_value() == merges_sorted_rows;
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

    /// The properties of the data that the exchange takes: a gather and a shuffle take the data of all nodes, a
    /// broadcast and a scatter take the data of one node. A gather that merges sorted rows takes them in their order.
    [[nodiscard]] ExpressionProperties sourceOfExchange(const PlanShape::Node & node, const ExpressionProperties & required) const
    {
        ExpressionProperties source;
        if (node.exchange_kind == PlanShape::ExchangeKind::Gather || node.exchange_kind == PlanShape::ExchangeKind::Shuffle)
            source.distribution.node_count = memo.getContext().cluster_node_count;
        if (node.merges_sorted_rows)
        {
            source.sorting = required.sorting;
            source.sorting_for_window = required.sorting_for_window;
        }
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
    bool tryAlternative(const DecisionKey & key, const GroupExpressionPtr & alternative, size_t node, const Places & places_of_inputs)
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
            if (!matchKey(DecisionKey{input.group_id, input.required_properties}, places_of_inputs[position]))
            {
                removeChoicesAfter(choices_before);
                return false;
            }
        }
        return true;
    }

    bool matchKey(const DecisionKey & key, const Place & place)
    {
        checkStackSize();

        const KeyAtPlace key_at_place{key, place};
        if (failed.contains(key_at_place))
            return false;

        const bool matched = shape.nodes[place.node].kind == PlanShape::NodeKind::Exchange
            ? matchExchange(key, place)
            : matchOperator(key, place);
        if (!matched)
            failed.insert(key_at_place);
        return matched;
    }

    static bool isSort(const GroupExpression & alternative)
    {
        return alternative.isEnforcer() && typeid_cast<const SortingStep *>(alternative.getQueryPlanStep()) != nullptr;
    }

    /// Takes a sort that the optimizer adds for the key. The plan below the sort must match the same node.
    bool trySorts(const DecisionKey & key, size_t node)
    {
        for (const auto & alternative : getDecisionAlternatives(memo, key))
            if (isSort(*alternative) && tryAlternative(key, alternative, node, Places{Place{node, false, false}}))
                return true;
        return false;
    }

    bool tryExchanges(const DecisionKey & key, size_t node)
    {
        const auto & exchange = shape.nodes[node];
        /// The input of a gather that merges sorted rows has the order without a sort above it.
        const Places places_of_inputs{Place{exchange.inputs.front(), false, exchange.merges_sorted_rows}};
        for (const auto & alternative : getDecisionAlternatives(memo, key))
            if (isExchangeOfNode(*alternative, exchange) && tryAlternative(key, alternative, node, places_of_inputs))
                return true;
        return false;
    }

    bool matchExchange(const DecisionKey & key, const Place & place)
    {
        const size_t node = place.node;
        const auto & exchange = shape.nodes[node];

        /// The node above sorts the rows that it gets from the exchange: the sort is above the exchange.
        const bool is_order_required = !key.required_properties.sorting.empty();
        if (is_order_required && !exchange.merges_sorted_rows && place.can_start_with_sort)
            return trySorts(key, node);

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
        if (enforced.insert(KeyAtPlace{key, place}).second)
        {
            optimizer.enforceOverSource(
                key.group_id, key.required_properties, sourceOfExchange(exchange, key.required_properties));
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

    /// The places that the inputs of the alternative must match. Nothing when the alternative is not the operator that
    /// the document has at `place`.
    std::optional<Places> placesOfInputs(GroupId group_id, const GroupExpression & alternative, const Place & place)
    {
        const auto * step = alternative.getQueryPlanStep();

        const size_t node = place.node;
        const auto node_kind = shape.nodes[node].kind;

        if (alternative.isEnforcer())
        {
            /// The sort of a node that sorts: the optimizer keeps a sort without a limit as a required order and adds
            /// the step again. An exchange is taken only at an exchange node. A node of a sort in two phases has a
            /// limit, so its sort is a step of the plan and not a required order.
            const bool is_sort_in_two_phases = node_kind == PlanShape::NodeKind::PartialSort || node_kind == PlanShape::NodeKind::FinalSort;
            if (!isSort(alternative) || is_sort_in_two_phases || !place.can_start_with_sort)
                return {};
            return Places{Place{node, false, false}};
        }

        const auto plan_group_it = plan_groups.find(group_id);
        if (plan_group_it == plan_groups.end())
            return placesOfPartialOperatorInput(group_id, alternative, node);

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
            return Places{Place{shape.nodes[node].inputs.front(), false, false}};
        }

        if (alternative.inputs.size() != plan_group.inputs.size())
            return {};

        Places places;
        for (size_t position = 0; position < plan_group.inputs.size(); ++position)
        {
            if (alternative.inputs[position].group_id != plan_group.inputs[position])
                return {};
            const auto input_place = placeOfInput(alternative.inputs[position], place, plan_group.has_sort_of_input[position]);
            if (!input_place)
                return {};
            places.push_back(*input_place);
        }

        const bool is_read = shape.nodes[node].kind == PlanShape::NodeKind::Read && plan_group.inputs.empty();
        if (is_read && !isReadWithMode(alternative, shape.nodes[node].read_mode))
            return {};

        return places;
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
    [[nodiscard]] std::optional<Places> placesOfPartialOperatorInput(
        GroupId group_id, const GroupExpression & alternative, size_t node) const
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

        const auto input_place = placeOfInput(alternative.inputs.front(), Place{node, false, false}, /*has_sort_of_input=*/ false);
        if (!input_place)
            return {};
        return Places{*input_place};
    }

    bool matchOperator(const DecisionKey & key, const Place & place)
    {
        /// The rows can have the required order without a sort, for example from a `window` node below with the same
        /// order. So the alternatives without a sort are tried first.
        for (const bool take_sort : {false, true})
        {
            for (const auto & alternative : getDecisionAlternatives(memo, key))
            {
                if (isSort(*alternative) != take_sort)
                    continue;
                const auto places_of_inputs = placesOfInputs(key.group_id, *alternative, place);
                if (places_of_inputs && tryAlternative(key, alternative, place.node, *places_of_inputs))
                    return true;
            }
        }

        noteFailure(/*is_definite=*/ true, fmt::format(
            "No alternative of the optimizer matches {} and its inputs where {} is required; the optimizer has: {}",
            describeNode(shape.nodes[place.node]), key.required_properties.dump(), describeAlternatives(key)));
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
    UnorderedSetWithMemoryTracking<KeyAtPlace, KeyAtPlaceHash> failed;
    /// Keys for which the optimizer was asked to make the exchanges again.
    UnorderedSetWithMemoryTracking<KeyAtPlace, KeyAtPlaceHash> enforced;
    std::optional<Failure> failure;
};

}

PlanPins pinPlanShape(CascadesOptimizer & optimizer, const PlanShape & shape, const DecisionKey & root_key)
{
    return PlanShapeMatcher(optimizer, shape).match(root_key);
}

}
