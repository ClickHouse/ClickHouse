#include <Processors/QueryPlan/Optimizations/Cascades/PlanChoices.h>

#include <Processors/QueryPlan/Optimizations/Cascades/Cost.h>
#include <Processors/QueryPlan/Optimizations/Cascades/ImplementationStrategy.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Memo.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Statistics.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Processors/QueryPlan/LogicalExchangeStep.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/Exception.h>
#include <Common/SipHash.h>
#include <Formats/FormatSettings.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>

#include <algorithm>

#include <boost/functional/hash.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

size_t DecisionKeyHash::operator()(const DecisionKey & key) const
{
    size_t hash = 0;
    boost::hash_combine(hash, key.group_id);
    boost::hash_combine(hash, ExpressionPropertiesHash{}(key.required_properties));
    return hash;
}

GroupExpressions getDecisionAlternatives(const Memo & memo, const DecisionKey & key)
{
    GroupExpressions alternatives;
    for (const auto & expression : memo.getGroup(key.group_id)->physical_expressions)
        if (expression->cost && expression->cost->buildable && expression->answers(key.required_properties))
            alternatives.push_back(expression);
    return alternatives;
}

String getChoiceName(const GroupExpression & expression)
{
    /// Join and replicated-subplan strategies share the logical step; their name is the strategy.
    if (dynamic_cast<const IJoinStrategy *>(expression.strategy.get()) != nullptr
        || dynamic_cast<const ReplicatedSubplanStrategy *>(expression.strategy.get()) != nullptr)
    {
        String name = expression.strategy->getName();
        if (!expression.description_suffix.empty())
            name += " " + expression.description_suffix;
        if (expression.getQueryPlanStep()->getStepDescription().ends_with("swapped"))
            name += " swapped";
        return name;
    }

    static constexpr size_t max_name_length = 100;
    String name = expression.getDescription();
    while (!name.empty() && name.back() == ' ')
        name.pop_back();
    if (name.size() > max_name_length)
        name = name.substr(0, max_name_length) + "...";
    return name;
}

String dumpTypedProperties(const ExpressionProperties & properties)
{
    String result = properties.dump();
    if (!properties.distribution.hash_type_names.empty())
        result += fmt::format(" hash types [{}]", fmt::join(properties.distribution.hash_type_names, ","));
    if (properties.sorting_for_window)
        result += " for window";
    return result;
}

String computeMemoDigest(const Memo & memo)
{
    SipHash hash;
    auto update_string = [&](const String & value)
    {
        hash.update(value.size());
        hash.update(value.data(), value.size());
    };

    for (GroupId group_id = 0; group_id < memo.getGroupCount(); ++group_id)
    {
        const auto group = memo.getGroup(group_id);
        hash.update(group_id);
        hash.update(group->logical_expressions.size());
        for (const auto & expression : group->logical_expressions)
        {
            update_string(expression->getName());
            for (const auto & input : expression->inputs)
                hash.update(input.group_id);
        }
        hash.update(group->physical_expressions.size());
        for (const auto & expression : group->physical_expressions)
        {
            update_string(expression->getName());
            update_string(expression->strategy ? expression->strategy->getName() : String{});
            update_string(expression->description_suffix);
            update_string(dumpTypedProperties(expression->properties));
            for (const auto & enforced : expression->enforced_for)
                update_string(dumpTypedProperties(enforced));
            for (const auto & input : expression->inputs)
            {
                hash.update(input.group_id);
                update_string(dumpTypedProperties(input.required_properties));
            }
        }
    }
    return getSipHash128AsHexString(hash).substr(0, 16);
}

DecisionLabels::DecisionLabels(const Memo & memo, const DecisionKey & root)
{
    DequeWithMemoryTracking<DecisionKey> queue;
    auto add = [&](const DecisionKey & key)
    {
        if (label_of_key.contains(key))
            return;
        keys.push_back(key);
        label_of_key.emplace(key, keys.size());
        queue.push_back(key);
    };

    add(root);
    while (!queue.empty())
    {
        const DecisionKey key = queue.front();
        queue.pop_front();
        for (const auto & alternative : getDecisionAlternatives(memo, key))
            for (const auto & input : alternative->inputs)
                add(DecisionKey{input.group_id, input.required_properties});
    }
}

std::optional<size_t> DecisionLabels::find(const DecisionKey & key) const
{
    auto it = label_of_key.find(key);
    if (it == label_of_key.end())
        return std::nullopt;
    return it->second;
}

static size_t parseLabel(const String & text, const DecisionLabels & labels)
{
    size_t label = 0;
    if (text.size() < 2 || text[0] != 'D' || !std::all_of(text.begin() + 1, text.end(), [](char c) { return isdigit(c); }))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The pin key '{}' is not a label of the form `D<number>`", text);
    label = std::stoull(text.substr(1));
    if (label == 0 || label > labels.size())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The pin key '{}' is not a label of this memo, which has the labels D1 to D{}",
            text, labels.size());
    return label;
}

static String listAlternatives(const GroupExpressions & alternatives)
{
    String result;
    for (size_t i = 0; i < alternatives.size(); ++i)
        result += fmt::format("{}{} '{}'", i == 0 ? "" : ", ", i + 1, getChoiceName(*alternatives[i]));
    return result;
}

PlanPins parsePlanPins(const String & json, const Memo & memo, const DecisionLabels & labels, const String & memo_digest)
{
    Poco::JSON::Object::Ptr object;
    try
    {
        Poco::JSON::Parser parser;
        object = parser.parse(json).extract<Poco::JSON::Object::Ptr>();
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The pins parameter is not a valid JSON object: {}", e.displayText());
    }
    if (!object)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The pins parameter is not a JSON object");

    for (const auto & name : object->getNames())
        if (name != "version" && name != "digest" && name != "pins")
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown field '{}' in the pins parameter", name);
    if (object->has("version") && object->getValue<Int64>("version") != 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported version {} of the pins parameter, the supported version is 1",
            object->getValue<Int64>("version"));
    if (!object->has("digest") || !object->has("pins"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The pins parameter needs the fields `digest` and `pins`");

    PlanPins pins;
    pins.digest = object->getValue<String>("digest");
    if (pins.digest != memo_digest)
    {
        pins.digest_mismatch = true;
        return pins;
    }

    auto pin_object = object->getObject("pins");
    if (!pin_object)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The field `pins` of the pins parameter is not a JSON object");

    for (const auto & label_text : pin_object->getNames())
    {
        const DecisionKey & key = labels.getKey(parseLabel(label_text, labels));
        const auto alternatives = getDecisionAlternatives(memo, key);
        const auto value = pin_object->get(label_text);

        GroupExpressionPtr chosen;
        if (value.isInteger())
        {
            const Int64 number = value.convert<Int64>();
            if (number < 1 || static_cast<size_t>(number) > alternatives.size())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} has no alternative number {}; its alternatives are: {}",
                    label_text, number, listAlternatives(alternatives));
            chosen = alternatives[number - 1];
        }
        else if (value.isString())
        {
            const String name = value.convert<String>();
            GroupExpressions matches;
            for (const auto & alternative : alternatives)
                if (getChoiceName(*alternative) == name)
                    matches.push_back(alternative);
            /// A query that runs keeps shorter descriptions of the steps that the plan had before Cascades than
            /// `EXPLAIN` prints (`Expression` instead of `Expression (Before GROUP BY)`), so the name in the report
            /// can be longer than the name here.
            if (matches.empty())
                for (const auto & alternative : alternatives)
                    if (name.starts_with(getChoiceName(*alternative) + " "))
                        matches.push_back(alternative);
            if (matches.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} has no alternative '{}'; its alternatives are: {}",
                    label_text, name, listAlternatives(alternatives));
            if (matches.size() > 1)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} has {} alternatives named '{}'; give the number instead: {}",
                    label_text, matches.size(), name, listAlternatives(alternatives));
            chosen = matches.front();
        }
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The pin of {} is neither an alternative name nor a number", label_text);

        pins.alternative_of_key.emplace(key, chosen);
        pins.label_of_key.emplace(key, label_text);
    }
    return pins;
}

namespace
{

String formatInputs(const GroupExpression & expression, const DecisionLabels & labels)
{
    VectorWithMemoryTracking<String> inputs;
    for (const auto & input : expression.inputs)
    {
        auto label = labels.find(DecisionKey{input.group_id, input.required_properties});
        inputs.push_back(label ? DecisionLabels::format(*label) : fmt::format("#{}", input.group_id));
    }
    if (inputs.empty())
        return {};
    return fmt::format("  inputs {}", fmt::join(inputs, ", "));
}

void formatAlternatives(
    WriteBuffer & out,
    const Memo & memo,
    const CostConfig & cost_config,
    const DecisionLabels & labels,
    const DecisionKey & key,
    const GroupExpressionPtr & chosen,
    const String & indent,
    UnorderedSetWithMemoryTracking<DecisionKey, DecisionKeyHash> & mentioned_keys)
{
    const auto alternatives = getDecisionAlternatives(memo, key);
    for (size_t i = 0; i < alternatives.size(); ++i)
    {
        const auto & alternative = *alternatives[i];
        out << indent << (alternatives[i] == chosen ? "* " : "  ") << (i + 1) << " " << getChoiceName(alternative)
            << "  " << alternative.properties.dump()
            << fmt::format("  cost {:.4g}", alternative.cost->subtree_cost.total(cost_config))
            << formatInputs(alternative, labels) << "\n";
        for (const auto & input : alternative.inputs)
            mentioned_keys.insert(DecisionKey{input.group_id, input.required_properties});
    }
}

String formatKeyHeader(const Memo & memo, const DecisionLabels & labels, const DecisionKey & key)
{
    auto label = labels.find(key);
    const auto group = memo.getGroup(key.group_id);
    const Float64 rows = group->statistics ? group->statistics->estimated_row_count : 0;
    return fmt::format("{}  group {}  {}  rows {:.4g}",
        label ? DecisionLabels::format(*label) : String("D?"), key.group_id, dumpTypedProperties(key.required_properties), rows);
}

/// The value that pins `alternative` among `alternatives`: its name, or its number when another alternative has the same name.
String formatPinValue(const GroupExpressions & alternatives, const GroupExpressionPtr & alternative)
{
    const String name = getChoiceName(*alternative);
    size_t same_name = 0;
    size_t number = 0;
    for (size_t i = 0; i < alternatives.size(); ++i)
    {
        if (getChoiceName(*alternatives[i]) == name)
            ++same_name;
        if (alternatives[i] == alternative)
            number = i + 1;
    }
    if (same_name > 1)
        return std::to_string(number);
    WriteBufferFromOwnString out;
    writeJSONString(name, out, FormatSettings{});
    return out.str();
}

bool isExchange(const GroupExpression & expression)
{
    return dynamic_cast<const LogicalExchangeStep *>(expression.getQueryPlanStep()) != nullptr;
}

/// The two sides of a close call. When both have the same name, the properties they produce tell them apart, and when
/// these are the same too, their inputs do.
String formatChoicePair(const GroupExpression & chosen, const GroupExpression & other, const DecisionLabels & labels)
{
    const String chosen_name = getChoiceName(chosen);
    const String other_name = getChoiceName(other);
    if (chosen_name != other_name)
        return fmt::format("{} -> {}", chosen_name, other_name);
    if (chosen.properties.dump() != other.properties.dump())
        return fmt::format("{} {} -> {}", chosen_name, chosen.properties.dump(), other.properties.dump());
    return fmt::format("{} ({}) -> ({})", chosen_name, formatInputs(chosen, labels).substr(2), formatInputs(other, labels).substr(2));
}

/// For each decision of the plan, the cheapest other alternative within `max_delta` of the chosen one, with the pin that
/// selects it, closest first. Choices between operators or strategies come first; choices that only move an exchange
/// (where the plan gathers, shuffles or broadcasts) are listed apart, because most of them are small shifts of one step.
void formatCloseCalls(
    WriteBuffer & out,
    const Memo & memo,
    const CostConfig & cost_config,
    const DecisionLabels & labels,
    const VectorWithMemoryTracking<ExtractedNode> & nodes)
{
    static constexpr size_t max_lines = 8;
    static constexpr Float64 max_delta = 0.5;

    struct CloseCall
    {
        Float64 delta = 0;
        String line;
    };
    VectorWithMemoryTracking<CloseCall> strategy_calls;
    VectorWithMemoryTracking<CloseCall> exchange_calls;
    UnorderedSetWithMemoryTracking<DecisionKey, DecisionKeyHash> seen;
    for (const auto & node : nodes)
    {
        if (!seen.insert(node.key).second)
            continue;
        const auto alternatives = getDecisionAlternatives(memo, node.key);
        const Float64 chosen_cost = node.chosen->cost->subtree_cost.total(cost_config);
        GroupExpressionPtr runner_up;
        for (const auto & alternative : alternatives)
            if (alternative != node.chosen
                && (!runner_up || alternative->cost->subtree_cost.total(cost_config) < runner_up->cost->subtree_cost.total(cost_config)))
                runner_up = alternative;
        if (!runner_up || chosen_cost <= 0)
            continue;

        const Float64 delta = runner_up->cost->subtree_cost.total(cost_config) / chosen_cost - 1;
        if (delta > max_delta)
            continue;
        const String label = DecisionLabels::format(*labels.find(node.key));
        CloseCall call{delta, fmt::format("  {}  {}  {:+.1f}%  {{\"{}\": {}}}",
            label, formatChoicePair(*node.chosen, *runner_up, labels), delta * 100, label, formatPinValue(alternatives, runner_up))};
        (isExchange(*node.chosen) || isExchange(*runner_up) ? exchange_calls : strategy_calls).push_back(std::move(call));
    }

    auto print = [&](VectorWithMemoryTracking<CloseCall> & calls, const char * title)
    {
        if (calls.empty())
            return;
        std::stable_sort(calls.begin(), calls.end(), [](const CloseCall & lhs, const CloseCall & rhs) { return lhs.delta < rhs.delta; });
        out << title << "\n";
        for (size_t i = 0; i < std::min(calls.size(), max_lines); ++i)
            out << calls[i].line << "\n";
        if (calls.size() > max_lines)
            out << "  ... " << (calls.size() - max_lines) << " more\n";
        out << "\n";
    };
    print(strategy_calls, "Close calls between operators or strategies (the cheapest other alternative within +50%, and its pin):");
    print(exchange_calls, "Close calls that move an exchange (gather, shuffle or broadcast at another place):");
}

}

String formatChoicesReport(
    const Memo & memo,
    const CostConfig & cost_config,
    const DecisionLabels & labels,
    const VectorWithMemoryTracking<ExtractedNode> & nodes,
    const String & memo_digest,
    const std::optional<PlanPins> & pins,
    UInt64 level)
{
    WriteBufferFromOwnString out;
    out << "digest " << memo_digest << "\n";
    const size_t node_count = memo.getContext().cluster_node_count;
    out << "planned for " << node_count << (node_count == 1 ? " node" : " nodes")
        << "; the parameter `_internal_cascades_cluster_node_count` plans for another node count, 1 gives the one-node plan\n";
    if (pins)
    {
        if (pins->digest_mismatch)
            out << "pins: not applied, the parameter has digest " << pins->digest << "\n";
        else
            out << "pins: " << pins->used_keys.size() << " applied\n";
    }
    if (pins && pins->active() && !nodes.empty())
    {
        const auto & root = nodes.front();
        const auto best = memo.getGroup(root.key.group_id)->getBestImplementation(root.key.required_properties, cost_config).expression;
        const Float64 best_cost = best->cost->subtree_cost.total(cost_config);
        out << fmt::format("plan cost {:.4g}, the best plan without pins {:.4g} ({:+.1f}%)\n",
            root.subtree_cost, best_cost, best_cost > 0 ? (root.subtree_cost / best_cost - 1) * 100 : 0.0);
    }
    out << "\n";
    formatCloseCalls(out, memo, cost_config, labels, nodes);

    UnorderedSetWithMemoryTracking<DecisionKey, DecisionKeyHash> printed_keys;
    UnorderedSetWithMemoryTracking<DecisionKey, DecisionKeyHash> mentioned_keys;
    for (const auto & node : nodes)
    {
        const String indent(node.depth * 2, ' ');
        out << indent << formatKeyHeader(memo, labels, node.key) << "\n";
        out << indent << "    " << getChoiceName(*node.chosen) << (node.pinned ? "  [pinned]" : "")
            << fmt::format("  subtree cost {:.4g}", node.subtree_cost) << "\n";
        if (printed_keys.insert(node.key).second)
            formatAlternatives(out, memo, cost_config, labels, node.key, node.chosen, indent + "      ", mentioned_keys);
    }

    auto print_key_list = [&](const VectorWithMemoryTracking<DecisionKey> & keys)
    {
        for (const auto & key : keys)
        {
            if (!printed_keys.insert(key).second)
                continue;
            out << formatKeyHeader(memo, labels, key) << "\n";
            const auto best = memo.getGroup(key.group_id)->getBestImplementation(key.required_properties, cost_config).expression;
            formatAlternatives(out, memo, cost_config, labels, key, best, "      ", mentioned_keys);
        }
    };

    VectorWithMemoryTracking<DecisionKey> next_level;
    for (size_t label = 1; label <= labels.size(); ++label)
        if (mentioned_keys.contains(labels.getKey(label)) && !printed_keys.contains(labels.getKey(label)))
            next_level.push_back(labels.getKey(label));
    if (!next_level.empty())
    {
        out << "\nKeys of the alternatives that are not in the plan:\n";
        print_key_list(next_level);
    }

    if (level >= 2)
    {
        VectorWithMemoryTracking<DecisionKey> rest;
        for (size_t label = 1; label <= labels.size(); ++label)
            if (!printed_keys.contains(labels.getKey(label)))
                rest.push_back(labels.getKey(label));
        if (!rest.empty())
        {
            out << "\nAll other keys:\n";
            print_key_list(rest);
        }
    }

    return out.str();
}

}
