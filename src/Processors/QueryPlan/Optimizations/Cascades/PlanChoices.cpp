#include <Processors/QueryPlan/Optimizations/Cascades/PlanChoices.h>

#include <Processors/QueryPlan/Optimizations/Cascades/Cost.h>
#include <Processors/QueryPlan/Optimizations/Cascades/ImplementationStrategy.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Memo.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Statistics.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Processors/QueryPlan/LogicalExchangeStep.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Storages/IStorage.h>
#include <Storages/StorageSnapshot.h>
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

namespace
{

String formatFingerprint(UInt64 hash)
{
    return fmt::format("{:04x}", hash & 0xffff);
}

void updateWithString(SipHash & hash, const String & value)
{
    hash.update(value.size());
    hash.update(value.data(), value.size());
}

}

const Fingerprints::GroupIdentity & Fingerprints::identity(GroupId group_id)
{
    if (auto it = identities.find(group_id); it != identities.end())
        return it->second;

    const auto group = memo.getGroup(group_id);
    const auto & expression = group->logical_expressions.empty() ? *group->physical_expressions.front() : *group->logical_expressions.front();

    SipHash columns_hash;
    for (const auto & name : expression.getQueryPlanStep()->getOutputHeader()->getNames())
        updateWithString(columns_hash, name);

    GroupIdentity result;
    if (expression.inputs.empty())
    {
        SipHash leaf_hash;
        updateWithString(leaf_hash, expression.getQueryPlanStep()->getName());
        /// The table tells apart reads of tables with the same columns.
        if (const auto * source = dynamic_cast<const SourceStepWithFilter *>(expression.getQueryPlanStep());
            source && source->getStorageSnapshot())
            updateWithString(leaf_hash, source->getStorageSnapshot()->storage.getStorageID().getFullTableName());
        leaf_hash.update(columns_hash.get64());
        result.leaves.push_back(leaf_hash.get64());
    }
    else
    {
        for (const auto & input : expression.inputs)
        {
            /// Copied: the recursion adds entries to `identities`.
            const auto input_leaves = identity(input.group_id).leaves;
            result.leaves.insert(result.leaves.end(), input_leaves.begin(), input_leaves.end());
        }
        std::sort(result.leaves.begin(), result.leaves.end());
    }

    /// The step type tells apart groups with the same columns over the same tables, such as an `Expression` that keeps
    /// the columns of the aggregation below it.
    SipHash hash;
    updateWithString(hash, expression.getQueryPlanStep()->getName());
    hash.update(columns_hash.get64());
    for (const auto leaf : result.leaves)
        hash.update(leaf);
    result.hash = hash.get64();
    return identities.emplace(group_id, std::move(result)).first->second;
}

String Fingerprints::ofKey(const DecisionKey & key)
{
    SipHash hash;
    hash.update(identity(key.group_id).hash);
    updateWithString(hash, dumpTypedProperties(key.required_properties));
    return formatFingerprint(hash.get64());
}

String Fingerprints::ofPlan(GroupId root_group_id)
{
    SipHash hash;
    hash.update(identity(root_group_id).hash);
    return formatFingerprint(hash.get64());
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

namespace
{

/// Splits a label `<letter><number>.<fingerprint>` into the number and the fingerprint.
std::pair<size_t, String> parseLabel(const String & text, char letter, const char * what)
{
    const size_t dot = text.find('.');
    const bool valid = text.size() > 2 && text[0] == letter && dot != String::npos && dot > 1 && text.size() - dot - 1 == 4
        && std::all_of(text.begin() + 1, text.begin() + dot, [](char c) { return isdigit(c); })
        && std::all_of(text.begin() + dot + 1, text.end(), [](char c) { return isxdigit(c); });
    if (!valid)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "'{}' is not a {} label of the form `{}<number>.<fingerprint>`, for example `{}1.3f2a`; copy it from `EXPLAIN cascades_choices`",
            text, what, letter, letter);
    return {std::stoull(text.substr(1, dot - 1)), text.substr(dot + 1)};
}

String listAlternatives(const GroupExpressions & alternatives)
{
    String result;
    for (size_t i = 0; i < alternatives.size(); ++i)
        result += fmt::format("{}{} '{}'", i == 0 ? "" : ", ", i + 1, getChoiceName(*alternatives[i]));
    return result;
}

/// The key of a label `D<number>.<fingerprint>`: the key with that number when its fingerprint matches, otherwise the one
/// key with that fingerprint. Anything else is an error: a pin must never select another key.
DecisionKey resolveKeyLabel(const String & text, const Memo & memo, const DecisionLabels & labels, Fingerprints & fingerprints)
{
    const auto [number, fingerprint] = parseLabel(text, 'D', "key");
    if (number >= 1 && number <= labels.size() && fingerprints.ofKey(labels.getKey(number)) == fingerprint)
        return labels.getKey(number);

    VectorWithMemoryTracking<size_t> matches;
    for (size_t label = 1; label <= labels.size(); ++label)
        if (fingerprints.ofKey(labels.getKey(label)) == fingerprint)
            matches.push_back(label);
    if (matches.size() == 1)
        return labels.getKey(matches.front());

    const String now = number >= 1 && number <= labels.size()
        ? fmt::format("; {} is now {}", DecisionLabels::format(number), DecisionLabels::format(number, fingerprints.ofKey(labels.getKey(number))))
        : String{};
    if (matches.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The pin key {} is not in this plan: no key has the fingerprint {}{}. The plan changed or is planned for another "
            "node count (it is planned for {}); take a new report",
            text, fingerprint, now, memo.getContext().cluster_node_count);
    VectorWithMemoryTracking<String> names;
    for (const auto label : matches)
        names.push_back(DecisionLabels::format(label, fingerprint));
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "The pin key {} is ambiguous: the keys {} have the fingerprint {}{}; take a new report",
        text, fmt::join(names, ", "), fingerprint, now);
}

GroupExpressionPtr resolveAlternative(const String & label_text, const Poco::Dynamic::Var & value, const GroupExpressions & alternatives)
{
    if (value.isInteger())
    {
        const Int64 number = value.convert<Int64>();
        if (number < 1 || static_cast<size_t>(number) > alternatives.size())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} has no alternative number {}; its alternatives are: {}",
                label_text, number, listAlternatives(alternatives));
        return alternatives[number - 1];
    }
    if (!value.isString())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The pin of {} is neither an alternative name nor a number", label_text);

    const String name = value.convert<String>();
    GroupExpressions matches;
    for (const auto & alternative : alternatives)
        if (getChoiceName(*alternative) == name)
            matches.push_back(alternative);
    /// A query that runs keeps shorter descriptions of the steps that the plan had before Cascades than `EXPLAIN` prints
    /// (`Expression` instead of `Expression (Before GROUP BY)`), so the name in the report can be longer than the name here.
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
    return matches.front();
}

}

std::optional<PlanPins> parsePlanPins(
    const String & json, const Memo & memo, const DecisionLabels & labels, Fingerprints & fingerprints, const String & plan_fingerprint)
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
        if (name != "version" && name != "pins")
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown field '{}' in the pins parameter", name);
    if (!object->has("version") || object->getValue<Int64>("version") != 2)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The pins parameter needs `\"version\": 2`, the form `{{\"version\": 2, \"pins\": {{\"P1.3f2a\": {{\"D2.7c2e\": \"...\"}}}}}}`");
    auto plans_object = object->getObject("pins");
    if (!plans_object)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The pins parameter needs the field `pins` with an object for each plan");

    String plan_label;
    for (const auto & label : plans_object->getNames())
    {
        if (parseLabel(label, 'P', "plan").second != plan_fingerprint)
            continue;
        if (!plan_label.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The pins parameter has two entries for this plan: {} and {}", plan_label, label);
        plan_label = label;
    }
    if (plan_label.empty())
        return std::nullopt;

    auto pin_object = plans_object->getObject(plan_label);
    if (!pin_object)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The pins of {} are not a JSON object", plan_label);

    PlanPins pins;
    for (const auto & label_text : pin_object->getNames())
    {
        const DecisionKey key = resolveKeyLabel(label_text, memo, labels, fingerprints);
        const auto chosen = resolveAlternative(label_text, pin_object->get(label_text), getDecisionAlternatives(memo, key));
        if (!pins.alternative_of_key.emplace(key, chosen).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Two pins of {} select the same key, the second is {}", plan_label, label_text);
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

String formatKeyHeader(const Memo & memo, const DecisionLabels & labels, Fingerprints & fingerprints, const DecisionKey & key)
{
    auto label = labels.find(key);
    const auto group = memo.getGroup(key.group_id);
    const Float64 rows = group->statistics ? group->statistics->estimated_row_count : 0;
    return fmt::format("{}  group {}  {}  rows {:.4g}",
        label ? DecisionLabels::format(*label, fingerprints.ofKey(key)) : String("D?"), key.group_id,
        dumpTypedProperties(key.required_properties), rows);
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
    Fingerprints & fingerprints,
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
        const String label = DecisionLabels::format(*labels.find(node.key), fingerprints.ofKey(node.key));
        CloseCall call{delta, fmt::format("  {}  {}  {:+.1f}%  \"{}\": {}",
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
    print(strategy_calls, "Close calls between operators or strategies (the cheapest other alternative within +50%, and the pin that selects it):");
    print(exchange_calls, "Close calls that move an exchange (gather, shuffle or broadcast at another place):");
}

}

String formatCloseCalls(
    const Memo & memo,
    const CostConfig & cost_config,
    const DecisionLabels & labels,
    Fingerprints & fingerprints,
    const VectorWithMemoryTracking<ExtractedNode> & nodes)
{
    WriteBufferFromOwnString out;
    formatCloseCalls(out, memo, cost_config, labels, fingerprints, nodes);
    return out.str();
}

String formatChoicesReport(
    const Memo & memo,
    const CostConfig & cost_config,
    const DecisionLabels & labels,
    Fingerprints & fingerprints,
    const VectorWithMemoryTracking<ExtractedNode> & nodes,
    const String & plan_label,
    const std::optional<PlanPins> & pins,
    UInt64 level)
{
    WriteBufferFromOwnString out;
    const size_t node_count = memo.getContext().cluster_node_count;
    out << "plan " << plan_label << "  planned for " << node_count << (node_count == 1 ? " node" : " nodes")
        << "; the parameter `_internal_cascades_cluster_node_count` plans for another node count, 1 gives the one-node plan\n";
    out << "pins of this plan: {\"version\": 2, \"pins\": {\"" << plan_label << "\": {}}}\n";
    if (pins)
        out << "pins: " << pins->used_keys.size() << " applied\n";
    if (pins && !nodes.empty())
    {
        const auto & root = nodes.front();
        const auto best = memo.getGroup(root.key.group_id)->getBestImplementation(root.key.required_properties, cost_config).expression;
        const Float64 best_cost = best->cost->subtree_cost.total(cost_config);
        out << fmt::format("plan cost {:.4g}, the best plan without pins {:.4g} ({:+.1f}%)\n",
            root.subtree_cost, best_cost, best_cost > 0 ? (root.subtree_cost / best_cost - 1) * 100 : 0.0);
    }
    out << "\n";
    formatCloseCalls(out, memo, cost_config, labels, fingerprints, nodes);

    UnorderedSetWithMemoryTracking<DecisionKey, DecisionKeyHash> printed_keys;
    UnorderedSetWithMemoryTracking<DecisionKey, DecisionKeyHash> mentioned_keys;
    for (const auto & node : nodes)
    {
        const String indent(node.depth * 2, ' ');
        out << indent << formatKeyHeader(memo, labels, fingerprints, node.key) << "\n";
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
            out << formatKeyHeader(memo, labels, fingerprints, key) << "\n";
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
