#pragma once

#include <Processors/QueryPlan/Optimizations/Cascades/Group.h>
#include <Processors/QueryPlan/Optimizations/Cascades/GroupExpression.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Properties.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <optional>

namespace DB
{

class Memo;
struct CostConfig;
class QueryFoldedConstantsCache;

/// One cost-based choice of the Cascades memo: which alternative of a group answers a required property set.
/// The extraction of the best plan makes the same choice for the same key wherever the plan reaches the key,
/// so a choice can be named by its key instead of by a position in the plan tree.
struct DecisionKey
{
    GroupId group_id = INVALID_GROUP_ID;
    ExpressionProperties required_properties;

    bool operator==(const DecisionKey & other) const = default;
};

struct DecisionKeyHash
{
    size_t operator()(const DecisionKey & key) const;
};

/// The alternatives of a key: the physical expressions of the group that answer the required properties,
/// have a cost and have an implementation for every input. In the order of the group's physical expressions.
GroupExpressions getDecisionAlternatives(const Memo & memo, const DecisionKey & key);

/// A short name of an alternative for reports and pins, for example `Shuffle HashJoin (by p_partkey)`.
String getChoiceName(const GroupExpression & expression);

/// The required properties with the fields that `ExpressionProperties::dump` does not print.
String dumpTypedProperties(const ExpressionProperties & properties);

/// Short checks of what a key or a plan is: four hex digits that do not depend on the group numbers or on the order of
/// the memo, so a pin still finds its key when other parts of the memo change, and does not select a key that only has
/// the same label. A group is identified by its logical subtree: the content of its first logical step (every parameter
/// of the step, see `calculateStepContentHash`) and the identities of its inputs, so two groups match only if they
/// compute the same. Step descriptions are not used: a query that runs has shorter ones than `EXPLAIN`.
class Fingerprints
{
public:
    /// `folded_constants` makes a constant that the query folded from a non-deterministic expression (`now()`) count as
    /// that expression, so `EXPLAIN` and the query that runs after it agree.
    Fingerprints(const Memo & memo_, const QueryFoldedConstantsCache * folded_constants_)
        : memo(memo_), folded_constants(folded_constants_)
    {
    }

    /// The logical subtree of the key's group with the required properties, which include the node count of a
    /// distributed key.
    [[nodiscard]] String ofKey(const DecisionKey & key);

    /// The logical subtree of the root group: the same for every planning of the same query or subquery, and different
    /// for subqueries that compute different results.
    [[nodiscard]] String ofPlan(GroupId root_group_id);

    /// The logical subtree of the group, in all 64 bits: it names the group in a statistics bundle
    /// (`StatisticsBundle.h`), where a short label could match another group.
    [[nodiscard]] String ofGroup(GroupId group_id);

private:
    UInt64 identity(GroupId group_id);

    const Memo & memo;
    const QueryFoldedConstantsCache * folded_constants;
    UnorderedMapWithMemoryTracking<GroupId, UInt64> identities;
};

/// Labels `D1`, `D2`, ... of every key that the extraction can reach from the root. The keys are numbered by a
/// breadth-first walk over all alternatives in memo order, which does not depend on the chosen alternatives,
/// so a key has the same label in the report of a query with or without pins.
class DecisionLabels
{
public:
    DecisionLabels(const Memo & memo, const DecisionKey & root);

    [[nodiscard]] std::optional<size_t> find(const DecisionKey & key) const;
    [[nodiscard]] const DecisionKey & getKey(size_t label) const { return keys.at(label - 1); }
    [[nodiscard]] size_t size() const { return keys.size(); }
    static String format(size_t label) { return "D" + std::to_string(label); }
    static String format(size_t label, const String & fingerprint) { return format(label) + "." + fingerprint; }

private:
    VectorWithMemoryTracking<DecisionKey> keys;
    UnorderedMapWithMemoryTracking<DecisionKey, size_t, DecisionKeyHash> label_of_key;
};

/// The pins of the `_internal_cascades_choose` query parameter for one plan, resolved against its memo.
struct PlanPins
{
    UnorderedMapWithMemoryTracking<DecisionKey, GroupExpressionPtr, DecisionKeyHash> alternative_of_key;
    UnorderedMapWithMemoryTracking<DecisionKey, String, DecisionKeyHash> label_of_key;
    UnorderedSetWithMemoryTracking<DecisionKey, DecisionKeyHash> used_keys;
};

/// Parses `{"version": 2, "pins": {"P1.3f2a": {"D2.7c2e": "Shuffle HashJoin", "D9.01b4": 2}}}` and returns the pins of the
/// plan whose fingerprint is `plan_fingerprint`, or nothing when the parameter has none for it: the parameter can pin
/// several plans of a query, and each planning takes its own. The number of a plan label is the position of the plan in
/// the report and is not checked. A key label is looked up by its number, and when the fingerprint of that key differs,
/// by the fingerprint alone; a key that cannot be found is an error, so the pins never select another key. A pin names
/// its alternative by name, or by its number among the alternatives of the key (needed when two have the same name).
std::optional<PlanPins> parsePlanPins(
    const String & json, const Memo & memo, const DecisionLabels & labels, Fingerprints & fingerprints, const String & plan_fingerprint);

/// One node of the extracted plan, recorded for the report.
struct ExtractedNode
{
    size_t depth = 0;
    DecisionKey key;
    GroupExpressionPtr chosen;
    bool pinned = false;
    Float64 subtree_cost = 0;  /// Computed again from the chosen inputs when pins are applied.
};

/// The close calls of the plan as in the report: for each decision, the cheapest other alternative and the pin that
/// selects it. Empty when the plan has none.
String formatCloseCalls(
    const Memo & memo,
    const CostConfig & cost_config,
    const DecisionLabels & labels,
    Fingerprints & fingerprints,
    const VectorWithMemoryTracking<ExtractedNode> & nodes);

/// The text of `EXPLAIN cascades_choices = <level>` for one plan, labeled `plan_label` (`P1.3f2a`). Level 1: the plan tree
/// with the alternatives of each key and the keys of their inputs, then those input keys that are not in the plan.
/// Level 2: also every other key that the extraction can reach.
String formatChoicesReport(
    const Memo & memo,
    const CostConfig & cost_config,
    const DecisionLabels & labels,
    Fingerprints & fingerprints,
    const VectorWithMemoryTracking<ExtractedNode> & nodes,
    const String & plan_label,
    const std::optional<PlanPins> & pins,
    UInt64 level);

}
