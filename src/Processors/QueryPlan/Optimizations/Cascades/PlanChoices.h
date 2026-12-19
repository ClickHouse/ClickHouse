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

/// A hash of the groups of the memo with their logical and physical expressions. It does not use step
/// descriptions, which depend on the description length limit of `EXPLAIN`.
String computeMemoDigest(const Memo & memo);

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

private:
    VectorWithMemoryTracking<DecisionKey> keys;
    UnorderedMapWithMemoryTracking<DecisionKey, size_t, DecisionKeyHash> label_of_key;
};

/// The pins of the `_internal_cascades_choose` query parameter, resolved against the memo.
struct PlanPins
{
    String digest;
    /// Set when the digest of the parameter is not the digest of this memo: the parameter was made for another
    /// planning (another query, or a subquery that the same query plans separately), so it is not applied here.
    bool digest_mismatch = false;
    UnorderedMapWithMemoryTracking<DecisionKey, GroupExpressionPtr, DecisionKeyHash> alternative_of_key;
    UnorderedMapWithMemoryTracking<DecisionKey, String, DecisionKeyHash> label_of_key;
    UnorderedSetWithMemoryTracking<DecisionKey, DecisionKeyHash> used_keys;

    [[nodiscard]] bool active() const { return !digest_mismatch && !alternative_of_key.empty(); }
};

/// Parses `{"version": 1, "digest": "...", "pins": {"D2": "Shuffle HashJoin", "D9": 2}}`. A pin names its alternative
/// by name, or by its number among the alternatives of the key (needed when two alternatives have the same name).
PlanPins parsePlanPins(const String & json, const Memo & memo, const DecisionLabels & labels, const String & memo_digest);

/// One node of the extracted plan, recorded for the report.
struct ExtractedNode
{
    size_t depth = 0;
    DecisionKey key;
    GroupExpressionPtr chosen;
    bool pinned = false;
    Float64 subtree_cost = 0;  /// Computed again from the chosen inputs when pins are applied.
};

/// The text of `EXPLAIN cascades_choices = <level>`. Level 1: the plan tree with the alternatives of each key and
/// the keys of their inputs, then those input keys that are not in the plan. Level 2: also every other key that the
/// extraction can reach.
String formatChoicesReport(
    const Memo & memo,
    const CostConfig & cost_config,
    const DecisionLabels & labels,
    const VectorWithMemoryTracking<ExtractedNode> & nodes,
    const String & memo_digest,
    const std::optional<PlanPins> & pins,
    UInt64 level);

}
