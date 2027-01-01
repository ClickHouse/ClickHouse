#pragma once

#include <functional>
#include <unordered_set>

#include <Analyzer/HashUtils.h>
#include <Analyzer/IQueryTreeNode.h>

namespace DB
{

class QueryNode;

/** Shared helpers for cleaning up the key list of `GROUP BY` and `LIMIT BY`. Both group rows by
  * the distinct combinations of their key values. A key is dropped or rewritten only when this
  * grouping stays the same and the old value can still be computed from the keys that remain, so
  * the result (including the columns that `GROUP BY` outputs) does not change.
  */

/// Returns true if `node` is an ordinary deterministic function computed only from `keys` (every
/// column it reads is one of the keys). Such a value is the same for all rows in a group, so this
/// key can be dropped without changing the grouping.
/// A key of a type for which `equalKeysCanDiffer` is true does not count as a key.
bool isExpressionFunctionOfKeys(const QueryTreeNodePtr & node, const QueryTreeNodePtrWithLocalHashSet & keys);

/// Whether two values of the type can be one group although a function tells them apart.
/// The keys `0.` and `-0.` are one group, and so are the NaN values with different bits, but `reinterpretAsUInt64`
/// or `1 / x` of them differ. A value of `Dynamic`, `Variant` or `JSON` can be a floating point number.
bool equalKeysCanDiffer(const DataTypePtr & type);

/// Removes, in place, every key that is a function of the other keys.
void removeKeysThatAreFunctionsOfOtherKeys(QueryTreeNodes & keys);

/// Returns a new key list with injective functions replaced by their non-constant arguments. An
/// injective function gives the same grouping as its arguments, so the result does not change. When
/// `allow_suspicious_types` is false, a function is left as is if unwrapping it would turn a
/// `Dynamic` or `Variant` argument into a key. A node found in `keys_to_keep` is kept as it is and
/// is not unwrapped further: `LIMIT BY` runs after aggregation, so it must not be rewritten past a
/// `GROUP BY` key into columns that no longer exist there.
QueryTreeNodes unwrapInjectiveFunctionsInKeys(
    const QueryTreeNodes & keys, bool allow_suspicious_types, const QueryTreeNodePtrWithLocalHashIgnoreAliasesSet * keys_to_keep = nullptr);

/// The `GROUP BY` keys of `query_node`, of all grouping sets.
QueryTreeNodes getGroupByKeys(const QueryNode & query_node);

/// Returns true if `node`, in an expression computed after `GROUP BY`, is a key, read from the aggregation result.
/// Under `group_by_use_nulls` the analyzer replaces a key there with a copy converted to `Nullable`, not equal to the key.
bool isGroupByKeyAfterAggregation(const QueryTreeNodePtr & node, const QueryTreeNodes & group_by_keys);

/// The nodes of `query_node`, outside of its subqueries, for which `is_candidate` holds and that are `GROUP BY` keys read
/// from the aggregation result (see `isGroupByKeyAfterAggregation`). Collected before a pass rewrites any of them.
std::unordered_set<QueryTreeNodePtr> collectGroupByKeyNodesAfterAggregation(
    const QueryNode & query_node, const std::function<bool(const QueryTreeNodePtr &)> & is_candidate);

/// functions computed after aggregation that take a function group by key as an argument: they read the key, not its arguments
/// where and prewhere get their own copy of the nodes they share with other clauses
std::unordered_set<QueryTreeNodePtr> collectGroupByKeyReaders(QueryNode & query_node);

}
