#pragma once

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
/// key can be dropped without changing the grouping. The values of `aggregation_keys` are not
/// computed from the columns they read.
bool isExpressionFunctionOfKeys(
    const QueryTreeNodePtr & node, const QueryTreeNodePtrWithLocalHashSet & keys, const QueryTreeNodes & aggregation_keys = {});

/// Removes, in place, every key that is a function of the other keys.
void removeKeysThatAreFunctionsOfOtherKeys(
    QueryTreeNodes & keys,
    const QueryTreeNodes & aggregation_keys = {},
    const QueryTreeNodePtrWithLocalHashIgnoreAliasesSet & keys_to_keep = {});

/// Whether `query` has `formatRow` or a named `tuple`. A remote server calculates them with other names of arguments
/// (https://github.com/ClickHouse/ClickHouse/issues/130512), so such a query must not start to return other results.
bool hasFunctionThatWritesArgumentNames(const QueryTreeNodePtr & query);

/// The arguments of the functions `grouping` of `query`, which must be `GROUP BY` keys.
QueryTreeNodePtrWithLocalHashIgnoreAliasesSet getGroupingFunctionArguments(const QueryTreeNodePtr & query);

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

/// functions computed after aggregation that take a function group by key as an argument: they read the key, not its arguments
/// where and prewhere get their own copy of the nodes they share with other clauses
std::unordered_set<QueryTreeNodePtr> collectGroupByKeyReaders(QueryNode & query_node);

}
