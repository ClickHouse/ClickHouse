#pragma once

#include <Interpreters/Context_fwd.h>

#include <functional>

namespace DB
{

class IQueryTreeNode;
using QueryTreeNodePtr = std::shared_ptr<IQueryTreeNode>;

class IAST;
class IStorage;

void inlineMaterializedCTEIfNeeded(QueryTreeNodePtr & node, ContextPtr context);

/// The query of a view (also of the table function `view`) and the tables of `Merge` are not a part of the query tree,
/// while a CTE that reads them can depend on them as on its own subqueries (e.g. a view can propagate totals or read
/// a remote table). Returns true if `storage_predicate` holds for `storage` or for a storage read through it, directly
/// or through other views and `Merge` tables, or `ast_predicate` holds for a node of the query of such a view.
/// The table functions in the query of a view are not analyzed, so a table function that can read other tables or
/// remote servers (e.g. `merge` or `remote`) counts as a match.
bool isMatchingStorageReadThrough(
    const IStorage & storage,
    const ContextPtr & context,
    const std::function<bool(const IStorage &)> & storage_predicate,
    const std::function<bool(const IAST &)> & ast_predicate);

}
