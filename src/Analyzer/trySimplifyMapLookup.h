#pragma once

#include <Analyzer/IQueryTreeNode.h>
#include <Interpreters/Context_fwd.h>
#include <functional>

namespace DB
{
class ColumnNode;
class FunctionNode;
class DataTypeMap;

/// A change in dictionary encoding preserves the bytes of a `String` key.
bool haveCompatibleMapLookupKeys(const DataTypeMap & input, const DataTypeMap & output);

/// Return an expression only for columns the caller permits the rewrite to expand.
using MapColumnResolver = std::function<QueryTreeNodePtr(const ColumnNode &)>;

/// Simplify a constant-key lookup on a resolved map expression, or return nullptr to leave it intact.
/// The caller must preserve access checks for all original columns, including inputs removed by simplification.
QueryTreeNodePtr trySimplifyMapLookup(
    const FunctionNode & lookup, const ContextPtr & context, const MapColumnResolver & resolve_column);

}
