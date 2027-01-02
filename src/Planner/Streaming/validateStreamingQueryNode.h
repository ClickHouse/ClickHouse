#pragma once

#include <Analyzer/IQueryTreeNode.h>

namespace DB
{

/// Rejects the constructs that are not supported over an unbounded STREAM (they would wait for its end).
void validateStreamingQueryNode(const QueryTreeNodePtr & query_tree);

}
