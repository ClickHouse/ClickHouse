#pragma once

#include <Analyzer/IQueryTreeNode.h>

namespace DB
{

class PlannerQueryProcessingInfo;
struct SelectQueryOptions;

/// Throws if the query cannot run over an unbounded stream.
void validateStreamingQueryNode(
    const QueryTreeNodePtr & query_tree,
    const PlannerQueryProcessingInfo & query_processing_info,
    const SelectQueryOptions & select_query_options);

}
