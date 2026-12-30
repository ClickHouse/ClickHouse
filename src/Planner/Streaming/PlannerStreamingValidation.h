#pragma once

#include <Analyzer/IQueryTreeNode.h>

#include <Core/QueryProcessingStage.h>

namespace DB
{

struct SelectQueryOptions;

/// Throws if the query cannot run over an unbounded stream.
void validateStreamingQueryNode(const QueryTreeNodePtr & query_tree, const SelectQueryOptions & select_query_options);

/// Throws if the union cannot run over an unbounded stream.
void validateStreamingUnionNode(const QueryTreeNodePtr & query_tree, const SelectQueryOptions & select_query_options);

/// Throws if the read of a streaming query did not stop at FetchColumns.
void validateStreamingReadStage(QueryProcessingStage::Enum from_stage);

}
