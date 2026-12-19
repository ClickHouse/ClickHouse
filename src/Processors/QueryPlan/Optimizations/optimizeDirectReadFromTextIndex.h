#pragma once

namespace DB
{

class ActionsDAG;
struct StorageInMemoryMetadata;

namespace QueryPlanOptimizations
{

/// Returns true if `dag` has a text-search function that the text index transforms rewrite
/// and the partition key reads a column of a `text` index.
bool hasTextSearchFunctionOnTextIndexedPartitionKey(const StorageInMemoryMetadata & metadata, const ActionsDAG & dag);

}

}
