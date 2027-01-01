#pragma once

#include <Analyzer/IQueryTreeNode.h>
#include <Common/ListWithMemoryTracking.h>
#include <Core/QueryProcessingStage.h>
#include <Parsers/IAST_fwd.h>
#include <Processors/QueryPlan/QueryPlan.h>

namespace DB
{

struct StorageLimits;
using StorageLimitsList = ListWithMemoryTracking<StorageLimits>;

std::unique_ptr<QueryPlan> createLocalPlan(
    const ASTPtr & query_ast,
    const Block & header,
    ContextPtr context,
    QueryProcessingStage::Enum processed_stage,
    size_t shard_num,
    size_t shard_count,
    const StorageLimitsList & storage_limits,
    bool build_logical_plan = false,
    const std::string & default_database = {});
}
