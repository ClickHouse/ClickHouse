#pragma once

#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context_fwd.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/MergeTree/WhatIf/WhatIfResult.h>

namespace DB
{

/// The share of the rows of parts that pass the filter, from column statistics
bool tryEstimateWithStatistics(
    WhatIfCandidateResult & result,
    const MergeTreeIndexPtr & index_helper,
    ReadFromMergeTree * read_step,
    const RangesInDataParts & parts,
    const ActionsDAG::Node * filter_node,
    ContextPtr context);

}
