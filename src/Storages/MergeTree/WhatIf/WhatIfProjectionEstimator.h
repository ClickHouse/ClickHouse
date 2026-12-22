#pragma once

#include <Interpreters/Context_fwd.h>
#include <Interpreters/WhatIf/HypotheticalObjectStore.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/MergeTree/WhatIf/WhatIfResult.h>
#include <Storages/StorageInMemoryMetadata.h>

#include <functional>
#include <optional>

namespace DB
{

class MergeTreeData;
struct ProjectionDescription;
struct WhatIfSettings;
struct HypotheticalProjection;
struct WhatIfScanBudget;

/// plans the query again with this hypothetical projection and records its outcome
using WeighHypotheticalProjection = std::function<void(const std::shared_ptr<HypotheticalProjection> &)>;

/// the stored definition, or empty with a reason when a column or setting that it binds to changed
/// `table_id` is the name the query found the table by: grants are checked on it
std::optional<ProjectionDescription> refreshHypotheticalProjection(
    const HypotheticalObjectStore::ProjectionEntry & hypothetical,
    const StorageID & table_id,
    const StorageMetadataPtr & metadata,
    const ContextPtr & context,
    String & reason);

/// like evaluateIndex, for a hypothetical projection
WhatIfCandidateResult evaluateProjection(
    const HypotheticalObjectStore::ProjectionEntry & hypothetical,
    ReadFromMergeTree * read_step,
    const ReadFromMergeTree::AnalysisResult & analysis,
    const RangesInDataParts & baseline_parts,
    const WhatIfSettings & settings,
    const WeighHypotheticalProjection & weigh,
    WhatIfScanBudget & budget,
    ContextPtr context);

}
