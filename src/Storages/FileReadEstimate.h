#pragma once

#include <Core/Names.h>
#include <base/types.h>
#include <memory>
#include <optional>

namespace DB
{

class ConditionSelectivityEstimator;

/// Statistics of the files selected for a read, from their footers or a data lake manifest.
struct FileReadEstimate
{
    bool pruned_data_files = false;
    /// A data lake snapshot may have live delete files.
    bool has_delete_files = false;
    /// Rows left after file pruning and any deletions the metadata can count.
    std::optional<UInt64> rows;
    std::shared_ptr<const ConditionSelectivityEstimator> estimator;
    /// Columns with estimated distinct counts, see `ColumnStatsOrigin::EstimatedFromMetadata`.
    NameSet distinct_values_from_metadata;
};

}
