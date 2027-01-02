#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/JoinOperator.h>
#include <Interpreters/JoinSpec.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <QueryPipeline/SizeLimits.h>

#include <memory>

namespace DB
{

class IKeyValueEntity;
class StorageJoin;
struct QueryJoinSpillBudget;

/// A runtime filter that the join can replace with one from its hash table.
struct JoinRuntimeFilter
{
    SharedRuntimeFilterDescriptor descriptor;
    /// The key that the filter checks, as a position in the right header.
    size_t right_key = 0;
};

/// What a join algorithm executes, and how. The choice of the algorithm fills it. After that it does not change:
/// a join with other parameters gets a changed copy.
struct JoinParameters
{
    JoinSpecPtr spec;
    JoinSettings settings;
    bool join_use_nulls = false;
    /// The spill threshold that `settings` give on this server. 0 disables the spill.
    UInt64 max_bytes_before_external_join = 0;
    /// The ratio part alone: the spill budget of the whole query, which its hash joins divide through `query_spill_budget`.
    UInt64 max_bytes_in_query_before_external_join = 0;
    std::shared_ptr<QueryJoinSpillBudget> query_spill_budget;
    TemporaryDataOnDiskScopePtr tmp_data;

    VectorWithMemoryTracking<JoinRuntimeFilter> runtime_filters;
    /// Positions in the right header. Empty disables the row store.
    VectorWithMemoryTracking<size_t> row_store_candidate_columns;

    /// The prepared right side, at most one of the two.
    std::shared_ptr<StorageJoin> storage_join;
    std::shared_ptr<const IKeyValueEntity> storage_key_value;
    /// The column of the storage for each column of the right header. Empty for a column that the query computes.
    VectorWithMemoryTracking<String> right_storage_columns;

    [[nodiscard]] bool hasPreparedStorage() const { return storage_join || storage_key_value; }
    [[nodiscard]] bool canUseParallelLayout() const
    {
        return (isInnerOrLeft(spec->kind) || isRightOrFull(spec->kind)) && !hasPreparedStorage();
    }
    /// Whether the join returns the columns of the side as `Nullable`, with `NULL` in the rows without a match.
    [[nodiscard]] bool forceNullableLeft() const { return join_use_nulls && isRightOrFull(spec->kind); }
    [[nodiscard]] bool forceNullableRight() const { return join_use_nulls && isLeftOrFull(spec->kind); }
    [[nodiscard]] bool isRowStoreEnabled() const { return !row_store_candidate_columns.empty(); }
    [[nodiscard]] bool collectAnalyzeStats() const { return settings.join_analyze_mode != JoinAnalyzeMode::None; }
    [[nodiscard]] bool collectExactMatches() const { return settings.join_analyze_mode == JoinAnalyzeMode::Exact; }
    [[nodiscard]] SizeLimits getSizeLimits() const;
    /// A new scope for the temporary files of one join. Null when the server has no temporary storage.
    [[nodiscard]] TemporaryDataOnDiskScopePtr getTempDataOnDisk() const;
};

using JoinParametersPtr = std::shared_ptr<const JoinParameters>;

}
