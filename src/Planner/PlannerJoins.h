#pragma once

#include <Core/Joins.h>

#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/JoinNode.h>
#include <Interpreters/HashTablesStatistics.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/JoinOperator.h>
#include <Interpreters/JoinParameters.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/QueryPlan.h>

namespace DB
{

struct SelectQueryInfo;

struct JoinAlgorithmParams
{
    bool join_any_take_last_row;

    UInt64 hash_table_key_hash;
    UInt64 join_output_key_hash;
    bool collect_hash_table_stats_during_joins;
    UInt64 max_entries_for_hash_table_stats;

    UInt64 parallel_hash_join_threshold;
    HashJoinLayout hash_join_layout;

    UInt64 grace_hash_join_initial_buckets;
    UInt64 grace_hash_join_max_buckets;

    UInt64 max_size_to_preallocate_for_joins;
    UInt64 max_threads;

    bool enable_hash_join_row_store = true;
    /// Both inputs are stored sorted by one of the equality keys.
    bool inputs_sorted_by_join_key = false;
    Float64 min_rows_ratio_for_hash_join_row_store = 0;
    UInt64 min_rows_for_packed_string_keys_in_hash_join = 0;
    UInt64 min_string_column_bytes_for_hash_join_row_store = 0;

    String initial_query_id;
    std::chrono::milliseconds lock_acquire_timeout{};

    std::optional<UInt64> rhs_size_estimation;
    /// The average size of a value of each column of the right header, 0 if unknown. Empty when nobody needs the sizes.
    VectorWithMemoryTracking<Float64> right_column_avg_bytes;
    /// The average size of the only key of the hash table, with the 8-byte offset of a `ColumnString`.
    /// 0 is unknown, also for a join with `OR`, with several keys, or on a key that an expression computes.
    Float64 right_hash_key_avg_bytes = 0;
    /// The previous complete probe of this join, read once from the statistics of the join output.
    std::optional<HashJoinMatchEntry> previous_run;
    /// See `IJoin::getProbeStreamsCutoff`.
    size_t probe_streams_cutoff = 0;
    std::optional<UInt64> result_rows_estimation;

    /// The rows of the right side from this host's own estimate of its read, for the choice of packed `String` keys when
    /// `rhs_size_estimation` is unknown, with or without statistics of the key.
    std::optional<UInt64> local_rhs_rows_estimation;
    /// The sender of the plan estimated the right side below `min_rows_for_packed_string_keys_in_hash_join`. A host with no
    /// row estimate of its own follows it.
    bool sender_estimated_small_right_side = false;
    /// This host added a runtime filter that passes mostly the left rows which match. See `tryAddJoinRuntimeFilter`.
    bool runtime_filter_keeps_matching_rows = false;

    JoinAlgorithmParams(
        const JoinSettings & join_settings,
        UInt64 max_threads_,
        UInt64 hash_table_key_hash_,
        UInt64 join_output_key_hash_,
        UInt64 max_entries_for_hash_table_stats_,
        String initial_query_id_,
        std::chrono::milliseconds lock_acquire_timeout_);
};

/// The checks that `chooseJoinAlgorithm` does before the choice. They reject a mixed condition without a hash algorithm,
/// and a right column that a table of the `Join` engine does not have. `parameters` do not need a specification yet.
void checkJoinBeforeAlgorithmChoice(const JoinParameters & parameters, bool has_mixed_condition, const Block & right_header);

/** Chooses the join algorithm and completes `parameters` for it.
  * The join has keys, or its right side is a table of the `Join` engine. The caller constructs `ConstantJoin` and
  * `PasteJoin` itself: they are the only implementations of their joins.
  */
std::shared_ptr<IJoin> chooseJoinAlgorithm(JoinParameters parameters, const JoinAlgorithmParams & params);

using TableExpressionSet = std::unordered_set<const IQueryTreeNode *>;
TableExpressionSet extractTableExpressionsSet(const TableExpressionNodePtr & node);

std::set<JoinTableSide> extractJoinTableSidesFromExpression(
    const IQueryTreeNode * expression_root_node,
    const TableExpressionSet & left_table_expressions,
    const TableExpressionSet & right_table_expressions,
    const JoinNode & join_node);

QueryTreeNodePtr getJoinExpressionFromNode(const JoinNode & join_node);

}
