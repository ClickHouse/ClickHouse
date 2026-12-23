#pragma once

#include <Core/Joins.h>

#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/JoinNode.h>
#include <Interpreters/HashTablesStatistics.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/JoinOperator.h>
#include <Interpreters/TableJoin.h>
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

    UInt64 max_bytes_before_external_join = 0;

    bool enable_hash_join_row_store = true;
    /// Both inputs are stored sorted by one of the equality keys.
    bool inputs_sorted_by_join_key = false;
    Float64 min_rows_ratio_for_hash_join_row_store = 0;
    UInt64 min_rows_for_packed_string_keys_in_hash_join = 0;
    UInt64 min_string_column_bytes_for_hash_join_row_store = 0;

    String initial_query_id;
    std::chrono::milliseconds lock_acquire_timeout{};

    std::optional<UInt64> rhs_size_estimation;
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

    explicit JoinAlgorithmParams(const Context & context);

    JoinAlgorithmParams(
        const JoinSettings & join_settings,
        UInt64 max_threads_,
        UInt64 hash_table_key_hash_,
        UInt64 join_output_key_hash_,
        UInt64 max_entries_for_hash_table_stats_,
        String initial_query_id_,
        std::chrono::milliseconds lock_acquire_timeout_);
};

/// The checks that `chooseJoinAlgorithm` does before the choice, with its `right_storage_columns`.
/// They reject a mixed condition without a hash algorithm, and a right column that a table of the `Join` engine
/// does not have.
void checkJoinBeforeAlgorithmChoice(
    const TableJoin & table_join, const Block & right_header, const VectorWithMemoryTracking<String> & right_storage_columns);

/** Choose JOIN algorithm for table join, right table expression, right table expression header and planner context.
  * Table join structure can be modified during JOIN algorithm choosing for special JOIN algorithms.
  * For example JOIN with Dictionary engine, or JOIN with JOIN engine.
  * The join has keys, or its right side is a table of the `Join` engine. The caller constructs `ConstantJoin` and
  * `PasteJoin` itself: they are the only implementations of their joins.
  * For a join with a prepared storage, `right_storage_columns` has the column of the storage for each column of
  * the right header. It is empty for a column that the query computes.
  */
std::shared_ptr<IJoin> chooseJoinAlgorithm(
    std::shared_ptr<TableJoin> & table_join,
    const VectorWithMemoryTracking<String> & right_storage_columns,
    SharedHeader left_table_expression_header,
    SharedHeader right_table_expression_header,
    const JoinAlgorithmParams & params);

using TableExpressionSet = std::unordered_set<const IQueryTreeNode *>;
TableExpressionSet extractTableExpressionsSet(const TableExpressionNodePtr & node);

std::set<JoinTableSide> extractJoinTableSidesFromExpression(
    const IQueryTreeNode * expression_root_node,
    const TableExpressionSet & left_table_expressions,
    const TableExpressionSet & right_table_expressions,
    const JoinNode & join_node);

QueryTreeNodePtr getJoinExpressionFromNode(const JoinNode & join_node);

}
