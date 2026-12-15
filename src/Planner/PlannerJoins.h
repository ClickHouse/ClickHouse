#pragma once

#include <Core/Joins.h>
#include <Core/ColumnsWithTypeAndName.h>

#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/JoinNode.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/HashTablesStatistics.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/JoinOperator.h>
#include <Interpreters/TableJoin.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/QueryPlan.h>

namespace DB
{

struct SelectQueryInfo;

/** Join clause represent single JOIN ON section clause.
  * Join clause consists of JOIN keys and conditions.
  *
  * JOIN can contain multiple clauses in JOIN ON section.
  * Example: SELECT * FROM test_table_1 AS t1 INNER JOIN test_table_2 AS t2 ON t1.id = t2.id OR t1.value = t2.value;
  * t1.id = t2.id is first clause.
  * t1.value = t2.value is second clause.
  *
  * JOIN ON section can also contain condition inside clause.
  * Example: SELECT * FROM test_table_1 AS t1 INNER JOIN test_table_2 AS t2 ON t1.id = t2.id AND t1.id > 0 AND t2.id > 0;
  * t1.id = t2.id AND t1.id > 0 AND t2.id > 0 is first clause.
  * t1.id = t2.id is JOIN keys section.
  * t1.id > 0 is left table condition.
  * t2.id > 0 is right table condition.
  *
  * Additionally not only conditions, but JOIN keys can be represented as expressions.
  * Example: SELECT * FROM test_table_1 AS t1 INNER JOIN test_table_2 AS t2 ON toString(t1.id) = toString(t2.id).
  * toString(t1.id) = toString(t2.id) is JOIN keys section. Where toString(t1.id) is left key, and toString(t2.id) is right key.
  *
  * During query planning JOIN ON section represented using join clause structure. It is important to split
  * keys and conditions. And for each action detect from which stream it can be performed.
  *
  * We have 2 streams, left stream and right stream.
  * We split JOIN ON section expressions actions in two parts left join expression actions and right join expression actions.
  * Left join expression actions must be used to calculate necessary actions for left stream.
  * Right join expression actions must be used to calculate necessary actions for right stream.
  */
class PlannerContext;
using PlannerContextPtr = std::shared_ptr<PlannerContext>;

struct ASOFCondition
{
    size_t key_index;
    ASOFJoinInequality asof_inequality;
};

/// Single JOIN ON section clause representation
class JoinClause
{
public:
    JoinClause() = default;
    JoinClause(JoinClause &&) = default;
    JoinClause(const JoinClause &) = delete;
    JoinClause & operator=(JoinClause &&) = default;
    JoinClause & operator=(const JoinClause &) = delete;

    /// Add keys
    void addKey(const ActionsDAG::Node * left_key_node, const ActionsDAG::Node * right_key_node, bool null_safe_comparison = false)
    {
        left_key_nodes.emplace_back(left_key_node);
        right_key_nodes.emplace_back(right_key_node);
        if (null_safe_comparison)
            nullsafe_compare_key_indexes.emplace(left_key_nodes.size() - 1);
    }

    void addASOFKey(const ActionsDAG::Node * left_key_node, const ActionsDAG::Node * right_key_node, ASOFJoinInequality asof_inequality)
    {
        left_key_nodes.emplace_back(left_key_node);
        right_key_nodes.emplace_back(right_key_node);
        asof_conditions.push_back(ASOFCondition{left_key_nodes.size() - 1, asof_inequality});
    }

    /// Add condition for table side
    void addCondition(JoinTableSide table_side, const ActionsDAG::Node * condition_node)
    {
        auto & filter_condition_nodes = table_side == JoinTableSide::Left ? left_filter_condition_nodes : right_filter_condition_nodes;
        filter_condition_nodes.push_back(condition_node);
    }

    /// Get left key nodes
    [[nodiscard]] const ActionsDAG::NodeRawConstPtrs & getLeftKeyNodes() const
    {
        return left_key_nodes;
    }

    /// Get left key nodes
    ActionsDAG::NodeRawConstPtrs & getLeftKeyNodes()
    {
        return left_key_nodes;
    }

    /// Get right key nodes
    [[nodiscard]] const ActionsDAG::NodeRawConstPtrs & getRightKeyNodes() const
    {
        return right_key_nodes;
    }

    /// Get right key nodes
    ActionsDAG::NodeRawConstPtrs & getRightKeyNodes()
    {
        return right_key_nodes;
    }

    [[nodiscard]] bool isNullsafeCompareKey(size_t idx) const
    {
        return nullsafe_compare_key_indexes.contains(idx);
    }

    /// Returns true if JOIN clause has ASOF conditions, false otherwise
    [[nodiscard]] bool hasASOF() const
    {
        return !asof_conditions.empty();
    }

    /// Get ASOF conditions
    [[nodiscard]] const std::vector<ASOFCondition> & getASOFConditions() const
    {
        return asof_conditions;
    }

    /// Get left filter condition nodes
    [[nodiscard]] const ActionsDAG::NodeRawConstPtrs & getLeftFilterConditionNodes() const
    {
        return left_filter_condition_nodes;
    }

    /// Get left filter condition nodes
    ActionsDAG::NodeRawConstPtrs & getLeftFilterConditionNodes()
    {
        return left_filter_condition_nodes;
    }

    /// Get right filter condition nodes
    [[nodiscard]] const ActionsDAG::NodeRawConstPtrs & getRightFilterConditionNodes() const
    {
        return right_filter_condition_nodes;
    }

    /// Get right filter condition nodes
    ActionsDAG::NodeRawConstPtrs & getRightFilterConditionNodes()
    {
        return right_filter_condition_nodes;
    }

    ActionsDAG::NodeRawConstPtrs & getResidualFilterConditionNodes()
    {
        return residual_filter_condition_nodes;
    }

    void addResidualCondition(const ActionsDAG::Node * condition_node)
    {
        residual_filter_condition_nodes.push_back(condition_node);
    }

    [[nodiscard]] const ActionsDAG::NodeRawConstPtrs & getResidualFilterConditionNodes() const
    {
        return residual_filter_condition_nodes;
    }

    /// Dump clause into buffer
    void dump(WriteBuffer & buffer) const;

    /// Dump clause
    [[nodiscard]] String dump() const;

    /// Combines two join clauses into a single join clause with `AND` logic.
    /// Example:
    /// Expression `t1.a = t2.a AND t1.b = t2.b AND t1.x > 1` corresponds to clause:
    ///   - keys: (a, b) = (a, b)
    ///   - filter conditions: [greater(t1.x, 1)]
    ///   - residual conditions: []
    /// Expression `t1.a = t2.a AND t1.c = t2.c AND t1.y < 2 AND t1.z + t2.z == 2` corresponds to clause:
    ///   - keys: (a, c) = (a, c)
    ///   - filter conditions: [less(t1.y, 2)]
    ///   - residual conditions: [equals(plus(t1.z, t2.z), 2)]
    /// Concatenated:
    ///   - keys: (a, b, a, c) = (a, b, a, c)
    ///   - filter conditions: [greater(t1.x, 1), less(t1.y, 2)]
    ///   - residual conditions: [equals(plus(t1.z, t2.z), 2)]
    static JoinClause concatClauses(const JoinClause& lhs, const JoinClause& rhs);

private:
    ActionsDAG::NodeRawConstPtrs left_key_nodes;
    ActionsDAG::NodeRawConstPtrs right_key_nodes;

    std::vector<ASOFCondition> asof_conditions;

    ActionsDAG::NodeRawConstPtrs left_filter_condition_nodes;
    ActionsDAG::NodeRawConstPtrs right_filter_condition_nodes;
    /// conditions which involve both left and right tables
    ActionsDAG::NodeRawConstPtrs residual_filter_condition_nodes;

    std::unordered_set<size_t> nullsafe_compare_key_indexes;
};

using JoinClauses = std::vector<JoinClause>;

struct JoinClausesAndActions
{
    /// Join clauses. Actions dag nodes point into join_expression_actions.
    JoinClauses join_clauses;
    /// Whole JOIN ON section expressions
    ActionsDAG left_join_tmp_expression_actions;
    ActionsDAG right_join_tmp_expression_actions;
    /// Left join expressions actions
    ActionsDAG left_join_expressions_actions;
    /// Right join expressions actions
    ActionsDAG right_join_expressions_actions;
    /// Originally used for inequal join. it's the total join expression.
    /// If there is no inequal join conditions, it's null.
    std::optional<ActionsDAG> residual_join_expressions_actions;
};

/** Calculate join clauses and actions for JOIN ON section.
  *
  * left_table_expression_columns - columns from left join stream.
  * right_table_expression_columns - columns from right join stream.
  * join_node - join query tree node.
  * planner_context - planner context.
  */
JoinClausesAndActions buildJoinClausesAndActions(
    const ColumnsWithTypeAndName & left_table_expression_columns,
    const ColumnsWithTypeAndName & right_table_expression_columns,
    const QueryTreeNodePtr & join_node,
    const PlannerContextPtr & planner_context);

/** Try extract boolean constant from JOIN expression.
  * Example: SELECT * FROM test_table AS t1 INNER JOIN test_table AS t2 ON 1;
  * Example: SELECT * FROM test_table AS t1 INNER JOIN test_table AS t2 ON 1 != 1;
  *
  * join_node - join query tree node.
  */
std::optional<bool> tryExtractConstantFromJoinNode(const QueryTreeNodePtr & join_node);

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

/** Choose JOIN algorithm for table join, right table expression, right table expression header and planner context.
  * Table join structure can be modified during JOIN algorithm choosing for special JOIN algorithms.
  * For example JOIN with Dictionary engine, or JOIN with JOIN engine.
  */
std::shared_ptr<IJoin> chooseJoinAlgorithm(
    std::shared_ptr<TableJoin> & table_join,
    const PreparedJoinStorage & right_table_expression,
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

PreparedJoinStorage tryGetLookupJoinStorage(
    const Names & right_key_names,
    const QueryTreeNodePtr & table_expression,
    const PlannerContextPtr & planner_context);

}
