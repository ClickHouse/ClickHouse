#pragma once

#include <Analyzer/IQueryTreeNode.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Analyzer/TableExpressionModifiers.h>
#include <Core/SortDescription.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/DatabaseAndTableWithAlias.h>
#include <QueryPipeline/StreamLocalLimits.h>

#include <memory>

namespace DB
{

struct QueryPlanStepSerialization;
struct QueryPlanStepDeserialization;

class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;

struct PrewhereInfo;
using PrewhereInfoPtr = std::shared_ptr<PrewhereInfo>;

struct FilterDAGInfo;
using FilterDAGInfoPtr = std::shared_ptr<FilterDAGInfo>;

struct InputOrderInfo;
using InputOrderInfoPtr = std::shared_ptr<const InputOrderInfo>;

struct TreeRewriterResult;
using TreeRewriterResultPtr = std::shared_ptr<const TreeRewriterResult>;

class Cluster;
using ClusterPtr = std::shared_ptr<Cluster>;

class PlannerContext;
using PlannerContextPtr = std::shared_ptr<PlannerContext>;

class PreparedSets;
using PreparedSetsPtr = std::shared_ptr<PreparedSets>;

struct PrewhereInfo
{
    /// Actions which are executed on block in order to get filter column for prewhere step.
    ActionsDAG prewhere_actions;
    String prewhere_column_name;
    bool remove_prewhere_column = false;
    bool need_filter = false;

    PrewhereInfo() = default;
    explicit PrewhereInfo(ActionsDAG prewhere_actions_, String prewhere_column_name_)
            : prewhere_actions(std::move(prewhere_actions_)), prewhere_column_name(std::move(prewhere_column_name_)) {}

    [[nodiscard]] std::string dump() const;

    [[nodiscard]] PrewhereInfo clone() const;

    void serialize(QueryPlanStepSerialization & ctx) const;
    static PrewhereInfo deserialize(QueryPlanStepDeserialization & ctx);
};

/// Same as FilterInfo, but with ActionsDAG.
struct FilterDAGInfo
{
    ActionsDAG actions;
    String column_name;
    bool do_remove_column = false;
    /// The row policy alone, executed as a separate step before the rest of `actions`, which also include it.
    std::shared_ptr<const FilterDAGInfo> row_policy_step = {};
    /// `actions` include `additional_table_filters`.
    bool has_additional_table_filters = false;

    [[nodiscard]] FilterDAGInfo clone() const;

    [[nodiscard]] std::string dump() const;

    void serialize(QueryPlanStepSerialization & ctx) const;
    static FilterDAGInfo deserialize(QueryPlanStepDeserialization & ctx);

    /// `row_policy_step` and `has_additional_table_filters`, which `serialize` does not write.
    void serializeSteps(QueryPlanStepSerialization & ctx) const;
    void deserializeSteps(QueryPlanStepDeserialization & ctx);
};

/// The steps that execute a row-level filter, in order: `row_policy_step`, then `actions` with the
/// policy replaced by a constant, so the policy is evaluated once and the rest never sees the rows it removes.
std::vector<FilterDAGInfo> getRowLevelFilterSteps(const FilterDAGInfo & filter);

/// The conjunction of two row-level filters, `first` executed first. `first_filter_column_name` is the
/// unique name of `first`'s filter inside the conjunction, the column name of the step made by `makeRowPolicyStep`.
struct CombinedRowLevelFilters
{
    FilterDAGInfo filter;
    String first_filter_column_name;
};

CombinedRowLevelFilters combineRowLevelFilters(
    const FilterDAGInfo & first, const FilterDAGInfo & second, const NamesAndTypesList & table_columns, bool pass_through_all_inputs);

/// The step that executes only the filter of `policy`, under the name `column_name`.
std::shared_ptr<const FilterDAGInfo> makeRowPolicyStep(const FilterDAGInfo & policy, const String & column_name);

struct InputOrderInfo
{
    /// Sort description for merging of already sorted streams.
    /// Always a prefix of ORDER BY or GROUP BY description specified in query.
    SortDescription sort_description_for_merging;

    /** Size of prefix of sorting key that is already
     * sorted before execution of sorting or aggreagation.
     *
     * Contains both columns that scpecified in
     * ORDER BY or GROUP BY clause of query
     * and columns that turned out to be already sorted.
     *
     * E.g. if we have sorting key ORDER BY (a, b, c, d)
     * and query with `WHERE a = 'x' AND b = 'y' ORDER BY c, d` clauses.
     * sort_description_for_merging will be equal to (c, d) and
     * used_prefix_of_sorting_key_size will be equal to 4.
     */
    const size_t used_prefix_of_sorting_key_size;

    const int direction;
    const UInt64 limit;

    InputOrderInfo(
        const SortDescription & sort_description_for_merging_,
        size_t used_prefix_of_sorting_key_size_,
        int direction_, UInt64 limit_)
        : sort_description_for_merging(sort_description_for_merging_)
        , used_prefix_of_sorting_key_size(used_prefix_of_sorting_key_size_)
        , direction(direction_), limit(limit_)
    {
    }

    bool operator==(const InputOrderInfo &) const = default;
};

class IMergeTreeDataPart;

using ManyExpressionActions = std::vector<ExpressionActionsPtr>;

struct StorageSnapshot;
using StorageSnapshotPtr = std::shared_ptr<StorageSnapshot>;

/** Query along with some additional data,
  *  that can be used during query processing
  *  inside storage engines.
  */
struct SelectQueryInfo
{
    SelectQueryInfo();

    ASTPtr query;
    ASTPtr view_query; /// Optimized VIEW query

    /// Query tree
    QueryTreeNodePtr query_tree;

    /// Planner context
    PlannerContextPtr planner_context;

    /// Storage table expression
    /// It's guaranteed to be present in JOIN TREE of `query_tree`
    TableExpressionNodePtr table_expression;

    /// A parallel-replicas read through a table function is coordinated under the name of the storage the call
    /// resolved to, not under the identity of the call: set for a read shipped in a plan fragment, which a replica
    /// rebuilds from the storage alone. Kept here so that every step rebuilt from this read inherits it.
    bool parallel_replicas_coordinated_under_storage_name = false;

    /// Tells apart the parallel-replicas reads of one table in a plan fragment: each is coordinated as its own stream,
    /// the name of the table with this suffix. See `ReadFromMergeTree::setParallelReplicasReadSuffix`.
    String parallel_replicas_read_suffix;

    /// Table expression modifiers for storage
    std::optional<TableExpressionModifiers> table_expression_modifiers;

    /// Value of the `analyzer_compatibility_apply_final_to_all_joined_tables` setting.
    /// When true, `isFinal` falls back to the query-level FINAL (the left-most table's modifier)
    /// for table expressions without their own modifiers, restoring the pre-26.6 behavior
    /// where FINAL on one table of a JOIN leaked onto the other joined tables.
    bool apply_query_level_final_if_no_modifiers = false;

    std::shared_ptr<const StorageLimitsList> storage_limits;

    /// Local storage limits
    StorageLimits local_storage_limits;

    /// This is a leak of abstraction.
    /// StorageMerge/StorageBuffer/StorageMaterializedView replace storage into query_tree. However, column types may be changed for inner table.
    /// So, resolved query tree might have incompatible types.
    /// StorageDistributed uses this query tree to calculate a header, throws if we use storage snapshot.
    /// To avoid this, we use initial_storage_snapshot.
    StorageSnapshotPtr initial_storage_snapshot;

    /// Cluster for the query.
    ClusterPtr cluster;
    /// Optimized cluster for the query.
    /// In case of optimize_skip_unused_shards it may differs from original cluster.
    ///
    /// Configured in StorageDistributed::getQueryProcessingStage()
    ClusterPtr optimized_cluster;

    TreeRewriterResultPtr syntax_analyzer_result;

    /// This is an additional filer applied to current table.
    ASTPtr additional_filter_ast;

    /// It is needed for PK analysis based on row_level_policy and additional_filters.
    ASTs filter_asts;

    /// Filter actions dag for current storage.
    /// NOTE: Currently we store two copies of the filter DAGs:
    /// (1) SourceStepWithFilter::filter_actions_dag, (2) SelectQueryInfo::filter_actions_dag.
    /// Prefer to use the one in SourceStepWithFilter, not this one.
    /// (See comment in ReadFromMergeTree::applyFilters.)
    std::shared_ptr<const ActionsDAG> filter_actions_dag;

    /// Set by `ReadFromMergeTree::requestReadingInOrder` / `ReadFromMerge::requestReadingInOrder`
    /// when the query plan optimizer decides to read in the order of the sorting key.
    InputOrderInfoPtr input_order_info;

    /// Prepared sets are used for indices by storage engine.
    /// The analyzer stores prepared sets in planner_context and hashes computed of QueryTree instead of AST.
    /// Example: x IN (1, 2, 3)
    PreparedSetsPtr prepared_sets;

    /// Cached value of ExpressionAnalysisResult
    bool has_window = false;
    bool has_order_by = false;
    bool need_aggregate = false;

    /// Actions for row level security filter. Applied separately before prewhere.
    /// This actions are separate because prewhere condition should not be executed over filtered rows.
    FilterDAGInfoPtr row_level_filter;
    PrewhereInfoPtr prewhere_info;

    /// If query has aggregate functions
    bool has_aggregates = false;

    [[nodiscard]] ClusterPtr getCluster() const { return !optimized_cluster ? cluster : optimized_cluster; }

    bool settings_limit_offset_done = false;
    bool is_internal = false;
    bool is_secondary_query_root = false;
    bool is_parameterized_view = false;
    bool optimize_trivial_count = false;
    /// With `optimize_trivial_count`: the aggregate is `count()` without arguments, so the values of the columns the storage returns are not read.
    bool trivial_count_without_arguments = false;

    // If not 0, that means it's a trivial limit query.
    UInt64 trivial_limit = 0;
    /// A trivial limit query whose rows `arrayJoin` expands: the source must not stop at the limit, but should read small.
    bool small_limit_above_array_join = false;

    /// For IStorageSystemOneBlock
    std::vector<UInt8> columns_mask;

    [[nodiscard]] bool isFinal() const;

    /// Whether the table expression has the STREAM modifier.
    [[nodiscard]] bool isStream() const;

    /// The `SAMPLE` and `SAMPLE ... OFFSET` ratios of the table expression.
    [[nodiscard]] std::optional<TableExpressionModifiers::Rational> getSampleSizeRatio() const;
    [[nodiscard]] std::optional<TableExpressionModifiers::Rational> getSampleOffsetRatio() const;

    /// Analyzer generates unique ColumnIdentifiers like __table1.__partition_id in filter nodes,
    /// while key analysis still requires unqualified column names.
    /// This function generates a map that maps the unique names to table column names,
    /// for the current table (`table_expression`).
    [[nodiscard]] UnorderedMapWithMemoryTracking<std::string, ColumnWithTypeAndName> buildNodeNameToInputNodeColumn() const;
};
}
