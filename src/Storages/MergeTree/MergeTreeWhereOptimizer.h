#pragma once

#include <Core/ShortCircuitFunctionEvaluation.h>
#include <Interpreters/Context_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/MergeTree/RPNBuilder.h>

#include <boost/noncopyable.hpp>

#include <memory>
#include <unordered_map>


namespace Poco { class Logger; }

namespace DB
{

class ASTFunction;
class MergeTreeData;
struct StorageInMemoryMetadata;
using StorageMetadataPtr = std::shared_ptr<const StorageInMemoryMetadata>;

/** Identifies WHERE expressions that can be placed in PREWHERE by calculating respective
 *  sizes of columns used in particular expression and identifying "good" conditions of
 *  form "column_name = constant", where "constant" is outside some `threshold` specified in advance.
 *
 *  If there are "good" conditions present in WHERE, the one with minimal summary column size is transferred to PREWHERE.
 *  Otherwise any condition with minimal summary column size can be transferred to PREWHERE.
 *  If column sizes are unknown (in compact parts), the number of columns, participating in condition is used instead.
 */

class ConditionSelectivityEstimator;
using ConditionSelectivityEstimatorPtr = std::shared_ptr<ConditionSelectivityEstimator>;
class MergeTreeWhereOptimizer : private boost::noncopyable
{
public:
    MergeTreeWhereOptimizer(
        UnorderedMapWithMemoryTracking<std::string, UInt64> column_sizes_,
        UnorderedMapWithMemoryTracking<std::string, UInt64> column_uncompressed_sizes_,
        const StorageSnapshotPtr & storage_snapshot,
        ConditionSelectivityEstimatorPtr estimator_,
        const Names & queried_columns_,
        const std::optional<NameSet> & supported_columns_,
        bool supported_columns_include_subcolumns_,
        LoggerPtr log_);

    struct FilterActionsOptimizeResult
    {
        UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> prewhere_nodes;
        ListWithMemoryTracking<const ActionsDAG::Node *> prewhere_nodes_list; /// Keep insertion order of moved prewhere_nodes
        bool fully_moved_to_prewhere = false;
    };

    /// `columns_read_before_filter` are the columns that the reader observes before the moved conditions
    /// are applied (the existing PREWHERE and the row policy): no string value filter can be applied
    /// during the scan to them (see `extractStringValueFilters`).
    /// `top_k_filter_column` is the column of the `__topKFilter` that will be prepended to PREWHERE, empty if none.
    /// `existing_prewhere_actions` is the PREWHERE that the moved conditions are appended to, nullptr if none.
    FilterActionsOptimizeResult optimize(const ActionsDAG & filter_dag,
        const std::string & filter_column_name,
        const ContextPtr & context,
        bool is_final,
        const NameSet & columns_read_before_filter = {},
        const String & top_k_filter_column = {},
        const ActionsDAG * existing_prewhere_actions = nullptr);

private:
    struct Condition
    {
        explicit Condition(std::vector<RPNBuilderTreeNode> nodes_)
            : nodes(std::move(nodes_))
        {}

        /// One or more conjuncts that share the same required column set and are
        /// treated as a single unit for PREWHERE reordering and selectivity estimation.
        std::vector<RPNBuilderTreeNode> nodes;

        UInt64 columns_size = 0;
        NameSet table_columns;

        /// Can condition be moved to prewhere?
        bool viable = false;

        /// Does the condition contain a function that reports `isExpensive`?
        /// Such a condition is moved to PREWHERE after all other conditions.
        bool expensive = false;

        /// Does the condition presumably have good selectivity?
        bool good = false;

        /// the lower the better
        UInt64 estimated_row_count = 0;

        /// Lower is better: bytes_per_row * total_rows / (total_rows - estimated_row_count), +inf
        /// when the condition rejects no rows. Comparable across conditions only in the same unit,
        /// hence a column of unknown size is charged an estimated per-row size, never a row count.
        double bytes_per_rejected_row = 0;

        /// Every conjunct is a join runtime filter, which is estimated to pass every row.
        bool is_runtime_filter = false;

        /// Does the condition contain primary key column?
        /// If so, it is better to move it further to the end of PREWHERE chain depending on minimal position in PK of any
        /// column in this condition because this condition have bigger chances to be already satisfied by PK analysis.
        Int64 min_position_in_primary_key = std::numeric_limits<Int64>::max() - 1;

        /// Is some conjunct `column = constant` or `column IN set`?
        bool keeps_finite_set_of_values = false;

        /// The order of the conditions of equal cost outside the end of PREWHERE when a condition on a key column follows a range on an earlier key column.
        /// Lower runs first: `=` and `IN` on the other columns, `=` and `IN` on the key columns behind the range, then the rest.
        Int64 order_behind_key_range = 0;

        /// It can throw or is not deterministic, so it is moved to PREWHERE only after the conditions in front of it.
        bool must_follow_preceding_conditions = false;

        /// It also computes a node needed outside it, which PREWHERE evaluated in one step computes for all rows,
        /// so then it is moved only to an empty PREWHERE.
        bool must_be_first_in_prewhere = false;

        /// For debugging purposes
        [[nodiscard]] String toString() const
        {
            String names;
            for (const auto & n : nodes)
            {
                if (!names.empty())
                    names += " AND ";
                names += n.getColumnName();
            }
            return fmt::format(
                "Condition(exp:{} viable: {}, expensive: {}, good: {}, min_position_in_primary_key: {}, order_behind_key_range: {}, "
                "estimated_row_count: {}, columns_size: {}, is_runtime_filter: {}, bytes_per_rejected_row: {}, table_columns.size: {})",
                names,
                viable,
                expensive,
                good,
                min_position_in_primary_key,
                order_behind_key_range,
                estimated_row_count,
                columns_size,
                is_runtime_filter,
                bytes_per_rejected_row,
                table_columns.size());
        }

        [[nodiscard]] auto tuple() const
        {
            return std::make_tuple(
                !viable, expensive, !good, -min_position_in_primary_key, is_runtime_filter, bytes_per_rejected_row, order_behind_key_range,
                table_columns.size());
        }

        /// Is condition a better candidate for moving to PREWHERE?
        bool operator< (const Condition & rhs) const
        {
            return tuple() < rhs.tuple();
        }
    };

    using Conditions = std::list<Condition>;

    struct WhereOptimizerContext
    {
        ContextPtr context;
        NameSet array_joined_names;
        bool move_all_conditions_to_prewhere = false;
        bool move_primary_key_columns_to_end_of_prewhere = false;
        bool allow_reorder_prewhere_conditions = false;
        bool is_final = false;
        bool use_statistics = false;
        ShortCircuitFunctionEvaluation short_circuit_function_evaluation = ShortCircuitFunctionEvaluation::ENABLE;
        bool has_existing_prewhere = false;
        const std::unordered_set<const ActionsDAG::Node *> * shared_nodes = nullptr;
        bool apply_string_filters_during_scan = false;
        const NameSet * columns_read_before_filter = nullptr;
        String top_k_filter_column;
        /// From `_internal_prewhere_order`: for this table, lists of the conditions to move to PREWHERE, in this order,
        /// named by their column names.
        VectorWithMemoryTracking<VectorWithMemoryTracking<String>> pinned_prewhere_orders;
    };

    struct OptimizeResult
    {
        Conditions where_conditions;
        Conditions prewhere_conditions;
    };

    /// The conditions of the longest pinned order whose conditions all are in `conditions`, moved to PREWHERE in that order.
    [[nodiscard]] std::optional<OptimizeResult> tryApplyPinnedPrewhereOrder(Conditions & conditions, const WhereOptimizerContext & where_optimizer_context) const;
    /// Throws when the pinned order moves a condition where the optimizer never would: one that cannot be in PREWHERE, or
    /// one before a condition that it must follow; or when the order cannot be applied as written: it splits or reorders
    /// conditions on the same columns, which are one step of PREWHERE.
    using ConditionIterators = VectorWithMemoryTracking<Conditions::iterator>;
    void checkPinnedPrewhereOrder(
        const Conditions & conditions, const ConditionIterators & moved, const VectorWithMemoryTracking<String> & order,
        bool ignore_runtime_filter_ids, const WhereOptimizerContext & where_optimizer_context) const;
    /// The conditions of the names of the order, in its order; null when a name is not a condition of the read.
    static std::optional<ConditionIterators> findPinnedConditions(
        Conditions & conditions, const VectorWithMemoryTracking<String> & order, bool ignore_runtime_filter_ids);
    /// Whether a name of a pinned order names the condition with this column name.
    static bool isPinnedName(const String & pinned, const String & column_name, bool ignore_runtime_filter_ids);
    static String conditionName(const Condition & condition);

    [[nodiscard]] std::optional<OptimizeResult> optimizeImpl(const RPNBuilderTreeNode & node, const WhereOptimizerContext & where_optimizer_context) const;

    void analyzeImpl(Conditions & res, const RPNBuilderTreeNode & node, const WhereOptimizerContext & where_optimizer_context, MapWithMemoryTracking<Int64, bool> & pk_positions) const;

    /// Transform conjunctions chain in WHERE expression to Conditions list.
    [[nodiscard]] Conditions analyze(const RPNBuilderTreeNode & node, const WhereOptimizerContext & where_optimizer_context) const;

    [[nodiscard]] UInt64 getColumnsSize(const NameSet & columns) const;

    /// Can the values be wide, as those of `String` and `Array`?
    [[nodiscard]] bool canHaveWideValues(const String & column) const;
    /// The cost of a condition for the ordering, by the compressed size of its columns, or by the uncompressed size for the ones that can have wide values.
    [[nodiscard]] double estimateBytesPerRejectedRow(const Condition & condition, bool use_uncompressed_size_of_wide_columns) const;
    [[nodiscard]] double approximateBytesPerRow(const NameSet & columns) const;
    [[nodiscard]] double approximateBytesPerRowAndColumn(const String & column) const;

    [[nodiscard]] bool columnsSupportPrewhere(const NameSet & columns) const;

    [[nodiscard]] bool isDeterministicExpressionOverSortingKey(const RPNBuilderTreeNode & node, const ContextPtr & context) const;

    /// Whether the condition is a substring search on a String column that can be used as
    /// a string value filter during the scan when `apply_string_filters_during_scan` is enabled
    /// (see `extractStringValueFilters`). Such a condition is worth moving to PREWHERE even when
    /// it involves all queried columns: the reader then skips copying the non-matching values.
    [[nodiscard]] bool isConditionSuitableForStringValueFilter(const RPNBuilderTreeNode & node, const WhereOptimizerContext & where_optimizer_context) const;

    [[nodiscard]] bool isSortingKey(const String & column_name) const;

    [[nodiscard]] bool isSubsetOfTableColumns(const NameSet & columns) const;

    /** ARRAY JOIN'ed columns as well as arrayJoin() result cannot be used in PREWHERE, therefore expressions
      *    containing said columns should not be moved to PREWHERE at all.
      *    We assume all AS aliases have been expanded prior to using this class
      *
      * Also, disallow moving expressions with GLOBAL [NOT] IN.
      */
    [[nodiscard]] bool cannotBeMoved(const RPNBuilderTreeNode & node, const WhereOptimizerContext & where_optimizer_context) const;

    /// Whether the expression contains a function that reports `isExpensive`.
    static bool isExpensiveExpression(const RPNBuilderTreeNode & node);

    ConditionSelectivityEstimatorPtr estimator;

    const NameSet table_columns;
    const Names queried_columns;
    const std::optional<NameSet> supported_columns;
    const bool supported_columns_include_subcolumns;
    const NameSet sorting_key_names;
    const NameToIndexMap primary_key_names_positions;
    StorageMetadataPtr storage_metadata;
    /// `database.table`, to find the pinned PREWHERE orders of this table.
    String table_name;
    LoggerPtr log;
    /// The compressed sizes.
    UnorderedMapWithMemoryTracking<std::string, UInt64> column_sizes;
    UnorderedMapWithMemoryTracking<std::string, UInt64> column_uncompressed_sizes;
    UInt64 total_size_of_queried_columns = 0;
    UInt64 total_rows = 0;
};

/// The sorting key columns a condition may filter by before `FINAL` without changing its result
NameSet getSortingKeyNamesSafeBeforeFinal(const StorageSnapshotPtr & storage_snapshot);

/// Whether the column is the set of a `Set` table, which a concurrent `INSERT` changes while the query runs,
/// or a folded lambda that captures one
bool isSetMutableDuringQuery(const IColumn & column);


}
