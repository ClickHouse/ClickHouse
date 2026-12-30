#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Columns/ShortCircuitArgumentStatistics.h>
#include <Common/Exception.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Core/Block.h>
#include <Core/ColumnNumbers.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActionsSettings.h>

#include <atomic>
#include <optional>
#include <unordered_map>

namespace DB
{

struct ColumnSize;

class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;

/// Sequence of actions on the block.
/// Is used to calculate expressions.
///
/// Takes ActionsDAG and orders actions using top-sort.
class ExpressionActions
{
public:
    using Node = ActionsDAG::Node;

    struct Argument
    {
        /// Position in ExecutionContext::columns
        size_t pos = 0;
        /// True if there is another action which will use this column.
        /// Otherwise column will be removed.
        bool needed_later = false;
        /// True if no other argument of the action has the same position, so the column can be moved to the arguments
        /// of the function and back.
        bool unique_in_action = false;
    };

    using Arguments = std::vector<Argument>;

    struct Action
    {
        const Node * node;
        Arguments arguments;
        size_t result_position;

        /// Determine if this action should be executed lazily. If it should and the node type is FUNCTION, then the function
        /// won't be executed and will be stored with it's arguments in ColumnFunction with isShortCircuitArgument() = true.
        bool is_lazy_executed;

        /// Set for a lazy executed argument of `and`/`or` that can be executed before the arguments preceding it.
        /// Passed to the ColumnFunction, see `ShortCircuitArgumentStatistics`.
        ShortCircuitArgumentStatisticsPtr short_circuit_argument_statistics = nullptr;

        /// Set for a short-circuit function with commutative arguments (`and`, `or`) if another argument than
        /// the one from `arguments_with_disabled_lazy_execution` is executed first. Passed to the ColumnFunction
        /// if the action is lazy executed.
        std::optional<size_t> short_circuit_eager_argument = {};

        /// Lazily executed and used by several consumers: its result is reused within one `ColumnFunction` tree.
        bool is_shared_lazy_executed = false;

        [[nodiscard]] std::string toString() const;
        [[nodiscard]] JSONBuilder::ItemPtr toTree() const;
    };

    using Actions = std::vector<Action>;

    /// This map helps to find input position by its name.
    /// Key is a view to input::result_name.
    /// Result is a list because it is allowed for inputs to have same names.
    using NameToInputMap = std::unordered_map<std::string_view, std::list<size_t>>;

private:
    ActionsDAG actions_dag;
    Actions actions;
    size_t num_columns = 0;

    NamesAndTypesList required_columns;
    NameToInputMap input_positions;
    ColumnNumbers result_positions;
    /// Whether `result_positions[i]` is the last occurrence of its position in `result_positions`.
    VectorWithMemoryTracking<bool> result_position_is_last_use;
    Block sample_block;

    bool project_inputs = false;

    ExpressionActionsSettings settings;

public:
    /// `uncompiled_actions_dag`, if set, receives the DAG as built when JIT replaces a node, and stays empty otherwise.
    explicit ExpressionActions(
        ActionsDAG actions_dag_,
        const ExpressionActionsSettings & settings_ = {},
        bool project_inputs_ = false,
        std::shared_ptr<const ActionsDAG> * uncompiled_actions_dag = nullptr);
    ExpressionActions(ExpressionActions &&) = default;
    ExpressionActions & operator=(ExpressionActions &&) = default;

    [[nodiscard]] const Actions & getActions() const { return actions; }
    [[nodiscard]] const ActionsDAG::Nodes & getNodes() const { return actions_dag.getNodes(); }
    [[nodiscard]] const ActionsDAG & getActionsDAG() const { return actions_dag; }
    [[nodiscard]] const ColumnNumbers & getResultPositions() const { return result_positions; }
    [[nodiscard]] const ExpressionActionsSettings & getSettings() const { return settings; }

    /// Get a list of input columns.
    [[nodiscard]] Names getRequiredColumns() const;
    [[nodiscard]] const NamesAndTypesList & getRequiredColumnsWithTypes() const { return required_columns; }

    /// Execute the expression on the block. The block must contain all the columns returned by getRequiredColumns.
    ///
    /// @param allow_duplicates_in_input - actions are allowed to have
    /// duplicated input (that will refer into the block). This is needed for
    /// preliminary query filtering (filterBlockWithExpression()), because they just
    /// pass available virtual columns, which cannot be moved in case they are
    /// used multiple times.
    /// @param is_cancelled - optional flag checked after each action.
    /// @param check_query_cancellation - also check the cancellation state of the current query after each action
    /// and throw its cause (e.g. `TIMEOUT_EXCEEDED`). Off by default, because it is not free on the per-block path.
    void execute(
        Block & block,
        size_t & num_rows,
        bool dry_run = false,
        bool allow_duplicates_in_input = false,
        const std::atomic<bool> * is_cancelled = nullptr,
        bool check_query_cancellation = false) const;
    /// The same, but without `num_rows`. If result block is empty, adds `_dummy` column to keep block size.
    void execute(
        Block & block,
        bool dry_run = false,
        bool allow_duplicates_in_input = false,
        const std::atomic<bool> * is_cancelled = nullptr,
        bool check_query_cancellation = false) const;

    /// Positional execution for callers whose input structure is fixed (e.g. ExpressionTransform).
    ///
    /// `getInputPositions(header)` precomputes, once, the mapping (required input slot -> position in
    /// `header`); the result is passed to `executeOnColumns` on every chunk. This avoids the per-chunk
    /// name lookups and the construction of a `Block` name index (`index_by_name`) on both the input and
    /// the output, which is significant when the header has very many columns.
    ///
    /// `executeOnColumns` consumes `columns` (chunk data, in `header` order) and returns the result
    /// columns in `getSampleBlock()` order. It assumes `allow_duplicates_in_input == false`.
    [[nodiscard]] VectorWithMemoryTracking<ssize_t> getInputPositions(const Block & header) const;
    /// The same mapping for inputs that are bound already: `bound_positions[i]` is the position in `header`
    /// that input `i` of the DAG reads, if any. Throws unless each position is a column of `header` that one input reads.
    [[nodiscard]] VectorWithMemoryTracking<ssize_t> getInputPositions(
        const Block & header, const ActionsDAG::InputPositions & bound_positions) const;
    Columns executeOnColumns(
        Columns columns,
        const Block & header,
        const VectorWithMemoryTracking<ssize_t> & input_positions_for_header,
        size_t & num_rows,
        bool dry_run = false,
        const std::atomic<bool> * is_cancelled = nullptr) const;

    [[nodiscard]] bool hasArrayJoin() const;
    void assertDeterministic() const;

    /// Obtain a sample block that contains the names and types of result columns.
    [[nodiscard]] const Block & getSampleBlock() const { return sample_block; }

    [[nodiscard]] std::string dumpActions() const;

    void describeActions(WriteBuffer & out, std::string_view prefix) const;

    [[nodiscard]] JSONBuilder::ItemPtr toTree() const;

    /// Throws the cancellation cause of the current query if `execute` was asked to check it (see `check_query_cancellation`).
    static void checkQueryCancellationIfRequested();

    /// Find the column with the smallest estimated in-memory size.
    /// When skip_subcolumns=true (default), meta-subcolumns like .size0/.keys
    /// are skipped — correct for storage column lists but not for subquery
    /// projections where all entries are valid query-level outputs.
    static NameAndTypePair getSmallestColumn(const NamesAndTypesList & columns, bool skip_subcolumns = true);

    /// The column cheapest to read to count rows: the smallest <compressed size, size of value in memory,
    /// uncompressed size> among the columns in `column_sizes`, otherwise `getSmallestColumn`.
    static NameAndTypePair getCheapestColumnToRead(
        const NamesAndTypesList & columns, const std::unordered_map<std::string, ColumnSize> & column_sizes, bool skip_subcolumns = true);

    /// Nodes executed lazily (inside a short-circuit argument) that cannot be executed on all rows, see `canBeExecutedOnMoreRows`.
    /// A DAG output is always executed on all rows, so such a node must not become one.
    static UnorderedSetWithMemoryTracking<const Node *> findLazyExecutedNodesThatCannotBeExecutedOnMoreRows(
        const ActionsDAG & actions_dag, const ExpressionActionsSettings & settings);

    [[nodiscard]] ExpressionActionsPtr clone() const;

private:
    ExpressionActions() = default;
    void checkLimits(const ColumnsWithTypeAndName & columns) const;

    void linearizeActions(
        const UnorderedSetWithMemoryTracking<const Node *> & lazy_executed_nodes,
        const UnorderedSetWithMemoryTracking<const Node *> & reorderable_short_circuit_arguments,
        const std::unordered_map<const Node *, size_t> & short_circuit_eager_arguments);
};

}
