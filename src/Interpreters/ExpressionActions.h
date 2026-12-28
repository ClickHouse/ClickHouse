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

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

class TableJoin;
class IJoin;
using JoinPtr = std::shared_ptr<IJoin>;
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
    /// Whether `execute` leaves in the block only the result columns.
    [[nodiscard]] bool projectsInputs() const { return project_inputs; }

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

namespace ExpressionActionsChainSteps
{

struct Step
{
    virtual ~Step() = default;
    explicit Step(Names required_output_)
    {
        for (const auto & name : required_output_)
            required_output[name] = true;
    }

    /// Columns were added to the block before current step in addition to prev step output.
    NameSet additional_input;
    /// Columns which are required in the result of current step.
    /// Flag is true if column from required_output is needed only for current step and not used in next actions
    /// (and can be removed from block). Example: filter column for where actions.
    /// If not empty, has the same size with required_output; is filled in finalize().
    std::unordered_map<std::string, bool> required_output;

    void addRequiredOutput(const std::string & name) { required_output[name] = true; }

    [[nodiscard]] virtual NamesAndTypesList getRequiredColumns() const = 0;
    [[nodiscard]] virtual ColumnsWithTypeAndName getResultColumns() const = 0;
    /// Remove unused result and update required columns
    virtual void finalize(const NameSet & required_output_) = 0;
    /// Add projections to expression
    virtual void prependProjectInput() = 0;
    [[nodiscard]] virtual std::string dump() const = 0;

    /// Only for ExpressionActionsStep
    ActionsAndProjectInputsFlagPtr & actions();
    [[nodiscard]] const ActionsAndProjectInputsFlagPtr & actions() const;
};

struct ExpressionActionsStep : public Step
{
    ActionsAndProjectInputsFlagPtr actions_and_flags;
    bool is_final_projection = false;

    explicit ExpressionActionsStep(ActionsAndProjectInputsFlagPtr actiactions_and_flags_, Names required_output_ = Names())
        : Step(std::move(required_output_))
        , actions_and_flags(std::move(actiactions_and_flags_))
    {
    }

    [[nodiscard]] NamesAndTypesList getRequiredColumns() const override
    {
        return actions_and_flags->dag.getRequiredColumns();
    }

    [[nodiscard]] ColumnsWithTypeAndName getResultColumns() const override
    {
        return actions_and_flags->dag.getResultColumns();
    }

    void finalize(const NameSet & required_output_) override
    {
        if (!is_final_projection)
            actions_and_flags->dag.removeUnusedActions(required_output_);
    }

    void prependProjectInput() override
    {
        actions_and_flags->project_input = true;
    }

    [[nodiscard]] std::string dump() const override
    {
        return actions_and_flags->dag.dumpDAG();
    }
};

struct ArrayJoinStep : public Step
{
    const NameSet array_join_columns;
    NamesAndTypesList required_columns;
    ColumnsWithTypeAndName result_columns;

    ArrayJoinStep(const Names & array_join_columns_, ColumnsWithTypeAndName required_columns_);

    [[nodiscard]] NamesAndTypesList getRequiredColumns() const override { return required_columns; }
    [[nodiscard]] ColumnsWithTypeAndName getResultColumns() const override { return result_columns; }
    void finalize(const NameSet & required_output_) override;
    void prependProjectInput() override {} /// TODO: remove unused columns before ARRAY JOIN ?
    [[nodiscard]] std::string dump() const override { return "ARRAY JOIN"; }
};

struct JoinStep : public Step
{
    std::shared_ptr<TableJoin> analyzed_join;
    JoinPtr join;

    NamesAndTypesList required_columns;
    ColumnsWithTypeAndName result_columns;

    JoinStep(std::shared_ptr<TableJoin> analyzed_join_, JoinPtr join_, const ColumnsWithTypeAndName & required_columns_);
    [[nodiscard]] NamesAndTypesList getRequiredColumns() const override { return required_columns; }
    [[nodiscard]] ColumnsWithTypeAndName getResultColumns() const override { return result_columns; }
    void finalize(const NameSet & required_output_) override;
    void prependProjectInput() override {} /// TODO: remove unused columns before JOIN ?
    [[nodiscard]] std::string dump() const override { return "JOIN"; }
};

}

/** The sequence of transformations over the block.
  * It is assumed that the result of each step is fed to the input of the next step.
  * Used to execute parts of the query individually.
  *
  * For example, you can create a chain of two steps:
  *     1) evaluate the expression in the WHERE clause,
  *     2) calculate the expression in the SELECT section,
  * and between the two steps do the filtering by value in the WHERE clause.
  */
struct ExpressionActionsChain : WithContext
{
    explicit ExpressionActionsChain(ContextPtr context_) : WithContext(context_) {}

    using StepPtr = std::unique_ptr<ExpressionActionsChainSteps::Step>;
    using Steps = std::vector<StepPtr>;

    Steps steps;

    void addStep(const NameSet & non_constant_inputs = {});

    void finalize();

    void clear()
    {
        steps.clear();
    }

    ExpressionActionsChainSteps::ExpressionActionsStep * getLastExpressionStep(bool allow_empty = false);

    ActionsAndProjectInputsFlagPtr getLastActions(bool allow_empty = false)
    {
        if (auto * step = getLastExpressionStep(allow_empty))
            return step->actions_and_flags;

        return nullptr;
    }

    ExpressionActionsChainSteps::Step & getLastStep()
    {
        if (steps.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Empty ExpressionActionsChain");

        return *steps.back();
    }

    ExpressionActionsChainSteps::Step & lastStep(const NamesAndTypesList & columns)
    {
        if (steps.empty())
            return addStep(columns);
        return *steps.back();
    }

    ExpressionActionsChainSteps::Step & addStep(const NamesAndTypesList & columns)
    {
        return *steps.emplace_back(std::make_unique<ExpressionActionsChainSteps::ExpressionActionsStep>(
            std::make_shared<ActionsAndProjectInputsFlag>(ActionsDAG(columns), false)));
    }

    [[nodiscard]] std::string dumpChain() const;
};

}
