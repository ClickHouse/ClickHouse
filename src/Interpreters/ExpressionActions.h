#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Columns/ShortCircuitArgumentStatistics.h>
#include <Common/Exception.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Core/Block.h>
#include <Core/ColumnNumbers.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActionsSettings.h>
#include <Functions/IFunction.h>

#include <atomic>
#include <functional>
#include <mutex>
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
        /// The position of the action which produced this argument in `ExpressionActions::actions`.
        size_t actions_pos = 0;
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

        /// True if executing this action on more rows than the static short-circuit schedule does changes nothing but
        /// the time (see `canBeExecutedOnMoreRows`): none of its lazily executed functions can throw an exception for
        /// the argument types (`canThrow`), is stateful, has observable side effects or is not deterministic in the
        /// scope of the query. As a counterexample, `intDiv(1, x)` throws for `x = 0`, so lazy execution of such an
        /// action must never be turned off - it protects the rows which are filtered out by short circuit.
        bool can_be_executed_eagerly = false;

        /// Positions in `ExpressionActions::actions` of the actions which use the result of this action.
        std::vector<size_t> parents_actions_pos;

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

protected:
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

    /// Whether the execution hooks below (`shouldExecuteLazily`, `onLazyExecution`, `executeFunction`,
    /// `finalizeBlockExecution`) are overridden. A plain instance does not call them at all, so that the
    /// ordinary execution path does not pay for the virtual dispatch on every action of every block.
    bool has_execution_hooks = false;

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
    virtual ~ExpressionActions() = default;

    /// Create either a plain or an adaptive instance, depending on the settings. An adaptive instance is
    /// created only if the expression has an action whose lazy execution may be switched off (see
    /// `hasSwitchableLazyActions`): otherwise it would only add the overhead of profiling.
    /// Note that an adaptive instance is stateful and not thread safe, so it must not be shared between
    /// pipeline streams: create one per stream.
    static ExpressionActionsPtr create(
        ActionsDAG actions_dag_,
        const ExpressionActionsSettings & settings_ = {},
        bool project_inputs_ = false,
        std::shared_ptr<const ActionsDAG> * uncompiled_actions_dag = nullptr);

    /// Whether the expression has an action which is executed lazily and is safe to execute eagerly, i.e.
    /// whose execution schedule `AdaptiveExpressionActions` is allowed to change.
    [[nodiscard]] bool hasSwitchableLazyActions() const;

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

    /// Copy the instance, preserving its concrete kind: a plain instance is cloned into a plain one even if
    /// its settings enable `enable_adaptive_short_circuit_lazy_execution` (a plain instance may be built
    /// deliberately, e.g. for a table key, and its copies can be shared between threads), and an adaptive one
    /// into a fresh adaptive instance with its own execution profile.
    [[nodiscard]] virtual ExpressionActionsPtr clone() const;

    /// Whether the instance is an `AdaptiveExpressionActions`, which is stateful and must not be shared
    /// between threads.
    [[nodiscard]] virtual bool isAdaptive() const { return false; }

protected:
    ExpressionActions() = default;
    void checkLimits(const ColumnsWithTypeAndName & columns) const;

    void linearizeActions(
        const UnorderedSetWithMemoryTracking<const Node *> & lazy_executed_nodes,
        const UnorderedSetWithMemoryTracking<const Node *> & reorderable_short_circuit_arguments,
        const std::unordered_map<const Node *, size_t> & short_circuit_eager_arguments);

    /// This struct stores context needed to execute actions.
    ///
    /// Execution model is following:
    ///   * execution is performed over list of columns (with fixed size = ExpressionActions::num_columns)
    ///   * every argument has fixed position in columns list, every action has fixed position for result
    ///   * if argument is not needed anymore (Argument::needed_later == false), it is removed from list
    ///   * argument for INPUT is in inputs[inputs_pos[argument.pos]]
    ///
    /// Columns on positions `ExpressionActions::result_positions` are inserted back into block.
    struct ExecutionContext
    {
        ColumnsWithTypeAndName & inputs;
        ColumnsWithTypeAndName columns = {};
        VectorWithMemoryTracking<ssize_t> inputs_pos = {};
        size_t num_rows = 0;
    };

    void executeAction(size_t action_index, ExecutionContext & execution_context, bool dry_run, bool allow_duplicates_in_input) const;

    /// Hooks which allow a derived class to change how the functions are executed.

    /// Whether the action must be wrapped into a lazily executed ColumnFunction instead of being executed now.
    [[nodiscard]] virtual bool shouldExecuteLazily(size_t action_index) const { return actions[action_index].is_lazy_executed; }

    /// Called when the action is wrapped into a lazily executed `ColumnFunction` of `num_rows` rows.
    /// `num_rows` is the size of the block at the position of the action, which is the number of rows
    /// the action would be executed on if it was executed eagerly.
    virtual void onLazyExecution(size_t /*action_index*/, size_t /*num_rows*/, bool /*dry_run*/) const {}

    /// Execute the function of the action on the prepared arguments.
    virtual ColumnPtr executeFunction(
        size_t action_index,
        ColumnsWithTypeAndName & arguments,
        const DataTypePtr & result_type,
        size_t num_rows,
        bool dry_run) const;

    /// Called after all the actions were executed on a block. `input_num_rows` is the number of rows the
    /// block had *before* the execution: row-multiplying actions such as `ARRAY JOIN` change the block size,
    /// and the profiling below has to be attributed to the rows the actions actually ran on.
    virtual void finalizeBlockExecution(size_t /*input_num_rows*/, bool /*dry_run*/) const {}
};

/// AdaptiveExpressionActions builds upon ExpressionActions to enable dynamic evaluation of whether a
/// short-circuit function's argument should be lazily executed.
///
/// Lazy execution is not free: the rows which are not needed are filtered out and the result is expanded
/// back to the original size. When the filtered out part is small, or the argument itself is cheap, this
/// overhead is larger than the saved work. The execution of every function is profiled, and every
/// `update_on_every_rows` rows the decision is revisited: an action stops being executed lazily when
/// `estimated cost of the full execution < the cost of the lazy execution`, and it is enabled back when
/// its per-row cost grows significantly.
///
/// AdaptiveExpressionActions is stateful and not thread safe: create one instance per pipeline stream.
class AdaptiveExpressionActions : public ExpressionActions
{
public:
    explicit AdaptiveExpressionActions(
        ActionsDAG actions_dag_,
        const ExpressionActionsSettings & settings_ = {},
        bool project_inputs_ = false,
        std::shared_ptr<const ActionsDAG> * uncompiled_actions_dag = nullptr);

    /// Take over an already built plain instance, which has not been executed yet.
    explicit AdaptiveExpressionActions(ExpressionActions && base);

    /// A fresh adaptive instance with the same expression and an empty execution profile.
    [[nodiscard]] ExpressionActionsPtr clone() const override;
    [[nodiscard]] bool isAdaptive() const override { return true; }

protected:
    bool shouldExecuteLazily(size_t action_index) const override;

    void onLazyExecution(size_t action_index, size_t num_rows, bool dry_run) const override;

    ColumnPtr executeFunction(
        size_t action_index,
        ColumnsWithTypeAndName & arguments,
        const DataTypePtr & result_type,
        size_t num_rows,
        bool dry_run) const override;

    void finalizeBlockExecution(size_t input_num_rows, bool dry_run) const override;

private:
    struct ActionState
    {
        /// Indicates whether it is beneficial to execute this action lazily with short-circuit evaluation.
        /// If the cost of filtering out unnecessary rows and expanding back to a full column is greater
        /// than the cost of fully executing the column, then it is not worth executing lazily.
        bool is_lazy_execution_efficient = false;
        /// Whether the action is a short-circuit function (`and`, `or`, `if`, `multiIf`). Such an action is
        /// never lazily executed itself, but it is a transparent wrapper for the cost of its arguments.
        /// Unlike the field above, this one is computed once and never changes.
        bool is_short_circuit_function = false;
        /// The execution profile of the current round. `is_lazy_execution_efficient` is updated after each round.
        FunctionExecutionProfile current_round_profile;
        /// The number of rows of the blocks at the position of the action, which were wrapped into lazily
        /// executed `ColumnFunction`s in the current round. The eager execution would run on all of them.
        size_t current_round_block_rows = 0;
        /// The number of consecutive rounds in which the lazy execution was measured to be not beneficial.
        /// The measurements of a single round are few and can be distorted by noise such as a preemption
        /// of the thread, so the lazy execution is turned off only if several rounds in a row agree.
        size_t non_beneficial_rounds = 0;
        /// The number of consecutive rounds executed eagerly since the action was switched to the eager execution
        /// (or since the last probe of the lazy execution).
        size_t eager_rounds = 0;
        /// After this many eager rounds, the lazy execution is probed again (see `identifyNonBeneficialLazyActions`).
        /// It doubles after every probe that switches back to the eager execution.
        size_t eager_rounds_before_probe = 0;
        /// The execution profile of all the rounds.
        FunctionExecutionProfile total_profile;
    };

    /// The state is mutable because the execution methods are const: an instance is never shared between
    /// threads (see the note above), so no synchronization is needed.
    mutable std::vector<ActionState> action_states;
    /// The number of input rows (before any row-multiplying action) processed in the current round.
    mutable size_t current_round_input_rows = 0;

    void initActionStates();
    void accumulateProfile(size_t action_index, const FunctionExecutionProfile & profile) const;
    void updateActionsParentsProfile() const;
    void updateActionParentProfile(size_t action_index, size_t extra_elapsed) const;
    void identifyNonBeneficialLazyActions() const;
};

/// A pool of `ExpressionActions` instances for the runtime paths which execute the same expression on many
/// blocks from a set of threads that is not known in advance (a Parquet reader task, a hash join probe).
///
/// `AdaptiveExpressionActions` is stateful and not thread safe, but it revisits its decisions only between
/// blocks, so an instance must survive many executions to have any effect at all. Creating a fresh instance
/// for every block is therefore equivalent to disabling the feature. A pooled instance is leased for the
/// duration of one execution and returned afterwards: the profile is preserved across blocks, and no
/// instance is ever used by two threads at once.
///
/// When the actions are not adaptive, the pool is a no-op: every lease refers to the same stateless
/// instance and no locking happens.
class ExpressionActionsPool
{
public:
    explicit ExpressionActionsPool(ExpressionActionsPtr prototype_);

    /// An instance which is exclusively owned by the caller until the lease is destroyed.
    class Lease
    {
    public:
        Lease() = default;
        Lease(const ExpressionActionsPool * pool_, ExpressionActionsPtr instance_)
            : pool(pool_), instance(std::move(instance_))
        {
        }

        Lease(const Lease &) = delete;
        Lease & operator=(const Lease &) = delete;

        Lease(Lease && other) noexcept : pool(other.pool), instance(std::move(other.instance))
        {
            other.pool = nullptr;
        }

        Lease & operator=(Lease && other) noexcept
        {
            if (this != &other)
            {
                reset();
                pool = other.pool;
                instance = std::move(other.instance);
                other.pool = nullptr;
            }
            return *this;
        }

        ~Lease() { reset(); }

        [[nodiscard]] const ExpressionActionsPtr & getPtr() const { return instance; }
        [[nodiscard]] const ExpressionActions * get() const { return instance.get(); }
        const ExpressionActions & operator*() const { return *instance; }
        const ExpressionActions * operator->() const { return instance.get(); }
        explicit operator bool() const { return instance != nullptr; }

    private:
        void reset();

        const ExpressionActionsPool * pool = nullptr;
        ExpressionActionsPtr instance;
    };

    /// Take an instance out of the pool, creating one if all of them are busy.
    Lease acquire() const;

    /// The instance the pool was built from. Safe to use for anything but execution: the sample block,
    /// the required columns, the settings.
    const ExpressionActionsPtr & getPrototype() const { return prototype; }

private:
    void release(ExpressionActionsPtr instance) const;

    ExpressionActionsPtr prototype;
    bool is_adaptive = false;

    /// The bookkeeping is mutable: leasing an instance does not change the expression itself, and the
    /// pool is reachable only through const references on the execution paths.
    /// `free_instances` always has capacity for every instance created by the pool, so returning an
    /// instance never allocates: `Lease` returns it from a `noexcept` destructor.
    mutable std::mutex mutex;
    mutable std::vector<ExpressionActionsPtr> free_instances;
    mutable size_t num_instances = 0;
};

using ExpressionActionsPoolPtr = std::shared_ptr<ExpressionActionsPool>;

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
