#pragma once

#include <Common/Exception.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActionsSettings.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

/** Chain of query actions steps. This class is needed to eliminate unnecessary actions calculations.
  * Each step is represented by actions DAG.
  *
  * Consider such example query:
  * SELECT expr(id) FROM test_table WHERE expr(id) > 0.
  *
  * We want to reuse expr(id) from previous expressions step, and not recalculate it in projection.
  * To do this we build a chain of all query action steps.
  * For example:
  * 1. Before where.
  * 2. Before order by.
  * 3. Projection.
  *
  * Initially root of chain is initialized with join tree query plan header.
  * Each next chain step, must be initialized with previous step available output columns.
  * That way we forward all available output columns (functions, columns, aliases) from first step of the chain to the
  * last step. After chain is build we can finalize it.
  *
  * Each step has input columns (some of them are not necessary) and output columns. Before chain finalize output columns
  * contain only necessary actions for step output calculation.
  * For each step starting from last (i), we add columns that are necessary for this step to previous step (i - 1),
  * and remove unused input columns of previous step(i - 1).
  * That way we reuse already calculated expressions from first step to last step.
  */

class ActionsChainStep;
using ActionsChainStepPtr = std::unique_ptr<ActionsChainStep>;
using ActionsChainSteps = std::vector<ActionsChainStepPtr>;

/// Actions chain step represent single step in actions chain.
class ActionsChainStep
{
public:
    /** Initialize actions step with actions dag.
      * Input column names initialized using actions dag nodes with INPUT type.
      * If use_actions_nodes_as_output_columns = true output columns are initialized using actions dag nodes.
      * If additional output columns are specified they are added to output columns.
      * If additional input columns are specified they are required from the child step in addition to the
      * inputs of the actions dag. A correlated subquery of this step is not part of the dag - it is planned
      * as a join over the step's input - so the columns it correlates on have to be named here, otherwise
      * the child step prunes them and the subquery cannot be planned.
      */
    explicit ActionsChainStep(ActionsAndProjectInputsFlagPtr actions_,
        bool use_actions_nodes_as_output_columns = true,
        ColumnsWithTypeAndName additional_output_columns_ = {},
        NameSet additional_input_columns_ = {});

    /// Get actions
    ActionsAndProjectInputsFlagPtr & getActions()
    {
        return actions;
    }

    /// Get actions
    [[nodiscard]] const ActionsAndProjectInputsFlagPtr & getActions() const
    {
        return actions;
    }

    /// Get available output columns
    [[nodiscard]] const ColumnsWithTypeAndName & getAvailableOutputColumns() const
    {
        return available_output_columns;
    }

    /// Get input column names
    [[nodiscard]] const NameSet & getInputColumnNames() const
    {
        return input_columns_names;
    }

    /** Get child required output columns names.
      * Initialized during finalizeOutputColumns method call.
      */
    [[nodiscard]] const NameSet & getChildRequiredOutputColumnsNames() const
    {
        return child_required_output_columns_names;
    }

    /** Finalize step output columns and remove unnecessary input columns.
      * If actions dag node has same name as child input column, it is added to actions output nodes.
      *
      * `source_const_inputs` names source-constant INPUTs to keep even if no output depends on them,
      * so folding does not orphan-and-drop them and the column stays in the stream at distributed
      * stage boundaries. Literals/aliases are excluded.
      */
    void finalizeInputAndOutputColumns(const NameSet & child_input_columns, const NameSet & source_const_inputs);

    /// Dump step into buffer
    void dump(WriteBuffer & buffer) const;

    /// Dump step
    [[nodiscard]] String dump() const;

    /** Set the settings that the actions of the step are executed with. A node that they execute lazily and that cannot be
      * executed on all rows instead is not an available output column: a next step reusing it would make it an output.
      */
    void setActionsSettings(const ExpressionActionsSettings & actions_settings_);

private:
    void initialize();

    ActionsAndProjectInputsFlagPtr actions;

    ExpressionActionsSettings actions_settings;

    bool use_actions_nodes_as_output_columns = true;

    NameSet input_columns_names;

    NameSet child_required_output_columns_names;

    ColumnsWithTypeAndName available_output_columns;

    ColumnsWithTypeAndName additional_output_columns;

    NameSet additional_input_columns;
};

/// Query actions chain
class ActionsChain
{
public:
    ActionsChain() = default;

    /// The settings that the actions of the steps are executed with, see `ActionsChainStep::setActionsSettings`.
    explicit ActionsChain(const ExpressionActionsSettings & actions_settings_)
        : actions_settings(actions_settings_)
    {}

    /// Add step into actions chain
    void addStep(ActionsChainStepPtr step)
    {
        step->setActionsSettings(actions_settings);
        steps.emplace_back(std::move(step));
    }

    /// Get steps
    [[nodiscard]] const ActionsChainSteps & getSteps() const
    {
        return steps;
    }

    /// Get steps size
    [[nodiscard]] size_t getStepsSize() const
    {
        return steps.size();
    }

    [[nodiscard]] const ActionsChainStepPtr & at(size_t index) const
    {
        if (index >= steps.size())
            throw std::out_of_range("actions chain access is out of range");

        return steps[index];
    }

    ActionsChainStepPtr & at(size_t index)
    {
        if (index >= steps.size())
            throw std::out_of_range("actions chain access is out of range");

        return steps[index];
    }

    ActionsChainStepPtr & operator[](size_t index)
    {
        return steps[index];
    }

    const ActionsChainStepPtr & operator[](size_t index) const
    {
        return steps[index];
    }

    /// Get last step
    ActionsChainStep * getLastStep()
    {
        return steps.back().get();
    }

    /// Get last step or throw exception if chain is empty
    ActionsChainStep * getLastStepOrThrow()
    {
        if (steps.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "ActionsChain is empty");

        return steps.back().get();
    }

    /// Get last step index
    size_t getLastStepIndex()
    {
        return steps.size() - 1;
    }

    /// Get last step index or throw exception if chain is empty
    size_t getLastStepIndexOrThrow()
    {
        if (steps.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "ActionsChain is empty");

        return steps.size() - 1;
    }

    /// Get last step available output columns
    [[nodiscard]] const ColumnsWithTypeAndName & getLastStepAvailableOutputColumns() const
    {
        return steps.back()->getAvailableOutputColumns();
    }

    /// Get last step available output columns or throw exception if chain is empty
    [[nodiscard]] const ColumnsWithTypeAndName & getLastStepAvailableOutputColumnsOrThrow() const
    {
        if (steps.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "ActionsChain is empty");

        return steps.back()->getAvailableOutputColumns();
    }

    /// Get last step available output columns or null if chain is empty
    [[nodiscard]] const ColumnsWithTypeAndName * getLastStepAvailableOutputColumnsOrNull() const
    {
        if (steps.empty())
            return nullptr;

        return &steps.back()->getAvailableOutputColumns();
    }

    /// Finalize chain. See `ActionsChainStep::finalizeInputAndOutputColumns` for `source_const_inputs`.
    void finalize(const NameSet & source_const_inputs = {});

    /// Dump chain into buffer
    void dump(WriteBuffer & buffer) const;

    /// Dump chain
    [[nodiscard]] String dump() const;

private:
    ActionsChainSteps steps;
    ExpressionActionsSettings actions_settings;
};

}
