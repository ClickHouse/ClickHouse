#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Processors/ISimpleTransform.h>
#include <Storages/ColumnsDescription.h>

#include <functional>
#include <mutex>


namespace DB
{

class IInputFormat;

class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;

class DefaultExpressionsSets;
using DefaultExpressionsSetsPtr = std::shared_ptr<DefaultExpressionsSets>;

/// Adds defaults to columns using BlockDelayedDefaults bitmask attached to Block by child InputStream.
class AddingDefaultsTransform final : public ISimpleTransform
{
public:
    /// Returns `num_rows` rows of the `extra_inputs` among `read_by_defaults`, the columns (not subcolumns) the defaults
    /// read. Called only for a chunk where some default is evaluated.
    using GetExtraInputs = std::function<ColumnsWithTypeAndName(const NameSet & read_by_defaults, size_t num_rows)>;

    /// `extra_inputs_` are columns the input format does not produce, e.g. Hive partition columns.
    AddingDefaultsTransform(
        SharedHeader header,
        const ColumnsDescription & columns_,
        IInputFormat & input_format_,
        ContextPtr context_,
        const NamesAndTypesList & extra_inputs_ = {},
        GetExtraInputs get_extra_inputs_ = {},
        DefaultExpressionsSetsPtr default_expressions_sets_ = nullptr);

    String getName() const override { return "AddingDefaultsTransform"; }

protected:
    void onCancel() noexcept override;

    void transform(Chunk & chunk) override;

private:
    const ColumnsDescription columns;
    const ColumnDefaults column_defaults;
    IInputFormat & input_format;
    ContextPtr context;
    GetExtraInputs get_extra_inputs;
    /// The header and the empty `extra_inputs_`.
    Block available_columns;

    /// The sets of the defaults that read a table (`x IN table`), built once for all chunks rather than per chunk.
    /// The readers of one query that create a transform per file or stream pass the sets of the query
    /// (`FormatParserSharedResources::default_expressions_sets`), so that they are built once per query.
    const DefaultExpressionsSetsPtr default_expressions_sets;

    /// The actions of the last chunk that built them, one per step, reused while the same columns need defaults: the
    /// only constants folded into them, `_dummy` and the Hive partition columns, are the same for every chunk. Actions
    /// with a stateful function are not kept, as the state is in them.
    VectorWithMemoryTracking<std::pair<String, size_t>> cached_columns_needing_defaults;
    VectorWithMemoryTracking<ExpressionActionsPtr> cached_actions;

    /// The default-expression actions are built or reused per chunk inside `transform`, so `onCancel`
    /// needs a published handle to the instance that is executing right now to forward
    /// `cancelExecution` into its functions.
    std::mutex current_actions_mutex;
    ExpressionActionsPtr current_actions;
};

}
