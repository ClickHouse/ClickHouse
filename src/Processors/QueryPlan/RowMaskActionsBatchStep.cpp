#include <Processors/QueryPlan/RowMaskActionsBatchStep.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnsNumber.h>
#include <Common/JSONBuilder.h>
#include <Common/ProfileEvents.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <Functions/IFunction.h>
#include <IO/Operators.h>
#include <Interpreters/Set.h>
#include <Interpreters/SetSpillable.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>

#include <cstring>
#include <optional>

namespace ProfileEvents
{
    extern const Event RowMaskReadySubquerySetUnionBatches;
    extern const Event RowMaskReadySubquerySetUnionSkippedBlocks;
    extern const Event RowMaskReadySubquerySetUnionFallbackBlocks;
    extern const Event RowMaskReadySubquerySetUnionReplayRows;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

ITransformingStep::Traits getTraits()
{
    return {{.returns_single_stream = false, .preserves_number_of_streams = true, .preserves_sorting = true}, {.preserves_number_of_rows = true}};
}

RowMaskActionsBatchStep::PreparedStage prepareStage(ActionsDAG dag, Block & header, const ExpressionActionsSettings & settings)
{
    Block input_header = header;
    header = dag.updateHeader(header);
    ExpressionActions prepared(std::move(dag), settings);
    auto input_positions = prepared.getInputPositions(input_header);
    return {std::move(prepared), std::move(input_header), std::move(input_positions)};
}

bool sameExactHeader(const Block & lhs, const Block & rhs)
{
    if (lhs.columns() != rhs.columns())
        return false;
    for (size_t i = 0; i < lhs.columns(); ++i)
    {
        const auto & l = lhs.getByPosition(i);
        const auto & r = rhs.getByPosition(i);
        if (l.name != r.name || !l.type || !r.type || !l.type->equals(*r.type) || l.type->getName() != r.type->getName()
            || static_cast<bool>(l.column) != static_cast<bool>(r.column) || (l.column && isColumnConst(*l.column) != isColumnConst(*r.column)))
            return false;
    }
    return true;
}

/// The union keeps the output columns alive while the original actions run on a filtered copy.
/// Account for the mask and columns needed by later stages. Zero disables filtered replay.
size_t getRetainedRowBytes(const Block & input, const Block & output)
{
    size_t bytes = 0;
    for (const auto & column : input)
    {
        if (!Set::isDiscreteFixedWidthKeyType(column.type))
            return 0;
        if (output.has(column.name))
            bytes += column.type->getSizeOfValueInMemory();
    }
    return bytes;
}

IColumn::Filter getNewlyDeletedRows(const ColumnPtr & old_mask, const ColumnPtr & new_mask, size_t num_rows)
{
    const auto before = old_mask->convertToFullIfWrapped();
    const auto after = new_mask->convertToFullIfWrapped();
    const auto & old_data = assert_cast<const ColumnUInt8 &>(*before).getData();
    const auto & new_data = assert_cast<const ColumnUInt8 &>(*after).getData();
    if (old_data.size() != num_rows || new_data.size() != num_rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected row count in row-mask union");
    if (std::memcmp(old_data.data(), new_data.data(), num_rows) == 0)
        return {};

    IColumn::Filter deleted(num_rows);
    UInt8 invalid = 0;
    for (size_t i = 0; i < num_rows; ++i)
    {
        deleted[i] = old_data[i] != new_data[i];
        invalid |= deleted[i] && new_data[i] != 0;
    }
    if (invalid)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Row-mask union can only clear rows");
    return deleted;
}

void addCommandIndexCounts(const ColumnPtr & column, size_t num_rows, VectorWithMemoryTracking<UInt64> & totals)
{
    if (const auto * const_column = typeid_cast<const ColumnConst *>(column.get()))
    {
        totals[const_column->getUInt(0)] += num_rows;
        return;
    }
    const auto full_column = column->convertToFullIfWrapped();
    for (auto command_index : assert_cast<const ColumnUInt32 &>(*full_column).getData())
        ++totals[command_index];
}

class RowMaskActionsBatchTransform final : public ISimpleTransform
{
public:
    RowMaskActionsBatchTransform(
        const SharedHeader & input_header_, const SharedHeader & output_header_,
        std::shared_ptr<const RowMaskActionsBatchStep::PreparedActions> actions_,
        const VectorWithMemoryTracking<RowMaskActionsBatchStep::CounterSpec> & counter_specs_,
        size_t input_mask_pos_, size_t output_mask_pos_,
        ExpressionActionsSettings actions_settings_, RowMaskActionsBatchStep::MakeUnionCallback make_union_)
        : ISimpleTransform(input_header_, output_header_, false)
        , actions(std::move(actions_)), counter_specs(counter_specs_)
        , input_mask_position(input_mask_pos_), output_mask_position(output_mask_pos_)
        , actions_settings(std::move(actions_settings_)), make_union(std::move(make_union_))
    {
        for (const auto & stage : *actions)
            set_spillables.add(stage.actions.getActionsDAG());
        counter_totals.reserve(counter_specs.size());
        for (const auto & spec : counter_specs)
            counter_totals.emplace_back(spec.counter->get().size());
    }

    String getName() const override { return "RowMaskActionsBatchTransform"; }
    std::span<ISpillable * const> getSpillables() override { return set_spillables.get(); }

protected:
    void onCancel() noexcept override
    {
        ISimpleTransform::onCancel();
        for (const auto & stage : *actions)
            for (const auto & node : stage.actions.getNodes())
                if (node.type == ActionsDAG::ActionType::FUNCTION && node.function)
                    node.function->cancelExecution();
    }

    void onFinish() override
    {
        for (size_t i = 0; i < counter_specs.size(); ++i)
            counter_specs[i].counter->add(counter_totals[i]);
    }

    bool runStage(const RowMaskActionsBatchStep::PreparedStage & stage, Columns & cols, size_t & rows, Chunk & chunk)
    {
        cols = stage.actions.executeOnColumns(std::move(cols), stage.input_header, stage.input_positions, rows, false, &getCancellationFlag());
        if (!isCancelled())
            return true;
        chunk.setColumns(output.getHeader().cloneEmptyColumns(), 0);
        return false;
    }

    void transform(Chunk & chunk) override
    {
        if (isCancelled())
        {
            chunk.setColumns(output.getHeader().cloneEmptyColumns(), 0);
            return;
        }
        if (!checked_union)
        {
            checked_union = true;
            if (make_union && sameExactHeader(input.getHeader(), actions->front().input_header))
            {
                if (auto union_dag = make_union(input.getHeader(), output.getHeader()))
                {
                    Block sample_header = input.getHeader();
                    auto prepared_union = prepareStage(std::move(*union_dag), sample_header, actions_settings);
                    if (sameExactHeader(sample_header, output.getHeader()))
                    {
                        union_stage.emplace(std::move(prepared_union));
                        retained_row_bytes = getRetainedRowBytes(input.getHeader(), output.getHeader());
                        ProfileEvents::increment(ProfileEvents::RowMaskReadySubquerySetUnionBatches);
                    }
                }
            }
            make_union = {};
        }

        size_t num_rows = chunk.getNumRows();
        Columns columns = chunk.detachColumns();
        Columns full_result;
        const size_t original_rows = num_rows;
        if (union_stage)
        {
            if (counter_specs.empty() || num_rows == 0)
            {
                if (runStage(*union_stage, columns, num_rows, chunk))
                {
                    if (num_rows > 0)
                        ProfileEvents::increment(ProfileEvents::RowMaskReadySubquerySetUnionSkippedBlocks);
                    chunk.setColumns(std::move(columns), num_rows);
                }
                return;
            }
            Columns union_columns = columns;
            size_t union_rows = num_rows;
            if (!runStage(*union_stage, union_columns, union_rows, chunk))
                return;
            if (union_rows != num_rows)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Row-mask union changed the number of rows");

            const auto deleted = getNewlyDeletedRows(columns[input_mask_position], union_columns[output_mask_position], num_rows);
            if (deleted.empty())
            {
                for (auto & totals : counter_totals)
                    totals[0] += union_rows;
                ProfileEvents::increment(ProfileEvents::RowMaskReadySubquerySetUnionSkippedBlocks);
                chunk.setColumns(std::move(union_columns), union_rows);
                return;
            }
            /// Only a live-to-deleted transition can contribute to a command's affected rows.
            /// Replay the original predicates in order so the first matching command gets the row.
            const size_t replay_rows = countBytesInFilter(deleted);
            /// Keep the extra column payload within the space saved in one command-index column.
            if (retained_row_bytes && replay_rows <= (num_rows - replay_rows) * sizeof(UInt32) / retained_row_bytes)
            {
                for (auto & column : columns)
                    column = column->filter(deleted, static_cast<ssize_t>(replay_rows));
                for (auto & totals : counter_totals)
                    totals[0] += num_rows - replay_rows;
                num_rows = replay_rows;
                full_result = std::move(union_columns);
            }
            ProfileEvents::increment(ProfileEvents::RowMaskReadySubquerySetUnionFallbackBlocks);
            ProfileEvents::increment(ProfileEvents::RowMaskReadySubquerySetUnionReplayRows, num_rows);
        }

        size_t counter_idx = 0;
        for (size_t i = 0; i < actions->size(); ++i)
        {
            if (!runStage((*actions)[i], columns, num_rows, chunk))
                return;
            if (num_rows > 0 && counter_idx < counter_specs.size() && counter_specs[counter_idx].after_action_index == i)
            {
                addCommandIndexCounts(columns[counter_specs[counter_idx].command_index_column_position], num_rows, counter_totals[counter_idx]);
                ++counter_idx;
            }
        }
        if (full_result.empty())
        {
            chunk.setColumns(std::move(columns), num_rows);
            return;
        }

        /// The filtered columns are only for counting. Persist the full mask in physical row order.
        const auto replay_mask = columns[output_mask_position]->convertToFullIfWrapped();
        if (countBytesInFilter(assert_cast<const ColumnUInt8 &>(*replay_mask).getData()) != 0)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Row-mask union and original commands disagree on deleted rows");
        chunk.setColumns(std::move(full_result), original_rows);
    }

private:
    std::shared_ptr<const RowMaskActionsBatchStep::PreparedActions> actions;
    SetSpillables set_spillables;
    VectorWithMemoryTracking<RowMaskActionsBatchStep::CounterSpec> counter_specs;
    VectorWithMemoryTracking<VectorWithMemoryTracking<UInt64>> counter_totals;
    size_t input_mask_position = 0, output_mask_position = 0;
    std::optional<RowMaskActionsBatchStep::PreparedStage> union_stage;
    ExpressionActionsSettings actions_settings;
    RowMaskActionsBatchStep::MakeUnionCallback make_union;
    bool checked_union = false;
    size_t retained_row_bytes = 0;
};

}

RowMaskActionsBatchStep::RowMaskActionsBatchStep(
    SharedHeader input_header_, VectorWithMemoryTracking<ActionWithCounter> actions_,
    const ExpressionActionsSettings & actions_settings_, MakeUnionCallback make_union_)
    : ITransformingStep(std::move(input_header_), std::make_shared<const Block>(), getTraits())
    , action_specs(std::move(actions_)), actions_settings(actions_settings_), make_union(std::move(make_union_))
{
    if (action_specs.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "RowMaskActionsBatchStep requires at least one action");
    rebuildPreparedActions();
}

void RowMaskActionsBatchStep::rebuildPreparedActions()
{
    auto prepared = std::make_shared<PreparedActions>();
    prepared->reserve(action_specs.size());
    counter_specs.clear();
    Block current_header = *input_headers.front();
    for (size_t i = 0; i < action_specs.size(); ++i)
    {
        prepared->push_back(prepareStage(action_specs[i].dag.clone(), current_header, actions_settings));
        if (action_specs[i].counter)
        {
            const size_t pos = current_header.getPositionByName(action_specs[i].command_index_column_name);
            if (current_header.getByPosition(pos).type->getTypeId() != TypeIndex::UInt32)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of command index column");
            counter_specs.push_back({.after_action_index = i, .command_index_column_position = pos, .counter = action_specs[i].counter});
        }
    }
    if (!counter_specs.empty())
    {
        input_mask_position = input_headers.front()->getPositionByName(RowExistsColumn::name);
        output_mask_position = current_header.getPositionByName(RowExistsColumn::name);
        if (input_headers.front()->getByPosition(input_mask_position).type->getTypeId() != TypeIndex::UInt8
            || current_header.getByPosition(output_mask_position).type->getTypeId() != TypeIndex::UInt8)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected _row_exists type in RowMaskActionsBatchStep");
    }
    prepared_actions = std::move(prepared);
    output_header = std::make_shared<const Block>(std::move(current_header));
}

void RowMaskActionsBatchStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    if (pipeline.getNumStreams() != 1 || !sameExactHeader(pipeline.getHeader(), prepared_actions->front().input_header))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "RowMaskActionsBatchStep expects a single mutation stream with matching header");
    pipeline.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<RowMaskActionsBatchTransform>(
            header, getOutputHeader(), prepared_actions, counter_specs,
            input_mask_position, output_mask_position, actions_settings, std::move(make_union));
    });
}

void RowMaskActionsBatchStep::describeActions(FormatSettings & settings) const
{
    settings.out << settings.detail_prefix << "Batched actions: " << prepared_actions->size() << '\n';
}

void RowMaskActionsBatchStep::describeActions(JSONBuilder::JSONMap & map) const
{
    map.add("Batched Actions", prepared_actions->size());
}

}
