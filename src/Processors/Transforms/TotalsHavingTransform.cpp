#include <Processors/Transforms/TotalsHavingTransform.h>
#include <Processors/Transforms/AggregatingTransform.h>

#include <Columns/ColumnAggregateFunction.h>
#include <Columns/FilterDescription.h>
#include <Columns/ColumnsCommon.h>

#include <Common/FailPoint.h>
#include <Common/typeid_cast.h>
#include <Core/SettingsEnums.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <Functions/IFunction.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActions.h>

#include <optional>

namespace DB
{
namespace FailPoints
{
    extern const char totals_having_transform_pause[];
    extern const char totals_having_transform_drop_cancelled_chunk[];
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int ILLEGAL_COLUMN;
}

static void finalizeBlock(Block & block, const ColumnsMask & aggregates_mask)
{
    for (size_t i = 0; i < block.columns(); ++i)
    {
        if (!aggregates_mask[i])
            continue;

        ColumnWithTypeAndName & current = block.getByPosition(i);
        const DataTypeAggregateFunction & unfinalized_type = typeid_cast<const DataTypeAggregateFunction &>(*current.type);

        current.type = unfinalized_type.getReturnType();
        if (current.column)
        {
            auto mut_column = IColumn::mutate(std::move(current.column));
            current.column = ColumnAggregateFunction::convertToValues(std::move(mut_column));
        }
    }
}

Block TotalsHavingTransform::transformHeader(
    Block block,
    const ActionsDAG * expression,
    const std::string & filter_column_name,
    bool remove_filter,
    bool final,
    const ColumnsMask & aggregates_mask)
{
    if (final)
        finalizeBlock(block, aggregates_mask);

    if (expression)
    {
        block = expression->updateHeader(block);
        if (remove_filter)
            block.erase(filter_column_name);
    }

    return block;
}

TotalsHavingTransform::TotalsHavingTransform(
    const Block & header,
    const ColumnsMask & aggregates_mask_,
    bool overflow_row_,
    const ExpressionActionsPtr & expression_,
    const std::string & filter_column_,
    bool remove_filter_,
    TotalsMode totals_mode_,
    double auto_include_threshold_,
    bool final_)
    : ISimpleTransform(header, transformHeader(header, expression_  ? &expression_->getActionsDAG() : nullptr, filter_column_, remove_filter_, final_, aggregates_mask_), true)
    , aggregates_mask(aggregates_mask_)
    , overflow_row(overflow_row_)
    , expression(expression_)
    , filter_column_name(filter_column_)
    , remove_filter(remove_filter_)
    , totals_mode(totals_mode_)
    , auto_include_threshold(auto_include_threshold_)
    , final(final_)
{
    finalized_header = getInputPort().getHeader();
    finalizeBlock(finalized_header, aggregates_mask);

    /// Port for Totals.
    /// Use updateHeader (same method as transformHeader for the main output) to ensure
    /// the totals port header has the same column constness as the main output port.
    /// Previously this used ExpressionActions::execute which can produce different constness
    /// via a different code path in defaultImplementationForNulls at 0 rows.
    if (expression)
    {
        set_spillables.add(expression->getActionsDAG());
        /// Use updateHeader (dry-run evaluation) instead of expression->execute(),
        /// because sets from subqueries may not be ready yet at this point.
        auto totals_header = expression->getActionsDAG().updateHeader(finalized_header);
        filter_column_pos = totals_header.getPositionByName(filter_column_name);
        if (remove_filter)
            totals_header.erase(filter_column_name);
        outputs.emplace_back(totals_header, this);
    }
    else
    {
        if (!filter_column_name.empty())
            filter_column_pos = finalized_header.getPositionByName(filter_column_name);
        outputs.emplace_back(finalized_header, this);
    }

    /// Initialize current totals with initial state.
    current_totals.reserve(header.columns());
    for (const auto & elem : header)
    {
        MutableColumnPtr new_column = elem.type->createColumn();
        elem.type->insertDefaultInto(*new_column);
        current_totals.emplace_back(std::move(new_column));
    }

    if (overflow_row)
    {
        overflow_aggregates.reserve(header.columns());
        for (const auto & elem : header)
        {
            MutableColumnPtr new_column = elem.type->createColumn();
            elem.type->insertDefaultInto(*new_column);
            overflow_aggregates.emplace_back(std::move(new_column));
        }
    }
}

IProcessor::Status TotalsHavingTransform::prepare()
{
    if (!finished_transform)
    {
        auto status = ISimpleTransform::prepare();

        if (status != Status::Finished)
            return status;

        finished_transform = true;
    }

    if (isCancelled())
    {
        getTotalsPort().finish();
        return Status::Finished;
    }

    auto & totals_output = getTotalsPort();

    /// Check can output.
    if (totals_output.isFinished())
        return Status::Finished;

    if (!totals_output.canPush())
        return Status::PortFull;

    if (!total_prepared)
        return Status::Ready;

    totals_output.push(std::move(totals));
    totals_output.finish();
    return Status::Finished;
}

IProcessor::Status TotalsHavingTransform::prepareOnOutputFinished()
{
    /// The totals cover every input row, so keep reading the input after the main output was closed early.
    if (getTotalsPort().isFinished() || isCancelled())
        return ISimpleTransform::prepareOnOutputFinished();

    /// A consumer that discards the totals never requests the port: read on only once it is needed.
    if (!getTotalsPort().isNeeded())
    {
        input.setNotNeeded();
        return Status::PortFull;
    }

    draining = true;

    /// The main output is finished: what `transform` produced is not needed, only its effect on the totals.
    if (has_output)
    {
        if (output_data.exception)
            return Status::Ready; /// `work` rethrows it
        output_data = {};
        has_output = false;
    }

    if (no_more_data_needed)
    {
        input.close();
        return Status::Finished;
    }

    if (has_input)
        return Status::Ready;

    if (input.isFinished())
        return Status::Finished;

    input.setNeeded();
    if (!input.hasData())
        return Status::NeedData;

    input_data = input.pullData(true);
    has_input = true;
    return Status::Ready;
}

void TotalsHavingTransform::work()
{
    if (finished_transform)
    {
        if (isCancelled())
            return;
        prepareTotals();
    }
    else
    {
        if (draining && has_output && output_data.exception)
            std::rethrow_exception(output_data.exception);
        ISimpleTransform::work();
        if (draining && has_output && output_data.exception)
            std::rethrow_exception(output_data.exception);
    }
}

void TotalsHavingTransform::onCancel() noexcept
{
    ISimpleTransform::onCancel();
    if (expression)
    {
        for (const auto & node : expression->getNodes())
        {
            if (node.type == ActionsDAG::ActionType::FUNCTION && node.function)
                node.function->cancelExecution();
        }
    }
}

void TotalsHavingTransform::transform(Chunk & chunk)
{
    /// Block with values not included in `max_rows_to_group_by`. We'll postpone it.
    if (overflow_row)
    {
        const auto & agg_info = chunk.getChunkInfos().get<AggregatedChunkInfo>();
        if (!agg_info)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Chunk should have AggregatedChunkInfo in TotalsHavingTransform.");

        if (agg_info->is_overflows)
        {
            mergeAggregateStates(overflow_aggregates, chunk.getColumns(), std::nullopt);
            has_overflow_aggregates = true;
            chunk.clear();
            return;
        }
    }

    if (!chunk)
        return;

    if (isCancelled())
    {
        chunk.clear();
        stopReading();
        return;
    }

    auto finalized = chunk.clone();
    if (final)
        finalizeChunk(finalized, aggregates_mask, finalized_header);

    total_keys += finalized.getNumRows();

    if (filter_column_name.empty())
    {
        addToTotals(chunk, std::nullopt);
        if (isCancelled())
        {
            FailPointInjection::pauseFailPoint(FailPoints::totals_having_transform_drop_cancelled_chunk);
            chunk.clear();
            stopReading();
            return;
        }
        chunk = std::move(finalized);
    }
    else
    {
        /// Compute the expression in HAVING.
        const auto & cur_header = final ? finalized_header : getInputPort().getHeader();
        size_t num_rows = finalized.getNumRows();
        auto finalized_block = cur_header.cloneWithColumns(finalized.detachColumns());

        for (const auto & action : expression->getActions())
        {
            if (action.node->type == ActionsDAG::ActionType::ARRAY_JOIN)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Having clause cannot contain arrayJoin");
        }

        if (isCancelled())
        {
            stopReading();
            chunk.clear();
            return;
        }

        expression->execute(finalized_block, num_rows, false, false, &getCancellationFlag());

        if (isCancelled())
        {
            stopReading();
            chunk.clear();
            return;
        }

        ColumnPtr filter_column_ptr = finalized_block.getByPosition(filter_column_pos).column;
        if (remove_filter)
            finalized_block.erase(filter_column_name);
        auto columns = finalized_block.getColumns();

        ConstantFilterDescription const_filter_description(*filter_column_ptr);

        if (const_filter_description.always_true)
        {
            addToTotals(chunk, std::nullopt);
            if (isCancelled())
            {
                FailPointInjection::pauseFailPoint(FailPoints::totals_having_transform_drop_cancelled_chunk);
                chunk.clear();
                stopReading();
                return;
            }
            chunk.setColumns(std::move(columns), num_rows);
            return;
        }

        if (const_filter_description.always_false)
        {
            if (totals_mode == TotalsMode::BEFORE_HAVING)
            {
                addToTotals(chunk, std::nullopt);
                if (isCancelled())
                {
                    FailPointInjection::pauseFailPoint(FailPoints::totals_having_transform_drop_cancelled_chunk);
                    chunk.clear();
                    stopReading();
                    return;
                }
            }

            chunk.clear();
            return;
        }

        FilterDescription filter_description(*filter_column_ptr);

        /// Add values to `totals` (if it was not already done).
        if (totals_mode == TotalsMode::BEFORE_HAVING)
        {
            addToTotals(chunk, std::nullopt);
            if (isCancelled())
            {
                FailPointInjection::pauseFailPoint(FailPoints::totals_having_transform_drop_cancelled_chunk);
                chunk.clear();
                stopReading();
                return;
            }
        }
        else
        {
            addToTotals(chunk, filter_description.data);
            if (isCancelled())
            {
                FailPointInjection::pauseFailPoint(FailPoints::totals_having_transform_drop_cancelled_chunk);
                chunk.clear();
                stopReading();
                return;
            }
        }

        /// Filter the block by expression in HAVING.
        for (auto & column : columns)
        {
            column = column->filter(*filter_description.data, -1);
            if (column->empty())
            {
                chunk.clear();
                return;
            }
        }

        num_rows = columns.empty() ? countBytesInFilter(*filter_description.data) : columns.front()->size();
        chunk.setColumns(std::move(columns), num_rows);
    }

    passed_keys += chunk.getNumRows();
}

void TotalsHavingTransform::addToTotals(const Chunk & chunk, std::optional<IColumn::FilterView> filter)
{
    mergeAggregateStates(current_totals, chunk.getColumns(), filter);
}

void TotalsHavingTransform::mergeAggregateStates(MutableColumns & target, const Columns & columns, std::optional<IColumn::FilterView> filter)
{
    auto num_columns = columns.size();
    for (size_t col = 0; col < num_columns; ++col)
    {
        const auto & current = columns[col];

        if (const auto * column = typeid_cast<const ColumnAggregateFunction *>(current.get()))
        {
            auto & totals_column = typeid_cast<ColumnAggregateFunction &>(*target[col]);
            chassert(totals_column.size() == 1);

            /// Accumulate all aggregate states from a column of a source chunk into
            /// the corresponding totals column.
            ColumnAggregateFunction::ContainerView vec = column->getData();
            size_t size = vec.size();

            if (filter && filter->size() != size)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Filter has size which differs from column size");

            if (filter)
            {
                for (size_t row = 0; row < size; ++row)
                {
                    if ((row & 0xFFF) == 0)
                    {
                        if (row > 0) [[unlikely]]
                            FailPointInjection::pauseFailPoint(FailPoints::totals_having_transform_pause);
                        if (isCancelled())
                            return;
                    }
                    if ((*filter)[row])
                        totals_column.insertMergeFrom(vec[row]);
                }
            }
            else
            {
                for (size_t row = 0; row < size; ++row)
                {
                    if ((row & 0xFFF) == 0)
                    {
                        if (row > 0) [[unlikely]]
                            FailPointInjection::pauseFailPoint(FailPoints::totals_having_transform_pause);
                        if (isCancelled())
                            return;
                    }
                    totals_column.insertMergeFrom(vec[row]);
                }
            }
        }
    }
}

void TotalsHavingTransform::prepareTotals()
{
    if (isCancelled())
    {
        /// The main stream was already cancelled and the result is discarded anyway, so none of the
        /// totals work below has to be done: no merging of `overflow_aggregates`, no finalization of
        /// aggregate states, and no evaluation of the `HAVING` expression for the totals row.
        /// Install an empty chunk matching the totals port header and mark the totals as prepared,
        /// so that this method is not scheduled again (`prepare` finishes the cancelled totals port).
        totals = Chunk(getTotalsPort().getHeader().cloneEmptyColumns(), 0);
        total_prepared = true;
        return;
    }

    /// If totals_mode == AFTER_HAVING_AUTO, you need to decide whether to add aggregates to TOTALS for strings,
    /// not passed max_rows_to_group_by.
    if (has_overflow_aggregates)
    {
        if (totals_mode == TotalsMode::BEFORE_HAVING
            || totals_mode == TotalsMode::AFTER_HAVING_INCLUSIVE
            || (totals_mode == TotalsMode::AFTER_HAVING_AUTO
                && static_cast<double>(passed_keys) / static_cast<double>(total_keys) >= auto_include_threshold))
        {
            Columns overflow_columns;
            overflow_columns.reserve(overflow_aggregates.size());
            for (auto & column : overflow_aggregates)
                overflow_columns.emplace_back(std::move(column));
            overflow_aggregates.clear();
            mergeAggregateStates(current_totals, overflow_columns, std::nullopt);
        }
    }

    totals = Chunk(std::move(current_totals), 1);
    finalizeChunk(totals, aggregates_mask, finalized_header);

    if (isCancelled())
    {
        /// Cancellation could have arrived after the entry check, while the overflow aggregates were
        /// being merged and the totals row finalized. The result is discarded anyway, so do not start
        /// evaluating the `HAVING` expression for the totals row; replace the totals with an empty
        /// chunk matching the totals port header (the finalized chunk still has the pre-expression
        /// structure), and mark the totals as prepared.
        totals = Chunk(getTotalsPort().getHeader().cloneEmptyColumns(), 0);
        total_prepared = true;
        return;
    }

    if (expression)
    {
        size_t num_rows = totals.getNumRows();
        auto block = finalized_header.cloneWithColumns(totals.detachColumns());

        expression->execute(block, num_rows, false, false, &getCancellationFlag());

        if (isCancelled())
        {
            /// The query is being cancelled and the result is discarded anyway.
            /// The columns of `totals` are already detached into `block`, so put an empty chunk
            /// matching the totals port header in its place, and mark the totals as prepared,
            /// so that `prepare` does not schedule this method again.
            totals = Chunk(getTotalsPort().getHeader().cloneEmptyColumns(), 0);
            total_prepared = true;
            return;
        }

        if (remove_filter)
            block.erase(filter_column_name);
        /// Note: after expression totals may have several rows if `arrayJoin` was used in expression.
        totals = Chunk(block.getColumns(), num_rows);
    }

    total_prepared = true;
}

}
