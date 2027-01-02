#include <Processors/Transforms/ExpressionTransform.h>
#include <Interpreters/ExpressionActions.h>
#include <Core/Block.h>
#include <Functions/IFunction.h>
#include <memory>

#include <Processors/QueryPlan/Optimizations/RuntimeDataflowStatistics.h>
#include <Processors/QueryResultPreview.h>


namespace DB
{

Block ExpressionTransform::transformHeader(const Block & header, const ActionsDAG & expression)
{
    return expression.updateHeader(header);
}

ExpressionTransform::ExpressionTransform(
    SharedHeader header_, ExpressionActionsPtr expression_, RuntimeDataflowStatisticsCacheUpdaterPtr updater_)
    : ISimpleTransform(header_, std::make_shared<const Block>(transformHeader(*header_, expression_->getActionsDAG())), false)
    , expression(std::move(expression_))
    , input_positions(expression->getInputPositions(*header_))
    , updater(std::move(updater_))
{
    set_spillables.add(expression->getActionsDAG());
}

ExpressionTransform::ExpressionTransform(
    SharedHeader input_header_,
    SharedHeader transformed_header_,
    ExpressionActionsPtr expression_,
    RuntimeDataflowStatisticsCacheUpdaterPtr updater_)
    : ISimpleTransform(input_header_, std::move(transformed_header_), false)
    , expression(std::move(expression_))
    , input_positions(expression->getInputPositions(*input_header_))
    , updater(std::move(updater_))
{
    set_spillables.add(expression->getActionsDAG());
}

ExpressionTransform::ExpressionTransform(
    SharedHeader input_header_,
    SharedHeader transformed_header_,
    ExpressionActionsPtr expression_,
    const VectorWithMemoryTracking<std::optional<size_t>> & input_positions_,
    RuntimeDataflowStatisticsCacheUpdaterPtr updater_)
    : ISimpleTransform(input_header_, std::move(transformed_header_), false)
    , expression(std::move(expression_))
    , input_positions(expression->getInputPositions(*input_header_, input_positions_))
    , updater(std::move(updater_))
{
    set_spillables.add(expression->getActionsDAG());
}

void ExpressionTransform::transform(Chunk & chunk)
{
    const auto preview = chunk.getChunkInfos().get<QueryResultPreviewInfo>();
    if (!preview)
    {
        executeExpression(chunk);
        return;
    }

    /// A function may throw on the intermediate values of a preview (see `QueryResultPreview.h`).
    /// Then the preview is dropped: nothing is pushed, not even an empty chunk, which would lose
    /// the preview marker and reach the main output format as part of the real result.
    try
    {
        executeExpression(chunk);
    }
    catch (const Exception & e)
    {
        onQueryResultPreviewEvaluationError(e, *preview, isCancelled());
        chunk.clear();
        dropOutput();
    }
}

void ExpressionTransform::executeExpression(Chunk & chunk)
{
    size_t num_rows = chunk.getNumRows();

    if (isCancelled())
    {
        chunk.setColumns(getOutputPort().getHeader().cloneEmptyColumns(), 0);
        return;
    }

    /// Run positionally against the fixed input header, avoiding per-chunk Block name-index work.
    auto columns = expression->executeOnColumns(
        chunk.detachColumns(), getInputPort().getHeader(), input_positions, num_rows, false, &getCancellationFlag());

    if (isCancelled())
    {
        columns = getOutputPort().getHeader().cloneWithColumns(getOutputPort().getHeader().cloneEmptyColumns()).getColumns();
        num_rows = 0;
    }
    chunk.setColumns(std::move(columns), num_rows);

    if (updater)
        updater->recordOutputChunk(chunk, getOutputPort().getHeader());
}

bool ExpressionTransform::supportsQueryResultPreviews() const
{
    return canEvaluateOnQueryResultPreviews(expression->getActionsDAG());
}

void ExpressionTransform::onCancel() noexcept
{
    ISimpleTransform::onCancel();
    const auto & nodes = expression->getNodes();
    for (const auto & node : nodes)
    {
        if (node.type == ActionsDAG::ActionType::FUNCTION && node.function)
            node.function->cancelExecution();
    }
}

ConvertingTransform::ConvertingTransform(SharedHeader header_, ExpressionActionsPtr expression_)
    : ExceptionKeepingTransform(header_, std::make_shared<const Block>(ExpressionTransform::transformHeader(*header_, expression_->getActionsDAG())))
    , expression(std::move(expression_))
    , input_positions(expression->getInputPositions(*header_))
{
    set_spillables.add(expression->getActionsDAG());
}

void ConvertingTransform::onCancel() noexcept
{
    ExceptionKeepingTransform::onCancel();
    const auto & nodes = expression->getNodes();
    for (const auto & node : nodes)
    {
        if (node.type == ActionsDAG::ActionType::FUNCTION && node.function)
            node.function->cancelExecution();
    }
}

void ConvertingTransform::onConsume(Chunk chunk)
{
    size_t num_rows = chunk.getNumRows();

    if (isCancelled())
    {
        chunk.setColumns(getOutputPort().getHeader().cloneEmptyColumns(), 0);
        cur_chunk = std::move(chunk);
        return;
    }

    auto columns = expression->executeOnColumns(
        chunk.detachColumns(), getInputPort().getHeader(), input_positions, num_rows, false, &getCancellationFlag());

    if (isCancelled())
    {
        columns = getOutputPort().getHeader().cloneWithColumns(getOutputPort().getHeader().cloneEmptyColumns()).getColumns();
        num_rows = 0;
    }
    chunk.setColumns(std::move(columns), num_rows);
    cur_chunk = std::move(chunk);
}

}
