#include <Processors/Streaming/Aggregation/Panes/MergePanesTransform.h>
#include <Processors/Streaming/Aggregation/Panes/PaneStartColumn.h>
#include <Processors/Streaming/Markers.h>

#include <ranges>

namespace DB
{

namespace
{

void addStatesToPane(const std::optional<Int64> & watermark, Chunk chunk, PaneStates & pane_states)
{
    if (!chunk.hasRows())
        return;

    const Int64 pane = extractPaneStart(chunk);
    if (watermark && pane_states.isPaneClosed(pane, *watermark))
        return;

    pane_states.getOrCreatePane(pane).addStates(chunk.getColumns(), chunk.getNumRows());
}

}

String MergePanesTransform::getName() const
{
    return "MergePanesTransform";
}

IProcessor::Status MergePanesTransform::prepare()
{
    auto & input = inputs.front();
    auto & output = outputs.front();

    if (output.isFinished())
    {
        input.close();
        return Status::Finished;
    }

    if (!output.canPush())
    {
        input.setNotNeeded();
        return Status::PortFull;
    }

    if (!pending_outputs.empty())
    {
        output.push(std::move(pending_outputs.front()));
        pending_outputs.pop_front();
        return Status::PortFull;
    }

    if (pending_input)
        return Status::Ready;

    if (input.isFinished())
    {
        output.finish();
        return Status::Finished;
    }

    input.setNeeded();
    if (!input.hasData())
        return Status::NeedData;

    pending_input = input.pull(/*set_not_needed=*/true);
    return Status::Ready;
}

void MergePanesTransform::work()
{
    if (const auto marker = pending_input->getChunkInfos().get<WatermarkMarker>())
    {
        watermark = toTimeUnits(marker->watermark, *time_attribute_type);
        if (auto closed_pane = pane_states.tryCloseOldestPane(*watermark))
        {
            for (auto & chunk : closed_pane->chunks)
                addPaneStartColumn(chunk, closed_pane->pane);

            pending_outputs.append_range(closed_pane->chunks | std::views::as_rvalue);
        }
        else
        {
            pending_outputs.push_back(std::move(*pending_input));
            pending_input.reset();
        }
    }
    else if (isMarker(*pending_input))
    {
        pending_outputs.push_back(std::move(*pending_input));
        pending_input.reset();
    }
    else
    {
        addStatesToPane(watermark, std::move(*pending_input), pane_states);
        pending_input.reset();
    }
}

MergePanesTransform::MergePanesTransform(SharedHeader header_, const StreamingAggregationParams & params_, const PaneGrid & grid_, DataTypePtr time_attribute_type_)
    : IProcessor({header_}, {header_})
    , time_attribute_type(std::move(time_attribute_type_))
    , pane_states(params_, grid_)
{
}

}
