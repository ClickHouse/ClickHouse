#include <Processors/Streaming/Aggregation/Global/GlobalAggregationTransform.h>
#include <Processors/Streaming/Markers.h>

namespace DB
{

namespace
{

Chunk convertMarker(Chunk marker, const Block & output_header)
{
    marker.setColumns(output_header.cloneEmptyColumns(), 0);
    return marker;
}

}

String GlobalAggregationTransform::getName() const
{
    return "GlobalAggregationTransform";
}

IProcessor::Status GlobalAggregationTransform::prepare()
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

    if (pending_output)
    {
        output.push(std::move(*pending_output));
        pending_output.reset();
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

void GlobalAggregationTransform::work()
{
    if (isMarker(*pending_input))
        pending_output = convertMarker(std::move(*pending_input), outputs.front().getHeader());
    else
        pending_output = states_table.updateStatesAndFinalize(pending_input->getColumns(), pending_input->getNumRows());

    pending_input.reset();
}

GlobalAggregationTransform::GlobalAggregationTransform(SharedHeader input_header_, SharedHeader output_header_, const StreamingAggregationParams & params_, const KeysCounterPtr & keys_counter_)
    : IProcessor({input_header_}, {output_header_})
    , params(params_)
    , states_table(params, keys_counter_)
{
}

}
