#include <Processors/Transforms/ICoalescingFilterTransform.h>

#include <utility>

namespace DB
{

ICoalescingFilterTransform::ICoalescingFilterTransform(SharedHeader header, ChunkCoalescer::Target coalesce)
    : ISimpleTransform(header, header, true)
{
    if (coalesce.rows)
        coalescer.emplace(coalesce);
}

IProcessor::Status ICoalescingFilterTransform::prepare()
{
    /// The held rows go out once the input is exhausted.
    if (coalescer && !coalescer->empty() && !has_input && !has_output && input.isFinished())
    {
        output_data.chunk = coalescer->release();
        has_output = true;
    }

    return ISimpleTransform::prepare();
}

void ICoalescingFilterTransform::transform(Chunk & input_chunk, Chunk & output_chunk)
{
    /// The held rows go out first, and the input stays for the next call, which filters it alone.
    if (coalescer && !input_chunk.getChunkInfos().empty())
    {
        if (!coalescer->empty())
        {
            output_chunk = coalescer->release();
            forward_input_after_release = true;
            return;
        }

        forward_input_after_release = false;
        filter(input_chunk);
        output_chunk.swap(input_chunk);
        return;
    }

    transform(input_chunk);
    output_chunk.swap(input_chunk);
}

void ICoalescingFilterTransform::transform(Chunk & chunk)
{
    if (!coalescer)
    {
        filter(chunk);
        return;
    }

    const UInt64 input_rows = chunk.getNumRows();
    filter(chunk);
    const bool due = coalescer->add(std::exchange(chunk, {}), input_rows);
    if (due || (!coalescer->empty() && mustReleaseHeldRows()))
        chunk = coalescer->release();
}

}
