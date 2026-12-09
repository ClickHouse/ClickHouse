#include <Processors/Transforms/ICoalescingFilterTransform.h>

#include <utility>

namespace DB
{

ICoalescingFilterTransform::ICoalescingFilterTransform(SharedHeader header, ChunkCoalescer::Target coalesce)
    : ISimpleTransform(header, header, true)
{
    if (coalesce.rows)
        coalescer.emplace(*header, coalesce);
}

IProcessor::Status ICoalescingFilterTransform::prepare()
{
    /// While rows are held and the output can take them, only this check sees the end of the input. The input
    /// can finish from another thread at any time, and `ISimpleTransform::prepare` finishes the output when it
    /// sees the input finished. So a check here that misses the end, followed by one there that sees it, would
    /// lose the held rows.
    if (coalescer && !coalescer->empty() && !has_input && !has_output && !output.isFinished() && output.canPush())
    {
        if (input.isFinished())
        {
            /// The held rows go out once the input is exhausted.
            output_data.chunk = coalescer->release();
            has_output = true;
        }
        else
        {
            input.setNeeded();
            /// A chunk in the port keeps the input unfinished until `ISimpleTransform::prepare` pulls it.
            if (!input.hasData())
                return Status::NeedData;
        }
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
