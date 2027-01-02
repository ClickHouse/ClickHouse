#pragma once

#include <Core/Block_fwd.h>
#include <Processors/Chunk.h>
#include <Processors/IProcessor.h>

#include <Common/DequeWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

/** Like ConcatProcessor: has N inputs and one output, all with the same structure.
  * Outputs data from inputs in order (first all data from input 0, then input 1, etc.).
  *
  * Unlike ConcatProcessor, marks a sliding window of upcoming inputs as needed
  * (up to max_prefetch_inputs ahead of the current input), which allows the pipeline
  * executor to schedule upstream sources in parallel with bounded lookahead.
  * Data from non-current inputs is buffered to keep their upstream sources producing
  * data while we consume the current input.
  *
  * Each input in the window buffers up to a row/byte budget rather than a fixed number of
  * chunks. That budget is the one a single merge input gets from `BufferChunksTransform`,
  * which is what this processor replaces for the streams of one part - so the read-ahead a
  * stream inside the window has is the read-ahead it would have had as a merge input, and
  * the total is bounded by the window rather than by the number of streams. Depth, not the
  * number of needed inputs, is what keeps reads in flight: a stream reads its ranges
  * sequentially, so it only has a request outstanding while it still has room to put the
  * result. As in `BufferChunksTransform`, the two limits are combined with OR.
  *
  * Virtual rows (see `VirtualRowTransform`) keep their deferral contract: after one is forwarded,
  * all inputs are stopped until downstream demands data again, so a stream that the merge has
  * deferred does not read past the announced boundary. Before the first demand for real data
  * (the stream starts with a virtual row while the merge has not reached it yet) no upcoming
  * input is prefetched either. Only the first input keeps its virtual row; the leading virtual
  * rows of the other inputs are dropped, because each of them starts where the previous one
  * ends, and parking a prefetched input on such a boundary would disable the prefetching.
  *
  * This is used by the read-in-order optimization for a read of several parts: every part is
  * split into non-overlapping range groups read by separate sources, the streams of one part are
  * concatenated by this processor, and `MergingSortedTransform` merges one stream per part.
  *
  * It differs from `PrefetchingConcatProcessor`, which is used when the whole read is a single
  * part and nothing is merged downstream: that one keeps every input reading ahead under a shared
  * byte budget and does not have to deal with virtual rows, while this one sits below a merge,
  * so it limits the read-ahead to a window of upcoming inputs and keeps the virtual row contract.
  */
class WindowedPrefetchingConcatProcessor final : public IProcessor
{
public:
    WindowedPrefetchingConcatProcessor(
        SharedHeader header,
        size_t num_inputs,
        size_t max_rows_to_buffer_,
        size_t max_bytes_to_buffer_,
        size_t max_prefetch_inputs_ = 2);

    String getName() const override { return "PrefetchingConcat"; }

    Status prepare() override;

    OutputPort & getOutputPort() { return outputs.front(); }

private:
    struct Buffer
    {
        DequeWithMemoryTracking<Chunk> chunks;
        size_t num_rows = 0;
        size_t num_bytes = 0;
        size_t num_virtual_rows = 0;

        /// A buffered virtual row has no rows, but it announces the boundary of everything that
        /// follows it, so nothing may be read behind it until it is forwarded.
        [[nodiscard]] bool hasRoom(size_t max_rows, size_t max_bytes) const
        {
            return num_virtual_rows == 0 && (num_rows < max_rows || num_bytes < max_bytes);
        }

        void push(Chunk && chunk);
        Chunk pop();
    };

    void stopAllInputs();

    size_t current_input_idx = 0;
    size_t max_rows_to_buffer;
    size_t max_bytes_to_buffer;
    size_t max_prefetch_inputs;
    VectorWithMemoryTracking<Buffer> buffers;

    /// A virtual row was forwarded and downstream has not demanded data since.
    bool wait_for_demand_after_virtual_row = false;

    /// Downstream has demanded data past the initial virtual row (or received a real chunk),
    /// so the upcoming inputs can be prefetched.
    bool demanded = false;
};

}
