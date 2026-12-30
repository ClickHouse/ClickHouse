#pragma once
#include <Processors/Formats/IOutputFormat.h>
#include <QueryPipeline/ProfileInfo.h>
#include <Common/DequeWithMemoryTracking.h>

#include <condition_variable>
#include <mutex>
#include <optional>

namespace DB
{

class NullWriteBuffer;

/// LazyOutputFormat is used to retrieve ready data from executing pipeline.
/// You can periodically call `getChunk` from separate thread.
/// Used in PullingAsyncPipelineExecutor.
class LazyOutputFormat : public IOutputFormat
{

public:
    /// With `buffer_small_chunks`, more than two chunks can wait for the consumer, see `ChunkQueue`.
    explicit LazyOutputFormat(SharedHeader header, bool buffer_small_chunks = false);

    String getName() const override { return "LazyOutputFormat"; }

    Chunk getChunk(UInt64 milliseconds = 0);
    Chunk getTotals();
    Chunk getExtremes();

    bool isFinished() { return queue.isFinishedAndEmpty(); }
    bool hasQueuedChunks() const { return !queue.empty(); }
    bool buffersSmallChunks() const { return queue.buffersSmallChunks(); }

    ProfileInfo & getProfileInfo() { return info; }

    void setRowsBeforeLimit(size_t rows_before_limit) override;
    void setRowsBeforeAggregation(size_t rows_before_aggregation) override;

    /// A query broken off by a time limit with `timeout_overflow_mode = 'break'` returns its partial result as a
    /// success, and the chunks that have reached the format belong to that result: the consumer keeps pulling them
    /// until the format is finalized by the executor, so the queue stays open - a chunk that is waiting for a free
    /// slot is delivered as well. On any other cancellation nothing is pulled any more, so the queue is cleared
    /// and closed, which also wakes up the pipeline if it is blocked on the full queue. Except for an exception in
    /// the pipeline if many chunks can wait: the queue is only closed, so that the consumer gets them first.
    void cancel(CancelReason reason) noexcept override
    {
        cancel_reason = reason;
        IOutputFormat::cancel(reason);
    }

    void onCancel() noexcept override
    {
        const auto reason = cancel_reason.load();
        if (reason == CancelReason::Exception && buffersSmallChunks())
            queue.finish();
        else if (reason != CancelReason::CancelledByTimeout)
            queue.clearAndFinish();
    }

    /// Called by the consumer when it abandons the result, whatever the reason the pipeline was cancelled for
    /// (`timeout_overflow_mode = 'throw'`, an error while sending the data, the destruction of the executor):
    /// the queue is cleared and closed, so that the pipeline is woken up if it is blocked on the full queue.
    void discardQueuedChunks() noexcept
    {
        queue.clearAndFinish();
    }

    void finalizeImpl() override
    {
        queue.finish();
    }

    bool expectMaterializedColumns() const override { return false; }
    bool supportsSpecialSerializationKinds() const override { return true; }

protected:
    void consume(Chunk chunk) override
    {
        (void)(queue.push(std::move(chunk)));
    }

    void consumeTotals(Chunk chunk) override { totals = std::move(chunk); }
    void consumeExtremes(Chunk chunk) override { extremes = std::move(chunk); }

private:

    /// The chunks that wait for the consumer. Two chunks can always wait, and more, up to `max_chunks`, as long as
    /// the waiting chunks take at most `max_bytes` together.
    class ChunkQueue
    {
    public:
        explicit ChunkQueue(bool buffer_small_chunks) : max_chunks(buffer_small_chunks ? 1024 : min_chunks) {}

        /// Waits for room for the chunk. Returns false if the queue is finished.
        bool push(Chunk chunk);
        /// Waits for a chunk, at most `timeout_milliseconds` if it is set. Returns false if there is none.
        bool pop(Chunk & chunk, std::optional<UInt64> timeout_milliseconds);
        void finish() noexcept;
        void clearAndFinish() noexcept;
        bool isFinishedAndEmpty() const;
        bool empty() const;
        bool buffersSmallChunks() const { return max_chunks > min_chunks; }

    private:
        static constexpr size_t min_chunks = 2;
        static constexpr size_t max_bytes = 8 << 20;
        const size_t max_chunks;

        mutable std::mutex mutex;
        std::condition_variable push_condition;
        std::condition_variable pop_condition;
        DequeWithMemoryTracking<std::pair<Chunk, size_t>> chunks;
        size_t bytes = 0;
        bool finished = false;
    };

    ChunkQueue queue;
    std::atomic<CancelReason> cancel_reason{CancelReason::NotCancelled};
    Chunk totals;
    Chunk extremes;

    /// Is not used.
    static NullWriteBuffer out;

    ProfileInfo info;
};

}
