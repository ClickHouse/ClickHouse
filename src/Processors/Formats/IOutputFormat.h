#pragma once

#include <functional>
#include <mutex>
#include <optional>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block_fwd.h>
#include <IO/Progress.h>
#include <Processors/Chunk.h>
#include <Processors/IProcessor.h>
#include <Processors/RowsBeforeStepCounter.h>
#include <Common/Stopwatch.h>
#include <base/defines.h>

namespace DB
{

class Block;
class WriteBuffer;
class IFramingFormat;
enum class FramedPacketKind : uint8_t;

/** Output format have three inputs and no outputs. It writes data from WriteBuffer.
  *
  * First input is for main resultset, second is for "totals" and third is for "extremes".
  * It's not necessarily to connect "totals" or "extremes" ports (they may remain dangling).
  *
  * Data from input ports are pulled in order: first, from main input, then totals, then extremes.
  *
  * By default, data for "totals" and "extremes" is ignored.
  */
class IOutputFormat : public IProcessor
{
public:
    enum PortKind { Main = 0, Totals = 1, Extremes = 2 };

    IOutputFormat(SharedHeader header_, WriteBuffer & out_);

    Status prepare() override;
    void work() override;

    /// The statistics written after the data (e.g. `rows_read`) are complete only when the whole pipeline has finished,
    /// so the format is finalized by the executor rather than when its inputs are exhausted.
    void onPipelineFinished() override;

    void flush();
    void setAutoFlush() { auto_flush = true; }

    /// Locks the writing methods. A format can also write from a background thread under this lock (`Pretty` formats
    /// write the squashed blocks there), so the owner of the output buffer holds it to access the buffer between the calls.
    std::unique_lock<std::mutex> lockWriting() { return std::unique_lock(writing_mutex); }

    /// Value for rows_before_limit_at_least field.
    virtual void setRowsBeforeLimit(size_t /*rows_before_limit*/) {}

    /// Counter to calculate rows_before_limit_at_least in processors pipeline.
    void setRowsBeforeLimitCounter(RowsBeforeStepCounterPtr counter) override { rows_before_limit_counter.swap(counter); }

    /// Value of the rows_before_limit_at_least field, if the query has a limit. It is final only after the pipeline has finished.
    std::optional<UInt64> getRowsBeforeLimitAtLeast() const
    {
        if (rows_before_limit_counter && rows_before_limit_counter->hasAppliedStep())
            return rows_before_limit_counter->get();
        return {};
    }

    /// Value for rows_before_aggregation field.
    virtual void setRowsBeforeAggregation(size_t /*rows_before_aggregation*/) {}

    /// Counter to calculate rows_before_aggregation in processors pipeline.
    void setRowsBeforeAggregationCounter(RowsBeforeStepCounterPtr counter) override { rows_before_aggregation_counter.swap(counter); }

    /// Notify about progress. Method could be called from different threads.
    /// Passed values are deltas, that must be summarized.
    virtual void onProgress(const Progress & progress);

    /// Rethrow the error of writing in a background thread, if the format writes there and it has failed.
    /// For a caller that has nothing to write at the moment (for example, the client waiting for packets
    /// from the server), so that it stops promptly instead of at the next write. Does not block.
    virtual void checkBackgroundError() {}

    /// Hand the final progress - carrying the final counters (`result_rows` / `result_bytes` /
    /// `memory_usage`) computed after the query finished - to the framing format (see `setFraming`),
    /// which writes it as the last `progress` packet of its own (deferred) finalization, after the
    /// trailing logs and profile events are drained, so a successful framed stream really ends with
    /// it. For a pulling query the output format is finalized by the pipeline before those counters
    /// are known, so `onProgress` would drop the update (it writes only while the format is not
    /// finalized); this bypasses that guard. No-op when there is no framing. The passed value is a
    /// delta, added to the accumulated progress. Must be called before the framing format is
    /// finalized (`getFraming()->finalize()`).
    void writeFinalProgress(const Progress & progress);

    /// Set initial progress values on initialization of the format, before it starts writing the data.
    void setProgress(Progress progress);

    InputPort & getPort(PortKind kind);

    /// Compatibility with old interface.
    /// TODO: separate formats and processors.

    void write(const Block & block);

    void finalize();

    /// `finalize` without taking `writing_mutex`, for a caller that is the only user of the format.
    void finalizeUnlocked();

    virtual bool expectMaterializedColumns() const { return true; }
    virtual bool supportsSpecialSerializationKinds() const { return false; }

    void setTotals(const Block & totals);
    void setExtremes(const Block & extremes);

    virtual bool supportsWritingException() const { return false; }
    virtual void setException(const String & /*exception_message*/) {}

    /// Whether this format can deliver query result previews (see `QueryResultPreview.h`) to the
    /// client. Preview emitters stay dormant when the format cannot (see
    /// `QueryPipeline::complete`); preview chunks reaching a format anyway are dropped.
    /// By default previews can be written only under a framing format, as `preview` packets, and
    /// only when a creator of preview formatters is set (see `setQueryResultPreviewFormatCreator`).
    virtual bool canWriteQueryResultPreviews() const { return framing != nullptr && query_result_preview_format_creator != nullptr; }

    /// Creates a fresh instance of this output format (the same format, header and settings) over
    /// the given buffer. Every query result preview is rendered by its own fresh instance, which is
    /// finalized before the `preview` packet boundary: many formats complete their document only in
    /// `finalizeImpl` (e.g. the closing brace of `JSON`, the footer of `Parquet`, the last batch of
    /// `Arrow`) or accumulate state across chunks (e.g. `Hash`), so rendering a preview with this
    /// instance would either produce an incomplete document or leak the preview into the main output.
    using QueryResultPreviewFormatCreator = std::function<std::shared_ptr<IOutputFormat>(WriteBuffer &)>;
    void setQueryResultPreviewFormatCreator(QueryResultPreviewFormatCreator creator) { query_result_preview_format_creator = std::move(creator); }

    virtual UnorderedMapWithMemoryTracking<String, size_t> getColumnSizesOnDisk() const { return {}; }
    virtual VectorWithMemoryTracking<UInt64> getRowGroupOffsets() const { return {}; }

    /// A framing format (see IFramingFormat.h) multiplexes the formatted data along with auxiliary
    /// packets (progress, logs, profile events, exceptions) in the output stream. The format must
    /// have been created over the framing format's payload buffer. When set, the format notifies
    /// the framing format on packet boundaries, and progress is routed to the framing format
    /// instead of the `writeProgress` method. Not compatible with parallel formatting.
    /// `for_exception` attaches the framing to serialize only an exception packet, so the deferred
    /// totals/extremes check (which matters only for data packets) is skipped.
    void setFraming(const std::shared_ptr<IFramingFormat> & framing_, bool for_exception = false);
    const std::shared_ptr<IFramingFormat> & getFraming() const { return framing; }

    /// By default the output format finalizes the framing format (which writes the trailing logs,
    /// profile events and the exception packet, then closes the stream) as part of its own
    /// finalization. Deferring it lets the caller finalize the framing format later - after the
    /// query-finish logging - so those trailing server logs are captured too. When deferred, the
    /// caller is responsible for calling `getFraming()->finalize()`.
    void deferFramingFinalize() { framing_finalize_deferred = true; }

    bool isFinalized() const { return finalized; }

    size_t getResultRows() const { return result_rows; }
    size_t getResultBytes() const { return result_bytes; }

    /// For appending to existing data.
    void doNotWritePrefix()
    {
        need_write_prefix = false;
        need_write_bom = false;
    }

    void setWriteBOM() { need_write_bom = true; }

    void resetFormatter()
    {
        need_write_prefix = true;
        need_write_suffix = true;
        finalized = false;
        resetFormatterImpl();
    }

    /// Reset the statistics watch to a specific point in time
    /// If set to not running it will stop on the call (elapsed = now() - given start)
    void setStartTime(UInt64 start, bool is_running)
    {
        statistics.watch = Stopwatch(CLOCK_MONOTONIC, start, true);
        if (!is_running)
            statistics.watch.stop();
    }

    void writePrefixIfNeeded()
    {
        if (need_write_prefix)
        {
            writeBOMIfNeeded();
            writePrefix();
            need_write_prefix = false;
        }
    }

    void setProgressWriteFrequencyMicroseconds(size_t value)
    {
        progress_write_frequency_us = value;
    }

    /// Derived classes can use some wrappers around out WriteBuffer
    /// and can override this method to return wrapper
    /// that should be used in its derived classes.
    virtual WriteBuffer * getWriteBufferPtr() { return &out; }

protected:
    friend class ParallelFormattingOutputFormat;

    void writeSuffixIfNeeded()
    {
        if (need_write_suffix)
        {
            writeSuffix();
            need_write_suffix = false;
        }
    }

    virtual void flushImpl();

    /// Counterpart of `flushImpl` for the framing payload boundary: re-attach format-owned buffers
    /// to the payload buffer after the framing has taken the boundary. A format-owned buffer can
    /// write straight into the payload buffer's memory and keep its own copy of the write position
    /// (`PeekableWriteBuffer`, used by the formats that can replace a partially written row with an
    /// exception), while the framing finalizes and restarts the payload buffer at every boundary
    /// (see `IFramingFormat::onPayload`) - which moves that position back to the start and may move
    /// the memory. Without re-attaching, the next row would be written outside the payload buffer.
    virtual void reattachBuffers() {}

    virtual void consume(Chunk) = 0;
    virtual void consumeTotals(Chunk) {}
    virtual void consumeExtremes(Chunk) {}

    /// Handles a chunk annotated as a query result preview (see `QueryResultPreview.h`) out of
    /// band: previews must not affect `result_rows`/`result_bytes` or the main output. The default
    /// implementation renders the preview as a self-contained document, with a fresh formatter (see
    /// `setQueryResultPreviewFormatCreator`), into a `preview` packet of the framing format, and
    /// drops the chunk when previews cannot be written or the main output has already started (a
    /// late preview is stale anyway - previews are best effort).
    virtual void consumeQueryResultPreview(Chunk chunk);
    virtual void finalizeImpl() {}
    virtual void finalizeBuffers() {}
    virtual void writePrefix() {}
    virtual void writeSuffix() {}
    virtual void resetFormatterImpl() {}

    /// If the method writeProgress is non-empty.
    virtual bool writesProgressConcurrently() const
    {
        return false;
    }

    /// This method could be called from another thread,
    /// but will be serialized with other writing methods using the writing_mutex.
    virtual void writeProgress(const Progress &) {}

    /// Methods-helpers for parallel formatting.

    /// Set the number of rows that was already read in
    /// parallel formatting before creating this formatter.
    void setRowsReadBefore(size_t first_row_number_)
    {
        rows_read_before = first_row_number_;
        onRowsReadBeforeUpdate();
    }

    size_t getRowsReadBefore() const { return rows_read_before; }

    /// Update state according to new rows_read_before.
    virtual void onRowsReadBeforeUpdate() {}

    /// Some formats outputs some statistics after the data,
    /// in parallel formatting we collect these statistics outside the
    /// underling format and then set it to format before finalizing.
    struct Statistics
    {
        Stopwatch watch;
        Progress progress;
        bool applied_limit = false;
        size_t rows_before_limit = 0;
        bool applied_aggregation = false;
        size_t rows_before_aggregation = 0;
        Chunk totals;
        Chunk extremes;
    };

    /// In some formats the way we print extremes depends on
    /// were totals printed or not. In this case in parallel formatting
    /// we should notify underling format if totals were printed.
    void setTotalsAreWritten() { are_totals_written = true; }
    bool areTotalsWritten() const { return are_totals_written; }

    /// Return true if format saves totals and extremes in consumeTotals/consumeExtremes and
    /// outputs them in finalize() method.
    virtual bool areTotalsAndExtremesUsedInFinalize() const { return false; }

    WriteBuffer & out;

    Chunk current_chunk;
    PortKind current_block_kind = PortKind::Main;
    bool has_input = false;
    bool finalized = false;
    bool framing_finalize_deferred = false;
    /// The framing was attached only to serialize an exception packet (see `setFraming`'s
    /// `for_exception`). In this case the real output format must not write anything into the payload
    /// buffer on finalization, so that no empty format skeleton leaks as a `data` packet.
    bool framing_exception_only = false;

    /// Flush data on each consumed chunk. This is intended for interactive applications to output data as soon as it's ready.
    bool auto_flush = false;

    /// Separate from `need_write_prefix`, because the progress can be written before the prefix.
    bool need_write_bom = false;
    bool need_write_prefix  = true;
    bool need_write_suffix = true;

    RowsBeforeStepCounterPtr rows_before_limit_counter;
    RowsBeforeStepCounterPtr rows_before_aggregation_counter;

    Statistics statistics;
    std::atomic_bool has_progress_update_to_write = false;

    /// To serialize the calls to writeProgress (which could be called from another thread) and other writing methods.
    std::mutex writing_mutex;

    std::shared_ptr<IFramingFormat> framing;

    QueryResultPreviewFormatCreator query_result_preview_format_creator;
    /// The sequence number of the last query result preview passed to `consumeQueryResultPreview`.
    UInt64 last_query_result_preview_sequence_number = 0;

    /// Notify the framing format of a packet boundary of the given kind. Format-owned buffers (for
    /// example the UTF-8 validation adaptor's `WriteBufferValidUTF8`) may still hold a tail of the
    /// bytes written for this part of the output; drain them into the framing payload first (such
    /// formats override `flushImpl`), otherwise those bytes would surface in the payload only at a
    /// later flush and be emitted under the next boundary's packet kind (and a stream with a single
    /// small block would not be delivered until finalization at all).
    void writeFramingPayloadBoundary(FramedPacketKind kind);

private:
    /// Write the postponed progress update (to the framing format if it is set), under the writing mutex.
    ALWAYS_INLINE void writeProgressIfNeededUnlocked()
    {
        if (has_progress_update_to_write)
            writePendingProgressUnlocked();
    }

    void writePendingProgressUnlocked();

    void writeBOMIfNeeded();

    size_t rows_read_before = 0;
    bool are_totals_written = false;

    /// Counters for consumed chunks. Are used for QueryLog.
    size_t result_rows = 0;
    size_t result_bytes = 0;

    UInt64 progress_write_frequency_us = 0;
    std::atomic<UInt64> prev_progress_write_ns = 0;
};

}
