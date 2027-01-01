#pragma once

#include <Columns/IColumn_fwd.h>
#include <Common/MapWithMemoryTracking.h>
#include <Core/Names.h>
#include <Processors/Chunk.h>
#include <Processors/Executors/StreamingFormatExecutor.h>
#include <Processors/Formats/Framing/EventStreamReader.h>
#include <Processors/Formats/IInputFormat.h>

namespace DB
{

/// The fields of the event that each row of the chunk came from, by the names of the virtual columns that were requested.
struct ChunkInfoEventStreamFields : public ChunkInfoCloneable<ChunkInfoEventStreamFields>
{
    ChunkInfoEventStreamFields() = default;
    ChunkInfoEventStreamFields(const ChunkInfoEventStreamFields & other) = default;

    MapWithMemoryTracking<String, ColumnPtr> columns;
};

/** Reads a stream of server-sent events. The `data` of each event is read on its own by the input format that
  * `create_format` makes, like a message of Kafka, so an event is never split between blocks.
  *
  * A block ends at the limits of `Params`. They are checked between the events.
  */
class EventStreamInputFormat final : public IInputFormat
{
public:
    struct Params
    {
        size_t max_block_size_rows = 0;
        size_t max_block_size_bytes = 0;
        size_t max_block_wait_ms = 0;
        bool connection_handling = false;
    };

    /// `field_columns_` are the requested virtual columns: `event`, `id`, `retry`, `data`, or the same with an underscore.
    EventStreamInputFormat(
        SharedHeader header,
        ReadBuffer & in_,
        std::unique_ptr<EventStreamReader> reader_,
        const StreamingFormatExecutor::FormatCreator & create_format,
        const StreamingFormatExecutor::TransformCreator & create_adding_defaults_transform,
        const Params & params_,
        const Names & field_columns_);

    String getName() const override { return "EventStreamInputFormat"; }

    size_t getApproxBytesReadForChunk() const override { return approx_bytes_read_for_chunk; }

private:
    struct FieldColumn
    {
        String name;
        String ServerSentEvent::* field;
        MutableColumnPtr column;
    };

    Chunk read() override;

    /// Reads the next event, or ends the stream after a connection error that `connection_handling` allows.
    EventStreamReader::Result readEvent(EventStreamReader::Deadline deadline);

    size_t onError(const MutableColumns & result_columns, const ColumnCheckpoints & checkpoints, Exception & e);

    std::unique_ptr<EventStreamReader> reader;
    const Params params;
    VectorWithMemoryTracking<FieldColumn> field_columns;
    StreamingFormatExecutor executor;

    ServerSentEvent event;
    bool stream_ended = false;
    size_t approx_bytes_read_for_chunk = 0;
};

}
