#pragma once

#include <IO/ReadBuffer.h>
#include <Processors/Formats/Framing/EventStreamReader.h>

namespace DB
{

/// The data of the events one after another, for schema inference. Ends one second after the first event, because an
/// event stream can be endless.
class EventStreamPayloadReadBuffer : public ReadBuffer
{
public:
    /// `reader_` reads from `in_`. `only_first_event_` is for a format with a header: in the joined data, the header of
    /// the second event would be a row.
    EventStreamPayloadReadBuffer(std::unique_ptr<ReadBuffer> in_, std::unique_ptr<EventStreamReader> reader_, bool only_first_event_)
        : ReadBuffer(nullptr, 0), in(std::move(in_)), reader(std::move(reader_)), only_first_event(only_first_event_)
    {
    }

private:
    bool nextImpl() override;

    std::unique_ptr<ReadBuffer> in;
    std::unique_ptr<EventStreamReader> reader;
    const bool only_first_event;
    EventStreamReader::Deadline deadline;
    ServerSentEvent event;
    bool finished = false;
};

}
