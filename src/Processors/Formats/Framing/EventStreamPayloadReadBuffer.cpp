#include <Processors/Formats/Framing/EventStreamPayloadReadBuffer.h>

#include <IO/ReadWriteBufferFromHTTP.h>

namespace DB
{

bool EventStreamPayloadReadBuffer::nextImpl()
{
    while (!finished)
    {
        try
        {
            finished = reader->readEvent(event, deadline) != EventStreamReader::Result::Event;
        }
        catch (const ReadInterruptedException &)
        {
            /// The query has reached its soft time limit: the structure comes from the events that have arrived.
            finished = true;
        }

        if (finished)
            break;

        if (!deadline)
            deadline = EventStreamReader::Clock::now() + std::chrono::seconds(1);

        if (event.data == EVENT_STREAM_DONE_MARK)
            continue;

        /// The packets of ClickHouse already have the delimiters of the format.
        if (!reader->isClickHouseStream() && !event.data.ends_with('\n'))
            event.data += '\n';

        if (event.data.empty())
            continue;

        finished = only_first_event;
        working_buffer = Buffer(event.data.data(), event.data.data() + event.data.size());
        return true;
    }

    return false;
}

}
