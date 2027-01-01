#include <Processors/Formats/Framing/EventStreamReader.h>

#include <Formats/FormatSettings.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/Exception.h>
#include <base/find_symbols.h>

#include <Poco/Base64.h>
#include <Poco/Net/MediaType.h>
#include <boost/algorithm/string/case_conv.hpp>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
}

namespace
{

[[noreturn]] void throwExceptionOfClickHouse(const String & data)
{
    String message;
    ReadBufferFromString buf(data);
    if (!checkString("{\"exception\":", buf) || !tryReadJSONStringInto(message, buf, JSONFormatSettings{}))
        message = data;

    throw Exception(ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER, "Received an exception in the event stream: {}", message);
}

}

EventStreamReader::Result EventStreamReader::readEvent(ServerSentEvent & event, Deadline deadline)
{
    while (true)
    {
        if (const auto result = readRawEvent(event, deadline); result != Result::Event)
            return result;

        ++event_number;

        if (is_clickhouse_stream)
        {
            if (event.event == "exception")
                throwExceptionOfClickHouse(event.data);

            if (event.event != "data")
                continue;

            auto decoded = Poco::tryBase64Decode(event.data, Poco::BASE64_STRICT);
            if (!decoded)
            {
                throwIfExceptionFollows();
                throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot decode base64 in the data of event {} of the event stream", event_number);
            }

            event.data = std::move(*decoded);
        }

        /// The event was copied out of the buffer since the last check.
        CurrentMemoryTracker::check();
        return Result::Event;
    }
}

void EventStreamReader::throwIfExceptionFollows()
{
    if (!is_clickhouse_stream)
        return;

    ServerSentEvent next_event;
    try
    {
        const auto deadline = Clock::now() + std::chrono::seconds(1);
        do
        {
            if (readRawEvent(next_event, deadline) != Result::Event || next_event.event == "data")
                return;
        } while (next_event.event != "exception");
    }
    catch (...) // Ok: the caller reports the error because of which it looked for the exception
    {
        return;
    }

    throwExceptionOfClickHouse(next_event.data);
}

EventStreamReader::Result EventStreamReader::readRawEvent(ServerSentEvent & event, Deadline deadline)
{
    while (true)
    {
        if (const auto result = readLine(deadline); result != Result::Event)
            return result;

        if (!line.empty())
        {
            processLine();
            line.clear();
            continue;
        }

        event = std::exchange(current_event, {});
        if (std::exchange(has_data, false))
            return Result::Event;
    }
}

EventStreamReader::Result EventStreamReader::readLine(Deadline deadline)
{
    while (true)
    {
        if (deadline)
        {
            const auto left = std::chrono::duration_cast<std::chrono::microseconds>(*deadline - Clock::now()).count();
            if (left <= 0 || !in.poll(left))
                return Result::Timeout;
        }

        /// A `String` can grow over the memory limit, and an event may never end.
        if (!in.hasPendingData())
            CurrentMemoryTracker::check();

        if (in.eof())
            return Result::EndOfStream;

        if (std::exchange(skip_line_feed, false) && *in.position() == '\n')
        {
            ++in.position();
            continue;
        }

        char * line_end = find_first_symbols<'\r', '\n'>(in.position(), in.buffer().end());
        line.append(in.position(), line_end);
        in.position() = line_end;
        if (!in.hasPendingData())
            continue;

        skip_line_feed = *in.position() == '\r';
        ++in.position();

        if (std::exchange(at_start_of_stream, false) && line.starts_with("\xEF\xBB\xBF"))
            line.erase(0, 3);

        return Result::Event;
    }
}

void EventStreamReader::processLine()
{
    std::string_view name = line;
    std::string_view value;
    if (const auto colon = name.find(':'); colon != std::string_view::npos)
    {
        value = name.substr(colon + 1);
        name = name.substr(0, colon);
        if (value.starts_with(' '))
            value.remove_prefix(1);
    }

    if (name == "data")
    {
        if (std::exchange(has_data, true))
            current_event.data += '\n';
        current_event.data += value;
    }
    else if (name == "event")
        current_event.event = value;
    else if (name == "id")
        current_event.id = value;
    else if (name == "retry")
        current_event.retry = value;
}

bool formatHasHeader(const String & format_name)
{
    return boost::to_lower_copy(format_name).contains("withnames");
}

std::unique_ptr<EventStreamReader> createEventStreamReader(ReadBuffer & in, const String & content_type, const String & format_name)
{
    const Poco::Net::MediaType media_type(content_type);
    if (!media_type.matches("text", "event-stream"))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The setting `framing_input_format` is 'EventStream', but the Content-Type of the response is '{}' instead of 'text/event-stream'",
            content_type);

    const bool is_clickhouse_stream = media_type.hasParameter("payload") && media_type.getParameter("payload") == "base64";

    if (is_clickhouse_stream && formatHasHeader(format_name))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Cannot read an event stream of ClickHouse in the format {}, because only its first packet has the header. "
            "Use the format without the header on both sides",
            format_name);

    return std::make_unique<EventStreamReader>(in, is_clickhouse_stream);
}

}
