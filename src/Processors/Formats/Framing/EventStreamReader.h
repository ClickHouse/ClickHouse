#pragma once

#include <base/types.h>

#include <chrono>
#include <memory>
#include <optional>

namespace DB
{

class ReadBuffer;

/// A field that the event does not have is an empty string.
struct ServerSentEvent
{
    String event;
    String id;
    String retry;
    String data;
};

/** Reads server-sent events (https://html.spec.whatwg.org/multipage/server-sent-events.html) one by one.
  *
  * ClickHouse with `framing_output_format = 'EventStream'` sends the data in the base64 encoding, next to packets about
  * the query. Only its `data` packets are returned, decoded, and its `exception` packet is thrown.
  */
class EventStreamReader
{
public:
    using Clock = std::chrono::steady_clock;
    using Deadline = std::optional<Clock::time_point>;

    enum class Result : uint8_t
    {
        Event,
        Timeout,
        EndOfStream,
    };

    EventStreamReader(ReadBuffer & in_, bool is_clickhouse_stream_) : in(in_), is_clickhouse_stream(is_clickhouse_stream_) { }

    /// After `Timeout` the next call continues from the same place, also in the middle of an event.
    Result readEvent(ServerSentEvent & event, Deadline deadline = {});

    /// When a query fails, ClickHouse sends an incomplete `data` packet and the `exception` packet together.
    /// To be called when a `data` packet cannot be parsed: throws the exception of the query, if it follows.
    void throwIfExceptionFollows();

    [[nodiscard]] bool isClickHouseStream() const { return is_clickhouse_stream; }

    /// The number of the last event that was read, from 1.
    [[nodiscard]] size_t getEventNumber() const { return event_number; }

private:
    /// Reads an event without looking at what ClickHouse means by it.
    Result readRawEvent(ServerSentEvent & event, Deadline deadline);
    Result readLine(Deadline deadline);
    void processLine();

    ReadBuffer & in;
    const bool is_clickhouse_stream;
    size_t event_number = 0;

    String line;
    bool at_start_of_stream = true;
    /// The last line ended with '\r', so a '\n' right after it belongs to the same line break.
    bool skip_line_feed = false;

    ServerSentEvent current_event;
    bool has_data = false;
};

/// `content_type` is the one of the response. `format_name` is empty if the input format is not known yet.
std::unique_ptr<EventStreamReader> createEventStreamReader(ReadBuffer & in, const String & content_type, const String & format_name);

/// Whether the format writes the names of the columns before the rows, for example `CSVWithNames`.
bool formatHasHeader(const String & format_name);

/// The mark that APIs compatible with OpenAI send as the last event. It is not in the format of the other events.
inline constexpr std::string_view EVENT_STREAM_DONE_MARK = "[DONE]";

}
