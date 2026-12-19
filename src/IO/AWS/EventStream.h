#pragma once

#include "config.h"

#if USE_AWS_S3

#include <Common/MapWithMemoryTracking.h>
#include <base/types.h>

#include <map>


namespace DB
{
class ReadBuffer;
}

namespace DB::AWS
{

/** A message of the `application/vnd.amazon.eventstream` encoding: a response that is a stream of events,
  * such as the one of `ConverseStream` of Amazon Bedrock, is a sequence of such messages.
  *
  * A message on the wire, with the numbers in the network byte order:
  * - the prelude: the length of the whole message (4 bytes), the length of the headers (4 bytes),
  *   and the CRC32 of these eight bytes (4 bytes);
  * - the headers, one after another: the length of the name (1 byte), the name, the type of the value (1 byte),
  *   and the value, whose size is either known by the type or goes before it (2 bytes);
  * - the payload;
  * - the CRC32 of everything above (4 bytes).
  *
  * What a message means is told by its headers: `:message-type` is `event`, `exception` or `error`,
  * `:event-type` names an event, and so on.
  */
struct EventStreamMessage
{
    /// The value of a header is kept as a text whatever its type is: a string or bytes as they are,
    /// an integer and a timestamp (milliseconds since the epoch) in decimal, a boolean as `true` or `false`,
    /// a UUID in hex.
    MapWithMemoryTracking<String, String, std::less<>> headers;
    String payload;

    /// An empty string if there is no such header.
    [[nodiscard]] const String & getHeader(std::string_view name) const;
};

/// Reads the next message of the stream. Returns false if the stream ends where a message would begin.
///
/// It asks the buffer for exactly the bytes of one message, so a message that has arrived is returned
/// without waiting for the next one, also when the buffer reads from a connection.
///
/// Throws if the stream ends inside a message, or if what is read is not a message: its lengths are impossible,
/// or a checksum does not match.
bool readEventStreamMessage(ReadBuffer & in, EventStreamMessage & message);

}

#endif
