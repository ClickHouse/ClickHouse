#pragma once

#include <Common/PODArray.h>
#include <Processors/Formats/Impl/MCAPChannels.h>

namespace DB
{

class MCAPFilter;

struct MCAPMessage
{
    /// The position in `MCAPChannels`.
    UInt32 channel = 0;
    UInt32 sequence = 0;
    /// Nanoseconds since the epoch that the writer chose.
    UInt64 log_time = 0;
    UInt64 publish_time = 0;
    /// It is in the memory of the records.
    std::string_view data;
};

using MCAPMessages = PaddedPODArray<MCAPMessage>;

/// Adds the schemas and the channels that the records define.
void readMCAPChannels(std::string_view records, MCAPChannels & channels);

/// Appends the messages of the channels that `filter` needs. `channels` has the channels of all the messages.
void readMCAPMessages(std::string_view records, const MCAPChannels & channels, const MCAPFilter & filter, MCAPMessages & messages);

/// The same for the message indexes of one chunk. The messages have only their channel and `log_time`, in the order of the chunk.
void readMCAPMessageIndexes(std::string_view records, const MCAPChannels & channels, const MCAPFilter & filter, MCAPMessages & messages);

}
