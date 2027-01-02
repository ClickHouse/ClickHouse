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
    /// In nanoseconds.
    UInt64 log_time = 0;
    UInt64 publish_time = 0;
    /// Points into the records.
    std::string_view data;
};

using MCAPMessages = PaddedPODArray<MCAPMessage>;

void readMCAPChannels(std::string_view records, MCAPChannels & channels);

/// Appends the messages that `filter` needs. `channels` must have all their channels.
void readMCAPMessages(std::string_view records, const MCAPChannels & channels, const MCAPFilter & filter, MCAPMessages & messages);

/// The same for one chunk, but the messages have only `channel` and `log_time`.
void readMCAPMessageIndexes(std::string_view records, const MCAPChannels & channels, const MCAPFilter & filter, MCAPMessages & messages);

}
