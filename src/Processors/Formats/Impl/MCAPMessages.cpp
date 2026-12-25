#include <Processors/Formats/Impl/MCAPMessages.h>

#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Processors/Formats/Impl/MCAPFilter.h>

#include <algorithm>

namespace ProfileEvents
{
    extern const Event MCAPReadMessageIndexes;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace
{

[[noreturn]] void throwUnknownChannel(UInt16 channel_id)
{
    throw Exception(ErrorCodes::INCORRECT_DATA, "MCAP message refers to the channel {}, which is not defined before it", channel_id);
}

ALWAYS_INLINE UInt32 getChannel(const MCAPChannels & channels, UInt16 channel_id)
{
    const UInt32 channel = channels.findChannel(channel_id);
    if (channel == MCAPChannels::not_found) [[unlikely]]
        throwUnknownChannel(channel_id);
    return channel;
}

ALWAYS_INLINE void addMessage(std::string_view record, const MCAPChannels & channels, const MCAPFilter & filter, MCAPMessages & messages)
{
    MCAPRecordFields fields(record, "Message record");
    MCAPMessage message;
    message.channel = getChannel(channels, fields.read<UInt16>());
    if (!filter.isChannelAllowed(message.channel))
        return;

    message.sequence = fields.read<UInt32>();
    message.log_time = fields.read<UInt64>();
    message.publish_time = fields.read<UInt64>();
    message.data = fields.take(fields.size());
    messages.push_back(message);
}

struct MessageIndexEntry
{
    UInt64 offset;
    UInt64 log_time;
    UInt32 channel;
};

using MessageIndexEntries = PaddedPODArray<MessageIndexEntry>;

/// `runs` has the positions where the entries of each record start, and the number of the entries.
void sortByOffset(MessageIndexEntries & entries, const VectorWithMemoryTracking<size_t> & runs)
{
    /// The entries of a record are usually in the order of the messages.
    for (size_t i = 0; i + 1 < runs.size(); ++i)
    {
        if (!std::ranges::is_sorted(entries.begin() + runs[i], entries.begin() + runs[i + 1], {}, &MessageIndexEntry::offset))
        {
            std::ranges::sort(entries, {}, &MessageIndexEntry::offset);
            return;
        }
    }

    for (size_t width = 1; width + 1 < runs.size(); width *= 2)
        for (size_t i = 0; i + width < runs.size() - 1; i += 2 * width)
            std::ranges::inplace_merge(
                entries.begin() + runs[i],
                entries.begin() + runs[i + width],
                entries.begin() + runs[std::min(i + 2 * width, runs.size() - 1)],
                {}, &MessageIndexEntry::offset);
}

}

void readMCAPMessages(std::string_view records, const MCAPChannels & channels, const MCAPFilter & filter, MCAPMessages & messages)
{
    forEachMCAPRecord(records, "chunk", [&](MCAPOpcode opcode, std::string_view record)
    {
        if (opcode == MCAPOpcode::Message)
            addMessage(record, channels, filter, messages);
    });
}

void readMCAPMessagesAndChannels(std::string_view records, MCAPChannels & channels, MCAPFilter & filter, MCAPMessages & messages)
{
    forEachMCAPRecord(records, "chunk", [&](MCAPOpcode opcode, std::string_view record)
    {
        switch (opcode)
        {
            /// Writers repeat the definitions in every chunk that uses them.
            case MCAPOpcode::Schema:
                if (!channels.hasSchema(MCAPRecordFields(record, "Schema record").read<UInt16>()))
                    channels.addSchema(readMCAPSchema(record));
                break;
            case MCAPOpcode::Channel:
                if (channels.findChannel(MCAPRecordFields(record, "Channel record").read<UInt16>()) == MCAPChannels::not_found)
                    channels.addChannel(readMCAPChannel(record));
                break;
            case MCAPOpcode::Message:
                filter.update(channels);
                addMessage(record, channels, filter, messages);
                break;
            default:
                break;
        }
    });
}

void readMCAPMessageIndexes(std::string_view records, const MCAPChannels & channels, const MCAPFilter & filter, MCAPMessages & messages)
{
    ProfileEvents::increment(ProfileEvents::MCAPReadMessageIndexes);

    MessageIndexEntries entries;
    VectorWithMemoryTracking<size_t> runs{0};
    forEachMCAPRecord(records, "message indexes", [&](MCAPOpcode opcode, std::string_view record)
    {
        if (opcode != MCAPOpcode::MessageIndex)
            return;

        MCAPRecordFields fields(record, "Message Index record");
        const auto channel_id = fields.read<UInt16>();
        MCAPRecordFields record_entries = fields.readNested();
        if (record_entries.empty())
            return;

        const UInt32 channel = getChannel(channels, channel_id);
        if (!filter.isChannelAllowed(channel))
            return;

        while (!record_entries.empty())
        {
            const auto log_time = record_entries.read<UInt64>();
            const auto offset = record_entries.read<UInt64>();
            entries.push_back(MessageIndexEntry{offset, log_time, channel});
        }
        runs.push_back(entries.size());
    });

    sortByOffset(entries, runs);

    messages.reserve(messages.size() + entries.size());
    for (const auto & entry : entries)
    {
        MCAPMessage message;
        message.channel = entry.channel;
        message.log_time = entry.log_time;
        messages.push_back(message);
    }
}

}
