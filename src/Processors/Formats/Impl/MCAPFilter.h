#pragma once

#include <DataTypes/IDataType_fwd.h>
#include <Formats/castColumnToRequestedType.h>
#include <Processors/Formats/Impl/MCAPChannels.h>
#include <Processors/Formats/Impl/MCAPSummary.h>

#include <atomic>
#include <memory>

namespace DB
{

class Block;
class ExpressionActions;
class KeyCondition;
struct FormatFilterInfo;

/// Finds the channels and the chunks that have no rows for the query, by the setting `input_format_mcap_topic` and by the parts
/// of the condition on the columns of a channel and on `log_time`. Several threads can use one filter.
class MCAPFilter
{
public:
    /// `filter_info` can be null. `channels` and `format_settings` have to outlive the filter.
    MCAPFilter(const Block & header, const MCAPChannels & channels_, const FormatSettings & format_settings, FormatFilterInfo * filter_info);

    /// It is called only for a channel that has messages, because the condition can throw an exception for the other ones.
    [[nodiscard]] ALWAYS_INLINE bool isChannelNeeded(size_t position) const
    {
        const ChannelState state = channel_states[position].load(std::memory_order_relaxed);
        if (state == ChannelState::Unknown) [[unlikely]]
            return checkChannel(position);
        return state == ChannelState::Needed;
    }

    [[nodiscard]] bool isChunkNeeded(const MCAPChunkIndex & chunk, const MCAPStatistics & statistics) const;

private:
    enum class ChannelState : UInt8
    {
        Unknown,
        Needed,
        NotNeeded,
    };

    const MCAPChannels & channels;
    /// Empty if all the topics are read.
    const String topic;
    const RequestedTypeCastSettings cast_settings;
    /// The part of the condition that needs only the columns of a channel, or null.
    std::shared_ptr<const ExpressionActions> channel_condition;
    /// By the position of a channel. Two threads can check one channel at once, they get the same result.
    mutable VectorWithMemoryTracking<std::atomic<ChannelState>> channel_states;

    /// Null if the condition does not limit `log_time`.
    std::shared_ptr<const KeyCondition> key_condition;
    DataTypes key_types;
    size_t log_time_key = 0;

    void initChannelCondition(const FormatFilterInfo & filter_info);
    void initKeyCondition(const Block & header, FormatFilterInfo & filter_info);

    NO_INLINE bool checkChannel(size_t position) const;
    [[nodiscard]] bool checkChannelCondition(size_t position) const;
    [[nodiscard]] bool canHaveNeededTimes(const MCAPChunkIndex & chunk) const;
};

}
