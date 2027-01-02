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

/// Tells which channels and chunks a query needs. Thread-safe.
class MCAPFilter
{
public:
    /// `filter_info` can be null. `channels` and `format_settings` have to outlive the filter.
    MCAPFilter(const Block & header, const MCAPChannels & channels_, const FormatSettings & format_settings, FormatFilterInfo * filter_info);

    /// Only for a channel with messages, because the condition can throw for the others.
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
    const String topic;
    const RequestedTypeCastSettings cast_settings;
    /// The part of the condition on the channel columns, or null.
    std::shared_ptr<const ExpressionActions> channel_condition;
    /// By channel. A race only repeats the same check.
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
