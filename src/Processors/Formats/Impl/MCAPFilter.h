#pragma once

#include <DataTypes/IDataType_fwd.h>
#include <Formats/castColumnToRequestedType.h>
#include <Processors/Formats/Impl/MCAPChannels.h>
#include <Processors/Formats/Impl/MCAPSummary.h>

#include <memory>

namespace DB
{

class Block;
class ExpressionActions;
class KeyCondition;
struct FormatFilterInfo;

/// Finds the channels and the chunks that cannot have rows for the query. It uses the setting `input_format_mcap_topic` and
/// the parts of the condition on the columns of a channel and on `log_time`.
class MCAPFilter
{
public:
    /// `filter_info` can be null. `format_settings` has to outlive the filter.
    MCAPFilter(const Block & header, const FormatSettings & format_settings, FormatFilterInfo * filter_info);

    /// Checks the channels that `channels` got since the last call.
    void update(const MCAPChannels & channels)
    {
        if (allowed_channels.size() != channels.size())
            checkNewChannels(channels);
    }

    [[nodiscard]] bool isChannelAllowed(size_t position) const { return allowed_channels[position]; }
    [[nodiscard]] bool isChunkNeeded(const MCAPChunkIndex & chunk, const MCAPChannels & channels) const;

private:
    /// Empty if all the topics are read.
    const String topic;
    const RequestedTypeCastSettings cast_settings;
    /// The part of the condition that needs only the columns of a channel and cannot throw. It is null if there is no such part.
    std::shared_ptr<const ExpressionActions> channel_condition;
    /// For each channel, whether its messages can be in the result.
    VectorWithMemoryTracking<UInt8> allowed_channels;

    /// Null if the condition does not limit `log_time`.
    std::shared_ptr<const KeyCondition> key_condition;
    DataTypes key_types;
    size_t log_time_key = 0;

    void initChannelCondition(const FormatFilterInfo & filter_info);
    void initKeyCondition(const Block & header, FormatFilterInfo & filter_info);
    void checkNewChannels(const MCAPChannels & channels);
};

}
