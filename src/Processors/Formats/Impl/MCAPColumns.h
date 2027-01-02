#pragma once

#include <Core/NamesAndTypes.h>
#include <Formats/castColumnToRequestedType.h>
#include <Processors/Formats/Impl/MCAPChannels.h>

#include <optional>
#include <span>

namespace DB
{

enum class MCAPColumn : UInt8
{
    Topic,
    LogTime,
    PublishTime,
    Sequence,
    Message,
    MessageEncoding,
    SchemaName,
    ChannelId,
    /// A virtual column.
    Data,
};

/// In the order of `MCAPColumn`.
const NamesAndTypes & getMCAPColumns();
inline const NameAndTypePair & getMCAPColumn(MCAPColumn column)
{
    return getMCAPColumns()[static_cast<size_t>(column)];
}
std::optional<MCAPColumn> tryGetMCAPColumn(std::string_view name);

/// Whether the value is the same for all messages of a channel.
bool isMCAPChannelColumn(MCAPColumn column);

ColumnPtr createMCAPChannelColumn(MCAPColumn column, const MCAPChannels & channels, std::span<const UInt32> positions);

/// `format_settings` has to outlive the result.
RequestedTypeCastSettings getMCAPCastSettings(const FormatSettings & format_settings);

/// The memory that even an empty value takes.
size_t getMinBytesOfValue(const DataTypePtr & type);

}
