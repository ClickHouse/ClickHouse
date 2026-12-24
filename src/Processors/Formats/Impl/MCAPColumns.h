#pragma once

#include <Core/NamesAndTypes.h>
#include <Processors/Formats/Impl/MCAPChannels.h>

#include <optional>

namespace DB
{

enum class MCAPColumn : UInt8
{
    Topic,
    LogTime,
    PublishTime,
    Sequence,
    Data,
    Message,
    MessageOmittedPaths,
    MessageEncoding,
    SchemaName,
    SchemaEncoding,
    SchemaData,
    ChannelId,
    SchemaId,
    ChannelMetadata,
};

/// The columns with their types in the order of `MCAPColumn`.
const NamesAndTypes & getMCAPColumns();
inline const NameAndTypePair & getMCAPColumn(MCAPColumn column)
{
    return getMCAPColumns()[static_cast<size_t>(column)];
}
std::optional<MCAPColumn> tryGetMCAPColumn(std::string_view name);

/// Whether the column is a property of a channel or of its schema, so all the messages of a channel have the same value.
bool isMCAPChannelColumn(MCAPColumn column);

/// Such a column with a row for each channel, from the position `begin` of the channels.
ColumnPtr createMCAPChannelColumn(MCAPColumn column, const MCAPChannels & channels, size_t begin);

}
