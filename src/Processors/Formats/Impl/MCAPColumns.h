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

/// Such a column with a row for each of the channels in `positions`.
ColumnPtr createMCAPChannelColumn(MCAPColumn column, const MCAPChannels & channels, std::span<const UInt32> positions);

/// How a column is converted to the type that a query requests. `format_settings` has to outlive the result.
RequestedTypeCastSettings getMCAPCastSettings(const FormatSettings & format_settings);

}
