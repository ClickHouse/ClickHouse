#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Formats/FormatSettings.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Formats/ISchemaReader.h>

namespace DB
{

/// Produces one row with the metadata of an MCAP file, read from its end without the messages.
class MCAPMetadataInputFormat final : public IInputFormat
{
public:
    MCAPMetadataInputFormat(ReadBuffer & in_, SharedHeader header_, const FormatSettings & format_settings_);

    String getName() const override { return "MCAPMetadataInputFormat"; }

private:
    Chunk read() override;

    const FormatSettings format_settings;
    /// The MCAPMetadata column of each column of the header.
    VectorWithMemoryTracking<size_t> column_indexes;
    bool done = false;
};

class MCAPMetadataSchemaReader final : public ISchemaReader
{
public:
    explicit MCAPMetadataSchemaReader(ReadBuffer & in_);

    NamesAndTypesList readSchema() override;
};

}
