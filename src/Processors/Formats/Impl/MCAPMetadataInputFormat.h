#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Core/BlockMissingValues.h>
#include <Formats/FormatSettings.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Formats/ISchemaReader.h>

namespace DB
{

enum MCAPMetadataColumn : size_t;

/// Returns one row with the metadata of an MCAP file.
class MCAPMetadataInputFormat final : public IInputFormat
{
public:
    MCAPMetadataInputFormat(ReadBuffer & in_, SharedHeader header_, const FormatSettings & format_settings_);

    String getName() const override { return "MCAPMetadataInputFormat"; }

    const BlockMissingValues * getMissingValues() const override { return &block_missing_values; }

private:
    Chunk read() override;

    const FormatSettings format_settings;
    VectorWithMemoryTracking<MCAPMetadataColumn> requested_columns;
    BlockMissingValues block_missing_values;
    bool done = false;
};

class MCAPMetadataSchemaReader final : public IExternalSchemaReader
{
public:
    NamesAndTypesList readSchema() override;
};

}
