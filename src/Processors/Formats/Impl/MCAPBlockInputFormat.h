#pragma once

#include <Formats/FormatSettings.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Formats/ISchemaReader.h>
#include <Processors/Formats/Impl/MCAPFileReader.h>

#include <optional>

namespace DB
{

/// Produces one row per message of an MCAP file, with the properties of its channel and schema. Messages are not decoded.
class MCAPBlockInputFormat final : public IInputFormat
{
public:
    MCAPBlockInputFormat(ReadBuffer & in_, SharedHeader header_, const FormatSettings & format_settings_, size_t max_block_size_rows_);

    String getName() const override { return "MCAPBlockInputFormat"; }

    size_t getApproxBytesReadForChunk() const override { return approx_bytes_read_for_chunk; }

protected:
    Chunk read() override;

private:
    const FormatSettings format_settings;
    const size_t max_block_size_rows;

    /// The MCAP column of each column of the header.
    VectorWithMemoryTracking<size_t> column_indexes;

    std::optional<MCAPFileReader> reader;

    /// The position in the current block of each channel and schema of `reader`, `not_in_block` before its first row.
    VectorWithMemoryTracking<UInt32> channel_positions;
    VectorWithMemoryTracking<UInt32> schema_positions;

    size_t data_bytes_of_previous_block = 0;
    size_t approx_bytes_read_for_chunk = 0;
};

class MCAPSchemaReader final : public ISchemaReader
{
public:
    explicit MCAPSchemaReader(ReadBuffer & in_);

    NamesAndTypesList readSchema() override;
};

}
