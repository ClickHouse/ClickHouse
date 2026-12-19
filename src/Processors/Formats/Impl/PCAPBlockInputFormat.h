#pragma once

#include <Core/BlockMissingValues.h>
#include <Formats/FormatSettings.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Formats/ISchemaReader.h>
#include <Processors/Formats/Impl/PCAPFileReader.h>

#include <atomic>
#include <optional>

namespace DB
{

/// Reads packet capture files (pcap and pcapng) and produces one row per packet with the decoded
/// header fields from the link layer to the transport layer. The container is read by
/// `PCAPFileReader` and the packets are dissected by `dissectPCAPPacket`. The format is a block
/// input format: it produces whole chunks.
class PCAPBlockInputFormat final : public IInputFormat
{
public:
    PCAPBlockInputFormat(ReadBuffer & in_, SharedHeader header_, const FormatSettings & format_settings_, size_t max_block_size_rows_);

    String getName() const override { return "PCAPBlockInputFormat"; }

    void resetParser() override;

    size_t getApproxBytesReadForChunk() const override { return approx_bytes_read_for_chunk; }
    const BlockMissingValues * getMissingValues() const override { return &block_missing_values; }
    void onCancel() noexcept override { is_stopped = 1; }

protected:
    Chunk read() override;

private:
    const FormatSettings format_settings;
    /// The row budget of the query; `0` means no limit besides `input_format_pcap_max_block_size`.
    const size_t max_block_size_rows;

    /// Created on the first `read`, over the input buffer that the format has at that time.
    std::optional<PCAPFileReader> reader;

    /// 1-based packet counter across the whole capture.
    size_t packet_number = 0;
    size_t approx_bytes_read_for_chunk = 0;
    /// The rows of the last chunk where a NULL was read into a non-Nullable column with `input_format_null_as_default`.
    BlockMissingValues block_missing_values;
    std::atomic<int> is_stopped{0};
};

class PCAPSchemaReader final : public ISchemaReader
{
public:
    explicit PCAPSchemaReader(ReadBuffer & in_);

    NamesAndTypesList readSchema() override;

    /// The schema is the fixed list of all the columns the format can produce, not the structure of
    /// the data: the parser reads only the requested subset of them by name and casts each one to the
    /// requested type, so the list says nothing about why a capture failed to parse.
    [[nodiscard]] bool schemaDescribesParsedData() const override { return false; }
};

}
