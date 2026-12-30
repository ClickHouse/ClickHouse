#pragma once

#include <Common/PODArray.h>
#include <IO/ByteRange.h>
#include <Processors/Formats/Impl/MCAPRecords.h>

#include <optional>

namespace DB
{

class ReadBuffer;
class SeekableReadBuffer;

/// Reads ranges of an MCAP file. The end of a file usually has its whole summary section, so it is read once and kept.
class MCAPFile
{
public:
    /// Returns nothing if the input does not support seek or its size is not known.
    static std::optional<MCAPFile> tryOpen(ReadBuffer & in);

    [[nodiscard]] UInt64 size() const { return file_size; }

    /// The bytes live until the next read.
    std::string_view read(ByteRange range);

    /// Returns the content of the record that takes the whole range.
    std::string_view readRecord(ByteRange range, MCAPOpcode opcode);

private:
    struct Part
    {
        UInt64 offset = 0;
        PaddedPODArray<char> bytes;

        [[nodiscard]] bool contains(ByteRange range) const { return range.offset >= offset && range.end() <= offset + bytes.size(); }
        [[nodiscard]] std::string_view get(ByteRange range) const { return {bytes.data() + (range.offset - offset), range.size}; }
    };

    SeekableReadBuffer & in;
    const UInt64 file_size;
    const bool can_read_at;
    Part tail;
    Part last_read;

    MCAPFile(SeekableReadBuffer & in_, UInt64 file_size_);

    Part readFromStorage(ByteRange range);
};

}
