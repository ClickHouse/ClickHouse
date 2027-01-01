#pragma once

#include <Processors/Formats/Impl/MCAPChunkReader.h>

namespace DB
{

class ReadBuffer;
struct FormatSettings;

/// Reads an MCAP file from its start to its end, without its summary section and indexes.
class MCAPSequentialReader
{
public:
    MCAPSequentialReader(ReadBuffer & in_, const FormatSettings & format_settings);

    /// Replaces `records` with the next schemas, channels and messages, also the ones from chunks. Returns false at the end of the file.
    bool read(PaddedPODArray<char> & records);

private:
    enum class Section : UInt8
    {
        Magic,
        Data,
        Summary,
        End,
    };

    ReadBuffer & in;
    const bool allow_truncated_file;
    /// Small chunks and records are read together, so that a block has more than a few rows.
    const size_t min_size_to_read;
    MCAPChunkReader chunk_reader;
    Section section = Section::Magic;
    PaddedPODArray<char> buffer;

    /// Appends the next record to `records` if it is one of those that `read` gives. Returns false if the file is truncated.
    bool readRecord(PaddedPODArray<char> & records);
    /// Reads what is after the Footer record. Returns false if the file is truncated.
    bool readEnd();

    /// Returns fewer bytes if the file ends. They live until the next read, in place or in `buffer`.
    std::string_view readBytes(UInt64 size);
};

}
