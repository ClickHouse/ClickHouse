#pragma once

#include <Processors/Formats/Impl/MCAPChunkReader.h>

namespace DB
{

class ReadBuffer;
struct FormatSettings;

/// Reads a file from start to end without its indexes.
class MCAPSequentialReader
{
public:
    MCAPSequentialReader(ReadBuffer & in_, const FormatSettings & format_settings);

    /// Replaces `records` with the next schemas, channels and messages. Returns false at the end of the file.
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
    /// Joins small records, otherwise a block would have only a few rows.
    const size_t min_size_to_read;
    MCAPChunkReader chunk_reader;
    Section section = Section::Magic;
    PaddedPODArray<char> buffer;

    /// Skips the records that are not needed. Returns false if the file is truncated.
    bool readRecord(PaddedPODArray<char> & records);
    /// Reads what is after the Footer record. Returns false if the file is truncated.
    bool readEnd();

    /// Returns fewer bytes at the end of the file. They live until the next read.
    std::string_view readBytes(UInt64 size);
};

}
