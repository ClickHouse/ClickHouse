#pragma once

#include <Processors/Formats/Impl/MCAPChunkReader.h>

namespace DB
{

class ReadBuffer;

/// Reads an MCAP file from its start to its end, without its summary section and indexes.
class MCAPSequentialReader
{
public:
    /// With `allow_truncated_file_`, a truncated file ends at its last whole record outside of chunks.
    MCAPSequentialReader(ReadBuffer & in_, bool verify_checksums_, bool allow_truncated_file_);

    /// Replaces `records` with the next records of the data section that define schemas and channels and that have messages.
    /// The chunks are decompressed. Returns false at the end of the file.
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
