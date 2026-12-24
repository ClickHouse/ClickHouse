#pragma once

#include <Processors/Formats/Impl/MCAPChunkReader.h>

namespace DB
{

/// Reads an MCAP file from its start to its end, without its summary section and indexes.
class MCAPFileReader
{
public:
    /// With `allow_truncated_file_`, a file that ends before its Footer record ends at its last whole record outside of chunks.
    MCAPFileReader(ReadBuffer & in_, bool verify_checksums_, bool allow_truncated_file_);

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

    /// Holds a record that is not contiguous in the working buffer of `in`.
    PaddedPODArray<char> record_buffer;

    /// Appends the next record to `records` if it is one of those that `read` gives.
    void readRecord(PaddedPODArray<char> & records);
    void endTruncatedFile();
};

}
