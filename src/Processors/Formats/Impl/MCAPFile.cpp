#include <Processors/Formats/Impl/MCAPFile.h>

#include <Common/Exception.h>
#include <IO/SeekableReadBuffer.h>
#include <IO/WithFileSize.h>
#include <base/EnumReflection.h>

#include <algorithm>
#include <cstring>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int INCORRECT_DATA;
}

static constexpr UInt64 tail_size_limit = 256 * 1024;

std::optional<MCAPFile> MCAPFile::tryOpen(ReadBuffer & in)
{
    auto * seekable = dynamic_cast<SeekableReadBuffer *>(&in);
    const auto size = tryGetFileSizeFromReadBuffer(in);
    if (!seekable || !size || !seekable->checkIfActuallySeekable())
        return std::nullopt;
    return MCAPFile(*seekable, *size);
}

MCAPFile::MCAPFile(SeekableReadBuffer & in_, UInt64 file_size_)
    : in(in_)
    , file_size(file_size_)
    , can_read_at(in.supportsReadAt())
{
    const UInt64 tail_size = std::min(file_size, tail_size_limit);
    tail = readFromStorage({file_size - tail_size, tail_size});
}

std::string_view MCAPFile::read(ByteRange range)
{
    if (range.offset > file_size || range.size > file_size - range.offset)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Damaged MCAP file: it refers to {} bytes at {}, and it has only {} bytes", range.size, range.offset, file_size);

    if (tail.contains(range))
        return tail.get(range);
    if (!last_read.contains(range))
        last_read = readFromStorage(range);
    return last_read.get(range);
}

std::string_view MCAPFile::readRecord(ByteRange range, MCAPOpcode opcode)
{
    MCAPRecordFields record(read(range), "record");
    const MCAPRecordHeader header = record.readHeader();
    if (header.opcode != opcode || header.size != record.size())
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Damaged MCAP file: the {} bytes at {} are not a {} record", range.size, range.offset, opcode);
    return record.take(header.size);
}

void MCAPFile::readTo(char * to, ByteRange range, const std::function<bool(size_t)> & is_stopped) const
{
    if (tail.contains(range))
        memcpy(to, tail.get(range).data(), range.size);
    else
        readFromStorage(to, range, is_stopped);
}

void MCAPFile::rewind()
{
    in.setReadUntilEnd();
    in.seek(0, SEEK_SET);
}

MCAPFile::Part MCAPFile::readFromStorage(ByteRange range) const
{
    Part part;
    part.offset = range.offset;
    part.bytes.resize_exact(range.size);
    readFromStorage(part.bytes.data(), range, nullptr);
    return part;
}

void MCAPFile::readFromStorage(char * to, ByteRange range, const std::function<bool(size_t)> & is_stopped) const
{
    if (range.size == 0)
        return;

    size_t bytes_read = 0;
    if (can_read_at)
    {
        bytes_read = in.readBigAt(to, range.size, range.offset, is_stopped);
    }
    else
    {
        /// Seeking past an earlier `setReadUntilPosition` confuses some of the buffers.
        in.setReadUntilEnd();
        in.seek(range.offset, SEEK_SET);
        in.setReadUntilPosition(range.end());
        bytes_read = in.readBig(to, range.size);
    }
    const bool is_stopped_early = is_stopped && is_stopped(bytes_read);
    if (bytes_read != range.size && !is_stopped_early)
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
            "Unexpected end of the MCAP file: {} bytes are needed at {}, and it has {}", range.size, range.offset, bytes_read);
}

}
