#include <Disks/IO/ReadBufferFromHTTPFileBase.h>
#include <IO/ReadWriteBufferFromHTTP.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int CANNOT_SEEK_THROUGH_FILE;
    extern const int SEEK_POSITION_OUT_OF_BOUND;
    extern const int LOGICAL_ERROR;
}

ReadBufferFromHTTPFileBase::ReadBufferFromHTTPFileBase(
    std::optional<size_t> file_size_, const ReadSettings & settings_, bool use_external_buffer_, std::optional<size_t> read_until_position_)
    : ReadBufferFromFileBase(0, nullptr, 0, file_size_)
    , read_settings(settings_)
    , use_external_buffer(use_external_buffer_)
    , read_until_position(read_until_position_)
    , impl(nullptr)
{
}

ReadBufferFromHTTPFileBase::~ReadBufferFromHTTPFileBase() = default;

bool ReadBufferFromHTTPFileBase::startReading(std::unique_ptr<ReadWriteBufferFromHTTP> reader, bool require_exact_range)
{
    if (file_size)
        reader->setExpectedRangeObjectSize(*file_size, require_exact_range);
    if (const auto offset = getFileOffsetOfBufferEnd())
        reader->seek(offset, SEEK_SET);
    if (read_until_position)
        reader->setReadUntilPosition(*read_until_position);

    const bool result = readNext(*reader);
    impl = std::move(reader);
    return result;
}

bool ReadBufferFromHTTPFileBase::nextImpl()
{
    if (read_until_position && getFileOffsetOfBufferEnd() >= *read_until_position)
        return false;
    if (use_external_buffer && internal_buffer.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "External buffer is not set before reading an HTTP file");

    return impl ? readNext(*impl) : openAndReadFirstBlock();
}

bool ReadBufferFromHTTPFileBase::readNext(ReadWriteBufferFromHTTP & reader)
{
    const auto offset = getFileOffsetOfBufferEnd();
    const auto remaining = read_until_position ? *read_until_position - offset : std::numeric_limits<size_t>::max();
    if (use_external_buffer)
        reader.set(internal_buffer.begin(), std::min(internal_buffer.size(), remaining));
    else
        reader.position() = reader.buffer().end();

    if (!reader.next())
        return false;

    /// A server may ignore a range starting at zero and return the entire file.
    const size_t size = std::min(reader.available(), remaining);
    working_buffer = reader.buffer().subrange(reader.position(), reader.position() + size);
    end_offset.store(offset + size, std::memory_order_relaxed);
    return true;
}

void ReadBufferFromHTTPFileBase::restartAt(size_t position)
{
    /// The working buffer may belong to the HTTP response we are dropping.
    pos = internal_buffer.begin();
    working_buffer = Buffer(pos, pos);
    impl.reset();
    end_offset.store(position, std::memory_order_relaxed);
}

void ReadBufferFromHTTPFileBase::setReadUntilPosition(size_t position)
{
    if (read_until_position != position)
    {
        restartAt(getPosition());
        read_until_position = position;
    }
}

void ReadBufferFromHTTPFileBase::setReadUntilEnd()
{
    if (read_until_position)
    {
        restartAt(getPosition());
        read_until_position.reset();
    }
}

off_t ReadBufferFromHTTPFileBase::seek(off_t off, int whence)
{
    if (whence != SEEK_SET)
        throw Exception(ErrorCodes::CANNOT_SEEK_THROUGH_FILE, "Only SEEK_SET mode is allowed");
    if (off < 0)
        throw Exception(ErrorCodes::SEEK_POSITION_OUT_OF_BOUND, "Seek position is out of bounds. Offset: {}", off);

    const auto target = static_cast<size_t>(off);
    const auto end = getFileOffsetOfBufferEnd();
    if (target == end)
        pos = working_buffer.end();
    else if (!use_external_buffer && target < end && end - target <= working_buffer.size())
        pos = working_buffer.end() - (end - target);
    else if (!use_external_buffer && impl && target > end && (!read_until_position || target <= *read_until_position)
             && target - getPosition() < read_settings.remote_fs_settings.min_bytes_for_seek)
        ignore(target - getPosition());
    else
        restartAt(target);
    return off;
}

off_t ReadBufferFromHTTPFileBase::getPosition()
{
    return getFileOffsetOfBufferEnd() - available();
}

}
