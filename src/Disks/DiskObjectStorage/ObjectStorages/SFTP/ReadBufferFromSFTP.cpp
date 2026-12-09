#include <Disks/DiskObjectStorage/ObjectStorages/SFTP/ReadBufferFromSFTP.h>

#if USE_SSH

#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <base/arithmeticOverflow.h>


namespace ProfileEvents
{
    extern const Event Seek;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
}

ReadBufferFromSFTP::ReadBufferFromSFTP(
    SFTPSessionPoolPtr session_pool_,
    const String & path_,
    size_t buf_size,
    bool use_external_buffer_,
    std::optional<size_t> file_size_,
    ThrottlerPtr throttler_)
    : ReadBufferFromFileBase(use_external_buffer_ ? 0 : buf_size, nullptr, 0, file_size_)
    , session_pool(std::move(session_pool_))
    , path(path_)
    , use_external_buffer(use_external_buffer_)
    , throttler(std::move(throttler_))
{
}

ReadBufferFromSFTP::~ReadBufferFromSFTP() = default;

void ReadBufferFromSFTP::openIfNeeded()
{
    if (!file)
    {
        file = std::make_unique<SFTPFile>(session_pool->get(), path);
        file_offset = 0;
    }
}

bool ReadBufferFromSFTP::nextImpl()
{
    openIfNeeded();

    if (file_offset != file_offset_of_buffer_end)
    {
        file->seek(file_offset_of_buffer_end);
        file_offset = file_offset_of_buffer_end;
    }

    size_t bytes_read = file->read(internal_buffer.begin(), internal_buffer.size());
    file_offset += bytes_read;

    if (bytes_read == 0)
        return false;

    if (throttler)
        throttler->throttle(bytes_read);

    working_buffer = Buffer(internal_buffer.begin(), internal_buffer.begin() + bytes_read);
    file_offset_of_buffer_end += bytes_read;
    return true;
}

off_t ReadBufferFromSFTP::seek(off_t offset, int whence)
{
    size_t new_pos = 0;
    if (whence == SEEK_SET)
    {
        if (offset < 0)
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Seek position is out of bound: {}", offset);
        new_pos = static_cast<size_t>(offset);
    }
    else if (whence == SEEK_CUR)
    {
        off_t target = 0;
        if (common::addOverflow(getPosition(), offset, target) || target < 0)
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Seek position is out of bound: {} {:+}", getPosition(), offset);
        new_pos = static_cast<size_t>(target);
    }
    else
    {
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "ReadBufferFromSFTP::seek expects SEEK_SET or SEEK_CUR as whence");
    }

    /// The position is inside the buffer.
    if (!use_external_buffer
        && file_offset_of_buffer_end - working_buffer.size() <= new_pos
        && new_pos <= file_offset_of_buffer_end)
    {
        pos = working_buffer.end() - file_offset_of_buffer_end + new_pos;
        chassert(pos >= working_buffer.begin());
        chassert(pos <= working_buffer.end());
        return new_pos;
    }

    ProfileEvents::increment(ProfileEvents::Seek);
    resetWorkingBuffer();
    /// The actual seek is done on the next read.
    file_offset_of_buffer_end = new_pos;
    return new_pos;
}

std::optional<size_t> ReadBufferFromSFTP::tryGetFileSize()
{
    if (!file_size)
    {
        openIfNeeded();
        file_size = file->tryGetSize();
    }
    return file_size;
}

off_t ReadBufferFromSFTP::getPosition()
{
    return file_offset_of_buffer_end - available();
}

}

#endif
