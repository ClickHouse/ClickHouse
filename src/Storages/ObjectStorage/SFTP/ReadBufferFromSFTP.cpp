#include <Storages/ObjectStorage/SFTP/ReadBufferFromSFTP.h>

#if USE_SSH

#include <Common/Exception.h>
#include <Common/Scheduler/ResourceGuard.h>
#include <Common/Throttler.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_SEEK_THROUGH_FILE;
    extern const int LOGICAL_ERROR;
    extern const int SEEK_POSITION_OUT_OF_BOUND;
}

ReadBufferFromSFTP::ReadBufferFromSFTP(
    SFTPClientPtr client_,
    const String & path_,
    const String & file_name_,
    const ReadSettings & read_settings_,
    bool use_external_buffer_,
    std::optional<size_t> file_size_)
    : ReadBufferFromFileBase(use_external_buffer_ ? 0 : read_settings_.remote_fs_settings.buffer_size, nullptr, 0)
    , file(client_->openFile(path_, file_size_))
    , file_name(file_name_)
    , read_settings(read_settings_)
    , use_external_buffer(use_external_buffer_)
{
}

bool ReadBufferFromSFTP::nextImpl()
{
    if (read_until_position)
    {
        if (*read_until_position == static_cast<size_t>(offset))
            return false;

        if (*read_until_position < static_cast<size_t>(offset))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Attempt to read beyond right offset ({} > {})", offset, static_cast<off_t>(*read_until_position) - 1);
    }

    /// In the external buffer mode it is the memory given by the caller with `set` before every read.
    char * const data = use_external_buffer ? internal_buffer.begin() : memory.data();
    size_t bytes_to_read = use_external_buffer ? internal_buffer.size() : memory.size();
    chassert(bytes_to_read);

    if (read_until_position)
        bytes_to_read = std::min(bytes_to_read, *read_until_position - static_cast<size_t>(offset));

    ResourceGuard rlock(ResourceGuard::Metrics::getIORead(), read_settings.io_scheduling.read_resource_link, bytes_to_read);
    const size_t bytes_read = file->readAt(data, bytes_to_read, static_cast<UInt64>(offset));
    rlock.unlock(bytes_read);

    if (!bytes_read)
        return false;

    offset += bytes_read;
    if (read_settings.remote_throttler)
        read_settings.remote_throttler->throttle(bytes_read);

    working_buffer = Buffer(data, data + bytes_read);
    return true;
}

off_t ReadBufferFromSFTP::seek(off_t offset_, int whence)
{
    if (whence != SEEK_SET)
        throw Exception(ErrorCodes::CANNOT_SEEK_THROUGH_FILE, "Only SEEK_SET mode is allowed.");

    if (offset_ < 0)
        throw Exception(ErrorCodes::SEEK_POSITION_OUT_OF_BOUND, "Seek position is out of bounds. Offset: {}", offset_);

    if (offset_ == getPosition())
        return offset_;

    if (!working_buffer.empty()
        && static_cast<size_t>(offset_) >= static_cast<size_t>(offset) - working_buffer.size()
        && offset_ < offset)
    {
        pos = working_buffer.end() - (offset - offset_);
        chassert(pos >= working_buffer.begin());
        chassert(pos < working_buffer.end());
        return getPosition();
    }

    resetWorkingBuffer();
    offset = offset_;
    return offset;
}

off_t ReadBufferFromSFTP::getPosition()
{
    return offset - available();
}

void ReadBufferFromSFTP::setReadUntilPosition(size_t position)
{
    if (read_until_position == position)
        return;

    read_until_position = position;

    /// The buffered bytes all lie within the new bound.
    if (static_cast<off_t>(position) >= offset)
        return;

    /// The bound is inside the buffered bytes. The bytes past it must not be handed out:
    /// a right-bounded read ends exactly at the bound.
    if (static_cast<off_t>(position) >= getPosition())
    {
        working_buffer.resize(working_buffer.size() - (offset - position));
        offset = position;
        return;
    }

    /// The bytes past the new bound have already been consumed, nothing of what is buffered is usable.
    offset = getPosition();
    resetWorkingBuffer();
}

void ReadBufferFromSFTP::setReadUntilEnd()
{
    read_until_position.reset();
}

std::optional<size_t> ReadBufferFromSFTP::tryGetFileSize()
{
    return file->tryGetSize();
}

size_t ReadBufferFromSFTP::readBigAt(char * to, size_t n, size_t range_begin, const std::function<bool(size_t)> & progress_callback) const
{
    ResourceGuard rlock(ResourceGuard::Metrics::getIORead(), read_settings.io_scheduling.read_resource_link, n);
    /// The callback is called between the batches of requests of a large read: the reader stops the read with it
    /// when the query is cancelled, instead of waiting for the whole range to be downloaded.
    const size_t bytes_read = file->readAt(to, n, range_begin, progress_callback);
    rlock.unlock(bytes_read);

    if (bytes_read && read_settings.remote_throttler)
        read_settings.remote_throttler->throttle(bytes_read);

    /// The progress of the last batch, which `readAt` does not report.
    if (bytes_read && progress_callback)
        progress_callback(bytes_read);

    return bytes_read;
}

}

#endif
