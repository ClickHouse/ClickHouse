#include <Disks/IO/ReadBufferFromRemoteFSGather.h>
#include <Common/CurrentThread.h>

#include <Disks/IO/CachedOnDiskReadBufferFromFile.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Cached/CachedObjectStorage.h>
#include <Interpreters/FileCache/FileCache.h>
#include <IO/CachedInMemoryReadBufferFromFile.h>
#include <IO/ReadSettings.h>
#include <IO/SwapHelper.h>
#include <Interpreters/FilesystemCacheLog.h>
#include <Interpreters/ProcessList.h>
#include <Common/FailPoint.h>
#include <Common/logger_useful.h>

#include <cstdint>

using namespace DB;

namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_SEEK_THROUGH_FILE;
    extern const int LOGICAL_ERROR;

}

namespace FailPoints
{
    extern const char remote_fs_gather_pause_in_read[];
}

namespace
{

/// Diagnostic predicate for the bounds-corruption class of bug tracked in
/// `https://github.com/ClickHouse/ClickHouse/issues/104692`. Validates that
/// `inner` is fully contained in `outer` WITHOUT touching `Buffer::size` or
/// `begin + size` arithmetic on `inner`. If `inner` is corrupt (inverted, or
/// `begin`/`end` from different allocations), `Buffer::size` would be a huge
/// unsigned and `begin + size` would overflow before `chassert` ever reports
/// anything. Compare the four stored pointers as integer addresses instead.
void assertWorkingBufferContainedIn(BufferBase::Buffer inner, BufferBase::Buffer outer)
{
    auto inner_begin = reinterpret_cast<std::uintptr_t>(inner.begin());
    auto inner_end = reinterpret_cast<std::uintptr_t>(inner.end());
    auto outer_begin = reinterpret_cast<std::uintptr_t>(outer.begin());
    auto outer_end = reinterpret_cast<std::uintptr_t>(outer.end());
    chassert(inner_begin <= inner_end);
    chassert(inner_begin >= outer_begin);
    chassert(inner_end <= outer_end);
}

/// A 0-byte object adds no bytes to the file, and its key may be missing from the object storage:
/// an empty append could record such an object without uploading anything.
StoredObjects withoutEmptyObjects(StoredObjects objects)
{
    std::erase_if(objects, [](const StoredObject & object) { return object.bytes_size == 0; });
    return objects;
}

}

ReadBufferFromRemoteFSGather::ReadBufferFromRemoteFSGather(
    ReadBufferCreator && read_buffer_creator_,
    const StoredObjects & blobs_to_read_,
    size_t min_bytes_for_seek_,
    bool use_external_buffer_,
    size_t buffer_size,
    QueryStatusPtr query_status_)
    : ReadBufferFromFileBase(use_external_buffer_ ? 0 : buffer_size, nullptr, 0)
    , min_bytes_for_seek(min_bytes_for_seek_)
    , blobs_to_read(withoutEmptyObjects(blobs_to_read_))
    , read_buffer_creator(std::move(read_buffer_creator_))
    , query_id(CurrentThread::getQueryId())
    , query_status(std::move(query_status_))
    , use_external_buffer(use_external_buffer_)
    , log(getLogger("ReadBufferFromRemoteFSGather"))
{
    /// An object of an unknown size is only supported as the only object of a file, the same invariant
    /// `OffsetMap::build` enforces. The offsets of the objects that follow it cannot be computed, and
    /// the offsets of the objects before it cannot be translated either: every place that walks the
    /// objects (`initialize`, `isContentCached`) accumulates `bytes_size`, and `UnknownSize` is
    /// `UINT64_MAX`, so the sum wraps around and places the object at a garbage offset. In practice the
    /// only sources of an unknown size are an HTTP server that answers without `Content-Length` (a
    /// `web` disk, S3) and a failed `stat` on a local disk, and all of them produce single-object files.
    if (blobs_to_read.size() != 1)
    {
        for (size_t i = 0; i < blobs_to_read.size(); ++i)
        {
            if (blobs_to_read[i].bytes_size == StoredObject::UnknownSize)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "An object of an unknown size ({}) is only supported as the only object of a file, "
                    "but it is the object number {} out of {}",
                    blobs_to_read[i].remote_path, i + 1, blobs_to_read.size());
        }
    }

    if (!blobs_to_read.empty())
        current_object = blobs_to_read.front();
}

std::optional<size_t> ReadBufferFromRemoteFSGather::tryGetFileSize()
{
    for (const auto & object : blobs_to_read)
    {
        if (object.bytes_size == StoredObject::UnknownSize)
            return std::nullopt;
    }

    return getTotalSize(blobs_to_read);
}

SeekableReadBufferPtr ReadBufferFromRemoteFSGather::createImplementationBuffer(const StoredObject & object, size_t start_offset)
{
    current_object = object;
    auto buf = read_buffer_creator(/* restricted_seek */true, object);

    /// Pass the right bound also when it is exactly the end of the object. Without it the request is
    /// open-ended, and the underlying buffer (e.g. `ReadBufferFromS3`) can return the HTTP connection to
    /// the pool only after a read observes EOF. That never happens when the caller reads exactly the
    /// remaining bytes (`MergeTree` readers size the buffer to the mark range), so the connection stays
    /// occupied until the buffer is destroyed, and every new stream has to open a new connection.
    ///
    /// The end of an object bounds the position only if its size is known. The size is unknown when an
    /// HTTP server answers without `Content-Length`, which happens on a `web` disk and in S3. Such an
    /// object is the only object of its file - the constructor rejects any other layout, because the
    /// offsets of the other objects could not be computed - so the bound, which is inside the file, is
    /// inside the object as well, and it is forwarded unconditionally.
    bool pass_bound = read_until_position.has_value() && *read_until_position > start_offset;
    if (object.bytes_size != StoredObject::UnknownSize)
        pass_bound = pass_bound && *read_until_position <= start_offset + object.bytes_size;

    if (pass_bound)
        buf->setReadUntilPosition(*read_until_position - start_offset);

    passReadBounds(*buf, object, start_offset);
    return buf;
}

void ReadBufferFromRemoteFSGather::passReadBounds(SeekableReadBuffer & buf, const StoredObject & object, size_t start_offset) const
{
    if (!read_bounds)
        return;

    /// An object of unknown size is the only one of its file (see createImplementationBuffer).
    size_t object_end = object.bytes_size == StoredObject::UnknownSize ? read_bounds->second : start_offset + object.bytes_size;
    size_t left = std::max(read_bounds->first, start_offset);
    size_t right = std::min(read_bounds->second, object_end);
    if (left < right)
        buf.setReadBounds(left - start_offset, right - start_offset);
}

void ReadBufferFromRemoteFSGather::setReadBounds(size_t left, size_t right)
{
    read_bounds.emplace(left, right);
    if (!current_buf || current_buf_idx >= blobs_to_read.size())
        return;

    size_t start_offset = 0;
    for (size_t i = 0; i != current_buf_idx; ++i)
        start_offset += blobs_to_read[i].bytes_size;
    passReadBounds(*current_buf, blobs_to_read[current_buf_idx], start_offset);
}

void ReadBufferFromRemoteFSGather::initialize()
{
    if (blobs_to_read.empty())
        return;

    /// One clickhouse file can be split into multiple files in remote fs.
    size_t start_offset = 0;
    for (size_t i = 0; i < blobs_to_read.size(); ++i)
    {
        const auto & object = blobs_to_read[i];

        if (start_offset + object.bytes_size > file_offset_of_buffer_end)
        {
            LOG_TEST(log, "Reading from file: {} ({})", object.remote_path, object.local_path);

            /// Do not create a new buffer if we already have what we need.
            if (!current_buf || current_buf_idx != i)
            {
                current_buf_idx = i;
                current_buf = createImplementationBuffer(object, start_offset);
            }

            current_buf->seek(file_offset_of_buffer_end - start_offset, SEEK_SET);
            return;
        }

        start_offset += object.bytes_size;
    }
    current_buf_idx = blobs_to_read.size();
    current_buf = nullptr;
}

bool ReadBufferFromRemoteFSGather::nextImpl()
{
    /// The requested range can be empty, e.g. a `seek` to the boundary between two objects followed by
    /// `setReadUntilPosition` to the same offset - including the very start of the file, which is why
    /// the bound is an `std::optional` rather than a `0` sentinel. `initialize` picks the object that
    /// starts exactly there, and reading from it would return data past the right bound.
    /// `moveToNextBuffer` already stops on the same condition.
    if (read_until_position && file_offset_of_buffer_end >= *read_until_position)
        return false;

    /// Find first available buffer that fits to given offset.
    if (!current_buf)
        initialize();

    if (!current_buf)
        return false;

    if (readImpl())
        return true;

    if (!moveToNextBuffer())
        return false;

    return readImpl();
}

bool ReadBufferFromRemoteFSGather::moveToNextBuffer()
{
    /// If there is no available buffers - nothing to read.
    if (current_buf_idx + 1 >= blobs_to_read.size() || (read_until_position && file_offset_of_buffer_end >= *read_until_position))
        return false;

    ++current_buf_idx;

    const auto & object = blobs_to_read[current_buf_idx];
    LOG_TEST(log, "Reading from next file: {} ({})", object.remote_path, object.local_path);
    current_buf = createImplementationBuffer(object, file_offset_of_buffer_end);

    return true;
}

bool ReadBufferFromRemoteFSGather::readImpl()
{
    /// Nothing below this frame is interruptible, and one fill can take minutes on object
    /// storage under fault injection. Throw before the fill, while the buffer is untouched.
    if (query_status)
    {
        FailPointInjection::pauseFailPoint(FailPoints::remote_fs_gather_pause_in_read);
        query_status->throwIfKilled();
    }

    /// The reader adopts the filled bytes as its `internal_buffer` and the swap hands that back;
    /// lend the whole own buffer every time.
    if (!use_external_buffer)
        setPaddedInternalBuffer(memory, 0, memory.size());

    SwapHelper swap(*this, *current_buf);

    bool result = current_buf->next();
    if (result)
    {
        file_offset_of_buffer_end += current_buf->available();
        nextimpl_working_buffer_offset = current_buf->offset();

        chassert(current_buf->available());
        chassert(
            blobs_to_read.size() != 1
            || file_offset_of_buffer_end == current_buf->getFileOffsetOfBufferEnd(),
            fmt::format(
                "offset: {}, buf offset: {}, available: {}, nextimpl offset: {}",
                file_offset_of_buffer_end, current_buf->getFileOffsetOfBufferEnd(),
                current_buf->available(), nextimpl_working_buffer_offset));

        /// While the `SwapHelper` is in scope our external buffer lives on
        /// `current_buf->internalBuffer`, not on `this->internal_buffer`.
        /// The asserts must run on the same side of the swap as the working
        /// buffer they validate.
        if (use_external_buffer)
            assertWorkingBufferContainedIn(current_buf->buffer(), current_buf->internalBuffer());
    }

    return result;
}

void ReadBufferFromRemoteFSGather::setReadUntilPosition(size_t position)
{
    if (position == read_until_position)
        return;

    if (!use_external_buffer && position < file_offset_of_buffer_end)
    {
        /// file has been read beyond new read until position already
        if (available() >= file_offset_of_buffer_end - position)
        {
            /// new read until position is after the current position in the working buffer
            working_buffer.resize(working_buffer.size() - (file_offset_of_buffer_end - position));
            file_offset_of_buffer_end = position;
            pos = std::min(pos, working_buffer.end());
        }
        else
        {
            /// new read until position is before the current position in the working buffer
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Attempt to set read until position before already read data ({} < {})",
                position,
                getPosition());
        }
    }

    reset();
    read_until_position = position;
}

void ReadBufferFromRemoteFSGather::reset()
{
    current_object = StoredObject();
    current_buf_idx = {};
    current_buf.reset();
}

off_t ReadBufferFromRemoteFSGather::seek(off_t offset, int whence)
{
    if (offset == getPosition() && whence == SEEK_SET)
        return offset;

    if (whence != SEEK_SET)
        throw Exception(ErrorCodes::CANNOT_SEEK_THROUGH_FILE, "Only SEEK_SET mode is allowed.");

    if (offset < 0)
        throw Exception(ErrorCodes::CANNOT_SEEK_THROUGH_FILE, "Seek position is out of bound: {}", offset);

    if (use_external_buffer)
    {
        /// In case use_external_buffer == true, the buffer manages seeks itself.
        reset();
    }
    else
    {
        if (!working_buffer.empty()
            && static_cast<size_t>(offset) >= file_offset_of_buffer_end - working_buffer.size()
            && static_cast<size_t>(offset) < file_offset_of_buffer_end)
        {
            pos = working_buffer.end() - (file_offset_of_buffer_end - offset);
            chassert(pos >= working_buffer.begin());
            chassert(pos < working_buffer.end());

            return getPosition();
        }

        off_t position = getPosition();
        if (current_buf && offset > position)
        {
            size_t diff = offset - position;
            if (diff < min_bytes_for_seek)
            {
                ignore(diff);
                return offset;
            }
        }

        resetWorkingBuffer();
        reset();
    }

    file_offset_of_buffer_end = offset;
    return file_offset_of_buffer_end;
}

bool ReadBufferFromRemoteFSGather::isSeekCheap()
{
    return !current_buf || current_buf->isSeekCheap();
}

bool ReadBufferFromRemoteFSGather::isContentCached(size_t offset, size_t size)
{
    if (!current_buf)
        initialize();

    if (current_buf)
    {
        /// offset should be adjusted the same way as we do it in initialize()
        for (size_t i = 0; i < blobs_to_read.size(); ++i)
        {
            const auto & blob = blobs_to_read[i];
            if (i == current_buf_idx)
            {
                if (offset + size <= blob.bytes_size)
                    return current_buf->isContentCached(offset, size);
                return false;
            }
            if (offset < blob.bytes_size)
                return false;
            offset -= blob.bytes_size;
        }
    }

    return false;
}

bool ReadBufferFromRemoteFSGather::canReadWithoutParking(size_t size)
{
    if (!current_buf)
        initialize();

    /// A read that ends an object can go on to the next one, and that is a new request.
    return current_buf && current_buf_idx + 1 == blobs_to_read.size() && current_buf->canReadWithoutParking(size);
}

bool ReadBufferFromRemoteFSGather::supportsReadAt()
{
    if (blobs_to_read.size() != 1)
        return false;

    if (!current_buf)
        initialize();

    /// initialize leaves current_buf empty if the blob is empty or the current offset is at the
    /// end of the file.
    return current_buf && current_buf->supportsReadAt();
}

size_t ReadBufferFromRemoteFSGather::readBigAt(char * to, size_t n, size_t range_begin, const std::function<bool(size_t)> & progress_callback) const
{
    if (blobs_to_read.size() != 1 || !current_buf)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "readBigAt called without a supportsReadAt check");

    /// With a single blob, offsets in the file coincide with offsets in the blob.
    return current_buf->readBigAt(to, n, range_begin, progress_callback);
}
}
