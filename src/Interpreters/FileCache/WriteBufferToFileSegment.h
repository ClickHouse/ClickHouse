#pragma once

#include <IO/WriteBufferFromFileDecorator.h>
#include <Interpreters/FileCache/FileSegment.h>
#include <IO/IReadableWriteBuffer.h>
#include <Disks/IO/CachedOnDiskWriteBufferFromFile.h>
#include <Common/LoggingFormatStringHelpers.h>

#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

class FileSegment;

/// Whether an `errno` value means that the filesystem has no room for the data: it is full, or a quota is used up.
bool isNoSpaceLeftOnDevice(int err);

class WriteBufferToFileSegment : public WriteBufferFromFileBase, public IReadableWriteBuffer, public IFilesystemCacheWriteBuffer
{
public:
    explicit WriteBufferToFileSegment(FileSegment * file_segment_, size_t buffer_size = DBMS_DEFAULT_BUFFER_SIZE);
    explicit WriteBufferToFileSegment(FileSegmentsHolderPtr segment_holder_, size_t buffer_size = DBMS_DEFAULT_BUFFER_SIZE);

    void nextImpl() override;

    /// Reserves `size` bytes of the segment ahead of the writes, which then take their space from the reservation
    /// instead of reserving it. Returns false on a refusal, after which the segment is not to be written.
    static bool reserveAhead(FileSegment & file_segment, size_t size, FileCacheReserveStat & reserve_stat, std::string & failure_reason);

    std::string getFileName() const override { return file_segment->getPath(); }

    void sync() override;

    WriteBuffer & getImpl() override { return *this; }

    bool cachingStopped() const override { return false; }
    const FileSegmentsHolder * getFileSegments() const override { return segment_holder.get(); }
    void jumpToPosition(size_t) override { throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method jumpToPosition is not implemented for WriteBufferToFileSegment"); }
    /// Do nothing as file segments must be removed after query
    /// and not used anymore in case of loss of connection.
    void setFileFinishedForDistributedCache() override {}

protected:
    void finalizeImpl() override;

    struct NoSpace
    {
        PreformattedMessage reason;
        /// The bytes at the beginning of the buffer that were written to the file segment.
        size_t written_bytes = 0;
    };

    /// Writes the data of the buffer to the file segment. If the cache has no space for the data,
    /// writes nothing and returns the reason: the file segment then keeps what was written to it
    /// before and takes no more writes, and the data is still in the buffer.
    /// With `stop_on_no_space_left_on_device`, the same happens when the filesystem of the cache has no space
    /// for the data, except that the file segment keeps the part of the data that was written before the error.
    std::optional<NoSpace> tryWriteToFileSegment(bool stop_on_no_space_left_on_device = false);

private:

    std::unique_ptr<ReadBuffer> getReadBufferImpl() override;

    /// Reference to the file segment in segment_holder if owned by this WriteBufferToFileSegment
    /// or to the external file segment passed to the constructor
    FileSegment * file_segment;

    /// Empty if file_segment is not owned by this WriteBufferToFileSegment
    FileSegmentsHolderPtr segment_holder;

    const size_t reserve_space_lock_wait_timeout_milliseconds;
    FileCacheReserveAhead reserve_ahead;
    size_t written_bytes = 0;
};


}
