#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <IO/AsynchronousReader.h>
#include <IO/ReadBufferFromFile.h>

namespace Poco { class Logger; }

namespace DB
{
class FilesystemCacheLog;
class QueryStatus;
using QueryStatusPtr = std::shared_ptr<QueryStatus>;

/**
 * Remote disk might need to split one clickhouse file into multiple files in remote fs.
 * This class works like a proxy to allow transition from one file into multiple.
 */
class ReadBufferFromRemoteFSGather final : public ReadBufferFromFileBase
{
friend class ReadIndirectBufferFromRemoteFS;

public:
    using ReadBufferCreator = std::function<std::unique_ptr<ReadBufferFromFileBase>(bool restricted_seek, const StoredObject & object)>;

    ReadBufferFromRemoteFSGather(
        ReadBufferCreator && read_buffer_creator_,
        const StoredObjects & blobs_to_read_,
        size_t min_bytes_for_seek_,
        bool use_external_buffer_,
        size_t buffer_size,
        QueryStatusPtr query_status_);

    String getFileName() const override { return current_object.remote_path; }

    String getInfoForLog() override { return current_buf ? current_buf->getInfoForLog() : ""; }

    void setReadUntilPosition(size_t position) override;

    void setReadUntilEnd() override { setReadUntilPosition(getFileSize()); }

    void setReadBounds(size_t left, size_t right) override;

    std::optional<size_t> tryGetFileSize() override;

    size_t getFileOffsetOfBufferEnd() const override { return file_offset_of_buffer_end; }

    off_t seek(off_t offset, int whence) override;

    off_t getPosition() override { return static_cast<off_t>(file_offset_of_buffer_end) - static_cast<off_t>(available()); }

    bool isSeekCheap() override;

    bool isContentCached(size_t offset, size_t size) override;

    bool canReadWithoutParking(size_t size) override;

    /// Positioned reads are supported only for single-blob files; that's always the case on
    /// "plain" object storage disks, while e.g. a file written with WriteMode::Append on an "s3"
    /// disk consists of multiple blobs.
    bool supportsReadAt() override;

    size_t readBigAt(char * to, size_t n, size_t range_begin, const std::function<bool(size_t)> & progress_callback) const override;

private:
    SeekableReadBufferPtr createImplementationBuffer(const StoredObject & object, size_t start_offset);

    /// Gives an object's buffer the part of the read bounds within the object, in the object's offsets.
    void passReadBounds(SeekableReadBuffer & buf, const StoredObject & object, size_t start_offset) const;

    bool nextImpl() override;

    void initialize();

    bool readImpl();

    bool moveToNextBuffer();

    void reset();

    const size_t min_bytes_for_seek;
    const StoredObjects blobs_to_read;
    const ReadBufferCreator read_buffer_creator;
    const String query_id;
    /// Null unless `interruptible_reads` was set: resolved by the caller, never here,
    /// because a gather can be constructed on a pool worker with no query context.
    const QueryStatusPtr query_status;
    const bool use_external_buffer;

    /// `std::nullopt` means "no right bound". A plain `0` sentinel could not tell an unbounded read
    /// apart from an empty range at the start of the file.
    std::optional<size_t> read_until_position;
    /// [left, right) in the offsets of the file.
    std::optional<std::pair<size_t, size_t>> read_bounds;
    size_t file_offset_of_buffer_end = 0;

    StoredObject current_object;
    size_t current_buf_idx = 0;
    SeekableReadBufferPtr current_buf;

    LoggerPtr log;
};
}
