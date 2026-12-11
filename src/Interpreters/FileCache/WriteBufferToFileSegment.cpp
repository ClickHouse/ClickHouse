#include <Interpreters/FileCache/WriteBufferToFileSegment.h>
#include <Interpreters/FileCache/FileSegment.h>
#include <Interpreters/FileCache/FileCache.h>
#include <Interpreters/Context.h>
#include <IO/SwapHelper.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadBufferFromEmptyFile.h>

#include <base/scope_guard.h>

#include <Common/CurrentThread.h>
#include <Common/ErrnoException.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>

#include <Core/Settings.h>

#include <cerrno>

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 temporary_data_in_cache_reserve_space_wait_lock_timeout_milliseconds;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_ENOUGH_SPACE;
}

namespace
{
    size_t getCacheLockWaitTimeout()
    {
        auto query_context = CurrentThread::tryGetQueryContext();
        if (query_context)
            return query_context->getSettingsRef()[Setting::temporary_data_in_cache_reserve_space_wait_lock_timeout_milliseconds];

        return Context::getGlobalContextInstance()
            ->getSettingsRef()[Setting::temporary_data_in_cache_reserve_space_wait_lock_timeout_milliseconds];
    }
}

bool isNoSpaceLeftOnDevice(int err)
{
#if defined(EDQUOT)
    /// A disk quota. The `errno` of the Windows CRT has no notion of one.
    if (err == EDQUOT)
        return true;
#endif
    return err == ENOSPC;
}

WriteBufferToFileSegment::WriteBufferToFileSegment(FileSegment * file_segment_, size_t buffer_size)
    : WriteBufferFromFileBase(buffer_size, nullptr, 0)
    , file_segment(file_segment_)
    , reserve_space_lock_wait_timeout_milliseconds(getCacheLockWaitTimeout())
{
}

WriteBufferToFileSegment::WriteBufferToFileSegment(FileSegmentsHolderPtr segment_holder_, size_t buffer_size)
    : WriteBufferFromFileBase(buffer_size, nullptr, 0)
    , file_segment(&segment_holder_->front())
    , segment_holder(std::move(segment_holder_))
    , reserve_space_lock_wait_timeout_milliseconds(getCacheLockWaitTimeout())
{
    if (segment_holder->size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "WriteBufferToFileSegment can be created only from single segment");
}

/// If it throws an exception, the file segment will be incomplete, so you should not use it in the future.
void WriteBufferToFileSegment::nextImpl()
{
    if (auto no_space = tryWriteToFileSegment())
        throw Exception(std::move(no_space->reason), ErrorCodes::NOT_ENOUGH_SPACE);
}

std::optional<WriteBufferToFileSegment::NoSpace> WriteBufferToFileSegment::tryWriteToFileSegment(bool stop_on_no_space_left_on_device)
{
    auto downloader [[maybe_unused]] = file_segment->getOrSetDownloader();
    if (downloader != FileSegment::getCallerId())
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Failed to set a downloader (current downloader: {}, file segment info: {})",
                        downloader, file_segment->getInfoForLog());
    }

    SCOPE_EXIT({
        if (file_segment->isDownloader())
            file_segment->completePartAndResetDownloader();
        else
            chassert(false);
    });

    size_t bytes_to_write = offset();

    FileCacheReserveStat reserve_stat;
    /// In case of an error, we don't need to finalize the file segment
    /// because it will be deleted soon and completed in the holder's destructor.
    std::string failure_reason;
    bool ok = file_segment->reserve(
        bytes_to_write, reserve_space_lock_wait_timeout_milliseconds, failure_reason,
        &reserve_stat, /* reserve_hint */std::nullopt, &reserve_ahead);

    if (!ok)
    {
        String reserve_stat_msg;
        for (size_t i = 0; i < reserve_stat.stat_by_kind.size(); ++i)
        {
            const auto kind = static_cast<FileSegmentKind>(i);
            const auto & stat = reserve_stat.stat_by_kind[i];
            reserve_stat_msg += fmt::format("{} hold {}, can release {}; ",
                toString(kind), ReadableSize(stat.non_releasable_size), ReadableSize(stat.releasable_size));
        }

        return NoSpace{PreformattedMessage::create("Failed to reserve {} bytes for {}: reason {}, {}(segment info: {})",
            bytes_to_write,
            file_segment->getKind() == FileSegmentKind::Ephemeral ? "temporary file" : "the file in cache",
            failure_reason,
            reserve_stat_msg,
            file_segment->getInfoForLog()
        )};
    }

    try
    {
        /// Write data to the underlying buffer.
        file_segment->write(working_buffer.begin(), bytes_to_write, written_bytes);
        written_bytes += bytes_to_write;
    }
    catch (const ErrnoException & e)
    {
        const int code = e.getErrno();
        if (!stop_on_no_space_left_on_device || !isNoSpaceLeftOnDevice(code))
        {
            LOG_WARNING(getLogger("WriteBufferToFileSegment"), "Failed to write to the underlying buffer ({})", file_segment->getInfoForLog());
            throw;
        }

        /// The file segment keeps the bytes that were written before the error, and takes no more writes.
        const size_t downloaded_size = file_segment->getDownloadedSize();
        chassert(written_bytes <= downloaded_size && downloaded_size <= written_bytes + bytes_to_write);
        const size_t written_now = std::min(downloaded_size - std::min(downloaded_size, written_bytes), bytes_to_write);
        written_bytes += written_now;
        return NoSpace{PreformattedMessage::create("No space left on the filesystem of the cache: {}", e.message()), written_now};
    }
    catch (...)
    {
        LOG_WARNING(getLogger("WriteBufferToFileSegment"), "Failed to write to the underlying buffer ({})", file_segment->getInfoForLog());
        throw;
    }

    return {};
}

bool WriteBufferToFileSegment::reserveAhead(
    FileSegment & file_segment, size_t size, FileCacheReserveStat & reserve_stat, std::string & failure_reason)
{
    auto downloader = file_segment.getOrSetDownloader();
    if (downloader != FileSegment::getCallerId())
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Failed to set a downloader (current downloader: {}, file segment info: {})",
                        downloader, file_segment.getInfoForLog());
    }

    SCOPE_EXIT({ file_segment.completePartAndResetDownloader(); });
    return file_segment.reserve(size, getCacheLockWaitTimeout(), failure_reason, &reserve_stat);
}

void WriteBufferToFileSegment::finalizeImpl()
{
    next();
    auto cache_writer = file_segment->getLocalCacheWriter();
    if (cache_writer)
    {
        SwapHelper swap(*this, *cache_writer);
        cache_writer->finalize();
    }
}

void WriteBufferToFileSegment::sync()
{
    next();
    auto cache_writer = file_segment->getLocalCacheWriter();
    if (cache_writer)
    {
        SwapHelper swap(*this, *cache_writer);
        cache_writer->sync();
    }
}

std::unique_ptr<ReadBuffer> WriteBufferToFileSegment::getReadBufferImpl()
{
    /** Finalize here and we don't need to finalize in the destructor,
      * because in case destructor called without `getReadBufferImpl` called, data won't be read.
      */
    finalize();
    if (file_segment->getDownloadedSize() > 0)
        return std::make_unique<ReadBufferFromFile>(file_segment->getPath());
    return std::make_unique<ReadBufferFromEmptyFile>();
}

}
