#pragma once

#include <IO/ReadBufferFromFileBase.h>
#include <Common/Priority.h>

namespace DB
{

/// Read buffer that allows to read from file view.
/// File view is part of the file (archive) that repsents the other file.
/// For the user this read buffer looks exactly the same as if
/// it was ReadBufferFrom{File/S3/...} from requested file.
/// It is used to read files from archive in PackedFilesIO.
class ReadBufferFromFileView : public ReadBufferFromFileBase
{
public:
    /// With `bound_cache_reads`, a cache below keeps its file segments within the view (`setReadBounds`): for a narrow
    /// slice of a big file shared with other readers. Without it the cache aligns them as for any read, so that a small
    /// file of a packed part also caches its neighbours for their reads.
    ReadBufferFromFileView(
        std::unique_ptr<ReadBufferFromFileBase> impl_,
        const String & file_name_,
        off_t left_bound_,
        off_t right_bound_,
        bool bound_cache_reads = false);

    bool supportsRightBoundedReads() const override { return true; }

    size_t getFileOffsetOfBufferEnd() const override { return file_offset_of_buffer_end - left_bound; }
    std::optional<size_t> tryGetFileSize() override { return right_bound - left_bound; }
    String getFileName() const override { return file_name; }

    void prefetch(Priority priority) override;
    void setReadUntilPosition(size_t position) override;
    void setReadUntilEnd() override;
    void setRequestMap(ByteRangeSet ranges) override;
    void setReadBounds(size_t left, size_t right) override;

    bool nextImpl() override;
    off_t seek(off_t off, int whence) override;

    off_t getPosition() override;

    /// `nextImpl` swaps state into `impl` and calls `impl->next()`, but `impl` may still have its
    /// own pending data, tripping `ReadBuffer::next`'s `chassert(!hasPendingData)` under
    /// set()+next(). Force the `read(dest, n)` fallback, which drains via `eof() -> next()` at the
    /// outer level and never bypasses `impl`.
    bool supportsExternalBufferMode() const override { return false; }

private:
    size_t getRightBound() const;

    /// Clips the map to the view's slice and moves it into the archive.
    ByteRangeSet toArchiveRanges(const ByteRangeSet & ranges) const;

    /// Resizes working buffer if it exceeds the right bound.
    void resizeWorkingBuffer();

    const std::unique_ptr<ReadBufferFromFileBase> impl;
    const String file_name;
    const size_t left_bound;
    const size_t right_bound;

    std::optional<size_t> read_until_position;
    size_t file_offset_of_buffer_end = 0;

    /// All operations with @impl should be executed with
    /// original read buffer because @impl may store its own
    /// file offsets and there may be logic that requires these
    /// offsets and the size of buffer to be consistent
    /// (e.g. optimizations of seeks).
    WorkingBuffer original_working_buffer;

    /// Executes `op` on @impl with the original buffer, then takes the end of the buffer from @impl
    /// and clamps the buffer to the right bound again. Every operation with @impl must go through it.
    template <typename Op>
    void executeWithOriginalBuffer(Op && op);
};

}
