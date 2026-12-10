#pragma once

#include <base/defines.h>

#ifdef OS_LINUX

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <optional>
#include <string>

#include <Common/Logger_fwd.h>
#include <Common/ThreadPool_fwd.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

/** Prepares a spare file for the next changelog segment: it is preallocated, written with zeros and synced before the changelog
  * writer needs it. At a rotation the writer takes the spare (`take`), which renames it to the name of the new segment, and writes
  * into it from offset 0, over the zeros.
  *
  * Why not write the zeros ahead of the writer in the file that it writes to: `fdatasync` of the writer would wait for the
  * writeback of the dirty zeros of the same inode, and ext4 keeps the datasync transaction per inode, so a change of the size or
  * of the extents by the zero writer moves it to the running transaction, and the writer's `fdatasync` waits for the commit of
  * that transaction too. A spare file is a different inode: the writer and the thread never share a file.
  *
  * The effect on the writer: its file is already written, inside the file size, and so its `fdatasync` has only data to write, and
  * does not wait for a journal commit of the extent conversions and of the size.
  *
  * The spare is named `tmp_zero_filled_changelog.bin`, in the directory of the latest log disk. The `tmp_` prefix is what the
  * startup of `Changelog` (the listing in the constructor) takes for an unfinished move of a file: it removes such a file if no
  * changelog has the name without the prefix, and no changelog can be named `zero_filled_changelog.bin`. So a spare that a crash
  * leaves is removed by the next start. The destructor removes the spare too.
  *
  * The thread starts to prepare the first spare when the object is made, and the next one as soon as the spare is taken. Only the
  * start of the changelog waits for the first spare (`waitForSpare`, for a bounded time). A rotation at run time never waits: `take`
  * returns nothing if no spare is ready, the writer uses the usual way (a new file with `fallocate`), and `take` asks the thread to
  * try again. An error while the spare is prepared (a write, a sync, no space) only means no spare: the file is removed, a warning is
  * logged, and the thread tries again at the next `take` or `noteNotReady`.
  *
  * The size of the zeros is `last_size * 9 / 8`, rounded up to 1 MiB, at least 1 MiB, and never more than the preallocated size (the
  * limit is the last step), where `last_size` is the size of the last file that the writer finished (`setLastFileSize`), so that a
  * writer that rotates by the number of entries does not get tens of MiB of zeros for a small file. For the first spare `last_size` is
  * the size of the last changelog file that is on the disk at the start, and if there is none, the first spare gets `max_size`.
  * The spare is preallocated with `fallocate(FALLOC_FL_KEEP_SIZE)` for `max_size + overallocate_size`, as the writer does for a
  * new file. The zeros are written in chunks of 1 MiB, and after each chunk the writeback of the chunk is waited for
  * (`sync_file_range`), so that there is never more than one chunk of writeback in flight.
  *
  * The spare holds a reservation of `max_size + overallocate_size` bytes of disk space. If the writer cannot preallocate its own file
  * because of that (`ENOSPC`), it calls `dropSpare`.
  *
  * If the file system does not support `fallocate` or `sync_file_range`, the preparer disables itself for the rest of the run (one INFO
  * line), and `take` returns nothing.
  *
  * The methods other than `isReady` are called by the changelog writer, from different threads but never at the same time (the
  * mutex of `Changelog::writer_mutex` serializes them).
  */
class ChangelogPrefiller
{
public:
    /// The name of the spare file in the directory.
    static constexpr auto SPARE_FILE_NAME = "tmp_zero_filled_changelog.bin";

    /// The size of the zeros of the next spare, if the last finished file had `last_file_size` bytes.
    static size_t nextPrefillSize(size_t last_file_size, size_t preallocate_size);

    /// `directory` is the absolute path of a local directory (of the latest log disk). `last_file_size` is the size of the last file
    /// that is there. Starts the thread, which starts to prepare the first spare at once.
    ChangelogPrefiller(std::string directory_, size_t max_size_, size_t overallocate_size_, std::optional<size_t> last_file_size_);
    ~ChangelogPrefiller();

    ChangelogPrefiller(const ChangelogPrefiller &) = delete;
    ChangelogPrefiller & operator=(const ChangelogPrefiller &) = delete;

    /// Waits until a spare is ready, for up to `wait_for`, and returns whether it is. It gives up at once if the thread has nothing to do,
    /// which is the case after an error. Does not count anything. Only the start of the changelog calls it.
    bool waitForSpare(std::chrono::milliseconds wait_for);

    /// The writer needed a spare and there is none: counts `KeeperChangelogPrefilledFileNotReady`, and asks the thread to prepare one.
    void noteNotReady();

    /// Renames the spare to the file `file_name` of the directory, which must not exist, and returns the path of the file. Returns
    /// nothing if no spare is ready (and does `noteNotReady`), or if the rename fails. Counts `KeeperChangelogPrefilledFiles`.
    /// The rename does not replace a file that exists only where `renameat2` with `RENAME_NOREPLACE` is supported; otherwise
    /// `renameNoReplace` checks first and renames after, which is safe here because only the writer creates files of this directory, and
    /// the callers are serialized. If the rename fails because the spare is gone, a new spare is prepared.
    std::optional<std::string> take(const std::string & file_name);

    /// The size of the last file that the writer finished: sets the size of the next spare.
    void setLastFileSize(size_t size);

    /// Removes the spare, and aborts the one that is being prepared, to free the space that they reserve. Does not ask for a new one:
    /// the next `take` does. Returns true if there was something to remove.
    bool dropSpare();

    /// For tests: a spare is ready.
    bool isReady() const;

private:
    void run();
    /// Called by the thread, without the mutex. Writes the spare file; returns false on any error (the file is removed by the caller).
    bool prepare(size_t prefill_size);
    bool fillFile(int fd, size_t prefill_size);
    void removeSpare();
    void disable(const char * what);
    /// Under the mutex
    void noteNotReadyLocked();

    const std::string directory;
    const std::string spare_path;
    const size_t preallocate_size;
    LoggerPtr log;

    /// The source of the zeros for `pwrite`
    const VectorWithMemoryTracking<char> zeros;

    mutable std::mutex mutex;
    /// The thread waits here for work
    std::condition_variable cv;
    /// `take` and `dropSpare` wait here for the thread
    std::condition_variable ready_cv;

    /// Set under the mutex, read without it
    std::atomic<bool> shutdown{false};
    /// `dropSpare` aborts the spare that is being prepared
    std::atomic<bool> drop_requested{false};
    std::atomic<bool> disabled{false};
    /// The thread must prepare a spare
    bool wanted = false;
    /// The thread is preparing a spare
    bool preparing = false;
    /// The spare file is complete
    bool ready = false;

    /// The size of the zeros of the spare that the thread prepares next
    std::atomic<size_t> next_prefill_size;

    /// Declared last: started when the other members are ready, joined first.
    std::unique_ptr<ThreadFromGlobalPool> thread;
};

}

#endif
