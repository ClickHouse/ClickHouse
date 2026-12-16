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
#include <string_view>

#include <Common/Logger_fwd.h>
#include <Common/ThreadPool_fwd.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

/** Prepares the file of the next changelog segment ahead of time, in a background thread.
  *
  * The thread makes a spare file `tmp_zero_filled_changelog.bin` on the latest log disk. It reserves
  * `max_size + overallocate_size` bytes, writes zeros from the start, and syncs the file. At a rotation the writer
  * renames the spare to the name of the new segment (`take`) and writes its records over the zeros.
  *
  * Why: the blocks of the file are already written and inside the file size, so the writer's `fdatasync` writes only
  * data. It does not wait for a journal commit of a new file size and new extents.
  *
  * Why a separate file: zeros written ahead of the writer in its own file make the writer's `fdatasync` wait for them,
  * because ext4 tracks the sync per file.
  *
  * Rules:
  * - A rotation never waits. If no spare is ready, the writer makes a new file the usual way. Only the start of the
  *   changelog waits for the first spare, for a limited time (`waitForSpare`).
  * - An error only means that there is no spare, and the thread tries again at the next rotation. If the file system
  *   has no `fallocate` or `sync_file_range`, the prefill is off until the restart.
  * - The zeros are 9/8 of the size of the last finished file, rounded up to 1 MiB, from 1 MiB up to the reserved size.
  *   For the first spare, the size is that of the largest of the last 4 files on the disk, without the newest one when
  *   there is an older one (after a crash it still has the zeros of its spare).
  * - The spare holds disk space. Only the preallocation of a file that the writer opens without the spare (a new file, or
  *   an existing file that it continues) drops the spare on `ENOSPC` (`dropSpare`) and tries again. A record that goes past
  *   the reservation gets its blocks at the write, and an `ENOSPC` there stops Keeper, as without the setting.
  * - The next start removes a spare that a crash left behind, by the rule for `tmp_` files in `Changelog`.
  * - The methods are called under `Changelog::writer_mutex`, so never two at the same time.
  */
class ChangelogPrefiller
{
public:
    /// The name of the spare file in the directory.
    static constexpr std::string_view SPARE_FILE_NAME = "tmp_zero_filled_changelog.bin";

    /// The size of the zeros of the next spare, if the last finished file had `last_file_size` bytes.
    static size_t nextPrefillSize(size_t last_file_size, size_t preallocate_size);

    /// `directory` is the absolute path of a local directory (of the latest log disk). `last_file_size` sizes the first spare (the
    /// largest of the last files that are there). Starts the thread, which starts to prepare the first spare at once.
    ChangelogPrefiller(std::string directory_, size_t max_size_, size_t overallocate_size_, std::optional<size_t> last_file_size_);
    ~ChangelogPrefiller();

    ChangelogPrefiller(const ChangelogPrefiller &) = delete;
    ChangelogPrefiller & operator=(const ChangelogPrefiller &) = delete;

    /// Waits until a spare is ready, for up to `wait_for`, and returns whether it is. It gives up at once if the thread has nothing to do,
    /// which is the case after an error. Does not count anything. Only the start of the changelog calls it.
    bool waitForSpare(std::chrono::milliseconds wait_for);

    /// The writer needed a spare and there is none: counts `KeeperChangelogPrefilledFileNotReady`, and asks the thread to prepare one.
    void noteNotReady();

    /// Renames the spare to `file_name` in the directory (the file must not exist) and returns its path. Returns nothing if no
    /// spare is ready or the rename fails; if the spare is gone, a new one is prepared.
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
    /// Called by the thread, without the mutex. Writes the spare file; returns false on any error, and removes the file then.
    bool prepare(size_t prefill_size);
    bool fillFile(int fd, size_t prefill_size);
    void removeSpare();
    void disable(std::string_view what);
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
    /// The state of the spare
    enum class State : uint8_t
    {
        Idle,      /// No spare, and none is asked for (after an error or `dropSpare`)
        Requested, /// A spare is asked for, and the thread has not started it yet
        Preparing, /// The thread is preparing it
        Ready,     /// The spare file is complete
    };
    State state = State::Requested;

    /// The size of the zeros of the spare that the thread prepares next
    std::atomic<size_t> next_prefill_size;

    /// Declared last: started when the other members are ready, joined first.
    std::unique_ptr<ThreadFromGlobalPool> thread;
};

}

#endif
