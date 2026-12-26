#include <Coordination/ChangelogPrefiller.h>

#ifdef OS_LINUX

#include <algorithm>
#include <cerrno>
#include <filesystem>
#include <utility>

#include <fcntl.h>
#include <unistd.h>

#include <IO/PlatformFileIO.h>
#include <base/errnoToString.h>
#include <base/unit.h>
#include <Common/Exception.h>
#include <Common/atomicRename.h>
#include <Common/formatReadable.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadPool.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>

namespace ProfileEvents
{
    extern const Event KeeperChangelogZeroFillBytes;
    extern const Event KeeperChangelogZeroFillMicroseconds;
    extern const Event KeeperChangelogPrefilledFiles;
    extern const Event KeeperChangelogPrefilledFileNotReady;
}

namespace DB
{

namespace FailPoints
{
    extern const char keeper_changelog_prefill_write_error[];
    extern const char keeper_changelog_prefill_before_write[];
}

namespace fs = std::filesystem;

size_t ChangelogPrefiller::nextPrefillSize(size_t last_file_size, size_t preallocate_size)
{
    const size_t wanted = (last_file_size / 8 * 9 + 1_MiB - 1) / 1_MiB * 1_MiB;

    /// Never more zeros than the reservation: the limit is the last step
    return std::min(std::max(wanted, 1_MiB), preallocate_size);
}

ChangelogPrefiller::ChangelogPrefiller(std::string directory_, size_t max_size_, size_t overallocate_size_, std::optional<size_t> last_file_size_)
    : directory(std::move(directory_))
    , spare_path((fs::path(directory) / SPARE_FILE_NAME).string())
    , preallocate_size(max_size_ + overallocate_size_)
    , log(getLogger("ChangelogPrefiller"))
    , zeros(1_MiB, '\0')
    , next_prefill_size(last_file_size_ ? nextPrefillSize(*last_file_size_, max_size_ + overallocate_size_) : max_size_)
{
    /// A permanent thread: it takes a slot of the global pool, so that it cannot hold a worker that a queued job waits for.
    thread = std::make_unique<ThreadFromGlobalPool>(ThreadFromGlobalPoolScheduleMode::FailIfNoWorker, [this] { run(); });
}

ChangelogPrefiller::~ChangelogPrefiller()
{
    {
        std::lock_guard lock(mutex);
        shutdown = true;
    }
    cv.notify_one();
    ready_cv.notify_all();

    if (thread && thread->joinable())
        thread->join();

    /// A spare that was never taken is of no use after this
    removeSpare();
}

bool ChangelogPrefiller::waitForSpare(std::chrono::milliseconds wait_for)
{
    std::unique_lock lock(mutex);

    if (state != State::Ready && wait_for.count() > 0 && !disabled)
    {
        /// Gives up early if the thread has nothing to do: its last try failed
        ready_cv.wait_for(
            lock, wait_for, [&] { return state == State::Ready || state == State::Idle || disabled || shutdown; });
    }

    return state == State::Ready;
}

void ChangelogPrefiller::noteNotReady()
{
    std::lock_guard lock(mutex);
    noteNotReadyLocked();
}

void ChangelogPrefiller::noteNotReadyLocked()
{
    ProfileEvents::increment(ProfileEvents::KeeperChangelogPrefilledFileNotReady);

    /// The thread tries again, also after an error
    if (state == State::Idle && !disabled)
    {
        state = State::Requested;
        cv.notify_one();
    }
}

std::optional<std::string> ChangelogPrefiller::take(const std::string & file_name)
{
    std::unique_lock lock(mutex);

    if (state != State::Ready)
    {
        noteNotReadyLocked();
        return std::nullopt;
    }

    /// Under the mutex: the thread does not create the next spare, which has the same name, before the rename is done. The rename
    /// does not replace a file that exists.
    std::string target_path = (fs::path(directory) / file_name).string();
    try
    {
        renameNoReplace(spare_path, target_path);
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format("Cannot rename the prefilled changelog file {} to {}", spare_path, target_path));

        /// Prepare a new spare: this one may be gone. `prepare` opens the file with `O_TRUNC`, so a spare that is still there is
        /// written again.
        state = State::Idle;
        noteNotReadyLocked();
        return std::nullopt;
    }

    state = State::Requested;
    cv.notify_one();

    ProfileEvents::increment(ProfileEvents::KeeperChangelogPrefilledFiles);
    return target_path;
}

void ChangelogPrefiller::setLastFileSize(size_t size)
{
    next_prefill_size = nextPrefillSize(size, preallocate_size);
}

bool ChangelogPrefiller::dropSpare()
{
    std::unique_lock lock(mutex);

    bool dropped = false;
    if (state == State::Requested)
        state = State::Idle;

    if (state == State::Preparing)
    {
        /// The thread stops at the next chunk, and removes the file
        drop_requested = true;
        ready_cv.wait(lock, [&] { return state != State::Preparing; });
        drop_requested = false;
        dropped = true;
    }

    /// Also when the thread finished the spare before it saw the request
    if (state == State::Ready)
    {
        removeSpare();
        state = State::Idle;
        dropped = true;
    }

    return dropped;
}

bool ChangelogPrefiller::isReady() const
{
    std::lock_guard lock(mutex);
    return state == State::Ready;
}

void ChangelogPrefiller::disable(std::string_view what)
{
    if (!disabled.exchange(true))
        LOG_INFO(log, "Prefill of the next changelog file is disabled for the rest of the run: {} is not supported here", what);
}

void ChangelogPrefiller::removeSpare()
{
    std::error_code ec;
    fs::remove(spare_path, ec);
}

void ChangelogPrefiller::run()
{
    try
    {
        DB::setThreadName(ThreadName::KEEPER_ZERO_FILL);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot set the name of the thread of the prefilled changelog file");
    }

    LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);

    std::unique_lock lock(mutex);
    while (true)
    {
        cv.wait(lock, [&] { return shutdown || (state == State::Requested && !disabled); });
        if (shutdown)
            return;

        state = State::Preparing;
        const size_t prefill_size = next_prefill_size.load();

        lock.unlock();
        const bool ok = prepare(prefill_size);
        lock.lock();

        state = ok ? State::Ready : State::Idle;
        ready_cv.notify_all();
    }
}

bool ChangelogPrefiller::prepare(size_t prefill_size)
{
    int fd = -1;
    try
    {
        FailPointInjection::pauseFailPoint(FailPoints::keeper_changelog_prefill_before_write);

        Stopwatch watch;

        fd = ::open(spare_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0666);
        if (fd == -1)
        {
            LOG_WARNING(log, "Cannot create the prefilled changelog file {}: {}", spare_path, errnoToString());
            return false;
        }

        bool ok = fillFile(fd, prefill_size);
        if (::close(std::exchange(fd, -1)) != 0)
        {
            LOG_WARNING(log, "Cannot close the prefilled changelog file {}: {}", spare_path, errnoToString());
            ok = false;
        }

        ProfileEvents::increment(ProfileEvents::KeeperChangelogZeroFillMicroseconds, watch.elapsedMicroseconds());
        if (!ok)
            removeSpare();
        return ok;
    }
    catch (...)
    {
        if (fd != -1)
        {
            [[maybe_unused]] int res = ::close(fd);
        }
        tryLogCurrentException(log, "Cannot prepare a prefilled changelog file");
        removeSpare();
        return false;
    }
}

bool ChangelogPrefiller::fillFile(int fd, size_t prefill_size)
{
    /// The same reservation that the writer makes for a new file
    int res = -1;
    do
    {
        res = ::fallocate(fd, FALLOC_FL_KEEP_SIZE, 0, static_cast<off_t>(preallocate_size));
    } while (res < 0 && errno == EINTR);

    if (res != 0)
    {
        if (errno == EOPNOTSUPP || errno == ENOSYS)
            disable("fallocate");
        else
            LOG_WARNING(
                log,
                "Cannot preallocate {} for the prefilled changelog file {}: {}",
                ReadableSize(preallocate_size),
                spare_path,
                errnoToString());
        return false;
    }

    fiu_do_on(FailPoints::keeper_changelog_prefill_write_error,
    {
        LOG_WARNING(log, "Cannot write the prefilled changelog file {}: injected error", spare_path);
        return false;
    });

    for (size_t offset = 0; offset < prefill_size;)
    {
        if (shutdown || drop_requested)
            return false;

        const size_t chunk = std::min(zeros.size(), prefill_size - offset);

        size_t written = 0;
        while (written < chunk)
        {
            const ssize_t n = ::pwrite(fd, zeros.data(), chunk - written, static_cast<off_t>(offset + written));
            if (n < 0 && errno == EINTR)
                continue;

            if (n <= 0)
            {
                LOG_WARNING(
                    log,
                    "Cannot write zeros to the prefilled changelog file {} at position {}: {}",
                    spare_path,
                    offset + written,
                    n == 0 ? "short write" : errnoToString());
                return false;
            }
            written += static_cast<size_t>(n);
        }

        /// At most one chunk of writeback is in flight: not a burst of tens of MiB for the device
        if (::sync_file_range(
                fd,
                static_cast<off_t>(offset),
                static_cast<off_t>(chunk),
                SYNC_FILE_RANGE_WAIT_BEFORE | SYNC_FILE_RANGE_WRITE | SYNC_FILE_RANGE_WAIT_AFTER)
            != 0)
        {
            if (errno == EOPNOTSUPP || errno == ENOSYS)
                disable("sync_file_range");
            else
                LOG_WARNING(
                    log, "Cannot write back the prefilled changelog file {} at position {}: {}", spare_path, offset, errnoToString());
            return false;
        }

        ProfileEvents::increment(ProfileEvents::KeeperChangelogZeroFillBytes, chunk);
        offset += chunk;
    }

    /// The data is written already: this commits the size and the conversion of the extents, so that nothing of it is left for
    /// the first `fdatasync` of the changelog writer
    if (platformFDataSync(fd) != 0)
    {
        LOG_WARNING(log, "Cannot sync the prefilled changelog file {}: {}", spare_path, errnoToString());
        return false;
    }

    return true;
}

}

#endif
