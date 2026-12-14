#include "config.h"

#if USE_NURAFT
#include <Coordination/tests/gtest_coordination_common.h>

#include <Coordination/KeeperLogStore.h>
#include <Disks/DiskEncrypted.h>
#include <base/defines.h>
#include <Common/CurrentThread.h>
#include <Common/MemoryTracker.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadStatus.h>
#include <Common/scope_guard_safe.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/FailPoint.h>
#include <Common/ErrnoException.h>
#include <Common/ProfileEvents.h>
#include <Common/tests/gtest_global_context.h>
#include <Disks/registerDisks.h>
#include <Server/CloudPlacementInfo.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Local/MetadataStorageFromDisk.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <Disks/DiskObjectStorage/Replication/ClusterConfiguration.h>
#include <Disks/DiskObjectStorage/Replication/ObjectStorageRouter.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFileDecorator.h>

#include <Poco/AutoPtr.h>
#include <Poco/Util/MapConfiguration.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <fstream>
#include <future>
#include <mutex>
#include <stdexcept>
#include <thread>


namespace DB
{
namespace FailPoints
{
    extern const char keeper_changelog_read_plan_resolved[];
    extern const char keeper_changelog_removed_from_disk_set[];
    extern const char keeper_changelog_preallocate_no_space[];
    extern const char keeper_changelog_write_thread_before_append[];
}

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int BAD_ARGUMENTS;
    extern const int SYSTEM_ERROR;
}

namespace CoordinationSetting
{
    extern const CoordinationSettingsUInt64 disk_move_retries_during_init;
    extern const CoordinationSettingsUInt64 disk_move_retries_wait_ms;
    extern const CoordinationSettingsUInt64 log_readahead_commit_window_bytes;
}
}

namespace ProfileEvents
{
    extern const Event KeeperLogsEntryReadFromFile;
    extern const Event KeeperLogsReadAheadFillDecodedEntries;
    extern const Event KeeperLogsReadAheadFillReopens;
    extern const Event KeeperLogsReadAheadCursorsInstalled;
    extern const Event KeeperLogsReadAheadScheduleRejected;
    extern const Event KeeperLogsReadAheadReadersCreated;
    extern const Event KeeperLogsReadAheadTimeoutFallbacks;
    extern const Event KeeperLogsReadAheadPlanEpochMismatches;
    extern const Event KeeperLogsEntryReadFromCommitReadAhead;
    extern const Event KeeperLogsEntryReadFromLatestCache;
    extern const Event KeeperChangelogStartupReadEntries;
}

namespace
{

class LatchRecoveryDisk final : public DB::DiskLocal
{
public:
    using DB::DiskLocal::DiskLocal;

    void prepareRead(
        const String & path,
        const DB::ReadSettings & settings,
        std::optional<size_t> read_hint,
        DB::ReadPipeline & pipeline) const override
    {
        if (path.starts_with("changelog_") && validation_arrivals.load() < 2)
            arriveAndWait(validation_arrivals, validation_mutex, validation_cv);
        DB::DiskLocal::prepareRead(path, settings, read_hint, pipeline);
    }

    void removeFileIfExists(const String & path) override
    {
        if (path.starts_with("tmp_changelog_") && cleanup_arrivals.load() < 2)
            arriveAndWait(cleanup_arrivals, cleanup_mutex, cleanup_cv);
        DB::DiskLocal::removeFileIfExists(path);
    }

    mutable std::atomic<size_t> validation_arrivals{0};
    std::atomic<size_t> cleanup_arrivals{0};

private:
    static void arriveAndWait(
        std::atomic<size_t> & arrivals,
        std::mutex & mutex,
        std::condition_variable & cv)
    {
        std::unique_lock lock(mutex);
        const size_t count = ++arrivals;
        if (count == 2)
            cv.notify_all();
        else if (!cv.wait_for(lock, std::chrono::seconds(30), [&] { return arrivals.load() >= 2; }))
            throw std::runtime_error("Timed out waiting for parallel changelog recovery");
    }

    mutable std::mutex validation_mutex;
    mutable std::condition_variable validation_cv;
    std::mutex cleanup_mutex;
    std::condition_variable cleanup_cv;
};

struct InventoryLatch
{
    void arriveAndWait()
    {
        std::unique_lock lock(mutex);
        const size_t count = ++arrivals;
        if (count == 2)
            cv.notify_all();
        else if (!cv.wait_for(lock, std::chrono::seconds(30), [&] { return arrivals.load() >= 2; }))
            throw std::runtime_error("Timed out waiting for parallel changelog inventory");
    }

    std::atomic<size_t> arrivals{0};
    std::mutex mutex;
    std::condition_variable cv;
};

class InventoryLatchDisk final : public DB::DiskLocal
{
public:
    InventoryLatchDisk(const String & disk_name, const String & path, std::shared_ptr<InventoryLatch> latch_)
        : DB::DiskLocal(disk_name, path)
        , latch(std::move(latch_))
    {
    }

    DB::DirectoryIteratorPtr iterateDirectory(const String & path) const override
    {
        latch->arriveAndWait();
        return DB::DiskLocal::iterateDirectory(path);
    }

private:
    std::shared_ptr<InventoryLatch> latch;
};

class MarkerWriteFailingDisk final : public DB::DiskLocal
{
public:
    using DB::DiskLocal::DiskLocal;

    std::unique_ptr<DB::WriteBufferFromFileBase> writeFile(
        const String & path,
        size_t buf_size,
        DB::WriteMode mode,
        const DB::WriteSettings & settings) override
    {
        if (path.starts_with("tmp_changelog_"))
        {
            ++failed_marker_writes;
            throw std::runtime_error("injected changelog marker write failure");
        }
        return DB::DiskLocal::writeFile(path, buf_size, mode, settings);
    }

    std::atomic<size_t> failed_marker_writes{0};
};

class MarkerRemovalFailingDisk final : public DB::DiskLocal
{
public:
    using DB::DiskLocal::DiskLocal;

    void removeFileIfExists(const String & path) override
    {
        if (path.starts_with("tmp_changelog_"))
        {
            ++failed_marker_removals;
            throw std::runtime_error("injected changelog marker removal failure");
        }
        DB::DiskLocal::removeFileIfExists(path);
    }

    std::atomic<size_t> failed_marker_removals{0};
};

/// Fails the removal of the source of a changelog move a given number of times.
class SourceRemovalFailingDisk final : public DB::DiskLocal
{
public:
    using DB::DiskLocal::DiskLocal;

    void removeFileIfExists(const String & path) override
    {
        if (path.starts_with("changelog_") && remaining_failures > 0)
        {
            --remaining_failures;
            ++failed_removals;
            /// As when the file is unlinked, but the synchronization of its parent directory fails.
            if (fail_after_removal)
                DB::DiskLocal::removeFileIfExists(path);
            throw std::runtime_error("injected changelog source removal failure");
        }
        DB::DiskLocal::removeFileIfExists(path);
    }

    std::atomic<size_t> remaining_failures{0};
    std::atomic<size_t> failed_removals{0};
    std::atomic<bool> fail_after_removal{false};
};

/// Fails the synchronization of a directory under `detached` a given number of times, that is, after
/// a recovery copy was renamed there.
class DetachSyncFailingDisk final : public DB::DiskLocal
{
public:
    using DB::DiskLocal::DiskLocal;

    void syncDirectory(const String & path) const override
    {
        if (path.starts_with("detached"))
        {
            if (remaining_failures > 0 && (!fail_only_detached_root || path == "detached"))
            {
                --remaining_failures;
                ++failed_syncs;
                throw std::runtime_error("injected detached directory sync failure");
            }
            ++successful_syncs;
        }
        DB::DiskLocal::syncDirectory(path);
    }

    mutable std::atomic<size_t> remaining_failures{0};
    mutable std::atomic<size_t> failed_syncs{0};
    mutable std::atomic<size_t> successful_syncs{0};
    /// Fail only the synchronization of `detached` itself, which links the directory of the copy.
    std::atomic<bool> fail_only_detached_root{false};
};

/// The number of files below the `detached` directory of a log disk.
size_t countDetachedFiles(const std::string & disk_path)
{
    const auto detached = fs::path(disk_path) / "detached";
    if (!fs::exists(detached))
        return 0;
    size_t files = 0;
    for (const auto & dir_entry : fs::recursive_directory_iterator(detached))
        files += dir_entry.is_regular_file();
    return files;
}

/// The marker is written and finalized, but its synchronization fails, so the move reports that the
/// marker was not published although it is on the disk.
class MarkerSyncFailingDisk final : public DB::DiskLocal
{
public:
    using DB::DiskLocal::DiskLocal;

    std::unique_ptr<DB::WriteBufferFromFileBase> writeFile(
        const String & path,
        size_t buf_size,
        DB::WriteMode mode,
        const DB::WriteSettings & settings) override
    {
        auto buf = DB::DiskLocal::writeFile(path, buf_size, mode, settings);
        if (!path.starts_with("tmp_changelog_"))
            return buf;
        return std::make_unique<SyncFailingWriteBuffer>(std::move(buf), failed_marker_syncs);
    }

    std::atomic<size_t> failed_marker_syncs{0};

private:
    class SyncFailingWriteBuffer final : public DB::WriteBufferFromFileDecorator
    {
    public:
        SyncFailingWriteBuffer(std::unique_ptr<DB::WriteBuffer> impl_, std::atomic<size_t> & failed_syncs_)
            : DB::WriteBufferFromFileDecorator(std::move(impl_))
            , failed_syncs(failed_syncs_)
        {
        }

        void sync() override
        {
            ++failed_syncs;
            throw std::runtime_error("injected changelog marker sync failure");
        }

    private:
        std::atomic<size_t> & failed_syncs;
    };
};

/// Fails `getFileSize` of a changelog a given number of times, so a move that completed the copy
/// fails to validate its destination.
class ChangelogSizeFailingDisk final : public DB::DiskLocal
{
public:
    using DB::DiskLocal::DiskLocal;

    size_t getFileSize(const String & path) const override
    {
        if (path.starts_with("changelog_") && remaining_failures > 0)
        {
            --remaining_failures;
            ++failed_size_requests;
            throw std::runtime_error("injected changelog size request failure");
        }
        return DB::DiskLocal::getFileSize(path);
    }

    /// Fails the removal of a changelog after a failed size request, that is, the removal of the
    /// unpublished copy after a failed move.
    void removeFileIfExists(const String & path) override
    {
        if (path.starts_with("changelog_") && failed_size_requests > 0 && remaining_remove_failures > 0)
        {
            --remaining_remove_failures;
            ++failed_remove_requests;
            throw std::runtime_error("injected changelog removal failure");
        }
        DB::DiskLocal::removeFileIfExists(path);
    }

    mutable std::atomic<size_t> remaining_failures{0};
    mutable std::atomic<size_t> failed_size_requests{0};
    std::atomic<size_t> remaining_remove_failures{0};
    std::atomic<size_t> failed_remove_requests{0};
};

/// Lists the files of a directory in the order of their names, or in the reverse order, instead of the
/// unspecified order of the file system.
class OrderedDirectoryDisk final : public DB::DiskLocal
{
public:
    OrderedDirectoryDisk(const String & disk_name, const String & path, bool descending_)
        : DB::DiskLocal(disk_name, path)
        , descending(descending_)
    {
    }

    DB::DirectoryIteratorPtr iterateDirectory(const String & path) const override
    {
        return std::make_unique<OrderedIterator>(DB::DiskLocal::iterateDirectory(path), descending);
    }

private:
    class OrderedIterator final : public DB::IDirectoryIterator
    {
    public:
        OrderedIterator(DB::DirectoryIteratorPtr impl, bool descending_)
        {
            for (; impl->isValid(); impl->next())
                entries.emplace_back(impl->name(), impl->path());
            std::ranges::sort(entries);
            if (descending_)
                std::ranges::reverse(entries);
        }

        void next() override { ++position; }
        [[nodiscard]] bool isValid() const override { return position < entries.size(); }
        [[nodiscard]] std::string path() const override { return entries[position].second; }
        [[nodiscard]] std::string name() const override { return entries[position].first; }

    private:
        std::vector<std::pair<std::string, std::string>> entries;
        size_t position = 0;
    };

    bool descending;
};

}


template<typename TestType>
class CoordinationChangelogTest : public ::testing::Test
{
public:
    static constexpr bool enable_compression = TestType::enable_compression;
    std::string extension;

    DB::KeeperContextPtr keeper_context;
    LoggerPtr log{getLogger("CoordinationChangelogTest")};

    void SetUp() override
    {
        Poco::AutoPtr<Poco::ConsoleChannel> channel(new Poco::ConsoleChannel(std::cerr));
        Poco::Logger::root().setChannel(channel);
        Poco::Logger::root().setLevel("trace");

        auto settings = std::make_shared<DB::CoordinationSettings>();
        keeper_context = std::make_shared<DB::KeeperContext>(true, settings);
        keeper_context->setLocalLogsPreprocessed();
        extension = enable_compression ? ".zstd" : "";
    }

    void setLogDirectory(const std::string & path) { keeper_context->setLogDisk(std::make_shared<DB::DiskLocal>("LogDisk", path)); }
};

template <bool enable_compression_>
struct ChangelogTestParam
{
    static constexpr bool enable_compression = enable_compression_;
};

using ChangelogImplementation = testing::Types<ChangelogTestParam<true>, ChangelogTestParam<false>>;

TYPED_TEST_SUITE(CoordinationChangelogTest, ChangelogImplementation);

// Guards against pool_threads < max_peer_readers, which can pin every pool thread to a parked fill
// task and starve the commit reader. Plain TEST: exercises a free function, no changelog fixture needed.
TEST(ReadAheadSettingsValidation, RejectsPoolThreadsBelowMaxPeerReaders)
{
    DB::ReadAheadSettings settings;
    settings.max_peer_readers = 8;
    settings.pool_threads = 4;

    EXPECT_THROW(DB::validateReadAheadSettings(settings), DB::Exception);

    // Equal to max_peer_readers is the minimum accepted explicit value.
    settings.pool_threads = 8;
    EXPECT_NO_THROW(DB::validateReadAheadSettings(settings));

    // Above max_peer_readers is accepted.
    settings.pool_threads = 16;
    EXPECT_NO_THROW(DB::validateReadAheadSettings(settings));

    // 0 means "derive from max_peer_readers" and is always accepted.
    settings.pool_threads = 0;
    EXPECT_NO_THROW(DB::validateReadAheadSettings(settings));
}

// commit_logs_cache_size_threshold is OBSOLETE but must map onto log_readahead_commit_window_bytes
// when the latter isn't itself set.
TEST(CoordinationSettingsLoadFromConfig, MapsObsoleteCommitLogsCacheSizeThreshold)
{
    const auto make_config = []
    {
        Poco::AutoPtr<Poco::Util::MapConfiguration> config = new Poco::Util::MapConfiguration;
        config->setString("keeper_server.coordination_settings", "");
        return config;
    };

    const auto get_commit_window_bytes_from_config = [](const auto & config)
    {
        DB::CoordinationSettings settings;
        settings.loadFromConfig("keeper_server.coordination_settings", *config);
        return settings[DB::CoordinationSetting::log_readahead_commit_window_bytes];
    };

    {
        SCOPED_TRACE("only old setting set, to 0");
        auto config = make_config();
        config->setString("keeper_server.coordination_settings.commit_logs_cache_size_threshold", "0");
        EXPECT_EQ(get_commit_window_bytes_from_config(config), 0u);
    }

    {
        SCOPED_TRACE("both settings set, new wins");
        auto config = make_config();
        config->setString("keeper_server.coordination_settings.commit_logs_cache_size_threshold", "0");
        config->setString("keeper_server.coordination_settings.log_readahead_commit_window_bytes", "1048576");
        EXPECT_EQ(get_commit_window_bytes_from_config(config), 1048576u);
    }

    {
        SCOPED_TRACE("neither setting set, default");
        auto config = make_config();
        EXPECT_EQ(get_commit_window_bytes_from_config(config), 16ull * 1024 * 1024);
    }
}

TEST(ChangelogValidRuns, ForwardGapAfterCompactionStartsNewRun)
{
    /// Regression: compaction drops pending locations below its new start before refreshCache folds
    /// them in, so the next located record has a forward gap. It must open a fresh run, not throw.
    DB::ChangelogFileDescription::ValidRuns runs;
    runs.addLocatedRecord(1597, /*position=*/0, /*size_in_file=*/10);
    runs.addLocatedRecord(1598, /*position=*/10, /*size_in_file=*/10);

    /// end_index is now 1599; index 1600 skips the compacted 1599.
    EXPECT_NO_THROW(runs.addLocatedRecord(1600, /*position=*/30, /*size_in_file=*/10));

    ASSERT_EQ(runs.runs.size(), 2u);
    EXPECT_EQ(runs.runs[0].first_index, 1597u);
    EXPECT_EQ(runs.runs[0].start_position, 0u);
    EXPECT_EQ(runs.runs[1].first_index, 1600u);
    EXPECT_EQ(runs.runs[1].start_position, 30u);
    EXPECT_EQ(runs.end_index, 1601u);
    EXPECT_EQ(runs.end_position, 40u);
}

/// Not built under ASan, TSan or MSan: their runtimes replace `operator new`, so
/// `Memory::trackMemory` never runs and the tracker has nothing to report.
#if !defined(ADDRESS_SANITIZER) && !defined(THREAD_SANITIZER) && !defined(MEMORY_SANITIZER)

/// The cache's accounting is only worth having if it matches what the allocator actually hands out.
/// Add a few entries to a `LogEntryStorage` on a thread of its own and compare the size it charges
/// against a memory tracker parented to that thread. `Memory::trackMemory` sizes an allocation
/// through the same `getActualAllocationSize` that `cachedLogEntryBytes` uses, so the two agree to
/// within tens of bytes whether or not the allocator rounds to size classes, and any future drift in
/// what a cached entry really costs shows up here.
TEST(CachedLogEntryBytes, MatchesTrackedAllocation)
{
    struct Measurement
    {
        Int64 tracked = 0;
        size_t charged = 0;
        size_t expected = 0;
    };

    /// Every entry gets the same term, so `log_term_infos` does not grow while measuring.
    const auto make_entry = [](size_t payload_size)
    {
        auto payload = nuraft::buffer::alloc(payload_size);
        /// `buffer::alloc` leaves the payload uninitialized while `log_entry` checksums it, which
        /// MSan reports. Real entries always carry written content; the contents are irrelevant here,
        /// only the allocation is.
        memset(payload->data_begin(), 0, payload_size);
        return nuraft::cs_new<nuraft::log_entry>(/*term=*/1, payload, nuraft::log_val_type::app_log);
    };

    /// Entries must live and die on the measuring thread: a free elsewhere is charged to that other
    /// thread's tracker, and an own `ThreadStatus` keeps this independent of whatever
    /// `current_thread` the rest of `unit_tests_dbms` has set up.
    const auto measure = [&](size_t payload_size, size_t count)
    {
        Measurement measurement;

        std::thread measured([&]
        {
            /// Built before the tracker is attached, so its own allocations are not measured.
            auto keeper_context = makeKeeperContext(/*use_lsmt_storage=*/false);
            DB::LogEntryStorage storage(
                DB::LogFileSettings{.latest_logs_cache_size_threshold = 0},
                DB::ReadAheadSettings{},
                keeper_context);

            /// The first entry of a fresh storage also pays for the first block of `log_term_infos`,
            /// a `std::deque` whose block is 4 KiB no matter how many entries follow. That cost is
            /// per storage rather than per entry, so it is paid here, outside the measured window.
            storage.addEntry(1, make_entry(payload_size));
            DB::KeeperLogInfo log_info_before;
            storage.getKeeperLogInfo(log_info_before);

            DB::ThreadStatus thread_status;
            auto & thread_tracker = DB::CurrentThread::get().memory_tracker;
            MemoryTracker scope_tracker(
                &total_memory_tracker, VariableContext::Process, /*log_peak_memory_usage_in_destructor=*/false);
            MemoryTracker * prev_parent = thread_tracker.getParent();
            Int64 prev_untracked_limit = DB::CurrentThread::get().untracked_memory_limit;

            /// Whatever the `ThreadStatus` constructor deferred must not land on `scope_tracker`.
            DB::CurrentThread::flushUntrackedMemory();
            SCOPE_EXIT_SAFE({
                DB::CurrentThread::flushUntrackedMemory();
                DB::CurrentThread::get().untracked_memory_limit = prev_untracked_limit;
                thread_tracker.setParent(prev_parent);
            });

            /// Without this these small allocations are batched below the default 4 MiB and never
            /// reach the tracker at all.
            DB::CurrentThread::get().untracked_memory_limit = 1;
            thread_tracker.setParent(&scope_tracker);

            for (size_t i = 0; i < count; ++i)
            {
                auto entry = make_entry(payload_size);
                measurement.expected += DB::cachedLogEntryBytes(entry);
                storage.addEntry(2 + i, entry);
            }

            DB::CurrentThread::flushUntrackedMemory();
            measurement.tracked = scope_tracker.get();

            DB::KeeperLogInfo log_info_after;
            storage.getKeeperLogInfo(log_info_after);
            measurement.charged = log_info_after.latest_logs_cache_size - log_info_before.latest_logs_cache_size;
        });
        measured.join();

        return measurement;
    };

    /// The two sides cannot agree exactly at these counts, because the accounting charges one bucket
    /// slot per entry while `unordered_map` allocates its bucket array in steps: a single entry can
    /// be charged 8 bytes it has not allocated yet, and the entry that triggers a rehash allocates
    /// more than it is charged. Both are tens of bytes, far below the hundreds per entry that
    /// payload-only accounting used to miss.
    constexpr Int64 unaccounted_slack = 128;

    for (size_t payload_size : {64UL, 500UL, 4096UL})
    {
        for (size_t count : {1UL, 2UL, 3UL})
        {
            SCOPED_TRACE(fmt::format("payload_size={} count={}", payload_size, count));

            const Measurement measurement = measure(payload_size, count);

            /// The storage charges exactly what `cachedLogEntryBytes` says, nothing else.
            EXPECT_EQ(measurement.charged, measurement.expected);

            EXPECT_LE(std::abs(measurement.tracked - static_cast<Int64>(measurement.charged)), unaccounted_slack)
                << "cache charges " << measurement.charged << " bytes while the allocator handed out "
                << measurement.tracked;
        }
    }
}

#endif

TEST_P(CoordinationTestWithCompression, ChangelogTestSimple)
{
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);
    auto entry = getLogEntry("hello world", 77);
    changelog.append(entry);
    changelog.end_of_append_batch(0, 0);

    EXPECT_EQ(changelog.next_slot(), 2);
    EXPECT_EQ(changelog.start_index(), 1);
    EXPECT_EQ(changelog.last_entry()->get_term(), 77);
    EXPECT_EQ(changelog.entry_at(1)->get_term(), 77);
    EXPECT_EQ(changelog.log_entries(1, 2)->size(), 1);
}

TEST_P(CoordinationTestWithCompression, ChangelogTestFlushThrottling)
{
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 1000},
        DB::FlushSettings{.max_flush_batch_size = 1000, .min_time_between_fsyncs_ms = 100},
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);

    Stopwatch watch;

    /// The first flush is not throttled.
    auto entry = getLogEntry("hello world", 77);
    changelog.append(entry);
    EXPECT_TRUE(changelog.flush());

    /// The second flush must not start earlier than min_time_between_fsyncs_ms
    /// after the start of the first one.
    changelog.append(entry);
    EXPECT_TRUE(changelog.flush());

    EXPECT_GE(watch.elapsedMilliseconds(), 100);
}

/// A failed preallocation (e.g. `ENOSPC`) fails the batch, but must leave the writer usable:
/// the next append retries the preallocation. Previously the append completion thread
/// finalized the writer without holding the writer lock, and the next append dereferenced
/// the destroyed file buffer.
TEST_P(CoordinationTestWithCompression, ChangelogTestAppendAfterPreallocationFailure)
{
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{
            .force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 1000, .max_size = 1024 * 1024},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);

    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_preallocate_no_space);

    auto entry = getLogEntry("hello world", 77);
    changelog.append(entry);
    EXPECT_FALSE(changelog.flush());

    for (size_t i = 0; i < 10; ++i)
    {
        changelog.append(entry);
        EXPECT_TRUE(changelog.flush());
    }
}

TEST_P(CoordinationTestWithCompression, ChangelogTestFile)
{
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);
    auto entry = getLogEntry("hello world", 77);
    changelog.append(entry);
    changelog.end_of_append_batch(0, 0);

    waitDurableLogs(changelog);

    EXPECT_TRUE(fs::exists("./logs/changelog_1_5.bin" + this->extension));
    for (const auto & p : fs::directory_iterator("./logs"))
        EXPECT_EQ(p.path(), "./logs/changelog_1_5.bin" + this->extension);

    changelog.append(entry);
    changelog.append(entry);
    changelog.append(entry);
    changelog.append(entry);
    changelog.append(entry);
    changelog.end_of_append_batch(0, 0);

    waitDurableLogs(changelog);

    EXPECT_TRUE(fs::exists("./logs/changelog_1_5.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin" + this->extension));
}

TEST_P(CoordinationTestWithCompression, ChangelogReadWrite)
{
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 1000},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);

    for (size_t i = 0; i < 10; ++i)
    {
        auto entry = getLogEntry("hello world", i * 10);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);

    EXPECT_EQ(changelog.size(), 10);

    waitDurableLogs(changelog);

    DB::KeeperLogStore changelog_reader(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 1000},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog_reader.init(0, 0);
    EXPECT_EQ(changelog_reader.size(), 10);
    EXPECT_EQ(changelog_reader.last_entry()->get_term(), changelog.last_entry()->get_term());
    EXPECT_EQ(changelog_reader.start_index(), changelog.start_index());
    EXPECT_EQ(changelog_reader.next_slot(), changelog.next_slot());

    for (size_t i = 0; i < 10; ++i)
        EXPECT_EQ(changelog_reader.entry_at(i + 1)->get_term(), changelog.entry_at(i + 1)->get_term());

    auto entries_from_range_read = changelog_reader.log_entries(1, 11);
    auto entries_from_range = changelog.log_entries(1, 11);
    EXPECT_EQ(entries_from_range_read->size(), entries_from_range->size());
    EXPECT_EQ(10, entries_from_range->size());
}

#if USE_SSL
/// Without `force_sync`, a flush on `DiskEncrypted` must still pass the encrypted records to the file.
TEST_P(CoordinationTestWithCompression, ChangelogTestEncryptedDisk)
{
    ChangelogDirTest test("./logs");
    auto disk_settings = std::make_unique<DB::DiskEncryptedSettings>();
    disk_settings->wrapped_disk = std::make_shared<DB::DiskLocal>("LogDisk", "./logs");
    disk_settings->current_algorithm = DB::FileEncryption::Algorithm::AES_128_CTR;
    disk_settings->current_key = DB::SecretString(16, 'k');
    disk_settings->current_key_fingerprint = DB::FileEncryption::calculateKeyFingerprint(disk_settings->current_key);
    disk_settings->all_keys[disk_settings->current_key_fingerprint] = disk_settings->current_key;
    this->keeper_context->setLogDisk(std::make_shared<DB::DiskEncrypted>("EncryptedLogDisk", std::move(disk_settings)));

    DB::LogFileSettings settings{
        .force_sync = false, .compress_logs = this->enable_compression, .latest_logs_cache_entry_count_threshold = 1};

    /// Appends 10 entries and reads the second of them, which is not in the cache anymore if the log is uncompressed.
    const auto append_and_read = [](DB::KeeperLogStore & changelog, size_t first_term)
    {
        const auto first_index = changelog.next_slot();
        for (size_t i = 0; i < 10; ++i)
        {
            auto entry = getLogEntry("hello world", first_term + i);
            changelog.append(entry);
        }
        changelog.end_of_append_batch(0, 0);
        waitDurableLogs(changelog);
        changelog.end_of_append_batch(0, 0);
        EXPECT_EQ(changelog.entry_at(first_index + 1)->get_term(), first_term + 1);
    };

    {
        DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.init(0, 0);
        append_and_read(changelog, 100);

        /// The writer is still open, so the reader gets only what a killed process would leave in the file.
        DB::KeeperLogStore changelog_reader(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog_reader.init(0, 0);
        EXPECT_EQ(changelog_reader.size(), 10);
    }

    /// The positions of the entries appended after a restart must count what the file already had.
    DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    changelog.init(0, 0);
    append_and_read(changelog, 200);
}
#endif

TEST_P(CoordinationTestWithCompression, ChangelogWriteAt)
{

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 1000},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);
    for (size_t i = 0; i < 10; ++i)
    {
        auto entry = getLogEntry("hello world", i * 10);
        changelog.append(entry);
    }

    changelog.end_of_append_batch(0, 0);
    EXPECT_EQ(changelog.size(), 10);

    auto entry = getLogEntry("writer", 77);
    changelog.write_at(7, entry);
    changelog.end_of_append_batch(0, 0);

    waitDurableLogs(changelog);

    EXPECT_EQ(changelog.size(), 7);
    EXPECT_EQ(changelog.last_entry()->get_term(), 77);
    EXPECT_EQ(changelog.entry_at(7)->get_term(), 77);
    EXPECT_EQ(changelog.next_slot(), 8);

    DB::KeeperLogStore changelog_reader(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 1000},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog_reader.init(0, 0);

    EXPECT_EQ(changelog_reader.size(), changelog.size());
    EXPECT_EQ(changelog_reader.last_entry()->get_term(), changelog.last_entry()->get_term());
    EXPECT_EQ(changelog_reader.start_index(), changelog.start_index());
    EXPECT_EQ(changelog_reader.next_slot(), changelog.next_slot());
}


TEST_P(CoordinationTestWithCompression, ChangelogTestAppendAfterRead)
{

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);
    for (size_t i = 0; i < 7; ++i)
    {
        auto entry = getLogEntry("hello world", i * 10);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);

    EXPECT_EQ(changelog.size(), 7);

    waitDurableLogs(changelog);

    EXPECT_TRUE(fs::exists("./logs/changelog_1_5.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin" + this->extension));

    DB::KeeperLogStore changelog_reader(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog_reader.init(0, 0);

    EXPECT_EQ(changelog_reader.size(), 7);
    for (size_t i = 7; i < 10; ++i)
    {
        auto entry = getLogEntry("hello world", i * 10);
        changelog_reader.append(entry);
    }
    changelog_reader.end_of_append_batch(0, 0);
    EXPECT_EQ(changelog_reader.size(), 10);

    waitDurableLogs(changelog_reader);
    EXPECT_TRUE(fs::exists("./logs/changelog_1_5.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin" + this->extension));

    size_t logs_count = 0;
    for (const auto & _ [[maybe_unused]] : fs::directory_iterator("./logs"))
        logs_count++;

    EXPECT_EQ(logs_count, 2);

    auto entry = getLogEntry("someentry", 77);
    changelog_reader.append(entry);
    changelog_reader.end_of_append_batch(0, 0);
    EXPECT_EQ(changelog_reader.size(), 11);

    waitDurableLogs(changelog_reader);

    EXPECT_TRUE(fs::exists("./logs/changelog_1_5.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_11_15.bin" + this->extension));

    logs_count = 0;
    for (const auto & _ [[maybe_unused]] : fs::directory_iterator("./logs"))
        logs_count++;

    EXPECT_EQ(logs_count, 3);
}

namespace
{

}

TEST_P(CoordinationTestWithCompression, ChangelogTestCompaction)
{

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);

    for (size_t i = 0; i < 3; ++i)
    {
        auto entry = getLogEntry("hello world", i * 10);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);

    waitDurableLogs(changelog);

    EXPECT_EQ(changelog.size(), 3);

    this->keeper_context->setLastCommitIndex(2);
    changelog.compact(2);

    EXPECT_EQ(changelog.size(), 1);
    EXPECT_EQ(changelog.start_index(), 3);
    EXPECT_EQ(changelog.next_slot(), 4);
    EXPECT_EQ(changelog.last_entry()->get_term(), 20);
    // nothing should be deleted
    EXPECT_TRUE(fs::exists("./logs/changelog_1_5.bin" + this->extension));

    auto e1 = getLogEntry("hello world", 30);
    changelog.append(e1);
    auto e2 = getLogEntry("hello world", 40);
    changelog.append(e2);
    auto e3 = getLogEntry("hello world", 50);
    changelog.append(e3);
    auto e4 = getLogEntry("hello world", 60);
    changelog.append(e4);
    changelog.end_of_append_batch(0, 0);

    waitDurableLogs(changelog);

    EXPECT_TRUE(fs::exists("./logs/changelog_1_5.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin" + this->extension));

    this->keeper_context->setLastCommitIndex(6);
    changelog.compact(6);
    std::this_thread::sleep_for(std::chrono::microseconds(1000));

    assertFileDeleted("./logs/changelog_1_5.bin" + this->extension);
    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin" + this->extension));

    EXPECT_EQ(changelog.size(), 1);
    EXPECT_EQ(changelog.start_index(), 7);
    EXPECT_EQ(changelog.next_slot(), 8);
    EXPECT_EQ(changelog.last_entry()->get_term(), 60);
    /// And we able to read it
    DB::KeeperLogStore changelog_reader(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog_reader.init(6, 0);

    EXPECT_EQ(changelog_reader.size(), 1);
    EXPECT_EQ(changelog_reader.start_index(), 7);
    EXPECT_EQ(changelog_reader.next_slot(), 8);
    EXPECT_EQ(changelog_reader.last_entry()->get_term(), 60);
}

TEST_P(CoordinationTestWithCompression, ChangelogTestCompactPastLastEntryWaitsForQueuedAppends)
{
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const DB::LogFileSettings settings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5};

    DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    changelog.init(0, 0);

    for (size_t i = 1; i <= 2; ++i)
    {
        auto entry = getLogEntry("hello world", i);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    /// The write thread stops before writing entry 3, so 3, 4 and their flush stay queued.
    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_write_thread_before_append);
    for (size_t i = 3; i <= 4; ++i)
    {
        auto entry = getLogEntry("hello world", i);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_changelog_write_thread_before_append);

    /// A follower installing a snapshot at 7 compacts past its last entry and removes the active file.
    auto compacted = std::async(std::launch::async, [&] { changelog.compact(7); });
    SCOPE_EXIT(DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_write_thread_before_append));

    EXPECT_EQ(compacted.wait_for(std::chrono::milliseconds(100)), std::future_status::timeout);

    DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_write_thread_before_append);
    compacted.get();

    for (size_t i = 8; i <= 9; ++i)
    {
        auto entry = getLogEntry("hello world", i);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    EXPECT_EQ(changelog.start_index(), 8);
    EXPECT_EQ(changelog.next_slot(), 10);

    assertFileDeleted("./logs/changelog_1_5.bin" + this->extension);
    EXPECT_TRUE(fs::exists("./logs/changelog_8_12.bin" + this->extension));

    DB::KeeperLogStore changelog_reader(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    changelog_reader.init(7, /*logs_to_keep=*/10);

    EXPECT_EQ(changelog_reader.start_index(), 8);
    EXPECT_EQ(changelog_reader.next_slot(), 10);
    EXPECT_EQ(changelog_reader.size(), 2);
    EXPECT_EQ(changelog_reader.entry_at(8)->get_term(), 8);
    EXPECT_EQ(changelog_reader.entry_at(9)->get_term(), 9);
}

TEST_P(CoordinationTestWithCompression, ChangelogTestBatchOperations)
{

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);
    for (size_t i = 0; i < 10; ++i)
    {
        auto entry = getLogEntry(std::to_string(i) + "_hello_world", i * 10);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);

    EXPECT_EQ(changelog.size(), 10);

    waitDurableLogs(changelog);

    auto entries = changelog.pack(1, 5);

    DB::KeeperLogStore apply_changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    apply_changelog.init(0, 0);

    for (size_t i = 0; i < 10; ++i)
    {
        EXPECT_EQ(apply_changelog.entry_at(i + 1)->get_term(), i * 10);
    }
    EXPECT_EQ(apply_changelog.size(), 10);

    apply_changelog.apply_pack(8, *entries);
    apply_changelog.end_of_append_batch(0, 0);

    EXPECT_EQ(apply_changelog.size(), 12);
    EXPECT_EQ(apply_changelog.start_index(), 1);
    EXPECT_EQ(apply_changelog.next_slot(), 13);

    for (size_t i = 0; i < 7; ++i)
    {
        EXPECT_EQ(apply_changelog.entry_at(i + 1)->get_term(), i * 10);
    }

    EXPECT_EQ(apply_changelog.entry_at(8)->get_term(), 0);
    EXPECT_EQ(apply_changelog.entry_at(9)->get_term(), 10);
    EXPECT_EQ(apply_changelog.entry_at(10)->get_term(), 20);
    EXPECT_EQ(apply_changelog.entry_at(11)->get_term(), 30);
    EXPECT_EQ(apply_changelog.entry_at(12)->get_term(), 40);
}

TEST_P(CoordinationTestWithCompression, ChangelogTestBatchOperationsEmpty)
{

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    nuraft::ptr<nuraft::buffer> entries;
    {
        DB::KeeperLogStore changelog(
            DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        changelog.init(0, 0);
        for (size_t i = 0; i < 10; ++i)
        {
            auto entry = getLogEntry(std::to_string(i) + "_hello_world", i * 10);
            changelog.append(entry);
        }
        changelog.end_of_append_batch(0, 0);

        EXPECT_EQ(changelog.size(), 10);

        waitDurableLogs(changelog);

        entries = changelog.pack(5, 5);
    }

    ChangelogDirTest test1("./logs1");
    this->setLogDirectory("./logs1");
    DB::KeeperLogStore changelog_new(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog_new.init(0, 0);
    EXPECT_EQ(changelog_new.size(), 0);

    changelog_new.apply_pack(5, *entries);
    changelog_new.end_of_append_batch(0, 0);

    EXPECT_EQ(changelog_new.size(), 5);
    EXPECT_EQ(changelog_new.start_index(), 5);
    EXPECT_EQ(changelog_new.next_slot(), 10);

    for (size_t i = 4; i < 9; ++i)
        EXPECT_EQ(changelog_new.entry_at(i + 1)->get_term(), i * 10);

    auto e = getLogEntry("hello_world", 110);
    changelog_new.append(e);
    changelog_new.end_of_append_batch(0, 0);

    EXPECT_EQ(changelog_new.size(), 6);
    EXPECT_EQ(changelog_new.start_index(), 5);
    EXPECT_EQ(changelog_new.next_slot(), 11);

    waitDurableLogs(changelog_new);

    DB::KeeperLogStore changelog_reader(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog_reader.init(5, 0);
}

TEST_P(CoordinationTestWithCompression, ChangelogTestBatchOperationsInvalidSize)
{
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);
    auto entry = getLogEntry("hello_world", 10);
    changelog.append(entry);
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    /// A pack of one entry holds the entry count, the entry size and the entry itself. A peer controls the size,
    /// so only the size is rewritten here.
    auto entries = changelog.pack(1, 1);
    const auto entry_size = static_cast<int32_t>(entries->size() - 2 * sizeof(int32_t));
    auto apply_with_size = [&](int32_t size)
    {
        entries->pos(sizeof(int32_t));
        entries->put(size);
        changelog.apply_pack(2, *entries);
    };

    /// On master a size past the entry over-reads the pack in `nuraft::buffer::get` and a negative size
    /// wraps the allocation size in `nuraft::buffer::alloc`.
    EXPECT_THROW(apply_with_size(entry_size + 1), DB::Exception);
    EXPECT_THROW(apply_with_size(-1), DB::Exception);
    EXPECT_EQ(changelog.next_slot(), 2);

    apply_with_size(entry_size);
    changelog.apply_pack(3, *changelog.pack(1, 0));
    changelog.end_of_append_batch(0, 0);
    EXPECT_EQ(changelog.next_slot(), 3);
    EXPECT_EQ(changelog.entry_at(2)->get_term(), 10);
}


TEST_P(CoordinationTestWithCompression, ChangelogTestWriteAtPreviousFile)
{

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);

    for (size_t i = 0; i < 33; ++i)
    {
        auto entry = getLogEntry(std::to_string(i) + "_hello_world", i * 10);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);

    waitDurableLogs(changelog);

    EXPECT_TRUE(fs::exists("./logs/changelog_1_5.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_11_15.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_16_20.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_21_25.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_26_30.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_31_35.bin" + this->extension));

    EXPECT_EQ(changelog.size(), 33);

    auto e1 = getLogEntry("helloworld", 5555);
    changelog.write_at(7, e1);

    /// writeAt must unlink superseded segments before the rewrite can be appended/acked (#112101).
    EXPECT_TRUE(fs::exists("./logs/changelog_1_5.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin" + this->extension));
    EXPECT_FALSE(fs::exists("./logs/changelog_11_15.bin" + this->extension));
    EXPECT_FALSE(fs::exists("./logs/changelog_16_20.bin" + this->extension));
    EXPECT_FALSE(fs::exists("./logs/changelog_21_25.bin" + this->extension));
    EXPECT_FALSE(fs::exists("./logs/changelog_26_30.bin" + this->extension));
    EXPECT_FALSE(fs::exists("./logs/changelog_31_35.bin" + this->extension));

    changelog.end_of_append_batch(0, 0);
    EXPECT_EQ(changelog.size(), 7);
    EXPECT_EQ(changelog.start_index(), 1);
    EXPECT_EQ(changelog.next_slot(), 8);
    EXPECT_EQ(changelog.last_entry()->get_term(), 5555);

    waitDurableLogs(changelog);

    DB::KeeperLogStore changelog_read(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog_read.init(0, 0);
    EXPECT_EQ(changelog_read.size(), 7);
    EXPECT_EQ(changelog_read.start_index(), 1);
    EXPECT_EQ(changelog_read.next_slot(), 8);
    EXPECT_EQ(changelog_read.last_entry()->get_term(), 5555);
}

TEST_P(CoordinationTestWithCompression, ChangelogTestWriteAtFileBorder)
{

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);

    for (size_t i = 0; i < 33; ++i)
    {
        auto entry = getLogEntry(std::to_string(i) + "_hello_world", i * 10);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);

    waitDurableLogs(changelog);

    EXPECT_TRUE(fs::exists("./logs/changelog_1_5.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_11_15.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_16_20.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_21_25.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_26_30.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_31_35.bin" + this->extension));

    EXPECT_EQ(changelog.size(), 33);

    auto e1 = getLogEntry("helloworld", 5555);
    changelog.write_at(11, e1);
    changelog.end_of_append_batch(0, 0);
    EXPECT_EQ(changelog.size(), 11);
    EXPECT_EQ(changelog.start_index(), 1);
    EXPECT_EQ(changelog.next_slot(), 12);
    EXPECT_EQ(changelog.last_entry()->get_term(), 5555);

    waitDurableLogs(changelog);

    EXPECT_TRUE(fs::exists("./logs/changelog_1_5.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_11_15.bin" + this->extension));

    EXPECT_FALSE(fs::exists("./logs/changelog_16_20.bin" + this->extension));
    EXPECT_FALSE(fs::exists("./logs/changelog_21_25.bin" + this->extension));
    EXPECT_FALSE(fs::exists("./logs/changelog_26_30.bin" + this->extension));
    EXPECT_FALSE(fs::exists("./logs/changelog_31_35.bin" + this->extension));

    DB::KeeperLogStore changelog_read(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog_read.init(0, 0);
    EXPECT_EQ(changelog_read.size(), 11);
    EXPECT_EQ(changelog_read.start_index(), 1);
    EXPECT_EQ(changelog_read.next_slot(), 12);
    EXPECT_EQ(changelog_read.last_entry()->get_term(), 5555);
}

TEST_P(CoordinationTestWithCompression, ChangelogTestWriteAtAllFiles)
{

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);
    for (size_t i = 0; i < 33; ++i)
    {
        auto entry = getLogEntry(std::to_string(i) + "_hello_world", i * 10);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);

    waitDurableLogs(changelog);

    EXPECT_TRUE(fs::exists("./logs/changelog_1_5.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_11_15.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_16_20.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_21_25.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_26_30.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_31_35.bin" + this->extension));

    EXPECT_EQ(changelog.size(), 33);

    auto e1 = getLogEntry("helloworld", 5555);
    changelog.write_at(1, e1);
    changelog.end_of_append_batch(0, 0);
    EXPECT_EQ(changelog.size(), 1);
    EXPECT_EQ(changelog.start_index(), 1);
    EXPECT_EQ(changelog.next_slot(), 2);
    EXPECT_EQ(changelog.last_entry()->get_term(), 5555);

    waitDurableLogs(changelog);

    EXPECT_TRUE(fs::exists("./logs/changelog_1_5.bin" + this->extension));

    EXPECT_FALSE(fs::exists("./logs/changelog_6_10.bin" + this->extension));
    EXPECT_FALSE(fs::exists("./logs/changelog_11_15.bin" + this->extension));
    EXPECT_FALSE(fs::exists("./logs/changelog_16_20.bin" + this->extension));
    EXPECT_FALSE(fs::exists("./logs/changelog_21_25.bin" + this->extension));
    EXPECT_FALSE(fs::exists("./logs/changelog_26_30.bin" + this->extension));
    EXPECT_FALSE(fs::exists("./logs/changelog_31_35.bin" + this->extension));
}

TEST_P(CoordinationTestWithCompression, ChangelogTestStartNewLogAfterRead)
{

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);

    for (size_t i = 0; i < 35; ++i)
    {
        auto entry = getLogEntry(std::to_string(i) + "_hello_world", i * 10);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    EXPECT_EQ(changelog.size(), 35);

    waitDurableLogs(changelog);
    EXPECT_TRUE(fs::exists("./logs/changelog_1_5.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_11_15.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_16_20.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_21_25.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_26_30.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_31_35.bin" + this->extension));
    EXPECT_FALSE(fs::exists("./logs/changelog_36_40.bin" + this->extension));

    DB::KeeperLogStore changelog_reader(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog_reader.init(0, 0);

    auto entry = getLogEntry("36_hello_world", 360);
    changelog_reader.append(entry);
    changelog_reader.end_of_append_batch(0, 0);

    EXPECT_EQ(changelog_reader.size(), 36);

    waitDurableLogs(changelog_reader);
    EXPECT_TRUE(fs::exists("./logs/changelog_1_5.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_11_15.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_16_20.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_21_25.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_26_30.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_31_35.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_36_40.bin" + this->extension));
}

TEST_P(CoordinationTestWithCompression, ChangelogTestReuseEmptyLogWithOtherCompression)
{
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const DB::LogFileSettings settings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5};

    {
        DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.init(0, 0);
        for (size_t i = 0; i < 5; ++i)
        {
            auto entry = getLogEntry(std::to_string(i) + "_hello_world", i * 10);
            changelog.append(entry);
        }
        changelog.end_of_append_batch(0, 0);
        waitDurableLogs(changelog);
    }
    EXPECT_TRUE(fs::exists("./logs/changelog_1_5.bin" + this->extension));
    EXPECT_FALSE(fs::exists("./logs/changelog_6_10.bin" + this->extension));

    /// An empty successor left by a rotation that ran with the other value of `compress_logs`.
    const std::string other_extension = this->enable_compression ? "" : ".zstd";
    const std::string stale_successor = "./logs/changelog_6_10.bin" + other_extension;
    std::ofstream(stale_successor, std::ios::binary).close();
    ASSERT_TRUE(fs::exists(stale_successor));

    {
        DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.init(0, 0);
        EXPECT_EQ(changelog.size(), 5);
        auto entry = getLogEntry("acknowledged", 60);
        changelog.append(entry);
        changelog.end_of_append_batch(0, 0);
        waitDurableLogs(changelog);
        EXPECT_EQ(changelog.size(), 6);
    }

    /// The file keeps the encoding of its extension, so the stale successor holds the entry.
    EXPECT_TRUE(fs::exists(stale_successor));
    EXPECT_FALSE(fs::exists("./logs/changelog_6_10.bin" + this->extension));

    DB::KeeperLogStore changelog_reader(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    changelog_reader.init(0, 0);
    EXPECT_EQ(changelog_reader.size(), 6);
    EXPECT_EQ(changelog_reader.last_entry()->get_term(), 60);
}

TEST_P(CoordinationTestWithCompression, ChangelogTestWriteAtAfterCompressionChange)
{
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const auto make_settings = [](bool compress_logs)
    { return DB::LogFileSettings{.force_sync = true, .compress_logs = compress_logs, .rotate_interval = 5}; };

    {
        DB::KeeperLogStore changelog(make_settings(this->enable_compression), DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.init(0, 0);
        for (size_t i = 0; i < 8; ++i)
        {
            auto entry = getLogEntry(std::to_string(i) + "_hello_world", (i + 1) * 10);
            changelog.append(entry);
        }
        changelog.end_of_append_batch(0, 0);
        waitDurableLogs(changelog);
    }

    /// The rewrite goes into the first changelog, which keeps the encoding of its extension whatever the setting is.
    {
        DB::KeeperLogStore changelog(make_settings(!this->enable_compression), DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.init(0, 0);
        EXPECT_EQ(changelog.size(), 8);
        auto entry = getLogEntry("rewritten", 5555);
        changelog.write_at(3, entry);
        changelog.end_of_append_batch(0, 0);
        waitDurableLogs(changelog);
    }

    DB::KeeperLogStore changelog_reader(make_settings(!this->enable_compression), DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    changelog_reader.init(0, 0);
    EXPECT_EQ(changelog_reader.size(), 3);
    EXPECT_EQ(changelog_reader.next_slot(), 4);
    EXPECT_EQ(changelog_reader.entry_at(1)->get_term(), 10);
    EXPECT_EQ(changelog_reader.entry_at(2)->get_term(), 20);
    EXPECT_EQ(changelog_reader.entry_at(3)->get_term(), 5555);
}

namespace
{
void assertBrokenFileRemoved(const fs::path & directory, const fs::path & filename)
{
    EXPECT_FALSE(fs::exists(directory / filename));
    // broken files are sent to the detached/{timestamp} folder
    // we don't know timestamp so we iterate all of them
    for (const auto & dir_entry : fs::recursive_directory_iterator(directory / "detached"))
    {
        if (dir_entry.path().filename() == filename)
            return;
    }

    FAIL() << "Broken log " << filename << " was not moved to the detached folder";
}

}

TEST_P(CoordinationTestWithCompression, ChangelogTestReadAfterBrokenTruncate)
{
    static const fs::path log_folder{"./logs"};


    ChangelogDirTest test(log_folder);
    this->setLogDirectory(log_folder);

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);

    for (size_t i = 0; i < 35; ++i)
    {
        auto entry = getLogEntry(std::to_string(i) + "_hello_world", i * 10);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    EXPECT_EQ(changelog.size(), 35);

    waitDurableLogs(changelog);
    EXPECT_TRUE(fs::exists("./logs/changelog_1_5.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_11_15.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_16_20.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_21_25.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_26_30.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_31_35.bin" + this->extension));

    DB::WriteBufferFromFile plain_buf(
        "./logs/changelog_11_15.bin" + this->extension, DB::DBMS_DEFAULT_BUFFER_SIZE, O_APPEND | O_CREAT | O_WRONLY);
    plain_buf.truncate(0);
    plain_buf.finalize();

    {
        DB::KeeperLogStore changelog_reader(
            DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        ASSERT_THROW(changelog_reader.init(0, 0), DB::Exception);
    }

    fs::remove(log_folder / ("changelog_16_20.bin" + this->extension));
    fs::remove(log_folder / ("changelog_21_25.bin" + this->extension));
    fs::remove(log_folder / ("changelog_26_30.bin" + this->extension));
    fs::remove(log_folder / ("changelog_31_35.bin" + this->extension));

    DB::KeeperLogStore changelog_reader(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog_reader.init(0, 0);
    EXPECT_EQ(changelog_reader.size(), 10);
    EXPECT_EQ(changelog_reader.last_entry()->get_term(), 90);

    EXPECT_TRUE(fs::exists("./logs/changelog_1_5.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_11_15.bin" + this->extension));

    auto entry = getLogEntry("h", 7777);
    changelog_reader.append(entry);
    changelog_reader.end_of_append_batch(0, 0);
    EXPECT_EQ(changelog_reader.size(), 11);
    EXPECT_EQ(changelog_reader.last_entry()->get_term(), 7777);

    waitDurableLogs(changelog_reader);

    EXPECT_TRUE(fs::exists("./logs/changelog_1_5.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_11_15.bin" + this->extension));

    DB::KeeperLogStore changelog_reader2(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog_reader2.init(0, 0);
    EXPECT_EQ(changelog_reader2.size(), 11);
    EXPECT_EQ(changelog_reader2.last_entry()->get_term(), 7777);
}

/// Truncating all entries
TEST_P(CoordinationTestWithCompression, ChangelogTestReadAfterBrokenTruncate2)
{

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 20},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);

    for (size_t i = 0; i < 35; ++i)
    {
        auto entry = getLogEntry(std::to_string(i) + "_hello_world", (i + 44) * 10);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);

    waitDurableLogs(changelog);
    EXPECT_TRUE(fs::exists("./logs/changelog_1_20.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_21_40.bin" + this->extension));

    DB::WriteBufferFromFile plain_buf(
        "./logs/changelog_1_20.bin" + this->extension, DB::DBMS_DEFAULT_BUFFER_SIZE, O_APPEND | O_CREAT | O_WRONLY);
    plain_buf.truncate(30);
    plain_buf.finalize();

    {
        DB::KeeperLogStore changelog_reader(
            DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 20},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        ASSERT_THROW(changelog_reader.init(0, 0), DB::Exception);
    }

    fs::remove("./logs/changelog_21_40.bin" + this->extension);

    DB::KeeperLogStore changelog_reader(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 20},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog_reader.init(0, 0);

    EXPECT_EQ(changelog_reader.size(), 0);
    EXPECT_TRUE(fs::exists("./logs/changelog_1_20.bin" + this->extension));
    auto entry = getLogEntry("hello_world", 7777);
    changelog_reader.append(entry);
    changelog_reader.end_of_append_batch(0, 0);

    waitDurableLogs(changelog_reader);

    EXPECT_EQ(changelog_reader.size(), 1);
    EXPECT_EQ(changelog_reader.last_entry()->get_term(), 7777);

    DB::KeeperLogStore changelog_reader2(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 1},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog_reader2.init(0, 0);
    EXPECT_EQ(changelog_reader2.size(), 1);
    EXPECT_EQ(changelog_reader2.last_entry()->get_term(), 7777);
}

/// Truncating only some entries from the end
/// For compressed logs we have no reliable way of knowing how many log entries were lost
/// after we truncate some bytes from the end
TEST_P(CoordinationTestWithCompression, ChangelogTestReadAfterBrokenTruncate3)
{
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = false, .rotate_interval = 20},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);

    for (size_t i = 0; i < 35; ++i)
    {
        auto entry = getLogEntry(std::to_string(i) + "_hello_world", (i + 44) * 10);
        changelog.append(entry);
    }

    changelog.end_of_append_batch(0, 0);

    waitDurableLogs(changelog);
    EXPECT_TRUE(fs::exists("./logs/changelog_1_20.bin"));
    EXPECT_TRUE(fs::exists("./logs/changelog_21_40.bin"));

    DB::WriteBufferFromFile plain_buf(
        "./logs/changelog_1_20.bin", DB::DBMS_DEFAULT_BUFFER_SIZE, O_APPEND | O_CREAT | O_WRONLY);
    plain_buf.truncate(plain_buf.size() - 30);
    plain_buf.finalize();

    DB::KeeperLogStore changelog_reader(
        DB::LogFileSettings{.force_sync = true, .compress_logs = false, .rotate_interval = 20},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog_reader.init(0, 0);

    EXPECT_EQ(changelog_reader.size(), 19);
    EXPECT_TRUE(fs::exists("./logs/changelog_1_20.bin"));
    assertBrokenFileRemoved("./logs", "changelog_21_40.bin");
    EXPECT_TRUE(fs::exists("./logs/changelog_20_39.bin"));
    auto entry = getLogEntry("hello_world", 7777);
    changelog_reader.append(entry);
    changelog_reader.end_of_append_batch(0, 0);

    waitDurableLogs(changelog_reader);

    EXPECT_EQ(changelog_reader.size(), 20);
    EXPECT_EQ(changelog_reader.last_entry()->get_term(), 7777);
}

namespace
{
/// Fails the first rename of `changelog_21_40.bin` with an I/O error.
class ChangelogRenameFailingDisk final : public DB::DiskLocal
{
public:
    using DB::DiskLocal::DiskLocal;

    void moveFile(const String & from_path, const String & to_path) override
    {
        if (fs::path(from_path).filename() == "changelog_21_40.bin" && !failed.exchange(true))
            DB::ErrnoException::throwWithErrno(
                DB::ErrorCodes::SYSTEM_ERROR, EIO, "Injected failure to rename {} to {}", from_path, to_path);
        DB::DiskLocal::moveFile(from_path, to_path);
    }

private:
    std::atomic<bool> failed{false};
};
}

/// Startup retires the changelogs after a broken one, and the writer then writes their indexes again. A changelog
/// that stayed at its path would bring back its stale entries in the middle of the log on the next restart.
TEST_P(CoordinationTestWithCompression, ChangelogTestFailedDetachAfterBrokenTruncate)
{
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    const DB::LogFileSettings log_file_settings{.force_sync = true, .compress_logs = false, .rotate_interval = 20};

    {
        DB::KeeperLogStore changelog(log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.init(0, 0);
        for (size_t i = 0; i < 35; ++i)
        {
            auto entry = getLogEntry(std::to_string(i) + "_hello_world", 1);
            changelog.append(entry);
        }
        changelog.end_of_append_batch(0, 0);
        waitDurableLogs(changelog);
    }

    DB::WriteBufferFromFile plain_buf("./logs/changelog_1_20.bin", DB::DBMS_DEFAULT_BUFFER_SIZE, O_APPEND | O_CREAT | O_WRONLY);
    plain_buf.truncate(plain_buf.size() - 30);
    plain_buf.finalize();

    this->keeper_context->setLogDisk(std::make_shared<ChangelogRenameFailingDisk>("LogDisk", "./logs"));
    {
        DB::KeeperLogStore changelog(log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        EXPECT_THROW(changelog.init(0, 0), DB::ErrnoException);
    }
    EXPECT_TRUE(fs::exists("./logs/changelog_21_40.bin"));

    {
        DB::KeeperLogStore changelog(log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.init(0, 0);
        EXPECT_EQ(changelog.size(), 19);
        assertBrokenFileRemoved("./logs", "changelog_21_40.bin");
        for (size_t i = 20; i <= 45; ++i)
        {
            auto entry = getLogEntry(std::to_string(i) + "_rewritten", 2);
            changelog.append(entry);
        }
        changelog.end_of_append_batch(0, 0);
        waitDurableLogs(changelog);
    }

    DB::KeeperLogStore changelog_reader(log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    changelog_reader.init(0, 0);
    EXPECT_EQ(changelog_reader.size(), 45);
    for (uint64_t index = 20; index <= 45; ++index)
        EXPECT_EQ(changelog_reader.entry_at(index)->get_term(), 2) << "index " << index;
}

TEST_P(CoordinationTestWithCompression, ChangelogTestMixedLogTypes)
{
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    std::vector<std::string> changelog_files;

    const auto verify_changelog_files = [&]
    {
        for (const auto & log_file : changelog_files)
            EXPECT_TRUE(fs::exists(log_file)) << "File " << log_file << " not found";
    };

    size_t last_term = 0;
    size_t log_size = 0;

    const auto append_log = [&](auto & changelog, const std::string & data, uint64_t term)
    {
        last_term = term;
        ++log_size;
        auto entry = getLogEntry(data, last_term);
        changelog.append(entry);
    };

    const auto verify_log_content = [&](const auto & changelog)
    {
        EXPECT_EQ(changelog.size(), log_size);
        EXPECT_EQ(changelog.last_entry()->get_term(), last_term);
    };

    {
        SCOPED_TRACE("Initial uncompressed log");
        DB::KeeperLogStore changelog(
            DB::LogFileSettings{.force_sync = true, .compress_logs = false, .rotate_interval = 20},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        changelog.init(0, 0);

        for (size_t i = 0; i < 35; ++i)
            append_log(changelog, std::to_string(i) + "_hello_world", (i+ 44) * 10);

        changelog.end_of_append_batch(0, 0);

        waitDurableLogs(changelog);
        changelog_files.push_back("./logs/changelog_1_20.bin");
        changelog_files.push_back("./logs/changelog_21_40.bin");
        verify_changelog_files();

        verify_log_content(changelog);
    }

    {
        SCOPED_TRACE("Compressed log");
        DB::KeeperLogStore changelog_compressed(
            DB::LogFileSettings{.force_sync = true, .compress_logs = true, .rotate_interval = 20},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        changelog_compressed.init(0, 0);

        verify_changelog_files();
        verify_log_content(changelog_compressed);

        append_log(changelog_compressed, "hello_world", 7777);
        changelog_compressed.end_of_append_batch(0, 0);

        waitDurableLogs(changelog_compressed);

        verify_log_content(changelog_compressed);

        changelog_files.push_back("./logs/changelog_36_55.bin.zstd");
        verify_changelog_files();
    }

    {
        SCOPED_TRACE("Final uncompressed log");
        DB::KeeperLogStore changelog(
            DB::LogFileSettings{.force_sync = true, .compress_logs = false, .rotate_interval = 20},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        changelog.init(0, 0);

        verify_changelog_files();
        verify_log_content(changelog);

        append_log(changelog, "hello_world", 7778);
        changelog.end_of_append_batch(0, 0);

        waitDurableLogs(changelog);

        verify_log_content(changelog);

        changelog_files.push_back("./logs/changelog_37_56.bin");
        verify_changelog_files();
    }
}

TEST_P(CoordinationTestWithCompression, ChangelogTestLostFiles)
{

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 20},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);

    for (size_t i = 0; i < 35; ++i)
    {
        auto entry = getLogEntry(std::to_string(i) + "_hello_world", (i + 44) * 10);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);

    waitDurableLogs(changelog);
    EXPECT_TRUE(fs::exists("./logs/changelog_1_20.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_21_40.bin" + this->extension));

    fs::remove("./logs/changelog_1_20.bin" + this->extension);

    DB::KeeperLogStore changelog_reader(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 20},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);

    ASSERT_THROW(changelog_reader.init(5, 0), DB::Exception);
}

TEST_P(CoordinationTestWithCompression, ChangelogTestLostFiles2)
{

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 10},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);

    for (size_t i = 0; i < 35; ++i)
    {
        auto entry = getLogEntry(std::to_string(i) + "_hello_world", (i + 44) * 10);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);

    waitDurableLogs(changelog);

    EXPECT_TRUE(fs::exists("./logs/changelog_1_10.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_11_20.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_21_30.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_31_40.bin" + this->extension));

    // we have a gap in our logs, we need to remove all the logs after the gap
    fs::remove("./logs/changelog_21_30.bin" + this->extension);

    DB::KeeperLogStore changelog_reader(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 10},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    ASSERT_THROW(changelog_reader.init(5, 0), DB::Exception);
}

namespace ProfileEvents
{
    extern const Event DirectorySync;
}

namespace
{

/// Remembers the global `DirectorySync` count at the moment each changelog file is created.
class ChangelogCreationTrackingDisk : public DB::DiskLocal
{
public:
    ChangelogCreationTrackingDisk(const String & name_, const String & path_)
        : DB::DiskLocal(name_, path_)
    {
    }

    std::unique_ptr<DB::WriteBufferFromFileBase>
    writeFile(const String & path, size_t buf_size, DB::WriteMode mode, const DB::WriteSettings & settings) override
    {
        if (mode == DB::WriteMode::Rewrite && fs::path(path).filename().string().starts_with("changelog_"))
        {
            std::lock_guard lock(mutex);
            created_files.emplace_back(path, ProfileEvents::global_counters[ProfileEvents::DirectorySync]);
        }
        return DB::DiskLocal::writeFile(path, buf_size, mode, settings);
    }

    /// (file path, `DirectorySync` count when the file was created)
    std::vector<std::pair<String, UInt64>> createdFiles() const
    {
        std::lock_guard lock(mutex);
        return created_files;
    }

private:
    mutable std::mutex mutex;
    std::vector<std::pair<String, UInt64>> created_files;
};

}

TEST_P(CoordinationTestWithCompression, ChangelogTestRotateSyncsDirectory)
{
    ChangelogDirTest test("./logs");
    auto disk = std::make_shared<ChangelogCreationTrackingDisk>("LogDisk", "./logs");
    this->keeper_context->setLogDisk(disk);

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);

    for (size_t i = 0; i < 12; ++i)
    {
        auto entry = getLogEntry(std::to_string(i) + "_hello_world", 1);
        changelog.append(entry);
    }
    ASSERT_TRUE(changelog.flush());

    /// changelog_1_5 (created by init), changelog_6_10 and changelog_11_15 (created by appends)
    const auto created = disk->createdFiles();
    ASSERT_EQ(created.size(), 3u);

    /// Each file's directory is synced after the file is created, before the next file is created and before
    /// the entries are reported durable.
    const UInt64 syncs_after_flush = ProfileEvents::global_counters[ProfileEvents::DirectorySync];
    for (size_t i = 0; i < created.size(); ++i)
    {
        const UInt64 next = i + 1 < created.size() ? created[i + 1].second : syncs_after_flush;
        EXPECT_GT(next, created[i].second) << created[i].first;
    }
}

TEST_P(CoordinationTestWithCompression, ChangelogTestContinuedSegmentSyncsDirectory)
{
    ChangelogDirTest test("./logs");
    auto disk = std::make_shared<ChangelogCreationTrackingDisk>("LogDisk", "./logs");
    this->keeper_context->setLogDisk(disk);

    /// A run without `force_sync` never syncs the directory entry of changelog_6_10.
    {
        DB::KeeperLogStore changelog(
            DB::LogFileSettings{.force_sync = false, .compress_logs = this->enable_compression, .rotate_interval = 5},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        changelog.init(0, 0);

        for (size_t i = 0; i < 7; ++i)
        {
            auto entry = getLogEntry(std::to_string(i) + "_hello_world", 1);
            changelog.append(entry);
        }
        ASSERT_TRUE(changelog.flush());
    }
    /// changelog_1_5 and changelog_6_10
    ASSERT_EQ(disk->createdFiles().size(), 2u);

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);

    /// `init` continues changelog_6_10 instead of creating a file.
    ASSERT_EQ(disk->createdFiles().size(), 2u);

    const UInt64 syncs_before_flush = ProfileEvents::global_counters[ProfileEvents::DirectorySync];
    auto entry = getLogEntry("7_hello_world", 1);
    changelog.append(entry);
    ASSERT_TRUE(changelog.flush());

    /// The continued file's directory is synced before its entries are reported durable.
    const UInt64 syncs_after_flush = ProfileEvents::global_counters[ProfileEvents::DirectorySync];
    EXPECT_GT(syncs_after_flush, syncs_before_flush);
}

TEST_P(CoordinationTestWithCompression, TestRotateIntervalChanges)
{
    using namespace Coordination;

    ChangelogDirTest snapshots("./logs");
    this->setLogDirectory("./logs");
    {
        DB::KeeperLogStore changelog(
            DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);

        changelog.init(0, 3);
        for (size_t i = 1; i < 55; ++i)
        {
            std::shared_ptr<ZooKeeperCreateRequest> request = std::make_shared<ZooKeeperCreateRequest>();
            request->path = "/hello_" + std::to_string(i);
            auto entry = getLogEntryFromZKRequest(0, 1, i, request);
            changelog.append(entry);
            changelog.end_of_append_batch(0, 0);
        }

        waitDurableLogs(changelog);
    }


    EXPECT_TRUE(fs::exists("./logs/changelog_1_100.bin" + this->extension));

    DB::KeeperLogStore changelog_1(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 10},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog_1.init(0, 50);
    for (size_t i = 0; i < 55; ++i)
    {
        std::shared_ptr<ZooKeeperCreateRequest> request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = "/hello_" + std::to_string(100 + i);
        auto entry = getLogEntryFromZKRequest(0, 1, i, request);
        changelog_1.append(entry);
        changelog_1.end_of_append_batch(0, 0);
    }

    waitDurableLogs(changelog_1);

    EXPECT_TRUE(fs::exists("./logs/changelog_1_100.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_101_110.bin" + this->extension));

    DB::KeeperLogStore changelog_2(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 7},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog_2.init(98, 55);

    for (size_t i = 0; i < 17; ++i)
    {
        std::shared_ptr<ZooKeeperCreateRequest> request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = "/hello_" + std::to_string(200 + i);
        auto entry = getLogEntryFromZKRequest(0, 1, i, request);
        changelog_2.append(entry);
        changelog_2.end_of_append_batch(0, 0);
    }

    waitDurableLogs(changelog_2);

    this->keeper_context->setLastCommitIndex(105);
    changelog_2.compact(105);
    std::this_thread::sleep_for(std::chrono::microseconds(1000));

    assertFileDeleted("./logs/changelog_1_100.bin" + this->extension);
    EXPECT_TRUE(fs::exists("./logs/changelog_101_110.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_111_117.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_118_124.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_125_131.bin" + this->extension));

    DB::KeeperLogStore changelog_3(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog_3.init(116, 3);
    for (size_t i = 0; i < 17; ++i)
    {
        std::shared_ptr<ZooKeeperCreateRequest> request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = "/hello_" + std::to_string(300 + i);
        auto entry = getLogEntryFromZKRequest(0, 1, i, request);
        changelog_3.append(entry);
        changelog_3.end_of_append_batch(0, 0);
    }

    waitDurableLogs(changelog_3);

    this->keeper_context->setLastCommitIndex(125);
    changelog_3.compact(125);
    std::this_thread::sleep_for(std::chrono::microseconds(1000));
    assertFileDeleted("./logs/changelog_101_110.bin" + this->extension);
    assertFileDeleted("./logs/changelog_111_117.bin" + this->extension);
    assertFileDeleted("./logs/changelog_118_124.bin" + this->extension);

    EXPECT_TRUE(fs::exists("./logs/changelog_125_131.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_132_136.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_137_141.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_142_146.bin" + this->extension));
}

TEST_P(CoordinationTestWithCompression, ChangelogTestMaxLogSize)
{
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    uint64_t last_entry_index{0};
    size_t i{0};
    {
        SCOPED_TRACE("Small rotation interval, big size limit");
        DB::KeeperLogStore changelog(
            DB::LogFileSettings{
                .force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 20, .max_size = 50 * 1024 * 1024},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        changelog.init(0, 0);

        for (; i < 100; ++i)
        {
            auto entry = getLogEntry(std::to_string(i) + "_hello_world", (i + 44) * 10);
            last_entry_index = changelog.append(entry);
        }
        changelog.end_of_append_batch(0, 0);

        waitDurableLogs(changelog);

        ASSERT_EQ(changelog.entry_at(last_entry_index)->get_term(), (i - 1 + 44) * 10);
    }
    {
        SCOPED_TRACE("Large rotation interval, small size limit");
        DB::KeeperLogStore changelog(
            DB::LogFileSettings{
                .force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100'000, .max_size = 4000},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        changelog.init(0, 0);

        ASSERT_EQ(changelog.entry_at(last_entry_index)->get_term(), (i - 1 + 44) * 10);

        for (; i < 500; ++i)
        {
            auto entry = getLogEntry(std::to_string(i) + "_hello_world", (i + 44) * 10);
            last_entry_index = changelog.append(entry);
        }
        changelog.end_of_append_batch(0, 0);

        waitDurableLogs(changelog);

        ASSERT_EQ(changelog.entry_at(last_entry_index)->get_term(), (i - 1 + 44) * 10);
    }
    {
        SCOPED_TRACE("Final verify all logs");
        DB::KeeperLogStore changelog(
            DB::LogFileSettings{
                .force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100'000, .max_size = 4000},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        changelog.init(0, 0);
        ASSERT_EQ(changelog.entry_at(last_entry_index)->get_term(), (i - 1 + 44) * 10);
    }
}

TEST_P(CoordinationTestWithCompression, TestCompressedLogsMultipleRewrite)
{
    using namespace Coordination;
    ChangelogDirTest logs("./logs");
    this->setLogDirectory("./logs");
    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);

    changelog.init(0, 3);
    for (size_t i = 1; i < 55; ++i)
    {
        std::shared_ptr<ZooKeeperCreateRequest> request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = "/hello_" + std::to_string(i);
        auto entry = getLogEntryFromZKRequest(0, 1, i, request);
        changelog.append(entry);
        changelog.end_of_append_batch(0, 0);
    }

    waitDurableLogs(changelog);

    DB::KeeperLogStore changelog1(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog1.init(0, 3);
    for (size_t i = 55; i < 70; ++i)
    {
        std::shared_ptr<ZooKeeperCreateRequest> request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = "/hello_" + std::to_string(i);
        auto entry = getLogEntryFromZKRequest(0, 1, i, request);
        changelog1.append(entry);
        changelog1.end_of_append_batch(0, 0);
    }

    waitDurableLogs(changelog1);

    DB::KeeperLogStore changelog2(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog2.init(0, 3);
    for (size_t i = 70; i < 80; ++i)
    {
        std::shared_ptr<ZooKeeperCreateRequest> request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = "/hello_" + std::to_string(i);
        auto entry = getLogEntryFromZKRequest(0, 1, i, request);
        changelog2.append(entry);
        changelog2.end_of_append_batch(0, 0);
    }
}

TEST_P(CoordinationTestWithCompression, ChangelogInsertThreeTimesSmooth)
{

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    {
        SCOPED_TRACE("================First time=====================");
        DB::KeeperLogStore changelog(
            DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        changelog.init(0, 0);
        auto entry = getLogEntry("hello_world", 1000);
        changelog.append(entry);
        changelog.end_of_append_batch(0, 0);
        EXPECT_EQ(changelog.next_slot(), 2);
        waitDurableLogs(changelog);
    }

    {
        SCOPED_TRACE("================Second time=====================");
        DB::KeeperLogStore changelog(
            DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        changelog.init(0, 0);
        auto entry = getLogEntry("hello_world", 1000);
        changelog.append(entry);
        changelog.end_of_append_batch(0, 0);
        EXPECT_EQ(changelog.next_slot(), 3);
        waitDurableLogs(changelog);
    }

    {
        SCOPED_TRACE("================Third time=====================");
        DB::KeeperLogStore changelog(
            DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        changelog.init(0, 0);
        auto entry = getLogEntry("hello_world", 1000);
        changelog.append(entry);
        changelog.end_of_append_batch(0, 0);
        EXPECT_EQ(changelog.next_slot(), 4);
        waitDurableLogs(changelog);
    }

    {
        SCOPED_TRACE("================Fourth time=====================");
        DB::KeeperLogStore changelog(
            DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        changelog.init(0, 0);
        auto entry = getLogEntry("hello_world", 1000);
        changelog.append(entry);
        changelog.end_of_append_batch(0, 0);
        EXPECT_EQ(changelog.next_slot(), 5);
        waitDurableLogs(changelog);
    }
}


TEST_P(CoordinationTestWithCompression, ChangelogInsertMultipleTimesSmooth)
{

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    for (size_t i = 0; i < 36; ++i)
    {
        SCOPED_TRACE("================First time=====================");
        DB::KeeperLogStore changelog(
            DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        changelog.init(0, 0);
        for (size_t j = 0; j < 7; ++j)
        {
            auto entry = getLogEntry("hello_world", 7);
            changelog.append(entry);
        }
        changelog.end_of_append_batch(0, 0);
        waitDurableLogs(changelog);
    }

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);
    EXPECT_EQ(changelog.next_slot(), 36 * 7 + 1);
}

TEST_P(CoordinationTestWithCompression, ChangelogInsertThreeTimesHard)
{

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    {
        SCOPED_TRACE("================First time=====================");
        DB::KeeperLogStore changelog1(
            DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        changelog1.init(0, 0);
        auto entry = getLogEntry("hello_world", 1000);
        changelog1.append(entry);
        changelog1.end_of_append_batch(0, 0);
        EXPECT_EQ(changelog1.next_slot(), 2);
        waitDurableLogs(changelog1);
    }

    {
        SCOPED_TRACE("================Second time=====================");
        DB::KeeperLogStore changelog2(
            DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        changelog2.init(0, 0);
        auto entry = getLogEntry("hello_world", 1000);
        changelog2.append(entry);
        changelog2.end_of_append_batch(0, 0);
        EXPECT_EQ(changelog2.next_slot(), 3);
        waitDurableLogs(changelog2);
    }

    {
        SCOPED_TRACE("================Third time=====================");
        DB::KeeperLogStore changelog3(
            DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        changelog3.init(0, 0);
        auto entry = getLogEntry("hello_world", 1000);
        changelog3.append(entry);
        changelog3.end_of_append_batch(0, 0);
        EXPECT_EQ(changelog3.next_slot(), 4);
        waitDurableLogs(changelog3);
    }

    {
        SCOPED_TRACE("================Fourth time=====================");
        DB::KeeperLogStore changelog4(
            DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        changelog4.init(0, 0);
        auto entry = getLogEntry("hello_world", 1000);
        changelog4.append(entry);
        changelog4.end_of_append_batch(0, 0);
        EXPECT_EQ(changelog4.next_slot(), 5);
        waitDurableLogs(changelog4);
    }
}

TEST_P(CoordinationTestWithCompression, TestLogGap)
{
    using namespace Coordination;
    ChangelogDirTest logs("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);

    changelog.init(0, 3);
    for (size_t i = 1; i < 55; ++i)
    {
        std::shared_ptr<ZooKeeperCreateRequest> request = std::make_shared<ZooKeeperCreateRequest>();
        request->path = "/hello_" + std::to_string(i);
        auto entry = getLogEntryFromZKRequest(0, 1, i, request);
        changelog.append(entry);
        changelog.end_of_append_batch(0, 0);
    }

    /// append/end_of_append_batch flush asynchronously on a background thread. Wait for the
    /// log to be durable before opening a second store that reads the same file, otherwise
    /// the reader races the writer.
    waitDurableLogs(changelog);

    DB::KeeperLogStore changelog1(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog1.init(60, 3);

    /// Logs discarded
    EXPECT_FALSE(fs::exists("./logs/changelog_1_100.bin" + this->extension));
    EXPECT_EQ(changelog1.start_index(), 61);
    EXPECT_EQ(changelog1.next_slot(), 61);
}

TEST_P(CoordinationTestWithCompression, ChangelogTestBrokenWriteAt)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Body always writes with compress_logs=false; running under the compressed type "
                        "parameter would be a duplicate.";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    {
        DB::KeeperLogStore changelog(
            DB::LogFileSettings{.force_sync = true, .compress_logs = false, .rotate_interval = 20},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        changelog.init(0, 0);

        for (size_t i = 0; i < 20; ++i)
        {
            auto entry = getLogEntry(std::to_string(i) + "_hello_world", 1);
            changelog.append(entry);
        }

        changelog.end_of_append_batch(0, 0);

        waitDurableLogs(changelog);
        EXPECT_TRUE(fs::exists("./logs/changelog_1_20.bin"));
    }

    DB::WriteBufferFromFile plain_buf(
        "./logs/changelog_1_20.bin", DB::DBMS_DEFAULT_BUFFER_SIZE, O_APPEND | O_CREAT | O_WRONLY);
    plain_buf.truncate(plain_buf.size() - 3);
    plain_buf.finalize();

    {
        DB::KeeperLogStore changelog(
            DB::LogFileSettings{.force_sync = true, .compress_logs = false, .rotate_interval = 20},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        changelog.init(0, 0);

        for (size_t i = 20; i < 25; ++i)
        {
            auto entry = getLogEntry(std::to_string(i) + "_hello_world", 1);
            changelog.append(entry);
        }

        changelog.end_of_append_batch(0, 0);
        EXPECT_EQ(changelog.size(), 24);
        waitDurableLogs(changelog);

        auto entry = getLogEntry(std::to_string(19) + "_hello_world", 2);
        changelog.write_at(18, entry);
        changelog.end_of_append_batch(0, 0);
        waitDurableLogs(changelog);

        for (size_t i = 19; i < 25; ++i)
        {
            entry = getLogEntry(std::to_string(i) + "_hello_world", 2);
            changelog.append(entry);
        }
        changelog.end_of_append_batch(0, 0);
        waitDurableLogs(changelog);
    }

    {
        DB::KeeperLogStore changelog(
            DB::LogFileSettings{.force_sync = true, .compress_logs = false, .rotate_interval = 20},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        changelog.init(0, 0);

        EXPECT_EQ(changelog.size(), 24);
    }
}

TEST_P(CoordinationTestWithCompression, ChangelogLoadingFromInvalidName)
{
    if (this->enable_compression)
        GTEST_SKIP() << "The renamed changelog path below hardcodes the .bin extension, which is "
                        "incompatible with the .zstd suffix a compressed changelog would need.";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    {
        DB::KeeperLogStore changelog(
            DB::LogFileSettings{
                .force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100'000, .max_size = 500},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        changelog.init(0, 0);

        EXPECT_TRUE(fs::exists("./logs/changelog_1_100000.bin"));
        for (size_t i = 0; i < 500; ++i)
        {
            auto entry = getLogEntry(std::to_string(i) + "_hello_world", 1);
            changelog.append(entry);
        }
        changelog.end_of_append_batch(0, 0);

        waitDurableLogs(changelog);
    }

    // Find file starting with "changelog_1_" (renamed because of file size limit)
    fs::path new_changelog_path;
    for (const auto & entry : fs::directory_iterator("./logs"))
    {
        if (entry.is_regular_file())
        {
            const auto filename = entry.path().filename().string();
            if (filename.starts_with("changelog_1_"))
                new_changelog_path = entry.path();
        }
    }

    ASSERT_NE(new_changelog_path, fs::path{});

    fs::rename(new_changelog_path, "./logs/changelog_1_100000.bin");

    std::cout << new_changelog_path << std::endl;

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{
            .force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 100'000, .max_size = 500},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(15, 0);

    ASSERT_EQ(changelog.next_slot(), 501);
}

// Tests: PLAN/EXECUTE split + removed_from_disk fence

// Verify the PLAN/EXECUTE split releases changelog_lock before disk I/O.
// An append must complete while a reader is parked between PLAN and EXECUTE.
TYPED_TEST(CoordinationChangelogTest, ConcurrentAppendWhileHistoricalReadPaused)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Lock behaviour is independent of compression; body always uses compress_logs=false.";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    // Tiny cache forces entries to disk.
    DB::KeeperLogStore changelog(
        DB::LogFileSettings{
            .force_sync = false,
            .compress_logs = false,
            .rotate_interval = 100,
            .latest_logs_cache_size_threshold = 1,
        },
        DB::FlushSettings(),
        DB::ReadAheadSettings{.commit_window_bytes = 1},
        this->keeper_context);
    changelog.init(0, 0);


    for (size_t i = 0; i < 10; ++i)
    {
        auto entry = getLogEntry("data", i + 1);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_read_plan_resolved);

    std::promise<nuraft::ptr<std::vector<nuraft::ptr<nuraft::log_entry>>>> entries_promise;

    std::thread reader([&]
    {
        // log_entries_ext calls getReadPlan (under shared lock), then
        // pauseFailPoint (no lock held), then executeReadPlan.
        auto entries = changelog.log_entries_ext(1, 6, /*batch_size_hint_in_bytes=*/0, DB::KeeperLogStore::NO_PEER_ID);
        entries_promise.set_value(std::move(entries));
    });

    DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_changelog_read_plan_resolved);

    std::promise<void> append_done_promise;
    std::thread appender([&]
    {
        auto entry = getLogEntry("new_entry", 11);
        changelog.append(entry);
        changelog.end_of_append_batch(0, 0);
        append_done_promise.set_value();
    });

    auto append_future = append_done_promise.get_future();
    ASSERT_EQ(append_future.wait_for(std::chrono::seconds(5)), std::future_status::ready)
        << "append deadlocked — changelog_lock was held across the EXECUTE disk read";

    DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_read_plan_resolved);

    reader.join();
    appender.join();

    auto entries = entries_promise.get_future().get();
    ASSERT_NE(entries, nullptr);
    ASSERT_EQ(entries->size(), 5u);
    for (size_t i = 0; i < 5; ++i)
        EXPECT_EQ((*entries)[i]->get_term(), static_cast<uint64_t>(i + 1));
}


// Verify removed_from_disk fence: compaction between PLAN and EXECUTE must
// produce nullptr (snapshot fallback), not a throw or a read of a deleted file.
TYPED_TEST(CoordinationChangelogTest, CompactionRemovesFileAfterPlanBeforeRead)
{
    if (this->enable_compression)
        GTEST_SKIP() << "The compaction/removed_from_disk race is independent of compression; body always "
                        "uses compress_logs=false.";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 5,
        .latest_logs_cache_size_threshold = 1,
    };

    // Write+close, then re-derive from disk so B1's compaction race hits an actual disk read, not an
    // in-memory cache hit that would be served regardless of compact()'s effect on the file.
    {
        DB::KeeperLogStore writer(settings, DB::FlushSettings(), DB::ReadAheadSettings{.commit_window_bytes = 1}, this->keeper_context);
        writer.init(0, 0);
        for (size_t i = 0; i < 10; ++i)
        {
            auto entry = getLogEntry("d", i + 1);
            writer.append(entry);
        }
        writer.end_of_append_batch(0, 0);
        waitDurableLogs(writer);
    }

    DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{.commit_window_bytes = 1}, this->keeper_context);
    changelog.init(0, 0);

    {
        SCOPED_TRACE("Sub-case B1: compact first file after PLAN, before EXECUTE");
        DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_read_plan_resolved);
        // compact() defers the disk unlink to a background thread; pause at removed_from_disk_set and
        // drain it deterministically so the race is not flaky (same idiom as CommitReadAheadCompactionFallback).
        DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_removed_from_disk_set);

        std::promise<nuraft::ptr<std::vector<nuraft::ptr<nuraft::log_entry>>>> entries_promise;

        std::thread reader([&]
        {
            auto entries = changelog.log_entries_ext(1, 4, /*batch_size_hint_in_bytes=*/0, DB::KeeperLogStore::NO_PEER_ID);
            entries_promise.set_value(std::move(entries));
        });

        DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_changelog_read_plan_resolved);

        this->keeper_context->setLastCommitIndex(5);
        changelog.compact(5); // schedules async removal of changelog_1_5.bin

        DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_changelog_removed_from_disk_set);
        DB::FailPointInjection::notifyFailPoint(DB::FailPoints::keeper_changelog_removed_from_disk_set);
        DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_removed_from_disk_set);

        DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_read_plan_resolved);

        reader.join();

        EXPECT_EQ(entries_promise.get_future().get(), nullptr) << "Compacted-before-EXECUTE range must return nullptr, not throw";
    }

    {
        SCOPED_TRACE("Sub-case B2: fully compacted store must return nullptr, not throw");
        DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_removed_from_disk_set);

        this->keeper_context->setLastCommitIndex(10);
        changelog.compact(10); // schedules async removal of the one remaining changelog file

        // Deterministically wait for the async removal to finish instead of a fixed sleep.
        DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_changelog_removed_from_disk_set);
        DB::FailPointInjection::notifyFailPoint(DB::FailPoints::keeper_changelog_removed_from_disk_set);
        DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_removed_from_disk_set);

        auto entries = changelog.log_entries_ext(1, 4, 0, DB::KeeperLogStore::NO_PEER_ID);
        EXPECT_EQ(entries, nullptr);
    }
}

/// Compaction that removes the active changelog must also drop the locations of records the writer appended to it but has not flushed yet.
TYPED_TEST(CoordinationChangelogTest, CompactionOfActiveChangelogDropsUnflushedLocations)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Log locations are recorded only for uncompressed changelogs.";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{
            .force_sync = false,
            .compress_logs = false,
            .rotate_interval = 5,
            .latest_logs_cache_size_threshold = 1,
        },
        DB::FlushSettings(),
        DB::ReadAheadSettings{.commit_window_bytes = 1},
        this->keeper_context);
    changelog.init(0, 0);

    for (size_t i = 0; i < 5; ++i)
    {
        auto entry = getLogEntry("d", i + 1);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    /// Entry 6 rotates the writer to changelog_6_10.bin. No flush is requested, so its location stays unflushed.
    auto entry_6 = getLogEntry("d", 6);
    changelog.append(entry_6);
    for (size_t i = 0; i < 100 && !fs::exists("./logs/changelog_6_10.bin"); ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    ASSERT_TRUE(fs::exists("./logs/changelog_6_10.bin"));

    /// A snapshot past max_log_id (a follower catching up from the leader's snapshot) removes every changelog, the active one included.
    this->keeper_context->setLastCommitIndex(10);
    changelog.compact(10);

    auto entry_11 = getLogEntry("d", 11);
    changelog.append(entry_11);
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);
    /// Folds the locations published by that flush into the storage.
    EXPECT_TRUE(changelog.flush());

    ASSERT_EQ(changelog.start_index(), 11);
    EXPECT_EQ(changelog.size(), 1);
    EXPECT_EQ(changelog.entry_at(6), nullptr);
    EXPECT_EQ(changelog.entry_at(11)->get_term(), 11);
}


// write_at never physically overwrites old records on disk (see ChangelogFileDescription::ValidRuns), so a
// plan built before write_at, served after, can silently decode stale-but-valid old records unless
// executeReadPlan's truncation-epoch check discards it.
TYPED_TEST(CoordinationChangelogTest, WriteAtRaceHistoricalRead)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Compressed logs not supported in executeReadPlan seek path";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{
            .force_sync = false,
            .compress_logs = false,
            .rotate_interval = 5,
            .latest_logs_cache_size_threshold = 1,
        },
        DB::FlushSettings(),
        DB::ReadAheadSettings{.commit_window_bytes = 1},
        this->keeper_context);
    changelog.init(0, 0);

    for (size_t i = 0; i < 10; ++i)
    {
        auto entry = getLogEntry("d", i + 1);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_read_plan_resolved);

    std::promise<nuraft::ptr<std::vector<nuraft::ptr<nuraft::log_entry>>>> entries_promise;

    std::thread reader([&]
    {
        try
        {
            auto entries = changelog.log_entries_ext(1, 6, 0, DB::KeeperLogStore::NO_PEER_ID);
            entries_promise.set_value(std::move(entries));
        }
        catch (...) // Ok: promise handles exception-case via nullptr
        {
            entries_promise.set_value(nullptr);
        }
    });

    DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_changelog_read_plan_resolved);

    auto new_entry = getLogEntry("overwrite", 999);
    changelog.write_at(5, new_entry);
    changelog.end_of_append_batch(0, 0);

    DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_read_plan_resolved);
    reader.join();

    auto entries = entries_promise.get_future().get();
    // The plan was fully built (and epoch-stamped) before write_at ran, so the truncation-epoch check must discard it.
    EXPECT_EQ(entries, nullptr) << "A plan built before write_at must not be served with possibly-stale content afterwards";
    if (entries != nullptr && !entries->empty())
    {
        // Defensive: whatever is returned must never mix pre- and post-truncation terms in one batch.
        bool seen_new_term = false;
        for (size_t i = 0; i < entries->size(); ++i)
        {
            const auto term = (*entries)[i]->get_term();
            EXPECT_TRUE(term == static_cast<uint64_t>(i + 1) || term == 999u) << "Unexpected term " << term << " at position " << i;
            if (term == 999u)
                seen_new_term = true;
            else
                EXPECT_FALSE(seen_new_term) << "Old-term entry served after a new-term entry at position " << i;
        }
    }

    // A follow-up read (fresh plan, current epoch) must observe the rewritten entry.
    auto follow_up = changelog.log_entries_ext(1, 6, 0, DB::KeeperLogStore::NO_PEER_ID);
    ASSERT_NE(follow_up, nullptr);
    ASSERT_EQ(follow_up->size(), 5u);
    for (size_t i = 0; i < 4; ++i)
        EXPECT_EQ((*follow_up)[i]->get_term(), static_cast<uint64_t>(i + 1));
    EXPECT_EQ((*follow_up)[4]->get_term(), 999u);
}

// Same truncation-epoch race as WriteAtRaceHistoricalRead, but on the peer read-ahead path
// (getReadAheadPlan/serveReadAhead) instead of the direct one.
TYPED_TEST(CoordinationChangelogTest, ReadAheadPeerWriteAtEpochRace)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Compressed logs not supported in executeReadPlan seek path";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{
            .force_sync = false,
            .compress_logs = false,
            .rotate_interval = 100,
            .latest_logs_cache_size_threshold = 1,
        },
        DB::FlushSettings(),
        DB::ReadAheadSettings{.enabled = true, .max_peer_readers = 8, .serve_wait_timeout_ms = 5000, .chunk_size = 1},
        this->keeper_context);
    changelog.init(0, 0);

    for (uint64_t i = 1; i <= 10; ++i)
    {
        auto entry = getLogEntry("epoch_race_peer_" + std::to_string(i), i);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_read_plan_resolved);

    std::promise<nuraft::ptr<std::vector<nuraft::ptr<nuraft::log_entry>>>> entries_promise;
    std::thread reader([&]
    {
        entries_promise.set_value(changelog.log_entries_ext(1, 6, /*batch_size_hint_in_bytes=*/0, /*peer_id=*/7));
    });

    DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_changelog_read_plan_resolved);

    // Truncate at index 3 (inside the paused [1,6) plan) and rewrite 3..10 with distinct new terms,
    // simulating a leader-change log conflict resolution racing a follower catch-up read.
    auto rewrite_entry = getLogEntry("epoch_race_peer_rewrite_3", 999);
    changelog.write_at(3, rewrite_entry);
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);
    for (uint64_t i = 4; i <= 10; ++i)
    {
        auto entry = getLogEntry("epoch_race_peer_new_" + std::to_string(i), 900 + i);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);
    changelog.end_of_append_batch(0, 0);

    DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_read_plan_resolved);
    reader.join();

    auto entries = entries_promise.get_future().get();
    ASSERT_EQ(entries, nullptr)
        << "A read-ahead plan built before write_at must not be served with possibly pre-truncation content";

    // A follow-up read (fresh plan, current epoch) must observe the rewritten content consistently --
    // never the pre-truncation terms.
    auto follow_up = changelog.log_entries_ext(1, 6, /*batch_size_hint_in_bytes=*/0, /*peer_id=*/7);
    ASSERT_NE(follow_up, nullptr);
    ASSERT_EQ(follow_up->size(), 5u);
    EXPECT_EQ((*follow_up)[0]->get_term(), 1u);
    EXPECT_EQ((*follow_up)[1]->get_term(), 2u);
    EXPECT_EQ((*follow_up)[2]->get_term(), 999u);
    EXPECT_EQ((*follow_up)[3]->get_term(), 904u);
    EXPECT_EQ((*follow_up)[4]->get_term(), 905u);
}

// Same truncation-epoch race, but on the commit path: index 2 is always safe (Raft never truncates a committed
// entry), but the plan's speculative cursors past it must not get installed into the commit reader with
// pre-truncation file positions.
TYPED_TEST(CoordinationChangelogTest, CommitReadAheadWriteAtEpochRace)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Compressed logs not supported in executeReadPlan seek path";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{
            .force_sync = false,
            .compress_logs = false,
            .rotate_interval = 100,
            .latest_logs_cache_size_threshold = 1,
        },
        DB::FlushSettings(),
        DB::ReadAheadSettings{.enabled = false, .serve_wait_timeout_ms = 5000, .commit_window_bytes = 64 * 1024 * 1024},
        this->keeper_context);
    changelog.init(0, 0);

    for (uint64_t i = 1; i <= 10; ++i)
    {
        auto entry = getLogEntry("epoch_race_commit_" + std::to_string(i), i);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);
    // A second end_of_append_batch after waiting for durability is needed to apply the locations
    // registered during the wait and evict index 2 out of latest_logs_cache.
    changelog.end_of_append_batch(0, 0);

    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_read_plan_resolved);

    std::promise<nuraft::ptr<nuraft::log_entry>> entry_promise;
    std::thread reader([&]
    {
        entry_promise.set_value(changelog.entry_at_ext(2, /*for_commit=*/true));
    });

    DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_changelog_read_plan_resolved);

    // Truncate above the requested index 2 (never a committed entry) and rewrite 3..10.
    auto rewrite_entry = getLogEntry("epoch_race_commit_rewrite_3", 999);
    changelog.write_at(3, rewrite_entry);
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);
    for (uint64_t i = 4; i <= 10; ++i)
    {
        auto entry = getLogEntry("epoch_race_commit_new_" + std::to_string(i), 1000 + i);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);
    changelog.end_of_append_batch(0, 0);

    DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_read_plan_resolved);
    reader.join();

    auto entry2 = entry_promise.get_future().get();
    ASSERT_NE(entry2, nullptr);
    EXPECT_EQ(entry2->get_term(), 2u) << "Index below the truncation point is always safe to serve as-is";

    // Later commit reads for the rewritten indices must observe the new terms, never pre-truncation ones.
    auto entry3 = changelog.entry_at_ext(3, /*for_commit=*/true);
    ASSERT_NE(entry3, nullptr);
    EXPECT_EQ(entry3->get_term(), 999u) << "Commit read-ahead must not resurrect the pre-truncation term for index 3";

    auto entry4 = changelog.entry_at_ext(4, /*for_commit=*/true);
    ASSERT_NE(entry4, nullptr);
    EXPECT_EQ(entry4->get_term(), 1004u) << "Commit read-ahead must not resurrect the pre-truncation term for index 4";
}


// Entries evicted from cache must be readable from disk on the direct path, and byte-hint truncation on
// that same path must behave the same way as it does for cached data.
TYPED_TEST(CoordinationChangelogTest, DirectPathEvictedReadsAndByteHints)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Compressed logs not supported in executeReadPlan seek path";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::LogFileSettings settings{
        .force_sync = true,
        .compress_logs = this->enable_compression,
        .rotate_interval = 1000,
        .latest_logs_cache_size_threshold = 1,
    };

    {
        DB::KeeperLogStore writer(settings, DB::FlushSettings(), DB::ReadAheadSettings{.commit_window_bytes = 1}, this->keeper_context);
        writer.init(0, 0);

        for (size_t i = 0; i < 20; ++i)
        {
            auto entry = getLogEntry("data", i + 1);
            writer.append(entry);
        }
        writer.end_of_append_batch(0, 0);
        waitDurableLogs(writer);
    }

    DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{.commit_window_bytes = 1}, this->keeper_context);
    changelog.init(0, 0);

    uint64_t counter_before = ProfileEvents::global_counters[ProfileEvents::KeeperLogsEntryReadFromFile];

    auto entries = changelog.log_entries_ext(1, 11, 0, DB::KeeperLogStore::NO_PEER_ID);
    ASSERT_NE(entries, nullptr);
    ASSERT_EQ(entries->size(), 10u);

    for (size_t i = 0; i < 10; ++i)
    {
        EXPECT_EQ((*entries)[i]->get_term(), static_cast<uint64_t>(i + 1))
            << "Wrong term at index " << (i + 1);
    }

    uint64_t counter_after
        = ProfileEvents::global_counters[ProfileEvents::KeeperLogsEntryReadFromFile];
    EXPECT_GT(counter_after, counter_before);

    // Byte-hint truncation on the direct path (the read above already covers the hint=0 case).
    auto hint_1b = changelog.log_entries_ext(1, 21, /*batch_size_hint_in_bytes=*/1, DB::KeeperLogStore::NO_PEER_ID);
    ASSERT_NE(hint_1b, nullptr);
    ASSERT_GE(hint_1b->size(), 1u); // a 1-byte hint must still return at least one entry

    auto hint_max = changelog.log_entries_ext(1, 21, /*batch_size_hint_in_bytes=*/0x7FFFFFFF, DB::KeeperLogStore::NO_PEER_ID);
    ASSERT_NE(hint_max, nullptr);
    ASSERT_EQ(hint_max->size(), 20u); // a huge hint must not truncate
}



// Stress: concurrent appends and disk reads detect races under TSan.
TYPED_TEST(CoordinationChangelogTest, ConcurrentAppendVsActiveFileRead)
{
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{
            .force_sync = false,
            .compress_logs = this->enable_compression,
            .rotate_interval = 5,
            .latest_logs_cache_size_threshold = 1,
        },
        DB::FlushSettings(),
        DB::ReadAheadSettings{.commit_window_bytes = 1},
        this->keeper_context);
    changelog.init(0, 0);

    for (size_t i = 0; i < 10; ++i)
    {
        auto entry = getLogEntry("base", i + 1);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    std::atomic<bool> stop{false};
    std::atomic<size_t> appended{10};

    std::thread writer([&]
    {
        while (!stop.load(std::memory_order_relaxed))
        {
            size_t idx = appended.fetch_add(1, std::memory_order_relaxed) + 1;
            auto entry = getLogEntry("w", idx);
            changelog.append(entry);
            changelog.end_of_append_batch(0, 0);
        }
    });

    std::thread reader_thread([&]
    {
        for (int iter = 0; iter < 200 && !stop.load(std::memory_order_relaxed); ++iter)
        {
            try
            {
                auto entries = changelog.log_entries_ext(1, 6, 0, DB::KeeperLogStore::NO_PEER_ID);
                // Either nullptr (if compacted) or non-empty.
                if (entries && !entries->empty())
                {
                    EXPECT_LE(entries->size(), 5u);
                }
            }
            catch (const DB::Exception &) // NOLINT(bugprone-empty-catch) - a read racing concurrent appends/rotation may throw; this test only hunts data races
            {
            }
        }
        stop.store(true, std::memory_order_relaxed);
    });

    reader_thread.join();
    writer.join();
}

// Tests: valid-run metadata maintenance, checked via Changelog::checkValidRunsConsistencyForTests.

// Live writeAt-driven rewrites (including a go-to-previous-file rewrite that removes later files)
// must keep valid-run metadata consistent at every step, and a fresh instance's init scan must
// reconstruct equally-consistent metadata from the resulting on-disk layout.
TYPED_TEST(CoordinationChangelogTest, ValidRunsMaintenanceInvariants)
{
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = this->enable_compression,
        .rotate_interval = 10,
        .latest_logs_cache_size_threshold = 1,
    };

    DB::Changelog changelog(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    changelog.readChangelogAndInitWriter(0, 0);

    for (uint64_t i = 1; i <= 35; ++i)
        changelog.appendEntry(i, getLogEntry("valid_runs_" + std::to_string(i), i));

    if (this->enable_compression)
    {
        // Compressed appends record no runtime locations, so live-maintenance checks would be
        // vacuous; only the fresh-init scan reconstruction below applies to compressed logs.
        changelog.flush();
    }
    else
    {
        // flush() twice: the first waits for durability, the second drains locations into
        // logs_location, which checkValidRunsConsistencyForTests reads right after.
        changelog.flush();
        changelog.flush();
        changelog.checkValidRunsConsistencyForTests();

        changelog.writeAt(23, getLogEntry("valid_runs_rewrite_23", 9923));
        changelog.flush();
        for (uint64_t i = 24; i <= 30; ++i)
            changelog.appendEntry(i, getLogEntry("valid_runs_" + std::to_string(i), i));
        changelog.flush();
        changelog.flush();
        changelog.checkValidRunsConsistencyForTests();

        // Go-to-previous-file rewrite: removes changelog_11_20, changelog_21_30, changelog_31_40.
        changelog.writeAt(7, getLogEntry("valid_runs_rewrite_7", 9907));
        changelog.flush();
        assertFileDeleted("./logs/changelog_11_20.bin" + this->extension);
        assertFileDeleted("./logs/changelog_21_30.bin" + this->extension);
        assertFileDeleted("./logs/changelog_31_40.bin" + this->extension);
        for (uint64_t i = 8; i <= 12; ++i)
            changelog.appendEntry(i, getLogEntry("valid_runs_" + std::to_string(i), i));
        changelog.flush();
        changelog.flush();
        changelog.checkValidRunsConsistencyForTests();
    }

    // A fresh instance's init scan must rebuild equally-consistent valid-run metadata.
    DB::Changelog changelog_read(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    changelog_read.readChangelogAndInitWriter(0, 0);
    changelog_read.checkValidRunsConsistencyForTests();
}

// Tests: compressed changelog files with a bounded latest logs cache.

namespace
{

void appendAndWaitDurable(DB::KeeperLogStore & store, uint64_t from, uint64_t to)
{
    for (uint64_t i = from; i <= to; ++i)
    {
        auto entry = getLogEntry("value_" + std::to_string(i), i);
        store.append(entry);
    }
    store.end_of_append_batch(0, 0);
    waitDurableLogs(store);
}

}

// Entries of compressed files cannot be read back from disk, so the latest logs cache thresholds are ignored
// for compressed logs and every entry stays readable after a restart and later flushes.
TYPED_TEST(CoordinationChangelogTest, CompressedEntriesStayCachedAcrossRestart)
{
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = this->enable_compression,
        .rotate_interval = 10,
        .latest_logs_cache_size_threshold = 1,
        .latest_logs_cache_entry_count_threshold = 5,
    };
    const DB::ReadAheadSettings readahead_settings{.enabled = true, .serve_wait_timeout_ms = 5000, .commit_window_bytes = 64 * 1024 * 1024};

    const auto check_readable = [](DB::KeeperLogStore & store, uint64_t last)
    {
        auto entries = store.log_entries(1, last + 1);
        ASSERT_NE(entries, nullptr);
        ASSERT_EQ(entries->size(), last);
        for (uint64_t i = 1; i <= last; ++i)
        {
            EXPECT_EQ((*entries)[i - 1]->get_term(), i);
            for (const auto & entry : {store.entry_at(i), store.entry_at_ext(i, /*for_commit=*/true)})
            {
                ASSERT_NE(entry, nullptr);
                EXPECT_EQ(entry->get_term(), i);
            }
        }

        auto peer_entries = store.log_entries_ext(1, last + 1, /*batch_size_hint_in_bytes=*/0, /*peer_id=*/1);
        ASSERT_NE(peer_entries, nullptr);
        EXPECT_EQ(peer_entries->size(), last);
    };

    {
        DB::KeeperLogStore writer(settings, DB::FlushSettings(), readahead_settings, this->keeper_context);
        writer.init(0, 0);
        appendAndWaitDurable(writer, 1, 35);
    }

    {
        DB::KeeperLogStore changelog(settings, DB::FlushSettings(), readahead_settings, this->keeper_context);
        changelog.init(0, 0);
        check_readable(changelog, 35);

        appendAndWaitDurable(changelog, 36, 45);
        changelog.flush();
        check_readable(changelog, 45);

        DB::KeeperLogInfo log_info;
        changelog.getKeeperLogInfo(log_info);
        if (this->enable_compression)
            EXPECT_EQ(log_info.latest_logs_cache_entries, 45u);
        else
            EXPECT_LE(log_info.latest_logs_cache_entries, 5u);
    }

    // Existing compressed files stay after compress_logs is turned off.
    DB::LogFileSettings uncompressed_settings = settings;
    uncompressed_settings.compress_logs = false;
    DB::KeeperLogStore changelog(uncompressed_settings, DB::FlushSettings(), readahead_settings, this->keeper_context);
    changelog.init(0, 0);
    check_readable(changelog, 45);
}

// Turning compress_logs on for a node with uncompressed logs must keep them readable with read-ahead.
TYPED_TEST(CoordinationChangelogTest, UncompressedThenCompressedEntriesStayReadable)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Mixes compressed and uncompressed files itself";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    {
        DB::KeeperLogStore writer(
            DB::LogFileSettings{.force_sync = false, .compress_logs = false, .rotate_interval = 3},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            this->keeper_context);
        writer.init(0, 0);
        appendAndWaitDurable(writer, 1, 3);
    }

    const DB::LogFileSettings compressed_settings{
        .force_sync = false, .compress_logs = true, .rotate_interval = 3, .latest_logs_cache_entry_count_threshold = 2};

    {
        DB::KeeperLogStore writer(compressed_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.init(0, 0);
        DB::KeeperLogInfo log_info;
        writer.getKeeperLogInfo(log_info);
        EXPECT_EQ(log_info.latest_logs_cache_entries, 3u);
        appendAndWaitDurable(writer, 4, 6);
    }

    EXPECT_TRUE(fs::exists("./logs/changelog_1_3.bin"));
    EXPECT_TRUE(fs::exists("./logs/changelog_4_6.bin.zstd"));

    DB::KeeperLogStore changelog(
        compressed_settings,
        DB::FlushSettings(),
        DB::ReadAheadSettings{.enabled = true, .serve_wait_timeout_ms = 5000, .commit_window_bytes = 64 * 1024},
        this->keeper_context);
    changelog.init(0, 0);

    auto entry = changelog.entry_at_ext(2, /*for_commit=*/true);
    ASSERT_NE(entry, nullptr);
    EXPECT_EQ(entry->get_term(), 2u);

    auto peer_entries = changelog.log_entries_ext(2, 7, /*batch_size_hint_in_bytes=*/0, /*peer_id=*/2);
    ASSERT_NE(peer_entries, nullptr);
    ASSERT_EQ(peer_entries->size(), 5u);
    for (uint64_t i = 0; i < 5; ++i)
        EXPECT_EQ((*peer_entries)[i]->get_term(), i + 2);
}

// Tests: per-peer read-ahead

namespace DB
{
namespace FailPoints
{
    extern const char keeper_changelog_readahead_fill_wedge[];
    extern const char keeper_changelog_readahead_serve_wait[];
    extern const char keeper_changelog_readahead_park_armed[];
    extern const char keeper_changelog_readahead_pre_drain[];
    extern const char keeper_changelog_readahead_fill_exception[];
}
}

// Bounded fill cursors, tested directly against DB::Changelog since KeeperLogStore::changelog is
// private. getReadAheadPlan emits a natural cursor over the active file's flushed prefix; this test
// shrinks that cursor's count to exercise the bound explicitly.

// A bounded cursor stops exactly at its count bound, whether the fill runs straight through (served via
// direct-read fallback for the rest) or parks mid-range (byte budget reached before the bound) and must
// resume correctly on refill.
TYPED_TEST(CoordinationChangelogTest, ReadAheadBoundedCursor)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Compressed logs not supported in executeReadPlan seek path";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 100,
        .latest_logs_cache_size_threshold = 1,
    };

    // Write+close with a throwaway writer, then re-derive caches from disk via a fresh Changelog's
    // init-read path: flushAsync()'s refreshCache() runs before write locations are registered, so it
    // can't be relied on to evict latest_logs_cache deterministically on this instance.
    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t i = 1; i <= 40; ++i)
            writer.appendEntry(i, getLogEntry("bounded_cursor_" + std::to_string(i), i));
        writer.flush();
    }

    this->keeper_context->setLastCommitIndex(40);

    // Each phase below is scoped so two Changelog instances are never simultaneously live on the same
    // directory.

    // Phase A: the fill runs straight through with no park and must still stop exactly at the bound.
    {
        DB::Changelog changelog(
            this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{.enabled = true, .serve_wait_timeout_ms = 5000}, this->keeper_context);
        changelog.readChangelogAndInitWriter(0, 0);

        auto plan = changelog.getReadAheadPlan(1, 41, 0);
        // The active file's flushed prefix is a valid run, so the planner emits one natural cursor
        // covering it (previously excluded by the seal). Truncate it to exercise the bound.
        ASSERT_TRUE(plan.read_ahead_window.has_value());
        ASSERT_EQ(plan.read_ahead_window->size(), 1u);
        EXPECT_EQ(plan.read_ahead_window->front().first_index, 1u);
        EXPECT_EQ(plan.read_ahead_window->front().count, 40u);
        ASSERT_FALSE(plan.items.empty());

        plan.read_ahead_window->front().count = 25;

        const uint64_t decoded_before = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadFillDecodedEntries];

        auto entries = changelog.serveReadAhead(/*reader_id=*/7, plan);
        ASSERT_NE(entries, nullptr);
        ASSERT_EQ(entries->size(), 40u);
        for (uint64_t i = 0; i < 40; ++i)
            EXPECT_EQ((*entries)[i]->get_term(), i + 1) << "Wrong term at index " << (i + 1);

        const uint64_t decoded_after = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadFillDecodedEntries];
        EXPECT_EQ(decoded_after - decoded_before, 25u) << "Fill must stop exactly at the bounded cursor's count";
    }

    // Phase B: a small window_bytes budget forces the fill to park mid-range before reaching the bound;
    // it must resume correctly on refill and still stop exactly at the bound.
    {
        DB::Changelog changelog(
            this->log,
            settings,
            DB::FlushSettings(),
            // window_bytes sized to roughly 3 "bounded_cursor_N" entries so the fill parks well before
            // reaching the count=25 bound below.
            DB::ReadAheadSettings{.enabled = true, .window_bytes = 54, .serve_wait_timeout_ms = 5000},
            this->keeper_context);
        changelog.readChangelogAndInitWriter(0, 0);

        auto plan = changelog.getReadAheadPlan(1, 41, 0);
        ASSERT_TRUE(plan.read_ahead_window.has_value());
        ASSERT_EQ(plan.read_ahead_window->size(), 1u);
        EXPECT_EQ(plan.read_ahead_window->front().first_index, 1u);
        EXPECT_EQ(plan.read_ahead_window->front().count, 40u);
        ASSERT_FALSE(plan.items.empty());

        plan.read_ahead_window->front().count = 25;

        const uint64_t decoded_before = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadFillDecodedEntries];

        DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_readahead_park_armed);

        std::promise<DB::LogEntriesPtr> result_promise;
        std::thread reader([&]
        {
            auto served = changelog.serveReadAhead(/*reader_id=*/9, plan);
            result_promise.set_value(served);
        });

        // Wait for one park, then let the fill and the concurrent drain finish via notify-on-pop -- no sleeps.
        DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_changelog_readahead_park_armed);
        DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_readahead_park_armed);

        auto entries = result_promise.get_future().get();
        reader.join();

        ASSERT_NE(entries, nullptr);
        ASSERT_EQ(entries->size(), 40u);
        for (uint64_t i = 0; i < 40; ++i)
            EXPECT_EQ((*entries)[i]->get_term(), i + 1) << "Wrong term at index " << (i + 1);

        const uint64_t decoded_after = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadFillDecodedEntries];
        EXPECT_EQ(decoded_after - decoded_before, 25u) << "Fill must stop exactly at the bounded cursor's count after park/refill";
    }
}

// Regression test for the peer stale-serve hole: writeAt never truncates the on-disk file, so a live
// rewrite whose tail lines up with the (renamed) file end leaves a stale interior run behind. The old
// unbounded fill cursor decoded straight through it and Eofed silently, no failpoint needed. A restart
// (fresh instance opening the same on-disk layout) must rebuild metadata that keeps the peer planner off
// the stale run just as reliably as the live writeAt path did.
TYPED_TEST(CoordinationChangelogTest, ReadAheadWriteAtInvalidation)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Compressed logs not supported in executeReadPlan seek path";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 10,
        .latest_logs_cache_size_threshold = 1,
    };

    // Phase 1 (live): the live instance must be fully destroyed (scope exit) before phase 2 opens the
    // same directory below -- two live instances on one directory are forbidden.
    {
        DB::KeeperLogStore changelog(
            settings, DB::FlushSettings(), DB::ReadAheadSettings{.enabled = true, .serve_wait_timeout_ms = 5000}, this->keeper_context);
        changelog.init(0, 0);

        for (uint64_t i = 1; i <= 50; ++i)
        {
            auto entry = getLogEntry("write_at_invalidation_" + std::to_string(i), i);
            changelog.append(entry);
        }
        changelog.end_of_append_batch(0, 0);
        // KeeperLogStore settle sequence: refreshCache's synchronous drain (inside flushAsync) races the
        // write thread's addLogLocations, so a second end_of_append_batch after waiting for durability is
        // needed to actually apply the locations registered during the wait.
        waitDurableLogs(changelog);
        changelog.end_of_append_batch(0, 0);

        auto rewrite_entry = getLogEntry("write_at_invalidation_rewrite", 999);
        changelog.write_at(45, rewrite_entry);
        changelog.end_of_append_batch(0, 0);
        waitDurableLogs(changelog);
        for (uint64_t i = 46; i <= 50; ++i)
        {
            auto entry = getLogEntry("write_at_invalidation_new_" + std::to_string(i), 900 + i);
            changelog.append(entry);
        }
        changelog.end_of_append_batch(0, 0);
        waitDurableLogs(changelog);
        changelog.end_of_append_batch(0, 0);

        // Rotate changelog_41_50 out from under the active writer, finalizing it with the rewritten tail
        // still lined up exactly at the renamed to_log_index -- the deterministic silent sub-case.
        for (uint64_t i = 51; i <= 55; ++i)
        {
            auto entry = getLogEntry("write_at_invalidation_tail_" + std::to_string(i), i);
            changelog.append(entry);
        }
        changelog.end_of_append_batch(0, 0);
        waitDurableLogs(changelog);
        changelog.end_of_append_batch(0, 0);

        auto b1 = changelog.log_entries_ext(41, 45, /*batch_size_hint_in_bytes=*/0, /*peer_id=*/7);
        ASSERT_NE(b1, nullptr);
        ASSERT_EQ(b1->size(), 4u);
        for (uint64_t i = 41; i < 45; ++i)
            EXPECT_EQ((*b1)[i - 41]->get_term(), i) << "Wrong term at index " << i;

        auto b2 = changelog.log_entries_ext(45, 51, /*batch_size_hint_in_bytes=*/0, /*peer_id=*/7);
        ASSERT_NE(b2, nullptr);
        ASSERT_EQ(b2->size(), 6u);
        EXPECT_EQ((*b2)[0]->get_term(), 999u) << "Peer must see the rewritten entry at index 45, not the stale one";
        for (uint64_t i = 45; i < 51; ++i)
            EXPECT_EQ((*b2)[i - 45]->get_term(), changelog.entry_at(i)->get_term()) << "Wrong term at index " << i;
    }

    // Phase 2 (restart): same on-disk layout, but a fresh instance's init scan (not live writeAt) must
    // rebuild equally-consistent metadata. No consistency-checker call here (it's DB::Changelog-only;
    // KeeperLogStore::changelog is private) -- re-running the same served-terms assertions below is this
    // phase's end-to-end validation.
    DB::KeeperLogStore changelog(
        settings, DB::FlushSettings(), DB::ReadAheadSettings{.enabled = true, .serve_wait_timeout_ms = 5000}, this->keeper_context);
    changelog.init(0, 0);

    auto b1 = changelog.log_entries_ext(41, 45, /*batch_size_hint_in_bytes=*/0, /*peer_id=*/7);
    ASSERT_NE(b1, nullptr);
    ASSERT_EQ(b1->size(), 4u);
    for (uint64_t i = 41; i < 45; ++i)
        EXPECT_EQ((*b1)[i - 41]->get_term(), i) << "Wrong term at index " << i;

    auto b2 = changelog.log_entries_ext(45, 51, /*batch_size_hint_in_bytes=*/0, /*peer_id=*/7);
    ASSERT_NE(b2, nullptr);
    ASSERT_EQ(b2->size(), 6u);
    EXPECT_EQ((*b2)[0]->get_term(), 999u) << "Peer must see the rewritten entry at index 45, not the stale one";
    for (uint64_t i = 45; i < 51; ++i)
        EXPECT_EQ((*b2)[i - 45]->get_term(), changelog.entry_at(i)->get_term()) << "Wrong term at index " << i;
}

// New capability: the active (unrotated) file's flushed prefix is now covered by a natural read-ahead
// cursor, and further appends to the SAME active file are picked up by the next plan.
TYPED_TEST(CoordinationChangelogTest, ReadAheadActiveFileFlushedPrefix)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Compressed logs not supported in executeReadPlan seek path";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 1000, // single active (unrotated) file for the whole test
        .latest_logs_cache_size_threshold = 1,
    };

    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t i = 1; i <= 50; ++i)
            writer.appendEntry(i, getLogEntry("active_prefix_" + std::to_string(i), i));
        writer.flush();
    }

    this->keeper_context->setLastCommitIndex(50);

    DB::Changelog changelog(
        this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{.enabled = true, .serve_wait_timeout_ms = 5000}, this->keeper_context);
    changelog.readChangelogAndInitWriter(0, 0);

    auto plan = changelog.getReadAheadPlan(1, 11, 0);
    ASSERT_TRUE(plan.read_ahead_window.has_value());
    ASSERT_EQ(plan.read_ahead_window->size(), 1u);
    EXPECT_EQ(plan.read_ahead_window->front().first_index, 1u);
    EXPECT_EQ(plan.read_ahead_window->front().count, 50u);

    auto entries = changelog.serveReadAhead(/*reader_id=*/13, plan);
    ASSERT_NE(entries, nullptr);
    ASSERT_EQ(entries->size(), 10u);
    for (uint64_t i = 0; i < 10; ++i)
        EXPECT_EQ((*entries)[i]->get_term(), i + 1) << "Wrong term at index " << (i + 1);

    // Extend the SAME active file: further appends must be picked up by the next plan.
    for (uint64_t i = 51; i <= 80; ++i)
        changelog.appendEntry(i, getLogEntry("active_prefix_" + std::to_string(i), i));
    changelog.flush();

    auto plan2 = changelog.getReadAheadPlan(51, 61, 0);
    auto entries2 = changelog.serveReadAhead(/*reader_id=*/14, plan2);
    ASSERT_NE(entries2, nullptr);
    ASSERT_EQ(entries2->size(), 10u);
    for (uint64_t i = 0; i < 10; ++i)
        EXPECT_EQ((*entries2)[i]->get_term(), 51 + i) << "Wrong term at index " << (51 + i);
}

// A broken_at_end file (readable prefix + corrupt physical tail) must be included in read-ahead
// with an exact bound at the last valid index. The decoded-counter delta is deterministic here
// since the request spans the full bounded window and each cursor decodes in a single chunk.
TYPED_TEST(CoordinationChangelogTest, ReadAheadBrokenFileBounded)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Compressed logs not supported in executeReadPlan seek path";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 10,
        .latest_logs_cache_size_threshold = 1,
    };

    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t i = 1; i <= 15; ++i)
            writer.appendEntry(i, getLogEntry("broken_bounded_" + std::to_string(i + 10), i));
        writer.flush();
    }

    EXPECT_TRUE(fs::exists("./logs/changelog_1_10.bin"));
    EXPECT_TRUE(fs::exists("./logs/changelog_11_20.bin"));

    // The 5 records (11..15) have equal-length content, so truncating to 3.5 records (same technique
    // as ChangelogTestReadAfterBrokenTruncate) leaves 11..13 valid and 14 partially corrupted.
    const size_t file_size = fs::file_size("./logs/changelog_11_20.bin");
    const size_t record_size = file_size / 5;
    ASSERT_EQ(record_size * 5, file_size) << "Records must be equal-sized for a deterministic truncation point";
    {
        DB::WriteBufferFromFile plain_buf(
            "./logs/changelog_11_20.bin", DB::DBMS_DEFAULT_BUFFER_SIZE, O_APPEND | O_CREAT | O_WRONLY);
        plain_buf.truncate(3 * record_size + record_size / 2);
        plain_buf.finalize();
    }

    this->keeper_context->setLastCommitIndex(13);
    DB::Changelog changelog(
        this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{.enabled = true, .serve_wait_timeout_ms = 5000}, this->keeper_context);
    changelog.readChangelogAndInitWriter(0, 0);
    ASSERT_EQ(changelog.size(), 13u);

    auto plan = changelog.getReadAheadPlan(1, 14, 0);
    ASSERT_TRUE(plan.read_ahead_window.has_value());
    size_t total_count = 0;
    for (const auto & cursor : *plan.read_ahead_window)
        total_count += cursor.count;
    EXPECT_EQ(total_count, 13u) << "No cursor may cover the corrupted tail past the last valid index";

    const uint64_t decoded_before = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadFillDecodedEntries];
    auto entries = changelog.serveReadAhead(/*reader_id=*/11, plan);
    ASSERT_NE(entries, nullptr);
    ASSERT_EQ(entries->size(), 13u);
    for (uint64_t i = 0; i < 13; ++i)
        EXPECT_EQ((*entries)[i]->get_term(), i + 1) << "Wrong term at index " << (i + 1);

    const uint64_t decoded_after = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadFillDecodedEntries];
    EXPECT_EQ(decoded_after - decoded_before, 13u) << "The bounded window must decode exactly through the last valid index";
}

// Strictly sequential entry_at_ext(i, true) calls across a changelog spanning many files must all return
// the correct entry, with the commit reader engaging (not falling back to a pure direct-read path), and
// once the reader's window covers the requested range, subsequent calls must be served via the fast path
// without rebuilding the plan / installing more cursors than one benign duplicate per file boundary.
TYPED_TEST(CoordinationChangelogTest, CommitReadAheadSequentialCatchup)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Compressed logs not supported in executeReadPlan seek path";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 10,
        .latest_logs_cache_size_threshold = 1,
    };
    const DB::ReadAheadSettings readahead_settings{.enabled = false, .serve_wait_timeout_ms = 100, .commit_window_bytes = 64 * 1024 * 1024};

    constexpr uint64_t total = 200;

    // Write+close, then re-derive from disk via a fresh instance's init-read path (see
    // ReadAheadBoundedCursor) so the ≥150 counter assertion below isn't flaky.
    {
        DB::KeeperLogStore writer(settings, DB::FlushSettings(), readahead_settings, this->keeper_context);
        writer.init(0, 0);
        for (uint64_t i = 1; i <= total; ++i)
        {
            auto entry = getLogEntry("commit_ra_seq", i);
            writer.append(entry);
        }
        writer.end_of_append_batch(0, 0);
        waitDurableLogs(writer);
    }

    DB::KeeperLogStore changelog(settings, DB::FlushSettings(), readahead_settings, this->keeper_context);
    changelog.init(0, 0);

    const uint64_t cra_before = ProfileEvents::global_counters[ProfileEvents::KeeperLogsEntryReadFromCommitReadAhead];
    const uint64_t cursors_before = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadCursorsInstalled];

    // First fetch triggers the initial miss: plan build + cursor installation.
    auto first = changelog.entry_at_ext(1, /*for_commit=*/true);
    ASSERT_NE(first, nullptr);
    EXPECT_EQ(first->get_term(), 1u);

    const uint64_t cursors_after_first = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadCursorsInstalled];
    EXPECT_GT(cursors_after_first, cursors_before) << "The initial miss must build a plan and install at least one read-ahead cursor";

    // Subsequent indices are covered by the already-installed window: no further plan/cursor rebuilds.
    for (uint64_t i = 2; i <= total; ++i)
    {
        auto entry = changelog.entry_at_ext(i, /*for_commit=*/true);
        ASSERT_NE(entry, nullptr) << "Missing entry at index " << i;
        EXPECT_EQ(entry->get_term(), i) << "Wrong term at index " << i;
    }

    const uint64_t cra_after = ProfileEvents::global_counters[ProfileEvents::KeeperLogsEntryReadFromCommitReadAhead];
    const uint64_t cursors_after_all = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadCursorsInstalled];
    EXPECT_GE(cra_after - cra_before, 150u) << "Most entries must be served through the commit read-ahead reader";

    const uint64_t num_files = total / settings.rotate_interval;
    // With N+1 lookahead, a genuine miss's rebuilt plan can install up to 2 cursors instead of 1, but
    // misses then happen at roughly every OTHER boundary, so the two effects largely offset. Bound at
    // the worst case of 2 per boundary so this still catches an O(total) per-entry rebuild regression.
    EXPECT_LE(cursors_after_all - cursors_after_first, 2 * num_files)
        << "Cursor count must not grow by more than N+1's worst case of 2 cursors per file boundary once "
           "the commit reader's window already covers subsequent indices";
}


// A single, unrotated (unsealed) file must still support bounded commit cursors over its flushed prefix,
// and further appends to the SAME active file must be picked up by the next miss's plan rebuild.
TYPED_TEST(CoordinationChangelogTest, CommitReadAheadActiveFileExtension)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Compressed logs not supported in executeReadPlan seek path";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{
            .force_sync = false,
            .compress_logs = false,
            .rotate_interval = 1000, // single unsealed file for the whole test
            .latest_logs_cache_size_threshold = 1,
        },
        DB::FlushSettings(),
        DB::ReadAheadSettings{.enabled = false, .serve_wait_timeout_ms = 100, .commit_window_bytes = 64 * 1024 * 1024},
        this->keeper_context);
    changelog.init(0, 0);

    for (uint64_t i = 1; i <= 50; ++i)
    {
        auto entry = getLogEntry("commit_ra_active_ext", i);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    for (uint64_t i = 1; i <= 50; ++i)
    {
        auto entry = changelog.entry_at_ext(i, /*for_commit=*/true);
        ASSERT_NE(entry, nullptr) << "Missing entry at index " << i;
        EXPECT_EQ(entry->get_term(), i) << "Wrong term at index " << i;
    }

    for (uint64_t i = 51; i <= 100; ++i)
    {
        auto entry = getLogEntry("commit_ra_active_ext", i);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    for (uint64_t i = 51; i <= 100; ++i)
    {
        auto entry = changelog.entry_at_ext(i, /*for_commit=*/true);
        ASSERT_NE(entry, nullptr) << "Missing entry at index " << i;
        EXPECT_EQ(entry->get_term(), i) << "Wrong term at index " << i;
    }
}


// Compaction racing with a paused commit-plan resolution must yield nullptr only when the requested
// index is genuinely gone, and must still serve entries above the compaction boundary correctly.
TYPED_TEST(CoordinationChangelogTest, CommitReadAheadCompactionFallback)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Compressed logs not supported in executeReadPlan seek path";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 10,
        .latest_logs_cache_size_threshold = 1,
    };
    const DB::ReadAheadSettings readahead_settings{.enabled = false, .serve_wait_timeout_ms = 5000, .commit_window_bytes = 64 * 1024 * 1024};

    // Write+close, then re-derive from disk via a fresh instance's init-read path so indices 15/25 are
    // deterministically NOT in latest_logs_cache; otherwise entry_at_ext could skip the
    // keeper_changelog_read_plan_resolved pause and waitForPause below would hang.
    {
        DB::KeeperLogStore writer(settings, DB::FlushSettings(), readahead_settings, this->keeper_context);
        writer.init(0, 0);
        for (uint64_t i = 1; i <= 30; ++i)
        {
            auto entry = getLogEntry("commit_ra_compaction", i);
            writer.append(entry);
        }
        writer.end_of_append_batch(0, 0);
        waitDurableLogs(writer);
    }

    DB::KeeperLogStore changelog(settings, DB::FlushSettings(), readahead_settings, this->keeper_context);
    changelog.init(0, 0);

    {
        SCOPED_TRACE("Sub-case A: compaction removes the requested index's file after PLAN, before EXECUTE -> nullptr, not a throw");
        DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_read_plan_resolved);
        // compact() marks files for removal and defers the disk unlink to the background
        // changelog-operations thread; pause at removed_from_disk_set to wait for it deterministically
        // instead of racing the fallback direct-read against an in-flight removal.
        DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_removed_from_disk_set);

        std::promise<nuraft::ptr<nuraft::log_entry>> entry_promise;
        std::thread reader([&]
        {
            entry_promise.set_value(changelog.entry_at_ext(15, /*for_commit=*/true));
        });

        DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_changelog_read_plan_resolved);

        this->keeper_context->setLastCommitIndex(20);
        changelog.compact(20); // schedules async removal of changelog_1_10.bin and changelog_11_20.bin

        // Both removals run sequentially on the background changelog-operations thread and each pauses
        // at keeper_changelog_removed_from_disk_set; drain both before the fallback direct-read proceeds.
        for (int removed = 0; removed < 2; ++removed)
        {
            DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_changelog_removed_from_disk_set);
            DB::FailPointInjection::notifyFailPoint(DB::FailPoints::keeper_changelog_removed_from_disk_set);
        }
        DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_removed_from_disk_set);

        DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_read_plan_resolved);

        reader.join();
        EXPECT_EQ(entry_promise.get_future().get(), nullptr) << "Compacted entry must return nullptr, not throw";
    }

    {
        SCOPED_TRACE("Sub-case B: compaction only removes files strictly below the requested index -> entry still served");
        DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_read_plan_resolved);

        std::promise<nuraft::ptr<nuraft::log_entry>> entry_promise;
        std::thread reader([&]
        {
            entry_promise.set_value(changelog.entry_at_ext(25, /*for_commit=*/true));
        });

        DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_changelog_read_plan_resolved);

        this->keeper_context->setLastCommitIndex(20);
        changelog.compact(20); // well below the requested index 25; no-op the second time around

        DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_read_plan_resolved);

        reader.join();
        auto entry = entry_promise.get_future().get();
        ASSERT_NE(entry, nullptr) << "Entry above the compaction boundary must still be served";
        EXPECT_EQ(entry->get_term(), 25u);
    }
}

// A wedged fill task must not stall the commit thread beyond serve_wait_timeout_ms: the serve must fall
// back to a blocking direct read, and shutdown must still join the wedged fill cleanly afterwards.
TYPED_TEST(CoordinationChangelogTest, CommitReadAheadServeTimeoutFallback)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Compressed logs not supported in executeReadPlan seek path";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 10,
        .latest_logs_cache_size_threshold = 1,
    };
    const DB::ReadAheadSettings readahead_settings{.enabled = false, .serve_wait_timeout_ms = 100, .commit_window_bytes = 64 * 1024 * 1024};

    // Write+close, then re-derive from disk via a fresh instance's init-read path so index 1 is
    // deterministically NOT in latest_logs_cache; otherwise entry_at_ext could skip the wedged fill,
    // making the KeeperLogsEntryReadFromFile assertion below flaky.
    {
        DB::KeeperLogStore writer(settings, DB::FlushSettings(), readahead_settings, this->keeper_context);
        writer.init(0, 0);
        for (uint64_t i = 1; i <= 20; ++i)
        {
            auto entry = getLogEntry("commit_ra_timeout", i);
            writer.append(entry);
        }
        writer.end_of_append_batch(0, 0);
        waitDurableLogs(writer);
    }

    DB::KeeperLogStore changelog(settings, DB::FlushSettings(), readahead_settings, this->keeper_context);
    changelog.init(0, 0);

    const uint64_t file_reads_before = ProfileEvents::global_counters[ProfileEvents::KeeperLogsEntryReadFromFile];

    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_readahead_fill_wedge);

    const auto start = std::chrono::steady_clock::now();
    auto entry = changelog.entry_at_ext(1, /*for_commit=*/true);
    const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start).count();

    DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_readahead_fill_wedge);

    EXPECT_LE(elapsed_ms, 5000);

    ASSERT_NE(entry, nullptr);
    EXPECT_EQ(entry->get_term(), 1u);

    const uint64_t file_reads_after = ProfileEvents::global_counters[ProfileEvents::KeeperLogsEntryReadFromFile];
    EXPECT_GT(file_reads_after, file_reads_before) << "Serve timeout must fall back to a blocking direct read";

    // KeeperLogStore's destructor (via ~Changelog -> shutdown) must join the still-wedged fill task
    // cleanly once the failpoint is disabled -- no deadlock on test teardown.
}

// Once the latest logs cache holds the tail of the changelog, entries at/above that boundary must be
// served as cheap in-memory hits and must never engage the commit read-ahead reader.
TYPED_TEST(CoordinationChangelogTest, CommitReadAheadExhaustedLatestCacheHandoff)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Compressed logs not supported in executeReadPlan seek path";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    constexpr uint64_t total = 100;
    constexpr uint64_t cached_tail = 20;
    const std::string payload = "commit_ra_cache_pad_entry"; // fixed-size payload, so the threshold below
                                                              // deterministically admits `cached_tail` entries
    // The cache charges resident bytes per entry, not payload bytes, so size the threshold with the
    // same accounting the cache uses.
    const uint64_t threshold = cached_tail * DB::cachedLogEntryBytes(getLogEntry(payload, 1));

    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 10,
        .latest_logs_cache_size_threshold = threshold,
    };
    const DB::ReadAheadSettings readahead_settings{.enabled = false, .serve_wait_timeout_ms = 100, .commit_window_bytes = 64 * 1024 * 1024};

    // Write+close, then re-derive latest_logs_cache deterministically via a fresh instance's init-read
    // path (see ReadAheadBoundedCursor) for exact-boundary assertions.
    {
        DB::KeeperLogStore writer(settings, DB::FlushSettings(), readahead_settings, this->keeper_context);
        writer.init(0, 0);
        for (uint64_t i = 1; i <= total; ++i)
        {
            auto entry = getLogEntry(payload, i);
            writer.append(entry);
        }
        writer.end_of_append_batch(0, 0);
        waitDurableLogs(writer);
    }

    // Forced serial startup read: this test depends on the old behavior of fully populating
    // latest_logs_cache, whereas the parallel path only seeds the last entry (see
    // StartupReadCacheIndependence).
    DB::KeeperLogStore changelog(settings, DB::FlushSettings(), readahead_settings, this->keeper_context);
    changelog.setForceSerialStartupReadForTesting(true);
    changelog.init(0, 0);

    const uint64_t latest_cache_before = ProfileEvents::global_counters[ProfileEvents::KeeperLogsEntryReadFromLatestCache];

    for (uint64_t i = 1; i <= total; ++i)
    {
        auto entry = changelog.entry_at_ext(i, /*for_commit=*/true);
        ASSERT_NE(entry, nullptr) << "Missing entry at index " << i;
        EXPECT_EQ(entry->get_term(), i) << "Wrong term at index " << i;
    }

    const uint64_t latest_cache_after = ProfileEvents::global_counters[ProfileEvents::KeeperLogsEntryReadFromLatestCache];
    EXPECT_GE(latest_cache_after - latest_cache_before, cached_tail)
        << "Entries at/above the latest-cache boundary must be served as cheap hits, never via the commit reader";
}


// Peer read-ahead and commit read-ahead must coexist safely: concurrent streaming reads through both
// paths must complete correctly with no starvation or deadlock (pool sized peers+1).
TYPED_TEST(CoordinationChangelogTest, CommitReadAheadWithPeerReadAheadConcurrent)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Compressed logs not supported in executeReadPlan seek path";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{
            .force_sync = false,
            .compress_logs = false,
            .rotate_interval = 10,
            .latest_logs_cache_size_threshold = 1,
        },
        DB::FlushSettings(),
        DB::ReadAheadSettings{
            .enabled = true, .window_bytes = 64 * 1024 * 1024, .max_peer_readers = 2, .serve_wait_timeout_ms = 100, .commit_window_bytes = 64 * 1024 * 1024},
        this->keeper_context);
    changelog.init(0, 0);

    constexpr uint64_t total = 100;
    for (uint64_t i = 1; i <= total; ++i)
    {
        auto entry = getLogEntry("commit_ra_concurrent_stress", i);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    std::atomic<bool> peer_ok{true};
    std::atomic<bool> commit_ok{true};

    std::thread peer_reader([&]
    {
        uint64_t start = 1;
        while (start < total)
        {
            uint64_t end = std::min(start + 5, total + 1);
            auto result = changelog.log_entries_ext(start, end, 0, /*peer_id=*/42);
            if (result == nullptr || result->empty())
            {
                peer_ok.store(false, std::memory_order_relaxed);
                break;
            }
            for (size_t i = 0; i < result->size(); ++i)
            {
                if ((*result)[i]->get_term() != start + i)
                {
                    peer_ok.store(false, std::memory_order_relaxed);
                    break;
                }
            }
            start += result->size();
        }
    });

    std::thread commit_reader([&]
    {
        for (uint64_t i = 1; i <= total; ++i)
        {
            auto entry = changelog.entry_at_ext(i, /*for_commit=*/true);
            if (entry == nullptr || entry->get_term() != i)
            {
                commit_ok.store(false, std::memory_order_relaxed);
                break;
            }
        }
    });

    peer_reader.join();
    commit_reader.join();

    EXPECT_TRUE(peer_ok.load());
    EXPECT_TRUE(commit_ok.load());
}

// NO_PEER_ID or disabled read-ahead must return identical results to the direct path.
// Verify read-ahead returns the same entries as the direct path.
TYPED_TEST(CoordinationChangelogTest, ReadAheadMatchesDirectPath)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Read-ahead engine mechanics are independent of compression; body always uses "
                        "compress_logs=false.";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{
            .force_sync = false,
            .compress_logs = false,
            .rotate_interval = 10,
            .latest_logs_cache_size_threshold = 1,
        },
        DB::FlushSettings(),
        // commit_window_bytes = 1 (not 0) keeps the commit reader out of the way without disabling it.
        DB::ReadAheadSettings{.enabled = true, .window_bytes = 64 * 1024 * 1024, .max_peer_readers = 4, .serve_wait_timeout_ms = 100, .commit_window_bytes = 1},
        this->keeper_context);
    changelog.init(0, 0);

    for (size_t i = 0; i < 20; ++i)
    {
        auto entry = getLogEntry("readahead_test_l2_test1", i + 1);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    // Direct path (NO_PEER_ID skips read-ahead).
    auto direct_result = changelog.log_entries_ext(1, 11, /*batch_size_hint_in_bytes=*/0, DB::KeeperLogStore::NO_PEER_ID);
    ASSERT_NE(direct_result, nullptr);
    ASSERT_EQ(direct_result->size(), 10u);

    // Read-ahead path (peer_id != NO_PEER_ID, enabled = true).
    auto ra_result = changelog.log_entries_ext(1, 11, /*batch_size_hint_in_bytes=*/0, /*peer_id=*/42);
    ASSERT_NE(ra_result, nullptr);
    ASSERT_EQ(ra_result->size(), 10u);

    for (size_t i = 0; i < 10; ++i)
        EXPECT_EQ((*direct_result)[i]->get_term(), (*ra_result)[i]->get_term());

    // Disabled read-ahead (enabled = false) must also match the direct path.
    DB::KeeperLogStore changelog_disabled(
        DB::LogFileSettings{
            .force_sync = false,
            .compress_logs = false,
            .rotate_interval = 10,
            .latest_logs_cache_size_threshold = 1,
        },
        DB::FlushSettings(),
        DB::ReadAheadSettings{.enabled = false, .commit_window_bytes = 1},
        this->keeper_context);
    changelog_disabled.init(0, 0);
    for (size_t i = 0; i < 20; ++i)
    {
        auto entry = getLogEntry("readahead_test_l2_test1", i + 1);
        changelog_disabled.append(entry);
    }
    changelog_disabled.end_of_append_batch(0, 0);
    waitDurableLogs(changelog_disabled);

    auto disabled_result = changelog_disabled.log_entries_ext(1, 11, /*batch_size_hint_in_bytes=*/0, /*peer_id=*/42);
    ASSERT_NE(disabled_result, nullptr);
    ASSERT_EQ(disabled_result->size(), 10u);
    for (size_t i = 0; i < 10; ++i)
        EXPECT_EQ((*direct_result)[i]->get_term(), (*disabled_result)[i]->get_term());
}

// serveReadAhead runs without changelog_lock, so a concurrent append must not deadlock while a fill is
// wedged; and the wedged fill's serve must escape via the serve_wait timeout fallback (blocking direct
// read), still returning the correct entries, all while the failpoint remains enabled.
TYPED_TEST(CoordinationChangelogTest, ReadAheadWedgedFill)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Read-ahead engine mechanics are independent of compression; body always uses "
                        "compress_logs=false.";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{
            .force_sync = false,
            .compress_logs = false,
            .rotate_interval = 10,
            .latest_logs_cache_size_threshold = 1,
        },
        DB::FlushSettings(),
        DB::ReadAheadSettings{.enabled = true, .window_bytes = 64 * 1024 * 1024, .max_peer_readers = 4, .serve_wait_timeout_ms = 100, .commit_window_bytes = 1},
        this->keeper_context);
    changelog.init(0, 0);

    for (size_t i = 0; i < 10; ++i)
    {
        auto entry = getLogEntry("readahead_test_l2_test5", i + 1);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_readahead_fill_wedge);

    std::atomic<int64_t> elapsed_ms{0};
    std::promise<nuraft::ptr<std::vector<nuraft::ptr<nuraft::log_entry>>>> result_promise;
    std::thread reader([&]
    {
        const auto start = std::chrono::steady_clock::now();
        auto result = changelog.log_entries_ext(1, 6, /*batch_size_hint_in_bytes=*/0, /*peer_id=*/1);
        elapsed_ms.store(std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start).count());
        result_promise.set_value(std::move(result));
    });

    std::promise<void> append_done;
    std::thread appender([&]
    {
        auto entry = getLogEntry("new_entry", 11);
        changelog.append(entry);
        changelog.end_of_append_batch(0, 0);
        append_done.set_value();
    });

    auto append_fut = append_done.get_future();
    ASSERT_EQ(append_fut.wait_for(std::chrono::seconds(5)), std::future_status::ready)
        << "append deadlocked while the read-ahead fill is wedged";

    // The serve must escape the still-wedged fill via the serve_wait timeout fallback and deliver the
    // correct entries -- checked here, before the failpoint is disabled, to prove the escape is
    // deterministic rather than an artifact of releasing the fill early.
    auto result_fut = result_promise.get_future();
    ASSERT_EQ(result_fut.wait_for(std::chrono::seconds(5)), std::future_status::ready)
        << "serve did not escape the wedged fill via the serve_wait timeout fallback";

    auto result = result_fut.get();
    EXPECT_LE(elapsed_ms.load(), 5000);
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->size(), 5u);
    for (size_t i = 0; i < 5; ++i)
        EXPECT_EQ((*result)[i]->get_term(), static_cast<uint64_t>(i + 1));

    DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_readahead_fill_wedge);

    reader.join();
    appender.join();
}

// When a serve-wait timeout falls back to a direct read, the reader must be left alone: the fill
// keeps its cursor and its open file, so the next request is served from the deque rather than
// paying another fallback. It re-decodes the range the fallback served, which appendChunk clamps;
// that waste is bounded by that range and paid once, not once per request.
TYPED_TEST(CoordinationChangelogTest, ReadAheadTimeoutFallbackKeepsFillRunning)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Read-ahead engine mechanics are independent of compression; body always uses "
                        "compress_logs=false.";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    constexpr uint64_t total = 10;

    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 1000, // keep every entry in a single file: no boundary confounds the fill accounting
        .latest_logs_cache_size_threshold = 1,
    };
    const DB::ReadAheadSettings readahead_settings{
        .enabled = true, .window_bytes = 64 * 1024 * 1024, .max_peer_readers = 4, .serve_wait_timeout_ms = 2000, .chunk_size = 1, .commit_window_bytes = 1};

    // Write+close, then re-derive from disk so every entry is deterministically NOT in latest_logs_cache
    // (a live instance's refreshCache() races the write thread and could serve from memory instead).
    {
        DB::KeeperLogStore writer(settings, DB::FlushSettings(), readahead_settings, this->keeper_context);
        writer.init(0, 0);
        for (uint64_t i = 1; i <= total; ++i)
        {
            auto entry = getLogEntry("readahead_timeout_fast_forward", i);
            writer.append(entry);
        }
        writer.end_of_append_batch(0, 0);
        waitDurableLogs(writer);
    }

    DB::KeeperLogStore changelog(settings, DB::FlushSettings(), readahead_settings, this->keeper_context);
    changelog.init(0, 0);

    const uint64_t decoded_baseline = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadFillDecodedEntries];
    const uint64_t fallbacks_baseline = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadTimeoutFallbacks];
    const uint64_t reopens_baseline = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadFillReopens];

    constexpr int32_t peer_id = 7;

    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_readahead_fill_wedge);

    // Requests [1, 6): the wedged fill produces nothing within serve_wait_timeout_ms, so this must
    // escape via the timeout fallback and serve entries 1-5 directly.
    auto first_batch = changelog.log_entries_ext(1, 6, /*batch_size_hint_in_bytes=*/0, peer_id);

    const uint64_t fallbacks_after_first = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadTimeoutFallbacks];
    EXPECT_EQ(fallbacks_after_first - fallbacks_baseline, 1u) << "Exactly one timeout fallback must be recorded for the wedged batch";

    ASSERT_NE(first_batch, nullptr);
    ASSERT_EQ(first_batch->size(), 5u);
    for (size_t i = 0; i < 5; ++i)
        EXPECT_EQ((*first_batch)[i]->get_term(), static_cast<uint64_t>(i + 1));

    // Still wedged: the cursor has not yet been given a chance to run at all -- no decode should
    // have happened yet.
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadFillDecodedEntries], decoded_baseline)
        << "The wedged fill must not have decoded anything before being unwedged";

    DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_readahead_fill_wedge);

    // advance_reader_to moved the deque front to index 6, so this batch is served from the deque with
    // no further timeout fallback.
    auto second_batch = changelog.log_entries_ext(6, 11, /*batch_size_hint_in_bytes=*/0, peer_id);

    const uint64_t fallbacks_after_second = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadTimeoutFallbacks];
    EXPECT_EQ(fallbacks_after_second, fallbacks_after_first)
        << "The second batch must be served from the read-ahead deque, not another timeout fallback";

    ASSERT_NE(second_batch, nullptr);
    ASSERT_EQ(second_batch->size(), 5u);
    for (size_t i = 0; i < 5; ++i)
        EXPECT_EQ((*second_batch)[i]->get_term(), static_cast<uint64_t>(i + 6));

    // The fallback no longer resets the reader, so the cursor resumes where it was and re-decodes the
    // already-served [1, 5] before appendChunk clamps it against decoded_front_index. That waste is
    // bounded by the range the fallback served, which is what matters: it is paid once, not once per
    // request, because the reader survives.
    const uint64_t decoded_total = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadFillDecodedEntries] - decoded_baseline;
    EXPECT_GE(decoded_total, 5u) << "The fill must have decoded the legitimate entries for [6, 11)";
    EXPECT_LE(decoded_total, total) << "The re-decode must be bounded by the range the fallback served";

    // The load-bearing property of keeping the reader: the fill never lost its open file, so the next
    // request costs no reopen. Resetting it here used to drop held_buf and pay a fresh open per serve.
    const uint64_t reopens_total = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadFillReopens] - reopens_baseline;
    EXPECT_LE(reopens_total, 1u) << "The timeout fallback must not have cost the fill its open changelog file";
}

// A fill-task exception must not poison the shared read-ahead pool: the reader transitions to Error,
// wakes the blocked serve immediately, and a later serve recreates a fresh reader.
TYPED_TEST(CoordinationChangelogTest, ReadAheadFillExceptionRecovers)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Read-ahead engine mechanics are independent of compression; body always uses "
                        "compress_logs=false.";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    constexpr uint64_t total = 10;

    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 1000,
        .latest_logs_cache_size_threshold = 1,
    };
    const DB::ReadAheadSettings readahead_settings{
        .enabled = true, .window_bytes = 64 * 1024 * 1024, .max_peer_readers = 4, .serve_wait_timeout_ms = 5000, .chunk_size = 1, .commit_window_bytes = 1};

    // Write+close, then re-derive from disk so entries aren't in latest_logs_cache.
    {
        DB::KeeperLogStore writer(settings, DB::FlushSettings(), readahead_settings, this->keeper_context);
        writer.init(0, 0);
        for (uint64_t i = 1; i <= total; ++i)
        {
            auto entry = getLogEntry("readahead_fill_exception", i);
            writer.append(entry);
        }
        writer.end_of_append_batch(0, 0);
        waitDurableLogs(writer);
    }

    DB::KeeperLogStore changelog(settings, DB::FlushSettings(), readahead_settings, this->keeper_context);
    changelog.init(0, 0);

    constexpr int32_t peer_id = 3;

    const uint64_t fallbacks_baseline = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadTimeoutFallbacks];
    const uint64_t created_baseline = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadReadersCreated];

    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_readahead_fill_exception);

    auto first_batch = changelog.log_entries_ext(1, 6, /*batch_size_hint_in_bytes=*/0, peer_id);

    ASSERT_NE(first_batch, nullptr);
    ASSERT_EQ(first_batch->size(), 5u);
    for (size_t i = 0; i < 5; ++i)
        EXPECT_EQ((*first_batch)[i]->get_term(), static_cast<uint64_t>(i + 1));

    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadTimeoutFallbacks], fallbacks_baseline)
        << "Must wake via the reader's Error state, not the serve_wait timeout";

    DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_readahead_fill_exception);

    auto second_batch = changelog.log_entries_ext(6, 11, /*batch_size_hint_in_bytes=*/0, peer_id);
    ASSERT_NE(second_batch, nullptr);
    ASSERT_EQ(second_batch->size(), 5u);
    for (size_t i = 0; i < 5; ++i)
        EXPECT_EQ((*second_batch)[i]->get_term(), static_cast<uint64_t>(i + 6));

    EXPECT_GE(ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadReadersCreated] - created_baseline, 2u)
        << "The Error reader must have been retired and a fresh one created";
}

// A wedged fill task keeps occupying its pool thread even after its reader is logically retired, since
// the OS thread hasn't returned to the pool yet. makeReaderLocked must trySchedule (fail fast) rather
// than block under readers_mutex, and the caller must degrade to a direct read instead of hanging.
TYPED_TEST(CoordinationChangelogTest, ReadAheadPoolSaturationFallsBackToDirectRead)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Read-ahead engine mechanics are independent of compression; body always uses "
                        "compress_logs=false.";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 100,
        .latest_logs_cache_size_threshold = 1,
    };
    const DB::ReadAheadSettings readahead_settings{
        .enabled = true,
        .window_bytes = 64 * 1024 * 1024,
        .max_peer_readers = 2,
        .eviction_timeout_ms = 1,
        .pool_threads = 0,
        .serve_wait_timeout_ms = 100,
        .commit_window_bytes = 1,
    };

    // Write+close, then re-derive from disk so logs_location/valid_runs are ready for read-ahead
    // (see ReadAheadBoundedCursor for the same pitfall with a live instance).
    {
        DB::KeeperLogStore writer(settings, DB::FlushSettings(), readahead_settings, this->keeper_context);
        writer.init(0, 0);
        for (uint64_t i = 1; i <= 20; ++i)
        {
            auto entry = getLogEntry("readahead_pool_saturation", i);
            writer.append(entry);
        }
        writer.end_of_append_batch(0, 0);
        waitDurableLogs(writer);
    }

    DB::KeeperLogStore changelog(settings, DB::FlushSettings(), readahead_settings, this->keeper_context);
    changelog.init(0, 0);

    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_readahead_fill_wedge);

    const uint64_t rejected_before = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadScheduleRejected];

    // The pool holds (max_peer_readers + 1) threads and 2x that as total queue capacity (running +
    // queued). eviction_timeout_ms=1 lets evictIdleReadersLocked reap each reader's map entry while
    // its fill task is still wedged occupying a pool slot, so repeated distinct requests each consume
    // a fresh slot without ever freeing an old one.
    const size_t pool_capacity = 2 * (readahead_settings.max_peer_readers + 1);
    int32_t next_peer_id = 1;
    for (size_t i = 0; i < pool_capacity; ++i)
    {
        if (i == pool_capacity / 2)
        {
            auto commit_entry = changelog.entry_at_ext(1, /*for_commit=*/true);
            ASSERT_NE(commit_entry, nullptr);
            EXPECT_EQ(commit_entry->get_term(), 1u);
            continue;
        }
        auto peer_batch = changelog.log_entries_ext(1, 6, /*batch_size_hint_in_bytes=*/0, next_peer_id++);
        ASSERT_NE(peer_batch, nullptr);
        EXPECT_EQ(peer_batch->size(), 5u);
    }

    // The pool is now fully occupied; a new reader's fill scheduling must trySchedule-fail and fall
    // back to a direct read instead of wedging on the saturated pool.
    auto peer_final = changelog.log_entries_ext(1, 6, /*batch_size_hint_in_bytes=*/0, next_peer_id);
    ASSERT_NE(peer_final, nullptr);
    ASSERT_EQ(peer_final->size(), 5u);
    for (size_t i = 0; i < 5; ++i)
        EXPECT_EQ((*peer_final)[i]->get_term(), static_cast<uint64_t>(i + 1));

    const uint64_t rejected_after = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadScheduleRejected];
    EXPECT_GT(rejected_after, rejected_before)
        << "A saturated read-ahead pool must reject the new reader's fill scheduling instead of blocking, "
           "and the caller must fall back to a direct read";

    DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_readahead_fill_wedge);
}

// Rewind must clear the deque and return contiguous entries from the new start.
TYPED_TEST(CoordinationChangelogTest, ReadAheadNonSequentialRewind)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Read-ahead engine mechanics are independent of compression; body always uses "
                        "compress_logs=false.";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{
            .force_sync = false,
            .compress_logs = false,
            .rotate_interval = 5,
            .latest_logs_cache_size_threshold = 1,
        },
        DB::FlushSettings(),
        DB::ReadAheadSettings{.enabled = true, .window_bytes = 64 * 1024 * 1024, .max_peer_readers = 4, .serve_wait_timeout_ms = 100, .commit_window_bytes = 1},
        this->keeper_context);
    changelog.init(0, 0);

    for (size_t i = 0; i < 20; ++i)
    {
        auto entry = getLogEntry("readahead_test_l2_test9", i + 1);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    auto r1 = changelog.log_entries_ext(1, 6, 0, /*peer_id=*/2);
    ASSERT_NE(r1, nullptr);
    ASSERT_EQ(r1->size(), 5u);

    auto r2 = changelog.log_entries_ext(1, 4, 0, /*peer_id=*/2);
    ASSERT_NE(r2, nullptr);
    ASSERT_EQ(r2->size(), 3u);
    for (size_t i = 0; i < 3; ++i)
        EXPECT_EQ((*r2)[i]->get_term(), static_cast<uint64_t>(i + 1));
}

// Compaction must retire the peer's terminal reader (the next request must create a fresh one), and
// reads of fully-compacted ranges must not crash or deadlock.
TYPED_TEST(CoordinationChangelogTest, ReadAheadCompactionReaderLifecycle)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Read-ahead engine mechanics are independent of compression; body always uses "
                        "compress_logs=false.";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{
            .force_sync = false,
            .compress_logs = false,
            .rotate_interval = 5,
            .latest_logs_cache_size_threshold = 1,
        },
        DB::FlushSettings(),
        DB::ReadAheadSettings{.enabled = true, .window_bytes = 64 * 1024 * 1024, .max_peer_readers = 4, .serve_wait_timeout_ms = 100, .commit_window_bytes = 1},
        this->keeper_context);
    changelog.init(0, 0);

    for (size_t i = 0; i < 20; ++i)
    {
        auto entry = getLogEntry("compaction_lifecycle", i + 1);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    auto r1 = changelog.log_entries_ext(1, 6, 0, /*peer_id=*/6);
    ASSERT_NE(r1, nullptr);
    ASSERT_EQ(r1->size(), 5u);
    for (size_t i = 0; i < 5; ++i)
        EXPECT_EQ((*r1)[i]->get_term(), static_cast<uint64_t>(i + 1));

    changelog.compact(15);

    // The next serve call reaps the terminal reader (Compacted due to compaction) and creates a new one
    // for entries 16-20. The fill may still be in-flight when compact returns; serve_wait_timeout_ms
    // (100ms) bounds the wait, and the direct-read fallback still returns correct data.
    auto r2 = changelog.log_entries_ext(16, 21, 0, /*peer_id=*/6);
    ASSERT_NE(r2, nullptr);
    ASSERT_EQ(r2->size(), 5u);
    for (size_t i = 0; i < 5; ++i)
        EXPECT_EQ((*r2)[i]->get_term(), static_cast<uint64_t>(16 + i));

    changelog.compact(20);

    // Fully compacted range: nullptr is the expected steady-state result, but this must not crash or
    // deadlock even if a reader still in flight hands back a short batch instead.
    auto r3 = changelog.log_entries_ext(1, 6, 0, /*peer_id=*/6);
    if (r3 != nullptr)
        EXPECT_LE(r3->size(), 5u);
}


// TSan stress: interleave appends, read-ahead serves, and compaction.
TYPED_TEST(CoordinationChangelogTest, ReadAheadTSanStress)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Read-ahead engine mechanics are independent of compression; body always uses "
                        "compress_logs=false.";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{
            .force_sync = false,
            .compress_logs = false,
            .rotate_interval = 5,
            .latest_logs_cache_size_threshold = 1,
        },
        DB::FlushSettings(),
        DB::ReadAheadSettings{.enabled = true, .window_bytes = 64 * 1024 * 1024, .max_peer_readers = 4, .serve_wait_timeout_ms = 100, .commit_window_bytes = 1},
        this->keeper_context);
    changelog.init(0, 0);

    for (size_t i = 0; i < 50; ++i)
    {
        auto entry = getLogEntry("l2_stress", i + 1);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    std::atomic<bool> stop{false};
    std::atomic<int> appended{50};

    std::thread appender([&]
    {
        while (!stop.load(std::memory_order_relaxed))
        {
            int idx = appended.fetch_add(1, std::memory_order_relaxed);
            auto entry = getLogEntry("l2_stress", static_cast<size_t>(idx) + 1);
            changelog.append(entry);
            changelog.end_of_append_batch(0, 0);
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
    });

    constexpr int NUM_READERS = 3;
    std::vector<std::thread> readers;
    readers.reserve(NUM_READERS);
    for (int peer = 0; peer < NUM_READERS; ++peer)
    {
        readers.emplace_back([&, peer]
        {
            size_t start = 1;
            while (!stop.load(std::memory_order_relaxed))
            {
                size_t end = std::min(start + 5, static_cast<size_t>(appended.load(std::memory_order_relaxed)));
                if (end <= start)
                {
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                    continue;
                }
                auto result = changelog.log_entries_ext(
                    start, end, /*batch_size_hint_in_bytes=*/0, static_cast<int32_t>(peer + 1));
                if (result != nullptr)
                    start += result->size();
                else
                    start = 1;
            }
        });
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    stop.store(true, std::memory_order_relaxed);

    appender.join();
    for (auto & t : readers)
        t.join();
}

// A peer catching up across several sealed-file rotations must reuse the same reader instead of being
// torn down and recreated at every boundary: fillTask now parks on a cursor-less EOF instead of exiting.
TYPED_TEST(CoordinationChangelogTest, ReadAheadReaderSurvivesFileBoundaries)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Read-ahead engine mechanics are independent of compression; body always uses "
                        "compress_logs=false.";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 5,
        .latest_logs_cache_size_threshold = 1,
    };

    // Write+close, then re-derive from disk via a fresh instance's init-read path (see
    // ReadAheadBoundedCursor) so latest_logs_cache eviction is deterministic.
    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t i = 1; i <= 40; ++i)
            writer.appendEntry(i, getLogEntry("boundary_survive_" + std::to_string(i), i));
        writer.flush();
    }

    DB::Changelog changelog(
        this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{.enabled = true, .serve_wait_timeout_ms = 5000}, this->keeper_context);
    changelog.readChangelogAndInitWriter(0, 0);

    const int32_t peer_id = 31;
    const uint64_t created_before = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadReadersCreated];
    const uint64_t fill_decoded_before = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadFillDecodedEntries];
    const uint64_t from_file_before = ProfileEvents::global_counters[ProfileEvents::KeeperLogsEntryReadFromFile];

    // 8 files of 5 entries each: 7 file-boundary crossings, well over the required 3.
    for (uint64_t start = 1; start <= 40; start += 5)
    {
        auto plan = changelog.getReadAheadPlan(start, start + 5, 0);
        ASSERT_TRUE(plan.read_ahead_window.has_value());
        auto entries = changelog.serveReadAhead(peer_id, plan);
        ASSERT_NE(entries, nullptr);
        ASSERT_EQ(entries->size(), 5u);
        for (uint64_t i = 0; i < 5; ++i)
            EXPECT_EQ((*entries)[i]->get_term(), start + i) << "Wrong term at index " << (start + i);
    }

    const uint64_t created_after = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadReadersCreated];
    EXPECT_EQ(created_after - created_before, 1u)
        << "Crossing sealed-file boundaries must not tear down and recreate the read-ahead reader";

    // The fill's decodes count only into KeeperLogsReadAheadFillDecodedEntries, never into
    // KeeperLogsEntryReadFromFile (the direct-read counter), so no direct-read fallback should have occurred.
    const uint64_t fill_decoded_after = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadFillDecodedEntries];
    const uint64_t from_file_after = ProfileEvents::global_counters[ProfileEvents::KeeperLogsEntryReadFromFile];
    EXPECT_EQ(from_file_after, from_file_before) << "No entry should have needed a direct-read fallback across the boundaries";
    EXPECT_GT(fill_decoded_after, fill_decoded_before) << "Entries must have been decoded by the fill";
}


// A reader chasing the moving tip of the active (unrotated) file must resume in place rather than being
// recreated -- same park-on-EOF mechanism as a sealed-file boundary, against a moving tip instead.
TYPED_TEST(CoordinationChangelogTest, ReadAheadReaderSurvivesActiveFileTipCatchup)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Read-ahead engine mechanics are independent of compression; body always uses "
                        "compress_logs=false.";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 1000, // single active (unrotated) file for the whole test
        .latest_logs_cache_size_threshold = 1,
    };

    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t i = 1; i <= 20; ++i)
            writer.appendEntry(i, getLogEntry("tip_catchup_" + std::to_string(i), i));
        writer.flush();
    }

    this->keeper_context->setLastCommitIndex(20);

    DB::Changelog changelog(
        this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{.enabled = true, .serve_wait_timeout_ms = 5000}, this->keeper_context);
    changelog.readChangelogAndInitWriter(0, 0);

    const int32_t peer_id = 41;
    const uint64_t created_before = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadReadersCreated];

    auto plan1 = changelog.getReadAheadPlan(1, 11, 0);
    ASSERT_TRUE(plan1.read_ahead_window.has_value());
    auto entries1 = changelog.serveReadAhead(peer_id, plan1);
    ASSERT_NE(entries1, nullptr);
    ASSERT_EQ(entries1->size(), 10u);
    for (uint64_t i = 0; i < 10; ++i)
        EXPECT_EQ((*entries1)[i]->get_term(), i + 1) << "Wrong term at index " << (i + 1);

    // The window covers the whole flushed file, so the fill parks at the tip once it catches up. Two
    // more rounds chase that tip: append past the boundary, flush, read with the SAME reader.
    for (int round = 0; round < 2; ++round)
    {
        const uint64_t base = 20 + static_cast<uint64_t>(round) * 30;
        for (uint64_t i = base + 1; i <= base + 30; ++i)
            changelog.appendEntry(i, getLogEntry("tip_catchup_" + std::to_string(i), i));
        changelog.flush();

        auto plan = changelog.getReadAheadPlan(base + 1, base + 11, 0);
        auto entries = changelog.serveReadAhead(peer_id, plan);
        ASSERT_NE(entries, nullptr);
        ASSERT_EQ(entries->size(), 10u);
        for (uint64_t i = 0; i < 10; ++i)
            EXPECT_EQ((*entries)[i]->get_term(), base + 1 + i) << "Wrong term at index " << (base + 1 + i);
    }

    const uint64_t created_after = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadReadersCreated];
    EXPECT_EQ(created_after - created_before, 1u)
        << "Chasing the active file's moving tip must not force the reader to be recreated";
}

// Race installing a new cursor while the fill task is parked at the "EOF with nothing queued" decision
// point: must never miss the wakeup or force the reader to be recreated.
TYPED_TEST(CoordinationChangelogTest, ReadAheadParkOnEofRace)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Read-ahead engine mechanics are independent of compression; body always uses "
                        "compress_logs=false.";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 5,
        .latest_logs_cache_size_threshold = 1,
    };

    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t i = 1; i <= 10; ++i)
            writer.appendEntry(i, getLogEntry("park_race_" + std::to_string(i), i));
        writer.flush();
    }

    DB::Changelog changelog(
        this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{.enabled = true, .serve_wait_timeout_ms = 5000}, this->keeper_context);
    changelog.readChangelogAndInitWriter(0, 0);

    const int32_t peer_id = 51;
    const uint64_t created_before = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadReadersCreated];

    auto plan1 = changelog.getReadAheadPlan(1, 6, 0);
    ASSERT_TRUE(plan1.read_ahead_window.has_value());
    ASSERT_EQ(plan1.read_ahead_window->front().count, 5u) << "file1 holds exactly 5 entries with rotate_interval=5";

    auto plan2 = changelog.getReadAheadPlan(6, 11, 0);
    ASSERT_TRUE(plan2.read_ahead_window.has_value());

    // Must arm before the fill task reaches the Eof/park point, or waitForPause() below would hang.
    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_readahead_park_armed);

    // Runs on a separate thread: the failpoint blocks while holding deque_mutex, which drainReader also
    // needs, so calling this synchronously would self-deadlock.
    std::promise<DB::LogEntriesPtr> first_promise;
    std::thread first_reader([&]
    {
        first_promise.set_value(changelog.serveReadAhead(peer_id, plan1));
    });

    DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_changelog_readahead_park_armed);

    // The fill is parked holding deque_mutex; this install will block on it until the failpoint releases.
    std::promise<DB::LogEntriesPtr> second_promise;
    std::thread second_reader([&]
    {
        second_promise.set_value(changelog.serveReadAhead(peer_id, plan2));
    });

    DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_readahead_park_armed);

    auto entries1 = first_promise.get_future().get();
    auto entries2 = second_promise.get_future().get();
    first_reader.join();
    second_reader.join();

    ASSERT_NE(entries1, nullptr);
    ASSERT_EQ(entries1->size(), 5u);
    for (uint64_t i = 0; i < 5; ++i)
        EXPECT_EQ((*entries1)[i]->get_term(), i + 1) << "Wrong term at index " << (i + 1);

    ASSERT_NE(entries2, nullptr);
    ASSERT_EQ(entries2->size(), 5u);
    for (uint64_t i = 0; i < 5; ++i)
        EXPECT_EQ((*entries2)[i]->get_term(), 6 + i) << "Wrong term at index " << (6 + i);

    const uint64_t created_after = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadReadersCreated];
    EXPECT_EQ(created_after - created_before, 1u)
        << "Racing an install against the EOF park must never force the reader to be recreated";
}

// Without byte-aware chunking, a single decodeChunk call can overshoot window_budget_bytes by up to
// chunk_size * entry_size; the fix must keep the buffered total within budget + one entry's size.
TYPED_TEST(CoordinationChangelogTest, ReadAheadByteAwareChunking)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Compressed logs not supported in executeReadPlan seek path";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 100,
        .latest_logs_cache_size_threshold = 1,
    };

    // Measured directly so the test doesn't guess at internal serialization overhead.
    const std::string big_payload(20000, 'x');
    const size_t entry_size = getLogEntry(big_payload, 1)->get_buf().size();

    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t i = 1; i <= 20; ++i)
            writer.appendEntry(i, getLogEntry(big_payload, i));
        writer.flush();
    }

    this->keeper_context->setLastCommitIndex(20);

    // budget sized to ~1.5 entries; chunk_size covers the whole 20-entry file, so an unbounded chunk
    // decode (the pre-fix behavior) would pull in all 20 entries in a single decodeChunk call.
    const size_t budget = entry_size + entry_size / 2;
    DB::Changelog changelog(
        this->log,
        settings,
        DB::FlushSettings(),
        DB::ReadAheadSettings{
            .enabled = true, .window_bytes = budget, .max_peer_readers = 8, .serve_wait_timeout_ms = 5000, .chunk_size = 25},
        this->keeper_context);
    changelog.readChangelogAndInitWriter(0, 0);

    const int32_t peer_id = 61;

    // Request only the first entry; the window naturally covers the whole file, so the fill decodes ahead.
    auto plan = changelog.getReadAheadPlan(1, 2, 0);
    ASSERT_TRUE(plan.read_ahead_window.has_value());
    ASSERT_FALSE(plan.read_ahead_window->empty());
    EXPECT_EQ(plan.read_ahead_window->front().count, 20u);

    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_readahead_park_armed);

    // Runs on a separate thread: the failpoint blocks while holding deque_mutex, which drainReader also
    // needs, so calling this synchronously would self-deadlock.
    std::promise<DB::LogEntriesPtr> result_promise;
    std::thread reader([&]
    {
        result_promise.set_value(changelog.serveReadAhead(peer_id, plan));
    });

    // Wait for the background fill to park at the byte budget, then let it enter cv.wait (which
    // releases deque_mutex) before reading the buffered byte total below.
    DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_changelog_readahead_park_armed);
    DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_readahead_park_armed);

    const size_t decoded_bytes_at_park = changelog.getReaderDecodedBytesForTests(peer_id);

    auto entries = result_promise.get_future().get();
    reader.join();

    ASSERT_NE(entries, nullptr);
    ASSERT_EQ(entries->size(), 1u);

    EXPECT_GT(decoded_bytes_at_park, 0u) << "Forward-progress guarantee: at least one entry must have been buffered";
    EXPECT_LE(decoded_bytes_at_park, budget + entry_size)
        << "Byte-aware chunking must not overshoot the budget by more than one entry's size";
}


// A peer reader idle after disk catch-up must be evicted even once follow-up requests are served
// purely from latest_logs_cache (never re-entering the reader-acquisition path).
TYPED_TEST(CoordinationChangelogTest, ReadAheadIdleReaderEvictedAfterCacheHitCatchup)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Compressed logs not supported in executeReadPlan seek path";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    constexpr uint64_t total = 100;
    constexpr uint64_t cached_tail = 20;
    const std::string payload = "peer_idle_evict_pad_entry";
    const uint64_t threshold = cached_tail * DB::cachedLogEntryBytes(getLogEntry(payload, 1));

    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 10,
        .latest_logs_cache_size_threshold = threshold,
    };
    const DB::ReadAheadSettings readahead_settings{
        .enabled = true,
        .window_bytes = 64 * 1024 * 1024,
        .max_peer_readers = 8,
        .eviction_timeout_ms = 0,
        .serve_wait_timeout_ms = 5000,
        .commit_window_bytes = 1,
    };

    // Fresh instance's init-read path deterministically pins the cache boundary.
    {
        DB::KeeperLogStore writer(settings, DB::FlushSettings(), readahead_settings, this->keeper_context);
        writer.init(0, 0);
        for (uint64_t i = 1; i <= total; ++i)
        {
            auto entry = getLogEntry(payload, i);
            writer.append(entry);
        }
        writer.end_of_append_batch(0, 0);
        waitDurableLogs(writer);
    }

    // Forced serial startup read: this test depends on the old behavior of fully populating
    // latest_logs_cache, whereas the parallel path only seeds the last entry (see
    // StartupReadCacheIndependence).
    DB::KeeperLogStore changelog(settings, DB::FlushSettings(), readahead_settings, this->keeper_context);
    changelog.setForceSerialStartupReadForTesting(true);
    changelog.init(0, 0);

    constexpr int32_t peer_id = 4;

    auto disk_batch = changelog.log_entries_ext(1, 6, /*batch_size_hint_in_bytes=*/0, peer_id);
    ASSERT_NE(disk_batch, nullptr);
    ASSERT_EQ(disk_batch->size(), 5u);

    const uint64_t created_before_hit = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadReadersCreated];

    // Entirely within the cached tail: serveReadAhead takes the cache-hit early return.
    auto cache_hit
        = changelog.log_entries_ext(total - cached_tail + 1, total - cached_tail + 2, /*batch_size_hint_in_bytes=*/0, peer_id);
    ASSERT_NE(cache_hit, nullptr);
    ASSERT_EQ(cache_hit->size(), 1u);

    EXPECT_EQ(changelog.getReaderDecodedBytesForTests(peer_id), 0u) << "The idle peer reader must be evicted";

    auto disk_batch2 = changelog.log_entries_ext(6, 11, /*batch_size_hint_in_bytes=*/0, peer_id);
    ASSERT_NE(disk_batch2, nullptr);
    ASSERT_EQ(disk_batch2->size(), 5u);

    const uint64_t created_after_hit = ProfileEvents::global_counters[ProfileEvents::KeeperLogsReadAheadReadersCreated];
    EXPECT_GT(created_after_hit, created_before_hit) << "The evicted reader must have been recreated";
}

// The commit reader is exempt from capacity limits but not idle eviction; refreshCache is the only
// scan opportunity when serveReadAhead never runs (single-node/write-only).
TYPED_TEST(CoordinationChangelogTest, CommitReadAheadIdleReaderEvictedViaRefreshCache)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Compressed logs not supported in executeReadPlan seek path";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    constexpr uint64_t total = 100;
    constexpr uint64_t cached_tail = 20;
    const std::string payload = "commit_idle_evict_pad_entry";
    const uint64_t threshold = cached_tail * DB::cachedLogEntryBytes(getLogEntry(payload, 1));

    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 10,
        .latest_logs_cache_size_threshold = threshold,
    };
    const DB::ReadAheadSettings readahead_settings{
        .enabled = false, .eviction_timeout_ms = 0, .serve_wait_timeout_ms = 5000, .commit_window_bytes = 64 * 1024 * 1024};

    {
        DB::KeeperLogStore writer(settings, DB::FlushSettings(), readahead_settings, this->keeper_context);
        writer.init(0, 0);
        for (uint64_t i = 1; i <= total; ++i)
        {
            auto entry = getLogEntry(payload, i);
            writer.append(entry);
        }
        writer.end_of_append_batch(0, 0);
        waitDurableLogs(writer);
    }

    DB::KeeperLogStore changelog(settings, DB::FlushSettings(), readahead_settings, this->keeper_context);
    changelog.init(0, 0);

    auto entry1 = changelog.entry_at_ext(1, /*for_commit=*/true);
    ASSERT_NE(entry1, nullptr);
    EXPECT_EQ(entry1->get_term(), 1u);
    ASSERT_TRUE(changelog.hasCommitReaderForTests());

    // Hand off to the latest cache; the commit reader is now idle.
    for (uint64_t i = total - cached_tail + 1; i <= total; ++i)
    {
        auto entry = changelog.entry_at_ext(i, /*for_commit=*/true);
        ASSERT_NE(entry, nullptr);
        EXPECT_EQ(entry->get_term(), i);
    }

    // flush() -> refreshCache() -> maybeEvictIdleReaders() is what triggers the retirement below.
    changelog.flush();

    EXPECT_FALSE(changelog.hasCommitReaderForTests()) << "The idle commit reader must be retired";

    auto entry2 = changelog.entry_at_ext(2, /*for_commit=*/true);
    ASSERT_NE(entry2, nullptr);
    EXPECT_EQ(entry2->get_term(), 2u);
    EXPECT_TRUE(changelog.hasCommitReaderForTests());
}

// Tests: parallel startup read (log_startup_read_max_streams / log_startup_read_buffer_size).

// A file that disappears between directory discovery and the actual read must abort startup with
// an exception on every dispatch path, not be silently treated as empty/missing.
TYPED_TEST(CoordinationChangelogTest, StartupReadOpenFailureAbortsStartup)
{
    if (this->enable_compression)
        GTEST_SKIP() << "compressed changelogs always dispatch to serial";

    for (bool delete_last_file : {true, false})
    {
        SCOPED_TRACE(std::string("delete_last_file=") + (delete_last_file ? "true" : "false"));

        ChangelogDirTest test("./logs");
        this->setLogDirectory("./logs");

        const DB::LogFileSettings settings{
            .force_sync = false,
            .compress_logs = false,
            .rotate_interval = 10,
        };

        {
            DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            writer.readChangelogAndInitWriter(0, 0);
            for (uint64_t i = 1; i <= 30; ++i)
                writer.appendEntry(i, getLogEntry("entry_" + std::to_string(i), i));
            writer.flush();
        }

        const std::vector<std::string> all_files{"./logs/changelog_1_10.bin", "./logs/changelog_11_20.bin", "./logs/changelog_21_30.bin"};
        for (const auto & path : all_files)
            ASSERT_TRUE(fs::exists(path)) << path;

        const std::string & file_to_delete = delete_last_file ? all_files[2] : all_files[1];

        /// Construct readers (directory discovery) before the file disappears.
        DB::LogFileSettings serial_via_streams_settings = settings;
        serial_via_streams_settings.startup_read_max_streams = 1;

        DB::Changelog default_dispatch_reader(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        DB::Changelog force_serial_reader(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        force_serial_reader.setForceSerialStartupReadForTesting(true);
        DB::Changelog streams_one_reader(
            this->log, serial_via_streams_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);

        fs::remove(file_to_delete);

        EXPECT_THROW(default_dispatch_reader.readChangelogAndInitWriter(0, 0), DB::Exception);
        EXPECT_THROW(force_serial_reader.readChangelogAndInitWriter(0, 0), DB::Exception);
        EXPECT_THROW(streams_one_reader.readChangelogAndInitWriter(0, 0), DB::Exception);

        for (const auto & path : all_files)
            if (path != file_to_delete)
                EXPECT_TRUE(fs::exists(path)) << path << " must survive a failed startup read";
    }
}


// A stale out-of-scope compressed file must not force the serial fallback.
TYPED_TEST(CoordinationChangelogTest, StartupReadOutOfScopeCompressionDoesNotForceSerial)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    /// Write compressed files, then continue uncompressed past them.
    {
        const DB::LogFileSettings compressed_settings{.force_sync = false, .compress_logs = true, .rotate_interval = 10};
        DB::Changelog writer(this->log, compressed_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t i = 1; i <= 20; ++i)
            writer.appendEntry(i, getLogEntry("entry_" + std::to_string(i), i));
        writer.flush();
    }
    ASSERT_TRUE(fs::exists("./logs/changelog_1_10.bin.zstd"));
    ASSERT_TRUE(fs::exists("./logs/changelog_11_20.bin.zstd"));

    const DB::LogFileSettings uncompressed_settings{.force_sync = false, .compress_logs = false, .rotate_interval = 10};
    {
        DB::Changelog writer(this->log, uncompressed_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t i = 21; i <= 50; ++i)
            writer.appendEntry(i, getLogEntry("entry_" + std::to_string(i), i));
        writer.flush();
    }
    ASSERT_TRUE(fs::exists("./logs/changelog_21_30.bin"));
    ASSERT_TRUE(fs::exists("./logs/changelog_31_40.bin"));
    ASSERT_TRUE(fs::exists("./logs/changelog_41_50.bin"));

    /// start_to_read_from = 26, so both compressed files are out of scope.
    const uint64_t before = ProfileEvents::global_counters[ProfileEvents::KeeperChangelogStartupReadEntries];
    DB::Changelog parallel_reader(this->log, uncompressed_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    parallel_reader.readChangelogAndInitWriter(25, 0);
    EXPECT_GT(ProfileEvents::global_counters[ProfileEvents::KeeperChangelogStartupReadEntries], before)
        << "an out-of-scope compressed file must not force the serial fallback";

    DB::Changelog reference(this->log, uncompressed_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    reference.setForceSerialStartupReadForTesting(true);
    reference.readChangelogAndInitWriter(25, 0);

    ASSERT_EQ(reference.size(), parallel_reader.size());
    ASSERT_EQ(reference.getStartIndex(), parallel_reader.getStartIndex());
    ASSERT_EQ(reference.getNextEntryIndex(), parallel_reader.getNextEntryIndex());
    for (uint64_t i = reference.getStartIndex(); i < reference.getNextEntryIndex(); ++i)
        EXPECT_EQ(reference.termAt(i), parallel_reader.termAt(i)) << "index " << i;
}

TYPED_TEST(CoordinationChangelogTest, SnapshotCoveredGapUsesInclusivePreviousIndexBoundary)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the test requires the parallel uncompressed startup path";

    const auto write_single_entry = [&](const std::string & directory, uint64_t index)
    {
        this->setLogDirectory(directory);
        const DB::LogFileSettings settings{
            .force_sync = false,
            .compress_logs = false,
            .rotate_interval = 1,
            .startup_read_max_streams = 1,
        };
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(index - 1, 0);
        writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), index));
        writer.flush();
    };

    for (const uint64_t startup_streams : {1, 4})
    {
        for (const bool covered : {true, false})
        {
            SCOPED_TRACE(fmt::format("streams={} covered={}", startup_streams, covered));
            const std::string suffix = fmt::format("{}_{}", startup_streams, covered);
            ChangelogDirTest logs("./logs_gap_" + suffix);
            ChangelogDirTest first("./logs_gap_first_" + suffix);
            ChangelogDirTest second("./logs_gap_second_" + suffix);
            write_single_entry(first.path, 200500000);
            write_single_entry(second.path, 200600001);
            fs::copy_file(first.path + "/changelog_200500000_200500000.bin", logs.path + "/changelog_200500000_200500000.bin");
            fs::copy_file(second.path + "/changelog_200600001_200600001.bin", logs.path + "/changelog_200600001_200600001.bin");

            this->setLogDirectory(logs.path);
            const DB::LogFileSettings settings{
                .force_sync = false,
                .compress_logs = false,
                .rotate_interval = 1,
                .startup_read_max_streams = startup_streams,
            };
            DB::Changelog reader(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            const uint64_t last_committed = covered ? 200600000 : 200599999;
            if (covered)
            {
                ASSERT_NO_THROW(reader.readChangelogAndInitWriter(last_committed, 200000));
                EXPECT_EQ(reader.getNextEntryIndex(), 200600002);
            }
            else
            {
                EXPECT_THROW(reader.readChangelogAndInitWriter(last_committed, 200000), DB::Exception);
                EXPECT_TRUE(fs::exists(logs.path + "/changelog_200500000_200500000.bin"));
                EXPECT_TRUE(fs::exists(logs.path + "/changelog_200600001_200600001.bin"));
            }
        }
    }
}

TYPED_TEST(CoordinationChangelogTest, StartupRecoveryRemovesMarkedPartialDestination)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the recovery matrix is independent of compression";

    for (const bool legacy_marker : {false, true})
    {
        SCOPED_TRACE(std::string("legacy_marker=") + (legacy_marker ? "true" : "false"));
        const std::string suffix = legacy_marker ? "legacy" : "v1";
        ChangelogDirTest regular("./logs_recovery_regular_" + suffix);
        ChangelogDirTest latest("./logs_recovery_latest_" + suffix);
        DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
        DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
        this->keeper_context->setLogDisk(regular_disk);
        {
            const DB::LogFileSettings settings{
                .force_sync = false,
                .compress_logs = false,
                .rotate_interval = 10,
                .startup_read_max_streams = 4,
            };
            DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            writer.readChangelogAndInitWriter(0, 0);
            for (uint64_t index = 1; index <= 3; ++index)
                writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), index));
            writer.flush();
        }

        constexpr std::string_view path = "changelog_1_10.bin";
        String complete_bytes;
        {
            auto input = regular_disk->readFile(String(path), DB::getReadSettings());
            DB::readStringUntilEOF(complete_bytes, *input);
        }
        ASSERT_GT(complete_bytes.size(), 1);
        const auto complete_digest = DB::computeKeeperFileDigest(regular_disk, String(path));
        {
            auto output = latest_disk->writeFile(String(path));
            output->write(complete_bytes.data(), complete_bytes.size() / 2);
            output->finalize();
        }
        {
            auto marker = latest_disk->writeFile("tmp_" + String(path));
            if (!legacy_marker)
            {
                const auto payload = DB::serializeKeeperMoveMarker(complete_digest);
                marker->write(payload.data(), payload.size());
            }
            marker->finalize();
        }

        this->keeper_context->setLatestLogDisk(latest_disk);
        const DB::LogFileSettings settings{
            .force_sync = false,
            .compress_logs = false,
            .rotate_interval = 10,
            .startup_read_max_streams = 4,
        };
        DB::Changelog recovered(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        EXPECT_FALSE(latest_disk->existsFile("tmp_" + String(path)));
        EXPECT_FALSE(latest_disk->existsFile(String(path)));
        EXPECT_TRUE(regular_disk->existsFile(String(path)));
        ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(recovered.getNextEntryIndex(), 4);
    }
}

TYPED_TEST(CoordinationChangelogTest, StartupRecoveryRunsIndependentDigestAndCleanupGroupsInParallel)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the parallel recovery test uses uncompressed changelogs";

    ChangelogDirTest logs("./logs_parallel_recovery");
    DB::DiskPtr plain_disk = std::make_shared<DB::DiskLocal>("plain", logs.path);
    this->keeper_context->setLogDisk(plain_disk);
    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 1,
        .startup_read_max_streams = 4,
    };
    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        writer.appendEntry(1, getLogEntry("one", 1));
        writer.appendEntry(2, getLogEntry("two", 2));
        writer.flush();
    }
    for (const auto & path : {"changelog_1_1.bin", "changelog_2_2.bin"})
    {
        const auto payload = DB::serializeKeeperMoveMarker(DB::computeKeeperFileDigest(plain_disk, path));
        auto marker = plain_disk->writeFile("tmp_" + String(path));
        marker->write(payload.data(), payload.size());
        marker->finalize();
    }

    auto latch_disk = std::make_shared<LatchRecoveryDisk>("latched", logs.path);
    this->keeper_context->setLogDisk(latch_disk);
    DB::Changelog recovered(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    EXPECT_EQ(latch_disk->validation_arrivals, 2);
    EXPECT_EQ(latch_disk->cleanup_arrivals, 2);
    EXPECT_FALSE(latch_disk->existsFile("tmp_changelog_1_1.bin"));
    EXPECT_FALSE(latch_disk->existsFile("tmp_changelog_2_2.bin"));
    ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
}

TYPED_TEST(CoordinationChangelogTest, StartupRecoveryInventoriesDistinctDisksInParallel)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the parallel recovery test is independent of compression";

    ChangelogDirTest regular("./logs_parallel_inventory_regular");
    ChangelogDirTest latest("./logs_parallel_inventory_latest");
    auto latch = std::make_shared<InventoryLatch>();
    auto regular_disk = std::make_shared<InventoryLatchDisk>("regular", regular.path, latch);
    auto latest_disk = std::make_shared<InventoryLatchDisk>("latest", latest.path, latch);
    this->keeper_context->setLogDisk(regular_disk);
    this->keeper_context->setLatestLogDisk(latest_disk);

    DB::Changelog recovered(
        this->log,
        DB::LogFileSettings{.force_sync = false, .compress_logs = false, .startup_read_max_streams = 2},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    EXPECT_EQ(latch->arrivals, 2);
}

TYPED_TEST(CoordinationChangelogTest, StartupRecoveryPreservesOnlyCandidateWithInvalidMarker)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the recovery matrix is independent of compression";

    for (const std::string_view marker_kind : {"malformed", "unknown", "mismatch"})
    {
        SCOPED_TRACE(std::string(marker_kind));
        ChangelogDirTest logs(fmt::format("./logs_{}_marker", marker_kind));
        DB::DiskPtr disk = std::make_shared<DB::DiskLocal>("logs", logs.path);
        this->keeper_context->setLogDisk(disk);
        const DB::LogFileSettings settings{
            .force_sync = false,
            .compress_logs = false,
            .rotate_interval = 10,
            .startup_read_max_streams = 4,
        };
        {
            DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            writer.readChangelogAndInitWriter(0, 0);
            writer.appendEntry(1, getLogEntry("one", 1));
            writer.flush();
        }

        String marker_contents = "malformed";
        if (marker_kind != "malformed")
        {
            auto digest = DB::computeKeeperFileDigest(disk, "changelog_1_10.bin");
            if (marker_kind == "mismatch")
                ++digest.size;
            marker_contents = DB::serializeKeeperMoveMarker(digest);
            if (marker_kind == "unknown")
                marker_contents[8] = 2;
        }
        auto marker = disk->writeFile("tmp_changelog_1_10.bin");
        marker->write(marker_contents.data(), marker_contents.size());
        marker->finalize();
        auto orphan = disk->writeFile("tmp_changelog_999_999.bin");
        orphan->finalize();

        DB::Changelog recovered(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        EXPECT_TRUE(disk->existsFile("changelog_1_10.bin"));
        EXPECT_FALSE(disk->existsFile("tmp_changelog_1_10.bin"));
        EXPECT_FALSE(disk->existsFile("tmp_changelog_999_999.bin"));
        ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(recovered.getNextEntryIndex(), 2);
    }
}

TYPED_TEST(CoordinationChangelogTest, StartupRecoveryHandlesInvalidMarkedCandidateWhenAlternativeExists)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the recovery matrix is independent of compression";

    for (const bool unknown_version : {false, true})
    {
        SCOPED_TRACE(std::string("unknown_version=") + (unknown_version ? "true" : "false"));
        const std::string suffix = unknown_version ? "unknown" : "malformed";
        ChangelogDirTest regular("./logs_invalid_marker_regular_" + suffix);
        ChangelogDirTest latest("./logs_invalid_marker_latest_" + suffix);
        DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
        DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
        const DB::LogFileSettings settings{
            .force_sync = false,
            .compress_logs = false,
            .rotate_interval = 10,
            .startup_read_max_streams = 4,
        };
        this->keeper_context->setLogDisk(regular_disk);
        {
            DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            writer.readChangelogAndInitWriter(0, 0);
            writer.appendEntry(1, getLogEntry("one", 1));
            writer.flush();
        }

        constexpr std::string_view path = "changelog_1_10.bin";
        {
            auto output = latest_disk->writeFile(String(path));
            constexpr std::string_view partial = "partial";
            output->write(partial.data(), partial.size());
            output->finalize();
        }
        String marker_contents = "malformed";
        if (unknown_version)
        {
            marker_contents = DB::serializeKeeperMoveMarker(DB::computeKeeperFileDigest(regular_disk, String(path)));
            marker_contents[8] = 2;
        }
        {
            auto marker = latest_disk->writeFile("tmp_" + String(path));
            marker->write(marker_contents.data(), marker_contents.size());
            marker->finalize();
        }

        this->keeper_context->setLatestLogDisk(latest_disk);
        DB::Changelog recovered(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        EXPECT_TRUE(regular_disk->existsFile(String(path)));
        EXPECT_EQ(latest_disk->existsFile(String(path)), unknown_version);
        EXPECT_EQ(latest_disk->existsFile("tmp_" + String(path)), unknown_version);
        ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(recovered.getNextEntryIndex(), 2);

        recovered.compact(10);
        recovered.shutdown();
        EXPECT_FALSE(regular_disk->existsFile(String(path)));
        EXPECT_FALSE(latest_disk->existsFile(String(path)));
        EXPECT_FALSE(latest_disk->existsFile("tmp_" + String(path)));
    }
}

TYPED_TEST(CoordinationChangelogTest, StartupRecoveryPrefersHigherPrecedenceMarkerlessCopy)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the recovery matrix is independent of compression";

    ChangelogDirTest regular("./logs_markerless_regular");
    ChangelogDirTest latest("./logs_markerless_latest");
    DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 10,
        .startup_read_max_streams = 4,
    };
    const auto write_log = [&](const DB::DiskPtr & disk, size_t entries)
    {
        this->keeper_context->setLogDisk(disk);
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t index = 1; index <= entries; ++index)
            writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), index));
        writer.flush();
    };
    write_log(regular_disk, 2);
    write_log(latest_disk, 1);
    const auto complete_copy_size = fs::file_size(fs::path(regular.path) / "changelog_1_10.bin");
    ASSERT_GT(complete_copy_size, fs::file_size(fs::path(latest.path) / "changelog_1_10.bin"));

    this->keeper_context->setLogDisk(regular_disk);
    this->keeper_context->setLatestLogDisk(latest_disk);
    DB::Changelog recovered(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(recovered.getNextEntryIndex(), 2);
    /// The writer appends to the selected copy, so the other copy is stale and is retired: after a
    /// rotation renames the appended changelog, it could otherwise win on restart. It holds an entry
    /// that the selected copy lacks, so it is detached for manual recovery instead of being removed.
    EXPECT_FALSE(regular_disk->existsFile("changelog_1_10.bin"));
    EXPECT_TRUE(latest_disk->existsFile("changelog_1_10.bin"));
    const auto find_detached_copies = [&]
    {
        std::vector<fs::path> copies;
        for (const auto & dir_entry : fs::recursive_directory_iterator(fs::path(regular.path) / "detached"))
            if (dir_entry.is_regular_file())
                copies.push_back(dir_entry.path());
        return copies;
    };
    auto detached_copies = find_detached_copies();
    ASSERT_EQ(detached_copies.size(), 1);
    EXPECT_EQ(detached_copies.front().filename(), "changelog_1_10.bin");
    EXPECT_EQ(fs::file_size(detached_copies.front()), complete_copy_size);

    /// Restart does not look for changelogs in the detached directory.
    recovered.shutdown();
    DB::Changelog restarted(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(restarted.getNextEntryIndex(), 2);

    restarted.compact(10);
    restarted.shutdown();
    EXPECT_FALSE(regular_disk->existsFile("changelog_1_10.bin"));
    EXPECT_FALSE(latest_disk->existsFile("changelog_1_10.bin"));
    EXPECT_EQ(find_detached_copies(), detached_copies);
}

TYPED_TEST(CoordinationChangelogTest, StartupRecoveryPreservesMarkerlessCopyWhenSelectedCopyIsEmpty)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the recovery matrix is independent of compression";

    ChangelogDirTest regular("./logs_empty_markerless_regular");
    ChangelogDirTest latest("./logs_empty_markerless_latest");
    DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 10,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view path = "changelog_1_10.bin";

    this->keeper_context->setLogDisk(regular_disk);
    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        writer.appendEntry(1, getLogEntry("one", 1));
        writer.flush();
    }
    const auto recovery_copy_digest = DB::computeKeeperFileDigest(regular_disk, String(path));

    {
        auto empty = latest_disk->writeFile(String(path));
        empty->finalize();
    }

    this->keeper_context->setLatestLogDisk(latest_disk);
    DB::Changelog recovered(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(DB::computeKeeperFileDigest(regular_disk, String(path)), recovery_copy_digest);

    recovered.compact(10);
    recovered.shutdown();
    EXPECT_FALSE(regular_disk->existsFile(String(path)));
    EXPECT_FALSE(latest_disk->existsFile(String(path)));
}

TYPED_TEST(CoordinationChangelogTest, AppendRetiresMarkerlessCopyWhenSelectedCopyIsEmpty)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the recovery matrix is independent of compression";

    /// Startup keeps the recovery copy while the selected copy of the range is empty. Once the new
    /// writer appends, the copy is stale: a size rotation renames the appended changelog, and on
    /// restart the stale copy under the old name could win and revert the appended entry.
    ChangelogDirTest regular("./logs_append_empty_markerless_regular");
    ChangelogDirTest latest("./logs_append_empty_markerless_latest");
    DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 10,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view path = "changelog_1_10.bin";

    this->keeper_context->setLogDisk(regular_disk);
    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        writer.appendEntry(1, getLogEntry("one", 1));
        writer.flush();
    }

    {
        auto empty = latest_disk->writeFile(String(path));
        empty->finalize();
    }

    settings.max_size = 1;
    this->keeper_context->setLatestLogDisk(latest_disk);
    {
        DB::Changelog recovered(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
        EXPECT_TRUE(regular_disk->existsFile(String(path)));

        recovered.appendEntry(1, getLogEntry("one", 2));
        recovered.appendEntry(2, getLogEntry("two", 2));
        recovered.flush();
        recovered.shutdown();
    }
    EXPECT_FALSE(regular_disk->existsFile(String(path)));
    EXPECT_TRUE(regular_disk->existsFile("changelog_1_1.bin"));

    DB::Changelog restarted(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(restarted.getNextEntryIndex(), 3);
    EXPECT_EQ(restarted.entryAt(1)->get_term(), 2);
    EXPECT_EQ(restarted.entryAt(2)->get_term(), 2);
}

TYPED_TEST(CoordinationChangelogTest, StartupContinuesWritingOnSourceDiskWhenActiveLogMoveFails)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the move failure behavior is independent of compression";

    ChangelogDirTest regular("./logs_failed_active_move_regular");
    ChangelogDirTest latest("./logs_failed_active_move_latest");
    DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
    auto latest_disk = std::make_shared<MarkerWriteFailingDisk>("latest", latest.path);
    const DB::LogFileSettings log_file_settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 10,
        .startup_read_max_streams = 4,
    };

    auto coordination_settings = std::make_shared<DB::CoordinationSettings>();
    (*coordination_settings)[DB::CoordinationSetting::disk_move_retries_during_init] = 1;
    (*coordination_settings)[DB::CoordinationSetting::disk_move_retries_wait_ms] = 0;
    this->keeper_context = std::make_shared<DB::KeeperContext>(true, coordination_settings);
    this->keeper_context->setLocalLogsPreprocessed();
    this->keeper_context->setLogDisk(regular_disk);
    {
        DB::Changelog writer(
            this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        writer.appendEntry(1, getLogEntry("one", 1));
        writer.flush();
    }

    this->keeper_context->setLatestLogDisk(latest_disk);
    DB::Changelog recovered(
        this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(latest_disk->failed_marker_writes.load(), 1);

    recovered.appendEntry(2, getLogEntry("two", 1));
    recovered.flush();
    EXPECT_EQ(recovered.getNextEntryIndex(), 3);
    EXPECT_TRUE(regular_disk->existsFile("changelog_1_10.bin"));
    EXPECT_FALSE(latest_disk->existsFile("changelog_1_10.bin"));
}


TYPED_TEST(CoordinationChangelogTest, StartupRemovesUnpublishedCopyOfActiveLogBeforeAppending)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the move failure behavior is independent of compression";

    ChangelogDirTest regular("./logs_unpublished_active_copy_regular");
    ChangelogDirTest latest("./logs_unpublished_active_copy_latest");
    DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
    auto failing_latest_disk = std::make_shared<MarkerRemovalFailingDisk>("latest", latest.path);
    const DB::LogFileSettings log_file_settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 10,
        .startup_read_max_streams = 4,
    };

    auto coordination_settings = std::make_shared<DB::CoordinationSettings>();
    (*coordination_settings)[DB::CoordinationSetting::disk_move_retries_during_init] = 1;
    (*coordination_settings)[DB::CoordinationSetting::disk_move_retries_wait_ms] = 0;
    this->keeper_context = std::make_shared<DB::KeeperContext>(true, coordination_settings);
    this->keeper_context->setLocalLogsPreprocessed();
    this->keeper_context->setLogDisk(regular_disk);
    {
        DB::Changelog writer(
            this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t index = 1; index <= 3; ++index)
            writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        writer.flush();
    }

    /// The copy completes, but its move marker cannot be removed, so the writer continues on the source.
    this->keeper_context->setLatestLogDisk(failing_latest_disk);
    {
        DB::Changelog recovered(
            this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(failing_latest_disk->failed_marker_removals.load(), 1);
        EXPECT_FALSE(failing_latest_disk->existsFile("changelog_1_10.bin"));

        for (uint64_t index = 4; index <= 5; ++index)
            recovered.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        recovered.flush();
        EXPECT_TRUE(regular_disk->existsFile("changelog_1_10.bin"));
    }

    /// The acknowledged entries appended to the source survive a restart.
    this->keeper_context->setLatestLogDisk(std::make_shared<DB::DiskLocal>("latest", latest.path));
    DB::Changelog restarted(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(restarted.getNextEntryIndex(), 6);
}

TYPED_TEST(CoordinationChangelogTest, StartupRemovesPreexistingDestinationOfActiveLogAfterMarkerSyncFailure)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the move failure behavior is independent of compression";

    ChangelogDirTest regular("./logs_preexisting_active_destination_regular");
    ChangelogDirTest latest("./logs_preexisting_active_destination_latest");
    DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    auto failing_latest_disk = std::make_shared<MarkerSyncFailingDisk>("latest", latest.path);
    const DB::LogFileSettings log_file_settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 10,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view path = "changelog_1_10.bin";

    auto coordination_settings = std::make_shared<DB::CoordinationSettings>();
    (*coordination_settings)[DB::CoordinationSetting::disk_move_retries_during_init] = 1;
    (*coordination_settings)[DB::CoordinationSetting::disk_move_retries_wait_ms] = 0;
    this->keeper_context = std::make_shared<DB::KeeperContext>(true, coordination_settings);
    this->keeper_context->setLocalLogsPreprocessed();
    this->keeper_context->setLogDisk(regular_disk);
    {
        DB::Changelog writer(
            this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t index = 1; index <= 3; ++index)
            writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        writer.flush();
    }

    /// The latest disk holds an identical copy with a marker of an unknown version, so startup
    /// retains that copy and selects the regular one.
    regular_disk->copyFile(String(path), *latest_disk, String(path), {});
    {
        String marker_contents = DB::serializeKeeperMoveMarker(DB::computeKeeperFileDigest(regular_disk, String(path)));
        marker_contents[8] = 2;
        auto marker = latest_disk->writeFile("tmp_" + String(path));
        marker->write(marker_contents.data(), marker_contents.size());
        marker->finalize();
    }

    /// Moving the active log onto the retained copy replaces the marker with one the copy matches,
    /// but the marker cannot be synchronized, so the writer continues on the source.
    this->keeper_context->setLatestLogDisk(failing_latest_disk);
    {
        DB::Changelog recovered(
            this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(failing_latest_disk->failed_marker_syncs.load(), 1);
        EXPECT_FALSE(latest_disk->existsFile(String(path)));

        for (uint64_t index = 4; index <= 5; ++index)
            recovered.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        recovered.flush();
        EXPECT_TRUE(regular_disk->existsFile(String(path)));
    }

    /// The acknowledged entries appended to the source survive a restart.
    this->keeper_context->setLatestLogDisk(latest_disk);
    DB::Changelog restarted(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(restarted.getNextEntryIndex(), 6);
}

TYPED_TEST(CoordinationChangelogTest, SuffixReplacementAfterStartupMoveOntoRetainedCopy)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the recovery matrix is independent of compression";

    ChangelogDirTest regular("./logs_move_onto_retained_copy_regular");
    ChangelogDirTest latest("./logs_move_onto_retained_copy_latest");
    DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 10,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view duplicated_path = "changelog_11_20.bin";

    this->keeper_context->setLogDisk(regular_disk);
    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t index = 1; index <= 25; ++index)
            writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        writer.flush();
    }
    regular_disk->copyFile(String(duplicated_path), *latest_disk, String(duplicated_path), {});

    /// Startup selects the latest-disk copy and retains the regular one. The selected copy is not
    /// moved onto the path of the retained one, which would overwrite it.
    this->keeper_context->setLatestLogDisk(latest_disk);
    DB::Changelog recovered(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(recovered.getNextEntryIndex(), 26);
    EXPECT_TRUE(regular_disk->existsFile(String(duplicated_path)));
    EXPECT_TRUE(latest_disk->existsFile(String(duplicated_path)));

    /// Replacing the suffix removes the range and detaches its retained copy: it was never compared with the
    /// selected one.
    recovered.writeAt(5, getLogEntry("rewrite_5", 2));
    recovered.flush();
    EXPECT_FALSE(regular_disk->existsFile(String(duplicated_path)));
    EXPECT_FALSE(latest_disk->existsFile(String(duplicated_path)));
    EXPECT_EQ(countDetachedFiles(regular.path), 1);
    EXPECT_EQ(countDetachedFiles(latest.path), 0);
    EXPECT_FALSE(regular_disk->existsFile("changelog_21_30.bin"));
    EXPECT_FALSE(latest_disk->existsFile("changelog_21_30.bin"));
    EXPECT_EQ(recovered.getNextEntryIndex(), 6);
}

TYPED_TEST(CoordinationChangelogTest, SuffixReplacementAfterMovesAwayFromRetainedCopy)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the recovery matrix is independent of compression";

    ChangelogDirTest regular("./logs_move_away_from_retained_copy_regular");
    ChangelogDirTest latest("./logs_move_away_from_retained_copy_latest");
    DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 10,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view duplicated_path = "changelog_11_20.bin";

    this->keeper_context->setLogDisk(regular_disk);
    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t index = 1; index <= 25; ++index)
            writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        writer.flush();
    }
    regular_disk->copyFile(String(duplicated_path), *latest_disk, String(duplicated_path), {});

    /// Startup selects the latest-disk copy and retains the regular one without moving onto it.
    this->keeper_context->setLatestLogDisk(latest_disk);
    DB::Changelog recovered(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(recovered.getNextEntryIndex(), 26);

    /// The first rewrite appends to the registered changelog on the latest disk and removes the
    /// retained copy, which it supersedes.
    recovered.writeAt(15, getLogEntry("rewrite_15", 2));
    recovered.flush();
    EXPECT_FALSE(regular_disk->existsFile(String(duplicated_path)));
    EXPECT_TRUE(latest_disk->existsFile(String(duplicated_path)));

    /// The second rewrite finalizes the registered changelog under another name and removes it
    /// together with the retained copy.
    recovered.writeAt(5, getLogEntry("rewrite_5", 2));
    recovered.flush();
    for (const auto & disk : {regular_disk, latest_disk})
    {
        EXPECT_FALSE(disk->existsFile(String(duplicated_path)));
        EXPECT_FALSE(disk->existsFile("changelog_11_15.bin"));
        EXPECT_FALSE(disk->existsFile("changelog_21_30.bin"));
    }
    EXPECT_EQ(recovered.getNextEntryIndex(), 6);
}

TYPED_TEST(CoordinationChangelogTest, RewriteOfRetainedCopyRangeSurvivesSizeRotationAndRestart)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the recovery matrix is independent of compression";

    /// A rewrite into the registered changelog of a range with a retained recovery copy, followed by
    /// a size rotation that renames the rewritten changelog. The stale copy keeps the old name, so if
    /// it survived, restart could select it and silently revert the rewritten entry.
    for (const uint64_t startup_read_max_streams : {1, 4})
    {
        SCOPED_TRACE(fmt::format("startup_read_max_streams = {}", startup_read_max_streams));
        ChangelogDirTest regular("./logs_rewrite_retained_copy_rotation_regular");
        ChangelogDirTest latest("./logs_rewrite_retained_copy_rotation_latest");
        DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
        DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
        DB::LogFileSettings settings{
            .force_sync = false,
            .compress_logs = false,
            .rotate_interval = 10,
            .startup_read_max_streams = startup_read_max_streams,
        };
        constexpr std::string_view duplicated_path = "changelog_11_20.bin";

        this->keeper_context->setLogDisk(regular_disk);
        this->keeper_context->setLatestLogDisk(regular_disk);
        {
            DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            writer.readChangelogAndInitWriter(0, 0);
            for (uint64_t index = 1; index <= 25; ++index)
                writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
            writer.flush();
        }
        regular_disk->copyFile(String(duplicated_path), *latest_disk, String(duplicated_path), {});

        /// Startup selects the latest-disk copy and retains the regular one. The rewritten entry grows
        /// the changelog beyond `max_size`, so the next entry rotates it to `changelog_11_15.bin` on
        /// the regular disk, next to the old name of the retained copy.
        settings.max_size = regular_disk->getFileSize(String(duplicated_path));
        this->keeper_context->setLatestLogDisk(latest_disk);
        {
            DB::Changelog recovered(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
            EXPECT_EQ(recovered.getNextEntryIndex(), 26);

            recovered.writeAt(15, getLogEntry("rewrite_15", 2));
            recovered.appendEntry(16, getLogEntry("entry_16", 2));
            recovered.flush();
        }
        EXPECT_FALSE(regular_disk->existsFile(String(duplicated_path)));
        EXPECT_FALSE(latest_disk->existsFile(String(duplicated_path)));
        EXPECT_TRUE(regular_disk->existsFile("changelog_11_15.bin"));

        DB::Changelog restarted(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(restarted.getNextEntryIndex(), 17);
        EXPECT_EQ(restarted.entryAt(14)->get_term(), 1);
        EXPECT_EQ(restarted.entryAt(15)->get_term(), 2);
        EXPECT_EQ(restarted.entryAt(16)->get_term(), 2);
    }
}

TYPED_TEST(CoordinationChangelogTest, StartupKeepsRetainedCopyOfBrokenSelectedChangelog)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the recovery matrix is independent of compression";

    ChangelogDirTest regular("./logs_keep_retained_copy_of_broken_regular");
    ChangelogDirTest latest("./logs_keep_retained_copy_of_broken_latest");
    DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 20,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view path = "changelog_1_20.bin";

    this->keeper_context->setLogDisk(regular_disk);
    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t index = 1; index <= 5; ++index)
            writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        writer.flush();
    }

    /// An interrupted markerless copy: the latest disk holds the first five entries and a torn sixth record.
    regular_disk->copyFile(String(path), *latest_disk, String(path), {});
    {
        auto torn = latest_disk->writeFile(String(path), DB::DBMS_DEFAULT_BUFFER_SIZE, DB::WriteMode::Append);
        torn->write("\x01\x02\x03", 3);
        torn->finalize();
    }

    /// The regular disk holds the complete range.
    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t index = 6; index <= 10; ++index)
            writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        writer.flush();
    }
    const auto complete_digest = DB::computeKeeperFileDigest(regular_disk, String(path));

    /// Startup selects the broken latest-disk copy and retains the complete regular one. Replay stops
    /// at the torn record, and moving the selected copy to the regular disk would overwrite the only
    /// complete copy of the range.
    this->keeper_context->setLatestLogDisk(latest_disk);
    DB::Changelog recovered(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(recovered.getNextEntryIndex(), 6);
    ASSERT_TRUE(regular_disk->existsFile(String(path)));
    EXPECT_TRUE(DB::computeKeeperFileDigest(regular_disk, String(path)) == complete_digest);
    EXPECT_TRUE(latest_disk->existsFile(String(path)));
}

/// An append-capable disk that is not `DiskLocal`, like S3 with local metadata.
static std::shared_ptr<DB::DiskObjectStorage> createLocalObjectStorageLogDisk(const std::string & meta_path, const std::string & obj_path)
{
    getContext(); /// needed for DiskObjectStorage background threads
    auto obj_storage = std::make_shared<DB::LocalObjectStorage>(DB::LocalObjectStorageSettings("ObjectStorageLogDisk", obj_path, false));
    std::unordered_map<DB::Location, DB::LocationInfo> cluster_locations = {{"main", {true, true, ""}}};
    auto cluster = std::make_shared<DB::ClusterConfiguration>("ObjectStorageLogDisk", std::move(cluster_locations));
    auto router = std::make_shared<DB::ObjectStorageRouter>(std::unordered_map<DB::Location, DB::ObjectStoragePtr>{{"main", obj_storage}});
    auto metadata_storage = std::make_shared<DB::MetadataStorageFromDisk>(
        std::make_shared<DB::DiskLocal>("ObjectStorageLogMetaDisk", meta_path),
        "",
        obj_storage->createKeyGenerator(),
        /*persist_removal_queue_=*/false,
        /*removal_log_compaction_threshold_=*/static_cast<size_t>(0));
    Poco::AutoPtr<Poco::Util::MapConfiguration> config_ptr(new Poco::Util::MapConfiguration);
    getContext().context->setConfig(config_ptr);
    return std::make_shared<DB::DiskObjectStorage>(
        "ObjectStorageLogDisk", cluster, metadata_storage, router, /*wrapped_disk=*/nullptr, *config_ptr, "");
}

TYPED_TEST(CoordinationChangelogTest, StartupRejectsAppendingOnNonLocalSourceDisk)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the move failure behavior is independent of compression";

    /// Appending to object storage is rejected regardless of `force_sync`: besides durability, the
    /// writer does not know the initial size of the file there, so the offsets of appended entries
    /// would be wrong.
    for (const bool force_sync : {false, true})
    {
        SCOPED_TRACE(fmt::format("force_sync = {}", force_sync));
        ChangelogDirTest regular_meta("./logs_failed_move_regular_meta");
        ChangelogDirTest regular_objects("./logs_failed_move_regular_objects");
        ChangelogDirTest latest("./logs_failed_move_latest");
        auto regular_disk = createLocalObjectStorageLogDisk(regular_meta.path, regular_objects.path + "/");
        auto latest_disk = std::make_shared<MarkerWriteFailingDisk>("latest", latest.path);
        DB::LogFileSettings log_file_settings{
            .force_sync = false,
            .compress_logs = false,
            .rotate_interval = 10,
            .startup_read_max_streams = 4,
        };

        auto coordination_settings = std::make_shared<DB::CoordinationSettings>();
        (*coordination_settings)[DB::CoordinationSetting::disk_move_retries_during_init] = 1;
        (*coordination_settings)[DB::CoordinationSetting::disk_move_retries_wait_ms] = 0;
        this->keeper_context = std::make_shared<DB::KeeperContext>(true, coordination_settings);
        this->keeper_context->setLocalLogsPreprocessed();
        this->keeper_context->setLogDisk(regular_disk);
        {
            DB::Changelog writer(
                this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            writer.readChangelogAndInitWriter(0, 0);
            writer.appendEntry(1, getLogEntry("one", 1));
            writer.flush();
        }

        /// The move of the unfinished changelog to the local `latest_log_disk` fails, and appending to
        /// the source on object storage is not supported.
        log_file_settings.force_sync = force_sync;
        this->keeper_context->setLatestLogDisk(latest_disk);
        {
            DB::Changelog recovered(
                this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            EXPECT_THROW(recovered.readChangelogAndInitWriter(0, 0), DB::Exception);
            EXPECT_EQ(latest_disk->failed_marker_writes.load(), 1);
        }
        EXPECT_TRUE(regular_disk->existsFile("changelog_1_10.bin"));
        EXPECT_FALSE(latest_disk->existsFile("changelog_1_10.bin"));

        /// Once the move succeeds, the changelog is appended on the local disk.
        this->keeper_context->setLatestLogDisk(std::make_shared<DB::DiskLocal>("latest", latest.path));
        {
            DB::Changelog restarted(
                this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
            EXPECT_EQ(restarted.getNextEntryIndex(), 2);
            restarted.appendEntry(2, getLogEntry("two", 1));
            restarted.flush();
            EXPECT_EQ(restarted.getNextEntryIndex(), 3);
        }
        EXPECT_FALSE(regular_disk->existsFile("changelog_1_10.bin"));
        EXPECT_TRUE(fs::exists(fs::path(latest.path) / "changelog_1_10.bin"));
    }
}

TYPED_TEST(CoordinationChangelogTest, StartupRejectingAppendOnNonLocalSourceKeepsRetainedCopy)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the move failure behavior is independent of compression";

    ChangelogDirTest regular_meta("./logs_reject_append_retained_copy_regular_meta");
    ChangelogDirTest regular_objects("./logs_reject_append_retained_copy_regular_objects");
    ChangelogDirTest latest("./logs_reject_append_retained_copy_latest");
    auto regular_disk = createLocalObjectStorageLogDisk(regular_meta.path, regular_objects.path + "/");
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    auto failing_latest_disk = std::make_shared<MarkerWriteFailingDisk>("latest", latest.path);
    const DB::LogFileSettings log_file_settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 10,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view path = "changelog_1_10.bin";

    auto coordination_settings = std::make_shared<DB::CoordinationSettings>();
    (*coordination_settings)[DB::CoordinationSetting::disk_move_retries_during_init] = 1;
    (*coordination_settings)[DB::CoordinationSetting::disk_move_retries_wait_ms] = 0;
    this->keeper_context = std::make_shared<DB::KeeperContext>(true, coordination_settings);
    this->keeper_context->setLocalLogsPreprocessed();
    this->keeper_context->setLogDisk(regular_disk);
    {
        DB::Changelog writer(
            this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t index = 1; index <= 3; ++index)
            writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        writer.flush();
    }

    /// The latest disk holds an identical copy with a marker of an unknown version, so startup
    /// retains that copy and selects the one on object storage.
    regular_disk->copyFile(String(path), *latest_disk, String(path), {});
    {
        String marker_contents = DB::serializeKeeperMoveMarker(DB::computeKeeperFileDigest(regular_disk, String(path)));
        marker_contents[8] = 2;
        auto marker = latest_disk->writeFile("tmp_" + String(path));
        marker->write(marker_contents.data(), marker_contents.size());
        marker->finalize();
    }

    const auto retained_digest = DB::computeKeeperFileDigest(latest_disk, String(path));

    /// The move of the selected changelog to the latest disk fails, and appending to it on object
    /// storage is not supported. Startup fails without removing the retained copy: it was archived
    /// before the move, which would have overwritten it.
    this->keeper_context->setLatestLogDisk(failing_latest_disk);
    {
        DB::Changelog recovered(
            this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        EXPECT_THROW(recovered.readChangelogAndInitWriter(0, 0), DB::Exception);
        EXPECT_EQ(failing_latest_disk->failed_marker_writes.load(), 1);
    }
    EXPECT_TRUE(regular_disk->existsFile(String(path)));
    EXPECT_FALSE(latest_disk->existsFile(String(path)));
    ASSERT_EQ(countDetachedFiles(latest.path), 1);
    for (const auto & dir_entry : fs::recursive_directory_iterator(fs::path(latest.path) / "detached"))
    {
        if (dir_entry.is_regular_file())
            EXPECT_TRUE(
                DB::computeKeeperFileDigest(latest_disk, fs::relative(dir_entry.path(), latest.path).generic_string()) == retained_digest);
    }

    /// Once the move succeeds, all entries are available on the latest disk.
    this->keeper_context->setLatestLogDisk(latest_disk);
    DB::Changelog restarted(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(restarted.getNextEntryIndex(), 4);
    EXPECT_FALSE(regular_disk->existsFile(String(path)));
    EXPECT_TRUE(latest_disk->existsFile(String(path)));
}

TYPED_TEST(CoordinationChangelogTest, StartupRetiresMoveSourceThatFailedToBeRemoved)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the move failure behavior is independent of compression";

    /// Startup moves the active changelog to the latest disk, but the removal of the source fails.
    /// The surviving source is a stale copy of the range: after a rewrite and a size rotation renames
    /// the appended changelog, restart could select the source and revert the rewritten entry.
    ChangelogDirTest regular("./logs_retire_move_source_regular");
    ChangelogDirTest latest("./logs_retire_move_source_latest");
    auto regular_disk = std::make_shared<SourceRemovalFailingDisk>("regular", regular.path);
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 20,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view path = "changelog_1_20.bin";

    auto coordination_settings = std::make_shared<DB::CoordinationSettings>();
    (*coordination_settings)[DB::CoordinationSetting::disk_move_retries_during_init] = 1;
    (*coordination_settings)[DB::CoordinationSetting::disk_move_retries_wait_ms] = 0;
    this->keeper_context = std::make_shared<DB::KeeperContext>(true, coordination_settings);
    this->keeper_context->setLocalLogsPreprocessed();
    this->keeper_context->setLogDisk(regular_disk);
    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t index = 1; index <= 5; ++index)
            writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        writer.flush();
    }

    settings.max_size = regular_disk->getFileSize(String(path));
    regular_disk->remaining_failures = 1;
    this->keeper_context->setLatestLogDisk(latest_disk);
    {
        DB::Changelog recovered(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(regular_disk->failed_removals.load(), 1);
        EXPECT_EQ(recovered.getNextEntryIndex(), 6);
        /// The surviving source is retired before anything is appended.
        EXPECT_FALSE(regular_disk->existsFile(String(path)));
        EXPECT_TRUE(latest_disk->existsFile(String(path)));

        /// The rewritten entry grows the changelog beyond `max_size`, so the next entry rotates it to
        /// `changelog_1_3.bin` on the regular disk.
        recovered.writeAt(3, getLogEntry("rewrite_3", 2));
        recovered.appendEntry(4, getLogEntry("entry_4", 2));
        recovered.flush();
    }
    EXPECT_FALSE(regular_disk->existsFile(String(path)));
    EXPECT_TRUE(regular_disk->existsFile("changelog_1_3.bin"));

    DB::Changelog restarted(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(restarted.getNextEntryIndex(), 5);
    EXPECT_EQ(restarted.entryAt(2)->get_term(), 1);
    EXPECT_EQ(restarted.entryAt(3)->get_term(), 2);
    EXPECT_EQ(restarted.entryAt(4)->get_term(), 2);
}

TYPED_TEST(CoordinationChangelogTest, RewriteFromStartOfBrokenChangelogOnObjectStorageStartsNewLocalChangelog)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the disk placement of the writer is independent of compression";

    /// A rewrite at the first index of a changelog with a broken end supersedes the whole changelog.
    /// The writer must start a new changelog on the local latest disk instead of rewriting the broken
    /// one in place on object storage, where `sync` does not make the entries durable.
    ChangelogDirTest regular_meta("./logs_rewrite_broken_start_regular_meta");
    ChangelogDirTest regular_objects("./logs_rewrite_broken_start_regular_objects");
    ChangelogDirTest latest("./logs_rewrite_broken_start_latest");
    auto regular_disk = createLocalObjectStorageLogDisk(regular_meta.path, regular_objects.path + "/");
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 10,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view broken_path = "changelog_11_20.bin";

    this->keeper_context->setLogDisk(regular_disk);
    this->keeper_context->setLatestLogDisk(regular_disk);
    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t index = 1; index <= 15; ++index)
            writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        writer.flush();
    }
    {
        auto torn = regular_disk->writeFile(String(broken_path), DB::DBMS_DEFAULT_BUFFER_SIZE, DB::WriteMode::Append, {});
        torn->write("\x01\x02\x03", 3);
        torn->finalize();
    }

    settings.force_sync = true;
    this->keeper_context->setLatestLogDisk(latest_disk);
    {
        DB::Changelog recovered(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(recovered.getNextEntryIndex(), 16);

        recovered.writeAt(11, getLogEntry("rewrite_11", 2));
        recovered.flush();
        EXPECT_EQ(recovered.getNextEntryIndex(), 12);
    }
    EXPECT_FALSE(regular_disk->existsFile(String(broken_path)));
    EXPECT_TRUE(latest_disk->existsFile(String(broken_path)));

    DB::Changelog restarted(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(restarted.getNextEntryIndex(), 12);
    EXPECT_EQ(restarted.entryAt(10)->get_term(), 1);
    EXPECT_EQ(restarted.entryAt(11)->get_term(), 2);
}

TYPED_TEST(CoordinationChangelogTest, StartupAfterEmptyChangelogOnObjectStorageStartsNewLocalChangelog)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the disk placement of the writer is independent of compression";

    /// The writer starts at the first index of an empty changelog on object storage. It must create
    /// a new changelog on the local latest disk instead of rewriting the empty one in place, where
    /// `sync` does not make the entries durable.
    ChangelogDirTest regular_meta("./logs_startup_empty_regular_meta");
    ChangelogDirTest regular_objects("./logs_startup_empty_regular_objects");
    ChangelogDirTest latest("./logs_startup_empty_latest");
    auto regular_disk = createLocalObjectStorageLogDisk(regular_meta.path, regular_objects.path + "/");
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 10,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view empty_path = "changelog_11_20.bin";

    this->keeper_context->setLogDisk(regular_disk);
    this->keeper_context->setLatestLogDisk(regular_disk);
    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t index = 1; index <= 10; ++index)
            writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        writer.flush();
    }
    {
        auto empty = regular_disk->writeFile(String(empty_path), DB::DBMS_DEFAULT_BUFFER_SIZE, DB::WriteMode::Rewrite, {});
        empty->finalize();
    }
    ASSERT_TRUE(regular_disk->existsFile(String(empty_path)));

    settings.force_sync = true;
    this->keeper_context->setLatestLogDisk(latest_disk);
    {
        DB::Changelog recovered(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(recovered.getNextEntryIndex(), 11);
        EXPECT_FALSE(regular_disk->existsFile(String(empty_path)));

        recovered.appendEntry(11, getLogEntry("entry_11", 1));
        recovered.flush();
        EXPECT_TRUE(latest_disk->existsFile(String(empty_path)));
        EXPECT_GT(latest_disk->getFileSize(String(empty_path)), 0);
    }

    DB::Changelog restarted(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(restarted.getNextEntryIndex(), 12);
    EXPECT_EQ(restarted.entryAt(10)->get_term(), 1);
    EXPECT_EQ(restarted.entryAt(11)->get_term(), 1);
}

TYPED_TEST(CoordinationChangelogTest, RotationAfterResumedChangelogDoesNotReuseEmptyChangelogOnObjectStorage)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the disk placement of the writer is independent of compression";

    /// Startup resumes an incomplete changelog, and an empty changelog on object storage follows it.
    /// A rotation by size can start a new changelog at the first index of the empty one. It must be
    /// created on the local latest disk instead of rewriting the empty one in place, where `sync`
    /// does not make the entries durable.
    for (const uint64_t startup_read_max_streams : {1, 4})
    {
        SCOPED_TRACE(startup_read_max_streams);
        ChangelogDirTest regular_meta("./logs_rotation_empty_regular_meta");
        ChangelogDirTest regular_objects("./logs_rotation_empty_regular_objects");
        ChangelogDirTest latest("./logs_rotation_empty_latest");
        auto regular_disk = createLocalObjectStorageLogDisk(regular_meta.path, regular_objects.path + "/");
        DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
        DB::LogFileSettings settings{
            .force_sync = false,
            .compress_logs = false,
            .rotate_interval = 10,
            .startup_read_max_streams = startup_read_max_streams,
        };
        constexpr std::string_view resumed_path = "changelog_1_10.bin";
        constexpr std::string_view empty_path = "changelog_6_15.bin";

        this->keeper_context->setLogDisk(regular_disk);
        this->keeper_context->setLatestLogDisk(regular_disk);
        {
            DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            writer.readChangelogAndInitWriter(0, 0);
            for (uint64_t index = 1; index <= 5; ++index)
                writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
            writer.flush();
        }
        {
            auto empty = regular_disk->writeFile(String(empty_path), DB::DBMS_DEFAULT_BUFFER_SIZE, DB::WriteMode::Rewrite, {});
            empty->finalize();
        }
        ASSERT_TRUE(regular_disk->existsFile(String(resumed_path)));
        ASSERT_TRUE(regular_disk->existsFile(String(empty_path)));

        settings.force_sync = true;
        settings.max_size = 1;
        this->keeper_context->setLatestLogDisk(latest_disk);
        {
            DB::Changelog recovered(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
            EXPECT_EQ(recovered.getNextEntryIndex(), 6);
            EXPECT_TRUE(latest_disk->existsFile(String(resumed_path)));
            EXPECT_FALSE(regular_disk->existsFile(String(empty_path)));

            recovered.writeAt(5, getLogEntry("rewritten_5", 2));
            recovered.flush();
            recovered.appendEntry(6, getLogEntry("entry_6", 2));
            recovered.flush();
            EXPECT_FALSE(regular_disk->existsFile(String(empty_path)));
            EXPECT_TRUE(latest_disk->existsFile(String(empty_path)));
            EXPECT_GT(latest_disk->getFileSize(String(empty_path)), 0);
        }

        DB::Changelog restarted(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(restarted.getNextEntryIndex(), 7);
        EXPECT_EQ(restarted.entryAt(4)->get_term(), 1);
        EXPECT_EQ(restarted.entryAt(5)->get_term(), 2);
        EXPECT_EQ(restarted.entryAt(6)->get_term(), 2);
    }
}

#endif

TYPED_TEST(CoordinationChangelogTest, RotationAfterResumedChangelogReusesEmptyChangelogOnLatestDisk)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the disk placement of the writer is independent of compression";

    /// Startup resumes an incomplete changelog, and an empty changelog follows it on the latest log
    /// disk: the state after an interrupted rotation. Startup must not move the empty changelog to
    /// the regular disk, because a rotation by size can start a new changelog at its first index,
    /// and `rotate` rewrites an existing changelog in place only on the latest log disk.
    for (const uint64_t startup_read_max_streams : {1, 4})
    {
        SCOPED_TRACE(startup_read_max_streams);
        ChangelogDirTest regular("./logs_rotation_empty_on_latest_regular");
        ChangelogDirTest latest("./logs_rotation_empty_on_latest_latest");
        DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
        DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
        DB::LogFileSettings settings{
            .force_sync = true,
            .compress_logs = false,
            .rotate_interval = 10,
            .startup_read_max_streams = startup_read_max_streams,
        };
        constexpr std::string_view resumed_path = "changelog_1_10.bin";
        constexpr std::string_view empty_path = "changelog_6_15.bin";

        this->keeper_context->setLogDisk(regular_disk);
        this->keeper_context->setLatestLogDisk(latest_disk);
        {
            DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            writer.readChangelogAndInitWriter(0, 0);
            for (uint64_t index = 1; index <= 5; ++index)
                writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
            writer.flush();
        }
        {
            auto empty = latest_disk->writeFile(String(empty_path), DB::DBMS_DEFAULT_BUFFER_SIZE, DB::WriteMode::Rewrite, {});
            empty->finalize();
        }
        ASSERT_TRUE(latest_disk->existsFile(String(resumed_path)));
        ASSERT_TRUE(latest_disk->existsFile(String(empty_path)));

        settings.max_size = 1;
        {
            DB::Changelog recovered(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
            EXPECT_EQ(recovered.getNextEntryIndex(), 6);
            EXPECT_TRUE(latest_disk->existsFile(String(resumed_path)));
            EXPECT_TRUE(latest_disk->existsFile(String(empty_path)));
            EXPECT_FALSE(regular_disk->existsFile(String(empty_path)));

            recovered.writeAt(5, getLogEntry("rewritten_5", 2));
            recovered.flush();
            recovered.appendEntry(6, getLogEntry("entry_6", 2));
            recovered.flush();
            EXPECT_FALSE(regular_disk->existsFile(String(empty_path)));
            EXPECT_TRUE(latest_disk->existsFile(String(empty_path)));
            EXPECT_GT(latest_disk->getFileSize(String(empty_path)), 0);
        }

        DB::Changelog restarted(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(restarted.getNextEntryIndex(), 7);
        EXPECT_EQ(restarted.entryAt(4)->get_term(), 1);
        EXPECT_EQ(restarted.entryAt(5)->get_term(), 2);
        EXPECT_EQ(restarted.entryAt(6)->get_term(), 2);
    }
}

TYPED_TEST(CoordinationChangelogTest, AppendRetiresRecoveryCopiesOfDetachedChangelogs)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the retirement of recovery copies is independent of compression";

    /// Startup resumes an incomplete changelog and detaches the empty changelog that follows it, but
    /// retains a recovery copy of that range, which has entries. The writer still starts at the first
    /// index of the resumed changelog, so the copy is not a copy of its range. Appending must retire
    /// it anyway: otherwise it is the only changelog of the detached range on restart, and its
    /// obsolete entries are replayed over the appended ones.
    for (const uint64_t startup_read_max_streams : {1, 4})
    {
        SCOPED_TRACE(startup_read_max_streams);
        ChangelogDirTest regular("./logs_detached_copy_regular");
        ChangelogDirTest latest("./logs_detached_copy_latest");
        ChangelogDirTest scratch("./logs_detached_copy_scratch");
        DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
        DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
        DB::DiskPtr scratch_disk = std::make_shared<DB::DiskLocal>("scratch", scratch.path);
        const DB::LogFileSettings settings{
            .force_sync = true,
            .compress_logs = false,
            .rotate_interval = 10,
            .startup_read_max_streams = startup_read_max_streams,
        };
        constexpr std::string_view resumed_path = "changelog_1_10.bin";
        constexpr std::string_view detached_path = "changelog_6_15.bin";

        this->keeper_context->setLogDisk(regular_disk);
        {
            DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            writer.readChangelogAndInitWriter(0, 0);
            for (uint64_t index = 1; index <= 5; ++index)
                writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
            writer.flush();
        }
        ASSERT_TRUE(regular_disk->existsFile(String(resumed_path)));

        /// A changelog of the range starting at 6, with entries of the old term.
        this->keeper_context->setLogDisk(scratch_disk);
        {
            DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            writer.readChangelogAndInitWriter(5, 0);
            for (uint64_t index = 6; index <= 10; ++index)
                writer.appendEntry(index, getLogEntry("obsolete_" + std::to_string(index), 1));
            writer.flush();
        }
        ASSERT_TRUE(scratch_disk->existsFile(String(detached_path)));

        /// The latest disk holds that changelog with a marker of an unknown version, so startup retains
        /// it as a recovery copy and selects the empty changelog on the regular disk.
        scratch_disk->copyFile(String(detached_path), *latest_disk, String(detached_path), {});
        {
            String marker_contents = DB::serializeKeeperMoveMarker(DB::computeKeeperFileDigest(scratch_disk, String(detached_path)));
            marker_contents[8] = 2;
            auto marker = latest_disk->writeFile("tmp_" + String(detached_path));
            marker->write(marker_contents.data(), marker_contents.size());
            marker->finalize();
        }
        {
            auto empty = regular_disk->writeFile(String(detached_path), DB::DBMS_DEFAULT_BUFFER_SIZE, DB::WriteMode::Rewrite, {});
            empty->finalize();
        }

        this->keeper_context->setLogDisk(regular_disk);
        this->keeper_context->setLatestLogDisk(latest_disk);
        {
            DB::Changelog recovered(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
            EXPECT_EQ(recovered.getNextEntryIndex(), 6);
            EXPECT_TRUE(latest_disk->existsFile(String(resumed_path)));
            EXPECT_FALSE(regular_disk->existsFile(String(detached_path)));
            /// Nothing is written yet, so the recovery copy is still there.
            EXPECT_TRUE(latest_disk->existsFile(String(detached_path)));

            for (uint64_t index = 6; index <= 10; ++index)
                recovered.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 2));
            recovered.flush();
            EXPECT_FALSE(latest_disk->existsFile(String(detached_path)));
            EXPECT_FALSE(latest_disk->existsFile("tmp_" + String(detached_path)));
        }

        DB::Changelog restarted(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(restarted.getNextEntryIndex(), 11);
        EXPECT_EQ(restarted.entryAt(5)->get_term(), 1);
        for (uint64_t index = 6; index <= 10; ++index)
            EXPECT_EQ(restarted.entryAt(index)->get_term(), 2);
    }
}

TYPED_TEST(CoordinationChangelogTest, RetriedDetachOfRecoveryCopySynchronizesTheRename)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the retirement of recovery copies is independent of compression";

    /// A rewrite detaches the retained recovery copy of the rewritten range. The rename succeeds, but
    /// the synchronization of the detached directory fails, so the rewrite fails. The copy is absent
    /// from its path now, which does not make the rename durable: the retried rewrite must synchronize
    /// it before forgetting the copy, or a power loss could bring the copy back, and restart would
    /// replay its obsolete entries.
    ChangelogDirTest regular("./logs_detach_sync_regular");
    ChangelogDirTest latest("./logs_detach_sync_latest");
    auto regular_disk = std::make_shared<DetachSyncFailingDisk>("regular", regular.path);
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    const DB::LogFileSettings settings{
        .force_sync = true,
        .compress_logs = false,
        .rotate_interval = 5,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view copy_path = "changelog_1_5.bin";

    this->keeper_context->setLogDisk(regular_disk);
    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t index = 1; index <= 7; ++index)
            writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        writer.flush();
    }
    ASSERT_TRUE(regular_disk->existsFile(String(copy_path)));

    /// A markerless duplicate of the first range: startup selects the one on the latest disk and
    /// retains the one on the regular disk as a recovery copy.
    regular_disk->copyFile(String(copy_path), *latest_disk, String(copy_path), {});

    this->keeper_context->setLatestLogDisk(latest_disk);
    {
        DB::Changelog recovered(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(recovered.getNextEntryIndex(), 8);
        ASSERT_TRUE(regular_disk->existsFile(String(copy_path)));
        ASSERT_TRUE(latest_disk->existsFile(String(copy_path)));
        ASSERT_EQ(regular_disk->successful_syncs, 0);

        regular_disk->remaining_failures = 1;
        EXPECT_ANY_THROW(recovered.writeAt(3, getLogEntry("rewrite_3", 2)));
        EXPECT_EQ(regular_disk->failed_syncs, 1);
        /// The copy was renamed before the failure.
        EXPECT_FALSE(regular_disk->existsFile(String(copy_path)));
        EXPECT_EQ(regular_disk->successful_syncs, 0);

        /// The write thread reaches the same retry when `removeRetainedChangelogCopiesSupersededByWriter` fails.
        /// The directory of the copy and `detached`, which links it, are both synchronized.
        ASSERT_NO_THROW(recovered.writeAt(3, getLogEntry("rewrite_3", 2)));
        EXPECT_EQ(regular_disk->successful_syncs, 2);
        EXPECT_FALSE(regular_disk->existsFile(String(copy_path)));
        recovered.flush();
        EXPECT_EQ(recovered.getNextEntryIndex(), 4);
    }

    size_t detached_copies = 0;
    for (const auto & dir_entry : fs::recursive_directory_iterator(fs::path(regular.path) / "detached"))
        detached_copies += dir_entry.is_regular_file();
    EXPECT_EQ(detached_copies, 1);

    DB::Changelog restarted(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(restarted.getNextEntryIndex(), 4);
    EXPECT_EQ(restarted.entryAt(2)->get_term(), 1);
    EXPECT_EQ(restarted.entryAt(3)->get_term(), 2);
}

TYPED_TEST(CoordinationChangelogTest, DetachOfRecoveryCopySynchronizesTheDetachedDirectory)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the retirement of recovery copies is independent of compression";

    /// The archive of a detached recovery copy is `detached/<timestamp>`. Synchronizing the timestamp
    /// directory does not make its entry in `detached` durable, so `detached` is synchronized too. If
    /// that fails, the rewrite fails, and its retry synchronizes the whole chain again before the
    /// copy is forgotten.
    ChangelogDirTest regular("./logs_detach_root_sync_regular");
    ChangelogDirTest latest("./logs_detach_root_sync_latest");
    auto regular_disk = std::make_shared<DetachSyncFailingDisk>("regular", regular.path);
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    const DB::LogFileSettings settings{
        .force_sync = true,
        .compress_logs = false,
        .rotate_interval = 5,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view copy_path = "changelog_1_5.bin";

    this->keeper_context->setLogDisk(regular_disk);
    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t index = 1; index <= 7; ++index)
            writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        writer.flush();
    }
    regular_disk->copyFile(String(copy_path), *latest_disk, String(copy_path), {});

    this->keeper_context->setLatestLogDisk(latest_disk);
    DB::Changelog recovered(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
    ASSERT_TRUE(regular_disk->existsFile(String(copy_path)));
    ASSERT_EQ(regular_disk->successful_syncs, 0);

    regular_disk->fail_only_detached_root = true;
    regular_disk->remaining_failures = 1;
    EXPECT_ANY_THROW(recovered.writeAt(3, getLogEntry("rewrite_3", 2)));
    /// The timestamp directory was synchronized, `detached` was not.
    EXPECT_EQ(regular_disk->failed_syncs, 1);
    EXPECT_EQ(regular_disk->successful_syncs, 1);
    EXPECT_FALSE(regular_disk->existsFile(String(copy_path)));

    /// The write thread reaches the same retry when `removeRetainedChangelogCopiesSupersededByWriter` fails.
    ASSERT_NO_THROW(recovered.writeAt(3, getLogEntry("rewrite_3", 2)));
    EXPECT_EQ(regular_disk->failed_syncs, 1);
    EXPECT_EQ(regular_disk->successful_syncs, 3);
    EXPECT_FALSE(regular_disk->existsFile(String(copy_path)));
    EXPECT_EQ(countDetachedFiles(regular.path), 1);
    recovered.flush();
    EXPECT_EQ(recovered.getNextEntryIndex(), 4);
}

TYPED_TEST(CoordinationChangelogTest, StartupPromotionOfActiveLogArchivesRetainedCopyAtDestination)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the recovery matrix is independent of compression";

    ChangelogDirTest regular("./logs_promotion_archives_retained_copy_regular");
    ChangelogDirTest latest("./logs_promotion_archives_retained_copy_latest");
    ChangelogDirTest backup("./logs_promotion_archives_retained_copy_backup");
    DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    DB::DiskPtr backup_disk = std::make_shared<DB::DiskLocal>("backup", backup.path);
    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 20,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view path = "changelog_1_20.bin";

    /// The regular disk ends up with entries 1-5, the latest disk with entries 1-10.
    this->keeper_context->setLogDisk(regular_disk);
    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t index = 1; index <= 5; ++index)
            writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        writer.flush();
    }
    regular_disk->copyFile(String(path), *backup_disk, String(path), {});
    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t index = 6; index <= 10; ++index)
            writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        writer.flush();
    }
    regular_disk->copyFile(String(path), *latest_disk, String(path), {});
    backup_disk->copyFile(String(path), *regular_disk, String(path), {});
    const auto complete_digest = DB::computeKeeperFileDigest(latest_disk, String(path));
    ASSERT_FALSE(DB::computeKeeperFileDigest(regular_disk, String(path)) == complete_digest);

    /// The marker of an unknown version makes startup retain the latest-disk copy and select the
    /// shorter regular one.
    {
        String marker_contents = DB::serializeKeeperMoveMarker(complete_digest);
        marker_contents[8] = 2;
        auto marker = latest_disk->writeFile("tmp_" + String(path));
        marker->write(marker_contents.data(), marker_contents.size());
        marker->finalize();
    }

    /// The selected changelog is not full, so startup moves it to the latest disk to append to it,
    /// onto the path of the retained copy. That copy is the only one with entries 6-10, so it is
    /// archived instead of overwritten.
    this->keeper_context->setLatestLogDisk(latest_disk);
    {
        DB::Changelog recovered(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(recovered.getNextEntryIndex(), 6);
        EXPECT_FALSE(regular_disk->existsFile(String(path)));
        EXPECT_TRUE(latest_disk->existsFile(String(path)));
        EXPECT_FALSE(latest_disk->existsFile("tmp_" + String(path)));

        ASSERT_EQ(countDetachedFiles(latest.path), 1);
        for (const auto & dir_entry : fs::recursive_directory_iterator(fs::path(latest.path) / "detached"))
        {
            if (dir_entry.is_regular_file())
                EXPECT_TRUE(
                    DB::computeKeeperFileDigest(latest_disk, fs::relative(dir_entry.path(), latest.path).generic_string())
                    == complete_digest);
        }

        recovered.appendEntry(6, getLogEntry("new_entry_6", 2));
        recovered.flush();
    }

    /// The archived copy does not compete with the appended changelog on restart.
    DB::Changelog restarted(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(restarted.getNextEntryIndex(), 7);
    EXPECT_EQ(restarted.entryAt(6)->get_term(), 2);
    EXPECT_EQ(countDetachedFiles(latest.path), 1);
}

TYPED_TEST(CoordinationChangelogTest, FailedBackgroundMoveRemovesUnpublishedDestinationBeforeRewrite)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the move failure behavior is independent of compression";

    ChangelogDirTest regular("./logs_failed_background_move_regular");
    ChangelogDirTest latest("./logs_failed_background_move_latest");
    auto regular_disk = std::make_shared<ChangelogSizeFailingDisk>("regular", regular.path);
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    const DB::LogFileSettings log_file_settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 5,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view path = "changelog_1_5.bin";

    this->keeper_context->setLogDisk(regular_disk);
    this->keeper_context->setLatestLogDisk(latest_disk);
    {
        DB::Changelog changelog(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.readChangelogAndInitWriter(0, 0);

        /// The rotation after entry 5 copies the changelog to the regular disk, but the validation
        /// of the copy fails, so the changelog stays on the latest disk.
        regular_disk->remaining_failures = 1;
        for (uint64_t index = 1; index <= 6; ++index)
            changelog.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        changelog.flush();

        /// `writeAt` waits for the failed move, which must remove the complete copy that matches its
        /// move marker: it would restore the rewritten entries on restart.
        changelog.writeAt(3, getLogEntry("rewritten_3", 2));
        changelog.flush();
        EXPECT_EQ(regular_disk->failed_size_requests.load(), 1);
        EXPECT_FALSE(regular_disk->existsFile(String(path)));
        EXPECT_TRUE(latest_disk->existsFile(String(path)));
    }

    DB::Changelog restarted(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(restarted.getNextEntryIndex(), 4);
    EXPECT_EQ(restarted.entryAt(3)->get_term(), 2);
}

TYPED_TEST(CoordinationChangelogTest, FailedCleanupOfBackgroundMoveFailsRewriteAfterLaterMove)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the move failure behavior is independent of compression";

    ChangelogDirTest regular("./logs_failed_background_move_cleanup_regular");
    ChangelogDirTest latest("./logs_failed_background_move_cleanup_latest");
    auto regular_disk = std::make_shared<ChangelogSizeFailingDisk>("regular", regular.path);
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    const DB::LogFileSettings log_file_settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 5,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view path = "changelog_1_5.bin";
    constexpr std::string_view next_path = "changelog_6_10.bin";

    this->keeper_context->setLogDisk(regular_disk);
    this->keeper_context->setLatestLogDisk(latest_disk);
    {
        DB::Changelog changelog(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.readChangelogAndInitWriter(0, 0);

        /// The rotation after entry 5 copies the changelog to the regular disk, but the validation of
        /// the copy fails, and so does the removal of the copy, which stays complete and matches its
        /// move marker. The rotation after entry 10 moves the next changelog successfully.
        regular_disk->remaining_failures = 1;
        regular_disk->remaining_remove_failures = 1;
        for (uint64_t index = 1; index <= 11; ++index)
            changelog.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        changelog.flush();

        /// Once the background thread takes the second move, the operation of the first one expires.
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
        while (!regular_disk->existsFile(String(next_path)) && std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        ASSERT_TRUE(regular_disk->existsFile(String(next_path)));
        EXPECT_EQ(regular_disk->failed_size_requests.load(), 1);
        EXPECT_EQ(regular_disk->failed_remove_requests.load(), 1);
        EXPECT_TRUE(regular_disk->existsFile(String(path)));
        EXPECT_TRUE(latest_disk->existsFile(String(path)));

        /// The rewrite must not proceed: the stale copy would restore the old entry 3 on restart.
        EXPECT_THROW(changelog.writeAt(3, getLogEntry("rewritten_3", 2)), std::exception);
    }

    {
        DB::Changelog restarted(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(restarted.getNextEntryIndex(), 12);
        EXPECT_EQ(restarted.entryAt(3)->get_term(), 1);

        /// Keeper terminates after the failed rewrite, and the rewrite is repeated after the restart.
        restarted.writeAt(3, getLogEntry("rewritten_3", 2));
        restarted.flush();
    }

    DB::Changelog restarted_again(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(restarted_again.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(restarted_again.getNextEntryIndex(), 4);
    EXPECT_EQ(restarted_again.entryAt(3)->get_term(), 2);
}

TYPED_TEST(CoordinationChangelogTest, FailedCleanupOfSupersededBackgroundMoveFailsEarlierRewrite)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the move failure behavior is independent of compression";

    ChangelogDirTest regular("./logs_failed_superseded_move_cleanup_regular");
    ChangelogDirTest latest("./logs_failed_superseded_move_cleanup_latest");
    auto regular_disk = std::make_shared<ChangelogSizeFailingDisk>("regular", regular.path);
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    const DB::LogFileSettings log_file_settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 5,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view first_path = "changelog_1_5.bin";
    constexpr std::string_view superseded_path = "changelog_6_10.bin";
    constexpr std::string_view later_path = "changelog_11_15.bin";

    this->keeper_context->setLogDisk(regular_disk);
    this->keeper_context->setLatestLogDisk(latest_disk);
    {
        DB::Changelog changelog(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.readChangelogAndInitWriter(0, 0);

        /// The rotation after entry 5 moves the first changelog successfully. The move is complete once
        /// the source is removed from the latest disk.
        for (uint64_t index = 1; index <= 6; ++index)
            changelog.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        changelog.flush();
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
        while (latest_disk->existsFile(String(first_path)) && std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        ASSERT_FALSE(latest_disk->existsFile(String(first_path)));
        ASSERT_TRUE(regular_disk->existsFile(String(first_path)));

        /// The rotation after entry 10 copies the second changelog, but the validation of the copy and
        /// its removal fail, so a complete copy matching its move marker stays on the regular disk.
        /// The rotation after entry 15 moves the third changelog successfully, so the operation of
        /// the failed move expires.
        regular_disk->remaining_failures = 1;
        regular_disk->remaining_remove_failures = 1;
        for (uint64_t index = 7; index <= 16; ++index)
            changelog.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        changelog.flush();
        while (latest_disk->existsFile(String(later_path)) && std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        ASSERT_FALSE(latest_disk->existsFile(String(later_path)));
        ASSERT_TRUE(regular_disk->existsFile(String(later_path)));
        EXPECT_EQ(regular_disk->failed_size_requests.load(), 1);
        EXPECT_EQ(regular_disk->failed_remove_requests.load(), 1);
        EXPECT_TRUE(regular_disk->existsFile(String(superseded_path)));
        EXPECT_TRUE(latest_disk->existsFile(String(superseded_path)));

        /// A rewrite in the first changelog supersedes the second one, but removing it would leave the
        /// stale copy, which restart would replay after the rewritten range. The rewrite must not proceed.
        EXPECT_THROW(changelog.writeAt(3, getLogEntry("rewritten_3", 2)), std::exception);
    }

    {
        DB::Changelog restarted(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(restarted.getNextEntryIndex(), 17);
        EXPECT_EQ(restarted.entryAt(3)->get_term(), 1);

        /// Keeper terminates after the failed rewrite, and the rewrite is repeated after the restart.
        restarted.writeAt(3, getLogEntry("rewritten_3", 2));
        restarted.flush();
    }

    DB::Changelog restarted_again(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(restarted_again.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(restarted_again.getNextEntryIndex(), 4);
    EXPECT_EQ(restarted_again.entryAt(3)->get_term(), 2);
}

TYPED_TEST(CoordinationChangelogTest, FailedMoveOfActiveChangelogSupersededByRewriteLeavesNoCopy)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the move failure behavior is independent of compression";

    /// A rewrite in the previous changelog supersedes the active one, which is removed right after. It must
    /// not be finalized and moved before: if the move failed its validation and the removal of the unpublished
    /// copy failed too, a complete copy matching its move marker would stay on the regular disk, and restart
    /// would select it and replay the obsolete entries after the rewritten range.
    ChangelogDirTest regular("./logs_failed_active_move_regular");
    ChangelogDirTest latest("./logs_failed_active_move_latest");
    auto regular_disk = std::make_shared<ChangelogSizeFailingDisk>("regular", regular.path);
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    const DB::LogFileSettings log_file_settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 5,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view first_path = "changelog_1_5.bin";
    constexpr std::string_view active_path_after_move = "changelog_6_7.bin";

    this->keeper_context->setLogDisk(regular_disk);
    this->keeper_context->setLatestLogDisk(latest_disk);
    {
        DB::Changelog changelog(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.readChangelogAndInitWriter(0, 0);

        /// The rotation after entry 5 copies the first changelog, but the validation of the copy fails, so it
        /// stays on the latest disk, and the rewrite below needs no move of it.
        regular_disk->remaining_failures = 1;
        for (uint64_t index = 1; index <= 7; ++index)
            changelog.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        changelog.flush();
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
        while ((regular_disk->failed_size_requests.load() != 1 || regular_disk->existsFile(String(first_path)))
               && std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        ASSERT_EQ(regular_disk->failed_size_requests.load(), 1);
        ASSERT_FALSE(regular_disk->existsFile(String(first_path)));
        ASSERT_TRUE(latest_disk->existsFile(String(first_path)));

        /// The move of the active changelog would fail in the same way.
        regular_disk->remaining_failures = 1;
        regular_disk->remaining_remove_failures = 1;
        changelog.writeAt(3, getLogEntry("rewritten_3", 2));
        changelog.flush();
        EXPECT_FALSE(regular_disk->existsFile(String(active_path_after_move)));
    }
    regular_disk->remaining_failures = 0;
    regular_disk->remaining_remove_failures = 0;
    EXPECT_FALSE(regular_disk->existsFile(String(active_path_after_move)));

    DB::Changelog restarted(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(restarted.getNextEntryIndex(), 4);
    EXPECT_EQ(restarted.entryAt(2)->get_term(), 1);
    EXPECT_EQ(restarted.entryAt(3)->get_term(), 2);
}

TYPED_TEST(CoordinationChangelogTest, SourceOfBackgroundMoveThatFailedToBeRemovedIsRetiredBySupersedingRewrite)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the move failure behavior is independent of compression";

    /// A background move publishes the changelog 6-10 on the regular disk, but the removal of its source on the
    /// latest disk fails. A rewrite in the first changelog supersedes the range, and its removal must also retire
    /// the surviving source: otherwise restart replays its obsolete entries after the rewritten range.
    ChangelogDirTest regular("./logs_background_move_source_regular");
    ChangelogDirTest latest("./logs_background_move_source_latest");
    DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
    auto latest_disk = std::make_shared<SourceRemovalFailingDisk>("latest", latest.path);
    const DB::LogFileSettings log_file_settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 5,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view first_path = "changelog_1_5.bin";
    constexpr std::string_view superseded_path = "changelog_6_10.bin";

    auto coordination_settings = std::make_shared<DB::CoordinationSettings>();
    (*coordination_settings)[DB::CoordinationSetting::disk_move_retries_during_init] = 1;
    (*coordination_settings)[DB::CoordinationSetting::disk_move_retries_wait_ms] = 0;
    this->keeper_context = std::make_shared<DB::KeeperContext>(true, coordination_settings);
    this->keeper_context->setLocalLogsPreprocessed();
    this->keeper_context->setLogDisk(regular_disk);
    this->keeper_context->setLatestLogDisk(latest_disk);
    {
        DB::Changelog changelog(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.readChangelogAndInitWriter(0, 0);

        /// The rotation after entry 5 moves the first changelog successfully.
        for (uint64_t index = 1; index <= 6; ++index)
            changelog.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        changelog.flush();
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
        while (latest_disk->existsFile(String(first_path)) && std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        ASSERT_FALSE(latest_disk->existsFile(String(first_path)));

        /// The rotation after entry 10 publishes the second changelog on the regular disk, but the removal of its
        /// source fails.
        latest_disk->remaining_failures = 1;
        for (uint64_t index = 7; index <= 11; ++index)
            changelog.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        changelog.flush();
        while (latest_disk->failed_removals.load() != 1 && std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        ASSERT_EQ(latest_disk->failed_removals.load(), 1);
        EXPECT_TRUE(regular_disk->existsFile(String(superseded_path)));
        EXPECT_TRUE(latest_disk->existsFile(String(superseded_path)));

        changelog.writeAt(3, getLogEntry("rewritten_3", 2));
        changelog.flush();
        EXPECT_FALSE(regular_disk->existsFile(String(superseded_path)));
        EXPECT_FALSE(latest_disk->existsFile(String(superseded_path)));
    }

    DB::Changelog restarted(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(restarted.getNextEntryIndex(), 4);
    EXPECT_EQ(restarted.entryAt(2)->get_term(), 1);
    EXPECT_EQ(restarted.entryAt(3)->get_term(), 2);
}

TYPED_TEST(CoordinationChangelogTest, StartupSelectsLongerChangelogOfEqualPrecedenceRegardlessOfDirectoryOrder)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the selection of recovery copies is independent of compression";

    /// Two changelogs with one start index on one disk: a partial one that an older version left, and the complete one.
    const DB::LogFileSettings log_file_settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 5,
        .startup_read_max_streams = 4,
    };

    for (const bool descending : {false, true})
    {
        SCOPED_TRACE(fmt::format("descending = {}", descending));
        ChangelogDirTest partial("./logs_same_start_partial");
        ChangelogDirTest complete("./logs_same_start_complete");

        for (const auto & [dir, entries] : {std::pair{partial.path, 3}, std::pair{complete.path, 5}})
        {
            this->keeper_context->setLogDisk(std::make_shared<DB::DiskLocal>("LogDisk", dir));
            DB::Changelog writer(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            writer.readChangelogAndInitWriter(0, 0);
            for (int index = 1; index <= entries; ++index)
                writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
            writer.flush();
        }
        fs::copy_file(fs::path(partial.path) / "changelog_1_5.bin", fs::path(complete.path) / "changelog_1_3.bin");

        this->keeper_context->setLogDisk(std::make_shared<OrderedDirectoryDisk>("OrderedLogDisk", complete.path, descending));
        DB::Changelog restarted(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(restarted.getNextEntryIndex(), 6);
    }
}

TYPED_TEST(CoordinationChangelogTest, FailedStartupPlacementMoveRemovesUnpublishedDestination)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the move failure behavior is independent of compression";

    ChangelogDirTest regular("./logs_failed_startup_placement_regular");
    ChangelogDirTest latest("./logs_failed_startup_placement_latest");
    auto regular_disk = std::make_shared<ChangelogSizeFailingDisk>("regular", regular.path);
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    const DB::LogFileSettings log_file_settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 5,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view path = "changelog_1_5.bin";

    /// Both changelogs are written on the latest disk.
    this->keeper_context->setLogDisk(latest_disk);
    this->keeper_context->setLatestLogDisk(latest_disk);
    {
        DB::Changelog changelog(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.readChangelogAndInitWriter(0, 0);
        for (uint64_t index = 1; index <= 7; ++index)
            changelog.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        changelog.flush();
    }

    this->keeper_context->setLogDisk(regular_disk);
    this->keeper_context->setLatestLogDisk(latest_disk);
    {
        /// Startup moves the inactive changelog to the regular disk, but the validation of the copy
        /// fails, so it stays on the latest disk. The complete copy, which matches its move marker,
        /// must be removed: it would restore the rewritten entries on restart.
        regular_disk->remaining_failures = 1;
        DB::Changelog changelog(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        ASSERT_NO_THROW(changelog.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(regular_disk->failed_size_requests.load(), 1);
        EXPECT_FALSE(regular_disk->existsFile(String(path)));
        EXPECT_TRUE(latest_disk->existsFile(String(path)));

        changelog.writeAt(3, getLogEntry("rewritten_3", 2));
        changelog.flush();
    }

    DB::Changelog restarted(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(restarted.getNextEntryIndex(), 4);
    EXPECT_EQ(restarted.entryAt(3)->get_term(), 2);
}

TYPED_TEST(CoordinationChangelogTest, StartupPlacementMoveSourceThatFailedToBeRemovedIsRetiredBySupersedingRewrite)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the move failure behavior is independent of compression";

    /// Startup moves an inactive changelog to the regular disk and publishes it there, but the removal
    /// of its source on the latest disk fails. A rewrite in an earlier changelog supersedes the range,
    /// and its removal must also retire the surviving source: otherwise restart replays its obsolete
    /// entries after the rewritten range.
    ChangelogDirTest regular("./logs_startup_placement_source_regular");
    ChangelogDirTest latest("./logs_startup_placement_source_latest");
    DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
    auto latest_disk = std::make_shared<SourceRemovalFailingDisk>("latest", latest.path);
    const DB::LogFileSettings log_file_settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 5,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view first_path = "changelog_1_5.bin";
    constexpr std::string_view superseded_path = "changelog_6_10.bin";

    auto coordination_settings = std::make_shared<DB::CoordinationSettings>();
    (*coordination_settings)[DB::CoordinationSetting::disk_move_retries_during_init] = 1;
    (*coordination_settings)[DB::CoordinationSetting::disk_move_retries_wait_ms] = 0;
    this->keeper_context = std::make_shared<DB::KeeperContext>(true, coordination_settings);
    this->keeper_context->setLocalLogsPreprocessed();

    /// All changelogs are written on the latest disk, then the first one is placed on the regular disk.
    this->keeper_context->setLogDisk(latest_disk);
    this->keeper_context->setLatestLogDisk(latest_disk);
    {
        DB::Changelog changelog(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.readChangelogAndInitWriter(0, 0);
        for (uint64_t index = 1; index <= 12; ++index)
            changelog.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        changelog.flush();
    }
    fs::rename(fs::path(latest.path) / first_path, fs::path(regular.path) / first_path);

    this->keeper_context->setLogDisk(regular_disk);
    this->keeper_context->setLatestLogDisk(latest_disk);
    {
        /// Startup moves only the second changelog: the first one is already on the regular disk, and the
        /// active one stays on the latest disk.
        latest_disk->remaining_failures = 1;
        DB::Changelog changelog(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        ASSERT_NO_THROW(changelog.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(latest_disk->failed_removals.load(), 1);
        EXPECT_TRUE(regular_disk->existsFile(String(superseded_path)));
        EXPECT_TRUE(latest_disk->existsFile(String(superseded_path)));

        changelog.writeAt(3, getLogEntry("rewritten_3", 2));
        changelog.appendEntry(4, getLogEntry("rewritten_4", 2));
        changelog.appendEntry(5, getLogEntry("rewritten_5", 2));
        changelog.flush();
    }
    EXPECT_FALSE(regular_disk->existsFile(String(superseded_path)));
    EXPECT_FALSE(latest_disk->existsFile(String(superseded_path)));

    DB::Changelog restarted(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(restarted.getNextEntryIndex(), 6);
    EXPECT_EQ(restarted.entryAt(2)->get_term(), 1);
    EXPECT_EQ(restarted.entryAt(3)->get_term(), 2);
    EXPECT_EQ(restarted.entryAt(5)->get_term(), 2);
}

namespace
{

/// Startup moves the changelog 6-10 from the latest disk to the regular disk and publishes it there, but
/// the removal of its source fails, either before the file is unlinked or after that (as when the
/// synchronization of the parent directory fails). A rewrite in the changelog 1-5 supersedes the range
/// and must retire the source, whether it survived or not: restart must not replay its obsolete entries.
/// With `entries` = 12, the range is moved by the placement pool, and with `entries` = 10, it is the
/// complete final changelog, which is moved before the pool runs.
template <typename Test>
void checkStartupMoveSourceRemovalFailure(Test & test, uint64_t entries, uint64_t startup_read_max_streams, bool fail_after_removal)
{
    SCOPED_TRACE(fmt::format(
        "entries {}, startup_read_max_streams {}, fail_after_removal {}", entries, startup_read_max_streams, fail_after_removal));

    ChangelogDirTest regular("./logs_startup_move_source_removal_regular");
    ChangelogDirTest latest("./logs_startup_move_source_removal_latest");
    DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
    auto latest_disk = std::make_shared<SourceRemovalFailingDisk>("latest", latest.path);
    const DB::LogFileSettings log_file_settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 5,
        .startup_read_max_streams = startup_read_max_streams,
    };
    constexpr std::string_view first_path = "changelog_1_5.bin";
    constexpr std::string_view superseded_path = "changelog_6_10.bin";

    auto coordination_settings = std::make_shared<DB::CoordinationSettings>();
    (*coordination_settings)[DB::CoordinationSetting::disk_move_retries_during_init] = 1;
    (*coordination_settings)[DB::CoordinationSetting::disk_move_retries_wait_ms] = 0;
    test.keeper_context = std::make_shared<DB::KeeperContext>(true, coordination_settings);
    test.keeper_context->setLocalLogsPreprocessed();

    /// All changelogs are written on the latest disk, then the first one is placed on the regular disk.
    test.keeper_context->setLogDisk(latest_disk);
    test.keeper_context->setLatestLogDisk(latest_disk);
    {
        DB::Changelog changelog(test.log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, test.keeper_context);
        changelog.readChangelogAndInitWriter(0, 0);
        for (uint64_t index = 1; index <= entries; ++index)
            changelog.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        changelog.flush();
    }
    fs::rename(fs::path(latest.path) / first_path, fs::path(regular.path) / first_path);

    test.keeper_context->setLogDisk(regular_disk);
    test.keeper_context->setLatestLogDisk(latest_disk);
    {
        latest_disk->fail_after_removal = fail_after_removal;
        latest_disk->remaining_failures = 1;
        DB::Changelog changelog(test.log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, test.keeper_context);
        ASSERT_NO_THROW(changelog.readChangelogAndInitWriter(0, 0));
        ASSERT_EQ(latest_disk->failed_removals.load(), 1);
        ASSERT_TRUE(regular_disk->existsFile(String(superseded_path)));
        ASSERT_EQ(latest_disk->existsFile(String(superseded_path)), !fail_after_removal);

        changelog.writeAt(3, getLogEntry("rewritten_3", 2));
        changelog.appendEntry(4, getLogEntry("rewritten_4", 2));
        changelog.appendEntry(5, getLogEntry("rewritten_5", 2));
        changelog.flush();
    }
    EXPECT_FALSE(regular_disk->existsFile(String(superseded_path)));
    EXPECT_FALSE(latest_disk->existsFile(String(superseded_path)));

    DB::Changelog restarted(test.log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, test.keeper_context);
    ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(restarted.getNextEntryIndex(), 6);
    EXPECT_EQ(restarted.entryAt(2)->get_term(), 1);
    EXPECT_EQ(restarted.entryAt(3)->get_term(), 2);
    EXPECT_EQ(restarted.entryAt(5)->get_term(), 2);
}

}

TYPED_TEST(CoordinationChangelogTest, StartupMoveOfCompleteFinalChangelogSourceThatFailedToBeRemovedIsRetiredBySupersedingRewrite)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the move failure behavior is independent of compression";

    /// Both replay modes: serial and parallel.
    for (const uint64_t startup_read_max_streams : {1, 4})
        for (const bool fail_after_removal : {false, true})
            checkStartupMoveSourceRemovalFailure(*this, /*entries=*/10, startup_read_max_streams, fail_after_removal);
}

TYPED_TEST(CoordinationChangelogTest, StartupPlacementMoveSourceUnlinkedBeforeFailureIsRetiredBySupersedingRewrite)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the move failure behavior is independent of compression";

    for (const uint64_t startup_read_max_streams : {1, 4})
        checkStartupMoveSourceRemovalFailure(*this, /*entries=*/12, startup_read_max_streams, /*fail_after_removal=*/true);
}

TYPED_TEST(CoordinationChangelogTest, FailedCleanupOfStartupPlacementMoveFailsRewrite)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the move failure behavior is independent of compression";

    ChangelogDirTest regular("./logs_failed_startup_placement_cleanup_regular");
    ChangelogDirTest latest("./logs_failed_startup_placement_cleanup_latest");
    auto regular_disk = std::make_shared<ChangelogSizeFailingDisk>("regular", regular.path);
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    const DB::LogFileSettings log_file_settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 5,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view path = "changelog_1_5.bin";

    this->keeper_context->setLogDisk(latest_disk);
    this->keeper_context->setLatestLogDisk(latest_disk);
    {
        DB::Changelog changelog(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.readChangelogAndInitWriter(0, 0);
        for (uint64_t index = 1; index <= 7; ++index)
            changelog.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        changelog.flush();
    }

    this->keeper_context->setLogDisk(regular_disk);
    this->keeper_context->setLatestLogDisk(latest_disk);
    {
        /// Both the validation of the copy made at startup and its removal fail, so the rewrite of the
        /// changelog must not proceed.
        regular_disk->remaining_failures = 1;
        regular_disk->remaining_remove_failures = 1;
        DB::Changelog changelog(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        ASSERT_NO_THROW(changelog.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(regular_disk->failed_size_requests.load(), 1);
        EXPECT_EQ(regular_disk->failed_remove_requests.load(), 1);
        EXPECT_TRUE(regular_disk->existsFile(String(path)));
        EXPECT_TRUE(latest_disk->existsFile(String(path)));

        EXPECT_THROW(changelog.writeAt(3, getLogEntry("rewritten_3", 2)), std::exception);
    }
}

TEST(KeeperContextDisks, RejectsTwoDisksOnOneDirectory)
{
    getContext(); /// needed for the disk selector
    DB::registerDisks(/*global_skip_access_check=*/ true);
    SCOPE_EXIT({ DB::clearDiskRegistry(); });

    const auto initialize = [](const std::string & root, const std::string & old_log_disk_path)
    {
        Poco::AutoPtr<Poco::Util::MapConfiguration> config(new Poco::Util::MapConfiguration);
        config->setString("keeper_server.storage_path", root);
        config->setString("storage_configuration.disks.old_logs.path", old_log_disk_path);
        config->setString("keeper_server.old_log_storage_disk", "old_logs");
        DB::PlacementInfo::PlacementInfo::instance().initialize(*config);
        DB::KeeperContext keeper_context(true, std::make_shared<DB::CoordinationSettings>());
        keeper_context.initialize(*config, nullptr);
    };

    ChangelogDirTest root("./keeper_context_disks");
    fs::create_directories(fs::path(root.path) / "logs");
    fs::create_directories(fs::path(root.path) / "old_logs");

    /// The log disk made of `storage_path` and a named disk are two disks on one directory, which Keeper would
    /// scan twice and take for two copies of every changelog.
    try
    {
        initialize(root.path, root.path + "/logs/");
        FAIL() << "Expected an exception";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_NE(e.message().find("in the same directory"), std::string::npos) << e.message();
    }

    EXPECT_NO_THROW(initialize(root.path, root.path + "/old_logs/"));

    /// Without `storage_path`, the state file directory is the parent of `snapshot_storage_path`, which is the
    /// snapshot directory itself because of the trailing slash. No scan reads the state files, so this is fine.
    fs::create_directories(fs::path(root.path) / "snapshots");
    EXPECT_NO_THROW({
        Poco::AutoPtr<Poco::Util::MapConfiguration> config(new Poco::Util::MapConfiguration);
        config->setString("keeper_server.log_storage_path", root.path + "/logs/");
        config->setString("keeper_server.snapshot_storage_path", root.path + "/snapshots/");
        DB::PlacementInfo::PlacementInfo::instance().initialize(*config);
        DB::KeeperContext keeper_context(true, std::make_shared<DB::CoordinationSettings>());
        keeper_context.initialize(*config, nullptr);
    });
}
