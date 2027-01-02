#include "config.h"

#if USE_NURAFT
#include <Coordination/tests/gtest_coordination_common.h>

#include <Coordination/InMemoryLogStore.h>
#include <Coordination/KeeperLogStore.h>
#include <Coordination/ChangelogPrefiller.h>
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
#include <Common/LocalDateTime.h>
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
#include <map>
#include <optional>
#include <random>
#include <set>
#include <span>
#include <thread>

#include <fcntl.h>
#include <unistd.h>


namespace DB
{
namespace FailPoints
{
    extern const char keeper_changelog_read_plan_resolved[];
    extern const char keeper_changelog_removed_from_disk_set[];
    extern const char keeper_changelog_preallocate_no_space[];
    extern const char keeper_changelog_write_thread_before_append[];
    extern const char keeper_changelog_zero_tail_truncate_error[];
    extern const char keeper_changelog_finalize_truncate_error[];
    extern const char keeper_changelog_prefill_write_error[];
    extern const char keeper_changelog_prefill_before_write[];
}

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int BAD_ARGUMENTS;
    extern const int SYSTEM_ERROR;
    extern const int CORRUPTED_DATA;
    extern const int RAFT_ERROR;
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
    extern const Event KeeperChangelogCompactions;
    extern const Event KeeperChangelogZeroTailTruncations;
    extern const Event KeeperChangelogZeroFillBytes;
    extern const Event KeeperChangelogZeroFillMicroseconds;
    extern const Event KeeperChangelogPrefilledFiles;
    extern const Event KeeperChangelogPrefilledFileNotReady;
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
        /// Put a copy of the source at the destination when the marker is written, so that a destination exists
        /// when the synchronization of the marker fails.
        if (destination_source_disk)
        {
            const auto destination = path.substr(std::string_view("tmp_").size());
            destination_source_disk->copyFile(destination, *this, destination, {});
            destination_source_disk.reset();
        }
        return std::make_unique<SyncFailingWriteBuffer>(std::move(buf), failed_marker_syncs);
    }

    std::atomic<size_t> failed_marker_syncs{0};
    /// If set, the next marker write puts a copy of the destination from this disk at the destination.
    DB::DiskPtr destination_source_disk;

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
        Poco::AutoPtr<Poco::ConsoleChannel> channel(new Poco::ConsoleChannel);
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

namespace
{

DB::LogLocation makeLocation(const DB::ChangelogFileDescriptionPtr & file, size_t position, size_t size_in_file)
{
    return DB::LogLocation{.file_description = file, .position = position, .size_in_file = size_in_file};
}

void assertSameAsReference(const DB::LogLocationIndex & index, const std::map<uint64_t, DB::LogLocation> & reference)
{
    ASSERT_EQ(index.size(), reference.size());
    ASSERT_EQ(index.empty(), reference.empty());
    if (reference.empty())
        return;
    ASSERT_EQ(index.firstIndex(), reference.begin()->first);
    ASSERT_EQ(index.lastIndex(), reference.rbegin()->first);
    ASSERT_FALSE(index.contains(index.firstIndex() - 1));
    ASSERT_FALSE(index.contains(index.lastIndex() + 1));

    std::vector<const DB::ChangelogFileDescription *> expected_files;
    for (const auto & [i, loc] : reference)
    {
        auto view = index.find(i);
        ASSERT_TRUE(view.has_value()) << i;
        ASSERT_EQ(view->file_description.get(), loc.file_description.get()) << i;
        ASSERT_EQ(view->position, loc.position) << i;
        ASSERT_EQ(view->size_in_file, loc.size_in_file) << i;
        if (expected_files.empty() || expected_files.back() != loc.file_description.get())
            expected_files.push_back(loc.file_description.get());
    }

    std::vector<const DB::ChangelogFileDescription *> files;
    index.forEachFile(index.firstIndex(), [&](const DB::ChangelogFileDescriptionPtr & file) { files.push_back(file.get()); });
    ASSERT_EQ(files, expected_files);

    /// From the middle: the run of the middle entry and every later run.
    const uint64_t middle = std::next(reference.begin(), static_cast<std::ptrdiff_t>(reference.size() / 2))->first;
    std::vector<const DB::ChangelogFileDescription *> expected_tail;
    for (auto it = reference.find(middle); it != reference.end(); ++it)
        if (expected_tail.empty() || expected_tail.back() != it->second.file_description.get())
            expected_tail.push_back(it->second.file_description.get());
    files.clear();
    index.forEachFile(middle, [&](const DB::ChangelogFileDescriptionPtr & file) { files.push_back(file.get()); });
    ASSERT_EQ(files, expected_tail);

    size_t visited = 0;
    index.forEach(
        [&](uint64_t i, const DB::LogLocationView & view)
        {
            ++visited;
            const auto & loc = reference.at(i);
            ASSERT_EQ(view.file_description.get(), loc.file_description.get()) << i;
            ASSERT_EQ(view.position, loc.position) << i;
        });
    ASSERT_EQ(visited, reference.size());
}

}

TEST(LogLocationIndex, AddFindAndErase)
{
    DB::LogLocationIndex index;
    auto a = std::make_shared<DB::ChangelogFileDescription>();
    auto b = std::make_shared<DB::ChangelogFileDescription>();
    for (uint64_t i = 1; i <= 10; ++i)
        index.add(i, makeLocation(a, i * 100, 10));
    for (uint64_t i = 11; i <= 20; ++i)
        index.add(i, makeLocation(b, i * 100, 10));

    EXPECT_EQ(index.size(), 20u);
    EXPECT_EQ(index.firstIndex(), 1u);
    EXPECT_EQ(index.lastIndex(), 20u);
    EXPECT_EQ(index.at(5).file_description, a);
    EXPECT_EQ(index.at(11).file_description, b);
    EXPECT_EQ(index.at(7).position, 700u);
    EXPECT_FALSE(index.find(21).has_value());
    EXPECT_FALSE(index.find(0).has_value());

    index.eraseBefore(11);
    EXPECT_EQ(index.firstIndex(), 11u);
    std::vector<DB::ChangelogFileDescriptionPtr> files;
    index.forEachFile(0, [&](const DB::ChangelogFileDescriptionPtr & f) { files.push_back(f); });
    ASSERT_EQ(files.size(), 1u);
    EXPECT_EQ(files[0], b);
    /// The index keeps one reference to a file per run, so the compacted file is released.
    EXPECT_EQ(a.use_count(), 1);

    index.eraseAfter(15);
    EXPECT_EQ(index.lastIndex(), 15u);
    index.add(16, makeLocation(a, 0, 10)); /// a rewrite after a truncation can go to another file
    EXPECT_EQ(index.at(15).file_description, b);
    EXPECT_EQ(index.at(16).file_description, a);

    index.eraseBefore(100);
    EXPECT_TRUE(index.empty());
    index.add(200, makeLocation(a, 0, 10)); /// a fresh range after the index was emptied
    EXPECT_EQ(index.firstIndex(), 200u);
    EXPECT_EQ(index.lastIndex(), 200u);
}

TEST(LogLocationIndex, DifferentialAgainstMap)
{
    for (uint64_t seed = 1; seed <= 50; ++seed)
    {
        std::mt19937_64 rng(seed);
        auto uniform = [&](uint64_t lo, uint64_t hi) { return std::uniform_int_distribution<uint64_t>(lo, hi)(rng); };

        DB::LogLocationIndex index;
        std::map<uint64_t, DB::LogLocation> reference;
        std::vector<DB::ChangelogFileDescriptionPtr> files{std::make_shared<DB::ChangelogFileDescription>()};
        uint64_t next = uniform(1, 1000);
        size_t position = 0;

        for (size_t op = 0; op < 1000; ++op)
        {
            const uint64_t dice = uniform(0, 99);
            const uint64_t lo = reference.empty() ? 0 : (reference.begin()->first > 3 ? reference.begin()->first - 3 : 0);
            const uint64_t hi = reference.empty() ? 0 : reference.rbegin()->first + 3;
            if (dice < 60)
            {
                if (uniform(0, 99) < 5)
                {
                    files.push_back(std::make_shared<DB::ChangelogFileDescription>());
                    position = 0;
                }
                auto loc = makeLocation(files.back(), position, uniform(1, 100));
                position += loc.size_in_file;
                reference.emplace(next, loc);
                index.add(next, loc);
                ++next;
            }
            else if (dice < 75)
            {
                const uint64_t i = uniform(lo, hi);
                index.eraseBefore(i);
                reference.erase(reference.begin(), reference.lower_bound(i));
            }
            else if (dice < 90)
            {
                const uint64_t i = uniform(lo, hi);
                index.eraseAfter(i);
                reference.erase(reference.upper_bound(i), reference.end());
                if (!reference.empty())
                    next = reference.rbegin()->first + 1;
            }
            else if (dice < 95)
            {
                index.clear();
                reference.clear();
                next += uniform(0, 1000);
            }
            else if (!reference.empty())
            {
                /// A rewrite after a truncation: the next entries go to an older file again.
                files.push_back(files[uniform(0, files.size() - 1)]);
                position = uniform(0, 4096);
            }
            ASSERT_NO_FATAL_FAILURE(assertSameAsReference(index, reference)) << "seed " << seed << " op " << op;
        }
    }
}

/// In debug and sanitizer builds a LOGICAL_ERROR exception aborts the process, so this runs in release builds only.
#if !defined(DEBUG_OR_SANITIZER_BUILD)
TEST(LogLocationIndex, RejectsGapsAndRepeats)
{
    DB::LogLocationIndex index;
    auto file = std::make_shared<DB::ChangelogFileDescription>();
    for (uint64_t i = 10; i <= 20; ++i)
        index.add(i, makeLocation(file, i * 100, 10));
    EXPECT_THROW(index.add(22, makeLocation(file, 0, 10)), DB::Exception); /// gap
    EXPECT_THROW(index.add(20, makeLocation(file, 0, 10)), DB::Exception); /// repeat
    EXPECT_THROW(index.add(15, makeLocation(file, 0, 10)), DB::Exception); /// repeat
    EXPECT_THROW(index.add(9, makeLocation(file, 0, 10)), DB::Exception);  /// below the range
    EXPECT_THROW((void)index.at(21), DB::Exception);
    EXPECT_EQ(index.firstIndex(), 10u);
    EXPECT_EQ(index.lastIndex(), 20u);
    EXPECT_EQ(index.at(20).position, 2000u);
}
#endif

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
/// rewriting the failed entry retries the preallocation. Nothing after the failed entry is written
/// or reported durable until then. Previously the append completion thread finalized the writer
/// without holding the writer lock, and the next append dereferenced the destroyed file buffer.
TEST_P(CoordinationTestWithCompression, ChangelogTestAppendAfterPreallocationFailure)
{
#if !defined(OS_LINUX)
    GTEST_SKIP() << "Changelog files are preallocated only on Linux, and the failpoint is evaluated only there.";
#else
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const DB::LogFileSettings log_file_settings{
        .force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 1000, .max_size = 1024 * 1024};

    DB::KeeperLogStore changelog(log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    changelog.init(0, 0);

    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_preallocate_no_space);

    auto entry = getLogEntry("hello world", 77);
    changelog.append(entry);
    EXPECT_FALSE(changelog.flush());
    EXPECT_EQ(changelog.last_durable_index(), 0);

    /// A flush without new entries must not report the failed one either.
    EXPECT_FALSE(changelog.flush());
    EXPECT_EQ(changelog.last_durable_index(), 0);

    const auto log_path = "./logs/changelog_1_1000.bin" + this->extension;
    const auto log_size = fs::file_size(log_path);
    for (size_t i = 0; i < 10; ++i)
    {
        changelog.append(entry);
        EXPECT_FALSE(changelog.flush());
        EXPECT_EQ(changelog.last_durable_index(), 0);
    }
    EXPECT_EQ(fs::file_size(log_path), log_size);

    auto rewritten_entry = getLogEntry("hello world", 78);
    changelog.write_at(1, rewritten_entry);
    EXPECT_TRUE(changelog.flush());
    EXPECT_EQ(changelog.last_durable_index(), 1);

    changelog.append(entry);
    EXPECT_TRUE(changelog.flush());
    EXPECT_EQ(changelog.last_durable_index(), 2);

    DB::KeeperLogStore changelog_reader(log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    changelog_reader.init(0, 0);
    EXPECT_EQ(changelog_reader.start_index(), 1);
    ASSERT_EQ(changelog_reader.next_slot(), 3);
    EXPECT_EQ(changelog_reader.entry_at(1)->get_term(), 78);
    EXPECT_EQ(changelog_reader.entry_at(2)->get_term(), 77);
#endif
}

/// A compaction that covers a failed entry, as after a snapshot install, makes later entries durable again.
TEST_P(CoordinationTestWithCompression, ChangelogTestCompactionPastFailedAppend)
{
#if !defined(OS_LINUX)
    GTEST_SKIP() << "Changelog files are preallocated only on Linux, and the failpoint is evaluated only there.";
#else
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

    changelog.compact(7);
    EXPECT_EQ(changelog.append(entry), 8);
    EXPECT_TRUE(changelog.flush());
    EXPECT_EQ(changelog.last_durable_index(), 8);
#endif
}

TEST_P(CoordinationTestWithCompression, ChangelogTestCompactionKeepsUnwrittenEntriesNotDurable)
{
#if !defined(OS_LINUX)
    GTEST_SKIP() << "Changelog files are preallocated only on Linux, and the failpoint is evaluated only there.";
#else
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

    changelog.append(entry);
    changelog.append(entry);
    /// Also drains the queue, so `compact` does not race with the queued appends.
    EXPECT_FALSE(changelog.flush());

    changelog.compact(2);
    /// Entry 3 was never written.
    EXPECT_FALSE(changelog.flush());
    EXPECT_EQ(changelog.last_durable_index(), 0);

    changelog.write_at(3, entry);
    EXPECT_TRUE(changelog.flush());
    EXPECT_EQ(changelog.last_durable_index(), 3);
#endif
}

/// `discard_all` removes every file, so an earlier failed append must not block the appends of the new log.
TEST_P(CoordinationTestWithCompression, ChangelogTestDiscardAllAfterFailedAppend)
{
#if !defined(OS_LINUX)
    GTEST_SKIP() << "Changelog files are preallocated only on Linux, and the failpoint is evaluated only there.";
#else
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
    changelog.append(entry);
    EXPECT_FALSE(changelog.flush());
    EXPECT_EQ(changelog.last_durable_index(), 0);

    EXPECT_TRUE(changelog.discard_all(5));
    EXPECT_EQ(changelog.append(entry), 6);
    EXPECT_TRUE(changelog.flush());
    EXPECT_EQ(changelog.last_durable_index(), 6);
#endif
}

/// The failed entry is the first one appended to a file continued after a restart, so the file holds entries before it.
TEST_P(CoordinationTestWithCompression, ChangelogTestCompactionAroundFailedAppendInContinuedFile)
{
#if !defined(OS_LINUX)
    GTEST_SKIP() << "Changelog files are preallocated only on Linux, and the failpoint is evaluated only there.";
#else
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const DB::LogFileSettings log_file_settings{
        .force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 1000, .max_size = 1024 * 1024};

    auto entry = getLogEntry("hello world", 77);
    {
        DB::KeeperLogStore changelog(log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.init(0, 0);
        for (size_t i = 0; i < 5; ++i)
            changelog.append(entry);
        EXPECT_TRUE(changelog.flush());
    }

    {
        /// A compaction below the failed entry keeps it unwritten until it is rewritten.
        DB::KeeperLogStore changelog(log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.init(0, 0);
        DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_preallocate_no_space);
        EXPECT_EQ(changelog.append(entry), 6);
        EXPECT_FALSE(changelog.flush());

        changelog.compact(4);
        EXPECT_FALSE(changelog.flush());

        changelog.write_at(6, entry);
        EXPECT_TRUE(changelog.flush());
        EXPECT_EQ(changelog.last_durable_index(), 6);
    }

    {
        /// A compaction at the failed entry covers every record on disk, so the next entry starts a new file.
        DB::KeeperLogStore changelog(log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.init(0, 0);
        DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_preallocate_no_space);
        EXPECT_EQ(changelog.append(entry), 7);
        EXPECT_FALSE(changelog.flush());

        changelog.compact(7);
        auto next_entry = getLogEntry("hello world", 78);
        EXPECT_EQ(changelog.append(next_entry), 8);
        EXPECT_TRUE(changelog.flush());
        EXPECT_EQ(changelog.last_durable_index(), 8);
    }

    EXPECT_TRUE(fs::exists("./logs/changelog_8_1007.bin" + this->extension));

    DB::KeeperLogStore changelog_reader(log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    changelog_reader.init(7, 3);
    EXPECT_EQ(changelog_reader.start_index(), 8);
    ASSERT_EQ(changelog_reader.next_slot(), 9);
    EXPECT_EQ(changelog_reader.entry_at(8)->get_term(), 78);
#endif
}

/// The failed entry is the first one of a file started by rotation, so a compaction up to the entry before it keeps that file.
TEST_P(CoordinationTestWithCompression, ChangelogTestCompactionBeforeFailedAppendInRotatedFile)
{
#if !defined(OS_LINUX)
    GTEST_SKIP() << "Changelog files are preallocated only on Linux, and the failpoint is evaluated only there.";
#else
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const DB::LogFileSettings log_file_settings{
        .force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5, .max_size = 1024 * 1024};

    auto entry = getLogEntry("hello world", 77);
    {
        DB::KeeperLogStore changelog(log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.init(0, 0);
        for (size_t i = 0; i < 5; ++i)
            changelog.append(entry);
        EXPECT_TRUE(changelog.flush());

        DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_preallocate_no_space);
        EXPECT_EQ(changelog.append(entry), 6);
        EXPECT_FALSE(changelog.flush());

        /// Hold the background removals until `compact` has returned.
        DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_removed_from_disk_set);
        changelog.compact(5);
        DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_changelog_removed_from_disk_set);
        DB::FailPointInjection::notifyFailPoint(DB::FailPoints::keeper_changelog_removed_from_disk_set);
        DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_removed_from_disk_set);

        auto rewritten_entry = getLogEntry("hello world", 78);
        changelog.write_at(6, rewritten_entry);
        EXPECT_TRUE(changelog.flush());
        EXPECT_EQ(changelog.last_durable_index(), 6);
    }

    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin" + this->extension));

    DB::KeeperLogStore changelog_reader(log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    changelog_reader.init(5, 0);
    ASSERT_EQ(changelog_reader.next_slot(), 7);
    EXPECT_EQ(changelog_reader.start_index(), 6);
    EXPECT_EQ(changelog_reader.entry_at(6)->get_term(), 78);
#endif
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

TEST_P(CoordinationTestWithCompression, ChangelogTestDiscardAll)
{
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::KeeperLogStore changelog(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.init(0, 0);

    for (size_t i = 0; i < 12; ++i)
    {
        auto entry = getLogEntry("hello world", 1);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);
    EXPECT_TRUE(fs::exists("./logs/changelog_1_5.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_11_15.bin" + this->extension));

    /// The files are removed newest first: pause at the second removal.
    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_removed_from_disk_set);
    bool discarded = false;
    std::thread discarder([&] { discarded = changelog.discard_all(5); });
    DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_changelog_removed_from_disk_set);
    DB::FailPointInjection::notifyFailPoint(DB::FailPoints::keeper_changelog_removed_from_disk_set);
    DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_changelog_removed_from_disk_set);
    assertFileDeleted("./logs/changelog_11_15.bin" + this->extension);
    EXPECT_TRUE(fs::exists("./logs/changelog_1_5.bin" + this->extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin" + this->extension));
    /// What a restart at this point finds on disk.
    ChangelogDirTest crash_logs("./logs_crash");
    fs::copy("./logs", "./logs_crash", fs::copy_options::recursive);
    DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_removed_from_disk_set);
    discarder.join();
    EXPECT_TRUE(discarded);
    EXPECT_EQ(changelog.last_durable_index(), 5);

    {
        auto crash_context = this->makeKeeperContext();
        crash_context->setLogDisk(std::make_shared<DB::DiskLocal>("LogDisk", "./logs_crash"));
        DB::KeeperLogStore crash_reader(
            DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
            DB::FlushSettings(),
            DB::ReadAheadSettings{},
            crash_context);
        crash_reader.init(5, 1000);
        EXPECT_EQ(crash_reader.start_index(), 1);
        EXPECT_EQ(crash_reader.next_slot(), 11);
    }

    /// The next changelog has the path of a removed one.
    EXPECT_EQ(changelog.size(), 0);
    EXPECT_EQ(changelog.start_index(), 6);
    EXPECT_EQ(changelog.next_slot(), 6);

    for (size_t i = 0; i < 2; ++i)
    {
        auto entry = getLogEntry("new term", 2);
        changelog.append(entry);
    }
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    assertFileDeleted("./logs/changelog_1_5.bin" + this->extension);
    assertFileDeleted("./logs/changelog_11_15.bin" + this->extension);
    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin" + this->extension));

    DB::KeeperLogStore changelog_reader(
        DB::LogFileSettings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 5},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog_reader.init(5, 0);

    EXPECT_EQ(changelog_reader.size(), 2);
    EXPECT_EQ(changelog_reader.start_index(), 6);
    EXPECT_EQ(changelog_reader.next_slot(), 8);
    EXPECT_EQ(changelog_reader.entry_at(6)->get_term(), 2);
    EXPECT_EQ(changelog_reader.entry_at(7)->get_term(), 2);

    DB::InMemoryLogStore in_memory_store;
    for (size_t i = 0; i < 3; ++i)
    {
        auto entry = getLogEntry("hello world", 1);
        in_memory_store.append(entry);
    }
    EXPECT_TRUE(in_memory_store.discard_all(1));
    EXPECT_EQ(in_memory_store.start_index(), 2);
    EXPECT_EQ(in_memory_store.next_slot(), 2);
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

namespace
{

/// Counts the files opened for reading.
class ReadCountingDisk : public DB::DiskLocal
{
public:
    ReadCountingDisk(const String & name_, const String & path_)
        : DB::DiskLocal(name_, path_)
    {
    }

    void prepareRead(
        const String & path,
        const DB::ReadSettings & settings,
        std::optional<size_t> read_hint,
        DB::ReadPipeline & pipeline) const override
    {
        ++opened_files;
        DB::DiskLocal::prepareRead(path, settings, read_hint, pipeline);
    }

    mutable std::atomic<size_t> opened_files = 0;
};

/// Files of 5 entries. After a restart only the last entry is in memory, unless the changelogs are compressed.
DB::LogFileSettings getPackLogSettings(bool compress_logs)
{
    return DB::LogFileSettings{
        .force_sync = false,
        .compress_logs = compress_logs,
        .rotate_interval = 5,
        .latest_logs_cache_size_threshold = 1,
    };
}

/// Writes entries 1..count of different sizes, each with its index as the term, and closes the log.
std::vector<LogEntryPtr> writeEntriesToPack(const DB::LogFileSettings & settings, const DB::KeeperContextPtr & keeper_context, size_t count)
{
    DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, keeper_context);
    changelog.init(0, 0);

    std::vector<LogEntryPtr> entries;
    for (size_t i = 1; i <= count; ++i)
    {
        auto entry = getLogEntry(std::string(i, 'x') + std::to_string(i), i);
        /// One entry of another type, because the type is a part of the format.
        if (i == 3)
            entry = nuraft::cs_new<nuraft::log_entry>(i, entry->get_buf_ptr(), nuraft::log_val_type::conf);
        changelog.append(entry);
        entries.push_back(entry);
    }
    EXPECT_TRUE(changelog.flush());
    return entries;
}

/// The format that servers of all versions read: the number of entries, then the size and the bytes of each entry.
nuraft::ptr<nuraft::buffer> getExpectedPack(std::span<const LogEntryPtr> entries)
{
    std::vector<nuraft::ptr<nuraft::buffer>> serialized_entries;
    size_t size = sizeof(int32_t);
    for (const auto & entry : entries)
    {
        serialized_entries.push_back(entry->serialize());
        size += sizeof(int32_t) + serialized_entries.back()->size();
    }

    auto pack = nuraft::buffer::alloc(size);
    pack->put(static_cast<int32_t>(entries.size()));
    for (const auto & serialized_entry : serialized_entries)
    {
        pack->put(static_cast<int32_t>(serialized_entry->size()));
        pack->put(*serialized_entry);
    }
    return pack;
}

std::string_view getPackBytes(const nuraft::buffer & pack)
{
    return {reinterpret_cast<const char *>(pack.data_begin()), pack.size()};
}

/// Calls `change` while `pack` is between its read plan and its read. Throws what `pack` throws.
template <typename Change>
nuraft::ptr<nuraft::buffer> packWithChangeBeforeRead(DB::KeeperLogStore & changelog, uint64_t index, int32_t cnt, Change && change)
{
    const auto disable_fail_point = [] { DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_read_plan_resolved); };

    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_read_plan_resolved);
    std::atomic<bool> finished = false;
    auto pack = std::async(
        std::launch::async,
        [&]
        {
            /// Wakes `waitForPause` if `pack` ends without the fail point.
            SCOPE_EXIT({
                finished = true;
                disable_fail_point();
            });
            return changelog.pack(index, cnt);
        });
    /// Lets `pack` finish if `change` throws: the destructor of the future waits for it.
    SCOPE_EXIT(disable_fail_point());

    DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_changelog_read_plan_resolved);
    EXPECT_FALSE(finished.load()) << "`pack` did not stop between its read plan and its read";
    change();
    disable_fail_point();
    return pack.get();
}

/// `LOGICAL_ERROR` would abort a debug build.
template <typename Pack>
void expectRaftError(Pack && pack)
{
    try
    {
        pack();
        ADD_FAILURE() << "`pack` did not throw";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::RAFT_ERROR) << e.message();
    }
}

}

/// Packs of entries from several files and from memory keep the format and can be applied.
TYPED_TEST(CoordinationChangelogTest, PackRoundTripOverSeveralFiles)
{
    const auto settings = getPackLogSettings(this->enable_compression);

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    auto entries = writeEntriesToPack(settings, this->keeper_context, 23);

    nuraft::ptr<nuraft::buffer> full_pack;
    {
        DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.init(0, 0);

        /// No flush is requested for these two.
        for (size_t i = 24; i <= 25; ++i)
        {
            auto entry = getLogEntry("not_flushed", i);
            changelog.append(entry);
            entries.push_back(entry);
        }

        const std::vector<std::pair<uint64_t, int32_t>> ranges{{1, 1}, {2, 3}, {6, 5}, {4, 13}, {24, 2}, {25, 1}, {1, 25}};
        for (const auto & [index, cnt] : ranges)
        {
            full_pack = changelog.pack(index, cnt);
            const auto expected = getExpectedPack(std::span(entries).subspan(index - 1, cnt));
            EXPECT_EQ(getPackBytes(*full_pack), getPackBytes(*expected)) << "index " << index << ", cnt " << cnt;
        }
    }

    ChangelogDirTest test_applied("./logs1");
    this->setLogDirectory("./logs1");
    DB::KeeperLogStore applied(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    applied.init(0, 0);
    applied.apply_pack(1, *full_pack);
    ASSERT_TRUE(applied.flush());

    EXPECT_EQ(applied.start_index(), 1);
    EXPECT_EQ(applied.next_slot(), 26);
    EXPECT_EQ(getPackBytes(*applied.pack(1, 25)), getPackBytes(*full_pack));
}

/// `pack` opened the file again for each entry that is not in memory.
TYPED_TEST(CoordinationChangelogTest, PackOpensEachFileOnce)
{
    if (this->enable_compression)
        GTEST_SKIP() << "All entries of compressed changelogs are in memory.";

    const auto settings = getPackLogSettings(/*compress_logs=*/false);

    ChangelogDirTest test("./logs");
    auto disk = std::make_shared<ReadCountingDisk>("LogDisk", "./logs");
    this->keeper_context->setLogDisk(disk);
    const auto entries = writeEntriesToPack(settings, this->keeper_context, 20);

    DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    changelog.init(0, 0);

    const size_t opened_before = disk->opened_files;
    const auto pack = changelog.pack(1, 20);
    EXPECT_EQ(disk->opened_files - opened_before, 4) << "20 entries are in 4 files";

    const auto expected = getExpectedPack(entries);
    EXPECT_EQ(getPackBytes(*pack), getPackBytes(*expected));
}

/// An append must not wait until `pack` has read the files.
TYPED_TEST(CoordinationChangelogTest, PackReadsWithoutChangelogLock)
{
    if (this->enable_compression)
        GTEST_SKIP() << "All entries of compressed changelogs are in memory.";

    const auto settings = getPackLogSettings(/*compress_logs=*/false);

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    const auto entries = writeEntriesToPack(settings, this->keeper_context, 10);

    DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    changelog.init(0, 0);

    const auto pack = packWithChangeBeforeRead(
        changelog,
        1,
        10,
        [&]
        {
            auto append = std::async(
                std::launch::async,
                [&]
                {
                    auto entry = getLogEntry("new", 11);
                    changelog.append(entry);
                });
            EXPECT_EQ(append.wait_for(std::chrono::seconds(10)), std::future_status::ready) << "`pack` holds `changelog_lock` while it reads";
            /// If the check failed, `append` needs this to finish.
            DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_read_plan_resolved);
        });

    EXPECT_EQ(changelog.next_slot(), 12);
    const auto expected = getExpectedPack(entries);
    EXPECT_EQ(getPackBytes(*pack), getPackBytes(*expected));
}

/// `write_at` makes a read plan stale: `pack` must not return the old entries, and must not return nullptr.
TYPED_TEST(CoordinationChangelogTest, PackAfterConcurrentTruncation)
{
    if (this->enable_compression)
        GTEST_SKIP() << "All entries of compressed changelogs are in memory.";

    const auto settings = getPackLogSettings(/*compress_logs=*/false);

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    auto entries = writeEntriesToPack(settings, this->keeper_context, 10);

    DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    changelog.init(0, 0);

    /// The range is still in the log, with a new entry 5.
    entries.resize(4);
    entries.push_back(getLogEntry("rewritten", 999));
    const auto pack = packWithChangeBeforeRead(changelog, 1, 5, [&] { changelog.write_at(5, entries.back()); });
    const auto expected = getExpectedPack(entries);
    EXPECT_EQ(getPackBytes(*pack), getPackBytes(*expected));

    /// Only entries 1..3 are left.
    auto last_entry = getLogEntry("rewritten", 1000);
    expectRaftError([&] { packWithChangeBeforeRead(changelog, 1, 5, [&] { changelog.write_at(3, last_entry); }); });
    EXPECT_EQ(changelog.next_slot(), 4);
}

/// Other threads use the payload buffer of an entry in memory, so `pack` must not move its position.
TYPED_TEST(CoordinationChangelogTest, PackKeepsPositionOfEntryInMemory)
{
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    DB::KeeperLogStore changelog(
        getPackLogSettings(this->enable_compression), DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    changelog.init(0, 0);

    std::vector<LogEntryPtr> entries{getLogEntry("hello_world", 1)};
    const auto expected = getExpectedPack(entries);
    changelog.append(entries.front());
    ASSERT_TRUE(changelog.flush());
    ASSERT_EQ(changelog.entry_at(1), entries.front());

    auto & payload = entries.front()->get_buf();
    payload.pos(4);
    EXPECT_EQ(getPackBytes(*changelog.pack(1, 1)), getPackBytes(*expected));
    EXPECT_EQ(payload.pos(), 4);
}

/// Entries that are not in the log give an error that Raft handles, not nullptr and not `LOGICAL_ERROR`.
TYPED_TEST(CoordinationChangelogTest, PackOfMissingEntries)
{
    if (this->enable_compression)
        GTEST_SKIP() << "All entries of compressed changelogs are in memory.";

    const auto settings = getPackLogSettings(/*compress_logs=*/false);

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    const auto entries = writeEntriesToPack(settings, this->keeper_context, 10);

    DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    changelog.init(0, 0);

    /// The file is removed after `pack` made its read plan.
    this->keeper_context->setLastCommitIndex(5);
    expectRaftError(
        [&]
        {
            packWithChangeBeforeRead(
                changelog,
                1,
                5,
                [&]
                {
                    changelog.compact(5);
                    assertFileDeleted("./logs/changelog_1_5.bin");
                });
        });
    ASSERT_EQ(changelog.start_index(), 6);

    /// Below the start, across the start, across the end.
    expectRaftError([&] { changelog.pack(1, 2); });
    expectRaftError([&] { changelog.pack(5, 3); });
    expectRaftError([&] { changelog.pack(8, 5); });

    const auto expected = getExpectedPack(std::span(entries).subspan(5, 5));
    EXPECT_EQ(getPackBytes(*changelog.pack(6, 5)), getPackBytes(*expected));

    /// An empty range has no missing entry.
    const auto expected_empty = getExpectedPack({});
    EXPECT_EQ(getPackBytes(*changelog.pack(7, 0)), getPackBytes(*expected_empty));
    EXPECT_EQ(getPackBytes(*changelog.pack(1, 0)), getPackBytes(*expected_empty));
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
    /// The flush queued by writeAt before the rewrite does not raise the durable index past it.
    for (size_t i = 0; i < 20 && changelog.last_durable_index() == 6; ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    EXPECT_EQ(changelog.last_durable_index(), 6);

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

    /// Startup removes the empty stale successor (see `removeAllLogsAfter`), and the entry goes into a
    /// new changelog in the encoding of the current `compress_logs`.
    EXPECT_FALSE(fs::exists(stale_successor));
    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin" + this->extension));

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

namespace
{

/// A log disk whose detach of a changelog file never removes the source file: the rename is reported
/// unsupported (so `removeExistingLogs` copies into `detached/` through `moveFileBetweenDisks`), and the
/// delete of the original `changelog_*` file always throws. Temporaries (`tmp_*`) and the `detached/`
/// copy are left alone, so the copy itself still succeeds and only the source removal fails.
class DetachFailingDisk : public DB::DiskLocal
{
public:
    using DB::DiskLocal::DiskLocal;

    static bool isLiveChangelog(const String & path)
    {
        const auto name = fs::path(path).filename().string();
        return name.starts_with("changelog_") && !path.contains("detached");
    }

    void moveFile(const String & from_path, const String & to_path) override
    {
        if (isLiveChangelog(from_path))
            throw DB::Exception(DB::ErrorCodes::NOT_IMPLEMENTED, "Injected: rename unsupported for {}", from_path);
        DB::DiskLocal::moveFile(from_path, to_path);
    }

    void removeFile(const String & path) override
    {
        if (isLiveChangelog(path))
            throw DB::Exception(DB::ErrorCodes::NOT_IMPLEMENTED, "Injected: cannot remove source changelog {}", path);
        DB::DiskLocal::removeFile(path);
    }

    void removeFileIfExists(const String & path) override
    {
        if (isLiveChangelog(path))
            throw DB::Exception(DB::ErrorCodes::NOT_IMPLEMENTED, "Injected: cannot remove source changelog {}", path);
        DB::DiskLocal::removeFileIfExists(path);
    }
};

}

/// Regression for issue #133725: when detaching changelogs after a broken tail fails to remove the
/// source file, `removeExistingLogs` must keep the changelog registered and fail, so that new entries
/// are not written over a range a forgotten stale file still covers (which a restart would replay).
///
/// Not parameterized by compression: only the uncompressed read reaches `removeAllLogsAfter` for a
/// broken middle segment; the compressed read stops earlier on a gap check and never attempts the detach.
TEST(CoordinationChangelogDetach, FailedDetachKeepsChangelogRegistered)
{
    static const fs::path log_folder{"./logs"};
    ChangelogDirTest test(log_folder);

    auto settings = std::make_shared<DB::CoordinationSettings>();
    /// Exhaust the move retries immediately, so a failed detach returns at once instead of after the
    /// default 100 retries spaced one second apart.
    (*settings)[DB::CoordinationSetting::disk_move_retries_during_init] = 1;
    (*settings)[DB::CoordinationSetting::disk_move_retries_wait_ms] = 0;
    auto keeper_context = makeKeeperContext(/*use_lsmt_storage=*/false, settings);
    keeper_context->setLocalLogsPreprocessed();
    auto disk = std::make_shared<DetachFailingDisk>("LogDisk", log_folder.generic_string());
    keeper_context->setLogDisk(disk);

    const DB::LogFileSettings log_settings{.force_sync = true, .compress_logs = false, .rotate_interval = 5};
    {
        DB::KeeperLogStore changelog(log_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, keeper_context);
        changelog.init(0, 0);
        for (size_t i = 0; i < 35; ++i)
        {
            auto entry = getLogEntry(std::to_string(i) + "_hello_world", (i + 1) * 10);
            changelog.append(entry);
        }
        changelog.end_of_append_batch(0, 0);
        waitDurableLogs(changelog);
    }

    /// Break the tail of a middle segment so reading stops there and the later segments become
    /// "logs after a broken entry" that removeAllLogsAfter detaches.
    DB::WriteBufferFromFile plain_buf(
        "./logs/changelog_11_15.bin", DB::DBMS_DEFAULT_BUFFER_SIZE, O_APPEND | O_CREAT | O_WRONLY);
    plain_buf.truncate(plain_buf.size() - 30);
    plain_buf.finalize();

    const std::string trailing = "./logs/changelog_16_20.bin";
    ASSERT_TRUE(fs::exists(trailing));

    DB::KeeperLogStore changelog_reader(log_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, keeper_context);

    /// The detach of the trailing segments fails at the source-removal step. Before the fix, init
    /// swallowed that failure and erased the changelog, so it returned leaving the stale file on disk
    /// (a restart would replay it); now init must fail and leave the file registered.
    ASSERT_THROW(changelog_reader.init(0, 0), DB::Exception);
    EXPECT_TRUE(fs::exists(trailing));
}

/// When a changelog with the same name is already in the `detached/{timestamp}` folder, the new copy goes into
/// a numbered subfolder with the file name unchanged. Appending a suffix to the name instead (e.g.
/// `changelog_1_1.bin.zstd.1`) would hide the log index range and the compression method from the readers.
TEST(CoordinationChangelogDetach, DetachCollisionKeepsFileName)
{
    ChangelogDirTest test("./logs");
    auto keeper_context = makeKeeperContext(/*use_lsmt_storage=*/false);
    keeper_context->setLocalLogsPreprocessed();
    keeper_context->setLogDisk(std::make_shared<DB::DiskLocal>("LogDisk", "./logs"));

    const DB::LogFileSettings log_settings{.force_sync = true, .compress_logs = false, .rotate_interval = 20};
    {
        DB::KeeperLogStore changelog(log_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, keeper_context);
        changelog.init(0, 0);
        for (size_t i = 0; i < 35; ++i)
        {
            auto entry = getLogEntry(std::to_string(i) + "_hello_world", (i + 44) * 10);
            changelog.append(entry);
        }
        changelog.end_of_append_batch(0, 0);
        waitDurableLogs(changelog);
    }

    const std::string detached_name = "changelog_21_40.bin";
    const auto read_file = [](const fs::path & path)
    {
        std::ifstream in(path, std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
    };
    const std::string original_content = read_file(fs::path("./logs") / detached_name);
    ASSERT_FALSE(original_content.empty());

    /// Occupy the name in the timestamp folders of the next seconds, so the detach collides whenever it happens.
    const std::string placeholder = "placeholder";
    const auto now = std::time(nullptr);
    for (time_t offset = 0; offset < 60; ++offset)
    {
        const auto timestamp = LocalDateTime{now + offset};
        const auto folder = fs::path("./logs/detached") / fmt::format(
            "{:02}{:02}{:02}T{:02}{:02}{:02}",
            timestamp.year(), timestamp.month(), timestamp.day(),
            timestamp.hour(), timestamp.minute(), timestamp.second());
        fs::create_directories(folder);
        std::ofstream(folder / detached_name, std::ios::binary) << placeholder;
    }

    DB::WriteBufferFromFile plain_buf("./logs/changelog_1_20.bin", DB::DBMS_DEFAULT_BUFFER_SIZE, O_APPEND | O_CREAT | O_WRONLY);
    plain_buf.truncate(plain_buf.size() - 30);
    plain_buf.finalize();

    DB::KeeperLogStore changelog_reader(log_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, keeper_context);
    changelog_reader.init(0, 0);
    EXPECT_EQ(changelog_reader.size(), 19);
    EXPECT_FALSE(fs::exists(fs::path("./logs") / detached_name));

    size_t copies = 0;
    size_t placeholders = 0;
    for (const auto & entry : fs::recursive_directory_iterator("./logs/detached"))
    {
        if (!entry.is_regular_file())
            continue;
        /// Every file keeps the original name, no suffix is appended.
        EXPECT_EQ(entry.path().filename().string(), detached_name);
        const auto content = read_file(entry.path());
        if (content == placeholder)
            ++placeholders;
        else
        {
            EXPECT_EQ(content, original_content);
            EXPECT_EQ(entry.path().parent_path().filename().string(), "1");
            ++copies;
        }
    }
    EXPECT_EQ(copies, 1);
    EXPECT_EQ(placeholders, 60);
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

TYPED_TEST(CoordinationChangelogTest, WriteAtKeepsFileEncodingAfterCompressionToggle)
{
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const std::string old_extension = this->extension;
    const std::string new_extension = this->enable_compression ? "" : ".zstd";

    const auto append_range = [](DB::KeeperLogStore & store, uint64_t from, uint64_t to, std::optional<uint64_t> term)
    {
        for (uint64_t i = from; i <= to; ++i)
        {
            auto entry = getLogEntry("value_" + std::to_string(i), term.value_or(i));
            store.append(entry);
        }
        store.end_of_append_batch(0, 0);
        waitDurableLogs(store);
    };

    DB::LogFileSettings settings{.force_sync = true, .compress_logs = this->enable_compression, .rotate_interval = 10};
    {
        DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.init(0, 0);
        append_range(changelog, 1, 35, std::nullopt); /// term == index; files 1_10, 11_20, 21_30, 31_40
    }

    settings.compress_logs = !this->enable_compression;
    {
        DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.init(0, 0);
        EXPECT_EQ(changelog.next_slot(), 36);

        /// A conflicting tail from a new leader overwrites index 25, stored in a file written before the toggle.
        auto rewritten = getLogEntry("rewritten_25", 1000);
        changelog.write_at(25, rewritten);
        changelog.end_of_append_batch(0, 0);
        waitDurableLogs(changelog);

        /// 26..30 stay in the reopened file, 31 starts a new file in the new encoding.
        append_range(changelog, 26, 32, 1000);
        changelog.flush();
    }

    EXPECT_TRUE(fs::exists("./logs/changelog_21_30.bin" + old_extension));
    EXPECT_TRUE(fs::exists("./logs/changelog_31_40.bin" + new_extension));

    DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    changelog.init(0, 0);
    EXPECT_EQ(changelog.next_slot(), 33);
    for (uint64_t i = 21; i <= 32; ++i)
    {
        auto entry = changelog.entry_at(i);
        ASSERT_NE(entry, nullptr) << "index " << i;
        EXPECT_EQ(entry->get_term(), i < 25 ? i : 1000) << "index " << i;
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

/// Like ChangelogTestBrokenWriteAt, but with one more restart between the broken tail and the write_at.
/// After that restart the broken file is no longer the last one. It runs with the serial startup read
/// (`startup_read_max_streams = 1`) and with the parallel one (4 streams, and two files in scope after the first restart).
TEST_P(CoordinationTestWithCompression, ChangelogTestBrokenWriteAtAfterRestart)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Body always writes with compress_logs=false";

    for (const uint64_t streams : {1, 4})
    {
        SCOPED_TRACE("startup_read_max_streams=" + std::to_string(streams));

        ChangelogDirTest test("./logs");
        this->setLogDirectory("./logs");

        const DB::LogFileSettings settings{
            .force_sync = true, .compress_logs = false, .rotate_interval = 5, .startup_read_max_streams = streams};

        /// The parallel driver is the only one that counts these entries. Two files are in scope after the first restart.
        const auto parallel_entries_before = ProfileEvents::global_counters[ProfileEvents::KeeperChangelogStartupReadEntries];
        const auto expect_driver = [&](bool two_files_in_scope)
        {
            const bool parallel_was_used
                = ProfileEvents::global_counters[ProfileEvents::KeeperChangelogStartupReadEntries] > parallel_entries_before;
            EXPECT_EQ(parallel_was_used, streams > 1 && two_files_in_scope);
        };

        /// 1. Entries 1-3 in changelog_1_5.bin.
        {
            DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            changelog.init(0, 0);
            for (size_t i = 1; i <= 3; ++i)
            {
                auto entry = getLogEntry(std::to_string(i) + "_hello_world", i * 10);
                changelog.append(entry);
            }
            changelog.end_of_append_batch(0, 0);
            waitDurableLogs(changelog);
        }
        ASSERT_TRUE(fs::exists("./logs/changelog_1_5.bin"));

        /// 2. A torn tail after entry 3: 20 bytes, which is shorter than a record header (37 bytes), with the version byte 0.
        /// The reader fails with `CANNOT_READ_ALL_DATA` on it, before it looks at any field, and this is a read error of the
        /// file. A full header with a version byte that is not known (for example 171) would fail the start with
        /// `UNKNOWN_FORMAT_VERSION` instead, and the test would never reach the code under test.
        {
            DB::WriteBufferFromFile plain_buf(
                "./logs/changelog_1_5.bin", DB::DBMS_DEFAULT_BUFFER_SIZE, O_APPEND | O_CREAT | O_WRONLY);
            std::string garbage = std::string(8, '\x11') + std::string(1, '\0') + std::string(11, '\x22');
            plain_buf.write(garbage.data(), garbage.size());
            plain_buf.finalize();
        }

        /// 3. Restart 1: changelog_1_5.bin is the last file and broken at end, so entries 4-6 go to a new file.
        {
            DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            changelog.init(0, 0);
            EXPECT_EQ(changelog.size(), 3);
            expect_driver(/*two_files_in_scope=*/false);
            for (size_t i = 4; i <= 6; ++i)
            {
                auto entry = getLogEntry(std::to_string(i) + "_hello_world", i * 10);
                changelog.append(entry);
            }
            changelog.end_of_append_batch(0, 0);
            waitDurableLogs(changelog);
        }
        ASSERT_TRUE(fs::exists("./logs/changelog_4_8.bin"));

        /// 4. Restart 2: changelog_1_5.bin is not the last file now. Overwrite from index 2 (a Raft log conflict).
        {
            DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            changelog.init(0, 0);
            expect_driver(/*two_files_in_scope=*/true);
            EXPECT_EQ(changelog.size(), 6);
            auto rewritten_entry = getLogEntry("2_rewritten", 777);
            changelog.write_at(2, rewritten_entry);
            changelog.end_of_append_batch(0, 0);
            waitDurableLogs(changelog);
            EXPECT_EQ(changelog.size(), 2);
            EXPECT_EQ(changelog.last_entry()->get_term(), 777);
        }

        /// 5. Restart 3: the durable entry 2 with term 777 must be read back.
        {
            DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            changelog.init(0, 0);
            EXPECT_EQ(changelog.size(), 2);
            EXPECT_EQ(changelog.last_entry()->get_term(), 777);
            EXPECT_EQ(changelog.entry_at(2)->get_term(), 777);
        }
    }
}

/// A `write_at` at the first index of a file that is broken at its end rewrites that file from empty (`writeAt` removes it, and
/// `rotate` makes a new file and a new description for the same start index): the file is not broken any more.
TEST_P(CoordinationTestWithCompression, ChangelogTestBrokenWriteAtFileStart)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Body always writes with compress_logs=false";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const DB::LogFileSettings settings{.force_sync = true, .compress_logs = false, .rotate_interval = 5};

    const auto append_entries = [&](DB::KeeperLogStore & changelog, size_t first, size_t last, size_t term_base)
    {
        for (size_t i = first; i <= last; ++i)
        {
            auto entry = getLogEntry(std::to_string(i) + "_hello_world", term_base + i);
            changelog.append(entry);
        }
        changelog.end_of_append_batch(0, 0);
        waitDurableLogs(changelog);
    };

    /// Entries 1-3 and a torn tail in changelog_1_5.bin; after a restart the entries 4-6 are in changelog_4_8.bin.
    {
        DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.init(0, 0);
        append_entries(changelog, 1, 3, 0);
    }
    {
        DB::WriteBufferFromFile plain_buf("./logs/changelog_1_5.bin", DB::DBMS_DEFAULT_BUFFER_SIZE, O_APPEND | O_CREAT | O_WRONLY);
        std::string garbage = std::string(8, '\x11') + std::string(1, '\0') + std::string(11, '\x22');
        plain_buf.write(garbage.data(), garbage.size());
        plain_buf.finalize();
    }
    {
        DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.init(0, 0);
        append_entries(changelog, 4, 6, 0);
    }
    ASSERT_TRUE(fs::exists("./logs/changelog_4_8.bin"));

    /// The file starts at index 1 and is broken, and it is not the last one: write_at at index 1 rewrites it.
    {
        DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.init(0, 0);
        EXPECT_EQ(changelog.size(), 6);

        const auto broken_before = [&]
        {
            for (const auto & status : changelog.getChangelogsStatus())
                if (fs::path(status.path).filename() == "changelog_1_5.bin")
                    return status.is_broken;
            return false;
        }();
        EXPECT_TRUE(broken_before);

        auto rewritten_entry = getLogEntry("1_rewritten", 1001);
        changelog.write_at(1, rewritten_entry);
        changelog.end_of_append_batch(0, 0);
        waitDurableLogs(changelog);
        append_entries(changelog, 2, 3, 1000);
        EXPECT_EQ(changelog.size(), 3);

        bool found = false;
        for (const auto & status : changelog.getChangelogsStatus())
        {
            if (fs::path(status.path).filename() != "changelog_1_5.bin")
                continue;
            found = true;
            EXPECT_TRUE(status.active);
            EXPECT_FALSE(status.is_broken);
        }
        EXPECT_TRUE(found);
    }

    DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    changelog.init(0, 0);
    EXPECT_EQ(changelog.size(), 3);
    EXPECT_EQ(changelog.entry_at(1)->get_term(), 1001);
    EXPECT_EQ(changelog.entry_at(3)->get_term(), 1003);
}

/// A `write_at` at the first index of a broken file that was moved to the log disk, when the latest log disk is another
/// one: the old file is removed, and the rewrite goes into a new file on the latest log disk.
TEST_P(CoordinationTestWithCompression, ChangelogTestBrokenWriteAtFileStartOnOtherDisk)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Body always writes with compress_logs=false";

    ChangelogDirTest test("./logs");
    ChangelogDirTest test_latest("./logs_latest");
    this->setLogDirectory("./logs");
    this->keeper_context->setLatestLogDisk(std::make_shared<DB::DiskLocal>("LatestLogDisk", "./logs_latest"));

    const DB::LogFileSettings settings{.force_sync = true, .compress_logs = false, .rotate_interval = 5};

    const auto append_entries = [&](DB::KeeperLogStore & changelog, size_t first, size_t last, size_t term_base)
    {
        for (size_t i = first; i <= last; ++i)
        {
            auto entry = getLogEntry(std::to_string(i) + "_hello_world", term_base + i);
            changelog.append(entry);
        }
        changelog.end_of_append_batch(0, 0);
        waitDurableLogs(changelog);
    };

    /// Entries 1-3 and a torn tail in changelog_1_5.bin. The next start moves it to the log disk, and entries 4-6 go to
    /// changelog_4_8.bin on the latest log disk.
    {
        DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.init(0, 0);
        append_entries(changelog, 1, 3, 0);
    }
    {
        DB::WriteBufferFromFile plain_buf("./logs_latest/changelog_1_5.bin", DB::DBMS_DEFAULT_BUFFER_SIZE, O_APPEND | O_CREAT | O_WRONLY);
        std::string garbage = std::string(8, '\x11') + std::string(1, '\0') + std::string(11, '\x22');
        plain_buf.write(garbage.data(), garbage.size());
        plain_buf.finalize();
    }
    {
        DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.init(0, 0);
        append_entries(changelog, 4, 6, 0);
    }
    ASSERT_TRUE(fs::exists("./logs/changelog_1_5.bin"));
    ASSERT_TRUE(fs::exists("./logs_latest/changelog_4_8.bin"));

    {
        DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        changelog.init(0, 0);
        EXPECT_EQ(changelog.size(), 6);

        auto rewritten_entry = getLogEntry("1_rewritten", 1001);
        changelog.write_at(1, rewritten_entry);
        changelog.end_of_append_batch(0, 0);
        waitDurableLogs(changelog);
        append_entries(changelog, 2, 3, 1000);
        EXPECT_EQ(changelog.size(), 3);

        EXPECT_FALSE(fs::exists("./logs/changelog_1_5.bin"));
        EXPECT_TRUE(fs::exists("./logs_latest/changelog_1_5.bin"));
    }

    DB::KeeperLogStore changelog(settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    changelog.init(0, 0);
    EXPECT_EQ(changelog.size(), 3);
    EXPECT_EQ(changelog.entry_at(1)->get_term(), 1001);
    EXPECT_EQ(changelog.entry_at(3)->get_term(), 1003);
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

// Entries appended to a changelog continued after a restart must be read back from their own position
// once evicted from the cache, also on a disk whose write buffer has no file descriptor.
TYPED_TEST(CoordinationChangelogTest, EvictedEntriesOfContinuedChangelogOnObjectStorage)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Compressed logs not supported in the read by position";

    ChangelogDirTest metadata_dir("./logs_metadata");
    ChangelogDirTest objects_dir("./logs_objects");
    this->keeper_context->setLogDisk(createLocalObjectStorageDisk("./logs_metadata", "./logs_objects").first);

    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 10,
        .latest_logs_cache_size_threshold = 1,
    };

    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t i = 1; i <= 5; ++i)
            writer.appendEntry(i, getLogEntry("entry", i));
        writer.flush();
    }

    /// Continues changelog_1_10.bin in append mode, index 11 rotates it.
    DB::Changelog changelog(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    changelog.readChangelogAndInitWriter(0, 0);
    for (uint64_t i = 6; i <= 11; ++i)
        changelog.appendEntry(i, getLogEntry("entry", i));
    changelog.flush();
    /// Applies the locations written by the first flush, which evicts 6..10 from the cache.
    changelog.flush();

    const uint64_t reads_before = ProfileEvents::global_counters[ProfileEvents::KeeperLogsEntryReadFromFile];
    for (uint64_t i = 6; i <= 10; ++i)
    {
        auto entry = changelog.entryAt(i);
        ASSERT_NE(entry, nullptr);
        EXPECT_EQ(entry->get_term(), i) << "Wrong entry read at index " << i;
    }
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::KeeperLogsEntryReadFromFile] - reads_before, 5u);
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

/// A compaction past every folded location empties the location index and drops the pending locations below
/// the new start. The next refreshCache must start a fresh dense range there.
TEST(LogEntryStorageLocations, CompactionPastFoldedLocationsStartsFreshRange)
{
    DB::LogEntryStorage storage(
        DB::LogFileSettings{.latest_logs_cache_size_threshold = 1}, DB::ReadAheadSettings{}, makeKeeperContext(/*use_lsmt_storage=*/false));
    auto file = std::make_shared<DB::ChangelogFileDescription>();
    const auto locations = [&](uint64_t from, uint64_t to)
    {
        std::vector<DB::LogEntryStorage::IndexWithLogLocation> result;
        for (uint64_t i = from; i <= to; ++i)
            result.emplace_back(i, DB::LogLocation{.file_description = file, .position = i * 100, .size_in_file = 100});
        return result;
    };

    storage.addLogLocations(locations(1, 30));
    storage.refreshCache();
    storage.cleanUpTo(13);
    EXPECT_EQ(storage.getFirstIndex(), 13u);
    EXPECT_EQ(storage.size(), 18u);

    /// Published by the writer, not folded yet.
    storage.addLogLocations(locations(31, 40));
    storage.cleanUpTo(34);
    EXPECT_TRUE(storage.empty());
    EXPECT_FALSE(storage.contains(30));

    storage.refreshCache();
    EXPECT_EQ(storage.getFirstIndex(), 34u);
    EXPECT_EQ(storage.size(), 7u);
    EXPECT_FALSE(storage.contains(33));
    for (uint64_t i = 34; i <= 40; ++i)
        EXPECT_TRUE(storage.contains(i)) << i;
    storage.checkValidRunsConsistency();

    storage.addLogLocations(locations(41, 45));
    storage.refreshCache();
    EXPECT_EQ(storage.getFirstIndex(), 34u);
    EXPECT_EQ(storage.size(), 12u);
    storage.checkValidRunsConsistency();
}

TYPED_TEST(CoordinationChangelogTest, CompactionCountsProfileEvents)
{
    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    DB::Changelog changelog(
        this->log,
        DB::LogFileSettings{.force_sync = false, .compress_logs = this->enable_compression, .rotate_interval = 5},
        DB::FlushSettings(),
        DB::ReadAheadSettings{},
        this->keeper_context);
    changelog.readChangelogAndInitWriter(0, 0);
    for (uint64_t i = 1; i <= 12; ++i)
        changelog.appendEntry(i, getLogEntry("c_" + std::to_string(i), i));
    changelog.flush();

    const UInt64 before = ProfileEvents::global_counters[ProfileEvents::KeeperChangelogCompactions];
    this->keeper_context->setLastCommitIndex(6);
    changelog.compact(6);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::KeeperChangelogCompactions] - before, 1u);
    EXPECT_EQ(changelog.getStartIndex(), 7u);
}

/// A truncation inside an older file drops the locations of the later files and clears their valid runs;
/// the rewritten entries must then be read back from their new positions.
TYPED_TEST(CoordinationChangelogTest, TruncateAcrossFilesKeepsLocationsConsistent)
{
    if (this->enable_compression)
        GTEST_SKIP() << "Log locations are recorded only for uncompressed changelogs.";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    const DB::LogFileSettings settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 5,
        .latest_logs_cache_size_threshold = 1,
    };
    DB::Changelog changelog(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    changelog.readChangelogAndInitWriter(0, 0);

    for (uint64_t i = 1; i <= 23; ++i)
        changelog.appendEntry(i, getLogEntry("old_" + std::to_string(i), i));
    changelog.flush();
    changelog.flush(); /// the second flush folds the published locations into the index
    changelog.checkValidRunsConsistencyForTests();

    /// Truncate inside the second file (changelog_6_10): cleanAfter(7) drops the locations of 8..23 in four files.
    changelog.writeAt(8, getLogEntry("new_8", 1008));
    for (uint64_t i = 9; i <= 15; ++i)
        changelog.appendEntry(i, getLogEntry("new_" + std::to_string(i), 1000 + i));
    changelog.flush();
    changelog.flush();
    changelog.checkValidRunsConsistencyForTests();

    assertFileDeleted("./logs/changelog_16_20.bin" + this->extension);
    assertFileDeleted("./logs/changelog_21_25.bin" + this->extension);
    EXPECT_EQ(changelog.getStartIndex(), 1u);
    EXPECT_EQ(changelog.getNextEntryIndex(), 16u);
    for (uint64_t i = 1; i <= 7; ++i)
    {
        auto entry = changelog.entryAt(i);
        ASSERT_NE(entry, nullptr) << i;
        EXPECT_EQ(entry->get_term(), i) << i;
    }
    for (uint64_t i = 8; i <= 15; ++i)
    {
        auto entry = changelog.entryAt(i);
        ASSERT_NE(entry, nullptr) << i;
        EXPECT_EQ(entry->get_term(), 1000 + i) << i;
    }
}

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
        auto peer_batch = changelog.log_entries_ext(1, 6, /*batch_size_hint_in_bytes=*/0, next_peer_id);
        ++next_peer_id;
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

TYPED_TEST(CoordinationChangelogTest, StartupRecoveryKeepsAllCandidatesWithInvalidMarkers)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the recovery matrix is independent of compression";

    /// Every copy of a range has an invalid marker, so none of them is known to be complete. Startup keeps all of
    /// them, whatever the order in which it visits them, instead of removing all but the last visited one.
    for (const bool malformed_on_latest : {false, true})
    {
        SCOPED_TRACE(std::string("malformed_on_latest=") + (malformed_on_latest ? "true" : "false"));
        const std::string suffix = malformed_on_latest ? "latest" : "regular";
        ChangelogDirTest regular("./logs_all_invalid_markers_regular_" + suffix);
        ChangelogDirTest latest("./logs_all_invalid_markers_latest_" + suffix);
        DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
        DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
        const DB::LogFileSettings settings{
            .force_sync = false,
            .compress_logs = false,
            .rotate_interval = 10,
            .startup_read_max_streams = 4,
        };
        this->keeper_context->setLogDisk(regular_disk);
        this->keeper_context->setLatestLogDisk(regular_disk);
        {
            DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
            writer.readChangelogAndInitWriter(0, 0);
            writer.appendEntry(1, getLogEntry("one", 1));
            writer.flush();
        }

        constexpr std::string_view path = "changelog_1_10.bin";
        regular_disk->copyFile(String(path), *latest_disk, String(path), {});

        auto digest = DB::computeKeeperFileDigest(regular_disk, String(path));
        ++digest.size;
        const String mismatched_marker = DB::serializeKeeperMoveMarker(digest);
        const String malformed_marker = "malformed";
        const auto write_marker = [&](const DB::DiskPtr & disk, const String & contents)
        {
            auto marker = disk->writeFile("tmp_" + String(path));
            marker->write(contents.data(), contents.size());
            marker->finalize();
        };
        write_marker(latest_disk, malformed_on_latest ? malformed_marker : mismatched_marker);
        write_marker(regular_disk, malformed_on_latest ? mismatched_marker : malformed_marker);

        this->keeper_context->setLatestLogDisk(latest_disk);
        DB::Changelog recovered(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        EXPECT_TRUE(regular_disk->existsFile(String(path)));
        EXPECT_TRUE(latest_disk->existsFile(String(path)));
        EXPECT_FALSE(regular_disk->existsFile("tmp_" + String(path)));
        EXPECT_FALSE(latest_disk->existsFile("tmp_" + String(path)));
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

    /// Moving the active log onto the retained copy archives the copy first. The move then writes a marker, and a
    /// destination that the marker matches is at its path, but the marker cannot be synchronized, so the writer
    /// continues on the source and the destination must be removed: otherwise restart would select it and lose
    /// the entries appended to the source.
    failing_latest_disk->destination_source_disk = regular_disk;
    this->keeper_context->setLatestLogDisk(failing_latest_disk);
    {
        DB::Changelog recovered(
            this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(failing_latest_disk->failed_marker_syncs.load(), 1);
        EXPECT_EQ(failing_latest_disk->destination_source_disk, nullptr);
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
    Poco::AutoPtr<Poco::Util::MapConfiguration> config_ptr(new Poco::Util::MapConfiguration);
    auto metadata_storage = std::make_shared<DB::MetadataStorageFromDisk>(
        std::make_shared<DB::DiskLocal>("ObjectStorageLogMetaDisk", meta_path),
        "",
        obj_storage->createKeyGenerator(),
        *config_ptr,
        /*config_prefix=*/"");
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

// Zero tail: zero bytes after the last record of a changelog file are the clean end of the file. A crash in a prefilled file
// (see `ChangelogPrefiller`) leaves them. The startup read cuts them off.

namespace
{

/// A record header on disk: checksum 8, version 1, index 8, term 8, value type 4 and blob size 8 bytes.
constexpr size_t ZERO_TAIL_TEST_HEADER_BYTES = 37;

UInt64 profileEventValue(ProfileEvents::Event event)
{
    return ProfileEvents::global_counters[event];
}

void appendBytes(const std::string & path, const std::string & bytes)
{
    DB::WriteBufferFromFile file(path, DB::DBMS_DEFAULT_BUFFER_SIZE, O_APPEND | O_CREAT | O_WRONLY);
    file.write(bytes.data(), bytes.size());
    file.finalize();
}

/// Appends `size` zero bytes to the end of the file.
void appendZeroBytes(const std::string & path, size_t size)
{
    appendBytes(path, std::string(size, '\0'));
}

/// Overwrites `size` bytes of the file at `offset` with zeros. The size of the file does not change.
void overwriteWithZeroBytes(const std::string & path, size_t offset, size_t size)
{
    const int fd = ::open(path.c_str(), O_WRONLY | O_CLOEXEC);
    ASSERT_NE(fd, -1) << path;
    const std::string zeros(size, '\0');
    EXPECT_EQ(::pwrite(fd, zeros.data(), zeros.size(), static_cast<off_t>(offset)), static_cast<ssize_t>(size));
    EXPECT_EQ(::close(fd), 0);
}

std::string readFirstBytes(const std::string & path, size_t size)
{
    std::ifstream file(path, std::ios::binary);
    std::string bytes(size, '\0');
    file.read(bytes.data(), static_cast<std::streamsize>(size));
    EXPECT_EQ(static_cast<size_t>(file.gcount()), size) << path;
    return bytes;
}

/// Opens a `Changelog` on the log disk of the context and reads it. The context must point to the log directory.
std::unique_ptr<DB::Changelog> openZeroTailChangelog(
    const LoggerPtr & log, const DB::KeeperContextPtr & context, const DB::LogFileSettings & settings, bool force_serial)
{
    auto changelog = std::make_unique<DB::Changelog>(log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, context);
    changelog->setForceSerialStartupReadForTesting(force_serial);
    changelog->readChangelogAndInitWriter(0, 0);
    return changelog;
}

/// Appends the entries [first, last] with `appendEntry`, and waits until they are durable. Entry `i` has the term `i * 10`.
void appendZeroTailEntries(DB::Changelog & changelog, uint64_t first, uint64_t last)
{
    ASSERT_EQ(changelog.getNextEntryIndex(), first);
    for (uint64_t i = first; i <= last; ++i)
        changelog.appendEntry(i, getLogEntry("entry_" + std::to_string(i), i * 10));
    ASSERT_TRUE(changelog.flush());
}

/// Writes the entries [first, last] with a new `Changelog` and closes it.
void writeZeroTailEntries(
    const LoggerPtr & log, const DB::KeeperContextPtr & context, const DB::LogFileSettings & settings, uint64_t first, uint64_t last)
{
    auto changelog = openZeroTailChangelog(log, context, settings, /*force_serial=*/true);
    appendZeroTailEntries(*changelog, first, last);
}

/// The changelog has exactly the entries [1, count] written by `appendZeroTailEntries`.
void expectZeroTailEntries(const DB::Changelog & changelog, uint64_t count)
{
    ASSERT_EQ(changelog.size(), count);
    for (uint64_t i = 1; i <= count; ++i)
    {
        const auto entry = changelog.entryAt(i);
        ASSERT_NE(entry, nullptr) << "index " << i;
        EXPECT_EQ(entry->get_term(), i * 10) << "index " << i;
    }
}

/// The status of the changelog file with this name in `system.keeper_changelogs`.
std::optional<DB::KeeperChangelogStatus> changelogStatus(const DB::Changelog & changelog, const std::string & file_name)
{
    for (const auto & status : changelog.getChangelogsStatus())
        if (fs::path(status.path).filename() == file_name)
            return status;
    return std::nullopt;
}

DB::LogFileSettings zeroTailSettings(uint64_t rotate_interval, bool compress_logs = false)
{
    return DB::LogFileSettings{
        .force_sync = true, .compress_logs = compress_logs, .rotate_interval = rotate_interval, .startup_read_max_streams = 4};
}

std::string serialOrParallelTrace(bool force_serial)
{
    return force_serial ? "serial startup read" : "parallel startup read";
}

}

/// A real record never has an all-zero header: the checksum of that header is not 0, so zeros cannot pass the
/// checksum check, and a Raft index is never 0.
TEST(ChangelogZeroRecord, ZeroRecordChecksumIsNotZero)
{
    DB::ChangelogRecord record;
    record.header.version = DB::ChangelogVersion::V0;
    record.header.index = 0;
    record.header.term = 0;
    record.header.value_type = 0;
    record.header.blob_size = 0;
    record.blob = nullptr;

    EXPECT_NE(DB::computeRecordChecksum(record), 0u);
}

TYPED_TEST(CoordinationChangelogTest, ZeroTailIsCleanEnd)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    for (const bool force_serial : {true, false})
    {
        SCOPED_TRACE(serialOrParallelTrace(force_serial));

        ChangelogDirTest test("./logs");
        this->setLogDirectory("./logs");
        const auto settings = zeroTailSettings(/*rotate_interval=*/5);

        /// changelog_1_5.bin has entries 1-5, changelog_6_10.bin has entries 6-7
        writeZeroTailEntries(this->log, this->keeper_context, settings, 1, 7);
        const std::string last_file = "./logs/changelog_6_10.bin";
        ASSERT_TRUE(fs::exists(last_file));
        const auto data_size = fs::file_size(last_file);

        appendZeroBytes(last_file, 1024 * 1024 + 123);
        ASSERT_EQ(fs::file_size(last_file), data_size + 1024 * 1024 + 123);

        const auto truncations_before = profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations);
        {
            auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, force_serial);
            expectZeroTailEntries(*changelog, 7);

            const auto status = changelogStatus(*changelog, "changelog_6_10.bin");
            ASSERT_TRUE(status.has_value());
            EXPECT_FALSE(status->is_broken);
            EXPECT_TRUE(status->active);

            EXPECT_EQ(fs::file_size(last_file), data_size);
            EXPECT_EQ(profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations), truncations_before + 1);

            /// The writer continues in the same file: nothing is lost behind the zeros that were there.
            appendZeroTailEntries(*changelog, 8, 9);
            EXPECT_FALSE(fs::exists("./logs/changelog_8_12.bin"));
        }

        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, force_serial);
        expectZeroTailEntries(*changelog, 9);
        EXPECT_EQ(profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations), truncations_before + 1);
    }
}

/// 1-36 bytes before the end of the file that are all zero are a zero tail too, and so are exactly 37 and 38 bytes.
TYPED_TEST(CoordinationChangelogTest, ZeroTailShort)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    for (const size_t zero_bytes : {1, 20, 36, 37, 38})
    {
        SCOPED_TRACE("zero_bytes=" + std::to_string(zero_bytes));

        ChangelogDirTest test("./logs");
        this->setLogDirectory("./logs");
        const auto settings = zeroTailSettings(/*rotate_interval=*/10);

        writeZeroTailEntries(this->log, this->keeper_context, settings, 1, 7);
        const std::string file = "./logs/changelog_1_10.bin";
        const auto data_size = fs::file_size(file);
        appendZeroBytes(file, zero_bytes);

        const auto truncations_before = profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations);
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
        expectZeroTailEntries(*changelog, 7);

        const auto status = changelogStatus(*changelog, "changelog_1_10.bin");
        ASSERT_TRUE(status.has_value());
        EXPECT_FALSE(status->is_broken);
        EXPECT_EQ(fs::file_size(file), data_size);
        EXPECT_EQ(profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations), truncations_before + 1);
    }
}

/// A file that is not the last one is cut as well, and a `Changelog::writeAt` into it appends right after its records.
TYPED_TEST(CoordinationChangelogTest, ZeroTailInNonLastFile)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    for (const bool force_serial : {true, false})
    {
        SCOPED_TRACE(serialOrParallelTrace(force_serial));

        ChangelogDirTest test("./logs");
        this->setLogDirectory("./logs");
        const auto settings = zeroTailSettings(/*rotate_interval=*/5);

        /// changelog_1_5.bin, changelog_6_10.bin, changelog_11_15.bin
        writeZeroTailEntries(this->log, this->keeper_context, settings, 1, 12);
        const std::string first_file = "./logs/changelog_1_5.bin";
        const auto data_size = fs::file_size(first_file);
        appendZeroBytes(first_file, 1024 * 1024);

        const auto truncations_before = profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations);
        {
            auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, force_serial);
            expectZeroTailEntries(*changelog, 12);
            EXPECT_EQ(fs::file_size(first_file), data_size);
            EXPECT_EQ(profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations), truncations_before + 1);

            const auto status = changelogStatus(*changelog, "changelog_1_5.bin");
            ASSERT_TRUE(status.has_value());
            EXPECT_FALSE(status->is_broken);

            /// Overwrite from index 3: the new entry goes into changelog_1_5.bin, after its last record (entry 5). The old
            /// entries 3-5 stay in the file, and are superseded by the new one.
            changelog->writeAt(3, getLogEntry("entry_3_rewritten", 31));
            ASSERT_TRUE(changelog->flush());
            EXPECT_EQ(changelog->size(), 3);
        }

        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, force_serial);
        ASSERT_EQ(changelog->size(), 3);
        EXPECT_EQ(changelog->entryAt(1)->get_term(), 10);
        EXPECT_EQ(changelog->entryAt(2)->get_term(), 20);
        EXPECT_EQ(changelog->entryAt(3)->get_term(), 31);
    }
}

/// An all-zero header followed by non-zero data is a hole where a record was written, not the end of the file.
/// It is a read error, as on master: the file is broken at its end, and it is not truncated.
TYPED_TEST(CoordinationChangelogTest, ZeroHoleIsNotCleanEnd)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    for (const bool force_serial : {true, false})
    {
        SCOPED_TRACE(serialOrParallelTrace(force_serial));

        ChangelogDirTest test("./logs");
        this->setLogDirectory("./logs");
        const auto settings = zeroTailSettings(/*rotate_interval=*/5);

        /// changelog_1_5.bin has entries 1-5, changelog_6_10.bin has entries 6-7
        writeZeroTailEntries(this->log, this->keeper_context, settings, 1, 7);
        const std::string last_file = "./logs/changelog_6_10.bin";
        const auto data_size = fs::file_size(last_file);

        /// All records have the same size. Zero the header of entry 7, its blob stays.
        ASSERT_EQ(data_size % 2, 0u);
        overwriteWithZeroBytes(last_file, data_size / 2, ZERO_TAIL_TEST_HEADER_BYTES);

        const auto truncations_before = profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations);
        {
            auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, force_serial);
            ASSERT_EQ(changelog->size(), 6);

            const auto status = changelogStatus(*changelog, "changelog_6_10.bin");
            ASSERT_TRUE(status.has_value());
            EXPECT_TRUE(status->is_broken);

            EXPECT_EQ(fs::file_size(last_file), data_size);
            EXPECT_EQ(profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations), truncations_before);

            /// The broken file is not appended to: the next entry goes into a new file.
            appendZeroTailEntries(*changelog, 7, 7);
        }

        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, force_serial);
        expectZeroTailEntries(*changelog, 7);
        EXPECT_EQ(fs::file_size(last_file), data_size);
        EXPECT_EQ(profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations), truncations_before);
    }
}

/// A torn record followed by zeros is not a zero tail: the file ends with a read error, as on master.
TYPED_TEST(CoordinationChangelogTest, ZeroTailAfterTornRecord)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    for (const bool force_serial : {true, false})
    {
        SCOPED_TRACE(serialOrParallelTrace(force_serial));

        ChangelogDirTest test("./logs");
        this->setLogDirectory("./logs");
        const auto settings = zeroTailSettings(/*rotate_interval=*/5);

        writeZeroTailEntries(this->log, this->keeper_context, settings, 1, 7);
        const std::string last_file = "./logs/changelog_6_10.bin";
        const auto data_size = fs::file_size(last_file);

        /// The first 20 bytes of the first record (checksum, version, index and a part of the term), then zeros.
        appendBytes(last_file, readFirstBytes("./logs/changelog_1_5.bin", 20));
        appendZeroBytes(last_file, 1024 * 1024);
        const auto size_with_garbage = fs::file_size(last_file);
        ASSERT_EQ(size_with_garbage, data_size + 20 + 1024 * 1024);

        const auto truncations_before = profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations);
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, force_serial);
        expectZeroTailEntries(*changelog, 7);

        const auto status = changelogStatus(*changelog, "changelog_6_10.bin");
        ASSERT_TRUE(status.has_value());
        EXPECT_TRUE(status->is_broken);
        EXPECT_EQ(fs::file_size(last_file), size_with_garbage);
        EXPECT_EQ(profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations), truncations_before);
    }
}

/// A zero tail before a gap in the sequence of files means lost records, as a clean end before a gap does: the start throws
/// `CORRUPTED_DATA` and removes nothing. A torn record before the gap is a read error: the files after the gap are removed.
TYPED_TEST(CoordinationChangelogTest, ZeroTailBeforeGap)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    for (const bool force_serial : {true, false})
    {
        for (const bool torn_record : {false, true})
        {
            SCOPED_TRACE(serialOrParallelTrace(force_serial) + (torn_record ? ", torn record" : ", zeros"));

            ChangelogDirTest test("./logs");
            this->setLogDirectory("./logs");
            const auto settings = zeroTailSettings(/*rotate_interval=*/5);

            /// changelog_1_5.bin, changelog_6_10.bin, changelog_11_15.bin; changelog_6_10.bin is lost
            writeZeroTailEntries(this->log, this->keeper_context, settings, 1, 12);
            fs::remove("./logs/changelog_6_10.bin");
            const std::string first_file = "./logs/changelog_1_5.bin";
            if (torn_record)
                appendBytes(first_file, readFirstBytes(first_file, 20));
            appendZeroBytes(first_file, 1024 * 1024);

            if (!torn_record)
            {
                try
                {
                    openZeroTailChangelog(this->log, this->keeper_context, settings, force_serial);
                    ADD_FAILURE() << "the start did not throw";
                }
                catch (const DB::Exception & e)
                {
                    EXPECT_EQ(e.code(), DB::ErrorCodes::CORRUPTED_DATA);
                }
                EXPECT_TRUE(fs::exists("./logs/changelog_11_15.bin"));
                continue;
            }

            {
                auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, force_serial);
                expectZeroTailEntries(*changelog, 5);
                EXPECT_FALSE(fs::exists("./logs/changelog_11_15.bin"));
                const auto status = changelogStatus(*changelog, "changelog_1_5.bin");
                ASSERT_TRUE(status.has_value());
                EXPECT_TRUE(status->is_broken);
                appendZeroTailEntries(*changelog, 6, 6);
            }

            auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, force_serial);
            expectZeroTailEntries(*changelog, 6);
        }
    }
}

/// A crash right after a rotation leaves a new file that has zeros and no record: the zero tail starts at position 0, and the file has no
/// entry. The start must not throw, and must not lose the entries of the previous file. The code takes this path: the file is read as an
/// empty one (`first_read_index == 0`, it does not become the last read file), its zero tail is truncated to 0 bytes (or, if the truncation
/// fails, the file is marked `broken_at_end`), and then the writer, which has to start a new file at index 6 because the previous one is
/// complete, finds no file at that index (the start removed this very file, which is empty after the cut) and makes a new one of the same
/// name, with a new description (`rotate`). So the file is the active file at the end, and it is not broken.
TYPED_TEST(CoordinationChangelogTest, ZeroTailOnlyFile)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    for (const bool force_serial : {true, false})
    {
        for (const bool truncate_fails : {false, true})
        {
            SCOPED_TRACE(serialOrParallelTrace(force_serial) + (truncate_fails ? ", truncation fails" : ", truncation works"));

            ChangelogDirTest test("./logs");
            this->setLogDirectory("./logs");
            const auto settings = zeroTailSettings(/*rotate_interval=*/5);

            /// changelog_1_5.bin is complete; changelog_6_10.bin has only zeros
            writeZeroTailEntries(this->log, this->keeper_context, settings, 1, 5);
            const std::string zero_file = "./logs/changelog_6_10.bin";
            appendZeroBytes(zero_file, 1024 * 1024);

            if (truncate_fails)
                DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_zero_tail_truncate_error);
            SCOPE_EXIT(DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_zero_tail_truncate_error));

            const auto truncations_before = profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations);
            {
                std::unique_ptr<DB::Changelog> changelog;
                ASSERT_NO_THROW(changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, force_serial));
                expectZeroTailEntries(*changelog, 5);
                EXPECT_EQ(
                    profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations),
                    truncations_before + (truncate_fails ? 0 : 1));

                const auto status = changelogStatus(*changelog, "changelog_6_10.bin");
                ASSERT_TRUE(status.has_value());
                EXPECT_TRUE(status->active);
                EXPECT_FALSE(status->is_broken);
                EXPECT_EQ(fs::file_size(zero_file), 0u);

                /// The writer continues in this file
                appendZeroTailEntries(*changelog, 6, 7);
                EXPECT_GT(fs::file_size(zero_file), 0u);
            }

            DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_zero_tail_truncate_error);
            auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, force_serial);
            expectZeroTailEntries(*changelog, 7);
        }
    }
}

/// An empty `.bin` file that a run without appends left, and then `compress_logs` is turned on: the new file is a `.zstd` one. (The
/// rotation at the start used to reuse the description of the empty file, and wrote zstd data into the `.bin` file. Now the start
/// removes the empty file before the rotation.)
TYPED_TEST(CoordinationChangelogTest, EmptyFileThenCompressLogs)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    /// changelog_1_5.bin is complete, and a run without appends leaves the empty changelog_6_10.bin
    writeZeroTailEntries(this->log, this->keeper_context, zeroTailSettings(/*rotate_interval=*/5), 1, 5);
    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, zeroTailSettings(5), /*force_serial=*/true);
        expectZeroTailEntries(*changelog, 5);
    }
    ASSERT_TRUE(fs::exists("./logs/changelog_6_10.bin"));
    ASSERT_EQ(fs::file_size("./logs/changelog_6_10.bin"), 0u);

    const auto compressed_settings = zeroTailSettings(5, /*compress_logs=*/true);
    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, compressed_settings, /*force_serial=*/true);
        expectZeroTailEntries(*changelog, 5);
        appendZeroTailEntries(*changelog, 6, 7);
    }

    EXPECT_FALSE(fs::exists("./logs/changelog_6_10.bin"));
    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin.zstd"));

    auto changelog = openZeroTailChangelog(this->log, this->keeper_context, compressed_settings, /*force_serial=*/true);
    expectZeroTailEntries(*changelog, 7);
}

/// A zero-only spare whose zero tail could not be cut, then `compress_logs` on: the rotation must not reuse its `.bin` file (the
/// file has bytes, so the start moves it to `detached` before the rotation).
TYPED_TEST(CoordinationChangelogTest, ZeroTailOnlyFileThenCompressLogsAfterTruncateFailure)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    writeZeroTailEntries(this->log, this->keeper_context, zeroTailSettings(/*rotate_interval=*/5), 1, 5);

    /// A process killed just after rotation can leave a prefilled file with no records.
    appendZeroBytes("./logs/changelog_6_10.bin", 64 * 1024);

    const auto compressed_settings = zeroTailSettings(/*rotate_interval=*/5, /*compress_logs=*/true);
    {
        std::unique_ptr<DB::Changelog> changelog;
        {
            DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_zero_tail_truncate_error);
            SCOPE_EXIT(DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_zero_tail_truncate_error));
            changelog = openZeroTailChangelog(this->log, this->keeper_context, compressed_settings, /*force_serial=*/true);
        }

        expectZeroTailEntries(*changelog, 5);
        appendZeroTailEntries(*changelog, 6, 7);
    }

    EXPECT_TRUE(fs::exists("./logs/changelog_6_10.bin.zstd"));
    EXPECT_FALSE(fs::exists("./logs/changelog_6_10.bin"));
    auto changelog = openZeroTailChangelog(this->log, this->keeper_context, compressed_settings, /*force_serial=*/true);
    expectZeroTailEntries(*changelog, 7);
}

/// A file that is not finished, and a leftover file after it that has no record, which the start reads as a file with no record
/// (not as a gap): an empty file that a run with the other `compress_logs` left (that run did not continue the file, and made
/// the next one at the start), a file with a torn first record, or a file with only zeros whose cut failed. The next start
/// continues the file that is not finished, and all entries are read back after a restart, also when the appends go past the start
/// index of the leftover. The start removes an empty leftover, and moves one with bytes to `detached`: a `writeAt` into the
/// continued file rewrites that file, and the leftover must not stay between the files, where `writeAt` would pick it for the
/// indexes of the continued file.
TYPED_TEST(CoordinationChangelogTest, EmptyFileAfterContinuedFile)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    enum class Leftover
    {
        Empty,
        TornFirstRecord,
        ZerosOnly,
    };

    const auto settings = zeroTailSettings(/*rotate_interval=*/5);

    /// changelog_1_5.bin has the entries 1-3, and the leftover starts at index 4. Then `changelog` continues changelog_1_5.bin
    /// up to `last_index`.
    const auto make_files = [&](Leftover leftover, uint64_t last_index, std::unique_ptr<DB::Changelog> & changelog) -> std::string
    {
        writeZeroTailEntries(this->log, this->keeper_context, settings, 1, 3);

        std::string leftover_name;
        switch (leftover)
        {
            case Leftover::Empty:
            {
                /// A run with compress_logs and without appends leaves the empty changelog_4_8.bin.zstd
                leftover_name = "changelog_4_8.bin.zstd";
                const auto compressed_settings = zeroTailSettings(/*rotate_interval=*/5, /*compress_logs=*/true);
                auto compressed_changelog
                    = openZeroTailChangelog(this->log, this->keeper_context, compressed_settings, /*force_serial=*/true);
                expectZeroTailEntries(*compressed_changelog, 3);
                break;
            }
            case Leftover::TornFirstRecord:
                /// The first 20 bytes of a real record, then zeros
                leftover_name = "changelog_4_8.bin";
                appendBytes("./logs/" + leftover_name, readFirstBytes("./logs/changelog_1_5.bin", 20));
                appendZeroBytes("./logs/" + leftover_name, 64 * 1024);
                break;
            case Leftover::ZerosOnly:
                leftover_name = "changelog_4_8.bin";
                appendZeroBytes("./logs/" + leftover_name, 64 * 1024);
                break;
        }
        EXPECT_TRUE(fs::exists("./logs/" + leftover_name));
        if (leftover == Leftover::Empty)
            EXPECT_EQ(fs::file_size("./logs/" + leftover_name), 0u);

        {
            /// The cut of the zeros fails: the file stays as it is
            if (leftover == Leftover::ZerosOnly)
                DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_zero_tail_truncate_error);
            SCOPE_EXIT(DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_zero_tail_truncate_error));

            changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
        }
        expectZeroTailEntries(*changelog, 3);
        appendZeroTailEntries(*changelog, 4, last_index);
        return leftover_name;
    };

    /// The files of the log directory, and the files that the start moved to `detached` (an empty leftover is removed)
    const auto list_files = [](const std::string & directory)
    {
        std::set<std::string> files;
        for (const auto & file : fs::directory_iterator(directory))
            if (file.path().filename() != "detached")
                files.insert(file.path().filename());
        return files;
    };
    const auto list_detached = []
    {
        std::set<std::string> files;
        if (fs::exists("./logs/detached"))
            for (const auto & file : fs::recursive_directory_iterator("./logs/detached"))
                if (file.is_regular_file())
                    files.insert(file.path().filename());
        return files;
    };

    const auto expected_detached = [](Leftover leftover, const std::string & leftover_name)
    {
        return leftover == Leftover::Empty ? std::set<std::string>{} : std::set<std::string>{leftover_name};
    };

    for (const auto leftover : {Leftover::Empty, Leftover::TornFirstRecord, Leftover::ZerosOnly})
    {
        SCOPED_TRACE(fmt::format("leftover {}", static_cast<int>(leftover)));

        for (const uint64_t last_index : {4, 7})
        {
            SCOPED_TRACE("append up to " + std::to_string(last_index));

            ChangelogDirTest test("./logs");
            this->setLogDirectory("./logs");
            std::unique_ptr<DB::Changelog> changelog;
            std::string leftover_name;
            ASSERT_NO_FATAL_FAILURE(leftover_name = make_files(leftover, last_index, changelog));
            changelog.reset();
            EXPECT_EQ(list_detached(), expected_detached(leftover, leftover_name));

            changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
            expectZeroTailEntries(*changelog, last_index);
        }

        /// changelog_1_5.bin has the entries 1-5 and changelog_6_10.bin the entries 6-7. A rewrite at 4 or 5 (a Raft log conflict)
        /// goes into changelog_1_5.bin and removes changelog_6_10.bin: no other file has an entry of changelog_1_5.bin.
        for (const uint64_t rewrite_index : {4, 5})
        {
            SCOPED_TRACE("rewrite at " + std::to_string(rewrite_index));

            ChangelogDirTest test("./logs");
            this->setLogDirectory("./logs");
            constexpr uint64_t new_term = 1000;
            std::string leftover_name;
            {
                std::unique_ptr<DB::Changelog> changelog;
                ASSERT_NO_FATAL_FAILURE(leftover_name = make_files(leftover, /*last_index=*/7, changelog));
                ASSERT_TRUE(fs::exists("./logs/changelog_6_10.bin"));
                changelog->writeAt(rewrite_index, getLogEntry("rewritten", new_term));
                ASSERT_TRUE(changelog->flush());
            }

            EXPECT_EQ(list_files("./logs"), std::set<std::string>{"changelog_1_5.bin"});
            EXPECT_EQ(list_detached(), expected_detached(leftover, leftover_name));

            auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
            ASSERT_EQ(changelog->size(), rewrite_index);
            for (uint64_t i = 1; i < rewrite_index; ++i)
                EXPECT_EQ(changelog->entryAt(i)->get_term(), i * 10) << "index " << i;
            EXPECT_EQ(changelog->entryAt(rewrite_index)->get_term(), new_term);
        }
    }
}

/// A file whose first record is torn (a crash in the first write after a rotation), then `compress_logs` is switched. The file is
/// read as one with no record, and the rotation into its start index must not reuse its name and encoding: the start moves the file
/// to `detached` before the rotation.
TYPED_TEST(CoordinationChangelogTest, TornFirstRecordThenOtherCompressLogs)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    for (const bool compress_after : {true, false})
    {
        SCOPED_TRACE(compress_after ? "compress_logs turned on" : "compress_logs turned off");

        ChangelogDirTest test("./logs");
        this->setLogDirectory("./logs");
        const auto settings_before = zeroTailSettings(/*rotate_interval=*/5, /*compress_logs=*/!compress_after);
        const auto settings_after = zeroTailSettings(/*rotate_interval=*/5, /*compress_logs=*/compress_after);
        const std::string extension_before = compress_after ? ".bin" : ".bin.zstd";
        const std::string extension_after = compress_after ? ".bin.zstd" : ".bin";

        /// changelog_1_5 is complete; changelog_6_10 has the first 20 bytes of a record (or of a zstd frame), then zeros
        writeZeroTailEntries(this->log, this->keeper_context, settings_before, 1, 5);
        const std::string torn_file = "./logs/changelog_6_10" + extension_before;
        ASSERT_FALSE(fs::exists(torn_file));
        appendBytes(torn_file, readFirstBytes("./logs/changelog_1_5" + extension_before, 20));
        appendZeroBytes(torn_file, 64 * 1024);

        {
            auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings_after, /*force_serial=*/true);
            expectZeroTailEntries(*changelog, 5);
            appendZeroTailEntries(*changelog, 6, 7);
        }

        EXPECT_FALSE(fs::exists(torn_file));
        EXPECT_TRUE(fs::exists("./logs/changelog_6_10" + extension_after));
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings_after, /*force_serial=*/true);
        expectZeroTailEntries(*changelog, 7);
    }
}

/// Raw zeros that are appended to a compressed file do not become a zero tail: the reader works on the decompressed stream,
/// where they are not a record header, and `truncateZeroTail` is not reached for a compressed file (its branch for such a file
/// is only a guard). The prefill never makes a compressed file either (`compress_logs` closes its gate). What the
/// zstd reader (`src/IO`, not changed by this branch) makes of the zeros is not what this test is about. It pins what is certain:
/// the start does not throw, the entries 1-7 are read, and nothing is truncated.
TYPED_TEST(CoordinationChangelogTest, ZeroTailCompressed)
{
    if constexpr (!TestFixture::enable_compression)
        GTEST_SKIP() << "compressed changelogs only";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    const auto settings = zeroTailSettings(/*rotate_interval=*/5, /*compress_logs=*/true);

    writeZeroTailEntries(this->log, this->keeper_context, settings, 1, 7);
    const std::string last_file = "./logs/changelog_6_10.bin.zstd";
    ASSERT_TRUE(fs::exists(last_file));
    appendZeroBytes(last_file, 1024 * 1024);

    const auto truncations_before = profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations);
    {
        std::unique_ptr<DB::Changelog> changelog;
        ASSERT_NO_THROW(changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true));
        expectZeroTailEntries(*changelog, 7);
        EXPECT_EQ(profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations), truncations_before);

        appendZeroTailEntries(*changelog, 8, 9);
    }

    /// Observed, not asserted: whether entries 8 and 9 are read back after the restart.
    auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
    std::cerr << "ZeroTailCompressed: entries after the restart: " << changelog->size() << " (9 means that 8 and 9 survived)\n";
    this->RecordProperty("entries_after_restart", static_cast<int>(changelog->size()));
    EXPECT_EQ(profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations), truncations_before);
}

/// When the truncation fails, nothing may be appended after the zeros, in the last file and in the files after it:
/// the file is `broken_at_end` as long as it keeps its zero tail.
TYPED_TEST(CoordinationChangelogTest, ZeroTailTruncateFails)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    const auto settings = zeroTailSettings(/*rotate_interval=*/5);

    /// changelog_1_5.bin has entries 1-5, changelog_6_10.bin has entries 6-7 and then the zeros
    writeZeroTailEntries(this->log, this->keeper_context, settings, 1, 7);
    const std::string zero_tail_file = "./logs/changelog_6_10.bin";
    const auto data_size = fs::file_size(zero_tail_file);
    appendZeroBytes(zero_tail_file, 1024 * 1024);
    const auto size_with_zeros = fs::file_size(zero_tail_file);

    const auto truncations_before = profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations);

    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_zero_tail_truncate_error);
    SCOPE_EXIT(DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_zero_tail_truncate_error));

    /// Restart 1: the zero-tail file is the last one. It is broken, and the entries 8-9 go to a new file.
    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/false);
        expectZeroTailEntries(*changelog, 7);

        const auto status = changelogStatus(*changelog, "changelog_6_10.bin");
        ASSERT_TRUE(status.has_value());
        EXPECT_TRUE(status->is_broken);

        appendZeroTailEntries(*changelog, 8, 9);
        EXPECT_TRUE(fs::exists("./logs/changelog_8_12.bin"));
    }
    EXPECT_EQ(fs::file_size(zero_tail_file), size_with_zeros);
    EXPECT_EQ(profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations), truncations_before);

    /// Restart 2: the zero-tail file is not the last one any more, and it is still broken.
    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/false);
        expectZeroTailEntries(*changelog, 9);

        const auto status = changelogStatus(*changelog, "changelog_6_10.bin");
        ASSERT_TRUE(status.has_value());
        EXPECT_TRUE(status->is_broken);
        EXPECT_FALSE(status->active);
    }
    EXPECT_EQ(fs::file_size(zero_tail_file), size_with_zeros);
    EXPECT_EQ(profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations), truncations_before);

    /// Restart 3, the failpoint is off: the next start truncates the old zero tail.
    DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_zero_tail_truncate_error);
    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/false);
        expectZeroTailEntries(*changelog, 9);

        const auto status = changelogStatus(*changelog, "changelog_6_10.bin");
        ASSERT_TRUE(status.has_value());
        EXPECT_FALSE(status->is_broken);
    }
    EXPECT_EQ(fs::file_size(zero_tail_file), data_size);
    EXPECT_EQ(profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations), truncations_before + 1);
}

/// `Changelog::spliceChangelog` (used by `keeper-utils`) ends a source file at its zero tail, and does not copy it.
TYPED_TEST(CoordinationChangelogTest, SpliceChangelogStopsAtZeroTail)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    ChangelogDirTest dest_dir("./logs_dest");
    this->setLogDirectory("./logs");
    const auto settings = zeroTailSettings(/*rotate_interval=*/10);

    writeZeroTailEntries(this->log, this->keeper_context, settings, 1, 7);
    const auto data_size = fs::file_size("./logs/changelog_1_10.bin");
    appendZeroBytes("./logs/changelog_1_10.bin", 1024 * 1024);

    /// The path is relative to the disk
    auto source = DB::Changelog::getChangelogFileDescription("changelog_1_10.bin");
    source->disk = std::make_shared<DB::DiskLocal>("Src", "./logs");

    auto destination = std::make_shared<DB::ChangelogFileDescription>();
    destination->prefix = "changelog";
    destination->from_log_index = 1;
    destination->to_log_index = 7;
    destination->extension = "bin";
    destination->is_compressed = false;
    destination->path = "changelog_1_7.bin";
    destination->disk = std::make_shared<DB::DiskLocal>("Dst", "./logs_dest");

    DB::Changelog::spliceChangelog(source, destination);

    EXPECT_EQ(fs::file_size("./logs_dest/changelog_1_7.bin"), data_size);

    this->setLogDirectory("./logs_dest");
    auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
    expectZeroTailEntries(*changelog, 7);
}

#ifdef OS_LINUX

// Prefill of the next file: a background thread writes zeros into a spare file (`ChangelogPrefiller`), and at a rotation the
// writer renames the spare to the name of the new segment and writes over the zeros. A crash leaves zeros after the last record
// of the last file, and the startup read cuts them off.

namespace
{

/// Waits until the condition is true, or fails the test after 60 seconds.
template <typename Condition>
void waitUntilTrue(Condition && condition)
{
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    while (!condition())
    {
        ASSERT_LT(std::chrono::steady_clock::now(), deadline) << "timeout";
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

/// `max_size` is small, so that a file is preallocated and a spare is written fast.
DB::LogFileSettings prefillSettings(
    uint64_t rotate_interval,
    bool prefill_next_file = true,
    bool compress_logs = false,
    uint64_t max_size = 1024 * 1024,
    uint64_t startup_wait_ms = 10000)
{
    return DB::LogFileSettings{
        .force_sync = true,
        .compress_logs = compress_logs,
        .rotate_interval = rotate_interval,
        .max_size = max_size,
        .overallocate_size = 1024 * 1024,
        .startup_read_max_streams = 4,
        .prefill_next_file = prefill_next_file,
        .prefill_startup_wait_ms = startup_wait_ms};
}

const char * const PREFILL_SPARE_FILE = "./logs/tmp_zero_filled_changelog.bin";

UInt64 prefilledFiles()
{
    return profileEventValue(ProfileEvents::KeeperChangelogPrefilledFiles);
}

UInt64 prefilledFilesNotReady()
{
    return profileEventValue(ProfileEvents::KeeperChangelogPrefilledFileNotReady);
}

/// The file ends with zeros: its last 37 bytes are zero. A record never ends with that many zero bytes.
bool endsWithZeroHeader(const std::string & path)
{
    const size_t size = fs::file_size(path);
    if (size < ZERO_TAIL_TEST_HEADER_BYTES)
        return false;

    std::ifstream file(path, std::ios::binary);
    file.seekg(static_cast<std::streamoff>(size - ZERO_TAIL_TEST_HEADER_BYTES));
    std::string tail(ZERO_TAIL_TEST_HEADER_BYTES, '\1');
    file.read(tail.data(), static_cast<std::streamsize>(tail.size()));
    return std::all_of(tail.begin(), tail.end(), [](char c) { return c == 0; });
}

/// Entry `i` has a payload of 2 KiB.
LogEntryPtr prefillEntry(uint64_t index)
{
    return getLogEntry(std::string(2048, static_cast<char>('a' + index % 26)), index * 10);
}

/// An entry with another term and another payload than `prefillEntry(index)` has.
LogEntryPtr rewrittenEntry(uint64_t index)
{
    return getLogEntry(std::string(1500, 'W') + std::to_string(index), index * 10 + 7);
}

bool sameEntry(const LogEntryPtr & lhs, const LogEntryPtr & rhs)
{
    if (!lhs || !rhs || lhs->get_term() != rhs->get_term() || lhs->get_buf().size() != rhs->get_buf().size())
        return false;
    return std::memcmp(lhs->get_buf().data_begin(), rhs->get_buf().data_begin(), lhs->get_buf().size()) == 0;
}

/// Appends the entries [first, last] made by `prefillEntry`, and waits until they are durable.
void appendPrefillEntries(DB::Changelog & changelog, uint64_t first, uint64_t last)
{
    ASSERT_EQ(changelog.getNextEntryIndex(), first);
    for (uint64_t i = first; i <= last; ++i)
        changelog.appendEntry(i, prefillEntry(i));
    ASSERT_TRUE(changelog.flush());
}

/// The changelog has exactly the entries [1, count] made by `prefillEntry`.
void expectPrefillEntries(const DB::Changelog & changelog, uint64_t count)
{
    ASSERT_EQ(changelog.size(), count);
    for (uint64_t i = 1; i <= count; ++i)
        EXPECT_TRUE(sameEntry(changelog.entryAt(i), prefillEntry(i))) << "index " << i;
}

/// The changelog files of the directory
std::vector<std::string> changelogFiles(const std::string & directory)
{
    std::vector<std::string> result;
    for (const auto & entry : fs::directory_iterator(directory))
        if (entry.path().filename().string().starts_with("changelog_"))
            result.push_back(entry.path().string());
    std::sort(result.begin(), result.end());
    return result;
}

}

/// Every rotation that finds a spare ready uses it. After a clean close no file ends with zeros, the spare is gone, and a restart
/// reads everything, with the setting on and off.
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileUsedAtRotation)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    const auto settings = prefillSettings(/*rotate_interval=*/5);

    const auto prefilled_before = prefilledFiles();
    const auto zero_fill_bytes_before = profileEventValue(ProfileEvents::KeeperChangelogZeroFillBytes);
    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
        appendPrefillEntries(*changelog, 1, 5);

        /// The rotation of each of the next files has a spare that is ready
        for (uint64_t first = 6; first <= 16; first += 5)
        {
            waitUntilTrue([&] { return changelog->isPrefilledFileReadyForTests(); });
            appendPrefillEntries(*changelog, first, first + 4);
        }

        EXPECT_GE(prefilledFiles(), prefilled_before + 3);
        EXPECT_GT(profileEventValue(ProfileEvents::KeeperChangelogZeroFillBytes), zero_fill_bytes_before);
        expectPrefillEntries(*changelog, 20);
    }

    /// The files that were finished, and the last one, have no zeros after their last record
    const auto files = changelogFiles("./logs");
    EXPECT_EQ(files.size(), 4u);
    for (const auto & file : files)
        EXPECT_FALSE(endsWithZeroHeader(file)) << file;
    EXPECT_FALSE(fs::exists(PREFILL_SPARE_FILE));

    const auto truncations_before = profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations);
    for (const bool prefill : {true, false})
    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, prefillSettings(5, prefill), /*force_serial=*/false);
        expectPrefillEntries(*changelog, 20);
    }
    EXPECT_EQ(profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations), truncations_before);
}

/// What a crash leaves: a copy of the directory of a running changelog, whose active file is a prefilled one, has zeros after the
/// last record (and a spare file). It is read to the last record, with the setting on and off, the zeros are truncated, the spare is
/// removed, and the writer goes on in the same file.
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileCrashCopyReadsClean)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    ChangelogDirTest copy_with_prefill("./logs_crash_on");
    ChangelogDirTest copy_without_prefill("./logs_crash_off");
    this->setLogDirectory("./logs");
    const auto settings = prefillSettings(/*rotate_interval=*/10);

    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
        appendPrefillEntries(*changelog, 1, 10);

        /// The active file is the spare that is taken at this rotation
        waitUntilTrue([&] { return changelog->isPrefilledFileReadyForTests(); });
        const auto prefilled_before = prefilledFiles();
        appendPrefillEntries(*changelog, 11, 14);
        ASSERT_EQ(prefilledFiles(), prefilled_before + 1);

        const std::string active_file = "./logs/changelog_11_20.bin";
        ASSERT_TRUE(endsWithZeroHeader(active_file));

        fs::copy("./logs", "./logs_crash_on", fs::copy_options::recursive | fs::copy_options::overwrite_existing);
        fs::copy("./logs", "./logs_crash_off", fs::copy_options::recursive | fs::copy_options::overwrite_existing);
    }

    /// After the clean close the file has no zeros: this is the size of the data
    const auto data_size = fs::file_size("./logs/changelog_11_20.bin");
    ASSERT_GT(fs::file_size("./logs_crash_on/changelog_11_20.bin"), data_size);
    ASSERT_GT(fs::file_size("./logs_crash_off/changelog_11_20.bin"), data_size);

    for (const bool prefill : {true, false})
    {
        SCOPED_TRACE(prefill ? "restart with prefill" : "restart without prefill");

        const std::string directory = prefill ? "./logs_crash_on" : "./logs_crash_off";
        this->setLogDirectory(directory);
        const auto restart_settings = prefillSettings(10, prefill);

        const auto truncations_before = profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations);
        {
            auto changelog = openZeroTailChangelog(this->log, this->keeper_context, restart_settings, /*force_serial=*/true);
            expectPrefillEntries(*changelog, 14);
            EXPECT_EQ(profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations), truncations_before + 1);

            /// With prefill the file is finished at the start, and has the name of the last entry that is in it
            const std::string old_name = prefill ? "changelog_11_14.bin" : "changelog_11_20.bin";
            EXPECT_EQ(fs::file_size(directory + "/" + old_name), data_size);

            const auto status = changelogStatus(*changelog, old_name);
            ASSERT_TRUE(status.has_value());
            EXPECT_FALSE(status->is_broken);

            /// With prefill on the file is not continued (a prefilled file is never written in append mode): the entries go to a new
            /// file that starts after it, which is prefilled. Without it, the writer goes on in the same file.
            const auto prefilled_before = prefilledFiles();
            appendPrefillEntries(*changelog, 15, 16);
            EXPECT_EQ(changelogFiles(directory).size(), prefill ? 3u : 2u);
            if (prefill)
            {
                EXPECT_EQ(fs::file_size(directory + "/changelog_11_14.bin"), data_size);
                EXPECT_TRUE(fs::exists(directory + "/changelog_15_24.bin"));
            }
            else
            {
                EXPECT_GT(fs::file_size(directory + "/changelog_11_20.bin"), data_size);
            }
            EXPECT_EQ(prefilledFiles(), prefilled_before);
        }

        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, restart_settings, /*force_serial=*/true);
        expectPrefillEntries(*changelog, 16);
    }
}

/// The thread of the preparer is paused: no spare is ready, and the rotations use the usual way, and are counted.
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileNotReady)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    /// The rotation at the start does not wait: the thread is paused
    const auto settings = prefillSettings(/*rotate_interval=*/5, /*prefill_next_file=*/true, /*compress_logs=*/false, 1024 * 1024, /*startup_wait_ms=*/0);

    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_prefill_before_write);

    const auto prefilled_before = prefilledFiles();
    const auto not_ready_before = prefilledFilesNotReady();
    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);

        /// Declared after the changelog, so it releases the paused thread before the changelog waits for it.
        SCOPE_EXIT(DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_prefill_before_write));
        DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_changelog_prefill_before_write);

        /// 3 files: the first one at the start of the changelog, and two rotations
        appendPrefillEntries(*changelog, 1, 12);
        EXPECT_FALSE(changelog->isPrefilledFileReadyForTests());
        EXPECT_GE(prefilledFilesNotReady(), not_ready_before + 3);
        EXPECT_EQ(prefilledFiles(), prefilled_before);
        expectPrefillEntries(*changelog, 12);
    }

    auto changelog = openZeroTailChangelog(this->log, this->keeper_context, prefillSettings(5, /*prefill_next_file=*/false), /*force_serial=*/true);
    expectPrefillEntries(*changelog, 12);
}

/// The zeros cannot be written: no spare, no file of it is left, and the rotations work.
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileError)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    const auto settings = prefillSettings(/*rotate_interval=*/5);

    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_prefill_write_error);
    SCOPE_EXIT(DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_prefill_write_error));

    const auto prefilled_before = prefilledFiles();
    const auto microseconds_before = profileEventValue(ProfileEvents::KeeperChangelogZeroFillMicroseconds);
    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);

        /// The thread tried and failed. It tries again only when a rotation asks for a spare.
        waitUntilTrue([&] { return profileEventValue(ProfileEvents::KeeperChangelogZeroFillMicroseconds) > microseconds_before; });
        waitUntilTrue([&] { return !fs::exists(PREFILL_SPARE_FILE); });
        EXPECT_FALSE(changelog->isPrefilledFileReadyForTests());

        appendPrefillEntries(*changelog, 1, 12);
        expectPrefillEntries(*changelog, 12);
        EXPECT_EQ(prefilledFiles(), prefilled_before);
    }

    EXPECT_FALSE(fs::exists(PREFILL_SPARE_FILE));
    auto changelog = openZeroTailChangelog(this->log, this->keeper_context, prefillSettings(5, /*prefill_next_file=*/false), /*force_serial=*/true);
    expectPrefillEntries(*changelog, 12);
}

/// A spare file that a crash left (complete, or half written, or garbage) is removed at the start, and is never read as a changelog.
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileLeftoverRemovedAtStart)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");

    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, prefillSettings(5, false), /*force_serial=*/true);
        appendPrefillEntries(*changelog, 1, 3);
    }

    for (const bool zeros : {true, false})
    {
        SCOPED_TRACE(zeros ? "a spare with zeros" : "a spare with garbage");

        const std::string content = zeros ? std::string(256 * 1024, '\0') : std::string(1000, '\xAB');
        appendBytes(PREFILL_SPARE_FILE, content);
        ASSERT_TRUE(fs::exists(PREFILL_SPARE_FILE));

        /// The setting is off, so that no new spare is made: the file is removed by the start, not by the preparer
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, prefillSettings(5, false), /*force_serial=*/true);
        EXPECT_FALSE(fs::exists(PREFILL_SPARE_FILE));
        expectPrefillEntries(*changelog, 3);
    }

    /// With the setting on, the leftover is removed, and a new spare is made, which is not read as a changelog either
    appendZeroBytes(PREFILL_SPARE_FILE, 256 * 1024);
    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, prefillSettings(5), /*force_serial=*/true);
        expectPrefillEntries(*changelog, 3);
        appendPrefillEntries(*changelog, 4, 12);
        expectPrefillEntries(*changelog, 12);
    }
    EXPECT_FALSE(fs::exists(PREFILL_SPARE_FILE));
}

/// With `compress_logs` on there is no thread and no spare, and no zeros in the files: zeros before the first record of a compressed
/// file would be misread (after an unclosed zstd frame they decode as empty blocks).
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileOffForCompressedLogs)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    const auto settings = prefillSettings(/*rotate_interval=*/5, /*prefill_next_file=*/true, /*compress_logs=*/true);

    const auto prefilled_before = prefilledFiles();
    const auto not_ready_before = prefilledFilesNotReady();
    const auto zero_fill_bytes_before = profileEventValue(ProfileEvents::KeeperChangelogZeroFillBytes);
    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
        appendPrefillEntries(*changelog, 1, 20);
        EXPECT_FALSE(changelog->isPrefilledFileReadyForTests());
        EXPECT_FALSE(fs::exists(PREFILL_SPARE_FILE));
    }

    EXPECT_EQ(prefilledFiles(), prefilled_before);
    EXPECT_EQ(prefilledFilesNotReady(), not_ready_before);
    EXPECT_EQ(profileEventValue(ProfileEvents::KeeperChangelogZeroFillBytes), zero_fill_bytes_before);

    auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
    expectPrefillEntries(*changelog, 20);
}

/// A `write_at` at the first index of a broken file removes that file first, so the rotation makes a new file of the same name,
/// and it takes the spare.
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileWriteAtBrokenFileStart)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    const auto settings = prefillSettings(/*rotate_interval=*/5);

    /// Entries 1-3 and a torn tail in changelog_1_5.bin; after a restart the entries 4-6 are in changelog_4_8.bin.
    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
        appendPrefillEntries(*changelog, 1, 3);
    }
    appendBytes("./logs/changelog_1_5.bin", std::string(8, '\x11') + std::string(1, '\0') + std::string(11, '\x22'));
    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
        appendPrefillEntries(*changelog, 4, 6);
    }
    ASSERT_TRUE(fs::exists("./logs/changelog_4_8.bin"));

    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
        waitUntilTrue([&] { return changelog->isPrefilledFileReadyForTests(); });

        const auto prefilled_before = prefilledFiles();
        const auto not_ready_before = prefilledFilesNotReady();

        changelog->writeAt(1, rewrittenEntry(1));
        ASSERT_TRUE(changelog->flush());
        for (uint64_t i = 2; i <= 3; ++i)
            changelog->appendEntry(i, rewrittenEntry(i));
        ASSERT_TRUE(changelog->flush());

        /// The new file is the spare
        EXPECT_EQ(prefilledFiles(), prefilled_before + 1);
        EXPECT_EQ(prefilledFilesNotReady(), not_ready_before);

        const auto status = changelogStatus(*changelog, "changelog_1_5.bin");
        ASSERT_TRUE(status.has_value());
        EXPECT_TRUE(status->active);
        EXPECT_FALSE(status->is_broken);
        EXPECT_EQ(changelog->size(), 3);
    }

    auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
    ASSERT_EQ(changelog->size(), 3);
    for (uint64_t i = 1; i <= 3; ++i)
        EXPECT_TRUE(sameEntry(changelog->entryAt(i), rewrittenEntry(i))) << "index " << i;
}

/// A `write_at` into a previous file opens it for append. The spare that is ready is not used, and the entries with another term and
/// payload are read back after a restart.
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileWriteAtPreviousFile)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    const auto settings = prefillSettings(/*rotate_interval=*/5);

    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
        appendPrefillEntries(*changelog, 1, 5);
        waitUntilTrue([&] { return changelog->isPrefilledFileReadyForTests(); });
        appendPrefillEntries(*changelog, 6, 12);
        waitUntilTrue([&] { return changelog->isPrefilledFileReadyForTests(); });

        /// Overwrite from index 3: the file changelog_1_5.bin is opened for append, and the later files are removed. The new entries
        /// have other terms and payloads than the old ones, so that the test sees which of them is read back.
        const auto prefilled_before = prefilledFiles();
        changelog->writeAt(3, rewrittenEntry(3));
        ASSERT_TRUE(changelog->flush());
        for (uint64_t i = 4; i <= 5; ++i)
            changelog->appendEntry(i, rewrittenEntry(i));
        ASSERT_TRUE(changelog->flush());

        EXPECT_EQ(prefilledFiles(), prefilled_before);
        EXPECT_TRUE(changelog->isPrefilledFileReadyForTests());
        EXPECT_EQ(changelog->size(), 5);
    }

    auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
    ASSERT_EQ(changelog->size(), 5);
    for (uint64_t i = 1; i <= 5; ++i)
        EXPECT_TRUE(sameEntry(changelog->entryAt(i), i <= 2 ? prefillEntry(i) : rewrittenEntry(i))) << "index " << i;
}

/// If `ftruncate` of a finished prefilled file fails, the file keeps its zeros. It is marked `broken_at_end`, so that a `write_at`
/// into it does not append after the zeros, and rotates instead; after a restart all entries are read back.
TYPED_TEST(CoordinationChangelogTest, PrefillFinalizeTruncateFails)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    const auto settings = prefillSettings(/*rotate_interval=*/5);

    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
        appendPrefillEntries(*changelog, 1, 5);

        /// changelog_6_10.bin is the spare
        waitUntilTrue([&] { return changelog->isPrefilledFileReadyForTests(); });
        const auto prefilled_before = prefilledFiles();
        appendPrefillEntries(*changelog, 6, 10);
        ASSERT_EQ(prefilledFiles(), prefilled_before + 1);

        const std::string prefilled_file = "./logs/changelog_6_10.bin";
        ASSERT_TRUE(endsWithZeroHeader(prefilled_file));

        /// The rotation finishes changelog_6_10.bin, and its `ftruncate` fails
        DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_finalize_truncate_error);
        SCOPE_EXIT(DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_finalize_truncate_error));
        appendPrefillEntries(*changelog, 11, 11);
        DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_finalize_truncate_error);

        EXPECT_TRUE(endsWithZeroHeader(prefilled_file));
        const auto status = changelogStatus(*changelog, "changelog_6_10.bin");
        ASSERT_TRUE(status.has_value());
        EXPECT_TRUE(status->is_broken);

        /// A conflict in the finished file: the new entries must not be appended after its zeros
        changelog->writeAt(8, rewrittenEntry(8));
        ASSERT_TRUE(changelog->flush());
        changelog->appendEntry(9, rewrittenEntry(9));
        ASSERT_TRUE(changelog->flush());
        EXPECT_EQ(changelog->size(), 9);
        EXPECT_TRUE(fs::exists("./logs/changelog_8_12.bin"));
    }

    auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
    ASSERT_EQ(changelog->size(), 9);
    for (uint64_t i = 1; i <= 9; ++i)
        EXPECT_TRUE(sameEntry(changelog->entryAt(i), i <= 7 ? prefillEntry(i) : rewrittenEntry(i))) << "index " << i;
}

/// Without prefill, a failed `ftruncate` of a finished file leaves no zeros after its last record, so the file is not broken at end,
/// and a later `write_at` into it appends to it.
TYPED_TEST(CoordinationChangelogTest, FinalizeTruncateFailsWithoutPrefill)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    const auto settings = prefillSettings(/*rotate_interval=*/5, /*prefill_next_file=*/false);

    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
        appendPrefillEntries(*changelog, 1, 5);

        /// The rotation finishes changelog_1_5.bin, and its `ftruncate` fails
        DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_finalize_truncate_error);
        SCOPE_EXIT(DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_finalize_truncate_error));
        appendPrefillEntries(*changelog, 6, 6);
        DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_finalize_truncate_error);

        const auto status = changelogStatus(*changelog, "changelog_1_5.bin");
        ASSERT_TRUE(status.has_value());
        EXPECT_FALSE(status->is_broken);

        changelog->writeAt(4, rewrittenEntry(4));
        ASSERT_TRUE(changelog->flush());
        EXPECT_EQ(changelog->size(), 4);
        EXPECT_TRUE(fs::exists("./logs/changelog_1_5.bin"));
        EXPECT_FALSE(fs::exists("./logs/changelog_4_8.bin"));
    }

    auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
    ASSERT_EQ(changelog->size(), 4);
    for (uint64_t i = 1; i <= 4; ++i)
        EXPECT_TRUE(sameEntry(changelog->entryAt(i), i <= 3 ? prefillEntry(i) : rewrittenEntry(i))) << "index " << i;
}

/// The commit read-ahead parks at the end of the active file, and the next cursor starts at the same position. Its read buffer must
/// not keep the zeros of a prefilled file, nor the end that a file without prefill had when the buffer was opened.
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileCommitReadAheadAfterPark)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    for (const bool prefill : {true, false})
    {
        SCOPED_TRACE(prefill ? "prefill" : "no prefill");
        ChangelogDirTest test("./logs");
        this->setLogDirectory("./logs");
        auto settings = prefillSettings(/*rotate_interval=*/1000, prefill);
        settings.latest_logs_cache_size_threshold = 1;

        const auto prefilled_before = prefilledFiles();
        DB::KeeperLogStore changelog(
            settings,
            DB::FlushSettings(),
            DB::ReadAheadSettings{.enabled = false, .serve_wait_timeout_ms = 5000, .commit_window_bytes = 64 * 1024 * 1024},
            this->keeper_context);
        changelog.init(0, 0);
        ASSERT_EQ(prefilledFiles(), prefilled_before + (prefill ? 1 : 0));

        const auto append = [&](uint64_t first, uint64_t last)
        {
            for (uint64_t i = first; i <= last; ++i)
            {
                auto entry = prefillEntry(i);
                changelog.append(entry);
            }
            changelog.end_of_append_batch(0, 0);
            waitDurableLogs(changelog);
            /// The next flush moves the durable entries out of the latest logs cache, so that they are read from the file
            changelog.end_of_append_batch(0, 0);
            waitDurableLogs(changelog);
        };
        const auto read_for_commit = [&](uint64_t first, uint64_t last)
        {
            for (uint64_t i = first; i <= last; ++i)
                EXPECT_TRUE(sameEntry(changelog.entry_at_ext(i, /*for_commit=*/true), prefillEntry(i))) << "index " << i;
        };

        const auto readers_before = profileEventValue(ProfileEvents::KeeperLogsReadAheadReadersCreated);
        const auto from_read_ahead_before = profileEventValue(ProfileEvents::KeeperLogsEntryReadFromCommitReadAhead);

        append(1, 20);
        ASSERT_EQ(endsWithZeroHeader("./logs/changelog_1_1000.bin"), prefill);
        /// The fill decodes up to the last record and parks
        read_for_commit(1, 20);

        append(21, 40);
        read_for_commit(21, 40);

        /// One reader for both reads: a decode error would retire it, and the next miss would make a new one
        EXPECT_EQ(profileEventValue(ProfileEvents::KeeperLogsReadAheadReadersCreated), readers_before + 1);
        /// Almost all entries come from the read-ahead
        EXPECT_GE(profileEventValue(ProfileEvents::KeeperLogsEntryReadFromCommitReadAhead), from_read_ahead_before + 30);
    }
}

/// The rotation at the start of the changelog waits for the first spare: the first file of a new changelog is prefilled, and the
/// rotations that follow have a spare as soon as they are ready.
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileFirstFileAtStart)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    const auto settings = prefillSettings(/*rotate_interval=*/5);

    const auto prefilled_before = prefilledFiles();
    const auto not_ready_before = prefilledFilesNotReady();
    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
        EXPECT_EQ(prefilledFiles(), prefilled_before + 1);
        EXPECT_EQ(prefilledFilesNotReady(), not_ready_before);

        appendPrefillEntries(*changelog, 1, 3);

        /// The first file is the prefilled one: it has the zeros after its records
        EXPECT_TRUE(endsWithZeroHeader("./logs/changelog_1_5.bin"));
        expectPrefillEntries(*changelog, 3);
    }

    EXPECT_FALSE(endsWithZeroHeader("./logs/changelog_1_5.bin"));
}

/// The wait of the rotation at the start is bounded: the thread of the preparer is paused, and the start goes on with the usual way of
/// a rotation, and counts it.
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileStartupWaitIsBounded)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    const auto settings = prefillSettings(/*rotate_interval=*/5, /*prefill_next_file=*/true, /*compress_logs=*/false, 1024 * 1024, /*startup_wait_ms=*/300);

    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_prefill_before_write);

    const auto prefilled_before = prefilledFiles();
    const auto not_ready_before = prefilledFilesNotReady();

    Stopwatch watch;
    auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
    const auto elapsed_ms = watch.elapsedMilliseconds();

    /// Declared after the changelog, so it releases the paused thread before the changelog waits for it.
    SCOPE_EXIT(DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_prefill_before_write));

    /// It waited. There is no upper bound: the wall clock of the test host says nothing about the bound of the wait.
    EXPECT_GE(elapsed_ms, 250u);
    EXPECT_EQ(prefilledFiles(), prefilled_before);
    EXPECT_EQ(prefilledFilesNotReady(), not_ready_before + 1);

    appendPrefillEntries(*changelog, 1, 3);
    expectPrefillEntries(*changelog, 3);
}

/// With prefill on a start does not reopen the last file that was not finished for append: it rotates into a new, prefilled file. With
/// prefill off the file is continued, as before.
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileRestartDoesNotAppend)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    for (const bool prefill : {true, false})
    {
        SCOPED_TRACE(prefill ? "restart with prefill" : "restart without prefill");

        ChangelogDirTest test("./logs");
        this->setLogDirectory("./logs");

        {
            auto changelog = openZeroTailChangelog(this->log, this->keeper_context, prefillSettings(10, /*prefill_next_file=*/false), /*force_serial=*/true);
            appendPrefillEntries(*changelog, 1, 3);
        }
        const std::string old_file_name = "./logs/changelog_1_10.bin";
        const auto old_size = fs::file_size(old_file_name);

        /// With prefill the old file is finished at the start: its name has the last entry that is in it
        const std::string old_file = prefill ? "./logs/changelog_1_3.bin" : old_file_name;

        const auto prefilled_before = prefilledFiles();
        {
            auto changelog = openZeroTailChangelog(this->log, this->keeper_context, prefillSettings(10, prefill), /*force_serial=*/true);
            expectPrefillEntries(*changelog, 3);
            appendPrefillEntries(*changelog, 4, 6);

            if (prefill)
            {
                /// The old file is not written, and it is a finished file: it is not active, and it is not broken. The new file
                /// starts after the last entry of the old one, and it is prefilled.
                EXPECT_FALSE(fs::exists(old_file_name));
                EXPECT_EQ(fs::file_size(old_file), old_size);
                EXPECT_TRUE(fs::exists("./logs/changelog_4_13.bin"));
                EXPECT_TRUE(endsWithZeroHeader("./logs/changelog_4_13.bin"));
                EXPECT_EQ(prefilledFiles(), prefilled_before + 1);

                const auto old_status = changelogStatus(*changelog, "changelog_1_3.bin");
                ASSERT_TRUE(old_status.has_value());
                EXPECT_FALSE(old_status->active);
                EXPECT_FALSE(old_status->is_broken);
                EXPECT_EQ(old_status->to_log_index, 3u);
                EXPECT_EQ(old_status->last_entry_index, std::optional<uint64_t>(3));
                const auto new_status = changelogStatus(*changelog, "changelog_4_13.bin");
                ASSERT_TRUE(new_status.has_value());
                EXPECT_TRUE(new_status->active);
            }
            else
            {
                EXPECT_GT(fs::file_size(old_file), old_size);
                EXPECT_FALSE(fs::exists("./logs/changelog_4_13.bin"));
                EXPECT_EQ(prefilledFiles(), prefilled_before);
            }
        }

        /// All entries are read back, whatever the setting of the next start is
        for (const bool prefill_next_start : {true, false})
        {
            auto changelog = openZeroTailChangelog(this->log, this->keeper_context, prefillSettings(10, prefill_next_start), /*force_serial=*/false);
            expectPrefillEntries(*changelog, 6);
        }

        /// An entry that is written into the old file later (a `write_at`) is appended to it, and read back
        {
            auto changelog = openZeroTailChangelog(this->log, this->keeper_context, prefillSettings(10, prefill), /*force_serial=*/true);
            changelog->writeAt(2, rewrittenEntry(2));
            ASSERT_TRUE(changelog->flush());
            EXPECT_EQ(changelog->size(), 2);
        }
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, prefillSettings(10, prefill), /*force_serial=*/false);
        ASSERT_EQ(changelog->size(), 2);
        EXPECT_TRUE(sameEntry(changelog->entryAt(1), prefillEntry(1)));
        EXPECT_TRUE(sameEntry(changelog->entryAt(2), rewrittenEntry(2)));
    }
}

/// A prefilled file that got no record is cut to 0 bytes at a clean close, and the next start has no zero tail to truncate.
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileWithoutRecordsIsEmpty)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    const auto settings = prefillSettings(/*rotate_interval=*/5);

    const auto prefilled_before = prefilledFiles();
    {
        /// The rotation at the start takes the spare, and nothing is appended
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
        EXPECT_EQ(prefilledFiles(), prefilled_before + 1);
        ASSERT_TRUE(fs::exists("./logs/changelog_1_5.bin"));
        EXPECT_GT(fs::file_size("./logs/changelog_1_5.bin"), 0u);
    }

    ASSERT_TRUE(fs::exists("./logs/changelog_1_5.bin"));
    EXPECT_EQ(fs::file_size("./logs/changelog_1_5.bin"), 0u);

    const auto truncations_before = profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations);

    /// The file is empty and has the name that the rotation at the start has: the start still uses a spare for it
    {
        const auto prefilled_before_restart = prefilledFiles();
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
        EXPECT_EQ(prefilledFiles(), prefilled_before_restart + 1);
        EXPECT_EQ(changelog->size(), 0);
    }
    EXPECT_EQ(fs::file_size("./logs/changelog_1_5.bin"), 0u);

    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, prefillSettings(5, /*prefill_next_file=*/false), /*force_serial=*/true);
        EXPECT_EQ(changelog->size(), 0);
        appendPrefillEntries(*changelog, 1, 2);
    }
    EXPECT_EQ(profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations), truncations_before);

    auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
    expectPrefillEntries(*changelog, 2);
}

/// The spare is gone when the rotation takes it (somebody removed it): the rotation uses the usual way, a new spare is prepared, and the
/// next rotation uses it.
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileSpareIsGone)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    const auto settings = prefillSettings(/*rotate_interval=*/5);

    auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
    appendPrefillEntries(*changelog, 1, 5);
    waitUntilTrue([&] { return changelog->isPrefilledFileReadyForTests(); });

    ASSERT_TRUE(fs::remove(PREFILL_SPARE_FILE));

    const auto prefilled_before = prefilledFiles();
    const auto not_ready_before = prefilledFilesNotReady();
    appendPrefillEntries(*changelog, 6, 10);
    EXPECT_EQ(prefilledFiles(), prefilled_before);
    EXPECT_EQ(prefilledFilesNotReady(), not_ready_before + 1);

    /// A new spare is prepared, and the next rotation uses it
    waitUntilTrue([&] { return changelog->isPrefilledFileReadyForTests(); });
    appendPrefillEntries(*changelog, 11, 15);
    EXPECT_EQ(prefilledFiles(), prefilled_before + 1);
    expectPrefillEntries(*changelog, 15);
}

/// The spare reserves disk space, and the writer cannot preallocate its own file (`ENOSPC`): the spare is removed, and the
/// preallocation is tried again. The file that gets no spare here is one that exists already (a `write_at` at the start of a file).
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileNoSpaceDropsSpare)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    const auto settings = prefillSettings(/*rotate_interval=*/5);

    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
        appendPrefillEntries(*changelog, 1, 3);
    }

    auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
    waitUntilTrue([&] { return changelog->isPrefilledFileReadyForTests(); });
    ASSERT_TRUE(fs::exists(PREFILL_SPARE_FILE));

    /// The first `fallocate` of the next file fails once
    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_preallocate_no_space);
    SCOPE_EXIT(DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_preallocate_no_space));

    /// changelog_1_3.bin exists: it is opened for append, and the spare is not used for it
    changelog->writeAt(1, rewrittenEntry(1));
    EXPECT_TRUE(changelog->flush());

    EXPECT_FALSE(changelog->isPrefilledFileReadyForTests());
    EXPECT_FALSE(fs::exists(PREFILL_SPARE_FILE));

    appendPrefillEntries(*changelog, 2, 3);
    ASSERT_EQ(changelog->size(), 3);
    EXPECT_TRUE(sameEntry(changelog->entryAt(1), rewrittenEntry(1)));
    EXPECT_TRUE(sameEntry(changelog->entryAt(2), prefillEntry(2)));
    EXPECT_TRUE(sameEntry(changelog->entryAt(3), prefillEntry(3)));
}

/// The sizes of the zeros: `last_size * 9 / 8` rounded up to 1 MiB, at least 1 MiB, never more than the reservation; a small file gives
/// a smaller next spare.
TEST(ChangelogPrefiller, PrefillSizeRule)
{
    constexpr size_t mib = 1024 * 1024;
    const size_t preallocate_size = 100 * mib;

    EXPECT_EQ(DB::ChangelogPrefiller::nextPrefillSize(0, preallocate_size), mib);
    EXPECT_EQ(DB::ChangelogPrefiller::nextPrefillSize(10 * 1024, preallocate_size), mib);
    EXPECT_EQ(DB::ChangelogPrefiller::nextPrefillSize(mib, preallocate_size), 2 * mib);
    EXPECT_EQ(DB::ChangelogPrefiller::nextPrefillSize(3 * mib, preallocate_size), 4 * mib);
    EXPECT_EQ(DB::ChangelogPrefiller::nextPrefillSize(50 * mib, preallocate_size), 57 * mib);
    EXPECT_EQ(DB::ChangelogPrefiller::nextPrefillSize(100 * mib, preallocate_size), 100 * mib);
    EXPECT_EQ(DB::ChangelogPrefiller::nextPrefillSize(1000 * mib, preallocate_size), 100 * mib);

    /// The limit is the last step: not more than the reservation, even if it is smaller than 1 MiB
    EXPECT_EQ(DB::ChangelogPrefiller::nextPrefillSize(0, 512 * 1024), 512 * 1024u);
}

/// The spare that the thread prepares has the size of the rule, and the first one is seeded from the last file that is on the disk.
TEST(ChangelogPrefiller, PrefillSpareSizes)
{
    constexpr size_t mib = 1024 * 1024;

    ChangelogDirTest test("./logs");

    const auto spare_size = [&](DB::ChangelogPrefiller & prefiller)
    {
        waitUntilTrue([&] { return prefiller.isReady(); });
        return fs::file_size(PREFILL_SPARE_FILE);
    };

    {
        /// No file on the disk: the whole `max_size`
        DB::ChangelogPrefiller prefiller(fs::absolute("./logs").string(), 8 * mib, 8 * mib, std::nullopt);
        EXPECT_EQ(spare_size(prefiller), 8 * mib);
    }
    EXPECT_FALSE(fs::exists(PREFILL_SPARE_FILE));

    DB::ChangelogPrefiller prefiller(fs::absolute("./logs").string(), 8 * mib, 8 * mib, std::optional<size_t>(10 * 1024));
    EXPECT_EQ(spare_size(prefiller), mib);

    /// The spare is renamed, and not replaced over a file that exists. The size of the finished file is told before the spare is taken, as
    /// the writer does it: the next spare is prepared at once
    prefiller.setLastFileSize(3 * mib);
    const auto taken = prefiller.take("taken.bin");
    ASSERT_TRUE(taken.has_value());
    EXPECT_TRUE(fs::exists(*taken));
    EXPECT_EQ(fs::file_size(*taken), mib);

    EXPECT_EQ(spare_size(prefiller), 4 * mib);

    /// A rename over a file that exists fails and does not replace the file. The prefiller then prepares a new spare.
    EXPECT_FALSE(prefiller.take("taken.bin").has_value());
    EXPECT_EQ(fs::file_size(*taken), mib);
    EXPECT_EQ(spare_size(prefiller), 4 * mib);

    /// A small file: the next spare is small again
    prefiller.setLastFileSize(10 * 1024);
    ASSERT_TRUE(prefiller.take("taken2.bin").has_value());
    EXPECT_EQ(spare_size(prefiller), mib);
}

/// A segment that is larger than the zeros of its spare: the records go past the zeros, the positions are right, the final `ftruncate`
/// leaves exactly the records, and a copy of the directory (a crash) is read to the last record without a zero tail.
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileSegmentLargerThanPrefill)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    ChangelogDirTest copy("./logs_crash");
    this->setLogDirectory("./logs");
    /// The cache of the latest entries holds almost nothing, so that the entries are read by the positions that the writer recorded
    auto settings = prefillSettings(/*rotate_interval=*/1000, /*prefill_next_file=*/true, /*compress_logs=*/false, 4 * 1024 * 1024);
    settings.latest_logs_cache_size_threshold = 1;

    /// A small last file: the first spare of the next start has 1 MiB of zeros
    {
        auto changelog = openZeroTailChangelog(
            this->log, this->keeper_context, prefillSettings(1000, /*prefill_next_file=*/false, false, 4 * 1024 * 1024), /*force_serial=*/true);
        appendPrefillEntries(*changelog, 1, 3);
    }

    const auto truncations_before = profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations);
    const std::string new_file = "./logs/changelog_4_1003.bin";
    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);

        /// 700 entries of 2 KiB are 1.4 MiB
        for (uint64_t first = 4; first <= 700; first += 100)
            appendPrefillEntries(*changelog, first, std::min<uint64_t>(first + 99, 700));
        expectPrefillEntries(*changelog, 700);

        ASSERT_TRUE(fs::exists(new_file));
        EXPECT_GT(fs::file_size(new_file), 1024u * 1024);
        EXPECT_FALSE(endsWithZeroHeader(new_file));

        fs::copy("./logs", "./logs_crash", fs::copy_options::recursive | fs::copy_options::overwrite_existing);
    }

    /// The final size is the size of the records
    const auto data_size = fs::file_size(new_file);
    EXPECT_GT(data_size, 1024u * 1024);
    EXPECT_FALSE(endsWithZeroHeader(new_file));
    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/false);
        expectPrefillEntries(*changelog, 700);
    }

    this->setLogDirectory("./logs_crash");
    {
        auto copy_settings = settings;
        copy_settings.prefill_next_file = false;
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, copy_settings, /*force_serial=*/true);
        expectPrefillEntries(*changelog, 700);
    }
    EXPECT_EQ(profileEventValue(ProfileEvents::KeeperChangelogZeroTailTruncations), truncations_before);
}

/// A start with prefill finishes the last unfinished file the way a rotation does: the file has the last index that is in it in its name, so
/// `system.keeper_changelogs` is exact and `compact` is not blocked by a name that is longer than the content.
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileFinishedFileName)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    const auto settings = prefillSettings(/*rotate_interval=*/10);

    /// Three starts, each of them writes a few entries: changelog_1_3.bin, changelog_4_6.bin and the file that is active
    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, prefillSettings(10, /*prefill_next_file=*/false), /*force_serial=*/true);
        appendPrefillEntries(*changelog, 1, 3);
    }
    for (const auto & [first, last] : std::vector<std::pair<uint64_t, uint64_t>>{{4, 6}, {7, 8}})
    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
        appendPrefillEntries(*changelog, first, last);
    }

    ASSERT_TRUE(fs::exists("./logs/changelog_1_3.bin"));
    ASSERT_TRUE(fs::exists("./logs/changelog_4_6.bin"));
    ASSERT_TRUE(fs::exists("./logs/changelog_7_16.bin"));
    EXPECT_FALSE(fs::exists("./logs/changelog_1_10.bin"));
    EXPECT_FALSE(fs::exists("./logs/changelog_4_13.bin"));

    auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/false);
    expectPrefillEntries(*changelog, 8);

    /// The status of the finished files is exact
    for (const auto & [name, last_entry] :
         std::vector<std::pair<std::string, uint64_t>>{{"changelog_1_3.bin", 3}, {"changelog_4_6.bin", 6}, {"changelog_7_8.bin", 8}})
    {
        const auto status = changelogStatus(*changelog, name);
        ASSERT_TRUE(status.has_value()) << name;
        EXPECT_FALSE(status->active);
        EXPECT_EQ(status->to_log_index, last_entry) << name;
        EXPECT_EQ(status->last_entry_index, std::optional<uint64_t>(last_entry)) << name;
    }

    /// `compact` past the finished files removes them, and only them
    changelog->compact(6);
    assertFileDeleted("./logs/changelog_1_3.bin");
    assertFileDeleted("./logs/changelog_4_6.bin");
    EXPECT_TRUE(fs::exists("./logs/changelog_7_8.bin"));
    EXPECT_EQ(changelog->getStartIndex(), 7);
    EXPECT_EQ(changelog->size(), 2);
}

/// Files with records, then starts with prefill and no append: the empty file that a start leaves is removed by the next start, and
/// the next start still has a spare for the first file.
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileStartsWithoutAppend)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    const auto settings = prefillSettings(/*rotate_interval=*/10);

    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, prefillSettings(10, /*prefill_next_file=*/false), /*force_serial=*/true);
        appendPrefillEntries(*changelog, 1, 3);
    }

    for (size_t start = 0; start < 3; ++start)
    {
        SCOPED_TRACE("start " + std::to_string(start));

        const auto prefilled_before = prefilledFiles();
        {
            auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/start % 2 == 0);
            expectPrefillEntries(*changelog, 3);

            /// Each start has a prefilled file for its first file, also if the previous start left an empty one with the same name
            EXPECT_EQ(prefilledFiles(), prefilled_before + 1);
        }

        /// The closed file has no records and no zeros; it is the only file after changelog_1_3.bin
        EXPECT_EQ(changelogFiles("./logs").size(), 2u);
        EXPECT_EQ(fs::file_size("./logs/changelog_4_13.bin"), 0u);
    }

    auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
    appendPrefillEntries(*changelog, 4, 5);
    expectPrefillEntries(*changelog, 5);
}

/// The size of the first spare comes from the largest of the last files, not from the newest one: it can be small (a run with few
/// records), or it can still have the zeros of its spare (a crash).
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileFirstSpareSize)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    constexpr size_t mib = 1024 * 1024;
    const auto settings = prefillSettings(/*rotate_interval=*/5, /*prefill_next_file=*/true, /*compress_logs=*/false, 8 * mib);

    /// Three files of 5 entries of 300 KiB (1.5 MiB), and a newest file with one small entry
    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, prefillSettings(5, false, false, 8 * mib), /*force_serial=*/true);
        for (uint64_t i = 1; i <= 15; ++i)
            changelog->appendEntry(i, getLogEntry(std::string(300 * 1024, 'x'), i));
        ASSERT_TRUE(changelog->flush());
        changelog->appendEntry(16, prefillEntry(16));
        ASSERT_TRUE(changelog->flush());
    }
    /// The zeros that a crash leaves in a prefilled file: with them the newest file is the largest one
    appendBytes("./logs/changelog_16_20.bin", std::string(6 * mib, '\0'));

    /// 1.5 MiB * 9 / 8 is 1.69 MiB, which is rounded up to 2 MiB. The newest file would give 7 MiB with its zeros.
    auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
    ASSERT_TRUE(fs::exists("./logs/changelog_17_21.bin"));
    EXPECT_EQ(fs::file_size("./logs/changelog_17_21.bin"), 2 * mib);
}

/// The start finds no spare (the thread is paused, or it failed): the last unfinished file is continued, as without prefill, and a failed
/// preparer does not make the start wait for the whole bound.
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileContinuesLastFileWithoutSpare)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    for (const bool paused : {true, false})
    {
        SCOPED_TRACE(paused ? "the thread is paused" : "the thread fails");

        ChangelogDirTest test("./logs");
        this->setLogDirectory("./logs");

        {
            auto changelog = openZeroTailChangelog(this->log, this->keeper_context, prefillSettings(10, /*prefill_next_file=*/false), /*force_serial=*/true);
            appendPrefillEntries(*changelog, 1, 3);
        }
        const auto old_size = fs::file_size("./logs/changelog_1_10.bin");

        /// If the failed thread did not make the start give up, the start would wait for an hour: the test would not end.
        const auto settings = prefillSettings(
            10, /*prefill_next_file=*/true, /*compress_logs=*/false, 1024 * 1024, /*startup_wait_ms=*/paused ? 300 : 3600 * 1000);

        const char * failpoint = paused ? DB::FailPoints::keeper_changelog_prefill_before_write : DB::FailPoints::keeper_changelog_prefill_write_error;
        DB::FailPointInjection::enableFailPoint(failpoint);

        const auto prefilled_before = prefilledFiles();
        const auto not_ready_before = prefilledFilesNotReady();
        {
            auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
            SCOPE_EXIT(DB::FailPointInjection::disableFailPoint(failpoint));

            EXPECT_EQ(prefilledFiles(), prefilled_before);
            EXPECT_EQ(prefilledFilesNotReady(), not_ready_before + 1);

            /// The last file is continued
            expectPrefillEntries(*changelog, 3);
            appendPrefillEntries(*changelog, 4, 5);
            EXPECT_GT(fs::file_size("./logs/changelog_1_10.bin"), old_size);
            EXPECT_EQ(changelogFiles("./logs").size(), 1u);
        }
        DB::FailPointInjection::disableFailPoint(failpoint);

        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, prefillSettings(10, false), /*force_serial=*/true);
        expectPrefillEntries(*changelog, 5);
    }
}

/// `dropSpare` while a spare is being prepared: the thread stops, and the file is removed.
TEST(ChangelogPrefiller, PrefillDropSpareWhilePreparing)
{
    constexpr size_t mib = 1024 * 1024;

    ChangelogDirTest test("./logs");

    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_prefill_before_write);
    DB::ChangelogPrefiller prefiller(fs::absolute("./logs").string(), 8 * mib, 8 * mib, std::nullopt);
    SCOPE_EXIT(DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_prefill_before_write));

    /// The thread is in `prepare`
    DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_changelog_prefill_before_write);

    auto dropped = std::async(std::launch::async, [&] { return prefiller.dropSpare(); });
    EXPECT_EQ(dropped.wait_for(std::chrono::milliseconds(50)), std::future_status::timeout);

    DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_prefill_before_write);
    EXPECT_TRUE(dropped.get());

    EXPECT_FALSE(prefiller.isReady());
    EXPECT_FALSE(fs::exists(PREFILL_SPARE_FILE));

    /// It does not ask for a new spare, and `take` does
    EXPECT_FALSE(prefiller.take("taken.bin").has_value());
    waitUntilTrue([&] { return prefiller.isReady(); });
}

/// `ftruncate` of a prefilled file that has no records fails: the writer goes on.
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileNoRecordsTruncateFails)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    const auto settings = prefillSettings(/*rotate_interval=*/5);

    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, prefillSettings(5, false), /*force_serial=*/true);
        appendPrefillEntries(*changelog, 1, 3);
    }

    {
        /// The start has a prefilled file for the new entries. `write_at` makes the writer leave it without a record: the cut to 0 fails,
        /// which is a warning, and the file is marked as broken (it is removed by this `write_at` anyway, so only that nothing fails is
        /// seen here).
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
        ASSERT_TRUE(fs::exists("./logs/changelog_4_8.bin"));
        EXPECT_GT(fs::file_size("./logs/changelog_4_8.bin"), 0u);

        DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_finalize_truncate_error);
        SCOPE_EXIT(DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_finalize_truncate_error));
        changelog->writeAt(2, rewrittenEntry(2));
        ASSERT_TRUE(changelog->flush());
        EXPECT_EQ(changelog->size(), 2);
    }

    auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
    ASSERT_EQ(changelog->size(), 2);
    EXPECT_TRUE(sameEntry(changelog->entryAt(1), prefillEntry(1)));
    EXPECT_TRUE(sameEntry(changelog->entryAt(2), rewrittenEntry(2)));
}

/// A latest log disk that is not a local disk: no prefiller, no spare, whatever the setting says. (`force_sync` is off here, which is what
/// a non-local latest log disk allows.)
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileOffForNonLocalDisk)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    auto disk_settings = std::make_unique<DB::DiskEncryptedSettings>();
    disk_settings->wrapped_disk = std::make_shared<DB::DiskLocal>("LogDisk", "./logs");
    disk_settings->current_algorithm = DB::FileEncryption::Algorithm::AES_128_CTR;
    disk_settings->current_key = DB::SecretString(16, 'k');
    disk_settings->current_key_fingerprint = DB::FileEncryption::calculateKeyFingerprint(disk_settings->current_key);
    disk_settings->all_keys[disk_settings->current_key_fingerprint] = disk_settings->current_key;
    this->keeper_context->setLogDisk(std::make_shared<DB::DiskEncrypted>("EncryptedLogDisk", std::move(disk_settings)));

    auto settings = prefillSettings(/*rotate_interval=*/5);
    settings.force_sync = false;

    const auto prefilled_before = prefilledFiles();
    const auto not_ready_before = prefilledFilesNotReady();
    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
        EXPECT_FALSE(changelog->isPrefilledFileReadyForTests());
        appendPrefillEntries(*changelog, 1, 12);
        EXPECT_FALSE(fs::exists(PREFILL_SPARE_FILE));
        expectPrefillEntries(*changelog, 12);
    }

    EXPECT_EQ(prefilledFiles(), prefilled_before);
    EXPECT_EQ(prefilledFilesNotReady(), not_ready_before);

    auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
    expectPrefillEntries(*changelog, 12);
}

/// `force_sync` is not a gate: a local latest log disk is enough. The file of a rotation is a spare, and everything is read back.
TYPED_TEST(CoordinationChangelogTest, PrefillNextFileWithoutForceSync)
{
    if (this->enable_compression)
        GTEST_SKIP() << "test doesn't depend on the fixture's compression parameter; avoid running it twice";

    ChangelogDirTest test("./logs");
    this->setLogDirectory("./logs");
    auto settings = prefillSettings(/*rotate_interval=*/5);
    settings.force_sync = false;

    const auto prefilled_before = prefilledFiles();
    {
        auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/true);
        EXPECT_EQ(prefilledFiles(), prefilled_before + 1);

        appendPrefillEntries(*changelog, 1, 5);
        waitUntilTrue([&] { return changelog->isPrefilledFileReadyForTests(); });
        appendPrefillEntries(*changelog, 6, 7);
        EXPECT_EQ(prefilledFiles(), prefilled_before + 2);
        EXPECT_TRUE(endsWithZeroHeader("./logs/changelog_6_10.bin"));
        expectPrefillEntries(*changelog, 7);
    }

    EXPECT_FALSE(endsWithZeroHeader("./logs/changelog_6_10.bin"));
    EXPECT_FALSE(fs::exists(PREFILL_SPARE_FILE));

    auto changelog = openZeroTailChangelog(this->log, this->keeper_context, settings, /*force_serial=*/false);
    expectPrefillEntries(*changelog, 7);
}

#endif

#endif

TYPED_TEST(CoordinationChangelogTest, RotationAfterResumedChangelogStartsOnLatestDisk)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the disk placement of the writer is independent of compression";

    /// Startup resumes an incomplete changelog, and an empty changelog follows it on the latest log
    /// disk: the state after an interrupted rotation. Startup removes the empty changelog (see
    /// `removeAllLogsAfter`) and must not move it to the regular disk, so a rotation by size starts
    /// a new changelog at its first index on the latest log disk.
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
            EXPECT_FALSE(latest_disk->existsFile(String(empty_path)));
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

TYPED_TEST(CoordinationChangelogTest, FailedRetirementOfRecoveryCopyKeepsAppendUnwritten)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the retirement of recovery copies is independent of compression";

    /// The first append retires the retained recovery copy of a detached range, see
    /// `AppendRetiresRecoveryCopiesOfDetachedChangelogs`. If that fails, the entry is not written, and it
    /// must stay unwritten: a later flush must not report it durable, and a later append must not be
    /// written after it, leaving a gap in the changelog.
    ChangelogDirTest regular("./logs_failed_retirement_regular");
    ChangelogDirTest latest("./logs_failed_retirement_latest");
    ChangelogDirTest scratch("./logs_failed_retirement_scratch");
    DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
    auto latest_disk = std::make_shared<DetachSyncFailingDisk>("latest", latest.path);
    DB::DiskPtr scratch_disk = std::make_shared<DB::DiskLocal>("scratch", scratch.path);
    const DB::LogFileSettings settings{
        .force_sync = true,
        .compress_logs = false,
        .rotate_interval = 10,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view detached_path = "changelog_6_15.bin";

    this->keeper_context->setLogDisk(regular_disk);
    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t index = 1; index <= 5; ++index)
            writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), 1));
        writer.flush();
    }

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
        auto marker = DB::DiskPtr(latest_disk)->writeFile("tmp_" + String(detached_path));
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
        ASSERT_TRUE(latest_disk->existsFile(String(detached_path)));
        ASSERT_TRUE(recovered.flush());
        const auto durable_before = recovered.lastDurableIndex();

        latest_disk->remaining_failures = 1;
        recovered.appendEntry(6, getLogEntry("entry_6", 2));
        EXPECT_FALSE(recovered.flush());
        EXPECT_EQ(latest_disk->failed_syncs, 1);
        EXPECT_EQ(recovered.lastDurableIndex(), durable_before);

        /// A flush without new entries must not report the failed one either.
        EXPECT_FALSE(recovered.flush());
        EXPECT_EQ(recovered.lastDurableIndex(), durable_before);

        /// The next append would leave a gap.
        recovered.appendEntry(7, getLogEntry("entry_7", 2));
        EXPECT_FALSE(recovered.flush());
        EXPECT_EQ(recovered.lastDurableIndex(), durable_before);

        /// Rewriting the failed entry retries the retirement and succeeds.
        recovered.writeAt(6, getLogEntry("rewrite_6", 3));
        EXPECT_TRUE(recovered.flush());
        EXPECT_EQ(recovered.lastDurableIndex(), 6);
        EXPECT_FALSE(latest_disk->existsFile(String(detached_path)));
    }

    DB::Changelog restarted(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
    EXPECT_EQ(restarted.getNextEntryIndex(), 7);
    EXPECT_EQ(restarted.entryAt(5)->get_term(), 1);
    EXPECT_EQ(restarted.entryAt(6)->get_term(), 3);
}

TYPED_TEST(CoordinationChangelogTest, DiscardAllEntriesRetiresRecoveryCopies)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the retirement of recovery copies is independent of compression";

    /// Installing a snapshot whose history conflicts with the local log discards all entries. A retained
    /// recovery copy of a discarded range must go with them: otherwise it is the only changelog of its
    /// range on restart, and its discarded entries are replayed above the installed snapshot.
    ChangelogDirTest regular("./logs_discard_retained_copy_regular");
    ChangelogDirTest latest("./logs_discard_retained_copy_latest");
    DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    const DB::LogFileSettings settings{
        .force_sync = true,
        .compress_logs = false,
        .rotate_interval = 5,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view closed_path = "changelog_6_10.bin";

    this->keeper_context->setLogDisk(regular_disk);
    {
        DB::Changelog writer(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        writer.readChangelogAndInitWriter(0, 0);
        for (uint64_t index = 1; index <= 12; ++index)
            writer.appendEntry(index, getLogEntry("entry_" + std::to_string(index), index <= 5 ? 1 : 3));
        writer.flush();
    }
    ASSERT_TRUE(regular_disk->existsFile(String(closed_path)));

    /// A markerless duplicate of the closed range 6-10: startup selects the one on the latest disk and
    /// retains the one on the regular disk as a recovery copy.
    regular_disk->copyFile(String(closed_path), *latest_disk, String(closed_path), {});

    this->keeper_context->setLatestLogDisk(latest_disk);
    {
        DB::Changelog recovered(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        ASSERT_NO_THROW(recovered.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(recovered.getNextEntryIndex(), 13);
        ASSERT_TRUE(regular_disk->existsFile(String(closed_path)));

        /// The new log starts inside the discarded range, so the copy covers its first entries.
        recovered.discardAllEntries(7);
        EXPECT_FALSE(regular_disk->existsFile(String(closed_path)));
        EXPECT_FALSE(latest_disk->existsFile(String(closed_path)));
        /// The copy was never compared with the selected changelog, so it is archived, not removed.
        EXPECT_EQ(countDetachedFiles(regular.path), 1);
    }

    /// Nothing is appended after the discard, as when Keeper stops before the new log is written.
    DB::Changelog restarted(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(7, 0));
    EXPECT_EQ(restarted.getNextEntryIndex(), 8);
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

TYPED_TEST(CoordinationChangelogTest, FailedCleanupOfBackgroundMoveFailsDiscardAllEntries)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the move failure behavior is independent of compression";

    /// Installing a snapshot whose history conflicts with the local log discards all entries. A complete copy left
    /// on the destination disk by a failed move, whose removal failed too, is not known to the discard: removing
    /// the source would leave the copy, and restart would replay its discarded entries above the snapshot.
    ChangelogDirTest regular("./logs_failed_move_cleanup_discard_regular");
    ChangelogDirTest latest("./logs_failed_move_cleanup_discard_latest");
    auto regular_disk = std::make_shared<ChangelogSizeFailingDisk>("regular", regular.path);
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    const DB::LogFileSettings log_file_settings{
        .force_sync = false,
        .compress_logs = false,
        .rotate_interval = 5,
        .startup_read_max_streams = 4,
    };
    constexpr std::string_view first_path = "changelog_1_5.bin";
    constexpr std::string_view stale_path = "changelog_6_10.bin";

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

        /// The rotation after entry 10 copies the second changelog, but the validation of the copy and its
        /// removal fail, so a complete copy matching its move marker stays on the regular disk.
        regular_disk->remaining_failures = 1;
        regular_disk->remaining_remove_failures = 1;
        for (uint64_t index = 7; index <= 11; ++index)
            changelog.appendEntry(index, getLogEntry("entry_" + std::to_string(index), index <= 5 ? 1 : 3));
        changelog.flush();

        /// The discard must not proceed: it would remove the registered changelog and leave the stale copy.
        EXPECT_THROW(changelog.discardAllEntries(5), std::exception);
        EXPECT_EQ(regular_disk->failed_size_requests.load(), 1);
        EXPECT_EQ(regular_disk->failed_remove_requests.load(), 1);
        EXPECT_TRUE(regular_disk->existsFile(String(stale_path)));
        EXPECT_TRUE(latest_disk->existsFile(String(stale_path)));
    }

    {
        /// Keeper terminates after the failed discard. The log on disk is unchanged, so startup sees the conflict
        /// with the snapshot again, and the repeated discard retires the stale copy with the registered changelog.
        DB::Changelog restarted(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
        ASSERT_NO_THROW(restarted.readChangelogAndInitWriter(0, 0));
        EXPECT_EQ(restarted.getNextEntryIndex(), 12);
        restarted.discardAllEntries(5);
        /// The new changelog starts at 6 on the latest disk, with the name of the discarded one.
        EXPECT_FALSE(regular_disk->existsFile(String(stale_path)));
    }

    DB::Changelog restarted_again(this->log, log_file_settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(restarted_again.readChangelogAndInitWriter(5, 0));
    EXPECT_EQ(restarted_again.getNextEntryIndex(), 6);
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

TYPED_TEST(CoordinationChangelogTest, StartupKeepsSnapshotMoveMarkerOnSharedDisk)
{
    if (this->enable_compression)
        GTEST_SKIP() << "the inventory of move markers is independent of compression";

    /// Changelogs and snapshots can share a disk. The snapshot recovery keeps the marker of a retained snapshot
    /// recovery copy, and the changelog startup must not remove it as an orphan changelog marker.
    ChangelogDirTest logs("./logs_shared_snapshot_marker");
    DB::DiskPtr disk = std::make_shared<DB::DiskLocal>("shared", logs.path);
    this->keeper_context->setLogDisk(disk);
    this->keeper_context->setLatestLogDisk(disk);

    const std::string snapshot_path = "snapshot_10_copy.bin.zstd";
    for (const auto & path : {snapshot_path, "tmp_" + snapshot_path})
    {
        auto file = disk->writeFile(path);
        file->write("x", 1);
        file->finalize();
    }

    const DB::LogFileSettings settings{.force_sync = true, .compress_logs = false, .rotate_interval = 10};
    DB::Changelog changelog(this->log, settings, DB::FlushSettings(), DB::ReadAheadSettings{}, this->keeper_context);
    ASSERT_NO_THROW(changelog.readChangelogAndInitWriter(0, 0));
    EXPECT_TRUE(disk->existsFile(snapshot_path));
    EXPECT_TRUE(disk->existsFile("tmp_" + snapshot_path));
}

TEST(KeeperContextDisks, RejectsTwoPlainObjectStorageDisksOnOneLocation)
{
    getContext(); /// needed for the disk selector
    DB::registerDisks(/*global_skip_access_check=*/ true);
    SCOPE_EXIT({ DB::clearDiskRegistry(); });

    const auto initialize = [](const std::string & root, const std::string & second_endpoint)
    {
        Poco::AutoPtr<Poco::Util::MapConfiguration> config(new Poco::Util::MapConfiguration);
        config->setString("keeper_server.storage_path", root);
        for (const auto & [name, endpoint] : {std::pair{"plain_a", std::string("http://localhost:11111/bucket/keeper/")}, std::pair{"plain_b", second_endpoint}})
        {
            const auto prefix = fmt::format("storage_configuration.disks.{}", name);
            config->setString(prefix + ".type", "s3_plain");
            config->setString(prefix + ".endpoint", endpoint);
            config->setString(prefix + ".access_key_id", "test");
            config->setString(prefix + ".secret_access_key", "test");
            config->setBool(prefix + ".skip_access_check", true);
        }
        config->setString("keeper_server.log_storage_disk", "plain_a");
        config->setString("keeper_server.old_log_storage_disk", "plain_b");
        DB::PlacementInfo::PlacementInfo::instance().initialize(*config);
        DB::KeeperContext keeper_context(true, std::make_shared<DB::CoordinationSettings>());
        keeper_context.initialize(*config, nullptr);
    };

    ChangelogDirTest root("./keeper_context_plain_disks");

    /// Two `s3_plain` disks on one bucket and key prefix list the same objects, which Keeper would take
    /// for two copies of every changelog.
    try
    {
        initialize(root.path, "http://localhost:11111/bucket/keeper");
        FAIL() << "Expected an exception";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_NE(e.message().find("in the same location"), std::string::npos) << e.message();
    }

    EXPECT_NO_THROW(initialize(root.path, "http://localhost:11111/bucket/old_keeper/"));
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
