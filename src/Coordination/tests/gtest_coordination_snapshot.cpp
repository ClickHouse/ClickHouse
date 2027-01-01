#include "config.h"

#if USE_NURAFT
#include <Coordination/tests/gtest_coordination_common.h>

#include <Coordination/KeeperCommon.h>
#include <Coordination/KeeperLogStore.h>
#include <Coordination/KeeperSnapshotManager.h>
#include <Coordination/KeeperStateMachine.h>
#include <Coordination/KeeperStateManager.h>
#include <Coordination/ReadBufferFromNuraftBuffer.h>
#include <Coordination/WriteBufferFromNuraftBuffer.h>
#include <Coordination/SnapshotableHashTable.h>
#include <Coordination/KeeperStorage.h>

#include <IO/CompressionMethod.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <IO/copyData.h>

#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Common/tests/gtest_global_context.h>

#include <Disks/DiskLocal.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Local/MetadataStorageFromDisk.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Plain/MetadataStorageFromPlainObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <Disks/DiskObjectStorage/Replication/ClusterConfiguration.h>
#include <Disks/DiskObjectStorage/Replication/ObjectStorageRouter.h>
#include <Disks/LocalDirectorySyncGuard.h>

#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadBufferFromFileDecorator.h>
#include <IO/ReadSettings.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteBufferFromFileDecorator.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>

#include <Poco/Util/MapConfiguration.h>

#include <base/scope_guard.h>
#include <pcg_random.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <future>
#include <limits>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <thread>
#include <vector>
#include <unistd.h>

namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

namespace DB::CoordinationSetting
{
    extern const CoordinationSettingsBool compress_snapshots_with_zstd_format;
    extern const CoordinationSettingsUInt64 disk_move_retries_during_init;
    extern const CoordinationSettingsUInt64 disk_move_retries_wait_ms;
    extern const CoordinationSettingsUInt64 snapshot_load_threads;
    extern const CoordinationSettingsUInt64 snapshot_nodes_per_chunk;
    extern const CoordinationSettingsUInt64 snapshot_zstd_window_log;
    extern const CoordinationSettingsUInt64 snapshot_transfer_chunk_size;
    extern const CoordinationSettingsBool snapshot_transfer_remote_disk_streaming;
}

namespace DB::FailPoints
{
    extern const char keeper_changelog_removed_from_disk_set[];
}

namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

namespace ProfileEvents
{
    extern const Event KeeperReadSnapshotStreamingSeeks;
    extern const Event KeeperSnapshotApplys;
    extern const Event KeeperSnapshotApplyMicroseconds;
}

namespace
{

struct SnapshotInventoryLatch
{
    void arriveAndWait()
    {
        std::unique_lock lock(mutex);
        const size_t count = ++arrivals;
        if (count == 2)
            cv.notify_all();
        else if (!cv.wait_for(lock, std::chrono::seconds(30), [&] { return arrivals.load() >= 2; }))
            throw std::runtime_error("Timed out waiting for parallel snapshot inventory");
    }

    std::atomic<size_t> arrivals{0};
    std::mutex mutex;
    std::condition_variable cv;
};

class SnapshotInventoryLatchDisk final : public DB::DiskLocal
{
public:
    SnapshotInventoryLatchDisk(
        const String & disk_name,
        const String & path,
        std::shared_ptr<SnapshotInventoryLatch> latch_)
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
    std::shared_ptr<SnapshotInventoryLatch> latch;
};
enum class SnapshotDiskFailureMode
{
    OpenFileAfterCreate,
    SyncFile,
    SyncFileAndCleanupDataFileRemoveFailure,
    RemoveFileOnce,
};

class ThrowingSnapshotWriteBuffer : public DB::WriteBufferFromFileDecorator
{
public:
    explicit ThrowingSnapshotWriteBuffer(std::unique_ptr<DB::WriteBuffer> impl_)
        : DB::WriteBufferFromFileDecorator(std::move(impl_))
    {
    }

    void sync() override
    {
        /// Production snapshot paths call `finalize` before `sync`; this injects a failure after pending bytes are flushed.
        throw std::runtime_error("Injected snapshot sync failure");
    }
};

/// Snapshot files carry unique `snapshot_<idx>_<uuid>` names, so failure injection
/// matches by path prefix (e.g. "snapshot_50_" or "tmp_snapshot_52_"). A data-file
/// prefix does not match its `tmp_` marker, preserving selectivity.
class ThrowingSnapshotDisk : public DB::DiskLocal
{
public:
    ThrowingSnapshotDisk(
        const std::string & disk_name,
        const std::string & disk_path,
        std::string fail_path_prefix_,
        SnapshotDiskFailureMode failure_mode_)
        : DB::DiskLocal(disk_name, disk_path)
        , fail_path_prefix(std::move(fail_path_prefix_))
        , failure_mode(failure_mode_)
    {
    }

    void disarm()
    {
        failure_enabled = false;
    }

    void arm()
    {
        failure_enabled = true;
    }

    void setFailPathPrefix(std::string p)
    {
        fail_path_prefix = std::move(p);
    }

    std::unique_ptr<DB::WriteBufferFromFileBase> writeFile(
        const String & path,
        size_t buf_size,
        DB::WriteMode mode,
        const DB::WriteSettings & settings) override
    {
        auto inner = DB::DiskLocal::writeFile(path, buf_size, mode, settings);

        if (failure_enabled && path.starts_with(fail_path_prefix) && failure_mode == SnapshotDiskFailureMode::OpenFileAfterCreate)
            throw std::runtime_error("Injected snapshot open failure");

        if (failure_enabled
            && path.starts_with(fail_path_prefix)
            && (failure_mode == SnapshotDiskFailureMode::SyncFile
                || failure_mode == SnapshotDiskFailureMode::SyncFileAndCleanupDataFileRemoveFailure))
            return std::make_unique<ThrowingSnapshotWriteBuffer>(std::move(inner));

        return inner;
    }

    void removeFile(const String & path) override
    {
        if (failure_enabled && path.starts_with(fail_path_prefix) && failure_mode == SnapshotDiskFailureMode::RemoveFileOnce && !remove_failed)
        {
            remove_failed = true;
            throw std::runtime_error("Injected snapshot remove failure");
        }

        DB::DiskLocal::removeFile(path);
    }

    void removeFileIfExists(const String & path) override
    {
        if (failure_enabled
            && path.starts_with(fail_path_prefix)
            && failure_mode == SnapshotDiskFailureMode::SyncFileAndCleanupDataFileRemoveFailure
            && !remove_if_exists_failed)
        {
            remove_if_exists_failed = true;
            throw std::runtime_error("Injected snapshot remove-if-exists failure");
        }

        DB::DiskLocal::removeFileIfExists(path);
    }

private:
    std::string fail_path_prefix;
    SnapshotDiskFailureMode failure_mode;
    bool failure_enabled = true;
    bool remove_failed = false;
    bool remove_if_exists_failed = false;
};

struct BlockingSnapshotWriteState
{
    std::mutex mutex;
    std::condition_variable cv;
    bool blocked = false;
    bool released = false;
    size_t sync_calls = 0;

    bool waitUntilBlocked(std::chrono::milliseconds timeout)
    {
        std::unique_lock lock(mutex);
        return cv.wait_for(lock, timeout, [&] { return blocked; });
    }

    void release()
    {
        {
            std::lock_guard lock(mutex);
            released = true;
        }
        cv.notify_all();
    }

    size_t getSyncCalls()
    {
        std::lock_guard lock(mutex);
        return sync_calls;
    }
};

class BlockingSnapshotWriteBuffer : public DB::WriteBufferFromFileDecorator
{
public:
    BlockingSnapshotWriteBuffer(std::unique_ptr<DB::WriteBuffer> impl_, std::shared_ptr<BlockingSnapshotWriteState> state_)
        : DB::WriteBufferFromFileDecorator(std::move(impl_))
        , state(std::move(state_))
    {
    }

    void sync() override
    {
        {
            std::unique_lock lock(state->mutex);
            ++state->sync_calls;
            state->blocked = true;
            state->cv.notify_all();
            state->cv.wait(lock, [&] { return state->released; });
        }

        DB::WriteBufferFromFileDecorator::sync();
    }

private:
    std::shared_ptr<BlockingSnapshotWriteState> state;
};

class BlockingSnapshotDisk : public DB::DiskLocal
{
public:
    BlockingSnapshotDisk(
        const std::string & disk_name,
        const std::string & disk_path,
        std::string block_path_prefix_,
        std::shared_ptr<BlockingSnapshotWriteState> state_)
        : DB::DiskLocal(disk_name, disk_path)
        , block_path_prefix(std::move(block_path_prefix_))
        , state(std::move(state_))
    {
    }

    std::unique_ptr<DB::WriteBufferFromFileBase> writeFile(
        const String & path,
        size_t buf_size,
        DB::WriteMode mode,
        const DB::WriteSettings & settings) override
    {
        auto inner = DB::DiskLocal::writeFile(path, buf_size, mode, settings);
        if (path.starts_with(block_path_prefix))
        {
            bool expected = true;
            /// Wrap only the FIRST matching write (atomic: reached from two threads): in the
            /// same-index race tests both sides write `snapshot_<idx>_*` files and wrapping the
            /// receive too would deadlock (it blocks in sync() holding snapshots_lock).
            if (armed.compare_exchange_strong(expected, false))
                return std::make_unique<BlockingSnapshotWriteBuffer>(std::move(inner), state);
        }
        return inner;
    }

private:
    std::string block_path_prefix;
    std::shared_ptr<BlockingSnapshotWriteState> state;
    std::atomic_bool armed{true};
};

/// Records, for every removeFile(), which directories held a live sync guard at that moment.
/// Delegates to DiskLocal, so a genuine directory fsync still happens.
class DirSyncCountingDisk : public DB::DiskLocal
{
public:
    DirSyncCountingDisk(const std::string & disk_name, const std::string & disk_path)
        : DB::DiskLocal(disk_name, disk_path)
    {
    }

    DB::SyncGuardPtr getDirectorySyncGuard(const String & path) const override
    {
        auto inner = DB::DiskLocal::getDirectorySyncGuard(path);
        /// Only a real underlying guard fsyncs, so a null one must not count as live.
        if (!inner)
            return nullptr;
        ++live_guards[path];
        return std::make_unique<TrackedGuard>(*this, path, std::move(inner));
    }

    void removeFile(const String & path) override
    {
        removals.push_back({path, liveGuardPaths()});
        DB::DiskLocal::removeFile(path);
    }

    void removeFileIfExists(const String & path) override
    {
        removals.push_back({path, liveGuardPaths()});
        DB::DiskLocal::removeFileIfExists(path);
    }

    struct Removal
    {
        std::string path;
        std::set<std::string> live_guard_paths;
    };

    const std::vector<Removal> & removalLog() const { return removals; }

    /// Directories that currently hold an undestroyed guard.
    std::set<std::string> liveGuardPaths() const
    {
        std::set<std::string> result;
        for (const auto & [path, count] : live_guards)
            if (count > 0)
                result.insert(path);
        return result;
    }

private:
    /// Decrements the live count when the guard the production code holds goes out of scope, so
    /// the test can tell "acquired and still held" from "acquired and already released".
    class TrackedGuard final : public DB::ISyncGuard
    {
    public:
        TrackedGuard(const DirSyncCountingDisk & disk_, std::string path_, DB::SyncGuardPtr inner_)
            : disk(disk_), path(std::move(path_)), inner(std::move(inner_))
        {
        }

        ~TrackedGuard() override { --disk.live_guards[path]; }

    private:
        const DirSyncCountingDisk & disk;
        std::string path;
        DB::SyncGuardPtr inner;
    };

    mutable std::map<std::string, int> live_guards;
    std::vector<Removal> removals;
};

/// All persisted snapshot names are unique (snapshot_<idx>_<uuid>.bin[.zstd]) — tests
/// locate files by parsed index instead of literal names.
/// With `include_tmp_markers` the result also counts `tmp_` marker files for the index.
std::vector<std::string> snapshotFilesForIdx(const std::string & dir, uint64_t idx, bool include_tmp_markers = false)
{
    std::vector<std::string> result;
    for (const auto & entry : fs::directory_iterator(dir))
    {
        std::string name = entry.path().filename().string();
        if (name.starts_with(DB::tmp_keeper_file_prefix))
        {
            if (!include_tmp_markers)
                continue;
            name = name.substr(DB::tmp_keeper_file_prefix.size());
        }
        if (!name.starts_with("snapshot_"))
            continue;
        if (DB::getLogIdxFromSnapshotPath(name) == idx)
            result.push_back(entry.path().filename().string());
    }
    return result;
}

nuraft::ptr<nuraft::buffer> serializeSnapshotWithZstdLevel(
    const DB::KeeperStorageSnapshot & snapshot,
    const DB::KeeperContextPtr & keeper_context,
    int compression_level)
{
    auto writer = std::make_unique<DB::WriteBufferFromNuraftBuffer>();
    auto * buffer_writer = writer.get();
    auto compressed_writer = DB::wrapWriteBufferWithCompressionMethod(
        std::move(writer), DB::CompressionMethod::Zstd, compression_level);
    DB::KeeperStorageSnapshot::serialize(snapshot, *compressed_writer, keeper_context);
    compressed_writer->finalize();
    return buffer_writer->getBuffer();
}

bool nuraftBuffersEqual(const nuraft::ptr<nuraft::buffer> & lhs, const nuraft::ptr<nuraft::buffer> & rhs)
{
    return lhs->size() == rhs->size() && std::memcmp(lhs->data_begin(), rhs->data_begin(), lhs->size()) == 0;
}

template <typename Manager>
void assertNoSnapshotArtifactsAndNoRegistration(Manager & manager, const std::string & dir, uint64_t idx)
{
    EXPECT_TRUE(snapshotFilesForIdx(dir, idx).empty());
    EXPECT_TRUE(snapshotFilesForIdx(dir, idx, /*include_tmp_markers=*/true).empty());
    EXPECT_EQ(manager.totalSnapshots(), 0);
    EXPECT_EQ(manager.getLatestSnapshotIndex(), 0);
    EXPECT_EQ(manager.getLatestSnapshotInfo(), nullptr);
}

struct IntNode
{
    int value;
    IntNode(int value_) : value(value_) { } /// NOLINT(google-explicit-constructor)
    IntNode copyFromSnapshotNode() { return *this; }
    [[nodiscard]] [[maybe_unused]] UInt64 sizeInBytes() const { return sizeof value; }
    [[maybe_unused]] bool operator==(const int & rhs) const { return value == rhs; }
    [[maybe_unused]] bool operator!=(const int & rhs) const { return rhs != this->value; }
};

}

TEST(ACLMapTest, OverflowWraparound)
{
    DB::ACLMap acl_map;

    auto id1 = acl_map.convertACLs({{1, "digest", "user1:pwd"}});
    EXPECT_EQ(id1, 1);

    /// Push max_acl_id to UINT32_MAX so the next allocation is at the boundary
    acl_map.addMapping(std::numeric_limits<DB::ACLId>::max() - 1, {{1, "digest", "placeholder"}});

    auto id2 = acl_map.convertACLs({{1, "digest", "user2:pwd"}});
    EXPECT_EQ(id2, std::numeric_limits<DB::ACLId>::max());

    auto id3 = acl_map.convertACLs({{1, "digest", "user3:pwd"}});
    EXPECT_EQ(id3, 2);

    /// Restore the mappings, including the maximum ID, as a snapshot does.
    DB::ACLMap restored;
    for (const auto & [id, acls] : acl_map.getMapping())
        restored.addMapping(id, acls);
    EXPECT_EQ(restored.convertACLs({{1, "digest", "user2:pwd"}}), std::numeric_limits<DB::ACLId>::max());
    auto id4 = restored.convertACLs({{1, "digest", "user4:pwd"}});
    EXPECT_NE(id4, 0);
    EXPECT_NE(id4, std::numeric_limits<DB::ACLId>::max());
}

TEST(ACLMapTest, RemoveUnusedACLs)
{
    DB::ACLMap acl_map;

    /// Simulate snapshot deserialization: mappings are added with usage counter 0.
    acl_map.addMapping(1, {{1, "digest", "used:pwd"}});
    acl_map.addMapping(2, {{1, "digest", "unused:pwd"}});
    acl_map.addMapping(3, {{1, "digest", "also_used:pwd"}});

    /// Simulate reading nodes that reference only ids 1 and 3.
    acl_map.addUsage(1);
    acl_map.addUsage(3);
    acl_map.addUsage(3);

    acl_map.removeUnusedACLs();

    /// Only the referenced ACLs (ids 1 and 3) remain.
    auto mapping = acl_map.getMapping();
    EXPECT_EQ(mapping.size(), 2);

    bool has1 = false;
    bool has2 = false;
    bool has3 = false;
    for (const auto & [id, acls] : mapping)
    {
        has1 |= (id == 1);
        has2 |= (id == 2);
        has3 |= (id == 3);
    }
    EXPECT_TRUE(has1);
    EXPECT_FALSE(has2);
    EXPECT_TRUE(has3);

    /// Referenced ACLs keep their content.
    EXPECT_EQ(acl_map.convertNumber(1), (Coordination::ACLs{{1, "digest", "used:pwd"}}));
    EXPECT_EQ(acl_map.convertNumber(3), (Coordination::ACLs{{1, "digest", "also_used:pwd"}}));

    /// The unused ACL was also removed from the ACL-to-number map, so converting the same ACLs
    /// allocates a fresh id instead of returning the old (now dangling) one.
    auto new_id = acl_map.convertACLs({{1, "digest", "unused:pwd"}});
    EXPECT_NE(new_id, 2);
    EXPECT_EQ(acl_map.convertNumber(new_id), (Coordination::ACLs{{1, "digest", "unused:pwd"}}));
}

/// The ACL map and the ACL ids of a snapshot come from disk or from the leader: an inconsistency is corrupted data.
TEST(ACLMapTest, InconsistentSnapshotInputIsCorruptedData)
{
    const auto expect_corrupted_data = [](const char * what, const std::function<void(DB::ACLMap &)> & load)
    {
        SCOPED_TRACE(what);
        DB::ACLMap acl_map;
        acl_map.addMapping(1, {{1, "digest", "user1:pwd"}});
        try
        {
            load(acl_map);
            ADD_FAILURE() << "Expected CORRUPTED_DATA";
        }
        catch (const DB::Exception & e)
        {
            EXPECT_EQ(e.code(), DB::ErrorCodes::CORRUPTED_DATA) << e.message();
        }
    };

    expect_corrupted_data("addUsage of an unknown id", [](DB::ACLMap & acl_map) { acl_map.addUsage(2); });
    expect_corrupted_data("addUsage with a count of an unknown id", [](DB::ACLMap & acl_map) { acl_map.addUsage(2, 3); });
    expect_corrupted_data("addMapping of a mapped id", [](DB::ACLMap & acl_map) { acl_map.addMapping(1, {{1, "digest", "user2:pwd"}}); });
    expect_corrupted_data("addMapping of mapped ACLs", [](DB::ACLMap & acl_map) { acl_map.addMapping(2, {{1, "digest", "user1:pwd"}}); });

    /// The usage of a mapped id is counted, so the mapping is kept.
    DB::ACLMap acl_map;
    acl_map.addMapping(1, {{1, "digest", "user1:pwd"}});
    acl_map.addUsage(1);
    acl_map.addUsage(1, 3);
    acl_map.removeUnusedACLs();
    EXPECT_EQ(acl_map.convertNumber(1), (Coordination::ACLs{{1, "digest", "user1:pwd"}}));
}

TEST_P(CoordinationTest, SnapshotableHashMapSimple)
{
    DB::SnapshotableHashTable<IntNode> hello;
    EXPECT_TRUE(hello.insert("hello", 5).second);
    EXPECT_TRUE(hello.contains("hello"));
    EXPECT_EQ(hello.getValue("hello"), 5);
    EXPECT_FALSE(hello.insert("hello", 145).second);
    EXPECT_EQ(hello.getValue("hello"), 5);
    hello.updateValue("hello", [](IntNode & value) { value = 7; });
    EXPECT_EQ(hello.getValue("hello"), 7);
    EXPECT_EQ(hello.size(), 1);
    EXPECT_TRUE(hello.erase("hello"));
    EXPECT_EQ(hello.size(), 0);
}

TEST_P(CoordinationTest, SnapshotableHashMapTrySnapshot)
{
    DB::SnapshotableHashTable<IntNode> map_snp;
    EXPECT_TRUE(map_snp.insert("/hello", 7).second);
    EXPECT_FALSE(map_snp.insert("/hello", 145).second);
    auto view = map_snp.issueReadView();
    EXPECT_FALSE(map_snp.insert("/hello", 145).second);
    map_snp.updateValue("/hello", [](IntNode & value) { value = 554; });
    EXPECT_EQ(map_snp.getValue("/hello"), 554);
    EXPECT_EQ(map_snp.listSize(), 2);
    EXPECT_EQ(map_snp.size(), 1);

    auto itr = map_snp.begin();
    EXPECT_EQ(itr->key, "/hello");
    EXPECT_EQ(itr->value, 7);
    EXPECT_EQ(itr->isActiveInMap(), false);
    itr = std::next(itr);
    EXPECT_EQ(itr->key, "/hello");
    EXPECT_EQ(itr->value, 554);
    EXPECT_EQ(itr->isActiveInMap(), true);
    itr = std::next(itr);
    EXPECT_EQ(itr, map_snp.end());
    for (int i = 0; i < 5; ++i)
    {
        EXPECT_TRUE(map_snp.insert("/hello" + std::to_string(i), i).second);
    }
    EXPECT_EQ(map_snp.getValue("/hello3"), 3);

    EXPECT_EQ(map_snp.listSize(), 7);
    EXPECT_EQ(map_snp.size(), 6);
    itr = std::next(map_snp.begin(), 2);
    for (size_t i = 0; i < 5; ++i)
    {
        EXPECT_EQ(itr->key, "/hello" + std::to_string(i));
        EXPECT_EQ(itr->value, i);
        EXPECT_EQ(itr->isActiveInMap(), true);
        itr = std::next(itr);
    }

    EXPECT_TRUE(map_snp.erase("/hello3"));
    EXPECT_TRUE(map_snp.erase("/hello2"));

    EXPECT_EQ(map_snp.listSize(), 7);
    EXPECT_EQ(map_snp.size(), 4);
    itr = std::next(map_snp.begin(), 2);
    for (size_t i = 0; i < 5; ++i)
    {
        EXPECT_EQ(itr->key, "/hello" + std::to_string(i));
        EXPECT_EQ(itr->value, i);
        EXPECT_EQ(itr->isActiveInMap(), i != 3 && i != 2);
        itr = std::next(itr);
    }
    map_snp.retireReadView(std::move(view));

    EXPECT_EQ(map_snp.listSize(), 4);
    EXPECT_EQ(map_snp.size(), 4);
    itr = map_snp.begin();
    EXPECT_EQ(itr->key, "/hello");
    EXPECT_EQ(itr->value, 554);
    EXPECT_EQ(itr->isActiveInMap(), true);
    itr = std::next(itr);
    EXPECT_EQ(itr->key, "/hello0");
    EXPECT_EQ(itr->value, 0);
    EXPECT_EQ(itr->isActiveInMap(), true);
    itr = std::next(itr);
    EXPECT_EQ(itr->key, "/hello1");
    EXPECT_EQ(itr->value, 1);
    EXPECT_EQ(itr->isActiveInMap(), true);
    itr = std::next(itr);
    EXPECT_EQ(itr->key, "/hello4");
    EXPECT_EQ(itr->value, 4);
    EXPECT_EQ(itr->isActiveInMap(), true);
    itr = std::next(itr);
    EXPECT_EQ(itr, map_snp.end());
}

TEST_P(CoordinationTest, SnapshotableHashMapDataSize)
{
    /// int
    DB::SnapshotableHashTable<IntNode> hello;
    EXPECT_EQ(hello.getApproximateDataSize(), 0);

    hello.insert("hello", 1);
    EXPECT_EQ(hello.getApproximateDataSize(), 9);
    hello.updateValue("hello", [](IntNode & value) { value = 2; });
    EXPECT_EQ(hello.getApproximateDataSize(), 9);
    hello.insertOrReplace("hello", 3);
    EXPECT_EQ(hello.getApproximateDataSize(), 9);

    hello.erase("hello");
    EXPECT_EQ(hello.getApproximateDataSize(), 0);

    hello.clear();
    EXPECT_EQ(hello.getApproximateDataSize(), 0);

    /// Insert a node, then issue a read view so the node is captured by it.
    hello.insert("hello", 1);
    EXPECT_EQ(hello.getApproximateDataSize(), 9);
    auto hello_view = hello.issueReadView();
    hello.updateValue("hello", [](IntNode & value) { value = 2; });
    EXPECT_EQ(hello.getApproximateDataSize(), 18);
    /// The node was already updated (version > the view's pinned version),
    /// so insertOrReplace does not create another snapshot copy.
    hello.insertOrReplace("hello", 1);
    EXPECT_EQ(hello.getApproximateDataSize(), 18);

    /// Retiring the view drains the outdated nodes.
    hello.retireReadView(std::move(hello_view));
    EXPECT_EQ(hello.getApproximateDataSize(), 9);

    /// Issue a new view to test erase keeping outdated nodes.
    hello_view = hello.issueReadView();
    hello.erase("hello");
    EXPECT_EQ(hello.getApproximateDataSize(), 9);

    hello.retireReadView(std::move(hello_view));
    EXPECT_EQ(hello.getApproximateDataSize(), 0);

    /// Node
    using Node = DB::KeeperMemNode;
    DB::SnapshotableHashTable<Node> world;
    Node n1;
    n1.setData("1234");
    Node n2;
    n2.setData("123456");
    n2.addChild("c");

    /// Note: Below, we check in many cases only that getApproximateDataSize() > 0. This is because
    ///       the SnapshotableHashTable's approximate data size includes Node's `sizeInBytes`, which
    ///       includes `CompactChildrenSet::heapSizeInBytes` (0 for nodes with 0-1 children,
    ///       approximate for nodes with 2+ children). The approximate size is only used for
    ///       statistics accounting, so this should be okay.

    world.insert("world", n1);
    EXPECT_GT(world.getApproximateDataSize(), 0);
    world.updateValue("world", [&](Node & value) { value = n2; });
    EXPECT_GT(world.getApproximateDataSize(), 0);

    world.erase("world");
    EXPECT_EQ(world.getApproximateDataSize(), 0);

    world.insert("world", n1);
    EXPECT_GT(world.getApproximateDataSize(), 0);
    auto world_view = world.issueReadView();
    world.updateValue("world", [&](Node & value) { value = n2; });
    EXPECT_GT(world.getApproximateDataSize(), 0);

    /// Erase while a view is outstanding — outdated nodes stay in list.
    world.erase("world");
    EXPECT_GT(world.getApproximateDataSize(), 0);

    world.retireReadView(std::move(world_view));
    EXPECT_EQ(world.getApproximateDataSize(), 0);
}

TEST_P(CoordinationTest, SnapshotableHashMapOverlappingViews)
{
    DB::SnapshotableHashTable<IntNode> map;

    auto empty_view = map.issueReadView();
    EXPECT_EQ(empty_view->prefixSize(), 0);
    EXPECT_EQ(empty_view->nodeCount(), 0);
    EXPECT_TRUE(empty_view->begin() == empty_view->end());
    map.retireReadView(std::move(empty_view));

    map.insert("/a", 1);
    map.insert("/b", 2);
    map.insert("/c", 3);

    auto view1 = map.issueReadView();

    map.updateValue("/b", [](IntNode & v) { v = 20; });
    map.erase("/c");
    map.insert("/d", 4);

    auto view2 = map.issueReadView();

    /// Update then erase: all "/b" copies share one key allocation; the erase marks the
    /// last copy as its unique freer.
    map.updateValue("/b", [](IntNode & v) { v = 200; });
    map.erase("/b");
    map.erase("/a");

    auto view3 = map.issueReadView();

    auto collect = [](const auto & view)
    {
        std::map<std::string, int> result;
        for (const auto & elem : view)
            result.emplace(elem.key, elem.value.value);
        return result;
    };

    using Expected = std::map<std::string, int>;
    EXPECT_EQ(collect(*view1), (Expected{{"/a", 1}, {"/b", 2}, {"/c", 3}}));
    EXPECT_EQ(collect(*view2), (Expected{{"/a", 1}, {"/b", 20}, {"/d", 4}}));
    EXPECT_EQ(collect(*view3), (Expected{{"/d", 4}}));
    EXPECT_EQ(view3->prefixSize(), 6);
    EXPECT_EQ(view3->nodeCount(), 1);

    map.erase("/d");

    /// Every element of view4's prefix is invisible to it: the leading skip must exhaust the view.
    auto view4 = map.issueReadView();
    EXPECT_EQ(view4->prefixSize(), 6);
    EXPECT_EQ(view4->nodeCount(), 0);
    EXPECT_TRUE(view4->begin() == view4->end());

    /// Erase then re-create: the new "/c" gets a fresh key allocation.
    map.insert("/c", 30);

    /// Retire out of order; garbage is drained only at the last retire.
    map.retireReadView(std::move(view2));
    EXPECT_GT(map.listSize(), map.size());
    EXPECT_EQ(collect(*view1), (Expected{{"/a", 1}, {"/b", 2}, {"/c", 3}}));
    EXPECT_EQ(collect(*view3), (Expected{{"/d", 4}}));
    map.retireReadView(std::move(view1));
    map.retireReadView(std::move(view4));
    map.retireReadView(std::move(view3));

    EXPECT_EQ(map.size(), 1);
    EXPECT_EQ(map.listSize(), 1);
    EXPECT_EQ(map.getValue("/c"), 30);
}

TEST_P(CoordinationTestWithCompression, TestStorageSnapshotSimple)
{
    ChangelogDirTest test("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;

    /// Set ACLs on nodes to verify acl_id round-trips through V7 snapshots
    auto acl_id1 = storage.acl_map.convertACLs({{31, "world", "anyone"}});
    auto acl_id2 = storage.acl_map.convertACLs({{1, "digest", "user1:pwd"}});

    addNode(storage, "/hello1", "world", 1, acl_id1);
    addNode(storage, "/hello2", "somedata", 3, acl_id2);
    /// A non-ephemeral node carrying a large seq_num to verify int64 seq_num round-trips through V7
    /// snapshots (ephemeral nodes always report seq_num 0, so this can't reuse /hello1 or /hello2).
    const int64_t large_seq_num = static_cast<int64_t>(std::numeric_limits<int32_t>::max()) + 100;
    DB::KeeperNodeStats stats;
    ASSERT_TRUE(storage.nodes_storage->getCommittedNodeSimple("/", &stats, /*out_data=*/nullptr));
    stats.setSeqNum(large_seq_num);
    storage.nodes_storage->updateCommittedNode("/", &stats, /*new_data=*/std::nullopt, /*out_digest=*/nullptr);
    storage.session_id_counter = 5;
    TSA_SUPPRESS_WARNING_FOR_WRITE(storage.zxid) = 2;
    storage.committed_ephemerals[3] = {"/hello2"};
    storage.committed_ephemerals[1] = {"/hello1"};
    storage.getSessionID(130);
    storage.getSessionID(130);

    DB::KeeperStorageSnapshot snapshot(&storage, 2, nullptr, DB::SnapshotVersion::V7);

    EXPECT_EQ(snapshot.snapshot_meta->get_last_log_idx(), 2);
    EXPECT_EQ(snapshot.session_id, 7);
    EXPECT_EQ(snapshot.view->getNodeCount(), 4 + this->keeper_context->getSystemNodesWithData().size());
    EXPECT_EQ(snapshot.session_and_timeout.size(), 2);

    auto buf = manager.serializeSnapshotToBuffer(snapshot);
    manager.serializeSnapshotBufferToDisk(*buf, 2);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 2).size(), 1);

    auto debuf = manager.deserializeSnapshotBufferFromDisk(2);

    auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /*initialize_system_nodes=*/ false);
    manager.deserializeSnapshotFromBuffer(debuf, *restored_storage);

    EXPECT_EQ(restored_storage->getStorageStats().nodes_count, 4 +  + this->keeper_context->getSystemNodesWithData().size());
    EXPECT_EQ(restored_storage->nodes_storage->listCommittedChildrenNames("/").size(), 3);
    EXPECT_EQ(restored_storage->nodes_storage->listCommittedChildrenNames("/hello1").size(), 0);
    EXPECT_EQ(restored_storage->nodes_storage->listCommittedChildrenNames("/hello2").size(), 0);

    EXPECT_EQ(committedNodeData(*restored_storage, "/"), "");
    EXPECT_EQ(committedNodeData(*restored_storage, "/hello1"), "world");
    EXPECT_EQ(committedNodeData(*restored_storage, "/hello2"), "somedata");
    EXPECT_EQ(restored_storage->session_id_counter, 7);
    EXPECT_EQ(restored_storage->getZXID(), 2);
    EXPECT_EQ(restored_storage->committed_ephemerals.size(), 2);
    EXPECT_EQ(restored_storage->committed_ephemerals[3].size(), 1);
    EXPECT_EQ(restored_storage->committed_ephemerals[1].size(), 1);
    EXPECT_EQ(restored_storage->session_and_timeout.size(), 2);

    /// Verify ACL round-trip
    ASSERT_TRUE(restored_storage->nodes_storage->getCommittedNodeSimple("/hello1", &stats, /*out_data=*/nullptr));
    EXPECT_EQ(stats.acl_id, acl_id1);
    ASSERT_TRUE(restored_storage->nodes_storage->getCommittedNodeSimple("/hello2", &stats, /*out_data=*/nullptr));
    EXPECT_EQ(stats.acl_id, acl_id2);
    auto restored_acls = restored_storage->acl_map.convertNumber(acl_id2);
    EXPECT_EQ(restored_acls.size(), 1);
    EXPECT_EQ(restored_acls[0].scheme, "digest");

    /// Verify seq_num round-trip (int64_t, value > INT32_MAX)
    ASSERT_TRUE(restored_storage->nodes_storage->getCommittedNodeSimple("/", &stats, /*out_data=*/nullptr));
    EXPECT_EQ(stats.getSeqNum(), large_seq_num);
}

TEST(KeeperSnapshotCompressionLevel, ConfiguredLevelIsUsedForMemoryAndDiskSnapshots)
{
    /// For the one-frame writer and for the chunked writer.
    for (const uint64_t nodes_per_chunk : {0, 1000})
    {
        ChangelogDirTest snapshots("./snapshots_zstd_level");
        auto settings = std::make_shared<DB::CoordinationSettings>();
        (*settings)[DB::CoordinationSetting::snapshot_nodes_per_chunk] = nodes_per_chunk;
        auto keeper_context = makeKeeperContext(false, settings);
        auto snapshot_disk = std::make_shared<DB::DiskLocal>("SnapshotDisk", "./snapshots_zstd_level");
        keeper_context->setSnapshotDisk(snapshot_disk);

        auto storage = DB::KeeperStorage::create(500, "", keeper_context);
        std::string payload;
        for (size_t i = 0; i < 2048; ++i)
            payload += fmt::format("keeper-snapshot-compression-pattern-{:03};", i % 251);
        for (size_t i = 0; i < 32; ++i)
            addNode(*storage, fmt::format("/node_{}", i), payload + std::to_string(i));

        const auto serialize_at_level = [&](int level)
        {
            DB::KeeperStorageSnapshot snapshot(storage.get(), 10, nullptr, keeper_context->getWriteSnapshotVersion());
            if (nodes_per_chunk == 0)
                return serializeSnapshotWithZstdLevel(snapshot, keeper_context, level);
            DB::WriteBufferFromNuraftBuffer writer;
            DB::KeeperStorageSnapshot::serializeChunked(snapshot, writer, keeper_context, level, nodes_per_chunk);
            writer.finalize();
            return writer.getBuffer();
        };

        auto expected_default = serialize_at_level(DB::DEFAULT_KEEPER_SNAPSHOT_ZSTD_COMPRESSION_LEVEL);
        auto expected_level_3 = serialize_at_level(3);
        ASSERT_FALSE(nuraftBuffersEqual(expected_default, expected_level_3));

        /// A level other than the default reaches both the in-memory and the on-disk snapshot.
        DB::KeeperSnapshotManager manager(3, keeper_context, true, 3);
        DB::KeeperStorageSnapshot memory_snapshot(storage.get(), 10, nullptr, keeper_context->getWriteSnapshotVersion());
        auto memory_buffer = manager.serializeSnapshotToBuffer(memory_snapshot);
        EXPECT_TRUE(nuraftBuffersEqual(memory_buffer, expected_level_3)) << nodes_per_chunk;

        DB::KeeperStorageSnapshot disk_snapshot(storage.get(), 10, nullptr, keeper_context->getWriteSnapshotVersion());
        auto file_info = manager.serializeSnapshotToDisk(disk_snapshot);
        auto disk_reader = snapshot_disk->readFile(file_info->path, {});
        std::string disk_contents;
        DB::readStringUntilEOF(disk_contents, *disk_reader);
        ASSERT_EQ(disk_contents.size(), expected_level_3->size()) << nodes_per_chunk;
        EXPECT_EQ(std::memcmp(disk_contents.data(), expected_level_3->data_begin(), disk_contents.size()), 0) << nodes_per_chunk;

        /// Without a level, the manager compresses at the default level.
        DB::KeeperSnapshotManager default_manager(3, keeper_context, true);
        DB::KeeperStorageSnapshot default_snapshot(storage.get(), 10, nullptr, keeper_context->getWriteSnapshotVersion());
        EXPECT_TRUE(nuraftBuffersEqual(default_manager.serializeSnapshotToBuffer(default_snapshot), expected_default)) << nodes_per_chunk;
    }
}

/// Level 1 is the default. A level-1 snapshot loads back to the same tree, in one frame and in chunks.
TEST(KeeperSnapshotCompressionLevel, DefaultLevelIsOneAndRoundTrips)
{
    static_assert(DB::DEFAULT_KEEPER_SNAPSHOT_ZSTD_COMPRESSION_LEVEL == 1);

    for (const uint64_t nodes_per_chunk : {0, 1000})
    {
        ChangelogDirTest snapshots("./snapshots_zstd_default_level");
        auto settings = std::make_shared<DB::CoordinationSettings>();
        (*settings)[DB::CoordinationSetting::snapshot_nodes_per_chunk] = nodes_per_chunk;
        auto keeper_context = makeKeeperContext(false, settings);
        keeper_context->setSnapshotDisk(std::make_shared<DB::DiskLocal>("SnapshotDisk", "./snapshots_zstd_default_level"));

        /// 2500 nodes: three frames for the chunked writer.
        auto storage = DB::KeeperStorage::create(500, "", keeper_context);
        for (size_t i = 0; i < 2500; ++i)
            addNode(*storage, fmt::format("/node_{:04}", i), fmt::format("data-{}-{}", i, std::string(i % 97, 'x')));

        DB::KeeperSnapshotManager manager(3, keeper_context, true);
        DB::KeeperStorageSnapshot snapshot(storage.get(), 10, nullptr, keeper_context->getWriteSnapshotVersion());
        auto file_info = manager.serializeSnapshotToDisk(snapshot);
        ASSERT_NE(file_info, nullptr);

        auto debuf = manager.deserializeSnapshotBufferFromDisk(10);
        auto restored = DB::KeeperStorage::create(500, "", keeper_context, /*initialize_system_nodes=*/false);
        manager.deserializeSnapshotFromBuffer(debuf, *restored);

        EXPECT_EQ(restored->getStorageStats().nodes_count, storage->getStorageStats().nodes_count) << nodes_per_chunk;
        for (size_t i : {size_t{0}, size_t{999}, size_t{1000}, size_t{2499}})
            EXPECT_EQ(committedNodeData(*restored, fmt::format("/node_{:04}", i)), fmt::format("data-{}-{}", i, std::string(i % 97, 'x')))
                << nodes_per_chunk << " " << i;
    }
}

/// By default, the chunked writer finds repeated values that are further apart than the window of level 1 (512 KiB)
/// and of level 3 (2 MiB). `snapshot_zstd_window_log` sets how far it looks, and each allowed value loads back.
TEST(KeeperSnapshotCompressionLevel, WindowLogFindsDistantRepeats)
{
    constexpr size_t value_size = 256 * 1024;
    constexpr size_t distinct_values = 12;

    /// Incompressible values, each in two nodes that are 3 MiB apart in creation order.
    pcg64 rng(42);
    std::vector<std::string> values(distinct_values, std::string(value_size, '\0'));
    for (auto & value : values)
        for (auto & c : value)
            c = static_cast<char>(rng());

    struct Case
    {
        int level;
        std::optional<uint64_t> window_log;
        bool finds_repeats;
    };
    const std::vector<Case> cases{
        {-5, {}, true}, {1, {}, true}, {3, {}, true}, {1, 23, true}, {1, 27, true}, {1, 21, false}, {1, 10, false}, {1, 0, false}, {3, 0, false},
        {9, 10, true}}; /// The window of level 9 (4 MiB) is wider than the configured one.
    for (const auto & [level, window_log, finds_repeats] : cases)
    {
        SCOPED_TRACE(fmt::format("level {}, window_log {}", level, window_log ? std::to_string(*window_log) : "default"));

        ChangelogDirTest snapshots("./snapshots_zstd_window");
        auto settings = std::make_shared<DB::CoordinationSettings>();
        (*settings)[DB::CoordinationSetting::snapshot_nodes_per_chunk] = 1000;
        if (window_log)
            (*settings)[DB::CoordinationSetting::snapshot_zstd_window_log] = *window_log;
        auto keeper_context = makeKeeperContext(false, settings);
        keeper_context->setSnapshotDisk(std::make_shared<DB::DiskLocal>("SnapshotDisk", "./snapshots_zstd_window"));

        auto storage = DB::KeeperStorage::create(500, "", keeper_context);
        for (size_t i = 0; i < 2 * distinct_values; ++i)
            addNode(*storage, fmt::format("/node_{:02}", i), values[i % distinct_values]);

        DB::KeeperSnapshotManager manager(3, keeper_context, true, level);
        DB::KeeperStorageSnapshot snapshot(storage.get(), 10, nullptr, keeper_context->getWriteSnapshotVersion());
        auto buffer = manager.serializeSnapshotToBuffer(snapshot);
        const size_t expected_values = finds_repeats ? distinct_values : 2 * distinct_values;
        EXPECT_GT(buffer->size(), expected_values * value_size);
        EXPECT_LT(buffer->size(), expected_values * value_size * 11 / 10);

        auto restored = DB::KeeperStorage::create(500, "", keeper_context, /*initialize_system_nodes=*/false);
        manager.deserializeSnapshotFromBuffer(buffer, *restored);
        for (size_t i = 0; i < 2 * distinct_values; ++i)
            EXPECT_EQ(committedNodeData(*restored, fmt::format("/node_{:02}", i)), values[i % distinct_values]) << i;
    }
}

TEST(KeeperSnapshotCompressionLevel, RejectsUnsupportedLevel)
{
    ChangelogDirTest snapshots("./snapshots_invalid_zstd_level");
    auto keeper_context = makeKeeperContext(false);
    keeper_context->setSnapshotDisk(
        std::make_shared<DB::DiskLocal>("SnapshotDisk", "./snapshots_invalid_zstd_level"));

    EXPECT_THROW(
        DB::KeeperSnapshotManager(3, keeper_context, true, std::numeric_limits<int64_t>::min()),
        DB::Exception);
    EXPECT_THROW(
        DB::KeeperSnapshotManager(3, keeper_context, true, std::numeric_limits<int64_t>::max()),
        DB::Exception);
}

TEST_P(CoordinationTestWithCompression, TestStorageSnapshotSerializeToDisk)
{
    ChangelogDirTest test("./snapshots_to_disk");
    this->setSnapshotDirectory("./snapshots_to_disk");

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    addNode(storage, "/hello", "world");

    DB::KeeperStorageSnapshot snapshot(&storage, 2, nullptr, this->keeper_context->getWriteSnapshotVersion());

    manager.serializeSnapshotToDisk(snapshot);

    auto files = snapshotFilesForIdx("./snapshots_to_disk", 2);
    ASSERT_EQ(files.size(), 1);
    EXPECT_GT(fs::file_size(fs::path("./snapshots_to_disk") / files.at(0)), 0);

    auto debuf = manager.deserializeSnapshotBufferFromDisk(2);
    auto restored = DB::KeeperStorage::create(500, "", this->keeper_context, /*initialize_system_nodes=*/false);
    manager.deserializeSnapshotFromBuffer(debuf, *restored);
    EXPECT_EQ(committedNodeData(*restored, "/hello"), "world");
}

/// Every snapshot write path must fsync the snapshot directory across the tmp_ marker unlink, at
/// all three marker-removal sites: writeSnapshotBufferToFile, finalizeSnapshotReceiveToDisk and
/// writeSnapshotFile.
TEST_P(CoordinationTestWithCompression, TestStorageSnapshotDirectoryFsync)
{
    ChangelogDirTest test("./snapshots");

    auto counting_disk = std::make_shared<DirSyncCountingDisk>("SnapshotDisk", "./snapshots");
    this->keeper_context->setSnapshotDisk(counting_disk);

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    addNode(storage, "/hello", "world");

    /// The snapshot root ("") must hold a live guard at the instant the tmp_ marker is unlinked,
    /// and release it afterwards: that release is what fsyncs the directory. The file counts then
    /// show the on-disk state is unambiguously complete, so a restart keeps the snapshot.
    const auto assert_synced_and_complete = [&](uint64_t idx, size_t removals_before)
    {
        const auto & log = counting_disk->removalLog();
        ASSERT_GT(log.size(), removals_before);
        bool marker_unlinked_under_root_guard = false;
        for (size_t i = removals_before; i < log.size(); ++i)
            if (log[i].path.starts_with("tmp_") && log[i].live_guard_paths.contains(""))
                marker_unlinked_under_root_guard = true;
        EXPECT_TRUE(marker_unlinked_under_root_guard);
        EXPECT_FALSE(counting_disk->liveGuardPaths().contains(""));
        EXPECT_EQ(snapshotFilesForIdx("./snapshots", idx).size(), 1);
        EXPECT_EQ(snapshotFilesForIdx("./snapshots", idx, /*include_tmp_markers=*/true).size(), 1);
    };

    /// writeSnapshotBufferToFile: a snapshot received from the leader in one piece.
    {
        DB::KeeperStorageSnapshot snapshot(&storage, 1, nullptr, this->keeper_context->getWriteSnapshotVersion());
        auto buf = manager.serializeSnapshotToBuffer(snapshot);
        size_t before = counting_disk->removalLog().size();
        manager.writeSnapshotBufferToFile(*buf, 1);
        assert_synced_and_complete(1, before);
    }

    /// finalizeSnapshotReceiveToDisk: chunked snapshot install from the leader.
    {
        DB::KeeperStorageSnapshot snapshot(&storage, 2, nullptr, this->keeper_context->getWriteSnapshotVersion());
        auto buf = manager.serializeSnapshotToBuffer(snapshot);
        auto receive_ctx = manager.beginSnapshotReceiveToDisk(2);
        DB::ReadBufferFromNuraftBuffer reader(*buf);
        DB::copyData(reader, *receive_ctx->write_buf);
        size_t before = counting_disk->removalLog().size();
        manager.finalizeSnapshotReceiveToDisk(*receive_ctx);
        assert_synced_and_complete(2, before);
    }

    /// writeSnapshotFile: every snapshot that KeeperStateMachine creates.
    {
        DB::KeeperStorageSnapshot snapshot(&storage, 3, nullptr, this->keeper_context->getWriteSnapshotVersion());
        size_t before = counting_disk->removalLog().size();
        manager.writeSnapshotFile(snapshot);
        assert_synced_and_complete(3, before);
    }
}

TEST_P(CoordinationTestWithCompression, TestStorageSnapshotMoreWrites)
{

    ChangelogDirTest test("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    storage.getSessionID(130);

    for (size_t i = 0; i < 50; ++i)
    {
        addNode(storage, "/hello_" + std::to_string(i), "world_" + std::to_string(i));
    }

    DB::KeeperStorageSnapshot snapshot(&storage, 50, nullptr, this->keeper_context->getWriteSnapshotVersion());
    EXPECT_EQ(snapshot.snapshot_meta->get_last_log_idx(), 50);
    EXPECT_EQ(snapshot.view->getNodeCount(), 52 + this->keeper_context->getSystemNodesWithData().size());

    for (size_t i = 50; i < 100; ++i)
    {
        addNode(storage, "/hello_" + std::to_string(i), "world_" + std::to_string(i));
    }

    EXPECT_EQ(storage.getStorageStats().nodes_count, 102 + this->keeper_context->getSystemNodesWithData().size());

    auto buf = manager.serializeSnapshotToBuffer(snapshot);
    manager.serializeSnapshotBufferToDisk(*buf, 50);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 50).size(), 1);

    auto debuf = manager.deserializeSnapshotBufferFromDisk(50);
    auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /*initialize_system_nodes=*/ false);
    manager.deserializeSnapshotFromBuffer(debuf, *restored_storage);

    EXPECT_EQ(restored_storage->getStorageStats().nodes_count, 52 + this->keeper_context->getSystemNodesWithData().size());
    for (size_t i = 0; i < 50; ++i)
    {
        EXPECT_EQ(committedNodeData(*restored_storage, "/hello_" + std::to_string(i)), "world_" + std::to_string(i));
    }
}


TEST_P(CoordinationTestWithCompression, TestStorageSnapshotManySnapshots)
{

    ChangelogDirTest test("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    storage.getSessionID(130);

    for (size_t j = 1; j <= 5; ++j)
    {
        for (size_t i = (j - 1) * 50; i < j * 50; ++i)
        {
            addNode(storage, "/hello_" + std::to_string(i), "world_" + std::to_string(i));
        }

        DB::KeeperStorageSnapshot snapshot(&storage, j * 50, nullptr, this->keeper_context->getWriteSnapshotVersion());
        auto buf = manager.serializeSnapshotToBuffer(snapshot);
        manager.serializeSnapshotBufferToDisk(*buf, j * 50);
        EXPECT_EQ(snapshotFilesForIdx("./snapshots", j * 50).size(), 1);
    }

    EXPECT_TRUE(snapshotFilesForIdx("./snapshots", 50).empty());
    EXPECT_TRUE(snapshotFilesForIdx("./snapshots", 100).empty());
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 150).size(), 1);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 200).size(), 1);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 250).size(), 1);


    auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /*initialize_system_nodes=*/ false);
    manager.restoreFromLatestSnapshot(*restored_storage);

    EXPECT_EQ(restored_storage->getStorageStats().nodes_count, 252 + this->keeper_context->getSystemNodesWithData().size());

    for (size_t i = 0; i < 250; ++i)
    {
        EXPECT_EQ(committedNodeData(*restored_storage, "/hello_" + std::to_string(i)), "world_" + std::to_string(i));
    }
}

TEST_P(CoordinationTestWithCompression, TestStorageSnapshotMode)
{

    ChangelogDirTest test("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);
    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;

    for (size_t i = 0; i < 50; ++i)
    {
        addNode(storage, fmt::format("/hello_{}", i), fmt::format("world_{}", i));
    }
    {
        DB::KeeperStorageSnapshot snapshot(&storage, 50, nullptr, this->keeper_context->getWriteSnapshotVersion());
        for (size_t i = 0; i < 50; ++i)
        {
            storage.nodes_storage->updateCommittedNode(fmt::format("/hello_{}", i), std::nullopt, std::string_view(fmt::format("wrld_{}", i)), /*out_digest=*/nullptr);
        }
        for (size_t i = 0; i < 50; ++i)
        {
            EXPECT_EQ(committedNodeData(storage, fmt::format("/hello_{}", i)), fmt::format("wrld_{}", i));
        }
        for (size_t i = 0; i < 50; ++i)
        {
            if (i % 2 == 0)
                storage.nodes_storage->removeCommittedNode(fmt::format("/hello_{}", i));
        }
        EXPECT_EQ(storage.getStorageStats().nodes_count, 27 + this->keeper_context->getSystemNodesWithData().size());
        if (const auto * mem_nodes_storage = dynamic_cast<const DB::KeeperMemNodesStorage *>(storage.nodes_storage))
        {
            EXPECT_EQ(mem_nodes_storage->container.listSize(), 103 + this->keeper_context->getSystemNodesWithData().size());
        }
        auto buf = manager.serializeSnapshotToBuffer(snapshot);
        manager.serializeSnapshotBufferToDisk(*buf, 50);
    }
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 50).size(), 1);
    EXPECT_EQ(storage.getStorageStats().nodes_count, 27 + this->keeper_context->getSystemNodesWithData().size());
    {
        auto view = storage.issueReadView();
        EXPECT_EQ(view->getNodeCount(), 27 + this->keeper_context->getSystemNodesWithData().size());
    }
    for (size_t i = 0; i < 50; ++i)
    {
        if (i % 2 != 0)
            EXPECT_EQ(committedNodeData(storage, fmt::format("/hello_{}", i)), fmt::format("wrld_{}", i));
        else
            EXPECT_FALSE(storage.nodes_storage->getCommittedNodeSimple(fmt::format("/hello_{}", i), /*out_stats=*/nullptr, /*out_data=*/nullptr));
    }

    auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /*initialize_system_nodes=*/ false);
    manager.restoreFromLatestSnapshot(*restored_storage);

    for (size_t i = 0; i < 50; ++i)
    {
        EXPECT_EQ(committedNodeData(*restored_storage, fmt::format("/hello_{}", i)), fmt::format("world_{}", i));
    }
}

TEST_P(CoordinationTestWithCompression, TestStorageSnapshotBroken)
{

    ChangelogDirTest test("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);
    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    for (size_t i = 0; i < 50; ++i)
    {
        addNode(storage, "/hello_" + std::to_string(i), "world_" + std::to_string(i));
    }
    {
        DB::KeeperStorageSnapshot snapshot(&storage, 50, nullptr, this->keeper_context->getWriteSnapshotVersion());
        auto buf = manager.serializeSnapshotToBuffer(snapshot);
        manager.serializeSnapshotBufferToDisk(*buf, 50);
    }
    auto snapshot_files = snapshotFilesForIdx("./snapshots", 50);
    ASSERT_EQ(snapshot_files.size(), 1);

    /// Let's corrupt file
    DB::WriteBufferFromFile plain_buf(
        "./snapshots/" + snapshot_files[0], DB::DBMS_DEFAULT_BUFFER_SIZE, O_APPEND | O_CREAT | O_WRONLY);
    plain_buf.truncate(34);
    plain_buf.finalize();

    const auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /*initialize_system_nodes=*/ false);
    EXPECT_THROW(manager.restoreFromLatestSnapshot(*restored_storage), DB::Exception);
}

TEST_P(CoordinationTestWithCompression, TestStorageSnapshotDifferentCompressions)
{
    ChangelogDirTest test("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    addNode(storage, "/hello1", "world", 1);
    addNode(storage, "/hello2", "somedata", 3);
    storage.session_id_counter = 5;
    TSA_SUPPRESS_WARNING_FOR_WRITE(storage.zxid) = 2;
    storage.committed_ephemerals[3] = {"/hello2"};
    storage.committed_ephemerals[1] = {"/hello1"};
    storage.getSessionID(130);
    storage.getSessionID(130);

    DB::KeeperStorageSnapshot snapshot(&storage, 2, nullptr, this->keeper_context->getWriteSnapshotVersion());

    auto buf = manager.serializeSnapshotToBuffer(snapshot);
    manager.serializeSnapshotBufferToDisk(*buf, 2);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 2).size(), 1);

    DB::KeeperSnapshotManager new_manager(3, this->keeper_context, !this->enable_compression);

    auto debuf = new_manager.deserializeSnapshotBufferFromDisk(2);

    auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /*initialize_system_nodes=*/ false);
    new_manager.deserializeSnapshotFromBuffer(debuf, *restored_storage);

    EXPECT_EQ(restored_storage->getStorageStats().nodes_count, 4 + this->keeper_context->getSystemNodesWithData().size());
    EXPECT_EQ(restored_storage->nodes_storage->listCommittedChildrenNames("/").size(), 3);
    EXPECT_EQ(restored_storage->nodes_storage->listCommittedChildrenNames("/hello1").size(), 0);
    EXPECT_EQ(restored_storage->nodes_storage->listCommittedChildrenNames("/hello2").size(), 0);

    EXPECT_EQ(committedNodeData(*restored_storage, "/"), "");
    EXPECT_EQ(committedNodeData(*restored_storage, "/hello1"), "world");
    EXPECT_EQ(committedNodeData(*restored_storage, "/hello2"), "somedata");
    EXPECT_EQ(restored_storage->session_id_counter, 7);
    EXPECT_EQ(restored_storage->getZXID(), 2);
    EXPECT_EQ(restored_storage->committed_ephemerals.size(), 2);
    EXPECT_EQ(restored_storage->committed_ephemerals[3].size(), 1);
    EXPECT_EQ(restored_storage->committed_ephemerals[1].size(), 1);
    EXPECT_EQ(restored_storage->session_and_timeout.size(), 2);
}

TEST_P(CoordinationTestWithCompression, TestStorageSnapshotEqual)
{
    ChangelogDirTest test("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    std::optional<UInt128> snapshot_hash;
    for (size_t i = 0; i < 15; ++i)
    {
        DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);

        const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
        DB::KeeperStorage & storage = *storage_ptr;
        addNode(storage, "/hello", "");
        for (size_t j = 0; j < 5000; ++j)
        {
            addNode(storage, "/hello_" + std::to_string(j), "world", 1);
            addNode(storage, "/hello/somepath_" + std::to_string(j), "somedata", 3);
        }

        storage.session_id_counter = 5;

        storage.committed_ephemerals[3] = {"/hello"};
        storage.committed_ephemerals[1] = {"/hello/somepath"};

        for (size_t j = 0; j < 3333; ++j)
            storage.getSessionID(130 * j);

        DB::KeeperStorageSnapshot snapshot(&storage, storage.getZXID(), nullptr, this->keeper_context->getWriteSnapshotVersion());

        auto buf = manager.serializeSnapshotToBuffer(snapshot);

        auto new_hash = sipHash128(reinterpret_cast<char *>(buf->data()), buf->size());
        if (!snapshot_hash.has_value())
        {
            snapshot_hash = new_hash;
        }
        else
        {
            EXPECT_EQ(*snapshot_hash, new_hash);
        }
    }
}

TEST_P(CoordinationTestWithCompression, TestStorageSnapshotBlockACL)
{
    ChangelogDirTest test("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);

    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    static constexpr std::string_view path = "/hello";
    DB::ACLId acl_id = storage.acl_map.convertACLs({{1, "digest", "user1:pwd"}});
    EXPECT_NE(acl_id, 0);
    addNode(storage, std::string{path}, "world", /*ephemeral_owner=*/0, acl_id);
    DB::KeeperStorageSnapshot snapshot(&storage, 50, nullptr, this->keeper_context->getWriteSnapshotVersion());
    auto buf = manager.serializeSnapshotToBuffer(snapshot);
    manager.serializeSnapshotBufferToDisk(*buf, 50);

    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 50).size(), 1);
    {
        auto debuf = manager.deserializeSnapshotBufferFromDisk(50);
        auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /*initialize_system_nodes=*/ false);
        manager.deserializeSnapshotFromBuffer(debuf, *restored_storage);

        EXPECT_EQ(restored_storage->getStorageStats().nodes_count, 3 + this->keeper_context->getSystemNodesWithData().size());
        DB::KeeperNodeStats stats;
        ASSERT_TRUE(restored_storage->nodes_storage->getCommittedNodeSimple(path, &stats, /*out_data=*/nullptr));
        EXPECT_EQ(stats.acl_id, acl_id);
    }

    {
        this->keeper_context->setBlockACL(true);
        auto debuf = manager.deserializeSnapshotBufferFromDisk(50);
        auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /*initialize_system_nodes=*/ false);
        manager.deserializeSnapshotFromBuffer(debuf, *restored_storage);

        EXPECT_EQ(restored_storage->getStorageStats().nodes_count, 3 + this->keeper_context->getSystemNodesWithData().size());
        DB::KeeperNodeStats stats;
        ASSERT_TRUE(restored_storage->nodes_storage->getCommittedNodeSimple(path, &stats, /*out_data=*/nullptr));
        EXPECT_EQ(stats.acl_id, 0);
    }
}

/// A snapshot node whose ACL id is not in the ACL map of the snapshot is corrupted data.
TEST_P(CoordinationTest, SnapshotNodeWithUnknownACLIdIsCorruptedData)
{
    /// The memory storage reads a chunked snapshot with several streams (`snapshot_load_threads`), which count the ACL usage per stream.
    for (const uint64_t nodes_per_chunk : {0, 1000})
    {
        SCOPED_TRACE(fmt::format("snapshot_nodes_per_chunk {}", nodes_per_chunk));
        ChangelogDirTest snapshots("./snapshots_unknown_acl_id");
        auto settings = std::make_shared<DB::CoordinationSettings>();
        (*settings)[DB::CoordinationSetting::snapshot_nodes_per_chunk] = nodes_per_chunk;
        (*settings)[DB::CoordinationSetting::snapshot_load_threads] = 2;
        auto ctx = ::makeKeeperContext(GetParam(), settings);
        ctx->setSnapshotDisk(std::make_shared<DB::DiskLocal>("SnapshotDisk", "./snapshots_unknown_acl_id"));
        DB::KeeperSnapshotManager manager(3, ctx);

        auto storage = DB::KeeperStorage::create(500, "", ctx);
        addNode(*storage, "/node", "data", /*ephemeral_owner=*/0, /*acl_id=*/7);
        DB::KeeperStorageSnapshot snapshot(storage.get(), 10, nullptr, ctx->getWriteSnapshotVersion());
        auto buffer = manager.serializeSnapshotToBuffer(snapshot);

        auto restored = DB::KeeperStorage::create(500, "", ctx, /*initialize_system_nodes=*/false);
        try
        {
            manager.deserializeSnapshotFromBuffer(buffer, *restored);
            ADD_FAILURE() << "The snapshot was loaded";
        }
        catch (const DB::Exception & e)
        {
            EXPECT_EQ(e.code(), DB::ErrorCodes::CORRUPTED_DATA) << e.message();
        }
    }
}

static DB::KeeperContextPtr makeFollowerContext(int idx, bool use_lsmt_storage)
{
    auto ctx = makeKeeperContext(use_lsmt_storage);
    ctx->setLocalLogsPreprocessed();
    ctx->setSnapshotDisk(std::make_shared<DB::DiskLocal>(
        fmt::format("SnapshotDisk_{}", idx), fmt::format("./snapshots_{}", idx)));
    return ctx;
}

static std::string runFollower(int idx, DB::KeeperStateMachine & leader, nuraft::snapshot & s, bool use_lsmt_storage)
{
    fs::create_directory(fmt::format("./snapshots_{}", idx));
    SCOPE_EXIT({
        fs::remove_all(fmt::format("./snapshots_{}", idx));
    });

    auto ctx = makeFollowerContext(idx, use_lsmt_storage);
    DB::SnapshotsQueue snapshots_queue{1};
    auto follower = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    follower->init();

    void * user_snp_ctx = nullptr;
    uint64_t obj_id = 0;
    bool is_last = false;
    while (!is_last)
    {
        nuraft::ptr<nuraft::buffer> data_out;
        bool is_first = (obj_id == 0);
        if (leader.read_logical_snp_obj(s, user_snp_ctx, obj_id, data_out, is_last) < 0)
            break;
        std::this_thread::yield(); /// let other follower threads read from the already-loaded part
        follower->save_logical_snp_obj(s, obj_id, *data_out, is_first, is_last);
    }
    leader.free_user_snp_ctx(user_snp_ctx);

    EXPECT_TRUE(follower->apply_snapshot(s));
    return std::string(committedNodeData(follower->getStorageUnsafe(), "/hello"));
}

static DB::KeeperContextPtr makeContextForSnapshotApply(bool use_lsmt_storage, const std::string & snapshots_path, const std::string & log_path = "")
{
    auto settings = std::make_shared<DB::CoordinationSettings>();
    (*settings)[DB::CoordinationSetting::compress_snapshots_with_zstd_format] = true;
    auto ctx = makeKeeperContext(use_lsmt_storage, settings);
    ctx->setLocalLogsPreprocessed();
    ctx->setDigestEnabled(true);
    ctx->setSnapshotDisk(std::make_shared<DB::DiskLocal>("SnapshotDisk", snapshots_path));
    if (!log_path.empty())
        ctx->setLogDisk(std::make_shared<DB::DiskLocal>("LogDisk", log_path));
    return ctx;
}

static LogEntryPtr makeCreateEntry(
    DB::KeeperStateMachine & state_machine,
    const std::string & path,
    const std::string & data)
{
    auto request = std::make_shared<Coordination::ZooKeeperCreateRequest>();
    request->path = path;
    request->data = data;
    return getLogEntryFromZKRequest(0, 1, state_machine.getNextZxid(), request);
}

static LogEntryPtr makeSetEntry(
    DB::KeeperStateMachine & state_machine,
    const std::string & path,
    const std::string & data)
{
    auto request = std::make_shared<Coordination::ZooKeeperSetRequest>();
    request->path = path;
    request->data = data;
    request->version = -1;
    return getLogEntryFromZKRequest(0, 1, state_machine.getNextZxid(), request);
}

static LogEntryPtr makeEphemeralCreateEntry(
    DB::KeeperStateMachine & state_machine,
    int64_t session_id,
    const std::string & path,
    const std::string & data)
{
    auto request = std::make_shared<Coordination::ZooKeeperCreateRequest>();
    request->path = path;
    request->data = data;
    request->is_ephemeral = true;
    return getLogEntryFromZKRequest(0, session_id, state_machine.getNextZxid(), request);
}

static LogEntryPtr makeCloseEntry(DB::KeeperStateMachine & state_machine, int64_t session_id)
{
    auto request = std::make_shared<Coordination::ZooKeeperCloseRequest>();
    return getLogEntryFromZKRequest(0, session_id, state_machine.getNextZxid(), request);
}

static nuraft::ptr<nuraft::buffer> makeSnapshotBufferFromStorage(
    DB::KeeperStorage & storage,
    uint64_t last_log_idx,
    const DB::KeeperContextPtr & keeper_context)
{
    DB::KeeperSnapshotManager manager(3, keeper_context, true);
    DB::KeeperStorageSnapshot snapshot(
        &storage, last_log_idx, nullptr, keeper_context->getWriteSnapshotVersion());
    return manager.serializeSnapshotToBuffer(snapshot);
}

static nuraft::ptr<nuraft::buffer> sliceBuffer(const nuraft::ptr<nuraft::buffer> & source, size_t offset, size_t size)
{
    auto result = nuraft::buffer::alloc(size);
    std::memcpy(result->data_begin(), source->data_begin() + offset, size);
    result->pos(0);
    return result;
}

static void writeSnapshotBufferToFile(const DB::DiskPtr & disk, const std::string & path, const nuraft::ptr<nuraft::buffer> & buffer)
{
    auto out = disk->writeFile(path);
    out->write(reinterpret_cast<const char *>(buffer->data_begin()), buffer->size());
    out->finalize();
}

static void saveSingleObjectSnapshot(
    DB::KeeperStateMachine & state_machine,
    nuraft::snapshot & snapshot,
    nuraft::ptr<nuraft::buffer> snapshot_buf)
{
    uint64_t obj_id = 0;
    state_machine.save_logical_snp_obj(snapshot, obj_id, *snapshot_buf, /*is_first_obj=*/true, /*is_last_obj=*/true);
    ASSERT_EQ(obj_id, 1);
}

/// Defined below in the anonymous namespace; serializes over an isolated throwaway disk, so it
/// has no snapshot-directory scan side effects and is safe to call mid-test (e.g. while a
/// snapshot write is blocked).
namespace
{
nuraft::ptr<nuraft::buffer> makeInstallBuffer(
    DB::KeeperStorage & storage, uint64_t idx, const DB::KeeperContextPtr & version_ctx);
}

static nuraft::ptr<nuraft::buffer> makeSingleNodeSnapshotBuffer(
    const DB::KeeperContextPtr & ctx,
    uint64_t log_idx,
    const std::string & node_path,
    const std::string & node_data)
{
    auto storage = std::make_shared<DB::KeeperMemoryStorage>(500, "", ctx);
    storage->initializeSystemNodes();
    addNode(*storage, node_path, node_data);
    return makeInstallBuffer(*storage, log_idx, ctx);
}

/// Drain a queued create_snapshot task synchronously (the snapshot thread's job in production)
/// and return the resulting file info, mirroring the pattern used by the cleanup tests.
static DB::SnapshotFileInfoPtr executeCreateSnapshotTask(
    DB::KeeperStateMachine & state_machine,
    DB::SnapshotsQueue & snapshots_queue,
    nuraft::snapshot & s)
{
    nuraft::async_result<bool>::handler_type when_done = [](bool &, nuraft::ptr<std::exception> &) {};
    state_machine.create_snapshot(s, when_done);
    DB::CreateSnapshotTask snapshot_task;
    EXPECT_TRUE(snapshots_queue.pop(snapshot_task));
    return snapshot_task.create_snapshot(std::move(snapshot_task.snapshot), /*execute_only_cleanup=*/false);
}

static void writeMoveMarker(const DB::DiskPtr & disk, const std::string & snapshot_path, bool legacy)
{
    auto marker = disk->writeFile("tmp_" + snapshot_path);
    if (!legacy)
    {
        const auto payload = DB::serializeKeeperMoveMarker(DB::computeKeeperFileDigest(disk, snapshot_path));
        marker->write(payload.data(), payload.size());
    }
    marker->finalize();
}

TEST_P(CoordinationTest, StartupRemovesValidatedSnapshotMarkerImmediately)
{
    ChangelogDirTest snapshots("./snapshots");
    auto ctx = makeContextForSnapshotApply(GetParam(), "./snapshots");
    const auto disk = ctx->getSnapshotDisk();
    const auto buffer = makeSingleNodeSnapshotBuffer(ctx, 10, "/survives", "complete");

    const std::string path = "snapshot_10_version1.bin.zstd";
    writeSnapshotBufferToFile(disk, path, buffer);
    writeMoveMarker(disk, path, /*legacy=*/false);

    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    EXPECT_TRUE(disk->existsFile(path));
    EXPECT_FALSE(disk->existsFile("tmp_" + path));
    ASSERT_NO_THROW(state_machine->init());
    EXPECT_EQ(committedNodeData(state_machine->getStorageUnsafe(), "/survives"), "complete");
}

TEST_P(CoordinationTest, StartupKeepsChangelogMoveMarkerOnSharedDisk)
{
    /// Changelogs and snapshots can share a disk. The snapshot startup runs before the changelog one, and the
    /// marker of an incomplete changelog move must survive it: without the marker, the changelog recovery would
    /// take the incomplete destination for a complete changelog.
    ChangelogDirTest snapshots("./snapshots_shared_changelog_marker");
    auto ctx = makeContextForSnapshotApply(GetParam(), snapshots.path);
    const auto disk = ctx->getSnapshotDisk();

    const std::string changelog_path = "changelog_1_100.bin";
    {
        auto changelog = disk->writeFile(changelog_path);
        changelog->write("partial", 7);
        changelog->finalize();
    }
    {
        auto marker = disk->writeFile("tmp_" + changelog_path);
        const std::string payload = "not a snapshot marker";
        marker->write(payload.data(), payload.size());
        marker->finalize();
    }

    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    EXPECT_TRUE(disk->existsFile(changelog_path));
    EXPECT_TRUE(disk->existsFile("tmp_" + changelog_path));
}

TEST_P(CoordinationTest, StartupRemovesPartialSnapshotWithLegacyEmptyMarker)
{
    ChangelogDirTest snapshots("./snapshots_partial_legacy_marker");
    ChangelogDirTest rocks("./rocksdb_partial_legacy_marker");
    auto ctx = makeContextForSnapshotApply(GetParam(), snapshots.path, rocks.path);
    const auto disk = ctx->getSnapshotDisk();

    constexpr std::string_view previous_path = "snapshot_9_previous.bin.zstd";
    const auto previous = makeSingleNodeSnapshotBuffer(ctx, 9, "/previous", "complete");
    writeSnapshotBufferToFile(disk, String(previous_path), previous);

    constexpr std::string_view partial_path = "snapshot_10_partial0.bin.zstd";
    const auto next = makeSingleNodeSnapshotBuffer(ctx, 10, "/next", "partial");
    writeSnapshotBufferToFile(disk, String(partial_path), sliceBuffer(next, 0, next->size() / 2));
    writeMoveMarker(disk, String(partial_path), /*legacy=*/true);

    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    EXPECT_FALSE(disk->existsFile(String(partial_path)));
    EXPECT_FALSE(disk->existsFile("tmp_" + String(partial_path)));
    ASSERT_NO_THROW(state_machine->init());
    EXPECT_EQ(state_machine->last_commit_index(), 9);
    EXPECT_EQ(committedNodeData(state_machine->getStorageUnsafe(), "/previous"), "complete");
}

TEST_P(CoordinationTest, StartupPreservesOnlySnapshotCandidateWithInvalidMarker)
{
    for (const std::string_view marker_kind : {"malformed", "unknown", "mismatch"})
    {
        SCOPED_TRACE(std::string(marker_kind));
        ChangelogDirTest snapshots(fmt::format("./snapshots_{}_marker", marker_kind));
        ChangelogDirTest rocks(fmt::format("./rocksdb_{}_marker", marker_kind));
        auto ctx = makeContextForSnapshotApply(GetParam(), snapshots.path, rocks.path);
        const auto disk = ctx->getSnapshotDisk();
        const String path = fmt::format("snapshot_10_{}000.bin.zstd", marker_kind);
        const auto buffer = makeSingleNodeSnapshotBuffer(ctx, 10, "/survives", "complete");
        writeSnapshotBufferToFile(disk, path, buffer);

        String marker_contents = "malformed";
        if (marker_kind != "malformed")
        {
            auto digest = DB::computeKeeperFileDigest(disk, path);
            if (marker_kind == "mismatch")
                ++digest.size;
            marker_contents = DB::serializeKeeperMoveMarker(digest);
            if (marker_kind == "unknown")
                marker_contents[8] = 2;
        }
        {
            auto marker = disk->writeFile("tmp_" + path);
            marker->write(marker_contents.data(), marker_contents.size());
            marker->finalize();
        }

        DB::SnapshotsQueue snapshots_queue{1};
        auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
        EXPECT_TRUE(disk->existsFile(path));
        EXPECT_FALSE(disk->existsFile("tmp_" + path));
        ASSERT_NO_THROW(state_machine->init());
        EXPECT_EQ(committedNodeData(state_machine->getStorageUnsafe(), "/survives"), "complete");
        EXPECT_TRUE(disk->existsFile(path));
        EXPECT_FALSE(disk->existsFile("tmp_" + path));
    }
}

TEST_P(CoordinationTest, StartupRecoversPartialMarkedSnapshotFromValidatedSource)
{
    for (const bool legacy_marker : {false, true})
    {
        SCOPED_TRACE(std::string("legacy_marker=") + (legacy_marker ? "true" : "false"));
        ChangelogDirTest regular("./snapshots_recovery_regular");
        ChangelogDirTest latest("./snapshots_recovery_latest");
        ChangelogDirTest rocks("./rocksdb");
        auto ctx = makeContextForSnapshotApply(GetParam(), regular.path, rocks.path);
        DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
        DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
        ctx->setSnapshotDisk(regular_disk);
        ctx->setLatestSnapshotDisk(latest_disk);

        constexpr std::string_view path = "snapshot_10_recovery.bin.zstd";
        auto complete = makeSingleNodeSnapshotBuffer(ctx, 10, "/recovered", "source");
        writeSnapshotBufferToFile(regular_disk, String(path), complete);
        const auto complete_digest = DB::computeKeeperFileDigest(regular_disk, String(path));
        writeSnapshotBufferToFile(latest_disk, String(path), sliceBuffer(complete, 0, complete->size() / 2));
        auto marker = latest_disk->writeFile("tmp_" + String(path));
        if (!legacy_marker)
        {
            const auto payload = DB::serializeKeeperMoveMarker(complete_digest);
            marker->write(payload.data(), payload.size());
        }
        marker->finalize();

        DB::SnapshotsQueue snapshots_queue{1};
        auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
        ASSERT_NO_THROW(state_machine->init());
        EXPECT_EQ(state_machine->last_commit_index(), 10);
        EXPECT_EQ(committedNodeData(state_machine->getStorageUnsafe(), "/recovered"), "source");
        EXPECT_TRUE(regular_disk->existsFile(String(path)));
        EXPECT_FALSE(latest_disk->existsFile(String(path)));
        EXPECT_FALSE(latest_disk->existsFile("tmp_" + String(path)));
        EXPECT_EQ(DB::computeKeeperFileDigest(regular_disk, String(path)), complete_digest);
    }
}

TEST_P(CoordinationTest, StartupKeepsUnknownVersionSnapshotCandidateWhenAlternativeExists)
{
    ChangelogDirTest regular("./snapshots_unknown_marker_regular");
    ChangelogDirTest latest("./snapshots_unknown_marker_latest");
    ChangelogDirTest rocks("./rocksdb_unknown_marker");
    auto ctx = makeContextForSnapshotApply(GetParam(), regular.path, rocks.path);
    auto regular_disk = ctx->getSnapshotDisk();
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    ctx->setLatestSnapshotDisk(latest_disk);

    constexpr std::string_view path = "snapshot_10_unknown0.bin.zstd";
    const auto valid_buffer = makeSingleNodeSnapshotBuffer(ctx, 10, "/survives", "complete");
    writeSnapshotBufferToFile(regular_disk, String(path), valid_buffer);
    {
        auto output = latest_disk->writeFile(String(path));
        constexpr std::string_view partial = "partial";
        output->write(partial.data(), partial.size());
        output->finalize();
    }
    {
        auto marker_contents = DB::serializeKeeperMoveMarker(DB::computeKeeperFileDigest(regular_disk, String(path)));
        marker_contents[8] = 2;
        auto marker = latest_disk->writeFile("tmp_" + String(path));
        marker->write(marker_contents.data(), marker_contents.size());
        marker->finalize();
    }

    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    EXPECT_TRUE(regular_disk->existsFile(String(path)));
    EXPECT_TRUE(latest_disk->existsFile(String(path)));
    EXPECT_TRUE(latest_disk->existsFile("tmp_" + String(path)));
    ASSERT_NO_THROW(state_machine->init());
    EXPECT_EQ(committedNodeData(state_machine->getStorageUnsafe(), "/survives"), "complete");
}

TEST_P(CoordinationTest, StartupSelectsHigherPrecedenceSameIndexSnapshot)
{
    ChangelogDirTest regular("./snapshots_conflict_regular");
    ChangelogDirTest latest("./snapshots_conflict_latest");
    ChangelogDirTest rocks("./rocksdb");
    auto ctx = makeContextForSnapshotApply(GetParam(), regular.path, rocks.path);
    DB::DiskPtr regular_disk = std::make_shared<DB::DiskLocal>("regular", regular.path);
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("latest", latest.path);
    ctx->setSnapshotDisk(regular_disk);
    ctx->setLatestSnapshotDisk(latest_disk);

    constexpr std::string_view path = "snapshot_10_conflict.bin.zstd";
    writeSnapshotBufferToFile(regular_disk, String(path), makeSingleNodeSnapshotBuffer(ctx, 10, "/copy", "regular"));
    writeSnapshotBufferToFile(latest_disk, String(path), makeSingleNodeSnapshotBuffer(ctx, 10, "/copy", "latest"));

    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    EXPECT_TRUE(regular_disk->existsFile(String(path)));
    EXPECT_TRUE(latest_disk->existsFile(String(path)));
    ASSERT_NO_THROW(state_machine->init());
    EXPECT_EQ(committedNodeData(state_machine->getStorageUnsafe(), "/copy"), "latest");
}

TEST_P(CoordinationTest, StartupInventoriesDistinctSnapshotDisksInParallel)
{
    ChangelogDirTest regular("./snapshots_parallel_inventory_regular");
    ChangelogDirTest latest("./snapshots_parallel_inventory_latest");
    ChangelogDirTest rocks("./rocksdb");
    auto ctx = makeContextForSnapshotApply(GetParam(), regular.path, rocks.path);
    auto latch = std::make_shared<SnapshotInventoryLatch>();
    auto regular_disk = std::make_shared<SnapshotInventoryLatchDisk>("regular", regular.path, latch);
    auto latest_disk = std::make_shared<SnapshotInventoryLatchDisk>("latest", latest.path, latch);
    ctx->setSnapshotDisk(regular_disk);
    ctx->setLatestSnapshotDisk(latest_disk);

    DB::KeeperSnapshotManager manager(3, ctx, true);
    EXPECT_EQ(latch->arrivals, 2);
    EXPECT_EQ(manager.totalSnapshots(), 0);
}

TEST_P(CoordinationTest, StartupRemovesOrphanSnapshotMarkerImmediately)
{
    ChangelogDirTest snapshots("./snapshots");
    auto ctx = makeContextForSnapshotApply(GetParam(), snapshots.path);
    const auto disk = ctx->getSnapshotDisk();
    auto marker = disk->writeFile("tmp_snapshot_10_orphan000.bin.zstd");
    marker->finalize();

    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    EXPECT_FALSE(disk->existsFile("tmp_snapshot_10_orphan000.bin.zstd"));
    state_machine->init();
    EXPECT_FALSE(disk->existsFile("tmp_snapshot_10_orphan000.bin.zstd"));
}

TEST_P(CoordinationTest, ApplySnapshotReplacesCommittedState)
{
    ChangelogDirTest snapshots("./snapshots");

    auto ctx = makeContextForSnapshotApply(GetParam(), "./snapshots");
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();

    auto old_entry = makeCreateEntry(*state_machine, "/old", "old");
    state_machine->pre_commit(1, old_entry->get_buf());
    state_machine->commit(1, old_entry->get_buf());

    auto snapshot_storage = DB::KeeperStorage::create(500, "", ctx);
    addNode(*snapshot_storage,"/committed", "from_snapshot");
    TSA_SUPPRESS_WARNING_FOR_WRITE(snapshot_storage->zxid) = 1;

    nuraft::snapshot snapshot(1, 0, std::make_shared<nuraft::cluster_config>());
    auto snapshot_buf = makeSnapshotBufferFromStorage(*snapshot_storage, 1, ctx);
    saveSingleObjectSnapshot(*state_machine, snapshot, snapshot_buf);

    EXPECT_TRUE(state_machine->apply_snapshot(snapshot));

    auto & storage = state_machine->getStorageUnsafe();
    ASSERT_TRUE(committedNodeExists(storage, "/committed"));
    EXPECT_EQ(committedNodeData(storage, "/committed"), "from_snapshot");
    EXPECT_FALSE(committedNodeExists(storage, "/old"));
    EXPECT_EQ(state_machine->last_commit_index(), 1);
}

TEST_P(CoordinationTest, ApplySnapshotMicroseconds)
{
    ChangelogDirTest snapshots("./snapshots");

    auto ctx = makeContextForSnapshotApply(GetParam(), "./snapshots");
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();

    auto snapshot_storage = DB::KeeperStorage::create(500, "", ctx);
    addNode(*snapshot_storage, "/committed", "from_snapshot");
    TSA_SUPPRESS_WARNING_FOR_WRITE(snapshot_storage->zxid) = 1;

    nuraft::snapshot snapshot(1, 0, std::make_shared<nuraft::cluster_config>());
    auto snapshot_buf = makeSnapshotBufferFromStorage(*snapshot_storage, 1, ctx);
    saveSingleObjectSnapshot(*state_machine, snapshot, snapshot_buf);

    const auto applies_before = ProfileEvents::global_counters[ProfileEvents::KeeperSnapshotApplys];
    const auto apply_us_before = ProfileEvents::global_counters[ProfileEvents::KeeperSnapshotApplyMicroseconds];
    EXPECT_TRUE(state_machine->apply_snapshot(snapshot));
    EXPECT_GT(ProfileEvents::global_counters[ProfileEvents::KeeperSnapshotApplys], applies_before);
    EXPECT_GT(ProfileEvents::global_counters[ProfileEvents::KeeperSnapshotApplyMicroseconds], apply_us_before);
}

TEST_P(CoordinationTest, ApplySnapshotPreservesPreprocessedTailAboveSnapshotIndex)
{
    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest test("./logs");

    auto ctx = makeContextForSnapshotApply(GetParam(), "./snapshots", "./logs");
    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    auto base_entry = makeCreateEntry(*state_machine, "/committed", "base");
    changelog.append(base_entry);
    state_machine->pre_commit(1, base_entry->get_buf());
    state_machine->commit(1, base_entry->get_buf());

    auto set_entry = makeSetEntry(*state_machine, "/committed", "tail_update");
    changelog.append(set_entry);
    state_machine->pre_commit(2, set_entry->get_buf());

    auto create_tail_entry = makeCreateEntry(*state_machine, "/tail", "tail_create");
    changelog.append(create_tail_entry);
    state_machine->pre_commit(3, create_tail_entry->get_buf());

    changelog.end_of_append_batch(0, 0);

    auto snapshot_storage = DB::KeeperStorage::create(500, "", ctx);
    addNode(*snapshot_storage,"/committed", "base");
    TSA_SUPPRESS_WARNING_FOR_WRITE(snapshot_storage->zxid) = 1;

    nuraft::snapshot snapshot(1, 0, std::make_shared<nuraft::cluster_config>());
    auto snapshot_buf = makeSnapshotBufferFromStorage(*snapshot_storage, 1, ctx);
    saveSingleObjectSnapshot(*state_machine, snapshot, snapshot_buf);

    EXPECT_TRUE(state_machine->apply_snapshot(snapshot));
    ASSERT_TRUE(committedNodeExists(state_machine->getStorageUnsafe(), "/committed"));

    state_machine->commit(2, set_entry->get_buf());
    state_machine->commit(3, create_tail_entry->get_buf());

    auto & storage = state_machine->getStorageUnsafe();
    ASSERT_TRUE(committedNodeExists(storage, "/committed"));
    ASSERT_TRUE(committedNodeExists(storage, "/tail"));
    EXPECT_EQ(committedNodeData(storage, "/committed"), "tail_update");
    EXPECT_EQ(committedNodeData(storage, "/tail"), "tail_create");
    EXPECT_EQ(state_machine->last_commit_index(), 3);
}

TEST_P(CoordinationTest, ApplySnapshotPreservesEphemeralTailForClosePreprocess)
{
    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest test("./logs");

    auto ctx = makeContextForSnapshotApply(GetParam(), "./snapshots", "./logs");
    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    auto base_entry = makeCreateEntry(*state_machine, "/base", "base");
    changelog.append(base_entry);
    state_machine->pre_commit(1, base_entry->get_buf());
    state_machine->commit(1, base_entry->get_buf());

    static constexpr int64_t session_id = 7;
    auto ephemeral_entry = makeEphemeralCreateEntry(*state_machine, session_id, "/ephemeral", "tail_ephemeral");
    changelog.append(ephemeral_entry);
    state_machine->pre_commit(2, ephemeral_entry->get_buf());

    changelog.end_of_append_batch(0, 0);

    auto snapshot_storage = DB::KeeperStorage::create(500, "", ctx);
    addNode(*snapshot_storage,"/base", "base");
    TSA_SUPPRESS_WARNING_FOR_WRITE(snapshot_storage->zxid) = 1;

    nuraft::snapshot snapshot(1, 0, std::make_shared<nuraft::cluster_config>());
    auto snapshot_buf = makeSnapshotBufferFromStorage(*snapshot_storage, 1, ctx);
    saveSingleObjectSnapshot(*state_machine, snapshot, snapshot_buf);

    EXPECT_TRUE(state_machine->apply_snapshot(snapshot));

    auto close_entry = makeCloseEntry(*state_machine, session_id);
    changelog.append(close_entry);
    state_machine->pre_commit(3, close_entry->get_buf());

    state_machine->commit(2, ephemeral_entry->get_buf());
    ASSERT_TRUE(committedNodeExists(state_machine->getStorageUnsafe(), "/ephemeral"));

    state_machine->commit(3, close_entry->get_buf());
    EXPECT_FALSE(committedNodeExists(state_machine->getStorageUnsafe(), "/ephemeral"));
    EXPECT_EQ(state_machine->last_commit_index(), 3);
}

/// A node preprocessed entries 2..4 as the leader of term 1. A snapshot at 2 is installed: from a
/// leader of term 2 (diverged, NuRaft rolls back 4 and 3 and discards the log) or of term 1 (the
/// log continues the snapshot, NuRaft compacts it and the tail is replayed).
TEST_P(CoordinationTest, ApplySnapshotAfterDiscardingDivergedLog)
{
    static constexpr int64_t session_id = 1;
    static constexpr int64_t absorbed_xid = 2;

    for (uint64_t log_entry_version : {0, 1})
    {
        for (bool diverged : {true, false})
        {
            SCOPED_TRACE(fmt::format("log_entry_version {}, diverged {}", log_entry_version, diverged));

            ChangelogDirTest snapshots("./snapshots");
            ChangelogDirTest logs("./logs");

            auto settings = std::make_shared<DB::CoordinationSettings>();
            (*settings)[DB::CoordinationSetting::compress_snapshots_with_zstd_format] = true;
            auto ctx = ::makeKeeperContext(GetParam(), settings);
            ctx->setLocalLogsPreprocessed();
            ctx->setDigestEnabled(true);
            ctx->setSnapshotDisk(std::make_shared<DB::DiskLocal>("SnapshotDisk", "./snapshots"));
            ctx->setLogDisk(std::make_shared<DB::DiskLocal>("LogDisk", "./logs"));

            DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
            changelog.init(0, 1000);
            DB::SnapshotsQueue snapshots_queue{1};
            auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
            state_machine->init();
            state_machine->setLogStore(&changelog);

            const auto make_entry = [&](uint64_t term, int64_t xid, Coordination::ZooKeeperRequestPtr request)
            {
                request->xid = xid;
                DB::KeeperRequestBatch batch;
                batch.requests.push_back(DB::KeeperRequestForSession{.session_id = session_id, .request = std::move(request)});
                auto buffers = DB::KeeperStateMachine::serializeRequestBatch(batch, log_entry_version);
                EXPECT_EQ(buffers.size(), 1);
                return nuraft::cs_new<nuraft::log_entry>(term, buffers.at(0));
            };
            const auto make_create = [](const std::string & path, const std::string & data)
            {
                auto request = std::make_shared<Coordination::ZooKeeperCreateRequest>();
                request->path = path;
                request->data = data;
                return request;
            };
            const auto make_set = [](const std::string & path, const std::string & data)
            {
                auto request = std::make_shared<Coordination::ZooKeeperSetRequest>();
                request->path = path;
                request->data = data;
                request->version = -1;
                return request;
            };
            /// As in the PreAppendLogLeader branch of `KeeperServer::callbackFunc`.
            const auto leader_pre_append = [&](const LogEntryPtr & entry)
            {
                DB::KeeperStateMachine::ZooKeeperLogSerializationVersion serialization_version{};
                size_t patched_fields_offset = 0;
                auto & data = entry->get_buf();
                auto batch = state_machine->parseRequestBatch(
                    data, /*final=*/false, &serialization_version, &patched_fields_offset, entry.get());
                batch->first_zxid = state_machine->getNextZxid();
                auto digest = state_machine->preprocessBatch(*batch, /*lock_mutex=*/true);
                ASSERT_TRUE(digest.has_value());
                batch->digest = *digest;
                batch->committed_log_idx = static_cast<int64_t>(state_machine->last_commit_index());
                DB::KeeperStateMachine::patchSerializedRequestBatch(data, serialization_version, patched_fields_offset, *batch);
            };

            auto base_entry = make_entry(1, 1, make_create("/node", "base"));
            changelog.append(base_entry);
            state_machine->pre_commit(1, base_entry->get_buf());
            state_machine->commit(1, base_entry->get_buf());

            std::vector<LogEntryPtr> old_entries{
                make_entry(1, absorbed_xid, make_set("/node", "old_2")),
                make_entry(1, 3, make_create("/old", "x")),
                make_entry(1, 4, make_set("/node", "old_4"))};
            for (size_t i = 0; i < old_entries.size(); ++i)
            {
                leader_pre_append(old_entries[i]);
                changelog.append(old_entries[i]);
                state_machine->pre_commit(i + 2, old_entries[i]->get_buf());
            }
            changelog.end_of_append_batch(0, 0);
            waitDurableLogs(changelog);

            auto config = std::make_shared<nuraft::cluster_config>();
            DB::KeeperSnapshotManager manager(3, ctx, true);
            nuraft::ptr<nuraft::buffer> snapshot_buf;
            uint64_t snapshot_term = diverged ? 2 : 1;
            if (diverged)
            {
                auto leader_storage = DB::KeeperStorage::create(500, "", ctx);
                addNode(*leader_storage, "/node", "new_2");
                TSA_SUPPRESS_WARNING_FOR_WRITE(leader_storage->zxid) = 2;
                DB::KeeperStorageSnapshot leader_snapshot(
                    leader_storage.get(), std::make_shared<DB::SnapshotMetadata>(2, snapshot_term, config), nullptr, ctx->getWriteSnapshotVersion());
                snapshot_buf = manager.serializeSnapshotToBuffer(leader_snapshot);
            }
            else
            {
                state_machine->commit(2, old_entries[0]->get_buf());
                DB::KeeperStorageSnapshot leader_snapshot(
                    &state_machine->getStorageUnsafe(),
                    std::make_shared<DB::SnapshotMetadata>(2, snapshot_term, config),
                    nullptr,
                    ctx->getWriteSnapshotVersion());
                snapshot_buf = manager.serializeSnapshotToBuffer(leader_snapshot);
            }
            nuraft::snapshot snapshot(2, snapshot_term, config);
            saveSingleObjectSnapshot(*state_machine, snapshot, snapshot_buf);

            /// What NuRaft does to the log before it applies the snapshot.
            if (diverged)
            {
                state_machine->rollback(4, changelog.entry_at(4)->get_buf());
                state_machine->rollback(3, changelog.entry_at(3)->get_buf());
                ASSERT_TRUE(changelog.discard_all(2));
            }
            else
            {
                ASSERT_TRUE(changelog.compact(2));
            }
            ASSERT_TRUE(state_machine->apply_snapshot(snapshot));
            EXPECT_EQ(state_machine->last_commit_index(), 2);
            EXPECT_EQ(changelog.start_index(), 3);

            if (diverged)
            {
                auto & storage = state_machine->getStorageUnsafe();
                EXPECT_EQ(changelog.next_slot(), 3);
                EXPECT_EQ(storage.getLastUncommittedLogIdx(), 0);
                EXPECT_EQ(committedNodeData(storage, "/node"), "new_2");
                EXPECT_FALSE(committedNodeExists(storage, "/old"));
                EXPECT_EQ(uncommittedNodeData(storage, "/old"), "<NO NODE>");

                /// The new leader's entry has the key of the absorbed entry 2.
                auto new_entry = make_entry(2, absorbed_xid, make_create("/old", "y"));
                changelog.append(new_entry);
                state_machine->pre_commit(3, new_entry->get_buf());
                state_machine->commit(3, new_entry->get_buf());
                EXPECT_EQ(committedNodeData(storage, "/old"), "y");
                EXPECT_EQ(committedNodeData(storage, "/node"), "new_2");
                changelog.end_of_append_batch(0, 0);
                waitDurableLogs(changelog);

                DB::KeeperLogStore changelog_reader({}, {}, DB::ReadAheadSettings{}, ctx);
                changelog_reader.init(2, 1000);
                EXPECT_EQ(changelog_reader.next_slot(), 4);
                EXPECT_EQ(changelog_reader.entry_at(3)->get_term(), 2);
            }
            else
            {
                auto & storage = state_machine->getStorageUnsafe();
                EXPECT_EQ(changelog.next_slot(), 5);
                EXPECT_EQ(storage.getLastUncommittedLogIdx(), 4);
                state_machine->commit(3, old_entries[1]->get_buf());
                state_machine->commit(4, old_entries[2]->get_buf());
                EXPECT_EQ(committedNodeData(storage, "/node"), "old_4");
                EXPECT_EQ(committedNodeData(storage, "/old"), "x");
                EXPECT_EQ(state_machine->last_commit_index(), 4);
            }
        }
    }
}

/// As above, but the node stops right after saving the snapshot at 2, before NuRaft discards its log. The restart must
/// discard a log that does not continue the snapshot, with the entry at 2 kept (also with `reserved_log_items` = 0),
/// compacted (an older version compacted the log before aborting) or left by a purge that removed only the newest file.
/// The entries of a diverged log have a lower term than the snapshot, or a higher one (from a leader that never
/// committed them).
TEST_P(CoordinationTest, StartupDiscardsLogNotContinuingSnapshot)
{
    static constexpr int64_t session_id = 1;
    static constexpr uint64_t log_entry_version = 1;

    for (std::string_view state : {"kept", "compacted", "no_reserved_logs", "mid_purge"})
    {
        for (auto [diverged, higher_term] : {std::pair{true, false}, std::pair{true, true}, std::pair{false, false}})
        {
            /// Only a diverged install purges the log.
            if (state == "mid_purge" && !diverged)
                continue;
            /// Without the entry at 2, a log starting with a higher term is also what an install continuing the log leaves.
            if (higher_term && state == "compacted")
                continue;
            const uint64_t old_term = higher_term ? 3 : 1;
            SCOPED_TRACE(fmt::format("state {}, diverged {}, higher_term {}", state, diverged, higher_term));

            ChangelogDirTest snapshots("./snapshots");
            ChangelogDirTest logs("./logs");
            ChangelogDirTest crash_logs("./logs_crash");
            const auto log_settings
                = state == "compacted" || state == "mid_purge" ? DB::LogFileSettings{.rotate_interval = 2} : DB::LogFileSettings{};

            auto settings = std::make_shared<DB::CoordinationSettings>();
            (*settings)[DB::CoordinationSetting::compress_snapshots_with_zstd_format] = true;
            auto snapshot_disk = std::make_shared<DB::DiskLocal>("SnapshotDisk", "./snapshots");
            auto log_disk = std::make_shared<DB::DiskLocal>("LogDisk", "./logs");
            const auto make_context = [&]
            {
                auto ctx = ::makeKeeperContext(GetParam(), settings);
                ctx->setDigestEnabled(true);
                ctx->setSnapshotDisk(snapshot_disk);
                ctx->setLogDisk(log_disk);
                return ctx;
            };

            {
                auto ctx = make_context();
                ctx->setLocalLogsPreprocessed();
                DB::KeeperLogStore changelog(log_settings, {}, DB::ReadAheadSettings{}, ctx);
                changelog.init(0, 1000);
                DB::SnapshotsQueue snapshots_queue{1};
                auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
                state_machine->init();
                state_machine->setLogStore(&changelog);

                const auto make_entry = [&](uint64_t term, int64_t xid, Coordination::ZooKeeperRequestPtr request)
                {
                    request->xid = xid;
                    DB::KeeperRequestBatch batch;
                    batch.requests.push_back(DB::KeeperRequestForSession{.session_id = session_id, .request = std::move(request)});
                    auto buffers = DB::KeeperStateMachine::serializeRequestBatch(batch, log_entry_version);
                    EXPECT_EQ(buffers.size(), 1);
                    return nuraft::cs_new<nuraft::log_entry>(term, buffers.at(0));
                };
                const auto make_create = [](const std::string & path, const std::string & data)
                {
                    auto request = std::make_shared<Coordination::ZooKeeperCreateRequest>();
                    request->path = path;
                    request->data = data;
                    return request;
                };
                const auto make_set = [](const std::string & path, const std::string & data)
                {
                    auto request = std::make_shared<Coordination::ZooKeeperSetRequest>();
                    request->path = path;
                    request->data = data;
                    request->version = -1;
                    return request;
                };
                const auto leader_pre_append = [&](const LogEntryPtr & entry)
                {
                    DB::KeeperStateMachine::ZooKeeperLogSerializationVersion serialization_version{};
                    size_t patched_fields_offset = 0;
                    auto & data = entry->get_buf();
                    auto batch = state_machine->parseRequestBatch(
                        data, /*final=*/false, &serialization_version, &patched_fields_offset, entry.get());
                    batch->first_zxid = state_machine->getNextZxid();
                    auto digest = state_machine->preprocessBatch(*batch, /*lock_mutex=*/true);
                    ASSERT_TRUE(digest.has_value());
                    batch->digest = *digest;
                    batch->committed_log_idx = static_cast<int64_t>(state_machine->last_commit_index());
                    DB::KeeperStateMachine::patchSerializedRequestBatch(data, serialization_version, patched_fields_offset, *batch);
                };

                auto base_entry = make_entry(1, 1, make_create("/node", "base"));
                changelog.append(base_entry);
                state_machine->pre_commit(1, base_entry->get_buf());
                state_machine->commit(1, base_entry->get_buf());

                std::vector<LogEntryPtr> old_entries{
                    make_entry(old_term, 2, make_set("/node", "old_2")),
                    make_entry(old_term, 3, make_create("/old", "x")),
                    make_entry(old_term, 4, make_set("/node", "old_4"))};
                for (size_t i = 0; i < old_entries.size(); ++i)
                {
                    leader_pre_append(old_entries[i]);
                    changelog.append(old_entries[i]);
                    state_machine->pre_commit(i + 2, old_entries[i]->get_buf());
                }
                changelog.end_of_append_batch(0, 0);
                waitDurableLogs(changelog);

                auto config = std::make_shared<nuraft::cluster_config>();
                DB::KeeperSnapshotManager manager(3, ctx, true);
                nuraft::ptr<nuraft::buffer> snapshot_buf;
                uint64_t snapshot_term = diverged ? 2 : 1;
                if (diverged)
                {
                    auto leader_storage = DB::KeeperStorage::create(500, "", ctx);
                    addNode(*leader_storage, "/node", "new_2");
                    TSA_SUPPRESS_WARNING_FOR_WRITE(leader_storage->zxid) = 2;
                    DB::KeeperStorageSnapshot leader_snapshot(
                        leader_storage.get(), std::make_shared<DB::SnapshotMetadata>(2, snapshot_term, config), nullptr, ctx->getWriteSnapshotVersion());
                    snapshot_buf = manager.serializeSnapshotToBuffer(leader_snapshot);
                }
                else
                {
                    state_machine->commit(2, old_entries[0]->get_buf());
                    DB::KeeperStorageSnapshot leader_snapshot(
                        &state_machine->getStorageUnsafe(),
                        std::make_shared<DB::SnapshotMetadata>(2, snapshot_term, config),
                        nullptr,
                        ctx->getWriteSnapshotVersion());
                    snapshot_buf = manager.serializeSnapshotToBuffer(leader_snapshot);
                }
                nuraft::snapshot snapshot(2, snapshot_term, config);
                saveSingleObjectSnapshot(*state_machine, snapshot, snapshot_buf);
                if (state == "compacted")
                    ASSERT_TRUE(changelog.compact(2));
                if (state == "mid_purge")
                {
                    /// Copy the logs when the purge has removed changelog_3_4 and waits to remove changelog_1_2.
                    DB::FailPointInjection::enableFailPoint(DB::FailPoints::keeper_changelog_removed_from_disk_set);
                    std::thread discarder([&] { changelog.discard_all(2); });
                    DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_changelog_removed_from_disk_set);
                    DB::FailPointInjection::notifyFailPoint(DB::FailPoints::keeper_changelog_removed_from_disk_set);
                    DB::FailPointInjection::waitForPause(DB::FailPoints::keeper_changelog_removed_from_disk_set);
                    fs::copy("./logs", "./logs_crash", fs::copy_options::recursive);
                    DB::FailPointInjection::disableFailPoint(DB::FailPoints::keeper_changelog_removed_from_disk_set);
                    discarder.join();
                }
            }

            if (state == "mid_purge")
            {
                fs::remove_all("./logs");
                fs::rename("./logs_crash", "./logs");
            }

            auto ctx2 = make_context();
            /// Loads the log as `KeeperServer::startup` does.
            DB::KeeperStateManager state_manager(1, "localhost", 9181, ctx2);
            DB::SnapshotsQueue snapshots_queue2{1};
            auto state_machine2 = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue2, ctx2, nullptr);
            state_machine2->init();
            EXPECT_EQ(state_machine2->last_commit_index(), 2);
            state_manager.loadLogStore(state_machine2->last_commit_index(), state == "no_reserved_logs" ? 0 : 1000);
            auto & changelog2 = *state_manager.getLogStore();
            state_machine2->setLogStore(&changelog2);
            EXPECT_EQ(changelog2.next_slot(), state == "mid_purge" ? 3 : 5);
            if (state == "compacted")
            {
                EXPECT_EQ(changelog2.start_index(), 3);
                EXPECT_EQ(changelog2.term_at(3), old_term);
            }
            else
            {
                if (state == "no_reserved_logs")
                    EXPECT_EQ(changelog2.start_index(), 2);
                EXPECT_EQ(changelog2.term_at(2), old_term);
            }

            EXPECT_EQ(state_machine2->discardLogNotContinuingSnapshot(), diverged);
            if (diverged)
            {
                EXPECT_EQ(changelog2.start_index(), 3);
                EXPECT_EQ(changelog2.next_slot(), 3);
                DB::KeeperLogStore changelog_reader(log_settings, {}, DB::ReadAheadSettings{}, ctx2);
                changelog_reader.init(2, 1000);
                EXPECT_EQ(changelog_reader.next_slot(), 3);
            }
            else
            {
                EXPECT_EQ(changelog2.next_slot(), 5);
                ctx2->setLocalLogsPreprocessed();
                state_machine2->preprocessUncommittedLogEntries(3, 5, /*lock_mutex=*/true);
                EXPECT_EQ(state_machine2->getStorageUnsafe().getLastUncommittedLogIdx(), 4);
            }
        }
    }
}

TEST_P(CoordinationTest, CorruptSnapshotPrefixFailsBeforeDroppingStorage)
{
    ChangelogDirTest snapshots("./snapshots");

    auto ctx = makeContextForSnapshotApply(GetParam(), "./snapshots");
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();

    auto old_entry = makeCreateEntry(*state_machine, "/old", "old");
    state_machine->pre_commit(1, old_entry->get_buf());
    state_machine->commit(1, old_entry->get_buf());

    auto snapshot_storage = DB::KeeperStorage::create(500, "", ctx);
    addNode(*snapshot_storage,"/replacement", "replacement");
    TSA_SUPPRESS_WARNING_FOR_WRITE(snapshot_storage->zxid) = 1;

    nuraft::snapshot snapshot(1, 0, std::make_shared<nuraft::cluster_config>());
    auto snapshot_buf = makeSnapshotBufferFromStorage(*snapshot_storage, 1, ctx);
    saveSingleObjectSnapshot(*state_machine, snapshot, snapshot_buf);

    auto snapshot_files = snapshotFilesForIdx("./snapshots", 1);
    ASSERT_EQ(snapshot_files.size(), 1);
    DB::WriteBufferFromFile plain_buf(
        "./snapshots/" + snapshot_files[0],
        DB::DBMS_DEFAULT_BUFFER_SIZE,
        O_APPEND | O_CREAT | O_WRONLY);
    plain_buf.truncate(0);
    plain_buf.finalize();

    EXPECT_THROW(state_machine->apply_snapshot(snapshot), DB::Exception);

    auto & storage = state_machine->getStorageUnsafe();
    ASSERT_TRUE(committedNodeExists(storage, "/old"));
    EXPECT_EQ(committedNodeData(storage, "/old"), "old");
}

namespace
{
/// Serialize a snapshot of `storage` for log index `idx` into a buffer, using a manager over an
/// ISOLATED empty disk — a throwaway manager over the real snapshot disk would run a ctor
/// retention pass pruning the on-disk snapshots the test asserts about. Buffer content is
/// identical (serialization is disk-independent).
nuraft::ptr<nuraft::buffer> makeInstallBuffer(
    DB::KeeperStorage & storage, uint64_t idx, const DB::KeeperContextPtr & version_ctx)
{
    static int iso_counter = 0;
    const int iso_id = iso_counter;
    ++iso_counter;
    const std::string iso_path = fmt::format("./iso_buf_{}", iso_id);
    fs::remove_all(iso_path);
    fs::create_directory(iso_path);
    SCOPE_EXIT({ fs::remove_all(iso_path); });

    auto iso_settings = std::make_shared<DB::CoordinationSettings>();
    auto iso_ctx = std::make_shared<DB::KeeperContext>(true, iso_settings);
    iso_ctx->setLocalLogsPreprocessed();
    iso_ctx->setDigestEnabled(true);
    iso_ctx->setSnapshotDisk(std::make_shared<DB::DiskLocal>("IsoBufDisk", iso_path));

    DB::KeeperSnapshotManager manager(3, iso_ctx, true);
    DB::KeeperStorageSnapshot snapshot(
        &storage, idx, nullptr, version_ctx->getWriteSnapshotVersion());
    return manager.serializeSnapshotToBuffer(snapshot);
}

/// Build a state-equivalent "install" snapshot file for `idx` (term 0) holding a single marker
/// node and save it through the receive path without applying it. Mirrors a fully received but
/// not-yet-applied snapshot install.
void saveInstallSnapshot(
    DB::KeeperStateMachine & state_machine,
    const DB::KeeperContextPtr & ctx,
    uint64_t idx,
    const std::string & marker)
{
    auto storage = DB::KeeperStorage::create(500, "", ctx);
    addNode(*storage, marker, marker);
    TSA_SUPPRESS_WARNING_FOR_WRITE(storage->zxid) = idx;
    nuraft::snapshot snap(idx, 0, std::make_shared<nuraft::cluster_config>());
    auto buf = makeInstallBuffer(*storage, idx, ctx);
    saveSingleObjectSnapshot(state_machine, snap, buf);
}
}

/// HARD CONSTRAINT: snapshot 5 saved but never applied (leader died), then a new leader installs
/// the older snapshot 3 — must converge. A naive "only stamp the mark if monotonic" guard would
/// skip the apply of 3 and silently diverge.
TEST_P(CoordinationTest, InterruptedInstallThenOlderReinstallConverges)
{
    ChangelogDirTest snapshots("./snapshots");

    auto ctx = makeContextForSnapshotApply(GetParam(), "./snapshots");
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();

    auto old_entry = makeCreateEntry(*state_machine, "/old", "old");
    state_machine->pre_commit(1, old_entry->get_buf());
    state_machine->commit(1, old_entry->get_buf());

    /// Local create win at 1 -> mark 1.
    nuraft::snapshot s1(1, 0, std::make_shared<nuraft::cluster_config>());
    {
        auto info = executeCreateSnapshotTask(*state_machine, snapshots_queue, s1);
        ASSERT_NE(info, nullptr);
    }
    ASSERT_NE(state_machine->last_snapshot(), nullptr);
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 1);

    /// Save a full install of 5, do NOT apply it (leader died).
    saveInstallSnapshot(*state_machine, ctx, 5, "/from_snap5");
    /// The fix's discriminator: the high-water mark stays at 1 (master would regress to 5).
    ASSERT_NE(state_machine->last_snapshot(), nullptr);
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 1);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 5).size(), 1u);

    /// New leader installs the older snapshot 3, then applies it.
    saveInstallSnapshot(*state_machine, ctx, 3, "/from_snap3");
    nuraft::snapshot s3(3, 0, std::make_shared<nuraft::cluster_config>());
    EXPECT_TRUE(state_machine->apply_snapshot(s3));

    auto & storage = state_machine->getStorageUnsafe();
    EXPECT_TRUE(committedNodeExists(storage, "/from_snap3"));
    EXPECT_FALSE(committedNodeExists(storage, "/from_snap5"));
    EXPECT_FALSE(committedNodeExists(storage, "/old"));
    EXPECT_EQ(state_machine->last_commit_index(), 3);
    ASSERT_NE(state_machine->last_snapshot(), nullptr);
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 3);

    /// Replay continues from idx 4.
    auto tail_entry = makeCreateEntry(*state_machine, "/tail", "tail");
    state_machine->pre_commit(4, tail_entry->get_buf());
    state_machine->commit(4, tail_entry->get_buf());
    EXPECT_TRUE(committedNodeExists(state_machine->getStorageUnsafe(), "/tail"));
    EXPECT_EQ(state_machine->last_commit_index(), 4);
}

/// A stale duplicate install at a lower index must not regress the high-water mark or clobber the
/// cached snapshot size.
TEST_P(CoordinationTest, StaleDuplicateInstallKeepsHighWaterMarkAndSize)
{
    ChangelogDirTest snapshots("./snapshots");

    auto ctx = makeContextForSnapshotApply(GetParam(), "./snapshots");
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();

    auto e1 = makeCreateEntry(*state_machine, "/n1", "v1");
    state_machine->pre_commit(1, e1->get_buf());
    state_machine->commit(1, e1->get_buf());
    auto e2 = makeCreateEntry(*state_machine, "/n2", "v2");
    state_machine->pre_commit(2, e2->get_buf());
    state_machine->commit(2, e2->get_buf());

    nuraft::snapshot s2(2, 0, std::make_shared<nuraft::cluster_config>());
    {
        auto info = executeCreateSnapshotTask(*state_machine, snapshots_queue, s2);
        ASSERT_NE(info, nullptr);
    }
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 2);
    const uint64_t expected_size = state_machine->getLatestSnapshotSize();
    EXPECT_GT(expected_size, 0u);

    /// Save a stale install of 1 -> map {1,2}, pending 1, mark still 2, size unchanged.
    saveInstallSnapshot(*state_machine, ctx, 1, "/stale");
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 2);
    EXPECT_EQ(state_machine->getLatestSnapshotSize(), expected_size);

    /// A later local create at 3 still works and advances the mark.
    auto e3 = makeCreateEntry(*state_machine, "/n3", "v3");
    state_machine->pre_commit(3, e3->get_buf());
    state_machine->commit(3, e3->get_buf());
    nuraft::snapshot s3(3, 0, std::make_shared<nuraft::cluster_config>());
    {
        auto info = executeCreateSnapshotTask(*state_machine, snapshots_queue, s3);
        ASSERT_NE(info, nullptr);
    }
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 3).size(), 1u);
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 3);
}

/// After a restart, a snapshot that was saved but never applied is the newest disk snapshot and
/// `init` recovers from it (a fully saved snapshot is a valid committed prefix).
TEST_P(CoordinationTest, RestartAfterSavedButNotAppliedRecoversNewestDiskSnapshot)
{
    ChangelogDirTest snapshots("./snapshots");

    {
        auto ctx = makeContextForSnapshotApply(GetParam(), "./snapshots");
        DB::SnapshotsQueue snapshots_queue{1};
        auto sm1 = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
        sm1->init();

        auto e1 = makeCreateEntry(*sm1, "/old", "old");
        sm1->pre_commit(1, e1->get_buf());
        sm1->commit(1, e1->get_buf());

        saveInstallSnapshot(*sm1, ctx, 5, "/from_snap5");
        EXPECT_EQ(snapshotFilesForIdx("./snapshots", 5).size(), 1u);
        /// sm1 destroyed without applying snapshot 5.
    }

    {
        auto ctx2 = makeContextForSnapshotApply(GetParam(), "./snapshots");
        DB::SnapshotsQueue snapshots_queue2{1};
        auto sm2 = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue2, ctx2, nullptr);
        sm2->init();

        ASSERT_NE(sm2->last_snapshot(), nullptr);
        EXPECT_EQ(sm2->last_snapshot()->get_last_log_idx(), 5);
        auto & storage = sm2->getStorageUnsafe();
        EXPECT_TRUE(committedNodeExists(storage, "/from_snap5"));
        EXPECT_FALSE(committedNodeExists(storage, "/old"));
        EXPECT_EQ(sm2->last_commit_index(), 5);

        /// A stale save at 3 after restart does not regress the mark.
        saveInstallSnapshot(*sm2, ctx2, 3, "/from_snap3");
        EXPECT_EQ(sm2->last_snapshot()->get_last_log_idx(), 5);
    }
}

/// The file name index and the metadata index are checked separately: a received snapshot is saved
/// under the request's index whatever its metadata says.
TEST_P(CoordinationTest, InitRefusesSnapshotWithoutNextLogIndex)
{
    constexpr uint64_t max_idx = std::numeric_limits<uint64_t>::max();
    const std::vector<std::pair<uint64_t, uint64_t>> cases = {{max_idx, max_idx}, {5, max_idx}, {max_idx, 5}, {5, 5}};
    for (const auto & [file_idx, meta_idx] : cases)
    {
        SCOPED_TRACE(fmt::format("file index {}, metadata index {}", file_idx, meta_idx));
        ChangelogDirTest snapshots("./snapshots");

        {
            auto ctx = makeContextForSnapshotApply(GetParam(), "./snapshots");
            DB::SnapshotsQueue snapshots_queue{1};
            auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
            state_machine->init();

            auto snapshot_storage = DB::KeeperStorage::create(500, "", ctx);
            addNode(*snapshot_storage, "/from_snapshot", "data");
            TSA_SUPPRESS_WARNING_FOR_WRITE(snapshot_storage->zxid) = 5;

            nuraft::snapshot snapshot(file_idx, 0, std::make_shared<nuraft::cluster_config>());
            saveSingleObjectSnapshot(*state_machine, snapshot, makeSnapshotBufferFromStorage(*snapshot_storage, meta_idx, ctx));
            ASSERT_EQ(snapshotFilesForIdx("./snapshots", file_idx).size(), 1u);
        }

        auto ctx = makeContextForSnapshotApply(GetParam(), "./snapshots");
        DB::SnapshotsQueue snapshots_queue{1};
        auto restarted = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
        if (file_idx == max_idx || meta_idx == max_idx)
        {
            try
            {
                restarted->init();
                ADD_FAILURE() << "init() loaded the snapshot, last commit index " << restarted->last_commit_index();
            }
            catch (const DB::Exception & e)
            {
                EXPECT_EQ(e.code(), DB::ErrorCodes::CORRUPTED_DATA) << e.message();
            }
        }
        else
        {
            restarted->init();
            EXPECT_EQ(restarted->last_commit_index(), 5);
            EXPECT_TRUE(committedNodeExists(restarted->getStorageUnsafe(), "/from_snapshot"));
        }
    }
}

/// The high-water mark's backing file stays servable (protected from retention) and the mark never
/// regresses under a sequence of saved-but-not-applied installs.
TEST_P(CoordinationTest, HighWaterMarkStaysServableAndNeverRegressesUnderReceiveSequences)
{
    ChangelogDirTest snapshots("./snapshots");

    auto ctx = makeContextForSnapshotApply(GetParam(), "./snapshots");
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();

    /// (1) commits 1-2, create win at 2 -> map {2}, mark/protected 2.
    auto e1 = makeCreateEntry(*state_machine, "/n1", "v1");
    state_machine->pre_commit(1, e1->get_buf());
    state_machine->commit(1, e1->get_buf());
    auto e2 = makeCreateEntry(*state_machine, "/n2", "v2");
    state_machine->pre_commit(2, e2->get_buf());
    state_machine->commit(2, e2->get_buf());
    nuraft::snapshot s2(2, 0, std::make_shared<nuraft::cluster_config>());
    {
        auto info = executeCreateSnapshotTask(*state_machine, snapshots_queue, s2);
        ASSERT_NE(info, nullptr);
    }
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 2);

    /// (2) save full 5 then 3 -> {2,3,5}, mark 2 after each.
    saveInstallSnapshot(*state_machine, ctx, 5, "/snap5");
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 2);
    saveInstallSnapshot(*state_machine, ctx, 3, "/snap3");
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 2);

    /// (3) save 4 -> {2,3,4,5}: candidate 2 pinned, 4 <= keep(3)+1 -> nothing pruned.
    saveInstallSnapshot(*state_machine, ctx, 4, "/snap4");
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 2).size(), 1u);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 3).size(), 1u);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 4).size(), 1u);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 5).size(), 1u);

    /// (4) save 6 -> remove 3 -> {2,4,5,6}; the mark's file (2) stays servable.
    saveInstallSnapshot(*state_machine, ctx, 6, "/snap6");
    EXPECT_TRUE(snapshotFilesForIdx("./snapshots", 3).empty());
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 2).size(), 1u);
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 2);

    /// (5) create-skip servability: returns the mark's file (snapshot_2), not the map max.
    {
        nuraft::snapshot s2_again(2, 0, std::make_shared<nuraft::cluster_config>());
        auto info = executeCreateSnapshotTask(*state_machine, snapshots_queue, s2_again);
        ASSERT_NE(info, nullptr);
        EXPECT_EQ(DB::getLogIdxFromSnapshotPath(info->path), 2u);
    }

    /// (6) apply snapshot 6 -> mark advances to 6.
    {
        nuraft::snapshot s6(6, 0, std::make_shared<nuraft::cluster_config>());
        EXPECT_TRUE(state_machine->apply_snapshot(s6));
        EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 6);
    }

    /// (7) protection moved to 6: save 7 -> remove 2 then 4 -> {5,6,7}; mark 6 + its file survive.
    saveInstallSnapshot(*state_machine, ctx, 7, "/snap7");
    EXPECT_TRUE(snapshotFilesForIdx("./snapshots", 2).empty());
    EXPECT_TRUE(snapshotFilesForIdx("./snapshots", 4).empty());
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 6).size(), 1u);
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 6);
}

/// A covered stale apply (s.idx < pending, but local commits already cover s.idx) skips without
/// divergence and leaves the pending intact for its own apply.
TEST_P(CoordinationTest, CoveredStaleApplySkipsWithoutDivergence)
{
    ChangelogDirTest snapshots("./snapshots");

    auto ctx = makeContextForSnapshotApply(GetParam(), "./snapshots");
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();

    for (uint64_t idx = 1; idx <= 3; ++idx)
    {
        auto entry = makeCreateEntry(*state_machine, fmt::format("/n{}", idx), "v");
        state_machine->pre_commit(idx, entry->get_buf());
        state_machine->commit(idx, entry->get_buf());
    }
    EXPECT_EQ(state_machine->last_commit_index(), 3);

    saveInstallSnapshot(*state_machine, ctx, 5, "/from_snap5"); /// pending 5, mark null

    /// Covered skip: 3 < pending 5, but last committed (3) >= 3.
    nuraft::snapshot s3(3, 0, std::make_shared<nuraft::cluster_config>());
    EXPECT_TRUE(state_machine->apply_snapshot(s3));
    EXPECT_TRUE(committedNodeExists(state_machine->getStorageUnsafe(), "/n1"));
    EXPECT_FALSE(committedNodeExists(state_machine->getStorageUnsafe(), "/from_snap5"));
    EXPECT_EQ(state_machine->last_commit_index(), 3);
    EXPECT_EQ(state_machine->last_snapshot(), nullptr);

    /// The pending survived the covered skip and applies its own snapshot.
    nuraft::snapshot s5(5, 0, std::make_shared<nuraft::cluster_config>());
    EXPECT_TRUE(state_machine->apply_snapshot(s5));
    EXPECT_TRUE(committedNodeExists(state_machine->getStorageUnsafe(), "/from_snap5"));
    EXPECT_EQ(state_machine->last_commit_index(), 5);
    ASSERT_NE(state_machine->last_snapshot(), nullptr);
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 5);
}

/// NuRaft does not apply a received snapshot that its commit index already covers (a follower that
/// dropped the transfer on a new term commits the new leader's log), so local commits that reach the
/// pending install release its retention pin. A pending install above the commits stays applicable.
/// Commits of config entries release it the same way.
TEST_P(CoordinationTest, PendingInstallCoveredByLocalCommitsIsReleased)
{
    ChangelogDirTest snapshots("./snapshots");

    auto ctx = makeContextForSnapshotApply(GetParam(), "./snapshots");
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();

    const auto commit_create = [&](uint64_t idx)
    {
        auto entry = makeCreateEntry(*state_machine, fmt::format("/n{}", idx), "v");
        state_machine->pre_commit(idx, entry->get_buf());
        state_machine->commit(idx, entry->get_buf());
    };

    for (uint64_t idx = 1; idx <= 2; ++idx)
        commit_create(idx);

    /// Pending 3, then commits 3-6 cover it, with local creates at 4, 5, 6 -> {3,4,5,6} before
    /// retention; the received 3 is neither the mark (6) nor pending anymore, so it is pruned.
    saveInstallSnapshot(*state_machine, ctx, 3, "/from_snap3");
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 3).size(), 1u);
    for (uint64_t idx = 3; idx <= 6; ++idx)
    {
        commit_create(idx);
        if (idx >= 4)
        {
            nuraft::snapshot s(idx, 0, std::make_shared<nuraft::cluster_config>());
            auto info = executeCreateSnapshotTask(*state_machine, snapshots_queue, s);
            ASSERT_NE(info, nullptr);
        }
    }
    EXPECT_TRUE(snapshotFilesForIdx("./snapshots", 3).empty());
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 4).size(), 1u);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 6).size(), 1u);
    EXPECT_TRUE(committedNodeExists(state_machine->getStorageUnsafe(), "/n6"));
    EXPECT_FALSE(committedNodeExists(state_machine->getStorageUnsafe(), "/from_snap3"));
    EXPECT_EQ(state_machine->last_commit_index(), 6);
    ASSERT_NE(state_machine->last_snapshot(), nullptr);
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 6);

    /// Pending 10 with commits 7-9 below it is not released and applies.
    saveInstallSnapshot(*state_machine, ctx, 10, "/from_snap10");
    for (uint64_t idx = 7; idx <= 9; ++idx)
        commit_create(idx);
    nuraft::snapshot s10(10, 0, std::make_shared<nuraft::cluster_config>());
    EXPECT_TRUE(state_machine->apply_snapshot(s10));
    EXPECT_TRUE(committedNodeExists(state_machine->getStorageUnsafe(), "/from_snap10"));
    EXPECT_EQ(state_machine->last_commit_index(), 10);
    ASSERT_NE(state_machine->last_snapshot(), nullptr);
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 10);

    saveInstallSnapshot(*state_machine, ctx, 11, "/from_snap11");
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 11).size(), 1u);
    for (uint64_t idx = 11; idx <= 14; ++idx)
    {
        auto conf = std::make_shared<nuraft::cluster_config>(idx, idx - 1);
        state_machine->commit_config(idx, conf);
        if (idx >= 12)
        {
            nuraft::snapshot s(idx, 0, std::make_shared<nuraft::cluster_config>());
            auto info = executeCreateSnapshotTask(*state_machine, snapshots_queue, s);
            ASSERT_NE(info, nullptr);
        }
    }
    EXPECT_TRUE(snapshotFilesForIdx("./snapshots", 11).empty());
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 14).size(), 1u);
    EXPECT_FALSE(committedNodeExists(state_machine->getStorageUnsafe(), "/from_snap11"));
    EXPECT_EQ(state_machine->last_commit_index(), 14);
    ASSERT_NE(state_machine->last_snapshot(), nullptr);
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 14);
}

/// Keeper opts in to `keeps_received_snapshot_apart`: the objects of an unfinished transfer do not change the state that
/// commits change, and the next local snapshot, or commits that reach the transfer's snapshot, remove its files.
TEST_P(CoordinationTest, ReceivedObjectsKeptApartUntilApply)
{
    ChangelogDirTest snapshots("./snapshots");

    auto ctx = makeContextForSnapshotApply(GetParam(), "./snapshots");
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();

    const auto commit_create = [&](uint64_t idx)
    {
        auto entry = makeCreateEntry(*state_machine, fmt::format("/n{}", idx), "v");
        state_machine->pre_commit(idx, entry->get_buf());
        state_machine->commit(idx, entry->get_buf());
    };

    for (uint64_t idx = 1; idx <= 2; ++idx)
        commit_create(idx);

    ASSERT_TRUE(state_machine->keeps_received_snapshot_apart());

    auto storage = DB::KeeperStorage::create(500, "", ctx);
    addNode(*storage, "/from_snap10", "x");
    auto buf = makeInstallBuffer(*storage, 10, ctx);
    ASSERT_GT(buf->size(), 1);
    nuraft::snapshot s10(10, 0, std::make_shared<nuraft::cluster_config>());
    uint64_t obj_id = 0;
    state_machine->save_logical_snp_obj(
        s10, obj_id, *sliceBuffer(buf, 0, buf->size() / 2), /*is_first_obj=*/true, /*is_last_obj=*/false);
    EXPECT_EQ(obj_id, 1);
    EXPECT_FALSE(snapshotFilesForIdx("./snapshots", 10, /*include_tmp_markers=*/true).empty());

    for (uint64_t idx = 3; idx <= 5; ++idx)
        commit_create(idx);

    EXPECT_TRUE(committedNodeExists(state_machine->getStorageUnsafe(), "/n5"));
    EXPECT_FALSE(committedNodeExists(state_machine->getStorageUnsafe(), "/from_snap10"));
    EXPECT_EQ(state_machine->last_commit_index(), 5);
    EXPECT_EQ(state_machine->last_snapshot(), nullptr);

    nuraft::snapshot s5(5, 0, std::make_shared<nuraft::cluster_config>());
    auto info = executeCreateSnapshotTask(*state_machine, snapshots_queue, s5);
    ASSERT_NE(info, nullptr);
    EXPECT_TRUE(snapshotFilesForIdx("./snapshots", 10, /*include_tmp_markers=*/true).empty());
    ASSERT_NE(state_machine->last_snapshot(), nullptr);
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 5);

    auto storage20 = DB::KeeperStorage::create(500, "", ctx);
    addNode(*storage20, "/from_snap20", "x");
    auto buf20 = makeInstallBuffer(*storage20, 20, ctx);
    ASSERT_GT(buf20->size(), 1);
    nuraft::snapshot s20(20, 0, std::make_shared<nuraft::cluster_config>());
    uint64_t obj_id20 = 0;
    state_machine->save_logical_snp_obj(
        s20, obj_id20, *sliceBuffer(buf20, 0, buf20->size() / 2), /*is_first_obj=*/true, /*is_last_obj=*/false);
    EXPECT_EQ(obj_id20, 1);
    EXPECT_FALSE(snapshotFilesForIdx("./snapshots", 20, /*include_tmp_markers=*/true).empty());

    for (uint64_t idx = 6; idx <= 19; ++idx)
        commit_create(idx);
    EXPECT_FALSE(snapshotFilesForIdx("./snapshots", 20, /*include_tmp_markers=*/true).empty());

    commit_create(20);
    EXPECT_TRUE(snapshotFilesForIdx("./snapshots", 20, /*include_tmp_markers=*/true).empty());
    EXPECT_FALSE(committedNodeExists(state_machine->getStorageUnsafe(), "/from_snap20"));
    EXPECT_EQ(state_machine->last_commit_index(), 20);
    ASSERT_NE(state_machine->last_snapshot(), nullptr);
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 5);
}

/// A queued same-index create that drains after a state-equivalent install at the same index was
/// saved (but not applied) writes a fresh unique file, then publish adopts the registered install
/// entry and retires+unlinks the loser. The armed disk (failing any write whose path matches the
/// registered file's name) is the discriminator: a regression that rewrites it in place would throw.
TEST_P(CoordinationTest, QueuedSameIndexCreateAdoptsRegisteredInstallSnapshot)
{
    ChangelogDirTest snapshots("./snapshots");

    {
        auto settings = std::make_shared<DB::CoordinationSettings>();
        (*settings)[DB::CoordinationSetting::compress_snapshots_with_zstd_format] = true;
        auto ctx = ::makeKeeperContext(GetParam(), settings);
        ctx->setLocalLogsPreprocessed();
        ctx->setDigestEnabled(true);
        /// The registered idx-5 file gets a unique name; its prefix is set after the install save.
        auto throwing_disk = std::make_shared<ThrowingSnapshotDisk>(
            "SnapshotDisk", "./snapshots", "__placeholder_set_after_install__", SnapshotDiskFailureMode::OpenFileAfterCreate);
        ctx->setSnapshotDisk(throwing_disk);
        throwing_disk->disarm();

        DB::SnapshotsQueue snapshots_queue{1};
        auto sm1 = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
        sm1->init();

        for (uint64_t idx = 1; idx <= 5; ++idx)
        {
            auto entry = makeCreateEntry(*sm1, fmt::format("/n{}", idx), "v");
            sm1->pre_commit(idx, entry->get_buf());
            sm1->commit(idx, entry->get_buf());

            if (idx == 1)
            {
                /// Local create win at 1 -> mark 1.
                nuraft::snapshot s1(1, 0, std::make_shared<nuraft::cluster_config>());
                auto info = executeCreateSnapshotTask(*sm1, snapshots_queue, s1);
                ASSERT_NE(info, nullptr);
            }
        }
        EXPECT_EQ(sm1->last_snapshot()->get_last_log_idx(), 1);

        /// Save a state-equivalent install of 5 (committed prefix /n1../n5); no apply (NuRaft covered skip).
        auto install5 = DB::KeeperStorage::create(500, "", ctx);
        for (uint64_t idx = 1; idx <= 5; ++idx)
            addNode(*install5, fmt::format("/n{}", idx), "v");
        TSA_SUPPRESS_WARNING_FOR_WRITE(install5->zxid) = 5;
        nuraft::snapshot s5_save(5, 0, std::make_shared<nuraft::cluster_config>());
        auto buf5 = makeInstallBuffer(*install5, 5, ctx);
        saveSingleObjectSnapshot(*sm1, s5_save, buf5);
        EXPECT_EQ(sm1->last_snapshot()->get_last_log_idx(), 1); /// mark still 1, pending 5

        /// Capture the install's unique file name and arm the disk to fail any write to it.
        auto registered_files = snapshotFilesForIdx("./snapshots", 5);
        ASSERT_EQ(registered_files.size(), 1u);
        const std::string & registered_name = registered_files.at(0);
        throwing_disk->setFailPathPrefix(registered_name);
        throwing_disk->arm();
        nuraft::snapshot s5_create(5, 0, std::make_shared<nuraft::cluster_config>());
        auto info = executeCreateSnapshotTask(*sm1, snapshots_queue, s5_create);
        ASSERT_NE(info, nullptr); /// adopted the registered install; the fresh write lost and was retired
        EXPECT_EQ(fs::path(info->path).filename().string(), registered_name);
        EXPECT_EQ(snapshotFilesForIdx("./snapshots", 5).size(), 1u); /// loser unlinked, registered file present
        ASSERT_NE(sm1->last_snapshot(), nullptr);
        EXPECT_EQ(sm1->last_snapshot()->get_last_log_idx(), 5);

        auto & storage = sm1->getStorageUnsafe();
        for (uint64_t idx = 1; idx <= 5; ++idx)
            EXPECT_TRUE(committedNodeExists(storage, fmt::format("/n{}", idx)));
    }

    /// Restart with a plain disk: the adopted snapshot 5 is the newest and recovers cleanly.
    {
        auto ctx2 = makeContextForSnapshotApply(GetParam(), "./snapshots");
        DB::SnapshotsQueue snapshots_queue2{1};
        auto sm2 = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue2, ctx2, nullptr);
        sm2->init();
        ASSERT_NE(sm2->last_snapshot(), nullptr);
        EXPECT_EQ(sm2->last_snapshot()->get_last_log_idx(), 5);
        auto & storage = sm2->getStorageUnsafe();
        for (uint64_t idx = 1; idx <= 5; ++idx)
            EXPECT_TRUE(committedNodeExists(storage, fmt::format("/n{}", idx)));
    }
}

/// A create at or below the mark returns the file backing the high-water mark, not the manager's
/// map max (which may be a saved-but-not-applied install feeding S3/shutdown uploads).
TEST_P(CoordinationTest, CreateSkipReturnsHighWaterMarkFileNotMapMax)
{
    ChangelogDirTest snapshots("./snapshots");

    auto ctx = makeContextForSnapshotApply(GetParam(), "./snapshots");
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();

    auto e1 = makeCreateEntry(*state_machine, "/n1", "v1");
    state_machine->pre_commit(1, e1->get_buf());
    state_machine->commit(1, e1->get_buf());
    auto e2 = makeCreateEntry(*state_machine, "/n2", "v2");
    state_machine->pre_commit(2, e2->get_buf());
    state_machine->commit(2, e2->get_buf());

    nuraft::snapshot s2(2, 0, std::make_shared<nuraft::cluster_config>());
    {
        auto info = executeCreateSnapshotTask(*state_machine, snapshots_queue, s2);
        ASSERT_NE(info, nullptr);
    }
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 2);

    saveInstallSnapshot(*state_machine, ctx, 5, "/from_snap5"); /// map {2,5}, pending 5, mark 2

    /// Saved index 5 is the map max -> the size cache reflects snapshot_5.
    EXPECT_EQ(
        state_machine->getLatestSnapshotSize(),
        fs::file_size(fs::path("./snapshots") / snapshotFilesForIdx("./snapshots", 5).at(0)));

    nuraft::snapshot s2_again(2, 0, std::make_shared<nuraft::cluster_config>());
    auto info = executeCreateSnapshotTask(*state_machine, snapshots_queue, s2_again);
    ASSERT_NE(info, nullptr);
    EXPECT_EQ(DB::getLogIdxFromSnapshotPath(info->path), 2u); /// not snapshot_5
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 2);
}

/// A local create below saved-but-not-applied installs survives its own retention pass (the
/// just-written pin) and does not clobber the size cache (map-max guard).
TEST_P(CoordinationTest, LocalCreateBelowSavedInstallsSurvivesRetention)
{
    ChangelogDirTest snapshots("./snapshots");

    auto ctx = makeContextForSnapshotApply(GetParam(), "./snapshots");
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();

    /// (1) commits 1-2, create win at 2 -> mark/protected 2.
    auto e1 = makeCreateEntry(*state_machine, "/n1", "v1");
    state_machine->pre_commit(1, e1->get_buf());
    state_machine->commit(1, e1->get_buf());
    auto e2 = makeCreateEntry(*state_machine, "/n2", "v2");
    state_machine->pre_commit(2, e2->get_buf());
    state_machine->commit(2, e2->get_buf());
    nuraft::snapshot s2(2, 0, std::make_shared<nuraft::cluster_config>());
    {
        auto info = executeCreateSnapshotTask(*state_machine, snapshots_queue, s2);
        ASSERT_NE(info, nullptr);
    }

    /// (2) save full 10,11,12 -> {2,10,11,12}; baseline size is snapshot_12's.
    saveInstallSnapshot(*state_machine, ctx, 10, "/snap10");
    saveInstallSnapshot(*state_machine, ctx, 11, "/snap11");
    saveInstallSnapshot(*state_machine, ctx, 12, "/snap12");
    const uint64_t size_12 = state_machine->getLatestSnapshotSize();
    EXPECT_EQ(size_12, fs::file_size(fs::path("./snapshots") / snapshotFilesForIdx("./snapshots", 12).at(0)));
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 2);

    /// (3) commits 3-5.
    for (uint64_t idx = 3; idx <= 5; ++idx)
    {
        auto entry = makeCreateEntry(*state_machine, fmt::format("/n{}", idx), "v");
        state_machine->pre_commit(idx, entry->get_buf());
        state_machine->commit(idx, entry->get_buf());
    }

    /// (4) local create at 5: write wins, advancing the mark (and protection) to 5 inside
    /// publishWrittenSnapshot before this pass's maintenance. The old mark's entry (idx 2) is
    /// therefore no longer protected and is pruned now -> {5,10,11,12}; the just-written 5 survives.
    nuraft::snapshot s5(5, 0, std::make_shared<nuraft::cluster_config>());
    {
        auto info = executeCreateSnapshotTask(*state_machine, snapshots_queue, s5);
        ASSERT_NE(info, nullptr);
    }
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 5).size(), 1u);
    EXPECT_TRUE(snapshotFilesForIdx("./snapshots", 2).empty());
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 5);
    /// Size guard: the create at 5 is below the map max (12) -> must not clobber the cache.
    EXPECT_EQ(state_machine->getLatestSnapshotSize(), size_12);

    /// (5) servability: a create at 5 again hits the skip branch and returns a live pin.
    {
        nuraft::snapshot s5_again(5, 0, std::make_shared<nuraft::cluster_config>());
        auto info = executeCreateSnapshotTask(*state_machine, snapshots_queue, s5_again);
        ASSERT_NE(info, nullptr);
        EXPECT_EQ(DB::getLogIdxFromSnapshotPath(info->path), 5u);
    }

    /// (6) convergence: save full 13 -> remove 10 -> {5,11,12,13}; idx 5 survives (protected).
    saveInstallSnapshot(*state_machine, ctx, 13, "/snap13");
    EXPECT_TRUE(snapshotFilesForIdx("./snapshots", 2).empty());
    EXPECT_TRUE(snapshotFilesForIdx("./snapshots", 10).empty());
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 5).size(), 1u);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 13).size(), 1u);
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 5);
    EXPECT_EQ(
        state_machine->getLatestSnapshotSize(),
        fs::file_size(fs::path("./snapshots") / snapshotFilesForIdx("./snapshots", 13).at(0)));
}

/// Verify that concurrent snapshot transfers from a leader with a remote snapshot disk work correctly.
/// A remote disk causes `RemoteSnapshotLoader` to be used, which loads the snapshot into memory once
/// and serves all concurrent followers from the same buffer. The test checks that all followers
/// receive correct data and that the snapshot file is read from disk exactly once.
TEST_P(CoordinationTestWithCompression, TestReadSnapshotParallelMultiChunk)
{
    getContext(); /// needed for DiskObjectStorage background threads

    ChangelogDirTest snap_meta("./snapshots");
    ChangelogDirTest snap_obj("./snapshots_obj");

    auto leader_settings = std::make_shared<DB::CoordinationSettings>();
    (*leader_settings)[DB::CoordinationSetting::snapshot_transfer_chunk_size] = 10;
    auto leader_ctx = this->makeKeeperContext(leader_settings);

    auto [snap_disk, obj_storage] = createLocalObjectStorageDisk("./snapshots", "./snapshots_obj/");
    leader_ctx->setSnapshotDisk(snap_disk);

    DB::KeeperSnapshotManager manager(3, leader_ctx, this->enable_compression);
    const auto storage_ptr = DB::KeeperStorage::create(500, "", leader_ctx);
    DB::KeeperStorage & storage = *storage_ptr;
    addNode(storage, "/hello", "world");
    DB::KeeperStorageSnapshot snap(&storage, 50, nullptr, leader_ctx->getWriteSnapshotVersion());
    auto snap_buf = manager.serializeSnapshotToBuffer(snap);
    manager.serializeSnapshotBufferToDisk(*snap_buf, 50);

    DB::SnapshotsQueue leader_snapshots_queue{1};
    auto leader = std::make_shared<DB::KeeperStateMachine>(
        nullptr, leader_snapshots_queue, leader_ctx, nullptr);
    leader->init();

    nuraft::snapshot s(50, 0, std::make_shared<nuraft::cluster_config>());

    const int reads_after_init = obj_storage->read_count.load();

    constexpr int num_threads = 10;
    std::vector<std::string> loaded_data(num_threads);
    {
        const bool use_lsmt_storage = GetParam().use_lsmt_storage;
        std::vector<std::thread> threads;
        threads.reserve(num_threads);
        for (int i = 0; i < num_threads; ++i)
            threads.emplace_back([&, i] { loaded_data[i] = runFollower(i, *leader, s, use_lsmt_storage); });
        for (auto & t : threads)
            t.join();
    }
    for (int i = 0; i < num_threads; ++i)
        EXPECT_EQ(loaded_data[i], "world") << "thread " << i;

    EXPECT_EQ(obj_storage->read_count.load() - reads_after_init, 1);

    snap_disk->shutdown();
}

/// `snapshot_transfer_remote_disk_streaming` gives every transfer its own reader of the remote file: a reader
/// error fails only its transfer, and repeated or backward objects reposition the reader.
TEST_P(CoordinationTestWithCompression, TestReadSnapshotStreaming)
{
    getContext(); /// needed for `DiskObjectStorage` background threads

    ChangelogDirTest snap_meta("./snapshots");
    ChangelogDirTest snap_obj("./snapshots_obj");

    constexpr uint64_t chunk_size = 384 * 1024;
    auto settings = std::make_shared<DB::CoordinationSettings>();
    (*settings)[DB::CoordinationSetting::snapshot_transfer_chunk_size] = chunk_size;
    (*settings)[DB::CoordinationSetting::snapshot_transfer_remote_disk_streaming] = true;
    auto keeper_context = this->makeKeeperContext(settings);
    auto [snap_disk, obj_storage] = createLocalObjectStorageDisk("./snapshots", "./snapshots_obj/");
    keeper_context->setSnapshotDisk(snap_disk);

    /// Random data spans several 1 MiB read buffers; objects straddle refills, so re-reads that leave the buffer call `readObject` again.
    DB::KeeperSnapshotManager manager(3, keeper_context, this->enable_compression);
    const auto storage_ptr = DB::KeeperStorage::create(500, "", keeper_context);
    pcg64_fast rng(42);
    for (int i = 0; i < 4; ++i)
    {
        std::string data(1024 * 1024, '\0');
        for (auto & c : data)
            c = static_cast<char>(rng());
        addNode(*storage_ptr, fmt::format("/node{}", i), data);
    }
    DB::KeeperStorageSnapshot snap(storage_ptr.get(), 50, nullptr, keeper_context->getWriteSnapshotVersion());
    auto snap_buf = manager.serializeSnapshotToBuffer(snap);
    const auto file_info = manager.serializeSnapshotBufferToDisk(*snap_buf, 50);

    DB::SnapshotsQueue snapshots_queue{1};
    auto leader = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, keeper_context, nullptr);
    leader->init();

    std::string file;
    DB::readStringUntilEOF(file, *snap_disk->readFile(file_info->path, DB::getReadSettings()));
    const uint64_t objects = (file.size() + chunk_size - 1) / chunk_size;
    ASSERT_GT(objects, 8u);

    nuraft::snapshot s(50, 0, std::make_shared<nuraft::cluster_config>());
    auto read = [&](void *& transfer, uint64_t obj_id)
    {
        nuraft::ptr<nuraft::buffer> data;
        bool is_last = false;
        if (leader->read_logical_snp_obj(s, transfer, obj_id, data, is_last) < 0)
            return false;
        EXPECT_EQ(is_last, obj_id + 1 == objects);
        EXPECT_TRUE(std::string_view(reinterpret_cast<const char *>(data->data_begin()), data->size())
            == std::string_view(file).substr(obj_id * chunk_size, chunk_size)) << "object " << obj_id;
        return true;
    };
    auto seeks = [] { return ProfileEvents::global_counters[ProfileEvents::KeeperReadSnapshotStreamingSeeks]; };
    const auto seeks_before = seeks();

    /// Transfer A gets the first reader opened, which breaks after A and B have both started.
    const int reads_before = obj_storage->read_count.load();
    obj_storage->failing_read = reads_before + 1;
    void * transfer_a = nullptr;
    void * transfer_b = nullptr;
    ASSERT_TRUE(read(transfer_a, 0));
    ASSERT_TRUE(read(transfer_b, 0));
    obj_storage->fail_reads = true;
    uint64_t obj_a = 1;
    while (obj_a < objects && read(transfer_a, obj_a))
        ++obj_a;
    EXPECT_LT(obj_a, objects);
    EXPECT_EQ(transfer_a, nullptr);
    for (uint64_t obj = 1; obj < objects; ++obj)
        ASSERT_TRUE(read(transfer_b, obj)) << "object " << obj;
    leader->free_user_snp_ctx(transfer_b);
    EXPECT_EQ(obj_storage->read_count.load() - reads_before, 2);
    EXPECT_EQ(seeks() - seeks_before, 0u);

    /// NuRaft re-requests an object after an RPC error, also the final one after the reader reached EOF.
    std::vector<uint64_t> requests{0, 1, 2, 2, 1};
    for (uint64_t obj = 2; obj < objects; ++obj)
        requests.push_back(obj);
    requests.push_back(objects - 1);
    void * transfer_c = nullptr;
    for (auto obj : requests)
        ASSERT_TRUE(read(transfer_c, obj)) << "object " << obj;
    leader->free_user_snp_ctx(transfer_c);
    EXPECT_EQ(seeks() - seeks_before, 3u);

    snap_disk->shutdown();
}

TEST_P(CoordinationTestWithCompression, TestStorageSnapshotTTLRoundTrip)
{
    using namespace Coordination;

    ChangelogDirTest test("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);
    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;

    const int64_t session_id = 1;
    const int64_t ttl_ms = 5000;
    int64_t zxid = 0;

    auto create_request = std::make_shared<ZooKeeperCreateRequest>();
    create_request->path = "/ttl_node";
    create_request->include_ttl = true;
    create_request->ttl = ttl_ms;

    ++zxid;
    storage.preprocessRequest(create_request, session_id, /*time=*/0, zxid, /*check_acl=*/true, /*log_idx=*/0);
    auto responses = storage.processRequest(create_request, session_id, zxid);
    ASSERT_EQ(responses[0].response->error, Error::ZOK);

    ASSERT_TRUE(storage.containsTTLPath("/ttl_node"));

    DB::KeeperStorageSnapshot snapshot(&storage, zxid, nullptr, DB::SnapshotVersion::V8);
    auto buf = manager.serializeSnapshotToBuffer(snapshot);
    manager.serializeSnapshotBufferToDisk(*buf, zxid);

    auto debuf = manager.deserializeSnapshotBufferFromDisk(zxid);
    std::shared_ptr<DB::KeeperStorage> restored = DB::KeeperStorage::create(500, "", this->keeper_context, /* initialize_system_nodes */ false);
    auto deser_result = manager.deserializeSnapshotFromBuffer(debuf, *restored);

    EXPECT_TRUE(restored->containsTTLPath("/ttl_node"));

    DB::KeeperNodeStats stats;
    ASSERT_TRUE(restored->nodes_storage->getCommittedNodeSimple("/ttl_node", &stats, /*out_data=*/nullptr));
    ASSERT_TRUE(stats.isTTL());
    EXPECT_EQ(stats.destroyTime(), ttl_ms);

    EXPECT_TRUE(restored->collectExpiredTTLPaths(/*now_ms=*/0, 1000000).empty());
    auto expired = restored->collectExpiredTTLPaths(/*now_ms=*/ttl_ms + 1, 1000000);
    ASSERT_EQ(expired.size(), 1u);
    EXPECT_EQ(expired[0].first, "/ttl_node");
}

/// Test that orphaned nodes (and their descendants) are removed during snapshot deserialization
/// when remove_orphaned_nodes_on_startup is enabled and digest is disabled.
TEST_P(CoordinationTestWithCompression, TestSnapshotOrphanedNodesRemoval)
{
    ChangelogDirTest test("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);

    /// Fabricate the corrupted snapshot on a mem-based storage regardless of the storage type under
    /// test: corruption is injected by poking the in-memory container directly. The snapshot wire
    /// format does not depend on the storage backend, so the restore side below uses the tested one.
    const auto storage_ptr = DB::KeeperStorage::create(500, "", ::makeKeeperContext(/*use_lsmt_storage=*/false));
    DB::KeeperStorage & storage = *storage_ptr;
    auto & mem_storage = dynamic_cast<DB::KeeperMemNodesStorage &>(*storage.nodes_storage);

    /// Add normal nodes
    addNode(storage, "/hello1", "world");
    addNode(storage, "/hello2", "data");

    /// Capture baseline size before inserting orphans (includes / + system nodes + hello1 + hello2)
    const auto baseline_size = mem_storage.container.size();
    const auto baseline_root_children = storage.nodes_storage->listCommittedChildrenNames("/").size();

    /// Insert orphaned nodes directly (parent /missing does not exist)
    {
        DB::KeeperMemNode orphan_child;
        orphan_child.setData("orphan_child_data");
        mem_storage.container.insertOrReplace("/missing/child", std::move(orphan_child));
    }
    {
        DB::KeeperMemNode orphan_grandchild;
        orphan_grandchild.setData("orphan_grandchild_data");
        mem_storage.container.insertOrReplace("/missing/child/grandchild", std::move(orphan_grandchild));
    }

    DB::KeeperStorageSnapshot snapshot(&storage, 0, nullptr, DB::SnapshotVersion::V7);
    auto buf = manager.serializeSnapshotToBuffer(snapshot);
    manager.serializeSnapshotBufferToDisk(*buf, 0);

    /// Deserialize with orphan removal enabled
    this->keeper_context->setRemoveOrphanedNodesOnStartup(true);
    this->keeper_context->setDigestEnabled(false);

    auto debuf = manager.deserializeSnapshotBufferFromDisk(0);
    const auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /*initialize_system_nodes=*/false);
    if (GetParam().use_lsmt_storage)
    {
        /// The LSMT nodes storage does not implement orphan cleanup; it must reject the snapshot
        /// instead of loading a damaged tree.
        EXPECT_THROW(
            manager.deserializeSnapshotFromBuffer(debuf, *restored_storage, /*allow_orphaned_nodes_removal=*/ true), DB::Exception);
        return;
    }
    manager.deserializeSnapshotFromBuffer(debuf, *restored_storage, /*allow_orphaned_nodes_removal=*/ true);
    const auto & restored_mem_storage = dynamic_cast<const DB::KeeperMemNodesStorage &>(*restored_storage->nodes_storage);

    /// Orphans should be removed, size should match baseline
    EXPECT_EQ(restored_mem_storage.container.size(), baseline_size);
    EXPECT_TRUE(committedNodeExists(*restored_storage, "/hello1"));
    EXPECT_TRUE(committedNodeExists(*restored_storage, "/hello2"));
    EXPECT_FALSE(committedNodeExists(*restored_storage, "/missing/child"));
    EXPECT_FALSE(committedNodeExists(*restored_storage, "/missing/child/grandchild"));

    /// Normal parent-child relationships should be intact
    EXPECT_EQ(restored_storage->nodes_storage->listCommittedChildrenNames("/").size(), baseline_root_children);
}

/// Test that deserialization throws when orphaned nodes are found but removal is disabled.
TEST_P(CoordinationTestWithCompression, TestSnapshotOrphanedNodesThrowsWhenDisabled)
{
    ChangelogDirTest test("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);

    /// Fabricate the corrupted snapshot on a mem-based storage regardless of the storage type under
    /// test: corruption is injected by poking the in-memory container directly. The snapshot wire
    /// format does not depend on the storage backend, so the restore side below uses the tested one.
    const auto storage_ptr = DB::KeeperStorage::create(500, "", ::makeKeeperContext(/*use_lsmt_storage=*/false));
    DB::KeeperStorage & storage = *storage_ptr;
    auto & mem_storage = dynamic_cast<DB::KeeperMemNodesStorage &>(*storage.nodes_storage);

    addNode(storage, "/hello1", "world");

    /// Insert orphaned node
    DB::KeeperMemNode orphan;
    orphan.setData("orphan_data");
    mem_storage.container.insertOrReplace("/missing/child", std::move(orphan));

    DB::KeeperStorageSnapshot snapshot(&storage, 0, nullptr, DB::SnapshotVersion::V7);
    auto buf = manager.serializeSnapshotToBuffer(snapshot);
    manager.serializeSnapshotBufferToDisk(*buf, 0);

    /// Deserialize with orphan removal disabled (default)
    this->keeper_context->setRemoveOrphanedNodesOnStartup(false);
    this->keeper_context->setDigestEnabled(false);

    auto debuf = manager.deserializeSnapshotBufferFromDisk(0);
    const auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /*initialize_system_nodes=*/false);
    EXPECT_THROW(manager.deserializeSnapshotFromBuffer(debuf, *restored_storage, /*allow_orphaned_nodes_removal=*/ true), DB::Exception);
}

/// A snapshot that contains nodes but lost the root node `/` is catastrophically corrupted: every
/// node in it looks orphaned. Loading it must always throw, even with orphan removal enabled,
/// instead of wiping the whole data tree and silently starting with an empty database.
TEST_P(CoordinationTestWithCompression, TestSnapshotMissingRootAlwaysThrows)
{
    ChangelogDirTest test("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);

    /// Fabricate the corrupted snapshot on a mem-based storage regardless of the storage type under
    /// test: corruption is injected by poking the in-memory container directly. The snapshot wire
    /// format does not depend on the storage backend, so the restore side below uses the tested one.
    const auto storage_ptr = DB::KeeperStorage::create(500, "", ::makeKeeperContext(/*use_lsmt_storage=*/false));
    DB::KeeperStorage & storage = *storage_ptr;
    auto & mem_storage = dynamic_cast<DB::KeeperMemNodesStorage &>(*storage.nodes_storage);

    addNode(storage, "/hello1", "world");
    addNode(storage, "/hello1/child", "data");

    /// Drop the root node to emulate a snapshot that lost it
    mem_storage.container.erase("/");

    DB::KeeperStorageSnapshot snapshot(&storage, 0, nullptr, DB::SnapshotVersion::V7);
    auto buf = manager.serializeSnapshotToBuffer(snapshot);
    manager.serializeSnapshotBufferToDisk(*buf, 0);

    /// Even with removal fully allowed, a root-less snapshot must be rejected
    this->keeper_context->setRemoveOrphanedNodesOnStartup(true);
    this->keeper_context->setDigestEnabled(false);

    auto debuf = manager.deserializeSnapshotBufferFromDisk(0);
    const auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /*initialize_system_nodes=*/false);
    EXPECT_THROW(
        manager.deserializeSnapshotFromBuffer(debuf, *restored_storage, /*allow_orphaned_nodes_removal=*/true), DB::Exception);
}

/// A snapshot with no nodes at all is corrupted for the same reason: every valid Keeper snapshot
/// contains `/`. Loading it must throw instead of letting `KeeperStorage::initializeSystemNodes`
/// recreate a fresh empty tree.
TEST_P(CoordinationTestWithCompression, TestSnapshotWithoutNodesAlwaysThrows)
{
    ChangelogDirTest test("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);

    /// Fabricate the corrupted snapshot on a mem-based storage regardless of the storage type under
    /// test: corruption is injected by poking the in-memory container directly. The snapshot wire
    /// format does not depend on the storage backend, so the restore side below uses the tested one.
    const auto storage_ptr = DB::KeeperStorage::create(500, "", ::makeKeeperContext(/*use_lsmt_storage=*/false));
    DB::KeeperStorage & storage = *storage_ptr;
    auto & mem_storage = dynamic_cast<DB::KeeperMemNodesStorage &>(*storage.nodes_storage);

    /// Keep only the system nodes with data (children of `/keeper`, which are never serialized), so
    /// that the resulting snapshot carries zero nodes
    mem_storage.container.erase("/");
    mem_storage.container.erase(DB::keeper_system_path);

    DB::KeeperStorageSnapshot snapshot(&storage, 0, nullptr, DB::SnapshotVersion::V7);
    auto buf = manager.serializeSnapshotToBuffer(snapshot);
    manager.serializeSnapshotBufferToDisk(*buf, 0);

    this->keeper_context->setRemoveOrphanedNodesOnStartup(true);
    this->keeper_context->setDigestEnabled(false);

    auto debuf = manager.deserializeSnapshotBufferFromDisk(0);
    const auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /*initialize_system_nodes=*/false);
    EXPECT_THROW(
        manager.deserializeSnapshotFromBuffer(debuf, *restored_storage, /*allow_orphaned_nodes_removal=*/true), DB::Exception);
}

/// A snapshot comes from a disk or from the leader, so a node that Keeper cannot have written must be reported as
/// corrupted data. The setters of `KeeperNodeStats` and the loaders of the storages only assert that a node is well-formed.
TEST_P(CoordinationTest, MalformedSnapshotNodeIsCorruptedData)
{
    using Stats = DB::KeeperNodeStats;

    /// The snapshot is not compressed, so its bytes can be changed. Its format does not depend on the storage
    /// implementation: write it from the in-memory one, and load it into the tested one.
    const auto serialize_storage = [&](DB::KeeperStorage & storage, DB::SnapshotVersion version = DB::SnapshotVersion::V9)
    {
        const DB::KeeperStorageSnapshot snapshot(&storage, 0, nullptr, version);
        DB::WriteBufferFromOwnString out;
        DB::KeeperStorageSnapshot::serialize(snapshot, out, this->keeper_context);
        return out.str();
    };
    const auto write_snapshot = [&](auto && change_nodes)
    {
        const auto storage = DB::KeeperStorage::create(500, "", ::makeKeeperContext(/*use_lsmt_storage=*/false));
        change_nodes(*storage->nodes_storage);
        return serialize_storage(*storage);
    };
    const auto add_node = [](DB::KeeperNodesStorage & nodes, std::string_view path, const Stats & stats = {})
    {
        ASSERT_TRUE(nodes.addCommittedNodeIfNotExists(path, stats, /*data=*/"", /*update_parent_num_children=*/false, /*out_digest=*/nullptr));
    };
    const auto load_snapshot = [&](const std::string & snapshot)
    {
        DB::KeeperSnapshotReader reader(std::make_unique<DB::ReadBufferFromMemory>(snapshot), this->keeper_context);
        auto storage = DB::KeeperStorage::create(500, "", this->keeper_context, /*initialize_system_nodes=*/false);
        storage->loadFromSnapshot(reader);
        return storage;
    };
    const auto expect_corrupted = [&](const std::string & snapshot, const std::string & expected_message)
    {
        SCOPED_TRACE(expected_message);
        try
        {
            load_snapshot(snapshot);
            ADD_FAILURE() << "The snapshot was loaded";
        }
        catch (const DB::Exception & e)
        {
            EXPECT_EQ(e.code(), DB::ErrorCodes::CORRUPTED_DATA) << e.message();
            EXPECT_NE(e.message().find(expected_message), std::string::npos) << e.message();
        }
    };

    /// For nodes that the storage cannot hold: write another one and replace its bytes.
    const auto replace_bytes = [](std::string snapshot, std::string_view from, std::string_view to)
    {
        const size_t position = snapshot.find(from);
        if (position == std::string::npos || snapshot.find(from, position + 1) != std::string::npos)
            ADD_FAILURE() << "The snapshot must contain the replaced bytes exactly once";
        else
            snapshot.replace(position, from.size(), to);
        return snapshot;
    };
    const auto snapshot_with_ctime = [&](int64_t ctime)
    {
        static constexpr int64_t written_ctime = 0x0112233445566778;
        const auto bytes = [](const int64_t & value) { return std::string_view(reinterpret_cast<const char *>(&value), sizeof(value)); };
        return replace_bytes(
            write_snapshot([&](auto & nodes)
            {
                Stats stats;
                stats.setCTime(written_ctime);
                add_node(nodes, "/node", stats);
            }),
            bytes(written_ctime),
            bytes(ctime));
    };
    static constexpr int64_t max_ctime = (1LL << 60) - 1;
    static constexpr int64_t min_ctime = -(1LL << 60);
    for (int64_t ctime : {max_ctime, min_ctime})
    {
        Stats stats;
        ASSERT_TRUE(load_snapshot(snapshot_with_ctime(ctime))->nodes_storage->getCommittedNodeSimple("/node", &stats, /*out_data=*/nullptr));
        EXPECT_EQ(stats.getCTime(), ctime);
    }
    /// The last one is from an input of `keeper_snapshot_changelog_fuzzer`.
    for (int64_t ctime : {max_ctime + 1, min_ctime - 1, int64_t{0x3efa000001a21c00}})
        expect_corrupted(snapshot_with_ctime(ctime), fmt::format("Node /node of the snapshot has ctime {}", ctime));

    for (uint64_t flag : {Stats::EPHEMERAL, Stats::CONTAINER})
    {
        Stats stats;
        stats.ctime_and_flags = flag | Stats::TTL;
        stats.ephemeral_or_seq_num_or_ttl = 1000;
        expect_corrupted(
            write_snapshot([&](auto & nodes) { add_node(nodes, "/node", stats); }),
            "Node /node of the snapshot has both a TTL and an ephemeral owner");
    }

    /// Without `/keeper` in the snapshot, the loader adds it to the children of the root.
    for (uint64_t flag : {Stats::EPHEMERAL, Stats::TTL})
    {
        Stats stats;
        stats.ctime_and_flags = flag;
        stats.ephemeral_or_seq_num_or_ttl = 1000;
        expect_corrupted(
            write_snapshot([&](auto & nodes)
            {
                nodes.removeCommittedNode(DB::keeper_system_path);
                nodes.updateCommittedNode("/", &stats, /*new_data=*/std::nullopt, /*out_digest=*/nullptr);
            }),
            "Root node / of the snapshot");
    }

    /// A path is written as its length and its bytes.
    /// `parentNodePath("xa")` is `xa`, so a walk up from it never reaches the root. The orphan `/a/b` starts such walks.
    expect_corrupted(
        replace_bytes(
            write_snapshot([&](auto & nodes)
            {
                add_node(nodes, "/a");
                add_node(nodes, "/a/b");
                nodes.removeCommittedNode("/a");
                add_node(nodes, "/Z");
            }),
            "\x02/Z",
            "\x02xa"),
        "Node path xa of the snapshot does not start with '/' or ends with '/'");

    const auto snapshot_with_path = [&](std::initializer_list<std::string_view> written_paths, std::string_view from, std::string_view to)
    {
        return replace_bytes(
            write_snapshot([&](auto & nodes)
            {
                for (const auto path : written_paths)
                    add_node(nodes, path);
            }),
            from,
            to);
    };
    expect_corrupted(snapshot_with_path({"/node"}, "\x05/node", std::string_view("\x00", 1)), "Snapshot contains an empty node path");
    expect_corrupted(snapshot_with_path({"/a", "/aZ"}, "\x03/aZ", "\x03/a/"), "Node path /a/ of the snapshot does not start with '/' or ends with '/'");
    expect_corrupted(snapshot_with_path({"/Z"}, "\x02/Z", "\x02//"), "Node path // of the snapshot does not start with '/' or ends with '/'");

    /// Keeper accepts a request to create `//b`, so a snapshot with this path is not malformed.
    {
        const auto written_storage = DB::KeeperStorage::create(500, "", ::makeKeeperContext(/*use_lsmt_storage=*/false));
        const auto create_request = std::make_shared<Coordination::ZooKeeperCreateRequest>();
        create_request->path = "//b";
        written_storage->preprocessRequest(create_request, /*session_id=*/1, /*time=*/0, /*commit_zxid=*/1, /*check_acl=*/true, /*log_idx=*/0);
        const auto responses = written_storage->processRequest(create_request, /*session_id=*/1, /*commit_zxid=*/1);
        ASSERT_EQ(responses.size(), 1);
        ASSERT_EQ(responses[0].response->error, Coordination::Error::ZOK);
        EXPECT_TRUE(load_snapshot(serialize_storage(*written_storage))->nodes_storage->getCommittedNodeSimple("//b", /*out_stats=*/nullptr, /*out_data=*/nullptr));
    }

    /// The in-memory storage keeps one of two nodes with the same path.
    const std::string snapshot_with_repeated_path = snapshot_with_path({"/b", "/Z"}, "\x02/Z", "\x02/b");
    if (use_lsmt_storage)
        expect_corrupted(snapshot_with_repeated_path, "Node /b is in the snapshot more than once");
    else
        EXPECT_TRUE(load_snapshot(snapshot_with_repeated_path)->nodes_storage->getCommittedNodeSimple("/b", /*out_stats=*/nullptr, /*out_data=*/nullptr));

    /// A release build can write a negative number of children, and it loads such a snapshot.
    const auto storage = load_snapshot(write_snapshot([&](auto & nodes)
    {
        nodes.removeCommittedNode(DB::keeper_system_path);
        Stats stats;
        stats.num_children = -1;
        nodes.updateCommittedNode("/", &stats, /*new_data=*/std::nullopt, /*out_digest=*/nullptr);
    }));
    Stats root_stats;
    ASSERT_TRUE(storage->nodes_storage->getCommittedNodeSimple("/", &root_stats, /*out_data=*/nullptr));
    EXPECT_EQ(root_stats.getNumChildren(), 0);

    const auto fixed = [](auto value) { return std::string(reinterpret_cast<const char *>(&value), sizeof(value)); };
    const auto var_uint = [](UInt64 value)
    {
        DB::WriteBufferFromOwnString out;
        DB::writeVarUInt(value, out);
        return out.str();
    };
    static constexpr UInt64 max_size = std::numeric_limits<int32_t>::max();
    const std::string valid_snapshot = write_snapshot([&](auto & nodes) { add_node(nodes, "/node"); });

    /// Keeper writes `/keeper` without data and with default stats, and does not write its children.
    /// The size of the data follows the path, then the ACL id, `czxid` and `mzxid`.
    const std::string system_node = "\x07/keeper" + var_uint(0);
    expect_corrupted(
        replace_bytes(valid_snapshot, system_node, "\x07/keeper" + var_uint(2) + "ab"),
        "Snapshot contains system root node /keeper with unexpected data (2 bytes) or stats (mzxid=0)");
    const std::string acl_id_and_czxid = fixed(DB::ACLId{0}) + fixed(int64_t{0});
    expect_corrupted(
        replace_bytes(valid_snapshot, system_node + acl_id_and_czxid + fixed(int64_t{0}), system_node + acl_id_and_czxid + fixed(int64_t{1})),
        "Snapshot contains system root node /keeper with unexpected data (0 bytes) or stats (mzxid=1)");
    expect_corrupted(snapshot_with_path({"/keeperZa"}, "\x09/keeperZa", "\x09/keeper/a"), "Snapshot contains system node: /keeper/a");

    expect_corrupted(
        replace_bytes(valid_snapshot, "\x05/node" + var_uint(0), "\x05/node" + var_uint(max_size + 1)),
        fmt::format("Node data size in snapshot is too big: {}", max_size + 1));
    for (UInt64 size : {max_size + 1, std::numeric_limits<UInt64>::max()})
        expect_corrupted(
            replace_bytes(valid_snapshot, "\x05/node", var_uint(size) + "/node"),
            fmt::format("Node path size in snapshot is too big: {}", size));

    /// The number of nodes is before the first node, the root.
    for (UInt64 node_count : {(1ULL << 57) + 2, (1ULL << 62) + 2})
        expect_corrupted(
            replace_bytes(valid_snapshot, fixed(UInt64{3}) + "\x01/", fixed(node_count) + "\x01/"),
            fmt::format("Node count in snapshot is too big: {}", node_count));

    /// `size + 16` of the allocation of the buffer wraps around. The size of the metadata follows the version of the
    /// snapshot, and an optional cluster config is at the end.
    static constexpr UInt64 wrapping_size = std::numeric_limits<UInt64>::max() - 7;
    expect_corrupted(
        std::string(valid_snapshot).replace(1, 1, var_uint(wrapping_size)), fmt::format("Snapshot metadata size is too big: {}", wrapping_size));
    expect_corrupted(
        valid_snapshot + var_uint(wrapping_size) + std::string(64, 'a'),
        fmt::format("Cluster config size in snapshot is too big: {}", wrapping_size));

    /// Snapshots before V7 have 8 bytes for an ACL id.
    const auto snapshot_with_acl_ids = [&](uint64_t id_in_map, uint64_t id_in_node)
    {
        const auto written_storage = DB::KeeperStorage::create(500, "", ::makeKeeperContext(/*use_lsmt_storage=*/false));
        Stats stats;
        stats.acl_id = written_storage->acl_map.convertACLs({{Coordination::ACL::All, "world", "anyone"}});
        add_node(*written_storage->nodes_storage, "/node", stats);
        const uint64_t written_id = stats.acl_id;
        const std::string acl = fixed(uint64_t{1}) + fixed(int32_t{Coordination::ACL::All}) + "\x05world";
        const std::string node = "\x05/node" + var_uint(0);
        return replace_bytes(
            replace_bytes(serialize_storage(*written_storage, DB::SnapshotVersion::V6), fixed(written_id) + acl, fixed(id_in_map) + acl),
            node + fixed(written_id),
            node + fixed(id_in_node));
    };
    static constexpr uint64_t max_acl_id = std::numeric_limits<DB::ACLId>::max();
    EXPECT_TRUE(load_snapshot(snapshot_with_acl_ids(max_acl_id, max_acl_id)));
    expect_corrupted(snapshot_with_acl_ids(max_acl_id + 1, 0), fmt::format("ACL ID in snapshot is too large: {}", max_acl_id + 1));
    expect_corrupted(snapshot_with_acl_ids(1, max_acl_id + 1), fmt::format("ACL ID in snapshot is too large: {}", max_acl_id + 1));
    /// From a ZooKeeper snapshot, it means no ACL.
    EXPECT_TRUE(load_snapshot(snapshot_with_acl_ids(1, std::numeric_limits<uint64_t>::max())));

    /// A release build can write a wrong number of children, so it only logs it. The in-memory storage reserves memory for
    /// the children, but not for more of them than the snapshot has nodes.
#ifdef NDEBUG
    static constexpr bool num_children_is_checked = false;
#else
    static constexpr bool num_children_is_checked = true;
#endif
    static constexpr int32_t max_num_children = std::numeric_limits<int32_t>::max() / 2;
    for (int32_t num_children : {1, max_num_children})
    {
        const std::string snapshot = write_snapshot([&](auto & nodes)
        {
            Stats stats;
            stats.num_children = num_children;
            add_node(nodes, "/node", stats);
        });
        if (num_children_is_checked && !use_lsmt_storage)
            expect_corrupted(
                snapshot,
                fmt::format("Children counter in stat.numChildren {} is different from actual children size 0 for node /node", num_children));
        else
        {
            const auto loaded = load_snapshot(snapshot);
            if (!use_lsmt_storage)
            {
                const auto & container = dynamic_cast<const DB::KeeperMemNodesStorage &>(*loaded->nodes_storage).container;
                EXPECT_LT(container.getValue("/node").getChildren().heapSizeInBytes(), 1024);
            }
        }
    }

    if (!num_children_is_checked && !use_lsmt_storage)
    {
        static constexpr size_t num_nodes = 100;
        const auto loaded = load_snapshot(write_snapshot([&](auto & nodes)
        {
            Stats stats;
            stats.num_children = max_num_children;
            for (size_t i = 0; i < num_nodes; ++i)
                add_node(nodes, fmt::format("/node{}", i), stats);
        }));
        const auto & container = dynamic_cast<const DB::KeeperMemNodesStorage &>(*loaded->nodes_storage).container;
        size_t reserved_bytes = 0;
        for (size_t i = 0; i < num_nodes; ++i)
            reserved_bytes += container.getValue(fmt::format("/node{}", i)).getChildren().heapSizeInBytes();
        EXPECT_LT(reserved_bytes, 8192);
    }

    /// Without `/keeper` in the snapshot, the loader adds it to the children of the root.
    const auto snapshot_with_root_children = [&](int32_t num_children)
    {
        return write_snapshot([&](auto & nodes)
        {
            nodes.removeCommittedNode(DB::keeper_system_path);
            Stats stats;
            stats.num_children = num_children;
            nodes.updateCommittedNode("/", &stats, /*new_data=*/std::nullopt, /*out_digest=*/nullptr);
        });
    };
    static constexpr int32_t min_num_children = std::numeric_limits<int32_t>::min() / 2;
    for (int32_t num_children : {min_num_children, max_num_children})
    {
        ASSERT_TRUE(load_snapshot(snapshot_with_root_children(num_children))
                        ->nodes_storage->getCommittedNodeSimple("/", &root_stats, /*out_data=*/nullptr));
        EXPECT_EQ(root_stats.getNumChildren(), num_children + 1);
    }
    for (int32_t num_children : {std::numeric_limits<int32_t>::min(), min_num_children - 1, max_num_children + 1, std::numeric_limits<int32_t>::max()})
        expect_corrupted(
            snapshot_with_root_children(num_children), fmt::format("Node / of the snapshot has an impossible number of children: {}", num_children));

    static constexpr int64_t max_session_timeout_ms = std::numeric_limits<int64_t>::max() / 1000;
    const auto storage_with_session = DB::KeeperStorage::create(500, "", ::makeKeeperContext(/*use_lsmt_storage=*/false));
    storage_with_session->addSessionID(/*session_id=*/7, max_session_timeout_ms);
    const std::string snapshot_with_session = serialize_storage(*storage_with_session);
    EXPECT_TRUE(load_snapshot(snapshot_with_session));
    for (int64_t timeout_ms : {max_session_timeout_ms + 1, std::numeric_limits<int64_t>::max()})
        expect_corrupted(
            replace_bytes(snapshot_with_session, fixed(int64_t{7}) + fixed(max_session_timeout_ms), fixed(int64_t{7}) + fixed(timeout_ms)),
            fmt::format("Session 7 of the snapshot has timeout {} ms, which is too big", timeout_ms));
}

/// Test that ephemeral tracking is cleaned up when orphaned ephemeral nodes are removed.
TEST_P(CoordinationTestWithCompression, TestSnapshotOrphanedEphemeralCleanup)
{
    ChangelogDirTest test("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);

    /// Fabricate the corrupted snapshot on a mem-based storage regardless of the storage type under
    /// test: corruption is injected by poking the in-memory container directly. The snapshot wire
    /// format does not depend on the storage backend, so the restore side below uses the tested one.
    const auto storage_ptr = DB::KeeperStorage::create(500, "", ::makeKeeperContext(/*use_lsmt_storage=*/false));
    DB::KeeperStorage & storage = *storage_ptr;
    auto & mem_storage = dynamic_cast<DB::KeeperMemNodesStorage &>(*storage.nodes_storage);

    addNode(storage, "/hello1", "world");

    /// Insert orphaned ephemeral node
    static constexpr int64_t session_id = 42;
    DB::KeeperMemNode orphan;
    orphan.setData("ephemeral_orphan");
    orphan.stats.makeEphemeral(session_id);
    mem_storage.container.insertOrReplace("/missing/ephemeral", std::move(orphan));

    /// Register it in ephemeral tracking (as snapshot serialization would have captured)
    storage.committed_ephemerals[session_id].insert("/missing/ephemeral");
    ++storage.committed_ephemeral_nodes;

    DB::KeeperStorageSnapshot snapshot(&storage, 0, nullptr, DB::SnapshotVersion::V7);
    auto buf = manager.serializeSnapshotToBuffer(snapshot);
    manager.serializeSnapshotBufferToDisk(*buf, 0);

    /// Deserialize with orphan removal enabled
    this->keeper_context->setRemoveOrphanedNodesOnStartup(true);
    this->keeper_context->setDigestEnabled(false);

    auto debuf = manager.deserializeSnapshotBufferFromDisk(0);
    const auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /*initialize_system_nodes=*/false);
    if (GetParam().use_lsmt_storage)
    {
        /// The LSMT nodes storage does not implement orphan cleanup; it must reject the snapshot
        /// instead of loading a damaged tree.
        EXPECT_THROW(
            manager.deserializeSnapshotFromBuffer(debuf, *restored_storage, /*allow_orphaned_nodes_removal=*/ true), DB::Exception);
        return;
    }
    manager.deserializeSnapshotFromBuffer(debuf, *restored_storage, /*allow_orphaned_nodes_removal=*/ true);

    /// Orphaned ephemeral node should be removed
    EXPECT_FALSE(committedNodeExists(*restored_storage, "/missing/ephemeral"));

    /// Ephemeral tracking should be cleaned up
    EXPECT_FALSE(restored_storage->committed_ephemerals.contains(session_id));
    EXPECT_EQ(restored_storage->committed_ephemeral_nodes, 0);
}

/// Test that deserialization throws when orphans exist and digest is enabled (even if removal is enabled).
TEST_P(CoordinationTestWithCompression, TestSnapshotOrphanedNodesThrowsWhenDigestEnabled)
{
    ChangelogDirTest test("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);

    /// Fabricate the corrupted snapshot on a mem-based storage regardless of the storage type under
    /// test: corruption is injected by poking the in-memory container directly. The snapshot wire
    /// format does not depend on the storage backend, so the restore side below uses the tested one.
    const auto storage_ptr = DB::KeeperStorage::create(500, "", ::makeKeeperContext(/*use_lsmt_storage=*/false));
    DB::KeeperStorage & storage = *storage_ptr;
    auto & mem_storage = dynamic_cast<DB::KeeperMemNodesStorage &>(*storage.nodes_storage);

    addNode(storage, "/hello1", "world");

    /// Insert orphaned node
    DB::KeeperMemNode orphan;
    orphan.setData("orphan_data");
    mem_storage.container.insertOrReplace("/missing/child", std::move(orphan));

    DB::KeeperStorageSnapshot snapshot(&storage, 0, nullptr, DB::SnapshotVersion::V7);
    auto buf = manager.serializeSnapshotToBuffer(snapshot);
    manager.serializeSnapshotBufferToDisk(*buf, 0);

    /// Removal enabled but digest also enabled — should throw
    this->keeper_context->setRemoveOrphanedNodesOnStartup(true);
    this->keeper_context->setDigestEnabled(true);

    auto debuf = manager.deserializeSnapshotBufferFromDisk(0);
    const auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /*initialize_system_nodes=*/false);
    EXPECT_THROW(manager.deserializeSnapshotFromBuffer(debuf, *restored_storage, /*allow_orphaned_nodes_removal=*/ true), DB::Exception);
}

/// Test that stale numChildren on surviving ancestors is fixed after orphan removal.
TEST_P(CoordinationTestWithCompression, TestSnapshotOrphanedAncestorNumChildren)
{
    ChangelogDirTest test("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);

    /// Fabricate the corrupted snapshot on a mem-based storage regardless of the storage type under
    /// test: corruption is injected by poking the in-memory container directly. The snapshot wire
    /// format does not depend on the storage backend, so the restore side below uses the tested one.
    const auto storage_ptr = DB::KeeperStorage::create(500, "", ::makeKeeperContext(/*use_lsmt_storage=*/false));
    DB::KeeperStorage & storage = *storage_ptr;
    auto & mem_storage = dynamic_cast<DB::KeeperMemNodesStorage &>(*storage.nodes_storage);

    addNode(storage, "/a", "data");

    /// Simulate stale numChildren: /a had a child /a/missing that is now absent from the snapshot.
    /// Set numChildren=1 to reflect that stale state.
    mem_storage.container.updateValue("/a", [](DB::KeeperMemNode & value) { value.stats.setNumChildren(1); });

    /// Insert orphaned node under the missing path
    DB::KeeperMemNode orphan;
    orphan.setData("orphan_data");
    mem_storage.container.insertOrReplace("/a/missing/child", std::move(orphan));

    DB::KeeperStorageSnapshot snapshot(&storage, 0, nullptr, DB::SnapshotVersion::V7);
    auto buf = manager.serializeSnapshotToBuffer(snapshot);
    manager.serializeSnapshotBufferToDisk(*buf, 0);

    /// Deserialize with orphan removal enabled
    this->keeper_context->setRemoveOrphanedNodesOnStartup(true);
    this->keeper_context->setDigestEnabled(false);

    auto debuf = manager.deserializeSnapshotBufferFromDisk(0);
    const auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /*initialize_system_nodes=*/false);
    if (GetParam().use_lsmt_storage)
    {
        /// The LSMT nodes storage does not implement orphan cleanup; it must reject the snapshot
        /// instead of loading a damaged tree.
        EXPECT_THROW(
            manager.deserializeSnapshotFromBuffer(debuf, *restored_storage, /*allow_orphaned_nodes_removal=*/ true), DB::Exception);
        return;
    }
    manager.deserializeSnapshotFromBuffer(debuf, *restored_storage, /*allow_orphaned_nodes_removal=*/ true);

    /// Orphan should be removed
    EXPECT_FALSE(committedNodeExists(*restored_storage, "/a/missing/child"));

    /// /a should have numChildren fixed to match actual children count (0, since /a/missing doesn't exist)
    DB::KeeperNodeStats stats;
    ASSERT_TRUE(restored_storage->nodes_storage->getCommittedNodeSimple("/a", &stats, /*out_data=*/nullptr));
    EXPECT_EQ(stats.getNumChildren(), static_cast<int32_t>(restored_storage->nodes_storage->listCommittedChildrenNames("/a").size()));
}

/// Orphan cleanup is a startup-only recovery operation for the latest local snapshot. A snapshot
/// received from another node (a follower applying a leader snapshot in `apply_snapshot`) must not
/// be cleaned locally, otherwise the follower would diverge from the rest of the cluster. That
/// path passes `allow_orphaned_nodes_removal = false`, and — because `apply_snapshot` can run even
/// before the server phase flips to `RUNNING` — cleanup must be refused whenever either the flag
/// is not set or the phase is not `INIT`, even with removal enabled and digest disabled.
TEST_P(CoordinationTestWithCompression, TestSnapshotOrphanedNodesThrowsWhenRunning)
{
    ChangelogDirTest test("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);

    /// Fabricate the corrupted snapshot on a mem-based storage regardless of the storage type under
    /// test: corruption is injected by poking the in-memory container directly. The snapshot wire
    /// format does not depend on the storage backend, so the restore side below uses the tested one.
    const auto storage_ptr = DB::KeeperStorage::create(500, "", ::makeKeeperContext(/*use_lsmt_storage=*/false));
    DB::KeeperStorage & storage = *storage_ptr;
    auto & mem_storage = dynamic_cast<DB::KeeperMemNodesStorage &>(*storage.nodes_storage);

    addNode(storage, "/hello1", "world");

    /// Insert orphaned node
    DB::KeeperMemNode orphan;
    orphan.setData("orphan_data");
    mem_storage.container.insertOrReplace("/missing/child", std::move(orphan));

    DB::KeeperStorageSnapshot snapshot(&storage, 0, nullptr, DB::SnapshotVersion::V7);
    auto buf = manager.serializeSnapshotToBuffer(snapshot);
    manager.serializeSnapshotBufferToDisk(*buf, 0);

    this->keeper_context->setRemoveOrphanedNodesOnStartup(true);
    this->keeper_context->setDigestEnabled(false);

    /// Removal enabled and digest disabled, but the server is already running — should throw.
    this->keeper_context->setServerState(DB::KeeperContext::Phase::RUNNING);
    {
        auto debuf = manager.deserializeSnapshotBufferFromDisk(0);
        const auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /*initialize_system_nodes=*/false);
        EXPECT_THROW(
            manager.deserializeSnapshotFromBuffer(debuf, *restored_storage, /*allow_orphaned_nodes_removal=*/ true), DB::Exception);
    }

    /// Startup phase, but the snapshot is applied as if received from another node
    /// (`allow_orphaned_nodes_removal` not set, as in `apply_snapshot`) — should throw.
    this->keeper_context->setServerState(DB::KeeperContext::Phase::INIT);
    {
        auto debuf = manager.deserializeSnapshotBufferFromDisk(0);
        const auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /*initialize_system_nodes=*/false);
        EXPECT_THROW(
            manager.deserializeSnapshotFromBuffer(debuf, *restored_storage, /*allow_orphaned_nodes_removal=*/ false), DB::Exception);
    }

    /// Startup phase and the latest local snapshot — cleanup is allowed (mem storage only; the
    /// LSMT nodes storage does not implement orphan cleanup and rejects the snapshot regardless).
    {
        auto debuf = manager.deserializeSnapshotBufferFromDisk(0);
        const auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /*initialize_system_nodes=*/false);
        if (GetParam().use_lsmt_storage)
            EXPECT_THROW(
                manager.deserializeSnapshotFromBuffer(debuf, *restored_storage, /*allow_orphaned_nodes_removal=*/ true),
                DB::Exception);
        else
            EXPECT_NO_THROW(
                manager.deserializeSnapshotFromBuffer(debuf, *restored_storage, /*allow_orphaned_nodes_removal=*/ true));
    }
}

/// Test that TTL bookkeeping is cleaned up when orphaned TTL nodes are removed.
/// Without this fix, an orphaned TTL node would leave a phantom entry in ttl_paths after removal.
TEST_P(CoordinationTestWithCompression, TestSnapshotOrphanedTTLCleanup)
{
    ChangelogDirTest test("./snapshots");
    this->setSnapshotDirectory("./snapshots");

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);

    /// Fabricate the corrupted snapshot on a mem-based storage regardless of the storage type under
    /// test: corruption is injected by poking the in-memory container directly. The snapshot wire
    /// format does not depend on the storage backend, so the restore side below uses the tested one.
    const auto storage_ptr = DB::KeeperStorage::create(500, "", ::makeKeeperContext(/*use_lsmt_storage=*/false));
    DB::KeeperStorage & storage = *storage_ptr;
    auto & mem_storage = dynamic_cast<DB::KeeperMemNodesStorage &>(*storage.nodes_storage);

    addNode(storage, "/hello1", "world");

    /// Insert orphaned TTL node directly (parent /missing does not exist).
    /// The TTL flag lives in the node stats; deserialization registers it in
    /// ttl_paths automatically, so we only set stats here.
    DB::KeeperMemNode orphan;
    orphan.setData("ttl_orphan_data");
    orphan.stats.makeTTL(5000);
    mem_storage.container.insertOrReplace("/missing/ttl_node", std::move(orphan));

    /// Serialize with V8 (required for TTL serialization)
    DB::KeeperStorageSnapshot snapshot(&storage, 0, nullptr, DB::SnapshotVersion::V8);
    auto buf = manager.serializeSnapshotToBuffer(snapshot);
    manager.serializeSnapshotBufferToDisk(*buf, 0);

    /// Deserialize with orphan removal enabled
    this->keeper_context->setRemoveOrphanedNodesOnStartup(true);
    this->keeper_context->setDigestEnabled(false);

    auto debuf = manager.deserializeSnapshotBufferFromDisk(0);
    const auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /*initialize_system_nodes=*/false);
    if (GetParam().use_lsmt_storage)
    {
        /// The LSMT nodes storage does not implement orphan cleanup; it must reject the snapshot
        /// instead of loading a damaged tree.
        EXPECT_THROW(
            manager.deserializeSnapshotFromBuffer(debuf, *restored_storage, /*allow_orphaned_nodes_removal=*/ true), DB::Exception);
        return;
    }
    manager.deserializeSnapshotFromBuffer(debuf, *restored_storage, /*allow_orphaned_nodes_removal=*/ true);

    /// Orphaned TTL node should be removed from the container
    EXPECT_FALSE(committedNodeExists(*restored_storage, "/missing/ttl_node"));

    /// TTL tracking should be cleaned up: no phantom entries left behind
    EXPECT_FALSE(restored_storage->containsTTLPath("/missing/ttl_node"));

    /// Normal nodes should survive
    EXPECT_TRUE(committedNodeExists(*restored_storage, "/hello1"));
}

/// Tests for the local-log-tail verification that guards orphaned-nodes removal.
///
/// Removing orphaned nodes repairs the tree we loaded, but the raft log above the snapshot was
/// produced against the *unrepaired* tree. Those entries are replayed right after startup, so an entry
/// referencing a removed path would silently resolve differently (`Create`/`Set` -> `ZNONODE`) instead
/// of failing, and orphan removal requires digest checking to be off, so nothing would catch it.
/// `KeeperStateMachine::findOrphanConflictInLogTail` refuses to start in that case.

namespace
{

DB::KeeperContextPtr makeContextForOrphanRemoval(
    bool use_lsmt_storage, bool enable_compression, const std::string & snapshots_path, const std::string & log_path)
{
    auto settings = std::make_shared<DB::CoordinationSettings>();
    (*settings)[DB::CoordinationSetting::compress_snapshots_with_zstd_format] = enable_compression;
    auto ctx = makeKeeperContext(use_lsmt_storage, settings);
    /// Deliberately does NOT call setLocalLogsPreprocessed: the log tail must look unprocessed, as it
    /// does during a real startup. Orphan removal requires digest checking to be off, and the server
    /// state stays at the default `Phase::INIT`.
    ctx->setDigestEnabled(false);
    ctx->setRemoveOrphanedNodesOnStartup(true);
    ctx->setSnapshotDisk(std::make_shared<DB::DiskLocal>("SnapshotDisk", snapshots_path));
    ctx->setLogDisk(std::make_shared<DB::DiskLocal>("LogDisk", log_path));
    return ctx;
}

/// `KeeperLogStore::append` takes a non-const reference, so it cannot bind to a temporary. This lets the
/// tests below append freshly built entries inline.
void appendEntry(DB::KeeperLogStore & changelog, LogEntryPtr entry)
{
    changelog.append(entry);
}

/// Write a snapshot at `up_to_log_idx` holding `present_nodes` plus `orphan_nodes`, whose parents are
/// deliberately never created. Injecting straight into the container bypasses the storage API, which
/// would otherwise refuse to create a node without a parent. A fresh `KeeperStateMachine::init()` picks
/// this snapshot up from disk and prunes the orphans.
///
/// `present_ephemeral_nodes` / `ephemeral_orphan_nodes` are `(path, owner session)` pairs added the same
/// way; the restore side rebuilds `committed_ephemerals` from the owner recorded in the node stats.
void writeSnapshotWithOrphans(
    const DB::KeeperContextPtr & ctx,
    bool enable_compression,
    uint64_t up_to_log_idx,
    const std::vector<std::string> & present_nodes,
    const std::vector<std::string> & orphan_nodes,
    const std::vector<std::pair<std::string, int64_t>> & present_ephemeral_nodes = {},
    const std::vector<std::pair<std::string, int64_t>> & ephemeral_orphan_nodes = {},
    const DB::SnapshotMetadataPtr & snapshot_meta = nullptr)
{
    DB::KeeperSnapshotManager manager(3, ctx, enable_compression);
    const auto storage_ptr = DB::KeeperStorage::create(500, "", ctx);
    DB::KeeperStorage & storage = *storage_ptr;

    for (const auto & path : present_nodes)
        addNode(storage, path, "present");
    for (const auto & [path, session_id] : present_ephemeral_nodes)
        addNode(storage, path, "present_ephemeral", session_id);

    auto & mem_storage = dynamic_cast<DB::KeeperMemNodesStorage &>(*storage.nodes_storage);
    for (const auto & path : orphan_nodes)
    {
        DB::KeeperMemNode orphan;
        orphan.setData("orphan");
        mem_storage.container.insertOrReplace(path, std::move(orphan));
    }
    for (const auto & [path, session_id] : ephemeral_orphan_nodes)
    {
        DB::KeeperMemNode orphan;
        orphan.setData("ephemeral_orphan");
        orphan.stats.makeEphemeral(session_id);
        mem_storage.container.insertOrReplace(path, std::move(orphan));
    }

    TSA_SUPPRESS_WARNING_FOR_WRITE(storage.zxid) = static_cast<int64_t>(up_to_log_idx);
    auto meta
        = snapshot_meta ? snapshot_meta : std::make_shared<DB::SnapshotMetadata>(up_to_log_idx, 0, std::make_shared<DB::ClusterConfig>());
    DB::KeeperStorageSnapshot snapshot(&storage, meta, snapshot_meta ? meta->get_last_config() : nullptr, ctx->getWriteSnapshotVersion());
    auto buf = manager.serializeSnapshotToBuffer(snapshot);
    manager.serializeSnapshotBufferToDisk(*buf, up_to_log_idx);
}

}

/// Recovery must persist the tree before serving a follower or restarting without the recovery setting.
TEST_P(CoordinationTestWithCompression, OrphanRemovalPersistsSnapshotBeforeTransferAndRestart)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    enum class SnapshotDiskType
    {
        Local,
        Object,
        Plain,
    };
    for (const auto & [disk_type, has_log_tail] :
         {std::pair{SnapshotDiskType::Local, false},
          std::pair{SnapshotDiskType::Local, true},
          std::pair{SnapshotDiskType::Object, false},
          std::pair{SnapshotDiskType::Object, true},
          std::pair{SnapshotDiskType::Plain, false},
          std::pair{SnapshotDiskType::Plain, true}})
    {
        SCOPED_TRACE(fmt::format("disk_type={}, has_log_tail={}", static_cast<int>(disk_type), has_log_tail));
        ChangelogDirTest snapshots("./snapshots");
        ChangelogDirTest objects("./snapshot_objects");
        ChangelogDirTest logs("./logs");
        ChangelogDirTest follower_snapshots("./follower_snapshots");

        auto settings = std::make_shared<DB::CoordinationSettings>();
        (*settings)[DB::CoordinationSetting::compress_snapshots_with_zstd_format] = this->enable_compression;
        (*settings)[DB::CoordinationSetting::snapshot_transfer_chunk_size] = 32;
        auto ctx = ::makeKeeperContext(false, settings);
        ctx->setDigestEnabled(false);
        ctx->setRemoveOrphanedNodesOnStartup(true);
        ctx->setLogDisk(std::make_shared<DB::DiskLocal>("LogDisk", "./logs"));
        DB::DiskPtr disk = std::make_shared<DB::DiskLocal>("SnapshotDisk", "./snapshots");
        if (disk_type != SnapshotDiskType::Local)
        {
            getContext();
            disk = createLocalObjectStorageDisk("./snapshots", "./snapshot_objects/", disk_type == SnapshotDiskType::Plain).first;
        }
        SCOPE_EXIT({ disk->shutdown(); });
        ctx->setSnapshotDisk(disk);

        auto config = std::make_shared<DB::ClusterConfig>();
        config->get_servers().push_back(std::make_shared<nuraft::srv_config>(1, "localhost:9234"));
        auto meta = std::make_shared<DB::SnapshotMetadata>(2, 7, config);
        writeSnapshotWithOrphans(ctx, this->enable_compression, 2, {"/present"}, {"/missing/child"}, {}, {}, meta);
        DB::KeeperSnapshotManager manager(3, ctx, this->enable_compression);
        auto original_info = manager.getLatestSnapshotInfo();
        auto original_bytes = manager.deserializeLatestSnapshotBufferFromDisk();

        DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
        changelog.init(0, 1000);
        DB::SnapshotsQueue queue{1};
        auto leader = std::make_shared<DB::KeeperStateMachine>(nullptr, queue, ctx, nullptr);
        leader->init();
        leader->setLogStore(&changelog);
        for (size_t i = 0; i < 2; ++i)
            appendEntry(changelog, makeSetEntry(*leader, "/present", "covered"));
        if (has_log_tail)
            appendEntry(changelog, makeSetEntry(*leader, "/present", "tail"));
        changelog.end_of_append_batch(0, 0);
        waitDurableLogs(changelog);

        ASSERT_FALSE(leader->findOrphanConflictInLogTail(3, changelog.next_slot()).has_value());
        DB::KeeperSnapshotManager repaired_manager(3, ctx, this->enable_compression);
        auto repaired_bytes = repaired_manager.deserializeLatestSnapshotBufferFromDisk();
        EXPECT_FALSE(nuraftBuffersEqual(original_bytes, repaired_bytes));
        DB::SnapshotFileInfo backup("orphaned_" + original_info->path, disk);
        EXPECT_TRUE(nuraftBuffersEqual(original_bytes, manager.deserializeSnapshotBufferFromDisk(backup)));
        EXPECT_EQ(leader->getLatestSnapshotSize(), repaired_bytes->size());
        ASSERT_FALSE(leader->findOrphanConflictInLogTail(3, changelog.next_slot()).has_value());
        EXPECT_TRUE(nuraftBuffersEqual(repaired_bytes, repaired_manager.deserializeLatestSnapshotBufferFromDisk()));

        /// Check the transferred bytes before applying them: the unfixed implementation must fail
        /// this assertion rather than terminate the whole test binary inside `apply_snapshot`.
        auto follower_ctx = makeContextForSnapshotApply(false, "./follower_snapshots");
        DB::SnapshotsQueue follower_queue{1};
        DB::KeeperStateMachine follower(nullptr, follower_queue, follower_ctx, nullptr);
        follower.init();
        auto snapshot_meta = leader->last_snapshot();
        void * transfer_ctx = nullptr;
        SCOPE_EXIT({
            if (leader)
                leader->free_user_snp_ctx(transfer_ctx);
        });
        bool is_last = false;
        uint64_t obj_id = 0;
        while (!is_last)
        {
            nuraft::ptr<nuraft::buffer> data;
            const bool is_first = obj_id == 0;
            ASSERT_GT(leader->read_logical_snp_obj(*snapshot_meta, transfer_ctx, obj_id, data, is_last), 0);
            follower.save_logical_snp_obj(*snapshot_meta, obj_id, *data, is_first, is_last);
        }
        EXPECT_GT(obj_id, 1);
        DB::KeeperSnapshotManager follower_manager(3, follower_ctx);
        auto check_storage = DB::KeeperStorage::create(500, "", follower_ctx, false);
        ASSERT_NO_THROW(follower_manager.restoreFromLatestSnapshot(*check_storage));
        ASSERT_TRUE(follower.apply_snapshot(*snapshot_meta));
        EXPECT_EQ(committedNodeData(follower.getStorageUnsafe(), "/present"), "present");
        EXPECT_FALSE(committedNodeExists(follower.getStorageUnsafe(), "/missing/child"));

        /// No graceful shutdown snapshot: only the recovery write can make this restart succeed.
        leader->free_user_snp_ctx(transfer_ctx);
        leader.reset();
        ctx->setRemoveOrphanedNodesOnStartup(false);
        ctx->setDigestEnabled(true);
        DB::KeeperStateMachine restarted(nullptr, queue, ctx, nullptr);
        ASSERT_NO_THROW(restarted.init());
        EXPECT_EQ(restarted.last_commit_index(), 2);
        EXPECT_EQ(restarted.last_snapshot()->get_last_log_term(), 7);
        ASSERT_TRUE(restarted.getClusterConfig());
        EXPECT_TRUE(nuraftBuffersEqual(restarted.getClusterConfig()->serialize(), config->serialize()));
        EXPECT_EQ(committedNodeData(restarted.getStorageUnsafe(), "/present"), "present");
        EXPECT_FALSE(committedNodeExists(restarted.getStorageUnsafe(), "/missing/child"));
        if (has_log_tail)
        {
            restarted.setLogStore(&changelog);
            restarted.pre_commit(3, changelog.entry_at(3)->get_buf());
            restarted.commit(3, changelog.entry_at(3)->get_buf());
            EXPECT_EQ(committedNodeData(restarted.getStorageUnsafe(), "/present"), "tail");
        }
    }
}

TEST_P(CoordinationTestWithCompression, OrphanRemovalArchivesSameIndexDuplicates)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest latest_snapshots("./latest_snapshots");
    ChangelogDirTest logs("./logs");
    auto ctx = makeContextForOrphanRemoval(false, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 2, {"/present"}, {"/missing/child"});
    const auto original_name = snapshotFilesForIdx("./snapshots", 2).at(0);
    const auto * const duplicate_name = "snapshot_2_duplicate.bin";
    fs::copy_file(fs::path("./snapshots") / original_name, fs::path("./snapshots") / duplicate_name);
    fs::copy_file(fs::path("./snapshots") / original_name, fs::path("./latest_snapshots") / original_name);
    ctx->setLatestSnapshotDisk(std::make_shared<DB::DiskLocal>("LatestSnapshotDisk", "./latest_snapshots"));

    DB::SnapshotsQueue queue{1};
    {
        DB::KeeperStateMachine state_machine(nullptr, queue, ctx, nullptr);
        state_machine.init();
        ASSERT_FALSE(state_machine.findOrphanConflictInLogTail(3, 3).has_value());
    }
    EXPECT_TRUE(snapshotFilesForIdx("./snapshots", 2).empty());
    EXPECT_EQ(snapshotFilesForIdx("./latest_snapshots", 2).size(), 1);
    size_t backups = 0;
    for (const auto & directory : {"./snapshots", "./latest_snapshots"})
        for (const auto & entry : fs::directory_iterator(directory))
            backups += entry.path().filename().string().starts_with("orphaned_");
    EXPECT_EQ(backups, 3);

    ctx->setRemoveOrphanedNodesOnStartup(false);
    for (size_t i = 0; i < 2; ++i)
    {
        DB::KeeperStateMachine restarted(nullptr, queue, ctx, nullptr);
        ASSERT_NO_THROW(restarted.init());
        EXPECT_EQ(committedNodeData(restarted.getStorageUnsafe(), "/present"), "present");
        EXPECT_FALSE(committedNodeExists(restarted.getStorageUnsafe(), "/missing/child"));
    }
}

/// Startup can retain a same-index copy on the latest disk (its move marker has an unknown version) while
/// it registers the copy on the regular disk. `finishSnapshotRecovery` must not move the registered snapshot
/// onto the path of the retained copy, and orphan recovery archives both copies.
TEST_P(CoordinationTestWithCompression, OrphanRemovalArchivesRetainedCopyAtMoveDestination)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest latest_snapshots("./latest_snapshots");
    ChangelogDirTest logs("./logs");
    auto ctx = makeContextForOrphanRemoval(false, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 2, {"/present"}, {"/missing/child"});
    const auto name = snapshotFilesForIdx("./snapshots", 2).at(0);
    fs::copy_file(fs::path("./snapshots") / name, fs::path("./latest_snapshots") / name);
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("LatestSnapshotDisk", "./latest_snapshots");
    {
        auto marker_contents = DB::serializeKeeperMoveMarker(DB::computeKeeperFileDigest(latest_disk, name));
        marker_contents[8] = 2;
        auto marker = latest_disk->writeFile("tmp_" + name);
        marker->write(marker_contents.data(), marker_contents.size());
        marker->finalize();
    }
    ctx->setLatestSnapshotDisk(latest_disk);

    DB::SnapshotsQueue queue{1};
    {
        DB::KeeperStateMachine state_machine(nullptr, queue, ctx, nullptr);
        state_machine.init();
        state_machine.finishSnapshotRecovery();
        ASSERT_FALSE(state_machine.findOrphanConflictInLogTail(3, 3).has_value());
    }

    /// Both originals are archived on their own disks. The copies have the same bytes, so the restart below would
    /// pass even if one of them was overwritten or removed instead of archived.
    EXPECT_TRUE(fs::exists(fs::path("./snapshots") / ("orphaned_" + name)));
    EXPECT_TRUE(fs::exists(fs::path("./latest_snapshots") / ("orphaned_" + name)));

    ctx->setRemoveOrphanedNodesOnStartup(false);
    DB::KeeperStateMachine restarted(nullptr, queue, ctx, nullptr);
    ASSERT_NO_THROW(restarted.init());
    EXPECT_EQ(committedNodeData(restarted.getStorageUnsafe(), "/present"), "present");
    EXPECT_FALSE(committedNodeExists(restarted.getStorageUnsafe(), "/missing/child"));
}

TEST_P(CoordinationTestWithCompression, OrphanRemovalRewriteFailurePreservesOriginal)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    for (const auto & [prefix, mode] : std::vector<std::pair<std::string, SnapshotDiskFailureMode>>{
             {"snapshot_2_recovered_", SnapshotDiskFailureMode::SyncFile},
             {"orphaned_", SnapshotDiskFailureMode::SyncFile},
             {"snapshot_", SnapshotDiskFailureMode::RemoveFileOnce}})
    {
        SCOPED_TRACE(prefix);
        ChangelogDirTest snapshots("./snapshots");
        ChangelogDirTest logs("./logs");
        auto ctx = makeContextForOrphanRemoval(false, this->enable_compression, "./snapshots", "./logs");
        writeSnapshotWithOrphans(ctx, this->enable_compression, 2, {"/present"}, {"/missing/child"});
        auto disk = std::make_shared<ThrowingSnapshotDisk>("SnapshotDisk", "./snapshots", prefix, mode);
        ctx->setSnapshotDisk(disk);
        DB::KeeperSnapshotManager manager(3, ctx, this->enable_compression);
        auto original_bytes = manager.deserializeLatestSnapshotBufferFromDisk();

        DB::SnapshotsQueue queue{1};
        DB::KeeperStateMachine state_machine(nullptr, queue, ctx, nullptr);
        state_machine.init();
        EXPECT_THROW(state_machine.findOrphanConflictInLogTail(3, 3), std::runtime_error);
        EXPECT_FALSE(state_machine.getRemovedOrphanSubtreeRoots().empty());
        EXPECT_TRUE(nuraftBuffersEqual(original_bytes, manager.deserializeLatestSnapshotBufferFromDisk()));

        disk->disarm();
        ASSERT_FALSE(state_machine.findOrphanConflictInLogTail(3, 3).has_value());
        ctx->setRemoveOrphanedNodesOnStartup(false);
        DB::KeeperStateMachine restarted(nullptr, queue, ctx, nullptr);
        ASSERT_NO_THROW(restarted.init());
        EXPECT_EQ(committedNodeData(restarted.getStorageUnsafe(), "/present"), "present");
    }
}

namespace
{

class RecoveryDirectorySyncFailureDisk : public DB::DiskLocal
{
public:
    RecoveryDirectorySyncFailureDisk()
        : DB::DiskLocal("SnapshotDisk", "./snapshots")
    {
    }

    size_t fail_at = 0;
    mutable size_t sync_calls = 0;

    DB::SyncGuardPtr getDirectorySyncGuard(const String & path) const override
    {
        if (fail_at)
        {
            ++sync_calls;
            if (sync_calls == fail_at)
            {
                /// Exercise the real sync error path without relying on a new test-only API.
                return std::make_unique<DB::LocalDirectorySyncGuard>(std::numeric_limits<int>::max());
            }
        }
        return DB::DiskLocal::getDirectorySyncGuard(path);
    }
};

constexpr int interrupted_recovery_exit_code = 86;

class InterruptRecoveryDisk : public DB::DiskLocal
{
public:
    explicit InterruptRecoveryDisk(bool on_publication_)
        : DB::DiskLocal("SnapshotDisk", "./snapshots")
        , on_publication(on_publication_)
    {
    }

    bool armed = false;

    void removeFile(const String & path) override
    {
        DB::DiskLocal::removeFile(path);
        interruptIfNeeded(path);
    }

    void moveFile(const String & from, const String & to) override
    {
        DB::DiskLocal::moveFile(from, to);
        /// Object-storage metadata removal first moves the metadata to a random name.
        interruptIfNeeded(from);
    }

private:
    void interruptIfNeeded(const String & path) const
    {
        const bool publishing = path.starts_with("tmp_snapshot_") && path.contains("_recovered_");
        const bool archiving = path.starts_with("snapshot_") && !path.contains("_recovered_");
        if (armed && (on_publication ? publishing : archiving))
            ::_exit(interrupted_recovery_exit_code);
    }

    bool on_publication;
};

void checkInterruptedOrphanRecovery(bool compression, bool object_storage, bool on_publication)
{
    SCOPE_EXIT({
        fs::remove_all("./snapshots");
        fs::remove_all("./snapshot_objects");
        fs::remove_all("./logs");
    });
    const auto previous_death_test_style = ::testing::FLAGS_gtest_death_test_style;
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    SCOPE_EXIT({ ::testing::FLAGS_gtest_death_test_style = previous_death_test_style; });

    ASSERT_EXIT(
        {
            ChangelogDirTest snapshots("./snapshots");
            ChangelogDirTest objects("./snapshot_objects");
            ChangelogDirTest logs("./logs");
            auto ctx = makeContextForOrphanRemoval(false, compression, "./snapshots", "./logs");
            auto interrupt_disk = std::make_shared<InterruptRecoveryDisk>(on_publication);
            if (object_storage)
                ctx->setSnapshotDisk(createLocalObjectStorageDisk("./snapshots", "./snapshot_objects/", false, interrupt_disk).first);
            else
                ctx->setSnapshotDisk(interrupt_disk);
            writeSnapshotWithOrphans(ctx, compression, 2, {"/present"}, {"/missing/child"});
            DB::SnapshotsQueue queue{1};
            DB::KeeperStateMachine state(nullptr, queue, ctx, nullptr);
            state.init();
            interrupt_disk->armed = true;
            state.findOrphanConflictInLogTail(3, 3);
            ::_exit(0);
        },
        ::testing::ExitedWithCode(interrupted_recovery_exit_code),
        "");

    auto ctx = makeContextForOrphanRemoval(false, compression, "./snapshots", "./logs");
    DB::DiskPtr disk = ctx->getSnapshotDisk();
    if (object_storage)
        disk = createLocalObjectStorageDisk("./snapshots", "./snapshot_objects/").first;
    SCOPE_EXIT({ disk->shutdown(); });
    ctx->setSnapshotDisk(disk);
    ctx->setRemoveOrphanedNodesOnStartup(false);
    DB::SnapshotsQueue queue{1};
    DB::KeeperStateMachine restarted(nullptr, queue, ctx, nullptr);
    ASSERT_NO_THROW(restarted.init());
    EXPECT_EQ(restarted.last_commit_index(), 2);
    EXPECT_EQ(committedNodeData(restarted.getStorageUnsafe(), "/present"), "present");
    EXPECT_FALSE(committedNodeExists(restarted.getStorageUnsafe(), "/missing/child"));
}

}

TEST_P(CoordinationTestWithCompression, OrphanRemovalPropagatesDirectorySyncFailure)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    /// Marker creation, publication, backup creation, and original removal must each be durable.
    for (size_t fail_at = 1; fail_at <= 4; ++fail_at)
    {
        SCOPED_TRACE(fail_at);
        ChangelogDirTest snapshots("./snapshots");
        ChangelogDirTest logs("./logs");
        auto ctx = makeContextForOrphanRemoval(false, this->enable_compression, "./snapshots", "./logs");
        auto disk = std::make_shared<RecoveryDirectorySyncFailureDisk>();
        ctx->setSnapshotDisk(disk);
        writeSnapshotWithOrphans(ctx, this->enable_compression, 2, {"/present"}, {"/missing/child"});
        DB::SnapshotsQueue queue{1};
        DB::KeeperStateMachine state(nullptr, queue, ctx, nullptr);
        state.init();
        disk->fail_at = fail_at;
        EXPECT_THROW(state.findOrphanConflictInLogTail(3, 3), DB::Exception);
        EXPECT_FALSE(state.getRemovedOrphanSubtreeRoots().empty());
        disk->fail_at = 0;
        ASSERT_FALSE(state.findOrphanConflictInLogTail(3, 3).has_value());
        ctx->setRemoveOrphanedNodesOnStartup(false);
        DB::KeeperStateMachine restarted(nullptr, queue, ctx, nullptr);
        ASSERT_NO_THROW(restarted.init());
        EXPECT_EQ(committedNodeData(restarted.getStorageUnsafe(), "/present"), "present");
    }
}

TEST_P(CoordinationTestWithCompression, OrphanRemovalInterruptedLocalPublication)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";
    checkInterruptedOrphanRecovery(this->enable_compression, false, true);
}

TEST_P(CoordinationTestWithCompression, OrphanRemovalInterruptedObjectPublication)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";
    checkInterruptedOrphanRecovery(this->enable_compression, true, true);
}

TEST_P(CoordinationTestWithCompression, OrphanRemovalInterruptedLocalArchival)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";
    checkInterruptedOrphanRecovery(this->enable_compression, false, false);
}

TEST_P(CoordinationTestWithCompression, OrphanRemovalInterruptedObjectArchival)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";
    checkInterruptedOrphanRecovery(this->enable_compression, true, false);
}

TEST_P(CoordinationTestWithCompression, OrphanRemovalPrefersCompletedRecoveryGeneration)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");
    auto ctx = makeContextForOrphanRemoval(false, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 2, {"/present"}, {"/missing/child"});
    DB::KeeperSnapshotManager manager(3, ctx, this->enable_compression);
    auto damaged = manager.deserializeLatestSnapshotBufferFromDisk();
    auto storage = DB::KeeperStorage::create(500, "", ctx);
    addNode(*storage, "/present", "recovered");
    TSA_SUPPRESS_WARNING_FOR_WRITE(storage->zxid) = 2;
    DB::KeeperStorageSnapshot snapshot(storage.get(), 2, nullptr, ctx->getWriteSnapshotVersion());
    auto repaired = manager.serializeSnapshotToBuffer(snapshot);
    auto disk = ctx->getSnapshotDisk();

    /// An older completed recovery may itself have needed repair. A newer incomplete write must
    /// not hide the last completed generation, regardless of directory iteration order.
    writeSnapshotBufferToFile(disk, "snapshot_2_recovered_1_aaaaaaaa.bin", damaged);
    writeSnapshotBufferToFile(disk, "snapshot_2_recovered_2_bbbbbbbb.bin", repaired);
    writeSnapshotBufferToFile(disk, "snapshot_2_recovered_3_cccccccc.bin", damaged);
    disk->writeFile("tmp_snapshot_2_recovered_3_cccccccc.bin")->finalize();

    ctx->setRemoveOrphanedNodesOnStartup(false);
    DB::SnapshotsQueue queue{1};
    DB::KeeperStateMachine state(nullptr, queue, ctx, nullptr);
    ASSERT_NO_THROW(state.init());
    EXPECT_EQ(state.last_commit_index(), 2);
    EXPECT_EQ(committedNodeData(state.getStorageUnsafe(), "/present"), "recovered");
    EXPECT_FALSE(committedNodeExists(state.getStorageUnsafe(), "/missing/child"));
    EXPECT_FALSE(disk->existsFile("snapshot_2_recovered_3_cccccccc.bin"));
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 2).size(), 1);
}

/// The recorded anchor must be the *absent parent* (`/missing`), not the orphaned node itself
/// (`/missing/child`): the absent path is what bounds the region where our tree differs from the tree
/// the log was written against.
TEST_P(CoordinationTestWithCompression, OrphanRemovalRecordsDamageRootsFromStateMachineInit)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 2, {"/present"}, {"/missing/child", "/missing/child/grandchild"});

    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();

    EXPECT_EQ(state_machine->last_commit_index(), 2);
    EXPECT_TRUE(committedNodeExists(state_machine->getStorageUnsafe(), "/present"));
    EXPECT_FALSE(committedNodeExists(state_machine->getStorageUnsafe(), "/missing/child"));
    EXPECT_FALSE(committedNodeExists(state_machine->getStorageUnsafe(), "/missing/child/grandchild"));

    EXPECT_EQ(state_machine->getRemovedOrphanSubtreeRoots(), std::vector<std::string>{"/missing"});
}

/// The blocker this guard exists for: a committed entry above the snapshot updates a pruned node.
TEST_P(CoordinationTestWithCompression, OrphanRemovalRefusesConflictingLogTail)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 2, {"/present"}, {"/missing/child"});

    DB::KeeperSnapshotManager manager(3, ctx, this->enable_compression);
    auto original_bytes = manager.deserializeLatestSnapshotBufferFromDisk();

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    /// Entries 1..2 are covered by the snapshot; 3..4 are the tail that startup would replay.
    for (size_t i = 1; i <= 2; ++i)
        appendEntry(changelog, makeCreateEntry(*state_machine, fmt::format("/covered{}", i), "covered"));
    appendEntry(changelog, makeSetEntry(*state_machine, "/missing/child", "tail_update"));
    appendEntry(changelog, makeCreateEntry(*state_machine, "/unrelated", "unrelated"));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    auto conflict = state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot());
    ASSERT_TRUE(conflict.has_value());
    EXPECT_EQ(conflict->log_idx, 3);
    EXPECT_EQ(conflict->op_num, Coordination::opNumToString(Coordination::OpNum::Set));
    EXPECT_EQ(conflict->request_path, "/missing/child");
    EXPECT_EQ(conflict->subtree_root, "/missing");

    /// The roots are kept on conflict so the caller can report them; only a clean tail clears them.
    EXPECT_FALSE(state_machine->getRemovedOrphanSubtreeRoots().empty());
    EXPECT_TRUE(nuraftBuffersEqual(original_bytes, manager.deserializeLatestSnapshotBufferFromDisk()));
    EXPECT_FALSE(fs::exists(fs::path("./snapshots") / ("orphaned_" + manager.getLatestSnapshotInfo()->path)));
}

/// A tail entry below a pruned node: its parent is gone, so `Create` would return `ZNONODE`.
TEST_P(CoordinationTestWithCompression, OrphanRemovalRefusesLogTailTouchingRemovedSubtreeDescendant)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/present"}, {"/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    appendEntry(changelog, makeCreateEntry(*state_machine, "/missing/child/new", "below_pruned"));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    auto conflict = state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot());
    ASSERT_TRUE(conflict.has_value());
    EXPECT_EQ(conflict->log_idx, 2);
    EXPECT_EQ(conflict->request_path, "/missing/child/new");
    EXPECT_EQ(conflict->subtree_root, "/missing");
}

/// A tail entry on the absent parent that anchors the pruned region -- the recorded damage root
/// itself -- must conflict too: recreating it succeeds against our repaired tree but was
/// `ZNODEEXISTS` against the real one.
TEST_P(CoordinationTestWithCompression, OrphanRemovalRefusesLogTailTouchingAncestorOfRemovedSubtree)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/present"}, {"/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    appendEntry(changelog, makeCreateEntry(*state_machine, "/missing", "recreate_absent_parent"));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    auto conflict = state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot());
    ASSERT_TRUE(conflict.has_value());
    EXPECT_EQ(conflict->log_idx, 2);
    EXPECT_EQ(conflict->request_path, "/missing");
    EXPECT_EQ(conflict->subtree_root, "/missing");
}

/// A sibling create under the direct parent of a removed subtree root must be refused. The create's
/// own path lies outside the removed region, but it bumps the parent's stats (`numChildren`,
/// `cversion`, `pzxid`), which were repaired to exclude the lost children -- replaying it would
/// silently update them from a different base than on replicas that still hold the lost children.
TEST_P(CoordinationTestWithCompression, OrphanRemovalRefusesSiblingCreateUnderRepairedParent)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/a"}, {"/a/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    /// `/a/new` itself does not lie on the `/a/missing` root-to-leaf chain; only the parent-stats
    /// check can catch it.
    appendEntry(changelog, makeCreateEntry(*state_machine, "/a/new", "sibling_create"));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    auto conflict = state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot());
    ASSERT_TRUE(conflict.has_value());
    EXPECT_EQ(conflict->log_idx, 2);
    EXPECT_EQ(conflict->op_num, Coordination::opNumToString(Coordination::OpNum::Create));
    EXPECT_EQ(conflict->request_path, "/a");
    EXPECT_EQ(conflict->subtree_root, "/a/missing");
}

/// Same for a sibling remove: it decrements the repaired parent's stats.
TEST_P(CoordinationTestWithCompression, OrphanRemovalRefusesSiblingRemoveUnderRepairedParent)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/a", "/a/sibling"}, {"/a/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    auto remove_request = std::make_shared<Coordination::ZooKeeperRemoveRequest>();
    remove_request->path = "/a/sibling";
    remove_request->version = -1;
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), remove_request));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    auto conflict = state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot());
    ASSERT_TRUE(conflict.has_value());
    EXPECT_EQ(conflict->log_idx, 2);
    EXPECT_EQ(conflict->op_num, Coordination::opNumToString(Coordination::OpNum::Remove));
    EXPECT_EQ(conflict->request_path, "/a");
    EXPECT_EQ(conflict->subtree_root, "/a/missing");
}

/// Removing a subtree changes only the removed nodes themselves and the stats of the removed root's
/// *direct* parent. An ancestor further up the chain keeps exactly the data, version and children set
/// it has on a replica that never lost anything, so an entry that observes only such a node -- a
/// `Set` on it, or a create of a new child of it -- replays identically and must not block recovery.
TEST_P(CoordinationTestWithCompression, OrphanRemovalAllowsHigherAncestorEntriesInLogTail)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    /// The removed subtree root is the absent parent `/a/b/missing`, so the only repaired stats are
    /// those of `/a/b`. `/a` is a strict ancestor two levels up and is untouched.
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/a", "/a/b"}, {"/a/b/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    /// The snapshot covers index 1, so the verified and replayed tail starts at index 2.
    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    appendEntry(changelog, makeSetEntry(*state_machine, "/a", "ancestor_update"));
    appendEntry(changelog, makeCreateEntry(*state_machine, "/a/x", "ancestor_child"));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    const auto tail_start = state_machine->last_commit_index() + 1;
    EXPECT_FALSE(state_machine->findOrphanConflictInLogTail(tail_start, changelog.next_slot()).has_value());

    for (uint64_t i = tail_start; i < changelog.next_slot(); ++i)
    {
        state_machine->pre_commit(i, changelog.entry_at(i)->get_buf());
        state_machine->commit(i, changelog.entry_at(i)->get_buf());
    }

    EXPECT_EQ(committedNodeData(state_machine->getStorageUnsafe(), "/a"), "ancestor_update");
    EXPECT_TRUE(committedNodeExists(state_machine->getStorageUnsafe(), "/a/x"));
    EXPECT_FALSE(committedNodeExists(state_machine->getStorageUnsafe(), "/a/b/missing/child"));
}

/// The opposite direction of the same rule: a request that walks the *whole* subtree below its path
/// does observe descendants that were pruned, so it conflicts however far up the chain it sits.
/// `RemoveRecursive` deletes every descendant and compares their number with `remove_nodes_limit`,
/// so replaying it against the repaired tree can succeed where it returned `ZNOTEMPTY` before.
TEST_P(CoordinationTestWithCompression, OrphanRemovalRefusesRecursiveRemoveOfHigherAncestorInLogTail)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/a", "/a/b"}, {"/a/b/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    auto remove_recursive = std::make_shared<Coordination::ZooKeeperRemoveRecursiveRequest>();
    remove_recursive->path = "/a";
    remove_recursive->remove_nodes_limit = 100;
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), remove_recursive));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    auto conflict = state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot());
    ASSERT_TRUE(conflict.has_value());
    EXPECT_EQ(conflict->log_idx, 2);
    EXPECT_EQ(conflict->op_num, Coordination::opNumToString(Coordination::OpNum::RemoveRecursive));
    EXPECT_EQ(conflict->request_path, "/a");
    EXPECT_EQ(conflict->subtree_root, "/a/b/missing");
}

/// Some request forms are rejected by their handlers before the tree is consulted, identically on every
/// replica: `RemoveRecursive` of `/` or of the internal Keeper path returns `ZBADARGUMENTS`, and so does
/// a recursive `ListWithOptions` with a watch. They must not block recovery even though their paths are
/// ancestors of the removed subtree; a valid recursive `ListWithOptions` of the same path still does.
TEST_P(CoordinationTestWithCompression, OrphanRemovalAllowsRejectedRecursiveRequestsInLogTail)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/a"}, {"/a/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    auto make_remove_recursive = [](const std::string & path)
    {
        auto request = std::make_shared<Coordination::ZooKeeperRemoveRecursiveRequest>();
        request->path = path;
        request->remove_nodes_limit = 100;
        return request;
    };
    auto make_recursive_list = [](const std::string & path, bool has_watch)
    {
        auto request = std::make_shared<Coordination::ZooKeeperListWithOptionsRequest>();
        request->path = path;
        request->has_watch = has_watch;
        request->options.recursive = true;
        return request;
    };

    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), make_remove_recursive("/")));
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), make_remove_recursive(String(DB::keeper_system_path))));
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), make_recursive_list("/", /*has_watch=*/ true)));
    /// Control: the same recursive listing without a watch is valid and walks the pruned subtree.
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), make_recursive_list("/", /*has_watch=*/ false)));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    auto conflict = state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot());
    ASSERT_TRUE(conflict.has_value());
    EXPECT_EQ(conflict->log_idx, 5);
    EXPECT_EQ(conflict->op_num, Coordination::opNumToString(Coordination::OpNum::ListWithOptions));
    EXPECT_EQ(conflict->request_path, "/");
    EXPECT_EQ(conflict->subtree_root, "/a/missing");
}

/// `Close` carries no path, but the storage removes every ephemeral node the session owns and updates
/// their parents' stats. When one of those ephemerals was pruned from the snapshot, other replicas
/// still remove it on `Close` while we have nothing to remove -- the tail must be refused.
TEST_P(CoordinationTestWithCompression, OrphanRemovalRefusesCloseOfSessionOwningRemovedEphemeral)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    static constexpr int64_t session_id = 42;
    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(
        ctx, this->enable_compression, 1, {"/present"}, {}, /*present_ephemeral_nodes=*/ {}, {{"/missing/ephemeral", session_id}});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    EXPECT_FALSE(committedNodeExists(state_machine->getStorageUnsafe(), "/missing/ephemeral"));
    EXPECT_EQ(state_machine->getRemovedOrphanSubtreeRoots(), std::vector<std::string>{"/missing"});
    EXPECT_EQ(state_machine->getRemovedOrphanEphemeralSessions(), std::vector<int64_t>{session_id});

    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    appendEntry(changelog, makeCloseEntry(*state_machine, session_id));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    auto conflict = state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot());
    ASSERT_TRUE(conflict.has_value());
    EXPECT_EQ(conflict->log_idx, 2);
    EXPECT_EQ(conflict->op_num, Coordination::opNumToString(Coordination::OpNum::Close));
    EXPECT_TRUE(conflict->request_path.empty());
    EXPECT_TRUE(conflict->subtree_root.empty());
    EXPECT_NE(conflict->reason.find("42"), std::string::npos);
}

/// A surviving ephemeral directly under the parent of a removed subtree root: `Close` decrements that
/// parent's repaired `numChildren`, i.e. from a different base than on the other replicas -- the same
/// divergence as a sibling `Remove` in the tail.
TEST_P(CoordinationTestWithCompression, OrphanRemovalRefusesCloseOfSessionOwningEphemeralUnderRepairedParent)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    static constexpr int64_t session_id = 7;
    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/a"}, {"/a/missing/child"}, {{"/a/ephemeral", session_id}});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    /// The ephemeral itself survived and is tracked; no session lost an ephemeral to the cleanup.
    EXPECT_TRUE(committedNodeExists(state_machine->getStorageUnsafe(), "/a/ephemeral"));
    EXPECT_TRUE(state_machine->getStorageUnsafe().committed_ephemerals.contains(session_id));
    EXPECT_TRUE(state_machine->getRemovedOrphanEphemeralSessions().empty());

    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    appendEntry(changelog, makeCloseEntry(*state_machine, session_id));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    auto conflict = state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot());
    ASSERT_TRUE(conflict.has_value());
    EXPECT_EQ(conflict->log_idx, 2);
    EXPECT_EQ(conflict->op_num, Coordination::opNumToString(Coordination::OpNum::Close));
    EXPECT_EQ(conflict->request_path, "/a/ephemeral");
    EXPECT_EQ(conflict->subtree_root, "/a/missing");
}

/// Positive control: a `Close` whose ephemerals are nowhere near the damage, and a `Close` of a session
/// without ephemerals, replay identically everywhere and must not block recovery.
TEST_P(CoordinationTestWithCompression, OrphanRemovalAllowsCloseOfUnaffectedSessionsInLogTail)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    static constexpr int64_t session_with_ephemeral = 9;
    static constexpr int64_t session_without_ephemerals = 1234;
    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(
        ctx, this->enable_compression, 1, {"/present", "/b"}, {"/present/missing/child"}, {{"/b/ephemeral", session_with_ephemeral}});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    ASSERT_FALSE(state_machine->getRemovedOrphanSubtreeRoots().empty());

    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    appendEntry(changelog, makeCloseEntry(*state_machine, session_with_ephemeral));
    appendEntry(changelog, makeCloseEntry(*state_machine, session_without_ephemerals));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    EXPECT_FALSE(state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot()).has_value());
    /// A clean tail consumes both startup tokens.
    EXPECT_TRUE(state_machine->getRemovedOrphanSubtreeRoots().empty());
    EXPECT_TRUE(state_machine->getRemovedOrphanEphemeralSessions().empty());
}

/// `ZooKeeperMultiRequest::getPath()` returns an empty string, so sub-requests must be walked.
TEST_P(CoordinationTestWithCompression, OrphanRemovalDetectsConflictInsideMultiRequest)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/present"}, {"/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));

    Coordination::Requests sub_requests;
    auto check_request = std::make_shared<Coordination::ZooKeeperCheckRequest>();
    check_request->path = "/present";
    sub_requests.push_back(check_request);
    auto set_request = std::make_shared<Coordination::ZooKeeperSetRequest>();
    set_request->path = "/missing/child";
    set_request->data = "tail_update";
    set_request->version = -1;
    sub_requests.push_back(set_request);
    auto multi_request = std::make_shared<Coordination::ZooKeeperMultiRequest>(sub_requests, Coordination::ACLs{});
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), multi_request));

    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    auto conflict = state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot());
    ASSERT_TRUE(conflict.has_value());
    EXPECT_EQ(conflict->log_idx, 2);
    EXPECT_EQ(conflict->request_path, "/missing/child");
    EXPECT_EQ(conflict->subtree_root, "/missing");
}

/// Fail closed: an entry we cannot parse cannot be proven safe, so it is reported as a conflict.
TEST_P(CoordinationTestWithCompression, OrphanRemovalRefusesUnparseableTailEntry)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/present"}, {"/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    /// Not a serialized Keeper request at all.
    appendEntry(changelog, getLogEntry("this is not a keeper request", 0));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    auto conflict = state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot());
    ASSERT_TRUE(conflict.has_value());
    EXPECT_EQ(conflict->log_idx, 2);
    EXPECT_TRUE(conflict->subtree_root.empty());
}

/// A tail that avoids the damaged region must still start, and must replay correctly afterwards --
/// otherwise the guard would make the recovery feature useless.
TEST_P(CoordinationTestWithCompression, OrphanRemovalAllowsBenignLogTailAndReplaysIt)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    /// The damage is deliberately *not* directly under "/": a create/remove under the direct parent
    /// of a removed subtree root mutates that parent's repaired stats and rightly conflicts, so a
    /// tail with top-level creates is only benign when the damaged region lies deeper in the tree.
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/present", "/stable"}, {"/present/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    appendEntry(changelog, makeCreateEntry(*state_machine, "/other", "other_create"));
    appendEntry(changelog, makeSetEntry(*state_machine, "/stable", "stable_update"));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    const auto tail_start = state_machine->last_commit_index() + 1;
    EXPECT_FALSE(state_machine->findOrphanConflictInLogTail(tail_start, changelog.next_slot()).has_value());
    /// A clean tail consumes the token, so nothing is left to re-check.
    EXPECT_TRUE(state_machine->getRemovedOrphanSubtreeRoots().empty());

    /// Now actually replay the tail the way startup does.
    for (uint64_t i = tail_start; i < changelog.next_slot(); ++i)
    {
        state_machine->pre_commit(i, changelog.entry_at(i)->get_buf());
        state_machine->commit(i, changelog.entry_at(i)->get_buf());
    }

    EXPECT_TRUE(committedNodeExists(state_machine->getStorageUnsafe(), "/other"));
    EXPECT_EQ(committedNodeData(state_machine->getStorageUnsafe(), "/stable"), "stable_update");
    EXPECT_FALSE(committedNodeExists(state_machine->getStorageUnsafe(), "/present/missing/child"));
}

/// `Sync` carries a path but never reads or writes the tree, so it must not conflict -- otherwise a
/// harmless `Sync("/")` in the tail would block recovery, because "/" is an ancestor of every root.
TEST_P(CoordinationTestWithCompression, OrphanRemovalIgnoresSyncInLogTail)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/present"}, {"/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    auto sync_request = std::make_shared<Coordination::ZooKeeperSyncRequest>();
    sync_request->path = "/";
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), sync_request));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    EXPECT_FALSE(
        state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot()).has_value());
}

/// A sequential create touches `<path><seq_num>`, not the path it carries, so comparing only the
/// serialized path would miss a removed subtree whose root is itself a sequence-numbered node.
TEST_P(CoordinationTestWithCompression, OrphanRemovalRefusesSequentialCreateTouchingRemovedSubtree)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    /// `/p` survives; `/p/n0000000001` is absent, so it becomes the damaged root.
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/p"}, {"/p/n0000000001/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    ASSERT_EQ(state_machine->getRemovedOrphanSubtreeRoots(), std::vector<std::string>{"/p/n0000000001"});

    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    /// The serialized path `/p/n` is unrelated to `/p/n0000000001` under plain path matching.
    auto sequential_create = std::make_shared<Coordination::ZooKeeperCreateRequest>();
    sequential_create->path = "/p/n";
    sequential_create->data = "sequential";
    sequential_create->is_sequential = true;
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), sequential_create));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    auto conflict = state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot());
    ASSERT_TRUE(conflict.has_value());
    EXPECT_EQ(conflict->log_idx, 2);
    EXPECT_EQ(conflict->subtree_root, "/p/n0000000001");
}

/// `SetWatches` carries lists of paths rather than a single one, and `KeeperStorage::setWatches`
/// resolves them against the tree (a missing node answers an immediate `DELETED` event instead of
/// re-registering the watch), so a watch on a pruned path replays differently after orphan cleanup.
TEST_P(CoordinationTestWithCompression, OrphanRemovalRefusesSetWatchesTouchingRemovedSubtree)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/present"}, {"/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    /// The pruned path hides in `exist_watches`, not in `data_watches[0]`, so anything that only
    /// looks at `getPath()` would miss it.
    auto set_watches = std::make_shared<Coordination::ZooKeeperSetWatchesRequest>();
    set_watches->data_watches = {"/present"};
    set_watches->exist_watches = {"/missing/child"};
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), set_watches));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    auto conflict = state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot());
    ASSERT_TRUE(conflict.has_value());
    EXPECT_EQ(conflict->log_idx, 2);
    EXPECT_EQ(conflict->op_num, Coordination::opNumToString(Coordination::OpNum::SetWatch));
    EXPECT_EQ(conflict->request_path, "/missing/child");
    EXPECT_EQ(conflict->subtree_root, "/missing");
}

/// The persistent (and persistent recursive) watch lists that only `SetWatches2` carries are registered
/// without consulting the tree -- exactly like `AddWatch` -- and no watch map is restored from a
/// snapshot, so a client restoring such watches on a pruned path after a reconnect replays identically
/// and must not block recovery.
TEST_P(CoordinationTestWithCompression, OrphanRemovalAllowsSetWatches2PersistentWatchesOnRemovedSubtreeInLogTail)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/present"}, {"/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    /// The snapshot covers index 1, so the verified and replayed tail starts at index 2.
    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    auto set_watches = std::make_shared<Coordination::ZooKeeperSetWatches2Request>();
    set_watches->data_watches = {"/present"};
    set_watches->persistent_watches = {"/missing/child"};
    set_watches->persistent_recursive_watches = {"/missing"};
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), set_watches));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    ASSERT_FALSE(state_machine->getRemovedOrphanSubtreeRoots().empty());
    EXPECT_FALSE(
        state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot()).has_value());
}

/// A `SetWatches` that names only surviving paths -- including one with empty lists -- must not
/// block recovery.
TEST_P(CoordinationTestWithCompression, OrphanRemovalAllowsBenignSetWatchesInLogTail)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/present"}, {"/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    auto benign_watches = std::make_shared<Coordination::ZooKeeperSetWatchesRequest>();
    benign_watches->data_watches = {"/present"};
    benign_watches->child_watches = {"/present"};
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), benign_watches));
    /// All lists empty: nothing to check, and in particular no `data_watches[0]` to trip over.
    auto empty_watches = std::make_shared<Coordination::ZooKeeperSetWatchesRequest>();
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), empty_watches));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    EXPECT_FALSE(
        state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot()).has_value());
}

/// `SetWatches` resolves a data watch against the node's existence and `mzxid`, a child watch against
/// its existence and `pzxid`, and an exist watch against its existence only. Orphan cleanup repairs just
/// the children set and `numChildren` of the removed root's direct parent, so watches restored on that
/// parent replay identically and must not block recovery.
TEST_P(CoordinationTestWithCompression, OrphanRemovalAllowsSetWatchesOnRepairedParentInLogTail)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    /// The removed subtree root is the absent `/a/missing`, so `/a` is its repaired direct parent.
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/a"}, {"/a/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    /// The snapshot covers index 1, so the verified and replayed tail starts at index 2.
    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    auto set_watches = std::make_shared<Coordination::ZooKeeperSetWatchesRequest>();
    set_watches->data_watches = {"/a"};
    set_watches->child_watches = {"/a"};
    set_watches->exist_watches = {"/a"};
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), set_watches));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    ASSERT_FALSE(state_machine->getRemovedOrphanSubtreeRoots().empty());
    EXPECT_FALSE(
        state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot()).has_value());
}

/// `Check` and `CheckNotExists` compare only the node's existence, ACL and `version`, none of which
/// orphan cleanup changes on the repaired direct parent of a removed subtree, so a tail such as
/// `Multi{Check("/a"), Create("/other")}` replays identically and must not block recovery.
TEST_P(CoordinationTestWithCompression, OrphanRemovalAllowsCheckOfRepairedParentInLogTail)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/a"}, {"/a/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    /// The snapshot covers index 1, so the verified and replayed tail starts at index 2.
    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    Coordination::Requests sub_requests;
    auto check_request = std::make_shared<Coordination::ZooKeeperCheckRequest>();
    check_request->path = "/a";
    sub_requests.push_back(check_request);
    auto check_not_exists_request = std::make_shared<Coordination::ZooKeeperCheckRequest>();
    check_not_exists_request->path = "/a";
    check_not_exists_request->not_exists = true;
    check_not_exists_request->version = 12345;
    sub_requests.push_back(check_not_exists_request);
    auto create_request = std::make_shared<Coordination::ZooKeeperCreateRequest>();
    create_request->path = "/other";
    create_request->data = "created_after_check";
    sub_requests.push_back(create_request);
    auto multi_request = std::make_shared<Coordination::ZooKeeperMultiRequest>(sub_requests, Coordination::ACLs{});
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), multi_request));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    const auto tail_start = state_machine->last_commit_index() + 1;
    EXPECT_FALSE(state_machine->findOrphanConflictInLogTail(tail_start, changelog.next_slot()).has_value());

    for (uint64_t i = tail_start; i < changelog.next_slot(); ++i)
    {
        state_machine->pre_commit(i, changelog.entry_at(i)->get_buf());
        state_machine->commit(i, changelog.entry_at(i)->get_buf());
    }

    EXPECT_EQ(committedNodeData(state_machine->getStorageUnsafe(), "/other"), "created_after_check");
}

/// The narrowing applies only outside the removed region: a `Check` of a removed node resolves
/// differently (`ZNONODE`) and is still refused.
TEST_P(CoordinationTestWithCompression, OrphanRemovalRefusesCheckOfRemovedNodeInLogTail)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/a"}, {"/a/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    /// The snapshot covers index 1, so the verified and replayed tail starts at index 2.
    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    auto check_request = std::make_shared<Coordination::ZooKeeperCheckRequest>();
    check_request->path = "/a/missing/child";
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), check_request));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    auto conflict = state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot());
    ASSERT_TRUE(conflict.has_value());
    EXPECT_EQ(conflict->log_idx, 2);
    EXPECT_EQ(conflict->op_num, Coordination::opNumToString(Coordination::OpNum::Check));
    EXPECT_EQ(conflict->request_path, "/a/missing/child");
    EXPECT_EQ(conflict->subtree_root, "/a/missing");
}

/// A `CheckStat` that compares only fields orphan cleanup never changes (here `version`) replays
/// identically on the repaired direct parent of a removed subtree, so it must not block recovery.
TEST_P(CoordinationTestWithCompression, OrphanRemovalAllowsVersionOnlyCheckStatOfRepairedParentInLogTail)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/a"}, {"/a/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    /// The snapshot covers index 1, so the verified and replayed tail starts at index 2.
    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    Coordination::Requests sub_requests;
    auto check_stat_request = std::make_shared<Coordination::ZooKeeperCheckRequest>();
    check_stat_request->path = "/a";
    /// Only `version` is compared; `numChildren` and `cversion` are left at `-1`.
    Coordination::Stat stat_to_check{-1, -1, -1, -1, 0, -1, -1, -1, -1, -1, -1};
    check_stat_request->stat_to_check = stat_to_check;
    sub_requests.push_back(check_stat_request);
    auto create_request = std::make_shared<Coordination::ZooKeeperCreateRequest>();
    create_request->path = "/other";
    create_request->data = "created_after_check_stat";
    sub_requests.push_back(create_request);
    auto multi_request = std::make_shared<Coordination::ZooKeeperMultiRequest>(sub_requests, Coordination::ACLs{});
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), multi_request));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    const auto tail_start = state_machine->last_commit_index() + 1;
    EXPECT_FALSE(state_machine->findOrphanConflictInLogTail(tail_start, changelog.next_slot()).has_value());

    for (uint64_t i = tail_start; i < changelog.next_slot(); ++i)
    {
        state_machine->pre_commit(i, changelog.entry_at(i)->get_buf());
        state_machine->commit(i, changelog.entry_at(i)->get_buf());
    }

    EXPECT_EQ(committedNodeData(state_machine->getStorageUnsafe(), "/other"), "created_after_check_stat");
}

/// A `CheckStat` that compares `numChildren` or `cversion` observes exactly what differs on the
/// repaired direct parent, so unlike `Check` it is still refused there.
TEST_P(CoordinationTestWithCompression, OrphanRemovalRefusesCheckStatOfRepairedParentInLogTail)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/a"}, {"/a/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    /// The snapshot covers index 1, so the verified and replayed tail starts at index 2.
    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    auto check_stat_request = std::make_shared<Coordination::ZooKeeperCheckRequest>();
    check_stat_request->path = "/a";
    Coordination::Stat stat_to_check{-1, -1, -1, -1, -1, -1, -1, -1, -1, 1, -1};
    check_stat_request->stat_to_check = stat_to_check;
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), check_stat_request));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    auto conflict = state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot());
    ASSERT_TRUE(conflict.has_value());
    EXPECT_EQ(conflict->log_idx, 2);
    EXPECT_EQ(conflict->op_num, Coordination::opNumToString(Coordination::OpNum::CheckStat));
    EXPECT_EQ(conflict->request_path, "/a");
    EXPECT_EQ(conflict->subtree_root, "/a/missing");
}

/// `Set` and `SetACL` on the repaired direct parent of a removed subtree check and rewrite only the
/// parent's own data, ACL and versions (plus the grandparent's `cversion` for `Set`), never its children
/// or `numChildren`, so they replay identically and must not block recovery.
TEST_P(CoordinationTestWithCompression, OrphanRemovalAllowsSetAndSetACLOfRepairedParentInLogTail)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/a"}, {"/a/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    /// The snapshot covers index 1, so the verified and replayed tail starts at index 2.
    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    appendEntry(changelog, makeSetEntry(*state_machine, "/a", "parent_update"));
    auto set_acl_request = std::make_shared<Coordination::ZooKeeperSetACLRequest>();
    set_acl_request->path = "/a";
    set_acl_request->acls = {{.permissions = 31, .scheme = "world", .id = "anyone"}};
    set_acl_request->version = -1;
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), set_acl_request));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    const auto tail_start = state_machine->last_commit_index() + 1;
    EXPECT_FALSE(state_machine->findOrphanConflictInLogTail(tail_start, changelog.next_slot()).has_value());
    EXPECT_TRUE(state_machine->getRemovedOrphanSubtreeRoots().empty());

    for (uint64_t i = tail_start; i < changelog.next_slot(); ++i)
    {
        state_machine->pre_commit(i, changelog.entry_at(i)->get_buf());
        state_machine->commit(i, changelog.entry_at(i)->get_buf());
    }

    EXPECT_EQ(committedNodeData(state_machine->getStorageUnsafe(), "/a"), "parent_update");
    EXPECT_FALSE(committedNodeExists(state_machine->getStorageUnsafe(), "/a/missing/child"));
}

/// `AddWatch`, `CheckWatch` and `RemoveWatch` only touch the watch maps, which are not part of the
/// snapshot and are never resolved against the tree, so replaying them after orphan cleanup ends in
/// the same state as on an unrepaired replica -- even when they name a pruned path. They must not
/// block recovery.
TEST_P(CoordinationTestWithCompression, OrphanRemovalAllowsPersistentWatchOpsOnRemovedSubtreeInLogTail)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/present"}, {"/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));

    auto add_watch = std::make_shared<Coordination::ZooKeeperAddWatchRequest>();
    add_watch->path = "/missing/child";
    add_watch->mode = Coordination::AddWatchRequest::AddWatchMode::PERSISTENT_RECURSIVE;
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), add_watch));

    auto check_watch = std::make_shared<Coordination::ZooKeeperCheckWatchRequest>();
    check_watch->path = "/missing/child";
    check_watch->type = Coordination::CheckWatchRequest::CheckWatchType::ANY;
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), check_watch));

    auto remove_watch = std::make_shared<Coordination::ZooKeeperRemoveWatchRequest>();
    remove_watch->path = "/missing";
    remove_watch->type = Coordination::RemoveWatchRequest::WatchType::ANY;
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), remove_watch));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    ASSERT_FALSE(state_machine->getRemovedOrphanSubtreeRoots().empty());
    EXPECT_FALSE(
        state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot()).has_value());
    /// A clean scan is final: the verifier forgets the removed roots once the tail is known to be safe.
    EXPECT_TRUE(state_machine->getRemovedOrphanSubtreeRoots().empty());
}

/// The watch entries are skipped, not the scan: a request that does read the tree right after them is
/// still reported, at its own index.
TEST_P(CoordinationTestWithCompression, OrphanRemovalStillRefusesTreeReadAfterPersistentWatchOpsInLogTail)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/present"}, {"/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));

    auto add_watch = std::make_shared<Coordination::ZooKeeperAddWatchRequest>();
    add_watch->path = "/missing/child";
    add_watch->mode = Coordination::AddWatchRequest::AddWatchMode::PERSISTENT;
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), add_watch));

    auto get = std::make_shared<Coordination::ZooKeeperGetRequest>();
    get->path = "/missing/child";
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), get));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    auto conflict = state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot());
    ASSERT_TRUE(conflict.has_value());
    EXPECT_EQ(conflict->log_idx, 3);
    EXPECT_EQ(conflict->op_num, Coordination::opNumToString(Coordination::OpNum::Get));
    EXPECT_EQ(conflict->request_path, "/missing/child");
    EXPECT_EQ(conflict->subtree_root, "/missing");
}

/// When the snapshot covers the whole log there is nothing to replay, so nothing can observe the
/// pruned paths.
TEST_P(CoordinationTestWithCompression, OrphanRemovalNoConflictWhenNoLogTail)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 2, {"/present"}, {"/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    for (size_t i = 1; i <= 2; ++i)
        appendEntry(changelog, makeCreateEntry(*state_machine, fmt::format("/covered{}", i), "covered"));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    ASSERT_EQ(state_machine->last_commit_index(), 2);
    ASSERT_EQ(changelog.next_slot(), 3);
    EXPECT_FALSE(
        state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot()).has_value());
    EXPECT_TRUE(state_machine->getRemovedOrphanSubtreeRoots().empty());
}

/// `CreateIfNotExists` of a node that already exists is a no-op: the handler returns `ZOK` before
/// touching the parent's stats (`KeeperStorageImpl.cpp`). A tail entry with this op under the
/// repaired parent must not block recovery, because it replays identically after orphan cleanup.
TEST_P(CoordinationTestWithCompression, OrphanRemovalAllowsNoopCreateIfNotExistsUnderRepairedParent)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    /// `/a/existing` is a present (non-orphan) node; `/a/missing/child` is the orphan.
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/a", "/a/existing"}, {"/a/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    /// `CreateIfNotExists("/a/existing")` — the node already exists, so the create is a no-op.
    auto create_request = std::make_shared<Coordination::ZooKeeperCreateRequest>();
    create_request->path = "/a/existing";
    create_request->data = "should_be_noop";
    create_request->not_exists = true;
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), create_request));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    const auto tail_start = state_machine->last_commit_index() + 1;
    EXPECT_FALSE(state_machine->findOrphanConflictInLogTail(tail_start, changelog.next_slot()).has_value());
    EXPECT_TRUE(state_machine->getRemovedOrphanSubtreeRoots().empty());

    for (uint64_t i = tail_start; i < changelog.next_slot(); ++i)
    {
        state_machine->pre_commit(i, changelog.entry_at(i)->get_buf());
        state_machine->commit(i, changelog.entry_at(i)->get_buf());
    }

    /// The existing node keeps its original data — the create was a no-op.
    EXPECT_EQ(committedNodeData(state_machine->getStorageUnsafe(), "/a/existing"), "present");
    EXPECT_FALSE(committedNodeExists(state_machine->getStorageUnsafe(), "/a/missing/child"));
}

/// `TryRemove` of a node that does not exist is a no-op: it returns `ZOK` without touching the
/// parent's stats. A tail entry with this op targeting a non-existent sibling of the removed
/// subtree must not block recovery.
TEST_P(CoordinationTestWithCompression, OrphanRemovalAllowsNoopTryRemoveUnderRepairedParent)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/a"}, {"/a/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    /// `TryRemove("/a/gone")` — the node does not exist in the snapshot, so the remove is a no-op.
    auto remove_request = std::make_shared<Coordination::ZooKeeperRemoveRequest>();
    remove_request->path = "/a/gone";
    remove_request->version = -1;
    remove_request->try_remove = true;
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), remove_request));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    const auto tail_start = state_machine->last_commit_index() + 1;
    EXPECT_FALSE(state_machine->findOrphanConflictInLogTail(tail_start, changelog.next_slot()).has_value());
    EXPECT_TRUE(state_machine->getRemovedOrphanSubtreeRoots().empty());
}

/// A `CreateIfNotExists` that actually creates (node does not exist) MUST still conflict,
/// because the create bumps the repaired parent's `numChildren` from a different base.
TEST_P(CoordinationTestWithCompression, OrphanRemovalRefusesEffectiveCreateIfNotExistsUnderRepairedParent)
{
    if (GetParam().use_lsmt_storage)
        GTEST_SKIP() << "Orphaned-nodes cleanup is only supported by the in-memory nodes storage";

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest logs("./logs");

    auto ctx = makeContextForOrphanRemoval(GetParam().use_lsmt_storage, this->enable_compression, "./snapshots", "./logs");
    writeSnapshotWithOrphans(ctx, this->enable_compression, 1, {"/a"}, {"/a/missing/child"});

    DB::KeeperLogStore changelog({}, {}, DB::ReadAheadSettings{}, ctx);
    changelog.init(0, 1000);
    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();
    state_machine->setLogStore(&changelog);

    appendEntry(changelog, makeCreateEntry(*state_machine, "/covered", "covered"));
    /// `CreateIfNotExists("/a/new")` — the node does NOT exist, so this create takes effect.
    auto create_request = std::make_shared<Coordination::ZooKeeperCreateRequest>();
    create_request->path = "/a/new";
    create_request->data = "will_actually_create";
    create_request->not_exists = true;
    appendEntry(changelog, getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), create_request));
    changelog.end_of_append_batch(0, 0);
    waitDurableLogs(changelog);

    auto conflict = state_machine->findOrphanConflictInLogTail(state_machine->last_commit_index() + 1, changelog.next_slot());
    ASSERT_TRUE(conflict.has_value());
    EXPECT_EQ(conflict->log_idx, 2);
    EXPECT_EQ(conflict->request_path, "/a");
    EXPECT_EQ(conflict->subtree_root, "/a/missing");
}

TEST_P(CoordinationTestWithCompression, SerializeSnapshotToDiskCleansPartialFilesOnOpenException)
{
    ChangelogDirTest snapshots("./snapshots");

    this->keeper_context->setSnapshotDisk(std::make_shared<ThrowingSnapshotDisk>(
        "SnapshotDisk", "./snapshots", "snapshot_50_", SnapshotDiskFailureMode::OpenFileAfterCreate));

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);
    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    addNode(storage, "/hello", "world");
    DB::KeeperStorageSnapshot snapshot(&storage, 50, nullptr, this->keeper_context->getWriteSnapshotVersion());

    EXPECT_THROW(manager.serializeSnapshotToDisk(snapshot), std::exception);
    assertNoSnapshotArtifactsAndNoRegistration(manager, "./snapshots", 50);
}

TEST_P(CoordinationTestWithCompression, SerializeSnapshotToDiskCleansPartialFilesOnSyncException)
{
    ChangelogDirTest snapshots("./snapshots");

    this->keeper_context->setSnapshotDisk(std::make_shared<ThrowingSnapshotDisk>(
        "SnapshotDisk", "./snapshots", "snapshot_57_", SnapshotDiskFailureMode::SyncFile));

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);
    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    addNode(storage, "/hello", "world");
    DB::KeeperStorageSnapshot snapshot(&storage, 57, nullptr, this->keeper_context->getWriteSnapshotVersion());

    EXPECT_THROW(manager.serializeSnapshotToDisk(snapshot), std::exception);
    assertNoSnapshotArtifactsAndNoRegistration(manager, "./snapshots", 57);
}

TEST_P(CoordinationTestWithCompression, SerializeSnapshotBufferToDiskCleansPartialFilesOnSyncException)
{
    ChangelogDirTest snapshots("./snapshots");

    this->keeper_context->setSnapshotDisk(std::make_shared<ThrowingSnapshotDisk>(
        "SnapshotDisk", "./snapshots", "snapshot_51_", SnapshotDiskFailureMode::SyncFile));

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);
    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    addNode(storage, "/hello", "world");
    DB::KeeperStorageSnapshot snapshot(&storage, 51, nullptr, this->keeper_context->getWriteSnapshotVersion());
    auto buf = manager.serializeSnapshotToBuffer(snapshot);

    EXPECT_THROW(manager.serializeSnapshotBufferToDisk(*buf, 51), std::exception);
    assertNoSnapshotArtifactsAndNoRegistration(manager, "./snapshots", 51);
}

TEST_P(CoordinationTestWithCompression, SerializeSnapshotBufferToDiskKeepsMarkerWhenCleanupCannotRemoveDataFile)
{
    ChangelogDirTest snapshots("./snapshots");

    this->keeper_context->setSnapshotDisk(std::make_shared<ThrowingSnapshotDisk>(
        "SnapshotDisk", "./snapshots", "snapshot_56_", SnapshotDiskFailureMode::SyncFileAndCleanupDataFileRemoveFailure));

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);
    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    addNode(storage, "/hello", "world");
    DB::KeeperStorageSnapshot snapshot(&storage, 56, nullptr, this->keeper_context->getWriteSnapshotVersion());
    auto buf = manager.serializeSnapshotToBuffer(snapshot);

    EXPECT_THROW(manager.serializeSnapshotBufferToDisk(*buf, 56), std::exception);
    /// The data file could not be removed, so its marker must stay too: data + marker.
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 56).size(), 1);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 56, /*include_tmp_markers=*/true).size(), 2);
    EXPECT_EQ(manager.totalSnapshots(), 0);
    EXPECT_EQ(manager.getLatestSnapshotIndex(), 0);
    EXPECT_EQ(manager.getLatestSnapshotInfo(), nullptr);
}

TEST_P(CoordinationTestWithCompression, SerializeSnapshotBufferToDiskCleansMarkerWhenMarkerCreationFails)
{
    ChangelogDirTest snapshots("./snapshots");

    this->keeper_context->setSnapshotDisk(std::make_shared<ThrowingSnapshotDisk>(
        "SnapshotDisk", "./snapshots", "tmp_snapshot_52_", SnapshotDiskFailureMode::OpenFileAfterCreate));

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);
    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    addNode(storage, "/hello", "world");
    DB::KeeperStorageSnapshot snapshot(&storage, 52, nullptr, this->keeper_context->getWriteSnapshotVersion());
    auto buf = manager.serializeSnapshotToBuffer(snapshot);

    EXPECT_THROW(manager.serializeSnapshotBufferToDisk(*buf, 52), std::exception);
    assertNoSnapshotArtifactsAndNoRegistration(manager, "./snapshots", 52);
}

TEST_P(CoordinationTestWithCompression, SerializeSnapshotBufferToDiskRemovesDataFileWhenMarkerRemovalFails)
{
    ChangelogDirTest snapshots("./snapshots");

    this->keeper_context->setSnapshotDisk(std::make_shared<ThrowingSnapshotDisk>(
        "SnapshotDisk", "./snapshots", "tmp_snapshot_53_", SnapshotDiskFailureMode::RemoveFileOnce));

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);
    const auto storage_ptr = DB::KeeperStorage::create(500, "", this->keeper_context);
    DB::KeeperStorage & storage = *storage_ptr;
    addNode(storage, "/hello", "world");
    DB::KeeperStorageSnapshot snapshot(&storage, 53, nullptr, this->keeper_context->getWriteSnapshotVersion());
    auto buf = manager.serializeSnapshotToBuffer(snapshot);

    EXPECT_THROW(manager.serializeSnapshotBufferToDisk(*buf, 53), std::exception);
    assertNoSnapshotArtifactsAndNoRegistration(manager, "./snapshots", 53);
}

TEST_P(CoordinationTestWithCompression, BeginSnapshotReceiveToDiskCleansPartialFilesOnOpenException)
{
    ChangelogDirTest snapshots("./snapshots");

    this->keeper_context->setSnapshotDisk(std::make_shared<ThrowingSnapshotDisk>(
        "SnapshotDisk", "./snapshots", "snapshot_54_", SnapshotDiskFailureMode::OpenFileAfterCreate));

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);

    EXPECT_THROW(manager.beginSnapshotReceiveToDisk(54), std::exception);
    assertNoSnapshotArtifactsAndNoRegistration(manager, "./snapshots", 54);
}

TEST_P(CoordinationTestWithCompression, FinalizeSnapshotReceiveToDiskCleansPartialFilesOnSyncException)
{
    ChangelogDirTest snapshots("./snapshots");

    this->keeper_context->setSnapshotDisk(std::make_shared<ThrowingSnapshotDisk>(
        "SnapshotDisk", "./snapshots", "snapshot_55_", SnapshotDiskFailureMode::SyncFile));

    DB::KeeperSnapshotManager manager(3, this->keeper_context, this->enable_compression);
    auto receive_ctx = manager.beginSnapshotReceiveToDisk(55);
    /// The receive context knows its own unique file name.
    const std::string snapshot_file_name = receive_ctx->snapshot_file_name;
    const std::string partial_snapshot_bytes = "partial snapshot bytes";
    receive_ctx->write_buf->write(partial_snapshot_bytes.data(), partial_snapshot_bytes.size());

    EXPECT_THROW(manager.finalizeSnapshotReceiveToDisk(*receive_ctx), std::exception);
    EXPECT_FALSE(receive_ctx->write_buf);
    EXPECT_FALSE(fs::exists("./snapshots/" + snapshot_file_name));
    EXPECT_FALSE(fs::exists("./snapshots/tmp_" + snapshot_file_name));
    EXPECT_EQ(manager.totalSnapshots(), 0);
    EXPECT_EQ(manager.getLatestSnapshotIndex(), 0);
    EXPECT_EQ(manager.getLatestSnapshotInfo(), nullptr);
}

TEST_P(CoordinationTest, CreateSnapshotKeepsPreviousMetadataAndAllowsRetryAfterFailedWrite)
{
    ChangelogDirTest snapshots("./snapshots");

    auto ctx = this->makeKeeperContext();
    auto throwing_disk = std::make_shared<ThrowingSnapshotDisk>(
        "SnapshotDisk", "./snapshots", "snapshot_2_", SnapshotDiskFailureMode::OpenFileAfterCreate);
    ctx->setSnapshotDisk(throwing_disk);

    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();

    auto execute_snapshot_task = [&](nuraft::snapshot & snapshot, bool & callback_called, bool & callback_result)
    {
        nuraft::async_result<bool>::handler_type when_done
            = [&](bool & ret, nuraft::ptr<std::exception> &)
        {
            callback_called = true;
            callback_result = ret;
        };

        state_machine->create_snapshot(snapshot, when_done);
        DB::CreateSnapshotTask snapshot_task;
        EXPECT_TRUE(snapshots_queue.pop(snapshot_task));
        return snapshot_task.create_snapshot(std::move(snapshot_task.snapshot), /*execute_only_cleanup=*/false);
    };

    auto request1 = std::make_shared<Coordination::ZooKeeperCreateRequest>();
    request1->path = "/node1";
    auto entry1 = getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), request1);
    state_machine->pre_commit(1, entry1->get_buf());
    state_machine->commit(1, entry1->get_buf());

    nuraft::snapshot s1(1, 0, std::make_shared<nuraft::cluster_config>());
    bool callback_called_1 = false;
    bool callback_result_1 = false;
    execute_snapshot_task(s1, callback_called_1, callback_result_1);
    EXPECT_TRUE(callback_called_1);
    EXPECT_TRUE(callback_result_1);
    ASSERT_NE(state_machine->last_snapshot(), nullptr);
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 1);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 1).size(), 1);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 1, /*include_tmp_markers=*/true).size(), 1);

    auto request2 = std::make_shared<Coordination::ZooKeeperCreateRequest>();
    request2->path = "/node2";
    auto entry2 = getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), request2);
    state_machine->pre_commit(2, entry2->get_buf());
    state_machine->commit(2, entry2->get_buf());

    nuraft::snapshot s2(2, 0, std::make_shared<nuraft::cluster_config>());
    bool callback_called_2 = false;
    bool callback_result_2 = true;
    auto failed_snapshot_info = execute_snapshot_task(s2, callback_called_2, callback_result_2);
    EXPECT_TRUE(callback_called_2);
    EXPECT_FALSE(callback_result_2);
    EXPECT_EQ(failed_snapshot_info, nullptr);
    ASSERT_NE(state_machine->last_snapshot(), nullptr);
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 1);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 1).size(), 1);
    EXPECT_TRUE(snapshotFilesForIdx("./snapshots", 2, /*include_tmp_markers=*/true).empty());
    EXPECT_EQ(state_machine->last_commit_index(), 2);

    throwing_disk->disarm();
    bool callback_called_3 = false;
    bool callback_result_3 = false;
    execute_snapshot_task(s2, callback_called_3, callback_result_3);
    EXPECT_TRUE(callback_called_3);
    EXPECT_TRUE(callback_result_3);
    ASSERT_NE(state_machine->last_snapshot(), nullptr);
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 2);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 1).size(), 1);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 2).size(), 1);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 2, /*include_tmp_markers=*/true).size(), 1);
}

TEST_P(CoordinationTest, ReceiveDuplicateSnapshotRepublishIsIdempotent)
{
    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest rocks("./rocksdb");

    auto ctx = makeContextForSnapshotApply(use_lsmt_storage, "./snapshots", "./rocksdb");
    const auto storage_ptr = DB::KeeperStorage::create(500, "", ctx);
    DB::KeeperStorage & storage = *storage_ptr;

    DB::KeeperSnapshotManager manager(3, ctx, true);
    nuraft::ptr<nuraft::buffer> buf;
    {
        DB::KeeperStorageSnapshot snapshot(&storage, 100, nullptr, ctx->getWriteSnapshotVersion());
        buf = manager.serializeSnapshotToBuffer(snapshot);
    }

    addNode(storage, "/after_duplicate", "must not be written");
    nuraft::ptr<nuraft::buffer> changed_buf;
    {
        DB::KeeperStorageSnapshot changed_snapshot(&storage, 100, nullptr, ctx->getWriteSnapshotVersion());
        changed_buf = manager.serializeSnapshotToBuffer(changed_snapshot);
    }

    auto first_info = manager.serializeSnapshotBufferToDisk(*buf, 100);
    auto second_info = manager.serializeSnapshotBufferToDisk(*changed_buf, 100);

    EXPECT_EQ(manager.totalSnapshots(), 1);
    EXPECT_EQ(manager.getLatestSnapshotIndex(), 100);
    EXPECT_EQ(first_info, second_info);
    /// The second call hits the pre-check and writes nothing.
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 100).size(), 1);
    auto restored_buf = manager.deserializeSnapshotBufferFromDisk(100);
    auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /* initialize_system_nodes */ false);
    auto restored = manager.deserializeSnapshotFromBuffer(restored_buf, *restored_storage);
    EXPECT_TRUE(restored_storage->nodes_storage->getCommittedNodeSimple("/", /*out_stats=*/nullptr, /*out_data=*/nullptr));
    EXPECT_FALSE(restored_storage->nodes_storage->getCommittedNodeSimple("/after_duplicate", /*out_stats=*/nullptr, /*out_data=*/nullptr));
}

TEST_P(CoordinationTest, StartupInventoryKeepsRetainedRecoveryCopies)
{
    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest rocks("./rocksdb");

    auto ctx = makeContextForSnapshotApply(use_lsmt_storage, "./snapshots", "./rocksdb");
    auto buf_55 = makeSingleNodeSnapshotBuffer(ctx, 55, "/kept55", "from_55");
    auto buf_66 = makeSingleNodeSnapshotBuffer(ctx, 66, "/kept66", "from_66");
    auto buf_77 = makeSingleNodeSnapshotBuffer(ctx, 77, "/kept77", "from_77");
    auto buf_88 = makeSingleNodeSnapshotBuffer(ctx, 88, "/kept88", "from_88");

    /// Short suffixes are fine in test fixture files — only production generation
    /// must use full UUIDs.
    auto disk = ctx->getSnapshotDisk();
    /// Same-index duplicates inside the retained window remain available for recovery.
    writeSnapshotBufferToFile(disk, "snapshot_55.bin.zstd", buf_55);
    writeSnapshotBufferToFile(disk, "snapshot_55_aaaaaaaa.bin.zstd", buf_55);
    writeSnapshotBufferToFile(disk, "snapshot_66_aaaaaaaa.bin.zstd", buf_66);
    writeSnapshotBufferToFile(disk, "snapshot_66_bbbbbbbb.bin.zstd", buf_66);
    writeSnapshotBufferToFile(disk, "snapshot_77.bin.zstd", buf_77);
    writeSnapshotBufferToFile(disk, "snapshot_77_aaaaaaaa.bin.zstd", buf_77);
    writeSnapshotBufferToFile(disk, "snapshot_88_aaaaaaaa.bin.zstd", buf_88);
    writeSnapshotBufferToFile(disk, "snapshot_88_bbbbbbbb.bin.zstd", buf_88);
    DB::KeeperSnapshotManager manager(3, ctx, true);
    EXPECT_EQ(manager.totalSnapshots(), 4);
    EXPECT_EQ(manager.getLatestSnapshotIndex(), 88);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 55).size(), 1);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 66).size(), 2);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 77).size(), 2);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 88).size(), 2);

    {
        auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /* initialize_system_nodes */ false);
        auto restored = manager.deserializeSnapshotFromBuffer(manager.deserializeSnapshotBufferFromDisk(66), *restored_storage);
        EXPECT_TRUE(restored_storage->nodes_storage->getCommittedNodeSimple("/kept66", /*out_stats=*/nullptr, /*out_data=*/nullptr));
    }
    {
        auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /* initialize_system_nodes */ false);
        auto restored = manager.deserializeSnapshotFromBuffer(manager.deserializeSnapshotBufferFromDisk(77), *restored_storage);
        EXPECT_TRUE(restored_storage->nodes_storage->getCommittedNodeSimple("/kept77", /*out_stats=*/nullptr, /*out_data=*/nullptr));
    }
    {
        auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /* initialize_system_nodes */ false);
        auto restored = manager.deserializeSnapshotFromBuffer(manager.deserializeSnapshotBufferFromDisk(88), *restored_storage);
        EXPECT_TRUE(restored_storage->nodes_storage->getCommittedNodeSimple("/kept88", /*out_stats=*/nullptr, /*out_data=*/nullptr));
    }

    /// Parser pins: unique and legacy names parse to the same index.
    EXPECT_EQ(DB::getLogIdxFromSnapshotPath("snapshot_100_ab12cd34.bin.zstd"), 100);
    EXPECT_EQ(DB::getLogIdxFromSnapshotPath("snapshot_100.bin.zstd"), 100);
}

TEST_P(CoordinationTest, StartupInventoryKeepsLatestRecoveryCopiesWithZeroSnapshotsToKeep)
{
    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest rocks("./rocksdb");

    auto ctx = makeContextForSnapshotApply(use_lsmt_storage, "./snapshots", "./rocksdb");
    auto buf_55 = makeSingleNodeSnapshotBuffer(ctx, 55, "/kept55", "from_55");
    auto buf_66 = makeSingleNodeSnapshotBuffer(ctx, 66, "/kept66", "from_66");

    auto disk = ctx->getSnapshotDisk();
    writeSnapshotBufferToFile(disk, "snapshot_55_aaaaaaaa.bin.zstd", buf_55);
    writeSnapshotBufferToFile(disk, "snapshot_55_bbbbbbbb.bin.zstd", buf_55);
    writeSnapshotBufferToFile(disk, "snapshot_66_aaaaaaaa.bin.zstd", buf_66);
    writeSnapshotBufferToFile(disk, "snapshot_66_bbbbbbbb.bin.zstd", buf_66);

    /// The selected copy of the latest snapshot is not yet proven readable at startup,
    /// so its duplicates must survive even when `snapshots_to_keep` is zero.
    DB::KeeperSnapshotManager manager(0, ctx, true);
    EXPECT_EQ(manager.totalSnapshots(), 2);
    EXPECT_EQ(manager.getLatestSnapshotIndex(), 66);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 55).size(), 1);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 66).size(), 2);
}

TEST_P(CoordinationTest, StartupScanKeepsLatestIndexDuplicatesForRecovery)
{
    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest rocks("./rocksdb");

    auto ctx = makeContextForSnapshotApply(use_lsmt_storage, "./snapshots", "./rocksdb");
    auto buf_80 = makeSingleNodeSnapshotBuffer(ctx, 80, "/old80", "old");
    auto buf_90 = makeSingleNodeSnapshotBuffer(ctx, 90, "/latest_valid", "valid");

    auto disk = ctx->getSnapshotDisk();
    writeSnapshotBufferToFile(disk, "snapshot_80_aaaaaaaa.bin.zstd", buf_80);
    writeSnapshotBufferToFile(disk, "snapshot_80_bbbbbbbb.bin.zstd", buf_80);
    constexpr auto valid_latest_file = "snapshot_90_valid000.bin.zstd";
    writeSnapshotBufferToFile(disk, valid_latest_file, buf_90);
    {
        auto out = disk->writeFile("snapshot_90_corrupt0.bin.zstd");
        const std::string garbage = "this is not a valid snapshot file";
        out->write(garbage.data(), garbage.size());
        out->finalize();
    }

    DB::KeeperSnapshotManager manager(3, ctx, true);
    EXPECT_EQ(manager.totalSnapshots(), 2);
    EXPECT_EQ(manager.getLatestSnapshotIndex(), 90);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 80).size(), 2);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 90).size(), 2);
    EXPECT_TRUE(fs::exists(std::string("./snapshots/") + valid_latest_file));

    bool registered_copy_is_valid = true;
    try
    {
        auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /* initialize_system_nodes */ false);
        auto restored = manager.deserializeSnapshotFromBuffer(manager.deserializeSnapshotBufferFromDisk(90), *restored_storage);
        EXPECT_TRUE(restored_storage->nodes_storage->getCommittedNodeSimple("/latest_valid", /*out_stats=*/nullptr, /*out_data=*/nullptr));
    }
    catch (...) // Ok: an exception means the registered copy is corrupt and the recovery path below is required.
    {
        registered_copy_is_valid = false;
    }

    if (!registered_copy_is_valid)
    {
        disk->removeFileIfExists("snapshot_90_corrupt0.bin.zstd");
        DB::KeeperSnapshotManager recovered_manager(3, ctx, true);
        EXPECT_EQ(recovered_manager.getLatestSnapshotIndex(), 90);
        auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /* initialize_system_nodes */ false);
        auto restored = recovered_manager.deserializeSnapshotFromBuffer(recovered_manager.deserializeSnapshotBufferFromDisk(90), *restored_storage);
        EXPECT_TRUE(restored_storage->nodes_storage->getCommittedNodeSimple("/latest_valid", /*out_stats=*/nullptr, /*out_data=*/nullptr));
    }
}

TEST_P(CoordinationTest, StartupScanKeepsRetainedIndexDuplicatesForDrillRecovery)
{
    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest rocks("./rocksdb");

    auto ctx = makeContextForSnapshotApply(use_lsmt_storage, "./snapshots", "./rocksdb");
    auto buf_80 = makeSingleNodeSnapshotBuffer(ctx, 80, "/drill_valid", "valid");

    auto disk = ctx->getSnapshotDisk();
    constexpr auto valid_retained_file = "snapshot_80_valid000.bin.zstd";
    writeSnapshotBufferToFile(disk, valid_retained_file, buf_80);
    {
        auto out = disk->writeFile("snapshot_80_corrupt0.bin.zstd");
        const std::string garbage = "corrupt retained copy";
        out->write(garbage.data(), garbage.size());
        out->finalize();
    }
    {
        auto out = disk->writeFile("snapshot_90_corrupt0.bin.zstd");
        const std::string garbage = "corrupt latest snapshot";
        out->write(garbage.data(), garbage.size());
        out->finalize();
    }

    {
        DB::KeeperSnapshotManager manager(3, ctx, true);
        EXPECT_EQ(manager.totalSnapshots(), 2);
        EXPECT_EQ(manager.getLatestSnapshotIndex(), 90);
        EXPECT_EQ(snapshotFilesForIdx("./snapshots", 80).size(), 2);
        EXPECT_TRUE(fs::exists(std::string("./snapshots/") + valid_retained_file));
    }

    disk->removeFileIfExists("snapshot_90_corrupt0.bin.zstd");

    DB::KeeperSnapshotManager manager(3, ctx, true);
    EXPECT_EQ(manager.getLatestSnapshotIndex(), 80);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 80).size(), 2);

    bool registered_copy_is_valid = true;
    try
    {
        auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /* initialize_system_nodes */ false);
        auto restored = manager.deserializeSnapshotFromBuffer(manager.deserializeSnapshotBufferFromDisk(80), *restored_storage);
        EXPECT_TRUE(restored_storage->nodes_storage->getCommittedNodeSimple("/drill_valid", /*out_stats=*/nullptr, /*out_data=*/nullptr));
    }
    catch (...) // Ok: an exception means the registered copy is corrupt and the recovery path below is required.
    {
        registered_copy_is_valid = false;
    }

    if (!registered_copy_is_valid)
    {
        disk->removeFileIfExists("snapshot_80_corrupt0.bin.zstd");
        DB::KeeperSnapshotManager recovered_manager(3, ctx, true);
        EXPECT_EQ(recovered_manager.getLatestSnapshotIndex(), 80);
        auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /* initialize_system_nodes */ false);
        auto restored = recovered_manager.deserializeSnapshotFromBuffer(recovered_manager.deserializeSnapshotBufferFromDisk(80), *restored_storage);
        EXPECT_TRUE(restored_storage->nodes_storage->getCommittedNodeSimple("/drill_valid", /*out_stats=*/nullptr, /*out_data=*/nullptr));
    }
}

TEST_P(CoordinationTest, RetainedDuplicateAgesOutWithRegisteredSnapshot)
{
    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest rocks("./rocksdb");

    auto ctx = makeContextForSnapshotApply(use_lsmt_storage, "./snapshots", "./rocksdb");
    auto buf_80 = makeSingleNodeSnapshotBuffer(ctx, 80, "/kept80", "from_80");
    auto buf_90 = makeSingleNodeSnapshotBuffer(ctx, 90, "/kept90", "from_90");

    auto disk = ctx->getSnapshotDisk();
    /// Startup keeps the duplicate as a recovery copy while the index is retained.
    writeSnapshotBufferToFile(disk, "snapshot_80_aaaaaaaa.bin.zstd", buf_80);
    writeSnapshotBufferToFile(disk, "snapshot_80_bbbbbbbb.bin.zstd", buf_80);
    {
        auto marker_contents = DB::serializeKeeperMoveMarker(DB::computeKeeperFileDigest(disk, "snapshot_80_bbbbbbbb.bin.zstd"));
        marker_contents[8] = 2;
        auto marker = disk->writeFile("tmp_snapshot_80_bbbbbbbb.bin.zstd");
        marker->write(marker_contents.data(), marker_contents.size());
        marker->finalize();
    }
    writeSnapshotBufferToFile(disk, "snapshot_90_cccccccc.bin.zstd", buf_90);

    DB::KeeperSnapshotManager manager(3, ctx, true);
    EXPECT_EQ(manager.totalSnapshots(), 2);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 80).size(), 2);
    EXPECT_TRUE(disk->existsFile("tmp_snapshot_80_bbbbbbbb.bin.zstd"));

    /// Age the index out without a restart; both copies are removed together.
    manager.removeSnapshot(80);
    EXPECT_EQ(manager.totalSnapshots(), 1);
    EXPECT_TRUE(snapshotFilesForIdx("./snapshots", 80, /*include_tmp_markers=*/true).empty());
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 90).size(), 1);
}

TEST_P(CoordinationTest, QueuePushFailureCleansSnapshotAndCallsWhenDone)
{
    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest rocks("./rocksdb");

    auto ctx = makeContextForSnapshotApply(use_lsmt_storage, "./snapshots", "./rocksdb");
    ctx->setServerState(DB::KeeperContext::Phase::RUNNING);

    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();

    auto request = std::make_shared<Coordination::ZooKeeperCreateRequest>();
    request->path = "/node";
    auto entry = getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), request);
    state_machine->pre_commit(1, entry->get_buf());
    state_machine->commit(1, entry->get_buf());

    snapshots_queue.finish();

    int callback_calls = 0;
    bool callback_result = true;
    nuraft::async_result<bool>::handler_type when_done
        = [&](bool & ret, nuraft::ptr<std::exception> &)
    {
        ++callback_calls;
        callback_result = ret;
    };

    nuraft::snapshot snapshot(1, 0, std::make_shared<nuraft::cluster_config>());
    state_machine->create_snapshot(snapshot, when_done);

    EXPECT_EQ(callback_calls, 1);
    EXPECT_FALSE(callback_result);
    EXPECT_EQ(state_machine->last_snapshot(), nullptr);
    EXPECT_TRUE(snapshotFilesForIdx("./snapshots", 1, /*include_tmp_markers=*/true).empty());
}

TEST_P(CoordinationTest, SameIndexReceiveDuringLocalCreate)
{
    using namespace std::chrono_literals;

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest rocks("./rocksdb");

    auto ctx = makeContextForSnapshotApply(use_lsmt_storage, "./snapshots", "./rocksdb");
    ctx->setServerState(DB::KeeperContext::Phase::RUNNING);
    auto block_state = std::make_shared<BlockingSnapshotWriteState>();
    ctx->setSnapshotDisk(std::make_shared<BlockingSnapshotDisk>(
        "SnapshotDisk", "./snapshots", "snapshot_1_", block_state));

    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();

    auto request = std::make_shared<Coordination::ZooKeeperCreateRequest>();
    request->path = "/node";
    auto entry = getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), request);
    state_machine->pre_commit(1, entry->get_buf());
    state_machine->commit(1, entry->get_buf());

    auto snapshot_buf = makeSingleNodeSnapshotBuffer(ctx, 1, "/from_receive", "from_receive");

    bool callback_called = false;
    bool callback_result = false;
    nuraft::async_result<bool>::handler_type when_done
        = [&](bool & ret, nuraft::ptr<std::exception> &)
    {
        callback_called = true;
        callback_result = ret;
    };

    nuraft::snapshot snapshot(1, 0, std::make_shared<nuraft::cluster_config>());
    state_machine->create_snapshot(snapshot, when_done);
    DB::CreateSnapshotTask snapshot_task;
    ASSERT_TRUE(snapshots_queue.pop(snapshot_task));

    auto create_future = std::async(
        std::launch::async,
        [task = std::move(snapshot_task)]() mutable
        {
            return task.create_snapshot(std::move(task.snapshot), /*execute_only_cleanup=*/false);
        });
    SCOPE_EXIT({ block_state->release(); });

    ASSERT_TRUE(block_state->waitUntilBlocked(5s));

    /// One-object receive of the same index completes immediately to its own unique
    /// file — no deferral protocol.
    uint64_t obj_id = 0;
    state_machine->save_logical_snp_obj(
        snapshot,
        obj_id,
        *snapshot_buf,
        /*is_first_obj=*/true,
        /*is_last_obj=*/true);
    EXPECT_EQ(obj_id, 1);
    EXPECT_EQ(block_state->getSyncCalls(), 1);
    /// The receive stamps `pending_snapshot_to_apply`, not the mark, so `last_snapshot` stays null
    /// until the still-blocked create publishes.
    EXPECT_EQ(state_machine->last_snapshot(), nullptr);

    block_state->release();
    auto snapshot_file_info = create_future.get();
    ASSERT_NE(snapshot_file_info, nullptr);

    /// The create adopted the receive's registered entry and advanced the mark to 1.
    ASSERT_NE(state_machine->last_snapshot(), nullptr);
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 1);

    EXPECT_TRUE(callback_called);
    EXPECT_TRUE(callback_result);
    EXPECT_EQ(block_state->getSyncCalls(), 1);

    /// The create adopted the receive's published entry and retired its own file:
    /// exactly one idx-1 data file remains and no idx-1 markers.
    auto files = snapshotFilesForIdx("./snapshots", 1);
    ASSERT_EQ(files.size(), 1);
    EXPECT_EQ(fs::path(snapshot_file_info->path).filename().string(), files[0]);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 1, /*include_tmp_markers=*/true).size(), 1);

    /// Published bytes were never rewritten — a fresh manager restores the receive's data.
    DB::KeeperSnapshotManager manager(3, ctx, true);
    auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /* initialize_system_nodes */ false);
    auto restored = manager.deserializeSnapshotFromBuffer(manager.deserializeSnapshotBufferFromDisk(1), *restored_storage);
    EXPECT_TRUE(restored_storage->nodes_storage->getCommittedNodeSimple("/from_receive", /*out_stats=*/nullptr, /*out_data=*/nullptr));
}

TEST_P(CoordinationTest, ChunkedSameIndexReceiveDoesNotRewritePublishedSnapshot)
{
    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest rocks("./rocksdb");

    auto ctx = makeContextForSnapshotApply(use_lsmt_storage, "./snapshots", "./rocksdb");
    ctx->setServerState(DB::KeeperContext::Phase::RUNNING);

    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();

    std::shared_ptr<DB::KeeperStorage> original_storage = DB::KeeperStorage::create(500, "", ctx);
    addNode(*original_storage, "/original", "original");
    auto original_buf = makeSnapshotBufferFromStorage(*original_storage, 10, ctx);
    nuraft::snapshot snapshot(10, 0, std::make_shared<nuraft::cluster_config>());
    saveSingleObjectSnapshot(*state_machine, snapshot, original_buf);

    auto published_files = snapshotFilesForIdx("./snapshots", 10);
    ASSERT_EQ(published_files.size(), 1);
    const fs::path published_snapshot_path = fs::path("./snapshots") / published_files[0];
    const auto published_snapshot_size = fs::file_size(published_snapshot_path);

    std::shared_ptr<DB::KeeperStorage> duplicate_storage = DB::KeeperStorage::create(500, "", ctx);
    addNode(*duplicate_storage, "/duplicate", "duplicate");
    auto duplicate_buf = makeSnapshotBufferFromStorage(*duplicate_storage, 10, ctx);
    ASSERT_GT(duplicate_buf->size(), 1);
    const size_t first_chunk_size = duplicate_buf->size() / 2;
    auto first_chunk = sliceBuffer(duplicate_buf, 0, first_chunk_size);
    auto second_chunk = sliceBuffer(duplicate_buf, first_chunk_size, duplicate_buf->size() - first_chunk_size);

    uint64_t obj_id = 0;
    state_machine->save_logical_snp_obj(
        snapshot,
        obj_id,
        *first_chunk,
        /*is_first_obj=*/true,
        /*is_last_obj=*/false);
    EXPECT_EQ(obj_id, 1);
    EXPECT_TRUE(fs::exists(published_snapshot_path));
    EXPECT_EQ(fs::file_size(published_snapshot_path), published_snapshot_size);

    nuraft::snapshot other_snapshot(11, 0, std::make_shared<nuraft::cluster_config>());
    std::shared_ptr<DB::KeeperStorage> other_storage = DB::KeeperStorage::create(500, "", ctx);
    /// Serialize over an isolated disk: a throwaway manager over `./snapshots` would run its
    /// ctor incomplete-pair scan and delete the idx-10 receive that is mid-flight here.
    auto other_buf = makeInstallBuffer(*other_storage, 11, ctx);
    auto other_first_chunk = sliceBuffer(other_buf, 0, other_buf->size() / 2);
    obj_id = 0;
    state_machine->save_logical_snp_obj(
        other_snapshot,
        obj_id,
        *other_first_chunk,
        /*is_first_obj=*/true,
        /*is_last_obj=*/false);
    EXPECT_EQ(obj_id, 1);
    EXPECT_TRUE(fs::exists(published_snapshot_path));
    EXPECT_EQ(fs::file_size(published_snapshot_path), published_snapshot_size);

    obj_id = 0;
    state_machine->save_logical_snp_obj(
        snapshot,
        obj_id,
        *first_chunk,
        /*is_first_obj=*/true,
        /*is_last_obj=*/false);
    EXPECT_EQ(obj_id, 1);

    state_machine->save_logical_snp_obj(
        snapshot,
        obj_id,
        *second_chunk,
        /*is_first_obj=*/false,
        /*is_last_obj=*/true);
    EXPECT_EQ(obj_id, 2);

    /// The duplicate's unique file lost the publish race and was retired+unlinked by
    /// `finalizeSnapshotReceiveToDisk`; the published file is byte-identical.
    EXPECT_TRUE(fs::exists(published_snapshot_path));
    EXPECT_EQ(fs::file_size(published_snapshot_path), published_snapshot_size);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 10).size(), 1);

    DB::KeeperSnapshotManager manager(3, ctx, true);
    auto restored_buf = manager.deserializeSnapshotBufferFromDisk(10);
    auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /* initialize_system_nodes */ false);
    auto restored = manager.deserializeSnapshotFromBuffer(restored_buf, *restored_storage);
    EXPECT_TRUE(restored_storage->nodes_storage->getCommittedNodeSimple("/original", /*out_stats=*/nullptr, /*out_data=*/nullptr));
    EXPECT_FALSE(restored_storage->nodes_storage->getCommittedNodeSimple("/duplicate", /*out_stats=*/nullptr, /*out_data=*/nullptr));
}

TEST_P(CoordinationTest, ChunkedLastObjectSaveErrorRestartsTransfer)
{
    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest rocks("./rocksdb");

    auto ctx = makeContextForSnapshotApply(use_lsmt_storage, "./snapshots", "./rocksdb");
    ctx->setServerState(DB::KeeperContext::Phase::RUNNING);

    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();

    std::shared_ptr<DB::KeeperStorage> storage = DB::KeeperStorage::create(500, "", ctx);
    addNode(*storage, "/node", "data");
    auto buf = makeInstallBuffer(*storage, 10, ctx);
    ASSERT_GT(buf->size(), 1);
    const size_t first_chunk_size = buf->size() / 2;
    auto first_chunk = sliceBuffer(buf, 0, first_chunk_size);
    auto second_chunk = sliceBuffer(buf, first_chunk_size, buf->size() - first_chunk_size);
    nuraft::snapshot snapshot(10, 0, std::make_shared<nuraft::cluster_config>());

    uint64_t obj_id = 0;
    state_machine->save_logical_snp_obj(snapshot, obj_id, *first_chunk, /*is_first_obj=*/true, /*is_last_obj=*/false);
    EXPECT_EQ(obj_id, 1);

    /// Make saving the last chunk fail: finalizing the receive removes its marker file.
    size_t removed_markers = 0;
    for (const auto & entry : fs::directory_iterator("./snapshots"))
        if (entry.path().filename().string().starts_with(DB::tmp_keeper_file_prefix))
            removed_markers += fs::remove(entry.path());
    ASSERT_EQ(removed_markers, 1);

    EXPECT_NO_THROW(state_machine->save_logical_snp_obj(snapshot, obj_id, *second_chunk, /*is_first_obj=*/false, /*is_last_obj=*/true));
    EXPECT_EQ(obj_id, 0);

    state_machine->save_logical_snp_obj(snapshot, obj_id, *first_chunk, /*is_first_obj=*/true, /*is_last_obj=*/false);
    EXPECT_EQ(obj_id, 1);
    state_machine->save_logical_snp_obj(snapshot, obj_id, *second_chunk, /*is_first_obj=*/false, /*is_last_obj=*/true);
    EXPECT_EQ(obj_id, 2);
    EXPECT_TRUE(state_machine->apply_snapshot(snapshot));
    EXPECT_TRUE(committedNodeExists(state_machine->getStorageUnsafe(), "/node"));
    EXPECT_EQ(state_machine->last_commit_index(), 10);
}

TEST_P(CoordinationTest, ApplySnapshotDoesNotWaitForLocalCreate)
{
    using namespace std::chrono_literals;

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest rocks("./rocksdb");

    auto ctx = makeContextForSnapshotApply(use_lsmt_storage, "./snapshots", "./rocksdb");
    ctx->setServerState(DB::KeeperContext::Phase::RUNNING);
    auto block_state = std::make_shared<BlockingSnapshotWriteState>();
    ctx->setSnapshotDisk(std::make_shared<BlockingSnapshotDisk>(
        "SnapshotDisk", "./snapshots", "snapshot_1_", block_state));

    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();

    auto request = std::make_shared<Coordination::ZooKeeperCreateRequest>();
    request->path = "/old_node";
    auto entry = getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), request);
    state_machine->pre_commit(1, entry->get_buf());
    state_machine->commit(1, entry->get_buf());

    auto snapshot_buf = makeSingleNodeSnapshotBuffer(ctx, 2, "/replacement", "from_receive");

    bool callback_called = false;
    bool callback_result = false;
    nuraft::async_result<bool>::handler_type when_done
        = [&](bool & ret, nuraft::ptr<std::exception> &)
    {
        callback_called = true;
        callback_result = ret;
    };

    nuraft::snapshot local_snapshot(1, 0, std::make_shared<nuraft::cluster_config>());
    state_machine->create_snapshot(local_snapshot, when_done);
    DB::CreateSnapshotTask snapshot_task;
    ASSERT_TRUE(snapshots_queue.pop(snapshot_task));

    auto create_future = std::async(
        std::launch::async,
        [task = std::move(snapshot_task)]() mutable
        {
            return task.create_snapshot(std::move(task.snapshot), /*execute_only_cleanup=*/false);
        });
    SCOPE_EXIT({ block_state->release(); });

    ASSERT_TRUE(block_state->waitUntilBlocked(5s));

    nuraft::snapshot received_snapshot(2, 0, std::make_shared<nuraft::cluster_config>());
    uint64_t obj_id = 0;
    state_machine->save_logical_snp_obj(
        received_snapshot,
        obj_id,
        *snapshot_buf,
        /*is_first_obj=*/true,
        /*is_last_obj=*/true);
    EXPECT_EQ(obj_id, 1);

    /// Completion-while-blocked IS the assertion; the failure mode is a deterministic
    /// timeout. ASSERT so a regression fails instead of hanging in get(); the writer is
    /// released before the early return (apply_future dies before the SCOPE_EXIT fires).
    auto apply_future = std::async(
        std::launch::async,
        [&]
        {
            return state_machine->apply_snapshot(received_snapshot);
        });
    const auto apply_status = apply_future.wait_for(10s);
    if (apply_status != std::future_status::ready)
        block_state->release();
    ASSERT_EQ(apply_status, std::future_status::ready);
    EXPECT_TRUE(apply_future.get());
    EXPECT_TRUE(state_machine->getStorageUnsafe().nodes_storage->getCommittedNodeSimple("/replacement", /*out_stats=*/nullptr, /*out_data=*/nullptr));
    EXPECT_FALSE(state_machine->getStorageUnsafe().nodes_storage->getCommittedNodeSimple("/old_node", /*out_stats=*/nullptr, /*out_data=*/nullptr));

    /// The old storage stayed alive via the task's captured reference; the task's
    /// cleanup runs against it and the task adopts the newer published snapshot.
    block_state->release();
    auto snapshot_file_info = create_future.get();
    ASSERT_NE(snapshot_file_info, nullptr);
    EXPECT_EQ(DB::getLogIdxFromSnapshotPath(snapshot_file_info->path), 2);
    EXPECT_TRUE(callback_called);
    EXPECT_TRUE(callback_result);

    EXPECT_TRUE(snapshotFilesForIdx("./snapshots", 1, /*include_tmp_markers=*/true).empty());
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 2).size(), 1);
}

TEST_P(CoordinationTest, CreateLosesRaceToNewerSnapshotRetiresWrittenFile)
{
    using namespace std::chrono_literals;

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest rocks("./rocksdb");

    auto ctx = makeContextForSnapshotApply(use_lsmt_storage, "./snapshots", "./rocksdb");
    ctx->setServerState(DB::KeeperContext::Phase::RUNNING);
    auto block_state = std::make_shared<BlockingSnapshotWriteState>();
    ctx->setSnapshotDisk(std::make_shared<BlockingSnapshotDisk>(
        "SnapshotDisk", "./snapshots", "snapshot_1_", block_state));

    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();

    auto request = std::make_shared<Coordination::ZooKeeperCreateRequest>();
    request->path = "/node";
    auto entry = getLogEntryFromZKRequest(0, 1, state_machine->getNextZxid(), request);
    state_machine->pre_commit(1, entry->get_buf());
    state_machine->commit(1, entry->get_buf());

    auto snapshot_buf = makeSingleNodeSnapshotBuffer(ctx, 2, "/newer", "from_receive");

    bool callback_called = false;
    bool callback_result = false;
    nuraft::async_result<bool>::handler_type when_done
        = [&](bool & ret, nuraft::ptr<std::exception> &)
    {
        callback_called = true;
        callback_result = ret;
    };

    nuraft::snapshot local_snapshot(1, 0, std::make_shared<nuraft::cluster_config>());
    state_machine->create_snapshot(local_snapshot, when_done);
    DB::CreateSnapshotTask snapshot_task;
    ASSERT_TRUE(snapshots_queue.pop(snapshot_task));

    auto create_future = std::async(
        std::launch::async,
        [task = std::move(snapshot_task)]() mutable
        {
            return task.create_snapshot(std::move(task.snapshot), /*execute_only_cleanup=*/false);
        });
    SCOPE_EXIT({ block_state->release(); });

    ASSERT_TRUE(block_state->waitUntilBlocked(5s));

    /// `snapshot_2_*` never matches the already-consumed blocking matcher.
    nuraft::snapshot received_snapshot(2, 0, std::make_shared<nuraft::cluster_config>());
    saveSingleObjectSnapshot(*state_machine, received_snapshot, snapshot_buf);
    /// The receive stamps pending, not the mark; apply it so the mark advances to 2 and the
    /// blocked create at 1 loses the race (otherwise it would legitimately win at 1).
    EXPECT_EQ(state_machine->last_snapshot(), nullptr);
    EXPECT_TRUE(state_machine->apply_snapshot(received_snapshot));
    ASSERT_NE(state_machine->last_snapshot(), nullptr);
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 2);

    block_state->release();
    auto snapshot_file_info = create_future.get();
    ASSERT_NE(snapshot_file_info, nullptr);
    /// The create adopted the newer published snapshot and retired its own idx-1 file.
    EXPECT_EQ(DB::getLogIdxFromSnapshotPath(snapshot_file_info->path), 2);
    EXPECT_TRUE(callback_called);
    EXPECT_TRUE(callback_result);

    EXPECT_TRUE(snapshotFilesForIdx("./snapshots", 1, /*include_tmp_markers=*/true).empty());
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 2).size(), 1);
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 2);
}

TEST_P(CoordinationTest, CreateForOlderRetainedIndexAdoptsLatestSnapshot)
{
    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest rocks("./rocksdb");

    auto ctx = makeContextForSnapshotApply(use_lsmt_storage, "./snapshots", "./rocksdb");
    ctx->setServerState(DB::KeeperContext::Phase::RUNNING);

    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();

    auto buf_idx_3 = makeSingleNodeSnapshotBuffer(ctx, 3, "/from_receive_3", "three");
    auto buf_idx_5 = makeSingleNodeSnapshotBuffer(ctx, 5, "/from_receive_5", "five");

    nuraft::snapshot s3(3, 0, std::make_shared<nuraft::cluster_config>());
    saveSingleObjectSnapshot(*state_machine, s3, buf_idx_3);
    EXPECT_TRUE(state_machine->apply_snapshot(s3));
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 3);
    nuraft::snapshot s5(5, 0, std::make_shared<nuraft::cluster_config>());
    saveSingleObjectSnapshot(*state_machine, s5, buf_idx_5);
    EXPECT_TRUE(state_machine->apply_snapshot(s5));
    ASSERT_NE(state_machine->last_snapshot(), nullptr);
    ASSERT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 5);

    bool callback_called = false;
    bool callback_result = false;
    nuraft::async_result<bool>::handler_type when_done
        = [&](bool & ret, nuraft::ptr<std::exception> &)
    {
        callback_called = true;
        callback_result = ret;
    };

    /// Both indexes are retained (`snapshots_to_keep` defaults to 3). A create for the
    /// RETAINED OLDER index must adopt the latest snapshot, never the idx-3 entry —
    /// the returned entry is what gets uploaded to S3.
    nuraft::snapshot create_s3(3, 0, std::make_shared<nuraft::cluster_config>());
    state_machine->create_snapshot(create_s3, when_done);
    DB::CreateSnapshotTask snapshot_task;
    ASSERT_TRUE(snapshots_queue.pop(snapshot_task));
    auto snapshot_file_info = snapshot_task.create_snapshot(std::move(snapshot_task.snapshot), /*execute_only_cleanup=*/false);

    EXPECT_TRUE(callback_called);
    EXPECT_TRUE(callback_result);
    ASSERT_NE(snapshot_file_info, nullptr);
    EXPECT_EQ(DB::getLogIdxFromSnapshotPath(snapshot_file_info->path), 5);
    /// No new idx-3 file was written; the metadata stays at 5.
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 3).size(), 1);
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 5);
}

TEST_P(CoordinationTest, CreateRacingNewerReceiveWithRetainedSameIndexAdoptsLatest)
{
    using namespace std::chrono_literals;

    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest rocks("./rocksdb");

    auto ctx = makeContextForSnapshotApply(use_lsmt_storage, "./snapshots", "./rocksdb");
    ctx->setServerState(DB::KeeperContext::Phase::RUNNING);
    auto block_state = std::make_shared<BlockingSnapshotWriteState>();
    ctx->setSnapshotDisk(std::make_shared<BlockingSnapshotDisk>(
        "SnapshotDisk", "./snapshots", "snapshot_3_", block_state));

    DB::SnapshotsQueue snapshots_queue{1};
    auto state_machine = std::make_shared<DB::KeeperStateMachine>(nullptr, snapshots_queue, ctx, nullptr);
    state_machine->init();

    auto buf_idx_3 = makeSingleNodeSnapshotBuffer(ctx, 3, "/from_receive_3", "three");
    auto buf_idx_5 = makeSingleNodeSnapshotBuffer(ctx, 5, "/from_receive_5", "five");

    bool callback_called = false;
    bool callback_result = false;
    nuraft::async_result<bool>::handler_type when_done
        = [&](bool & ret, nuraft::ptr<std::exception> &)
    {
        callback_called = true;
        callback_result = ret;
    };

    nuraft::snapshot local_snapshot(3, 0, std::make_shared<nuraft::cluster_config>());
    state_machine->create_snapshot(local_snapshot, when_done);
    DB::CreateSnapshotTask snapshot_task;
    ASSERT_TRUE(snapshots_queue.pop(snapshot_task));

    auto create_future = std::async(
        std::launch::async,
        [task = std::move(snapshot_task)]() mutable
        {
            return task.create_snapshot(std::move(task.snapshot), /*execute_only_cleanup=*/false);
        });
    SCOPE_EXIT({ block_state->release(); });

    ASSERT_TRUE(block_state->waitUntilBlocked(5s));

    nuraft::snapshot s3(3, 0, std::make_shared<nuraft::cluster_config>());
    saveSingleObjectSnapshot(*state_machine, s3, buf_idx_3);
    nuraft::snapshot s5(5, 0, std::make_shared<nuraft::cluster_config>());
    saveSingleObjectSnapshot(*state_machine, s5, buf_idx_5);
    /// Saves stamp pending (3 then 5), not the mark; apply 5 so the mark reaches 5 and the
    /// blocked create at 3 adopts the mark's idx-5 pin via branch (a).
    EXPECT_EQ(state_machine->last_snapshot(), nullptr);
    EXPECT_TRUE(state_machine->apply_snapshot(s5));
    ASSERT_NE(state_machine->last_snapshot(), nullptr);
    ASSERT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 5);

    block_state->release();
    auto snapshot_file_info = create_future.get();
    ASSERT_NE(snapshot_file_info, nullptr);
    EXPECT_TRUE(callback_called);
    EXPECT_TRUE(callback_result);

    /// Phase-3 latest-covering adoption fires (not the same-index branch): the create's
    /// own idx-3 file is retired and removed and the idx-5 entry is returned.
    EXPECT_EQ(DB::getLogIdxFromSnapshotPath(snapshot_file_info->path), 5);
    EXPECT_EQ(state_machine->last_snapshot()->get_last_log_idx(), 5);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 3).size(), 1);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 3, /*include_tmp_markers=*/true).size(), 1);
}

TEST_P(CoordinationTest, PublishSnapshotFileReusesExistingAndRetiredLoserIsRemoved)
{
    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest rocks("./rocksdb");

    auto ctx = makeContextForSnapshotApply(use_lsmt_storage, "./snapshots", "./rocksdb");
    auto buf_a = makeSingleNodeSnapshotBuffer(ctx, 100, "/from_a", "a");
    auto buf_b = makeSingleNodeSnapshotBuffer(ctx, 100, "/from_b", "b");

    DB::KeeperSnapshotManager manager(3, ctx, true);

    auto first_file_info = manager.writeSnapshotBufferToFile(*buf_a, 100);
    EXPECT_EQ(manager.publishSnapshotFile(100, first_file_info), first_file_info);

    auto second_file_info = manager.writeSnapshotBufferToFile(*buf_b, 100);
    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 100).size(), 2);

    /// Publishing a second file for the same index returns the registered entry.
    EXPECT_EQ(manager.publishSnapshotFile(100, second_file_info), first_file_info);

    /// The loser is retired; dropping the last reference unlinks it.
    manager.retireUnpublishedSnapshotFile(second_file_info);
    second_file_info.reset();

    EXPECT_EQ(snapshotFilesForIdx("./snapshots", 100).size(), 1);
    EXPECT_EQ(manager.totalSnapshots(), 1);

    auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /* initialize_system_nodes */ false);
    auto restored = manager.deserializeSnapshotFromBuffer(manager.deserializeSnapshotBufferFromDisk(100), *restored_storage);
    EXPECT_TRUE(restored_storage->nodes_storage->getCommittedNodeSimple("/from_a", /*out_stats=*/nullptr, /*out_data=*/nullptr));
    EXPECT_FALSE(restored_storage->nodes_storage->getCommittedNodeSimple("/from_b", /*out_stats=*/nullptr, /*out_data=*/nullptr));
}

TEST_P(CoordinationTest, MovePublicationRejectionBranches)
{
    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest rocks("./rocksdb");
    ChangelogDirTest snapshots_other("./snapshots_other");

    auto ctx = makeContextForSnapshotApply(use_lsmt_storage, "./snapshots", "./rocksdb");
    auto buf = makeSingleNodeSnapshotBuffer(ctx, 10, "/move_me", "data");

    DB::KeeperSnapshotManager manager(3, ctx, true);
    manager.serializeSnapshotBufferToDisk(*buf, 10);

    DB::SnapshotMoveCandidate candidate;
    {
        auto pin = manager.getSnapshotPin(10);
        ASSERT_NE(pin, nullptr);
        candidate = DB::SnapshotMoveCandidate{
            .log_idx = 10,
            .file_info = pin,
            .source_disk = pin->disk,
            .source_path = pin->path,
            .target_disk = pin->disk,
            .target_path = pin->path};
    } /// pin released -> use_count == 2 (map + candidate)

    /// (a) Valid baseline.
    EXPECT_TRUE(manager.publishMovedSnapshotIfValid(candidate));

    /// (b) Pinned: a deliberate extra reference during the call rejects the move.
    {
        auto extra_pin = candidate.file_info;
        EXPECT_FALSE(manager.publishMovedSnapshotIfValid(candidate));
    }

    /// (c) Retired entries are rejected.
    candidate.file_info->retired_for_removal.store(true, std::memory_order_release);
    EXPECT_FALSE(manager.publishMovedSnapshotIfValid(candidate));
    candidate.file_info->retired_for_removal.store(false, std::memory_order_release);

    /// (d2) Source metadata changed since the candidate was built; mutate in place to
    /// keep use_count at 2.
    {
        const auto original_source_path = candidate.source_path;
        candidate.source_path += "_changed";
        EXPECT_FALSE(manager.publishMovedSnapshotIfValid(candidate));
        candidate.source_path = original_source_path;
    }

    /// (e) Target disk role changed; mutate in place to keep use_count at 2.
    auto other_disk = std::make_shared<DB::DiskLocal>("OtherDisk", "./snapshots_other");
    auto original_target_disk = candidate.target_disk;
    candidate.target_disk = other_disk;
    EXPECT_FALSE(manager.publishMovedSnapshotIfValid(candidate));
    candidate.target_disk = original_target_disk;

    /// After every rejection the registered entry is untouched and readable.
    EXPECT_EQ(candidate.file_info->disk, candidate.source_disk);
    EXPECT_EQ(candidate.file_info->path, candidate.source_path);
    {
        auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /* initialize_system_nodes */ false);
        auto restored = manager.deserializeSnapshotFromBuffer(manager.deserializeSnapshotBufferFromDisk(10), *restored_storage);
        EXPECT_TRUE(restored_storage->nodes_storage->getCommittedNodeSimple("/move_me", /*out_stats=*/nullptr, /*out_data=*/nullptr));
    }

    /// (d) Metadata replaced: remove + republish a fresh file for the same index;
    /// the candidate still holds the old pointer.
    manager.removeSnapshot(10);
    manager.serializeSnapshotBufferToDisk(*buf, 10);
    EXPECT_FALSE(manager.publishMovedSnapshotIfValid(candidate));

    /// (d variant) Metadata absent.
    manager.removeSnapshot(10);
    EXPECT_FALSE(manager.publishMovedSnapshotIfValid(candidate));
}

namespace
{

/// Fails the first `getFileSize` of a snapshot, which is the size check of a copied move destination.
class SnapshotSizeCheckFailureDisk final : public DB::DiskLocal
{
public:
    using DB::DiskLocal::DiskLocal;

    size_t getFileSize(const String & path) const override
    {
        if (path.starts_with("snapshot_") && !failed.exchange(true))
            throw std::runtime_error("Injected snapshot size check failure");
        return DB::DiskLocal::getFileSize(path);
    }

    mutable std::atomic<bool> failed{false};
};

/// Fails the first `getFileSize` of a snapshot, and then every removal of a snapshot while `fail_removal` is set:
/// the cleanup of the destination of the failed move fails as well, as it does while the disk is unavailable.
class SnapshotSizeCheckAndRemovalFailureDisk final : public DB::DiskLocal
{
public:
    using DB::DiskLocal::DiskLocal;

    size_t getFileSize(const String & path) const override
    {
        if (path.starts_with("snapshot_") && !failed.exchange(true))
            throw std::runtime_error("Injected snapshot size check failure");
        return DB::DiskLocal::getFileSize(path);
    }

    void removeFileIfExists(const String & path) override
    {
        if (path.starts_with("snapshot_") && fail_removal.load())
            throw std::runtime_error("Injected snapshot removal failure");
        DB::DiskLocal::removeFileIfExists(path);
    }

    mutable std::atomic<bool> failed{false};
    std::atomic<bool> fail_removal{true};
};

/// Fails to remove snapshot files while `fail_removal` is set.
class SnapshotRemovalFailureDisk final : public DB::DiskLocal
{
public:
    using DB::DiskLocal::DiskLocal;

    void removeFileIfExists(const String & path) override
    {
        if (path.starts_with("snapshot_") && fail_removal.load())
            throw std::runtime_error("Injected snapshot removal failure");
        DB::DiskLocal::removeFileIfExists(path);
    }

    std::atomic<bool> fail_removal{false};
};

/// Records how many move destinations the manager owns at the first write to the disk.
class SnapshotMoveOwnershipObservingDisk final : public DB::DiskLocal
{
public:
    using DB::DiskLocal::DiskLocal;

    std::unique_ptr<DB::WriteBufferFromFileBase> writeFile(
        const String & path, size_t buf_size, DB::WriteMode mode, const DB::WriteSettings & settings) override
    {
        if (!owned_targets_at_first_write)
            owned_targets_at_first_write = manager->getPendingMoveTargetCleanupsCount();
        return DB::DiskLocal::writeFile(path, buf_size, mode, settings);
    }

    const DB::KeeperSnapshotManager * manager = nullptr;
    std::optional<size_t> owned_targets_at_first_write;
};

}

TEST_P(CoordinationTest, MoveSnapshotCandidateRemovesTargetAfterDestinationValidationFailure)
{
    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest rocks("./rocksdb");
    ChangelogDirTest move_target("./snapshots_move_target");

    auto ctx = makeContextForSnapshotApply(use_lsmt_storage, "./snapshots", "./rocksdb");
    auto buf = makeSingleNodeSnapshotBuffer(ctx, 10, "/move_me", "data");

    DB::KeeperSnapshotManager manager(3, ctx, true);
    manager.serializeSnapshotBufferToDisk(*buf, 10);

    auto target_disk = std::make_shared<SnapshotSizeCheckFailureDisk>("MoveTargetDisk", "./snapshots_move_target");

    DB::SnapshotMoveCandidate candidate;
    {
        auto pin = manager.getSnapshotPin(10);
        ASSERT_NE(pin, nullptr);
        candidate = DB::SnapshotMoveCandidate{
            .log_idx = 10,
            .file_info = pin,
            .source_disk = pin->disk,
            .source_path = pin->path,
            .target_disk = target_disk,
            .target_path = pin->path};
    }

    const auto publish = [](const DB::SnapshotMoveCandidate & c)
    {
        c.file_info->disk = c.target_disk;
        c.file_info->path = c.target_path;
        return true;
    };

    /// The copy succeeds, and the validation of the destination fails. The metadata still points to
    /// the source, so retention would never remove the destination and its marker: the move must.
    EXPECT_FALSE(manager.moveSnapshotCandidate(candidate, publish));
    EXPECT_TRUE(target_disk->failed.load());
    EXPECT_EQ(candidate.file_info->disk, candidate.source_disk);
    EXPECT_TRUE(fs::exists("./snapshots/" + candidate.source_path));
    EXPECT_FALSE(fs::exists("./snapshots_move_target/" + candidate.target_path));
    EXPECT_FALSE(fs::exists("./snapshots_move_target/tmp_" + candidate.target_path));

    /// The next attempt moves the snapshot.
    EXPECT_TRUE(manager.moveSnapshotCandidate(candidate, publish));
    EXPECT_FALSE(fs::exists("./snapshots/" + candidate.source_path));
    EXPECT_TRUE(fs::exists("./snapshots_move_target/" + candidate.target_path));
    EXPECT_FALSE(fs::exists("./snapshots_move_target/tmp_" + candidate.target_path));
}

TEST_P(CoordinationTest, FailedMoveTargetCleanupIsRetriedAfterSnapshotRetirement)
{
    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest rocks("./rocksdb");
    ChangelogDirTest move_target("./snapshots_move_target");

    auto ctx = makeContextForSnapshotApply(use_lsmt_storage, "./snapshots", "./rocksdb");

    DB::KeeperSnapshotManager manager(3, ctx, true);
    for (const uint64_t log_idx : {80, 90})
    {
        auto buf = makeSingleNodeSnapshotBuffer(ctx, log_idx, "/move_me", "data");
        manager.serializeSnapshotBufferToDisk(*buf, log_idx);
    }

    auto target_disk = std::make_shared<SnapshotSizeCheckAndRemovalFailureDisk>("MoveTargetDisk", "./snapshots_move_target");

    DB::SnapshotMoveCandidate candidate;
    {
        auto pin = manager.getSnapshotPin(80);
        ASSERT_NE(pin, nullptr);
        candidate = DB::SnapshotMoveCandidate{
            .log_idx = 80,
            .file_info = pin,
            .source_disk = pin->disk,
            .source_path = pin->path,
            .target_disk = target_disk,
            .target_path = pin->path};
    }

    size_t publications = 0;
    const auto publish = [&](const DB::SnapshotMoveCandidate & c)
    {
        ++publications;
        c.file_info->disk = c.target_disk;
        c.file_info->path = c.target_path;
        return true;
    };

    const auto target_file = "./snapshots_move_target/" + candidate.target_path;
    const auto source_file = "./snapshots/" + candidate.source_path;

    /// The copy succeeds, the validation of the destination fails, and so does the removal of the destination.
    /// The metadata still points to the source, so the manager must keep the ownership of the destination.
    EXPECT_FALSE(manager.moveSnapshotCandidate(candidate, publish));
    EXPECT_TRUE(target_disk->failed.load());
    EXPECT_EQ(publications, 0);
    EXPECT_TRUE(fs::exists(source_file));
    EXPECT_TRUE(fs::exists(target_file));
    EXPECT_EQ(manager.getPendingMoveTargetCleanupsCount(), 1);

    /// While the leftover destination cannot be removed, a new move to the same path does not start:
    /// otherwise a later retry of the removal could unlink a published snapshot.
    EXPECT_FALSE(manager.moveSnapshotCandidate(candidate, publish));
    EXPECT_EQ(publications, 0);
    EXPECT_TRUE(fs::exists(source_file));
    EXPECT_TRUE(fs::exists(target_file));
    EXPECT_EQ(manager.getPendingMoveTargetCleanupsCount(), 1);

    /// Retention retires the snapshot. Its registered source is removed, the destination is still not removable.
    candidate.file_info.reset();
    manager.removeSnapshot(80);
    EXPECT_FALSE(fs::exists(source_file));
    EXPECT_TRUE(fs::exists(target_file));
    manager.runMaintenanceInline(0);
    EXPECT_TRUE(fs::exists(target_file));
    EXPECT_EQ(manager.getPendingMoveTargetCleanupsCount(), 1);

    /// The disk is back: the next maintenance pass removes the destination and its marker,
    /// although no snapshot metadata refers to them anymore.
    target_disk->fail_removal.store(false);
    manager.runMaintenanceInline(0);
    EXPECT_FALSE(fs::exists(target_file));
    EXPECT_FALSE(fs::exists("./snapshots_move_target/tmp_" + candidate.target_path));
    EXPECT_EQ(manager.getPendingMoveTargetCleanupsCount(), 0);
    EXPECT_TRUE(fs::is_empty("./snapshots_move_target"));
}

TEST_P(CoordinationTest, SourceLeftByPublishedMoveIsRemovedAfterSnapshotRetirement)
{
    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest rocks("./rocksdb");
    ChangelogDirTest move_target("./snapshots_move_target");

    auto settings = std::make_shared<DB::CoordinationSettings>();
    (*settings)[DB::CoordinationSetting::compress_snapshots_with_zstd_format] = true;
    (*settings)[DB::CoordinationSetting::disk_move_retries_during_init] = 1;
    (*settings)[DB::CoordinationSetting::disk_move_retries_wait_ms] = 0;
    auto ctx = makeKeeperContext(settings);
    ctx->setDigestEnabled(true);
    auto source_disk = std::make_shared<SnapshotRemovalFailureDisk>("SnapshotDisk", "./snapshots");
    ctx->setSnapshotDisk(source_disk);
    ctx->setLogDisk(std::make_shared<DB::DiskLocal>("LogDisk", "./rocksdb"));

    DB::KeeperSnapshotManager manager(3, ctx, true);
    for (const uint64_t log_idx : {80, 90})
    {
        auto buf = makeSingleNodeSnapshotBuffer(ctx, log_idx, "/move_me", "data");
        manager.serializeSnapshotBufferToDisk(*buf, log_idx);
    }

    auto target_disk = std::make_shared<DB::DiskLocal>("MoveTargetDisk", "./snapshots_move_target");

    DB::SnapshotMoveCandidate candidate;
    {
        auto pin = manager.getSnapshotPin(80);
        ASSERT_NE(pin, nullptr);
        candidate = DB::SnapshotMoveCandidate{
            .log_idx = 80,
            .file_info = pin,
            .source_disk = pin->disk,
            .source_path = pin->path,
            .target_disk = target_disk,
            .target_path = pin->path};
    }

    const auto publish = [](const DB::SnapshotMoveCandidate & c)
    {
        c.file_info->disk = c.target_disk;
        c.file_info->path = c.target_path;
        return true;
    };

    const auto target_file = "./snapshots_move_target/" + candidate.target_path;
    const auto source_file = "./snapshots/" + candidate.source_path;

    /// The destination is published, and the removal of the source fails. No snapshot metadata
    /// points to the source anymore, so the manager must keep the ownership of it.
    source_disk->fail_removal.store(true);
    EXPECT_TRUE(manager.moveSnapshotCandidate(candidate, publish));
    EXPECT_EQ(candidate.file_info->disk, target_disk);
    EXPECT_TRUE(fs::exists(source_file));
    EXPECT_TRUE(fs::exists(target_file));
    EXPECT_EQ(manager.getPendingMoveTargetCleanupsCount(), 1);

    /// Retention retires the snapshot: it removes the registered destination, the source is still not removable.
    candidate.file_info.reset();
    manager.removeSnapshot(80);
    EXPECT_FALSE(fs::exists(target_file));
    EXPECT_TRUE(fs::exists(source_file));
    manager.runMaintenanceInline(0);
    EXPECT_TRUE(fs::exists(source_file));
    EXPECT_EQ(manager.getPendingMoveTargetCleanupsCount(), 1);

    /// The disk is back: the next maintenance pass removes the source.
    source_disk->fail_removal.store(false);
    manager.runMaintenanceInline(0);
    EXPECT_FALSE(fs::exists(source_file));
    EXPECT_EQ(manager.getPendingMoveTargetCleanupsCount(), 0);
    EXPECT_TRUE(fs::is_empty("./snapshots_move_target"));
}

TEST_P(CoordinationTest, MoveSnapshotCandidateOwnsTargetBeforeWritingIt)
{
    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest rocks("./rocksdb");
    ChangelogDirTest move_target("./snapshots_move_target");

    auto ctx = makeContextForSnapshotApply(use_lsmt_storage, "./snapshots", "./rocksdb");

    DB::KeeperSnapshotManager manager(3, ctx, true);
    auto buf = makeSingleNodeSnapshotBuffer(ctx, 10, "/move_me", "data");
    manager.serializeSnapshotBufferToDisk(*buf, 10);

    auto target_disk = std::make_shared<SnapshotMoveOwnershipObservingDisk>("MoveTargetDisk", "./snapshots_move_target");
    target_disk->manager = &manager;

    DB::SnapshotMoveCandidate candidate;
    {
        auto pin = manager.getSnapshotPin(10);
        ASSERT_NE(pin, nullptr);
        candidate = DB::SnapshotMoveCandidate{
            .log_idx = 10,
            .file_info = pin,
            .source_disk = pin->disk,
            .source_path = pin->path,
            .target_disk = target_disk,
            .target_path = pin->path};
    }

    const auto publish = [&](const DB::SnapshotMoveCandidate & c)
    {
        c.file_info->disk = c.target_disk;
        c.file_info->path = c.target_path;
        return true;
    };

    /// The ownership of the destination is recorded before the move writes anything to the target disk:
    /// recording it afterwards could fail (e.g. on a memory limit) with the destination already created,
    /// and nothing would remove that destination after the snapshot is retired.
    EXPECT_EQ(manager.getPendingMoveTargetCleanupsCount(), 0);
    EXPECT_TRUE(manager.moveSnapshotCandidate(candidate, publish));
    ASSERT_TRUE(target_disk->owned_targets_at_first_write.has_value());
    EXPECT_EQ(*target_disk->owned_targets_at_first_write, 1);

    /// A published destination is not owned by the list anymore, so no removal retry can unlink it.
    EXPECT_EQ(manager.getPendingMoveTargetCleanupsCount(), 0);
    manager.runMaintenanceInline(0);
    EXPECT_TRUE(fs::exists("./snapshots_move_target/" + candidate.target_path));
    EXPECT_FALSE(fs::exists("./snapshots/" + candidate.source_path));
}

TEST_P(CoordinationTest, SnapshotReaderRejectsImpossibleMetadataSize)
{
    /// The size is passed to `nuraft::buffer::alloc`, which adds its header to it without an overflow check.
    DB::WriteBufferFromOwnString out;
    DB::writeBinary(static_cast<uint8_t>(DB::MAX_SUPPORTED_SNAPSHOT_VERSION), out);
    DB::writeVarUInt(std::numeric_limits<uint64_t>::max() - 1, out); /// The size of the snapshot metadata.
    out.finalize();

    DB::KeeperSnapshotReader reader(std::make_unique<DB::ReadBufferFromOwnString>(out.str()), this->keeper_context);
    try
    {
        reader.readMetadata();
        FAIL() << "the metadata size was accepted";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::CORRUPTED_DATA);
    }

    EXPECT_NO_THROW(DB::checkKeeperSerializedBufferSize(DB::MAX_KEEPER_SERIALIZED_BUFFER_SIZE, "a test buffer"));
    try
    {
        DB::checkKeeperSerializedBufferSize(DB::MAX_KEEPER_SERIALIZED_BUFFER_SIZE + 1, "a test buffer");
        FAIL() << "the buffer size was accepted";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::CORRUPTED_DATA);
    }
}

TEST_P(CoordinationTest, SnapshotReaderRejectsImpossibleNodeCount)
{
    /// The node count is used as a hash table capacity before any node is read. For a count like
    /// this one the capacity computation would shift by 64 bits.
    DB::WriteBufferFromOwnString out;
    DB::writeBinary(static_cast<size_t>(0), out); /// The size of the ACL map.
    DB::writeBinary((static_cast<size_t>(1) << 62) + 1, out); /// The node count.
    out.finalize();

    DB::KeeperSnapshotReader reader(std::make_unique<DB::ReadBufferFromOwnString>(out.str()), this->keeper_context);
    reader.current_version = DB::MAX_SUPPORTED_SNAPSHOT_VERSION;
    try
    {
        reader.readACLMapAndNodeCount();
        FAIL() << "the node count was accepted";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::CORRUPTED_DATA);
    }
}

TEST_P(CoordinationTest, SnapshotReaderRejectsImpossibleNodePathSize)
{
    /// The path size is used as the size of an allocation before the path is read.
    DB::WriteBufferFromOwnString out;
    DB::writeBinary(static_cast<size_t>(0), out); /// The size of the ACL map.
    DB::writeBinary(static_cast<size_t>(1), out); /// The node count.
    DB::writeVarUInt(static_cast<uint64_t>(1) << 40, out); /// The size of the path of the first node.
    out.finalize();

    DB::KeeperSnapshotReader reader(std::make_unique<DB::ReadBufferFromOwnString>(out.str()), this->keeper_context);
    reader.current_version = DB::MAX_SUPPORTED_SNAPSHOT_VERSION;
    reader.readACLMapAndNodeCount();
    auto streams = reader.createStreams(1);
    try
    {
        size_t path_size = 0;
        streams[0]->readNodePathSize(path_size);
        FAIL() << "the node path size was accepted";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::CORRUPTED_DATA);
    }
}

TEST_P(CoordinationTest, MoveSnapshotCandidateHonorsBoolPublishCallback)
{
    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest rocks("./rocksdb");
    ChangelogDirTest move_target("./snapshots_move_target");

    auto ctx = makeContextForSnapshotApply(use_lsmt_storage, "./snapshots", "./rocksdb");
    auto buf = makeSingleNodeSnapshotBuffer(ctx, 10, "/move_me", "data");

    DB::KeeperSnapshotManager manager(3, ctx, true);
    manager.serializeSnapshotBufferToDisk(*buf, 10);

    auto target_disk = std::make_shared<DB::DiskLocal>("MoveTargetDisk", "./snapshots_move_target");

    DB::SnapshotMoveCandidate candidate;
    {
        auto pin = manager.getSnapshotPin(10);
        ASSERT_NE(pin, nullptr);
        candidate = DB::SnapshotMoveCandidate{
            .log_idx = 10,
            .file_info = pin,
            .source_disk = pin->disk,
            .source_path = pin->path,
            .target_disk = target_disk,
            .target_path = pin->path};
    }

    /// Rejection: the copied target is cleaned up and the source is kept.
    EXPECT_FALSE(manager.moveSnapshotCandidate(candidate, [](const DB::SnapshotMoveCandidate &) { return false; }));
    EXPECT_TRUE(fs::exists("./snapshots/" + candidate.source_path));
    EXPECT_FALSE(fs::exists("./snapshots_move_target/" + candidate.target_path));
    EXPECT_FALSE(fs::exists("./snapshots_move_target/tmp_" + candidate.target_path));

    /// Acceptance: the callback performs the production metadata update before
    /// returning true; the source is removed afterwards.
    EXPECT_TRUE(manager.moveSnapshotCandidate(
        candidate,
        [](const DB::SnapshotMoveCandidate & c)
        {
            c.file_info->disk = c.target_disk;
            c.file_info->path = c.target_path;
            return true;
        }));
    EXPECT_FALSE(fs::exists("./snapshots/" + candidate.source_path));
    EXPECT_TRUE(fs::exists("./snapshots_move_target/" + candidate.target_path));

    /// The manager reads the moved snapshot from its new location.
    auto restored_storage = DB::KeeperStorage::create(500, "", this->keeper_context, /* initialize_system_nodes */ false);
    auto restored = manager.deserializeSnapshotFromBuffer(manager.deserializeSnapshotBufferFromDisk(10), *restored_storage);
    EXPECT_TRUE(restored_storage->nodes_storage->getCommittedNodeSimple("/move_me", /*out_stats=*/nullptr, /*out_data=*/nullptr));
}

TEST_P(CoordinationTest, PlacementMovePreservesRetainedCopyAtDestination)
{
    ChangelogDirTest snapshots("./snapshots");
    ChangelogDirTest latest("./snapshots_latest");
    ChangelogDirTest rocks("./rocksdb");

    auto ctx = makeContextForSnapshotApply(use_lsmt_storage, "./snapshots", "./rocksdb");
    DB::DiskPtr latest_disk = std::make_shared<DB::DiskLocal>("LatestSnapshotDisk", "./snapshots_latest");
    ctx->setLatestSnapshotDisk(latest_disk);
    auto buf_80 = makeSingleNodeSnapshotBuffer(ctx, 80, "/kept80", "from_80");
    auto buf_90 = makeSingleNodeSnapshotBuffer(ctx, 90, "/kept90", "from_90");

    /// The regular disk has the only readable copy of snapshot 80, and the latest disk has an incomplete
    /// copy with the same name. Startup registers the latest-disk copy and retains the regular one.
    constexpr auto path_80 = "snapshot_80_aaaaaaaa.bin.zstd";
    auto regular_disk = ctx->getSnapshotDisk();
    writeSnapshotBufferToFile(regular_disk, path_80, buf_80);
    {
        auto out = latest_disk->writeFile(path_80);
        const std::string garbage = "incomplete copy";
        out->write(garbage.data(), garbage.size());
        out->finalize();
    }
    writeSnapshotBufferToFile(latest_disk, "snapshot_90_bbbbbbbb.bin.zstd", buf_90);
    const auto regular_digest_80 = DB::computeKeeperFileDigest(regular_disk, path_80);

    DB::KeeperSnapshotManager manager(3, ctx, true);
    EXPECT_EQ(manager.totalSnapshots(), 2);
    EXPECT_EQ(manager.getSnapshotPin(80)->disk, latest_disk);

    /// Maintenance must not move the non-latest snapshot onto the path of its retained copy.
    manager.runMaintenanceInline(0);
    EXPECT_EQ(manager.getSnapshotPin(80)->disk, latest_disk);
    EXPECT_TRUE(latest_disk->existsFile(path_80));
    ASSERT_TRUE(regular_disk->existsFile(path_80));
    EXPECT_EQ(DB::computeKeeperFileDigest(regular_disk, path_80), regular_digest_80);

    /// Retiring the index removes both copies.
    manager.removeSnapshot(80);
    EXPECT_FALSE(regular_disk->existsFile(path_80));
    EXPECT_FALSE(latest_disk->existsFile(path_80));
    EXPECT_EQ(manager.totalSnapshots(), 1);
}

TEST(KeeperSnapshotFileNameTest, CanonicalSnapshotS3Name)
{
    EXPECT_EQ(DB::getCanonicalSnapshotS3Name("snapshot_100_ab12cd34.bin.zstd"), "snapshot_100.bin.zstd");
    EXPECT_EQ(DB::getCanonicalSnapshotS3Name("snapshot_100_ab12cd34.bin"), "snapshot_100.bin");
    EXPECT_EQ(
        DB::getCanonicalSnapshotS3Name("snapshot_100_11111111-2222-4333-8444-555555555555.bin.zstd"), "snapshot_100.bin.zstd");
    EXPECT_EQ(DB::getCanonicalSnapshotS3Name("snapshot_100.bin.zstd"), "snapshot_100.bin.zstd");
    EXPECT_EQ(DB::getCanonicalSnapshotS3Name("snapshot_100.bin"), "snapshot_100.bin");
    EXPECT_EQ(DB::getCanonicalSnapshotS3Name("/var/lib/x/snapshot_5_deadbeef.bin.zstd"), "snapshot_5.bin.zstd");
}

#endif
