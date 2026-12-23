#include <gtest/gtest.h>

#include <Disks/DiskLocal.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PersistentRemovalQueue.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteBufferFromFileDecorator.h>
#include <Common/Exception.h>
#include <Common/getRandomASCIIString.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <functional>
#include <mutex>
#include <thread>
#include <utility>

namespace fs = std::filesystem;

namespace DB::ErrorCodes
{
    extern const int CANNOT_WRITE_TO_FILE_DESCRIPTOR;
    extern const int CANNOT_FSYNC;
}

namespace
{

/// Counts syncs. Once armed, blocks the next sync until a file grows by `grow_by` bytes (30 s at most).
class SyncHook
{
public:
    void arm(std::string path, size_t grow_by, bool fail = false, std::function<void()> on_block = {})
    {
        std::lock_guard guard(mutex);
        armed = true;
        blocked = false;
        reached_target = false;
        syncs = 0;
        watched_path = std::move(path);
        watched_growth = grow_by;
        fail_blocked_sync = fail;
        on_blocked = std::move(on_block);
    }

    bool waitUntilBlocked()
    {
        std::unique_lock lock(mutex);
        return blocked_cv.wait_for(lock, std::chrono::seconds(30), [this] { return blocked; });
    }

    bool reachedTarget()
    {
        std::lock_guard guard(mutex);
        return reached_target;
    }

    size_t syncCount()
    {
        std::lock_guard guard(mutex);
        return syncs;
    }

    void onSync()
    {
        std::string path;
        size_t grow_by = 0;
        bool fail = false;
        std::function<void()> on_block;
        {
            std::lock_guard guard(mutex);
            ++syncs;
            if (!std::exchange(armed, false))
                return;
            path = watched_path;
            grow_by = watched_growth;
            fail = fail_blocked_sync;
            on_block = std::move(on_blocked);
        }

        if (on_block)
            on_block();

        const size_t target = fs::file_size(path) + grow_by;
        {
            std::lock_guard guard(mutex);
            blocked = true;
        }
        blocked_cv.notify_all();

        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        while (fs::file_size(path) < target && std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));

        const bool reached = fs::file_size(path) >= target;
        {
            std::lock_guard guard(mutex);
            reached_target = reached;
        }

        if (fail)
            throw DB::Exception(DB::ErrorCodes::CANNOT_FSYNC, "Injected sync failure");
    }

private:
    std::mutex mutex;
    std::condition_variable blocked_cv;
    bool armed = false;
    bool blocked = false;
    bool reached_target = false;
    size_t syncs = 0;
    std::string watched_path;
    size_t watched_growth = 0;
    bool fail_blocked_sync = false;
    std::function<void()> on_blocked;
};

class SyncHookedWriteBuffer : public DB::WriteBufferFromFileDecorator
{
public:
    SyncHookedWriteBuffer(std::unique_ptr<DB::WriteBuffer> impl_, SyncHook & hook_)
        : WriteBufferFromFileDecorator(std::move(impl_))
        , hook(hook_)
    {
    }

    void sync() override
    {
        hook.onSync();
        WriteBufferFromFileDecorator::sync();
    }

private:
    SyncHook & hook;
};

class FailingDisk : public DB::DiskLocal
{
public:
    using DiskLocal::DiskLocal;

    bool fail_next_write = false;
    SyncHook sync_hook;
    std::atomic<size_t> rewrites = 0;

    std::unique_ptr<DB::WriteBufferFromFileBase> writeFile(
        const String & path, size_t buf_size, DB::WriteMode mode, const DB::WriteSettings & settings) override
    {
        auto buf = DiskLocal::writeFile(path, buf_size, mode, settings);
        if (std::exchange(fail_next_write, false))
            throw DB::Exception(DB::ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR, "Injected write failure");

        if (mode == DB::WriteMode::Rewrite)
        {
            ++rewrites;
            return buf;
        }

        return std::make_unique<SyncHookedWriteBuffer>(std::move(buf), sync_hook);
    }
};

class PersistentRemovalQueueTest : public testing::Test
{
public:
    void SetUp() override
    {
        path = "./test-removal-queue-dir." + DB::getRandomASCIIString(6);
        fs::create_directories(path);
        disk = std::make_shared<FailingDisk>("test-removal-queue", path);
    }

    void TearDown() override { fs::remove_all(path); }

    [[nodiscard]] std::unique_ptr<DB::PersistentRemovalQueue> open(size_t compaction_threshold = 1000) const
    {
        auto queue = std::make_unique<DB::PersistentRemovalQueue>(disk, ".metadata", compaction_threshold);
        queue->load();
        return queue;
    }

    [[nodiscard]] std::string logPath() const { return fs::path(path) / ".metadata" / "blobs_to_remove.log"; }

    std::string path;
    std::shared_ptr<FailingDisk> disk;
};

DB::StoredObjects blobs(const std::vector<std::string> & keys)
{
    DB::StoredObjects result;
    for (const auto & key : keys)
        result.emplace_back(key, "file_" + key, 100);
    return result;
}

std::vector<std::string> keys(const DB::IRemovalQueue & queue)
{
    std::vector<std::string> result;
    for (const auto & blob : queue.takeFirst(0))
        result.push_back(blob.remote_path);
    return result;
}

using Keys = std::vector<std::string>;

/// The size of the log entry of a blob that `blobs` makes from a 4-character key.
size_t entrySize(const DB::DiskPtr & disk)
{
    DB::PersistentRemovalQueue probe(disk, ".probe", /*compaction_threshold=*/1000);
    probe.load();
    const auto probe_log = fs::path(disk->getPath()) / ".probe" / "blobs_to_remove.log";

    probe.submitForRemoval(blobs({"key0"}));
    const auto size = fs::file_size(probe_log);
    probe.submitForRemoval(blobs({"key1"}));
    return fs::file_size(probe_log) - size;
}

}

TEST_F(PersistentRemovalQueueTest, RestoredAfterRestart)
{
    {
        auto queue = open();
        queue->submitForRemoval(blobs({"key1", "key2", "key3"}));
        EXPECT_EQ(queue->markAsRemoved(blobs({"key1"})), 1);
    }

    auto queue = open();
    EXPECT_EQ(keys(*queue), (Keys{"key2", "key3"}));

    const auto restored = queue->takeFirst(0);
    EXPECT_EQ(restored[0].local_path, "file_key2");
    EXPECT_EQ(restored[0].bytes_size, 100);
}

TEST_F(PersistentRemovalQueueTest, CompactionKeepsOnlyPendingBlobs)
{
    {
        auto queue = open(/*compaction_threshold=*/2);
        queue->submitForRemoval(blobs({"key1", "key2", "key3", "key4"}));
        queue->markAsRemoved(blobs({"key1", "key2"}));
    }

    {
        auto queue = open(/*compaction_threshold=*/2);
        EXPECT_EQ(keys(*queue), (Keys{"key3", "key4"}));
        queue->markAsRemoved(blobs({"key3"}));
    }

    auto queue = open(/*compaction_threshold=*/2);
    EXPECT_EQ(keys(*queue), (Keys{"key4"}));
}

TEST_F(PersistentRemovalQueueTest, TornLastEntryIsDropped)
{
    open()->submitForRemoval(blobs({"key1", "key2"}));

    {
        std::ofstream file(logPath(), std::ios::binary | std::ios::app);
        file.put(0);
        file.put(10);
    }

    {
        auto queue = open();
        EXPECT_EQ(keys(*queue), (Keys{"key1", "key2"}));
        queue->submitForRemoval(blobs({"key3"}));
    }

    auto queue = open();
    EXPECT_EQ(keys(*queue), (Keys{"key1", "key2", "key3"}));
}

TEST_F(PersistentRemovalQueueTest, LogIsRepairedAfterFailedAppend)
{
    {
        auto queue = open();
        disk->fail_next_write = true;
        queue->submitForRemoval(blobs({"key1"}));
        EXPECT_TRUE(fs::exists(logPath()));
        EXPECT_EQ(fs::file_size(logPath()), 0);

        queue->submitForRemoval(blobs({"key2"}));
    }

    auto queue = open();
    EXPECT_EQ(keys(*queue), (Keys{"key1", "key2"}));
}

TEST_F(PersistentRemovalQueueTest, ConcurrentEntriesShareOneSync)
{
    const size_t entry_size = entrySize(disk);
    auto queue = open();

    /// The first sync waits until two more entries are written.
    Keys keys_during_sync{"not recorded"};
    disk->sync_hook.arm(logPath(), 2 * entry_size, /*fail=*/false, [&] { keys_during_sync = keys(*queue); });

    std::thread first([&] { queue->submitForRemoval(blobs({"keyA"})); });
    EXPECT_TRUE(disk->sync_hook.waitUntilBlocked());
    std::thread second([&] { queue->submitForRemoval(blobs({"keyB"})); });
    std::thread third([&] { queue->submitForRemoval(blobs({"keyC"})); });
    first.join();
    second.join();
    third.join();

    EXPECT_TRUE(disk->sync_hook.reachedTarget());
    EXPECT_EQ(keys_during_sync, Keys{});
    EXPECT_EQ(disk->sync_hook.syncCount(), 2);

    const auto in_memory = keys(*queue);
    EXPECT_EQ(in_memory.size(), 3);
    EXPECT_EQ(keys(*open()), in_memory);
}

TEST_F(PersistentRemovalQueueTest, CompactionKeepsEntriesWrittenDuringASync)
{
    const size_t entry_size = entrySize(disk);
    auto queue = open(/*compaction_threshold=*/1);
    queue->submitForRemoval(blobs({"key0"}));

    /// The sync of the REMOVED entry waits until the ADD entry is written, then the compaction runs.
    disk->sync_hook.arm(logPath(), entry_size);
    std::thread remover([&] { EXPECT_EQ(queue->markAsRemoved(blobs({"key0"})), 1); });
    EXPECT_TRUE(disk->sync_hook.waitUntilBlocked());
    std::thread submitter([&] { queue->submitForRemoval(blobs({"key1"})); });
    remover.join();
    submitter.join();

    EXPECT_TRUE(disk->sync_hook.reachedTarget());
    EXPECT_EQ(keys(*queue), (Keys{"key1"}));
    EXPECT_EQ(keys(*open()), (Keys{"key1"}));
}

TEST_F(PersistentRemovalQueueTest, DuplicateEntriesKeepTheLogOrder)
{
    const size_t entry_size = entrySize(disk);
    auto queue = open();
    queue->submitForRemoval(blobs({"key1"}));

    /// The log reads ADD, ADD, REMOVED for one blob.
    disk->sync_hook.arm(logPath(), entry_size);
    std::thread submitter([&] { queue->submitForRemoval(blobs({"key1"})); });
    EXPECT_TRUE(disk->sync_hook.waitUntilBlocked());
    std::thread remover([&] { EXPECT_EQ(queue->markAsRemoved(blobs({"key1"})), 1); });
    submitter.join();
    remover.join();

    EXPECT_TRUE(disk->sync_hook.reachedTarget());
    EXPECT_EQ(keys(*queue), Keys{});
    EXPECT_EQ(keys(*open()), Keys{});
}

TEST_F(PersistentRemovalQueueTest, FailedSyncIsRepairedBeforePendingEntriesAreAcknowledged)
{
    const size_t entry_size = entrySize(disk);
    auto queue = open();

    /// The first sync fails after the second entry is written.
    disk->sync_hook.arm(logPath(), entry_size, /*fail=*/true);
    const size_t rewrites_before = disk->rewrites;
    std::thread first([&] { queue->submitForRemoval(blobs({"keyA"})); });
    EXPECT_TRUE(disk->sync_hook.waitUntilBlocked());
    std::thread second([&] { queue->submitForRemoval(blobs({"keyB"})); });
    first.join();
    second.join();

    EXPECT_TRUE(disk->sync_hook.reachedTarget());
    EXPECT_EQ(disk->rewrites - rewrites_before, 1);
    EXPECT_EQ(keys(*queue), (Keys{"keyA", "keyB"}));
    EXPECT_EQ(keys(*open()), (Keys{"keyA", "keyB"}));
}
