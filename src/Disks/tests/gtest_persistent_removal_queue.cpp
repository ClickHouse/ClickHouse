#include <gtest/gtest.h>

#include <Disks/DiskLocal.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PersistentRemovalQueue.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteBufferFromFileDecorator.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/getRandomASCIIString.h>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <latch>
#include <thread>
#include <utility>

namespace fs = std::filesystem;

namespace ProfileEvents
{
    extern const Event PersistentRemovalQueueFollowerRequests;
}

namespace DB::ErrorCodes
{
    extern const int CANNOT_WRITE_TO_FILE_DESCRIPTOR;
    extern const int CANNOT_FSYNC;
}

namespace
{

class CountingWriteBuffer : public DB::WriteBufferFromFileDecorator
{
public:
    CountingWriteBuffer(std::unique_ptr<DB::WriteBuffer> impl_, size_t & syncs_, const std::function<void(size_t)> & on_sync_)
        : WriteBufferFromFileDecorator(std::move(impl_)), syncs(syncs_), on_sync(on_sync_)
    {
    }

    void sync() override
    {
        ++syncs;
        if (on_sync)
            on_sync(syncs);
        WriteBufferFromFileDecorator::sync();
    }

private:
    size_t & syncs;
    const std::function<void(size_t)> & on_sync;
};

class FailingDisk : public DB::DiskLocal
{
public:
    using DiskLocal::DiskLocal;

    bool fail_next_write = false;
    size_t syncs = 0;
    std::function<void(size_t)> on_sync;

    std::unique_ptr<DB::WriteBufferFromFileBase> writeFile(
        const String & path, size_t buf_size, DB::WriteMode mode, const DB::WriteSettings & settings) override
    {
        auto buf = DiskLocal::writeFile(path, buf_size, mode, settings);
        if (std::exchange(fail_next_write, false))
            throw DB::Exception(DB::ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR, "Injected write failure");
        return std::make_unique<CountingWriteBuffer>(std::move(buf), syncs, on_sync);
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

}

TEST_F(PersistentRemovalQueueTest, RestoredAfterRestart)
{
    {
        auto queue = open();
        queue->submitForRemoval(blobs({"key1", "key2", "key3"}));
        EXPECT_EQ(disk->syncs, 1);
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

TEST_F(PersistentRemovalQueueTest, ConcurrentRequestsShareSync)
{
    auto queue = open();
    auto followers = [] { return ProfileEvents::global_counters[ProfileEvents::PersistentRemovalQueueFollowerRequests]; };
    disk->on_sync = [followers, before = followers()](size_t sync)
    {
        if (sync != 1)
            return;

        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (followers() == before && std::chrono::steady_clock::now() < deadline)
            std::this_thread::yield();
    };

    std::latch start{3};
    auto submit = [&](const char * key)
    {
        start.arrive_and_wait();
        queue->submitForRemoval(blobs({key, "shared"}));
    };

    auto first = std::async(std::launch::async, submit, "a");
    auto second = std::async(std::launch::async, submit, "b");
    submit("c");
    first.get();
    second.get();

    EXPECT_GT(disk->syncs, 0u);
    EXPECT_LT(disk->syncs, 3u);
    auto queued = keys(*queue);
    EXPECT_EQ(keys(*open()), queued);
    std::ranges::sort(queued);
    EXPECT_EQ(queued, (Keys{"a", "b", "c", "shared"}));
}

TEST_F(PersistentRemovalQueueTest, FailedSyncIsRepairedBeforeNextAppend)
{
    auto queue = open();
    disk->on_sync = [](size_t sync)
    {
        if (sync == 1)
            throw DB::Exception(DB::ErrorCodes::CANNOT_FSYNC, "Injected sync failure");
    };
    queue->submitForRemoval(blobs({"a"}));
    EXPECT_EQ(keys(*queue), (Keys{"a"}));

    fs::resize_file(logPath(), 0);
    queue->submitForRemoval(blobs({"b"}));
    EXPECT_EQ(keys(*open()), (Keys{"a", "b"}));
}
