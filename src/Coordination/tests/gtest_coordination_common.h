#pragma once

#include "config.h"
#include <base/clickhouseGetEnv.h>

#if USE_NURAFT

#include <atomic>
#include <filesystem>

#include <Coordination/ACLMap.h>
#include <Coordination/CoordinationSettings.h>
#include <Coordination/KeeperContext.h>
#include <Coordination/KeeperStorage.h>
#include <Coordination/KeeperStorageImpl.h>
#include <Coordination/KeeperMemNodesStorage.h>
#include <Coordination/KeeperStorage_fwd.h>
#include <Coordination/KeeperCommon.h>
#include <Coordination/KeeperLogStore.h>

#include <Common/ZooKeeper/ZooKeeperCommon.h>

#include <Disks/DiskLocal.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>

#include <IO/ReadBufferFromFileDecorator.h>

#include <Poco/Logger.h>
#include <Poco/ConsoleChannel.h>

#include <libnuraft/log_entry.hxx>

#include <gtest/gtest.h>

namespace DB::CoordinationSetting
{
    extern const CoordinationSettingsNonZeroUInt64 rotate_log_storage_interval;
    extern const CoordinationSettingsUInt64 reserved_log_items;
    extern const CoordinationSettingsUInt64 snapshot_distance;
    extern const CoordinationSettingsMilliseconds nuraft_snapshot_sync_ctx_timeout_ms;
}

namespace fs = std::filesystem;
struct ChangelogDirTest
{
    std::string path;
    bool drop;
    explicit ChangelogDirTest(std::string path_, bool drop_ = true) : path(std::move(path_)), drop(drop_)
    {
        EXPECT_FALSE(fs::exists(path)) << "Path " << path << " already exists, remove it to run test";
        fs::create_directory(path);
    }

    ~ChangelogDirTest()
    {
        if (fs::exists(path) && drop)
            fs::remove_all(path);
    }
};

DB::KeeperContextPtr makeKeeperContext(bool use_lsmt_storage, std::shared_ptr<DB::CoordinationSettings> settings = nullptr);

/// Shared fixture logic. Not instantiated directly: the concrete fixtures below pick the parameter
/// set (storage implementation, optionally times compression).
class CoordinationTestBase
{
public:
    DB::KeeperContextPtr keeper_context;
    LoggerPtr log{getLogger("CoordinationTest")};
    bool use_lsmt_storage = false;

    /// A fully-operational fixture context (logs already preprocessed).
    [[nodiscard]] DB::KeeperContextPtr makeKeeperContext(std::shared_ptr<DB::CoordinationSettings> settings = nullptr) const
    {
        auto context = ::makeKeeperContext(use_lsmt_storage, std::move(settings));
        context->setLocalLogsPreprocessed();
        return context;
    }

    void commonSetup()
    {
        Poco::AutoPtr<Poco::ConsoleChannel> channel(new Poco::ConsoleChannel);
        Poco::Logger::root().setChannel(channel);
        const char * log_level = clickhouseGetEnv("TEST_LOG_LEVEL");
        Poco::Logger::root().setLevel(log_level ? log_level : "none");
        keeper_context = makeKeeperContext();
    }

    void setLogDirectory(const std::string & path) const { keeper_context->setLogDisk(std::make_shared<DB::DiskLocal>("LogDisk", path)); }

    void setSnapshotDirectory(const std::string & path) const
    {
        keeper_context->setSnapshotDisk(std::make_shared<DB::DiskLocal>("SnapshotDisk", path));
    }

    void setStateFileDirectory(const std::string & path) const
    {
        keeper_context->setStateFileDisk(std::make_shared<DB::DiskLocal>("StateFile", path));
    }
};

/// Parametrized by storage implementation.
class CoordinationTest : public CoordinationTestBase, public ::testing::TestWithParam</*use_lsmt_storage*/ bool>
{
    void SetUp() override
    {
        use_lsmt_storage = GetParam();
        commonSetup();
    }
};

struct StorageTypeAndCompression
{
    bool use_lsmt_storage = false;
    bool enable_compression = false;
};

/// Parametrized by storage implementation times snapshot/log compression. Use for tests that read
/// `enable_compression` / `extension`.
class CoordinationTestWithCompression : public CoordinationTestBase, public ::testing::TestWithParam<StorageTypeAndCompression>
{
public:
    bool enable_compression = false;
    std::string extension;

private:
    void SetUp() override
    {
        use_lsmt_storage = GetParam().use_lsmt_storage;
        enable_compression = GetParam().enable_compression;
        extension = enable_compression ? ".zstd" : "";
        commonSetup();
    }
};

/// Creates a committed node.
void addNode(DB::KeeperStorage & storage, const std::string & path, const std::string & data, int64_t ephemeral_owner = 0, DB::ACLId acl_id = 0, int64_t seq_num = 0);

Coordination::ACLs getUncommittedACLs(DB::KeeperStorage & storage, std::string_view path);

/// Committed-node helpers that only use the implementation-agnostic KeeperStorage API.
bool committedNodeExists(DB::KeeperStorage & storage, std::string_view path);
/// Returns "<NO NODE>" if node doesn't exist.
std::string committedNodeData(DB::KeeperStorage & storage, std::string_view path);
/// Returns "<NO NODE>" if node doesn't exist.
std::string uncommittedNodeData(DB::KeeperStorage & storage, std::string_view path);

using LogEntryPtr = nuraft::ptr<nuraft::log_entry>;

LogEntryPtr getLogEntry(const std::string & s, size_t term);

/// Wait until the flush that the caller requested (`end_of_append_batch`) makes all logs durable.
void waitDurableLogs(DB::KeeperLogStore & log_store);

void assertFileDeleted(const std::string & path);

nuraft::ptr<nuraft::log_entry>
getLogEntryFromZKRequest(size_t term, int64_t session_id, int64_t zxid, const Coordination::ZooKeeperRequestPtr & request);

template <typename ResponseType>
ResponseType getSingleResponse(const auto & responses)
{
    EXPECT_FALSE(responses.empty());
    return dynamic_cast<ResponseType &>(*responses[0].response);
}

class FailingSnapshotReadBuffer : public DB::ReadBufferFromFileDecorator
{
public:
    FailingSnapshotReadBuffer(std::unique_ptr<DB::ReadBufferFromFileBase> impl_, const std::atomic<bool> & fail_)
        : DB::ReadBufferFromFileDecorator(std::move(impl_))
        , fail(fail_)
    {
    }

    bool nextImpl() override
    {
        if (fail)
            throw std::runtime_error("Injected snapshot read failure");
        return DB::ReadBufferFromFileDecorator::nextImpl();
    }

    size_t getFileOffsetOfBufferEnd() const override { return impl->getFileOffsetOfBufferEnd(); }

private:
    const std::atomic<bool> & fail;
};

class TestLocalObjectStorage : public DB::LocalObjectStorage
{
public:
    mutable std::atomic<int> read_count{0};
    /// Lets a test break one reader mid-transfer: the buffer of this `readObject` call (1-based) throws once `fail_reads` is set.
    std::atomic<int> failing_read{0};
    std::atomic<bool> fail_reads{false};

    explicit TestLocalObjectStorage(DB::LocalObjectStorageSettings settings)
        : DB::LocalObjectStorage(std::move(settings)) {}

    std::unique_ptr<DB::ReadBufferFromFileBase> readObject( /// NOLINT
        const DB::StoredObject & object,
        const DB::ReadSettings & read_settings,
        std::optional<size_t> read_hint,
        bool use_external_buffer,
        bool restrict_seek) const override
    {
        auto buf = DB::LocalObjectStorage::readObject(object, read_settings, read_hint, use_external_buffer, restrict_seek);
        if (++read_count == failing_read)
            return std::make_unique<FailingSnapshotReadBuffer>(std::move(buf), fail_reads);
        return buf;
    }
};

/// The disk class a `type=s3` Keeper disk builds, with local blobs instead of S3.
std::pair<std::shared_ptr<DB::DiskObjectStorage>, std::shared_ptr<TestLocalObjectStorage>> createLocalObjectStorageDisk(
    const std::string & meta_path, const std::string & obj_path, bool plain_metadata = false, DB::DiskPtr meta_disk = nullptr);

#endif
