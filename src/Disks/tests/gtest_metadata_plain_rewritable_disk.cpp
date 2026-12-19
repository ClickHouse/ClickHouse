#include <Compression/CompressionInfo.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/MetadataStorageFromPlainRewritableObjectStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/PlainRewritableSnapshotFile.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/PrefixPath.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/PlainRewritableLayout.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Disks/WriteMode.h>

#include <IO/ReadSettings.h>
#include <IO/SharedThreadPools.h>
#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>

#include <Core/ServerUUID.h>

#include <Common/thread_local_rng.h>
#include <Common/ErrnoException.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/tests/gtest_global_context.h>

#include <base/scope_guard.h>

#include <gtest/gtest.h>
#include <gmock/gmock.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <map>
#include <mutex>
#include <filesystem>
#include <future>
#include <ranges>
#include <thread>

namespace DB::ErrorCodes
{
    extern const int NETWORK_ERROR;
}

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int CANNOT_OPEN_FILE;
    extern const int INCORRECT_DATA;
    extern const int DIRECTORY_ALREADY_EXISTS;
}

namespace ProfileEvents
{
    extern const Event MetadataTransactionRollbacks;
    extern const Event MetadataTransactionRollbacksFailed;
    extern const Event DiskPlainRewritableUndoStageRetries;
}

class MetadataPlainRewritableDiskTest : public testing::Test
{
public:
    /// The `enable_hard_links` setting of the disk. Set it before the first `getMetadataStorage` call of a test.
    bool hard_links_enabled = true;

    void SetUp() override
    {
        if (!initialized)
        {
            ServerUUID::setRandomForUnitTests();
            getIOThreadPool().initializeWithDefaultSettingsIfNotInitialized();
            /// The metadata storage writes snapshots of its state in a task of the schedule pool of the global context.
            getContext();
            initialized = true;
        }
    }

    std::shared_ptr<IMetadataStorage> getMetadataStorage(const std::string & key_prefix)
    {
        std::unique_lock<std::mutex> lock(active_metadatas_mutex);

        if (!active_metadatas[key_prefix])
            active_metadatas[key_prefix] = createMetadataStorage(key_prefix);

        return active_metadatas[key_prefix];
    }

    std::shared_ptr<IMetadataStorage> restartMetadataStorage(const std::string & key_prefix)
    {
        std::unique_lock<std::mutex> lock(active_metadatas_mutex);
        auto object_storage = active_object_storages.at(key_prefix);
        active_metadatas[key_prefix] = std::make_shared<MetadataStorageFromPlainRewritableObjectStorage>(object_storage, "", hard_links_enabled, snapshot_settings);
        return active_metadatas.at(key_prefix);
    }

    std::shared_ptr<IObjectStorage> getObjectStorage(const std::string & key_prefix)
    {
        std::unique_lock<std::mutex> lock(active_metadatas_mutex);
        return active_object_storages.at(key_prefix);
    }

    void TearDown() override
    {
        for (const auto & [_, metadata] : active_metadatas)
            metadata->shutdown();

        for (const auto & [_, object_storage] : active_object_storages)
        {
            object_storage->shutdown();
            fs::remove_all(object_storage->getCommonKeyPrefix());
        }
    }

private:
    std::shared_ptr<IMetadataStorage> createMetadataStorage(const std::string & key_prefix)
    {
        fs::remove_all("./" + key_prefix);
        LocalObjectStorageSettings settings("test", "./" + key_prefix, /*read_only_=*/false);
        auto object_storage = std::make_shared<LocalObjectStorage>(std::move(settings));
        auto metadata_storage = std::make_shared<MetadataStorageFromPlainRewritableObjectStorage>(object_storage, "", hard_links_enabled, snapshot_settings);

        active_metadatas.emplace(key_prefix, metadata_storage);
        active_object_storages.emplace(key_prefix, object_storage);

        return metadata_storage;
    }

    static inline bool initialized = false;

    /// The snapshot is written right after every commit, so that the readers see it right away.
    static constexpr PlainRewritableSnapshotSettings snapshot_settings{.enabled = true, .write_delay_ms = 0};

    std::mutex active_metadatas_mutex;
    std::unordered_map<std::string, std::shared_ptr<IMetadataStorage>> active_metadatas;
    std::unordered_map<std::string, std::shared_ptr<IObjectStorage>> active_object_storages;
};

static size_t writeObject(const std::shared_ptr<IObjectStorage> & object_storage, const std::string & remote_path, const std::string & data)
{
    StoredObject object(remote_path);
    auto buffer = object_storage->writeObject(object, WriteMode::Rewrite);
    buffer->write(data.data(), data.size());
    buffer->preFinalize();
    size_t written_bytes = buffer->count();
    buffer->finalize();
    return written_bytes;
}

static std::string readObject(const std::shared_ptr<IObjectStorage> & object_storage, const std::string & remote_path)
{
    StoredObject object(remote_path);
    auto buffer = object_storage->readObject(object, getReadSettings(), /*read_hint=*/std::nullopt);

    String content;
    readStringUntilEOF(content, *buffer);
    return content;
}

static std::string generateObjectKeyPrefixForDirectoryPath(const std::shared_ptr<IMetadataStorage> & metadata, const std::string & directory)
{
    auto tx = metadata->createTransaction();
    auto file_remote_path = tx->generateObjectKeyForPath(fs::path(directory) / "file.txt").serialize();
    return fs::path(file_remote_path).parent_path().filename();
}

static std::string generateObjectKeyForPath(const std::shared_ptr<IMetadataStorage> & metadata, const std::string & path)
{
    auto tx = metadata->createTransaction();
    return tx->generateObjectKeyForPath(path).serialize();
}

static std::string createMetadataObjectPath(const std::shared_ptr<IMetadataStorage> & metadata, const std::string & directory)
{
    auto tx = metadata->createTransaction();
    auto file_remote_path = tx->generateObjectKeyForPath(fs::path(directory) / "file.txt").serialize();
    auto object_key_prefix = fs::path(file_remote_path).parent_path().filename();
    auto common_key_prefix = fs::path(file_remote_path).parent_path().parent_path();
    return fs::path(common_key_prefix) / "__meta" / object_key_prefix / "prefix.path";
}

static std::vector<std::string> sorted(std::vector<std::string> array)
{
    std::sort(array.begin(), array.end());
    return array;
}

/// All objects of the disk except the snapshot of the metadata (`__meta/snapshot.bin`): it is a derived copy of
/// the state, rewritten after every commit, and the tests check the layout of the data and the `prefix.path` objects.
static std::vector<std::string> listAllBlobs(std::string test)
{
    if (!std::filesystem::exists(fmt::format("./{}", test)))
        return {};

    return sorted(std::filesystem::recursive_directory_iterator(fmt::format("./{}", test))
                    | std::views::filter([](const auto & inode) { return inode.is_regular_file(); })
                    | std::views::transform([](const auto & file) { return file.path(); })
                    | std::views::filter([](const std::string & path) { return !path.ends_with("/__meta/" + PlainRewritableLayout::SNAPSHOT_FILE_NAME); })
                    | std::ranges::to<std::vector<std::string>>());
}

/// Every object of the disk with its contents, so that a test can say that a reversal put object storage back exactly.
static std::map<std::string, std::string> allObjects(const std::shared_ptr<IObjectStorage> & object_storage, const std::string & test)
{
    std::map<std::string, std::string> objects;
    for (const auto & path : listAllBlobs(test))
        objects.emplace(path, readObject(object_storage, path));
    return objects;
}

TEST_F(MetadataPlainRewritableDiskTest, JustWorking)
{
    auto metadata = getMetadataStorage("JustWorking");
    auto object_storage = getObjectStorage("JustWorking");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("A/B");
        tx->createDirectory("A/B/C");
        tx->createDirectory("A/D");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("A"));
    EXPECT_TRUE(metadata->existsDirectory("A/B"));
    EXPECT_TRUE(metadata->existsDirectory("A/B/C"));
    EXPECT_TRUE(metadata->existsDirectory("A/D"));
    EXPECT_FALSE(metadata->existsDirectory("OTHER"));

    EXPECT_EQ(readObject(object_storage, createMetadataObjectPath(metadata, "A")), "A/");
    EXPECT_EQ(readObject(object_storage, createMetadataObjectPath(metadata, "A/B/C")), "A/B/C/");
}

TEST_F(MetadataPlainRewritableDiskTest, DirectoryPathsAreGenericUtf8)
{
    auto metadata = getMetadataStorage("DirectoryPathsAreGenericUtf8");
    auto object_storage = getObjectStorage("DirectoryPathsAreGenericUtf8");
    const String directory = "A/\xD0\xBA\xD0\xB0\xD1\x82\xD0\xB0\xD0\xBB\xD0\xBE\xD0\xB3";

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory(directory);
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_EQ(readObject(object_storage, createMetadataObjectPath(metadata, directory)), directory + "/");

    metadata = restartMetadataStorage("DirectoryPathsAreGenericUtf8");
    EXPECT_TRUE(metadata->existsDirectory(directory));

    /// The check that a directory is not moved inside itself compares the generic (`/`-separated)
    /// forms of both paths, and it rejects the move right away rather than at commit time.
    auto tx = metadata->createTransaction();
    EXPECT_THROW(tx->moveDirectory("A", "A/B"), Exception);
}

TEST_F(MetadataPlainRewritableDiskTest, RefreshSkipsUnchangedDirectoryReads)
{
    class CountingStorage : public LocalObjectStorage
    {
    public:
        using LocalObjectStorage::LocalObjectStorage;
        mutable std::atomic<size_t> reads = 0;
        bool expose_etags = true;
        bool etags_are_strong = true;

        std::unique_ptr<ReadBufferFromFileBase> readObject(
            const StoredObject & object, const ReadSettings & settings, std::optional<size_t> hint,
            bool external_buffer, bool restrict_seek) const override
        {
            ++reads;
            return LocalObjectStorage::readObject(object, settings, hint, external_buffer, restrict_seek);
        }

        void listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const override
        {
            LocalObjectStorage::listObjects(path, children, max_keys);
            for (const auto & child : children)
            {
                child->metadata->etag_is_strong = etags_are_strong;
                if (!expose_etags)
                    child->metadata->etag.clear();
            }
        }
    };

    auto writer = getMetadataStorage("RefreshSkipsUnchangedDirectoryReads");
    auto create_directory = [&](const std::string & path)
    {
        auto tx = writer->createTransaction();
        tx->createDirectory(path);
        tx->commit(DB::NoCommitOptions{});
    };
    create_directory("A");
    create_directory("B");
    {
        auto tx = writer->createTransaction();
        auto remote_path = tx->generateObjectKeyForPath("A/file").serialize();
        auto size = writeObject(getObjectStorage("RefreshSkipsUnchangedDirectoryReads"), remote_path, "data");
        tx->createMetadataFile("A/file", {StoredObject(remote_path, "A/file", size)});
        tx->commit(DB::NoCommitOptions{});
    }

    auto object_storage = std::make_shared<CountingStorage>(LocalObjectStorageSettings(
        "reader", getObjectStorage("RefreshSkipsUnchangedDirectoryReads")->getCommonKeyPrefix(), false));
    /// The reader does not use the snapshot file: the test counts the reads of `prefix.path` objects by the listing.
    MetadataStorageFromPlainRewritableObjectStorage reader(object_storage, "", hard_links_enabled, PlainRewritableSnapshotSettings{.enabled = false});
    ASSERT_EQ(object_storage->reads, 2);
    reader.refresh(0);
    EXPECT_EQ(object_storage->reads, 2);
    EXPECT_EQ(reader.getFileSize("A/file"), 4);

    /// The new name has a different length, so the rewritten `prefix.path` gets a different ETag even
    /// if the filesystem keeps the modification time of an object rewritten within one clock tick.
    {
        auto tx = writer->createTransaction();
        tx->moveDirectory("A", "C1");
        tx->removeDirectory("B");
        tx->commit(DB::NoCommitOptions{});
    }
    reader.refresh(0);
    EXPECT_EQ(object_storage->reads, 3);
    EXPECT_EQ(reader.listDirectory(""), std::vector<std::string>({"C1"}));
    EXPECT_EQ(reader.getFileSize("C1/file"), 4);

    create_directory("A");
    reader.refresh(0);
    EXPECT_EQ(object_storage->reads, 4);
    EXPECT_EQ(sorted(reader.listDirectory("")), std::vector<std::string>({"A", "C1"}));
    reader.refresh(0);
    EXPECT_EQ(object_storage->reads, 4);

    /// Weak ETags are not sufficient to skip reading directory bodies.
    object_storage->etags_are_strong = false;
    reader.refresh(0);
    EXPECT_EQ(object_storage->reads, 6);

    /// Without ETags, read the body to detect renames even after an unchanged refresh.
    object_storage->expose_etags = false;
    reader.refresh(0);
    EXPECT_EQ(object_storage->reads, 8);
    {
        auto tx = writer->createTransaction();
        tx->moveDirectory("C1", "D");
        tx->commit(DB::NoCommitOptions{});
    }
    reader.refresh(0);
    EXPECT_EQ(object_storage->reads, 10);
    EXPECT_FALSE(reader.existsDirectory("C1"));
    EXPECT_EQ(reader.getFileSize("D/file"), 4);

    /// A forced reload must still read all directory bodies.
    reader.dropCache();
    EXPECT_EQ(object_storage->reads, 12);
}

TEST_F(MetadataPlainRewritableDiskTest, ExplicitRefreshWaitsForReloadInFlight)
{
    /// Parks the first listing of the directories after `block_next_listing` is set, once it is taken,
    /// until `release_listing` is ready.
    class BlockingStorage : public LocalObjectStorage
    {
    public:
        using LocalObjectStorage::LocalObjectStorage;
        mutable std::atomic<bool> block_next_listing = false;
        mutable std::promise<void> listing_blocked;
        std::shared_future<void> release_listing;

        void listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const override
        {
            LocalObjectStorage::listObjects(path, children, max_keys);
            if (path.ends_with("/" + PlainRewritableLayout::METADATA_DIRECTORY_TOKEN) && block_next_listing.exchange(false))
            {
                listing_blocked.set_value();
                release_listing.wait();
            }
        }
    };

    auto writer = getMetadataStorage("ExplicitRefreshWaitsForReloadInFlight");
    auto create_directory = [&](const std::string & path)
    {
        auto tx = writer->createTransaction();
        tx->createDirectory(path);
        tx->commit(DB::NoCommitOptions{});
    };
    create_directory("A");

    auto object_storage = std::make_shared<BlockingStorage>(LocalObjectStorageSettings(
        "reader", getObjectStorage("ExplicitRefreshWaitsForReloadInFlight")->getCommonKeyPrefix(), false));
    MetadataStorageFromPlainRewritableObjectStorage reader(object_storage, "", hard_links_enabled, PlainRewritableSnapshotSettings{.enabled = false});
    ASSERT_TRUE(reader.existsDirectory("A"));

    std::promise<void> release;
    object_storage->release_listing = release.get_future().share();
    auto blocked = object_storage->listing_blocked.get_future();
    object_storage->block_next_listing = true;

    /// This reload holds the load mutex until its listing is released, and does not see what is created meanwhile.
    auto in_flight = std::async(std::launch::async, [&] { reader.refresh(0); });
    ASSERT_EQ(blocked.wait_for(std::chrono::seconds(60)), std::future_status::ready);
    create_directory("B");

    auto periodic = std::async(std::launch::async, [&] { reader.refresh(1); });
    auto explicit_refresh = std::async(std::launch::async, [&] { reader.refresh(0); });

    /// A periodic refresh skips a busy disk, an explicit one waits for it and then reloads.
    EXPECT_EQ(periodic.wait_for(std::chrono::seconds(60)), std::future_status::ready);
    EXPECT_EQ(explicit_refresh.wait_for(std::chrono::milliseconds(500)), std::future_status::timeout);

    release.set_value();
    in_flight.get();
    explicit_refresh.get();
    periodic.get();
    EXPECT_TRUE(reader.existsDirectory("B"));
}

TEST_F(MetadataPlainRewritableDiskTest, Ls)
{
    auto metadata = getMetadataStorage("Ls");
    auto object_storage = getObjectStorage("Ls");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        tx->createDirectory("C");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_EQ(sorted(metadata->listDirectory("/")), std::vector<std::string>({"A", "B", "C"}));
    EXPECT_EQ(sorted(metadata->listDirectory("")), std::vector<std::string>({"A", "B", "C"}));

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("D/E/F/G/H");
        tx->createDirectoryRecursive("/D/E/F/K");
        tx->commit(DB::NoCommitOptions{});
    }

    /// For now we can not create file under the directory created in the same tx.
    {
        auto tx = metadata->createTransaction();
        size_t file_size = writeObject(object_storage, tx->generateObjectKeyForPath("D/E/F/G/H/file").serialize(), "file");
        tx->createMetadataFile("D/E/F/G/H/file", {StoredObject("file", "file", file_size)});
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_EQ(sorted(metadata->listDirectory("/D/E/F")), std::vector<std::string>({"G", "K"}));
    EXPECT_EQ(sorted(metadata->listDirectory("D/E/F/G/H")), std::vector<std::string>({"file"}));

    metadata = restartMetadataStorage("Ls");
    EXPECT_EQ(sorted(metadata->listDirectory("/")), std::vector<std::string>({"A", "B", "C", "D"}));
    EXPECT_EQ(sorted(metadata->listDirectory("")), std::vector<std::string>({"A", "B", "C", "D"}));
    EXPECT_EQ(sorted(metadata->listDirectory("/D/E/F")), std::vector<std::string>({"G", "K"}));
    EXPECT_EQ(sorted(metadata->listDirectory("D/E/F/G/H")), std::vector<std::string>({"file"}));
}

TEST_F(MetadataPlainRewritableDiskTest, MoveTree)
{
    auto metadata = getMetadataStorage("MoveTree");
    auto object_storage = getObjectStorage("MoveTree");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("A/B");
        tx->createDirectoryRecursive("A/B/C/D");
        tx->commit(DB::NoCommitOptions{});
    }

    auto a_path = createMetadataObjectPath(metadata, "A");
    auto ab_path = createMetadataObjectPath(metadata, "A/B");
    auto abcd_path = createMetadataObjectPath(metadata, "A/B/C/D");

    /// Move tree starting from the root
    {
        auto tx = metadata->createTransaction();
        tx->moveDirectory("A", "MOVED");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_EQ(readObject(object_storage, a_path), "MOVED/");
    EXPECT_EQ(readObject(object_storage, ab_path), "MOVED/B/");
    EXPECT_EQ(readObject(object_storage, abcd_path), "MOVED/B/C/D/");

    EXPECT_FALSE(metadata->existsDirectory("A"));
    EXPECT_FALSE(metadata->existsDirectory("A/B"));
    EXPECT_FALSE(metadata->existsDirectory("A/B/C"));
    EXPECT_FALSE(metadata->existsDirectory("A/B/C/D"));
    EXPECT_TRUE(metadata->existsDirectory("MOVED"));
    EXPECT_TRUE(metadata->existsDirectory("MOVED/B"));
    EXPECT_TRUE(metadata->existsDirectory("MOVED/B/C"));
    EXPECT_TRUE(metadata->existsDirectory("MOVED/B/C/D"));

    metadata = restartMetadataStorage("MoveTree");
    EXPECT_FALSE(metadata->existsDirectory("A"));
    EXPECT_FALSE(metadata->existsDirectory("A/B"));
    EXPECT_FALSE(metadata->existsDirectory("A/B/C"));
    EXPECT_FALSE(metadata->existsDirectory("A/B/C/D"));
    EXPECT_TRUE(metadata->existsDirectory("MOVED"));
    EXPECT_TRUE(metadata->existsDirectory("MOVED/B"));
    EXPECT_TRUE(metadata->existsDirectory("MOVED/B/C"));
    EXPECT_TRUE(metadata->existsDirectory("MOVED/B/C/D"));
}

TEST_F(MetadataPlainRewritableDiskTest, MoveUndo)
{
    auto metadata = getMetadataStorage("MoveUndo");
    auto object_storage = getObjectStorage("MoveUndo");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("A/B");
        tx->createDirectory("A/B/C");
        tx->commit(DB::NoCommitOptions{});
    }

    auto a_path = createMetadataObjectPath(metadata, "A");
    auto ab_path = createMetadataObjectPath(metadata, "A/B");
    auto abc_path = createMetadataObjectPath(metadata, "A/B/C");

    /// Move tree starting from the root
    {
        auto tx = metadata->createTransaction();
        tx->moveDirectory("A", "MOVED");
        tx->moveFile("non-existing", "other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    EXPECT_EQ(readObject(object_storage, a_path), "A/");
    EXPECT_EQ(readObject(object_storage, ab_path), "A/B/");
    EXPECT_EQ(readObject(object_storage, abc_path), "A/B/C/");
    EXPECT_FALSE(metadata->existsFile("non-existing"));
    EXPECT_FALSE(metadata->existsFile("/non-existing"));
    EXPECT_FALSE(metadata->existsFile("other-place"));
    EXPECT_FALSE(metadata->existsFile("/other-place"));
    EXPECT_FALSE(metadata->existsDirectory("other-place"));
    EXPECT_FALSE(metadata->existsDirectory("/other-place"));
    EXPECT_TRUE(metadata->existsDirectory("/A"));
    EXPECT_TRUE(metadata->existsDirectory("/A/B"));
    EXPECT_TRUE(metadata->existsDirectory("/A/B/C/"));

    metadata = restartMetadataStorage("MoveUndo");
    EXPECT_FALSE(metadata->existsFile("non-existing"));
    EXPECT_FALSE(metadata->existsFile("/non-existing"));
    EXPECT_FALSE(metadata->existsFile("other-place"));
    EXPECT_FALSE(metadata->existsFile("/other-place"));
    EXPECT_FALSE(metadata->existsDirectory("other-place"));
    EXPECT_FALSE(metadata->existsDirectory("/other-place"));
    EXPECT_TRUE(metadata->existsDirectory("/A"));
    EXPECT_TRUE(metadata->existsDirectory("/A/B"));
    EXPECT_TRUE(metadata->existsDirectory("/A/B/C/"));
}

TEST_F(MetadataPlainRewritableDiskTest, CreateNotFromRoot)
{
    auto metadata = getMetadataStorage("CreateNotFromRoot");
    auto object_storage = getObjectStorage("CreateNotFromRoot");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A/B/C");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    EXPECT_FALSE(metadata->existsDirectory("A"));
    EXPECT_FALSE(metadata->existsDirectory("A/B"));
    EXPECT_FALSE(metadata->existsDirectory("A/B/C"));
}

TEST_F(MetadataPlainRewritableDiskTest, CreateRecursive)
{
    auto metadata = getMetadataStorage("CreateRecursive");
    auto object_storage = getObjectStorage("CreateRecursive");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("A/B/C");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("A"));
    EXPECT_TRUE(metadata->existsDirectory("A/B"));
    EXPECT_TRUE(metadata->existsDirectory("A/B/C"));
}

TEST_F(MetadataPlainRewritableDiskTest, RemoveDirectory)
{
    auto metadata = getMetadataStorage("RemoveDirectory");
    auto object_storage = getObjectStorage("RemoveDirectory");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("A/B");
        tx->createDirectory("A/B/C");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("A"));
    EXPECT_TRUE(metadata->existsDirectory("A/B"));
    EXPECT_TRUE(metadata->existsDirectory("A/B/C"));

    {
        auto tx = metadata->createTransaction();
        tx->removeDirectory("A/B/C");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("A"));
    EXPECT_TRUE(metadata->existsDirectory("A/B"));
    EXPECT_FALSE(metadata->existsDirectory("A/B/C"));

    {
        auto tx = metadata->createTransaction();
        tx->removeDirectory("A");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    EXPECT_TRUE(metadata->existsDirectory("A"));
    EXPECT_TRUE(metadata->existsDirectory("A/B"));
    EXPECT_FALSE(metadata->existsDirectory("A/B/C"));

    metadata = restartMetadataStorage("RemoveDirectory");
    EXPECT_TRUE(metadata->existsDirectory("A"));
    EXPECT_TRUE(metadata->existsDirectory("A/B"));
    EXPECT_FALSE(metadata->existsDirectory("A/B/C"));

    {
        auto tx = metadata->createTransaction();
        tx->removeDirectory("A/B");
        tx->removeDirectory("A");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsDirectory("A"));
    EXPECT_FALSE(metadata->existsDirectory("A/B"));
    EXPECT_FALSE(metadata->existsDirectory("A/B/C"));

    metadata = restartMetadataStorage("RemoveDirectory");
    EXPECT_FALSE(metadata->existsDirectory("A"));
    EXPECT_FALSE(metadata->existsDirectory("A/B"));
    EXPECT_FALSE(metadata->existsDirectory("A/B/C"));
}

TEST_F(MetadataPlainRewritableDiskTest, RemoveDirectoryUndo)
{
    auto metadata = getMetadataStorage("RemoveDirectoryUndo");
    auto object_storage = getObjectStorage("RemoveDirectoryUndo");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("A/B");
        tx->createDirectory("A/B/C");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("A"));
    EXPECT_TRUE(metadata->existsDirectory("A/B"));
    EXPECT_TRUE(metadata->existsDirectory("A/B/C"));

    {
        auto tx = metadata->createTransaction();
        tx->removeDirectory("A/B/C");
        tx->removeDirectory("A");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    EXPECT_TRUE(metadata->existsDirectory("A"));
    EXPECT_TRUE(metadata->existsDirectory("A/B"));
    EXPECT_TRUE(metadata->existsDirectory("A/B/C"));

    {
        auto tx = metadata->createTransaction();
        tx->removeDirectory("X");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    EXPECT_TRUE(metadata->existsDirectory("A"));
    EXPECT_TRUE(metadata->existsDirectory("A/B"));
    EXPECT_TRUE(metadata->existsDirectory("A/B/C"));
    EXPECT_FALSE(metadata->existsDirectory("X"));

    metadata = restartMetadataStorage("RemoveDirectoryUndo");
    EXPECT_TRUE(metadata->existsDirectory("A"));
    EXPECT_TRUE(metadata->existsDirectory("A/B"));
    EXPECT_TRUE(metadata->existsDirectory("A/B/C"));

    {
        auto tx = metadata->createTransaction();
        tx->removeDirectory("A/B/C");
        tx->removeDirectory("A/B");
        tx->removeDirectory("A");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsDirectory("A"));
    EXPECT_FALSE(metadata->existsDirectory("A/B"));
    EXPECT_FALSE(metadata->existsDirectory("A/B/C"));

    metadata = restartMetadataStorage("RemoveDirectoryUndo");
    EXPECT_FALSE(metadata->existsDirectory("A"));
    EXPECT_FALSE(metadata->existsDirectory("A/B"));
    EXPECT_FALSE(metadata->existsDirectory("A/B/C"));
}

TEST_F(MetadataPlainRewritableDiskTest, RemoveDirectoryRecursive)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("RemoveDirectoryRecursive");
    auto object_storage = getObjectStorage("RemoveDirectoryRecursive");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("root");
        tx->createDirectory("root/A");
        tx->createDirectory("root/A/B");
        tx->createDirectory("root/A/C");
        tx->createDirectory("root/A/B/D");
        tx->createDirectory("root/A/B/E");
        tx->createDirectory("root/A/B/E/F");
        tx->commit(DB::NoCommitOptions{});
    }

    {
        auto tx = metadata->createTransaction();
        size_t file_1_size = writeObject(object_storage, tx->generateObjectKeyForPath("root/A/file_1").serialize(), "1");
        size_t file_2_size = writeObject(object_storage, tx->generateObjectKeyForPath("root/A/B/file_2").serialize(), "2");
        size_t file_3_size = writeObject(object_storage, tx->generateObjectKeyForPath("root/A/C/file_3").serialize(), "3");
        size_t file_4_size = writeObject(object_storage, tx->generateObjectKeyForPath("root/A/B/E/F/file_4").serialize(), "4");
        tx->createMetadataFile("root/A/file_1", {StoredObject("root/A/file_1", "file_1", file_1_size)});
        tx->createMetadataFile("root/A/B/file_2", {StoredObject("root/A/B/file_2", "file_2", file_2_size)});
        tx->createMetadataFile("root/A/C/file_3", {StoredObject("root/A/C/file_3", "file_3", file_3_size)});
        tx->createMetadataFile("root/A/B/E/F/file_4", {StoredObject("root/A/B/E/F/file_4", "file_4", file_4_size)});
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("root/A/B"));
    EXPECT_TRUE(metadata->existsDirectory("root/A/B/E/F"));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("root/A/file_1").front().remote_path), "1");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("root/A/B/file_2").front().remote_path), "2");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("root/A/C/file_3").front().remote_path), "3");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("root/A/B/E/F/file_4").front().remote_path), "4");

    auto inodes_start = listAllBlobs("RemoveDirectoryRecursive");
    EXPECT_EQ(inodes_start.size(), 11);  /// 7 directories + 4 files

    /// Check undo
    {
        auto tx = metadata->createTransaction();
        tx->removeRecursive("root/A", /*should_remove_blob=*/nullptr);
        tx->moveFile("non-existing", "other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    EXPECT_EQ(listAllBlobs("RemoveDirectoryRecursive"), inodes_start);

    /// Remove fs tree
    {
        auto tx = metadata->createTransaction();
        tx->removeRecursive("root/A", /*should_remove_blob=*/nullptr);
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsDirectory("root/A"));
    EXPECT_FALSE(metadata->existsDirectory("root/A/B"));
    EXPECT_FALSE(metadata->existsDirectory("root/A/C"));
    EXPECT_FALSE(metadata->existsDirectory("root/A/B/D"));
    EXPECT_FALSE(metadata->existsDirectory("root/A/B/E"));
    EXPECT_FALSE(metadata->existsDirectory("root/A/B/E/F"));
    EXPECT_EQ(listAllBlobs("RemoveDirectoryRecursive"), std::vector<std::string>({
        "./RemoveDirectoryRecursive/__meta/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/prefix.path",  /// /root
    }));
}

TEST_F(MetadataPlainRewritableDiskTest, RemoveDirectoryRecursiveVirtualNodes)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("RemoveDirectoryRecursiveVirtualNodes");
    auto object_storage = getObjectStorage("RemoveDirectoryRecursiveVirtualNodes");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("root");
        tx->createDirectory("root/A");
        tx->createDirectoryRecursive("root/A/B/C/D");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("root/A"));
    EXPECT_TRUE(metadata->existsDirectory("root/A/B"));
    EXPECT_TRUE(metadata->existsDirectory("root/A/B/C"));
    EXPECT_TRUE(metadata->existsDirectory("root/A/B/C/D"));

    {
        auto tx = metadata->createTransaction();
        tx->removeRecursive("root/A", /*should_remove_blob=*/nullptr);
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("root"));
    EXPECT_FALSE(metadata->existsDirectory("root/A"));
    EXPECT_FALSE(metadata->existsDirectory("root/A/B"));
    EXPECT_FALSE(metadata->existsDirectory("root/A/B/C"));
    EXPECT_FALSE(metadata->existsDirectory("root/A/B/C/D"));

    metadata = restartMetadataStorage("RemoveDirectoryRecursiveVirtualNodes");
    EXPECT_TRUE(metadata->existsDirectory("root"));
    EXPECT_FALSE(metadata->existsDirectory("root/A"));
    EXPECT_FALSE(metadata->existsDirectory("root/A/B"));
    EXPECT_FALSE(metadata->existsDirectory("root/A/B/C"));
    EXPECT_FALSE(metadata->existsDirectory("root/A/B/C/D"));
    EXPECT_EQ(listAllBlobs("RemoveDirectoryRecursiveVirtualNodes"), std::vector<std::string>({
        "./RemoveDirectoryRecursiveVirtualNodes/__meta/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/prefix.path",  /// /root
    }));
}

TEST_F(MetadataPlainRewritableDiskTest, MoveFile)
{
    auto metadata = getMetadataStorage("MoveFile");
    auto object_storage = getObjectStorage("MoveFile");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("A"));
    EXPECT_TRUE(metadata->existsDirectory("B"));

    {
        auto tx = metadata->createTransaction();
        size_t file_size = writeObject(object_storage, tx->generateObjectKeyForPath("A/file").serialize(), "Hello world!");
        tx->createMetadataFile("A/file", {StoredObject("A/file", "file", file_size)});
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsFile("A/file"));

    auto a_file_path = metadata->getStorageObjects("A/file").front().remote_path;
    EXPECT_EQ(readObject(object_storage, a_file_path), "Hello world!");

    {
        auto tx = metadata->createTransaction();
        tx->moveFile("A/file", "B/file");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsFile("A/file"));
    EXPECT_TRUE(metadata->existsFile("B/file"));

    auto b_file_path = metadata->getStorageObjects("B/file").front().remote_path;
    EXPECT_EQ(readObject(object_storage, b_file_path), "Hello world!");

    EXPECT_NE(a_file_path, b_file_path);
}

TEST_F(MetadataPlainRewritableDiskTest, RewriteFileUpdatesSize)
{
    auto metadata = getMetadataStorage("RewriteFileUpdatesSize");
    auto object_storage = getObjectStorage("RewriteFileUpdatesSize");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        size_t file_size = writeObject(object_storage, tx->generateObjectKeyForPath("A/file").serialize(), "test");
        tx->createMetadataFile("A/file", {StoredObject("A/file", "file", file_size)});
        size_t root_file_size = writeObject(object_storage, tx->generateObjectKeyForPath("root_file").serialize(), "test");
        tx->createMetadataFile("root_file", {StoredObject("root_file", "root_file", root_file_size)});
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_EQ(metadata->getFileSize("A/file"), 4u);
    EXPECT_EQ(metadata->getFileSize("root_file"), 4u);

    {
        auto tx = metadata->createTransaction();
        size_t file_size = writeObject(object_storage, tx->generateObjectKeyForPath("A/file").serialize(), "Hello world!");
        tx->createMetadataFile("A/file", {StoredObject("A/file", "file", file_size)});
        size_t root_file_size = writeObject(object_storage, tx->generateObjectKeyForPath("root_file").serialize(), "Hello world!");
        tx->createMetadataFile("root_file", {StoredObject("root_file", "root_file", root_file_size)});
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_EQ(metadata->getFileSize("A/file"), 12u);
    EXPECT_EQ(metadata->getFileSize("root_file"), 12u);

    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("A/file").front().remote_path), "Hello world!");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("root_file").front().remote_path), "Hello world!");
}

TEST_F(MetadataPlainRewritableDiskTest, WriterIgnoresStaleSnapshot)
{
    const std::string test = "WriterIgnoresStaleSnapshot";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    auto write_file = [&](const std::string & path, const std::string & data)
    {
        auto tx = metadata->createTransaction();
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath(path).serialize(), data);
        tx->createMetadataFile(path, {StoredObject(path, path, size)});
        tx->commit(DB::NoCommitOptions{});
    };

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->commit(DB::NoCommitOptions{});
    }
    write_file("A/file", "test");
    write_file("A/removed", "test");

    const auto snapshot_files = std::filesystem::recursive_directory_iterator(fmt::format("./{}", test))
        | std::views::filter([](const auto & inode) { return inode.path().string().ends_with("/__meta/" + PlainRewritableLayout::SNAPSHOT_FILE_NAME); })
        | std::views::transform([](const auto & inode) { return inode.path(); })
        | std::ranges::to<std::vector<std::filesystem::path>>();
    ASSERT_EQ(snapshot_files.size(), 1u);
    const auto stale_snapshot = fmt::format("./{}.stale_snapshot", test);
    std::filesystem::copy_file(snapshot_files.front(), stale_snapshot, std::filesystem::copy_options::overwrite_existing);
    SCOPE_EXIT({ std::filesystem::remove(stale_snapshot); });

    /// The files of `A` change, but its `prefix.path` stays the same.
    write_file("A/file", "Hello world!");
    write_file("A/new", "test");
    {
        auto tx = metadata->createTransaction();
        tx->unlinkFile("A/removed", /*if_exists=*/ false, /*should_remove_objects=*/ true);
        tx->commit(DB::NoCommitOptions{});
    }

    /// Simulate a server that crashed before writing the latest snapshot.
    /// The writer does not read the snapshot, it lists the object storage.
    std::filesystem::copy_file(stale_snapshot, snapshot_files.front(), std::filesystem::copy_options::overwrite_existing);
    metadata = restartMetadataStorage(test);

    EXPECT_EQ(metadata->getFileSize("A/file"), 12u);
    EXPECT_TRUE(metadata->existsFile("A/new"));
    EXPECT_FALSE(metadata->existsFile("A/removed"));
    EXPECT_EQ(sorted(metadata->listDirectory("A")), std::vector<std::string>({"file", "new"}));
}

TEST_F(MetadataPlainRewritableDiskTest, MoveFileUndo)
{
    auto metadata = getMetadataStorage("MoveFileUndo");
    auto object_storage = getObjectStorage("MoveFileUndo");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("A"));
    EXPECT_TRUE(metadata->existsDirectory("B"));

    {
        auto tx = metadata->createTransaction();
        size_t file_size = writeObject(object_storage, tx->generateObjectKeyForPath("A/file").serialize(), "Hello world!");
        tx->createMetadataFile("A/file", {StoredObject("A/file", "file", file_size)});
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsFile("A/file"));

    auto path_1 = metadata->getStorageObjects("A/file").front().remote_path;
    EXPECT_EQ(readObject(object_storage, path_1), "Hello world!");

    {
        auto tx = metadata->createTransaction();
        tx->moveFile("A/file", "B/file");
        tx->moveFile("non-existing", "other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    EXPECT_TRUE(metadata->existsFile("A/file"));

    auto path_2 = metadata->getStorageObjects("A/file").front().remote_path;
    EXPECT_EQ(readObject(object_storage, path_2), "Hello world!");

    EXPECT_EQ(path_1, path_2);
}

TEST_F(MetadataPlainRewritableDiskTest, DirectoryFileNameCollision)
{
    auto metadata = getMetadataStorage("DirectoryFileNameCollision");
    auto object_storage = getObjectStorage("DirectoryFileNameCollision");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->commit(DB::NoCommitOptions{});
    }

    {
        auto tx = metadata->createTransaction();
        size_t b_size = writeObject(object_storage, tx->generateObjectKeyForPath("A/B").serialize(), "Hello world!");
        tx->createMetadataFile("A/B", {StoredObject("A/B", "B", b_size)});
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsDirectory("A/B"));
    EXPECT_TRUE(metadata->existsFile("A/B"));

    {
        auto tx = metadata->createTransaction();
        EXPECT_ANY_THROW(tx->createDirectory("A/B"));
    }

    EXPECT_FALSE(metadata->existsDirectory("A/B"));
    EXPECT_TRUE(metadata->existsFile("A/B"));

    metadata = restartMetadataStorage("DirectoryFileNameCollision");
    EXPECT_FALSE(metadata->existsDirectory("A/B"));
    EXPECT_TRUE(metadata->existsFile("A/B"));
}

TEST_F(MetadataPlainRewritableDiskTest, RemoveRecursiveEmpty)
{
    auto metadata = getMetadataStorage("RemoveRecursiveEmpty");
    auto object_storage = getObjectStorage("RemoveRecursiveEmpty");

    {
        auto tx = metadata->createTransaction();
        tx->removeRecursive("non-existing", /*should_remove_blob=*/nullptr);
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsDirectory("non-existing"));
}

TEST_F(MetadataPlainRewritableDiskTest, RemoteLayout)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("RemoteLayout");
    auto object_storage = getObjectStorage("RemoteLayout");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("A/B");
        tx->commit(DB::NoCommitOptions{});
    }

    std::string a_remote = generateObjectKeyPrefixForDirectoryPath(metadata, "A/");
    EXPECT_EQ(a_remote, "faefxnlkbtfqgxcbfqfjtztsocaqrnqn");
    EXPECT_EQ(generateObjectKeyPrefixForDirectoryPath(metadata, "A/"), a_remote);
    EXPECT_EQ(generateObjectKeyPrefixForDirectoryPath(metadata, "A/"), a_remote);
    EXPECT_EQ(generateObjectKeyPrefixForDirectoryPath(metadata, "A/"), a_remote);

    std::string ab_remote = generateObjectKeyPrefixForDirectoryPath(metadata, "A/B/");
    EXPECT_EQ(ab_remote, "ykwvvchguqasvfnkikaqtiebknfzafwv");
    EXPECT_EQ(generateObjectKeyPrefixForDirectoryPath(metadata, "A/B/"), ab_remote);
    EXPECT_EQ(generateObjectKeyPrefixForDirectoryPath(metadata, "A/B/"), ab_remote);
    EXPECT_EQ(generateObjectKeyPrefixForDirectoryPath(metadata, "A/B/"), ab_remote);

    std::string file_1_remote = generateObjectKeyForPath(metadata, "/A/file_1");
    EXPECT_EQ(file_1_remote, "./RemoteLayout/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/file_1");
    EXPECT_EQ(file_1_remote, fmt::format("./RemoteLayout/{}/file_1", a_remote));

    std::string file_2_remote = generateObjectKeyForPath(metadata, "/A/B/file_2");
    EXPECT_EQ(file_2_remote, "./RemoteLayout/ykwvvchguqasvfnkikaqtiebknfzafwv/file_2");
    EXPECT_EQ(file_2_remote, fmt::format("./RemoteLayout/{}/file_2", ab_remote));

    /// Root files
    EXPECT_EQ(generateObjectKeyForPath(metadata, "root_file"), "./RemoteLayout/__root/root_file");
}

TEST_F(MetadataPlainRewritableDiskTest, RootFiles)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("RootFiles");
    auto object_storage = getObjectStorage("RootFiles");

    {
        auto tx = metadata->createTransaction();
        size_t a_size = writeObject(object_storage, tx->generateObjectKeyForPath("/A").serialize(), "A");
        size_t b_size = writeObject(object_storage, tx->generateObjectKeyForPath("/B").serialize(), "B");
        tx->createMetadataFile("/A", {StoredObject("A", "A", a_size)});
        tx->createMetadataFile("/B", {StoredObject("B", "B", b_size)});
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory(""));
    EXPECT_TRUE(metadata->existsDirectory("/"));
    EXPECT_TRUE(metadata->existsFile("A"));
    EXPECT_TRUE(metadata->existsFile("/A"));
    EXPECT_TRUE(metadata->existsFile("B"));
    EXPECT_TRUE(metadata->existsFile("/B"));

    {
        auto tx = metadata->createTransaction();
        tx->moveFile("/A", "/C");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsFile("A"));
    EXPECT_FALSE(metadata->existsFile("/A"));
    EXPECT_TRUE(metadata->existsFile("C"));
    EXPECT_TRUE(metadata->existsFile("/C"));

    metadata = restartMetadataStorage("RootFiles");

    EXPECT_FALSE(metadata->existsFile("A"));
    EXPECT_FALSE(metadata->existsFile("/A"));
    EXPECT_TRUE(metadata->existsFile("C"));
    EXPECT_TRUE(metadata->existsFile("/C"));

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("X");
        tx->moveFile("/C", "/X/C");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsFile("A"));
    EXPECT_FALSE(metadata->existsFile("/A"));
    EXPECT_TRUE(metadata->existsFile("B"));
    EXPECT_TRUE(metadata->existsFile("/B"));
    EXPECT_FALSE(metadata->existsFile("C"));
    EXPECT_FALSE(metadata->existsFile("/C"));
    EXPECT_TRUE(metadata->existsFile("X/C"));
    EXPECT_TRUE(metadata->existsFile("/X/C"));
    EXPECT_EQ(listAllBlobs("RootFiles"), std::vector<std::string>({
        "./RootFiles/__meta/ykwvvchguqasvfnkikaqtiebknfzafwv/prefix.path",  /// X
        "./RootFiles/__root/B",                                             /// /B
        "./RootFiles/ykwvvchguqasvfnkikaqtiebknfzafwv/C"                    /// X/C
    }));
}

TEST_F(MetadataPlainRewritableDiskTest, RemoveRoot)
{
    auto metadata = getMetadataStorage("RemoveRecursiveRoot");
    auto object_storage = getObjectStorage("RemoveRecursiveRoot");

    {
        auto tx = metadata->createTransaction();
        size_t a_size = writeObject(object_storage, tx->generateObjectKeyForPath("/A").serialize(), "A");
        size_t b_size = writeObject(object_storage, tx->generateObjectKeyForPath("/B").serialize(), "B");
        tx->createMetadataFile("/A", {StoredObject("A", "A", a_size)});
        tx->createMetadataFile("/B", {StoredObject("B", "B", b_size)});
        tx->commit(DB::NoCommitOptions{});
    }

    {
        auto tx = metadata->createTransaction();
        tx->removeDirectory("/");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    EXPECT_EQ(listAllBlobs("RemoveRecursiveRoot"), std::vector<std::string>({
        "./RemoveRecursiveRoot/__root/A",
        "./RemoveRecursiveRoot/__root/B"
    }));

    {
        StoredObjects files_objects;
        files_objects.append_range(metadata->getStorageObjects("/A"));
        files_objects.append_range(metadata->getStorageObjects("/B"));

        auto tx = metadata->createTransaction();
        tx->unlinkFile("/A", /*if_exists=*/false, /*should_remove_objects=*/true);
        tx->unlinkFile("/B", /*if_exists=*/false, /*should_remove_objects=*/true);
        tx->commit(DB::NoCommitOptions{});

        object_storage->removeObjectsIfExist(files_objects);
    }

    EXPECT_EQ(listAllBlobs("RemoveRecursiveRoot"), std::vector<std::string>({}));

    {
        auto tx = metadata->createTransaction();
        tx->removeDirectory("/");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("/"));
    metadata = restartMetadataStorage("RemoveRecursiveRoot");

    {
        auto tx = metadata->createTransaction();
        tx->removeDirectory("/");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("/"));
}

TEST_F(MetadataPlainRewritableDiskTest, UnlinkNonExisting)
{
    auto metadata = getMetadataStorage("UnlinkNonExisting");
    auto object_storage = getObjectStorage("UnlinkNonExisting");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("A/B/C");
        tx->commit(DB::NoCommitOptions{});
    }

    {
        auto tx = metadata->createTransaction();
        tx->unlinkFile("non-existing", /*if_exists=*/false, /*should_remove_objects=*/true);
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    {
        auto tx = metadata->createTransaction();
        tx->unlinkFile("non-existing/A", /*if_exists=*/false, /*should_remove_objects=*/true);
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    {
        auto tx = metadata->createTransaction();
        tx->unlinkFile("A/non-existing", /*if_exists=*/false, /*should_remove_objects=*/true);
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }
}

TEST_F(MetadataPlainRewritableDiskTest, MoveReplaceNonExisting)
{
    auto metadata = getMetadataStorage("MoveNonExisting");
    auto object_storage = getObjectStorage("MoveNonExisting");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("A/B/C");
        tx->commit(DB::NoCommitOptions{});
    }

    {
        auto tx = metadata->createTransaction();
        tx->moveDirectory("non-existing", "other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    {
        auto tx = metadata->createTransaction();
        tx->moveDirectory("non-existing/A", "other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    {
        auto tx = metadata->createTransaction();
        tx->moveDirectory("A/non-existing", "other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    {
        auto tx = metadata->createTransaction();
        tx->moveFile("non-existing", "other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    {
        auto tx = metadata->createTransaction();
        tx->moveFile("non-existing/A", "other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    {
        auto tx = metadata->createTransaction();
        tx->moveFile("A/non-existing", "other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    {
        auto tx = metadata->createTransaction();
        tx->replaceFile("non-existing", "other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    {
        auto tx = metadata->createTransaction();
        tx->replaceFile("non-existing/A", "other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    {
        auto tx = metadata->createTransaction();
        tx->replaceFile("A/non-existing", "other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }
}

TEST_F(MetadataPlainRewritableDiskTest, RemoveNonExisting)
{
    auto metadata = getMetadataStorage("RemoveNonExisting");
    auto object_storage = getObjectStorage("RemoveNonExisting");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("A/B/C");
        tx->commit(DB::NoCommitOptions{});
    }

    {
        auto tx = metadata->createTransaction();
        tx->removeDirectory("non-existing");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    {
        auto tx = metadata->createTransaction();
        tx->removeDirectory("non-existing/A");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    {
        auto tx = metadata->createTransaction();
        tx->removeDirectory("A/non-existing");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    {
        auto tx = metadata->createTransaction();
        tx->removeRecursive("non-existing", /*should_remove_blob=*/nullptr);
        tx->commit(DB::NoCommitOptions{});
    }

    {
        auto tx = metadata->createTransaction();
        tx->removeRecursive("non-existing/A", /*should_remove_blob=*/nullptr);
        tx->commit(DB::NoCommitOptions{});
    }

    {
        auto tx = metadata->createTransaction();
        tx->removeRecursive("A/non-existing", /*should_remove_blob=*/nullptr);
        tx->commit(DB::NoCommitOptions{});
    }
}

TEST_F(MetadataPlainRewritableDiskTest, HardLinkNonExisting)
{
    auto metadata = getMetadataStorage("HardLinkNonExisting");
    auto object_storage = getObjectStorage("HardLinkNonExisting");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("A/B/C");
        tx->commit(DB::NoCommitOptions{});
    }

    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("non-existing", "other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("non-existing/A", "other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("A/non-existing", "other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }
}

TEST_F(MetadataPlainRewritableDiskTest, OperationsNonExisting)
{
    auto metadata = getMetadataStorage("OperationsNonExisting");
    auto object_storage = getObjectStorage("OperationsNonExisting");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("A/B/C");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsFile("non-existing"));
    EXPECT_FALSE(metadata->existsDirectory("non-existing"));
    EXPECT_FALSE(metadata->existsFileOrDirectory("non-existing"));
    EXPECT_FALSE(metadata->existsFile("non-existing/A"));
    EXPECT_FALSE(metadata->existsDirectory("non-existing/A"));
    EXPECT_FALSE(metadata->existsFileOrDirectory("non-existing/A"));
    EXPECT_FALSE(metadata->existsFile("A/non-existing"));
    EXPECT_FALSE(metadata->existsDirectory("A/non-existing"));
    EXPECT_FALSE(metadata->existsFileOrDirectory("A/non-existing"));

    EXPECT_ANY_THROW((void)metadata->getFileSize("non-existing"));
    EXPECT_EQ(metadata->getFileSizeIfExists("non-existing"), std::nullopt);
    EXPECT_ANY_THROW((void)metadata->getFileSize("non-existing/A"));
    EXPECT_EQ(metadata->getFileSizeIfExists("non-existing/A"), std::nullopt);
    EXPECT_ANY_THROW((void)metadata->getFileSize("A/non-existing"));
    EXPECT_EQ(metadata->getFileSizeIfExists("A/non-existing"), std::nullopt);

    EXPECT_EQ(metadata->listDirectory("non-existing"), std::vector<std::string>());
    EXPECT_FALSE(metadata->iterateDirectory("non-existing")->isValid());
    EXPECT_EQ(metadata->listDirectory("non-existing/A"), std::vector<std::string>());
    EXPECT_FALSE(metadata->iterateDirectory("non-existing/A")->isValid());
    EXPECT_EQ(metadata->listDirectory("A/non-existing"), std::vector<std::string>());
    EXPECT_FALSE(metadata->iterateDirectory("A/non-existing")->isValid());

    EXPECT_ANY_THROW((void)metadata->getStorageObjects("non-existing"));
    EXPECT_EQ(metadata->getStorageObjectsIfExist("non-existing"), std::nullopt);
    EXPECT_ANY_THROW((void)metadata->getStorageObjects("non-existing/A"));
    EXPECT_EQ(metadata->getStorageObjectsIfExist("non-existing/A"), std::nullopt);
    EXPECT_ANY_THROW((void)metadata->getStorageObjects("A/non-existing"));
    EXPECT_EQ(metadata->getStorageObjectsIfExist("A/non-existing"), std::nullopt);

    EXPECT_ANY_THROW((void)metadata->getLastModified("non-existing"));
    EXPECT_EQ(metadata->getLastModifiedIfExists("non-existing"), std::nullopt);
    EXPECT_ANY_THROW((void)metadata->getLastModified("non-existing/A"));
    EXPECT_EQ(metadata->getLastModifiedIfExists("non-existing/A"), std::nullopt);
    EXPECT_ANY_THROW((void)metadata->getLastModified("A/non-existing"));
    EXPECT_EQ(metadata->getLastModifiedIfExists("A/non-existing"), std::nullopt);
}

TEST_F(MetadataPlainRewritableDiskTest, CreateFiles)
{
    auto metadata = getMetadataStorage("CreateFiles");
    auto object_storage = getObjectStorage("CreateFiles");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("/A");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("/A"));
    EXPECT_FALSE(metadata->existsFile("/A/f1"));

    {
        auto tx = metadata->createTransaction();
        size_t f1_size = writeObject(object_storage, tx->generateObjectKeyForPath("/A/f1").serialize(), "f1");
        tx->createMetadataFile("/A/f1", {StoredObject("A", "f1", f1_size)});
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsFile("/A/f1"));

    metadata = restartMetadataStorage("CreateFiles");
    EXPECT_TRUE(metadata->existsDirectory("/A"));
    EXPECT_TRUE(metadata->existsFile("/A/f1"));

    /// Some rewrites
    {
        auto tx = metadata->createTransaction();
        size_t size_1 = writeObject(object_storage, tx->generateObjectKeyForPath("/A/f1").serialize(), "Do the impossible, see the invisible");
        tx->createMetadataFile("/A/f1", {StoredObject("B", "f1", size_1)});
        size_t size_2 = writeObject(object_storage, tx->generateObjectKeyForPath("/A/f1").serialize(), "Touch the untouchable, break the unbreakable");
        tx->createMetadataFile("/A/f1", {StoredObject("C", "f1", size_2)});
        size_t size_3 = writeObject(object_storage, tx->generateObjectKeyForPath("/A/f1").serialize(), "Just break the rule, then you see the truth");
        tx->createMetadataFile("/A/f1", {StoredObject("G", "f1", size_3)});
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsFile("/A/f1"));

    metadata = restartMetadataStorage("CreateFiles");
    EXPECT_TRUE(metadata->existsDirectory("/A"));
    EXPECT_TRUE(metadata->existsFile("/A/f1"));

    {
        auto tx = metadata->createTransaction();
        tx->unlinkFile("/A/f1", /*if_exists=*/false, /*should_remove_objects=*/true);
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("/A"));
    EXPECT_FALSE(metadata->existsFile("/A/f1"));

    {
        auto tx = metadata->createTransaction();
        tx->unlinkFile("/A/f1", /*if_exists=*/false, /*should_remove_objects=*/true);
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }
}

TEST_F(MetadataPlainRewritableDiskTest, MoveToExisting)
{
    auto metadata = getMetadataStorage("MoveToExisting");
    auto object_storage = getObjectStorage("MoveToExisting");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("/A");
        tx->createDirectory("/B");
        tx->createDirectory("/B/A");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("/A"));
    EXPECT_TRUE(metadata->existsDirectory("/B"));
    EXPECT_TRUE(metadata->existsDirectory("/B/A"));

    {
        auto tx = metadata->createTransaction();
        tx->moveDirectory("/A", "/B/A");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    EXPECT_TRUE(metadata->existsDirectory("/A"));
    EXPECT_TRUE(metadata->existsDirectory("/B"));
    EXPECT_TRUE(metadata->existsDirectory("/B/A"));
}

TEST_F(MetadataPlainRewritableDiskTest, CreateDirectoryUndo)
{
    auto metadata = getMetadataStorage("CreateDirectoryUndo");
    auto object_storage = getObjectStorage("CreateDirectoryUndo");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("/A");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("/A"));

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("/A/B");
        tx->createDirectory("/A/B");
        tx->createDirectory("/A/B");
        tx->createDirectory("/A/B");
        tx->moveDirectory("non-existing", "other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    EXPECT_TRUE(metadata->existsDirectory("/A"));
    EXPECT_FALSE(metadata->existsDirectory("/A/B"));

    metadata = restartMetadataStorage("CreateDirectoryUndo");
    EXPECT_TRUE(metadata->existsDirectory("/A"));
    EXPECT_FALSE(metadata->existsDirectory("/A/B"));
}

TEST_F(MetadataPlainRewritableDiskTest, CreateHardLink)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("CreateHardLink");
    auto object_storage = getObjectStorage("CreateHardLink");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("/A");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("/A"));

    {
        auto tx = metadata->createTransaction();
        size_t f1_size = writeObject(object_storage, tx->generateObjectKeyForPath("/A/f1").serialize(), "f1");
        tx->createMetadataFile("/A/f1", {StoredObject("f1", "f1", f1_size)});
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsFile("/A/f1"));
    EXPECT_FALSE(metadata->existsFile("/A/f2"));

    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("/A/f1", "A/f2");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsFile("/A/f1"));
    EXPECT_TRUE(metadata->existsFile("/A/f2"));
    EXPECT_EQ(metadata->getHardlinkCount("/A/f1"), 1);
    EXPECT_EQ(metadata->getHardlinkCount("/A/f2"), 1);

    /// The link shares the blob of the original file.
    EXPECT_EQ(metadata->getStorageObjects("/A/f1").front().remote_path, metadata->getStorageObjects("/A/f2").front().remote_path);
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/f2").front().remote_path), "f1");

    metadata = restartMetadataStorage("CreateHardLink");
    EXPECT_TRUE(metadata->existsDirectory("/A"));
    EXPECT_TRUE(metadata->existsFile("/A/f1"));
    EXPECT_TRUE(metadata->existsFile("/A/f2"));
    EXPECT_EQ(metadata->getHardlinkCount("/A/f1"), 1);
    EXPECT_EQ(metadata->getStorageObjects("/A/f1").front().remote_path, metadata->getStorageObjects("/A/f2").front().remote_path);
    EXPECT_EQ(metadata->getFileSize("/A/f2"), 2u);
    EXPECT_EQ(listAllBlobs("CreateHardLink"), std::vector<std::string>({
        "./CreateHardLink/__meta/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/prefix.path",  /// /A, with the explicit file list
        "./CreateHardLink/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/f1",                  /// /A/f1 and /A/f2
    }));

    const auto prefix_path = parsePrefixPath(readObject(object_storage, "./CreateHardLink/__meta/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/prefix.path"));
    EXPECT_TRUE(prefix_path.has_explicit_file_list);
    ASSERT_EQ(prefix_path.files.size(), 2u);
    EXPECT_EQ(prefix_path.files[0].name, "f1");
    EXPECT_EQ(prefix_path.files[0].blob_key, "faefxnlkbtfqgxcbfqfjtztsocaqrnqn/f1");
    EXPECT_EQ(prefix_path.files[1].name, "f2");
    EXPECT_EQ(prefix_path.files[1].blob_key, "faefxnlkbtfqgxcbfqfjtztsocaqrnqn/f1");
}

TEST_F(MetadataPlainRewritableDiskTest, CreateHardLinkUndo)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("CreateHardLinkUndo");
    auto object_storage = getObjectStorage("CreateHardLinkUndo");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("/A");
        tx->commit(DB::NoCommitOptions{});
    }

    {
        auto tx = metadata->createTransaction();
        size_t f1_size = writeObject(object_storage, tx->generateObjectKeyForPath("/A/f1").serialize(), "f1");
        tx->createMetadataFile("/A/f1", {StoredObject("f1", "f1", f1_size)});
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("/A"));
    EXPECT_TRUE(metadata->existsFile("/A/f1"));
    EXPECT_FALSE(metadata->existsFile("/A/f2"));

    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("/A/f1", "A/f2");
        tx->createHardLink("/B/f1", "A/f2");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    EXPECT_EQ(listAllBlobs("CreateHardLinkUndo").size(), 2);
    EXPECT_TRUE(metadata->existsDirectory("/A"));
    EXPECT_TRUE(metadata->existsFile("/A/f1"));
    EXPECT_FALSE(metadata->existsFile("/A/f2"));

    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("/A/f1", "A/f2");
        tx->createHardLink("f1", "f2");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    EXPECT_EQ(listAllBlobs("CreateHardLinkUndo").size(), 2);
    EXPECT_TRUE(metadata->existsDirectory("/A"));
    EXPECT_TRUE(metadata->existsFile("/A/f1"));
    EXPECT_FALSE(metadata->existsFile("/A/f2"));

    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("/A/f1", "A/f2");
        tx->createHardLink("/A/f1", "A/f2");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    metadata = restartMetadataStorage("CreateHardLinkUndo");
    EXPECT_TRUE(metadata->existsDirectory("/A"));
    EXPECT_TRUE(metadata->existsFile("/A/f1"));
    EXPECT_FALSE(metadata->existsFile("/A/f2"));
    EXPECT_EQ(metadata->getHardlinkCount("/A/f1"), 0);
    EXPECT_EQ(listAllBlobs("CreateHardLinkUndo"), std::vector<std::string>({
        "./CreateHardLinkUndo/__meta/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/prefix.path",  /// /A
        "./CreateHardLinkUndo/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/f1",                  /// /A/f1
    }));

    /// The undo has restored the implicit form.
    EXPECT_FALSE(parsePrefixPath(readObject(object_storage, "./CreateHardLinkUndo/__meta/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/prefix.path")).has_explicit_file_list);
}

TEST_F(MetadataPlainRewritableDiskTest, CreateHardLinkRootFiles)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("CreateHardLinkRootFiles");
    auto object_storage = getObjectStorage("CreateHardLinkRootFiles");

    {
        auto tx = metadata->createTransaction();
        size_t f1_size = writeObject(object_storage, tx->generateObjectKeyForPath("f1").serialize(), "f1");
        tx->createMetadataFile("/f1", {StoredObject("f1", "f1", f1_size)});
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsFile("/f1"));

    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("/f1", "/f2");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsFile("/f1"));
    EXPECT_TRUE(metadata->existsFile("/f2"));

    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("/f2", "/f3");
        tx->createHardLink("/f1", "/f2");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    metadata = restartMetadataStorage("CreateHardLinkRootFiles");
    EXPECT_TRUE(metadata->existsFile("/f1"));
    EXPECT_TRUE(metadata->existsFile("/f2"));
    EXPECT_FALSE(metadata->existsFile("/f3"));
    EXPECT_EQ(metadata->getHardlinkCount("/f1"), 1);
    EXPECT_EQ(metadata->getStorageObjects("/f1").front().remote_path, metadata->getStorageObjects("/f2").front().remote_path);
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/f2").front().remote_path), "f1");
    /// The root directory has switched to the explicit file list, stored under the reserved remote path.
    EXPECT_EQ(listAllBlobs("CreateHardLinkRootFiles"), std::vector<std::string>({
        "./CreateHardLinkRootFiles/__meta/__root/prefix.path",
        "./CreateHardLinkRootFiles/__root/f1",
    }));
}

TEST_F(MetadataPlainRewritableDiskTest, MoveVirtual)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("MoveVirtual");
    auto object_storage = getObjectStorage("MoveVirtual");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("/A/B/C/D/E");
        tx->createDirectoryRecursive("/A/B/C/X/Y");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("/A/B/C"));
    EXPECT_TRUE(metadata->existsDirectory("/A/B/C/D"));
    EXPECT_TRUE(metadata->existsDirectory("/A/B/C/X"));

    EXPECT_EQ(listAllBlobs("MoveVirtual"), std::vector<std::string>({
        "./MoveVirtual/__meta/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/prefix.path",
        "./MoveVirtual/__meta/ykwvvchguqasvfnkikaqtiebknfzafwv/prefix.path",
    }));

    {
        auto tx = metadata->createTransaction();
        tx->moveDirectory("/A/B/C", "/A/B/H");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsDirectory("/A/B/C"));
    EXPECT_FALSE(metadata->existsDirectory("/A/B/C/D"));
    EXPECT_FALSE(metadata->existsDirectory("/A/B/C/X"));
    EXPECT_TRUE(metadata->existsDirectory("/A/B/H"));
    EXPECT_TRUE(metadata->existsDirectory("/A/B/H/D"));
    EXPECT_TRUE(metadata->existsDirectory("/A/B/H/X"));

    metadata = restartMetadataStorage("MoveVirtual");
    EXPECT_FALSE(metadata->existsDirectory("/A/B/C"));
    EXPECT_FALSE(metadata->existsDirectory("/A/B/C/D"));
    EXPECT_FALSE(metadata->existsDirectory("/A/B/C/X"));
    EXPECT_TRUE(metadata->existsDirectory("/A/B/H"));
    EXPECT_TRUE(metadata->existsDirectory("/A/B/H/D"));
    EXPECT_TRUE(metadata->existsDirectory("/A/B/H/X"));

    EXPECT_EQ(listAllBlobs("MoveVirtual"), std::vector<std::string>({
        "./MoveVirtual/__meta/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/prefix.path",
        "./MoveVirtual/__meta/ykwvvchguqasvfnkikaqtiebknfzafwv/prefix.path",
    }));
}

TEST_F(MetadataPlainRewritableDiskTest, RemoveRecursiveVirtual)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("RemoveRecursiveVirtual");
    auto object_storage = getObjectStorage("RemoveRecursiveVirtual");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("/A/B/C/D/E");
        tx->createDirectoryRecursive("/A/B/C/X/Y");
        tx->createDirectoryRecursive("/A/B/C/K/L");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("/A/B/C"));
    EXPECT_TRUE(metadata->existsDirectory("/A/B/C/D"));
    EXPECT_TRUE(metadata->existsDirectory("/A/B/C/X"));
    EXPECT_TRUE(metadata->existsDirectory("/A/B/C/K"));

    EXPECT_EQ(listAllBlobs("RemoveRecursiveVirtual"), std::vector<std::string>({
        "./RemoveRecursiveVirtual/__meta/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/prefix.path",
        "./RemoveRecursiveVirtual/__meta/wcageakzukwtfkvkwibqrfhzrrlubsbg/prefix.path",
        "./RemoveRecursiveVirtual/__meta/ykwvvchguqasvfnkikaqtiebknfzafwv/prefix.path",
    }));

    {
        auto tx = metadata->createTransaction();
        tx->removeRecursive("/A/B/C/D", /*should_remove_blob=*/nullptr);
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("/A/B/C"));
    EXPECT_FALSE(metadata->existsDirectory("/A/B/C/D"));
    EXPECT_FALSE(metadata->existsDirectory("/A/B/C/D/E"));
    EXPECT_TRUE(metadata->existsDirectory("/A/B/C/X"));
    EXPECT_TRUE(metadata->existsDirectory("/A/B/C/K"));

    metadata = restartMetadataStorage("RemoveRecursiveVirtual");
    EXPECT_TRUE(metadata->existsDirectory("/A/B/C"));
    EXPECT_FALSE(metadata->existsDirectory("/A/B/C/D"));
    EXPECT_FALSE(metadata->existsDirectory("/A/B/C/D/E"));
    EXPECT_TRUE(metadata->existsDirectory("/A/B/C/X"));
    EXPECT_TRUE(metadata->existsDirectory("/A/B/C/K"));

    EXPECT_EQ(listAllBlobs("RemoveRecursiveVirtual"), std::vector<std::string>({
        "./RemoveRecursiveVirtual/__meta/wcageakzukwtfkvkwibqrfhzrrlubsbg/prefix.path",
        "./RemoveRecursiveVirtual/__meta/ykwvvchguqasvfnkikaqtiebknfzafwv/prefix.path",
    }));

    {
        auto tx = metadata->createTransaction();
        tx->removeRecursive("/A/B/C", /*should_remove_blob=*/nullptr);
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsDirectory("/A/B/C"));
    EXPECT_FALSE(metadata->existsDirectory("/A/B"));

    metadata = restartMetadataStorage("RemoveRecursiveVirtual");
    EXPECT_FALSE(metadata->existsDirectory("/A/B/C"));
    EXPECT_FALSE(metadata->existsDirectory("/A/B"));

    EXPECT_EQ(listAllBlobs("RemoveRecursiveVirtual"), std::vector<std::string>({}));
}

TEST_F(MetadataPlainRewritableDiskTest, VirtualSubpathTrim)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("VirtualSubpathTrim");
    auto object_storage = getObjectStorage("VirtualSubpathTrim");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("/A/B/C");
        tx->createDirectoryRecursive("/A/B/C/D/E");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("/A/B/C"));
    EXPECT_TRUE(metadata->existsDirectory("/A/B/C/D"));
    EXPECT_TRUE(metadata->existsDirectory("/A/B/C/D/E"));

    EXPECT_EQ(listAllBlobs("VirtualSubpathTrim"), std::vector<std::string>({
        "./VirtualSubpathTrim/__meta/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/prefix.path",
        "./VirtualSubpathTrim/__meta/ykwvvchguqasvfnkikaqtiebknfzafwv/prefix.path",
    }));

    {
        auto tx = metadata->createTransaction();
        tx->removeDirectory("/A/B/C/D/E");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("/A/B/C"));
    EXPECT_FALSE(metadata->existsDirectory("/A/B/C/D"));
    EXPECT_FALSE(metadata->existsDirectory("/A/B/C/D/E"));

    metadata = restartMetadataStorage("VirtualSubpathTrim");
    EXPECT_TRUE(metadata->existsDirectory("/A/B/C"));
    EXPECT_FALSE(metadata->existsDirectory("/A/B/C/D"));
    EXPECT_FALSE(metadata->existsDirectory("/A/B/C/D/E"));

    EXPECT_EQ(listAllBlobs("VirtualSubpathTrim"), std::vector<std::string>({
        "./VirtualSubpathTrim/__meta/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/prefix.path",
    }));
}

TEST_F(MetadataPlainRewritableDiskTest, FileRemoteInfo)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("FileRemoteInfo");
    auto object_storage = getObjectStorage("FileRemoteInfo");

    size_t written_bytes = 0;
    time_t now = std::time(nullptr);
    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("/A/B/C");
        tx->commit(DB::NoCommitOptions{});

        tx = metadata->createTransaction();
        written_bytes = writeObject(object_storage, tx->generateObjectKeyForPath("/A/B/C/file").serialize(), "don't stop! don't stop!");
        tx->createMetadataFile("/A/B/C/file", {StoredObject("file", "file", written_bytes)});
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("/A/B/C"));
    EXPECT_TRUE(metadata->existsFile("/A/B/C/file"));
    EXPECT_EQ(metadata->getFileSizeIfExists("/A/B/C/file"), written_bytes);
    EXPECT_EQ(metadata->getFileSize("/A/B/C/file"), written_bytes);
    EXPECT_THAT(metadata->getLastModifiedIfExists("/A/B/C/file")->epochTime(), testing::AllOf(testing::Ge(now - 1), testing::Le(now + 1)));
    EXPECT_THAT(metadata->getLastModifiedIfExists("/A/B/C/file")->epochTime(), testing::AllOf(testing::Ge(now - 1), testing::Le(now + 1)));

    EXPECT_EQ(listAllBlobs("FileRemoteInfo"), std::vector<std::string>({
        "./FileRemoteInfo/__meta/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/prefix.path",
        "./FileRemoteInfo/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/file",
    }));

    std::this_thread::sleep_for(std::chrono::seconds(5));

    metadata = restartMetadataStorage("FileRemoteInfo");
    EXPECT_TRUE(metadata->existsDirectory("/A/B/C"));
    EXPECT_TRUE(metadata->existsFile("/A/B/C/file"));
    EXPECT_EQ(metadata->getFileSizeIfExists("/A/B/C/file"), written_bytes);
    EXPECT_EQ(metadata->getFileSize("/A/B/C/file"), written_bytes);
    EXPECT_THAT(metadata->getLastModifiedIfExists("/A/B/C/file")->epochTime(), testing::AllOf(testing::Ge(now - 1), testing::Le(now + 1)));
    EXPECT_THAT(metadata->getLastModifiedIfExists("/A/B/C/file")->epochTime(), testing::AllOf(testing::Ge(now - 1), testing::Le(now + 1)));
}

TEST_F(MetadataPlainRewritableDiskTest, FileRemoteInfoAfterMove)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("FileRemoteInfoAfterMove");
    auto object_storage = getObjectStorage("FileRemoteInfoAfterMove");

    size_t written_bytes_file = 0;
    size_t written_bytes_tmp = 0;
    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("/A/B/C");
        tx->commit(DB::NoCommitOptions{});

        tx = metadata->createTransaction();
        written_bytes_file = writeObject(object_storage, tx->generateObjectKeyForPath("/A/B/C/file").serialize(), "don't stop! don't stop!");
        tx->createMetadataFile("/A/B/C/file", {StoredObject("file", "file", written_bytes_file)});
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_EQ(metadata->getFileSize("/A/B/C/file"), written_bytes_file);

    {
        auto tx = metadata->createTransaction();
        written_bytes_tmp = writeObject(object_storage, tx->generateObjectKeyForPath("/A/B/C/tmp").serialize(), "stop!");
        tx->createMetadataFile("/A/B/C/tmp", {StoredObject("tmp", "tmp", written_bytes_tmp)});
        tx->replaceFile("/A/B/C/tmp", "/A/B/C/file");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsFile("/A/B/C/file"));
    EXPECT_FALSE(metadata->existsFile("/A/B/C/tmp"));
    EXPECT_NE(written_bytes_file, written_bytes_tmp);
    EXPECT_EQ(metadata->getFileSize("/A/B/C/file"), written_bytes_tmp);
}

TEST_F(MetadataPlainRewritableDiskTest, FileRemoteInfoMoveUndo)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("FileRemoteInfoMoveUndo");
    auto object_storage = getObjectStorage("FileRemoteInfoMoveUndo");

    size_t written_bytes_file = 0;
    size_t written_bytes_tmp = 0;
    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("/A/B/C");
        tx->commit(DB::NoCommitOptions{});

        tx = metadata->createTransaction();
        written_bytes_file = writeObject(object_storage, tx->generateObjectKeyForPath("/A/B/C/file").serialize(), "don't stop! don't stop!");
        tx->createMetadataFile("/A/B/C/file", {StoredObject("file", "file", written_bytes_file)});
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_EQ(metadata->getFileSize("/A/B/C/file"), written_bytes_file);

    {
        auto tx = metadata->createTransaction();
        written_bytes_tmp = writeObject(object_storage, tx->generateObjectKeyForPath("/A/B/C/tmp").serialize(), "stop!");
        tx->createMetadataFile("/A/B/C/tmp", {StoredObject("tmp", "tmp", written_bytes_tmp)});
        tx->replaceFile("/A/B/C/tmp", "/A/B/C/file");
        tx->moveFile("non-existing", "non-existing");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    EXPECT_TRUE(metadata->existsFile("/A/B/C/file"));
    EXPECT_FALSE(metadata->existsFile("/A/B/C/tmp"));
    EXPECT_EQ(metadata->getFileSize("/A/B/C/file"), written_bytes_file);

    auto content = readObject(object_storage, metadata->getStorageObjects("/A/B/C/file").front().remote_path);
    EXPECT_EQ(content, "don't stop! don't stop!");

    EXPECT_EQ(listAllBlobs("FileRemoteInfoMoveUndo"), std::vector<std::string>({
        "./FileRemoteInfoMoveUndo/__meta/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/prefix.path",
        "./FileRemoteInfoMoveUndo/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/file",
        "./FileRemoteInfoMoveUndo/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/tmp",
    }));
}

TEST_F(MetadataPlainRewritableDiskTest, OwnChangesVisibility)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("OwnChangesVisibility");
    auto object_storage = getObjectStorage("OwnChangesVisibility");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("/A/B/C");
        size_t written_bytes = writeObject(object_storage, tx->generateObjectKeyForPath("/A/B/C/file").serialize(), "finally!");
        tx->createMetadataFile("/A/B/C/file", {StoredObject("file", "file", written_bytes)});
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("/A/B/C"));
    EXPECT_TRUE(metadata->existsFile("/A/B/C/file"));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/B/C/file").front().remote_path), "finally!");

    EXPECT_EQ(listAllBlobs("OwnChangesVisibility"), std::vector<std::string>({
        "./OwnChangesVisibility/__meta/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/prefix.path",
        "./OwnChangesVisibility/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/file",
    }));

    metadata = restartMetadataStorage("OwnChangesVisibility");
    EXPECT_TRUE(metadata->existsDirectory("/A/B/C"));
    EXPECT_TRUE(metadata->existsFile("/A/B/C/file"));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/B/C/file").front().remote_path), "finally!");
}

TEST_F(MetadataPlainRewritableDiskTest, UncommittedMove)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("UncommittedMove");
    auto object_storage = getObjectStorage("UncommittedMove");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("/A/B/C");
        tx->createDirectoryRecursive("/X/Y/Z");
        size_t written_bytes = writeObject(object_storage, tx->generateObjectKeyForPath("/A/B/C/file").serialize(), "finally!");
        tx->createMetadataFile("/A/B/C/file", {StoredObject("file", "file", written_bytes)});
        tx->moveFile("/A/B/C/file", "/X/Y/Z/file");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("/A/B/C"));
    EXPECT_TRUE(metadata->existsDirectory("/X/Y/Z"));
    EXPECT_FALSE(metadata->existsFile("/A/B/C/file"));
    EXPECT_TRUE(metadata->existsFile("/X/Y/Z/file"));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/X/Y/Z/file").front().remote_path), "finally!");

    EXPECT_EQ(listAllBlobs("UncommittedMove"), std::vector<std::string>({
        "./UncommittedMove/__meta/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/prefix.path",
        "./UncommittedMove/__meta/ykwvvchguqasvfnkikaqtiebknfzafwv/prefix.path",
        "./UncommittedMove/ykwvvchguqasvfnkikaqtiebknfzafwv/file"
    }));

    metadata = restartMetadataStorage("UncommittedMove");
    EXPECT_TRUE(metadata->existsDirectory("/A/B/C"));
    EXPECT_TRUE(metadata->existsDirectory("/X/Y/Z"));
    EXPECT_FALSE(metadata->existsFile("/A/B/C/file"));
    EXPECT_TRUE(metadata->existsFile("/X/Y/Z/file"));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/X/Y/Z/file").front().remote_path), "finally!");
}

TEST_F(MetadataPlainRewritableDiskTest, UncommittedHardlink)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("UncommittedHardlink");
    auto object_storage = getObjectStorage("UncommittedHardlink");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("/A/B/C");
        tx->createDirectoryRecursive("/X/Y/Z");
        size_t written_bytes = writeObject(object_storage, tx->generateObjectKeyForPath("/A/B/C/file").serialize(), "finally!");
        tx->createMetadataFile("/A/B/C/file", {StoredObject("file", "file", written_bytes)});
        tx->createHardLink("/A/B/C/file", "/X/Y/Z/file");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("/A/B/C"));
    EXPECT_TRUE(metadata->existsDirectory("/X/Y/Z"));
    EXPECT_TRUE(metadata->existsFile("/A/B/C/file"));
    EXPECT_TRUE(metadata->existsFile("/X/Y/Z/file"));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/B/C/file").front().remote_path), "finally!");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/X/Y/Z/file").front().remote_path), "finally!");

    EXPECT_EQ(listAllBlobs("UncommittedHardlink"), std::vector<std::string>({
        "./UncommittedHardlink/__meta/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/prefix.path",
        "./UncommittedHardlink/__meta/ykwvvchguqasvfnkikaqtiebknfzafwv/prefix.path",
        "./UncommittedHardlink/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/file",
    }));

    metadata = restartMetadataStorage("UncommittedHardlink");
    EXPECT_TRUE(metadata->existsDirectory("/A/B/C"));
    EXPECT_TRUE(metadata->existsDirectory("/X/Y/Z"));
    EXPECT_TRUE(metadata->existsFile("/A/B/C/file"));
    EXPECT_TRUE(metadata->existsFile("/X/Y/Z/file"));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/B/C/file").front().remote_path), "finally!");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/X/Y/Z/file").front().remote_path), "finally!");
    EXPECT_EQ(metadata->getHardlinkCount("/X/Y/Z/file"), 1);
}

TEST_F(MetadataPlainRewritableDiskTest, UncommittedHardlinkUndo)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("UncommittedHardlinkUndo");
    auto object_storage = getObjectStorage("UncommittedHardlinkUndo");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("/A/B/C");
        tx->createDirectoryRecursive("/X/Y/Z");
        size_t written_bytes = writeObject(object_storage, tx->generateObjectKeyForPath("/A/B/C/file").serialize(), "finally!");
        tx->createMetadataFile("/A/B/C/file", {StoredObject("file", "file", written_bytes)});
        tx->createHardLink("/A/B/C/file", "/X/Y/Z/file");
        tx->moveFile("non-existing", "other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    EXPECT_FALSE(metadata->existsDirectory("/A/B/C"));
    EXPECT_FALSE(metadata->existsDirectory("/X/Y/Z"));
    EXPECT_EQ(listAllBlobs("UncommittedHardlinkUndo"), std::vector<std::string>({
        "./UncommittedHardlinkUndo/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/file",
    }));

    metadata = restartMetadataStorage("UncommittedHardlinkUndo");
    EXPECT_FALSE(metadata->existsDirectory("/A/B/C"));
    EXPECT_FALSE(metadata->existsDirectory("/X/Y/Z"));
}

TEST_F(MetadataPlainRewritableDiskTest, UncommittedDirectoryMoves)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("UncommittedDirectoryMoves");
    auto object_storage = getObjectStorage("UncommittedDirectoryMoves");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("/A/B/C");

        writeObject(object_storage, tx->generateObjectKeyForPath("/A/B/C/file").serialize(), "1");
        tx->createMetadataFile("/A/B/C/file", {StoredObject("file", "file", 1)});

        tx->moveDirectory("/A/B/C", "/A/B/D");
        tx->createDirectory("/A/B/C");

        writeObject(object_storage, tx->generateObjectKeyForPath("/A/B/C/file").serialize(), "2");
        tx->createMetadataFile("/A/B/C/file", {StoredObject("file", "file", 1)});

        writeObject(object_storage, tx->generateObjectKeyForPath("/A/B/D/file_2").serialize(), "3");
        tx->createMetadataFile("/A/B/D/file_2", {StoredObject("file_2", "file_2", 1)});

        tx->moveDirectory("/A/B/D", "/A/B/C/X");
        tx->createDirectory("/A/B/C/X/Y");

        writeObject(object_storage, tx->generateObjectKeyForPath("/A/B/C/X/Y/file").serialize(), "4");
        tx->createMetadataFile("/A/B/C/X/Y/file", {StoredObject("file", "file", 1)});

        writeObject(object_storage, tx->generateObjectKeyForPath("/A/B/C/X/file_3").serialize(), "5");
        tx->createMetadataFile("/A/B/C/X/file_3", {StoredObject("file_3", "file_3", 1)});

        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_EQ(listAllBlobs("UncommittedDirectoryMoves"), std::vector<std::string>({
        "./UncommittedDirectoryMoves/__meta/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/prefix.path",  /// /A/B/C/X
        "./UncommittedDirectoryMoves/__meta/wcageakzukwtfkvkwibqrfhzrrlubsbg/prefix.path",  /// /A/B/C
        "./UncommittedDirectoryMoves/__meta/ykwvvchguqasvfnkikaqtiebknfzafwv/prefix.path",  /// /A/B/C/X/Y
        "./UncommittedDirectoryMoves/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/file",                /// /A/B/C/X/file
        "./UncommittedDirectoryMoves/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/file_2",              /// /A/B/C/X/file_2
        "./UncommittedDirectoryMoves/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/file_3",              /// /A/B/C/X/file_3
        "./UncommittedDirectoryMoves/wcageakzukwtfkvkwibqrfhzrrlubsbg/file",                /// /A/B/C/file
        "./UncommittedDirectoryMoves/ykwvvchguqasvfnkikaqtiebknfzafwv/file",                /// /A/B/C/X/Y/file
    }));

    EXPECT_EQ(sorted(metadata->listDirectory("/")), std::vector<std::string>({"A"}));
    EXPECT_EQ(sorted(metadata->listDirectory("/A")), std::vector<std::string>({"B"}));
    EXPECT_EQ(sorted(metadata->listDirectory("/A/B")), std::vector<std::string>({"C"}));
    EXPECT_EQ(sorted(metadata->listDirectory("/A/B/C")), std::vector<std::string>({"X", "file"}));
    EXPECT_EQ(sorted(metadata->listDirectory("/A/B/C/X")), std::vector<std::string>({"Y", "file", "file_2", "file_3"}));
    EXPECT_EQ(sorted(metadata->listDirectory("/A/B/C/X/Y")), std::vector<std::string>({"file"}));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/B/C/X/file").front().remote_path), "1");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/B/C/file").front().remote_path), "2");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/B/C/X/file_2").front().remote_path), "3");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/B/C/X/Y/file").front().remote_path), "4");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/B/C/X/file_3").front().remote_path), "5");

    metadata = restartMetadataStorage("UncommittedDirectoryMoves");
    EXPECT_EQ(sorted(metadata->listDirectory("/")), std::vector<std::string>({"A"}));
    EXPECT_EQ(sorted(metadata->listDirectory("/A")), std::vector<std::string>({"B"}));
    EXPECT_EQ(sorted(metadata->listDirectory("/A/B")), std::vector<std::string>({"C"}));
    EXPECT_EQ(sorted(metadata->listDirectory("/A/B/C")), std::vector<std::string>({"X", "file"}));
    EXPECT_EQ(sorted(metadata->listDirectory("/A/B/C/X")), std::vector<std::string>({"Y", "file", "file_2", "file_3"}));
    EXPECT_EQ(sorted(metadata->listDirectory("/A/B/C/X/Y")), std::vector<std::string>({"file"}));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/B/C/X/file").front().remote_path), "1");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/B/C/file").front().remote_path), "2");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/B/C/X/file_2").front().remote_path), "3");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/B/C/X/Y/file").front().remote_path), "4");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/B/C/X/file_3").front().remote_path), "5");
}

TEST_F(MetadataPlainRewritableDiskTest, CreateDirectoryFromVirtualNode)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("CreateDirectoryFromVirtualNode");
    auto object_storage = getObjectStorage("CreateDirectoryFromVirtualNode");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("/A/B/C");
        tx->commit(DB::NoCommitOptions{});

        tx = metadata->createTransaction();
        auto size_bytes = writeObject(object_storage, tx->generateObjectKeyForPath("/A/B/file").serialize(), "I'm real");
        tx->createMetadataFile("/A/B/file", {StoredObject("/A/B/file", "file", size_bytes)});
        tx->commit(DB::NoCommitOptions{});
    }
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/B/file").front().remote_path), "I'm real");

    EXPECT_EQ(
        listAllBlobs("CreateDirectoryFromVirtualNode"),
        std::vector<std::string>({
            "./CreateDirectoryFromVirtualNode/__meta/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/prefix.path",
            "./CreateDirectoryFromVirtualNode/__meta/ykwvvchguqasvfnkikaqtiebknfzafwv/prefix.path",
            "./CreateDirectoryFromVirtualNode/ykwvvchguqasvfnkikaqtiebknfzafwv/file",
        }));
}

TEST_F(MetadataPlainRewritableDiskTest, MoveAndHardLinkIntoVirtualDirectory)
{
    for (const bool enabled : {true, false})
    {
        hard_links_enabled = enabled;
        const std::string test = enabled ? "MoveAndHardLinkIntoVirtualDirectory" : "MoveAndHardLinkIntoVirtualDirectoryWithoutHardLinks";
        auto metadata = getMetadataStorage(test);
        auto object_storage = getObjectStorage(test);

        /// `A` and `C` exist only as the parents of `A/B` and `C/D`.
        {
            auto tx = metadata->createTransaction();
            tx->createDirectoryRecursive("A/B");
            tx->createDirectoryRecursive("C/D");
            for (const std::string path : {"A/B/f", "C/D/f"})
            {
                const auto key = tx->generateObjectKeyForPath(path).serialize();
                size_t size = writeObject(object_storage, key, "data");
                tx->createMetadataFile(path, {StoredObject(key, path, size)});
            }
            tx->commit(DB::NoCommitOptions{});
        }

        {
            auto tx = metadata->createTransaction();
            tx->replaceFile("A/B/f", "A/f");
            tx->commit(DB::NoCommitOptions{});
        }

        {
            auto tx = metadata->createTransaction();
            tx->createHardLink("C/D/f", "C/g");
            tx->commit(DB::NoCommitOptions{});
        }

        metadata = restartMetadataStorage(test);
        EXPECT_FALSE(metadata->existsFile("A/B/f"));
        EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("A/f").front().remote_path), "data");
        EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("C/g").front().remote_path), "data");
        EXPECT_TRUE(metadata->existsDirectory("A/B"));
    }
}

TEST_F(MetadataPlainRewritableDiskTest, MoveAndCopyIntoReplacedVirtualDirectory)
{
    const std::string test = "MoveAndCopyIntoReplacedVirtualDirectory";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    /// `Y` gets the explicit form while hard links are enabled; `C` exists only as the parent of `C/D`.
    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("X");
        tx->createDirectory("Y");
        tx->createDirectoryRecursive("C/D");
        for (const std::string path : {"X/f", "X/m"})
        {
            size_t size = writeObject(object_storage, tx->generateObjectKeyForPath(path).serialize(), "data");
            tx->createMetadataFile(path, {StoredObject(path, path, size)});
        }
        tx->createHardLink("X/f", "Y/f");
        tx->commit(DB::NoCommitOptions{});
    }

    hard_links_enabled = false;
    metadata = restartMetadataStorage(test);

    /// A move and a copy are planned into `C` as an implicit directory, then `C` is replaced by one in the explicit form.
    auto tx_move = metadata->createTransaction();
    tx_move->moveFile("X/m", "C/m");
    auto tx_copy = metadata->createTransaction();
    tx_copy->createHardLink("X/f", "C/g");

    {
        auto tx = metadata->createTransaction();
        tx->removeRecursive("C", /*should_remove_blob=*/nullptr);
        tx->moveDirectory("Y", "C");
        tx->commit(DB::NoCommitOptions{});
    }

    for (auto * tx : {tx_move.get(), tx_copy.get()})
    {
        try
        {
            tx->commit(DB::NoCommitOptions{});
            FAIL() << "A transaction planned for the virtual directory was committed into its replacement";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::DIRECTORY_ALREADY_EXISTS) << e.message();
        }
    }

    EXPECT_TRUE(metadata->existsFile("X/m"));
    EXPECT_FALSE(metadata->existsFile("C/m"));
    EXPECT_FALSE(metadata->existsFile("C/g"));
    EXPECT_TRUE(metadata->existsFile("C/f"));
}

TEST_F(MetadataPlainRewritableDiskTest, UnlinkUndoInCaseOfNetworkError)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("UnlinkUndoInCaseOfNetworkError");
    auto object_storage = getObjectStorage("UnlinkUndoInCaseOfNetworkError");

    {
        auto tx = metadata->createTransaction();

        tx->createDirectory("/A");
        auto size_bytes = writeObject(object_storage, tx->generateObjectKeyForPath("/A/file").serialize(), "This is San Francisco, city of stile disco");
        tx->createMetadataFile("/A/file", {StoredObject("/A/file", "file", size_bytes)});

        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/file").front().remote_path), "This is San Francisco, city of stile disco");

    {
        FailPointInjection::enableFailPoint("local_object_storage_network_error_during_remove");

        auto tx = metadata->createTransaction();
        tx->unlinkFile("/A/file", /*if_exists=*/false, /*should_remove_objects=*/true);
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/file").front().remote_path), "This is San Francisco, city of stile disco");
}

TEST_F(MetadataPlainRewritableDiskTest, TestComplexUnlink)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("TestComplexUnlink");
    auto object_storage = getObjectStorage("TestComplexUnlink");

    {
        auto tx = metadata->createTransaction();
        tx->unlinkFile("file", /*if_exists=*/true, /*should_remove_objects=*/true);
        tx->createMetadataFile("file", {DB::StoredObject("key", "file", 1)});
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsFile("file"));
}

TEST_F(MetadataPlainRewritableDiskTest, CreateExistingDirectory)
{
    auto metadata = getMetadataStorage("CreateExistingDirectory");
    auto object_storage = getObjectStorage("CreateExistingDirectory");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("A/B/C");
        tx->commit(DB::NoCommitOptions{});
    }

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A/B/C");
        size_t file_size = writeObject(object_storage, tx->generateObjectKeyForPath("A/B/C/file").serialize(), "1");
        tx->createMetadataFile("A/B/C/file", {StoredObject("A/B/C/file", "file", file_size)});
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsFile("A/B/C/file"));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("A/B/C/file").front().remote_path), "1");

    metadata = restartMetadataStorage("CreateExistingDirectory");
    EXPECT_TRUE(metadata->existsFile("A/B/C/file"));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("A/B/C/file").front().remote_path), "1");
}

TEST_F(MetadataPlainRewritableDiskTest, RecreateDirectoryInSameTransaction)
{
    auto metadata = getMetadataStorage("RecreateDirectoryInSameTransaction");
    auto object_storage = getObjectStorage("RecreateDirectoryInSameTransaction");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("A/B/C");
        tx->commit(DB::NoCommitOptions{});
    }

    auto old_prefix = generateObjectKeyPrefixForDirectoryPath(metadata, "A/B/C/");

    {
        auto tx = metadata->createTransaction();
        tx->moveDirectory("A/B/C", "A/B/D");
        tx->createDirectory("A/B/C");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(metadata->existsDirectory("A/B/C"));
    EXPECT_TRUE(metadata->existsDirectory("A/B/D"));
    EXPECT_EQ(generateObjectKeyPrefixForDirectoryPath(metadata, "A/B/D/"), old_prefix);
    EXPECT_NE(generateObjectKeyPrefixForDirectoryPath(metadata, "A/B/C/"), old_prefix);
}

TEST_F(MetadataPlainRewritableDiskTest, TransactionViewAfterMove)
{
    auto metadata = getMetadataStorage("TransactionViewAfterMove");
    auto object_storage = getObjectStorage("TransactionViewAfterMove");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->commit(DB::NoCommitOptions{});
    }

    auto a_prefix = generateObjectKeyPrefixForDirectoryPath(metadata, "A/");

    /// Creating the destination of an earlier move must be an idempotent no-op.
    {
        auto tx = metadata->createTransaction();
        tx->moveDirectory("A", "B");
        tx->createDirectory("B");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsDirectory("A"));
    EXPECT_TRUE(metadata->existsDirectory("B"));
    EXPECT_EQ(generateObjectKeyPrefixForDirectoryPath(metadata, "B/"), a_prefix);

    /// A path restored within the same transaction must be usable again.
    {
        auto tx = metadata->createTransaction();
        tx->moveDirectory("B", "A");
        tx->moveDirectory("A", "B");
        tx->createDirectory("B");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsDirectory("A"));
    EXPECT_TRUE(metadata->existsDirectory("B"));
    EXPECT_EQ(generateObjectKeyPrefixForDirectoryPath(metadata, "B/"), a_prefix);

    metadata = restartMetadataStorage("TransactionViewAfterMove");
    EXPECT_FALSE(metadata->existsDirectory("A"));
    EXPECT_TRUE(metadata->existsDirectory("B"));
    EXPECT_EQ(generateObjectKeyPrefixForDirectoryPath(metadata, "B/"), a_prefix);
}

TEST_F(MetadataPlainRewritableDiskTest, ConcurrentCreateUnderMovedDirectory)
{
    auto metadata = getMetadataStorage("ConcurrentCreateUnderMovedDirectory");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->commit(DB::NoCommitOptions{});
    }

    /// The move relocates the subtree as of the commit time: a directory committed
    /// concurrently under the source serializes before the move and travels with it.
    auto tx1 = metadata->createTransaction();
    tx1->moveDirectory("A", "B");

    {
        auto tx2 = metadata->createTransaction();
        tx2->createDirectory("A/C");
        tx2->commit(DB::NoCommitOptions{});
    }

    tx1->commit(DB::NoCommitOptions{});

    EXPECT_FALSE(metadata->existsDirectory("A"));
    EXPECT_TRUE(metadata->existsDirectory("B"));
    EXPECT_TRUE(metadata->existsDirectory("B/C"));

    metadata = restartMetadataStorage("ConcurrentCreateUnderMovedDirectory");
    EXPECT_FALSE(metadata->existsDirectory("A"));
    EXPECT_TRUE(metadata->existsDirectory("B/C"));
}

TEST_F(MetadataPlainRewritableDiskTest, ConcurrentRecreateUnderUnlinkFile)
{
    auto metadata = getMetadataStorage("ConcurrentRecreateUnderUnlinkFile");
    auto object_storage = getObjectStorage("ConcurrentRecreateUnderUnlinkFile");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("A/file").serialize(), "Old content");
        tx->createMetadataFile("A/file", {StoredObject("A/file", "file", size)});
        tx->commit(DB::NoCommitOptions{});
    }

    /// The unlink must not remove a file this transaction never observed.
    auto tx1 = metadata->createTransaction();
    tx1->unlinkFile("A/file", /*if_exists=*/true, /*should_remove_objects=*/true);

    {
        auto tx2 = metadata->createTransaction();
        tx2->removeRecursive("A", /*should_remove_blob=*/nullptr);
        tx2->createDirectory("A");
        size_t size = writeObject(object_storage, tx2->generateObjectKeyForPath("A/file").serialize(), "New content");
        tx2->createMetadataFile("A/file", {StoredObject("A/file", "file", size)});
        tx2->commit(DB::NoCommitOptions{});
    }

    EXPECT_ANY_THROW(tx1->commit(DB::NoCommitOptions{}));

    EXPECT_TRUE(metadata->existsFile("A/file"));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("A/file").front().remote_path), "New content");
}

TEST_F(MetadataPlainRewritableDiskTest, SnapshotDecisionPreservedOnConcurrentChange)
{
    auto metadata = getMetadataStorage("SnapshotDecisionPreservedOnConcurrentChange");

    auto tx1 = metadata->createTransaction();
    tx1->removeRecursive("X", /*should_remove_blob=*/nullptr);

    {
        auto tx2 = metadata->createTransaction();
        tx2->createDirectory("X");
        tx2->commit(DB::NoCommitOptions{});
    }

    tx1->commit(DB::NoCommitOptions{});
    EXPECT_FALSE(metadata->existsDirectory("X"));
}

TEST_F(MetadataPlainRewritableDiskTest, ConcurrentCreateUnderUnlinkFile)
{
    auto metadata = getMetadataStorage("ConcurrentCreateUnderUnlinkFile");
    auto object_storage = getObjectStorage("ConcurrentCreateUnderUnlinkFile");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->commit(DB::NoCommitOptions{});
    }

    /// The unlink removes the file as of the commit time: a file committed
    /// concurrently serializes before the unlink and gets removed by it.
    auto tx1 = metadata->createTransaction();
    tx1->unlinkFile("A/file", /*if_exists=*/false, /*should_remove_objects=*/true);

    {
        auto tx2 = metadata->createTransaction();
        size_t size = writeObject(object_storage, tx2->generateObjectKeyForPath("A/file").serialize(), "New content");
        tx2->createMetadataFile("A/file", {StoredObject("A/file", "file", size)});
        tx2->commit(DB::NoCommitOptions{});
    }

    tx1->commit(DB::NoCommitOptions{});

    EXPECT_FALSE(metadata->existsFile("A/file"));
    EXPECT_TRUE(metadata->existsDirectory("A"));
}

TEST_F(MetadataPlainRewritableDiskTest, ConcurrentRemoveOfMoveTarget)
{
    auto metadata = getMetadataStorage("ConcurrentRemoveOfMoveTarget");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        tx->commit(DB::NoCommitOptions{});
    }

    auto tx1 = metadata->createTransaction();
    tx1->moveDirectory("A", "B");

    {
        auto tx2 = metadata->createTransaction();
        tx2->removeDirectory("B");
        tx2->commit(DB::NoCommitOptions{});
    }

    tx1->commit(DB::NoCommitOptions{});

    EXPECT_FALSE(metadata->existsDirectory("A"));
    EXPECT_TRUE(metadata->existsDirectory("B"));
}

TEST_F(MetadataPlainRewritableDiskTest, ConcurrentCreateDirectory)
{
    auto metadata = getMetadataStorage("ConcurrentCreateDirectory");

    /// Regression test for https://github.com/ClickHouse/ClickHouse/issues/111289
    auto tx1 = metadata->createTransaction();
    tx1->createDirectoryRecursive("A");

    {
        auto tx2 = metadata->createTransaction();
        tx2->createDirectoryRecursive("A");
        tx2->commit(DB::NoCommitOptions{});
    }

    auto remote_prefix = generateObjectKeyPrefixForDirectoryPath(metadata, "A/");
    tx1->commit(DB::NoCommitOptions{});

    EXPECT_TRUE(metadata->existsDirectory("A"));
    EXPECT_EQ(generateObjectKeyPrefixForDirectoryPath(metadata, "A/"), remote_prefix);
    EXPECT_EQ(listAllBlobs("ConcurrentCreateDirectory").size(), 1);

    metadata = restartMetadataStorage("ConcurrentCreateDirectory");
    EXPECT_TRUE(metadata->existsDirectory("A"));
    EXPECT_EQ(generateObjectKeyPrefixForDirectoryPath(metadata, "A/"), remote_prefix);
}

TEST_F(MetadataPlainRewritableDiskTest, HardLinkAcrossDirectories)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("HardLinkAcrossDirectories");
    auto object_storage = getObjectStorage("HardLinkAcrossDirectories");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("A/f1").serialize(), "shared");
        tx->createMetadataFile("A/f1", {StoredObject("f1", "f1", size)});
        size_t size_own = writeObject(object_storage, tx->generateObjectKeyForPath("B/own").serialize(), "own");
        tx->createMetadataFile("B/own", {StoredObject("own", "own", size_own)});
        tx->commit(DB::NoCommitOptions{});
    }

    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("A/f1", "B/f1");
        tx->commit(DB::NoCommitOptions{});
    }

    const auto shared_remote_path = metadata->getStorageObjects("A/f1").front().remote_path;
    EXPECT_EQ(shared_remote_path, metadata->getStorageObjects("B/f1").front().remote_path);
    EXPECT_EQ(metadata->getHardlinkCount("A/f1"), 1);
    EXPECT_EQ(metadata->getHardlinkCount("B/f1"), 1);
    EXPECT_EQ(metadata->getHardlinkCount("B/own"), 0);

    /// The source directory keeps the implicit form, the target directory lists its files explicitly.
    EXPECT_FALSE(parsePrefixPath(readObject(object_storage, createMetadataObjectPath(metadata, "A"))).has_explicit_file_list);
    const auto b_prefix_path = parsePrefixPath(readObject(object_storage, createMetadataObjectPath(metadata, "B")));
    EXPECT_TRUE(b_prefix_path.has_explicit_file_list);
    ASSERT_EQ(b_prefix_path.files.size(), 2u);
    EXPECT_EQ(b_prefix_path.files[0].name, "f1");
    EXPECT_EQ(b_prefix_path.files[0].blob_key, generateObjectKeyPrefixForDirectoryPath(metadata, "A") + "/f1");
    EXPECT_EQ(b_prefix_path.files[0].bytes_size, 6u);
    EXPECT_EQ(b_prefix_path.files[1].name, "own");
    EXPECT_EQ(b_prefix_path.files[1].blob_key, generateObjectKeyPrefixForDirectoryPath(metadata, "B") + "/own");
    EXPECT_EQ(b_prefix_path.files[1].bytes_size, 3u);

    metadata = restartMetadataStorage("HardLinkAcrossDirectories");
    EXPECT_EQ(sorted(metadata->listDirectory("A")), std::vector<std::string>({"f1"}));
    EXPECT_EQ(sorted(metadata->listDirectory("B")), std::vector<std::string>({"f1", "own"}));
    EXPECT_EQ(metadata->getStorageObjects("B/f1").front().remote_path, shared_remote_path);
    EXPECT_EQ(metadata->getFileSize("B/f1"), 6u);
    EXPECT_EQ(metadata->getFileSize("B/own"), 3u);
    EXPECT_EQ(metadata->getHardlinkCount("A/f1"), 1);
    EXPECT_EQ(metadata->getHardlinkCount("B/own"), 0);
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "shared");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/own").front().remote_path), "own");
}

TEST_F(MetadataPlainRewritableDiskTest, SnapshotKeepsExplicitFileList)
{
    const std::string test = "SnapshotKeepsExplicitFileList";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("A/f1").serialize(), "shared");
        tx->createMetadataFile("A/f1", {StoredObject("f1", "f1", size)});
        size_t size_own = writeObject(object_storage, tx->generateObjectKeyForPath("B/own").serialize(), "own");
        tx->createMetadataFile("B/own", {StoredObject("own", "own", size_own)});
        tx->commit(DB::NoCommitOptions{});
    }

    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("A/f1", "B/f1");
        tx->commit(DB::NoCommitOptions{});
    }

    /// The explicit list of the files of the moved directory is in the snapshot,
    /// although the blob of the hard link is not under the prefix of the directory.
    {
        auto tx = metadata->createTransaction();
        tx->moveDirectory("B", "C");
        tx->commit(DB::NoCommitOptions{});
    }

    const auto shared_remote_path = metadata->getStorageObjects("A/f1").front().remote_path;

    auto reader_storage = std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings("reader", object_storage->getCommonKeyPrefix(), /*read_only_=*/ true));
    MetadataStorageFromPlainRewritableObjectStorage reader(reader_storage, "", hard_links_enabled);
    EXPECT_EQ(sorted(reader.listDirectory("A")), std::vector<std::string>({"f1"}));
    EXPECT_EQ(sorted(reader.listDirectory("C")), std::vector<std::string>({"f1", "own"}));
    EXPECT_EQ(reader.getStorageObjects("C/f1").front().remote_path, shared_remote_path);
    EXPECT_EQ(reader.getFileSize("C/f1"), 6u);
    EXPECT_EQ(reader.getHardlinkCount("A/f1"), 1);
    EXPECT_EQ(reader.getHardlinkCount("C/f1"), 1);
    EXPECT_EQ(reader.getHardlinkCount("C/own"), 0);
    EXPECT_EQ(readObject(object_storage, reader.getStorageObjects("C/f1").front().remote_path), "shared");
    EXPECT_EQ(readObject(object_storage, reader.getStorageObjects("C/own").front().remote_path), "own");
}

TEST_F(MetadataPlainRewritableDiskTest, ReaderTrustsSnapshot)
{
    class CountingStorage : public LocalObjectStorage
    {
    public:
        using LocalObjectStorage::LocalObjectStorage;
        mutable std::atomic<size_t> reads = 0;
        /// The listing of the markers of unfinished operations, which a reader of the snapshot does on every load, is not counted.
        mutable std::atomic<size_t> listings = 0;
        mutable std::atomic<size_t> marker_listings = 0;

        std::unique_ptr<ReadBufferFromFileBase> readObject(
            const StoredObject & object, const ReadSettings & settings, std::optional<size_t> hint,
            bool external_buffer, bool restrict_seek) const override
        {
            ++reads;
            return LocalObjectStorage::readObject(object, settings, hint, external_buffer, restrict_seek);
        }

        /// `iterate` lists through this too.
        void listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const override
        {
            if (path.contains(PlainRewritableLayout::TOMBSTONE_DIRECTORY_TOKEN))
                ++marker_listings;
            else
                ++listings;
            LocalObjectStorage::listObjects(path, children, max_keys);
        }
    };

    const std::string test = "ReaderTrustsSnapshot";
    auto writer = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    auto write_file = [&](const std::string & path, const std::string & data)
    {
        auto tx = writer->createTransaction();
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath(path).serialize(), data);
        tx->createMetadataFile(path, {StoredObject(path, path, size)});
        tx->commit(DB::NoCommitOptions{});
    };

    {
        auto tx = writer->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        tx->commit(DB::NoCommitOptions{});
    }
    write_file("A/file", "test");

    /// The reader loads the whole state from the snapshot: a single read and no listings.
    auto reader_storage = std::make_shared<CountingStorage>(LocalObjectStorageSettings("reader", object_storage->getCommonKeyPrefix(), /*read_only_=*/ true));
    MetadataStorageFromPlainRewritableObjectStorage reader(reader_storage, "", hard_links_enabled);
    EXPECT_EQ(reader_storage->reads, 1);
    EXPECT_EQ(reader_storage->listings, 0);
    EXPECT_EQ(reader_storage->marker_listings, 1);
    EXPECT_EQ(sorted(reader.listDirectory("")), std::vector<std::string>({"A", "B"}));
    EXPECT_EQ(reader.getFileSize("A/file"), 4u);

    /// Nothing changed: the snapshot is not read again.
    reader.refresh(0);
    EXPECT_EQ(reader_storage->reads, 1);
    EXPECT_EQ(reader_storage->listings, 0);

    /// The changes of the writer come with the next snapshot.
    write_file("A/new", "Hello world!");
    {
        auto tx = writer->createTransaction();
        tx->moveDirectory("B", "C");
        tx->commit(DB::NoCommitOptions{});
    }
    reader.refresh(0);
    EXPECT_EQ(reader_storage->reads, 2);
    EXPECT_EQ(reader_storage->listings, 0);
    EXPECT_EQ(sorted(reader.listDirectory("")), std::vector<std::string>({"A", "C"}));
    EXPECT_EQ(sorted(reader.listDirectory("A")), std::vector<std::string>({"file", "new"}));
    EXPECT_EQ(reader.getFileSize("A/new"), 12u);

    /// The reader trusts the snapshot even if it lags behind the object storage, as if the writer had not written it yet.
    const auto snapshot_key = fmt::format("{}/__meta/{}", object_storage->getCommonKeyPrefix(), PlainRewritableLayout::SNAPSHOT_FILE_NAME);
    const auto stale_snapshot = fmt::format("./{}.stale_snapshot", test);
    std::filesystem::copy_file(snapshot_key, stale_snapshot, std::filesystem::copy_options::overwrite_existing);
    SCOPE_EXIT({ std::filesystem::remove(stale_snapshot); });
    write_file("A/later", "test");
    std::filesystem::copy_file(stale_snapshot, snapshot_key, std::filesystem::copy_options::overwrite_existing);

    MetadataStorageFromPlainRewritableObjectStorage stale_reader(reader_storage, "", hard_links_enabled);
    EXPECT_EQ(reader_storage->listings, 0);
    EXPECT_FALSE(stale_reader.existsFile("A/later"));
    EXPECT_EQ(sorted(stale_reader.listDirectory("A")), std::vector<std::string>({"file", "new"}));

    /// Without the snapshot, the reader lists the object storage.
    std::filesystem::remove(snapshot_key);
    MetadataStorageFromPlainRewritableObjectStorage listing_reader(reader_storage, "", hard_links_enabled);
    EXPECT_GT(reader_storage->listings, 0);
    EXPECT_TRUE(listing_reader.existsFile("A/later"));
    EXPECT_EQ(sorted(listing_reader.listDirectory("")), std::vector<std::string>({"A", "C"}));
}

TEST_F(MetadataPlainRewritableDiskTest, ReadOnlyDiskOverWritableStorageDoesNotWriteSnapshot)
{
    /// A disk attached with `read_only` is wrapped with `ReadOnlyDiskWrapper`, but its object storage is writable.
    const std::string test = "ReadOnlyDiskOverWritableStorageDoesNotWriteSnapshot";
    auto writer = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    auto write_file = [&](const std::string & path, const std::string & data)
    {
        auto tx = writer->createTransaction();
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath(path).serialize(), data);
        tx->createMetadataFile(path, {StoredObject(path, path, size)});
        tx->commit(DB::NoCommitOptions{});
    };

    {
        auto tx = writer->createTransaction();
        tx->createDirectory("A");
        tx->commit(DB::NoCommitOptions{});
    }
    write_file("A/file", "test");

    /// The snapshot of the writer lags behind the object storage, as if the writer had not written the latest one yet.
    const auto snapshot_key = fmt::format("{}/__meta/{}", object_storage->getCommonKeyPrefix(), PlainRewritableLayout::SNAPSHOT_FILE_NAME);
    const auto stale_snapshot = fmt::format("./{}.stale_snapshot", test);
    std::filesystem::copy_file(snapshot_key, stale_snapshot, std::filesystem::copy_options::overwrite_existing);
    SCOPE_EXIT({ std::filesystem::remove(stale_snapshot); });
    write_file("A/later", "test");
    std::filesystem::copy_file(stale_snapshot, snapshot_key, std::filesystem::copy_options::overwrite_existing);
    const auto snapshot_contents = readObject(object_storage, snapshot_key);

    {
        MetadataStorageFromPlainRewritableObjectStorage reader(
            object_storage, "", hard_links_enabled, PlainRewritableSnapshotSettings{.enabled = true, .write_delay_ms = 0}, /*read_only_disk_=*/ true);

        /// It loads the state from the snapshot as a reader instead of listing the object storage as a writer.
        EXPECT_TRUE(reader.existsFile("A/file"));
        EXPECT_FALSE(reader.existsFile("A/later"));

        reader.refresh(0);
        reader.shutdown();
    }

    /// And it does not publish its own state over the snapshot of the writer.
    EXPECT_EQ(readObject(object_storage, snapshot_key), snapshot_contents);

    /// Nor does it remove the snapshot when the snapshots are disabled for it.
    {
        MetadataStorageFromPlainRewritableObjectStorage reader(
            object_storage, "", hard_links_enabled, PlainRewritableSnapshotSettings{.enabled = false}, /*read_only_disk_=*/ true);
        EXPECT_TRUE(reader.existsFile("A/later"));
        reader.shutdown();
    }
    EXPECT_EQ(readObject(object_storage, snapshot_key), snapshot_contents);
}

TEST_F(MetadataPlainRewritableDiskTest, ReaderDoesNotRollBackAfterFailedSnapshotRead)
{
    class FailingStorage : public LocalObjectStorage
    {
    public:
        using LocalObjectStorage::LocalObjectStorage;
        mutable std::atomic<size_t> snapshot_read_failures_left = 0;

        std::unique_ptr<ReadBufferFromFileBase> readObject(
            const StoredObject & object, const ReadSettings & settings, std::optional<size_t> hint,
            bool external_buffer, bool restrict_seek) const override
        {
            if (object.remote_path.ends_with("/" + PlainRewritableLayout::SNAPSHOT_FILE_NAME) && snapshot_read_failures_left > 0)
            {
                --snapshot_read_failures_left;
                throw Exception(ErrorCodes::NETWORK_ERROR, "Injected failure of reading the snapshot");
            }
            return LocalObjectStorage::readObject(object, settings, hint, external_buffer, restrict_seek);
        }
    };

    const std::string test = "ReaderDoesNotRollBackAfterFailedSnapshotRead";
    auto writer = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    auto write_file = [&](const std::string & path, const std::string & data)
    {
        auto tx = writer->createTransaction();
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath(path).serialize(), data);
        tx->createMetadataFile(path, {StoredObject(path, path, size)});
        tx->commit(DB::NoCommitOptions{});
    };

    {
        auto tx = writer->createTransaction();
        tx->createDirectory("A");
        tx->commit(DB::NoCommitOptions{});
    }
    write_file("A/file", "test");

    /// The snapshot lags behind the object storage.
    const auto snapshot_key = fmt::format("{}/__meta/{}", object_storage->getCommonKeyPrefix(), PlainRewritableLayout::SNAPSHOT_FILE_NAME);
    const auto stale_snapshot = fmt::format("./{}.stale_snapshot", test);
    std::filesystem::copy_file(snapshot_key, stale_snapshot, std::filesystem::copy_options::overwrite_existing);
    SCOPE_EXIT({ std::filesystem::remove(stale_snapshot); });
    write_file("A/later", "test");
    std::filesystem::copy_file(stale_snapshot, snapshot_key, std::filesystem::copy_options::overwrite_existing);

    /// The snapshot cannot be read once, so the reader lists the object storage and gets a fresher state.
    auto reader_storage = std::make_shared<FailingStorage>(LocalObjectStorageSettings("reader", object_storage->getCommonKeyPrefix(), /*read_only_=*/ true));
    reader_storage->snapshot_read_failures_left = 1;
    MetadataStorageFromPlainRewritableObjectStorage reader(reader_storage, "", hard_links_enabled);
    EXPECT_TRUE(reader.existsFile("A/later"));

    /// The same snapshot is not applied on the next refresh: it would roll the state back.
    reader.refresh(0);
    EXPECT_TRUE(reader.existsFile("A/later"));

    /// A newer snapshot is applied.
    write_file("A/new", "test");
    reader.refresh(0);
    EXPECT_EQ(sorted(reader.listDirectory("A")), std::vector<std::string>({"file", "later", "new"}));
}

TEST_F(MetadataPlainRewritableDiskTest, ReaderListsWithMalformedMarker)
{
    const std::string test = "ReaderListsWithMalformedMarker";
    auto writer = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    auto write_file = [&](const std::string & path, const std::string & data)
    {
        auto tx = writer->createTransaction();
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath(path).serialize(), data);
        tx->createMetadataFile(path, {StoredObject(path, path, size)});
        tx->commit(DB::NoCommitOptions{});
    };

    {
        auto tx = writer->createTransaction();
        tx->createDirectory("A");
        tx->commit(DB::NoCommitOptions{});
    }
    write_file("A/file", "test");

    /// The snapshot lags behind the object storage.
    const auto snapshot_key = fmt::format("{}/__meta/{}", object_storage->getCommonKeyPrefix(), PlainRewritableLayout::SNAPSHOT_FILE_NAME);
    const auto stale_snapshot = fmt::format("./{}.stale_snapshot", test);
    std::filesystem::copy_file(snapshot_key, stale_snapshot, std::filesystem::copy_options::overwrite_existing);
    SCOPE_EXIT({ std::filesystem::remove(stale_snapshot); });
    write_file("A/later", "test");
    std::filesystem::copy_file(stale_snapshot, snapshot_key, std::filesystem::copy_options::overwrite_existing);

    /// A torn marker of an unfinished operation: the snapshot cannot tell whether it matters, so the reader lists the object storage.
    const PlainRewritableLayout layout(object_storage->getCommonKeyPrefix());
    writeObject(object_storage, layout.constructTombstoneMarkerKey(PlainRewritableLayout::REMOVED_NAME_PREFIX + "abcdefghijklmnop"), "torn");

    auto reader_storage = std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings("reader", object_storage->getCommonKeyPrefix(), /*read_only_=*/ true));
    MetadataStorageFromPlainRewritableObjectStorage reader(reader_storage, "", hard_links_enabled);
    EXPECT_TRUE(reader.existsFile("A/later"));
    reader.refresh(0);
    EXPECT_TRUE(reader.existsFile("A/later"));
}

TEST_F(MetadataPlainRewritableDiskTest, SnapshotWithMalformedBlockIsNotRead)
{
    /// A snapshot file with a single compressed block whose header declares the given sizes, followed by `payload_size` bytes.
    auto make_snapshot = [](UInt32 compressed_size, UInt32 decompressed_size, size_t payload_size)
    {
        std::string data;
        WriteBufferFromString out(data);
        writeVarUInt(SNAPSHOT_FORMAT_VERSION, out);
        out.write(std::string(16, '\0').data(), 16); /// The checksum.
        writeBinary(static_cast<UInt8>(CompressionMethodByte::ZSTD), out);
        writeBinaryLittleEndian(compressed_size, out);
        writeBinaryLittleEndian(decompressed_size, out);
        out.write(std::string(payload_size, '\0').data(), payload_size);
        out.finalize();
        return data;
    };

    auto expect_rejected = [](const std::string & data, const std::string & reason)
    {
        ReadBufferFromString in(data);
        try
        {
            readPlainRewritableSnapshot(in);
            FAIL() << "The malformed snapshot was read";
        }
        catch (const Exception & e)
        {
            /// Rejected by the header of the block, before any memory is allocated for it.
            EXPECT_EQ(e.code(), ErrorCodes::INCORRECT_DATA) << e.message();
            EXPECT_THAT(e.message(), testing::HasSubstr(reason));
        }
    };

    const auto huge_compressed_block = make_snapshot(512 * 1024 * 1024, 1, 0);
    expect_rejected(huge_compressed_block, "Invalid size 536870912 of a compressed block");
    expect_rejected(make_snapshot(9 + 10, 512 * 1024 * 1024, 10), "Invalid decompressed size 536870912");

    /// A reader does not use such a snapshot and lists the object storage.
    const std::string test = "SnapshotWithMalformedBlockIsNotRead";
    auto writer = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);
    {
        auto tx = writer->createTransaction();
        tx->createDirectory("A");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("A/file").serialize(), "test");
        tx->createMetadataFile("A/file", {StoredObject("A/file", "A/file", size)});
        tx->commit(DB::NoCommitOptions{});
    }

    const auto snapshot_key = fmt::format("{}/__meta/{}", object_storage->getCommonKeyPrefix(), PlainRewritableLayout::SNAPSHOT_FILE_NAME);
    {
        WriteBufferFromFile out(snapshot_key);
        out.write(huge_compressed_block.data(), huge_compressed_block.size());
        out.finalize();
    }

    auto reader_storage = std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings("reader", object_storage->getCommonKeyPrefix(), /*read_only_=*/ true));
    MetadataStorageFromPlainRewritableObjectStorage reader(reader_storage, "", hard_links_enabled);
    EXPECT_EQ(reader.listDirectory("A"), std::vector<std::string>({"file"}));
}

/// A snapshot is applied as is (a read-only disk does not list the object storage), so a key of a blob in it,
/// explicit or made of the remote path of the directory, must not name an object outside of the blobs of the disk.
TEST_F(MetadataPlainRewritableDiskTest, SnapshotWithBlobKeyOutsideOfDiskIsNotRead)
{
    auto make_snapshot = [](const std::string & directory_remote_path, const std::string & blob_key)
    {
        PlainRewritableRemoteLayout layout;
        layout.emplace("", DirectoryRemoteInfo{PlainRewritableLayout::ROOT_DIRECTORY_TOKEN, "etag", 0, {}});
        DirectoryRemoteInfo directory{directory_remote_path, "etag", 0, {}};
        FileRemoteInfo file{};
        file.bytes_size = 4;
        file.blob_key = blob_key;
        directory.files.emplace("file", file);
        layout.emplace("A", std::move(directory));

        std::string data;
        WriteBufferFromString out(data);
        writePlainRewritableSnapshot(layout, out);
        out.finalize();
        return data;
    };

    auto is_read = [](const std::string & data)
    {
        ReadBufferFromString in(data);
        try
        {
            readPlainRewritableSnapshot(in);
            return true;
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::INCORRECT_DATA) << e.message();
            EXPECT_THAT(e.message(), testing::HasSubstr("Invalid blob key"));
            return false;
        }
    };

    EXPECT_TRUE(is_read(make_snapshot("abcdefgh", "")));
    EXPECT_TRUE(is_read(make_snapshot("abcdefgh", "ijklmnop/file")));

    for (const auto & outside : std::vector<std::string>{"/other-prefix", "..", "a/../..", "__meta", "s3://other-bucket"})
    {
        /// The explicit key.
        EXPECT_FALSE(is_read(make_snapshot("abcdefgh", outside + "/victim.bin"))) << outside;
        /// The default key: the remote path of the directory and the name of the file.
        EXPECT_FALSE(is_read(make_snapshot(outside, ""))) << outside;
    }

    /// A read-only disk does not take such a snapshot, so the file is not read from the outside of the disk.
    const std::string test = "SnapshotWithBlobKeyOutsideOfDiskIsNotRead";
    auto writer = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);
    {
        auto tx = writer->createTransaction();
        tx->createDirectory("A");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("A/file").serialize(), "test");
        tx->createMetadataFile("A/file", {StoredObject("A/file", "A/file", size)});
        tx->commit(DB::NoCommitOptions{});
    }
    const auto expected_objects = writer->getStorageObjects("A/file");
    ASSERT_EQ(expected_objects.size(), 1);

    const auto forged_snapshot = make_snapshot("abcdefgh", "/other-prefix/victim.bin");
    const auto snapshot_key = fmt::format("{}/__meta/{}", object_storage->getCommonKeyPrefix(), PlainRewritableLayout::SNAPSHOT_FILE_NAME);
    {
        WriteBufferFromFile out(snapshot_key);
        out.write(forged_snapshot.data(), forged_snapshot.size());
        out.finalize();
    }

    auto reader_storage = std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings("reader", object_storage->getCommonKeyPrefix(), /*read_only_=*/ true));
    MetadataStorageFromPlainRewritableObjectStorage reader(reader_storage, "", hard_links_enabled);
    const auto objects = reader.getStorageObjects("A/file");
    ASSERT_EQ(objects.size(), 1);
    EXPECT_EQ(objects.front().remote_path, expected_objects.front().remote_path);
}

TEST_F(MetadataPlainRewritableDiskTest, WriterWithSnapshotsDisabledRemovesSnapshot)
{
    const std::string test = "WriterWithSnapshotsDisabledRemovesSnapshot";
    auto writer = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    {
        auto tx = writer->createTransaction();
        tx->createDirectory("A");
        tx->commit(DB::NoCommitOptions{});
    }

    const auto snapshot_key = fmt::format("{}/__meta/{}", object_storage->getCommonKeyPrefix(), PlainRewritableLayout::SNAPSHOT_FILE_NAME);
    ASSERT_TRUE(std::filesystem::exists(snapshot_key));

    /// The readers would trust the snapshot forever, as it is not rewritten anymore.
    MetadataStorageFromPlainRewritableObjectStorage writer_without_snapshots(object_storage, "", hard_links_enabled, PlainRewritableSnapshotSettings{.enabled = false});
    EXPECT_FALSE(std::filesystem::exists(snapshot_key));
    EXPECT_TRUE(writer_without_snapshots.existsDirectory("A"));
}

TEST_F(MetadataPlainRewritableDiskTest, UnlinkKeepsSharedBlob)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("UnlinkKeepsSharedBlob");
    auto object_storage = getObjectStorage("UnlinkKeepsSharedBlob");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("A/f1").serialize(), "shared");
        tx->createMetadataFile("A/f1", {StoredObject("f1", "f1", size)});
        tx->createHardLink("A/f1", "B/f1");
        tx->commit(DB::NoCommitOptions{});
    }

    const auto shared_remote_path = metadata->getStorageObjects("A/f1").front().remote_path;

    /// Removing the original file keeps the blob for the link and switches the directory of the original to the explicit form.
    {
        auto tx = metadata->createTransaction();
        tx->unlinkFile("A/f1", /*if_exists=*/false, /*should_remove_objects=*/true);
        tx->commit(DB::NoCommitOptions{});
        EXPECT_TRUE(tx->getSubmittedForRemovalBlobs().empty());
    }

    EXPECT_FALSE(metadata->existsFile("A/f1"));
    EXPECT_TRUE(metadata->existsFile("B/f1"));
    EXPECT_EQ(metadata->getHardlinkCount("B/f1"), 0);
    EXPECT_EQ(readObject(object_storage, shared_remote_path), "shared");

    const auto a_prefix_path = parsePrefixPath(readObject(object_storage, createMetadataObjectPath(metadata, "A")));
    EXPECT_TRUE(a_prefix_path.has_explicit_file_list);
    EXPECT_TRUE(a_prefix_path.files.empty());

    metadata = restartMetadataStorage("UnlinkKeepsSharedBlob");
    EXPECT_FALSE(metadata->existsFile("A/f1"));
    EXPECT_TRUE(metadata->existsDirectory("A"));
    EXPECT_TRUE(metadata->existsFile("B/f1"));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "shared");

    /// Removing the last link removes the blob.
    {
        auto tx = metadata->createTransaction();
        tx->unlinkFile("B/f1", /*if_exists=*/false, /*should_remove_objects=*/true);
        tx->commit(DB::NoCommitOptions{});
        ASSERT_EQ(tx->getSubmittedForRemovalBlobs().size(), 1u);
        EXPECT_EQ(tx->getSubmittedForRemovalBlobs().front().remote_path, shared_remote_path);
    }

    EXPECT_FALSE(metadata->existsFile("B/f1"));
    EXPECT_FALSE(object_storage->exists(StoredObject(shared_remote_path)));
    EXPECT_EQ(listAllBlobs("UnlinkKeepsSharedBlob"), std::vector<std::string>({
        "./UnlinkKeepsSharedBlob/__meta/faefxnlkbtfqgxcbfqfjtztsocaqrnqn/prefix.path",
        "./UnlinkKeepsSharedBlob/__meta/ykwvvchguqasvfnkikaqtiebknfzafwv/prefix.path",
    }));
}

/// Two transactions remove different links to the same blob. Each of them sees the other link in its own uncommitted
/// state, but the one that commits last must see the blob with a single link and remove it (through the marker of a
/// blob removal), otherwise the blob loses its last link only when the changes are published and leaks.
TEST_F(MetadataPlainRewritableDiskTest, ConcurrentUnlinkOfDifferentLinksToSharedBlob)
{
    for (const bool a_first : {true, false})
    {
        const std::string test = a_first ? "ConcurrentUnlinkOfDifferentLinksToSharedBlobAB" : "ConcurrentUnlinkOfDifferentLinksToSharedBlobBA";
        SCOPED_TRACE(test);

        auto metadata = getMetadataStorage(test);
        auto object_storage = getObjectStorage(test);

        {
            auto tx = metadata->createTransaction();
            tx->createDirectory("A");
            tx->createDirectory("B");
            size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("A/f1").serialize(), "shared");
            tx->createMetadataFile("A/f1", {StoredObject("f1", "f1", size)});
            tx->createHardLink("A/f1", "B/f1");
            tx->commit(DB::NoCommitOptions{});
        }

        const auto shared_remote_path = metadata->getStorageObjects("A/f1").front().remote_path;
        EXPECT_EQ(metadata->getHardlinkCount("A/f1"), 1);

        auto tx_a = metadata->createTransaction();
        tx_a->unlinkFile("A/f1", /*if_exists=*/false, /*should_remove_objects=*/true);
        auto tx_b = metadata->createTransaction();
        tx_b->unlinkFile("B/f1", /*if_exists=*/false, /*should_remove_objects=*/true);

        auto & first = a_first ? tx_a : tx_b;
        auto & second = a_first ? tx_b : tx_a;

        first->commit(DB::NoCommitOptions{});
        EXPECT_TRUE(first->getSubmittedForRemovalBlobs().empty());
        EXPECT_TRUE(object_storage->exists(StoredObject(shared_remote_path)));

        second->commit(DB::NoCommitOptions{});
        ASSERT_EQ(second->getSubmittedForRemovalBlobs().size(), 1u);
        EXPECT_EQ(second->getSubmittedForRemovalBlobs().front().remote_path, shared_remote_path);

        EXPECT_FALSE(metadata->existsFile("A/f1"));
        EXPECT_FALSE(metadata->existsFile("B/f1"));
        EXPECT_FALSE(object_storage->exists(StoredObject(shared_remote_path)));

        metadata = restartMetadataStorage(test);
        EXPECT_TRUE(metadata->existsDirectory("A"));
        EXPECT_TRUE(metadata->existsDirectory("B"));
        EXPECT_FALSE(metadata->existsFile("A/f1"));
        EXPECT_FALSE(metadata->existsFile("B/f1"));

        /// Only the metadata of the two directories is left: neither the blob nor a marker.
        const auto blobs = listAllBlobs(test);
        EXPECT_EQ(blobs.size(), 2u);
        for (const auto & blob : blobs)
            EXPECT_EQ(fs::path(blob).filename(), "prefix.path") << blob;
    }
}

/// The same with the commits running at the same time: the first commit is held while it writes to object storage until the
/// second one writes too. The locks on the keys of shared blobs keep the second commit waiting until the first one is
/// published, so it sees the blob with a single link. Without them, both commits see two links and nobody removes the blob.
/// The role of the current thread in `ParallelUnlinkOfDifferentLinksToSharedBlob`: 1 for the held commit, 2 for the other one.
static thread_local int holding_storage_role = 0;

TEST_F(MetadataPlainRewritableDiskTest, ParallelUnlinkOfDifferentLinksToSharedBlob)
{
    class HoldingStorage : public LocalObjectStorage
    {
    public:
        using LocalObjectStorage::LocalObjectStorage;

        std::mutex mutex;
        std::condition_variable cv;
        bool second_wrote = false;
        bool held = false;

        std::unique_ptr<WriteBufferFromFileBase> writeObject( /// NOLINT
            const StoredObject & object,
            WriteMode mode,
            std::optional<ObjectAttributes> attributes,
            size_t buf_size,
            const WriteSettings & write_settings) override
        {
            if (holding_storage_role == 1)
            {
                std::unique_lock lock(mutex);
                if (!held)
                {
                    held = true;
                    cv.notify_all();
                    /// The second commit is expected to be blocked by the lock, so this wait normally times out.
                    cv.wait_for(lock, std::chrono::seconds(2), [&] { return second_wrote; });
                }
            }
            else if (holding_storage_role == 2)
            {
                std::lock_guard lock(mutex);
                second_wrote = true;
                cv.notify_all();
            }
            return LocalObjectStorage::writeObject(object, mode, std::move(attributes), buf_size, write_settings);
        }
    };

    /// Besides unlinking its link, the first transaction may move it to another place and remove it from there: unlink it
    /// at the new path, or remove a directory that the link or its directory was moved into. The committed state has the
    /// link at its old path, so the locks have to be found through the moves. Either transaction may be the held one.
    enum class Mode
    {
        Unlink,
        MoveFileAndUnlink,
        MoveFileAndRemoveTargetDirectory,
        MoveDirectoryAndRemoveTargetDirectory,
    };

    for (const auto mode : {Mode::Unlink, Mode::MoveFileAndUnlink, Mode::MoveFileAndRemoveTargetDirectory, Mode::MoveDirectoryAndRemoveTargetDirectory})
    for (const bool hold_a : {true, false})
    {
        const std::string test = fmt::format("ParallelUnlinkOfDifferentLinksToSharedBlob{}{}", static_cast<int>(mode), hold_a ? "A" : "B");
        SCOPED_TRACE(test);

        getMetadataStorage(test);
        auto object_storage = std::make_shared<HoldingStorage>(LocalObjectStorageSettings("holding", getObjectStorage(test)->getCommonKeyPrefix(), false));
        auto metadata = std::make_shared<MetadataStorageFromPlainRewritableObjectStorage>(object_storage, "", hard_links_enabled);
        SCOPE_EXIT({ metadata->shutdown(); });

        {
            auto tx = metadata->createTransaction();
            tx->createDirectory("A");
            tx->createDirectory("B");
            tx->createDirectory("C");
            size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("A/f1").serialize(), "shared");
            tx->createMetadataFile("A/f1", {StoredObject("f1", "f1", size)});
            tx->createHardLink("A/f1", "B/f1");
            tx->commit(DB::NoCommitOptions{});
        }

        const auto shared_remote_path = metadata->getStorageObjects("A/f1").front().remote_path;

        auto tx_a = metadata->createTransaction();
        switch (mode)
        {
            case Mode::Unlink:
                tx_a->unlinkFile("A/f1", /*if_exists=*/false, /*should_remove_objects=*/true);
                break;
            case Mode::MoveFileAndUnlink:
                tx_a->moveFile("A/f1", "C/f1");
                tx_a->unlinkFile("C/f1", /*if_exists=*/false, /*should_remove_objects=*/true);
                break;
            case Mode::MoveFileAndRemoveTargetDirectory:
                tx_a->moveFile("A/f1", "C/f1");
                tx_a->removeRecursive("C", /*should_remove_objects=*/nullptr);
                break;
            case Mode::MoveDirectoryAndRemoveTargetDirectory:
                tx_a->moveDirectory("A", "C/A");
                tx_a->removeRecursive("C", /*should_remove_objects=*/nullptr);
                break;
        }
        auto tx_b = metadata->createTransaction();
        tx_b->unlinkFile("B/f1", /*if_exists=*/false, /*should_remove_objects=*/true);

        auto & tx_held = hold_a ? tx_a : tx_b;
        auto & tx_other = hold_a ? tx_b : tx_a;

        std::thread thread_held([&]
        {
            holding_storage_role = 1;
            tx_held->commit(DB::NoCommitOptions{});
        });

        /// Start the second commit only when the first one is held inside of its commit.
        {
            std::unique_lock lock(object_storage->mutex);
            object_storage->cv.wait(lock, [&] { return object_storage->held; });
        }

        std::thread thread_other([&]
        {
            holding_storage_role = 2;
            tx_other->commit(DB::NoCommitOptions{});
        });

        thread_held.join();
        thread_other.join();

        /// The commit that waited for the held one removes the shared blob. The transactions may also remove the objects
        /// of a removed directory.
        auto submitted_shared_blob = [&](const auto & tx)
        {
            const auto & blobs = tx->getSubmittedForRemovalBlobs();
            return std::ranges::count_if(blobs, [&](const auto & blob) { return blob.remote_path == shared_remote_path; });
        };
        EXPECT_EQ(submitted_shared_blob(tx_held), 0);
        EXPECT_EQ(submitted_shared_blob(tx_other), 1);
        EXPECT_FALSE(object_storage->exists(StoredObject(shared_remote_path)));

        auto reloaded = restartMetadataStorage(test);
        EXPECT_FALSE(reloaded->existsFile("A/f1"));
        EXPECT_FALSE(reloaded->existsFile("B/f1"));
        EXPECT_FALSE(reloaded->existsFile("C/f1"));
        EXPECT_FALSE(reloaded->existsFile("C/A/f1"));
        /// The `prefix.path` objects of the directories that remain.
        const size_t expected_directories = mode == Mode::Unlink || mode == Mode::MoveFileAndUnlink ? 3 : (mode == Mode::MoveFileAndRemoveTargetDirectory ? 2 : 1);
        const auto blobs = listAllBlobs(test);
        EXPECT_EQ(blobs.size(), expected_directories);
        for (const auto & blob : blobs)
            EXPECT_EQ(fs::path(blob).filename(), "prefix.path") << blob;
    }
}

TEST_F(MetadataPlainRewritableDiskTest, ExplicitDirectoryUsesRandomBlobNames)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("ExplicitDirectoryUsesRandomBlobNames");
    auto object_storage = getObjectStorage("ExplicitDirectoryUsesRandomBlobNames");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("A/f1").serialize(), "v1");
        tx->createMetadataFile("A/f1", {StoredObject("f1", "f1", size)});
        tx->createHardLink("A/f1", "B/f1");
        tx->commit(DB::NoCommitOptions{});
    }

    const auto v1_remote_path = metadata->getStorageObjects("A/f1").front().remote_path;

    {
        auto tx = metadata->createTransaction();
        tx->unlinkFile("A/f1", /*if_exists=*/false, /*should_remove_objects=*/true);
        tx->commit(DB::NoCommitOptions{});
    }

    /// A new file with the same name must not clobber the blob that is still linked from B.
    {
        auto tx = metadata->createTransaction();
        const auto new_key = tx->generateObjectKeyForPath("A/f1").serialize();
        EXPECT_NE(new_key, v1_remote_path);
        EXPECT_FALSE(new_key.ends_with("/f1"));
        size_t size = writeObject(object_storage, new_key, "v2");
        tx->createMetadataFile("A/f1", {StoredObject(new_key, "A/f1", size)});
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("A/f1").front().remote_path), "v2");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "v1");
    EXPECT_EQ(metadata->getHardlinkCount("A/f1"), 0);
    EXPECT_EQ(metadata->getHardlinkCount("B/f1"), 0);

    /// Rewriting a file in a directory with the explicit file list replaces its blob.
    {
        auto tx = metadata->createTransaction();
        const auto new_key = tx->generateObjectKeyForPath("A/f1").serialize();
        size_t size = writeObject(object_storage, new_key, "v3!");
        tx->createMetadataFile("A/f1", {StoredObject(new_key, "A/f1", size)});
        tx->commit(DB::NoCommitOptions{});
        ASSERT_EQ(tx->getSubmittedForRemovalBlobs().size(), 1u);
    }

    EXPECT_EQ(metadata->getFileSize("A/f1"), 3u);
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("A/f1").front().remote_path), "v3!");
    EXPECT_EQ(listAllBlobs("ExplicitDirectoryUsesRandomBlobNames").size(), 4u);  /// two prefix.path, v1 and v3

    metadata = restartMetadataStorage("ExplicitDirectoryUsesRandomBlobNames");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("A/f1").front().remote_path), "v3!");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "v1");
}

TEST_F(MetadataPlainRewritableDiskTest, RewriteSharedFileDoesNotAffectLink)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("RewriteSharedFileDoesNotAffectLink");
    auto object_storage = getObjectStorage("RewriteSharedFileDoesNotAffectLink");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("A/f1").serialize(), "v1");
        tx->createMetadataFile("A/f1", {StoredObject("f1", "f1", size)});
        tx->createHardLink("A/f1", "B/f1");
        tx->commit(DB::NoCommitOptions{});
    }

    /// The original lives in a directory with the implicit file list, but its blob is shared, so the rewrite goes to a new blob.
    {
        auto tx = metadata->createTransaction();
        const auto new_key = tx->generateObjectKeyForPath("A/f1").serialize();
        EXPECT_NE(new_key, metadata->getStorageObjects("A/f1").front().remote_path);
        size_t size = writeObject(object_storage, new_key, "v2 is longer");
        tx->createMetadataFile("A/f1", {StoredObject(new_key, "A/f1", size)});
        tx->commit(DB::NoCommitOptions{});
        EXPECT_TRUE(tx->getSubmittedForRemovalBlobs().empty());
    }

    EXPECT_EQ(metadata->getFileSize("A/f1"), 12u);
    EXPECT_EQ(metadata->getFileSize("B/f1"), 2u);
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("A/f1").front().remote_path), "v2 is longer");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "v1");
    EXPECT_EQ(metadata->getHardlinkCount("A/f1"), 0);
    EXPECT_EQ(metadata->getHardlinkCount("B/f1"), 0);

    metadata = restartMetadataStorage("RewriteSharedFileDoesNotAffectLink");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("A/f1").front().remote_path), "v2 is longer");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "v1");
}

TEST_F(MetadataPlainRewritableDiskTest, MoveFileInExplicitDirectory)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("MoveFileInExplicitDirectory");
    auto object_storage = getObjectStorage("MoveFileInExplicitDirectory");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("A/f1").serialize(), "shared");
        tx->createMetadataFile("A/f1", {StoredObject("f1", "f1", size)});
        tx->createHardLink("A/f1", "B/f1");
        size_t size_tmp = writeObject(object_storage, tx->generateObjectKeyForPath("B/tmp").serialize(), "tmp");
        tx->createMetadataFile("B/tmp", {StoredObject("tmp", "tmp", size_tmp)});
        tx->commit(DB::NoCommitOptions{});
    }

    const auto shared_remote_path = metadata->getStorageObjects("B/f1").front().remote_path;
    const auto tmp_remote_path = metadata->getStorageObjects("B/tmp").front().remote_path;

    /// A rename inside a directory with the explicit file list does not touch the blobs.
    {
        auto tx = metadata->createTransaction();
        tx->moveFile("B/tmp", "B/renamed");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsFile("B/tmp"));
    EXPECT_EQ(metadata->getStorageObjects("B/renamed").front().remote_path, tmp_remote_path);

    /// Replacing the link removes the file, but the shared blob stays for the original.
    {
        auto tx = metadata->createTransaction();
        tx->replaceFile("B/renamed", "B/f1");
        tx->commit(DB::NoCommitOptions{});
        EXPECT_TRUE(tx->getSubmittedForRemovalBlobs().empty());
    }

    EXPECT_FALSE(metadata->existsFile("B/renamed"));
    EXPECT_EQ(metadata->getStorageObjects("B/f1").front().remote_path, tmp_remote_path);
    EXPECT_EQ(metadata->getStorageObjects("A/f1").front().remote_path, shared_remote_path);
    EXPECT_EQ(metadata->getHardlinkCount("A/f1"), 0);
    EXPECT_EQ(readObject(object_storage, shared_remote_path), "shared");

    /// Moving a shared file out of a directory with the implicit file list switches both directories to the explicit form.
    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("A/f1", "B/link");
        tx->commit(DB::NoCommitOptions{});
    }
    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("C");
        tx->moveFile("A/f1", "C/f1");
        tx->commit(DB::NoCommitOptions{});
        EXPECT_TRUE(tx->getSubmittedForRemovalBlobs().empty());
    }

    EXPECT_FALSE(metadata->existsFile("A/f1"));
    EXPECT_EQ(metadata->getStorageObjects("C/f1").front().remote_path, shared_remote_path);
    EXPECT_EQ(metadata->getStorageObjects("B/link").front().remote_path, shared_remote_path);
    EXPECT_EQ(metadata->getHardlinkCount("C/f1"), 1);
    EXPECT_TRUE(parsePrefixPath(readObject(object_storage, createMetadataObjectPath(metadata, "A"))).has_explicit_file_list);
    EXPECT_TRUE(parsePrefixPath(readObject(object_storage, createMetadataObjectPath(metadata, "C"))).has_explicit_file_list);

    metadata = restartMetadataStorage("MoveFileInExplicitDirectory");
    EXPECT_FALSE(metadata->existsFile("A/f1"));
    EXPECT_EQ(sorted(metadata->listDirectory("B")), std::vector<std::string>({"f1", "link"}));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "tmp");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/link").front().remote_path), "shared");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("C/f1").front().remote_path), "shared");
}

TEST_F(MetadataPlainRewritableDiskTest, RemoveRecursiveKeepsSharedBlobs)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("RemoveRecursiveKeepsSharedBlobs");
    auto object_storage = getObjectStorage("RemoveRecursiveKeepsSharedBlobs");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("A/sub");
        tx->createDirectory("B");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("A/sub/f1").serialize(), "shared");
        tx->createMetadataFile("A/sub/f1", {StoredObject("f1", "f1", size)});
        size_t size_own = writeObject(object_storage, tx->generateObjectKeyForPath("A/own").serialize(), "own");
        tx->createMetadataFile("A/own", {StoredObject("own", "own", size_own)});
        tx->createHardLink("A/sub/f1", "B/f1");
        /// Two links inside the removed subtree.
        tx->createHardLink("A/sub/f1", "A/f1_link");
        tx->commit(DB::NoCommitOptions{});
    }

    const auto shared_remote_path = metadata->getStorageObjects("B/f1").front().remote_path;
    const auto own_remote_path = metadata->getStorageObjects("A/own").front().remote_path;
    EXPECT_EQ(metadata->getHardlinkCount("B/f1"), 2);

    {
        auto tx = metadata->createTransaction();
        tx->removeRecursive("A", /*should_remove_objects=*/nullptr);
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsDirectory("A"));
    EXPECT_TRUE(metadata->existsFile("B/f1"));
    EXPECT_EQ(metadata->getHardlinkCount("B/f1"), 0);
    EXPECT_TRUE(object_storage->exists(StoredObject(shared_remote_path)));
    EXPECT_FALSE(object_storage->exists(StoredObject(own_remote_path)));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "shared");

    metadata = restartMetadataStorage("RemoveRecursiveKeepsSharedBlobs");
    EXPECT_FALSE(metadata->existsDirectory("A"));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "shared");

    {
        auto tx = metadata->createTransaction();
        tx->removeRecursive("B", /*should_remove_objects=*/nullptr);
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_FALSE(object_storage->exists(StoredObject(shared_remote_path)));
    EXPECT_EQ(listAllBlobs("RemoveRecursiveKeepsSharedBlobs"), std::vector<std::string>());
}

TEST_F(MetadataPlainRewritableDiskTest, HardLinkThenWriteInSameTransaction)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("HardLinkThenWriteInSameTransaction");
    auto object_storage = getObjectStorage("HardLinkThenWriteInSameTransaction");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("A/f1").serialize(), "shared");
        tx->createMetadataFile("A/f1", {StoredObject("f1", "f1", size)});
        tx->commit(DB::NoCommitOptions{});
    }

    /// This is how a part is cloned: a new directory, hard links, a few files written and removed, all in one transaction.
    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("B");
        tx->createHardLink("A/f1", "B/f1");
        tx->createHardLink("A/f1", "B/to_remove");
        const auto new_key = tx->generateObjectKeyForPath("B/new").serialize();
        EXPECT_FALSE(new_key.ends_with("/new"));
        size_t size = writeObject(object_storage, new_key, "new");
        tx->createMetadataFile("B/new", {StoredObject(new_key, "B/new", size)});
        tx->unlinkFile("B/to_remove", /*if_exists=*/true, /*should_remove_objects=*/true);
        tx->unlinkFile("B/absent", /*if_exists=*/true, /*should_remove_objects=*/true);
        tx->commit(DB::NoCommitOptions{});
        EXPECT_TRUE(tx->getSubmittedForRemovalBlobs().empty());
    }

    EXPECT_EQ(sorted(metadata->listDirectory("B")), std::vector<std::string>({"f1", "new"}));
    EXPECT_EQ(metadata->getHardlinkCount("A/f1"), 1);
    EXPECT_EQ(metadata->getStorageObjects("A/f1").front().remote_path, metadata->getStorageObjects("B/f1").front().remote_path);

    metadata = restartMetadataStorage("HardLinkThenWriteInSameTransaction");
    EXPECT_EQ(sorted(metadata->listDirectory("B")), std::vector<std::string>({"f1", "new"}));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "shared");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/new").front().remote_path), "new");
    EXPECT_EQ(listAllBlobs("HardLinkThenWriteInSameTransaction").size(), 4u);  /// two prefix.path, f1 and new
}

TEST_F(MetadataPlainRewritableDiskTest, CreateHardLinkAndRewriteInSameTransaction)
{
    thread_local_rng.seed(42);

    const std::string test = "CreateHardLinkAndRewriteInSameTransaction";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        tx->commit(DB::NoCommitOptions{});
    }

    /// The file is created, hard-linked and rewritten by the same transaction. The rewrite has to go to a new blob,
    /// otherwise it would clobber the contents that the link is supposed to keep.
    {
        auto tx = metadata->createTransaction();

        const auto first_key = tx->generateObjectKeyForPath("A/f1").serialize();
        size_t first_size = writeObject(object_storage, first_key, "old");
        tx->createMetadataFile("A/f1", {StoredObject(first_key, "A/f1", first_size)});

        tx->createHardLink("A/f1", "B/f1");

        const auto second_key = tx->generateObjectKeyForPath("A/f1").serialize();
        EXPECT_NE(second_key, first_key);
        size_t second_size = writeObject(object_storage, second_key, "new!");
        tx->createMetadataFile("A/f1", {StoredObject(second_key, "A/f1", second_size)});

        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("A/f1").front().remote_path), "new!");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "old");
    EXPECT_EQ(metadata->getFileSize("A/f1"), 4u);
    EXPECT_EQ(metadata->getFileSize("B/f1"), 3u);
    /// The two files do not share a blob anymore.
    EXPECT_EQ(metadata->getHardlinkCount("A/f1"), 0);
    EXPECT_EQ(metadata->getHardlinkCount("B/f1"), 0);

    metadata = restartMetadataStorage(test);
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("A/f1").front().remote_path), "new!");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "old");
    EXPECT_EQ(metadata->getFileSize("A/f1"), 4u);
    EXPECT_EQ(metadata->getFileSize("B/f1"), 3u);
    EXPECT_EQ(listAllBlobs(test).size(), 4u);  /// two prefix.path and two blobs
}

TEST_F(MetadataPlainRewritableDiskTest, CreateHardLinkAndRewriteTwiceInSameTransaction)
{
    thread_local_rng.seed(42);

    const std::string test = "CreateHardLinkAndRewriteTwiceInSameTransaction";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("A/f1").serialize(), "old");
        tx->createMetadataFile("A/f1", {StoredObject("f1", "f1", size)});
        tx->commit(DB::NoCommitOptions{});
    }

    const auto shared_key = metadata->getStorageObjects("A/f1").front().remote_path;

    /// The file is hard-linked and then rewritten twice by the same transaction. The first rewrite goes to a blob with
    /// a random name, which switches `A` to the explicit file list, so the second rewrite must not fall back to the
    /// default location of `A/f1` - that is the blob `B/f1` is keeping alive.
    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("A/f1", "B/f1");

        const auto first_key = tx->generateObjectKeyForPath("A/f1").serialize();
        EXPECT_NE(first_key, shared_key);
        size_t first_size = writeObject(object_storage, first_key, "first");
        tx->createMetadataFile("A/f1", {StoredObject(first_key, "A/f1", first_size)});

        const auto second_key = tx->generateObjectKeyForPath("A/f1").serialize();
        EXPECT_NE(second_key, shared_key);
        EXPECT_NE(second_key, first_key);
        size_t second_size = writeObject(object_storage, second_key, "second");
        tx->createMetadataFile("A/f1", {StoredObject(second_key, "A/f1", second_size)});

        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_EQ(metadata->getStorageObjects("B/f1").front().remote_path, shared_key);
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("A/f1").front().remote_path), "second");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "old");
    EXPECT_EQ(metadata->getHardlinkCount("A/f1"), 0);
    EXPECT_EQ(metadata->getHardlinkCount("B/f1"), 0);

    metadata = restartMetadataStorage(test);
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("A/f1").front().remote_path), "second");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "old");
    /// The blob of the first rewrite is gone: two `prefix.path` objects and the two blobs are left.
    EXPECT_EQ(listAllBlobs(test).size(), 4u);
}

TEST_F(MetadataPlainRewritableDiskTest, MoveFileThenHardLinkAndRewriteInSameTransaction)
{
    thread_local_rng.seed(42);

    const std::string test = "MoveFileThenHardLinkAndRewriteInSameTransaction";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        tx->createDirectory("C");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("A/f1").serialize(), "moved");
        tx->createMetadataFile("A/f1", {StoredObject("f1", "f1", size)});
        tx->commit(DB::NoCommitOptions{});
    }

    /// The file is moved into a directory with the implicit file list, so its blob is copied to the default location
    /// there, then it is hard-linked from the new path and rewritten - all by one transaction. The transaction has to
    /// see the moved file, otherwise the rewrite reuses the default location and clobbers what the link preserves.
    {
        auto tx = metadata->createTransaction();
        tx->moveFile("A/f1", "B/f1");
        tx->createHardLink("B/f1", "C/f1");

        const auto new_key = tx->generateObjectKeyForPath("B/f1").serialize();
        size_t new_size = writeObject(object_storage, new_key, "rewritten");
        tx->createMetadataFile("B/f1", {StoredObject(new_key, "B/f1", new_size)});

        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsFile("A/f1"));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "rewritten");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("C/f1").front().remote_path), "moved");
    EXPECT_EQ(metadata->getHardlinkCount("B/f1"), 0);
    EXPECT_EQ(metadata->getHardlinkCount("C/f1"), 0);

    metadata = restartMetadataStorage(test);
    EXPECT_FALSE(metadata->existsFile("A/f1"));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "rewritten");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("C/f1").front().remote_path), "moved");
}

TEST_F(MetadataPlainRewritableDiskTest, ReplaceFileThenHardLinkAndRewriteInSameTransaction)
{
    thread_local_rng.seed(42);

    const std::string test = "ReplaceFileThenHardLinkAndRewriteInSameTransaction";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        tx->createDirectory("C");
        size_t size_from = writeObject(object_storage, tx->generateObjectKeyForPath("A/f1").serialize(), "replacing");
        tx->createMetadataFile("A/f1", {StoredObject("f1", "f1", size_from)});
        size_t size_other = writeObject(object_storage, tx->generateObjectKeyForPath("B/other").serialize(), "other");
        tx->createMetadataFile("B/other", {StoredObject("other", "other", size_other)});
        tx->commit(DB::NoCommitOptions{});
    }

    /// The same through `replaceFile`. The target must not exist yet: for a move that copies the blob the target gets
    /// the default location of its own path, which is also the key a file already sitting there would have, so a
    /// pre-existing target hides a stale transaction view instead of exposing it.
    {
        auto tx = metadata->createTransaction();
        tx->replaceFile("A/f1", "B/f1");
        tx->createHardLink("B/f1", "C/f1");

        const auto new_key = tx->generateObjectKeyForPath("B/f1").serialize();
        size_t new_size = writeObject(object_storage, new_key, "rewritten");
        tx->createMetadataFile("B/f1", {StoredObject(new_key, "B/f1", new_size)});

        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsFile("A/f1"));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "rewritten");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("C/f1").front().remote_path), "replacing");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/other").front().remote_path), "other");

    metadata = restartMetadataStorage(test);
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "rewritten");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("C/f1").front().remote_path), "replacing");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/other").front().remote_path), "other");
}

TEST_F(MetadataPlainRewritableDiskTest, EmptyDirectoryMetadataIsNotLoadedAsRoot)
{
    thread_local_rng.seed(42);

    const std::string test = "EmptyDirectoryMetadataIsNotLoadedAsRoot";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("A/f1").serialize(), "data");
        tx->createMetadataFile("A/f1", {StoredObject("f1", "f1", size)});
        size_t root_size = writeObject(object_storage, tx->generateObjectKeyForPath("root.txt").serialize(), "root");
        tx->createMetadataFile("root.txt", {StoredObject("root.txt", "root.txt", root_size)});
        tx->createDirectory("B");
        tx->commit(DB::NoCommitOptions{});
    }

    const auto root_file_key = metadata->getStorageObjects("root.txt").front().remote_path;

    /// An interrupted write of `prefix.path` can leave the object empty and visible (`LocalObjectStorage` writes to the
    /// final key directly). Such an object does not contain the logical path of a directory, and only the reserved
    /// metadata object maps to the logical root, so it must be ignored: loading it as the root would hide the files of
    /// the root and send the lookups under it to the prefix of this directory.
    writeObject(object_storage, createMetadataObjectPath(metadata, "B"), "");

    metadata = restartMetadataStorage(test);
    EXPECT_FALSE(metadata->existsDirectory("B"));
    EXPECT_EQ(sorted(metadata->listDirectory("")), std::vector<std::string>({"A", "root.txt"}));
    ASSERT_EQ(metadata->getStorageObjects("root.txt").front().remote_path, root_file_key);
    EXPECT_EQ(readObject(object_storage, root_file_key), "root");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("A/f1").front().remote_path), "data");
}

/// The markers of the blob removals that are left in object storage, by the keys of the blobs they name.
static std::map<std::string, std::string> listBlobRemovalMarkers(const std::shared_ptr<IObjectStorage> & object_storage, const std::string & test)
{
    std::map<std::string, std::string> markers;
    for (const auto & path : listAllBlobs(test))
    {
        if (!path.contains("/__meta/__tombstone/"))
            continue;
        const auto content = readObject(object_storage, path);
        const auto marker = PlainRewritableLayout::parseTombstoneMarkerContent(content, fs::path(path).filename().string());
        EXPECT_EQ(marker.kind, PlainRewritableLayout::TombstoneMarker::Kind::BlobRemoval) << path << ": " << content;
        markers.emplace(marker.blob_key, path);
    }
    return markers;
}

/// The metadata-only operations on a directory with an explicit file list drop the last link to a blob by rewriting
/// `prefix.path` and delete the blob only in `finalize`. Nothing under the prefix of such a directory is listed on load,
/// so they mark the blob first. Here the deletions in `finalize` fail, as if the process died there: the markers have
/// to name the blobs, and the next load has to delete them and the markers, keeping the files that are still linked.
TEST_F(MetadataPlainRewritableDiskTest, BlobRemovalMarkersOfInterruptedCleanup)
{
    class FailingRemovalStorage : public LocalObjectStorage
    {
    public:
        using LocalObjectStorage::LocalObjectStorage;

        std::atomic<bool> fail_removals = false;

        void removeObjectIfExists(const StoredObject & object) override
        {
            if (fail_removals && !object.remote_path.contains("/__meta/"))
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Injected failure to remove '{}'", object.remote_path);
            LocalObjectStorage::removeObjectIfExists(object);
        }

        void removeObjectsIfExist(const StoredObjects & objects, StoredObjects * successful_objects) override /// NOLINT
        {
            for (const auto & object : objects)
            {
                removeObjectIfExists(object);
                if (successful_objects)
                    successful_objects->push_back(object);
            }
        }
    };

    thread_local_rng.seed(42);

    const std::string test = "BlobRemovalMarkersOfInterruptedCleanup";
    getMetadataStorage(test);
    auto object_storage = std::make_shared<FailingRemovalStorage>(LocalObjectStorageSettings("failing", getObjectStorage(test)->getCommonKeyPrefix(), false));
    auto metadata = std::make_shared<MetadataStorageFromPlainRewritableObjectStorage>(object_storage, "", hard_links_enabled);
    SCOPE_EXIT({ metadata->shutdown(); });

    auto write_file = [&](const auto & tx, const std::string & path, const std::string & data)
    {
        const auto key = tx->generateObjectKeyForPath(path).serialize();
        size_t size = writeObject(object_storage, key, data);
        tx->createMetadataFile(path, {StoredObject(key, path, size)});
    };

    /// A hard link from `A` switches `B` to the explicit form.
    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        write_file(tx, "A/shared", "shared");
        tx->createHardLink("A/shared", "B/shared");
        tx->commit(DB::NoCommitOptions{});
    }
    {
        auto tx = metadata->createTransaction();
        write_file(tx, "B/unlinked", "unlinked");
        write_file(tx, "B/source", "source");
        write_file(tx, "B/replaced", "replaced");
        write_file(tx, "B/rewritten", "old");
        tx->commit(DB::NoCommitOptions{});
    }
    ASSERT_TRUE(parsePrefixPath(readObject(object_storage, createMetadataObjectPath(metadata, "B"))).has_explicit_file_list);

    auto blob_key_of = [&](const std::string & path)
    {
        return fs::relative(metadata->getStorageObjects(path).front().remote_path, object_storage->getCommonKeyPrefix()).string();
    };
    const auto unlinked_blob = blob_key_of("B/unlinked");
    const auto replaced_blob = blob_key_of("B/replaced");
    const auto rewritten_blob = blob_key_of("B/rewritten");
    const auto source_blob = blob_key_of("B/source");

    object_storage->fail_removals = true;
    {
        auto tx = metadata->createTransaction();
        tx->unlinkFile("B/unlinked", /*if_exists=*/false, /*should_remove_objects=*/true);
        tx->replaceFile("B/source", "B/replaced");
        write_file(tx, "B/rewritten", "new");
        tx->commit(DB::NoCommitOptions{});
    }
    object_storage->fail_removals = false;

    EXPECT_FALSE(metadata->existsFile("B/unlinked"));
    EXPECT_FALSE(metadata->existsFile("B/source"));
    EXPECT_EQ(blob_key_of("B/replaced"), source_blob);
    EXPECT_NE(blob_key_of("B/rewritten"), rewritten_blob);

    /// The blobs are left, each with a marker that names it.
    const auto markers = listBlobRemovalMarkers(object_storage, test);
    EXPECT_EQ(markers.size(), 3u);
    for (const auto & blob : {unlinked_blob, replaced_blob, rewritten_blob})
    {
        EXPECT_TRUE(markers.contains(blob)) << blob;
        EXPECT_TRUE(object_storage->exists(StoredObject(object_storage->getCommonKeyPrefix() + "/" + blob))) << blob;
    }

    metadata->shutdown();
    auto reloaded = restartMetadataStorage(test);

    EXPECT_TRUE(listBlobRemovalMarkers(object_storage, test).empty());
    for (const auto & blob : {unlinked_blob, replaced_blob, rewritten_blob})
        EXPECT_FALSE(object_storage->exists(StoredObject(object_storage->getCommonKeyPrefix() + "/" + blob))) << blob;

    EXPECT_EQ(sorted(reloaded->listDirectory("B")), std::vector<std::string>({"replaced", "rewritten", "shared"}));
    EXPECT_EQ(readObject(object_storage, reloaded->getStorageObjects("B/replaced").front().remote_path), "source");
    EXPECT_EQ(readObject(object_storage, reloaded->getStorageObjects("B/rewritten").front().remote_path), "new");
    EXPECT_EQ(readObject(object_storage, reloaded->getStorageObjects("B/shared").front().remote_path), "shared");
    EXPECT_EQ(readObject(object_storage, reloaded->getStorageObjects("A/shared").front().remote_path), "shared");
}

/// The metadata object of the root in the explicit form is rewritten in place, so a process that dies in the middle
/// can leave it empty (`LocalObjectStorage` writes to the final key directly). Here it dies while it unlinks the last
/// link to a blob outside of the prefix of the root: the marker of the blob removal is written, and `prefix.path` of the
/// root is empty. The root is loaded from the listing of its prefix, which cannot tell whether the blob is still
/// linked, so neither the blob nor the marker may be deleted.
TEST_F(MetadataPlainRewritableDiskTest, EmptyRootMetadataKeepsBlobRemovalMarkers)
{
    thread_local_rng.seed(42);

    const std::string test = "EmptyRootMetadataKeepsBlobRemovalMarkers";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("A/f1").serialize(), "shared");
        tx->createMetadataFile("A/f1", {StoredObject("f1", "f1", size)});
        tx->createHardLink("A/f1", "root.txt");
        tx->commit(DB::NoCommitOptions{});
    }
    {
        auto tx = metadata->createTransaction();
        tx->unlinkFile("A/f1", /*if_exists=*/false, /*should_remove_objects=*/true);
        tx->commit(DB::NoCommitOptions{});
    }

    const auto blob_remote_path = metadata->getStorageObjects("root.txt").front().remote_path;
    const auto blob_key = fs::relative(blob_remote_path, object_storage->getCommonKeyPrefix()).string();
    ASSERT_FALSE(blob_key.starts_with(PlainRewritableLayout::ROOT_DIRECTORY_TOKEN));

    const std::string root_metadata_key = fmt::format("./{}/__meta/__root/prefix.path", test);
    ASSERT_TRUE(parsePrefixPath(readObject(object_storage, root_metadata_key)).has_explicit_file_list);

    const std::string marker_key = fmt::format("./{}/__meta/__tombstone/__removed.abcdefghijklmnop", test);
    writeObject(object_storage, marker_key, PlainRewritableLayout::makeBlobRemovalTombstoneContent(blob_key));
    writeObject(object_storage, root_metadata_key, "");

    metadata = restartMetadataStorage(test);
    EXPECT_TRUE(metadata->existsDirectory("A"));
    EXPECT_EQ(readObject(object_storage, blob_remote_path), "shared");
    EXPECT_TRUE(object_storage->exists(StoredObject(marker_key)));
}

namespace
{

/// Fails to read one object with `ENOENT`, as a transient `404` of an object storage.
class NotFoundOnReadStorage : public LocalObjectStorage
{
public:
    using LocalObjectStorage::LocalObjectStorage;

    std::string key_to_fail;
    mutable std::atomic<size_t> injected_failures = 0;

    std::unique_ptr<ReadBufferFromFileBase> readObject( /// NOLINT
        const StoredObject & object,
        const ReadSettings & read_settings,
        std::optional<size_t> read_hint = {},
        bool use_external_buffer = false,
        bool restrict_seek = false) const override
    {
        if (!key_to_fail.empty() && fs::path(object.remote_path).lexically_normal() == fs::path(key_to_fail).lexically_normal())
        {
            ++injected_failures;
            throw ErrnoException(fmt::format("Injected failure to read '{}'", object.remote_path), ErrorCodes::CANNOT_OPEN_FILE, ENOENT);
        }
        return LocalObjectStorage::readObject(object, read_settings, read_hint, use_external_buffer, restrict_seek);
    }
};

}

/// The last link to a blob is being removed when the process dies: the marker of the blob removal is written,
/// but `prefix.path` of the directory that links the blob is not rewritten yet. On the next start, reading that
/// directory object fails with `ENOENT` (as a transient `404` of an object storage), so the directory contributes
/// no references. Neither the blob nor the marker may be deleted, and a later clean load must still read the blob.
TEST_F(MetadataPlainRewritableDiskTest, UnreadableDirectoryKeepsBlobRemovalMarkers)
{
    thread_local_rng.seed(42);

    const std::string test = "UnreadableDirectoryKeepsBlobRemovalMarkers";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    /// `B/f1` links the blob of `A/f1`, and stays its only link.
    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("A/f1").serialize(), "shared");
        tx->createMetadataFile("A/f1", {StoredObject("f1", "f1", size)});
        tx->createHardLink("A/f1", "B/f1");
        tx->commit(DB::NoCommitOptions{});
    }
    {
        auto tx = metadata->createTransaction();
        tx->unlinkFile("A/f1", /*if_exists=*/false, /*should_remove_objects=*/true);
        tx->commit(DB::NoCommitOptions{});
    }

    const auto blob_remote_path = metadata->getStorageObjects("B/f1").front().remote_path;
    const auto blob_key = fs::relative(blob_remote_path, object_storage->getCommonKeyPrefix()).string();
    const auto b_metadata_key = createMetadataObjectPath(metadata, "B");
    ASSERT_TRUE(parsePrefixPath(readObject(object_storage, b_metadata_key)).has_explicit_file_list);

    const std::string marker_key = fmt::format("./{}/__meta/__tombstone/__removed.abcdefghijklmnop", test);
    writeObject(object_storage, marker_key, PlainRewritableLayout::makeBlobRemovalTombstoneContent(blob_key));
    metadata->shutdown();

    {
        auto failing_storage = std::make_shared<NotFoundOnReadStorage>(LocalObjectStorageSettings("failing", object_storage->getCommonKeyPrefix(), false));
        failing_storage->key_to_fail = b_metadata_key;
        auto failing_metadata = std::make_shared<MetadataStorageFromPlainRewritableObjectStorage>(failing_storage, "", hard_links_enabled);
        SCOPE_EXIT({ failing_metadata->shutdown(); });

        EXPECT_GT(failing_storage->injected_failures.load(), 0u);
        EXPECT_EQ(readObject(object_storage, blob_remote_path), "shared");
        EXPECT_TRUE(object_storage->exists(StoredObject(marker_key)));
    }

    /// A clean load sees that the blob is still linked: it keeps the blob and removes the marker.
    metadata = restartMetadataStorage(test);
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "shared");
    EXPECT_FALSE(object_storage->exists(StoredObject(marker_key)));
}

/// `RemoveRecursive` of `A` is committed, but its cleanup is interrupted: the subtree is left under a removed name with
/// a committed marker. The blob of `A/f1` is still linked from `B/f1`, so the removal keeps it. On the next start,
/// reading `prefix.path` of `B` fails, so the blob looks unreferenced. Nothing of the removal may be reclaimed then:
/// neither the shared blob, nor the objects of the subtree and its marker, and a later clean load must reclaim the
/// subtree but keep the blob.
TEST_F(MetadataPlainRewritableDiskTest, UnreadableDirectoryKeepsCommittedRemovals)
{
    thread_local_rng.seed(42);

    const std::string test = "UnreadableDirectoryKeepsCommittedRemovals";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("A/f1").serialize(), "shared");
        tx->createMetadataFile("A/f1", {StoredObject("f1", "f1", size)});
        tx->createHardLink("A/f1", "B/f1");
        tx->commit(DB::NoCommitOptions{});
    }

    const auto blob_remote_path = metadata->getStorageObjects("B/f1").front().remote_path;
    const auto a_metadata_key = createMetadataObjectPath(metadata, "A");
    const auto b_metadata_key = createMetadataObjectPath(metadata, "B");
    ASSERT_TRUE(parsePrefixPath(readObject(object_storage, b_metadata_key)).has_explicit_file_list);

    {
        FailPointInjection::enableFailPoint("plain_object_storage_fail_on_finalize");
        SCOPE_EXIT(FailPointInjection::disableFailPoint("plain_object_storage_fail_on_finalize"));
        auto tx = metadata->createTransaction();
        tx->removeRecursive("A", /*should_remove_objects=*/nullptr);
        tx->commit(DB::NoCommitOptions{});
    }
    EXPECT_FALSE(metadata->existsDirectory("A"));

    auto list_markers = [&]
    {
        std::vector<std::string> markers;
        for (const auto & path : listAllBlobs(test))
            if (path.contains("/__meta/__tombstone/"))
                markers.push_back(path);
        return markers;
    };

    const auto markers = list_markers();
    ASSERT_EQ(markers.size(), 1u);
    ASSERT_TRUE(object_storage->exists(StoredObject(a_metadata_key)));
    metadata->shutdown();

    {
        auto failing_storage = std::make_shared<NotFoundOnReadStorage>(LocalObjectStorageSettings("failing", object_storage->getCommonKeyPrefix(), false));
        failing_storage->key_to_fail = b_metadata_key;
        auto failing_metadata = std::make_shared<MetadataStorageFromPlainRewritableObjectStorage>(failing_storage, "", hard_links_enabled);
        SCOPE_EXIT({ failing_metadata->shutdown(); });

        EXPECT_GT(failing_storage->injected_failures.load(), 0u);
        EXPECT_FALSE(failing_metadata->existsDirectory("A"));
        EXPECT_EQ(readObject(object_storage, blob_remote_path), "shared");
        EXPECT_TRUE(object_storage->exists(StoredObject(a_metadata_key)));
        EXPECT_EQ(list_markers(), markers);
    }

    /// A clean load sees that the blob is still linked: it keeps the blob and reclaims the rest of the removal.
    metadata = restartMetadataStorage(test);
    EXPECT_FALSE(metadata->existsDirectory("A"));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "shared");
    EXPECT_FALSE(object_storage->exists(StoredObject(a_metadata_key)));
    EXPECT_TRUE(list_markers().empty());
}

/// The name of a file may contain a line feed, and then the key of its blob contains it too. A hard link writes this
/// key to the explicit file list of the target directory, where it is escaped, so it must be read back on the next
/// load. The marker of a blob removal escapes the key the same way, so the last link to such a blob can be removed.
TEST_F(MetadataPlainRewritableDiskTest, HardLinkOfFileWithLineFeedInName)
{
    using Kind = PlainRewritableLayout::TombstoneMarker::Kind;
    const std::string name = "__removed.abcdefghijklmnop";
    for (const auto & blob_key : std::vector<std::string>{"abc/f\nname", "abc/tab\there", "abc/back\\slash", "abc/\\n", "abc/plain"})
    {
        const auto content = PlainRewritableLayout::makeBlobRemovalTombstoneContent(blob_key);
        const auto marker = PlainRewritableLayout::parseTombstoneMarkerContent(content, name);
        EXPECT_EQ(marker.kind, Kind::BlobRemoval) << blob_key;
        EXPECT_EQ(marker.blob_key, blob_key);
        /// A torn content is never taken for a complete one.
        for (size_t size = 0; size < content.size(); ++size)
            EXPECT_EQ(PlainRewritableLayout::parseTombstoneMarkerContent(content.substr(0, size), name).kind, Kind::Malformed) << blob_key << " " << size;
    }
    /// A line feed or a tab that is not escaped is not what is written.
    for (const auto & escaped_key : std::vector<std::string>{"abc/f\nname", "abc/f\tname"})
        EXPECT_EQ(PlainRewritableLayout::parseTombstoneMarkerContent(PlainRewritableLayout::BLOB_REMOVAL_TOMBSTONE_PREFIX + escaped_key + "\n", name).kind, Kind::Malformed) << escaped_key;

    thread_local_rng.seed(42);

    const std::string test = "HardLinkOfFileWithLineFeedInName";
    const std::string source_path = "A/f\nname";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        const auto key = tx->generateObjectKeyForPath(source_path).serialize();
        size_t size = writeObject(object_storage, key, "shared");
        tx->createMetadataFile(source_path, {StoredObject(key, source_path, size)});
        tx->commit(DB::NoCommitOptions{});
    }
    {
        auto tx = metadata->createTransaction();
        tx->createHardLink(source_path, "B/link");
        tx->commit(DB::NoCommitOptions{});
    }

    const auto shared_remote_path = metadata->getStorageObjects(source_path).front().remote_path;
    const auto check_file_list = [&]
    {
        const auto b_prefix_path = parsePrefixPath(readObject(object_storage, createMetadataObjectPath(metadata, "B")));
        ASSERT_TRUE(b_prefix_path.has_explicit_file_list);
        ASSERT_EQ(b_prefix_path.files.size(), 1u);
        EXPECT_EQ(b_prefix_path.files[0].name, "link");
        EXPECT_EQ(b_prefix_path.files[0].blob_key, generateObjectKeyPrefixForDirectoryPath(metadata, "A") + "/f\nname");
    };
    check_file_list();

    metadata = restartMetadataStorage(test);
    check_file_list();
    EXPECT_EQ(sorted(metadata->listDirectory("A")), std::vector<std::string>({"f\nname"}));
    EXPECT_EQ(sorted(metadata->listDirectory("B")), std::vector<std::string>({"link"}));
    EXPECT_EQ(metadata->getStorageObjects("B/link").front().remote_path, shared_remote_path);
    EXPECT_EQ(readObject(object_storage, shared_remote_path), "shared");

    /// The last link is the one of the explicit directory, so its removal goes through the marker of a blob removal.
    {
        auto tx = metadata->createTransaction();
        tx->unlinkFile(source_path, /*if_exists=*/false, /*should_remove_objects=*/true);
        tx->commit(DB::NoCommitOptions{});
    }
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/link").front().remote_path), "shared");
    {
        auto tx = metadata->createTransaction();
        tx->unlinkFile("B/link", /*if_exists=*/false, /*should_remove_objects=*/true);
        tx->commit(DB::NoCommitOptions{});
    }
    EXPECT_FALSE(object_storage->exists(StoredObject(shared_remote_path)));
    EXPECT_TRUE(listBlobRemovalMarkers(object_storage, test).empty());

    metadata = restartMetadataStorage(test);
    EXPECT_TRUE(metadata->listDirectory("A").empty());
    EXPECT_TRUE(metadata->listDirectory("B").empty());
    EXPECT_FALSE(object_storage->exists(StoredObject(shared_remote_path)));
}

/// A replacement of an existing file keeps a backup of the target under a marker of a pending replacement, which
/// names the target. The name of the target may contain a line feed, which separates the fields of the marker, so
/// such a name is escaped. The replacement must work, be undone, and be rolled back by the next load.
TEST_F(MetadataPlainRewritableDiskTest, ReplaceOfFileWithLineFeedInName)
{
    using Kind = PlainRewritableLayout::TombstoneMarker::Kind;
    const std::string removed_name = "__removed.abcdefghijklmnop";

    /// The content for a name without a line feed is the one that older versions write and read.
    EXPECT_EQ(
        PlainRewritableLayout::makePendingReplaceTombstoneContent({.directory_remote_path = "abc", .file_name = "back\\slash", .size = 7}),
        "pending replace\nabc\nback\\slash\n7\n");

    for (const auto & file_name : std::vector<std::string>{"f\nname", "\n", "f\nna\\me", "f\n\tname", "f\\n\nname", "plain", "back\\slash", "tab\there"})
    {
        const auto content = PlainRewritableLayout::makePendingReplaceTombstoneContent({.directory_remote_path = "abc", .file_name = file_name, .size = 123});
        const auto marker = PlainRewritableLayout::parseTombstoneMarkerContent(content, removed_name);
        EXPECT_EQ(marker.kind, Kind::PendingReplace) << file_name;
        EXPECT_EQ(marker.pending_replace.directory_remote_path, "abc");
        EXPECT_EQ(marker.pending_replace.file_name, file_name);
        EXPECT_EQ(marker.pending_replace.size, 123u);
        /// A torn content is never taken for a complete one.
        for (size_t size = 0; size < content.size(); ++size)
            EXPECT_EQ(PlainRewritableLayout::parseTombstoneMarkerContent(content.substr(0, size), removed_name).kind, Kind::Malformed) << file_name << " " << size;
    }
    /// A tab that is not escaped, or a name that is not a single name, is not what is written.
    for (const auto & escaped_name : std::vector<std::string>{"f\tname", "a/b", "f\\nname/b", ".."})
        EXPECT_EQ(PlainRewritableLayout::parseTombstoneMarkerContent(
            PlainRewritableLayout::PENDING_REPLACE_ESCAPED_TOMBSTONE_PREFIX + "abc\n" + escaped_name + "\n1\n", removed_name).kind, Kind::Malformed) << escaped_name;

    thread_local_rng.seed(42);

    const std::string test = "ReplaceOfFileWithLineFeedInName";
    const std::string source_path = "/A/source";
    const std::string target_path = "/A/tar\nget";
    const std::string source_content = "the source file";
    const std::string target_content = "the target file, longer";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    std::string target_key;
    size_t target_size = 0;
    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("/A");

        auto source_size = writeObject(object_storage, tx->generateObjectKeyForPath(source_path).serialize(), source_content);
        tx->createMetadataFile(source_path, {StoredObject(source_path, "source", source_size)});

        target_key = tx->generateObjectKeyForPath(target_path).serialize();
        target_size = writeObject(object_storage, target_key, target_content);
        tx->createMetadataFile(target_path, {StoredObject(target_path, "target", target_size)});

        tx->commit(DB::NoCommitOptions{});
    }

    const auto objects_before = allObjects(object_storage, test);
    const auto check_not_replaced = [&]
    {
        EXPECT_EQ(sorted(metadata->listDirectory("/A")), (std::vector<std::string>{"source", "tar\nget"}));
        EXPECT_EQ(metadata->getStorageObjects(target_path).front().remote_path, target_key);
        EXPECT_EQ(readObject(object_storage, target_key), target_content);
        EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects(source_path).front().remote_path), source_content);
    };

    /// The replacement fails after the target is put aside under the marker of a pending replacement, and is undone.
    {
        FailPointInjection::enableFailPoint("plain_object_storage_copy_fail_on_file_move");
        SCOPE_EXIT(FailPointInjection::disableFailPoint("plain_object_storage_copy_fail_on_file_move"));

        auto tx = metadata->createTransaction();
        tx->replaceFile(source_path, target_path);
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }
    EXPECT_EQ(allObjects(object_storage, test), objects_before);
    metadata = restartMetadataStorage(test);
    check_not_replaced();

    /// As if a writer died after copying the source over the target, but before committing the replacement.
    writeObject(
        object_storage,
        fmt::format("./{}/__meta/__tombstone/{}", test, removed_name),
        PlainRewritableLayout::makePendingReplaceTombstoneContent(PlainRewritableLayout::PendingReplace{
            .directory_remote_path = fs::path(target_key).parent_path().filename(),
            .file_name = "tar\nget",
            .size = target_size,
        }));
    writeObject(object_storage, fmt::format("./{}/__root/{}", test, removed_name), target_content);
    writeObject(object_storage, target_key, source_content);

    /// The load restores the target from the backup and reclaims the backup with its marker.
    metadata = restartMetadataStorage(test);
    check_not_replaced();
    EXPECT_EQ(allObjects(object_storage, test), objects_before);

    {
        auto tx = metadata->createTransaction();
        tx->replaceFile(source_path, target_path);
        tx->commit(DB::NoCommitOptions{});
    }
    const auto check_replaced = [&]
    {
        EXPECT_EQ(sorted(metadata->listDirectory("/A")), (std::vector<std::string>{"tar\nget"}));
        EXPECT_EQ(metadata->getStorageObjects(target_path).front().remote_path, target_key);
        EXPECT_EQ(readObject(object_storage, target_key), source_content);
    };
    check_replaced();
    const auto objects_after = allObjects(object_storage, test);
    for (const auto & [key, _] : objects_after)
        EXPECT_THAT(key, testing::Not(testing::HasSubstr(PlainRewritableLayout::REMOVED_NAME_PREFIX)));

    metadata = restartMetadataStorage(test);
    check_replaced();
    EXPECT_EQ(allObjects(object_storage, test), objects_after);
}

/// The key of a blob is taken from the content of a marker of a blob removal, and the blob is deleted if nothing
/// links it. A key that names an object outside of the blobs of the disk must not be accepted: an absolute path
/// would discard the common key prefix, `..` would escape it, and a key under `__meta` would name metadata.
TEST_F(MetadataPlainRewritableDiskTest, BlobRemovalMarkerWithInvalidKeyRemovesNothing)
{
    using Kind = PlainRewritableLayout::TombstoneMarker::Kind;
    const std::string name = "__removed.abcdefghijklmnop";
    auto parse = [&](const std::string & blob_key)
    {
        return PlainRewritableLayout::parseTombstoneMarkerContent(PlainRewritableLayout::BLOB_REMOVAL_TOMBSTONE_PREFIX + blob_key + "\n", name).kind;
    };

    EXPECT_EQ(parse("abc/def"), Kind::BlobRemoval);
    EXPECT_EQ(parse("__root/file.txt"), Kind::BlobRemoval);
    for (const auto & blob_key : std::vector<std::string>{"/other/victim.bin", "../victim.bin", "a/../../victim.bin", "a/./b", ".", "__meta/a/prefix.path", "s3://other-bucket/victim.bin", std::string("a\0b", 3)})
        EXPECT_EQ(parse(blob_key), Kind::Malformed) << blob_key;

    /// The backup of a pending replacement is copied over its target, so the target is checked the same way.
    auto parse_replace = [&](const std::string & directory_remote_path, const std::string & file_name)
    {
        return PlainRewritableLayout::parseTombstoneMarkerContent(PlainRewritableLayout::makePendingReplaceTombstoneContent(
            {.directory_remote_path = directory_remote_path, .file_name = file_name, .size = 1}), name).kind;
    };
    EXPECT_EQ(parse_replace("abc", "file.txt"), Kind::PendingReplace);
    EXPECT_EQ(parse_replace(PlainRewritableLayout::ROOT_DIRECTORY_TOKEN, "file.txt"), Kind::PendingReplace);
    EXPECT_EQ(parse_replace("/other", "victim.bin"), Kind::Malformed);
    EXPECT_EQ(parse_replace("..", "victim.bin"), Kind::Malformed);
    EXPECT_EQ(parse_replace("abc", ".."), Kind::Malformed);
    EXPECT_EQ(parse_replace("abc", "a/b"), Kind::Malformed);
    EXPECT_EQ(parse_replace("abc/def", "victim.bin"), Kind::Malformed);
    EXPECT_EQ(parse_replace(PlainRewritableLayout::METADATA_DIRECTORY_TOKEN, "snapshot.bin"), Kind::Malformed);

    thread_local_rng.seed(42);

    const std::string test = "BlobRemovalMarkerWithInvalidKeyRemovesNothing";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);
    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->commit(DB::NoCommitOptions{});
    }

    /// An object next to the directory of the disk, and the metadata object of a directory of the disk.
    const std::string victim_key = fmt::format("./{}_victim.bin", test);
    writeObject(object_storage, victim_key, "victim");
    SCOPE_EXIT({ std::filesystem::remove(victim_key); });
    const auto a_metadata_key = createMetadataObjectPath(metadata, "A");
    const auto a_metadata_blob_key = fs::relative(a_metadata_key, object_storage->getCommonKeyPrefix()).string();

    const auto absolute_victim_key = fs::absolute(victim_key).lexically_normal().string();
    const std::vector<std::pair<std::string, std::string>> markers = {
        {"__removed.aaaaaaaaaaaaaaaa", absolute_victim_key},
        {"__removed.bbbbbbbbbbbbbbbb", fmt::format("../{}_victim.bin", test)},
        {"__removed.cccccccccccccccc", a_metadata_blob_key},
    };
    for (const auto & [marker_name, blob_key] : markers)
        writeObject(object_storage, fmt::format("./{}/__meta/__tombstone/{}", test, marker_name),
            PlainRewritableLayout::BLOB_REMOVAL_TOMBSTONE_PREFIX + blob_key + "\n");

    metadata = restartMetadataStorage(test);
    EXPECT_EQ(readObject(object_storage, victim_key), "victim");
    EXPECT_TRUE(metadata->existsDirectory("A"));
    EXPECT_TRUE(object_storage->exists(StoredObject(a_metadata_key)));
}

/// The keys of the blobs of a directory in the explicit form are read from its `prefix.path`, and the blobs of a removed
/// subtree are deleted on load. A key that names an object outside of the blobs of the disk must not be accepted there
/// either: here the subtree of a committed recursive removal lists an absolute key of an object next to the disk.
TEST_F(MetadataPlainRewritableDiskTest, ExplicitFileListWithInvalidKeyRemovesNothing)
{
    EXPECT_EQ(parsePrefixPath("a/\nfiles: 1\nf\tabc/def\t6\n").files.at(0).blob_key, "abc/def");
    for (const auto & blob_key : std::vector<std::string>{"/other/victim.bin", "../victim.bin", "a/../../victim.bin", "a/./b", "__meta/a/prefix.path", "s3://other-bucket/victim.bin"})
        EXPECT_THROW(parsePrefixPath(fmt::format("a/\nfiles: 1\nf\t{}\t6\n", blob_key)), Exception) << blob_key;

    thread_local_rng.seed(42);

    const std::string test = "ExplicitFileListWithInvalidKeyRemovesNothing";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    /// A hard link to `B` switches `A` to the explicit form.
    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("B/f1").serialize(), "shared");
        tx->createMetadataFile("B/f1", {StoredObject("f1", "f1", size)});
        tx->createHardLink("B/f1", "A/f1");
        tx->commit(DB::NoCommitOptions{});
    }

    const auto a_metadata_key = createMetadataObjectPath(metadata, "A");
    ASSERT_TRUE(parsePrefixPath(readObject(object_storage, a_metadata_key)).has_explicit_file_list);

    /// The removal is committed, but its cleanup is interrupted: the subtree is left under a removed name.
    {
        FailPointInjection::enableFailPoint("plain_object_storage_fail_on_finalize");
        SCOPE_EXIT(FailPointInjection::disableFailPoint("plain_object_storage_fail_on_finalize"));
        auto tx = metadata->createTransaction();
        tx->removeRecursive("A", /*should_remove_objects=*/nullptr);
        tx->commit(DB::NoCommitOptions{});
    }
    EXPECT_FALSE(metadata->existsDirectory("A"));
    ASSERT_TRUE(object_storage->exists(StoredObject(a_metadata_key)));
    metadata->shutdown();

    const std::string victim_key = fmt::format("./{}_victim.bin", test);
    writeObject(object_storage, victim_key, "victim");
    SCOPE_EXIT({ std::filesystem::remove(victim_key); });

    const auto original_contents = readObject(object_storage, a_metadata_key);
    const auto removed_logical_path = parsePrefixPath(original_contents).logical_path;
    writeObject(object_storage, a_metadata_key, fmt::format("{}\nfiles: 1\nf\t{}\t6\n", removed_logical_path, fs::absolute(victim_key).lexically_normal().string()));

    /// The forged file list makes the load fail, and nothing is deleted.
    EXPECT_THROW({
        auto broken = std::make_shared<MetadataStorageFromPlainRewritableObjectStorage>(object_storage, "", hard_links_enabled);
        broken->shutdown();
    }, Exception);
    EXPECT_EQ(readObject(object_storage, victim_key), "victim");
    EXPECT_TRUE(object_storage->exists(StoredObject(a_metadata_key)));

    /// With the original file list, the subtree is reclaimed, and the blob still linked from `B` is kept.
    writeObject(object_storage, a_metadata_key, original_contents);
    metadata = restartMetadataStorage(test);
    EXPECT_FALSE(object_storage->exists(StoredObject(a_metadata_key)));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "shared");
    EXPECT_EQ(readObject(object_storage, victim_key), "victim");
}

/// A metadata-only replacement of `B/target` by `A/source` rewrites `prefix.path` of `B` (which then references the
/// blob of the source), then of `A` (which then does not). When a later operation of the transaction fails, the rollback
/// has to restore `A` before `B`: here the rollback dies (the write fails for good) after its first rewrite, and the
/// content of the source must still be reachable after a reload.
TEST_F(MetadataPlainRewritableDiskTest, MetadataOnlyReplaceUndoKeepsTheMovedBlobReferenced)
{
    class FailingWriteStorage : public LocalObjectStorage
    {
    public:
        using LocalObjectStorage::LocalObjectStorage;

        std::string key_to_fail;
        std::atomic<size_t> writes_before_failure = 0;
        std::atomic<size_t> injected_failures = 0;

        std::unique_ptr<WriteBufferFromFileBase> writeObject( /// NOLINT
            const StoredObject & object,
            WriteMode mode,
            std::optional<ObjectAttributes> attributes,
            size_t buf_size,
            const WriteSettings & write_settings) override
        {
            if (!key_to_fail.empty() && fs::path(object.remote_path).lexically_normal() == fs::path(key_to_fail).lexically_normal())
            {
                if (writes_before_failure == 0)
                {
                    ++injected_failures;
                    throw Exception(ErrorCodes::CORRUPTED_DATA, "Injected failure to write '{}'", object.remote_path);
                }
                --writes_before_failure;
            }
            return LocalObjectStorage::writeObject(object, mode, std::move(attributes), buf_size, write_settings);
        }
    };

    thread_local_rng.seed(42);

    const std::string test = "MetadataOnlyReplaceUndoKeepsTheMovedBlobReferenced";
    getMetadataStorage(test);
    auto object_storage = std::make_shared<FailingWriteStorage>(LocalObjectStorageSettings("failing", getObjectStorage(test)->getCommonKeyPrefix(), false));
    auto metadata = std::make_shared<MetadataStorageFromPlainRewritableObjectStorage>(object_storage, "", hard_links_enabled);

    auto write_file = [&](const auto & tx, const std::string & path, const std::string & data)
    {
        const auto key = tx->generateObjectKeyForPath(path).serialize();
        size_t size = writeObject(object_storage, key, data);
        tx->createMetadataFile(path, {StoredObject(key, path, size)});
    };

    /// A hard link from `A` switches `B` to the explicit form, so the replacement is metadata-only.
    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        tx->createDirectory("C");
        write_file(tx, "A/shared", "shared");
        tx->createHardLink("A/shared", "B/shared");
        write_file(tx, "A/source", "source");
        write_file(tx, "B/target", "target");
        write_file(tx, "C/x", "x");
        tx->commit(DB::NoCommitOptions{});
    }
    ASSERT_TRUE(parsePrefixPath(readObject(object_storage, createMetadataObjectPath(metadata, "B"))).has_explicit_file_list);
    ASSERT_FALSE(parsePrefixPath(readObject(object_storage, createMetadataObjectPath(metadata, "C"))).has_explicit_file_list);

    /// The replacement rewrites `prefix.path` of `A` once, and every later rewrite of it fails.
    object_storage->key_to_fail = createMetadataObjectPath(metadata, "A");
    object_storage->writes_before_failure = 1;
    {
        /// Fails the move in `C`, which copies its blob, after the replacement.
        FailPointInjection::enableFailPoint("plain_object_storage_copy_fail_on_file_move");
        SCOPE_EXIT(FailPointInjection::disableFailPoint("plain_object_storage_copy_fail_on_file_move"));

        auto tx = metadata->createTransaction();
        tx->replaceFile("A/source", "B/target");
        tx->moveFile("C/x", "C/y");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }
    EXPECT_GT(object_storage->injected_failures.load(), 0u);
    object_storage->key_to_fail.clear();
    metadata->shutdown();

    auto reloaded = restartMetadataStorage(test);
    std::vector<std::string> contents;
    for (const auto & path : {"A/source", "B/target"})
        if (reloaded->existsFile(path))
            contents.push_back(readObject(object_storage, reloaded->getStorageObjects(path).front().remote_path));
    EXPECT_THAT(contents, testing::Contains("source"));
    EXPECT_EQ(readObject(object_storage, reloaded->getStorageObjects("A/shared").front().remote_path), "shared");
}

TEST_F(MetadataPlainRewritableDiskTest, HardLinksDisabled)
{
    thread_local_rng.seed(42);

    /// Without `enable_hard_links` the blob is copied, as before the hard links were implemented,
    /// and the layout stays in the implicit form, which older servers can read.
    hard_links_enabled = false;

    const std::string test = "HardLinksDisabled";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    EXPECT_FALSE(metadata->supportsHardLinks());

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        const auto key = tx->generateObjectKeyForPath("A/f1").serialize();
        EXPECT_TRUE(key.ends_with("/f1"));
        size_t size = writeObject(object_storage, key, "data");
        tx->createMetadataFile("A/f1", {StoredObject(key, "A/f1", size)});
        tx->commit(DB::NoCommitOptions{});
    }

    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("A/f1", "A/f2");
        tx->commit(DB::NoCommitOptions{});
    }

    /// A separate blob for every file.
    EXPECT_NE(metadata->getStorageObjects("A/f1").front().remote_path, metadata->getStorageObjects("A/f2").front().remote_path);
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("A/f2").front().remote_path), "data");
    EXPECT_EQ(metadata->getHardlinkCount("A/f1"), 0);

    const auto prefix_path_object = createMetadataObjectPath(metadata, "A");
    EXPECT_FALSE(parsePrefixPath(readObject(object_storage, prefix_path_object)).has_explicit_file_list);

    metadata = restartMetadataStorage(test);
    EXPECT_EQ(sorted(metadata->listDirectory("A")), std::vector<std::string>({"f1", "f2"}));
    EXPECT_EQ(metadata->getFileSize("A/f2"), 4u);
}

/// A directory in the explicit form may keep a blob at the default location of a removed file, because another file
/// still links to it. After `enable_hard_links` is turned off, the copy that stands in for a hard link to the same name
/// must not overwrite that blob.
TEST_F(MetadataPlainRewritableDiskTest, HardLinksDisabledCopyIntoExplicitDirectory)
{
    thread_local_rng.seed(42);

    const std::string test = "HardLinksDisabledCopyIntoExplicitDirectory";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("B");
        tx->createDirectory("C");
        tx->createDirectory("D");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("B/f1").serialize(), "shared");
        tx->createMetadataFile("B/f1", {StoredObject("f1", "f1", size)});
        size = writeObject(object_storage, tx->generateObjectKeyForPath("D/g").serialize(), "other");
        tx->createMetadataFile("D/g", {StoredObject("g", "g", size)});
        tx->createHardLink("B/f1", "C/f1");
        tx->commit(DB::NoCommitOptions{});
    }

    {
        auto tx = metadata->createTransaction();
        tx->unlinkFile("B/f1", /*if_exists=*/false, /*should_remove_objects=*/true);
        tx->commit(DB::NoCommitOptions{});
    }

    const auto shared_remote_path = metadata->getStorageObjects("C/f1").front().remote_path;

    hard_links_enabled = false;
    metadata = restartMetadataStorage(test);

    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("D/g", "B/f1");
        tx->commit(DB::NoCommitOptions{});
    }

    const auto copy_remote_path = metadata->getStorageObjects("B/f1").front().remote_path;
    EXPECT_NE(copy_remote_path, shared_remote_path);
    EXPECT_EQ(readObject(object_storage, copy_remote_path), "other");
    EXPECT_EQ(readObject(object_storage, shared_remote_path), "shared");

    const auto b_prefix_path = parsePrefixPath(readObject(object_storage, createMetadataObjectPath(metadata, "B")));
    EXPECT_TRUE(b_prefix_path.has_explicit_file_list);
    EXPECT_EQ(b_prefix_path.files.size(), 1u);

    metadata = restartMetadataStorage(test);
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "other");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("C/f1").front().remote_path), "shared");
}

/// Without `enable_hard_links` a hard link is a copy that runs at commit. A rewrite of the link in the same transaction
/// has to keep the new bytes: the copy would otherwise go to the same key as the rewrite and overwrite them.
TEST_F(MetadataPlainRewritableDiskTest, HardLinksDisabledRewriteLinkInTheSameTransaction)
{
    thread_local_rng.seed(42);

    hard_links_enabled = false;

    const std::string test = "HardLinksDisabledRewriteLink";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        const auto key = tx->generateObjectKeyForPath("A/f1").serialize();
        size_t size = writeObject(object_storage, key, "old bytes");
        tx->createMetadataFile("A/f1", {StoredObject(key, "A/f1", size)});
        tx->commit(DB::NoCommitOptions{});
    }

    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("A/f1", "B/f1");

        /// The link exists for the rest of the transaction, so the rewrite is planned as a rewrite of an existing file.
        const auto key = tx->generateObjectKeyForPath("B/f1").serialize();
        EXPECT_TRUE(key.ends_with("/f1"));
        size_t size = writeObject(object_storage, key, "new bytes");
        tx->createMetadataFile("B/f1", {StoredObject(key, "B/f1", size)});
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("A/f1").front().remote_path), "old bytes");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "new bytes");
    EXPECT_NE(metadata->getStorageObjects("A/f1").front().remote_path, metadata->getStorageObjects("B/f1").front().remote_path);
    EXPECT_EQ(metadata->getFileSize("B/f1"), 9u);

    /// The layout stays in the implicit form.
    EXPECT_FALSE(parsePrefixPath(readObject(object_storage, createMetadataObjectPath(metadata, "A"))).has_explicit_file_list);
    EXPECT_FALSE(parsePrefixPath(readObject(object_storage, createMetadataObjectPath(metadata, "B"))).has_explicit_file_list);

    metadata = restartMetadataStorage(test);
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("A/f1").front().remote_path), "old bytes");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "new bytes");
    EXPECT_EQ(metadata->getFileSize("B/f1"), 9u);
    EXPECT_EQ(listAllBlobs(test).size(), 4u);  /// Two `prefix.path` objects and two blobs.
}

/// Without `enable_hard_links` a moved hard link is a copy that the move carries from its original target at commit.
/// The copy cannot be superseded then, so a rewrite of the link in the same transaction is refused before any bytes are written.
TEST_F(MetadataPlainRewritableDiskTest, HardLinksDisabledMoveLinkInTheSameTransaction)
{
    thread_local_rng.seed(42);

    hard_links_enabled = false;

    const std::string test = "HardLinksDisabledMoveLink";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        tx->createDirectory("C");
        const auto key = tx->generateObjectKeyForPath("A/f1").serialize();
        size_t size = writeObject(object_storage, key, "old bytes");
        tx->createMetadataFile("A/f1", {StoredObject(key, "A/f1", size)});
        tx->commit(DB::NoCommitOptions{});
    }

    /// The moved link, the original path of the link, and the link in a moved directory.
    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("A/f1", "B/f1");
        tx->moveFile("B/f1", "C/f1");
        EXPECT_THROW(tx->generateObjectKeyForPath("C/f1"), DB::Exception);
        EXPECT_THROW(tx->generateObjectKeyForPath("B/f1"), DB::Exception);
    }
    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("A/f1", "B/f1");
        tx->moveDirectory("B", "D");
        EXPECT_THROW(tx->generateObjectKeyForPath("D/f1"), DB::Exception);
    }

    /// Without a rewrite the moved link keeps the bytes of the source.
    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("A/f1", "B/f1");
        tx->moveFile("B/f1", "C/f1");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsFile("B/f1"));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("C/f1").front().remote_path), "old bytes");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("A/f1").front().remote_path), "old bytes");

    metadata = restartMetadataStorage(test);
    EXPECT_FALSE(metadata->existsFile("B/f1"));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("C/f1").front().remote_path), "old bytes");
}

TEST_F(MetadataPlainRewritableDiskTest, UnlinkSharedFileUndo)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("UnlinkSharedFileUndo");
    auto object_storage = getObjectStorage("UnlinkSharedFileUndo");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("B");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("A/f1").serialize(), "shared");
        tx->createMetadataFile("A/f1", {StoredObject("f1", "f1", size)});
        tx->createHardLink("A/f1", "B/f1");
        tx->commit(DB::NoCommitOptions{});
    }

    const auto a_prefix_path_before = readObject(object_storage, createMetadataObjectPath(metadata, "A"));
    const auto b_prefix_path_before = readObject(object_storage, createMetadataObjectPath(metadata, "B"));

    {
        auto tx = metadata->createTransaction();
        tx->unlinkFile("A/f1", /*if_exists=*/false, /*should_remove_objects=*/true);
        tx->unlinkFile("B/f1", /*if_exists=*/false, /*should_remove_objects=*/true);
        tx->moveFile("non-existing", "other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
        EXPECT_TRUE(tx->getSubmittedForRemovalBlobs().empty());
    }

    EXPECT_TRUE(metadata->existsFile("A/f1"));
    EXPECT_TRUE(metadata->existsFile("B/f1"));
    EXPECT_EQ(metadata->getHardlinkCount("A/f1"), 1);
    EXPECT_EQ(readObject(object_storage, createMetadataObjectPath(metadata, "A")), a_prefix_path_before);
    EXPECT_EQ(readObject(object_storage, createMetadataObjectPath(metadata, "B")), b_prefix_path_before);

    metadata = restartMetadataStorage("UnlinkSharedFileUndo");
    EXPECT_TRUE(metadata->existsFile("A/f1"));
    EXPECT_TRUE(metadata->existsFile("B/f1"));
    EXPECT_EQ(metadata->getHardlinkCount("A/f1"), 1);
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("B/f1").front().remote_path), "shared");
}

TEST_F(MetadataPlainRewritableDiskTest, MoveDirectoryKeepsExplicitFileList)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("MoveDirectoryKeepsExplicitFileList");
    auto object_storage = getObjectStorage("MoveDirectoryKeepsExplicitFileList");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectoryRecursive("B/sub");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("A/f1").serialize(), "shared");
        tx->createMetadataFile("A/f1", {StoredObject("f1", "f1", size)});
        tx->createHardLink("A/f1", "B/sub/f1");
        tx->commit(DB::NoCommitOptions{});
    }

    {
        auto tx = metadata->createTransaction();
        tx->moveDirectory("B", "MOVED");
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsDirectory("B"));
    EXPECT_TRUE(metadata->existsFile("MOVED/sub/f1"));
    EXPECT_EQ(metadata->getHardlinkCount("MOVED/sub/f1"), 1);

    const auto prefix_path = parsePrefixPath(readObject(object_storage, createMetadataObjectPath(metadata, "MOVED/sub")));
    EXPECT_TRUE(prefix_path.has_explicit_file_list);
    EXPECT_EQ(prefix_path.logical_path, "MOVED/sub/");
    ASSERT_EQ(prefix_path.files.size(), 1u);
    EXPECT_EQ(prefix_path.files[0].blob_key, generateObjectKeyPrefixForDirectoryPath(metadata, "A") + "/f1");

    metadata = restartMetadataStorage("MoveDirectoryKeepsExplicitFileList");
    EXPECT_TRUE(metadata->existsFile("MOVED/sub/f1"));
    EXPECT_EQ(metadata->getStorageObjects("MOVED/sub/f1").front().remote_path, metadata->getStorageObjects("A/f1").front().remote_path);
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("MOVED/sub/f1").front().remote_path), "shared");
}

TEST(PlainRewritablePrefixPath, ImplicitForm)
{
    DirectoryRemoteInfo directory{.remote_path = "aaealinyzgdzycgcnpgaapdssrjirnnr", .etag = "", .files = {{"f1", FileRemoteInfo{.bytes_size = 1, .last_modified = 0, .blob_key = {}}}}};
    EXPECT_EQ(serializePrefixPath("hello/world/", directory), "hello/world/");

    const auto parsed = parsePrefixPath("hello/world/");
    EXPECT_EQ(parsed.logical_path, "hello/world/");
    EXPECT_FALSE(parsed.has_explicit_file_list);
    EXPECT_TRUE(parsed.files.empty());
}

TEST(PlainRewritablePrefixPath, ExplicitForm)
{
    DirectoryRemoteInfo directory{
        .remote_path = "aaealinyzgdzycgcnpgaapdssrjirnnr",
        .etag = "",
        .files = {
            {"upyachka.bin", FileRemoteInfo{.bytes_size = 567, .last_modified = 0, .blob_key = {}}},
            {"hello.json", FileRemoteInfo{.bytes_size = 1234, .last_modified = 0, .blob_key = "gfkoqxvyhaasroiodbeurnftnwieiihy/hello.json"}},
            {"with\ttab\nand newline", FileRemoteInfo{.bytes_size = 0, .last_modified = 0, .blob_key = "gfkoqxvyhaasroiodbeurnftnwieiihy/w\tf"}},
        },
        .has_explicit_file_list = true,
    };

    const auto serialized = serializePrefixPath("hello/world/", directory);
    EXPECT_EQ(
        serialized,
        "hello/world/\n"
        "files: 3\n"
        "hello.json\tgfkoqxvyhaasroiodbeurnftnwieiihy/hello.json\t1234\n"
        "upyachka.bin\taaealinyzgdzycgcnpgaapdssrjirnnr/upyachka.bin\t567\n"
        "with\\ttab\\nand newline\tgfkoqxvyhaasroiodbeurnftnwieiihy/w\\tf\t0\n");

    const auto parsed = parsePrefixPath(serialized);
    EXPECT_EQ(parsed.logical_path, "hello/world/");
    EXPECT_TRUE(parsed.has_explicit_file_list);
    ASSERT_EQ(parsed.files.size(), 3u);
    EXPECT_EQ(parsed.files[0].name, "hello.json");
    EXPECT_EQ(parsed.files[0].blob_key, "gfkoqxvyhaasroiodbeurnftnwieiihy/hello.json");
    EXPECT_EQ(parsed.files[0].bytes_size, 1234u);
    EXPECT_EQ(parsed.files[1].name, "upyachka.bin");
    EXPECT_EQ(parsed.files[1].blob_key, "aaealinyzgdzycgcnpgaapdssrjirnnr/upyachka.bin");
    EXPECT_EQ(parsed.files[1].bytes_size, 567u);
    EXPECT_EQ(parsed.files[2].name, "with\ttab\nand newline");
    EXPECT_EQ(parsed.files[2].blob_key, "gfkoqxvyhaasroiodbeurnftnwieiihy/w\tf");

    EXPECT_EQ(parsePrefixPath("A/\nfiles: 0\n").files.size(), 0u);
    EXPECT_TRUE(parsePrefixPath("A/\nfiles: 0\n").has_explicit_file_list);

    EXPECT_THROW(parsePrefixPath("A/\nfiles:"), Exception);
    EXPECT_THROW(parsePrefixPath("A/\nfiles: 1\n"), Exception);
    EXPECT_THROW(parsePrefixPath("A/\nfiles: 1\nonly_name\n"), Exception);
    EXPECT_THROW(parsePrefixPath("A/\nfiles: 1\na\tb\t1\nc\td\t2\n"), Exception);
    EXPECT_THROW(parsePrefixPath("A/\nfiles: 1\na\tb\tx\n"), Exception);
}




/// An object storage call can write and then report a failure, so `execute` cannot know from its own return values
/// what it has already changed. Here the copy that publishes the blob under its new key succeeds and the call fails
/// afterwards; without the reversal converging on the state the transaction started from, the blob would stay, and a
/// directory reports whatever blobs sit under its prefix - so a restart would show a file the transaction never
/// committed.
TEST_F(MetadataPlainRewritableDiskTest, MoveFileUndoRemovesABlobPublishedByAFailedCall)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("MoveFilePublishedBlob");
    auto object_storage = getObjectStorage("MoveFilePublishedBlob");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("/A");
        auto size_bytes = writeObject(object_storage, tx->generateObjectKeyForPath("/A/source").serialize(), "the source file");
        tx->createMetadataFile("/A/source", {StoredObject("/A/source", "source", size_bytes)});
        tx->commit(DB::NoCommitOptions{});
    }

    const auto source_blob = metadata->getStorageObjects("/A/source").front().remote_path;
    const auto objects_before = listAllBlobs("MoveFilePublishedBlob");

    {
        FailPointInjection::enableFailPoint("plain_object_storage_fail_after_copy_on_file_move");
        SCOPE_EXIT(FailPointInjection::disableFailPoint("plain_object_storage_fail_after_copy_on_file_move"));

        auto tx = metadata->createTransaction();
        tx->moveFile("/A/source", "/A/moved");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    EXPECT_EQ(readObject(object_storage, source_blob), "the source file");
    EXPECT_EQ(listAllBlobs("MoveFilePublishedBlob"), objects_before);

    metadata = restartMetadataStorage("MoveFilePublishedBlob");
    EXPECT_TRUE(metadata->existsFile("/A/source"));
    EXPECT_FALSE(metadata->existsFile("/A/moved"));
}


/// A commit that fails must leave object storage as it found it. The transactions below end with an operation that
/// fails on its own, so no fault has to be injected to reach the reversal, and each one asserts that every object of
/// the disk is back with the contents it had. `03008_s3_plain_rewritable_fault` covers the same thing end to end.
TEST_F(MetadataPlainRewritableDiskTest, UndoRestoresAMovedDirectoryTree)
{
    auto metadata = getMetadataStorage("UndoMovedTree");
    auto object_storage = getObjectStorage("UndoMovedTree");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->createDirectory("A/B");
        tx->createDirectoryRecursive("A/B/C/D");
        tx->commit(DB::NoCommitOptions{});
    }

    const auto objects_before = allObjects(object_storage, "UndoMovedTree");

    {
        /// The move rewrites the marker of every directory of the subtree, and the file move fails on its own.
        auto tx = metadata->createTransaction();
        tx->moveDirectory("A", "MOVED");
        tx->moveFile("non-existing", "other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    EXPECT_EQ(allObjects(object_storage, "UndoMovedTree"), objects_before);

    metadata = restartMetadataStorage("UndoMovedTree");
    EXPECT_TRUE(metadata->existsDirectory("A/B/C/D"));
    EXPECT_FALSE(metadata->existsDirectory("MOVED"));
}

TEST_F(MetadataPlainRewritableDiskTest, UndoRestoresAnUnlinkedFile)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("UndoUnlink");
    auto object_storage = getObjectStorage("UndoUnlink");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("/A");
        auto size_bytes = writeObject(object_storage, tx->generateObjectKeyForPath("/A/file").serialize(), "the file");
        tx->createMetadataFile("/A/file", {StoredObject("/A/file", "file", size_bytes)});
        tx->commit(DB::NoCommitOptions{});
    }

    const auto objects_before = allObjects(object_storage, "UndoUnlink");

    {
        /// Unlinking a file whose blob is not shared removes the blob, so the reversal has to put it back.
        auto tx = metadata->createTransaction();
        tx->unlinkFile("/A/file", /*if_exists=*/false, /*should_remove_objects=*/true);
        tx->moveFile("non-existing", "other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    EXPECT_EQ(allObjects(object_storage, "UndoUnlink"), objects_before);

    metadata = restartMetadataStorage("UndoUnlink");
    EXPECT_TRUE(metadata->existsFile("/A/file"));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/file").front().remote_path), "the file");
}

TEST_F(MetadataPlainRewritableDiskTest, UndoRestoresAMovedFile)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("UndoMovedFile");
    auto object_storage = getObjectStorage("UndoMovedFile");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("/A");
        auto size_bytes = writeObject(object_storage, tx->generateObjectKeyForPath("/A/source").serialize(), "the source file");
        tx->createMetadataFile("/A/source", {StoredObject("/A/source", "source", size_bytes)});
        tx->commit(DB::NoCommitOptions{});
    }

    const auto objects_before = allObjects(object_storage, "UndoMovedFile");

    {
        auto tx = metadata->createTransaction();
        tx->moveFile("/A/source", "/A/moved");
        tx->moveFile("non-existing", "other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    EXPECT_EQ(allObjects(object_storage, "UndoMovedFile"), objects_before);

    metadata = restartMetadataStorage("UndoMovedFile");
    EXPECT_TRUE(metadata->existsFile("/A/source"));
    EXPECT_FALSE(metadata->existsFile("/A/moved"));
}

TEST_F(MetadataPlainRewritableDiskTest, UndoRestoresAReplacedFile)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("UndoReplacedFile");
    auto object_storage = getObjectStorage("UndoReplacedFile");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("/A");

        auto source_size = writeObject(object_storage, tx->generateObjectKeyForPath("/A/source").serialize(), "the source file");
        tx->createMetadataFile("/A/source", {StoredObject("/A/source", "source", source_size)});

        auto target_size = writeObject(object_storage, tx->generateObjectKeyForPath("/A/target").serialize(), "the target file");
        tx->createMetadataFile("/A/target", {StoredObject("/A/target", "target", target_size)});

        tx->commit(DB::NoCommitOptions{});
    }

    const auto objects_before = allObjects(object_storage, "UndoReplacedFile");

    {
        /// This fault stops the move once both blobs have been put aside and the target has been removed, so the
        /// reversal has to restore two blobs and drop two copies rather than undo an operation that never began.
        FailPointInjection::enableFailPoint("plain_object_storage_copy_fail_on_file_move");
        SCOPE_EXIT(FailPointInjection::disableFailPoint("plain_object_storage_copy_fail_on_file_move"));

        auto tx = metadata->createTransaction();
        tx->replaceFile("/A/source", "/A/target");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }

    EXPECT_EQ(allObjects(object_storage, "UndoReplacedFile"), objects_before);

    metadata = restartMetadataStorage("UndoReplacedFile");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/source").front().remote_path), "the source file");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/target").front().remote_path), "the target file");
}

static void expectCommitReportsDivergence(const MetadataTransactionPtr & tx, const std::string & missing_blob)
{
    try
    {
        tx->commit(DB::NoCommitOptions{});
        ADD_FAILURE() << "The commit of a transaction that needs a missing blob succeeded";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA) << e.message();
        EXPECT_THAT(e.message(), testing::HasSubstr("diverged"));
        EXPECT_THAT(e.message(), testing::HasSubstr(missing_blob));
        EXPECT_THAT(e.message(), testing::Not(testing::HasSubstr("did not complete")));
    }
}

TEST_F(MetadataPlainRewritableDiskTest, UnlinkOfFileWithoutBlob)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("UnlinkWithoutBlob");
    auto object_storage = getObjectStorage("UnlinkWithoutBlob");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("/A");
        auto size_bytes = writeObject(object_storage, tx->generateObjectKeyForPath("/A/file").serialize(), "the file");
        tx->createMetadataFile("/A/file", {StoredObject("/A/file", "file", size_bytes)});
        tx->commit(DB::NoCommitOptions{});
    }

    const auto blob = metadata->getStorageObjects("/A/file").front().remote_path;
    object_storage->removeObjectIfExists(StoredObject(blob));
    const auto objects_before = allObjects(object_storage, "UnlinkWithoutBlob");

    auto tx = metadata->createTransaction();
    tx->unlinkFile("/A/file", /*if_exists=*/false, /*should_remove_objects=*/true);
    expectCommitReportsDivergence(tx, blob);

    EXPECT_EQ(allObjects(object_storage, "UnlinkWithoutBlob"), objects_before);
    EXPECT_TRUE(metadata->existsFile("/A/file"));
}

TEST_F(MetadataPlainRewritableDiskTest, ReplaceFromFileWithoutBlobKeepsTarget)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("ReplaceWithoutBlob");
    auto object_storage = getObjectStorage("ReplaceWithoutBlob");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("/A");

        auto source_size = writeObject(object_storage, tx->generateObjectKeyForPath("/A/source").serialize(), "the source file");
        tx->createMetadataFile("/A/source", {StoredObject("/A/source", "source", source_size)});

        auto target_size = writeObject(object_storage, tx->generateObjectKeyForPath("/A/target").serialize(), "the target file");
        tx->createMetadataFile("/A/target", {StoredObject("/A/target", "target", target_size)});

        tx->commit(DB::NoCommitOptions{});
    }

    const auto source_blob = metadata->getStorageObjects("/A/source").front().remote_path;
    const auto target_blob = metadata->getStorageObjects("/A/target").front().remote_path;
    object_storage->removeObjectIfExists(StoredObject(source_blob));
    const auto objects_before = allObjects(object_storage, "ReplaceWithoutBlob");

    /// The move must fail before it touches the target.
    auto tx = metadata->createTransaction();
    tx->replaceFile("/A/source", "/A/target");
    expectCommitReportsDivergence(tx, source_blob);

    EXPECT_EQ(allObjects(object_storage, "ReplaceWithoutBlob"), objects_before);
    EXPECT_EQ(readObject(object_storage, target_blob), "the target file");

    metadata = restartMetadataStorage("ReplaceWithoutBlob");
    EXPECT_TRUE(metadata->existsFile("/A/target"));
    EXPECT_FALSE(metadata->existsFile("/A/source"));
}

TEST_F(MetadataPlainRewritableDiskTest, CopyOfFileWithoutBlob)
{
    thread_local_rng.seed(42);

    /// With hard links, `createHardLink` copies no blob.
    hard_links_enabled = false;

    auto metadata = getMetadataStorage("CopyWithoutBlob");
    auto object_storage = getObjectStorage("CopyWithoutBlob");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("/A");
        auto size_bytes = writeObject(object_storage, tx->generateObjectKeyForPath("/A/file").serialize(), "the file");
        tx->createMetadataFile("/A/file", {StoredObject("/A/file", "file", size_bytes)});
        tx->commit(DB::NoCommitOptions{});
    }

    const auto blob = metadata->getStorageObjects("/A/file").front().remote_path;
    object_storage->removeObjectIfExists(StoredObject(blob));
    const auto objects_before = allObjects(object_storage, "CopyWithoutBlob");

    auto tx = metadata->createTransaction();
    tx->createHardLink("/A/file", "/A/copy");
    expectCommitReportsDivergence(tx, blob);

    EXPECT_EQ(allObjects(object_storage, "CopyWithoutBlob"), objects_before);
    EXPECT_TRUE(metadata->existsFile("/A/file"));
    EXPECT_FALSE(metadata->existsFile("/A/copy"));
}

/// Throws its own exception type from `copyObject`, as the Azure SDK does.
class LocalObjectStorageWithForeignErrors final : public LocalObjectStorage
{
public:
    using LocalObjectStorage::LocalObjectStorage;

    void copyObject( /// NOLINT
        const StoredObject & object_from,
        const StoredObject & object_to,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        std::optional<ObjectAttributes> object_to_attributes) override
    {
        if (!before_copy_of.empty() && object_from.remote_path.starts_with(before_copy_of))
            before_copy();
        if (!exists(object_from))
            throw std::runtime_error("The source object does not exist");
        if (object_from.remote_path == fail_copy_of)
        {
            const std::string partial = "partial";
            auto out = writeObject(object_to, WriteMode::Rewrite);
            out->write(partial.data(), partial.size());
            out->finalize();
            throw std::runtime_error("Injected foreign error");
        }
        LocalObjectStorage::copyObject(object_from, object_to, read_settings, write_settings, object_to_attributes);
    }

    void removeObjectIfExists(const StoredObject & object) override
    {
        if (object.remote_path == fail_remove_of)
            throw std::runtime_error("Injected foreign error");
        LocalObjectStorage::removeObjectIfExists(object);
    }

    /// The copy of this existing key fails after it wrote a part of the blob.
    std::string fail_copy_of;

    /// The removal of this key fails.
    std::string fail_remove_of;

    /// Runs before a copy from a key with this prefix, as an outside deleter does.
    std::string before_copy_of;
    std::function<void()> before_copy;
};

TEST_F(MetadataPlainRewritableDiskTest, UnlinkOfFileWithoutBlobOnForeignErrors)
{
    thread_local_rng.seed(42);

    const std::string key_prefix = "UnlinkWithoutBlobForeignErrors";
    fs::remove_all("./" + key_prefix);
    SCOPE_EXIT(fs::remove_all("./" + key_prefix));

    auto object_storage = std::make_shared<LocalObjectStorageWithForeignErrors>(
        LocalObjectStorageSettings("test", "./" + key_prefix, /*read_only_=*/false));
    auto metadata = std::make_shared<MetadataStorageFromPlainRewritableObjectStorage>(object_storage, "", /*hard_links_enabled_=*/ false);
    SCOPE_EXIT(object_storage->shutdown());
    SCOPE_EXIT(metadata->shutdown());

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("/A");
        auto a_size = writeObject(object_storage, tx->generateObjectKeyForPath("/A/a").serialize(), "file a");
        tx->createMetadataFile("/A/a", {StoredObject("/A/a", "a", a_size)});
        auto b_size = writeObject(object_storage, tx->generateObjectKeyForPath("/A/b").serialize(), "file b");
        tx->createMetadataFile("/A/b", {StoredObject("/A/b", "b", b_size)});
        tx->commit(DB::NoCommitOptions{});
    }

    const auto b_blob = metadata->getStorageObjects("/A/b").front().remote_path;
    object_storage->removeObjectIfExists(StoredObject(b_blob));
    const auto objects_before = allObjects(object_storage, key_prefix);

    /// The rollback must restore the first unlink.
    auto tx = metadata->createTransaction();
    tx->unlinkFile("/A/a", /*if_exists=*/false, /*should_remove_objects=*/true);
    tx->unlinkFile("/A/b", /*if_exists=*/false, /*should_remove_objects=*/true);
    expectCommitReportsDivergence(tx, b_blob);

    EXPECT_EQ(allObjects(object_storage, key_prefix), objects_before);
}

TEST_F(MetadataPlainRewritableDiskTest, ForeignErrorRollsBackTransaction)
{
    thread_local_rng.seed(42);

    const std::string key_prefix = "ForeignErrorRollback";
    fs::remove_all("./" + key_prefix);
    SCOPE_EXIT(fs::remove_all("./" + key_prefix));

    auto object_storage = std::make_shared<LocalObjectStorageWithForeignErrors>(
        LocalObjectStorageSettings("test", "./" + key_prefix, /*read_only_=*/false));
    auto metadata = std::make_shared<MetadataStorageFromPlainRewritableObjectStorage>(object_storage, "", /*hard_links_enabled_=*/ false);
    SCOPE_EXIT(object_storage->shutdown());
    SCOPE_EXIT(metadata->shutdown());

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("/A");
        auto other_size = writeObject(object_storage, tx->generateObjectKeyForPath("/A/other").serialize(), "the other file");
        tx->createMetadataFile("/A/other", {StoredObject("/A/other", "other", other_size)});
        auto source_size = writeObject(object_storage, tx->generateObjectKeyForPath("/A/source").serialize(), "the source file");
        tx->createMetadataFile("/A/source", {StoredObject("/A/source", "source", source_size)});
        auto target_size = writeObject(object_storage, tx->generateObjectKeyForPath("/A/target").serialize(), "the target file");
        tx->createMetadataFile("/A/target", {StoredObject("/A/target", "target", target_size)});
        tx->commit(DB::NoCommitOptions{});
    }

    object_storage->fail_copy_of = metadata->getStorageObjects("/A/target").front().remote_path;
    const auto objects_before = allObjects(object_storage, key_prefix);
    const auto rollbacks_before = ProfileEvents::global_counters[ProfileEvents::MetadataTransactionRollbacks];
    const auto failed_rollbacks_before = ProfileEvents::global_counters[ProfileEvents::MetadataTransactionRollbacksFailed];

    /// The backup of the target fails halfway, after the unlink and after the move saved the source. The original error
    /// reaches the caller, so the callers that check its type still can.
    auto tx = metadata->createTransaction();
    tx->unlinkFile("/A/other", /*if_exists=*/false, /*should_remove_objects=*/true);
    tx->replaceFile("/A/source", "/A/target");
    try
    {
        tx->commit(DB::NoCommitOptions{});
        ADD_FAILURE() << "The commit of a transaction with a failed copy succeeded";
    }
    catch (const std::runtime_error & e)
    {
        EXPECT_THAT(e.what(), testing::HasSubstr("Injected foreign error"));
    }

    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::MetadataTransactionRollbacks] - rollbacks_before, 1u);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::MetadataTransactionRollbacksFailed], failed_rollbacks_before);
    EXPECT_EQ(allObjects(object_storage, key_prefix), objects_before);
    EXPECT_TRUE(metadata->existsFile("/A/other"));
    EXPECT_TRUE(metadata->existsFile("/A/source"));
    EXPECT_TRUE(metadata->existsFile("/A/target"));
}

/// The cleanup of a terminated instance deletes its whole prefix while a transaction still runs.
TEST_F(MetadataPlainRewritableDiskTest, PrefixRemovedDuringTransaction)
{
    thread_local_rng.seed(42);

    const std::string key_prefix = "PrefixRemovedDuringTransaction";
    fs::remove_all("./" + key_prefix);
    SCOPE_EXIT(fs::remove_all("./" + key_prefix));

    auto object_storage = std::make_shared<LocalObjectStorageWithForeignErrors>(
        LocalObjectStorageSettings("test", "./" + key_prefix, /*read_only_=*/false));
    auto metadata = std::make_shared<MetadataStorageFromPlainRewritableObjectStorage>(object_storage, "", /*hard_links_enabled_=*/ false);
    SCOPE_EXIT(object_storage->shutdown());
    SCOPE_EXIT(metadata->shutdown());

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("/A");
        auto a_size = writeObject(object_storage, tx->generateObjectKeyForPath("/A/a").serialize(), "file a");
        tx->createMetadataFile("/A/a", {StoredObject("/A/a", "a", a_size)});
        auto b_size = writeObject(object_storage, tx->generateObjectKeyForPath("/A/b").serialize(), "file b");
        tx->createMetadataFile("/A/b", {StoredObject("/A/b", "b", b_size)});
        tx->commit(DB::NoCommitOptions{});
    }

    object_storage->before_copy_of = metadata->getStorageObjects("/A/b").front().remote_path;
    object_storage->before_copy = [&] { for (const auto & blob : listAllBlobs(key_prefix)) fs::remove(blob); };

    /// The prefix goes after the unlink of `a` removed its blob, so its temporary copy goes too.
    auto tx = metadata->createTransaction();
    tx->unlinkFile("/A/a", /*if_exists=*/false, /*should_remove_objects=*/true);
    tx->unlinkFile("/A/b", /*if_exists=*/false, /*should_remove_objects=*/true);
    try
    {
        tx->commit(DB::NoCommitOptions{});
        ADD_FAILURE() << "The commit of a transaction whose objects were deleted succeeded";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA) << e.message();
        EXPECT_THAT(e.message(), testing::HasSubstr("Cannot restore the blob of the file '/A/a'"));
        EXPECT_THAT(e.message(), testing::HasSubstr("(CORRUPTED_DATA)"));
        EXPECT_THAT(e.message(), testing::HasSubstr("did not complete"));
    }
}

/// The move has overwritten the target, and its backup is gone, so the rollback cannot report success.
TEST_F(MetadataPlainRewritableDiskTest, MoveTargetBackupRemovedDuringTransaction)
{
    thread_local_rng.seed(42);

    const std::string key_prefix = "MoveTargetBackupRemoved";
    fs::remove_all("./" + key_prefix);
    SCOPE_EXIT(fs::remove_all("./" + key_prefix));

    auto object_storage = std::make_shared<LocalObjectStorageWithForeignErrors>(
        LocalObjectStorageSettings("test", "./" + key_prefix, /*read_only_=*/false));
    auto metadata = std::make_shared<MetadataStorageFromPlainRewritableObjectStorage>(object_storage, "", /*hard_links_enabled_=*/ false);
    SCOPE_EXIT(object_storage->shutdown());
    SCOPE_EXIT(metadata->shutdown());

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("/A");
        auto source_size = writeObject(object_storage, tx->generateObjectKeyForPath("/A/source").serialize(), "the source file");
        tx->createMetadataFile("/A/source", {StoredObject("/A/source", "source", source_size)});
        auto target_size = writeObject(object_storage, tx->generateObjectKeyForPath("/A/target").serialize(), "the target file");
        tx->createMetadataFile("/A/target", {StoredObject("/A/target", "target", target_size)});
        tx->commit(DB::NoCommitOptions{});
    }

    /// The source is copied first to its temporary key and then over the target; before the second copy the temporary
    /// keys are deleted. The removal of the source then fails.
    const auto source_blob = metadata->getStorageObjects("/A/source").front().remote_path;
    object_storage->before_copy_of = source_blob;
    object_storage->before_copy = [&] { for (const auto & blob : listAllBlobs(key_prefix + "/__root")) fs::remove(blob); };
    object_storage->fail_remove_of = source_blob;
    const auto failed_rollbacks_before = ProfileEvents::global_counters[ProfileEvents::MetadataTransactionRollbacksFailed];

    auto tx = metadata->createTransaction();
    tx->replaceFile("/A/source", "/A/target");
    try
    {
        tx->commit(DB::NoCommitOptions{});
        ADD_FAILURE() << "The commit of a transaction with a failed removal succeeded";
    }
    catch (const Exception & e)
    {
        /// The error is foreign, but the rollback did not complete, so the caller gets an `Exception` with both.
        EXPECT_THAT(e.message(), testing::HasSubstr("Injected foreign error"));
        EXPECT_THAT(e.message(), testing::HasSubstr("Cannot restore the blob of the file '/A/target'"));
        EXPECT_THAT(e.message(), testing::HasSubstr("(CORRUPTED_DATA)"));
        EXPECT_THAT(e.message(), testing::HasSubstr("did not complete"));
    }

    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::MetadataTransactionRollbacksFailed] - failed_rollbacks_before, 1u);
}

/// The temporary key goes between the probe of a restore stage and its copy: the next attempt probes again and stops.
TEST_F(MetadataPlainRewritableDiskTest, TemporaryKeyRemovedDuringUndo)
{
    thread_local_rng.seed(42);

    const std::string key_prefix = "TemporaryKeyRemovedDuringUndo";
    fs::remove_all("./" + key_prefix);
    SCOPE_EXIT(fs::remove_all("./" + key_prefix));

    auto object_storage = std::make_shared<LocalObjectStorageWithForeignErrors>(
        LocalObjectStorageSettings("test", "./" + key_prefix, /*read_only_=*/false));
    auto metadata = std::make_shared<MetadataStorageFromPlainRewritableObjectStorage>(object_storage, "", /*hard_links_enabled_=*/ false);
    SCOPE_EXIT(object_storage->shutdown());
    SCOPE_EXIT(metadata->shutdown());

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("/A");
        auto a_size = writeObject(object_storage, tx->generateObjectKeyForPath("/A/a").serialize(), "file a");
        tx->createMetadataFile("/A/a", {StoredObject("/A/a", "a", a_size)});
        auto b_size = writeObject(object_storage, tx->generateObjectKeyForPath("/A/b").serialize(), "file b");
        tx->createMetadataFile("/A/b", {StoredObject("/A/b", "b", b_size)});
        tx->commit(DB::NoCommitOptions{});
    }

    /// The unlink of `b` fails, so the unlink of `a` restores its blob from the temporary key, which goes right before the copy.
    object_storage->removeObjectIfExists(StoredObject(metadata->getStorageObjects("/A/b").front().remote_path));
    object_storage->before_copy_of = "./" + key_prefix + "/__root/";
    object_storage->before_copy = [&] { for (const auto & blob : listAllBlobs(key_prefix + "/__root")) fs::remove(blob); };
    const auto retries_before = ProfileEvents::global_counters[ProfileEvents::DiskPlainRewritableUndoStageRetries];

    auto tx = metadata->createTransaction();
    tx->unlinkFile("/A/a", /*if_exists=*/false, /*should_remove_objects=*/true);
    tx->unlinkFile("/A/b", /*if_exists=*/false, /*should_remove_objects=*/true);
    try
    {
        tx->commit(DB::NoCommitOptions{});
        ADD_FAILURE() << "The commit of a transaction that needs a missing blob succeeded";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA) << e.message();
        EXPECT_THAT(e.message(), testing::HasSubstr("Cannot restore the blob of the file '/A/a'"));
        EXPECT_THAT(e.message(), testing::HasSubstr("did not complete"));
    }

    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::DiskPlainRewritableUndoStageRetries] - retries_before, 1u);
}

/// A marker of an unfinished operation is rewritten in place, so on the local object storage a process that dies in the
/// middle of it leaves the content torn. While anything has the name of such a marker, the load must neither roll the
/// operation back nor reclaim it, and a torn marker that marks nothing is just deleted.
TEST_F(MetadataPlainRewritableDiskTest, TornTombstoneMarker)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("TornTombstoneMarker");
    auto object_storage = getObjectStorage("TornTombstoneMarker");

    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("/A");
        auto size = writeObject(object_storage, tx->generateObjectKeyForPath("/A/file").serialize(), "the file");
        tx->createMetadataFile("/A/file", {StoredObject("/A/file", "file", size)});
        tx->commit(DB::NoCommitOptions{});
    }

    /// As if a removal of `A` died after moving the directory under the removed name.
    const std::string removed_name = "__removed.abcdefghijklmnop";
    const std::string marker_key = fmt::format("./TornTombstoneMarker/__meta/__tombstone/{}", removed_name);
    writeObject(object_storage, createMetadataObjectPath(metadata, "A/"), removed_name + "/");

    /// Torn while being rewritten as committed, and while being written as pending.
    for (const auto & torn_content : {std::string(), removed_name.substr(0, 12), std::string("pending\nA/"), std::string("pending\n")})
    {
        writeObject(object_storage, marker_key, torn_content);
        EXPECT_THROW(restartMetadataStorage("TornTombstoneMarker"), DB::Exception) << "'" << torn_content << "'";
        EXPECT_TRUE(object_storage->exists(StoredObject(marker_key)));
    }

    writeObject(object_storage, marker_key, "pending\nA/\n");
    metadata = restartMetadataStorage("TornTombstoneMarker");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/file").front().remote_path), "the file");
    EXPECT_FALSE(object_storage->exists(StoredObject(marker_key)));

    const std::string unused_marker_key = "./TornTombstoneMarker/__meta/__tombstone/__removed.qrstuvwxyzabcdef";
    writeObject(object_storage, unused_marker_key, "pend");
    metadata = restartMetadataStorage("TornTombstoneMarker");
    EXPECT_FALSE(object_storage->exists(StoredObject(unused_marker_key)));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("/A/file").front().remote_path), "the file");
}

/// A read-only disk cannot restore the target of a replacement that a writer died in the middle of, but it has to show
/// the last committed state anyway: the target as it was before the replacement, and the source still in place.
/// The backup of a pending replacement is copied over its target on startup. A marker that names a directory without
/// a `prefix.path` object was not written for a file of this disk, so the backup is copied nowhere and is kept with
/// its marker.
TEST_F(MetadataPlainRewritableDiskTest, PendingReplaceIntoMissingDirectoryKeepsBackup)
{
    thread_local_rng.seed(42);

    const std::string test = "PendingReplaceIntoMissingDirectoryKeepsBackup";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);
    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->commit(DB::NoCommitOptions{});
    }

    const std::string removed_name = "__removed.abcdefghijklmnop";
    const std::string marker_key = fmt::format("./{}/__meta/__tombstone/{}", test, removed_name);
    const std::string backup_key = fmt::format("./{}/__root/{}", test, removed_name);
    const std::string target_key = fmt::format("./{}/zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz/victim", test);
    const auto backup_size = writeObject(object_storage, backup_key, "the backup");
    writeObject(
        object_storage,
        marker_key,
        PlainRewritableLayout::makePendingReplaceTombstoneContent(PlainRewritableLayout::PendingReplace{
            .directory_remote_path = "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
            .file_name = "victim",
            .size = backup_size,
        }));

    /// The same after a subsequent restart.
    for (size_t restart = 0; restart < 2; ++restart)
    {
        metadata = restartMetadataStorage(test);
        EXPECT_FALSE(object_storage->exists(StoredObject(target_key)));
        EXPECT_EQ(readObject(object_storage, backup_key), "the backup");
        EXPECT_TRUE(object_storage->exists(StoredObject(marker_key)));
        EXPECT_EQ(sorted(metadata->listDirectory("/")), (std::vector<std::string>{"A"}));
    }
}

TEST_F(MetadataPlainRewritableDiskTest, ReadOnlyLoadOfPendingReplace)
{
    thread_local_rng.seed(42);

    auto metadata = getMetadataStorage("ReadOnlyPendingReplace");
    auto object_storage = getObjectStorage("ReadOnlyPendingReplace");

    std::string source_key;
    std::string target_key;
    size_t target_size = 0;
    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("/A");

        source_key = tx->generateObjectKeyForPath("/A/source").serialize();
        auto source_size = writeObject(object_storage, source_key, "the source file");
        tx->createMetadataFile("/A/source", {StoredObject("/A/source", "source", source_size)});

        target_key = tx->generateObjectKeyForPath("/A/target").serialize();
        target_size = writeObject(object_storage, target_key, "the target file, longer");
        tx->createMetadataFile("/A/target", {StoredObject("/A/target", "target", target_size)});

        tx->commit(DB::NoCommitOptions{});
    }

    /// As if a writer died after copying the source over the target, but before committing the replacement.
    const std::string removed_name = "__removed.abcdefghijklmnop";
    writeObject(
        object_storage,
        fmt::format("./ReadOnlyPendingReplace/__meta/__tombstone/{}", removed_name),
        PlainRewritableLayout::makePendingReplaceTombstoneContent(PlainRewritableLayout::PendingReplace{
            .directory_remote_path = fs::path(target_key).parent_path().filename(),
            .file_name = "target",
            .size = target_size,
        }));
    writeObject(object_storage, fmt::format("./ReadOnlyPendingReplace/__root/{}", removed_name), "the target file, longer");
    writeObject(object_storage, target_key, "the source file");

    const auto objects_before = allObjects(object_storage, "ReadOnlyPendingReplace");

    LocalObjectStorageSettings read_only_settings("test", "./ReadOnlyPendingReplace", /*read_only_=*/true);
    auto read_only_object_storage = std::make_shared<LocalObjectStorage>(std::move(read_only_settings));
    auto read_only_metadata = std::make_shared<MetadataStorageFromPlainRewritableObjectStorage>(read_only_object_storage, "", hard_links_enabled);

    /// The same after a subsequent load.
    for (size_t load = 0; load < 2; ++load)
    {
        if (load)
            read_only_metadata->dropCache();

        EXPECT_EQ(sorted(read_only_metadata->listDirectory("/A")), (std::vector<std::string>{"source", "target"}));
        EXPECT_EQ(read_only_metadata->getFileSize("/A/target"), target_size);
        EXPECT_EQ(readObject(object_storage, read_only_metadata->getStorageObjects("/A/target").front().remote_path), "the target file, longer");
        EXPECT_EQ(readObject(object_storage, read_only_metadata->getStorageObjects("/A/source").front().remote_path), "the source file");
    }

    EXPECT_EQ(allObjects(object_storage, "ReadOnlyPendingReplace"), objects_before);

    /// A writable disk restores the target.
    {
        auto restored_metadata = restartMetadataStorage("ReadOnlyPendingReplace");
        EXPECT_EQ(restored_metadata->getStorageObjects("/A/target").front().remote_path, target_key);
        EXPECT_EQ(readObject(object_storage, target_key), "the target file, longer");
        EXPECT_EQ(readObject(object_storage, restored_metadata->getStorageObjects("/A/source").front().remote_path), "the source file");
    }

    /// The replacement is redone and finished this time. The `prefix.path` of the directory does not change, but a refresh
    /// of the read-only disk must not reuse the info of the directory that described the target as read from its backup.
    {
        auto tx = getMetadataStorage("ReadOnlyPendingReplace")->createTransaction();
        tx->replaceFile("/A/source", "/A/target");
        tx->commit(DB::NoCommitOptions{});
    }

    read_only_metadata->refresh(0);
    EXPECT_EQ(sorted(read_only_metadata->listDirectory("/A")), (std::vector<std::string>{"target"}));
    EXPECT_EQ(read_only_metadata->getFileSize("/A/target"), std::string_view("the source file").size());
    EXPECT_EQ(readObject(object_storage, read_only_metadata->getStorageObjects("/A/target").front().remote_path), "the source file");

    read_only_metadata->shutdown();
}
