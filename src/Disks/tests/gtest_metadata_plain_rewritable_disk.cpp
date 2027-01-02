#include <Compression/CompressionInfo.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/MetadataStorageFromPlainRewritableObjectStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/PlainRewritableSnapshotFile.h>
#include <IO/ReadBufferFromFile.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/PrefixPath.h>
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
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/tests/gtest_global_context.h>

#include <base/scope_guard.h>

#include <gtest/gtest.h>
#include <gmock/gmock.h>

#include <atomic>
#include <chrono>
#include <map>
#include <filesystem>
#include <functional>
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
    extern const int INCORRECT_DATA;
    extern const int DIRECTORY_ALREADY_EXISTS;
    extern const int ABORTED;
    extern const int STALE_VERSION;
    extern const int CANNOT_RMDIR;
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

/// Writes the object the way another server does: as a new version of it. A write in place keeps the inode of the file
/// in the local object storage, and when it keeps the size too and lands in the same tick of the coarse clock of the
/// kernel as the version it replaces, the etag does not change, so a compare-and-swap of this server would not see it.
/// An atomic write publishes a new file with a modification time past that of the version it replaces.
static void writeObjectAsAnotherServer(const std::shared_ptr<IObjectStorage> & object_storage, const std::string & remote_path, const std::string & data)
{
    WriteSettings write_settings;
    write_settings.object_storage_write_atomically = true;
    StoredObject object(remote_path);
    auto buffer = object_storage->writeObject(object, WriteMode::Rewrite, /*attributes=*/{}, DBMS_DEFAULT_BUFFER_SIZE, write_settings);
    buffer->write(data.data(), data.size());
    buffer->finalize();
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
/// A storage that is shared with other servers writes the snapshot in the background as well, and the local object
/// storage writes it to a temporary file first, which is not listed either.
static std::vector<std::string> listAllBlobs(std::string test)
{
    if (!std::filesystem::exists(fmt::format("./{}", test)))
        return {};

    auto is_snapshot = [](const std::string & path)
    {
        return path.ends_with("/__meta/" + PlainRewritableLayout::SNAPSHOT_FILE_NAME)
            || path.contains("/__meta/.tmp_" + PlainRewritableLayout::SNAPSHOT_FILE_NAME + "_");
    };

    return sorted(std::filesystem::recursive_directory_iterator(fmt::format("./{}", test))
                    | std::views::filter([](const auto & inode) { return inode.is_regular_file(); })
                    | std::views::transform([](const auto & file) { return file.path(); })
                    | std::views::filter([&](const std::string & path) { return !is_snapshot(path); })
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

/// The markers of the operations that are not finished.
static std::vector<std::string> listTombstoneMarkers(const std::string & test)
{
    auto objects = listAllBlobs(test);
    std::erase_if(objects, [](const std::string & object) { return !object.contains("/" + PlainRewritableLayout::TOMBSTONE_DIRECTORY_TOKEN + "/"); });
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

TEST_F(MetadataPlainRewritableDiskTest, CreateDirectoryOverVirtualDirectory)
{
    const std::string test = "CreateDirectoryOverVirtualDirectory";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("A/B/C");
        tx->commit(DB::NoCommitOptions{});
    }

    /// `A` and `A/B` exist only as the parents of `A/B/C`, without a `prefix.path` of their own.
    EXPECT_TRUE(metadata->existsDirectory("A"));
    EXPECT_TRUE(metadata->existsDirectory("A/B"));
    EXPECT_EQ(allObjects(object_storage, test).size(), 1);

    const auto create_directories = [&]
    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->commit(DB::NoCommitOptions{});

        tx = metadata->createTransaction();
        tx->createDirectoryRecursive("A/B");
        tx->commit(DB::NoCommitOptions{});
    };

    create_directories();
    const auto objects = allObjects(object_storage, test);
    EXPECT_EQ(
        sorted(objects | std::views::values | std::ranges::to<std::vector<std::string>>()),
        (std::vector<std::string>{"A/", "A/B/", "A/B/C/"}));

    /// Now the directories have their own `prefix.path`, so creating them again changes nothing.
    create_directories();
    EXPECT_EQ(allObjects(object_storage, test), objects);

    metadata = restartMetadataStorage(test);
    create_directories();
    EXPECT_EQ(allObjects(object_storage, test), objects);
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
    /// Nothing is known about the age of a state that was not built by a listing.
    EXPECT_FALSE(reader.getListedStateTime());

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
    EXPECT_TRUE(listing_reader.getListedStateTime());

    /// Once the reader applies a snapshot again, the time of its last listing does not describe its state anymore.
    const size_t listings_before = reader_storage->listings;
    write_file("A/latest", "test");
    listing_reader.refresh(0);
    EXPECT_EQ(reader_storage->listings, listings_before);
    EXPECT_TRUE(listing_reader.existsFile("A/latest"));
    EXPECT_FALSE(listing_reader.getListedStateTime());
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

/// Under a directory that other servers write to as well (the directory of a `MergeTree` table with `leader_election`),
/// a hard link between two files of the directory is a hard link: only one server at a time writes there, so it knows the
/// links. A hard link that crosses the border of the directory is a copy: the two files are written by different servers.
TEST_F(MetadataPlainRewritableDiskTest, HardLinksUnderPathSharedWithOtherServers)
{
    thread_local_rng.seed(42);

    const std::string test = "HardLinksUnderPathSharedWithOtherServers";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);
    metadata->registerPathSharedWithOtherServers("table/", /*writer=*/ nullptr);

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("table/part_1");
        tx->createDirectoryRecursive("table/part_2");
        tx->createDirectoryRecursive("another_table/part");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("table/part_1/data").serialize(), "of the table");
        tx->createMetadataFile("table/part_1/data", {StoredObject("data", "data", size)});
        size = writeObject(object_storage, tx->generateObjectKeyForPath("another_table/part/data").serialize(), "of another table");
        tx->createMetadataFile("another_table/part/data", {StoredObject("data", "data", size)});
        tx->commit(DB::NoCommitOptions{});
    }

    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("table/part_1/data", "table/part_2/data");
        tx->createHardLink("table/part_1/data", "another_table/part/from_table");
        tx->createHardLink("another_table/part/data", "table/part_2/from_another_table");
        tx->commit(DB::NoCommitOptions{});
    }

    for (size_t load = 0; load < 2; ++load)
    {
        if (load)
            metadata = restartMetadataStorage(test);

        const auto blob_of_table = metadata->getStorageObjects("table/part_1/data").front().remote_path;
        const auto blob_of_another_table = metadata->getStorageObjects("another_table/part/data").front().remote_path;

        /// Inside the directory.
        EXPECT_EQ(metadata->getStorageObjects("table/part_2/data").front().remote_path, blob_of_table);
        EXPECT_EQ(metadata->getHardlinkCount("table/part_1/data"), 1);

        /// Out of the directory and into it.
        const auto copy_from_table = metadata->getStorageObjects("another_table/part/from_table").front().remote_path;
        EXPECT_NE(copy_from_table, blob_of_table);
        EXPECT_EQ(readObject(object_storage, copy_from_table), "of the table");
        EXPECT_EQ(metadata->getHardlinkCount("another_table/part/from_table"), 0);

        const auto copy_from_another_table = metadata->getStorageObjects("table/part_2/from_another_table").front().remote_path;
        EXPECT_NE(copy_from_another_table, blob_of_another_table);
        EXPECT_EQ(readObject(object_storage, copy_from_another_table), "of another table");
        EXPECT_EQ(metadata->getHardlinkCount("another_table/part/data"), 0);
    }
}

namespace
{

/// The writer of a path that the servers share, in the state that a test gives it.
struct SharedPathWriterForTest final : public ISharedPathWriter
{
    [[nodiscard]] UInt64 getEpoch() const override
    {
        const UInt64 res = epoch;
        if (epoch_after_start)
            epoch = *epoch_after_start;
        return res;
    }

    [[nodiscard]] bool isWriterInEpoch(UInt64 epoch_) const override
    {
        if (answers_as_writer_left)
        {
            if (*answers_as_writer_left == 0)
                return false;
            --*answers_as_writer_left;
        }
        return is_writer && epoch == epoch_;
    }

    void onRollbackAbandoned(UInt64 epoch_) const noexcept override { abandoned_epoch = epoch_; }

    mutable UInt64 epoch = 1;
    bool is_writer = true;
    /// The server stops being the writer after it has said that many times that it is.
    mutable std::optional<size_t> answers_as_writer_left;
    /// The server is chosen again, in this epoch, right after a transaction has started to change the storage.
    std::optional<UInt64> epoch_after_start;
    mutable std::optional<UInt64> abandoned_epoch;
};

}

/// A transaction that failed in the middle is reversed by more writes. Under a directory that other servers write to as
/// well, they are made only while this server is the one that writes there, in the same epoch as when the transaction
/// started to change the storage, and they are not made at all after the transaction has renamed a directory: another
/// server may have loaded what the transaction published (the result of a merge, renamed from its temporary directory)
/// and removed what it replaces (the source parts of the merge).
TEST_F(MetadataPlainRewritableDiskTest, FailedTransactionUnderPathSharedWithOtherServers)
{
    thread_local_rng.seed(42);

    const std::string test = "FailedTransactionUnderPathSharedWithOtherServers";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);
    auto writer = std::make_shared<SharedPathWriterForTest>();
    metadata->registerPathSharedWithOtherServers("table/", writer);

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("table");
        tx->createDirectoryRecursive("another_table/part");
        tx->commit(DB::NoCommitOptions{});
    }

    const auto objects_before = allObjects(object_storage, test);

    /// Writes a part to its temporary directory, and then does something that fails on its own.
    /// Returns whether the transaction was left as it is.
    auto write_and_fail = [&](const std::string & name)
    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("table/" + name);
        const size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("table/" + name + "/data").serialize(), "merged");
        tx->createMetadataFile("table/" + name + "/data", {StoredObject("data", "data", size)});
        tx->moveFile("table/non-existing", "table/other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
        return tx->hasAbandonedRollback();
    };

    /// The blobs of the files are removed by the caller of a transaction that was reversed, as the disk does.
    auto objects_without_data = [&]
    {
        auto objects = allObjects(object_storage, test);
        std::erase_if(objects, [](const auto & object) { return object.second == "merged"; });
        return objects;
    };

    /// This server is the writer, so the transaction is reversed.
    EXPECT_FALSE(write_and_fail("tmp_merge_1"));
    EXPECT_EQ(objects_without_data(), objects_before);
    EXPECT_FALSE(writer->abandoned_epoch);

    /// Another server has been the writer since the transaction started, although this server is the writer again.
    writer->epoch = 2;
    writer->epoch_after_start = 3;
    EXPECT_TRUE(write_and_fail("tmp_merge_2"));
    EXPECT_EQ(writer->abandoned_epoch, 2);

    /// This server has in memory what it had before the transaction, and a server that loads the storage finds
    /// the directory.
    EXPECT_FALSE(metadata->existsDirectory("table/tmp_merge_2"));
    metadata = restartMetadataStorage(test);
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("table/tmp_merge_2/data").front().remote_path), "merged");

    /// The same for a server that is not the writer.
    writer = std::make_shared<SharedPathWriterForTest>();
    writer->is_writer = false;
    metadata->registerPathSharedWithOtherServers("table/", writer);
    EXPECT_TRUE(write_and_fail("tmp_merge_3"));
    EXPECT_EQ(writer->abandoned_epoch, 1);
    metadata = restartMetadataStorage(test);
    EXPECT_TRUE(metadata->existsFile("table/tmp_merge_3/data"));

    /// The rename that publishes a part is never reversed, also by the writer: a request that reverses it could
    /// reach the storage when another server is the writer.
    writer = std::make_shared<SharedPathWriterForTest>();
    metadata->registerPathSharedWithOtherServers("table/", writer);
    const auto metadata_object = createMetadataObjectPath(metadata, "table/tmp_merge_2/");
    {
        auto tx = metadata->createTransaction();
        tx->moveDirectory("table/tmp_merge_2", "table/part");
        tx->moveFile("table/non-existing", "table/other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
        EXPECT_TRUE(tx->hasAbandonedRollback());
    }
    EXPECT_TRUE(readObject(object_storage, metadata_object).starts_with("table/part/"));
    EXPECT_EQ(writer->abandoned_epoch, 1);
    EXPECT_TRUE(metadata->existsDirectory("table/tmp_merge_2"));
    metadata = restartMetadataStorage(test);
    EXPECT_FALSE(metadata->existsDirectory("table/tmp_merge_2"));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("table/part/data").front().remote_path), "merged");

    /// A rename that fails before it has sent anything is reversed, with what was done before it.
    writer = std::make_shared<SharedPathWriterForTest>();
    metadata->registerPathSharedWithOtherServers("table/", writer);
    {
        const auto objects_before_rename = allObjects(object_storage, test);
        FailPointInjection::enableFailPoint("plain_object_storage_write_fail_on_directory_move");
        SCOPE_EXIT(FailPointInjection::disableFailPoint("plain_object_storage_write_fail_on_directory_move"));
        auto tx = metadata->createTransaction();
        tx->createDirectory("table/tmp_merge_4");
        tx->moveDirectory("table/tmp_merge_3", "table/part_3");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
        EXPECT_FALSE(tx->hasAbandonedRollback());
        EXPECT_EQ(allObjects(object_storage, test), objects_before_rename);
    }
    EXPECT_FALSE(writer->abandoned_epoch);

    /// A directory that the servers do not share is not affected.
    {
        const auto objects_before_rename = allObjects(object_storage, test);
        auto tx = metadata->createTransaction();
        tx->moveDirectory("another_table/part", "another_table/moved");
        tx->moveFile("another_table/non-existing", "another_table/other-place");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
        EXPECT_FALSE(tx->hasAbandonedRollback());
        EXPECT_EQ(allObjects(object_storage, test), objects_before_rename);
    }
}

namespace
{

/// Lets a test write to the object storage right after an object was read together with its ETag, as another server
/// does between the read and the write of this one.
class LocalObjectStorageWithHookAfterRead final : public LocalObjectStorage
{
public:
    using LocalObjectStorage::LocalObjectStorage;

    SmallObjectDataWithMetadata readSmallObjectAndGetObjectMetadata( /// NOLINT
        const StoredObject & object,
        const ReadSettings & read_settings,
        size_t max_size_bytes,
        std::optional<size_t> read_hint = {}) const override
    {
        auto res = LocalObjectStorage::readSmallObjectAndGetObjectMetadata(object, read_settings, max_size_bytes, read_hint);
        if (object.remote_path == after_read_of)
            after_read();
        return res;
    }

    /// Runs after a read of this key.
    std::string after_read_of;
    std::function<void()> after_read;
};

}

/// A server checks that it is the writer of a path before it renames a directory there, but the check says nothing about
/// when the request reaches the object storage: another server may be the writer by then, and may have listed the
/// directory under its old name (a new leader of a `MergeTree` table that has not seen the result of a merge that the
/// previous leader was publishing). So a rename under such a path replaces the `prefix.path` object only if it is
/// still the object that this server has read, and only if it has the directory under the name that this server knows.
TEST_F(MetadataPlainRewritableDiskTest, DirectoryRenameUnderPathSharedWithOtherServers)
{
    thread_local_rng.seed(42);

    const std::string key_prefix = "DirectoryRenameUnderPathSharedWithOtherServers";
    fs::remove_all("./" + key_prefix);
    SCOPE_EXIT(fs::remove_all("./" + key_prefix));

    auto object_storage = std::make_shared<LocalObjectStorageWithHookAfterRead>(
        LocalObjectStorageSettings("test", "./" + key_prefix, /*read_only_=*/false));
    std::shared_ptr<IMetadataStorage> metadata
        = std::make_shared<MetadataStorageFromPlainRewritableObjectStorage>(object_storage, "", /*hard_links_enabled_=*/ false);
    SCOPE_EXIT(object_storage->shutdown());
    SCOPE_EXIT(metadata->shutdown());

    auto writer = std::make_shared<SharedPathWriterForTest>();
    metadata->registerPathSharedWithOtherServers("table/", writer);

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("table/tmp_merge_1");
        tx->createDirectoryRecursive("table/tmp_merge_2");
        tx->createDirectoryRecursive("table/tmp_merge_3");
        tx->createDirectoryRecursive("table/tmp_merge_4");
        tx->createDirectory("table/tmp_merge_4/p.proj");
        tx->commit(DB::NoCommitOptions{});
    }

    /// Returns the code of the exception of the commit (zero if there was none) and whether the transaction was left
    /// as it is.
    auto rename = [&](const std::string & from, const std::string & to)
    {
        auto tx = metadata->createTransaction();
        tx->moveDirectory(from, to);
        int code = 0;
        try
        {
            tx->commit(DB::NoCommitOptions{});
        }
        catch (const Exception & e)
        {
            code = e.code();
        }
        return std::pair(code, tx->hasAbandonedRollback());
    };

    /// Nobody else has written under the path: the directory is renamed.
    const auto object_1 = createMetadataObjectPath(metadata, "table/tmp_merge_1");
    EXPECT_EQ(rename("table/tmp_merge_1", "table/part_1"), std::pair(0, false));
    EXPECT_EQ(readObject(object_storage, object_1), "table/part_1/");
    EXPECT_FALSE(writer->abandoned_epoch);

    /// Another server has become the writer and has given the directory another name. This server finds it before it
    /// sends anything: it changes nothing, and it is told that it does not know what is stored under the path.
    const auto object_2 = createMetadataObjectPath(metadata, "table/tmp_merge_2");
    writeObject(object_storage, object_2, "table/delete_tmp_tmp_merge_2_takeover2/");
    EXPECT_EQ(rename("table/tmp_merge_2", "table/part_2"), std::pair(static_cast<int>(ErrorCodes::ABORTED), true));
    EXPECT_EQ(readObject(object_storage, object_2), "table/delete_tmp_tmp_merge_2_takeover2/");
    EXPECT_EQ(writer->abandoned_epoch, 1);
    EXPECT_TRUE(metadata->existsDirectory("table/tmp_merge_2"));
    EXPECT_FALSE(metadata->existsDirectory("table/part_2"));

    /// The other server does it after this server has read the object: the object storage refuses the write. This
    /// server reads the object again (see the next test), finds what the other server has written, and stops.
    writer = std::make_shared<SharedPathWriterForTest>();
    metadata->registerPathSharedWithOtherServers("table/", writer);
    const auto object_3 = createMetadataObjectPath(metadata, "table/tmp_merge_3");
    size_t writes_of_other_server = 0;
    object_storage->after_read_of = object_3;
    object_storage->after_read = [&]
    {
        /// Once: the object is read again after the refusal.
        object_storage->after_read_of.clear();
        writeObject(object_storage, object_3, "table/delete_tmp_tmp_merge_3_takeover2/");
        ++writes_of_other_server;
    };
    EXPECT_EQ(rename("table/tmp_merge_3", "table/part_3"), std::pair(static_cast<int>(ErrorCodes::ABORTED), true));
    EXPECT_EQ(writes_of_other_server, 1);
    EXPECT_EQ(readObject(object_storage, object_3), "table/delete_tmp_tmp_merge_3_takeover2/");
    EXPECT_EQ(writer->abandoned_epoch, 1);
    EXPECT_TRUE(metadata->existsDirectory("table/tmp_merge_3"));
    EXPECT_FALSE(metadata->existsDirectory("table/part_3"));

    /// The subdirectories are renamed before the directory itself, so a failure of the rename of the directory leaves
    /// it under its old name, and the renames of the subdirectories are reversed: the storage does not have a part of
    /// the directory under the new name.
    writer = std::make_shared<SharedPathWriterForTest>();
    metadata->registerPathSharedWithOtherServers("table/", writer);
    const auto object_4 = createMetadataObjectPath(metadata, "table/tmp_merge_4");
    const auto object_4_projection = createMetadataObjectPath(metadata, "table/tmp_merge_4/p.proj");
    object_storage->after_read_of = object_4;
    object_storage->after_read = [&]
    {
        EXPECT_EQ(readObject(object_storage, object_4_projection), "table/part_4/p.proj/");
        throw Exception(ErrorCodes::NETWORK_ERROR, "Injected failure of the rename of the directory");
    };
    EXPECT_EQ(rename("table/tmp_merge_4", "table/part_4"), std::pair(static_cast<int>(ErrorCodes::NETWORK_ERROR), false));
    object_storage->after_read_of.clear();
    EXPECT_EQ(readObject(object_storage, object_4), "table/tmp_merge_4/");
    EXPECT_EQ(readObject(object_storage, object_4_projection), "table/tmp_merge_4/p.proj/");
    EXPECT_FALSE(writer->abandoned_epoch);
    EXPECT_TRUE(metadata->existsDirectory("table/tmp_merge_4/p.proj"));
    EXPECT_FALSE(metadata->existsDirectory("table/part_4"));
}

/// The request that gives a directory its new name is the one after which the rename is not reversed, and its answer
/// says less than it seems: a request that has failed for this server may have reached the object storage, and a refusal
/// may be the answer to a repetition of a request that was done. Stopping there would leave the directory without its new
/// name while the directories inside it have their new paths. So after a failure the server reads the object again and
/// finishes the rename, for as long as it is the writer of the path.
TEST_F(MetadataPlainRewritableDiskTest, FailedDirectoryRenameIsFinishedUnderPathSharedWithOtherServers)
{
    thread_local_rng.seed(42);

    const std::string key_prefix = "FailedDirectoryRenameIsFinishedUnderPathSharedWithOtherServers";
    fs::remove_all("./" + key_prefix);
    SCOPE_EXIT(fs::remove_all("./" + key_prefix));

    auto object_storage = std::make_shared<LocalObjectStorageWithHookAfterRead>(
        LocalObjectStorageSettings("test", "./" + key_prefix, /*read_only_=*/false));
    std::shared_ptr<IMetadataStorage> metadata
        = std::make_shared<MetadataStorageFromPlainRewritableObjectStorage>(object_storage, "", /*hard_links_enabled_=*/ false);
    SCOPE_EXIT(object_storage->shutdown());
    SCOPE_EXIT(metadata->shutdown());

    auto writer = std::make_shared<SharedPathWriterForTest>();
    metadata->registerPathSharedWithOtherServers("table/", writer);

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("table/tmp_merge_1");
        tx->createDirectoryRecursive("table/tmp_merge_2");
        tx->createDirectoryRecursive("table/tmp_merge_3");
        tx->commit(DB::NoCommitOptions{});
    }

    /// Returns the code of the exception of the commit (zero if there was none) and whether the transaction was left
    /// as it is.
    auto rename = [&](const std::string & from, const std::string & to)
    {
        auto tx = metadata->createTransaction();
        tx->moveDirectory(from, to);
        int code = 0;
        try
        {
            tx->commit(DB::NoCommitOptions{});
        }
        catch (const Exception & e)
        {
            code = e.code();
        }
        return std::pair(code, tx->hasAbandonedRollback());
    };

    /// The request fails, and it has changed nothing: the object has got another version with the same directory after
    /// this server has read it, so the object storage refuses the write. The server reads the object again, finds the
    /// directory as it knows it, and repeats the request.
    const auto object_1 = createMetadataObjectPath(metadata, "table/tmp_merge_1");
    size_t reads = 0;
    object_storage->after_read_of = object_1;
    object_storage->after_read = [&]
    {
        ++reads;
        if (reads == 1)
            writeObjectAsAnotherServer(object_storage, object_1, "table/tmp_merge_1/");
    };
    EXPECT_EQ(rename("table/tmp_merge_1", "table/part_1"), std::pair(0, false));
    EXPECT_EQ(reads, 2);
    EXPECT_EQ(readObject(object_storage, object_1), "table/part_1/");
    EXPECT_FALSE(metadata->existsDirectory("table/tmp_merge_1"));
    EXPECT_TRUE(metadata->existsDirectory("table/part_1"));
    EXPECT_FALSE(writer->abandoned_epoch);

    /// The request fails, and the directory has its new name: this is what a server sees when the object storage has
    /// done the request and refuses a repetition of it. The server reads the object again, and there is nothing to do.
    const auto object_2 = createMetadataObjectPath(metadata, "table/tmp_merge_2");
    reads = 0;
    object_storage->after_read_of = object_2;
    object_storage->after_read = [&]
    {
        ++reads;
        if (reads == 1)
            writeObjectAsAnotherServer(object_storage, object_2, "table/part_2/");
    };
    EXPECT_EQ(rename("table/tmp_merge_2", "table/part_2"), std::pair(0, false));
    EXPECT_EQ(reads, 2);
    EXPECT_EQ(readObject(object_storage, object_2), "table/part_2/");
    EXPECT_FALSE(metadata->existsDirectory("table/tmp_merge_2"));
    EXPECT_TRUE(metadata->existsDirectory("table/part_2"));
    EXPECT_FALSE(writer->abandoned_epoch);

    /// The request keeps failing, and the server stops being the writer of the path meanwhile: it does not repeat the
    /// request any more, and the rename is left as it is.
    const auto object_3 = createMetadataObjectPath(metadata, "table/tmp_merge_3");
    reads = 0;
    object_storage->after_read_of = object_3;
    object_storage->after_read = [&]
    {
        writeObjectAsAnotherServer(object_storage, object_3, "table/tmp_merge_3/");
        ++reads;
        if (reads == 3)
            writer->is_writer = false;
    };
    EXPECT_EQ(rename("table/tmp_merge_3", "table/part_3"), std::pair(static_cast<int>(ErrorCodes::ABORTED), true));
    EXPECT_EQ(reads, 3);
    EXPECT_EQ(readObject(object_storage, object_3), "table/tmp_merge_3/");
    EXPECT_EQ(writer->abandoned_epoch, 1);
    EXPECT_TRUE(metadata->existsDirectory("table/tmp_merge_3"));
    EXPECT_FALSE(metadata->existsDirectory("table/part_3"));
}

/// A server removes a directory by the name that it has in its memory, and under a path shared with other servers the
/// directory may have another name in the object storage: a rename of this server has reached the object storage
/// without an answer, and another server has become the writer and has taken the directory under the new name (the
/// part that a `RESTORE` has published, while this server still has its temporary directory to clean up). So the
/// removal moves the directory under the reserved name only if its `prefix.path` object is the one that this server
/// has read, with the directory as this server knows it. Otherwise it changes nothing and deletes no blob.
TEST_F(MetadataPlainRewritableDiskTest, DirectoryRemovalUnderPathSharedWithOtherServers)
{
    thread_local_rng.seed(42);

    const std::string key_prefix = "DirectoryRemovalUnderPathSharedWithOtherServers";
    fs::remove_all("./" + key_prefix);
    SCOPE_EXIT(fs::remove_all("./" + key_prefix));

    auto object_storage = std::make_shared<LocalObjectStorageWithHookAfterRead>(
        LocalObjectStorageSettings("test", "./" + key_prefix, /*read_only_=*/false));
    std::shared_ptr<IMetadataStorage> metadata
        = std::make_shared<MetadataStorageFromPlainRewritableObjectStorage>(object_storage, "", /*hard_links_enabled_=*/ false);
    SCOPE_EXIT(object_storage->shutdown());
    SCOPE_EXIT(metadata->shutdown());

    auto writer = std::make_shared<SharedPathWriterForTest>();
    metadata->registerPathSharedWithOtherServers("table/", writer);

    /// Every directory has a file, and these are the blobs of the files.
    std::vector<std::string> blobs;
    {
        auto tx = metadata->createTransaction();
        for (const char * name : {"table/tmp_restore_1", "table/tmp_restore_2", "table/tmp_restore_3"})
        {
            const std::string directory = name;
            tx->createDirectoryRecursive(directory);
            blobs.push_back(tx->generateObjectKeyForPath(directory + "/f").serialize());
            const size_t size = writeObject(object_storage, blobs.back(), "f");
            tx->createMetadataFile(directory + "/f", {StoredObject("f", "f", size)});
        }
        tx->commit(DB::NoCommitOptions{});
    }

    /// Returns the code of the exception of the commit (zero if there was none) and whether the transaction was left
    /// as it is.
    auto remove = [&](const std::string & directory)
    {
        auto tx = metadata->createTransaction();
        tx->removeRecursive(directory, /*should_remove_blob=*/nullptr);
        int code = 0;
        try
        {
            tx->commit(DB::NoCommitOptions{});
        }
        catch (const Exception & e)
        {
            code = e.code();
        }
        return std::pair(code, tx->hasAbandonedRollback());
    };

    /// Nobody else has written under the path: the directory is removed with its file.
    const auto object_1 = createMetadataObjectPath(metadata, "table/tmp_restore_1");
    EXPECT_EQ(remove("table/tmp_restore_1"), std::pair(0, false));
    EXPECT_FALSE(object_storage->exists(StoredObject(object_1)));
    EXPECT_FALSE(object_storage->exists(StoredObject(blobs[0])));
    EXPECT_FALSE(metadata->existsDirectory("table/tmp_restore_1"));
    EXPECT_FALSE(writer->abandoned_epoch);

    /// The directory has another name in the object storage. This server finds it before it sends anything: it
    /// changes nothing, and it is told that it does not know what is stored under the path.
    const auto object_2 = createMetadataObjectPath(metadata, "table/tmp_restore_2");
    writeObject(object_storage, object_2, "table/part_2/");
    EXPECT_EQ(remove("table/tmp_restore_2"), std::pair(static_cast<int>(ErrorCodes::ABORTED), true));
    EXPECT_EQ(readObject(object_storage, object_2), "table/part_2/");
    EXPECT_TRUE(object_storage->exists(StoredObject(blobs[1])));
    EXPECT_EQ(writer->abandoned_epoch, 1);

    /// The directory gets another name after this server has read the object: the object storage refuses the write.
    writer = std::make_shared<SharedPathWriterForTest>();
    metadata->registerPathSharedWithOtherServers("table/", writer);
    const auto object_3 = createMetadataObjectPath(metadata, "table/tmp_restore_3");
    object_storage->after_read_of = object_3;
    object_storage->after_read = [&]
    {
        /// Once: the object is read again when the failed transaction is about to be reversed.
        object_storage->after_read_of.clear();
        writeObject(object_storage, object_3, "table/part_3/");
    };
    EXPECT_EQ(remove("table/tmp_restore_3"), std::pair(static_cast<int>(ErrorCodes::STALE_VERSION), true));
    EXPECT_EQ(readObject(object_storage, object_3), "table/part_3/");
    EXPECT_TRUE(object_storage->exists(StoredObject(blobs[2])));
    EXPECT_EQ(writer->abandoned_epoch, 1);
}

/// The same for a directory that is removed when it is empty (the directory of a data part, after its files are
/// removed one by one). Without a path shared with other servers it is one request that deletes the `prefix.path`
/// object by its key, and such a request has no condition. Under such a path the object is taken under the reserved
/// name with a compare-and-swap first, as in a removal of a subtree.
TEST_F(MetadataPlainRewritableDiskTest, EmptyDirectoryRemovalUnderPathSharedWithOtherServers)
{
    thread_local_rng.seed(42);

    const std::string key_prefix = "EmptyDirectoryRemovalUnderPathSharedWithOtherServers";
    fs::remove_all("./" + key_prefix);
    SCOPE_EXIT(fs::remove_all("./" + key_prefix));

    auto object_storage = std::make_shared<LocalObjectStorageWithHookAfterRead>(
        LocalObjectStorageSettings("test", "./" + key_prefix, /*read_only_=*/false));
    std::shared_ptr<IMetadataStorage> metadata
        = std::make_shared<MetadataStorageFromPlainRewritableObjectStorage>(object_storage, "", /*hard_links_enabled_=*/ false);
    SCOPE_EXIT(object_storage->shutdown());
    SCOPE_EXIT(metadata->shutdown());

    auto writer = std::make_shared<SharedPathWriterForTest>();
    metadata->registerPathSharedWithOtherServers("table/", writer);

    /// Three empty directories and one with a file.
    std::string blob;
    {
        auto tx = metadata->createTransaction();
        for (const char * name : {"table/part_1", "table/part_2", "table/part_3", "table/part_4"})
            tx->createDirectoryRecursive(name);
        blob = tx->generateObjectKeyForPath("table/part_4/f").serialize();
        const size_t size = writeObject(object_storage, blob, "f");
        tx->createMetadataFile("table/part_4/f", {StoredObject("f", "f", size)});
        tx->commit(DB::NoCommitOptions{});
    }

    /// Returns the code of the exception of the commit (zero if there was none) and whether the transaction was left
    /// as it is.
    auto remove = [&](const std::string & directory)
    {
        auto tx = metadata->createTransaction();
        tx->removeDirectory(directory);
        int code = 0;
        try
        {
            tx->commit(DB::NoCommitOptions{});
        }
        catch (const Exception & e)
        {
            code = e.code();
        }
        return std::pair(code, tx->hasAbandonedRollback());
    };

    /// Nobody else has written under the path: the directory is removed, and nothing of the removal is left.
    const auto object_1 = createMetadataObjectPath(metadata, "table/part_1");
    EXPECT_EQ(remove("table/part_1"), std::pair(0, false));
    EXPECT_FALSE(object_storage->exists(StoredObject(object_1)));
    EXPECT_FALSE(metadata->existsDirectory("table/part_1"));
    EXPECT_FALSE(writer->abandoned_epoch);

    /// A directory with a file is not removed, as without a path shared with other servers.
    const auto object_4 = createMetadataObjectPath(metadata, "table/part_4");
    EXPECT_EQ(remove("table/part_4"), std::pair(static_cast<int>(ErrorCodes::CANNOT_RMDIR), false));
    EXPECT_EQ(readObject(object_storage, object_4), "table/part_4/");
    EXPECT_TRUE(object_storage->exists(StoredObject(blob)));
    EXPECT_TRUE(metadata->existsDirectory("table/part_4"));
    EXPECT_FALSE(writer->abandoned_epoch);

    /// The directory has another name in the object storage. This server finds it before it sends anything: it
    /// changes nothing, and it is told that it does not know what is stored under the path.
    const auto object_2 = createMetadataObjectPath(metadata, "table/part_2");
    writeObject(object_storage, object_2, "table/attached_2/");
    EXPECT_EQ(remove("table/part_2"), std::pair(static_cast<int>(ErrorCodes::ABORTED), true));
    EXPECT_EQ(readObject(object_storage, object_2), "table/attached_2/");
    EXPECT_EQ(writer->abandoned_epoch, 1);

    /// The directory gets another name after this server has read the object: the object storage refuses the write.
    writer = std::make_shared<SharedPathWriterForTest>();
    metadata->registerPathSharedWithOtherServers("table/", writer);
    const auto object_3 = createMetadataObjectPath(metadata, "table/part_3");
    object_storage->after_read_of = object_3;
    object_storage->after_read = [&]
    {
        /// Once: the object is read again when the failed transaction is about to be reversed.
        object_storage->after_read_of.clear();
        writeObject(object_storage, object_3, "table/attached_3/");
    };
    EXPECT_EQ(remove("table/part_3"), std::pair(static_cast<int>(ErrorCodes::STALE_VERSION), true));
    EXPECT_EQ(readObject(object_storage, object_3), "table/attached_3/");
    EXPECT_EQ(writer->abandoned_epoch, 1);
}

/// The `prefix.path` object of a directory with a list of files is rewritten when the list changes, and it has the name
/// of the directory next to the list. So under a path shared with other servers this write is conditional in the same
/// way as a rename: a write of a server that is not the writer any more, when it reaches the object storage late, would
/// give the directory the name that it had for that server (a data part that the new writer has attached would be the
/// directory of an unfinished `ATTACH` again).
TEST_F(MetadataPlainRewritableDiskTest, FileListRewriteUnderPathSharedWithOtherServers)
{
    thread_local_rng.seed(42);

    const std::string key_prefix = "FileListRewriteUnderPathSharedWithOtherServers";
    fs::remove_all("./" + key_prefix);
    SCOPE_EXIT(fs::remove_all("./" + key_prefix));

    auto object_storage = std::make_shared<LocalObjectStorageWithHookAfterRead>(
        LocalObjectStorageSettings("test", "./" + key_prefix, /*read_only_=*/false));
    std::shared_ptr<IMetadataStorage> metadata
        = std::make_shared<MetadataStorageFromPlainRewritableObjectStorage>(object_storage, "", /*hard_links_enabled_=*/ true);
    SCOPE_EXIT(object_storage->shutdown());
    SCOPE_EXIT(metadata->shutdown());

    auto writer = std::make_shared<SharedPathWriterForTest>();
    metadata->registerPathSharedWithOtherServers("table/", writer);

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("table/source");
        tx->createDirectoryRecursive("table/attaching_1");
        tx->createDirectoryRecursive("table/attaching_2");
        tx->createDirectoryRecursive("table/attaching_3");
        const size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("table/source/f").serialize(), "f");
        tx->createMetadataFile("table/source/f", {StoredObject("f", "f", size)});
        tx->commit(DB::NoCommitOptions{});
    }

    /// A hard link adds a file to the list of the directory. Returns the code of the exception of the commit (zero if
    /// there was none) and whether the transaction was left as it is.
    auto link = [&](const std::string & to)
    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("table/source/f", to);
        int code = 0;
        try
        {
            tx->commit(DB::NoCommitOptions{});
        }
        catch (const Exception & e)
        {
            code = e.code();
        }
        return std::pair(code, tx->hasAbandonedRollback());
    };

    /// Nobody else has written under the path: the list is rewritten, also the second time, when the object is the
    /// one that this server has written.
    const auto object_1 = createMetadataObjectPath(metadata, "table/attaching_1");
    EXPECT_EQ(link("table/attaching_1/f"), std::pair(0, false));
    EXPECT_EQ(link("table/attaching_1/g"), std::pair(0, false));
    {
        const auto prefix_path = parsePrefixPath(readObject(object_storage, object_1));
        EXPECT_EQ(prefix_path.logical_path, "table/attaching_1/");
        EXPECT_EQ(prefix_path.files.size(), 2u);
    }
    EXPECT_FALSE(writer->abandoned_epoch);

    /// Another server has become the writer and has given the directory another name. This server finds it before it
    /// sends anything: it changes nothing, and it is told that it does not know what is stored under the path.
    const auto object_2 = createMetadataObjectPath(metadata, "table/attaching_2");
    writeObject(object_storage, object_2, "table/part_2/");
    EXPECT_EQ(link("table/attaching_2/f"), std::pair(static_cast<int>(ErrorCodes::ABORTED), true));
    EXPECT_EQ(readObject(object_storage, object_2), "table/part_2/");
    EXPECT_EQ(writer->abandoned_epoch, 1);
    EXPECT_FALSE(metadata->existsFile("table/attaching_2/f"));

    /// The other server does it after this server has read the object: the object storage refuses the write, and the
    /// directory keeps the name that the other server has given.
    writer = std::make_shared<SharedPathWriterForTest>();
    metadata->registerPathSharedWithOtherServers("table/", writer);
    const auto object_3 = createMetadataObjectPath(metadata, "table/attaching_3");
    size_t writes_of_other_server = 0;
    object_storage->after_read_of = object_3;
    object_storage->after_read = [&]
    {
        /// Once: the object is read again when the failed transaction is about to be reversed.
        object_storage->after_read_of.clear();
        writeObject(object_storage, object_3, "table/part_3/");
        ++writes_of_other_server;
    };
    EXPECT_EQ(link("table/attaching_3/f"), std::pair(static_cast<int>(ErrorCodes::STALE_VERSION), true));
    EXPECT_EQ(writes_of_other_server, 1);
    EXPECT_EQ(readObject(object_storage, object_3), "table/part_3/");
    EXPECT_EQ(writer->abandoned_epoch, 1);
    EXPECT_FALSE(metadata->existsFile("table/attaching_3/f"));
}

/// Another server can change the `prefix.path` object of a directory and keep the name of the directory there: a late
/// request of a server that was the writer before, which changes the list of files, is accepted if the object is still
/// the one that the server has read. The server that is the writer now has the directory with another list of files
/// than the object. It must not write its list over it, neither with its own change of the list nor with a rename of
/// the directory, which writes the list next to the new name: the files that the other server has added would be gone,
/// and the ones that it has removed would be listed without their blobs. So it changes nothing, and it is told that it
/// does not know what is stored under the path.
TEST_F(MetadataPlainRewritableDiskTest, FileListChangedByAnotherServerUnderPathSharedWithOtherServers)
{
    thread_local_rng.seed(42);

    const std::string test = "FileListChangedByAnotherServerUnderPathSharedWithOtherServers";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    auto writer = std::make_shared<SharedPathWriterForTest>();
    metadata->registerPathSharedWithOtherServers("table/", writer);

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("table/source");
        tx->createDirectoryRecursive("table/detached_1");
        tx->createDirectoryRecursive("table/detached_2");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("table/source/f").serialize(), "f");
        tx->createMetadataFile("table/source/f", {StoredObject("f", "f", size)});
        size = writeObject(object_storage, tx->generateObjectKeyForPath("table/source/g").serialize(), "g");
        tx->createMetadataFile("table/source/g", {StoredObject("g", "g", size)});
        tx->commit(DB::NoCommitOptions{});
    }

    /// Returns the code of the exception of the commit (zero if there was none) and whether the transaction was left
    /// as it is.
    auto commit = [&](const std::function<void(IMetadataTransaction &)> & change)
    {
        auto tx = metadata->createTransaction();
        change(*tx);
        int code = 0;
        try
        {
            tx->commit(DB::NoCommitOptions{});
        }
        catch (const Exception & e)
        {
            code = e.code();
        }
        return std::pair(code, tx->hasAbandonedRollback());
    };

    auto link = [&](const std::string & from, const std::string & to)
    {
        return commit([&](IMetadataTransaction & tx) { tx.createHardLink(from, to); });
    };

    auto rename = [&](const std::string & from, const std::string & to)
    {
        return commit([&](IMetadataTransaction & tx) { tx.moveDirectory(from, to); });
    };

    /// Each directory gets a list of one file, and a change of a list that nobody else has changed is written.
    EXPECT_EQ(link("table/source/f", "table/detached_1/f"), std::pair(0, false));
    EXPECT_EQ(link("table/source/f", "table/detached_2/f"), std::pair(0, false));
    EXPECT_EQ(link("table/source/g", "table/detached_2/g"), std::pair(0, false));
    EXPECT_FALSE(writer->abandoned_epoch);

    /// What the object has after the other server has added one more file to the list.
    auto with_one_more_file = [&](const std::string & object)
    {
        const auto stored = readObject(object_storage, object);
        const auto parsed = parsePrefixPath(stored);
        EXPECT_FALSE(parsed.files.empty());
        return fmt::format(
            "{}\nfiles: {}\n{}late\t{}\t{}\n",
            parsed.logical_path,
            parsed.files.size() + 1,
            stored.substr(stored.find('\n', stored.find('\n') + 1) + 1),
            parsed.files.front().blob_key,
            parsed.files.front().bytes_size);
    };

    /// A change of the list.
    const auto object_1 = createMetadataObjectPath(metadata, "table/detached_1");
    const auto changed_1 = with_one_more_file(object_1);
    EXPECT_EQ(parsePrefixPath(changed_1).files.size(), 2u);
    writeObject(object_storage, object_1, changed_1);
    EXPECT_EQ(link("table/source/g", "table/detached_1/g"), std::pair(static_cast<int>(ErrorCodes::ABORTED), true));
    EXPECT_EQ(readObject(object_storage, object_1), changed_1);
    EXPECT_EQ(writer->abandoned_epoch, 1);

    /// A rename.
    writer = std::make_shared<SharedPathWriterForTest>();
    metadata->registerPathSharedWithOtherServers("table/", writer);
    const auto object_2 = createMetadataObjectPath(metadata, "table/detached_2");
    const auto changed_2 = with_one_more_file(object_2);
    EXPECT_EQ(parsePrefixPath(changed_2).files.size(), 3u);
    writeObject(object_storage, object_2, changed_2);
    EXPECT_EQ(rename("table/detached_2", "table/part_2"), std::pair(static_cast<int>(ErrorCodes::ABORTED), true));
    EXPECT_EQ(readObject(object_storage, object_2), changed_2);
    EXPECT_EQ(writer->abandoned_epoch, 1);
    EXPECT_TRUE(metadata->existsDirectory("table/detached_2"));
    EXPECT_FALSE(metadata->existsDirectory("table/part_2"));
}

/// A server that deletes what an unfinished removal has left keeps the blobs that are linked from the files that it has
/// listed. When another server writes to the storage, that listing is not a state of the storage at one moment: it may
/// lack a directory with a link (created after the directories were listed) while its source is already removed. So a
/// removal under a directory that other servers write to leaves only the blobs that it deletes itself in the lists of
/// the directories, and the server that deletes them does not need to know the links.
/// That server is the one that writes under the directory, when it takes over, and not a server that starts: the
/// removal could be running on the writer.
TEST_F(MetadataPlainRewritableDiskTest, UnfinishedRemovalUnderPathSharedWithOtherServers)
{
    thread_local_rng.seed(42);

    const std::string test = "UnfinishedRemovalUnderPathSharedWithOtherServers";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);
    metadata->registerPathSharedWithOtherServers("table/", /*writer=*/ nullptr);

    /// The second part is the first one after a mutation: it links one file and has its own version of another one.
    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("table/part_1");
        tx->createDirectoryRecursive("table/part_2");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("table/part_1/linked").serialize(), "linked");
        tx->createMetadataFile("table/part_1/linked", {StoredObject("linked", "linked", size)});
        size = writeObject(object_storage, tx->generateObjectKeyForPath("table/part_1/own").serialize(), "old");
        tx->createMetadataFile("table/part_1/own", {StoredObject("own", "own", size)});
        size = writeObject(object_storage, tx->generateObjectKeyForPath("table/part_2/own").serialize(), "new");
        tx->createMetadataFile("table/part_2/own", {StoredObject("own", "own", size)});
        tx->commit(DB::NoCommitOptions{});
    }

    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("table/part_1/linked", "table/part_2/linked");
        tx->commit(DB::NoCommitOptions{});
    }

    const auto linked_blob = metadata->getStorageObjects("table/part_2/linked").front().remote_path;
    const auto old_blob = metadata->getStorageObjects("table/part_1/own").front().remote_path;
    const auto metadata_object_of_part_1 = createMetadataObjectPath(metadata, "table/part_1/");
    const auto metadata_object_of_part_2 = createMetadataObjectPath(metadata, "table/part_2/");
    EXPECT_EQ(metadata->getStorageObjects("table/part_1/linked").front().remote_path, linked_blob);

    /// The server dies right after the removal of the first part is committed.
    {
        FailPointInjection::enableFailPoint("plain_object_storage_fail_on_finalize");
        SCOPE_EXIT(FailPointInjection::disableFailPoint("plain_object_storage_fail_on_finalize"));

        auto tx = metadata->createTransaction();
        tx->removeRecursive("table/part_1", /*should_remove_objects=*/nullptr);
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsDirectory("table/part_1"));
    EXPECT_TRUE(object_storage->exists(StoredObject(old_blob)));
    EXPECT_TRUE(object_storage->exists(StoredObject(linked_blob)));

    /// What is left of the directory lists the blob that the removal deletes, and not the one that it keeps.
    {
        const auto leftover = parsePrefixPath(readObject(object_storage, metadata_object_of_part_1));
        EXPECT_TRUE(leftover.logical_path.starts_with(PlainRewritableLayout::REMOVED_NAME_PREFIX)) << leftover.logical_path;
        EXPECT_TRUE(leftover.has_explicit_file_list);
        ASSERT_EQ(leftover.files.size(), 1);
        EXPECT_EQ(leftover.files.front().name, "own");
        ASSERT_EQ(leftover.kept_files.size(), 1);
        EXPECT_EQ(leftover.kept_files.front().name, "linked");
    }

    /// The marker of the removal tells the directory that the servers share.
    {
        const auto markers = listTombstoneMarkers(test);
        ASSERT_EQ(markers.size(), 1);
        EXPECT_TRUE(markers.front().contains("/" + PlainRewritableLayout::TOMBSTONE_OWNER_PREFIX)) << markers.front();
    }

    /// Another server starts. It does not write under the directory, so it leaves everything in place.
    const auto objects_after_removal = allObjects(object_storage, test);
    metadata = restartMetadataStorage(test);
    EXPECT_FALSE(metadata->existsDirectory("table/part_1"));
    EXPECT_EQ(allObjects(object_storage, test), objects_after_removal);

    /// The same after it has declared the directory, while another server is the one that writes there.
    auto writer = std::make_shared<SharedPathWriterForTest>();
    writer->is_writer = false;
    metadata->registerPathSharedWithOtherServers("table/", writer);
    metadata->dropCache();
    EXPECT_EQ(allObjects(object_storage, test), objects_after_removal);

    /// The server takes over the writes, and its listing lacks the directory with the link.
    writer->is_writer = true;
    const auto metadata_of_part_2 = readObject(object_storage, metadata_object_of_part_2);
    object_storage->removeObjectIfExists(StoredObject(metadata_object_of_part_2));
    metadata->dropCache();
    writeObject(object_storage, metadata_object_of_part_2, metadata_of_part_2);

    EXPECT_EQ(listTombstoneMarkers(test), std::vector<std::string>());
    EXPECT_FALSE(object_storage->exists(StoredObject(metadata_object_of_part_1)));
    EXPECT_FALSE(object_storage->exists(StoredObject(old_blob)));
    EXPECT_TRUE(object_storage->exists(StoredObject(linked_blob)));

    /// The file of the second part is intact.
    metadata = restartMetadataStorage(test);
    EXPECT_EQ(sorted(metadata->listDirectory("table")), (std::vector<std::string>{"part_2"}));
    EXPECT_EQ(metadata->getStorageObjects("table/part_2/linked").front().remote_path, linked_blob);
    EXPECT_EQ(readObject(object_storage, linked_blob), "linked");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("table/part_2/own").front().remote_path), "new");

    /// And the blob is deleted with its last link.
    {
        auto tx = metadata->createTransaction();
        tx->removeRecursive("table", /*should_remove_objects=*/nullptr);
        tx->commit(DB::NoCommitOptions{});
    }

    /// Nothing is left but the marker of a storage that several servers write to, which is never removed.
    EXPECT_EQ(
        listAllBlobs(test),
        std::vector<std::string>{fmt::format("./{}/__meta/{}", test, PlainRewritableLayout::SHARED_WITH_OTHER_SERVERS_MARKER_FILE_NAME)});
}

/// A removal under a directory that other servers write to leaves out of its leftovers the files whose blobs have links
/// outside of the removed subtree. If those links are removed by a concurrent transaction (it locks only its own paths)
/// after the leftovers are written, the blob becomes the one that the removal deletes, but its leftovers do not list it,
/// and nobody would delete it if the removal were not finished. So the removal is reversed instead, and the next one
/// lists the blob.
TEST_F(MetadataPlainRewritableDiskTest, RemovalUnderSharedPathRetriedAfterConcurrentRemovalOfOtherLinks)
{
    thread_local_rng.seed(42);

    const std::string test = "RemovalUnderSharedPathRetriedAfterConcurrentRemovalOfOtherLinks";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);
    metadata->registerPathSharedWithOtherServers("table/", /*writer=*/ nullptr);

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("table/part_1");
        tx->createDirectoryRecursive("table/part_2");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("table/part_1/linked").serialize(), "linked");
        tx->createMetadataFile("table/part_1/linked", {StoredObject("linked", "linked", size)});
        tx->commit(DB::NoCommitOptions{});
    }

    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("table/part_1/linked", "table/part_2/linked");
        tx->commit(DB::NoCommitOptions{});
    }

    const auto linked_blob = metadata->getStorageObjects("table/part_1/linked").front().remote_path;
    const auto metadata_object_of_part_1 = createMetadataObjectPath(metadata, "table/part_1/");

    /// The removal of the first part has written its leftovers, which keep the blob, when the other link is removed.
    {
        const std::string pause_point = "plain_object_storage_pause_after_remove_recursive_move";
        FailPointInjection::enableFailPoint(pause_point);
        SCOPE_EXIT(FailPointInjection::disableFailPoint(pause_point));

        auto removal = std::async(std::launch::async, [&]
        {
            auto tx = metadata->createTransaction();
            tx->removeRecursive("table/part_1", /*should_remove_objects=*/nullptr);
            tx->commit(DB::NoCommitOptions{});
        });

        FailPointInjection::waitForPause(pause_point);

        {
            const auto leftover = parsePrefixPath(readObject(object_storage, metadata_object_of_part_1));
            EXPECT_TRUE(leftover.files.empty());
            ASSERT_EQ(leftover.kept_files.size(), 1);
            EXPECT_EQ(leftover.kept_files.front().name, "linked");
        }

        {
            auto tx = metadata->createTransaction();
            tx->unlinkFile("table/part_2/linked", /*if_exists=*/ false, /*should_remove_objects=*/ true);
            tx->commit(DB::NoCommitOptions{});
        }

        FailPointInjection::disableFailPoint(pause_point);
        EXPECT_THROW(removal.get(), Exception);
    }

    /// The removal is reversed: the part is there with its file.
    EXPECT_EQ(sorted(metadata->listDirectory("table")), (std::vector<std::string>{"part_1", "part_2"}));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("table/part_1/linked").front().remote_path), "linked");
    metadata = restartMetadataStorage(test);
    metadata->registerPathSharedWithOtherServers("table/", /*writer=*/ nullptr);
    EXPECT_EQ(sorted(metadata->listDirectory("table")), (std::vector<std::string>{"part_1", "part_2"}));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("table/part_1/linked").front().remote_path), "linked");

    /// The next removal lists the blob as the one that it deletes, so a server that finishes it deletes the blob.
    {
        FailPointInjection::enableFailPoint("plain_object_storage_fail_on_finalize");
        SCOPE_EXIT(FailPointInjection::disableFailPoint("plain_object_storage_fail_on_finalize"));

        auto tx = metadata->createTransaction();
        tx->removeRecursive("table/part_1", /*should_remove_objects=*/nullptr);
        tx->commit(DB::NoCommitOptions{});
    }

    {
        /// The directory is in the implicit form (only the target of the link has switched to the explicit one),
        /// so its files are the blobs under its prefix.
        const auto leftover = parsePrefixPath(readObject(object_storage, metadata_object_of_part_1));
        EXPECT_FALSE(leftover.has_explicit_file_list);
        EXPECT_TRUE(leftover.kept_files.empty());
        EXPECT_TRUE(object_storage->exists(StoredObject(linked_blob)));
    }

    auto writer = std::make_shared<SharedPathWriterForTest>();
    writer->is_writer = true;
    metadata->registerPathSharedWithOtherServers("table/", writer);
    metadata->dropCache();

    EXPECT_EQ(listTombstoneMarkers(test), std::vector<std::string>());
    EXPECT_FALSE(object_storage->exists(StoredObject(metadata_object_of_part_1)));
    EXPECT_FALSE(object_storage->exists(StoredObject(linked_blob)));
    EXPECT_EQ(sorted(metadata->listDirectory("table")), (std::vector<std::string>{"part_2"}));
}

/// A server dies in the middle of a removal under a directory that other servers write to as well: the directory is
/// under the removed name already, with the list of only the files whose blobs the removal deletes, and the removal
/// is not committed. The server that takes over the writes gives the directory its path back with all its files,
/// including the ones whose blobs the removal was going to keep.
TEST_F(MetadataPlainRewritableDiskTest, RemovalUnderPathSharedWithOtherServersThatWasNotCommitted)
{
    thread_local_rng.seed(42);

    const std::string test = "RemovalUnderPathSharedWithOtherServersThatWasNotCommitted";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);
    metadata->registerPathSharedWithOtherServers("table/", /*writer=*/ nullptr);

    /// The second part is the first one after a mutation: it links one file and has its own version of another one.
    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("table/part_1");
        tx->createDirectoryRecursive("table/part_2");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("table/part_1/linked").serialize(), "linked");
        tx->createMetadataFile("table/part_1/linked", {StoredObject("linked", "linked", size)});
        size = writeObject(object_storage, tx->generateObjectKeyForPath("table/part_1/own").serialize(), "old");
        tx->createMetadataFile("table/part_1/own", {StoredObject("own", "own", size)});
        size = writeObject(object_storage, tx->generateObjectKeyForPath("table/part_2/own").serialize(), "new");
        tx->createMetadataFile("table/part_2/own", {StoredObject("own", "own", size)});
        tx->commit(DB::NoCommitOptions{});
    }

    {
        auto tx = metadata->createTransaction();
        tx->createHardLink("table/part_1/linked", "table/part_2/linked");
        tx->commit(DB::NoCommitOptions{});
    }

    const auto linked_blob = metadata->getStorageObjects("table/part_2/linked").front().remote_path;
    const auto old_blob = metadata->getStorageObjects("table/part_1/own").front().remote_path;
    const auto metadata_object_of_part_1 = createMetadataObjectPath(metadata, "table/part_1/");

    /// The removal of the first part moves the directory under the removed name, and the server dies...
    {
        FailPointInjection::enableFailPoint("plain_object_storage_fail_on_finalize");
        SCOPE_EXIT(FailPointInjection::disableFailPoint("plain_object_storage_fail_on_finalize"));

        auto tx = metadata->createTransaction();
        tx->removeRecursive("table/part_1", /*should_remove_objects=*/nullptr);
        tx->commit(DB::NoCommitOptions{});
    }

    /// ... a moment before the removal is committed: its marker still tells where the directory was.
    {
        const auto markers = listTombstoneMarkers(test);
        ASSERT_EQ(markers.size(), 1);
        writeObject(object_storage, markers.front(), PlainRewritableLayout::makePendingTombstoneContent("table/part_1/"));
    }

    {
        const auto leftover = parsePrefixPath(readObject(object_storage, metadata_object_of_part_1));
        EXPECT_TRUE(leftover.logical_path.starts_with(PlainRewritableLayout::REMOVED_NAME_PREFIX)) << leftover.logical_path;
        ASSERT_EQ(leftover.files.size(), 1);
        EXPECT_EQ(leftover.files.front().name, "own");
        ASSERT_EQ(leftover.kept_files.size(), 1);
        EXPECT_EQ(leftover.kept_files.front().name, "linked");
    }

    /// A read-only disk shows the directory where it was, with all its files.
    {
        LocalObjectStorageSettings read_only_settings("test", "./" + test, /*read_only_=*/true);
        auto read_only_object_storage = std::make_shared<LocalObjectStorage>(std::move(read_only_settings));
        auto read_only_metadata = std::make_shared<MetadataStorageFromPlainRewritableObjectStorage>(read_only_object_storage, "", hard_links_enabled);
        EXPECT_EQ(sorted(read_only_metadata->listDirectory("table/part_1")), (std::vector<std::string>{"linked", "own"}));
        EXPECT_EQ(read_only_metadata->getStorageObjects("table/part_1/linked").front().remote_path, linked_blob);
    }

    /// Another server that starts does not write under the path, so it leaves the removal alone, and its state has no
    /// such directory. It does not publish this state: the removal may be rolled back yet (as it is below), and nothing
    /// would tell the readers of the snapshot file about the directory then.
    {
        MetadataStorageFromPlainRewritableObjectStorage other(object_storage, "", hard_links_enabled);
        EXPECT_EQ(sorted(other.listDirectory("table")), (std::vector<std::string>{"part_2"}));
        other.shutdown();
    }

    /// So a read-only disk that starts after that still shows the directory.
    {
        LocalObjectStorageSettings read_only_settings("test", "./" + test, /*read_only_=*/true);
        auto read_only_object_storage = std::make_shared<LocalObjectStorage>(std::move(read_only_settings));
        auto read_only_metadata = std::make_shared<MetadataStorageFromPlainRewritableObjectStorage>(read_only_object_storage, "", hard_links_enabled);
        EXPECT_EQ(sorted(read_only_metadata->listDirectory("table")), (std::vector<std::string>{"part_1", "part_2"}));
        EXPECT_EQ(sorted(read_only_metadata->listDirectory("table/part_1")), (std::vector<std::string>{"linked", "own"}));
    }

    /// The server that takes over the writes gives the directory its path back.
    metadata = restartMetadataStorage(test);
    auto writer = std::make_shared<SharedPathWriterForTest>();
    writer->is_writer = true;
    metadata->registerPathSharedWithOtherServers("table/", writer);
    metadata->dropCache();

    EXPECT_EQ(listTombstoneMarkers(test), std::vector<std::string>());
    EXPECT_EQ(sorted(metadata->listDirectory("table")), (std::vector<std::string>{"part_1", "part_2"}));
    EXPECT_EQ(sorted(metadata->listDirectory("table/part_1")), (std::vector<std::string>{"linked", "own"}));
    EXPECT_EQ(metadata->getStorageObjects("table/part_1/linked").front().remote_path, linked_blob);
    EXPECT_EQ(metadata->getStorageObjects("table/part_1/own").front().remote_path, old_blob);
    EXPECT_EQ(readObject(object_storage, linked_blob), "linked");
    EXPECT_EQ(readObject(object_storage, old_blob), "old");

    /// The directory is stored with all its files again, as files of the directory.
    {
        const auto restored = parsePrefixPath(readObject(object_storage, metadata_object_of_part_1));
        EXPECT_FALSE(restored.logical_path.starts_with(PlainRewritableLayout::REMOVED_NAME_PREFIX)) << restored.logical_path;
        EXPECT_TRUE(restored.has_explicit_file_list);
        EXPECT_EQ(restored.files.size(), 2);
        EXPECT_TRUE(restored.kept_files.empty());
    }

    /// The same after a restart, and the links of the blob are counted as before: it stays while the first part
    /// links it, and it is deleted with its last link.
    metadata = restartMetadataStorage(test);
    metadata->registerPathSharedWithOtherServers("table/", writer);
    EXPECT_EQ(sorted(metadata->listDirectory("table/part_1")), (std::vector<std::string>{"linked", "own"}));

    {
        auto tx = metadata->createTransaction();
        tx->removeRecursive("table/part_2", /*should_remove_objects=*/nullptr);
        tx->commit(DB::NoCommitOptions{});
    }

    EXPECT_TRUE(object_storage->exists(StoredObject(linked_blob)));
    EXPECT_EQ(metadata->getStorageObjects("table/part_1/linked").front().remote_path, linked_blob);

    {
        auto tx = metadata->createTransaction();
        tx->removeRecursive("table", /*should_remove_objects=*/nullptr);
        tx->commit(DB::NoCommitOptions{});
    }

    /// Nothing is left but the marker of a storage that several servers write to, which is never removed.
    EXPECT_EQ(
        listAllBlobs(test),
        std::vector<std::string>{fmt::format("./{}/__meta/{}", test, PlainRewritableLayout::SHARED_WITH_OTHER_SERVERS_MARKER_FILE_NAME)});
}

/// What an operation under a directory that other servers write to as well has left (its marker and the copies of the
/// previous content of the files) is resolved only by the server that writes under the directory, when it takes over.
/// A server that starts cannot tell an operation of a server that died from one that is running on the writer, and
/// the writer reverses a failed operation from these copies.
TEST_F(MetadataPlainRewritableDiskTest, UnfinishedReplacementUnderPathSharedWithOtherServers)
{
    thread_local_rng.seed(42);

    const std::string test = "UnfinishedReplacementUnderPathSharedWithOtherServers";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);
    auto writer = std::make_shared<SharedPathWriterForTest>();
    metadata->registerPathSharedWithOtherServers("table/", writer);

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("table/part");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("table/part/source").serialize(), "the source file");
        tx->createMetadataFile("table/part/source", {StoredObject("source", "source", size)});
        size = writeObject(object_storage, tx->generateObjectKeyForPath("table/part/target").serialize(), "the target file");
        tx->createMetadataFile("table/part/target", {StoredObject("target", "target", size)});
        tx->commit(DB::NoCommitOptions{});
    }

    const auto target_blob = metadata->getStorageObjects("table/part/target").front().remote_path;
    const auto objects_before = allObjects(object_storage, test);

    /// The replacement stops when the target already has the new content. The server is not the one that writes under
    /// the directory by then, so it does not reverse the replacement: the storage stays as it is in the middle of one.
    {
        FailPointInjection::enableFailPoint("plain_object_storage_fail_after_copy_on_file_move");
        SCOPE_EXIT(FailPointInjection::disableFailPoint("plain_object_storage_fail_after_copy_on_file_move"));

        writer->is_writer = false;
        auto tx = metadata->createTransaction();
        tx->replaceFile("table/part/source", "table/part/target");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
        EXPECT_TRUE(tx->hasAbandonedRollback());
    }

    const auto objects_in_the_middle = allObjects(object_storage, test);
    EXPECT_EQ(readObject(object_storage, target_blob), "the source file");
    {
        const auto markers = listTombstoneMarkers(test);
        ASSERT_EQ(markers.size(), 2);
        for (const auto & marker : markers)
            EXPECT_TRUE(marker.contains("/" + PlainRewritableLayout::TOMBSTONE_OWNER_PREFIX)) << marker;
    }

    /// A server that starts changes nothing: it would copy the previous content over the target and delete the copies.
    metadata = restartMetadataStorage(test);
    EXPECT_EQ(allObjects(object_storage, test), objects_in_the_middle);

    /// Neither does a server that has declared the directory and is not the one that writes there.
    writer = std::make_shared<SharedPathWriterForTest>();
    writer->is_writer = false;
    metadata->registerPathSharedWithOtherServers("table/", writer);
    metadata->dropCache();
    metadata->refresh(0);
    EXPECT_EQ(allObjects(object_storage, test), objects_in_the_middle);

    /// A server that stops being the one that writes there while it loads the storage is asked again before every
    /// change, so it changes nothing either, and the load fails.
    writer->is_writer = true;
    writer->answers_as_writer_left = 1;
    EXPECT_ANY_THROW(metadata->dropCache());
    EXPECT_EQ(allObjects(object_storage, test), objects_in_the_middle);
    writer->answers_as_writer_left.reset();

    /// The server that takes over the writes rolls the replacement back, because it was not committed.
    metadata->dropCache();
    EXPECT_EQ(allObjects(object_storage, test), objects_before);
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("table/part/target").front().remote_path), "the target file");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("table/part/source").front().remote_path), "the source file");

    /// And a server that starts after that finds nothing to do.
    metadata = restartMetadataStorage(test);
    EXPECT_EQ(allObjects(object_storage, test), objects_before);
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("table/part/target").front().remote_path), "the target file");
}

/// A server that lists the storage while another server replaces a file under a path that several servers write to
/// does not see the target between the deletion of its blob and the copy. The replacement can still be undone, and
/// the server that undoes it does not change its own state, so nobody would publish the target again: the state of
/// such a listing is not published, as one that lacks a directory whose removal is not committed.
TEST_F(MetadataPlainRewritableDiskTest, ListingDuringReplacementUnderPathSharedWithOtherServersIsNotPublished)
{
    thread_local_rng.seed(42);

    const std::string test = "ListingDuringReplacementUnderPathSharedWithOtherServersIsNotPublished";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);
    auto writer = std::make_shared<SharedPathWriterForTest>();
    metadata->registerPathSharedWithOtherServers("table/", writer);

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("table/part");
        size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("table/part/source").serialize(), "the source file");
        tx->createMetadataFile("table/part/source", {StoredObject("source", "source", size)});
        size = writeObject(object_storage, tx->generateObjectKeyForPath("table/part/target").serialize(), "the target file");
        tx->createMetadataFile("table/part/target", {StoredObject("target", "target", size)});
        tx->commit(DB::NoCommitOptions{});
    }

    const auto target_blob = metadata->getStorageObjects("table/part/target").front().remote_path;

    /// The replacement leaves its marker and the backup of the target behind.
    {
        FailPointInjection::enableFailPoint("plain_object_storage_fail_after_copy_on_file_move");
        SCOPE_EXIT(FailPointInjection::disableFailPoint("plain_object_storage_fail_after_copy_on_file_move"));

        writer->is_writer = false;
        auto tx = metadata->createTransaction();
        tx->replaceFile("table/part/source", "table/part/target");
        EXPECT_ANY_THROW(tx->commit(DB::NoCommitOptions{}));
    }
    metadata->shutdown();

    /// The storage as it is between the deletion of the blob of the target and the copy of the source.
    object_storage->removeObjectIfExists(StoredObject(target_blob));

    /// Another server that starts leaves the replacement alone, so its state has no target.
    {
        MetadataStorageFromPlainRewritableObjectStorage other(object_storage, "", hard_links_enabled);
        EXPECT_FALSE(other.existsFile("table/part/target"));
        other.shutdown();
    }

    /// It has not published that state. The snapshot file is looked at directly: the local object storage keeps no
    /// attributes of the objects, so a read-only disk does not use the file here and lists the object storage.
    const auto snapshot_key = fmt::format("{}/__meta/{}", object_storage->getCommonKeyPrefix(), PlainRewritableLayout::SNAPSHOT_FILE_NAME);
    ReadBufferFromFile in(snapshot_key);
    const auto published = readPlainRewritableSnapshot(in);
    if (published)
    {
        bool has_target = false;
        for (const auto & [path, directory] : *published)
            if (path.starts_with("table/part") && directory.files.contains("target"))
                has_target = true;
        EXPECT_TRUE(has_target);
    }
}

/// A directory is found by its path, and under a path that other servers write to as well the path may refer to
/// another directory a moment later (the failed copy of a part is removed by a server that has just lost the right
/// to write, while the next one has put its own copy under the same name). The identity of a directory tells it from
/// every other directory that has had the path, also from one made of hard links to the same files, and an operation
/// that expects the identity is refused once another directory has got the path.
TEST_F(MetadataPlainRewritableDiskTest, DirectoryIdentity)
{
    thread_local_rng.seed(42);

    const std::string test = "DirectoryIdentity";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);
    metadata->registerPathSharedWithOtherServers("table/", std::make_shared<SharedPathWriterForTest>());

    EXPECT_FALSE(metadata->getDirectoryIdentity("table/part"));

    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("table/part");
        const size_t size = writeObject(object_storage, tx->generateObjectKeyForPath("table/part/data").serialize(), "data");
        tx->createMetadataFile("table/part/data", {StoredObject("data", "data", size)});
        tx->commit(DB::NoCommitOptions{});
    }

    auto clone = [&]
    {
        auto tx = metadata->createTransaction();
        tx->createDirectoryRecursive("table/clone");
        tx->createHardLink("table/part/data", "table/clone/data");
        tx->commit(DB::NoCommitOptions{});
    };

    /// Returns the code of the exception (zero if there was none).
    auto remove_expecting = [&](const std::string & directory, const std::string & identity, std::function<void()> before_commit = {})
    {
        try
        {
            auto tx = metadata->createTransaction();
            tx->expectDirectoryIdentity(directory, identity);
            tx->removeRecursive(directory, /*should_remove_blob=*/nullptr);
            if (before_commit)
                before_commit();
            tx->commit(DB::NoCommitOptions{});
        }
        catch (const Exception & e)
        {
            return e.code();
        }
        return 0;
    };

    const auto blob = metadata->getStorageObjects("table/part/data").front().remote_path;
    const auto identity_of_part = metadata->getDirectoryIdentity("table/part");
    ASSERT_TRUE(identity_of_part);

    /// The files of a clone are the blobs of the source, and the directory is another one.
    clone();
    const auto identity_of_clone = metadata->getDirectoryIdentity("table/clone");
    ASSERT_TRUE(identity_of_clone);
    EXPECT_EQ(metadata->getStorageObjects("table/clone/data").front().remote_path, blob);
    EXPECT_NE(*identity_of_clone, *identity_of_part);

    /// A rename keeps the identity, and the same clone made again under the old name has its own.
    {
        auto tx = metadata->createTransaction();
        tx->moveDirectory("table/clone", "table/renamed");
        tx->commit(DB::NoCommitOptions{});
    }
    EXPECT_EQ(metadata->getDirectoryIdentity("table/renamed"), identity_of_clone);
    EXPECT_FALSE(metadata->getDirectoryIdentity("table/clone"));

    clone();
    const auto identity_of_second_clone = metadata->getDirectoryIdentity("table/clone");
    ASSERT_TRUE(identity_of_second_clone);
    EXPECT_EQ(metadata->getStorageObjects("table/clone/data").front().remote_path, blob);
    EXPECT_NE(*identity_of_second_clone, *identity_of_clone);
    EXPECT_NE(*identity_of_second_clone, *identity_of_part);

    /// The identities are those of the storage, not of this process.
    metadata = restartMetadataStorage(test);
    metadata->registerPathSharedWithOtherServers("table/", std::make_shared<SharedPathWriterForTest>());
    EXPECT_EQ(metadata->getDirectoryIdentity("table/part"), identity_of_part);
    EXPECT_EQ(metadata->getDirectoryIdentity("table/renamed"), identity_of_clone);
    EXPECT_EQ(metadata->getDirectoryIdentity("table/clone"), identity_of_second_clone);

    /// The directory that had the path is under another one now: the directory that has the path is left as it is.
    EXPECT_EQ(remove_expecting("table/clone", *identity_of_clone), ErrorCodes::INCORRECT_DATA);
    EXPECT_EQ(metadata->getDirectoryIdentity("table/clone"), identity_of_second_clone);
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("table/clone/data").front().remote_path), "data");

    /// Another directory gets the path after the transaction has found the expected one, and before the commit.
    std::optional<std::string> identity_of_third_clone;
    EXPECT_EQ(
        remove_expecting("table/clone", *identity_of_second_clone, [&]
        {
            auto tx = metadata->createTransaction();
            tx->removeRecursive("table/clone", /*should_remove_blob=*/nullptr);
            tx->commit(DB::NoCommitOptions{});
            clone();
            identity_of_third_clone = metadata->getDirectoryIdentity("table/clone");
        }),
        ErrorCodes::INCORRECT_DATA);
    ASSERT_TRUE(identity_of_third_clone);
    EXPECT_NE(*identity_of_third_clone, *identity_of_second_clone);
    EXPECT_EQ(metadata->getDirectoryIdentity("table/clone"), identity_of_third_clone);
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("table/clone/data").front().remote_path), "data");

    /// The directory is the expected one: it is removed, and the files that it shared with others stay.
    EXPECT_EQ(remove_expecting("table/clone", *identity_of_third_clone), 0);
    EXPECT_FALSE(metadata->existsDirectory("table/clone"));
    EXPECT_FALSE(metadata->getDirectoryIdentity("table/clone"));
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("table/part/data").front().remote_path), "data");
    EXPECT_EQ(readObject(object_storage, metadata->getStorageObjects("table/renamed/data").front().remote_path), "data");

    /// There is no directory under the path anymore.
    EXPECT_NE(remove_expecting("table/clone", *identity_of_third_clone), 0);
}

/// The only writer of a storage removes the snapshot file when nothing is left in the storage. A server that has not
/// learned yet that other servers write to the storage (no table has declared a directory) would do the same when the
/// storage looks empty to it, and the servers that write the file under the rules of a shared storage rely on the file
/// being never removed. The marker of such a storage tells it before the removal.
TEST_F(MetadataPlainRewritableDiskTest, SnapshotOfStorageSharedWithOtherServersIsNotRemoved)
{
    const std::string test = "SnapshotOfStorageSharedWithOtherServersIsNotRemoved";
    auto metadata = getMetadataStorage(test);
    auto object_storage = getObjectStorage(test);

    const StoredObject snapshot(fmt::format("{}/__meta/{}", object_storage->getCommonKeyPrefix(), PlainRewritableLayout::SNAPSHOT_FILE_NAME));
    const StoredObject marker(fmt::format(
        "{}/__meta/{}", object_storage->getCommonKeyPrefix(), PlainRewritableLayout::SHARED_WITH_OTHER_SERVERS_MARKER_FILE_NAME));

    auto create_directory = [&]
    {
        auto tx = metadata->createTransaction();
        tx->createDirectory("A");
        tx->commit(DB::NoCommitOptions{});
    };

    auto remove_directory = [&]
    {
        auto tx = metadata->createTransaction();
        tx->removeDirectory("A");
        tx->commit(DB::NoCommitOptions{});
    };

    create_directory();
    EXPECT_TRUE(object_storage->exists(snapshot));
    remove_directory();
    EXPECT_FALSE(object_storage->exists(snapshot));
    EXPECT_FALSE(object_storage->exists(marker));

    create_directory();
    EXPECT_TRUE(object_storage->exists(snapshot));

    /// Another server starts to write under the rules of a storage shared with other servers.
    {
        MetadataStorageFromPlainRewritableObjectStorage other(object_storage, "", hard_links_enabled);
        SCOPE_EXIT(other.shutdown());
        other.registerPathSharedWithOtherServers("table/", std::make_shared<SharedPathWriterForTest>());
        EXPECT_TRUE(object_storage->exists(marker));
    }

    /// This server was not told. It finds the marker when it is about to remove the file.
    remove_directory();
    EXPECT_TRUE(object_storage->exists(snapshot));
    EXPECT_TRUE(object_storage->exists(marker));

    /// A server that starts finds the marker with its first load.
    metadata = restartMetadataStorage(test);
    create_directory();
    remove_directory();
    EXPECT_TRUE(object_storage->exists(snapshot));
    EXPECT_TRUE(object_storage->exists(marker));
}
