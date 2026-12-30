#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Plain/MetadataStorageFromPlainObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Cached/CachedObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageIterator.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Disks/DiskCommitTransactionOptions.h>
#include <Disks/WriteMode.h>
#include <Interpreters/FileCache/FileCache.h>
#include <Interpreters/FileCache/FileCacheSettings.h>

#include <Common/Exception.h>
#include <Common/ObjectStorageKey.h>
#include <Core/ServerUUID.h>
#include <base/scope_guard.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <filesystem>
#include <vector>

namespace fs = std::filesystem;
using namespace DB;

class MetadataPlainDiskTest : public testing::Test
{
public:
    std::shared_ptr<IMetadataStorage> getMetadataStorage(const std::string & key_prefix, size_t object_metadata_cache_size = 0)
    {
        if (!active_metadatas.contains(key_prefix))
            createStorage(key_prefix, object_metadata_cache_size);

        return active_metadatas.at(key_prefix);
    }
    std::shared_ptr<IObjectStorage> getObjectStorage(const std::string & key_prefix)
    {
        if (!active_object_storages.contains(key_prefix))
            createStorage(key_prefix, /*object_metadata_cache_size=*/0);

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
    void createStorage(const std::string & key_prefix, size_t object_metadata_cache_size)
    {
        fs::remove_all("./" + key_prefix);
        LocalObjectStorageSettings settings("test", "./" + key_prefix, /*read_only_=*/false);
        auto object_storage = std::make_shared<LocalObjectStorage>(std::move(settings));
        auto metadata_storage = std::make_shared<MetadataStorageFromPlainObjectStorage>(object_storage, /*storage_path_prefix_=*/"", object_metadata_cache_size);
        active_metadatas.emplace(key_prefix, metadata_storage);
        active_object_storages.emplace(key_prefix, object_storage);
    }

    std::unordered_map<std::string, std::shared_ptr<IMetadataStorage>> active_metadatas;
    std::unordered_map<std::string, std::shared_ptr<IObjectStorage>> active_object_storages;
};

static void writeFile(
    const std::shared_ptr<IMetadataStorage> & metadata,
    const std::shared_ptr<IObjectStorage> & object_storage,
    const std::string & path,
    const std::string & data)
{
    auto tx = metadata->createTransaction();
    StoredObject object(tx->generateObjectKeyForPath(path).serialize());
    auto buffer = object_storage->writeObject(object, WriteMode::Rewrite);
    buffer->write(data.data(), data.size());
    buffer->preFinalize();
    buffer->finalize();
    tx->commit(NoCommitOptions{});
}

static std::vector<std::string> listAllBlobs(const std::shared_ptr<IObjectStorage> & object_storage)
{
    std::vector<std::string> result;

    const auto & prefix = object_storage->getCommonKeyPrefix();
    if (!fs::exists(prefix))
        return result;

    for (const auto & entry : fs::recursive_directory_iterator(prefix))
        if (entry.is_regular_file())
            result.push_back(entry.path().string());

    std::sort(result.begin(), result.end());
    return result;
}

TEST_F(MetadataPlainDiskTest, RemoveDirectoryNonEmpty)
{
    auto metadata = getMetadataStorage("RemoveDirectoryNonEmpty");
    auto object_storage = getObjectStorage("RemoveDirectoryNonEmpty");

    writeFile(metadata, object_storage, "part_id/file1.txt", "content1");
    writeFile(metadata, object_storage, "part_id/file2.bin", "content2");
    writeFile(metadata, object_storage, "part_id/file3.dat", "content3");
    ASSERT_EQ(listAllBlobs(object_storage).size(), 3u);
    ASSERT_TRUE(metadata->existsFile("part_id/file1.txt"));

    {
        auto tx = metadata->createTransaction();
        EXPECT_ANY_THROW(tx->removeDirectory("part_id"));
    }

    EXPECT_TRUE(metadata->existsFile("part_id/file1.txt"));
    EXPECT_TRUE(metadata->existsFile("part_id/file2.bin"));
    EXPECT_TRUE(metadata->existsFile("part_id/file3.dat"));
    EXPECT_EQ(listAllBlobs(object_storage).size(), 3u);
}

TEST_F(MetadataPlainDiskTest, RemoveRecursive)
{
    auto metadata = getMetadataStorage("RemoveRecursive");
    auto object_storage = getObjectStorage("RemoveRecursive");

    writeFile(metadata, object_storage, "uuid-12345/checksums.txt", "abc");
    writeFile(metadata, object_storage, "uuid-12345/columns.txt", "def");
    writeFile(metadata, object_storage, "uuid-12345/data.bin", "ghi");
    ASSERT_EQ(listAllBlobs(object_storage).size(), 3u);

    {
        auto tx = metadata->createTransaction();
        tx->removeRecursive("uuid-12345", {});
        tx->commit(NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsFile("uuid-12345/checksums.txt"));
    EXPECT_FALSE(metadata->existsFile("uuid-12345/columns.txt"));
    EXPECT_FALSE(metadata->existsFile("uuid-12345/data.bin"));
    EXPECT_TRUE(listAllBlobs(object_storage).empty());
}

TEST_F(MetadataPlainDiskTest, UnlinkFile)
{
    auto metadata = getMetadataStorage("UnlinkFile");
    auto object_storage = getObjectStorage("UnlinkFile");

    writeFile(metadata, object_storage, "some/path/file.txt", "hello");
    ASSERT_TRUE(metadata->existsFile("some/path/file.txt"));

    {
        auto tx = metadata->createTransaction();
        tx->unlinkFile("some/path/file.txt", /*if_exists=*/false, /*should_remove_objects=*/true);
        tx->commit(NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsFile("some/path/file.txt"));
    EXPECT_TRUE(listAllBlobs(object_storage).empty());
}

TEST_F(MetadataPlainDiskTest, RemoveDirectoryNonExistent)
{
    auto metadata = getMetadataStorage("RemoveDirectoryNonExistent");

    {
        auto tx = metadata->createTransaction();
        EXPECT_NO_THROW(tx->removeDirectory("nonexistent_dir"));
    }
}

TEST_F(MetadataPlainDiskTest, RemoveRecursiveInvalidatesObjectMetadataCache)
{
    auto metadata = getMetadataStorage("RemoveRecursiveInvalidatesObjectMetadataCache", /*object_metadata_cache_size=*/1024 * 1024);
    auto object_storage = getObjectStorage("RemoveRecursiveInvalidatesObjectMetadataCache");

    writeFile(metadata, object_storage, "part_id/file.txt", "12345");
    ASSERT_EQ(metadata->getFileSize("part_id/file.txt"), 5u);

    {
        auto tx = metadata->createTransaction();
        tx->removeRecursive("part_id", {});
        tx->commit(NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->getFileSizeIfExists("part_id/file.txt").has_value());
    EXPECT_FALSE(metadata->existsFile("part_id/file.txt"));
    EXPECT_TRUE(listAllBlobs(object_storage).empty());
}

TEST_F(MetadataPlainDiskTest, RemoveRecursiveMultiLevelAndSiblingIsolation)
{
    auto metadata = getMetadataStorage("RemoveRecursiveMultiLevelAndSiblingIsolation", /*object_metadata_cache_size=*/1024 * 1024);
    auto object_storage = getObjectStorage("RemoveRecursiveMultiLevelAndSiblingIsolation");

    writeFile(metadata, object_storage, "uuid-12345/top.txt", "1");
    writeFile(metadata, object_storage, "uuid-12345/part_0/data.bin", "22");
    writeFile(metadata, object_storage, "uuid-12345/part_0/proj.proj/data.bin", "333");
    writeFile(metadata, object_storage, "uuid-12345/a/b/c/deep.txt", "4444");
    writeFile(metadata, object_storage, "uuid-12345-sibling/keep.txt", "keep");

    ASSERT_EQ(metadata->getFileSize("uuid-12345/a/b/c/deep.txt"), 4u);
    ASSERT_EQ(listAllBlobs(object_storage).size(), 5u);

    {
        auto tx = metadata->createTransaction();
        tx->removeRecursive("uuid-12345", {});
        tx->commit(NoCommitOptions{});
    }

    EXPECT_FALSE(metadata->existsFile("uuid-12345/top.txt"));
    EXPECT_FALSE(metadata->existsFile("uuid-12345/part_0/data.bin"));
    EXPECT_FALSE(metadata->existsFile("uuid-12345/part_0/proj.proj/data.bin"));
    EXPECT_FALSE(metadata->existsFile("uuid-12345/a/b/c/deep.txt"));
    EXPECT_FALSE(metadata->getFileSizeIfExists("uuid-12345/a/b/c/deep.txt").has_value());
    EXPECT_TRUE(metadata->existsFile("uuid-12345-sibling/keep.txt"));
    EXPECT_EQ(listAllBlobs(object_storage).size(), 1u);
}

namespace
{

class PagedListIterator : public IObjectStorageIterator
{
public:
    PagedListIterator(RelativePathsWithMetadata all_files_, size_t page_size_)
        : all_files(std::move(all_files_)), page_size(std::max<size_t>(1, page_size_))
    {
    }

    void next() override
    {
        if (isValid())
            ++cursor;
    }

    bool isValid() override { return cursor < all_files.size(); }

    RelativePathWithMetadataPtr current() override { return all_files[cursor]; }

    std::optional<RelativePathsWithMetadata> getCurrentBatchAndScheduleNext() override
    {
        if (batch_offset >= all_files.size())
            return std::nullopt;

        const size_t end = std::min(all_files.size(), batch_offset + page_size);
        RelativePathsWithMetadata page;
        page.reserve(end - batch_offset);
        for (size_t i = batch_offset; i < end; ++i)
            page.push_back(all_files[i]);
        batch_offset = end;
        return page;
    }

    size_t getAccumulatedSize() const override { return batch_offset; }

private:
    void nextBatch() override { cursor = all_files.size(); }
    RelativePathsWithMetadata currentBatch() override { return all_files; }

    RelativePathsWithMetadata all_files;
    size_t page_size;
    size_t cursor = 0;
    size_t batch_offset = 0;
};

class PagedBatchTrackingObjectStorage : public LocalObjectStorage
{
public:
    PagedBatchTrackingObjectStorage(
        LocalObjectStorageSettings settings_,
        size_t list_page_size_,
        RelativePathsWithMetadata synthetic_files_)
        : LocalObjectStorage(std::move(settings_))
        , list_page_size(list_page_size_)
        , synthetic_files(std::move(synthetic_files_))
    {
    }

    void listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const override
    {
        ++list_objects_calls;
        LocalObjectStorage::listObjects(path, children, max_keys);
    }

    ObjectStorageIteratorPtr iterate(
        const std::string & path_prefix,
        size_t /*max_keys*/,
        bool /*with_tags*/,
        const std::optional<std::string> & /*start_after*/) const override
    {
        ++iterate_calls;
        RelativePathsWithMetadata matched;
        for (const auto & file : synthetic_files)
        {
            if (file->relative_path.starts_with(path_prefix))
                matched.push_back(file);
        }
        return std::make_shared<PagedListIterator>(std::move(matched), list_page_size);
    }

    void removeObjectsIfExist(const StoredObjects & objects, StoredObjects * successful_objects = nullptr) override
    {
        delete_batch_sizes.push_back(objects.size());
        for (const auto & obj : objects)
        {
            removed_paths.push_back(obj.remote_path);
            if (successful_objects)
                successful_objects->push_back(obj);
        }
    }

    mutable size_t list_objects_calls = 0;
    mutable size_t iterate_calls = 0;
    std::vector<size_t> delete_batch_sizes;
    std::vector<std::string> removed_paths;

private:
    size_t list_page_size;
    RelativePathsWithMetadata synthetic_files;
};

}

/// Verify that removeRecursive uses paged `iterate()` instead of full-tree `listObjects()`
/// and flushes deletions in bounded batches of 1000 objects.
TEST_F(MetadataPlainDiskTest, RemoveRecursiveStreamsInBoundedBatches)
{
    const std::string test_root = "./RemoveRecursiveStreamsInBoundedBatches";
    fs::remove_all(test_root);
    SCOPE_EXIT({ fs::remove_all(test_root); });

    std::string full_prefix = (fs::path(test_root) / "data").string();
    LocalObjectStorageSettings settings("test", full_prefix, /*read_only_=*/false);

    RelativePathsWithMetadata files;
    files.reserve(2051);
    for (int i = 0; i < 2050; ++i)
    {
        std::string key = (fs::path(full_prefix) / "big_dir" / ("sub_" + std::to_string(i % 5)) / ("file_" + std::to_string(i) + ".bin")).string();
        files.push_back(std::make_shared<RelativePathWithMetadata>(std::move(key)));
    }
    std::string sibling_key = (fs::path(full_prefix) / "big_dir_sibling" / "keep.txt").string();
    files.push_back(std::make_shared<RelativePathWithMetadata>(sibling_key));

    auto object_storage = std::make_shared<PagedBatchTrackingObjectStorage>(
        std::move(settings), /*list_page_size_=*/400, std::move(files));
    auto metadata = std::make_shared<MetadataStorageFromPlainObjectStorage>(
        object_storage, /*storage_path_prefix_=*/"", /*object_metadata_cache_size=*/0);

    auto tx = metadata->createTransaction();
    tx->removeRecursive("big_dir", {});

    EXPECT_EQ(object_storage->list_objects_calls, 0u);
    EXPECT_EQ(object_storage->iterate_calls, 1u);
    EXPECT_EQ(object_storage->delete_batch_sizes, (std::vector<size_t>{1000, 1000, 50}));
    EXPECT_EQ(object_storage->removed_paths.size(), 2050u);
    EXPECT_EQ(std::find(object_storage->removed_paths.begin(), object_storage->removed_paths.end(), sibling_key), object_storage->removed_paths.end());
}

namespace DB::FileCacheSetting
{
    extern const FileCacheSettingsString path;
    extern const FileCacheSettingsUInt64 max_size;
    extern const FileCacheSettingsBool load_metadata_asynchronously;
}

/// Verify that CachedObjectStorage forwards `iterate()` to the underlying object storage
/// instead of falling back to IObjectStorage::iterate() (which calls full-tree `listObjects()`).
TEST_F(MetadataPlainDiskTest, CachedObjectStorageForwardsPagedIterate)
{
    ServerUUID::setRandomForUnitTests();
    const std::string test_root = "./CachedObjectStorageForwardsPagedIterate";
    fs::remove_all(test_root);
    SCOPE_EXIT({ fs::remove_all(test_root); });

    std::string full_prefix = (fs::path(test_root) / "data").string();
    LocalObjectStorageSettings settings("test", full_prefix, /*read_only_=*/false);

    RelativePathsWithMetadata files;
    files.reserve(2050);
    for (int i = 0; i < 2050; ++i)
    {
        std::string key = (fs::path(full_prefix) / "big_dir" / ("file_" + std::to_string(i) + ".bin")).string();
        files.push_back(std::make_shared<RelativePathWithMetadata>(std::move(key)));
    }

    auto underlying = std::make_shared<PagedBatchTrackingObjectStorage>(
        std::move(settings), /*list_page_size_=*/400, std::move(files));

    FileCacheSettings cache_settings;
    cache_settings[FileCacheSetting::path] = (fs::path(test_root) / "cache").string();
    cache_settings[FileCacheSetting::max_size] = 1024 * 1024;
    cache_settings[FileCacheSetting::load_metadata_asynchronously] = false;
    auto cache = std::make_shared<FileCache>("test_cached_iterate", cache_settings);
    auto cached_storage = std::make_shared<CachedObjectStorage>(
        underlying, cache, cache_settings, "test_cached_iterate");

    /// 1. Direct iterate() through CachedObjectStorage must delegate to underlying iterate() and preserve paging.
    const std::string prefix = (fs::path(full_prefix) / "big_dir").string() + "/";
    auto it = cached_storage->iterate(prefix, 1000, /*with_tags=*/false, /*start_after=*/std::nullopt);
    std::vector<size_t> page_sizes;
    while (auto page = it->getCurrentBatchAndScheduleNext())
        page_sizes.push_back(page->size());

    EXPECT_EQ(underlying->list_objects_calls, 0u);
    EXPECT_EQ(underlying->iterate_calls, 1u);
    EXPECT_EQ(page_sizes, (std::vector<size_t>{400, 400, 400, 400, 400, 50}));

    /// 2. Plain metadata removeRecursive over CachedObjectStorage also uses paged iterate() (0 listObjects calls).
    auto metadata = std::make_shared<MetadataStorageFromPlainObjectStorage>(
        cached_storage, /*storage_path_prefix_=*/"", /*object_metadata_cache_size=*/0);
    auto tx = metadata->createTransaction();
    tx->removeRecursive("big_dir", {});

    EXPECT_EQ(underlying->list_objects_calls, 0u);
    EXPECT_EQ(underlying->iterate_calls, 2u);
    EXPECT_EQ(tx->getSubmittedForRemovalBlobs().size(), 2050u);
}
