#include <gtest/gtest.h>

#include "config.h"

#include <Interpreters/ClusterFunctionReadTask.h>
#include <Storages/ObjectStorage/StorageObjectStorageSource.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Common/Exception.h>
#include <Common/tests/gtest_global_context.h>

#if USE_LIBARCHIVE
#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <IO/Archives/IArchiveWriter.h>
#include <IO/Archives/createArchiveWriter.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Storages/ObjectStorage/Local/Configuration.h>
#include <Common/assert_cast.h>

#include <unistd.h> /// for ::getpid

#include <filesystem>
#include <utility>
#endif

namespace DB::ErrorCodes
{
    extern const int CANNOT_UNPACK_ARCHIVE;
    extern const int LOGICAL_ERROR;
}

namespace
{
class UnknownSizeObjectStorage final : public DB::IObjectStorage
{
public:
    [[nodiscard]] std::string getName() const override { return "UnknownSize"; }
    [[nodiscard]] DB::ObjectStorageType getType() const override { return DB::ObjectStorageType::Web; }
    [[nodiscard]] std::string getCommonKeyPrefix() const override { return ""; }
    [[nodiscard]] std::string getDescription() const override { return "unknown size test storage"; }
    [[nodiscard]] std::string getDataLocation() const override { return "unknown size test storage"; }
    [[nodiscard]] bool exists(const DB::StoredObject &) const override { return true; }

    [[nodiscard]] DB::ObjectMetadata getObjectMetadata(const std::string &, bool) const override { return makeMetadata(); }
    [[nodiscard]] DB::ObjectMetadata getObjectMetadata(const DB::RelativePathWithMetadata &, bool) const override { return makeMetadata(); }

    [[nodiscard]] std::optional<DB::ObjectMetadata> tryGetObjectMetadata(const std::string &, bool) const override { return makeMetadata(); }
    [[nodiscard]] std::optional<DB::ObjectMetadata> tryGetObjectMetadata(const DB::RelativePathWithMetadata &, bool) const override { return makeMetadata(); }

    [[nodiscard]] std::unique_ptr<DB::ReadBufferFromFileBase> readObject(
        const DB::StoredObject &,
        const DB::ReadSettings &,
        std::optional<size_t>,
        bool,
        bool) const override
    {
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "The archive reader should not read an object of unknown size");
    }

    std::unique_ptr<DB::WriteBufferFromFileBase> writeObject(
        const DB::StoredObject &,
        DB::WriteMode,
        std::optional<DB::ObjectAttributes>,
        size_t,
        const DB::WriteSettings &) override
    {
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Unexpected write");
    }

    [[nodiscard]] bool isRemote() const override { return true; }
    void removeObjectIfExists(const DB::StoredObject &) override {}
    void removeObjectsIfExist(
        const DB::StoredObjects &,
        DB::StoredObjects *) override {}

    void copyObject(
        const DB::StoredObject &,
        const DB::StoredObject &,
        const DB::ReadSettings &,
        const DB::WriteSettings &,
        std::optional<DB::ObjectAttributes>) override
    {
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Unexpected copy");
    }

    void shutdown() override {}
    void startup() override {}
    [[nodiscard]] std::string getObjectsNamespace() const override { return ""; }
    [[nodiscard]] DB::ObjectStorageKeyGeneratorPtr createKeyGenerator() const override { return nullptr; }

private:
    static DB::ObjectMetadata makeMetadata()
    {
        DB::ObjectMetadata metadata;
        metadata.is_size_known = false;
        metadata.size_bytes = 0;
        return metadata;
    }
};
}

TEST(StorageObjectStorageArchive, DistributedArchiveRejectsUnknownSize)
{
    bool sent_task = false;
    DB::ClusterFunctionReadTaskCallback callback = [&sent_task]
    {
        if (sent_task)
            return std::make_shared<DB::ClusterFunctionReadTaskResponse>();

        sent_task = true;
        return std::make_shared<DB::ClusterFunctionReadTaskResponse>("archive.zip :: value.tsv");
    };

    auto object_storage = std::make_shared<UnknownSizeObjectStorage>();
    auto context = DB::Context::createCopy(::getContext().context);
    DB::StorageObjectStorageSource::ReadTaskIterator iterator(
        callback,
        /*max_threads_count=*/1,
        /*is_archive_=*/true,
        object_storage,
        /*table_location_=*/"",
        context);

    try
    {
        (void)iterator.next(/*processor=*/0);
        FAIL() << "Expected CANNOT_UNPACK_ARCHIVE";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::CANNOT_UNPACK_ARCHIVE);
        EXPECT_NE(std::string_view(e.message()).find("size is unknown"), std::string_view::npos);
    }
}

#if USE_LIBARCHIVE
namespace
{
namespace fs = std::filesystem;

/// A local object storage over a temporary directory with `archive.tar`, which has one entry `value.tsv`.
struct LocalStorageWithArchive
{
    LocalStorageWithArchive()
        : dir(fs::temp_directory_path() / ("gtest_storage_object_storage_archive_" + std::to_string(::getpid())))
    {
        std::error_code ec;
        fs::remove_all(dir, ec);
        fs::create_directories(dir);

        std::string bytes;
        {
            auto writer = DB::createArchiveWriter("archive.tar", std::make_unique<DB::WriteBufferFromString>(bytes));
            auto out = writer->writeFile("value.tsv");
            DB::writeString(std::string_view{"42\n"}, *out);
            out->finalize();
            writer->finalize();
        }

        object_storage = std::make_shared<DB::LocalObjectStorage>(
            DB::LocalObjectStorageSettings(/*disk_name_=*/"test_local", /*key_prefix_=*/dir.string() + "/", /*read_only_=*/false));
        auto out = object_storage->writeObject(
            DB::StoredObject((dir / "archive.tar").string()), DB::WriteMode::Rewrite, {}, DB::DBMS_DEFAULT_BUFFER_SIZE, DB::WriteSettings{});
        out->write(bytes.data(), bytes.size());
        out->finalize();
    }

    ~LocalStorageWithArchive()
    {
        std::error_code ec;
        fs::remove_all(dir, ec);
    }

    fs::path dir;
    DB::ObjectStoragePtr object_storage;
};

class ArchiveLocalConfiguration final : public DB::StorageLocalConfiguration
{
public:
    [[nodiscard]] bool isArchive() const override { return true; }
    [[nodiscard]] std::string getPathInArchive() const override { return "value.tsv"; }
};

class SingleObjectIterator final : public DB::IObjectIterator
{
public:
    explicit SingleObjectIterator(DB::ObjectInfoPtr object_) : object(std::move(object_)) {}
    DB::ObjectInfoPtr next(size_t) override { return std::exchange(object, nullptr); }
    size_t estimatedKeysCount() override { return 1; }

private:
    DB::ObjectInfoPtr object;
};

std::string readEntry(const DB::ObjectInfoPtr & info)
{
    auto in = assert_cast<const DB::StorageObjectStorageSource::ArchiveIterator::ObjectInfoInArchive &>(*info).readFile();
    std::string content;
    DB::readStringUntilEOF(content, *in);
    return content;
}
}

/// An archive entry keeps the archive reader, so it must stay readable after the iterator that made it is
/// destroyed: the deferred pass of lazy materialization reads the entries of the main pass again.
TEST(StorageObjectStorageArchive, EntryOutlivesArchiveIterator)
{
    LocalStorageWithArchive storage;
    auto context = DB::Context::createCopy(::getContext().context);

    auto iterator = std::make_shared<DB::StorageObjectStorageSource::ArchiveIterator>(
        storage.object_storage,
        std::make_shared<ArchiveLocalConfiguration>(),
        std::make_unique<SingleObjectIterator>(std::make_shared<DB::ObjectInfo>("archive.tar")),
        context,
        /*read_keys_=*/nullptr,
        /*ignore_archive_globs_=*/false);

    auto info = iterator->next(/*processor=*/0);
    ASSERT_TRUE(info);
    iterator.reset();

    EXPECT_EQ(readEntry(info), "42\n");
}

TEST(StorageObjectStorageArchive, EntryOutlivesReadTaskIterator)
{
    bool sent_task = false;
    DB::ClusterFunctionReadTaskCallback callback = [&sent_task]
    {
        if (sent_task)
            return std::make_shared<DB::ClusterFunctionReadTaskResponse>();

        sent_task = true;
        return std::make_shared<DB::ClusterFunctionReadTaskResponse>("archive.tar :: value.tsv");
    };

    LocalStorageWithArchive storage;
    auto context = DB::Context::createCopy(::getContext().context);

    auto iterator = std::make_unique<DB::StorageObjectStorageSource::ReadTaskIterator>(
        callback,
        /*max_threads_count=*/1,
        /*is_archive_=*/true,
        storage.object_storage,
        /*table_location_=*/"",
        context);

    auto info = iterator->next(/*processor=*/0);
    ASSERT_TRUE(info);
    iterator.reset();

    EXPECT_EQ(readEntry(info), "42\n");
}
#endif
