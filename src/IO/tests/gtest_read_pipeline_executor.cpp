#include <gtest/gtest.h>

#include <Core/ServerUUID.h>
#include <Disks/DiskLocal.h>
#include <IO/MMappedFileCache.h>
#include <IO/ReadPipeline.h>
#include <IO/PipelineReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadSettings.h>
#include <IO/ReadBufferFromFileBase.h>
#include <Common/Exception.h>
#include <Common/PageCache.h>
#include <Common/tests/gtest_global_context.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>

#include <unistd.h>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

#include <fmt/format.h>

namespace fs = std::filesystem;
using namespace DB;

namespace DB::ErrorCodes
{
    extern const int FILE_DOESNT_EXIST;
}

namespace
{

unsigned char patternByte(size_t i)
{
    return static_cast<unsigned char>(i % 256);
}

class ReadPipelineExecutorTest : public ::testing::Test
{
protected:
    fs::path root;
    ObjectStoragePtr storage;

    void SetUp() override
    {
        root = fs::temp_directory_path() / ("ch_gtest_read_pipeline_executor_" + std::to_string(::getpid()));
        std::error_code ec;
        fs::remove_all(root, ec);
        fs::create_directories(root);
        storage = std::make_shared<LocalObjectStorage>(
            LocalObjectStorageSettings(/*disk_name_=*/"test_local", /*key_prefix_=*/root.string(), /*read_only_=*/false));
    }

    void TearDown() override
    {
        std::error_code ec;
        fs::remove_all(root, ec);
    }

    /// `LocalObjectStorage::readObject` opens `remote_path` directly, so use the
    /// full file path as the object key.
    StoredObject writeObject(const std::string & name, size_t size)
    {
        auto path = (root / name).string();
        std::ofstream f(path, std::ios::binary);
        for (size_t i = 0; i < size; ++i)
            f.put(static_cast<char>(patternByte(i)));
        f.close();
        return StoredObject(path, path, size);
    }

    std::unique_ptr<ReadBufferFromFileBase> build(const StoredObject & obj)
    {
        ReadSettings settings;
        settings.reader_executor.enabled = true;
        ReadPipeline pipeline;
        pipeline.setSource(storage, StoredObjects{obj}, settings);
        return pipeline.build();
    }
};

TEST_F(ReadPipelineExecutorTest, KnownSizeObjectRoutesThroughExecutor)
{
    auto buf = build(writeObject("data.bin", 1024));

    /// The executor branch must be taken for a known-size object-storage read.
    ASSERT_NE(dynamic_cast<PipelineReadBuffer *>(buf.get()), nullptr);

    std::vector<char> data(1024);
    buf->readStrict(data.data(), data.size());
    for (size_t i = 0; i < data.size(); ++i)
        ASSERT_EQ(static_cast<unsigned char>(data[i]), patternByte(i)) << "at offset " << i;
}

TEST_F(ReadPipelineExecutorTest, UnknownOrEmptySizeObjectFallsBack)
{
    /// `bytes_size == 0` (unknown size or empty object) must not use the executor.
    auto buf = build(writeObject("empty.bin", 0));
    EXPECT_EQ(dynamic_cast<PipelineReadBuffer *>(buf.get()), nullptr);
}

struct LocalReader
{
    std::string name;
    LocalFSReadMethod method;
    size_t mmap_threshold;
    size_t direct_io_threshold;
};

[[maybe_unused]] void PrintTo(const LocalReader & reader, std::ostream * out)
{
    *out << reader.name;
}

/// Another file can replace a local file at any moment by a rename, as `ALTER` does with a metadata file.
class ReadPipelineExecutorLocalFileTest : public ::testing::TestWithParam<LocalReader>
{
protected:
    static constexpr size_t WINDOW_SIZE = 4096;

    fs::path root;
    std::unique_ptr<DiskLocal> disk;
    MMappedFileCache mmap_cache{1024};

    void SetUp() override
    {
        /// `pread_threadpool` takes its thread pool from the global context.
        getContext();

        root = fs::current_path() / ("read_pipeline_executor_local_file_" + std::to_string(::getpid()));
        fs::remove_all(root);
        fs::create_directories(root);
        disk = std::make_unique<DiskLocal>("test_disk", root.string() + "/");
    }

    void TearDown() override
    {
        disk.reset();
        fs::remove_all(root);
    }

    void writeFile(const std::string & name, const std::string & content) const
    {
        std::ofstream(root / name, std::ios::binary) << content;
    }

    void replaceFile(const std::string & name, const std::string & content)
    {
        writeFile(name + ".tmp", content);
        disk->replaceFile(name + ".tmp", name);
    }

    ReadSettings getSettings()
    {
        ReadSettings settings;
        settings.reader_executor.enabled = true;
        settings.reader_executor.window_size = WINDOW_SIZE;
        settings.reader_executor.block_size = WINDOW_SIZE;
        settings.reader_executor.plan_look_ahead = 2 * WINDOW_SIZE;
        settings.use_page_cache_for_local_disks = false;
        settings.local_fs_settings.method = GetParam().method;
        settings.local_fs_settings.buffer_size = WINDOW_SIZE;
        settings.local_fs_settings.mmap_threshold = GetParam().mmap_threshold;
        settings.local_fs_settings.mmap_cache = &mmap_cache;
        settings.local_fs_settings.direct_io_threshold = GetParam().direct_io_threshold;
        return settings;
    }

    static std::unique_ptr<ReadBufferFromFileBase> build(const ReadPipeline & pipeline)
    {
        auto buf = pipeline.build();
        EXPECT_NE(dynamic_cast<PipelineReadBuffer *>(buf.get()), nullptr);
        return buf;
    }

    static void checkRest(ReadBuffer & buf, const std::string & expected)
    {
        String rest;
        readStringUntilEOF(rest, buf);
        EXPECT_EQ(rest.size(), expected.size());
        EXPECT_TRUE(rest == expected);
    }
};

/// The size that `prepareRead` takes is of the old file.
TEST_P(ReadPipelineExecutorLocalFileTest, ReplacedBetweenPrepareReadAndBuild)
{
    const std::vector<std::pair<size_t, size_t>> replacements{{3, 5000}, {10000, 20000}, {100, 50}, {20000, 5000}, {0, 100}, {100, 0}};
    for (const auto & [old_size, new_size] : replacements)
    {
        SCOPED_TRACE(fmt::format("{} -> {} bytes", old_size, new_size));
        const std::string new_content(new_size, 'b');
        writeFile("a", std::string(old_size, 'a'));

        ReadPipeline pipeline;
        disk->prepareRead("a", getSettings(), /*read_hint=*/ {}, pipeline);
        replaceFile("a", new_content);

        auto buf = build(pipeline);
        checkRest(*buf, new_content);
    }
}

TEST_P(ReadPipelineExecutorLocalFileTest, ReplacedAfterFirstWindow)
{
    const std::string old_content = std::string(WINDOW_SIZE, 'a') + std::string(WINDOW_SIZE, 'b') + std::string(WINDOW_SIZE + 100, 'c');
    for (const size_t new_size : {old_content.size() * 2, old_content.size(), WINDOW_SIZE + 10, size_t(0)})
    {
        SCOPED_TRACE(fmt::format("{} -> {} bytes", old_content.size(), new_size));
        writeFile("a", old_content);

        ReadPipeline pipeline;
        disk->prepareRead("a", getSettings(), /*read_hint=*/ {}, pipeline);
        auto buf = build(pipeline);

        ASSERT_FALSE(buf->eof());
        ASSERT_EQ(buf->available(), WINDOW_SIZE);
        replaceFile("a", std::string(new_size, 'x'));

        checkRest(*buf, old_content);

        buf->seek(WINDOW_SIZE - 1, SEEK_SET);
        checkRest(*buf, old_content.substr(WINDOW_SIZE - 1));
    }
}

/// The first reader still holds a descriptor of the old file.
TEST_P(ReadPipelineExecutorLocalFileTest, SecondReaderReadsReplacedFile)
{
    const std::string old_content(3 * WINDOW_SIZE, 'a');
    for (const size_t new_size : {old_content.size() * 2, old_content.size(), WINDOW_SIZE + 10})
    {
        SCOPED_TRACE(fmt::format("{} -> {} bytes", old_content.size(), new_size));
        const std::string new_content(new_size, 'b');
        writeFile("a", old_content);

        ReadPipeline old_pipeline;
        disk->prepareRead("a", getSettings(), /*read_hint=*/ {}, old_pipeline);
        auto old_buf = build(old_pipeline);
        ASSERT_FALSE(old_buf->eof());

        replaceFile("a", new_content);

        ReadPipeline new_pipeline;
        disk->prepareRead("a", getSettings(), /*read_hint=*/ {}, new_pipeline);
        auto new_buf = build(new_pipeline);
        checkRest(*new_buf, new_content);
        checkRest(*old_buf, old_content);
    }
}

TEST_P(ReadPipelineExecutorLocalFileTest, MissingFile)
{
    auto check = [](const ReadPipeline & pipeline)
    {
        try
        {
            auto buf = pipeline.build();
            buf->eof();
            FAIL() << "Expected an exception";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::FILE_DOESNT_EXIST) << e.message();
        }
    };

    ReadPipeline missing_pipeline;
    disk->prepareRead("missing", getSettings(), /*read_hint=*/ {}, missing_pipeline);
    check(missing_pipeline);

    writeFile("a", "content");
    ReadPipeline removed_pipeline;
    disk->prepareRead("a", getSettings(), /*read_hint=*/ {}, removed_pipeline);
    disk->removeFile("a");
    check(removed_pipeline);
}

TEST_P(ReadPipelineExecutorLocalFileTest, NotRegularFileFallsBack)
{
    fs::create_symlink("/dev/null", root / "a");

    ReadPipeline pipeline;
    disk->prepareRead("a", getSettings(), /*read_hint=*/ {}, pipeline);
    auto buf = pipeline.build();
    EXPECT_EQ(dynamic_cast<PipelineReadBuffer *>(buf.get()), nullptr);
    EXPECT_TRUE(buf->eof());
}

/// The key of the page cache has the version of the file that `prepareRead` saw.
TEST_P(ReadPipelineExecutorLocalFileTest, PageCacheIsNotUsedForReplacedFile)
{
    if (GetParam().method == LocalFSReadMethod::mmap || GetParam().method == LocalFSReadMethod::pread_threadpool)
        GTEST_SKIP() << "The page cache is not used with this method";

    for (const bool replace : {false, true})
    {
        SCOPED_TRACE(replace ? "replaced" : "not replaced");

        auto settings = getSettings();
        settings.use_page_cache_for_local_disks = true;
        settings.page_cache_settings.block_size = WINDOW_SIZE;
        settings.page_cache_settings.cache = std::make_shared<PageCache>(
            /*history_window_=*/ std::chrono::milliseconds(0),
            /*cache_policy=*/ "SLRU",
            /*size_ratio=*/ 0.5,
            /*min_size_in_bytes_=*/ 1 << 20,
            /*max_size_in_bytes_=*/ 1 << 20,
            /*free_memory_ratio_=*/ 0.0,
            /*num_shards=*/ 1);

        writeFile("a", std::string(10000, 'a'));
        ReadPipeline pipeline;
        disk->prepareRead("a", settings, /*read_hint=*/ {}, pipeline);
        /// The same size: only the version of the file tells that it is another one.
        if (replace)
            replaceFile("a", std::string(10000, 'b'));

        auto buf = build(pipeline);
        checkRest(*buf, std::string(10000, replace ? 'b' : 'a'));
        EXPECT_EQ(settings.page_cache_settings.cache->count() == 0, replace);
    }
}

INSTANTIATE_TEST_SUITE_P(
    AllReaders,
    ReadPipelineExecutorLocalFileTest,
    ::testing::Values(
        LocalReader{"read", LocalFSReadMethod::read, 0, 0},
        LocalReader{"pread", LocalFSReadMethod::pread, 0, 0},
        LocalReader{"mmap", LocalFSReadMethod::mmap, 1, 0},
        LocalReader{"direct_io", LocalFSReadMethod::pread, 0, 1},
        LocalReader{"pread_threadpool", LocalFSReadMethod::pread_threadpool, 0, 0},
        LocalReader{"pread_threadpool_direct_io", LocalFSReadMethod::pread_threadpool, 0, 1}),
    [](const auto & info_) { return info_.param.name; });

}
