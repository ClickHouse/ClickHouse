#include <gtest/gtest.h>
#include "config.h"

#include <atomic>
#include <filesystem>
#include <thread>

#include <IO/Archives/ArchiveUtils.h>
#include <IO/Archives/IArchiveReader.h>
#include <IO/Archives/IArchiveWriter.h>
#include <IO/Archives/createArchiveReader.h>
#include <IO/Archives/createArchiveWriter.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/SeekableReadBuffer.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Poco/TemporaryFile.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <Common/getRandomASCIIString.h>
#include <Common/thread_local_rng.h>
#include <base/scope_guard.h>


namespace DB::ErrorCodes
{
    extern const int CANNOT_PACK_ARCHIVE;
    extern const int CANNOT_UNPACK_ARCHIVE;
    extern const int CANNOT_SEEK_THROUGH_FILE;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace fs = std::filesystem;
using namespace DB;

enum class ArchiveType : uint8_t
{
    Tar,
    SevenZip
};

template <ArchiveType archive_type>
bool createArchiveWithFiles(const std::string & archivename, const std::map<std::string, std::string> & files)
{
    struct archive * a = nullptr;
    struct archive_entry * entry = nullptr;

    a = archive_write_new();

    if constexpr (archive_type == ArchiveType::Tar)
        archive_write_set_format_pax_restricted(a);
    else if constexpr (archive_type == ArchiveType::SevenZip)
        archive_write_set_format_7zip(a);
    else
        throw DB::Exception(ErrorCodes::LOGICAL_ERROR, "Invalid archive type requested: {}", static_cast<size_t>(archive_type));

    archive_write_open_filename(a, archivename.c_str());

    for (const auto & [filename, content] : files)
    {
        entry = archive_entry_new();
        archive_entry_set_pathname(entry, filename.c_str());
        archive_entry_set_size(entry, content.size());
        archive_entry_set_mode(entry, S_IFREG | 0644); // regular file with rw-r--r-- permissions
        archive_entry_set_mtime(entry, time(nullptr), 0);
        archive_write_header(a, entry);
        archive_write_data(a, content.c_str(), content.size());
        archive_entry_free(entry);
    }

    archive_write_close(a);
    archive_write_free(a);

    return true;
}

class ArchiveReaderAndWriterTest : public ::testing::TestWithParam<const char *>
{
public:
    ArchiveReaderAndWriterTest()
    {
        const char * archive_file_ext = GetParam();
        path_to_archive = temp_folder.path() + "/archive" + archive_file_ext;
        fs::create_directories(temp_folder.path());
    }

    [[nodiscard]] const String & getPathToArchive() const { return path_to_archive; }

    static void expectException(int code, const String & message, const std::function<void()> & func)
    {
        try
        {
            func();
        }
        catch (Exception & e)
        {
            if ((e.code() != code) || !e.message().contains(message))
                throw;
        }
    }

private:
    Poco::TemporaryFile temp_folder;
    String path_to_archive;
};


TEST_P(ArchiveReaderAndWriterTest, EmptyArchive)
{
    /// Make an archive.
    {
        auto writer = createArchiveWriter(getPathToArchive());
        writer->finalize();
    }

    /// The created archive can be found in the local filesystem.
    ASSERT_TRUE(fs::exists(getPathToArchive()));

    /// Read the archive.
    auto reader = createArchiveReader(getPathToArchive());

    EXPECT_FALSE(reader->fileExists("nofile.txt"));

    expectException(
        ErrorCodes::CANNOT_UNPACK_ARCHIVE, "File 'nofile.txt' was not found in archive", [&] { reader->getFileInfo("nofile.txt"); });

    expectException(
        ErrorCodes::CANNOT_UNPACK_ARCHIVE,
        "File 'nofile.txt' was not found in archive",
        [&] { reader->readFile("nofile.txt", /*throw_on_not_found=*/true); });

    EXPECT_EQ(reader->firstFile(), nullptr);
}


TEST_P(ArchiveReaderAndWriterTest, SingleFileInArchive)
{
    /// Make an archive.
    std::string_view contents = "The contents of a.txt";
    {
        auto writer = createArchiveWriter(getPathToArchive());
        {
            auto out = writer->writeFile("a.txt");
            writeString(contents, *out);
            out->finalize();
        }
        writer->finalize();
    }

    /// Read the archive.
    auto reader = createArchiveReader(getPathToArchive());

    ASSERT_TRUE(reader->fileExists("a.txt"));

    auto file_info = reader->getFileInfo("a.txt");
    EXPECT_EQ(file_info.uncompressed_size, contents.size());
    EXPECT_GT(file_info.compressed_size, 0);

    {
        auto in = reader->readFile("a.txt", /*throw_on_not_found=*/true);
        String str;
        readStringUntilEOF(str, *in);
        EXPECT_EQ(str, contents);
    }

    {
        /// Use an enumerator.
        auto enumerator = reader->firstFile();
        ASSERT_NE(enumerator, nullptr);
        EXPECT_EQ(enumerator->getFileName(), "a.txt");
        EXPECT_EQ(enumerator->getFileInfo().uncompressed_size, contents.size());
        EXPECT_GT(enumerator->getFileInfo().compressed_size, 0);
        EXPECT_FALSE(enumerator->nextFile());
    }

    {
        /// Use converting an enumerator to a reading buffer and vice versa.
        auto enumerator = reader->firstFile();
        ASSERT_NE(enumerator, nullptr);
        EXPECT_EQ(enumerator->getFileName(), "a.txt");
        auto in = reader->readFile(std::move(enumerator));
        String str;
        readStringUntilEOF(str, *in);
        EXPECT_EQ(str, contents);
        enumerator = reader->nextFile(std::move(in));
        EXPECT_EQ(enumerator, nullptr);
    }

    {
        /// Wrong using of an enumerator throws an exception.
        auto enumerator = reader->firstFile();
        ASSERT_NE(enumerator, nullptr);
        EXPECT_FALSE(enumerator->nextFile());
        expectException(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "No current file", [&] { (void)enumerator->getFileName(); });

        expectException(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "No current file", [&] { reader->readFile(std::move(enumerator)); });
    }
}


TEST_P(ArchiveReaderAndWriterTest, TwoFilesInArchive)
{
    /// Make an archive.
    std::string_view a_contents = "The contents of a.txt";
    std::string_view c_contents = "The contents of b/c.txt";
    {
        auto writer = createArchiveWriter(getPathToArchive());
        {
            auto out = writer->writeFile("a.txt");
            writeString(a_contents, *out);
            out->finalize();
        }
        {
            auto out = writer->writeFile("b/c.txt");
            writeString(c_contents, *out);
            out->finalize();
        }
        writer->finalize();
    }

    /// Read the archive.
    auto reader = createArchiveReader(getPathToArchive());

    ASSERT_TRUE(reader->fileExists("a.txt"));
    ASSERT_TRUE(reader->fileExists("b/c.txt"));

    // Get all files
    auto files = reader->getAllFiles();
    EXPECT_EQ(files.size(), 2);

    EXPECT_EQ(reader->getFileInfo("a.txt").uncompressed_size, a_contents.size());
    EXPECT_EQ(reader->getFileInfo("b/c.txt").uncompressed_size, c_contents.size());

    {
        auto in = reader->readFile("a.txt", /*throw_on_not_found=*/true);
        String str;
        readStringUntilEOF(str, *in);
        EXPECT_EQ(str, a_contents);
    }

    {
        auto in = reader->readFile("b/c.txt", /*throw_on_not_found=*/true);
        String str;
        readStringUntilEOF(str, *in);
        EXPECT_EQ(str, c_contents);
    }

    {
        /// Read a.txt again.
        auto in = reader->readFile("a.txt", /*throw_on_not_found=*/true);
        String str;
        readStringUntilEOF(str, *in);
        EXPECT_EQ(str, a_contents);
    }

    {
        /// Use an enumerator.
        auto enumerator = reader->firstFile();
        ASSERT_NE(enumerator, nullptr);
        EXPECT_EQ(enumerator->getFileName(), "a.txt");
        EXPECT_EQ(enumerator->getFileInfo().uncompressed_size, a_contents.size());
        EXPECT_TRUE(enumerator->nextFile());
        EXPECT_EQ(enumerator->getFileName(), "b/c.txt");
        EXPECT_EQ(enumerator->getFileInfo().uncompressed_size, c_contents.size());
        EXPECT_FALSE(enumerator->nextFile());
    }

    {
        /// Use converting an enumerator to a reading buffer and vice versa.
        auto enumerator = reader->firstFile();
        ASSERT_NE(enumerator, nullptr);
        EXPECT_EQ(enumerator->getFileName(), "a.txt");
        auto in = reader->readFile(std::move(enumerator));
        String str;
        readStringUntilEOF(str, *in);
        EXPECT_EQ(str, a_contents);
        enumerator = reader->nextFile(std::move(in));
        ASSERT_NE(enumerator, nullptr);
        EXPECT_EQ(enumerator->getFileName(), "b/c.txt");
        in = reader->readFile(std::move(enumerator));
        readStringUntilEOF(str, *in);
        EXPECT_EQ(str, c_contents);
        enumerator = reader->nextFile(std::move(in));
        EXPECT_EQ(enumerator, nullptr);
    }

    // Get all files one last time
    files = reader->getAllFiles();
    EXPECT_EQ(files.size(), 2);
}


TEST_P(ArchiveReaderAndWriterTest, InMemory)
{
    String archive_in_memory;

    /// Make an archive.
    std::string_view a_contents = "The contents of a.txt";
    std::string_view b_contents = "The contents of b.txt";
    {
        auto writer = createArchiveWriter(getPathToArchive(), std::make_unique<WriteBufferFromString>(archive_in_memory));
        {
            auto out = writer->writeFile("a.txt");
            writeString(a_contents, *out);
            out->finalize();
        }
        {
            auto out = writer->writeFile("b.txt");
            writeString(b_contents, *out);
            out->finalize();
        }
        writer->finalize();
    }

    /// The created archive is really in memory.
    ASSERT_FALSE(fs::exists(getPathToArchive()));

    /// Read the archive.
    auto read_archive_func
        = [&]() -> std::unique_ptr<SeekableReadBuffer> { return std::make_unique<ReadBufferFromString>(archive_in_memory); };
    auto reader = createArchiveReader(getPathToArchive(), read_archive_func, archive_in_memory.size());

    ASSERT_TRUE(reader->fileExists("a.txt"));
    ASSERT_TRUE(reader->fileExists("b.txt"));

    EXPECT_EQ(reader->getFileInfo("a.txt").uncompressed_size, a_contents.size());
    EXPECT_EQ(reader->getFileInfo("b.txt").uncompressed_size, b_contents.size());

    {
        auto in = reader->readFile("a.txt", /*throw_on_not_found=*/true);
        String str;
        readStringUntilEOF(str, *in);
        EXPECT_EQ(str, a_contents);
    }

    {
        auto in = reader->readFile("b.txt", /*throw_on_not_found=*/true);
        String str;
        readStringUntilEOF(str, *in);
        EXPECT_EQ(str, b_contents);
    }

    {
        /// Read a.txt again.
        auto in = reader->readFile("a.txt", /*throw_on_not_found=*/true);
        String str;
        readStringUntilEOF(str, *in);
        EXPECT_EQ(str, a_contents);
    }
}


TEST_P(ArchiveReaderAndWriterTest, ManyFilesInMemory)
{
    String archive_in_memory;
    int files = 1000;
    size_t times = 1;
    /// Make an archive.
    {
        auto writer = createArchiveWriter(getPathToArchive(), std::make_unique<WriteBufferFromString>(archive_in_memory));
        {
            for (int i = 0; i < files; i++)
            {
                auto filename = fmt::format("{}.txt", i);
                auto contents = fmt::format("The contents of {}.txt", i);
                auto out = writer->writeFile(filename, times * contents.size());
                for (int j = 0; j < times; j++)
                    writeString(contents, *out);
                out->finalize();
            }
        }
        writer->finalize();
    }

    /// The created archive is really in memory.
    ASSERT_FALSE(fs::exists(getPathToArchive()));

    /// Read the archive.
    auto read_archive_func
        = [&]() -> std::unique_ptr<SeekableReadBuffer> { return std::make_unique<ReadBufferFromString>(archive_in_memory); };
    auto reader = createArchiveReader(getPathToArchive(), read_archive_func, archive_in_memory.size());

    for (int i = 0; i < files; i++)
    {
        auto filename = fmt::format("{}.txt", i);
        auto contents = fmt::format("The contents of {}.txt", i);
        ASSERT_TRUE(reader->fileExists(filename));
        EXPECT_EQ(reader->getFileInfo(filename).uncompressed_size, times * contents.size());

        {
            auto in = reader->readFile(filename, /*throw_on_not_found=*/true);
            for (int j = 0; j < times; j++)
                ASSERT_TRUE(checkString(String(contents), *in));
        }
    }
}

TEST_P(ArchiveReaderAndWriterTest, Password)
{
    auto writer = createArchiveWriter(getPathToArchive());
    //don't support passwords for tar archives
    if (getPathToArchive().ends_with(".tar") || getPathToArchive().ends_with(".tar.gz") || getPathToArchive().ends_with(".tar.bz2")
        || getPathToArchive().ends_with(".tar.lzma") || getPathToArchive().ends_with(".tar.zst") || getPathToArchive().ends_with(".tar.xz"))
    {
        expectException(
            ErrorCodes::NOT_IMPLEMENTED,
            "Setting a password is not currently supported for libarchive",
            [&] { writer->setPassword("a.txt"); });
        writer->finalize();
    }
    else
    {
        /// Make an archive.
        std::string_view contents = "The contents of a.txt";
        {
            writer->setPassword("Qwe123");
            {
                auto out = writer->writeFile("a.txt");
                writeString(contents, *out);
                out->finalize();
            }
            writer->finalize();
        }

        /// Read the archive.
        auto reader = createArchiveReader(getPathToArchive());

        /// Try to read without a password.
        expectException(
            ErrorCodes::CANNOT_UNPACK_ARCHIVE, "Password is required", [&] { reader->readFile("a.txt", /*throw_on_not_found=*/true); });

        {
            /// Try to read with a wrong password.
            reader->setPassword("123Qwe");
            expectException(
                ErrorCodes::CANNOT_UNPACK_ARCHIVE, "Wrong password", [&] { reader->readFile("a.txt", /*throw_on_not_found=*/true); });
        }

        {
            /// Reading with the right password is successful.
            reader->setPassword("Qwe123");
            auto in = reader->readFile("a.txt", /*throw_on_not_found=*/true);
            String str;
            readStringUntilEOF(str, *in);
            EXPECT_EQ(str, contents);
        }
    }
}


TEST_P(ArchiveReaderAndWriterTest, ArchiveNotExist)
{
    expectException(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "Couldn't open", [&] { createArchiveReader(getPathToArchive()); });
}


TEST_P(ArchiveReaderAndWriterTest, ManyFilesOnDisk)
{
    int files = 1000;
    size_t times = 1;
    /// Make an archive.
    {
        auto writer = createArchiveWriter(getPathToArchive());
        {
            for (int i = 0; i < files; i++)
            {
                auto filename = fmt::format("{}.txt", i);
                auto contents = fmt::format("The contents of {}.txt", i);
                auto out = writer->writeFile(filename, times * contents.size());
                for (int j = 0; j < times; j++)
                    writeString(contents, *out);
                out->finalize();
            }
        }
        writer->finalize();
    }

    /// The created archive is really in memory.
    ASSERT_TRUE(fs::exists(getPathToArchive()));

    /// Read the archive.
    auto reader = createArchiveReader(getPathToArchive());

    for (int i = 0; i < files; i++)
    {
        auto filename = fmt::format("{}.txt", i);
        auto contents = fmt::format("The contents of {}.txt", i);
        ASSERT_TRUE(reader->fileExists(filename));
        EXPECT_EQ(reader->getFileInfo(filename).uncompressed_size, times * contents.size());

        {
            auto in = reader->readFile(filename, /*throw_on_not_found=*/true);
            for (int j = 0; j < times; j++)
                ASSERT_TRUE(checkString(String(contents), *in));
        }
    }
}

TEST(TarArchiveReaderTest, FileExists)
{
    String archive_path = "archive.tar";
    String filename = "file.txt";
    String contents = "test";
    bool created = createArchiveWithFiles<ArchiveType::Tar>(archive_path, {{filename, contents}});
    EXPECT_EQ(created, true);
    auto reader = createArchiveReader(archive_path);
    EXPECT_EQ(reader->fileExists(filename), true);
    fs::remove(archive_path);
}

TEST(TarArchiveReaderTest, ReadFile)
{
    String archive_path = "archive.tar";
    String filename = "file.txt";
    String contents = "test";
    bool created = createArchiveWithFiles<ArchiveType::Tar>(archive_path, {{filename, contents}});
    EXPECT_EQ(created, true);
    auto reader = createArchiveReader(archive_path);
    auto in = reader->readFile(filename, /*throw_on_not_found=*/true);
    String str;
    readStringUntilEOF(str, *in);
    EXPECT_EQ(str, contents);
    fs::remove(archive_path);
}

TEST(TarArchiveReaderTest, ReadTwoFiles)
{
    String archive_path = "archive.tar";
    String file1 = "file1.txt";
    String contents1 = "test1";
    String file2 = "file2.txt";
    String contents2 = "test2";
    bool created = createArchiveWithFiles<ArchiveType::Tar>(archive_path, {{file1, contents1}, {file2, contents2}});
    EXPECT_EQ(created, true);
    auto reader = createArchiveReader(archive_path);
    EXPECT_EQ(reader->fileExists(file1), true);
    EXPECT_EQ(reader->fileExists(file2), true);
    auto in = reader->readFile(file1, /*throw_on_not_found=*/true);
    String str;
    readStringUntilEOF(str, *in);
    EXPECT_EQ(str, contents1);
    in = reader->readFile(file2, /*throw_on_not_found=*/true);

    readStringUntilEOF(str, *in);
    EXPECT_EQ(str, contents2);
    fs::remove(archive_path);
}


TEST(TarArchiveReaderTest, CheckFileInfo)
{
    String archive_path = "archive.tar";
    String filename = "file.txt";
    String contents = "test";
    bool created = createArchiveWithFiles<ArchiveType::Tar>(archive_path, {{filename, contents}});
    EXPECT_EQ(created, true);
    auto reader = createArchiveReader(archive_path);
    auto info = reader->getFileInfo(filename);
    EXPECT_EQ(info.uncompressed_size, contents.size());
    EXPECT_GT(info.compressed_size, 0);
    fs::remove(archive_path);
}

TEST(TarArchiveReaderAndWriterTest, BufferSizeLimitExceededUnknownContentsSize)
{
    thread_local_rng.seed(42);

    String archive_path = "archive.tar";
    String file_path = "a.txt";
    std::string contents = getRandomASCIIString(1025);
    {
        auto writer = createArchiveWriter(
            archive_path,
            /*archive_write_buffer_*/ nullptr,
            /*buf_size_*/ 1024,
            /*adaptive_buffer_max_size_*/ 1024);
        {
            auto out = writer->writeFile(file_path);
            EXPECT_THROW(writeString(contents, *out), DB::Exception);
        }
        writer->finalize();
    }
}

TEST(TarArchiveReaderAndWriterTest, SmallBufferContentsSizeSet)
{
    thread_local_rng.seed(42);

    String archive_path = "archive.tar";
    String file_path = "a.txt";
    std::string contents = getRandomASCIIString(1025);
    {
        auto writer = createArchiveWriter(
            archive_path,
            /*archive_write_buffer_*/ nullptr,
            /*buf_size_*/ 1024,
            /*adaptive_buffer_max_size_*/ 1024);
        {
            auto out = writer->writeFile(file_path, contents.size());
            writeString(contents, *out);
            out->finalize();
        }
        writer->finalize();
    }
    auto reader = createArchiveReader(archive_path);

    ASSERT_TRUE(reader->fileExists(file_path));

    auto file_info = reader->getFileInfo(file_path);
    EXPECT_EQ(file_info.uncompressed_size, contents.size());
    {
        auto in = reader->readFile(file_path, /*throw_on_not_found=*/true);
        String str;
        readStringUntilEOF(str, *in);
        EXPECT_EQ(str, contents);
    }
}

TEST(TarArchiveReaderAndWriterTest, AdaptiveBuffer)
{
    thread_local_rng.seed(42);

    String archive_path = "archive.tar";
    String file_path = "a.txt";
    std::string contents = getRandomASCIIString(2049);
    {
        auto writer = createArchiveWriter(
            archive_path,
            /*archive_write_buffer_*/ nullptr,
            /*buf_size_*/ 1024,
            /*adaptive_buffer_max_size_*/ 4096);
        {
            auto out = writer->writeFile(file_path);
            writeString(contents, *out);
            out->finalize();
        }
        writer->finalize();
    }
    auto reader = createArchiveReader(archive_path);

    ASSERT_TRUE(reader->fileExists(file_path));

    auto file_info = reader->getFileInfo(file_path);
    EXPECT_EQ(file_info.uncompressed_size, contents.size());
    {
        auto in = reader->readFile(file_path, /*throw_on_not_found=*/true);
        String str;
        readStringUntilEOF(str, *in);
        EXPECT_EQ(str, contents);
    }
}

TEST(TarArchiveReaderAndWriterTest, AdaptiveBufferPowerOfTwoSize)
{
    thread_local_rng.seed(42);

    String archive_path = "archive.tar";
    String file_path = "a.txt";
    std::string contents = getRandomASCIIString(2048);
    {
        auto writer = createArchiveWriter(
            archive_path,
            /*archive_write_buffer_*/ nullptr,
            /*buf_size_*/ 1024,
            /*adaptive_buffer_max_size_*/ 4096);
        {
            auto out = writer->writeFile(file_path);
            writeString(contents, *out);
            out->finalize();
        }
        writer->finalize();
    }
    auto reader = createArchiveReader(archive_path);

    ASSERT_TRUE(reader->fileExists(file_path));

    auto file_info = reader->getFileInfo(file_path);
    EXPECT_EQ(file_info.uncompressed_size, contents.size());
    {
        auto in = reader->readFile(file_path, /*throw_on_not_found=*/true);
        String str;
        readStringUntilEOF(str, *in);
        EXPECT_EQ(str, contents);
    }
}

TEST(TarArchiveReaderAndWriterTest, AdaptiveBufferMaxCapacity)
{
    thread_local_rng.seed(42);

    String archive_path = "archive.tar";
    String file_path = "a.txt";
    std::string contents = getRandomASCIIString(4096);
    {
        auto writer = createArchiveWriter(
            archive_path,
            /*archive_write_buffer_*/ nullptr,
            /*buf_size_*/ 1024,
            /*adaptive_buffer_max_size_*/ 4096);
        {
            auto out = writer->writeFile(file_path);
            writeString(contents, *out);
            out->finalize();
        }
        writer->finalize();
    }
    auto reader = createArchiveReader(archive_path);

    ASSERT_TRUE(reader->fileExists(file_path));

    auto file_info = reader->getFileInfo(file_path);
    EXPECT_EQ(file_info.uncompressed_size, contents.size());
    {
        auto in = reader->readFile(file_path, /*throw_on_not_found=*/true);
        String str;
        readStringUntilEOF(str, *in);
        EXPECT_EQ(str, contents);
    }
}

TEST(TarArchiveReaderAndWriterTest, EmptyFileWithKnownSize)
{
    /// This test exercises the code path where writeFile(filename, size) is called
    /// with size=0 and no data is written. Previously, expected_size was uninitialized
    /// in this case, causing a MSan use-of-uninitialized-value in closeFile.
    String archive_path = "archive.tar";
    {
        auto writer = createArchiveWriter(archive_path);
        {
            auto out = writer->writeFile("empty.txt", 0);
            out->finalize();
        }
        {
            auto out = writer->writeFile("non_empty.txt", 4);
            writeString("test", *out);
            out->finalize();
        }
        writer->finalize();
    }
    /// The empty file won't appear in the archive because writeEntry is only called
    /// when data is actually written. The important thing is that finalizing the empty
    /// file's buffer does not trigger any undefined behavior (MSan).
    auto reader = createArchiveReader(archive_path);
    ASSERT_FALSE(reader->fileExists("empty.txt"));
    ASSERT_TRUE(reader->fileExists("non_empty.txt"));
    {
        auto in = reader->readFile("non_empty.txt", /*throw_on_not_found=*/true);
        String str;
        readStringUntilEOF(str, *in);
        EXPECT_EQ(str, "test");
    }
    fs::remove(archive_path);
}

TEST(SevenZipArchiveReaderTest, FileExists)
{
    String archive_path = "archive.7z";
    String filename = "file.txt";
    String contents = "test";
    bool created = createArchiveWithFiles<ArchiveType::SevenZip>(archive_path, {{filename, contents}});
    EXPECT_EQ(created, true);
    auto reader = createArchiveReader(archive_path);
    EXPECT_EQ(reader->fileExists(filename), true);
    fs::remove(archive_path);
}

TEST(SevenZipArchiveReaderTest, ReadFile)
{
    String archive_path = "archive.7z";
    String filename = "file.txt";
    String contents = "test";
    bool created = createArchiveWithFiles<ArchiveType::SevenZip>(archive_path, {{filename, contents}});
    EXPECT_EQ(created, true);
    auto reader = createArchiveReader(archive_path);
    auto in = reader->readFile(filename, /*throw_on_not_found=*/true);
    String str;
    readStringUntilEOF(str, *in);
    EXPECT_EQ(str, contents);
    fs::remove(archive_path);
}

TEST(SevenZipArchiveReaderTest, CheckFileInfo)
{
    String archive_path = "archive.7z";
    String filename = "file.txt";
    String contents = "test";
    bool created = createArchiveWithFiles<ArchiveType::SevenZip>(archive_path, {{filename, contents}});
    EXPECT_EQ(created, true);
    auto reader = createArchiveReader(archive_path);
    auto info = reader->getFileInfo(filename);
    EXPECT_EQ(info.uncompressed_size, contents.size());
    EXPECT_GT(info.compressed_size, 0);
    fs::remove(archive_path);
}

TEST(SevenZipArchiveReaderTest, ReadTwoFiles)
{
    String archive_path = "archive.7z";
    String file1 = "file1.txt";
    String contents1 = "test1";
    String file2 = "file2.txt";
    String contents2 = "test2";
    bool created = createArchiveWithFiles<ArchiveType::SevenZip>(archive_path, {{file1, contents1}, {file2, contents2}});
    EXPECT_EQ(created, true);
    auto reader = createArchiveReader(archive_path);
    EXPECT_EQ(reader->fileExists(file1), true);
    EXPECT_EQ(reader->fileExists(file2), true);
    auto in = reader->readFile(file1, /*throw_on_not_found=*/true);
    String str;
    readStringUntilEOF(str, *in);
    EXPECT_EQ(str, contents1);
    in = reader->readFile(file2, /*throw_on_not_found=*/true);

    readStringUntilEOF(str, *in);
    EXPECT_EQ(str, contents2);
    fs::remove(archive_path);
}

TEST(SevenZipArchiveReaderTest, ReadFromReadBuffer)
{
    /// Create a 7z archive on disk, then read it into memory and verify
    /// that reading via ReadArchiveFunction works (simulates object storage).
    String archive_path = "archive_stream.7z";
    String file1 = "file1.txt";
    String contents1 = "hello from 7z stream";
    String file2 = "dir/file2.txt";
    String contents2 = "second file in 7z";
    bool created = createArchiveWithFiles<ArchiveType::SevenZip>(archive_path, {{file1, contents1}, {file2, contents2}});
    EXPECT_EQ(created, true);

    /// Read the archive file into a string to simulate in-memory / object storage access.
    String archive_in_memory;
    {
        ReadBufferFromFile buf(archive_path);
        readStringUntilEOF(archive_in_memory, buf);
    }
    fs::remove(archive_path);

    /// Create reader using ReadArchiveFunction (same path as S3/object storage).
    auto read_archive_func
        = [&]() -> std::unique_ptr<SeekableReadBuffer> { return std::make_unique<ReadBufferFromString>(archive_in_memory); };
    auto reader = createArchiveReader(archive_path, read_archive_func, archive_in_memory.size());

    ASSERT_TRUE(reader->fileExists(file1));
    ASSERT_TRUE(reader->fileExists(file2));

    {
        auto in = reader->readFile(file1, /*throw_on_not_found=*/true);
        String str;
        readStringUntilEOF(str, *in);
        EXPECT_EQ(str, contents1);
    }

    {
        auto in = reader->readFile(file2, /*throw_on_not_found=*/true);
        String str;
        readStringUntilEOF(str, *in);
        EXPECT_EQ(str, contents2);
    }

    /// Test getAllFiles.
    auto files = reader->getAllFiles();
    EXPECT_EQ(files.size(), 2);
}


/// A WriteBuffer that throws after a specified number of bytes, simulating a disk-full condition.
class ThrowAfterNBytesWriteBuffer : public WriteBufferFromFileBase
{
public:
    explicit ThrowAfterNBytesWriteBuffer(size_t throw_after_bytes_)
        : WriteBufferFromFileBase(4096, nullptr, 0)
        , throw_after_bytes(throw_after_bytes_)
    {
    }

    void sync() override { }
    std::string getFileName() const override { return "ThrowAfterNBytesWriteBuffer"; }

private:
    void nextImpl() override
    {
        size_t to_write = offset();
        if (bytes_written + to_write > throw_after_bytes)
            throw Exception(ErrorCodes::CANNOT_PACK_ARCHIVE, "Simulated disk full error after {} bytes", bytes_written);
        bytes_written += to_write;
    }

    size_t throw_after_bytes;
    size_t bytes_written = 0;
};


/// Test that write errors in the underlying buffer during archive creation produce
/// a proper exception instead of std::terminate (which happens if C++ exceptions
/// propagate through C library code like libarchive).
TEST_P(ArchiveReaderAndWriterTest, WriteErrorProducesException)
{
    /// Fail during compression, before `finalize`, so LeakSanitizer checks cleanup of fatal writers.
    auto failing_buffer = std::make_unique<ThrowAfterNBytesWriteBuffer>(1024);
    auto writer = createArchiveWriter(getPathToArchive(), std::move(failing_buffer));

    auto out = writer->writeFile("a.txt");
    /// Write enough random (incompressible) data to trigger the underlying buffer flush failure.
    /// Using random data ensures that compressed formats (bz2, lzma, zst, xz) also exceed
    /// the byte threshold, since repetitive data compresses to nearly nothing.
    String large_content = getRandomASCIIString(1024 * 1024);
    EXPECT_THROW(
        {
            writeString(large_content, *out);
            out->finalize();
            writer->finalize();
        },
        Exception);

    /// Clean up after the expected exception: the writer was not finalized,
    /// so we must cancel it to avoid the chassert in the destructor.
    out.reset();
    writer->cancel();
}


/// A `SeekableReadBuffer` that wraps another buffer but raises `CANNOT_SEEK_THROUGH_FILE`
/// on the second seek. This mimics `ReadBufferFromS3` with `restricted_seek = true`,
/// which throws once a GET stream has been started and a subsequent backward seek is needed.
class SeekFailingReadBuffer : public SeekableReadBuffer
{
public:
    explicit SeekFailingReadBuffer(const String & data_)
        : SeekableReadBuffer(nullptr, 0)
        , data(data_)
    {
    }

    off_t seek(off_t off, int whence) override
    {
        if (whence != SEEK_SET)
            throw Exception(ErrorCodes::CANNOT_SEEK_THROUGH_FILE, "Only SEEK_SET allowed");

        ++seek_count;
        /// Allow the first seek (which precedes any read), then refuse the seeks
        /// that follow the first nextImpl().
        if (seek_count > 1 && read_count > 0)
            throw Exception(
                ErrorCodes::CANNOT_SEEK_THROUGH_FILE,
                "Seek is allowed only before first read attempt from the buffer");

        if (off < 0 || static_cast<size_t>(off) > data.size())
            throw Exception(ErrorCodes::CANNOT_SEEK_THROUGH_FILE, "Seek out of bounds");

        pos = nullptr;
        working_buffer = Buffer(nullptr, nullptr);
        position_in_file = off;
        return off;
    }

    off_t getPosition() override
    {
        return static_cast<off_t>(position_in_file) - available();
    }

    bool nextImpl() override
    {
        if (position_in_file >= data.size())
            return false;
        ++read_count;
        size_t avail = data.size() - position_in_file;
        size_t to_read = std::min<size_t>(avail, 1024);
        buf.resize(to_read);
        std::copy(data.begin() + position_in_file, data.begin() + position_in_file + to_read, buf.begin());
        BufferBase::set(buf.data(), to_read, 0);
        position_in_file += to_read;
        return true;
    }

private:
    const String & data;
    std::vector<char> buf;
    size_t position_in_file = 0;
    size_t seek_count = 0;
    size_t read_count = 0;
};


/// Reproducer for https://github.com/ClickHouse/ClickHouse/issues/104681.
///
/// When the buffer of the archive throws (here: a backward seek into S3 with
/// `restricted_seek = true`), the original exception (`CANNOT_SEEK_THROUGH_FILE`)
/// must surface with its code instead of an unhelpful `Couldn't unpack zip archive` error.
///
/// Opening the archive and listing its files takes one seek to the tail of the archive,
/// where the central directory is, so they work even with such a buffer.
/// Reading a file after that needs another seek, which fails.
TEST(ZipArchiveReaderTest, RethrowsSeekException)
{
    String archive_in_memory;
    {
        auto writer = createArchiveWriter("archive.zip", std::make_unique<WriteBufferFromString>(archive_in_memory));
        for (int i = 0; i < 4; ++i)
        {
            auto out = writer->writeFile(fmt::format("file{}.txt", i));
            writeString(getRandomASCIIString(64), *out);
            out->finalize();
        }
        writer->finalize();
    }

    auto read_archive_func
        = [&]() -> std::unique_ptr<SeekableReadBuffer> { return std::make_unique<SeekFailingReadBuffer>(archive_in_memory); };

    auto reader = createArchiveReader("archive.zip", read_archive_func, archive_in_memory.size());
    EXPECT_EQ(reader->getAllFiles(), (Strings{"file0.txt", "file1.txt", "file2.txt", "file3.txt"}));
    EXPECT_TRUE(reader->fileExists("file3.txt"));
    EXPECT_EQ(reader->getFileInfo("file3.txt").uncompressed_size, 64);

    try
    {
        auto in = reader->readFile("file0.txt", /*throw_on_not_found=*/true);
        String content;
        readStringUntilEOF(content, *in);
        FAIL() << "Expected exception was not thrown";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::CANNOT_SEEK_THROUGH_FILE)
            << "Underlying CANNOT_SEEK_THROUGH_FILE must surface with its code, got: " << e.displayText();
    }
}


/// A file that is stored without compression can be read from any position.
/// The read buffer of the archive on disk has data around the local header of the file,
/// so a seek to a position near the beginning of the file is done inside of that data.
TEST(ZipArchiveReaderTest, SeekInStoredFileOnDisk)
{
    Poco::TemporaryFile temp_folder;
    fs::create_directories(temp_folder.path());
    const String path_to_archive = temp_folder.path() + "/archive.zip";

    String data(3 * DBMS_DEFAULT_BUFFER_SIZE + 12345, 0);
    for (size_t i = 0; i < data.size(); ++i)
        data[i] = static_cast<char>('a' + (i * 7 + i / 1000) % 26);

    {
        auto writer = createArchiveWriter(path_to_archive);
        writer->setCompression("store", 0);
        {
            auto out = writer->writeFile("small.bin");
            writeString("0123456789", *out);
            out->finalize();
        }
        {
            auto out = writer->writeFile("file.bin");
            writeString(data, *out);
            out->finalize();
        }
        writer->finalize();
    }

    auto reader = createArchiveReader(path_to_archive);

    /// Reads a few bytes at the current position, which must be `offset`.
    auto check_read = [&](ReadBufferFromFileBase & in, off_t offset)
    {
        ASSERT_EQ(in.getPosition(), offset);
        String piece(std::min<size_t>(100, data.size() - offset), 0);
        ASSERT_EQ(in.read(piece.data(), piece.size()), piece.size());
        EXPECT_EQ(piece, data.substr(offset, piece.size()));
        EXPECT_EQ(in.getPosition(), static_cast<off_t>(offset + piece.size()));
    };

    const off_t buffer_size = DBMS_DEFAULT_BUFFER_SIZE;
    for (off_t first_offset : {off_t(1), off_t(1000), buffer_size + 17, static_cast<off_t>(data.size()) - 50})
    {
        /// A seek before the first read.
        auto in = reader->readFile("file.bin", /*throw_on_not_found=*/true);
        EXPECT_EQ(in->seek(first_offset, SEEK_SET), first_offset);
        check_read(*in, first_offset);

        /// Two seeks in a row, without reading between them.
        EXPECT_EQ(in->seek(2 * buffer_size + 5, SEEK_SET), 2 * buffer_size + 5);
        EXPECT_EQ(in->seek(3, SEEK_SET), 3);
        check_read(*in, 3);

        /// A relative seek, and reading up to the end of the file.
        const off_t position = in->getPosition();
        EXPECT_EQ(in->seek(buffer_size, SEEK_CUR), position + buffer_size);
        String rest;
        readStringUntilEOF(rest, *in);
        EXPECT_EQ(rest, data.substr(position + buffer_size));
    }

    /// The other file is intact.
    auto in = reader->readFile("small.bin", /*throw_on_not_found=*/true);
    EXPECT_EQ(in->seek(4, SEEK_SET), 4);
    String rest;
    readStringUntilEOF(rest, *in);
    EXPECT_EQ(rest, "456789");
}


TEST(ZipArchiveReaderTest, SeekCurOutsideWorkingBufferUsesLogicalPosition)
{
    String archive_in_memory;
    {
        auto writer = createArchiveWriter("archive.zip", std::make_unique<WriteBufferFromString>(archive_in_memory));
        writer->setCompression("store", 0);

        auto out = writer->writeFile("file.bin");
        String data(3 * DBMS_DEFAULT_BUFFER_SIZE, 0);
        for (size_t i = 0; i < data.size(); ++i)
            data[i] = 'a' + i % 26;
        writeString(data, *out);
        out->finalize();
        writer->finalize();
    }

    auto read_archive_func
        = [&]() -> std::unique_ptr<SeekableReadBuffer> { return std::make_unique<ReadBufferFromString>(archive_in_memory); };
    auto reader = createArchiveReader("archive.zip", read_archive_func, archive_in_memory.size());
    auto in = reader->readFile("file.bin", /*throw_on_not_found=*/true);

    /// Fill the working buffer, but consume only part of it.
    in->ignore(100);

    const off_t relative_offset = DBMS_DEFAULT_BUFFER_SIZE + 100;
    const off_t expected_position = 100 + relative_offset;
    EXPECT_EQ(in->seek(relative_offset, SEEK_CUR), expected_position);

    /// Without `resetWorkingBuffer`, the next read returns stale bytes from the old position.
    char c = 0;
    readChar(c, *in);
    EXPECT_EQ(c, static_cast<char>('a' + expected_position % 26));
    EXPECT_EQ(in->getPosition(), expected_position + 1);
}


/// A seek inside of the data that the buffer already has, while the file is read from the beginning.
/// The size and the checksum are calculated of what is given out to the buffer, whatever part of it is read then,
/// so they are still verified at the end of the file, and they match.
TEST(ZipArchiveReaderTest, SeekInsideBufferWhileReadingSequentially)
{
    const String data = "0123456789abcdefghijklmnopqrstuvwxyz";

    for (const char * method : {"store", "deflate"})
    {
        SCOPED_TRACE(method);

        String archive_in_memory;
        {
            auto writer = createArchiveWriter("archive.zip", std::make_unique<WriteBufferFromString>(archive_in_memory));
            writer->setCompression(method, IArchiveWriter::kDefaultCompressionLevel);
            auto out = writer->writeFile("file.txt");
            writeString(data, *out);
            out->finalize();
            writer->finalize();
        }

        auto read_archive_func
            = [&]() -> std::unique_ptr<SeekableReadBuffer> { return std::make_unique<ReadBufferFromString>(archive_in_memory); };
        auto reader = createArchiveReader("archive.zip", read_archive_func, archive_in_memory.size());
        auto in = reader->readFile("file.txt", /*throw_on_not_found=*/true);

        String piece(10, 0);
        ASSERT_EQ(in->read(piece.data(), 10), 10);
        EXPECT_EQ(piece, data.substr(0, 10));

        /// Back.
        EXPECT_EQ(in->seek(2, SEEK_SET), 2);
        ASSERT_EQ(in->read(piece.data(), 5), 5);
        EXPECT_EQ(piece.substr(0, 5), data.substr(2, 5));

        /// Forward.
        EXPECT_EQ(in->seek(3, SEEK_CUR), 10);

        String rest;
        readStringUntilEOF(rest, *in);
        EXPECT_EQ(rest, data.substr(10));
        EXPECT_TRUE(in->eof());

        /// The whole file again, with a seek to the beginning: the file of the method `store` can be read from any position.
        if (std::string_view(method) == "store")
        {
            EXPECT_EQ(in->seek(0, SEEK_SET), 0);
            readStringUntilEOF(rest, *in);
            EXPECT_EQ(rest, data);
        }
    }
}


/// The checksum of a file is of the whole file: it is verified when the file is read from the beginning to the end.
/// A file of the method `store` can be read from the middle, and what is read this way is not verified,
/// but a seek to the beginning starts the reading and the verification anew.
TEST(ZipArchiveReaderTest, ChecksumOfStoredFileAfterSeek)
{
    const String data = "0123456789abcdefghijklmnopqrstuvwxyz";

    String archive_in_memory;
    {
        auto writer = createArchiveWriter("archive.zip", std::make_unique<WriteBufferFromString>(archive_in_memory));
        writer->setCompression("store", IArchiveWriter::kDefaultCompressionLevel);
        auto out = writer->writeFile("file.txt");
        writeString(data, *out);
        out->finalize();
        writer->finalize();
    }

    auto read_archive_func
        = [&]() -> std::unique_ptr<SeekableReadBuffer> { return std::make_unique<ReadBufferFromString>(archive_in_memory); };

    auto expect_checksum_mismatch = [](ReadBuffer & in)
    {
        try
        {
            String content;
            readStringUntilEOF(content, in);
            FAIL() << "Expected exception was not thrown, the data is read: " << content;
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::CANNOT_UNPACK_ARCHIVE) << e.displayText();
            EXPECT_TRUE(e.message().contains("Checksum mismatch")) << e.displayText();
        }
    };

    /// A seek before anything is read, so it is not a seek inside of the buffer.
    auto read_from_the_middle = [&](ReadBufferFromFileBase & in)
    {
        EXPECT_EQ(in.seek(10, SEEK_SET), 10);
        String rest;
        readStringUntilEOF(rest, in);
        EXPECT_EQ(rest, data.substr(10));
        EXPECT_EQ(in.seek(0, SEEK_SET), 0);
    };

    {
        auto reader = createArchiveReader("archive.zip", read_archive_func, archive_in_memory.size());
        auto in = reader->readFile("file.txt", /*throw_on_not_found=*/true);
        read_from_the_middle(*in);

        String content;
        readStringUntilEOF(content, *in);
        EXPECT_EQ(content, data);
        EXPECT_TRUE(in->eof());
    }

    /// Change the checksum in the central directory: it is at the offset 16 of the record of the file.
    const size_t central_record = archive_in_memory.rfind("PK\x01\x02");
    ASSERT_NE(central_record, String::npos);
    archive_in_memory[central_record + 16] ^= 0x55;

    auto reader = createArchiveReader("archive.zip", read_archive_func, archive_in_memory.size());

    {
        auto in = reader->readFile("file.txt", /*throw_on_not_found=*/true);
        expect_checksum_mismatch(*in);
    }

    {
        auto in = reader->readFile("file.txt", /*throw_on_not_found=*/true);
        read_from_the_middle(*in);
        expect_checksum_mismatch(*in);
    }

    /// The same, when the beginning of the file is in the buffer at the time of the seek to it.
    {
        auto in = reader->readFile("file.txt", /*throw_on_not_found=*/true);
        EXPECT_EQ(in->seek(10, SEEK_SET), 10);
        char c = 0;
        ASSERT_EQ(in->read(&c, 1), 1);
        EXPECT_EQ(c, data[10]);
        EXPECT_EQ(in->seek(0, SEEK_SET), 0);
        expect_checksum_mismatch(*in);
    }
}


/// A `SeekableReadBuffer` whose callbacks can be switched into a failing mode AFTER the
/// archive has been opened. The flag is held by an externally-owned `shared_ptr` so the
/// test can flip it between the successful open and the first post-open callback.
class SwitchableFailingReadBuffer : public SeekableReadBuffer
{
public:
    SwitchableFailingReadBuffer(const String & data_, std::shared_ptr<std::atomic<bool>> fail_flag_)
        : SeekableReadBuffer(nullptr, 0)
        , data(data_)
        , fail_flag(std::move(fail_flag_))
    {
    }

    off_t seek(off_t off, int whence) override
    {
        if (fail_flag->load())
            throw Exception(ErrorCodes::CANNOT_SEEK_THROUGH_FILE, "Forced post-open seek failure");
        if (whence != SEEK_SET)
            throw Exception(ErrorCodes::CANNOT_SEEK_THROUGH_FILE, "Only SEEK_SET allowed");
        if (off < 0 || static_cast<size_t>(off) > data.size())
            throw Exception(ErrorCodes::CANNOT_SEEK_THROUGH_FILE, "Seek out of bounds");

        pos = nullptr;
        working_buffer = Buffer(nullptr, nullptr);
        position_in_file = off;
        return off;
    }

    off_t getPosition() override
    {
        return static_cast<off_t>(position_in_file) - available();
    }

    bool nextImpl() override
    {
        if (fail_flag->load())
            throw Exception(ErrorCodes::CANNOT_SEEK_THROUGH_FILE, "Forced post-open read failure");
        if (position_in_file >= data.size())
            return false;
        size_t avail = data.size() - position_in_file;
        size_t to_read = std::min<size_t>(avail, 1024);
        buf.resize(to_read);
        std::copy(data.begin() + position_in_file, data.begin() + position_in_file + to_read, buf.begin());
        BufferBase::set(buf.data(), to_read, 0);
        position_in_file += to_read;
        return true;
    }

private:
    const String & data;
    std::shared_ptr<std::atomic<bool>> fail_flag;
    std::vector<char> buf;
    size_t position_in_file = 0;
};


/// The buffer of the archive starts to fail after the archive is opened: the exception
/// must surface with its code from reading a file.
TEST(ZipArchiveReaderTest, RethrowsExceptionAfterOpenSucceeded)
{
    String archive_in_memory;
    {
        auto writer = createArchiveWriter("archive.zip", std::make_unique<WriteBufferFromString>(archive_in_memory));
        auto out = writer->writeFile("file.txt");
        /// Make the content large enough that reading it back requires several reads
        /// of the archive after open has completed.
        writeString(getRandomASCIIString(16 * 1024), *out);
        out->finalize();
        writer->finalize();
    }

    auto fail_flag = std::make_shared<std::atomic<bool>>(false);
    auto read_archive_func = [&]() -> std::unique_ptr<SeekableReadBuffer>
    { return std::make_unique<SwitchableFailingReadBuffer>(archive_in_memory, fail_flag); };

    /// Step 1: open the archive normally.
    auto reader = createArchiveReader("archive.zip", read_archive_func, archive_in_memory.size());
    EXPECT_TRUE(reader->fileExists("file.txt"));

    /// Step 2: flip the buffer into failure mode and read a file.
    fail_flag->store(true);

    try
    {
        auto in = reader->readFile("file.txt", /*throw_on_not_found=*/true);
        String content;
        readStringUntilEOF(content, *in);
        FAIL() << "Expected exception was not thrown";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::CANNOT_SEEK_THROUGH_FILE)
            << "Underlying CANNOT_SEEK_THROUGH_FILE must surface with its code, got: " << e.displayText();
    }
}


/// A `SeekableReadBuffer` whose seeks always succeed but whose reads fail while a flag is
/// set. A read failure goes through `ReadBuffer::next()`, which calls `cancel()` on this
/// buffer (setting the terminal `canceled` flag) and rethrows -- exactly how a mid-stream
/// read failure poisons the underlying archive buffer in production. `seek()` never sets
/// `canceled`, so failing on read (not seek) is what reproduces the bug of the pooled streams.
class ReadFailingReadBuffer : public SeekableReadBuffer
{
public:
    ReadFailingReadBuffer(const String & data_, std::shared_ptr<std::atomic<bool>> fail_flag_)
        : SeekableReadBuffer(nullptr, 0)
        , data(data_)
        , fail_flag(std::move(fail_flag_))
    {
    }

    off_t seek(off_t off, int whence) override
    {
        if (whence != SEEK_SET)
            throw Exception(ErrorCodes::CANNOT_SEEK_THROUGH_FILE, "Only SEEK_SET allowed");
        if (off < 0 || static_cast<size_t>(off) > data.size())
            throw Exception(ErrorCodes::CANNOT_SEEK_THROUGH_FILE, "Seek out of bounds");
        pos = nullptr;
        working_buffer = Buffer(nullptr, nullptr);
        position_in_file = off;
        return off;
    }

    off_t getPosition() override { return static_cast<off_t>(position_in_file) - available(); }

    bool nextImpl() override
    {
        if (fail_flag->load())
            throw Exception(ErrorCodes::CANNOT_SEEK_THROUGH_FILE, "Forced read failure");
        if (position_in_file >= data.size())
            return false;
        size_t to_read = std::min<size_t>(data.size() - position_in_file, 1024);
        buf.resize(to_read);
        std::copy(data.begin() + position_in_file, data.begin() + position_in_file + to_read, buf.begin());
        BufferBase::set(buf.data(), to_read, 0);
        position_in_file += to_read;
        return true;
    }

private:
    const String & data;
    std::shared_ptr<std::atomic<bool>> fail_flag;
    std::vector<char> buf;
    size_t position_in_file = 0;
};


/// Reproducer for the BuzzHouse-found `ReadBuffer is canceled. Can't read from it.`
/// LOGICAL_ERROR (STID 2508-1f27) on the backup-restore zip path.
///
/// `ZipArchiveReader` keeps the read buffers of the archive in a pool and reuses them for the
/// next operation. When a read fails mid-stream, `ReadBuffer::next()` calls `cancel()` on
/// the buffer of the archive (setting the terminal `canceled` flag) and rethrows.
/// If such a buffer is returned to the pool, the next operation reads from it,
/// and `ReadBuffer::next()` trips `chassert(!isCanceled())`.
///
/// A canceled buffer is destroyed instead of being returned to the pool, so the next operation
/// opens a new one. This test poisons a buffer with a failing read, then
/// does a normal read that must succeed rather than abort.
TEST(ZipArchiveReaderTest, DoesNotReuseCanceledHandle)
{
    String archive_in_memory;
    {
        auto writer = createArchiveWriter("archive.zip", std::make_unique<WriteBufferFromString>(archive_in_memory));
        auto out = writer->writeFile("file.txt");
        writeString(getRandomASCIIString(16 * 1024), *out);
        out->finalize();
        writer->finalize();
    }

    auto fail_flag = std::make_shared<std::atomic<bool>>(false);
    auto read_archive_func = [&]() -> std::unique_ptr<SeekableReadBuffer>
    { return std::make_unique<ReadFailingReadBuffer>(archive_in_memory, fail_flag); };

    auto reader = createArchiveReader("archive.zip", read_archive_func, archive_in_memory.size());
    ASSERT_TRUE(reader->fileExists("file.txt"));

    /// Step 1: a read fails mid-stream, cancelling the pooled buffer of the archive.
    fail_flag->store(true);
    try
    {
        auto in = reader->readFile("file.txt", /*throw_on_not_found=*/true);
        String content;
        readStringUntilEOF(content, *in);
        FAIL() << "Expected read failure was not thrown";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::CANNOT_SEEK_THROUGH_FILE) << e.displayText();
    }

    /// Step 2: recover and read normally. Before the fix this reused the canceled buffer and
    /// aborted with `ReadBuffer is canceled. Can't read from it.`; now a new buffer is opened.
    fail_flag->store(false);
    {
        auto in = reader->readFile("file.txt", /*throw_on_not_found=*/true);
        String content;
        readStringUntilEOF(content, *in);
        EXPECT_EQ(content.size(), 16u * 1024u);
    }
}

/// Destroying a read buffer of a file returns the buffer of the archive to `free_streams`, which may have to grow.
/// A memory limit reached at that moment must not throw out of the destructor.
TEST(ZipArchiveReaderTest, ReleasesHandleAtMemoryLimit)
{
    String archive_in_memory;
    {
        auto writer = createArchiveWriter("archive.zip", std::make_unique<WriteBufferFromString>(archive_in_memory));
        auto out = writer->writeFile("a.txt");
        writeString("Hello", *out);
        out->finalize();
        writer->finalize();
    }

    MemoryTracker query_tracker(&total_memory_tracker, VariableContext::Process, false);
    std::thread([&]
    {
        DB::ThreadStatus thread_status;
        thread_status.memory_tracker.setParent(&query_tracker);
        thread_status.untracked_memory_limit = 0;

        auto read_archive_func = [&]() -> std::unique_ptr<SeekableReadBuffer>
        { return std::make_unique<ReadBufferFromString>(archive_in_memory); };
        auto reader = createArchiveReader("archive.zip", read_archive_func, archive_in_memory.size());

        {
            /// The pool has one slot from opening the archive, so releasing the second buffer grows it.
            auto first = reader->readFile("a.txt", /*throw_on_not_found=*/true);
            auto second = reader->readFile("a.txt", /*throw_on_not_found=*/true);
            first.reset();

            query_tracker.setHardLimit(1);
            SCOPE_EXIT(query_tracker.setHardLimit(0));
            second.reset();
        }

        auto in = reader->readFile("a.txt", /*throw_on_not_found=*/true);
        String content;
        readStringUntilEOF(content, *in);
        EXPECT_EQ(content, "Hello");
    }).join();
}


namespace
{
const char * supported_archive_file_exts[] = {
    ".zip",
#if USE_LIBARCHIVE
    ".tar",
    ".tar.gz",
    ".tar.bz2",
    ".tar.lzma",
    ".tar.zst",
    ".tar.xz",
#endif
};
}

INSTANTIATE_TEST_SUITE_P(All, ArchiveReaderAndWriterTest, ::testing::ValuesIn(supported_archive_file_exts));
