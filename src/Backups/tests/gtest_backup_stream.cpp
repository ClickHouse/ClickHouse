#include <gtest/gtest.h>

#include <Backups/BackupStreamFormat.h>
#include <Backups/BackupStreamReader.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <Common/scope_guard_safe.h>
#include <Common/tests/gtest_global_context.h>
#include <Core/Defines.h>
#include <Disks/DiskLocal.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Common/Exception.h>

#include <Poco/TemporaryFile.h>

#include <limits>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int BACKUP_DAMAGED;
    extern const int BACKUP_ENTRY_NOT_FOUND;
    extern const int BACKUP_VERSION_NOT_SUPPORTED;
    extern const int INSECURE_PATH;
    extern const int MEMORY_LIMIT_EXCEEDED;
}

namespace
{

struct TestFile
{
    String name;
    String contents;
};

/// The stream of a backup that lists `files`, with their contents in the order `contents_order` (positions in `files`).
String makeStream(const std::vector<TestFile> & files, const std::vector<size_t> & contents_order)
{
    BackupStreamFormat::Header header;
    header.backup_uuid = UUIDHelpers::generateV4();
    header.timestamp = 1;
    for (const auto & file : files)
        header.files.push_back(
            BackupStreamFormat::File{.name = StringWithMemoryTracking(std::string_view(file.name)), .size = file.contents.size()});

    WriteBufferFromOwnString out;
    BackupStreamFormat::writeHeader(header, out);
    for (size_t position : contents_order)
    {
        const auto & file = files.at(position);
        writeStringBinary(file.name, out);
        out.write(file.contents.data(), file.contents.size());
    }
    BackupStreamFormat::writeEndMarker(out);
    return out.str();
}

/// A table with two data parts, as `BACKUP TABLE` makes it. The contents are small, so that a file which is read
/// out of the order of the stream is kept in memory: the unit tests have no place for temporary data.
std::vector<TestFile> makeFiles()
{
    return {
        {"metadata/db/table.sql", "CREATE TABLE db.table (x UInt8) ENGINE = MergeTree ORDER BY x"},
        {"data/db/table/all_1_1_0/checksums.txt", "checksums of the first part"},
        {"data/db/table/all_1_1_0/x.bin", String(100000, 'a')},
        {"data/db/table/all_1_1_0/empty.txt", ""},
        {"data/db/table/all_2_2_0/checksums.txt", "checksums of the second part"},
        {"data/db/table/all_2_2_0/x.bin", String(200000, 'b')},
    };
}

/// The positions of the files with contents, as they are listed.
std::vector<size_t> orderOfList(const std::vector<TestFile> & files)
{
    std::vector<size_t> res;
    for (size_t i = 0; i != files.size(); ++i)
        if (!files[i].contents.empty())
            res.push_back(i);
    return res;
}

String readAll(ReadBuffer & in)
{
    String res;
    readStringUntilEOF(res, in);
    return res;
}

}


class BackupStreamTest : public ::testing::Test
{
protected:
    void SetUp() override
    {
        temp_dir = std::make_unique<Poco::TemporaryFile>();
        temp_dir->createDirectories();
        disk = std::make_shared<DiskLocal>("local_disk", temp_dir->path() + "/");
    }

    void TearDown() override
    {
        disk.reset();
    }

    static std::shared_ptr<BackupStreamReader> open(const String & stream)
    {
        return std::make_shared<BackupStreamReader>("test", std::make_unique<ReadBufferFromOwnString>(stream), getContext().context);
    }

    /// Copies a file of the backup to the disk and returns what the disk has.
    String copyToDisk(const BackupStreamReader & backup, const String & file_name)
    {
        const String path = "file_" + std::to_string(num_copied_files);
        ++num_copied_files;
        const size_t size = backup.copyFileToDisk(file_name, disk, path, WriteMode::Rewrite, /* sync= */ false);
        auto in = disk->readFile(path, {});
        String contents = readAll(*in);
        EXPECT_EQ(size, contents.size());
        return contents;
    }

    /// Every file of `files` must be read from the stream as it is, when the files are asked for in the order `read_order`.
    void checkFiles(const std::vector<TestFile> & files, const String & stream, const std::vector<size_t> & read_order)
    {
        auto backup = open(stream);
        for (size_t position : read_order)
            EXPECT_EQ(copyToDisk(*backup, files[position].name), files[position].contents) << files[position].name;
        backup->ensureComplete();
        EXPECT_EQ(backup->getNumReadFiles(), read_order.size());
    }

    template <typename F>
    static void expectError(int code, F && f)
    {
        try
        {
            f();
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), code) << e.message();
            return;
        }
        ADD_FAILURE() << "No exception, expected the code " << code;
    }

    std::unique_ptr<Poco::TemporaryFile> temp_dir;
    DiskPtr disk;
    size_t num_copied_files = 0;
};


TEST_F(BackupStreamTest, ListOfFiles)
{
    const auto files = makeFiles();
    auto backup = open(makeStream(files, orderOfList(files)));

    EXPECT_EQ(backup->getNumFiles(), 6U);
    EXPECT_EQ(backup->getTotalSize(), 300000 + files[0].contents.size() + files[1].contents.size() + files[4].contents.size());

    /// The names are in the order of the stream, not in the alphabetical one.
    EXPECT_EQ(backup->listFiles("", false), (Strings{"metadata", "data"}));
    EXPECT_EQ(backup->listFiles("/data/db/table/", false), (Strings{"all_1_1_0", "all_2_2_0"}));
    EXPECT_EQ(backup->listFiles("data/db/table/all_1_1_0", false), (Strings{"checksums.txt", "x.bin", "empty.txt"}));
    EXPECT_EQ(backup->listFiles("data/db/table", true),
        (Strings{"all_1_1_0/checksums.txt", "all_1_1_0/x.bin", "all_1_1_0/empty.txt", "all_2_2_0/checksums.txt", "all_2_2_0/x.bin"}));
    EXPECT_TRUE(backup->listFiles("data/db/other_table", false).empty());

    EXPECT_TRUE(backup->hasFiles("data/db/table"));
    EXPECT_TRUE(backup->directoryExists("data"));
    EXPECT_FALSE(backup->hasFiles("data/db/tab"));
    EXPECT_TRUE(backup->fileExists("data/db/table/all_1_1_0/x.bin"));
    EXPECT_TRUE(backup->fileExists("/data/db/table/all_1_1_0/x.bin"));
    EXPECT_FALSE(backup->fileExists("data/db/table/all_1_1_0"));
    EXPECT_EQ(backup->getFileSize("data/db/table/all_2_2_0/x.bin"), 200000U);
    EXPECT_EQ(backup->getFileSize("data/db/table/all_1_1_0/empty.txt"), 0U);
    expectError(ErrorCodes::BACKUP_ENTRY_NOT_FOUND, [&] { (void)backup->getFileSize("data/db/table/all_3_3_0/x.bin"); });
}

TEST_F(BackupStreamTest, FilesInTheOrderOfTheStream)
{
    const auto files = makeFiles();
    checkFiles(files, makeStream(files, orderOfList(files)), {0, 1, 2, 3, 4, 5});
}

TEST_F(BackupStreamTest, FilesOutOfTheOrderOfTheStream)
{
    const auto files = makeFiles();

    /// The stream has the files in another order than its list.
    checkFiles(files, makeStream(files, {5, 4, 2, 1, 0}), {0, 1, 2, 3, 4, 5});
    checkFiles(files, makeStream(files, {2, 0, 5, 1, 4}), {0, 1, 2, 3, 4, 5});

    /// The files are asked for in another order than the stream has them.
    checkFiles(files, makeStream(files, orderOfList(files)), {5, 4, 3, 2, 1, 0});
    checkFiles(files, makeStream(files, orderOfList(files)), {4, 0, 5, 2, 1});
}

TEST_F(BackupStreamTest, SomeFilesAreNotRead)
{
    const auto files = makeFiles();

    /// The files which are not asked for are skipped, in the middle of the stream and at its end.
    checkFiles(files, makeStream(files, orderOfList(files)), {0, 2, 4});
    checkFiles(files, makeStream(files, orderOfList(files)), {5});
    checkFiles(files, makeStream(files, orderOfList(files)), {});
}

TEST_F(BackupStreamTest, FilesCanBeReadAfterTheStreamIsCheckedToBeComplete)
{
    const auto files = makeFiles();
    auto backup = open(makeStream(files, orderOfList(files)));

    EXPECT_EQ(copyToDisk(*backup, files[1].name), files[1].contents);

    /// The rest of the stream is read to find out if it is whole, and the files which were not read yet are kept.
    backup->ensureComplete();
    backup->ensureComplete();

    EXPECT_EQ(copyToDisk(*backup, files[5].name), files[5].contents);
    EXPECT_EQ(copyToDisk(*backup, files[0].name), files[0].contents);
    EXPECT_EQ(readAll(*backup->readFile(files[2].name)), files[2].contents);
}

TEST_F(BackupStreamTest, ReadFileKeepsContentsAndCopyGivesThemAway)
{
    const auto files = makeFiles();
    auto backup = open(makeStream(files, orderOfList(files)));

    /// The definition of a table is read more than once.
    EXPECT_EQ(readAll(*backup->readFile("metadata/db/table.sql")), files[0].contents);
    EXPECT_EQ(readAll(*backup->readFile("/metadata/db/table.sql")), files[0].contents);
    EXPECT_EQ(readAll(*backup->readFile("data/db/table/all_1_1_0/empty.txt")), "");

    /// A file that was read can still be copied, and the stream gives a file to copy only once.
    EXPECT_EQ(copyToDisk(*backup, "metadata/db/table.sql"), files[0].contents);
    expectError(ErrorCodes::BACKUP_ENTRY_NOT_FOUND, [&] { copyToDisk(*backup, "metadata/db/table.sql"); });
    expectError(ErrorCodes::BACKUP_ENTRY_NOT_FOUND, [&] { (void)backup->readFile("metadata/db/table.sql"); });

    EXPECT_EQ(copyToDisk(*backup, "data/db/table/all_1_1_0/x.bin"), files[2].contents);
    expectError(ErrorCodes::BACKUP_ENTRY_NOT_FOUND, [&] { copyToDisk(*backup, "data/db/table/all_1_1_0/x.bin"); });

    /// An empty file is not in the stream, so there is nothing to give away.
    EXPECT_EQ(copyToDisk(*backup, "data/db/table/all_1_1_0/empty.txt"), "");
    EXPECT_EQ(copyToDisk(*backup, "data/db/table/all_1_1_0/empty.txt"), "");

    backup->ensureComplete();
}

TEST_F(BackupStreamTest, BackupWithoutFiles)
{
    auto backup = open(makeStream({}, {}));
    EXPECT_EQ(backup->getNumFiles(), 0U);
    EXPECT_TRUE(backup->listFiles("", true).empty());
    backup->ensureComplete();

    const std::vector<TestFile> only_empty{{"data/db/table/all_1_1_0/empty.txt", ""}};
    checkFiles(only_empty, makeStream(only_empty, {}), {0});
}

TEST_F(BackupStreamTest, StreamIsCut)
{
    const auto files = makeFiles();
    const String stream = makeStream(files, orderOfList(files));

    /// Wherever the stream is cut, the reader fails: it never takes a part of a backup for a backup.
    for (size_t size : {size_t(0), size_t(10), size_t(40), size_t(200), size_t(1000), size_t(150000), stream.size() - 17, stream.size() - 1})
    {
        ASSERT_LT(size, stream.size());
        EXPECT_ANY_THROW(
        {
            auto backup = open(stream.substr(0, size));
            for (const auto & file : files)
                copyToDisk(*backup, file.name);
            backup->ensureComplete();
        }) << "the stream of " << size << " bytes";
    }

    /// The whole stream is fine, and nothing may follow it.
    checkFiles(files, stream, {0, 1, 2, 3, 4, 5});
    expectError(ErrorCodes::BACKUP_DAMAGED, [&]
    {
        auto backup = open(stream + "x");
        for (const auto & file : files)
            copyToDisk(*backup, file.name);
    });
}

TEST_F(BackupStreamTest, StreamDoesNotMatchItsList)
{
    const auto files = makeFiles();

    /// A file is in the list, and its contents are not in the stream: the end of the stream is where its name has to be.
    EXPECT_ANY_THROW(
    {
        auto backup = open(makeStream(files, {0, 1, 2, 4}));
        copyToDisk(*backup, files[5].name);
    });

    /// The contents of a file are in the stream twice.
    expectError(ErrorCodes::BACKUP_DAMAGED, [&]
    {
        auto backup = open(makeStream(files, {0, 1, 1, 2, 4}));
        copyToDisk(*backup, files[5].name);
    });

    /// The stream has a file that is not in the list.
    expectError(ErrorCodes::BACKUP_DAMAGED, [&]
    {
        auto more_files = files;
        more_files.push_back({"data/db/table/all_3_3_0/x.bin", "c"});
        String stream = makeStream(more_files, {0, 6, 1, 2, 4, 5});

        /// The same stream with the list of `files`: the header is rewritten, the contents stay.
        const String header_of_more = makeStream(more_files, {});
        const String header_of_files = makeStream(files, {});
        const size_t end_marker_size = BackupStreamFormat::END_MARKER.size();
        stream = header_of_files.substr(0, header_of_files.size() - end_marker_size) + stream.substr(header_of_more.size() - end_marker_size);

        auto backup = open(stream);
        copyToDisk(*backup, files[5].name);
    });
}

TEST_F(BackupStreamTest, NamesOfFilesAreChecked)
{
    /// The names come from another server and become paths on the local disks.
    for (const char * name : {"../x.bin", "/etc/x.bin", "data/../../x.bin", "data//x.bin", "data/./x.bin", "data/db/..", "."})
    {
        const std::vector<TestFile> files{{String(name), "contents"}};
        EXPECT_ANY_THROW(open(makeStream(files, {0}))) << name;
    }

    expectError(ErrorCodes::INSECURE_PATH, [&] { open(makeStream({{"../x.bin", "contents"}}, {0})); });
    expectError(ErrorCodes::INSECURE_PATH, [&] { open(makeStream({{"/etc/x.bin", "contents"}}, {0})); });

    /// A name is listed once.
    expectError(ErrorCodes::BACKUP_DAMAGED, [&] { open(makeStream({{"data/x.bin", "a"}, {"data/x.bin", "b"}}, {0, 1})); });
}

TEST_F(BackupStreamTest, SizesOfFilesAreChecked)
{
    /// The sizes come from another server too, and space on the disks is reserved by their sums.
    auto stream_with_sizes = [](const std::vector<UInt64> & sizes)
    {
        BackupStreamFormat::Header header;
        for (size_t i = 0; i != sizes.size(); ++i)
        {
            const String name = "data/db/table/all_1_1_0/file" + std::to_string(i);
            header.files.push_back(BackupStreamFormat::File{.name = StringWithMemoryTracking(std::string_view(name)), .size = sizes[i]});
        }

        WriteBufferFromOwnString out;
        BackupStreamFormat::writeHeader(header, out);
        return out.str();
    };

    expectError(ErrorCodes::BACKUP_DAMAGED, [&] { open(stream_with_sizes({1ULL << 63})); });
    expectError(ErrorCodes::BACKUP_DAMAGED, [&] { open(stream_with_sizes({std::numeric_limits<UInt64>::max()})); });
    expectError(ErrorCodes::BACKUP_DAMAGED, [&] { open(stream_with_sizes({1ULL << 61, 1ULL << 61, 1ULL << 61})); });

    /// A file that is read as a whole is the definition of a table, which a restore keeps in memory: it is not as large.
    /// The file is refused by the size in the list, before anything of it is read.
    {
        auto backup = open(stream_with_sizes({(16ULL << 20) + 1}));
        expectError(ErrorCodes::BACKUP_DAMAGED, [&] { (void)backup->readFile("data/db/table/all_1_1_0/file0"); });
    }
}

TEST_F(BackupStreamTest, ListOfFilesIsUnderTheMemoryLimit)
{
    /// The other server decides how long the list of the files is. Here it is about 10 MiB of names of empty files,
    /// while the query is allowed 1 MiB: the reader must stop at the limit, not keep the whole list.
    String stream;
    {
        BackupStreamFormat::Header header;
        const String long_name(500, 'x');
        for (size_t i = 0; i != 20000; ++i)
        {
            const String name = "data/db/table/all_1_1_0/" + std::to_string(i) + "_" + long_name;
            header.files.push_back(BackupStreamFormat::File{.name = StringWithMemoryTracking(std::string_view(name))});
        }

        WriteBufferFromOwnString out;
        BackupStreamFormat::writeHeader(header, out);
        BackupStreamFormat::writeEndMarker(out);
        stream = out.str();
    }

    /// Without the limit it is a backup like any other.
    EXPECT_EQ(open(stream)->getNumFiles(), 20000u);

    MainThreadStatus::getInstance();
    auto & thread_tracker = CurrentThread::get().memory_tracker;

    const Int64 saved_untracked_limit = CurrentThread::get().untracked_memory_limit;
    const Int64 saved_thread_hard_limit = thread_tracker.getHardLimit();
    const Int64 saved_total_hard_limit = total_memory_tracker.getHardLimit();

    auto lift_limits = [&]
    {
        total_memory_tracker.setHardLimit(saved_total_hard_limit);
        thread_tracker.setHardLimit(saved_thread_hard_limit);
        CurrentThread::get().untracked_memory_limit = saved_untracked_limit;
    };
    SCOPE_EXIT_SAFE(lift_limits());

    /// The buffer does not copy the stream, so nothing but the reader allocates under the limit.
    auto in = std::make_unique<ReadBufferFromString>(stream);

    CurrentThread::get().untracked_memory_limit = 0;
    CurrentThread::flushUntrackedMemory();
    total_memory_tracker.resetCounters();
    thread_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1 << 20);
    thread_tracker.setHardLimit(1 << 20);

    bool thrown = false;
    int code = 0;
    try
    {
        BackupStreamReader backup("test", std::move(in), getContext().context);
    }
    catch (const Exception & e)
    {
        thrown = true;
        code = e.code();
    }

    /// How much the reader has taken before it was stopped: the list was not read to its end.
    const Int64 peak = thread_tracker.getPeak();
    lift_limits();

    ASSERT_TRUE(thrown) << "the list of the files was expected not to fit the memory limit";
    EXPECT_EQ(code, ErrorCodes::MEMORY_LIMIT_EXCEEDED);
    EXPECT_LT(peak, 4 << 20);
}

TEST_F(BackupStreamTest, NotABackup)
{
    const auto files = makeFiles();
    String stream = makeStream(files, orderOfList(files));

    expectError(ErrorCodes::BACKUP_DAMAGED, [&] { open("This is not a backup, it is some other data."); });

    /// The version of the format is after the signature.
    stream[BackupStreamFormat::MAGIC.size()] = 2;
    expectError(ErrorCodes::BACKUP_VERSION_NOT_SUPPORTED, [&] { open(stream); });
    stream[BackupStreamFormat::MAGIC.size()] = 0;
    expectError(ErrorCodes::BACKUP_VERSION_NOT_SUPPORTED, [&] { open(stream); });
}
