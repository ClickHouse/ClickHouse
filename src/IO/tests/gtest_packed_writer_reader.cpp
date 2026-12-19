#include <gtest/gtest.h>
#include <Disks/tests/gtest_disk.h>
#include <base/scope_guard.h>
#include <IO/PackedFilesWriter.h>
#include <IO/PackedFilesReader.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadSettings.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Disks/DiskLocal.h>

using namespace DB;

/// Writes the archive of @writer into @file_name on @disk and returns its index.
static PackedFilesIO::Index writeArchive(const DiskPtr & disk, const String & file_name, PackedFilesWriter & writer)
{
    auto buf = disk->writeFile(file_name, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, writer.getWriteSettings());
    auto [index, need_sync] = writer.finalize(*buf, {}, PackedFilesIO::VERSION_WITHOUT_UNCOMPRESSED_SIZE);

    buf->finalize();
    if (need_sync)
        buf->sync();

    return index;
}

TEST(PackedFilesWriter, Basics)
{
    static constexpr auto data_filename = "data.packed";

    DiskPtr disk = createDisk("packed_files");
    SCOPE_EXIT({ destroyDisk(disk); });

    PackedFilesWriter writer;

    {
        auto out1 = writer.writeFile("file1");
        writeString("123", *out1);

        auto out2 = writer.writeFile("file2");
        auto out3 = writer.writeFile("file3");

        writeString("45", *out2);
        writeString("ab", *out1);
        writeString("qwert", *out3);
        writeString("as", *out3);
        writeString("67890", *out1);
        writeString("123", *out2);

        out3->finalize();
        out2->finalize();
        out1->finalize();
    }

    writeArchive(disk, data_filename, writer);

    PackedFilesReader reader(disk, data_filename, getReadSettings());

    auto check_file = [&](const String & name, const String & content)
    {
        auto in = reader.readFile(disk, data_filename, name, ReadSettings{}, {});
        assertString(content, *in);
        assertEOF(*in);

        ASSERT_TRUE(reader.exists(name));
        ASSERT_EQ(reader.getFileSize(name), content.size());
    };

    check_file("file1", "123ab67890");
    check_file("file2", "45123");
    check_file("file3", "qwertas");

    ASSERT_FALSE(reader.exists("file4"));

    {
        auto in = reader.readFile(disk, data_filename, "file1", ReadSettings{}, {});
        in->seek(1, SEEK_SET);
        assertChar('2', *in);
        in->seek(2, SEEK_CUR);
        assertChar('b', *in);
        assertChar('6', *in);
        in->seek(2, SEEK_SET);
        assertChar('3', *in);
        in->seek(8, SEEK_SET);
        assertString("90", *in);
        assertEOF(*in);
    }
}

TEST(PackedFilesWriter, Removes)
{
    static constexpr auto data_filename = "data.packed";

    DiskPtr disk = createDisk("packed_files");
    SCOPE_EXIT({ destroyDisk(disk); });

    PackedFilesWriter writer1;

    {
        auto out1 = writer1.writeFile("file1");
        writeString("123", *out1);
        out1->finalize();

        auto out2 = writer1.writeFile("file2");
        writeString("456", *out2);
        out2->finalize();
    }

    auto old_index = writeArchive(disk, data_filename, writer1);

    PackedFilesWriter writer2;

    {
        writer2.removeFile("file1");

        auto out3 = writer2.writeFile("file3");
        writeString("789", *out3);
        out3->finalize();

        writer2.removeFile("file3");

        auto out4 = writer2.writeFile("file3");
        writeString("101", *out4);
        out4->finalize();
    }

    writer2.applyMetadataChanges(old_index);
    auto new_index = writeArchive(disk, data_filename, writer2);

    ASSERT_EQ(old_index.size(), 1);
    ASSERT_FALSE(old_index.contains("file1"));
    ASSERT_TRUE(old_index.contains("file2"));

    PackedFilesReader reader(disk, data_filename, getReadSettings());
    auto in = reader.readFile(disk, data_filename, "file3", ReadSettings{}, {});
    assertString("101", *in);
}

/// `prepareFinalize` performs every check that can throw, so a caller can open the destination
/// file only after it succeeded and never truncate an existing archive on a failed finalization.
TEST(PackedFilesWriter, PrepareFinalizeDoesNotTouchDestination)
{
    static constexpr auto data_filename = "data_prepare.packed";

    DiskPtr disk = createDisk("packed_files");
    SCOPE_EXIT({ destroyDisk(disk); });

    PackedFilesWriter writer1;

    {
        auto out1 = writer1.writeFile("file1");
        writeString("123", *out1);
        out1->finalize();
    }

    auto old_index = writeArchive(disk, data_filename, writer1);
    const auto old_archive_size = disk->getFileSize(data_filename);

    PackedFilesWriter writer2;

    {
        auto out2 = writer2.writeFile("file2");
        writeString("456", *out2);
        out2->finalize();

        /// There is no such file, neither in the writer nor in the old index, so the change
        /// remains unapplied and finalization must fail.
        writer2.removeFile("file_that_does_not_exist");
    }

    writer2.applyMetadataChanges(old_index);

    ASSERT_THROW(
        (void)writer2.prepareFinalize({}, PackedFilesIO::VERSION_WITHOUT_UNCOMPRESSED_SIZE),
        Exception);

    /// The old archive is intact: it was never opened for writing.
    ASSERT_EQ(disk->getFileSize(data_filename), old_archive_size);

    PackedFilesReader reader(disk, data_filename, getReadSettings());
    auto in = reader.readFile(disk, data_filename, "file1", ReadSettings{}, {});
    assertString("123", *in);
    assertEOF(*in);
}

TEST(PackedFilesWriter, FilesOrderHint)
{
    PackedFilesWriter writer;

    for (const auto & name : {"a%2Eb", "first", "second", "third"})
        writer.writeFile(name)->finalize();

    /// The hint names the files as they are stored, so `a.b` matches nothing. Repeated hints are
    /// ignored too, and the files not in the hint keep their order.
    const Strings hint = {"a.b", "third", "a%2Eb", "third", "first"};
    auto plan = writer.prepareFinalize(hint, PackedFilesIO::VERSION_WITHOUT_UNCOMPRESSED_SIZE);

    ASSERT_EQ(plan.ordered_file_names, (Strings{"third", "a%2Eb", "first", "second"}));
}

/// The names in the index of a packed archive are paths relative to the part directory.
TEST(PackedFilesWriter, IndexFileNames)
{
    auto round_trip = [](const String & file_name)
    {
        PackedFilesIO::Index index;
        index.emplace(file_name, PackedFilesIO::FileOffset{.offset = 0, .size = 1, .uncompressed_size = 1});

        WriteBufferFromOwnString out;
        PackedFilesWriter::writePackedIndex(out, index, PackedFilesIO::MAX_VERSION);
        out.finalize();

        ReadBufferFromString in(out.str());
        return PackedFilesReader::readIndex(in);
    };

    for (const auto * file_name : {"data.bin", "skp_idx_x.idx2", "proj.proj/data.bin", "a..b"})
    {
        auto index = round_trip(file_name);
        ASSERT_EQ(index.size(), 1);
        ASSERT_TRUE(index.contains(file_name));
    }

    for (const auto & file_name : {String(""), String("/data.bin"), String("./data.bin"), String("proj/../data.bin"), String("da\0ta.bin", 9)})
        ASSERT_THROW(round_trip(file_name), Exception) << file_name;
}

/// Offsets are relative to the member, and a read is clamped to its end.
TEST(PackedFilesWriter, ReadMemberAtOffset)
{
    static constexpr auto data_filename = "data.packed";

    DiskPtr disk = createDisk("packed_files");
    SCOPE_EXIT({ destroyDisk(disk); });

    PackedFilesWriter writer;

    {
        auto out1 = writer.writeFile("file1");
        writeString("abcdef", *out1);
        out1->finalize();

        auto out2 = writer.writeFile("file2");
        writeString("0123456789", *out2);
        out2->finalize();

        auto out3 = writer.writeFile("file3");
        writeString("xyz", *out3);
        out3->finalize();
    }

    writeArchive(disk, data_filename, writer);

    PackedFilesReader reader(disk, data_filename, getReadSettings());
    ASSERT_EQ(reader.getFileOffsetAndSize("file2").offset + 10, reader.getFileOffsetAndSize("file3").offset);
    auto in = reader.readFile(disk, data_filename, "file2", ReadSettings{}, {});
    ASSERT_TRUE(in->supportsReadAt());

    String buf(16, '\0');
    auto read_at = [&](size_t n, size_t offset)
    {
        const size_t bytes = in->readBigAt(buf.data(), n, offset, {});
        return buf.substr(0, bytes);
    };

    EXPECT_EQ(read_at(4, 0), "0123");
    EXPECT_EQ(read_at(4, 3), "3456");
    EXPECT_EQ(read_at(16, 6), "6789");
    EXPECT_EQ(read_at(4, 10), "");
    EXPECT_EQ(read_at(4, 11), "");
}
