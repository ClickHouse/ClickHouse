#include <gtest/gtest.h>

#include <Compression/CompressedWriteBuffer.h>
#include <Compression/CompressionFactory.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Storages/MergeTree/MergeTreeMarksBlocksFile.h>
#include <Common/Exception.h>

using namespace DB;

namespace
{

MergeTreeMarksBlocksFile::MarksFile makeMarksFile(UInt64 hash, size_t num_blocks)
{
    auto block_sizes = std::make_shared<MergeTreeMarksBlocksFile::BlockSizes>();
    UInt64 file_size = 0;
    for (size_t i = 0; i < num_blocks; ++i)
    {
        /// Sizes that take one, two and three bytes.
        UInt32 compressed_size = static_cast<UInt32>(25 + (hash * 31 + i * 7919) % 70000);
        block_sizes->push_back(CompressedBlockSizes{.compressed_size = compressed_size, .decompressed_size = i + 1 == num_blocks ? 100u : 65536u});
        file_size += compressed_size;
    }
    return {.file_hash = MergeTreeDataPartChecksum::uint128(hash, hash % 3), .file_size = file_size, .block_sizes = std::move(block_sizes)};
}

}

TEST(MergeTreeMarksBlocksFile, WriteAndRead)
{
    MergeTreeMarksBlocksFile::MarksFiles marks_files;
    for (UInt64 hash : {7, 3, 12, 5, 9, 1})
        marks_files.push_back(makeMarksFile(hash, 16 + hash * 10));
    /// The same marks file under another name.
    marks_files.push_back(makeMarksFile(5, 66));

    WriteBufferFromOwnString out;
    MergeTreeMarksBlocksFile::write(out, marks_files);
    const String & file = out.str();

    ReadBufferFromString in(file);
    auto directory = MergeTreeMarksBlocksFile::readDirectory(in);
    ASSERT_EQ(directory.size(), 6);
    ASSERT_EQ(directory.front().offset, in.count());
    ASSERT_EQ(directory.back().offset + directory.back().size, file.size());

    for (const auto & marks_file : marks_files)
    {
        const auto * entry = MergeTreeMarksBlocksFile::findEntry(directory, marks_file.file_hash, marks_file.file_size);
        ASSERT_TRUE(entry);
        ASSERT_EQ(entry->num_blocks, marks_file.block_sizes->size());

        ReadBufferFromString blocks_in(std::string_view(file).substr(entry->offset, entry->size));
        auto block_sizes = MergeTreeMarksBlocksFile::readBlockSizes(blocks_in, *entry);
        ASSERT_TRUE(blocks_in.eof());
        ASSERT_EQ(block_sizes.size(), marks_file.block_sizes->size());
        for (size_t i = 0; i < block_sizes.size(); ++i)
        {
            ASSERT_EQ(block_sizes[i].compressed_size, (*marks_file.block_sizes)[i].compressed_size);
            ASSERT_EQ(block_sizes[i].decompressed_size, (*marks_file.block_sizes)[i].decompressed_size);
        }
    }

    /// A marks file with another content, or of another size, has no entry.
    ASSERT_FALSE(MergeTreeMarksBlocksFile::findEntry(directory, MergeTreeDataPartChecksum::uint128(4, 1), marks_files[0].file_size));
    ASSERT_FALSE(MergeTreeMarksBlocksFile::findEntry(directory, marks_files[0].file_hash, marks_files[0].file_size + 1));

    /// The sizes of the blocks of an entry are checked against the size of the marks file.
    auto entry = *MergeTreeMarksBlocksFile::findEntry(directory, marks_files[0].file_hash, marks_files[0].file_size);
    ++entry.file_size;
    ReadBufferFromString blocks_in(std::string_view(file).substr(entry.offset, entry.size));
    ASSERT_THROW(MergeTreeMarksBlocksFile::readBlockSizes(blocks_in, entry), Exception);
}

TEST(MergeTreeMarksBlocksFile, BlockSizesOfCompressedFile)
{
    /// The sizes that are read from a file are the ones that its writer remembers.
    for (const String codec : {"NONE", "ZSTD"})
    {
        WriteBufferFromOwnString out;
        VectorWithMemoryTracking<CompressedBlockSizes> written;
        {
            CompressedWriteBuffer compressed(out, CompressionCodecFactory::instance().get(codec, std::nullopt), 1000);
            compressed.rememberBlockSizes();
            for (UInt64 i = 0; i < 5000; ++i)
                writeBinaryLittleEndian(i * 7919, compressed);
            compressed.finalize();
            written = compressed.getBlockSizes();
        }

        ReadBufferFromString in(out.str());
        auto read = MergeTreeMarksBlocksFile::readBlockSizesOfCompressedFile(in);
        ASSERT_EQ(read.size(), written.size());
        ASSERT_EQ(read.size(), 40);
        for (size_t i = 0; i < read.size(); ++i)
        {
            ASSERT_EQ(read[i].compressed_size, written[i].compressed_size);
            ASSERT_EQ(read[i].decompressed_size, written[i].decompressed_size);
        }
    }
}
