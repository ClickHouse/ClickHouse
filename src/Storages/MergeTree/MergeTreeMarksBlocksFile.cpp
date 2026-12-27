#include <Storages/MergeTree/MergeTreeMarksBlocksFile.h>

#include <IO/ReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/VarInt.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <Common/Exception.h>

#include <algorithm>
#include <tuple>

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int UNKNOWN_FORMAT_VERSION;
}

namespace MergeTreeMarksBlocksFile
{

namespace
{
    constexpr UInt64 VERSION = 1;
    constexpr size_t HEADER_SIZE = 2 * sizeof(UInt64);
    constexpr size_t ENTRY_SIZE = 6 * sizeof(UInt64);

    auto key(MergeTreeDataPartChecksum::uint128 file_hash, UInt64 file_size)
    {
        return std::tuple(file_hash.high64, file_hash.low64, file_size);
    }

    size_t sizeOfBlockSizes(const BlockSizes & block_sizes)
    {
        size_t res = 0;
        for (const auto & block : block_sizes)
            res += getLengthOfVarUInt(block.compressed_size) + getLengthOfVarUInt(block.decompressed_size);
        return res;
    }
}

void write(WriteBuffer & out, MarksFiles marks_files)
{
    std::sort(marks_files.begin(), marks_files.end(), [](const MarksFile & lhs, const MarksFile & rhs)
    {
        return key(lhs.file_hash, lhs.file_size) < key(rhs.file_hash, rhs.file_size);
    });

    /// Two marks files with the same content have the same blocks: one entry is for both.
    marks_files.erase(
        std::unique(marks_files.begin(), marks_files.end(), [](const MarksFile & lhs, const MarksFile & rhs)
        {
            return key(lhs.file_hash, lhs.file_size) == key(rhs.file_hash, rhs.file_size);
        }),
        marks_files.end());

    writeBinaryLittleEndian(VERSION, out);
    writeBinaryLittleEndian(static_cast<UInt64>(marks_files.size()), out);

    UInt64 offset = HEADER_SIZE + marks_files.size() * ENTRY_SIZE;
    for (const auto & marks_file : marks_files)
    {
        UInt64 size = sizeOfBlockSizes(*marks_file.block_sizes);
        writeBinaryLittleEndian(marks_file.file_hash.low64, out);
        writeBinaryLittleEndian(marks_file.file_hash.high64, out);
        writeBinaryLittleEndian(marks_file.file_size, out);
        writeBinaryLittleEndian(static_cast<UInt64>(marks_file.block_sizes->size()), out);
        writeBinaryLittleEndian(offset, out);
        writeBinaryLittleEndian(size, out);
        offset += size;
    }

    for (const auto & marks_file : marks_files)
    {
        for (const auto & block : *marks_file.block_sizes)
        {
            writeVarUInt(block.compressed_size, out);
            writeVarUInt(block.decompressed_size, out);
        }
    }
}

Directory readDirectory(ReadBuffer & in)
{
    UInt64 version = 0;
    readBinaryLittleEndian(version, in);
    if (version != VERSION)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unknown version {} of the file {}", version, FILE_NAME);

    UInt64 num_entries = 0;
    readBinaryLittleEndian(num_entries, in);

    Directory directory;
    UInt64 expected_offset = HEADER_SIZE + num_entries * ENTRY_SIZE;
    for (UInt64 i = 0; i < num_entries; ++i)
    {
        Entry entry;
        readBinaryLittleEndian(entry.file_hash.low64, in);
        readBinaryLittleEndian(entry.file_hash.high64, in);
        readBinaryLittleEndian(entry.file_size, in);
        readBinaryLittleEndian(entry.num_blocks, in);
        readBinaryLittleEndian(entry.offset, in);
        readBinaryLittleEndian(entry.size, in);

        /// The sizes of the blocks of the entries follow each other, and a size of a block takes two bytes at least.
        if (entry.offset != expected_offset || entry.size < 2 * entry.num_blocks
            || (!directory.empty() && key(directory.back().file_hash, directory.back().file_size) >= key(entry.file_hash, entry.file_size)))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid entry {} of the file {}", i, FILE_NAME);

        expected_offset += entry.size;
        directory.push_back(entry);
    }
    return directory;
}

const Entry * findEntry(const Directory & directory, MergeTreeDataPartChecksum::uint128 file_hash, UInt64 file_size)
{
    auto it = std::lower_bound(directory.begin(), directory.end(), key(file_hash, file_size), [](const Entry & entry, const auto & value)
    {
        return key(entry.file_hash, entry.file_size) < value;
    });
    if (it == directory.end() || key(it->file_hash, it->file_size) != key(file_hash, file_size))
        return nullptr;
    return &*it;
}

BlockSizes readBlockSizes(ReadBuffer & in, const Entry & entry)
{
    BlockSizes block_sizes;
    block_sizes.reserve(entry.num_blocks);

    UInt64 file_size = 0;
    for (UInt64 i = 0; i < entry.num_blocks; ++i)
    {
        UInt64 compressed_size = 0;
        UInt64 decompressed_size = 0;
        readVarUInt(compressed_size, in);
        readVarUInt(decompressed_size, in);
        if (!compressed_size || !decompressed_size
            || compressed_size > std::numeric_limits<UInt32>::max() || decompressed_size > std::numeric_limits<UInt32>::max())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid size of the block {} of a marks file in the file {}", i, FILE_NAME);

        block_sizes.push_back(CompressedBlockSizes{
            .compressed_size = static_cast<UInt32>(compressed_size), .decompressed_size = static_cast<UInt32>(decompressed_size)});
        file_size += compressed_size;
    }

    if (file_size != entry.file_size)
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "The blocks of a marks file in the file {} take {} bytes, and the marks file is {} bytes", FILE_NAME, file_size, entry.file_size);

    return block_sizes;
}

}

}
