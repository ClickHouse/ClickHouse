#include <Storages/MergeTree/MergeTreeMarksBlocksFile.h>

#include <Compression/CompressedReadBufferBase.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadBufferFromFileView.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadPipeline.h>
#include <IO/ReadSettings.h>
#include <IO/VarInt.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <Storages/MergeTree/IDataPartStorage.h>
#include <Storages/MergeTree/MergeTreeIndexGranularityInfo.h>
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

    /// The file is read from its start up to this size at once: the entries, and the sizes of the blocks as well
    /// if the file is not larger. In a larger file the sizes of the blocks of a marks file are one more read.
    constexpr size_t MAX_SIZE_OF_FIRST_READ = 256 * 1024;

    std::unique_ptr<ReadBufferFromFileView> readFileRange(
        const IDataPartStorage & data_part_storage, const ReadSettings & read_settings, size_t begin, size_t end)
    {
        ReadPipeline pipeline;
        data_part_storage.prepareRead(FILE_NAME, read_settings.adjustBufferSize(end - begin), end - begin, pipeline);
        pipeline.boundEncryptionHeaderRead();
        return std::make_unique<ReadBufferFromFileView>(pipeline.build(), FILE_NAME, begin, end, /*bound_cache_reads=*/ true);
    }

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

namespace
{
    UInt64 readNumberOfEntries(ReadBuffer & in)
    {
        UInt64 version = 0;
        readBinaryLittleEndian(version, in);
        if (version != VERSION)
            throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unknown version {} of the file {}", version, FILE_NAME);

        UInt64 num_entries = 0;
        readBinaryLittleEndian(num_entries, in);
        return num_entries;
    }

    Directory readEntries(ReadBuffer & in, UInt64 num_entries)
    {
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
}

Directory readDirectory(ReadBuffer & in)
{
    UInt64 num_entries = readNumberOfEntries(in);
    return readEntries(in, num_entries);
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

namespace
{
    /// Reads the blocks as `CompressedReadBufferFromFile` does, with the same validation.
    class CompressedBlocksReader : public CompressedReadBufferBase
    {
    public:
        using CompressedReadBufferBase::CompressedReadBufferBase;
        using CompressedReadBufferBase::readCompressedData;
    };
}

BlockSizes readBlockSizesOfCompressedFile(ReadBuffer & in)
{
    BlockSizes block_sizes;
    CompressedBlocksReader reader(&in);
    while (!in.eof())
    {
        size_t offset = in.count();
        size_t decompressed_size = 0;
        size_t compressed_size_without_checksum = 0;
        reader.readCompressedData(decompressed_size, compressed_size_without_checksum, false);
        size_t compressed_size = in.count() - offset;
        if (!compressed_size || !decompressed_size
            || compressed_size > std::numeric_limits<UInt32>::max() || decompressed_size > std::numeric_limits<UInt32>::max())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unexpected size of a compressed block at offset {}", offset);

        block_sizes.push_back(CompressedBlockSizes{
            .compressed_size = static_cast<UInt32>(compressed_size), .decompressed_size = static_cast<UInt32>(decompressed_size)});
    }
    return block_sizes;
}

MarksFiles readFromMarksFiles(
    const IDataPartStorage & data_part_storage, const MergeTreeDataPartChecksums & checksums, const ReadSettings & read_settings)
{
    MarksFiles marks_files;
    for (const auto & [file_name, checksum] : checksums.files)
    {
        auto dot = file_name.rfind('.');
        if (dot == String::npos)
            continue;

        std::string_view extension = std::string_view(file_name).substr(dot);
        if (!MarkType::isMarkFileExtension(extension) || !MarkType(extension).compressed)
            continue;

        auto in = data_part_storage.readFile(file_name, read_settings.adjustBufferSize(checksum.file_size), checksum.file_size);
        auto block_sizes = readBlockSizesOfCompressedFile(*in);
        if (block_sizes.size() < MIN_BLOCKS)
            continue;

        marks_files.push_back(MarksFile{
            .file_hash = checksum.file_hash,
            .file_size = checksum.file_size,
            .block_sizes = std::make_shared<const BlockSizes>(std::move(block_sizes))});
    }
    return marks_files;
}

BlockSizesPtr tryReadBlockSizes(
    const IDataPartStorage & data_part_storage,
    const MergeTreeDataPartChecksums & checksums,
    const String & marks_file_name,
    const ReadSettings & read_settings)
{
    auto file = checksums.files.find(FILE_NAME);
    auto marks_file = checksums.files.find(marks_file_name);
    if (file == checksums.files.end() || marks_file == checksums.files.end())
        return nullptr;

    size_t file_size = file->second.file_size;
    size_t first_read_size = std::min(file_size, MAX_SIZE_OF_FIRST_READ);
    auto in = readFileRange(data_part_storage, read_settings, 0, first_read_size);

    UInt64 num_entries = readNumberOfEntries(*in);
    if (num_entries > (file_size - HEADER_SIZE) / ENTRY_SIZE)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The file {} of {} bytes cannot have {} entries", FILE_NAME, file_size, num_entries);

    /// The entries of a part with thousands of large marks files do not fit into the first read.
    size_t entries_end = HEADER_SIZE + num_entries * ENTRY_SIZE;
    if (entries_end > first_read_size)
    {
        first_read_size = entries_end;
        in = readFileRange(data_part_storage, read_settings, 0, first_read_size);
        in->ignore(HEADER_SIZE);
    }

    auto directory = readEntries(*in, num_entries);
    const Entry * entry = findEntry(directory, marks_file->second.file_hash, marks_file->second.file_size);
    if (!entry)
        return nullptr;

    if (entry->offset > file_size || entry->size > file_size - entry->offset)
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "An entry of the file {} is at [{}, {}), and the file is {} bytes", FILE_NAME, entry->offset, entry->offset + entry->size, file_size);

    if (entry->offset + entry->size <= first_read_size)
        in->ignore(entry->offset - in->count());
    else
        in = readFileRange(data_part_storage, read_settings, entry->offset, entry->offset + entry->size);

    return std::make_shared<const BlockSizes>(readBlockSizes(*in, *entry));
}

}

}
