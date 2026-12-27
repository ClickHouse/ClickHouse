#pragma once

#include <Compression/CompressedBlockSizes.h>
#include <Storages/MergeTree/MergeTreeDataPartChecksum.h>
#include <Common/VectorWithMemoryTracking.h>

#include <memory>

namespace DB
{

class IDataPartStorage;
class ReadBuffer;
class WriteBuffer;
struct ReadSettings;

/** `marks_blocks.dat`, a file of a data part with the sizes of the compressed blocks of its marks files.
  *
  * A compressed marks file is a sequence of compressed blocks, and nothing in it tells where a block starts, so a read
  * of a few marks has to read the file from its start. With the sizes of its blocks a marks file is loaded on demand:
  * a read reads only the blocks with the marks it needs (see `MarksInCompressedFile::isLoadedOnDemand`).
  *
  * The file has an entry for every marks file of the part with `MIN_BLOCKS` blocks at least: a file of one block
  * is read as a whole anyway. An entry is found by the hash and the size of the marks file, as they are in
  * `checksums.txt`, not by its name. So an entry is valid for as long as the marks file is the same: also when
  * a mutation renames the marks file, or links it into a new part together with this file. An entry of a marks file
  * that the part does not have anymore is never found.
  *
  * The format (the numbers are little endian):
  *     UInt64 version (1)
  *     UInt64 number of entries
  *     the entries, sorted by the hash and the size of the marks file:
  *         UInt64 x 2 the hash of the marks file
  *         UInt64 the size of the marks file
  *         UInt64 the number of its blocks
  *         UInt64 the offset of the sizes of the blocks in this file
  *         UInt64 the size of the sizes of the blocks in this file
  *     the sizes of the blocks of every entry: for every block,
  *         VarUInt the size of the block in the marks file, with its checksum and header
  *         VarUInt the size of the data of the block
  */
namespace MergeTreeMarksBlocksFile
{
    inline constexpr auto FILE_NAME = "marks_blocks.dat";
    inline constexpr size_t MIN_BLOCKS = 2;

    using BlockSizes = VectorWithMemoryTracking<CompressedBlockSizes>;
    using BlockSizesPtr = std::shared_ptr<const BlockSizes>;

    /// A marks file that has been written, for an entry of the file.
    struct MarksFile
    {
        MergeTreeDataPartChecksum::uint128 file_hash{};
        UInt64 file_size = 0;
        BlockSizesPtr block_sizes;
    };

    using MarksFiles = VectorWithMemoryTracking<MarksFile>;

    void write(WriteBuffer & out, MarksFiles marks_files);

    struct Entry
    {
        MergeTreeDataPartChecksum::uint128 file_hash{};
        UInt64 file_size = 0;
        UInt64 num_blocks = 0;
        UInt64 offset = 0;
        UInt64 size = 0;
    };

    /// The entries of the file, without the sizes of the blocks.
    using Directory = VectorWithMemoryTracking<Entry>;
    using DirectoryPtr = std::shared_ptr<const Directory>;

    Directory readDirectory(ReadBuffer & in);

    /// Returns nullptr if the file has no entry for the marks file.
    const Entry * findEntry(const Directory & directory, MergeTreeDataPartChecksum::uint128 file_hash, UInt64 file_size);

    /// `in` is the range of the file with the sizes of the blocks of `entry`.
    BlockSizes readBlockSizes(ReadBuffer & in, const Entry & entry);

    /// The sizes of the blocks of a compressed file, found by reading the file. The blocks are validated by their checksums.
    BlockSizes readBlockSizesOfCompressedFile(ReadBuffer & in);

    /// The marks files in `checksums` that are compressed, with the sizes of their blocks read from the files:
    /// what the writers of these files had for them. For a part whose writers are gone, such as a part of a merge
    /// that is continued from a checkpoint.
    MarksFiles readFromMarksFiles(
        const IDataPartStorage & data_part_storage, const MergeTreeDataPartChecksums & checksums, const ReadSettings & read_settings);

    /// Reads the sizes of the blocks of a marks file of a part from the file of the part.
    /// Returns nullptr if the part has no such file, or if the file has no entry for the marks file.
    BlockSizesPtr tryReadBlockSizes(
        const IDataPartStorage & data_part_storage,
        const MergeTreeDataPartChecksums & checksums,
        const String & marks_file_name,
        const ReadSettings & read_settings);
}

}
