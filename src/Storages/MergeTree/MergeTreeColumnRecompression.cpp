#include <Storages/MergeTree/MergeTreeColumnRecompression.h>

#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeDataPartChecksum.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeIOSettings.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Compression/CompressedReadBufferBase.h>
#include <Compression/CompressedReadBufferFromFile.h>
#include <Compression/CompressedWriteBuffer.h>
#include <Compression/CompressionFactory.h>
#include <Compression/CompressionInfo.h>
#include <IO/HashingWriteBuffer.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteHelpers.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/parseQuery.h>
#include <Common/PODArray.h>
#include <Common/ProfileEvents.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Defines.h>

#include <city.h>
#include <Poco/String.h>

#include <algorithm>
#include <functional>
#include <unordered_set>

namespace ProfileEvents
{
    extern const Event MutationRecompressedBlocks;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int TOO_LARGE_SIZE_COMPRESSED;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsNonZeroUInt64 marks_compress_block_size;
    extern const MergeTreeSettingsString marks_compression_codec;
}

namespace
{

/// Relates the positions in the source `.bin` file to the positions in the recompressed one, so the
/// marks can be remapped. A position in the decompressed stream does not depend on the block
/// boundaries, so a mark is translated through it.
struct BlockPositions
{
    /// Offset of the start of every compressed block in the source file (and of the end of the
    /// file, for marks that point there) -> position of that block start in the decompressed stream.
    UnorderedMapWithMemoryTracking<UInt64, UInt64> source_block_starts;
    /// (position in the decompressed stream, offset in the recompressed file) of the start of every
    /// block of the recompressed file, in ascending order.
    VectorWithMemoryTracking<std::pair<UInt64, UInt64>> new_block_starts;
    /// Size of the decompressed stream.
    UInt64 decompressed_size = 0;
    /// Size of the recompressed file.
    UInt64 new_file_size = 0;
};

/// Exposes the protected raw-block API of `CompressedReadBufferBase` so we can read and decompress
/// one compressed block at a time. Codec detection is self-describing (via the block header).
class RawCompressedBlockReader : public CompressedReadBufferBase
{
public:
    explicit RawCompressedBlockReader(std::unique_ptr<ReadBufferFromFileBase> file_)
        : CompressedReadBufferBase(file_.get(), /*allow_different_codecs_=*/ true)
        , file(std::move(file_))
    {
    }

    /// Reads one compressed block. Returns the number of compressed bytes consumed (including the
    /// checksum), or 0 at end of file. On success `decompressed` holds the block's decompressed bytes.
    size_t readBlock(PODArray<char> & decompressed)
    {
        size_t size_decompressed = 0;
        size_t size_compressed_without_checksum = 0;
        size_t consumed = readCompressedData(size_decompressed, size_compressed_without_checksum, /*always_copy=*/ false);
        if (consumed == 0)
            return 0;

        /// Some codecs (LZ4) decompress in wide copies that legitimately overrun the exact end of the
        /// output by up to `getAdditionalSizeAtTheEndOfBuffer` bytes, so the destination must have that
        /// much extra space (mirrors `CompressedReadBuffer::nextImpl`). The extra space must be within the
        /// size of the array, not only its capacity: ASan poisons the capacity beyond the size of a `PODArray`
        /// and reports a container-overflow. After decompression the size is reduced to the exact decompressed
        /// size -- callers use `decompressed.size()` as the block's decompressed length.
        const size_t additional_size = codec->getAdditionalSizeAtTheEndOfBuffer();
        decompressed.resize(size_decompressed + additional_size);
        decompressTo(decompressed.data(), size_decompressed, size_compressed_without_checksum);
        decompressed.resize(size_decompressed);
        return consumed;
    }

private:
    std::unique_ptr<ReadBufferFromFileBase> file;
};

/// Writes a single compressed block in the exact on-disk format produced by `CompressedWriteBuffer`:
/// [16-byte CityHash128 checksum][compression header + compressed body].
void writeCompressedBlock(WriteBuffer & out, const ICompressionCodec & codec, const char * data, UInt32 size, PODArray<char> & scratch)
{
    UInt32 reserve = codec.getCompressedReserveSize(size);

    /// A reader does not accept a larger block, so it must not be written (the same check as in `CompressedWriteBuffer`).
    /// The size of a block is limited by `maxBlockSizeForCodec`, so this is not expected to happen.
    if (reserve > DBMS_MAX_COMPRESSED_SIZE)
        throw Exception(ErrorCodes::TOO_LARGE_SIZE_COMPRESSED,
            "Cannot write a compressed block: {} bytes may compress to {} bytes, the maximum is {}",
            size, reserve, DBMS_MAX_COMPRESSED_SIZE);

    scratch.resize(reserve);
    UInt32 compressed_size = codec.compress(data, size, scratch.data());

    CityHash_v1_0_2::uint128 checksum = CityHash_v1_0_2::CityHash128(scratch.data(), compressed_size);
    writeBinaryLittleEndian(checksum.low64, out);
    writeBinaryLittleEndian(checksum.high64, out);
    out.write(scratch.data(), compressed_size);
}

/// The largest size of a block of whole values, not above `limit`, that `codec` cannot compress to more than
/// `DBMS_MAX_COMPRESSED_SIZE` bytes, which is what a reader accepts. A chain of expanding codecs (e.g. `FPC`)
/// can exceed it, and `CompressedWriteBuffer` limits the size of its blocks for the same reason.
/// The size grows from one value by doubling. The reserve of a codec grows about linearly with the size,
/// so the codec is only asked about sizes whose reserve is at most about twice the accepted one,
/// far below the 4 GiB at which a codec chain refuses to compress a block.
size_t maxBlockSizeForCodec(const ICompressionCodec & codec, size_t value_size, size_t limit)
{
    auto fits = [&](size_t size)
    {
        return codec.getCompressedReserveSize(static_cast<UInt32>(size)) <= DBMS_MAX_COMPRESSED_SIZE;
    };

    size_t size = value_size;
    while (size * 2 <= limit && fits(size * 2))
        size *= 2;

    /// The loop has not been stopped by the codec, so `limit` itself, which is below `size * 2`, may fit as well.
    if (size * 2 > limit && fits(limit))
        size = limit;

    return size;
}

/// Reads every compressed block of `bin_name` from `source_storage`, recompresses it with
/// `new_codec` and writes it to `bin_name` in `new_storage`. The decompressed content is preserved.
/// Blocks are re-emitted one-to-one as long as they hold whole values of `value_size` bytes. Older
/// writers did not round the compressed block size to whole values, so a value could be split
/// between two blocks, while a codec for a specific type (`ALP`, `Gorilla`, `Delta`, ...) only
/// accepts blocks of whole values. The bytes of such a split value are carried over to the next
/// block. Fills `positions` and returns the checksum of the written file. `check_cancelled` is
/// invoked before every source block is read and before every block is written.
MergeTreeDataPartChecksum recompressBinFile(
    const IDataPartStorage & source_storage,
    IDataPartStorage & new_storage,
    const String & bin_name,
    const ICompressionCodec & new_codec,
    size_t value_size,
    const MergeTreeDataPartChecksum & source_checksum,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    bool need_sync,
    const std::function<void()> & check_cancelled,
    BlockPositions & positions)
{
    RawCompressedBlockReader reader(source_storage.readFile(bin_name, read_settings, std::nullopt));
    auto out = new_storage.writeFile(bin_name, DBMS_DEFAULT_BUFFER_SIZE, write_settings);
    HashingWriteBuffer bin_hashing(*out);

    PODArray<char> decompressed;
    /// The bytes of a value split between two source blocks, together with the rest of the block
    /// that starts with them.
    PODArray<char> pending;
    PODArray<char> scratch;
    UInt64 source_offset = 0;
    UInt64 source_position = 0;
    UInt64 new_position = 0;

    /// A source block may be larger than a block the current writer produces (older writers did not
    /// cap the compressed block size), and with a weaker codec its compressed size could exceed the
    /// limit of the reader. Split such blocks into chunks of whole values bounded by the size limit of
    /// the writer; the marks are remapped through positions, so changed block boundaries are fine.
    /// A chain of expanding codecs can exceed the limit of the reader even for a block of an ordinary size,
    /// so the chunks are also bounded by the worst case of the new codec.
    const size_t max_block_size = maxBlockSizeForCodec(
        new_codec,
        value_size,
        std::max(
            value_size, MergeTreeWriterSettings::MAX_COMPRESS_BLOCK_SIZE - MergeTreeWriterSettings::MAX_COMPRESS_BLOCK_SIZE % value_size));

    auto emit_block = [&](const char * data, size_t size)
    {
        while (size > 0)
        {
            /// One oversized source block can be split into many chunks.
            check_cancelled();
            const size_t chunk_size = std::min(size, max_block_size);
            positions.new_block_starts.emplace_back(new_position, bin_hashing.count());
            new_position += chunk_size;
            writeCompressedBlock(bin_hashing, new_codec, data, static_cast<UInt32>(chunk_size), scratch);
            ProfileEvents::increment(ProfileEvents::MutationRecompressedBlocks);
            data += chunk_size;
            size -= chunk_size;
        }
    };

    while (true)
    {
        check_cancelled();

        size_t consumed = reader.readBlock(decompressed);
        if (consumed == 0)
            break;

        positions.source_block_starts[source_offset] = source_position;
        source_offset += consumed;
        source_position += decompressed.size();

        if (pending.empty() && decompressed.size() % value_size == 0)
        {
            emit_block(decompressed.data(), decompressed.size());
            continue;
        }

        pending.insert(decompressed.begin(), decompressed.end());
        const size_t whole_values_size = pending.size() - pending.size() % value_size;
        if (whole_values_size == 0)
            continue;

        emit_block(pending.data(), whole_values_size);
        const size_t remaining_size = pending.size() - whole_values_size;
        memmove(pending.data(), pending.data() + whole_values_size, remaining_size);
        pending.resize(remaining_size);
    }

    /// The stream of a fixed-size type always holds whole values, so this can only be the tail of a
    /// damaged stream; the codec decides whether it can compress it.
    if (!pending.empty())
        emit_block(pending.data(), pending.size());

    bin_hashing.finalize();
    /// A mark of the last granule may point at the end of the file.
    positions.source_block_starts[source_offset] = source_position;
    positions.decompressed_size = source_position;
    positions.new_file_size = bin_hashing.count();
    out->finalize();
    if (need_sync)
        out->sync();

    MergeTreeDataPartChecksum checksum;
    checksum.is_compressed = true;
    /// The decompressed content is byte-identical to the source, so the uncompressed hash does not
    /// change (this is exactly what `CHECK TABLE` recomputes by decompressing the file).
    checksum.uncompressed_size = source_checksum.uncompressed_size;
    checksum.uncompressed_hash = source_checksum.uncompressed_hash;
    checksum.file_size = bin_hashing.count();
    checksum.file_hash = bin_hashing.getHash();
    return checksum;
}

/// Rewrites the marks file `mrk_name`: every mark's `offset_in_compressed_file` and
/// `offset_in_decompressed_block` are remapped through `positions` (they only change when
/// `recompressBinFile` moved a block boundary); the per-granule row count is copied verbatim.
/// Returns the checksum of the written file. `check_cancelled` is invoked periodically while the
/// marks are processed.
MergeTreeDataPartChecksum rewriteMarksFile(
    const IDataPartStorage & source_storage,
    IDataPartStorage & new_storage,
    const String & mrk_name,
    size_t mark_size,
    bool compressed_marks,
    const CompressionCodecPtr & marks_codec,
    size_t marks_compress_block_size,
    const BlockPositions & positions,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    bool need_sync,
    const std::function<void()> & check_cancelled)
{
    /// The rest of the mark after the compressed and the decompressed offsets: the row count of
    /// the granule, for adaptive granularity.
    char tail[sizeof(UInt64)];
    if (mark_size < sizeof(UInt64) * 2 || mark_size > sizeof(UInt64) * 2 + sizeof(tail))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected mark size {} of {}", mark_size, mrk_name);
    const size_t tail_size = mark_size - sizeof(UInt64) * 2;

    /// The marks are remapped one by one while they are read from the source file and written to the
    /// new one, so the memory usage does not depend on the number of marks.
    std::unique_ptr<ReadBuffer> marks_in_holder;
    if (compressed_marks)
        marks_in_holder = std::make_unique<CompressedReadBufferFromFile>(source_storage.readFile(mrk_name, read_settings, std::nullopt));
    else
        marks_in_holder = source_storage.readFile(mrk_name, read_settings, std::nullopt);
    ReadBuffer & marks_in = *marks_in_holder;

    auto out = new_storage.writeFile(mrk_name, 4096, write_settings);
    HashingWriteBuffer file_hashing(*out);
    std::unique_ptr<CompressedWriteBuffer> compressor;
    std::unique_ptr<HashingWriteBuffer> uncompressed_hashing;
    if (compressed_marks)
    {
        compressor = std::make_unique<CompressedWriteBuffer>(file_hashing, marks_codec, marks_compress_block_size);
        uncompressed_hashing = std::make_unique<HashingWriteBuffer>(*compressor);
    }
    WriteBuffer & marks_out = compressed_marks ? static_cast<WriteBuffer &>(*uncompressed_hashing) : file_hashing;

    char mark[sizeof(UInt64) * 2 + sizeof(tail)];
    /// How often to check for cancellation while processing the marks.
    static constexpr size_t check_cancelled_every_marks = 8192;
    for (size_t i = 0;; ++i)
    {
        if (i % check_cancelled_every_marks == 0)
            check_cancelled();

        const size_t read_size = marks_in.read(mark, mark_size);
        if (read_size == 0)
            break;
        if (read_size != mark_size)
            throw Exception(
                ErrorCodes::CORRUPTED_DATA,
                "Marks file {} has a size which is not a multiple of the mark size {}: mark #{} has only {} bytes",
                mrk_name, mark_size, i, read_size);

        ReadBufferFromMemory mark_in(mark, mark_size);
        UInt64 source_offset_in_compressed_file = 0;
        UInt64 source_offset_in_decompressed_block = 0;
        readBinaryLittleEndian(source_offset_in_compressed_file, mark_in);
        readBinaryLittleEndian(source_offset_in_decompressed_block, mark_in);
        mark_in.readStrict(tail, tail_size);

        auto it = positions.source_block_starts.find(source_offset_in_compressed_file);
        if (it == positions.source_block_starts.end())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Mark #{} in {} points at compressed offset {} which is not a block boundary",
                i, mrk_name, source_offset_in_compressed_file);

        /// A block starts at or before the end of the decompressed data, so the subtraction does not underflow.
        /// Check before the addition, so that a corrupted offset cannot wrap around into a valid-looking position.
        if (source_offset_in_decompressed_block > positions.decompressed_size - it->second)
            throw Exception(
                ErrorCodes::CORRUPTED_DATA,
                "Mark #{} in {} points at offset {} in the decompressed block at {}, past the end of the decompressed data of size {}",
                i, mrk_name, source_offset_in_decompressed_block, it->second, positions.decompressed_size);

        const UInt64 position = it->second + source_offset_in_decompressed_block;
        UInt64 offset_in_compressed_file = positions.new_file_size;
        UInt64 offset_in_decompressed_block = 0;
        if (position < positions.decompressed_size)
        {
            /// The last new block starting at or before the position.
            auto block = std::ranges::upper_bound(
                positions.new_block_starts, position, std::less{}, [](const auto & block_start) { return block_start.first; });
            chassert(block != positions.new_block_starts.begin());
            --block;
            offset_in_compressed_file = block->second;
            offset_in_decompressed_block = position - block->first;
        }

        writeBinaryLittleEndian(offset_in_compressed_file, marks_out);
        writeBinaryLittleEndian(offset_in_decompressed_block, marks_out);
        marks_out.write(tail, tail_size);
    }

    MergeTreeDataPartChecksum checksum;
    if (compressed_marks)
    {
        uncompressed_hashing->finalize();
        compressor->finalize();
        file_hashing.finalize();

        checksum.is_compressed = true;
        checksum.uncompressed_size = uncompressed_hashing->count();
        checksum.uncompressed_hash = uncompressed_hashing->getHash();
    }
    else
    {
        file_hashing.finalize();
    }
    out->finalize();
    if (need_sync)
        out->sync();

    checksum.file_size = file_hashing.count();
    checksum.file_hash = file_hashing.getHash();
    return checksum;
}

/// Enumerates the data streams of `column` that actually exist in `part`, invoking `callback` with
/// the on-disk stream name (without extension) and the substream path for each. Mirrors the stream
/// enumeration done by the wide-part writer, so the same set of `.bin`/marks files is produced.
void forEachColumnStream(
    const IMergeTreeDataPart & part,
    const NameAndTypePair & column,
    const std::function<void(const String & stream_name, const ISerialization::SubstreamPath & substream_path)> & callback)
{
    auto serialization = part.getSerialization(column.name);
    std::unordered_set<String> processed_streams;

    ISerialization::StreamCallback stream_callback = [&](const ISerialization::SubstreamPath & substream_path)
    {
        if (ISerialization::isEphemeralSubcolumn(substream_path, substream_path.size()))
            return;

        /// Resolve the stream's on-disk name against the part's recorded files (its checksums) rather
        /// than recomputing it from the table's *current* `replace_long_file_name_to_hash` /
        /// `max_file_name_length` settings. Those settings can change after the part is written, and a
        /// name recomputed from the current settings would then not match the file actually on disk:
        /// the stream would be treated as absent, silently skipped, and the recompression would become
        /// a no-op. `getStreamNameForColumn` tries both the plain and the hashed name (and the
        /// alternative stream-file-name settings) and returns the one the part actually has, or
        /// `nullopt` when the stream is genuinely not present in this part.
        auto stream_name_opt = IMergeTreeDataPart::getStreamNameForColumn(
            column, substream_path, IMergeTreeDataPart::DATA_FILE_EXTENSION, part.checksums, part.storage.getSettings());
        if (!stream_name_opt)
            return;
        const String & stream_name = *stream_name_opt;

        /// Shared offsets substream of a Nested type appears once per element but is written only once.
        if (!processed_streams.insert(stream_name).second)
            return;

        callback(stream_name, substream_path);
    };

    serialization->enumerateStreams(stream_callback, column.type);
}

}

NameSet getColumnDataStreamFileNames(
    const IMergeTreeDataPart & part,
    const NameAndTypePair & column)
{
    const String marks_extension = part.index_granularity_info.mark_type.getFileExtension();
    NameSet result;
    forEachColumnStream(part, column, [&](const String & stream_name, const ISerialization::SubstreamPath &)
    {
        result.insert(stream_name + IMergeTreeDataPart::DATA_FILE_EXTENSION);
        result.insert(stream_name + marks_extension);
    });
    return result;
}

void recompressColumnStreams(
    const IMergeTreeDataPart & source_part,
    IMergeTreeDataPart & new_data_part,
    const NameAndTypePair & column,
    const StorageMetadataPtr & metadata_snapshot,
    const CompressionCodecPtr & default_codec,
    const MergeTreeSettings & storage_settings,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    bool need_sync,
    const std::function<void()> & check_cancelled,
    NameSet & recompressed_streams,
    MergeTreeDataPartChecksums & checksums)
{
    /// Resolve the column's effective codec exactly as the wide-part writer does
    /// (`IMergeTreeDataPartWriter::getCodecDescriptionOrDefault`).
    ASTPtr effective_codec_desc = default_codec->getFullCodecDescription();
    if (const auto * column_desc = metadata_snapshot->getColumns().tryGet(column.name))
        if (column_desc->codec)
            effective_codec_desc = column_desc->codec;

    /// Marks parameters (same for every substream of a wide part).
    const auto & granularity_info = source_part.index_granularity_info;
    const bool compressed_marks = granularity_info.mark_type.compressed;
    const size_t mark_size = granularity_info.getMarkSizeInBytes(1);
    const String marks_extension = granularity_info.mark_type.getFileExtension();

    CompressionCodecPtr marks_codec;
    size_t marks_compress_block_size = 0;
    if (compressed_marks)
    {
        ParserCodec codec_parser;
        auto ast = parseQuery(
            codec_parser,
            "(" + Poco::toUpper(String(storage_settings[MergeTreeSetting::marks_compression_codec])) + ")",
            0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
        marks_codec = CompressionCodecFactory::instance().get(ast, nullptr);
        marks_compress_block_size = std::min<size_t>(
            storage_settings[MergeTreeSetting::marks_compress_block_size], MergeTreeWriterSettings::MAX_COMPRESS_BLOCK_SIZE);
    }

    const IDataPartStorage & source_storage = source_part.getDataPartStorage();
    IDataPartStorage & new_storage = new_data_part.getDataPartStorage();

    forEachColumnStream(source_part, column, [&](const String & stream_name, const ISerialization::SubstreamPath & substream_path)
    {
        /// A stream shared by several recompressed columns (the offsets stream of `Nested` siblings
        /// with `share_nested_offsets`, where `n.a`/`n.b` share `n.size0`) must be rewritten exactly
        /// once. The first column to reach it rewrites it; the rest skip it, mirroring the wide-part
        /// writer, which also writes a shared offsets stream only once. Skipping here also leaves the
        /// checksums this stream already produced untouched.
        if (!recompressed_streams.insert(stream_name).second)
            return;

        check_cancelled();

        const String bin_name = stream_name + IMergeTreeDataPart::DATA_FILE_EXTENSION;

        const auto & subtype = substream_path.back().data.type;
        CompressionCodecPtr new_codec;
        if (ISerialization::isSpecialCompressionAllowed(substream_path))
            new_codec = CompressionCodecFactory::instance().get(effective_codec_desc, subtype.get(), default_codec);
        else
            new_codec = CompressionCodecFactory::instance().get(effective_codec_desc, nullptr, default_codec, /*only_generic=*/ true);

        /// Keep whole values in every block, as the wide-part writer does (`roundCompressBlockSizeToWholeValues`).
        size_t value_size = 1;
        if (subtype && subtype->isValueUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion())
            value_size = subtype->getSizeOfValueInMemory();

        const auto & source_bin_checksum = checksums.files.at(bin_name);

        BlockPositions positions;
        checksums.files[bin_name] = recompressBinFile(
            source_storage, new_storage, bin_name, *new_codec, value_size, source_bin_checksum, read_settings, write_settings,
            need_sync, check_cancelled, positions);

        const String mrk_name = stream_name + marks_extension;
        checksums.files[mrk_name] = rewriteMarksFile(
            source_storage, new_storage, mrk_name, mark_size, compressed_marks, marks_codec, marks_compress_block_size,
            positions, read_settings, write_settings, need_sync, check_cancelled);
    });
}

}
