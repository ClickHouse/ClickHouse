#include <GPU/QueryPlan/MergeTreeCompressedColumnsReader.h>

#include <Common/Priority.h>

#include <Compression/ICompressionCodec.h>

#include <DataTypes/IDataType.h>
#include <Interpreters/Context.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/LoadedMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeDataPartCompact.h>
#include <Storages/MergeTree/MergeTreeReaderStream.h>

#include <city.h>

#include <algorithm>
#include <limits>
#include <optional>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int SEEK_POSITION_OUT_OF_BOUND;
}

namespace
{

/// The column of the marks of `column` in `part`: 0 of a wide part.
size_t markColumnOf(const IMergeTreeDataPart & part, const NameAndTypePair & column)
{
    if (part.getType() != MergeTreeDataPartType::Compact)
        return 0;
    const auto position = part.getColumnPosition(column.name);
    if (!position)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Compact part {} has no column {}", part.name, column.name);
    if (part.index_granularity_info.mark_type.with_substreams)
        return part.getColumnsSubstreams().getFirstSubstreamPosition(*position);
    return *position;
}

/// The stream of `column` of a wide part at `substream_path`, read by its `ranges`.
std::unique_ptr<MergeTreeReaderStream> openStream(
    const IMergeTreeDataPart & part,
    const NameAndTypePair & column,
    const MergeTreeReaderSettings & settings,
    const MarkRanges & ranges,
    const ISerialization::SubstreamPath & substream_path)
{
    const size_t marks_count = part.getMarksCount();
    /// The marks of every stream load at once in the background, as `MergeTreeReaderWide` loads them, rather than one
    /// stream after another, a round trip each on a remote disk, once the first range is started.
    auto * load_marks_threadpool = settings.load_marks_asynchronously ? &part.storage.getContext()->getLoadMarksThreadpool() : nullptr;
    const auto part_info = std::make_shared<LoadedMergeTreeDataPartInfoForReader>(part.shared_from_this(), std::make_shared<AlterConversions>());

    chassert(part.getType() == MergeTreeDataPartType::Wide);

    const auto stream_name = IMergeTreeDataPart::getStreamNameForColumn(
        column, substream_path, ".bin", part.checksums, part.storage.getSettings());
    if (!stream_name)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} has no file for a stream of column {}", part.name, column.name);

    auto marks_loader = std::make_shared<MergeTreeMarksLoader>(
        part_info,
        part.storage.getContext()->getMarkCache().get(),
        part.index_granularity_info.getMarksFilePath(*stream_name),
        marks_count,
        part.index_granularity_info,
        settings.save_marks_in_cache,
        settings.read_settings,
        load_marks_threadpool,
        /*num_columns_in_mark=*/ 1,
        settings.use_streaming_marks_compression);
    marks_loader->startAsyncLoad();

    return std::make_unique<MergeTreeReaderStreamSingleColumn>(
        part.getDataPartStoragePtr(),
        *stream_name,
        ".bin",
        marks_count,
        ranges,
        settings,
        /*uncompressed_cache=*/ nullptr,
        part.getFileSizeOrZero(*stream_name + ".bin"),
        std::move(marks_loader),
        ReadBufferFromFileBase::ProfileCallback{},
        CLOCK_MONOTONIC_COARSE);
}

/// The columns of the marks of a compact part: its columns, or the substreams of them.
size_t compactColumnsInMark(const IMergeTreeDataPart & part)
{
    return part.index_granularity_info.mark_type.with_substreams ? part.getColumnsSubstreams().getTotalSubstreams()
                                                                 : part.getColumns().size();
}

std::shared_ptr<MergeTreeMarksLoader> compactMarksLoader(const IMergeTreeDataPart & part, const MergeTreeReaderSettings & settings, bool asynchronously)
{
    auto * load_marks_threadpool
        = asynchronously && settings.load_marks_asynchronously ? &part.storage.getContext()->getLoadMarksThreadpool() : nullptr;
    return std::make_shared<MergeTreeMarksLoader>(
        std::make_shared<LoadedMergeTreeDataPartInfoForReader>(part.shared_from_this(), std::make_shared<AlterConversions>()),
        part.storage.getContext()->getMarkCache().get(),
        part.index_granularity_info.getMarksFilePath(MergeTreeDataPartCompact::DATA_FILE_NAME),
        part.getMarksCount(),
        part.index_granularity_info,
        settings.save_marks_in_cache,
        settings.read_settings,
        load_marks_threadpool,
        compactColumnsInMark(part),
        settings.use_streaming_marks_compression);
}

/// The one stream of `data.bin` of a compact part, which every column of it reads, read by its `ranges`.
std::shared_ptr<MergeTreeReaderStream> openCompactStream(
    const IMergeTreeDataPart & part, const MergeTreeReaderSettings & settings, const MarkRanges & ranges)
{
    /// Every column is in `data.bin`, with a mark of each granule of each column: a granule after another, each column of a
    /// granule after another, or, of a part written in stripes, a column of a stripe of granules after another. One stream
    /// reads the file through, rather than one of each column, which on a remote disk would each read the blocks of the
    /// other columns too.
    auto marks_loader = compactMarksLoader(part, settings, true);
    marks_loader->startAsyncLoad();

    return std::make_shared<MergeTreeReaderStreamAllOfMultipleColumns>(
        part.getDataPartStoragePtr(),
        MergeTreeDataPartCompact::DATA_FILE_NAME,
        MergeTreeDataPartCompact::DATA_FILE_EXTENSION,
        part.getMarksCount(),
        ranges,
        settings,
        /*uncompressed_cache=*/ nullptr,
        part.getFileSizeOrZero(MergeTreeDataPartCompact::DATA_FILE_NAME_WITH_EXTENSION),
        std::move(marks_loader),
        ReadBufferFromFileBase::ProfileCallback{},
        CLOCK_MONOTONIC_COARSE);
}

/// The decompressed bytes of the file of the values of `column` in a wide `part`.
size_t valuesBytesOf(const IMergeTreeDataPart & part, const NameAndTypePair & column)
{
    const auto stream_name = IMergeTreeDataPart::getStreamNameForColumn(column, {}, ".bin", part.checksums, part.storage.getSettings());
    if (!stream_name)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} has no file for a stream of column {}", part.name, column.name);
    return part.checksums.files.at(*stream_name + ".bin").uncompressed_size;
}

}

/// A stream of a column read by ranges of marks: of a range, from the block its first row is in, the rows before it left
/// out. A stream of a fixed width takes the bytes of the rows of the range; that of the bytes of strings, whose rows are
/// as long as their sizes say, the bytes up to where the mark after the range is.
struct MergeTreeCompressedColumnsReader::ColumnStream
{
    ColumnStream(
        const IMergeTreeDataPart & data_part,
        const NameAndTypePair & column_,
        size_t column_index_,
        Stream which_,
        const MergeTreeReaderSettings & settings,
        const MarkRanges & mark_ranges,
        std::optional<size_t> element_size_,
        std::shared_ptr<MergeTreeReaderStream> compact_stream_,
        std::shared_ptr<size_t> compact_offset_)
        : stream(compact_stream_
                     ? std::move(compact_stream_)
                     : std::shared_ptr<MergeTreeReaderStream>(
                           openStream(data_part, column_, settings, mark_ranges, which_ == Stream::Sizes ? stringSizesPath() : ISerialization::SubstreamPath{})))
        , compact_offset(std::move(compact_offset_))
        , mark_column(markColumnOf(data_part, column_))
        , name(column_.name)
        , part_name(data_part.name)
        , column_index(column_index_)
        , which(which_)
        , element_size(element_size_)
        , granularity(*data_part.index_granularity)
        , rows_of_part(data_part.rows_count)
        , marks_count(data_part.getMarksCount())
        , stream_bytes(element_size_ ? 0 : valuesBytesOf(data_part, column_))
        , right_mark(mark_ranges.empty() ? 0 : mark_ranges.back().end)
    {
    }

    /// Of a compact part, the stream of `data.bin` that every column reads, a granule of a column after another; and where
    /// in the file it is.
    std::shared_ptr<MergeTreeReaderStream> stream;
    const std::shared_ptr<size_t> compact_offset;
    /// The column of the marks of the stream: of a compact part, where the column is among those of `data.bin`.
    const size_t mark_column;
    /// Of a compact part, whose blocks of a column are of a granule each, the granule read, where the range ends, and the
    /// bytes of the granule, and of them read.
    size_t granule = 0;
    size_t range_end_mark = 0;
    size_t granule_bytes = 0;
    size_t granule_read = 0;
    const String name;
    const String part_name;
    const size_t column_index;
    const Stream which;
    /// The bytes of a row, of a stream of a fixed width.
    const std::optional<size_t> element_size;
    const MergeTreeIndexGranularity & granularity;
    /// Of the bytes of strings, to count their rows by: the rows of the part, and the bytes of the stream in it.
    const size_t rows_of_part;
    const size_t marks_count;
    const size_t stream_bytes;
    /// Where the last range ends: the stream reads up to it from the first range on, as moving where it reads up to would
    /// drop what it prefetched.
    const size_t right_mark;

    size_t range_bytes = 0;
    size_t bytes_to_skip = 0;
    size_t bytes_read = 0;
    bool done = false;
    /// Where in the file the next block of the stream starts, once a range is started; and, of the bytes of strings, where
    /// the rows of the range end, at the mark after it, at the end of the file without it.
    std::optional<size_t> block_start;
    std::optional<MarkInCompressedFile> range_end;

    /// The last block read, of which a range took only the first rows: the next range, of the marks right after, starts in
    /// it. It is given again rather than read after a seek back to it, which would drop what the stream prefetched.
    struct LastBlock
    {
        size_t offset_in_file = 0;
        String data;
        size_t decompressed_bytes = 0;
    };
    std::optional<LastBlock> last_block;
    /// That the next block is `last_block`, again.
    bool replay_last_block = false;

    static size_t bytesInFile(const CompressedReadBufferBase::CompressedBlock & block)
    {
        return sizeof(CityHash_v1_0_2::uint128) + block.data.size();
    }

    /// Of the bytes of strings, the rows they make were every row as long as the average one.
    size_t rowsRead() const
    {
        if (element_size)
            return bytes_read / *element_size;
        if (stream_bytes == 0)
            return 0;
        return static_cast<size_t>(static_cast<unsigned __int128>(bytes_read) * rows_of_part / stream_bytes);
    }

    void startRange(const MarkRange & range, size_t num_rows)
    {
        bytes_read = 0;
        done = false;
        range_bytes = num_rows * element_size.value_or(0);
        stream->adjustRightMark(right_mark);

        if (compact_offset)
        {
            granule = range.begin;
            range_end_mark = range.end;
            granule_read = 0;
            granule_bytes = granularity.getMarkRows(granule) * *element_size;
            skipEmptyGranules();
            return;
        }

        const MarkInCompressedFile begin = stream->getMark(range.begin, mark_column);
        bytes_to_skip = begin.offset_in_decompressed_block;

        /// A range right after the last one goes on from where the stream is, so that what it prefetched is kept.
        replay_last_block = last_block && last_block->offset_in_file == begin.offset_in_compressed_file;
        if (!replay_last_block)
        {
            last_block.reset();
            if (block_start != begin.offset_in_compressed_file)
            {
                stream->seekToMark(range.begin);
                block_start = begin.offset_in_compressed_file;
            }
        }

        range_end.reset();
        if (!element_size && range.end < marks_count)
            range_end = stream->getMark(range.end, mark_column);
    }

    void skipEmptyGranules()
    {
        while (granule_bytes == 0)
        {
            ++granule;
            if (granule == range_end_mark)
            {
                done = true;
                return;
            }
            granule_bytes = granularity.getMarkRows(granule) * *element_size;
        }
    }

    /// Of a compact part, the next block of the column in the granule. The one stream of `data.bin` is where another
    /// column left it: it goes on from there if the block of this one is next in the file, as it is when the columns of a
    /// granule are read one after another, and seeks to it otherwise.
    std::optional<ColumnBlock> readCompactBlock()
    {
        size_t skipped = 0;
        if (granule_read == 0)
        {
            const MarkInCompressedFile mark = stream->getMark(granule, mark_column);
            if (*compact_offset != mark.offset_in_compressed_file)
            {
                stream->seekToMarkAndColumn(granule, mark_column);
                *compact_offset = mark.offset_in_compressed_file;
            }
            skipped = mark.offset_in_decompressed_block;
        }

        auto block = stream->readCompressedBlock();
        if (!block)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Compact part {} ends before granule {} of column {} is read", part_name, granule, name);
        *compact_offset += bytesInFile(*block);

        if (skipped > block->decompressed_bytes)
            throw Exception(
                ErrorCodes::SEEK_POSITION_OUT_OF_BOUND,
                "A mark of column {} of part {} is at byte {} of a block of {} bytes",
                name,
                part_name,
                skipped,
                block->decompressed_bytes);
        const size_t kept = std::min(block->decompressed_bytes - skipped, granule_bytes - granule_read);
        /// The block holds more than the column of the granule, when the part is not compressed by columns: whatever reads
        /// the rest seeks back to it.
        if (skipped + kept < block->decompressed_bytes)
            *compact_offset = std::numeric_limits<size_t>::max();

        granule_read += kept;
        bytes_read += kept;
        if (granule_read == granule_bytes)
        {
            granule_read = 0;
            granule_bytes = 0;
            skipEmptyGranules();
        }

        std::optional<ColumnBlock> result;
        if (kept != 0)
            result = ColumnBlock{.column = column_index, .stream = which, .block = *block, .skipped = skipped, .kept = kept};
        return result;
    }

    /// Of a compact part, where in `data.bin` the column of the granule being read starts.
    std::pair<size_t, size_t> positionInFile() const
    {
        const MarkInCompressedFile mark = stream->getMark(granule, mark_column);
        return {mark.offset_in_compressed_file, mark.offset_in_decompressed_block};
    }

    /// Its next block of the range, none if the range keeps nothing of it.
    std::optional<ColumnBlock> readBlock()
    {
        if (compact_offset)
            return readCompactBlock();

        /// Where in the file the block starts.
        const size_t block_offset = replay_last_block ? last_block->offset_in_file : *block_start;
        /// The rows of the range end before this block, or at its start.
        if (range_end
            && (block_offset > range_end->offset_in_compressed_file
                || (block_offset == range_end->offset_in_compressed_file && range_end->offset_in_decompressed_block == 0)))
        {
            done = true;
            return {};
        }

        std::optional<CompressedReadBufferBase::CompressedBlock> block;
        if (replay_last_block)
        {
            replay_last_block = false;
            block = CompressedReadBufferBase::CompressedBlock{.data = last_block->data, .decompressed_bytes = last_block->decompressed_bytes};
        }
        else
        {
            last_block.reset();
            block = stream->readCompressedBlock();
            if (!block)
            {
                done = true;
                return {};
            }
            *block_start += bytesInFile(*block);
        }
        /// The rows of the range end in this block.
        const bool ends_in_block = range_end && block_offset == range_end->offset_in_compressed_file;

        /// Only the first block of a range skips bytes, those before the mark it starts at, which is in the block, as
        /// `CompressedReadBufferFromFile` checks.
        if (bytes_to_skip > block->decompressed_bytes)
            throw Exception(
                ErrorCodes::SEEK_POSITION_OUT_OF_BOUND,
                "A mark of column {} of part {} is at byte {} of a block of {} bytes",
                name,
                part_name,
                bytes_to_skip,
                block->decompressed_bytes);
        const size_t skipped = bytes_to_skip;
        bytes_to_skip = 0;
        size_t kept = block->decompressed_bytes - skipped;
        if (element_size)
            kept = std::min(kept, range_bytes - bytes_read);
        if (ends_in_block)
        {
            const size_t end = range_end->offset_in_decompressed_block;
            if (end > block->decompressed_bytes || end < skipped)
                throw Exception(
                    ErrorCodes::SEEK_POSITION_OUT_OF_BOUND,
                    "The mark after a range of column {} of part {} is at byte {} of a block of {} bytes, from byte {}",
                    name,
                    part_name,
                    end,
                    block->decompressed_bytes,
                    skipped);
            kept = end - skipped;
            done = true;
        }

        bytes_read += kept;
        if (element_size && bytes_read == range_bytes)
            done = true;
        /// The range takes the block up to some row, and the next range, from it on.
        if (done && skipped + kept < block->decompressed_bytes)
        {
            last_block = LastBlock{
                .offset_in_file = block_offset, .data = String(block->data), .decompressed_bytes = block->decompressed_bytes};
            block->data = last_block->data;
        }

        std::optional<ColumnBlock> result;
        if (kept != 0)
            result = ColumnBlock{.column = column_index, .stream = which, .block = *block, .skipped = skipped, .kept = kept};
        return result;
    }

    /// Reads the next piece in the background, if it does not already: a read buffer of a remote disk then has it once
    /// it is asked for, rather than waiting for the request then.
    void prefetch() const
    {
        if (!done)
            stream->getDataBuffer()->prefetch(Priority{});
    }
};

MergeTreeCompressedColumnsReader::MergeTreeCompressedColumnsReader(
    const IMergeTreeDataPart & part_,
    const std::vector<NameAndTypePair> & columns,
    const MergeTreeReaderSettings & settings,
    const MarkRanges & ranges_)
    : part(part_)
    , ranges(ranges_)
    , prefetches(part_.isStoredOnRemoteDisk() && settings.read_settings.remote_fs_settings.prefetch)
{
    std::shared_ptr<MergeTreeReaderStream> compact_stream;
    std::shared_ptr<size_t> compact_offset;
    if (part.getType() == MergeTreeDataPartType::Compact)
    {
        compact_stream = openCompactStream(part, settings, ranges);
        compact_offset = std::make_shared<size_t>(std::numeric_limits<size_t>::max());
    }

    for (size_t i = 0; i < columns.size(); ++i)
    {
        const NameAndTypePair & column = columns[i];
        /// Its `.bin` file holds every value of the part only under the default serialization: a sparse one leaves the
        /// default values out, and keeps their positions in a stream of its own.
        /// Its file holds the values as the part's type has them, which an `ALTER` of the type does not change.
        const auto part_column = part.tryGetColumn(column.name);
        if (!part_column || !part_column->type->equals(*column.type))
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Column {} of type {} is read as compressed blocks from part {}, which has it {}",
                column.name,
                column.type->getName(),
                part.name,
                part_column ? "of type " + part_column->type->getName() : "not");

        const auto kinds = part.getSerialization(column.name)->getKindStack();
        if (kinds != ISerialization::KindStack{ISerialization::Kind::DEFAULT})
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Column {} of part {} is read as compressed blocks, but its serialization is {}, not the default",
                column.name,
                part.name,
                ISerialization::kindStackToString(kinds));

        if (part.getType() == MergeTreeDataPartType::Compact && isString(*column.type))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Column {} of compact part {} is a string, which is read on the GPU only of wide parts", column.name, part.name);

        if (!isString(*column.type))
        {
            streams.push_back(std::make_unique<ColumnStream>(
                part, column, i, Stream::Values, settings, ranges, column.type->getSizeOfValueInMemory(), compact_stream, compact_offset));
            continue;
        }
        /// The sizes first: of streams as far behind, the first is read, and the sizes tell how long the bytes are.
        streams.push_back(std::make_unique<ColumnStream>(part, column, i, Stream::Sizes, settings, ranges, sizeof(UInt64), nullptr, nullptr));
        streams.push_back(std::make_unique<ColumnStream>(part, column, i, Stream::Values, settings, ranges, std::nullopt, nullptr, nullptr));
    }
}

MergeTreeCompressedColumnsReader::~MergeTreeCompressedColumnsReader() = default;

bool MergeTreeCompressedColumnsReader::compactBlocksHoldOneColumn(
    const IMergeTreeDataPart & part, const std::vector<NameAndTypePair> & columns, const MergeTreeReaderSettings & settings)
{
    chassert(part.getType() == MergeTreeDataPartType::Compact);
    if (part.getMarksCount() == 0)
        return true;

    /// A part is written with `compress_per_column_in_compact_parts` or without it throughout, so that its first granule
    /// tells: the column of it starts a block, and the next column, or the next granule, starts another one.
    const size_t num_columns_in_mark = compactColumnsInMark(part);
    const auto marks = compactMarksLoader(part, settings, false)->loadMarks();
    for (const auto & column : columns)
    {
        const size_t mark_column = markColumnOf(part, column);
        if (marks->getMark(0, mark_column).offset_in_decompressed_block != 0)
            return false;
        if (mark_column + 1 < num_columns_in_mark && marks->getMark(0, mark_column + 1).offset_in_decompressed_block != 0)
            return false;
    }
    return true;
}

ISerialization::SubstreamPath MergeTreeCompressedColumnsReader::stringSizesPath()
{
    ISerialization::SubstreamPath path;
    path.push_back(ISerialization::Substream::StringSizes);
    return path;
}

std::optional<size_t> MergeTreeCompressedColumnsReader::nextRange()
{
    if (std::exchange(started_ahead, false))
        return range_rows;
    if (range_rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A range of part {} read on the GPU is started before the last one ends", part.name);
    if (!startNextRange())
        return {};
    return range_rows;
}

std::optional<MergeTreeCompressedColumnsReader::ColumnBlock> MergeTreeCompressedColumnsReader::readBlock()
{
    if (!range_rows || started_ahead)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A block of part {} read on the GPU outside of a range", part.name);

    /// The stream read last gets its next piece in the background while the others are read and the caller stages the
    /// block, so that a reader has a request in flight for each of its streams rather than one at a time.
    if (to_prefetch)
    {
        streams[*to_prefetch]->prefetch();
        to_prefetch.reset();
    }

    while (const auto behind = streamBehind())
    {
        ColumnStream & stream = *streams[*behind];
        auto block = stream.readBlock();
        if (!block)
        {
            if (prefetches)
                stream.prefetch();
            continue;
        }
        if (prefetches)
            to_prefetch = *behind;
        return block;
    }

    checkRowsRead(*range_rows);
    range_rows.reset();
    return {};
}

void MergeTreeCompressedColumnsReader::prefetchStart()
{
    if (!prefetches || range_rows || !startNextRange())
        return;
    started_ahead = true;
    for (const auto & stream : streams)
        stream->prefetch();
}

bool MergeTreeCompressedColumnsReader::startNextRange()
{
    while (next_range < ranges.size())
    {
        const MarkRange & range = ranges[next_range];
        ++next_range;
        const size_t num_rows = part.index_granularity->getRowsCountInRange(range);
        if (num_rows == 0)
            continue;
        for (auto & stream : streams)
            stream->startRange(range, num_rows);
        range_rows = num_rows;
        return true;
    }
    return false;
}

std::optional<size_t> MergeTreeCompressedColumnsReader::streamBehind() const
{
    std::optional<size_t> behind;
    /// Of a compact part, the column of the granule first in `data.bin` that is not read yet, by its mark, so that the one
    /// stream goes only forward through the file: whether the file is a granule after another or, written in stripes, a
    /// column of a stripe of granules after another. A column in the middle of a granule is at the position of the
    /// granule's start, before any other, and goes on.
    if (part.getType() == MergeTreeDataPartType::Compact)
    {
        std::pair<size_t, size_t> behind_position;
        for (size_t i = 0; i < streams.size(); ++i)
        {
            const ColumnStream & stream = *streams[i];
            if (stream.done)
                continue;
            const auto position = stream.positionInFile();
            if (!behind || position < behind_position)
            {
                behind = i;
                behind_position = position;
            }
        }
        return behind;
    }

    for (size_t i = 0; i < streams.size(); ++i)
    {
        if (!streams[i]->done && (!behind || streams[i]->rowsRead() < streams[*behind]->rowsRead()))
            behind = i;
    }
    return behind;
}

void MergeTreeCompressedColumnsReader::checkRowsRead(size_t num_rows) const
{
    /// The bytes of a `String` are as many as its sizes say, which the caller checks.
    for (const auto & stream : streams)
    {
        if (stream->element_size && stream->bytes_read != stream->range_bytes)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Column {} of part {} holds {} bytes{}, where {} rows of {} bytes are read",
                stream->name,
                part.name,
                stream->bytes_read,
                stream->which == Stream::Sizes ? " of sizes" : "",
                num_rows,
                *stream->element_size);
    }
}

}
