#pragma once

#include <Compression/CompressedReadBufferBase.h>
#include <Core/NamesAndTypes.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Storages/MergeTree/MarkRange.h>
#include <Storages/MergeTree/MergeTreeIOSettings.h>

#include <memory>
#include <optional>
#include <vector>

namespace DB
{

class IMergeTreeDataPart;
class MergeTreeReaderStream;

/** Reads columns of a wide part by their marks, as `MergeTreeReaderWide` reads them but without the uncompressed cache,
  * for a caller that decompresses them elsewhere, such as a GPU: as the compressed blocks they are stored in.
  *
  * It reads the streams of the columns by ranges of marks, each range of every stream from the block its first row is in,
  * by the marks of the stream, so that once `readBlock` has no more blocks of a range, the caller has every column of
  * exactly its rows. The streams of a range are read together, always the one that is furthest behind in rows.
  *
  * A column of values of varying width - a `String` - is two streams: its bytes, in the column's own file, and their
  * sizes, in the `.size` stream. Both are of exactly the rows of a range, by the marks of each, and the rows of its bytes
  * are counted as if every row were as long as the average one, to read the streams together.
  */
class MergeTreeCompressedColumnsReader
{
public:
    enum class Stream
    {
        /// The column's own file: its values, or the bytes of a column of varying width.
        Values,
        /// Of a column of varying width, the `.size` stream: a `UInt64` per row.
        Sizes,
    };

    /// A block of a stream of column `column`, as it is stored. Of its decompressed bytes, the column takes `kept` from
    /// `skipped` on: a read of a range of marks takes a block whole, and the rows before and after the range out of it.
    struct ColumnBlock
    {
        size_t column;
        Stream stream;
        CompressedReadBufferBase::CompressedBlock block;
        size_t skipped;
        size_t kept;
    };

    /// Reads the `ranges` of `part` as the compressed blocks of its columns.
    MergeTreeCompressedColumnsReader(
        const IMergeTreeDataPart & part,
        const std::vector<NameAndTypePair> & columns,
        const MergeTreeReaderSettings & settings,
        const MarkRanges & ranges);

    ~MergeTreeCompressedColumnsReader();

    /// Starts the next range of marks: the rows of it, none after the last.
    std::optional<size_t> nextRange();

    /// The next block of the range, of the stream furthest behind, whose payload is valid until the next call; none once
    /// every column has read through the range.
    std::optional<ColumnBlock> readBlock();

    /// Of a part on a remote disk with `remote_filesystem_read_prefetch`: starts the first range and prefetches the first
    /// piece of each column, for a part opened ahead. Reading prefetches the next piece of a column after each one.
    void prefetchStart();

    /// The stream of `column` of a wide part at `substream_path`, read by its `ranges`.
    static std::unique_ptr<MergeTreeReaderStream> openStream(
        const IMergeTreeDataPart & part,
        const NameAndTypePair & column,
        const MergeTreeReaderSettings & settings,
        const MarkRanges & ranges,
        const ISerialization::SubstreamPath & substream_path = {});

    /// The one stream of `data.bin` of a compact part, which every column of it reads, read by its `ranges`.
    static std::shared_ptr<MergeTreeReaderStream> openCompactStream(
        const IMergeTreeDataPart & part, const MergeTreeReaderSettings & settings, const MarkRanges & ranges);

    /// Whether each block of `data.bin` of a compact part that holds any of `columns` of a granule holds nothing else, as
    /// the part is written with `compress_per_column_in_compact_parts`: the device then takes every block whole.
    static bool compactBlocksHoldOneColumn(
        const IMergeTreeDataPart & part, const std::vector<NameAndTypePair> & columns, const MergeTreeReaderSettings & settings);

    static ISerialization::SubstreamPath stringSizesPath();

    /// The column of the marks of `column` in `part`: 0 of a wide part.
    static size_t markColumnOf(const IMergeTreeDataPart & part, const NameAndTypePair & column);

    /// The decompressed bytes of the stream of `column` at `substream_path` in `part`.
    static size_t streamBytesOf(const IMergeTreeDataPart & part, const NameAndTypePair & column, const ISerialization::SubstreamPath & substream_path);

private:
    struct ColumnStream;

    /// Starts the next range of rows, returns false if there is none.
    bool startNextRange();
    /// The stream of the current range furthest behind in rows, none once the range is read.
    std::optional<size_t> streamBehind() const;
    /// Checks that every stream of a fixed width has exactly `num_rows` rows of the range read.
    void checkRowsRead(size_t num_rows) const;

    const IMergeTreeDataPart & part;
    const MarkRanges ranges;
    const bool prefetches;
    /// Of a compact part, whose columns are read by one stream of `data.bin`.
    const bool compact;
    /// Of each column, its sizes, if it has, and its values.
    std::vector<std::unique_ptr<ColumnStream>> streams;

    size_t next_range = 0;
    /// The rows of the range being read.
    std::optional<size_t> range_rows;
    /// That `prefetchStart` started the range, which `nextRange` then gives.
    bool started_ahead = false;
    /// The stream of the last block read, which gets its next piece in the background once the caller has taken it.
    std::optional<size_t> to_prefetch;
};

}
