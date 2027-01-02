#pragma once
#include <Compression/CompressedReadBufferFromFile.h>
#include <IO/ReadBuffer.h>
#include <Storages/MergeTree/MarkRange.h>
#include <Storages/MergeTree/MergeTreeIOSettings.h>
#include <Storages/MergeTree/MergeTreeMarksLoader.h>
#include <base/defines.h>
#include <Common/CacheLine.h>
#include <Common/VectorWithMemoryTracking.h>

#include <array>
#include <compare>
#include <limits>
#include <mutex>
#include <optional>
#include <span>


namespace DB
{

class IDataPartStorage;
using DataPartStoragePtr = std::shared_ptr<const IDataPartStorage>;

class UncompressedCache;
class CachedCompressedReadBuffer;

struct RuntimeDataflowStatisticsBlock;

/// The ranges of the files the readers of a read load, counted into its statistics, each range once however many
/// readers load it. The memory the ranges hold is charged to `automatic_parallel_replicas_max_counted_ranges` as it
/// grows, and given back when they are freed. The ranges grow only while the charge, with the growth, is within the
/// limit, or within twice the limit while a sweep frees them; past it, the bytes of the ranges of every registry of the
/// statistics are counted and the ranges are freed first, so a block loaded both before and after is counted twice. The
/// limit is checked before the charge, not with it, so the readers growing their ranges at once may each exceed it by
/// their growth. The bytes of the ranges left are counted when the registry is destroyed, before the statistics are,
/// since it holds them.
class ReadRangesRegistry
{
public:
    /// The range [begin, end) of the file `file`, which is a hash of its path.
    struct Range
    {
        UInt64 file;
        UInt64 begin;
        UInt64 end;

        auto operator<=>(const Range &) const = default;
    };
    using Ranges = VectorWithMemoryTracking<Range>;

    /// What a reader loaded from a file since it last registered. The reader reads each file by a stream of its own,
    /// whose buffer appends the ranges here, see `CompressedReadBufferBase::setRangesReadSink`.
    struct FileRanges
    {
        CompressedBlockRanges ranges;
        /// The file, see `getFileKey`. Set by the reader when it attaches the sink, before anything is read.
        UInt64 file = 0;
        /// The position in the ranges of the shard of the range of this file added or extended last. The next ranges
        /// of a file mostly continue that one, so they extend it in place instead of being appended. It is only a hint:
        /// a merge or a sweep moves the ranges, so before using it the registry checks that the position is among the
        /// ranges appended since the last merge, and that the range there is of this file and touches the new one.
        size_t last_range = std::numeric_limits<size_t>::max();
    };

    /// `duplicated` is that of the `RuntimeDataflowStatisticsCacheUpdater` of the read.
    ReadRangesRegistry(std::shared_ptr<RuntimeDataflowStatisticsBlock> block_, bool duplicated_);
    ~ReadRangesRegistry();

    /// The key of the file `file_name` of the part whose path has the hash `part`.
    static UInt64 getFileKey(UInt64 part, std::string_view file_name);

    /// Adds what a reader loaded from `files` since its last call to the counted ranges, and clears it.
    void registerRanges(std::span<FileRanges * const> files);

    /// Counts the bytes of the ranges of this registry into the statistics and frees them.
    void countAndFree();

private:
    /// The counted ranges of a shard, all in one vector: a file takes nothing besides its ranges, 24 bytes each. They
    /// are appended and merged in bulk, which is several times faster than keeping them in a tree.
    /// A file is cut into segments of 2^`segment_bits` bytes, which go to the shards in turn, starting from one that
    /// depends on the key of the file. The readers of several threads mostly read different segments, even of one
    /// part, so a reader rarely waits for another. A range is split at the segment boundaries, so each byte is in one
    /// shard only. Wider segments mean fewer splits, narrower ones spread a small read wider.
    static constexpr size_t segment_bits = 20;

    struct alignas(CH_CACHE_LINE_SIZE) Shard
    {
        std::mutex mutex;
        /// Up to `merged`: sorted by file and begin, the ranges of a file neither overlapping nor touching. After it:
        /// appended since the last merge.
        Ranges ranges TSA_GUARDED_BY(mutex);
        size_t merged TSA_GUARDED_BY(mutex) = 0;
    };

    /// Merges the ranges appended after `merged` into the merged ones.
    static void merge(Ranges & ranges, size_t & merged) noexcept;

    /// Charges the memory of `num_ranges` more ranges to the limit.
    void charge(size_t num_ranges);

    const std::shared_ptr<RuntimeDataflowStatisticsBlock> block;
    const bool duplicated;

    std::array<Shard, 128> shards;
};

using ReadRangesRegistryPtr = std::shared_ptr<ReadRangesRegistry>;

/// Basic and the most low-level class
/// for reading single columns or indexes.
class MergeTreeReaderStream
{
public:
    /// A stream living in the byte range [begin, end) of a file shared with other streams, read through a file view.
    struct FileView
    {
        size_t begin = 0;
        size_t end = 0;
        /// Tells the stream apart from the other streams of the file, the same in every part.
        String key;
    };

    MergeTreeReaderStream(
        DataPartStoragePtr data_part_storage_,
        const String & path_prefix_,
        const String & data_file_extension_,
        size_t marks_count_,
        const MarkRanges & all_mark_ranges_,
        const MergeTreeReaderSettings & settings_,
        UncompressedCache * uncompressed_cache_,
        size_t file_size_,
        MergeTreeMarksLoaderPtr marks_loader_,
        const ReadBufferFromFileBase::ProfileCallback & profile_callback_,
        clockid_t clock_type_,
        std::optional<FileView> file_view_ = std::nullopt);

    virtual ~MergeTreeReaderStream();

    /// Returns true if the mark file has at most `max_transitions` distinct
    /// consecutive (offset_in_compressed_file, offset_in_decompressed_block)
    /// positions. Loads marks from cache if available.
    /// Costs at most `max_transitions` binary searches over the marks.
    bool hasAtMostNDistinctMarks(size_t max_transitions) const;

    /// Seeks to start of @row_index mark. Column position is implementation defined.
    virtual void seekToMark(size_t row_index) = 0;

    /// Seeks to exact mark in file.
    void seekToMarkAndColumn(size_t row_index, size_t column_position);

    void seekToMark(const MarkInCompressedFile & mark);

    /// Seeks to the start of the file.
    void seekToStart();

    /**
     * Does buffer need to know something about mark ranges bounds it is going to read?
     * (In case of MergeTree* tables). Mostly needed for reading from remote fs.
     */
    void adjustRightMark(size_t right_mark);
    ReadBuffer * getDataBuffer();

    /// Where granule `row_index` of column `column_position` starts: in the file, the compressed block it starts in, and
    /// in that block, its first row.
    MarkInCompressedFile getMark(size_t row_index, size_t column_position = 0);

    /// The next compressed block of the stream as it is stored, without decompressing it, for a reader that decompresses
    /// the blocks elsewhere, such as a GPU; nothing at the end of what is read, see `adjustRightMark`. After a seek to a
    /// mark, it is the block the mark is in, of which the rows of the granule start at `offset_in_decompressed_block`.
    /// Only of a stream that is compressed and read without the uncompressed cache, and not to be mixed with reads
    /// through `getDataBuffer`.
    std::optional<CompressedReadBufferBase::CompressedBlock> readCompressedBlock();

    size_t getFileSize() const { return file_size; }
    bool isInitialized() const { return initialized; }

    /// See `CompressedReadBufferBase::setRangesReadSink`. Must not be called for a stream of uncompressed data.
    void setRangesReadSink(CompressedBlockRanges * ranges_read_);

    /// Announces the new map if the buffer exists.
    void updateReadRequestMap(MarkRangesPtr request_map_);

private:
    /// Returns offset in file up to which it's needed to read file to read all rows up to @right_mark mark.
    virtual size_t getRightOffset(size_t right_mark) = 0;

    /// Offset of the first byte of @mark, or `nullopt` when marks do not delimit what the stream reads.
    virtual std::optional<size_t> getLeftOffset(size_t /* mark */) { return std::nullopt; }

    void announceReadRequestMap();

    /// Returns estimated max amount of bytes to read among mark ranges (which is used as size for read buffer)
    /// and total amount of bytes to read in all mark ranges.
    virtual std::pair<size_t, size_t> estimateMarkRangeBytes(const MarkRanges & mark_ranges) = 0;

    const ReadBufferFromFileBase::ProfileCallback profile_callback;
    const clockid_t clock_type;
    const MarkRanges all_mark_ranges;

    const DataPartStoragePtr data_part_storage;
    const std::string path_prefix;
    const std::string data_file_extension;

    UncompressedCache * const uncompressed_cache;
    ReadBuffer * data_buffer = nullptr;
    ReadBufferFromFileBase * plain_file_buffer = nullptr;
    CompressedReadBufferBase * compressed_data_buffer = nullptr;
    CompressedBlockRanges * ranges_read = nullptr;
    std::unique_ptr<ReadBuffer> read_buffer_holder;

    bool initialized = false;
    std::optional<size_t> last_right_offset;
    /// (row_index, column_position) of a seek requested before the buffer exists, performed at the first data access.
    std::optional<std::pair<size_t, size_t>> deferred_seek;

protected:
    void init();
    /// Initializes the stream and performs the seek deferred until then.
    void initAndSeek();
    void loadMarks();

    const MergeTreeReaderSettings settings;
    const size_t marks_count;
    const size_t file_size;

    const std::optional<FileView> file_view;

    const MergeTreeMarksLoaderPtr marks_loader;
    MergeTreeMarksGetterPtr marks_getter;

private:
    MarkRangesPtr request_map;
};

/// Class for reading a single column (or index) from file
/// that contains a single column (for wide parts).
class MergeTreeReaderStreamSingleColumn : public MergeTreeReaderStream
{
public:
    template <typename... Args>
    explicit MergeTreeReaderStreamSingleColumn(Args &&... args)
        : MergeTreeReaderStream{std::forward<Args>(args)...}
    {
    }

    size_t getRightOffset(size_t right_mark_non_included) override;
    std::optional<size_t> getLeftOffset(size_t mark) override;
    std::pair<size_t, size_t> estimateMarkRangeBytes(const MarkRanges & mark_ranges) override;
    void seekToMark(size_t row_index) override { seekToMarkAndColumn(row_index, 0); }
};

class MergeTreeReaderStreamSingleColumnWholePart : public MergeTreeReaderStream
{
public:
    template <typename... Args>
    explicit MergeTreeReaderStreamSingleColumnWholePart(Args &&... args)
        : MergeTreeReaderStream{std::forward<Args>(args)...}
    {
    }

    size_t getRightOffset(size_t right_mark_non_included) override;
    std::pair<size_t, size_t> estimateMarkRangeBytes(const MarkRanges & mark_ranges) override;
    void seekToMark(size_t row_index) override;
};

/// Base class for reading from file that contains multiple columns.
/// It is used to read from compact parts.
/// See more details about data layout in MergeTreeDataPartCompact.h.
class MergeTreeReaderStreamMultipleColumns : public MergeTreeReaderStream
{
public:
    template <typename... Args>
    explicit MergeTreeReaderStreamMultipleColumns(Args &&... args)
        : MergeTreeReaderStream{std::forward<Args>(args)...}
    {
    }

    /// Offset in the file up to which it must be read to read position `column_position` in all granules before
    /// `right_mark_non_included`. Uses only the marks, without assumptions on where the writer cuts compressed blocks.
    /// `first_column_position` is the first position of the column of `column_position`.
    static size_t getRightOffsetByMarks(
        const MergeTreeMarksGetter & marks,
        size_t num_marks,
        size_t total_file_size,
        size_t right_mark_non_included,
        size_t column_position,
        size_t first_column_position);

protected:
    size_t getRightOffsetOneColumn(size_t right_mark_non_included, size_t column_position, size_t first_column_position);
    std::optional<size_t> getLeftOffsetOneColumn(size_t mark, size_t column_position);
    std::pair<size_t, size_t>
    estimateMarkRangeBytesOneColumn(const MarkRanges & mark_ranges, size_t column_position, size_t first_column_position);
    MarkInCompressedFile getStartOfNextStripeMark(size_t row_index, size_t column_position);
    /// The first mark after the stripe of `mark`, or `marks_count`. Needs loaded marks.
    size_t findNextStripe(size_t mark);
};

/// Class for reading a single column from file that contains multiple columns
/// (for parallel reading from compact parts with large stripes).
class MergeTreeReaderStreamOneOfMultipleColumns : public MergeTreeReaderStreamMultipleColumns
{
public:
    template <typename... Args>
    explicit MergeTreeReaderStreamOneOfMultipleColumns(size_t column_position_, Args &&... args)
        : MergeTreeReaderStreamMultipleColumns{std::forward<Args>(args)...}
        , column_position(column_position_)
    {
    }

    size_t getRightOffset(size_t right_mark_non_included) override;
    std::optional<size_t> getLeftOffset(size_t mark) override { return getLeftOffsetOneColumn(mark, column_position); }
    std::pair<size_t, size_t> estimateMarkRangeBytes(const MarkRanges & mark_ranges) override;
    void seekToMark(size_t row_index) override { seekToMarkAndColumn(row_index, column_position); }

private:
    const size_t column_position;
};

/// Class for reading multiple columns from file that contains multiple columns
/// (for reading from compact parts with small stripes).
class MergeTreeReaderStreamAllOfMultipleColumns : public MergeTreeReaderStreamMultipleColumns
{
public:
    template <typename... Args>
    explicit MergeTreeReaderStreamAllOfMultipleColumns(Args &&... args)
        : MergeTreeReaderStreamMultipleColumns{std::forward<Args>(args)...}
    {
    }

    size_t getRightOffset(size_t right_mark_non_included) override;
    /// The first column comes first in a granule.
    std::optional<size_t> getLeftOffset(size_t mark) override { return getLeftOffsetOneColumn(mark, 0); }
    std::pair<size_t, size_t> estimateMarkRangeBytes(const MarkRanges & mark_ranges) override;
    void seekToMark(size_t row_index) override { seekToMarkAndColumn(row_index, 0); }
};

/// Class for reading range of columns from file that contains multiple columns
/// (for reading from compact parts with large stripes and marks for substreams).
class MergeTreeReaderStreamRangeOfMultipleColumns : public MergeTreeReaderStreamMultipleColumns
{
public:
    template <typename... Args>
    explicit MergeTreeReaderStreamRangeOfMultipleColumns(size_t first_column_position_, size_t last_column_position_, Args &&... args)
        : MergeTreeReaderStreamMultipleColumns{std::forward<Args>(args)...}
        , first_column_position(first_column_position_)
        , last_column_position(last_column_position_)
    {
    }

    size_t getRightOffset(size_t right_mark_non_included) override;
    std::optional<size_t> getLeftOffset(size_t mark) override { return getLeftOffsetOneColumn(mark, first_column_position); }
    std::pair<size_t, size_t> estimateMarkRangeBytes(const MarkRanges & mark_ranges) override;
    void seekToMark(size_t row_index) override { seekToMarkAndColumn(row_index, first_column_position); }

private:
    const size_t first_column_position;
    const size_t last_column_position;
};

}
