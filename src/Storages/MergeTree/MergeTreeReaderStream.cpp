#include <Storages/MergeTree/MergeTreeReaderStream.h>
#include <Storages/MergeTree/IDataPartStorage.h>
#include <Compression/CachedCompressedReadBuffer.h>
#include <IO/ReadPipeline.h>

#include <base/getThreadId.h>
#include <base/range.h>
#include <Common/SipHash.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <algorithm>
#include <utility>
#include <filesystem>
#include <IO/ByteRangeSet.h>
#include <Processors/QueryPlan/Optimizations/RuntimeDataflowStatistics.h>

namespace fs = std::filesystem;

namespace DB
{

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int LOGICAL_ERROR;
}

MergeTreeReaderStream::MergeTreeReaderStream(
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
    clockid_t clock_type_)
    : profile_callback(profile_callback_)
    , clock_type(clock_type_)
    , all_mark_ranges(all_mark_ranges_)
    , data_part_storage(std::move(data_part_storage_))
    , path_prefix(path_prefix_)
    , data_file_extension(data_file_extension_)
    , uncompressed_cache(uncompressed_cache_)
    , settings(settings_)
    , marks_count(marks_count_)
    , file_size(file_size_)
    , marks_loader(std::move(marks_loader_))
{
}

MergeTreeReaderStream::~MergeTreeReaderStream() = default;

void MergeTreeReaderStream::loadMarks()
{
    if (!marks_getter)
        marks_getter = marks_loader->loadMarks();
}

void MergeTreeReaderStream::init()
{
    if (initialized)
        return;

    auto component_guard = Coordination::setCurrentComponent("MergeTreeReaderStream::init");
    /// Compute the size of the buffer.
    auto [max_mark_range_bytes, sum_mark_range_bytes] = estimateMarkRangeBytes(all_mark_ranges);

    std::optional<size_t> estimated_sum_mark_range_bytes;
    if (sum_mark_range_bytes)
        estimated_sum_mark_range_bytes.emplace(sum_mark_range_bytes);

    /// Avoid empty buffer. May happen while reading dictionary for DataTypeLowCardinality.
    /// For example: part has single dictionary and all marks point to the same position.
    ReadSettings read_settings = settings.read_settings;
    if (settings.adjust_read_buffer_size && max_mark_range_bytes != 0)
        read_settings = read_settings.adjustBufferSize(max_mark_range_bytes);

    //// Empty buffer does not makes progress.
    if (!read_settings.local_fs_settings.buffer_size || !read_settings.remote_fs_settings.buffer_size)
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Cannot read to empty buffer.");

    /// The reader bounds its reads at the right offset of its last mark, see `adjustRightMark`. Knowing it up front
    /// lets a pipeline stage that reads before the bound is set, such as the encryption header, already use it.
    const size_t right_offset = getRightOffset(getLastMark(all_mark_ranges));

    auto build_read_buffer = [&]() -> std::unique_ptr<ReadBufferFromFileBase>
    {
        ReadPipeline pipeline;
        data_part_storage->prepareRead(
            path_prefix + data_file_extension,
            read_settings,
            estimated_sum_mark_range_bytes,
            pipeline);
        if (right_offset)
            pipeline.setInitialReadUntilPosition(right_offset);

        return pipeline.build();
    };

    /// The same for every part of the table, so that the read streams of a column share decoder statistics.
    const UInt64 statistics_hint = sipHash64((fs::path(data_part_storage->getFullRootPath()) / (path_prefix + data_file_extension)).string()) | 1;

    /// Initialize the objects that shall be used to perform read operations.
    if (!settings.is_compressed)
    {
        auto buffer = build_read_buffer();

        if (profile_callback)
            buffer->setProfileCallback(profile_callback, clock_type);

        read_buffer_holder = std::move(buffer);
        data_buffer = read_buffer_holder.get();
        plain_file_buffer = static_cast<ReadBufferFromFileBase *>(read_buffer_holder.get());
    }
    else if (uncompressed_cache)
    {
        auto buffer = std::make_unique<CachedCompressedReadBuffer>(
            std::string(fs::path(data_part_storage->getFullPath()) / (path_prefix + data_file_extension)),
            [this, estimated_sum_mark_range_bytes, read_settings, right_offset]()
                -> std::unique_ptr<ReadBufferFromFileBase>
            {
                auto local_component_guard = Coordination::setCurrentComponent("MergeTreeReaderStream::create_buffer");
                ReadPipeline pipeline;
                data_part_storage->prepareRead(
                    path_prefix + data_file_extension,
                    read_settings,
                    estimated_sum_mark_range_bytes,
                    pipeline);
                if (right_offset)
                    pipeline.setInitialReadUntilPosition(right_offset);

                return pipeline.build();
            },
            uncompressed_cache,
            /* allow_different_codecs */ true);

        if (profile_callback)
            buffer->setProfileCallback(profile_callback, clock_type);

        if (!settings.checksum_on_read)
            buffer->disableChecksumming();
        buffer->setStatisticsHint(statistics_hint);

        read_buffer_holder = std::move(buffer);
        data_buffer = read_buffer_holder.get();
        compressed_data_buffer = static_cast<CachedCompressedReadBuffer *>(read_buffer_holder.get());
    }
    else
    {
        auto buffer = std::make_unique<CompressedReadBufferFromFile>(
            build_read_buffer(), /* allow_different_codecs */ true);

        if (profile_callback)
            buffer->setProfileCallback(profile_callback, clock_type);

        if (!settings.checksum_on_read)
            buffer->disableChecksumming();
        buffer->setStatisticsHint(statistics_hint);

        read_buffer_holder = std::move(buffer);
        data_buffer = read_buffer_holder.get();
        compressed_data_buffer = static_cast<CompressedReadBufferFromFile *>(read_buffer_holder.get());
    }

    if (compressed_data_buffer)
        compressed_data_buffer->setRangesReadSink(ranges_read);

    announceReadRequestMap();

    initialized = true;
}

void MergeTreeReaderStream::updateReadRequestMap(MarkRangesPtr request_map_)
{
    if (request_map_ == request_map)
        return;

    request_map = std::move(request_map_);
    if (initialized)
        announceReadRequestMap();
}

void MergeTreeReaderStream::announceReadRequestMap()
{
    if (!request_map)
        return;

    ByteRangeSet file_ranges;
    for (const auto & range : *request_map)
    {
        const auto left = getLeftOffset(range.begin);
        if (!left)
            return;

        const size_t right = getRightOffset(range.end);
        if (right > *left)
            file_ranges.add({*left, right - *left});
    }
    data_buffer->setRequestMap(std::move(file_ranges));
}

void MergeTreeReaderStream::seekToMarkAndColumn(size_t row_index, size_t column_position)
{
    if (!initialized)
    {
        deferred_seek.emplace(row_index, column_position);
        return;
    }

    /// All marks of an empty file point to its beginning, so don't load them.
    if (file_size == 0)
    {
        seekToMark(MarkInCompressedFile{0, 0});
        return;
    }

    loadMarks();

    const auto & mark = marks_getter->getMark(row_index, column_position);

    try
    {
        seekToMark(mark);
    }
    catch (Exception & e)
    {
        /// Better diagnostics.
        if (e.code() == ErrorCodes::ARGUMENT_OUT_OF_BOUND)
            e.addMessage("(while seeking to mark " + toString(row_index)
                         + " of column " + path_prefix + "; offsets are: "
                         + toString(mark.offset_in_compressed_file) + " "
                         + toString(mark.offset_in_decompressed_block) + ")");

        throw;
    }
}

void MergeTreeReaderStream::seekToMark(const MarkInCompressedFile & mark)
{
    init();
    deferred_seek.reset();

    if (compressed_data_buffer)
    {
        compressed_data_buffer->seek(mark.offset_in_compressed_file, mark.offset_in_decompressed_block);
    }
    else
    {
        if (mark.offset_in_decompressed_block != 0)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot seek to offset in decompressed block ({}) for uncompressed data", mark.offset_in_decompressed_block);

        plain_file_buffer->seek(mark.offset_in_compressed_file, SEEK_SET);
    }
}

namespace
{

/// Equal mark positions form contiguous runs. Bound the run locally before binary search,
/// avoiding distant compressed mark blocks when only a few neighboring marks are equal.
template <typename GetPosition>
size_t findNextDifferentPosition(size_t from, size_t marks_count, GetPosition get_position)
{
    const auto position = get_position(from);
    auto same_position = [&](size_t index) { return get_position(index) == position; };
    size_t begin = from + 1;
    size_t end = marks_count;
    size_t step = 1;
    while (step < end - begin)
    {
        size_t probe = begin + step - 1;
        if (!same_position(probe))
        {
            end = probe;
            break;
        }
        begin = probe + 1;
        step += std::min(step, end - begin);
    }

    auto indices = collections::range(begin, end);
    auto it = std::partition_point(indices.begin(), indices.end(), same_position);
    return begin + std::distance(indices.begin(), it);
}

size_t findNextDifferentMark(const MergeTreeMarksGetter & marks, size_t from, size_t marks_count)
{
    return findNextDifferentPosition(from, marks_count, [&](size_t index) { return marks.getMark(index, 0); });
}

}

bool MergeTreeReaderStream::hasAtMostNDistinctMarks(size_t max_transitions) const
{
    /// All marks of an empty file point to its beginning, so there is at most one distinct mark,
    /// and there is no need to load them.
    if (file_size == 0)
        return (marks_count == 0 ? 0 : 1) <= max_transitions;

    auto marks = marks_loader->loadMarks();

    size_t num_distinct = 0;
    for (size_t pos = 0; pos < marks_count; pos = findNextDifferentMark(*marks, pos, marks_count))
    {
        if (++num_distinct > max_transitions)
            return false;
    }
    return true;
}

void MergeTreeReaderStream::seekToStart()
{
    init();
    try
    {
        seekToMark(MarkInCompressedFile{0, 0});
    }
    catch (Exception & e)
    {
        /// Better diagnostics.
        if (e.code() == ErrorCodes::ARGUMENT_OUT_OF_BOUND)
            e.addMessage("(while seeking to start of column " + path_prefix + ")");

        throw;
    }
}


void MergeTreeReaderStream::adjustRightMark(size_t right_mark)
{
    /**
     * Note: this method is called multiple times for the same range of marks -- each time we
     * read from stream, but we must update last_right_offset only if it is bigger than
     * the last one to avoid redundantly cancelling prefetches.
     */
    init();
    auto right_offset = getRightOffset(right_mark);

    if (!right_offset)
    {
        if (last_right_offset && *last_right_offset == 0)
            return;

        last_right_offset = 0; // Zero value means the end of file.
        data_buffer->setReadUntilEnd();
    }
    else
    {
        if (last_right_offset && right_offset <= last_right_offset.value())
            return;

        last_right_offset = right_offset;
        data_buffer->setReadUntilPosition(right_offset);
    }
}

ReadBuffer * MergeTreeReaderStream::getDataBuffer()
{
    init();
    if (deferred_seek)
    {
        auto [row_index, column_position] = *deferred_seek;
        deferred_seek.reset();
        seekToMarkAndColumn(row_index, column_position);
    }
    return data_buffer;
}

ReadRangesRegistry::ReadRangesRegistry(std::shared_ptr<RuntimeDataflowStatisticsBlock> block_, bool duplicated_)
    : block(std::move(block_))
    , duplicated(duplicated_)
{
}

ReadRangesRegistry::ReadRanges & ReadRangesRegistry::getReadRanges(const String & path)
{
    std::lock_guard lock(mutex);
    /// References to the elements of an unordered map stay valid when it grows.
    return read_ranges_by_path[path];
}

size_t ReadRangesRegistry::ReadRanges::add(CompressedBlockRanges & ranges)
{
    std::lock_guard lock(mutex);
    size_t bytes = 0;
    for (const auto & [begin, end] : ranges)
    {
        chassert(begin <= end);
        /// The first counted range that overlaps or touches the range.
        auto it = united_ranges.upper_bound(begin);
        if (it != united_ranges.begin() && std::prev(it)->second >= begin)
            --it;
        if (it == united_ranges.end() || it->first > end)
        {
            bytes += end - begin;
            united_ranges.emplace_hint(it, begin, end);
            continue;
        }

        /// Merge the range and the counted ranges it overlaps or touches into the first of them, which is extended in place,
        /// as reading goes on from where the previous block ended.
        const auto first = it;
        size_t covered = 0;
        size_t merged_end = end;
        for (; it != united_ranges.end() && it->first <= end; ++it)
        {
            if (it->second > begin && it->first < end)
                covered += std::min(end, it->second) - std::max(begin, it->first);
            merged_end = std::max(merged_end, it->second);
        }
        bytes += end - begin - covered;
        first->second = merged_end;
        united_ranges.erase(std::next(first), it);
        if (begin < first->first)
        {
            auto node = united_ranges.extract(first);
            node.key() = begin;
            united_ranges.insert(std::move(node));
        }
    }
    ranges.clear();
    return bytes;
}

void ReadRangesRegistry::registerRanges(ReadRanges & file_ranges, CompressedBlockRanges & ranges)
{
    if (ranges.empty())
        return;

    const size_t bytes = file_ranges.add(ranges);
    (duplicated ? block->duplicated_bytes_read : block->input_bytes_read).fetch_add(bytes, std::memory_order_relaxed);
}

void MergeTreeReaderStream::setRangesReadSink(CompressedBlockRanges * ranges_read_)
{
    if (!settings.is_compressed)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot count the compressed blocks read from a stream of uncompressed data");
    /// The buffer is created on the first read, see `init`.
    ranges_read = ranges_read_;
    if (compressed_data_buffer)
        compressed_data_buffer->setRangesReadSink(ranges_read);
}

size_t MergeTreeReaderStreamSingleColumn::getRightOffset(size_t right_mark)
{
    /// NOTE: if we are reading the whole file, then right_mark == marks_count
    /// and we will use max_read_buffer_size for buffer size, thus avoiding the need to load marks.

    /// Special case, can happen in Collapsing/Replacing engines
    if (marks_count == 0)
        return 0;

    /// All marks of an empty file point to its beginning, so don't load them.
    if (file_size == 0)
        return 0;

    chassert(right_mark <= marks_count);
    loadMarks();

    if (right_mark == 0)
        return marks_getter->getMark(right_mark, 0).offset_in_compressed_file;

    if (right_mark == marks_count)
        return file_size;

    /// Find the right border of the last mark we need to read.
    /// To do that let's find the upper bound of the offset of the last
    /// included mark.

    if (settings.is_low_cardinality_dictionary)
    {
        /// In LowCardinality dictionary several consecutive marks can point to the same offset.
        ///
        /// Also, in some cases, when one granule is not-atomically written (which is possible at merges)
        /// one granule may require reading of two dictionaries which starts from different marks.
        /// The only correct way is to take offset from at least next different granule from the right one.
        /// So, that's why we have to read one extra granule to the right,
        /// while reading dictionary of LowCardinality.
        ///
        /// Example:
        /// Mark 0, points to [0, 8]
        /// Mark 1, points to [0, 8]
        /// Mark 2, points to [0, 8]
        /// Mark 3, points to [0, 8]
        /// Mark 4, points to [42336, 2255]
        /// Mark 5, points to [42336, 2255]  <--- for example need to read until 5
        /// Mark 6, points to [42336, 2255]  <--- not suitable, because have same offset
        /// Mark 7, points to [84995, 7738]  <--- next different mark
        /// Mark 8, points to [84995, 7738]
        /// Mark 9, points to [126531, 8637] <--- what we are looking for

        size_t next_different_mark = findNextDifferentMark(*marks_getter, right_mark, marks_count);
        if (next_different_mark == marks_count)
            return file_size;

        right_mark = next_different_mark;
    }

    /// Special case for streams with dynamic/object structure.
    /// It consists of 2 parts of data - during the serialization the first part is written before the data and second - after the data.
    /// But during deserialization we read both parts before the data, so we can't use the marks and need to always return the
    /// whole file size.
    if (settings.is_metadata_file)
        return file_size;

    /// Special case for a stream that holds a single value for the whole part (the product quantization codebook).
    /// The value is written after the data of all granules, so every granule's mark points at its start and no mark
    /// delimits its end. In particular, when the value spans several compressed blocks, the final mark points into
    /// the middle of it, and bounding the read by that mark truncates the value (`CANNOT_READ_ALL_DATA`).
    if (settings.is_single_value_per_part)
        return file_size;

    /// This is a good scenario. The compressed block is finished within the right mark,
    /// and previous mark was different.
    if (marks_getter->getMark(right_mark, 0).offset_in_decompressed_block == 0
        && marks_getter->getMark(right_mark, 0) != marks_getter->getMark(right_mark - 1, 0))
        return marks_getter->getMark(right_mark, 0).offset_in_compressed_file;

    /// If right_mark has non-zero offset in decompressed block, we have to
    /// read its compressed block in a whole, because it may consist of data from previous granule.
    ///
    /// For example:
    /// Mark 6, points to [42336, 2255]
    /// Mark 7, points to [84995, 7738]  <--- right_mark
    /// Mark 8, points to [84995, 7738]
    /// Mark 9, points to [126531, 8637] <--- what we are looking for
    ///
    /// Since mark 7 starts from offset in decompressed block 7738,
    /// it has some data from mark 6 and we have to read
    /// compressed block  [84995; 126531 in a whole.

    size_t next_different_mark = findNextDifferentPosition(right_mark, marks_count,
        [&](size_t index) { return marks_getter->getMark(index, 0).offset_in_compressed_file; });
    if (next_different_mark != marks_count)
        return marks_getter->getMark(next_different_mark, 0).offset_in_compressed_file;

    return file_size;
}

std::optional<size_t> MergeTreeReaderStreamSingleColumn::getLeftOffset(size_t mark)
{
    /// As in `getRightOffset`: marks do not delimit what these streams read.
    if (marks_count == 0 || settings.is_metadata_file || settings.is_single_value_per_part)
        return std::nullopt;

    if (file_size == 0)
        return 0;

    if (mark >= marks_count)
        return file_size;

    loadMarks();
    return marks_getter->getMark(mark, 0).offset_in_compressed_file;
}

std::pair<size_t, size_t> MergeTreeReaderStreamSingleColumn::estimateMarkRangeBytes(const MarkRanges & mark_ranges)
{
    /// All marks of an empty file point to its beginning, so don't load them.
    if (file_size == 0)
        return {0, 0};

    loadMarks();

    size_t max_range_bytes = 0;
    size_t sum_range_bytes = 0;

    for (const auto & mark_range : mark_ranges)
    {
        size_t left_mark = mark_range.begin;
        size_t right_mark = mark_range.end;
        size_t left_offset = left_mark < marks_count ? marks_getter->getMark(left_mark, 0).offset_in_compressed_file : 0;
        auto mark_range_bytes = getRightOffset(right_mark) - left_offset;

        max_range_bytes = std::max(max_range_bytes, mark_range_bytes);
        sum_range_bytes += mark_range_bytes;
    }

    return {max_range_bytes, sum_range_bytes};
}

size_t MergeTreeReaderStreamSingleColumnWholePart::getRightOffset(size_t right_mark)
{
    if (right_mark != marks_count)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Expected one right mark: {}, got: {}",
            marks_count, right_mark);
    }
    return file_size;
}

std::pair<size_t, size_t> MergeTreeReaderStreamSingleColumnWholePart::estimateMarkRangeBytes(const MarkRanges & mark_ranges)
{
    if (!mark_ranges.isOneRangeForWholePart(marks_count))
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Expected one mark range that covers the whole part, got: {}",
            mark_ranges.describe());
    }
    return {file_size, file_size};
}

void MergeTreeReaderStreamSingleColumnWholePart::seekToMark(size_t row_index)
{
    /// The only mark of the whole part is the start of the file.
    if (row_index != 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeTreeReaderStreamSingleColumnWholePart cannot seek to mark {}", row_index);

    seekToStart();
}

namespace
{

/// The first index in [begin, end) for which `pred` is false, where `pred` is true for a prefix of the range.
/// The marks of one column are non-decreasing positions in the file, so the searches for the end of a stripe and
/// for the next compressed block are such partition points. They are usually near `begin`, but a stripe of a Compact
/// part has up to `compact_parts_max_granules_to_buffer` granules, and a linear scan costs that much for every seek
/// of a point read. Galloping finds the point in a number of steps logarithmic in its distance from `begin`.
template <typename Pred>
size_t gallopingPartitionPoint(size_t begin, size_t end, Pred && pred)
{
    size_t lo = begin; /// `pred` is true for all of [begin, lo).
    size_t hi = begin;
    size_t step = 1;
    while (hi < end && pred(hi))
    {
        lo = hi + 1;
        hi += step;
        step *= 2;
    }
    hi = std::min(hi, end);

    auto indices = collections::range(lo, hi);
    auto it = std::partition_point(indices.begin(), indices.end(), pred);
    return it == indices.end() ? hi : *it;
}

}

size_t MergeTreeReaderStreamMultipleColumns::getRightOffsetOneColumn(size_t right_mark_non_included, size_t column_position)
{
    /// NOTE: if we are reading the whole file, then right_mark == marks_count
    /// and we will use max_read_buffer_size for buffer size, thus avoiding the need to load marks.

    /// Special case, can happen in Collapsing/Replacing engines
    if (marks_count == 0)
        return 0;

    chassert(right_mark_non_included <= marks_count);
    loadMarks();

    if (right_mark_non_included == 0)
        return marks_getter->getMark(right_mark_non_included, column_position).offset_in_compressed_file;

    size_t right_mark_included = right_mark_non_included - 1;
    if (right_mark_non_included != marks_count
        && marks_getter->getMark(right_mark_non_included, column_position).offset_in_decompressed_block != 0)
         ++right_mark_included;

    /// The right bound for case, where there is no smaller suitable mark
    /// is the start of the next stripe (in which the next column is written)
    /// because each stripe always start from a new compressed block.
    const auto & right_mark_in_file = marks_getter->getMark(right_mark_included, column_position);
    auto next_stripe_right_mark_in_file = getStartOfNextStripeMark(right_mark_included, column_position);

    /// Try to find suitable right mark in current stripe: the first mark that starts from the new compressed block.
    const size_t right_offset_in_file = right_mark_in_file.offset_in_compressed_file;
    const size_t next_block_mark = gallopingPartitionPoint(right_mark_included + 1, marks_count, [&](size_t mark)
    {
        return marks_getter->getMark(mark, column_position).offset_in_compressed_file <= right_offset_in_file;
    });

    if (next_block_mark < marks_count)
    {
        /// If it is in current stripe return it to reduce amount of read data.
        const auto & current_mark = marks_getter->getMark(next_block_mark, column_position);
        if (current_mark < next_stripe_right_mark_in_file)
            return current_mark.offset_in_compressed_file;
    }

    /// Otherwise return start of new stripe as an upper bound.
    return next_stripe_right_mark_in_file.offset_in_compressed_file;
}

std::optional<size_t> MergeTreeReaderStreamMultipleColumns::getLeftOffsetOneColumn(size_t mark, size_t column_position)
{
    if (marks_count == 0)
        return std::nullopt;

    if (mark >= marks_count)
        return file_size;

    loadMarks();
    return marks_getter->getMark(mark, column_position).offset_in_compressed_file;
}

std::pair<size_t, size_t>
MergeTreeReaderStreamMultipleColumns::estimateMarkRangeBytesOneColumn(const MarkRanges & mark_ranges, size_t column_position)
{
    return estimateMarkRangeBytesOneColumn(mark_ranges, column_position, column_position);
}

std::pair<size_t, size_t> MergeTreeReaderStreamMultipleColumns::estimateMarkRangeBytesOneColumn(
    const MarkRanges & mark_ranges, size_t first_column_position, size_t column_position)
{
    loadMarks();

    /// As a maximal range we return the maximal size of a whole stripe.
    /// A range starts at the mark of the first substream of the column (`first_column_position`)
    /// and ends after the last one (`column_position`), the stripes are found by the marks of the last substream.
    size_t max_range_bytes = 0;
    size_t sum_range_bytes = 0;

    for (const auto & mark_range : mark_ranges)
    {
        auto start_of_stripe_offset = marks_getter->getMark(mark_range.begin, first_column_position).offset_in_compressed_file;
        auto start_of_next_stripe_mark = getStartOfNextStripeMark(mark_range.begin, column_position);

        for (size_t mark = mark_range.begin; mark < mark_range.end; ++mark)
        {
            const auto & current_mark = marks_getter->getMark(mark, column_position);

            /// We found a start of new stripe, now update values.
            if (current_mark > start_of_next_stripe_mark)
            {
                auto current_range_bytes = getRightOffsetOneColumn(mark, column_position) - start_of_stripe_offset;

                max_range_bytes = std::max(max_range_bytes, current_range_bytes);
                sum_range_bytes += current_range_bytes;

                start_of_stripe_offset = marks_getter->getMark(mark, first_column_position).offset_in_compressed_file;
                start_of_next_stripe_mark = getStartOfNextStripeMark(mark, column_position);
            }
        }

        auto current_range_bytes = getRightOffsetOneColumn(mark_range.end, column_position) - start_of_stripe_offset;

        max_range_bytes = std::max(max_range_bytes, current_range_bytes);
        sum_range_bytes += current_range_bytes;
    }

    return {max_range_bytes, sum_range_bytes};
}

MarkInCompressedFile MergeTreeReaderStreamMultipleColumns::getStartOfNextStripeMark(size_t row_index, size_t column_position)
{
    loadMarks();
    const auto & current_mark = marks_getter->getMark(row_index, column_position);

    if (marks_getter->getNumColumns() == 1)
        return MarkInCompressedFile{file_size, 0};

    if (column_position + 1 == marks_getter->getNumColumns())
    {
        /**
         * In case of the last column (c3), we have the following picture:
         *                   c1 c2 c3
         *                   x  x  x
         * (row_index, 0) -> o  x  o <- (row_index, column_position)
         *                   x  x  x
         *                   ------- <- start of new stripe
         *    what we are -> o  x  x
         *    looking for    x  x  x
         *                   x  x  x
         *                   -------
         * So, we need to iterate forward.
         */
        size_t mark_index = gallopingPartitionPoint(row_index + 1, marks_count, [&](size_t mark)
        {
            return marks_getter->getMark(mark, 0) <= current_mark;
        });

        return mark_index == marks_count
            ? MarkInCompressedFile{file_size, 0}
            : marks_getter->getMark(mark_index, 0);
    }

    /**
    * Otherwise, we have the following picture:
    *                c1 c2 c3
    *                x  x  o <- what we are looking for
    * (row, column) --> o  o <- (row, column + 1)
    *                x  x  x
    *                ------- <- start of new stripe
    * So, we need to iterate backward.
    */

    /// The marks are searched backward from `row_index`: `distance` is the number of marks at `row_index` and before it
    /// whose next column does not precede `current_mark`.
    size_t distance = gallopingPartitionPoint(0, row_index + 1, [&](size_t mark_distance)
    {
        return marks_getter->getMark(row_index - mark_distance, column_position + 1) >= current_mark;
    });

    return marks_getter->getMark(row_index + 1 - distance, column_position + 1);
}

size_t MergeTreeReaderStreamOneOfMultipleColumns::getRightOffset(size_t right_mark_non_included)
{
    return getRightOffsetOneColumn(right_mark_non_included, column_position);
}

std::pair<size_t, size_t> MergeTreeReaderStreamOneOfMultipleColumns::estimateMarkRangeBytes(const MarkRanges & mark_ranges)
{
    return estimateMarkRangeBytesOneColumn(mark_ranges, first_column_position, column_position);
}

size_t MergeTreeReaderStreamAllOfMultipleColumns::getRightOffset(size_t right_mark_non_included)
{
    return getRightOffsetOneColumn(right_mark_non_included, marks_loader->getNumColumns() - 1);
}

std::pair<size_t, size_t> MergeTreeReaderStreamAllOfMultipleColumns::estimateMarkRangeBytes(const MarkRanges & mark_ranges)
{
    if (marks_count == 0)
        return {0, 0};

    loadMarks();
    const size_t num_columns = marks_getter->getNumColumns();
    if (num_columns == 1)
        return estimateMarkRangeBytesOneColumn(mark_ranges, 0);

    /// The stream reads all columns, and all columns of a stripe lie together in the file, from the mark of the first
    /// column to the start of the next stripe. So walk whole stripes instead of estimating every column separately for
    /// every mark: that costs the number of stripes times the number of columns, not the number of marks times the number
    /// of columns with a search of the stripe end for each, which is slow for a part with a `JSON` column with many paths
    /// and substream marks (thousands of columns).
    ///
    /// The sum is the size of the whole stripes. The maximum sizes the read buffer, and the reader seeks to every column
    /// it reads, skipping the others, so it is the largest span of a single column, not the whole stripe: otherwise
    /// reading one of many separately compressed columns would read the whole stripe. The span is the same as in
    /// `estimateMarkRangeBytesOneColumn`, which estimated every column before: from the mark of the column to its end in
    /// the stripe, or to its end in the next stripe if its mark there is in the middle of a compressed block (see
    /// `getRightOffsetOneColumn`). The latter is not a tight bound, but a smaller buffer makes reading several columns of
    /// a stripe slower: the reader refills the buffer more often and reads the skipped columns between them again.
    const size_t last_column = num_columns - 1;
    size_t max_range_bytes = 0;
    size_t sum_range_bytes = 0;

    /// The first mark after the stripe of `mark` is the first one whose first column starts after the last column of
    /// `mark`, see `getStartOfNextStripeMark`.
    auto find_next_stripe = [&](size_t mark)
    {
        const auto last_column_mark = marks_getter->getMark(mark, last_column);
        size_t next_stripe = mark + 1;
        while (next_stripe < marks_count && marks_getter->getMark(next_stripe, 0) <= last_column_mark)
            ++next_stripe;
        return next_stripe;
    };

    auto get_stripe_offset = [&](size_t stripe_mark) -> size_t
    {
        return stripe_mark == marks_count ? file_size : marks_getter->getMark(stripe_mark, 0).offset_in_compressed_file;
    };

    for (const auto & mark_range : mark_ranges)
    {
        size_t mark = mark_range.begin;
        size_t next_stripe = mark < mark_range.end ? find_next_stripe(mark) : 0;

        while (mark < mark_range.end)
        {
            const size_t begin_offset = marks_getter->getMark(mark, 0).offset_in_compressed_file;
            const size_t end_offset = get_stripe_offset(next_stripe);
            sum_range_bytes += end_offset - begin_offset;

            /// The stripe after the next one, needed only when a column continues to the next stripe.
            std::optional<size_t> stripe_after_next;
            const bool range_continues_to_next_stripe = next_stripe < marks_count && next_stripe <= mark_range.end;

            /// A column of the stripe ends where the next column starts, the last one ends at the start of the next stripe.
            /// If `mark` is in the middle of the stripe, the next column starts before its mark at `mark`, so this is an
            /// upper bound of the span.
            size_t column_begin = begin_offset;
            for (size_t column = 0; column < num_columns; ++column)
            {
                const size_t next_column_offset = column == last_column
                    ? end_offset
                    : marks_getter->getMark(mark, column + 1).offset_in_compressed_file;

                size_t column_end = next_column_offset;
                if (range_continues_to_next_stripe
                    && marks_getter->getMark(next_stripe, column).offset_in_decompressed_block != 0)
                {
                    if (column == last_column)
                    {
                        if (!stripe_after_next)
                            stripe_after_next = find_next_stripe(next_stripe);
                        column_end = get_stripe_offset(*stripe_after_next);
                    }
                    else
                    {
                        column_end = marks_getter->getMark(next_stripe, column + 1).offset_in_compressed_file;
                    }
                }

                if (column_end > column_begin)
                    max_range_bytes = std::max(max_range_bytes, column_end - column_begin);

                column_begin = std::max(column_begin, next_column_offset);
            }

            mark = next_stripe;
            if (mark < mark_range.end)
                next_stripe = stripe_after_next ? *stripe_after_next : find_next_stripe(mark);
        }
    }

    return {max_range_bytes, sum_range_bytes};
}

}
