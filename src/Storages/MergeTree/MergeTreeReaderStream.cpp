#include <base/pathToString.h>
#include <Storages/MergeTree/MergeTreeReaderStream.h>
#include <Storages/MergeTree/IDataPartStorage.h>
#include <Compression/CachedCompressedReadBuffer.h>
#include <IO/ReadBufferFromFileView.h>
#include <IO/ReadPipeline.h>

#include <base/getThreadId.h>
#include <base/range.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <algorithm>
#include <utility>
#include <filesystem>
#include <IO/ByteRangeSet.h>
#include <Processors/QueryPlan/Optimizations/RuntimeDataflowStatistics.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>

namespace fs = std::filesystem;

namespace ProfileEvents
{
    extern const Event RuntimeDataflowStatisticsCountedRanges;
    extern const Event RuntimeDataflowStatisticsInputNanoseconds;
}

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
    clockid_t clock_type_,
    std::optional<FileView> file_view_)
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
    , file_view(std::move(file_view_))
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

    /// A view never reads past its end, so no buffer of it is larger, also not the floor of a read through the filesystem
    /// cache: the pipeline caps the buffers by the size of the shared file, which does not bound the view.
    if (file_view)
    {
        read_settings = read_settings.adjustBufferSize(file_view->end - file_view->begin);
        read_settings.remote_fs_settings.large_buffer_size
            = std::min(std::max<size_t>(1, file_view->end - file_view->begin), read_settings.remote_fs_settings.large_buffer_size);
    }

    //// Empty buffer does not makes progress.
    if (!read_settings.local_fs_settings.buffer_size || !read_settings.remote_fs_settings.buffer_size)
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Cannot read to empty buffer.");

    /// A view stream reads the slice [begin, end) of the shared file; its buffer and its cache key name it by that slice.
    const String data_file_name = path_prefix + data_file_extension;
    const String view_file_name = file_view ? data_file_name + "#" + std::to_string(file_view->begin) : data_file_name;

    /// The reader bounds its reads at the right offset of its last mark, see `adjustRightMark`. Knowing it up front lets
    /// a pipeline stage that reads before the bound is set, such as the encryption header, already use it. A view bounds
    /// its reads to its slice itself, so the pipeline only bounds the header read.
    const size_t right_offset = file_view ? 0 : getRightOffset(getLastMark(all_mark_ranges));
    auto set_initial_bounds = [this, right_offset](ReadPipeline & pipeline)
    {
        if (file_view)
            pipeline.boundEncryptionHeaderRead();
        else if (right_offset)
            pipeline.setInitialReadUntilPosition(right_offset);
    };

    auto build_read_buffer = [&]() -> std::unique_ptr<ReadBufferFromFileBase>
    {
        ReadPipeline pipeline;
        data_part_storage->prepareRead(
            data_file_name,
            read_settings,
            estimated_sum_mark_range_bytes,
            pipeline);
        set_initial_bounds(pipeline);

        auto buffer = pipeline.build();
        if (file_view)
            return std::make_unique<ReadBufferFromFileView>(
                std::move(buffer), view_file_name, file_view->begin, file_view->end, /*bound_cache_reads=*/ true);
        return buffer;
    };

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
            data_part_storage->getDiskName() + ":" + pathToGenericString(fs::path(data_part_storage->getFullPath()) / view_file_name),
            [this, estimated_sum_mark_range_bytes, read_settings, data_file_name, view_file_name, set_initial_bounds]()
                -> std::unique_ptr<ReadBufferFromFileBase>
            {
                auto local_component_guard = Coordination::setCurrentComponent("MergeTreeReaderStream::create_buffer");
                ReadPipeline pipeline;
                data_part_storage->prepareRead(
                    data_file_name,
                    read_settings,
                    estimated_sum_mark_range_bytes,
                    pipeline);
                set_initial_bounds(pipeline);

                auto inner = pipeline.build();
                if (file_view)
                    return std::make_unique<ReadBufferFromFileView>(
                        std::move(inner), view_file_name, file_view->begin, file_view->end, /*bound_cache_reads=*/ true);
                return inner;
            },
            uncompressed_cache,
            /* allow_different_codecs */ true);

        if (profile_callback)
            buffer->setProfileCallback(profile_callback, clock_type);

        if (!settings.checksum_on_read)
            buffer->disableChecksumming();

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

    /// The prefixes read a metadata stream whole from its start, so its marks are not loaded and it is only ever
    /// positioned at the start.
    if (settings.is_metadata_file)
    {
        if (row_index != 0)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Metadata stream {} is positioned at mark {}, not at its start", path_prefix, row_index);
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

struct MarkCell
{
    MarkInCompressedFile mark;
    size_t row;
    size_t position;
};

/// The earliest of three candidate marks after `value` that can start the data continuing after the cell (`row`,
/// `position`), where the mark of the cell is not greater than `value`. A mark is after `value` if it is greater, or not
/// less if `or_equal`. In row `row`, only positions from `begin_position_in_row` are candidates.
///
/// Marks do not decrease along rows and positions, so the cells whose marks are not after `value` form a staircase
/// from the top-left corner, and the nearest mark after `value` is just outside one of its corners. The candidates are
/// the corners near the cell, found by binary searches. The result may be later than the nearest mark after `value`,
/// which only gives a later right bound, still safe.
///
/// For the cell `o` of a part with stripes of three granules, where the cell `e` is empty, so its mark equals the
/// mark of `o`:
///
///                     p0 p1 p2
///                     x  x  A    <- start of the stripe
///   (row, position)   x  o  x
///                     x  e  B
///                     C  x  x    <- start of the next stripe
///
/// A: the first position after `value` in row `row`, in the earliest row where it is still after `value`: the next
///    position in the stripe, or in the granule if a stripe is one granule.
/// B: the first position after `value` in row `row + 1`: the same position in the next granule, here the next
///    position because `e` is empty, or the start of the next stripe.
/// C: the first row after `row` where `position` is after `value`, at its first position after `value`: the data
///    after the granules that are empty or in the compressed block of `value`, here the start of the next stripe.
std::optional<MarkCell> findFirstMarkAfter(
    const MergeTreeMarksGetter & marks,
    size_t marks_count,
    const MarkInCompressedFile & value,
    size_t row,
    size_t position,
    bool or_equal,
    size_t begin_position_in_row = 0)
{
    chassert(marks.getMark(row, position) <= value);
    auto is_before = [&](const MarkInCompressedFile & mark) { return or_equal ? mark < value : mark <= value; };

    /// On equal marks the first candidate stays. Its cell anchors the search of the block end in
    /// `getRightOffsetByMarks`, where any cell with that mark gives a safe bound, so the order of the candidates
    /// can change only how tight the bound is.
    std::optional<MarkCell> result;
    auto update = [&](size_t mark_row, size_t mark_position)
    {
        auto mark = marks.getMark(mark_row, mark_position);
        if (!result || mark < result->mark)
            result = MarkCell{mark, mark_row, mark_position};
    };

    auto first_in_row = [&](size_t current_row, size_t begin_position, size_t end_position) -> std::optional<size_t>
    {
        auto positions = collections::range(begin_position, end_position);
        auto it = std::partition_point(positions.begin(), positions.end(), [&](size_t current_position) { return is_before(marks.getMark(current_row, current_position)); });
        return it == positions.end() ? std::nullopt : std::optional<size_t>(*it);
    };

    auto first_at_position = [&](size_t current_position, size_t begin_row, size_t end_row) -> std::optional<size_t>
    {
        auto rows = collections::range(begin_row, end_row);
        auto it = std::partition_point(rows.begin(), rows.end(), [&](size_t current_row) { return is_before(marks.getMark(current_row, current_position)); });
        return it == rows.end() ? std::nullopt : std::optional<size_t>(*it);
    };

    const size_t num_positions = marks.getNumColumns();

    /// A. The mark in row `row` is after `value`, so the search of the earliest row finds one.
    if (auto a_position = first_in_row(row, begin_position_in_row, num_positions))
        update(*first_at_position(*a_position, 0, row + 1), *a_position);

    /// B. Row `row + 1` has no candidate if none of its marks is after `value`.
    std::optional<size_t> b_position;
    if (row + 1 < marks_count)
    {
        b_position = first_in_row(row + 1, 0, num_positions);
        if (b_position)
            update(row + 1, *b_position);
    }

    /// C. The mark of `position` in the found row is after `value`, so the search up to it finds one. If B is at or
    /// before `position`, C is the cell of B, so it is searched only otherwise.
    if (!b_position || *b_position > position)
    {
        if (auto c_row = first_at_position(position, row + 1, marks_count))
            update(*c_row, *first_in_row(*c_row, 0, position + 1));
    }

    return result;
}

/// The mark where the data that follows the cell (`row`, `position`) in the file starts, or a later mark, which only
/// gives a later right bound. It is the earliest of the marks after the mark of the cell found by `findFirstMarkAfter`
/// and the marks of the cells that always come later in the file: the next position in the same granule and the first
/// position of the column in the next granule. Those are taken even when they equal the mark of the cell, which is
/// what an empty piece of data looks like.
std::optional<MarkCell> findNextDataStart(
    const MergeTreeMarksGetter & marks, size_t marks_count, size_t row, size_t position, size_t first_column_position)
{
    const auto value = marks.getMark(row, position);
    auto result = findFirstMarkAfter(marks, marks_count, value, row, position, /*or_equal=*/ false);
    auto take = [&](const MarkCell & cell)
    {
        if (!result || cell.mark < result->mark)
            result = cell;
    };

    if (position + 1 < marks.getNumColumns())
        take(MarkCell{marks.getMark(row, position + 1), row, position + 1});
    if (row + 1 < marks_count)
        take(MarkCell{marks.getMark(row + 1, first_column_position), row + 1, first_column_position});

    /// A column's granule is written as one run of its substreams. If the run starts before the cell's mark,
    /// a cell outside the run with an equal mark comes after the cell in the file, as does any cell after the cell
    /// in the run, so the search in row `row` starts after the cell. If the run starts at the cell's mark, an equal mark
    /// outside it may be an empty cell written before the run, so it proves nothing.
    if (first_column_position < position && marks.getMark(row, first_column_position) < value)
    {
        if (auto equal = findFirstMarkAfter(marks, marks_count, value, row, position, /*or_equal=*/ true, position + 1))
            take(*equal);
    }

    return result;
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
        ++num_distinct;
        if (num_distinct > max_transitions)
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

void MergeTreeReaderStream::initAndSeek()
{
    init();
    if (deferred_seek)
    {
        auto [row_index, column_position] = *deferred_seek;
        deferred_seek.reset();
        seekToMarkAndColumn(row_index, column_position);
    }
}

ReadBuffer * MergeTreeReaderStream::getDataBuffer()
{
    initAndSeek();
    return data_buffer;
}

MarkInCompressedFile MergeTreeReaderStream::getMark(size_t row_index, size_t column_position)
{
    /// All marks of an empty file point to its beginning, so don't load them.
    if (file_size == 0)
        return MarkInCompressedFile{0, 0};

    loadMarks();
    return marks_getter->getMark(row_index, column_position);
}

std::optional<CompressedReadBufferBase::CompressedBlock> MergeTreeReaderStream::readCompressedBlock()
{
    /// A seek to a mark before the first read is deferred, and the first block is the one at the mark.
    initAndSeek();

    /// The cached buffer gives decompressed blocks of the cache, and has no compressed block to give.
    if (!compressed_data_buffer || uncompressed_cache)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Compressed blocks are read from stream {} that is not compressed or is read through the uncompressed cache",
            path_prefix);

    return compressed_data_buffer->readCompressedBlock();
}

ReadRangesRegistry::ReadRangesRegistry(std::shared_ptr<RuntimeDataflowStatisticsBlock> block_, bool duplicated_)
    : block(std::move(block_))
    , duplicated(duplicated_)
{
    block->addReadRangesRegistry(this);
}

ReadRangesRegistry::~ReadRangesRegistry()
{
    ProfileEventTimeIncrement<Time::Nanoseconds> watch(ProfileEvents::RuntimeDataflowStatisticsInputNanoseconds);
    /// Freed here rather than with the members, which are destroyed after the timer. Before leaving the statistics, so
    /// that a sweep meanwhile can free the ranges too rather than see a charge it can't free.
    countAndFree();
    block->removeReadRangesRegistry(this);
}

void ReadRangesRegistry::countAndFree()
{
    size_t bytes = 0;
    for (auto & shard : shards)
    {
        /// Merged and freed after the lock.
        Ranges ranges;
        size_t merged = 0;
        {
            std::lock_guard lock(shard.mutex);
            ranges.swap(shard.ranges);
            merged = std::exchange(shard.merged, 0);
        }
        const size_t capacity = ranges.capacity();
        merge(ranges, merged);
        for (const auto & range : ranges)
            bytes += range.end - range.begin;
        /// Given back shard by shard, so that a sweep makes room for the readers as it goes.
        Ranges().swap(ranges);
        block->read_ranges.fetch_sub(capacity, std::memory_order_relaxed);
    }
    (duplicated ? block->duplicated_bytes_read : block->input_bytes_read).fetch_add(bytes, std::memory_order_relaxed);
}

UInt64 ReadRangesRegistry::getFileKey(UInt64 part, std::string_view file_name)
{
    SipHash hash;
    hash.update(part);
    hash.update(file_name);
    return hash.get64();
}

void ReadRangesRegistry::registerRanges(std::span<FileRanges * const> files)
{
    for (auto * file : files)
    {
        auto & file_ranges = file->ranges;
        size_t range_index = 0;
        while (range_index < file_ranges.size())
        {
            const size_t segment = file_ranges[range_index].first >> segment_bits;
            const size_t segment_end = (segment + 1) << segment_bits;
            auto & shard = shards[(file->file + segment) % shards.size()];
            /// The ranges grow only within the limit, or within twice the limit while a sweep frees them. Past it, they
            /// are counted and freed before going on.
            size_t over_limit_growth = 0;
            {
                std::lock_guard lock(shard.mutex);
                auto & ranges = shard.ranges;
                while (range_index < file_ranges.size())
                {
                    auto & range = file_ranges[range_index];
                    if ((range.first >> segment_bits) != segment)
                        break;
                    const UInt64 begin = range.first;
                    const UInt64 end = std::min<UInt64>(range.second, segment_end);
                    chassert(begin <= end);
                    /// The rest of a range past the segment goes to the shard of the next one.
                    const bool split = end < range.second;
                    /// A file is mostly read on from where its last range ended, or, reading backwards, from where it
                    /// began. That range is extended in place while it is among the appended ones, which are in no
                    /// order. Whatever is there now is checked to be a range the new one touches, so a position a
                    /// merge or a free made stale, or one in another shard, does no harm.
                    bool extended = false;
                    if (shard.merged <= file->last_range && file->last_range < ranges.size())
                    {
                        auto & last = ranges[file->last_range];
                        if (last.file == file->file && begin <= last.end && last.begin <= end)
                        {
                            last.begin = std::min<UInt64>(last.begin, begin);
                            last.end = std::max<UInt64>(last.end, end);
                            extended = true;
                        }
                    }
                    if (!extended)
                    {
                        if (ranges.size() == ranges.capacity())
                        {
                            /// A full vector doubles its capacity, at least to one range.
                            const size_t growth = std::max<size_t>(ranges.capacity(), 1);
                            if (block->readRangesOverLimit(growth))
                            {
                                over_limit_growth = growth;
                                break;
                            }
                        }
                        const size_t capacity_before = ranges.capacity();
                        file->last_range = ranges.size();
                        ranges.emplace_back(file->file, begin, end);
                        /// Charged by the memory the ranges hold, which merging does not give back.
                        if (ranges.capacity() != capacity_before)
                            charge(ranges.capacity() - capacity_before);
                    }
                    if (split)
                    {
                        range.first = end;
                        break;
                    }
                    ++range_index;
                }
                /// Merged in bulk, once the appended ranges are twice as many as the merged ones, so that each merge is
                /// paid for by the ranges appended since the last one. Not as many: after a merge every stream appends
                /// the continuation of its range once, and these alone must not bring the next merge.
                if (ranges.size() - shard.merged >= std::max<size_t>(2 * shard.merged, 64))
                    merge(ranges, shard.merged);
            }
            if (over_limit_growth)
                block->countAndFreeReadRanges(over_limit_growth);
        }
        file_ranges.clear();
    }
}

void ReadRangesRegistry::merge(Ranges & ranges, size_t & merged) noexcept
{
    if (merged == ranges.size())
        return;

    const auto appended = ranges.begin() + merged;
    std::sort(appended, ranges.end());
    /// Without the memory for a buffer, it merges without one.
    std::inplace_merge(ranges.begin(), appended, ranges.end());

    size_t last = 0;
    for (size_t i = 1; i < ranges.size(); ++i)
    {
        if (ranges[i].file == ranges[last].file && ranges[i].begin <= ranges[last].end)
            ranges[last].end = std::max(ranges[last].end, ranges[i].end);
        else
        {
            ++last;
            ranges[last] = ranges[i];
        }
    }
    ranges.resize(last + 1);
    merged = ranges.size();
}

void ReadRangesRegistry::charge(size_t num_ranges)
{
    ProfileEvents::increment(ProfileEvents::RuntimeDataflowStatisticsCountedRanges, num_ranges);
    block->read_ranges.fetch_add(num_ranges, std::memory_order_relaxed);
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

    /// The prefixes read a metadata stream whole, once.
    if (settings.is_metadata_file)
        return {file_size, file_size};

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
    /// A stream read through a view is also positioned at the granules that marks inside its data refer to, so it
    /// loads its marks for that.
    if (file_view)
    {
        seekToMarkAndColumn(row_index, 0);
        return;
    }

    /// The only mark of the whole part is the start of the file.
    if (row_index != 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeTreeReaderStreamSingleColumnWholePart cannot seek to mark {}", row_index);

    seekToStart();
}

size_t MergeTreeReaderStreamMultipleColumns::getRightOffsetOneColumn(
    size_t right_mark_non_included, size_t column_position, size_t first_column_position)
{
    /// Special case, can happen in Collapsing/Replacing engines
    if (marks_count == 0)
        return 0;

    chassert(right_mark_non_included <= marks_count);
    loadMarks();

    return getRightOffsetByMarks(
        *marks_getter, marks_count, file_size, right_mark_non_included, column_position, first_column_position);
}

/// Marks below are {offset in the file : offset in the decompressed block}. For example, a stripe of two granules of
/// `a Array(UInt64)` with a specialized codec, whose sizes and elements are in separate blocks and whose elements are
/// empty, followed by a `String` column:
///
///          sizes      elements   String
///   g0     {0:0}      {100:0}    {200:0}
///   g1     {100:0}    {200:0}    {4194504:0}
///
/// The empty elements of g1 end where the `String` column of g0 starts, at the equal mark {200:0}, while the first
/// greater mark is {4194504:0}. The sizes of g1 start before the elements, so the equal mark is after them in the file
/// and is taken: the bound of the elements up to g1 is 200, not 4194504.
///
/// If the next data starts inside a block, the whole block is needed. For `n Nullable(UInt64)` in a part with stripes
/// of one granule, with the null map at {0:0}, the values at {0:8} in the same block and the next column at {96:0},
/// the data after the null map starts inside the block at 0, so the bound of the null map is the next block, 96.
size_t MergeTreeReaderStreamMultipleColumns::getRightOffsetByMarks(
    const MergeTreeMarksGetter & marks,
    size_t num_marks,
    size_t total_file_size,
    size_t right_mark_non_included,
    size_t column_position,
    size_t first_column_position)
{
    chassert(first_column_position <= column_position);

    if (right_mark_non_included == 0)
        return marks.getMark(0, column_position).offset_in_compressed_file;

    /// The needed data ends where the next data in the file starts.
    size_t last_row = right_mark_non_included - 1;
    auto next = findNextDataStart(marks, num_marks, last_row, column_position, first_column_position);
    if (!next)
        return total_file_size;

    /// The next data starts a compressed block, so the needed data ends with the previous block.
    if (next->mark.offset_in_decompressed_block == 0)
        return next->mark.offset_in_compressed_file;

    /// The next data starts inside the block with the end of the needed data, so the whole block is needed:
    /// up to the first mark in a later block. Only a greater mark proves a later block, so equal marks are of no use here.
    MarkInCompressedFile end_of_block{
        .offset_in_compressed_file = next->mark.offset_in_compressed_file,
        .offset_in_decompressed_block = std::numeric_limits<size_t>::max()};

    auto after_block = findFirstMarkAfter(marks, num_marks, end_of_block, next->row, next->position, /*or_equal=*/ false);
    return after_block ? after_block->mark.offset_in_compressed_file : total_file_size;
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

std::pair<size_t, size_t> MergeTreeReaderStreamMultipleColumns::estimateMarkRangeBytesOneColumn(
    const MarkRanges & mark_ranges, size_t column_position, size_t first_column_position)
{
    loadMarks();

    /// As a maximal range we return the maximal size of a whole stripe.
    size_t max_range_bytes = 0;
    size_t sum_range_bytes = 0;

    for (const auto & mark_range : mark_ranges)
    {
        auto start_of_stripe_mark = marks_getter->getMark(mark_range.begin, column_position);
        auto start_of_next_stripe_mark = getStartOfNextStripeMark(mark_range.begin, column_position);

        for (size_t mark = mark_range.begin; mark < mark_range.end; ++mark)
        {
            const auto & current_mark = marks_getter->getMark(mark, column_position);

            /// We found a start of new stripe, now update values.
            if (current_mark > start_of_next_stripe_mark)
            {
                auto current_range_bytes
                    = getRightOffsetOneColumn(mark, column_position, first_column_position) - start_of_stripe_mark.offset_in_compressed_file;

                max_range_bytes = std::max(max_range_bytes, current_range_bytes);
                sum_range_bytes += current_range_bytes;

                start_of_stripe_mark = current_mark;
                start_of_next_stripe_mark = getStartOfNextStripeMark(mark, column_position);
            }
        }

        auto current_range_bytes
            = getRightOffsetOneColumn(mark_range.end, column_position, first_column_position) - start_of_stripe_mark.offset_in_compressed_file;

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
        size_t mark_index = row_index + 1;
        while (mark_index < marks_count && marks_getter->getMark(mark_index, 0) <= current_mark)
            ++mark_index;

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

    ssize_t mark_index = row_index;
    while (mark_index >= 0 && marks_getter->getMark(mark_index, column_position + 1) >= current_mark)
        --mark_index;

    return marks_getter->getMark(mark_index + 1, column_position + 1);
}

size_t MergeTreeReaderStreamMultipleColumns::findNextStripe(size_t mark)
{
    /// The next stripe starts with the first mark whose first position starts after the last position of `mark`. Unlike
    /// `getStartOfNextStripeMark`, this is correct with substream marks, where the next position is in the same granule.
    const auto last_position_mark = marks_getter->getMark(mark, marks_getter->getNumColumns() - 1);
    size_t next_stripe = mark + 1;
    while (next_stripe < marks_count && marks_getter->getMark(next_stripe, 0) <= last_position_mark)
        ++next_stripe;
    return next_stripe;
}

size_t MergeTreeReaderStreamOneOfMultipleColumns::getRightOffset(size_t right_mark_non_included)
{
    /// Marks per column, so the column is a single position.
    return getRightOffsetOneColumn(right_mark_non_included, column_position, column_position);
}

std::pair<size_t, size_t> MergeTreeReaderStreamOneOfMultipleColumns::estimateMarkRangeBytes(const MarkRanges & mark_ranges)
{
    return estimateMarkRangeBytesOneColumn(mark_ranges, column_position, column_position);
}

size_t MergeTreeReaderStreamAllOfMultipleColumns::getRightOffset(size_t right_mark_non_included)
{
    /// The stream covers all positions, so the column of a position is unknown.
    size_t last_position = marks_loader->getNumColumns() - 1;
    return getRightOffsetOneColumn(right_mark_non_included, last_position, last_position);
}

std::pair<size_t, size_t> MergeTreeReaderStreamAllOfMultipleColumns::estimateMarkRangeBytes(const MarkRanges & mark_ranges)
{
    if (marks_count == 0)
        return {0, 0};

    loadMarks();
    const size_t num_columns = marks_getter->getNumColumns();
    if (num_columns == 1)
        return estimateMarkRangeBytesOneColumn(mark_ranges, 0, 0);

    /// The stream reads all columns, and all columns of a stripe lie together in the file, from the mark of the first
    /// column to the start of the next stripe. So walk whole stripes instead of estimating every column separately for
    /// every mark: that costs the number of stripes times the number of columns, not the number of marks times the number
    /// of columns with a search of the stripe end for each, which is slow for a part with a `JSON` column with many paths
    /// and substream marks (thousands of columns).
    ///
    /// The sum is the size of the whole stripes. The maximum sizes the read buffer, and the reader seeks to every column
    /// it reads, skipping the others, so it is the largest span of a single column, not the whole stripe: otherwise
    /// reading one of many separately compressed columns would read the whole stripe. The span is from the mark of the
    /// column to its end in the stripe, or to its end in the next stripe if its mark there is in the middle of a
    /// compressed block. The latter is looser than the right offset of the column, but a smaller buffer makes reading
    /// several columns of a stripe slower: the reader refills the buffer more often and reads the skipped columns
    /// between them again.
    const size_t last_column = num_columns - 1;
    size_t max_range_bytes = 0;
    size_t sum_range_bytes = 0;

    auto get_stripe_offset = [&](size_t stripe_mark) -> size_t
    {
        return stripe_mark == marks_count ? file_size : marks_getter->getMark(stripe_mark, 0).offset_in_compressed_file;
    };

    for (const auto & mark_range : mark_ranges)
    {
        size_t mark = mark_range.begin;
        size_t next_stripe = mark < mark_range.end ? findNextStripe(mark) : 0;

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
                            stripe_after_next = findNextStripe(next_stripe);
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
                next_stripe = stripe_after_next ? *stripe_after_next : findNextStripe(mark);
        }
    }

    return {max_range_bytes, sum_range_bytes};
}

size_t MergeTreeReaderStreamRangeOfMultipleColumns::getRightOffset(size_t right_mark_non_included)
{
    return getRightOffsetOneColumn(right_mark_non_included, last_column_position, first_column_position);
}

std::pair<size_t, size_t> MergeTreeReaderStreamRangeOfMultipleColumns::estimateMarkRangeBytes(const DB::MarkRanges & mark_ranges)
{
    if (marks_count == 0)
        return {0, 0};

    loadMarks();

    /// A single position is one contiguous span per range, there are no stripes to find.
    if (marks_getter->getNumColumns() == 1)
        return estimateMarkRangeBytesOneColumn(mark_ranges, 0, 0);

    /// Inside a stripe the column is written granule after granule, each granule's substreams together, so the stream
    /// reads one span per stripe: the sum adds them, with one search of the right offset per stripe. The maximum sizes
    /// the read buffer: the span of the last position from the start of the stripe (the whole span for a column of one
    /// substream), or the largest substream of one granule. In a part with a single column every granule is a stripe,
    /// so there the buffer of a subcolumn read is not the whole column.
    size_t max_range_bytes = 0;
    size_t sum_range_bytes = 0;

    for (const auto & mark_range : mark_ranges)
    {
        size_t mark = mark_range.begin;
        while (mark < mark_range.end)
        {
            const size_t stop = std::min(findNextStripe(mark), mark_range.end);
            const size_t end_offset = getRightOffsetOneColumn(stop, last_column_position, first_column_position);
            sum_range_bytes += end_offset - marks_getter->getMark(mark, first_column_position).offset_in_compressed_file;

            const size_t last_position_offset = marks_getter->getMark(mark, last_column_position).offset_in_compressed_file;
            if (end_offset > last_position_offset)
                max_range_bytes = std::max(max_range_bytes, end_offset - last_position_offset);

            /// Walk the substreams of the stripe backwards in file order. As in `getRightOffsetByMarks`, a substream ends
            /// where the next one starts, or at the end of that block if the next one starts in the middle of a block.
            MarkInCompressedFile next_mark{.offset_in_compressed_file = end_offset, .offset_in_decompressed_block = 0};
            size_t next_block_end = end_offset;
            for (size_t row = stop; row > mark; --row)
            {
                for (size_t position = last_column_position + 1; position > first_column_position; --position)
                {
                    const auto current_mark = marks_getter->getMark(row - 1, position - 1);
                    const size_t current_end
                        = next_mark.offset_in_decompressed_block == 0 ? next_mark.offset_in_compressed_file : next_block_end;

                    if (current_end > current_mark.offset_in_compressed_file)
                        max_range_bytes = std::max(max_range_bytes, current_end - current_mark.offset_in_compressed_file);

                    if (current_mark.offset_in_compressed_file < next_mark.offset_in_compressed_file)
                        next_block_end = next_mark.offset_in_compressed_file;
                    next_mark = current_mark;
                }
            }

            mark = stop;
        }
    }

    return {max_range_bytes, sum_range_bytes};
}

}
