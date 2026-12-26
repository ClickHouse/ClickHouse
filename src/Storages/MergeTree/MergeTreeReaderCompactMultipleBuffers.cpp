#include <Storages/MergeTree/MergeTreeReaderCompactMultipleBuffers.h>
#include <Storages/MergeTree/MergeTreeDataPartCompact.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/assert_cast.h>
#include <Common/iota.h>

#include <algorithm>
#include <limits>
#include <ranges>
#include <unordered_set>

namespace ProfileEvents
{
    extern const Event RuntimeDataflowStatisticsInputNanoseconds;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

size_t MergeTreeReaderCompactMultipleBuffers::readRows(
    size_t from_mark,
    size_t current_range_last_mark,
    bool continue_reading, size_t max_rows_to_read,
    MutableColumns & res_columns, Columns & shared_columns)
try
{
    /// The streams are created by `readGranule` when a granule is read from the part: if the columns cache serves all
    /// the granules, no stream is needed, and creating one would load the marks (see `shouldUseSharedStream`).
    if (continue_reading)
        from_mark = next_mark;

    return readGranules(from_mark, current_range_last_mark, continue_reading, max_rows_to_read, res_columns, shared_columns);
}
catch (...)
{
    if (!isRetryableException(std::current_exception()) && !isQueryCancellation(std::current_exception()))
        data_part_info_for_read->reportBroken();

    /// Better diagnostics.
    try
    {
        rethrow_exception(std::current_exception());
    }
    catch (Exception & e)
    {
        e.addMessage(getMessageForDiagnosticOfBrokenPart(from_mark, max_rows_to_read));
    }

    throw;
}

void MergeTreeReaderCompactMultipleBuffers::readGranule(
    size_t mark, size_t rows_to_read, MutableColumns & res_columns, const std::vector<bool> * columns_mask)
{
    init();

    auto is_selected = [&](size_t pos) { return res_columns[pos] && (!columns_mask || (*columns_mask)[pos]); };

    deserialize_binary_bulk_state_map.clear();
    deserialize_binary_bulk_state_map_for_subcolumns.clear();

    /// Use cache to avoid reading the column with the same name twice.
    /// It may happen if there are empty array Nested in the part.
    std::unordered_map<String, ColumnPtr> columns_cache;
    std::unordered_map<String, ISerialization::SubstreamsDeserializeStatesCache> deserialize_states_caches;

    /// If we don't have substream marks and we need to read multiple subcolumns from a single column in storage,
    /// we will read the whole column only once and then reuse to extract all subcolumns.
    /// We cannot use SubstreamsCache for it, because we may also read the full column itself
    /// and it might be not empty inside res_columns (and SubstreamsCache contains the whole columns).
    std::unordered_map<String, ColumnPtr> columns_cache_for_subcolumns;

    const size_t right_mark = getRightMarkToRead(mark);
    for (size_t pos : read_order)
    {
        if (!is_selected(pos))
            continue;

        /// If we have substream marks, subcolumns will be read separately.
        if (columns_to_read[pos].isSubcolumn() && has_substream_marks)
            continue;

        auto & stream = *streams[pos];
        stream.adjustRightMark(right_mark); /// Must go before seek.
        stream.seekToMarkAndColumn(mark, has_substream_marks ? columns_substreams.getFirstSubstreamPosition(*column_positions[pos]) : *column_positions[pos]);

        auto * cache_for_subcolumns = columns_for_offsets[pos] ? nullptr : &columns_cache_for_subcolumns;
        auto & deserialize_states_cache = deserialize_states_caches[columns_to_read[pos].getNameInStorage()];
        readPrefix(pos, mark, stream, &deserialize_states_cache);
        readData(pos, *res_columns[pos], rows_to_read, mark, res_columns[pos]->size(), stream, columns_cache, cache_for_subcolumns, nullptr);
    }

    /// If we have subcolumns and substreams marks, we read subcolumns separately, because we want to
    /// use deserialization prefixes cache and substreams cache during deserialization of subcolumns of the same column.
    if (has_substream_marks && has_subcolumns)
    {
        readSubcolumnsPrefixes(mark);
        initSubcolumnsDeserializationOrder();
        for (const auto & [column, subcolumns_order] : subcolumns_deserialization_order)
        {
            /// The selected subcolumns of the column hold the same number of rows: the granules
            /// before this one were read or served for all of them.
            auto first_selected = std::find_if(subcolumns_order.begin(), subcolumns_order.end(), is_selected);
            if (first_selected == subcolumns_order.end())
                continue;

            ISerialization::SubstreamsCache substreams_cache;
            size_t subcolumns_size_before_reading = res_columns[*first_selected]->size();
            for (size_t pos : subcolumns_order)
            {
                if (!is_selected(pos))
                    continue;

                readData(pos, *res_columns[pos], rows_to_read, mark, subcolumns_size_before_reading, *streams[pos], columns_cache, &columns_cache_for_subcolumns, &substreams_cache);
            }
        }
    }
}

void MergeTreeReaderCompactMultipleBuffers::prefetchBeginOfRange(Priority priority)
{
    bool do_prefetch = data_part_info_for_read->getDataPartStorage()->isStoredOnRemoteDisk()
        ? settings.read_settings.remote_fs_settings.prefetch
        : settings.read_settings.local_fs_settings.prefetch;

    if (!do_prefetch || all_mark_ranges.getNumberOfMarks() == 0)
        return;

    /// `readRows` serves a range that is in the columns cache without reading the part, so a
    /// prefetch would spend the IO, and on remote storage the requests, that the cache avoids.
    /// The entries can be evicted before the read: then the range is read without a prefetch.
    if (canServeFirstRangeFromCache())
        return;

    try
    {
        init();

        size_t from_mark = all_mark_ranges.front().begin;
        const size_t right_mark = getRightMarkToRead(from_mark);
        auto prefetch = [&](Stream & stream)
        {
            /// The first position to read is unknown: a prefetch could read data that is not needed.
            if (!stream.first_position)
                return;

            stream.stream->adjustRightMark(right_mark);
            stream.stream->seekToMarkAndColumn(from_mark, *stream.first_position);
            stream.stream->getDataBuffer()->prefetch(priority);
        };

        if (shared_stream)
            prefetch(*shared_stream);
        else
            for (auto & [_, stream] : streams_by_position)
                prefetch(stream);
    }
    catch (...)
    {
        if (!isRetryableException(std::current_exception()) && !isQueryCancellation(std::current_exception()))
            data_part_info_for_read->reportBroken();
        throw;
    }
}

void MergeTreeReaderCompactMultipleBuffers::updateReadRequestMap(MarkRangesPtr request_map)
{
    MergeTreeReaderCompact::updateReadRequestMap(std::move(request_map));
    if (initialized)
        updateStreamsReadRequestMap();
}

void MergeTreeReaderCompactMultipleBuffers::updateStreamsReadRequestMap()
{
    /// Every stream converts the marks to the byte ranges of its own column.
    if (shared_stream)
        shared_stream->stream->updateReadRequestMap(read_request_map);
    for (auto & [_, stream] : streams_by_position)
        stream.stream->updateReadRequestMap(read_request_map);
}

void MergeTreeReaderCompactMultipleBuffers::setStreamsRangesReadSink()
{
    ranges_read.file = ReadRangesRegistry::getFileKey(
        getReadRangesPartHash(), MergeTreeDataPartCompact::DATA_FILE_NAME_WITH_EXTENSION);
    if (shared_stream)
        shared_stream->stream->setRangesReadSink(&ranges_read.ranges);
    for (auto & [_, stream] : streams_by_position)
        stream.stream->setRangesReadSink(&ranges_read.ranges);
}

void MergeTreeReaderCompactMultipleBuffers::setReadRangesRegistry(ReadRangesRegistryPtr registry)
{
    MergeTreeReaderCompact::setReadRangesRegistry(std::move(registry));
    /// The streams created later get their sink in `init`.
    setStreamsRangesReadSink();
}

void MergeTreeReaderCompactMultipleBuffers::registerReadRanges()
{
    if (!read_ranges_registry || ranges_read.ranges.empty())
        return;

    ProfileEventTimeIncrement<Time::Nanoseconds> watch(ProfileEvents::RuntimeDataflowStatisticsInputNanoseconds);
    ReadRangesRegistry::FileRanges * const files[] = {&ranges_read};
    read_ranges_registry->registerRanges(files);
}

MergeTreeReaderStream & MergeTreeReaderCompactMultipleBuffers::getStream(const NameAndTypePair & column)
{
    init();

    auto it = streams_by_name.find(column.getNameInStorage());
    if (it == streams_by_name.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "There is no stream for column {} in part {}", column.name, data_part_info_for_read->getDataPartStorage()->getFullPath());

    return *it->second;
}

size_t MergeTreeReaderCompactMultipleBuffers::getRightMarkToRead(size_t mark)
{
    /// One buffer for all columns reads the columns of a granule one after another: it is bounded at the end of the task.
    if (shared_stream || streams_by_position.empty())
        return last_mark_to_read;

    /// The streams only move forward within a task, and a bound only grows (see `adjustRightMark`), so every stripe
    /// is read with a separate request that ends at the end of the data of the column in the stripe.
    auto & stream = assert_cast<MergeTreeReaderStreamOneOfMultipleColumns &>(*streams_by_position.begin()->second.stream);
    return std::min(last_mark_to_read, stream.getFirstMarkOfNextStripe(mark));
}

bool MergeTreeReaderCompactMultipleBuffers::shouldUseSharedStream()
{
    /// A part is written in stripes if, for some granule, the next granule of the first column precedes this granule
    /// of the second column: both granules are in the same stripe of more than one granule. Otherwise all columns of
    /// every granule are adjacent, and separate buffers for the columns would read the whole file each, so one buffer
    /// is used for all columns.
    /// The stripes of one part can have different numbers of granules: e.g. a granule bigger than
    /// `compact_parts_max_bytes_to_buffer` is written as a separate stripe. So the granules to read are checked, not
    /// only the first one. Only these granules are checked, not the whole part: separate buffers are useful only if
    /// the granules to read are in stripes, and the cost of the check stays proportional to the amount of data to
    /// read, e.g. a point query does not walk all marks of a big part.
    /// The granules of a column are compared by the mark of its first substream: with substream marks, the marks
    /// of all substreams of one column of one granule are adjacent in both layouts.
    /// Every granule to read is compared with the next one, and the first granule of a range also with the previous
    /// one: otherwise a range of only the last granule of a stripe would not be recognized as striped.
    size_t marks_count = data_part_info_for_read->getMarksCount();
    size_t num_columns = data_part_info_for_read->getColumns().size();
    if (marks_count < 2 || num_columns < 2)
        return true;

    size_t second_column_position = has_substream_marks ? columns_substreams.getFirstSubstreamPosition(1) : 1;
    if (!marks_getter)
        marks_getter = marks_loader->loadMarks();

    /// One buffer reads a granule of all columns before the next granule. If two consecutive granules to read are in
    /// the same stripe, it seeks back to the next granule of the first column. If the data of the range does not fit
    /// into the buffer, such a backward seek leaves the buffer, and it is a new request that reads the data after it
    /// again: the stripe is read again for every granule (e.g. a mutation of a small part reads all its columns).
    const size_t buffer_size = data_part_info_for_read->getDataPartStorage()->isStoredOnRemoteDisk()
        ? settings.read_settings.remote_fs_settings.buffer_size
        : settings.read_settings.local_fs_settings.buffer_size;
    const size_t file_size = data_part_info_for_read->getFileSizeOrZero(MergeTreeDataPartCompact::DATA_FILE_NAME_WITH_EXTENSION);
    const size_t last_position = marks_getter->getNumColumns() - 1;

    /// The bytes from the first granule of the range to the end of its last granule in the last column.
    auto get_range_bytes = [&](const MarkRange & range) -> size_t
    {
        size_t begin = marks_getter->getMark(range.begin, 0).offset_in_compressed_file;
        size_t end = range.end < marks_count ? marks_getter->getMark(range.end, last_position).offset_in_compressed_file : file_size;
        /// The size of the file is unknown: assume the worst.
        if (end < begin)
            return std::numeric_limits<size_t>::max();
        return end - begin;
    };

    bool is_striped = false;
    bool rereads_stripes = false;
    for (const auto & range : all_mark_ranges)
    {
        for (size_t mark = range.begin > 0 ? range.begin - 1 : 0; mark < range.end && mark + 1 < marks_count; ++mark)
        {
            if (marks_getter->getMark(mark + 1, 0) < marks_getter->getMark(mark, second_column_position))
            {
                is_striped = true;
                if (mark >= range.begin && mark + 1 < range.end && get_range_bytes(range) > buffer_size)
                {
                    rereads_stripes = true;
                    break;
                }
            }
        }

        if (rereads_stripes)
            break;
    }

    if (!is_striped)
        return true;

    /// A separate buffer for every column pays off when the columns are read over enough granules: the buffers of the
    /// columns then read fewer bytes than the single buffer and can be prefetched in parallel, while for a few granules
    /// the single buffer makes fewer read requests than one request per column.
    /// The trade-off depends on the granules this reader will actually touch, not on the size of the whole part:
    /// a point read of a few granules from a large part is cheaper with the single buffer.
    /// But if the single buffer would read the stripes again for every granule, the separate buffers are used
    /// regardless of the number of granules.
    /// The buffers are created per physical column of the part, so subcolumns of one column (e.g. paths of `JSON`) share a
    /// buffer, and columns missing in the part have none: count the distinct columns of the part to read.
    /// The reader is reused for the later read tasks of the same part (see `updateAllMarkRanges`), so the choice is made
    /// for the current mark ranges and is made again when they change.
    if (rereads_stripes)
        return false;

    std::unordered_set<size_t> physical_columns_to_read;
    for (const auto & position : column_positions)
        if (position)
            physical_columns_to_read.insert(*position);

    size_t num_granules = all_mark_ranges.getNumberOfMarks();
    if (num_granules < settings.compact_parts_min_granules_to_multibuffer_read && num_granules < physical_columns_to_read.size())
        return true;

    return false;
}

void MergeTreeReaderCompactMultipleBuffers::fillReadOrder()
{
    read_order.resize(columns_to_read.size());
    iota(read_order.data(), read_order.size(), size_t{0});

    /// Stable, since the columns with the same position share the caches of a granule.
    std::ranges::stable_sort(read_order, {}, [&](size_t pos)
    {
        return column_positions[pos].value_or(std::numeric_limits<size_t>::max());
    });
}

std::optional<size_t> MergeTreeReaderCompactMultipleBuffers::getFirstPositionToRead(size_t column_idx) const
{
    size_t column_position = *column_positions[column_idx];
    if (!has_substream_marks)
        return column_position;

    /// A full column is read from its first substream. Without a subcolumn, there is nothing to narrow.
    const auto & column = columns_to_read[column_idx];
    if (!column.isSubcolumn() || columns_for_offsets[column_idx])
        return columns_substreams.getFirstSubstreamPosition(column_position);

    /// A subcolumn is read by seeking to the marks of its own substreams (see `readPrefix` and `readData`),
    /// which can be far from the first substream of the column: e.g. `t.b` of `t Tuple(s String, b UInt64)`
    /// does not read `t.s`. The substreams are enumerated without the deserialization state, so for the types
    /// with a dynamic structure only the substreams of the prefix are known. They are read first and precede
    /// the data, so the minimum is still the first position to read.
    std::optional<size_t> first_position;
    ISerialization::EnumerateStreamsSettings enumerate_settings;
    enumerate_settings.data_part_type = MergeTreeDataPartType::Compact;
    enumerate_settings.use_specialized_prefixes_and_suffixes_substreams = true;
    enumerate_settings.check_stream_exists_callback = [&](const ISerialization::SubstreamPath & substream_path) -> bool
    {
        return columns_substreams.tryGetSubstreamPosition(column_position, column, substream_path, storage_settings).has_value();
    };

    serializations[column_idx]->enumerateStreams(enumerate_settings, [&](const ISerialization::SubstreamPath & substream_path)
    {
        if (needSkipStream(column_idx, substream_path))
            return;

        auto position = columns_substreams.tryGetSubstreamPosition(column_position, column, substream_path, storage_settings);
        if (position && (!first_position || *position < *first_position))
            first_position = position;
    }, ISerialization::SubstreamData(serializations[column_idx]).withType(column.type));

    return first_position;
}

void MergeTreeReaderCompactMultipleBuffers::updateAllMarkRanges(const MarkRanges & ranges)
try
{
    const size_t previous_last_mark_to_read = last_mark_to_read;
    MergeTreeReaderCompact::updateAllMarkRanges(ranges);

    /// The streams were created for the mark ranges of a previous task. If the choice between one buffer for all
    /// columns and a buffer per column is different for the new ranges, the streams are created again on the next read.
    /// A reader without columns of the part has no streams, and the choice does not matter.
    if (!initialized || (!shared_stream && streams_by_position.empty()))
        return;

    /// The right bound of a stream only grows (see `adjustRightMark`). The per-column streams are bounded at the end
    /// of the stripe, so if the new task starts before the end of the previous one (e.g. a read in reverse order),
    /// the bounds of the previous task would stay, and the streams would read through the data of the other columns
    /// between the stripes of their columns. Such a task seeks backward anyway, so the streams are created again.
    bool goes_backward = !shared_stream
        && std::ranges::any_of(ranges, [&](const MarkRange & range) { return range.begin < previous_last_mark_to_read; });
    if (!goes_backward && shared_stream.has_value() == shouldUseSharedStream())
        return;

    initialized = false;
    streams.clear();
    streams_by_name.clear();
    streams_by_position.clear();
    shared_stream.reset();
}
catch (...)
{
    if (!isRetryableException(std::current_exception()) && !isQueryCancellation(std::current_exception()))
        data_part_info_for_read->reportBroken();
    throw;
}

void MergeTreeReaderCompactMultipleBuffers::init()
try
{
    if (initialized)
        return;

    size_t marks_count = data_part_info_for_read->getMarksCount();

    auto create_stream = [&]<typename StreamType>(auto &&... args) -> std::unique_ptr<MergeTreeReaderStream>
    {
        return std::make_unique<StreamType>(
            std::forward<decltype(args)>(args)...,
            data_part_info_for_read->getDataPartStorage(), MergeTreeDataPartCompact::DATA_FILE_NAME,
            MergeTreeDataPartCompact::DATA_FILE_EXTENSION, marks_count,
            all_mark_ranges, settings, uncompressed_cache,
            data_part_info_for_read->getFileSizeOrZero(MergeTreeDataPartCompact::DATA_FILE_NAME_WITH_EXTENSION),
            marks_loader, profile_callback, clock_type);
    };

    /// A reader can have no columns of the part to read, e.g. the main reader of a task when `PREWHERE` has read all
    /// the columns, or a reader of columns missing in the part. It must not create a stream, which would be prefetched.
    bool has_columns_in_part = std::ranges::any_of(column_positions, [](const auto & position) { return position.has_value(); });
    bool use_shared_stream = has_columns_in_part && shouldUseSharedStream();

    streams.assign(columns_to_read.size(), nullptr);

    /// The substreams of a granule are written in the order of their positions, so the reading of a granule
    /// never needs the data before the smallest of the first positions of the columns to read with a stream.
    /// The prefetch starts there and does not read the leading columns and substreams that are not requested.
    /// If the first position of some column is unknown, the stream is not prefetched.
    auto update_first_position = [&](Stream & stream, bool is_first_column, size_t column_idx)
    {
        auto position = getFirstPositionToRead(column_idx);
        if (is_first_column)
            stream.first_position = position;
        else if (!position || !stream.first_position)
            stream.first_position.reset();
        else
            stream.first_position = std::min(*stream.first_position, *position);
    };

    if (use_shared_stream)
    {
        shared_stream.emplace(Stream{.stream = create_stream.operator()<MergeTreeReaderStreamAllOfMultipleColumns>(), .first_position = {}});
        bool is_first_column = true;
        for (size_t i = 0; i < columns_to_read.size(); ++i)
        {
            if (!column_positions[i])
                continue;

            streams[i] = shared_stream->stream.get();
            update_first_position(*shared_stream, is_first_column, i);
            is_first_column = false;
        }
    }
    else
    {
        for (size_t i = 0; i < columns_to_read.size(); ++i)
        {
            if (!column_positions[i])
                continue;

            size_t column_position = *column_positions[i];
            auto it = streams_by_position.find(column_position);
            bool is_first_column = it == streams_by_position.end();
            if (is_first_column)
            {
                /// The right bound of the stream is computed from the marks of the last substream of the column,
                /// so that the data of all substreams of the column is inside the bound.
                size_t first_position = has_substream_marks ? columns_substreams.getFirstSubstreamPosition(column_position) : column_position;
                size_t last_position = has_substream_marks ? columns_substreams.getLastSubstreamPosition(column_position) : column_position;

                it = streams_by_position.emplace(
                    column_position,
                    Stream{.stream = create_stream.operator()<MergeTreeReaderStreamOneOfMultipleColumns>(first_position, last_position), .first_position = {}}).first;
            }

            streams[i] = it->second.stream.get();
            update_first_position(it->second, is_first_column, i);
        }
    }

    for (size_t i = 0; i < columns_to_read.size(); ++i)
        if (streams[i])
            streams_by_name[columns_to_read[i].getNameInStorage()] = streams[i];

    initialized = true;
    updateStreamsReadRequestMap();
    if (read_ranges_registry)
        setStreamsRangesReadSink();
}
catch (...)
{
    if (!isRetryableException(std::current_exception()) && !isQueryCancellation(std::current_exception()))
        data_part_info_for_read->reportBroken();
    throw;
}

}
