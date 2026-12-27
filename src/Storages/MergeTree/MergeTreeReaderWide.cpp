#include <Storages/MergeTree/MergeTreeReaderWide.h>
#include <Storages/MergeTree/ColumnsCache.h>

#include <Columns/ColumnArray.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/Serializations/SerializationString.h>
#include <DataTypes/Serializations/SerializationStringGranule.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/DataTypeNested.h>
#include <DataTypes/Serializations/SubstreamView.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Interpreters/Context.h>
#include <Storages/MergeTree/DeserializationPrefixesCache.h>
#include <Storages/MergeTree/IMergeTreeReader.h>
#include <Storages/MergeTree/MergeTreeDataPartWide.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Common/escapeForFileName.h>
#include <Common/FailPoint.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Core/UUID.h>
#include <IO/SharedThreadPools.h>
#include <Compression/CachedCompressedReadBuffer.h>

#include <algorithm>

namespace ProfileEvents
{
    extern const Event ColumnsCacheHits;
    extern const Event ColumnsCacheMisses;
    extern const Event RuntimeDataflowStatisticsInputNanoseconds;
}

namespace DB
{

namespace FailPoints
{
    extern const char columns_cache_reader_pause_before_later_range[];
    extern const char columns_cache_reader_pause_after_claim[];
    extern const char columns_cache_reader_unbounded_fill_wait[];
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsNonZeroUInt64 object_shared_data_max_paths_in_statistics;
}

namespace
{
    constexpr auto DATA_FILE_EXTENSION = ".bin";

    /// The key of a stream in the reader's stream map. It is the data file name, except that several views of one file
    /// are told apart by the keys of the views.
    String getStreamKey(const ISerialization::SubstreamPath & substream_path, const String & stream_name)
    {
        if (auto view = ISerialization::getStreamView(substream_path))
            return stream_name + ":" + view->key;
        return stream_name;
    }
}

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
}

MergeTreeReaderWide::MergeTreeReaderWide(
    MergeTreeDataPartInfoForReaderPtr data_part_info_,
    const NamesAndTypesList & columns_,
    const VirtualFields & virtual_fields_,
    const StorageSnapshotPtr & storage_snapshot_,
    const MergeTreeSettingsPtr & storage_settings_,
    UncompressedCache * uncompressed_cache_,
    ColumnsCache * columns_cache_,
    MarkCache * mark_cache_,
    DeserializationPrefixesCache * deserialization_prefixes_cache_,
    const MarkRanges & mark_ranges_,
    const MergeTreeReaderSettings & settings_,
    const ValueSizeMap & avg_value_size_hints_,
    const ReadBufferFromFileBase::ProfileCallback & profile_callback_,
    clockid_t clock_type_)
    : IMergeTreeReader(
        data_part_info_,
        columns_,
        virtual_fields_,
        storage_snapshot_,
        storage_settings_,
        uncompressed_cache_,
        columns_cache_,
        mark_cache_,
        mark_ranges_,
        settings_,
        avg_value_size_hints_)
    , deserialization_prefixes_cache(deserialization_prefixes_cache_)
    , profile_callback(profile_callback_)
    , clock_type(clock_type_)
    , read_without_marks(
        settings.can_read_part_without_marks
        && all_mark_ranges.isOneRangeForWholePart(data_part_info_for_read->getMarksCount()))
    , log(getLogger("MergeTreeReaderWide"))
{
    /// A part read without marks has streams that cannot seek, so a granule served from the
    /// cache could not be followed by one read from the part. Such a read still populates the
    /// cache: it reads every granule from its first row to its last.
    initColumnsCache(/*can_read=*/ !read_without_marks);

    /// Skipping a granule needs a seek to the next payload. A cache hit can also bypass the reader
    /// that builds the row mask, so mixed cache and disk reads keep every row.
    if (read_without_marks || columns_cache_reads_possible || columns_cache_writes_possible)
        dropStringRangeFilters();

    try
    {
        column_kinds.resize(columns_to_read.size());
        auto requested = getColumns().begin();
        for (size_t i = 0; i < columns_to_read.size(); ++i, ++requested)
        {
            /// Column was dropped by a pending mutation or invalidated. Don't read stale data;
            auto & kind = column_kinds[i];
            kind.skipped = isColumnDroppedByPendingMutation(i) || isSystemColumnInvalidated(i);
            if (!kind.skipped)
                addStreams(columns_to_read[i], serializations[i], kind);
            has_columns_read_only_from_part = has_columns_read_only_from_part || kind.read_only_from_part;
            kind.regular = !kind.skipped && !kind.absent_from_part && !kind.read_only_from_part;
            kind.needs_conversion = !columns_to_read[i].type->equals(*requested->type);
            num_regular_columns += kind.regular;
        }

        /// Default expressions run before the mask is applied. A missing column can depend on
        /// a string that the reader would otherwise skip.
        if (num_regular_columns != columns_to_read.size())
            dropStringRangeFilters();
        else if (settings.allow_replicated_strings && !settings.is_merge_or_mutation && !read_without_marks
            && !columns_cache_reads_possible && !columns_cache_writes_possible
            && settings.string_aggregation == MergeTreeReaderSettings::StringAggregation::None)
        {
            size_t largest = 0;
            for (size_t i = 0; i < columns_to_read.size(); ++i)
            {
                const auto * strings = typeid_cast<const SerializationString *>(serializations[i].get());
                if (!strings || !strings->usesAdaptiveSerialization() || columns_to_read[i].isSubcolumn() || column_kinds[i].needs_conversion)
                    continue;

                size_t bytes = data_part_info_for_read->getColumnSize(columns_to_read[i].name).data_uncompressed;
                if (bytes <= largest)
                    continue;

                ResolvedSubstream computed;
                ISerialization::SubstreamPath path;
                path.push_back(ISerialization::Substream::StringSizes);
                const auto & name = resolveSubstream(nullptr, columns_to_read[i], path, computed).stream_name;
                if (name)
                {
                    dictionary_marks = streams.find(*name);
                    largest = bytes;
                }
            }
        }
    }
    catch (...)
    {
        if (!isRetryableException(std::current_exception()) && !isQueryCancellation(std::current_exception()))
            data_part_info_for_read->reportBroken();
        throw;
    }
}

size_t MergeTreeReaderWide::adjustBlockSize(size_t first_mark, size_t end_mark, size_t rows) const
{
    if (!dictionary_marks || end_mark - first_mark < 3)
        return rows;

    /// For marks [A, A, A, B] a three-granule block can keep A by reference. For [A, B, B, B]
    /// keep the requested block size. Splitting at every short run would create many tiny blocks.
    const auto & granularity = data_part_info_for_read->getIndexGranularity();
    size_t marks = std::min(end_mark - first_mark, granularity.countMarksForRows(first_mark, rows));
    if (marks < 3)
        return rows;
    const auto first = dictionary_marks->getMark(first_mark);
    size_t same = first_mark + 1;
    size_t different = first_mark + marks - 1;
    if (dictionary_marks->getMark(same) != first || dictionary_marks->getMark(different) == first)
        return rows;
    while (different - same > 1)
    {
        size_t middle = same + (different - same) / 2;
        if (dictionary_marks->getMark(middle) == first)
            same = middle;
        else
            different = middle;
    }

    size_t prefix = granularity.getRowsCountInRange(first_mark, different);
    return prefix >= rows / 2 && prefix < rows ? prefix : rows;
}

void MergeTreeReaderWide::updateReadRequestMap(MarkRangesPtr request_map)
{
    IMergeTreeReader::updateReadRequestMap(request_map);
    /// Announcing the map can load marks, which never happens under the `FileStreams` mutex.
    for (auto * stream : streams.getAll())
        stream->updateReadRequestMap(request_map);
}

void MergeTreeReaderWide::prefetchBeginOfRange(Priority priority)
{
    streams.clearPrefetched();

    if (all_mark_ranges.getNumberOfMarks() == 0)
        return;

    /// `readRows` serves a whole range that is in the columns cache from the cached columns,
    /// block by block, and never touches the streams of that range - so prefetching them here
    /// would spend the IO, and on remote storage the object-storage requests, that the cache
    /// exists to avoid. This runs before the task is handed to a reading thread, which is why
    /// the decision has to be probed here rather than read off the reader's state.
    /// The entries can be evicted between this probe and the read, in which case the range is
    /// read from disk without a prefetch: correct, and no worse than a cache miss.
    if (canServeFirstRangeFromCache())
    {
        LOG_TEST(log, "Not prefetching the beginning of the range: it can be served from the columns cache");
        return;
    }

    try
    {
        /// Start prefetches for all columns. But don't deserialize prefixes, because it can be a heavy operation
        /// (for example for JSON column) and starting prefetches for all subcolumns here can consume a lot of memory.
        prefetchForAllColumns(priority, columns_to_read.size(), all_mark_ranges.front().begin, false, /*deserialize_prefixes=*/false);
        prefetched_from_mark = all_mark_ranges.front().begin;
        /// Arguments explanation:
        /// Current prefetch is done for read tasks before they can be picked by reading threads in IMergeTreeReadPool::getTask method.
        /// 1. columns_to_read.size() == requested_columns.size() == readRows::res_columns.size().
        /// 2. continue_reading == false, as we haven't read anything yet.
    }
    catch (...)
    {
        if (!isRetryableException(std::current_exception()) && !isQueryCancellation(std::current_exception()))
            data_part_info_for_read->reportBroken();
        throw;
    }
}

void MergeTreeReaderWide::prefetchForAllColumns(
    Priority priority,
    size_t num_columns,
    size_t from_mark,
    bool continue_reading,
    bool deserialize_prefixes)
{
    prefetchForColumns(priority, num_columns, from_mark, deserialize_prefixes,
        [&](size_t) -> std::optional<bool> { return continue_reading; });
}

void MergeTreeReaderWide::prefetchForColumns(
    Priority priority,
    size_t num_columns,
    size_t from_mark,
    bool deserialize_prefixes,
    const ColumnReadSelector & selector)
{
    bool do_prefetch = data_part_info_for_read->getDataPartStorage()->isStoredOnRemoteDisk()
        ? settings.read_settings.remote_fs_settings.prefetch
        : settings.read_settings.local_fs_settings.prefetch;

    if (!do_prefetch || all_mark_ranges.getNumberOfMarks() == 0)
        return;
    if (settings.filesystem_prefetches_limit && num_columns > settings.filesystem_prefetches_limit)
        return;

    /// Request reading of data in advance,
    /// so if reading can be asynchronous, it will also be performed in parallel for all columns.
    auto prefetch_columns = [&]
    {
        for (size_t pos = 0; pos < num_columns; ++pos)
        {
            if (isColumnSkipped(pos))
                continue;

            const auto continue_reading = selector(pos);
            if (!continue_reading)
                continue;

            try
            {
                auto & cache = caches[getNameOfSubstreamsCache(columns_to_read[pos])];
                prefetchForColumn(
                    priority, columns_to_read[pos], serializations[pos], from_mark, *continue_reading, cache);
            }
            catch (Exception & e)
            {
                /// Better diagnostics.
                e.addMessage("(while reading column " + columns_to_read[pos].name + ")");
                throw;
            }
        }
    };

    if (deserialize_prefixes)
    {
        /// The streams known without the prefixes are prefetched first, so that their reads overlap with reading the
        /// prefixes; the streams only the prefixes list are prefetched after them.
        if (deserialize_binary_bulk_state_map.empty())
            prefetch_columns();
        deserializePrefixForAllColumnsWithPrefetch(num_columns, from_mark, priority);
    }

    prefetch_columns();
}

size_t MergeTreeReaderWide::readRows(
    size_t from_mark, size_t current_range_last_mark, bool continue_reading, size_t max_rows_to_read,
    MutableColumns & res_columns, Columns & shared_columns)
{
    size_t read_rows = 0;
    if (prefetched_from_mark != -1 && static_cast<size_t>(prefetched_from_mark) != from_mark)
    {
        streams.clearPrefetched();
        prefetched_from_mark = -1;
    }

    try
    {
        size_t num_columns = res_columns.size();
        checkNumberOfColumns(num_columns);
        if (shared_columns.size() != num_columns)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected {} shared columns, got {}", num_columns, shared_columns.size());

        if (num_columns == 0)
            return max_rows_to_read;

        if (!columns_cache_reads_possible && !columns_cache_writes_possible)
        {
            /// Read from disk: every column that is in the part, continuing or seeking as asked.
            read_rows = readSegmentFromDisk(from_mark, max_rows_to_read, res_columns, shared_columns,
                [&](size_t) -> std::optional<bool> { return continue_reading; });

            if (caller_drops_unneeded_rows && hasStringRangeFilters())
            {
                rows_of_last_read = read_rows;
                rows_read_since_needed_rows_taken += read_rows;
            }
        }
        else
        {
            /// The rows of one contiguous mark range come out of several calls: one per output
            /// block, plus the calls that skip rows within the range. A call with
            /// `continue_reading == false` begins a new range, or re-enters the current one at
            /// another position after rows were skipped, and in both cases the range read so far
            /// is over: a granule whose copy has not reached its end is dropped.
            ///
            /// Cache lookups are bounded by the contiguous mark range being read, not by the last
            /// mark of the whole task: the granules between the ranges of a multi-range task are
            /// not read. Fall back to the task's last mark when the caller did not provide the
            /// range end.
            if (!continue_reading)
                startColumnsCacheRange(from_mark, current_range_last_mark ? current_range_last_mark : last_mark_to_read, num_columns);

            read_rows = readRowsWithColumnsCache(max_rows_to_read, res_columns, shared_columns);
        }

        /// NOTE: positions for all streams must be kept in sync.
        /// In particular, even if for some streams there are no rows to be read,
        /// you must ensure that no seeks are skipped and at this point they all point to to_mark.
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

    return read_rows;
}

size_t MergeTreeReaderWide::readSegmentFromDisk(
    size_t from_mark,
    size_t max_rows_to_read,
    MutableColumns & res_columns,
    Columns & shared_columns,
    const ColumnReadSelector & selector,
    std::vector<size_t> * sizes_before_reading)
{
    const size_t num_columns = res_columns.size();
    if (sizes_before_reading)
        sizes_before_reading->assign(num_columns, 0);

    /// The streams prefetched by `prefetchBeginOfRange` stand at the first mark of the first
    /// range. A read that starts elsewhere - the granules before it were served from the cache -
    /// has to seek, so those streams do not count as prefetched for it.
    if (prefetched_from_mark != -1 && static_cast<size_t>(prefetched_from_mark) != from_mark)
    {
        streams.clearPrefetched();
        prefetched_from_mark = -1;
    }

    prefetchForColumns(Priority{}, num_columns, from_mark, /*deserialize_prefixes=*/ true, selector);
    deserializePrefixForAllColumns(num_columns, from_mark);

    size_t read_rows = 0;
    for (size_t pos = 0; pos < num_columns; ++pos)
    {
        /// Column was dropped by a pending mutation or invalidated.
        /// Don't read stale data; let defaults be used.
        if (isColumnSkipped(pos))
        {
            res_columns[pos] = nullptr;
            continue;
        }

        const auto continue_reading = selector(pos);
        if (!continue_reading)
            continue;

        const auto & column_to_read = columns_to_read[pos];

        /// The column may already be present (we append the values to the end) or empty; either way it is
        /// uniquely owned here, so we read into it directly without cloning.
        auto & column = takeColumnForAppending(res_columns, shared_columns, pos);
        if (!column)
            column = column_to_read.type->createColumn(*serializations[pos]);

        size_t column_size_before_reading = column->size();
        if (sizes_before_reading)
            (*sizes_before_reading)[pos] = column_size_before_reading;

        try
        {
            const auto substreams_cache_name = getNameOfSubstreamsCache(column_to_read);
            auto & cache = caches[substreams_cache_name];
            auto & deserialize_states_cache = deserialize_states_caches[substreams_cache_name];

            readData(
                pos,
                column,
                from_mark,
                *continue_reading,
                max_rows_to_read,
                cache,
                deserialize_states_cache);

            /// For elements of Nested, column_size_before_reading may be greater than column size
            ///  if offsets are not empty and were already read, but elements are empty.
            if (!column->empty())
                read_rows = std::max(read_rows, column->size() - column_size_before_reading);
        }
        catch (Exception & e)
        {
            /// Better diagnostics.
            e.addMessage("(while reading column " + column_to_read.name + ")");
            throw;
        }

        if (column->empty() && max_rows_to_read > 0)
            res_columns[pos] = nullptr;
    }

    streams.clearPrefetched();
    caches.clear();

    return read_rows;
}

bool MergeTreeReaderWide::isColumnFilledAfterReading(size_t pos) const
{
    return column_kinds[pos].absent_from_part || column_kinds[pos].read_only_from_part;
}

bool MergeTreeReaderWide::isColumnReadOnlyFromPart(size_t pos) const
{
    return column_kinds[pos].read_only_from_part;
}

bool MergeTreeReaderWide::hasColumnsReadOnlyFromPart() const
{
    return has_columns_read_only_from_part;
}

bool MergeTreeReaderWide::isColumnAbsentFromPart(size_t pos) const
{
    return column_kinds[pos].absent_from_part;
}

bool MergeTreeReaderWide::isColumnSkipped(size_t pos) const
{
    return column_kinds[pos].skipped;
}

void MergeTreeReaderWide::lookupColumnsCache(
    size_t first_mark, size_t end_mark, size_t num_columns,
    std::vector<std::vector<ColumnsCache::MappedPtr>> & entries, std::vector<UInt32> & cached_columns)
{
    const size_t num_granules = end_mark - first_mark;
    const size_t first_stripe = stripes.stripeOf(first_mark);
    const size_t end_stripe = num_granules ? stripes.stripeOf(end_mark - 1) + 1 : first_stripe;
    entries.assign(num_columns, {});

    cached_columns.assign(num_granules, 0);

    for (size_t pos = 0; pos < num_columns; ++pos)
    {
        /// Columns dropped by pending mutations, invalidated system columns, and columns that
        /// `fillMissingColumns` synthesizes after the read don't need cache entries: the write
        /// path never produces one for them, so requiring one would make every read of a table
        /// with such a column miss forever. A partially read column is still read from the part
        /// while the rest of the granule is served.
        if (!column_kinds[pos].regular)
            continue;

        entries[pos] = columns_cache->getMany(column_identities[pos], first_stripe, end_stripe);
        countCachedGranules(entries[pos], first_mark, first_mark, end_mark, cached_columns);
    }
}

void MergeTreeReaderWide::countCachedGranules(
    std::span<const ColumnsCache::MappedPtr> entries, size_t counts_first_mark, size_t begin, size_t end, std::vector<UInt32> & cached_columns)
{
    /// Entry by entry rather than granule by granule: a stripe can hold hundreds of granules.
    for (const auto & entry : entries)
    {
        if (!entry)
            continue;
        for (size_t mark = std::max(entry->first_mark, begin); mark < std::min(entry->end_mark, end); ++mark)
            ++cached_columns[mark - counts_first_mark];
    }
}

ColumnsCacheFillClaims MergeTreeReaderWide::claimColumnsCacheFills(
    size_t first_mark, size_t end_mark, size_t complete_first_mark, size_t complete_end_mark)
{
    const size_t marks_in_part = data_part_info_for_read->getIndexGranularity().getMarksCountWithoutFinal();
    const size_t first_stripe = stripes.stripeOf(first_mark);
    const size_t end_stripe = stripes.stripeOf(end_mark - 1) + 1;

    /// `needed`: the keys of the columns that miss granules of the block. `to_claim`: those in stripes the
    /// block reads whole and will write, because only such a write is done by the end of the block.
    std::vector<ColumnsCache::Key> needed;
    std::vector<ColumnsCache::Key> to_claim;
    auto collect = [&]
    {
        needed.clear();
        to_claim.clear();
        for (size_t stripe = first_stripe; stripe < end_stripe; ++stripe)
        {
            const size_t stripe_end_mark = stripes.endMark(stripe, marks_in_part);
            const size_t begin = std::max(first_mark, stripes.firstMark(stripe));
            const size_t end = std::min(end_mark, stripe_end_mark);
            if (allGranulesServed(granule_cached_columns, begin - range_first_mark, end - range_first_mark))
                continue;

            const bool claim = complete_first_mark <= stripes.firstMark(stripe) && stripe_end_mark <= complete_end_mark
                && willWriteColumnsCacheStripe(stripe);

            for (size_t pos = 0; pos < column_kinds.size(); ++pos)
            {
                if (!column_kinds[pos].regular)
                    continue;
                bool missing = false;
                for (size_t mark = begin; mark < end && !missing; ++mark)
                    missing = !isGranuleColumnCached(pos, mark);
                if (!missing)
                    continue;
                needed.push_back(ColumnsCache::Key{column_identities[pos], stripe});
                /// Only a column with no cached granule of the stripe reads the whole stripe from the part.
                if (claim && !cachedEntryFor(pos, stripes.firstMark(stripe)))
                    to_claim.push_back(needed.back());
            }
        }
    };

    collect();
    if (needed.empty())
        return {};

    /// Read before the claim and the lookup, so that a fill released after them shows as a change.
    const UInt64 released_fills = columns_cache->releasedFills();
    const auto stripes_seen = std::span(stripes_released_fills_seen).subspan(first_stripe - range_first_stripe, end_stripe - first_stripe);
    const bool stripes_current = std::ranges::all_of(stripes_seen, [&](UInt64 seen) { return seen == released_fills; });

    /// The common case of a block smaller than a stripe must not pay for a lock and a lookup.
    if (to_claim.empty() && stripes_current && !columns_cache->anyFillsInProgress())
        return {};

    std::vector<ColumnsCacheFillPtr> in_progress;
    auto claims = columns_cache->claimFills(needed, to_claim, in_progress);
    if (in_progress.empty())
    {
        /// A reader trailing another one through a part finds most of its stripes written since its lookup.
        if (!stripes_current)
        {
            refreshColumnsCacheStripes(first_stripe, end_stripe);
            std::ranges::fill(stripes_seen, released_fills);
        }
        if (!claims.empty())
            FailPointInjection::pauseFailPoint(FailPoints::columns_cache_reader_pause_after_claim);
        return claims;
    }

    /// See `ColumnsCache::waitForFills`.
    const auto & index_granularity = data_part_info_for_read->getIndexGranularity();
    size_t values = 0;
    for (const auto & key : needed)
        values += index_granularity.getRowsCountInRange(
            std::max(first_mark, stripes.firstMark(key.stripe)), std::min(end_mark, stripes.endMark(key.stripe, marks_in_part)));
    const double ns_per_value = read_nanoseconds_average > 0 && read_values_average > 0
        ? read_nanoseconds_average / read_values_average
        : columns_cache->readNanosecondsPerValue();
    std::optional<UInt64> max_wait_ns = static_cast<UInt64>(std::min(
        ColumnsCache::MAX_WAIT_TO_READ_RATIO * ns_per_value * static_cast<double>(values),
        static_cast<double>(ColumnsCache::MAX_FILL_WAIT_NANOSECONDS)));
    fiu_do_on(FailPoints::columns_cache_reader_unbounded_fill_wait, { max_wait_ns.reset(); });

    /// Nothing is claimed yet: a reader never waits while it holds claims.
    ColumnsCache::waitForFills(in_progress, max_wait_ns);
    std::ranges::fill(stripes_seen, columns_cache->releasedFills());
    refreshColumnsCacheStripes(first_stripe, end_stripe);
    collect();

    /// What is still missing is read without waiting again, so that no reader queues up behind fills that
    /// keep failing.
    auto remaining_claims = columns_cache->claimFills({}, to_claim, in_progress);
    if (!remaining_claims.empty())
        FailPointInjection::pauseFailPoint(FailPoints::columns_cache_reader_pause_after_claim);
    return remaining_claims;
}

void MergeTreeReaderWide::refreshColumnsCacheStripes(size_t first_stripe, size_t end_stripe)
{
    /// Every regular column, not only those the block misses: a later block of the stripe must not use a stale entry.
    std::vector<ColumnsCache::Key> keys;
    std::vector<size_t> positions;
    for (size_t pos = 0; pos < column_kinds.size(); ++pos)
    {
        if (!column_kinds[pos].regular)
            continue;
        for (size_t stripe = first_stripe; stripe < end_stripe; ++stripe)
        {
            keys.push_back(ColumnsCache::Key{column_identities[pos], stripe});
            positions.push_back(pos);
        }
    }

    auto entries = columns_cache->getMany(keys);
    for (size_t i = 0; i < entries.size(); ++i)
    {
        /// The old entry stays valid even if it was evicted since, so keep it unless the new one covers it.
        auto & slot = cached_entries[positions[i]][keys[i].stripe - range_first_stripe];
        if (entries[i] && (!slot || entries[i]->coversMarks(slot->first_mark, slot->end_mark)))
            slot = std::move(entries[i]);
    }

    const size_t begin = std::max(range_first_mark, stripes.firstMark(first_stripe));
    const size_t end = std::min(range_end_mark, stripes.firstMark(end_stripe));
    std::fill(granule_cached_columns.begin() + (begin - range_first_mark), granule_cached_columns.begin() + (end - range_first_mark), 0);
    for (size_t pos = 0; pos < column_kinds.size(); ++pos)
    {
        if (column_kinds[pos].regular)
            countCachedGranules(
                std::span(cached_entries[pos]).subspan(first_stripe - range_first_stripe, end_stripe - first_stripe),
                range_first_mark, begin, end, granule_cached_columns);
    }
}

bool MergeTreeReaderWide::willWriteColumnsCacheStripe(size_t stripe)
{
    return columns_cache_writes_possible && canWriteToColumnsCache() && admitStripeToColumnsCache(stripe);
}

bool MergeTreeReaderWide::allGranulesServed(const std::vector<UInt32> & cached_columns, size_t begin, size_t end) const
{
    /// Nothing is served if there is nothing to serve: without a regular column the read produces
    /// no cached rows, and the granules have to be read from the part for whatever they contain.
    return num_regular_columns && begin < end
        && std::all_of(cached_columns.begin() + begin, cached_columns.begin() + end, [&](UInt32 cached) { return cached == num_regular_columns; });
}

void MergeTreeReaderWide::startColumnsCacheRange(size_t from_mark, size_t end_mark, size_t num_columns)
{
    end_mark = std::max(from_mark, std::min(end_mark, data_part_info_for_read->getIndexGranularity().getMarksCount()));

    /// The entries looked up for the current range cover [from_mark, end_mark) already: the reader
    /// re-enters the range at a later position after `PREWHERE` filtered rows out. They stay valid
    /// - the part does not change - so they are kept. Looking the rest of the range up again at
    /// every re-entry would cost a lookup of every remaining stripe and granule per gap, which is
    /// quadratic in the length of the range for the whole-part ranges of in-order reads.
    const bool reentry = end_mark == range_end_mark && range_first_mark <= from_mark && from_mark < range_end_mark;

    /// Lets a test invalidate the cache between two ranges of one reader.
    if (columns_cache_range_started && !reentry)
        FailPointInjection::pauseFailPoint(FailPoints::columns_cache_reader_pause_before_later_range);
    columns_cache_range_started = true;

    /// The rows read so far are over. The granules that were read to their end but not written
    /// yet - the range ended or rows were skipped inside a stripe - are written now.
    finishAccumulatedGranules();
    flushPendingColumnsCacheWrites();

    cursor_mark = from_mark;
    cursor_offset = 0;
    disk_positioned.assign(num_columns, false);
    partial_columns_started = false;

    if (reentry)
        return;

    range_first_mark = from_mark;
    range_end_mark = end_mark;
    range_first_stripe = stripes.stripeOf(from_mark);

    cached_entries.clear();
    granule_cached_columns.clear();
    stripes_released_fills_seen.clear();

    if (columns_cache_reads_possible)
    {
        const UInt64 released_fills = columns_cache->releasedFills();
        lookupColumnsCache(range_first_mark, range_end_mark, num_columns, cached_entries, granule_cached_columns);
        const size_t range_end_stripe = range_end_mark > range_first_mark ? stripes.stripeOf(range_end_mark - 1) + 1 : range_first_stripe;
        stripes_released_fills_seen.assign(range_end_stripe - range_first_stripe, released_fills);
        LOG_TEST(log, "Range of marks [{}, {}) of part {}: {} of {} granules are in the columns cache",
            range_first_mark, range_end_mark, columns_cache_part_name,
            num_regular_columns ? std::count(granule_cached_columns.begin(), granule_cached_columns.end(), num_regular_columns) : 0,
            granule_cached_columns.size());
    }
}

bool MergeTreeReaderWide::canServeFirstRangeFromCache()
{
    if (!columns_cache_reads_possible || all_mark_ranges.getNumberOfMarks() == 0)
        return false;

    /// A hit is not the same as a read without IO. The lookup ignores the columns that are read
    /// only from the part, because the write path never produces an entry for one, so a range
    /// whose serve path still reads those columns from the part - and deserializes the prefix of
    /// every column on the way - would be left exactly as the repeated read that still goes to
    /// object storage without read-ahead. So the prefetch is skipped only when no stream of the
    /// range will be touched at all.
    if (hasColumnsReadOnlyFromPart())
        return false;

    /// Only the first mark range matters: that is the only one this prefetch covers. Entries
    /// never span the gaps between the ranges of a task, so `readRows` decides range by range,
    /// and the ranges after the first one are prefetched by `readRows` itself when it reads them
    /// from disk.
    const auto & mark_range = all_mark_ranges.front();
    const size_t end_mark = std::min(mark_range.end, data_part_info_for_read->getIndexGranularity().getMarksCount());

    std::vector<std::vector<ColumnsCache::MappedPtr>> entries;
    std::vector<UInt32> cached_columns;
    lookupColumnsCache(mark_range.begin, end_mark, columns_to_read.size(), entries, cached_columns);

    return allGranulesServed(cached_columns, 0, cached_columns.size());
}

/// The cache can still reject a stripe read whole for it (too large for a shard, budget used up, invalidated), leaving
/// a block larger than `preferred_block_size_bytes`, which with values of several KB can exceed `max_memory_usage`.
/// Accepted: one block per reader, and only for such values.
bool MergeTreeReaderWide::canReadWholeColumnsCacheStripe(size_t mark)
{
    if (hasColumnsReadOnlyFromPart())
        return false;

    const size_t stripe = stripes.stripeOf(mark);
    if (isColumnsCacheStripeServed(stripe))
        return true;

    /// A stripe the cache would not admit is read as asked: a whole one would only be a larger block.
    return willWriteColumnsCacheStripe(stripe);
}

bool MergeTreeReaderWide::isColumnsCacheStripeServed(size_t stripe)
{
    if (!columns_cache_reads_possible)
        return false;

    const size_t first_mark = stripes.firstMark(stripe);
    const size_t end_mark = stripes.endMark(stripe, data_part_info_for_read->getIndexGranularity().getMarksCountWithoutFinal());

    /// The stripe is in the range being read: its lookup is done. Otherwise it is the beginning of
    /// the next range, which is not looked up yet.
    if (range_first_mark <= first_mark && end_mark <= range_end_mark && granule_cached_columns.size() == range_end_mark - range_first_mark)
        return allGranulesServed(granule_cached_columns, first_mark - range_first_mark, end_mark - range_first_mark);

    std::vector<std::vector<ColumnsCache::MappedPtr>> entries;
    std::vector<UInt32> cached_columns;
    lookupColumnsCache(first_mark, end_mark, columns_to_read.size(), entries, cached_columns);
    return allGranulesServed(cached_columns, 0, cached_columns.size());
}

const ColumnsCache::MappedPtr & MergeTreeReaderWide::cachedEntryFor(size_t pos, size_t mark) const
{
    static const ColumnsCache::MappedPtr no_entry;
    if (pos >= cached_entries.size())
        return no_entry;
    const size_t index = stripes.stripeOf(mark) - range_first_stripe;
    if (index >= cached_entries[pos].size())
        return no_entry;
    return cached_entries[pos][index];
}

bool MergeTreeReaderWide::isGranuleColumnCached(size_t pos, size_t mark) const
{
    const auto & entry = cachedEntryFor(pos, mark);
    return entry && entry->coversMarks(mark, mark + 1);
}

size_t MergeTreeReaderWide::readRowsWithColumnsCache(size_t max_rows_to_read, MutableColumns & res_columns, Columns & shared_columns)
{
    const auto & index_granularity = data_part_info_for_read->getIndexGranularity();
    const size_t num_columns = res_columns.size();

    /// The block: the pieces of the granules that hold the next `max_rows_to_read` rows of the range.
    struct Segment
    {
        size_t mark;
        size_t offset;
        size_t rows;
        size_t granule_rows;
    };
    std::vector<Segment> segments;
    {
        size_t mark = cursor_mark;
        size_t offset = cursor_offset;
        size_t left = max_rows_to_read;
        while (left > 0 && mark < range_end_mark)
        {
            const size_t granule_rows = index_granularity.getMarkRows(mark);
            if (offset >= granule_rows)
            {
                ++mark;
                offset = 0;
                continue;
            }
            const size_t rows = std::min(left, granule_rows - offset);
            segments.push_back({mark, offset, rows, granule_rows});
            left -= rows;
            offset += rows;
        }
    }

    if (segments.empty())
    {
        finishAccumulatedGranules();
        flushPendingColumnsCacheWrites();
        return 0;
    }

    size_t block_rows = 0;
    for (const auto & segment : segments)
        block_rows += segment.rows;

    /// Released at the end of this call, after the write, so that the waiters find the stripes in the cache.
    const bool fill_waits_possible = columns_cache_reads_possible && settings.columns_cache_wait_for_concurrent_fills;
    const auto & first = segments.front();
    const auto & last = segments.back();
    const auto fill_claims = fill_waits_possible
        ? claimColumnsCacheFills(first.mark, last.mark + 1, first.offset == 0 ? first.mark : first.mark + 1,
            last.offset + last.rows == last.granule_rows ? last.mark + 1 : last.mark)
        : ColumnsCacheFillClaims{};

    /// The regular columns, granule by granule: a column whose entry for the granule is in the
    /// cache is served from it, the others are read from the part. Consecutive granules that read
    /// the same columns from the part are read in one call, so a range that is not cached at all
    /// is read exactly as it is without the cache, and the granules served from one entry are
    /// copied out of it in one piece.
    ///
    /// The columns that are read only from the part are read in the same calls, so that a
    /// partially read `Nested` member shares the call - and the offsets stream, read once per call
    /// for the group - with the members of its group that are read from the part; it has no entry
    /// but is not a no-op to read, because `fillMissingColumns` sizes every re-added member of the
    /// group from its offsets. A column that is not cacheable is read the same way: in one call
    /// per block unless the block mixes served and read granules.
    ///
    /// The lookup of the range tells how many regular columns of a granule are cached: when all or
    /// none of them are, the columns need not be checked one by one.
    enum class GranuleCached : UInt8 { None, All, Some };
    auto granule_cached = [&](size_t mark)
    {
        const size_t cached = granule_cached_columns.empty() ? 0 : granule_cached_columns[mark - range_first_mark];
        if (cached == 0)
            return GranuleCached::None;
        return cached == num_regular_columns ? GranuleCached::All : GranuleCached::Some;
    };
    auto columns_from_disk = [&](size_t mark, GranuleCached cached, std::vector<bool> & from_disk)
    {
        from_disk.assign(num_columns, false);
        if (cached == GranuleCached::All)
            return;
        for (size_t pos = 0; pos < num_columns; ++pos)
            from_disk[pos] = column_kinds[pos].regular && (cached == GranuleCached::None || !isGranuleColumnCached(pos, mark));
    };

    std::vector<size_t> sizes_before_reading;
    std::vector<bool> from_disk;
    std::vector<bool> next_from_disk;
    size_t read_rows = 0;
    size_t hits = 0;
    size_t misses = 0;
    size_t run_begin = 0;
    while (run_begin < segments.size())
    {
        const auto run_cached = granule_cached(segments[run_begin].mark);
        columns_from_disk(segments[run_begin].mark, run_cached, from_disk);
        size_t run_end = run_begin + 1;
        while (run_end < segments.size())
        {
            const auto cached = granule_cached(segments[run_end].mark);
            if (cached != run_cached)
                break;
            if (cached == GranuleCached::Some)
            {
                columns_from_disk(segments[run_end].mark, cached, next_from_disk);
                if (next_from_disk != from_disk)
                    break;
            }
            ++run_end;
        }

        size_t run_rows = 0;
        for (size_t i = run_begin; i < run_end; ++i)
            run_rows += segments[i].rows;

        size_t disk_columns = 0;
        size_t served_columns = 0;
        for (size_t pos = 0; pos < num_columns; ++pos)
        {
            if (!column_kinds[pos].regular)
                continue;
            if (from_disk[pos])
                ++disk_columns;
            else
                ++served_columns;
        }

        if (served_columns)
        {
            /// The segments of one stripe are served from the same entries: one copy per stripe.
            size_t i = run_begin;
            while (i < run_end)
            {
                const size_t stripe = stripes.stripeOf(segments[i].mark);
                const size_t row_begin = index_granularity.getMarkStartingRow(segments[i].mark) + segments[i].offset;
                size_t rows = 0;
                size_t j = i;
                while (j < run_end && stripes.stripeOf(segments[j].mark) == stripe)
                {
                    rows += segments[j].rows;
                    ++j;
                }
                serveRowsFromColumnsCache(segments[i].mark, row_begin, rows, res_columns, shared_columns);
                i = j;
            }
        }

        size_t rows = run_rows;
        if (disk_columns || has_columns_read_only_from_part)
        {
            const bool continue_reading_from_part_only = partial_columns_started;
            Stopwatch read_watch;
            const size_t rows_from_disk = readSegmentFromDisk(segments[run_begin].mark, run_rows, res_columns, shared_columns,
                [&](size_t pos) -> std::optional<bool>
                {
                    if (isColumnAbsentFromPart(pos))
                        return std::nullopt;
                    if (isColumnReadOnlyFromPart(pos))
                        return continue_reading_from_part_only;
                    if (!from_disk[pos])
                        return std::nullopt;
                    return static_cast<bool>(disk_positioned[pos]);
                },
                &sizes_before_reading);
            partial_columns_started = true;

            /// For the bound on waits for fills, see `claimColumnsCacheFills`.
            if (fill_waits_possible && disk_columns && rows_from_disk)
            {
                const auto nanoseconds = static_cast<double>(read_watch.elapsedNanoseconds());
                const auto values_read = static_cast<double>(rows_from_disk * disk_columns);
                read_nanoseconds_average = updateRunningAverage(read_nanoseconds_average, nanoseconds, 4);
                read_values_average = updateRunningAverage(read_values_average, values_read, 4);
                columns_cache->recordRead(nanoseconds, values_read);
            }

            /// The rows of the run are what the columns served from the cache hold, or, without
            /// any, what the read from the part produced - which can be less than asked for at the
            /// end of the part, and nothing at all for a column whose data file is empty (a variant
            /// of a `Dynamic` column without values in the part), just as without the cache: the
            /// range reader then counts the rows from its marks.
            if (served_columns == 0)
                rows = rows_from_disk;

            /// The granules of the run read from the part are written to the cache: as they are
            /// when the run is a whole stripe, otherwise copied granule by granule.
            const bool written_as_is = disk_columns && columns_cache_writes_possible && rows == run_rows
                && segments[run_begin].offset == 0 && segments[run_end - 1].offset + segments[run_end - 1].rows == segments[run_end - 1].granule_rows
                && writeStripeToColumnsCache(segments[run_begin].mark, segments[run_end - 1].mark + 1, rows, from_disk, sizes_before_reading, res_columns, shared_columns);

            size_t row_in_run = 0;
            for (size_t i = run_begin; disk_columns && i < run_end && row_in_run + segments[i].rows <= rows; ++i)
            {
                const auto & segment = segments[i];
                if (columns_cache_writes_possible && !written_as_is)
                    accumulateRowsForColumnsCache(segment.mark, segment.offset, segment.rows, segment.granule_rows, row_in_run,
                        rows - row_in_run, from_disk, sizes_before_reading, res_columns);
                if (columns_cache_reads_possible && segment.offset + segment.rows == segment.granule_rows)
                    misses += disk_columns;
                row_in_run += segment.rows;
            }
        }

        for (size_t pos = 0; pos < num_columns; ++pos)
        {
            if (!column_kinds[pos].regular)
                continue;
            /// The streams of a served column stay where they were; the others are at the cursor.
            disk_positioned[pos] = from_disk[pos];
        }

        if (served_columns)
        {
            for (size_t i = run_begin; i < run_end; ++i)
                if (segments[i].offset + segments[i].rows == segments[i].granule_rows)
                    hits += served_columns;
        }

        read_rows += rows;

        /// Fewer rows than asked for: the data of the part ended.
        if (rows < run_rows)
            break;

        run_begin = run_end;
    }

    if (hits)
        ProfileEvents::increment(ProfileEvents::ColumnsCacheHits, hits);
    if (misses)
        ProfileEvents::increment(ProfileEvents::ColumnsCacheMisses, misses);

    /// Move the cursor over the rows that were produced.
    for (size_t left = std::min(read_rows, block_rows); left > 0;)
    {
        const size_t granule_rows = index_granularity.getMarkRows(cursor_mark);
        if (cursor_offset >= granule_rows)
        {
            ++cursor_mark;
            cursor_offset = 0;
            continue;
        }
        const size_t rows = std::min(left, granule_rows - cursor_offset);
        cursor_offset += rows;
        left -= rows;
    }
    if (cursor_mark < range_end_mark && cursor_offset >= index_granularity.getMarkRows(cursor_mark))
    {
        ++cursor_mark;
        cursor_offset = 0;
    }

    /// The range is read to its end: the granules accumulated for a stripe the range ends in are
    /// written now, as far as they go.
    if (cursor_mark >= range_end_mark)
        finishAccumulatedGranules();

    flushPendingColumnsCacheWrites();
    return read_rows;
}

void MergeTreeReaderWide::serveRowsFromColumnsCache(size_t first_mark, size_t row_begin, size_t rows, MutableColumns & res_columns, Columns & shared_columns)
{
    const size_t num_columns = res_columns.size();
    for (size_t pos = 0; pos < num_columns; ++pos)
    {
        /// Column was dropped by a pending mutation or invalidated - don't serve stale data from
        /// the cache - or not a single one of its streams is in the part, so it has no entry to
        /// serve. Leaving it null is what the disk path does with both (see the `column->empty()`
        /// case of the read loop), and `fillMissingColumns` runs after every read, whether its
        /// rows came from the cache or from disk.
        if (isColumnSkipped(pos) || isColumnAbsentFromPart(pos))
        {
            res_columns[pos] = nullptr;
            continue;
        }

        /// Read from the part by the caller, see `readRowsWithColumnsCache`.
        if (isColumnReadOnlyFromPart(pos) || !isGranuleColumnCached(pos, first_mark))
            continue;

        serveRowsFromColumnsCacheEntry(*cachedEntryFor(pos, first_mark), pos, row_begin, rows, res_columns, shared_columns);
    }
}

void MergeTreeReaderWide::resetAccumulation()
{
    accumulating = false;
    accumulated_columns.clear();
}

bool MergeTreeReaderWide::writeStripeToColumnsCache(
    size_t first_mark,
    size_t end_mark,
    size_t rows,
    const std::vector<bool> & from_disk,
    const std::vector<size_t> & sizes_before_reading,
    MutableColumns & res_columns,
    Columns & shared_columns)
{
    const size_t stripe = stripes.stripeOf(first_mark);
    const size_t stripe_end = stripes.endMark(stripe, data_part_info_for_read->getIndexGranularity().getMarksCountWithoutFinal());
    if (first_mark != stripes.firstMark(stripe) || (end_mark != stripe_end && end_mark != range_end_mark) || end_mark > stripe_end)
        return false;

    for (size_t pos = 0; pos < res_columns.size(); ++pos)
    {
        if (!from_disk[pos])
            continue;
        const auto & column = res_columns[pos];
        if (!column || sizes_before_reading[pos] != 0 || column->size() != rows)
            return false;
    }

    finishAccumulatedGranules();
    if (!canWriteToColumnsCache() || !admitStripeToColumnsCache(stripe))
        return true;

    for (size_t pos = 0; pos < res_columns.size(); ++pos)
    {
        if (!from_disk[pos])
            continue;
        /// See `finishAccumulatedGranules`. The column is still uniquely owned here.
        res_columns[pos]->shrinkToFit();
        ColumnPtr column = std::move(res_columns[pos]);
        shared_columns[pos] = column;
        addPendingColumnsCacheEntry(pos, first_mark, end_mark, std::move(column));
    }
    return true;
}

void MergeTreeReaderWide::accumulateRowsForColumnsCache(
    size_t mark,
    size_t offset,
    size_t rows,
    size_t granule_rows,
    size_t row_in_run,
    size_t rows_left_in_run,
    const std::vector<bool> & from_disk,
    const std::vector<size_t> & sizes_before_reading,
    const MutableColumns & res_columns)
{
    /// The rows of the segment that column `pos` holds after the read, or nullptr.
    auto rows_of = [&](size_t pos) -> const IColumn *
    {
        if (!from_disk[pos] || !res_columns[pos])
            return nullptr;
        const auto & column = *res_columns[pos];
        if (column.size() < sizes_before_reading[pos] + row_in_run + rows)
            return nullptr;
        return &column;
    };

    /// The segment continues the accumulated run when it is the next rows of the same stripe,
    /// read from the part for the same columns. Anything else ends the run: the granules of it
    /// read to their end become an entry, and a new run begins with this segment if it begins
    /// at the first row of its granule.
    const bool continues = accumulating
        && stripes.stripeOf(mark) == accumulated_stripe
        && mark == accumulated_next_mark
        && offset == accumulated_offset
        && from_disk == accumulated_from_disk;

    if (!continues)
    {
        finishAccumulatedGranules();

        if (offset != 0 || !canWriteToColumnsCache() || !admitStripeToColumnsCache(stripes.stripeOf(mark)))
            return;

        accumulating = true;
        accumulated_stripe = stripes.stripeOf(mark);
        accumulated_first_mark = mark;
        accumulated_next_mark = mark;
        accumulated_offset = 0;
        accumulated_from_disk = from_disk;
        accumulated_columns.clear();
        accumulated_columns.resize(res_columns.size());
    }

    for (size_t pos = 0; pos < res_columns.size(); ++pos)
    {
        const auto * column = rows_of(pos);
        if (!column)
            continue;

        auto & accumulated = accumulated_columns[pos];
        if (!accumulated)
        {
            accumulated = column->cloneEmpty();
            /// The copy must own its data: otherwise `insertRangeFrom` lets a `ColumnAggregateFunction`
            /// (also nested in a `Tuple`, `Array`, ...) share the states of the column being read by
            /// keeping a reference to it, which keeps the whole column alive in the cache and makes it
            /// shared while the following granules are read into it.
            accumulated->ensureOwnership();
            /// The rows this read is going to append to the copy - the rest of the run, up to the
            /// end of the stripe - not the whole stripe: after `PREWHERE` filtered granules out, a
            /// run is often a single granule, and reserving a stripe for each of them would
            /// allocate and free a large block per granule. A run that goes on in the next block
            /// grows as usual and is shrunk before it is admitted.
            const auto & index_granularity = data_part_info_for_read->getIndexGranularity();
            accumulated->reserve(std::min(rows_left_in_run, index_granularity.getRowsCountInRange(
                mark, stripes.endMark(accumulated_stripe, index_granularity.getMarksCountWithoutFinal())) - offset));
        }
        accumulated->insertRangeFrom(*column, sizes_before_reading[pos] + row_in_run, rows);
    }

    accumulated_offset += rows;
    if (accumulated_offset >= granule_rows)
    {
        ++accumulated_next_mark;
        accumulated_offset = 0;
    }

    /// The stripe is read to its end.
    if (accumulated_next_mark >= stripes.endMark(accumulated_stripe, data_part_info_for_read->getIndexGranularity().getMarksCountWithoutFinal()))
        finishAccumulatedGranules();
}

void MergeTreeReaderWide::finishAccumulatedGranules()
{
    if (!accumulating)
        return;

    /// Only the granules read to their end become an entry; the rows of a granule the block
    /// ended in are dropped.
    if (accumulated_next_mark > accumulated_first_mark)
    {
        const auto & index_granularity = data_part_info_for_read->getIndexGranularity();
        const size_t complete_rows = index_granularity.getMarkStartingRow(accumulated_next_mark) - index_granularity.getMarkStartingRow(accumulated_first_mark);

        for (size_t pos = 0; pos < accumulated_columns.size(); ++pos)
        {
            auto & column = accumulated_columns[pos];
            if (!column || column->empty())
                continue;
            if (column->size() > complete_rows)
                column->popBack(column->size() - complete_rows);
            if (column->size() == complete_rows)
            {
                /// Give back the capacity the copy holds beyond its rows. `PODArray` rounds an
                /// allocation up to a power of two elements, and the copy grew as its rows came,
                /// so without this an entry would occupy - and, since the cache is bounded by the
                /// memory an entry retains, be charged for - up to twice the memory of its rows.
                column->shrinkToFit();
                addPendingColumnsCacheEntry(pos, accumulated_first_mark, accumulated_next_mark, std::move(column));
            }
        }
    }

    resetAccumulation();
}

const MergeTreeReaderWide::ResolvedSubstreams * MergeTreeReaderWide::findResolvedSubstreams(const String & column_name) const
{
    const auto it = resolved_substreams_by_column.find(column_name);
    return it == resolved_substreams_by_column.end() ? nullptr : &it->second;
}

MergeTreeReaderWide::ResolvedSubstreams * MergeTreeReaderWide::findResolvedSubstreams(const String & column_name)
{
    const auto it = resolved_substreams_by_column.find(column_name);
    return it == resolved_substreams_by_column.end() ? nullptr : &it->second;
}

const MergeTreeReaderWide::ResolvedSubstream & MergeTreeReaderWide::resolveSubstream(
    const ResolvedSubstreams * substreams,
    const NameAndTypePair & name_and_type,
    const ISerialization::SubstreamPath & substream_path,
    ResolvedSubstream & computed) const
{
    auto cache_key = ISerialization::getSubstreamsCacheKeyForStream(substream_path);
    if (substreams)
    {
        const auto it = substreams->find(cache_key);
        if (it != substreams->end())
            return it->second;
    }

    /// The hint slot stays empty: taking it inserts into `avg_value_size_hints`, and the prefix callbacks
    /// resolve on the prefixes thread pool. The hint callbacks take it themselves, see `avgValueSizeHintSlot`.
    computed.stream_name = getStreamName(name_and_type, substream_path);
    computed.cache_key = std::move(cache_key);
    return computed;
}

const MergeTreeReaderWide::ResolvedSubstream & MergeTreeReaderWide::resolveAndAddSubstream(
    ResolvedSubstreams & substreams,
    const NameAndTypePair & name_and_type,
    const ISerialization::SubstreamPath & substream_path)
{
    ResolvedSubstream computed;
    const auto & resolved = resolveSubstream(&substreams, name_and_type, substream_path, computed);
    if (&resolved != &computed)
        return resolved;

    computed.avg_value_size_hint = avgValueSizeHintSlot(substream_path, computed);
    auto cache_key = computed.cache_key;
    return substreams.emplace(std::move(cache_key), std::move(computed)).first->second;
}

double * MergeTreeReaderWide::avgValueSizeHintSlot(const ISerialization::SubstreamPath & substream_path, const ResolvedSubstream & resolved)
{
    if (resolved.avg_value_size_hint || !resolved.stream_name)
        return resolved.avg_value_size_hint;

    /// Only the thread of `readData` gets here: `operator[]` inserts, and the map isn't synchronized.
    return &avg_value_size_hints[getStreamKey(substream_path, *resolved.stream_name)];
}

void MergeTreeReaderWide::addStreams(
    const NameAndTypePair & name_and_type,
    const SerializationPtr & serialization,
    ColumnKind & kind)
{
    bool has_any_stream = false;
    bool has_all_streams = true;
    bool has_derived_stream = false;

    kind.read_only_from_part = isColumnNotCacheable(name_and_type);

    auto & resolved_substreams = resolved_substreams_by_column[name_and_type.name];

    ISerialization::StreamCallback callback = [&] (const ISerialization::SubstreamPath & substream_path)
    {
        /// Don't create streams for ephemeral subcolumns that don't store any real data.
        /// Their rows are derived from the streams of the parent column - the null map of a
        /// sparse `Nullable` from the sparse offsets, for example - which `getStream` opens on
        /// demand while reading, so a column made of them alone is read like any other.
        if (ISerialization::isEphemeralSubcolumn(substream_path, substream_path.size()))
        {
            has_derived_stream = true;
            return;
        }

        auto stream_name = getStreamName(name_and_type, substream_path);

        /// Resolved for the callbacks of `readData` whether the part has the file or not: a missing file is an answer too.
        /// A stream shared by several substreams of the column is enumerated more than once and resolved the same.
        ResolvedSubstream resolved{.stream_name = stream_name, .cache_key = ISerialization::getSubstreamsCacheKeyForStream(substream_path)};
        if (stream_name)
            resolved.avg_value_size_hint = &avg_value_size_hints[getStreamKey(substream_path, *stream_name)];
        resolved_substreams.try_emplace(resolved.cache_key, std::move(resolved));

        /** If data file is missing then we will not try to open it.
          * It is necessary since it allows to add new column to structure of the table without creating new files for old parts.
          */
        if (!stream_name)
        {
            has_all_streams = false;
            return;
        }

        getOrAddStream(substream_path, *stream_name, name_and_type);
        has_any_stream = true;
    };

    ISerialization::EnumerateStreamsSettings enumerate_settings;
    if (isReadWithTypeInPart(name_and_type))
    {
        enumerate_settings.check_stream_exists_callback = [&](const ISerialization::SubstreamPath & substream_path)
        {
            return getStreamName(name_and_type, substream_path).has_value();
        };
    }
    serialization->enumerateStreams(enumerate_settings, callback, ISerialization::SubstreamData(serialization));

    /// The streams only the prefixes list, such as those read through views, are known from the part's listing of the
    /// subcolumn: opening them now starts loading their marks together with the others. The listing is of the subcolumn
    /// read alone; a read that takes another layout (with the whole column, or a sub-object read from the plain layout)
    /// loads the marks of these streams and prefetches them for nothing.
    if (!settings.read_only_column_sample && name_and_type.isSubcolumn())
    {
        if (auto cached_streams = data_part_info_for_read->tryGetCachedSubcolumnStreams(name_and_type.name))
        {
            for (const auto & stream : cached_streams->streams)
            {
                if (!ISerialization::isMetadataStream(stream.substream_path))
                    getOrAddStream(stream.substream_path, stream.name, name_and_type);
            }
        }
    }

    if (has_any_stream && !has_all_streams)
    {
        partially_read_columns.insert(name_and_type.name);
        kind.read_only_from_part = true;
    }

#ifdef DEBUG_OR_SANITIZER_BUILD
    if (has_derived_stream)
        columns_with_derived_streams.insert(name_and_type.name);
#endif

    /// Not a single stream of the column is in the part: it was added by an `ALTER` after the
    /// part was written, and the read produces nothing for it. A partially read column is the
    /// other half of the same situation, so `isColumnFilledAfterReading` can ask about both.
    /// A column made of derived substreams alone - the null map of a sparse `Nullable` - has no
    /// stream of its own and is not absent; a column whose real streams are missing is, whatever
    /// derived substreams its type has besides (the element null maps of a `Variant`).
    if (!has_any_stream && (!has_derived_stream || !has_all_streams))
        kind.absent_from_part = true;
}

std::optional<String> MergeTreeReaderWide::getStreamName(
    const NameAndTypePair & name_and_type, const ISerialization::SubstreamPath & substream_path) const
{
    if (!columns_read_in_place_of_dropped.empty() && columns_read_in_place_of_dropped.contains(name_and_type.name))
    {
        /// The only streams shared by several columns are the array sizes of a `Nested` column, named after it.
        /// They stay while it has a column in the part.
        if (!ISerialization::isPossibleOffsetsOfNested(substream_path))
            return {};

        auto nested_in_part = part_columns.tryGetPhysical(Nested::extractTableName(name_and_type.getNameInStorage()));
        if (!nested_in_part || !isNested(nested_in_part->type))
            return {};
    }

    return IMergeTreeDataPart::getStreamNameForColumn(
        name_and_type, substream_path, DATA_FILE_EXTENSION, data_part_info_for_read->getChecksums(), storage_settings);
}

bool MergeTreeReaderWide::isReadWithTypeInPart(const NameAndTypePair & name_and_type) const
{
    const auto & name_in_part = name_and_type.getNameInStorage();
    auto column_in_part = part_columns.tryGetColumn(GetColumnsOptions::AllPhysical, name_in_part);
    return column_in_part
        && (!name_and_type.isSubcolumn() || hasSubcolumnInPart(name_in_part, *column_in_part->type, name_and_type.getSubcolumnName()));
}

MergeTreeReaderStream & MergeTreeReaderWide::FileStreams::getOrCreate(const String & stream_name, const StreamFactory & factory)
{
    {
        std::lock_guard lock(mutex);
        if (auto it = streams.find(stream_name); it != streams.end())
            return *it->second;
    }

    auto stream = factory();

    std::lock_guard lock(mutex);
    /// Before the stream, so that a stream is never left without its sink.
    CompressedBlockRanges * sink = ranges_part_hash ? getRangesSink(stream_name) : nullptr;
    auto [it, inserted] = streams.try_emplace(stream_name, std::move(stream));
    chassert(inserted);
    if (sink)
        it->second->setRangesReadSink(sink);
    return *it->second;
}

MergeTreeReaderStream * MergeTreeReaderWide::FileStreams::find(const String & stream_name) const
{
    std::lock_guard lock(mutex);
    auto it = streams.find(stream_name);
    return it == streams.end() ? nullptr : it->second.get();
}

void MergeTreeReaderWide::FileStreams::release(const String & stream_name)
{
    std::unique_ptr<MergeTreeReaderStream> stream;
    {
        std::lock_guard lock(mutex);
        if (auto it = streams.find(stream_name); it != streams.end())
        {
            stream = std::move(it->second);
            streams.erase(it);
        }
    }
    /// Dropped outside the mutex: `~MergeTreeMarksLoader` waits for an in-flight marks load.
}

std::vector<MergeTreeReaderStream *> MergeTreeReaderWide::FileStreams::getAll() const
{
    std::vector<MergeTreeReaderStream *> result;
    std::lock_guard lock(mutex);
    result.reserve(streams.size());
    for (const auto & [_, stream] : streams)
        result.push_back(stream.get());
    return result;
}

void MergeTreeReaderWide::FileStreams::forEach(const std::function<void(const String & stream_name, MergeTreeReaderStream & stream)> & callback) const
{
    std::lock_guard lock(mutex);
    for (const auto & [stream_name, stream] : streams)
        callback(stream_name, *stream);
}

void MergeTreeReaderWide::FileStreams::attachRangesSinks(UInt64 part_hash)
{
    std::lock_guard lock(mutex);
    ranges_part_hash = part_hash;
    for (const auto & [stream_name, stream] : streams)
        stream->setRangesReadSink(getRangesSink(stream_name));
}

CompressedBlockRanges * MergeTreeReaderWide::FileStreams::getRangesSink(const String & stream_name)
{
    /// Room for the new sink first: a sink in the map but not in the list would never be registered.
    if (ranges_read_list.size() == ranges_read_list.capacity())
        ranges_read_list.reserve(std::max<size_t>(16, 2 * ranges_read_list.size()));
    auto [it, inserted] = ranges_read.try_emplace(stream_name);
    if (inserted)
    {
        it->second.file = ReadRangesRegistry::getFileKey(*ranges_part_hash, stream_name);
        ranges_read_list.push_back(&it->second);
    }
    return &it->second.ranges;
}

std::span<MergeTreeReaderWide::FileStreams::RangesRead * const> MergeTreeReaderWide::FileStreams::getRangesRead() const
{
    std::lock_guard lock(mutex);
    return ranges_read_list;
}

void MergeTreeReaderWide::setReadRangesRegistry(ReadRangesRegistryPtr registry)
{
    IMergeTreeReader::setReadRangesRegistry(std::move(registry));
    if (read_ranges_registry)
        streams.attachRangesSinks(getReadRangesPartHash());
}

void MergeTreeReaderWide::registerReadRanges()
{
    if (!read_ranges_registry)
        return;

    ProfileEventTimeIncrement<Time::Nanoseconds> watch(ProfileEvents::RuntimeDataflowStatisticsInputNanoseconds);
    /// Out of the mutex of the streams, and at once for all of them. No task runs now, so the ranges do not change.
    read_ranges_registry->registerRanges(streams.getRangesRead());
}

bool MergeTreeReaderWide::FileStreams::isPrefetched(const String & stream_name) const
{
    std::lock_guard lock(mutex);
    return prefetched.contains(stream_name);
}

bool MergeTreeReaderWide::FileStreams::isPositionedByPrefetch(const String & stream_name) const
{
    std::lock_guard lock(mutex);
    const auto it = prefetched.find(stream_name);
    return it != prefetched.end() && it->second;
}

void MergeTreeReaderWide::FileStreams::markPrefetched(const String & stream_name, bool positioned)
{
    std::lock_guard lock(mutex);
    prefetched.emplace(stream_name, positioned);
}

void MergeTreeReaderWide::FileStreams::unmarkPrefetched(const String & stream_name)
{
    std::lock_guard lock(mutex);
    prefetched.erase(stream_name);
}

void MergeTreeReaderWide::FileStreams::clearPrefetched()
{
    std::lock_guard lock(mutex);
    prefetched.clear();
}

size_t MergeTreeReaderWide::getStreamDataSize(const ISerialization::SubstreamPath & substream_path, const String & stream_name) const
{
    if (auto view = ISerialization::getStreamView(substream_path))
        return view->end - view->begin;
    return data_part_info_for_read->getFileSizeOrZero(stream_name + DATA_FILE_EXTENSION);
}

MergeTreeReaderStream & MergeTreeReaderWide::getOrAddStream(
    const ISerialization::SubstreamPath & substream_path, const String & stream_name, const NameAndTypePair & name_and_type)
{
    /// A stream read through a view lives in a slice of a file shared with other streams of the column; the key of
    /// the view tells them apart in the map while they all name one file.
    const auto view = ISerialization::getStreamView(substream_path);

    return streams.getOrCreate(getStreamKey(substream_path, stream_name), [&]() -> std::unique_ptr<MergeTreeReaderStream>
    {
        auto context = data_part_info_for_read->getContext();
        auto * load_marks_threadpool = settings.load_marks_asynchronously ? &context->getLoadMarksThreadpool() : nullptr;
        size_t num_marks_in_part = data_part_info_for_read->getMarksCount();

        auto stream_settings = settings;
        stream_settings.is_low_cardinality_dictionary = ISerialization::isLowCardinalityDictionarySubcolumn(substream_path);
        stream_settings.is_metadata_file = ISerialization::isMetadataStream(substream_path);
        stream_settings.is_single_value_per_part = ISerialization::isSingleValuePerPartStream(substream_path);

        size_t data_file_size = getStreamDataSize(substream_path, stream_name);

        if (view)
        {
            /// The marks of the view are a slice of the shared file's marks stream, in the format the view describes.
            auto marks_substream_path = ISerialization::getStreamViewFilePath(substream_path, view->marks_stream);
            auto marks_stream_name = IMergeTreeDataPart::getStreamNameForColumn(
                name_and_type, marks_substream_path, DATA_FILE_EXTENSION, data_part_info_for_read->getChecksums(), storage_settings);
            if (!marks_stream_name)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Marks stream of a view of column {} is not found", name_and_type.name);

            /// A view has a mark per granule of the part and the final mark, also in a part without a final mark.
            size_t view_marks_count = data_part_info_for_read->getIndexGranularity().getMarksCountWithoutFinal() + 1;

            auto marks_loader = std::make_shared<MergeTreeMarksLoader>(
                data_part_info_for_read,
                mark_cache,
                *marks_stream_name + DATA_FILE_EXTENSION,
                view_marks_count,
                data_part_info_for_read->getIndexGranularityInfo(),
                settings.save_marks_in_cache,
                settings.read_settings,
                load_marks_threadpool,
                /*num_columns_in_mark=*/ 1,
                settings.use_streaming_marks_compression,
                /*decode_all_marks=*/ false,
                MergeTreeMarksSlice{.begin = view->marks_begin, .end = view->marks_end});

            auto file_view = MergeTreeReaderStream::FileView{.begin = view->begin, .end = view->end, .key = view->key};

            /// A read of the whole part reads the view from its start to its end and loads no marks; its marks count is
            /// the part's, which the part's single mark range ends at.
            if (read_without_marks)
            {
                auto stream = std::make_unique<MergeTreeReaderStreamSingleColumnWholePart>(
                    data_part_info_for_read->getDataPartStorage(), stream_name, DATA_FILE_EXTENSION,
                    num_marks_in_part, all_mark_ranges, stream_settings,
                    uncompressed_cache, data_file_size,
                    std::move(marks_loader), profile_callback, clock_type,
                    std::move(file_view));
                stream->updateReadRequestMap(read_request_map);
                return stream;
            }

            auto stream = std::make_unique<MergeTreeReaderStreamSingleColumn>(
                data_part_info_for_read->getDataPartStorage(), stream_name, DATA_FILE_EXTENSION,
                view_marks_count, all_mark_ranges, stream_settings,
                uncompressed_cache, data_file_size,
                marks_loader, profile_callback, clock_type,
                std::move(file_view));
            stream->updateReadRequestMap(read_request_map);
            /// As below: a metadata stream is read whole from its start.
            if (data_file_size != 0 && !stream_settings.is_metadata_file)
                marks_loader->startAsyncLoad();
            return stream;
        }

        auto marks_loader = std::make_shared<MergeTreeMarksLoader>(
            data_part_info_for_read,
            mark_cache,
            data_part_info_for_read->getIndexGranularityInfo().getMarksFilePath(stream_name),
            num_marks_in_part,
            data_part_info_for_read->getIndexGranularityInfo(),
            settings.save_marks_in_cache,
            settings.read_settings,
            load_marks_threadpool,
            /*num_columns_in_mark=*/ 1,
            settings.use_streaming_marks_compression);

        auto create_stream = [&]<typename Stream>()
        {
            auto stream = std::make_unique<Stream>(
                data_part_info_for_read->getDataPartStorage(), stream_name, DATA_FILE_EXTENSION,
                num_marks_in_part, all_mark_ranges, stream_settings,
                uncompressed_cache, data_file_size,
                std::move(marks_loader), profile_callback, clock_type);
            /// Streams of `Dynamic` subcolumns are created while a task reads, after the map was announced.
            stream->updateReadRequestMap(read_request_map);
            return stream;
        };

        if (read_without_marks)
            return create_stream.operator()<MergeTreeReaderStreamSingleColumnWholePart>();

        /// Nothing is read from an empty data file (for example, a variant of a `Dynamic` column that has no values
        /// in this part), and all its marks point to the beginning of the file, so its marks file is not needed.
        /// Neither are the marks of a metadata stream, which the prefixes read whole from its start.
        if (data_file_size != 0 && !stream_settings.is_metadata_file)
            marks_loader->startAsyncLoad();

        return create_stream.operator()<MergeTreeReaderStreamSingleColumn>();
    });
}

ReadBuffer * MergeTreeReaderWide::getStream(
    bool seek_to_start,
    const ISerialization::SubstreamPath & substream_path,
    const NameAndTypePair & name_and_type,
    size_t from_mark,
    bool seek_to_mark,
    ISerialization::SubstreamsCache & cache,
    const ResolvedSubstream & resolved)
{
    /// If substream have already been read.
    if (cache.contains(resolved.cache_key))
        return nullptr;

    /// A shared file is read only through the views of the streams living in it, never opened as a whole.
    if (ISerialization::isStreamReadThroughViews(substream_path))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Stream of column {} read through views is requested as a whole", name_and_type.name);

    const auto & stream_name = resolved.stream_name;
    if (!stream_name)
    {
        /// We allow missing streams only for columns/subcolumns that are not present in this part.
        auto column = data_part_info_for_read->getColumnsDescription().tryGetColumn(GetColumnsOptions::AllPhysical, name_and_type.getNameInStorage());
        if (column && (!name_and_type.isSubcolumn() || column->type->hasSubcolumn(name_and_type.getSubcolumnName())))
        {
            throw Exception(
                ErrorCodes::CORRUPTED_DATA,
                "Stream {} for column {} with type {} is not found",
                ISerialization::getFileNameForStream(
                    name_and_type.name, substream_path, ISerialization::StreamFileNameSettings(*storage_settings)),
                    name_and_type.name,
                    name_and_type.type->getName());
        }

        return nullptr;
    }

#ifdef DEBUG_OR_SANITIZER_BUILD
    /// Once the prefixes are known, every stream a read uses is open: one opened now was missed by
    /// addStreamsWithDeserializedPrefixes, and the read loads its marks synchronously. The streams of a prefix and the
    /// parent streams of an ephemeral subcolumn are opened on demand.
    if (streams_discovered && !seek_to_start && !columns_with_derived_streams.contains(name_and_type.name)
        && !streams.find(getStreamKey(substream_path, *stream_name)))
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Stream {} of column {} is opened by a read after the streams were discovered",
            *stream_name, name_and_type.name);
#endif

    /// Open a stream that is not open yet: the stream of a prefix, or the parent stream of an ephemeral subcolumn.
    auto & stream = getOrAddStream(substream_path, *stream_name, name_and_type);
    stream.adjustRightMark(last_mark_to_read);

    if (seek_to_start)
        stream.seekToStart();
    else if (seek_to_mark)
        stream.seekToMark(from_mark);

    return stream.getDataBuffer();
}

void MergeTreeReaderWide::deserializePrefix(
    const SerializationPtr & serialization,
    const NameAndTypePair & name_and_type,
    size_t from_mark,
    DeserializeBinaryBulkStateMap & deserialize_state_map,
    ISerialization::SubstreamsCache & cache,
    ISerialization::SubstreamsDeserializeStatesCache & deserialize_states_cache,
    ISerialization::StreamCallback prefixes_prefetch_callback)
{
    const auto & name = name_and_type.name;
    if (!deserialize_state_map.contains(name))
    {
        const auto * resolved_substreams = findResolvedSubstreams(name);

        ISerialization::DeserializeBinaryBulkSettings deserialize_settings;
        /// Only merges and mutations use the internal statistics.
        deserialize_settings.read_statistics = settings.is_merge_or_mutation
            ? ISerialization::DeserializeBinaryBulkSettings::StatisticsMode::READ
            : ISerialization::DeserializeBinaryBulkSettings::StatisticsMode::SKIP;
        deserialize_settings.object_shared_data_max_paths_in_statistics = (*storage_settings)[MergeTreeSetting::object_shared_data_max_paths_in_statistics];
        deserialize_settings.prefixes_prefetch_callback = prefixes_prefetch_callback;
        deserialize_settings.data_part_type = MergeTreeDataPartType::Wide;
        deserialize_settings.object_shared_data_max_sub_object_paths_to_read_separately
            = settings.object_shared_data_max_sub_object_paths_to_read_separately;
        deserialize_settings.prefixes_deserialization_thread_pool = settings.use_prefixes_deserialization_thread_pool ? &getMergeTreePrefixesDeserializationThreadPool().get() : nullptr;
        deserialize_settings.getter = [&](const ISerialization::SubstreamPath & substream_path)
        {
            ResolvedSubstream computed;
            const auto & resolved = resolveSubstream(resolved_substreams, name_and_type, substream_path, computed);
            const auto & stream_name = resolved.stream_name;
            /// This stream could be prefetched in prefetchBeginOfRange, but here we
            /// have to seek the stream to the start of file to deserialize the prefix.
            /// If we do not read from the first mark, we should unmark this stream as prefetched
            /// to prefetch it again starting from the current mark after prefix is deserialized.
            if (stream_name && from_mark != 0)
                streams.unmarkPrefetched(getStreamKey(substream_path, *stream_name));

            return getStream(/* seek_to_start = */true, substream_path, name_and_type, 0, /* seek_to_mark = */false, cache, resolved);
        };
        deserialize_settings.seek_to_start_callback = [&](const ISerialization::SubstreamPath & substream_path)
        {
            ResolvedSubstream computed;
            const auto & stream_name = resolveSubstream(resolved_substreams, name_and_type, substream_path, computed).stream_name;
            if (!stream_name)
                return;

            if (from_mark != 0)
                streams.unmarkPrefetched(getStreamKey(substream_path, *stream_name));

            auto & stream = getOrAddStream(substream_path, *stream_name, name_and_type);
            stream.adjustRightMark(last_mark_to_read);
            stream.seekToStart();
        };
        deserialize_settings.release_stream_callback = [&](const ISerialization::SubstreamPath & substream_path)
        {
            auto stream_name = getStreamName(name_and_type, substream_path);
            if (stream_name)
                streams.release(getStreamKey(substream_path, *stream_name));
        };
        if (isReadWithTypeInPart(name_and_type))
        {
            deserialize_settings.check_stream_exists_callback = [&](const ISerialization::SubstreamPath & substream_path) -> bool
            {
                auto stream_name = getStreamName(name_and_type, substream_path);
                return stream_name.has_value();
            };
        }
        deserialize_settings.release_all_prefixes_streams = settings.read_only_column_sample;
        /// A sample read only lists the streams and their sizes, so it must not enable this callback's prefix-time
        /// optimizations: they read column data a sample read never uses.
        if (!settings.read_only_column_sample)
        {
            deserialize_settings.has_uniform_marks_callback =
                [&](const ISerialization::SubstreamPath & substream_path,
                size_t max_transitions) -> bool
            {
                /// Wide parts with a final mark have a trailing position after the
                /// suffix, so a single per-part dictionary shows up as <= 2 distinct
                /// positions in the dictionary stream (data mark + final mark).
                /// Without a final mark, the same check must be stricter: a true
                /// single-dictionary part has only one distinct position, while a part
                /// with one dictionary in the main stream and another in the suffix can
                /// still look like "2 positions".
                /// This is only a necessary condition; `SerializationLowCardinality`
                /// still checks the `DictionaryKeys` stream reaches EOF after the
                /// first dictionary.
                /// The marks of a view always end with a final mark.
                const bool has_final_mark = ISerialization::getStreamView(substream_path)
                    || data_part_info_for_read->getIndexGranularity().hasFinalMark();
                const size_t allowed_distinct_marks = has_final_mark || max_transitions == 0
                    ? max_transitions
                    : max_transitions - 1;

                auto stream_name = getStreamName(name_and_type, substream_path);
                if (!stream_name)
                    return false;

                /// Bucket and dynamic streams are opened lazily; the verdict must not depend on which column opened them first.
                auto & stream = getOrAddStream(substream_path, *stream_name, name_and_type);
                return stream.hasAtMostNDistinctMarks(allowed_distinct_marks);
            };
        }
        serialization->deserializeBinaryBulkStatePrefix(deserialize_settings, deserialize_state_map[name], &deserialize_states_cache);
    }
}

void MergeTreeReaderWide::deserializePrefixForAllColumnsImpl(size_t num_columns, size_t from_mark, StreamCallbackGetter prefixes_prefetch_callback_getter)
{
    /// Check if we already deserialized prefixes.
    if (!deserialize_binary_bulk_state_map.empty())
        return;

    auto deserialize = [&]()
    {
        DeserializeBinaryBulkStateMap deserialize_state_map;
        for (size_t pos = 0; pos < num_columns; ++pos)
        {
            if (isColumnDroppedByPendingMutation(pos) || isSystemColumnInvalidated(pos))
                continue;

            try
            {
                const auto substreams_cache_name = getNameOfSubstreamsCache(columns_to_read[pos]);
                auto & cache = caches[substreams_cache_name];
                auto & deserialize_states_cache = deserialize_states_caches[substreams_cache_name];
                deserializePrefix(
                    serializations[pos],
                    columns_to_read[pos],
                    from_mark,
                    deserialize_state_map,
                    cache,
                    deserialize_states_cache,
                    prefixes_prefetch_callback_getter ? prefixes_prefetch_callback_getter(columns_to_read[pos]) : ISerialization::StreamCallback{});
            }
            catch (Exception & e)
            {
                /// Better diagnostics.
                e.addMessage("(while reading prefix of column " + columns_to_read[pos].name + ")");
                throw;
            }
        }

        return deserialize_state_map;
    };

    /// If we have cache, deserialize through it.
    if (deserialization_prefixes_cache && settings.use_deserialization_prefixes_cache)
        deserialize_binary_bulk_state_map = deserialization_prefixes_cache->getOrSet(deserialize);
    else
        deserialize_binary_bulk_state_map = deserialize();

    addStreamsWithDeserializedPrefixes(num_columns);
}

void MergeTreeReaderWide::addStreamsWithDeserializedPrefixes(size_t num_columns)
{
    /// A read that only lists the streams and their sizes reads no data, so it loads no marks.
    if (streams_discovered || settings.read_only_column_sample)
        return;
    streams_discovered = true;

    for (size_t pos = 0; pos < num_columns; ++pos)
    {
        if (isColumnDroppedByPendingMutation(pos) || isSystemColumnInvalidated(pos))
            continue;

        const auto & name_and_type = columns_to_read[pos];
        auto state_it = deserialize_binary_bulk_state_map.find(name_and_type.name);
        if (state_it == deserialize_binary_bulk_state_map.end())
            continue;

        auto callback = [&](const ISerialization::SubstreamPath & substream_path)
        {
            /// Ephemeral substreams have no file; metadata streams are read only by the prefixes, which are read already.
            if (ISerialization::isEphemeralSubcolumn(substream_path, substream_path.size()) || ISerialization::isMetadataStream(substream_path))
                return;

            auto stream_name = IMergeTreeDataPart::getStreamNameForColumn(
                name_and_type, substream_path, ".bin", data_part_info_for_read->getChecksums(), storage_settings);
            if (stream_name)
                getOrAddStream(substream_path, *stream_name, name_and_type);
        };

        auto data = ISerialization::SubstreamData(serializations[pos]).withType(name_and_type.type).withDeserializeState(state_it->second);
        ISerialization::EnumerateStreamsSettings enumerate_settings;
        serializations[pos]->enumerateStreams(enumerate_settings, callback, data);
    }
}

void MergeTreeReaderWide::deserializePrefixForAllColumns(size_t num_columns, size_t from_mark)
{
    deserializePrefixForAllColumnsImpl(num_columns, from_mark, {});
}

void MergeTreeReaderWide::deserializePrefixForAllColumnsWithPrefetch(size_t num_columns, size_t from_mark, Priority priority)
{
    auto prefixes_prefetch_callback_getter = [&](const NameAndTypePair & name_and_type)
    {
        /// Resolved here, on the serial thread: the callback below runs on sibling prefix tasks, and
        /// a non-const lookup in `caches` can insert, so several of them looking the same key up at
        /// once would modify the map while the others read it.
        auto * column_cache = &caches[getNameOfSubstreamsCache(name_and_type)];
        const auto * resolved_substreams = findResolvedSubstreams(name_and_type.name);
        return [&, column_cache, resolved_substreams](const ISerialization::SubstreamPath & substream_path)
        {
            ResolvedSubstream computed;
            const auto & resolved = resolveSubstream(resolved_substreams, name_and_type, substream_path, computed);
            const auto & stream_name = resolved.stream_name;
            if (!stream_name)
                return;
            auto stream_key = getStreamKey(substream_path, *stream_name);
            if (streams.isPrefetched(stream_key))
                return;

            if (ReadBuffer * buf = getStream(/* seek_to_start = */true, substream_path, name_and_type, 0, /* seek_to_mark = */false, *column_cache, resolved))
            {
                buf->prefetch(priority);
                streams.markPrefetched(stream_key, /*positioned=*/ true);
            }
        };
    };

    deserializePrefixForAllColumnsImpl(num_columns, from_mark, prefixes_prefetch_callback_getter);
}

void MergeTreeReaderWide::prefetchForColumn(
    Priority priority,
    const NameAndTypePair & name_and_type,
    const SerializationPtr & serialization,
    size_t from_mark,
    bool continue_reading,
    ISerialization::SubstreamsCache & cache)
{
    const bool prefix_deserialized = deserialize_binary_bulk_state_map.contains(name_and_type.name);
    const auto * resolved_substreams = findResolvedSubstreams(name_and_type.name);

    const bool may_skip_payload = isString(name_and_type.getTypeInStorage())
        && (settings.string_aggregation != MergeTreeReaderSettings::StringAggregation::None
            || (settings.string_size_predicates && settings.string_size_predicates->contains(name_and_type.name))
            || !getStringRangeFilters(name_and_type).empty());
    bool layout_first = false;
    auto callback = [&](const ISerialization::SubstreamPath & substream_path)
    {
        /// Only adaptive parts enumerate the layout before the payload. A regular size
        /// stream must still be prefetched when the same query reads an older part.
        if (may_skip_payload && substream_path.back().type == ISerialization::Substream::StringLayout)
            layout_first = true;
        else if (layout_first)
            return;

        /// Skip ephemeral subcolumns that don't store any real data.
        if (ISerialization::isEphemeralSubcolumn(substream_path, substream_path.size()))
            return;

        /// Skip substreams that don't need to be prefetched.
        if (!ISerialization::isPrefetchNeededForSubstream(substream_path, substream_path.size(), settings.prefetch_json_shared_data_substreams))
            return;

        /// Metadata streams (for example, the structure of `Dynamic` or `JSON`) are read only while deserializing
        /// the prefix, which always reads from the beginning of the file, and are released right after that.
        /// Prefetching such a stream pays off only in `prefetchBeginOfRange` for a range starting at mark 0:
        /// there the prefix is not deserialized yet, and it will reuse exactly this prefetch. Otherwise the
        /// prefetch is either at a wrong offset or the prefix is already deserialized, and the only effect is
        /// creating the stream again and reading the file a second time.
        if (ISerialization::isMetadataStream(substream_path) && (prefix_deserialized || from_mark != 0))
            return;

        /// A data stream that starts with a prefix (like `DictionaryKeys` of `LowCardinality`) is moved to its start by
        /// the prefix read, so a prefetch at a later mark before the prefix is read is thrown away. A Wide part keeps the
        /// prefix in the data stream.
        if (!prefix_deserialized && from_mark != 0
            && ISerialization::hasPrefix(substream_path, /*use_specialized_prefixes_and_suffixes_substreams=*/ false))
            return;

        ResolvedSubstream computed;
        const auto & resolved = resolveSubstream(resolved_substreams, name_and_type, substream_path, computed);
        const auto & stream_name = resolved.stream_name;
        /// Several view streams of one column share one file, told apart in the prefetched set by the keys of their views.
        auto stream_key = stream_name ? std::optional{getStreamKey(substream_path, *stream_name)} : std::nullopt;

        if (stream_name && !streams.isPrefetched(*stream_key))
        {
            /// There is nothing to prefetch from an empty stream, and its marks are not needed.
            if (getStreamDataSize(substream_path, *stream_name) == 0)
                return;

            bool seek_to_mark = !continue_reading && !read_without_marks;
            if (ReadBuffer * buf = getStream(false, substream_path, name_and_type, from_mark, seek_to_mark, cache, resolved))
            {
                buf->prefetch(priority);
                streams.markPrefetched(*stream_key, /*positioned=*/ seek_to_mark);
            }
        }
    };

    /// If we already deserialized prefixes, we can use deserialization state during streams enumeration to enumerate dynamic subcolumns.
    if (!deserialize_binary_bulk_state_map.empty())
    {
        auto data = ISerialization::SubstreamData(serialization).withType(name_and_type.type).withDeserializeState(deserialize_binary_bulk_state_map[name_and_type.name]);
        ISerialization::EnumerateStreamsSettings settings;
        serialization->enumerateStreams(settings, callback, data);
    }
    else if (auto cached_streams = name_and_type.isSubcolumn() ? data_part_info_for_read->tryGetCachedSubcolumnStreams(name_and_type.name) : nullptr)
    {
        /// The streams the part listed for the subcolumn with its prefixes, which the enumeration without them may miss.
        for (const auto & stream : cached_streams->streams)
            callback(stream.substream_path);
    }
    else
    {
        serialization->enumerateStreams(callback);
    }
}


void MergeTreeReaderWide::readData(
    size_t pos,
    MutableColumnPtr & column,
    size_t from_mark,
    bool continue_reading,
    size_t max_rows_to_read,
    ISerialization::SubstreamsCache & cache,
    ISerialization::SubstreamsDeserializeStatesCache & deserialize_states_cache)
{
    const auto & name_and_type = columns_to_read[pos];
    const auto & serialization = serializations[pos];
    ISerialization::DeserializeBinaryBulkSettings deserialize_settings;
    deserialize_settings.data_part_type = MergeTreeDataPartType::Wide;
    /// Only the columns whose data files are partly there (see `addStreams`) are refilled by
    /// `IMergeTreeReader::fillMissingColumns`; any other column has to be read in full.
    deserialize_settings.partially_read_columns_are_refilled = partially_read_columns.contains(name_and_type.name);

    deserializePrefix(serialization, name_and_type, from_mark, deserialize_binary_bulk_state_map, cache, deserialize_states_cache, {});

    /// The substreams of the column resolved in `addStreams`; a path not found there (a dynamic subcolumn) is
    /// resolved once and added, see `resolveAndAddSubstream`.
    auto * resolved_substreams = findResolvedSubstreams(name_and_type.name);
    const auto resolve = [&](const ISerialization::SubstreamPath & substream_path, ResolvedSubstream & computed) -> const ResolvedSubstream &
    {
        if (resolved_substreams)
            return resolveAndAddSubstream(*resolved_substreams, name_and_type, substream_path);
        return resolveSubstream(nullptr, name_and_type, substream_path, computed);
    };

    deserialize_settings.getter = [&](const ISerialization::SubstreamPath & substream_path)
    {
        ResolvedSubstream computed;
        const auto & resolved = resolve(substream_path, computed);
        const auto & stream_name = resolved.stream_name;
        bool positioned_by_prefetch = stream_name && streams.isPositionedByPrefetch(getStreamKey(substream_path, *stream_name));
        bool seek_to_mark = !positioned_by_prefetch && !continue_reading && !read_without_marks;

        return getStream(/* seek_to_start = */false, substream_path, name_and_type, from_mark, seek_to_mark, cache, resolved);
    };

    deserialize_settings.seek_stream_to_mark_callback = [&](const ISerialization::SubstreamPath & substream_path, const MarkInCompressedFile & mark)
    {
        ResolvedSubstream computed;
        const auto & stream_name = resolve(substream_path, computed).stream_name;
        if (!stream_name)
            return;

        auto * stream = streams.find(getStreamKey(substream_path, *stream_name));
        if (!stream)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Stream {} for column {} is not found", *stream_name, name_and_type.name);

        stream->seekToMark(mark);
    };

    deserialize_settings.seek_stream_to_granule_callback = [&](const ISerialization::SubstreamPath & substream_path, size_t granule) -> ReadBuffer *
    {
        auto stream_name = IMergeTreeDataPart::getStreamNameForColumn(name_and_type, substream_path, ".bin", data_part_info_for_read->getChecksums(), storage_settings);
        if (!stream_name)
            return nullptr;

        auto * stream = streams.find(getStreamKey(substream_path, *stream_name));
        if (!stream)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Stream {} for column {} is not found", *stream_name, name_and_type.name);

        stream->seekToMark(granule);
        return stream->getDataBuffer();
    };

    /// Seek a substream's stream to the current granule's mark. Needed by serializations that read a
    /// value not implied by the ongoing range position (e.g. a per-part value broadcast to every
    /// granule): the data getter above seeks only conditionally (skipped on prefetch/continue_reading),
    /// so such a stream can be left at a sibling substream's offset. With `read_without_marks` the
    /// whole part is one range read from the start and the stream has no marks to seek to, so skip it.
    deserialize_settings.seek_stream_to_current_mark_callback = [&](const ISerialization::SubstreamPath & substream_path)
    {
        if (read_without_marks)
            return;

        ResolvedSubstream computed;
        const auto & stream_name = resolve(substream_path, computed).stream_name;
        if (!stream_name)
            return;

        if (auto * stream = streams.find(getStreamKey(substream_path, *stream_name)))
        {
            /// Must go before the seek: a remote buffer clamps a seek past its read bound.
            /// A stream that is not open yet gets the bound when it is read (getStream).
            if (stream->isInitialized())
                stream->adjustRightMark(last_mark_to_read);
            stream->seekToMark(from_mark);
        }
    };

    deserialize_settings.get_avg_value_size_hint_callback
        = [&](const ISerialization::SubstreamPath & substream_path) -> double
    {
        ResolvedSubstream computed;
        const double * hint = avgValueSizeHintSlot(substream_path, resolve(substream_path, computed));
        return hint ? *hint : 0.0;
    };

    deserialize_settings.update_avg_value_size_hint_callback
        = [&](const ISerialization::SubstreamPath & substream_path, const IColumn & column_)
    {
        ResolvedSubstream computed;
        if (double * hint = avgValueSizeHintSlot(substream_path, resolve(substream_path, computed)))
            IDataType::updateAvgValueSizeHint(column_, *hint);
    };

    deserialize_settings.continuous_reading = continue_reading;
    deserialize_settings.string_value_filter = getStringValueFilter(name_and_type);

    auto & deserialize_state = deserialize_binary_bulk_state_map[name_and_type.name];
    ColumnPtr encoded;
    StringGranules::ReadOptions options;
    if (isString(name_and_type.getTypeInStorage()))
    {
        /// Another range may append different values to the same result.
        if (column->isReplicated() || column->isConst())
            column = IColumn::mutate(column->convertToFullIfWrapped());

        deserialize_settings.string_granules = &options;
        options.first_mark = from_mark;
        options.rows_in_mark = [this](size_t mark)
        {
            const auto & granularity = data_part_info_for_read->getIndexGranularity();
            return mark < granularity.getMarksCountWithoutFinal() ? granularity.getMarkRows(mark) : 0;
        };

        /// An `ALTER` can leave a part storing `String` while the query requests another type.
        /// Decode those rows directly into `ColumnString`. A constant input can be folded out of
        /// the conversion, and a replicated result can hide the offsets of a converted `Array`.
        const bool direct_read = !column_kinds[pos].needs_conversion && !columns_cache_reads_possible && !columns_cache_writes_possible
            && num_regular_columns == columns_to_read.size()
            && !(alter_conversions && (alter_conversions->hasMutations() || alter_conversions->hasPatches()));
        const bool query_read = direct_read && caller_drops_unneeded_rows && !settings.is_merge_or_mutation;
        if (direct_read && (caller_drops_unneeded_rows || settings.is_merge_or_mutation) && settings.allow_replicated_strings && column->empty())
            options.encoded_result = &encoded;

        options.for_merge = settings.is_merge_or_mutation && options.encoded_result;
        if (query_read && !read_without_marks)
        {
            if (deserialization_prefixes_cache && settings.use_deserialization_prefixes_cache)
            {
                options.has_single_payload = [&](const ISerialization::SubstreamPath & path)
                {
                    ResolvedSubstream computed;
                    const auto & stream_name = resolve(path, computed).stream_name;
                    auto * stream = streams.find(*stream_name);
                    const size_t marks = data_part_info_for_read->getIndexGranularity().getMarksCountWithoutFinal();
                    return stream->getMark(0) == stream->getMark(marks - 1);
                };
            }
            options.filters = getStringRangeFilters(name_and_type);
            options.needed_rows = &needed_rows_of_column;
            using Aggregation = MergeTreeReaderSettings::StringAggregation;
            if (settings.string_aggregation != Aggregation::None && !data_part_info_for_read->hasLightweightDelete()
                && !data_part_info_for_read->isProjectionPart() && options.filters.empty()
                && !(alter_conversions && alter_conversions->hasLightweightDelete()))
            {
                if (settings.string_aggregate_bounds && !name_and_type.isSubcolumn())
                {
                    const auto & bounds = *settings.string_aggregate_bounds;
                    if (auto it = bounds.find(name_and_type.name); it != bounds.end())
                        options.aggregate_bounds = it->second.get();
                }
                if (name_and_type.isSubcolumn() && name_and_type.getSubcolumnName() == "size")
                {
                    using SizeAggregation = StringGranules::ReadOptions::SizeAggregation;
                    switch (settings.string_aggregation)
                    {
                        case Aggregation::None:
                            break;
                        case Aggregation::Min:
                        case Aggregation::Max:
                        case Aggregation::MinMax:
                            options.size_aggregation = SizeAggregation::MinMax;
                            break;
                        case Aggregation::TotalBytes:
                            options.size_aggregation = SizeAggregation::TotalBytes;
                            break;
                    }
                }
            }
            if (settings.string_size_predicates && options.encoded_result && name_and_type.isSubcolumn()
                && name_and_type.getSubcolumnName() == "size" && options.filters.empty() && !data_part_info_for_read->isProjectionPart())
            {
                const auto & predicates = *settings.string_size_predicates;
                if (auto it = predicates.find(name_and_type.name); it != predicates.end())
                    options.size_predicate = &it->second;
            }
            options.seek_to_mark = [&](const ISerialization::SubstreamPath & path, size_t mark)
            {
                ResolvedSubstream computed;
                const auto & stream_name = resolve(path, computed).stream_name;
                streams.find(*stream_name)->seekToMark(mark);
            };
        }
    }

    serialization->deserializeBinaryBulkWithMultipleStreams(
        *column, max_rows_to_read, deserialize_settings, deserialize_state, &cache);
    if (encoded)
        column = encoded->assumeMutable();

    /// Each column can reject a row. Earlier reads may already have appended rows to this mask.
    if (!needed_rows_of_column.empty())
    {
        const size_t first_row = rows_read_since_needed_rows_taken;
        if (needed_rows.size() < first_row + needed_rows_of_column.size())
            needed_rows.resize_fill(first_row + needed_rows_of_column.size(), 1);
        for (size_t i = 0; i < needed_rows_of_column.size(); ++i)
            needed_rows[first_row + i] &= needed_rows_of_column[i];
        needed_rows_of_column.clear();
    }
}

ColumnPtr MergeTreeReaderWide::takeNeededRowsFilter()
{
    const size_t rows = std::exchange(rows_read_since_needed_rows_taken, 0);
    rows_of_last_read = 0;
    if (needed_rows.empty())
        return nullptr;

    auto filter = ColumnUInt8::create();
    filter->getData().swap(needed_rows);
    filter->getData().resize_fill(rows, 1);
    return filter;
}

void MergeTreeReaderWide::forgetLastReadRows()
{
    rows_read_since_needed_rows_taken -= rows_of_last_read;
    rows_of_last_read = 0;
    if (needed_rows.size() > rows_read_since_needed_rows_taken)
        needed_rows.resize(rows_read_since_needed_rows_taken);
}

bool MergeTreeReaderWide::streamsDependOnPrefixes(const NameAndTypePair & column, const SerializationInfoByName & infos)
{
    return column.getTypeInStorage()->hasDynamicStructure()
        || infos.getSettings().map_serialization_version != MergeTreeMapSerializationVersion::BASIC;
}

std::unordered_map<String, std::vector<StreamWithSizeHint>> MergeTreeReaderWide::getAllColumnsSubstreams()
{
    /// Prefixes of other columns are not needed to list the streams and can be large, e.g. `LowCardinality` dictionaries.
    const auto & infos = data_part_info_for_read->getSerializationInfos();
    if (std::ranges::any_of(columns_to_read, [&](const auto & column) { return streamsDependOnPrefixes(column, infos); }))
        deserializePrefixForAllColumns(columns_to_read.size(), 0);

    std::unordered_map<String, std::vector<StreamWithSizeHint>> column_to_streams;
    for (size_t i = 0; i < columns_to_read.size(); ++i)
    {
        const auto & name_and_type = columns_to_read[i];
        const auto & serialization = serializations[i];
        /// Under the requested name: the part may read the column under another one, as the `size0` of a Nested
        /// array, which is the offsets subcolumn of the collected Nested column.
        auto & streams_of_column = column_to_streams[requested_column_names[i]];
        std::unordered_map<String, size_t> stream_positions;

        ISerialization::StreamCallback callback = [&] (const ISerialization::SubstreamPath & substream_path)
        {
            if (ISerialization::isEphemeralSubcolumn(substream_path, substream_path.size()))
                return;

            auto stream_name = getStreamName(name_and_type, substream_path);
            if (!stream_name)
                return;

            /// A stream shared by several subcolumns is reported once per subcolumn: their hints add up, a stream without
            /// a hint counts its file once.
            const auto & size_hint = substream_path.back().size_hint;
            auto [it, inserted] = stream_positions.try_emplace(getStreamKey(substream_path, *stream_name), streams_of_column.size());
            if (inserted)
            {
                /// Naming and opening a stream use only the types and names of the path's elements and the view.
                auto path = substream_path;
                for (auto & element : path)
                {
                    element.data = {};
                    element.creator = nullptr;
                }
                streams_of_column.push_back({*stream_name, size_hint, std::move(path)});
            }
            else if (size_hint && streams_of_column[it->second].size_hint)
            {
                streams_of_column[it->second].size_hint->compressed += size_hint->compressed;
                streams_of_column[it->second].size_hint->uncompressed += size_hint->uncompressed;
            }
        };

        auto data = ISerialization::SubstreamData(serialization).withType(name_and_type.type).withDeserializeState(deserialize_binary_bulk_state_map[name_and_type.name]);
        ISerialization::EnumerateStreamsSettings settings;
        serialization->enumerateStreams(settings, callback, data);
    }

    return column_to_streams;
}

}
