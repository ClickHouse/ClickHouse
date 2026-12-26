#include <Processors/Merges/Algorithms/TimeSeriesRollupMerger.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnCacheMemory.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Core/Block.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/ExpressionActions.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <algorithm>
#include <span>

namespace ProfileEvents
{
    extern const Event TimeSeriesRollupCacheDirectHits;
    extern const Event TimeSeriesRollupCacheAlignedHits;
    extern const Event TimeSeriesRollupCacheWrites;
    extern const Event TimeSeriesRollupCacheReadPoints;
    extern const Event TimeSeriesRollupCacheGridPoints;
}

namespace DB
{
namespace FailPoints
{
    extern const char time_series_rollup_pause_before_publish[];
}

namespace
{
using Entry = TimeSeriesRollupCacheEntry;
using Lookup = TimeSeriesRollupCache::Lookup;

/// Borrowed from an input chunk (explicit times) or a cache segment (sparse slots or a dense grid).
struct SampleSlice
{
    std::span<const Float64> values;
    const DateTime64 * times = nullptr;
    const UInt8 * slots = nullptr;
    Int64 origin = 0;
    Int64 step = 0;

    static SampleSlice fresh(const ColumnArray & array, size_t row)
    {
        const auto & tuples = assert_cast<const ColumnTuple &>(array.getData());
        const auto times = assert_cast<const ColumnDecimal<DateTime64> &>(tuples.getColumn(0)).getData();
        const auto values = assert_cast<const ColumnFloat64 &>(tuples.getColumn(1)).getData();
        const size_t offset = array.getOffset(row);
        return {{values.data() + offset, array.getSize(row)}, times.data() + offset};
    }

    Int64 timeAt(size_t i) const
    {
        if (times)
            return times[i].value;
        return origin + static_cast<Int64>(slots ? slots[i] : i) * step;
    }

    /// Bounds can fall between steps. Reject disjoint ranges before subtracting timestamps to avoid overflow.
    SampleSlice trim(Int64 start, Int64 end) const
    {
        const size_t count = values.size();
        if (!count || timeAt(0) > end || timeAt(count - 1) < start)
            return {};
        const bool left = timeAt(0) < start;
        const bool right = timeAt(count - 1) > end;
        if (!left && !right)
            return *this;
        if (times)
        {
            const auto * first = left ? std::lower_bound(times, times + count, DateTime64{start}) : times;
            const auto * last = right ? std::upper_bound(first, times + count, DateTime64{end}) : times + count;
            return {values.subspan(first - times, last - first), first};
        }

        const size_t begin = left ? static_cast<size_t>((start - origin - 1) / step) + 1 : 0;
        const size_t limit = right ? static_cast<size_t>((end - origin) / step) + 1 : Entry::BLOCK_POINTS;
        if (slots)
        {
            const auto * first = left ? std::lower_bound(slots, slots + count, begin) : slots;
            const auto * last = right ? std::lower_bound(first, slots + count, limit) : slots + count;
            return {values.subspan(first - slots, last - first), nullptr, first, origin, step};
        }
        return {values.subspan(begin, std::min(limit, count) - begin), nullptr, nullptr, timeAt(begin), step};
    }

    void appendValues(ColumnFloat64::Container & dest) const
    {
        dest.insert(values.data(), values.data() + values.size());
    }

    void appendTimes(ColumnDecimal<DateTime64> & dest) const
    {
        auto & out = dest.getData();
        if (times)
        {
            out.insert(times, times + values.size());
            return;
        }
        const size_t before = out.size();
        out.resize(before + values.size());
        for (size_t i = 0; i < values.size(); ++i)
            out[before + i] = DateTime64{timeAt(i)};
    }
};

/// Standalone queries return timestamp and value pairs.
class RollupSamples
{
public:
    explicit RollupSamples(UInt32 scale) : times(ColumnDecimal<DateTime64>::create(0, scale)) {}

    void reserve(size_t rows, size_t points)
    {
        offsets->reserve(rows);
        times->reserve(points);
        values->reserve(points);
    }

    size_t size() const { return values->size(); }

    void append(const SampleSlice & slice)
    {
        if (slice.values.empty())
            return;
        slice.appendTimes(*times);
        slice.appendValues(values->getData());
    }

    void finishRow() { offsets->getData().push_back(size()); }

    ColumnPtr finish()
    {
        MutableColumns columns;
        columns.push_back(std::move(times));
        columns.push_back(std::move(values));
        return ColumnArray::create(ColumnTuple::create(std::move(columns)), std::move(offsets));
    }

private:
    ColumnDecimal<DateTime64>::MutablePtr times;
    ColumnFloat64::MutablePtr values = ColumnFloat64::create();
    ColumnArray::ColumnOffsets::MutablePtr offsets = ColumnArray::ColumnOffsets::create();
};

/// Parent PromQL operators expect a value per step, with `NULL` for missing samples.
class RollupGrid
{
public:
    explicit RollupGrid(const Lookup & lookup)
        : start(lookup.block_ranges.front().start), step(lookup.grid_step), width(lookup.points_per_series)
    {
    }

    void reserve(size_t rows, size_t points)
    {
        offsets->reserve(rows);
        values->reserve(points);
    }

    size_t size() const { return values->size(); }

    void append(const SampleSlice & slice)
    {
        const size_t count = slice.values.size();
        if (!count)
            return;
        const Int64 first = slice.timeAt(0);
        const size_t position = offsets->size() * width + static_cast<size_t>((first - start) / step);
        auto & out = values->getData();
        if (slice.timeAt(count - 1) - first == static_cast<Int64>(count - 1) * step)
        {
            fillGaps(position);
            slice.appendValues(out);
        }
        else
        {
            for (size_t i = 0; i < count; ++i)
            {
                const size_t delta = slice.slots ? slice.slots[i] - slice.slots[0] : static_cast<size_t>((slice.timeAt(i) - first) / step);
                fillGaps(position + delta);
                out.push_back(slice.values[i]);
            }
        }
    }

    void finishRow()
    {
        const size_t end = (offsets->size() + 1) * width;
        fillGaps(end);
        offsets->getData().push_back(end);
    }

    ColumnPtr finish()
    {
        if (nulls)
            nulls->getData().resize_fill(values->size(), 0);
        return ColumnArray::create(ColumnNullable::create(std::move(values), std::move(nulls)), std::move(offsets));
    }

private:
    void fillGaps(size_t position)
    {
        const size_t current = values->size();
        chassert(position >= current);
        if (position == current)
            return;
        if (!nulls)
            nulls = ColumnUInt8::create();
        nulls->getData().resize_fill(current, 0);
        nulls->getData().resize_fill(position, 1);
        values->getData().resize_fill(position, 0.);
    }

    const Int64 start;
    const Int64 step;
    const size_t width;
    ColumnFloat64::MutablePtr values = ColumnFloat64::create();
    ColumnUInt8::MutablePtr nulls;
    ColumnArray::ColumnOffsets::MutablePtr offsets = ColumnArray::ColumnOffsets::create();
};

}

struct TimeSeriesRollupMerger::TagRow
{
    const IColumn * tags;
    size_t index;
};

/// A label may appear or disappear between segments, even within a single block.
struct TimeSeriesRollupMerger::SegmentCursor
{
    const Entry * segment;
    Int64 start;
    size_t row = 0;
    size_t sparse_offset = 0;
    bool matched = false;

    SegmentCursor(const Entry & entry, Int64 step) : segment(&entry), start(entry.segmentStart(step)) {}

    bool hasRow() const { return row < segment->tags->size(); }

    SampleSlice slice(Int64 step) const
    {
        const auto & array = segment->valueArray();
        const auto values = assert_cast<const ColumnFloat64 &>(array.getData()).getData();
        const size_t count = array.getSize(row);
        const UInt8 * slots = count == segment->width ? nullptr : segment->slots.data() + sparse_offset;
        return {{values.data() + array.getOffset(row), count}, nullptr, slots, start, step};
    }

    /// Several read ranges can use the same row. Consume its sparse slots only once.
    void advance()
    {
        const size_t count = segment->valueArray().getSize(row);
        if (count != segment->width)
            sparse_offset += count;
        ++row;
    }

    SampleSlice next(Int64 step)
    {
        const auto result = slice(step);
        advance();
        return result;
    }

    bool matches(const TagRow & other) const
    {
        const auto & tags = *segment->tags;
        return &tags == other.tags || tags.compareAt(row, other.index, *other.tags, 1) == 0;
    }
};

struct TimeSeriesRollupMerger::BlockCursor
{
    const Lookup & lookup;
    const Lookup::BlockRange & block_range;
    std::shared_ptr<Entry> pending;
    Int64 pending_start = 0;
    size_t reserved_bytes = 0;
    VectorWithMemoryTracking<SegmentCursor> sources;

    bool hasRow() const { return std::ranges::any_of(sources, &SegmentCursor::hasRow); }

    bool isInSharedPrefix(const SegmentCursor & source) const
    {
        return pending->prefix && source.segment->end <= pending->prefix->end;
    }

    void bufferRow(const TagRow & row, std::span<const SampleSlice> slices)
    {
        size_t count = 0;
        for (const auto & slice : slices)
            count += slice.values.size();
        if (!count)
            return;

        chassert(count <= pending->width);
        const bool sparse = count != pending->width;
        auto & dest = assert_cast<ColumnArray &>(*pending->values);
        auto & data = assert_cast<ColumnFloat64 &>(dest.getData()).getData();
        const Int64 step = lookup.grid_step;
        for (const auto & slice : slices)
        {
            if (slice.values.empty())
                continue;
            slice.appendValues(data);
            if (sparse)
            {
                for (size_t i = 0; i < slice.values.size(); ++i)
                {
                    const Int64 delta = slice.timeAt(i) - pending_start;
                    chassert(delta >= 0 && delta % step == 0 && static_cast<size_t>(delta / step) < pending->width);
                    pending->slots.push_back(static_cast<UInt8>(delta / step));
                }
            }
        }
        dest.getOffsets().push_back(data.size());
        pending->tags->insertFrom(*row.tags, row.index);
        if (!lookup.accountWrite(*pending, reserved_bytes))
            pending.reset();
    }

    template <typename Writer>
    size_t mergeRow(
        Writer & writer,
        const TagRow & row,
        const SampleSlice & fresh,
        bool aligned,
        VectorWithMemoryTracking<SampleSlice> & pending_slices)
    {
        size_t read_points = 0;
        if (aligned && block_range.isExactHit())
        {
            for (auto & source : sources)
            {
                const auto slice = source.next(lookup.grid_step);
                writer.append(slice);
                read_points += slice.values.size();
            }
            return read_points;
        }

        bool matched = false;
        for (auto & source : sources)
        {
            source.matched = source.hasRow() && (aligned || source.matches(row));
            matched |= source.matched;
        }
        if (!matched && fresh.values.empty())
            return 0;

        pending_slices.clear();
        auto append_cached = [&](Int64 start, Int64 end, bool emit)
        {
            for (const auto & source : sources)
            {
                if (!source.matched)
                    continue;
                const bool buffer = pending && !isInSharedPrefix(source);
                if (!emit && !buffer)
                    continue;
                const auto slice = source.slice(lookup.grid_step).trim(start, end);
                if (slice.values.empty())
                    continue;
                if (emit)
                {
                    read_points += slice.values.size();
                    writer.append(slice);
                }
                if (buffer)
                    pending_slices.push_back(slice);
            }
        };

        /// Preserve cached edges and read-ahead points without emitting them to the query.
        if (pending && block_range.cached && block_range.cached->start < block_range.start)
            append_cached(block_range.cached->start, block_range.start - 1, /*emit=*/ false);
        for (const auto & range : block_range.read_ranges)
        {
            if (range.from_cache)
                append_cached(range.start, range.end, /*emit=*/ true);
            else if (!fresh.values.empty())
            {
                const auto slice = fresh.trim(range.start, range.end);
                if (slice.values.empty())
                    continue;
                writer.append(slice);
                if (pending)
                    pending_slices.push_back(slice);
            }
        }
        if (pending)
        {
            if (block_range.cached && block_range.cached->end > block_range.end)
                append_cached(block_range.end + 1, block_range.cached->end, /*emit=*/ false);
            else if (pending->end > block_range.end && !fresh.values.empty())
                pending_slices.push_back(fresh.trim(block_range.end + 1, pending->end));
            if (!pending_slices.empty())
                bufferRow(row, pending_slices);
        }
        for (auto & source : sources)
            if (source.matched)
                source.advance();
        return read_points;
    }
};

TimeSeriesRollupMerger::TimeSeriesRollupMerger(const Block & output_header_, TimeSeriesRollupReadPtr read_)
    : output_header(output_header_)
    , read(std::move(read_))
    , grid_output(output_header.has(TimeSeriesColumnNames::RollupGrid))
{
    const auto & lookup = read->lookup;
    cursors.reserve(lookup.block_ranges.size());
    for (const auto & block_range : lookup.block_ranges)
    {
        auto & cursor = cursors.emplace_back(lookup, block_range);
        if (!block_range.cached)
            continue;

        reference_entry = block_range.cached.get();
        for (const Entry * segment = reference_entry; segment; segment = segment->prefix.get())
            cursor.sources.emplace_back(*segment, lookup.grid_step);
        std::ranges::reverse(cursor.sources);
    }
}

TimeSeriesRollupMerger::~TimeSeriesRollupMerger() = default;

void TimeSeriesRollupMerger::prepareWrites(const Block & input_header)
{
    for (auto & cursor : cursors)
    {
        if (!cursor.block_range.needsWrite())
            continue;

        cursor.pending = read->lookup.createEntry(cursor.block_range, input_header);
        cursor.pending_start = cursor.pending->segmentStart(read->lookup.grid_step);
        if (!read->lookup.accountWrite(*cursor.pending, cursor.reserved_bytes))
            cursor.pending.reset();
    }
}

void TimeSeriesRollupMerger::recordReadPoints(size_t points) const
{
    ProfileEvents::increment(ProfileEvents::TimeSeriesRollupCacheReadPoints, points);
    if (grid_output)
        ProfileEvents::increment(ProfileEvents::TimeSeriesRollupCacheGridPoints, points);
}

/// A full hit can still require trimming or merging different label sets.
Chunk TimeSeriesRollupMerger::readCached()
{
    if (!cached_read_initialized)
    {
        cached_read_initialized = true;
        const bool exact = std::ranges::all_of(cursors, [](const auto & cursor) { return cursor.block_range.isExactHit(); });
        if (exact && alignedPointCount(*reference_entry->tags))
        {
            aligned_sources.reserve(cursors.size());
            for (auto & cursor : cursors)
                for (auto & source : cursor.sources)
                    aligned_sources.push_back(&source);

            ProfileEvents::increment(
                aligned_sources.size() == 1 ? ProfileEvents::TimeSeriesRollupCacheDirectHits : ProfileEvents::TimeSeriesRollupCacheAlignedHits);
        }
    }
    return aligned_sources.empty() ? drain() : readAligned();
}

Chunk TimeSeriesRollupMerger::readAligned()
{
    const size_t total_rows = reference_entry->tags->size();
    const size_t begin = next_aligned_row;
    const size_t rows = std::min(read->max_block_rows, total_rows - begin);
    if (!rows)
        return {};
    next_aligned_row += rows;

    /// A whole segment needs no slicing or rebasing of offsets.
    if (aligned_sources.size() == 1 && rows == total_rows)
    {
        const auto & array = reference_entry->valueArray();
        const size_t points = array.getData().size();
        if (!grid_output)
        {
            recordReadPoints(points);
            auto times = ColumnDecimal<DateTime64>::create(0, read->lookup.time_scale);
            times->reserve(points);
            auto & source = *aligned_sources.front();
            while (source.row < rows)
                source.next(read->lookup.grid_step).appendTimes(*times);
            auto tuples = ColumnTuple::create(Columns{std::move(times), array.getDataPtr()});
            return makeOutputChunk(reference_entry->tags, ColumnArray::create(std::move(tuples), array.getOffsetsPtr()));
        }
        if (reference_entry->slots.empty())
        {
            recordReadPoints(points);
            auto grid = ColumnArray::create(ColumnNullable::create(array.getDataPtr()), array.getOffsetsPtr());
            return makeOutputChunk(reference_entry->tags, std::move(grid));
        }
    }

    /// Only reserve and materialize the portion of each segment consumed by this chunk.
    size_t points = 0;
    for (const auto * source : aligned_sources)
    {
        const auto & array = source->segment->valueArray();
        points += array.getOffset(next_aligned_row) - array.getOffset(begin);
    }
    recordReadPoints(points);

    auto concatenate = [&](auto writer)
    {
        writer.reserve(rows, grid_output ? rows * read->lookup.points_per_series : points);
        for (size_t row = 0; row < rows; ++row)
        {
            for (auto * source : aligned_sources)
                writer.append(source->next(read->lookup.grid_step));
            writer.finishRow();
        }
        ColumnPtr tags = rows == total_rows ? ColumnPtr(reference_entry->tags) : reference_entry->tags->cut(begin, rows);
        return makeOutputChunk(std::move(tags), writer.finish());
    };
    if (grid_output)
        return concatenate(RollupGrid(read->lookup));
    return concatenate(RollupSamples(read->lookup.time_scale));
}

ColumnPtr TimeSeriesRollupMerger::applyScalarOperations(const ColumnPtr & samples) const
{
    if (!read->scalar_actions)
        return samples;

    const auto & array = assert_cast<const ColumnArray &>(*samples);
    const auto & tuples = assert_cast<const ColumnTuple &>(array.getData());
    Block block{{tuples.getColumnPtr(1), make_intrusive<DataTypeFloat64>(), TimeSeriesColumnNames::Value}};
    read->scalar_actions->execute(block);
    auto values = block.getByPosition(0).column->convertToFullColumnIfConst();
    ColumnPtr points = ColumnTuple::create(Columns{tuples.getColumnPtr(0), std::move(values)});
    return ColumnArray::create(points, array.getOffsetsPtr());
}

ColumnPtr TimeSeriesRollupMerger::samplesToGrid(const ColumnPtr & samples) const
{
    const auto & array = assert_cast<const ColumnArray &>(*samples);
    const size_t rows = array.size();
    const size_t points = array.getData().size();
    /// At most one sample per step, so a full grid implies every row is dense.
    if (rows && points / rows == read->lookup.points_per_series)
    {
        const auto & tuples = assert_cast<const ColumnTuple &>(array.getData());
        return ColumnArray::create(ColumnNullable::create(tuples.getColumnPtr(1)), array.getOffsetsPtr());
    }

    RollupGrid grid(read->lookup);
    grid.reserve(rows, points);
    for (size_t row = 0; row < rows; ++row)
    {
        grid.append(SampleSlice::fresh(array, row));
        grid.finishRow();
    }
    return grid.finish();
}

Chunk TimeSeriesRollupMerger::makeOutputChunk(ColumnPtr tags, ColumnPtr samples)
{
    const size_t rows = tags->size();
    if (!rows)
        return {};
    Columns columns;
    for (const auto & column : output_header)
    {
        if (column.name == TimeSeriesColumnNames::Tags)
            columns.push_back(tags);
        else if (column.name == TimeSeriesColumnNames::RollupGrid)
            columns.push_back(samples);
        else if (column.name == TimeSeriesColumnNames::Samples)
            columns.push_back(applyScalarOperations(samples));
        else
        {
            chassert(column.name == TimeSeriesColumnNames::Histograms);
            auto empty_histograms = column.type->createColumn();
            empty_histograms->insertManyDefaults(rows);
            columns.push_back(std::move(empty_histograms));
        }
    }
    return Chunk(std::move(columns), rows);
}

/// With identical labels the merger can advance all cursors in lockstep and reserve the output once.
std::optional<size_t> TimeSeriesRollupMerger::alignedPointCount(const IColumn & tags) const
{
    size_t points = 0;
    for (const auto & cursor : cursors)
    {
        for (const auto & source : cursor.sources)
        {
            if (source.row != 0 || !source.segment->hasEqualTags(tags))
                return {};
            points += source.segment->valueArray().getData().size();
        }
    }
    return points;
}

TimeSeriesRollupMerger::TagRow TimeSeriesRollupMerger::nextTagRow(TagRow next) const
{
    /// Prefer the fresh row on ties so it advances together with all matching cached rows.
    for (const auto & cursor : cursors)
    {
        for (const auto & source : cursor.sources)
        {
            if (!source.hasRow())
                continue;
            const auto & tags = *source.segment->tags;
            if (!next.tags || tags.compareAt(source.row, next.index, *next.tags, 1) < 0)
                next = {&tags, source.row};
        }
    }
    return next;
}

Chunk TimeSeriesRollupMerger::mergeRows(
    std::optional<size_t> aligned_points, const IColumn * fresh_tags, const ColumnArray * fresh_samples)
{
    if (grid_output)
        return mergeInto(RollupGrid(read->lookup), aligned_points, fresh_tags, fresh_samples);
    return mergeInto(RollupSamples(read->lookup.time_scale), aligned_points, fresh_tags, fresh_samples);
}

template <typename Writer>
Chunk TimeSeriesRollupMerger::mergeInto(
    Writer writer, std::optional<size_t> aligned_points, const IColumn * fresh_tags, const ColumnArray * fresh_samples)
{
    auto tags = reference_entry->tags->cloneEmpty();
    const IColumn * aligned_tags = fresh_tags ? fresh_tags : reference_entry->tags.get();
    const bool aligned = aligned_points.has_value();
    if (aligned)
    {
        size_t capacity = *aligned_points + (fresh_samples ? fresh_samples->getData().size() : 0);
        const size_t rows = fresh_tags ? aligned_tags->size() : std::min(aligned_tags->size(), read->max_block_rows);
        if (rows && read->lookup.points_per_series <= capacity / rows)
            capacity = rows * read->lookup.points_per_series;
        writer.reserve(rows, capacity);
    }

    VectorWithMemoryTracking<SampleSlice> pending_slices;
    const auto recent = read->lookup.recentRange();
    size_t read_points = 0;
    /// Stop at the end of a fresh chunk. Its successor may precede the remaining cached labels.
    const auto * driving_tags = aligned ? aligned_tags : fresh_tags;
    size_t index = 0;
    while (!driving_tags || index < driving_tags->size())
    {
        TagRow row{driving_tags, index};
        if (!aligned)
            row = nextTagRow(row);
        if (!row.tags)
            break;

        const auto fresh = row.tags == fresh_tags ? SampleSlice::fresh(*fresh_samples, row.index) : SampleSlice{};
        const size_t before = writer.size();
        for (auto & cursor : cursors)
            read_points += cursor.mergeRow(writer, row, fresh, aligned, pending_slices);
        if (recent)
            writer.append(fresh.trim(recent->start, recent->end));
        if (writer.size() != before)
        {
            tags->insertFrom(*row.tags, row.index);
            writer.finishRow();
        }
        if (row.tags == driving_tags)
            ++index;
        /// With no fresh input the segment cursors alone identify where the next chunk starts.
        if (!fresh_tags && tags->size() >= read->max_block_rows)
            break;
    }
    recordReadPoints(read_points);
    return makeOutputChunk(std::move(tags), writer.finish());
}

Chunk TimeSeriesRollupMerger::merge(const ColumnPtr & tags, const ColumnPtr & samples)
{
    const auto & array = assert_cast<const ColumnArray &>(*samples);
    if (reference_entry)
        return mergeRows(alignedPointCount(*tags), tags.get(), &array);

    /// On a cold grid the fresh arrays are already the complete output. Split only the cache copies.
    for (auto & cursor : cursors)
    {
        for (size_t row = 0; cursor.pending && row < tags->size(); ++row)
        {
            const auto slice = SampleSlice::fresh(array, row).trim(cursor.block_range.start, cursor.block_range.end);
            if (!slice.values.empty())
                cursor.bufferRow({tags.get(), row}, {&slice, 1});
        }
    }
    return makeOutputChunk(tags, grid_output ? samplesToGrid(samples) : samples);
}

Chunk TimeSeriesRollupMerger::drain()
{
    if (std::ranges::any_of(cursors, &BlockCursor::hasRow))
        return mergeRows(alignedPointCount(*reference_entry->tags));
    return {};
}

void TimeSeriesRollupMerger::publish(const std::atomic<bool> & cancelled)
{
    if (std::ranges::none_of(cursors, [](const BlockCursor & cursor) { return cursor.pending != nullptr; }))
        return;

    if (FailPointInjection::hasAnyFailPointBeenRegistered())
        FailPointInjection::pauseFailPoint(FailPoints::time_series_rollup_pause_before_publish);

    bool written = false;
    for (auto & cursor : cursors)
    {
        if (cursor.pending && !cancelled)
            written |= read->lookup.tryPublish(cursor.block_range, cursor.pending);
        cursor.pending.reset();
    }
    releaseUnusedCachedColumns();
    if (written)
        ProfileEvents::increment(ProfileEvents::TimeSeriesRollupCacheWrites);
}

}
