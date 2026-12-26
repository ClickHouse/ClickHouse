#include <Storages/MergeTree/MergeTreeIndexPrefetch.h>

#include <Formats/MarkInCompressedFile.h>
#include <IO/ReadBuffer.h>
#include <Storages/MergeTree/IDataPartStorage.h>
#include <Storages/MergeTree/MergeTreeIOSettings.h>
#include <Storages/MergeTree/MergeTreeReaderStream.h>

#include <algorithm>
#include <utility>

namespace ProfileEvents
{
    extern const Event SkipIndexPrefetchesLimitReached;
}

namespace DB
{

IndexPrefetchSlot::IndexPrefetchSlot(IndexPrefetchSlot && other) noexcept
    : budget(std::exchange(other.budget, nullptr))
{
}

IndexPrefetchSlot & IndexPrefetchSlot::operator=(IndexPrefetchSlot && other) noexcept
{
    if (this != &other)
    {
        reset();
        budget = std::exchange(other.budget, nullptr);
    }
    return *this;
}

IndexPrefetchSlot::~IndexPrefetchSlot()
{
    reset();
}

void IndexPrefetchSlot::reset()
{
    if (auto * acquired_from = std::exchange(budget, nullptr))
        acquired_from->release();
}

IndexPrefetchSlot IndexPrefetchBudget::tryAcquire(size_t share)
{
    const size_t max_in_flight = limit / std::max<size_t>(share, 1);
    if (in_flight.fetch_add(1, std::memory_order_relaxed) >= max_in_flight && limit)
    {
        in_flight.fetch_sub(1, std::memory_order_relaxed);
        ProfileEvents::increment(ProfileEvents::SkipIndexPrefetchesLimitReached);
        return {};
    }

    return IndexPrefetchSlot(*this);
}

void IndexPrefetchBudget::release()
{
    in_flight.fetch_sub(1, std::memory_order_relaxed);
}

bool canPrefetchIndex(const IndexPrefetchBudget * budget, const MergeTreeReaderSettings & settings, const IDataPartStorage & part_storage)
{
    if (!budget)
        return false;

    const auto & read_settings = settings.read_settings;
    if (part_storage.isStoredOnRemoteDisk())
        return read_settings.remote_fs_settings.method == RemoteFSReadMethod::threadpool && read_settings.remote_fs_settings.prefetch;

    return read_settings.local_fs_settings.prefetch;
}

size_t getIndexMinBytesForSeek(const MergeTreeReaderSettings & settings, const IDataPartStorage & part_storage)
{
    if (!part_storage.isStoredOnRemoteDisk())
        return 0;

    return std::min<size_t>(settings.read_settings.remote_fs_settings.min_bytes_for_seek, INDEX_MAX_READ_ON_BYTES);
}

IndexStreamsWindow::IndexStreamsWindow(
    StreamFactory make_stream_,
    size_t window_,
    IndexPrefetchBudget * budget_,
    ProfileEvents::Event prefetch_event_,
    Priority priority_,
    size_t min_bytes_for_seek_,
    MergeTreeReaderStream * first_stream)
    : make_stream(std::move(make_stream_))
    , window(budget_ && window_ > 1 ? window_ : 1)
    , budget(window > 1 ? budget_ : nullptr)
    , prefetch_event(prefetch_event_)
    , priority(priority_)
    , min_bytes_for_seek(min_bytes_for_seek_)
{
    /// No reallocation, so the indexes and the streams stay valid.
    streams.reserve(window);
    if (first_stream)
        streams.emplace_back().stream = first_stream;
}

IndexStreamsWindow::~IndexStreamsWindow() = default;

bool IndexStreamsWindow::hasFreeStream() const
{
    if (!budget)
        return false;

    return streams.size() < window || std::ranges::any_of(streams, [](const auto & stream) { return !stream.offset; });
}

std::optional<size_t> IndexStreamsWindow::findStream(const std::function<bool(UInt64)> & is_wanted, std::optional<size_t> excluded)
{
    auto is_free = [&](size_t i) { return i != excluded && !streams[i].offset; };

    if (last_used && is_free(*last_used))
        return last_used;

    for (size_t i = 0; i < streams.size(); ++i)
    {
        if (is_free(i))
            return i;
    }

    if (streams.size() < window)
    {
        auto & entry = streams.emplace_back();
        entry.holder = make_stream();
        entry.stream = entry.holder.get();
        return streams.size() - 1;
    }

    if (!is_wanted)
        return std::nullopt;

    /// Nobody asks for the offset of this read in flight anymore, so it is wasted.
    for (size_t i = 0; i < streams.size(); ++i)
    {
        if (i != excluded && !is_wanted(*streams[i].offset))
        {
            streams[i].offset.reset();
            streams[i].slot.reset();
            return i;
        }
    }

    return std::nullopt;
}

void IndexStreamsWindow::startPrefetches(
    const std::vector<UInt64> & offsets,
    const std::function<bool(UInt64)> & is_wanted,
    std::optional<size_t> excluded,
    size_t share,
    std::optional<UInt64> previous)
{
    if (!budget)
        return;

    for (UInt64 offset : offsets)
    {
        /// `get` hands out the stream of the previous offset for this one: it continues its request, a prefetch would open one more.
        const bool reached_by_reading_on = previous && *previous < offset && offset - *previous < min_bytes_for_seek;
        previous = offset;
        if (reached_by_reading_on)
            continue;

        if (std::ranges::any_of(streams, [&](const auto & stream) { return stream.offset == offset; }))
            continue;

        auto slot = budget->tryAcquire(share);
        if (!slot)
            return;

        auto index = findStream(is_wanted, excluded);
        if (!index)
            return;

        auto & entry = streams[*index];
        entry.stream->seekToMark(MarkInCompressedFile{offset, 0});
        entry.stream->getDataBuffer()->prefetch(priority);
        entry.offset = offset;
        entry.slot = std::move(slot);
        ProfileEvents::increment(prefetch_event);
    }
}

void IndexStreamsWindow::prefetch(const std::vector<UInt64> & offsets, size_t share)
{
    startPrefetches(offsets, /*is_wanted=*/ {}, /*excluded=*/ std::nullopt, share, /*previous=*/ std::nullopt);
}

MergeTreeReaderStream & IndexStreamsWindow::get(UInt64 offset, const std::vector<UInt64> & upcoming)
{
    auto is_wanted = [&](UInt64 wanted) { return wanted == offset || std::ranges::find(upcoming, wanted) != upcoming.end(); };

    auto prefetched = std::ranges::find(streams, std::optional<UInt64>(offset), &Stream::offset);
    std::optional<size_t> index;

    if (prefetched != streams.end())
        index = prefetched - streams.begin();
    else
        index = findStream(is_wanted, /*excluded=*/ std::nullopt);

    /// Every stream waits for a wanted offset: the read of the first one is dropped.
    if (!index)
        index = 0;

    auto & entry = streams[*index];
    entry.offset.reset();
    entry.slot.reset();

    /// A no-op for the stream that prefetched `offset`, so the read consumes the prefetched buffer.
    entry.stream->seekToMark(MarkInCompressedFile{offset, 0});
    last_used = index;

    startPrefetches(upcoming, is_wanted, index, /*share=*/ 1, /*previous=*/ offset);
    return *entry.stream;
}

}
