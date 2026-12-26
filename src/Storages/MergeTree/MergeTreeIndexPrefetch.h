#pragma once

#include <Common/Priority.h>
#include <Common/ProfileEvents.h>
#include <base/types.h>

#include <atomic>
#include <functional>
#include <memory>
#include <optional>
#include <vector>

namespace DB
{

class IDataPartStorage;
class MergeTreeReaderStream;
struct MergeTreeReaderSettings;
class IndexPrefetchBudget;

/// One prefetch counted in an `IndexPrefetchBudget`, given back on destruction. Empty if the budget refused it.
class IndexPrefetchSlot
{
public:
    IndexPrefetchSlot() = default;
    IndexPrefetchSlot(IndexPrefetchSlot && other) noexcept;
    IndexPrefetchSlot & operator=(IndexPrefetchSlot && other) noexcept;
    ~IndexPrefetchSlot();

    explicit operator bool() const { return budget != nullptr; }
    void reset();

private:
    friend class IndexPrefetchBudget;
    explicit IndexPrefetchSlot(IndexPrefetchBudget & budget_) : budget(&budget_) {}

    IndexPrefetchBudget * budget = nullptr;
};

/// Bounds the index prefetches of one reading step that are issued and not yet consumed.
/// It exists only with `use_skip_indexes_prefetch` on data read: no budget means no index prefetch.
class IndexPrefetchBudget
{
public:
    /// `limit` is `filesystem_prefetches_limit`, 0 means no limit.
    explicit IndexPrefetchBudget(size_t limit_) : limit(limit_) {}

    /// Empty when `limit / share` prefetches are in flight: a share of 2 leaves half of the limit to others.
    IndexPrefetchSlot tryAcquire(size_t share);

private:
    friend class IndexPrefetchSlot;
    void release();

    const size_t limit;
    std::atomic<size_t> in_flight = 0;
};

using IndexPrefetchBudgetPtr = std::shared_ptr<IndexPrefetchBudget>;

/// The share of the look-ahead of the read pool: at most half of the budget, so parts far ahead cannot starve the analysis in progress.
constexpr size_t INDEX_LOOK_AHEAD_PREFETCH_SHARE = 2;

/// Whether index data of a part may be prefetched: there is a budget, and the part is read asynchronously with prefetch,
/// as `MergeTreeReaderWide` requires for its columns.
bool canPrefetchIndex(const IndexPrefetchBudget * budget, const MergeTreeReaderSettings & settings, const IDataPartStorage & part_storage);

/// The farthest the stream of an item reads on to the next one instead of a prefetch on another stream: reading through
/// a longer gap takes more than the request it saves, whose latency the prefetch hides.
constexpr size_t INDEX_MAX_READ_ON_BYTES = 1024 * 1024;

/// How far ahead a stream of the part reaches the next item by reading on, without a new request: the
/// `remote_read_min_bytes_for_seek` of the reads of object storage, at most `INDEX_MAX_READ_ON_BYTES`, 0 on a local disk.
size_t getIndexMinBytesForSeek(const MergeTreeReaderSettings & settings, const IDataPartStorage & part_storage);

/// Reads the items of one index substream of a part, identified by their offsets in the file, through up to `window`
/// streams: while one item is read, the next ones are prefetched on the other streams. An item that starts less than
/// `min_bytes_for_seek` after the one before it is not prefetched: the stream of that one reads on to it. Without a budget
/// or with a window of 1 there is one stream and no prefetch. A stream returned by `get` is valid until the next call.
class IndexStreamsWindow
{
public:
    using StreamFactory = std::function<std::unique_ptr<MergeTreeReaderStream>()>;

    /// `first_stream`, if set, is the first stream of the window, owned by the caller.
    IndexStreamsWindow(
        StreamFactory make_stream_,
        size_t window_,
        IndexPrefetchBudget * budget_,
        ProfileEvents::Event prefetch_event_,
        Priority priority_,
        size_t min_bytes_for_seek_,
        MergeTreeReaderStream * first_stream);

    ~IndexStreamsWindow();

    bool canPrefetch() const { return budget != nullptr; }
    size_t size() const { return window; }
    /// Whether `prefetch` would find a stream for one more offset.
    bool hasFreeStream() const;

    /// Starts reads at `offsets`, in this order, on the streams without a read in flight. Offsets in flight are skipped,
    /// as are those that the stream of the offset before reaches by reading on.
    void prefetch(const std::vector<UInt64> & offsets, size_t share);

    /// Returns a stream at `offset`, using its prefetch if any, and prefetches `upcoming`, dropping prefetches of other offsets if needed.
    MergeTreeReaderStream & get(UInt64 offset, const std::vector<UInt64> & upcoming);

private:
    struct Stream
    {
        MergeTreeReaderStream * stream = nullptr;
        std::unique_ptr<MergeTreeReaderStream> holder;
        /// The offset of the prefetch in flight.
        std::optional<UInt64> offset;
        IndexPrefetchSlot slot;
    };

    /// A stream to read at a new offset, `nullopt` if there is none. `is_wanted` tells which reads in flight to keep.
    std::optional<size_t> findStream(const std::function<bool(UInt64)> & is_wanted, std::optional<size_t> excluded);
    /// `previous` is the offset read before the first of `offsets`, if any.
    void startPrefetches(
        const std::vector<UInt64> & offsets,
        const std::function<bool(UInt64)> & is_wanted,
        std::optional<size_t> excluded,
        size_t share,
        std::optional<UInt64> previous);

    const StreamFactory make_stream;
    const size_t window;
    IndexPrefetchBudget * const budget;
    const ProfileEvents::Event prefetch_event;
    const Priority priority;
    const size_t min_bytes_for_seek;

    std::vector<Stream> streams;
    /// The stream returned by the last `get`: the first choice for the next read, which may continue its request.
    std::optional<size_t> last_used;
};

}
