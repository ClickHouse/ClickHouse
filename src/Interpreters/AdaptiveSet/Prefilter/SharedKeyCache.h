#pragma once

#include <Interpreters/AdaptiveSet/BufferedKeys.h>
#include <Interpreters/AdaptiveSet/Prefilter/SharedKeyCachePolicy.h>
#include <base/defines.h>
#include <base/unaligned.h>
#include <Common/HashTable/Hash.h>
#include <Common/Logger.h>
#include <Common/PODArray.h>
#include <Common/SharedMutex.h>
#include <Common/logger_useful.h>

#include <atomic>
#include <bit>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <type_traits>
#include <utility>


namespace DB
{

/// Caches fingerprints that the streams of one build have already sent to their buckets. A hit lets
/// any stream drop a repeat. A miss can only leave an extra copy for the final build to remove.
///
/// A stream takes a `Reader` for one append and offers its sample after releasing the reader.
/// Each sample belongs to one generation, even when one table replaces another.
/// Samples decide when to enable, replace or retire the table. Wide keys point into the buckets, so
/// the caller must call `finish` before releasing any bucket, including on a spill.
template <typename Key, typename Hashes>
class SharedKeyCache
{
    using Buffered = BufferedKeys<Key, Hashes>;
    static constexpr bool indirect = sizeof(Key) > sizeof(UInt64);
    using Cell = std::conditional_t<indirect, const char *, Key>;

    using Policy = SharedKeyCachePolicy<Key, Cell, tracks_bounds<Key, Hashes>>;
    using Mode = typename Policy::Mode;
    using Action = typename Policy::Action;
    static constexpr size_t capacity = Policy::capacity;

public:
    using Sample = typename Policy::Sample;

    SharedKeyCache(size_t num_streams_, LoggerPtr log_)
        : num_streams(num_streams_)
        , log(std::move(log_))
    {
    }

    [[nodiscard]] size_t allocatedBytes() const { return allocated.load(std::memory_order_relaxed); }

private:
    /// Readers use the active flag to skip the lock while the cache is off. The generation also
    /// identifies samples from readers that released the lock before a table change.
    struct State
    {
        UInt32 generation = 0;
        bool active = false;
    };

    /// A bitmap holds one bit per key in the sampled range. A hash table holds the fingerprint
    /// or a pointer to its bytes in a bucket. Only the table for repeated keys needs admission tags.
    class Table
    {
    public:
        explicit Table(const typename Policy::Plan & plan)
            : mode(plan.mode)
            , base(plan.base)
        {
            if (mode == Mode::Bitmap)
                bitmap.resize_exact(plan.words);
            else
            {
                cells.resize_exact(capacity);
                if (mode == Mode::Repeated)
                    tags.resize_exact(capacity);
            }
        }

        [[nodiscard]] size_t allocatedBytes() const
        {
            return cells.allocated_bytes() + tags.allocated_bytes() + bitmap.allocated_bytes();
        }

        [[nodiscard]] bool isFilling() const
        {
            return mode != Mode::Bitmap && occupied.load(std::memory_order_relaxed) < Policy::max_keys;
        }

        /// Concurrent stores to the same cell can overestimate occupancy.
        void addInserts(size_t inserted) { occupied.fetch_add(inserted, std::memory_order_relaxed); }

        /// Returns true if the key is already buffered or this call buffers and admits it.
        /// The caller passes the batch's `isFilling` result and counts new cells in `inserted`.
        ALWAYS_INLINE bool findOrInsert(UInt64 hash, Key key, typename Buffered::Sink & sink, bool filling, size_t & inserted)
        {
            if constexpr (tracks_bounds<Key, Hashes>)
            {
                if (!filling && mode == Mode::Bitmap)
                    return probeBitmap(hash, key, sink);
            }

            /// Zero marks an empty cell for inline keys, so it has a separate flag.
            if (!indirect && key == Key{}) [[unlikely]]
            {
                if (!has_zero.load(std::memory_order_relaxed))
                {
                    sink.add(hash, key);
                    has_zero.store(true, std::memory_order_relaxed);
                }
                return true;
            }

            /// Bounds the cost of a miss even when many keys share the same hash.
            const size_t home = topHashBits(hash, std::countr_zero(capacity));
            for (size_t i = 0; i < Policy::max_probes; ++i)
            {
                std::atomic_ref<Cell> cell(cells[(home + i) & (capacity - 1)]);
                const Cell value = cell.load(indirect ? std::memory_order_acquire : std::memory_order_relaxed);
                if (!value)
                {
                    if (!filling || !admit(home, hash))
                        break;

                    /// Publish only after the append succeeds. Concurrent stores can evict each other,
                    /// but both keys are already buffered. Only a pointer must publish the bytes it names.
                    const char * place = sink.add(hash, key);
                    if constexpr (indirect)
                        cell.store(place, std::memory_order_release);
                    else
                        cell.store(key, std::memory_order_relaxed);
                    ++inserted;
                    return true;
                }
                if constexpr (indirect)
                {
                    if (unalignedLoad<Key>(value) == key)
                        return true;
                }
                else if (value == key)
                    return true;
            }
            return false;
        }

        const Mode mode;

    private:
        /// Keys outside the sampled range go to their buckets as usual.
        ALWAYS_INLINE bool probeBitmap(UInt64 hash, Key key, typename Buffered::Sink & sink)
        {
            if (key < base || (key - base) / 64 >= bitmap.size())
                return false;
            const UInt64 offset = key - base;
            std::atomic_ref<UInt64> word(bitmap[offset / 64]);
            const UInt64 bit = UInt64{1} << (offset % 64);
            if (!(word.load(std::memory_order_relaxed) & bit))
            {
                sink.add(hash, key);
                word.fetch_or(bit, std::memory_order_relaxed);
            }
            return true;
        }

        /// A tag match admits a key, never discards it. Two streams can replace each other's
        /// tags or admit a key early. The cells still compare the whole fingerprint.
        ALWAYS_INLINE bool admit(size_t home, UInt64 hash)
        {
            if (mode != Mode::Repeated)
                return true;
            std::atomic_ref<UInt8> previous(tags[home]);
            const UInt8 tag = Policy::tag(hash);
            if (previous.load(std::memory_order_relaxed) == tag)
                return true;
            previous.store(tag, std::memory_order_relaxed);
            return false;
        }

        PODArray<Cell, 4096, Allocator<true>> cells;
        PODArray<UInt8, 4096, Allocator<true>> tags;
        PODArray<UInt64, 4096, Allocator<true>> bitmap;
        const UInt64 base;
        std::atomic<size_t> occupied{0};
        std::atomic<bool> has_zero{false};
    };

    /// A routing batch reads the occupancy once and reports its inserts at the end.
    /// - A bitmap or a full table samples hits and misses. The rejected keys alone can fit even
    ///   when a fresh cache would lose most of the hits.
    /// - A table admitting every key gets time to fill before the first sample.
    /// - A table admitting only repeats may never fill. Counting rejections alone lets it retire
    ///   when the repeats disappear, without replaying the lookups while it fills.
    class Batch
    {
    public:
        Batch(Table * table_, Sample & sample_)
            : table(table_)
            , sample(sample_)
            , filling(table && table->isFilling())
            , count_only(filling && table->mode == Mode::Repeated)
        {
        }

        /// Returns true if the cache handled the key. The caller buffers every other key.
        ALWAYS_INLINE bool findOrInsert(UInt64 hash, Key key, typename Buffered::Sink & sink)
        {
            if (!filling)
            {
                sample.add(hash, key);
                if (!table)
                    return false;
            }
            else if (count_only)
                ++unsampled_lookups;

            if (table->findOrInsert(hash, key, sink, filling, inserted))
                return true;

            ++rejections;
            return false;
        }

        void finish()
        {
            sample.count += unsampled_lookups;
            if (!filling || count_only)
                sample.rejections += rejections;

            if (inserted)
                table->addInserts(inserted);
        }

    private:
        Table * const table;
        Sample & sample;
        const bool filling;
        const bool count_only;
        size_t unsampled_lookups = 0;
        size_t rejections = 0;
        size_t inserted = 0;
    };

public:
    /// Checks for activation before each batch so a stream can drop repeats in the rest of a large
    /// block. Once acquired, the shared lock keeps the table and its keys alive until the append ends.
    class Reader
    {
    public:
        Reader(SharedKeyCache & cache_, Sample & sample_)
            : cache(cache_), lock(cache.table_mutex, std::defer_lock), sample(sample_)
        {
        }

        [[nodiscard]] ALWAYS_INLINE Batch startBatch() &
        {
            if (!lock.owns_lock())
            {
                auto current = cache.state.load(std::memory_order_relaxed);
                if (current.active)
                {
                    /// Another stream can replace or retire the table before this reader locks it.
                    lock.lock();
                    current = cache.state.load(std::memory_order_relaxed);
                }
                sample.startBatch(current.generation);
            }
            return Batch(lock.owns_lock() ? cache.table.get() : nullptr, sample);
        }

    private:
        SharedKeyCache & cache;
        std::shared_lock<SharedMutex> lock;
        Sample & sample;
    };

    /// The caller holds no reader lock. Only a table change has to wait for other readers.
    void mergeSample(Sample & part)
    {
        if (part.count < Policy::min_batch)
            return;

        std::lock_guard lock(sample_mutex);
        const auto current = state.load(std::memory_order_relaxed);
        if (finished || part.generation != current.generation)
            return;

        if (!window)
            window = std::make_unique<Policy>();
        window->merge(part);
        const auto [action, plan] = window->decide(current.active, num_streams);
        if (action == Action::KeepSampling)
            return;

        auto sample = std::move(window);
        if (action == Action::StartNewWindow)
            return;

        changeTable(plan);
        if (plan.mode != Mode::None)
            LOG_TRACE(
                log, "Enabled shared key cache after {} lookups, {} bytes, {}",
                sample->lookups(), allocatedBytes(),
                plan.mode == Mode::Bitmap ? "bitmap" : plan.mode == Mode::Repeated ? "repeated keys" : "all keys");
        else
            LOG_TRACE(log, "Retired shared key cache after rejecting {} of {} keys", sample->rejected(), sample->lookups());
    }

    /// Waits for readers before a spill or the final build can drain buckets. A stream that reports
    /// its sample after this point cannot restart the cache.
    void finish()
    {
        std::lock_guard sample_lock(sample_mutex);
        finished = true;
        window.reset();
        changeTable({});
    }

private:
    /// The caller holds `sample_mutex`. Frees the old table before allocating its replacement so
    /// the build never needs space for both tables.
    void changeTable(const typename Policy::Plan & plan)
    {
        std::lock_guard table_lock(table_mutex);
        allocated.store(0, std::memory_order_relaxed);
        table.reset();
        if (plan.mode != Mode::None)
        {
            table = std::make_unique<Table>(plan);
            allocated.store(table->allocatedBytes(), std::memory_order_relaxed);
        }
        const auto generation = state.load(std::memory_order_relaxed).generation;
        state.store({generation + 1, table != nullptr}, std::memory_order_relaxed);
    }

    const size_t num_streams;
    const LoggerPtr log;

    /// Merging samples and probing the table can run concurrently. Changing the table takes both
    /// locks exclusively in this order.
    std::mutex sample_mutex;
    std::unique_ptr<Policy> window;
    bool finished = false;
    SharedMutex table_mutex;
    std::atomic<State> state{};
    std::atomic<size_t> allocated{0};
    std::unique_ptr<Table> table;
};

}
