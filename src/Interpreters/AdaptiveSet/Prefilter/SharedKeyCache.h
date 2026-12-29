#pragma once

#include <Interpreters/AdaptiveSet/BufferedKeys.h>
#include <Interpreters/AdaptiveSet/Utils/DistinctKeyEstimator.h>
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
/// A stream takes a `Reader` for one append and offers its sample to `mergeSample` after the append.
/// Samples decide when to enable, replace or retire the table. Wide keys point into the buckets, so
/// the caller must call `finish` before releasing any bucket, including on a spill.
template <typename Key, typename Hashes>
class SharedKeyCache
{
    using Buffered = BufferedKeys<Key, Hashes>;
    static constexpr bool indirect = sizeof(Key) > sizeof(UInt64);
    using Cell = std::conditional_t<indirect, const char *, Key>;

    static constexpr size_t bytes = 16 << 20;
    static constexpr size_t capacity = bytes / sizeof(Cell);
    static_assert(std::has_single_bit(capacity));

    /// The cache keeps most cells empty so that a miss usually ends in a few probes.
    static constexpr size_t max_keys = capacity * 3 / 8;

    /// Merging costs the same for any number of keys. Each stream reports at least this many.
    static constexpr size_t min_batch = 32768;

    enum class State
    {
        Inactive,
        Active,
        Finished,
    };

public:
    SharedKeyCache(size_t num_streams, LoggerPtr log_)
        : min_refresh_keys(num_streams * min_batch)
        , log(std::move(log_))
    {
    }

    [[nodiscard]] size_t allocatedBytes() const { return state.load(std::memory_order_relaxed) == State::Active ? bytes : 0; }

    /// Each stream samples the keys that pass its local filters. A full cache counts both hits and
    /// rejections. The rejected keys alone can fit even when a fresh cache would lose most of the hits.
    class Sample
    {
        friend class SharedKeyCache;

        /// A stream starts a new sample when the cache turns on or off.
        void startBatch(bool active)
        {
            if (with_cache != active)
                reset(active);
        }

        ALWAYS_INLINE void add(UInt64 hash)
        {
            estimator.add(hash);
            ++count;
        }

        void merge(Sample & part)
        {
            chassert(!count || with_cache == part.with_cache);
            with_cache = part.with_cache;
            estimator.merge(part.estimator);
            count += part.count;
            buffered += part.buffered;
            part.reset(with_cache);
        }

        void reset(bool active)
        {
            *this = {};
            with_cache = active;
        }

        enum class Action
        {
            KeepSampling,
            StartNewWindow,
            Enable,
            Retire,
        };

        /// Considers enabling the cache once the streams together have buffered as many bytes of
        /// fingerprints as the cache would occupy. Waiting for a sample per stream would let the
        /// buffers grow with the stream count.
        ///
        /// Before replacing or retiring a full cache, also waits for at least `min_batch` keys per
        /// stream on average. A cycle of one million keys can contain long runs of misses even when
        /// most keys hit.
        [[nodiscard]] Action decide(size_t min_refresh_keys_) const
        {
            if (count < bytes / sizeof(Key) || (with_cache && count < min_refresh_keys_))
                return Action::KeepSampling;

            /// A fresh cache pays when the range fits, each key occurs at least four times on average
            /// and the streams buffer more keys than it would take to fill the cache once.
            const size_t distinct = estimator.getEstimate();
            if (distinct && distinct <= max_keys)
            {
                if (count < 4 * distinct)
                    return Action::KeepSampling;
                if (buffered > distinct)
                    return Action::Enable;
            }
            if (with_cache && buffered > 3 * count / 4)
                return Action::Retire;
            return Action::StartNewWindow;
        }

        bool with_cache = false;
        size_t count = 0;
        size_t buffered = 0;
        DistinctKeyEstimator estimator{};
    };

private:
    /// Each atomic cell holds a whole fingerprint or, for wider keys, a pointer to its bytes in a bucket.
    struct Table
    {
        Table() : cells(capacity) {}

        PODArray<Cell, 4096, Allocator<true>> cells;
        std::atomic<size_t> occupied{0};
        std::atomic<bool> has_zero{false};
    };

    /// One chunk takes a single snapshot of the occupancy and counts its own stores. While the cache
    /// fills, new keys need buffering anyway, so only an absent or full cache collects a sample.
    class Batch
    {
    public:
        Batch(Table * table_, Sample & sample_)
            : table(table_)
            , sample(sample_)
            , filling(table && table->occupied.load(std::memory_order_relaxed) < max_keys)
        {
        }

        /// Returns true if the cache handled the key. The caller buffers every other key.
        ALWAYS_INLINE bool findOrInsert(UInt64 hash, Key key, typename Buffered::Sink & sink)
        {
            if (!filling)
                sample.add(hash);
            if (table && probe(hash, key, sink))
                return true;
            if (!filling)
                ++sample.buffered;
            return false;
        }

        /// Concurrent stores to the same cell can overestimate occupancy.
        void finish()
        {
            if (inserted)
                table->occupied.fetch_add(inserted, std::memory_order_relaxed);
        }

    private:
        /// Returns true when the key is already buffered or this call buffers and admits it. Zero
        /// marks an empty cell for inline keys, so it has a separate flag.
        ALWAYS_INLINE bool probe(UInt64 hash, Key key, typename Buffered::Sink & sink)
        {
            if (!indirect && key == Key{}) [[unlikely]]
            {
                if (!table->has_zero.load(std::memory_order_relaxed))
                {
                    sink.add(hash, key);
                    table->has_zero.store(true, std::memory_order_relaxed);
                }
                return true;
            }

            /// Bounds the cost of a miss even when many keys share the same hash.
            constexpr size_t max_probes = 16;
            const size_t home = topHashBits(hash, std::countr_zero(capacity));
            for (size_t i = 0; i < max_probes; ++i)
            {
                std::atomic_ref<Cell> cell(table->cells[(home + i) & (capacity - 1)]);
                const Cell value = cell.load(indirect ? std::memory_order_acquire : std::memory_order_relaxed);
                if (!value)
                {
                    if (!filling)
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

        Table * const table;
        Sample & sample;
        const bool filling;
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

        [[nodiscard]] Batch startBatch() &
        {
            if (!lock.owns_lock() && cache.state.load(std::memory_order_relaxed) == State::Active)
                lock.lock();

            /// Another stream can retire the table before this reader acquires the lock.
            auto * active_table = lock.owns_lock() ? cache.table.get() : nullptr;
            sample.startBatch(active_table != nullptr);
            return Batch(active_table, sample);
        }

    private:
        SharedKeyCache & cache;
        std::shared_lock<SharedMutex> lock;
        Sample & sample;
    };

    /// Merges a ready sample after releasing the reader and before appending the next block. Even
    /// one unreported block per stream can hold many times the number of keys that fill the cache.
    void mergeSample(Sample & part)
    {
        if (part.count < min_batch)
            return;
        std::lock_guard lock(sample_mutex);

        /// The cache may have turned on or off since this stream last appended keys.
        const auto current = state.load(std::memory_order_relaxed);
        if (current == State::Finished || part.with_cache != (current == State::Active))
            return;

        if (!window)
            window = std::make_unique<Sample>();
        window->merge(part);
        const auto action = window->decide(min_refresh_keys);
        if (action == Sample::Action::KeepSampling)
            return;

        auto sample = std::move(window);
        if (action == Sample::Action::StartNewWindow)
            return;

        std::lock_guard table_lock(table_mutex);
        state.store(State::Inactive, std::memory_order_relaxed);
        table.reset();
        if (action == Sample::Action::Enable)
        {
            table = std::make_unique<Table>();
            state.store(State::Active, std::memory_order_relaxed);
            LOG_TRACE(
                log, "Enabled shared key cache with {} buffered keys, about {} distinct", sample->buffered, sample->estimator.getEstimate());
        }
        else
            LOG_TRACE(log, "Retired shared key cache after buffering {} of {} keys", sample->buffered, sample->count);
    }

    /// Waits for readers before a spill or the final build can drain buckets. A stream that reports
    /// its sample after this point cannot restart the cache.
    void finish()
    {
        std::lock_guard sample_lock(sample_mutex);
        std::lock_guard table_lock(table_mutex);
        state.store(State::Finished, std::memory_order_relaxed);
        window.reset();
        table.reset();
    }

private:
    const size_t min_refresh_keys;
    const LoggerPtr log;

    /// Merging samples and probing the table can run concurrently. Changing the table takes both
    /// locks exclusively in this order. The state lets readers and memory reports skip both locks
    /// while the cache is off.
    std::mutex sample_mutex;
    std::unique_ptr<Sample> window;
    SharedMutex table_mutex;
    std::atomic<State> state{State::Inactive};
    std::unique_ptr<Table> table;
};

}
