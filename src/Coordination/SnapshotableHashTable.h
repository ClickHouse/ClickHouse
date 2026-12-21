#pragma once
#include <Common/HashTable/HashMap.h>
#include <Common/HashTable/Prefetching.h>
#include <Common/ArenaUtils.h>
#include <Common/CacheLine.h>
#include <Coordination/ParallelScatter.h>
#include <Common/AllocatorWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <base/sanitizer_defs.h>
#include <base/scope_guard.h>
#include <algorithm>
#include <atomic>
#include <cstdint>
#include <iterator>
#include <list>
#include <memory>
#include <vector>

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

template<typename V>
struct ListNode
{
    struct Tombstone
    {
        uint32_t free_key : 1;
        /// 0 = live; otherwise the version at which the element was superseded or erased.
        uint32_t invalidated_by : 31;
    };
    static_assert(std::is_trivially_copyable_v<Tombstone>);
    static_assert(std::atomic<Tombstone>::is_always_lock_free);

    static constexpr uint32_t MAX_VERSION = (1u << 31) - 1;

    std::string_view key;
    V value;

    /// Creation version; immutable once published.
    uint32_t version{0};
    std::atomic<Tombstone> tombstone{};

    ListNode(std::string_view key_, V value_)
        : key(key_)
        , value(std::move(value_))
    {
    }

    ListNode(ListNode && other) noexcept
        : key(other.key)
        , value(std::move(other.value))
        , version(other.version)
        , tombstone(other.tombstone.load(std::memory_order_relaxed))
    {
    }

    ListNode copyFromSnapshotNode()
    {
        return ListNode{key, value.copyFromSnapshotNode()};
    }

    [[nodiscard]] bool isActiveInMap() const
    {
        return tombstone.load(std::memory_order_relaxed).invalidated_by == 0;
    }

    void invalidate(const uint32_t invalidated_by, const bool free_key)
    {
        Tombstone cur = tombstone.load(std::memory_order_relaxed);
        chassert(cur.invalidated_by == 0);
        chassert(invalidated_by != 0 && invalidated_by <= MAX_VERSION);
        cur.free_key = free_key;
        cur.invalidated_by = invalidated_by;
        tombstone.store(cur, std::memory_order_relaxed);
    }

    [[nodiscard]] bool getFreeKey() const
    {
        return tombstone.load(std::memory_order_relaxed).free_key;
    }
};

template <class V>
class SnapshotableHashTable
{
private:
    struct GlobalArena
    {
        char * alloc(const size_t size)
        {
            return new char[size];
        }

        void free(const char * ptr, size_t /*size*/)
        {
            delete [] ptr;
        }
    };

    using ListElem = ListNode<V>;
    using List = std::list<ListElem>;
    using Mapped = typename List::iterator;

    /// `HashMap` with the access to the cells that `insertBatchesParallel` needs. It also gives the home
    /// cell of a hash: the cell where the lookup of a key with this hash starts. (With linear probing, a key
    /// can also be in a later cell.) A thin subclass, because `buf`, `grower` and the `Cell::State` base of
    /// `HashTable` are protected.
    struct IndexMap : public HashMap<std::string_view, Mapped>
    {
        using Base = HashMap<std::string_view, Mapped>;
        using Cell = typename Base::cell_type;
        using Base::Base;

        /// The address of the home cell. Reads no memory of the cell.
        [[nodiscard]] const Cell * homeCellAddress(size_t hash_value) const
        {
            return &this->buf[this->grower.place(hash_value)];
        }

        /// The home cell, or `nullptr` if it is empty.
        [[nodiscard]] const Cell * homeCellIfNotEmpty(size_t hash_value) const
        {
            const auto * cell = &this->buf[this->grower.place(hash_value)];
            return cell->isZero(*this) ? nullptr : cell;
        }

        [[nodiscard]] size_t sizeDegreeForLoad() const { return this->grower.sizeDegree(); }
        [[nodiscard]] size_t placeForLoad(size_t hash_value) const { return this->grower.place(hash_value); }
        [[nodiscard]] bool wouldOverflowForLoad(size_t new_elements) const { return this->grower.overflow(this->m_size + new_elements); }

        enum class LoadEmplaceResult : uint8_t
        {
            Inserted,
            /// The key is in the table already.
            Duplicate,
            /// The probe sequence reached `cell_end`, or the key is the zero key (stored out of the cells).
            Deferred,
        };

        /// Linear probing, as in `emplace`, but only in the cells before `cell_end`. Does not change
        /// `m_size` (see `addSizeForLoad`) and never resizes, so several threads can call it at the
        /// same time for keys whose probe sequences start in disjoint ranges of cells.
        LoadEmplaceResult emplaceInRangeForLoad(std::string_view key, size_t hash_value, size_t cell_end, Mapped mapped)
        {
            /// The same probe sequence as `emplace`, which holds only for plain linear probing.
            using Grower = std::remove_cvref_t<decltype(this->grower)>;
            static_assert(Grower::performs_linear_probing_with_single_step && !GrowerWithRobinHood<Grower>);

            if (Cell::isZero(key, *this))
                return LoadEmplaceResult::Deferred;

            for (size_t place = this->grower.place(hash_value); place < cell_end; ++place)
            {
                Cell & cell = this->buf[place];
                if (cell.isZero(*this))
                {
                    new (&cell) Cell(key, *this);
                    cell.setHash(hash_value);
                    cell.getMapped() = mapped;
                    return LoadEmplaceResult::Inserted;
                }
                if (cell.keyEquals(key, hash_value, *this))
                    return LoadEmplaceResult::Duplicate;
            }
            return LoadEmplaceResult::Deferred;
        }

        void addSizeForLoad(size_t inserted) { this->m_size += inserted; }
    };

    List list;
    IndexMap map;
    /// Bumped once per issued read view.
    uint32_t current_version{0};
    /// Versions pinned by outstanding read views, ascending.
    std::vector<uint32_t> outstanding;
    /// Arena used for keys
    /// we don't use std::string because it uses 24 bytes (because of SSO)
    /// we want to always allocate the key on heap and use std::string_view to it
    GlobalArena arena;

    /// Superseded and erased elements, reclaimed once no view is outstanding.
    std::vector<Mapped> stale_nodes;

    std::atomic<uint64_t> approximate_data_size{0};

    enum OperationType
    {
        INSERT_OR_REPLACE = 0,
        ERASE = 1,
        UPDATE = 2,
        CLEAR = 3,
    };

    /// Update hash table approximate data size
    ///    op_type: operation type
    ///    key_size: key size
    ///    value_size: size of value to add
    ///    old_value_size: size of value to minus
    /// old_value_size=0 means there is no old value with the same key.
    void updateDataSize(OperationType op_type, uint64_t key_size, uint64_t value_size, uint64_t old_value_size, bool remove_old = true)
    {
        switch (op_type)
        {
            case INSERT_OR_REPLACE:
                approximate_data_size.fetch_add(key_size + value_size, std::memory_order_relaxed);
                if (remove_old && old_value_size != 0)
                    approximate_data_size.fetch_sub(key_size + old_value_size, std::memory_order_relaxed);
                break;
            case UPDATE:
                approximate_data_size.fetch_add(key_size + value_size, std::memory_order_relaxed);
                if (remove_old)
                    approximate_data_size.fetch_sub(key_size + old_value_size, std::memory_order_relaxed);
                break;
            case ERASE:
                if (remove_old)
                    approximate_data_size.fetch_sub(key_size + old_value_size, std::memory_order_relaxed);
                break;
            case CLEAR:
                approximate_data_size.store(0, std::memory_order_relaxed);
                break;
        }
    }

    bool mustCopyOnWrite(const ListElem & elem) const
    {
        return !outstanding.empty() && elem.version <= outstanding.back();
    }

    void insertOrReplace(std::string_view key, V value, bool owns_key)
    {
        size_t hash_value = map.hash(key);
        auto new_value_size = value.sizeInBytes();
        auto it = map.find(key, hash_value);
        uint64_t old_value_size = it == map.end() ? 0 : it->getMapped()->value.sizeInBytes();
        bool remove_old = true;

        if (it == map.end())
        {
            auto list_key = owns_key ? key : copyStringInArena(arena, key);
            ListElem elem{list_key, std::move(value)};
            elem.version = current_version;
            auto itr = list.insert(list.end(), std::move(elem));
            bool inserted = false;
            map.emplace(itr->key, it, inserted, hash_value);
            chassert(inserted);
            it->getMapped() = itr;
        }
        else
        {
            if (owns_key)
                arena.free(key.data(), key.size());

            auto list_itr = it->getMapped();
            if (mustCopyOnWrite(*list_itr))
            {
                ListElem elem{list_itr->key, std::move(value)};
                elem.version = current_version;
                chassert(current_version > outstanding.back());
                list_itr->invalidate(current_version, /*free_key=*/false);
                auto new_list_itr = list.insert(list.end(), std::move(elem));
                it->getMapped() = new_list_itr;
                stale_nodes.push_back(list_itr);

                remove_old = false;
            }
            else
            {
                list_itr->value = std::move(value);
            }
        }
        updateDataSize(INSERT_OR_REPLACE, key.size(), new_value_size, old_value_size, remove_old);
    }

    void checkCanLoad() const
    {
        if (!outstanding.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot load elements into a hash table that has an outstanding read view");
    }

    /// Adds the element `it`, which is in `list` already, to the index. If the key is in the index
    /// already, the indexed element takes the value of `it` and `it` is erased, as `insertOrReplace`
    /// does for a duplicate key. `approximate_data_size` must count `it` already.
    /// Returns false for a duplicate key.
    bool indexLoadedElement(Mapped it, size_t hash_value)
    {
        typename IndexMap::LookupResult map_it;
        bool inserted = false;
        map.emplace(it->key, map_it, inserted, hash_value);
        if (inserted)
        {
            map_it->getMapped() = it;
            return true;
        }

        auto old_it = map_it->getMapped();
        approximate_data_size.fetch_sub(it->key.size() + old_it->value.sizeInBytes(), std::memory_order_relaxed);
        old_it->value = std::move(it->value);
        arena.free(it->key.data(), it->key.size());
        list.erase(it);
        return false;
    }

public:

    using Node = V;
    using iterator = typename List::iterator;
    using const_iterator = typename List::const_iterator;
    using ValueUpdater = std::function<void(V & value)>;

    /// Lock-free MVCC-style snapshot of the container.
    class ReadView
    {
    public:
        class Iterator
        {
        public:
            const ListElem & operator*() const
            {
                chassert(pos != prefix_size);
                return *it;
            }

            Iterator & operator++()
            {
                chassert(pos != prefix_size);
                advanceToVisibleOrEnd();
                return *this;
            }

            bool operator==(std::default_sentinel_t) const { return pos == prefix_size; }

        private:
            friend class ReadView;

            Iterator(const typename List::const_iterator it_, const size_t prefix_size_, const uint32_t view_version_, const size_t node_count_)
                : prefix_size(prefix_size_)
                , view_version(view_version_)
                , node_count(node_count_)
                , it(it_)
            {
                if (pos == prefix_size)
                    return;
                if (isNodeVisible(*it))
                    nodes_observed = 1;
                else
                    advanceToVisibleOrEnd();
            }

            [[nodiscard]] bool isNodeVisible(const ListElem & node) const
            {
                chassert(node.version <= view_version);
                const auto tombstone = node.tombstone.load(std::memory_order_relaxed);
                return tombstone.invalidated_by == 0 || view_version < tombstone.invalidated_by;
            }

            void advanceToVisibleOrEnd()
            {
                while (++pos < prefix_size)
                {
                    ++it;
                    if (isNodeVisible(*it))
                    {
                        ++nodes_observed;
                        return;
                    }
                }
                chassert(nodes_observed == node_count);
            }

            const size_t prefix_size;
            const uint32_t view_version;
            const size_t node_count;

            typename List::const_iterator it;
            size_t pos = 0;
            size_t nodes_observed = 0;
        };

        ReadView(const ReadView &) = delete;

        [[nodiscard]] Iterator begin() const { return Iterator{first, prefix_size, pinned_version, node_count}; }
        [[nodiscard]] std::default_sentinel_t end() const { return {}; }

        [[nodiscard]] size_t prefixSize() const { return prefix_size; }
        [[nodiscard]] size_t nodeCount() const { return node_count; }
        [[nodiscard]] uint32_t version() const { return pinned_version; }

    private:
        friend class SnapshotableHashTable;

        ReadView(const uint32_t pinned_version_, const size_t prefix_size_, const size_t node_count_, const typename List::const_iterator first_)
            : pinned_version(pinned_version_)
            , prefix_size(prefix_size_)
            , node_count(node_count_)
            , first(first_)
        {
        }

        const uint32_t pinned_version;
        const size_t prefix_size;
        const size_t node_count;
        const typename List::const_iterator first;
    };

    ~SnapshotableHashTable()
    {
        clear();
    }

    std::pair<typename IndexMap::LookupResult, bool> insert(const std::string & key, V value)
    {
        size_t hash_value = map.hash(key);
        auto it = map.find(key, hash_value);

        if (!it)
        {
            auto value_size = value.sizeInBytes();
            ListElem elem{copyStringInArena(arena, key), std::move(value)};
            elem.version = current_version;
            auto itr = list.insert(list.end(), std::move(elem));
            bool inserted = false;
            map.emplace(itr->key, it, inserted, hash_value);
            chassert(inserted);

            it->getMapped() = itr;
            updateDataSize(INSERT_OR_REPLACE, key.size(), value_size, 0);
            return std::make_pair(it, true);
        }

        return std::make_pair(it, false);
    }

    void reserve(size_t node_num) { map.reserve(node_num); }

    void insertOrReplace(const std::string & key, V value)
    {
        insertOrReplace(key, std::move(value), /*owns_key*/ false);
    }

    struct KeyDeleter
    {
        void operator()(const char * key)
        {
            if (key)
                arena->free(key, size);
        }

        size_t size;
        GlobalArena * arena;
    };

    using KeyPtr = std::unique_ptr<char[], KeyDeleter>;

    KeyPtr allocateKey(size_t size)
    {
        return KeyPtr{new char[size], KeyDeleter{size, &arena}};
    }

    void insertOrReplace(KeyPtr key_data, size_t key_size, V value)
    {
        std::string_view key{key_data.release(), key_size};
        insertOrReplace(key, std::move(value), /*owns_key*/ true);
    }

    /// Loading a snapshot on several threads.
    ///
    /// The load threads parse the nodes into batches with `addToBatch`, each batch a range of
    /// consecutive nodes of the snapshot. Then `insertBatch` or `insertBatchesParallel` moves the
    /// elements into the table. The result is the same as `insertOrReplace` for each element, in the
    /// order of the batches: a key that is in the table already keeps its list position and takes the
    /// new value. The table must have no outstanding read view.

    using Element = ListElem;

    struct Batch
    {
        List list;
        /// `hashKey` of each element of `list`, in the same order.
        VectorWithMemoryTracking<size_t> hashes;
        /// Key size plus value size of the elements, as `approximate_data_size` counts them.
        uint64_t data_size = 0;

        Batch() = default;
        Batch(const Batch &) = delete;
        Batch & operator=(const Batch &) = delete;

        /// Frees the keys of the elements that did not go into a table, e.g. when the load failed.
        ~Batch()
        {
            for (auto & elem : list)
                GlobalArena{}.free(elem.key.data(), elem.key.size());
        }
    };

    [[nodiscard]] size_t hashKey(std::string_view key) const { return map.hash(key); }

    /// Appends an element to `batch` and takes the ownership of its key. Only reads the table, so
    /// several threads can call it at the same time for different batches.
    Element & addToBatch(Batch & batch, KeyPtr key, size_t key_size, V value, size_t hash_value) const
    {
        const uint64_t elem_data_size = key_size + value.sizeInBytes();
        auto & elem = batch.list.emplace_back(std::string_view{key.get(), key_size}, std::move(value));
        key.release();
        elem.version = current_version;
        batch.hashes.push_back(hash_value);
        batch.data_size += elem_data_size;
        return elem;
    }

    /// Moves the elements of `batch` into the table. Returns the number of duplicate keys.
    size_t insertBatch(Batch & batch)
    {
        checkCanLoad();
        if (batch.list.empty())
            return 0;
        chassert(batch.hashes.size() == batch.list.size());

        /// The iterators stay valid after the splice.
        auto it = batch.list.begin();
        list.splice(list.end(), batch.list);
        approximate_data_size.fetch_add(batch.data_size, std::memory_order_relaxed);
        batch.data_size = 0;

        size_t duplicates = 0;
        for (size_t hash_value : batch.hashes)
        {
            auto next = std::next(it);
            if (!indexLoadedElement(it, hash_value))
                ++duplicates;
            it = next;
        }
        batch.hashes.clear();
        return duplicates;
    }

    /// The same as `insertBatch` for each batch in order, but the index is built on several threads:
    /// the cells are split into ranges, and each range is filled by one thread.
    /// `run_parallel(num_jobs, job)` must call `job(i)` for each i in [0, num_jobs), possibly at the
    /// same time, wait for all of them, and rethrow the first exception.
    /// If it throws, elements can be in the list but not in the index: the table must be destroyed.
    template <typename RunParallel>
    size_t insertBatchesParallel(VectorWithMemoryTracking<Batch> & batches, size_t threads, RunParallel && run_parallel)
    {
        checkCanLoad();

        size_t total = 0;
        for (const auto & batch : batches)
        {
            chassert(batch.hashes.size() == batch.list.size());
            total += batch.list.size();
        }

        /// At least 2^15 cells in a range, and at most 2^16 ranges.
        static constexpr size_t min_range_size_degree = 15;
        static constexpr size_t max_num_ranges_degree = 16;
        /// Jobs per thread in the scatter and in the fill, so that one slow job does not leave the
        /// other threads idle.
        static constexpr size_t jobs_per_thread = 4;
        const size_t degree = map.sizeDegreeForLoad();
        /// A small input, or a table that would have to grow: insert serially.
        if (threads <= 1 || batches.size() <= 1 || total == 0 || degree <= min_range_size_degree || map.wouldOverflowForLoad(total))
        {
            size_t duplicates = 0;
            for (auto & batch : batches)
                duplicates += insertBatch(batch);
            return duplicates;
        }

        /// Split the cells into ranges. Each range is filled by one thread only, so no lock is needed.
        /// The table has 2^degree cells: make as many ranges as both limits allow. `degree` is more
        /// than `min_range_size_degree` here, so the subtraction does not wrap around.
        const size_t num_ranges_degree = std::min(degree - min_range_size_degree, max_num_ranges_degree);
        const size_t num_ranges = 1ULL << num_ranges_degree;
        /// A range has 2^range_size_degree cells, so the range of a cell is `place >> range_size_degree`.
        const size_t range_size_degree = degree - num_ranges_degree;
        const auto range_of = [&](size_t hash_value) { return map.placeForLoad(hash_value) >> range_size_degree; };

        /// Only the element: the hash is computed again in the fill, so that `items` and the hashes of the
        /// batches take 16 bytes per element together.
        using Item = Mapped;
        /// Sort the elements by the range of their home cell into `items`, so that the thread of a range
        /// finds its elements as one run. Inside a range they keep the order of the batches, so the
        /// copies of a key (which all have the same home cell) are seen in the order of the snapshot.
        /// Not initialized: the scatter constructs each item once. (`new Item[total]` would run the
        /// default constructor of the list iterator, which writes every item.)
        static_assert(std::is_trivially_destructible_v<Item>);
        AllocatorWithMemoryTracking<Item> item_allocator;
        Item * items = item_allocator.allocate(total);
        SCOPE_EXIT(item_allocator.deallocate(items, total));
        VectorWithMemoryTracking<size_t> range_begin;
        {
            /// The scatter works on units of consecutive batches, so that its table does not grow with
            /// the number of batches.
            const size_t num_units = std::min(batches.size(), threads * jobs_per_thread);
            const auto unit_batches = [&](size_t unit) { return ParallelScatter::slice(unit, num_units, batches.size()); };
            ParallelScatter scatter(num_units, num_ranges);

            /// Count the elements of each unit in each range.
            run_parallel(num_units, [&](size_t unit)
            {
                size_t * counts = scatter.counts(unit);
                const auto [batch_begin, batch_end] = unit_batches(unit);
                for (size_t batch_idx = batch_begin; batch_idx < batch_end; ++batch_idx)
                    for (size_t hash_value : batches[batch_idx].hashes)
                        ++counts[range_of(hash_value)];
            });

            /// Turn the counts into positions in `items`: range `r` is [range_begin[r], range_begin[r + 1]).
            range_begin = scatter.finishCounts();
            chassert(range_begin[num_ranges] == total);

            /// Write each element to the next position of its unit in its range.
            run_parallel(num_units, [&](size_t unit)
            {
                size_t * next_position = scatter.nextPositions(unit);
                const auto [batch_begin, batch_end] = unit_batches(unit);
                for (size_t batch_idx = batch_begin; batch_idx < batch_end; ++batch_idx)
                {
                    auto hash_it = batches[batch_idx].hashes.begin();
                    for (auto it = batches[batch_idx].list.begin(); it != batches[batch_idx].list.end(); ++it, ++hash_it)
                        std::construct_at(&items[next_position[range_of(*hash_it)]++], it);
                }
            });
        }

        /// Move the elements to the end of `list`, in the order of the batches. The iterators in `items`
        /// stay valid.
        for (auto & batch : batches)
        {
            list.splice(list.end(), batch.list);
            approximate_data_size.fetch_add(batch.data_size, std::memory_order_relaxed);
            batch.data_size = 0;
            decltype(batch.hashes)().swap(batch.hashes);
        }

        /// Fill the cells: each job inserts the elements of its ranges. A probe stops at the end of its
        /// range, so a job never writes a cell of another range. An element that does not fit before
        /// the end of its range, a duplicate key and the zero key are deferred.
        const size_t num_jobs = std::min(num_ranges, threads * jobs_per_thread);
        VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> deferred(num_jobs);
        run_parallel(num_jobs, [&](size_t job)
        {
            const auto [range_first, range_last] = ParallelScatter::slice(job, num_jobs, num_ranges);
            for (size_t range = range_first; range < range_last; ++range)
            {
                const size_t cell_end = (range + 1) << range_size_degree;
                for (size_t i = range_begin[range]; i < range_begin[range + 1]; ++i)
                {
                    const Mapped it = items[i];
                    if (map.emplaceInRangeForLoad(it->key, map.hash(it->key), cell_end, it) != IndexMap::LoadEmplaceResult::Inserted)
                        deferred[job].push_back(i);
                }
            }
        });

        /// Each item is in the index now, or deferred. If a job threw, the size is not updated, but the
        /// table must be destroyed then (see above), and its destruction does not use the size.
        size_t num_deferred = 0;
        for (const auto & job_deferred : deferred)
            num_deferred += job_deferred.size();
        map.addSizeForLoad(total - num_deferred);

        /// Insert the deferred elements on this thread, with the normal probe that can go past the end
        /// of a range. No cell was emptied or moved, so this gives a valid table. For a duplicate key, the
        /// element in the table takes the new value, as in `insertOrReplace`.
        size_t duplicates = 0;
        for (const auto & job_deferred : deferred)
            for (size_t i : job_deferred)
                if (!indexLoadedElement(items[i], map.hash(items[i]->key)))
                    ++duplicates;

        chassert(map.size() == list.size());
#if defined(DEBUG_OR_SANITIZER_BUILD)
        for (auto it = list.begin(); it != list.end(); ++it)
        {
            auto map_it = map.find(it->key);
            chassert(map_it && map_it->getMapped() == it);
        }
#endif
        return duplicates;
    }

    /// Finds an element to change its value in place, without copy-on-write. Only reads the index,
    /// so several threads can call it at the same time. The table must have no outstanding read view.
    Element * findMutableForLoad(std::string_view key, size_t hash_value)
    {
        chassert(outstanding.empty());
        auto map_it = map.find(key, hash_value);
        return map_it ? &*map_it->getMapped() : nullptr;
    }

    /// For changes of values made through `findMutableForLoad`.
    void addApproximateDataSize(int64_t delta)
    {
        if (delta >= 0)
            approximate_data_size.fetch_add(static_cast<uint64_t>(delta), std::memory_order_relaxed);
        else
            approximate_data_size.fetch_sub(static_cast<uint64_t>(-delta), std::memory_order_relaxed);
    }

    bool erase(std::string_view key)
    {
        auto it = map.find(key);
        if (it == map.end())
            return false;

        bool remove_old = true;
        auto list_itr = it->getMapped();
        uint64_t old_data_size = list_itr->value.sizeInBytes();
        /// Note: while a read view is outstanding we can't deallocate the node even if
        /// `list_itr->version > outstanding.back()`. Because the node's key may be shared
        /// with another node (older version of this node). E.g. scenario:
        ///  1. Issue a read view.
        ///  2. updateValue(key, ...) - now `list` contains two nodes with `key` pointing to the
        ///     same range of memory.
        ///  3. erase(key) - can't do `arena.free(... list_itr->key ...)` as the key is still in
        ///     use by another node that is part of the view.
        if (!outstanding.empty())
        {
            chassert(current_version > outstanding.back());
            list_itr->invalidate(current_version, /*free_key=*/true);
            stale_nodes.push_back(list_itr);
            map.erase(it->getKey());

            remove_old = false;
        }
        else
        {
            map.erase(it->getKey());
            arena.free(const_cast<char *>(list_itr->key.data()), list_itr->key.size());
            list.erase(list_itr);
        }

        updateDataSize(ERASE, key.size(), 0, old_data_size, remove_old);
        return true;
    }

    bool contains(std::string_view key) const
    {
        return map.find(key) != map.end();
    }

    const_iterator updateValue(std::string_view key, ValueUpdater updater)
    {
        size_t hash_value = map.hash(key);
        auto it = map.find(key, hash_value);
        if (it == map.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Could not find key: '{}'", key);

        auto list_itr = it->getMapped();
        uint64_t old_value_size = list_itr->value.sizeInBytes();

        const_iterator ret;

        bool remove_old = true;
        if (mustCopyOnWrite(*list_itr))
        {
            auto elem_copy = list_itr->copyFromSnapshotNode();
            updateDataSize(UPDATE, key.size(), list_itr->value.sizeInBytes(), old_value_size, /*remove_old=*/true);
            chassert(current_version > outstanding.back());
            list_itr->invalidate(current_version, /*free_key=*/false);
            stale_nodes.push_back(list_itr);
            updater(elem_copy.value);

            elem_copy.version = current_version;
            auto itr = list.insert(list.end(), std::move(elem_copy));
            it->getMapped() = itr;
            ret = itr;

            remove_old = false;
        }
        else
        {
            updater(list_itr->value);
            ret = list_itr;
        }

        updateDataSize(UPDATE, key.size(), ret->value.sizeInBytes(), old_value_size, remove_old);
        return ret;
    }

    const_iterator find(std::string_view key) const
    {
        auto map_it = map.find(key);
        if (map_it != map.end())
            /// return std::make_shared<KVPair>(KVPair{map_it->getMapped()->key, map_it->getMapped()->value});
            return map_it->getMapped();
        return list.end();
    }


    /// Hash of `key`, for `find(key, hash_value)`, `prefetchCell` and `prefetchCellTargets`.
    size_t hash(std::string_view key) const { return map.hash(key); }

    /// Same as `find(key)`, with the precomputed `hash_value` = `hash(key)`.
    const_iterator find(std::string_view key, size_t hash_value) const
    {
        auto map_it = map.find(key, hash_value);
        if (map_it != map.end())
            return map_it->getMapped();
        return list.end();
    }

    /// Prefetches the home cell of `hash_value`. Reads no memory. A cell is 24 bytes, so it can cross a cache
    /// line: prefetch all of its lines.
    void prefetchCell(size_t hash_value) const
    {
        prefetchRange(map.homeCellAddress(hash_value), sizeof(typename IndexMap::Base::cell_type));
    }

    /// Reads the home cell of `hash_value` and, if it is not empty, prefetches the key that it points to
    /// and the value of its list element. Call `prefetchCell` some time before, otherwise this read is the
    /// cache miss that the prefetching is meant to hide. It compares no keys: if the home cell holds another
    /// key (a collision), it prefetches that key and value, which only wastes a little work.
    void prefetchCellTargets(size_t hash_value) const
    {
        const auto * cell = map.homeCellIfNotEmpty(hash_value);
        if (!cell)
            return;
        /// A non-empty cell always points to a live list element: the map holds no erased or superseded one.
        chassert(cell->getMapped()->isActiveInMap());
        const std::string_view key = cell->getKey();
        prefetchRange(key.data(), key.size());
        prefetchRange(&cell->getMapped()->value, sizeof(V));
    }

    const V & getValue(std::string_view key) const
    {
        auto it = map.find(key);
        if (it == map.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Could not find key: '{}'", key);
        return it->getMapped()->value;
    }

private:
    /// Prefetches every cache line of `[begin, begin + size)`.
    static void prefetchRange(const void * begin, size_t size)
    {
        const uintptr_t first = reinterpret_cast<uintptr_t>(begin) & ~(uintptr_t{CH_CACHE_LINE_SIZE} - 1);
        const uintptr_t last = reinterpret_cast<uintptr_t>(begin) + size;
        for (uintptr_t line = first; line < last; line += CH_CACHE_LINE_SIZE)
            prefetchAddress(reinterpret_cast<const void *>(line));
    }

    void clearStaleNodes() noexcept
    {
        chassert(outstanding.empty());

        for (auto & itr : stale_nodes)
        {
            chassert(!itr->isActiveInMap());
            updateDataSize(ERASE, itr->key.size(), 0, itr->value.sizeInBytes(), /*remove_old=*/true);
            if (itr->getFreeKey())
                arena.free(const_cast<char *>(itr->key.data()), itr->key.size());
            list.erase(itr);
        }
        stale_nodes.clear();
    }

public:
    void clear()
    {
        chassert(outstanding.empty());
        map.clear();
        for (auto itr = list.begin(); itr != list.end(); ++itr)
            arena.free(const_cast<char *>(itr->key.data()), itr->key.size());
        list.clear();
        updateDataSize(CLEAR, 0, 0, 0);
    }

    std::unique_ptr<ReadView> issueReadView()
    {
        chassert(map.size() <= list.size());
        chassert(outstanding.empty() || current_version > outstanding.back());
        if (current_version == ListElem::MAX_VERSION)
        {
            LOG_ERROR(
                getLogger("SnapshotableHashTable"),
                "Read view version reached the maximum value. Terminating.");
            std::terminate();
        }

        const uint32_t pinned_version = current_version;
        ++current_version;
        outstanding.push_back(pinned_version);
        return std::unique_ptr<ReadView>(new ReadView(pinned_version, list.size(), map.size(), list.cbegin()));
    }

    void retireReadView(std::unique_ptr<ReadView> view) noexcept
    {
        chassert(view);
        auto it = std::find(outstanding.begin(), outstanding.end(), view->pinned_version);
        chassert(it != outstanding.end());
        outstanding.erase(it);

        if (outstanding.empty())
        {
            clearStaleNodes();
            chassert(map.size() == list.size());
        }
    }

    size_t size() const
    {
        return map.size();
    }

    size_t listSize() const
    {
        return list.size();
    }

    uint64_t getApproximateDataSize() const
    {
        return approximate_data_size.load(std::memory_order_relaxed);
    }

    void recalculateDataSize()
    {
        uint64_t data_size = 0;
        for (auto & node : list)
        {
            data_size += node.key.size();
            data_size += node.value.sizeInBytes();
        }
        approximate_data_size.store(data_size, std::memory_order_relaxed);
    }

    iterator begin() { return list.begin(); }
    const_iterator begin() const { return list.cbegin(); }
    iterator end() { return list.end(); }
    const_iterator end() const { return list.cend(); }
};


}
