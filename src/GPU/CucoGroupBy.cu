#include <GPU/CucoGroupBy.cuh>

#include <GPU/Cudf.cuh>
#include <GPU/CudfGroupBy.cuh>

#include <cuco/static_set.cuh>

#include <rmm/device_buffer.hpp>
#include <rmm/device_scalar.hpp>
#include <rmm/device_uvector.hpp>
#include <rmm/exec_policy.hpp>
#include <rmm/mr/polymorphic_allocator.hpp>

#include <cudf/detail/utilities/device_atomics.cuh>
#include <cudf/detail/utilities/device_operators.cuh>
#include <cudf/detail/utilities/grid_1d.cuh>
#include <cudf/detail/utilities/vector_factories.hpp>
#include <cudf/utilities/memory_resource.hpp>

#include <cooperative_groups.h>
#include <cooperative_groups/reduce.h>

#include <thrust/fill.h>
#include <thrust/iterator/counting_iterator.h>
#include <thrust/transform_scan.h>
#include <thrust/tabulate.h>
#include <thrust/universal_vector.h>

#include <cuda.h>
#include <cudaTypedefs.h>
#include <cuda/atomic>
#include <cuda/std/bit>
#include <cuda/std/inplace_vector>
#include <cuda/std/type_traits>
#include <cuda/stream>

#include <algorithm>
#include <atomic>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <type_traits>
#include <vector>

/** The keys of a row are packed into a key of 8, 16 or 32 bytes: an integer in as many bytes as it has, a string in the
  * bytes that the integers leave to each string, its length in the first and its bytes after it, the rest 0. A key of 8
  * bytes is the key of a slot of a cuco set; a wider one, which cuco takes only with atomics of 128 bits, of sm_90 and later,
  * is in an array beside the set, whose slots hold its index there, see `StoredKeys`. Beside the set are the states of each
  * slot, 8 bytes each: one per aggregate, but `count`, and before them the count of the rows of the key where `count` or
  * `avg` takes it. A key of 8 bytes whose bits are those of an empty slot has its states after those of all the slots, and a
  * flag of whether it had rows beside the table.
  *
  * One table for all the lanes of a step: each lane adds its batches by kernels of its own, by atomics, and the mutex is held
  * only to launch them, to grow the table and to gather the groups.
  *
  * The rows of a warp of the same key are added by the first of them. A new key reserves a place within the load of the table:
  * where there is none, its row is kept aside, and `addBatch` grows the table and adds such rows again.
  */

namespace DB::GPU
{

namespace
{

namespace cg = cooperative_groups;


/// Linear probing slows down fast past it. With 0.5, TPC-H A17 was 3% faster, and A18 ran out of the 24 GB of an A10G.
constexpr double max_load = 0.7;
/// Of a table that the device has room for beside the old one only at a higher load: a growth through the host instead took
/// TPC-H A17 over SF1000 4 s of its 15.
constexpr double max_dense_load = 0.85;
/// Of a table where no statistics of the query tell how many groups it has, 1 MiB of keys and 1 MiB of each state. Of 1M
/// slots, it took 8 times as much memory, for queries of few groups too, and queries of many, without the statistics, were
/// faster, as the table grew less: of TPC-H, A17 took 0.079 s instead of 0.084 s, and two_keys 0.070 s instead of 0.075 s.
constexpr size_t initial_capacity = 1UL << 17;
/// Each growth moves every group, with both tables on the device: by 4 times, A18 took 15 GB.
constexpr size_t min_growth = 2;
/// Of the memory of the device, what a growth leaves to the batches of the readers, which take up to an eighth of it, see
/// `ReadFromGPUCompressedColumns`, and to cuDF.
constexpr size_t device_memory_left_by_growth = 8;
/// The slots a growth through the host moves at once, through a buffer of the device of their keys and states.
constexpr size_t slots_moved_at_once = 1UL << 24;

/// The groups come out in parts of this many rows, the last fewer, so that what comes after the step takes them in several
/// streams, and a few at once: 54M groups of TPC-H A20 in one chunk took 0.6 s to copy to the host.
constexpr size_t rows_per_part = 1UL << 20;

/// The key of a slot, of keys of 8 bytes at most. Of 4 bytes where the keys fit, the slots took 4 bytes less, but no query
/// was faster.
using Key = uint64_t;
constexpr Key empty_slot = std::numeric_limits<Key>::max();
/// The widest key, in words of 8 bytes.
constexpr uint32_t max_key_words = 4;
/// Of the keys of a `GROUP BY`, which `canGroup` takes: as many as of a byte each fit in 8 bytes.
constexpr uint32_t max_keys = sizeof(Key);
/// Of a string key: its length, and a byte of it at least.
constexpr uint32_t min_string_key_bytes = 2;

using Set = cuco::static_set<
    Key,
    cuco::extent<size_t>,
    cuda::thread_scope_device,
    cuda::std::equal_to<Key>,
    cuco::linear_probing<1, cuco::default_hash_function<Key>>,
    rmm::mr::polymorphic_allocator<char>,
    cuco::storage<1>>;

/// What a kernel takes of the set, by value: a view of its slots, which finds and inserts keys. The set itself owns their
/// memory on the host.
using SetRef = decltype(std::declval<Set &>().ref(cuco::find, cuco::insert_and_find));

/// A key of more than 8 bytes, in `Words` words of 8 bytes, little-endian across them: byte `i` is in word `i / 8`.
template <uint32_t Words>
struct WideKey
{
    unsigned long long words[Words];
};

template <uint32_t Words>
__host__ __device__ bool operator==(const WideKey<Words> & left, const WideKey<Words> & right)
{
    for (uint32_t i = 0; i < Words; ++i)
        if (left.words[i] != right.words[i])
            return false;
    return true;
}

/// The key of index `index` of the keys stored beside a set. Past the cache of the multiprocessor, which may have a line of
/// the array from before another one wrote the key: a slot is seen with the index only once the key is written, see
/// `StoredKeys::insert`.
template <uint32_t Words>
__device__ WideKey<Words> loadKey(const WideKey<Words> * keys, unsigned long long index)
{
    WideKey<Words> key;
    for (uint32_t i = 0; i < Words; ++i)
        key.words[i] = __ldcg(&keys[index].words[i]);
    return key;
}

/// The slot of a table of stored keys that has no index, and one whose index the lane that took it has not yet written.
constexpr unsigned long long no_index = std::numeric_limits<unsigned long long>::max();
constexpr unsigned long long locked_index = no_index - 1;

/// The slots of a table of keys stored beside it, see `StoredKeys`, of no index each at first.
class StoredSlots
{
public:
    StoredSlots(size_t requested, cuda::stream_ref stream)
        : slots(std::max<size_t>(requested, 1), stream)
    {
        thrust::fill(rmm::exec_policy_nosync(stream), slots.begin(), slots.end(), no_index);
    }

    size_t capacity() const { return slots.size(); }
    unsigned long long * data() { return slots.data(); }

private:
    rmm::device_uvector<unsigned long long> slots;
};

/// The keys of the slots of a set, `capacity` of them.
template <typename Ref>
__device__ auto * slotsOf(const Ref & set)
{
    return set.storage_ref().data();
}

/// The index of a slot of a set, by the iterator that cuco gives for it, which is also that of its states.
template <typename Iterator, typename Ref>
__device__ size_t indexOf(Iterator slot, const Ref & set)
{
    return &*slot - slotsOf(set);
}

/// What a kernel takes of a table of keys of 8 bytes at most, by value: the key is that of the slot.
struct DirectKeys
{
    using Key = GPU::Key;
    using Stored = Key;
    using Set = GPU::Set;
    /// The key of the bits of an empty slot has no slot, but the states after those of all the slots.
    static constexpr bool has_empty_key = true;
    static constexpr bool var_strings = false;

    SetRef set;

    __device__ size_t capacity() const { return set.capacity(); }

    /// The slot of the key, or -1.
    __device__ long long find(Key key) const
    {
        const auto found = set.find(key);
        return found != set.end() ? static_cast<long long>(indexOf(found, set)) : -1;
    }

    /// The slot of the key, and whether this made it.
    __device__ cuda::std::pair<long long, bool> insert(Key key)
    {
        const auto [slot, inserted] = set.insert_and_find(key);
        return {static_cast<long long>(indexOf(slot, set)), inserted};
    }

    /// Whether slot `slot` has a key, and which.
    __device__ bool keyAt(size_t slot, Key & key) const
    {
        key = slotsOf(set)[slot];
        return key != empty_slot;
    }

    __device__ static Key emptyKey() { return empty_slot; }
};

/// What a kernel takes of a table of keys of `Words` words, by value: each key is in an array beside the slots, at an index
/// that a counter gives, and a slot holds the index, by linear probing. cuco takes keys of more than 8 bytes in its slots
/// only by atomics of 128 bits, of sm_90 and later.
///
/// A lane takes an empty slot for a key before it takes an index, by marking it `locked_index`, and writes the index once
/// the key is stored: another lane that probes the slot meanwhile waits for it. Of cuco's set of the indexes, a key
/// inserted by two lanes at once took two indexes, of which one went unused: after a growth, the warps that came first
/// with a key of many rows wasted so many that the old keys did not fit.
template <uint32_t Words>
struct StoredKeys
{
    using Key = WideKey<Words>;
    using Stored = Key;
    using Set = StoredSlots;
    static constexpr bool has_empty_key = false;
    static constexpr bool var_strings = false;

    unsigned long long * slots = nullptr;
    size_t num_slots = 0;
    Key * keys = nullptr;
    unsigned long long * num_stored = nullptr;
    unsigned long long max_stored = 0;

    __device__ size_t capacity() const { return num_slots; }

    __device__ size_t homeOf(const Key & key) const
    {
        return static_cast<size_t>(__umul64hi(cuco::xxhash_64<Key>{}(key), num_slots));
    }

    __device__ size_t next(size_t slot) const { return slot + 1 == num_slots ? 0 : slot + 1; }

    __device__ cuda::atomic_ref<unsigned long long, cuda::thread_scope_device> slotRef(size_t slot) const
    {
        return cuda::atomic_ref<unsigned long long, cuda::thread_scope_device>(slots[slot]);
    }

    /// The index of a slot, once written.
    __device__ unsigned long long indexAt(size_t slot) const
    {
        unsigned long long index = slotRef(slot).load(cuda::std::memory_order_acquire);
        while (index == locked_index)
            index = slotRef(slot).load(cuda::std::memory_order_acquire);
        return index;
    }

    __device__ long long find(const Key & key) const
    {
        size_t slot = homeOf(key);
        for (size_t probes = 0; probes < num_slots; ++probes, slot = next(slot))
        {
            const unsigned long long index = indexAt(slot);
            if (index == no_index)
                return -1;
            if (loadKey(keys, index) == key)
                return static_cast<long long>(slot);
        }
        return -1;
    }

    /// The slot of the key, and whether this made it; -1 where the array has no index left.
    __device__ cuda::std::pair<long long, bool> insert(const Key & key)
    {
        size_t slot = homeOf(key);
        for (size_t probes = 0; probes < num_slots;)
        {
            unsigned long long index = slotRef(slot).load(cuda::std::memory_order_acquire);
            if (index == no_index)
            {
                if (slotRef(slot).compare_exchange_strong(index, locked_index, cuda::std::memory_order_acq_rel))
                {
                    const unsigned long long stored = atomicAdd(num_stored, 1ULL);
                    if (stored >= max_stored)
                    {
                        slotRef(slot).store(no_index, cuda::std::memory_order_release);
                        return {-1, false};
                    }
                    for (uint32_t i = 0; i < Words; ++i)
                        keys[stored].words[i] = key.words[i];
                    slotRef(slot).store(stored, cuda::std::memory_order_release);
                    return {static_cast<long long>(slot), true};
                }
            }
            if (index == locked_index)
                index = indexAt(slot);
            /// A lane that took the slot found no index left, and gave it back: of the same probe again.
            if (index == no_index)
                continue;
            if (loadKey(keys, index) == key)
                return {static_cast<long long>(slot), false};
            ++probes;
            slot = next(slot);
        }
        return {-1, false};
    }

    __device__ bool keyAt(size_t slot, Key & key) const
    {
        const unsigned long long index = slots[slot];
        if (index == no_index)
            return false;
        key = loadKey(keys, index);
        return true;
    }

    __device__ static Key emptyKey() { return {}; }

    /// The key of a slot as `growThroughHost` copies the array to the host.
    __host__ static Key rowKeyOf(const Stored & stored) { return stored; }
};

/// Of a key of a string of any length beside integers, in a head of `Words` words: the integers from its first byte, then
/// the length of the string, 4 bytes, and a hash of its bytes, the last word.
template <uint32_t Words>
__host__ __device__ constexpr uint32_t lengthOffsetOf()
{
    return Words * 8 - 12;
}

template <uint32_t Words>
__host__ __device__ constexpr uint32_t hashOffsetOf()
{
    return Words * 8 - 8;
}

/// Of the integers of a head: what the length and the hash leave.
template <uint32_t Words>
__host__ __device__ constexpr uint32_t integerBytesOf()
{
    return lengthOffsetOf<Words>();
}

/// Where the bytes of a key are not in the arena of a table, but of a row of a batch.
constexpr unsigned long long no_offset = std::numeric_limits<unsigned long long>::max();

template <uint32_t Words>
struct VarKey
{
    WideKey<Words> head;
    /// Its bytes, of a row of a batch or in the arena of a table; none where they are at `offset` in the arena of the
    /// table it goes into.
    const char * chars = nullptr;
    /// Where its bytes are in the arena of the table it goes into, of a key of a table the device moves, or `no_offset`
    /// for a key of a row, whose bytes the insert copies there.
    unsigned long long offset = no_offset;
};

/// A key of a table of strings of any length, in the array beside the slots: its head, and where its bytes are in the arena.
template <uint32_t Words>
struct VarRecord
{
    WideKey<Words> head;
    unsigned long long offset;
};

__device__ unsigned long long mixBits(unsigned long long x)
{
    x ^= x >> 33;
    x *= 0xff51afd7ed558ccdULL;
    x ^= x >> 33;
    x *= 0xc4ceb9fe1a85ec53ULL;
    x ^= x >> 33;
    return x;
}

/// Of the bytes of a string, which the hash of the slot of its key takes with the rest of the head.
__device__ unsigned long long hashOfBytes(const char * bytes, uint64_t length)
{
    unsigned long long hash = 0x9e3779b97f4a7c15ULL ^ length;
    for (uint64_t i = 0; i < length; i += 8)
    {
        unsigned long long word = 0;
        const uint64_t end = cuda::std::min<uint64_t>(length, i + 8);
        for (uint64_t b = i; b < end; ++b)
            word |= static_cast<unsigned long long>(static_cast<unsigned char>(bytes[b])) << (8 * (b - i));
        hash = (hash ^ mixBits(word)) * 0x9fb21c651e98df25ULL;
    }
    return mixBits(hash);
}

/// Of the bytes `stored` in an arena, which other lanes wrote, past the cache of the multiprocessor.
__device__ bool sameBytes(const char * stored, const char * bytes, uint64_t length)
{
    for (uint64_t i = 0; i < length; ++i)
        if (__ldcg(reinterpret_cast<const signed char *>(stored + i)) != static_cast<signed char>(bytes[i]))
            return false;
    return true;
}

/// What a kernel takes of a table of keys of one string of any length and integers beside it, by value: as `StoredKeys`
/// of the heads, with the bytes of each string in an arena of the table, from `arena_used` up to `arena_end` for keys of
/// rows. Equal keys are of equal heads and equal bytes.
///
/// A table that the device moves keys into from an old one starts its arena with the old arena, so that a key keeps
/// where its bytes are, and the keys of rows take the rest: the merge takes no room that the rows could fill.
template <uint32_t Words>
struct VarKeys
{
    using Key = VarKey<Words>;
    using Stored = VarRecord<Words>;
    using Set = StoredSlots;
    static constexpr bool has_empty_key = false;
    static constexpr bool var_strings = true;

    unsigned long long * slots = nullptr;
    size_t num_slots = 0;
    Stored * records = nullptr;
    unsigned long long * num_stored = nullptr;
    unsigned long long max_stored = 0;
    char * arena = nullptr;
    unsigned long long * arena_used = nullptr;
    unsigned long long arena_end = 0;

    __device__ size_t capacity() const { return num_slots; }

    __device__ static uint32_t lengthOf(const WideKey<Words> & head);

    __device__ size_t homeOf(const Key & key) const
    {
        return static_cast<size_t>(__umul64hi(cuco::xxhash_64<WideKey<Words>>{}(key.head), num_slots));
    }

    __device__ size_t next(size_t slot) const { return slot + 1 == num_slots ? 0 : slot + 1; }

    __device__ cuda::atomic_ref<unsigned long long, cuda::thread_scope_device> slotRef(size_t slot) const
    {
        return cuda::atomic_ref<unsigned long long, cuda::thread_scope_device>(slots[slot]);
    }

    __device__ unsigned long long indexAt(size_t slot) const
    {
        unsigned long long index = slotRef(slot).load(cuda::std::memory_order_acquire);
        while (index == locked_index)
            index = slotRef(slot).load(cuda::std::memory_order_acquire);
        return index;
    }

    __device__ const char * charsOf(const Key & key) const { return key.chars ? key.chars : arena + key.offset; }

    __device__ Stored recordAt(unsigned long long index) const
    {
        Stored record;
        for (uint32_t i = 0; i < Words; ++i)
            record.head.words[i] = __ldcg(&records[index].head.words[i]);
        record.offset = __ldcg(&records[index].offset);
        return record;
    }

    __device__ bool matches(const Key & key, unsigned long long index) const
    {
        const Stored record = recordAt(index);
        return record.head == key.head && sameBytes(arena + record.offset, charsOf(key), lengthOf(key.head));
    }

    __device__ long long find(const Key & key) const
    {
        size_t slot = homeOf(key);
        for (size_t probes = 0; probes < num_slots; ++probes, slot = next(slot))
        {
            const unsigned long long index = indexAt(slot);
            if (index == no_index)
                return -1;
            if (matches(key, index))
                return static_cast<long long>(slot);
        }
        return -1;
    }

    /// The slot of the key, and whether this made it; -1 where the arena or the array has no room left.
    __device__ cuda::std::pair<long long, bool> insert(const Key & key)
    {
        size_t slot = homeOf(key);
        for (size_t probes = 0; probes < num_slots;)
        {
            unsigned long long index = slotRef(slot).load(cuda::std::memory_order_acquire);
            if (index == no_index)
            {
                if (slotRef(slot).compare_exchange_strong(index, locked_index, cuda::std::memory_order_acq_rel))
                {
                    const long long made = claimed(slot, key);
                    return {made, made >= 0};
                }
            }
            if (index == locked_index)
                index = indexAt(slot);
            if (index == no_index)
                continue;
            if (matches(key, index))
                return {static_cast<long long>(slot), false};
            ++probes;
            slot = next(slot);
        }
        return {-1, false};
    }

    /// Of a slot the lane took: the bytes into the arena, unless they are there, then the head into the array. The arena
    /// first, so that a key of a row that finds no room there takes no index, of which the keys of an old table need
    /// as many as they are.
    __device__ long long claimed(size_t slot, const Key & key)
    {
        unsigned long long offset = key.offset;
        if (offset == no_offset)
        {
            const uint32_t length = lengthOf(key.head);
            offset = atomicAdd(arena_used, static_cast<unsigned long long>(length));
            if (offset + length > arena_end)
            {
                slotRef(slot).store(no_index, cuda::std::memory_order_release);
                return -1;
            }
            for (uint32_t i = 0; i < length; ++i)
                arena[offset + i] = key.chars[i];
        }
        const unsigned long long stored = atomicAdd(num_stored, 1ULL);
        if (stored >= max_stored)
        {
            slotRef(slot).store(no_index, cuda::std::memory_order_release);
            return -1;
        }
        for (uint32_t i = 0; i < Words; ++i)
            records[stored].head.words[i] = key.head.words[i];
        records[stored].offset = offset;
        slotRef(slot).store(stored, cuda::std::memory_order_release);
        return static_cast<long long>(slot);
    }

    __device__ bool keyAt(size_t slot, Key & key) const
    {
        const unsigned long long index = slots[slot];
        if (index == no_index)
            return false;
        const Stored record = records[index];
        key = Key{.head = record.head, .chars = arena + record.offset, .offset = record.offset};
        return true;
    }

    __device__ static Key emptyKey() { return {}; }

    __host__ static Key rowKeyOf(const Stored & stored) { return Key{.head = stored.head, .chars = nullptr, .offset = stored.offset}; }
};

constexpr unsigned block_size = 256;
/// The blocks of `block_size` threads for `threads` of work, a thread each. With only as many blocks as the device runs at
/// once, by its occupancy, and the grid-stride loops over the rest, the times of TPC-H were the same.
unsigned blocksFor(size_t threads)
{
    const size_t blocks = std::max<size_t>(1, (threads + block_size - 1) / block_size);
    if (blocks > static_cast<size_t>(std::numeric_limits<int>::max()))
        throwGPUError(("a kernel of a `GROUP BY` of " + std::to_string(threads) + " threads").c_str());
    return static_cast<unsigned>(blocks);
}

void checkLaunch(const char * what)
{
    checkCuda(cudaGetLastError(), what);
}

/// The type of the state of an aggregate of values of `T`, in its 8 bytes: of a sum, the type of its result, and of `min` and
/// `max`, the value widened to it. Not `cudf::detail::target_type_t`, which sums a `Float32` in a `float` and unsigned integers in
/// an `int64_t`. A `count` has none: it is the count of the group.
template <typename T>
using StateOf = std::conditional_t<std::is_floating_point_v<T>, double, std::conditional_t<std::is_signed_v<T>, int64_t, uint64_t>>;

/// `f(cuda::std::type_identity<T>{}, op)` of an aggregate other than `count`: of `T` of its values, of `type`, and `op` the
/// operator of cuDF that its state takes, a sum for `avg`.
template <typename F>
__host__ __device__ decltype(auto) dispatch(GPUElementType type, GPUAggregationKind kind, F && f)
{
    const auto with_operator = [&](auto values) -> decltype(auto)
    {
        switch (kind)
        {
            case GPUAggregationKind::Min: return f(values, cudf::DeviceMin{});
            case GPUAggregationKind::Max: return f(values, cudf::DeviceMax{});
            default: return f(values, cudf::DeviceSum{});
        }
    };
    switch (type)
    {
        case GPUElementType::UInt8: return with_operator(cuda::std::type_identity<uint8_t>{});
        case GPUElementType::UInt16: return with_operator(cuda::std::type_identity<uint16_t>{});
        case GPUElementType::UInt32: return with_operator(cuda::std::type_identity<uint32_t>{});
        case GPUElementType::UInt64: return with_operator(cuda::std::type_identity<uint64_t>{});
        case GPUElementType::Int8: return with_operator(cuda::std::type_identity<int8_t>{});
        case GPUElementType::Int16: return with_operator(cuda::std::type_identity<int16_t>{});
        case GPUElementType::Int32: return with_operator(cuda::std::type_identity<int32_t>{});
        case GPUElementType::Int64: return with_operator(cuda::std::type_identity<int64_t>{});
        case GPUElementType::Float32: return with_operator(cuda::std::type_identity<float>{});
        /// Not a `String`, which `canGroup` leaves out.
        default: return with_operator(cuda::std::type_identity<double>{});
    }
}

/// The bits of the identity of the state, which a slot starts with, for `dispatch`.
struct IdentityOf
{
    template <typename T, typename Operator>
    __host__ __device__ unsigned long long operator()(cuda::std::type_identity<T>, Operator) const
    {
        return cuda::std::bit_cast<unsigned long long>(Operator::template identity<StateOf<T>>());
    }
};

unsigned long long identityOf(const GPUGroupByAggregate & aggregate, const std::vector<GPUElementType> & value_types)
{
    if (aggregate.aggregation == GPUAggregationKind::Count)
        return 0;
    return dispatch(value_types[aggregate.column], aggregate.aggregation, IdentityOf{});
}

struct Column
{
    /// Of a string, its bytes.
    const char * data = nullptr;
    GPUElementType type = GPUElementType::UInt8;
    /// Of a string, where each row starts in `data`, `rows + 1` of them.
    const uint64_t * offsets = nullptr;
    /// Of a key, its bytes in the key of the row.
    uint32_t key_bytes = 0;
};

/// The key of a row: its width, and the bytes of each key in it.
struct KeyLayout
{
    /// Of the key of a row, in words of 8 bytes: 1, 2 or `max_key_words`.
    uint32_t words = 1;
    /// Of an integer, its size; of a string, as many as the integers leave to each string, its length and then its bytes.
    std::vector<uint32_t> bytes;
};

/// Of keys that fit in 8 bytes, with two bytes for a string at least, 8 bytes, which the slots hold. Else of integers, the
/// narrowest key they fit in; of strings, the widest, of which they take what the integers leave. None where they do not fit.
std::optional<KeyLayout> keyLayoutOf(GPUSpan<GPUElementType> keys)
{
    if (keys.empty() || keys.size() > max_keys)
        return {};
    size_t integer_bytes = 0;
    size_t num_strings = 0;
    for (const GPUElementType key : keys)
    {
        if (key == GPUElementType::String)
            ++num_strings;
        else if (isInteger(key))
            integer_bytes += sizeOf(key);
        else
            return {};
    }
    const size_t least_bytes = integer_bytes + num_strings * min_string_key_bytes;
    KeyLayout layout;
    if (least_bytes <= sizeof(Key))
        layout.words = 1;
    else if (num_strings == 0 && least_bytes <= 2 * sizeof(Key))
        layout.words = 2;
    else if (least_bytes <= max_key_words * sizeof(Key))
        layout.words = max_key_words;
    else
        return {};
    const size_t key_bytes = layout.words * sizeof(Key);
    const uint32_t string_bytes = num_strings == 0 ? 0 : static_cast<uint32_t>((key_bytes - integer_bytes) / num_strings);
    for (const GPUElementType key : keys)
        layout.bytes.push_back(key == GPUElementType::String ? string_bytes : static_cast<uint32_t>(sizeOf(key)));
    return layout;
}

/// Of keys of one string of any length and integers of `integerBytesOf<4>` bytes at most: the head of `VarKeys`, of 2
/// words where the integers take 4 bytes at most, and the bytes of each key in it, none of the string's. None of others.
std::optional<KeyLayout> varKeyLayoutOf(GPUSpan<GPUElementType> keys)
{
    if (keys.empty() || keys.size() > max_keys)
        return {};
    size_t integer_bytes = 0;
    size_t num_strings = 0;
    for (const GPUElementType key : keys)
    {
        if (key == GPUElementType::String)
            ++num_strings;
        else if (isInteger(key))
            integer_bytes += sizeOf(key);
        else
            return {};
    }
    if (num_strings != 1 || integer_bytes > integerBytesOf<max_key_words>())
        return {};
    KeyLayout layout;
    layout.words = integer_bytes <= integerBytesOf<2>() ? 2 : max_key_words;
    for (const GPUElementType key : keys)
        layout.bytes.push_back(key == GPUElementType::String ? 0 : static_cast<uint32_t>(sizeOf(key)));
    return layout;
}

/// The bits of `bytes` bytes, 8 at most.
__host__ __device__ constexpr Key maskOf(uint32_t bytes)
{
    return bytes >= sizeof(Key) ? ~Key{0} : (Key{1} << (8 * bytes)) - 1;
}

/// `value`, of `bytes` bytes and 0 above them, into the key at byte `offset`, whose bytes there are 0.
__device__ void putBits(Key & key, uint32_t offset, unsigned long long value, uint32_t /* bytes */)
{
    key |= Key{value} << (8 * offset);
}

template <uint32_t Words>
__device__ void putBits(WideKey<Words> & key, uint32_t offset, unsigned long long value, uint32_t bytes)
{
    const uint32_t word = offset / 8;
    const uint32_t shift = 8 * (offset % 8);
    key.words[word] |= value << shift;
    if (shift != 0 && shift + 8 * bytes > 64)
        key.words[word + 1] |= value >> (64 - shift);
}

/// The `bytes` bytes of the key at byte `offset`, 8 at most.
__device__ unsigned long long bitsAt(Key key, uint32_t offset, uint32_t bytes)
{
    return (key >> (8 * offset)) & maskOf(bytes);
}

template <uint32_t Words>
__device__ unsigned long long bitsAt(const WideKey<Words> & key, uint32_t offset, uint32_t bytes)
{
    const uint32_t word = offset / 8;
    const uint32_t shift = 8 * (offset % 8);
    unsigned long long value = key.words[word] >> shift;
    if (shift != 0 && shift + 8 * bytes > 64)
        value |= key.words[word + 1] << (64 - shift);
    return value & maskOf(bytes);
}

/// Of the lanes of the warp here, a label equal for those of equal keys and only for them, for `cg::labeled_partition`.
__device__ unsigned long long labelOf(Key key)
{
    return key;
}

/// The first of the lanes of an equal key: of those equal in every word.
template <uint32_t Words>
__device__ unsigned long long labelOf(const WideKey<Words> & key)
{
    const unsigned active = __activemask();
    unsigned same = active;
    for (uint32_t i = 0; i < Words; ++i)
        same &= __match_any_sync(active, key.words[i]);
    return static_cast<unsigned long long>(__ffs(static_cast<int>(same)) - 1);
}

template <uint32_t Words>
__device__ uint32_t VarKeys<Words>::lengthOf(const WideKey<Words> & head)
{
    return static_cast<uint32_t>(bitsAt(head, lengthOffsetOf<Words>(), 4));
}

/// Of the integers of the head.
template <uint32_t Words>
__device__ unsigned long long bitsAt(const VarKey<Words> & key, uint32_t offset, uint32_t bytes)
{
    return bitsAt(key.head, offset, bytes);
}

/// The first of the lanes of an equal head and equal bytes: of an equal head, those of the bytes of its first lane, and
/// each other lane on its own, of a label past those of the lanes.
template <uint32_t Words>
__device__ unsigned long long labelOf(const VarKey<Words> & key)
{
    const unsigned active = __activemask();
    const auto first = static_cast<int>(labelOf(key.head));
    const auto * first_chars = reinterpret_cast<const char *>(
        __shfl_sync(active, reinterpret_cast<unsigned long long>(key.chars), first));
    const auto lane = static_cast<int>(threadIdx.x % 32);
    if (lane == first || sameBytes(first_chars, key.chars, VarKeys<Words>::lengthOf(key.head)))
        return static_cast<unsigned long long>(first);
    return static_cast<unsigned long long>(32 + lane);
}

/// The bits of an integer of a key.
__device__ unsigned long long bitsOf(const Column & column, size_t row)
{
    switch (sizeOf(column.type))
    {
        case 1: return reinterpret_cast<const uint8_t *>(column.data)[row];
        case 2: return reinterpret_cast<const uint16_t *>(column.data)[row];
        case 4: return reinterpret_cast<const uint32_t *>(column.data)[row];
        default: return reinterpret_cast<const uint64_t *>(column.data)[row];
    }
}

/// No state of a slot: of the count, where no aggregate takes it.
constexpr uint32_t no_state = ~uint32_t{0};

struct Aggregate
{
    /// None for a `count`.
    Column column;
    GPUAggregationKind kind = GPUAggregationKind::Count;
    /// Of the states of a slot: of a `count`, that of the count.
    uint32_t state = 0;
};

/// Kernels take these by value and index them: an iterator would be an address of the kernel parameters, for which the
/// compiler copies them to the local memory of each thread.
struct Batch
{
    cuda::std::inplace_vector<Column, max_keys> keys;
    /// On the device, of this batch.
    const Aggregate * aggregates = nullptr;
    uint32_t num_aggregates = 0;
    /// The bits of the kept rows, or none for all.
    const uint32_t * kept = nullptr;
    uint32_t states_per_slot = 0;
    uint32_t count_state = no_state;
};

struct OutputColumn
{
    char * data = nullptr;
    uint32_t bytes = 0;
    /// Of a key, its bytes in the key of the row; of a string, which comes out in as many, to be unpacked after.
    uint32_t key_bytes = 0;
    bool is_string = false;
    /// Of a string of `VarKeys`, which comes out as its length in `data`, 4 bytes, and where its bytes are in the arena.
    unsigned long long * arena_offsets = nullptr;
};

/// The column of the result of an aggregate, and what it is of.
struct Result
{
    OutputColumn column;
    GPUAggregationKind kind = GPUAggregationKind::Count;
    /// Of its values, but of a `count`.
    GPUElementType value_type = GPUElementType::UInt64;
    /// As `Aggregate::state`.
    uint32_t state = 0;
};

struct Output
{
    cuda::std::inplace_vector<OutputColumn, max_keys> keys;
    /// On the device.
    const Result * results = nullptr;
    uint32_t num_results = 0;
    uint32_t count_state = no_state;
};

static_assert(std::is_trivially_copyable_v<Batch> && std::is_trivially_copyable_v<Output>);

/// The low bytes of a value.
__device__ void store(const OutputColumn & column, size_t row, unsigned long long value)
{
    switch (column.bytes)
    {
        case 1: reinterpret_cast<uint8_t *>(column.data)[row] = static_cast<uint8_t>(value); return;
        case 2: reinterpret_cast<uint16_t *>(column.data)[row] = static_cast<uint16_t>(value); return;
        case 4: reinterpret_cast<uint32_t *>(column.data)[row] = static_cast<uint32_t>(value); return;
        default: reinterpret_cast<unsigned long long *>(column.data)[row] = value; return;
    }
}

/// The key of a row, unless a string of it is too long for its bytes.
template <typename RowKey>
__device__ bool keyOf(const Batch & batch, size_t row, RowKey & key)
{
    key = RowKey{};
    uint32_t offset = 0;
    for (uint32_t k = 0; k < batch.keys.size(); ++k)
    {
        const Column & column = batch.keys[k];
        if (column.type == GPUElementType::String)
        {
            const uint64_t begin = column.offsets[row];
            const uint64_t length = column.offsets[row + 1] - begin;
            if (length >= column.key_bytes)
                return false;
            putBits(key, offset, length, 1);
            for (uint32_t i = 0; i < length; ++i)
                putBits(key, offset + 1 + i, static_cast<uint8_t>(column.data[begin + i]), 1);
        }
        else
            putBits(key, offset, bitsOf(column, row), column.key_bytes);
        offset += column.key_bytes;
    }
    return true;
}

/// The key of a row of a string of any length: the integers into the head, then the length and the hash of the string.
template <uint32_t Words>
__device__ bool keyOf(const Batch & batch, size_t row, VarKey<Words> & key)
{
    key = VarKey<Words>{};
    uint32_t offset = 0;
    for (uint32_t k = 0; k < batch.keys.size(); ++k)
    {
        const Column & column = batch.keys[k];
        if (column.type == GPUElementType::String)
        {
            const uint64_t begin = column.offsets[row];
            const uint64_t length = column.offsets[row + 1] - begin;
            key.chars = column.data + begin;
            putBits(key.head, lengthOffsetOf<Words>(), length, 4);
            putBits(key.head, hashOffsetOf<Words>(), hashOfBytes(key.chars, length), 8);
        }
        else
        {
            putBits(key.head, offset, bitsOf(column, row), column.key_bytes);
            offset += column.key_bytes;
        }
    }
    return true;
}

/// State `i` of the states of all the slots before any key, for `thrust::tabulate`.
struct InitialStateAt
{
    /// Of a slot, on the device: the identity of each aggregate, and a count of 0.
    const unsigned long long * initial;
    uint32_t states_per_slot;
    __device__ unsigned long long operator()(size_t i) const { return initial[i % states_per_slot]; }
};

/// The slot of a key: `capacity` for a key of 8 bytes of the bits of an empty slot, or -1 where the table is full.
template <typename Keys>
__device__ long long slotOf(Keys & table, unsigned long long limit, unsigned long long * size, const typename Keys::Key & key)
{
    if constexpr (Keys::has_empty_key)
        if (key == Keys::emptyKey())
            return static_cast<long long>(table.capacity());
    if (const long long found = table.find(key); found >= 0)
        return found;
    /// The place is given back where there is none, or where another warp inserted the key meanwhile.
    cuda::atomic_ref<unsigned long long, cuda::thread_scope_device> keys_in_slots(*size);
    if (keys_in_slots.fetch_add(1, cuda::std::memory_order_relaxed) >= limit)
    {
        keys_in_slots.fetch_sub(1, cuda::std::memory_order_relaxed);
        return -1;
    }
    const auto [slot, inserted] = table.insert(key);
    if (!inserted)
        keys_in_slots.fetch_sub(1, cuda::std::memory_order_relaxed);
    return slot;
}

/// The rows of the lanes of `same_key`, which find no place in the table, after those kept aside before.
__device__ void keepAside(const cg::coalesced_group & same_key, size_t row, uint32_t * kept_aside, unsigned long long * num_kept_aside)
{
    unsigned long long first = 0;
    if (same_key.thread_rank() == 0)
        first = atomicAdd(num_kept_aside, static_cast<unsigned long long>(same_key.size()));
    kept_aside[same_key.shfl(first, 0) + same_key.thread_rank()] = static_cast<uint32_t>(row);
}

/// The rows of the lanes of `same_key`, one per lane, into the states of their slot: by one atomic of the first lane per state.
__device__ void addToSlot(const cg::coalesced_group & same_key, const Batch & batch, size_t row, unsigned long long * slot_states)
{
    const bool leads = same_key.thread_rank() == 0;
    if (leads && batch.count_state != no_state)
        atomicAdd(slot_states + batch.count_state, static_cast<unsigned long long>(same_key.size()));
    for (uint32_t a = 0; a < batch.num_aggregates; ++a)
    {
        const Aggregate & aggregate = batch.aggregates[a];
        if (aggregate.kind == GPUAggregationKind::Count)
            continue;
        dispatch(aggregate.column.type, aggregate.kind, [&](auto values, auto op)
        {
            using T = typename decltype(values)::type;
            using State = StateOf<T>;
            const State combined = cg::reduce(same_key, State(reinterpret_cast<const T *>(aggregate.column.data)[row]), op);
            if (leads)
                cudf::detail::genericAtomicOperation(reinterpret_cast<State *>(slot_states + aggregate.state), combined, op);
        });
    }
}

/// Adds the rows, or those of `indices`. The rows whose key finds no place go to `kept_aside`.
template <typename Keys>
__global__ void addRowsKernel(
    Keys table,
    unsigned long long * states,
    unsigned long long limit,
    unsigned long long * size,
    Batch batch,
    size_t rows,
    const uint32_t * indices,
    uint32_t * kept_aside,
    unsigned long long * num_kept_aside,
    unsigned long long * empty_key_seen,
    uint32_t * long_rows,
    unsigned long long * num_long_rows)
{
    for (size_t i = cudf::detail::grid_1d::global_thread_id(); i < rows; i += cudf::detail::grid_1d::grid_stride())
    {
        const size_t row = indices ? indices[i] : i;
        if (batch.kept && !((batch.kept[row / 32] >> (row % 32)) & 1))
            continue;
        typename Keys::Key key;
        /// Of the first pass, which has every row: the others have only rows whose keys fit.
        if (!keyOf(batch, row, key))
        {
            atomicOr(long_rows + row / 32, 1U << (row % 32));
            atomicAdd(num_long_rows, 1ULL);
            continue;
        }

        /// The lanes of the warp here of the same key: the first of them finds the slot, and adds the rows of all of them.
        const cg::coalesced_group same_key = cg::labeled_partition(cg::coalesced_threads(), labelOf(key));
        long long slot = -1;
        if (same_key.thread_rank() == 0)
            slot = slotOf(table, limit, size, key);
        slot = same_key.shfl(slot, 0);

        if (slot < 0)
        {
            keepAside(same_key, row, kept_aside, num_kept_aside);
            continue;
        }
        if (static_cast<size_t>(slot) == table.capacity() && same_key.thread_rank() == 0)
            cuda::atomic_ref<unsigned long long, cuda::thread_scope_device>(*empty_key_seen).store(1, cuda::std::memory_order_relaxed);
        addToSlot(same_key, batch, row, states + static_cast<size_t>(slot) * batch.states_per_slot);
    }
}

/// The slots of a part of an old table, whose keys and states are copied to the device from the host, into the new one:
/// those whose slot is not `empty`, of the slots as the old set held them. A key that finds no place counts in `lost`.
template <typename Keys>
__global__ void rehashFromHostKernel(
    Keys table,
    unsigned long long * states,
    const typename Keys::Key * keys,
    const unsigned long long * slots,
    unsigned long long empty,
    const unsigned long long * old_states,
    size_t count,
    uint32_t states_per_slot,
    unsigned long long * lost)
{
    for (size_t i = cudf::detail::grid_1d::global_thread_id(); i < count; i += cudf::detail::grid_1d::grid_stride())
    {
        if (slots[i] == empty)
            continue;
        const long long slot = table.insert(keys[i]).first;
        if (slot < 0)
        {
            atomicAdd(lost, 1ULL);
            continue;
        }
        for (uint32_t s = 0; s < states_per_slot; ++s)
            states[static_cast<size_t>(slot) * states_per_slot + s] = old_states[i * states_per_slot + s];
    }
}

/// The memory of the device that a large allocation from its memory pool may take: what the driver has free once the pool
/// gives back what it keeps unused. The pool keeps the memory of the old tables in pieces, of which a table twice as large
/// does not fit: counting them as free, a growth of TPC-H A17 over SF1000 ran out of the device.
///
/// The device first does what is queued on it: memory freed in the order of a stream is the pool's until the stream gets
/// there, and the pool cannot give it back. The batches of the readers are freed so, each once its lane is done with it:
/// 4-5 GB of them, not freed yet, at times left a growth of TPC-H A17 over SF1000 no room for both tables, so that it grew
/// through the host, or for the new one, so that the query failed. The wait is of a growth, a few in a query.
size_t availableDeviceMemory(size_t & total)
{
    checkCuda(cudaDeviceSynchronize(), "Cannot wait for the device");
    int device = 0;
    checkCuda(cudaGetDevice(&device), "Cannot get the current device");
    cudaMemPool_t pool = nullptr;
    checkCuda(cudaDeviceGetDefaultMemPool(&pool, device), "Cannot get the memory pool of the device");
    checkCuda(cudaMemPoolTrimTo(pool, 0), "Cannot give back the memory the pool keeps unused");
    size_t free = 0;
    checkCuda(cudaMemGetInfo(&free, &total), "Cannot get the memory of the device");
    return free;
}

/// How a state of a slot of an old table goes into the same state of the new one: of a `count`, added, else by the operator
/// of its aggregate, of the type of its values.
struct StateMerge
{
    GPUAggregationKind kind = GPUAggregationKind::Count;
    GPUElementType value_type = GPUElementType::UInt64;
};

static_assert(std::is_trivially_copyable_v<StateMerge>);

__device__ void mergeState(const StateMerge & merge, unsigned long long * state, unsigned long long old)
{
    if (merge.kind == GPUAggregationKind::Count)
    {
        atomicAdd(state, old);
        return;
    }
    dispatch(merge.value_type, merge.kind, [&](auto values, auto op)
    {
        using State = StateOf<typename decltype(values)::type>;
        cudf::detail::genericAtomicOperation(reinterpret_cast<State *>(state), cuda::std::bit_cast<State>(old), op);
    });
}

/// The slots of the old table, and the row of the empty key, into the new one, which the lanes add rows to meanwhile: the
/// states are merged into those of the slot, which a lane may have made for the key before. `size` counts the keys of the
/// old table already, and that of such a slot again, which is taken back. A key that finds no place counts in `lost`.
template <typename Keys>
__global__ void mergeTableKernel(
    Keys table,
    unsigned long long * states,
    unsigned long long * size,
    Keys old_table,
    const unsigned long long * old_states,
    const StateMerge * merges,
    uint32_t states_per_slot,
    unsigned long long * lost)
{
    for (size_t i = cudf::detail::grid_1d::global_thread_id(); i <= old_table.capacity(); i += cudf::detail::grid_1d::grid_stride())
    {
        size_t slot = table.capacity();
        if (i < old_table.capacity())
        {
            typename Keys::Key key;
            if (!old_table.keyAt(i, key))
                continue;
            long long found = table.find(key);
            bool inserted = false;
            if (found < 0)
                cuda::std::tie(found, inserted) = table.insert(key);
            if (found < 0)
            {
                atomicAdd(lost, 1ULL);
                continue;
            }
            /// A pass made the slot of the key meanwhile, and counted it again.
            if (!inserted)
                cuda::atomic_ref<unsigned long long, cuda::thread_scope_device>(*size).fetch_sub(1, cuda::std::memory_order_relaxed);
            slot = static_cast<size_t>(found);
        }
        else if constexpr (!Keys::has_empty_key)
            continue;
        for (uint32_t s = 0; s < states_per_slot; ++s)
            mergeState(merges[s], states + slot * states_per_slot + s, old_states[i * states_per_slot + s]);
    }
}

/// A row per occupied slot, and for the empty key where it has rows, in any order.
template <typename Keys>
__global__ void gatherKernel(
    Keys table,
    const unsigned long long * states,
    uint32_t states_per_slot,
    bool empty_key_seen,
    Output output,
    unsigned long long * num_gathered)
{
    const size_t capacity = table.capacity();
    for (size_t i = cudf::detail::grid_1d::global_thread_id(); i <= capacity; i += cudf::detail::grid_1d::grid_stride())
    {
        typename Keys::Key key = Keys::emptyKey();
        if (i < capacity ? !table.keyAt(i, key) : !empty_key_seen)
            continue;
        const unsigned long long * slot_states = states + i * states_per_slot;
        const unsigned long long count = output.count_state != no_state ? slot_states[output.count_state] : 0;
        const size_t row = atomicAdd(num_gathered, 1ULL);

        uint32_t offset = 0;
        for (uint32_t k = 0; k < output.keys.size(); ++k)
        {
            const OutputColumn & column = output.keys[k];
            if constexpr (Keys::var_strings)
            {
                if (column.is_string)
                {
                    reinterpret_cast<uint32_t *>(column.data)[row] = Keys::lengthOf(key.head);
                    column.arena_offsets[row] = key.offset;
                    continue;
                }
            }
            /// A string comes out as its bytes in the key, its length first, to be unpacked after.
            if (column.is_string)
            {
                for (uint32_t b = 0; b < column.key_bytes; ++b)
                    column.data[row * column.key_bytes + b] = static_cast<char>(bitsAt(key, offset + b, 1));
            }
            else
                store(column, row, bitsAt(key, offset, column.key_bytes));
            offset += column.key_bytes;
        }
        for (uint32_t r = 0; r < output.num_results; ++r)
        {
            const Result & of = output.results[r];
            const unsigned long long state = slot_states[of.state];
            unsigned long long result = state;
            if (of.kind == GPUAggregationKind::Mean)
            {
                const double sum = dispatch(of.value_type, GPUAggregationKind::Sum, [state](auto values, auto)
                {
                    return static_cast<double>(cuda::std::bit_cast<StateOf<typename decltype(values)::type>>(state));
                });
                result = cuda::std::bit_cast<unsigned long long>(sum / static_cast<double>(count));
            }
            store(of.column, row, result);
        }
    }
}

/// Of the string keys as they come out of the table, `stride` bytes each, its length first, for
/// `thrust::transform_inclusive_scan`: the length of row `row`.
struct PackedLength
{
    const unsigned char * packed;
    uint32_t stride;
    __device__ uint64_t operator()(size_t row) const { return packed[row * stride]; }
};

/// Of the string keys of `VarKeys` as they come out of the table, for `thrust::transform_inclusive_scan`: the length of row
/// `row`.
struct LengthAt
{
    const uint32_t * lengths;
    __device__ uint64_t operator()(size_t row) const { return lengths[row]; }
};

/// The bytes of the string keys of `VarKeys`, `rows` of them, from the arena to the offsets of each: a warp a row, as they
/// are long, of a URL of 90 bytes on average.
__global__ void unpackArenaStringsKernel(
    const char * arena, const uint32_t * lengths, const unsigned long long * arena_offsets, size_t rows, const uint64_t * offsets, char * chars)
{
    const size_t warps = static_cast<size_t>(gridDim.x) * blockDim.x / 32;
    const uint32_t lane = threadIdx.x % 32;
    for (size_t row = (static_cast<size_t>(blockIdx.x) * blockDim.x + threadIdx.x) / 32; row < rows; row += warps)
    {
        const char * from = arena + arena_offsets[row];
        char * to = chars + offsets[row];
        for (uint32_t i = lane; i < lengths[row]; i += 32)
            to[i] = from[i];
    }
}

/// The bytes of the string keys as they come out of the table, `rows` of them of `stride` bytes, at the offsets of each.
__global__ void unpackStringsKernel(const unsigned char * packed, uint32_t stride, size_t rows, const uint64_t * offsets, char * chars)
{
    for (size_t row = cudf::detail::grid_1d::global_thread_id(); row < rows; row += cudf::detail::grid_1d::grid_stride())
    {
        const unsigned char * bytes = packed + row * stride;
        const uint32_t length = bytes[0];
        for (uint32_t i = 0; i < length; ++i)
            chars[offsets[row] + i] = static_cast<char>(bytes[1 + i]);
    }
}

}

namespace
{

void checkDriver(CUresult result, const char * what)
{
    if (result != CUDA_SUCCESS)
        throwGPUError((std::string(what) + ": error " + std::to_string(static_cast<int>(result)) + " of the CUDA driver").c_str());
}

/// The functions of the driver for virtual memory, by the runtime, which the island links instead of the driver.
struct VirtualMemory
{
    PFN_cuMemAddressReserve_v10020 reserve = nullptr;
    PFN_cuMemAddressFree_v10020 free_address = nullptr;
    PFN_cuMemCreate_v10020 create = nullptr;
    PFN_cuMemRelease_v10020 release = nullptr;
    PFN_cuMemMap_v10020 map = nullptr;
    PFN_cuMemUnmap_v10020 unmap = nullptr;
    PFN_cuMemSetAccess_v10020 set_access = nullptr;
    PFN_cuMemGetAllocationGranularity_v10020 granularity = nullptr;

    static const VirtualMemory & get()
    {
        static const VirtualMemory functions = []
        {
            VirtualMemory made;
            entryPoint("cuMemAddressReserve", made.reserve);
            entryPoint("cuMemAddressFree", made.free_address);
            entryPoint("cuMemCreate", made.create);
            entryPoint("cuMemRelease", made.release);
            entryPoint("cuMemMap", made.map);
            entryPoint("cuMemUnmap", made.unmap);
            entryPoint("cuMemSetAccess", made.set_access);
            entryPoint("cuMemGetAllocationGranularity", made.granularity);
            return made;
        }();
        return functions;
    }

    template <typename Function>
    static void entryPoint(const char * name, Function & function)
    {
        cudaDriverEntryPointQueryResult status = cudaDriverEntryPointSymbolNotFound;
        checkCuda(
            cudaGetDriverEntryPointByVersion(name, reinterpret_cast<void **>(&function), 12000, cudaEnableDefault, &status),
            "Cannot get a function of the CUDA driver");
        if (status != cudaDriverEntryPointSuccess || function == nullptr)
            throwGPUError((std::string("The CUDA driver has no ") + name).c_str());
    }
};

/** Device memory of addresses that do not change as it grows: a range of addresses of `reserved` bytes, of which the
  * first `mapped` have memory, mapped in pieces as it grows. The strings of the keys of `VarKeys` are there, so that
  * neither a table that grows nor more room for them moves a string: a copy of 3 GB of the URLs of ClickBench Q34 at each
  * growth, and a growth of the table only for room for strings, took longer than the rest of the query.
  *
  * The memory is mapped and unmapped by the host at once, not in the order of a stream: what reads it is waited for first.
  */
class GrowingArena
{
public:
    explicit GrowingArena(size_t reserved_)
    {
        int device = 0;
        checkCuda(cudaGetDevice(&device), "Cannot get the current device");
        properties.type = CU_MEM_ALLOCATION_TYPE_PINNED;
        properties.location.type = CU_MEM_LOCATION_TYPE_DEVICE;
        properties.location.id = device;
        access.location = properties.location;
        access.flags = CU_MEM_ACCESS_FLAGS_PROT_READWRITE;
        const VirtualMemory & vm = VirtualMemory::get();
        checkDriver(vm.granularity(&granularity, &properties, CU_MEM_ALLOC_GRANULARITY_RECOMMENDED), "Cannot get the granularity of device memory");
        reserved = roundUp(reserved_);
        checkDriver(vm.reserve(&base, reserved, 0, 0, 0), "Cannot reserve addresses of the device for the strings of a `GROUP BY`");
    }

    ~GrowingArena()
    {
        const VirtualMemory & vm = VirtualMemory::get();
        if (mapped != 0)
            vm.unmap(base, mapped);
        for (const CUmemGenericAllocationHandle handle : handles)
            vm.release(handle);
        vm.free_address(base, reserved);
    }

    GrowingArena(const GrowingArena &) = delete;
    GrowingArena & operator=(const GrowingArena &) = delete;

    char * data() const { return reinterpret_cast<char *>(base); }
    size_t size() const { return mapped; }

    /// To `bytes` at least.
    void growTo(size_t bytes)
    {
        bytes = roundUp(bytes);
        if (bytes <= mapped)
            return;
        if (bytes > reserved)
            throwGPUError(("the strings of a `GROUP BY` of more than " + std::to_string(reserved) + " bytes").c_str());
        const VirtualMemory & vm = VirtualMemory::get();
        const size_t piece = bytes - mapped;
        CUmemGenericAllocationHandle handle{};
        checkDriver(vm.create(&handle, piece, &properties, 0), "Cannot allocate device memory for the strings of a `GROUP BY`");
        if (const CUresult mapping = vm.map(base + mapped, piece, 0, handle, 0); mapping != CUDA_SUCCESS)
        {
            vm.release(handle);
            checkDriver(mapping, "Cannot map device memory for the strings of a `GROUP BY`");
        }
        handles.push_back(handle);
        mapped += piece;
        checkDriver(vm.set_access(base + mapped - piece, piece, &access, 1), "Cannot give access to the strings of a `GROUP BY`");
    }

private:
    size_t roundUp(size_t bytes) const { return (bytes + granularity - 1) / granularity * granularity; }

    CUmemAllocationProp properties{};
    CUmemAccessDesc access{};
    size_t granularity = 1;
    CUdeviceptr base = 0;
    size_t reserved = 0;
    size_t mapped = 0;
    std::vector<CUmemGenericAllocationHandle> handles;
};

/// What a table of `VarKeys` takes of the arena of its `GROUP BY`, which every table of it shares.
struct ArenaState
{
    char * base = nullptr;
    /// Where the next bytes of a key go, past `mapped` once the arena is full.
    unsigned long long * used = nullptr;
    size_t mapped = 0;
};

}

struct CucoGroupBy::Impl
{
    virtual ~Impl() = default;
    virtual void addBatch(
        size_t lane, GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept, cuda::stream_ref batch_stream)
        = 0;
    virtual size_t finalize() = 0;
    virtual size_t finalizePart(size_t part, cuda::stream_ref part_stream) = 0;
    virtual DeviceColumnView key(size_t part, size_t index) const = 0;
    virtual DeviceColumnView value(size_t part, size_t index) const = 0;
};

namespace
{

/** The table, and then the groups, under one mutex. `finalize` gathers the groups, and a part is a view of its rows of them.
  * Of keys of 8 bytes in the slots, `DirectKeys`, or of wider ones beside them, `StoredKeys`.
  */
template <typename Keys>
struct ImplOf final : CucoGroupBy::Impl
{
    using RowKey = typename Keys::Key;

    ImplOf(
        GPUSpan<GPUElementType> key_types_,
        GPUSpan<GPUElementType> value_types_,
        GPUSpan<GPUGroupByAggregate> aggregates_,
        size_t expected_groups,
        size_t num_lanes,
        size_t num_buckets,
        cuda::stream_ref stream_)
        : key_types(key_types_.begin(), key_types_.end())
        , key_bytes(layoutOf(key_types_).bytes)
        , value_types(value_types_.begin(), value_types_.end())
        , aggregates(aggregates_.begin(), aggregates_.end())
        , stream(stream_)
        , device_initial_states(0, stream_)
        , device_state_merges(0, stream_)
        , host_counts(num_lanes + 3)
        , size(stream)
        , empty_key_seen(stream)
        , lost_keys(stream)
        , grown(stream)
        , last_passes(num_lanes)
        , long_rows(num_lanes)
        , host_long_counts(num_lanes)
    {
        /// The copies below read `initial_states` and `state_merges` in the order of `stream`, and the destructor does not
        /// run if the constructor throws: the members go then, so the copies are waited for first.
        waitOnFailure(stream, [&]
        {
            if (!Keys::var_strings && std::ranges::find(key_types, GPUElementType::String) != key_types.end())
                long_strings = std::make_unique<CudfGroupBy>(key_types_, value_types_, aggregates_, num_lanes, num_buckets);
            for (const GPUGroupByAggregate & aggregate : aggregates)
            {
                if (aggregate.aggregation == GPUAggregationKind::Count || aggregate.aggregation == GPUAggregationKind::Mean)
                {
                    if (count_state == no_state)
                    {
                        count_state = static_cast<uint32_t>(initial_states.size());
                        initial_states.push_back(0);
                    }
                    if (aggregate.aggregation == GPUAggregationKind::Count)
                    {
                        aggregate_states.push_back(count_state);
                        continue;
                    }
                }
                aggregate_states.push_back(static_cast<uint32_t>(initial_states.size()));
                initial_states.push_back(identityOf(aggregate, value_types));
            }
            state_merges.resize(initial_states.size());
            for (size_t a = 0; a < aggregates.size(); ++a)
            {
                if (aggregates[a].aggregation != GPUAggregationKind::Count)
                    state_merges[aggregate_states[a]]
                        = {.kind = aggregates[a].aggregation, .value_type = value_types[aggregates[a].column]};
            }
            device_initial_states
                = cudf::detail::make_device_uvector_async(initial_states, stream, cudf::get_current_device_resource_ref());
            device_state_merges
                = cudf::detail::make_device_uvector_async(state_merges, stream, cudf::get_current_device_resource_ref());
            size.set_value_to_zero_async(stream);
            empty_key_seen.set_value_to_zero_async(stream);
            lost_keys.set_value_to_zero_async(stream);
            /// So that the table does not grow at the last of the expected groups.
            const auto expected_capacity = static_cast<size_t>(static_cast<double>(expected_groups) / max_load * 1.1);
            const size_t initial = std::max(initial_capacity, expected_capacity);
            if constexpr (Keys::var_strings)
            {
                size_t free = 0;
                size_t total = 0;
                checkCuda(cudaMemGetInfo(&free, &total), "Cannot get the memory of the device");
                arena = std::make_unique<GrowingArena>(arena_reserve_per_device_memory * total);
                arena->growTo(initial * initial_arena_bytes_per_slot);
                arena_used.emplace(stream);
                arena_used->set_value_to_zero_async(stream);
                arena_state = {.base = arena->data(), .used = arena_used->data(), .mapped = arena->size()};
            }
            table = std::make_unique<Table>(initial, max_load, device_initial_states, &arena_state, stream);
            grown.record(stream);
        });
    }

    ~ImplOf() override
    {
        /// The copies of `initial_states` and `state_merges`, recorded before `grown`.
        cudaEventSynchronize(grown.get());
        /// Of a batch whose `addBatch` threw.
        for (const auto & last_pass : last_passes)
            if (last_pass)
                cudaEventSynchronize(last_pass->get());
        /// The arena is unmapped at once, and a merge or a growth on the stream of the table may read it yet.
        if (arena)
            cudaStreamSynchronize(stream.get());
        /// The groups are freed on the stream of the table once the parts are done with them on theirs.
        try
        {
            for (const cuda::stream_ref part_stream : part_streams)
                stream.wait(part_stream);
        }
        catch (...) // NOLINT(bugprone-empty-catch): a destructor does not throw.
        {
        }
    }

    static KeyLayout layoutOf(GPUSpan<GPUElementType> keys)
    {
        const auto layout = Keys::var_strings ? varKeyLayoutOf(keys) : keyLayoutOf(keys);
        if (!layout)
            throwGPUError("the keys of a `GROUP BY` in a hash table of a layout it does not take");
        return *layout;
    }

    /// Returns once the rows are in, growing the table for those that found no place.
    void addBatch(
        size_t lane, GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept, cuda::stream_ref batch_stream) override
    {
        checkLane(lane, last_passes.size());
        const size_t rows = keys.empty() ? 0 : keys[0].rows();
        if (rows == 0)
            return;
        /// Read by the copy below until it is done: the passes wait for it, and so does an exception.
        std::vector<Aggregate> host_aggregates;
        Batch batch = batchOf(keys, values, kept, rows, host_aggregates);
        const auto device_aggregates
            = cudf::detail::make_device_uvector_async(host_aggregates, batch_stream, cudf::get_current_device_resource_ref());
        batch.aggregates = device_aggregates.data();
        /// The copy may be queued yet, and `host_aggregates` goes with an exception.
        waitOnFailure(batch_stream, [&] { addRows(lane, batch, rows, batch_stream); });

        /// The rows of strings too long for the table, by a mask that lives until the next batch of the lane, as the
        /// columns do.
        if (long_strings && host_long_counts[lane] != 0)
        {
            long_rows_seen.store(true, std::memory_order_relaxed);
            long_strings->addBatch(
                lane, keys, values, DeviceBitmask{.words = static_cast<const uint32_t *>(long_rows[lane].data()), .rows = rows}, batch_stream);
        }
    }

    size_t finalize() override
    {
        const std::lock_guard lock(mutex);
        if (finalized)
            throwGPUError("the groups of a `GROUP BY` were finalized twice");
        gather();
        table_parts = std::max<size_t>(1, (num_groups + rows_per_part - 1) / rows_per_part);
        if (long_rows_seen.load(std::memory_order_relaxed))
            return table_parts + long_strings->finalize();
        return table_parts;
    }

    size_t finalizePart(size_t part, cuda::stream_ref part_stream) override
    {
        {
            const std::lock_guard lock(mutex);
            if (!finalized)
                throwGPUError("a part of the groups of a `GROUP BY` before they were finalized");
            if (part < table_parts)
            {
                if (part_stream != stream)
                {
                    part_stream.wait(stream);
                    part_streams.push_back(part_stream);
                }
                return end(part) - begin(part);
            }
        }
        /// Out of the mutex, as the buckets of cuDF are merged several at once.
        return long_strings->finalizePart(part - table_parts, part_stream);
    }

    DeviceColumnView key(size_t part, size_t index) const override
    {
        if (part >= table_parts)
            return long_strings->key(part - table_parts, index);
        if (key_types[index] == GPUElementType::String)
        {
            const StringPart & strings = string_parts[index][part];
            return DeviceVariableColumn{
                .offsets = static_cast<const uint64_t *>(strings.offsets.data()),
                .chars = static_cast<const char *>(strings.chars.data()),
                .rows = end(part) - begin(part),
                .chars_bytes = strings.chars.size()};
        }
        return slice(key_types[index], outputs[index], part);
    }

    DeviceColumnView value(size_t part, size_t index) const override
    {
        if (part >= table_parts)
            return long_strings->value(part - table_parts, index);
        return slice(aggregates[index].result_type, outputs[key_types.size() + index], part);
    }

private:
    /// Of keys stored beside the slots: an index of the array per slot asked for, so that as many as the load lets in fit.
    static constexpr bool stored_keys = !Keys::has_empty_key;
    using Stored = typename Keys::Stored;
    /// What a slot takes: its key or the index of its key, and the stored key.
    static constexpr size_t key_bytes_per_slot = sizeof(Key) + (stored_keys ? sizeof(Stored) : 0);
    /// Of the arena of the strings of `VarKeys` at first, of a table where no keys tell how long the strings are.
    static constexpr size_t initial_arena_bytes_per_slot = 32;
    /// Of the addresses of the arena of `VarKeys`, as many times the memory of the device, which it cannot fill.
    static constexpr size_t arena_reserve_per_device_memory = 2;

    struct Table
    {
        /// Of `VarKeys`, with the arena of the `GROUP BY`.
        Table(
            size_t requested, double load, const rmm::device_uvector<unsigned long long> & initial_states, const ArenaState * arena_,
            cuda::stream_ref stream)
            : keys(stored_keys ? requested * sizeof(Stored) : 0, stream)
            , num_stored(stream)
            , set(makeSet(requested, stream))
            , capacity(set.capacity())
            , limit(static_cast<unsigned long long>(static_cast<double>(stored_keys ? std::min(capacity, requested) : capacity) * load))
            , max_stored(stored_keys ? requested : 0)
            , all_states((capacity + 1) * initial_states.size() * sizeof(unsigned long long), stream)
            , arena(arena_)
        {
            num_stored.set_value_to_zero_async(stream);
            const size_t num_states = (capacity + 1) * initial_states.size();
            thrust::tabulate(
                rmm::exec_policy_nosync(stream),
                states(),
                states() + num_states,
                InitialStateAt{.initial = initial_states.data(), .states_per_slot = static_cast<uint32_t>(initial_states.size())});
        }

        typename Keys::Set makeSet(size_t requested, cuda::stream_ref stream)
        {
            if constexpr (stored_keys)
                return StoredSlots(requested, stream);
            else
                return typename Keys::Set(
                    requested, cuco::empty_key<Key>{empty_slot}, {}, {}, {}, {}, rmm::mr::polymorphic_allocator<char>{}, stream);
        }

        unsigned long long * states() { return static_cast<unsigned long long *>(all_states.data()); }

        Keys ref()
        {
            if constexpr (Keys::var_strings)
                return Keys{
                    .slots = set.data(),
                    .num_slots = capacity,
                    .records = static_cast<Stored *>(keys.data()),
                    .num_stored = num_stored.data(),
                    .max_stored = max_stored,
                    .arena = arena->base,
                    .arena_used = arena->used,
                    .arena_end = arena->mapped};
            else if constexpr (stored_keys)
                return Keys{
                    .slots = set.data(),
                    .num_slots = capacity,
                    .keys = static_cast<Stored *>(keys.data()),
                    .num_stored = num_stored.data(),
                    .max_stored = max_stored};
            else
                return Keys{.set = set.ref(cuco::find, cuco::insert_and_find)};
        }

        /// The slots, each a key, or the index of a stored key, of 8 bytes.
        const unsigned long long * slots()
        {
            if constexpr (stored_keys)
                return set.data();
            else
                return reinterpret_cast<const unsigned long long *>(set.ref(cuco::find, cuco::insert_and_find).storage_ref().data());
        }

        size_t bytes() const { return capacity * sizeof(Key) + keys.size() + all_states.size(); }

        /// Of keys stored beside the slots.
        rmm::device_buffer keys;
        rmm::device_scalar<unsigned long long> num_stored;
        typename Keys::Set set;
        const size_t capacity;
        /// Of keys in the slots.
        const unsigned long long limit;
        const unsigned long long max_stored;
        /// Of each slot, then of the empty key: `statesPerSlot` each.
        rmm::device_buffer all_states;
        /// Of `VarKeys`, of the `GROUP BY`, which outlives the table.
        const ArenaState * arena;
    };

    /// Of `VarKeys`, once the passes so far are done: whether a key of a row found no room in the arena, and if so, more
    /// of it, twice as much at least, from where the counter is past the end, so that the keys of the rows kept aside fit
    /// in the next pass. Then the counter goes back to the old end: the keys that found room are below it.
    bool grewArena()
    {
        if constexpr (!Keys::var_strings)
            return false;
        for (const auto & last_pass : last_passes)
            if (last_pass)
                last_pass->sync();
        const unsigned long long used = arena_used->value(stream);
        const size_t old_end = arena->size();
        if (used <= old_end)
            return false;
        /// Twice as large, or where the device has no room for that, as large as the bytes of the keys of the rows kept
        /// aside need, and a quarter more.
        const size_t needed = used + (used - old_end) / 4;
        /// The memory is not of the pool, which gives back what it keeps unused where the driver has too little, and the
        /// share of the batches of the readers is left to them, as by a growth of the table.
        size_t total = 0;
        size_t free = 0;
        checkCuda(cudaMemGetInfo(&free, &total), "Cannot get the memory of the device");
        const size_t left = total / device_memory_left_by_growth;
        const size_t available = availableDeviceMemory(left + std::max(2 * old_end, needed) - old_end, total);
        const size_t room = available > left ? old_end + available - left : old_end;
        if (needed > room)
            throwGPUError(
                ("the strings of the keys of a `GROUP BY` do not fit in the memory of the device: " + std::to_string(needed)
                 + " bytes of them, of which " + std::to_string(room) + " fit")
                    .c_str());
        arena->growTo(std::min(std::max(2 * old_end, needed), room));
        arena_state.mapped = arena->size();
        thrust::fill_n(rmm::exec_policy_nosync(stream), arena_used->data(), 1, static_cast<unsigned long long>(old_end));
        return true;
    }

    uint32_t statesPerSlot() const { return static_cast<uint32_t>(initial_states.size()); }

    static Column columnOf(const DeviceColumnView & view, GPUElementType expected, size_t rows, uint32_t key_bytes = 0)
    {
        if (view.null_mask)
            throwGPUError("a column for a `GROUP BY` in a hash table arrived with a null mask, which is not taken yet");
        if (expected == GPUElementType::String && view.kind == GPUColumnKind::Variable)
        {
            if (view.rows() != rows)
                throwGPUError(("a column of " + std::to_string(view.rows()) + " rows in a batch of " + std::to_string(rows)).c_str());
            return {.data = view.variable.chars, .type = expected, .offsets = view.variable.offsets, .key_bytes = key_bytes};
        }
        if (view.kind != GPUColumnKind::Fixed || view.type() != expected)
            throwGPUError(("a column for a `GROUP BY` in a hash table arrived of element type "
                           + std::to_string(static_cast<int>(view.type())) + ", expected " + std::to_string(static_cast<int>(expected)))
                              .c_str());
        if (view.rows() != rows)
            throwGPUError(("a column of " + std::to_string(view.rows()) + " rows in a batch of " + std::to_string(rows)).c_str());
        return {.data = view.fixed.data, .type = expected, .key_bytes = key_bytes};
    }

    /// Of the aggregates in `host_aggregates`, which the batch takes once they are on the device.
    Batch batchOf(
        GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept, size_t rows,
        std::vector<Aggregate> & host_aggregates) const
    {
        if (keys.size() != key_types.size() || values.size() != value_types.size())
            throwGPUError("a batch of other columns than its `GROUP BY` takes");
        if (rows > std::numeric_limits<uint32_t>::max())
            throwGPUError(("a batch of " + std::to_string(rows) + " rows for a `GROUP BY` in a hash table").c_str());
        if (!kept.keepsAll())
            checkFilterOf(kept, rows);

        Batch batch{
            .num_aggregates = static_cast<uint32_t>(aggregates.size()),
            .kept = kept.words,
            .states_per_slot = statesPerSlot(),
            .count_state = count_state};
        for (size_t k = 0; k < keys.size(); ++k)
            batch.keys.push_back(columnOf(keys[k], key_types[k], rows, key_bytes[k]));
        for (size_t a = 0; a < aggregates.size(); ++a)
        {
            Aggregate aggregate{.kind = aggregates[a].aggregation, .state = aggregate_states[a]};
            if (aggregate.kind != GPUAggregationKind::Count)
                aggregate.column = columnOf(values[aggregates[a].column], value_types[aggregates[a].column], rows);
            host_aggregates.push_back(aggregate);
        }
        return batch;
    }

    /// Of `addBatch`, until no row of the batch is kept aside.
    void addRows(size_t lane, const Batch & batch, size_t rows, cuda::stream_ref batch_stream)
    {
        rmm::device_scalar<unsigned long long> num_kept_aside(batch_stream);
        /// Of the rows whose strings are too long for the table, which the first pass finds.
        std::optional<rmm::device_scalar<unsigned long long>> num_long_rows;
        host_long_counts[lane] = 0;
        if (long_strings)
        {
            const size_t words = (rows + 31) / 32;
            long_rows[lane] = rmm::device_buffer(words * sizeof(uint32_t), batch_stream);
            checkCuda(
                cudaMemsetAsync(long_rows[lane].data(), 0, words * sizeof(uint32_t), batch_stream.get()),
                "Cannot clear the mask of the rows of long strings of a `GROUP BY`");
            num_long_rows.emplace(batch_stream);
            num_long_rows->set_value_to_zero_async(batch_stream);
        }
        bool first_pass = true;
        /// The rows of a pass, or none for all of them.
        rmm::device_buffer indices;
        while (rows != 0)
        {
            rmm::device_buffer kept_aside(rows * sizeof(uint32_t), batch_stream);
            size_t generation_of_pass = 0;
            {
                const std::lock_guard lock(mutex);
                if (finalized)
                    throwGPUError("a batch after the groups of a `GROUP BY` were finalized");
                if (!table)
                    throwGPUError("a batch after the hash table of a `GROUP BY` failed to grow");
                generation_of_pass = generation;
                /// Before the launch, so that the table grows or goes only after the kernel: it records the work so far.
                std::optional<cuda::event> & last_pass = last_passes[lane];
                if (!last_pass)
                    last_pass.emplace(batch_stream);
                num_kept_aside.set_value_to_zero_async(batch_stream);
                batch_stream.wait(grown);
                addRowsKernel<<<blocksFor(rows), block_size, 0, batch_stream.get()>>>(
                    table->ref(),
                    table->states(),
                    table->limit,
                    size.data(),
                    batch,
                    rows,
                    static_cast<const uint32_t *>(indices.data()),
                    static_cast<uint32_t *>(kept_aside.data()),
                    num_kept_aside.data(),
                    empty_key_seen.data(),
                    first_pass && long_strings ? static_cast<uint32_t *>(long_rows[lane].data()) : nullptr,
                    first_pass && long_strings ? num_long_rows->data() : nullptr);
                /// The kernel may run, and no event has it: the table must not go before it.
                waitOnFailure(batch_stream, [&]
                {
                    checkLaunch("Cannot launch the kernel that adds a batch to a `GROUP BY`");
                    checkCuda(
                        cudaMemcpyAsync(
                            &host_counts[lane], num_kept_aside.data(), sizeof(unsigned long long), cudaMemcpyDeviceToHost,
                            batch_stream.get()),
                        "Cannot copy the count of the rows a `GROUP BY` kept aside");
                    if (first_pass && long_strings)
                        checkCuda(
                            cudaMemcpyAsync(
                                &host_long_counts[lane], num_long_rows->data(), sizeof(unsigned long long), cudaMemcpyDeviceToHost,
                                batch_stream.get()),
                            "Cannot copy the count of the rows of long strings of a `GROUP BY`");
                    last_pass->record(batch_stream);
                });
            }

            /// Without the mutex, so that the other lanes go on. Not for the whole stream, which other lanes and queries share.
            last_passes[lane]->sync();
            first_pass = false;
            rows = host_counts[lane];
            if (rows != 0)
            {
                const std::lock_guard lock(mutex);
                /// Another lane's growth failed, and the table went with it.
                if (!table)
                    throwGPUError("a batch after the hash table of a `GROUP BY` failed to grow");
                if (generation == generation_of_pass)
                {
                    if (grewArena())
                    {
                        ++generation;
                        grown.record(stream);
                    }
                    else
                        grow(rows);
                }
            }
            indices = std::move(kept_aside);
        }
    }

    /// To a table with room for `more_keys` keys past the limit: by `min_growth` times, or less where the device has no room
    /// for it, but `needed` at least. The lanes add their next passes to the new table as soon as it is made, while the
    /// groups of the old one, once the passes so far are done with it, are merged into it. Through the host where the
    /// device has no room for the new table beside the old one even at `max_dense_load`: then every pass waits for it.
    ///
    /// The new table has room for the keys of the old one: `size` counts them, and a pass reserves a place past them. A key
    /// that a pass adds before the old table is merged is counted again, which the merge takes back.
    void grow(size_t more_keys)
    {
        const auto needed = static_cast<size_t>(static_cast<double>(table->limit + more_keys) / max_load) + 1;
        /// Of `VarKeys`, the arena of the new table: a copy of the old one, and the bytes of the keys of rows of each slot.
        const size_t slot_bytes = key_bytes_per_slot + statesPerSlot() * sizeof(unsigned long long);

        size_t total = 0;
        const size_t available = availableDeviceMemory(total);
        const size_t left = total / device_memory_left_by_growth;
        /// Of the slots of a table that the device has room for once the old one is gone.
        const size_t room_without_old = available + table->bytes() > left ? (available + table->bytes() - left) / slot_bytes : 0;
        if (needed > room_without_old)
            throwGPUError(
                ("the hash table of a `GROUP BY` of " + std::to_string(needed) + " slots of " + std::to_string(slot_bytes)
                 + " bytes does not fit in the memory of the device: " + std::to_string(available + table->bytes())
                 + " bytes of it are free with the table, " + std::to_string(left) + " of them are left to the rest")
                    .c_str());
        /// Of the slots of a table that the device has room for beside the old one: as many as it has room for, up to
        /// `wanted`, at `max_load`, or else at `max_dense_load`. Through the host only where it has room for neither.
        const size_t room_with_old = available > left ? (available - left) / slot_bytes : 0;
        const size_t wanted = std::max(needed, std::min(min_growth * table->capacity, room_without_old));
        const auto needed_dense = static_cast<size_t>(static_cast<double>(table->limit + more_keys) / max_dense_load) + 1;
        const bool through_host = needed_dense > room_with_old;
        const double load = needed > room_with_old && !through_host ? max_dense_load : max_load;
        const size_t requested = through_host ? wanted : std::min(wanted, room_with_old);
        if (through_host)
        {
            for (const auto & last_pass : last_passes)
                if (last_pass)
                    stream.wait(*last_pass);
            try
            {
                growThroughHost(requested);
            }
            catch (...)
            {
                /// The old table may be gone already: no lane may add rows to it.
                table.reset();
                throw;
            }
        }
        else
        {
            /// The passes from here wait for the new table to be made, and no more.
            auto bigger = std::make_unique<Table>(requested, load, device_initial_states, &arena_state, stream);
            grown.record(stream);
            for (const auto & last_pass : last_passes)
                if (last_pass)
                    stream.wait(*last_pass);
            mergeTableKernel<<<blocksFor(table->capacity + 1), block_size, 0, stream.get()>>>(
                bigger->ref(), bigger->states(), size.data(), table->ref(), table->states(), device_state_merges.data(), statesPerSlot(),
                lost_keys.data());
            checkLaunch("Cannot launch the kernel that merges the old hash table of a `GROUP BY` into the new one");
            /// Freed in the order of `stream`, after the merge.
            table = std::move(bigger);
        }
        ++generation;
        if (through_host)
            grown.record(stream);
    }

    /// The table copied to the host and gone from the device, and then into a new one of `requested` slots, a part of it
    /// at a time through a buffer of the device: the device holds only one table at once.
    void growThroughHost(size_t requested)
    {
        const size_t old_capacity = table->capacity;
        const uint32_t states_per_slot = statesPerSlot();
        /// Declared before `waitOnFailure`, which waits for the copies that read and write them also when one of them
        /// fails: they are pageable memory of the host, and a copy queued before the failure may still be running.
        std::vector<unsigned long long> slots(old_capacity);
        std::vector<unsigned long long> states((old_capacity + 1) * states_per_slot);
        /// Of keys stored beside the set: the array, and the key of each slot, by its index there, on the host.
        std::vector<Stored> stored;
        std::vector<RowKey> keys;

        waitOnFailure(stream, [&]
        {
            checkCuda(
                cudaMemcpyAsync(slots.data(), table->slots(), slots.size() * sizeof(Key), cudaMemcpyDeviceToHost, stream.get()),
                "Cannot copy the keys of the hash table of a `GROUP BY` to the host");
            checkCuda(
                cudaMemcpyAsync(
                    states.data(), table->states(), states.size() * sizeof(unsigned long long), cudaMemcpyDeviceToHost, stream.get()),
                "Cannot copy the states of the hash table of a `GROUP BY` to the host");
            if constexpr (stored_keys)
            {
                stored.resize(std::min<unsigned long long>(table->num_stored.value(stream), table->max_stored));
                checkCuda(
                    cudaMemcpyAsync(stored.data(), table->keys.data(), stored.size() * sizeof(Stored), cudaMemcpyDeviceToHost, stream.get()),
                    "Cannot copy the stored keys of the hash table of a `GROUP BY` to the host");
            }

            checkCuda(cudaStreamSynchronize(stream.get()), "Cannot wait for the hash table of a `GROUP BY` to be copied to the host");
            if constexpr (stored_keys)
            {
                keys.resize(old_capacity);
                for (size_t i = 0; i < old_capacity; ++i)
                    if (slots[i] != no_index)
                        keys[i] = Keys::rowKeyOf(stored.at(slots[i]));
                stored = {};
            }
            table.reset();

            /// Of `VarKeys`, the strings stay in the arena, where the keys copied back say they are.
            auto bigger = std::make_unique<Table>(requested, max_load, device_initial_states, &arena_state, stream);
            const size_t at_once = std::min(old_capacity, slots_moved_at_once);
            rmm::device_buffer device_slots(at_once * sizeof(Key), stream);
            rmm::device_buffer device_keys(stored_keys ? at_once * sizeof(RowKey) : 0, stream);
            rmm::device_buffer device_states(at_once * states_per_slot * sizeof(unsigned long long), stream);
            for (size_t first = 0; first < old_capacity; first += at_once)
            {
                const size_t count = std::min(at_once, old_capacity - first);
                checkCuda(
                    cudaMemcpyAsync(device_slots.data(), slots.data() + first, count * sizeof(Key), cudaMemcpyHostToDevice, stream.get()),
                    "Cannot copy the keys of the hash table of a `GROUP BY` back to the device");
                if constexpr (stored_keys)
                    checkCuda(
                        cudaMemcpyAsync(
                            device_keys.data(), keys.data() + first, count * sizeof(RowKey), cudaMemcpyHostToDevice, stream.get()),
                        "Cannot copy the stored keys of the hash table of a `GROUP BY` back to the device");
                checkCuda(
                    cudaMemcpyAsync(
                        device_states.data(), states.data() + first * states_per_slot,
                        count * states_per_slot * sizeof(unsigned long long), cudaMemcpyHostToDevice, stream.get()),
                    "Cannot copy the states of the hash table of a `GROUP BY` back to the device");
                /// Of keys of 8 bytes, the slots are the keys.
                const auto * device_row_keys = static_cast<const RowKey *>(stored_keys ? device_keys.data() : device_slots.data());
                rehashFromHostKernel<<<blocksFor(count), block_size, 0, stream.get()>>>(
                    bigger->ref(), bigger->states(), device_row_keys, static_cast<const unsigned long long *>(device_slots.data()),
                    stored_keys ? no_index : empty_slot, static_cast<const unsigned long long *>(device_states.data()), count,
                    states_per_slot, lost_keys.data());
                checkLaunch("Cannot launch the kernel that grows the hash table of a `GROUP BY` through the host");
            }
            /// The states of the empty key, after those of all the slots.
            checkCuda(
                cudaMemcpyAsync(
                    bigger->states() + bigger->capacity * states_per_slot, states.data() + old_capacity * states_per_slot,
                    states_per_slot * sizeof(unsigned long long), cudaMemcpyHostToDevice, stream.get()),
                "Cannot copy the states of the empty key of a `GROUP BY` back to the device");
            /// The copies read `slots`, `keys` and `states`.
            checkCuda(cudaStreamSynchronize(stream.get()), "Cannot wait for the hash table of a `GROUP BY` to grow through the host");
            table = std::move(bigger);
        });
    }

    void gather()
    {
        if (!table)
            throwGPUError("the groups of a `GROUP BY` whose hash table failed to grow");
        for (const auto & last_pass : last_passes)
            if (last_pass)
                stream.wait(*last_pass);
        unsigned long long & num_keys = host_counts[last_passes.size()];
        unsigned long long & empty_key = host_counts[last_passes.size() + 1];
        unsigned long long & lost = host_counts[last_passes.size() + 2];
        checkCuda(
            cudaMemcpyAsync(&num_keys, size.data(), sizeof(num_keys), cudaMemcpyDeviceToHost, stream.get()),
            "Cannot copy the count of the keys of a `GROUP BY`");
        checkCuda(
            cudaMemcpyAsync(
                &empty_key, empty_key_seen.data(), sizeof(empty_key), cudaMemcpyDeviceToHost, stream.get()),
            "Cannot copy whether a `GROUP BY` had the empty key");
        checkCuda(
            cudaMemcpyAsync(&lost, lost_keys.data(), sizeof(lost), cudaMemcpyDeviceToHost, stream.get()),
            "Cannot copy the count of the keys a growth of the table of a `GROUP BY` found no place for");
        cuda::event(stream).sync();
        if (lost != 0)
            throwGPUError(("a growth of the hash table of a `GROUP BY` found no place for " + std::to_string(lost) + " keys").c_str());
        num_groups = num_keys + (empty_key != 0 ? 1 : 0);

        Output output{.count_state = count_state};
        for (size_t k = 0; k < key_types.size(); ++k)
        {
            /// A string comes out as its bytes in the key, and is unpacked below; of `VarKeys`, as its length and where its
            /// bytes are in the arena.
            const bool is_string = key_types[k] == GPUElementType::String;
            uint32_t bytes = is_string ? key_bytes[k] : static_cast<uint32_t>(sizeOf(key_types[k]));
            unsigned long long * arena_offsets = nullptr;
            if (Keys::var_strings && is_string)
            {
                bytes = sizeof(uint32_t);
                string_arena_offsets = rmm::device_buffer(num_groups * sizeof(unsigned long long), stream);
                arena_offsets = static_cast<unsigned long long *>(string_arena_offsets.data());
            }
            outputs.emplace_back(num_groups * bytes, stream);
            output.keys.push_back(
                {.data = static_cast<char *>(outputs.back().data()),
                 .bytes = bytes,
                 .key_bytes = key_bytes[k],
                 .is_string = is_string,
                 .arena_offsets = arena_offsets});
        }
        for (size_t a = 0; a < aggregates.size(); ++a)
        {
            const size_t bytes = sizeOf(aggregates[a].result_type);
            outputs.emplace_back(num_groups * bytes, stream);
            host_results.push_back({
                .column = {.data = static_cast<char *>(outputs.back().data()), .bytes = static_cast<uint32_t>(bytes)},
                .kind = aggregates[a].aggregation,
                .value_type
                = aggregates[a].aggregation == GPUAggregationKind::Count ? GPUElementType::UInt64 : value_types[aggregates[a].column],
                .state = aggregate_states[a],
            });
        }
        unsigned long long gathered = 0;
        /// The copy of `host_results` may be queued yet when the launch fails.
        waitOnFailure(stream, [&]
        {
            const auto device_results
                = cudf::detail::make_device_uvector_async(host_results, stream, cudf::get_current_device_resource_ref());
            output.results = device_results.data();
            output.num_results = static_cast<uint32_t>(host_results.size());

            rmm::device_scalar<unsigned long long> num_gathered(stream);
            num_gathered.set_value_to_zero_async(stream);
            gatherKernel<<<blocksFor(table->capacity + 1), block_size, 0, stream.get()>>>(
                table->ref(), table->states(), statesPerSlot(), empty_key != 0, output, num_gathered.data());
            checkLaunch("Cannot launch the kernel that gathers the groups of a `GROUP BY`");
            /// The parts are views of `num_groups` rows of the outputs, which the kernel must have filled.
            gathered = num_gathered.value(stream);
        });
        if (gathered != num_groups)
            throwGPUError(
                ("gathered " + std::to_string(gathered) + " groups of a `GROUP BY` of " + std::to_string(num_groups) + " counted").c_str());
        unpackStrings();

        table.reset();
        /// Unmapped at once, once the strings are copied out of it.
        if (arena)
        {
            checkCuda(cudaStreamSynchronize(stream.get()), "Cannot wait for the strings of a `GROUP BY` to be copied out of its arena");
            arena.reset();
        }
        finalized = true;
    }

    /// The string keys of the gathered groups as strings, a column of each part, its offsets from 0: as many bytes for the
    /// bytes as each row of the string could have, a few of which the last rows may leave over.
    void unpackStrings()
    {
        string_parts.resize(key_types.size());
        const size_t num_parts = std::max<size_t>(1, (num_groups + rows_per_part - 1) / rows_per_part);
        for (size_t k = 0; k < key_types.size(); ++k)
        {
            if (key_types[k] != GPUElementType::String)
                continue;
            if constexpr (Keys::var_strings)
            {
                unpackArenaStrings(k, num_parts);
                continue;
            }
            const auto * packed = static_cast<const unsigned char *>(outputs[k].data());
            const uint32_t stride = key_bytes[k];
            for (size_t part = 0; part < num_parts; ++part)
            {
                const size_t first = begin(part);
                const size_t rows = end(part) - first;
                StringPart strings{
                    .offsets = rmm::device_buffer((rows + 1) * sizeof(uint64_t), stream),
                    .chars = rmm::device_buffer(std::max<size_t>(1, rows * (key_bytes[k] - 1)), stream)};
                auto * offsets = static_cast<uint64_t *>(strings.offsets.data());
                checkCuda(cudaMemsetAsync(offsets, 0, sizeof(uint64_t), stream.get()), "Cannot clear the first offset of a string key");
                if (rows != 0)
                {
                    thrust::transform_inclusive_scan(
                        rmm::exec_policy_nosync(stream), thrust::make_counting_iterator<size_t>(first),
                        thrust::make_counting_iterator<size_t>(first + rows), offsets + 1, PackedLength{.packed = packed, .stride = stride},
                        cuda::std::plus<uint64_t>{});
                    unpackStringsKernel<<<blocksFor(rows), block_size, 0, stream.get()>>>(
                        packed + first * stride, stride, rows, offsets, static_cast<char *>(strings.chars.data()));
                    checkLaunch("Cannot launch the kernel that unpacks the string keys of a `GROUP BY`");
                }
                string_parts[k].push_back(std::move(strings));
            }
        }
    }

    /// Of `VarKeys`, the string key `k` of each of the `num_parts` parts, of its bytes in the arena of the table.
    void unpackArenaStrings(size_t k, size_t num_parts)
    {
        const auto * lengths = static_cast<const uint32_t *>(outputs[k].data());
        const auto * arena_offsets = static_cast<const unsigned long long *>(string_arena_offsets.data());
        for (size_t part = 0; part < num_parts; ++part)
        {
            const size_t first = begin(part);
            const size_t rows = end(part) - first;
            StringPart strings{.offsets = rmm::device_buffer((rows + 1) * sizeof(uint64_t), stream), .chars = rmm::device_buffer(0, stream)};
            auto * offsets = static_cast<uint64_t *>(strings.offsets.data());
            checkCuda(cudaMemsetAsync(offsets, 0, sizeof(uint64_t), stream.get()), "Cannot clear the first offset of a string key");
            uint64_t chars_bytes = 0;
            if (rows != 0)
            {
                thrust::transform_inclusive_scan(
                    rmm::exec_policy_nosync(stream), thrust::make_counting_iterator<size_t>(first),
                    thrust::make_counting_iterator<size_t>(first + rows), offsets + 1, LengthAt{.lengths = lengths},
                    cuda::std::plus<uint64_t>{});
                checkCuda(
                    cudaMemcpyAsync(&host_counts[last_passes.size()], offsets + rows, sizeof(uint64_t), cudaMemcpyDeviceToHost, stream.get()),
                    "Cannot copy the bytes of the string keys of a part of a `GROUP BY`");
                cuda::event(stream).sync();
                chars_bytes = host_counts[last_passes.size()];
            }
            strings.chars = rmm::device_buffer(std::max<uint64_t>(1, chars_bytes), stream);
            if (rows != 0)
            {
                const size_t blocks = std::min<size_t>(blocksFor(rows * 32), 65536);
                unpackArenaStringsKernel<<<static_cast<unsigned>(blocks), block_size, 0, stream.get()>>>(
                    arena->data(), lengths + first, arena_offsets + first, rows, offsets,
                    static_cast<char *>(strings.chars.data()));
                checkLaunch("Cannot launch the kernel that copies the string keys of a `GROUP BY` out of its arena");
            }
            string_parts[k].push_back(std::move(strings));
        }
    }

    size_t begin(size_t part) const { return std::min(part * rows_per_part, num_groups); }
    size_t end(size_t part) const { return std::min((part + 1) * rows_per_part, num_groups); }

    DeviceColumnView slice(GPUElementType type, const rmm::device_buffer & column, size_t part) const
    {
        const size_t first = begin(part);
        return DeviceFixedColumn{
            .element_type = type, .data = static_cast<const char *>(column.data()) + first * sizeOf(type), .rows = end(part) - first};
    }

    const std::vector<GPUElementType> key_types;
    /// Of each key, its bytes in `Key`, see `keyBytesOf`.
    const std::vector<uint32_t> key_bytes;
    const std::vector<GPUElementType> value_types;
    const std::vector<GPUGroupByAggregate> aggregates;
    /// Of a slot: the identity of each aggregate, and a count of 0.
    std::vector<unsigned long long> initial_states;
    rmm::device_uvector<unsigned long long> device_initial_states;
    /// Of each state of a slot, on the host until their copy to the device is done, see `mergeTableKernel`.
    std::vector<StateMerge> state_merges;
    rmm::device_uvector<StateMerge> device_state_merges;
    /// Of the results, on the host until their copy to the device is done.
    std::vector<Result> host_results;
    /// Of each aggregate, as in `Aggregate::state`.
    std::vector<uint32_t> aggregate_states;
    uint32_t count_state = no_state;
    const cuda::stream_ref stream;

    /// Pinned, for the counts that the host waits for: that of the rows each lane kept aside, then those of `finalize`.
    thrust::universal_host_pinned_vector<unsigned long long> host_counts;

    std::mutex mutex;
    /// Of keys in the slots of the table, exact once its batches are in.
    rmm::device_scalar<unsigned long long> size;
    /// Whether a row of the key of the bits of an empty slot came, which has no key in the set.
    rmm::device_scalar<unsigned long long> empty_key_seen;
    /// Of the keys of an old table that a growth found no place for in the new one, of keys stored beside the set: where
    /// lanes inserting the same keys at once left the array of the new table no index. Checked by `gather`.
    rmm::device_scalar<unsigned long long> lost_keys;
    std::unique_ptr<Table> table;
    /// Of the table: a pass whose rows found no place grows it, unless another pass did meanwhile.
    size_t generation = 0;
    /// Recorded once the table is made or grown: every pass waits for it.
    cuda::event grown;
    /// The last pass of each lane, from its first: the table grows or is gathered after them.
    std::vector<std::optional<cuda::event>> last_passes;

    /// Of string keys: the rows of strings too long for the table, of the current batch of each lane, and how many.
    std::unique_ptr<CudfGroupBy> long_strings;
    std::vector<rmm::device_buffer> long_rows;
    thrust::universal_host_pinned_vector<unsigned long long> host_long_counts;
    std::atomic<bool> long_rows_seen = false;

    bool finalized = false;
    size_t num_groups = 0;
    /// The parts of the groups of the table, before those of `long_strings`.
    size_t table_parts = 0;
    std::vector<rmm::device_buffer> outputs;
    struct StringPart
    {
        rmm::device_buffer offsets;
        rmm::device_buffer chars;
    };
    /// Of `VarKeys`: the strings of the keys of every table, and where the next goes. The destructor waits for what reads
    /// the arena before it is unmapped.
    std::unique_ptr<GrowingArena> arena;
    std::optional<rmm::device_scalar<unsigned long long>> arena_used;
    ArenaState arena_state;
    /// Of the string key of `VarKeys`, where the bytes of each group are in the arena, until they are unpacked.
    rmm::device_buffer string_arena_offsets;
    /// Of each string key, the unpacked strings of each part of the table.
    std::vector<std::vector<StringPart>> string_parts;
    /// Of the parts other than the stream of the table.
    std::vector<cuda::stream_ref> part_streams;
};

}

bool CucoGroupBy::canGroup(GPUSpan<GPUElementType> keys, GPUSpan<GPUElementType> values, GPUSpan<GPUGroupByAggregate> aggregates)
{
    if (keys.empty() || aggregates.empty() || !(varKeyLayoutOf(keys) || keyLayoutOf(keys)))
        return false;

    for (const GPUGroupByAggregate & aggregate : aggregates)
    {
        if (aggregate.aggregation == GPUAggregationKind::Count)
        {
            if (aggregate.result_type != GPUElementType::UInt64)
                return false;
            continue;
        }
        if (isVariance(aggregate.aggregation))
            return false;
        if (aggregate.column >= values.size() || values[aggregate.column] == GPUElementType::String)
            return false;
        const GPUElementType type = values[aggregate.column];
        if (aggregate.aggregation == GPUAggregationKind::Min || aggregate.aggregation == GPUAggregationKind::Max)
        {
            if (!isInteger(type) || aggregate.result_type != type)
                return false;
        }
        else if (sizeOf(aggregate.result_type) != sizeof(uint64_t))
            return false;
    }
    return true;
}

/// Each of the calls below is `guarded`: CCCL, cuco and rmm throw exceptions of libstdc++.

CucoGroupBy::CucoGroupBy(
    GPUSpan<GPUElementType> keys,
    GPUSpan<GPUElementType> values,
    GPUSpan<GPUGroupByAggregate> aggregates,
    size_t expected_groups,
    size_t num_lanes,
    size_t num_buckets,
    cuda::stream_ref stream)
{
    if (!canGroup(keys, values, aggregates))
        throwGPUError("a `GROUP BY` in a hash table of keys or aggregates it does not take");
    if (isDefaultStream(stream))
        throwGPUError("a `GROUP BY` in a hash table on the device's default stream, which every other stream waits for");
    impl = guarded("making a `GROUP BY` in a hash table", [&]
    {
        std::unique_ptr<Impl> made;
        /// A string of any length, of the bytes in an arena; else of strings in the key, and the longer ones by cuDF.
        if (const auto var_layout = varKeyLayoutOf(keys))
        {
            if (var_layout->words == 2)
                made = std::make_unique<ImplOf<VarKeys<2>>>(keys, values, aggregates, expected_groups, num_lanes, num_buckets, stream);
            else
                made = std::make_unique<ImplOf<VarKeys<max_key_words>>>(
                    keys, values, aggregates, expected_groups, num_lanes, num_buckets, stream);
            return made;
        }
        switch (keyLayoutOf(keys)->words)
        {
            case 1:
                made = std::make_unique<ImplOf<DirectKeys>>(keys, values, aggregates, expected_groups, num_lanes, num_buckets, stream);
                break;
            case 2:
                made = std::make_unique<ImplOf<StoredKeys<2>>>(keys, values, aggregates, expected_groups, num_lanes, num_buckets, stream);
                break;
            case max_key_words:
                made = std::make_unique<ImplOf<StoredKeys<max_key_words>>>(
                    keys, values, aggregates, expected_groups, num_lanes, num_buckets, stream);
                break;
            default:
                throwGPUError("a key of a `GROUP BY` in a hash table of a width it does not take");
        }
        return made;
    });
}

CucoGroupBy::~CucoGroupBy() = default;

void CucoGroupBy::addBatch(
    size_t lane, GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept, cuda::stream_ref stream)
{
    guarded("adding a batch to a `GROUP BY` in a hash table", [&] { impl->addBatch(lane, keys, values, kept, stream); });
}

size_t CucoGroupBy::finalize()
{
    return guarded("finalizing a `GROUP BY` in a hash table", [&] { return impl->finalize(); });
}

size_t CucoGroupBy::finalizePart(size_t part, cuda::stream_ref stream)
{
    return guarded("viewing a part of a `GROUP BY` in a hash table", [&] { return impl->finalizePart(part, stream); });
}

DeviceColumnView CucoGroupBy::key(size_t part, size_t index) const
{
    return impl->key(part, index);
}

DeviceColumnView CucoGroupBy::value(size_t part, size_t index) const
{
    return impl->value(part, index);
}

}
