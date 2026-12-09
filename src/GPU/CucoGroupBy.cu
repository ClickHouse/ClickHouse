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

#include <thrust/transform_scan.h>
#include <thrust/tabulate.h>
#include <thrust/universal_vector.h>

#include <cuda/atomic>
#include <cuda/std/bit>
#include <cuda/std/chrono>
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

/** The keys of a row are packed into one integer, the key of a slot of a cuco set: an integer in as many bytes as it has, a
  * string in the bytes that the integers leave to each string, its length in the first and its bytes after it, the rest 0. Beside the set are the states of each slot,
  * 8 bytes each: one per aggregate, but `count`, and before them the count of the rows of the key where `count` or `avg` takes
  * it. The key whose bits are those of an empty slot has its states after those of all the slots, and a flag of whether it
  * had rows beside the table.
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

/// Of 4 bytes where the keys fit, the slots took 4 bytes less, but no query was faster.
using Key = uint64_t;
constexpr Key empty_slot = std::numeric_limits<Key>::max();
/// As `canGroup` takes keys of at least a byte each, in `Key`.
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
    /// Of a key, its bytes in `Key`.
    uint32_t key_bytes = 0;
};

/// The bytes of each key in `Key`: of an integer, its size; of a string, as many as the integers leave to each string, its
/// length and then its bytes. None where they do not fit, two bytes for a string at least.
std::optional<std::vector<uint32_t>> keyBytesOf(GPUSpan<GPUElementType> keys)
{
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
    if (integer_bytes + num_strings * min_string_key_bytes > sizeof(Key))
        return {};
    const uint32_t string_bytes = num_strings == 0 ? 0 : static_cast<uint32_t>((sizeof(Key) - integer_bytes) / num_strings);
    std::vector<uint32_t> bytes;
    for (const GPUElementType key : keys)
        bytes.push_back(key == GPUElementType::String ? string_bytes : static_cast<uint32_t>(sizeOf(key)));
    return bytes;
}

/// The bits of `bytes` bytes.
__host__ __device__ constexpr Key maskOf(uint32_t bytes)
{
    return bytes >= sizeof(Key) ? ~Key{0} : (Key{1} << (8 * bytes)) - 1;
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
    /// Of a key, its bytes in `Key`; of a string, which comes out in all of them, to be unpacked after.
    uint32_t key_bytes = 0;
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
__device__ bool keyOf(const Batch & batch, size_t row, Key & key)
{
    key = 0;
    uint32_t shift = 0;
    for (uint32_t k = 0; k < batch.keys.size(); ++k)
    {
        const Column & column = batch.keys[k];
        if (column.type == GPUElementType::String)
        {
            const uint64_t begin = column.offsets[row];
            const uint64_t length = column.offsets[row + 1] - begin;
            if (length >= column.key_bytes)
                return false;
            Key bits = length;
            for (uint32_t i = 0; i < length; ++i)
                bits |= Key{static_cast<uint8_t>(column.data[begin + i])} << (8 * (i + 1));
            key |= bits << shift;
        }
        else
            key |= Key{bitsOf(column, row)} << shift;
        shift += 8 * column.key_bytes;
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

/// The keys of the slots of the set, `capacity` of them.
__device__ const Key * slotsOf(const SetRef & set)
{
    return set.storage_ref().data();
}

/// The index of a slot of the set, by the iterator that cuco gives for it, which is also that of its states.
template <typename Iterator>
__device__ size_t indexOf(Iterator slot, const SetRef & set)
{
    return &*slot - slotsOf(set);
}

/// The slot of a key: `capacity` for the key of the bits of an empty slot, or -1 where the table is full.
__device__ long long slotOf(SetRef set, unsigned long long limit, unsigned long long * size, Key key)
{
    if (key == empty_slot)
        return static_cast<long long>(set.capacity());
    if (const auto found = set.find(key); found != set.end())
        return indexOf(found, set);
    /// The place is given back where there is none, or where another warp inserted the key meanwhile.
    cuda::atomic_ref<unsigned long long, cuda::thread_scope_device> keys_in_slots(*size);
    if (keys_in_slots.fetch_add(1, cuda::std::memory_order_relaxed) >= limit)
    {
        keys_in_slots.fetch_sub(1, cuda::std::memory_order_relaxed);
        return -1;
    }
    const auto [slot, inserted] = set.insert_and_find(key);
    if (!inserted)
        keys_in_slots.fetch_sub(1, cuda::std::memory_order_relaxed);
    return indexOf(slot, set);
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
__global__ void addRowsKernel(
    SetRef set,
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
        Key key = 0;
        /// Of the first pass, which has every row: the others have only rows whose keys fit.
        if (!keyOf(batch, row, key))
        {
            atomicOr(long_rows + row / 32, 1U << (row % 32));
            atomicAdd(num_long_rows, 1ULL);
            continue;
        }

        /// The lanes of the warp here of the same key: the first of them finds the slot, and adds the rows of all of them.
        const cg::coalesced_group same_key = cg::labeled_partition(cg::coalesced_threads(), key);
        long long slot = -1;
        if (same_key.thread_rank() == 0)
            slot = slotOf(set, limit, size, key);
        slot = same_key.shfl(slot, 0);

        if (slot < 0)
        {
            keepAside(same_key, row, kept_aside, num_kept_aside);
            continue;
        }
        if (static_cast<size_t>(slot) == set.capacity() && same_key.thread_rank() == 0)
            cuda::atomic_ref<unsigned long long, cuda::thread_scope_device>(*empty_key_seen).store(1, cuda::std::memory_order_relaxed);
        addToSlot(same_key, batch, row, states + static_cast<size_t>(slot) * batch.states_per_slot);
    }
}

/// The slots of a part of an old table, whose keys and states are copied to the device from the host, into the new one.
__global__ void rehashFromHostKernel(
    SetRef set, unsigned long long * states, const Key * keys, const unsigned long long * old_states, size_t count, uint32_t states_per_slot)
{
    for (size_t i = cudf::detail::grid_1d::global_thread_id(); i < count; i += cudf::detail::grid_1d::grid_stride())
    {
        if (keys[i] == empty_slot)
            continue;
        const size_t slot = indexOf(set.insert_and_find(keys[i]).first, set);
        for (uint32_t s = 0; s < states_per_slot; ++s)
            states[slot * states_per_slot + s] = old_states[i * states_per_slot + s];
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
/// old table already, and that of such a slot again, which is taken back.
__global__ void mergeTableKernel(
    SetRef set,
    unsigned long long * states,
    unsigned long long * size,
    SetRef old_set,
    const unsigned long long * old_states,
    const StateMerge * merges,
    uint32_t states_per_slot)
{
    const Key * old_slots = slotsOf(old_set);
    for (size_t i = cudf::detail::grid_1d::global_thread_id(); i <= old_set.capacity(); i += cudf::detail::grid_1d::grid_stride())
    {
        size_t slot = set.capacity();
        if (i < old_set.capacity())
        {
            if (old_slots[i] == empty_slot)
                continue;
            const auto [found, inserted] = set.insert_and_find(old_slots[i]);
            /// A pass made the slot of the key meanwhile, and counted it again.
            if (!inserted)
                cuda::atomic_ref<unsigned long long, cuda::thread_scope_device>(*size).fetch_sub(1, cuda::std::memory_order_relaxed);
            slot = indexOf(found, set);
        }
        for (uint32_t s = 0; s < states_per_slot; ++s)
            mergeState(merges[s], states + slot * states_per_slot + s, old_states[i * states_per_slot + s]);
    }
}

/// A row per occupied slot, and for the empty key where it has rows, in any order.
__global__ void gatherKernel(
    SetRef set,
    const unsigned long long * states,
    uint32_t states_per_slot,
    bool empty_key_seen,
    Output output,
    unsigned long long * num_gathered)
{
    const Key * slots = slotsOf(set);
    const size_t capacity = set.capacity();
    for (size_t i = cudf::detail::grid_1d::global_thread_id(); i <= capacity; i += cudf::detail::grid_1d::grid_stride())
    {
        const Key key = i < capacity ? slots[i] : empty_slot;
        const unsigned long long * slot_states = states + i * states_per_slot;
        if (i < capacity ? key == empty_slot : !empty_key_seen)
            continue;
        const unsigned long long count = output.count_state != no_state ? slot_states[output.count_state] : 0;
        const size_t row = atomicAdd(num_gathered, 1ULL);

        uint32_t shift = 0;
        for (uint32_t k = 0; k < output.keys.size(); ++k)
        {
            store(output.keys[k], row, (key >> shift) & maskOf(output.keys[k].key_bytes));
            shift += 8 * output.keys[k].key_bytes;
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

/// Of a string key packed in a `Key`, for `thrust::transform_inclusive_scan`: its length.
struct PackedLength
{
    __device__ uint64_t operator()(Key packed) const { return packed & 0xFF; }
};

/// The bytes of the string keys packed in `packed`, `rows` of them, at the offsets of each.
__global__ void unpackStringsKernel(const Key * packed, size_t rows, const uint64_t * offsets, char * chars)
{
    for (size_t row = cudf::detail::grid_1d::global_thread_id(); row < rows; row += cudf::detail::grid_1d::grid_stride())
    {
        const Key bits = packed[row];
        const uint32_t length = static_cast<uint32_t>(bits & 0xFF);
        for (uint32_t i = 0; i < length; ++i)
            chars[offsets[row] + i] = static_cast<char>((bits >> (8 * (i + 1))) & 0xFF);
    }
}

}

/** The table, and then the groups, under one mutex. `finalize` gathers the groups, and a part is a view of its rows of them.
  */
struct CucoGroupBy::Impl
{
    Impl(
        GPUSpan<GPUElementType> key_types_,
        GPUSpan<GPUElementType> value_types_,
        GPUSpan<GPUGroupByAggregate> aggregates_,
        size_t expected_groups,
        size_t num_lanes,
        size_t num_buckets,
        cuda::stream_ref stream_)
        : key_types(key_types_.begin(), key_types_.end())
        , key_bytes(*keyBytesOf(key_types_))
        , value_types(value_types_.begin(), value_types_.end())
        , aggregates(aggregates_.begin(), aggregates_.end())
        , stream(stream_)
        , device_initial_states(0, stream_)
        , device_state_merges(0, stream_)
        , host_counts(num_lanes + 2)
        , size(stream)
        , empty_key_seen(stream)
        , grown(stream)
        , last_passes(num_lanes)
        , long_rows(num_lanes)
        , host_long_counts(num_lanes)
    {
        if (std::ranges::find(key_types, GPUElementType::String) != key_types.end())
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
        device_initial_states = cudf::detail::make_device_uvector_async(initial_states, stream, cudf::get_current_device_resource_ref());
        device_state_merges = cudf::detail::make_device_uvector_async(state_merges, stream, cudf::get_current_device_resource_ref());
        size.set_value_to_zero_async(stream);
        empty_key_seen.set_value_to_zero_async(stream);
        /// So that the table does not grow at the last of the expected groups.
        const auto expected_capacity = static_cast<size_t>(static_cast<double>(expected_groups) / max_load * 1.1);
        table = std::make_unique<Table>(std::max(initial_capacity, expected_capacity), max_load, device_initial_states, stream);
        memory_of_groups.table_bytes = table->bytes();
        grown.record(stream);
    }

    ~Impl()
    {
        /// Of a batch whose `addBatch` threw.
        for (const auto & last_pass : last_passes)
            if (last_pass)
                cudaEventSynchronize(last_pass->get());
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

    /// Returns once the rows are in, growing the table for those that found no place.
    void addBatch(
        size_t lane, GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept, cuda::stream_ref batch_stream)
    {
        if (lane >= last_passes.size())
            throwGPUError(("lane " + std::to_string(lane) + " of a `GROUP BY` of " + std::to_string(last_passes.size())).c_str());
        const size_t rows = keys.empty() ? 0 : keys[0].rows();
        if (rows == 0)
            return;
        /// Read by the copy below until it is done: the passes wait for it, and so does an exception.
        std::vector<Aggregate> host_aggregates;
        Batch batch = batchOf(keys, values, kept, rows, host_aggregates);
        const auto device_aggregates
            = cudf::detail::make_device_uvector_async(host_aggregates, batch_stream, cudf::get_current_device_resource_ref());
        batch.aggregates = device_aggregates.data();
        try
        {
            addRows(lane, batch, rows, batch_stream);
        }
        catch (...)
        {
            /// The copy may be queued yet, and `host_aggregates` goes with the exception.
            cudaStreamSynchronize(batch_stream.get());
            throw;
        }

        /// The rows of strings too long for the table, by a mask that lives until the next batch of the lane, as the
        /// columns do.
        if (long_strings && host_long_counts[lane] != 0)
        {
            long_rows_seen.store(true, std::memory_order_relaxed);
            long_strings->addBatch(
                lane, keys, values, DeviceBitmask{.words = static_cast<const uint32_t *>(long_rows[lane].data()), .rows = rows}, batch_stream);
        }
    }

    void finishLane(size_t lane)
    {
        if (long_strings)
            long_strings->finishLane(lane);
    }

    size_t finalize()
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

    size_t finalizePart(size_t part, cuda::stream_ref part_stream)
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

    DeviceColumnView key(size_t part, size_t index) const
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

    /// Once the groups are gathered, which waits for every growth.
    GroupByMemory memory() const
    {
        GroupByMemory memory = memory_of_groups;
        cuda::std::chrono::nanoseconds elapsed{0};
        for (const auto & [start, end] : growth_events)
            elapsed += end - start;
        memory.growth_microseconds = static_cast<size_t>(cuda::std::chrono::duration_cast<cuda::std::chrono::microseconds>(elapsed).count());
        return memory;
    }

    DeviceColumnView value(size_t part, size_t index) const
    {
        if (part >= table_parts)
            return long_strings->value(part - table_parts, index);
        return slice(aggregates[index].result_type, outputs[key_types.size() + index], part);
    }

private:
    struct Table
    {
        Table(size_t requested, double load, const rmm::device_uvector<unsigned long long> & initial_states, cuda::stream_ref stream)
            : set(requested, cuco::empty_key<Key>{empty_slot}, {}, {}, {}, {}, rmm::mr::polymorphic_allocator<char>{}, stream)
            , capacity(set.capacity())
            , limit(static_cast<unsigned long long>(static_cast<double>(capacity) * load))
            , all_states((capacity + 1) * initial_states.size() * sizeof(unsigned long long), stream)
        {
            const size_t num_states = (capacity + 1) * initial_states.size();
            thrust::tabulate(
                rmm::exec_policy_nosync(stream),
                states(),
                states() + num_states,
                InitialStateAt{.initial = initial_states.data(), .states_per_slot = static_cast<uint32_t>(initial_states.size())});
        }

        unsigned long long * states() { return static_cast<unsigned long long *>(all_states.data()); }
        SetRef ref() { return set.ref(cuco::find, cuco::insert_and_find); }
        const Key * slots() { return ref().storage_ref().data(); }
        size_t bytes() const { return capacity * sizeof(Key) + all_states.size(); }

        Set set;
        const size_t capacity;
        /// Of keys in the slots.
        const unsigned long long limit;
        /// Of each slot, then of the empty key: `statesPerSlot` each.
        rmm::device_buffer all_states;
    };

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
        if (!kept.keepsAll() && kept.rows != rows)
            throwGPUError(("a filter of " + std::to_string(kept.rows) + " rows over " + std::to_string(rows)).c_str());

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
                try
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
                }
                catch (...)
                {
                    /// The kernel may run, and no event has it: the table must not go before it.
                    cudaStreamSynchronize(batch_stream.get());
                    throw;
                }
            }

            /// Without the mutex, so that the other lanes go on. Not for the whole stream, which other lanes and queries share.
            last_passes[lane]->sync();
            first_pass = false;
            rows = host_counts[lane];
            if (rows != 0)
            {
                const std::lock_guard lock(mutex);
                if (generation == generation_of_pass)
                    grow(rows);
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
        const size_t slot_bytes = sizeof(Key) + statesPerSlot() * sizeof(unsigned long long);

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

        std::optional<cuda::timed_event> growth_start;
        if (through_host)
        {
            for (const auto & last_pass : last_passes)
                if (last_pass)
                    stream.wait(*last_pass);
            /// From where every lane is done with the old table, to where the new one takes batches.
            growth_start.emplace(stream.record_timed_event());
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
            auto bigger = std::make_unique<Table>(requested, load, device_initial_states, stream);
            grown.record(stream);
            for (const auto & last_pass : last_passes)
                if (last_pass)
                    stream.wait(*last_pass);
            /// The merge, while the lanes add their passes to the new table.
            growth_start.emplace(stream.record_timed_event());
            mergeTableKernel<<<blocksFor(table->capacity + 1), block_size, 0, stream.get()>>>(
                bigger->ref(), bigger->states(), size.data(), table->ref(), table->states(), device_state_merges.data(), statesPerSlot());
            checkLaunch("Cannot launch the kernel that merges the old hash table of a `GROUP BY` into the new one");
            /// Freed in the order of `stream`, after the merge.
            table = std::move(bigger);
        }
        ++generation;
        growth_events.emplace_back(std::move(*growth_start), stream.record_timed_event());
        if (through_host)
            grown.record(stream);
        ++memory_of_groups.growths;
        memory_of_groups.growths_through_host += through_host ? 1 : 0;
        memory_of_groups.table_bytes = std::max(memory_of_groups.table_bytes, table->bytes());
    }

    /// The table copied to the host and gone from the device, and then into a new one of `requested` slots, a part of it
    /// at a time through a buffer of the device: the device holds only one table at once.
    void growThroughHost(size_t requested)
    {
        const size_t old_capacity = table->capacity;
        const uint32_t states_per_slot = statesPerSlot();
        std::vector<Key> keys(old_capacity);
        std::vector<unsigned long long> states((old_capacity + 1) * states_per_slot);
        checkCuda(
            cudaMemcpyAsync(keys.data(), table->slots(), keys.size() * sizeof(Key), cudaMemcpyDeviceToHost, stream.get()),
            "Cannot copy the keys of the hash table of a `GROUP BY` to the host");
        checkCuda(
            cudaMemcpyAsync(states.data(), table->states(), states.size() * sizeof(unsigned long long), cudaMemcpyDeviceToHost, stream.get()),
            "Cannot copy the states of the hash table of a `GROUP BY` to the host");
        checkCuda(cudaStreamSynchronize(stream.get()), "Cannot wait for the hash table of a `GROUP BY` to be copied to the host");
        table.reset();

        auto bigger = std::make_unique<Table>(requested, max_load, device_initial_states, stream);
        const size_t at_once = std::min(old_capacity, slots_moved_at_once);
        rmm::device_buffer device_keys(at_once * sizeof(Key), stream);
        rmm::device_buffer device_states(at_once * states_per_slot * sizeof(unsigned long long), stream);
        for (size_t first = 0; first < old_capacity; first += at_once)
        {
            const size_t count = std::min(at_once, old_capacity - first);
            checkCuda(
                cudaMemcpyAsync(device_keys.data(), keys.data() + first, count * sizeof(Key), cudaMemcpyHostToDevice, stream.get()),
                "Cannot copy the keys of the hash table of a `GROUP BY` back to the device");
            checkCuda(
                cudaMemcpyAsync(
                    device_states.data(), states.data() + first * states_per_slot, count * states_per_slot * sizeof(unsigned long long),
                    cudaMemcpyHostToDevice, stream.get()),
                "Cannot copy the states of the hash table of a `GROUP BY` back to the device");
            rehashFromHostKernel<<<blocksFor(count), block_size, 0, stream.get()>>>(
                bigger->ref(), bigger->states(), static_cast<const Key *>(device_keys.data()),
                static_cast<const unsigned long long *>(device_states.data()), count, states_per_slot);
            checkLaunch("Cannot launch the kernel that grows the hash table of a `GROUP BY` through the host");
        }
        /// The states of the empty key, after those of all the slots.
        checkCuda(
            cudaMemcpyAsync(
                bigger->states() + bigger->capacity * states_per_slot, states.data() + old_capacity * states_per_slot,
                states_per_slot * sizeof(unsigned long long), cudaMemcpyHostToDevice, stream.get()),
            "Cannot copy the states of the empty key of a `GROUP BY` back to the device");
        /// The copies read `keys` and `states`.
        checkCuda(cudaStreamSynchronize(stream.get()), "Cannot wait for the hash table of a `GROUP BY` to grow through the host");
        table = std::move(bigger);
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
        checkCuda(
            cudaMemcpyAsync(&num_keys, size.data(), sizeof(num_keys), cudaMemcpyDeviceToHost, stream.get()),
            "Cannot copy the count of the keys of a `GROUP BY`");
        checkCuda(
            cudaMemcpyAsync(
                &empty_key, empty_key_seen.data(), sizeof(empty_key), cudaMemcpyDeviceToHost, stream.get()),
            "Cannot copy whether a `GROUP BY` had the empty key");
        cuda::event(stream).sync();
        num_groups = num_keys + (empty_key != 0 ? 1 : 0);

        Output output{.count_state = count_state};
        for (size_t k = 0; k < key_types.size(); ++k)
        {
            /// A string comes out packed, in all 8 bytes, and is unpacked below.
            const uint32_t bytes = key_types[k] == GPUElementType::String ? sizeof(Key) : static_cast<uint32_t>(sizeOf(key_types[k]));
            outputs.emplace_back(num_groups * bytes, stream);
            output.keys.push_back({.data = static_cast<char *>(outputs.back().data()), .bytes = bytes, .key_bytes = key_bytes[k]});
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
        const auto device_results = cudf::detail::make_device_uvector_async(host_results, stream, cudf::get_current_device_resource_ref());
        output.results = device_results.data();
        output.num_results = static_cast<uint32_t>(host_results.size());

        rmm::device_scalar<unsigned long long> num_gathered(stream);
        num_gathered.set_value_to_zero_async(stream);
        gatherKernel<<<blocksFor(table->capacity + 1), block_size, 0, stream.get()>>>(
            table->ref(), table->states(), statesPerSlot(), empty_key != 0, output, num_gathered.data());
        checkLaunch("Cannot launch the kernel that gathers the groups of a `GROUP BY`");
        /// The parts are views of `num_groups` rows of the outputs, which the kernel must have filled.
        const unsigned long long gathered = num_gathered.value(stream);
        if (gathered != num_groups)
            throwGPUError(
                ("gathered " + std::to_string(gathered) + " groups of a `GROUP BY` of " + std::to_string(num_groups) + " counted").c_str());
        unpackStrings();

        table.reset();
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
            const Key * packed = static_cast<const Key *>(outputs[k].data());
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
                        rmm::exec_policy_nosync(stream), packed + first, packed + first + rows, offsets + 1, PackedLength{},
                        cuda::std::plus<uint64_t>{});
                    unpackStringsKernel<<<blocksFor(rows), block_size, 0, stream.get()>>>(
                        packed + first, rows, offsets, static_cast<char *>(strings.chars.data()));
                    checkLaunch("Cannot launch the kernel that unpacks the string keys of a `GROUP BY`");
                }
                string_parts[k].push_back(std::move(strings));
            }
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

    GroupByMemory memory_of_groups;
    /// Of each growth, on `stream`.
    std::vector<std::pair<cuda::timed_event, cuda::timed_event>> growth_events;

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
    /// Of each string key, the unpacked strings of each part of the table.
    std::vector<std::vector<StringPart>> string_parts;
    /// Of the parts other than the stream of the table.
    std::vector<cuda::stream_ref> part_streams;
};

bool CucoGroupBy::canGroup(GPUSpan<GPUElementType> keys, GPUSpan<GPUElementType> values, GPUSpan<GPUGroupByAggregate> aggregates)
{
    if (keys.empty() || aggregates.empty() || !keyBytesOf(keys))
        return false;

    for (const GPUGroupByAggregate & aggregate : aggregates)
    {
        if (aggregate.aggregation == GPUAggregationKind::Count)
        {
            if (aggregate.result_type != GPUElementType::UInt64)
                return false;
            continue;
        }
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
    if (stream.get() == cudaStreamLegacy || stream.get() == nullptr)
        throwGPUError("a `GROUP BY` in a hash table on the device's default stream, which every other stream waits for");
    impl = guarded("making a `GROUP BY` in a hash table", [&]
    {
        return std::make_unique<Impl>(keys, values, aggregates, expected_groups, num_lanes, num_buckets, stream);
    });
}

CucoGroupBy::~CucoGroupBy() = default;

void CucoGroupBy::addBatch(
    size_t lane, GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept, cuda::stream_ref stream)
{
    guarded("adding a batch to a `GROUP BY` in a hash table", [&] { impl->addBatch(lane, keys, values, kept, stream); });
}

void CucoGroupBy::finishLane(size_t lane)
{
    guarded("finishing a lane of a `GROUP BY` in a hash table", [&] { impl->finishLane(lane); });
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

GroupByMemory CucoGroupBy::memory() const
{
    return impl->memory();
}

}
