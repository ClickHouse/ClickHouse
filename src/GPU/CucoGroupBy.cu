#include <GPU/CucoGroupBy.cuh>

#include <GPU/Cudf.cuh>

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

#include <thrust/tabulate.h>
#include <thrust/universal_vector.h>

#include <cuda/atomic>
#include <cuda/std/bit>
#include <cuda/std/inplace_vector>
#include <cuda/std/type_traits>
#include <cuda/stream>

#include <algorithm>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <type_traits>
#include <vector>

/** The keys of a row are packed into one integer, the key of a slot of a cuco set. Beside the set are the states of each slot,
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
/// Of a table where no statistics of the query tell how many groups it has, 1 MiB of keys and 1 MiB of each state. Of 1M
/// slots, it took 8 times as much memory, for queries of few groups too, and queries of many, without the statistics, were
/// faster, as the table grew less: of TPC-H, A17 took 0.079 s instead of 0.084 s, and two_keys 0.070 s instead of 0.075 s.
constexpr size_t initial_capacity = 1UL << 17;
/// Each growth waits for the streams and moves every group, with both tables on the device: by 4 times, A18 took 15 GB.
constexpr size_t min_growth = 2;

/// The groups come out in parts of this many rows, the last fewer, so that what comes after the step takes them in several
/// streams, and a few at once: 54M groups of TPC-H A20 in one chunk took 0.6 s to copy to the host.
constexpr size_t rows_per_part = 1UL << 20;

/// Of 4 bytes where the keys fit, the slots took 4 bytes less, but no query was faster.
using Key = uint64_t;
constexpr Key empty_slot = std::numeric_limits<Key>::max();
/// As `canGroup` takes keys of at least a byte each, in `Key`.
constexpr uint32_t max_keys = sizeof(Key);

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
    const char * data = nullptr;
    GPUElementType type = GPUElementType::UInt8;
};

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

__device__ Key keyOf(const Batch & batch, size_t row)
{
    Key key = 0;
    uint32_t shift = 0;
    for (uint32_t k = 0; k < batch.keys.size(); ++k)
    {
        key |= bitsOf(batch.keys[k], row) << shift;
        shift += 8 * static_cast<uint32_t>(sizeOf(batch.keys[k].type));
    }
    return key;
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
    unsigned long long * empty_key_seen)
{
    for (size_t i = cudf::detail::grid_1d::global_thread_id(); i < rows; i += cudf::detail::grid_1d::grid_stride())
    {
        const size_t row = indices ? indices[i] : i;
        if (batch.kept && !((batch.kept[row / 32] >> (row % 32)) & 1))
            continue;
        const Key key = keyOf(batch, row);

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

/// The slots of the old table, and the row of the empty key, into the new one.
__global__ void rehashKernel(
    SetRef set, unsigned long long * states, SetRef old_set, const unsigned long long * old_states, uint32_t states_per_slot)
{
    const Key * old_slots = slotsOf(old_set);
    for (size_t i = cudf::detail::grid_1d::global_thread_id(); i <= old_set.capacity(); i += cudf::detail::grid_1d::grid_stride())
    {
        size_t slot = set.capacity();
        if (i < old_set.capacity())
        {
            if (old_slots[i] == empty_slot)
                continue;
            slot = indexOf(set.insert_and_find(old_slots[i]).first, set);
        }
        for (uint32_t s = 0; s < states_per_slot; ++s)
            states[slot * states_per_slot + s] = old_states[i * states_per_slot + s];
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
            store(output.keys[k], row, key >> shift);
            shift += 8 * output.keys[k].bytes;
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
        cuda::stream_ref stream_)
        : key_types(key_types_.begin(), key_types_.end())
        , value_types(value_types_.begin(), value_types_.end())
        , aggregates(aggregates_.begin(), aggregates_.end())
        , stream(stream_)
        , device_initial_states(0, stream_)
        , host_counts(num_lanes + 2)
        , size(stream)
        , empty_key_seen(stream)
        , grown(stream)
        , last_passes(num_lanes)
    {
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
        device_initial_states = cudf::detail::make_device_uvector_async(initial_states, stream, cudf::get_current_device_resource_ref());
        size.set_value_to_zero_async(stream);
        empty_key_seen.set_value_to_zero_async(stream);
        /// So that the table does not grow at the last of the expected groups.
        const auto expected_capacity = static_cast<size_t>(static_cast<double>(expected_groups) / max_load * 1.1);
        table = std::make_unique<Table>(std::max(initial_capacity, expected_capacity), device_initial_states, stream);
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
    }

    size_t finalize()
    {
        const std::lock_guard lock(mutex);
        if (finalized)
            throwGPUError("the groups of a `GROUP BY` were finalized twice");
        gather();
        return std::max<size_t>(1, (num_groups + rows_per_part - 1) / rows_per_part);
    }

    size_t finalizePart(size_t part, cuda::stream_ref part_stream)
    {
        const std::lock_guard lock(mutex);
        if (!finalized)
            throwGPUError("a part of the groups of a `GROUP BY` before they were finalized");
        if (part_stream != stream)
        {
            part_stream.wait(stream);
            part_streams.push_back(part_stream);
        }
        return end(part) - begin(part);
    }

    DeviceColumnView key(size_t part, size_t index) const { return slice(key_types[index], outputs[index], part); }

    DeviceColumnView value(size_t part, size_t index) const
    {
        return slice(aggregates[index].result_type, outputs[key_types.size() + index], part);
    }

private:
    struct Table
    {
        Table(size_t requested, const rmm::device_uvector<unsigned long long> & initial_states, cuda::stream_ref stream)
            : set(requested, cuco::empty_key<Key>{empty_slot}, {}, {}, {}, {}, rmm::mr::polymorphic_allocator<char>{}, stream)
            , capacity(set.capacity())
            , limit(static_cast<unsigned long long>(static_cast<double>(capacity) * max_load))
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

        Set set;
        const size_t capacity;
        /// Of keys in the slots.
        const unsigned long long limit;
        /// Of each slot, then of the empty key: `statesPerSlot` each.
        rmm::device_buffer all_states;
    };

    uint32_t statesPerSlot() const { return static_cast<uint32_t>(initial_states.size()); }

    static Column columnOf(const DeviceColumnView & view, GPUElementType expected, size_t rows)
    {
        if (view.null_mask)
            throwGPUError("a column for a `GROUP BY` in a hash table arrived with a null mask, which is not taken yet");
        if (view.kind != GPUColumnKind::Fixed || view.type() != expected)
            throwGPUError(("a column for a `GROUP BY` in a hash table arrived of element type "
                           + std::to_string(static_cast<int>(view.type())) + ", expected " + std::to_string(static_cast<int>(expected)))
                              .c_str());
        if (view.rows() != rows)
            throwGPUError(("a column of " + std::to_string(view.rows()) + " rows in a batch of " + std::to_string(rows)).c_str());
        return {.data = view.fixed.data, .type = expected};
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
            batch.keys.push_back(columnOf(keys[k], key_types[k], rows));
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
                    empty_key_seen.data());
                try
                {
                    checkLaunch("Cannot launch the kernel that adds a batch to a `GROUP BY`");
                    checkCuda(
                        cudaMemcpyAsync(
                            &host_counts[lane], num_kept_aside.data(), sizeof(unsigned long long), cudaMemcpyDeviceToHost,
                            batch_stream.get()),
                        "Cannot copy the count of the rows a `GROUP BY` kept aside");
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

    /// Once every batch so far is in, to a table with room for `more_keys` keys past the limit.
    void grow(size_t more_keys)
    {
        for (const auto & last_pass : last_passes)
            if (last_pass)
                stream.wait(*last_pass);
        const auto needed = static_cast<size_t>(static_cast<double>(table->limit + more_keys) / max_load) + 1;
        auto bigger = std::make_unique<Table>(std::max(min_growth * table->capacity, needed), device_initial_states, stream);
        rehashKernel<<<blocksFor(table->capacity + 1), block_size, 0, stream.get()>>>(
            bigger->ref(), bigger->states(), table->ref(), table->states(), statesPerSlot());
        checkLaunch("Cannot launch the kernel that grows the hash table of a `GROUP BY`");
        table = std::move(bigger);
        ++generation;
        grown.record(stream);
    }

    void gather()
    {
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
        for (const GPUElementType type : key_types)
        {
            outputs.emplace_back(num_groups * sizeOf(type), stream);
            output.keys.push_back({.data = static_cast<char *>(outputs.back().data()), .bytes = static_cast<uint32_t>(sizeOf(type))});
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

        table.reset();
        finalized = true;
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
    const std::vector<GPUElementType> value_types;
    const std::vector<GPUGroupByAggregate> aggregates;
    /// Of a slot: the identity of each aggregate, and a count of 0.
    std::vector<unsigned long long> initial_states;
    rmm::device_uvector<unsigned long long> device_initial_states;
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

    bool finalized = false;
    size_t num_groups = 0;
    std::vector<rmm::device_buffer> outputs;
    /// Of the parts other than the stream of the table.
    std::vector<cuda::stream_ref> part_streams;
};

bool CucoGroupBy::canGroup(GPUSpan<GPUElementType> keys, GPUSpan<GPUElementType> values, GPUSpan<GPUGroupByAggregate> aggregates)
{
    if (keys.empty() || aggregates.empty())
        return false;
    size_t key_bytes = 0;
    for (const GPUElementType key : keys)
    {
        if (!isInteger(key))
            return false;
        key_bytes += sizeOf(key);
    }
    if (key_bytes > sizeof(Key))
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
    cuda::stream_ref stream)
{
    if (!canGroup(keys, values, aggregates))
        throwGPUError("a `GROUP BY` in a hash table of keys or aggregates it does not take");
    if (stream.get() == cudaStreamLegacy || stream.get() == nullptr)
        throwGPUError("a `GROUP BY` in a hash table on the device's default stream, which every other stream waits for");
    impl = guarded("making a `GROUP BY` in a hash table", [&]
    {
        return std::make_unique<Impl>(keys, values, aggregates, expected_groups, num_lanes, stream);
    });
}

CucoGroupBy::~CucoGroupBy() = default;

void CucoGroupBy::addBatch(
    size_t lane, GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept, cuda::stream_ref stream)
{
    guarded("adding a batch to a `GROUP BY` in a hash table", [&] { impl->addBatch(lane, keys, values, kept, stream); });
}

void CucoGroupBy::finishLane(size_t)
{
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
