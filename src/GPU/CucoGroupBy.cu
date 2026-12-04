#include <GPU/CucoGroupBy.cuh>

#include <GPU/Cudf.cuh>

#include <cuco/static_set.cuh>

#include <rmm/device_buffer.hpp>
#include <rmm/mr/polymorphic_allocator.hpp>

#include <cuda/std/bit>
#include <cuda/std/inplace_vector>
#include <cuda/stream>

#include <algorithm>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <type_traits>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

/// The keys are packed into one integer of 8 bytes, the key of a slot of a cuco set, and the index of the slot is the row
/// of its states in an array beside the set. A key with the bits of the empty slot has a row of its own after the slots.
/// The first row of a key among the 32 of a warp adds them all. A key past the load of the table is kept aside, and the host
/// grows the table and adds it at the next batch of its stream.

namespace DB::GPU
{

namespace
{

constexpr uint32_t max_keys = 8;
constexpr uint32_t max_states = 16;
constexpr uint32_t max_results = 16;

/// Linear probing slows down fast past it. With 0.5, TPC-H A17 was 3% faster, and A18 ran out of the 24 GB of an A10G.
constexpr double max_load = 0.7;
constexpr size_t initial_capacity = 1UL << 20;
/// Each growth waits for the streams and moves every group, with both tables on the device: by 4 times, A18 took 15 GB.
constexpr size_t min_growth = 2;

/// A slice of the groups that a bucket emits has at least this many rows, so that what comes after takes them at once: 54M
/// groups of TPC-H A20 in one chunk took 0.6 s to copy to the host.
constexpr size_t min_rows_per_slice = 1UL << 20;

/// The keys packed together. Of 4 bytes where they fit, the slots took 4 bytes less, but no query was faster.
using Key = uint64_t;
/// Of the empty slots of the table: a key of these bits has a row of its own.
constexpr Key empty_slot = std::numeric_limits<Key>::max();

constexpr unsigned threads_per_block = 256;
constexpr size_t max_blocks = 65535;
constexpr unsigned full_warp = 0xFFFFFFFFu;

enum class Op : uint8_t
{
    SumSigned,
    SumUnsigned,
    SumFloat,
    MinSigned,
    MinUnsigned,
    MaxSigned,
    MaxUnsigned,
};

struct Column
{
    const char * data = nullptr;
    GPUElementType type = GPUElementType::UInt8;
};

struct State
{
    Column column;
    Op op = Op::SumSigned;
};

struct Batch
{
    cuda::std::inplace_vector<Column, max_keys> keys;
    cuda::std::inplace_vector<State, max_states> states;
    /// The bits of the kept rows, or none for all.
    const uint32_t * kept = nullptr;
};

struct OutputKey
{
    char * data = nullptr;
    uint32_t bytes = 0;
};

struct Result
{
    char * data = nullptr;
    GPUAggregationKind kind = GPUAggregationKind::Count;
    /// Of the state, 0 for the count.
    uint32_t word = 0;
    /// Of the state, for an `avg`.
    Op op = Op::SumSigned;
    uint32_t bytes = 0;
};

struct Output
{
    cuda::std::inplace_vector<OutputKey, max_keys> keys;
    cuda::std::inplace_vector<Result, max_results> results;
};

/// The initial words of a row of aggregates: the count, then the identity of each state.
using AggregatesRow = cuda::std::inplace_vector<unsigned long long, 1 + max_states>;

/// Kernels take these by value, and index them: an iterator would be an address of the kernel parameters, which the compiler
/// copies to the local memory of each thread for it.
static_assert(std::is_trivially_copyable_v<Batch> && std::is_trivially_copyable_v<Output> && std::is_trivially_copyable_v<AggregatesRow>);

enum Counter : uint32_t
{
    /// At most `limit` keys go in: a key is reserved before it is inserted, and given back if another warp inserted it.
    Reserved = 0,
    Inserted = 1,
    /// Whether a key has the bits of the empty slot.
    HasEmptyKey = 2,
    NumCounters = 3,
};

__host__ inline unsigned grid(size_t rows)
{
    return static_cast<unsigned>(std::min<size_t>(std::max<size_t>((rows + threads_per_block - 1) / threads_per_block, 1), max_blocks));
}

__device__ inline uint64_t rawBits(const Column & column, size_t row)
{
    switch (sizeOf(column.type))
    {
        case 1: return reinterpret_cast<const uint8_t *>(column.data)[row];
        case 2: return reinterpret_cast<const uint16_t *>(column.data)[row];
        case 4: return reinterpret_cast<const uint32_t *>(column.data)[row];
        default: return reinterpret_cast<const uint64_t *>(column.data)[row];
    }
}

__device__ inline int64_t signedValue(const Column & column, size_t row)
{
    switch (sizeOf(column.type))
    {
        case 1: return reinterpret_cast<const int8_t *>(column.data)[row];
        case 2: return reinterpret_cast<const int16_t *>(column.data)[row];
        case 4: return reinterpret_cast<const int32_t *>(column.data)[row];
        default: return reinterpret_cast<const int64_t *>(column.data)[row];
    }
}

__device__ inline unsigned long long stateValue(const Column & column, Op op, size_t row)
{
    switch (op)
    {
        case Op::SumFloat:
        {
            const double value = column.type == GPUElementType::Float32
                ? static_cast<double>(reinterpret_cast<const float *>(column.data)[row])
                : reinterpret_cast<const double *>(column.data)[row];
            return cuda::std::bit_cast<unsigned long long>(value);
        }
        case Op::SumSigned:
        case Op::MinSigned:
        case Op::MaxSigned:
            return static_cast<unsigned long long>(signedValue(column, row));
        case Op::SumUnsigned:
        case Op::MinUnsigned:
        case Op::MaxUnsigned:
            return rawBits(column, row);
    }
    return 0;
}

__host__ __device__ inline unsigned long long identityOf(Op op)
{
    switch (op)
    {
        case Op::SumSigned:
        case Op::SumUnsigned:
        case Op::SumFloat:
        case Op::MaxUnsigned:
            return 0;
        case Op::MinSigned:
            return static_cast<unsigned long long>(std::numeric_limits<int64_t>::max());
        case Op::MinUnsigned:
            return std::numeric_limits<unsigned long long>::max();
        case Op::MaxSigned:
            return static_cast<unsigned long long>(std::numeric_limits<int64_t>::min());
    }
    return 0;
}

__device__ inline unsigned long long combine(Op op, unsigned long long a, unsigned long long b)
{
    switch (op)
    {
        case Op::SumSigned:
        case Op::SumUnsigned:
            return a + b;
        case Op::SumFloat:
            return cuda::std::bit_cast<unsigned long long>(cuda::std::bit_cast<double>(a) + cuda::std::bit_cast<double>(b));
        case Op::MinSigned:
            return static_cast<long long>(a) < static_cast<long long>(b) ? a : b;
        case Op::MinUnsigned:
            return a < b ? a : b;
        case Op::MaxSigned:
            return static_cast<long long>(a) > static_cast<long long>(b) ? a : b;
        case Op::MaxUnsigned:
            return a > b ? a : b;
    }
    return a;
}

__device__ inline void apply(Op op, unsigned long long * word, unsigned long long value)
{
    switch (op)
    {
        case Op::SumSigned:
        case Op::SumUnsigned:
            atomicAdd(word, value);
            return;
        case Op::SumFloat:
            atomicAdd(reinterpret_cast<double *>(word), cuda::std::bit_cast<double>(value));
            return;
        case Op::MinSigned:
            atomicMin(reinterpret_cast<long long *>(word), static_cast<long long>(value));
            return;
        case Op::MinUnsigned:
            atomicMin(word, value);
            return;
        case Op::MaxSigned:
            atomicMax(reinterpret_cast<long long *>(word), static_cast<long long>(value));
            return;
        case Op::MaxUnsigned:
            atomicMax(word, value);
            return;
    }
}

__device__ inline Key packKey(const Batch & batch, size_t row)
{
    Key key = 0;
    uint32_t shift = 0;
    for (uint32_t i = 0; i < batch.keys.size(); ++i)
    {
        const Column column = batch.keys[i];
        key |= static_cast<Key>(rawBits(column, row)) << shift;
        shift += 8 * static_cast<uint32_t>(sizeOf(column.type));
    }
    return key;
}

__global__ void initAggregatesKernel(unsigned long long * aggregates, size_t rows, AggregatesRow initial)
{
    const size_t total = rows * initial.size();
    for (size_t i = blockIdx.x * size_t(blockDim.x) + threadIdx.x; i < total; i += size_t(gridDim.x) * blockDim.x)
        aggregates[i] = initial[i % initial.size()];
}

/// Rows whose key finds no slot within the limit go to `kept_aside`.
template <typename Ref>
__global__ void addRowsKernel(
    Ref ref,
    const Key * slots,
    unsigned long long * aggregates,
    size_t empty_key_row,
    unsigned long long limit,
    unsigned long long * counters,
    Batch batch,
    size_t rows,
    /// The rows kept aside by an earlier pass, or none for the first `rows`.
    const uint32_t * indices,
    uint32_t * kept_aside,
    unsigned long long * num_kept_aside)
{
    const auto words = static_cast<uint32_t>(1 + batch.states.size());
    const unsigned lane = threadIdx.x & 31;
    const size_t stride = size_t(gridDim.x) * blockDim.x;
    for (size_t base = blockIdx.x * size_t(blockDim.x) + (threadIdx.x & ~31u); base < rows; base += stride)
    {
        const size_t i = base + lane;
        bool valid = i < rows;
        const size_t row = valid ? (indices ? indices[i] : i) : 0;
        if (valid && batch.kept)
            valid = (batch.kept[row >> 5] >> (row & 31)) & 1u;
        const Key key = valid ? packKey(batch, row) : Key(0);

        const unsigned valid_lanes = __ballot_sync(full_warp, valid);
        const unsigned peers = __match_any_sync(full_warp, key) & (valid ? valid_lanes : ~valid_lanes);
        const int leader = __ffs(peers) - 1;

        /// Found by the leader; none for rows kept aside or filtered out.
        long long target = -1;
        if (valid && static_cast<int>(lane) == leader)
        {
            if (key == empty_slot)
            {
                atomicMax(&counters[HasEmptyKey], 1ULL);
                target = static_cast<long long>(empty_key_row);
            }
            else if (const auto found = ref.find(key); found != ref.end())
            {
                target = &*found - slots;
            }
            else if (atomicAdd(&counters[Reserved], 1ULL) < limit)
            {
                const auto [slot, inserted] = ref.insert_and_find(key);
                if (inserted)
                    atomicAdd(&counters[Inserted], 1ULL);
                else
                    atomicAdd(&counters[Reserved], ~0ULL);
                target = &*slot - slots;
            }
        }
        target = __shfl_sync(peers, target, leader);

        if (target < 0)
        {
            if (valid)
            {
                unsigned long long position = 0;
                if (static_cast<int>(lane) == leader)
                    position = atomicAdd(num_kept_aside, static_cast<unsigned long long>(__popc(peers)));
                position = __shfl_sync(peers, position, leader);
                kept_aside[position + __popc(peers & ((1u << lane) - 1))] = static_cast<uint32_t>(row);
            }
            continue;
        }

        unsigned long long * aggregate = aggregates + static_cast<size_t>(target) * words;
        if (static_cast<int>(lane) == leader)
            atomicAdd(aggregate, static_cast<unsigned long long>(__popc(peers)));
        for (uint32_t s = 0; s < batch.states.size(); ++s)
        {
            const Op op = batch.states[s].op;
            const unsigned long long value = stateValue(batch.states[s].column, op, row);
            unsigned long long sum = identityOf(op);
            for (unsigned m = peers; m; m &= m - 1)
                sum = combine(op, sum, __shfl_sync(peers, value, __ffs(m) - 1));
            if (static_cast<int>(lane) == leader)
                apply(op, aggregate + 1 + s, sum);
        }
    }
}

template <typename Ref>
__global__ void rehashKernel(
    Ref ref, const Key * slots, const Key * old_slots, size_t old_capacity, const unsigned long long * old_aggregates,
    unsigned long long * aggregates, uint32_t words)
{
    for (size_t i = blockIdx.x * size_t(blockDim.x) + threadIdx.x; i < old_capacity; i += size_t(gridDim.x) * blockDim.x)
    {
        const Key key = old_slots[i];
        if (key == empty_slot)
            continue;
        const size_t row = static_cast<size_t>(&*ref.insert_and_find(key).first - slots);
        for (uint32_t w = 0; w < words; ++w)
            aggregates[row * words + w] = old_aggregates[i * words + w];
    }
}

__device__ inline void store(char * column, uint32_t bytes, size_t row, unsigned long long value)
{
    switch (bytes)
    {
        case 1: reinterpret_cast<uint8_t *>(column)[row] = static_cast<uint8_t>(value); return;
        case 2: reinterpret_cast<uint16_t *>(column)[row] = static_cast<uint16_t>(value); return;
        case 4: reinterpret_cast<uint32_t *>(column)[row] = static_cast<uint32_t>(value); return;
        default: reinterpret_cast<unsigned long long *>(column)[row] = value; return;
    }
}

/// The slots, then the row of the empty key.
__global__ void finalizeKernel(
    const Key * slots, size_t capacity, const unsigned long long * aggregates, uint32_t words, bool has_empty_key, Output output,
    unsigned long long * position)
{
    for (size_t i = blockIdx.x * size_t(blockDim.x) + threadIdx.x; i <= capacity; i += size_t(gridDim.x) * blockDim.x)
    {
        const Key key = i < capacity ? slots[i] : empty_slot;
        if (i < capacity ? key == empty_slot : !has_empty_key)
            continue;
        const size_t row = atomicAdd(position, 1ULL);

        uint32_t shift = 0;
        for (uint32_t k = 0; k < output.keys.size(); ++k)
        {
            const OutputKey & column = output.keys[k];
            const unsigned long long mask = column.bytes == 8 ? ~0ULL : ((1ULL << (8 * column.bytes)) - 1);
            store(column.data, column.bytes, row, (static_cast<unsigned long long>(key) >> shift) & mask);
            shift += 8 * column.bytes;
        }

        const unsigned long long * aggregate = aggregates + i * words;
        for (uint32_t r = 0; r < output.results.size(); ++r)
        {
            const Result & result = output.results[r];
            const unsigned long long word = aggregate[result.word];
            switch (result.kind)
            {
                case GPUAggregationKind::Count:
                    store(result.data, 8, row, aggregate[0]);
                    break;
                case GPUAggregationKind::Mean:
                {
                    const double sum = result.op == Op::SumFloat ? cuda::std::bit_cast<double>(word)
                        : result.op == Op::SumSigned            ? static_cast<double>(static_cast<long long>(word))
                                                                 : static_cast<double>(word);
                    store(result.data, 8, row, cuda::std::bit_cast<unsigned long long>(sum / static_cast<double>(aggregate[0])));
                    break;
                }
                case GPUAggregationKind::Sum:
                case GPUAggregationKind::Min:
                case GPUAggregationKind::Max:
                    store(result.data, result.bytes, row, word);
                    break;
            }
        }
    }
}

__host__ Op sumOpOf(GPUElementType type)
{
    if (type == GPUElementType::Float32 || type == GPUElementType::Float64)
        return Op::SumFloat;
    return isUnsigned(type) ? Op::SumUnsigned : Op::SumSigned;
}

__host__ void checkLaunch(const char * what)
{
    checkCuda(cudaGetLastError(), what);
}

struct FreeHost
{
    void operator()(unsigned long long * count) const { cudaFreeHost(count); }
};

/// A count that the device copies for the host.
using PinnedCount = std::unique_ptr<unsigned long long, FreeHost>;

PinnedCount allocatePinnedCount()
{
    void * count = nullptr;
    checkCuda(cudaMallocHost(&count, sizeof(unsigned long long)), "Cannot allocate pinned memory for a `GROUP BY`");
    return PinnedCount(static_cast<unsigned long long *>(count));
}

}

namespace cuco_group_by
{

/// A state per distinct aggregation of a column: `avg` is a `sum` and the count.
struct Layout
{
    std::vector<GPUElementType> keys;
    std::vector<GPUElementType> values;
    std::vector<GPUGroupByAggregate> aggregates;
    struct StateOf
    {
        Op op;
        /// Of `values`.
        uint32_t column;
    };
    std::vector<StateOf> states;
    /// 0, the count, for a `count`, else 1 + its state.
    std::vector<uint32_t> words_of;

    uint32_t words() const { return 1 + static_cast<uint32_t>(states.size()); }

    AggregatesRow initialAggregates() const
    {
        AggregatesRow row;
        row.push_back(0);
        for (const StateOf & state : states)
            row.push_back(identityOf(state.op));
        return row;
    }
};

Layout layoutOf(GPUSpan<GPUElementType> keys, GPUSpan<GPUElementType> values, GPUSpan<GPUGroupByAggregate> aggregates)
{
    Layout layout{
        .keys = {keys.begin(), keys.end()},
        .values = {values.begin(), values.end()},
        .aggregates = {aggregates.begin(), aggregates.end()},
    };
    for (const GPUGroupByAggregate & aggregate : aggregates)
    {
        if (aggregate.aggregation == GPUAggregationKind::Count)
        {
            layout.words_of.push_back(0);
            continue;
        }
        const GPUElementType type = values[aggregate.column];
        Op op = sumOpOf(type);
        if (aggregate.aggregation == GPUAggregationKind::Min)
            op = isUnsigned(type) ? Op::MinUnsigned : Op::MinSigned;
        else if (aggregate.aggregation == GPUAggregationKind::Max)
            op = isUnsigned(type) ? Op::MaxUnsigned : Op::MaxSigned;

        const auto same = [&](const Layout::StateOf & state) { return state.op == op && state.column == aggregate.column; };
        auto state = std::find_if(layout.states.begin(), layout.states.end(), same);
        if (state == layout.states.end())
            state = layout.states.insert(state, {.op = op, .column = aggregate.column});
        layout.words_of.push_back(1 + static_cast<uint32_t>(state - layout.states.begin()));
    }
    return layout;
}

/** The table, the last batch of each stream that fills it, and then the groups, all under one mutex. The batch of a stream is
  * resolved when its next batch comes, or when the stream is finished: only then are the rows it kept aside known, and its
  * columns alive till then. The groups are finalized at the first bucket, and come out in slices, one per bucket, the last ones
  * empty.
  */
class GroupBy
{
public:
    GroupBy(Layout layout_, size_t expected_groups, size_t num_buckets_, cuda::stream_ref stream_)
        : layout(std::move(layout_))
        , num_buckets(num_buckets_)
        , stream(stream_)
        , counters(NumCounters * sizeof(unsigned long long), stream)
        , grown(stream)
    {
        checkCuda(cudaMemsetAsync(counters.data(), 0, counters.size(), stream.get()), "Cannot clear the counters of a `GROUP BY`");
        /// Past its load the table would grow at the last of the expected groups.
        const auto expected_capacity = static_cast<size_t>(static_cast<double>(expected_groups) / max_load * 1.1);
        table = makeTable(std::max(initial_capacity, expected_capacity));
        grown.record(stream);
    }

    ~GroupBy()
    {
        /// The groups are freed on the stream of the table once the buckets are done with them on theirs.
        try
        {
            for (const cuda::stream_ref bucket_stream : bucket_streams)
                stream.wait(bucket_stream);
        }
        catch (...) // NOLINT(bugprone-empty-catch): a destructor does not throw.
        {
        }
        /// Of a stream not finished, as on a cancel: freed on the stream of the table, as the stream may be gone.
        for (auto & [_, state] : streams)
        {
            cudaEventSynchronize(state->done.get());
            state->kept_aside.set_stream(stream);
            state->num_kept_aside.set_stream(stream);
        }
    }

    void addBatch(GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept, cuda::stream_ref batch_stream)
    {
        if (keys.size() != layout.keys.size() || values.size() != layout.values.size())
            throwGPUError("a batch of other columns than its `GROUP BY` takes");
        const size_t rows = keys.empty() ? 0 : keys[0].rows();
        if (rows > std::numeric_limits<uint32_t>::max())
            throwGPUError(("a batch of " + std::to_string(rows) + " rows for a `GROUP BY` in a hash table").c_str());
        if (!kept.keepsAll() && kept.rows != rows)
            throwGPUError(("a filter of " + std::to_string(kept.rows) + " rows over " + std::to_string(rows)).c_str());

        Batch batch;
        for (size_t i = 0; i < keys.size(); ++i)
            batch.keys.push_back(columnOf(keys[i], layout.keys[i], rows));
        for (const Layout::StateOf & state : layout.states)
            batch.states.push_back({.column = columnOf(values[state.column], layout.values[state.column], rows), .op = state.op});
        batch.kept = kept.words;

        const std::lock_guard lock(mutex);
        if (finalized)
            throwGPUError("a batch after the groups of a `GROUP BY` were finalized");
        BatchState & state = stateOf(batch_stream);
        resolve(state);
        if (rows == 0)
            return;
        state.batch = batch;
        launch(state, rows, nullptr);
    }

    void finishStream(cuda::stream_ref batch_stream)
    {
        const std::lock_guard lock(mutex);
        const auto it = streams.find(batch_stream.get());
        if (it == streams.end())
            return;
        BatchState & state = *it->second;
        resolve(state);
        /// The stream may go before the table: what it allocated is freed on the stream of the table, after its work.
        stream.wait(state.done);
        state.kept_aside.set_stream(stream);
        state.num_kept_aside.set_stream(stream);
    }

    size_t finalizeBucket(size_t bucket, cuda::stream_ref bucket_stream)
    {
        const std::lock_guard lock(mutex);
        if (!finalized)
            finalize();
        if (bucket_stream != stream)
        {
            bucket_stream.wait(stream);
            bucket_streams.push_back(bucket_stream);
        }
        return end(bucket) - begin(bucket);
    }

    DeviceColumnView key(size_t bucket, size_t index) const { return slice(layout.keys[index], outputs[index], bucket); }

    DeviceColumnView value(size_t bucket, size_t index) const
    {
        return slice(layout.aggregates[index].result_type, outputs[layout.keys.size() + index], bucket);
    }

private:
    void finalize()
    {
        for (auto & [_, state] : streams)
        {
            if (state->batch)
                throwGPUError("the groups of a `GROUP BY` finalized before all its streams were finished");
            stream.wait(state->done);
        }

        unsigned long long host_counters[NumCounters] = {};
        checkCuda(cudaMemcpyAsync(host_counters, counters.data(), sizeof(host_counters), cudaMemcpyDeviceToHost, stream.get()),
            "Cannot copy the counters of a `GROUP BY`");
        checkCuda(cudaStreamSynchronize(stream.get()), "Cannot wait for the groups of a `GROUP BY`");
        const bool has_empty_key = host_counters[HasEmptyKey] != 0;
        num_groups = static_cast<size_t>(host_counters[Inserted]) + (has_empty_key ? 1 : 0);
        finalized = true;

        Output output;
        for (const GPUElementType key : layout.keys)
        {
            const auto bytes = static_cast<uint32_t>(sizeOf(key));
            outputs.emplace_back(num_groups * bytes, stream);
            output.keys.push_back({.data = static_cast<char *>(outputs.back().data()), .bytes = bytes});
        }
        for (size_t r = 0; r < layout.aggregates.size(); ++r)
        {
            const auto bytes = static_cast<uint32_t>(sizeOf(layout.aggregates[r].result_type));
            const uint32_t word = layout.words_of[r];
            outputs.emplace_back(num_groups * bytes, stream);
            output.results.push_back({
                .data = static_cast<char *>(outputs.back().data()),
                .kind = layout.aggregates[r].aggregation,
                .word = word,
                .op = word == 0 ? Op::SumUnsigned : layout.states[word - 1].op,
                .bytes = bytes,
            });
        }

        if (num_groups != 0)
        {
            rmm::device_buffer position(sizeof(unsigned long long), stream);
            checkCuda(cudaMemsetAsync(position.data(), 0, position.size(), stream.get()), "Cannot clear a counter of a `GROUP BY`");
            finalizeKernel<<<grid(table->capacity + 1), threads_per_block, 0, stream.get()>>>(
                table->set.data(), table->capacity, aggregatesOf(*table), layout.words(), has_empty_key, output,
                static_cast<unsigned long long *>(position.data()));
            checkLaunch("Cannot launch the kernel that gathers the groups of a `GROUP BY`");
        }
        table.reset();
        num_slices = std::clamp<size_t>(num_groups / min_rows_per_slice, 1, num_buckets);
    }

    size_t begin(size_t bucket) const { return bucket < num_slices ? num_groups * bucket / num_slices : num_groups; }
    size_t end(size_t bucket) const { return bucket < num_slices ? num_groups * (bucket + 1) / num_slices : num_groups; }

    DeviceColumnView slice(GPUElementType type, const rmm::device_buffer & column, size_t bucket) const
    {
        const size_t first = begin(bucket);
        return DeviceFixedColumn{
            .element_type = type, .data = static_cast<const char *>(column.data()) + first * sizeOf(type), .rows = end(bucket) - first};
    }

    using Set = cuco::static_set<
        Key,
        cuco::extent<size_t>,
        cuda::thread_scope_device,
        cuda::std::equal_to<Key>,
        cuco::linear_probing<1, cuco::default_hash_function<Key>>,
        rmm::mr::polymorphic_allocator<char>,
        cuco::storage<1>>;

    struct Table
    {
        Set set;
        size_t capacity;
        /// A row of aggregates per slot, and one for the key of the bits of the empty slot.
        rmm::device_buffer aggregates;
        unsigned long long limit;
    };

    struct BatchState
    {
        explicit BatchState(cuda::stream_ref batch_stream_)
            : batch_stream(batch_stream_)
            , num_kept_aside(sizeof(unsigned long long), batch_stream_)
            , host_kept_aside(allocatePinnedCount())
            , done(batch_stream_)
        {
        }

        const cuda::stream_ref batch_stream;
        /// The last batch, until it is resolved.
        std::optional<Batch> batch;
        /// Of the table its last pass went into: if the table grew since, the rows kept aside go into it as it is.
        size_t generation = 0;
        rmm::device_buffer kept_aside;
        rmm::device_buffer num_kept_aside;
        PinnedCount host_kept_aside;
        cuda::event done;
    };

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

    static unsigned long long * aggregatesOf(Table & table) { return static_cast<unsigned long long *>(table.aggregates.data()); }

    std::unique_ptr<Table> makeTable(size_t requested)
    {
        Set set(requested, cuco::empty_key<Key>{empty_slot}, {}, {}, {}, {}, rmm::mr::polymorphic_allocator<char>{}, stream);
        const size_t capacity = set.capacity();
        rmm::device_buffer aggregates((capacity + 1) * layout.words() * sizeof(unsigned long long), stream);
        auto made = std::make_unique<Table>(Table{
            .set = std::move(set),
            .capacity = capacity,
            .aggregates = std::move(aggregates),
            .limit = static_cast<unsigned long long>(static_cast<double>(capacity) * max_load),
        });
        initAggregatesKernel<<<grid((capacity + 1) * layout.words()), threads_per_block, 0, stream.get()>>>(
            aggregatesOf(*made), capacity + 1, layout.initialAggregates());
        checkLaunch("Cannot launch the kernel that clears the aggregates of a `GROUP BY`");
        return made;
    }

    BatchState & stateOf(cuda::stream_ref batch_stream)
    {
        if (auto it = streams.find(batch_stream.get()); it != streams.end())
            return *it->second;
        /// Into `streams` only once made, since the destructor waits for each state there.
        auto state = std::make_unique<BatchState>(batch_stream);
        return *streams.emplace(batch_stream.get(), std::move(state)).first->second;
    }

    /// Of the batch of `state`, all its rows or those of `indices`.
    void launch(BatchState & state, size_t rows, const uint32_t * indices)
    {
        const cuda::stream_ref batch_stream = state.batch_stream;
        rmm::device_buffer kept_aside(rows * sizeof(uint32_t), batch_stream);
        checkCuda(
            cudaMemsetAsync(state.num_kept_aside.data(), 0, sizeof(unsigned long long), batch_stream.get()),
            "Cannot clear a counter of a `GROUP BY`");
        batch_stream.wait(grown);

        Table & current = *table;
        addRowsKernel<<<grid(rows), threads_per_block, 0, batch_stream.get()>>>(
            current.set.ref(cuco::find, cuco::insert_and_find),
            current.set.data(),
            aggregatesOf(current),
            current.capacity,
            current.limit,
            static_cast<unsigned long long *>(counters.data()),
            *state.batch,
            rows,
            indices,
            static_cast<uint32_t *>(kept_aside.data()),
            static_cast<unsigned long long *>(state.num_kept_aside.data()));
        checkLaunch("Cannot launch the kernel that adds a batch to a `GROUP BY`");
        checkCuda(
            cudaMemcpyAsync(
                state.host_kept_aside.get(), state.num_kept_aside.data(), sizeof(unsigned long long), cudaMemcpyDeviceToHost,
                batch_stream.get()),
            "Cannot copy the count of the rows a `GROUP BY` keeps aside");
        /// Read by the next pass of the stream, freed after it.
        state.kept_aside = std::move(kept_aside);
        state.generation = generation;
        state.done.record(batch_stream);
    }

    /// Adds the rows the last batch of the stream kept aside, after which its columns may go.
    void resolve(BatchState & state)
    {
        while (state.batch)
        {
            state.done.sync();
            const auto rows = static_cast<size_t>(*state.host_kept_aside);
            if (rows == 0)
            {
                state.batch.reset();
                return;
            }
            if (state.generation == generation)
                grow(rows);
            /// Freed on the stream after the pass that reads it.
            const rmm::device_buffer indices = std::move(state.kept_aside);
            launch(state, rows, static_cast<const uint32_t *>(indices.data()));
        }
    }

    /// Once every stream's batches so far are in: room for at least `rows` more keys than the limit.
    void grow(size_t rows)
    {
        for (auto & [_, state] : streams)
            stream.wait(state->done);

        Table & old = *table;
        const auto needed = static_cast<size_t>(static_cast<double>(old.limit + rows) / max_load) + 1;
        auto grown_table = makeTable(std::max(min_growth * old.capacity, needed));

        rehashKernel<<<grid(old.capacity), threads_per_block, 0, stream.get()>>>(
            grown_table->set.ref(cuco::insert_and_find), grown_table->set.data(), old.set.data(), old.capacity, aggregatesOf(old),
            aggregatesOf(*grown_table), layout.words());
        checkLaunch("Cannot launch the kernel that grows the hash table of a `GROUP BY`");
        const size_t words = layout.words();
        checkCuda(
            cudaMemcpyAsync(
                aggregatesOf(*grown_table) + grown_table->capacity * words,
                aggregatesOf(old) + old.capacity * words,
                words * sizeof(unsigned long long),
                cudaMemcpyDeviceToDevice,
                stream.get()),
            "Cannot copy the group of the empty key of a `GROUP BY`");
        /// The keys reserved are those inserted: the tries past the limit took none.
        unsigned long long * device_counters = static_cast<unsigned long long *>(counters.data());
        checkCuda(
            cudaMemcpyAsync(
                device_counters + Reserved, device_counters + Inserted, sizeof(unsigned long long), cudaMemcpyDeviceToDevice, stream.get()),
            "Cannot reset the reservations of a `GROUP BY`");

        table = std::move(grown_table);
        ++generation;
        grown.record(stream);
    }

    const Layout layout;
    const size_t num_buckets;
    const cuda::stream_ref stream;
    std::mutex mutex;
    rmm::device_buffer counters;
    std::unique_ptr<Table> table;
    size_t generation = 0;
    /// Recorded once the table is made or grown: every batch waits for it.
    cuda::event grown;
    std::unordered_map<cudaStream_t, std::unique_ptr<BatchState>> streams;
    bool finalized = false;
    size_t num_groups = 0;
    size_t num_slices = 0;
    std::vector<rmm::device_buffer> outputs;
    /// The streams of the buckets other than that of the table.
    std::vector<cuda::stream_ref> bucket_streams;
};

}

struct CucoGroupBy::Impl : cuco_group_by::GroupBy
{
    using GroupBy::GroupBy;
};

bool CucoGroupBy::canGroup(GPUSpan<GPUElementType> keys, GPUSpan<GPUElementType> values, GPUSpan<GPUGroupByAggregate> aggregates)
{
    if (keys.empty() || keys.size() > max_keys || aggregates.empty() || aggregates.size() > max_results)
        return false;
    size_t key_bytes = 0;
    for (const GPUElementType key : keys)
    {
        if (!isInteger(key))
            return false;
        key_bytes += sizeOf(key);
    }
    if (key_bytes > sizeof(uint64_t))
        return false;

    for (const GPUGroupByAggregate & aggregate : aggregates)
    {
        if (aggregate.aggregation == GPUAggregationKind::Count)
        {
            if (aggregate.result_type != GPUElementType::UInt64)
                return false;
            continue;
        }
        if (aggregate.column >= values.size())
            return false;
        const GPUElementType type = values[aggregate.column];
        if (type == GPUElementType::String)
            return false;
        switch (aggregate.aggregation)
        {
            case GPUAggregationKind::Sum:
            case GPUAggregationKind::Mean:
                if (sizeOf(aggregate.result_type) != sizeof(uint64_t))
                    return false;
                break;
            case GPUAggregationKind::Min:
            case GPUAggregationKind::Max:
                if (!isInteger(type) || aggregate.result_type != type)
                    return false;
                break;
            case GPUAggregationKind::Count:
                break;
        }
    }
    return cuco_group_by::layoutOf(keys, values, aggregates).states.size() <= max_states;
}

/// Each of the calls below is `guarded`: CCCL, cuco and rmm throw exceptions of libstdc++.

CucoGroupBy::CucoGroupBy(
    GPUSpan<GPUElementType> keys,
    GPUSpan<GPUElementType> values,
    GPUSpan<GPUGroupByAggregate> aggregates,
    size_t expected_groups,
    size_t num_buckets,
    cuda::stream_ref stream)
{
    if (!canGroup(keys, values, aggregates))
        throwGPUError("a `GROUP BY` in a hash table of keys or aggregates it does not take");
    if (stream.get() == cudaStreamLegacy || stream.get() == nullptr)
        throwGPUError("a `GROUP BY` in a hash table on the device's default stream, which every other stream waits for");
    if (num_buckets == 0)
        throwGPUError("a `GROUP BY` in a hash table of no buckets");
    impl = guarded("making a `GROUP BY` in a hash table", [&]
    {
        return std::make_unique<Impl>(cuco_group_by::layoutOf(keys, values, aggregates), expected_groups, num_buckets, stream);
    });
}

CucoGroupBy::~CucoGroupBy() = default;

void CucoGroupBy::addBatch(GPUSpan<DeviceColumnView> keys, GPUSpan<DeviceColumnView> values, DeviceBitmask kept, cuda::stream_ref stream)
{
    guarded("adding a batch to a `GROUP BY` in a hash table", [&]
    {
        impl->addBatch(keys, values, kept, stream);
    });
}

void CucoGroupBy::finishStream(cuda::stream_ref stream)
{
    guarded("finishing a stream of a `GROUP BY` in a hash table", [&]
    {
        impl->finishStream(stream);
    });
}

size_t CucoGroupBy::finalizeBucket(size_t bucket, cuda::stream_ref stream)
{
    return guarded("finalizing a `GROUP BY` in a hash table", [&] { return impl->finalizeBucket(bucket, stream); });
}

DeviceColumnView CucoGroupBy::key(size_t bucket, size_t index) const
{
    return impl->key(bucket, index);
}

DeviceColumnView CucoGroupBy::value(size_t bucket, size_t index) const
{
    return impl->value(bucket, index);
}

}
