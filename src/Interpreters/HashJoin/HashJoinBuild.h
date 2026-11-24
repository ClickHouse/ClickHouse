#pragma once

#include <Columns/ColumnNullable.h>
#include <Columns/IColumn.h>
#include <Common/HyperLogLogCounter.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/PODArray.h>
#include <Common/SharedMutex.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/HashJoin/ScatteredBlock.h>
#include <Interpreters/JoinUtils.h>
#include <QueryPipeline/SizeLimits.h>
#include <base/types.h>

#include <atomic>
#include <exception>
#include <list>
#include <memory>
#include <mutex>
#include <optional>

namespace DB
{

/// The distinct-key sketch of one build stream and one `ON` disjunct (the live mode of `HyperLogLogCounter`). The input is
/// the low 32 bits of the hash that the map computes for the key; `insert` applies `fmix32` itself.
using JoinKeySketch = LiveHyperLogLogCounter;

struct WaitingBlockRecord
{
    struct Clause
    {
        /// The prepared key columns, by pointer. `key_holders` below keeps them alive.
        ColumnRawPtrs key_columns;
        /// The positions in `key_holders` of the key columns of this disjunct.
        VectorWithMemoryTracking<size_t> key_positions;
        ConstNullMapPtr null_map = nullptr;
        ColumnPtr null_map_holder;
        JoinCommon::JoinMask join_mask;
        /// A row with a `NULL` key was skipped. A single-row table keeps such a block.
        bool skipped_null_key = false;

        /// 1 = the row is not inserted. Empty when no row is skipped.
        PaddedPODArray<UInt8> skip;
        /// Bits 16..31 of the map hash; the scatter turns it into the partition id in place.
        PaddedPODArray<UInt16> route;
        PaddedPODArray<UInt128> key128;
        PaddedPODArray<UInt64> hash64;
    };

    StoredBlock * stored = nullptr;
    std::list<StoredBlock>::iterator stored_it;
    /// When the stored block was dropped at once (`block_dropped`): its selector and number, without columns.
    std::optional<StoredBlock> dropped_block;
    UInt32 block_no = 0;
    size_t rows = 0;
    bool keeps_block = false;
    bool block_dropped = false;
    Columns key_holders;
    /// For each of `key_holders`, the position in the stored block's `columns` it was prepared from, or -1.
    VectorWithMemoryTracking<Int32> key_holder_sources;
    VectorWithMemoryTracking<Clause> clauses;
    size_t allocated_bytes = 0;
    size_t string_key_bytes = 0;
    size_t nullmap_bytes = 0;
    size_t counted_waiting_bytes = 0;

    [[nodiscard]] size_t computeAllocatedBytes() const;
};

using WaitingBlockList = ListWithMemoryTracking<WaitingBlockRecord>;

enum class JoinWaitEnd : uint8_t
{
    NotYet,
    BuildFinish,
    RowLimit,
    ByteLimit,
    RepeatsOnly,
    RememberedVerdict,
    Backstop,
    MemoryBound,
};

struct JoinPartitionPlan
{
    size_t partition_bits = 0;
    size_t cells_per_partition = 0;
    bool robin_hood = false;
};

/// A reserve is an estimate, so cap it at the spill budget. The maps of all disjuncts have one type, so any of them gives `cell_size`.
inline size_t capReserveAtSpillBudget(size_t keys, size_t max_reserve_bytes, size_t cell_size)
{
    /// `HashTableGrowerWithPrecalculation::set` keeps a buffer at most half full and rounds its size up to a power of two.
    static constexpr size_t max_cells_per_key = 4;
    /// `SpillingHashJoin` switches to `GraceHashJoin` at half of the budget, so the reserve stays under that half.
    static constexpr size_t budget_divisor = 2;

    if (!keys || !max_reserve_bytes)
        return keys;
    return std::min(keys, max_reserve_bytes / (budget_divisor * max_cells_per_key * cell_size));
}

/// `buffer_bytes_for_reserve(keys, robin_hood)` returns the partition buffer bytes for `keys` reserved keys.
JoinPartitionPlan choosePartitionPlan(
    size_t estimate,
    size_t waiting_rows,
    size_t num_build_streams,
    size_t parallel_hash_join_threshold,
    bool early,
    bool robin_hood_setting,
    size_t (*buffer_bytes_for_reserve)(size_t keys, bool robin_hood));

struct HashJoinBuildState
{
    struct Stream
    {
        WaitingBlockList waiting;
        /// One per `ON` disjunct; published through `sketches` once it exists.
        VectorWithMemoryTracking<std::unique_ptr<JoinKeySketch>> sketch_storage;
        VectorWithMemoryTracking<std::atomic<JoinKeySketch *>> sketches;
        std::atomic<size_t> rows = 0;
        /// The rows whose keys `sketches` hold, over the whole build. Raised only after their keys are fed.
        std::atomic<size_t> sketched_rows = 0;
    };

    struct Clause
    {
        std::unique_ptr<JoinKeySketch> merged;
        std::atomic<size_t> estimate = 0;
        bool baseline_taken = false;
        /// The windows in a row, since the baseline, in which the keys stopped arriving.
        size_t repeats_windows = 0;
        size_t prev_rows = 0;
        size_t prev_estimate = 0;
    };

    std::atomic<bool> partitioned = false;
    bool can_end_early = false;
    bool drops_blocks = false;
    std::atomic<bool> flags_per_cell = false;
    SizeLimits wait_limits;
    size_t memory_bound_bytes = 0;
    size_t backstop_bytes = 0;
    /// The verdict of the statistics cache. Only a join that `drops_blocks` acts on it; another one stores it back unchanged.
    bool remembered_repeats_dominate = false;
    /// False when the cached size replaces the estimate at the finish and nothing reads it while the build waits.
    bool feed_partitioned_sketch = true;
    std::atomic<size_t> cached_keys = 0;
    std::atomic<size_t> string_key_bytes = 0;

    VectorWithMemoryTracking<Stream> streams;
    VectorWithMemoryTracking<Clause> clauses;

    /// Taken shared by every `addBlockToJoin` of a join that `can_end_early`, and exclusively by a round.
    SharedMutex round_mutex;
    std::atomic<bool> round_claimed = false;
    std::atomic<bool> end_wait = false;
    std::atomic<bool> built_early = false;
    std::atomic<bool> refreshing = false;
    std::atomic<size_t> last_refresh_rows = 0;
    std::atomic<bool> build_failed = false;
    std::exception_ptr failure;
    std::mutex failure_mutex;
    std::atomic<bool> stop_reading = false;
    std::atomic<bool> cancelled = false;
    /// Every row that reached the build, also the rows of the blocks it dropped, but not those discarded at a limit.
    std::atomic<size_t> rows_read = 0;
    std::atomic<size_t> waiting_bytes = 0;
    bool drop_kept_blocks_requested = false;
    std::atomic<bool> finished = false;

    VectorWithMemoryTracking<UInt8> referenced;

    size_t waitingRows() const;
};

}
