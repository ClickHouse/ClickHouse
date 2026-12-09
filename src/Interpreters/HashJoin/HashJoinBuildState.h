#pragma once

#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/JoinKeySketch.h>
#include <Interpreters/JoinUtils.h>
#include <Common/CacheLine.h>
#include <Common/PODArray.h>
#include <Common/SharedMutex.h>
#include <Common/Stopwatch.h>

#include <condition_variable>
#include <cstdint>
#include <exception>
#include <limits>
#include <optional>

namespace DB
{

class QueryStatus;
using QueryStatusPtr = std::shared_ptr<QueryStatus>;

/// A stored block that waits for its insert, and what `HashJoin::prepareWaitingBlock` prepared for it.
struct HashJoinWaitingBlock
{
    /// In the list of build stream `stream`.
    HashJoin::StoredBlocksList::iterator block;
    size_t stream = 0;
    /// Empty when the keys were built ahead (`hashed`, packed `String`): the insert then reads only `saved_keys.prebuilt_keys`.
    VectorWithMemoryTracking<WaitingKeySource> key_sources;
    /// The null map merged from several `Nullable` keys, or the null map of keys built ahead. Otherwise the insert takes the
    /// null map of its key column again.
    ColumnPtr null_map_holder;
    JoinCommon::JoinMask join_mask;
    /// With `OR`, the keys of clause `i` end at `clause_key_ends[i]` in `key_sources`, and its `ON` mask is `clause_masks[i]`.
    VectorWithMemoryTracking<size_t> clause_key_ends;
    VectorWithMemoryTracking<JoinCommon::JoinMask> clause_masks;
    SavedKeys saved_keys;
    /// The stored columns were copied to fit when the block was added, so a round that shrinks does not copy them again.
    bool shrunk = false;
    /// The bytes of the saved keys, the converted key columns, the `ON` masks, and the null map if the stored columns do not hold
    /// it. They count in `waiting_metadata_size` and `spill_budget`.
    size_t bytes = 0;

    void clearMetadata(HashJoin & join);
};

/// A waiting block before its store, and the key columns and null map that `HashJoin::prepareWaitingBlock` read.
struct HashJoinPreparedBlock
{
    HashJoinWaitingBlock waiting;
    ColumnRawPtrs key_columns;
    ConstNullMapPtr null_map = nullptr;
};

/// What the build streams and the rounds of a `HashJoin` share.
struct HashJoinBuildState
{
    struct alignas(CH_CACHE_LINE_SIZE) Stream
    {
        /// The stream appends under shared `round_mutex`. A round takes the blocks, or gives them back after a throw, under it
        /// exclusively, or after the streams end.
        VectorWithMemoryTracking<HashJoinWaitingBlock> blocks;
        /// Written only by the stream. Created at its first block, and then published for the refresh.
        std::unique_ptr<JoinKeySketch> sketch;
        std::atomic<JoinKeySketch *> published_sketch{nullptr};
        /// The rows of the blocks the stream stored, raised only after the sketch took their keys.
        std::atomic<size_t> sketched_rows{0};
        /// The stream stopped at a `break` limit: the blocks it brings from now on are not joined, and a round joins none of
        /// its blocks after `joins_up_to`.
        std::atomic<bool> stopped{false};
        size_t joins_up_to = std::numeric_limits<size_t>::max();
        /// The period of `known_key_filter_period` in which a block of this stream had more than half of its rows with new keys: the
        /// stream stores its blocks whole until the next period. Only the stream touches it, and the match words of its lookups.
        size_t known_key_filter_skipped_period = 0;
        PaddedPODArray<UInt64> known_key_words;

        void stopAt(size_t block_no)
        {
            stopped.store(true, std::memory_order_relaxed);
            joins_up_to = std::min(joins_up_to, block_no);
        }
    };

    explicit HashJoinBuildState(size_t num_streams)
        : streams(num_streams)
    {
    }

    JoinKeySketch & sketchOf(size_t stream)
    {
        auto & stream_state = streams[stream];
        if (!stream_state.sketch)
        {
            stream_state.sketch = std::make_unique<JoinKeySketch>();
            stream_state.published_sketch.store(stream_state.sketch.get(), std::memory_order_release);
        }
        return *stream_state.sketch;
    }

    void setFailure()
    {
        std::lock_guard lock(failure_mutex);
        if (!failure)
        {
            failure = std::current_exception();
            failed.store(true, std::memory_order_release);
        }
    }

    void throwIfFailed() const
    {
        if (failed.load(std::memory_order_acquire))
            std::rethrow_exception(failure);
    }

    /// Shared while blocks are added, and held exclusively by an early round: only the rounds write the tables.
    SharedMutex round_mutex;

    /// Coordinates the build streams that help an active multi-worker early round.
    std::mutex early_mutex;
    std::condition_variable early_cv;
    std::shared_ptr<HashJoinRound> active_early_round;
    std::atomic<bool> early_round_busy{false};
    std::atomic<bool> early_round_did_not_fit{false};
    std::atomic<uint64_t> rounds_completed{0};

    std::atomic<bool> failed{false};
    std::exception_ptr failure;
    std::mutex failure_mutex;

    std::shared_ptr<HashJoinRound> last_round;
    std::mutex last_round_mutex;
    std::condition_variable last_round_cv;
    size_t last_round_workers = 0;
    bool last_round_stopped = false;

    VectorWithMemoryTracking<Stream> streams;
    std::atomic<size_t> finished_streams{0};

    /// The rows of the waiting blocks, and their count at the last refresh.
    std::atomic<size_t> waiting_rows{0};
    std::atomic<size_t> rows_at_refresh{0};
    /// The bytes of the keys of the waiting rows of a `String` map, which its arena copies for each new key.
    std::atomic<size_t> waiting_key_bytes{0};
    std::atomic<bool> refreshing{false};

    /// Published by the refresh: what the next round would reserve, its arenas included, for the memory checks of `GraceHashJoin`
    /// and `JoinSwitcher`.
    std::atomic<size_t> estimated_next_round_bytes{0};
    /// The same for the smallest tables that the next round would accept, for the spill check of each block. An estimate, not a
    /// reservation: a block is taken only if this much room stays after it, and the round acquires its tables when it opens.
    std::atomic<size_t> estimated_min_next_round_bytes{0};
    /// The keys that the tables would hold after the next round.
    std::atomic<size_t> estimated_keys{0};

    /// The union of the sketches. Only the thread that claimed `refreshing`, or `HashJoin::openRound` and
    /// `HashJoin::insertStorageJoinBlock` while no block is added, touches it.
    JoinKeySketch::Union merged_sketch;
    std::atomic<double> repeated_key_share{0};

    /// Bytes currently acquired in `spill_budget` for hash table cells, post-build flags, and arenas.
    std::atomic<size_t> maps_acquired_bytes{0};
    /// Reserved hash table buffer growth not yet consumed by `accountInsertedMapBytes`.
    std::atomic<size_t> unconsumed_table_reserve{0};
    /// The arena growth that the round reserved, not yet consumed by `accountInsertedMapBytes` or held by an insert, see
    /// `HashJoin::reserveArenaBytes`.
    std::atomic<size_t> unconsumed_arena_reserve{0};
    /// Whether the inserts reserve their arena growth before they make it: in a round that checks a limited spill budget. Set
    /// when a round opens.
    std::atomic<bool> reserve_arena_before_insert{false};
    /// Cell-indexed `used_flags` bytes already included in `maps_acquired_bytes`.
    size_t cell_flags_reserved_bytes = 0;

    /// Set once a block came with the limits of the join to check.
    std::atomic<bool> checks_join_size_limits{false};

    /// Fixed before the first block, by the constructor of `HashJoin` and `HashJoin::setSpillBudget`.
    /// The budget has no limit: nothing is refused, and the tables of a round may grow.
    bool spill_budget_unlimited = false;
    bool can_drop_blocks = false;
    bool copies_keys_to_arena = false;
    String right_condition_column;
    bool limit_stops_each_stream = false;
    /// Set by `addBlockToJoin` when an early round should insert the waiting blocks, and cleared by the round.
    std::atomic<bool> early_round_requested{false};
    /// The rows of the blocks that rounds took, kept or dropped, and the rows dropped before they were stored.
    std::atomic<size_t> rows_taken{0};

    /// The known-key filter: while it is on, a build stream drops the rows of a block whose keys the tables hold before it stores
    /// the block, as the next round would drop them. It is on while at least half of the rows still to come are expected to have
    /// such keys. A round decides from the new keys it inserted, and each refresh from the sketch. 0 when it is off, else the
    /// number of the period since it came on, see `Stream::known_key_filter_skipped_period`.
    std::atomic<size_t> known_key_filter_period{0};
    size_t known_key_filter_periods = 0;
    /// The rows dropped before they were stored, which `Stream::sketched_rows` does not count.
    std::atomic<size_t> rows_dropped_before_store{0};
    /// The estimated keys and the rows seen, the rows dropped before they were stored included, at the last decision of the
    /// refresh, and the keys of the tables and `rows_taken` at the end of the last round. Only the refresh and the rounds touch them.
    struct KeyAndRowCounts
    {
        size_t keys = 0;
        size_t rows = 0;
    };
    std::optional<KeyAndRowCounts> counts_at_last_refresh;
    KeyAndRowCounts counts_at_last_round;

    /// An early round that dropped no block turns the new-key rate check off for the rest of the build.
    std::atomic<bool> new_key_rate_check_off{false};
    /// A round reached a `break` limit.
    std::atomic<bool> limit_reached{false};

    /// The new-key rate check of the refresh: the estimate and the rows at the end of the last window, and how many windows
    /// with few new keys came in a row. Only the refresh touches it, and a round starts it again.
    struct NewKeyRateCheck
    {
        bool started = false;
        size_t keys = 0;
        size_t rows = 0;
        size_t low_rate_windows = 0;
        size_t low_rate_rows = 0;
        bool fired = false;
    };
    NewKeyRateCheck new_key_rate_check;

    /// Resets per-round waiting counters once `openRound` takes the waiting blocks.
    void resetWaitingCounters()
    {
        waiting_rows.store(0, std::memory_order_relaxed);
        rows_at_refresh.store(0, std::memory_order_relaxed);
        waiting_key_bytes.store(0, std::memory_order_relaxed);
        estimated_next_round_bytes.store(0, std::memory_order_relaxed);
        estimated_min_next_round_bytes.store(0, std::memory_order_relaxed);
        early_round_requested.store(false, std::memory_order_relaxed);
        new_key_rate_check = {};
    }
};

/// A round inserts the blocks that wait in the build streams into the tables. An early round runs while the right side is still
/// read: to free the blocks whose keys the tables hold or the metadata that the waiting blocks keep, or to check the limits of the
/// join. The last round inserts the blocks that still wait once no more come, in one build step: `SpillingHashJoin::beginNextBuildStep`
/// or `GraceHashJoin::beginNextBucketBuildStep` returns N, and up to N threads call `runBuildStep`, possibly at the same time.
/// `insertWaitingBlocks` calls it once itself.
///
/// The blocks of one round, and what its inserts share. Several build streams may insert its blocks at the same time.
struct HashJoinRound
{
    explicit HashJoinRound(HashJoin & join_)
        : join(join_)
    {
    }
    ~HashJoinRound();

    HashJoin & join;
    VectorWithMemoryTracking<HashJoinWaitingBlock> blocks;
    enum class BlockState : uint8_t
    {
        Waiting,
        Kept,
        Dropped
    };
    /// Each worker writes the states of the blocks it takes.
    VectorWithMemoryTracking<BlockState> block_states;
    /// Number of kept blocks already at the front of each build stream's list before `blocks`. Cleared once
    /// `HashJoin::shrinkEarlierRoundBlocks` has shrunk them.
    VectorWithMemoryTracking<size_t> kept_before;
    std::atomic<size_t> next_block{0};
    /// With one worker, the blocks from this index on have no rows in the tables.
    std::atomic<size_t> inserts_begun{0};
    std::atomic<size_t> workers{0};
    /// Active helper threads in `helpEarlyRound`, guarded by `HashJoinBuildState::early_mutex`.
    size_t helpers = 0;
    std::atomic<bool> stop{false};
    std::atomic<bool> capacity_limit_reached{false};
    size_t max_workers = 1;
    /// Uninserted block + metadata bytes excluded from per-block `SizeLimits` checks.
    size_t not_inserted_bytes = 0;
    bool checks_join_size_limits = false;
    HashJoin::SpillCheck spill_check = HashJoin::SpillCheck::CountOnly;
    bool last = false;
    bool closed = false;
    bool shrink_stored_blocks = false;
    QueryStatusPtr query_status;
    /// What `MemoryReservation::tryReserveGrowth` holds for the tables of the round, until its end.
    size_t reserved_growth = 0;
    Stopwatch watch;
};

}
