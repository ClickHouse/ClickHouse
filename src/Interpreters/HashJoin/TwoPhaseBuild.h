#pragma once

#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/JoinKeySketch.h>
#include <Interpreters/JoinUtils.h>
#include <Common/CacheLine.h>
#include <Common/Stopwatch.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <atomic>
#include <limits>
#include <memory>
#include <optional>
#include <vector>

namespace DB
{

class QueryStatus;
using QueryStatusPtr = std::shared_ptr<QueryStatus>;

/// A stored block that waits for its insert, and what its arrival prepared for it.
struct HashJoinWaitingBlock
{
    /// In the list of build stream `stream`.
    HashJoin::StoredBlocksList::iterator block;
    size_t stream = 0;
    /// Empty when the arrival built the keys ahead (`hashed`, packed `String`): the insert then reads only `arrived.prebuilt_keys`.
    std::vector<WaitingKeySource> key_sources;
    /// The null map merged from several `Nullable` keys, or the null map of keys built ahead. Otherwise the insert takes the
    /// null map of its key column again.
    ColumnPtr null_map_holder;
    ConstNullMapPtr null_map = nullptr;
    JoinCommon::JoinMask join_mask;
    ArrivedRows arrived;
    /// An insert on arrival stopped in this block at a full bucket. Keys in the tables point into it, so the round keeps it.
    bool partly_inserted = false;
    /// The stored columns were copied to fit when the block arrived, so a round that shrinks does not copy them again.
    bool shrunk = false;
    /// What all of the above allocates beyond the stored columns. It counts in `waiting_size`.
    size_t bytes = 0;
};

/// The state of the two-phase build of a `HashJoin` with a spill budget, see `HashJoin::setSpillBudget`.
struct TwoPhaseBuild
{
    struct alignas(CH_CACHE_LINE_SIZE) Stream
    {
        /// Only the stream appends. A round takes the blocks at its open, while no block arrives.
        VectorWithMemoryTracking<HashJoinWaitingBlock> blocks;
        /// Written only by the stream. Created at its first block, and then published for the refresh.
        std::unique_ptr<JoinKeySketch> sketch;
        std::atomic<JoinKeySketch *> published{nullptr};
        /// The rows of the blocks the stream stored, raised only after the sketch took their keys.
        std::atomic<size_t> sketched_rows{0};
        /// The stream stopped at a `break` limit, see `HashJoin::limitStopsStream`: the blocks it brings from now on are not
        /// joined, and a round joins none of its blocks after `joins_up_to`. Only the one worker of a round that checks the
        /// limits, or the close of a round, writes `joins_up_to`.
        std::atomic<bool> stopped{false};
        size_t joins_up_to = std::numeric_limits<size_t>::max();

        /// Block `block_no` of the stream is the last it joins, with a `break` limit reached.
        void stopAt(size_t block_no)
        {
            stopped.store(true, std::memory_order_relaxed);
            joins_up_to = std::min(joins_up_to, block_no);
        }
    };

    explicit TwoPhaseBuild(size_t num_streams) : streams(num_streams) {}

    JoinKeySketch & sketchOf(size_t stream)
    {
        auto & stream_state = streams[stream];
        if (!stream_state.sketch)
        {
            stream_state.sketch = std::make_unique<JoinKeySketch>();
            stream_state.published.store(stream_state.sketch.get(), std::memory_order_release);
        }
        return *stream_state.sketch;
    }

    VectorWithMemoryTracking<Stream> streams;

    /// The rows of the waiting blocks, and their count at the last refresh.
    std::atomic<size_t> waiting_rows{0};
    std::atomic<size_t> rows_at_refresh{0};
    /// The bytes of the keys of the waiting rows of a `String` map, which its arena copies for each new key.
    std::atomic<size_t> waiting_key_bytes{0};
    std::atomic<bool> refreshing{false};

    /// Published by the refresh for the spill check of each block: what the next round would reserve and its arena would take.
    std::atomic<size_t> next_round_bytes{0};
    /// The smallest tables that the next round would accept, for the check against the memory limits.
    std::atomic<size_t> next_round_min_bytes{0};
    /// The keys that the tables would hold after the next round.
    std::atomic<size_t> estimated_keys{0};

    /// The union of the sketches. Only the thread that claimed `refreshing`, or `HashJoin::openRound` while no block arrives,
    /// touches it.
    JoinKeySketch::Union sketches;
    std::atomic<double> repeated_share{0};

    /// What the round reserved and has not released yet: each slot releases what its buckets add to the held bytes.
    std::atomic<size_t> round_reserved{0};
    /// From the open of a round to its close. Set and cleared under the exclusive lock of the owner, and read by arrivals under the
    /// shared one. An early round inserts while blocks arrive, so while it is set an arrival must not read the tables.
    bool round_open = false;

    /// Set once a block came with the limits of the join to check.
    std::atomic<bool> checks_limits{false};

    /// What is fixed for the join, read once, see `HashJoin::setSpillBudget`.
    bool drops_blocks = false;
    bool flag_per_row = false;
    bool string_keys = false;
    /// The column of the right side's `ON` condition, and whether a `RIGHT` or `FULL` join keeps the rows that it filters out.
    String right_condition_column;
    bool keeps_filtered_rows = false;
    SizeLimits limits;
    /// See `HashJoin::setSpillBudget`.
    bool limit_stops_each_stream = false;
    /// The last build of this join found that repeated keys dominate, see `HashJoin::repeatsDominate`. Its first block then gets
    /// an early round.
    bool remembered_repeats = false;
    std::atomic<bool> first_block_round{false};
    /// Set by an arrival when an early round should insert the waiting blocks, and cleared by the round.
    std::atomic<bool> round_wanted{false};
    /// Set with `round_wanted` when the waiting blocks could reach a limit of the join.
    std::atomic<bool> limits_want_round{false};
    /// While a round is open: the keys the tables hold at most once it closes, and the buffers they had at its open, because its
    /// workers resize them. Set at its open, under the exclusive lock.
    size_t round_keys_bound = 0;
    HashJoin::TableBuffers round_buffers;
    /// The rows of the blocks that rounds and inserts on arrival took, kept or dropped, and of the blocks dropped unstored.
    std::atomic<size_t> rows_taken{0};

    /// After an early round that dropped at least 15 of every 16 of its rows, each block of a join that drops blocks goes
    /// straight into the tables. A block that fills a bucket above `insert_on_arrival_max_fill_percent` ends it: the blocks
    /// after it wait again, and the next round sizes the tables again.
    static constexpr size_t insert_on_arrival_max_fill_percent = 60;
    std::atomic<bool> insert_on_arrival{false};
    /// The sketches do not count the keys that the inserts on arrival added. A round adds them up under the exclusive lock:
    /// `direct_keys` are those added before the last round, and the tables held `keys_after_round` after it.
    size_t direct_keys = 0;
    size_t keys_after_round = 0;
    /// An early round that dropped no block turns the keys-stopped test off for the rest of the build.
    bool keys_stopped_test_off = false;
    /// A round reached a `break` limit.
    std::atomic<bool> limit_reached{false};

    /// The keys-stopped test of the refresh: the estimate and the rows at the end of the last window, and how many quiet
    /// windows came in a row. Only the refresh touches it, and a round starts it again.
    struct KeysStoppedTest
    {
        bool started = false;
        size_t keys = 0;
        size_t rows = 0;
        size_t quiet_windows = 0;
    };
    KeysStoppedTest keys_stopped;

    /// At the open of a round: what arrives from now on waits for the next round. The sketches keep counting the keys of all
    /// the rounds.
    void startWaiting()
    {
        waiting_rows.store(0, std::memory_order_relaxed);
        rows_at_refresh.store(0, std::memory_order_relaxed);
        waiting_key_bytes.store(0, std::memory_order_relaxed);
        /// The round reserved its tables, so the spill check of a block no longer adds them. The next refresh plans the next round.
        next_round_bytes.store(0, std::memory_order_relaxed);
        next_round_min_bytes.store(0, std::memory_order_relaxed);
        round_wanted.store(false, std::memory_order_relaxed);
        limits_want_round.store(false, std::memory_order_relaxed);
        keys_stopped = {};
    }
};

/// The blocks of one round, and what its inserts share. The build streams insert shares of it at the same time. Dropping it
/// releases what the round still holds, whether it closed or not.
struct HashJoinRound
{
    explicit HashJoinRound(HashJoin & join_) : join(join_) {}
    ~HashJoinRound();

    HashJoin & join;
    VectorWithMemoryTracking<HashJoinWaitingBlock> blocks;
    enum class BlockState : uint8_t { Waiting, Kept, Dropped };
    /// Each worker writes the states of the blocks it takes.
    VectorWithMemoryTracking<BlockState> block_states;
    /// The first waiting block of each build stream: the kept blocks of the earlier rounds come before it in its list.
    VectorWithMemoryTracking<std::optional<HashJoin::StoredBlocksList::iterator>> first_waiting;
    std::atomic<size_t> next_block{0};
    std::atomic<size_t> workers{0};
    std::atomic<bool> stop{false};
    std::atomic<bool> full{false};
    /// How many streams may insert: 1 when the limits are checked or the join has one slot.
    size_t max_workers = 1;
    /// What the limits must not count, as an insert on arrival would not hold it: the blocks the round did not insert yet, and
    /// what their arrival prepared. Only one worker checks the limits, so this needs no lock.
    size_t not_inserted_bytes = 0;
    bool checks_limits = false;
    bool checked = false;
    bool last = false;
    /// `HashJoin::endRound` ran.
    bool closed = false;
    /// Whether the join shrinks its blocks: each kept block of this round right after its own insert, unless it was shrunk on
    /// arrival. The kept blocks of the earlier rounds shrink at the open of a round that checks the limits, or as soon as it
    /// decides to shrink, and otherwise at the close.
    bool shrinks = false;
    /// `HashJoin::shrinkEarlierRoundBlocks` ran.
    bool earlier_blocks_shrunk = false;
    QueryStatusPtr query_status;
    Stopwatch watch;
};

}
