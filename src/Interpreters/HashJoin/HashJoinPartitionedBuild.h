#pragma once

#include <Core/Joins.h>
#include <Core/TypeId.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/HashJoinBuild.h>
#include <Interpreters/HashJoin/ScatteredBlock.h>
#include <Common/ThreadPool_fwd.h>

#include <absl/functional/function_ref.h>

#include <atomic>
#include <memory>
#include <optional>
#include <span>

namespace DB
{

class HashJoinTable;

namespace JoinPartitionedBuild
{

namespace detail
{

enum class KeyKind : uint8_t
{
    None,
    Number,
    String,
    Prepared,
    Packed,
};

template <HashJoin::Type TYPE>
consteval KeyKind keyKindOf()
{
    using enum HashJoin::Type;
    if constexpr (TYPE == key8 || TYPE == key16 || TYPE == key32 || TYPE == key64)
        return KeyKind::Number;
    else if constexpr (TYPE == key_string || TYPE == key_fixed_string)
        return KeyKind::String;
    else if constexpr (TYPE == hashed || TYPE == key_packed_string)
        return KeyKind::Prepared;
    else if constexpr (TYPE == keys32 || TYPE == keys64 || TYPE == keys128 || TYPE == keys256)
        return KeyKind::Packed;
    else
        return KeyKind::None;
}

}

/// Fills `clause.skip`, `clause.route`, and `clause.key128` / `clause.hash64` for the key type,
/// and inserts every non-skipped row listed in `selector` into `sketch` unless it is null.
void fillClause(
    const HashJoinTable & table,
    WaitingBlockRecord::Clause & clause,
    const ScatteredBlock::Selector & selector,
    JoinKeySketch * sketch);

/// Hashes every non-skipped row listed in `selector` into `sketch`.
void sketchClause(
    const HashJoinTable & table,
    const WaitingBlockRecord::Clause & clause,
    const ScatteredBlock::Selector & selector,
    JoinKeySketch & sketch);

/// Upper bound on the distinct nonzero keys of the busiest partition after the waiting rows are inserted, counting the keys
/// that the partitions already hold. Call it after all streams stopped. Walks the waiting rows on up to `max_threads` threads.
size_t maxPartitionKeysAtFinish(
    const HashJoinTable & table, const HashJoinBuildState & state, size_t clause_idx, size_t partitions, size_t max_threads);

constexpr size_t MIN_ROWS_PER_OWNER = 65536;

/// The cells of each of `partitions` partitions of a plan for `keys` keys, in the given Robin Hood mode.
size_t cellsForKeys(size_t keys, size_t partitions, bool robin_hood);

struct RoundSettings
{
    bool any_take_last_row = false;
    bool keep_right_blocks = false;
    std::optional<TypeIndex> asof_type;
    ASOFJoinInequality asof_inequality{};
    /// Set only for the first round, which creates the partitions with this capacity and mode.
    const JoinPartitionPlan * plan = nullptr;
    /// For a later round, the owners first resize each partition they insert into to at least this many cells; 0 for none.
    size_t target_cells = 0;
    /// At most the number of build streams of the table: owner `i` uses the arena of build stream `i`.
    size_t max_threads = 1;
    bool enable_software_prefetch = true;
};

/// Scatters `blocks` (disjunct `clause_idx`, ascending `block_no`) into partitions and inserts each partition with one owner.
/// Sets `all_values_unique`, marks referenced blocks in `state`, and reports table and arena byte growth via `add_bytes`.
template <typename Maps>
BuildResult buildRound(
    HashJoinTable & table,
    size_t clause_idx,
    std::span<WaitingBlockRecord * const> blocks,
    const RoundSettings & settings,
    const HashJoinBuildState & state,
    absl::FunctionRef<void(size_t)> add_bytes,
    absl::FunctionRef<void()> check_cancelled);

extern template BuildResult buildRound<HashJoin::MapsOne>(
    HashJoinTable &, size_t, std::span<WaitingBlockRecord * const>,
    const RoundSettings &, const HashJoinBuildState &, absl::FunctionRef<void(size_t)>, absl::FunctionRef<void()>);
extern template BuildResult buildRound<HashJoin::MapsAll>(
    HashJoinTable &, size_t, std::span<WaitingBlockRecord * const>,
    const RoundSettings &, const HashJoinBuildState &, absl::FunctionRef<void(size_t)>, absl::FunctionRef<void()>);
extern template BuildResult buildRound<HashJoin::MapsAsof>(
    HashJoinTable &, size_t, std::span<WaitingBlockRecord * const>,
    const RoundSettings &, const HashJoinBuildState &, absl::FunctionRef<void(size_t)>, absl::FunctionRef<void()>);
extern template BuildResult buildRound<HashJoin::MapsSet>(
    HashJoinTable &, size_t, std::span<WaitingBlockRecord * const>,
    const RoundSettings &, const HashJoinBuildState &, absl::FunctionRef<void(size_t)>, absl::FunctionRef<void()>);

/// Runs waves of workers on the calling thread and a pool. The pool keeps its threads between waves, so that a build
/// round starts them once.
class BuildWorkers
{
public:
    explicit BuildWorkers(size_t max_workers);
    ~BuildWorkers();

    /// Runs `work(0)` on the calling thread and `work(1 .. num_workers - 1)` on the pool. `num_workers` must not exceed
    /// `max_workers`. With several workers, an exception from `work` sets `stop` for the others to poll, and the first one
    /// is rethrown after all workers end.
    void run(size_t num_workers, std::atomic<bool> & stop, absl::FunctionRef<void(size_t)> work);

private:
    const size_t max_workers;
    std::unique_ptr<ThreadPool> pool;
};

/// Runs `work` as `BuildWorkers::run` does, with a pool made for this one call.
void runWorkers(size_t num_workers, std::atomic<bool> & stop, absl::FunctionRef<void(size_t)> work);
}

}
