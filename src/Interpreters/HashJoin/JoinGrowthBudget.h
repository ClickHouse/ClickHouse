#pragma once

#include <Common/HashTable/HashTableGrowthBudget.h>

#include <array>
#include <atomic>
#include <mutex>

namespace DB
{

/// Tells the buckets of the `OnMemoryPressure` hash tables of a `HashJoin` to stay smaller, in the Robin Hood mode,
/// when growing would pass the bucket size that a checked round reserved, the memory that the query can still allocate,
/// or half of the spill threshold.
///
/// The hash spreads distinct keys evenly, so the buckets fill at about the same rate and overflow at about the same time.
/// A bucket therefore counts the growth of every bucket still at its size. `realloc` charges the new buffer before it frees
/// the old one, so the check also counts one old buffer per worker. A yes is kept for the rest of the join.
class JoinGrowthBudget
{
public:
    explicit JoinGrowthBudget(const std::atomic<size_t> & join_bytes_) : join_bytes(join_bytes_) {}

    class Table final : public HashTableGrowthBudget
    {
    public:
        explicit Table(JoinGrowthBudget & join_) : join(join_) {}
        bool preferSmallerTable(size_t growth_cells, size_t bucket_cells) override;

    private:
        JoinGrowthBudget & join;
        size_t sizes = 0;
    };

    /// The round owner calls this before the workers of the round start, so no bucket grows meanwhile.
    /// `max_cells` is 0 when the round does not check the spill budget, and `max_join_bytes` when the join has no spill threshold.
    void beginRound(size_t cell_size_, size_t workers_, size_t max_cells_, size_t max_join_bytes_, size_t other_workers_scratch_)
    {
        grown_bytes = 0;
        cell_size = cell_size_;
        workers = workers_;
        max_cells = max_cells_;
        max_join_bytes = max_join_bytes_;
        other_workers_scratch = other_workers_scratch_;
    }

private:
    /// Without the growth of the tables in the current round, which is `grown_bytes`.
    const std::atomic<size_t> & join_bytes;
    std::mutex mutex;
    /// The buckets, summed over the tables, that are counted at each size and not yet told to grow from it.
    std::array<size_t, 64> pending_buckets{};
    bool latched = false;
    size_t cell_size = 0;
    size_t workers = 0;
    size_t max_cells = 0;
    size_t max_join_bytes = 0;
    size_t grown_bytes = 0;
    size_t other_workers_scratch = 0;
};

}
