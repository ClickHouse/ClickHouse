#pragma once

#include <Common/DequeWithMemoryTracking.h>
#include <Common/HashTable/HashTableGrowthBudget.h>
#include <base/defines.h>

#include <array>
#include <atomic>
#include <mutex>

namespace DB
{

/** Tells the buckets of the hash tables of a `HashJoin` build to stay smaller, in the Robin Hood mode,
  * when growing would take the join over the spill threshold of `SpillingHashJoin` or over the memory limit of the query.
  *
  * A bucket holds the keys whose hash falls into its range, and the hash spreads distinct keys evenly. A repeated key
  * takes one cell, so skewed data adds rows, not cells. The buckets therefore fill at about the same rate and overflow
  * at about the same time. So a bucket judges the growth of all the buckets that have not grown from its size yet.
  * A yes is kept: every later bucket of the build also takes the smaller table. The buckets that already grew are not
  * counted again: their growth joins the byte counts when their insert ends. The hash tables of a join with several
  * disjuncts grow at their own rates, so a hash table counts only once one of its buckets has reached that size: a hash
  * table that grows with this one has reached it when half full, and one whose keys stay few stays at the size it was
  * reserved at.
  *
  * If the buckets fill unevenly after all, a bucket overestimates or underestimates the growth. An overestimate switches
  * the hash tables to the Robin Hood mode earlier than needed, which only slows down lookups. An underestimate lets the
  * join spill or fail as it would without the budget.
  *
  * The step is judged against two limits:
  *  - the spill threshold, see `SPILL_THRESHOLD_DIVISOR`;
  *  - the memory that the query can still allocate. `realloc` charges the new buffer before it releases the old one,
  *    and one bucket per build slot can be in it at once, so the check also covers that.
  */
class JoinGrowthBudget
{
public:
    /// Before it adds a block, `SpillingHashJoin` switches to `GraceHashJoin` once the bytes of the join reach
    /// `1 / SPILL_THRESHOLD_DIVISOR` of `max_bytes_before_external_join`, so that a hash table buffer, which holds 3X while it
    /// grows from X to 2X, still fits. After the last block it switches only at the full threshold.
    static constexpr size_t SPILL_THRESHOLD_DIVISOR = 2;

    [[nodiscard]] static bool reachesSpillThreshold(size_t join_bytes, size_t max_bytes_before_external_join)
    {
        return join_bytes * SPILL_THRESHOLD_DIVISOR >= max_bytes_before_external_join;
    }

    /// The budget of the buckets of one hash table of the join.
    class Table final : public HashTableGrowthBudget
    {
    public:
        explicit Table(JoinGrowthBudget & join_) : join(join_) {}

        bool preferSmallerTable(size_t growth_cells, size_t bucket_cells) override;

    private:
        friend class JoinGrowthBudget;

        JoinGrowthBudget & join;
        /// log2 of the cells of the largest bucket that asked or was told to grow.
        std::atomic<size_t> largest_size_degree = 0;
        /// How many buckets were told to grow from each size, indexed by log2 of their cells.
        std::array<std::atomic<size_t>, 64> grown_from_size{};
    };

    /// The budget of the next hash table of the join. Call it before the first insert.
    Table & addTable() { return tables.emplace_back(*this); }

    /// The budget keeps a pointer to `total_bytes`, the byte count of the join, and reads it during the build. `buckets` is the
    /// number of buckets of each hash table, `cell_size` the size of their cells, `num_slots` the number of build slots.
    ///
    /// `expected_rows` is the number of right rows that the hash table statistics of an earlier run give, 0 if unknown.
    /// Such a join sizes its hash tables at the first insert, when most of the right blocks are still to come. The spill check
    /// adds their bytes, which it estimates from the bytes per row of the blocks stored so far. The memory check does not add
    /// them: blocks that share their columns with their source are not allocated by the query.
    ///
    /// Call it before the first insert.
    void configure(const std::atomic<size_t> & total_bytes_, size_t expected_rows_, size_t cell_size_, size_t buckets_, size_t num_slots_);

    /// Count the rows and bytes of a right block that the join stores, or drops again, for the estimate of the bytes still
    /// to come. Both change in one step, so the estimate never sees the bytes of a block without its rows.
    void addStoredBlock(size_t rows, size_t bytes);
    void removeStoredBlock(size_t rows, size_t bytes);
    /// The same for a stored block that the join rewrites, see `HashJoin::shrinkBuildStreamBlocks`.
    void resizeStoredBlock(size_t old_bytes, size_t new_bytes);

    /// The threshold of `SpillingHashJoin`, 0 if the join cannot spill. Call it before the first insert.
    void setSpillThreshold(size_t max_bytes_before_external_join_) { max_bytes_before_external_join = max_bytes_before_external_join_; }

    /// Answer yes from now on, as after the first yes of `Table::preferSmallerTable`.
    void latch() { latched.store(true, std::memory_order_relaxed); }

private:
    [[nodiscard]] size_t futureStoredBytes() const;
    /// The buckets that are about to grow from a size with log2 `size_degree`.
    [[nodiscard]] size_t bucketsToGrowFrom(size_t size_degree) const;
    /// Whether a growth that adds `step_bytes`, with `transient_bytes` of old buffers still charged, crosses a limit. Latches on yes.
    bool crossesLimits(size_t step_bytes, size_t transient_bytes);

    const std::atomic<size_t> * total_bytes = nullptr;
    size_t expected_rows = 0;
    size_t cell_size = 0;
    size_t buckets = 0;
    size_t num_slots = 0;
    size_t max_bytes_before_external_join = 0;

    mutable std::mutex stored_mutex;
    size_t stored_rows TSA_GUARDED_BY(stored_mutex) = 0;
    size_t stored_bytes TSA_GUARDED_BY(stored_mutex) = 0;

    std::atomic<bool> latched = false;
    DequeWithMemoryTracking<Table> tables;
};

}
