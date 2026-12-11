#pragma once

#include <Common/DequeWithMemoryTracking.h>
#include <Common/HashTable/HashTableGrowthBudget.h>

#include <array>
#include <atomic>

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
  * disjuncts grow at their own rates, so a hash table counts only once one of its buckets has reached that size. A hash
  * table that grows with this one has reached it when half full, and one whose keys stay few stays at the size it was
  * reserved at.
  *
  * If the buckets fill unevenly after all, a bucket overestimates or underestimates the growth. An overestimate switches
  * the hash tables to the Robin Hood mode earlier than needed, which only slows down lookups. An underestimate lets the
  * join spill or fail as it would without the budget.
  *
  * The step is judged against two limits:
  *  - half the spill threshold, see `crossesLimits`;
  *  - the memory that the query can still allocate. `realloc` charges the new buffer before it releases the old one,
  *    and one bucket per build slot can be in it at once, so the check also covers that.
  */
class JoinGrowthBudget
{
public:
    class Table final : public HashTableGrowthBudget
    {
    public:
        explicit Table(JoinGrowthBudget & join_) : join(join_) {}

        bool preferSmallerTable(size_t growth_cells, size_t bucket_cells) override;

    private:
        friend class JoinGrowthBudget;

        JoinGrowthBudget & join;
        /// The largest size degree, log2 of the cells, that a bucket asked to grow from or was told to grow to.
        std::atomic<size_t> largest_size_degree = 0;
        /// How many buckets were told to grow from each size, indexed by log2 of their cells.
        std::array<std::atomic<size_t>, 64> grown_from_size{};
    };

    /// The budget of the next hash table of the join. Call it before the first insert.
    Table & addTable() { return tables.emplace_back(*this); }

    /// The budget keeps a pointer to `total_bytes`, the byte count of the join, and reads it during the build. `buckets` is the
    /// number of buckets of each hash table. Call it before the first insert.
    void configure(const std::atomic<size_t> & total_bytes_, size_t cell_size_, size_t buckets_, size_t num_slots_);

    /// The threshold of `SpillingHashJoin`, 0 if the join cannot spill. Call it before the first insert.
    void setSpillThreshold(size_t max_bytes_before_external_join_) { max_bytes_before_external_join = max_bytes_before_external_join_; }

private:
    /// The buckets that are about to grow from a size with log2 `size_degree`.
    [[nodiscard]] size_t bucketsToGrowFrom(size_t size_degree) const;
    /// Whether a growth that adds `step_bytes`, with `transient_bytes` of old buffers still charged, crosses a limit. Latches on yes.
    bool crossesLimits(size_t step_bytes, size_t transient_bytes);

    const std::atomic<size_t> * total_bytes = nullptr;
    size_t cell_size = 0;
    size_t buckets = 0;
    size_t num_slots = 0;
    size_t max_bytes_before_external_join = 0;

    std::atomic<bool> latched = false;
    DequeWithMemoryTracking<Table> tables;
};

}
