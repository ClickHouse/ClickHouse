#pragma once

#include <Common/HashTable/Hash.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/IProcessor.h>
#include <Processors/SpillableAdapter.h>
#include <Processors/Transforms/RadixUniqExactTransform.h>

#include <array>
#include <atomic>
#include <mutex>


namespace DB
{

/// Tells whether the rows seen so far have more groups than the radix partitioning is good for. All the streams share it: the
/// groups are often clustered in the table, so that a single stream would find out only after it has routed many rows.
///
/// The distinct groups are counted approximately, by the bits of a bitmap that their hashes have set (linear counting).
class RadixUniqExactGroupLimiter
{
public:
    /// Counts the groups of a chunk, of all the rows or of every `step`-th. Returns true if there are too many groups.
    bool add(const IColumn & group_column, size_t group_size, size_t step);

private:
    static constexpr size_t NUM_BITS = 1ULL << 19;
    static constexpr size_t BITS_IN_WORD = 64;

    /// Returns the number of the bits that were not set before.
    template <typename T>
    size_t addRows(const char * data, size_t num_rows, size_t step);

    std::array<std::atomic<UInt64>, NUM_BITS / BITS_IN_WORD> bitmap{};
    std::atomic<size_t> num_bits_set{0};
    std::atomic<size_t> num_rows_sampled{0};
    std::atomic<size_t> num_rows_seen{0};
};


/// Computes a single `uniqExact` with one fixed-size `GROUP BY` key by the radix partitioning of `RadixUniqExactTransform.h`: the
/// distinct pairs of the key and the argument are found, and then counted by the key. The pairs of a large group are spread
/// over all the buckets, while the ordinary aggregation inserts them into one set per thread, and then merges these sets.
///
/// It loses to the ordinary aggregation when there are many groups, because their counts do not fit into the caches, while
/// their sets are tiny. The number of groups is not known in advance, so the transforms are placed around the ordinary
/// aggregation, and hand the data over to it when they see too many groups:
///
///     `Route` x S --(rows)---------------------------------> `Relay` x S -> ordinary aggregation -> `Merge` x M
///           \                                                  /
///            --(finish)-> barrier -> `Build` x B -> barrier --
///
/// - A route transform puts the pairs into the buckets and passes nothing on. Once they see too many groups together, each one
///   passes on the pairs it has buffered as rows, and then its input as it is. The pairs are a subset of the rows with the same
///   distinct pairs, so the result of the ordinary aggregation does not change.
/// - The build transforms count the distinct pairs of the buckets by group, once all the streams are routed.
/// - A relay transform passes the rows on, and finishes only after the build, so the ordinary aggregation does too.
/// - The merge transforms pass on the result of the ordinary aggregation, which is empty unless it was used, and then sum the counts
///   of the build transforms.
class RadixUniqExactGroupState
{
public:
    RadixUniqExactGroupState(
        RadixUniqExactStatePtr radix_, const RadixUniqExactPairLayout & layout_, size_t group_position_, size_t argument_position_, size_t num_builders_);

    /// Called by the stream that finds that there are too many groups.
    void fallBack();
    bool fellBack() const { return fell_back.load(std::memory_order_acquire); }
    /// Called by a stream after its last row. Returns false if the stream has to pass its pairs on instead. Otherwise, the
    /// streams that are still running pass them on if they fall back later.
    bool tryFinishStream(size_t stream);
    /// A stream that finished before the fallback, and whose pairs nobody passes on yet.
    std::optional<size_t> claimFinishedStream();

    void finishBuild(RadixUniqExactGroupCounts && counts, size_t num_pairs);

    const RadixUniqExactStatePtr radix;
    const RadixUniqExactPairLayout layout;
    const size_t group_position;
    const size_t argument_position;

    RadixUniqExactGroupLimiter limiter;

    /// Set by the build transforms, read by the merge transforms.
    VectorWithMemoryTracking<RadixUniqExactGroupCounts> built_counts;
    std::atomic<size_t> next_partition{0};

private:
    const size_t num_builders;
    std::atomic<bool> fell_back{false};
    std::mutex mutex;
    VectorWithMemoryTracking<size_t> finished_streams;
    size_t num_pairs_total = 0;
};

using RadixUniqExactGroupStatePtr = std::shared_ptr<RadixUniqExactGroupState>;


class RadixUniqExactGroupRouteTransform final : public IProcessor
{
public:
    RadixUniqExactGroupRouteTransform(SharedHeader header, RadixUniqExactGroupStatePtr state_, size_t stream_);

    String getName() const override { return "RadixUniqExactGroupRouteTransform"; }
    Status prepare() override;
    void work() override;

    const IRadixUniqExactState & getState() const { return *state->radix; }

    void setRowsBeforeAggregationCounter(RowsBeforeStepCounterPtr counter) override { rows_before_aggregation.swap(counter); }

    std::span<ISpillable * const> getSpillables() override;
    ProcessorMemoryStats getMemoryStats() const { return state->radix->getStreamMemoryStats(stream); }
    size_t spill(size_t at_least_bytes);
    const TemporaryDataOnDiskScope * getSpillScope() const { return state->radix->getSpillScope(); }

private:
    void route();
    void passPairsOn(size_t from_stream);

    RadixUniqExactGroupStatePtr state;
    const size_t stream;
    SpillableAdapter<RadixUniqExactGroupRouteTransform> spillable{*this};
    ISpillable * const spillable_ptr = &spillable;
    RowsBeforeStepCounterPtr rows_before_aggregation;
    size_t num_rows_seen = 0;
    /// The ordinary aggregation counts the rows that are passed on.
    size_t num_rows_routed = 0;

    Chunk current_chunk;
    /// In the reverse order.
    Chunks chunks_to_pass;
    bool passes_rows_on = false;
    bool stream_finished = false;
};


class RadixUniqExactGroupBuildTransform final : public IProcessor
{
public:
    explicit RadixUniqExactGroupBuildTransform(RadixUniqExactGroupStatePtr state_);

    String getName() const override { return "RadixUniqExactGroupBuildTransform"; }
    Status prepare() override;
    void work() override;

private:
    RadixUniqExactGroupStatePtr state;
    bool built = false;
};


class RadixUniqExactGroupRelayTransform final : public IProcessor
{
public:
    explicit RadixUniqExactGroupRelayTransform(SharedHeader header);

    String getName() const override { return "RadixUniqExactGroupRelayTransform"; }
    Status prepare() override;
};


class RadixUniqExactGroupMergeTransform final : public IProcessor
{
public:
    RadixUniqExactGroupMergeTransform(SharedHeader header, RadixUniqExactGroupStatePtr state_);

    String getName() const override { return "RadixUniqExactGroupMergeTransform"; }
    Status prepare() override;
    void work() override;

private:
    RadixUniqExactGroupStatePtr state;
    Chunk result;
    bool all_merged = false;
};

}
