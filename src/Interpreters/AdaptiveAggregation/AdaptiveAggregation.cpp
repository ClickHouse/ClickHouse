#include <algorithm>
#include <optional>
#include <ranges>
#include <utility>

#include <Columns/ColumnNullable.h>
#include <Common/MemoryTrackerSwitcher.h>
#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Common/logger_useful.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveAggregationImpl.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveRowSelection.h>
#include <Interpreters/AdaptiveAggregation/TableCells.h>
#include <Interpreters/Aggregator.h>
#include <Interpreters/HashTablesStatistics.h>

namespace ProfileEvents
{
    extern const Event AdaptiveAggregationLocalFreezes;
    extern const Event AdaptiveAggregationProbeBypasses;
    extern const Event AdaptiveAggregationThaws;
    extern const Event AdaptiveAggregationStagedRecords;
    extern const Event AdaptiveAggregationStagedBytes;
    extern const Event AdaptiveAggregationStagedRecordBytes;
    extern const Event AdaptiveAggregationSpills;
    extern const Event AdaptiveAggregationSpilledRecords;
    extern const Event AdaptiveAggregationSpilledBytes;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_AGGREGATED_DATA_VARIANT;
}

namespace
{

/// A low hit rate tells the producer little about whether the missed keys repeat. To skip confirmation,
/// it requires a larger reduction in merge work over the table's lifetime.
constexpr size_t immediate_relearn_reduction_factor = 8;
constexpr size_t window_reduction_factor = 4;

/// A partition that receives at least a quarter of the records can hold up the parallel merge.
constexpr size_t hot_partition_share_inverse = 4;

/// The floor of a producer's writes to disk (see `adaptive_spill_min_bytes`), raised to
/// `min_bytes_before_external_group_by`, as for the tables of the baseline path.
size_t adaptiveSpillMinBytes(const Aggregator::Params & params)
{
    size_t min_bytes = adaptive_spill_min_bytes;
    /// Without a threshold only the memory scheduler asks for writes, and nothing lowers the floor.
    if (params.max_bytes_before_external_group_by)
        min_bytes = std::min(min_bytes, params.max_bytes_before_external_group_by / (2 * params.max_threads));
    return std::max(min_bytes, params.min_bytes_before_external_group_by);
}

}

/// Compares the repeated records' staging cost with the state an ordinary table would retain. Distinct keys
/// are estimated by scaling the hash sample; the record count is known exactly. Counting only sampled
/// occurrences would let one frequent sampled key distort the repetition estimate for the whole stream.
/// Growing set states also retain distinct arguments, even when their group keys repeat. Their estimated
/// payload is added to the per-key state cost. Switching in the middle of a stream retains the staged records
/// as well as the new table, so the estimated state cost gets the same hysteresis as the calibrated bound of
/// cheap states: both are multiplied by `adaptive_thaw_state_cost_multiplier`. The only producer of an
/// aggregation weighs both once, because nothing merges its table on the ordinary path (see
/// `adaptive_thaw_lone_producer_state_cost_multiplier`). Multiplication by the record count avoids division,
/// and 128-bit products accommodate streams of billions of records without overflow.
bool Aggregator::adaptiveStagingRepeats(const AdaptiveAggregationProducer & adaptive) const
{
    if (!params.adaptiveMayThaw())
        return false;

    const auto & frozen = std::get<AdaptiveAggregationProducer::FrozenState>(adaptive.phase);
    const size_t distinct = frozen.getEstimatedStagedKeyCount();
    if (frozen.staged_records < adaptive_thaw_min_staged_records
        || (!adaptive.session->hasLoneProducer() && frozen.staged_records * adaptive_thaw_staged_share_inverse < frozen.rows)
        || frozen.staged_records <= distinct)
        return false;

    const size_t retained_bytes_per_key = std::max(adaptive_thaw_min_state_bytes_per_key, total_size_of_aggregate_states);
    const UInt128 state_bytes = static_cast<UInt128>(retained_bytes_per_key) * distinct
        + frozen.estimatedStateGrowth(adaptive_state_bytes_per_distinct_input);

    const size_t state_cost_multiplier = adaptive.session->hasLoneProducer()
        ? adaptive_thaw_lone_producer_state_cost_multiplier
        : adaptive_thaw_state_cost_multiplier;

    return static_cast<UInt128>(frozen.staged_records - distinct) * frozen.staged_bytes
        > state_bytes * frozen.staged_records * state_cost_multiplier;
}

void Aggregator::addExtremumRanksToBins(const Columns & columns, AdaptiveAggregationProducer & adaptive) const
{
    const auto & misses = adaptive.misses;
    const size_t total = misses.size();
    const UInt64 * hashes = misses.getHashes().data();
    const IColumn & column = *columns[aggregates_positions[params.bucket_top_k_rank_index][0]];
    /// A record that keeps a row per ordering group holds the best row of the rank aggregate in its slot.
    size_t slot = 0;
    if (adaptive_row_selection)
        slot = adaptive_row_selection->aggregate_slots[params.bucket_top_k_rank_index].value_or(0);
    auto & keys = adaptive.extremum_keys;
    keys.resize(total);
    fillExtremumRankKeys(column, misses.slotRows(slot), total, keys.data());
    for (size_t i = 0; i < total; ++i)
        adaptive.count_bins.addExtreme(hashes[i], keys[i]);
}

namespace
{

/// `fillOrderedImages` of an argument that can be `Nullable`, with the image 0 at its NULL rows: a NULL value adds nothing
/// to a sum, and a NULL condition is false.
void fillImagesOfNullable(TypeIndex type, const IColumn & column, const UInt32 * rows, size_t size, Int64 * images)
{
    const ColumnPtr full = column.convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
    const auto * nullable = typeid_cast<const ColumnNullable *>(full.get());
    fillOrderedImages(type, nullable ? nullable->getNestedColumn() : *full, rows, size, images);
    if (const auto * is_null = nullable ? nullable->tryGetNullMapColumn() : nullptr)
        for (size_t i = 0; i < size; ++i)
            if (is_null->getData()[rows ? rows[i] : i])
                images[i] = 0;
}

}

void Aggregator::addPositiveSumsToBins(const Columns & columns, AdaptiveAggregationProducer & adaptive) const
{
    auto & bins = adaptive.count_bins;
    if (bins.positiveSumsGivenUp())
        return;
    const auto & misses = adaptive.misses;
    const size_t total = misses.size();
    const UInt64 * hashes = misses.getHashes().data();
    chassert(!misses.hasMultiplicities());
    const UInt32 * rows = misses.slotRows(0);
    const auto & positions = aggregates_positions[params.bucket_top_k_rank_index];
    const auto kind = bucket_top_k_positive_sum;

    auto & values = adaptive.value_images;
    if (kind != Params::BucketTopKPositiveSum::CountIf)
    {
        values.resize(total);
        fillImagesOfNullable(bucket_top_k_positive_sum_value_type, *columns[positions.front()], rows, total, values.data());
    }
    auto & conditions = adaptive.condition_images;
    if (kind != Params::BucketTopKPositiveSum::Sum)
    {
        conditions.resize(total);
        fillImagesOfNullable(bucket_top_k_positive_sum_condition_type, *columns[positions.back()], rows, total, conditions.data());
    }

    const auto add = [&](size_t i, Int64 value)
    {
        if (value)
            bins.addSum(hashes[i], value < 0 ? static_cast<UInt64>(-(value + 1)) + 1 : static_cast<UInt64>(value));
    };
    switch (kind)
    {
        case Params::BucketTopKPositiveSum::None:
            chassert(false);
            break;
        case Params::BucketTopKPositiveSum::Sum:
            for (size_t i = 0; i < total; ++i)
                add(i, values[i]);
            break;
        case Params::BucketTopKPositiveSum::CountIf:
            for (size_t i = 0; i < total; ++i)
                add(i, conditions[i] != 0);
            break;
        case Params::BucketTopKPositiveSum::SumIf:
            for (size_t i = 0; i < total; ++i)
                add(i, conditions[i] != 0 ? values[i] : 0);
            break;
    }
    bins.countPositiveSumRecords(total);
}

void Aggregator::accountStagedBatch(
    const Columns & columns, AdaptiveAggregationProducer & adaptive, const AdaptiveStagedBytes & staged) const
{
    auto & misses = adaptive.misses;
    const size_t total = misses.size();
    /// A constant-key block whose miss combined into an earlier record leaves an empty batch marked constant.
    if (!total)
    {
        misses.clear();
        return;
    }
    const auto * hashes = misses.getHashes().data();

    /// The rows behind the records go to the count bins of the top-K pruning. A batch that carries
    /// multiplicities gives the rows that each record stands for: the batch of count records always does,
    /// and that of a row selection that counts rows once a record stands for several rows. Every record of
    /// any other batch stands for one row. A record that replaced an earlier one also carries the rows of
    /// that record, which left the bins with it (see `AdaptiveMissCombiner`).
    if (adaptive.count_bins.isExtremum())
        addExtremumRanksToBins(columns, adaptive);
    else if (adaptive.count_bins.isPositiveSum())
        addPositiveSumsToBins(columns, adaptive);
    else if (adaptive.count_bins.holdsRowCounts())
    {
        const bool has_multiplicities = misses.hasMultiplicities();
        const auto & multiplicities = misses.getMultiplicities();
        for (size_t i = 0; i < total; ++i)
            adaptive.count_bins.add(hashes[i], has_multiplicities ? multiplicities[i] : 1);
    }

    /// The records of the batch that replace records of earlier batches (see
    /// `AdaptiveMissBatch::addReplaced`) take the place of those, so the counts below are net of them. Each
    /// replacing record is in the batch, so the record counts stay positive, and every replaced record was
    /// counted in this frozen phase.
    const size_t replaced = misses.replacedRecords();
    const AdaptiveStagedBytes replaced_bytes = misses.replacedBytes();
    chassert(replaced <= total && replaced_bytes.key_bytes <= staged.key_bytes);
    const size_t records = total - replaced;
    auto & frozen = std::get<AdaptiveAggregationProducer::FrozenState>(adaptive.phase);
    frozen.staged_records += records;
    adaptive.total_staged_records += records;
    adaptive.total_staged_record_bytes += staged.record_bytes;
    chassert(adaptive.total_staged_record_bytes >= replaced_bytes.record_bytes);
    adaptive.total_staged_record_bytes -= replaced_bytes.record_bytes;

    /// The routing hash of a staged record is the hash of its key in the producer's table (see
    /// `AdaptiveDistinctKeyCounter`).
    if (adaptive.distinct_key_counter)
        for (size_t i = 0; i < total; ++i)
            adaptive.distinct_key_counter->add(hashes[i]);

    /// The thread uses the staged records to decide whether to relearn or thaw.
    ///
    /// - `staged_records` grows by the batch's net record count.
    /// - `staged_bytes` grows by the bytes of the batch's records as the buffer holds them, plus
    ///   `adaptive_thaw_record_cost` per record for the lookup of its group at the drain. A column read
    ///   by several aggregates is staged once, so it is counted once; an argument read from its numeric
    ///   key's bytes takes none of its own; a count record carries the combined multiplicity instead of
    ///   arguments.
    ///   Variable-width arguments count in full because staging such a value pays real work
    ///   at every step. The record copies it out of the block, the record pins that memory
    ///   until the merge drains it, and updating the aggregate state from it copies the value
    ///   once more (a string min keeps its own copy of the winning value). A repeated key pays
    ///   all of that on every occurrence, where an unfrozen table would have paid a single
    ///   in-place state update, so each repeat of a heavy value is genuine waste.
    ///   Fixed-width arguments also occupy memory until the drain, and rebuilding their dense
    ///   columns copies them again before the ordinary batch executor consumes them. A repeated
    ///   key pays these copies on each occurrence, while an ordinary table updates its states in
    ///   place. The comparison uses repetition within this producer,
    ///   since equal keys in different producers would also occupy separate ordinary tables. A
    ///   stream of five `UInt64` arguments at global repeat 10 can therefore remain profitable when
    ///   its local streams repeat little.
    /// - Thawing uses one sample for the entire frozen phase. After bypass, the thread compares
    ///   samples from consecutive windows to see whether the same keys keep repeating.
    ///   Both use the same routing hashes matching `hash & 0xFF == 0` and count each key once.
    ///   For a growing set aggregate, a bounded sketch also counts distinct argument tuples of these
    ///   keys, including the key in their hash because equal arguments in different groups occupy
    ///   separate states.
    const bool may_thaw = params.adaptiveMayThaw();
    if (may_thaw)
    {
        chassert(!adaptive_state_bytes_per_distinct_input || adaptive_distinct_input_aggregate < aggregates_positions.size());
        frozen.staged_bytes += staged.record_bytes + total * adaptive_thaw_record_cost;
        chassert(frozen.staged_bytes >= replaced_bytes.record_bytes + replaced * adaptive_thaw_record_cost);
        frozen.staged_bytes -= replaced_bytes.record_bytes + replaced * adaptive_thaw_record_cost;
    }

    if (may_thaw || frozen.bypass_window)
    {
        const auto sample = [&](size_t i)
        {
            const auto hash = hashes[i];
            if ((hash & adaptive_key_sample_mask) != 0)
                return;
            frozen.addSampledHash(hash, may_thaw);
            if (may_thaw && adaptive_state_bytes_per_distinct_input)
            {
                SipHash input_hash;
                input_hash.update(hash);
                for (const auto position : aggregates_positions[adaptive_distinct_input_aggregate])
                    columns[position]->updateHashWithValue(misses.getSourceRows()[i], input_hash);
                frozen.addSampledInputHash(input_hash.get64());
            }
        };
        /// About one record in 256 is sampled, so the hashes are tested eight at a time, and only a block
        /// with a sampled hash pays for the per-record calls.
        constexpr size_t sample_test_block = 8;
        size_t i = 0;
        for (; i + sample_test_block <= total; i += sample_test_block)
        {
            bool sampled = false;
            for (size_t j = i; j < i + sample_test_block; ++j)
                sampled |= (hashes[j] & adaptive_key_sample_mask) == 0;
            if (sampled)
                for (size_t j = i; j < i + sample_test_block; ++j)
                    sample(j);
        }
        for (; i < total; ++i)
            sample(i);
    }

    misses.clear();

    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationStagedRecords, records);
    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationStagedBytes, staged.key_bytes - replaced_bytes.key_bytes);
    /// A record that replaces an earlier one may be shorter than it, so the bytes are counted as written.
    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationStagedRecordBytes, staged.record_bytes);
}

AdaptiveAggregationSessionPtr Aggregator::createAdaptiveSession(size_t producers) const
{
    const bool starts_thawed = adaptiveProducersStartThawed(producers);
    if (starts_thawed)
        LOG_TRACE(
            log, "Adaptive aggregation: the tables start thawed, because a prior run measured the staged streams as repeat-dominated");
    const bool positive_sum_rank = bucket_top_k_rank == BucketTopKRank::PositiveSum;
    auto session = std::make_shared<AdaptiveAggregationSession>(
        producers,
        AdaptivePartitionLayout::forProducers(producers, params.max_bytes_before_external_group_by, params.adaptiveMayRelearn()),
        tmp_data,
        params.max_bytes_before_external_group_by,
        params.adaptiveTopKPrunes() ? std::make_unique<AdaptiveTopKPruning>(
            bucket_top_k_rank == BucketTopKRank::Extremum, positive_sum_rank, bucket_top_k_positive_sum_signed)
                                    : nullptr,
        starts_thawed);
    /// The NULL key of a `countIf` is a count, which its ranks sum to.
    if (params.bucket_top_k && positive_sum_rank && bucket_top_k_positive_sum != Params::BucketTopKPositiveSum::CountIf)
        session->top_k_null_key.setRanksBoundOnly(bucket_top_k_positive_sum_signed);
    return session;
}

bool Aggregator::adaptiveProducersStartThawed(size_t producers) const
{
    /// A query that allows thawing can skip freezing if repeated keys dominated its staged records in a
    /// prior run (see `adaptiveStagingVerdict`). The hash-table statistics keep separate verdicts for one
    /// producer and for several because their thaw thresholds differ (see `AggregationEntry`). The key
    /// also accounts for the limit when pruning by `count` and whether the producer can relearn frequent
    /// keys (see `mixAdaptiveTopKPruningIntoKey` and `AggregatingStep::transformPipelineImpl`).
    const auto & stats_params = params.stats_collecting_params;
    if (!stats_params.isCollectionAndUseEnabled() || !params.adaptiveMayThaw())
        return false;
    const auto prior_run = getHashTablesStatistics<AggregationEntry>().getSizeHint(stats_params);
    return prior_run && prior_run->adaptiveStagingRepeatDominated(/*lone_producer=*/producers == 1);
}

/// Staging is expensive if, even after combining misses, the merge has to process at least one
/// staged record for every four input rows in the current window.
bool AdaptiveAggregationProducer::FrozenState::stagingIsExpensive() const
{
    return windowRecords() * window_reduction_factor >= rows - rows_before_window;
}

/// Called at the end of each block while probing the frozen table, after all misses have been staged.
/// Decides whether to keep probing, bypass the table or learn frequent keys in a new table.
AdaptiveAggregationProducer::FrozenState::Action AdaptiveAggregationProducer::FrozenState::finishProbeWindow(
    const AggregatedDataVariants & table, bool can_relearn)
{
    if (sampled_rows < adaptive_bypass_sample_rows)
        return Action::Probe;

    if (sampled_hits * adaptive_bypass_hit_rate_inverse >= sampled_rows)
    {
        /// If the producer cannot relearn, the bypass uses the cumulative hit rate since the freeze.
        if (can_relearn)
            startWindow();
        return Action::Probe;
    }

    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationProbeBypasses);
    if (!can_relearn)
        return Action::Bypass;

    /// The merge visits each retained key and each staged record. Include the misses in the
    /// last window because every change of keys costs another window to detect.
    const size_t merge_records = table.sizeWithoutOverflowRow() + staged_records;
    const bool was_effective = merge_records * immediate_relearn_reduction_factor < learning_rows + rows;
    return was_effective && stagingIsExpensive() ? Action::Relearn : Action::Bypass;
}

void AdaptiveAggregationProducer::finishFrozenBlock(const AggregatedDataVariants & table, bool can_relearn)
{
    using Action = FrozenState::Action;
    auto & frozen = std::get<FrozenState>(phase);
    if (frozen.action == Action::Probe)
    {
        frozen.action = frozen.finishProbeWindow(table, can_relearn);
        if (frozen.action == Action::Bypass && can_relearn)
        {
            frozen.bypass_window = std::make_unique<FrozenState::BypassWindow>(*partitions, session->layout.numPartitions());
            frozen.startWindow();
        }
        return;
    }

    chassert(frozen.action == Action::Bypass);
    if (!frozen.bypass_window)
        return;

    const size_t window_records = frozen.windowRecords();
    if (window_records < frozen.bypass_window->minRecords())
        return;

    if (frozen.bypass_window->finish(*partitions, window_records, frozen.stagingIsExpensive(), tails.get()))
        frozen.action = Action::Relearn;
    else
        frozen.startWindow();
}

AdaptiveAggregationProducer::FrozenState::BypassWindow::BypassWindow(const PartitionedRecordBuffer & buffer, size_t num_partitions)
{
    partition_baseline.reserve(num_partitions);
    for (size_t i = 0; i < num_partitions; ++i)
        partition_baseline.push_back(static_cast<Int64>(buffer.recordsOf(i)));
}

void AdaptiveAggregationProducer::FrozenState::BypassWindow::accountSpill(const PartitionedRecordBuffer & buffer)
{
    for (size_t i = 0; i < partition_baseline.size(); ++i)
        partition_baseline[i] -= static_cast<Int64>(buffer.recordsOf(i));
}

bool AdaptiveAggregationProducer::FrozenState::BypassWindow::finish(
    const PartitionedRecordBuffer & buffer,
    size_t window_records,
    bool staging_is_expensive,
    IAdaptivePartitionTails * partition_tails)
{
    /// A replacement stays in the same partition, so its count cannot shrink. A combined
    /// `count` can occupy several physical records in the buffer.
    UInt64 physical_records = 0;
    UInt64 largest = 0;
    size_t largest_partition = 0;
    for (size_t i = 0; i < partition_baseline.size(); ++i)
    {
        const auto current = static_cast<Int64>(buffer.recordsOf(i));
        const auto previous = std::exchange(partition_baseline[i], current);
        chassert(current >= previous);
        const auto added = static_cast<UInt64>(current - previous);
        physical_records += added;
        if (added > largest)
        {
            largest = added;
            largest_partition = i;
        }
    }

    chassert(physical_records >= window_records);
    const bool hot = staging_is_expensive && largest * hot_partition_share_inverse >= physical_records;
    if (hot && previous_hot_partition == largest_partition)
        return true;

    const bool repeated = staging_is_expensive && !hot
        && estimatedKeys(sampled_hashes) <= window_records / window_reduction_factor;
    if (repeated && previous_sample)
    {
        /// Two windows can repeat entirely different keys. At least half the keys in the larger
        /// sample must occur in both. For samples of 30 and 40 keys, the union can have at most 50.
        /// Two empty samples qualify because a small set of frequent keys can escape sampling.
        const auto [smaller, larger] = std::minmax({previous_sample->size(), sampled_hashes.size()});
        previous_sample->merge(sampled_hashes);
        if (previous_sample->size() <= smaller + larger / 2)
            return true;
    }

    /// Give combining a chance to absorb the repeats before committing to a new table.
    const bool full_window = window_records >= full_window_records;
    previous_hot_partition = hot && full_window ? std::optional{largest_partition} : std::nullopt;
    if (repeated && full_window)
        previous_sample = sampled_hashes;
    else
        previous_sample.reset();
    if ((previous_hot_partition || previous_sample) && partition_tails)
        partition_tails->retryCombining();

    sampled_hashes = {};
    return false;
}

void Aggregator::startNewAdaptiveTable(AggregatedDataVariantsPtr & table, AdaptiveAggregationProducer & adaptive) const
{
    /// The probe buffers and the frozen phase's sketches were allocated under the aggregator's tracker.
    std::optional<MemoryTrackerSwitcher> scope;
    if (auto * tracker = aggregatorTracker())
        scope.emplace(tracker);

    /// Keep the whole table, including its arenas and memory tracker. The new table learns from scratch.
    auto next = std::make_shared<AggregatedDataVariants>();
    const size_t bytes = table->memoryUsage();
    adaptive.completed_tables.push_back(std::move(table));
    table = std::move(next);
    adaptive.completed_table_bytes += bytes;
    adaptive.emptied_table_bytes = 0;
    adaptive.tails.reset();
    adaptive.learnAgain();
}

bool Aggregator::advanceAdaptiveProducer(
    AggregatedDataVariants & result, AdaptiveAggregationProducer & adaptive, size_t rows, bool over_external_threshold) const
{
    /// Over the external-aggregation threshold a producer writes its staged records to disk, whatever its phase: one
    /// back on the baseline path keeps the records it staged while frozen, which flushing its own table cannot free.
    if (over_external_threshold)
    {
        if (adaptiveStagingWorthSpilling(adaptive))
            spillAdaptiveStagedRecords(adaptive);
        if (adaptive.completedTablesWorthSpilling(adaptiveSpillMinBytes(params)))
            spillCompletedTables(adaptive);
    }

    if (adaptive.isFrozen())
    {
        /// Prefer a fresh bounded table when the keys change. Otherwise repeated misses can
        /// justify growing the current table unless top-K pruning will discard most of them.
        adaptive.finishFrozenBlock(result, params.adaptiveMayRelearn());
        if (adaptive.relearningPending())
            return true;
        if (adaptiveStagingRepeats(adaptive) && !adaptiveTopKPruningFreesStaging(result, adaptive))
            thawAdaptive(result, adaptive);
    }

    if (adaptive.isBaseline())
    {
        /// A thawed producer stages no more keys, and its table takes back the staged keys as they repeat.
        /// Once the keys outside the table are within the error margin of the counter, the exact check of
        /// the table takes over: a producer over the limit by more than them has a table over the limit. A
        /// later write of the table to disk empties it, and then only the merge enforces the limit exactly
        /// (see `checkMergedGroupLimit`).
        const size_t table_keys = result.sizeWithoutOverflowRow();
        if (adaptive.distinct_key_counter)
        {
            const UInt64 keys = adaptive.distinct_key_counter->getCount();
            if (keys <= table_keys || keys - table_keys <= adaptive.distinct_key_counter->getErrorMargin())
            {
                LOG_TRACE(
                    log, "Adaptive aggregation: dropped the distinct key counter at {} table keys, estimated {}", table_keys, keys);
                adaptive.distinct_key_counter.reset();
            }
        }
        return false;
    }

    /// In place of the baseline's two-level conversion, a learning table freezes at its own bounds: from then on it
    /// only updates the keys it already holds, so it stays single-level and bounded, and the frozen kernel pairs it
    /// with its two-level twin.
    if (adaptive.isLearning())
    {
        std::get<AdaptiveAggregationProducer::LearningState>(adaptive.phase).rows += rows;
        if (adaptiveFreezeBoundReached(result))
            freezeAdaptive(result, adaptive);
    }
    return true;
}

bool Aggregator::adaptiveLearningSlices(const AdaptiveAggregationProducer & adaptive) const
{
    /// `<=` keeps the first block sliced even under a zero threshold, where the slicer freezes the table at its
    /// first row.
    return std::get<AdaptiveAggregationProducer::LearningState>(adaptive.phase).rows
        <= adaptive_learning_slicing_row_multiple * params.adaptive_aggregator_freeze_threshold;
}

bool Aggregator::adaptiveFreezeBoundReached(const AggregatedDataVariants & result) const
{
    /// The byte twin of the key-count bound is the table's hash-table buffer: the cells that every probe walks, hits and
    /// misses alike, so it keeps a table with wide cells cache-resident. The memory of the states is no bound: it grows
    /// through the keys that the table already holds, which a freeze does not stop, and freezing a few groups with
    /// growing states would only stage the rest of the stream. It is checked between blocks, so a byte-triggered freeze
    /// lands on a block boundary; the mid-block freeze crossing checks only the key count. The memory of the whole
    /// aggregation is no bound either: it sums the allocations of every thread, including the blocks they are
    /// processing, so the growth of some tables would freeze the others.
    const bool freeze_bytes_reached = params.adaptive_aggregator_freeze_threshold_bytes
        && result.hashTableBufferBytes() >= params.adaptive_aggregator_freeze_threshold_bytes;
    return (result.sizeWithoutOverflowRow() >= params.adaptive_aggregator_freeze_threshold || freeze_bytes_reached)
        && result.isConvertibleToTwoLevel();
}

bool Aggregator::adaptiveStagingWorthSpilling(const AdaptiveAggregationProducer & adaptive) const
{
    /// A producer holding few staged records leaves them, so the producers that just spilled do not write a trickle of
    /// new records on every block while the query stays over the threshold.
    return adaptive.partitions && adaptive.partitions->allocatedChunkBytes() >= adaptiveSpillMinBytes(params);
}

bool Aggregator::adaptiveTableWorthSpilling(
    const AggregatedDataVariants & result, const AdaptiveAggregationProducer & adaptive) const
{
    const size_t min_bytes = adaptiveSpillMinBytes(params);

    /// A learning or thawed table is written once its tracked memory reaches the floor, so a table that was
    /// just written and fills again from empty is not written on every block while the query stays over the
    /// threshold. The memory that the last write left in the table does not count, because another write
    /// would leave it as well.
    if (!adaptive.isFrozen())
        return result.hasData() && result.memoryUsage() >= adaptive.emptied_table_bytes + min_bytes;

    /// A frozen table admits no new keys, so it grows only through states that keep growing after the freeze. A table
    /// that did not grow is never written: it would learn its keys again up to the same bounds, so the write frees
    /// nothing. The growth must pass the floor, so a table that was just written, learned its keys again and froze
    /// again is not written on every block while the query stays over the threshold. The growth shows in the table's
    /// tracked memory, which counts the heap memory that the states own and the chunks that the arenas take. The arenas
    /// take whole chunks of doubling size, so a table that froze just after taking a large chunk fills it without
    /// growing its tracked memory: the bytes that the states took in the arenas count as growth as well.
    const auto & frozen = std::get<AdaptiveAggregationProducer::FrozenState>(adaptive.phase);
    const size_t used_arena_bytes = result.usedArenaBytes();
    /// Nothing frees what the arenas held at the freeze: the frozen kernel builds its lookup keys in a scratch arena.
    chassert(used_arena_bytes >= frozen.used_arena_bytes_at_freeze);
    return result.memoryUsage() > frozen.memory_usage_at_freeze + min_bytes
        || used_arena_bytes - frozen.used_arena_bytes_at_freeze > min_bytes;
}

void Aggregator::freezeAdaptive(AggregatedDataVariants & result, AdaptiveAggregationProducer & adaptive) const
{
    /// A table that was written to disk freezes again with the records and the bins it already has.
    if (!adaptive.partitions)
    {
        const auto & layout = adaptive.session->layout;
        adaptive.partitions = std::make_unique<PartitionedRecordBuffer>(
            layout.numPartitions(),
            adaptive_staging_block_buckets * layout.partitionsPerBucket(),
            layout.firstChunkBytes(),
            layout.maxChunkBytes());
    }
    adaptive.ensureTopKBins();
    adaptive.freeze(result.usedArenaBytes(), result.memoryUsage());
    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationLocalFreezes);
    LOG_TRACE(log, "Adaptive aggregation: local table frozen at {} keys", result.sizeWithoutOverflowRow());
}

void Aggregator::thawAdaptive(const AggregatedDataVariants & result, AdaptiveAggregationProducer & adaptive) const
{
    /// The table resumes ordinary insertion. The records staged so far stay in the producer's partitions, and the
    /// merge drains them.
    const auto & frozen = std::get<AdaptiveAggregationProducer::FrozenState>(adaptive.phase);
    LOG_TRACE(
        log,
        "Adaptive aggregation: thawed the local table at {} keys after {} rows and {} staged records ({} bytes, repeat factor {:.2f})",
        result.sizeWithoutOverflowRow(),
        frozen.rows,
        frozen.staged_records,
        frozen.staged_bytes,
        static_cast<double>(frozen.staged_records)
            / static_cast<double>(frozen.getEstimatedStagedKeyCount()));
    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationThaws);
    adaptive.standDown();
}

std::optional<AdaptiveNullKeySlot> findAdaptiveNullKey(AggregatedDataVariants & table)
{
    const auto find = []<typename Method>(Method & method) -> std::optional<AdaptiveNullKeySlot>
    {
        if constexpr (keeps_null_key_slot<Method>)
        {
            if (method.data.hasNullKeyData())
                return AdaptiveNullKeySlot{method.data.hasNullKeyData(), method.data.getNullKeyData()};
        }
        return std::nullopt;
    };

    switch (table.type)
    {
        case AggregatedDataVariants::Type::EMPTY:
            return std::nullopt;
#define M(NAME) \
        case AggregatedDataVariants::Type::NAME: \
            return find(*table.NAME);
        APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)
        APPLY_FOR_VARIANTS_TWO_LEVEL(M)
#undef M
        default:
            throw Exception(
                ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT,
                "The adaptive aggregation cannot read the NULL key of variant {}",
                table.getMethodName());
    }
}

void Aggregator::accountAdaptiveTable(
    AggregatedDataVariants & table,
    AdaptiveAggregationProducer & adaptive,
    bool ranks_groups,
    std::array<UInt64, ADAPTIVE_AGGREGATION_NUM_BUCKETS> * max_rank_per_bucket) const
{
    /// For a descending top-K, each table's K-th largest rank is a lower bound on the final K-th rank.
    /// For example, if the tenth largest `count` is 500 here, at least ten groups have 500 rows or more
    /// after the merge. The largest such bound across tables lets even the first merge units skip bins
    /// below it, before any unit has produced output. A table with fewer than K groups contributes zero. A partial
    /// sum of a `sum` or a `sumIf` is no floor: the sum wraps, and a signed one can lose what it gained.
    const bool sum_keys = bucket_top_k_rank == BucketTopKRank::PositiveSum
        && bucket_top_k_positive_sum != Params::BucketTopKPositiveSum::CountIf;
    std::optional<AdaptiveTopKThreshold> table_threshold;
    if (ranks_groups && !sum_keys)
        table_threshold.emplace(params.bucket_top_k, /*ascending_=*/false, /*best_possible_rank_=*/std::nullopt);

    if (ranks_groups || !adaptive_parallel_merge_indices.empty())
        adaptive.estimated_merge_work += collectAdaptiveTableStatistics(
            table,
            adaptive.count_bins.isAllocated() ? &adaptive.count_bins : nullptr,
            max_rank_per_bucket,
            table_threshold ? &*table_threshold : nullptr);

    /// The NULL key is a group outside the cells, which the statistics do not rank. Every top-K needs its rank
    /// (see `AdaptiveTopKNullKey`), and the threshold takes it like the rank of a cell.
    if (params.bucket_top_k)
    {
        if (auto key = findAdaptiveNullKey(table))
        {
            MutableColumnPtr scratch;
            if (bucketTopKRankNeedsFinalization())
                scratch = createBucketTopKRankScratch();
            const UInt64 rank = bucketTopKRank(key->state, scratch.get(), table.aggregates_pool);
            /// The NULL key of a `sum` or a `sumIf` adds the magnitudes of its partial sums (see
            /// `AdaptiveTopKNullKey::setRanksBoundOnly`).
            adaptive.null_key_ranks.add(sum_keys ? positiveSumMagnitude(rank, *scratch) : rank, bucket_top_k_rank == BucketTopKRank::Extremum);
            if (table_threshold)
                table_threshold->offer({&rank, 1});
        }
    }

    if (table_threshold)
        adaptive.top_k_floor = std::max(adaptive.top_k_floor, table_threshold->current());
}

void Aggregator::finishAdaptiveProducer(AggregatedDataVariants & local_variants, AdaptiveAggregationProducer & adaptive) const
{
    auto & shared = *adaptive.session;

    /// Once the aggregation has written to disk, a table that is worth a write goes to disk as well, so the
    /// tables that stay in memory for the merge take only a part of the external-aggregation threshold. The end
    /// of every block switched away from the table's tracker, which reported the allocations of the block to it,
    /// so the decision reads all of the table's memory.
    if (shared.spill_streams.hasSpilled())
    {
        if (adaptive.completedTablesWorthSpilling(adaptiveSpillMinBytes(params)))
        {
            std::optional<MemoryTrackerSwitcher> scope;
            if (auto * tracker = aggregatorTracker())
                scope.emplace(tracker);
            spillCompletedTables(adaptive);
        }
        if (local_variants.hasData())
        {
            std::optional<MemoryTrackerSwitcher> scope;
            MemoryTracker * aggregator_tracker = switchToOwnTracker(local_variants, scope);
            if (adaptiveTableWorthSpilling(local_variants, adaptive))
                spillAdaptiveTable(local_variants, adaptive, aggregator_tracker);
        }
    }

    /// A producer creates its partitions at its first freeze and keeps them through thaws and spills.
    const bool froze = adaptive.partitions != nullptr;

    /// Only a merge that prunes needs the ranks of the table's groups. No producer freezes in a run that
    /// starts thawed, so its merge prunes only once a table went to disk, or where the pruning pays for the
    /// adaptive merge without that (see `prepareAdaptiveMerge`). If another producer writes the first table to
    /// disk after this one finished, the merge ranks the groups of this table itself.
    const bool ranks_groups = params.adaptiveTopKPrunes()
        && (!shared.starts_thawed || shared.spill_streams.hasSpilled() || adaptiveTopKPrunesHeavyStates());

    /// A producer that started thawed can have a large table, so it fills its bins here to spare the merge
    /// a second scan. A producer still learning in its first table can leave that small table to the merge.
    if (ranks_groups && adaptive.isBaseline())
        adaptive.ensureTopKBins();
    const bool has_bins = adaptive.count_bins.isAllocated();

    /// Only heavy states can justify pruning when no producer froze or spilled a table. For those states
    /// a producer without bins reports the largest rank in each bucket, so even a merge with no bins can
    /// start with the buckets most likely to raise the threshold.
    std::array<UInt64, ADAPTIVE_AGGREGATION_NUM_BUCKETS> max_rank_per_bucket_storage{};
    auto * const max_rank_per_bucket = !has_bins && adaptiveTopKPrunesHeavyStates() ? &max_rank_per_bucket_storage : nullptr;

    /// Index single-level tables on the producer thread while their cells are still in cache.
    /// Both the bucket merge and the partition merge read them in place. A table that went
    /// two-level after thawing already has buckets.
    size_t table_cells = 0;
    size_t table_arena_bytes = 0;
    const auto prepare_table = [&](AggregatedDataVariants & table)
    {
        accountAdaptiveTable(table, adaptive, ranks_groups, max_rank_per_bucket);
        if (table.isConvertibleToTwoLevel())
            table.indexCells(shared.layout.numPartitions(), [&](UInt64 hash) { return shared.layout.partitionOf(hash); });
        table_cells += table.sizeWithoutOverflowRow();
        table_arena_bytes += table.usedArenaBytes();
    };
    for (const auto & table : adaptive.completed_tables)
        prepare_table(*table);
    prepare_table(local_variants);

    std::optional<AdaptiveTopKPruning::ProducerBins> bins;
    if (has_bins)
        bins = AdaptiveTopKPruning::finalizeProducerCounts(std::move(adaptive.count_bins));

    /// The tails point into the records that the producer hands over, and no tail may roll a record back
    /// once the appending finishes.
    adaptive.tails.reset();
    if (froze)
        adaptive.partitions->finishAppending();

    /// The producer stages nothing more, so it frees the arrays of its misses here, in its own thread. The transform
    /// that owns the producer lives until the pipeline is destroyed, which one thread does for every transform.
    adaptive.misses = {};
    adaptive.extremum_keys = {};
    adaptive.value_images = {};
    adaptive.condition_images = {};

    std::lock_guard lock(shared.producer_buffers_mutex);
    shared.estimated_merge_work
        += adaptive.estimated_merge_work + adaptive.total_staged_records * adaptive_parallel_merge_indices.size();
    shared.has_spilled_tables |= adaptive.spilled_groups != 0;
    shared.completed_tables.append_range(adaptive.completed_tables | std::views::as_rvalue);
    shared.table_cells += table_cells;
    shared.table_arena_bytes += table_arena_bytes;
    shared.records += adaptive.total_staged_records + adaptive.spilled_groups;
    shared.record_bytes += adaptive.total_staged_record_bytes + adaptive.spilled_group_bytes;
    shared.top_k_floor = std::max(shared.top_k_floor, adaptive.top_k_floor);
    shared.top_k_null_key.addProducerRanks(adaptive.null_key_ranks, bucket_top_k_rank == BucketTopKRank::Extremum);
    if (froze)
    {
        ++shared.frozen_producers;
        /// Only a thaw puts a producer that froze back on the baseline path (see `thawAdaptive`).
        shared.thawed_producers += adaptive.isBaseline();
        shared.spillable_handed_over_bytes.fetch_add(adaptive.partitions->allocatedChunkBytes(), std::memory_order_relaxed);
        shared.producer_buffers.push_back(std::move(adaptive.partitions));
    }
    if (bins)
        shared.top_k_pruning->addProducerBins(std::move(*bins));
    else if (params.adaptiveTopKPrunes())
        shared.top_k_pruning->addMergeCountedTable(local_variants, max_rank_per_bucket);
}

void Aggregator::prepareAdaptiveMerge(AdaptiveAggregationSession & shared, bool collects_statistics) const
{
    /// Waits for a spill in progress. All producers have finished, so no one can make the buffers
    /// spillable again. The merge can read them without the lock.
    {
        std::lock_guard lock(shared.producer_buffers_mutex);
        shared.spillable_handed_over_bytes.store(0, std::memory_order_relaxed);
    }

    /// Only the bucket merge can read staged records and spilled groups. With just in-memory tables,
    /// pruning can still justify it when it saves the merge of heavy states and the top keeps few groups.
    /// The tables must hold at least one merge unit and an average of `bucket_top_k` cells per bucket.
    const bool needs_bucket_merge = shared.frozen_producers || shared.has_spilled_tables;
    auto & pruning = shared.top_k_pruning;
    if (pruning)
    {
        const size_t min_cells = std::max(adaptive_merge_unit_records, params.bucket_top_k * ADAPTIVE_AGGREGATION_NUM_BUCKETS);
        const bool prune_tables = adaptiveTopKPrunesHeavyStates() && shared.table_cells >= min_cells;

        /// Runtime dataflow statistics need every group converted, and positive-sum bins that some producer gave up
        /// bound nothing.
        if (collects_statistics || pruning->positiveSumsGivenUp() || (!needs_bucket_merge && !prune_tables))
            pruning.reset();
        else
            pruning->orderBuckets(shared.producers, shared.top_k_null_key.upperBound());
    }

    shared.merge_by_buckets = needs_bucket_merge || pruning;

    /// Every bucket merge feeding a top-K shares a threshold, even without pruning by bins.
    if (!shared.merge_by_buckets || !params.bucket_top_k)
        return;

    /// Without the pruning, a positive-sum rank is selected by its result (see `convertOneBucketToChunks`).
    if (bucket_top_k_rank == BucketTopKRank::PositiveSum && !pruning)
        return;

    /// Settling skips units unread, whose groups the statistics need. A throw-mode group limit allows it,
    /// as it allows the pruning: the merge checks the limit against the groups it builds (see
    /// `checkMergedGroupLimit`). Settling also drops the groups tied with the output ones, which `LIMIT`
    /// allows only because the order is by the rank alone and not `WITH TIES` (see
    /// `tryPushBucketTopKIntoAggregation`). A descending order never settles, because a rank has no largest
    /// possible value.
    std::optional<UInt64> best_possible_rank;
    if (params.bucket_top_k_ascending && !collects_statistics)
        best_possible_rank = bucket_top_k_min_rank;
    shared.top_k_threshold = std::make_unique<AdaptiveTopKThreshold>(
        params.bucket_top_k, params.bucket_top_k_ascending, best_possible_rank, shared.top_k_floor);

    shared.top_k_null_key.offerBeforeMerge(
        *shared.top_k_threshold, params.bucket_top_k_ascending, /*exact_ranks=*/bucket_top_k_rank != BucketTopKRank::FinalizedResult);
}

UInt32 AdaptiveAggregationSession::bucketToMerge(UInt32 claim, UInt32 buckets_per_claim) const
{
    if (!top_k_pruning)
        return claim * buckets_per_claim;
    chassert(buckets_per_claim == 1);
    return top_k_pruning->bucketToMerge(claim);
}

size_t Aggregator::spillAdaptiveProducer(
    AggregatedDataVariants & result, AdaptiveAggregationProducer & adaptive, size_t at_least_bytes) const
{
    std::optional<MemoryTrackerSwitcher> memory_tracker_switcher;
    MemoryTracker * aggregator_tracker = switchToOwnTracker(result, memory_tracker_switcher);

    size_t released = 0;
    {
        /// Neither the staged records nor the completed tables belong to the active table's tracker.
        std::optional<MemoryTrackerSwitcher> aggregator_scope;
        if (aggregator_tracker)
            aggregator_scope.emplace(aggregator_tracker);
        if (const size_t staged_bytes = adaptive.stagedBytes())
        {
            spillAdaptiveStagedRecords(adaptive);
            released = staged_bytes;
        }
        if (released < at_least_bytes && !adaptive.completed_tables.empty())
            released += spillCompletedTables(adaptive);
    }
    if (released >= at_least_bytes || !result.hasData())
        return released;

    const size_t before = result.memoryUsage();
    spillAdaptiveTable(result, adaptive, aggregator_tracker);
    const size_t after = result.memoryUsage();
    return released + (before > after ? before - after : 0);
}

size_t Aggregator::spillHandedOverStagedRecords(AdaptiveAggregationSession & shared) const
{
    /// The records were staged under the aggregator's tracker (see `executeOnBlock`), and their release is charged to
    /// it as well.
    std::optional<MemoryTrackerSwitcher> aggregator_scope;
    if (MemoryTracker * aggregator_tracker = aggregatorTracker())
        aggregator_scope.emplace(aggregator_tracker);

    std::lock_guard lock(shared.producer_buffers_mutex);
    const size_t spillable_bytes = shared.spillable_handed_over_bytes.load(std::memory_order_relaxed);
    if (!spillable_bytes)
        return 0;

    size_t released = 0;
    for (const auto & partitions : shared.producer_buffers)
    {
        if (const size_t staged_bytes = partitions->allocatedChunkBytes())
        {
            spillAdaptivePartitions(shared, *partitions);
            released += staged_bytes;
        }
    }
    /// Every hand-over added the bytes of its buffer, and a spill writes out every buffer.
    chassert(released == spillable_bytes);
    shared.spillable_handed_over_bytes.store(0, std::memory_order_relaxed);
    return released;
}

void Aggregator::spillAdaptiveStagedRecords(AdaptiveAggregationProducer & adaptive) const
{
    /// The tails point into the records that the spill writes out and releases.
    adaptive.tails.reset();
    if (auto * frozen = std::get_if<AdaptiveAggregationProducer::FrozenState>(&adaptive.phase); frozen && frozen->bypass_window)
        frozen->bypass_window->accountSpill(*adaptive.partitions);
    spillAdaptivePartitions(*adaptive.session, *adaptive.partitions);
}

void Aggregator::spillAdaptivePartitions(AdaptiveAggregationSession & shared, PartitionedRecordBuffer & partitions) const
{
    AdaptiveSpillStreams::Writer writer(shared.spill_streams, partitions.allocatedChunkBytes(), params.min_free_disk_space);
    partitions.finishAppending();

    /// The buffers spilled together start at different partitions, so they do not queue on the same stream's lock
    /// partition after partition.
    const size_t num_partitions = shared.layout.numPartitions();
    const size_t first_partition = (reinterpret_cast<uintptr_t>(&partitions) >> 6) % num_partitions;
    size_t spilled_records = 0;
    size_t spilled_bytes = 0;
    for (size_t i = 0; i < num_partitions; ++i)
    {
        const size_t partition = (first_partition + i) % num_partitions;
        const UInt64 records = partitions.recordsOf(partition);
        if (!records)
            continue;

        spilled_bytes += writer.appendStagedRecords(partition, partitions);
        partitions.releasePartition(partition);
        spilled_records += records;
    }

    partitions.clear();

    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationSpills);
    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationSpilledRecords, spilled_records);
    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationSpilledBytes, spilled_bytes);
    LOG_TRACE(log, "Adaptive aggregation: spilled {} staged records ({} bytes)", spilled_records, spilled_bytes);
}

bool Aggregator::adaptiveTopKPruningFreesStaging(AggregatedDataVariants & table, AdaptiveAggregationProducer & adaptive) const
{
    /// Only a lone `count()` weighs the pruning against a thaw: its records combine the repeats of a key in a
    /// batch, so staging costs little where the merge frees most of them unread, and its table keeps the count
    /// of each key in the cell, where `adaptiveLocalTopKCount` reads the local top. The other aggregates thaw
    /// on the evidence alone, a row selection too, although its records combine as well.
    if (!is_simple_count || !params.adaptiveTopKPrunes())
        return false;
    chassert(adaptive.count_bins.isAllocated());
    auto & frozen = std::get<AdaptiveAggregationProducer::FrozenState>(adaptive.phase);
    if (frozen.staged_records < frozen.next_pruning_check)
        return true;
    frozen.next_pruning_check = 2 * frozen.staged_records;

    /// The hot keys set the local top whether the table holds them or, once the table stopped probing (see
    /// `FrozenState::finishProbeWindow`), the bins do. Staging costs per record: a cold row in a bin
    /// far below the top is a record of its own, while the rows of a hot key combine into few. The merge
    /// bounds a bin by the sum of all producers' bins, so a bin counts as pruned only below the top divided
    /// by their number (see `adaptive_thaw_min_pruned_bin_divisor`). For example, with `LIMIT 10`,
    /// 8 producers and a local top of 8000 rows, the records in the bins below 1000 rows are those the merge
    /// is expected to free. Without a local top, every staged group may be in the top, so the pruning frees
    /// nothing.
    const auto top = adaptiveLocalTopKCount(table, adaptive.count_bins);
    if (!top)
        return false;
    const size_t divisor = std::max(adaptive_thaw_min_pruned_bin_divisor, adaptive.session->producers);
    return adaptive_thaw_pruned_share_inverse * adaptive.count_bins.rowsInBinsBelow(*top / divisor) >= frozen.staged_records;
}

std::optional<Aggregator::AdaptiveStagingVerdict> Aggregator::adaptiveStagingVerdict(const AdaptiveAggregationSession & shared) const
{
    /// A run measures the verdict only when some producer froze and the producers could thaw.
    /// Disabling thaw skips its sampling and keeps the tables frozen however often the staged keys repeat.
    /// The verdict needs at least half of the frozen producers to have thawed. A few threads that repeat on
    /// an otherwise healthy stream do not keep the next runs from freezing. But when half of the threads thaw,
    /// every later run pays their switch in the middle of the stream, and the baseline path from the start
    /// wins. For example, `SELECT UserID, any(SearchPhrase) FROM hits GROUP BY UserID` thaws half of its threads
    /// in every run, so its later runs take longer when they freeze.
    if (!shared.frozen_producers || !params.adaptiveMayThaw())
        return std::nullopt;
    return AdaptiveStagingVerdict{
        .lone_producer = shared.hasLoneProducer(), .repeat_dominated = 2 * shared.thawed_producers >= shared.frozen_producers};
}

}
