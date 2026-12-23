#include <algorithm>
#include <optional>

#include <Common/FailPoint.h>
#include <Common/MemoryTrackerSwitcher.h>
#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Common/logger_useful.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveAggregationImpl.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveRowSelection.h>
#include <Interpreters/Aggregator.h>
#include <Interpreters/HashTablesStatistics.h>
#include <Common/PaddedSpan.h>

namespace ProfileEvents
{
    extern const Event AdaptiveAggregationLocalFreezes;
    extern const Event AdaptiveAggregationThaws;
    extern const Event AdaptiveAggregationStagedRecords;
    extern const Event AdaptiveAggregationStagedBytes;
    extern const Event AdaptiveAggregationStagedRecordBytes;
    extern const Event AdaptiveAggregationSpills;
    extern const Event AdaptiveAggregationSpilledRecords;
    extern const Event AdaptiveAggregationSpilledBytes;
    extern const Event AdaptiveAggregationFrozenTableSpills;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace FailPoints
{
    extern const char adaptive_aggregation_spill_no_room_to_append[];
}

namespace
{

/// The floor of a producer's writes to disk (see `adaptive_spill_min_bytes`), raised to
/// `min_bytes_before_external_group_by`, as for the tables of the baseline path.
size_t adaptiveSpillMinBytes(const Aggregator::Params & params)
{
    return std::max(
        std::min(adaptive_spill_min_bytes, params.max_bytes_before_external_group_by / (2 * params.max_threads)),
        params.min_bytes_before_external_group_by);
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
        + static_cast<UInt128>(adaptive_state_bytes_per_distinct_input) * frozen.getEstimatedDistinctInputCount();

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
    auto & images = adaptive.extremum_images;
    images.resize(total);
    fillOrderedImages(bucket_top_k_extremum_type, column, misses.slotRows(slot), total, images.data());
    for (size_t i = 0; i < total; ++i)
        adaptive.count_bins.addExtreme(hashes[i], extremumRankKey(images[i]));
}

void Aggregator::addPositiveSumsToBins(const Columns & columns, AdaptiveAggregationProducer & adaptive) const
{
    auto & bins = adaptive.count_bins;
    if (bins.positiveSumsGivenUp())
        return;
    const auto & misses = adaptive.misses;
    const size_t total = misses.size();
    const UInt64 * hashes = misses.getHashes().data();
    /// The aggregation has no row selection (see the constructor), so a record is one row, whose amount is below 2^32.
    chassert(!misses.hasMultiplicities());
    const UInt32 * rows = misses.slotRows(0);
    const auto & positions = aggregates_positions[params.bucket_top_k_rank_index];
    const auto kind = bucket_top_k_positive_sum;

    auto & values = adaptive.extremum_images;
    if (kind != Params::BucketTopKPositiveSum::CountIf)
    {
        values.resize(total);
        fillOrderedImages(bucket_top_k_positive_sum_value_type, *columns[positions.front()], rows, total, values.data());
    }
    auto & conditions = adaptive.condition_images;
    if (kind != Params::BucketTopKPositiveSum::Sum)
    {
        conditions.resize(total);
        fillOrderedImages(bucket_top_k_positive_sum_condition_type, *columns[positions.back()], rows, total, conditions.data());
    }

    /// A row that adds nothing leaves its bin alone: the bins take a megabyte that the rows reach in random order, and
    /// values that are mostly 0, like a flag or the condition of a rare event, then cost little.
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
    adaptive.total_staged_records += records;
    adaptive.total_staged_record_bytes += staged.record_bytes;
    chassert(adaptive.total_staged_record_bytes >= replaced_bytes.record_bytes);
    adaptive.total_staged_record_bytes -= replaced_bytes.record_bytes;

    /// The routing hash of a staged record is the hash of its key in the producer's table (see
    /// `AdaptiveDistinctKeyCounter`).
    if (adaptive.distinct_key_counter)
        for (size_t i = 0; i < total; ++i)
            adaptive.distinct_key_counter->add(hashes[i]);

    /// The thaw evidence of the thread (see `adaptiveStagingRepeats`). A batch updates:
    ///
    /// - `staged_records` grows by the batch's record count.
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
    /// - The sample receives routing hashes matching `hash & 0xFF == 0`. Each distinct key has the
    ///   same sampling probability, and `distinct_sampled_hashes` counts its repeats once.
    ///   For a growing set aggregate, a bounded sketch also counts distinct argument tuples of these
    ///   keys, including the key in their hash because equal arguments in different groups occupy
    ///   separate states.
    if (params.adaptiveMayThaw())
    {
        chassert(!adaptive_state_bytes_per_distinct_input || adaptive_distinct_input_aggregate < aggregates_positions.size());
        auto & frozen = std::get<AdaptiveAggregationProducer::FrozenState>(adaptive.phase);
        frozen.staged_records += records;
        frozen.staged_bytes += staged.record_bytes + total * adaptive_thaw_record_cost;
        chassert(frozen.staged_bytes >= replaced_bytes.record_bytes + replaced * adaptive_thaw_record_cost);
        frozen.staged_bytes -= replaced_bytes.record_bytes + replaced * adaptive_thaw_record_cost;
        const auto sample = [&](size_t i)
        {
            const auto hash = hashes[i];
            if ((hash & adaptive_thaw_sample_mask) != 0)
                return;
            frozen.addSampledHash(hash);
            if (adaptive_state_bytes_per_distinct_input)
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
                sampled |= (hashes[j] & adaptive_thaw_sample_mask) == 0;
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
    const auto layout = AdaptivePartitionLayout::forProducers(producers, params.max_bytes_before_external_group_by);
    TemporaryDataOnDiskScopePtr spill_scope;
    if (tmp_data)
    {
        /// An eighth of the threshold over the three buffers of each of the streams, one per partition. The memory
        /// scheduler can ask for a spill without a threshold, and then the streams take the floor.
        const size_t buffers_share = params.max_bytes_before_external_group_by / (8 * 3 * layout.numPartitions());
        const size_t buffer_bytes = std::min(tmp_data->getSettings().buffer_size, std::max(buffers_share, adaptive_spill_min_buffer_bytes));
        spill_scope = tmp_data->childScope(tmp_data->getSettings().metrics, buffer_bytes);
    }
    const bool extremum_rank = params.bucket_top_k && bucket_top_k_rank == BucketTopKRank::Extremum;
    const bool positive_sum_rank = params.bucket_top_k && bucket_top_k_rank == BucketTopKRank::PositiveSum;
    auto session = std::make_shared<AdaptiveAggregationSession>(
        producers,
        layout,
        std::move(spill_scope),
        params.adaptiveTopKPrunes()
            ? std::make_unique<AdaptiveTopKPruning>(extremum_rank, positive_sum_rank, bucket_top_k_positive_sum_signed)
            : nullptr);
    if (extremum_rank)
        session->top_k_null_key.setRanksCombineByMax();
    /// The NULL key of a `countIf` is a count, which its ranks sum to.
    if (positive_sum_rank && bucket_top_k_positive_sum != Params::BucketTopKPositiveSum::CountIf)
        session->top_k_null_key.setRanksBoundOnly(bucket_top_k_positive_sum_signed);
    return session;
}

bool Aggregator::advanceAdaptiveProducer(
    AggregatedDataVariants & result, AdaptiveAggregationProducer & adaptive, size_t rows, bool over_external_threshold) const
{
    /// Over the external-aggregation threshold a producer writes its staged records to disk, whatever its phase: one
    /// back on the baseline path keeps the records it staged while frozen, which flushing its own table cannot free.
    if (over_external_threshold && adaptiveStagingWorthSpilling(adaptive))
        spillAdaptiveStagedRecords(adaptive);

    /// A frozen producer whose staged stream repeats its misses thaws for good, and the baseline's checks
    /// apply, unless the top-K pruning is expected to free most of what it stages.
    if (adaptive.isFrozen() && adaptiveStagingRepeats(adaptive) && !adaptiveTopKPruningFreesStaging(result, adaptive))
        thawAdaptive(result, adaptive);
    if (adaptive.isBaseline())
    {
        /// A thawed producer stages no more keys, and its table takes back the staged keys as they repeat.
        /// Once the keys outside the table are within the error margin of the counter, the exact check of
        /// the table takes over: a producer over the limit by more than them has a table over the limit.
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

    /// A learning table is written once its tracked memory reaches the floor, so a table that was just written and
    /// learns its keys again from empty is not written on every block while the query stays over the threshold.
    if (adaptive.isLearning())
        return result.memoryUsage() >= min_bytes && result.hasData();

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
    if (params.adaptiveTopKPrunes() && !adaptive.count_bins.isAllocated())
    {
        if (bucket_top_k_rank == BucketTopKRank::PositiveSum)
            adaptive.count_bins.allocatePositiveSums();
        else
            adaptive.count_bins.allocate(/*extremum=*/bucket_top_k_rank == BucketTopKRank::Extremum);
    }
    const size_t keys = result.sizeWithoutOverflowRow();
    adaptive.freeze(result.usedArenaBytes(), result.memoryUsage());
    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationLocalFreezes);
    LOG_TRACE(log, "Adaptive aggregation: local table frozen at {} keys", keys);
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

void Aggregator::finishAdaptiveProducer(AggregatedDataVariants & local_variants, AdaptiveAggregationProducer & adaptive) const
{
    auto & shared = *adaptive.session;
    /// A producer creates its partitions at its first freeze and keeps them through thaws and spills.
    const bool froze = adaptive.partitions != nullptr;

    /// The bins of a producer that froze take the rows of its own table as well, whatever its phase now. A producer
    /// that never froze has no bins and hands its table over instead, which the adaptive merge counts. An aggregation in
    /// which no producer froze takes the adaptive merge only where the pruning pays for it (see
    /// `mergePrunesByTopK`); the ordinary merge does not prune.
    AdaptiveTopKCountBins * count_bins = adaptive.count_bins.isAllocated() ? &adaptive.count_bins : nullptr;

    /// A producer that never froze measures the largest count of each bucket of its table, by which the pruning merges
    /// the buckets with the largest bounds first. Only the pruning of an aggregation in which no producer froze lacks the
    /// bins that order the buckets otherwise, so the producer measures them only where that pruning can run (see
    /// `adaptiveTopKPrunesWithoutFreeze`).
    std::array<UInt64, ADAPTIVE_AGGREGATION_NUM_BUCKETS> max_count_per_bucket_storage{};
    auto * const max_count_per_bucket = !count_bins && adaptiveTopKPrunesWithoutFreeze() ? &max_count_per_bucket_storage : nullptr;

    /// A descending top-K takes a floor from the producer's own table: the threshold of the table's own ranks, the
    /// worst of its `bucket_top_k` best. The rank of a group in the table counts only what this producer aggregated
    /// into it, so the group's final rank is at least that, and `bucket_top_k` groups reach the table's threshold.
    /// For example, with a top 10 by `count`, a table whose tenth largest count is 500 proves that ten groups have
    /// 500 rows or more. The merge's threshold starts from the largest floor of the producers instead of zero, so the
    /// units that every merge task merges first, before any unit is converted, already skip the count bins bounded
    /// below it. A table with fewer than `bucket_top_k` groups leaves its threshold at zero, which is no floor. A partial
    /// sum of a `sum` or a `sumIf` is no floor: the sum wraps, and a signed one can lose what it gained.
    const bool table_ranks_bound_below = bucket_top_k_rank != BucketTopKRank::PositiveSum
        || bucket_top_k_positive_sum == Params::BucketTopKPositiveSum::CountIf;
    std::optional<AdaptiveTopKThreshold> table_threshold;
    if (params.adaptiveTopKPrunes() && table_ranks_bound_below)
        table_threshold.emplace(params.bucket_top_k, /*ascending_=*/false, /*best_possible_rank_=*/std::nullopt);

    size_t estimated_merge_work = adaptive.total_staged_records * adaptive_parallel_merge_indices.size();
    if (count_bins || max_count_per_bucket || table_threshold || !adaptive_parallel_merge_indices.empty())
        estimated_merge_work += collectAdaptiveTableStatistics(
            local_variants, count_bins, max_count_per_bucket, table_threshold ? &*table_threshold : nullptr);

    /// The NULL key of a method that keeps it in a slot of its own is a group outside the cells, which the
    /// count bins and the table's floor do not rank (see `keeps_null_key_slot`). The statistics above rank
    /// the groups only for a descending top-K with the pruning, while the session needs the NULL key's rank
    /// for every top-K (see `AdaptiveTopKNullKey`), so the producer reads it here. The rank joins the table's
    /// floor like the rank of a cell, and goes to the session.
    std::optional<UInt64> null_key_rank;
    if (params.bucket_top_k)
        null_key_rank = adaptiveNullKeyRank(local_variants);
    if (null_key_rank && table_threshold)
        table_threshold->offer({&*null_key_rank, 1});

    const UInt64 top_k_floor = table_threshold ? table_threshold->current() : 0;

    std::optional<AdaptiveTopKPruning::ProducerBins> bins;
    if (count_bins)
        bins = AdaptiveTopKPruning::finalizeProducerCounts(std::move(*count_bins));

    /// The tails point into the records that the producer hands over, and no tail may roll a record back
    /// once the appending finishes.
    adaptive.tails.reset();
    if (froze)
        adaptive.partitions->finishAppending();

    /// The merges read the cells of a table through its cell index (see
    /// `AggregatedDataVariants::indexCells`), whose partitions are those of the layout. A unit of the
    /// adaptive merge is a run of the partitions of a bucket, and the merge of tables that never froze merges
    /// partition by partition, so either reads its cells in place. The producer indexes its table here, in
    /// its own thread, while the table is in its cache. Every admitted method has a two-level form, so every
    /// single-level table is indexed, and a table that went two-level on the baseline path is read by
    /// buckets.
    if (local_variants.isConvertibleToTwoLevel())
        local_variants.indexCells(shared.layout.numPartitions(), [&](UInt64 hash) { return shared.layout.partitionOf(hash); });

    /// The producer stages nothing more, so it frees the arrays of its misses here, in its own thread. The transform
    /// that owns the producer lives until the pipeline is destroyed, which one thread does for every transform.
    adaptive.misses = {};
    adaptive.extremum_images = {};
    adaptive.condition_images = {};

    std::lock_guard lock(shared.producer_buffers_mutex);
    shared.estimated_merge_work += estimated_merge_work;
    ++shared.finished_producers;
    shared.table_cells += local_variants.sizeWithoutOverflowRow();
    shared.table_arena_bytes += local_variants.usedArenaBytes();
    shared.staged_records += adaptive.total_staged_records;
    shared.staged_record_bytes += adaptive.total_staged_record_bytes;
    shared.top_k_floor = std::max(shared.top_k_floor, top_k_floor);
    if (null_key_rank)
        shared.top_k_null_key.addProducerRank(*null_key_rank);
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
        shared.top_k_pruning->addMergeCountedTable(local_variants, max_count_per_bucket);
}

void Aggregator::prepareAdaptiveTopK(
    AdaptiveAggregationSession & shared, size_t producers, bool external_merge, bool collects_statistics) const
{
    shared.top_k_pruning_prepared = true;
    auto & pruning = shared.top_k_pruning;
    if (pruning)
    {
        if (mergePrunesByTopK(shared, *pruning, producers, external_merge, collects_statistics))
        {
            /// Bucket 0 holds the NULL key outside the bins. Every producer counted, so its upper bound
            /// holds.
            pruning->raiseBucketBound(0, shared.top_k_null_key.upperBound());
            pruning->orderBuckets();
        }
        else
            pruning.reset();
    }

    /// Only the bucket merge reads the threshold. A top-K without the pruning, such as an ascending one, needs
    /// it all the same.
    if (!params.bucket_top_k || external_merge || !shared.mergesByBuckets())
        return;

    /// A positive-sum rank without the pruning is selected by its result (see `convertOneBucketToChunks`): its threshold
    /// would skip nothing, as a descending one never settles.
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

    /// The producers' tables bound the NULL key's rank, so the threshold takes it before the merge.
    shared.top_k_null_key.offerBeforeMerge(
        *shared.top_k_threshold,
        params.bucket_top_k_ascending,
        /*exact_ranks=*/bucket_top_k_rank != BucketTopKRank::FinalizedResult && bucket_top_k_rank != BucketTopKRank::Extremum,
        /*every_producer_finished=*/shared.finished_producers == producers);
}

bool Aggregator::mergePrunesByTopK(
    const AdaptiveAggregationSession & shared,
    const AdaptiveTopKPruning & pruning,
    size_t producers,
    bool external_merge,
    bool collects_statistics) const
{
    /// An external merge reads back rows that nothing counted, and a merge that collects the runtime dataflow
    /// statistics needs every group converted.
    if (external_merge || collects_statistics)
        return false;

    /// The bounds need the rows of every producer, in its count bins or in its table. A producer without the
    /// adaptive context, another aggregator of a mixed projection pipeline, handed over neither.
    if (!pruning.countsEveryProducer(producers))
        return false;

    if (pruning.positiveSumsGivenUp())
        return false;

    /// Only the bucket merge prunes, and it runs anyway once some producer froze.
    if (shared.engaged())
        return true;

    /// Without a freeze, the bucket merge has to pay for itself. It does where it skips the merge of heavy
    /// states (see `adaptiveTopKPrunesWithoutFreeze`), and where the top keeps a small part of the groups:
    /// the tables hold at least as many cells per bucket as the top keeps groups, and a merge unit's worth in
    /// all.
    const size_t min_table_cells = std::max(adaptive_merge_unit_records, params.bucket_top_k * ADAPTIVE_AGGREGATION_NUM_BUCKETS);
    return adaptiveTopKPrunesWithoutFreeze() && shared.table_cells >= min_table_cells;
}

UInt32 AdaptiveAggregationSession::bucketToMerge(UInt32 claim, UInt32 buckets_per_claim) const
{
    if (!top_k_pruning)
        return claim * buckets_per_claim;
    chassert(buckets_per_claim == 1);
    return top_k_pruning->bucketToMerge(claim);
}

void Aggregator::spillAdaptiveTable(
    AggregatedDataVariants & result, AdaptiveAggregationProducer & adaptive, size_t max_temp_file_size) const
{
    chassert(result.hasData());

    /// The table goes to disk as a part of the ordinary external aggregation, which the merge reads next to the staged
    /// records. The producer then learns its keys again in an empty single-level table, which the frozen kernel pairs
    /// with its two-level twin, and freezes again at the same bounds.
    const size_t keys = result.sizeWithoutOverflowRow();
    result.convertToTwoLevel();
    writeToTemporaryFile(result, max_temp_file_size);
    result.resetToSingleLevel();
    if (adaptive.isFrozen())
        ProfileEvents::increment(ProfileEvents::AdaptiveAggregationFrozenTableSpills);
    adaptive.learnAgain();
    LOG_TRACE(log, "Adaptive aggregation: wrote the local table of {} keys to disk", keys);
}

size_t Aggregator::spillAdaptiveProducer(
    AggregatedDataVariants & result, AdaptiveAggregationProducer & adaptive, bool no_more_keys, size_t at_least_bytes) const
{
    std::optional<MemoryTrackerSwitcher> memory_tracker_switcher;
    MemoryTracker * aggregator_tracker = switchToOwnTracker(result, memory_tracker_switcher);

    size_t released = 0;
    if (const size_t staged_bytes = adaptive.stagedBytes())
    {
        /// The staging runs under the aggregator's tracker (see `executeOnBlock`), and so does the release of its records.
        std::optional<MemoryTrackerSwitcher> aggregator_scope;
        if (aggregator_tracker)
            aggregator_scope.emplace(aggregator_tracker);
        spillAdaptiveStagedRecords(adaptive);
        released = staged_bytes;
    }
    if (released >= at_least_bytes)
        return released;
    if (adaptive.isBaseline())
        return released + spill(result, no_more_keys);
    if (!result.hasData())
        return released;

    const size_t before = result.memoryUsage();
    spillAdaptiveTable(result, adaptive, getTemporaryFileReserveSize(before, params.min_free_disk_space));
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

void AdaptiveAggregationSession::endHandedOverSpills()
{
    std::lock_guard lock(producer_buffers_mutex);
    spillable_handed_over_bytes.store(0, std::memory_order_relaxed);
}

void Aggregator::spillAdaptiveStagedRecords(AdaptiveAggregationProducer & adaptive) const
{
    /// The tails point into the records that the spill writes out and releases.
    adaptive.tails.reset();
    spillAdaptivePartitions(*adaptive.session, *adaptive.partitions);
}

void Aggregator::spillAdaptivePartitions(AdaptiveAggregationSession & shared, PartitionedRecordBuffer & partitions) const
{
    if (!shared.spill_scope)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot write to temporary file because temporary file is not initialized");

    /// Every write of this spill goes to a disk that had room for the rest of the spill and the minimum free space, as
    /// the file of an ordinary spill does. A stream created by this spill goes to a disk of the temporary volume with
    /// that room. The appends to existing streams check each disk once, at the first append to it, and that check
    /// covers the later appends to the disk. The partitions written before already took their space on disk, so they
    /// are not counted again.
    size_t unwritten_bytes = partitions.allocatedChunkBytes();
    TemporaryAppendSpaceCheck space_check;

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

        const UInt64 partition_bytes = shared.spilled_partitions[partition].append(
            shared.spill_scope, partitions, partition, getTemporaryFileReserveSize(unwritten_bytes, params.min_free_disk_space), space_check);
        unwritten_bytes -= std::min<size_t>(unwritten_bytes, partition_bytes);
        spilled_bytes += partition_bytes;
        partitions.releasePartition(partition);
        spilled_records += records;
    }

    partitions.clear();

    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationSpills);
    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationSpilledRecords, spilled_records);
    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationSpilledBytes, spilled_bytes);
    LOG_TRACE(log, "Adaptive aggregation: spilled {} staged records ({} bytes)", spilled_records, spilled_bytes);
}

UInt64 AdaptiveAggregationSession::SpilledPartition::append(
    const TemporaryDataOnDiskScopePtr & scope,
    const PartitionedRecordBuffer & partitions,
    size_t partition,
    size_t reserve_size,
    TemporaryAppendSpaceCheck & space_check)
{
    UInt64 bytes = 0;
    partitions.forEachChunk(partition, [&](std::string_view chunk) { bytes += chunk.size(); });

    std::lock_guard lock(mutex);
    if (write_failure)
        std::rethrow_exception(write_failure);

    if (!stream)
    {
        stream = std::make_unique<TemporaryDataBuffer>(scope, reserve_size);
    }
    else
    {
        /// Stands for a disk that has no room left for the appends of the later spills.
        fiu_do_on(FailPoints::adaptive_aggregation_spill_no_room_to_append,
        {
            reserve_size = std::numeric_limits<size_t>::max();
        });
        space_check.beforeAppend(*stream, reserve_size);
    }
    try
    {
        writeBinaryLittleEndian(bytes, *stream);
        partitions.forEachChunk(partition, [&](std::string_view chunk) { stream->write(chunk.data(), chunk.size()); });
    }
    catch (...)
    {
        write_failure = std::current_exception();
        throw;
    }
    record_count += partitions.recordsOf(partition);
    return bytes;
}

void AdaptiveAggregationSession::SpilledPartition::readBack(const std::function<bool(PaddedSpan<const char>)> & callback)
{
    if (!stream)
        return;

    stream->finishWriting();
    auto in = stream->read();
    PaddedPODArray<char> block;
    while (!in->eof())
    {
        UInt64 bytes = 0;
        readBinaryLittleEndian(bytes, *in);
        block.resize(bytes);
        in->readStrict(block.data(), bytes);
        if (!callback(block))
            break;
    }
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
    /// `FrozenState::recordLocalProbeResults`), the bins do. Staging costs per record: a cold row in a bin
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
    /// A run measures the verdict only when some producer froze and the producers could thaw: a run that may
    /// not thaw gathers no evidence, and keeping its tables frozen whatever the repeats is what it asked for.
    /// The verdict needs at least half of the frozen producers to have thawed. A few threads that repeat on
    /// an otherwise healthy stream do not keep the next runs off the adaptive path. But when half of the
    /// threads thaw, every later run pays their switch in the middle of the stream, and the ordinary path
    /// from the start wins: `SELECT UserID, any(SearchPhrase) FROM hits GROUP BY UserID` thaws 4 of its 8
    /// threads in every run, and its later runs take 1.23 times as long when they stay adaptive.
    if (!shared.frozen_producers || !params.adaptiveMayThaw())
        return std::nullopt;
    return AdaptiveStagingVerdict{
        .lone_producer = shared.hasLoneProducer(), .repeat_dominated = 2 * shared.thawed_producers >= shared.frozen_producers};
}

/// The flushed variants' sizes are meaningless by the time the external path finishes, so a stored entry
/// keeps its sizes and the verdict of the other kind of run: only the verdict of this run is written, and
/// only when the run measured one.
void Aggregator::recordAdaptiveStagingVerdict(const AdaptiveAggregationSession & shared) const
{
    const auto & stats_params = params.stats_collecting_params;
    if (!stats_params.isCollectionAndUseEnabled())
        return;

    const auto verdict = adaptiveStagingVerdict(shared);
    if (!verdict)
        return;

    auto & stats = getHashTablesStatistics<AggregationEntry>();
    AggregationEntry entry;
    if (const auto prev = stats.getSizeHint(stats_params))
        entry = *prev;
    entry.adaptiveStagingRepeatDominated(verdict->lone_producer) = verdict->repeat_dominated;
    stats.update(entry, stats_params);
}

}
