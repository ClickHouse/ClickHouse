#include <algorithm>
#include <cstring>
#include <functional>
#include <limits>
#include <utility>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/AggregationUtils.h>
#include <Interpreters/Aggregator.h>
#include <base/PackedStringRef.h>
#include <Common/ProfileEvents.h>
#include <Common/assert_cast.h>

/** The top-K threshold merge: an implementation of Fagin's Threshold Algorithm (TA) over the
  * per-thread partial aggregation hash tables, for queries of the form
  *
  *     SELECT keys..., agg(...) FROM t GROUP BY keys ORDER BY agg(...) [DESC] LIMIT n
  *
  * where `agg` declares a `MergedValueBound` (`count`, the unsigned `sum`, `uniqExact`, `min`, `max`).
  *
  * After the parallel aggregation each thread holds a two-level hash table with partial states.
  * A bucket of the two-level split holds the same groups in every table, so the ordinary merge
  * (`mergeBucketImpl`) merges the bucket of every table into the first one - touching every
  * group - and only then the conversion materializes it. But the query needs just the n best
  * groups of the bucket (a group outside its own bucket's best n has at least n groups ahead of
  * it globally, so it cannot be in the global top n; the same argument as `Params::bucket_top_k`).
  *
  * TA finds those n groups while merging only the groups that can possibly rank among them:
  *
  * 1. For every table, the values of the partial states are peeked (`insertResultInto` is
  *    guaranteed to keep the state usable) and the bucket's cells are arranged into a heap by
  *    that value - this gives Fagin's "sorted access" without sorting whole lists.
  * 2. Cells are popped in the order of their partial values across all tables. The first time a
  *    group appears, it is looked up in every other table ("random access"), its states are
  *    merged, and its exact merged value ranks it in a bounded heap of the n best candidates.
  *    Consumed cells are nulled, so later pops of the same group are skipped.
  * 3. The threshold: the not-yet-popped partial values of any unseen group are bounded by the
  *    current heap tops, so the merged value of any unseen group is bounded by their combination
  *    - the sum for a `Subadditive` bound with descending order, the best top otherwise. The merge
  *    stops when this bound fails `HAVING` or cannot beat the worst of n kept candidates. No unseen
  *    group can then enter the result.
  *
  * The merge and the materialization become sublinear in the number of groups. The extremum
  * bounds (`max` descending, `min` ascending - the plan does not form the opposite directions,
  * where the threshold stays open) converge right after the top k candidates are found for any
  * number of tables; the summing bound of `count`/`sum`/`uniqExact` serves the single-table case (a pure
  * selection - see the commit gate below for why it is not worth committing to across several
  * tables). A pop budget with a bucket-shared verdict backstops the walks that fail to converge.
  */

namespace ProfileEvents
{
    extern const Event AggregationThresholdTopKMerges;
    extern const Event AggregationThresholdTopKMergedGroups;
    extern const Event AggregationThresholdTopKPrunedCells;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// How many cells the bucket must hold (across all tables) per requested group for the threshold
/// machinery to be preferred over the ordinary merge: below that everything is a candidate and
/// the setup cannot pay off.
constexpr size_t min_cells_per_k = 2;

/// How often the merge loop checks for cancellation.
constexpr size_t cancellation_check_period = 256;

UInt64 saturatingAdd(UInt64 a, UInt64 b)
{
    UInt64 sum = 0;
    if (__builtin_add_overflow(a, b, &sum))
        return std::numeric_limits<UInt64>::max();
    return sum;
}

}

std::optional<Aggregator::AggregatedChunk> Aggregator::tryMergeAndConvertOneBucketToChunkThresholdTopK(
    ManyAggregatedDataVariants & variants,
    Arena * arena,
    Int32 bucket,
    std::atomic<bool> & is_cancelled,
    std::atomic<int> * threshold_top_k_verdict,
    size_t * merged_group_count) const
{
    auto & merged_data = *variants[0];
    auto method = merged_data.type;

    if (false) {} // NOLINT
#define M(NAME) \
    else if (method == AggregatedDataVariants::Type::NAME) \
        return mergeAndConvertOneBucketToChunkThresholdTopKImpl<decltype(merged_data.NAME)::element_type>( \
            variants, arena, bucket, is_cancelled, threshold_top_k_verdict, merged_group_count);

    APPLY_FOR_VARIANTS_TWO_LEVEL(M)
#undef M

    return std::nullopt;
}

template <typename Method>
requires SetAggregationMethod<Method>
std::optional<Aggregator::AggregatedChunk> Aggregator::mergeAndConvertOneBucketToChunkThresholdTopKImpl(
    ManyAggregatedDataVariants &, Arena *, Int32, std::atomic<bool> &, std::atomic<int> *, size_t *) const
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "The top-K threshold merge does not support set methods");
}

template <typename Method>
requires MapAggregationMethod<Method>
std::optional<Aggregator::AggregatedChunk> Aggregator::mergeAndConvertOneBucketToChunkThresholdTopKImpl(
    ManyAggregatedDataVariants & variants,
    Arena * arena,
    Int32 bucket,
    std::atomic<bool> & is_cancelled,
    std::atomic<int> * threshold_top_k_verdict,
    size_t * merged_group_count) const
{
    /// The plan never requests the threshold merge for low-cardinality keys, but the dispatch above
    /// instantiates this template for every two-level method.
    if constexpr (Method::low_cardinality_optimization)
        return std::nullopt;
    else
    {
        /// The caller never passes a lone `count`, which keeps its count in the cell instead of a state (see
        /// `mergeAndConvertOneBucketToChunk`): the merge reads and merges states only.
        chassert(!is_simple_count);

        auto & merged_data = *variants[0];
        const auto & top_k = *params.threshold_top_k;
        const size_t k = top_k.k;
        const bool ascending = top_k.ascending;
        const size_t order_by_index = top_k.aggregate_index;
        const bool additive_descending = top_k.bound == MergedValueBound::Subadditive && !ascending;
        /// The `Subadditive` bound sums partial values, so they must be numbers; the plan
        /// guarantees it by requiring a `UInt64` result for that bound. `Maximum`/`Minimum`
        /// bounds only compare values, so any comparable type works through the column.
        const bool values_are_uint64 = top_k.bound == MergedValueBound::Subadditive;
        chassert(order_by_index < params.aggregates_size);
        /// `Subadditive` is a one-sided upper bound (see `MergedValueBound`), which serves the
        /// descending order alone - the ascending order would need the lower half, which the
        /// modular `UInt64` accumulators of `count` and `sum` do not provide. The plan pass
        /// never forms such a combination.
        chassert(!(values_are_uint64 && ascending));
        /// The extremum bounds are served only in the direction of the extremum (see the plan pass).
        chassert(top_k.bound != MergedValueBound::Maximum || !ascending);
        chassert(top_k.bound != MergedValueBound::Minimum || ascending);

        using Table = std::decay_t<decltype(getDataVariant<Method>(merged_data).data.impls[bucket])>;
        using TableKey = std::decay_t<decltype(std::declval<const typename Table::cell_type &>().getKey())>;

        std::vector<Table *> tables;
        tables.reserve(variants.size());
        size_t total_cells = 0;
        for (const auto & variant : variants)
        {
            Table & table = getDataVariant<Method>(*variant).data.impls[bucket];
            if (table.empty())
                continue;
            tables.push_back(&table);
            total_cells += table.size();
        }

        /// When (almost) every group is a candidate anyway, the ordinary merge is cheaper.
        if (total_cells <= k * min_cells_per_k)
            return std::nullopt;

        /// The summing bound serves only a dominant table (e.g. after the adaptive aggregator
        /// drained the frozen tables into one, with at most stray leftovers elsewhere), where it
        /// is nearly a pure selection that stops right after the top k groups. With the groups
        /// truly split across the tables it is not worth committing to: with near-uniform values
        /// the sum of the heads never lets the walk stop, and even when it converges, the groups
        /// it prunes are exactly the ones whose states are the cheapest to merge (they lost the
        /// ranking), so the measured outcome is parity at best. The extremum bounds converge
        /// right after the candidate heap fills for any number of tables.
        if (additive_descending)
        {
            size_t largest_table_cells = 0;
            for (const Table * table : tables)
                largest_table_cells = std::max(largest_table_cells, table->size());
            if (largest_table_cells * 8 < total_cells * 7)
                return std::nullopt;
        }

        /// Earlier buckets exhausted the walk budget: this value distribution does not converge.
        /// One bucket is not enough evidence - a single bucket can be an outlier (e.g. its tail
        /// ties keep the threshold open while the other buckets converge) - so the verdict needs
        /// two of them. A wasted walk costs one bucket's heap setup, out of the many buckets.
        if (threshold_top_k_verdict && threshold_top_k_verdict->load(std::memory_order_relaxed) >= 2)
            return std::nullopt;

        const IAggregateFunction * order_by_function = aggregate_functions[order_by_index];
        const size_t order_by_offset = offsets_of_aggregate_states[order_by_index];

        /// See the same handling in `convertOneBucketToChunk`: the adaptive merge's per-bucket
        /// arena must be handed to the output columns together with the ordinary pools.
        Arenas * pools_for_output = &merged_data.aggregates_pools;
        Arenas pools_with_bucket_arena;
        if (!merged_data.adaptive_merge_bucket_arenas.empty())
        {
            pools_with_bucket_arena = merged_data.aggregates_pools;
            pools_with_bucket_arena.push_back(merged_data.adaptive_merge_bucket_arenas[bucket]);
            pools_for_output = &pools_with_bucket_arena;
        }

        /// Fagin's sorted access: every table's cells with the partial value of the ordering
        /// aggregate, arranged as a heap ("sorted lists" materialized lazily).
        struct Entry
        {
            TableKey key{};
            AggregateDataPtr * slot = nullptr;  /// the cell's mapped slot; consumed cells are zeroed
            UInt32 value_index = 0;             /// into the list's values (entries are permuted by the heap)
        };

        struct List
        {
            Table * table = nullptr;
            std::vector<Entry> entries;
            /// The cells' states in the entries' order, for the batch peek of their values.
            PaddedPODArray<AggregateDataPtr> places;
            /// The peeked partial values, and a view of their data when the values are known to be
            /// UInt64.
            MutableColumnPtr values_column;
            const UInt64 * values_uint = nullptr;
            size_t heap_size = 0;
        };

        std::vector<List> lists(tables.size());

        /// One walk per table collects the cells; the values are peeked afterwards in batches.
        for (size_t i = 0; i < tables.size(); ++i)
        {
            List & list = lists[i];
            list.table = tables[i];
            const size_t cells = tables[i]->size();
            list.entries.reserve(cells);
            list.places.reserve(cells);
            tables[i]->forEachValue(
                [&](const auto & key, auto & mapped)
                {
                    list.places.push_back(mapped);
                    list.entries.push_back(Entry{key, &mapped, static_cast<UInt32>(list.entries.size())});
                });
            list.heap_size = list.entries.size();
        }

        /// A table of bucket 0 that holds only the NULL key has no cells to list (see `process_null_key`),
        /// and every step below reads the values of every list.
        std::erase_if(lists, [](const List & list) { return list.heap_size == 0; });

        /// Peek the partial values of every cell.
        for (List & list : lists)
        {
            list.values_column = order_by_function->getResultType()->createColumn();
            list.values_column->reserve(list.places.size());
            order_by_function->insertResultIntoBatchWithoutDestroying(
                0, list.places.size(), list.places.data(), order_by_offset, *list.values_column, arena);
            if (values_are_uint64)
                list.values_uint = assert_cast<const ColumnUInt64 &>(*list.values_column).getData().data();
        }

        /// The sum of the heads must strictly beat this value even before the heap fills.
        /// For `HAVING count() >= 10` the last rejected count is 9. A lower bound of 0 rejects none.
        const auto & having = params.bucket_top_k.getHavingBound();
        std::optional<UInt64> last_rejected;
        if (values_are_uint64 && having)
        {
            const UInt64 value = having->value->getUInt(0);
            if (having->strict)
                last_rejected = value;
            else if (value)
                last_rejected = value - 1;
        }

        /// The summing walk over a dominant table with leftovers elsewhere converges only if the
        /// leftovers are small next to the winners. Bound the pops before paying for the heaps:
        /// the k best merged values are at least the k-th best partial value `v_k` of the dominant
        /// table, and the heads of the other lists never exceed the sum `s` of their maximums, so
        /// once every cell above `v_k - s` is popped, the sum of the heads cannot beat the worst
        /// candidate. A tighter cutoff from `HAVING` replaces `v_k`. For a wrapping `sum` this is
        /// only an estimate, so an error can cost speed but cannot change the result.
        /// When the leftovers are tied with the winners (e.g. disjoint keys with a count
        /// of one everywhere), this bound covers the whole bucket and the walk would only trip the
        /// pop budget after half of it, so decline right away and count towards the verdict.
        if (additive_descending && lists.size() > 1)
        {
            size_t dominant = 0;
            for (size_t i = 1; i < lists.size(); ++i)
                if (lists[i].heap_size > lists[dominant].heap_size)
                    dominant = i;

            UInt64 others_max_sum = 0;
            for (size_t i = 0; i < lists.size(); ++i)
            {
                if (i == dominant)
                    continue;
                const UInt64 * values = lists[i].values_uint;
                others_max_sum = saturatingAdd(others_max_sum, *std::max_element(values, values + lists[i].heap_size));
            }

            const List & dominant_list = lists[dominant];
            UInt64 kth_value = 0;
            if (dominant_list.heap_size >= k)
            {
                PaddedPODArray<UInt64> dominant_values(dominant_list.values_uint, dominant_list.values_uint + dominant_list.heap_size);
                std::nth_element(dominant_values.begin(), dominant_values.begin() + (k - 1), dominant_values.end(), std::greater<UInt64>());
                kth_value = dominant_values[k - 1];
            }
            const UInt64 cutoff = std::max(kth_value, last_rejected.value_or(0));
            const UInt64 stop_value = cutoff > others_max_sum ? cutoff - others_max_sum : 0;

            size_t max_pops = 0;
            for (const List & list : lists)
                max_pops += std::count_if(
                    list.values_uint, list.values_uint + list.heap_size, [stop_value](UInt64 value) { return value > stop_value; });

            /// A pop costs a heap sift and a random access into every table, several times the
            /// per-cell cost of the ordinary merge.
            if (max_pops * 8 > total_cells)
            {
                if (threshold_top_k_verdict)
                    threshold_top_k_verdict->fetch_add(1, std::memory_order_relaxed);
                return std::nullopt;
            }
        }

        ProfileEvents::increment(ProfileEvents::AggregationThresholdTopKMerges);

        /// `better(a, b)`: a ranks strictly before b in the requested order. The generic
        /// comparison ranks NaNs consistently with the min/max merge itself, which ignores a NaN
        /// unless there is nothing else; the plan excludes floating-point ordering values anyway.
        const auto better_uint = [ascending](UInt64 a, UInt64 b) { return ascending ? a < b : a > b; };
        const int nan_direction_hint = top_k.bound == MergedValueBound::Maximum ? -1 : 1;
        const auto better_column = [ascending, nan_direction_hint](const IColumn & a_col, size_t a_row, const IColumn & b_col, size_t b_row)
        {
            const int cmp = a_col.compareAt(a_row, b_row, b_col, nan_direction_hint);
            return ascending ? cmp < 0 : cmp > 0;
        };

        const auto entry_better = [&](const List & list, const Entry & a, const Entry & b)
        {
            if (values_are_uint64)
                return better_uint(list.values_uint[a.value_index], list.values_uint[b.value_index]);
            return better_column(*list.values_column, a.value_index, *list.values_column, b.value_index);
        };

        /// The extremum bounds have a cutoff before any heap is built: the k-th best partial value
        /// `v_k` of any single table bounds the k-th best merged value, because that table holds k
        /// distinct groups at least as good as `v_k`, and a group's merged extremum is at least as
        /// good as each of its partial values. A group whose partial values are all strictly worse
        /// than the best such `v_k` merges to a strictly worse value and cannot rank, so only the
        /// cells at least as good as the cutoff enter the heaps (the other cells of their groups are
        /// still reached by the random access). The selection and the filter are batch column
        /// operations, so the setup no longer pays a virtual `compareAt` heap sift for every cell,
        /// which made the walk slower than the ordinary merge of cheap extremum states.
        if (!values_are_uint64)
        {
            const auto sort_direction = ascending ? IColumn::PermutationSortDirection::Ascending : IColumn::PermutationSortDirection::Descending;

            /// A merged extremum equals one of its partial values, so at least one cell of a
            /// qualifying group must pass `HAVING`. A tighter table cutoff admits ties.
            const IColumn * cutoff = having ? having->value.get() : nullptr;
            bool strict = having && having->strict;
            size_t cutoff_row = 0;
            IColumn::Permutation permutation;
            for (const List & list : lists)
            {
                if (list.heap_size < k)
                    continue;
                list.values_column->getPermutation(
                    sort_direction, IColumn::PermutationSortStability::Unstable, k, nan_direction_hint, permutation);
                const size_t row = permutation[k - 1];
                if (!cutoff || better_column(*list.values_column, row, *cutoff, cutoff_row))
                {
                    cutoff = list.values_column.get();
                    cutoff_row = row;
                    strict = false;
                }
            }

            if (cutoff)
            {
                /// The entries are not permuted yet, so the entry `j` holds the value row `j`.
                PaddedPODArray<Int8> compare_results;
                for (List & list : lists)
                {
                    compare_results.clear();
                    list.values_column->compareColumn(*cutoff, cutoff_row, nullptr, compare_results, ascending ? -1 : 1, nan_direction_hint);
                    size_t kept = 0;
                    for (size_t j = 0; j < list.heap_size; ++j)
                        if (strict ? compare_results[j] > 0 : compare_results[j] >= 0)
                        {
                            list.entries[kept] = list.entries[j];
                            ++kept;
                        }
                    list.entries.resize(kept);
                    list.heap_size = kept;
                }
                /// The walk reads the head of every list.
                std::erase_if(lists, [](const List & list) { return list.heap_size == 0; });
            }
        }

        for (List & list : lists)
        {
            std::make_heap(
                list.entries.begin(), list.entries.end(),
                [&](const Entry & a, const Entry & b) { return entry_better(list, b, a); });
        }

        /// Is the head of list a strictly better than the head of list b?
        const auto head_better = [&](const List & a, const List & b)
        {
            if (values_are_uint64)
                return better_uint(a.values_uint[a.entries.front().value_index], b.values_uint[b.entries.front().value_index]);
            return better_column(
                *a.values_column, a.entries.front().value_index, *b.values_column, b.entries.front().value_index);
        };

        /// The bounded heap of the bucket's best candidates, the worst kept one at the front.
        /// For the UInt64 path `value` is the exact merged value; otherwise it is a row in
        /// `exact_values_column` (append-only, rows of rejected candidates stay as garbage).
        struct Candidate
        {
            TableKey key;
            AggregateDataPtr place;
            UInt64 value;
            /// The group of the NULL key, which has no key in the table (see `process_null_key`).
            bool null_key;
        };

        std::vector<Candidate> candidates;
        candidates.reserve(k);
        MutableColumnPtr exact_values_column;
        MutableColumnPtr exact_value_scratch;
        if (values_are_uint64)
            exact_value_scratch = ColumnUInt64::create();
        else
            exact_values_column = order_by_function->getResultType()->createColumn();

        const auto candidate_worse = [&](const Candidate & a, const Candidate & b)
        {
            if (values_are_uint64)
                return better_uint(a.value, b.value);
            return better_column(*exact_values_column, a.value, *exact_values_column, b.value);
        };

        const auto destroy_place = [&](AggregateDataPtr place)
        {
            if (all_aggregates_has_trivial_destructor)
                return;
            for (size_t i = 0; i < params.aggregates_size; ++i)
                if (!aggregate_functions[i]->hasTrivialDestructor())
                    aggregate_functions[i]->destroy(place + offsets_of_aggregate_states[i]);
        };

        const auto destroy_candidates = [&]
        {
            for (const Candidate & candidate : candidates)
                destroy_place(candidate.place);
            candidates.clear();
        };

        /// The packed-string cells hand out an unpacked view, but probing a table needs the raw
        /// packed key; rebuild it with the method's content hash. The small encoding's `build`
        /// reads whole words starting at the key, and a view of another cell does not guarantee
        /// the required padding, so small keys go through a padded copy.
        const auto find_in = [](Table & table, const TableKey & key)
        {
            if constexpr (std::is_same_v<typename Method::Key, PackedStringRef>)
            {
                using PackedHash = typename Method::State::Hash;
                const size_t size = key.size();
                if (size <= PackedStringRef::MAX_SMALL_LEN)
                {
                    char padded[PackedStringRef::MAX_SMALL_LEN + 8] = {};
                    /// An empty key is a null view, and `memcpy` requires a valid source even for zero bytes.
                    if (size)
                        memcpy(padded, key.data(), size);
                    return table.find(PackedStringRef::build(padded, size, PackedHash{}));
                }
                /// NOLINTNEXTLINE(bugprone-suspicious-stringview-data-usage): the size is passed alongside
                return table.find(PackedStringRef::build(key.data(), size, PackedHash{}));
            }
            else if constexpr (std::is_same_v<TableKey, std::string_view>)
            {
                /// `StringHashTable` reads a key of 1..8 bytes as one whole word, either starting at
                /// the key or ending at its last byte (depending on the half of the page the key is
                /// in). A view of a short key points into the cell of another table, which can be the
                /// first cell of its buffer, so the word ending at the key's last byte would start
                /// before the buffer. Place the key at the middle of a buffer to make both words readable.
                const size_t size = key.size();
                if (size && size <= 8)
                {
                    char padded[16] = {};
                    memcpy(padded + 8, key.data(), size);
                    return table.find(std::string_view(padded + 8, size));
                }
                return table.find(key);
            }
            else
                return table.find(key);
        };

        size_t merged_groups = 0;
        /// Every cell is consumed exactly once: either popped while still live, or found by a
        /// random access (which nulls it, so a later pop of the same cell is skipped).
        size_t consumed_cells = 0;
        size_t popped_cells = 0;

        /// Merges the states of `other`, a group's cell detached from its table, into `place`, the group's
        /// merged states, and destroys them. It owns `other`, which nothing else can reach: it destroys it
        /// also when an aggregate's merge throws, which leaves it whole.
        const auto merge_detached = [&](AggregateDataPtr place, AggregateDataPtr other)
        {
            /// Always the interpreted merge, even when the accumulation was JIT-compiled: the
            /// compiled and the interpreted code share the state layout by contract (spilling and
            /// distributed aggregation rely on the same interoperability), and only the few
            /// candidate groups pay for it. The batch entry point handles the functions whose merge
            /// may use the thread pool (e.g. `uniqExact`). The merge is not the destructive
            /// `mergeAndDestroyBatch`: a composite aggregate (e.g. the `Tuple` combinator) destroys
            /// its source substates one by one, so a failure in the middle would leave a state that
            /// cannot be destroyed as a whole without destroying the consumed substates a second time.
            try
            {
                for (size_t f = 0; f < params.aggregates_size; ++f)
                {
                    const size_t state_offset = offsets_of_aggregate_states[f];
                    AggregateDataPtr other_state = other + state_offset;
                    aggregate_functions[f]->mergeBatch(0, 1, &place, state_offset, &other_state, *thread_pool, is_cancelled, arena);
                }
            }
            catch (...)
            {
                destroy_place(other);
                throw;
            }
            destroy_place(other);
        };

        /// The exact merged value of the group whose states `place` holds: the value itself on the
        /// `UInt64` path, otherwise its row in `exact_values_column`.
        const auto exact_value = [&](AggregateDataPtr place) -> UInt64
        {
            if (values_are_uint64)
            {
                order_by_function->insertResultInto(place + order_by_offset, *exact_value_scratch, arena);
                const UInt64 value = assert_cast<const ColumnUInt64 &>(*exact_value_scratch).getData().back();
                exact_value_scratch->popBack(1);
                return value;
            }
            order_by_function->insertResultInto(place + order_by_offset, *exact_values_column, arena);
            return exact_values_column->size() - 1;
        };

        /// Ranks a group by its exact merged value in the bounded candidate heap.
        const auto rank_candidate = [&](const Candidate & candidate)
        {
            if (last_rejected && candidate.value <= *last_rejected)
            {
                destroy_place(candidate.place);
            }
            else if (candidates.size() < k)
            {
                candidates.push_back(candidate);
                std::push_heap(candidates.begin(), candidates.end(), candidate_worse);
            }
            /// `candidates.front()` is the worst kept candidate: replace it when the new one ranks
            /// strictly ahead of it. In the summing walk over several tables a group popped later
            /// can still overtake an earlier one once its leftovers from the other tables are merged.
            else if (candidate_worse(candidate, candidates.front()))
            {
                std::pop_heap(candidates.begin(), candidates.end(), candidate_worse);
                destroy_place(candidates.back().place);
                candidates.back() = candidate;
                std::push_heap(candidates.begin(), candidates.end(), candidate_worse);
            }
            else
            {
                /// The group's exact value is final; once rejected it can never enter.
                destroy_place(candidate.place);
            }
        };

        /// Fagin's random access for one group, whose states `place` holds, detached from `source_table`:
        /// merges into them the states of the group that `take_from(table)` detaches from every other table,
        /// so later encounters of the group find nothing, and ranks the exact merged value in the bounded
        /// candidate heap. `take_from` returns null for a table that does not hold the group. A detached
        /// state belongs to the random access, which destroys it exactly once: after its merge, or when a
        /// merge throws.
        const auto resolve_group
            = [&](AggregateDataPtr place, const Table * source_table, const auto & take_from, const TableKey & key, bool null_key)
        {
            UInt64 value = 0;
            try
            {
                for (Table * table : tables)
                {
                    if (table == source_table)
                        continue;
                    if (AggregateDataPtr other = take_from(*table))
                    {
                        ++consumed_cells;
                        merge_detached(place, other);
                    }
                }
                value = exact_value(place);
            }
            catch (...)
            {
                destroy_place(place);
                throw;
            }
            ++merged_groups;
            rank_candidate(Candidate{key, place, value, null_key});
        };

        /// Resolves the group of a popped cell, unless an earlier random access for its group consumed it.
        const auto process_cell = [&](const Entry & entry, Table * entry_table)
        {
            if (*entry.slot == nullptr)
                return;
            ++consumed_cells;
            const auto take_key = [&](Table & table) -> AggregateDataPtr
            {
                auto it = find_in(table, entry.key);
                return it ? std::exchange(it->getMapped(), nullptr) : nullptr;
            };
            resolve_group(std::exchange(*entry.slot, nullptr), entry_table, take_key, entry.key, /*null_key=*/false);
        };

        /// The NULL key of a method that keeps it in a slot of its own is a group outside the cells, so no
        /// list holds it: the tables of bucket 0 keep the slot (see `AggregationDataWithNullKeyTwoLevel`).
        /// It is resolved before the walk, by random access to the slot of every table, and its exact merged
        /// value takes part in the threshold check like the value of any candidate.
        const auto process_null_key = [&]
        {
            if constexpr (Method::one_key_nullable_optimization)
            {
                const auto take_null_key = [](Table & table) -> AggregateDataPtr
                {
                    if (!table.hasNullKeyData())
                        return nullptr;
                    table.hasNullKeyData() = false;
                    return std::exchange(table.getNullKeyData(), nullptr);
                };
                for (Table * table : tables)
                {
                    if (AggregateDataPtr place = take_null_key(*table))
                    {
                        ++consumed_cells;
                        resolve_group(place, table, take_null_key, TableKey{}, /*null_key=*/true);
                        return;
                    }
                }
            }
        };

        /// A safety net for the walks that fail to converge - e.g. the summing bound over the
        /// tied tail values of a stray second table, which keeps the threshold open (the
        /// extremum bounds stop within about k * m pops). Once half
        /// of the cells are popped with the threshold still open, this bucket finishes with a
        /// plain linear sweep - same processing, no heap traffic - and counts towards the verdict
        /// that tells the remaining buckets (which see the same hash-partitioned distribution) to
        /// take the ordinary merge from the start.
        const size_t pop_budget = total_cells / 2;
        bool budget_exhausted = false;

        try
        {
            process_null_key();

            while (!lists.empty())
            {
                /// Pick the list whose head ranks first: that head is the next sorted access,
                /// and (for the non-summing bounds) also the threshold itself.
                size_t best_list = 0;
                for (size_t i = 1; i < lists.size(); ++i)
                    if (head_better(lists[i], lists[best_list]))
                        best_list = i;

                const bool full = candidates.size() == k;
                if (full || last_rejected)
                {
                    /// An unseen group must beat the worst kept candidate or, before the heap
                    /// fills, the last value rejected by `HAVING`. Each list's head bounds the
                    /// partial values still in that list, so for the descending `Subadditive`
                    /// bound its merged value is at most the sum of the heads, and for the exact
                    /// extremum bounds (where the merged value equals one of the partial values)
                    /// - the best head. `Subadditive` with the ascending order is not formed: the
                    /// bound is one-sided (see `MergedValueBound`) and the ascending direction
                    /// would need the half the wrapping `UInt64` accumulators cannot promise.
                    bool can_beat = false;
                    if (values_are_uint64)
                    {
                        UInt64 threshold = 0;
                        for (const List & list : lists)
                            threshold = saturatingAdd(threshold, list.values_uint[list.entries.front().value_index]);
                        can_beat = threshold > (full ? candidates.front().value : *last_rejected);
                    }
                    else
                        can_beat = better_column(
                            *lists[best_list].values_column,
                            lists[best_list].entries.front().value_index,
                            *exact_values_column,
                            candidates.front().value);

                    if (!can_beat)
                        break;
                }

                /// Pop the best head.
                List & list = lists[best_list];
                std::pop_heap(
                    list.entries.begin(), list.entries.begin() + list.heap_size,
                    [&](const Entry & a, const Entry & b) { return entry_better(list, b, a); });
                --list.heap_size;
                const Entry entry = list.entries[list.heap_size];
                Table * entry_table = list.table;
                if (list.heap_size == 0)
                {
                    if (best_list != lists.size() - 1)
                        std::swap(lists[best_list], lists.back());
                    lists.pop_back();
                }

                ++popped_cells;
                if ((popped_cells % cancellation_check_period) == 0 && is_cancelled.load(std::memory_order_seq_cst))
                {
                    destroy_candidates();
                    return AggregatedChunk{};
                }

                process_cell(entry, entry_table);

                if (popped_cells > pop_budget)
                {
                    if (threshold_top_k_verdict)
                        threshold_top_k_verdict->fetch_add(1, std::memory_order_relaxed);
                    budget_exhausted = true;
                    break;
                }
            }

            /// The budget ran out: no more sorted access, just process what remains (the first
            /// `heap_size` entries of every surviving list are exactly the unpopped ones).
            if (budget_exhausted)
            {
                for (List & list : lists)
                {
                    for (size_t j = 0; j < list.heap_size; ++j)
                    {
                        ++popped_cells;
                        if ((popped_cells % cancellation_check_period) == 0 && is_cancelled.load(std::memory_order_seq_cst))
                        {
                            destroy_candidates();
                            return AggregatedChunk{};
                        }
                        process_cell(list.entries[j], list.table);
                    }
                }
            }

            ProfileEvents::increment(ProfileEvents::AggregationThresholdTopKMergedGroups, merged_groups);
            ProfileEvents::increment(ProfileEvents::AggregationThresholdTopKPrunedCells, total_cells - consumed_cells);
            if (merged_group_count)
                *merged_group_count = merged_groups;

            /// Materialize the candidates, exactly like the ordinary conversion would.
            auto & method_object = getDataVariant<Method>(merged_data);
            const size_t keep = candidates.size();
            auto out_cols = prepareOutputBlockColumns(
                params, aggregate_functions, key_types, aggregate_state_types, *pools_for_output, /*final=*/true, keep);
            auto shuffled_key_sizes = method_object.shuffleKeyColumns(out_cols.raw_key_columns, key_sizes);
            const auto & key_sizes_ref = shuffled_key_sizes ? *shuffled_key_sizes : key_sizes;

            PaddedPODArray<AggregateDataPtr> places;
            places.reserve(keep);
            for (const Candidate & candidate : candidates)
            {
                if (candidate.null_key)
                    out_cols.key_columns[0]->insertDefault();
                else
                    method_object.insertKeyIntoColumns(candidate.key, out_cols.raw_key_columns, key_sizes_ref);
                places.push_back(candidate.place);
            }
            /// The states now belong to `insertResultsIntoColumns` (it destroys them after
            /// inserting the results); nothing to roll back from here on.
            candidates.clear();

            Chunk chunk = insertResultsIntoColumns(
                places, std::move(out_cols), arena, /*has_null_key_data=*/false, /*use_compiled_functions=*/false);

            /// The unseen groups were never merged: destroy their states right in the tables.
            if (!all_aggregates_has_trivial_destructor)
            {
                for (Table * table : tables)
                {
                    table->forEachValue(
                        [&](const auto &, auto & mapped)
                        {
                            if (!mapped)
                                return;
                            destroy_place(mapped);
                            mapped = nullptr;
                        });
                }
            }

            for (Table * table : tables)
                table->clearAndShrink();

            return AggregatedChunk{std::move(chunk), bucket};
        }
        catch (...)
        {
            /// The candidates' merged states live outside the hash tables, so the ordinary
            /// destruction of the variants would not find them.
            destroy_candidates();
            throw;
        }
    }
}

}
