#include <Interpreters/Cache/PartAggregationCachePopulator.h>

#include <Columns/FilterDescription.h>
#include <Interpreters/Aggregator.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSequentialSource.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/StorageSnapshot.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>

#include <Common/Arena.h>

#include <ranges>
#include <Common/SipHash.h>
#include <Common/logger_useful.h>


namespace DB
{

PartAggregationCache::Key makePartAggregationCacheKey(
    const IASTHash & query_hash,
    const String & table_id,
    const RangesInDataPart & part)
{
    SipHash hash;
    hash.update(query_hash.low64);
    hash.update(query_hash.high64);

    /// The range count is a boundary: without it `{[0, 2), [3, 4)}` and `{[0, 2), [3, 4), ...}`
    /// prefixes could feed the same byte stream.
    hash.update(part.ranges.size());
    for (const auto & range : part.ranges)
    {
        hash.update(range.begin);
        hash.update(range.end);
    }

    /// The part name alone does not identify the part contents within one table: e.g.
    /// `SYSTEM RESTORE REPLICA` resets the block number counters in ZooKeeper, so a part with an
    /// already seen name but different data can appear while the table `UUID` stays the same.
    /// The total checksum of the part files changes whenever the data does, so stale states
    /// from a previous part with the same name are never reused.
    const auto total_checksum = part.data_part->checksums.getTotalChecksumUInt128();
    hash.update(total_checksum.low64);
    hash.update(total_checksum.high64);

    return PartAggregationCache::Key{getSipHash128AsPair(hash), table_id, part.data_part->name};
}

Names collectPartAggregationCacheColumnsToRead(
    const Aggregator::Params & params,
    const VectorWithMemoryTracking<IntermediateStepAction> & intermediate_actions)
{
    /// What the aggregator consumes.
    NameSet required;
    for (const auto & key : params.keys)
        required.insert(key);
    for (const auto & agg : params.aggregates)
        for (const auto & arg : agg.argument_names)
            required.insert(arg);

    /// Walk the actions top-down, from the aggregation towards the read step. Each action produces
    /// exactly the columns of its sample block (an `ExpressionStep` emits only its DAG outputs, a
    /// `FilterStep` those plus the filter column), so whatever is required above it and produced by
    /// it is replaced with the action's own inputs. A filter must always be evaluated, so its inputs
    /// are required even when nothing above depends on its outputs.
    for (const auto & action : intermediate_actions | std::views::reverse)
    {
        for (const auto & produced : action.actions->getSampleBlock())
            required.erase(produced.name);
        for (const auto & input : action.actions->getRequiredColumnsWithTypes())
            required.insert(input.name);
    }

    Names columns_to_read(required.begin(), required.end());
    std::sort(columns_to_read.begin(), columns_to_read.end());
    return columns_to_read;
}

void populatePartAggregationCache(
    const PartAggregationCachePtr & cache,
    const IASTHash & query_hash,
    const String & table_id,
    const RangesInDataParts & parts,
    const Aggregator::Params & params,
    const Block & aggregator_header,
    const MergeTreeData & storage,
    const StorageSnapshotPtr & storage_snapshot,
    const ContextPtr & context,
    const VectorWithMemoryTracking<IntermediateStepAction> & intermediate_actions)
{
    auto log = getLogger("PartAggregationCachePopulator");

    /// The storage columns the keys, the aggregate arguments and the intermediate actions are
    /// computed from; the optimizer verified they are readable from every part.
    Names columns_to_read = collectPartAggregationCacheColumnsToRead(params, intermediate_actions);

    /// On a cold cache this path reads and aggregates every uncached part before the normal query
    /// pipeline exists. Attach the query's process-list element so the per-part reads honour the
    /// same cancellation (`KILL QUERY`) and time limits (`max_execution_time`) as the query they
    /// serve; otherwise warmup would keep doing the expensive work for an already-cancelled query.
    auto process_list_element = context->getProcessListElement();

    /// The warmup reads raw rows from storage on behalf of the query, so it must be charged to the
    /// same quota as the normal `SELECT` pipeline (`InterpreterSelectQueryAnalyzer` does
    /// `pipeline.setQuota(context->getQuota())`). Without this, a user could consume an arbitrary
    /// amount of `READ_ROWS`/`READ_BYTES` in the populator's own pipelines and still get the answer,
    /// bypassing a tight read quota. `ReadProgressCallback` (installed by `PullingPipelineExecutor`
    /// from the pipeline) charges the quota per read progress and needs the normalized query hash to
    /// attribute the usage, so pass both.
    auto quota = context->getQuota();
    auto normalized_query_hash = context->getNormalizedQueryHash();

    for (const auto & part : parts)
    {
        /// Stop populating promptly if the query was cancelled or timed out, instead of warming the
        /// cache for the remaining parts.
        if (process_list_element && (process_list_element->isKilled() || !process_list_element->checkTimeLimitSoft()))
            break;

        auto key = makePartAggregationCacheKey(query_hash, table_id, part);

        if (cache->get(key))
            continue;

        try
        {
            auto alter_conversions = std::make_shared<AlterConversions>();

            auto pipe = createMergeTreeSequentialSource(
                MergeTreeSequentialSourceType::Merge,
                storage,
                storage_snapshot,
                part,
                alter_conversions,
                /* merged_part_offsets = */ nullptr,
                columns_to_read,
                /// Read only the marks `ReadFromMergeTree` selected for this part (primary key and
                /// skip-index analysis), not the whole part. Passing `std::nullopt` here would scan
                /// and aggregate every row of each selected part on a cold cache, causing severe
                /// first-run regressions for selective `GROUP BY` queries. It is also more robust:
                /// the residual `WHERE`/`PREWHERE` filter is applied below, so reading exactly the
                /// selected ranges reproduces what the normal pipeline aggregates.
                /* mark_ranges = */ part.ranges,
                /* filtered_rows_count = */ nullptr,
                /* apply_deleted_mask = */ true,
                /* read_with_direct_io = */ false,
                /* allow_remote_fs_prefetch = */ false,
                /// This is a foreground read on behalf of the query, not a background merge:
                /// pass the query context so the source reads with the query's own
                /// `ReadSettings` (read priority, per-query bandwidth throttlers,
                /// filesystem-cache policy, read method) instead of merge/mutation I/O
                /// controls (forced `pread`, merges throttler, cache bypass).
                /* read_context = */ context);

            QueryPipeline pipeline(std::move(pipe));
            pipeline.setProcessListElement(process_list_element);
            pipeline.setQuota(quota);
            pipeline.setNormalizedQueryHash(normalized_query_hash);
            PullingPipelineExecutor executor(pipeline);

            auto params_copy = params;
            params_copy.only_merge = false;
            /// The cache key (`makePartAggregationCacheKey`) covers the keys, the aggregates and the
            /// filter, but deliberately not the query's `LIMIT`, so a cached per-part state must hold
            /// every group of the part. `Params::top_k` (the `GROUP BY ... ORDER BY <keys> LIMIT n`
            /// Top-K, see `enable_group_by_top_k_optimization`) prunes the aggregation to the best `n`
            /// groups per stream; inheriting it here would persist a truncated state that a later
            /// query with a wider `LIMIT` (or none) would reuse. Today it cannot be set at this point:
            /// the planner pushes the Top-K only into a non-final aggregation, which this optimization
            /// rejects, and the plan-level pass (`tryOptimizeGroupByTopK`) runs after it. Clear it
            /// anyway so the cached state does not depend on the order of the optimization passes.
            /// `top_k` only affects the insertion path of `Aggregator::executeOnBlock`, never merging,
            /// so the query itself keeps its Top-K on the merge of the complete cached states.
            params_copy.top_k.reset();

            Aggregator aggregator(aggregator_header, params_copy);
            auto data_variants = std::make_shared<AggregatedDataVariants>();
            ColumnRawPtrs key_columns(params.keys_size);
            Aggregator::AggregateColumns aggregate_columns(params.aggregates_size);
            bool no_more_keys = false;

            Block block;
            while (executor.pull(block))
            {
                /// Track the row count separately from the block: once the last real column is
                /// removed (e.g. the filter column of `SELECT count() FROM t WHERE f`), `Block::rows`
                /// reports 0 for a block that still represents rows, and skipping it would cache an
                /// empty state for a non-empty part. The optimizer guarantees that the read itself
                /// returns at least one column, so the initial count is the real one.
                size_t num_rows = block.rows();
                if (num_rows == 0)
                    continue;

                /// Apply intermediate steps (expressions and filters) to transform
                /// the block from ReadFromMergeTree format to AggregatingStep input format.
                for (const auto & action : intermediate_actions)
                {
                    action.actions->execute(block, num_rows);

                    if (!action.filter_column_name.empty())
                    {
                        const auto & filter_col = block.getByName(action.filter_column_name).column;
                        FilterDescription filter_desc(*filter_col);

                        num_rows = filter_desc.countBytesInFilter();
                        if (num_rows == 0)
                            break;

                        Block filtered_block;
                        for (const auto & col : block)
                            filtered_block.insert({filter_desc.filter(*col.column, num_rows), col.type, col.name});

                        block = std::move(filtered_block);

                        /// Only erase the filter column if the original FilterStep was configured
                        /// to remove it. Otherwise downstream steps may still need it (e.g.
                        /// `SELECT f, sum(v) FROM t WHERE f GROUP BY f`).
                        if (action.remove_filter_column && block.has(action.filter_column_name))
                            block.erase(action.filter_column_name);
                    }
                }

                if (num_rows == 0)
                    continue;

                /// `Aggregator` resolves the key and aggregate-argument column positions from
                /// `aggregator_header` once at construction, and `executeOnBlock` then consumes the
                /// passed columns positionally (`columns.at(keys_positions[i])`). The block produced
                /// here is not guaranteed to be in `aggregator_header` order: `columns_to_read` is
                /// sorted, and an intermediate `ExpressionStep` emits columns in its own output order.
                /// Project the block onto `aggregator_header` by name so the positions line up;
                /// otherwise a key and an aggregate argument could be swapped, silently storing wrong
                /// states in the global cache (or throwing on a type mismatch).
                Columns aggregator_columns;
                aggregator_columns.reserve(aggregator_header.columns());
                for (const auto & header_column : aggregator_header)
                    aggregator_columns.push_back(block.getByName(header_column.name).column);

                aggregator.executeOnBlock(
                    std::move(aggregator_columns), 0, num_rows,
                    data_variants, key_columns, aggregate_columns, no_more_keys,
                    /*adaptive=*/ nullptr);
            }

            /// `PullingPipelineExecutor::pull` returns `false` on normal end-of-stream, but also on
            /// cancellation without throwing: `KILL QUERY`, or `max_execution_time` reached (including
            /// the soft `timeout_overflow_mode = 'break'` mode, where the query legitimately returns
            /// partial results). In those cases the loop above stopped early, so `data_variants` holds
            /// only the states aggregated before the stop. Caching that truncated per-part state would
            /// let later queries reuse a wrong, partial aggregate. Detect cancellation after the loop
            /// and fail closed: stop populating and do not cache this part. The main pipeline reads any
            /// uncached part normally, or surfaces its own cancellation.
            /// `QueryStatus::checkTimeLimitSoft` reports both a `KILL QUERY` and an exhausted
            /// `max_execution_time`, which is how `StorageMemory` detects the same situation while
            /// mutating a `Memory` table.
            if (process_list_element && !process_list_element->checkTimeLimitSoft())
            {
                LOG_DEBUG(log, "Cache population for part {} was cancelled; not caching it", part.data_part->name);
                break;
            }

            /// `executeOnBlock` flushes part of `data_variants` to temporary files once the part's
            /// aggregation exceeds `max_bytes_before_external_group_by`. Unlike `AggregatingTransform`,
            /// this populator does not merge that spilled data back, so `convertToChunks` below would
            /// only return the in-memory remainder. Caching that would store partial aggregates for
            /// the part. Skip the part entirely in that case (fail-closed); the main pipeline will
            /// aggregate it normally.
            if (aggregator.hasTemporaryData())
            {
                LOG_DEBUG(log, "Part {} spilled to temporary files during cache population; not caching it",
                    part.data_part->name);
                continue;
            }

            auto chunks = aggregator.convertToChunks(*data_variants, /* final = */ false);

            auto intermediate_header = Aggregator::Params::getHeader(
                aggregator_header, params.only_merge, params.keys, params.aggregates, /* final = */ false);

            /// Always cache an entry — even when `chunks` is empty — so that parts that produce
            /// zero rows after filtering still register as cache hits on subsequent queries.
            /// Otherwise selective predicates over many historical parts would always re-scan.
            Block result_block;

            /// Memory retained by the cached states that `block.allocatedBytes()` does not see.
            /// `convertToChunks(final = false)` attaches `data_variants.aggregates_pools` to the
            /// `ColumnAggregateFunction` columns as foreign arenas, and
            /// `ColumnAggregateFunction::allocatedBytes` counts only the pointer array, not those
            /// arenas. The arenas hold the variable-size state data, so charge them to the cache
            /// budget explicitly. States owning memory outside the arenas are rejected by the
            /// optimizer (`optimizeUsePartAggregationCache`), since the budget cannot see it.
            /// Only meaningful when there are chunks: an empty result block keeps no arenas alive.
            size_t state_arena_bytes = 0;

            if (chunks.empty())
            {
                result_block = intermediate_header.cloneEmpty();
            }
            else
            {
                result_block = intermediate_header.cloneWithColumns(chunks.front().chunk.detachColumns());
                for (auto it = std::next(chunks.begin()); it != chunks.end(); ++it)
                {
                    auto cols = it->chunk.detachColumns();
                    for (size_t i = 0; i < result_block.columns(); ++i)
                    {
                        auto mut_col = IColumn::mutate(std::move(result_block.getByPosition(i).column));
                        mut_col->insertRangeFrom(*cols[i], 0, cols[i]->size());
                        result_block.getByPosition(i).column = std::move(mut_col);
                    }
                }

                for (const auto & pool : data_variants->aggregates_pools)
                    state_arena_bytes += pool->allocatedBytes();
            }

            size_t cached_rows = result_block.rows();
            cache->set(key, std::move(result_block), state_arena_bytes);

            LOG_DEBUG(log, "Cached aggregation state for part {} ({} rows)",
                part.data_part->name, cached_rows);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to populate cache for part " + part.data_part->name);
        }
    }
}

}
