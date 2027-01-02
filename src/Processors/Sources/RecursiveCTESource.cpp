#include <Common/VectorWithMemoryTracking.h>
#include <Common/HashTable/HashMap.h>
#include <Processors/Sources/RecursiveCTESource.h>

#include <Storages/IStorage.h>

#include <Processors/Sinks/SinkToStorage.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/Transforms/MaterializingTransform.h>
#include <Processors/Transforms/SquashingTransform.h>
#include <Processors/Executors/PullingAsyncPipelineExecutor.h>
#include <Processors/Executors/PushingPipelineExecutor.h>

#include <QueryPipeline/Chain.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/QueryExecutionCounters.h>

#include <Analyzer/QueryNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/TableNode.h>

#include <Core/Settings.h>
#include <Core/Defines.h>

#include <Columns/IColumn.h>
#include <Columns/replaceNegativeZeros.h>

#include <Common/Arena.h>
#include <Common/PODArray.h>

#include <limits>
#include <string_view>

namespace DB
{
namespace Setting
{
    extern const SettingsNonZeroUInt64 max_block_size;
    extern const SettingsNonZeroUInt64 max_insert_block_size;
    extern const SettingsUInt64 max_insert_block_size_bytes;
    extern const SettingsUInt64 max_recursive_cte_evaluation_depth;
    extern const SettingsUInt64 min_insert_block_size_rows;
    extern const SettingsUInt64 min_insert_block_size_bytes;
    extern const SettingsBool use_strict_insert_block_limits;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int TOO_DEEP_RECURSION;
    extern const int SIZES_OF_COLUMNS_DOESNT_MATCH;
}

namespace
{

VectorWithMemoryTracking<TableNode *> collectTableNodesWithTemporaryTableName(const std::string & temporary_table_name, IQueryTreeNode * root)
{
    VectorWithMemoryTracking<TableNode *> result;

    VectorWithMemoryTracking<IQueryTreeNode *> nodes_to_process;
    nodes_to_process.push_back(root);

    while (!nodes_to_process.empty())
    {
        auto * subtree_node = nodes_to_process.back();
        nodes_to_process.pop_back();

        auto * table_node = subtree_node->as<TableNode>();
        if (table_node && table_node->getTemporaryTableName() == temporary_table_name)
            result.push_back(table_node);

        for (auto & child : subtree_node->getChildren())
        {
            if (child)
                nodes_to_process.push_back(child.get());
        }
    }

    return result;
}

/// The recursive member is rebuilt and executed once per iteration against refreshed contents of the
/// working table (and of `<cte_name>_settled` with `USING KEY`), but the names of these tables, and
/// so the tree hashes of the subqueries reading them, stay the same. A `PreparedSetsCache` inherited
/// from the caller (a mutation installs one with `enable_sharing_sets_for_mutations`) would therefore
/// hand the set built in the first iteration to every later one. Detach the cache from the contexts of
/// every query in the recursive member, including nested subqueries, so each iteration builds its own sets.
/// Cloned CTE references share query contexts. Give each generator its own contexts so concurrent
/// iterations cannot replace each other's working tables or `GLOBAL IN` and `GLOBAL JOIN` results.
void prepareRecursiveQueryContexts(IQueryTreeNode * root)
{
    auto prepare_context = [](ContextMutablePtr & context)
    {
        context = Context::createCopy(context);
        context->setPreparedSetsCache(nullptr);
    };

    VectorWithMemoryTracking<IQueryTreeNode *> nodes_to_process;
    nodes_to_process.push_back(root);

    while (!nodes_to_process.empty())
    {
        auto * subtree_node = nodes_to_process.back();
        nodes_to_process.pop_back();

        if (auto * query_node = subtree_node->as<QueryNode>())
            prepare_context(query_node->getMutableContext());
        else if (auto * union_node = subtree_node->as<UnionNode>())
            prepare_context(union_node->getMutableContext());

        for (auto & child : subtree_node->getChildren())
        {
            if (child)
                nodes_to_process.push_back(child.get());
        }
    }
}

}

class RecursiveCTEChunkGenerator
{
public:
    RecursiveCTEChunkGenerator(SharedHeader header_, QueryTreeNodePtr recursive_cte_union_node_, String repeated_build_scope_name_)
        : header(std::move(header_))
        , recursive_cte_union_node(std::move(recursive_cte_union_node_))
        , repeated_build_scope_name(std::move(repeated_build_scope_name_))
    {
        auto & recursive_cte_union_node_typed = recursive_cte_union_node->as<UnionNode &>();
        chassert(recursive_cte_union_node_typed.hasRecursiveCTETable());

        auto & recursive_cte_table = recursive_cte_union_node_typed.getRecursiveCTETable();

        const auto & cte_name = recursive_cte_union_node_typed.getCTEName();
        /// Analysis validates the recursive reference before optimization. Optimization can remove
        /// every working-table read; the recursive member still determines when evaluation stops.
        recursive_table_nodes = collectTableNodesWithTemporaryTableName(cte_name, recursive_cte_union_node.get());
        /// With USING KEY, the recursive members may read only the accumulated state `<cte_name>_settled`.
        if (!recursive_cte_table->key_columns.empty())
            settled_table_nodes = collectTableNodesWithTemporaryTableName(cte_name + "_settled", recursive_cte_union_node.get());

        const auto & queries = recursive_cte_union_node_typed.getQueries().getNodes();
        chassert(queries.size() > 1);
        const auto & is_recursive_query = recursive_cte_table->is_recursive_query;
        if (is_recursive_query.size() != queries.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Recursive CTE {} has {} queries, but {} were classified",
                recursive_cte_union_node->formatASTForErrorMessage(), queries.size(), is_recursive_query.size());

        QueryTreeNodes non_recursive_queries;
        QueryTreeNodes recursive_queries;
        for (size_t i = 0; i < queries.size(); ++i)
            (is_recursive_query[i] ? recursive_queries : non_recursive_queries).push_back(queries[i]);

        auto make_term = [&](QueryTreeNodes term_queries) -> QueryTreeNodePtr
        {
            if (term_queries.size() == 1)
                return term_queries.front();
            auto term = std::make_shared<UnionNode>(recursive_cte_union_node_typed.getMutableContext(),
                recursive_cte_union_node_typed.getUnionMode());
            term->getQueries().getNodes() = std::move(term_queries);
            return term;
        };
        non_recursive_query = make_term(std::move(non_recursive_queries));
        recursive_query = make_term(std::move(recursive_queries));

        prepareRecursiveQueryContexts(recursive_query.get());
        recursive_query_context = recursive_query->as<QueryNode>() ? recursive_query->as<QueryNode &>().getMutableContext() :
            recursive_query->as<UnionNode &>().getMutableContext();

        const auto & recursive_query_projection_columns = recursive_query->as<QueryNode>() ? recursive_query->as<QueryNode &>().getProjectionColumns() :
            recursive_query->as<UnionNode &>().computeProjectionColumns();

        if (recursive_cte_table->columns.size() != recursive_query_projection_columns.size())
            throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH,
            "Recursive CTE subquery {}. Expected projection columns to have same size in recursive and non recursive subquery.",
            recursive_cte_union_node->formatASTForErrorMessage());

        working_temporary_table_holder = recursive_cte_table->holder;
        working_temporary_table_storage = recursive_cte_table->storage;

        intermediate_temporary_table_holder = std::make_shared<TemporaryTableHolder>(
            recursive_query_context,
            ColumnsDescription{NamesAndTypesList{recursive_cte_table->columns.begin(), recursive_cte_table->columns.end()}},
            ConstraintsDescription{},
            nullptr /*query*/,
            true /*create_for_global_subquery*/);
        intermediate_temporary_table_storage = intermediate_temporary_table_holder->getTable();

        /// USING KEY: keyed evaluation. The recursion accumulates one row per key, only
        /// changed rows form the next step's working table, and the result is the
        /// accumulated keyed table at convergence (not the concatenation of all steps).
        if (!recursive_cte_table->key_columns.empty())
        {
            keyed = true;
            settled_temporary_table_holder = recursive_cte_table->settled_holder;
            settled_temporary_table_storage = recursive_cte_table->settled_storage;

            const auto & table_columns = recursive_cte_table->columns;
            for (const auto & key_column_name : recursive_cte_table->key_columns)
            {
                for (size_t i = 0; i < table_columns.size(); ++i)
                {
                    if (table_columns[i].name == key_column_name)
                    {
                        key_column_indices.push_back(i);
                        break;
                    }
                }
            }

            if (key_column_indices.size() != recursive_cte_table->key_columns.size())
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Recursive CTE {} USING KEY columns were not resolved to projection columns",
                    recursive_cte_union_node->formatASTForErrorMessage());

            accumulated_columns = header->cloneEmptyColumns();
        }
    }

    Chunk generate()
    {
        if (keyed)
            return generateKeyed();

        Chunk current_chunk;

        while (!finished)
        {
            if (!executor.has_value())
                buildStepExecutor();

            while (current_chunk.getNumRows() == 0 && executor->pull(current_chunk))
            {
            }

            read_rows_during_recursive_step += current_chunk.getNumRows();

            if (current_chunk.getNumRows() > 0)
                break;

            executor.reset();
            /// Assigning the pipeline of the next step appends its resources to those of this step.
            pipeline.reset();

            if (read_rows_during_recursive_step == 0)
            {
                finished = true;
                truncateTemporaryTable(intermediate_temporary_table_storage);
                continue;
            }

            read_rows_during_recursive_step = 0;

            for (auto & recursive_table_node : recursive_table_nodes)
                recursive_table_node->updateStorage(intermediate_temporary_table_storage, recursive_query_context);

            truncateTemporaryTable(working_temporary_table_storage);

            std::swap(intermediate_temporary_table_holder, working_temporary_table_holder);
            std::swap(intermediate_temporary_table_storage, working_temporary_table_storage);
        }

        return current_chunk;
    }

private:
    void buildStepExecutor()
    {
        const auto & recursive_subquery_settings = recursive_query_context->getSettingsRef();

        if (recursive_step > recursive_subquery_settings[Setting::max_recursive_cte_evaluation_depth])
            throw Exception(
                ErrorCodes::TOO_DEEP_RECURSION,
                "Maximum recursive CTE evaluation depth ({}) exceeded, during evaluation of {}. Consider raising "
                "max_recursive_cte_evaluation_depth setting.",
                recursive_subquery_settings[Setting::max_recursive_cte_evaluation_depth].value,
                recursive_cte_union_node->formatASTForErrorMessage());

        const bool is_recursive_member = recursive_step > 0;
        auto & query_to_execute = is_recursive_member ? recursive_query : non_recursive_query;
        ++recursive_step;

        SelectQueryOptions select_query_options(QueryProcessingStage::Complete, /*subquery_depth_=*/1);

        const auto & recursive_table_name = recursive_cte_union_node->as<UnionNode &>().getCTEName();
        recursive_query_context->addOrUpdateExternalTable(recursive_table_name, working_temporary_table_holder);
        if (keyed && settled_temporary_table_holder)
            recursive_query_context->addOrUpdateExternalTable(recursive_table_name + "_settled", settled_temporary_table_holder);

        auto interpreter = std::make_unique<InterpreterSelectQueryAnalyzer>(query_to_execute, recursive_query_context, select_query_options);

        QueryPipelineBuilder pipeline_builder;
        {
            /// Mark the region, so that the joins of the recursive member are counted once instead of
            /// once per iteration. The non-recursive member stays outside: it is built once, and sharing
            /// the scope would make the joins of both members share ordinals and hide one of them.
            std::optional<QueryExecutionCounters::RepeatedPipelineBuildScope> repeated_build_scope;
            if (is_recursive_member)
                repeated_build_scope.emplace(repeated_build_scope_name);

            pipeline_builder = interpreter->buildQueryPipeline();
        }

        pipeline_builder.addSimpleTransform([&](const SharedHeader & in_header)
        {
            return std::make_shared<MaterializingTransform>(in_header);
        });

        auto convert_to_temporary_tables_header_actions_dag = ActionsDAG::makeConvertingActions(
            pipeline_builder.getHeader().getColumnsWithTypeAndName(),
            header->getColumnsWithTypeAndName(),
            ActionsDAG::MatchColumnsMode::Position,
            interpreter->getContext());
        auto convert_to_temporary_tables_header_actions = std::make_shared<ExpressionActions>(std::move(convert_to_temporary_tables_header_actions_dag));
        pipeline_builder.addSimpleTransform([&](const SharedHeader & input_header)
        {
            return std::make_shared<ExpressionTransform>(input_header, convert_to_temporary_tables_header_actions);
        });

        /// Keyed evaluation consumes the step output directly (the working table is rebuilt
        /// from the changed rows after the step), so no intermediate table sink is needed.
        if (!keyed)
        {
            /// Squash small chunks before writing them into the intermediate table. A recursive step
            /// writes one block per produced chunk, and the next step reads the working table block by
            /// block, so without squashing a step that produces many small chunks leaves many tiny
            /// blocks behind and the read of the next step degrades.
            ///
            /// The settings for the thresholds are modeled after the corresponding settings for INSERT.
            bool prefers_large_blocks = intermediate_temporary_table_storage->prefersLargeBlocks();
            size_t squashing_min_block_size_rows = prefers_large_blocks
                ? recursive_subquery_settings[Setting::min_insert_block_size_rows]
                : recursive_subquery_settings[Setting::max_block_size];
            size_t squashing_min_block_size_bytes = prefers_large_blocks
                ? recursive_subquery_settings[Setting::min_insert_block_size_bytes]
                : 0;

            /// `addChain` below resizes to a single-stream anyway, so squash to a single stream here too.
            /// If we wouldn't do that then each of the parallel streams reading the working
            /// table would only squash their own chunks.
            pipeline_builder.resize(1);
            pipeline_builder.addSimpleTransform([&](const SharedHeader & in_header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
            {
                /// Totals and extremes are dropped by the sink below anyways
                if (stream_type != QueryPipelineBuilder::StreamType::Main)
                    return nullptr;

                return std::make_shared<SquashingTransform>(
                    in_header,
                    squashing_min_block_size_rows,
                    squashing_min_block_size_bytes,
                    recursive_subquery_settings[Setting::max_insert_block_size],
                    recursive_subquery_settings[Setting::max_insert_block_size_bytes],
                    recursive_subquery_settings[Setting::use_strict_insert_block_limits]);
            });

            const auto metadata_snapshot = intermediate_temporary_table_storage->getInMemoryMetadataPtr(recursive_query_context, false);
            auto intermediate_temporary_table_storage_sink = intermediate_temporary_table_storage->write(
                {},
                metadata_snapshot,
                recursive_query_context,
                false /*async_insert*/);

            pipeline_builder.addChain(Chain(std::move(intermediate_temporary_table_storage_sink)));
        }

        pipeline = QueryPipelineBuilder::getPipeline(std::move(pipeline_builder));
        pipeline.setProgressCallback(recursive_query_context->getProgressCallback());
        pipeline.setProcessListElement(recursive_query_context->getProcessListElement());

        executor.emplace(pipeline);
    }

    Chunk generateKeyed()
    {
        if (!keyed_evaluated)
        {
            runKeyedEvaluation();
            keyed_evaluated = true;
        }

        if (keyed_result_columns.empty() || keyed_result_offset >= keyed_result_columns[0]->size())
            return {};

        size_t total_rows = keyed_result_columns[0]->size();
        size_t chunk_rows = std::min<size_t>(DEFAULT_BLOCK_SIZE, total_rows - keyed_result_offset);

        Columns chunk_columns;
        chunk_columns.reserve(keyed_result_columns.size());
        for (const auto & result_column : keyed_result_columns)
            chunk_columns.push_back(result_column->cut(keyed_result_offset, chunk_rows));

        keyed_result_offset += chunk_rows;
        return Chunk(std::move(chunk_columns), chunk_rows);
    }

    void runKeyedEvaluation()
    {
        while (true)
        {
            buildStepExecutor();

            /// Collect the rows produced by the step. Several rows may be produced for the same key
            /// within one step; the last produced one is the candidate for that key. Rows identical
            /// to the accumulated row for their key are not stored, only remembered as the last one.
            StepCandidates candidates(header->cloneEmptyColumns());

            Chunk chunk;
            while (executor->pull(chunk))
            {
                if (chunk.getNumRows() > 0)
                    collectStepCandidates(chunk, candidates);
                chunk.clear();
            }

            executor.reset();
            /// Assigning the pipeline of the next step appends its resources to those of this step.
            pipeline.reset();

            /// Apply the candidates to the accumulated state. A key whose last produced row is identical
            /// to the accumulated row does not change the state and is not propagated; the other
            /// candidates replace the accumulated row and form the next step's working table. Comparing
            /// the final candidate per key against the state at the start of the step keeps the frontier
            /// consistent with the accumulated state: a key that transiently changes and returns to its
            /// accumulated value within one step is not propagated, so the recursion converges.
            MutableColumns delta_columns = header->cloneEmptyColumns();
            applyStepCandidates(candidates, delta_columns);

            size_t delta_rows = delta_columns.empty() ? 0 : delta_columns[0]->size();
            if (delta_rows == 0)
                break;

            /// The next step's working table (the frontier) is only the changed rows.
            truncateTemporaryTable(working_temporary_table_storage);
            pushBlockIntoStorage(working_temporary_table_storage, header->cloneWithColumns(std::move(delta_columns)));
            for (auto & recursive_table_node : recursive_table_nodes)
                recursive_table_node->updateStorage(working_temporary_table_storage, recursive_query_context);

            /// Refresh the settled table (one row per key, the current accumulated state),
            /// if any recursive member references it.
            if (!settled_table_nodes.empty())
            {
                truncateTemporaryTable(settled_temporary_table_storage);
                pushBlockIntoStorage(settled_temporary_table_storage, buildAccumulatedBlock());
                for (auto & settled_table_node : settled_table_nodes)
                    settled_table_node->updateStorage(settled_temporary_table_storage, recursive_query_context);
            }
        }

        /// The result of a keyed recursive CTE is the accumulated keyed table at convergence.
        keyed_result_columns = buildAccumulatedBlock().getColumns();
    }

    /// Maps a serialized key, which is owned by an arena, to the index of a row. The hash of the key is
    /// saved in the cell, so a lookup compares the hashes before the keys, and a resize does not hash
    /// the keys again. The memory of the table is accounted by the memory tracker of the query.
    using KeyToRowIndex = HashMapWithSavedHash<std::string_view, size_t>;

    /// Rows produced by one recursive step that differ from the accumulated row for their key,
    /// with the index of the last produced row per key.
    struct StepCandidates
    {
        /// The last produced row for the key is identical to the accumulated row, so it is not stored.
        static constexpr size_t UNCHANGED = std::numeric_limits<size_t>::max();

        explicit StepCandidates(MutableColumns columns_) : columns(std::move(columns_)) {}

        MutableColumns columns;
        /// Serialized key columns of the rows produced by the step, owned by `keys_arena`.
        Arena keys_arena;
        VectorWithMemoryTracking<std::string_view> row_keys;
        KeyToRowIndex last_row_for_key;
        /// The number of rows in `columns` superseded by a later row with the same key.
        size_t superseded_rows = 0;
    };

    /// Serializes the key columns of the row into a contiguous chunk of the arena. Lookups use the
    /// serialized key itself rather than its hash, so distinct keys are never merged.
    /// Keys are compared by their binary representation, like in `GROUP BY` and `DISTINCT`, after negative zeros are replaced
    /// in `collectStepCandidates`: NaNs with different payloads are distinct keys.
    std::string_view serializeKey(const Columns & columns, size_t row, Arena & arena) const
    {
        const char * begin = nullptr;
        size_t size = 0;
        for (auto key_column_index : key_column_indices)
            size += columns[key_column_index]->serializeValueIntoArena(row, arena, begin, /*settings*/ nullptr).size();
        return {begin, size};
    }

    void collectStepCandidates(const Chunk & chunk, StepCandidates & candidates)
    {
        Columns chunk_columns = chunk.getColumns();
        for (auto key_column_index : key_column_indices)
            chunk_columns[key_column_index] = replaceNegativeZeros(chunk_columns[key_column_index]);
        size_t rows = chunk.getNumRows();
        size_t columns_size = candidates.columns.size();

        for (size_t row = 0; row < rows; ++row)
        {
            /// Retain one serialized key per distinct key of the step: when the key was already produced
            /// during this step, the key holder releases the just serialized copy and the stored one is reused.
            SerializedKeyHolder key_holder{serializeKey(chunk_columns, row, candidates.keys_arena), candidates.keys_arena};

            /// Both hash tables use the same hash function, so the hash is calculated once per produced row.
            size_t key_hash = candidates.last_row_for_key.hash(key_holder.key);

            KeyToRowIndex::LookupResult last_row_it = nullptr;
            bool inserted = false;
            candidates.last_row_for_key.emplace(key_holder, last_row_it, inserted, key_hash);
            std::string_view key = last_row_it->getKey();

            /// The hash table does not initialize the mapped value of a new cell. Otherwise the previously stored
            /// candidate for the key is superseded by this row, whether or not this row is stored.
            if (inserted)
                last_row_it->getMapped() = StepCandidates::UNCHANGED;
            else if (last_row_it->getMapped() != StepCandidates::UNCHANGED)
                ++candidates.superseded_rows;

            /// A row identical to the accumulated one does not change the state and is not propagated
            /// to the next step's working table. This is what terminates cycles and refutes re-derived
            /// rows without an explicit cycle guard. The accumulated state is not modified during the
            /// step, so the comparison stays valid until the candidates are applied.
            if (const auto * accumulated_it = accumulated_index.find(key, key_hash))
            {
                bool row_changed = false;
                for (size_t i = 0; i < columns_size; ++i)
                {
                    if (accumulated_columns[i]->compareAt(accumulated_it->getMapped(), row, *chunk_columns[i], /*nan_direction_hint*/ 1) != 0)
                    {
                        row_changed = true;
                        break;
                    }
                }

                if (!row_changed)
                {
                    last_row_it->getMapped() = StepCandidates::UNCHANGED;
                    continue;
                }
            }

            size_t new_row_index = candidates.columns[0]->size();
            for (size_t i = 0; i < columns_size; ++i)
                candidates.columns[i]->insertFrom(*chunk_columns[i], row);
            candidates.row_keys.push_back(key);
            last_row_it->getMapped() = new_row_index;
        }

        compactStepCandidatesIfNeeded(candidates);
    }

    /// Reclaims the rows superseded within the step, so that the storage of the candidates is bounded
    /// by the number of distinct keys rather than by the number of produced rows. Compacting only when
    /// at least half of the rows are superseded keeps the amortized cost linear in the produced rows.
    void compactStepCandidatesIfNeeded(StepCandidates & candidates) const
    {
        size_t rows = candidates.row_keys.size();
        if (candidates.superseded_rows == 0 || candidates.superseded_rows * 2 < rows)
            return;

        size_t columns_size = candidates.columns.size();
        MutableColumns compacted_columns = header->cloneEmptyColumns();
        VectorWithMemoryTracking<std::string_view> compacted_row_keys;
        compacted_row_keys.reserve(rows - candidates.superseded_rows);

        for (size_t row = 0; row < rows; ++row)
        {
            std::string_view key = candidates.row_keys[row];
            auto * last_row_it = candidates.last_row_for_key.find(key);
            if (!last_row_it)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The key of a stored candidate row of a recursive CTE with USING KEY is not indexed");

            auto & last_row = last_row_it->getMapped();
            if (last_row != row)
                continue;

            last_row = compacted_row_keys.size();
            for (size_t i = 0; i < columns_size; ++i)
                compacted_columns[i]->insertFrom(*candidates.columns[i], row);
            compacted_row_keys.push_back(key);
        }

        candidates.columns = std::move(compacted_columns);
        candidates.row_keys = std::move(compacted_row_keys);
        candidates.superseded_rows = 0;
    }

    void applyStepCandidates(const StepCandidates & candidates, MutableColumns & delta_columns)
    {
        size_t rows = candidates.row_keys.size();
        size_t columns_size = accumulated_columns.size();

        for (size_t row = 0; row < rows; ++row)
        {
            std::string_view key = candidates.row_keys[row];

            /// Superseded by a later row with the same key within this step, possibly by a row identical
            /// to the accumulated one.
            if (candidates.last_row_for_key.at(key) != row)
                continue;

            size_t new_row_index = accumulated_columns[0]->size();

            /// The stored candidates differ from the accumulated row for their key, so the row replaces it.
            /// The serialized key of a new key is copied from the step arena into `accumulated_keys_arena`
            /// by the key holder.
            ArenaKeyHolder key_holder(key, accumulated_keys_arena);
            KeyToRowIndex::LookupResult accumulated_it = nullptr;
            bool inserted = false;
            accumulated_index.emplace(key_holder, accumulated_it, inserted);

            if (!inserted)
            {
                size_t existing_row = accumulated_it->getMapped();
                if (accumulated_live[existing_row])
                {
                    accumulated_live[existing_row] = static_cast<UInt8>(0);
                    ++accumulated_dead;
                }
            }

            accumulated_it->getMapped() = new_row_index;
            std::string_view stored_key = accumulated_it->getKey();

            for (size_t i = 0; i < columns_size; ++i)
            {
                accumulated_columns[i]->insertFrom(*candidates.columns[i], row);
                delta_columns[i]->insertFrom(*candidates.columns[i], row);
            }
            accumulated_row_keys.push_back(stored_key);
            accumulated_live.push_back(static_cast<UInt8>(1));
        }

        compactAccumulatedIfNeeded();
    }

    /// Reclaims the dead accumulated rows as soon as they are at least half of the rows, however few rows
    /// are accumulated: a single key updated on every step must not retain every previous payload. Every
    /// compaction halves the rows at least, so the amortized cost stays linear in the appended rows.
    void compactAccumulatedIfNeeded()
    {
        size_t accumulated_size = accumulated_live.size();
        if (accumulated_dead == 0 || accumulated_dead * 2 < accumulated_size)
            return;

        MutableColumns compacted_columns = header->cloneEmptyColumns();
        VectorWithMemoryTracking<std::string_view> compacted_row_keys;
        compacted_row_keys.reserve(accumulated_size - accumulated_dead);

        accumulated_index.clear();

        for (size_t row = 0; row < accumulated_size; ++row)
        {
            if (!accumulated_live[row])
                continue;

            size_t new_row_index = compacted_columns[0]->size();
            for (size_t i = 0; i < compacted_columns.size(); ++i)
                compacted_columns[i]->insertFrom(*accumulated_columns[i], row);
            compacted_row_keys.push_back(accumulated_row_keys[row]);
            accumulated_index[accumulated_row_keys[row]] = new_row_index;
        }

        accumulated_columns = std::move(compacted_columns);
        accumulated_row_keys = std::move(compacted_row_keys);
        accumulated_live.assign(accumulated_row_keys.size(), static_cast<UInt8>(1));
        accumulated_dead = 0;
    }

    Block buildAccumulatedBlock()
    {
        /// Deep-copies the live accumulated rows: the returned block must not share column
        /// data with accumulated_columns, which continue to be mutated by later steps.
        Columns result_columns;
        result_columns.reserve(accumulated_columns.size());
        ssize_t result_size_hint = static_cast<ssize_t>(accumulated_live.size() - accumulated_dead);
        /// `filter` may share sub-columns (e.g. a `LowCardinality` dictionary); `IColumn::mutate` copies them.
        for (const auto & accumulated_column : accumulated_columns)
            result_columns.push_back(IColumn::mutate(accumulated_column->filter(accumulated_live, result_size_hint)));
        return header->cloneWithColumns(result_columns);
    }

    void pushBlockIntoStorage(StoragePtr & storage, Block block)
    {
        if (!block.rows())
            return;

        const auto metadata_snapshot = storage->getInMemoryMetadataPtr(recursive_query_context, false);
        auto sink = storage->write(
            {},
            metadata_snapshot,
            recursive_query_context,
            false /*async_insert*/);

        QueryPipeline push_pipeline(std::move(sink));
        PushingPipelineExecutor push_executor(push_pipeline);
        push_executor.start();
        push_executor.push(Chunk(block.getColumns(), block.rows()));
        push_executor.finish();
    }

    void truncateTemporaryTable(StoragePtr & temporary_table)
    {
        /// TODO: Support proper locking
        TableExclusiveLockHolder table_exclusive_lock;
        const auto metadata_snapshot = temporary_table->getInMemoryMetadataPtr(recursive_query_context, false);
        temporary_table->truncate({},
            metadata_snapshot,
            recursive_query_context,
            table_exclusive_lock);
    }

    SharedHeader header;
    QueryTreeNodePtr recursive_cte_union_node;
    VectorWithMemoryTracking<TableNode *> recursive_table_nodes;

    QueryTreeNodePtr non_recursive_query;
    QueryTreeNodePtr recursive_query;
    String repeated_build_scope_name;

    ContextMutablePtr recursive_query_context;

    TemporaryTableHolderPtr working_temporary_table_holder;
    StoragePtr working_temporary_table_storage;

    TemporaryTableHolderPtr intermediate_temporary_table_holder;
    StoragePtr intermediate_temporary_table_storage;

    QueryPipeline pipeline;
    std::optional<PullingAsyncPipelineExecutor> executor;

    size_t recursive_step = 0;
    size_t read_rows_during_recursive_step = 0;
    bool finished = false;

    /// USING KEY (keyed recursive CTE) state.
    bool keyed = false;
    VectorWithMemoryTracking<size_t> key_column_indices;
    VectorWithMemoryTracking<TableNode *> settled_table_nodes;
    TemporaryTableHolderPtr settled_temporary_table_holder;
    StoragePtr settled_temporary_table_storage;

    /// Accumulated keyed state: one live row per key. Updated rows are appended and the
    /// previous row is marked dead; compaction reclaims dead rows when they dominate.
    /// The serialized key of every distinct key is stored once in `accumulated_keys_arena`.
    MutableColumns accumulated_columns;
    Arena accumulated_keys_arena;
    VectorWithMemoryTracking<std::string_view> accumulated_row_keys;
    IColumn::Filter accumulated_live;
    size_t accumulated_dead = 0;
    KeyToRowIndex accumulated_index;

    bool keyed_evaluated = false;
    Columns keyed_result_columns;
    size_t keyed_result_offset = 0;
};

RecursiveCTESource::RecursiveCTESource(
    SharedHeader header, QueryTreeNodePtr recursive_cte_union_node_, String repeated_build_scope_name_)
    : ISource(header)
    , generator(std::make_unique<RecursiveCTEChunkGenerator>(
          std::move(header), std::move(recursive_cte_union_node_), std::move(repeated_build_scope_name_)))
{}

RecursiveCTESource::~RecursiveCTESource() = default;

Chunk RecursiveCTESource::generate()
{
    return generator->generate();
}

}
