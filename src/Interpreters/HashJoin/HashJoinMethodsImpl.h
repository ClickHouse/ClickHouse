#pragma once

#include <Interpreters/HashJoin/AddedColumns.h>
#include <Interpreters/HashJoin/HashJoinMethods.h>
#include <Interpreters/HashJoin/HashJoinResult.h>
#include <Interpreters/HashJoin/JoinRightColumnsImpl.h>
#include <Interpreters/HashJoin/MatchedRowsStats.h>

#include <algorithm>

namespace DB
{
namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

template <JoinKind KIND, JoinStrictness STRICTNESS, typename MapsTemplate>
std::unique_ptr<HashJoinResult> HashJoinMethods<KIND, STRICTNESS, MapsTemplate>::joinBlockImpl(
    const HashJoin & join,
    ScatteredBlock block,
    const NamesAndTypes & columns_to_add,
    const VectorWithMemoryTracking<size_t> & columns_to_add_saved_positions,
    JoinProbe::LeftBlockState & left_block_state,
    bool is_join_get)
{
    constexpr JoinFeatures<KIND, STRICTNESS, MapsTemplate> join_features;

    auto & disjuncts = left_block_state.disjuncts;
    if (disjuncts.empty())
    {
        disjuncts.reserve(join.clauses.size());
        for (const auto & clause : join.clauses)
        {
            VectorWithMemoryTracking<ColumnPtr> prepared;
            /// `DictionaryLookup` needs one disjunct, no mixed condition and one equality key (an ASOF key is the last key column).
            if (!is_join_get && join.clauses.size() == 1 && !join.mixed_condition
                && clause.left_keys.size() == (join_features.is_asof_join ? 2 : 1) && isDictionarySearchMapType(join.keyType()))
            {
                const Columns & left_columns = block.getSourceChunk().getColumns();
                const size_t key_position = clause.left_keys.front();
                prepared.resize(left_columns.size());
                prepared[key_position] = prepareDictionarySearchKey(
                    left_columns[key_position],
                    join.data->tables.front()->shouldUseAmacLookup(join.getParameters().settings.enable_amac_in_hash_join));
            }
            disjuncts.emplace_back(JoinOnKeyColumns(
                block.getSourceChunk(), clause.left_keys, clause.left_condition, HashJoin::isLowCardinalityType(join.keyType()), prepared));
        }
        left_block_state.key_type = join.keyType();
    }
    else if (left_block_state.key_type != join.keyType())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The key type of a hash join changed between the calls of a block");

    /// Only MapsAll keeps every right row of a key, so only there do the recorded words resolve to
    /// exact rows. The residual path is excluded: its words count output rows rather than left rows,
    /// and both metrics come from elsewhere there
    constexpr bool refs_can_carry_stats = join_features.is_maps_all
        && (join_features.inner || join_features.left || join_features.full);
    const bool record_refs_for_stats = refs_can_carry_stats && join.recordsRowRefsForStats();

    /** For LEFT/INNER JOIN, the saved blocks do not contain keys.
      * For FULL/RIGHT JOIN, the saved blocks contain keys;
      *  but they will not be used at this stage of joining (and will be in `NotJoinedHash`), and they need to be skipped.
      * For ASOF, the last column is used as the ASOF column
      */
    AddedColumns added_columns(
        block,
        columns_to_add,
        columns_to_add_saved_positions,
        join,
        join_features.is_asof_join ? disjuncts[0].columns.key_columns.back() : nullptr,
        join.mixed_condition ? &*join.mixed_condition : nullptr,
        is_join_get,
        record_refs_for_stats);

    if (join.matched_rows_stats && join.matched_rows_stats->hasRightFlags())
        added_columns.match_stats = join.matched_rows_stats.get();

    bool has_required_right_keys = (join.required_right_keys.columns() != 0);
    added_columns.need_filter = join_features.need_filter || has_required_right_keys;
    added_columns.max_joined_block_rows = join.max_joined_block_rows;

    if (!added_columns.max_joined_block_rows)
        added_columns.max_joined_block_rows = std::numeric_limits<size_t>::max();

    size_t processed_rows = JoinProbe::probeBlock<KIND, STRICTNESS, MapsTemplate>(
        join.keyType(), join.data->tables, *join.used_flags, added_columns, left_block_state, block.getSelector());
    const auto & offsets = added_columns.offsets_to_replicate;
    if (!left_block_state.avg_left_bytes_per_row && join.max_joined_block_bytes && !offsets.empty() && offsets.back() > offsets.size())
        left_block_state.avg_left_bytes_per_row = HashJoinResult::getAvgBytesPerRow(block.getSourceChunk());
    const size_t avg_left_bytes_per_row = left_block_state.avg_left_bytes_per_row.value_or(0);
    if (processed_rows == block.rows())
        left_block_state = {};

    if (auto * stats = join.matched_rows_stats.get())
    {
        stats->collectProbeBlock(processed_rows, countMatchedLeftRows<KIND, STRICTNESS>(added_columns, processed_rows));

        const bool right_matches_marked_inline = added_columns.mixed_condition != nullptr;
        if (stats->hasRightFlags() && !right_matches_marked_inline)
            markRightMatchedFromRowRefs(*stats, added_columns);
    }

    std::optional<ScatteredBlock> next_scattered_block;
    if (processed_rows < block.rows())
    {
        auto [raw_chunk, raw_selector] = std::move(block).detachData();
        auto split_selector = raw_selector.split(processed_rows);
        block = ScatteredBlock(raw_chunk.clone(), std::move(split_selector.first));
        next_scattered_block = ScatteredBlock(std::move(raw_chunk), std::move(split_selector.second));
    }

    /// The counter only advances where the probe records row refs, so without them its zero counts
    /// nothing and must stay distinguishable from a measured zero.
    const std::optional<size_t> matched_right_rows
        = added_columns.record_row_refs ? std::optional<size_t>(added_columns.lazy_output.hash_table_matches) : std::nullopt;
    const size_t emit_bytes_per_row = added_columns.lazy_output.emit_bytes_per_row;
    const size_t emit_dictionary_bytes = added_columns.lazy_output.emit_dictionary_bytes;
    const size_t emit_dictionary_bytes_per_row = added_columns.lazy_output.emit_dictionary_bytes_per_row;

    auto join_result = std::make_unique<HashJoinResult>(
        std::move(added_columns.lazy_output),
        std::move(added_columns.columns),
        std::move(added_columns.offsets_to_replicate),
        std::move(added_columns.filter),
        std::move(added_columns.matched_rows),
        matched_right_rows,
        std::move(block),
        HashJoinResult::Properties{
            *join.parameters,
            join.required_right_keys,
            join.required_right_keys_sources,
            join.requiredAsofKey(),
            join.is_left_column_of_result,
            join.max_joined_block_rows,
            join.max_joined_block_bytes,
            emit_bytes_per_row,
            emit_dictionary_bytes,
            emit_dictionary_bytes_per_row,
            avg_left_bytes_per_row,
            join_features.need_filter,
            is_join_get,
            join.joined_block_split_single_row,
            join.enable_lazy_columns_replication,
            join.enable_lazy_columns_indexing
        });

    if (next_scattered_block)
        join_result->setNextBlock(std::move(next_scattered_block.value()));
    return join_result;
}

}
