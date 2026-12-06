#pragma once

#include <Columns/ColumnNullable.h>
#include <Columns/ColumnReplicated.h>
#include <Core/Defines.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/gatherJoinOutputColumns.h>
#include <Interpreters/RowDataStore.h>
#include <Interpreters/TableJoin.h>

#include <span>

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;

class MatchedRowsStats;

struct JoinOnKeyColumns
{
    Names key_names;

    Columns materialized_keys_holder;
    ColumnRawPtrs key_columns;

    ConstNullMapPtr null_map;
    ColumnPtr null_map_holder;

    /// Only rows where mask == true can be joined
    JoinCommon::JoinMask join_mask_column;

    JoinOnKeyColumns(
        const ScatteredBlock & block, const Names & key_names_, const String & cond_column_name, bool keep_lowcardinality = false);

    /// A row with a NULL key and a row filtered out by the ON-section mask have the same
    /// effect - the row matches nothing - so the probe loop needs a single skip byte per
    /// row instead of two checks. Returns the skip bytes (indexed by source-block row,
    /// 1 = skip). Without an ON-section condition it returns the null map itself, with no
    /// copy, or nullptr when the keys are not nullable either: then no row is skipped.
    /// With a condition it fills `buffer` with the merged null-and-mask bytes of every
    /// row of the block.
    const UInt8 * buildRowSkipData(IColumn::Filter & buffer) const;
};

/// `JoinOnKeyColumns::buildRowSkipData` for the given NULL key map and ON-section mask.
const UInt8 * buildRowSkipData(ConstNullMapPtr null_map, const JoinCommon::JoinMask & mask, IColumn::Filter & buffer);

struct LazyOutput
{
    /// Entries share the encoding of the join hash map cell values (see RowRefs.h):
    ///   0 - default row; bit 63 set - inline encoded RowRef; otherwise - a RowRefList
    ///   list word (pointer to a Batch node in the low 48 bits + row count).
    /// ASOF matches are inline encoded RowRef words too (the leaf of the sorted lookup vector).
    PaddedPODArray<UInt64> row_refs;
    size_t row_count = 0;   /// Total number of rows in all refs and ref lists
    size_t hash_table_matches = 0; /// Total number of hash table matches

    /// Resolves RowRef::block_no at emit time; points into the join's StoredColumnsIndex,
    /// which is immutable once the build phase is finished. Kept beside the per-column emit table
    /// below for the two consumers that need a whole block rather than one resolved column:
    /// `byteSizeAt` accounting and `buildJoinGetOutput`'s nullable dispatch.
    const StoredBlock * const * stored_columns = nullptr;

    /// Per output column, the source descriptor the emit reads. Resolved once per probe block,
    /// as it is a property of the join rather than of an output chunk. Empty for joinGet.
    std::vector<GatherColumn> emit_gather;

    NamesAndTypes type_name;

    bool join_data_sorted = false;
    bool output_by_row_list = false;

    ColumnAccessIndexes output_access_indexes;
    std::optional<size_t> row_store_row_length;
    bool has_columns = false;
    size_t emit_bytes_per_row = 0;
    size_t emit_dictionary_bytes = 0;
    size_t emit_dictionary_bytes_per_row = 0;

    [[nodiscard]] const PaddedPODArray<UInt64> & getRowRefs() const { return row_refs; }
    [[nodiscard]] size_t getRowCount() const { return row_count; }

    void reserve(size_t size) { row_refs.reserve(size); }

    /// `ref_word` is either an inline single ref or a RowRefList list word (pointer + count).
    /// Out of line: inlined into the probe loops it makes them slower even where it does not run.
    NO_INLINE void addRef(UInt64 ref_word);

    void addDefault()
    {
        row_refs.emplace_back(0);
        ++row_count;
    }

    [[nodiscard]] size_t buildOutput(
        size_t size_to_reserve,
        const Block & left_block,
        const IColumn::Offsets & left_offsets,
        MutableColumns & columns,
        const UInt64 * row_refs_begin,
        const UInt64 * row_refs_end,
        size_t rows_offset,
        size_t rows_limit,
        size_t bytes_limit) const;

    void buildJoinGetOutput(size_t size_to_reserve, MutableColumns & columns, const UInt64 * row_refs_begin, const UInt64 * row_refs_end) const;

    [[nodiscard]] size_t buildOutputFromBlocksLimitAndOffset(
        MutableColumns & columns, const UInt64 * row_refs_begin, const UInt64 * row_refs_end,
        const PaddedPODArray<UInt64> & left_sizes, const IColumn::Offsets & left_offsets,
        size_t rows_offset, size_t rows_limit, size_t bytes_limit) const;
};

/// What one emit's output columns read: the access index of each saved-block column in `positions`
/// and its gather source, resolved once per probe. Only the requested positions are built, so
/// `StorageJoin` queries selecting different right-column subsets each get their own columns built
/// rather than reusing another query's table.
struct EmitPlan
{
    ColumnAccessIndexes access_indexes;
    /// Parallel to `access_indexes`; empty for every column when not resolved.
    std::vector<GatherColumn> gather;
    std::optional<size_t> row_store_row_length;
    bool has_columns = false;
    /// Average bytes the output columns take per stored right row, a `LowCardinality` counting its indexes; 0 when not
    /// resolved. Their dictionary values take at most `emit_dictionary_bytes` per chunk, or `emit_dictionary_bytes_per_row`.
    size_t emit_bytes_per_row = 0;
    size_t emit_dictionary_bytes = 0;
    size_t emit_dictionary_bytes_per_row = 0;
};

/// `type_name` is parallel to `positions`. `with_gather` is false for joinGet, whose output type may
/// wrap the stored one in `Nullable` and which emits row by row through `buildJoinGetOutput`.
EmitPlan
planJoinEmit(const HashJoin::RightTableData & data, std::span<const size_t> positions, const NamesAndTypes & type_name, bool with_gather);

/// Records the probe's matches as encoded ref words. Every strictness records rather than emits:
/// the output columns are built later, by the emit kernels, from the words this collects.
class AddedColumns
{
public:

    AddedColumns(
        const ScatteredBlock & left_block_,
        const Block & block_with_columns_to_add,
        const Block & saved_block_sample,
        const HashJoin & join,
        const IColumn * left_asof_key_,
        ExpressionActionsPtr additional_filter_expression_,
        const std::vector<std::pair<size_t, size_t>> & additional_filter_required_rhs_pos_,
        bool is_join_get_,
        bool record_refs_for_stats)
        : left_block(left_block_.getSourceBlock())
        , additional_filter_expression(additional_filter_expression_)
        , additional_filter_required_rhs_pos(additional_filter_required_rhs_pos_)
        , rows_to_add(left_block_.rows())
        , enable_prefetch(join.enableSoftwarePrefetch())
        , filter_evaluates_each_row_alone(join.filterEvaluatesEachRowAlone())
        , is_join_get(is_join_get_)
    {
        size_t num_columns_to_add = block_with_columns_to_add.columns();
        if (left_asof_key_)
            ++num_columns_to_add;

        record_row_refs = num_columns_to_add > 0 || record_refs_for_stats;
        lazy_output.reserve(rows_to_add);

        columns.reserve(num_columns_to_add);
        lazy_output.type_name.reserve(num_columns_to_add);

        std::vector<size_t> right_indexes;
        right_indexes.reserve(num_columns_to_add);

        lazy_output.join_data_sorted = join.getJoinedData()->sorted;
        lazy_output.stored_columns = join.getJoinedData()->stored_columns_index->blocksData();

        for (const auto & src_column : block_with_columns_to_add)
        {
            /// Column names `src_column.name` and `qualified_name` can differ for StorageJoin,
            /// because it uses not qualified right block column names
            auto qualified_name = join.getTableJoin().renamedRightColumnName(src_column.name);
            /// Don't insert column if it's in left block
            if (!left_block.has(qualified_name))
                addColumn(src_column);
        }

        if (left_asof_key_)
        {
            const ColumnWithTypeAndName & right_asof_column = join.rightAsofKeyColumn();
            addColumn(right_asof_column);
            left_asof_key = left_asof_key_;
        }

        for (auto & tn : lazy_output.type_name)
            right_indexes.push_back(saved_block_sample.getPositionByName(tn.name));

        nullable_column_ptrs.resize(right_indexes.size(), nullptr);
        for (size_t j = 0; j < right_indexes.size(); ++j)
        {
            /** If it's joinGetOrNull, we will have nullable columns in result block
              * even if right column is not nullable in storage (saved_block_sample).
              */
            const auto & saved_column = saved_block_sample.getByPosition(right_indexes[j]).column;
            if (columns[j]->isNullable() && !saved_column->isNullable())
                nullable_column_ptrs[j] = typeid_cast<ColumnNullable *>(columns[j].get());
        }

        EmitPlan plan = planJoinEmit(*join.getJoinedData(), right_indexes, lazy_output.type_name, !is_join_get);
        lazy_output.output_access_indexes = std::move(plan.access_indexes);
        lazy_output.emit_gather = std::move(plan.gather);
        lazy_output.row_store_row_length = plan.row_store_row_length;
        lazy_output.has_columns = plan.has_columns;
        lazy_output.emit_bytes_per_row = plan.emit_bytes_per_row;
        lazy_output.emit_dictionary_bytes = plan.emit_dictionary_bytes;
        lazy_output.emit_dictionary_bytes_per_row = plan.emit_dictionary_bytes_per_row;

        if (additional_filter_expression && !additional_filter_required_rhs_pos.empty())
        {
            joined_data = join.getJoinedData().get();
            if (joined_data->filter_columns_by_key)
                filter_column_copies = joined_data->filter_columns_by_key->index->blocksData();
        }
    }

    [[nodiscard]] size_t size() const { return columns.size(); }

    ColumnWithTypeAndName moveColumn(size_t i)
    {
        return ColumnWithTypeAndName(std::move(columns[i]), lazy_output.type_name[i].type, lazy_output.type_name[i].name);
    }

    /// Encoded RowRef word (inline single ref, including an ASOF match) or a RowRefList
    /// list word (pointer + count).
    ALWAYS_INLINE void appendFromBlock(UInt64 ref_word)
    {
#ifndef NDEBUG
        checkColumnsOfRef(ref_word);
#endif
        if (record_row_refs)
            lazy_output.addRef(ref_word);
    }

#ifndef NDEBUG
    /// Checks that the columns of the stored block of `ref_word` fit the added columns.
    void checkColumnsOfRef(UInt64 ref_word)
    {
        /// `ref_word` may be an inline single ref or a list word (pointer + count); firstWord yields
        /// the head ref of either, whose block is valid for the column-structure assertion.
        checkColumns(*lazy_output.stored_columns[refWordBlockNo(RowRefList::fromWord(ref_word).firstWord())]);
    }
#endif

    void appendDefaultRow()
    {
        if (record_row_refs)
            lazy_output.addDefault();
    }

    [[nodiscard]] const IColumn & leftAsofKey() const { return *left_asof_key; }

    Block left_block;
    ExpressionActionsPtr additional_filter_expression;
    const std::vector<std::pair<size_t, size_t>> & additional_filter_required_rhs_pos;
    /// How to copy the right columns of the additional filter, parallel to `additional_filter_required_rhs_pos`.
    /// A column without a node is copied one row at a time.
    VectorWithMemoryTracking<GatherColumn> additional_filter_gather;

    /// Fills `additional_filter_gather` on the first call.
    void planAdditionalFilterGather();

    /// The right column of `additional_filter_required_rhs_pos[rhs_idx]` of a ref from the hash table: its block and the
    /// position of the column in it.
    [[nodiscard]] std::pair<const StoredBlock *, size_t> filterColumnOf(UInt64 ref_word, size_t rhs_idx) const
    {
        if (filter_column_copies)
            return {filter_column_copies[refWordBlockNo(ref_word)], rhs_idx};
        return {lazy_output.stored_columns[refWordBlockNo(ref_word)], additional_filter_required_rhs_pos[rhs_idx].second};
    }

    /// Whether the hash table refers to the rows of `RightTableData::filter_columns_by_key`, not to the stored rows.
    [[nodiscard]] bool refersToFilterColumnCopies() const { return filter_column_copies != nullptr; }

    /// How many rows of the key of a match word no left row has used yet, when the hash table refers to the copies.
    [[nodiscard]] std::atomic<UInt32> & unusedRowsOf(UInt64 match_word) const
    {
        const UInt64 first_row = RowRefList::fromWord(match_word).firstWord();
        return joined_data->filter_columns_by_key->unused_rows[refWordBlockNo(first_row)][refWordRowNo(first_row)];
    }

    /// The stored row of a ref from the hash table.
    [[nodiscard]] UInt64 storedRowOf(UInt64 ref_word) const
    {
        if (!filter_column_copies)
            return ref_word;
        return filter_column_copies[refWordBlockNo(ref_word)]->source_rows[refWordRowNo(ref_word)];
    }

    size_t max_joined_block_rows = 0;
    size_t rows_to_add;
    bool need_filter = false;
    bool enable_prefetch = true;
    /// See `HashJoin::filterEvaluatesEachRowAlone`.
    bool filter_evaluates_each_row_alone = false;

    MutableColumns columns;
    IColumn::Offsets offsets_to_replicate;
    IColumn::Filter filter;
    /// For every row with a match, if we set filter[row] = 1, we also add this row to `matched_rows` for faster ScatteredBlock::filter().
    IColumn::Offsets matched_rows;

    /// for lazy
    // The default row is represented by a zero ref word, so that fixed-size blocks can be generated sequentially,
    // default_count cannot represent the position of the row
    LazyOutput lazy_output;
    bool record_row_refs = false;

    /// Non-owning; set only under EXPLAIN ANALYZE
    MatchedRowsStats * match_stats = nullptr;

    size_t matched_left_rows = 0;

private:

    void checkColumns(const StoredBlock & to_check)
    {
        auto check = [&](size_t dst_idx, const IColumn * column_from_block)
        {
            const auto * dest_column = columns[dst_idx].get();
            if (auto * nullable_col = nullable_column_ptrs[dst_idx])
            {
                if (!is_join_get)
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                                    "Columns {} and {} can have different nullability only in joinGetOrNull",
                                    dest_column->getName(), column_from_block->getName());
                dest_column = nullable_col->getNestedColumnPtr().get();
            }

            if (const auto * column_replicated = typeid_cast<const ColumnReplicated *>(column_from_block))
                column_from_block = column_replicated->getNestedColumn().get();
            if (const auto * column_replicated = typeid_cast<const ColumnReplicated *>(dest_column))
                dest_column = column_replicated->getNestedColumn().get();

            /** Using dest_column->structureEquals(*column_from_block) will not work for low cardinality columns,
              * because dictionaries can be different, while calling insertFrom on them is safe, for example:
              * ColumnLowCardinality(size = 0, UInt8(size = 0), ColumnUnique(size = 1, String(size = 1)))
              * and
              * ColumnLowCardinality(size = 0, UInt16(size = 0), ColumnUnique(size = 1, String(size = 1)))
              */
            if (!typeidEquals(typeid(*dest_column), typeid(*column_from_block)))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Columns {} and {} have different types {} and {}",
                                dest_column->getName(), column_from_block->getName(),
                                demangle(typeid(*dest_column).name()), demangle(typeid(*column_from_block).name()));
        };

        for (size_t dst_idx = 0; dst_idx < lazy_output.output_access_indexes.size(); ++dst_idx)
        {
            const auto & output_access_index = lazy_output.output_access_indexes[dst_idx];
            if (output_access_index.type == ColumnAccessIndex::Type::RowStore)
            {
                if (to_check.hasRowStore())
                {
                    auto sample_col = to_check.row_store->getFieldLayout(output_access_index.index).type->createColumn();
                    check(dst_idx, sample_col.get());
                }
            }
            else
                check(dst_idx, to_check.columns.at(output_access_index.index).get());
        }
    }

    bool is_join_get;
    std::vector<ColumnNullable *> nullable_column_ptrs;

    /// for ASOF
    const IColumn * left_asof_key = nullptr;

    void addColumn(const ColumnWithTypeAndName & src_column)
    {
        /// Not reserved here: the emit kernels reserve when they know the exact row count.
        columns.push_back(src_column.column->cloneEmpty());
        lazy_output.type_name.emplace_back(src_column.name, src_column.type);
    }

    /// Set when the additional filter reads right columns.
    const HashJoin::RightTableData * joined_data = nullptr;
    /// The blocks of `RightTableData::filter_columns_by_key` when the hash table refers to them, otherwise nullptr.
    const StoredBlock * const * filter_column_copies = nullptr;
};

std::pair<const IColumn *, size_t> getBlockColumnAndRow(const StoredBlock * block, size_t row_num, size_t column_index);

}
