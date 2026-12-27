#include <Interpreters/DirectJoin.h>
#include <Interpreters/castColumn.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsCommon.h>
#include <Common/logger_useful.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int UNSUPPORTED_JOIN_KEYS;
    extern const int NOT_FOUND_COLUMN_IN_BLOCK;
}

static Block originalRightBlock(const Block & block, const TableJoin & table_join)
{
    Block original_right_block;
    for (const auto & col : block)
        original_right_block.insert({col.column, col.type, table_join.getOriginalName(col.name)});
    return original_right_block;
}

/// Converts `columns` from `source_sample_block` structure to `result_sample_block`.
/// Can select subset of columns and change types.
static MutableColumns convertBlockStructure(
    const Block & source_sample_block, const Block & result_sample_block, MutableColumns && columns, PaddedSpan<const UInt8> null_map)
{
    MutableColumns result_columns;
    for (const auto & out_sample_col : result_sample_block)
    {
        /// Some columns from result_sample_block may not be in source_sample_block,
        /// e.g. if they will be calculated later based on joined columns
        if (!source_sample_block.has(out_sample_col.name))
            continue;

        auto i = source_sample_block.getPositionByName(out_sample_col.name);
        if (columns[i] == nullptr)
        {
            throw DB::Exception(ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK, "Can't find column '{}'", out_sample_col.name);
        }

        ColumnWithTypeAndName col = source_sample_block.getByPosition(i);
        if (!col.type->equals(*out_sample_col.type))
        {
            col.column = std::move(columns[i]);
            result_columns.push_back(IColumn::mutate(castColumnAccurate(col, out_sample_col.type)));
        }
        else
        {
            result_columns.push_back(std::move(columns[i]));
        }
        columns[i] = nullptr;

        if (result_columns.back()->isNullable())
        {
            assert_cast<ColumnNullable *>(result_columns.back().get())->applyNegatedNullMap(null_map);
        }
        else if (auto * low_cardinality = typeid_cast<ColumnLowCardinality *>(result_columns.back().get());
                 low_cardinality && low_cardinality->nestedIsNullable())
        {
            low_cardinality->applyNegatedNullMap(null_map);
        }
    }
    return result_columns;
}

DirectKeyValueJoin::DirectKeyValueJoin(std::shared_ptr<TableJoin> table_join_,
                                       const Block & right_sample_block_,
                                       std::shared_ptr<const IKeyValueEntity> storage_)
    : table_join(table_join_)
    , storage(storage_)
    , right_sample_block(right_sample_block_)
    , log(getLogger("DirectKeyValueJoin"))
{
    if (!table_join->oneDisjunct()
        || table_join->getOnlyClause().key_names_left.empty()
        || table_join->getOnlyClause().key_names_left.size() != table_join->getOnlyClause().key_names_right.size())
    {
        throw DB::Exception(ErrorCodes::UNSUPPORTED_JOIN_KEYS, "Not supported by direct JOIN");
    }

    bool allowed_inner = isInner(table_join->kind()) && (table_join->strictness() == JoinStrictness::All ||
                                                         table_join->strictness() == JoinStrictness::Any);

    bool allowed_left = isLeft(table_join->kind()) && (table_join->strictness() == JoinStrictness::Any ||
                                                       table_join->strictness() == JoinStrictness::All ||
                                                       table_join->strictness() == JoinStrictness::Semi ||
                                                       table_join->strictness() == JoinStrictness::Anti);
    if (!allowed_inner && !allowed_left)
    {
        throw DB::Exception(ErrorCodes::NOT_IMPLEMENTED, "Strictness {} and kind {} is not supported by direct JOIN",
            table_join->strictness(), table_join->kind());
    }

    /// This join looks rows up by the equality key only, so a mixed `ON` condition reaching here
    /// would be dropped instead of applied.
    if (table_join->getMixedJoinExpression())
        throw DB::Exception(ErrorCodes::LOGICAL_ERROR, "Direct JOIN cannot evaluate a mixed JOIN ON condition");

    LOG_TRACE(log, "Using direct join");
}

DirectKeyValueJoin::DirectKeyValueJoin(
    std::shared_ptr<TableJoin> table_join_,
    const Block & right_sample_block_,
    std::shared_ptr<const IKeyValueEntity> storage_,
    const Block & right_sample_block_with_storage_column_names_)
    : DirectKeyValueJoin(table_join_, right_sample_block_, storage_)
{
    right_sample_block_with_storage_column_names = right_sample_block_with_storage_column_names_;
}

bool DirectKeyValueJoin::addBlockToJoin(const Block &, size_t, JoinBuildContext)
{
    throw DB::Exception(ErrorCodes::LOGICAL_ERROR, "Unreachable code reached");
}

void DirectKeyValueJoin::checkTypesOfKeys(const Block & block) const
{
    for (const auto & onexpr : table_join->getClauses())
    {
        JoinCommon::checkTypesOfKeys(block, onexpr.key_names_left, right_sample_block, onexpr.key_names_right);
    }
}

static void selectFirstMatchForEachKey(IColumn::OffsetsView offsets, MutableColumns & columns, NullMap & null_map)
{
    size_t total_rows = offsets.back();
    IColumn::Filter filter(total_rows, 0);
    NullMap filtered_null_map(offsets.size(), 0);

    size_t offset = 0;
    size_t previous_offset = 0;
    for (size_t i = 0; i < offsets.size(); ++i)
    {
        size_t n = offsets[i] - previous_offset;
        if (n == 0)
        {
            previous_offset = offsets[i];
            continue;
        }
        filtered_null_map[i] = null_map[offset];
        filter[offset] = 1;
        offset += n;
        previous_offset = offsets[i];
    }

    for (auto && col : columns)
        col = IColumn::mutate(col->filter(filter, offsets.size()));
    null_map = std::move(filtered_null_map);
}

JoinResultPtr DirectKeyValueJoin::joinBlock(Block block)
{
    ColumnsWithTypeAndName key_columns;
    key_columns.reserve(table_join->getOnlyClause().key_names_left.size());
    for (const auto & key_name : table_join->getOnlyClause().key_names_left)
    {
        const auto & key_col = block.getByName(key_name);
        if (!key_col.column)
            return {};

        key_columns.push_back(key_col);
    }

    Block original_right_block = originalRightBlock(right_sample_block, *table_join);
    Block right_block_to_use = !right_sample_block_with_storage_column_names.empty() ? right_sample_block_with_storage_column_names : original_right_block;
    const Names & attribute_names = right_block_to_use.getNames();

    bool is_all_join = table_join->strictness() == JoinStrictness::All;
    bool is_semi_join = table_join->strictness() == JoinStrictness::Semi;
    bool is_anti_join = table_join->strictness() == JoinStrictness::Anti;

    NullMap null_map;
    IColumn::Offsets offsets;
    const auto lookup_mode = is_all_join ? KeyValueLookupMode::AllMatches : KeyValueLookupMode::FirstMatch;
    Chunk joined_chunk = storage->getByKeysWithMode(key_columns, attribute_names, null_map, offsets, lookup_mode);

    if (table_join->collectAnalyzeStats())
    {
        /// One lookup per probed left row; a missed key contributes exactly one zero to `null_map`, so
        /// the number of matched left rows is `total - zeros`. Holds for both one-to-one stores (one
        /// row per key) and the one-to-many MergeTree entity (matched keys are all-ones, a miss is a
        /// single zero).
        const size_t total = key_columns.front().column->size();
        const size_t matched = total - (null_map.size() - countBytesInFilter(null_map));
        left_rows_total.fetch_add(total, std::memory_order_relaxed);
        left_rows_matched.fetch_add(matched, std::memory_order_relaxed);
    }

    /// Expected right block may differ from structure in storage, because of `join_use_nulls` or we just select not all joined attributes
    Block sample_storage_block = storage->getSampleBlock(attribute_names);
    MutableColumns result_columns = convertBlockStructure(sample_storage_block, right_block_to_use, joined_chunk.mutateColumns(), null_map);

    if (!offsets.empty())
    {
        /// For ALL semantics with offsets, replicate left rows
        if (is_all_join)
        {
            MutableColumns replicated_columns = block.mutateColumns();
            for (auto && col : replicated_columns)
                col = IColumn::mutate(col->replicate(offsets));
            block.setColumns(std::move(replicated_columns));
        }
        else
        {
            /// For ANY/ANTI/SEMI semantics right columns are not replicated
            /// We need to 'unreplicate' them by keeping only the first match
            selectFirstMatchForEachKey(offsets, result_columns, null_map);
        }
    }

    for (size_t i = 0; i < result_columns.size(); ++i)
    {
        ColumnWithTypeAndName col = right_sample_block.getByPosition(i);
        col.column = std::move(result_columns[i]);
        block.insert(std::move(col));
    }

    if (is_anti_join)
    {
        /// invert null_map
        for (auto & val : null_map)
            val = !val;
    }

    size_t non_null_rows = countBytesInFilter(null_map);
    bool has_null_matches = non_null_rows < null_map.size();
    bool need_filtering = (isInner(table_join->kind()) || (isLeft(table_join->kind()) && (is_semi_join || is_anti_join)));
    /// Filter non joined rows
    if (has_null_matches && need_filtering)
    {
        MutableColumns dst_columns = block.mutateColumns();
        for (auto && col : dst_columns)
            col = IColumn::mutate(col->filter(null_map, non_null_rows));
        block.setColumns(std::move(dst_columns));
    }

    return IJoinResult::createFromBlock(std::move(block));
}

StepAnalysisReport DirectKeyValueJoin::getAnalysisReport() const
{
    StepAnalysisReport report;
    const UInt64 left_rows = left_rows_total.load(std::memory_order_relaxed);
    const UInt64 matched_left = left_rows_matched.load(std::memory_order_relaxed);
    report.push_back({MetricGroupKey::Left, joinSideMetrics(left_rows, matched_left)});
    return report;
}

}
