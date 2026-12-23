#include <Interpreters/DirectJoin.h>
#include <Interpreters/JoinSpec.h>
#include <Interpreters/JoinUtils.h>
#include <Interpreters/castColumn.h>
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
    extern const int TYPE_MISMATCH;
}

/// Converts `columns` from `source_sample_block` structure to `result_sample_block`.
/// Can select subset of columns and change types.
static MutableColumns convertBlockStructure(
    const Block & source_sample_block, const Block & result_sample_block, MutableColumns && columns, PaddedSpan<const UInt8> null_map)
{
    if (columns.size() != source_sample_block.columns())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The storage of a direct join returned {} columns for the header [{}]", columns.size(), source_sample_block.dumpNames());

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
    }
    return result_columns;
}

DirectKeyValueJoin::DirectKeyValueJoin(
    JoinParametersPtr parameters_,
    const Block & right_sample_block_,
    std::shared_ptr<const IKeyValueEntity> storage_,
    const Block & right_sample_block_with_storage_column_names_)
    : parameters(parameters_)
    , storage(storage_)
    , right_sample_block(right_sample_block_)
    , right_sample_block_with_storage_column_names(right_sample_block_with_storage_column_names_)
    , log(getLogger("DirectKeyValueJoin"))
{
    const auto & join_spec = parameters->spec;
    if (!join_spec)
        throw DB::Exception(ErrorCodes::LOGICAL_ERROR, "DirectKeyValueJoin has no join specification");

    if (join_spec->clauses.size() != 1 || join_spec->clauses.front().keys.size() != 1)
        throw DB::Exception(ErrorCodes::UNSUPPORTED_JOIN_KEYS, "Not supported by direct JOIN");

    left_key_position = join_spec->clauses.front().keys.front().left;

    const auto & left_key = join_spec->left_header->safeGetByPosition(left_key_position);
    const auto & right_key = right_sample_block.safeGetByPosition(join_spec->clauses.front().keys.front().right);
    const auto left_type = JoinCommon::getComparisonTypeOfKey(left_key.type);
    const auto right_type = JoinCommon::getComparisonTypeOfKey(right_key.type);
    if (!left_type->equals(*right_type))
        throw Exception(ErrorCodes::TYPE_MISMATCH,
            "Type mismatch of columns to JOIN by: {} :: {} at left, {} :: {} at right",
            left_key.name, left_type->getName(), right_key.name, right_type->getName());

    bool allowed_inner = isInner(parameters->spec->kind) && (parameters->spec->strictness == JoinStrictness::All ||
                                                         parameters->spec->strictness == JoinStrictness::Any ||
                                                         parameters->spec->strictness != JoinStrictness::RightAny);

    bool allowed_left = isLeft(parameters->spec->kind) && (parameters->spec->strictness == JoinStrictness::Any ||
                                                       parameters->spec->strictness == JoinStrictness::All ||
                                                       parameters->spec->strictness == JoinStrictness::Semi ||
                                                       parameters->spec->strictness == JoinStrictness::Anti);
    if (!allowed_inner && !allowed_left)
    {
        throw DB::Exception(ErrorCodes::NOT_IMPLEMENTED, "Strictness {} and kind {} is not supported by direct JOIN",
            parameters->spec->strictness, parameters->spec->kind);
    }

    /// This join looks rows up by the equality key only, so a mixed `ON` condition reaching here
    /// would be dropped instead of applied.
    if (parameters->spec->mixed)
        throw DB::Exception(ErrorCodes::LOGICAL_ERROR, "Direct JOIN cannot evaluate a mixed JOIN ON condition");

    /// The storage can reject the type of the key. A lookup of no keys finds this before the query has rows.
    NullMap null_map;
    IColumn::Offsets offsets;
    storage->getByKeys(
        {left_key.cloneEmpty()}, right_sample_block_with_storage_column_names.getNames(), null_map, offsets);

    LOG_TRACE(log, "Using direct join");
}

static void selectFirstMatchForEachKey(IColumn::OffsetsView offsets, MutableColumns & columns, NullMap & null_map)
{
    size_t total_rows = offsets.back();
    IColumn::Filter filter(total_rows, 0);
    NullMap filtered_null_map(offsets.size(), 0);

    size_t offset = 0;
    for (size_t i = 0; i < offsets.size(); ++i)
    {
        size_t n = offsets[i] - offsets[static_cast<ssize_t>(i) - 1];
        if (n == 0)
            continue;
        filtered_null_map[i] = null_map[offset];
        filter[offset] = 1;
        offset += n;
    }

    for (auto && col : columns)
        col = IColumn::mutate(col->filter(filter, offsets.size()));
    null_map = std::move(filtered_null_map);
}

JoinResultPtr DirectKeyValueJoin::joinChunk(Chunk chunk)
{
    Block block = makeLeftBlock(std::move(chunk));
    const ColumnWithTypeAndName & key_col = block.getByPosition(left_key_position);

    const Names attribute_names = right_sample_block_with_storage_column_names.getNames();

    bool is_all_join = parameters->spec->strictness == JoinStrictness::All;
    bool is_semi_join = parameters->spec->strictness == JoinStrictness::Semi;
    bool is_anti_join = parameters->spec->strictness == JoinStrictness::Anti;

    NullMap null_map;
    IColumn::Offsets offsets;
    Chunk joined_chunk = storage->getByKeys({key_col}, attribute_names, null_map, offsets);

    if (parameters->collectAnalyzeStats())
    {
        /// One lookup per probed left row; a missed key contributes exactly one zero to `null_map`, so
        /// the number of matched left rows is `total - zeros`. Holds for both one-to-one stores (one
        /// row per key) and the one-to-many MergeTree entity (matched keys are all-ones, a miss is a
        /// single zero).
        const size_t total = key_col.column->size();
        const size_t matched = total - (null_map.size() - countBytesInFilter(null_map));
        left_rows_total.fetch_add(total, std::memory_order_relaxed);
        left_rows_matched.fetch_add(matched, std::memory_order_relaxed);
    }

    /// Expected right block may differ from structure in storage, because of `join_use_nulls` or we just select not all joined attributes
    Block sample_storage_block = storage->getSampleBlock(attribute_names);
    MutableColumns result_columns = convertBlockStructure(
        sample_storage_block, right_sample_block_with_storage_column_names, joined_chunk.mutateColumns(), null_map);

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
    bool need_filtering = (isInner(parameters->spec->kind) || (isLeft(parameters->spec->kind) && (is_semi_join || is_anti_join)));
    /// Filter non joined rows
    if (has_null_matches && need_filtering)
    {
        MutableColumns dst_columns = block.mutateColumns();
        for (auto && col : dst_columns)
            col = IColumn::mutate(col->filter(null_map, non_null_rows));
        block.setColumns(std::move(dst_columns));
    }

    return IJoinResult::createFromChunk(Chunk(block.getColumns(), block.rows()));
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
