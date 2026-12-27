#include <Interpreters/DirectJoin.h>
#include <Interpreters/castColumn.h>
#include <Columns/ColumnBatch.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/IndexedBlockView.h>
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

/// Converts `columns` from `source_sample_block` structure to `result_sample_block`.
/// Can select subset of columns and change types.
static Columns convertBlockStructure(
    const Block & source_sample_block, const Block & result_sample_block, MutableColumns && columns, IColumn::FilterView matched)
{
    Columns result_columns;
    result_columns.reserve(result_sample_block.columns());
    for (const auto & out_sample_col : result_sample_block)
    {
        /// Some columns from result_sample_block may not be in source_sample_block,
        /// e.g. if they will be calculated later based on joined columns
        if (!source_sample_block.has(out_sample_col.name))
            continue;

        const auto i = source_sample_block.getPositionByName(out_sample_col.name);
        auto column = std::move(columns[i]);
        if (!column)
            throw DB::Exception(ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK, "Can't find column '{}'", out_sample_col.name);

        ColumnWithTypeAndName col = source_sample_block.getByPosition(i);
        if (!col.type->equals(*out_sample_col.type))
        {
            col.column = std::move(column);
            column = IColumn::mutate(castColumnAccurate(col, out_sample_col.type));
        }

        if (column->isNullable())
            assert_cast<ColumnNullable &>(*column).applyNegatedNullMap(matched);
        else if (auto * low_cardinality = typeid_cast<ColumnLowCardinality *>(column.get());
                 low_cardinality && low_cardinality->nestedIsNullable())
            low_cardinality->applyNegatedNullMap(matched);
        result_columns.push_back(std::move(column));
    }
    return result_columns;
}

DirectKeyValueJoin::DirectKeyValueJoin(
    std::shared_ptr<TableJoin> table_join_,
    const Block & right_sample_block_,
    std::shared_ptr<const IKeyValueEntity> storage_,
    const Block & lookup_header_)
    : table_join(std::move(table_join_))
    , storage(std::move(storage_))
    , right_sample_block(right_sample_block_)
    , lookup_header(lookup_header_)
    , log(getLogger("DirectKeyValueJoin"))
{
    if (!table_join->oneDisjunct() ||
        table_join->getOnlyClause().key_names_left.size() != 1 ||
        table_join->getOnlyClause().key_names_right.size() != 1)
    {
        throw DB::Exception(ErrorCodes::UNSUPPORTED_JOIN_KEYS, "Not supported by direct JOIN");
    }

    bool allowed_inner = isInner(table_join->kind()) && (table_join->strictness() == JoinStrictness::All ||
                                                         table_join->strictness() == JoinStrictness::Any ||
                                                         table_join->strictness() != JoinStrictness::RightAny);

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

    /// The planner can supply storage names directly. The legacy analyzer records them in `TableJoin`.
    if (lookup_header.empty())
        for (const auto & column : right_sample_block)
            lookup_header.insert({column.column, column.type, table_join->getOriginalName(column.name)});

    LOG_TRACE(log, "Using direct join");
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

/// Each right row has a match flag. A missing key contributes one default row with
/// a zero flag. Empty `offsets` means one row per key. Otherwise `offsets[i]` is
/// the end of the range for key `i`, including its default row on a miss.
struct DirectKeyValueJoin::LookupResult
{
    Columns columns;
    IColumn::Filter matched;
    IColumn::Offsets offsets;

    void selectFirstMatch()
    {
        IColumn::Filter first(matched.size(), 0);
        size_t begin = 0;
        for (size_t i = 0; i < offsets.size(); ++i)
        {
            chassert(begin < offsets[i]);
            first[begin] = 1;

            /// Every key has at least one row, so writing flag `i` cannot overwrite a later key.
            matched[i] = matched[begin];
            begin = offsets[i];
        }
        matched.resize(offsets.size());
        ColumnBatch(columns).filter(first, offsets.size());
        offsets.clear();
    }

    /// For one result per key the key indexes already select the right rows.
    /// With `ALL`, each index instead selects a range of matches. For example,
    /// Paris matches `[A, B]` and Rome matches `[C]`. For `[Rome, Paris, Rome]`,
    /// indexes `[1, 0, 1]` become `[2, 0, 1, 2]` and offsets become `[1, 3, 4]`.
    void index(ColumnIndex indexes, bool lazy)
    {
        if (!offsets.empty())
        {
            ColumnIndex joined_rows;
            IColumn::Offsets joined_offsets(indexes.size());
            indexes.visitIndexes([&](const auto & positions)
            {
                for (size_t i = 0; i < positions.size(); ++i)
                {
                    const size_t position = positions[i];
                    const size_t begin = offsets[static_cast<ssize_t>(position) - 1];
                    joined_rows.insertIndexesRange(begin, offsets[position] - begin);
                    joined_offsets[i] = joined_rows.size();
                }
            });
            indexes = std::move(joined_rows);
            offsets = std::move(joined_offsets);
        }

        IColumn::Filter row_matches(indexes.size());
        indexes.visitIndexes([&](const auto & positions)
        {
            for (size_t i = 0; i < positions.size(); ++i)
                row_matches[i] = matched[positions[i]];
        });
        matched = std::move(row_matches);

        ColumnBatch batch(columns);
        if (lazy)
        {
            batch.indexLazily(indexes.getIndexes());
            batch.materializeIfNotUseful();
        }
        else
            batch.index(*indexes.getIndexes());
    }
};

DirectKeyValueJoin::LookupResult DirectKeyValueJoin::lookupKeys(const ColumnWithTypeAndName & key) const
{
    std::optional<IndexedValues> values;
    if (key.column->isReplicated())
    {
        const Columns keys{key.column};
        values = IndexedBlockView(keys).findReferencedValues(0, 1);
    }

    const auto & lookup_column = values ? values->values.front() : key.column;
    const auto names = lookup_header.getNames();
    LookupResult result;
    auto chunk = storage->getByKeys({{lookup_column, key.type, key.name}}, names, result.matched, result.offsets);
    chassert(result.matched.size() == chunk.getNumRows());
    chassert(result.offsets.empty() ? result.matched.size() == lookup_column->size()
                                    : result.offsets.size() == lookup_column->size() && result.offsets.back() == result.matched.size());

    /// Apply casts and `join_use_nulls` once per stored result, before sharing it across left rows.
    result.columns = convertBlockStructure(storage->getSampleBlock(names), lookup_header, chunk.mutateColumns(), result.matched);

    /// Even a miss has one row. Only `ALL` needs to repeat a range of matches
    /// for every occurrence of the key.
    if (result.offsets.size() == result.matched.size())
        result.offsets.clear();
    else if (!result.offsets.empty() && table_join->strictness() != JoinStrictness::All)
        result.selectFirstMatch();

    if (values)
        result.index(std::move(values->indexes), table_join->enableColumnsLazyReplication());
    return result;
}

JoinResultPtr DirectKeyValueJoin::joinBlock(Block block)
{
    const auto & key = block.getByName(table_join->getOnlyClause().key_names_left.front());
    if (!key.column)
        return {};

    auto result = lookupKeys(key);
    size_t matched = countBytesInFilter(result.matched);
    if (table_join->collectAnalyzeStats())
    {
        /// Each miss contributes one default row, even if other keys have many matches.
        const size_t unmatched = result.matched.size() - matched;
        left_rows_total.fetch_add(block.rows(), std::memory_order_relaxed);
        left_rows_matched.fetch_add(block.rows() - unmatched, std::memory_order_relaxed);
    }

    if (!result.offsets.empty())
    {
        auto columns = block.getColumns();
        ColumnBatch::Replicator replicate(result.offsets, ColumnBatch::Replication::Eager);
        for (auto & column : columns)
            column = replicate.apply(column);
        block.setColumns(columns);
    }

    for (size_t i = 0; i < result.columns.size(); ++i)
    {
        ColumnWithTypeAndName col = right_sample_block.getByPosition(i);
        col.column = std::move(result.columns[i]);
        block.insert(std::move(col));
    }

    const bool is_anti = table_join->strictness() == JoinStrictness::Anti;
    if (is_anti)
    {
        for (auto & match : result.matched)
            match = !match;
        matched = result.matched.size() - matched;
    }

    const bool need_filtering = isInner(table_join->kind()) || table_join->strictness() == JoinStrictness::Semi || is_anti;
    if (need_filtering && matched < result.matched.size())
    {
        auto columns = block.getColumns();
        ColumnBatch(columns).filter(result.matched, matched);
        block.setColumns(columns);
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
