#include <Interpreters/MergeJoin.h>

#include <atomic>
#include <limits>
#include <optional>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Core/Defines.h>
#include <Core/SortCursor.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/JoinUsedFlags.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/JoinSpec.h>
#include <Interpreters/JoinUtils.h>
#include <Interpreters/JoinParameters.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Interpreters/sortBlock.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/Sources/BlocksListSource.h>
#include <Processors/Transforms/MergeSortingTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/CurrentMetrics.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>


namespace CurrentMetrics
{
    extern const Metric MergeJoinBlocksCacheBytes;
    extern const Metric MergeJoinBlocksCacheCount;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int PARAMETER_OUT_OF_BOUND;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// The sort and the temporary files find a column by its name, so the key needs a name that `header` does not have.
String getConditionKeyName(const Block & header)
{
    String name = "--pmj_cond";
    while (header.has(name))
        name += '_';
    return name;
}

/*
 * Convert column with conditions for left or right table to join to joining key.
 * Input column type is UInt8 output is Nullable(UInt8).
 * 0 converted to NULL and such rows won't be joined,
 * 1 converted to 0 (any constant non-NULL value to join)
 */
ColumnWithTypeAndName makeConditionKey(const Block & block, std::optional<size_t> condition, const String & name)
{
    size_t res_size = block.rows();
    auto data_col = ColumnUInt8::create(res_size, static_cast<UInt8>(0));
    auto null_map = ColumnUInt8::create(res_size, static_cast<UInt8>(0));

    const auto join_mask = condition
        ? JoinCommon::getColumnAsMask(block.getByPosition(*condition).column, block.getByPosition(*condition).type)
        : JoinCommon::JoinMask(true, res_size);
    for (size_t i = 0; i < res_size; ++i)
        null_map->getData()[i] = join_mask.isRowFiltered(i);

    ColumnPtr res_col = ColumnNullable::create(std::move(data_col), std::move(null_map));
    DataTypePtr res_col_type = make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt8>());
    return {res_col, res_col_type, name};
}

// Compare with (left NULL != right NULL) logic
template <bool has_left_nulls, bool has_right_nulls>
Int64 nullableCompareAt(const IColumn & left_column, const IColumn & right_column, size_t lhs_pos, size_t rhs_pos)
{
    const IColumn * left_notnull = &left_column;
    const IColumn * right_notnull = &right_column;
    const ColumnNullable * left_nullable = nullptr;
    const ColumnNullable * right_nullable = nullptr;

    if constexpr (has_left_nulls)
    {
        left_nullable = checkAndGetColumn<ColumnNullable>(&left_column);
        if (left_nullable)
        {
            if (left_nullable->isNullAt(lhs_pos))
                return MergeJoin::nulls_direction;

            left_notnull = &left_nullable->getNestedColumn();
        }
    }

    if constexpr (has_right_nulls)
    {
        right_nullable = checkAndGetColumn<ColumnNullable>(&right_column);
        if (right_nullable)
        {
            if (right_nullable->isNullAt(rhs_pos))
                return -MergeJoin::nulls_direction;

            right_notnull = &right_nullable->getNestedColumn();
        }
    }

    return left_notnull->compareAt(lhs_pos, rhs_pos, *right_notnull, MergeJoin::nulls_direction);
}

// Compare first key column with (left NULL != right NULL) logic & track
template <bool has_left_nulls, bool has_right_nulls>
Int64 nullableCompareTrackAt(const IColumn & left_column, const IColumn & right_column, size_t lhs_pos, size_t rhs_pos)
{
    static_assert(MergeJoin::nulls_direction == -1); // NULLs are first

    const IColumn * left_notnull = &left_column;
    const IColumn * right_notnull = &right_column;
    const ColumnNullable * left_nullable = nullptr;
    const ColumnNullable * right_nullable = nullptr;

    if constexpr (has_left_nulls)
    {
        left_nullable = checkAndGetColumn<ColumnNullable>(&left_column);
        if (left_nullable)
        {
            // Source block is sorted with 'NULLs are first' order. Check NULLs only for lhs_pos == 0.
            if (!lhs_pos)
            {
                size_t null_pos = 0;
                while (null_pos < left_nullable->size() && left_nullable->isNullAt(null_pos))
                    ++null_pos;
                if (null_pos)
                    return -static_cast<Int64>(null_pos);
            }

            left_notnull = &left_nullable->getNestedColumn();
        }
    }

    if constexpr (has_right_nulls)
    {
        right_nullable = checkAndGetColumn<ColumnNullable>(&right_column);
        if (right_nullable)
        {
            // Source block is sorted with 'NULLs are first' order. Check NULLs only for rhs_pos == 0.
            // It also known we've already skipped all left NULLs.
            if (!rhs_pos)
            {
                size_t null_pos = 0;
                while (null_pos < right_nullable->size() && right_nullable->isNullAt(null_pos))
                    ++null_pos;
                if (null_pos)
                    return null_pos;
            }

            right_notnull = &right_nullable->getNestedColumn();
        }
    }

    // No need to check if column values have NULLs inside the track: it's the first key column,
    // NULLs are sorted first and the leading NULL runs were skipped above.
    return left_notnull->compareTrackAt(lhs_pos, rhs_pos, *right_notnull, MergeJoin::nulls_direction);
}

/// Get the keys of the first and of the last row of a sorted block
Columns extractMinMax(const Block & block, const VectorWithMemoryTracking<size_t> & key_positions)
{
    if (block.rows() == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected empty block");

    Columns min_max;
    min_max.reserve(key_positions.size());
    for (size_t position : key_positions)
    {
        const auto & src_column = *block.getByPosition(position).column;
        auto column = src_column.cloneEmpty();
        column->insertFrom(src_column, 0);
        column->insertFrom(src_column, block.rows() - 1);
        min_max.push_back(ColumnPtr(std::move(column))->convertToFullColumnIfLowCardinality());
    }
    return min_max;
}

Columns extractColumns(const Block & block, const VectorWithMemoryTracking<size_t> & positions)
{
    Columns columns;
    columns.reserve(positions.size());
    for (size_t position : positions)
        columns.push_back(block.getByPosition(position).column);
    return columns;
}

void addElapsed(UInt64 & target, UInt64 elapsed_ns)
{
    target += elapsed_ns;
}

void addElapsed(std::atomic<UInt64> & target, UInt64 elapsed_ns)
{
    target.fetch_add(elapsed_ns, std::memory_order_relaxed);
}

/// Adds the time spent in the enclosing scope to target
// Reads no clock when enabled is false.
/// Like std::lock_guard, it holds a reference and must not outlive target, so it is not copyable.
template <typename Counter>
class ScopedSortTimer
{
public:
    ScopedSortTimer(bool enabled, Counter & target_) : target(target_)
    {
        if (enabled)
            watch.emplace();
    }

    ScopedSortTimer(const ScopedSortTimer &) = delete;
    ScopedSortTimer & operator=(const ScopedSortTimer &) = delete;

    ~ScopedSortTimer()
    {
        if (watch)
            addElapsed(target, watch->elapsedNanoseconds());
    }

private:
    std::optional<Stopwatch> watch;
    Counter & target;
};

template <typename Counter>
ScopedSortTimer(bool, Counter &) -> ScopedSortTimer<Counter>;
}


class RowBitmaps
{
public:
    struct Bitmap
    {
        using Container = std::vector<bool>;

        std::mutex mutex;
        Container bitmap;

        [[nodiscard]] size_t size() const { return bitmap.size(); }
        [[nodiscard]] bool empty() const { return bitmap.empty(); }

        void applyOr(Container && addition) noexcept
        {
            std::lock_guard lock(mutex);

            if (bitmap.empty())
            {
                bitmap.swap(addition);
                return;
            }

            /// TODO: simd bit or (need padding and tail in container)
            for (size_t i = 0; i < bitmap.size(); ++i)
                if (addition[i])
                    bitmap[i] = true;
        }
    };

    using Container = Bitmap::Container;

    explicit RowBitmaps(size_t size)
    {
        maps.reserve(size);
        for (size_t i = 0; i < size; ++i)
            maps.emplace_back(std::make_unique<Bitmap>());
    }

    [[nodiscard]] bool used(size_t bitmap_number) const
    {
        return !maps[bitmap_number]->empty();
    }

    void applyOr(size_t bitmap_number, Container && addition) noexcept
    {
        maps[bitmap_number]->applyOr(std::move(addition));
    }

    [[nodiscard]] IColumn::Filter getNotUsed(size_t bitmap_number) const
    {
        const Container & bitmap = maps[bitmap_number]->bitmap;

        IColumn::Filter filter(bitmap.size());
        for (size_t i = 0; i < bitmap.size(); ++i)
            filter[i] = !bitmap[i];
        return filter;
    }

    /// Number of distinct right rows marked as used across all blocks.
    /// Non-used blocks keep an empty bitmap and contribute 0.
    [[nodiscard]] size_t countUsed() const
    {
        size_t count = 0;
        for (const auto & map : maps)
            for (bool bit : map->bitmap)
                count += bit;
        return count;
    }

private:
    std::vector<std::unique_ptr<Bitmap>> maps;
};

struct MergeJoinEqualRange
{
    size_t left_start = 0;
    size_t right_start = 0;
    size_t left_length = 0;
    size_t right_length = 0;

    [[nodiscard]] bool empty() const { return !left_length && !right_length; }
};


class MergeJoinCursor
{
public:
    MergeJoinCursor(const Block & block, const VectorWithMemoryTracking<size_t> & key_positions)
        : rows(block.rows())
    {
        if (key_positions.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeJoinCursor requires at least one key");

        for (size_t key_position : key_positions)
        {
            column_holder.push_back(block.getByPosition(key_position).column->convertToFullColumnIfLowCardinality());
            key_columns.push_back(column_holder.back().get());
        }

        key_runs.reset(key_columns.size());
    }

    [[nodiscard]] size_t position() const { return pos; }
    [[nodiscard]] size_t end() const { return rows; }
    [[nodiscard]] bool atEnd() const { return pos >= rows; }
    void nextN(size_t num) { pos += num; }

    void setCompareNullability(const MergeJoinCursor & rhs)
    {
        has_left_nullable = false;
        has_right_nullable = false;

        for (size_t i = 0; i < key_columns.size(); ++i)
        {
            has_left_nullable = has_left_nullable || isColumnNullable(*key_columns[i]);
            has_right_nullable = has_right_nullable || isColumnNullable(*rhs.key_columns[i]);
        }
    }

    MergeJoinEqualRange getNextEqualRange(MergeJoinCursor & rhs)
    {
        if (has_left_nullable && has_right_nullable)
            return getNextEqualRangeImpl<true, true>(rhs);
        if (has_left_nullable)
            return getNextEqualRangeImpl<true, false>(rhs);
        if (has_right_nullable)
            return getNextEqualRangeImpl<false, true>(rhs);
        return getNextEqualRangeImpl<false, false>(rhs);
    }

    int intersect(const Columns & min_max)
    {
        if (end() == 0 || min_max.front()->size() != 2)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected block size");

        size_t last_position = end() - 1;
        Int64 first_vs_max = 0;
        Int64 last_vs_min = 0;

        for (size_t i = 0; i < key_columns.size(); ++i)
        {
            const auto & left_column = *key_columns[i];
            const auto & right_column = *min_max[i];

            if (!first_vs_max)
                first_vs_max = nullableCompareAt<true, true>(left_column, right_column, position(), 1);

            if (!last_vs_min)
                last_vs_min = nullableCompareAt<true, true>(left_column, right_column, last_position, 0);
        }

        if (first_vs_max > 0)
            return 1;
        if (last_vs_min < 0)
            return -1;
        return 0;
    }

private:
    ColumnRawPtrs key_columns;
    Columns column_holder;
    size_t pos = 0;
    size_t rows;
    SortedKeyRuns key_runs;
    bool has_left_nullable = false;
    bool has_right_nullable = false;

    template <bool left_nulls, bool right_nulls>
    MergeJoinEqualRange getNextEqualRangeImpl(MergeJoinCursor & rhs)
    {
        if (atEnd() || rhs.atEnd())
            return MergeJoinEqualRange{position(), rhs.position(), 0, 0};

        while (true)
        {
            Int64 cmp = nullableCompareTrackAt<left_nulls, right_nulls>(
                *key_columns[0], *rhs.key_columns[0], position(), rhs.position());

            for (size_t i = 1; (!cmp) && i < key_columns.size(); ++i)
            {
                const auto * left_column = key_columns[i];
                const auto * right_column = rhs.key_columns[i];

                cmp = nullableCompareAt<left_nulls, right_nulls>(*left_column, *right_column, position(), rhs.position());
            }

            if (cmp < 0)
            {
                nextN(-cmp);
                if (atEnd())
                    break;
            }
            else if (cmp > 0)
            {
                rhs.nextN(cmp);
                if (rhs.atEnd())
                    break;
            }
            else
                return MergeJoinEqualRange{position(), rhs.position(), getEqualLength(), rhs.getEqualLength()};
        }

        return MergeJoinEqualRange{position(), rhs.position(), 0, 0};
    }

    /// Expects !atEnd()
    size_t getEqualLength()
    {
        return getEqualRangeEndAssumeSorted(key_runs, key_columns, pos, rows, 1) - pos;
    }
};


namespace
{

MutableColumns makeMutableColumns(const Block & block, size_t rows_to_reserve = 0)
{
    MutableColumns columns;
    columns.reserve(block.columns());

    for (const auto & src_column : block)
    {
        columns.push_back(src_column.column->cloneEmpty());
        columns.back()->reserve(rows_to_reserve);
    }
    return columns;
}

/// The blocks are sorted by the names that their header gives to the keys.
SortDescription getSortDescription(const Block & header, const VectorWithMemoryTracking<size_t> & key_positions)
{
    SortDescription description;
    std::unordered_set<size_t> used_positions;
    for (size_t position : key_positions)
        if (used_positions.insert(position).second)
            description.emplace_back(header.getByPosition(position).name, /*direction*/ 1, MergeJoin::nulls_direction);
    return description;
}

void copyLeftRange(const Block & block, MutableColumns & columns, size_t start, size_t rows_to_add)
{
    for (size_t i = 0; i < block.columns(); ++i)
    {
        const auto & src_column = block.getByPosition(i).column;
        columns[i]->insertRangeFrom(*src_column, start, rows_to_add);
    }
}

void copyRightRange(const Columns & columns_to_add, MutableColumns & columns, size_t row_position, size_t rows_to_add)
{
    for (size_t i = 0; i < columns_to_add.size(); ++i)
    {
        const auto & src_column = columns_to_add[i];
        auto & dst_column = columns[i];
        auto * dst_nullable = typeid_cast<ColumnNullable *>(dst_column.get());

        if (dst_nullable && !isColumnNullable(*src_column))
            dst_nullable->insertManyFromNotNullable(*src_column, row_position, rows_to_add);
        else
            dst_column->insertManyFrom(*src_column, row_position, rows_to_add);
    }
}

/// Contiguous flavor of `copyRightRange`: appends the right rows [start, start + rows_to_add)
/// as they are instead of repeating one row.
void copyRightRangeContiguous(const Columns & columns_to_add, MutableColumns & columns, size_t start, size_t rows_to_add)
{
    for (size_t i = 0; i < columns_to_add.size(); ++i)
    {
        const auto & src_column = columns_to_add[i];
        auto & dst_column = columns[i];
        auto * dst_nullable = typeid_cast<ColumnNullable *>(dst_column.get());

        if (dst_nullable && !isColumnNullable(*src_column))
            dst_nullable->insertRangeFromNotNullable(*src_column, start, rows_to_add);
        else
            dst_column->insertRangeFrom(*src_column, start, rows_to_add);
    }
}

/// The bytes `copyRightRangeContiguous` would append for the right rows
/// [start, start + rows_to_add), measured WITHOUT copying anything: the gather budget of the
/// order-preserving probe is a hard bound, so a range which would cross it is never copied.
size_t byteSizeOfRightRange(const Columns & columns_to_add, const MutableColumns & columns, size_t start, size_t rows_to_add)
{
    size_t bytes = 0;
    for (size_t i = 0; i < columns_to_add.size(); ++i)
    {
        const auto & src_column = columns_to_add[i];

        /// A nullable destination over a non-nullable source grows its null map too.
        if (typeid_cast<const ColumnNullable *>(columns[i].get()) && !isColumnNullable(*src_column))
            bytes += rows_to_add * sizeof(UInt8);

        if (src_column->valuesHaveFixedSize())
            bytes += rows_to_add * src_column->sizeOfValueIfFixed();
        else
            for (size_t row = start; row < start + rows_to_add; ++row)
                bytes += src_column->byteSizeAt(row);
    }
    return bytes;
}

void joinEqualsAnyLeft(const Columns & columns_to_add, MutableColumns & right_columns, const MergeJoinEqualRange & range)
{
    copyRightRange(columns_to_add, right_columns, range.right_start, range.left_length);
}

template <bool is_all>
bool joinEquals(
    const Block & left_block,
    const Columns & columns_to_add,
    MutableColumns & left_columns,
    MutableColumns & right_columns,
    MergeJoinEqualRange & range,
    size_t max_rows)
{
    bool one_more = true;

    if constexpr (is_all)
    {
        size_t range_rows = range.left_length * range.right_length;
        if (range_rows > max_rows)
        {
            /// We need progress. So we join at least one right row.
            range.right_length = max_rows / range.left_length;
            if (!range.right_length)
                range.right_length = 1;
            one_more = false;
        }

        size_t left_rows_to_add = range.left_length;
        size_t row_position = range.right_start;
        for (size_t right_row = 0; right_row < range.right_length; ++right_row, ++row_position)
        {
            copyLeftRange(left_block, left_columns, range.left_start, left_rows_to_add);
            copyRightRange(columns_to_add, right_columns, row_position, left_rows_to_add);
        }
    }
    else
    {
        size_t left_rows_to_add = range.left_length;
        copyLeftRange(left_block, left_columns, range.left_start, left_rows_to_add);
        copyRightRange(columns_to_add, right_columns, range.right_start, left_rows_to_add);
    }

    return one_more;
}

template <bool copy_left>
void joinInequalsLeft(const Block & left_block, MutableColumns & left_columns,
                      const Block & right_block, MutableColumns & right_columns,
                      size_t start, size_t end)
{
    if (end <= start)
        return;

    size_t rows_to_add = end - start;
    if constexpr (copy_left)
        copyLeftRange(left_block, left_columns, start, rows_to_add);

    for (size_t i = 0; i < right_columns.size(); ++i)
    {
        JoinCommon::addDefaultValues(*right_columns[i], right_block.getByPosition(i).type, rows_to_add);
    }
}

}


MergeJoin::MergeJoin(JoinParametersPtr parameters_, SharedHeader right_sample_block_, std::optional<SizeLimits> size_limits_override)
    : parameters(parameters_)
    , size_limits(size_limits_override ? *size_limits_override : parameters->getSizeLimits())
    , right_sample_block(*right_sample_block_)
    , is_any_join(getJoinSpec().strictness == JoinStrictness::Any)
    , is_all_join(getJoinSpec().strictness == JoinStrictness::All)
    , is_semi_join(getJoinSpec().strictness == JoinStrictness::Semi)
    , is_inner(isInner(getJoinSpec().kind))
    , is_left(isLeft(getJoinSpec().kind))
    , is_right(isRight(getJoinSpec().kind))
    , is_full(isFull(getJoinSpec().kind))
    , max_joined_block_rows(parameters->settings.max_joined_block_size_rows)
    , max_joined_block_bytes(parameters->settings.max_joined_block_size_bytes)
    , max_rows_in_right_block(parameters->settings.partial_merge_join_rows_in_right_blocks)
    , max_files_to_merge(parameters->settings.join_on_disk_max_files_to_merge)
    , log(getLogger("MergeJoin"))
{
    const auto & join_spec = getJoinSpec();
    switch (join_spec.strictness)
    {
        case JoinStrictness::All:
            break;
        case JoinStrictness::Any:
        case JoinStrictness::Semi:
            if (!is_left && !is_inner)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Not supported. MergeJoin supports SEMI and ANY variants only for LEFT and INNER JOINs.");
            break;
        default:
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Not supported. MergeJoin supports ALL, ANY and SEMI JOINs variants.");
    }

    if (!max_rows_in_right_block)
        throw Exception(ErrorCodes::PARAMETER_OUT_OF_BOUND, "partial_merge_join_rows_in_right_blocks cannot be zero");

    if (max_files_to_merge < 2)
        throw Exception(ErrorCodes::PARAMETER_OUT_OF_BOUND, "max_files_to_merge cannot be less than 2");

    if (!size_limits.hasLimits())
    {
        size_limits.max_bytes = parameters->settings.default_max_bytes_in_join;
        if (!size_limits.max_bytes)
            throw Exception(ErrorCodes::PARAMETER_OUT_OF_BOUND,
                            "No limit for MergeJoin (max_rows_in_join or max_bytes_in_join settings must be set)");
    }

    if (join_spec.clauses.size() != 1)
        throw DB::Exception(ErrorCodes::NOT_IMPLEMENTED, "MergeJoin does not support OR in JOIN ON section");

    /// This join matches rows on the equality keys only, so a mixed `ON` condition reaching here
    /// would be dropped instead of applied.
    if (join_spec.mixed)
        throw DB::Exception(ErrorCodes::LOGICAL_ERROR, "MergeJoin cannot evaluate a mixed JOIN ON condition");

    const auto & clause = join_spec.clauses.front();
    left_condition = clause.left_condition;
    right_condition = clause.right_condition;

    /// Add auxiliary joining keys to join only rows where conditions from JOIN ON sections holds
    /// Input boolean column converted to nullable and only rows with non NULLS value will be joined
    Block left_sample_block = *join_spec.left_header;
    if (hasConditionKey())
    {
        JoinCommon::createMissedColumns(left_sample_block);
        JoinCommon::createMissedColumns(right_sample_block);

        left_condition_key_name = getConditionKeyName(left_sample_block);
        right_condition_key_name = getConditionKeyName(right_sample_block);
        left_key_positions.push_back(left_sample_block.columns());
        right_key_positions.push_back(right_sample_block.columns());
        addConditionKey(left_sample_block, JoinTableSide::Left);
        addConditionKey(right_sample_block, JoinTableSide::Right);
    }

    for (const auto & key : clause.keys)
    {
        left_key_positions.push_back(key.left);
        right_key_positions.push_back(key.right);
    }

    left_sort_description = getSortDescription(left_sample_block, left_key_positions);
    right_sort_description = getSortDescription(right_sample_block, right_key_positions);

    /// The added columns are the columns that are not keys, and then the keys that the result has.
    Block right_keys;
    VectorWithMemoryTracking<size_t> right_keys_positions;
    JoinCommon::splitAdditionalColumns(
        right_key_positions, right_sample_block, right_keys, right_keys_positions, right_columns_to_add_positions);
    for (size_t position : right_keys_positions)
        if (std::ranges::contains(join_spec.outputs, JoinColumnSource{JoinTableSide::Right, position}))
            right_columns_to_add_positions.push_back(position);

    for (size_t position : right_columns_to_add_positions)
    {
        const auto & column = right_sample_block.getByPosition(position);
        right_columns_to_add.insert(ColumnWithTypeAndName(column.type, column.name));
    }

    /// `HashJoin` removes the same columns: a join that switches between the two has one layout of the result.
    for (size_t position = 0; position < left_sample_block.columns(); ++position)
        left_positions_to_remove.insert(position);
    for (const auto & output : join_spec.outputs)
        if (output.side == JoinTableSide::Left)
            left_positions_to_remove.erase(output.position);

    LOG_DEBUG(log, "Joining keys: {}", join_spec.formatClauses());

    if (parameters->settings.partial_merge_join_left_table_buffer_bytes > 0)
    {
        /// Disabled due to https://github.com/ClickHouse/ClickHouse/issues/31009
        LOG_WARNING(log, "`partial_merge_join_left_table_buffer_bytes` is disabled in current version of ClickHouse");
    }
}

/// The left columns that stay, and then `right_columns_to_add`, see `addRightColumns`.
VectorWithMemoryTracking<JoinColumnSource> MergeJoin::getResultSources() const
{
    VectorWithMemoryTracking<JoinColumnSource> sources;
    for (size_t position = 0; position < getJoinSpec().left_header->columns(); ++position)
        if (!left_positions_to_remove.contains(position))
            sources.push_back({JoinTableSide::Left, position});
    for (size_t position : right_columns_to_add_positions)
        sources.push_back({JoinTableSide::Right, position});
    return sources;
}

/// Finalizes the right side. Unlike `setTotals`, the post build phase is always reached, and it
/// runs in the work context, which `mergeRightBlocks` requires because it drives a nested
/// pipeline.
void MergeJoin::runPostBuildPhase()
{
    mergeRightBlocks();

    if (is_right || is_full || (is_all_join && parameters->collectExactMatches()))
        used_rows_bitmap = std::make_shared<RowBitmaps>(getRightBlocksCount());

    /// INNER ANY: the claim-once flags over the final sorted right blocks (see the member doc).
    if (is_inner && is_any_join)
    {
        inner_any_used_flags = std::make_shared<JoinStuff::JoinUsedFlags>();
        inner_any_used_flags->reinitPerRowFlags(right_blocks_row_counts);
        right_blocks_row_counts.clear();
        right_blocks_row_counts.shrink_to_fit();
    }
}

void MergeJoin::mergeRightBlocks()
{
    if (is_in_memory)
        mergeInMemoryRightBlocks();
    else
        mergeFlushedRightBlocks();
}

void MergeJoin::mergeInMemoryRightBlocks()
{
    std::lock_guard lock(rwlock);

    if (right_blocks.empty())
        return;

    ScopedSortTimer merge_timer(parameters->collectAnalyzeStats(), build_sort_time_ns);

    Pipe source(std::make_shared<BlocksListSource>(std::move(right_blocks.blocks)));
    right_blocks.clear();

    QueryPipelineBuilder builder;
    builder.init(std::move(source));

    /// TODO: there should be no split keys by blocks for RIGHT|FULL JOIN
    builder.addTransform(std::make_shared<MergeSortingTransform>(
        builder.getSharedHeader(),
        right_sort_description,
        max_rows_in_right_block,
        /*max_block_bytes=*/0,
        /*limit_=*/0,
        /*increase_sort_description_compile_attempts=*/false,
        /*max_bytes_before_remerge_*/0,
        /*remerge_lowered_memory_bytes_ratio_*/0,
        /*max_bytes_in_block_before_external_sort_*/0,
        /*max_bytes_in_query_before_external_sort_*/0,
        /*min_bytes_in_block_before_external_sort_*/0,
        /*tmp_data_*/nullptr,
        /*min_free_disk_space_*/0,
        /*max_external_merge_fan_in_=*/0));

    auto pipeline = QueryPipelineBuilder::getPipeline(std::move(builder));
    PullingPipelineExecutor executor(pipeline);

    Block block;
    while (executor.pull(block))
    {
        if (!block.rows()) // NOLINT(clang-analyzer-cplusplus.Move)
            continue;

        min_max_right_blocks.emplace_back(extractMinMax(block, right_key_positions));
        right_blocks.countBlockSize(block);
        if (is_inner && is_any_join)
            right_blocks_row_counts.push_back(block.rows());
        loaded_right_blocks.emplace_back(std::make_shared<Block>(std::move(block)));
    }
}

void MergeJoin::mergeFlushedRightBlocks()
{
    std::lock_guard lock(rwlock);

    auto callback = [&](const Block & block)
    {
        min_max_right_blocks.emplace_back(extractMinMax(block, right_key_positions));
        right_blocks.countBlockSize(block);
        if (is_inner && is_any_join)
            right_blocks_row_counts.push_back(block.rows());
    };

    {
        ScopedSortTimer merge_timer(parameters->collectAnalyzeStats(), build_sort_time_ns);

        flushed_right_blocks = disk_writer->finishMerge(callback);
        disk_writer.reset();
    }

    /// An empty right side: nothing was spilled, the probe loops see zero right blocks. Skip the
    /// cache sizing below, whose row-limit branch divides by the right row count.
    if (flushed_right_blocks.empty())
        return;

    if (parameters->collectAnalyzeStats())
        for (const auto & file : flushed_right_blocks)
            right_spilled_compressed_bytes += file.getHolder()->getStat().compressed_size;

    /// Get memory limit or approximate it from row limit and bytes per row factor
    UInt64 memory_limit = size_limits.max_bytes;
    UInt64 rows_limit = size_limits.max_rows;
    if (!memory_limit && rows_limit)
        memory_limit = right_blocks.bytes * rows_limit / right_blocks.row_count;

    /// The memory usage can still overshoot the memory limit, because the gather_bytes are per probe stream, but it
    /// is only used when read in order through join is used.
    /// TODO(antaljanosbenjamin): In the future make the streams aware of each other's gathered blocks size, thus
    /// keeping the whole memory under the limit.
    /// Basically max right block size = max total gathered block bytes = memory limit / 2
    gather_max_bytes = memory_limit / 2;
    cached_right_blocks = std::make_unique<Cache>(CurrentMetrics::MergeJoinBlocksCacheBytes, CurrentMetrics::MergeJoinBlocksCacheCount, memory_limit);
}

bool MergeJoin::saveRightBlock(Block && block)
{
    if (is_in_memory)
    {
        std::lock_guard lock(rwlock);

        if (!is_in_memory)
        {
            disk_writer->insert(std::move(block));
            return true;
        }

        right_blocks.insert(std::move(block));

        bool has_memory = size_limits.softCheck(right_blocks.row_count, right_blocks.bytes);
        if (!has_memory)
        {
            initRightTableWriter();
            is_in_memory = false;
        }
    }
    else
        disk_writer->insert(std::move(block));
    return true;
}

Block MergeJoin::modifyRightBlock(const Block & src_block) const
{
    return materializeBlock(src_block);
}

static Block makeBlock(const Block & header, Chunk chunk)
{
    const size_t num_rows = chunk.getNumRows();
    Block block = header.cloneWithColumns(chunk.detachColumns());
    /// A block takes its number of rows from its columns, so without them it has to be told.
    if (block.columns() == 0)
        block.setRowsWithoutColumns(num_rows);
    return block;
}

bool MergeJoin::addChunk(Chunk chunk, JoinBuildContext /* context */)
{
    Block block = modifyRightBlock(makeBlock(*getJoinSpec().right_header, std::move(chunk)));

    if (hasConditionKey())
        addConditionKey(block, JoinTableSide::Right);

    {
        ScopedSortTimer sort_timer(parameters->collectAnalyzeStats(), build_sort_time_ns);
        sortBlock(block, right_sort_description);
    }

    return saveRightBlock(std::move(block));
}

class MergeJoinResult : public IJoinResult
{
    Block block;
    std::optional<MergeJoin::NotProcessed> not_processed;
    MergeJoin & merge_join;
    bool finished = false;

public:
    MergeJoinResult(Block block_, MergeJoin & merge_join_)
        : block(std::move(block_)), merge_join(merge_join_) {}

    std::optional<Chunk> next() override
    {
        if (finished)
            return {};

        if (not_processed)
            block = not_processed->block;

        merge_join.joinBlock(block, not_processed);
        finished = !not_processed.has_value();

        /// The result keeps no reference to the columns that it returns.
        const Block part = std::move(block);
        return Chunk(part.getColumns(), part.rows());
    }
};

JoinResultPtr MergeJoin::joinChunk(Chunk chunk)
{
    return std::make_unique<MergeJoinResult>(makeBlock(*getJoinSpec().left_header, std::move(chunk)), *this);
}

bool MergeJoin::alwaysReturnsEmptySet() const
{
    return isEmptyForEmptyRightSide(getJoinSpec().kind, getJoinSpec().strictness) && min_max_right_blocks.empty();
}

bool MergeJoin::canPreserveLeftBlockOrder() const
{
    /// The order-preserving probe covers what the read-in-order-through-join optimization can
    /// ask for: INNER and LEFT joins with ALL and ANY strictness.
    return (is_all_join || is_any_join) && (is_inner || is_left);
}

void MergeJoin::keepLeftPipelineInOrder()
{
    /// The callers must check `canPreserveLeftBlockOrder` first (see IJoin::keepLeftPipelineInOrder).
    /// In particular, RIGHT and FULL joins can never keep the left order: the non-joined right
    /// rows are emitted out of band and have no position in the left order.
    if (!canPreserveLeftBlockOrder())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "MergeJoin cannot preserve the left block order for {} {} JOIN",
            toString(getJoinSpec().strictness),
            toString(getJoinSpec().kind));
    keep_left_block_order = true;
}

void MergeJoin::joinBlock(Block & block, std::optional<MergeJoin::NotProcessed> & not_processed)
{
    if (keep_left_block_order)
    {
        joinBlockInOrder(block, not_processed);
        return;
    }

    if (!not_processed)
    {
        if (hasConditionKey())
            addConditionKey(block, JoinTableSide::Left);
        materializeBlockInplace(block);

        /// A block that is being continued (its result exceeded `max_joined_block_size_rows`) was sorted by the call
        /// that started it, and the continuation refers to its rows by their positions.
        ScopedSortTimer sort_timer(parameters->collectAnalyzeStats(), probe_sort_time_ns);
        sortBlock(block, left_sort_description);
    }

    if (is_in_memory)
    {
        if (is_all_join)
            joinSortedBlock<true, true>(block, not_processed);
        else
            joinSortedBlock<true, false>(block, not_processed);
    }
    else
    {
        if (is_all_join)
            joinSortedBlock<false, true>(block, not_processed);
        else
            joinSortedBlock<false, false>(block, not_processed);
    }
}

/// The order-preserving probe. The classic probe re-sorts the left block by the join key and
/// emits matches in that order, per right block, so equal left keys are re-emitted for every
/// right block and the original row order is lost. Here the block itself is never reordered:
/// `matchInOrder` runs the same merge over a sorted COPY of the key columns and only records
/// per-row match ranges, then `emitInOrder` walks the rows in their original order and
/// materializes the output, splitting it into continuation chunks.
void MergeJoin::joinBlockInOrder(Block & block, std::optional<NotProcessed> & not_processed)
{
    /// The mode can only be set for the supported kinds; in particular, never for RIGHT/FULL
    /// joins, whose out-of-band non-joined right rows this probe could not emit.
    chassert(canPreserveLeftBlockOrder());

    std::shared_ptr<OrderedProbeState> state;

    if (not_processed)
    {
        state = not_processed->ordered_state;
        chassert(state);
        not_processed.reset();
    }
    else
    {
        if (hasConditionKey())
            addConditionKey(block, JoinTableSide::Left);
        materializeBlockInplace(block);

        total_left_rows.fetch_add(block.rows(), std::memory_order_relaxed);
        state = matchInOrder(block);
    }

    emitInOrder(block, state, not_processed);
}

std::shared_ptr<MergeJoin::OrderedProbeState> MergeJoin::matchInOrder(const Block & block)
{
    auto state = std::make_shared<OrderedProbeState>();
    const size_t rows = block.rows();
    state->row_groups.assign(rows, OrderedProbeState::no_group);
    if (rows == 0)
        return state;

    /// Sort a copy of the key columns for the merge cursor. The block itself keeps the original
    /// row order; the permutation maps sorted positions back to the original row numbers.
    /// An empty permutation means identity (the block is already sorted by the join key).
    IColumn::Permutation sort_permutation;
    Block sorted_block;
    {
        ScopedSortTimer sort_timer(parameters->collectAnalyzeStats(), probe_sort_time_ns);

        sorted_block = block;
        if (!isAlreadySorted(block, left_sort_description))
        {
            stableGetPermutation(block, left_sort_description, sort_permutation);
            if (!sort_permutation.empty() && isIdentityPermutation(sort_permutation, 0))
                sort_permutation.clear();
            if (!sort_permutation.empty())
                for (size_t position : std::unordered_set<size_t>(left_key_positions.begin(), left_key_positions.end()))
                    sorted_block.getByPosition(position).column = block.getByPosition(position).column->permute(sort_permutation, 0);
        }
    }

    /// One recorded run: the left rows [left_start, left_start + left_length) of the SORTED view
    /// all match the right rows [right_start, right_start + right_length) of `right_block`.
    struct MatchRun
    {
        size_t left_start;
        size_t left_length;
        size_t right_block;
        size_t right_start;
        size_t right_length;
    };
    std::vector<MatchRun> runs;

    MergeJoinCursor left_cursor(sorted_block, left_key_positions);
    size_t dummy_skip = 0;
    const size_t right_blocks_count = getRightBlocksCount();

    /// External mode: gather the output columns of the matched right rows while the block is
    /// loaded for the matching anyway, so `emitInOrder` does not have to load right blocks at
    /// all - its access order follows the original left rows and can hop between blocks
    /// arbitrarily, thrashing the block cache. `gather_max_bytes` is a hard bound, enforced per
    /// run by measuring before copying: the spilled right blocks are capped by rows, not bytes,
    /// so a block-granular check would let a single wide block overshoot the budget we switched
    /// to the external join to respect.
    const bool gather_matched_rows = !is_in_memory && gather_max_bytes > 0;
    bool gather_budget_exhausted = false;
    MutableColumns gathered_columns;
    size_t gathered_rows = 0;
    size_t gathered_bytes = 0;
    if (gather_matched_rows)
        gathered_columns = makeMutableColumns(right_columns_to_add);

    /// The matched-left-rows statistic of INNER ANY counts every left row whose key has a match,
    /// like the other probes do - the runs cannot provide it, they keep only the claimed keys.
    size_t any_inner_matched = 0;

    for (size_t i = 0; i < right_blocks_count; ++i)
    {
        if (left_cursor.atEnd())
            break;

        int intersection = left_cursor.intersect(min_max_right_blocks[i]);
        if (intersection < 0)
            break; /// (left) ... (right)
        if (intersection > 0)
            continue; /// (right) ... (left)

        RightBlockInfo right_block_info(getRightBlock(i), i, dummy_skip, used_rows_bitmap.get());
        MergeJoinCursor right_cursor(*right_block_info.block, right_key_positions);
        left_cursor.setCompareNullability(right_cursor);

        const size_t block_runs_begin = runs.size();

        while (!left_cursor.atEnd() && !right_cursor.atEnd())
        {
            MergeJoinEqualRange range = left_cursor.getNextEqualRange(right_cursor);
            if (range.empty())
                break;

            if (is_all_join)
            {
                right_block_info.setUsed(range.right_start, range.right_length);
                runs.push_back({range.left_start, range.left_length, i, range.right_start, range.right_length});
                right_cursor.nextN(range.right_length);
                /// Do not run over the last left keys: the same key may continue in the next
                /// right block (possible duplicates across right block boundaries).
                if (right_cursor.atEnd())
                    break;
                left_cursor.nextN(range.left_length);
            }
            else if (inner_any_used_flags)
            {
                /// INNER ANY: one output row per key
                any_inner_matched += range.left_length;
                if (inner_any_used_flags->setUsedOnce</*use_flags=*/true>(static_cast<UInt32>(i), range.right_start))
                    runs.push_back({range.left_start, /*left_length=*/1, i, range.right_start, /*right_length=*/1});
                right_cursor.nextN(range.right_length);
                left_cursor.nextN(range.left_length);
            }
            else
            {
                /// LEFT ANY: the first match wins, one right row per left row.
                runs.push_back({range.left_start, range.left_length, i, range.right_start, /*right_length=*/1});
                right_cursor.nextN(range.right_length);
                left_cursor.nextN(range.left_length);
            }
        }

        /// Gather this block's matched rows (see above) and re-point the runs into the gathered
        /// storage. The recorded right ranges of one block are ascending and disjoint, and the
        /// left rows of one run share one range, so every matched row is copied exactly once.
        if (gather_matched_rows && !gather_budget_exhausted && runs.size() > block_runs_begin)
        {
            auto source_columns = extractColumns(*right_block_info.block, right_columns_to_add_positions);
            for (size_t run_index = block_runs_begin; run_index < runs.size(); ++run_index)
            {
                auto & run = runs[run_index];

                /// Gathering stops at the first run that would cross the budget: it and all
                /// later runs keep their block references and the emission falls back to the
                /// block cache - a capacity fallback that changes where the right rows are
                /// read from, never where they are emitted.
                const size_t run_bytes = byteSizeOfRightRange(source_columns, gathered_columns, run.right_start, run.right_length);
                if (gathered_bytes + run_bytes > gather_max_bytes)
                {
                    gather_budget_exhausted = true;
                    break;
                }

                copyRightRangeContiguous(source_columns, gathered_columns, run.right_start, run.right_length);
                gathered_bytes += run_bytes;
                run.right_block = OrderedProbeState::gathered_block;
                run.right_start = gathered_rows;
                gathered_rows += run.right_length;
            }
        }
    }

    if (gathered_rows > 0)
    {
        state->gathered_right_columns.reserve(gathered_columns.size());
        for (auto & column : gathered_columns)
        {
            /// Release the over-allocation of the doubling growth: the gathered columns live for
            /// the whole emission of the left block, across all its continuation chunks.
            column->shrinkToFit();
            state->gathered_right_columns.push_back(std::move(column));
        }
    }

    /// Build the groups: all left rows of one sorted equal-key span match the same right ranges
    /// and share one list (see OrderedProbeState). The runs of one span are consecutive - the
    /// matcher revisits a span only through the key-tail continuation into the next right block -
    /// so `ranges` is simply the right-side projection of the runs in the recording order, and a
    /// new group starts where `left_start` changes. Expanding a run per left row instead would
    /// make L equal-key rows matching ranges in B right blocks allocate L * B entries.
    auto original_row = [&](size_t sorted_pos) { return sort_permutation.empty() ? sorted_pos : sort_permutation[sorted_pos]; };

    state->ranges.reserve(runs.size());
    size_t matched = 0;
    for (size_t run_index = 0; run_index < runs.size(); ++run_index)
    {
        const auto & run = runs[run_index];
        /// A repeated span is the tail continuation of the previous run: the same equal-key run.
        chassert(run_index == 0 || run.left_start != runs[run_index - 1].left_start || run.left_length == runs[run_index - 1].left_length);
        if (run_index == 0 || run.left_start != runs[run_index - 1].left_start)
        {
            /// Start of a new group
            state->group_offsets.push_back(state->ranges.size());

            const size_t group = state->group_offsets.size() - 1;
            for (size_t pos = run.left_start; pos < run.left_start + run.left_length; ++pos)
                state->row_groups[original_row(pos)] = group;
            matched += run.left_length;
        }
        state->ranges.push_back({run.right_block, run.right_start, run.right_length});
    }
    state->group_offsets.push_back(state->ranges.size());
    matched_left_rows.fetch_add(inner_any_used_flags ? any_inner_matched : matched, std::memory_order_relaxed);

    return state;
}

void MergeJoin::emitInOrder(Block & block, const std::shared_ptr<OrderedProbeState> & state, std::optional<NotProcessed> & not_processed)
{
    const size_t rows = block.rows();
    /// LEFT ANY reuses the left columns of the block as-is: the output has exactly one row per
    /// input row, in the input order (see `changeLeftColumns`).
    const bool reuse_left_columns = is_left && is_any_join;

    MutableColumns left_columns;
    if (!reuse_left_columns)
        left_columns = makeMutableColumns(block, rows);
    MutableColumns right_columns = makeMutableColumns(right_columns_to_add, rows);

    /// The output chunks are capped by rows and bytes, like the chunks of a hash join
    /// (`HashJoinResult`); the byte cap works through the average row width of each source, the
    /// same estimation the hash join uses. With `max_joined_block_size_rows = 0` the row cap
    /// falls back to DEFAULT_BLOCK_SIZE instead of materializing the whole output of the left
    /// block at once. LEFT ANY cannot split at all: the block's own columns are reused
    /// unchanged, so the output must be exactly one chunk (it is bounded by the input block).
    size_t max_rows = std::numeric_limits<size_t>::max();
    size_t max_bytes = 0;
    if (!reuse_left_columns)
    {
        max_rows = max_joined_block_rows ? max_joined_block_rows : DEFAULT_BLOCK_SIZE;
        max_bytes = max_joined_block_bytes;
    }

    const size_t left_row_bytes = rows ? block.bytes() / rows : 0;
    std::optional<size_t> gathered_row_bytes;
    size_t cached_row_bytes = 0;

    const auto columns_avg_row_bytes = [](const Columns & columns) -> size_t
    {
        if (columns.empty() || columns.front()->empty())
            return 0;
        size_t bytes = 0;
        for (const auto & column : columns)
            bytes += column->byteSize();
        return bytes / columns.front()->size();
    };

    size_t emitted = 0;
    size_t emitted_bytes = 0;
    size_t row = state->next_row;
    size_t range_idx = state->next_range;
    size_t range_offset = state->range_offset;

    /// Rows of one group share the ranges, so `range_idx` must rewind to the group's start for
    /// every fresh row; only the row a previous chunk stopped inside continues from the stored
    /// position. A stored position of (0, 0) can also mean "start of the row's list" - the
    /// rewind then computes the same value, so treating it as fresh is harmless.
    bool resume_mid_row = range_idx != 0 || range_offset != 0;

    /// "No block cached" coincides with `gathered_block`, which is harmless: gathered ranges are
    /// routed before the cached-block path is consulted.
    size_t cached_block_number = std::numeric_limits<size_t>::max();
    std::shared_ptr<Block> cached_block;
    Columns cached_columns;

    while (row < rows)
    {
        const size_t group = state->row_groups[row];

        if (group == OrderedProbeState::no_group)
        {
            /// A left row without matches: LEFT joins emit it once with default right values.
            if (is_left)
            {
                if (emitted >= max_rows || (max_bytes && emitted_bytes >= max_bytes))
                    break;
                if (reuse_left_columns)
                    joinInequalsLeft<false>(block, left_columns, right_columns_to_add, right_columns, row, row + 1);
                else
                    joinInequalsLeft<true>(block, left_columns, right_columns_to_add, right_columns, row, row + 1);
                ++emitted;
                /// The right side of the row holds default values; count the left part only.
                emitted_bytes += left_row_bytes;
            }
            ++row;
            resume_mid_row = false;
            continue;
        }

        const size_t row_ranges_end = state->group_offsets[group + 1];
        if (!resume_mid_row)
            range_idx = state->group_offsets[group];
        resume_mid_row = false;

        bool row_completed = true;
        while (range_idx < row_ranges_end)
        {
            const auto & range = state->ranges[range_idx];

            /// Resolve the source of the right rows first: its average row width feeds the byte
            /// cap. The matched rows gathered at match time need no block load.
            const Columns * source_columns = nullptr;
            size_t right_row_bytes = 0;
            if (range.right_block == OrderedProbeState::gathered_block)
            {
                if (!gathered_row_bytes)
                    gathered_row_bytes = columns_avg_row_bytes(state->gathered_right_columns);
                source_columns = &state->gathered_right_columns;
                right_row_bytes = *gathered_row_bytes;
            }
            else
            {
                if (range.right_block != cached_block_number)
                {
                    cached_block = getRightBlock(range.right_block);
                    cached_columns = extractColumns(*cached_block, right_columns_to_add_positions);
                    cached_block_number = range.right_block;
                    cached_row_bytes = columns_avg_row_bytes(cached_columns);
                }
                source_columns = &cached_columns;
                right_row_bytes = cached_row_bytes;
            }

            const size_t output_row_bytes = std::max<size_t>(left_row_bytes + right_row_bytes, 1);
            size_t take = std::min(range.right_length - range_offset, max_rows - emitted);
            if (max_bytes)
            {
                const size_t bytes_left = max_bytes > emitted_bytes ? max_bytes - emitted_bytes : 0;
                take = std::min(take, bytes_left / output_row_bytes);
            }
            /// We need progress: emit at least one row into an empty chunk even over the caps.
            if (take == 0 && emitted == 0)
                take = 1;
            if (take == 0)
            {
                row_completed = false;
                break;
            }

            /// TODO(antaljanosbenjamin): Use `ColumnReplicated` with shared indexes to avoid copying left values for each match.
            if (!reuse_left_columns)
                for (size_t i = 0; i < block.columns(); ++i)
                    left_columns[i]->insertManyFrom(*block.getByPosition(i).column, row, take);

            copyRightRangeContiguous(*source_columns, right_columns, range.right_start + range_offset, take);

            emitted += take;
            emitted_bytes += take * output_row_bytes;
            range_offset += take;
            if (range_offset == range.right_length)
            {
                ++range_idx;
                range_offset = 0;
            }
        }

        if (!row_completed)
            break;
        ++row;
    }

    if (row < rows)
    {
        /// Budget exhausted: hand the tail of the block to the next continuation chunk.
        chassert(!reuse_left_columns);
        state->next_row = row;
        state->next_range = range_idx;
        state->range_offset = range_offset;

        not_processed = NotProcessed{block.cloneEmpty(), 0, 0, 0, 0, state};
        not_processed->block.swap(block);
    }

    changeLeftColumns(block, std::move(left_columns));
    addRightColumns(block, std::move(right_columns));
}

template <bool in_memory, bool is_all>
void MergeJoin::joinSortedBlock(Block & block, std::optional<NotProcessed> & not_processed)
{
    size_t rows_to_reserve = is_left ? block.rows() : 0;
    MutableColumns left_columns = makeMutableColumns(block, (is_all ? rows_to_reserve : 0));
    MutableColumns right_columns = makeMutableColumns(right_columns_to_add, rows_to_reserve);
    MergeJoinCursor left_cursor(block, left_key_positions);
    size_t left_key_tail = 0;
    size_t skip_right = 0;
    size_t right_blocks_count = rightBlocksCount<in_memory>();

    size_t starting_right_block = 0;
    if (not_processed)
    {
        auto & continuation = static_cast<NotProcessed &>(*not_processed);
        left_cursor.nextN(continuation.left_position);
        left_key_tail = continuation.left_key_tail;
        skip_right = continuation.right_position;
        starting_right_block = continuation.right_block;
        not_processed.reset();
    }
    else
    {
        /// Count the block rows only when we are processing it for the first time
        total_left_rows.fetch_add(block.rows(), std::memory_order_relaxed);
    }

    bool with_left_inequals = (is_left && !is_semi_join) || is_full;
    size_t matched_rows = 0;
    if (with_left_inequals)
    {
        for (size_t i = starting_right_block; i < right_blocks_count; ++i)
        {
            if (left_cursor.atEnd())
                break;

            int intersection = left_cursor.intersect(min_max_right_blocks[i]);
            if (intersection < 0)
                break; /// (left) ... (right)
            if (intersection > 0)
            {
                skip_right = 0;
                continue; /// (right) ... (left)
            }

            /// Use skip_right as ref. It would be updated in join.
            RightBlockInfo right_block(loadRightBlock<in_memory>(i), i, skip_right, used_rows_bitmap.get());

            if (!leftJoin<is_all>(left_cursor, block, right_block, left_columns, right_columns, left_key_tail, matched_rows))
            {
                matched_left_rows.fetch_add(matched_rows, std::memory_order_relaxed);
                not_processed = extraBlock<is_all>(block, std::move(left_columns), std::move(right_columns),
                                                   left_cursor.position(), left_key_tail, skip_right, i);
                return;
            }
        }

        left_cursor.nextN(left_key_tail);
        joinInequalsLeft<is_all>(block, left_columns, right_columns_to_add, right_columns, left_cursor.position(), left_cursor.end());

        changeLeftColumns(block, std::move(left_columns));
        addRightColumns(block, std::move(right_columns));
    }
    else /// no inequals
    {
        for (size_t i = starting_right_block; i < right_blocks_count; ++i)
        {
            if (left_cursor.atEnd())
                break;

            int intersection = left_cursor.intersect(min_max_right_blocks[i]);
            if (intersection < 0)
                break; /// (left) ... (right)
            if (intersection > 0)
            {
                skip_right = 0;
                continue; /// (right) ... (left)
            }

            /// Use skip_right as ref. It would be updated in join.
            RightBlockInfo right_block(loadRightBlock<in_memory>(i), i, skip_right, used_rows_bitmap.get());

            if constexpr (is_all)
            {
                if (!allInnerJoin(left_cursor, block, right_block, left_columns, right_columns, left_key_tail, matched_rows))
                {
                    matched_left_rows.fetch_add(matched_rows, std::memory_order_relaxed);
                    not_processed = extraBlock<is_all>(block, std::move(left_columns), std::move(right_columns),
                                                       left_cursor.position(), left_key_tail, skip_right, i);
                    return;
                }
            }
            else
                semiLeftJoin(left_cursor, block, right_block, left_columns, right_columns, matched_rows);

        }

        left_cursor.nextN(left_key_tail);
        changeLeftColumns(block, std::move(left_columns));
        addRightColumns(block, std::move(right_columns));
    }
    matched_left_rows.fetch_add(matched_rows, std::memory_order_relaxed);
}

static size_t maxRangeRows(size_t current_rows, size_t max_rows)
{
    if (!max_rows)
        return std::numeric_limits<size_t>::max();
    if (current_rows >= max_rows)
        return 0;
    return max_rows - current_rows;
}

template <bool is_all>
bool MergeJoin::leftJoin(MergeJoinCursor & left_cursor, const Block & left_block, RightBlockInfo & right_block_info,
                         MutableColumns & left_columns, MutableColumns & right_columns, size_t & left_key_tail, size_t & matched_rows)
{
    const Block & right_block = *right_block_info.block;
    MergeJoinCursor right_cursor(right_block, right_key_positions);
    left_cursor.setCompareNullability(right_cursor);

    auto r_columns_to_add = extractColumns(right_block, right_columns_to_add_positions);

    /// Set right cursor position in first continuation right block
    if constexpr (is_all)
    {
        right_cursor.nextN(right_block_info.skip);
        right_block_info.skip = 0;
    }

    while (!left_cursor.atEnd() && !right_cursor.atEnd())
    {
        /// Not zero left_key_tail means there were equality for the last left key in previous leftJoin() call.
        /// Do not join it twice: join only if it's equal with a first right key of current leftJoin() call and skip otherwise.
        size_t left_unequal_position = left_cursor.position() + left_key_tail;
        left_key_tail = 0;

        MergeJoinEqualRange range = left_cursor.getNextEqualRange(right_cursor);

        joinInequalsLeft<is_all>(left_block, left_columns, right_columns_to_add, right_columns, left_unequal_position, range.left_start);

        if (range.empty())
            break;

        if (left_unequal_position <= range.left_start)
            matched_rows += range.left_length;

        if constexpr (is_all)
        {
            right_block_info.setUsed(range.right_start, range.right_length);

            size_t max_rows = maxRangeRows(left_columns[0]->size(), max_joined_block_rows);

            if (!joinEquals<true>(left_block, r_columns_to_add, left_columns, right_columns, range, max_rows))
            {
                right_cursor.nextN(range.right_length);
                right_block_info.skip = right_cursor.position();
                left_key_tail = range.left_length;
                return false;
            }
        }
        else
        {
            joinEqualsAnyLeft(r_columns_to_add, right_columns, range);
        }

        right_cursor.nextN(range.right_length);

        /// Do not run over last left keys for ALL JOIN (cause of possible duplicates in next right block)
        if constexpr (is_all)
        {
            if (right_cursor.atEnd())
            {
                left_key_tail = range.left_length;
                break;
            }
        }
        left_cursor.nextN(range.left_length);
    }

    return true;
}

bool MergeJoin::allInnerJoin(MergeJoinCursor & left_cursor, const Block & left_block, RightBlockInfo & right_block_info,
                             MutableColumns & left_columns, MutableColumns & right_columns, size_t & left_key_tail, size_t & matched_rows)
{
    const Block & right_block = *right_block_info.block;
    MergeJoinCursor right_cursor(right_block, right_key_positions);
    left_cursor.setCompareNullability(right_cursor);

    auto r_columns_to_add = extractColumns(right_block, right_columns_to_add_positions);

    /// Set right cursor position in first continuation right block
    right_cursor.nextN(right_block_info.skip);
    right_block_info.skip = 0;

    while (!left_cursor.atEnd() && !right_cursor.atEnd())
    {
        size_t starting_position = left_cursor.position() + left_key_tail;
        left_key_tail = 0;
        MergeJoinEqualRange range = left_cursor.getNextEqualRange(right_cursor);

        if (range.empty())
            break;

        if (starting_position <= range.left_start)
            matched_rows += range.left_length;

        right_block_info.setUsed(range.right_start, range.right_length);

        size_t max_rows = maxRangeRows(left_columns[0]->size(), max_joined_block_rows);

        if (!joinEquals<true>(left_block, r_columns_to_add, left_columns, right_columns, range, max_rows))
        {
            right_cursor.nextN(range.right_length);
            right_block_info.skip = right_cursor.position();
            left_key_tail = range.left_length;
            return false;
        }

        right_cursor.nextN(range.right_length);

        /// Do not run over last left keys for ALL JOIN (cause of possible duplicates in next right block)
        if (right_cursor.atEnd())
        {
            left_key_tail = range.left_length;
            break;
        }
        left_cursor.nextN(range.left_length);
    }

    return true;
}

bool MergeJoin::semiLeftJoin(MergeJoinCursor & left_cursor, const Block & left_block, RightBlockInfo & right_block_info,
                             MutableColumns & left_columns, MutableColumns & right_columns, size_t & matched_rows)
{
    const Block & right_block = *right_block_info.block;
    MergeJoinCursor right_cursor(right_block, right_key_positions);
    left_cursor.setCompareNullability(right_cursor);

    auto r_columns_to_add = extractColumns(right_block, right_columns_to_add_positions);

    while (!left_cursor.atEnd() && !right_cursor.atEnd())
    {
        MergeJoinEqualRange range = left_cursor.getNextEqualRange(right_cursor);
        if (range.empty())
            break;

        /// The whole range MATCHED for the statistics, whatever gets emitted below.
        matched_rows += range.left_length;

        if (inner_any_used_flags)
        {
            /// INNER ANY: one output row per key.
            if (inner_any_used_flags->setUsedOnce</*use_flags=*/true>(
                    static_cast<UInt32>(right_block_info.block_number), range.right_start))
            {
                MergeJoinEqualRange one_row_range{range.left_start, range.right_start, /*left_length=*/1, /*right_length=*/1};
                joinEquals<false>(left_block, r_columns_to_add, left_columns, right_columns, one_row_range, 0);
            }
        }
        else
        {
            joinEquals<false>(left_block, r_columns_to_add, left_columns, right_columns, range, 0);
        }

        right_cursor.nextN(range.right_length);
        left_cursor.nextN(range.left_length);
    }

    return true;
}

void MergeJoin::changeLeftColumns(Block & block, MutableColumns && columns) const
{
    if (is_left && is_any_join)
        return;
    block.setColumns(std::move(columns));
}

void MergeJoin::addRightColumns(Block & block, MutableColumns && right_columns)
{
    /// The block holds only the left columns at this point, so this is the one choke point of
    /// every probe flavor (classic, ordered, the LEFT ANY column reuse, `extraBlock`).
    block.erase(left_positions_to_remove);

    for (size_t i = 0; i < right_columns_to_add.columns(); ++i)
    {
        const auto & column = right_columns_to_add.getByPosition(i);
        block.insert(ColumnWithTypeAndName{std::move(right_columns[i]), column.type, column.name});
    }
}

/// Split block into processed (result) and not processed. Not processed block would be joined next time.
template <bool is_all>
std::optional<MergeJoin::NotProcessed> MergeJoin::extraBlock(Block & processed, MutableColumns && left_columns, MutableColumns && right_columns,
                                    size_t left_position, size_t left_key_tail,
                                    size_t right_position, size_t right_block_number)
{
    std::optional<NotProcessed> not_processed;

    if constexpr (is_all)
    {
        not_processed = NotProcessed{{processed.cloneEmpty()}, left_position, left_key_tail, right_position, right_block_number};
        not_processed->block.swap(processed);

        changeLeftColumns(processed, std::move(left_columns));
        addRightColumns(processed, std::move(right_columns));
    }

    return not_processed;
}

template <bool in_memory>
size_t MergeJoin::rightBlocksCount() const
{
    if constexpr (!in_memory)
        return flushed_right_blocks.size();
    else
        return loaded_right_blocks.size();
}

template <bool in_memory>
std::shared_ptr<Block> MergeJoin::loadRightBlock(size_t pos) const
{
    if constexpr (!in_memory)
    {
        auto load_func = [&]() -> std::shared_ptr<Block>
        {
            auto input = flushed_right_blocks[pos].getReadStream();
            auto result = std::make_shared<Block>(input->read());
            if (Block eof_block = input->read(); !eof_block.empty())
            {
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected one block per file, got block {} in file {}",
                    eof_block.dumpStructure(), flushed_right_blocks[pos].getHolder()->describeFilePath());
            }
            return result;
        };

        return cached_right_blocks->getOrSet(pos, load_func).first;
    }
    else
        return loaded_right_blocks[pos];
}

void MergeJoin::initRightTableWriter()
{
    disk_writer = std::make_unique<SortedBlocksWriter>(size_limits, parameters->getTempDataOnDisk(),
                    right_sample_block, right_sort_description, max_rows_in_right_block, max_files_to_merge);
    /// `spillRightBlocksToDisk` switches to the writer before the first block arrives.
    if (!right_blocks.empty())
        disk_writer->addBlocks(right_blocks);
    right_blocks.clear();
}

void MergeJoin::spillRightBlocksToDisk()
{
    std::lock_guard lock(rwlock);

    if (!is_in_memory)
        return;

    initRightTableWriter();
    is_in_memory = false;
}

/// Stream from not joined earlier rows of the right table.
class NotJoinedMerge final : public NotJoinedBlocks::RightColumnsFiller
{
public:
    NotJoinedMerge(const MergeJoin & parent_, UInt64 max_block_size_)
        : parent(parent_), max_block_size(max_block_size_)
    {}

    Block getEmptyBlock() override { return parent.modifyRightBlock(parent.right_sample_block).cloneEmpty(); }

    size_t fillColumns(MutableColumns & columns_right) override
    {
        const RowBitmaps & bitmaps = *parent.used_rows_bitmap;
        size_t rows_added = 0;

        size_t blocks_count = parent.getRightBlocksCount();
        for (; block_number < blocks_count; ++block_number)
        {
            auto right_block = parent.getRightBlock(block_number);

            if (bitmaps.used(block_number))
            {
                IColumn::Filter not_used = bitmaps.getNotUsed(block_number);

                for (const auto & row : not_used)
                    if (row)
                        ++rows_added;

                for (size_t col = 0; col < columns_right.size(); ++col)
                {
                    /// TODO: IColumn::filteredInsertRangeFrom() ?
                    ColumnPtr portion = right_block->getByPosition(col).column->filter(not_used, 1);
                    columns_right[col]->insertRangeFrom(*portion, 0, portion->size());
                }
            }
            else
            {
                rows_added += right_block->rows();
                for (size_t col = 0; col < columns_right.size(); ++col)
                {
                    const IColumn & column = *right_block->getByPosition(col).column;
                    columns_right[col]->insertRangeFrom(column, 0, column.size());
                }
            }

            if (rows_added >= max_block_size)
            {
                ++block_number;
                break;
            }
        }

        return rows_added;
    }

private:
    const MergeJoin & parent;
    size_t max_block_size;
    size_t block_number = 0;
};


ChunksStreamPtr MergeJoin::getNonJoinedChunks(UInt64 max_block_size) const
{
    if (is_all_join && (is_right || is_full))
    {
        const Block result_sample_block = getResultHeader();
        const size_t left_columns_count = result_sample_block.columns() - right_columns_to_add.columns();
        auto non_joined = std::make_unique<NotJoinedMerge>(*this, max_block_size);
        return std::make_unique<NotJoinedBlocks>(std::move(non_joined), result_sample_block, left_columns_count, right_columns_to_add_positions);
    }
    return nullptr;
}

StepAnalysisReport MergeJoin::getAnalysisReport() const
{
    StepAnalysisReport report;

    const UInt64 left_rows = total_left_rows.load(std::memory_order_relaxed);
    const UInt64 matched_left = matched_left_rows.load(std::memory_order_relaxed);
    report.push_back({MetricGroupKey::Left, joinSideMetrics(left_rows, matched_left)});

    const std::optional<UInt64> matched_right
        = used_rows_bitmap ? std::optional<UInt64>(used_rows_bitmap->countUsed()) : std::nullopt;

    const bool in_memory = is_in_memory.load(std::memory_order_relaxed);
    MetricList right_metrics = joinSideMetrics(getTotalRowCount(), matched_right);
    right_metrics.emplace_back(MetricKey::Size, getTotalByteCount());
    right_metrics.emplace_back(MetricKey::Blocks, getRightBlocksCount());
    right_metrics.emplace_back(MetricKey::Storage, std::string(in_memory ? "in-memory" : "external"));
    if (!in_memory)
        right_metrics.emplace_back(MetricKey::Spilled, right_spilled_compressed_bytes);
    report.push_back({MetricGroupKey::Right, std::move(right_metrics)});

    MetricList build_metrics;
    build_metrics.emplace_back(MetricKey::SortTime, build_sort_time_ns);
    report.push_back({MetricGroupKey::Build, std::move(build_metrics)});

    MetricList probe_metrics;
    probe_metrics.emplace_back(MetricKey::SortTime, probe_sort_time_ns.load(std::memory_order_relaxed));
    report.push_back({MetricGroupKey::Probe, std::move(probe_metrics)});

    return report;
}

bool MergeJoin::hasConditionKey() const
{
    return left_condition || right_condition;
}

void MergeJoin::addConditionKey(Block & block, JoinTableSide side) const
{
    const bool is_left_side = side == JoinTableSide::Left;
    block.insert(makeConditionKey(
        block, is_left_side ? left_condition : right_condition, is_left_side ? left_condition_key_name : right_condition_key_name));
}

bool MergeJoin::isSupported(const JoinSpec & join_spec)
{
    /// `MergeJoin` matches rows on the equality keys only and never evaluates a mixed
    /// (cross-side non-equi) `ON` condition, so accepting one here would silently drop it.
    return !join_spec.mixed && join_spec.clauses.size() == 1 && isSupported(join_spec.kind, join_spec.strictness);
}

bool MergeJoin::isSupported(JoinKind kind, JoinStrictness strictness)
{
    bool is_any = (strictness == JoinStrictness::Any);
    bool is_all = (strictness == JoinStrictness::All);
    bool is_semi = (strictness == JoinStrictness::Semi);

    bool all_join = is_all && (isInner(kind) || isLeft(kind) || isRight(kind) || isFull(kind));
    bool special_left = isInnerOrLeft(kind) && (is_any || is_semi);

    return all_join || special_left;
}

MergeJoin::RightBlockInfo::RightBlockInfo(std::shared_ptr<Block> block_, size_t block_number_, size_t & skip_, RowBitmaps * bitmaps_)
    : block(block_)
    , block_number(block_number_)
    , skip(skip_)
    , bitmaps(bitmaps_)
{}

MergeJoin::RightBlockInfo::~RightBlockInfo()
{
    if (used_bitmap)
        bitmaps->applyOr(block_number, std::move(*used_bitmap));
}

void MergeJoin::RightBlockInfo::setUsed(size_t start, size_t length)
{
    if (bitmaps)
    {
        if (!used_bitmap)
            used_bitmap = std::make_unique<std::vector<bool>>(block->rows(), false);

        for (size_t i = 0; i < length; ++i)
            (*used_bitmap)[start + i] = true;
    }
}

}
