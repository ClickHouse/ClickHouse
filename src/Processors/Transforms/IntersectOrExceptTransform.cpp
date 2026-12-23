#include <Columns/replaceNegativeZeros.h>
#include <Processors/Port.h>
#include <Processors/Transforms/IntersectOrExceptTransform.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/IndexedBlockView.h>

#include <algorithm>
#include <Common/FailPoint.h>

namespace DB
{

namespace FailPoints
{
extern const char intersect_or_except_transform_pause[];
extern const char intersect_or_except_transform_counts_pause[];
}

/// After visitor is applied, ASTSelectIntersectExcept always has two child nodes.
IntersectOrExceptTransform::IntersectOrExceptTransform(SharedHeader header_, Operator operator_)
    : IProcessor(InputPorts(2, header_), {header_})
    , current_operator(operator_)
{
}


IntersectOrExceptTransform::Status IntersectOrExceptTransform::prepare()
{
    auto & output = outputs.front();

    if (output.isFinished())
    {
        for (auto & in : inputs)
            in.close();

        return Status::Finished;
    }

    if (!output.canPush())
    {
        for (auto & input : inputs)
            input.setNotNeeded();

        return Status::PortFull;
    }

    if (current_output_chunk)
    {
        output.push(std::move(current_output_chunk));
    }

    if (!has_input)
    {
        while (true)
        {
            if (stage == Stage::ReadLeftInput)
            {
                auto & input = inputs.front();

                if (input.isFinished())
                {
                    inputs.back().close();
                    output.finish();
                    return Status::Finished;
                }

                input.setNeeded();
                if (!input.hasData())
                    return Status::NeedData;

                current_input_chunk = input.pull();
                has_input = true;
                break;
            }

            if (stage == Stage::ReadRightInput)
            {
                auto & input = inputs.back();

                if (input.isFinished())
                {
                    if (isIntersectOperator() && !has_right_input_rows)
                    {
                        inputs.front().close();
                        output.finish();
                        return Status::Finished;
                    }

                    stage = Stage::ReadRemainingLeftInput;
                    continue;
                }

                input.setNeeded();
                if (!input.hasData())
                    return Status::NeedData;

                current_input_chunk = input.pull();
                has_input = true;
                break;
            }

            if (has_left_input_chunk)
            {
                current_input_chunk = std::move(left_input_chunk);
                has_left_input_chunk = false;
                has_input = true;
                break;
            }

            auto & input = inputs.front();

            if (input.isFinished())
            {
                output.finish();
                return Status::Finished;
            }

            input.setNeeded();
            if (!input.hasData())
                return Status::NeedData;

            current_input_chunk = input.pull();
            has_input = true;
            break;
        }
    }

    return Status::Ready;
}


void IntersectOrExceptTransform::work()
{
    if (stage == Stage::ReadLeftInput)
    {
        if (current_input_chunk.hasRows())
        {
            left_input_chunk = std::move(current_input_chunk);
            has_left_input_chunk = true;
            stage = Stage::ReadRightInput;
        }
    }
    else if (stage == Stage::ReadRightInput)
    {
        has_right_input_rows |= current_input_chunk.hasRows();
        accumulate(std::move(current_input_chunk));
    }
    else
    {
        filter(current_input_chunk);
        current_output_chunk = std::move(current_input_chunk);
    }

    has_input = false;
}


template <typename Method>
void IntersectOrExceptTransform::addToCounts(
    Method & method, const ColumnRawPtrs & columns, size_t rows, CountingSetVariants & variants) const
{
    typename Method::State state(columns, key_sizes, nullptr);

    for (size_t i = 0; i < rows; ++i)
    {
        if ((i & 0xFFF) == 0)
        {
            if (i > 0) [[unlikely]]
                FailPointInjection::pauseFailPoint(FailPoints::intersect_or_except_transform_counts_pause);
            if (isCancelled())
                return;
        }

        ++state.emplaceKey(method.data, i, variants.string_pool).getMapped();
    }
}


template <typename Method>
size_t IntersectOrExceptTransform::filterWithCounts(
    Method & method, const ColumnRawPtrs & columns, IColumn::Filter & filter, size_t rows, CountingSetVariants & variants) const
{
    typename Method::State state(columns, key_sizes, nullptr);
    const bool is_except = (current_operator == Operator::EXCEPT_ALL);
    size_t new_rows_num = 0;

    for (size_t i = 0; i < rows; ++i)
    {
        if ((i & 0xFFF) == 0 && isCancelled())
        {
            std::fill(filter.begin() + i, filter.end(), 0);
            return new_rows_num;
        }

        auto find_result = state.findKey(method.data, i, variants.string_pool);

        /// A remaining right-side occurrence of this row.
        bool matched = find_result.isFound() && find_result.getMapped() > 0;
        if (matched)
            --find_result.getMapped();

        /// EXCEPT ALL keeps unmatched rows; INTERSECT ALL keeps matched rows.
        filter[i] = matched != is_except;

        if (filter[i])
            ++new_rows_num;
    }
    return new_rows_num;
}


template <typename Method>
void IntersectOrExceptTransform::addToSet(Method & method, const ColumnRawPtrs & columns, size_t rows, SetVariants & variants) const
{
    chassert(!isAllOperator(), "addToSet must only be used for DISTINCT operators");

    typename Method::State state(columns, key_sizes, nullptr);

    for (size_t i = 0; i < rows; ++i)
    {
        if ((i & 0xFFF) == 0)
        {
            if (i > 0) [[unlikely]]
                FailPointInjection::pauseFailPoint(FailPoints::intersect_or_except_transform_pause);
            if (isCancelled())
                return;
        }

        state.emplaceKey(method.data, i, variants.string_pool);
    }
}


template <typename Method>
size_t IntersectOrExceptTransform::buildFilter(
    Method & method, const ColumnRawPtrs & columns, IColumn::Filter & filter, size_t rows, SetVariants & variants) const
{
    /// ALL operators use the counting path, so only DISTINCT operators reach here; the branch
    /// below therefore only needs to distinguish EXCEPT_DISTINCT from INTERSECT_DISTINCT.
    chassert(!isAllOperator(), "buildFilter must only be used for DISTINCT operators");

    typename Method::State state(columns, key_sizes, nullptr);
    size_t new_rows_num = 0;

    for (size_t i = 0; i < rows; ++i)
    {
        if ((i & 0xFFF) == 0 && isCancelled())
        {
            std::fill(filter.begin() + i, filter.end(), 0);
            return new_rows_num;
        }

        auto find_result = state.findKey(method.data, i, variants.string_pool);
        filter[i] = (current_operator == ASTSelectIntersectExceptQuery::Operator::EXCEPT_DISTINCT)
            ? !find_result.isFound()
            : find_result.isFound();
        if (filter[i])
            ++new_rows_num;
    }
    return new_rows_num;
}


namespace
{

/// Each key is an entire row. We can probe by position only if all columns
/// share one mapping. Both insertion and probing visit every returned position,
/// so exclude unused values from a shared dictionary.
std::optional<IndexedValues> findChunkValues(const Chunk & chunk)
{
    const Columns & columns = chunk.getColumns();
    auto values = IndexedBlockView(columns).findReferencedValues(0, columns.size());
    if (values)
    {
        for (auto & column : values->values)
            column = removeSpecialRepresentations(column);
    }
    return values;
}

}

void IntersectOrExceptTransform::accumulate(Chunk chunk)
{
    /// Repeated rows do not change membership in a set. The `ALL` variants need
    /// the number of occurrences, so they must process every row.
    if (!isAllOperator())
    {
        if (auto values = findChunkValues(chunk))
        {
            const size_t num_values = values->values.front()->size();
            chunk.setColumns(std::move(values->values), num_values);
        }
    }

    removeSpecialColumnRepresentations(chunk);

    auto num_rows = chunk.getNumRows();
    auto columns = chunk.detachColumns();

    ColumnRawPtrs column_ptrs;
    column_ptrs.reserve(columns.size());

    for (auto & column : columns)
    {
        /// Hash methods expect non-const columns.
        column = column->convertToFullColumnIfConst();
        column_ptrs.emplace_back(column.get());
    }

    /// Hash tables compare floating point keys bitwise, but `-0.` is equal to `0.`.
    Columns normalized_columns;
    replaceNegativeZeros(column_ptrs, normalized_columns);

    if (isAllOperator())
    {
        /// For ALL variants, track right-side occurrence counts keyed on the real row value.
        if (!counts_data)
            counts_data.emplace();
        if (counts_data->empty())
            counts_data->init(CountingSetVariants::chooseMethod(column_ptrs, key_sizes));

        auto & variants = *counts_data;
        variants.callOnMethod([&](auto & method) { addToCounts(method, column_ptrs, num_rows, variants); });

        return;
    }

    if (!data)
        data.emplace();

    if (data->empty())
        data->init(SetVariants::chooseMethod(column_ptrs, key_sizes));

    auto & data_set = *data;
    data_set.callOnMethod([&](auto & method) { addToSet(method, column_ptrs, num_rows, data_set); });
}


void IntersectOrExceptTransform::filter(Chunk & chunk)
{
    /// With `DISTINCT`, rows sharing a position have the same membership result.
    /// With `ALL`, an earlier match can consume the last copy of a key.
    if (!isAllOperator())
    {
        if (auto values = findChunkValues(chunk))
        {
            filterByValues(chunk, *values);
            return;
        }
    }

    removeSpecialColumnRepresentations(chunk);

    auto num_rows = chunk.getNumRows();
    auto columns = chunk.detachColumns();

    ColumnRawPtrs column_ptrs;
    column_ptrs.reserve(columns.size());

    for (auto & column : columns)
    {
        /// Hash methods expect non-const columns.
        column = column->convertToFullColumnIfConst();
        column_ptrs.emplace_back(column.get());
    }

    /// Hash tables compare floating point keys bitwise, but `-0.` is equal to `0.`.
    Columns normalized_columns;
    replaceNegativeZeros(column_ptrs, normalized_columns);

    size_t new_rows_num = 0;
    IColumn::Filter row_filter(num_rows);

    if (isAllOperator())
    {
        if (!counts_data)
            counts_data.emplace();
        if (counts_data->empty())
            counts_data->init(CountingSetVariants::chooseMethod(column_ptrs, key_sizes));

        auto & variants = *counts_data;
        new_rows_num = variants.callOnMethod(
            [&](auto & method) { return filterWithCounts(method, column_ptrs, row_filter, num_rows, variants); });
    }
    else
    {
        if (!data)
            data.emplace();

        if (data->empty())
            data->init(SetVariants::chooseMethod(column_ptrs, key_sizes));

        auto & data_set = *data;
        new_rows_num = data_set.callOnMethod(
            [&](auto & method) { return buildFilter(method, column_ptrs, row_filter, num_rows, data_set); });
    }

    if (!new_rows_num)
        return;

    for (auto & column : columns)
        column = column->filter(row_filter, -1);

    chunk.setColumns(std::move(columns), new_rows_num);
}

void IntersectOrExceptTransform::filterByValues(Chunk & chunk, const IndexedValues & values)
{
    const size_t num_rows = chunk.getNumRows();
    const size_t num_values = values.values.front()->size();

    auto value_ptrs = getRawColumnPointers(values.values);
    Columns normalized_columns;
    replaceNegativeZeros(value_ptrs, normalized_columns);

    if (!data)
        data.emplace();
    if (data->empty())
        data->init(SetVariants::chooseMethod(value_ptrs, key_sizes));

    IColumn::Filter value_filter(num_values);
    auto & data_set = *data;
    data_set.callOnMethod([&](auto & method) { buildFilter(method, value_ptrs, value_filter, num_values, data_set); });

    IColumn::Filter row_filter(num_rows);
    size_t new_rows_num = 0;
    values.indexes.visitIndexes([&](const auto & indexes)
    {
        for (size_t row = 0; row < num_rows; ++row)
        {
            row_filter[row] = value_filter[indexes[row]];
            new_rows_num += row_filter[row];
        }
    });
    if (!new_rows_num)
    {
        chunk.clear();
        return;
    }

    chunk.filter(row_filter, new_rows_num);
}

}
