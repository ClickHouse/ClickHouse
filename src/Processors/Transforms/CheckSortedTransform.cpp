#include <Processors/Transforms/CheckSortedTransform.h>
#include <Columns/IColumn.h>
#include <Common/FailPoint.h>
#include <Common/FieldVisitorDump.h>
#include <Common/InlinedVectorWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Core/SortDescription.h>


namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

namespace FailPoints
{
extern const char check_sorted_transform_pause[];
extern const char check_sorted_transform_after_loop_pause[];
}

CheckSortedTransform::CheckSortedTransform(SharedHeader header, const SortDescription & sort_description)
    : ISimpleTransform(header, header, true)
{
    for (const auto & column_description : sort_description)
        sort_description_map.emplace_back(column_description, header->getPositionByName(column_description.column_name));
}

void CheckSortedTransform::transform(Chunk & chunk)
{
    size_t num_rows = chunk.getNumRows();
    if (num_rows == 0)
        return;

    auto check = [this](const Columns & left, size_t left_index, const Columns & right, size_t right_index)
    {
        for (const auto & elem : sort_description_map)
        {
            size_t column_number = elem.column_number;

            const IColumn * left_col = left[column_number].get();
            const IColumn * right_col = right[column_number].get();

            int res = elem.base.direction * left_col->compareAt(left_index, right_index, *right_col, elem.base.nulls_direction);
            if (res < 0)
            {
                return;
            }
            if (res > 0)
            {
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Sort order of blocks violated for column number {}, left: {}, right: {}. Chunk {}, rows read {}.{}",
                    column_number,
                    applyVisitor(FieldVisitorDump(), (*left_col)[left_index]),
                    applyVisitor(FieldVisitorDump(), (*right_col)[right_index]),
                    chunk_num,
                    rows_read,
                    description.empty() ? String() : fmt::format(" ({})", description));
            }
        }
    };

    /// ColumnVector tries to cast the rhs column to the same type (ColumnVector) in compareAt method.
    /// And it doesn't care about the possible incompatibilities in data types
    /// (for example in case when the right column is ColumnSparse)
    removeSpecialColumnRepresentations(chunk);

    const auto & chunk_columns = chunk.getColumns();

    ++rows_read;

    if (isCancelled())
    {
        LOG_TEST(getLogger("CheckSortedTransform"), "Cancelled before processing chunk");
        stopReading();
        chunk.clear();
        return;
    }

    FailPointInjection::pauseFailPoint(FailPoints::check_sorted_transform_pause);

    if (!last_row.empty())
        check(last_row, 0, chunk_columns, 0);

    struct KeyColumn
    {
        const IColumn * column;
        int direction;
        int nulls_direction;
    };
    InlinedVectorWithMemoryTracking<KeyColumn, 4> key_columns;
    for (const auto & elem : sort_description_map)
        key_columns.push_back({chunk_columns[elem.column_number].get(), elem.base.direction, elem.base.nulls_direction});

    for (size_t i = 1; i < num_rows; ++i)
    {
        /// Poll cancellation periodically rather than on every row: `isCancelled` is an atomic
        /// load, and the row loop can run over millions of rows (e.g. a mutation on a table with
        /// an empty sorting key, where `key_columns` is empty). Checking per row shows up as a
        /// measurable slowdown, while polling every 4096 rows keeps a long chunk interruptible.
        if ((i & 0xFFF) == 0 && isCancelled())
        {
            LOG_TEST(getLogger("CheckSortedTransform"), "Cancelled during row processing");
            stopReading();
            chunk.clear();
            return;
        }
        for (const auto & key : key_columns)
        {
            int res = key.direction * key.column->compareAt(i - 1, i, *key.column, key.nulls_direction);
            if (res < 0)
                break;
            if (res > 0)
            {
                rows_read += i;
                check(chunk_columns, i - 1, chunk_columns, i);
            }
        }
    }
    rows_read += num_rows - 1;

    last_row.clear();
    for (const auto & chunk_column : chunk_columns)
    {
        auto column = chunk_column->cloneEmpty();
        column->insertFrom(*chunk_column, num_rows - 1);
        last_row.emplace_back(std::move(column));
    }

    FailPointInjection::pauseFailPoint(FailPoints::check_sorted_transform_after_loop_pause);

    if (isCancelled())
    {
        LOG_TEST(getLogger("CheckSortedTransform"), "Cancelled after processing chunk");
        stopReading();
        chunk.clear();
        return;
    }

    ++chunk_num;
}

}
