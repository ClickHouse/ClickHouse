#include <gtest/gtest.h>

#include <Columns/ColumnVector.h>
#include <Common/ColumnsHashing/DirectIndex.h>

#include <map>

using namespace DB;
using ColumnsHashing::DirectIndex;
using ColumnsHashing::DirectIndexStats;

namespace
{

constexpr size_t rows = 10000;
constexpr size_t row_begin = 100;
constexpr UInt64 max_cells = 65536;

template <typename T, typename F>
ColumnPtr makeColumn(F && value)
{
    auto column = ColumnVector<T>::create();
    for (size_t row = 0; row < rows; ++row)
        column->insertValue(static_cast<T>(value(row)));
    return column;
}

template <typename F>
bool build(DirectIndex & index, DirectIndexStats & stats, F && first_key, bool count_rows = true)
{
    const auto a = makeColumn<Int32>(std::forward<F>(first_key));
    const auto b = makeColumn<UInt8>([](size_t row) { return row % 7; });
    return index.build({a.get(), b.get()}, row_begin, rows, max_cells, count_rows, stats);
}

}

/// A stateless test cannot tell whether a block was indexed: the results are the same.
TEST(DirectIndex, IndexesRowsByKeys)
{
    const auto key_of_row = [](size_t row)
    {
        return std::pair{static_cast<Int32>(row / 64 % 10) - 5, static_cast<UInt32>(4000000000 + row % 3)};
    };
    const auto a = makeColumn<Int32>([&](size_t row) { return key_of_row(row).first; });
    const auto b = makeColumn<IPv4>([&](size_t row) { return key_of_row(row).second; });

    std::map<std::pair<Int32, UInt32>, std::pair<size_t, size_t>> expected; /// first row and rows by key
    for (size_t row = row_begin; row < rows; ++row)
        ++expected.try_emplace(key_of_row(row), row, 0).first->second.second;

    for (const bool count_rows : {true, false})
    {
        DirectIndex index;
        DirectIndexStats stats;
        ASSERT_TRUE(index.build({a.get(), b.get()}, row_begin, rows, max_cells, count_rows, stats));
        EXPECT_EQ(index.numCells(), 30);
        ASSERT_EQ(index.usedCells().size(), expected.size());

        size_t previous_first_row = 0;
        for (const UInt32 cell : index.usedCells())
        {
            const size_t first_row = index.firstRowOfCell(cell);
            EXPECT_GT(first_row, previous_first_row);
            previous_first_row = first_row;

            const auto & [expected_first_row, expected_rows] = expected.at(key_of_row(first_row));
            EXPECT_EQ(first_row, expected_first_row);
            if (count_rows)
                EXPECT_EQ(index.rowsOfCell(cell), expected_rows);
        }
        for (size_t row = row_begin; row < rows; ++row)
            ASSERT_EQ(key_of_row(index.firstRowOfCell(index.cellOfRow(row))), key_of_row(row));
    }
}

TEST(DirectIndex, RefusesBlocksThatDoNotQualify)
{
    DirectIndex index;
    DirectIndexStats stats;
    const auto narrow = [](size_t row) { return row % 10; };
    const auto wide = [](size_t row) { return row % 2 * max_cells; };
    const auto rare = [](size_t row) { return row / 8; };

    EXPECT_FALSE(build(index, stats, wide));
    EXPECT_FALSE(build(index, stats, rare));
    EXPECT_FALSE(build(index, stats, rare, /*count_rows=*/false));
    EXPECT_EQ(stats.failed_blocks, 3);

    const auto floats = makeColumn<Float32>(narrow);
    EXPECT_FALSE(index.build({floats.get()}, row_begin, rows, max_cells, /*count_rows=*/true, stats));

    EXPECT_TRUE(build(index, stats, narrow));
    EXPECT_EQ(stats.failed_blocks, 0);

    /// After 8 refused blocks in a row, only one block in 64 is tried.
    for (size_t i = 0; i < 8; ++i)
        EXPECT_FALSE(build(index, stats, rare));
    size_t skipped = 0;
    while (!build(index, stats, narrow))
        ++skipped;
    EXPECT_EQ(skipped, 63);
}
