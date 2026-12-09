#include <gtest/gtest.h>

#include <Columns/ColumnString.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeString.h>
#include <Processors/Transforms/ChunkCoalescer.h>

using namespace DB;

namespace
{

Chunk makeChunk(size_t rows, size_t row_bytes)
{
    auto column = ColumnString::create();
    const String value(row_bytes, 'x');
    for (size_t row = 0; row < rows; ++row)
        column->insertData(value.data(), value.size());
    Columns columns;
    columns.push_back(std::move(column));
    return Chunk(std::move(columns), rows);
}

}

/// Wide rows are due once they reach the bytes of the target, long before its rows. Without a bound on the
/// bytes, the same rows wait for the rows of the target.
TEST(ChunkCoalescer, ReleasesWideRowsByBytes)
{
    const Block header{{ColumnString::create(), std::make_shared<DataTypeString>(), "s"}};
    ChunkCoalescer coalescer(header, {.rows = 1000, .bytes = 10000});
    EXPECT_FALSE(coalescer.add(makeChunk(2, 1000), 2));
    EXPECT_TRUE(coalescer.add(makeChunk(8, 1000), 8));
    EXPECT_EQ(coalescer.release().getNumRows(), 10);

    ChunkCoalescer rows_only(header, {.rows = 1000});
    EXPECT_FALSE(rows_only.add(makeChunk(10, 1000), 10));
}
