#include <Core/Block.h>
#include <gtest/gtest.h>

#include <Columns/ColumnsNumber.h>
#include <Processors/Sources/BlocksListSource.h>
#include <Processors/Transforms/CheckSortedTransform.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/Pipe.h>
#include <DataTypes/DataTypesNumber.h>


using namespace DB;


static SortDescription getSortDescription(const std::vector<std::string> & column_names)
{
    SortDescription descr;
    for (const auto & column : column_names)
    {
        descr.emplace_back(column, 1, 1);
    }
    return descr;
}

static Block getSortedBlockWithSize(
    const std::vector<std::string> & columns,
    size_t rows, size_t stride, size_t start)
{
    ColumnsWithTypeAndName cols;
    size_t size_of_row_in_bytes = columns.size() * sizeof(UInt64);
    for (size_t i = 0; i * sizeof(UInt64) < size_of_row_in_bytes; ++i)
    {
        auto column = ColumnUInt64::create(rows, 0);
        for (size_t j = 0; j < rows; ++j)
        {
            column->getElement(j) = start;
            start += stride;
        }
        cols.emplace_back(std::move(column), DB::make_intrusive<DataTypeUInt64>(), columns[i]);
    }
    return Block(cols);
}


static Block getUnSortedBlockWithSize(const std::vector<std::string> & columns, size_t rows, size_t stride, size_t start, size_t bad_row, size_t bad_column, size_t bad_value)
{
    ColumnsWithTypeAndName cols;
    size_t size_of_row_in_bytes = columns.size() * sizeof(UInt64);
    for (size_t i = 0; i * sizeof(UInt64) < size_of_row_in_bytes; ++i)
    {
        auto column = ColumnUInt64::create(rows, 0);
        for (size_t j = 0; j < rows; ++j)
        {
            if (bad_row == j && bad_column == i)
                column->getElement(j) = bad_value;
            else if (i < bad_column)
                column->getElement(j) = 0;
            else
                column->getElement(j) = start;

            start += stride;
        }
        cols.emplace_back(std::move(column), DB::make_intrusive<DataTypeUInt64>(), columns[i]);
    }
    return Block(cols);
}

static Block getEqualValuesBlockWithSize(
    const std::vector<std::string> & columns, size_t rows)
{
    ColumnsWithTypeAndName cols;
    size_t size_of_row_in_bytes = columns.size() * sizeof(UInt64);
    for (size_t i = 0; i * sizeof(UInt64) < size_of_row_in_bytes; ++i)
    {
        auto column = ColumnUInt64::create(rows, 0);
        for (size_t j = 0; j < rows; ++j)
            column->getElement(j) = 0;

        cols.emplace_back(std::move(column), DB::make_intrusive<DataTypeUInt64>(), columns[i]);
    }
    return Block(cols);
}


TEST(CheckSortedTransform, CheckGoodCase)
{
    std::vector<std::string> key_columns{"K1", "K2", "K3"};
    auto sort_description = getSortDescription(key_columns);

    BlocksList blocks;
    for (size_t i = 0; i < 3; ++i)
        blocks.push_back(getSortedBlockWithSize(key_columns, 10, 1, i * 10));

    Pipe pipe(std::make_shared<BlocksListSource>(std::move(blocks)));
    pipe.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<CheckSortedTransform>(header, bindSortDescription(sort_description, *header));
    });

    QueryPipeline pipeline(std::move(pipe));

    PullingPipelineExecutor executor(pipeline);

    Chunk chunk;
    EXPECT_NO_THROW(executor.pull(chunk));
    EXPECT_NO_THROW(executor.pull(chunk));
    EXPECT_NO_THROW(executor.pull(chunk));
    EXPECT_FALSE(executor.pull(chunk));
}

TEST(CheckSortedTransform, CheckBadLastRow)
{
    std::vector<std::string> key_columns{"K1", "K2", "K3"};
    auto sort_description = getSortDescription(key_columns);
    BlocksList blocks;
    blocks.push_back(getSortedBlockWithSize(key_columns, 100, 1, 100));
    blocks.push_back(getSortedBlockWithSize(key_columns, 100, 1, 200));
    blocks.push_back(getSortedBlockWithSize(key_columns, 100, 1, 0));
    blocks.push_back(getSortedBlockWithSize(key_columns, 100, 1, 300));

    Pipe pipe(std::make_shared<BlocksListSource>(std::move(blocks)));
    pipe.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<CheckSortedTransform>(header, bindSortDescription(sort_description, *header));
    });

    QueryPipeline pipeline(std::move(pipe));

    PullingPipelineExecutor executor(pipeline);

    Chunk chunk;
    EXPECT_NO_THROW(executor.pull(chunk));
    EXPECT_NO_THROW(executor.pull(chunk));

#ifndef DEBUG_OR_SANITIZER_BUILD
    EXPECT_THROW(executor.pull(chunk), DB::Exception);
#endif
}


TEST(CheckSortedTransform, CheckUnsortedBlock1)
{
    std::vector<std::string> key_columns{"K1", "K2", "K3"};
    auto sort_description = getSortDescription(key_columns);
    BlocksList blocks;
    blocks.push_back(getUnSortedBlockWithSize(key_columns, 100, 1, 0, 5, 1, 77));

    Pipe pipe(std::make_shared<BlocksListSource>(std::move(blocks)));
    pipe.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<CheckSortedTransform>(header, bindSortDescription(sort_description, *header));
    });

    QueryPipeline pipeline(std::move(pipe));

    PullingPipelineExecutor executor(pipeline);

    Chunk chunk;

#ifndef DEBUG_OR_SANITIZER_BUILD
    EXPECT_THROW(executor.pull(chunk), DB::Exception);
#endif
}

TEST(CheckSortedTransform, CheckUnsortedBlock2)
{
    std::vector<std::string> key_columns{"K1", "K2", "K3"};
    auto sort_description = getSortDescription(key_columns);
    BlocksList blocks;
    blocks.push_back(getUnSortedBlockWithSize(key_columns, 100, 1, 0, 99, 2, 77));

    Pipe pipe(std::make_shared<BlocksListSource>(std::move(blocks)));
    pipe.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<CheckSortedTransform>(header, bindSortDescription(sort_description, *header));
    });

    QueryPipeline pipeline(std::move(pipe));

    PullingPipelineExecutor executor(pipeline);

    Chunk chunk;
#ifndef DEBUG_OR_SANITIZER_BUILD
    EXPECT_THROW(executor.pull(chunk), DB::Exception);
#endif
}

TEST(CheckSortedTransform, CheckUnsortedBlock3)
{
    std::vector<std::string> key_columns{"K1", "K2", "K3"};
    auto sort_description = getSortDescription(key_columns);
    BlocksList blocks;
    blocks.push_back(getUnSortedBlockWithSize(key_columns, 100, 1, 0, 50, 0, 77));

    Pipe pipe(std::make_shared<BlocksListSource>(std::move(blocks)));
    pipe.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<CheckSortedTransform>(header, bindSortDescription(sort_description, *header));
    });

    QueryPipeline pipeline(std::move(pipe));

    PullingPipelineExecutor executor(pipeline);

    Chunk chunk;
#ifndef DEBUG_OR_SANITIZER_BUILD
    EXPECT_THROW(executor.pull(chunk), DB::Exception);
#endif
}

TEST(CheckSortedTransform, CheckGoodCaseSingleColumn)
{
    std::vector<std::string> key_columns{"K1"};
    auto sort_description = getSortDescription(key_columns);
    BlocksList blocks;
    blocks.push_back(getSortedBlockWithSize(key_columns, 10, 1, 0));
    blocks.push_back(getSortedBlockWithSize(key_columns, 10, 0, 10));
    blocks.push_back(getSortedBlockWithSize(key_columns, 10, 1, 10));

    Pipe pipe(std::make_shared<BlocksListSource>(std::move(blocks)));
    pipe.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<CheckSortedTransform>(header, bindSortDescription(sort_description, *header));
    });

    QueryPipeline pipeline(std::move(pipe));

    PullingPipelineExecutor executor(pipeline);

    Chunk chunk;
    for (size_t i = 0; i < 3; ++i)
        EXPECT_NO_THROW(executor.pull(chunk));
}

TEST(CheckSortedTransform, CheckUnsortedBlockSingleColumn)
{
    std::vector<std::string> key_columns{"K1"};
    auto sort_description = getSortDescription(key_columns);
    BlocksList blocks;
    for (const auto & values : std::vector<std::vector<UInt64>>{{0, 1}, {2, 3, 1}})
    {
        auto column = ColumnUInt64::create();
        for (const UInt64 value : values)
            column->insertValue(value);
        blocks.push_back(Block({ColumnWithTypeAndName(std::move(column), DB::make_intrusive<DataTypeUInt64>(), key_columns[0])}));
    }

    Pipe pipe(std::make_shared<BlocksListSource>(std::move(blocks)));
    pipe.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<CheckSortedTransform>(header, bindSortDescription(sort_description, *header));
    });

    QueryPipeline pipeline(std::move(pipe));

    PullingPipelineExecutor executor(pipeline);

    Chunk chunk;
    EXPECT_TRUE(executor.pull(chunk));
#ifndef DEBUG_OR_SANITIZER_BUILD
    try
    {
        executor.pull(chunk);
        FAIL() << "The sort order violation was not detected";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_NE(e.message().find("Chunk 1, rows read 5."), std::string::npos) << e.message();
    }
#endif
}

TEST(CheckSortedTransform, CheckEqualBlock)
{
    std::vector<std::string> key_columns{"K1", "K2", "K3"};
    auto sort_description = getSortDescription(key_columns);
    BlocksList blocks;
    blocks.push_back(getEqualValuesBlockWithSize(key_columns, 100));
    blocks.push_back(getEqualValuesBlockWithSize(key_columns, 10));
    blocks.push_back(getEqualValuesBlockWithSize(key_columns, 1));

    Pipe pipe(std::make_shared<BlocksListSource>(std::move(blocks)));
    pipe.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<CheckSortedTransform>(header, bindSortDescription(sort_description, *header));
    });

    QueryPipeline pipeline(std::move(pipe));

    PullingPipelineExecutor executor(pipeline);

    Chunk chunk;
    EXPECT_NO_THROW(executor.pull(chunk));
    EXPECT_NO_THROW(executor.pull(chunk));
    EXPECT_NO_THROW(executor.pull(chunk));
}
