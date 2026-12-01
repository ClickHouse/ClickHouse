#include <gtest/gtest.h>

#include <Columns/ColumnsNumber.h>
#include <Core/BlockMissingValues.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/SharedThreadPools.h>
#include <Processors/Formats/Impl/ParallelParsingInputFormat.h>

#include <fmt/format.h>

#include <string_view>
#include <vector>

using namespace DB;

/// `ParallelParsingInputFormat` keeps a missing values mask for each chunk. When the inner format has no mask,
/// it makes an empty mask with one entry for each column of the chunk.

namespace
{

constexpr size_t ROWS = 3;

Block makeHeader(size_t num_columns)
{
    ColumnsWithTypeAndName columns;
    for (size_t i = 0; i < num_columns; ++i)
        columns.emplace_back(ColumnUInt8::create(), std::make_shared<DataTypeUInt8>(), fmt::format("c{}", i));
    return Block(std::move(columns));
}

/// Reads the whole segment and returns one chunk. It has a missing values mask only when `has_mask` is set.
class OneChunkInputFormat final : public IInputFormat
{
public:
    OneChunkInputFormat(const Block & header, ReadBuffer & in_, bool has_mask_)
        : IInputFormat(std::make_shared<const Block>(header), &in_)
        , has_mask(has_mask_)
        , mask(header.columns())
    {
    }

    String getName() const override { return "OneChunkInputFormat"; }

    Chunk read() override
    {
        if (in->eof())
            return {};
        in->ignoreAll();

        Columns columns;
        for (size_t i = 0; i < getPort().getHeader().columns(); ++i)
            columns.emplace_back(ColumnUInt8::create(ROWS));
        return Chunk(std::move(columns), ROWS);
    }

    const BlockMissingValues * getMissingValues() const override { return has_mask ? &mask : nullptr; }

private:
    const bool has_mask;
    BlockMissingValues mask;
};

struct Case
{
    std::string_view description;
    size_t num_columns;
    bool inner_format_has_mask;
    std::string_view input;
    /// Does the format return a chunk.
    bool expected_chunk;
    /// The number of columns in the mask after the read.
    size_t expected_mask_columns;
};

void runCase(const Case & c)
{
    SCOPED_TRACE(fmt::format("{}: {} columns, inner mask {}", c.description, c.num_columns, c.inner_format_has_mask));

    Block header = makeHeader(c.num_columns);
    ReadBufferFromString in(c.input);

    /// The whole input is one segment.
    auto segmentation_engine_creator = [](const FormatSettings &) -> FormatFactory::FileSegmentationEngine
    {
        return [](ReadBuffer & buf, Memory<Allocator<false>> & memory, size_t, size_t) -> std::pair<bool, size_t>
        {
            if (!buf.eof())
                saveUpToPosition(buf, memory, buf.buffer().end());
            return {false, 1};
        };
    };

    ParallelParsingInputFormat::Params params{
        in,
        header,
        [&](ReadBuffer & segment) -> InputFormatPtr
        {
            return std::make_shared<OneChunkInputFormat>(header, segment, c.inner_format_has_mask);
        },
        segmentation_engine_creator,
        "OneChunk",
        FormatSettings{},
        /* max_threads */ 1,
        /* min_chunk_bytes */ 1,
        /* max_block_size */ 1024,
        /* is_server */ false};

    ParallelParsingInputFormat format(params);
    /// `read` is public only in the base class.
    IInputFormat & base = format;
    Chunk chunk = base.read();

    ASSERT_EQ(static_cast<bool>(chunk), c.expected_chunk);
    if (chunk)
    {
        EXPECT_EQ(chunk.getNumColumns(), c.num_columns);
        EXPECT_EQ(chunk.getNumRows(), ROWS);
    }

    const BlockMissingValues * mask = format.getMissingValues();
    ASSERT_NE(mask, nullptr);
    EXPECT_EQ(mask->getNumColumns(), c.expected_mask_columns);
    EXPECT_TRUE(mask->empty());
}

}

TEST(ParallelParsingInputFormat, MissingValuesMaskHasOneEntryForEachColumn)
{
    getFormatParsingThreadPool().initializeWithDefaultSettingsIfNotInitialized();

    const std::vector<Case> cases = {
        /// positive
        {"inner format has a mask", 2, true, "data", true, 2},
        {"inner format has no mask", 2, false, "data", true, 2},
        /// negative
        {"empty input, no chunk, the mask keeps the header size", 2, false, "", false, 2},
        /// boundary
        {"no mask, one column", 1, false, "data", true, 1},
        /// corner
        {"no mask, many columns", 50, false, "data", true, 50},
    };

    for (const auto & c : cases)
        runCase(c);
}
