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
        columns.emplace_back(ColumnUInt8::create(), DB::make_intrusive<DataTypeUInt8>(), fmt::format("c{}", i));
    return Block(std::move(columns));
}

/// Returns one chunk for each byte of the segment. It has a missing values mask only when `has_mask` is set.
class ChunkForEachByteInputFormat final : public IInputFormat
{
public:
    ChunkForEachByteInputFormat(const Block & header, ReadBuffer & in_, bool has_mask_)
        : IInputFormat(std::make_shared<const Block>(header), &in_)
        , has_mask(has_mask_)
        , mask(header.columns())
    {
    }

    String getName() const override { return "ChunkForEachByteInputFormat"; }

    Chunk read() override
    {
        if (in->eof())
            return {};
        in->ignore();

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
    bool inner_format_has_mask;
    /// One chunk for each byte.
    std::string_view input;
    /// The number of chunks that the format returns.
    size_t expected_chunks;
    /// The number of columns in the mask after each read.
    size_t expected_mask_columns;
};

constexpr size_t NUM_COLUMNS = 2;

void runCase(const Case & c)
{
    SCOPED_TRACE(fmt::format("{}: inner mask {}", c.description, c.inner_format_has_mask));

    Block header = makeHeader(NUM_COLUMNS);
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
            return std::make_shared<ChunkForEachByteInputFormat>(header, segment, c.inner_format_has_mask);
        },
        segmentation_engine_creator,
        "ChunkForEachByte",
        FormatSettings{},
        /* max_threads */ 1,
        /* min_chunk_bytes */ 1,
        /* max_block_size */ 1024,
        /* is_server */ false};

    ParallelParsingInputFormat format(params);
    /// `read` is public only in the base class.
    IInputFormat & base = format;

    /// One more read than chunks: the last read returns no chunk.
    for (size_t i = 0; i <= c.expected_chunks; ++i)
    {
        SCOPED_TRACE(fmt::format("read {}", i));

        Chunk chunk = base.read();
        ASSERT_EQ(static_cast<bool>(chunk), i < c.expected_chunks);
        if (chunk)
        {
            EXPECT_EQ(chunk.getNumColumns(), NUM_COLUMNS);
            EXPECT_EQ(chunk.getNumRows(), ROWS);
        }

        const BlockMissingValues * mask = format.getMissingValues();
        ASSERT_NE(mask, nullptr);
        EXPECT_EQ(mask->getNumColumns(), c.expected_mask_columns);
        EXPECT_TRUE(mask->empty());
    }
}

}

TEST(ParallelParsingInputFormat, MissingValuesMaskHasOneEntryForEachColumn)
{
    getFormatParsingThreadPool().initializeWithDefaultSettingsIfNotInitialized();

    const std::vector<Case> cases = {
        /// positive
        {"inner format has a mask", true, "a", 1, 2},
        {"inner format has no mask", false, "a", 1, 2},
        /// negative
        {"empty input, no chunk, the mask keeps the header size", false, "", 0, 2},
        /// boundary
        {"no mask, two chunks in one segment: the loop runs twice", false, "ab", 2, 2},
        /// corner
        {"mask, two chunks in one segment", true, "ab", 2, 2},
    };

    for (const auto & c : cases)
        runCase(c);
}
