#include <Common/Exception.h>
#include <Common/filesystemHelpers.h>
#include <Compression/CachedCompressedReadBuffer.h>
#include <Compression/CompressedReadBuffer.h>
#include <Compression/CompressedReadBufferFromFile.h>
#include <Compression/CompressedWriteBuffer.h>
#include <Compression/CompressionFactory.h>
#include <Compression/ZstdIncrementalDecompressor.h>
#include <IO/ByteRangeSet.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/UncompressedCache.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteBufferFromString.h>
#include <base/unaligned.h>

#include <gtest/gtest.h>

#include <fstream>
#include <functional>
#include <memory>
#include <random>
#include <vector>


namespace CurrentMetrics
{
    extern const Metric UncompressedCacheBytes;
    extern const Metric UncompressedCacheCells;
}

namespace DB::ErrorCodes
{
    extern const int SEEK_POSITION_OUT_OF_BOUND;
    extern const int CORRUPTED_DATA;
    extern const int CHECKSUM_DOESNT_MATCH;
}

namespace
{
using namespace DB;

TEST(CompressedReadBufferFromFile, readBigChecksSeekOffsetBounds)
{
    auto tmp_file = createTemporaryFile("/tmp/");
    {
        WriteBufferFromFile out(tmp_file->path());
        CompressedWriteBuffer compressed_out(out);
        compressed_out.write("abc", 3);
        compressed_out.finalize();
        out.finalize();
    }

    CompressedReadBufferFromFile in(std::make_unique<ReadBufferFromFile>(tmp_file->path()));
    in.seek(0, 4);

    char byte = 0;
    try
    {
        [[maybe_unused]] const auto bytes_read = in.readBig(&byte, 1);
        FAIL() << "Expected exception, but read " << bytes_read << " bytes";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::SEEK_POSITION_OUT_OF_BOUND);
    }
}

/// A partially read block must be checked against its header like a fully read one.
TEST(CompressedReadBufferFromFile, partialReadChecksDecompressedSize)
{
    String data(512 * 1024, '\0');
    for (size_t i = 0; i < data.size(); ++i)
        data[i] = static_cast<char>((i * 2654435761u) >> 24);

    WriteBufferFromOwnString compressed;
    {
        CompressedWriteBuffer compressed_out(compressed, CompressionCodecFactory::instance().get("ZSTD", 1));
        compressed_out.write(data.data(), data.size());
        compressed_out.finalize();
    }
    compressed.finalize();
    String block = compressed.str();

    unalignedStoreLittleEndian<UInt32>(block.data() + 21, static_cast<UInt32>(data.size() + 1));

    auto tmp_file = createTemporaryFile("/tmp/");
    {
        WriteBufferFromFile out(tmp_file->path());
        out.write(block.data(), block.size());
        out.finalize();
    }

    CompressedReadBufferFromFile in(std::make_unique<ReadBufferFromFile>(tmp_file->path()));
    in.disableChecksumming();

    String prefix(1000, '\0');
    try
    {
        [[maybe_unused]] const auto bytes_read = in.readBig(prefix.data(), prefix.size());
        FAIL() << "Expected exception, but read " << bytes_read << " bytes";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA);
    }
}

/// Overwrites the data it has returned on `prefetch` and on a new read bound, as a buffer that releases it there may do.
class ReadBufferOverwritingReturnedData final : public ReadBufferFromMemoryFileBase
{
public:
    explicit ReadBufferOverwritingReturnedData(std::string_view data)
        : ReadBufferFromMemoryFileBase(/* owns_memory */ true, "test", data)
    {
    }

    void prefetch(Priority) override { overwrite(); }
    void setReadUntilPosition(size_t) override { overwrite(); }
    void setReadUntilEnd() override { overwrite(); }
    void setRequestMap(ByteRangeSet) override { overwrite(); }

private:
    void overwrite() { std::fill(internal_buffer.begin(), internal_buffer.end(), '\xff'); }
};

TEST(CompressedReadBufferFromFile, partialReadSurvivesReleaseOfFileBuffer)
{
    String data(512 * 1024, '\0');
    for (size_t i = 0; i < data.size(); ++i)
        data[i] = static_cast<char>((i * 2654435761u) >> 24);

    WriteBufferFromOwnString compressed;
    {
        CompressedWriteBuffer compressed_out(compressed, CompressionCodecFactory::instance().get("ZSTD", 1));
        compressed_out.write(data.data(), data.size());
        compressed_out.finalize();
    }
    compressed.finalize();

    const std::vector<std::function<void(CompressedReadBufferFromFile &)>> calls{
        [](CompressedReadBufferFromFile & in) { static_cast<ReadBuffer &>(in).prefetch(Priority{}); },
        [&](CompressedReadBufferFromFile & in) { in.setReadUntilPosition(compressed.str().size()); },
        [](CompressedReadBufferFromFile & in) { in.setReadUntilEnd(); },
        [](CompressedReadBufferFromFile & in) { in.setRequestMap(ByteRangeSet{}); },
    };
    for (size_t i = 0; i < calls.size(); ++i)
    {
        SCOPED_TRACE(i);
        CompressedReadBufferFromFile in(std::make_unique<ReadBufferOverwritingReturnedData>(compressed.str()));

        String result(data.size(), '\0');
        ASSERT_EQ(in.readBig(result.data(), 1000), 1000);
        /// Only the beginning of the block is decompressed.
        ASSERT_LT(in.buffer().size(), data.size());
        calls[i](in);
        ASSERT_EQ(in.readBig(result.data() + 1000, data.size() - 1000), data.size() - 1000);
        EXPECT_EQ(result, data);
    }
}

/// After a frame is read to the end, the next 1, then 2, 4, ... frames are decompressed at once, until a frame is left early.
TEST(ZstdIncrementalDecompressor, decompressesNextFramesAtOnceAfterFrameReadToEnd)
{
    String data(512 * 1024, '\0');
    for (size_t i = 0; i < data.size(); ++i)
        data[i] = static_cast<char>((i * 2654435761u) >> 24);

    const auto codec = CompressionCodecFactory::instance().get("ZSTD", 1);
    String compressed(codec->getCompressedReserveSize(static_cast<UInt32>(data.size())), '\0');
    const UInt32 compressed_size = codec->compress(data.data(), static_cast<UInt32>(data.size()), compressed.data());
    const char * frame = compressed.data() + ICompressionCodec::getHeaderSize();
    const size_t frame_size = compressed_size - ICompressionCodec::getHeaderSize();

    String dest(data.size(), '\0');
    ZstdIncrementalDecompressor decompressor;
    auto start = [&] { return decompressor.start(frame, frame_size, dest.data(), dest.size()); };
    auto read_to_end = [&]
    {
        ASSERT_TRUE(start());
        while (decompressor.inProgress())
            decompressor.decompressAtLeast(decompressor.decompressedBytes() + 1);
        EXPECT_EQ(dest, data);
    };

    read_to_end();
    EXPECT_FALSE(start());
    read_to_end();
    EXPECT_FALSE(start());
    EXPECT_FALSE(start());

    ASSERT_TRUE(start());
    EXPECT_EQ(decompressor.decompressAtLeast(1), ZstdIncrementalDecompressor::max_block_size);
    decompressor.reset();
    read_to_end();
    EXPECT_FALSE(start());
    EXPECT_TRUE(start());
}

std::string randomBytes(size_t size, UInt64 seed)
{
    std::mt19937_64 rng(seed);
    std::string res(size, '\0');
    for (auto & c : res)
        c = static_cast<char>(rng());
    return res;
}

/// Writes `data` as one CODEC(NONE) block per element of `block_sizes`.
void writeNoneBlocks(const std::string & path, const std::string & data, const std::vector<size_t> & block_sizes)
{
    WriteBufferFromFile out(path);
    CompressedWriteBuffer compressed_out(out, CompressionCodecFactory::instance().get("NONE", {}), 2 << 20);
    size_t written = 0;
    for (size_t block_size : block_sizes)
    {
        compressed_out.write(data.data() + written, block_size);
        compressed_out.next();
        written += block_size;
    }
    compressed_out.finalize();
    out.finalize();
}

template <typename CompressedBuffer>
std::unique_ptr<CompressedBuffer> openNoneBlocks(const std::string & path, size_t buffer_size)
{
    return std::make_unique<CompressedBuffer>(std::make_unique<ReadBufferFromFile>(path, buffer_size));
}

template <typename CompressedBuffer>
void checkReadBigOfNoneBlocks(const std::string & path, const std::string & data)
{
    for (size_t buffer_size : {16UL, 1025UL, 4097UL, 70001UL, 2UL << 20})
    {
        SCOPED_TRACE(buffer_size);
        {
            auto in = openNoneBlocks<CompressedBuffer>(path, buffer_size);
            std::string res(data.size(), '\0');
            EXPECT_EQ(in->readBig(res.data(), res.size()), data.size());
            EXPECT_EQ(in->count(), data.size());
            EXPECT_TRUE(in->eof());
            EXPECT_EQ(res, data);
        }
        {
            auto in = openNoneBlocks<CompressedBuffer>(path, buffer_size);
            std::string res;
            std::string chunk(100000, '\0');
            while (size_t bytes_read = in->readBig(chunk.data(), chunk.size()))
            {
                res.append(chunk.data(), bytes_read);
                EXPECT_EQ(in->count(), res.size());
            }
            EXPECT_EQ(res, data);
        }
    }
}

TEST(CompressedReadBufferFromFile, readBigReadsNoneBlocksStraightIntoDestination)
{
    /// Blocks smaller than, equal to and larger than the 16 bytes the split checksum needs, and than the read buffers.
    const std::vector<size_t> block_sizes = {3, 6, 7, 8, 200, 4096, 70000, 1 << 20};
    size_t total_size = 0;
    for (size_t block_size : block_sizes)
        total_size += block_size;
    const std::string data = randomBytes(total_size, 42);

    auto tmp_file = createTemporaryFile("/tmp/");
    writeNoneBlocks(tmp_file->path(), data, block_sizes);

    checkReadBigOfNoneBlocks<CompressedReadBufferFromFile>(tmp_file->path(), data);
    checkReadBigOfNoneBlocks<CompressedReadBuffer>(tmp_file->path(), data);
}

TEST(CompressedReadBufferFromFile, readBigNoneBlockChecksumMismatchIsReported)
{
    constexpr size_t checksum_and_header_size = 16 + 9;
    const std::string data = randomBytes(300000, 43);

    /// Inside the 16 bytes that are assembled for the checksum, and after them.
    for (size_t data_offset : {3UL, 1000UL})
    {
        SCOPED_TRACE(data_offset);
        auto tmp_file = createTemporaryFile("/tmp/");
        writeNoneBlocks(tmp_file->path(), data, {data.size()});
        {
            std::fstream file(tmp_file->path(), std::ios::in | std::ios::out | std::ios::binary);
            file.seekg(checksum_and_header_size + data_offset);
            char c = 0;
            file.get(c);
            file.seekp(checksum_and_header_size + data_offset);
            file.put(static_cast<char>(c ^ 1));
        }

        auto error_message = [&](bool read_big)
        {
            CompressedReadBufferFromFile in(std::make_unique<ReadBufferFromFile>(tmp_file->path(), 4097));
            std::string res(data.size(), '\0');
            try
            {
                if (read_big)
                    in.readBigStrict(res.data(), res.size());
                else
                    in.readStrict(res.data(), res.size());
            }
            catch (const Exception & e)
            {
                EXPECT_EQ(e.code(), ErrorCodes::CHECKSUM_DOESNT_MATCH);
                return e.message();
            }
            ADD_FAILURE() << "Expected an exception";
            return std::string{};
        };

        const std::string read_big_message = error_message(true);
        EXPECT_NE(read_big_message.find(fmt::format("single bit flip in data block at byte {}, bit 0", 9 + data_offset)), std::string::npos)
            << read_big_message;
        EXPECT_EQ(read_big_message, error_message(false));
    }
}

namespace
{

class TrackingBoundedFileBuffer final : public ReadBufferFromFileBase
{
public:
    explicit TrackingBoundedFileBuffer(
        String data_,
        size_t & set_bound_calls_,
        size_t & set_end_calls_,
        size_t & set_request_map_calls_,
        std::optional<size_t> & last_bound_)
        : ReadBufferFromFileBase(DBMS_DEFAULT_BUFFER_SIZE, nullptr, 0)
        , data(std::move(data_))
        , set_bound_calls(set_bound_calls_)
        , set_end_calls(set_end_calls_)
        , set_request_map_calls(set_request_map_calls_)
        , last_bound(last_bound_)
    {
    }

    String getFileName() const override { return "tracking_bounded_file"; }
    bool supportsRightBoundedReads() const override { return true; }

    void setReadUntilPosition(size_t position) override
    {
        ++set_bound_calls;
        read_until = position;
        last_bound = position;
    }

    void setReadUntilEnd() override
    {
        ++set_end_calls;
        read_until.reset();
        last_bound.reset();
    }

    void setRequestMap(ByteRangeSet /* ranges */) override
    {
        ++set_request_map_calls;
    }

    off_t seek(off_t off, int whence) override
    {
        if (whence == SEEK_SET)
            file_offset = static_cast<size_t>(off);
        else if (whence == SEEK_CUR)
            file_offset = static_cast<size_t>(static_cast<off_t>(file_offset) + off);
        resetWorkingBuffer();
        return static_cast<off_t>(file_offset);
    }

    off_t getPosition() override { return static_cast<off_t>(file_offset) - available(); }
    size_t getFileOffsetOfBufferEnd() const override { return file_offset; }

private:
    bool nextImpl() override
    {
        const size_t limit = std::min(data.size(), read_until.value_or(data.size()));
        if (file_offset >= limit)
            return false;
        const size_t to_read = std::min(limit - file_offset, internal_buffer.size());
        std::memcpy(internal_buffer.begin(), data.data() + file_offset, to_read);
        working_buffer = Buffer(internal_buffer.begin(), internal_buffer.begin() + to_read);
        file_offset += to_read;
        return true;
    }

    String data;
    std::optional<size_t> read_until;
    size_t file_offset = 0;
    size_t & set_bound_calls;
    size_t & set_end_calls;
    size_t & set_request_map_calls;
    std::optional<size_t> & last_bound;
};

}

TEST(CachedCompressedReadBuffer, LazyReadUntilPositionAvoidsOpeningFileOnCacheHit)
{
    const String block0(4096, 'A');
    const String block1(4096, 'B');

    String compressed_file;
    size_t block1_offset = 0;
    {
        WriteBufferFromString raw_out(compressed_file);
        CompressedWriteBuffer comp_out(raw_out, CompressionCodecFactory::instance().get("LZ4", {}));
        comp_out.write(block0.data(), block0.size());
        comp_out.next();
        block1_offset = raw_out.count();
        comp_out.write(block1.data(), block1.size());
        comp_out.finalize();
        raw_out.finalize();
    }

    UncompressedCache cache(
        "SLRU",
        CurrentMetrics::UncompressedCacheBytes,
        CurrentMetrics::UncompressedCacheCells,
        16 * 1024 * 1024,
        0.5);
    const String cache_path = "lazy_read_until_test.bin";

    /// Warm block0 in `UncompressedCache`.
    {
        size_t bound_calls = 0;
        size_t end_calls = 0;
        size_t request_map_calls = 0;
        std::optional<size_t> last_bound;
        CachedCompressedReadBuffer warm_buf(
            cache_path,
            [&] { return std::make_unique<TrackingBoundedFileBuffer>(compressed_file, bound_calls, end_calls, request_map_calls, last_bound); },
            &cache);
        warm_buf.setReadUntilPosition(block1_offset);
        String out(block0.size(), '\0');
        warm_buf.readStrict(out.data(), out.size());
        EXPECT_EQ(out, block0);
        EXPECT_EQ(bound_calls, 1u);
        ASSERT_TRUE(last_bound.has_value());
        EXPECT_EQ(*last_bound, block1_offset);
    }

    /// Cache hit on block0 with `setReadUntilPosition` / `setReadUntilEnd` / `setRequestMap`
    /// must NOT invoke `file_in_creator`.
    {
        size_t creator_calls = 0;
        size_t bound_calls = 0;
        size_t end_calls = 0;
        size_t request_map_calls = 0;
        std::optional<size_t> last_bound;
        CachedCompressedReadBuffer hit_buf(
            cache_path,
            [&]
            {
                ++creator_calls;
                return std::make_unique<TrackingBoundedFileBuffer>(compressed_file, bound_calls, end_calls, request_map_calls, last_bound);
            },
            &cache);

        ByteRangeSet ranges;
        ranges.add({0, block1_offset});
        hit_buf.setRequestMap(std::move(ranges));
        hit_buf.setReadUntilPosition(block1_offset);
        hit_buf.seek(0, 0);
        static_cast<ReadBuffer &>(hit_buf).prefetch(DEFAULT_PREFETCH_PRIORITY);
        EXPECT_EQ(creator_calls, 0u);
        String out0(block0.size(), '\0');
        hit_buf.readStrict(out0.data(), out0.size());
        EXPECT_EQ(out0, block0);
        EXPECT_EQ(creator_calls, 0u);

        /// Changing bounds while still serving cached data also stays lazy.
        hit_buf.setReadUntilEnd();
        hit_buf.seek(0, 0);
        String out0_again(block0.size(), '\0');
        hit_buf.readStrict(out0_again.data(), out0_again.size());
        EXPECT_EQ(out0_again, block0);
        EXPECT_EQ(creator_calls, 0u);

        /// Cache miss on block1 must open `file_in` once and replay the latest pending bound and request map.
        hit_buf.seek(block1_offset, 0);
        String out1(block1.size(), '\0');
        hit_buf.readStrict(out1.data(), out1.size());
        EXPECT_EQ(out1, block1);
        EXPECT_EQ(creator_calls, 1u);
        EXPECT_EQ(bound_calls, 0u);
        EXPECT_EQ(end_calls, 1u);
        EXPECT_EQ(request_map_calls, 1u);
        EXPECT_FALSE(last_bound.has_value());
    }

    /// Pending `setReadUntilPosition` is applied on cache miss even when `prefetch` initializes `file_in` first,
    /// and a bounded EOF past `read_until_position` does not poison `UncompressedCache`.
    {
        UncompressedCache fresh_cache(
            "SLRU",
            CurrentMetrics::UncompressedCacheBytes,
            CurrentMetrics::UncompressedCacheCells,
            16 * 1024 * 1024,
            0.5);
        size_t creator_calls = 0;
        size_t bound_calls = 0;
        size_t end_calls = 0;
        size_t request_map_calls = 0;
        std::optional<size_t> last_bound;
        CachedCompressedReadBuffer bounded_buf(
            cache_path,
            [&]
            {
                ++creator_calls;
                return std::make_unique<TrackingBoundedFileBuffer>(compressed_file, bound_calls, end_calls, request_map_calls, last_bound);
            },
            &fresh_cache);

        bounded_buf.setReadUntilPosition(block1_offset);
        bounded_buf.seek(block1_offset, 0);
        EXPECT_TRUE(bounded_buf.eof());
        EXPECT_EQ(creator_calls, 1u);
        EXPECT_EQ(bound_calls, 1u);
        ASSERT_TRUE(last_bound.has_value());
        EXPECT_EQ(*last_bound, block1_offset);

        /// Expanding to EOF and re-seeking to block1 must read real data (cache was not poisoned).
        bounded_buf.setReadUntilEnd();
        bounded_buf.seek(block1_offset, 0);
        String out1(block1.size(), '\0');
        bounded_buf.readStrict(out1.data(), out1.size());
        EXPECT_EQ(out1, block1);
        EXPECT_EQ(end_calls, 1u);
    }
}

}
