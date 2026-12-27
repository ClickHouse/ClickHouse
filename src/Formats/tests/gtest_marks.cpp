#include <algorithm>
#include <random>
#include <thread>
#include <fmt/format.h>
#include <gtest/gtest.h>
#include <pcg_random.hpp>

#include <Common/ProfileEvents.h>
#include <Common/iota.h>
#include <Common/randomSeed.h>
#include <Compression/CompressedWriteBuffer.h>
#include <Compression/CompressionFactory.h>
#include <Formats/MarkInCompressedFile.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

using namespace DB;

namespace ProfileEvents
{
    extern const Event CompressedReadBufferBlocks;
}

TEST(Marks, Compression)
{
    std::random_device dev;
    std::mt19937 rng(dev());

    auto gen = [&](size_t count, size_t max_x_increment, size_t max_y_increment)
    {
        size_t x = 0;
        size_t y = 0;
        PODArray<MarkInCompressedFile> plain(count);
        for (int i = 0; i < count; ++i)
        {
            x += rng() % (max_x_increment + 1);
            y += rng() % (max_y_increment + 1);
            plain[i] = MarkInCompressedFile{.offset_in_compressed_file = x, .offset_in_decompressed_block = y};
        }
        return plain;
    };

    auto test = [](const PODArray<MarkInCompressedFile> & plain, size_t max_bits_per_mark)
    {
        PODArray<MarkInCompressedFile> copy;
        copy.assign(plain); // paranoid in case next line mutates it

        auto marks = MarksInCompressedFile::create(copy);
        for (size_t i = 0; i < plain.size(); ++i)
            ASSERT_EQ(marks->get(i), plain[i]);

        EXPECT_LE((marks->approximateMemoryUsage() - sizeof(MarksInCompressedFile)) * 8, plain.size() * max_bits_per_mark);
    };

    {
        SCOPED_TRACE("Typical");
        test(gen(10000, 1'000'000, 0), 30);
    }


    {
        SCOPED_TRACE("Completely random 64-bit values");
        test(gen(10000, UINT64_MAX - 1, UINT64_MAX - 1), 130);
    }

    {
        SCOPED_TRACE("All zeros");
        test(gen(10000, 0, 0), 2);
    }

    {
        SCOPED_TRACE("Short");
        test(gen(10, 1000, 1000), 65);
    }

    {
        SCOPED_TRACE("Empty");
        test(gen(0, 0, 0), 0);
    }
}

namespace
{

using PlainMarks = MarksInCompressedFile::PlainArray;

/// Writes the marks as a marks file of a part does: `num_columns` marks per row, then the granularity if `adaptive`,
/// compressed in blocks of `block_size` bytes, so marks cross the boundaries of blocks unless the sizes happen to agree.
std::shared_ptr<MarksInCompressedFile> createFromCompressedFile(
    const PlainMarks & marks, size_t num_columns, bool adaptive, const String & codec, size_t block_size)
{
    WriteBufferFromOwnString out;
    {
        CompressedWriteBuffer compressed(out, CompressionCodecFactory::instance().get(codec, std::nullopt), block_size);
        for (size_t i = 0; i < marks.size(); ++i)
        {
            writeBinaryLittleEndian(static_cast<UInt64>(marks[i].offset_in_compressed_file), compressed);
            writeBinaryLittleEndian(static_cast<UInt64>(marks[i].offset_in_decompressed_block), compressed);
            if (adaptive && (i + 1) % num_columns == 0)
                writeBinaryLittleEndian(static_cast<UInt64>(8192), compressed);
        }
        compressed.finalize();
    }

    const String & file = out.str();
    PODArray<char, 4096, JemallocCacheAllocator> content(file.size());
    memcpy(content.data(), file.data(), file.size());
    return MarksInCompressedFile::createFromCompressedFile(std::move(content), marks.size() / num_columns, num_columns, adaptive, "test.cmrk");
}

PlainMarks generateMarks(size_t count, pcg64 & rng)
{
    PlainMarks marks(count);
    size_t x = 0;
    for (size_t i = 0; i < count; ++i)
    {
        x += rng() % 100000;
        marks[i] = MarkInCompressedFile{.offset_in_compressed_file = x, .offset_in_decompressed_block = rng() % 65536};
    }
    return marks;
}

/// Marks that a codec compresses much better than bit-packing does: a short period, but a wide range of values.
PlainMarks generatePeriodicMarks(size_t count)
{
    PlainMarks marks(count);
    for (size_t i = 0; i < count; ++i)
        marks[i] = MarkInCompressedFile{.offset_in_compressed_file = (i % 7) << 40, .offset_in_decompressed_block = (i % 3) << 20};
    return marks;
}

size_t decodedBlocks()
{
    return ProfileEvents::global_counters[ProfileEvents::CompressedReadBufferBlocks];
}

}

TEST(Marks, CompressedFileDecodedOnDemand)
{
    UInt64 seed = randomSeed();
    SCOPED_TRACE(fmt::format("seed {}", seed));
    pcg64 rng(seed);

    /// Marks that compress well stay decoded on demand for a larger part of the file.
    for (bool periodic : {false, true})
    for (size_t num_columns : {1, 3})
    {
        for (bool adaptive : {false, true})
        {
            for (const String codec : {"NONE", "LZ4", "ZSTD"})
            {
                /// Blocks smaller than a mark, blocks with a few marks, and blocks where marks do or do not cross the boundaries.
                for (size_t block_size : {5, 17, 23, 64, 100, 1000, 4096})
                {
                    SCOPED_TRACE(fmt::format("periodic {}, {} columns, adaptive {}, {}, blocks of {} bytes",
                        periodic, num_columns, adaptive, codec, block_size));

                    auto plain = periodic ? generatePeriodicMarks(999 * num_columns) : generateMarks(999 * num_columns, rng);
                    std::vector<size_t> order(plain.size());
                    iota(order.data(), order.size(), size_t{0});
                    std::shuffle(order.begin(), order.end(), rng);

                    auto marks = createFromCompressedFile(plain, num_columns, adaptive, codec, block_size);
                    ASSERT_TRUE(marks->isDecodedOnDemand());
                    ASSERT_EQ(marks->getNumberOfMarks(), plain.size());

                    /// In random order, so that a mark that crosses blocks is read before and after the marks around it.
                    for (size_t i : order)
                        ASSERT_EQ(marks->get(i), plain[i]) << "mark " << i;

                    /// All blocks are decoded, so there are the bit-packed marks of the whole file.
                    auto packed = marks->getPacked();
                    ASSERT_TRUE(packed);
                    ASSERT_FALSE(packed->isDecodedOnDemand());
                    ASSERT_EQ(packed->approximateMemoryUsage(), MarksInCompressedFile::create(plain)->approximateMemoryUsage());
                    for (size_t i = 0; i < plain.size(); ++i)
                    {
                        ASSERT_EQ(packed->get(i), plain[i]) << "mark " << i;
                        ASSERT_EQ(marks->get(i), plain[i]) << "mark " << i;
                    }
                }
            }
        }
    }
}

TEST(Marks, CompressedFileWithSingleBlock)
{
    UInt64 seed = randomSeed();
    SCOPED_TRACE(fmt::format("seed {}", seed));
    pcg64 rng(seed);
    auto plain = generateMarks(1000, rng);

    /// Nothing to decode on demand: the result is the same as without compression.
    auto marks = createFromCompressedFile(plain, 1, true, "ZSTD", 65536);
    ASSERT_FALSE(marks->isDecodedOnDemand());
    ASSERT_FALSE(marks->getPacked());
    ASSERT_FALSE(marks->takeCacheUpdate());
    ASSERT_EQ(marks->approximateMemoryUsage(), MarksInCompressedFile::create(plain)->approximateMemoryUsage());
    for (size_t i = 0; i < plain.size(); ++i)
        ASSERT_EQ(marks->get(i), plain[i]) << "mark " << i;
}

TEST(Marks, CompressedFileBlocksAreDecodedOnce)
{
    /// 24 bytes per row and 4800 bytes per block: 200 rows per block, and no marks cross the boundaries of blocks.
    const size_t rows_per_block = 200;
    const size_t num_blocks = 50;
    auto plain = generatePeriodicMarks(rows_per_block * num_blocks);
    auto marks = createFromCompressedFile(plain, 1, true, "ZSTD", rows_per_block * 24);
    ASSERT_TRUE(marks->isDecodedOnDemand());

    /// Creating it has decoded nothing, and it takes less memory than the bit-packed marks.
    size_t packed_memory_usage = MarksInCompressedFile::create(plain)->approximateMemoryUsage();
    size_t initial_memory_usage = marks->approximateMemoryUsage();
    ASSERT_LT(initial_memory_usage, packed_memory_usage / 2);
    ASSERT_FALSE(marks->takeCacheUpdate());

    /// A mark decodes its block only.
    size_t decoded_before = decodedBlocks();
    ASSERT_EQ(marks->get(10 * rows_per_block + 5), plain[10 * rows_per_block + 5]);
    ASSERT_EQ(decodedBlocks() - decoded_before, 1);

    /// The object has grown, which is reported once.
    size_t memory_usage = marks->approximateMemoryUsage();
    ASSERT_GT(memory_usage, initial_memory_usage);
    ASSERT_LT(memory_usage, packed_memory_usage / 2);
    ASSERT_TRUE(marks->takeCacheUpdate());
    ASSERT_FALSE(marks->takeCacheUpdate());
    ASSERT_FALSE(marks->getPacked());

    /// Other marks of the block decode nothing.
    for (size_t i = 0; i < rows_per_block; ++i)
        ASSERT_EQ(marks->get(10 * rows_per_block + i), plain[10 * rows_per_block + i]);
    ASSERT_EQ(decodedBlocks() - decoded_before, 1);
    ASSERT_EQ(marks->approximateMemoryUsage(), memory_usage);
    ASSERT_FALSE(marks->takeCacheUpdate());

    /// A request to repeat an update that failed.
    marks->requestCacheUpdate();
    ASSERT_TRUE(marks->takeCacheUpdate());
    ASSERT_FALSE(marks->takeCacheUpdate());

    /// While the blocks are decoded on demand, the object does not take more memory than the bit-packed marks do,
    /// up to the marks of one block: once it would, the rest of the file is decoded and the marks are bit-packed.
    size_t max_memory_usage = packed_memory_usage + packed_memory_usage / num_blocks + 4096;
    size_t blocks_decoded_on_demand = 1;
    for (size_t block = 0; block < num_blocks && !marks->getPacked(); ++block)
    {
        if (block == 10)
            continue;
        ASSERT_EQ(marks->get(block * rows_per_block), plain[block * rows_per_block]);
        ASSERT_TRUE(marks->takeCacheUpdate());
        ++blocks_decoded_on_demand;
        if (!marks->getPacked())
            ASSERT_LE(marks->approximateMemoryUsage(), max_memory_usage);
    }

    auto packed = marks->getPacked();
    ASSERT_TRUE(packed);
    /// It paid off for most of the file.
    ASSERT_GT(blocks_decoded_on_demand, num_blocks / 2);
    ASSERT_LT(blocks_decoded_on_demand, num_blocks);
    /// In total, every block was decoded once.
    ASSERT_EQ(decodedBlocks() - decoded_before, num_blocks);
    ASSERT_EQ(packed->approximateMemoryUsage(), packed_memory_usage);

    for (size_t i = 0; i < plain.size(); ++i)
        ASSERT_EQ(marks->get(i), plain[i]) << "mark " << i;
    ASSERT_EQ(decodedBlocks() - decoded_before, num_blocks);
}

TEST(Marks, CompressedFileLargerThanPackedMarks)
{
    /// Without compression, the file is several times larger than the bit-packed marks, so the first read decodes
    /// all of it, as if it was not decoded on demand.
    UInt64 seed = randomSeed();
    SCOPED_TRACE(fmt::format("seed {}", seed));
    pcg64 rng(seed);
    auto plain = generateMarks(10000, rng);
    auto marks = createFromCompressedFile(plain, 1, true, "NONE", 4800);
    ASSERT_TRUE(marks->isDecodedOnDemand());
    ASSERT_FALSE(marks->getPacked());

    size_t decoded_before = decodedBlocks();
    ASSERT_EQ(marks->get(5000), plain[5000]);
    /// Every block is decoded once: the block with the mark is not decoded again to bit-pack the marks of the whole file.
    ASSERT_EQ(decodedBlocks() - decoded_before, 50);
    ASSERT_TRUE(marks->takeCacheUpdate());

    auto packed = marks->getPacked();
    ASSERT_TRUE(packed);
    ASSERT_EQ(packed->approximateMemoryUsage(), MarksInCompressedFile::create(plain)->approximateMemoryUsage());
    for (size_t i = 0; i < plain.size(); ++i)
        ASSERT_EQ(marks->get(i), plain[i]) << "mark " << i;
    ASSERT_EQ(decodedBlocks() - decoded_before, 50);
}

namespace
{

/// Reads the marks from several threads, each of which does what the owner of a mark cache entry does.
void readConcurrently(const std::shared_ptr<MarksInCompressedFile> & marks, const PlainMarks & plain)
{
    ASSERT_TRUE(marks->isDecodedOnDemand());

    UInt64 seed = randomSeed();
    SCOPED_TRACE(fmt::format("seed {}", seed));
    std::atomic<size_t> mismatches{0};
    std::atomic<bool> replaced{false};
    std::vector<std::thread> threads;
    for (size_t thread = 0; thread < 8; ++thread)
    {
        threads.emplace_back([&, thread]
        {
            pcg64 rng(seed + thread);
            size_t idx = rng() % plain.size();
            for (size_t i = 0; i < 50000; ++i)
            {
                /// Mostly a mark from a block that is already decoded, so the threads keep reading marks
                /// while one of them decodes a block or bit-packs the marks of the whole file.
                if (rng() % 8 == 0)
                    idx = rng() % plain.size();
                if (marks->get(idx) != plain[idx])
                    ++mismatches;

                /// The owner replaces the entry once there are the bit-packed marks.
                if (marks->takeCacheUpdate())
                {
                    if (auto packed = marks->getPacked())
                    {
                        replaced = true;
                        if (packed->get(idx) != plain[idx])
                            ++mismatches;
                    }
                }
            }
        });
    }
    for (auto & thread : threads)
        thread.join();

    ASSERT_EQ(mismatches, 0);
    ASSERT_TRUE(marks->getPacked());
    ASSERT_EQ(marks->getPacked()->approximateMemoryUsage(), MarksInCompressedFile::create(plain)->approximateMemoryUsage());
    /// While one thread bit-packs the marks of the whole file, other threads read the decoded blocks and take
    /// the updates. Still, one of the threads has to learn that the bit-packed marks are ready.
    ASSERT_TRUE(replaced);
}

}

TEST(Marks, CompressedFileConcurrentReads)
{
    /// Marks cross the boundaries of blocks: 40 bytes per row and 1000 bytes per block.
    /// The blocks are small, so the first read bit-packs the marks of the whole file.
    const size_t num_columns = 2;
    auto plain = generatePeriodicMarks(20000 * num_columns);
    readConcurrently(createFromCompressedFile(plain, num_columns, true, "ZSTD", 1000), plain);
}

TEST(Marks, CompressedFileConcurrentReadsWhileBitPacking)
{
    /// 400 rows per block: most blocks are decoded on demand before the marks of the whole file are bit-packed.
    const size_t rows_per_block = 400;
    const size_t num_blocks = 200;
    auto plain = generatePeriodicMarks(rows_per_block * num_blocks);
    auto marks = createFromCompressedFile(plain, 1, true, "ZSTD", rows_per_block * 24);
    ASSERT_TRUE(marks->isDecodedOnDemand());

    std::atomic<size_t> mismatches{0};
    std::atomic<bool> replaced{false};
    std::atomic<bool> stop{false};

    /// What the owner of a mark cache entry does after it gets a mark.
    auto update_cache = [&]
    {
        if (marks->takeCacheUpdate() && marks->getPacked())
            replaced = true;
    };

    /// These threads read the marks of the first block, which is decoded before they start, so they never wait
    /// for another thread. They take the updates while this thread decodes the other blocks and bit-packs the marks
    /// of the whole file. Still, some thread has to learn that the bit-packed marks are ready.
    ASSERT_EQ(marks->get(0), plain[0]);
    std::vector<std::thread> threads;
    for (size_t thread = 0; thread < 4; ++thread)
    {
        threads.emplace_back([&]
        {
            for (size_t i = 0; !stop; ++i)
            {
                size_t idx = i % rows_per_block;
                if (marks->get(idx) != plain[idx])
                    ++mismatches;
                update_cache();
            }
        });
    }

    for (size_t block = 1; block < num_blocks; ++block)
    {
        size_t idx = block * rows_per_block;
        if (marks->get(idx) != plain[idx])
            ++mismatches;
        update_cache();
    }

    stop = true;
    for (auto & thread : threads)
        thread.join();

    ASSERT_EQ(mismatches, 0);
    ASSERT_TRUE(marks->getPacked());
    ASSERT_TRUE(replaced);
}

namespace
{

/// The content of a marks file that is not compressed: `num_columns` marks per row, then the granularity if `adaptive`.
String writePlainFile(const PlainMarks & marks, size_t num_columns, bool adaptive)
{
    WriteBufferFromOwnString out;
    for (size_t i = 0; i < marks.size(); ++i)
    {
        writeBinaryLittleEndian(static_cast<UInt64>(marks[i].offset_in_compressed_file), out);
        writeBinaryLittleEndian(static_cast<UInt64>(marks[i].offset_in_decompressed_block), out);
        if (adaptive && (i + 1) % num_columns == 0)
            writeBinaryLittleEndian(static_cast<UInt64>(8192), out);
    }
    return out.str();
}

/// Does what a reader of marks that are loaded on demand does. Returns the number of bytes it has read from the file.
size_t loadMarks(const MarksInCompressedFile & marks, const String & file, size_t begin, size_t end, size_t min_size = 0)
{
    auto missing = marks.getMissingFileRange(begin, end, min_size);
    if (!missing)
        return 0;

    auto claimed = marks.claimFileRange(*missing);
    if (!claimed)
        return 0;

    EXPECT_LE(claimed->end, file.size());
    marks.addFileRange(*claimed, file.data() + claimed->begin);
    marks.releaseFileRange(*claimed);
    return claimed->end - claimed->begin;
}

}

TEST(Marks, PlainFileLoadedOnDemand)
{
    UInt64 seed = randomSeed();
    SCOPED_TRACE(fmt::format("seed {}", seed));
    pcg64 rng(seed);

    const size_t block_size = MarksInCompressedFile::PLAIN_FILE_BLOCK_SIZE;

    for (size_t num_columns : {1, 3})
    {
        for (bool adaptive : {false, true})
        {
            SCOPED_TRACE(fmt::format("{} columns, adaptive {}", num_columns, adaptive));

            /// Five blocks and a part of a block. Marks of 24 bytes cross the boundaries of the blocks, marks of 16 bytes do not.
            size_t row_size = num_columns * sizeof(MarkInCompressedFile) + (adaptive ? sizeof(UInt64) : 0);
            size_t num_rows = 5 * block_size / row_size + 7;
            auto plain = generateMarks(num_rows * num_columns, rng);
            String file = writePlainFile(plain, num_columns, adaptive);
            ASSERT_EQ(file.size(), num_rows * row_size);

            auto marks = MarksInCompressedFile::createForPlainFile(num_rows, num_columns, adaptive, "test.mrk");
            ASSERT_TRUE(marks->isLoadedOnDemand());
            ASSERT_TRUE(marks->isDecodedOnDemand());
            ASSERT_EQ(marks->getNumberOfMarks(), plain.size());

            /// One mark takes one block, or two if the mark crosses their boundary.
            size_t middle = plain.size() / 2;
            ASSERT_TRUE(marks->getMissingFileRange(middle, middle + 1));
            size_t bytes_read = loadMarks(*marks, file, middle, middle + 1);
            ASSERT_GE(bytes_read, block_size);
            ASSERT_LE(bytes_read, 2 * block_size);
            ASSERT_FALSE(marks->getMissingFileRange(middle, middle + 1));
            ASSERT_EQ(marks->get(middle), plain[middle]);
            ASSERT_TRUE(marks->takeCacheUpdate());
            ASSERT_FALSE(marks->getPacked());

            /// The first mark with the blocks after it, up to a size: they are not loaded yet.
            bytes_read += loadMarks(*marks, file, 0, 1, 2 * block_size);
            ASSERT_FALSE(marks->getMissingFileRange(0, 2 * block_size / row_size * num_columns));
            ASSERT_TRUE(marks->getMissingFileRange(0, plain.size()));

            /// The other marks in random order, every one with the blocks it needs.
            std::vector<size_t> order(plain.size());
            iota(order.data(), order.size(), size_t{0});
            std::shuffle(order.begin(), order.end(), rng);
            for (size_t i : order)
            {
                bytes_read += loadMarks(*marks, file, i, i + 1);
                ASSERT_EQ(marks->get(i), plain[i]) << "mark " << i;
            }

            /// Every block was read once, and now there are the bit-packed marks of the whole file.
            ASSERT_EQ(bytes_read, file.size());
            ASSERT_FALSE(marks->getMissingFileRange(0, plain.size()));
            auto packed = marks->getPacked();
            ASSERT_TRUE(packed);
            ASSERT_FALSE(packed->isDecodedOnDemand());
            ASSERT_EQ(packed.get(), marks->decodeAll().get());
            ASSERT_EQ(packed->approximateMemoryUsage(), MarksInCompressedFile::create(plain)->approximateMemoryUsage());
            for (size_t i = 0; i < plain.size(); ++i)
            {
                ASSERT_EQ(packed->get(i), plain[i]) << "mark " << i;
                ASSERT_EQ(marks->get(i), plain[i]) << "mark " << i;
            }
        }
    }
}

TEST(Marks, PlainFileLoadedOnDemandByManyThreads)
{
    UInt64 seed = randomSeed();
    SCOPED_TRACE(fmt::format("seed {}", seed));

    const size_t num_columns = 2;
    const size_t row_size = num_columns * sizeof(MarkInCompressedFile) + sizeof(UInt64);
    const size_t num_rows = 40 * MarksInCompressedFile::PLAIN_FILE_BLOCK_SIZE / row_size + 5;
    pcg64 main_rng(seed);
    auto plain = generateMarks(num_rows * num_columns, main_rng);
    String file = writePlainFile(plain, num_columns, true);
    auto marks = MarksInCompressedFile::createForPlainFile(num_rows, num_columns, true, "test.mrk3");

    /// The threads ask for the same ranges of marks at the same time, as the threads of a query that starts to read
    /// a part do. A range is smaller than a block, so every block is asked for many times.
    const size_t range_size = 1500;
    const size_t num_ranges = plain.size() / range_size + 1;

    std::atomic<size_t> bytes_read{0};
    std::atomic<size_t> mismatches{0};
    std::vector<std::thread> threads;
    for (size_t thread = 0; thread < 8; ++thread)
    {
        threads.emplace_back([&, thread]
        {
            /// Two threads have the same order of the ranges.
            pcg64 rng(seed + thread / 2);
            std::vector<size_t> order(num_ranges);
            iota(order.data(), order.size(), size_t{0});
            std::shuffle(order.begin(), order.end(), rng);

            for (size_t range : order)
            {
                size_t begin = range * range_size;
                size_t end = std::min(plain.size(), begin + range_size);
                if (begin == end)
                    continue;

                bytes_read += loadMarks(*marks, file, begin, end);
                for (size_t idx = begin; idx < end; idx += 97)
                    if (marks->get(idx) != plain[idx])
                        ++mismatches;
            }
        });
    }
    for (auto & thread : threads)
        thread.join();

    ASSERT_EQ(mismatches, 0);
    /// A range that is being read is claimed, so no block is read twice.
    ASSERT_EQ(bytes_read, file.size());
    ASSERT_TRUE(marks->getPacked());
    for (size_t i = 0; i < plain.size(); ++i)
        ASSERT_EQ(marks->get(i), plain[i]) << "mark " << i;
}
