#include <Formats/MarkInCompressedFile.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <condition_variable>
#include <limits>
#include <mutex>
#include <base/unaligned.h>
#include <Common/BitHelpers.h>
#include <Common/Exception.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Compression/CompressedReadBuffer.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/WriteHelpers.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int CORRUPTED_DATA;
}

namespace
{
    /// Index blocks using the same validation as `CompressedReadBufferFromFile`.
    class CompressedMarksReader : public CompressedReadBufferBase
    {
    public:
        using CompressedReadBufferBase::CompressedReadBufferBase;
        using CompressedReadBufferBase::readCompressedData;
    };

    constexpr size_t MARK_SIZE = sizeof(MarkInCompressedFile);

    MarkInCompressedFile loadMark(const char * data)
    {
        return MarkInCompressedFile{
            .offset_in_compressed_file = unalignedLoadLittleEndian<UInt64>(data),
            .offset_in_decompressed_block = unalignedLoadLittleEndian<UInt64>(data + sizeof(UInt64))};
    }
}

/// A compressed marks file that is decoded on demand, block by block.
///
/// The file is a sequence of rows, and a row is `num_columns` marks followed by the granularity, if the marks are adaptive.
/// Compressed blocks know nothing about rows and marks: a block can start and end in the middle of a mark.
struct MarksInCompressedFile::CompressedFile
{
    struct Block
    {
        size_t compressed_offset;
        size_t decompressed_offset;
    };

    /// A mark can cross the boundary of blocks. This is what one block has of such a mark: less than the whole mark.
    struct MarkPart
    {
        std::array<char, MARK_SIZE - 1> data{};
        UInt8 size = 0;
    };

    /// The marks of a block that is decompressed.
    struct ParsedBlock
    {
        /// The marks that lie entirely inside the block, and the index of the first of them.
        PlainArray marks;
        size_t first_mark = 0;
        /// A mark that crosses the boundary of blocks is assembled from `tail` of the block where it starts
        /// and `head` of the next blocks: `tail` is what the block has of a mark that starts in it and does not end in it,
        /// and `head` is the first bytes of the block, as many as the rest of a mark can take.
        MarkPart head;
        MarkPart tail;
    };

    /// The same, kept in memory: the marks are bit-packed.
    struct DecodedBlock
    {
        std::shared_ptr<MarksInCompressedFile> marks;
        size_t first_mark = 0;
        MarkPart head;
        MarkPart tail;
    };

    /// The compressed file. It is read only under `mutex`, and it is freed when the marks of the whole file are bit-packed.
    PODArray<char, 4096, JemallocCacheAllocator> content;
    /// The blocks of the file, and one more element after them with the sizes of the file, compressed and decompressed.
    PODArray<Block, 4096, JemallocCacheAllocator> blocks;
    String file_name;
    size_t num_marks = 0;
    size_t num_columns = 0;
    size_t row_size = 0;
    /// Whether the blocks are loaded on demand: `content` is empty, and `addFileRange` gives the blocks.
    bool loaded_on_demand = false;

    /// The decoded blocks: nullptr for a block that is not decoded yet.
    /// An element is set once, under `mutex`, and it is read without `mutex`.
    std::unique_ptr<std::atomic<const DecodedBlock *>[]> decoded_blocks;

    /// Only one thread decodes at a time. The marks of the blocks that are already decoded are read without it.
    std::mutex mutex;
    size_t num_decoded_blocks = 0;
    size_t num_decoded_marks = 0;
    /// `packedBytes` of the marks of the decoded blocks.
    size_t decoded_packed_bytes = 0;

    /// The bit-packed marks of the whole file. Set once, under `mutex`, before `all_marks`, and never changed after that.
    std::shared_ptr<MarksInCompressedFile> packed;
    /// Points to `packed`, to read the marks without `mutex`.
    std::atomic<const MarksInCompressedFile *> all_marks{nullptr};

    /// The memory taken by this object.
    std::atomic<size_t> memory_usage{0};
    /// See `MarksInCompressedFile::takeCacheUpdate`.
    std::atomic<bool> cache_update{false};

    /// For a file that is loaded on demand: the content of every block, in one of `loaded_ranges`, or nullptr if
    /// the block is not loaded yet. An element is set once, under `mutex`, and it is read without `mutex`.
    std::unique_ptr<std::atomic<const char *>[]> loaded_blocks;
    /// The ranges of the file that are loaded, as they are in the file: their blocks are decoded on demand,
    /// as the blocks of `content` are. They are freed when the marks of the whole file are bit-packed.
    VectorWithMemoryTracking<PODArray<char, 4096, JemallocCacheAllocator>> loaded_ranges;
    size_t num_loaded_blocks = 0;

    /// The ranges of the file that are claimed: a caller is reading each of them from the file, see `claimFileRange`.
    std::mutex loading_mutex;
    std::condition_variable loading_finished;
    VectorWithMemoryTracking<FileRange> loading_ranges;

    ~CompressedFile()
    {
        if (decoded_blocks)
            for (size_t i = 0; i < numBlocks(); ++i)
                delete decoded_blocks[i].load(std::memory_order_relaxed);
    }

    size_t numBlocks() const { return blocks.size() - 1; }

    size_t markOffset(size_t idx) const
    {
        /// A file of a wide part has one mark per row.
        if (num_columns == 1)
            return idx * row_size;
        return idx / num_columns * row_size + idx % num_columns * MARK_SIZE;
    }

    /// The index of the first mark that starts at `offset` or after it, or `num_marks` if there are no such marks.
    size_t firstMarkFrom(size_t offset) const
    {
        size_t row = offset / row_size;
        size_t column = (offset % row_size + MARK_SIZE - 1) / MARK_SIZE;
        if (column >= num_columns)
        {
            ++row;
            column = 0;
        }
        return std::min(row * num_columns + column, num_marks);
    }

    /// The block with the byte at `offset`.
    size_t findBlock(size_t offset) const
    {
        const auto * next = std::upper_bound(blocks.begin(), blocks.end() - 1, offset,
            [](size_t value, const Block & block) { return value < block.decompressed_offset; });
        return next - blocks.begin() - 1;
    }

    /// Allocates the array of the decoded blocks, when `blocks` are ready, and counts the memory of the object.
    void initDecodedBlocks()
    {
        size_t num_blocks = numBlocks();
        decoded_blocks = std::make_unique<std::atomic<const DecodedBlock *>[]>(num_blocks);
        if (loaded_on_demand)
            loaded_blocks = std::make_unique<std::atomic<const char *>[]>(num_blocks);
        memory_usage.store(
            sizeof(CompressedFile) + content.allocated_bytes() + blocks.allocated_bytes()
                + num_blocks * sizeof(std::atomic<const DecodedBlock *>)
                + (loaded_on_demand ? num_blocks * sizeof(std::atomic<const char *>) : 0) + file_name.capacity(),
            std::memory_order_relaxed);
    }

    /// For a file that is loaded on demand: whether the block is loaded.
    bool isLoaded(size_t block_idx) const
    {
        return loaded_blocks[block_idx].load(std::memory_order_acquire) != nullptr;
    }

    /// Parses a block of the file that is held in `content`, or a block that is loaded.
    ParsedBlock parseBlock(size_t block_idx) const
    {
        size_t offset = blocks[block_idx].compressed_offset;
        if (!loaded_on_demand)
            return parseBlock(block_idx, content.data() + offset, content.size() - offset);

        const char * block_data = loaded_blocks[block_idx].load(std::memory_order_acquire);
        if (!block_data)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The block {} of the marks file {} is not loaded", block_idx, file_name);
        return parseBlock(block_idx, block_data, blocks[block_idx + 1].compressed_offset - offset);
    }

    /// `block_data` is the content of the file from the start of the block: `size` bytes, the whole block at least.
    ParsedBlock parseBlock(size_t block_idx, const char * block_data, size_t size) const
    {
        const Block & block = blocks[block_idx];
        size_t begin = block.decompressed_offset;
        size_t end = blocks[block_idx + 1].decompressed_offset;

        ReadBufferFromMemory in(block_data, size);
        CompressedReadBuffer decompressed(in);
        /// The checksums were validated when the file was indexed, and its content does not change.
        /// A block that is loaded on demand is seen for the first time here.
        if (!loaded_on_demand)
            decompressed.disableChecksumming();
        if (decompressed.eof() || decompressed.available() != end - begin)
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Unexpected size of the compressed marks block at offset {} in {}", block.compressed_offset, file_name);
        /// `size` is the size of the block as it is known without reading the file.
        if (loaded_on_demand && in.count() != size)
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "The compressed marks block at offset {} in {} is {} bytes, expected {}",
                block.compressed_offset, file_name, in.count(), size);
        const char * data = decompressed.position();

        ParsedBlock res;
        res.head.size = static_cast<UInt8>(std::min(end - begin, res.head.data.size()));
        memcpy(res.head.data.data(), data, res.head.size);

        res.first_mark = firstMarkFrom(begin);
        res.marks.reserve((end - begin) / MARK_SIZE);
        size_t idx = res.first_mark;
        size_t offset = markOffset(idx);
        size_t column = idx % num_columns;
        while (idx < num_marks && offset + MARK_SIZE <= end)
        {
            res.marks.push_back(loadMark(data + (offset - begin)));
            ++idx;
            offset += MARK_SIZE;
            ++column;
            if (column == num_columns)
            {
                column = 0;
                offset += row_size - num_columns * MARK_SIZE;
            }
        }

        if (idx < num_marks && offset < end)
        {
            res.tail.size = static_cast<UInt8>(end - offset);
            memcpy(res.tail.data.data(), data + (offset - begin), res.tail.size);
        }
        return res;
    }

    /// Whether this object takes more memory than the bit-packed marks of the whole file would take.
    /// Their size is estimated from the marks that are already decoded.
    bool takesMoreMemoryThanPacked() const
    {
        if (num_decoded_blocks == numBlocks())
            return true;
        /// The blocks that are not loaded cannot be decoded here: the marks are bit-packed when all of them are loaded.
        if (loaded_on_demand && num_loaded_blocks < numBlocks())
            return false;
        /// The decoded blocks are smaller than a mark, so there is nothing to estimate from. It is not worth
        /// decoding such a file on demand: every block takes more memory for its bookkeeping than for its marks.
        if (!num_decoded_marks)
            return true;
        /// The array of the bit-packed marks has one more element at the end, see `Builder::finish`.
        double packed_memory_usage = sizeof(UInt64)
            + static_cast<double>(decoded_packed_bytes) * static_cast<double>(num_marks) / static_cast<double>(num_decoded_marks);
        return static_cast<double>(memory_usage.load(std::memory_order_relaxed)) > packed_memory_usage;
    }

    /// Makes the bit-packed marks of the whole file: takes the marks of the blocks that are already decoded,
    /// and decodes the other blocks.
    void pack()
    {
        Builder builder(num_marks);
        size_t num_packed_marks = 0;
        std::array<char, MARK_SIZE> crossing_mark{};
        size_t crossing_mark_size = 0;
        PlainArray marks;

        for (size_t block_idx = 0; block_idx < numBlocks(); ++block_idx)
        {
            size_t first_mark = 0;
            MarkPart head;
            MarkPart tail;
            if (const auto * block = decoded_blocks[block_idx].load(std::memory_order_relaxed))
            {
                marks.resize(block->marks->getNumberOfMarks());
                for (size_t i = 0; i < marks.size(); ++i)
                    marks[i] = block->marks->get(i);
                first_mark = block->first_mark;
                head = block->head;
                tail = block->tail;
            }
            else
            {
                auto block_marks = parseBlock(block_idx);
                marks.swap(block_marks.marks);
                first_mark = block_marks.first_mark;
                head = block_marks.head;
                tail = block_marks.tail;
            }

            if (crossing_mark_size)
            {
                size_t size = std::min(crossing_mark.size() - crossing_mark_size, static_cast<size_t>(head.size));
                memcpy(crossing_mark.data() + crossing_mark_size, head.data.data(), size);
                crossing_mark_size += size;
                if (crossing_mark_size == crossing_mark.size())
                {
                    auto mark = loadMark(crossing_mark.data());
                    builder.addMarks(&mark, 1);
                    ++num_packed_marks;
                    crossing_mark_size = 0;
                }
            }

            if (!marks.empty() || tail.size)
            {
                if (crossing_mark_size || first_mark != num_packed_marks)
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Inconsistent marks in block {} of {}: the first mark is {}, expected {}",
                        block_idx, file_name, first_mark, num_packed_marks);

                builder.addMarks(marks.data(), marks.size());
                num_packed_marks += marks.size();

                memcpy(crossing_mark.data(), tail.data.data(), tail.size);
                crossing_mark_size = tail.size;
            }
        }

        if (crossing_mark_size || num_packed_marks != num_marks)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Inconsistent marks in {}: {} marks, expected {}", file_name, num_packed_marks, num_marks);

        packed = builder.finish();
        all_marks.store(packed.get(), std::memory_order_release);

        /// Nothing is decoded after this, so the compressed file is not needed anymore.
        /// The decoded blocks stay until the end: other threads can be reading marks from them.
        memory_usage.fetch_sub(content.allocated_bytes(), std::memory_order_relaxed);
        content = {};
        for (const auto & range : loaded_ranges)
            memory_usage.fetch_sub(range.allocated_bytes(), std::memory_order_relaxed);
        loaded_ranges.clear();
        loaded_ranges.shrink_to_fit();
        memory_usage.fetch_add(packed->approximateMemoryUsage(), std::memory_order_relaxed);

        /// The cache has to replace this object with the bit-packed marks. The update that was requested for
        /// the last decoded block is not enough: while the marks were being bit-packed, another thread could have
        /// taken it, and it has found no bit-packed marks yet.
        cache_update.store(true, std::memory_order_release);
    }

    /// Returns the bit-packed marks of the whole file. Makes them, unless they are already made.
    std::shared_ptr<MarksInCompressedFile> getOrMakePacked()
    {
        /// The marks belong to the mark cache, not to the query that happens to decode them.
        ServerOwnedMemoryScope server_owned_memory;
        std::lock_guard lock(mutex);

        if (!packed)
            pack();
        return packed;
    }

    /// Returns nullptr if the block is not decoded and will not be, because the marks of the whole file are bit-packed now.
    const DecodedBlock * getDecodedBlock(size_t block_idx)
    {
        if (const auto * block = decoded_blocks[block_idx].load(std::memory_order_acquire))
            return block;
        return decodeBlock(block_idx);
    }

    const DecodedBlock * decodeBlock(size_t block_idx)
    {
        /// The marks belong to the mark cache, not to the query that happens to decode them.
        ServerOwnedMemoryScope server_owned_memory;
        std::lock_guard lock(mutex);

        if (const auto * block = decoded_blocks[block_idx].load(std::memory_order_relaxed))
            return block;
        if (packed)
            return nullptr;

        const auto * res = addDecodedBlock(block_idx, parseBlock(block_idx));
        if (takesMoreMemoryThanPacked())
            pack();
        return res;
    }

    /// Keeps the marks of a block that is not decoded yet. Under `mutex`.
    const DecodedBlock * addDecodedBlock(size_t block_idx, const ParsedBlock & block_marks)
    {
        auto block = std::make_unique<DecodedBlock>();
        block->marks = create(block_marks.marks);
        block->first_mark = block_marks.first_mark;
        block->head = block_marks.head;
        block->tail = block_marks.tail;

        ++num_decoded_blocks;
        num_decoded_marks += block_marks.marks.size();
        decoded_packed_bytes += block->marks->packedBytes();
        memory_usage.fetch_add(sizeof(DecodedBlock) + block->marks->approximateMemoryUsage(), std::memory_order_relaxed);

        const auto * res = block.release();
        decoded_blocks[block_idx].store(res, std::memory_order_release);

        /// The cache has to learn about the new size of this object even if packing the marks fails.
        cache_update.store(true, std::memory_order_release);
        return res;
    }

    /// See `MarksInCompressedFile::getMissingFileRange`.
    std::optional<FileRange> getMissingFileRange(size_t begin, size_t end, size_t min_size, size_t max_loaded_gap) const
    {
        if (begin == end || all_marks.load(std::memory_order_acquire))
            return {};

        /// A mark can cross the boundary of blocks, so the last block is the one with the last byte of the last mark.
        /// What is after the last mark of the file, the granularity of its row, goes with that mark: a block that has
        /// nothing else would never be loaded otherwise, and the marks of the whole file could not be bit-packed.
        size_t first_block = findBlock(markOffset(begin));
        size_t last_block = end == num_marks ? numBlocks() - 1 : findBlock(markOffset(end - 1) + MARK_SIZE - 1);

        while (first_block <= last_block && isLoaded(first_block))
            ++first_block;
        if (first_block > last_block)
            return {};
        /// Another thread can have loaded the first block in the meantime, so the search stops at it.
        while (last_block > first_block && isLoaded(last_block))
            --last_block;

        /// Blocks in the middle that are loaded already are read once more only if that costs less than another
        /// read: the range ends before the first run of them that takes `max_loaded_gap` bytes or more, and the
        /// caller asks again for the blocks that are after the run.
        for (size_t block = first_block + 1; block < last_block; ++block)
        {
            if (!isLoaded(block))
                continue;

            size_t run_end = block + 1;
            while (run_end < last_block && isLoaded(run_end))
                ++run_end;

            if (blocks[run_end].compressed_offset - blocks[block].compressed_offset >= max_loaded_gap)
            {
                last_block = block - 1;
                break;
            }
            block = run_end;
        }

        size_t range_begin = blocks[first_block].compressed_offset;
        while (last_block + 1 < numBlocks()
            && blocks[last_block + 1].compressed_offset - range_begin < min_size
            && !isLoaded(last_block + 1))
            ++last_block;

        return FileRange{.begin = range_begin, .end = blocks[last_block + 1].compressed_offset};
    }

    /// See `MarksInCompressedFile::claimFileRange`.
    std::optional<FileRange> claimFileRange(FileRange range)
    {
        const Block * blocks_begin = blocks.data();
        const Block * blocks_end = blocks_begin + blocks.size();
        auto starts_before = [](const Block & block, size_t offset) { return block.compressed_offset < offset; };
        const Block * first = std::lower_bound(blocks_begin, blocks_end, range.begin, starts_before);
        const Block * last = std::lower_bound(first, blocks_end, range.end, starts_before);
        if (first == blocks_end || last == blocks_end || first == last
            || first->compressed_offset != range.begin || last->compressed_offset != range.end)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "The range [{}, {}) of the marks file {} does not consist of whole blocks", range.begin, range.end, file_name);

        std::unique_lock lock(loading_mutex);

        /// Wait for the ranges with blocks of this range that are being read now. Their blocks will be loaded,
        /// unless the read fails: then the range is released, and this caller reads the blocks.
        loading_finished.wait(lock, [&]
        {
            return std::ranges::none_of(loading_ranges, [&](const FileRange & loading)
            {
                return loading.begin < range.end && range.begin < loading.end;
            });
        });

        if (all_marks.load(std::memory_order_acquire))
            return {};

        size_t first_block = first - blocks_begin;
        size_t last_block = last - blocks_begin - 1;
        while (first_block <= last_block && isLoaded(first_block))
            ++first_block;
        if (first_block > last_block)
            return {};
        while (last_block > first_block && isLoaded(last_block))
            --last_block;

        FileRange res{.begin = blocks[first_block].compressed_offset, .end = blocks[last_block + 1].compressed_offset};
        {
            /// The list belongs to the object in the mark cache, not to the query.
            ServerOwnedMemoryScope server_owned_memory;
            loading_ranges.push_back(res);
        }
        return res;
    }

    void releaseFileRange(FileRange range)
    {
        {
            std::lock_guard lock(loading_mutex);
            auto it = std::ranges::find_if(loading_ranges, [&](const FileRange & loading)
            {
                return loading.begin == range.begin && loading.end == range.end;
            });
            /// It is called when a read is over, also by an exception, so it does not throw.
            chassert(it != loading_ranges.end());
            if (it != loading_ranges.end())
                loading_ranges.erase(it);
        }
        loading_finished.notify_all();
    }

    /// See `MarksInCompressedFile::addFileRange`.
    size_t addFileRange(FileRange range, PODArray<char, 4096, JemallocCacheAllocator> && data)
    {
        const Block * blocks_begin = blocks.data();
        const Block * blocks_end = blocks_begin + blocks.size();
        auto starts_before = [](const Block & block, size_t offset) { return block.compressed_offset < offset; };
        const Block * first = std::lower_bound(blocks_begin, blocks_end, range.begin, starts_before);
        const Block * last = std::lower_bound(first, blocks_end, range.end, starts_before);
        if (first == blocks_end || last == blocks_end || first->compressed_offset != range.begin || last->compressed_offset != range.end
            || data.size() != range.end - range.begin)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "The range [{}, {}) of the marks file {} does not consist of whole blocks, or its content is {} bytes",
                range.begin, range.end, file_name, data.size());

        /// The marks belong to the mark cache, not to the query that happens to load them.
        ServerOwnedMemoryScope server_owned_memory;
        std::lock_guard lock(mutex);

        if (packed)
            return 0;

        size_t first_block = first - blocks_begin;
        size_t end_block = last - blocks_begin;

        size_t num_new_blocks = 0;
        for (size_t block_idx = first_block; block_idx < end_block; ++block_idx)
        {
            if (!isLoaded(block_idx))
                ++num_new_blocks;
        }

        /// Another caller has loaded all these blocks in the meantime.
        if (!num_new_blocks)
            return 0;

        size_t res = 0;

        /// Keeps `content_of_run`, which is the blocks [run_begin, run_end) as they are in the file, and makes these
        /// blocks loaded. Nothing is decoded here: a block is decoded when a mark of it is asked for, and its checksum
        /// is validated then.
        auto keep = [&](PODArray<char, 4096, JemallocCacheAllocator> && content_of_run, size_t run_begin, size_t run_end)
        {
            loaded_ranges.push_back(std::move(content_of_run));
            const char * kept_content = loaded_ranges.back().data();
            memory_usage.fetch_add(loaded_ranges.back().allocated_bytes(), std::memory_order_relaxed);
            cache_update.store(true, std::memory_order_release);

            size_t offset_of_run = blocks[run_begin].compressed_offset;
            for (size_t block_idx = run_begin; block_idx < run_end; ++block_idx)
            {
                loaded_blocks[block_idx].store(kept_content + (blocks[block_idx].compressed_offset - offset_of_run), std::memory_order_release);
                ++num_loaded_blocks;
                /// It can be zero for a block that is new: a block can have only the end of a mark, or a granularity.
                res += firstMarkFrom(blocks[block_idx + 1].decompressed_offset) - firstMarkFrom(blocks[block_idx].decompressed_offset);
            }
        };

        if (num_new_blocks == end_block - first_block)
        {
            keep(std::move(data), first_block, end_block);
            return res;
        }

        /// Some blocks of the range are loaded already: a read of blocks around them has read them once more, or
        /// another caller has loaded them in the meantime. Their content stays where it is, because decoded blocks
        /// and readers point to it. If `data` were kept as a whole, it would hold a second copy of them, and
        /// requests that overlap would add such copies without a bound. So only the new blocks are kept, every run
        /// of them in a buffer of its own: the object never holds more than its loaded blocks take in the file.
        for (size_t run_begin = first_block; run_begin < end_block;)
        {
            if (isLoaded(run_begin))
            {
                ++run_begin;
                continue;
            }

            size_t run_end = run_begin + 1;
            while (run_end < end_block && !isLoaded(run_end))
                ++run_end;

            const char * begin_of_run = data.data() + (blocks[run_begin].compressed_offset - range.begin);
            size_t size_of_run = blocks[run_end].compressed_offset - blocks[run_begin].compressed_offset;
            keep(PODArray<char, 4096, JemallocCacheAllocator>(begin_of_run, begin_of_run + size_of_run), run_begin, run_end);
            run_begin = run_end;
        }

        return res;
    }

    /// Returns false if the marks of the whole file were bit-packed in the meantime: then the mark is to be taken from them.
    bool tryGetFromBlocks(size_t idx, MarkInCompressedFile & mark)
    {
        size_t offset = markOffset(idx);
        size_t block_idx = findBlock(offset);
        const auto * block = getDecodedBlock(block_idx);
        if (!block)
            return false;

        size_t block_end = blocks[block_idx + 1].decompressed_offset;
        if (offset + MARK_SIZE <= block_end)
        {
            mark = block->marks->get(idx - block->first_mark);
            return true;
        }

        /// The mark crosses the boundary of blocks.
        std::array<char, MARK_SIZE> data{};
        size_t size = block->tail.size;
        if (size != block_end - offset)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Inconsistent marks in block {} of {}: {} bytes of mark {}, expected {}",
                block_idx, file_name, size, idx, block_end - offset);
        memcpy(data.data(), block->tail.data.data(), size);

        while (size < data.size())
        {
            ++block_idx;
            if (block_idx >= numBlocks())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Mark {} ends after the end of {}", idx, file_name);
            block = getDecodedBlock(block_idx);
            if (!block)
                return false;

            size_t part_size = std::min(data.size() - size, static_cast<size_t>(block->head.size));
            memcpy(data.data() + size, block->head.data.data(), part_size);
            size += part_size;
        }

        mark = loadMark(data.data());
        return true;
    }

    MarkInCompressedFile get(size_t idx)
    {
        if (const auto * marks = all_marks.load(std::memory_order_acquire))
            return marks->get(idx);

        MarkInCompressedFile mark{};
        if (tryGetFromBlocks(idx, mark))
            return mark;

        return all_marks.load(std::memory_order_acquire)->get(idx);
    }
};

String MarkInCompressedFile::toString() const
{
    return "(" + DB::toString(offset_in_compressed_file) + "," + DB::toString(offset_in_decompressed_block) + ")";
}

String MarkInCompressedFile::toStringWithRows(size_t rows_num) const
{
    return "(" + DB::toString(offset_in_compressed_file) + "," + DB::toString(offset_in_decompressed_block) + "," + DB::toString(rows_num) + ")";
}

std::shared_ptr<MarksInCompressedFile> MarksInCompressedFile::create(const PlainArray & marks)
{
    Builder builder(marks.size());
    builder.addAllMarks(marks.data(), marks.size());
    return builder.finish();
}

std::shared_ptr<MarksInCompressedFile> MarksInCompressedFile::createFromCompressedFile(
    PODArray<char, 4096, JemallocCacheAllocator> && content, size_t num_rows,
    size_t num_columns, bool adaptive, const String & file_name)
{
    if (!num_columns || num_columns > (std::numeric_limits<size_t>::max() - sizeof(UInt64)) / MARK_SIZE)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid column count {} in marks file {}", num_columns, file_name);

    /// The compressed file is kept in the mark cache, so it is the server's, also when a query drops the last reference.
    ServerOwnedMemoryScope server_owned_memory;
    auto file = makeServerOwned<CompressedFile>();
    file->content = std::move(content);
    file->file_name = file_name;
    file->num_columns = num_columns;
    file->row_size = num_columns * MARK_SIZE + (adaptive ? sizeof(UInt64) : 0);
    if (num_rows > std::numeric_limits<size_t>::max() / file->row_size)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid row count {} in marks file {}", num_rows, file_name);
    file->num_marks = num_rows * num_columns;

    size_t expected_size = num_rows * file->row_size;
    size_t decompressed_offset = 0;
    ReadBufferFromMemory input(file->content.data(), file->content.size());
    CompressedMarksReader reader(&input);
    try
    {
        while (!input.eof())
        {
            size_t offset = input.count();
            size_t decompressed_size = 0;
            size_t compressed_size = 0;
            size_t total_size = reader.readCompressedData(decompressed_size, compressed_size, false);
            if (!total_size || !decompressed_size || decompressed_size > expected_size - decompressed_offset)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Unexpected size of compressed marks block at offset {}", offset);

            file->blocks.push_back(CompressedFile::Block{offset, decompressed_offset});
            decompressed_offset += decompressed_size;
        }
        if (decompressed_offset != expected_size)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unexpected decompressed size {}, expected {}", decompressed_offset, expected_size);
        file->blocks.push_back(CompressedFile::Block{file->content.size(), decompressed_offset});
        /// The mark cache charges the allocated bytes, and the initial allocation is much larger than a typical index.
        file->blocks.shrink_to_fit();
    }
    catch (Exception & e)
    {
        e.addMessage("While indexing compressed marks from {}", file_name);
        throw;
    }

    file->initDecodedBlocks();

    /// Any read from a file with a single block decodes all its marks, so there is nothing to postpone.
    if (file->numBlocks() < 2)
    {
        try
        {
            std::lock_guard lock(file->mutex);
            file->pack();
            return file->packed;
        }
        catch (Exception & e)
        {
            e.addMessage("While decoding compressed marks from {}", file_name);
            throw;
        }
    }

    auto result = makeServerOwned<MarksInCompressedFile>(
        file->num_marks, PODArray<BlockInfo, 4096, JemallocCacheAllocator>{}, PODArray<UInt64, 4096, JemallocCacheAllocator>{});
    result->compressed_file = std::move(file);
    return result;
}

std::shared_ptr<MarksInCompressedFile> MarksInCompressedFile::createForCompressedFile(
    const VectorWithMemoryTracking<CompressedBlockSizes> & block_sizes, size_t num_rows,
    size_t num_columns, bool adaptive, const String & file_name)
{
    if (!num_columns || num_columns > (std::numeric_limits<size_t>::max() - sizeof(UInt64)) / MARK_SIZE)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid column count {} in marks file {}", num_columns, file_name);

    /// The marks are kept in the mark cache, so they are the server's, also when a query drops the last reference.
    ServerOwnedMemoryScope server_owned_memory;
    auto file = makeServerOwned<CompressedFile>();
    file->file_name = file_name;
    file->num_columns = num_columns;
    file->row_size = num_columns * MARK_SIZE + (adaptive ? sizeof(UInt64) : 0);
    if (num_rows > std::numeric_limits<size_t>::max() / file->row_size)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid row count {} in marks file {}", num_rows, file_name);
    file->num_marks = num_rows * num_columns;
    file->loaded_on_demand = true;

    size_t compressed_offset = 0;
    size_t decompressed_offset = 0;
    file->blocks.reserve_exact(block_sizes.size() + 1);
    for (const auto & block : block_sizes)
    {
        file->blocks.push_back(CompressedFile::Block{compressed_offset, decompressed_offset});
        compressed_offset += block.compressed_size;
        decompressed_offset += block.decompressed_size;
    }
    file->blocks.push_back(CompressedFile::Block{compressed_offset, decompressed_offset});

    if (decompressed_offset != num_rows * file->row_size)
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "The compressed blocks of the marks file {} have {} bytes of marks, expected {}",
            file_name, decompressed_offset, num_rows * file->row_size);

    file->initDecodedBlocks();

    auto result = makeServerOwned<MarksInCompressedFile>(
        file->num_marks, PODArray<BlockInfo, 4096, JemallocCacheAllocator>{}, PODArray<UInt64, 4096, JemallocCacheAllocator>{});
    result->compressed_file = std::move(file);
    return result;
}

bool MarksInCompressedFile::isLoadedOnDemand() const
{
    return compressed_file && compressed_file->loaded_on_demand;
}

std::optional<MarksInCompressedFile::FileRange> MarksInCompressedFile::getMissingFileRange(
    size_t begin, size_t end, size_t min_size, size_t max_loaded_gap) const
{
    if (begin > end || end > num_marks)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The range of marks [{}, {}) is out of range [0, {})", begin, end, num_marks);

    if (!isLoadedOnDemand())
        return {};
    return compressed_file->getMissingFileRange(begin, end, min_size, max_loaded_gap);
}

std::optional<MarksInCompressedFile::FileRange> MarksInCompressedFile::claimFileRange(FileRange range) const
{
    if (!isLoadedOnDemand())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Only marks that are loaded on demand have ranges of their file to claim");
    return compressed_file->claimFileRange(range);
}

void MarksInCompressedFile::releaseFileRange(FileRange range) const
{
    if (!isLoadedOnDemand())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Only marks that are loaded on demand have ranges of their file to release");
    compressed_file->releaseFileRange(range);
}

size_t MarksInCompressedFile::addFileRange(FileRange range, PODArray<char, 4096, JemallocCacheAllocator> && data) const
{
    if (!isLoadedOnDemand())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Only marks that are loaded on demand take ranges of their file");
    return compressed_file->addFileRange(range, std::move(data));
}

bool MarksInCompressedFile::takeCacheUpdate() const
{
    return compressed_file
        && compressed_file->cache_update.load(std::memory_order_relaxed)
        && compressed_file->cache_update.exchange(false);
}

void MarksInCompressedFile::requestCacheUpdate() const
{
    if (compressed_file)
        compressed_file->cache_update.store(true);
}

std::shared_ptr<MarksInCompressedFile> MarksInCompressedFile::getPacked() const
{
    if (compressed_file && compressed_file->all_marks.load(std::memory_order_acquire))
        return compressed_file->packed;
    return nullptr;
}

std::shared_ptr<MarksInCompressedFile> MarksInCompressedFile::decodeAll() const
{
    if (!compressed_file)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Only marks that are decoded on demand can be decoded as a whole");
    return compressed_file->getOrMakePacked();
}

MarkInCompressedFile MarksInCompressedFile::get(size_t idx) const
{
    if (idx >= num_marks)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Mark index {} is out of range [0, {})",
            idx, num_marks);

    if (compressed_file)
        return compressed_file->get(idx);

    auto [block, offset] = lookUpMark(idx);
    size_t x = block->min_x + readBitsPacked64(packed.data(), offset, block->bits_for_x);
    size_t y = block->min_y + (readBitsPacked64(packed.data(), offset + block->bits_for_x, block->bits_for_y) << block->trailing_zero_bits_in_y);
    return MarkInCompressedFile{.offset_in_compressed_file = x, .offset_in_decompressed_block = y};
}

std::tuple<const MarksInCompressedFile::BlockInfo *, size_t> MarksInCompressedFile::lookUpMark(size_t idx) const
{
    size_t block_idx = idx / MARKS_PER_BLOCK;
    const BlockInfo & block = blocks[block_idx];
    size_t offset = block.bit_offset_in_packed_array + (idx - block_idx * MARKS_PER_BLOCK) * (block.bits_for_x + block.bits_for_y);
    return {&block, offset};
}

size_t MarksInCompressedFile::approximateMemoryUsage() const
{
    if (compressed_file)
        return sizeof(*this) + compressed_file->memory_usage.load(std::memory_order_relaxed);
    return sizeof(*this) + blocks.allocated_bytes() + packed.allocated_bytes();
}

size_t MarksInCompressedFile::packedBytes() const
{
    /// Without the last element of `packed`, which is there once per array, see `Builder::finish`.
    return blocks.size() * sizeof(BlockInfo) + (packed.empty() ? 0 : (packed.size() - 1) * sizeof(UInt64));
}

MarksInCompressedFile::MarksInCompressedFile(
    size_t num_marks_,
    PODArray<BlockInfo, 4096, JemallocCacheAllocator> && blocks_,
    PODArray<UInt64, 4096, JemallocCacheAllocator> && packed_)
    : num_marks(num_marks_)
    , blocks(std::move(blocks_))
    , packed(std::move(packed_))
{
}

MarksInCompressedFile::Builder::Builder(size_t total_marks_)
    : total_marks(total_marks_)
    , blocks((total_marks_ + MARKS_PER_BLOCK - 1) / MARKS_PER_BLOCK, BlockInfo{})
{
}

void MarksInCompressedFile::Builder::addAllMarks(const MarkInCompressedFile * marks, size_t count)
{
    chassert(pending.empty() && marks_flushed == 0);
    chassert(count == total_marks);

    while (count > 0)
    {
        size_t chunk = std::min(MARKS_PER_BLOCK, count);
        flushBlock(marks, chunk);
        marks += chunk;
        count -= chunk;
    }
}

void MarksInCompressedFile::Builder::addMarks(const MarkInCompressedFile * marks, size_t count)
{
    chassert(marks_flushed + pending.size() + count <= total_marks);

    /// If there are pending marks from a previous call, fill up that block first.
    if (!pending.empty())
    {
        size_t marks_to_copy = std::min(MARKS_PER_BLOCK - pending.size(), count);
        pending.insert(pending.end(), marks, marks + marks_to_copy);
        marks += marks_to_copy;
        count -= marks_to_copy;

        if (pending.size() == MARKS_PER_BLOCK)
        {
            flushBlock(pending.data(), pending.size());
            pending.clear();
        }
    }

    /// Process full blocks directly from input without copying.
    while (count >= MARKS_PER_BLOCK)
    {
        flushBlock(marks, MARKS_PER_BLOCK);
        marks += MARKS_PER_BLOCK;
        count -= MARKS_PER_BLOCK;
    }

    /// Buffer remaining marks for the next call.
    if (count > 0)
        pending.insert(pending.end(), marks, marks + count);
}

void MarksInCompressedFile::Builder::flushBlock(const MarkInCompressedFile * data, size_t count)
{
    chassert(count > 0 && count <= MARKS_PER_BLOCK);

    size_t block_idx = marks_flushed / MARKS_PER_BLOCK;
    BlockInfo & block = blocks[block_idx];
    block.bit_offset_in_packed_array = packed_bits;

    /// Compute block metadata: min values, bit widths.
    size_t max_x = 0;
    size_t max_y = 0;
    for (size_t i = 0; i < count; ++i)
    {
        block.min_x = std::min(block.min_x, data[i].offset_in_compressed_file);
        max_x = std::max(max_x, data[i].offset_in_compressed_file);
        block.min_y = std::min(block.min_y, data[i].offset_in_decompressed_block);
        max_y = std::max(max_y, data[i].offset_in_decompressed_block);
        block.trailing_zero_bits_in_y
            = std::min(block.trailing_zero_bits_in_y, static_cast<UInt8>(getTrailingZeroBits(data[i].offset_in_decompressed_block)));
    }

    block.bits_for_x = static_cast<UInt8>(sizeof(size_t) * 8 - getLeadingZeroBits(max_x - block.min_x));
    block.bits_for_y
        = static_cast<UInt8>(sizeof(size_t) * 8 - getLeadingZeroBits((max_y - block.min_y) >> block.trailing_zero_bits_in_y));

    /// Grow packed array to fit new bits + 1 overallocation element for writeBitsPacked64 safety.
    size_t new_bits = count * (block.bits_for_x + block.bits_for_y);
    size_t new_packed_length = (packed_bits + new_bits + 63) / 64 + 1;
    if (new_packed_length > packed.size())
        packed.resize_fill(new_packed_length);

    /// Write bit-packed deltas.
    size_t bit_offset = packed_bits;
    for (size_t i = 0; i < count; ++i)
    {
        writeBitsPacked64(packed.data(), bit_offset, data[i].offset_in_compressed_file - block.min_x);
        writeBitsPacked64(
            packed.data(),
            bit_offset + block.bits_for_x,
            (data[i].offset_in_decompressed_block - block.min_y) >> block.trailing_zero_bits_in_y);
        bit_offset += block.bits_for_x + block.bits_for_y;
    }

    packed_bits += new_bits;
    marks_flushed += count;
}

std::shared_ptr<MarksInCompressedFile> MarksInCompressedFile::Builder::finish()
{
    /// Flush remaining buffered marks (last incomplete block).
    if (!pending.empty())
    {
        flushBlock(pending.data(), pending.size());
        pending.clear();
    }

    chassert(marks_flushed == total_marks);

    /// +1 overallocation element is needed by readBitsPacked64, but only for non-empty marks.
    size_t required_length = total_marks == 0 ? 0 : (packed_bits + 63) / 64 + 1;
    if (packed.size() < required_length)
        packed.resize_fill(required_length);

    /// Shrink packed to exact size so approximateMemoryUsage reports the true
    /// compressed size without power-of-two slack from incremental growth.
    PODArray<UInt64, 4096, JemallocCacheAllocator> exact_packed;
    exact_packed.reserve_exact(required_length);
    exact_packed.resize_fill(required_length);
    if (required_length > 0)
        memcpy(exact_packed.data(), packed.data(), required_length * sizeof(UInt64));
    packed = std::move(exact_packed);

    /// Marks are kept in the mark cache, so they are the server's, also when a query drops the last reference.
    return makeServerOwned<MarksInCompressedFile>(total_marks, std::move(blocks), std::move(packed));
}

}
