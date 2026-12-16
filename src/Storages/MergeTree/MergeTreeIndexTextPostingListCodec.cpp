#include <Storages/MergeTree/MergeTreeIndexTextPostingListCodec.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/PostingListBlockCodec.h>
#include <Storages/MergeTree/PostingListSegment.h>
#include <Common/PODArray.h>
#include <Common/ProfileEvents.h>

#include <roaring/containers/containers.h>
#include <roaring/roaring.hh>
#include <roaring/roaring_array.h>

#include <cstring>
#include <limits>

namespace ProfileEvents
{
    extern const Event TextIndexDecodedArrayContainers;
    extern const Event TextIndexDecodedBitsetContainers;
    extern const Event TextIndexDecodedRunContainers;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int CORRUPTED_DATA;
}

namespace
{

/// Counters of the containers created by `SortedRowIdsBitmapBuilder`, added to the profile events in the destructor.
struct DecodedContainersStats
{
    DecodedContainersStats() = default;
    DecodedContainersStats(const DecodedContainersStats &) = delete;
    DecodedContainersStats & operator=(const DecodedContainersStats &) = delete;

    ~DecodedContainersStats()
    {
        auto add = [](ProfileEvents::Event event, size_t value)
        {
            if (value)
                ProfileEvents::increment(event, value);
        };

        add(ProfileEvents::TextIndexDecodedArrayContainers, array_containers);
        add(ProfileEvents::TextIndexDecodedBitsetContainers, bitset_containers);
        add(ProfileEvents::TextIndexDecodedRunContainers, run_containers);
    }

    size_t array_containers = 0;
    size_t bitset_containers = 0;
    size_t run_containers = 0;
};

/// Builds a bitmap from strictly increasing row ids one container (2^16 row ids with the same high bits) at a time,
/// with the container types `addMany` would create: arrays of up to `DEFAULT_MAX_SIZE` values, bitsets above it.
/// Consecutive row ids become one run instead, where it is smaller than an array of them.
class SortedRowIdsBitmapBuilder
{
public:
    SortedRowIdsBitmapBuilder(PostingList & postings_, size_t max_row_ids)
        : postings(postings_)
    {
        chassert(postings.isEmpty());
        window.resize(std::min<size_t>(max_row_ids, 1 << 16));
    }

    void add(std::span<const UInt32> row_ids)
    {
        bool not_increasing = row_ids.front() < next_min_row_id;
        for (size_t i = 1; i < row_ids.size(); ++i)
            not_increasing |= row_ids[i] <= row_ids[i - 1];

        if (not_increasing)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Corrupted posting list segment: row ids are not strictly increasing");

        next_min_row_id = static_cast<UInt64>(row_ids.back()) + 1;

        if (row_ids.front() >> 16 == row_ids.back() >> 16)
        {
            setKey(row_ids.front() >> 16);
            chassert(window_size + row_ids.size() <= window.size());
            UInt16 * out = window.data() + window_size;
            for (size_t i = 0; i < row_ids.size(); ++i)
                out[i] = static_cast<UInt16>(row_ids[i]);
            window_size += row_ids.size();
            return;
        }

        for (const UInt32 row_id : row_ids)
        {
            setKey(row_id >> 16);
            chassert(window_size < window.size());
            window[window_size++] = static_cast<UInt16>(row_id);
        }
    }

    void finish()
    {
        if (window_size != 0)
            flush();
    }

private:
    void setKey(UInt32 new_key)
    {
        if (window_size != 0 && new_key != key)
            flush();
        key = new_key;
    }

    void flush()
    {
        auto & high_low_container = postings.roaring.high_low_container;

        /// `ra_append` ignores a failure to grow the container directory, so grow it first.
        if (!roaring::internal::extend_array(&high_low_container, 1))
            throwCannotAllocate();

        if (roaring::internal::run_container_serialized_size_in_bytes(1)
                < roaring::internal::array_container_serialized_size_in_bytes(static_cast<int32_t>(window_size))
            && static_cast<size_t>(window[window_size - 1] - window[0]) + 1 == window_size)
        {
            auto * run = roaring::internal::run_container_create_range(window[0], static_cast<UInt32>(window[window_size - 1]) + 1);
            if (!run)
                throwCannotAllocate();

            roaring::internal::ra_append(&high_low_container, static_cast<UInt16>(key), run, RUN_CONTAINER_TYPE);
            ++stats.run_containers;
        }
        else if (window_size <= roaring::internal::DEFAULT_MAX_SIZE)
        {
            auto * array = roaring::internal::array_container_create_given_capacity(static_cast<int32_t>(window_size));
            if (!array)
                throwCannotAllocate();

            memcpy(array->array, window.data(), window_size * sizeof(UInt16));
            array->cardinality = static_cast<int32_t>(window_size);
            roaring::internal::ra_append(&high_low_container, static_cast<UInt16>(key), array, ARRAY_CONTAINER_TYPE);
            ++stats.array_containers;
        }
        else
        {
            auto * bitset = roaring::internal::bitset_container_create();
            if (!bitset)
                throwCannotAllocate();

            /// The word being filled is stored on every step and reset without a branch: a branch on the change
            /// of the word is taken at a position that depends on the data, and is mispredicted for irregular row ids.
            size_t word_index = window[0] >> 6;
            UInt64 word = 0;
            for (size_t i = 0; i < window_size; ++i)
            {
                const size_t next_word_index = window[i] >> 6;
                bitset->words[word_index] = word;
                word = (next_word_index == word_index ? word : 0) | (UInt64(1) << (window[i] & 63));
                word_index = next_word_index;
            }
            bitset->words[word_index] = word;
            bitset->cardinality = static_cast<int32_t>(window_size);
            roaring::internal::ra_append(&high_low_container, static_cast<UInt16>(key), bitset, BITSET_CONTAINER_TYPE);
            ++stats.bitset_containers;
        }

        window_size = 0;
    }

    [[noreturn]] static void throwCannotAllocate()
    {
        throw Exception(ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Cannot allocate memory for a posting list bitmap");
    }

    PostingList & postings;
    /// The low 16 bits of the row ids of the container with high bits `key`.
    PODArray<UInt16> window;
    size_t window_size = 0;
    UInt32 key = 0;
    UInt64 next_min_row_id = 0;
    DecodedContainersStats stats;
};

}

static_assert(IPostingListEncoder::append_granularity % IPostingListBlockCodec::BLOCK_SIZE == 0,
    "append_granularity must be a multiple of the physical block size of the segmented posting list codec");

/// Returns `num_bytes` contiguous bytes read from `in` and advances it past them.
/// Points into the buffer of `in` if the data is already there, into `buffer` otherwise.
static const char * readContiguousBytes(ReadBuffer & in, size_t num_bytes, PaddedPODArray<char> & buffer)
{
    if (in.position() && static_cast<size_t>(in.buffer().end() - in.position()) >= num_bytes)
    {
        const char * data = in.position();
        in.position() += num_bytes;
        return data;
    }

    buffer.resize(num_bytes);
    in.readStrict(buffer.data(), num_bytes);
    return buffer.data();
}

/// Rounds the segment size up to a multiple of `BLOCK_SIZE`. A size too large to be rounded up within `size_t` means
/// an unbounded segment anyway, so it is rounded down to the largest multiple instead of wrapping around to zero.
static size_t roundUpSegmentSize(size_t segment_size)
{
    constexpr size_t block_size = IPostingListBlockCodec::BLOCK_SIZE;
    constexpr size_t max_segment_size = std::numeric_limits<size_t>::max() / block_size * block_size;
    if (segment_size > max_segment_size)
        return max_segment_size;
    return segment_size / block_size * block_size + (segment_size % block_size != 0 ? block_size : 0);
}

SegmentedPostingListCodec::SegmentedPostingListCodec(IPostingListCodec::Type block_codec_type_, size_t segment_size_)
    : segment_size(roundUpSegmentSize(segment_size_))
    , block_codec(createPostingListBlockCodec(block_codec_type_))
{
    compressed_data.reserve(BLOCK_SIZE);
    block_values.reserve(BLOCK_SIZE);
}

/// Previous appends must not have left a partial block in the open segment.
/// (see the contract in `IPostingListEncoder::append_granularity`).
void SegmentedPostingListCodec::append(std::span<const UInt32> row_ids)
{
    chassert(!row_ids.empty());
    chassert(segment_size != 0);
    chassert(row_ids_in_current_segment % BLOCK_SIZE == 0);

    total_row_ids += row_ids.size();

    /// Split the input into segments of `segment_size` row ids, and each segment into blocks of BLOCK_SIZE.
    for (size_t pos = 0; pos < row_ids.size();)
    {
        if (row_ids_in_current_segment == 0)
        {
            auto & descriptor = segment_descriptors.emplace_back();
            descriptor.row_id_begin = row_ids[pos];
            descriptor.compressed_data_offset = compressed_data.size();
            segment_block_metas.emplace_back();
            prev_row_id = row_ids[pos];
        }

        const size_t rows_in_chunk = std::min(segment_size - row_ids_in_current_segment, row_ids.size() - pos);

        for (size_t offset = 0; offset < rows_in_chunk; offset += BLOCK_SIZE)
        {
            const size_t block_size = std::min(BLOCK_SIZE, rows_in_chunk - offset);
            encodeBlock(row_ids.subspan(pos + offset, block_size));
        }

        pos += rows_in_chunk;
        row_ids_in_current_segment += rows_in_chunk;

        /// Seal the full segment: the next chunk (or the next call) starts a new one.
        if (row_ids_in_current_segment == segment_size)
            row_ids_in_current_segment = 0;
    }
}

SegmentedPostingListCodec::SegmentData SegmentedPostingListCodec::readSegmentData(ReadBuffer & in, UInt64 max_cardinality, PaddedPODArray<char> & buffer)
{
    SegmentData segment_data;
    auto & header = segment_data.header;
    header.read(in);

    /// The segment header is self-describing: create the block codec it was written with.
    block_codec = createPostingListBlockCodec(header.codec_type);
    prev_row_id = header.first_row_id;

    /// The header comes from disk: bound the sizes it claims before growing any buffer to them.
    if (header.cardinality == 0 || header.cardinality > max_cardinality)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted posting list segment: cardinality {} is not in the range [1, {}] allowed by the token metadata",
            header.cardinality, max_cardinality);
    }

    const UInt64 max_blocks = (header.cardinality + BLOCK_SIZE - 1) / BLOCK_SIZE;
    const UInt64 max_payload_bytes = max_blocks * block_codec->maxBlockBytes();

    if (header.payload_bytes > max_payload_bytes)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted posting list segment: payload of {} bytes exceeds the upper bound of {} bytes for {} row ids",
            header.payload_bytes, max_payload_bytes, header.cardinality);
    }

    const char * payload_data = readContiguousBytes(in, header.payload_bytes, buffer);
    segment_data.payload = std::span(reinterpret_cast<const std::byte *>(payload_data), header.payload_bytes);
    return segment_data;
}

void SegmentedPostingListCodec::readBlockIndex(
    ReadBuffer & in,
    UInt64 cardinality,
    UInt32 first_row_id,
    UInt64 payload_bytes,
    PaddedPODArray<UInt32> & block_last_row_ids,
    PaddedPODArray<UInt64> & block_offsets)
{
    const UInt64 expected_num_blocks = (cardinality + BLOCK_SIZE - 1) / BLOCK_SIZE;
    UInt64 num_blocks = 0;
    readVarUInt(num_blocks, in);

    if (num_blocks == 0 || num_blocks != expected_num_blocks)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted posting list segment: the Index Section has {} blocks while {} row ids take {} blocks",
            num_blocks, cardinality, expected_num_blocks);
    }

    block_last_row_ids.resize(num_blocks);
    for (size_t i = 0; i < num_blocks; ++i)
    {
        block_last_row_ids[i] = Header::readUInt32(in, "block last row id");

        if (i > 0 && block_last_row_ids[i] <= block_last_row_ids[i - 1])
        {
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Corrupted posting list segment: last row ids of blocks are not strictly increasing at block {}: previous = {}, current = {}",
                i, block_last_row_ids[i - 1], block_last_row_ids[i]);
        }
    }

    if (block_last_row_ids.front() < first_row_id)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted posting list segment: the first block ends at row id {} before the segment starts at row id {}",
            block_last_row_ids.front(), first_row_id);
    }

    block_offsets.resize(num_blocks);
    for (size_t i = 0; i < num_blocks; ++i)
    {
        readVarUInt(block_offsets[i], in);

        if (block_offsets[i] >= payload_bytes)
        {
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Corrupted posting list segment: offset {} of block {} is outside the payload of {} bytes",
                block_offsets[i], i, payload_bytes);
        }

        if (i > 0 && block_offsets[i] <= block_offsets[i - 1])
        {
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Corrupted posting list segment: offsets of blocks are not strictly increasing at block {}: previous = {}, current = {}",
                i, block_offsets[i - 1], block_offsets[i]);
        }
    }
}

void SegmentedPostingListCodec::decodeSelectedBlocks(const PostingListSegment & segment, IPostingListBlockFilter & filter, PostingList & postings)
{
    const auto block_codec = createPostingListBlockCodec(segment.codec_type);
    PaddedPODArray<UInt32> block_row_ids(BLOCK_SIZE);
    SortedRowIdsBitmapBuilder builder(postings, segment.doc_count);

    /// `readPostingListSegment` checked that the block offsets are inside the payload and strictly increasing.
    for (size_t i = 0; i < segment.block_count; ++i)
    {
        /// A block restores its deltas from the last row id of the previous block, the first block from the first row id of the segment.
        const UInt32 base = i == 0 ? segment.first_row_id : segment.block_last_row_ids[i - 1];
        if (!filter.needBlock(i == 0 ? base : base + 1, segment.block_last_row_ids[i]))
            continue;

        const size_t begin = segment.block_offsets[i];
        const size_t end = i + 1 < segment.block_count ? segment.block_offsets[i + 1] : segment.payload_buffer.size();
        std::span<const std::byte> block_data(reinterpret_cast<const std::byte *>(segment.payload_buffer.data()) + begin, end - begin);
        std::span<UInt32> row_ids(block_row_ids.data(), i + 1 == segment.block_count && segment.tail_size ? segment.tail_size : BLOCK_SIZE);

        const size_t consumed_bytes = block_codec->decodeBlock(block_data, row_ids.size(), row_ids, base);
        if (consumed_bytes != end - begin || row_ids.back() != segment.block_last_row_ids[i])
        {
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Corrupted posting list segment: block {} of {} bytes ends at row id {} after {} bytes while its Index Section entry is {}",
                i, end - begin, row_ids.back(), consumed_bytes, segment.block_last_row_ids[i]);
        }

        builder.add(row_ids);
    }

    builder.finish();
}

void SegmentedPostingListCodec::decodeAllBlocks(const PostingListSegment & segment, PostingList & postings)
{
    struct AllBlocksFilter final : IPostingListBlockFilter
    {
        bool needBlock(UInt32, UInt32) override { return true; }
    };

    AllBlocksFilter filter;
    decodeSelectedBlocks(segment, filter, postings);
}

void SegmentedPostingListCodec::decode(ReadBuffer & in, UInt64 max_cardinality, PostingList & postings, PaddedPODArray<char> & buffer)
{
    auto segment_data = readSegmentData(in, max_cardinality, buffer);

    const size_t num_blocks = segment_data.header.cardinality / BLOCK_SIZE;
    const size_t tail_size = segment_data.header.cardinality % BLOCK_SIZE;

    block_values.resize(BLOCK_SIZE);
    SortedRowIdsBitmapBuilder builder(postings, segment_data.header.cardinality);

    for (size_t i = 0; i < num_blocks; i++)
    {
        decodeBlock(segment_data.payload, std::span(block_values.data(), BLOCK_SIZE));
        builder.add(std::span(block_values.data(), BLOCK_SIZE));
    }
    if (tail_size)
    {
        decodeBlock(segment_data.payload, std::span(block_values.data(), tail_size));
        builder.add(std::span(block_values.data(), tail_size));
    }
    builder.finish();
}

void SegmentedPostingListCodec::decode(ReadBuffer & in, UInt64 max_cardinality, PaddedPODArray<UInt32> & row_ids, PaddedPODArray<char> & buffer)
{
    auto segment_data = readSegmentData(in, max_cardinality, buffer);

    const size_t num_blocks = segment_data.header.cardinality / BLOCK_SIZE;
    const size_t tail_size = segment_data.header.cardinality % BLOCK_SIZE;

    size_t out_pos = row_ids.size();
    row_ids.resize(out_pos + segment_data.header.cardinality);

    for (size_t i = 0; i < num_blocks; i++)
    {
        decodeBlock(segment_data.payload, std::span(row_ids.data() + out_pos, BLOCK_SIZE));
        out_pos += BLOCK_SIZE;
    }
    if (tail_size)
        decodeBlock(segment_data.payload, std::span(row_ids.data() + out_pos, tail_size));
}

void SegmentedPostingListCodec::serializeTo(WriteBuffer & out, TokenPostingsInfo & info) const
{
    info.offsets.reserve(segment_descriptors.size());
    info.ranges.reserve(segment_descriptors.size());

    for (size_t seg_idx = 0; seg_idx < segment_descriptors.size(); ++seg_idx)
    {
        const auto & descriptor = segment_descriptors[seg_idx];
        info.offsets.emplace_back(out.count());
        info.ranges.emplace_back(descriptor.row_id_begin, descriptor.row_id_end);

        const auto & block_metas = segment_block_metas[seg_idx].metas;
        Header header(descriptor.compressed_data_size, descriptor.cardinality, descriptor.row_id_begin);

        header.write(out, block_codec->type());
        out.write(compressed_data.data() + descriptor.compressed_data_offset, descriptor.compressed_data_size);

        /// Index Section: append per-block metadata after segment payload.
        /// This allows PostingListCursor to binary-search for blocks without decoding the entire segment.
        /// The cursor reads header + payload + Index Section sequentially, so no offset storage is needed in the dictionary.
        writeVarUInt(block_metas.size(), out);

        for (const auto & meta : block_metas)
            writeVarUInt(meta.last_row_id, out);

        for (const auto & meta : block_metas)
            writeVarUInt(meta.relative_offset, out);
    }
}

void SegmentedPostingListCodec::encodeBlock(std::span<const UInt32> block_row_ids)
{
    chassert(block_codec);
    chassert(!block_row_ids.empty() && block_row_ids.size() <= BLOCK_SIZE);

    /// Compute the deltas into the scratch buffer.
    /// The first element written by `adjacent_difference` is the value itself,
    /// so adjust it to the delta from the last row id of the previous block.
    block_values.resize(block_row_ids.size());
    std::adjacent_difference(block_row_ids.begin(), block_row_ids.end(), block_values.begin());
    block_values[0] = block_row_ids.front() - prev_row_id;
    prev_row_id = block_row_ids.back();

    auto & segment_descriptor = segment_descriptors.back();
    segment_descriptor.cardinality += block_row_ids.size();
    segment_descriptor.row_id_end = block_row_ids.back();

    /// Record packed block metadata for V2 Index Section.
    auto & block_meta = segment_block_metas.back().metas.emplace_back();
    block_meta.last_row_id = block_row_ids.back();
    block_meta.relative_offset = compressed_data.size() - segment_descriptor.compressed_data_offset;

    block_codec->encodeBlock(block_values, compressed_data);

    segment_descriptor.compressed_data_size = compressed_data.size() - segment_descriptor.compressed_data_offset;
}

void SegmentedPostingListCodec::decodeBlock(std::span<const std::byte> & in, std::span<uint32_t> out)
{
    chassert(!out.empty() && out.size() <= BLOCK_SIZE);
    chassert(block_codec);

    /// `in` is the remaining segment payload: a full block self-delimits, and the final tail block sees exactly
    /// its own bytes remaining (the Index Section is not part of this buffer). We only need `in` advanced past it.
    block_codec->decodeBlock(in, out.size(), out, prev_row_id);
    prev_row_id = out.back();
}

void SegmentedPostingListEncoder::finalize(WriteBuffer & out, TokenPostingsInfo & info)
{
    using enum PostingsSerialization::Flags;

    impl.serializeTo(out, info);

    info.header |= IsCompressed;
    info.header |= HasBlockIndex;

    if (info.offsets.size() == 1)
        info.header |= SingleBlock;
}

void SegmentedPostingListCodecBase::decode(ReadBuffer & in, UInt64 max_cardinality, PostingList & postings, PaddedPODArray<char> & buffer) const
{
    SegmentedPostingListCodec impl;
    impl.decode(in, max_cardinality, postings, buffer);
}

void SegmentedPostingListCodecBase::decode(ReadBuffer & in, UInt64 max_cardinality, PaddedPODArray<UInt32> & row_ids, PaddedPODArray<char> & buffer) const
{
    SegmentedPostingListCodec impl;
    impl.decode(in, max_cardinality, row_ids, buffer);
}

std::unique_ptr<IPostingListEncoder> SegmentedPostingListCodecBase::createEncoder(size_t segment_size) const
{
    return std::make_unique<SegmentedPostingListEncoder>(getType(), segment_size);
}

void PostingListEncoderNone::append(std::span<const UInt32> row_ids)
{
    chassert(!row_ids.empty());
    total_row_ids += row_ids.size();

    while (!row_ids.empty())
    {
        auto chunk = row_ids.first(std::min(segment_size - rows_in_current_segment, row_ids.size()));
        row_ids = row_ids.subspan(chunk.size());

        current_segment.addMany(chunk.size(), chunk.data());
        rows_in_current_segment += chunk.size();

        if (rows_in_current_segment == segment_size)
            finishSegment();
    }
}

void PostingListEncoderNone::finishSegment()
{
    /// Reduces the in-memory and serialized size of the bitmap by using run containers.
    current_segment.runOptimize();
    segments.push_back(std::move(current_segment));
    current_segment = PostingList{};
    rows_in_current_segment = 0;
}

void PostingListEncoderNone::finalize(WriteBuffer & out, TokenPostingsInfo & info)
{
    using enum PostingsSerialization::Flags;

    if (rows_in_current_segment != 0)
        finishSegment();

    /// Local buffer freed after this call: a per-accumulator member would keep one buffer
    /// alive per token until the whole granule is serialized, inflating peak memory.
    std::vector<char> serialize_buffer;

    for (const auto & segment : segments)
    {
        info.offsets.emplace_back(out.count());
        info.ranges.emplace_back(segment.minimum(), segment.maximum());

        size_t num_bytes = roaring::api::roaring_bitmap_portable_size_in_bytes(&segment.roaring);
        writeVarUInt(num_bytes, out);

        serialize_buffer.resize(num_bytes);
        roaring::api::roaring_bitmap_portable_serialize(&segment.roaring, serialize_buffer.data());
        out.write(serialize_buffer.data(), num_bytes);
    }

    if (info.offsets.size() == 1)
        info.header |= SingleBlock;
}

std::unique_ptr<IPostingListEncoder> PostingListCodecNone::createEncoder(size_t segment_size) const
{
    return std::make_unique<PostingListEncoderNone>(segment_size);
}

/// Upper bound of the portable serialization of a Roaring bitmap with at most `max_cardinality` values.
/// Every container takes at most 2 bytes per value: arrays hold up to 4096 values of 2 bytes, bitsets take 8192 bytes
/// for more values, and `runOptimize` turns them into runs only when the runs are smaller (see `finishSegment`).
/// The header takes 8 bytes plus at most 9 bytes per container, and every container holds at least one value.
/// `max_cardinality` also comes from disk, so the bound has to saturate: a wrapped product is a huge
/// number again and would let any size prefix through the check this feeds.
static UInt64 getMaxPortableBitmapBytes(UInt64 max_cardinality)
{
    if (max_cardinality > (std::numeric_limits<UInt64>::max() - 8) / 11)
        return std::numeric_limits<UInt64>::max();
    return 8 + 11 * max_cardinality;
}

void PostingListCodecNone::decode(ReadBuffer & in, UInt64 max_cardinality, PostingList & postings, PaddedPODArray<char> & buffer) const
{
    size_t num_bytes = 0;
    readVarUInt(num_bytes, in);

    /// The size prefix comes from disk: bound it before growing any buffer to it.
    const UInt64 max_bytes = getMaxPortableBitmapBytes(max_cardinality);
    if (num_bytes > max_bytes)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted posting list segment: bitmap of {} bytes exceeds the upper bound of {} bytes for {} row ids",
            num_bytes, max_bytes, max_cardinality);
    }

    postings = PostingList::readSafe(readContiguousBytes(in, num_bytes, buffer), num_bytes);

    /// The bitmap is bounded by its size prefix; its row ids are bounded by the token metadata.
    if (postings.cardinality() > max_cardinality)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted posting list segment: cardinality {} exceeds the upper bound {} allowed by the token metadata",
            postings.cardinality(), max_cardinality);
    }
}

void PostingListCodecNone::decode(ReadBuffer & in, UInt64 max_cardinality, PaddedPODArray<UInt32> & row_ids, PaddedPODArray<char> & buffer) const
{
    PostingList postings;
    decode(in, max_cardinality, postings, buffer);

    size_t old_size = row_ids.size();
    row_ids.resize(old_size + postings.cardinality());
    postings.toUint32Array(row_ids.data() + old_size);
}

}

