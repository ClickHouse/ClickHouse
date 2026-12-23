#include <Storages/MergeTree/MergeTreeIndexTextPostingListCodec.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/PostingListBlockCodec.h>
#include <Storages/MergeTree/PostingListSegment.h>
#include <Storages/MergeTree/PostingsBlockFilter.h>
#include <Common/PODArray.h>
#include <Common/ProfileEvents.h>

#include <roaring/containers/containers.h>
#include <roaring/roaring.hh>
#include <roaring/roaring_array.h>

#include <algorithm>
#include <cstring>
#include <limits>
#include <numeric>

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
    extern const int SUPPORT_IS_DISABLED;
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
/// The block codecs check the order of the row ids while decoding them (see `IPostingListBlockCodec::decodeBlock`).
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

SegmentedPostingListCodec::SegmentedPostingListCodec(TextIndexScoringKind scoring_)
    : scoring(scoring_)
{
}

SegmentedPostingListCodec::SegmentedPostingListCodec(IPostingListCodec::Type block_codec_type_, size_t segment_size_, TextIndexScoringKind scoring_)
    : segment_size(roundUpSegmentSize(segment_size_))
    , scoring(scoring_)
    , block_codec(createPostingListBlockCodec(block_codec_type_))
    , weights_codec(hasScoring() ? createWeightsCodec(scoring, block_codec_type_) : nullptr)
{
    /// Reserve the buffers: the first `push_back` into an empty `PODArray` would allocate 4 KiB,
    /// while the builder of an index keeps an encoder for each token with more than a block of row ids.
    compressed_data.reserve(BLOCK_SIZE);
    if (hasScoring())
        compressed_weights.reserve(BLOCK_SIZE);
    block_values.reserve(BLOCK_SIZE);
}

bool SegmentedPostingListCodec::hasScoring() const
{
    return scoring != TextIndexScoringKind::None;
}

/// Previous appends must not have left a partial block in the open segment.
/// (see the contract in `IPostingListEncoder::append_granularity`).
void SegmentedPostingListCodec::append(std::span<const UInt32> row_ids, std::span<const UInt32> weights, const PostingListBuildContext & context)
{
    chassert(!row_ids.empty());
    chassert(segment_size != 0);
    chassert(row_ids_in_current_segment % BLOCK_SIZE == 0);
    chassert(context.scoring == scoring);
    chassert(weights.empty() || (hasScoring() && weights.size() == row_ids.size()));

    std::span<const UInt8> doc_lengths;
    if (hasScoring())
    {
        chassert(context.doc_lengths && !context.doc_lengths->empty());
        doc_lengths = *context.doc_lengths;

        /// The row ids of a merge are decoded from disk, and `encodeBlock` uses them to index `doc_lengths`.
        /// They are sorted by the format, so the two ends bound them all.
        const UInt32 first_row_id = context.doc_lengths_first_row_id;
        if (row_ids.front() < first_row_id || row_ids.back() - first_row_id >= doc_lengths.size())
        {
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Corrupted data in text index: row ids [{}, {}] are outside of the {} document lengths starting at row {}",
                row_ids.front(), row_ids.back(), doc_lengths.size(), first_row_id);
        }
    }

    total_row_ids += row_ids.size();

    /// Split the input into segments of `segment_size` row ids, and each segment into blocks of BLOCK_SIZE.
    for (size_t pos = 0; pos < row_ids.size();)
    {
        if (row_ids_in_current_segment == 0)
        {
            auto & descriptor = segment_descriptors.emplace_back();
            descriptor.row_id_begin = row_ids[pos];
            descriptor.compressed_data_offset = compressed_data.size();
            descriptor.compressed_weights_offset = compressed_weights.size();
            segment_block_metas.emplace_back();
            prev_row_id = row_ids[pos];
        }

        const size_t rows_in_chunk = std::min(segment_size - row_ids_in_current_segment, row_ids.size() - pos);

        for (size_t offset = 0; offset < rows_in_chunk; offset += BLOCK_SIZE)
        {
            const size_t block_size = std::min(BLOCK_SIZE, rows_in_chunk - offset);
            const std::span<const UInt32> block_weights = weights.empty() ? weights : weights.subspan(pos + offset, block_size);

            encodeBlock(
                row_ids.subspan(pos + offset, block_size),
                block_weights,
                doc_lengths,
                context.doc_lengths_first_row_id);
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
    const bool has_weights = hasScoring();
    header.read(in, has_weights);

    /// The segment header is self-describing: create the block codec it was written with.
    /// The codec of the weights is not persisted: it is determined by the scoring kind and the codec of the row ids.
    block_codec = createPostingListBlockCodec(header.codec_type);
    weights_codec = has_weights ? createWeightsCodec(scoring, header.codec_type) : nullptr;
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

/// Reads the number of blocks at the start of the Index Section and checks it against `cardinality`.
static UInt64 readBlockIndexSize(ReadBuffer & in, UInt64 cardinality)
{
    const UInt64 expected_num_blocks = (cardinality + IPostingListBlockCodec::BLOCK_SIZE - 1) / IPostingListBlockCodec::BLOCK_SIZE;
    UInt64 num_blocks = 0;
    readVarUInt(num_blocks, in);

    if (num_blocks == 0 || num_blocks != expected_num_blocks)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted posting list segment: the Index Section has {} blocks while {} row ids take {} blocks",
            num_blocks, cardinality, expected_num_blocks);
    }

    return num_blocks;
}

/// Steps over the Index Section: the number of blocks, then the last row id and the offset of each block.
static void skipBlockIndex(ReadBuffer & in, UInt64 cardinality)
{
    const UInt64 num_blocks = readBlockIndexSize(in, cardinality);

    for (UInt64 i = 0; i < 2 * num_blocks; ++i)
        ignoreVarUInt(in);
}

void SegmentedPostingListCodec::readBlockIndex(
    ReadBuffer & in,
    UInt64 cardinality,
    UInt32 first_row_id,
    UInt64 payload_bytes,
    PaddedPODArray<UInt32> & block_last_row_ids,
    PaddedPODArray<UInt64> & block_offsets)
{
    const UInt64 num_blocks = readBlockIndexSize(in, cardinality);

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

void SegmentedPostingListCodec::decodeSelectedBlocks(const PostingListSegment & segment, PostingsBlockFilter & filter, PostingList & postings)
{
    const auto block_codec = createPostingListBlockCodec(segment.codec_type);
    PaddedPODArray<UInt32> block_row_ids(BLOCK_SIZE);
    SortedRowIdsBitmapBuilder builder(postings, segment.doc_count);

    /// `readPostingListSegment` checked that the block offsets are inside the payload and strictly increasing.
    for (size_t i = 0; i < segment.block_count; ++i)
    {
        /// The row id from which the block restores its deltas: the last one of the previous block.
        /// The first block restores them from its own first row id.
        const bool is_first_block = i == 0;
        const UInt32 base_row_id = is_first_block ? segment.first_row_id : segment.block_last_row_ids[i - 1];
        const UInt32 min_row_id = is_first_block ? base_row_id : base_row_id + 1;

        if (!filter.needBlock(min_row_id, segment.block_last_row_ids[i]))
            continue;

        const size_t begin = segment.block_offsets[i];
        const size_t end = i + 1 < segment.block_count ? segment.block_offsets[i + 1] : segment.payload_buffer.size();

        const bool is_tail_block = segment.tail_size != 0 && i + 1 == segment.block_count;
        const size_t block_size = is_tail_block ? segment.tail_size : BLOCK_SIZE;

        std::span<const std::byte> block_data(reinterpret_cast<const std::byte *>(segment.payload_buffer.data()) + begin, end - begin);
        std::span<UInt32> row_ids(block_row_ids.data(), block_size);

        const size_t consumed_bytes = block_codec->decodeBlock(block_data, block_size, row_ids, base_row_id, is_first_block);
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
    block_codec = createPostingListBlockCodec(segment.codec_type);
    prev_row_id = segment.first_row_id;

    std::span<const std::byte> payload(reinterpret_cast<const std::byte *>(segment.payload_buffer.data()), segment.payload_buffer.size());
    decodeRowIdsToBitmap(payload, segment.doc_count, postings);
}

std::span<const std::byte> SegmentedPostingListCodec::readWeightsData(ReadBuffer & in, const Header & header, PaddedPODArray<char> & buffer)
{
    chassert(weights_codec);
    skipBlockIndex(in, header.cardinality);

    /// The weights end with the arrays of the per-block `min_dl_byte` and `max_weight_minus_one`.
    const UInt64 num_blocks = (header.cardinality + BLOCK_SIZE - 1) / BLOCK_SIZE;
    const UInt64 arrays_bytes = 2 * num_blocks;
    const UInt64 max_weights_bytes = arrays_bytes + num_blocks * weights_codec->maxBlockBytes();

    if (header.weights_bytes < arrays_bytes || header.weights_bytes > max_weights_bytes)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted posting list segment: weights of {} bytes are not in the range [{}, {}] for {} row ids",
            header.weights_bytes, arrays_bytes, max_weights_bytes, header.cardinality);
    }

    const char * weights_data = readContiguousBytes(in, header.weights_bytes, buffer);
    return std::span(reinterpret_cast<const std::byte *>(weights_data), header.weights_bytes - arrays_bytes);
}

void SegmentedPostingListCodec::decode(ReadBuffer & in, UInt64 max_cardinality, PostingList & postings, PaddedPODArray<char> & buffer)
{
    auto segment_data = readSegmentData(in, max_cardinality, buffer);
    decodeRowIdsToBitmap(segment_data.payload, segment_data.header.cardinality, postings);
}

void SegmentedPostingListCodec::decodeRowIdsToBitmap(std::span<const std::byte> payload, size_t cardinality, PostingList & postings)
{
    const size_t num_blocks = cardinality / BLOCK_SIZE;
    const size_t tail_size = cardinality % BLOCK_SIZE;

    block_values.resize(BLOCK_SIZE);
    SortedRowIdsBitmapBuilder builder(postings, cardinality);

    for (size_t i = 0; i < num_blocks; i++)
    {
        decodeBlock(payload, std::span(block_values.data(), BLOCK_SIZE), /*is_first_block=*/ i == 0);
        builder.add(std::span(block_values.data(), BLOCK_SIZE));
    }
    if (tail_size)
    {
        decodeBlock(payload, std::span(block_values.data(), tail_size), /*is_first_block=*/ num_blocks == 0);
        builder.add(std::span(block_values.data(), tail_size));
    }
    builder.finish();
}

void SegmentedPostingListCodec::decode(ReadBuffer & in, UInt64 max_cardinality, PaddedPODArray<UInt32> & row_ids, PaddedPODArray<char> & buffer)
{
    auto segment_data = readSegmentData(in, max_cardinality, buffer);
    decodeRowIdsToArray(segment_data, row_ids);
}

void SegmentedPostingListCodec::decodeRowIdsToArray(SegmentData & segment_data, PaddedPODArray<UInt32> & row_ids)
{
    const size_t num_blocks = segment_data.header.cardinality / BLOCK_SIZE;
    const size_t tail_size = segment_data.header.cardinality % BLOCK_SIZE;

    size_t out_pos = row_ids.size();
    row_ids.resize(out_pos + segment_data.header.cardinality);

    for (size_t i = 0; i < num_blocks; i++)
    {
        decodeBlock(segment_data.payload, std::span(row_ids.data() + out_pos, BLOCK_SIZE), /*is_first_block=*/ i == 0);
        out_pos += BLOCK_SIZE;
    }
    if (tail_size)
        decodeBlock(segment_data.payload, std::span(row_ids.data() + out_pos, tail_size), /*is_first_block=*/ num_blocks == 0);
}

void SegmentedPostingListCodec::decodeWithWeights(ReadBuffer & in, UInt64 max_cardinality, PaddedPODArray<UInt32> & row_ids, PaddedPODArray<UInt32> & weights, PaddedPODArray<char> & buffer)
{
    /// This entry point is used only when the posting list carries weights.
    chassert(hasScoring());
    auto segment_data = readSegmentData(in, max_cardinality, buffer);

    /// The row ids may point into `buffer`, which the weights reuse, so decode them first.
    decodeRowIdsToArray(segment_data, row_ids);
    auto weights_data = readWeightsData(in, segment_data.header, buffer);

    const size_t num_blocks = segment_data.header.cardinality / BLOCK_SIZE;
    const size_t tail_size = segment_data.header.cardinality % BLOCK_SIZE;

    for (size_t i = 0; i < num_blocks; i++)
        decodeWeights(weights_data, BLOCK_SIZE, weights);
    if (tail_size)
        decodeWeights(weights_data, tail_size, weights);

    if (!weights_data.empty())
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted posting list segment: {} bytes are left after the weights of {} row ids",
            weights_data.size(), segment_data.header.cardinality);
    }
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

        if (hasScoring())
        {
            /// Reduce per-block UB inputs into the per-segment pair stored in the header.
            header.segment_min_dl_byte = 0xFF;
            header.segment_max_weight_minus_one = 0;

            for (const auto & meta : block_metas)
            {
                header.segment_min_dl_byte = std::min(header.segment_min_dl_byte, meta.min_dl_byte);
                header.segment_max_weight_minus_one = std::max(header.segment_max_weight_minus_one, meta.max_weight_minus_one);
            }

            header.weights_bytes = 2 * block_metas.size() + descriptor.compressed_weights_size;
        }

        header.write(out, block_codec->type(), hasScoring());
        out.write(compressed_data.data() + descriptor.compressed_data_offset, descriptor.compressed_data_size);

        /// Index Section: append per-block metadata after segment payload.
        /// This allows PostingListCursor to binary-search for blocks without decoding the entire segment.
        /// The cursor reads header + payload + Index Section sequentially, so no offset storage is needed in the dictionary.
        writeVarUInt(block_metas.size(), out);

        for (const auto & meta : block_metas)
            writeVarUInt(meta.last_row_id, out);

        for (const auto & meta : block_metas)
            writeVarUInt(meta.relative_offset, out);

        /// When scoring is on, the weights follow the Index Section, so that a reader of the row ids alone stops before them:
        /// the weights blocks, and then the per-block block-max UB inputs as two raw `UInt8` arrays,
        /// `min_dl_byte[]` then `max_weight_minus_one[]`.
        if (hasScoring())
        {
            out.write(compressed_weights.data() + descriptor.compressed_weights_offset, descriptor.compressed_weights_size);

            for (const auto & meta : block_metas)
                writeBinaryLittleEndian(meta.min_dl_byte, out);

            for (const auto & meta : block_metas)
                writeBinaryLittleEndian(meta.max_weight_minus_one, out);
        }
    }
}

void SegmentedPostingListCodec::encodeBlock(
    std::span<const UInt32> block_row_ids,
    std::span<const UInt32> weights,
    std::span<const UInt8> doc_lengths,
    UInt32 doc_lengths_first_row_id)
{
    chassert(block_codec);
    chassert(!block_row_ids.empty() && block_row_ids.size() <= BLOCK_SIZE);
    chassert(weights.empty() || weights.size() == block_row_ids.size());
    chassert(hasScoring() == !doc_lengths.empty());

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

    /// The scoring extras. The block-max UB inputs:
    /// - a min over the block's `SmallFloat` doc-length bytes
    /// - a max `(weight - 1)` saturated to `255`, where `255` means "max weight >= 256"
    if (hasScoring())
    {
        UInt8 min_dl_byte = 0xFF;

        for (UInt32 row_id : block_row_ids)
        {
            chassert(row_id >= doc_lengths_first_row_id);
            const size_t doc_lengths_index = row_id - doc_lengths_first_row_id;
            chassert(doc_lengths_index < doc_lengths.size());
            min_dl_byte = std::min(min_dl_byte, doc_lengths[doc_lengths_index]);
        }

        const UInt32 max_weight = weights.empty() ? 1 : std::ranges::max(weights);
        chassert(max_weight != 0);

        block_meta.min_dl_byte = min_dl_byte;
        block_meta.max_weight_minus_one = static_cast<UInt8>(std::min<UInt32>(255, max_weight - 1));
        encodeWeights(weights, block_row_ids.size());
        segment_descriptor.compressed_weights_size = compressed_weights.size() - segment_descriptor.compressed_weights_offset;
    }

    segment_descriptor.compressed_data_size = compressed_data.size() - segment_descriptor.compressed_data_offset;
}

void SegmentedPostingListCodec::encodeWeights(std::span<const UInt32> weights, size_t count)
{
    chassert(weights_codec);
    chassert(count > 0 && count <= BLOCK_SIZE);
    chassert(weights.empty() || weights.size() == count);

    /// An empty `weights` means every weight in the block is 1.
    if (weights.empty())
        weights_codec->encodeOnes(count, compressed_weights);
    else
        weights_codec->encodeBlock(weights, compressed_weights);
}

void SegmentedPostingListCodec::decodeBlock(std::span<const std::byte> & in, std::span<uint32_t> out, bool is_first_block)
{
    chassert(!out.empty() && out.size() <= BLOCK_SIZE);
    chassert(block_codec);

    /// `in` is the remaining segment payload: a full block self-delimits, and the final tail block sees exactly
    /// its own bytes remaining (the Index Section is not part of this buffer). We only need `in` advanced past it.
    block_codec->decodeBlock(in, out.size(), out, prev_row_id, is_first_block);
    prev_row_id = out.back();
}

void SegmentedPostingListCodec::decodeWeights(std::span<const std::byte> & in, size_t count, PaddedPODArray<UInt32> & weights)
{
    chassert(count <= BLOCK_SIZE);
    chassert(weights_codec);

    const size_t base = weights.size();
    weights.resize(base + count);
    weights_codec->decodeBlock(in, count, std::span<uint32_t>(weights.data() + base, count));
}

void SegmentedPostingListEncoder::finalize(WriteBuffer & out, TokenPostingsInfo & info)
{
    using enum PostingsSerialization::Flags;

    impl.serializeTo(out, info);

    info.header |= IsCompressed;
    info.header |= HasBlockIndex;

    if (impl.hasScoring())
        info.header |= HasWeights;

    if (info.offsets.size() == 1)
        info.header |= SingleBlock;
}

void SegmentedPostingListCodecBase::decode(ReadBuffer & in, UInt64 max_cardinality, PostingList & postings, TextIndexScoringKind scoring, PaddedPODArray<char> & buffer) const
{
    SegmentedPostingListCodec impl(scoring);
    impl.decode(in, max_cardinality, postings, buffer);
}

void SegmentedPostingListCodecBase::decode(ReadBuffer & in, UInt64 max_cardinality, PaddedPODArray<UInt32> & row_ids, TextIndexScoringKind scoring, PaddedPODArray<char> & buffer) const
{
    SegmentedPostingListCodec impl(scoring);
    impl.decode(in, max_cardinality, row_ids, buffer);
}

void SegmentedPostingListCodecBase::decodeWithWeights(ReadBuffer & in, UInt64 max_cardinality, PaddedPODArray<UInt32> & row_ids, PaddedPODArray<UInt32> & weights, TextIndexScoringKind scoring, PaddedPODArray<char> & buffer) const
{
    SegmentedPostingListCodec impl(scoring);
    impl.decodeWithWeights(in, max_cardinality, row_ids, weights, buffer);
}

std::unique_ptr<IPostingListEncoder> SegmentedPostingListCodecBase::createEncoder(size_t segment_size, TextIndexScoringKind scoring) const
{
    return std::make_unique<SegmentedPostingListEncoder>(getType(), segment_size, scoring);
}

void PostingListEncoderNone::append(
    std::span<const UInt32> row_ids,
    std::span<const UInt32> weights,
    const PostingListBuildContext & context)
{
    chassert(!row_ids.empty());
    chassert(context.scoring == TextIndexScoringKind::None && weights.empty());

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

std::unique_ptr<IPostingListEncoder> PostingListCodecNone::createEncoder(size_t segment_size, TextIndexScoringKind scoring) const
{
    if (scoring != TextIndexScoringKind::None)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Text index scoring is not supported with the 'none' posting list codec");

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

/// `readSafe` bounds the bytes it reads but takes the containers as they are stored. The readers rely on strictly
/// increasing row ids (see `checkSegmentRowRange`), and `toUint32Array` writes one row id per set bit of a bitset
/// into a buffer sized by its stored cardinality.
static void checkBitmapContainers(const PostingList & postings)
{
    const char * reason = nullptr;
    if (!roaring::api::roaring_bitmap_internal_validate(&postings.roaring, &reason))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Corrupted posting list segment: {}", reason);
}

void PostingListCodecNone::decode(ReadBuffer & in, UInt64 max_cardinality, PostingList & postings, TextIndexScoringKind scoring, PaddedPODArray<char> & buffer) const
{
    if (scoring != TextIndexScoringKind::None)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Text index scoring is not supported with the 'none' posting list codec");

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
    checkBitmapContainers(postings);

    /// The bitmap is bounded by its size prefix; its row ids are bounded by the token metadata.
    if (postings.cardinality() > max_cardinality)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted posting list segment: cardinality {} exceeds the upper bound {} allowed by the token metadata",
            postings.cardinality(), max_cardinality);
    }
}

void PostingListCodecNone::decode(ReadBuffer & in, UInt64 max_cardinality, PaddedPODArray<UInt32> & row_ids, TextIndexScoringKind scoring, PaddedPODArray<char> & buffer) const
{
    PostingList postings;
    decode(in, max_cardinality, postings, scoring, buffer);

    size_t old_size = row_ids.size();
    row_ids.resize(old_size + postings.cardinality());
    postings.toUint32Array(row_ids.data() + old_size);
}

void PostingListCodecNone::decodeWithWeights(ReadBuffer &, UInt64, PaddedPODArray<UInt32> &, PaddedPODArray<UInt32> &, TextIndexScoringKind, PaddedPODArray<char> &) const
{
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Text index scoring is not supported with the 'none' posting list codec");
}

}
