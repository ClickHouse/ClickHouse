#include <Storages/MergeTree/MergeTreeIndexTextPostingListCodec.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/PostingListBlockCodec.h>
#include <Common/PODArray.h>
#include <Common/ProfileEvents.h>

#include <roaring/containers/containers.h>
#include <roaring/roaring.hh>
#include <roaring/roaring_array.h>

#include <algorithm>
#include <array>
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
    extern const int LOGICAL_ERROR;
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

[[noreturn]] void throwCannotAllocateBitmap()
{
    throw Exception(ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Cannot allocate memory for a posting list bitmap");
}

/// Throws if a block of `1 << coarse_shift` rows with id `max_block_id` does not fit into the `UInt32` row range.
void checkCoarseBlockId(UInt32 max_block_id, UInt8 coarse_shift)
{
    if (max_block_id > (std::numeric_limits<UInt32>::max() >> coarse_shift))
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted posting list: block id {} of {} rows exceeds the range of row ids", max_block_id, UInt64(1) << coarse_shift);
    }
}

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
            throwCannotAllocateBitmap();

        if (roaring::internal::run_container_serialized_size_in_bytes(1)
                < roaring::internal::array_container_serialized_size_in_bytes(static_cast<int32_t>(window_size))
            && static_cast<size_t>(window[window_size - 1] - window[0]) + 1 == window_size)
        {
            auto * run = roaring::internal::run_container_create_range(window[0], static_cast<UInt32>(window[window_size - 1]) + 1);
            if (!run)
                throwCannotAllocateBitmap();

            roaring::internal::ra_append(&high_low_container, static_cast<UInt16>(key), run, RUN_CONTAINER_TYPE);
            ++stats.run_containers;
        }
        else if (window_size <= roaring::internal::DEFAULT_MAX_SIZE)
        {
            auto * array = roaring::internal::array_container_create_given_capacity(static_cast<int32_t>(window_size));
            if (!array)
                throwCannotAllocateBitmap();

            memcpy(array->array, window.data(), window_size * sizeof(UInt16));
            array->cardinality = static_cast<int32_t>(window_size);
            roaring::internal::ra_append(&high_low_container, static_cast<UInt16>(key), array, ARRAY_CONTAINER_TYPE);
            ++stats.array_containers;
        }
        else
        {
            auto * bitset = roaring::internal::bitset_container_create();
            if (!bitset)
                throwCannotAllocateBitmap();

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

    PostingList & postings;
    /// The low 16 bits of the row ids of the container with high bits `key`.
    PODArray<UInt16> window;
    size_t window_size = 0;
    UInt32 key = 0;
    UInt64 next_min_row_id = 0;
    DecodedContainersStats stats;
};

/// The smallest `coarse_shift` whose blocks are turned into run containers by `SortedBlockIdsBitmapBuilder`.
/// Smaller blocks are expanded into row ids: a run of fewer than 16 rows takes more space than an array of them.
constexpr UInt8 MIN_COARSE_SHIFT_FOR_RUNS = 4;

/// Builds a bitmap from strictly increasing ids of blocks of `1 << coarse_shift` rows, with `coarse_shift`
/// in [MIN_COARSE_SHIFT_FOR_RUNS, 16]. A block never crosses a container, so adjacent blocks of a container become runs.
class SortedBlockIdsBitmapBuilder
{
public:
    SortedBlockIdsBitmapBuilder(PostingList & postings_, UInt8 coarse_shift_)
        : postings(postings_)
        , coarse_shift(coarse_shift_)
    {
        chassert(postings.isEmpty());
        chassert(coarse_shift >= MIN_COARSE_SHIFT_FOR_RUNS && coarse_shift <= 16);
        /// Runs are separated by missing blocks, so a container has at most every second of its blocks as a run.
        runs.resize(((size_t(1) << (16 - coarse_shift)) + 1) / 2);
    }

    void add(std::span<const UInt32> block_ids)
    {
        bool not_increasing = block_ids.front() < next_min_block_id;
        for (size_t i = 1; i < block_ids.size(); ++i)
            not_increasing |= block_ids[i] <= block_ids[i - 1];

        if (not_increasing)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Corrupted posting list segment: block ids are not strictly increasing");

        checkCoarseBlockId(block_ids.back(), coarse_shift);
        next_min_block_id = static_cast<UInt64>(block_ids.back()) + 1;

        const UInt32 block_rows = UInt32(1) << coarse_shift;
        for (const UInt32 block_id : block_ids)
        {
            const UInt32 new_key = block_id >> (16 - coarse_shift);
            if (num_runs != 0 && new_key != key)
                flush();
            key = new_key;

            const UInt32 start = (block_id << coarse_shift) & 0xFFFF;
            if (num_runs != 0 && start == next_run_start)
            {
                runs[num_runs - 1].length = static_cast<UInt16>(runs[num_runs - 1].length + block_rows);
            }
            else
            {
                chassert(num_runs < runs.size());
                runs[num_runs++] = {static_cast<UInt16>(start), static_cast<UInt16>(block_rows - 1)};
            }
            next_run_start = start + block_rows;
        }
    }

    void finish()
    {
        if (num_runs != 0)
            flush();
    }

private:
    void flush()
    {
        auto & high_low_container = postings.roaring.high_low_container;

        /// `ra_append` ignores a failure to grow the container directory, so grow it first.
        if (!roaring::internal::extend_array(&high_low_container, 1))
            throwCannotAllocateBitmap();

        auto * run = roaring::internal::run_container_create_given_capacity(static_cast<int32_t>(num_runs));
        if (!run)
            throwCannotAllocateBitmap();

        memcpy(run->runs, runs.data(), num_runs * sizeof(roaring::internal::rle16_t));
        run->n_runs = static_cast<int32_t>(num_runs);
        roaring::internal::ra_append(&high_low_container, static_cast<UInt16>(key), run, RUN_CONTAINER_TYPE);
        ++stats.run_containers;
        num_runs = 0;
    }

    PostingList & postings;
    const UInt8 coarse_shift;
    /// The runs of the container with high bits `key`.
    PODArray<roaring::internal::rle16_t> runs;
    size_t num_runs = 0;
    /// The low 16 bits of the row after the last run.
    UInt32 next_run_start = 0;
    UInt32 key = 0;
    UInt64 next_min_block_id = 0;
    DecodedContainersStats stats;
};

}

void addCoarseBlocks(PostingList & postings, std::span<const UInt32> block_ids, UInt8 coarse_shift)
{
    chassert(coarse_shift != 0);
    const UInt64 block_rows = UInt64(1) << coarse_shift;
    for (const UInt32 block_id : block_ids)
    {
        checkCoarseBlockId(block_id, coarse_shift);
        const UInt64 first_row = static_cast<UInt64>(block_id) << coarse_shift;
        postings.addRange(first_row, first_row + block_rows);
    }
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

std::span<const std::byte> SegmentedPostingListCodec::readWeightsData(ReadBuffer & in, const Header & header, PaddedPODArray<char> & buffer)
{
    chassert(weights_codec);
    const UInt64 num_blocks = (header.cardinality + BLOCK_SIZE - 1) / BLOCK_SIZE;

    /// The Index Section: the number of blocks, then the last row id and the offset of each block.
    UInt64 index_num_blocks = 0;
    readVarUInt(index_num_blocks, in);

    if (index_num_blocks != num_blocks)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted posting list segment: Index Section has {} blocks while {} row ids take {} blocks",
            index_num_blocks, header.cardinality, num_blocks);
    }

    for (UInt64 i = 0; i < 2 * num_blocks; ++i)
    {
        UInt64 value = 0;
        readVarUInt(value, in);
    }

    /// The weights end with the arrays of the per-block `min_dl_byte` and `max_weight_minus_one`.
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

template <typename Callback>
void SegmentedPostingListCodec::forEachDecodedBlock(SegmentData & segment_data, Callback && callback)
{
    const size_t num_blocks = segment_data.header.cardinality / BLOCK_SIZE;
    const size_t tail_size = segment_data.header.cardinality % BLOCK_SIZE;

    block_values.resize(BLOCK_SIZE);

    for (size_t i = 0; i < num_blocks; i++)
    {
        decodeBlock(segment_data.payload, std::span(block_values.data(), BLOCK_SIZE));
        callback(std::span<const UInt32>(block_values.data(), BLOCK_SIZE));
    }
    if (tail_size)
    {
        decodeBlock(segment_data.payload, std::span(block_values.data(), tail_size));
        callback(std::span<const UInt32>(block_values.data(), tail_size));
    }
}

void SegmentedPostingListCodec::decode(
    ReadBuffer & in, UInt64 max_cardinality, PostingList & postings, PaddedPODArray<char> & buffer, UInt8 coarse_shift)
{
    auto segment_data = readSegmentData(in, max_cardinality, buffer);

    if (coarse_shift == 0)
    {
        SortedRowIdsBitmapBuilder builder(postings, segment_data.header.cardinality);
        forEachDecodedBlock(segment_data, [&](std::span<const UInt32> row_ids) { builder.add(row_ids); });
        builder.finish();
    }
    else if (coarse_shift >= MIN_COARSE_SHIFT_FOR_RUNS)
    {
        SortedBlockIdsBitmapBuilder builder(postings, coarse_shift);
        forEachDecodedBlock(segment_data, [&](std::span<const UInt32> block_ids) { builder.add(block_ids); });
        builder.finish();
    }
    else
    {
        /// Small blocks are expanded into their rows, which are added as ordinary row ids.
        const UInt32 block_rows = UInt32(1) << coarse_shift;
        std::array<UInt32, BLOCK_SIZE << (MIN_COARSE_SHIFT_FOR_RUNS - 1)> expanded_values;

        SortedRowIdsBitmapBuilder builder(postings, static_cast<size_t>(segment_data.header.cardinality) << coarse_shift);
        forEachDecodedBlock(segment_data, [&](std::span<const UInt32> block_ids)
        {
            UInt32 all_bits = 0;
            for (const UInt32 block_id : block_ids)
                all_bits |= block_id;
            checkCoarseBlockId(all_bits, coarse_shift);

            for (size_t i = 0; i < block_ids.size(); ++i)
                for (UInt32 row = 0; row < block_rows; ++row)
                    expanded_values[(i << coarse_shift) + row] = (block_ids[i] << coarse_shift) + row;

            builder.add(std::span<const UInt32>(expanded_values.data(), block_ids.size() << coarse_shift));
        });
        builder.finish();
    }
}

void SegmentedPostingListCodec::decode(ReadBuffer & in, UInt64 max_cardinality, PaddedPODArray<UInt32> & row_ids, PaddedPODArray<char> & buffer)
{
    auto segment_data = readSegmentData(in, max_cardinality, buffer);
    decodeRowIds(segment_data, row_ids);
}

void SegmentedPostingListCodec::decodeRowIds(SegmentData & segment_data, PaddedPODArray<UInt32> & row_ids)
{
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

void SegmentedPostingListCodec::decodeWithWeights(ReadBuffer & in, UInt64 max_cardinality, PaddedPODArray<UInt32> & row_ids, PaddedPODArray<UInt32> & weights, PaddedPODArray<char> & buffer)
{
    /// This entry point is used only when the posting list carries weights.
    chassert(hasScoring());
    auto segment_data = readSegmentData(in, max_cardinality, buffer);

    /// The row ids may point into `buffer`, which the weights reuse, so decode them first.
    decodeRowIds(segment_data, row_ids);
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

void SegmentedPostingListCodec::decodeBlock(std::span<const std::byte> & in, std::span<uint32_t> out)
{
    chassert(!out.empty() && out.size() <= BLOCK_SIZE);
    chassert(block_codec);

    /// `in` is the remaining segment payload: a full block self-delimits, and the final tail block sees exactly
    /// its own bytes remaining (the Index Section is not part of this buffer). We only need `in` advanced past it.
    block_codec->decodeBlock(in, out.size(), out, prev_row_id);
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

void SegmentedPostingListCodecBase::decode(
    ReadBuffer & in, UInt64 max_cardinality, PostingList & postings, TextIndexScoringKind scoring,
    PaddedPODArray<char> & buffer, UInt8 coarse_shift) const
{
    SegmentedPostingListCodec impl(scoring);
    impl.decode(in, max_cardinality, postings, buffer, coarse_shift);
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

void PostingListCodecNone::decode(
    ReadBuffer & in, UInt64 max_cardinality, PostingList & postings, TextIndexScoringKind scoring,
    PaddedPODArray<char> & buffer, UInt8 coarse_shift) const
{
    if (scoring != TextIndexScoringKind::None)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Text index scoring is not supported with the 'none' posting list codec");

    /// Coarse posting lists are rejected for this codec at index creation.
    if (coarse_shift != 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Posting list codec 'none' does not support coarse posting lists");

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

void PostingListCodecNone::decode(ReadBuffer & in, UInt64 max_cardinality, PaddedPODArray<UInt32> & row_ids, TextIndexScoringKind scoring, PaddedPODArray<char> & buffer) const
{
    PostingList postings;
    decode(in, max_cardinality, postings, scoring, buffer, /*coarse_shift=*/ 0);

    size_t old_size = row_ids.size();
    row_ids.resize(old_size + postings.cardinality());
    postings.toUint32Array(row_ids.data() + old_size);
}

void PostingListCodecNone::decodeWithWeights(ReadBuffer &, UInt64, PaddedPODArray<UInt32> &, PaddedPODArray<UInt32> &, TextIndexScoringKind, PaddedPODArray<char> &) const
{
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Text index scoring is not supported with the 'none' posting list codec");
}

}
