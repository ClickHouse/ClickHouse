#pragma once

#include <Core/SettingsEnums.h>
#include <Storages/MergeTree/IPostingListCodec.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/MergeTreeIndexConditionText.h>
#include <Columns/IColumn.h>
#include <Common/BitPackedStringArray.h>
#include <Common/BitPackedUInt64Array.h>
#include <Common/Logger.h>
#include <Common/PODArray.h>
#include <Common/HashTable/HashMap.h>
#include <Common/InlinedVectorWithMemoryTracking.h>
#include <Common/BitHelpers.h>
#include <Common/logger_useful.h>
#include <Storages/MergeTree/TextIndexBlockedPositionsCodec.h>
#include <Storages/MergeTree/TextIndexPositionCodec.h>
#include <Formats/MarkInCompressedFile.h>

#include <Common/AbslBTreeMap.h>
#include <Common/AbslFlatHashMap.h>
#include <Common/AbslFlatHashSet.h>
#include <base/defines.h>
#include <base/types.h>
#include <base/PackedStringRef.h>

#include <algorithm>
#include <array>
#include <functional>
#include <optional>
#include <span>
#include <variant>
#include <vector>

#include <roaring/roaring.hh>

namespace DB
{

class ColumnString;

/**
  * Implementation of inverted index for text search.
  *
  * A text index is a skip index that is always calculated on the whole and has infinite granularity.
  * Granules are aggregated the same way as for other skip indexes
  * Unlike other skip indexes, text index can be merged instead of rebuilt on merge of the data parts.
  *
  * Text index has three streams (files with data and marks for them), plus a fourth with 'support_phrase_search':
  * - File with index granules (.idx)
  * - File with dictionary blocks (.dct)
  * - File with posting lists (.pst)
  * - File with token positions (.pos), one blob per token (see TextIndexBlockedPositionsCodec)
  *
  * Index granule accumulates tokens from all documents and collects the posting lists
  * (positions in the granule of documents that contain the token) for each token.
  * Tokens are sorted and split into blocks before the granule is finalized.
  * The block size is controlled by the index parameter 'dictionary_block_size'.
  * The first rows of each block form a sparse index (similar to the primary key of MergeTree).
  *
  * Then index granule is written in the following way:
  * 1. Posting lists are dumped in blocks of size 'posting_list_block_size'.
  * 2. Offsets in the file to the posting list blocks along with min-max range of the block for each token are saved.
  * 3. Posting lists are encoded with the configured posting list codec ('none' (raw Roaring Bitmaps), 'bitpacking').
  * 4. If the cardinality of the posting list is less than a threshold it is embedded into the dictionary.
  * 5. Dictionary blocks are dumped, and the offset in the dictionary file to the block is saved into the sparse index.
  *
  * The format of index granule:
  * - Sparse index - a mapping (first token in block -> offset in file to the beginning of the block).
  *
  * The format of sparse index:
  * - A binary serialized ColumnString with tokens (see SerializationString::serializeBinaryBulk)
  * - A binary serialized ColumnVector with offsets to dictionary blocks (see SerializationNumber::serializeBinaryBulk)
  *
  * Dictionary file consists of blocks. The format of dictionary block:
  * - Format of tokens (VarUInt). Currently raw and front-coded string formats are supported.
  * - Number of tokens (VarUInt) in block.
  * - A binary serialized ColumnString with tokens.
  * - Information about posting lists for each token:
  *    1. Header of posting list (VarUInt) (see PostingsSerialization::Flags).
  *    2. Cardinality of token (VarUInt).
  *    3. a) If EmbeddedPositions flag is set, the byte length (VarUInt) and the bytes of the token's positions.
  *       b) Otherwise, if HasPositions flag is set, the token's offset and byte length in .pos (VarUInt each).
  *    4. a) If EmbeddedPostings flag is set, posting list embedded into the dictionary block.
  *       b) Otherwise, number of blocks of the posting list (VarUInt), if SingleBlock flag is not set.
  *       c) For each posting list block, offset in file to the block and min-max range of the block. All numbers are encoded as VarUInt.
  *
  * If size of posting list is less than a threshold, it is serialized as raw values encoded as VarUInts.
  * Otherwise, the posting list is split into segments of `posting_list_block_size` row ids and
  * serialized via the configured `IPostingListCodec`.
  *  - the `none` codec writes each segment as a portable Roaring Bitmap with a leading VarUInt size
  *  - the `bitpacking` codec uses a compact bit-packed format with its own segment header.
  */

using PostingListCodecPtr = std::unique_ptr<IPostingListCodec>;

class IPostingListWeightsCodec;

/// The scoring kind of the text index.
/// Determines the extra data for scoring that is stored in the text index:
/// the meaning and the codec of the per-row weights of the tokens in the posting lists, and the per-part data.
/// The weights are positive integers. With `BM25` the weight is the term frequency.
enum class TextIndexScoringKind : UInt8
{
    None = 0,
    BM25 = 1,
};

TextIndexScoringKind parseTextIndexScoringKind(std::string_view name);
std::string_view toString(TextIndexScoringKind kind);

/// Creates the codec of the weights stored with the scoring kind in a posting list segment whose row ids are encoded
/// by the block codec `row_ids_codec_type`. The codec of the weights is not persisted: the scoring kind determines it.
std::unique_ptr<IPostingListWeightsCodec> createWeightsCodec(TextIndexScoringKind scoring, IPostingListCodec::Type row_ids_codec_type);

struct MergeTreeIndexTextParams
{
    size_t dictionary_block_size = 0;
    size_t dictionary_block_frontcoding_compression = 1;
    size_t posting_list_block_size = 1024 * 1024;
    bool enable_positions = false;
    TextIndexScoringKind scoring = TextIndexScoringKind::None;
    UInt8 positions_codec = static_cast<UInt8>(TextIndexPositionCodec::Encoding::BlockedPfor);
    /// Free positions between the elements of an `Array` row; 0 for other columns.
    UInt8 position_increment_gap = 0;
    ASTPtr preprocessor;
    ASTPtr postprocessor;
    MergeTreeTextIndexSerializationVersion serialization_version = MergeTreeTextIndexSerializationVersion::V0_Initial;

    [[nodiscard]] bool hasScoring() const { return scoring != TextIndexScoringKind::None; }
};

using PostingList = roaring::Roaring;
using PostingListPtr = std::shared_ptr<PostingList>;

/// Flat postings of one posting-list block decoded for BM25 scoring.
/// Sorted row ids and per-row term frequencies (parallel arrays).
struct ScoringPostings
{
    PaddedPODArray<UInt32> row_ids;
    PaddedPODArray<UInt32> term_frequencies;
    UInt8 max_tf_minus_one = 0;

    void calculateMaxTermFrequency()
    {
        const UInt32 max_tf = term_frequencies.empty() ? 1u : *std::ranges::max_element(term_frequencies);
        max_tf_minus_one = static_cast<UInt8>(std::min<UInt32>(255u, max_tf - 1u));
    }
};

/// The decoded flat postings are immutable and shared between the postings cache,
/// the granules and the scoring cursors.
using ScoringPostingsPtr = std::shared_ptr<const ScoringPostings>;

/// Builds per-row term frequencies of one token during the index build, parallel to the posting-list builder's
/// buffered row ids. With BM25 scoring the term frequency is the weight, so the builder is created lazily
/// on the token's first in-row repeat.
class BM25WeightsBuilder
{
public:
    /// Created on the first in-row repeat: all `num_buffered_rows` rows so far
    /// have `weight == 1`, except the last one, which just repeated (`weight == 2`).
    explicit BM25WeightsBuilder(size_t num_buffered_rows)
    {
        chassert(num_buffered_rows != 0);
        weights.resize_fill(num_buffered_rows, 1u);
        weights.back() = 2;
    }

    ALWAYS_INLINE void incrementLastWeight()
    {
        chassert(!weights.empty());
        ++weights.back();
    }

    ALWAYS_INLINE void addNewRow() { weights.push_back(1); }
    [[nodiscard]] std::span<const UInt32> getWeights() const { return {weights.data(), weights.size()}; }

private:
    PODArray<UInt32, 64> weights;
};

/// Everything a `PostingListBuilder` needs to add row ids and flush full blocks into the encoder.
struct PostingListBuildContext
{
    const IPostingListCodec & codec;
    size_t segment_size = 0;
    bool enable_positions = false;
    TextIndexScoringKind scoring = TextIndexScoringKind::None;
    const PaddedPODArray<UInt8> * doc_lengths = nullptr;
    UInt32 doc_lengths_first_row_id = 0;
};

/// Builds one token's posting list during the index build.
/// Up to inline_capacity row ids live inline (no heap allocation for the many rare tokens).
/// Frequent tokens spill to `Large`, whose raw values flush to an encoder every `append_granularity` row ids.
/// `Large` is also the extension point for optional per-token payloads that cannot live inline: positions, scoring data.
struct PostingListBuilder
{
public:
    static constexpr size_t inline_capacity = 11;

    struct Inline
    {
        std::array<UInt32, inline_capacity> values;
        UInt8 size;
    };

    struct Large
    {
        /// Spills a token from the inline storage to the heap.
        Large(std::array<UInt32, inline_capacity> values_, UInt8 inline_size_);
        Large(std::array<UInt32, inline_capacity> values_, UInt8 inline_size_, UInt32 added_value_);

        /// Starts a token on the heap from its first occurrence, with position tracking enabled.
        Large(UInt32 first_value, UInt32 first_position);

        /// Records an in-row repeat of `row_id` for BM25 scoring.
        void addRowRepeat(UInt32 row_id);

        /// Raw row ids of the current (possibly incomplete) segment.
        PODArray<UInt32, 64> values;
        /// Full segments encoded by the codec. Created lazily on the first flush.
        std::unique_ptr<IPostingListEncoder> encoder;
        /// Positions of the token for phrase search. Null unless positions are enabled.
        std::unique_ptr<PositionListBuilder> positions;
        /// Per-row weights for BM25 scoring. Created lazily on the token's first in-row repeat.
        std::unique_ptr<BM25WeightsBuilder> weights;

        /// Flushes all buffered row ids into the encoder and clears the buffer.
        /// The caller should control the flush size.
        void flush(const PostingListBuildContext & context);
    };

    /// A filtered entry holds no postings and is skipped by `build`.
    /// See the IN/NOT IN fast path in the postprocessor.
    struct Filtered
    {
    };

    PostingListBuilder() = default;

    /// Constructs the builder directly in the `Filtered` state.
    explicit PostingListBuilder(Filtered) : state(Filtered{}) {}

    /// The builder is constructed with the first value of a token.
    /// With positions enabled it starts in the `Large` state right away.
    PostingListBuilder(UInt32 first_value, UInt32 first_position, const PostingListBuildContext & context);

    /// Adds a value to the inline array or to the large (heap) buffer.
    /// Flushes full blocks to the encoder as the buffer fills.
    /// When positions are enabled, records the position of the token within the row.
    void add(UInt32 value, UInt32 position, const PostingListBuildContext & context);

    [[nodiscard]] bool isLarge() const { return std::holds_alternative<Large>(state); }
    [[nodiscard]] bool isInline() const { return std::holds_alternative<Inline>(state); }
    [[nodiscard]] bool isFiltered() const { return std::holds_alternative<Filtered>(state); }

    Large & getLarge() { return std::get<Large>(state); }
    Inline & getInline() { return std::get<Inline>(state); }
    PositionListBuilder * getPositions();

private:
    std::variant<Inline, Large, Filtered> state;
};

using TokenToPostingsBuilderMap = HashMap<PackedStringRef, PostingListBuilder>;

struct SortedToken
{
    std::string_view token;
    PostingListBuilder * postings = nullptr;
};

using SortedTokens = std::vector<SortedToken>;
struct TokenPostingsInfo;

/// Posting lists up to this cardinality are serialized as raw VarUInt values:
/// the minimal size of a serialized Roaring Bitmap is 48 bytes, so tiny lists don't use it.
static constexpr UInt64 MAX_CARDINALITY_FOR_RAW_POSTINGS = 12;
/// Posting lists up to this cardinality are embedded into the dictionary block
/// to avoid additional random reads from disk.
static constexpr UInt64 MAX_CARDINALITY_FOR_EMBEDDED_POSTINGS = 6;

static_assert(MAX_CARDINALITY_FOR_EMBEDDED_POSTINGS <= MAX_CARDINALITY_FOR_RAW_POSTINGS, "MAX_CARDINALITY_FOR_EMBEDDED_POSTINGS must be less or equal to MAX_CARDINALITY_FOR_RAW_POSTINGS");
static_assert(PostingListBuilder::inline_capacity <= MAX_CARDINALITY_FOR_RAW_POSTINGS, "inline_capacity must not exceed MAX_CARDINALITY_FOR_RAW_POSTINGS");

struct PostingsSerialization
{
    PostingsSerialization(
        PostingListCodecPtr posting_list_codec_,
        MergeTreeTextIndexSerializationVersion serialization_version_,
        TextIndexScoringKind scoring_);

    enum Flags : UInt64
    {
        /// If set, the posting list is serialized as raw UInt32 values encoded as VarUInt.
        /// The minimal size of serialized Roaring Bitmap is 48 bytes,
        /// it doesn't make sense to use it for cardinality less than MAX_CARDINALITY_FOR_RAW_POSTINGS.
        RawPostings = 1ULL << 0,
        /// If set, the posting list is embedded into the dictionary block to avoid additional random reads from disk.
        EmbeddedPostings = 1ULL << 1,
        /// If unset, the number of blocks is stored as an additional VarUInt.
        SingleBlock = 1ULL << 2,
        /// If set, the posting list is encoded using posting_list_codec.
        IsCompressed = 1ULL << 3,
        /// If set, each compressed segment has a V2 Index Section with per-block metadata
        /// (last_row_id + relative_offset arrays) enabling binary-search in PostingListCursor.
        HasBlockIndex = 1ULL << 4,
        /// If set, the token has positional data in the .pos file.
        HasPositions = 1ULL << 5,
        /// If set, the positional data is embedded into the dictionary block instead of .pos.
        EmbeddedPositions = 1ULL << 6,
        /// If set, the posting list carries per-row weights for scoring, with the meaning
        /// and the codec determined by the scoring kind of the index (see `TextIndexScoringKind`).
        HasWeights = 1ULL << 7,
    };

    /// Returns the scoring kind of the weights stored in a posting list with `header` in an index with the scoring kind `scoring`,
    /// `None` if the posting list stores no weights. Throws CORRUPTED_DATA if the posting list has weights while the index has no scoring.
    static TextIndexScoringKind getScoring(UInt64 header, TextIndexScoringKind scoring);

    /// Reads the `segment_idx`-th segment of the posting list described by `info` and checks it against the metadata:
    /// a segment cannot hold more row ids than the token or than its row range, and it starts and ends at the range bounds.
    /// The weights stored for scoring, if any, are skipped.
    PostingListPtr deserializeToBitmap(ReadBuffer & istr, const TokenPostingsInfo & info, size_t segment_idx);

    /// The same, but appends the row ids to `row_ids`. If `weights` is not null, one exact weight
    /// per decoded row id is appended to it (`1` for every row if the posting list stores no weights).
    void deserializeToArray(ReadBuffer & istr, const TokenPostingsInfo & info, size_t segment_idx, PaddedPODArray<UInt32> & row_ids, PaddedPODArray<UInt32> * weights);

    /// True if each segment of the posting list has an Index Section, so its packed blocks can be decoded selectively.
    static bool hasBlockIndex(const TokenPostingsInfo & info);

    [[nodiscard]] const IPostingListCodec * getPostingListCodec() const { return posting_list_codec.get(); }
    [[nodiscard]] MergeTreeTextIndexSerializationVersion getSerializationVersion() const { return serialization_version; }

private:
    const IPostingListCodec & resolveCodec(UInt64 header);

    PostingListCodecPtr posting_list_codec;
    MergeTreeTextIndexSerializationVersion serialization_version;
    TextIndexScoringKind scoring;

    /// Reusable buffers to avoid repeated heap allocations during serialization/deserialization.
    PaddedPODArray<UInt32> raw_postings_buffer;
    PaddedPODArray<char> raw_data_buffer;
};

/// Closed range of rows.
struct RowsRange
{
    size_t begin;
    size_t end;

    RowsRange() = default;
    RowsRange(size_t begin_, size_t end_) : begin(begin_), end(end_) {}

    [[nodiscard]] bool intersects(const RowsRange & other) const;
    [[nodiscard]] std::optional<RowsRange> intersectWith(const RowsRange & other) const;
    [[nodiscard]] RowsRange unionWith(const RowsRange & other) const;
};

/// Stores information about posting list for a token.
struct TokenPostingsInfo
{
    UInt64 header = 0;
    UInt32 cardinality = 0;

    /// The majority of tokens have only one block,
    /// so use inlined vector to avoid heap allocations.
    InlinedVectorWithMemoryTracking<UInt64, 1> offsets;
    InlinedVectorWithMemoryTracking<RowsRange, 1> ranges;
    InlinedVectorWithMemoryTracking<UInt32, MAX_CARDINALITY_FOR_EMBEDDED_POSTINGS> embedded_postings;
    /// The per-row weights of the embedded postings. Empty without HasWeights.
    InlinedVectorWithMemoryTracking<UInt32, MAX_CARDINALITY_FOR_EMBEDDED_POSTINGS> embedded_weights;
    /// The posting list ends no later than this offset in the .pst file, where the next one of its block starts; zero if unknown.
    UInt64 postings_end = 0;

    /// Position data offset in the .pos file
    UInt64 position_offset = 0;
    /// The first `position_bytes` bytes are the embedded position data.
    std::array<char, TextIndexBlockedPositionsCodec::MAX_EMBEDDED_BYTES> embedded_positions{};
    /// Byte length of the position blob, so readers bound it by the token's extent, not the file's.
    UInt64 position_bytes = 0;

    /// Returns indexes of posting list blocks to read for the given range of rows.
    [[nodiscard]] std::vector<size_t> getBlocksToRead(const RowsRange & range) const;
    [[nodiscard]] size_t bytesAllocated() const;

    /// The most row ids a segment can hold: distinct row ids of its closed row range, and no more than the token has.
    /// Readers bound the cardinality of a segment by it before they decode the segment or allocate for it.
    [[nodiscard]] UInt64 getMaxSegmentCardinality(size_t segment_idx) const;

    /// Throws `CORRUPTED_DATA` unless a decoded segment starts and ends at the row ids of its range and fits into it.
    /// The postings cache shares a segment by its offset in the .pst file, so a cached one is checked by each token.
    void checkSegmentRowRange(size_t segment_idx, UInt64 segment_cardinality, UInt64 first_row_id, UInt64 last_row_id) const;
};

using TokenPostingsInfoPtr = std::shared_ptr<TokenPostingsInfo>;
using TokenToPostingsInfosMap = AbslFlatHashMap<String, TokenPostingsInfoPtr>;

struct DictionaryBlock
{
    DictionaryBlock() = default;
    DictionaryBlock(ColumnPtr tokens_, std::vector<TokenPostingsInfo> token_infos_, UInt64 tokens_format_);

    [[nodiscard]] bool empty() const;
    [[nodiscard]] size_t size() const;

    ColumnPtr tokens;
    std::vector<TokenPostingsInfo> token_infos;
    UInt64 tokens_format = 0;
};

class DictionarySparseIndex
{
public:
    DictionarySparseIndex() = default;
    DictionarySparseIndex(ColumnPtr tokens_, ColumnPtr offsets_in_file_);

    [[nodiscard]] bool empty() const { return size() == 0; }
    [[nodiscard]] size_t size() const;
    [[nodiscard]] size_t lowerBound(std::string_view token) const;
    [[nodiscard]] size_t upperBound(std::string_view token) const;

    [[nodiscard]] std::string_view getToken(size_t idx) const;
    [[nodiscard]] UInt64 getOffsetInFile(size_t idx) const;
    [[nodiscard]] size_t memoryUsageBytes() const;

    /// Returns the raw tokens column. Throws if tokens were bit-packed by optimize.
    [[nodiscard]] ColumnPtr getTokensColumn() const;
    /// Returns the raw offsets column. Throws if offsets were bit-packed by optimize.
    [[nodiscard]] ColumnPtr getOffsetsColumn() const;

    /// Decomposes the tokens column into chars and bit-packed offsets
    /// and bit-packs the offsets in file to reduce memory usage.
    void optimize();

private:
    /// Tokens and offsets in the dictionary file to the beginning of each block.
    /// Stored as raw columns after creation and bit-packed after optimize.
    std::variant<ColumnPtr, BitPackedStringArray> tokens;
    std::variant<ColumnPtr, BitPackedUInt64Array> offsets_in_file;
};

using DictionarySparseIndexPtr = std::shared_ptr<DictionarySparseIndex>;


/// Per-part statistics required for BM25 scoring.
struct TextIndexScoringStats
{
    /// Total number of documents in the data part.
    UInt64 num_docs = 0;
    /// Total sum of document lengths in the data part.
    UInt64 sum_doc_length = 0;
};

struct TextIndexHeader
{
    MergeTreeTextIndexSerializationVersion version = MergeTreeTextIndexSerializationVersion::V0_Initial;

    /// Persisted for version >= V1_WithCodec.
    IPostingListCodec::Type codec_type = IPostingListCodec::Type::None;
    /// The positions fields are persisted for version >= V2_WithPositions.
    bool has_positions = false;
    UInt8 positions_codec = 0;
    UInt8 position_increment_gap = 0;
    UInt64 positions_block_size = TextIndexBlockedPositionsCodec::BLOCK_SIZE;
    /// Persisted for version >= V3_WithScoring. The scoring stats follow it for `BM25`.
    TextIndexScoringKind scoring = TextIndexScoringKind::None;

    DictionarySparseIndex sparse_index;
    TextIndexScoringStats scoring_stats;
};

struct TextIndexSerialization
{
    enum class TokensFormat : UInt64
    {
        RawStrings = 0,
        FrontCodedStrings = 1
    };

    /// Serializes a token's posting list from the build-time `PostingListBuilder` and writes its `TokenPostingsInfo`
    /// into the dictionary stream, along with optional BM25 scoring payloads and optional positions.
    static void serializePostingsAndTokenInfo(
        PostingListBuilder && postings,
        const PostingListBuildContext & context,
        MergeTreeIndexWriterStream & dictionary_stream,
        MergeTreeIndexWriterStream & postings_stream,
        MergeTreeIndexWriterStream * positions_stream);

    static void serializeTokens(const ColumnString & tokens, WriteBuffer & ostr, TokensFormat format);
    static void serializeTokenInfo(WriteBuffer & ostr, const TokenPostingsInfo & token_info);
    /// Writes the row ids and the weights (if not empty, parallel to `row_ids`) as VarUInts.
    static void serializeRawPostings(std::span<const UInt32> row_ids, std::span<const UInt32> weights, WriteBuffer & ostr);
    /// Embeds small positions into `info`, writes the rest to `positions_out`.
    static void serializePositions(TokenPostingsInfo & info, WriteBuffer & positions_out, const std::function<void(WriteBuffer &)> & finalize);
    static void serializeHeader(const TextIndexHeader & header, WriteBuffer & ostr);

    /// Appends the per-row `SmallFloat` document lengths to the `.dl` substream, which holds one uncompressed byte per row.
    /// It is read like a column, so it gets a mark per granule of the part (from `state`). The text index has one granule
    /// per part, so the mark of the first granule is written by the caller with the marks of the other substreams.
    static void serializeDocLengths(const PaddedPODArray<UInt8> & doc_lengths, MergeTreeIndexOutputStreams & streams, const MergeTreeIndexSerializationState & state);

    /// Reject a token the reader would refuse (throws `TOO_LARGE_STRING_SIZE`); call before copying a token elsewhere.
    static void checkTokenSize(size_t token_size);
    static TextIndexHeader deserializeHeader(ReadBuffer & istr);

    /// Reads the version, posting list codec, feature flags, scoring kind and the BM25 corpus stats (`num_docs`, `sum_doc_length`).
    /// Skips the doc-lengths segment offsets and the sparse index, which stay empty in the result.
    static TextIndexHeader deserializeHeaderPrefix(ReadBuffer & istr);

    /// Throws if the positions of a part were built with another gap than the index definition sets.
    static void checkPositionIncrementGap(const TextIndexHeader & header, const MergeTreeIndexTextParams & params);

    /// If `with_postings` is false, embedded postings (and their inline weights) are skipped.
    static TokenPostingsInfo deserializeTokenInfo(ReadBuffer & istr, bool with_postings);

    /// Skips a token info without full deserialization; returns the offset of its posting list in the .pst file, if it has one.
    static std::optional<UInt64> skipTokenInfo(ReadBuffer & istr);

    /// Deserializes `TokenPostingsInfo` only for tokens at the given sorted indices, skipping postings for others.
    static std::vector<TokenPostingsInfoPtr> deserializeTokenInfos(ReadBuffer & istr, size_t num_tokens, const std::vector<size_t> & matched_indices);

    /// Deserializes tokens from a dictionary block.
    /// Returns the tokens column and the tokens format.
    /// Stops and returns a null column as soon as the decoded bytes of the tokens exceed `max_decoded_bytes`:
    /// the rest of the block is not read, so `istr` is left in the middle of the block.
    static std::pair<ColumnPtr, UInt64> deserializeTokens(ReadBuffer & istr, size_t max_decoded_bytes = std::numeric_limits<size_t>::max());

    /// Deserializes a dictionary block into a new DictionaryBlock.
    /// If `with_postings` is false, embedded postings (and their inline weights) are skipped.
    static DictionaryBlock deserializeDictionaryBlock(ReadBuffer & istr, bool with_postings);
};

using TokenToPostingsMap = AbslFlatHashMap<String, PostingListPtr>;

class TextIndexAnalyzer;

/// Text index granule created on reading of the index.
struct MergeTreeIndexGranuleText final : public IMergeTreeIndexGranule
{
public:
    explicit MergeTreeIndexGranuleText(MergeTreeIndexTextParams params_);
    ~MergeTreeIndexGranuleText() override;

    [[nodiscard]] const MergeTreeIndexTextParams & getParams() const { return params; }

    void serializeBinary(WriteBuffer & ostr) const override;
    void deserializeBinary(ReadBuffer & istr, MergeTreeIndexVersion version) override;
    void deserializeBinaryWithMultipleStreams(MergeTreeIndexInputStreams & streams, MergeTreeIndexDeserializationState & state) override;

    [[nodiscard]] bool empty() const override { return is_empty; }
    [[nodiscard]] size_t memoryUsageBytes() const override;

    [[nodiscard]] const TextIndexAnalyzer & getAnalyzer() const { return *analyzer; }

    void setCurrentRange(RowsRange range) { current_range = std::move(range); }
    [[nodiscard]] const std::optional<RowsRange> & getCurrentRange() const { return current_range; }
    [[nodiscard]] const String & getIndexIdForCaches() const { return index_id_for_caches; }
    [[nodiscard]] IPostingListCodec::Type getPostingsCodecType() const { return postings_codec_type; }
    [[nodiscard]] MergeTreeTextIndexSerializationVersion getSerializationVersion() const { return serialization_version; }
    [[nodiscard]] UInt8 getPositionsCodec() const { return positions_codec; }
    [[nodiscard]] TextIndexScoringKind getScoringKind() const { return scoring; }

    [[nodiscard]] const TextIndexScoringStats & getTextIndexScoringStats() const { return scoring_stats; }

    struct PostingsBlock
    {
        PostingListPtr postings;
        /// Set only when the block is read with the term frequencies.
        ScoringPostingsPtr scoring;
    };

    /// Reads a single posting-list block, through the postings cache. With `with_term_frequencies`, the block
    /// is decoded to the flat array of row ids with their per-row term frequencies (the input of BM25 scoring)
    /// and the bitmap is derived from it in the same pass.
    static PostingsBlock readPostingsBlock(
        MergeTreeIndexReaderStream & stream,
        MergeTreeIndexDeserializationState & state,
        const TokenPostingsInfo & token_info,
        size_t block_idx,
        PostingsSerialization & postings_serialization,
        const String & index_id_for_caches,
        bool with_term_frequencies);

    /// Flat postings with term frequencies of the single-block token whose block starts at `offset_in_file`,
    /// decoded during the analysis of a granule for a query computing `bm25()`. Null if not decoded.
    [[nodiscard]] ScoringPostingsPtr getScoringPostings(UInt64 offset_in_file) const;

private:
    /// Reads dictionary blocks and analyzes them for tokens.
    void analyzeDictionaryForTokens(const DictionarySparseIndex & sparse_index, MergeTreeIndexReaderStream & dictionary_stream, MergeTreeIndexDeserializationState & state);
    /// Reads dictionary blocks and analyzes them for patterns.
    void analyzeDictionaryForPatterns(const DictionarySparseIndex & sparse_index, MergeTreeIndexReaderStream & dictionary_stream, MergeTreeIndexDeserializationState & state);
    /// Fills tokens and their infos from the cache.
    /// Returns tokens that are not in the cache and need to be read from the dictionary file.
    std::vector<String> fillTokensFromCache(MergeTreeIndexDeserializationState & state);

    /// Reads the single-segment posting lists of the needed tokens and folds them into the analyzer.
    /// Opens the postings stream itself, once the tokens are known, with a buffer that fits the largest of the lists.
    void analyzePostings(PostingsSerialization & postings_serialization, MergeTreeIndexDeserializationState & state);

    /// Reads the single-segment posting list of `token` to fold it into the analyzer. Unless the whole list is in the cache,
    /// decodes only the packed blocks that the analyzer cannot drop (see `TextIndexAnalyzer::getPostingsBlockFilter`)
    /// from the compressed segment, which is cached and shared with the lazy cursors.
    PostingListPtr readPostingsForAnalysis(
        std::string_view token,
        const TokenPostingsInfo & token_info,
        MergeTreeIndexReaderStream & stream,
        MergeTreeIndexDeserializationState & state,
        PostingsSerialization & postings_serialization);

    bool is_empty = true;
    MergeTreeIndexTextParams params;
    /// Analyzer for the text index. Tracks regular tokens, pattern tokens, and per-query state.
    std::unique_ptr<TextIndexAnalyzer> analyzer;
    /// Current range of rows that is being processed. If set, mayBeTrueOnGranule returns more precise result.
    std::optional<RowsRange> current_range;
    /// Unique identifier for text index in the current data part.
    String index_id_for_caches;
    /// Codec type used to serialize postings in this granule.
    IPostingListCodec::Type postings_codec_type = IPostingListCodec::Type::None;
    /// On-disk serialization version of the text index header.
    MergeTreeTextIndexSerializationVersion serialization_version = MergeTreeTextIndexSerializationVersion::V0_Initial;
    /// Positions on-disk codec persisted in the header.
    UInt8 positions_codec = 0;
    /// Scoring kind persisted in the header.
    TextIndexScoringKind scoring = TextIndexScoringKind::None;
    /// Per-part statistics for BM25 scoring, read from the text index header.
    TextIndexScoringStats scoring_stats;
    /// Flat postings with term frequencies of the single-block tokens decoded during the analysis
    /// for the scoring cursors of the query, keyed by the block's offset in the postings file.
    AbslFlatHashMap<UInt64, ScoringPostingsPtr> scoring_postings_by_offset;
};

/// The header of the text index of a data part and the infos of the looked up tokens present in its dictionary.
struct TextIndexTokensLookup
{
    std::shared_ptr<TextIndexHeader> header;
    TokenToPostingsInfosMap token_infos;
};

/// Reads the header of the text index of a data part and looks up `tokens` in its dictionary, through the caches of `condition_text`.
/// Unlike the analysis of a granule, which stops looking up the tokens of the search queries that cannot match, it looks up every token.
TextIndexTokensLookup lookupTextIndexTokens(
    const IMergeTreeDataPartInfoForReader & part_info,
    const IMergeTreeIndex & index,
    const MergeTreeIndexConditionText & condition_text,
    const std::vector<String> & tokens,
    const MergeTreeReaderSettings & reader_settings);

/// Text index granule created on writing of the index.
/// It differs from MergeTreeIndexGranuleText because it
/// is used only when building the index and stores different data structures.
struct MergeTreeIndexGranuleTextWritable : public IMergeTreeIndexGranule
{
    MergeTreeIndexGranuleTextWritable(
        MergeTreeIndexTextParams params_,
        IPostingListCodec::Type posting_list_codec_type_,
        TokenToPostingsBuilderMap && tokens_map_,
        std::unique_ptr<Arena> && arena_,
        SortedTokens && sorted_tokens_,
        PaddedPODArray<UInt8> && doc_lengths_,
        UInt64 num_docs_,
        UInt64 sum_doc_length_);

    ~MergeTreeIndexGranuleTextWritable() override = default;

    void serializeBinary(WriteBuffer & ostr) const override;
    void serializeBinaryWithMultipleStreams(MergeTreeIndexOutputStreams & streams, const MergeTreeIndexSerializationState & state) const override;
    void deserializeBinary(ReadBuffer & istr, MergeTreeIndexVersion version) override;

    [[nodiscard]] bool empty() const override { return sorted_tokens.empty(); }
    [[nodiscard]] size_t memoryUsageBytes() const override;

    MergeTreeIndexTextParams params;
    IPostingListCodec::Type posting_list_codec_type = IPostingListCodec::Type::None;
    TokenToPostingsBuilderMap tokens_map;
    std::unique_ptr<Arena> arena;
    /// Sorted view of tokens with their posting/position builders (non-owning; references the fields above).
    SortedTokens sorted_tokens;
    LoggerPtr logger;

    /// BM25 scoring state, carried from the granule builder.
    PaddedPODArray<UInt8> doc_lengths;
    UInt64 num_docs = 0;
    UInt64 sum_doc_length = 0;
};

struct ITokenizer;
using TokenizerPtr = const ITokenizer *;

class MergeTreeIndexTextPostprocessor;
struct MergeTreeIndexTextInlineFilter;

namespace detail
{

/// Bloom filter keeping all bits of a key in one 64-bit word, remixes the hash to not correlate with hash tables using it.
template <size_t bits_per_key, size_t num_hashes>
class RegisterBlockedBloomFilter
{
    static_assert(bits_per_key > 0);
    static_assert(num_hashes > 0 && num_hashes * 6 <= 32);

public:
    void init(size_t num_keys)
    {
        words.resize_fill(roundUpToPowerOfTwoOrZero(std::max<size_t>(1, num_keys * bits_per_key / 64)), 0);
        mask = words.size() - 1;
    }

    [[nodiscard]] bool empty() const { return words.empty(); }

    ALWAYS_INLINE void add(UInt64 hash)
    {
        const UInt64 mixed_hash = intHash64(hash);
        words[mixed_hash & mask] |= bitsOf(mixed_hash);
    }

    [[nodiscard]] ALWAYS_INLINE bool mayContain(UInt64 hash) const
    {
        const UInt64 mixed_hash = intHash64(hash);
        const UInt64 bits = bitsOf(mixed_hash);
        return (words[mixed_hash & mask] & bits) == bits;
    }

private:
    static ALWAYS_INLINE UInt64 bitsOf(UInt64 mixed_hash)
    {
        UInt64 bits = 0;
        for (size_t i = 0; i < num_hashes; ++i)
            bits |= 1ULL << ((mixed_hash >> (32 + 6 * i)) & 63);
        return bits;
    }

    PaddedPODArray<UInt64> words;
    UInt64 mask = 0;
};

}

struct MergeTreeIndexTextGranuleBuilder
{
    MergeTreeIndexTextGranuleBuilder(
        MergeTreeIndexTextParams params_,
        TokenizerPtr tokenizer_,
        const IPostingListCodec * posting_list_codec_);

    /// The context for `addDocument`/`addToken`; created once per batch of added documents.
    [[nodiscard]] PostingListBuildContext buildContext() const;
    /// Extracts tokens from the document and adds them to the granule.
    void addDocument(std::string_view document, const PostingListBuildContext & context);
    // Adds a document to the granule. The document is inserted directly as a single token.
    void addToken(std::string_view token, const PostingListBuildContext & context);
    /// Starts the next element of an `Array` row, `position_increment_gap` positions after the previous token.
    void startElement();
    /// Adds the rows from a column or array of `LowCardinality`, tokenizing each dictionary value once.
    void addDocumentsFromLowCardinality(ColumnPtr column, size_t start_row, size_t rows_read, const PostingListBuildContext & context);

    void incrementCurrentRow();

    void setCurrentRow(size_t row);

    /// Takes `count` consecutive positions after the pending gap and returns the first.
    UInt32 takeTokenPositions(UInt32 count);

    std::unique_ptr<MergeTreeIndexGranuleTextWritable> build();
    [[nodiscard]] bool empty() const { return is_empty; }
    void reset();

    void seedDropFilter();

    MergeTreeIndexTextParams params;
    TokenizerPtr tokenizer;
    const IPostingListCodec * posting_list_codec = nullptr;

    bool is_empty = true;
    UInt64 current_row = 0;
    /// Position of the next token within the current row.
    UInt32 current_token_position = 0;
    /// Free positions to skip before the next token, set by `startElement`.
    UInt32 pending_position_gap = 0;
    UInt64 num_processed_tokens = 0;
    UInt64 tokens_in_current_row = 0;

    /// Posting list builders for each token.
    TokenToPostingsBuilderMap tokens_map;
    /// Keys may be serialized into arena (see ArenaPackedStringHolder).
    std::unique_ptr<Arena> arena;
    /// IN/NOT IN filter-only postprocessor fast path: `IN` marks dropped tokens in the map on first
    /// insertion, `NOT IN` collects postings only for the pre-seeded keep-set tokens. Non-owning.
    const MergeTreeIndexTextInlineFilter * postprocessor_drop_filter = nullptr;
    /// Per-row document length quantised to a single `SmallFloat` byte, accumulated when scoring is on.
    PaddedPODArray<UInt8> doc_lengths;
    /// Sum of per-row document lengths, used as a per-part statistic for BM25 scoring.
    UInt64 sum_doc_length = 0;

    /// Skips `tokens_map` probes for tokens outside the keep set; empty for a small keep set.
    detail::RegisterBlockedBloomFilter</*bits_per_key=*/ 16, /*num_hashes=*/ 4> keep_set_bloom;
};

class MergeTreeIndexTextPreprocessor;
using MergeTreeIndexTextPreprocessorPtr = std::shared_ptr<MergeTreeIndexTextPreprocessor>;

class MergeTreeIndexTextPostprocessor;
using MergeTreeIndexTextPostprocessorPtr = std::shared_ptr<MergeTreeIndexTextPostprocessor>;

struct MergeTreeIndexAggregatorText final : IMergeTreeIndexAggregator
{
    MergeTreeIndexAggregatorText(
        String index_column_name_,
        MergeTreeIndexTextParams params_,
        TokenizerPtr tokenizer_,
        const IPostingListCodec * posting_list_codec_,
        MergeTreeIndexTextPreprocessorPtr preprocessor_,
        MergeTreeIndexTextPostprocessorPtr postprocessor_);

    ~MergeTreeIndexAggregatorText() override = default;

    [[nodiscard]] bool empty() const override { return granule_builder.empty(); }
    MergeTreeIndexGranulePtr getGranuleAndReset() override;
    void update(const Block & block, size_t * pos, size_t limit) override;
    void setCurrentRow(size_t row) { granule_builder.setCurrentRow(row); }
    [[nodiscard]] UInt64 getNumProcessedTokens() const { return granule_builder.num_processed_tokens; }

private:
    /// Iterates over a ColumnArray(String) slice and calls addDocument<tokenize> on each element.
    /// For already tokenized rows, `element_token_offsets` mark where the `Array` elements end, to place the gap there.
    template <bool tokenize>
    void addDocumentsFromArray(
        ColumnPtr column,
        size_t start_row,
        size_t rows_read,
        const PostingListBuildContext & context,
        const IColumn::Offsets * element_token_offsets = nullptr);

    /// One token per `(key, value)` pair of a ColumnMap slice. `keyValuePairs` only.
    void addDocumentsFromMap(ColumnPtr column, size_t start_row, size_t rows_read, const PostingListBuildContext & context);

    String index_column_name;
    MergeTreeIndexTextParams params;
    /// A private clone of the index tokenizer when it is stateful (e.g. the Japanese or sparse-grams
    /// tokenizers), so concurrent aggregators do not share mutable parsing state; null otherwise.
    std::shared_ptr<const ITokenizer> owned_tokenizer;
    TokenizerPtr tokenizer;
    MergeTreeIndexTextGranuleBuilder granule_builder;
    MergeTreeIndexTextPreprocessorPtr preprocessor;
    MergeTreeIndexTextPostprocessorPtr postprocessor;
    /// True when the postprocessor is an IN/NOT IN filter handled by the per-distinct-token drop fast path.
    bool use_postprocessor_drop_fast_path = false;
};

class MergeTreeIndexText final : public IMergeTreeIndex
{
public:
    MergeTreeIndexText(
        StorageMetadataPtr metadata_snapshot_,
        const IndexDescription & index_,
        MergeTreeIndexTextParams params_,
        std::unique_ptr<ITokenizer> tokenizer_,
        std::unique_ptr<IPostingListCodec> posting_list_codec_);

    ~MergeTreeIndexText() override = default;

    [[nodiscard]] MergeTreeIndexTextParams getParams() const { return params; }
    [[nodiscard]] bool isTextIndex() const override { return true; }

    [[nodiscard]] MergeTreeIndexSubstreams getSubstreams() const override;
    using IMergeTreeIndex::getPhysicalFormat;
    [[nodiscard]] MergeTreeIndexFormat getPhysicalFormat(
        const MergeTreeDataPartChecksums & checksums,
        const IDataPartStorage & storage,
        const std::string & relative_path_prefix) const override;

    [[nodiscard]] MergeTreeIndexGranulePtr createIndexGranule() const override;
    [[nodiscard]] MergeTreeIndexAggregatorPtr createIndexAggregator() const override;
    MergeTreeIndexConditionPtr createIndexCondition(const ActionsDAG::Node * predicate, ContextPtr context) const override;

    [[nodiscard]] const IPostingListCodec * getPostingListCodec() const { return posting_list_codec.get(); }
    static DataTypePtr getNestedDataType(const DataTypePtr & data_type);

    MergeTreeIndexTextParams params;
    std::unique_ptr<ITokenizer> tokenizer;
    std::unique_ptr<IPostingListCodec> posting_list_codec;
    MergeTreeIndexTextPreprocessorPtr preprocessor;
    MergeTreeIndexTextPostprocessorPtr postprocessor;
    /// Name of the index expression rewritten as `optimize_empty_string_comparisons` rewrites queries.
    std::optional<String> normalized_index_column_name;
    /// Shared by all conditions created by this index object, i.e. by the whole query, see `TextIndexAutomatonBudget`.
    TextIndexAutomatonBudgetPtr automaton_budget = std::make_shared<TextIndexAutomatonBudget>();
};

}
