#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/IMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/TextIndexAnalyzer.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnTuple.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/HashTable/HashSet.h>
#include <Common/Logger.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>
#include <Core/ColumnWithTypeAndName.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/Serializations/SerializationNumber.h>
#include <DataTypes/Serializations/SerializationString.h>
#include <Interpreters/Context.h>
#include <Interpreters/ITokenizer.h>
#include <Interpreters/TokenizerFactory.h>
#include <IO/WriteBufferFromVector.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/MergeTree/IDataPartStorage.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeDataPartChecksum.h>
#include <Storages/MergeTree/MergeTreeIndexConditionText.h>
#include <Storages/MergeTree/MergeTreeIndexGranularity.h>
#include <Storages/MergeTree/MergeTreeIndexPrefetch.h>
#include <Storages/MergeTree/MergeTreeIndexReader.h>
#include <Storages/MergeTree/MarkRange.h>
#include <Storages/MergeTree/MergeTreeIndexTextPostingListCodec.h>
#include <Storages/MergeTree/PostingListWeightsCodec.h>
#include <Storages/MergeTree/MergeTreeIndexTextPostprocessor.h>
#include <Storages/MergeTree/TextIndexPositionCodec.h>
#include <Storages/MergeTree/TextIndexBlockedPositionsCodec.h>
#include <Storages/MergeTree/MergeTreeIndexTextPreprocessor.h>
#include <Storages/MergeTree/MergeTreeWriterStream.h>
#include <Storages/MergeTree/SmallFloat.h>
#include <Storages/MergeTree/TextIndexCache.h>
#include <Storages/MergeTree/TextIndexUtils.h>
#include <Storages/MergeTree/MergeTreeSettings.h>

#include <base/EnumReflection.h>
#include <base/arithmeticOverflow.h>
#include <base/range.h>
#include <base/scope_guard.h>
#include <base/types.h>
#include <base/PackedStringRef.h>
#include <fmt/ranges.h>

#include <limits>
#include <numeric>

namespace ProfileEvents
{
    extern const Event TextIndexReadDictionaryBlocks;
    extern const Event TextIndexDictionaryBytesRead;
    extern const Event TextIndexPatternScanSkippedByCost;
    extern const Event TextIndexReadSparseIndexBlocks;
    extern const Event TextIndexReadGranulesMicroseconds;
    extern const Event TextIndexReadPostings;
    extern const Event TextIndexTokensCacheHits;
    extern const Event TextIndexTokensCacheMisses;
    extern const Event TextIndexTokensCacheNegativeHits;
    extern const Event TextIndexTokensCacheNegativeMisses;
    extern const Event TextIndexDiscardPatternScan;
    extern const Event TextIndexPatternBypassCacheHits;
    extern const Event TextIndexDictionaryPrefetches;
    extern const Event TextIndexPostingsPrefetches;
    extern const Event SkipIndexPrefetches;
    extern const Event TextIndexAnalysisPackedBlocksDecoded;
    extern const Event TextIndexAnalysisPackedBlocksSkipped;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int INCORRECT_NUMBER_OF_COLUMNS;
    extern const int CORRUPTED_DATA;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TOO_LARGE_STRING_SIZE;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsNonZeroUInt64 text_index_dictionary_block_size;
    extern const MergeTreeSettingsBool text_index_dictionary_block_frontcoding_compression;
    extern const MergeTreeSettingsNonZeroUInt64 text_index_posting_list_block_size;
    extern const MergeTreeSettingsTextIndexPostingListCodec text_index_posting_list_codec;
    extern const MergeTreeSettingsMergeTreeTextIndexSerializationVersion text_index_serialization_version;
    extern const MergeTreeSettingsBool allow_experimental_text_index_scoring;
    extern const MergeTreeSettingsBool enable_text_index_phrase_search;
}

namespace Setting
{
    extern const SettingsUInt64 text_index_like_max_postings_to_read;
    extern const SettingsFloat text_index_hint_max_selectivity;
    extern const SettingsBool use_text_index_negative_tokens_cache;
    extern const SettingsBool use_text_index_pattern_bypass_cache;
}

/// The enum values are written verbatim into the text index header and must remain stable.
static_assert(static_cast<UInt64>(MergeTreeTextIndexSerializationVersion::V0_Initial) == 0);
static_assert(static_cast<UInt64>(MergeTreeTextIndexSerializationVersion::V1_WithCodec) == 1);
static_assert(static_cast<UInt64>(MergeTreeTextIndexSerializationVersion::V2_WithPositions) == 2);
static_assert(static_cast<UInt64>(MergeTreeTextIndexSerializationVersion::V3_WithScoring) == 3);
static_assert(static_cast<UInt64>(IPostingListCodec::Type::None) == 0);
static_assert(static_cast<UInt64>(IPostingListCodec::Type::Bitpacking) == 1);
static_assert(static_cast<UInt64>(IPostingListCodec::Type::PFor) == 2);

/// Kept as a fixed default rather than a MergeTree setting: a mutable table-level default would let
/// an index's positions value change after parts exist, mixing positional and non-positional parts
/// within one index.
static constexpr bool DEFAULT_POSITIONS = false;

/// Fixed for the same reason. A phrase with slop below the gap cannot span two `Array` elements.
static constexpr UInt64 DEFAULT_POSITION_INCREMENT_GAP = 63;
/// Keeps the gap a one-byte VarUInt and bounds the growth of positions.
static constexpr UInt64 MAX_POSITION_INCREMENT_GAP = 127;

static String formatTokensForLogs(const ITokenizer & tokenizer, const std::vector<String> & tokens)
{
    Strings formatted;
    formatted.reserve(tokens.size());
    for (const auto & token : tokens)
        formatted.push_back(tokenizer.formatTokenForLogs(token));

    return fmt::format("[{}]", fmt::join(formatted, ", "));
}

DictionaryBlock::DictionaryBlock(ColumnPtr tokens_, std::vector<TokenPostingsInfo> token_infos_, UInt64 tokens_format_)
    : tokens(std::move(tokens_))
    , token_infos(std::move(token_infos_))
    , tokens_format(tokens_format_)
{
}

bool DictionaryBlock::empty() const
{
    return !tokens || tokens->empty();
}

size_t DictionaryBlock::size() const
{
    return tokens ? tokens->size() : 0;
}

DictionarySparseIndex::DictionarySparseIndex(ColumnPtr tokens_, ColumnPtr offsets_in_file_)
    : tokens(std::move(tokens_)), offsets_in_file(std::move(offsets_in_file_))
{
}

size_t DictionarySparseIndex::size() const
{
    if (const auto * tokens_column = std::get_if<ColumnPtr>(&tokens))
        return *tokens_column ? (*tokens_column)->size() : 0;

    return std::get<BitPackedStringArray>(tokens).size();
}

size_t DictionarySparseIndex::lowerBound(std::string_view token) const
{
    auto range = collections::range(0, size());

    auto it = std::lower_bound(range.begin(), range.end(), token, [this](size_t lhs_idx, std::string_view rhs)
    {
        return getToken(lhs_idx) < rhs;
    });

    return it - range.begin();
}

size_t DictionarySparseIndex::upperBound(std::string_view token) const
{
    auto range = collections::range(0, size());

    auto it = std::upper_bound(range.begin(), range.end(), token, [this](std::string_view lhs, size_t rhs_idx)
    {
        return lhs < getToken(rhs_idx);
    });

    return it - range.begin();
}

std::string_view DictionarySparseIndex::getToken(size_t idx) const
{
    if (const auto * tokens_column = std::get_if<ColumnPtr>(&tokens))
        return assert_cast<const ColumnString &>(**tokens_column).getDataAt(idx);

    return std::get<BitPackedStringArray>(tokens).get(idx);
}

UInt64 DictionarySparseIndex::getOffsetInFile(size_t idx) const
{
    if (const auto * offsets_column = std::get_if<ColumnPtr>(&offsets_in_file))
        return assert_cast<const ColumnUInt64 &>(**offsets_column).getData()[idx];

    return std::get<BitPackedUInt64Array>(offsets_in_file).get(idx);
}

ColumnPtr DictionarySparseIndex::getTokensColumn() const
{
    const auto * tokens_column = std::get_if<ColumnPtr>(&tokens);
    if (!tokens_column || !*tokens_column)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Tokens in sparse index of text index must not be bit-packed here");

    return *tokens_column;
}

ColumnPtr DictionarySparseIndex::getOffsetsColumn() const
{
    const auto * offsets_column = std::get_if<ColumnPtr>(&offsets_in_file);
    if (!offsets_column || !*offsets_column)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Offsets in sparse index of text index must not be bit-packed here");

    return *offsets_column;
}

size_t DictionarySparseIndex::memoryUsageBytes() const
{
    size_t tokens_bytes = 0;
    size_t offsets_bytes = 0;

    if (const auto * tokens_column = std::get_if<ColumnPtr>(&tokens))
        tokens_bytes = (*tokens_column) ? (*tokens_column)->allocatedBytes() : 0;
    else
        tokens_bytes = std::get<BitPackedStringArray>(tokens).allocatedBytes();

    if (const auto * offsets_column = std::get_if<ColumnPtr>(&offsets_in_file))
        offsets_bytes = (*offsets_column) ? (*offsets_column)->allocatedBytes() : 0;
    else
        offsets_bytes = std::get<BitPackedUInt64Array>(offsets_in_file).allocatedBytes();

    return sizeof(*this) + tokens_bytes + offsets_bytes;
}

void DictionarySparseIndex::optimize()
{
    if (const auto * tokens_column = std::get_if<ColumnPtr>(&tokens); tokens_column && *tokens_column)
    {
        const auto & tokens_string = assert_cast<const ColumnString &>(**tokens_column);
        tokens = BitPackedStringArray(tokens_string.getChars(), tokens_string.getOffsets());
    }

    if (const auto * offsets_column = std::get_if<ColumnPtr>(&offsets_in_file); offsets_column && *offsets_column)
    {
        const auto & offsets_data = assert_cast<const ColumnUInt64 &>(**offsets_column).getData();
        offsets_in_file = BitPackedUInt64Array(std::span(offsets_data.begin(), offsets_data.end()));
    }
}

PostingsSerialization::PostingsSerialization(
    PostingListCodecPtr posting_list_codec_,
    MergeTreeTextIndexSerializationVersion serialization_version_,
    TextIndexScoringKind scoring_)
    : posting_list_codec(std::move(posting_list_codec_))
    , serialization_version(serialization_version_)
    , scoring(scoring_)
    , raw_postings_buffer(MAX_CARDINALITY_FOR_RAW_POSTINGS)
{
    chassert(posting_list_codec);
}

TextIndexScoringKind PostingsSerialization::getScoring(UInt64 header, TextIndexScoringKind scoring)
{
    if (!(header & HasWeights))
        return TextIndexScoringKind::None;

    if (scoring == TextIndexScoringKind::None)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Corrupted data in text index: posting list has weights while the index has no scoring");

    return scoring;
}

const IPostingListCodec & PostingsSerialization::resolveCodec(UInt64 header)
{
    if (!posting_list_codec)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "No posting list codec is configured");

    /// An uncompressed posting list is always a plain serialized roaring bitmap.
    if (!(header & IsCompressed))
    {
        static const PostingListCodecNone codec_none;
        return codec_none;
    }

    if (serialization_version < MergeTreeTextIndexSerializationVersion::V1_WithCodec)
    {
        /// Pre-V1_WithCodec parts don't persist the codec type, but Bitpacking was the only
        /// compression codec at the time, so an IsCompressed posting list must be Bitpacking.
        if (posting_list_codec->getType() == IPostingListCodec::Type::None)
            posting_list_codec = PostingListCodecFactory::createPostingListCodec(IPostingListCodec::Type::Bitpacking);
    }

    if (posting_list_codec->getType() == IPostingListCodec::Type::None)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Posting list header marks compressed data but configured codec is None");
    }

    return *posting_list_codec;
}

/// Raw posting lists are never compressed, so the flags are mutually exclusive.
static void checkPostingListFlags(UInt64 header)
{
    using Flags = PostingsSerialization::Flags;

    if ((header & Flags::RawPostings) && (header & Flags::IsCompressed))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Posting list header marks the data as both raw and compressed");
}

static void skipVarUInts(ReadBuffer & istr, size_t count)
{
    for (size_t i = 0; i < count; ++i)
        ignoreVarUInt(istr);
}

template <typename Container>
static void readVarUInts(ReadBuffer & istr, size_t count, Container & values)
{
    values.resize(count);

    for (size_t i = 0; i < count; ++i)
        readVarUInt(values[i], istr);
}

/// Row ids are offsets of rows in the part. The row ranges of a token strictly increase (see `deserializeTokenInfo`),
/// and the readers keep every row id inside the range of its segment, so the last range bounds all row ids of the token.
static void checkTokenRowsInPart(const TokenPostingsInfo & info, size_t part_rows)
{
    if (!info.ranges.empty() && info.ranges.back().end >= part_rows)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted data in text index: posting list ends at row id {} while the part has {} rows",
            info.ranges.back().end, part_rows);
    }
}

UInt64 TokenPostingsInfo::getMaxSegmentCardinality(size_t segment_idx) const
{
    /// `deserializeTokenInfo` checked that the range is not inverted.
    const auto & range = ranges[segment_idx];
    chassert(range.begin <= range.end);
    return std::min<UInt64>(cardinality, range.end - range.begin + 1);
}

/// The row range of a segment is written as its first and its last row id, so a decoded segment must start and end at them.
/// Together with the order of the row ids, which the decoders verify, this keeps every row id inside the range.
/// The count matters for the lazy cursor, which takes it from the segment header, while the eager readers count the distinct
/// row ids they decode.
void TokenPostingsInfo::checkSegmentRowRange(size_t segment_idx, UInt64 segment_cardinality, UInt64 first_row_id, UInt64 last_row_id) const
{
    const auto & range = ranges[segment_idx];

    if (segment_cardinality == 0 || first_row_id != range.begin || last_row_id != range.end || segment_cardinality > getMaxSegmentCardinality(segment_idx))
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted data in text index: posting list segment {} has {} row ids from {} to {} while its row range is [{}, {}]",
            segment_idx, segment_cardinality, first_row_id, last_row_id, range.begin, range.end);
    }
}

/// Raw and embedded postings are written in the strictly increasing order. Together with the row range of the segment
/// (equal to the first and the last row id), it guarantees that every row id lies inside the range, which consumers rely on.
static void checkRawRowIdsOrder(std::span<const UInt32> row_ids)
{
    for (size_t i = 1; i < row_ids.size(); ++i)
    {
        if (row_ids[i - 1] >= row_ids[i])
        {
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Corrupted data in text index: raw posting list row id {} at position {} does not follow the previous row id {}",
                row_ids[i], i, row_ids[i - 1]);
        }
    }
}

/// Raw and embedded postings store `(weight - 1)` per row id, so a stored `UInt32` maximum would wrap to the impossible weight 0.
static void restoreRawWeights(std::span<UInt32> weights)
{
    for (auto & weight : weights)
    {
        if (weight == std::numeric_limits<UInt32>::max())
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Corrupted data in text index: raw posting list stores weight {} which does not fit into UInt32", UInt64{weight} + 1);
        weight += 1;
    }
}

/// Small posting lists are stored as raw VarUInt-encoded row ids, followed by
/// one VarUInt-encoded `(weight - 1)` per row id if the posting list stores weights.
/// Appends the row ids to `row_ids` and, if `weights` is not null, the exact weight of every row to it.
static void deserializeRawPostings(
    ReadBuffer & istr,
    UInt64 header,
    UInt64 cardinality,
    PaddedPODArray<UInt32> & row_ids,
    PaddedPODArray<UInt32> * weights)
{
    size_t old_size = row_ids.size();
    row_ids.resize(old_size + cardinality);

    for (size_t i = old_size; i < row_ids.size(); ++i)
        readVarUInt(row_ids[i], istr);

    checkRawRowIdsOrder({row_ids.data() + old_size, cardinality});

    const bool has_weights = (header & PostingsSerialization::HasWeights) != 0;

    if (!weights)
    {
        if (has_weights)
            skipVarUInts(istr, cardinality);
        return;
    }

    size_t old_weights_size = weights->size();

    /// A posting list without stored weights implies `weight == 1` for every row.
    if (!has_weights)
    {
        weights->resize_fill(old_weights_size + cardinality, 1u);
        return;
    }

    weights->resize(old_weights_size + cardinality);

    for (size_t i = old_weights_size; i < weights->size(); ++i)
        readVarUInt((*weights)[i], istr);

    restoreRawWeights({weights->data() + old_weights_size, cardinality});
}

PostingListPtr PostingsSerialization::deserializeToBitmap(ReadBuffer & istr, const TokenPostingsInfo & info, size_t segment_idx)
{
    checkPostingListFlags(info.header);
    const auto postings_scoring = getScoring(info.header, scoring);
    auto postings = std::make_shared<PostingList>();

    if (info.header & RawPostings)
    {
        raw_postings_buffer.clear();
        deserializeRawPostings(istr, info.header, info.cardinality, raw_postings_buffer, nullptr);
        postings->addMany(raw_postings_buffer.size(), raw_postings_buffer.data());
    }
    else
    {
        resolveCodec(info.header).decode(istr, info.getMaxSegmentCardinality(segment_idx), *postings, postings_scoring, raw_data_buffer);
    }

    info.checkSegmentRowRange(segment_idx, postings->cardinality(), postings->minimum(), postings->maximum());
    return postings;
}

bool PostingsSerialization::hasBlockIndex(const TokenPostingsInfo & info)
{
    return (info.header & IsCompressed) && (info.header & HasBlockIndex);
}

void PostingsSerialization::deserializeToArray(ReadBuffer & istr, const TokenPostingsInfo & info, size_t segment_idx, PaddedPODArray<UInt32> & row_ids, PaddedPODArray<UInt32> * weights)
{
    checkPostingListFlags(info.header);
    const auto postings_scoring = getScoring(info.header, scoring);
    size_t old_size = row_ids.size();

    if (info.header & RawPostings)
    {
        deserializeRawPostings(istr, info.header, info.cardinality, row_ids, weights);
    }
    else
    {
        const auto & codec = resolveCodec(info.header);
        const UInt64 max_cardinality = info.getMaxSegmentCardinality(segment_idx);

        if (weights && postings_scoring != TextIndexScoringKind::None)
        {
            /// The codec decodes both the row ids and the exact per-row weights.
            codec.decodeWithWeights(istr, max_cardinality, row_ids, *weights, postings_scoring, raw_data_buffer);
        }
        else
        {
            codec.decode(istr, max_cardinality, row_ids, postings_scoring, raw_data_buffer);

            /// A posting list without stored weights implies `weight == 1` for every row.
            if (weights)
                weights->resize_fill(weights->size() + row_ids.size() - old_size, 1u);
        }
    }

    size_t cardinality = row_ids.size() - old_size;
    info.checkSegmentRowRange(segment_idx, cardinality, cardinality ? row_ids[old_size] : 0, cardinality ? row_ids.back() : 0);
}


bool RowsRange::intersects(const RowsRange & other) const
{
    return (begin <= other.begin && other.begin <= end) || (other.begin <= begin && begin <= other.end);
}

std::optional<RowsRange> RowsRange::intersectWith(const RowsRange & other) const
{
    if (!intersects(other))
        return std::nullopt;

    return RowsRange(std::max(begin, other.begin), std::min(end, other.end));
}

RowsRange RowsRange::unionWith(const RowsRange & other) const
{
    return RowsRange(std::min(begin, other.begin), std::max(end, other.end));
}

std::vector<size_t> TokenPostingsInfo::getBlocksToRead(const RowsRange & range) const
{
    std::vector<size_t> blocks;
    for (size_t i = 0; i < ranges.size(); ++i)
    {
        if (ranges[i].intersects(range))
            blocks.emplace_back(i);
    }
    return blocks;
}

size_t TokenPostingsInfo::bytesAllocated() const
{
    return sizeof(TokenPostingsInfo)
        + offsets.capacity() * sizeof(UInt64)
        + ranges.capacity() * sizeof(RowsRange)
        + (embedded_postings.capacity() > MAX_CARDINALITY_FOR_EMBEDDED_POSTINGS ? embedded_postings.capacity() * sizeof(UInt32) : 0);
}

MergeTreeIndexGranuleText::MergeTreeIndexGranuleText(MergeTreeIndexTextParams params_)
    : params(std::move(params_))
{
}

void MergeTreeIndexGranuleText::serializeBinary(WriteBuffer &) const
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Serialization of MergeTreeIndexGranuleText is not implemented");
}

void MergeTreeIndexGranuleText::deserializeBinary(ReadBuffer &, MergeTreeIndexVersion)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Index with type 'text' must be deserialized with 3 streams: index, dictionary, postings");
}

namespace
{

MergeTreeIndexSubstream getSubstream(const IMergeTreeIndex & index, MergeTreeIndexSubstream::Type type)
{
    const auto substreams = index.getSubstreams();
    auto it = std::ranges::find_if(substreams, [type](const auto & substream) { return substream.type == type; });

    if (it == substreams.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Index with type 'text' has no substream of type {}", magic_enum::enum_name(type));

    return *it;
}

ColumnPtr deserializeTokensRaw(ReadBuffer & istr, size_t num_tokens, size_t max_decoded_bytes)
{
    auto tokens_column = ColumnString::create();
    tokens_column->reserve(num_tokens);

    if (max_decoded_bytes == std::numeric_limits<size_t>::max())
    {
        auto serialization_string = SerializationString::create();
        serialization_string->deserializeBinaryBulk(*tokens_column, istr, num_tokens, 0.0);
        return tokens_column;
    }

    /// The same layout as `SerializationString::serializeBinaryBulk`: the size of each token followed by its bytes.
    ColumnString::Chars & data = tokens_column->getChars();
    ColumnString::Offsets & offsets = tokens_column->getOffsets();
    size_t offset = 0;
    for (size_t i = 0; i < num_tokens; ++i)
    {
        UInt64 token_size = 0;
        readVarUInt(token_size, istr);
        if (token_size > SerializationString::MAX_STRING_SIZE)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Corrupted text index dictionary: token size ({}) exceeds the maximum ({})", token_size, SerializationString::MAX_STRING_SIZE);
        if (token_size > max_decoded_bytes - offset)
            return nullptr;
        data.resize(offset + token_size);
        istr.readStrict(reinterpret_cast<char *>(&data[offset]), token_size);
        offset += token_size;
        offsets.push_back(offset);
    }

    return tokens_column;
}

ColumnPtr deserializeTokensFrontCoding(ReadBuffer & istr, size_t num_tokens, size_t max_decoded_bytes)
{
    auto tokens_column = ColumnString::create();

    if (num_tokens != 0)
    {
        tokens_column->reserve(num_tokens);
        ColumnString::Chars & data = tokens_column->getChars();
        ColumnString::Offsets & offsets = tokens_column->getOffsets();

        /// Avoiding calling resize in a loop improves the performance.
        /// The average length of words in English language is 4.7 characters, rounded up to the next power of 2.
        data.resize(roundUpToPowerOfTwoOrZero(num_tokens * 8));

        size_t offset = 0;

        /// Read the first token
        {
            UInt64 first_token_size = 0;
            readVarUInt(first_token_size, istr);
            /// Prevent a corrupt or malicious .dct file from allocating huge amounts of memory
            if (first_token_size > SerializationString::MAX_STRING_SIZE)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Corrupted text index dictionary: first token size ({}) exceeds the maximum ({})", first_token_size, SerializationString::MAX_STRING_SIZE);
            if (first_token_size > max_decoded_bytes)
                return nullptr;
            offset += first_token_size;
            if (offset > data.size())
                data.resize_exact(roundUpToPowerOfTwoOrZero(std::max(offset, data.size() * 2)));
            istr.readStrict(reinterpret_cast<char *>(data.data()), first_token_size);
            offsets.push_back(offset);
        }

        size_t previous_token_offset = 0;
        for (size_t i = 1; i < num_tokens; ++i)
        {
            const UInt64 data_offset = offset;

            UInt64 lcp = 0;
            readVarUInt(lcp, istr);
            UInt64 data_size = 0;
            readVarUInt(data_size, istr);

            /// Reject a corrupted or malicious `.dct`: an out-of-range `lcp` or an overflowing `lcp + data_size` would wrap `offset`, skip the resize, and cause an out-of-bounds write below.
            const UInt64 previous_token_size = data_offset - previous_token_offset;
            if (lcp > previous_token_size)
                throw Exception(
                    ErrorCodes::CORRUPTED_DATA,
                    "Corrupted text index dictionary: front-coding longest common prefix ({}) exceeds the previous token size ({})",
                    lcp, previous_token_size);

            UInt64 token_size = 0;
            UInt64 next_offset = 0;
            if (common::addOverflow(lcp, data_size, token_size) || common::addOverflow<UInt64>(offset, token_size, next_offset))
                throw Exception(
                    ErrorCodes::CORRUPTED_DATA,
                    "Corrupted text index dictionary: front-coding token size overflows (lcp = {}, data_size = {})",
                    lcp, data_size);

            if (token_size > SerializationString::MAX_STRING_SIZE)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Corrupted text index dictionary: front-coding token size ({}) exceeds the maximum ({})", token_size, SerializationString::MAX_STRING_SIZE);

            /// Front coding makes the decoded bytes of a block unbounded by its bytes in the file:
            /// a long token shared as a prefix takes two numbers to repeat.
            if (next_offset > max_decoded_bytes)
                return nullptr;

            offset = next_offset;

            if (offset > data.size())
                data.resize_exact(roundUpToPowerOfTwoOrZero(std::max(offset, data.size() * 2)));

            std::memcpy(&data[data_offset], &data[previous_token_offset], lcp);
            istr.readStrict(reinterpret_cast<char *>(&data[data_offset + lcp]), data_size);

            offsets.push_back(offset);
            previous_token_offset = data_offset;
        }

        data.resize_exact(offset);
    }

    return tokens_column;
}

using DictionaryBlockRanges = std::vector<std::pair<size_t, size_t>>;

/// Ascending, non-overlapping, half-open block ranges.
DictionaryBlockRanges blocksMatchingTokenKeyRanges(
    const DictionarySparseIndex & sparse_index, const std::optional<std::vector<TextIndexAnalyzer::TokenKeyRange>> & key_ranges)
{
    if (!key_ranges)
        return {{0, sparse_index.size()}};

    DictionaryBlockRanges block_ranges;
    block_ranges.reserve(key_ranges->size());

    for (const auto & key_range : *key_ranges)
    {
        /// A block is indexed by its first token, so the last block starting at or before `begin` may still hold `begin`.
        size_t first_block_after_begin = sparse_index.upperBound(key_range.begin);
        size_t range_begin = first_block_after_begin != 0 ? first_block_after_begin - 1 : 0;

        /// `end` is exclusive: a block whose first token is `end` holds no key of it. Equal bounds are the single key `begin`.
        size_t range_end = sparse_index.size();
        if (!key_range.end.empty())
            range_end = key_range.end == key_range.begin ? first_block_after_begin : sparse_index.lowerBound(key_range.end);

        if (range_begin < range_end)
            block_ranges.emplace_back(range_begin, range_end);
    }

    std::sort(block_ranges.begin(), block_ranges.end());

    DictionaryBlockRanges merged_ranges;
    merged_ranges.reserve(block_ranges.size());

    for (const auto & block_range : block_ranges)
    {
        if (!merged_ranges.empty() && block_range.first <= merged_ranges.back().second)
            merged_ranges.back().second = std::max(merged_ranges.back().second, block_range.second);
        else
            merged_ranges.push_back(block_range);
    }

    return merged_ranges;
}

/// Compressed bytes of a dictionary block. Each dictionary block starts a new compressed block, so a block
/// ends where the next one starts, and the last block ends at the end of the dictionary file.
UInt64 getDictionaryBlockBytes(const DictionarySparseIndex & sparse_index, size_t block_idx, size_t dictionary_file_size)
{
    UInt64 begin_offset = sparse_index.getOffsetInFile(block_idx);
    UInt64 end_offset = block_idx + 1 < sparse_index.size() ? sparse_index.getOffsetInFile(block_idx + 1) : dictionary_file_size;
    return end_offset > begin_offset ? end_offset - begin_offset : 0;
}

/// Below this many dictionary tokens and dictionary bytes the scan is cheap whatever the readable rows are,
/// so the cost check below does not bypass it. Both bounds are needed: with the `array` tokenizer a token is a whole
/// value, so a few tokens may still take many bytes to read and match.
constexpr size_t MIN_DICTIONARY_TOKENS_TO_SKIP_PATTERN_SCAN = 64 * 1024;
constexpr size_t MIN_DICTIONARY_BYTES_TO_SKIP_PATTERN_SCAN = 1024 * 1024;

/// How many uncompressed bytes of the indexed columns take as long to read and filter as one dictionary token takes
/// to scan. Measured: a token costs 28..35 ns to decode and match, a byte of a `String` column 0.25..0.7 ns.
constexpr size_t PATTERN_SCAN_TOKEN_COST_IN_COLUMN_BYTES = 100;

/// How many times evaluating one more pattern on a byte, already read, is cheaper than reading and filtering it once.
/// The same holds for the bytes of the rows and of the dictionary tokens. Measured: on a part of 1M distinct 19-byte
/// values, each `position` pattern adds about 0.18 of the cost of reading the rows once to the filter, and about 0.2
/// of the cost of reading the dictionary bytes to the scan.
constexpr double PATTERN_MATCH_COST_RATIO = 5.0;

/// The cost limit of the dictionary scan of the blocks of a part, see `getPatternScanBudget`.
struct PatternScanBudget
{
    /// The scan costs more than the readable rows even with the least bytes it may decode: do not start it.
    bool skip = false;
    /// The scan costs more than the readable rows once it decodes more bytes of tokens than this.
    size_t max_decoded_bytes = std::numeric_limits<size_t>::max();
};

/// Up to which bytes of decoded tokens the dictionary scan over `block_ranges` costs less than reading the rows that
/// are still readable in the columns the index is built on. The scan decodes and matches every token of the blocks,
/// so its cost has two parts: the per-token cost, estimated from the number of blocks times the dictionary block size
/// of the index, and the per-byte cost of the decoded tokens, which the matcher reads. The cost of the rows is their
/// uncompressed bytes, estimated from the sizes of the indexed columns, which are known only for wide parts; for other
/// parts, the total size of all columns is the estimate. The scan decodes each token once for all `num_pattern_queries`
/// queries, and the filter reads each row once for all of them, but both match the bytes separately for every pattern,
/// so the per-byte costs of the tokens and of the rows grow with the number of queries by `PATTERN_MATCH_COST_RATIO`
/// each.
///
/// The decoded bytes are known only once the blocks are decoded. Neither the compressed nor the serialized bytes bound
/// them: front coding stores only the suffix of a token after the prefix it shares with the previous one, so long
/// tokens with long common prefixes take few bytes in the file and many bytes once decoded. So the budget is checked
/// before the scan with a lower estimate of the decoded bytes, and during the scan, which stops as soon as the decoded
/// bytes exceed `max_decoded_bytes`, before matching them. The lower estimate is the compressed bytes of the blocks,
/// which are the differences of the blocks' offsets in the dictionary file, because each dictionary block starts a new
/// compressed block. The length of the first token of each block, kept in the sparse index, is not used: tokens are
/// ordered by their bytes and not by their lengths, so a long first token says nothing about the others, and a block
/// may hold far fewer tokens than the dictionary block size. Rejecting the scan by it would skip cheap scans of small
/// dictionaries that start with a long token, so it is left to the check during the scan.
/// The budget is unlimited when the readable rows or a size are unknown.
PatternScanBudget getPatternScanBudget(
    const DictionarySparseIndex & sparse_index,
    const DictionaryBlockRanges & block_ranges,
    const MergeTreeIndexDeserializationState & state,
    size_t num_pattern_queries)
{
    const PatternScanBudget unlimited;
    if (!state.readable_ranges)
        return unlimited;

    const auto & part_info = state.part_info;
    const size_t total_rows = part_info.getRowCount();
    if (total_rows == 0)
        return unlimited;

    const auto dictionary_substream = getSubstream(state.index, MergeTreeIndexSubstream::Type::TextIndexDictionary);
    const size_t dictionary_file_size = getIndexStreamFileSize(
        part_info, state.index.getFileName() + dictionary_substream.suffix, dictionary_substream.extension);
    if (dictionary_file_size == 0)
        return unlimited;

    size_t indexed_columns_bytes = 0;
    if (part_info.isWidePart())
    {
        for (const auto & column_name : state.index.index.expression->getRequiredColumns())
        {
            size_t column_bytes = part_info.getColumnSize(column_name).data_uncompressed;
            if (column_bytes == 0)
                return unlimited;
            indexed_columns_bytes += column_bytes;
        }
    }
    else
    {
        /// Other parts keep all columns in one file and record only its total size, not the sizes of the columns.
        /// The total size is an upper estimate of the bytes of the indexed columns.
        indexed_columns_bytes = part_info.getDataPart()->getTotalColumnsSize().data_uncompressed;
    }

    if (indexed_columns_bytes == 0)
        return unlimited;

    size_t blocks_to_scan = 0;
    size_t compressed_bytes_to_scan = 0;
    const size_t dictionary_block_size = typeid_cast<const MergeTreeIndexText &>(state.index).getParams().dictionary_block_size;
    for (const auto & [range_begin, range_end] : block_ranges)
    {
        blocks_to_scan += range_end - range_begin;

        UInt64 begin_offset = sparse_index.getOffsetInFile(range_begin);
        UInt64 end_offset = range_end < sparse_index.size() ? sparse_index.getOffsetInFile(range_end) : dictionary_file_size;
        if (end_offset > begin_offset)
            compressed_bytes_to_scan += end_offset - begin_offset;
    }

    const size_t tokens_to_scan = blocks_to_scan * dictionary_block_size;

    const auto & index_granularity = part_info.getIndexGranularity();
    size_t readable_rows = 0;
    for (const auto & range : *state.readable_ranges)
        readable_rows += index_granularity.getRowsCountInRange(range);

    const double readable_bytes = static_cast<double>(indexed_columns_bytes) * static_cast<double>(readable_rows) / static_cast<double>(total_rows);
    const double cost_per_byte = 1.0 + static_cast<double>(std::max<size_t>(num_pattern_queries, 1)) / PATTERN_MATCH_COST_RATIO;
    const double filter_cost = readable_bytes * cost_per_byte;
    const double tokens_cost = static_cast<double>(tokens_to_scan) * PATTERN_SCAN_TOKEN_COST_IN_COLUMN_BYTES;

    double max_decoded_bytes = (filter_cost - tokens_cost) / cost_per_byte;
    if (tokens_to_scan < MIN_DICTIONARY_TOKENS_TO_SKIP_PATTERN_SCAN)
        max_decoded_bytes = std::max(max_decoded_bytes, static_cast<double>(MIN_DICTIONARY_BYTES_TO_SKIP_PATTERN_SCAN));

    if (max_decoded_bytes < static_cast<double>(compressed_bytes_to_scan))
        return {.skip = true};

    if (max_decoded_bytes >= static_cast<double>(std::numeric_limits<size_t>::max()))
        return unlimited;

    return {.skip = false, .max_decoded_bytes = static_cast<size_t>(max_decoded_bytes)};
}

/// Unique identifier of the text index of a data part in the text index caches.
String makeIndexIdForCaches(const IMergeTreeDataPartInfoForReader & part_info, const IMergeTreeIndex & index)
{
    const auto & part_storage = *part_info.getDataPartStorage();
    return fmt::format("{}:{}:{}", part_storage.getDiskName(), part_storage.getFullPath(), index.getFileName());
}

std::shared_ptr<TextIndexHeader> loadHeader(
    MergeTreeIndexReaderStream & header_stream, const MergeTreeIndexConditionText & condition_text, const String & index_id_for_caches)
{
    const auto load_header = [&]
    {
        header_stream.seekToStart();
        auto loaded_header = std::make_shared<TextIndexHeader>(TextIndexSerialization::deserializeHeader(*header_stream.getDataBuffer()));

        /// Optimize the memory usage of the sparse index only if the header is put into the global cache.
        if (condition_text.useGlobalHeaderCache())
            loaded_header->sparse_index.optimize();

        return loaded_header;
    };

    auto header_hash = TextIndexHeaderCache::hash(index_id_for_caches);
    return condition_text.headerCache()->getOrSet(header_hash, load_header);
}

/// Whether the analysis finds a single-segment posting list in the cache: decoded, or as the compressed segment, which
/// `readPostingsForAnalysis` decodes without a read. The lookup loads nothing and counts no hits or misses.
bool isPostingListCached(const TextIndexPostingsCache & postings_cache, const String & index_id_for_caches, const TokenPostingsInfo & token_info)
{
    auto contains = [&](TextIndexPostingsCacheKind kind)
    {
        return postings_cache.contains(TextIndexPostingsCache::hash(index_id_for_caches, token_info.offsets.front(), static_cast<UInt8>(kind)));
    };

    return contains(TextIndexPostingsCacheKind::Roaring)
        || (PostingsSerialization::hasBlockIndex(token_info) && contains(TextIndexPostingsCacheKind::Segment));
}

/// Returns the indices of the found tokens in the dictionary block and the tokens absent from it.
std::pair<std::vector<size_t>, NameSet> matchTokens(const ColumnString & all_tokens, std::vector<std::string_view> needed_tokens)
{
    NameSet missing_tokens;
    std::vector<size_t> matched_indices;
    matched_indices.reserve(needed_tokens.size());

    size_t num_tokens = all_tokens.size();
    auto idx_range = collections::range(0, num_tokens);
    auto it_begin = idx_range.begin();

    /// Sort tokens lexicographically for correct binary search in the dictionary.
    std::sort(needed_tokens.begin(), needed_tokens.end());

    for (const auto & token : needed_tokens)
    {
        /// Use binary search to find indices of needed tokens in the block.
        auto it = std::lower_bound(it_begin, idx_range.end(), token, [&all_tokens](size_t lhs_idx, std::string_view rhs_ref)
        {
            return all_tokens.getDataAt(lhs_idx) < rhs_ref;
        });

        it_begin = it;
        size_t idx_in_block = it - idx_range.begin();

        if (idx_in_block < num_tokens && all_tokens.getDataAt(idx_in_block) == token)
            matched_indices.emplace_back(idx_in_block);
        else
            missing_tokens.insert(String(token));
    }

    return {std::move(matched_indices), std::move(missing_tokens)};
}

}

MergeTreeIndexGranuleText::~MergeTreeIndexGranuleText() = default;

void MergeTreeIndexGranuleText::deserializeBinaryWithMultipleStreams(MergeTreeIndexInputStreams & streams, MergeTreeIndexDeserializationState & state)
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::TextIndexReadGranulesMicroseconds);
    const auto & condition_text = typeid_cast<const MergeTreeIndexConditionText &>(*state.condition);

    /// Only the index stream is passed in `streams`: the dictionary and postings streams are opened by the analysis.
    auto * index_stream = streams.at(MergeTreeIndexSubstream::Type::Regular);
    if (!index_stream)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Index with type 'text' must be deserialized with the index stream");

    if (index_id_for_caches.empty())
        index_id_for_caches = makeIndexIdForCaches(state.part_info, state.index);

    is_empty = false;
    analyzer = std::make_unique<TextIndexAnalyzer>(condition_text);

    /// The streams of the windows read only during the analysis, including those started by `prefetchWithMultipleStreams`.
    SCOPE_EXIT({
        dictionary_window.reset();
        postings_window.reset();
    });

    /// Push the row ranges still readable after the analysis of the primary key and prior skip indexes into the analyzer.
    /// When they cover the whole part, there is nothing to clip the postings to.
    if (state.readable_ranges)
    {
        const auto & index_granularity = state.part_info.getIndexGranularity();
        std::vector<RowsRange> readable_row_ranges;
        readable_row_ranges.reserve(state.readable_ranges->size());
        size_t num_readable_rows = 0;

        for (const auto & range : *state.readable_ranges)
        {
            size_t row_begin = index_granularity.getMarkStartingRow(range.begin);
            size_t row_end = index_granularity.getMarkStartingRow(range.end);

            if (row_begin < row_end)
            {
                readable_row_ranges.emplace_back(row_begin, row_end - 1);
                num_readable_rows += row_end - row_begin;
            }
        }

        if (num_readable_rows < state.part_info.getRowCount())
            analyzer->setReadableRows(std::move(readable_row_ranges));
    }

    auto text_index_header = loadHeader(*index_stream, condition_text, index_id_for_caches);
    TextIndexSerialization::checkPositionIncrementGap(*text_index_header, params);
    auto postings_codec = PostingListCodecFactory::createPostingListCodec(text_index_header->codec_type);
    auto postings_serialization = PostingsSerialization(std::move(postings_codec), text_index_header->version, text_index_header->scoring);
    serialization_version = text_index_header->version;
    positions_codec = text_index_header->positions_codec;
    scoring = text_index_header->scoring;

    analyzeDictionaryForTokens(text_index_header->sparse_index, state);
    analyzeDictionaryForPatterns(text_index_header->sparse_index, state);

    if (state.text_index_read_postings)
        analyzePostings(postings_serialization, state);

    const auto & settings = condition_text.getContext()->getSettingsRef();
    analyzer->analyzeCardinalitiesAndBypassHints(static_cast<double>(settings[Setting::text_index_hint_max_selectivity]), state.part_info.getRowCount());

    /// Capture the codec after the analysis — for pre-V1_WithCodec parts the
    /// codec may have been lazily installed while decoding an IsCompressed posting list.
    postings_codec_type = postings_serialization.getPostingListCodec()->getType();
}

void MergeTreeIndexGranuleText::analyzeDictionaryForTokens(
    const DictionarySparseIndex & sparse_index,
    MergeTreeIndexDeserializationState & state)
{
    if (sparse_index.empty())
        return;

    const auto & condition_text = typeid_cast<const MergeTreeIndexConditionText &>(*state.condition);
    auto cardinalities_cache = condition_text.cardinalitiesCache();
    auto tokens_to_read = fillTokensFromCache(state);

    if (tokens_to_read.empty() || analyzer->alwaysFalse())
    {
        cardinalities_cache->update(analyzer->getAllTokenInfos(), analyzer->getMissingTokens(), state.part_info.getRowCount());
        return;
    }

    auto tokens_cache = condition_text.tokensCache();
    const bool use_negative_tokens_cache = condition_text.getContext()->getSettingsRef()[Setting::use_text_index_negative_tokens_cache];
    cardinalities_cache->sortTokens(tokens_to_read);

    /// The postings of the cached tokens are read while the dictionary blocks of the other tokens are.
    const auto & cached_token_infos = analyzer->getAllTokenInfos();
    prefetchPostings({cached_token_infos.begin(), cached_token_infos.end()}, state, /*share=*/ 1);

    LOG_TEST(getLogger("MergeTreeIndexGranuleText"), "Reading tokens {} from part {}",
        formatTokensForLogs(*condition_text.getTokenizer(), tokens_to_read), state.part_info.getDataPartStorage()->getFullPath());

    auto record_missing_token = [&](std::string_view token)
    {
        if (use_negative_tokens_cache)
        {
            tokens_cache->setNotFound(TextIndexTokensCache::hash(index_id_for_caches, token));
            ProfileEvents::increment(ProfileEvents::TextIndexTokensCacheNegativeMisses);
        }
        analyzer->addMissingToken(token);
    };

    /// Collect blocks ids in the same order as tokens are sorted by cardinality.
    std::vector<size_t> blocks_ids_to_read;
    std::unordered_map<size_t, std::vector<std::string_view>> block_id_to_tokens;

    for (const auto & token : tokens_to_read)
    {
        size_t idx = sparse_index.upperBound(token);
        if (idx == 0)
        {
            /// The first token in the sparse index is the dictionary minimum.
            record_missing_token(token);
            continue;
        }
        --idx;

        auto [it, inserted] = block_id_to_tokens.try_emplace(idx);
        if (inserted)
            blocks_ids_to_read.emplace_back(idx);

        it->second.emplace_back(token);
    }

    auto & window = getDictionaryWindow(state, state.reader_settings.read_settings.priority);

    /// The offsets of the blocks after the `i`-th one that still have a needed token, as many as the window prefetches.
    auto next_blocks = [&](size_t i)
    {
        std::vector<UInt64> offsets;
        for (size_t j = i + 1; j < blocks_ids_to_read.size() && offsets.size() + 1 < window.size(); ++j)
        {
            if (std::ranges::any_of(block_id_to_tokens[blocks_ids_to_read[j]], [&](std::string_view token) { return analyzer->isTokenNeeded(token); }))
                offsets.push_back(sparse_index.getOffsetInFile(blocks_ids_to_read[j]));
        }
        return offsets;
    };

    for (size_t i = 0; i < blocks_ids_to_read.size(); ++i)
    {
        const size_t block_idx = blocks_ids_to_read[i];
        auto & needed_tokens = block_id_to_tokens[block_idx];

        std::erase_if(needed_tokens, [&](const auto & token)
        {
            return !analyzer->isTokenNeeded(token);
        });

        if (needed_tokens.empty())
            continue;

        /// Seek to the dictionary block and deserialize tokens.
        UInt64 offset_in_file = sparse_index.getOffsetInFile(block_idx);
        auto & dictionary_stream = window.get(offset_in_file, next_blocks(i));
        auto * data_buffer = dictionary_stream.getDataBuffer();

        ProfileEvents::increment(ProfileEvents::TextIndexReadDictionaryBlocks);
        ProfileEvents::increment(ProfileEvents::TextIndexDictionaryBytesRead, getDictionaryBlockBytes(sparse_index, block_idx, dictionary_stream.getFileSize()));
        auto tokens_column = TextIndexSerialization::deserializeTokens(*data_buffer).first;
        const auto & block_tokens = assert_cast<const ColumnString &>(*tokens_column);
        auto [matched_indices, missing_tokens] = matchTokens(block_tokens, std::move(needed_tokens));

        for (const auto & token : missing_tokens)
            record_missing_token(token);

        if (analyzer->alwaysFalse())
        {
            cardinalities_cache->update(analyzer->getAllTokenInfos(), analyzer->getMissingTokens(), state.part_info.getRowCount());
            return;
        }

        /// Deserialize only the token infos for matched tokens.
        auto infos = TextIndexSerialization::deserializeTokenInfos(*data_buffer, block_tokens.size(), matched_indices);

        std::vector<std::pair<std::string_view, TokenPostingsInfoPtr>> found_tokens;
        found_tokens.reserve(matched_indices.size());

        for (size_t k = 0; k < matched_indices.size(); ++k)
        {
            /// Checked before caching, so the token infos from the cache need no check.
            checkTokenRowsInPart(*infos[k], state.part_info.getRowCount());

            std::string_view token = block_tokens.getDataAt(matched_indices[k]);
            auto token_hash = TextIndexTokensCache::hash(index_id_for_caches, token);
            tokens_cache->set(token_hash, infos[k]);
            analyzer->addTokenInfo(token, infos[k]);
            found_tokens.emplace_back(token, infos[k]);
        }

        if (analyzer->alwaysFalse())
        {
            cardinalities_cache->update(analyzer->getAllTokenInfos(), analyzer->getMissingTokens(), state.part_info.getRowCount());
            return;
        }

        prefetchPostings(std::move(found_tokens), state, /*share=*/ 1);
    }

    cardinalities_cache->update(analyzer->getAllTokenInfos(), analyzer->getMissingTokens(), state.part_info.getRowCount());
}

void MergeTreeIndexGranuleText::analyzeDictionaryForPatterns(
    const DictionarySparseIndex & sparse_index,
    MergeTreeIndexDeserializationState & state)
{
    const auto & condition_text = typeid_cast<const MergeTreeIndexConditionText &>(*state.condition);
    if (!condition_text.hasSearchPatterns())
        return;

    if (sparse_index.empty())
        return;

    const size_t max_postings_to_read = condition_text.getContext()->getSettingsRef()[Setting::text_index_like_max_postings_to_read];
    const bool use_pattern_bypass_cache
        = condition_text.getContext()->getSettingsRef()[Setting::use_text_index_pattern_bypass_cache];
    auto tokens_cache = condition_text.tokensCache();
    auto cache_key = TextIndexTokensCache::hashPatternBypass(
        index_id_for_caches, condition_text.getSearchPatternsHash(), max_postings_to_read);

    if (use_pattern_bypass_cache && TextIndexTokensCache::isPatternBypass(tokens_cache->get(cache_key)))
    {
        analyzer->bypassPatternQueries();
        ProfileEvents::increment(ProfileEvents::TextIndexPatternBypassCacheHits);
        return;
    }

    const auto block_ranges = blocksMatchingTokenKeyRanges(sparse_index, analyzer->getPatternTokenKeyRanges());
    const bool filter_tokens_by_literals = analyzer->canFilterTokensByLiterals();
    const bool intersect_dictionary = analyzer->canIntersectDictionary();

    /// The scan reads every dictionary block in `block_ranges` however few rows are still readable.
    /// When the readable rows of the indexed columns are cheaper to filter than the tokens of those blocks
    /// to match, the scan cannot pay off: skip it and let the filter evaluate the patterns on the readable rows.
    /// The automaton walk may skip blocks inside the ranges, so its cost is not estimated here.
    /// Not cached in the pattern bypass cache: the decision depends on the readable ranges of the query.
    /// The scan also stops, with the same result, as soon as the decoded tokens exceed this budget.
    PatternScanBudget scan_budget;
    if (!intersect_dictionary)
        scan_budget = getPatternScanBudget(sparse_index, block_ranges, state, analyzer->getNumPatternQueries());

    if (scan_budget.skip)
    {
        analyzer->bypassPatternQueries();
        ProfileEvents::increment(ProfileEvents::TextIndexPatternScanSkippedByCost);
        return;
    }

    size_t decoded_bytes = 0;

    using AutomatonResult = TextIndexDictionaryDFA::Cursor::Result;
    String seek_token;
    String next_token;
    bool dictionary_exhausted = false;

    size_t postings_to_read = 0;
    std::vector<size_t> matched_indices;
    PaddedPODArray<UInt8> candidate_marks;
    for (const auto & [range_begin, range_end] : block_ranges)
    {
        for (size_t block_idx = range_begin; block_idx < range_end; ++block_idx)
        {
            if (intersect_dictionary)
            {
                /// The first key bounds the whole block. A rejected prefix can skip
                /// compressed blocks without reading either tokens or posting metadata.
                auto first_token = sparse_index.getToken(block_idx);
                auto probe = std::max(first_token, std::string_view(seek_token));
                auto result = analyzer->nextPatternToken(probe, next_token);
                if (result == AutomatonResult::Exhausted)
                    return;
                if (result == AutomatonResult::Seek)
                    seek_token = next_token;
                else
                    seek_token = probe;
                size_t next_block = sparse_index.upperBound(seek_token);
                block_idx = std::max(block_idx, next_block ? next_block - 1 : 0);
                if (block_idx >= range_end)
                    break;
            }

            /// TODO(ahmadov): Include the byte size of token infos into dictionary block to avoid multi-seek.
            UInt64 offset_in_file = sparse_index.getOffsetInFile(block_idx);
            auto & window = getDictionaryWindow(state, state.reader_settings.read_settings.priority);
            auto & dictionary_stream = window.get(offset_in_file, /*upcoming=*/ {});
            auto * data_buffer = dictionary_stream.getDataBuffer();

            ProfileEvents::increment(ProfileEvents::TextIndexReadDictionaryBlocks);
            ProfileEvents::increment(ProfileEvents::TextIndexDictionaryBytesRead, getDictionaryBlockBytes(sparse_index, block_idx, dictionary_stream.getFileSize()));
            auto tokens_column = TextIndexSerialization::deserializeTokens(*data_buffer, scan_budget.max_decoded_bytes - decoded_bytes).first;
            if (!tokens_column)
            {
                /// The decoded tokens exceed the budget: matching them costs more than filtering the readable rows.
                /// Not all dictionary blocks were scanned, so the set of matched pattern tokens is incomplete.
                analyzer->bypassPatternQueries();
                ProfileEvents::increment(ProfileEvents::TextIndexPatternScanSkippedByCost);
                return;
            }

            const auto & block_tokens = assert_cast<const ColumnString &>(*tokens_column);
            size_t num_tokens = block_tokens.size();
            decoded_bytes += block_tokens.getChars().size();

            matched_indices.clear();

            if (intersect_dictionary)
            {
                auto lower_bound = [&](size_t begin, std::string_view key)
                {
                    size_t end = num_tokens;
                    while (begin < end)
                    {
                        size_t middle = begin + (end - begin) / 2;
                        if (std::string_view(block_tokens.getDataAt(middle)) < key)
                            begin = middle + 1;
                        else
                            end = middle;
                    }
                    return begin;
                };
                size_t token_idx = lower_bound(0, seek_token);
                while (token_idx < num_tokens)
                {
                    auto token = block_tokens.getDataAt(token_idx);
                    auto result = analyzer->nextPatternToken(token, next_token);
                    if (result == AutomatonResult::Exhausted)
                    {
                        dictionary_exhausted = true;
                        break;
                    }
                    if (result == AutomatonResult::Seek)
                    {
                        seek_token = next_token;
                        token_idx = lower_bound(token_idx + 1, seek_token);
                    }
                    else
                    {
                        /// Keep the existing matcher authoritative, including its
                        /// literal filters, and attach a token to every matching query.
                        if (analyzer->addTokenToPatterns(token))
                            matched_indices.push_back(token_idx);
                        ++token_idx;
                    }
                }
            }
            else if (filter_tokens_by_literals)
            {
                analyzer->matchTokensByLiterals(block_tokens, candidate_marks, matched_indices);
            }
            else
            {
                for (size_t token_idx = 0; token_idx < num_tokens; ++token_idx)
                {
                    const auto & token = block_tokens.getDataAt(token_idx);
                    if (analyzer->addTokenToPatterns(token))
                        matched_indices.emplace_back(token_idx);
                }
            }

            if (matched_indices.empty())
            {
                if (dictionary_exhausted)
                    return;
                continue;
            }

            /// Deserialize only the token infos for matched tokens.
            auto infos = TextIndexSerialization::deserializeTokenInfos(*data_buffer, num_tokens, matched_indices);

            for (size_t i = 0; i < matched_indices.size(); ++i)
            {
                checkTokenRowsInPart(*infos[i], state.part_info.getRowCount());

                String token(block_tokens.getDataAt(matched_indices[i]));
                postings_to_read += !(infos[i]->header & PostingsSerialization::Flags::EmbeddedPostings);
                analyzer->addTokenInfo(token, infos[i]);
            }

            if (postings_to_read > max_postings_to_read)
            {
                /// Too many large-posting tokens matched.
                /// Not all dictionary blocks were scanned, so the set of matched pattern tokens is incomplete.
                analyzer->bypassPatternQueries();
                if (use_pattern_bypass_cache)
                    tokens_cache->setPatternBypass(cache_key);
                ProfileEvents::increment(ProfileEvents::TextIndexDiscardPatternScan);
                return;
            }
            if (dictionary_exhausted)
                return;
        }
    }
}

std::vector<String> MergeTreeIndexGranuleText::fillTokensFromCache(MergeTreeIndexDeserializationState & state)
{
    const auto & condition_text = typeid_cast<const MergeTreeIndexConditionText &>(*state.condition);
    const auto & all_search_tokens = condition_text.getAllSearchTokens();
    auto tokens_cache = condition_text.tokensCache();
    const bool use_negative_tokens_cache
        = condition_text.getContext()->getSettingsRef()[Setting::use_text_index_negative_tokens_cache];

    std::vector<TextIndexTokensCache::Key> keys;
    keys.reserve(all_search_tokens.size());

    for (const auto & token : all_search_tokens)
        keys.emplace_back(TextIndexTokensCache::hash(index_id_for_caches, token));

    auto cached_infos = tokens_cache->getMany(keys);
    std::vector<String> tokens_to_read;

    for (size_t i = 0; i < all_search_tokens.size(); ++i)
    {
        if (cached_infos[i])
        {
            if (TextIndexTokensCache::isPatternBypass(cached_infos[i]))
            {
                /// A different cache-entry kind cannot satisfy a token lookup.
            }
            else if (TextIndexTokensCache::isNotFound(cached_infos[i]))
            {
                if (use_negative_tokens_cache)
                {
                    analyzer->addMissingToken(all_search_tokens[i]);
                    ProfileEvents::increment(ProfileEvents::TextIndexTokensCacheNegativeHits);
                    continue;
                }
            }
            else
            {
                analyzer->addTokenInfo(all_search_tokens[i], cached_infos[i]);
                ProfileEvents::increment(ProfileEvents::TextIndexTokensCacheHits);
                continue;
            }
        }

        tokens_to_read.emplace_back(all_search_tokens[i]);
        ProfileEvents::increment(ProfileEvents::TextIndexTokensCacheMisses);
    }

    return tokens_to_read;
}

PostingListPtr MergeTreeIndexGranuleText::readPostingsBlock(
    const std::function<MergeTreeIndexReaderStream &()> & get_stream,
    MergeTreeIndexDeserializationState & state,
    const TokenPostingsInfo & token_info,
    size_t block_idx,
    PostingsSerialization & postings_serialization,
    const String & index_id_for_caches)
{
    const auto & condition_text = assert_cast<const MergeTreeIndexConditionText &>(*state.condition);

    const auto load_postings = [&]
    {
        ProfileEvents::increment(ProfileEvents::TextIndexReadPostings);
        auto & stream = get_stream();
        stream.seekToMark({token_info.offsets[block_idx], 0});
        auto postings = postings_serialization.deserializeToBitmap(*stream.getDataBuffer(), token_info, block_idx);
        return std::make_shared<TextIndexPostingsCacheCell>(std::move(postings));
    };

    auto hash = TextIndexPostingsCache::hash(index_id_for_caches, token_info.offsets[block_idx], static_cast<UInt8>(TextIndexPostingsCacheKind::Roaring));
    auto cell = condition_text.postingsCache()->getOrSet(hash, load_postings);
    auto postings = std::get<PostingListPtr>(cell->value);

    /// `deserializeToBitmap` checked the segment against the range of the token that built it, maybe another one.
    token_info.checkSegmentRowRange(block_idx, postings->cardinality(), postings->minimum(), postings->maximum());
    return postings;
}

void MergeTreeIndexGranuleText::analyzePostings(PostingsSerialization & postings_serialization, MergeTreeIndexDeserializationState & state)
{
    if (analyzer->alwaysFalse())
        return;

    const auto & token_infos = analyzer->getAllTokenInfos();

    std::vector<std::pair<std::string_view, TokenPostingsInfoPtr>> tokens_to_read;
    tokens_to_read.reserve(token_infos.size());

    for (const auto & [token, token_info] : token_infos)
    {
        if (needsPostingsRead(token, *token_info))
        {
            tokens_to_read.emplace_back(token, token_info);
            postings_buffer_size = std::max(postings_buffer_size, estimatePostingListBufferSize(*token_info));
        }
    }

    if (tokens_to_read.empty())
        return;

    /// Sort tokens by cardinality to read the most rare ones first.
    std::ranges::sort(tokens_to_read, [](const auto & lhs, const auto & rhs)
    {
        return lhs.second->cardinality < rhs.second->cardinality;
    });

    auto & window = getPostingsWindow(state, state.reader_settings.read_settings.priority);
    const auto & condition_text = assert_cast<const MergeTreeIndexConditionText &>(*state.condition);

    /// The positions in `tokens_to_read` of the lists that are not in the postings cache: only they are prefetched.
    std::vector<size_t> uncached_tokens;
    if (window.canPrefetch())
    {
        auto postings_cache = condition_text.postingsCache();
        for (size_t i = 0; i < tokens_to_read.size(); ++i)
        {
            if (!isPostingListCached(*postings_cache, index_id_for_caches, *tokens_to_read[i].second))
                uncached_tokens.push_back(i);
        }
    }

    /// The offsets of the lists to read after the `i`-th token, as many as the window prefetches.
    auto next_postings = [&](size_t i)
    {
        std::vector<UInt64> offsets;
        for (auto it = std::ranges::upper_bound(uncached_tokens, i); it != uncached_tokens.end() && offsets.size() + 1 < window.size(); ++it)
        {
            if (analyzer->isTokenNeeded(tokens_to_read[*it].first))
                offsets.push_back(tokens_to_read[*it].second->offsets.front());
        }
        return offsets;
    };

    for (size_t i = 0; i < tokens_to_read.size(); ++i)
    {
        const auto & [token, token_info] = tokens_to_read[i];

        /// Check one more time, because query with this token may have been
        /// discarded by the analyzer after reading postings for previous tokens.
        if (analyzer->isTokenNeeded(token))
        {
            auto get_stream = [&]() -> MergeTreeIndexReaderStream & { return window.get(token_info->offsets.front(), next_postings(i)); };
            auto postings = readPostingsForAnalysis(token, *token_info, get_stream, state, postings_serialization);
            analyzer->addPostings(token, *postings);
        }

        if (analyzer->alwaysFalse())
            break;
    }
}

PostingListPtr MergeTreeIndexGranuleText::readPostingsForAnalysis(
    std::string_view token,
    const TokenPostingsInfo & token_info,
    const std::function<MergeTreeIndexReaderStream &()> & get_stream,
    MergeTreeIndexDeserializationState & state,
    PostingsSerialization & postings_serialization)
{
    chassert(token_info.offsets.size() == 1);

    std::optional<PostingsBlockFilter> block_filter;
    if (PostingsSerialization::hasBlockIndex(token_info))
        block_filter = analyzer->getPostingsBlockFilter(token, token_info);

    if (!block_filter)
        return readPostingsBlock(get_stream, state, token_info, 0, postings_serialization, index_id_for_caches);

    const auto & condition_text = assert_cast<const MergeTreeIndexConditionText &>(*state.condition);
    const auto postings_cache = condition_text.postingsCache();
    const UInt64 segment_offset = token_info.offsets[0];
    const auto bitmap_key = TextIndexPostingsCache::hash(index_id_for_caches, segment_offset, static_cast<UInt8>(TextIndexPostingsCacheKind::Roaring));

    /// The whole posting list from the cache is cheaper than decoding the selected blocks.
    /// The cached postings may have been built by another token, so they are checked against the range of this one.
    if (auto cell = postings_cache->get(bitmap_key))
    {
        auto postings = std::get<PostingListPtr>(cell->value);
        token_info.checkSegmentRowRange(0, postings->cardinality(), postings->minimum(), postings->maximum());
        return postings;
    }

    /// The compressed segment does not depend on the query, so it is cached under the same key as in `PostingListCursor::prepareSegment`.
    /// If it is cached, the token is read again, so the whole list is decoded once and cached for the next reads.
    const auto segment_key = TextIndexPostingsCache::hash(index_id_for_caches, segment_offset, static_cast<UInt8>(TextIndexPostingsCacheKind::Segment));
    if (auto segment_cell = postings_cache->get(segment_key))
    {
        /// The weights are not a part of the cached segment, so the codec decodes only the row ids.
        auto postings = std::make_shared<PostingList>();
        SegmentedPostingListCodec codec(TextIndexScoringKind::None);
        codec.decodeAllBlocks(*std::get<PostingListSegmentPtr>(segment_cell->value), *postings);
        token_info.checkSegmentRowRange(0, postings->cardinality(), postings->minimum(), postings->maximum());
        postings_cache->set(bitmap_key, std::make_shared<TextIndexPostingsCacheCell>(postings));
        return postings;
    }

    ProfileEvents::increment(ProfileEvents::TextIndexReadPostings);
    auto & stream = get_stream();
    stream.seekToMark({segment_offset, 0});
    const auto postings_scoring = PostingsSerialization::getScoring(token_info.header, scoring);
    auto segment = std::make_shared<const PostingListSegment>(readPostingListSegment(*stream.getDataBuffer(), token_info, 0, postings_scoring));
    token_info.checkSegmentRowRange(0, segment->doc_count, segment->first_row_id, segment->block_last_row_ids.back());
    postings_cache->set(segment_key, std::make_shared<TextIndexPostingsCacheCell>(segment));

    auto postings = std::make_shared<PostingList>();
    SegmentedPostingListCodec::decodeSelectedBlocks(*segment, *block_filter, *postings);

    ProfileEvents::increment(ProfileEvents::TextIndexAnalysisPackedBlocksDecoded, block_filter->getNumSelectedBlocks());
    ProfileEvents::increment(ProfileEvents::TextIndexAnalysisPackedBlocksSkipped, block_filter->getNumSkippedBlocks());

    /// The whole posting list is the same as `readPostingsBlock` caches.
    if (block_filter->isWholeListSelected())
        postings_cache->set(bitmap_key, std::make_shared<TextIndexPostingsCacheCell>(postings));

    return postings;
}

bool MergeTreeIndexGranuleText::needsPostingsRead(std::string_view token, const TokenPostingsInfo & token_info) const
{
    return token_info.offsets.size() == 1 && analyzer->isTokenNeeded(token) && !analyzer->hasReadPostings(token);
}

void MergeTreeIndexGranuleText::prefetchPostings(
    std::vector<std::pair<std::string_view, TokenPostingsInfoPtr>> tokens, const MergeTreeIndexDeserializationState & state, size_t share)
{
    if (!state.text_index_read_postings || analyzer->alwaysFalse())
        return;

    auto & window = getPostingsWindow(state, state.reader_settings.read_settings.priority);
    if (!window.hasFreeStream())
        return;

    std::erase_if(tokens, [&](const auto & token) { return !needsPostingsRead(token.first, *token.second); });
    std::ranges::sort(tokens, {}, [](const auto & token) { return token.second->cardinality; });

    /// A prefetch looks the cache up without loading anything into it and without counting hits or misses.
    const auto & condition_text = assert_cast<const MergeTreeIndexConditionText &>(*state.condition);
    auto postings_cache = condition_text.postingsCache();
    std::vector<UInt64> offsets;

    for (const auto & [token, token_info] : tokens)
    {
        if (offsets.size() == window.size())
            break;

        if (isPostingListCached(*postings_cache, index_id_for_caches, *token_info))
            continue;

        postings_buffer_size = std::max(postings_buffer_size, estimatePostingListBufferSize(*token_info));
        offsets.push_back(token_info->offsets.front());
    }

    window.prefetch(offsets, share);
}

namespace
{

IndexPrefetchBudget * getPrefetchBudget(const MergeTreeIndexDeserializationState & state)
{
    return canPrefetchIndex(state.prefetch_budget, state.reader_settings, *state.part_info.getDataPartStorage()) ? state.prefetch_budget : nullptr;
}

}

IndexStreamsWindow & MergeTreeIndexGranuleText::getDictionaryWindow(const MergeTreeIndexDeserializationState & state, Priority priority)
{
    if (!dictionary_window)
    {
        /// The streams do not outlive the analysis, and with it the index reader that owns the part info and the settings.
        auto make_stream = [&part_info = state.part_info, &index = state.index, &reader_settings = state.reader_settings]
        {
            constexpr size_t dictionary_buffer_size = 16 * 1024;

            /// use_page_cache_lookahead: blocks are read by token and by pattern range, not in file order.
            return makeTextIndexInputStream(
                part_info,
                index.getFileName(),
                getSubstream(index, MergeTreeIndexSubstream::Type::TextIndexDictionary),
                reader_settings,
                dictionary_buffer_size,
                /*use_page_cache_lookahead=*/ false);
        };

        dictionary_window = std::make_unique<IndexStreamsWindow>(
            std::move(make_stream),
            state.reader_settings.text_index_max_parallel_token_reads,
            getPrefetchBudget(state),
            ProfileEvents::TextIndexDictionaryPrefetches,
            priority,
            getIndexMinBytesForSeek(state.reader_settings, *state.part_info.getDataPartStorage()),
            /*first_stream=*/ nullptr);
    }

    return *dictionary_window;
}

IndexStreamsWindow & MergeTreeIndexGranuleText::getPostingsWindow(const MergeTreeIndexDeserializationState & state, Priority priority)
{
    if (!postings_window)
    {
        auto make_stream = [this, &part_info = state.part_info, &index = state.index, &reader_settings = state.reader_settings]
        {
            /// use_page_cache_lookahead: tokens are read rarest-first, not in file order.
            return makeTextIndexInputStream(
                part_info,
                index.getFileName(),
                getSubstream(index, MergeTreeIndexSubstream::Type::TextIndexPostings),
                reader_settings,
                postings_buffer_size,
                /*use_page_cache_lookahead=*/ false);
        };

        postings_window = std::make_unique<IndexStreamsWindow>(
            std::move(make_stream),
            state.reader_settings.text_index_max_parallel_token_reads,
            getPrefetchBudget(state),
            ProfileEvents::TextIndexPostingsPrefetches,
            priority,
            getIndexMinBytesForSeek(state.reader_settings, *state.part_info.getDataPartStorage()),
            /*first_stream=*/ nullptr);
    }

    return *postings_window;
}

std::vector<IndexPrefetchSlot> MergeTreeIndexGranuleText::prefetchWithMultipleStreams(
    MergeTreeIndexInputStreams & streams, const MergeTreeIndexDeserializationState & state, Priority priority)
{
    std::vector<IndexPrefetchSlot> slots;
    auto * budget = getPrefetchBudget(state);
    if (!budget)
        return slots;

    const auto & condition_text = typeid_cast<const MergeTreeIndexConditionText &>(*state.condition);
    if (index_id_for_caches.empty())
        index_id_for_caches = makeIndexIdForCaches(state.part_info, state.index);

    /// The look-ahead runs in the prefetch thread pool, so it waits for the header itself: the dictionary blocks after it
    /// are the next request of the analysis. The header goes to the header cache of the condition, where the analysis finds it.
    auto header = condition_text.headerCache()->get(TextIndexHeaderCache::hash(index_id_for_caches));
    if (!header)
    {
        /// The read holds a slot like a prefetch, which also bounds the threads of the pool it blocks.
        auto slot = budget->tryAcquire(INDEX_LOOK_AHEAD_PREFETCH_SHARE);
        if (!slot)
            return slots;

        header = loadHeader(*streams.at(MergeTreeIndexSubstream::Type::Regular), condition_text, index_id_for_caches);
        ProfileEvents::increment(ProfileEvents::SkipIndexPrefetches);
    }

    /// Replaced by the analyzer of `deserializeBinaryWithMultipleStreams`, it tells which tokens the analysis will read.
    analyzer = std::make_unique<TextIndexAnalyzer>(condition_text);

    const auto & all_search_tokens = condition_text.getAllSearchTokens();
    const bool use_negative_tokens_cache = condition_text.getContext()->getSettingsRef()[Setting::use_text_index_negative_tokens_cache];

    std::vector<TextIndexTokensCache::Key> keys;
    keys.reserve(all_search_tokens.size());
    for (const auto & token : all_search_tokens)
        keys.emplace_back(TextIndexTokensCache::hash(index_id_for_caches, token));

    /// The lookup only reads the cache: it loads nothing and counts no hits or misses.
    auto cached_infos = condition_text.tokensCache()->getMany(keys);
    std::vector<std::pair<std::string_view, TokenPostingsInfoPtr>> cached_tokens;
    std::vector<String> tokens_to_read;

    for (size_t i = 0; i < all_search_tokens.size(); ++i)
    {
        const auto & info = cached_infos[i];
        if (info && !TextIndexTokensCache::isPatternBypass(info) && !TextIndexTokensCache::isNotFound(info))
        {
            analyzer->addTokenInfo(all_search_tokens[i], info);
            cached_tokens.emplace_back(all_search_tokens[i], info);
        }
        else if (info && TextIndexTokensCache::isNotFound(info) && use_negative_tokens_cache)
        {
            analyzer->addMissingToken(all_search_tokens[i]);
        }
        else
        {
            tokens_to_read.push_back(all_search_tokens[i]);
        }
    }

    const auto & sparse_index = header->sparse_index;
    if (analyzer->alwaysFalse() || sparse_index.empty())
        return slots;

    if (state.text_index_read_postings)
    {
        getPostingsWindow(state, priority);
        prefetchPostings(std::move(cached_tokens), state, INDEX_LOOK_AHEAD_PREFETCH_SHARE);
    }

    if (tokens_to_read.empty())
        return slots;

    /// The blocks in the order of the analysis: tokens by cardinality, the tokens before the first block are missing.
    condition_text.cardinalitiesCache()->sortTokens(tokens_to_read);
    std::vector<size_t> block_ids;
    for (const auto & token : tokens_to_read)
    {
        size_t idx = sparse_index.upperBound(token);
        if (idx == 0)
            analyzer->addMissingToken(token);
        else if (std::ranges::find(block_ids, idx - 1) == block_ids.end())
            block_ids.push_back(idx - 1);
    }

    if (analyzer->alwaysFalse())
        return slots;

    auto & window = getDictionaryWindow(state, priority);
    std::vector<UInt64> offsets;
    for (size_t i = 0; i < block_ids.size() && offsets.size() < window.size(); ++i)
        offsets.push_back(sparse_index.getOffsetInFile(block_ids[i]));

    window.prefetch(offsets, INDEX_LOOK_AHEAD_PREFETCH_SHARE);
    return slots;
}

size_t MergeTreeIndexGranuleText::memoryUsageBytes() const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method memoryUsageBytes is not implemented for MergeTreeIndexGranuleText");
}

MergeTreeIndexGranuleTextWritable::MergeTreeIndexGranuleTextWritable(
    MergeTreeIndexTextParams params_,
    IPostingListCodec::Type posting_list_codec_type_,
    TokenToPostingsBuilderMap && tokens_map_,
    std::unique_ptr<Arena> && arena_,
    SortedTokens && sorted_tokens_,
    PaddedPODArray<UInt8> && doc_lengths_,
    UInt64 num_docs_,
    UInt64 sum_doc_length_)
    : params(std::move(params_))
    , posting_list_codec_type(posting_list_codec_type_)
    , tokens_map(std::move(tokens_map_))
    , arena(std::move(arena_))
    , sorted_tokens(std::move(sorted_tokens_))
    , logger(getLogger("TextIndexGranuleWriter"))
    , doc_lengths(std::move(doc_lengths_))
    , num_docs(num_docs_)
    , sum_doc_length(sum_doc_length_)
{
}

namespace
{

size_t computeCommonPrefixLength(const std::string_view lhs, const std::string_view rhs)
{
    size_t common_prefix_length = 0;
    size_t max_length = std::min(lhs.size(), rhs.size());

    while (common_prefix_length < max_length && lhs[common_prefix_length] == rhs[common_prefix_length])
        ++common_prefix_length;

    return common_prefix_length;
}

template <typename TokenGetter>
void serializeTokensRaw(
    const TokenGetter & token_getter,
    WriteBuffer & ostr,
    size_t block_begin,
    size_t block_end)
{
    /// Write tokens the same as in SerializationString::serializeBinaryBulk
    /// to be able to read them later with SerializationString::deserializeBinaryBulk.

    for (size_t i = block_begin; i < block_end; ++i)
    {
        auto current_token = token_getter(i);
        TextIndexSerialization::checkTokenSize(current_token.size());
        writeVarUInt(current_token.size(), ostr);
        ostr.write(current_token.data(), current_token.size());
    }
}

/*
 * The front coding implementation is based on the idea from following papers.
 * 1. https://doi.org/10.1109/Innovate-Data.2017.9
 * 2. https://doi.org/10.1145/3448016.345279
 */
template <typename TokenGetter>
void serializeTokensFrontCoding(
    const TokenGetter & token_getter,
    WriteBuffer & ostr,
    size_t block_begin,
    size_t block_end)
{
    const auto & first_token = token_getter(block_begin);
    TextIndexSerialization::checkTokenSize(first_token.size());
    writeVarUInt(first_token.size(), ostr);
    ostr.write(first_token.data(), first_token.size());

    std::string_view previous_token = first_token;
    for (size_t i = block_begin + 1; i < block_end; ++i)
    {
        auto current_token = token_getter(i);
        TextIndexSerialization::checkTokenSize(current_token.size());
        auto lcp = computeCommonPrefixLength(previous_token, current_token);
        writeVarUInt(lcp, ostr);
        writeVarUInt(current_token.size() - lcp, ostr);
        ostr.write(current_token.data() + lcp, current_token.size() - lcp);
        previous_token = current_token;
    }
}

template <typename TokenGetter>
void serializeTokensImpl(
    const TokenGetter & token_getter,
    WriteBuffer & ostr,
    TextIndexSerialization::TokensFormat format,
    size_t block_begin,
    size_t block_end)
{
    size_t num_tokens_in_block = block_end - block_begin;
    writeVarUInt(static_cast<UInt64>(format), ostr);
    writeVarUInt(num_tokens_in_block, ostr);

    switch (format)
    {
        case TextIndexSerialization::TokensFormat::RawStrings:
            serializeTokensRaw(token_getter, ostr, block_begin, block_end);
            break;
        case TextIndexSerialization::TokensFormat::FrontCodedStrings:
            serializeTokensFrontCoding(token_getter, ostr, block_begin, block_end);
            break;
    }
}

}

void TextIndexSerialization::serializePostingsAndTokenInfo(
    PostingListBuilder && postings,
    const PostingListBuildContext & context,
    MergeTreeIndexWriterStream & dictionary_stream,
    MergeTreeIndexWriterStream & postings_stream,
    MergeTreeIndexWriterStream * positions_stream)
{
    using enum PostingsSerialization::Flags;

    TokenPostingsInfo info;
    std::span<const UInt32> raw_values;
    std::span<const UInt32> raw_weights;

    if (postings.isInline())
    {
        const auto & inline_state = postings.getInline();
        info.cardinality = inline_state.size;
        raw_values = {inline_state.values.data(), inline_state.size};
    }
    else
    {
        auto & large = postings.getLarge();

        /// If the encoder already holds full segments, flush everything left into it.
        /// Otherwise flush only when the buffered values exceed the raw-postings threshold.
        if (large.encoder || large.values.size() > MAX_CARDINALITY_FOR_RAW_POSTINGS)
        {
            large.flush(context);
        }

        if (large.values.empty())
        {
            chassert(large.encoder);
            info.cardinality = static_cast<UInt32>(large.encoder->cardinality());
        }
        else
        {
            chassert(!large.encoder);
            info.cardinality = static_cast<UInt32>(large.values.size());
            raw_values = {large.values.data(), info.cardinality};

            if (large.weights)
                raw_weights = large.weights->getWeights();
        }
    }

    if (!raw_weights.empty())
    {
        chassert(raw_weights.size() == raw_values.size());
        info.header |= HasWeights;
    }

    if (positions_stream)
    {
        auto * positions = postings.getPositions();
        chassert(positions);

        TextIndexSerialization::serializePositions(info, positions_stream->plain_hashing, [&](WriteBuffer & out) { positions->finalize(out); });
    }

    /// Tiny posting lists are embedded into the dictionary block
    if (info.cardinality <= MAX_CARDINALITY_FOR_EMBEDDED_POSTINGS)
    {
        chassert(raw_values.size() == info.cardinality);
        info.header |= RawPostings;
        info.header |= EmbeddedPostings;

        TextIndexSerialization::serializeTokenInfo(dictionary_stream.compressed_hashing, info);
        TextIndexSerialization::serializeRawPostings(raw_values, raw_weights, dictionary_stream.compressed_hashing);
        return;
    }

    /// Small posting lists are serialized as raw VarUInts.
    if (info.cardinality <= MAX_CARDINALITY_FOR_RAW_POSTINGS)
    {
        chassert(raw_values.size() == info.cardinality);
        info.header |= RawPostings;
        info.header |= SingleBlock;

        info.offsets.emplace_back(postings_stream.plain_hashing.count());
        info.ranges.emplace_back(raw_values.front(), raw_values.back());

        TextIndexSerialization::serializeRawPostings(raw_values, raw_weights, postings_stream.plain_hashing);
        TextIndexSerialization::serializeTokenInfo(dictionary_stream.compressed_hashing, info);
        return;
    }

    /// The flush above put everything into the encoder (the cardinality is above the raw threshold).
    chassert(postings.isLarge());
    auto & large = postings.getLarge();
    chassert(large.values.empty() && large.encoder);
    large.encoder->finalize(postings_stream.plain_hashing, info);
    TextIndexSerialization::serializeTokenInfo(dictionary_stream.compressed_hashing, info);
}

void TextIndexSerialization::serializeRawPostings(std::span<const UInt32> row_ids, std::span<const UInt32> weights, WriteBuffer & ostr)
{
    for (UInt32 row_id : row_ids)
        writeVarUInt(row_id, ostr);

    /// One exact VarUInt-encoded `(weight - 1)` per row id, parallel to `row_ids`, when scoring.
    for (UInt32 weight : weights)
    {
        chassert(weight != 0);
        writeVarUInt(weight - 1, ostr);
    }
}

void TextIndexSerialization::serializePositions(TokenPostingsInfo & info, WriteBuffer & positions_out, const std::function<void(WriteBuffer &)> & finalize)
{
    using enum PostingsSerialization::Flags;
    info.header |= HasPositions;

    if (info.cardinality <= MAX_CARDINALITY_FOR_EMBEDDED_POSTINGS)
    {
        PODArrayWithStackMemory<char, 64> blob;
        {
            WriteBufferFromVector<PODArrayWithStackMemory<char, 64>> out(blob);
            finalize(out);
            out.finalize();
        }
        info.position_bytes = blob.size();

        if (blob.size() <= info.embedded_positions.size())
        {
            info.header |= EmbeddedPositions;
            std::memcpy(info.embedded_positions.data(), blob.data(), blob.size());
            return;
        }

        info.position_offset = positions_out.count();
        positions_out.write(blob.data(), blob.size());
        return;
    }

    info.position_offset = positions_out.count();
    finalize(positions_out);
    info.position_bytes = positions_out.count() - info.position_offset;
}

void TextIndexSerialization::checkTokenSize(size_t token_size)
{
    if (token_size > SerializationString::MAX_STRING_SIZE)
        throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Too large string size: {}. The maximum is: {}.", token_size, SerializationString::MAX_STRING_SIZE);
}

void TextIndexSerialization::serializeTokens(const ColumnString & tokens, WriteBuffer & ostr, TokensFormat format)
{
    serializeTokensImpl(
        [&](size_t i) { return tokens.getDataAt(i); },
        ostr,
        format,
        /*block_begin=*/ 0,
        /*block_end=*/ tokens.size());
}

void TextIndexSerialization::serializeTokenInfo(WriteBuffer & ostr, const TokenPostingsInfo & token_info)
{
    using enum PostingsSerialization::Flags;
    chassert(token_info.offsets.size() == token_info.ranges.size());

    writeVarUInt(token_info.header, ostr);
    writeVarUInt(token_info.cardinality, ostr);

    /// Position metadata is right after (header, cardinality), before posting data.
    if (token_info.header & EmbeddedPositions)
    {
        chassert(token_info.position_bytes <= token_info.embedded_positions.size());
        writeVarUInt(token_info.position_bytes, ostr);
        ostr.write(token_info.embedded_positions.data(), token_info.position_bytes);
    }
    else if (token_info.header & HasPositions)
    {
        writeVarUInt(token_info.position_offset, ostr);
        writeVarUInt(token_info.position_bytes, ostr);
    }

    /// Embedded postings will be serialized later into the dictionary block.
    if (token_info.header & EmbeddedPostings)
        return;

    if (!(token_info.header & SingleBlock))
        writeVarUInt(token_info.offsets.size(), ostr);

    for (size_t i = 0; i < token_info.offsets.size(); ++i)
    {
        writeVarUInt(token_info.offsets[i], ostr);
        writeVarUInt(token_info.ranges[i].begin, ostr);
        writeVarUInt(token_info.ranges[i].end, ostr);
    }
}

void TextIndexSerialization::serializeHeader(const TextIndexHeader & header, WriteBuffer & ostr)
{
    const auto version = header.version;

    /// `textIndexCreator` raises the version to one that can represent the codec
    /// and positions, so a violation here is a logical error, not a user error.
    if (header.codec_type != IPostingListCodec::Type::None && version < MergeTreeTextIndexSerializationVersion::V1_WithCodec)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Text index version 'v0_initial' does not support a posting list codec");

    if (header.has_positions && version < MergeTreeTextIndexSerializationVersion::V2_WithPositions)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Text index version {} does not support positions", static_cast<UInt64>(version));

    if (header.scoring != TextIndexScoringKind::None && version < MergeTreeTextIndexSerializationVersion::V3_WithScoring)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Text index version {} does not support scoring", static_cast<UInt64>(version));

    writeVarUInt(static_cast<UInt64>(version), ostr);

    if (version >= MergeTreeTextIndexSerializationVersion::V1_WithCodec)
        writeVarUInt(static_cast<UInt64>(header.codec_type), ostr);

    if (version >= MergeTreeTextIndexSerializationVersion::V2_WithPositions)
    {
        writeVarUInt(static_cast<UInt64>(header.has_positions), ostr);
        /// Only a part that has positions carries their codec, gap and block size.
        if (header.has_positions)
        {
            writeVarUInt(static_cast<UInt64>(header.positions_codec), ostr);
            writeVarUInt(static_cast<UInt64>(header.position_increment_gap), ostr);
            writeVarUInt(header.positions_block_size, ostr);
        }
    }

    if (version >= MergeTreeTextIndexSerializationVersion::V3_WithScoring)
        writeVarUInt(static_cast<UInt64>(header.scoring), ostr);

    /// The corpus statistics of BM25.
    if (header.scoring == TextIndexScoringKind::BM25)
    {
        writeVarUInt(header.scoring_stats.num_docs, ostr);
        writeVarUInt(header.scoring_stats.sum_doc_length, ostr);
    }

    /// Sparse indexes are created with raw columns and bit-packed only by optimize.
    /// The write path never calls optimize, so expect the raw columns here.
    auto tokens_column = header.sparse_index.getTokensColumn();
    auto offsets_column = header.sparse_index.getOffsetsColumn();
    chassert(tokens_column->size() == offsets_column->size());

    auto serialization_string = SerializationString::create();
    auto serialization_number = SerializationNumber<UInt64>::create();

    writeVarUInt(tokens_column->size(), ostr);
    serialization_string->serializeBinaryBulk(*tokens_column, ostr, 0, tokens_column->size());
    serialization_number->serializeBinaryBulk(*offsets_column, ostr, 0, offsets_column->size());
}

TextIndexHeader TextIndexSerialization::deserializeHeaderPrefix(ReadBuffer & istr)
{
    UInt64 version = 0;
    readVarUInt(version, istr);

    if (version > static_cast<UInt64>(MergeTreeTextIndexSerializationVersion::V3_WithScoring))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Unsupported version of sparse index ({})", version);

    TextIndexHeader header;
    header.version = static_cast<MergeTreeTextIndexSerializationVersion>(version);

    if (header.version >= MergeTreeTextIndexSerializationVersion::V1_WithCodec)
    {
        UInt64 codec_type = 0;
        readVarUInt(codec_type, istr);

        if (!isValidPostingListCodecType(codec_type))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unknown posting list codec type in text index header: {}", codec_type);

        header.codec_type = static_cast<IPostingListCodec::Type>(codec_type);
    }

    /// The `has_positions` flag is written after the codec for v >= `V2_WithPositions`.
    if (header.version >= MergeTreeTextIndexSerializationVersion::V2_WithPositions)
    {
        UInt64 has_positions = 0;
        readVarUInt(has_positions, istr);
        if (has_positions > 1)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid has_positions flag {} in text index header", has_positions);
        header.has_positions = has_positions == 1;

        if (header.has_positions)
        {
            UInt64 positions_codec = 0;
            readVarUInt(positions_codec, istr);
            if (positions_codec != static_cast<UInt64>(TextIndexPositionCodec::Encoding::BlockedPfor))
                throw Exception(ErrorCodes::CORRUPTED_DATA,
                    "Unknown positions codec {} in text index header", positions_codec);
            header.positions_codec = static_cast<UInt8>(positions_codec);

            UInt64 position_increment_gap = 0;
            readVarUInt(position_increment_gap, istr);
            if (position_increment_gap > MAX_POSITION_INCREMENT_GAP)
                throw Exception(ErrorCodes::CORRUPTED_DATA,
                    "Invalid position increment gap {} in text index header", position_increment_gap);
            header.position_increment_gap = static_cast<UInt8>(position_increment_gap);

            readVarUInt(header.positions_block_size, istr);
            if (header.positions_block_size != TextIndexBlockedPositionsCodec::BLOCK_SIZE)
                throw Exception(ErrorCodes::CORRUPTED_DATA,
                    "Unsupported positions block size {} in text index header", header.positions_block_size);
        }
    }

    /// The scoring kind is written after `has_positions` for v >= `V3_WithScoring`.
    if (header.version >= MergeTreeTextIndexSerializationVersion::V3_WithScoring)
    {
        UInt64 scoring = 0;
        readVarUInt(scoring, istr);

        if (scoring > static_cast<UInt64>(TextIndexScoringKind::BM25))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unknown scoring kind {} in text index header", scoring);

        header.scoring = static_cast<TextIndexScoringKind>(scoring);
    }

    /// BM25 corpus stats.
    if (header.scoring == TextIndexScoringKind::BM25)
    {
        readVarUInt(header.scoring_stats.num_docs, istr);
        readVarUInt(header.scoring_stats.sum_doc_length, istr);
    }

    return header;
}

void TextIndexSerialization::checkPositionIncrementGap(const TextIndexHeader & header, const MergeTreeIndexTextParams & params)
{
    if (header.has_positions && params.enable_positions && header.position_increment_gap != params.position_increment_gap)
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Text index positions were built with position increment gap {}, but the index defines {}. The index must be rebuilt",
            static_cast<UInt64>(header.position_increment_gap), static_cast<UInt64>(params.position_increment_gap));
}

TextIndexHeader TextIndexSerialization::deserializeHeader(ReadBuffer & istr)
{
    ProfileEvents::increment(ProfileEvents::TextIndexReadSparseIndexBlocks);

    TextIndexHeader header = deserializeHeaderPrefix(istr);

    size_t num_sparse_index_tokens = 0;
    readVarUInt(num_sparse_index_tokens, istr);

    auto tokens = deserializeTokensRaw(istr, num_sparse_index_tokens, std::numeric_limits<size_t>::max());
    auto offsets = ColumnUInt64::create();

    auto serialization_number = SerializationNumber<UInt64>::create();
    serialization_number->deserializeBinaryBulk(*offsets, istr, num_sparse_index_tokens, 0.0);
    header.sparse_index = DictionarySparseIndex(std::move(tokens), std::move(offsets));
    return header;
}

TokenPostingsInfo TextIndexSerialization::deserializeTokenInfo(ReadBuffer & istr, bool with_postings)
{
    using enum PostingsSerialization::Flags;
    TokenPostingsInfo info;

    readVarUInt(info.header, istr);
    readVarUInt(info.cardinality, istr);

    /// The writer omits a token without row ids, and the readers expect at least one row range.
    if (info.cardinality == 0)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Corrupted data in text index: token without row ids");

    /// Position metadata is always right after (header, cardinality),
    /// before any posting data, to keep the layout consistent for all token types.
    if (info.header & EmbeddedPositions)
    {
        if (!(info.header & HasPositions))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Corrupted data in text index: embedded positions without the positions flag");

        readVarUInt(info.position_bytes, istr);
        if (info.position_bytes > TextIndexBlockedPositionsCodec::MAX_EMBEDDED_BYTES)
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Corrupted data in text index: embedded positions of {} bytes exceed the maximum ({})", info.position_bytes, TextIndexBlockedPositionsCodec::MAX_EMBEDDED_BYTES);

        if (with_postings)
            istr.readStrict(info.embedded_positions.data(), info.position_bytes);
        else
        {
            istr.ignore(info.position_bytes);
        }
    }
    else if (info.header & HasPositions)
    {
        readVarUInt(info.position_offset, istr);
        readVarUInt(info.position_bytes, istr);
    }

    if (info.header & EmbeddedPostings)
    {
        chassert(info.header & RawPostings);

        if (!with_postings)
        {
            skipVarUInts(istr, info.cardinality);
        }
        else
        {
            readVarUInts(istr, info.cardinality, info.embedded_postings);
            checkRawRowIdsOrder(info.embedded_postings);
            info.offsets.emplace_back(0);
            info.ranges.emplace_back(info.embedded_postings.front(), info.embedded_postings.back());
        }

        if (info.header & HasWeights)
        {
            if (!with_postings)
            {
                skipVarUInts(istr, info.cardinality);
            }
            else if (info.cardinality != 0)
            {
                readVarUInts(istr, info.cardinality, info.embedded_weights);
                restoreRawWeights({info.embedded_weights.data(), info.embedded_weights.size()});
            }
        }
    }
    else
    {
        UInt64 num_postings_blocks = 1;

        if (!(info.header & SingleBlock))
            readVarUInt(num_postings_blocks, istr);

        if (num_postings_blocks == 0)
        {
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Corrupted data in text index: posting list with {} row ids has no blocks", info.cardinality);
        }

        for (size_t j = 0; j < num_postings_blocks; ++j)
        {
            UInt64 offset_in_file = 0;
            RowsRange rows_range{};

            readVarUInt(offset_in_file, istr);
            readVarUInt(rows_range.begin, istr);
            readVarUInt(rows_range.end, istr);

            if (rows_range.begin > std::numeric_limits<UInt32>::max() || rows_range.end > std::numeric_limits<UInt32>::max())
            {
                throw Exception(ErrorCodes::CORRUPTED_DATA,
                    "Corrupted data in text index: posting list row range [{}, {}] exceeds UInt32 max",
                    rows_range.begin, rows_range.end);
            }

            /// The span of the range bounds the cardinality of the block on read.
            if (rows_range.begin > rows_range.end)
            {
                throw Exception(ErrorCodes::CORRUPTED_DATA,
                    "Corrupted data in text index: posting list row range [{}, {}] of block {} is inverted",
                    rows_range.begin, rows_range.end, j);
            }

            /// Blocks hold disjoint row ranges in the increasing order: readers rely on it to search and to merge them.
            if (j != 0 && rows_range.begin <= info.ranges.back().end)
            {
                throw Exception(ErrorCodes::CORRUPTED_DATA,
                    "Corrupted data in text index: posting list row range [{}, {}] of block {} does not follow the previous range [{}, {}]",
                    rows_range.begin, rows_range.end, j, info.ranges.back().begin, info.ranges.back().end);
            }

            info.offsets.emplace_back(offset_in_file);
            info.ranges.emplace_back(std::move(rows_range));
        }
    }
    return info;
}

std::optional<UInt64> TextIndexSerialization::skipTokenInfo(ReadBuffer & istr)
{
    using enum PostingsSerialization::Flags;

    UInt64 header = 0;
    UInt64 cardinality = 0;

    readVarUInt(header, istr);
    readVarUInt(cardinality, istr);

    /// Position metadata (offset, bytes) is right after (header, cardinality).
    if (header & EmbeddedPositions)
    {
        UInt64 position_bytes = 0;
        readVarUInt(position_bytes, istr);
        istr.ignore(position_bytes);
    }
    else if (header & HasPositions)
    {
        ignoreVarUInt(istr);
        ignoreVarUInt(istr);
    }

    if (header & EmbeddedPostings)
    {
        chassert(header & RawPostings);
        skipVarUInts(istr, cardinality);

        /// Embedded postings store one VarUInt-encoded `(weight - 1)` per row inline after the row ids.
        if (header & HasWeights)
            skipVarUInts(istr, cardinality);

        return std::nullopt;
    }

    UInt64 num_postings_blocks = 1;

    if (!(header & SingleBlock))
        readVarUInt(num_postings_blocks, istr);

    std::optional<UInt64> offset;
    for (size_t j = 0; j < num_postings_blocks; ++j)
    {
        if (j == 0)
            readVarUInt(offset.emplace(), istr);
        else
            ignoreVarUInt(istr);

        ignoreVarUInt(istr);
        ignoreVarUInt(istr);
    }
    return offset;
}

std::pair<ColumnPtr, UInt64> TextIndexSerialization::deserializeTokens(ReadBuffer & istr, size_t max_decoded_bytes)
{
    UInt64 tokens_format = 0;
    readVarUInt(tokens_format, istr);

    size_t num_tokens = 0;
    readVarUInt(num_tokens, istr);

    switch (tokens_format)
    {
        case static_cast<UInt64>(TokensFormat::RawStrings):
            return {deserializeTokensRaw(istr, num_tokens, max_decoded_bytes), tokens_format};
        case static_cast<UInt64>(TokensFormat::FrontCodedStrings):
            return {deserializeTokensFrontCoding(istr, num_tokens, max_decoded_bytes), tokens_format};
        default:
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unknown tokens serialization format ({}) in dictionary block", tokens_format);
    }
}

std::vector<TokenPostingsInfoPtr> TextIndexSerialization::deserializeTokenInfos(ReadBuffer & istr, size_t num_tokens, const std::vector<size_t> & matched_indices)
{
    std::vector<TokenPostingsInfoPtr> result;
    result.reserve(matched_indices.size());

    if (matched_indices.empty())
        return result;

    chassert(matched_indices.back() < num_tokens);
    chassert(std::is_sorted(matched_indices.begin(), matched_indices.end()));

    /// Each posting list is contiguous in the .pst file, so a later one starts no earlier than the end of an earlier one.
    TokenPostingsInfo * unbounded = nullptr;
    auto bound = [&](UInt64 next_offset)
    {
        if (unbounded && next_offset > unbounded->offsets.back())
            unbounded->postings_end = next_offset;
        unbounded = nullptr;
    };

    for (size_t i = 0, j = 0; i < num_tokens && (j < matched_indices.size() || unbounded); ++i)
    {
        if (j == matched_indices.size() || matched_indices[j] != i)
        {
            if (auto offset = skipTokenInfo(istr))
                bound(*offset);
            continue;
        }

        auto & info = *result.emplace_back(std::make_shared<TokenPostingsInfo>(deserializeTokenInfo(istr, /*with_postings=*/ true)));
        if (!(info.header & PostingsSerialization::Flags::EmbeddedPostings) && !info.offsets.empty())
        {
            bound(info.offsets.front());
            unbounded = &info;
        }
        ++j;
    }

    return result;
}

DictionaryBlock TextIndexSerialization::deserializeDictionaryBlock(ReadBuffer & istr, bool with_postings)
{
    ProfileEvents::increment(ProfileEvents::TextIndexReadDictionaryBlocks);

    auto [tokens_column, tokens_format] = deserializeTokens(istr);
    size_t num_tokens = tokens_column->size();

    std::vector<TokenPostingsInfo> token_infos;
    token_infos.reserve(num_tokens);

    for (size_t i = 0; i < num_tokens; ++i)
        token_infos.emplace_back(deserializeTokenInfo(istr, with_postings));

    return DictionaryBlock{std::move(tokens_column), std::move(token_infos), std::move(tokens_format)};
}

static DictionarySparseIndex serializeTokensAndPostings(
    const SortedTokens & sorted_tokens,
    const PostingListBuildContext & context,
    const MergeTreeIndexTextParams & params,
    MergeTreeIndexWriterStream & dictionary_stream,
    MergeTreeIndexWriterStream & postings_stream,
    MergeTreeIndexWriterStream * positions_stream)
{
    size_t num_tokens = sorted_tokens.size();
    /// Round up without forming the sum, which wraps when the block size is close to the maximum of size_t.
    size_t num_blocks = num_tokens / params.dictionary_block_size + (num_tokens % params.dictionary_block_size != 0);

    auto sparse_index_tokens = ColumnString::create();
    auto & sparse_index_str = assert_cast<ColumnString &>(*sparse_index_tokens);
    sparse_index_str.reserve(num_blocks);

    auto sparse_index_offsets = ColumnUInt64::create();
    auto & sparse_index_offsets_data = sparse_index_offsets->getData();
    sparse_index_offsets_data.reserve(num_blocks);

    auto tokens_format = params.dictionary_block_frontcoding_compression
        ? TextIndexSerialization::TokensFormat::FrontCodedStrings
        : TextIndexSerialization::TokensFormat::RawStrings;

    for (size_t block_idx = 0; block_idx < num_blocks; ++block_idx)
    {
        size_t block_begin = block_idx * params.dictionary_block_size;
        size_t block_end = std::min(block_begin + params.dictionary_block_size, num_tokens);

        /// Start a new compressed block because the dictionary blocks
        /// are usually read with random reads and it is more efficient
        /// to decompress only the needed data.
        dictionary_stream.compressed_hashing.next();
        auto dictionary_mark = dictionary_stream.getCurrentMark();
        chassert(dictionary_mark.offset_in_decompressed_block == 0);

        const auto & first_token = sorted_tokens[block_begin].token;
        TextIndexSerialization::checkTokenSize(first_token.size());
        sparse_index_offsets_data.emplace_back(dictionary_mark.offset_in_compressed_file);
        sparse_index_str.insertData(first_token.data(), first_token.size());

        serializeTokensImpl(
            [&](size_t i) { return sorted_tokens[i].token; },
            dictionary_stream.compressed_hashing,
            tokens_format,
            block_begin,
            block_end);

        for (size_t i = block_begin; i < block_end; ++i)
        {
            const auto & entry = sorted_tokens[i];
            TextIndexSerialization::serializePostingsAndTokenInfo(
                std::move(*entry.postings),
                context,
                dictionary_stream,
                postings_stream,
                positions_stream);
        }
    }

    return DictionarySparseIndex(std::move(sparse_index_tokens), std::move(sparse_index_offsets));
}

/// Checks that the document-lengths stream has one byte per row of the part.
static void checkDocLengthsRowsCount(
    const String & stream_name, size_t num_rows, const MergeTreeIndexGranularity & index_granularity, bool can_use_adaptive_granularity)
{
    const size_t marks_count = index_granularity.getMarksCountWithoutFinal();
    bool rows_match = num_rows == index_granularity.getTotalRows();

    /// With non-adaptive marks the writer counts the last granule as full until the part is finalized
    /// (see `MergeTreeIndexGranularityConstant::fixFromRowsCount`), so the rows only have to end in it.
    if (!can_use_adaptive_granularity && marks_count > 0)
        rows_match = num_rows > index_granularity.getMarkStartingRow(marks_count - 1) && num_rows <= index_granularity.getTotalRows();

    if (!rows_match)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Text index document-lengths stream '{}' has {} bytes for {} rows in {} marks",
            stream_name, num_rows, index_granularity.getTotalRows(), marks_count);
    }
}

void TextIndexSerialization::serializeDocLengths(const PaddedPODArray<UInt8> & doc_lengths, MergeTreeIndexOutputStreams & streams, const MergeTreeIndexSerializationState & state)
{
    auto * stream = streams.at(MergeTreeIndexSubstream::Type::TextIndexDocLengths);
    if (!stream)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Text index with BM25 scoring is missing its document-lengths (.dl) stream");

    stream->plain_hashing.write(reinterpret_cast<const char *>(doc_lengths.data()), doc_lengths.size());

    /// Temporary segments of the index materialization are read sequentially, without marks.
    if (!state.index_granularity)
        return;

    const auto & index_granularity = *state.index_granularity;
    /// Without the final (zero-row) mark: on merge the stream is written before the writer appends it.
    const size_t marks_count = index_granularity.getMarksCountWithoutFinal();
    checkDocLengthsRowsCount(stream->escaped_column_name, stream->plain_hashing.count(), index_granularity, state.can_use_adaptive_granularity);

    auto & marks_out = stream->compress_marks ? stream->marks_compressed_hashing : stream->marks_hashing;

    MarksInCompressedFile::PlainArray * cached_marks = nullptr;
    if (state.cached_marks)
    {
        if (auto it = state.cached_marks->find(stream->escaped_column_name); it != state.cached_marks->end())
            cached_marks = it->second.get();
    }

    /// The mark of the first granule was written at the start of the index granule, like for the other substreams.
    for (size_t mark = 1; mark < marks_count; ++mark)
    {
        MarkInCompressedFile mark_in_file{index_granularity.getMarkStartingRow(mark), 0};

        writeBinaryLittleEndian(mark_in_file.offset_in_compressed_file, marks_out);
        writeBinaryLittleEndian(mark_in_file.offset_in_decompressed_block, marks_out);

        if (state.can_use_adaptive_granularity)
            writeBinaryLittleEndian(static_cast<UInt64>(index_granularity.getMarkRows(mark)), marks_out);

        if (cached_marks)
            cached_marks->push_back(mark_in_file);
    }
}

void MergeTreeIndexGranuleTextWritable::serializeBinary(WriteBuffer &) const
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Index with type 'text' must be serialized with 3 streams: index, dictionary, postings");
}

void MergeTreeIndexGranuleTextWritable::serializeBinaryWithMultipleStreams(MergeTreeIndexOutputStreams & streams, const MergeTreeIndexSerializationState & state) const
{
    auto * index_stream = streams.at(MergeTreeIndexSubstream::Type::Regular);
    auto * dictionary_stream = streams.at(MergeTreeIndexSubstream::Type::TextIndexDictionary);
    auto * postings_stream = streams.at(MergeTreeIndexSubstream::Type::TextIndexPostings);

    if (!index_stream || !dictionary_stream || !postings_stream)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Index with type 'text' must be serialized with 3 streams: index, dictionary, postings. One of the streams is missing");

    MergeTreeIndexWriterStream * positions_stream = nullptr;

    if (params.enable_positions)
    {
        auto it = streams.find(MergeTreeIndexSubstream::Type::TextIndexPositions);
        if (it == streams.end() || !it->second)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Index with type 'text' and positions enabled must have a positions stream");

        positions_stream = it->second;
    }

    auto postings_codec = PostingListCodecFactory::createPostingListCodec(posting_list_codec_type);
    PostingsSerialization postings_serialization(std::move(postings_codec), params.serialization_version, params.scoring);
    const auto * codec = postings_serialization.getPostingListCodec();
    chassert(codec);

    /// Built once for the whole granule and passed down to every token's posting list.
    const PostingListBuildContext context
    {
        .codec = *codec,
        .segment_size = params.posting_list_block_size,
        .enable_positions = params.enable_positions,
        .scoring = params.scoring,
        .doc_lengths = params.scoring == TextIndexScoringKind::BM25 ? &doc_lengths : nullptr,
        .doc_lengths_first_row_id = static_cast<UInt32>(num_docs - doc_lengths.size()),
    };

    auto sparse_index_block = serializeTokensAndPostings(
        sorted_tokens,
        context,
        params,
        *dictionary_stream,
        *postings_stream,
        positions_stream);

    TextIndexScoringStats scoring_stats;

    if (params.scoring == TextIndexScoringKind::BM25)
    {
        TextIndexSerialization::serializeDocLengths(*context.doc_lengths, streams, state);
        scoring_stats = {.num_docs = num_docs, .sum_doc_length = sum_doc_length};
    }

    TextIndexHeader header
    {
        .version = params.serialization_version,
        .codec_type = posting_list_codec_type,
        .has_positions = params.enable_positions,
        .positions_codec = params.positions_codec,
        .position_increment_gap = params.position_increment_gap,
        .scoring = params.scoring,
        .sparse_index = std::move(sparse_index_block),
        .scoring_stats = std::move(scoring_stats),
    };

    TextIndexSerialization::serializeHeader(header, index_stream->compressed_hashing);
}

void MergeTreeIndexGranuleTextWritable::deserializeBinary(ReadBuffer &, MergeTreeIndexVersion)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Deserialization of MergeTreeIndexGranuleTextWritable is not implemented");
}

size_t MergeTreeIndexGranuleTextWritable::memoryUsageBytes() const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method memoryUsageBytes is not implemented for MergeTreeIndexGranuleTextWritable");
}

MergeTreeIndexTextGranuleBuilder::MergeTreeIndexTextGranuleBuilder(
    MergeTreeIndexTextParams params_,
    TokenizerPtr tokenizer_,
    const IPostingListCodec * posting_list_codec_)
    : params(std::move(params_))
    , tokenizer(tokenizer_)
    , posting_list_codec(posting_list_codec_)
    , arena(std::make_unique<Arena>())
{
}

PostingListBuildContext MergeTreeIndexTextGranuleBuilder::buildContext() const
{
    chassert(posting_list_codec);

    return
    {
        .codec = *posting_list_codec,
        .segment_size = params.posting_list_block_size,
        .enable_positions = params.enable_positions,
        .scoring = params.scoring,
        .doc_lengths = params.scoring == TextIndexScoringKind::BM25 ? &doc_lengths : nullptr,
        .doc_lengths_first_row_id = static_cast<UInt32>(current_row - doc_lengths.size()),
    };
}

PostingListBuilder::PostingListBuilder(UInt32 first_value, UInt32 first_position, const PostingListBuildContext & context)
{
    if (context.enable_positions)
    {
        state.emplace<Large>(first_value, first_position);
    }
    else
    {
        auto & inline_state = std::get<Inline>(state);
        inline_state.values[0] = first_value;
        inline_state.size = 1;
    }
}

void PostingListBuilder::add(UInt32 value, UInt32 position, const PostingListBuildContext & context)
{
    if (auto * inline_state = std::get_if<Inline>(&state))
    {
        /// Values are added in non-descending order.
        chassert(inline_state->size != 0);
        chassert(value >= inline_state->values[inline_state->size - 1]);
        chassert(!context.enable_positions);

        /// In-row repeat.
        if (value == inline_state->values[inline_state->size - 1])
        {
            if (context.scoring == TextIndexScoringKind::BM25)
            {
                /// Copy the inline values first: `emplace` destroys the `Inline` alternative before it constructs `Large`.
                auto inline_values = inline_state->values;
                const UInt8 inline_size = inline_state->size;
                auto & large = state.emplace<Large>(inline_values, inline_size);
                large.addRowRepeat(value);
            }
            return;
        }

        if (inline_state->size < inline_capacity)
        {
            inline_state->values[inline_state->size++] = value;
            return;
        }

        auto inline_values = std::move(inline_state->values);
        size_t inline_size = inline_state->size;
        state.emplace<Large>(std::move(inline_values), inline_size, value);
        return;
    }

    auto & large = std::get<Large>(state);
    chassert(!large.values.empty() && value >= large.values.back());

    /// Positions are recorded for every occurrence, including in-row repeats.
    if (context.enable_positions)
    {
        chassert(large.positions);
        large.positions->add(value, position);
    }

    /// In-row repeat.
    if (value == large.values.back())
    {
        if (context.scoring == TextIndexScoringKind::BM25)
            large.addRowRepeat(value);
        return;
    }

    /// Flush on new value to ensure that weights are final.
    if (large.values.size() >= IPostingListEncoder::append_granularity)
        large.flush(context);

    large.values.push_back(value);

    if (large.weights)
        large.weights->addNewRow();
}

PositionListBuilder * PostingListBuilder::getPositions()
{
    auto * large = std::get_if<Large>(&state);
    return large ? large->positions.get() : nullptr;
}

PostingListBuilder::Large::Large(std::array<UInt32, inline_capacity> values_, UInt8 inline_size_)
{
    chassert(inline_size_ != 0);
    values.insert(values_.begin(), values_.begin() + inline_size_);
}

PostingListBuilder::Large::Large(std::array<UInt32, inline_capacity> values_, UInt8 inline_size_, UInt32 added_value_)
{
    values.insert(values_.begin(), values_.begin() + inline_size_);
    values.push_back(added_value_);
}

PostingListBuilder::Large::Large(UInt32 first_value, UInt32 first_position)
    : positions(std::make_unique<PositionListBuilder>())
{
    values.push_back(first_value);
    positions->add(first_value, first_position);
}

void PostingListBuilder::Large::addRowRepeat(UInt32 row_id)
{
    chassert(!values.empty() && values.back() == row_id);

    if (!weights)
        weights = std::make_unique<BM25WeightsBuilder>(values.size());
    else
        weights->incrementLastWeight();
}

void PostingListBuilder::Large::flush(const PostingListBuildContext & context)
{
    if (values.empty())
        return;

    /// Created lazily: tokens whose posting lists end up raw or embedded never need an encoder.
    if (!encoder)
        encoder = context.codec.createEncoder(context.segment_size, context.scoring);

    /// The encoder gathers the doc lengths of the flushed rows itself.
    /// The weights are empty unless the token repeated within a row.
    encoder->append(
        {values.data(), values.size()},
        weights ? weights->getWeights() : std::span<const UInt32>{},
        context);

    values.clear();
    weights.reset();
}

void MergeTreeIndexTextGranuleBuilder::addDocument(std::string_view document, const PostingListBuildContext & context)
{
    forEachToken(
        *tokenizer,
        document.data(),
        document.size(),
        [&](const char * token_start, size_t token_length)
        {
            addToken({token_start, token_length}, context);
            return false;
        });
}

template <typename... Args>
static PostingListBuilder & constructBuilder(TokenToPostingsBuilderMap::LookupResult it, Args &&... args)
{
    /// The map destroys every occupied cell, so a cell whose builder cannot be constructed gets a `Filtered` one.
    auto * place = &it->getMapped();
    try
    {
        return *new (place) PostingListBuilder(std::forward<Args>(args)...);
    }
    catch (...)
    {
        new (place) PostingListBuilder(PostingListBuilder::Filtered{});
        throw;
    }
}

void MergeTreeIndexTextGranuleBuilder::seedDropFilter()
{
    if (!postprocessor_drop_filter || postprocessor_drop_filter->drop_on_match)
        return;

    const auto & filter_tokens = postprocessor_drop_filter->tokens;

    /// `PackedStringRef::build` reads whole 8-byte words around short keys.
    static constexpr size_t pad_left = 8;
    const size_t total_size = std::accumulate(
        filter_tokens.begin(), filter_tokens.end(), pad_left,
        [](size_t sum, const auto & filter_token) { return sum + filter_token.size(); });

    char * data = arena->alloc(total_size) + pad_left;

    bool inserted = false;
    TokenToPostingsBuilderMap::LookupResult it{};

    /// Below this size tokens_map fits in L1 and a direct probe costs about as much as the bloom check.
    static constexpr size_t min_keep_set_bloom_tokens = 64;

    const bool build_bloom = keep_set_bloom.empty() && filter_tokens.size() >= min_keep_set_bloom_tokens;
    if (build_bloom)
        keep_set_bloom.init(filter_tokens.size());

    for (const auto & filter_token : filter_tokens)
    {
        memcpy(data, filter_token.data(), filter_token.size());
        auto key = PackedStringRef::build(data, filter_token.size(), PackedStringRefHash{});
        data += filter_token.size();

        if (build_bloom)
            keep_set_bloom.add(key.getHash());

        tokens_map.emplace(key, it, inserted);
        chassert(inserted);
        constructBuilder(it, PostingListBuilder::Filtered{});
    }
}

UInt32 MergeTreeIndexTextGranuleBuilder::takeTokenPositions(UInt32 count)
{
    const UInt64 first = static_cast<UInt64>(current_token_position) + pending_position_gap;
    const UInt64 next = first + count;

    if (next > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Cannot build text index with positions for a row with more than {} token positions", std::numeric_limits<UInt32>::max());

    current_token_position = static_cast<UInt32>(next);
    pending_position_gap = 0;
    return static_cast<UInt32>(first);
}

void MergeTreeIndexTextGranuleBuilder::startElement()
{
    /// No gap before the first token of a row, and elements without tokens add none.
    if (current_token_position != 0)
        pending_position_gap = params.position_increment_gap;
}

void MergeTreeIndexTextGranuleBuilder::addToken(std::string_view token, const PostingListBuildContext & context)
{
    /// Advanced even for a token the drop filter discards below, so that positions stay stable.
    const UInt32 token_position = context.enable_positions ? takeTokenPositions(1) : 0;

    const auto row = static_cast<UInt32>(current_row);
    auto packed_key = PackedStringRef::build(token.data(), token.size(), PackedStringRefHash{});

    /// Keep-set mode: the map is pre-seeded with the only tokens to keep, everything else is skipped.
    if (postprocessor_drop_filter && !postprocessor_drop_filter->drop_on_match)
    {
        if (!keep_set_bloom.empty() && !keep_set_bloom.mayContain(packed_key.getHash()))
            return;

        auto * it = tokens_map.find(packed_key);
        if (!it)
            return;

        auto & mapped = it->getMapped();

        /// The first occurrence of a pre-seeded token: replace the `Filtered` placeholder with a real builder.
        if (mapped.isFiltered())
            mapped = PostingListBuilder(row, token_position, context);
        else
            mapped.add(row, token_position, context);

        ++tokens_in_current_row;
        return;
    }

    bool inserted = false;
    TokenToPostingsBuilderMap::LookupResult it{};

    ArenaPackedStringHolder key_holder{packed_key, *arena};
    tokens_map.emplace(key_holder, it, inserted);

    if (inserted)
    {
        /// A token from the drop set holds no postings.
        if (postprocessor_drop_filter && postprocessor_drop_filter->tokens.contains(token))
        {
            constructBuilder(it, PostingListBuilder::Filtered{});
            return;
        }

        constructBuilder(it, row, token_position, context);
    }
    else
    {
        auto & mapped = it->getMapped();

        /// A token from the drop set holds no postings.
        if (mapped.isFiltered())
            return;

        mapped.add(row, token_position, context);
    }

    ++tokens_in_current_row;
}

void MergeTreeIndexTextGranuleBuilder::incrementCurrentRow()
{
    is_empty = false;
    ++current_row;
    num_processed_tokens += tokens_in_current_row;

    if (params.scoring == TextIndexScoringKind::BM25)
    {
        UInt8 dl_norm = SmallFloat::toInt4Byte(static_cast<UInt32>(tokens_in_current_row));
        doc_lengths.push_back(dl_norm);
        sum_doc_length += tokens_in_current_row;
    }

    tokens_in_current_row = 0;
    current_token_position = 0;
    pending_position_gap = 0;
}

void MergeTreeIndexTextGranuleBuilder::setCurrentRow(size_t row)
{
    chassert(is_empty && doc_lengths.empty());
    current_row = row;
    current_token_position = 0;
    pending_position_gap = 0;
}

void MergeTreeIndexTextGranuleBuilder::addDocumentsFromLowCardinality(
    ColumnPtr column, size_t start_row, size_t rows_read, const PostingListBuildContext & context)
{
    const auto * column_array = typeid_cast<const ColumnArray *>(column.get());
    const auto & column_low_cardinality = assert_cast<const ColumnLowCardinality &>(column_array ? column_array->getData() : *column);
    const IColumnUnique & dictionary = column_low_cardinality.getDictionary();
    auto elements_begin = [&](size_t row) { return column_array ? column_array->getOffsets()[static_cast<ssize_t>(row) - 1] : row; };

    /// Values must repeat for the cache to pay off.
    static constexpr size_t min_documents_per_value = 8;
    /// Bounds `ranges` to 1 MiB.
    static constexpr size_t max_dictionary_size = 65536;
    /// Bounds `builders` to 64 MiB for long values.
    static constexpr size_t max_cached_tokens = 1 << 23;
    /// A stateful tokenizer may return other tokens for a value it tokenizes again, and with a drop filter `addToken`
    /// may leave a token without a builder.
    const bool use_cache = !tokenizer->isStateful() && !postprocessor_drop_filter && dictionary.size() <= max_dictionary_size
        && dictionary.size() * min_documents_per_value <= elements_begin(start_row + rows_read) - elements_begin(start_row);

    /// `builders[begin, end)` of each dictionary value tokenized since the map last grew, `not_seen` before that.
    static constexpr size_t not_seen = std::numeric_limits<size_t>::max();
    std::vector<std::pair<size_t, size_t>> ranges(use_cache ? dictionary.size() : 0, {not_seen, not_seen});
    std::vector<PostingListBuilder *> builders;
    size_t buffer_size = tokens_map.getBufferSizeInCells();

    for (size_t row = start_row; row < start_row + rows_read; ++row)
    {
        for (size_t i = elements_begin(row); i < elements_begin(row + 1); ++i)
        {
            const size_t index = column_low_cardinality.getIndexAt(i);
            if (dictionary.isNullAt(index))
                continue;

            startElement();

            if (!use_cache)
            {
                addDocument(dictionary.getDataAt(index), context);
                continue;
            }

            auto & [begin, end] = ranges[index];
            if (begin == not_seen)
            {
                const std::string_view value = dictionary.getDataAt(index);
                begin = builders.size();
                forEachToken(*tokenizer, value.data(), value.size(), [&](const char * token_start, size_t token_length)
                {
                    addToken({token_start, token_length}, context);
                    if (builders.size() < max_cached_tokens)
                        builders.push_back(&tokens_map.find(PackedStringRef::build(token_start, token_length, PackedStringRefHash{}))->getMapped());
                    return false;
                });
                end = builders.size();

                /// A full `builders` may lack tokens of this value, so it is tokenized again at its next occurrence.
                if (end == max_cached_tokens)
                    begin = end = not_seen;

                /// Growing the map moves the builders.
                if (tokens_map.getBufferSizeInCells() != buffer_size)
                {
                    std::ranges::fill(ranges, std::pair{not_seen, not_seen});
                    builders.clear();
                    buffer_size = tokens_map.getBufferSizeInCells();
                }
            }
            /// A cached value without tokens takes no positions, so the pending gap stays for the next element.
            else if (begin != end)
            {
                const UInt32 first_position = context.enable_positions ? takeTokenPositions(static_cast<UInt32>(end - begin)) : 0;
                for (size_t j = begin; j < end; ++j)
                    builders[j]->add(static_cast<UInt32>(current_row), first_position + static_cast<UInt32>(j - begin), context);
                tokens_in_current_row += end - begin;
            }
        }
        incrementCurrentRow();
    }
}

std::unique_ptr<MergeTreeIndexGranuleTextWritable> MergeTreeIndexTextGranuleBuilder::build()
{
    SortedTokens sorted_tokens;
    sorted_tokens.reserve(tokens_map.size());

    tokens_map.forEachValue([&](const auto & key, auto & mapped)
    {
        std::string_view token = static_cast<std::string_view>(key);
        if (mapped.isFiltered())
            return;
        sorted_tokens.push_back(SortedToken{token, &mapped});
    });

    std::ranges::sort(sorted_tokens, [](const auto & lhs, const auto & rhs) { return lhs.token < rhs.token; });

    return std::make_unique<MergeTreeIndexGranuleTextWritable>(
        params,
        posting_list_codec ? posting_list_codec->getType() : IPostingListCodec::Type::None,
        std::move(tokens_map),
        std::move(arena),
        std::move(sorted_tokens),
        std::move(doc_lengths),
        /*num_docs=*/current_row,
        sum_doc_length);
}

void MergeTreeIndexTextGranuleBuilder::reset()
{
    is_empty = true;
    current_row = 0;
    current_token_position = 0;
    pending_position_gap = 0;
    num_processed_tokens = 0;
    tokens_in_current_row = 0;
    doc_lengths.clear();
    sum_doc_length = 0;
    tokens_map = {};
    arena = std::make_unique<Arena>();

    seedDropFilter();
}

MergeTreeIndexAggregatorText::MergeTreeIndexAggregatorText(
    String index_column_name_,
    MergeTreeIndexTextParams params_,
    TokenizerPtr tokenizer_,
    const IPostingListCodec * posting_list_codec_,
    MergeTreeIndexTextPreprocessorPtr preprocessor_,
    MergeTreeIndexTextPostprocessorPtr postprocessor_)
    : index_column_name(std::move(index_column_name_))
    , params(std::move(params_))
    , owned_tokenizer(tokenizer_ && tokenizer_->isStateful() ? std::shared_ptr<const ITokenizer>(tokenizer_->clone()) : nullptr)
    , tokenizer(owned_tokenizer ? owned_tokenizer.get() : tokenizer_)
    , granule_builder(params, tokenizer, posting_list_codec_)
    , preprocessor(preprocessor_)
    , postprocessor(postprocessor_)
{
    /// Fast path for IN/NOT IN filter-only postprocessors only: drops are decided per distinct token in
    /// addToken so dropped tokens never build postings. Positions must be disabled (phrase search needs
    /// dense position renumbering after drops). Any other postprocessor uses the general per-batch path.
    if (postprocessor->hasActions() && !params.enable_positions)
    {
        if (const auto * inline_filter = postprocessor->getInlineFilter())
        {
            granule_builder.postprocessor_drop_filter = inline_filter;
            granule_builder.seedDropFilter();
            use_postprocessor_drop_fast_path = true;
        }
    }
}

MergeTreeIndexGranulePtr MergeTreeIndexAggregatorText::getGranuleAndReset()
{
    auto granule = granule_builder.build();
    granule_builder.reset();
    return granule;
}

void MergeTreeIndexAggregatorText::update(const Block & block, size_t * pos, size_t limit)
{
    if (*pos >= block.rows())
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The provided position is not less than the number of block rows. Position: {}, Block rows: {}",
            *pos, block.rows());
    }

    if (granule_builder.current_row + limit > std::numeric_limits<UInt32>::max())
    {
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Cannot build text index in part with {} rows. Materialization of text index is not supported for parts with more than {} rows",
            granule_builder.current_row + limit, std::numeric_limits<UInt32>::max());
    }

    const size_t rows_read = std::min(limit, block.rows() - *pos);
    if (rows_read == 0)
        return;

    const PostingListBuildContext context = granule_builder.buildContext();
    const auto & index_column = block.getByName(index_column_name);
    auto [preprocessed_column, offset] = preprocessor->processColumn(index_column, *pos, rows_read);

    if (postprocessor->hasActions() && !use_postprocessor_drop_fast_path)
    {
        /// The postprocessor maps tokens 1:1, so the element offsets stay valid.
        IColumn::Offsets element_token_offsets;
        const bool track_elements = params.enable_positions && params.position_increment_gap != 0;
        ColumnPtr tokenized
            = tokenizeToArray(*tokenizer, *preprocessed_column, offset, rows_read, track_elements ? &element_token_offsets : nullptr);
        ColumnPtr postprocessed = postprocessor->processTokensArrayBatch(assert_cast<const ColumnArray *>(tokenized.get()));
        addDocumentsFromArray<false>(postprocessed, 0, rows_read, context, track_elements ? &element_token_offsets : nullptr);
    }
    else if (isArray(index_column.type))
    {
        addDocumentsFromArray<true>(preprocessed_column, offset, rows_read, context);
    }
    else if (isMap(index_column.type) && tokenizer->getType() == ITokenizer::Type::KeyValuePairs)
    {
        addDocumentsFromMap(preprocessed_column, offset, rows_read, context);
    }
    else if (preprocessed_column->lowCardinality())
    {
        granule_builder.addDocumentsFromLowCardinality(preprocessed_column, offset, rows_read, context);
    }
    else
    {
        const bool column_is_nullable = isColumnNullableOrLowCardinalityNullable(*preprocessed_column);

        for (size_t i = offset; i < offset + rows_read; ++i)
        {
            if (!column_is_nullable || !preprocessed_column->isNullAt(i))
            {
                const std::string_view ref = preprocessed_column->getDataAt(i);
                granule_builder.addDocument(ref, context);
            }
            granule_builder.incrementCurrentRow();
        }
    }

    *pos += rows_read;
}

template <bool tokenize>
void MergeTreeIndexAggregatorText::addDocumentsFromArray(
    ColumnPtr column,
    size_t start_row,
    size_t rows_read,
    const PostingListBuildContext & context,
    const IColumn::Offsets * element_token_offsets)
{
    const ColumnArray * column_array = assert_cast<const ColumnArray *>(column.get());
    const IColumn & column_data = column_array->getData();
    IColumn::OffsetsView column_offsets = column_array->getOffsets();
    const bool data_is_nullable = isColumnNullableOrLowCardinalityNullable(column_data);

    if constexpr (tokenize)
    {
        if (column_data.lowCardinality())
        {
            granule_builder.addDocumentsFromLowCardinality(column, start_row, rows_read, context);
            return;
        }
    }

    size_t next_element = 0;
    for (size_t i = start_row; i < start_row + rows_read; ++i)
    {
        /// Dropped (empty/null) elements and tokens take no positions.
        for (size_t element_idx = column_offsets[static_cast<ssize_t>(i) - 1]; element_idx < column_offsets[i]; ++element_idx)
        {
            if constexpr (!tokenize)
            {
                for (; element_token_offsets && next_element < element_token_offsets->size(); ++next_element)
                {
                    if ((*element_token_offsets)[next_element] > element_idx)
                        break;
                    granule_builder.startElement();
                }
            }

            if (data_is_nullable && column_data.isNullAt(element_idx))
                continue;

            const std::string_view ref = column_data.getDataAt(element_idx);
            if (ref.empty())
                continue;

            if constexpr (tokenize)
            {
                granule_builder.startElement();
                granule_builder.addDocument(ref, context);
            }
            else
            {
                granule_builder.addToken(ref, context);
            }
        }

        granule_builder.incrementCurrentRow();
    }
}

void MergeTreeIndexAggregatorText::addDocumentsFromMap(ColumnPtr column, size_t start_row, size_t rows_read, const PostingListBuildContext & context)
{
    const auto & column_map = assert_cast<const ColumnMap &>(*column);
    const auto & column_offsets = column_map.getNestedColumn().getOffsets();
    const auto & tuple = column_map.getNestedData();
    const auto & keys = tuple.getColumn(0);
    const auto & values = tuple.getColumn(1);

    /// addToken hashes through StringHashTable, which reads past both ends of the key, so the scratch
    /// buffer must be padded: PaddedPODArray is, std::string is not.
    PaddedPODArray<UInt8> token;
    /// Keys already seen in this row; drives `is_duplicate`. See ITokenizer.h.
    AbslFlatHashSet<std::string_view> keys_in_row;

    for (size_t i = start_row; i < start_row + rows_read; ++i)
    {
        keys_in_row.clear();

        for (size_t element_idx = column_offsets[static_cast<ssize_t>(i) - 1]; element_idx < column_offsets[i]; ++element_idx)
        {
            const std::string_view key = keys.getDataAt(element_idx);
            const bool is_duplicate = !keys_in_row.insert(key).second;

            KeyValuePairsTokenizer::encodeToken(key, values.getDataAt(element_idx), is_duplicate, token);
            granule_builder.addToken({reinterpret_cast<const char *>(token.data()), token.size()}, context);
        }

        granule_builder.incrementCurrentRow();
    }
}

namespace
{

/// Rewrites `x = ''` / `x != ''` to `empty(x)` / `notEmpty(x)`, like `optimize_empty_string_comparisons` does in queries.
void normalizeColumnExpression(ASTPtr & ast)
{
    for (auto & child : ast->children)
        normalizeColumnExpression(child);

    const auto * function = ast->as<ASTFunction>();
    if (!function || (function->name != "equals" && function->name != "notEquals")
        || !function->arguments || function->arguments->children.size() != 2)
        return;

    auto is_empty_string_literal = [](const ASTPtr & node)
    {
        const auto * literal = node->as<ASTLiteral>();
        return literal && literal->value.getType() == Field::Types::String && literal->value.safeGet<String>().empty();
    };

    const auto & arguments = function->arguments->children;
    ASTPtr expression;

    if (is_empty_string_literal(arguments[1]))
        expression = arguments[0];
    else if (is_empty_string_literal(arguments[0]))
        expression = arguments[1];
    else
        return;

    ast = makeASTFunction(function->name == "equals" ? "empty" : "notEmpty", expression);
}

/// Queries are analyzed with `optimize_empty_string_comparisons`, index expressions are not, so an index such as
/// `arrayFilter(s -> s != '', arr)` is never matched by name (issue #111788). Returns the name of the index
/// expression after the same rewrite, or `std::nullopt` if it does not change.
std::optional<String> getNormalizedIndexColumnName(const IndexDescription & index, const MergeTreeIndexTextPreprocessor & preprocessor)
{
    /// A text index is always defined on a single expression.
    if (!index.expression_list_ast || index.expression_list_ast->children.size() != 1)
        return {};

    ASTPtr normalized = preprocessor.getIndexExpressionAST()->clone();
    normalizeColumnExpression(normalized);

    String name = normalized->getColumnName();
    if (index.sample_block.has(name))
        return {};

    return name;
}

}

MergeTreeIndexText::MergeTreeIndexText(
    StorageMetadataPtr metadata_snapshot_,
    const IndexDescription & index_,
    MergeTreeIndexTextParams params_,
    std::unique_ptr<ITokenizer> tokenizer_,
    std::unique_ptr<IPostingListCodec> posting_list_codec_)
    : IMergeTreeIndex(std::move(metadata_snapshot_), index_)
    , params(std::move(params_))
    , tokenizer(std::move(tokenizer_))
    , posting_list_codec(std::move(posting_list_codec_))
    , preprocessor(std::make_shared<MergeTreeIndexTextPreprocessor>(params.preprocessor, index_))
    , postprocessor(std::make_shared<MergeTreeIndexTextPostprocessor>(params.postprocessor, index_))
    , normalized_index_column_name(getNormalizedIndexColumnName(index_, *preprocessor))
{
}

MergeTreeIndexSubstreams MergeTreeIndexText::getSubstreams() const
{
    MergeTreeIndexSubstreams substreams =
    {
        {MergeTreeIndexSubstream::Type::Regular, "", ".idx"},
        {MergeTreeIndexSubstream::Type::TextIndexDictionary, ".dct", ".idx"},
        {MergeTreeIndexSubstream::Type::TextIndexPostings, ".pst", ".idx"}
    };

    if (params.scoring == TextIndexScoringKind::BM25)
        substreams.push_back({MergeTreeIndexSubstream::Type::TextIndexDocLengths, ".dl", ".idx"});

    if (params.enable_positions)
        substreams.push_back({MergeTreeIndexSubstream::Type::TextIndexPositions, ".pos", ".idx"});

    return substreams;
}

MergeTreeIndexFormat MergeTreeIndexText::getPhysicalFormat(
    const MergeTreeDataPartChecksums & checksums, const IDataPartStorage & storage, const std::string & relative_path_prefix) const
{
    if (!indexFileExistsInChecksums(checksums, relative_path_prefix, ".idx", &storage))
        return {0, {}};

    MergeTreeIndexVersion version = 1;
    MergeTreeIndexSubstreams substreams =
    {
        {MergeTreeIndexSubstream::Type::Regular, "", ".idx"},
        {MergeTreeIndexSubstream::Type::TextIndexDictionary, ".dct", ".idx"},
        {MergeTreeIndexSubstream::Type::TextIndexPostings, ".pst", ".idx"}
    };

    /// `.pos` and `.dl` are probed only if the definition writes them, because only then are they read: with
    /// `escape_index_filenames = 0` the file of another index named `<name>.pos` or `<name>.dl` has the same name.
    /// A stale substream left by an earlier definition is still found by `getAllSubstreamsInPart`.

    /// V2: the part has the positions substream.
    if (params.enable_positions && indexFileExistsInChecksums(checksums, relative_path_prefix + ".pos", ".idx", &storage))
    {
        substreams.push_back({MergeTreeIndexSubstream::Type::TextIndexPositions, ".pos", ".idx"});
        version = 2;
    }

    /// V3: the part has the document lengths substream.
    if (params.scoring == TextIndexScoringKind::BM25
        && indexFileExistsInChecksums(checksums, relative_path_prefix + ".dl", ".idx", &storage))
    {
        substreams.push_back({MergeTreeIndexSubstream::Type::TextIndexDocLengths, ".dl", ".idx"});
        version = 3;
    }

    return {version, std::move(substreams)};
}

MergeTreeIndexGranulePtr MergeTreeIndexText::createIndexGranule() const
{
    return std::make_shared<MergeTreeIndexGranuleText>(params);
}

MergeTreeIndexAggregatorPtr MergeTreeIndexText::createIndexAggregator() const
{
    return std::make_shared<MergeTreeIndexAggregatorText>(index.column_names[0], params, tokenizer.get(), posting_list_codec.get(), preprocessor, postprocessor);
}

MergeTreeIndexConditionPtr MergeTreeIndexText::createIndexCondition(const ActionsDAG::Node * predicate, ContextPtr context) const
{
    return std::make_shared<MergeTreeIndexConditionText>(
        predicate, context, index.sample_block, normalized_index_column_name, tokenizer.get(),
        preprocessor, postprocessor, params.enable_positions, getMapSubcolumnShadowingCheck(), collectJSONIndexArgumentTypes(*index.expression),
        automaton_budget);
}

DataTypePtr MergeTreeIndexText::getNestedDataType(const DataTypePtr & data_type)
{
    DataTypePtr nested_type = data_type;
    while (true)
    {
        if (const auto * array_type = typeid_cast<const DataTypeArray *>(nested_type.get()))
            nested_type = array_type->getNestedType();
        else if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(nested_type.get()))
            nested_type = nullable_type->getNestedType();
        else if (const auto * lc_type = typeid_cast<const DataTypeLowCardinality *>(nested_type.get()))
            nested_type = lc_type->getDictionaryType();
        else
            break;
    }
    return nested_type;
}

static const String ARGUMENT_TOKENIZER = "tokenizer";
static const String ARGUMENT_PREPROCESSOR = "preprocessor";
static const String ARGUMENT_POSTPROCESSOR = "postprocessor";
static const String ARGUMENT_DICTIONARY_BLOCK_SIZE = "dictionary_block_size";
[[clang::no_destroy]] static const String ARGUMENT_DICTIONARY_BLOCK_FRONTCODING_COMPRESSION = "dictionary_block_frontcoding_compression";
[[clang::no_destroy]] static const String ARGUMENT_POSTING_LIST_BLOCK_SIZE = "posting_list_block_size";
static const String ARGUMENT_POSTING_LIST_CODEC = "posting_list_codec";
static const String ARGUMENT_SCORING = "scoring";
static const String ARGUMENT_POSITIONS = "support_phrase_search";
static const String ARGUMENT_POSITION_INCREMENT_GAP = "position_increment_gap";

TextIndexScoringKind parseTextIndexScoringKind(std::string_view name)
{
    if (name == "none")
        return TextIndexScoringKind::None;

    if (name == "bm25")
        return TextIndexScoringKind::BM25;

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown text index scoring '{}'. Supported values: 'none', 'bm25'", name);
}

std::string_view toString(TextIndexScoringKind kind)
{
    switch (kind)
    {
        case TextIndexScoringKind::None:
            return "none";
        case TextIndexScoringKind::BM25:
            return "bm25";
    }
}

std::unique_ptr<IPostingListWeightsCodec> createWeightsCodec(TextIndexScoringKind scoring, IPostingListCodec::Type row_ids_codec_type)
{
    switch (scoring)
    {
        case TextIndexScoringKind::None:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Text index without scoring stores no weights");
        case TextIndexScoringKind::BM25:
            return createPostingListWeightsCodec(row_ids_codec_type);
    }
}

namespace
{

template <typename Type>
Type castAs(const Field & field, std::string_view argument_name)
{
    auto expected_type = Field::TypeToEnum<Type>::value;
    if (expected_type != field.getType())
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Text index argument '{}' expected to be {}, but got {}",
            argument_name, fieldTypeToString(Field::TypeToEnum<Type>::value), field.getTypeName());
    }
    return field.safeGet<Type>();
}

template <typename Type>
std::optional<Type> extractFieldOption(std::unordered_map<String, ASTPtr> & options, const String & option)
{
    auto it = options.find(option);
    if (it == options.end())
        return {};

    Field value = getFieldFromIndexArgumentAST(it->second);
    value = castAs<Type>(value, option);

    options.erase(it);
    return value.safeGet<Type>();
}

ASTPtr extractASTOption(std::unordered_map<String, ASTPtr> & options, const String & option, bool is_required)
{
    auto it = options.find(option);

    if (it != options.end())
    {
        ASTPtr ast = it->second;
        options.erase(it);
        return ast;
    }

    if (is_required)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Text index argument '{}' is required", option);

    return nullptr;
}

std::pair<String, ASTPtr> parseNamedArgument(const ASTFunction * ast_equal_function)
{
    if (!ast_equal_function
        || ast_equal_function->name != "equals"
        || ast_equal_function->arguments->children.size() != 2)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot mix key-value pair and single argument as text index arguments");

    const auto & arguments = ast_equal_function->arguments;
    const auto * key_identifier = arguments->children[0]->as<ASTIdentifier>();

    if (!key_identifier)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Text index argument must be a key-value pair. got {}", ast_equal_function->formatForErrorMessage());

    return {key_identifier->name(), arguments->children[1]};
}

std::unordered_map<String, ASTPtr> convertArgumentsToOptionsMap(const ASTPtr & arguments)
{
    std::unordered_map<String, ASTPtr> options;
    if (!arguments)
        return options;

    for (const auto & child : arguments->children)
    {
        const auto * ast_equal_function = child->as<ASTFunction>();
        auto [key, ast] = parseNamedArgument(ast_equal_function);

        if (!options.emplace(key, ast).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Text index '{}' argument is specified more than once", key);
    }
    return options;
}

}

MergeTreeIndexPtr textIndexCreator(StorageMetadataPtr metadata_snapshot, const IndexDescription & index, const MergeTreeSettings & settings)
{
    auto options = convertArgumentsToOptionsMap(index.arguments);

    auto tokenizer_ast = extractASTOption(options, ARGUMENT_TOKENIZER, true);
    auto preprocessor_ast = extractASTOption(options, ARGUMENT_PREPROCESSOR, false);
    auto postprocessor_ast = extractASTOption(options, ARGUMENT_POSTPROCESSOR, false);
    auto tokenizer = TokenizerFactory::instance().get(tokenizer_ast);

    /// The parameters below can be set in the index definition or via the `text_index_*` table settings.
    /// A value from the index definition wins; otherwise the table setting is used.
    UInt64 dictionary_block_size = extractFieldOption<UInt64>(options, ARGUMENT_DICTIONARY_BLOCK_SIZE)
        .value_or(settings[MergeTreeSetting::text_index_dictionary_block_size]);

    UInt64 dictionary_block_frontcoding_compression = extractFieldOption<UInt64>(options, ARGUMENT_DICTIONARY_BLOCK_FRONTCODING_COMPRESSION)
        .value_or(settings[MergeTreeSetting::text_index_dictionary_block_frontcoding_compression]);

    UInt64 posting_list_block_size = extractFieldOption<UInt64>(options, ARGUMENT_POSTING_LIST_BLOCK_SIZE)
        .value_or(settings[MergeTreeSetting::text_index_posting_list_block_size]);

    bool enable_positions = extractFieldOption<UInt64>(options, ARGUMENT_POSITIONS).value_or(DEFAULT_POSITIONS) != 0;
    TextIndexScoringKind scoring = parseTextIndexScoringKind(extractFieldOption<String>(options, ARGUMENT_SCORING).value_or("none"));

    /// Only the elements of an `Array` row are separated.
    UInt64 position_increment_gap = extractFieldOption<UInt64>(options, ARGUMENT_POSITION_INCREMENT_GAP).value_or(DEFAULT_POSITION_INCREMENT_GAP);
    if (!enable_positions || !isArray(index.data_types[0]))
        position_increment_gap = 0;

    String posting_list_codec_name = extractFieldOption<String>(options, ARGUMENT_POSTING_LIST_CODEC)
        .value_or(settings[MergeTreeSetting::text_index_posting_list_codec].toString());

    auto posting_list_codec = PostingListCodecFactory::createPostingListCodec(posting_list_codec_name, index.name);
    bool has_codec = posting_list_codec && posting_list_codec->getType() != IPostingListCodec::Type::None;

    /// The setting is a preference to preserve compatibility, not a hard constraint.
    /// If the setting contradicts the index features on the current version, the index features take precedence.
    using enum MergeTreeTextIndexSerializationVersion;
    MergeTreeTextIndexSerializationVersion min_version = V0_Initial;
    MergeTreeTextIndexSerializationVersion max_version = V3_WithScoring;

    if (has_codec)
        min_version = V1_WithCodec;

    if (enable_positions)
        min_version = V2_WithPositions;

    if (scoring != TextIndexScoringKind::None)
        min_version = V3_WithScoring;

    const MergeTreeTextIndexSerializationVersion version_setting = settings[MergeTreeSetting::text_index_serialization_version];
    MergeTreeTextIndexSerializationVersion serialization_version = std::clamp(version_setting, min_version, max_version);

    MergeTreeIndexTextParams index_params{
        dictionary_block_size,
        dictionary_block_frontcoding_compression,
        posting_list_block_size,
        enable_positions,
        scoring,
        static_cast<UInt8>(TextIndexPositionCodec::Encoding::BlockedPfor), /// not user-configurable yet
        static_cast<UInt8>(position_increment_gap),
        std::move(preprocessor_ast),
        std::move(postprocessor_ast),
        serialization_version};

    if (!options.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected text index arguments: {}", fmt::join(std::views::keys(options), ", "));

    if (scoring != TextIndexScoringKind::None)
    {
        /// BM25 scoring relies on the per-block weights payload that cannot be stored in the `none` codec.
        if (posting_list_codec->getType() == IPostingListCodec::Type::None)
        {
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Text index scoring '{}' requires a posting list codec, but '{}' is used",
                toString(scoring), posting_list_codec_name);
        }

        if (!tokenizer->supportsScoring())
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Text index scoring '{}' is not supported with the '{}' tokenizer",
                toString(scoring), tokenizer->getTokenizerExternalName());
        }
    }

    return std::make_shared<MergeTreeIndexText>(std::move(metadata_snapshot), index, index_params, std::move(tokenizer), std::move(posting_list_codec));
}

MergeTreeIndexSubstreams textIndexPotentialSubstreams()
{
    /// `.dl` and `.pos` unconditionally: whether a part holds them does not depend on the current `scoring` and `enable_positions`.
    return
    {
        {MergeTreeIndexSubstream::Type::Regular, "", ".idx"},
        {MergeTreeIndexSubstream::Type::TextIndexDictionary, ".dct", ".idx"},
        {MergeTreeIndexSubstream::Type::TextIndexPostings, ".pst", ".idx"},
        {MergeTreeIndexSubstream::Type::TextIndexDocLengths, ".dl", ".idx"},
        {MergeTreeIndexSubstream::Type::TextIndexPositions, ".pos", ".idx"}
    };
}

void textIndexValidator(const IndexDescription & index, bool is_stored_definition, const MergeTreeSettings & settings)
{
    auto options = convertArgumentsToOptionsMap(index.arguments);

    auto tokenizer_ast = extractASTOption(options, ARGUMENT_TOKENIZER, true);
    auto preprocessor_ast = extractASTOption(options, ARGUMENT_PREPROCESSOR, false);
    auto postprocessor_ast = extractASTOption(options, ARGUMENT_POSTPROCESSOR, false);
    auto tokenizer = TokenizerFactory::instance().get(tokenizer_ast);

    UInt64 dictionary_block_size = extractFieldOption<UInt64>(options, ARGUMENT_DICTIONARY_BLOCK_SIZE)
        .value_or(settings[MergeTreeSetting::text_index_dictionary_block_size]);

    if (dictionary_block_size == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Text index argument '{}' must be greater than 0, but got {}", ARGUMENT_DICTIONARY_BLOCK_SIZE, dictionary_block_size);

    UInt64 dictionary_block_use_fc_compression = extractFieldOption<UInt64>(options, ARGUMENT_DICTIONARY_BLOCK_FRONTCODING_COMPRESSION)
        .value_or(settings[MergeTreeSetting::text_index_dictionary_block_frontcoding_compression]);

    if (dictionary_block_use_fc_compression > 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Text index argument '{}' must be 0 or 1, but got {}", ARGUMENT_DICTIONARY_BLOCK_FRONTCODING_COMPRESSION, dictionary_block_use_fc_compression);

    UInt64 posting_list_block_size = extractFieldOption<UInt64>(options, ARGUMENT_POSTING_LIST_BLOCK_SIZE)
        .value_or(settings[MergeTreeSetting::text_index_posting_list_block_size]);

    if (posting_list_block_size == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Text index argument '{}' must be greater than 0, but got {}", ARGUMENT_POSTING_LIST_BLOCK_SIZE, posting_list_block_size);

    UInt64 positions = extractFieldOption<UInt64>(options, ARGUMENT_POSITIONS).value_or(DEFAULT_POSITIONS);
    if (positions > 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Text index argument '{}' must be 0 or 1, but got {}", ARGUMENT_POSITIONS, positions);

    if (positions && !settings[MergeTreeSetting::enable_text_index_phrase_search])
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Text index argument '{}' requires the MergeTree setting `enable_text_index_phrase_search` to be enabled.", ARGUMENT_POSITIONS);

    if (auto position_increment_gap = extractFieldOption<UInt64>(options, ARGUMENT_POSITION_INCREMENT_GAP))
    {
        if (!positions)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Text index argument '{}' requires '{} = 1'", ARGUMENT_POSITION_INCREMENT_GAP, ARGUMENT_POSITIONS);

        if (*position_increment_gap < 1 || *position_increment_gap > MAX_POSITION_INCREMENT_GAP)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Text index argument '{}' must be between 1 and {}, but got {}",
                ARGUMENT_POSITION_INCREMENT_GAP, MAX_POSITION_INCREMENT_GAP, *position_increment_gap);
    }

    /// The keyValuePairs tokenizer cannot be combined with a preprocessor, a postprocessor or positions.
    if (tokenizer->getType() == ITokenizer::Type::KeyValuePairs)
    {
        auto reject_argument = [](const String & argument)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Text index argument '{}' is not supported with the `{}` tokenizer",
                argument, KeyValuePairsTokenizer::getExternalName());
        };

        if (preprocessor_ast)
            reject_argument(ARGUMENT_PREPROCESSOR);
        if (postprocessor_ast)
            reject_argument(ARGUMENT_POSTPROCESSOR);
        if (positions)
            reject_argument(ARGUMENT_POSITIONS);
    }

    auto posting_list_codec_argument = extractFieldOption<String>(options, ARGUMENT_POSTING_LIST_CODEC);
    String posting_list_codec_name = posting_list_codec_argument.value_or(settings[MergeTreeSetting::text_index_posting_list_codec].toString());

    auto posting_list_codec = PostingListCodecFactory::createPostingListCodec(posting_list_codec_name, index.name);
    TextIndexScoringKind scoring = parseTextIndexScoringKind(extractFieldOption<String>(options, ARGUMENT_SCORING).value_or("none"));

    if (!options.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected text index arguments: {}", fmt::join(std::views::keys(options), ", "));

    /// Check that the index is created on a single column
    if (index.column_names.size() != 1 || index.data_types.size() != 1)
        throw Exception(ErrorCodes::INCORRECT_NUMBER_OF_COLUMNS, "Text index must be created on a single column");

    const auto & index_data_type = index.data_types[0];

    if (scoring != TextIndexScoringKind::None)
    {
        /// The table setting can be changed by `ALTER TABLE ... MODIFY SETTING`, e.g. to `none`, which would make
        /// the stored index definition invalid, so the codec of a scoring index must be a part of the definition.
        if (!is_stored_definition && !posting_list_codec_argument)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Text index scoring '{}' requires the '{}' argument in the index definition: "
                "the codec cannot be taken from the MergeTree setting `text_index_posting_list_codec`",
                toString(scoring), ARGUMENT_POSTING_LIST_CODEC);
        }

        /// BM25 scoring relies on the per-block weights payload that cannot be stored in the `none` codec.
        if (posting_list_codec->getType() == IPostingListCodec::Type::None)
        {
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Text index scoring '{}' requires a posting list codec, but '{}' is used",
                toString(scoring), posting_list_codec_name);
        }

        if (!tokenizer->supportsScoring())
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Text index scoring '{}' is not supported with the '{}' tokenizer",
                toString(scoring), tokenizer->getTokenizerExternalName());
        }
    }

    if (tokenizer->getType() == ITokenizer::Type::KeyValuePairs)
    {
        /// FixedString is rejected: the column stores padding bytes a searched constant does not, so
        /// lookups would silently miss rows. Nullable has no representation in the token.
        const auto * map_type = typeid_cast<const DataTypeMap *>(index_data_type.get());
        if (!map_type
            || !WhichDataType(recursiveRemoveLowCardinality(map_type->getKeyType())).isString()
            || !WhichDataType(recursiveRemoveLowCardinality(map_type->getValueType())).isString())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Text index with the `{}` tokenizer must be created on a Map column with String or "
                "LowCardinality(String) keys and values, got: {}",
                KeyValuePairsTokenizer::getExternalName(), index_data_type->getName());
    }
    else
    {
        WhichDataType which_data_type(MergeTreeIndexText::getNestedDataType(index_data_type));
        if (!which_data_type.isString() && !which_data_type.isFixedString())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Text index must be created on columns of type with base type of String or FixedString, got: {}",
                index_data_type->getName());
    }

    /// Create the preprocessor for validation.
    /// For very strict validation of the expression we fully parse it here.
    /// However it will be parsed again for index construction, generally immediately after this call.
    /// This is a bit redundant but that doesn't impact performance anyhow because the expression is intended to be simple enough.
    MergeTreeIndexTextPreprocessor preprocessor(preprocessor_ast, index);

    /// Create the postprocessor for validation.
    /// This validates the token transformation expression (always String -> String).
    MergeTreeIndexTextPostprocessor postprocessor(postprocessor_ast, index);
}

namespace
{

/// Whether the posting lists of a text index with positions are written without a codec, so without the block index of phrase search.
bool hasPositionsWithoutPostingListCodec(const IndexDescription & index, const MergeTreeSettings & settings)
{
    auto options = convertArgumentsToOptionsMap(index.arguments);
    if (!extractFieldOption<UInt64>(options, ARGUMENT_POSITIONS).value_or(DEFAULT_POSITIONS))
        return false;

    String posting_list_codec_name = extractFieldOption<String>(options, ARGUMENT_POSTING_LIST_CODEC)
        .value_or(settings[MergeTreeSetting::text_index_posting_list_codec].toString());
    return PostingListCodecFactory::createPostingListCodec(posting_list_codec_name, index.name)->getType() == IPostingListCodec::Type::None;
}

TextIndexScoringKind getTextIndexScoringKind(const IndexDescription & index)
{
    auto options = convertArgumentsToOptionsMap(index.arguments);
    return parseTextIndexScoringKind(extractFieldOption<String>(options, ARGUMENT_SCORING).value_or("none"));
}

}

void textIndexCheckProperties(
    const IndexDescription & index, const MergeTreeSettings & settings, const IndexDescription * old_index, const MergeTreeSettings & old_settings)
{
    if (index.type != TEXT_INDEX_NAME)
        return;

    /// Nothing is inherited from an index of another type.
    if (old_index && old_index->type != TEXT_INDEX_NAME)
        old_index = nullptr;

    if (hasPositionsWithoutPostingListCodec(index, settings)
        && !(old_index && hasPositionsWithoutPostingListCodec(*old_index, old_settings)))
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Text index {} with argument '{}' requires a posting list codec, but its codec is 'none'. "
            "Set the index argument '{}' or the table setting `text_index_posting_list_codec` to 'pfor' or 'bitpacking'",
            backQuote(index.name), ARGUMENT_POSITIONS, ARGUMENT_POSTING_LIST_CODEC);
    }

    const auto scoring = getTextIndexScoringKind(index);
    if (scoring != TextIndexScoringKind::None
        && !settings[MergeTreeSetting::allow_experimental_text_index_scoring]
        && !(old_index && getTextIndexScoringKind(*old_index) != TextIndexScoringKind::None))
    {
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Text index scoring '{}' is experimental. Enable it with the MergeTree setting "
            "`allow_experimental_text_index_scoring = 1`.", toString(scoring));
    }
}

}
