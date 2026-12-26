#pragma once

#include <Parsers/IAST_fwd.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/RPNBuilder.h>
#include <Common/SipHash.h>
#include <Common/StringHashForHeterogeneousLookup.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <limits>
#include <memory>
#include <optional>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

/// This header is included by widely-used translation units (e.g. `RPNBuilder`), so only
/// forward-declare `roaring::Roaring` here; it is used solely as a by-value return type.
namespace roaring
{
class Roaring;
}

namespace DB
{

struct ITokenizer;
class MergeTreeIndexTextPreprocessor;
using MergeTreeIndexTextPreprocessorPtr = std::shared_ptr<MergeTreeIndexTextPreprocessor>;

/// Byte buffer of a bitmap slice or a tombstone Bloom filter. Their total size is proportional to
/// the `bits` parameter, so they are allocated through the throwing memory tracker to enforce the
/// query and server memory limits.
using BloomSlicedBytes = VectorWithMemoryTracking<char>;

struct MergeTreeIndexBloomSlicedParams
{
    size_t bits = 8192;
    size_t hashes = 4;
    size_t min_hashes = 1;
    bool bits_explicit = false;
    bool hashes_explicit = false;
    bool infer_from_false_positive_rate = true;
    double false_positive_rate = 0.05;
    size_t rows_per_signature = 16;
    size_t index_granularity_rows = 8192;
    ASTPtr preprocessor;
    /// True when the preprocessor is present and is not a pure case fold of the index column.
    /// Such preprocessors can destroy tokens of the raw column, so the index additionally stores
    /// one tombstone Bloom filter of lost raw tokens per chunk (see `BloomSlicedChunkMetadata`).
    /// The flag is derived from the index declaration on both the write and the read side, so it
    /// also decides whether the per-chunk tombstone section is present in the serialized metadata.
    bool has_lossy_preprocessor = false;
};

struct BloomSlicedIndexRowRange
{
    size_t begin = 0;
    size_t end = 0;
};

/// One required raw token of a predicate under a lossy preprocessor, together with the tokens the
/// main slices are probed with. `probe_tokens` is the needle pipeline applied to the raw token:
/// `tokenize(processConstant(raw_token))`, computed by the same code path the build side uses when
/// it decides whether a raw token is lost (see the tombstone comment in `predicateFromFunctionNode`).
struct BloomSlicedTokenGroup
{
    String raw_token;
    std::vector<String> probe_tokens;
};

struct BloomSlicedTokenPredicate
{
    String function_name;
    /// Required tokens in the stored (preprocessed) namespace; used when the preprocessor is
    /// absent or a pure case fold. Empty when `token_groups` is used.
    std::vector<String> tokens;
    /// Required raw tokens with their probe mappings; used under a lossy preprocessor together
    /// with the per-chunk tombstone Bloom filters. Empty when `tokens` is used.
    std::vector<BloomSlicedTokenGroup> token_groups;

    [[nodiscard]] SipHash getHash() const;
};

enum class BloomSlicedBitmapCodec : UInt8
{
    Empty = 0,
    Dense = 1,
    RawZstd = 2,
};

struct BloomSlicedBitmapMetadata
{
    UInt64 offset = 0;
    UInt64 compressed_size = 0;
    UInt64 cardinality = 0;
    BloomSlicedBitmapCodec codec = BloomSlicedBitmapCodec::Empty;
};

struct BloomSlicedChunkMetadata
{
    UInt64 first_group = 0;
    UInt64 group_count = 0;
    UInt64 first_row = 0;
    UInt64 row_count = 0;
    VectorWithMemoryTracking<BloomSlicedBitmapMetadata> bitmap_metadata;
    VectorWithMemoryTracking<BloomSlicedBytes> raw_bitmaps;
    /// Variable-hash metadata is chunk-local. The key is the first half of the token Bloom hash pair;
    /// the value is the minimum hash count among all tokens in the chunk with that key. Storing the
    /// minimum keeps hash1 collisions safe: a colliding query token may check fewer slices, but never
    /// more than were set for a real matching token.
    UnorderedMapWithMemoryTracking<UInt64, UInt64> token_hash_counts;
    /// Tombstone Bloom filter over the distinct raw tokens of the chunk that the lossy preprocessor
    /// destroyed (raw token `t` is lost iff `tokenize(processConstant(t))` is not fully contained in
    /// the stored token set of some row of the chunk). Probed with raw needle tokens; a hit makes the
    /// whole chunk fail open for that token. Present only when the index has a lossy preprocessor;
    /// empty when the chunk has no lost tokens.
    UInt64 tombstone_bits = 0;
    UInt64 tombstone_hashes = 0;
    UInt64 tombstone_token_count = 0;
    BloomSlicedBytes tombstone_bloom;
    bool loaded = false;
};

struct BloomSlicedHashPairKey
{
    UInt64 hash1 = 0;
    UInt64 hash2 = 0;

    bool operator==(const BloomSlicedHashPairKey & other) const { return hash1 == other.hash1 && hash2 == other.hash2; }
};

struct BloomSlicedHashPairKeyHash
{
    size_t operator()(const BloomSlicedHashPairKey & key) const;
};

struct BloomSlicedVariableTokenGroups
{
    UInt32 last_local_group = std::numeric_limits<UInt32>::max();
    VectorWithMemoryTracking<UInt32> local_groups;
};

struct MergeTreeIndexGranuleBloomSliced final : public IMergeTreeIndexGranule
{
    explicit MergeTreeIndexGranuleBloomSliced(MergeTreeIndexBloomSlicedParams params_);

    void serializeBinary(WriteBuffer & ostr) const override;
    void deserializeBinary(ReadBuffer & istr, MergeTreeIndexVersion version) override;
    void serializeBinaryWithMultipleStreams(MergeTreeIndexOutputStreams & streams, const MergeTreeIndexSerializationState & state) const override;
    void deserializeBinaryWithMultipleStreams(MergeTreeIndexInputStreams & streams, MergeTreeIndexDeserializationState & state) override;

    [[nodiscard]] bool empty() const override { return row_count == 0; }
    [[nodiscard]] size_t memoryUsageBytes() const override;

    void setCurrentRange(BloomSlicedIndexRowRange range) { current_range = range; }
    [[nodiscard]] const std::optional<BloomSlicedIndexRowRange> & getCurrentRange() const { return current_range; }

    [[nodiscard]] roaring::Roaring allRowsBitmap() const;
    [[nodiscard]] roaring::Roaring bitmapForPredicate(const BloomSlicedTokenPredicate & predicate) const;
    [[nodiscard]] roaring::Roaring bitmapForTokens(const std::vector<String> & tokens) const;
    [[nodiscard]] roaring::Roaring bitmapForTokenGroups(const std::vector<BloomSlicedTokenGroup> & token_groups) const;
    [[nodiscard]] UInt64 groupCount() const;
    [[nodiscard]] UInt64 groupsPerChunk() const;

    MergeTreeIndexBloomSlicedParams params;
    UInt64 row_count = 0;
    VectorWithMemoryTracking<BloomSlicedChunkMetadata> chunks;
    std::optional<BloomSlicedIndexRowRange> current_range;
};

struct MergeTreeIndexAggregatorBloomSliced final : IMergeTreeIndexAggregator
{
    MergeTreeIndexAggregatorBloomSliced(
        String index_column_name_,
        MergeTreeIndexBloomSlicedParams params_,
        const ITokenizer * tokenizer_,
        MergeTreeIndexTextPreprocessorPtr preprocessor_);

    [[nodiscard]] bool empty() const override { return row_count == 0; }
    MergeTreeIndexGranulePtr getGranuleAndReset() override;
    void update(const Block & block, size_t * pos, size_t limit) override;

    void addFixedHashTokenToGroup(const char * data, size_t length, UInt64 group_id);
    void addVariableHashTokenToGroup(const char * data, size_t length, UInt64 group_id);
    void ensureFixedHashChunkForGroup(UInt64 group_id);
    void ensureVariableHashChunkForGroup(UInt64 group_id);
    void flushFixedHashChunk(UInt64 group_count);
    void flushVariableHashChunk(UInt64 group_count);
    void inferParamsFromCurrentChunk(UInt64 group_count);
    void collectTombstoneTokensForRow(const char * raw_data, size_t raw_size, const UnorderedSetWithMemoryTracking<std::string_view> & stored_tokens);
    void finishTombstoneBloomForChunk(BloomSlicedChunkMetadata & chunk);

    /// The block passed to `update` holds the columns of all skip indexes of the part, so the
    /// source column of this index must be found by name, not by position.
    String index_column_name;
    MergeTreeIndexBloomSlicedParams params;
    /// A stateful tokenizer (`sparseGrams`) keeps a mutable iterator, so it must not be shared with other
    /// aggregators or conditions: own a clone of it. The probe mapping of a raw token is computed while
    /// the raw row is still being tokenized, so it needs yet another instance (`probe_tokenizer`).
    std::shared_ptr<const ITokenizer> owned_tokenizer;
    const ITokenizer * tokenizer;
    std::shared_ptr<const ITokenizer> owned_probe_tokenizer;
    const ITokenizer * probe_tokenizer;
    MergeTreeIndexTextPreprocessorPtr preprocessor;
    /// See `forEachStoredToken`.
    bool utf8_sensitive_tokenizer = false;
    /// Whether tokens are buffered per group for variable-hash processing. Frozen at construction
    /// (before any row is consumed) so that a parameter inference at the first chunk flush cannot
    /// flip the build path mid-part; see the constructor for details.
    bool variable_hash_buffering = false;
    UInt64 row_count = 0;
    VectorWithMemoryTracking<BloomSlicedChunkMetadata> chunked_hash_chunks;
    VectorWithMemoryTracking<BloomSlicedBytes> chunk_raw_bitmaps;
    VectorWithMemoryTracking<UInt64> chunk_cardinalities;
    UnorderedMapWithMemoryTracking<BloomSlicedHashPairKey, BloomSlicedVariableTokenGroups, BloomSlicedHashPairKeyHash> variable_hash_chunk_tokens;
    /// Tombstone state, used only when `params.has_lossy_preprocessor`: distinct lost raw tokens
    /// of the current chunk (deduplicated by their Bloom hash pair - the only form the tombstone
    /// Bloom filter consumes) and a per-chunk memoization of the raw-token probe mapping
    /// `tokenize(processConstant(token))`, which is row-independent.
    UnorderedSetWithMemoryTracking<BloomSlicedHashPairKey, BloomSlicedHashPairKeyHash> chunk_tombstone_hashes;
    /// The cached raw tokens and probe tokens grow with the data, so their character buffers are allocated
    /// with the throwing memory tracker too. Lookups are by `std::string_view` and do not allocate a key.
    struct ProbeTokensCacheKeyEqual
    {
        using is_transparent = void;
        bool operator()(std::string_view a, std::string_view b) const { return a == b; }
    };
    UnorderedMapWithMemoryTracking<StringWithMemoryTracking, VectorWithMemoryTracking<StringWithMemoryTracking>, StringHashForHeterogeneousLookup, ProbeTokensCacheKeyEqual> chunk_probe_tokens_cache;
    UnorderedSetWithMemoryTracking<std::string_view> row_stored_tokens;
    UInt64 chunk_first_group = 0;
    bool has_chunk = false;
};

class MergeTreeIndexConditionBloomSliced final : public IMergeTreeIndexCondition
{
public:
    struct RPNElement
    {
        enum Function
        {
            FUNCTION_TOKEN_PREDICATE,
            FUNCTION_UNKNOWN,
            FUNCTION_NOT,
            FUNCTION_AND,
            FUNCTION_OR,
            ALWAYS_FALSE,
            ALWAYS_TRUE,
        };

        Function function = FUNCTION_UNKNOWN;
        std::optional<BloomSlicedTokenPredicate> predicate;
    };

    MergeTreeIndexConditionBloomSliced(
        const ActionsDAG::Node * predicate,
        ContextPtr context,
        const IndexDescription & index_description,
        MergeTreeIndexBloomSlicedParams params_,
        const ITokenizer * tokenizer_,
        MergeTreeIndexTextPreprocessorPtr preprocessor_,
        bool text_index_rewrites_token_functions_);

    [[nodiscard]] bool alwaysUnknownOrTrue() const override;
    [[nodiscard]] bool mayBeTrueOnGranule(
        const MergeTreeIndexGranulePtr & granule, const UpdatePartialDisjunctionResultFn & update_partial_disjunction_result_fn) const override;
    [[nodiscard]] roaring::Roaring bitmapForGranule(MergeTreeIndexGranulePtr granule) const;
    std::vector<size_t> getNeededBitmapPositions(const MergeTreeIndexBloomSlicedParams * actual_params = nullptr) const;
    [[nodiscard]] std::optional<BloomSlicedTokenPredicate> createTokenPredicate(const ActionsDAG::Node & node, ContextPtr context) const;
    String replaceToVirtualColumn(const BloomSlicedTokenPredicate & predicate, const String & index_name);
    [[nodiscard]] BloomSlicedTokenPredicate getTokenPredicateForVirtualColumn(const String & column_name) const;
    [[nodiscard]] std::string getDescription() const override;

private:
    bool traverseAtomNode(const RPNBuilderTreeNode & node, RPNElement & out) const;
    [[nodiscard]] std::optional<BloomSlicedTokenPredicate> predicateFromFunctionNode(const RPNBuilderFunctionTreeNode & function_node) const;
    /// The `preprocess` flag selects the namespace of the returned tokens: with `true` the needle
    /// is transformed with `processConstant` first (stored namespace, used without a lossy
    /// preprocessor); with `false` the tokens are derived from the raw needle (raw namespace, used
    /// to build tombstone token groups under a lossy preprocessor).
    [[nodiscard]] std::vector<String> stringToTokens(const Field & field, bool preprocess) const;
    [[nodiscard]] std::vector<String> stringLikeToTokens(const Field & field, bool preprocess) const;
    [[nodiscard]] std::vector<String> substringToTokens(const Field & field, bool is_prefix, bool is_suffix, bool preprocess) const;
    [[nodiscard]] std::vector<String> substringToTokens(const String & value, bool is_prefix, bool is_suffix, bool preprocess) const;
    [[nodiscard]] std::optional<std::vector<String>> regexpToTokens(const String & regexp, bool preprocess) const;
    /// Index tokens which every value containing each `splitByNonAlpha` word of `needle` as a whole token contains,
    /// as required by `hasToken`, `hasTokenCaseInsensitive` and the two-argument `hasAllTokens`.
    [[nodiscard]] std::vector<String> wordsToTokens(const String & needle, bool preprocess) const;
    [[nodiscard]] std::vector<BloomSlicedTokenGroup> makeTokenGroups(std::vector<String> raw_tokens) const;

    String index_column_name;
    ContextPtr query_context;
    MergeTreeIndexBloomSlicedParams params;
    /// An own clone of a stateful tokenizer, see `MergeTreeIndexAggregatorBloomSliced::owned_tokenizer`.
    std::shared_ptr<const ITokenizer> owned_tokenizer;
    const ITokenizer * tokenizer;
    MergeTreeIndexTextPreprocessorPtr preprocessor;
    /// Whether a `text` index on the same column has a tokenizer other than `splitByNonAlpha`, a preprocessor or
    /// a postprocessor. The query plan rewrites `hasToken` and `hasAllTokens` to use them (see
    /// `processAndOptimizeIndexFunctions`), so these functions no longer mean what this index derives tokens for.
    bool text_index_rewrites_token_functions = false;
    std::vector<RPNElement> rpn;
    std::unordered_map<UInt128, BloomSlicedTokenPredicate> all_token_predicates;
    std::unordered_map<String, BloomSlicedTokenPredicate> virtual_column_to_token_predicate;
};

static constexpr std::string_view BLOOM_SLICED_VIRTUAL_COLUMN_PREFIX = "__bloom_sliced_";
bool isBloomSlicedVirtualColumn(const String & column_name);

class MergeTreeIndexBloomSliced final : public IMergeTreeIndex
{
public:
    MergeTreeIndexBloomSliced(
        StorageMetadataPtr metadata_snapshot_,
        const IndexDescription & index_,
        MergeTreeIndexBloomSlicedParams params_,
        std::unique_ptr<ITokenizer> tokenizer_);

    [[nodiscard]] bool isBloomSlicedIndex() const override { return true; }

    [[nodiscard]] MergeTreeIndexSubstreams getSubstreams() const override;
    using IMergeTreeIndex::getPhysicalFormat;
    [[nodiscard]] MergeTreeIndexFormat getPhysicalFormat(
        const MergeTreeDataPartChecksums & checksums,
        const IDataPartStorage & storage,
        const std::string & relative_path_prefix) const override;

    [[nodiscard]] MergeTreeIndexGranulePtr createIndexGranule() const override;
    [[nodiscard]] MergeTreeIndexAggregatorPtr createIndexAggregator() const override;
    MergeTreeIndexConditionPtr createIndexCondition(const ActionsDAG::Node * predicate, ContextPtr context) const override;

    MergeTreeIndexBloomSlicedParams params;
    std::unique_ptr<ITokenizer> tokenizer;
    MergeTreeIndexTextPreprocessorPtr preprocessor;
    /// See `MergeTreeIndexConditionBloomSliced::text_index_rewrites_token_functions`.
    bool text_index_rewrites_token_functions = false;
};

MergeTreeIndexPtr
bloomSlicedIndexCreator(StorageMetadataPtr metadata_snapshot, const IndexDescription & index, const MergeTreeSettings & settings);
void bloomSlicedIndexValidator(const IndexDescription & index, bool attach, const MergeTreeSettings & settings);

}
