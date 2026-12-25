#pragma once

#include <Common/PODArray.h>
#include <Common/Priority.h>
#include <Storages/MergeTree/MergeTreeIndicesSerialization.h>
#include <Storages/MergeTree/TextIndexBlockedPositionsCodec.h>
#include <Storages/MergeTree/TextIndexPostingsRankCursor.h>

#include <Common/AbslFlatHashMap.h>

#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

namespace DB
{

class MergeTreeReaderStream;
class TextIndexPostingsCache;
class IndexPrefetchBudget;
struct MergeTreeReaderSettings;

/// Candidate-driven phrase matching over blocked positions.
struct TextIndexPhraseSearch
{
    /// Appends to `matching` the candidates where some position p starts the phrase (term k at
    /// p + k for all k). `candidates`: ascending rows containing all terms. Per unique token u,
    /// per_token_lanes[u] holds the candidates' position lists (first position, then gaps): candidate i's
    /// non-empty list is [per_token_bounds[u][2 i], per_token_bounds[u][2 i + 1]).
    /// term_to_unique maps each phrase term to its token.
    static void matchCandidatePositions(
        std::span<const UInt32> candidates,
        const std::vector<PaddedPODArray<UInt64>> & per_token_bounds,
        const std::vector<PaddedPODArray<UInt32>> & per_token_lanes,
        const std::vector<size_t> & term_to_unique,
        PODArray<UInt32> & matching);
};

/// Counters of one phrase search, added to the profile events in the destructor.
struct TextIndexPhraseSearchStats
{
    TextIndexPhraseSearchStats() = default;
    TextIndexPhraseSearchStats(const TextIndexPhraseSearchStats &) = delete;
    TextIndexPhraseSearchStats & operator=(const TextIndexPhraseSearchStats &) = delete;
    ~TextIndexPhraseSearchStats();

    size_t candidates = 0;
    UInt64 candidates_us = 0;
    UInt64 directory_us = 0;
    UInt64 decode_us = 0;
    UInt64 match_us = 0;
    size_t ranges_read = 0;
    size_t blocks_total = 0;
    UInt64 bytes_read = 0;
};

/// The positions of one token of a phrase in a part.
struct TextIndexTokenPositions
{
    TextIndexBlockedPositionsCodec::Directory directory;
    /// Reads the token's positions forward, from its directory up to their end. Null if they are embedded in the dictionary.
    std::unique_ptr<MergeTreeReaderStream> stream;
};

/// Decodes a chunk of candidates' positions per unique token, then runs the phrase adjacency match.
/// Ranks ascend within a chunk and from one chunk to the next, so each token's blocks decode in ascending order
/// on its own stream, which reseeks only forward on a block gap.
/// The candidates' positions are copied into a lane per token as stored in the blocks, and matching reads them there.
/// Each token's last parsed block is kept, as the next chunk or window may need it again.
class TextIndexPhraseChunkMatcher
{
public:
    TextIndexPhraseChunkMatcher(
        std::vector<TextIndexTokenPositions> & tokens_,
        const std::vector<size_t> & term_to_unique_,
        TextIndexPhraseSearchStats & stats_);

    /// ranks[u] holds the candidates' ranks in token u's postings, aligned with `candidates`.
    void match(
        std::span<const UInt32> candidates,
        const std::vector<std::span<const UInt64>> & ranks,
        PODArray<UInt32> & matching);

    /// Candidates matched per batch, independent of the cache chunk: the batch's positions and bounds stay in L2.
    static constexpr size_t CHUNK = 1 << 14;
    /// Rows per cached phrase result.
    static constexpr size_t PHRASE_CACHE_CHUNK_ROWS = 1 << 16;

private:
    void decodeToken(size_t u, std::span<const UInt64> ranks);

    std::vector<TextIndexTokenPositions> & tokens;
    const std::vector<size_t> & term_to_unique;
    TextIndexPhraseSearchStats & stats;

    /// Per token: [begin, end) of every candidate's positions in `lanes`.
    std::vector<PaddedPODArray<UInt64>> bounds;
    std::vector<PaddedPODArray<UInt32>> lanes;
    std::vector<TextIndexBlockedPositionsCodec::DecodeScratch> scratches;
    std::vector<size_t> parsed_blocks;
};

/// The tokens of a phrase in a granule: each distinct token once, and the token of every phrase term.
struct TextIndexPhraseTokens
{
    std::vector<std::string_view> unique_tokens;
    std::vector<const TokenPostingsInfo *> unique_infos;
    std::vector<size_t> term_to_unique;

    /// Nothing to match if a token is missing from the granule or carries no positions.
    static std::optional<TextIndexPhraseTokens> resolve(
        const TokenToPostingsInfosMap & all_token_infos, const VectorWithMemoryTracking<String> & phrase_tokens);
};

/// The postings streams of the tokens of one part, opened on first use.
using TextIndexPostingsStreams = AbslFlatHashMap<std::string_view, std::unique_ptr<MergeTreeReaderStream>>;

/// The positions file of a part's text index, of which the phrase search opens a stream for each token with positions of its own.
class TextIndexPositionsFile
{
public:
    /// Empty if the part has no positions. `index`, `part_info` and `settings` must outlive the result.
    static std::optional<TextIndexPositionsFile> find(
        const IMergeTreeIndex & index,
        const MergeTreeIndexFormat & index_format,
        const IMergeTreeDataPartInfoForReader & part_info,
        const MergeTreeReaderSettings & settings);

    /// Opens a stream for the positions of one token, which are read forward: the page cache looks ahead within them.
    /// Its read buffer is sized by the token's `position_bytes`.
    [[nodiscard]] std::unique_ptr<MergeTreeReaderStream> openStream(const TokenPostingsInfo & token_info) const;

private:
    TextIndexPositionsFile(
        const IMergeTreeIndex & index_,
        const IMergeTreeDataPartInfoForReader & part_info_,
        const MergeTreeReaderSettings & settings_,
        MergeTreeIndexSubstream substream_);

    const IMergeTreeIndex * index;
    const IMergeTreeDataPartInfoForReader * part_info;
    const MergeTreeReaderSettings * settings;
    MergeTreeIndexSubstream substream;
};

/// What the phrase search reads in one part.
struct TextIndexPhraseSources
{
    const MergeTreeIndexGranuleText & granule;
    TextIndexPostingsStreams & postings_streams;
    std::function<std::unique_ptr<MergeTreeReaderStream>(const TokenPostingsInfo &)> make_postings_stream;
    PostingsSerialization & postings_serialization;
    TextIndexPostingsCache * postings_cache;
    const TextIndexPositionsFile & positions_file;
    /// The directories of up to `max_parallel_reads` tokens are read at once: while one is read,
    /// the next ones are prefetched on the streams of their tokens. Without a budget nothing is prefetched.
    size_t max_parallel_reads = 1;
    IndexPrefetchBudget * prefetch_budget = nullptr;
    Priority priority = {};
};

/// The phrase search of one query in one part, kept across windows like the lazy cursors: each window intersects
/// the posting lists over its rows only and decodes the position blocks of its candidates.
struct TextIndexPhraseStream
{
    /// The stream has no cursors if the phrase cannot match in the part.
    static std::shared_ptr<TextIndexPhraseStream> create(const TextSearchQuery & search_query, const TextIndexPhraseSources & sources);

    std::vector<size_t> term_to_unique;
    std::vector<TextIndexPostingsRankCursor> cursors;
    /// The same cursors, sorted for the leapfrog.
    std::vector<PostingListCursor *> leapfrog_cursors;
    std::vector<TextIndexTokenPositions> positions;
    TextIndexPhraseSearchStats stats;
    std::optional<TextIndexPhraseChunkMatcher> matcher;

    PaddedPODArray<UInt32> candidates;
    std::vector<PaddedPODArray<UInt64>> ranks;
    std::vector<std::span<const UInt64>> rank_spans;
    /// The first row not passed by the cursors.
    size_t next_row = 0;

    /// A single-token phrase needs no positions: every row holding the token matches.
    void matchToken(UInt8 * out, size_t row_offset, size_t num_rows);

    /// Appends the rows of [begin, end) holding the phrase to `matching`, in ascending order.
    void match(size_t begin, size_t end, PODArray<UInt32> & matching);

private:
    void matchCandidates(PODArray<UInt32> & matching);
};

/// Returns the rows holding the phrase in the aligned chunk of `PHRASE_CACHE_CHUNK_ROWS` rows from `chunk_begin`.
/// The result is cached in the postings cache, and on a miss the stream from `get_stream` matches the chunk.
/// All chunks without matches share `TextIndexPostingsCache::emptyPhraseEntry`.
PODArrayPtr getTextIndexPhraseChunk(
    TextIndexPostingsCache & postings_cache,
    const String & index_id_for_caches,
    const TextSearchQuery & search_query,
    size_t chunk_begin,
    const std::function<TextIndexPhraseStream &()> & get_stream);

}
