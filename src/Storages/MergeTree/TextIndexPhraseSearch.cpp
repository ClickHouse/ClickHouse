#include <Storages/MergeTree/TextIndexPhraseSearch.h>

#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <IO/ReadBufferFromMemory.h>
#include <Storages/MergeTree/MergeTreeIndexPrefetch.h>
#include <Storages/MergeTree/MergeTreeReaderStream.h>
#include <Storages/MergeTree/TextIndexAnalyzer.h>
#include <Storages/MergeTree/TextIndexCache.h>
#include <Storages/MergeTree/TextIndexPositionCodec.h>
#include <Storages/MergeTree/TextIndexUtils.h>

#include <algorithm>
#include <iterator>
#include <limits>

namespace ProfileEvents
{
    extern const Event TextIndexPositionsDecodeMicroseconds;
    extern const Event TextIndexPhraseMatchMicroseconds;
    extern const Event TextIndexPhraseCandidatesMicroseconds;
    extern const Event TextIndexPositionsBlocksRead;
    extern const Event TextIndexPositionsBlocksTotal;
    extern const Event TextIndexPositionsBytesRead;
    extern const Event TextIndexPhraseCandidates;
    extern const Event TextIndexPhraseSearches;
    extern const Event TextIndexPhraseCursorSearches;
    extern const Event TextIndexPositionsPrefetches;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// Reads a position list stored as its first position followed by the gaps.
class PositionsCursor
{
public:
    PositionsCursor(const UInt32 * begin, const UInt32 * end_)
        : next_gap(begin + 1)
        , end(end_)
        , position(*begin)
    {
    }

    [[nodiscard]] UInt32 value() const { return position; }

    bool advance()
    {
        if (next_gap == end)
            return false;

        /// The writer emits strictly increasing positions, so a zero gap or a wrap means corruption.
        const UInt32 gap = *next_gap++;
        if ((gap == 0) || (position > std::numeric_limits<UInt32>::max() - gap))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Corrupt text index positions: positions do not increase within a document");

        position += gap;
        return true;
    }

private:
    const UInt32 * next_gap;
    const UInt32 * end;
    UInt32 position;
};

}

void TextIndexPhraseSearch::matchCandidatePositions(
    std::span<const UInt32> candidates,
    const std::vector<PaddedPODArray<UInt64>> & per_token_bounds,
    const std::vector<PaddedPODArray<UInt32>> & per_token_lanes,
    const std::vector<size_t> & term_to_unique,
    PaddedPODArray<UInt32> & matching)
{
    if (candidates.empty() || term_to_unique.empty())
        return;

    const auto open = [&](size_t term, size_t candidate)
    {
        const size_t u = term_to_unique[term];
        const UInt32 * lane = per_token_lanes[u].data();
        return PositionsCursor(lane + per_token_bounds[u][2 * candidate], lane + per_token_bounds[u][2 * candidate + 1]);
    };

    /// A single-term phrase matches every candidate.
    if (term_to_unique.size() == 1)
    {
        matching.insert(candidates.begin(), candidates.end());
        return;
    }

    /// Per candidate: keep the positions of term k that continue a phrase started k terms back,
    /// advancing with a two-pointer over each next term's sorted positions. A candidate matches
    /// at the first position that survives to the last term. The first term is read in place;
    /// longer phrases alternate buffers so the one being read is never the one being written.
    std::vector<UInt32> buffers[2];
    for (size_t i = 0; i < candidates.size(); ++i)
    {
        bool matched = false;
        std::span<const UInt32> chain;
        size_t buffer_index = 0;
        for (size_t k = 1; k < term_to_unique.size(); ++k)
        {
            bool has_next = true;
            PositionsCursor next_term = open(k, i);
            const bool last = k + 1 == term_to_unique.size();
            auto & continuing = buffers[buffer_index];
            continuing.clear();

            /// Returns false once no later position of the chain can continue the phrase.
            const auto step = [&](UInt32 position)
            {
                /// Avoid `position + 1`, which wraps at the maximum position; past the advance the difference is exact.
                while (has_next && next_term.value() <= position)
                    has_next = next_term.advance();

                if (!has_next)
                    return false;

                if (next_term.value() - position == 1)
                {
                    if (last)
                    {
                        matched = true;
                        return false;
                    }
                    continuing.push_back(position + 1);
                }
                return true;
            };

            if (k == 1)
            {
                PositionsCursor first_term = open(0, i);
                while (step(first_term.value()) && first_term.advance())
                {
                }
            }
            else
            {
                for (UInt32 position : chain)
                {
                    if (!step(position))
                        break;
                }
            }

            if (last || continuing.empty())
                break;

            chain = continuing;
            buffer_index ^= 1;
        }

        if (matched)
            matching.push_back(candidates[i]);
    }
}

TextIndexPhraseSearchStats::~TextIndexPhraseSearchStats()
{
    ProfileEvents::increment(ProfileEvents::TextIndexPhraseCandidates, candidates);
    ProfileEvents::increment(ProfileEvents::TextIndexPhraseCandidatesMicroseconds, candidates_us);
    ProfileEvents::increment(ProfileEvents::TextIndexPositionsDecodeMicroseconds, directory_us + decode_us);
    ProfileEvents::increment(ProfileEvents::TextIndexPhraseMatchMicroseconds, match_us);
    ProfileEvents::increment(ProfileEvents::TextIndexPositionsBlocksRead, ranges_read);
    ProfileEvents::increment(ProfileEvents::TextIndexPositionsBlocksTotal, blocks_total);
    ProfileEvents::increment(ProfileEvents::TextIndexPositionsBytesRead, bytes_read);
}

TextIndexPhraseChunkMatcher::TextIndexPhraseChunkMatcher(
    MergeTreeReaderStream & stream_,
    const std::vector<TextIndexBlockedPositionsCodec::Directory> & dirs_,
    const std::vector<size_t> & term_to_unique_,
    TextIndexPhraseSearchStats & stats_)
    : stream(stream_)
    , data_buffer(*stream_.getDataBuffer())
    , dirs(dirs_)
    , term_to_unique(term_to_unique_)
    , stats(stats_)
    , bounds(dirs_.size())
    , lanes(dirs_.size())
    , scratches(dirs_.size())
    , parsed_blocks(dirs_.size(), std::numeric_limits<size_t>::max())
{
}

void TextIndexPhraseChunkMatcher::match(
    std::span<const UInt32> candidates,
    const std::vector<std::span<const UInt64>> & ranks,
    PaddedPODArray<UInt32> & matching)
{
    Stopwatch decode_watch;
    for (size_t u = 0; u < dirs.size(); ++u)
        decodeToken(u, ranks[u]);
    stats.decode_us += decode_watch.elapsedMicroseconds();

    Stopwatch match_watch;
    TextIndexPhraseSearch::matchCandidatePositions(candidates, bounds, lanes, term_to_unique, matching);
    stats.match_us += match_watch.elapsedMicroseconds();
}

void TextIndexPhraseChunkMatcher::decodeToken(size_t u, std::span<const UInt64> ranks)
{
    const auto & dir = dirs[u];
    auto & token_bounds = bounds[u];
    auto & lane = lanes[u];
    token_bounds.clear();
    token_bounds.reserve(2 * ranks.size());
    lane.clear();

    size_t previous_read = std::numeric_limits<size_t>::max();
    for (size_t idx = 0; idx < ranks.size();)
    {
        const size_t block_idx = ranks[idx] / TextIndexBlockedPositionsCodec::BLOCK_SIZE;
        if (block_idx >= dir.numBlocks())
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Corrupt text index positions: rank {} is outside the token's {} blocks", ranks[idx], dir.numBlocks());

        if (block_idx != parsed_blocks[u])
        {
            const UInt64 block_bytes = dir.block_offsets[block_idx + 1] - dir.block_offsets[block_idx];
            if (dir.embedded_size != 0)
            {
                ReadBufferFromMemory in(dir.embedded.data() + dir.block_offsets[block_idx], block_bytes);
                TextIndexBlockedPositionsCodec::readBlock(in, dir, block_idx, scratches[u]);
            }
            else
            {
                if (previous_read == std::numeric_limits<size_t>::max() || block_idx != previous_read + 1)
                    stream.seekToMark({dir.block_offsets[block_idx], 0});
                TextIndexBlockedPositionsCodec::readBlock(data_buffer, dir, block_idx, scratches[u]);
                previous_read = block_idx;
                stats.bytes_read += block_bytes;
            }
            parsed_blocks[u] = block_idx;
            ++stats.ranges_read;
        }

        const auto & doc_offsets = scratches[u].doc_offsets;
        const auto & values = scratches[u].values;
        size_t group_end = idx;
        size_t needed = 0;
        do
        {
            const size_t local_rank = ranks[group_end] % TextIndexBlockedPositionsCodec::BLOCK_SIZE;
            needed += doc_offsets[local_rank + 1] - doc_offsets[local_rank];
            ++group_end;
        } while (group_end < ranks.size() && ranks[group_end] / TextIndexBlockedPositionsCodec::BLOCK_SIZE == block_idx);

        /// Copy the whole block for many candidates and only their positions for few, so the lane stays within 4x of what the chunk needs.
        if (4 * needed < doc_offsets.back())
        {
            for (; idx < group_end; ++idx)
            {
                const size_t local_rank = ranks[idx] % TextIndexBlockedPositionsCodec::BLOCK_SIZE;
                token_bounds.push_back(lane.size());
                lane.insert(values.begin() + doc_offsets[local_rank], values.begin() + doc_offsets[local_rank + 1]);
                token_bounds.push_back(lane.size());
            }
            continue;
        }

        const size_t lane_begin = lane.size();
        lane.insert(values.begin(), values.begin() + doc_offsets.back());
        for (; idx < group_end; ++idx)
        {
            const size_t local_rank = ranks[idx] % TextIndexBlockedPositionsCodec::BLOCK_SIZE;
            token_bounds.push_back(lane_begin + doc_offsets[local_rank]);
            token_bounds.push_back(lane_begin + doc_offsets[local_rank + 1]);
        }
    }
}

std::optional<TextIndexPhraseTokens> TextIndexPhraseTokens::resolve(
    const TokenToPostingsInfosMap & all_token_infos, const VectorWithMemoryTracking<String> & phrase_tokens)
{
    TextIndexPhraseTokens phrase;
    phrase.term_to_unique.reserve(phrase_tokens.size());
    for (const auto & token : phrase_tokens)
    {
        auto it = all_token_infos.find(token);
        if (it == all_token_infos.end() || !(it->second->header & PostingsSerialization::Flags::HasPositions))
            return {};

        size_t unique_idx = 0;
        while (unique_idx < phrase.unique_tokens.size() && phrase.unique_tokens[unique_idx] != token)
            ++unique_idx;
        if (unique_idx == phrase.unique_tokens.size())
        {
            phrase.unique_tokens.emplace_back(it->first);
            phrase.unique_infos.push_back(it->second.get());
        }
        phrase.term_to_unique.push_back(unique_idx);
    }
    return phrase;
}

namespace
{

TextIndexBlockedPositionsCodec::Directory readPositionsDirectory(
    MergeTreeReaderStream & stream, const TokenPostingsInfo & token_info, UInt64 expected_num_docs)
{
    if (token_info.header & PostingsSerialization::Flags::EmbeddedPositions)
    {
        ReadBufferFromMemory in(token_info.embedded_positions.data(), token_info.position_bytes);
        auto directory = TextIndexBlockedPositionsCodec::readDirectory(in, 0, expected_num_docs, token_info.position_bytes);
        directory.embedded = token_info.embedded_positions;
        directory.embedded_size = token_info.position_bytes;
        return directory;
    }

    /// Checked before seeking: an offset outside the stream would leave the buffer out of range.
    validateTokenPositions(token_info, stream.getFileSize());
    stream.seekToMark({token_info.position_offset, 0});
    return TextIndexBlockedPositionsCodec::readDirectory(
        *stream.getDataBuffer(), token_info.position_offset, expected_num_docs, token_info.position_bytes);
}

/// Reads the directories of the unique tokens in their order, while the next stored ones are prefetched on more streams.
std::vector<TextIndexBlockedPositionsCodec::Directory> readPositionsDirectories(
    const TextIndexPhraseTokens & phrase, const std::vector<TextIndexPostingsRankCursor> & cursors, const TextIndexPhraseSources & sources)
{
    const size_t num_tokens = phrase.unique_infos.size();

    /// Checked before any prefetch: an offset outside the stream would leave the buffer out of range.
    std::vector<UInt64> stored_offsets;
    for (const auto * token_info : phrase.unique_infos)
    {
        if (!(token_info->header & PostingsSerialization::Flags::EmbeddedPositions))
        {
            validateTokenPositions(*token_info, sources.positions_stream.getFileSize());
            stored_offsets.push_back(token_info->position_offset);
        }
    }

    IndexStreamsWindow window(
        sources.make_positions_stream,
        sources.make_positions_stream ? sources.max_parallel_reads : 1,
        sources.prefetch_budget,
        ProfileEvents::TextIndexPositionsPrefetches,
        sources.priority,
        sources.min_bytes_for_seek,
        &sources.positions_stream);

    std::vector<TextIndexBlockedPositionsCodec::Directory> directories(num_tokens);
    size_t next_stored = 0;

    for (size_t u = 0; u < num_tokens; ++u)
    {
        const auto & token_info = *phrase.unique_infos[u];
        MergeTreeReaderStream * stream = &sources.positions_stream;

        if (!(token_info.header & PostingsSerialization::Flags::EmbeddedPositions))
        {
            ++next_stored;
            std::vector<UInt64> upcoming(
                stored_offsets.begin() + next_stored,
                stored_offsets.begin() + std::min(stored_offsets.size(), next_stored + window.size() - 1));
            stream = &window.get(token_info.position_offset, upcoming);
        }

        directories[u] = readPositionsDirectory(*stream, token_info, cursors[u].numDocuments());
    }

    return directories;
}

/// One cursor per unique token. A list without a block index is read whole into a flat array, where a document's rank is its index.
std::vector<PostingListCursorPtr> makePhraseCursors(const TextIndexPhraseTokens & phrase, const TextIndexPhraseSources & sources)
{
    std::vector<PostingListCursorPtr> cursors;
    cursors.reserve(phrase.unique_tokens.size());
    for (size_t u = 0; u < phrase.unique_tokens.size(); ++u)
    {
        const auto & token = phrase.unique_tokens[u];
        const auto & token_info = *phrase.unique_infos[u];
        if (!(token_info.header & PostingsSerialization::Flags::HasBlockIndex))
        {
            auto read_postings = [&]
            {
                auto docs = std::make_shared<PaddedPODArray<UInt32>>();
                if (token_info.header & PostingsSerialization::Flags::EmbeddedPostings)
                {
                    docs->assign(token_info.embedded_postings.begin(), token_info.embedded_postings.end());
                    return docs;
                }

                std::unique_ptr<MergeTreeReaderStream> local_stream;
                MergeTreeReaderStream * stream = nullptr;
                if (auto it = sources.postings_streams.find(token); it != sources.postings_streams.end())
                    stream = it->second.get();
                else
                    stream = (local_stream = sources.make_postings_stream(token_info)).get();

                for (size_t segment_idx = 0; segment_idx < token_info.offsets.size(); ++segment_idx)
                {
                    stream->seekToMark({token_info.offsets[segment_idx], 0});
                    sources.postings_serialization.deserializeToArray(*stream->getDataBuffer(), token_info, segment_idx, *docs);
                }
                return docs;
            };

            /// A list larger than a raw one is decoded once and shared through the postings cache, e.g. by the slices of a part.
            PaddedPODArrayPtr docs;
            if ((token_info.header & PostingsSerialization::Flags::RawPostings) || !sources.postings_cache)
            {
                docs = read_postings();
            }
            else
            {
                auto key = TextIndexPostingsCache::hash(
                    sources.granule.getIndexIdForCaches(), token_info.offsets.front(), static_cast<UInt8>(TextIndexPostingsCacheKind::FlatList));
                auto cell = sources.postings_cache->getOrSet(
                    key, [&] { return std::make_shared<TextIndexPostingsCacheCell>(PaddedPODArrayPtr(read_postings())); });
                docs = std::get<PaddedPODArrayPtr>(cell->value);
            }
            cursors.push_back(std::make_shared<PostingListCursor>(std::move(docs)));
        }
        else
        {
            auto [it, inserted] = sources.postings_streams.try_emplace(token);
            if (inserted)
                it->second = sources.make_postings_stream(token_info);

            cursors.push_back(std::make_shared<PostingListCursor>(
                *it->second, token_info, sources.postings_cache, sources.granule.getIndexIdForCaches()));
        }
    }
    return cursors;
}

}

std::shared_ptr<TextIndexPhraseStream> TextIndexPhraseStream::create(const TextSearchQuery & search_query, const TextIndexPhraseSources & sources)
{
    auto stream = std::make_shared<TextIndexPhraseStream>();

    auto phrase = TextIndexPhraseTokens::resolve(sources.granule.getAnalyzer().getAllTokenInfos(), search_query.getPhraseTokens());
    if (!phrase)
        return stream;

    /// The header deserialization rejects any codec but Blocked, so the part's positions
    /// are always the blocked candidate-driven layout here.
    chassert(static_cast<TextIndexPositionCodec::Encoding>(sources.granule.getPositionsCodec()) == TextIndexPositionCodec::Encoding::BlockedPfor);
    ProfileEvents::increment(ProfileEvents::TextIndexPhraseSearches);
    ProfileEvents::increment(ProfileEvents::TextIndexPhraseCursorSearches);

    auto postings_cursors = makePhraseCursors(*phrase, sources);
    const size_t num_tokens = postings_cursors.size();

    std::vector<PostingListCursor *> leapfrog_cursors;
    leapfrog_cursors.reserve(num_tokens);
    std::ranges::transform(postings_cursors, std::back_inserter(leapfrog_cursors), [](const auto & cursor) { return cursor.get(); });

    std::vector<TextIndexPostingsRankCursor> cursors;
    cursors.reserve(num_tokens);
    for (size_t u = 0; u < num_tokens; ++u)
    {
        if (phrase->unique_infos[u]->header & PostingsSerialization::Flags::HasBlockIndex)
            cursors.emplace_back(std::move(postings_cursors[u]), *phrase->unique_infos[u]);
        else
            cursors.emplace_back(std::move(postings_cursors[u]));

        if (!cursors.back().valid())
            return stream;
    }

    if (phrase->term_to_unique.size() > 1)
    {
        /// The directory must hold as many documents as the cursor's checked posting list, which bounds every rank.
        Stopwatch directory_watch;
        stream->directories = readPositionsDirectories(*phrase, cursors, sources);
        for (const auto & directory : stream->directories)
            stream->stats.blocks_total += directory.numBlocks();
        stream->stats.directory_us = directory_watch.elapsedMicroseconds();
        sortCursorsForIntersection(leapfrog_cursors);
    }

    stream->term_to_unique = std::move(phrase->term_to_unique);
    stream->cursors = std::move(cursors);
    stream->leapfrog_cursors = std::move(leapfrog_cursors);
    stream->ranks.resize(num_tokens);
    stream->rank_spans.resize(num_tokens);
    stream->matcher.emplace(sources.positions_stream, stream->directories, stream->term_to_unique, stream->stats);
    return stream;
}

void TextIndexPhraseStream::matchToken(UInt8 * out, size_t row_offset, size_t num_rows)
{
    next_row = row_offset + num_rows;
    if (!cursors.empty())
        leapfrog_cursors.front()->linearOr(out, row_offset, num_rows);
}

void TextIndexPhraseStream::match(size_t begin, size_t end, PaddedPODArray<UInt32> & matching)
{
    next_row = end;
    if (cursors.empty())
        return;

    Stopwatch watch;
    const UInt64 nested_before_us = stats.decode_us + stats.match_us;

    leapfrog_cursors.front()->advance(static_cast<UInt32>(begin));
    leapfrogIntersect(leapfrog_cursors, end, [&](UInt32 doc)
    {
        candidates.push_back(doc);
        for (size_t u = 0; u < cursors.size(); ++u)
            ranks[u].push_back(cursors[u].rank());
        ++stats.candidates;

        if (candidates.size() == TextIndexPhraseChunkMatcher::CHUNK)
            matchCandidates(matching);
    });
    matchCandidates(matching);

    const UInt64 nested_us = stats.decode_us + stats.match_us - nested_before_us;
    const UInt64 elapsed_us = watch.elapsedMicroseconds();
    stats.candidates_us += elapsed_us > nested_us ? elapsed_us - nested_us : 0;
}

void TextIndexPhraseStream::matchCandidates(PaddedPODArray<UInt32> & matching)
{
    if (candidates.empty())
        return;

    for (size_t u = 0; u < cursors.size(); ++u)
        rank_spans[u] = std::span<const UInt64>(ranks[u].data(), ranks[u].size());

    matcher->match(std::span<const UInt32>(candidates.data(), candidates.size()), rank_spans, matching);
    candidates.clear();

    for (auto & token_ranks : ranks)
        token_ranks.clear();
}

PaddedPODArrayPtr getTextIndexPhraseChunk(
    TextIndexPostingsCache & postings_cache,
    const String & index_id_for_caches,
    const TextSearchQuery & search_query,
    size_t chunk_begin,
    const std::function<TextIndexPhraseStream &()> & get_stream)
{
    constexpr size_t chunk_rows = TextIndexPhraseChunkMatcher::PHRASE_CACHE_CHUNK_ROWS;
    auto key = TextIndexPostingsCache::hash(
        index_id_for_caches, search_query.getHash(), UInt64{chunk_begin}, static_cast<UInt8>(TextIndexPostingsCacheKind::Phrase));

    auto cell = postings_cache.getOrSet(key, [&]
    {
        auto matching = std::make_shared<PaddedPODArray<UInt32>>();
        get_stream().match(chunk_begin, chunk_begin + chunk_rows, *matching);
        matching->shrink_to_fit();
        return std::make_shared<TextIndexPostingsCacheCell>(PaddedPODArrayPtr(std::move(matching)));
    });

    return std::get<PaddedPODArrayPtr>(cell->value);
}

std::unique_ptr<MergeTreeReaderStream> makeTextIndexPositionsStream(
    const IMergeTreeIndex & index,
    const MergeTreeIndexFormat & index_format,
    const IMergeTreeDataPartInfoForReader & part_info,
    const MergeTreeReaderSettings & settings)
{
    if (index_format.version != 2)
        return nullptr;

    const auto positions_substream = std::ranges::find_if(
        index_format.substreams,
        [](const auto & substream) { return substream.type == MergeTreeIndexSubstream::Type::TextIndexPositions; });

    if (positions_substream == index_format.substreams.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Text index format V2 has no positions substream for index `{}`", index.index.name);

    /// use_page_cache_lookahead: positions are read in token order, not in file order.
    /// The file is opened by the first read, so a reader without a phrase search does not open it.
    return makeTextIndexInputStream(
        part_info,
        index.getFileName(),
        *positions_substream,
        settings,
        /*expected_buffer_size=*/ std::nullopt,
        /*use_page_cache_lookahead=*/ false);
}

}
