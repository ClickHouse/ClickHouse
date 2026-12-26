#pragma once

#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeIndexGranularity.h>
#include <Storages/MergeTree/MergeProjectionsIndexesTask.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/TextIndexPositionCodec.h>
#include <Storages/MergeTree/TextIndexBlockedPositionsCodec.h>
#include <Storages/MergeTree/MergedPartOffsets.h>
#include <Storages/MergeTree/TextIndexSegment.h>
#include <Core/SortCursor.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Processors/ISimpleTransform.h>

#include <optional>
#include <span>

namespace DB
{

/// Transform that builds text indexes and periodically flushes their segments
/// into temporary storage, when amount of accumulated data reaches some threshold.
/// Used for materialization of text indexes.
class BuildTextIndexTransform final : public ISimpleTransform
{
public:
    BuildTextIndexTransform(
        SharedHeader header,
        String index_file_prefix_,
        std::vector<MergeTreeIndexPtr> indexes_,
        MutableDataPartStoragePtr temporary_storage_,
        MergeTreeWriterSettings writer_settings_,
        CompressionCodecPtr default_codec_,
        String marks_file_extension_,
        MergeTreeSettingsPtr storage_settings_);

    String getName() const override { return "BuildTextIndexTransform"; }

    IProcessor::Status prepare() override;
    void transform(Chunk & chunk) override;

    void aggregate(const Block & block);
    void finalize();

    /// Returns all segments created by this transform for the given index and part.
    std::vector<TextIndexSegment> getSegments(const String & index_name, size_t part_idx) const;
    const std::vector<MergeTreeIndexPtr> & getIndexes() const { return indexes; }
    bool hasIndex(const String & index_name) const { return index_position_by_name.contains(index_name); }

private:
    /// Resets current index granule and flush a segment
    /// of the text index to the temporary storage.
    void writeTemporarySegment(size_t i);

    String index_file_prefix;
    std::vector<MergeTreeIndexPtr> indexes;
    std::unordered_map<String, size_t> index_position_by_name;
    MergeTreeIndexAggregators aggregators;
    MutableDataPartStoragePtr temporary_storage;
    MergeTreeWriterSettings writer_settings;
    CompressionCodecPtr default_codec;
    String marks_file_extension;
    MergeTreeSettingsPtr storage_settings;

    /// Number of rows in blocks processed by the transform.
    size_t num_processed_rows = 0;
    /// Number of flushed segments for each index.
    std::vector<size_t> segment_numbers;
    /// Estimated memory retained by each index builder.
    std::vector<size_t> estimated_allocated_bytes;
    size_t max_processed_tokens;
    size_t max_allocated_bytes;
};

/// Task that merges text indexes from data parts,
/// or temporary segments of text indexes.
/// Task can recalcute row numbers in the source
/// posting to row numbers in the resulting part.
/// The mapping from old part offsets to the new part offsets is built
/// during the merge of data parts and can be optionally passed to this task.
/// Currently merges all segments in one stage
/// TODO: Implement multi-stage merge to reduce the memory usage.
class MergeTextIndexesTask : public MergeProjectionsIndexesTask
{
public:
    MergeTextIndexesTask(
        std::vector<TextIndexSegment> segments,
        MergeTreeMutableDataPartPtr new_data_part_,
        MergeTreeIndexGranularityPtr index_granularity_,
        size_t num_rows_,
        MergeTreeIndexPtr index_ptr_,
        MergedPartOffsetsPtr merged_part_offsets_,
        const MergeTreeReaderSettings & reader_settings_,
        const MergeTreeWriterSettings & writer_settings_,
        bool need_fsync_);

    ~MergeTextIndexesTask() noexcept override;

    bool executeStep() override;
    void cancel() noexcept override;

    MutableDataPartsVector extractTemporaryParts() override { return {}; }
    void addToChecksums(MergeTreeDataPartChecksums & checksums) override;

private:
    void finalize();
    void cancelImpl() noexcept;
    [[nodiscard]] Block getHeader() const;
    void initializeTokensQueue();

    /// Cursor over the single String sort column with statically dispatched comparisons.
    using TokenSortCursor = SpecializedSingleColumnSortCursor<ColumnString>;

    /// Returns true if the given cursor points to a new token.
    [[nodiscard]] bool isNewToken(const TokenSortCursor & cursor) const;
    /// Reads the next dictionary block for the given source index.
    void readDictionaryBlock(size_t source_num);
    /// Builds the merged per-row document lengths and the per-part BM25 collection statistics once,
    /// before token iteration. Only called on the scoring path.
    void buildDocLengthsAndStats();
    /// Throws CORRUPTED_DATA if the sorted row ids do not fit into the rows of the part; no-op without merged part offsets.
    void checkRowIdsInPart(std::span<const UInt32> row_ids, size_t part_index) const;

    /// One source's posting list metadata for the current token; postings are decoded lazily on flush.
    struct TokenSource
    {
        size_t source_num{};
        TokenPostingsInfo info;
    };

    /// Cursor over the sorted (remapped) row ids of one source, one decoded segment at a time.
    struct PostingsMergeCursor;

    /// Checks and adjusts in place the just decoded row ids of the cursor; no-op without merged part offsets.
    /// Row ids of the rows dropped by the merge are removed.
    void adjustPartOffsets(PostingsMergeCursor & cursor);

    /// A merge queue that streams the row ids of several postings cursors in the globally sorted order.
    class PostingsMergeQueue;

    /// Re-encodes the positions of the current token's sources in the merged posting order.
    class PositionsMerge;

    /// Points the cursor at a source and decodes its first postings.
    void initPostingsCursor(PostingsMergeCursor & cursor, const TokenSource & source);
    /// Decodes one posting list segment of the source into the row ids (in pre-remap order) and,
    /// on the scoring path, into the exact per-row weights (1 for every row if the source stores none).
    void readPostingsSegment(const TokenSource & source, size_t segment_idx, PaddedPODArray<UInt32> & row_ids, PaddedPODArray<UInt32> & weights);
    /// Decodes the source's next segment; returns false when the source is exhausted.
    bool advancePostingsCursor(PostingsMergeCursor & cursor);

    /// Merges the postings of current_token_sources and passes sorted non-empty chunks of row ids to the sink in the globally sorted order.
    /// Every chunk but the last holds a multiple of IPostingListEncoder::append_granularity row ids, as the posting list encoder requires.
    /// On the scoring path every chunk comes with the per-row weights parallel to its row ids, otherwise with an empty span.
    /// If the token has positions, they are re-encoded by positions_merge in the same order.
    template <typename Sink> void mergePostings(Sink && sink);

    /// Merges the postings of the current token and writes them as raw or encoded postings, depending on the merged cardinality.
    /// The resulting posting list is empty if the merge drops all rows of the token.
    TokenPostingsInfo flushPostings(MergeTreeIndexWriterStream & postings_stream, size_t total_cardinality);

    void flushPostingList();
    void flushDictionaryBlock();

    std::vector<TextIndexSegment> segments;
    MergeTreeMutableDataPartPtr new_data_part;
    /// Granularity of the part being written, taken from its writer: the part itself gets it only on finalize.
    MergeTreeIndexGranularityPtr index_granularity;
    size_t num_rows;
    MergeTreeIndexPtr index_ptr;
    MergeTreeIndexTextParams params;

    /// If not null, posting list values must be recalculated using merged offsets.
    MergedPartOffsetsPtr merged_part_offsets;
    MergeTreeWriterSettings writer_settings;

    /// Whether to fsync the produced index files in finalize
    bool need_fsync;

    size_t step_time_ms;

    std::vector<MergeTreeIndexInputStreams> input_streams;
    std::vector<std::unique_ptr<MergeTreeIndexReaderStream>> input_streams_holders;

    MergeTreeIndexOutputStreams output_streams;
    std::vector<std::unique_ptr<MergeTreeIndexWriterStream>> output_streams_holders;

    SortCursorImpls tokens_cursors;
    std::vector<DictionaryBlock> inputs;
    SortingQueueBatch<TokenSortCursor> tokens_queue;
    /// Tokens accumulated for the current dictionary block.
    MutableColumnPtr output_tokens;
    /// Tokens infos accumulated for the current dictionary block.
    std::vector<TokenPostingsInfo> output_infos;

    /// Sources of the current token's postings, one per input part or segment.
    std::vector<TokenSource> current_token_sources;
    /// Merges the postings cursors of the current token; drained by every mergePostings call.
    std::unique_ptr<PostingsMergeQueue> postings_queue;
    std::unique_ptr<PositionsMerge> positions_merge;

    /// Number of the current token's row ids that belong to rows dropped by the merge.
    size_t num_dropped_row_ids = 0;
    /// Number of the current token's block ids of a coarse index that two temporary segments both hold:
    /// a segment of `BuildTextIndexTransform` may end in the middle of a block.
    size_t num_duplicate_row_ids = 0;

    /// Sparse index accumulated for the task. Flushed only once in the end of the task.
    MutableColumnPtr sparse_index_tokens;
    MutableColumnPtr sparse_index_offsets;

    /// Deserializer for the merged output part, using the destination codec resolved from the index definition.
    PostingsSerialization postings_serialization;
    /// Per-source deserializers, each using the codec read from that source part's own header.
    std::vector<PostingsSerialization> source_postings_serializations;

    bool is_initialized = false;

    /// BM25 scoring state.
    /// Merged per-row `SmallFloat` document-length bytes, indexed by global merged row id.
    PaddedPODArray<UInt8> merged_doc_lengths;
    /// Total sum of the merged per-row document lengths.
    UInt64 merged_sum_doc_length = 0;
};

using MergeTextIndexesTaskPtr = std::unique_ptr<MergeTextIndexesTask>;

MutableDataPartStoragePtr createTemporaryTextIndexStorage(const DiskPtr & disk, const String & part_relative_path);

/// Opens a substream of a text index.
/// If `expected_buffer_size` is set, the read buffer of the dictionary, postings or positions is limited to it.
/// Callers that use `seekToMark` out of file order (e.g. by token cardinality) must pass
/// `use_page_cache_lookahead = false`, so the page cache looks ahead by one block instead of
/// abandoning a wider request.
std::unique_ptr<MergeTreeReaderStream> makeTextIndexInputStream(
    const IMergeTreeDataPartInfoForReader & data_part_info,
    const String & index_file_name,
    const MergeTreeIndexSubstream & substream,
    const MergeTreeReaderSettings & reader_settings,
    std::optional<size_t> expected_buffer_size,
    bool use_page_cache_lookahead = true);

/// For a caller with no part: the index merge reads segments from a temporary storage.
std::unique_ptr<MergeTreeReaderStream> makeTextIndexInputStream(
    DataPartStoragePtr data_part_storage,
    const String & index_file_name,
    const MergeTreeIndexSubstream & substream,
    const MergeTreeReaderSettings & reader_settings,
    std::optional<size_t> expected_buffer_size,
    bool use_page_cache_lookahead = true);

/// Opens a stream of one token's posting list, which reads no further than the start of the next one in its dictionary block if known.
std::unique_ptr<MergeTreeReaderStream> makeTextIndexPostingsStream(
    const IMergeTreeDataPartInfoForReader & data_part_info,
    const String & index_file_name,
    const MergeTreeIndexSubstream & substream,
    const MergeTreeReaderSettings & reader_settings,
    const TokenPostingsInfo & token_info);

/// Estimates the read buffer size for the posting list of a token based on max estimated segment size.
size_t estimatePostingListBufferSize(const TokenPostingsInfo & token_info);

}
