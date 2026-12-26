#pragma once
#include <Storages/MergeTree/IMergeTreeReader.h>
#include <Storages/MergeTree/MergeTreeIndexReader.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/MergeTreeReadTask.h>
#include <Storages/MergeTree/PostingListCursor.h>
#include <Storages/MergeTree/TextIndexPositionCodec.h>
#include <Storages/MergeTree/TextIndexBlockedPositionsCodec.h>
#include <Storages/MergeTree/TextIndexCache.h>
#include <Storages/MergeTree/TextIndexPhraseSearch.h>
#include <Interpreters/ExpressionActions.h>

#include <Common/AbslFlatHashMap.h>
#include <Common/AbslBTreeMap.h>
#include <roaring/roaring.hh>

namespace DB
{

class TextIndexAnalyzer;
class MergeTreeIndexConditionText;

using PostingsBlocksMap = AbslFlatHashMap<std::string_view, AbslBTreeMap<size_t, PostingListPtr>>;

/// A part of "direct read from text index" optimization.
/// This reader fills virtual columns for text search filters
/// which were replaced from the text search functions using
/// the posting lists read from the index.
///
/// E.g. `__text_index_<name>_hasToken` column created for `hasToken` function.
class MergeTreeReaderTextIndex : public IMergeTreeReader
{
public:
    MergeTreeReaderTextIndex(
        const IMergeTreeReader * main_reader_,
        IndexReadTask index_read_task_,
        const NamesAndTypesList & columns_,
        MergeTreeIndexGranulePtr index_granule_);

    size_t readRows(
        size_t from_mark,
        size_t current_range_last_mark,
        bool continue_reading,
        size_t max_rows_to_read,
        MutableColumns & res_columns, Columns & shared_columns) override;

    /// The virtual columns are resolved from per-mark posting lists addressed
    /// by absolute row number, so a read may start or stop inside a mark.
    [[nodiscard]] bool canReadIncompleteGranules() const override { return can_read_incomplete_granules; }

    /// Only the columns `fallback_reader` reads: the posting lists are not counted.
    void registerReadRanges() override
    {
        if (fallback_reader)
            fallback_reader->registerReadRanges();
    }

    void setReadRangesRegistry(ReadRangesRegistryPtr registry) override
    {
        if (fallback_reader)
            fallback_reader->setReadRangesRegistry(registry);
        IMergeTreeReader::setReadRangesRegistry(std::move(registry));
    }

    void updateAllMarkRanges(const MarkRanges & ranges) override;
    void updateReadRequestMap(MarkRangesPtr request_map) override;

    /// Sets a pre-computed granule from the skip index reader (Path 2: use_skip_indexes_on_data_read = 1).
    /// Looks up its own index name in the map. A read task also calls it for a reader that it took over from
    /// the previous task: the granule that the reader already holds leaves the state of the reader as it is.
    void setPrecomputedGranule(const IndexGranulesMap & granules);

private:
    void setIndexGranule(MergeTreeIndexGranulePtr index_granule);
    /// Builds the fallback path on the first call, when a virtual column first needs it.
    void initializeFallbackReader();
    void createEmptyColumns(MutableColumns & columns, size_t max_rows_to_read) const;
    /// Opens the postings stream of one token, with the buffer sized to the token's largest segment.
    [[nodiscard]] std::unique_ptr<MergeTreeReaderStream> makePostingsStream(const TokenPostingsInfo & token_info) const;
    /// The postings stream of a token, opened on first use and kept in `postings_streams`.
    MergeTreeReaderStream & getPostingsStream(std::string_view token, const TokenPostingsInfo & token_info);

    /// Returns combined postings per column for the given mark, clipped to `slice_range`
    /// (the actual read window, which may be narrower than the mark on partial-mark reads).
    std::vector<PostingList> buildPostingsForMark(size_t mark, const RowsRange & slice_range);
    /// Returns combined posting list for a single query by taking the prebuilt
    /// postings from the analyzer and reading large postings blocks as needed.
    PostingList buildPostingsForQuery(
        size_t column_idx,
        const TextSearchQuery & query,
        const TextIndexAnalyzer & analyzer,
        const RowsRange & range,
        PostingList & range_posting,
        bool granule_in_one_container);
    /// Intersects `folded_postings` (all rows if null) with the large tokens in `range`, which lies in one Roaring container.
    PostingList intersectPostingsInContainer(
        size_t column_idx,
        const TextIndexAnalyzer & analyzer,
        const TokenToPostingsInfosMap & tokens,
        const PostingList * folded_postings,
        const RowsRange & range,
        const PostingList & range_posting);
    /// Reads and unions all posting list blocks for a large-posting token within the given range.
    std::vector<PostingListPtr> readPostingsBlocksForToken(std::string_view token, const TokenPostingsInfo & token_info, const RowsRange & range);
    /// Removes blocks with max value less than the given range.
    void cleanupPostingsBlocks(const RowsRange & range);
    /// Drops all cached cursors, keeping the per-column sizing.
    void resetCursors();

    [[nodiscard]] std::optional<RowsRange> getRowsRangeForMark(size_t mark) const;
    [[nodiscard]] MergeTreeDataPartPtr getDataPart() const;

    void readGranule();
    /// Sets per-column flags from the analyzer's verdict.
    void classifyVirtualColumns();
    void fillColumn(IColumn & column, const PostingList & postings, size_t row_offset, size_t num_rows);
    /// Returns the postings folded by the index analysis for the query of the column, if they answer it
    /// completely (no postings of the query are read per mark) and lazy mode is off, and nullptr otherwise.
    [[nodiscard]] const PostingList * getFoldedPostings(size_t column_idx) const;
    /// Fills rows [row_offset, row_offset + num_rows) from `postings` of the whole part.
    void fillColumnFromPostings(IColumn & column, const PostingList & postings, size_t row_offset, size_t num_rows);
    void fillColumnLazy(IColumn & column, size_t column_idx, size_t row_offset, size_t num_rows);

    /// Search of one column resolved once per part.
    struct ResolvedSearch
    {
        std::vector<PostingListCursor *> cursors;
        TextSearchMode mode = TextSearchMode::Any;
        TextIndexPostingsIntersectionAlgorithm intersection_algorithm = TextIndexPostingsIntersectionAlgorithm::Leapfrog;
    };

    /// Also creates the cursors of the column in `lazy_cursors`.
    ResolvedSearch resolveSearch(size_t column_idx);

    /// Evaluates a virtual column for an abandoned pattern query from the virtual column's
    /// default expression (the original search predicate) on the physical columns, for all rows of the block.
    /// Used when the dictionary scan was cut short and pattern tokens are incomplete.
    ColumnPtr evaluateFallback(const String & column_name, const Block & physical_block) const;

    PostingListCursorPtr makeLazyCursor(std::string_view token, const TokenPostingsInfo & token_info);

    /// Fills a phrase virtual column from positional data (.pos), matching only the rows of the window.
    void applyPostingsPhrase(IColumn & column, size_t column_idx, size_t row_offset, size_t num_rows);
    void initializePositionsFile();

    /// The column's phrase stream, able to match rows from `begin` on.
    TextIndexPhraseStream & getPhraseStream(size_t column_idx, size_t begin);

    using TextIndexGranulePtr = std::shared_ptr<const MergeTreeIndexGranuleText>;

    IndexReadTask index_read_task;
    bool can_read_incomplete_granules = false;
    std::shared_ptr<MergeTreeIndexConditionText> condition_text;
    std::vector<TextSearchQueryPtr> search_queries;
    TextIndexGranulePtr granule;
    PostingsBlocksMap postings_blocks;

    /// Fallback reader for the physical columns required by the fallback expressions.
    /// Used when the pattern dictionary scan is cut short.
    MergeTreeReaderPtr fallback_reader;
    bool fallback_initialized = false;
    /// Caches of the main reader, which `fallback_reader` reads through.
    UncompressedCache * main_uncompressed_cache = nullptr;
    ColumnsCache * main_columns_cache = nullptr;
    MarkCache * main_mark_cache = nullptr;
    /// Physical columns that fallback_reader reads (union across all fallback expressions).
    NamesAndTypesList fallback_columns_list;
    /// Per-virtual-column compiled expression of the original search predicate.
    /// Executed on the physical columns when use_fallback[i] is true.
    AbslFlatHashMap<String, ExpressionActionsPtr> fallback_expressions;
    /// Per-virtual-column flag: true if this column's query was abandoned during the scan
    /// and the predicate must be evaluated directly via fallback_expressions.
    std::vector<bool> use_fallback;
    /// A separate stream is created for each token to read postings blocks continuously without additional seeks.
    AbslFlatHashMap<std::string_view, std::unique_ptr<MergeTreeReaderStream>> postings_streams;

    /// The position data (.pos file), of which a stream is opened for each token of a phrase query. Empty if the part has no positions.
    std::optional<TextIndexPositionsFile> positions_file;

    /// Current row position used when continuing reads across multiple calls.
    size_t current_row = 0;
    size_t current_mark = 0;
    PaddedPODArray<UInt32> indices_buffer;
    const PostingList empty_postings;
    /// Per column of an `All` query: the intersection of the analyzer's postings with the blocks of the first, second, ...
    /// large token covering the last rows read, restricted to the Roaring container starting at `window_begin`.
    struct IntersectionStep
    {
        UInt32 window_begin = 0;
        std::vector<PostingListPtr> blocks;
        PostingListPtr postings;
    };
    std::vector<std::vector<IntersectionStep>> intersection_steps;

    bool is_initialized = false;
    /// Virtual columns that are always true.
    std::vector<bool> is_always_true;
    std::unique_ptr<MergeTreeIndexDeserializationState> deserialization_state;
    std::optional<PostingsSerialization> postings_serialization;

    /// Requested in the constructor; enabled per granule in `setIndexGranule` after checking the
    /// sparse-index header and confirming no virtual column carries pattern predicates.
    bool lazy_mode_requested = false;
    bool use_lazy_mode = false;
    TextIndexPostingsIntersectionAlgorithm intersection_algorithm = TextIndexPostingsIntersectionAlgorithm::Auto;

    /// Owns the cursors of `resolved_searches`. Cursors are forward-only and hold mutable segment/block
    /// position, so each column gets its own. Dropped on granule reload and on backward `readRows` jumps.
    std::vector<PostingListCursorPtr> lazy_cursors;

    /// Per-column `ResolvedSearch`, built on the first granule. Dropped together with `lazy_cursors`.
    std::vector<std::optional<ResolvedSearch>> resolved_searches;

    /// Per-column phrase search, built on the first window. Dropped together with `lazy_cursors`.
    std::vector<std::shared_ptr<TextIndexPhraseStream>> phrase_streams;

    /// Per-column phrase result of the last chunk, so the postings cache is looked up once per chunk.
    struct PhraseChunk
    {
        size_t begin = 0;
        PODArrayPtr matching;
    };
    std::vector<PhraseChunk> phrase_chunks;

    /// Counters of the lazy intersections, added to the profile events when the reader is destroyed.
    LazyPostingsStats lazy_postings_stats;
};

MergeTreeReaderPtr createMergeTreeReaderTextIndex(
    const IMergeTreeReader * main_reader,
    const IndexReadTask & index_read_task,
    const NamesAndTypesList & columns_to_read,
    MergeTreeIndexGranulePtr index_granule);

}
