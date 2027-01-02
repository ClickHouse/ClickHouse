#pragma once

#include <Columns/IColumn.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Core/BlockMissingValues.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/Chunk.h>
#include <Processors/Formats/Impl/Parquet/Decoding.h>
#include <Processors/Formats/Impl/Parquet/Prefetcher.h>
#include <Processors/Formats/Impl/Parquet/ReadCommon.h>
#include <Processors/Formats/Impl/Parquet/ThriftUtil.h>
#include <Processors/QueryPlan/AdaptivePrewhereStepOrder.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Common/StringValueFilter.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <optional>
#include <variant>
#include <base/sanitizer_defs.h>

namespace DB
{
class Block;
struct PrewhereInfo;
using PrewhereInfoPtr = std::shared_ptr<PrewhereInfo>;
}

namespace DB::Parquet
{

namespace VariantReader
{
    struct MetadataState;
    struct SourceState;
}

// TODO [parquet]:
//  * support newer parquet versions: https://github.com/apache/parquet-format/blob/master/CHANGES.md
//  * add comments everywhere
//  * progress indication and estimating bytes to read; allow negative total_bytes_to_read?
//  * check if prewhere works with datalakes
//  * remember to test these:
//     - looking for NaN using min/max indices; try it with merge tree too
//  * compare the two-step scheduling (see ReadManager::Stage) with a simpler strategy: no queues, worker threads
//    choosing the column with least <row group idx, subgroup idx> among runnable ones, one total memory budget;
//    is its memory locality worse? can it be supported as a special case?

/// Components of this parquet reader implementation:
///  * Prefetcher is responsible for coalescing nearby short reads into bigger reads.
///    It needs to know an approximate set of all needed ranges in advance, which we can produce
///    from parquet file metadata.
///  * FormatParserSharedResources can be shared across multiple parquet file readers belonging
///    to the same query, e.g. when doing `SELECT * FROM url('.../part_{0..999}.parquet')`.
///    Splits the memory and thread count budgets among the readers. Important because we want to
///    use much more memory per reader when reading one file than when reading 100 files in parallel.
///  * SchemaConverter traverses parquet schema tree and figures out which primitive columns to read,
///    how to assemble them into compound columns (e.g. arrays or tuples), and what typecasts are
///    needed.
///  * Decoding.{h,cpp} implement parsing of all the parquet data encodings.
///  * Reader implements decoding, filtering, and assembling primitive columns into final columns.
///    Doesn't have a clean API, needs to be micromanaged by ReadManager (to minimize boilerplate and
///    distractions in Reader, which is the most complex part).
///  * ReadManager drives the Reader. Responsible for scheduling work to threads, thread safety,
///    limiting memory usage, and delivering output.

/// Column chunks of one file, parsed by any of the readers that read parts of this file at the same time
/// (see `ParquetBucketSplitter::splitForParallelReading` and `SharedFileFooter`). Each column is parsed only once and
/// kept in memory once, regardless of the number of readers, even without `ParquetMetadataCache`.
struct SharedFileColumnChunks
{
    std::mutex mutex;
    /// By Parquet column index, nullptr if not parsed yet. Protected by `mutex`.
    VectorWithMemoryTracking<FileColumnChunksPtr> column_chunks;

    /// Sorted offsets of all structures in the file, to find where a bloom filter without
    /// `bloom_filter_length` ends (see `Reader::initializePrefetches`). Built once by the first reader
    /// that needs it, the others wait for it. Protected by `bloom_filter_bounds_mutex`, which is
    /// taken before `mutex`.
    std::mutex bloom_filter_bounds_mutex;
    std::shared_ptr<const VectorWithMemoryTracking<size_t>> bloom_filter_bounds TSA_GUARDED_BY(bloom_filter_bounds_mutex);

    /// The row group index of the file (see `Reader::getFirstRows`, `Reader::getRowGroupStarts`), built once by the first
    /// reader that needs each part. Protected by `row_group_index_mutex`, never held together with `mutex`.
    std::mutex row_group_index_mutex;
    std::shared_ptr<const VectorWithMemoryTracking<size_t>> first_rows TSA_GUARDED_BY(row_group_index_mutex);
    std::shared_ptr<const VectorWithMemoryTracking<std::pair<UInt64, size_t>>> row_group_starts TSA_GUARDED_BY(row_group_index_mutex);
};
using SharedFileColumnChunksPtr = std::shared_ptr<SharedFileColumnChunks>;

/// The footer of one version of a file with its column chunks and row group index, shared by the readers of the
/// file that run on the server at the same time (see `ParquetMetadataCache::getOrSetSharedFooter`).
struct SharedFileFooter
{
    explicit SharedFileFooter(std::shared_ptr<const FileFooter> footer_);

    const std::shared_ptr<const FileFooter> footer;
    const SharedFileColumnChunksPtr column_chunks;
};
using SharedFileFooterPtr = std::shared_ptr<const SharedFileFooter>;

struct RowGroupByteRange
{
    UInt64 offset = 0;
    UInt64 length = 0;
};

using RowGroupSelection = std::variant<std::monostate, UnorderedSetWithMemoryTracking<UInt64>, RowGroupByteRange>;

struct Reader
{
    /// Every parquet primitive column can be thought of as wrapped in zero or more levels of
    /// Nullable or Array types.
    /// Each level has a definition level number, and each Array level has a repetition level number,
    /// numbered from outer to inner. This struct describes one of these levels.
    /// Additionally, for convenience, we add a "root" LevelInfo with def = rep = 0, as if the whole
    /// column chunk is an Array of rows.
    /// E.g. Array(Nullable(Nullable(Array(Array(Nullable(Int64)))))) has `levels`:
    ///  +-----+-----+----------+
    ///  | def | rep | is_array |
    ///  +-----+-----+----------+
    ///  |  0  |  0  |  true    |  (fake root element for convenience)
    ///  |  1  |  1  |  true    |  (outermost Array)
    ///  |  2  |  1  |  false   |
    ///  |  3  |  1  |  false   |
    ///  |  4  |  2  |  true    |
    ///  |  5  |  3  |  true    |
    ///  |  6  |  3  |  false   |  (innermost Nullable)
    ///  +-----+-----+----------+
    ///
    /// All compound types reduce to this structure. E.g. Map is an array of 2-tuples, and array of
    /// tuples is a groups of parallel Array columns.
    ///
    /// ClickHouse doesn't support Nullable non-primitive columns, so we turn NULL arrays into
    /// empty arrays at decoding time. This transformation can be done just by modifying
    /// repetition/definition levels.
    ///
    /// For each primitive parquet column, we produce a primitive ClickHouse column (possibly Nullable)
    /// and offsets for each Array level. After decoding all primitive columns, we bundle them into
    /// compound columns as needed.
    struct LevelInfo
    {
        UInt8 def = 0; // equal to index in `levels`
        UInt8 rep = 0;
        /// If true, it's an Array level. If false, it's a Nullable level.
        /// Also true for the root level - the whole table can be seen as an array of rows.
        bool is_array = false;
    };

    /// Primitive (e.g. integer or string) parquet column that we need to read.
    /// Note that the resulting clickhouse column is not necessarily primitive, e.g. we may parse
    /// json or geoparquet column from parquet string column.
    struct PrimitiveColumnInfo
    {
        /// Primitive column index in parquet file. NOT index in primitive_columns array.
        size_t column_idx{};
        /// Index in parquet `schema` (in FileMetaData).
        size_t schema_idx{};
        /// Index of the top-level column that contains this primitive column.
        size_t idx_in_output_block = UINT64_MAX;
        VectorWithMemoryTracking<size_t> dependent_output_idxs_in_block;
        String name; // possibly mapped by ColumnMapper (e.g. using iceberg metadata)
        PageDecoderInfo decoder;

        DataTypePtr decoded_type; // what decoder outputs, not Nullable
        DataTypePtr output_type; // maybe Nullable
        DataTypePtr low_cardinality_dictionary_type; // set when `decoded_type` is `LowCardinality`

        /// The type the page decoders and `Dictionary` materialize *values* into. This is
        /// `decoded_type` with the `LowCardinality` wrapper (and the `Nullable` of its dictionary
        /// type) removed: `Dictionary` stores plain values and hands them to
        /// `Dictionary::insertIndexesIntoLowCardinalityColumn`, which assembles the
        /// `ColumnLowCardinality` itself. Passing the `LowCardinality` type to `Dictionary::decode`
        /// or materializing dictionary values into a column of it produces a `ColumnLowCardinality`
        /// where a plain column is expected.
        [[nodiscard]] DataTypePtr rawDecodedType() const;
        bool output_nullable = false;
        bool preserve_unexpanded_nullable = false;
        /// This leaf is inside a Tuple group that is requested as Nullable(Tuple(...)) and is
        /// eligible for it (the OPTIONAL group has no optional/nullable ancestor and an all-REQUIRED,
        /// non-array subtree). Then this leaf's definition-level null map is exactly the group's null
        /// map. We keep that null map (instead of throwing CANNOT_INSERT_NULL) and fill defaults at
        /// the null rows; the group null map is later used to wrap the assembled ColumnTuple in
        /// ColumnNullable. See OutputColumnInfo::nullable_group.
        bool group_nullable = false;
        /// The decoded type cannot be Nullable, but the requested type holds NULL itself (`Geometry`,
        /// `Dynamic`, `Variant`), so a NULL of the leaf itself is neither an error nor a missing value.
        bool output_holds_null = false;
        /// The leaf is a requested column itself (e.g. `t.g`), not a part of a requested tuple, so a NULL of
        /// an enclosing struct is a NULL of the leaf.
        bool is_requested_column = false;
        /// TODO [parquet]: Consider also adding output_low_cardinality to allow producing LowCardinality
        ///       column directly from parquet dictionary+indices. This is not straightforward
        ///       because ColumnLowCardinality requires values to be unique and the first value to
        ///       be default. So we'd need to validate uniqueness and add/move default value
        ///       (adjusting indices and dictionary).

        /// How to interpret repetition/definition levels.
        VectorWithMemoryTracking<LevelInfo> levels;
        /// Definition level of innermost array. I.e. max levels[i].def where levels[i].is_array.
        UInt8 max_array_def = 0;

        /// If nonzero, the column is read only for the sizes of its `levels_only_arrays` outermost
        /// arrays, and its values are not used. See SchemaConverter::addLevelsOnlyPrimitive.
        UInt8 levels_only_arrays = 0;

        bool use_bloom_filter = false;

        /// A single-column `KeyCondition` used for page-level pruning through the column index.
        struct ColumnIndexCondition
        {
            const KeyCondition * condition = nullptr;

            /// Index into `spatial_key_conditions` when this condition was extracted from a
            /// GeoParquet `covering.bbox` spatial predicate, `SIZE_MAX` otherwise. A NULL bbox
            /// means the row's spatial extent is unknown, so such a condition may prune a page
            /// only under the same four-column zero-nulls guarantee the row-group path requires
            /// (see `spatialBboxStatsHaveNoNulls`).
            size_t spatial_key_condition_idx = SIZE_MAX;

            /// The condition is a conjunct of `join_runtime_filter_key_condition`.
            bool from_join_runtime_filter = false;
        };

        /// Multiple conjunctive predicates on the same column (e.g. two `pointInPolygon` calls
        /// on the same geometry, or a regular WHERE condition plus a spatial one on the same bbox
        /// column) each contribute their own KeyCondition here; a page must pass all of them.
        VectorWithMemoryTracking<ColumnIndexCondition> column_index_conditions;
        /// For the planned order of the PREWHERE steps. A row subgroup uses `FileSteps::first_step_to_calculate` of its `file_steps`
        /// instead.
        size_t first_step_to_calculate = 0;
        /// The column and all the outputs that depend on it (`dependent_output_idxs_in_block`) are after
        /// `sample_block`, so it is read only for the row-level filter and PREWHERE.
        bool only_for_prewhere = false;

        /// A filter extracted from a substring search condition on this column in PREWHERE.
        /// String values that do not match it are decoded as empty strings (they are guaranteed
        /// to be filtered out by PREWHERE afterwards). See `StringValueFilter`.
        StringValueFilterPtr string_value_filter;

        bool used_by_key_condition = false;
        bool used_by_join_runtime_filter = false;
        bool is_spatial_bbox_column = false; // one of the four covering.bbox primitives

        /// The hashes to look up in the bloom filter (a subset of the query constants hashed for this
        /// column). Values from an `IN` set larger than `bloom_filter_max_set_size` are deliberately
        /// left out - such a set is still hashed for the exact dictionary filter (which reads no extra
        /// data per value), but probing the probabilistic bloom filter for it would read one filter
        /// block per value for little benefit. So this is empty exactly when the only query constants
        /// for the column come from such over-cap sets, in which case the bloom filter stays disabled
        /// for the column (see hash_many and initializePrefetches). It can hold hashes for some atoms
        /// while an over-cap `IN` on the same column contributes none, so the bloom filter still prunes
        /// row groups using the smaller atoms.
        VectorWithMemoryTracking<UInt64> bloom_filter_hashes;
        /// Number of condition atoms that probe this column's dictionary filter in one row group evaluation.
        size_t hash_filter_atoms = 0;

        PrimitiveColumnInfo() = default;
        PrimitiveColumnInfo(PrimitiveColumnInfo &&) = default;
        ~PrimitiveColumnInfo();
    };

    struct OutputColumnInfo
    {
        enum class SourceKind
        {
            None,
            ParsedObject,
            Variant,
            /// A subcolumn of the output column `source_idx`, which is formed in full first.
            OutputSubcolumn,
        };

        String name; // possibly mapped by ColumnMapper
        /// Range in primitive_columns.
        size_t primitive_start = 0;
        size_t primitive_end = 0;
        /// Exact primitive columns needed to form this output.
        /// Unlike `primitive_start`/`primitive_end`, this may include non-contiguous dependencies
        /// (for example shared `VARIANT` metadata used by a nested exact projection).
        VectorWithMemoryTracking<size_t> primitive_dependencies;
        DataTypePtr input_type; // make a column of this type from the nested columns...
        DataTypePtr output_type; // ... then castColumn it to this type, if `needs_cast`
        std::optional<size_t> idx_in_output_block;
        VectorWithMemoryTracking<size_t> nested_columns;
        bool is_primitive = false;
        /// Column not in the file, fill it with default values.
        bool is_missing_column = false;
        /// If set, the value of the missing column (the data lake default of a field absent from the file).
        std::optional<Field> missing_column_default;
        /// Not in the file but sized like an array of the file; set in block missing values so that its DEFAULT applies.
        bool report_as_missing = false;
        bool needs_cast = false; // if output_type is different from input_type
        SourceKind source_kind = SourceKind::None;
        size_t source_idx = UINT64_MAX;
        String source_subcolumn_name;
        bool variant_preserve_empty_typed_fields = false;

        /// If set, the assembled column (a ColumnTuple) is wrapped in ColumnNullable using the group
        /// null map reconstructed from the leaves' definition levels. Used to read a physically
        /// nullable parquet struct (OPTIONAL group) as Nullable(Tuple(...)). Only set when the group
        /// has no optional/nullable ancestor and an all-REQUIRED, non-array subtree, so every leaf's
        /// null map equals the group null map. `needs_cast` (if any) is applied after wrapping.
        bool nullable_group = false;

        /// If type is Array, this is the repetition level of that array.
        /// `rep - 1` is index in ColumnChunk::arrays_offsets.
        UInt8 rep = 0;

        size_t step_idx = 0;
    };

    struct ParsedObjectSourceInfo
    {
        size_t primitive_idx = UINT64_MAX;
        String storage_name;
        DataTypePtr parsed_object_type;
    };

    struct VariantSourceInfo
    {
        size_t metadata_primitive_idx = UINT64_MAX;
        size_t value_primitive_idx = UINT64_MAX;
        size_t typed_value_output_idx = UINT64_MAX;
        size_t state_slot_idx = UINT64_MAX;
        size_t metadata_state_slot_idx = UINT64_MAX;
        bool string_output_uses_json = true;
        bool typed_value_requires_parent_metadata_mapping = false;
        /// True when this source's rows live at a deeper repetition level than its `metadata`
        /// column, i.e. it is a nested `VARIANT` reusing an enclosing row's dictionary. Its rows
        /// then do not line up 1:1 with `MetadataState::metadata_by_row` and need a parent-row
        /// mapping (see `buildNestedMetadataByRow`).
        bool rows_deeper_than_metadata = false;
    };

    struct RowSet
    {
        size_t rows_total = 0;
        size_t rows_pass = 0;
        /// Can be empty if rows_pass is equal to 0 or rows_total.
        /// TODO [parquet]: Consider bitmask for faster range operations. See also: ColumnsCommon.h
        IColumnFilter filter;

        MemoryUsageToken memory;

        void clear(MemoryUsageDiff * diff)
        {
            filter = {};
            memory.reset(diff);
        }
    };

    struct BloomFilterBlock
    {
        size_t block_idx{};
        PrefetchHandle prefetch;
    };

    struct DataPage
    {
        const parq::PageLocation * meta;
        size_t end_row_idx = 0;
        PrefetchHandle prefetch {};
    };

    struct PageState
    {
        bool initialized = false;

        /// Due to the nature of rep/def levels, row numbering is a little weird here.
        /// Value at `value_idx - 1` has row index `next_row_idx - 1`.
        /// (That value may be in previous page.)
        /// (If we're at the start of the first page, next_row_idx = 0.)
        /// If value_idx is the start of a row (i.e. rep[value_idx] == 0) then value at value_idx
        /// has row index next_row_idx.
        /// In particular, if there are no arrays (max_rep == 0) then "row" and "value" mean the
        /// same thing, and `next_row_idx` is just the row index (numbered from the start of
        /// column chunk) corresponding to `value_idx` (numbered from the start of page).
        /// (Why not just have row_idx corresponding to value at value_idx? Because when we reach the
        ///  end of a page we don't know whether the first value of next page starts a new row or not.
        ///  At the end of a page we end up with value_idx == num_values, next_row_idx - last row of
        ///  this page. Then we start the next page with the same next_row_idx, and value_idx == 0.)
        size_t next_row_idx = 0;
        std::optional<size_t> end_row_idx;

        /// Points either into `decompressed` or into Prefetcher's memory (kept alive by
        /// PrefetchHandle in ColumnChunk::data_pages or data_pages_prefetch).
        /// Either way the data is padded for simd.
        std::span<const char> data;
        parq::Encoding::type encoding{};

        std::unique_ptr<PageDecoder> decoder;
        bool is_dictionary_encoded = false;

        /// If data_state is still compressed. We always decompress it before calling the decoder.
        /// Decompression is deferred a little to see if we can decompress directly into IColumn.
        parq::CompressionCodec::type codec{};
        size_t values_uncompressed_size = 0;

        /// Empty if the corresponding max rep/def level is 0.
        /// `def` can also be empty if there are no nulls, i.e. def[i] == max_def should be assumed.
        PaddedPODArray<UInt8> def;
        PaddedPODArray<UInt8> rep;

        size_t value_idx = 0;
        /// num_values is "Number of values, including NULLs". Aka number of definition levels.
        /// Number of actually encoded values is `num_values - num_nulls`, where num_nulls is count
        /// of def[i] < max_def. (Parquet "NULLs" include empty arrays.)
        size_t num_values = 0;

        PaddedPODArray<char> decompressed_buf;
        MutableColumnPtr indices_column; // if is_dictionary_encoded; ColumnUInt32
    };

    struct ColumnChunk
    {
        const parq::ColumnChunk * meta{};

        bool use_bloom_filter = false;
        bool use_dictionary_filter = false;
        bool use_column_index = false;
        bool need_null_map = false;
        /// The output column this primitive column belongs to is served from the columns cache in
        /// this row group, so its data is neither prefetched nor decoded.
        bool served_from_cache = false;
        /// The column is written to the columns cache, which makes the row group read in whole chunks
        /// unless they would take too much memory, but the length of its strings is not in the metadata.
        /// So its dictionary is decoded in the `Dictionary` stage, before the row group is split into
        /// row subgroups, to estimate the size of a chunk, see `intersectColumnIndexResultsAndInitSubgroups`.
        bool decode_dictionary_early = false;
        bool top_k_bound_from_dictionary = false;
        /// The `Dictionary` stage decodes the dictionary only for `top_k_bound_from_dictionary`.
        bool decode_dictionary_for_top_k = false;
        /// The `OffsetIndex` stage builds the page locations from the page headers, see `locatePagesFromHeaders`.
        bool locate_pages_from_headers = false;

        /// Prefetches.
        PrefetchHandle bloom_filter_header_prefetch;
        PrefetchHandle bloom_filter_data_prefetch;
        /// Length of bloom_filter_data_prefetch, i.e. how many bytes of bloom filter (header +
        /// bitset) the file claims to have. Upper bound if the file didn't say (see
        /// need_to_find_bloom_filter_lengths_the_hard_way).
        size_t bloom_filter_data_bytes = 0;
        PrefetchHandle dictionary_page_prefetch;
        PrefetchHandle top_k_dictionary_page_prefetch;
        PrefetchHandle column_index_prefetch;
        /// If not null, the column index is taken from it instead of `column_index_prefetch`.
        KeptOffsetIndexes::ColumnIndexPtr kept_column_index;
        PrefetchHandle offset_index_prefetch;
        PrefetchHandle data_pages_prefetch;
        size_t data_pages_bytes = 0;

        /// Smaller prefetches for parts of bloom_filter_data_prefetch that we actually need.
        VectorWithMemoryTracking<BloomFilterBlock> bloom_filter_blocks;

        /// Smaller prefetches for pages inside data_pages_prefetch that we actually need.
        /// Based on offset index.
        /// Empty if we're not using offset index and should use data_pages_prefetch instead.
        /// We preregister data_pages_prefetch in Prefetcher before we know page byte ranges,
        /// then split the range into smaller ranges if needed. If the whole data_pages_prefetch
        /// is small and very close to other ranges (e.g. if column data is right next to offset
        /// index), Prefetcher may read it incidentally; then the `pages` prefetch ranges won't
        /// do any additional reading and will just point into the already-read bigger range.
        VectorWithMemoryTracking<DataPage> data_pages;

        parq::BloomFilterHeader bloom_filter_header;
        parq::OffsetIndex offset_index;
        /// Dictionary page contents.
        /// May be loaded early if we decide to use it for filtering (instead of bloom filter).
        /// Otherwise, loaded just before the first dictionary-encoded data page (so if we end up
        /// skipping all dictionary-encoded data pages, we never read the dictionary).
        /// Note that older parquet writers may omit dictionary info in file metadata, so we don't
        /// necessarily know in advance whether the column chunk has a dictionary.
        Dictionary dictionary;
        /// When the dictionary is decoded on the pruning path (`Dictionary` stage),
        /// its decoded footprint is reserved live against the shared pruning-stage budget through this
        /// handle so it is visible to every row group pruning in parallel, not only after the batch
        /// flushes (see `PruningMemoryReservation`, `ReadManager::runTask` / `pruningMemoryReservation`,
        /// and `clearColumnChunk`, which releases `dictionary_reserved_bytes`). Both stay default /
        /// zero when the dictionary is decoded later on the throttled data-read path instead.
        PruningMemoryReservation dictionary_reservation;
        size_t dictionary_reserved_bytes = 0;
        /// All values of `dictionary` as a column of `decoded_type`; built by `getDictionaryValues`.
        ColumnPtr dictionary_values;

        VectorWithMemoryTracking<std::pair</*start*/ size_t, /*end*/ size_t>> row_ranges_after_column_index;

        PageState page;
        /// Offset from the start of `data_pages_prefetch`, if not using offset index (`data_pages` is empty).
        size_t next_page_offset = 0;
        size_t data_pages_idx = 0; // corresponding to `page`
        /// Index in data_pages up to which we checked which pages need to be read, after applying prewhere.
        size_t data_pages_prefetch_idx = 0;

        ReadStage stage{};
    };

    struct ColumnSubchunk
    {
        /// Primitive column.
        MutableColumnPtr column;

        MutableColumnPtr null_map;

        /// For a leaf of a physically-nullable struct read as Nullable(Tuple(...)) (see
        /// PrimitiveColumnInfo::group_nullable): the group's definition-level null map, moved here
        /// in decodePrimitiveColumn before any leaf-level Nullable wrapping can consume `null_map`.
        /// formOutputColumn reads it from the group's first leaf to wrap the assembled ColumnTuple
        /// in ColumnNullable. Kept separate from `null_map` so it survives even when the leaf itself
        /// is materialized as Nullable(...) (which moves `null_map` into the leaf's ColumnNullable).
        MutableColumnPtr group_null_map;

        /// If set, `column` is a `ColumnUInt32` of indexes into these values.
        ColumnPtr dictionary_values;

        /// If this primitive column is inside an array, this is the offsets for `ColumnArray`s at
        /// all nesting levels, from outer to inner. Index is repetition level - 1.
        /// Derived from parquet's repetition/definition levels. See comment on LevelInfo.
        /// ("Arrays offsets" is intentionally grammatically incorrect to emphasize that it's a
        ///  list of lists.)
        MutableColumns arrays_offsets;

        /// Covers `column`, `arrays_offsets`, and also RowSubgroup::output (data can be moved from
        /// the former to the latter).
        MemoryUsageToken column_and_offsets_memory;
    };

    struct OutputColumnState
    {
        std::atomic<size_t> primitive_columns_remaining {};

        /// Created in one of 3 ways:
        ///  * If it's a normal column that's read from the file, it's created when
        ///    primitive_columns_remaining reaches zero.
        ///  * If is_missing_column, it's created lazily either when delivering the block or when
        ///    running a prewhere expression that has this column as input.
        ///  * If the column is a prewhere output, it's assigned when running prewhere.
        ColumnPtr column;
    };

    struct FileSteps;

    struct RowSubgroup
    {
        /// Subgroup corresponds to range of rows [start_row_idx, start_row_idx + filter.rows_total)
        /// within the row group.
        /// Rows are numbered before any filtering, i.e. these row numbers are comparable to row
        /// numbers in offset index (PageLocation::first_row_index in DataPage).
        /// Subgroup row ranges are decided after inspecting column index but before prewhere.
        /// Subgroups don't necessarily cover all rows.
        size_t start_row_idx = 0;

        /// Initially `filter` is based only on column index, then it's updated after running prewhere.
        RowSet filter;
        /// `filter.rows_pass` before the filter steps (the TopN filter, the row-level filter and `PREWHERE`): the rows
        /// that are read, reported as read even if these steps filter them out (see
        /// `ReadManager::ReadResult::virtual_rows_read`). Fewer than `filter.rows_total` with lazy materialization,
        /// which reads only the requested rows.
        size_t rows_pass_before_prewhere = 0;

        VectorWithMemoryTracking<ColumnSubchunk> columns;
        BlockMissingValues block_missing_values;

        VectorWithMemoryTracking<OutputColumnState> output; // parallel to extended_sample_block, followed by prewhere_intermediates
        VectorWithMemoryTracking<ColumnPtr> formed_output_columns; // parallel to output_columns
        /// Parallel to `formed_output_columns`: whether the cached column was formed inside an
        /// `Array`, so it has one row per array element rather than per row of the subgroup.
        VectorWithMemoryTracking<UInt8> formed_output_columns_inside_array;
        VectorWithMemoryTracking<ColumnPtr> formed_parsed_object_source_columns; // parallel to parsed_object_sources
        VectorWithMemoryTracking<std::shared_ptr<VariantReader::MetadataState>> variant_metadata_states; // parallel to shared metadata state slots
        VectorWithMemoryTracking<std::shared_ptr<VariantReader::SourceState>> variant_source_states; // parallel to shared variant source state slots
        VectorWithMemoryTracking<size_t> variant_outputs_remaining; // parallel to shared variant source state slots

        /// Array offsets of the repeated levels that formOutputColumn is currently recursing
        /// through, outermost first. A nested shredded `VARIANT` value reuses its enclosing
        /// top-level row's `metadata` dictionary, so composing these levels maps one of its rows
        /// back to the top-level row that owns the dictionary. Entries point into offsets columns
        /// owned by the enclosing formOutputColumn frames and are valid only while they are alive.
        struct NestedArrayLevel
        {
            /// Repetition level of the array, see `OutputColumnInfo::rep`.
            size_t rep = 0;
            const IColumn::Offsets * offsets = nullptr;
        };
        VectorWithMemoryTracking<NestedArrayLevel> nested_array_offsets;
        /// Serializes forming the columns written to the columns cache in the decoding tasks of the row subgroup,
        /// which run in parallel, see `decodePrimitiveColumn`.
        std::mutex form_output_for_cache_mutex;

        std::atomic<ReadStage> stage {ReadStage::NotStarted};
        std::atomic<size_t> stage_tasks_remaining {0};

        /// The time spent decoding the columns that the measured PREWHERE step now running is the first to read. Becomes the step's
        /// `read_ns`.
        std::atomic<UInt64> step_decode_ns {0};
        /// Whether the runtime filters of every step of the current segment run so far were ready, see `applyPrewhereAndMeasure`. If
        /// not, the segment's call isn't added for this row subgroup.
        bool segment_filters_ready = true;
        /// The current segment's call so far: what entered the segment, and the time of its steps run so far.
        PrewhereOrderMeasurement segment_call;
        /// The steps the row subgroup runs, chosen before its first step's columns are read, see `chooseFileSteps`.
        const FileSteps * file_steps = nullptr;

        /// A delivered subgroup stays in `RowGroup::subgroups` until the end of the read: free its storage, `clear` keeps it.
        void freeStorage()
        {
            output = decltype(output)();
            columns = decltype(columns)();
            block_missing_values = BlockMissingValues();
            formed_output_columns.clear();
            formed_output_columns_inside_array.clear();
            formed_parsed_object_source_columns.clear();
            variant_metadata_states.clear();
            variant_source_states.clear();
            variant_outputs_remaining.clear();
        }
    };

    struct RowGroup
    {
        const parq::RowGroup * meta{};

        size_t row_group_idx{}; // in parquet file
        size_t start_global_row_idx = 0; // total number of rows in preceding row groups in the file

        bool need_to_process = false;

        /// The min/max statistics of the column chunks of this row group prove that PREWHERE passes
        /// every row of it (see `filterPassesAllRows`). Its steps are not run here, and the columns
        /// that only they read are neither prefetched nor decoded (see `isSkippedWithFilter`).
        bool filter_passes_all_rows = false;

        /// Lazy materialization: set iff FormatFilterInfo::rows_to_read is set.
        /// Half-open range of indexes in `rows_to_read` that fall into this row group.
        std::pair<size_t, size_t> requested_rows_slice {0, 0};

        /// Parallel to Reader::primitive_columns.
        /// NOT parallel to `meta.columns` (it's a subset of parquet columns).
        VectorWithMemoryTracking<ColumnChunk> columns;

        Hyperrectangle hyperrectangle; // min/max for each column; parallel to extended_sample_block
        /// Which entries of `hyperrectangle` came from statistics that exclude NaN; parallel to it.
        VectorWithMemoryTracking<UInt8> bounds_may_hide_nan;

        /// TopN dynamic filtering: min/max of the sort column in this row group, set only when the
        /// statistics are complete and prove the chunk has no nulls (see getTopKSortColumnRange).
        /// Compared against the running top-K threshold right before column data is read, to skip
        /// the row group when it provably contains no row that can enter the top-K
        /// (see topKShouldSkipRowGroup).
        std::optional<Range> top_k_sort_column_range;
        /// TopN dynamic filtering: a single-row column with the best value of the sort column among
        /// the rows delivered from this row group so far, in the query's order. Only maintained with
        /// `FormatTopKFilterInfo::track_row_group_best_values` (see updateTopKBestValue).
        ColumnPtr top_k_best_value;
        /// `top_k_best_value` equals the bound of `top_k_sort_column_range` on its side, so no later row can improve it.
        bool top_k_best_value_is_final = false;
        bool top_k_no_value_passes = false;

        DequeWithMemoryTracking<RowSubgroup> subgroups;

        VectorWithMemoryTracking<std::pair</*start*/ size_t, /*end*/ size_t>> intersected_row_ranges_after_column_index;

        /// Columns cache, see `initColumnsCache`. The row group is cached in chunks of
        /// `COLUMNS_CACHE_CHUNK_ROWS` rows, and while it uses the cache, its row subgroups are cut at
        /// the boundaries of the chunks, so that a row subgroup is never more than one chunk.
        /// Both are parallel to extended_sample_block, or empty when not used.
        /// The chunks of the output columns found in the cache, all chunks of a column or none.
        VectorWithMemoryTracking<VectorWithMemoryTracking<ColumnPtr>> cached_columns;
        /// The output columns to write to the cache, with the entries of their chunks written so far.
        /// A chunk decoded by a row subgroup in full is written to the cache at once, shared with the
        /// result of the read, see `addToColumnsCacheWrite`. A column whose chunks turn out not to be all
        /// written is taken back out of the cache, see `withdrawColumnsCacheWrite`.
        /// A column is written by one row subgroup at a time, so the entries of a column need no lock.
        struct ColumnsCacheWrite
        {
            bool active = false;
            size_t chunks_written = 0;
            /// Not owning: an entry the cache evicts is released as soon as the cache lets it go.
            VectorWithMemoryTracking<std::weak_ptr<ColumnsCacheEntry>> entries;
        };
        VectorWithMemoryTracking<ColumnsCacheWrite> columns_cache_writes;

        /// Fields below are used only by ReadManager.
        std::atomic<size_t> read_ptr {0};

        std::atomic<size_t> delivery_ptr {0};

        std::atomic<ReadStage> stage {ReadStage::NotStarted};
        std::atomic<size_t> stage_tasks_remaining {0};

        /// Admitted by ReadManager::admitTopKRowGroups and not fully read yet.
        std::atomic<bool> holds_top_k_admission {false};

        std::atomic<bool> skipped_by_top_k {false};
    };

    struct Step
    {
        ExpressionActionsPtr actions;
        std::optional<String> filter_column_name {};
        VectorWithMemoryTracking<size_t> input_idxs {}; // indices in extended_sample_block, or past its end for prewhere_intermediates
        VectorWithMemoryTracking<std::pair<String, size_t>> idxs_in_output_block {};
        /// A step of PREWHERE, as opposed to the row-level filter and the TopN filter.
        /// Not run in a row group with `filter_passes_all_rows`.
        bool is_query_filter = false;
        /// Set if the step is in a segment; points into `FileSteps::plan`.
        const AdaptivePrewhereStepOrder::MeasuredStep * measured = nullptr;
    };

    /// The file's steps with the PREWHERE steps in one order, made from an `AdaptivePrewhereStepOrder::Plan` and bound to this file's
    /// columns, and what depends on the order.
    struct FileSteps
    {
        /// The shared plan given to `addSteps`; null if there is none, and the reader splits the PREWHERE itself. The PREWHERE steps
        /// come from the plan if `addSteps` returned true; otherwise the PREWHERE runs as one step.
        AdaptivePrewhereStepOrder::PlanPtr plan;
        VectorWithMemoryTracking<Step> steps;
        /// By primitive column: the step that reads it first, 0 for the main step, `SIZE_MAX` if it is never decoded.
        VectorWithMemoryTracking<size_t> first_step_to_calculate;
        /// The column whose dictionary-encoded pages are read as a `ColumnReplicated` of dictionary values, so that functions applied to
        /// it run once per value: one that only the last prewhere step reads. Null if there is none.
        const PrimitiveColumnInfo * decode_dictionary_as_replicated = nullptr;
        /// A function of the last step may throw on a dictionary value, so the values that no read row references are dropped first.
        bool last_step_can_throw = false;
    };

    ReadOptions options;
    const Block * sample_block{};
    FormatFilterInfoPtr format_filter_info;
    Prefetcher prefetcher;

    std::shared_ptr<const FileFooter> file_footer;
    /// `file_footer->metadata`, without column chunks; see getColumnChunk.
    const parq::FileMetaData & file_metadata() const { return file_footer ? file_footer->metadata : empty_file_metadata; }
    static const parq::FileMetaData empty_file_metadata;
    DequeWithMemoryTracking<RowGroup> row_groups;

    /// Don't get confused in different column numberings (sorry there are so many):
    ///  * In parquet metadata, columns are listed in array `schema`.
    ///    PrimitiveColumnInfo::schema_idx is index in that array.
    ///    This includes compound columns (e.g. arrays or tuples), their constituent primitive columns,
    ///    and various boilerplate (e.g. map key-value tuple, separately from the map itself).
    ///  * In parquet row group metadata, `columns` lists only primitive columns - a subsequence of `schema`.
    ///    PrimitiveColumnInfo::column_idx is index in that array.
    ///  * `extended_sample_block` lists the columns that were requested by the SQL query.
    ///    OutputColumnInfo::idx_in_output_block is index of the column in this block.
    ///    `sample_block`'s list of columns is a prefix of `extended_sample_block`'s list of columns.
    ///    Columns may have compound types, e.g. Tuple.
    ///  * `primitive_columns` is the list of columns we need to physically read, in some order.
    ///    For compound columns, this list has their primitive sub-columns (e.g. elements of Tuple),
    ///    but not the compound columns themselves.
    ///    Arrays RowGroup::columns and RowSubgroup::columns are parallel to `primitive_columns`.
    ///  * `output_columns` contains the instructions for how to go from primitive columns to output
    ///    columns. E.g. for Array(Array(Int64)) there would be 3 elements in output_columns:
    ///    Int64 (pointing to an element of primitive_columns), Array(Int64), and Array(Array(Int64)).

    VectorWithMemoryTracking<PrimitiveColumnInfo> primitive_columns;
    size_t total_primitive_columns_in_file = 0;
    VectorWithMemoryTracking<ParsedObjectSourceInfo> parsed_object_sources;
    VectorWithMemoryTracking<VariantSourceInfo> variant_sources;
    size_t variant_source_state_slots = 0;
    size_t variant_metadata_state_slots = 0;
    VectorWithMemoryTracking<size_t> variant_source_output_counts;
    VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> variant_output_indices_by_state_slot;
    VectorWithMemoryTracking<OutputColumnInfo> output_columns;
    /// Maps idx_in_output_block to index in output_columns. I.e.:
    ///     sample_block_to_output_columns_idx[output_columns[i].idx_in_output_block] = i
    /// nullopt if the column is produced by PREWHERE expression:
    ///     prewhere_steps[?].idxs_in_output_block[?].second == i
    VectorWithMemoryTracking<std::optional<size_t>> sample_block_to_output_columns_idx;

    /// sample_block with maybe some columns added at the end.
    /// The added columns are used as inputs to prewhere expression, then discarded.
    /// (Why not just add them to sample_block? To avoid unnecessarily applying filter to them.)
    Block extended_sample_block;
    DataTypes extended_sample_block_data_types; // = extended_sample_block.getDataTypes()
    /// The steps in the planned order of the PREWHERE steps.
    FileSteps planned_file_steps;
    std::mutex reordered_file_steps_mutex;
    /// The steps for each other order a row subgroup ran, keyed by its plan and made on first use. `nullopt` if `addSteps` failed for
    /// the plan: its row subgroups run `planned_file_steps`.
    UnorderedMapWithMemoryTracking<const AdaptivePrewhereStepOrder::Plan *, std::optional<FileSteps>> reordered_file_steps
        TSA_GUARDED_BY(reordered_file_steps_mutex);
    /// `FormatFilterInfo::getPrewhereStepOrder`. Null if every row subgroup runs `planned_file_steps`.
    std::shared_ptr<AdaptivePrewhereStepOrder> prewhere_step_order;
    /// Whether the PREWHERE is not run in the reader, see `shouldDeferPrewhereExecution`: then no file steps have PREWHERE steps.
    bool defer_prewhere_execution = false;
    /// Columns that a PREWHERE step computes only for a later step. Row subgroups keep them in the `output`
    /// slots after the columns of `extended_sample_block`, in this order.
    VectorWithMemoryTracking<NameAndTypePair> prewhere_intermediates;

    /// Per-column KeyConditions for page-level filter push-down (column index).
    /// Stored here to keep the shared_ptrs alive, since raw pointers from them
    /// are referenced by PrimitiveColumnInfo::column_index_conditions.
    VectorWithMemoryTracking<std::pair<size_t, std::shared_ptr<KeyCondition>>> column_conditions;

    /// KeyConditions built from GeoParquet covering.bbox spatial filters.
    /// One per spatial predicate; checked against the hyperrectangle of bbox column stats.
    VectorWithMemoryTracking<std::shared_ptr<KeyCondition>> spatial_key_conditions;
    /// For each spatial_key_conditions[i], the primitive_columns indices of its four bbox
    /// columns (xmin, ymin, xmax, ymax). SIZE_MAX means not found. Used to check null_count
    /// before applying row-group and page pruning: NULL bbox means unknown extent, must not prune.
    VectorWithMemoryTracking<std::array<size_t, 4>> spatial_key_condition_bbox_col_indices;

    /// Per-column KeyConditions extracted from spatial_key_conditions for page-level
    /// spatial bbox pruning. Stored here (not as a local variable) to keep the shared_ptrs
    /// alive, since raw pointers from them are referenced by
    /// PrimitiveColumnInfo::column_index_conditions.
    VectorWithMemoryTracking<std::pair<size_t, std::shared_ptr<KeyCondition>>> spatial_column_conditions;

    std::optional<KeyCondition> bloom_filter_condition;

    /// See FormatFilterInfo::join_runtime_filter_predicate.
    std::shared_ptr<const KeyCondition> join_runtime_filter_key_condition;
    size_t row_groups_pruned_by_join_runtime_filter = 0;
    /// Per-column conditions extracted from `join_runtime_filter_key_condition`, referenced by
    /// PrimitiveColumnInfo::column_index_conditions.
    VectorWithMemoryTracking<std::pair<size_t, std::shared_ptr<KeyCondition>>> join_runtime_filter_column_conditions;
    std::atomic<size_t> pages_pruned_by_join_runtime_filter {0};

    /// The rows that the row groups to read have, or `rows_to_read` has in them. Set by `prefilterAndInitRowGroups`, unless
    /// some of them may still be skipped without being read, see `IInputFormat::getApproxTotalRowsToRead`.
    std::optional<size_t> approx_total_rows_to_read;

    /// TopN dynamic filtering: index in `primitive_columns` of the sort column, when eligible for
    /// row-group skipping by min/max statistics (see FormatFilterInfo::top_k_filter).
    std::optional<size_t> top_k_primitive_idx;
    bool top_k_page_skip = false;
    bool top_k_dictionary_bound = false;
    /// TopN dynamic filtering: whether this file physically stores the sort column. If it doesn't,
    /// the reader only produces type defaults for it while the threshold comes from the values the
    /// pipeline puts in their place, so the filter must not be applied at all.
    bool top_k_column_is_read = false;
    /// TopN dynamic filtering: position of the sort column in `sample_block`, when the best value of
    /// each row group is tracked (see RowGroup::top_k_best_value).
    std::optional<size_t> top_k_best_value_column_pos;
    /// `row_groups` are ordered by the TopN sort column's statistics instead of file position.
    bool row_groups_ordered_by_top_k = false;

    /// Columns cache, see `ReadOptions::columns_cache` and `initColumnsCache`.
    /// The rows of a row group are cached in chunks of this many rows (the target rows of a stripe of the
    /// cache, `ColumnsCacheStripes::TARGET_ROWS`): each chunk of a column is an entry, the key of which is
    /// `row_group_idx * COLUMNS_CACHE_MAX_CHUNKS_PER_ROW_GROUP` plus the number of the chunk in the row group.
    static constexpr size_t COLUMNS_CACHE_CHUNK_ROWS = 65536;
    static constexpr size_t COLUMNS_CACHE_MAX_CHUNKS_PER_ROW_GROUP = size_t(1) << 24;
    /// The identity of each output column in the cache, parallel to extended_sample_block;
    /// zero for a column that does not use the cache. Empty if the cache is not used.
    VectorWithMemoryTracking<UInt128> columns_cache_identities;
    bool columns_cache_writes_possible = false;
    /// Captured once, before anything is read, see `ColumnsCache::getInvalidationGeneration`.
    UInt64 columns_cache_generation = 0;

    /// These methods are listed in the order in which they're used, matching ReadStage order.

    void init(const ReadOptions & options_, const Block & sample_block_, FormatFilterInfoPtr format_filter_info_);
    bool isPrewhereDeferred() const { return defer_prewhere_execution; }

    /// `footer_read_size` overrides the initial footer read size; 0 reads 64 KiB of a local file or cached tail, else sizes it to the file.
    static std::shared_ptr<const FileFooter> readFileFooter(Prefetcher & prefetcher, size_t footer_read_size);
    /// Works around writer bugs in column chunk metadata.
    static void fixUpColumnChunk(parq::ColumnChunk & column, bool written_by_old_duckdb);
    /// `cached_column_chunks`, by Parquet column index (nullptr = absent), were parsed from `footer`.
    /// `shared_column_chunks_`, if not null, are taken from and filled with the column chunks of `footer`
    /// that are not in `cached_column_chunks`, so that other readers of the same file don't parse them again.
    /// `kept_offset_indexes_` were read from the same file: a column chunk found there does not read its offset index.
    void setFileFooter(
        std::shared_ptr<const FileFooter> footer,
        VectorWithMemoryTracking<FileColumnChunksPtr> cached_column_chunks_ = {},
        SharedFileColumnChunksPtr shared_column_chunks_ = nullptr,
        KeptOffsetIndexesPtr kept_offset_indexes_ = nullptr);
    /// `only_by_statistics` prunes by footer statistics only, without counting the row groups pruned, and does not
    /// prepare the conditions on bloom filters and dictionaries.
    void prefilterAndInitRowGroups(const RowGroupSelection & row_group_selection, bool only_by_statistics = false);
    /// Whether the column index (the min/max of the pages) of some row group to read can leave only a part of its
    /// rows: a condition of the query on a column that has the index can be false within the range of the column in
    /// the row group. The conditions of a JOIN runtime filter do not count.
    /// Called after `prefilterAndInitRowGroups`, by a reader that would not read the index, see
    /// `ParquetFullyCachedInputFormat`.
    bool columnIndexCanPruneRows() const;
    /// Takes or parses the column chunks of `primitive_columns`; called by prefilterAndInitRowGroups.
    void parseColumnChunks();
    /// Takes from the cache, from `shared_column_chunks`, or parses those of `column_indices` (sorted, unique)
    /// that are not in `column_chunks` yet.
    /// Never replaces an entry: ColumnChunk::meta points into them.
    void ensureColumnChunks(const ColumnIndices & column_indices);
    /// Sorted offsets of everything in the file that a bloom filter may be followed by, see initializePrefetches.
    std::shared_ptr<const VectorWithMemoryTracking<size_t>> collectSortedMetadataOffsets();
    /// Only for the columns of `primitive_columns`, see parseColumnChunks.
    const parq::ColumnChunk & getColumnChunk(size_t row_group_idx, size_t column_idx) const;
    /// By Parquet column index, nullptr for the columns that are not parsed.
    const VectorWithMemoryTracking<FileColumnChunksPtr> & getColumnChunks() const { return column_chunks; }
    size_t numColumnChunks(size_t row_group_idx) const;
    std::optional<UnorderedSetWithMemoryTracking<UInt64>> selectRowGroups(const RowGroupSelection & row_group_selection);
    static std::optional<UnorderedSetWithMemoryTracking<UInt64>> selectRowGroups(
        const FileFooter & footer, const RowGroupSelection & row_group_selection, const FileColumnChunks * first_column);
    /// The offset of the first page (dictionary or data) of the first column chunk of each row group, by row group
    /// index. Parses `first_column` if it is null.
    static VectorWithMemoryTracking<UInt64> getRowGroupStartOffsets(const FileFooter & footer, const FileColumnChunks * first_column);
    /// The row groups that start in `range`, the ones a reader of a byte range reads.
    static UnorderedSetWithMemoryTracking<UInt64> selectRowGroupsStartingInRange(
        const VectorWithMemoryTracking<UInt64> & row_group_start_offsets, const RowGroupByteRange & range);

    /// The number of rows before each row group, and the number of rows of the file at the end.
    static std::shared_ptr<const VectorWithMemoryTracking<size_t>> buildFirstRows(const FileFooter & footer);
    /// The start offsets of `getRowGroupStartOffsets` with their row group indices, sorted.
    static std::shared_ptr<const VectorWithMemoryTracking<std::pair<UInt64, size_t>>> buildRowGroupStarts(
        const FileFooter & footer, const FileColumnChunks & first_column);
    /// `selectRowGroupsStartingInRange` over the sorted starts of `buildRowGroupStarts`.
    static UnorderedSetWithMemoryTracking<UInt64> selectByteRange(
        const VectorWithMemoryTracking<std::pair<UInt64, size_t>> & row_group_starts, const RowGroupByteRange & range);
    /// The parts of the row group index of `shared`, built from `footer` if absent.
    static std::shared_ptr<const VectorWithMemoryTracking<size_t>> getFirstRows(const FileFooter & footer, SharedFileColumnChunks & shared);
    static std::shared_ptr<const VectorWithMemoryTracking<std::pair<UInt64, size_t>>> getRowGroupStarts(
        const FileFooter & footer, SharedFileColumnChunks & shared);
    /// The row group index of `shared_column_chunks`; nullptr without them.
    std::shared_ptr<const VectorWithMemoryTracking<size_t>> getFirstRows();
    std::shared_ptr<const VectorWithMemoryTracking<std::pair<UInt64, size_t>>> getRowGroupStarts();

    struct KeyConditionColumnRanges
    {
        /// Position in `extended_sample_block`.
        size_t idx = 0;
        VectorWithMemoryTracking<Range> ranges;
        /// `sizeof(Range)` and the heap bytes of the bounds, for every range.
        size_t bytes = 0;
    };
    /// Statistics ranges of key condition columns for every non-empty row group, as `prefilterAndInitRowGroups` checked
    /// them. Complete only if every row group was checked by statistics alone.
    VectorWithMemoryTracking<KeyConditionColumnRanges> key_condition_column_ranges;
    bool key_condition_column_ranges_complete = false;
    /// The key condition columns whose ranges `prefilterAndInitRowGroups` collects. While the ranges of all of them take
    /// more than `max_key_condition_column_ranges_bytes`, it drops the column whose ranges take the most.
    VectorWithMemoryTracking<size_t> collect_key_condition_column_ranges;
    size_t max_key_condition_column_ranges_bytes = 0;

    /// If non-zero before `init`, the offset indexes read are collected up to this many bytes (`KeptOffsetIndexes::entryBytes`).
    size_t max_read_offset_indexes_bytes = 0;
    /// The same for the column indexes read.
    size_t max_read_column_indexes_bytes = 0;
    /// The offset and column indexes read from the file and validated so far, see `max_read_offset_indexes_bytes`.
    VectorWithMemoryTracking<KeptOffsetIndexes::Entry> takeReadOffsetIndexes();
    void preparePrewhere();
    /// Fills `file_steps` with the file's steps. If `file_steps.plan` is set, the PREWHERE steps are taken from it. Returns false if the
    /// PREWHERE isn't split into steps: there is none, or it runs as one step, as when the split's steps can't run on this file's
    /// columns.
    bool addSteps(FileSteps & file_steps);
    /// Sets `file_steps.decode_dictionary_as_replicated`, `file_steps.last_step_can_throw`.
    void chooseColumnDecodedAsReplicated(FileSteps & file_steps);
    /// Whether the column's values come straight from the file: no default for a missing column, and no conversion that can throw. A
    /// PREWHERE condition on such a column can run on any rows.
    bool outputColumnIsReadAsStored(size_t output_column_idx) const;
    /// The inputs of `dag` for which `outputColumnIsReadAsStored` holds.
    NameSet getColumnsReadAsStored(const ActionsDAG & dag) const;
    /// Sets `file_steps` of a row subgroup, in the order `prewhere_step_order` chooses now.
    void chooseFileSteps(RowSubgroup & row_subgroup, const RowGroup & row_group);

    /// The condition of PREWHERE. Not set unless the statistics of a row group can prove that
    /// PREWHERE passes all its rows (see `prepareFilterPassCondition`).
    std::shared_ptr<const KeyCondition> filter_pass_condition;
    void prepareFilterPassCondition();
    /// Whether no row of the row group can fail PREWHERE. `hyperrectangle` is
    /// the one that `getHyperrectangleForRowGroup` gave for this row group.
    bool filterPassesAllRows(const Hyperrectangle & hyperrectangle) const;
    /// PREWHERE is not run in the row group, and only PREWHERE reads a column with `only_for_prewhere`, because there
    /// is no row-level filter then (see `prepareFilterPassCondition`). So the data of the column is neither prefetched
    /// nor decoded there.
    bool isSkippedWithFilter(const RowGroup & row_group, size_t primitive_idx) const
    {
        return row_group.filter_passes_all_rows && primitive_columns[primitive_idx].only_for_prewhere;
    }

    /// Deserialize bf header and determine which bf blocks to read.
    void processBloomFilterHeader(ColumnChunk & column, const PrimitiveColumnInfo & column_info);
    /// Returns false if it turned out that `dictionary_page_prefetch` is not actually a dictionary.
    /// On the dictionary-filter pruning path, pass a bounded `reservation` (see
    /// `ReadManager::pruningMemoryReservation`): the decoded dictionary's full footprint is predicted
    /// from the page header and reserved live against the shared `Dictionary` stage
    /// budget *before* anything is decoded, so a dictionary that would push the pruning memory past the
    /// reader's high watermark - across the several row groups pruning in parallel - is rejected before
    /// `Dictionary::decode` allocates anything and false is returned so the caller falls back to a full
    /// scan for that column. On success the reservation is reduced to the dictionary's actual
    /// `Dictionary::allocatedBytes` and that amount is returned in `*held_reserved_bytes` for the caller
    /// to release when the chunk is cleared. This bounds a highly compressible dictionary whose decoded
    /// size the compressed-page limit alone cannot bound; see the memory-budget note in
    /// `hashDictionaryValues`. Pass a default (unbounded) reservation and `nullptr` on the data-read
    /// path, where the dictionary must be decoded regardless of size.
    /// With `for_top_k_bound`, the page is read from `top_k_dictionary_page_prefetch` if registered, and no string filter mask is built.
    bool decodeDictionaryPage(
        ColumnChunk & column, const PrimitiveColumnInfo & column_info,
        const PruningMemoryReservation & reservation = {}, size_t * held_reserved_bytes = nullptr,
        bool for_top_k_bound = false);

    /// Whether the column chunk is eligible for dictionary-based row group filtering: it has a
    /// dictionary page no larger than `options.dictionary_filter_limit_bytes`, and all of its data
    /// pages are dictionary-encoded (so the dictionary holds the complete set of column values).
    bool columnChunkCanUseDictionaryFilter(const parq::ColumnChunk & column_meta) const;

    /// Returns false if the row group was filtered out and should be skipped, using only the bloom
    /// filters whose blocks have been read (`BloomFilterBlocks` stage). Columns that have no bloom
    /// filter, including the ones that will be checked against their dictionary page in the next
    /// stage, are left out of the filter map and so treated as "may match"; a bloom filter has no
    /// false negatives, so a `false` here is final and the dictionary pages need not be read at all.
    /// When the row group is not ruled out, also clears `use_dictionary_filter` on every column whose
    /// own bloom filter reported a definite miss for each of its atoms (e.g. `a` in `a = 1 OR b = 2`
    /// where only `b = 2` keeps the row group alive): the dictionary of such a column can only confirm
    /// the miss, so its page is not read and `applyBloomAndDictionaryFilters` uses the bloom filter
    /// for it instead.
    bool applyBloomFilters(RowGroup & row_group);

    /// Returns false if the row group was filtered out and should be skipped. Runs after
    /// `applyBloomFilters` on the row groups it did not rule out, and re-evaluates the whole
    /// condition, this time preferring the exact dictionary filter for every column that has a
    /// decoded dictionary page.
    /// `reservation` bounds the value sets built for dictionary filtering; it is the memory
    /// still available for pruning, charged live to the shared `Dictionary` stage
    /// counter for the lifetime of each value set, so several dictionary-filtered columns in this row
    /// group and several row groups pruning in parallel on other threads cannot collectively overshoot
    /// the reader's memory high watermark. See `ReadManager::pruningMemoryReservation`.
    bool applyBloomAndDictionaryFilters(RowGroup & row_group, PruningMemoryReservation reservation);

    /// TopN dynamic filtering: min/max of the sort column decoded from row-group statistics, or
    /// nullopt when the statistics are missing or don't prove the absence of nulls (statistics
    /// describe only the non-null values, and null rows may belong to the top-K). Statistics that
    /// are present but cannot be decoded throw, as in the static min/max pruning path.
    std::optional<Range> getTopKSortColumnRange(size_t row_group_idx) const;
    /// Two rows (min, max of every output column) from chunk statistics; nullopt if some chunk lacks exact statistics.
    std::optional<Chunk> readMinMaxFromStatistics(const std::optional<UnorderedSetWithMemoryTracking<UInt64>> & row_groups_to_read) const;
    /// If set, no row groups are read and the format returns this chunk instead.
    std::optional<Chunk> min_max_chunk;
    /// True if the running top-K threshold proves that no row of this row group can enter the
    /// top-K heap, so the row group can be skipped without reading its column data. The threshold
    /// only ever tightens, so a `false` result is safely revisited by the row filter later.
    bool topKShouldSkipRowGroup(const RowGroup & row_group) const;
    /// TopN dynamic filtering: the position of the sort column in `extended_sample_block`, if the filter by the
    /// running threshold is a step of this reader (the first one, see `preparePrewhere`). It is known as soon as
    /// `prefilterAndInitRowGroups` has found whether the file stores the column, before the steps are made.
    std::optional<size_t> topKFilterStepColumn() const;
    bool topKRowGroupMayBeBoundedByDictionary(size_t row_group_idx, const std::optional<Range> & statistics_range) const;
    void refineTopKRangeFromDictionary(RowGroup & row_group) const;
    /// Folds the sort column of a chunk delivered from the row group into RowGroup::top_k_best_value.
    void updateTopKBestValue(RowGroup & row_group, const IColumn & column) const;

    void applyColumnIndex(ColumnChunk & column, const PrimitiveColumnInfo & column_info, const RowGroup & row_group);
    void intersectColumnIndexResultsAndInitSubgroups(RowGroup & row_group);

    void decodeOffsetIndex(ColumnChunk & column, const PrimitiveColumnInfo & column_info, const RowGroup & row_group);
    /// Builds the page locations an offset index would hold from the page headers; leaves them empty on anything unusual.
    void locatePagesFromHeaders(ColumnChunk & column, const RowGroup & row_group, const PrimitiveColumnInfo & column_info);
    /// Call after prewhere is done on row subgroup. Un-requests prefetch for fully filtered out pages,
    /// adds pages that need prefetch to `out`. Must be called in order.
    /// May assign dictionary_page_prefetch.
    void determinePagesToPrefetch(ColumnChunk & column, const RowSubgroup & row_subgroup, const RowGroup & row_group, VectorWithMemoryTracking<PrefetchHandle *> & out);

    /// Guess how much memory ColumnSubchunk::{column, arrays_offsets} will use, per row.
    double estimateColumnMemoryBytesPerRow(const ColumnChunk & column, const RowGroup & row_group, const PrimitiveColumnInfo & column_info) const;
    /// Whether `estimateColumnMemoryBytesPerRow` can only guess: the column is of dictionary-encoded strings, the
    /// metadata has no length of the strings, and the dictionary is not decoded.
    bool decodedSizeIsUnknown(const ColumnChunk & column, const PrimitiveColumnInfo & column_info) const;
    /// Bound for memory estimates charged to the read scheduler: the larger memory watermark plus one,
    /// capped far below overflow.
    size_t memoryEstimateLimit() const;

    void decodePrimitiveColumn(ColumnChunk & column, const PrimitiveColumnInfo & column_info, ColumnSubchunk & subchunk, RowGroup & row_group, RowSubgroup & row_subgroup);

    /// Returns mutable column because some of the recursive calls require it,
    /// e.g. ColumnArray::create does assumeMutable() on the nested columns.
    /// Moves the column out of ColumnSubchunk-s, leaving nullptrs in ColumnSubchunk::column.
    /// Caches the result in RowSubgroup::formed_output_columns (and RowSubgroup::output when the
    /// output has a block slot), so a second call for the same output returns the cached column
    /// instead of re-forming the moved-out subchunks.
    MutableColumnPtr formOutputColumn(RowSubgroup & row_subgroup, size_t output_column_idx, size_t num_rows, bool skip_cast = false);
    void cacheOutputColumn(RowSubgroup & row_subgroup, size_t output_column_idx, const ColumnPtr & column);
    void releaseVariantSourceInputsIfDone(RowSubgroup & row_subgroup, const OutputColumnInfo & output_info);
    ColumnPtr & getOrFormOutputColumn(const RowGroup & row_group, RowSubgroup & row_subgroup, size_t idx_in_output_block);
    /// Whether `getOrFormOutputColumn` would copy rows out of a chunk of the columns cache to form the column:
    /// the column is served from the cache, is not formed yet, and the rows of the subgroup that passed the
    /// filters are not a whole chunk, which is shared with the cache instead.
    bool copiesOutputColumnFromColumnsCache(const RowGroup & row_group, const RowSubgroup & row_subgroup, size_t idx_in_output_block) const;
    /// How much memory the rows of the subgroup that passed the filters take in a column served from the columns
    /// cache: by the size of the cached chunk that holds them, which, unlike `estimateColumnMemoryBytesPerRow`,
    /// does not depend on what the metadata of the file tells.
    double estimateCachedColumnMemoryBytes(const RowGroup & row_group, const RowSubgroup & row_subgroup, size_t idx_in_output_block) const;
    /// The columns of `sample_block` for the rows of the subgroup that passed.
    Chunk formChunk(const RowGroup & row_group, RowSubgroup & row_subgroup);
    /// The compressed bytes of the columns read, for `num_rows` rows of the row group.
    size_t approxBytesRead(const RowGroup & row_group, size_t num_rows) const;
    /// The same, but only for the columns that the filter steps up to `last_step` (counted from 1) read: what a row
    /// subgroup in which these steps dropped every row has read.
    size_t approxBytesReadByFilterSteps(const RowGroup & row_group, const RowSubgroup & row_subgroup, size_t last_step) const;

    /// Serves every column of `sample_block` read from the file from the columns cache in every row group; false if a chunk is missing.
    bool serveFromColumnsCacheOnly();

    /// Finish the writes of the row group to the columns cache, once all its row subgroups are read:
    /// take back out the columns that were not written in full.
    void flushColumnsCacheWrites(RowGroup & row_group);
    /// Take back out of the columns cache the columns of the row groups that were not read to the end,
    /// e.g. because of `LIMIT`. Called when the reading is finished or abandoned.
    void withdrawColumnsCacheWrites();

    void applyPrewhere(RowSubgroup & row_subgroup, const RowGroup & row_group, size_t step_idx);
    /// `applyPrewhere`, and adds what a measured step cost and rejected to the store of `prewhere_step_order`.
    void applyPrewhereAndMeasure(RowSubgroup & row_subgroup, const RowGroup & row_group, size_t step_idx);

private:
    bool shouldDeferPrewhereExecution() const;

    struct BloomFilterLookup : public KeyCondition::BloomFilter
    {
        Prefetcher & prefetcher;
        ColumnChunk & column;

        /// Whether `findAnyHash` was called at all, and whether any call reported a possible match.
        /// `probed && !found` means every atom on this column that was evaluated is definitely false
        /// (a bloom filter has no false negatives), so its exact dictionary filter could only agree.
        bool probed = false;
        bool found = false;

        BloomFilterLookup(Prefetcher & prefetcher_, ColumnChunk & column_) : prefetcher(prefetcher_), column(column_) {}

        NO_SANITIZE_UNSIGNED_OVERFLOW
        bool findAnyHash(const VectorWithMemoryTracking<uint64_t> & hashes) override;

    private:
        bool probe(const VectorWithMemoryTracking<uint64_t> & hashes);
    };

    /// Like BloomFilterLookup, but backed by the (already decoded) dictionary page, which holds the
    /// exact set of values present in the column chunk. Dictionary value hashes are computed lazily
    /// on the first lookup. If the values can't be hashed, the lookup conservatively reports a match.
    /// Defined out of line in Reader.cpp so that its `HashSet` member does not pull the hash-table
    /// headers (and their transitive includes) into every translation unit that includes Reader.h.
    struct DictionaryLookup;

    void getHyperrectangleForRowGroup(
        size_t row_group_idx,
        Hyperrectangle & hyperrectangle,
        VectorWithMemoryTracking<UInt8> & bounds_may_hide_nan,
        bool only_spatial_bbox = false) const;
    /// Whether all four `covering.bbox` columns of `spatial_key_conditions[spatial_key_condition_idx]`
    /// report a known `null_count` of zero in this row group. Spatial pruning (both row-group and
    /// page level) is only allowed then: a NULL in any bbox column means the row's spatial extent is
    /// unknown, and min/max statistics summarize the non-null values only, so a bbox predicate can
    /// look false for the row group or page while a NULL-bbox row inside it still matches.
    bool spatialBboxStatsHaveNoNulls(size_t row_group_idx, size_t spatial_key_condition_idx) const;
    /// Returns false if the range is inverted (min > max): such statistics must be ignored.
    [[nodiscard]] bool adjustRangeFromIndexIfNeeded(Range & range, const PrimitiveColumnInfo & column_info, bool can_be_null) const;
    /// `min` / `max` are nullptr when absent.
    void setRangeFromStatistics(
        Range & range, const PrimitiveColumnInfo & column_info, const IDataType & output_block_type,
        const std::string * min, const std::string * max, bool always_null, bool can_be_null) const;
    void prepareBloomFilterCondition();
    void initApproxTotalRowsToRead();
    /// Look up the row groups in the columns cache and decide which columns to write to it.
    void initColumnsCache();
    /// Fills `columns_cache_identities`; false (and empty) if no column uses the cache.
    bool initColumnsCacheIdentities();
    void serveFromColumnsCache(RowGroup & row_group, size_t idx_in_output_block, VectorWithMemoryTracking<ColumnPtr> chunks);
    bool canWriteToColumnsCache() const;
    void addToColumnsCacheWrite(
        RowGroup & row_group, const RowSubgroup & row_subgroup, size_t idx_in_output_block, ColumnPtr & column, bool has_substituted_defaults);
    void withdrawColumnsCacheWrite(RowGroup::ColumnsCacheWrite & write) const;
    void initializePrefetches();
    double estimateAverageStringLengthPerRow(const ColumnChunk & column, const RowGroup & row_group) const;
    void decodeDictionaryPageImpl(
        const parq::PageHeader & header, std::span<const char> data, ColumnChunk & column, const PrimitiveColumnInfo & column_info,
        bool build_string_value_filter_mask = true);
    /// If row_idx is provided, jump to the start of that row. Otherwise go to the start of next page.
    void skipToRowOrNextPage(std::optional<size_t> row_idx, ColumnChunk & column, const PrimitiveColumnInfo & column_info);
    /// Returns the size of the header. `header` must be default-constructed.
    size_t decodePageHeader(parq::PageHeader & header, const char * data, size_t size) const;
    std::tuple<parq::PageHeader, std::span<const char>> decodeAndCheckPageHeader(const char * & data_ptr, const char * data_end) const;
    bool initializeDataPage(const char * & data_ptr, const char * data_end, size_t next_row_idx, std::optional<size_t> end_row_idx, std::optional<size_t> target_row_idx, ColumnChunk & column, const PrimitiveColumnInfo & column_info);
    void decompressPageIfCompressed(PageState & page);
    void createPageDecoder(PageState & page, ColumnChunk & column, const PrimitiveColumnInfo & column_info);
    bool skipRowsInPage(size_t target_row_idx, PageState & page, ColumnChunk & column, const PrimitiveColumnInfo & column_info);
    void readRowsInPage(size_t end_row_idx, ColumnSubchunk & subchunk, ColumnChunk & column, const PrimitiveColumnInfo & column_info, const RowSubgroup * row_subgroup = nullptr);
    const ColumnPtr & getDictionaryValues(ColumnChunk & column, const PrimitiveColumnInfo & column_info);

    /// By Parquet column index, nullptr if not parsed. Immutable, ColumnChunk::meta points into them.
    VectorWithMemoryTracking<FileColumnChunksPtr> column_chunks;
    /// See setFileFooter, released by prefilterAndInitRowGroups.
    VectorWithMemoryTracking<FileColumnChunksPtr> cached_column_chunks;
    SharedFileColumnChunksPtr shared_column_chunks;
    KeptOffsetIndexesPtr kept_offset_indexes;

    std::mutex read_offset_indexes_mutex;
    VectorWithMemoryTracking<KeptOffsetIndexes::Entry> read_offset_indexes TSA_GUARDED_BY(read_offset_indexes_mutex);
    size_t read_offset_indexes_bytes TSA_GUARDED_BY(read_offset_indexes_mutex) = 0;
    size_t read_column_indexes_bytes TSA_GUARDED_BY(read_offset_indexes_mutex) = 0;
};

}
