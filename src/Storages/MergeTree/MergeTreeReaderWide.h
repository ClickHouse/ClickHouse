#pragma once

#include <cstdint>
#include <functional>
#include <optional>
#include <span>

#include <Core/NamesAndTypes.h>
#include <Storages/MergeTree/ColumnsCache.h>
#include <Storages/MergeTree/IMergeTreeReader.h>
#include <Storages/MergeTree/StreamWithSizeHint.h>
#include <Common/UnorderedMapWithMemoryTracking.h>


namespace DB
{

class MergeTreeDataPartWide;
using DataPartWidePtr = std::shared_ptr<const MergeTreeDataPartWide>;

/// Reader for Wide parts.
class MergeTreeReaderWide : public IMergeTreeReader
{
public:
    MergeTreeReaderWide(
        MergeTreeDataPartInfoForReaderPtr data_part_info_for_read_,
        const NamesAndTypesList & columns_,
        const VirtualFields & virtual_fields_,
        const StorageSnapshotPtr & storage_snapshot_,
        const MergeTreeSettingsPtr & storage_settings_,
        UncompressedCache * uncompressed_cache_,
        ColumnsCache * columns_cache_,
        MarkCache * mark_cache_,
        DeserializationPrefixesCache * deserialization_prefixes_cache_,
        const MarkRanges & mark_ranges_,
        const MergeTreeReaderSettings & settings_,
        const ValueSizeMap & avg_value_size_hints_ = {},
        const ReadBufferFromFileBase::ProfileCallback & profile_callback_ = {},
        clockid_t clock_type_ = CLOCK_MONOTONIC_COARSE);

    /// Return the number of rows has been read or zero if there is no columns to read.
    /// If continue_reading is true, continue reading from last state, otherwise seek to from_mark
    size_t readRows(
        size_t from_mark,
        size_t current_range_last_mark,
        bool continue_reading,
        size_t max_rows_to_read,
        MutableColumns & res_columns, Columns & shared_columns) override;

    bool canReadIncompleteGranules() const override { return true; }

    void setRowsKeptByFilter(const PaddedPODArray<UInt64> * rows) override;

    size_t getColumnsCacheStripeMarks() const override
    {
        return columns_cache_reads_possible || columns_cache_writes_possible ? stripes.stripe_marks : 0;
    }

    bool canReadWholeColumnsCacheStripe(size_t mark) override;

    void finishColumnsCacheWrites() override;

    void prefetchBeginOfRange(Priority priority) override;

    void updateReadRequestMap(MarkRangesPtr request_map) override;

    /// Whether the streams of the column are known only after reading the serialization prefixes:
    /// the structure of dynamic types and the number of buckets of non-basic `Map`s are stored there.
    static bool streamsDependOnPrefixes(const NameAndTypePair & column, const SerializationInfoByName & infos);

    /// Return map (requested column name) -> (list of all streams required to read this column, each stream once; the
    /// size hints of a stream reported several times are summed).
    std::unordered_map<String, std::vector<StreamWithSizeHint>> getAllColumnsSubstreams();

    void registerReadRanges() override;
    void setReadRangesRegistry(ReadRangesRegistryPtr registry) override;

private:
    /// Prefixes or data of a single column can be deserialized in parallel from different streams, so
    /// these containers are mutated concurrently and all of the reader's synchronization lives here.
    /// Only the containers are guarded: `MergeTreeReaderStream` is not thread safe and is used with the
    /// mutex released, which is safe because parallel tasks own disjoint stream names, so a stream and
    /// any `ReadBuffer` taken from it stay valid until the owning task calls `release`. The mutex is
    /// never held across stream construction or marks loading, both of which block.
    class FileStreams
    {
    public:
        using StreamFactory = std::function<std::unique_ptr<MergeTreeReaderStream>()>;

        /// `factory` runs only when the stream is missing, and with the mutex released: creating a
        /// stream schedules its marks load, which blocks when the marks pool queue is full.
        MergeTreeReaderStream & getOrCreate(const String & stream_name, const StreamFactory & factory);
        MergeTreeReaderStream * find(const String & stream_name) const;
        void release(const String & stream_name);
        /// Valid only while no task runs: a running task can `release` streams.
        std::vector<MergeTreeReaderStream *> getAll() const;
        void forEach(const std::function<void(const String & stream_name, MergeTreeReaderStream & stream)> & callback) const;

        bool isPrefetched(const String & stream_name) const;
        /// Whether the prefetch seeked the stream to the mark of the read. Columns can share a stream (a column and its
        /// subcolumn), and one that continues reading prefetches the stream where it stands.
        bool isPositionedByPrefetch(const String & stream_name) const;
        void markPrefetched(const String & stream_name, bool positioned);
        void unmarkPrefetched(const String & stream_name);
        void clearPrefetched();

        /// Read by stream since the last `registerReadRanges`, see `CompressedReadBufferBase::setRangesReadSink`. Like the
        /// streams, only the map is guarded: the ranges of a stream are appended to by its buffer, on the task that owns
        /// the stream, and registered once the tasks are joined. A released stream leaves its ranges to be registered.
        using RangesRead = ReadRangesRegistry::FileRanges;
        /// Gives the streams, and those created later, a sink for the ranges they read from the files of the part whose
        /// path has the hash `part_hash`.
        void attachRangesSinks(UInt64 part_hash);
        /// The ranges of all the streams, those with nothing read too. Valid only while no task runs, like `getAll`.
        std::span<RangesRead * const> getRangesRead() const;

    private:
        mutable std::mutex mutex;
        std::map<String, std::unique_ptr<MergeTreeReaderStream>> streams;
        UnorderedMapWithMemoryTracking<String, bool> prefetched TSA_GUARDED_BY(mutex);
        UnorderedMapWithMemoryTracking<String, RangesRead> ranges_read TSA_GUARDED_BY(mutex);
        /// The elements of `ranges_read`, whose addresses don't change, in a vector to be registered as is.
        VectorWithMemoryTracking<RangesRead *> ranges_read_list TSA_GUARDED_BY(mutex);
        /// The hash of the path of the part, once the sinks are attached.
        std::optional<UInt64> ranges_part_hash TSA_GUARDED_BY(mutex);

        /// The sink of the stream `stream_name`, made with the key of its file if there is none yet.
        CompressedBlockRanges * getRangesSink(const String & stream_name) TSA_REQUIRES(mutex);
    };

    FileStreams streams;

    /// A substream of a column resolved once, in `addStreams` or on first use in `readData`: the name of its file in
    /// the part (none when the part has no file for it), its key in the substreams cache and its slot in
    /// `avg_value_size_hints` (none without a file, or until `avgValueSizeHintSlot` for a substream resolved later).
    /// The callbacks `readData` hands to the serialization run for every substream of every granule, and building
    /// these names there again (`getFileNameForStream`, `getSubstreamsCacheKeyForStream`) dominated the cost of
    /// reading a column of many substreams.
    struct ResolvedSubstream
    {
        std::optional<String> stream_name;
        String cache_key;
        double * avg_value_size_hint = nullptr;
    };

    /// The resolved substreams of one column by their substreams cache key, the only rendering of a path that is
    /// injective (several paths may share a file). Filled in `addStreams`; a path only the prefix lists (a dynamic
    /// subcolumn) is added on first use by the callbacks of `readData`, which run on the reading thread while no
    /// prefix task runs. The prefix callbacks (prefixes thread pool) only look paths up.
    using ResolvedSubstreams = std::unordered_map<String, ResolvedSubstream>;

    std::unordered_map<String, ResolvedSubstreams> resolved_substreams_by_column;

    /// The resolved substreams of a column, or nullptr for a column `addStreams` wasn't called for.
    const ResolvedSubstreams * findResolvedSubstreams(const String & column_name) const;
    ResolvedSubstreams * findResolvedSubstreams(const String & column_name);

    /// The substream of `substream_path`: its entry in `substreams` (nullptr for a column without entries), or,
    /// for a path unknown there, `computed` filled on the spot, which must outlive the returned reference.
    const ResolvedSubstream & resolveSubstream(
        const ResolvedSubstreams * substreams,
        const NameAndTypePair & name_and_type,
        const ISerialization::SubstreamPath & substream_path,
        ResolvedSubstream & computed) const;

    /// The entry of `substream_path` in `substreams`, resolved and added if there is none. Only for the callbacks
    /// of `readData`, see `ResolvedSubstreams`. Inserting into an `unordered_map` invalidates no reference.
    const ResolvedSubstream & resolveAndAddSubstream(
        ResolvedSubstreams & substreams,
        const NameAndTypePair & name_and_type,
        const ISerialization::SubstreamPath & substream_path);

    /// The slot of the average value size hint of `resolved`, the substream of `substream_path`, or nullptr when the
    /// part has no file for it. Called on the reading thread only, see the body.
    double * avgValueSizeHintSlot(const ISerialization::SubstreamPath & substream_path, const ResolvedSubstream & resolved);

    /// Which columns a read of the part touches, and whether their streams continue from where the
    /// previous read left them or seek to the mark. Returns nothing for a column that is not read.
    using ColumnReadSelector = std::function<std::optional<bool>(size_t pos)>;

    void prefetchForAllColumns(
        Priority priority,
        size_t num_columns,
        size_t from_mark,
        bool continue_reading,
        bool deserialize_prefixes);

    void prefetchForColumns(
        Priority priority,
        size_t num_columns,
        size_t from_mark,
        bool deserialize_prefixes,
        const ColumnReadSelector & selector);

    struct ColumnKind;

    /// Open the streams of a column that is read, and classify it in `kind`.
    void addStreams(
        const NameAndTypePair & name_and_type,
        const SerializationPtr & serialization,
        ColumnKind & kind);

    /// Only the part's own serialization tells a stream it lacks by design from a subcolumn its type lacks.
    bool isReadWithTypeInPart(const NameAndTypePair & name_and_type) const;

    /// The name of the stream of the part, or nothing if the part doesn't have it. A column read in place of one that
    /// a pending mutation drops has only the array sizes it shares with the columns of its `Nested` that stay: the
    /// other streams named after it are the dropped column's.
    std::optional<String> getStreamName(const NameAndTypePair & name_and_type, const ISerialization::SubstreamPath & substream_path) const;

    /// `resolved` is the substream of `substream_path`, see `resolveSubstream`.
    ReadBuffer * getStream(
        bool seek_to_start,
        const ISerialization::SubstreamPath & substream_path,
        const NameAndTypePair & name_and_type,
        size_t from_mark,
        bool seek_to_mark,
        ISerialization::SubstreamsCache & cache,
        const ResolvedSubstream & resolved);

    MergeTreeReaderStream & getOrAddStream(
        const ISerialization::SubstreamPath & substream_path, const String & stream_name, const NameAndTypePair & name_and_type);

    /// The bytes of a stream: of its view when it is read through one, of its data file otherwise.
    size_t getStreamDataSize(const ISerialization::SubstreamPath & substream_path, const String & stream_name) const;

    void readData(
        const NameAndTypePair & name_and_type,
        const SerializationPtr & serialization,
        IColumn & column,
        size_t from_mark,
        bool continue_reading,
        size_t max_rows_to_read,
        ISerialization::SubstreamsCache & cache,
        ISerialization::SubstreamsDeserializeStatesCache & deserialize_states_cache);

    /// Make next readData more simple by calling 'prefetch' of all related ReadBuffers (column streams).
    void prefetchForColumn(
        Priority priority,
        const NameAndTypePair & name_and_type,
        const SerializationPtr & serialization,
        size_t from_mark,
        bool continue_reading,
        ISerialization::SubstreamsCache & cache);

    void deserializePrefix(
        const SerializationPtr & serialization,
        const NameAndTypePair & name_and_type,
        size_t from_mark,
        DeserializeBinaryBulkStateMap & deserialize_state_map,
        ISerialization::SubstreamsCache & cache,
        ISerialization::SubstreamsDeserializeStatesCache & deserialize_states_cache,
        ISerialization::StreamCallback prefixes_prefetch_callback);

    void deserializePrefixForAllColumns(size_t num_columns, size_t from_mark);
    void deserializePrefixForAllColumnsWithPrefetch(size_t num_columns, size_t from_mark, Priority priority);

    using StreamCallbackGetter = std::function<ISerialization::StreamCallback(const NameAndTypePair &)>;
    void deserializePrefixForAllColumnsImpl(size_t num_columns, size_t from_mark, StreamCallbackGetter prefixes_prefetch_callback_getter);

    /// Opens the streams that only the deserialized prefixes list, such as those of dynamic paths and of streams read
    /// through views, before any of them is read, so that their marks load in parallel.
    void addStreamsWithDeserializedPrefixes(size_t num_columns);
    bool streams_discovered = false;
#ifdef DEBUG_OR_SANITIZER_BUILD
    /// Columns read from streams of ephemeral subcolumns, whose parent streams are opened on demand.
    std::unordered_set<String> columns_with_derived_streams;
#endif

    /// Read up to `max_rows_to_read` rows of the selected columns from the part, appending them to
    /// `res_columns`, and return how many rows were read (zero if no selected column is in the part).
    /// A column in `shared_columns` is moved to `res_columns` as a copy first.
    /// `sizes_before_reading`, if given, receives the number of rows every column held before.
    size_t readSegmentFromDisk(
        size_t from_mark,
        size_t max_rows_to_read,
        MutableColumns & res_columns,
        Columns & shared_columns,
        const ColumnReadSelector & selector,
        std::vector<size_t> * sizes_before_reading = nullptr);

    std::unordered_map<String, ISerialization::SubstreamsCache> caches;
    std::unordered_map<String, ISerialization::SubstreamsDeserializeStatesCache> deserialize_states_caches;
    DeserializationPrefixesCache * deserialization_prefixes_cache;
    ssize_t prefetched_from_mark = -1;
    ReadBufferFromFileBase::ProfileCallback profile_callback;
    clockid_t clock_type;
    bool read_without_marks = false;
    LoggerPtr log;

    /// Whether the column at `pos` is read from the part even when the rest of the granule is
    /// served from the cache: a partially read column - only some of its streams are in the part,
    /// in practice a `Nested` member added by an `ALTER`, whose offsets are read from the shared
    /// stream of its group while its elements stay empty; `fillMissingColumns` takes those offsets
    /// to size every re-added member of the group - or a column that is not cacheable, see
    /// `isColumnNotCacheable`.
    bool isColumnReadOnlyFromPart(size_t pos) const;
    bool hasColumnsReadOnlyFromPart() const;

    /// Whether the column at `pos` is not produced by reading the part but synthesized by
    /// `fillMissingColumns` afterwards: it is absent from the part altogether (added by an
    /// `ALTER` after the part was written), or only some of its streams are there (a `Nested`
    /// member whose offsets come from a sibling), or it is not read at all (see `isColumnSkipped`:
    /// a column dropped by a pending mutation is filled by its default expression, which may read
    /// the other columns of all rows). Such a column never gets a cache entry, so a
    /// lookup must not require one - otherwise a table holding one could never be served from
    /// the cache - and it is never accumulated for a write.
    bool isColumnFilledAfterReading(size_t pos) const;

    /// Not a single stream of the column at `pos` is in the part, so reading it produces nothing
    /// and both paths leave it null for `fillMissingColumns`.
    bool isColumnAbsentFromPart(size_t pos) const;

    /// The column at `pos` is not read at all: dropped by a pending mutation, or an invalidated
    /// system column. Both paths leave it null.
    bool isColumnSkipped(size_t pos) const;

    /// The answers of the predicates above per result column, computed once by the constructor:
    /// the columns cache path asks them for every granule.
    struct ColumnKind
    {
        bool skipped = false;
        bool absent_from_part = false;
        bool read_only_from_part = false;
        /// Read from the part and cacheable: none of the above.
        bool regular = false;
    };
    std::vector<ColumnKind> column_kinds;
    size_t num_regular_columns = 0;
    bool has_columns_read_only_from_part = false;

    /// The columns cache.
    ///
    /// The cache holds one entry per stripe of granules of a column of a part (see `ColumnsCacheKey`
    /// and `ColumnsCacheStripes`), holding the granules of the stripe that were read, and a
    /// read goes granule by granule and column by column: a column whose entry covers the granule
    /// is served from it, the others are read from the part, whatever the ranges of the read task
    /// are. A block that is a whole stripe is served from its entry, and written to it, without a
    /// copy: the result column and the entry are the same column, immutable from then on. The rows
    /// of other blocks are copied, out of an entry or into one, which is written once the run of
    /// granules has been read to its end, so a granule that is not read in full (skipped by
    /// `PREWHERE`, or cut short by `LIMIT` or a cancelled query) is not cached.
    ///
    /// Serving a granule from the cache does not move the file streams, so before the next
    /// granule is read from the part its streams are positioned at that granule again. Streams
    /// can only be positioned at marks, which is why the unit is a granule.

    /// Whether `startColumnsCacheRange` has begun a range of this reader already.
    bool columns_cache_range_started = false;

    /// The contiguous mark range being read, [range_first_mark, range_end_mark), the first stripe
    /// that `cached_entries` were looked up for (the stripe the range starts in, or an earlier one,
    /// see `startColumnsCacheRange`), and the position of the next row to produce: the granule and
    /// the offset in it.
    size_t range_first_mark = 0;
    size_t range_end_mark = 0;
    size_t range_first_stripe = 0;
    size_t cursor_mark = 0;
    size_t cursor_offset = 0;

    /// Per result column, whether its streams are positioned at the cursor: true right after a
    /// segment of it was read from the part, false after one was served from the cache. A column
    /// is served or read granule by granule independently of the other columns.
    std::vector<bool> disk_positioned;
    /// Whether the columns read only from the part have been read in this range yet. They are
    /// read from the part for every segment, served or not, so their streams always continue.
    bool partial_columns_started = false;

    /// The entries of the range, per result column, per stripe of the range (nullptr when the
    /// stripe has no entry), and per granule how many regular columns of it are cached.
    std::vector<std::vector<ColumnsCache::MappedPtr>> cached_entries;
    std::vector<UInt32> granule_cached_columns;

    /// The stripes [range_first_stripe, looked_up_end_stripe) that `cached_entries` were looked up for, valid if
    /// the lookup was made; and how many writes to the cache this reader had made by then, out of
    /// `columns_cache_writes`. A later range in those stripes takes its entries from the lookup, see
    /// `startColumnsCacheRange`.
    size_t looked_up_end_stripe = 0;
    bool looked_up_stripes_valid = false;
    size_t lookup_writes = 0;
    size_t columns_cache_writes = 0;

    /// `flushPendingColumnsCacheWrites`, counting the writes in `columns_cache_writes`.
    void flushColumnsCacheWrites();

    /// The same, unless every queued entry is of the stripe of `next_mark`, where the read goes on or where the
    /// next range of it can begin. The cache merges the runs of granules of a stripe into one entry at the cost of
    /// a copy of the rows it holds of the stripe (see `ColumnsCache::mergeEntries`), so the runs that the ranges of
    /// one read leave in a stripe are written together, when the read is past the stripe or over.
    void flushColumnsCacheWritesBefore(size_t next_mark);

    /// Whether the current range is read from the part as without the cache, see `isRangeReadFromPartOnly`.
    bool range_read_from_part_only = false;
    bool isRangeReadFromPartOnly() const;
    size_t readRowsFromPartOnly(size_t max_rows_to_read, MutableColumns & res_columns, Columns & shared_columns);

    const ColumnsCache::MappedPtr & cachedEntryFor(size_t pos, size_t mark) const;
    bool isGranuleColumnCached(size_t pos, size_t mark) const;

    /// The run of granules being copied for the cache, if any: consecutive granules of one
    /// stripe, read from the part for the same columns, from the first row of the first one.
    /// `accumulated_next_mark` is the granule whose rows are being appended and
    /// `accumulated_offset` how many of them are there; the columns hold the rows so far
    /// (nullptr for the columns that are not read from the part).
    bool accumulating = false;
    size_t accumulated_stripe = 0;
    size_t accumulated_first_mark = 0;
    size_t accumulated_next_mark = 0;
    size_t accumulated_offset = 0;
    std::vector<bool> accumulated_from_disk;
    MutableColumns accumulated_columns;

    /// Begin a new contiguous mark range at `from_mark`, or re-enter the current one there: write
    /// what was read so far, look the stripes of a new range up in the cache and reset the cursor.
    void startColumnsCacheRange(size_t from_mark, size_t end_mark, size_t num_columns);

    /// Look the granules [first_mark, end_mark) up in the cache for every regular column. Returns
    /// the entries per column and per stripe, and per granule how many regular columns are cached.
    void lookupColumnsCache(
        size_t first_mark, size_t end_mark, size_t num_columns,
        std::vector<std::vector<ColumnsCache::MappedPtr>> & entries, std::vector<UInt32> & cached_columns);

    /// Wait for other readers' fills of the block's stripes and claim those it reads whole and will write,
    /// see `ColumnsCache::claimFills`. The block touches the granules [first_mark, end_mark) and reads
    /// [complete_first_mark, complete_end_mark) in full. The claims must be released by the end of the block.
    ColumnsCacheFillClaims claimColumnsCacheFills(size_t first_mark, size_t end_mark, size_t complete_first_mark, size_t complete_end_mark);

    bool willWriteColumnsCacheStripe(size_t stripe);

    /// Add the granules in [begin, end) that the entries hold to the per-granule counts of cached
    /// columns, which start at `counts_first_mark`.
    static void countCachedGranules(
        std::span<const ColumnsCache::MappedPtr> entries, size_t counts_first_mark, size_t begin, size_t end, std::vector<UInt32> & cached_columns);

    /// Per stripe of the range, `ColumnsCache::releasedFills` as of its last lookup.
    std::vector<UInt64> stripes_released_fills_seen;

    /// Running averages of the time and of the values of the reads of this reader, 0 before the first one,
    /// see `ColumnsCache::readNanosecondsPerValue`.
    double read_nanoseconds_average = 0;
    double read_values_average = 0;

    /// Look the stripes up again after other readers wrote them.
    void refreshColumnsCacheStripes(size_t first_stripe, size_t end_stripe);

    /// Whether the granules [begin, end) of a lookup can be served from the cache as a whole.
    bool allGranulesServed(const std::vector<UInt32> & cached_columns, size_t begin, size_t end) const;

    /// Whether the first mark range of this reader can be served from the cache as a whole
    /// *without touching a single stream of it*, and so need not be prefetched.
    /// See `prefetchBeginOfRange`.
    bool canServeFirstRangeFromCache();

    /// Read up to `max_rows_to_read` rows granule by granule, from the cache or from the part.
    size_t readRowsWithColumnsCache(size_t max_rows_to_read, MutableColumns & res_columns, Columns & shared_columns);

    /// Append the `rows` rows starting at row `row_begin` of the part - which lie in the stripe of
    /// granule `first_mark` - to the regular result columns whose entry covers them. Rows that are
    /// a whole entry of an empty result column are not copied: the entry's column goes to
    /// `shared_columns`.
    void serveRowsFromColumnsCache(size_t first_mark, size_t row_begin, size_t rows, MutableColumns & res_columns, Columns & shared_columns);

    /// Whether every regular column of the stripe is served from the cache.
    bool isColumnsCacheStripeServed(size_t stripe);

    /// Whether the cache has room for the entry of the whole stripe of every regular column that it does not hold all of
    /// yet, estimated from the sizes of the columns in the part, see `ColumnsCache::hasRoomForEntry`.
    bool columnsCacheKeepsStripe(size_t stripe);

    /// The uncompressed bytes per row of each column in the part, for `columnsCacheKeepsStripe`; filled on first use.
    std::vector<double> part_bytes_per_row;

    void resetAccumulation();

    /// Copy the rows [offset, offset + rows) of granule `mark`, just read from the part, for the
    /// cache: they are at `sizes_before_reading[pos] + row_in_run` of every result column read
    /// from the part (`from_disk`), followed by `rows_left_in_run - rows` more rows of the run read
    /// from the part by this call. A run of granules read to their end becomes an entry when its
    /// stripe ends, when the range ends, or when the run is broken.
    void accumulateRowsForColumnsCache(
        size_t mark,
        size_t offset,
        size_t rows,
        size_t granule_rows,
        size_t row_in_run,
        size_t rows_left_in_run,
        const std::vector<bool> & from_disk,
        const std::vector<size_t> & sizes_before_reading,
        const MutableColumns & res_columns);

    /// Turn the granules of the accumulated run that were read to their end into entries.
    void finishAccumulatedGranules();

    /// The granules [first_mark, end_mark), all `rows` of them, were just read from the part into
    /// empty result columns. If they are a whole stripe, or the beginning of one where the range
    /// ends, queue the result columns themselves as entries, move them to `shared_columns`, and
    /// return true; also true when the cache does not admit them, so they are not copied either.
    bool writeStripeToColumnsCache(
        size_t first_mark,
        size_t end_mark,
        size_t rows,
        const std::vector<bool> & from_disk,
        const std::vector<size_t> & sizes_before_reading,
        MutableColumns & res_columns,
        Columns & shared_columns);
};

}
