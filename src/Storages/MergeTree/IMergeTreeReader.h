#pragma once

#include <Core/NamesAndTypes.h>
#include <Storages/MergeTree/MergeTreeReaderStream.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/IMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/ColumnsCache.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

namespace DB
{

class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;

using VirtualFields = std::unordered_map<String, Field>;
using ValueSizeMap = std::map<std::string, double>;

/// Reads the data between pairs of marks in the same part. When reading consecutive ranges, avoids unnecessary seeks.
/// When ranges are almost consecutive, seeks are fast because they are performed inside the buffer.
/// Avoids loading the marks file if it is not needed (e.g. when reading the whole part).
class IMergeTreeReader : private boost::noncopyable
{
public:
    using DeserializeBinaryBulkStateMap = std::unordered_map<std::string, ISerialization::DeserializeBinaryBulkStatePtr>;
    using FileStreams = std::map<std::string, std::unique_ptr<MergeTreeReaderStream>>;

    IMergeTreeReader(
        MergeTreeDataPartInfoForReaderPtr data_part_info_for_read_,
        const NamesAndTypesList & columns_,
        const VirtualFields & virtual_fields_,
        const StorageSnapshotPtr & storage_snapshot_,
        const MergeTreeSettingsPtr & storage_settings_,
        UncompressedCache * uncompressed_cache_,
        ColumnsCache * columns_cache_,
        MarkCache * mark_cache_,
        const MarkRanges & all_mark_ranges_,
        const MergeTreeReaderSettings & settings_,
        const ValueSizeMap & avg_value_size_hints_ = ValueSizeMap{});

    /// Return the number of rows has been read or zero if there is no columns to read.
    /// If continue_reading is true, continue reading from last state, otherwise seek to from_mark.
    /// current_range_last_mark is the end mark of the contiguous mark range being read
    /// (<= the last mark of the current read task; equal to it when the task is one
    /// contiguous range). It bounds caching of deserialized columns, which must not
    /// span the gaps between ranges of a multi-range task. 0 means unknown. A call with
    /// `continue_reading == false` and the same `current_range_last_mark` seeks forward
    /// within that range, after rows were skipped.
    /// `res_columns` are the columns the reader fills. `shared_columns`, of the same size, are the
    /// columns it shares with the columns cache instead, which must not be modified: for every
    /// position at most one of the two is set.
    virtual size_t readRows(size_t from_mark, size_t current_range_last_mark,
                            bool continue_reading, size_t max_rows_to_read,
                            MutableColumns & res_columns, Columns & shared_columns) = 0;

    [[nodiscard]] virtual bool canReadIncompleteGranules() const = 0;

    /// This is a special case for the filter-only reader, when no other filtration is potentially applied.
    /// So we must always apply filter into the RangeReader.
    [[nodiscard]] virtual bool mustApplyFilter() const { return false; }

    [[nodiscard]] virtual size_t getResultColumnCount() const { return getColumns().size(); }

    /// The number of granules in a stripe of the columns cache for this part, 0 if the reader does
    /// not use the cache. See `ColumnsCacheStripes`.
    [[nodiscard]] virtual size_t getColumnsCacheStripeMarks() const { return 0; }

    /// Whether a block of the whole stripe of `mark` takes no memory beyond what the columns cache
    /// holds anyway: the stripe is served from the cache, or is going to be written to it.
    virtual bool canReadWholeColumnsCacheStripe(size_t /*mark*/) { return false; }

    [[nodiscard]] virtual bool producesFilterOnly() const { return false; }

    virtual ~IMergeTreeReader() = default;

    [[nodiscard]] const ValueSizeMap & getAvgValueSizeHints() const;

    /// Add virtual columns that are not present in the block.
    void fillVirtualColumns(Columns & columns, size_t rows) const;

    /// Add columns from ordered_names that are not present in the block.
    /// Missing columns are added in the order specified by ordered_names.
    /// num_rows is needed in case if all res_columns are nullptr.
    /// `previous_step_columns` names columns produced by earlier reader-chain steps; a subcolumn
    /// whose parent is among them is deferred to evaluateMissingDefaults instead of default-filled.
    void fillMissingColumns(
        Columns & res_columns, bool & should_evaluate_missing_defaults, size_t num_rows,
        const NameSet & previous_step_columns = {}) const;
    /// Evaluate defaulted columns if necessary.
    /// If `intermediates` is passed, adds to it the columns the part does not store that were evaluated here
    /// from their `DEFAULT`, including the ones a requested `DEFAULT` reads, unless it has them.
    void evaluateMissingDefaults(Block additional_columns, Columns & res_columns, size_t num_rows, Block * intermediates = nullptr) const;

    /// Evaluates the `DEFAULT` expressions of `columns_to_evaluate` (a subset of the requested
    /// columns, present in `block`) once more and replaces their values in `block`. The other
    /// columns of `block` are the inputs of the expressions. Used after patch parts have
    /// overwritten a column that such an expression reads.
    void evaluateDefaults(Block & block, const NamesAndTypesList & columns_to_evaluate) const;

    /// Returns the columns of `candidates`, which the part does not store, whose `DEFAULT` expression
    /// reads one of `changed_columns`, directly or through another `DEFAULT` column the part does not
    /// store. Only those have to be evaluated again after `changed_columns` are patched: evaluating
    /// any other one again would change the value of a non-deterministic `DEFAULT` such as `rand()`.
    /// A column of the sorting key is never among them: the rows of the part are sorted by the value its
    /// `DEFAULT` gave, and ordered reads and merges rely on that order, so it keeps that value.
    /// The columns of `stop_at` are taken as they are: the columns reading `changed_columns` only through them are not returned.
    NameSet getDefaultsDependingOn(const NameSet & candidates, const NameSet & changed_columns, const NameSet & stop_at = {}) const;

    /// Returns the columns read by the `DEFAULT` expressions of the columns the part does not store, by their names
    /// both as written and in storage. Unless a patch part may overwrite one of them, `getDefaultsDependingOn`
    /// returns nothing for this part, whatever is patched. The expressions of the sort-key columns do not count.
    Names getColumnsReadByMissingDefaults() const;

    /// Whether `name` is a column of the table, or a subcolumn of one, that the part does not store and that has no `DEFAULT`
    /// expression of its own. Such a column is filled with the default of its type on read, by `fillMissingColumns`.
    bool isMissingWithoutDefault(const String & name) const;

    /// Whether the `DEFAULT` expression of a sort-key column the part does not store reads `name`, directly or through
    /// another `DEFAULT` column the part does not store. Such a sort-key column keeps the value its `DEFAULT` gave before
    /// the patches, see `getDefaultsDependingOn`.
    bool isReadByMissingSortingKeyDefault(const String & name) const;

    /// Whether `name`, or the column `name` is a subcolumn of, is read by the sorting key. Such a column keeps
    /// the value its `DEFAULT` gave, see `getDefaultsDependingOn`.
    bool isSortingKeyColumn(const String & name) const;

    /// Returns the columns absent in `block` whose `DEFAULT` the expressions of `columns` read, directly or
    /// through another such column, and the absent parents with a `DEFAULT` of the subcolumns of `columns`, ordered so that
    /// a column goes after the ones its expression reads. `evaluateDefaults` would evaluate them anew for each column it is called for.
    NamesAndTypesList getMissingDefaultInputs(const NamesAndTypesList & columns, const Block & block) const;

    /// Returns the columns the `DEFAULT` expression of `name` reads directly, both as written and as their names
    /// in storage. For a subcolumn, which `evaluateDefaults` takes from its parent, the parent is among them too.
    NameSet getDefaultExpressionInputs(const String & name) const;

    /// Returns `columns` ordered so that a column goes after the others of `columns` its `DEFAULT` expression reads,
    /// directly or through another `DEFAULT` column the part does not store, and a subcolumn goes after its parent.
    /// Keeps the order of `columns` otherwise.
    NamesAndTypesList orderByDefaultDependencies(const NamesAndTypesList & columns) const;

    /// Whether `fillMissingColumns` may leave a requested column to `evaluateMissingDefaults`.
    bool mayEvaluateMissingDefaults() const;

    /// If part metadata is not equal to storage metadata,
    /// then try to perform conversions of columns.
    void performRequiredConversions(Columns & res_columns) const;

    [[nodiscard]] ALWAYS_INLINE const NamesAndTypesList & getColumns() const { return data_part_info_for_read->isWidePart() ? converted_requested_columns : original_requested_columns; }
    [[nodiscard]] size_t numColumnsInResult() const { return getColumns().size(); }

    /// The requested columns as they were passed, without converting the flattened fields of `Nested`
    /// to subcolumns: the `DEFAULT` of a field such as `n.z` is registered under that name.
    const NamesAndTypesList & getOriginalRequestedColumns() const { return original_requested_columns; }

    /// Returns column names and types as they are stored on disk (may differ from requested types
    /// when there are pending type-changing mutations). Used to build correct `ColumnsWithTypeAndName`
    /// before `performRequiredConversions` is applied.
    [[nodiscard]] const NamesAndTypes & getColumnsToRead() const { return columns_to_read; }

    /// Columns for which only a part of the streams is read (e.g. only the offsets of an array
    /// whose data is missing from the part). Such columns are not fully populated until
    /// `fillMissingColumns` runs and must not be consumed as regular columns before that.
    [[nodiscard]] const NameSet & getPartiallyReadColumns() const { return partially_read_columns; }

    /// Registers the ranges of the compressed blocks loaded since the previous call (from the uncompressed cache too) in the
    /// `ReadRangesRegistry` of `setReadRangesRegistry`.
    virtual void registerReadRanges() = 0;

    /// Enables `registerReadRanges`. The readers of a read share `registry`, so a block several of them load is counted
    /// once. A reader is reused only for the tasks of its read, so `registry` doesn't change.
    /// A granule served from the columns cache loads nothing from the part and could not be measured, so the reader stops
    /// reading from the cache; it still writes to it.
    virtual void setReadRangesRegistry(ReadRangesRegistryPtr registry)
    {
        chassert(!read_ranges_registry || read_ranges_registry == registry);
        read_ranges_registry = std::move(registry);
        columns_cache_reads_possible = false;
    }

    [[nodiscard]] size_t getFirstMarkToRead() const { return all_mark_ranges.front().begin; }

    MergeTreeDataPartInfoForReaderPtr data_part_info_for_read;

    virtual void prefetchBeginOfRange(Priority) {}

    MergeTreeReaderSettings & getMergeTreeReaderSettings() { return settings; }

    virtual bool canSkipMark(size_t) { return false; }

    /// Returns true if this reader can skip whole marks via `canSkipMark` for at least some inputs.
    /// Independent of any particular mark index. Used by callers that need to know upfront whether
    /// the reader chain may filter marks before the PREWHERE step runs — for example, to decide
    /// whether `read_mark_ranges` with `row_count == 0` can be attributed to the PREWHERE predicate.
    [[nodiscard]] virtual bool canSkipAnyMark() const { return false; }

    /// Like `canSkipAnyMark`, but leaving out the marks skipped only because every row of the mark lies beyond a
    /// running top-K threshold (by the primary key). The `__topKFilter` in PREWHERE drops the rows of such a mark
    /// anyway, so the mark can still be attributed to a PREWHERE that holds this filter.
    [[nodiscard]] virtual bool canSkipAnyMarkBesidesTopKPrimaryKey() const { return canSkipAnyMark(); }

    virtual void updateAllMarkRanges(const MarkRanges & ranges);

    /// The mark ranges the reader reads until the next call; null = the whole part.
    /// Readers with streams pass it on to them.
    virtual void updateReadRequestMap(MarkRangesPtr request_map);

    [[nodiscard]] const StorageSnapshotPtr & getStorageSnapshot() const { return storage_snapshot; }

    /// Read hints (currently vector-search results) are per-reader state: they are set once after the
    /// reader is created and consumed later by `MergeTreeRangeReader`. They live on the reader rather
    /// than on the shared `data_part_info_for_read`, which is one object per part and would otherwise
    /// be mutated concurrently when several tasks read the same part from different threads.
    void setReadHints(const RangesInDataPartReadHints & read_hints_, const NamesAndTypesList & read_columns)
    {
        if (read_columns.contains("_distance") || read_hints_.use_vector_search_result_filter)
            read_hints = read_hints_;
    }

    [[nodiscard]] const RangesInDataPartReadHints & getReadHints() const { return read_hints; }

protected:
    /// Creates a context copy with experimental settings enabled.
    /// Used when compiling default or virtual-column expressions at read time.
    [[nodiscard]] ContextPtr createContextForDefaultExpressions() const;

    /// Builds a ColumnsDescription that includes both the storage metadata columns and any virtual
    /// columns that carry a default expression. Required by evaluateMissingDefaults so that it can
    /// resolve default expressions for virtual columns.
    [[nodiscard]] ColumnsDescription buildCombinedColumnsForDefaultExpressions() const;

    /// The expressions that compute the missing `requested_columns` from `input`, null if there is nothing to compute.
    /// They are analyzed once for all blocks of the same structure.
    [[nodiscard]] ExpressionActionsPtr getMissingDefaultsActions(const Block & input, const NamesAndTypesList & requested_columns) const;

    /// Returns true if requested column is a subcolumn with offsets of Array which is part of Nested column.
    /// Throws if a column of that Nested takes the name of the offsets.
    [[nodiscard]] bool isSubcolumnOffsetsOfNested(const String & name_in_storage, const NameAndTypePair & required_column) const;

    /// Returns true if the table or the part has a column named like the shared offsets of the Nested column (`n.size0`).
    [[nodiscard]] bool isNameOfNestedOffsetsTaken(const String & nested_name, const String & subcolumn_name) const;

    /// The substreams read for a column are cached under this name, so that a substream shared by several columns is
    /// read from its stream once. It is the name of the column in the storage, and the name of the Nested column for
    /// the subcolumn with the offsets of its array (`n` for `n.x.size0`): the offsets are shared with the other arrays
    /// of the Nested column, which are read as its subcolumns.
    [[nodiscard]] String getNameOfSubstreamsCache(const NameAndTypePair & column_in_part) const;

    /// Returns the string value filter to apply during deserialization of the column, or nullptr.
    /// Takes the column as it is named in the part (an element of `columns_to_read`).
    /// See `MergeTreeReaderSettings::string_value_filters`.
    [[nodiscard]] StringValueFilterPtr getStringValueFilter(const NameAndTypePair & column_in_part) const;

    void checkNumberOfColumns(size_t num_columns_to_read) const;

    /// See `setReadRangesRegistry`.
    ReadRangesRegistryPtr read_ranges_registry;

    /// The hash of the path of the part, which the keys of its files in `read_ranges_registry` are made of.
    [[nodiscard]] UInt64 getReadRangesPartHash();
    std::optional<UInt64> read_ranges_part_hash;

    [[nodiscard]] String getMessageForDiagnosticOfBrokenPart(size_t from_mark, size_t max_rows_to_read) const;

    /// avg_value_size_hints are used to reduce the number of reallocations when creating columns of variable size.
    ValueSizeMap avg_value_size_hints;
    /// Stores states for IDataType::deserializeBinaryBulk for regular columns.
    DeserializeBinaryBulkStateMap deserialize_binary_bulk_state_map;
    /// The same as above, but for subcolumns.
    DeserializeBinaryBulkStateMap deserialize_binary_bulk_state_map_for_subcolumns;
    DeserializeBinaryBulkStateMap cached_deserialize_binary_bulk_state_map_for_subcolumns;

    /// The columns of the part without those that pending mutations drop: the part is read as the mutations will
    /// leave it. Set only if a requested column is in the `Nested` of such a column, the second one only if a wide part
    /// collects `Nested` columns.
    std::optional<ColumnsDescription> stored_columns_without_dropped;
    std::optional<ColumnsDescription> part_columns_without_dropped;

    /// The columns of the part as they are stored (not collected into `Nested`).
    [[nodiscard]] const ColumnsDescription & getStoredColumns() const;

   /// Actual columns description in part.
    const ColumnsDescription & part_columns;
    /// Actual column names and types of columns in part, which may differ from table metadata.
    NamesAndTypes columns_to_read;
    /// Actual serialization of columns in part.
    Serializations serializations;
    SerializationByName serializations_of_full_columns;

    UncompressedCache * const uncompressed_cache;
    ColumnsCache * const columns_cache;
    MarkCache * const mark_cache;

    MergeTreeReaderSettings settings;
    MergeTreeSettingsPtr storage_settings;

    const StorageSnapshotPtr storage_snapshot;
    MarkRanges all_mark_ranges;
    MarkRangesPtr read_request_map;
    /// Last mark of `all_mark_ranges`, used as the right bound of ranged read requests on remote disks.
    /// Cached because the ranges can contain thousands of fragments and the bound is needed on every read.
    size_t last_mark_to_read = 0;

    /// Per-reader read hints (see setReadHints/getReadHints above).
    RangesInDataPartReadHints read_hints;

    /// Results of `getMissingDefaultsActions` by the names and types of the columns.
    /// There are two if patch parts are applied by sorting key columns missing in the part: these columns
    /// are computed first, and then are in the block for which the other missing columns are computed.
    mutable UnorderedMapWithMemoryTracking<String, ExpressionActionsPtr> missing_defaults_actions;

    /// Column, serialization and level (of nesting) of column
    /// which is used for reading offsets for missing nested column.
    struct ColumnForOffsets
    {
        NameAndTypePair column;
        SerializationPtr serialization;
        size_t level = 0;
    };

    /// In case of part of the nested column does not exist, offsets should be
    /// read, but only the offsets for the current column, that is why it
    /// returns pair of size_t, not just one.
    [[nodiscard]] std::optional<ColumnForOffsets> findColumnForOffsets(const NameAndTypePair & column);

    NameSet partially_read_columns;

    /// Alter conversions, which must be applied on fly if required
    AlterConversionsPtr alter_conversions;

    /// Returns true if the column at position @pos in columns_to_read was dropped
    /// by a pending mutation that hasn't been applied to this part yet.
    /// Such columns should not be read from the part; defaults should be used instead.
    [[nodiscard]] bool isColumnDroppedByPendingMutation(size_t pos) const;

    /// The same for the column of the part named @name_in_part.
    [[nodiscard]] bool isColumnDroppedByPendingMutation(const String & name_in_part) const;

    /// The names of the columns of `columns_to_read` that are missing from the part only because a pending mutation
    /// drops their column. Its files are still in the part, and they must not be read for them.
    NameSet columns_read_in_place_of_dropped;

    /// The names of the columns of `columns_to_read` that need the sizes of a `Nested` that no column of the part gives.
    NameSet columns_without_sizes_source;

    /// The names in the part of the columns that give the sizes of `nested_name`, the `Nested` of a requested column, or nullptr.
    [[nodiscard]] const NameSet * tryGetNestedSizesSourcesInPart(const String & nested_name);

    /// Returns true if the column at position @pos in columns_to_read is a system column that was invalidated.
    [[nodiscard]] bool isSystemColumnInvalidated(size_t pos) const;

    /// Same as `IDataType::hasSubcolumn` for the column @name_in_part of the part, but without
    /// building a serialization of it when the part already holds one.
    [[nodiscard]] bool hasSubcolumnInPart(const String & name_in_part, const IDataType & type_in_part, const String & subcolumn_name) const;

    /// The columns cache, see `ColumnsCacheKey`. The state below is common to the readers of wide
    /// and compact parts; how a read is served from the cache and written to it is up to each of them.

    /// Decide whether this reader can use the cache: the cache is on, and the part is of a table
    /// with a UUID (the key of the cache). `can_read` is false for a reader that cannot serve a granule from the cache, but can still write to it.
    /// Must be called from the constructor of the derived reader, before anything is read.
    void initColumnsCache(bool can_read);

    /// Whether a deferred write may begin or go on: the query-wide budgets may have run out.
    [[nodiscard]] bool canWriteToColumnsCache() const;

    /// Whether the cache admits the stripe, see `ColumnsCache::shouldAdmit`: decided once per stripe, when the
    /// block that reads it is sized (see `canReadWholeColumnsCacheStripe`), and the same decision when it is written.
    bool admitStripeToColumnsCache(size_t stripe);

    /// Queue an entry for the granules [first_mark, end_mark) of the result column at `pos`.
    void addPendingColumnsCacheEntry(size_t pos, size_t first_mark, size_t end_mark, ColumnPtr column);

    /// Write the pending entries to the cache.
    void flushPendingColumnsCacheWrites();

    /// Append the `rows` rows starting at row `row_begin` of the part, which `entry` holds, to the
    /// result column at `pos`. Rows that are the whole entry, for an empty result column, are not
    /// copied: the entry's column goes to `shared_columns`.
    void serveRowsFromColumnsCacheEntry(
        const ColumnsCacheEntry & entry, size_t pos, size_t row_begin, size_t rows, MutableColumns & res_columns, Columns & shared_columns) const;

    /// Rows are about to be appended to the result column at `pos`. A column shared with the columns
    /// cache is not modified: the rows go to a copy of it.
    static IColumn::MutablePtr & takeColumnForAppending(MutableColumns & res_columns, Columns & shared_columns, size_t pos);

    /// Whether the rows of the column are not a function of the row range they are read for, so an
    /// entry written by one read would be wrong for another: the distinct-paths subcolumn of a `JSON`
    /// column (`ObjectDistinctPaths`) emits the path names of the part once per reader and the shared
    /// data paths per call, rather than a value per row. It is recognized by its name: a typed path
    /// spelled the same way is a regular column, and not caching it costs nothing but the caching.
    static bool isColumnNotCacheable(const NameAndTypePair & column);

    /// The distinct-paths subcolumn of a `JSON` column, see `isColumnNotCacheable`.
    static bool isDistinctPathsSubcolumn(const NameAndTypePair & column);

    /// Whether the subcolumn holds the value of a block in its first row and nothing in the other rows, as the
    /// distinct-paths subcolumn does: a frozen default of it is padded with empty rows instead of being replicated.
    static bool isOncePerBlockSubcolumn(const NameAndTypePair & column);

    bool columns_cache_reads_possible = false;
    bool columns_cache_writes_possible = false;

    /// How the marks of the part are cut into stripes, and the identity of every result column
    /// for the cache. See `ColumnsCacheKey`.
    ColumnsCacheStripes stripes;
    std::vector<UInt128> column_identities;

    /// The name of the part in the cache, see `getColumnsCachePartName`.
    String columns_cache_part_name;

    /// Names of the result columns as the query requests them, position by position with
    /// `columns_to_read`, which holds the names in the part: for a column renamed after the part
    /// was written, the part still knows it by its old name. Cache entries are listed under the
    /// requested name, so `system.columns_cache` and its access checks see the column as the
    /// current schema names it, and are identified also by the name in the part: which column of
    /// the part a requested name reads depends on the pending renames, and `KILL MUTATION` can
    /// drop one without changing the schema.
    Names requested_column_names;

    /// Invalidation generation captured once when the reader was created, not per mark range.
    /// Passed to ColumnsCache::setMany so a deferred write is dropped if the table was
    /// invalidated (e.g. RENAME COLUMN), or the whole cache dropped by `SYSTEM DROP
    /// COLUMNS CACHE`, after the read began. See getInvalidationGeneration.
    UInt64 cache_table_generation = 0;

    std::optional<std::pair<size_t, bool>> stripe_admission;

    /// Entries ready to be written, written together by `flushPendingColumnsCacheWrites`.
    std::vector<ColumnsCache::MappedPtr> pending_entries;

private:
    friend class MergeTreeReaderIndex;
    friend class MergeTreeReaderTextIndex;

    /// Returns actual column name in part, which can differ from table metadata.
    [[nodiscard]] String getColumnNameInPart(const NameAndTypePair & required_column) const;
    /// @nested_leaf_in_part, when given, receives the name in the part of the flattened column (such as `n.x`) of the leaf of
    /// a `Nested` column that @required_column is requested from as a subcolumn, or nothing if it is not such a column.
    [[nodiscard]] std::pair<String, String> getStorageAndSubcolumnNameInPart(
        const NameAndTypePair & required_column, std::optional<String> * nested_leaf_in_part = nullptr) const;

    /// The column and its serialization as they are in the part, both of which can differ from table metadata.
    struct ColumnAndSerializationInPart
    {
        NameAndTypePair column;
        SerializationPtr serialization;
        bool frozen = false; /// absent from the part, with a marker of the type whose default the values are
        bool in_place_of_dropped = false; /// absent from the part because a pending mutation drops its column
        bool storage_column_missing = false; /// absent from the part together with its column in storage
    };

    /// Resolves both at once: they share the lookup of the column in the part and, for a subcolumn, the
    /// enumeration of its parent.
    [[nodiscard]] ColumnAndSerializationInPart getColumnAndSerializationInPart(const NameAndTypePair & required_column) const;

    /// Returns actual column name and type in part, which can differ from table metadata.
    [[nodiscard]] NameAndTypePair getColumnInPart(const NameAndTypePair & required_column) const;
    /// Returns actual serialization in part, which can differ from table metadata.
    [[nodiscard]] SerializationPtr getSerializationInPart(const NameAndTypePair & required_column) const;

    /// The column of the part under the given (column name, subcolumn name), or nothing when it has no such
    /// column or subcolumn.
    /// @requested_as_nested tells that the column is a subcolumn of a `Nested` column, whose leaf is stored in the part
    /// as the flattened column @nested_leaf_in_part (if the requested name matches a leaf).
    [[nodiscard]] std::optional<NameAndTypePair> tryGetColumnInPart(
        const String & name_in_storage,
        const String & subcolumn_name,
        bool requested_as_nested,
        const std::optional<String> & nested_leaf_in_part) const;

    /// The serialization of @column_in_part the part holds (composed for a subcolumn), or null when the part holds
    /// none for it or when it is not safe to share with the other readers.
    [[nodiscard]] SerializationPtr tryGetSerializationFromPart(const NameAndTypePair & column_in_part) const;

    /// Columns that are requested to read.
    NamesAndTypesList original_requested_columns;

    /// The same as above but with converted Arrays to subcolumns of Nested.
    NamesAndTypesList converted_requested_columns;

    /// For a column of `converted_requested_columns` that is a subcolumn of a `Nested` column only after the conversion,
    /// the name in storage of the requested column, which is the flattened column of its leaf: `n.x` for the subcolumn
    /// `n.x.y.z`, requested as the subcolumn `y.z` of `n.x`. The leaf cannot always be found in the `Nested` type alone,
    /// because the leaves `x` and `x.y` may both be requested (see `getNestedLeafLength`).
    std::unordered_map<String, String> nested_leaf_of_converted_column;

    std::optional<std::unordered_map<String, NameSet>> nested_sizes_sources_in_part;

    /// A requested column that the part omits with a frozen default (see `SerializationInfoByName::MissingColumnInfo`).
    struct FrozenColumn
    {
        size_t index; /// position in `converted_requested_columns`
        String name_in_storage; /// the current name of the column
        bool is_subcolumn; /// a subcolumn was requested, not the whole column
        ColumnPtr default_row; /// one row of the default of the requested column or subcolumn
        bool once_per_block; /// the row is the value of a whole block, the other rows stay empty (see `isOncePerBlockSubcolumn`)
    };

    /// Resolved once per reader, from the lookup of the columns in the part: `fillMissingColumns` only replicates the
    /// one-row defaults on every read step.
    VectorWithMemoryTracking<FrozenColumn> frozen_columns;

    mutable std::optional<bool> may_evaluate_missing_defaults;

    /// String value filters from `settings.string_value_filters` for the columns that pass all
    /// the applicability checks, keyed by the column name in the part. Filled in the constructor.
    std::unordered_map<String, StringValueFilterPtr> string_value_filters_by_part_column_name;

    /// Fields of virtual columns that were filled in previous stages.
    VirtualFields virtual_fields;

    /// The `DEFAULT` expressions of the table, analyzed once per reader rather than for each block:
    /// the defaults are evaluated again after patches for every block read.
    struct DefaultExpressionsGraph
    {
        ColumnsDescription combined_columns;
        /// The source columns the `DEFAULT` expression of a column reads, as written.
        std::unordered_map<String, NameSet> required_columns;
        /// The columns of `required_columns` the part does not store: their values come from their `DEFAULT`.
        NameSet missing_in_part;
        /// The columns the part does not store whose `DEFAULT` expression reads a column, by the name of that
        /// column both as written and in storage. The sort-key columns are not among them, see `getDefaultsDependingOn`.
        std::unordered_map<String, std::vector<String>> missing_readers;
        /// The names in storage of the columns above and of the columns their expressions read.
        std::unordered_map<String, String> names_in_storage;
        /// The names in storage of the columns the sorting key reads.
        NameSet sorting_key_columns;

        String getNameInStorage(const String & name) const;
    };

    const DefaultExpressionsGraph & getDefaultExpressionsGraph() const;

    /// Whether the reader takes the values of the column `name` (a name in storage) from the part.
    bool isStoredInPart(const String & name) const;

    /// Returns the names in storage of the columns the `DEFAULT` of `name_in_storage` reads, directly or
    /// through another `DEFAULT` column the part does not store.
    static NameSet getDefaultInputsInStorage(const DefaultExpressionsGraph & graph, const String & name_in_storage);

    mutable std::unique_ptr<DefaultExpressionsGraph> default_expressions_graph;
};

using MergeTreeReaderPtr = std::unique_ptr<IMergeTreeReader>;

MergeTreeReaderPtr createMergeTreeReader(
    const MergeTreeDataPartInfoForReaderPtr & read_info,
    const NamesAndTypesList & columns,
    const StorageSnapshotPtr & storage_snapshot,
    const MergeTreeSettingsPtr & storage_settings,
    const MarkRanges & mark_ranges,
    const VirtualFields & virtual_fields,
    UncompressedCache * uncompressed_cache,
    ColumnsCache * columns_cache,
    MarkCache * mark_cache,
    DeserializationPrefixesCache * deserialization_prefixes_cache,
    const MergeTreeReaderSettings & reader_settings,
    const ValueSizeMap & avg_value_size_hints,
    const ReadBufferFromFileBase::ProfileCallback & profile_callback);

struct IndexReadTask;

MergeTreeReaderPtr createMergeTreeReaderIndex(
    const IMergeTreeReader * main_reader,
    const IndexReadTask & index_read_task,
    const NamesAndTypesList & columns_to_read,
    const IndexGranulesMap & index_granules);
}
