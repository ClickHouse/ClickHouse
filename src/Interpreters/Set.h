#pragma once

#include <QueryPipeline/SizeLimits.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/SetKeys.h>
#include <Core/PlainRanges.h>
#include <Storages/MergeTree/BoolMask.h>

#include <Common/callOnce.h>
#include <Common/SharedMutex.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ProcessorMemoryStats.h>
#include <Interpreters/castColumn.h>
#include <Columns/ColumnNullable.h>
#include <Common/Logger_fwd.h>

#include <optional>


namespace DB
{

struct Range;
using Ranges = VectorWithMemoryTracking<Range>;

struct NonClearableSet;
template <typename Variant> struct SetVariantsTemplate;
using SetVariants = SetVariantsTemplate<NonClearableSet>;

class Context;
class IFunctionBase;
using FunctionBasePtr = std::shared_ptr<const IFunctionBase>;
using Sizes = std::vector<size_t>;

struct ColumnWithTypeAndName;
using ColumnsWithTypeAndName = VectorWithMemoryTracking<ColumnWithTypeAndName>;

class AdaptiveSet;
class Chunk;
class DiskSet;
class DiskSetBuilder;
class TemporaryDataOnDiskScope;
using TemporaryDataOnDiskScopePtr = std::shared_ptr<TemporaryDataOnDiskScope>;
class QueryStatus;
using QueryStatusPtr = std::shared_ptr<QueryStatus>;

/// These settings decide when and where a `Set` spills to disk, as described at `Set::setSpillSettings`.
/// The defaults keep the set in memory.
struct SetSpillSettings
{
    /// The threshold of tracked query memory for automatic spilling. With 0, only explicit requests spill.
    size_t max_bytes_before_external_set = 0;

    /// Holds the runs of the external sort and the finished set.
    TemporaryDataOnDiskScopePtr tmp_data;
    size_t min_free_disk_space = 0;

    /// This is the number of rows in the blocks that the external sort merges and in the moved key columns.
    size_t max_block_size = 0;

    /// The final merge of the set on disk reads at most this many temporary files at once, any number with 0
    /// (see `createDiskSetBuilder`).
    size_t max_merge_fan_in = 0;

    /// The Bloom filters of the blocks of the set on disk take at most this many bytes, as
    /// `createDiskSetBuilder` describes.
    size_t max_bytes_for_bloom_filter = 0;

    /// The cache of the blocks of the set on disk takes at most this many bytes, as
    /// `createDiskSetBuilder` describes.
    size_t max_bytes_for_cache = 0;
    QueryStatusPtr process_list_element;
};

/** Data structure for implementation of IN expression.
  */
class Set
{
public:
    /// 'fill_set_elements': in addition to hash table
    /// (that is useful only for checking that some value is in the set and may not store the original values),
    /// store all set elements in explicit form.
    /// This is needed for subsequent use for index.
    Set(const SizeLimits & limits_, size_t max_elements_to_fill_, bool transform_null_in_);

    ~Set();

    /// Configures when the set spills to disk. Call it before inserting rows. With a nonzero threshold, the
    /// set spills once it outgrows the threshold of tracked query memory: before inserting a chunk whose
    /// projected growth, plus the memory that spilling needs, exceeds the memory left under the threshold, or
    /// after inserting a chunk when query memory exceeds the threshold. Either way, the set spills only once
    /// its keys take as much memory as the smallest run of its builder, the smaller of 16 MiB and the
    /// threshold. The keys then go to a `DiskSet`, and explicit elements are dropped, as when there are more
    /// of them than `max_elements_to_fill`.
    /// Once on disk, the size limits apply to the distinct keys and to the memory of the set when the keys
    /// are merged into the file, so the set receives every chunk. In the `break` overflow mode, it then keeps
    /// the keys that come first in the order of their disk keys rather than the first ones to arrive. Disk
    /// keys keep the order of the keys that the set packs into integers in memory, numbers and `FixedString`
    /// values of at most 32 bytes in total, with `NULL` after the values, so these are the smallest keys.
    /// Other keys, such as `String`, are stored as 128-bit hashes, whose order is arbitrary.
    /// The memory of the set does not include its Bloom filters, which have a budget of their own.
    /// A set that stays in memory while it is filled is usually built before the rest of the query takes its
    /// memory, so it can also spill while it is used: when `execute` finds query memory above the threshold,
    /// counting the directory and the Bloom filters that the disk set will take, and the keys large enough to
    /// spill, the keys are written to a `DiskSet` while other lookups keep reading the keys in memory (the
    /// table, or the keys of an adaptive build), and the disk set then replaces them. The keys are final by
    /// then, so no size limit applies, and explicit elements stay, because their consumers read them without
    /// locking the set.
    /// With temporary storage configured, `spill` also accepts explicit scheduler requests in either phase,
    /// independently of the automatic threshold.
    void setSpillSettings(SetSpillSettings spill_settings_);

    ProcessorMemoryStats getMemoryStats() const;
    size_t spill(size_t at_least_bytes);
    const TemporaryDataOnDiskScope * getSpillScope() const { return spill_settings.tmp_data.get(); }

    bool transformNullIn() const { return transform_null_in; }

    /// Whether the set skips every row of a subquery with `header`. With `transform_null_in = 0`, a row with
    /// `NULL` in a key column gives no key (see `transform_null_in`), so a key column that holds only `NULL`,
    /// such as the constant of `SELECT a, CAST(NULL AS Nullable(UInt8))`, leaves the set empty.
    [[nodiscard]] bool skipsEveryRow(const Block & header) const;

    /** Set can be created either from AST or from a stream of data (subquery result).
      */

    /** Create a Set from stream.
      * Call setHeader, then call insertFromBlock for each block.
      */
    void setHeader(const ColumnsWithTypeAndName & header);

    /// Returns false, if some limit was exceeded and no need to insert more data.
    bool insertFromColumns(const Columns & columns);
    bool insertFromColumns(const Columns & columns, size_t max_keys, size_t & rows_taken);
    bool insertFromBlock(const ColumnsWithTypeAndName & columns);

    /// Keeps the elements of the set in explicit form. They are dropped once they exceed `elements_limits` (zero means no limit),
    /// as with `max_elements_to_fill`: the caller can use only elements within them. Unlike `limits`, these bound only the
    /// explicit elements: the set itself is built completely and filters rows as usual.
    void fillSetElements(const SizeLimits & elements_limits = {});
    bool insertFromColumns(const Columns & columns, SetKeyColumns & holder);
    void appendSetElements(SetKeyColumns & holder);

    /// Call after all blocks were inserted. To get the information that set is already created.
    void finishInsert();

    /// The functions of an adaptive build (see `IAdaptiveSetBuilder`), which gives the set all its keys at
    /// once instead of inserting columns.

    /// Returns the table of the set, whose method `setHeader` chose for the keys. The set has it from
    /// `setHeader` until an adaptive build or a spill replaces it, and throws `LOGICAL_ERROR` after that.
    [[nodiscard]] const SetVariants & getTable() const;

    /// Returns the size of a value of each key column of fixed size, which `setHeader` found (see
    /// `SetVariants::chooseMethod`).
    [[nodiscard]] const Sizes & getKeySizes() const { return key_sizes; }

    /// Puts the key columns of `columns`, which have the types of the header that `setHeader` got (up to
    /// `LowCardinality`), into `holder` as the set keeps them: without `LowCardinality` and wrappers, and
    /// with `transform_null_in = 0` as the nested columns of `Nullable` ones. Returns the null map of the
    /// rows with a `NULL` key in that case, which `holder` owns. This reads only what `setHeader` fixed, so
    /// threads may call it at the same time.
    std::optional<NullMapView> prepareKeyColumns(const Columns & columns, SetKeyColumns & holder) const;

    /// Returns the settings that `setSpillSettings` got.
    [[nodiscard]] const SetSpillSettings & getSpillSettings() const { return spill_settings; }

    /// The spill rules of the set, for keys that are still held elsewhere. Returns whether `bytes_in_memory`
    /// bytes of keys have to spill before `growth_bytes` more memory is taken (see `setSpillSettings`).
    [[nodiscard]] bool isSpillNeededFor(size_t bytes_in_memory, size_t growth_bytes = 0) const;

    /// Checks `rows` keys of `bytes` bytes against the size limits of the set: throws in the `throw` overflow
    /// mode, and otherwise returns whether they are within the limits.
    bool checkSizeLimits(size_t rows, size_t bytes) const;

    /// Returns the memory that a spill of keys given as integers of `key_bytes` bytes takes until the builder
    /// of the disk set writes its first run: the columns of `max_block_size` integers that the builder takes,
    /// and the run. `requested` tells whether the memory scheduler asked for the spill (see
    /// `getBuilderSpillThreshold`).
    [[nodiscard]] size_t estimateMemoryToSpillKeys(size_t key_bytes, bool requested) const;

    /// Creates an empty builder of a `DiskSet` for keys given as integers of `key_bytes` bytes, with the
    /// spill settings and the size limits of the set. `fixed_size_keys` tells whether the integers pack
    /// fixed-size keys, which compress, rather than hold hashes. `requested` is as for
    /// `estimateMemoryToSpillKeys`.
    [[nodiscard]] std::unique_ptr<DiskSetBuilder> createEmptyDiskSetBuilder(size_t key_bytes, bool fixed_size_keys, bool requested) const;

    /// Makes the set created with `adaptive_set_`, which holds all the keys of an adaptive build, in memory
    /// or on disk. The caller guarantees that the set has no keys yet and that its size limits throw: they
    /// apply to keys in memory here, which throws `SET_SIZE_LIMIT_EXCEEDED` when the keys exceed them, and
    /// the builder of keys on disk applied them already. Explicit elements are decoded from keys in memory,
    /// unless there are more than `max_elements_to_fill`, and the caller guarantees that they decode when the
    /// set keeps them. Keys on disk drop the elements, as when a set spills while it is filled.
    void finishWithAdaptiveSet(std::unique_ptr<AdaptiveSet> adaptive_set_);

    /// Makes the set created after an adaptive build that found no key: the set keeps its empty table. As in
    /// the ordinary build, the size limits apply to that table only when the subquery gave rows
    /// (`received_rows`), whose keys were all `NULL`.
    void finishWithoutAdaptiveSet(bool received_rows);

    /// finishInsert and isCreated are thread-safe
    bool isCreated() const { return is_created.load(); }

    /// Whether the set building was stopped early because of size limits with OverflowMode::BREAK.
    bool isTruncated() const { return is_truncated.load(); }

    void checkIsCreated() const;

    /** For columns of 'block', check belonging of corresponding rows to the set.
      * Return UInt8 column with the result.
      * A set in memory can spill to disk during the call, as described at `setSpillSettings`.
      * With `compare_nulls = false`, as for `in`, an outer NULL in a key component is not a member even of a
      * set that holds NULLs, such as a `Set` table.
      */
    ColumnPtr execute(const ColumnsWithTypeAndName & columns, bool negative, bool compare_nulls = true) const;

    bool hasNull() const;

    bool empty() const;
    size_t getTotalRowCount() const;
    size_t getTotalByteCount() const;
    /// Bytes of the stored elements (see `fillSetElements`), including string data. Valid while the set
    /// is being filled.
    size_t getSetElementsBytes() const;

    const DataTypes & getDataTypes() const { return data_types; }
    const DataTypes & getElementsTypes() const { return set_elements_types; }

    bool hasExplicitSetElements() const;
    bool hasSetElements() const { return !set_elements.empty(); }
    Columns getSetElements() const;

    /// The elements of a single-column set viewed as sorted, non-overlapping ranges, built once and
    /// shared afterwards. Deriving them costs one `Field` per element plus an O(N log N) sort, which is
    /// substantial for a large set, and every consumer of the same set derives exactly the same value —
    /// notably the two plan builds that automatic parallel replicas performs for one query.
    /// Returns null for a multi-column (tuple) set, which has no single-column range representation.
    std::shared_ptr<const PlainRanges> getPlainRanges() const;

    /// The explicit elements sorted by their columns in order (ascending, NULLs last), as `MergeTreeSetIndex` orders them.
    /// The copy is shared while someone holds it; the set keeps it only weakly.
    std::shared_ptr<const Columns> getSortedSetElements() const;

    void checkColumnsNumber(size_t num_key_columns) const;
    bool areTypesEqual(size_t set_type_idx, const DataTypePtr & other_type) const;
    void checkTypesEqual(size_t set_type_idx, const DataTypePtr & other_type) const;

    static DataTypes getElementTypes(DataTypes types, bool transform_null_in);

    /// Limitations on the maximum size of the set
    const SizeLimits limits;

    /** With `transform_null_in = 0`, an outer NULL in any key component excludes the row from the set
      * and never matches on lookup. With `transform_null_in = 1`, NULLs match in nullable key components
      * when the caller compares NULLs.
      * A NULL field inside a non-null tuple is part of that component's value in either mode.
      *
      * A more standard-compliant behavior would return NULL if the left-hand side is NULL and the set is not
      * empty, or if the left-hand side is not in the set but the set contains at least one NULL. It is more
      * complicated with tuples: `(1, NULL, 2) IN ((1, NULL, 3))` must return 0, but
      * `(1, NULL, 2) IN ((1, 1111, 2))` must return NULL. Such behavior is not implemented.
      */
    const bool transform_null_in;

    /// Explicit elements are dropped once the set has more keys, see `use_index_for_in_with_subqueries_max_values`. The set
    /// still filters rows, but index analysis cannot use it then.
    const size_t max_elements_to_fill;

private:
    size_t keys_size = 0;
    Sizes key_sizes;

    /// This holds the keys in memory, unless an adaptive build gave them (see `adaptive_set`). Spilling
    /// releases the table and its arena. Spilling while the set is used changes how the set stores its keys
    /// but not which keys it has, so `execute` stays `const`, and the members that `spillAfterBuild` replaces
    /// are `mutable`.
    mutable std::unique_ptr<SetVariants> data;

    /// They are kept after the build, so the set can spill while it is used.
    SetSpillSettings spill_settings;

    /// A set whose table spilled keeps its keys in the builder while it is filled, then in the finished disk
    /// set.
    std::unique_ptr<DiskSetBuilder> disk_set_builder;
    mutable std::unique_ptr<DiskSet> disk_set;

    /// Computes the disk keys of key columns. It is selected when the set spills.
    using ComputeDiskSetKeys = ColumnPtr (*)(const ColumnRawPtrs &, const Sizes &, size_t, std::optional<NullMapView>);
    mutable ComputeDiskSetKeys compute_disk_set_keys = nullptr;

    /// The keys that an adaptive build gave, in memory or on disk (see `finishWithAdaptiveSet`). It stays
    /// null when no row gives a key: the set then keeps its empty table. A spill while the set is used
    /// replaces the keys in memory with the same keys on disk.
    mutable std::unique_ptr<AdaptiveSet> adaptive_set;

    /// Set by the first lookup that finds that the set has to spill while it is used, and never reset. Only
    /// that lookup spills the set.
    mutable std::atomic<bool> spill_after_build_started = false;

    /** The data types from which the set was created.
      * When checking for belonging to a set, the types of columns to be checked must match with them.
      */
    DataTypes data_types;

    /// Types for set_elements.
    DataTypes set_elements_types;

    LoggerPtr log;

    /// Do we need to additionally store all elements of the set in explicit form for subsequent use for index.
    bool fill_set_elements = false;
    /// See `fillSetElements`.
    SizeLimits set_elements_limits;

    /// Whether `insertFromColumns` finds the keys a block adds with a filter of all its rows, which is cheaper when most of
    /// them are new, or with the numbers of the rows that add a key. Decided by the previous block.
    bool find_new_set_elements_by_filter = true;

    /// Check if set contains all the data.
    std::atomic<bool> is_created = false;

    /// Whether the set was truncated due to overflow with OverflowMode::BREAK.
    std::atomic<bool> is_truncated = false;

    /// Collected elements of `Set`.
    /// It is necessary for the index to work on the primary key in the IN statement.
    MutableColumns set_elements;

    mutable std::shared_ptr<const PlainRanges> plain_ranges;
    mutable OnceFlag plain_ranges_once;

    mutable std::mutex sorted_set_elements_mutex;
    mutable std::weak_ptr<const Columns> sorted_set_elements;

    /// Protects the keys of the set. `insertFromBlock` takes it exclusively and `execute` shares it; they
    /// run at the same time only for `StorageSet`, whose inserts can run while queries use the set.
    /// Scheduler spills also take it exclusively while building, including explicit-element updates.
    /// `spillAfterBuild` takes it exclusively to replace the keys in memory with the disk set, and
    /// `finishWithAdaptiveSet` to store the keys of an adaptive build. `prepareKeyColumns` reads only what
    /// `setHeader` fixed and takes no lock.
    mutable SharedMutex rwlock;

    /// A cache for cast functions (if any) to avoid rebuilding cast functions
    /// for every call to `execute`
    mutable std::unique_ptr<InternalCastFunctionCache> cast_cache;

    bool insertFromColumnsImpl(const Columns & columns, SetKeyColumns & holder, size_t max_keys, size_t & rows_taken);
    ProcessorMemoryStats getMemoryStatsUnlocked() const;

    /// The keys in memory are in the table (`data`) or, after an adaptive build, in `adaptive_set`. These
    /// return their number and the bytes of memory that a spill frees: for an adaptive set, its filters too.
    /// Call them only while the keys are in memory.
    size_t getKeysInMemoryCount() const;
    size_t getKeysInMemoryBytes() const;

    /// Checks the number of keys before collecting their values, then checks the bytes of the
    /// collected values. A set at either limit keeps its elements.
    void updateSetElements(size_t rows, auto && add_elements);

    /// Stops keeping explicit elements and frees them.
    void dropSetElements();

    /// Creates an empty builder of a `DiskSet` for keys given as integers of `key_bytes` bytes, with the
    /// spill settings of the set. `fixed_size_keys` is as for `createEmptyDiskSetBuilder`, `builder_limits`
    /// are the size limits that the builder applies, and `requested` is as for `estimateMemoryToSpillKeys`.
    std::unique_ptr<DiskSetBuilder> createDiskSetBuilderWithLimits(
        size_t key_bytes, bool fixed_size_keys, const SizeLimits & builder_limits, bool requested) const;

    /// Casts the probe `column` to the type of the key `key` as the set stores it, see `insertFromColumns`,
    /// and adds the rows that cannot be members of the set to `non_member_rows`: the NULLs that match
    /// nothing, the values that do not fit the key type, and the `DateTime64` values that the key type does
    /// not hold exactly.
    ColumnPtr castToKeyType(const ColumnWithTypeAndName & column, size_t key, ColumnPtr & non_member_rows, bool compare_nulls) const;

    template <typename Method>
    size_t insertFromBlockImpl(
        Method & method,
        const ColumnRawPtrs & key_columns,
        size_t rows,
        SetVariants & variants,
        std::optional<NullMapView> null_map,
        ColumnUInt8::Container * out_filter,
        ColumnUInt64::Container * out_new_rows,
        size_t max_keys);

    template <typename Method, typename State, bool has_null_map, bool build_filter, bool collect_new_rows>
    size_t insertFromBlockImplCase(
        Method & method,
        const ColumnRawPtrs & key_columns,
        size_t rows,
        SetVariants & variants,
        std::optional<NullMapView> null_map,
        ColumnUInt8::Container * out_filter,
        ColumnUInt64::Container * out_new_rows,
        size_t max_keys,
        bool asks_few_rows);

    template <typename Method>
    void executeImpl(
        Method & method,
        const ColumnRawPtrs & key_columns,
        ColumnUInt8::Container & vec_res,
        bool negative,
        size_t rows,
        std::optional<NullMapView> null_map) const;

    template <typename Method, typename State, bool has_null_map>
    void executeImplCase(
        Method & method,
        const ColumnRawPtrs & key_columns,
        ColumnUInt8::Container & vec_res,
        bool negative,
        size_t rows,
        std::optional<NullMapView> null_map,
        bool asks_few_rows) const;

    /// Returns whether `bytes_in_memory` bytes of keys of the set in memory, its table and arena or the keys
    /// of an adaptive build, take at least the smallest run of its builder (see
    /// `DiskSetBuilder::getMinBytesInRun`). Spilling fewer keys would release less memory than that, part of
    /// which the builder would hold again until it writes a run, while lookups would read the disk, and a set
    /// that spills while it is filled would lose its explicit elements for index analysis.
    bool isLargeEnoughToSpill(size_t bytes_in_memory) const;

    /// Returns whether the set in memory has to spill before inserting `rows` keys: the set is large enough
    /// to spill, and the insertion could need more memory than the query has left under the spill threshold.
    /// The set then spills to disk before the insertion, because a single insertion can overshoot the
    /// threshold (e.g. hash table resize).
    bool isSpillNeededBeforeInsert(const ColumnRawPtrs & key_columns, size_t rows) const;

    /// Returns whether the set in memory has to spill now: query memory exceeds the spill threshold, and the
    /// set is large enough to spill. The set checks it after inserting a chunk. Call it under `rwlock`.
    bool isSpillNeeded() const;

    /// Returns whether the set in memory has to spill while it is used, which `execute` checks after each
    /// lookup in memory: the set is large enough to spill, and query memory exceeds the spill threshold with
    /// the directory and the Bloom filters of the disk set (see `estimateMemoryOfDiskSet`), which the set
    /// takes besides the table until the disk set is complete. Call it under `rwlock`.
    bool isSpillNeededAfterBuild() const;

    /// Returns the memory that the directory and Bloom filters of the set on disk take for the exact count of
    /// the keys in memory (see `estimateDiskSetMemory`).
    size_t estimateMemoryOfDiskSet() const;

    /// Spills the set while it is built: moves the keys of the table to a `DiskSetBuilder`, which takes
    /// later insertions, and frees the table. `requested` tells whether the scheduler requested the spill
    /// (see `getBuilderSpillThreshold`). Call it under the exclusive `rwlock`.
    void spillWhileBuilding(std::string_view reason, bool requested = false);

    /// Spills the set while it is used: writes the keys in memory, of the table or of an adaptive build, to a
    /// `DiskSet` while lookups keep reading them, then replaces them with the disk set under the exclusive
    /// lock. Only the first caller spills, and the others return 0. Returns the bytes that the spill frees.
    /// `requested` is as for `spillWhileBuilding`. Call it without holding `rwlock`.
    size_t spillAfterBuild(std::string_view reason, bool requested = false) const;

    /// Logs that the set switches to disk, at which `stage` ("while it is built" or "while it is used") and why.
    void logSpill(std::string_view stage, std::string_view reason) const;

    /// Returns the spill threshold of the builder of a spill. A spill that the scheduler requested must free
    /// memory now, so its builder gets 0 and writes its runs to disk whatever the query memory. Other spills
    /// pass the threshold of the set, under which the builder keeps its runs in memory.
    size_t getBuilderSpillThreshold(bool requested) const;

    /// Returns the memory that spilling takes while the keys are still in memory: converting each batch of
    /// them to disk keys, and the builder that takes them until it writes its first run. The builder depends
    /// on whether the scheduler requested the spill (see `getBuilderSpillThreshold`).
    size_t estimateMemoryToSpill(bool requested = false) const;

    /// Creates a `DiskSetBuilder` with the spill settings of the set and adds the keys of the table to it.
    /// The threshold of the builder depends on `requested` (see `getBuilderSpillThreshold`).
    template <typename Method>
    std::unique_ptr<DiskSetBuilder> createDiskSetBuilderWithKeys(
        const Method & method, const SizeLimits & builder_limits, bool requested) const;

    void executeDiskSet(const ColumnRawPtrs & key_columns, ColumnUInt8::Container & vec_res, bool negative, std::optional<NullMapView> null_map) const;

    /// Looks up `key_columns`, the probe cast to the key types, in `adaptive_set`, as `executeDiskSet` does
    /// in `disk_set`.
    void executeAdaptiveSet(const ColumnRawPtrs & key_columns, ColumnUInt8::Container & vec_res, bool negative, std::optional<NullMapView> null_map) const;
};

using SetPtr = std::shared_ptr<Set>;
using ConstSetPtr = std::shared_ptr<const Set>;
using Sets = std::vector<SetPtr>;


/// Class for checkInRange function.
class MergeTreeSetIndex
{
public:
    /** Mapping for tuple positions from Set::set_elements to
      * position of pk index and functions chain applied to this column.
      */
    struct KeyTuplePositionMapping
    {
        size_t tuple_index{};
        size_t key_index{};
        std::vector<FunctionBasePtr> functions;
    };

    MergeTreeSetIndex(
        const Columns & set_elements, std::vector<KeyTuplePositionMapping> && indexes_mapping_, const Set * source_set = nullptr);

    [[nodiscard]] size_t size() const { return ordered_set.at(0)->size(); }

    [[nodiscard]] bool hasMonotonicFunctionsChain() const;

    [[nodiscard]] BoolMask checkInRange(const Ranges & key_ranges, const DataTypes & data_types, size_t first_function_number, bool single_point = false) const;

    /// Optimized overload. Instead of all/prefix of key columns, any subsequence of key column information (in order) can be given.
    /// `key_col_to_sparse_pos` maps key index to position in `sparse_hyperrectangle`, or -1 if not tracked.
    /// If some key column >= `key_col_to_sparse_pos`.size(), it is considered as not tracked.
    /// See KeyCondition::checkInRange for explanation of relevant parameters.
    [[nodiscard]] BoolMask checkInRange(
        const std::vector<int> & key_col_to_sparse_pos,
        const Ranges & sparse_key_ranges,
        const DataTypes & sparse_data_types,
        size_t first_function_number,
        bool single_point = false) const;

    [[nodiscard]] const Columns & getOrderedSet() const { return ordered_set; }

    [[nodiscard]] const std::vector<KeyTuplePositionMapping> & getIndexesMapping() const { return indexes_mapping; }

private:
    /** Class that represents single value with possible infinities.
      * Single field is stored in column for more optimal inplace comparisons with other regular columns.
      * Extracting fields from columns and further their comparison is suboptimal and requires extra copying.
      */
    struct FieldValue
    {
        explicit FieldValue(MutableColumnPtr && column_, bool block_memory_tracker_ = false)
            : column(std::move(column_)), block_memory_tracker(block_memory_tracker_) {}
        void update(const Field & x);

        [[nodiscard]] bool isNormal() const { return !value.isPositiveInfinity() && !value.isNegativeInfinity(); }
        [[nodiscard]] bool isPositiveInfinity() const { return value.isPositiveInfinity(); }
        [[nodiscard]] bool isNegativeInfinity() const { return value.isNegativeInfinity(); }

        Field value; // Null, -Inf, +Inf

        // If value is Null, uses the actual value in column
        MutableColumnPtr column;

        /// True when the column belongs to the thread-local buffer of getFieldValueRangesBuffer,
        /// which outlives the query; its reallocations must not be charged to the current query.
        bool block_memory_tracker = false;
    };

    struct FieldValueRange
    {
        FieldValue left;
        FieldValue right;
        bool left_included = false;
        bool right_included = false;

        explicit FieldValueRange(const IColumn & prototype, bool block_memory_tracker = false)
            : left(prototype.cloneEmpty(), block_memory_tracker), right(prototype.cloneEmpty(), block_memory_tracker) {}
    };

    using FieldValueRanges = std::vector<FieldValueRange>;

    /// Buffer reused across checkInRange calls (which run once per mark during index analysis)
    /// to avoid per-call column allocations. For fixed-width key types (and tuples of them) it is a per-thread cache
    /// (invalidated by the next call on the same thread) whose retained size is small and bounded.
    /// Variable-width key types (e.g. String) could pin arbitrarily large reserved capacity in
    /// thread-local storage after the query ends, so for them the given query-scoped scratch
    /// buffer is filled and returned instead.
    FieldValueRanges & getFieldValueRangesBuffer(FieldValueRanges & scratch) const;

    // If all arguments in tuple are key columns, we can optimize NOT IN when there is only one element.
    bool has_all_keys;
    Columns ordered_set;
    /// Keeps the sorted copy shared with the source set alive while this index uses it.
    std::shared_ptr<const Columns> shared_ordered_set;
    std::vector<KeyTuplePositionMapping> indexes_mapping;
    const UInt64 instance_id;
    /// Whether all key columns have fixed-width values (or tuples of them), making the ranges buffer cacheable.
    bool cache_ranges = false;
};

}
