#pragma once

#include <Core/Names.h>
#include <Core/Range.h>
#include <IO/ReadBuffer.h>
#include <IO/WriteBuffer.h>
#include <Storages/StatisticsDescription.h>
#include <boost/core/noncopyable.hpp>

#include <optional>

namespace DB
{

constexpr std::string_view STATS_FILE_PREFIX = "statistics_";
constexpr std::string_view STATS_FILE_SUFFIX = ".stats";

/// Version of the per-column statistics file format stored inside statistics.packed (or legacy statistics_<col>.stats).
/// When adding a new version, bump the latest value and add a comment describing what changed.
enum class StatisticsFileVersion : UInt16
{
    V0 = 0,
    V1 = 1, /// modified the format of uniq, https://github.com/ClickHouse/ClickHouse/pull/90311
    V2 = 2, /// minmax statistics now serialize Field type and use Field instead of Float64
    V3 = 3, /// PR #102356 added the `NullCount` statistic and wrote V3; it was reverted, so only
            /// builds of `master` between the two commits produced such files (no stable release did).
    V4 = 4, /// per-statistic size prefix added (`stat_size: UInt64` precedes each stat payload),
            /// so unknown statistics types can be skipped on deserialize.
            /// Also stores the column type name (`stored_type_name: String`) immediately after
            /// the version field; deserialization returns nullptr if the stored type differs from
            /// the current column type, so stale statistics from a pending MODIFY COLUMN mutation
            /// are never used.
    V5 = 5, /// the min and max of `minmax` and `basic` statistics are written with the serialization of the
            /// column type, like any other value of the column, instead of the self-describing `Field` encoding,
            /// and `minmax` no longer repeats the column type name. See `StatisticsUtils::serializeBounds`.
            /// It is written only with the MergeTree setting `serialize_statistics_bounds_with_column_type`,
            /// so that the versions that cannot read it keep working during a rolling upgrade.
};

/// The latest version, which can be written when nothing else reads the file, e.g. in merge checkpoints.
static constexpr StatisticsFileVersion LATEST_STATISTICS_FILE_VERSION = StatisticsFileVersion::V5;
/// The version of the statistics files of data parts by default, readable by all supported versions.
static constexpr StatisticsFileVersion COMPATIBLE_STATISTICS_FILE_VERSION = StatisticsFileVersion::V4;

class Field;
class Block;
class IAggregateFunction;

struct StatisticsUtils
{
    /// Returns std::nullopt if input Field cannot be converted to a concrete value
    /// - `data_type` is the type of the column on which the statistics object was build on
    static std::optional<Float64> tryConvertToFloat64(const Field & value, const DataTypePtr & data_type);

    /// Linearly interpolate the number of rows whose value is less than `val` over `[min, max]`,
    /// scaled by `row_count`. Uses widened-integer arithmetic when all three fields share the
    /// same integer type so that values near `2^53` are not collapsed by the Float64 conversion;
    /// falls back to Float64 otherwise. Returns std::nullopt if the Fields cannot be brought to
    /// a common numeric representation.
    static std::optional<Float64> interpolateLessLinear(
        const Field & val, const Field & min, const Field & max, UInt64 row_count, const DataTypePtr & data_type);

    /// Returns true iff two aggregate functions have the same state size and identical argument
    /// types. Statistics implementations use this to decide whether states from two parts can be
    /// merged: a column type change (e.g. numeric → String) may preserve the state size while
    /// switching to a different hash function, producing wrong estimates if the states are mixed.
    static bool isSame(const IAggregateFunction & a, const IAggregateFunction & b);

    /// Fold `value` into the running minimum (`updateMin`) or maximum (`updateMax`) accumulator.
    ///
    /// Statistics are accumulated chunk by chunk, so the raw `Field` ordering is not enough for
    /// floating point columns: `IColumn::getExtremes` skips `NaN` and reports it only when every
    /// value in the chunk is `NaN`, and every comparison against `NaN` is false, so an early
    /// all-`NaN` chunk would keep `NaN` as the extremum forever. Use the same IEEE-754 rule as
    /// `SingleValueDataFixed::setIfSmaller` / `SingleValueDataFixed::setIfGreater`, which the
    /// `min` and `max` aggregate functions themselves use: `NaN` never replaces a non-`NaN`
    /// accumulator, and anything replaces a `NaN` accumulator. A `NULL` `value` is ignored.
    static void updateMin(Field & accumulator, const Field & value);
    static void updateMax(Field & accumulator, const Field & value);

    /// Write the `min` and `max` bounds of a column with the binary serialization of its type `data_type`,
    /// as a byte telling which bounds are known (a bound is unknown, a `NULL` `Field`, until a non-`NULL`
    /// value is seen) followed by the known ones. The statistics of a part are always read with the type of
    /// the column in that part, which is the type they were built for: when `ALTER` changes the type, the
    /// mutation or merge that rewrites the column rewrites its statistics too.
    /// The type is one of `canStatisticsTrackMinMax`, without `Nullable` and `LowCardinality`.
    static void serializeBounds(const Field & min, const Field & max, const IDataType & data_type, WriteBuffer & buf);
    static void deserializeBounds(Field & min, Field & max, const IDataType & data_type, ReadBuffer & buf);
    /// The number of bytes written by `serializeBounds`: the values of these types have a fixed size.
    static UInt64 getSerializedBoundsSize(const Field & min, const Field & max, const IDataType & data_type);
    /// Whether `bound` (`NULL` or not) can be written by `serializeBounds` with `data_type`: the type of the `Field`
    /// is the one of the values of `data_type`. The bounds read from the `Field` encoding of `V2` - `V4` may have
    /// another type: e.g. the `Float64` bounds of `V1`, which older versions rewrote unchanged in `V4`.
    static bool isBoundOfType(const Field & bound, const IDataType & data_type);
};

class IStatistics;
using StatisticsPtr = std::shared_ptr<IStatistics>;

/// Interface for a single statistics object for a column within a part.
///
/// Statistics describe properties of the values in the column, e.g. how many unique values exist, what are
/// the N most frequent values, how frequent a value V is, etc.
class IStatistics
{
public:
    explicit IStatistics(const SingleStatisticsDescription & stat_);
    virtual ~IStatistics() = default;

    virtual void build(const ColumnPtr & column) = 0;
    virtual void merge(const StatisticsPtr & other_stats) = 0;

    /// `version` is the version of the statistics file, `V4` or later.
    virtual void serialize(WriteBuffer & buf, StatisticsFileVersion version) = 0;
    virtual void deserialize(ReadBuffer & buf, StatisticsFileVersion version) = 0;
    /// Returns the exact number of bytes written by `serialize`, if it can be computed
    /// without serializing into a temporary buffer.
    [[nodiscard]] virtual std::optional<UInt64> getSerializedSize(StatisticsFileVersion /*version*/) const { return std::nullopt; }

    /// Whether the statistics read from a file cannot be used and have to be dropped (a merge builds them from the
    /// rows again): e.g. bounds that are not exact, or that cannot be written with the serialization of the column type.
    [[nodiscard]] virtual bool isUnusable() const { return false; }

    /// Estimate the cardinality of the column.
    /// Throws if the statistics object is not able to do a meaningful estimation.
    [[nodiscard]] virtual UInt64 estimateCardinality() const;

    /// Per-value estimations.
    /// Returns std::nullopt when the statistics object cannot produce a meaningful estimate
    /// (e.g. the value cannot be converted to the column type).
    [[nodiscard]] virtual std::optional<Float64> estimateEqual(const Field & val) const; /// cardinality of val in the column
    [[nodiscard]] virtual std::optional<Float64> estimateLess(const Field & val) const;  /// summarized cardinality of values < val in the column
    [[nodiscard]] virtual Float64 estimateRange(const Range & range) const;
    [[nodiscard]] virtual String getNameForLogs() const = 0;

    /// The approximate amount of memory retained by this object, including the object itself.
    /// It is the weight of the object in the statistics cache, so it must not be underestimated.
    /// It does not include the description of the statistics, see `descriptionAllocatedBytes`.
    [[nodiscard]] virtual size_t allocatedBytes() const = 0;

    /// The memory retained by the description of the statistics (its AST), not including the object itself.
    [[nodiscard]] size_t descriptionAllocatedBytes() const { return stat.allocatedBytes(); }

    /// Returns true iff `other` can be safely merged into this statistics object.
    /// Incompatible state layouts (e.g. a Nullable vs non-Nullable column type change that
    /// shifts the aggregate-function state layout) should return false so that
    /// ColumnStatistics::structureEquals routes the part to a rebuild instead of a corrupt merge.
    [[nodiscard]] virtual bool isCompatibleWith(const IStatistics &) const { return true; }

    /// Makes this empty statistics object compatible with `other` (see `isCompatibleWith`), e.g. adopts
    /// the set of sub-statistics of `other` deserialized from an older format.
    virtual void copyStructureFrom(const IStatistics &) {}

protected:
    /// The memory allocated by a `Field` outside of the `Field` itself.
    static size_t fieldAllocatedBytes(const Field & field);

    SingleStatisticsDescription stat;
};

class ColumnStatistics;
using ColumnStatisticsPtr = std::shared_ptr<ColumnStatistics>;

struct Estimate
{
    std::set<StatisticsType> types;
    UInt64 rows_count = 0;
    std::optional<UInt64> estimated_cardinality;
    std::optional<Field> estimated_min;
    std::optional<Field> estimated_max;
    std::optional<UInt64> estimated_null_count;
    std::optional<UInt64> estimated_default_count;
    std::optional<Field> estimated_sum;

    /// False when `estimated_min` and `estimated_max` can miss some non-NULL values, see
    /// `StatisticsBasic::minMaxCoversAllValues`.
    bool min_max_covers_all_values = true;
    /// False when `estimated_null_count` can miss some NULLs, see `StatisticsBasic::nullCountCoversAllRows`.
    bool null_count_covers_all_rows = true;
};

using Estimates = std::unordered_map<String, Estimate>;

/// When the optimizer assumes that the non-NULL values of a column without a uniq sketch are all distinct, from the
/// MergeTree settings `auto_statistics_assume_floats_distinct` and `auto_statistics_assume_strings_distinct_min_avg_length`.
struct AssumeDistinctSettings
{
    bool floats = false;
    /// The minimum average length in bytes of the values of a `String` column; 0 for never.
    UInt64 strings_min_avg_length = 0;
};

/// The non-NULL values of a `String` column as `basic` statistics count them: their number and their total size in
/// memory, which includes an offset of 8 bytes per value.
struct StringValuesSize
{
    UInt64 values = 0;
    UInt64 bytes = 0;

    void add(const StringValuesSize & other)
    {
        values += other.values;
        bytes += other.bytes;
    }

    /// The average length of the values in bytes, without the offsets; 0 without values.
    [[nodiscard]] UInt64 averageLength() const;
};

/// All statistics objects for a column in a part
class ColumnStatistics
{
public:
    using StatsMap = std::map<StatisticsType, StatisticsPtr>;
    explicit ColumnStatistics(const ColumnStatisticsDescription & stats_desc_);

    /// `version` is `V4` or later.
    void serialize(WriteBuffer & buf, StatisticsFileVersion version) const;
    static std::shared_ptr<ColumnStatistics> deserialize(ReadBuffer & buf, const DataTypePtr & data_type);
    /// `Basic` statistics built from the rows, bounds and NULL count of data that was not read; nullopt for an unknown
    /// NULL count.
    static std::shared_ptr<ColumnStatistics> createBasicFromSummary(
        const DataTypePtr & data_type, UInt64 rows, const Field & min_value, const Field & max_value, std::optional<UInt64> null_count);

    void build(const ColumnPtr & column);
    void merge(const ColumnStatisticsPtr & other);

    [[nodiscard]] UInt64 getNumRows() const { return rows; }
    /// Total NULL rows for a Nullable column when `Basic` statistics are present; 0 otherwise.
    /// Callers should consult `hasNullCount` first.
    [[nodiscard]] UInt64 getNullCount() const;
    /// Returns `rows - getNullCount()` when null-count tracking is available, else `rows`.
    [[nodiscard]] UInt64 getNonNullRowCount() const;
    /// True iff null-count tracking is available for this column (e.g. via `Basic` on a Nullable column).
    [[nodiscard]] bool hasNullCount() const;
    /// Average byte size of a non-NULL `String` or `FixedString` value when `Basic` statistics are present.
    [[nodiscard]] std::optional<Float64> getAvgStringBytes() const;
    /// The non-NULL values of a `String` column when `Basic` statistics are present.
    [[nodiscard]] std::optional<StringValuesSize> getStringValuesSize() const;
    /// True iff loaded statistics include a source of numeric min/max values
    /// (`MinMax`, or `Basic` on a numeric/temporal column).
    [[nodiscard]] bool hasMinMax() const;
    [[nodiscard]] bool hasSum() const;
    enum class CardinalitySource : uint8_t
    {
        /// A uniq sketch or `setCardinality`.
        Counted,
        /// Assumed for all rows, or for the rows that a uniq sketch doesn't count, see `mergeWithPartialUniq`.
        AssumedDistinct,
        Unknown,
    };
    [[nodiscard]] CardinalitySource getCardinalitySource() const;
    /// Whether `tryEstimateCardinality` counts or assumes the values of all rows: not if only some rows have uniq statistics
    /// and the others are not assumed to be distinct, see `mergeWithPartialUniq`.
    [[nodiscard]] bool cardinalityCoversAllRows() const;

    /// Like `tryEstimateCardinality`, but falls back to a fixed fraction of the row count.
    [[nodiscard]] UInt64 estimateCardinality() const;
    [[nodiscard]] std::optional<UInt64> tryEstimateCardinality() const;
    void setAssumeDistinct(const AssumeDistinctSettings & value) { assume_distinct = value; }
    /// Sets the number of distinct values `estimateCardinality` returns, known outside the statistics objects (from data
    /// lake metadata).
    void setCardinality(UInt64 value) { external_cardinality = value; }
    [[nodiscard]] UInt64 estimateDefaults() const;

    /// `null_count / rows` when `Basic` statistics are present; otherwise a default factor.
    [[nodiscard]] Float64 estimateIsNull() const;
    /// `(rows - null_count) / rows` when `Basic` statistics are present; otherwise a default factor.
    [[nodiscard]] Float64 estimateIsNotNull() const;

    [[nodiscard]] std::optional<Float64> estimateLess(const Field & val) const;
    [[nodiscard]] std::optional<Float64> estimateGreater(const Field & val) const;
    [[nodiscard]] std::optional<Float64> estimateEqual(const Field & val) const;
    [[nodiscard]] std::optional<Float64> estimateRange(const Range & range) const;

    [[nodiscard]] Estimate getEstimate() const;
    [[nodiscard]] String getNameForLogs() const;
    /// The approximate amount of memory retained by this object and its statistics objects.
    [[nodiscard]] size_t allocatedBytes() const;
    [[nodiscard]] DataTypePtr getDataType() const { return stats_desc.data_type; }

    [[nodiscard]] const StatsMap & getStats() const { return stats; }
    [[nodiscard]] bool structureEquals(const ColumnStatistics & other) const;
    /// Whether `other` has the same structure, except that exactly one of the two has `Uniq` or `UniqV2` statistics.
    [[nodiscard]] bool structureEqualsExceptUniq(const ColumnStatistics & other) const;
    [[nodiscard]] std::shared_ptr<ColumnStatistics> cloneEmpty() const;

    /// Whether there are `Uniq` or `UniqV2` statistics.
    [[nodiscard]] bool hasUniq() const;
    void removeStatistics(StatisticsType type);
    /// Merges `other` with `structureEqualsExceptUniq`, when only `other` has uniq statistics: they are left out.
    void mergeIgnoringUniq(const ColumnStatisticsPtr & other);
    /// Merges `other` with `structureEqualsExceptUniq`, keeping the uniq statistics of whichever of the two has them. They
    /// count the values of only some rows then, so the statistics of the other rows are kept apart: the values of these
    /// rows are assumed to be distinct if the statistics of these rows allow it, see `getCardinalitySource`. `other` is
    /// not changed, so it may be shared.
    void mergeWithPartialUniq(const ColumnStatisticsPtr & other);

private:
    /// Merges the statistics of `other` that this one has as well.
    void mergeCommon(const ColumnStatistics & other);
    /// Adds `other`, which has no uniq statistics, to `without_uniq`.
    void addToWithoutUniq(const ColumnStatistics & other);

    /// Whether `settings` assume the non-NULL values of the column to be distinct without a uniq sketch: the column is a
    /// `Float32` / `Float64` or a `String` column with long enough values, and has `Basic`.
    [[nodiscard]] bool canAssumeDistinct(const AssumeDistinctSettings & settings) const;
    /// The non-NULL rows, capped using `Basic`: in a column that is not `Nullable`, rows equal to the type default count as
    /// one value, and `min == max` means one value.
    [[nodiscard]] UInt64 estimateAssumedDistinctCardinality() const;

    friend class MergeTreeStatisticsFactory;
    ColumnStatisticsDescription stats_desc;
    StatsMap stats;
    UInt64 rows = 0; /// the number of rows in the column
    AssumeDistinctSettings assume_distinct;
    /// A number of distinct values set by `setCardinality`.
    std::optional<UInt64> external_cardinality;
    /// The statistics of the rows that the uniq statistics don't count, see `mergeWithPartialUniq`.
    std::shared_ptr<ColumnStatistics> without_uniq;
};

class ColumnsStatistics : public std::map<String, ColumnStatisticsPtr>
{
public:
    static constexpr std::string_view FILENAME = "statistics.packed";

    ColumnsStatistics() = default;
    using Base = std::map<String, ColumnStatisticsPtr>;
    using Base::Base;

    explicit ColumnsStatistics(const ColumnsDescription & columns);
    [[nodiscard]] ColumnsStatistics cloneEmpty() const;

    void build(const Block & block);
    void buildIfExists(const Block & block);
    void merge(const ColumnsStatistics & other);
    [[nodiscard]] Estimates getEstimates() const;
};

struct ColumnDescription;
class ColumnsDescription;

class MergeTreeStatisticsFactory : private boost::noncopyable
{
public:
    static MergeTreeStatisticsFactory & instance();

    /// `allow_deprecated_minmax` grandfathers an explicitly-declared `minmax` statistics type that
    /// already exists in the table's metadata (e.g. a table created by an older version). It is set
    /// only when the current CREATE/ALTER does not newly introduce `minmax`, so unrelated ALTERs of
    /// such old tables are not rejected.
    void validate(const ColumnStatisticsDescription & stats, const DataTypePtr & data_type, bool allow_deprecated_minmax = false) const;
    [[nodiscard]] ColumnStatisticsDescription cloneWithSupportedStatistics(const ColumnStatisticsDescription & stats, const DataTypePtr & data_type) const;

    using Validator = std::function<bool(const SingleStatisticsDescription & stats, const DataTypePtr & data_type)>;
    using Creator = std::function<StatisticsPtr(const SingleStatisticsDescription & stats, const DataTypePtr & data_type)>;

    [[nodiscard]] ColumnStatisticsPtr get(const ColumnDescription & column_desc) const;
    [[nodiscard]] ColumnStatisticsPtr get(const ColumnStatisticsDescription & stats_desc) const;
    [[nodiscard]] ColumnStatisticsDescription::StatisticsTypeDescMap get(const std::vector<StatisticsType> & stat_types, const DataTypePtr & data_type) const;
    /// Create a single statistics object by type. Returns `nullptr` if the type is unknown
    /// or unsupported for `data_type`. Used by the V4 deserializer to instantiate statistics
    /// types one at a time (and to silently skip types the current build doesn't know about).
    [[nodiscard]] StatisticsPtr tryCreateSingle(StatisticsType type, const DataTypePtr & data_type) const;

    void registerValidator(StatisticsType type, Validator validator);
    void registerCreator(StatisticsType type, Creator creator);

protected:
    MergeTreeStatisticsFactory();

private:
    using Validators = std::unordered_map<StatisticsType, Validator>;
    using Creators = std::unordered_map<StatisticsType, Creator>;
    Validators validators;
    Creators creators;
};

void removeImplicitStatistics(ColumnsDescription & columns);
void addImplicitStatistics(ColumnsDescription & columns, const String & statistics_types_str, bool assume_floats_distinct);

/// The values of `String` columns by the name of the column.
using StringValuesSizes = std::unordered_map<String, StringValuesSize>;

/// The `String` and `Nullable(String)` columns of `statistics`, the statistics of a part, with the implicit `uniq` or
/// `uniq_v2` statistics of `columns`, the columns of the table. See `leaveOutImplicitUniqOfLongStrings`.
NameSet getColumnsWithImplicitUniqOfStrings(const ColumnsStatistics & statistics, const ColumnsDescription & columns);

/// Adds the values that the `basic` statistics in `statistics` count to `sizes`.
void addStringValuesSizes(StringValuesSizes & sizes, const ColumnsStatistics & statistics);
/// Adds the values of the columns `column_names` of `block` to `sizes`.
void addStringValuesSizes(StringValuesSizes & sizes, const Block & block, const NameSet & column_names);

/// Leaves out of `statistics`, the statistics of a part, the implicit `uniq` and `uniq_v2` statistics of the `String`
/// columns whose values are on average at least `min_avg_length` bytes long according to `sizes`, see the MergeTree setting
/// `auto_statistics_assume_strings_distinct_min_avg_length`. `columns` are the columns of the table, which tell which
/// statistics are implicit. The statistics of such a column are replaced with a copy that shares the other statistics
/// objects, so that the objects in `statistics` are not changed. A column without values keeps its statistics.
void leaveOutImplicitUniqOfLongStrings(
    ColumnsStatistics & statistics, const ColumnsDescription & columns, UInt64 min_avg_length, const StringValuesSizes & sizes);
/// The same with the values that the `basic` statistics in `statistics` count.
void leaveOutImplicitUniqOfLongStrings(ColumnsStatistics & statistics, const ColumnsDescription & columns, UInt64 min_avg_length);

/// Whether statistics record the exact minimum and maximum of a column of this type. Only
/// numeric-like columns are tracked, and by both statistics types that store min/max: `minmax`
/// declines the other types outright (`minMaxStatisticsValidator`), while `basic` is declared for
/// every column type but leaves its min/max sub-statistics unpopulated
/// (`StatisticsBasic::hasNumericMinMax`).
bool canStatisticsTrackMinMax(const DataTypePtr & data_type);

/// Whether `basic` statistics record the sum of a column of this type (integers and `Decimal`, exact in any order).
bool canStatisticsTrackSum(const DataTypePtr & data_type);


}
