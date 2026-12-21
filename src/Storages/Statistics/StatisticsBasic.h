#pragma once

#include <Core/Field.h>
#include <Storages/Statistics/Statistics.h>


namespace DB
{

/// `basic` statistics: a compact bundle of single-value summaries derived from a column.
///
/// Depending on the column type, the following sub-statistics are populated:
///   - numeric/temporal columns (anything for which `isValueRepresentedByNumber` is true):
///       `min` and `max` as typed `Field` values
///   - `String` / `FixedString` columns:
///       sum of byte lengths over non-NULL rows (`string_total_bytes`); the average length is
///       `string_total_bytes / non_null_string_count`, which merges trivially across parts.
///   - integer and `Decimal` columns, `Nullable` or not, without `LowCardinality`: the state of the `sum`
///       aggregate function over the non-NULL values, like `uniq_v2` statistics keep the state of `uniqCombined64`
///   - any supported column type:
///       `default_count` (number of rows equal to the *type's* default value seen by `build`).
///       "Default" here is the type-intrinsic default (`IColumn::isDefaultAt` / `IDataType::getDefault`),
///       not the column's DDL `DEFAULT` expression. For a `Nullable` / `LowCardinality(Nullable)`
///       column the type default is `NULL` (`ColumnNullable::isDefaultAt` == `isNullAt`), so
///       `default_count` is exactly the number of `NULL` rows and drives `IS NULL` estimation.
///       `Variant` and `Dynamic` columns also have a `NULL` type default (their `isDefaultAt`
///       returns true for `NULL_DISCRIMINATOR` rows), so they likewise expose `default_count` as
///       a null count. For any other non-`Nullable` column it is the number of type-default rows
///       (`0`, `''`, ...) and drives equality-to-default estimation (`col = 0`, `col = ''`).
///
/// The same column may contribute to multiple sub-statistics (e.g. a `Nullable(UInt32)` produces
/// both numeric min/max and a default/NULL count). For sub-statistics not applicable to the column
/// type the corresponding fields stay at their default sentinel values and are not serialized.
class StatisticsBasic : public IStatistics
{
public:
    StatisticsBasic(const SingleStatisticsDescription & description, const DataTypePtr & data_type_);
    ~StatisticsBasic() override;

    void build(const ColumnPtr & column) override;
    /// A summary of data that was not read (e.g. a data lake file). A NULL bound leaves min/max unknown, so they miss the
    /// values of the rows unless all of them are NULL (see `minMaxCoversAllValues`); `null_count` counts only for a column
    /// whose default is NULL, and nullopt leaves the NULLs of the rows uncounted (see `nullCountCoversAllRows`).
    void build(UInt64 rows, const Field & min_value, const Field & max_value, std::optional<UInt64> null_count);
    void merge(const StatisticsPtr & other_stats) override;

    void serialize(WriteBuffer & buf, StatisticsFileVersion version) override;
    void deserialize(ReadBuffer & buf, StatisticsFileVersion version) override;
    [[nodiscard]] std::optional<UInt64> getSerializedSize(StatisticsFileVersion version) const override;

    [[nodiscard]] std::optional<Float64> estimateLess(const Field & val) const override;
    [[nodiscard]] std::optional<Float64> estimateEqual(const Field & val) const override;
    [[nodiscard]] String getNameForLogs() const override;
    [[nodiscard]] size_t allocatedBytes() const override;

    [[nodiscard]] bool isCompatibleWith(const IStatistics & other) const override;
    void copyStructureFrom(const IStatistics & other) override;
    [[nodiscard]] std::map<String, StatisticsPtr> getSubcolumnStatistics() const override { return {paths.begin(), paths.end()}; }

    [[nodiscard]] bool hasNumericMinMax() const { return tracks_numeric; }
    [[nodiscard]] bool isUnusable() const override { return is_unusable || StatisticsUtils::hasNaNInOneBoundOnly(min, max); }
    [[nodiscard]] bool hasStringLengthAvg() const { return tracks_string; }
    [[nodiscard]] bool hasNullCount() const { return is_nullable && has_default_count; }
    [[nodiscard]] bool hasDefaultCount() const { return has_default_count; }
    /// Whether `min` and `max` bound every non-NULL value of the rows counted. Bounds built from a column always do: a
    /// NULL bound there means that no value was non-NULL. A summary without bounds for rows that may be non-NULL has
    /// values that the bounds merged with it miss.
    [[nodiscard]] bool minMaxCoversAllValues() const { return min_max_covers_all_values; }
    /// Whether the NULL count counts the NULLs of every row counted. A count built from a column always does. A summary
    /// without a NULL count for rows that may be NULL counts none of them, so the count merged with it is only a lower
    /// bound.
    [[nodiscard]] bool nullCountCoversAllRows() const { return null_count_covers_all_rows; }
    [[nodiscard]] bool hasSum() const { return sum != nullptr; }

    [[nodiscard]] const Field & getMin() const { return min; }
    [[nodiscard]] const Field & getMax() const { return max; }
    [[nodiscard]] UInt64 getStringTotalBytes() const { return string_total_bytes; }
    [[nodiscard]] Int64 getStringLengthAvg() const;
    [[nodiscard]] UInt64 getNullCount() const { return (is_nullable && has_default_count) ? default_count : 0; }
    [[nodiscard]] UInt64 getDefaultCount() const { return default_count; }
    [[nodiscard]] UInt64 getRowCount() const { return row_count; }
    [[nodiscard]] Field getSum() const;

private:
    StatisticsBasic & getOrCreatePath(const String & path, const DataTypePtr & path_type);
    /// Counts the rows that a path does not have as its NULLs.
    void addMissingRowsToPaths();

    Field min; /// null Field means "not initialized" (e.g. all values seen so far were NULL)
    Field max; /// null Field means "not initialized"
    UInt64 string_total_bytes = 0;
    UInt64 default_count = 0; /// rows equal to the type default; == NULL count for a Nullable column
    UInt64 row_count = 0;

    DataTypePtr data_type; /// stored with LowCardinality and Nullable removed
    /// Column-level default: the Field produced by `IColumn::insertDefault()`.
    Field column_default_field;
    bool tracks_numeric = false;
    /// The bounds read from a file have a type other than the one of the values of the column.
    bool is_unusable = false;
    bool tracks_string = false;
    bool is_nullable = false;    /// column's type default is NULL (Nullable, LowCardinality(Nullable), Variant, Dynamic, ...)
    bool has_default_count = true; /// true unless deserialized from older code that did not write a default-value count
    /// See `minMaxCoversAllValues` and `nullCountCoversAllRows`. Not serialized: only a summary clears them, and summaries
    /// are never written.
    bool min_max_covers_all_values = true;
    bool null_count_covers_all_rows = true;

    /// The state of `sum` over the values, allocated only for the types of `canStatisticsTrackSum`, because the parts
    /// keep the statistics of every column in memory. Null also when deserialized from older code that did not write
    /// the sum, or merged with such statistics.
    struct Sum;
    std::unique_ptr<Sum> sum;

    /// Whether these are the statistics of a `JSON` column that also have the statistics of each of its paths: only for
    /// `basic` declared explicitly.
    bool tracks_paths = false;
    std::map<String, std::shared_ptr<StatisticsBasic>> paths;
};

bool basicStatisticsValidator(const SingleStatisticsDescription & description, const DataTypePtr & data_type);
StatisticsPtr basicStatisticsCreator(const SingleStatisticsDescription & description, const DataTypePtr & data_type);

}
