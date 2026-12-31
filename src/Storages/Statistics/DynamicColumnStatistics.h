#pragma once

#include <Storages/Statistics/Statistics.h>

namespace DB
{

/// The statistics of a `Dynamic` column: of the column as a whole, only `basic` of the declared statistics, and from `V6`
/// the statistics of the values of each of its types, with those of the declared statistics that support the type.
class DynamicColumnStatistics final : public ColumnStatistics
{
public:
    DynamicColumnStatistics(const ColumnStatisticsDescription & stats_desc_, bool has_types_statistics_);

    /// Layout: that of `ColumnStatistics`, then from `V6`:
    ///   UInt8   complete
    ///   VarUInt number of types
    ///   For each type, by name:
    ///       the binary encoding of the type (`encodeDataType`)
    ///       VarUInt rows: the values of the type
    ///       UInt64  stat_types_mask
    ///       the statistics of the mask, each with its size
    void serializeBody(WriteBuffer & buf, StatisticsFileVersion version) const override;
    bool deserializeBody(ReadBuffer & buf, StatisticsFileVersion version) override;

    void build(const ColumnPtr & column) override;
    void merge(const ColumnStatisticsPtr & other) override;
    [[nodiscard]] bool canMergeNestedStatistics(const ColumnStatistics & other) const override;
    [[nodiscard]] ColumnStatisticsPtr cloneEmpty() const override;

    /// A value of `Dynamic` is compared as a value of its type with the constant converted to that type.
    [[nodiscard]] DataTypePtr getValuesType() const override;
    /// `T` for the subcolumn `d.T` of each type whose other rows are NULL in it.
    [[nodiscard]] std::vector<std::pair<String, ColumnStatisticsPtr>> getSubcolumnsStatistics() const override;

    [[nodiscard]] UInt64 getNullCount() const override;
    [[nodiscard]] bool hasNullCount() const override;
    [[nodiscard]] bool hasCardinality() const override;
    [[nodiscard]] UInt64 estimateCardinality() const override;

    [[nodiscard]] std::optional<Float64> estimateLess(const Field & val) const override;
    [[nodiscard]] std::optional<Float64> estimateEqual(const Field & val) const override;

    [[nodiscard]] String getNameForLogs() const override;
    [[nodiscard]] size_t allocatedBytes() const override;

private:
    /// The statistics of the only type of the values, if they are known.
    [[nodiscard]] const ColumnStatistics * getSingleTypeStatistics() const;
    /// The sum of the distinct values of the types, if the statistics of the types are complete and every type has them.
    [[nodiscard]] std::optional<UInt64> getTypesCardinality() const;
    /// Empty statistics for the values of `type`: the declared ones that support the type.
    [[nodiscard]] ColumnStatisticsPtr createTypeStatistics(const DataTypePtr & type) const;
    void mergeTypesStatistics(const DynamicColumnStatistics * other);

    /// False for the statistics of a version before `V6`, which are built without the types.
    bool has_types_statistics = false;
    /// By the name of the type. The statistics of a type count only its values, so none is NULL.
    std::map<String, ColumnStatisticsPtr> types_statistics;
    /// False when some values are not counted in `types_statistics`: merged with statistics without them, or a type
    /// dropped because its statistics could not be merged.
    bool complete = true;
};

/// The statistics of the subcolumn `d.T` of a `Dynamic` column `d`: those of the values of `T`, the other rows are NULL.
class DynamicSubcolumnStatistics final : public ColumnStatistics
{
public:
    /// `rows_` are the rows of `d`.
    DynamicSubcolumnStatistics(const ColumnStatistics & values_statistics, UInt64 rows_);

    void serializeBody(WriteBuffer & buf, StatisticsFileVersion version) const override;
    bool deserializeBody(ReadBuffer & buf, StatisticsFileVersion version) override;
    void build(const ColumnPtr & column) override;
    void merge(const ColumnStatisticsPtr & other) override;
    [[nodiscard]] ColumnStatisticsPtr cloneEmpty() const override;

    /// The type of the subcolumn. The statistics objects are of `T`.
    [[nodiscard]] DataTypePtr getDataType() const override { return subcolumn_type; }
    [[nodiscard]] UInt64 getNullCount() const override { return rows - std::min(rows, values_rows); }
    [[nodiscard]] bool hasNullCount() const override { return true; }
    [[nodiscard]] UInt64 estimateCardinality() const override;

    [[nodiscard]] Estimate getEstimate() const override;
    [[nodiscard]] String getNameForLogs() const override;

private:
    [[noreturn]] void throwNotSupported(std::string_view operation) const;

    DataTypePtr subcolumn_type;
    UInt64 values_rows;
};

}
