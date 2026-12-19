#include <Storages/Statistics/StatisticsTDigest.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>

#include <cmath>

namespace DB
{

namespace
{

/// Whether the `Float32` mean of a centroid identifies one value of a column of type `type`. `Float32` holds every value of a
/// `Float32` column and every integer of a magnitude below 2^24. It rounds 2^24 + 1 to 2^24, and it does not hold most values
/// of `Float64`, decimal and `DateTime64` columns, so that neighbouring values of these share a mean.
bool float32IdentifiesValues(const IDataType & type, Float64 max_abs_mean)
{
    WhichDataType which(type);
    if (which.isFloat32() || which.isBFloat16())
        return true;
    if (type.isValueRepresentedByInteger())
        return max_abs_mean < static_cast<Float64>(1 << 24);
    return false;
}

}

StatisticsTDigest::StatisticsTDigest(const SingleStatisticsDescription & description, const DataTypePtr & data_type_)
    : IStatistics(description)
    , data_type(removeNullable(data_type_))
    , value_type(removeLowCardinalityAndNullable(data_type_))
{
}

void StatisticsTDigest::build(const ColumnPtr & column)
{
    for (size_t row = 0; row < column->size(); ++row)
    {
        if (column->isNullAt(row))
            continue;

        auto data = column->getFloat64(row);
        t_digest.add(data, 1);
    }
}

void StatisticsTDigest::merge(const StatisticsPtr & other_stats)
{
    const StatisticsTDigest * other = typeid_cast<const StatisticsTDigest*>(other_stats.get());
    t_digest.merge(other->t_digest);
    /// `getCountLessThan` reads the centroids in order, and merging appends them unsorted.
    t_digest.compress();
}

size_t StatisticsTDigest::allocatedBytes() const
{
    return sizeof(*this) + t_digest.allocatedBytes();
}

void StatisticsTDigest::serialize(WriteBuffer & buf, StatisticsFileVersion /*version*/)
{
    t_digest.serialize(buf);
}

void StatisticsTDigest::deserialize(ReadBuffer & buf, StatisticsFileVersion /*version*/)
{
    t_digest.deserialize(buf);
}

std::optional<Float64> StatisticsTDigest::estimateLess(const Field & val) const
{
    auto val_as_float = StatisticsUtils::tryConvertToFloat64(val, data_type);
    if (!val_as_float)
        return std::nullopt;
    return t_digest.getCountLessThan(*val_as_float);
}

std::optional<StatisticsTDigest::EqualBounds> StatisticsTDigest::estimateEqualBounds(const Field & val) const
{
    auto val_as_float = StatisticsUtils::tryConvertToFloat64(val, data_type);
    if (!val_as_float)
        return std::nullopt;
    const auto at_value = t_digest.getCentroidsAtValue(*val_as_float);

    EqualBounds bounds;
    /// The centroids at the value hold only rows of it if `Float32` tells the values of the column apart and no merged centroid
    /// has the mean of the value by chance. The largest magnitude of a mean is that of the minimum or the maximum of the column,
    /// unless `compressBrute` merged them with other rows. A single row is no merged centroid, and two merged centroids with the
    /// mean of the value are unlikely, so a single centroid of more rows does not count.
    const bool not_by_chance = at_value.centroids >= 2 || (at_value.centroids == 1 && at_value.rows == 1);
    if (not_by_chance && float32IdentifiesValues(*value_type, t_digest.getMaxAbsMean()))
        bounds.lower = at_value.rows;

    /// The rows of the value can be in more centroids than one at each end, so this is a heuristic, not a bound.
    if (const Float64 upper = at_value.rows + at_value.max_rows_at_ends; std::isfinite(upper))
        bounds.upper = upper;

    return bounds;
}

bool tdigestStatisticsValidator(const SingleStatisticsDescription & /*description*/, const DataTypePtr & data_type)
{
    DataTypePtr inner_data_type = removeNullable(data_type);
    inner_data_type = removeLowCardinalityAndNullable(inner_data_type);
    return inner_data_type->isValueRepresentedByNumber() && !isIPv4(inner_data_type);
}

StatisticsPtr tdigestStatisticsCreator(const SingleStatisticsDescription & description, const DataTypePtr & data_type)
{
    return std::make_shared<StatisticsTDigest>(description, data_type);
}

}
