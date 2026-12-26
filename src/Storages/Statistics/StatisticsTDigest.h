#pragma once

#include <Storages/Statistics/Statistics.h>
#include <AggregateFunctions/QuantileTDigest.h>

namespace DB
{

class StatisticsTDigest : public IStatistics
{
public:
    explicit StatisticsTDigest(const SingleStatisticsDescription & description, const DataTypePtr & data_type_);

    void build(const ColumnPtr & column) override;
    void merge(const StatisticsPtr & other_stats) override;

    void serialize(WriteBuffer & buf, StatisticsFileVersion version) override;
    void deserialize(ReadBuffer & buf, StatisticsFileVersion version) override;

    [[nodiscard]] std::optional<Float64> estimateLess(const Field & val) const override;
    /// A range for the number of rows equal to a value. A t-digest does not know this number, so this is not `estimateEqual`.
    struct EqualBounds
    {
        /// The rows of the centroids at the value, or 0 where they may hold rows of other values, see `estimateEqualBounds`.
        Float64 lower = 0;
        /// A heuristic that the number of rows can exceed. None if it is not a finite number.
        std::optional<Float64> upper;
    };
    [[nodiscard]] std::optional<EqualBounds> estimateEqualBounds(const Field & val) const;

    [[nodiscard]] String getNameForLogs() const override { return "TDigest"; }
    [[nodiscard]] size_t allocatedBytes() const override;

private:
    QuantileTDigest<Float64> t_digest;
    DataTypePtr data_type;
    /// `data_type` without `LowCardinality`.
    DataTypePtr value_type;
};

bool tdigestStatisticsValidator(const SingleStatisticsDescription & description, const DataTypePtr & data_type);
StatisticsPtr tdigestStatisticsCreator(const SingleStatisticsDescription & description, const DataTypePtr & data_type);

}
