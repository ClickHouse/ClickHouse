#pragma once

#include <optional>

#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/TimeSeries/KahanBabuskaNeumaierMean.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

template <typename ValueType>
class AggregateFunctionTimeSeriesAvg final : public IAggregateFunctionDataHelper<KahanBabuskaNeumaierMean, AggregateFunctionTimeSeriesAvg<ValueType>>
{
public:
    [[nodiscard]] String getName() const override
    {
        return "timeSeriesAvg";
    }

    explicit AggregateFunctionTimeSeriesAvg(const DataTypes & arguments)
        : IAggregateFunctionDataHelper<KahanBabuskaNeumaierMean, AggregateFunctionTimeSeriesAvg<ValueType>>(arguments, {}, std::make_shared<DataTypeFloat64>())
    {
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, const size_t row_num, Arena *) const override
    {
        const auto & value_column = assert_cast<const ColumnVector<ValueType> &>(*columns[0]);
        const auto value = static_cast<Float64>(value_column.getData()[row_num]);
        this->data(place).add(value);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        this->data(place).merge(this->data(rhs));
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        writeBinaryLittleEndian(FORMAT_VERSION, buf);
        this->data(place).serialize(buf);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena *) const override
    {
        UInt16 format_version = 0;
        readBinaryLittleEndian(format_version, buf);

        if (format_version != FORMAT_VERSION)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Cannot deserialize the state of aggregate function {}: expected format version {}, got {}",
                getName(), FORMAT_VERSION, format_version);

        this->data(place).deserialize(buf);
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        assert_cast<ColumnFloat64 &>(to).getData().push_back(this->data(place).get());
    }

private:
    /// The version written before the state. A state with another version is refused.
    static constexpr UInt16 FORMAT_VERSION = 1;
};

}
