#pragma once

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/IColumn_fwd.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>


namespace DB
{
struct Settings;

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

/// Returns the same type as the first argument
struct NameAggregateFunctionNothing { static constexpr auto name = "nothing"; };
/// Always returns Nullable(Nothing)
struct NameAggregateFunctionNothingNull { static constexpr auto name = "nothingNull"; };
/// Always returns UInt64
struct NameAggregateFunctionNothingUInt64 { static constexpr auto name = "nothingUInt64"; };

template <typename Name> class AggregateFunctionNothingImpl;

using AggregateFunctionNothing = AggregateFunctionNothingImpl<NameAggregateFunctionNothing>;
using AggregateFunctionNothingNull = AggregateFunctionNothingImpl<NameAggregateFunctionNothingNull>;
using AggregateFunctionNothingUInt64 = AggregateFunctionNothingImpl<NameAggregateFunctionNothingUInt64>;


/** Aggregate function that takes arbitrary number of arbitrary arguments and does nothing.
  */
template <typename Name>
class AggregateFunctionNothingImpl final : public IAggregateFunctionHelper<AggregateFunctionNothingImpl<Name>>
{
    static DataTypePtr getReturnType(const DataTypes & arguments [[maybe_unused]])
    {
        if constexpr (std::is_same_v<Name, NameAggregateFunctionNothingUInt64>)
            return make_intrusive<DataTypeUInt64>();
        else if constexpr (std::is_same_v<Name, NameAggregateFunctionNothingNull>)
            return make_intrusive<DataTypeNullable>(make_intrusive<DataTypeNothing>());
        return arguments.empty() ? make_intrusive<DataTypeNullable>(make_intrusive<DataTypeNothing>()) : arguments.front();
    }

public:
    AggregateFunctionNothingImpl(const DataTypes & arguments, const Array & params)
        : IAggregateFunctionHelper<AggregateFunctionNothingImpl<Name>>(arguments, params, getReturnType(arguments))
    {
    }

    [[nodiscard]] String getName() const override { return Name::name; }

    [[nodiscard]] bool isOnlyNullPlaceholder() const override { return true; }

    [[nodiscard]] DataTypePtr getNormalizedStateType() const override
    {
        /// The state of this placeholder is empty and its serialization is a single zero byte,
        /// independent of the parameters. The parameters are only inherited from the aggregate
        /// function that collapsed to this placeholder over only-null argument types, where they
        /// would have affected finalization only. Drop them from the normalized state type, so
        /// that placeholder states produced with different parameters are interchangeable.
        DataTypes normalized_argument_types;
        normalized_argument_types.reserve(this->argument_types.size());
        for (const auto & argument_type : this->argument_types)
            normalized_argument_types.emplace_back(argument_type->getNormalizedType());
        return make_intrusive<DataTypeAggregateFunction>(this->shared_from_this(), normalized_argument_types, Array{});
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    void create(AggregateDataPtr __restrict) const override
    {
    }

    void destroy(AggregateDataPtr __restrict) const noexcept override
    {
    }

    [[nodiscard]] bool hasTrivialDestructor() const override
    {
        return true;
    }

    [[nodiscard]] size_t sizeOfData() const override
    {
        return 0;
    }

    [[nodiscard]] size_t alignOfData() const override
    {
        return 1;
    }

    void add(AggregateDataPtr __restrict, const IColumn **, size_t, Arena *) const override
    {
    }

    void mergeImpl(AggregateDataPtr __restrict, ConstAggregateDataPtr, Arena *) const override
    {
    }

    void serialize(ConstAggregateDataPtr __restrict, WriteBuffer & buf, std::optional<size_t>) const override
    {
        writeChar('\0', buf);
    }

    void deserialize(AggregateDataPtr __restrict, ReadBuffer & buf, std::optional<size_t>, Arena *) const override
    {
        [[maybe_unused]] char symbol = 0;
        readChar(symbol, buf);
        if (symbol != '\0')
            throw Exception(ErrorCodes::INCORRECT_DATA, "Incorrect state of aggregate function '{}', it should contain exactly one zero byte, while it is {}",
                getName(), static_cast<UInt32>(symbol));
    }

    void insertResultInto(AggregateDataPtr __restrict, IColumn & to, Arena *) const override
    {
        if (this->result_type->isDefaultInsertTrivial())
            to.insertDefault();
        else
            this->result_type->insertDefaultInto(to);
    }
};

}
