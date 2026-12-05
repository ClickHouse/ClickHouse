#pragma once

#include <AggregateFunctions/AggregateFunctionQuantile.h>
#include <AggregateFunctions/QuantileDD.h>


namespace DB
{

/// The class of the functions that `quantileDD` and `quantilesDD` create for an argument of type `Value`: they are the same class,
/// see `AggregateFunctionQuantile`. `float_return` is false for `Date` and `DateTime`: their quantiles have the type of the argument
template <typename Value, bool float_return>
using AggregateFunctionQuantileDD = AggregateFunctionQuantile<Value, QuantileDD<Value>, void, std::conditional_t<float_return, Float64, void>, true>;

template <typename Value, bool float_return> using FuncQuantileDD = AggregateFunctionQuantileCreator<Value, QuantileDD<Value>, NameQuantileDD, void, std::conditional_t<float_return, Float64, void>, false, true>;
template <typename Value, bool float_return> using FuncQuantilesDD = AggregateFunctionQuantileCreator<Value, QuantileDD<Value>, NameQuantilesDD, void, std::conditional_t<float_return, Float64, void>, true, true>;

}
