#pragma once

#include <AggregateFunctions/IAggregateFunction_fwd.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeCustom.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/DataTypePtr_fwd.h>


namespace DB
{

class IDataType;
using DataTypes = VectorWithMemoryTracking<DataTypePtr>;

/** The type SimpleAggregateFunction(fct, type) is meant to be used in an AggregatingMergeTree. It behaves like a standard
 * data type but when rows are merged, an aggregation function is applied.
 *
 * The aggregation function is limited to simple functions whose merge state is the final result:
 * any, anyLast, min, max, sum
 *
 * Examples:
 *
 * SimpleAggregateFunction(sum, Nullable(Float64))
 * SimpleAggregateFunction(anyLast, LowCardinality(Nullable(String)))
 * SimpleAggregateFunction(anyLast, IPv4)
 *
 * Technically, a standard IDataType is instantiated and customized with IDataTypeCustomName and DataTypeCustomDesc.
  */

class DataTypeCustomSimpleAggregateFunction : public IDataTypeCustomName
{
private:
    const AggregateFunctionPtr function;
    const DataTypes argument_types;
    const Array parameters;

public:
    DataTypeCustomSimpleAggregateFunction(const AggregateFunctionPtr & function_, const DataTypes & argument_types_, const Array & parameters_)
            : function(function_), argument_types(argument_types_), parameters(parameters_) {}

    [[nodiscard]] AggregateFunctionPtr getFunction() const { return function; }
    [[nodiscard]] String getFunctionName() const;
    [[nodiscard]] const DataTypes & getArgumentsDataTypes() const { return argument_types; }
    [[nodiscard]] const Array & getParameters() const { return parameters; }
    [[nodiscard]] String getName() const override;
    [[nodiscard]] DataTypeCustomDescPtr rederiveFor(const DataTypePtr & rebuilt, const RewriteNestedFn & rewrite_nested) const override;
    static void checkSupportedFunctions(const AggregateFunctionPtr & function);
};

DataTypePtr createSimpleAggregateFunctionType(const AggregateFunctionPtr & function, const DataTypes & argument_types, const Array & parameters);

/// True for `SimpleAggregateFunction(f, Bool)` whose `f` returns `Bool`; such a type keeps `Bool` values under its own name.
bool isSimpleAggregateFunctionOfBool(const IDataType & type);

/// True if `type` is `SimpleAggregateFunction`, or a flattenable `Tuple` with such an element at any depth.
bool hasSimpleAggregateFunction(const DataTypePtr & type);

/// Stored `SimpleAggregateFunction` values are results of its function, and merges apply the current one, also to `Tuple` elements.
/// False if `from` to `to` changes a function or its parameters, or moves the aggregation between a whole tuple and its elements.
bool haveSameSimpleAggregateFunctions(const DataTypePtr & from, const DataTypePtr & to);

}
