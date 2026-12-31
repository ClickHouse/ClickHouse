#pragma once

#include <AggregateFunctions/IAggregateFunction_fwd.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeCustom.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Parsers/IAST_fwd.h>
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

/// `SimpleAggregateFunction(f, T)` -> `T`, nested layers too, with the same columns and text serialization; any other type
/// is returned unchanged.
DataTypePtr getSimpleAggregateFunctionStorageType(const DataTypePtr & type);

/// `SimpleAggregateFunction(f, T)` -> `T`, nested layers too, but `UInt8` instead of `Bool` unless `isSimpleAggregateFunctionOfBool`
/// holds for the outermost layer or `from_type`, the type converted to `type`, is text: such a type converts numbers like
/// `UInt8` but parses text like `Bool`. Any other type is returned unchanged.
DataTypePtr removeSimpleAggregateFunction(const DataTypePtr & type, const DataTypePtr & from_type = nullptr);

/// True for `SimpleAggregateFunction(f, Bool)` whose `f` returns `Bool`; such a type keeps `Bool` values under its own name.
bool isSimpleAggregateFunctionOfBool(const IDataType & type);

/// Whether such a type is `type` itself or nested in it. `IN` over it matches every nonzero byte with `true`, while `equals` and
/// a JOIN compare the byte, so an optimization cannot replace one with the other.
bool hasSimpleAggregateFunctionOfBool(const IDataType & type);

/// True if `type` is `SimpleAggregateFunction`, or a flattenable `Tuple` with such an element at any depth.
bool hasSimpleAggregateFunction(const DataTypePtr & type);

/// The type of a stored definition (table metadata, `columns.txt` of a part, ZooKeeper, a kept mutation, the header of a data file).
/// `Nullable(SimpleAggregateFunction(f, T))`, which older versions allowed, is read as `SimpleAggregateFunction(f, Nullable(T))`,
/// with the same columns, and likewise for `LowCardinality`, except inside a `Variant`, whose data is located by its names.
DataTypePtr getStoredDataType(const ASTPtr & ast);
DataTypePtr getStoredDataType(const String & name);
/// Like `getStoredDataType`, but returns null if `name` is not a valid type.
DataTypePtr tryGetStoredDataType(const String & name);
/// The AST of a stored type as `getStoredDataType` reads it: `ast` itself, or a rewritten copy.
ASTPtr getStoredDataTypeAST(const ASTPtr & ast);
/// Whether `getStoredDataType` reads the stored type `name` as a type with another name.
bool isRewrittenStoredDataType(const String & name);

/// Stored `SimpleAggregateFunction` values are results of its function, and merges apply the current one, also to `Tuple` elements.
/// False if `from` to `to` changes a function or its parameters, or moves the aggregation between a whole tuple and its elements.
bool haveSameSimpleAggregateFunctions(const DataTypePtr & from, const DataTypePtr & to);

}
