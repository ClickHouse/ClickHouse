#pragma once

#include <Functions/IFunction.h>

#include <Core/Streaming/StreamColumns.h>

namespace DB
{

/// A function that reads a stream column.
/// It is never executed: the planner turns a call into a read of that column.
class FunctionStreamColumnAccessor final : public IFunction
{
public:
    /// return_type_ is null in the instance that the function factory makes, where the stream is not known yet.
    FunctionStreamColumnAccessor(StreamColumn column_, DataTypePtr return_type_);

    [[nodiscard]] String getName() const override;
    [[nodiscard]] StreamColumn getStreamColumn() const;
    [[nodiscard]] size_t getNumberOfArguments() const override;
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & arguments) const override;
    [[nodiscard]] bool isSuitableForConstantFolding() const override;
    [[nodiscard]] bool isDeterministic() const override;
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override;
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override;
    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override;

private:
    const StreamColumn column;
    const DataTypePtr return_type;
};

}
