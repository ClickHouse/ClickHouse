#pragma once
#include <Columns/ColumnConst.h>
#include <Functions/IFunction.h>
#include <Functions/FunctionFactory.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/ActionsDAG.h>


namespace DB
{

/** The `indexHint` function takes any number of any arguments and always returns one.
  *
  * This function has a special meaning (see ExpressionAnalyzer, KeyCondition)
  * - the expressions inside it are not evaluated;
  * - but when analyzing the index (selecting ranges for reading), this function is treated the same way,
  *   as if instead of using it the expression itself would be.
  *
  * Example: WHERE something AND indexHint(CounterID = 34)
  * - do not read or calculate CounterID = 34, but select ranges in which the CounterID = 34 expression can be true.
  *
  * The function can be used for debugging purposes, as well as for (hidden from the user) query conversions.
  */
class FunctionIndexHint final : public IFunction
{
public:
    static constexpr auto name = "indexHint";
    static FunctionPtr create(ContextPtr)
    {
        return std::make_shared<FunctionIndexHint>();
    }

    static FunctionOverloadResolverPtr createImplied();
    static FunctionIndexHint * tryGet(const FunctionBasePtr & function_base);

    [[nodiscard]] bool isVariadic() const override
    {
        return true;
    }
    [[nodiscard]] size_t getNumberOfArguments() const override
    {
        return 0;
    }

    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }

    /// Arguments are never evaluated and the result is always UInt8, so a Nothing-typed
    /// argument must not force the declared return type to Nothing (which would mismatch
    /// the UInt8 column produced by executeImpl).
    [[nodiscard]] bool useDefaultImplementationForNothing() const override { return false; }

    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }

    [[nodiscard]] bool useDefaultImplementationForSparseColumns() const override { return false; }

    [[nodiscard]] bool isSuitableForConstantFolding() const override { return false; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] String getSignatureString() const override
    {
        return "() -> UInt8 OR (Any, ...) -> UInt8";
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName &, const DataTypePtr &, size_t input_rows_count) const override
    {
        return DataTypeUInt8().createColumnConst(input_rows_count, 1u);
    }

    void setActions(ActionsDAG actions_) { actions = std::move(actions_); }
    [[nodiscard]] const ActionsDAG & getActions() const { return actions; }

    void setImplied(bool implied_) { implied = implied_; }
    [[nodiscard]] bool isImplied() const { return implied; }

    void setRebound(bool rebound_) { rebound = rebound_; }
    [[nodiscard]] bool isRebound() const { return rebound; }

private:
    ActionsDAG actions;
    /// The condition follows from the other conjuncts of the `and` that holds the hint.
    bool implied = false;
    /// The actions read the inputs of the DAG that holds the hint, not column identifiers.
    bool rebound = false;
};

}
