#pragma once

#include <Functions/IFunction.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{

/** arrayRemove(arr, elem)
  * Removes all elements equal to `elem` from `arr`.
  * NULLs are considered equal (so NULLs can be removed).
  *
  * Examples:
  *   arrayRemove([1, 2, 3, 2], 2) -> [1, 3]
  *   arrayRemove(['a', NULL, 'b', NULL], NULL) -> ['a', 'b']
  */

class FunctionArrayRemove final : public IFunction
{
public:
    static constexpr auto name = "arrayRemove";
    static FunctionPtr create(ContextPtr context_);
    explicit FunctionArrayRemove(ContextPtr context_);

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(A : Array, Any) -> A";
    }

    /// The elements are compared with `equals`.
    [[nodiscard]] bool resultDependsOnSetting(
        const FunctionResultSetting & setting, const DataTypes & arguments, const DataTypePtr & result_type) const override;

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override;
    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & return_type, size_t input_rows_count) const override;

private:
    FunctionOverloadResolverPtr is_null_resolver;
    FunctionOverloadResolverPtr not_resolver;
    FunctionOverloadResolverPtr not_equals_resolver;
    FunctionOverloadResolverPtr equals_resolver;
    FunctionOverloadResolverPtr or_resolver;
    FunctionOverloadResolverPtr and_resolver;
    FunctionOverloadResolverPtr if_resolver;
};

}
