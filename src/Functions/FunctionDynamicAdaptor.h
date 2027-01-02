#pragma once

#include <Functions/IFunction.h>

namespace DB
{

/// Special adapter classes that implement functions execution with Dynamic arguments.

class ExecutableFunctionDynamicAdaptor final : public IExecutableFunction
{
public:
    explicit ExecutableFunctionDynamicAdaptor(
        std::shared_ptr<const IFunctionOverloadResolver> function_overload_resolver_,
        size_t dynamic_argument_index_);

    [[nodiscard]] String getName() const override { return function_overload_resolver->getName(); }

protected:
    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const final;
    [[nodiscard]] ColumnPtr executeDryRunImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const final;

    /// Disable all default implementations, they will be used later.
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForNothing() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForSparseColumns() const override { return false; }
    [[nodiscard]] bool canBeExecutedOnDefaultArguments() const override { return false; }
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return function_overload_resolver->isDeterministicInScopeOfQuery(); }

private:
    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count, bool dry_run) const;

    /// We remember the original IFunctionOverloadResolver to be able to build function for types inside Dynamic column.
    std::shared_ptr<const IFunctionOverloadResolver> function_overload_resolver;
    size_t dynamic_argument_index;
    /// When true, throw an exception if a dynamic variant type is incompatible with the function.
    /// When false (default), return NULL for incompatible rows instead.
    /// Resolved at construction time from the `dynamic_throw_on_type_mismatch` setting or the strictness
    /// override pinned by the caller, see `TypeMismatchStrictness.h`.
    bool throw_on_type_mismatch = true;
};

class FunctionBaseDynamicAdaptor final : public IFunctionBase
{
public:
    /// dynamic_argument_index_ is the argument the adaptor executes per type. The resolver picks it, because a function
    /// may handle some `Dynamic` arguments itself (see `IFunctionOverloadResolver::useDefaultImplementationForDynamicOrVariantArgument`).
    FunctionBaseDynamicAdaptor(
        std::shared_ptr<const IFunctionOverloadResolver> function_overload_resolver_, DataTypes arguments_, size_t dynamic_argument_index_);

    String getName() const override { return function_overload_resolver->getName(); }

    const DataTypes & getArgumentTypes() const override { return arguments; }
    const DataTypePtr & getResultType() const override { return return_type; }

    ExecutableFunctionPtr prepare(const ColumnsWithTypeAndName & /*arguments*/) const override
    {
        return std::make_unique<ExecutableFunctionDynamicAdaptor>(function_overload_resolver, dynamic_argument_index);
    }

    bool isSuitableForConstantFolding() const override { return false; }

    bool isStateful() const override { return function_overload_resolver->isStateful(); }

    bool isBlockDependent() const override { return function_overload_resolver->isBlockDependent(arguments); }

    bool isDeterministic() const override { return function_overload_resolver->isDeterministic(); }

    bool isDeterministicInScopeOfQuery() const override { return function_overload_resolver->isDeterministicInScopeOfQuery(); }

    bool isServerConstant() const override { return function_overload_resolver->isServerConstant(); }

    /// A `Dynamic` argument can hold a value of any type, and the function is built for the type of each value,
    /// so the answer is for the least stable type of it. The other arguments, such as an explicit time zone, are kept.
    FunctionStability getStability(const ColumnsWithTypeAndName & arguments_) const override;

    bool isShortCircuit(ShortCircuitSettings & settings, size_t number_of_arguments) const override { return function_overload_resolver->isShortCircuit(settings, number_of_arguments); }

    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return true; }

    bool isSpatialPredicate() const override { return function_overload_resolver->isSpatialPredicate(); }

    bool isBooleanValued() const override { return function_overload_resolver->isBooleanValued(); }

    bool isExpensive() const override { return function_overload_resolver->isExpensive(); }

    const IFunctionOverloadResolver & getFunctionOverloadResolver() const { return *function_overload_resolver; }

private:
    /// We remember the original IFunctionOverloadResolver to be able to build function for types inside Dynamic column.
    std::shared_ptr<const IFunctionOverloadResolver> function_overload_resolver;
    DataTypes arguments;
    DataTypePtr return_type;
    size_t dynamic_argument_index;
};


}
