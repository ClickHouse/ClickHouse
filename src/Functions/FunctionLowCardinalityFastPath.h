#pragma once

#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Functions/IFunctionAdaptors.h>
#include <Interpreters/Context_fwd.h>

#include <concepts>
#include <memory>

namespace DB
{

/// A function provides its specialized LowCardinality execution path by implementing this hook.
/// It returns the result column, or nullptr when it cannot handle this particular call, in which
/// case the arguments are processed as if the hook did not exist.
template <typename Base>
concept HasLowCardinalityFastPath = requires(
    const Base & base, const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count)
{
    { base.tryExecuteLowCardinality(arguments, result_type, input_rows_count) } -> std::same_as<ColumnPtr>;
};

/** Adds a specialized LowCardinality execution path to an existing function.
  *
  * Normally LowCardinality arguments are converted to full columns before executeImpl runs (or
  * the function is executed once per dictionary entry, when possible). A function that wants to
  * see the LowCardinality columns themselves has to disable that conversion, and with it loses
  * everything else the generic code does for LowCardinality arguments: wrapping the result type
  * in LowCardinality, making the result Nullable for LowCardinality(Nullable) arguments,
  * execution on the dictionary, constant folding. This mixin restores those behaviors, so that
  * Base only implements the fast path itself: a tryExecuteLowCardinality method that returns
  * nullptr when it does not apply (see HasLowCardinalityFastPath above). Base must otherwise be
  * an ordinary stateless IFunction with all default implementations left enabled, constructible
  * either from ContextPtr (when it needs settings) or by default. The function is registered as
  * FunctionWithLowCardinalityFastPath<Base>.
  *
  * The mixin inherits from Base instead of wrapping it, because IFunction has dozens of other
  * virtual methods (isDeterministic, getMonotonicityForRange, ...) that a wrapper would have to
  * forward one by one, and a missed one would go unnoticed. Only six methods are overridden:
  *
  * - useDefaultImplementationForLowCardinalityColumns() returns false, so executeImpl sees the
  *   original LowCardinality columns.
  *
  * - useDefaultImplementationForConstants() must then also return false. The generic code
  *   handles LowCardinality before constants, and execution on the dictionary requires constant
  *   arguments to still be constants (it resizes them to the dictionary size). If constants were
  *   already unwrapped to full columns here, redoing the call (below) would run the dictionary
  *   code on mismatched row counts.
  *
  * - executeImpl() tries the fast path first. If it declines and any argument type contains
  *   LowCardinality (or all arguments are constant, since that default is off too), the call is
  *   redone on a plain Base instance with the defaults enabled, which behaves exactly like the
  *   function did before the fast path existed. Redoing the call is deliberately preferred over
  *   reimplementing the default handling here: the declared type and the produced column must
  *   agree, and the rules for wrapping results in LowCardinality and for handling
  *   Nullable inside LowCardinality are easy to get wrong.
  *
  * - `executeImplDryRun` takes that same path with the dry run forwarded to the delegate and to
  *   `Base`, so that a dry run's column is produced by the path whose result type `getReturnTypeImpl`
  *   below declares.
  *
  * - getReturnTypeImpl(ColumnsWithTypeAndName) is likewise redone on the plain Base instance
  *   whenever an argument type contains LowCardinality, since disabling the conversion also
  *   changes how the return type is deduced (a LowCardinality(Nullable) argument no longer makes
  *   the result Nullable, and the result type is no longer wrapped in LowCardinality).
  *
  * - isResultIndependentOfNullability() is answered by the plain Base instance: the values are
  *   the same, and the default implementation would return false because of the first override
  *   above.
  */
template <typename Base>
requires HasLowCardinalityFastPath<Base>
class FunctionWithLowCardinalityFastPath : public Base
{
public:
    static FunctionPtr create(ContextPtr context)
    {
        if constexpr (std::is_constructible_v<Base, ContextPtr>)
            return std::make_shared<FunctionWithLowCardinalityFastPath>(context);
        else
            return std::make_shared<FunctionWithLowCardinalityFastPath>();
    }

    FunctionWithLowCardinalityFastPath()
        requires std::is_default_constructible_v<Base>
        : delegate(std::make_shared<Base>())
    {
    }

    explicit FunctionWithLowCardinalityFastPath(ContextPtr context)
        requires std::is_constructible_v<Base, ContextPtr>
        : Base(context), delegate(std::make_shared<Base>(context))
    {
    }

    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return false; }

    [[nodiscard]] bool isResultIndependentOfNullability(const DataTypes & arguments, const DataTypePtr & result_type) const override
    {
        return delegate->isResultIndependentOfNullability(arguments, result_type);
    }

    using Base::getReturnTypeImpl;
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        if (hasLowCardinalityTypes(arguments))
            return FunctionToOverloadResolverAdaptor(delegate).getReturnType(arguments);

        return Base::getReturnTypeImpl(arguments);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        return executeImplCommon(arguments, result_type, input_rows_count, /*dry_run=*/ false);
    }

    [[nodiscard]] ColumnPtr executeImplDryRun(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        return executeImplCommon(arguments, result_type, input_rows_count, /*dry_run=*/ true);
    }

private:
    [[nodiscard]] ColumnPtr executeImplCommon(
        const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count, bool dry_run) const
    {
        if (auto result = Base::tryExecuteLowCardinality(arguments, result_type, input_rows_count))
            return result;

        if (hasLowCardinalityTypes(arguments) || allArgumentColumnsAreConstant(arguments))
            return FunctionToExecutableFunctionAdaptor(delegate).execute(arguments, result_type, input_rows_count, dry_run);

        return dry_run ? Base::executeImplDryRun(arguments, result_type, input_rows_count)
                       : Base::executeImpl(arguments, result_type, input_rows_count);
    }

    /// The delegate is stateless, so it is created once and shared across calls.
    std::shared_ptr<Base> delegate;
};

}
