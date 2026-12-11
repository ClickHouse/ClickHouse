#pragma once

#include <base/types.h>
#include <Core/Defines.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context_fwd.h>


#if USE_EMBEDDED_COMPILER
#    include <DataTypes/Native.h>
#    include <llvm/IR/IRBuilder.h>
#endif


/** Logical functions AND, OR, XOR and NOT support three-valued (or ternary) logic
  * https://en.wikibooks.org/wiki/Structured_Query_Language/NULLs_and_the_Three_Valued_Logic
  *
  * Functions XOR and NOT rely on "default implementation for NULLs":
  *   - if any of the arguments is of Nullable type, the return value type is Nullable
  *   - if any of the arguments is NULL, the return value is NULL
  *
  * Functions AND and OR provide their own special implementations for ternary logic
  */

namespace DB
{

namespace ErrorCodes
{
    extern const int TOO_FEW_ARGUMENTS_FOR_FUNCTION;
}

struct NameAnd { static constexpr auto name = "and"; };
struct NameOr { static constexpr auto name = "or"; };
struct NameXor { static constexpr auto name = "xor"; };
struct NameNot { static constexpr auto name = "not"; };

namespace FunctionsLogicalDetail
{
namespace Ternary
{
    using ResultType = UInt8;

    /** These values are carefully picked so that they could be efficiently evaluated with bitwise operations, which
      * are feasible for auto-vectorization by the compiler. The expression for the ternary value evaluation writes:
      *
      * ternary_value = ((value << 1) | is_null) & (1 << !is_null)
      *
      * The truth table of the above formula lists:
      *  +---------------+--------------+-------------+
      *  | is_null\value |      0       |      1      |
      *  +---------------+--------------+-------------+
      *  |             0 | 0b00 (False) | 0b10 (True) |
      *  |             1 | 0b01 (Null)  | 0b01 (Null) |
      *  +---------------+--------------+-------------+
      *
      * As the numerical values of False, Null and True are assigned in ascending order, the "and" and "or" of
      * ternary logic could be implemented with minimum and maximum respectively, which are also vectorizable.
      * https://en.wikipedia.org/wiki/Three-valued_logic
      *
      * This logic does not apply for "not" and "xor" - they work with default implementation for NULLs:
      *  anything with NULL returns NULL, otherwise use conventional two-valued logic.
      */
    static constexpr UInt8 False = 0;   /// 0b00
    static constexpr UInt8 Null = 1;    /// 0b01
    static constexpr UInt8 True = 2;   /// 0b10

    template <typename T>
    inline ResultType makeValue(T value)
    {
        return value != 0 ? Ternary::True : Ternary::False;
    }

    template <typename T>
    inline ResultType makeValue(T value, bool is_null)
    {
        if (is_null)
            return Ternary::Null;
        return makeValue<T>(value);
    }
}

#if USE_EMBEDDED_COMPILER

/// Cast LLVM value with type to Ternary
llvm::Value * nativeTernaryCast(llvm::IRBuilderBase & b, const DataTypePtr & from_type, llvm::Value * value);

/// Cast LLVM value with type to Ternary
llvm::Value * nativeTernaryCast(llvm::IRBuilderBase & b, const ValueWithType & value_with_type);

#endif

struct AndImpl
{
    using ResultType = UInt8;

    static constexpr bool isSaturable() { return true; }

    /// Final value in two-valued logic (no further operations with True, False will change this value)
    static constexpr bool isSaturatedValue(bool a) { return !a; }

    /// Final value in three-valued logic (no further operations with True, False, Null will change this value)
    static constexpr bool isSaturatedValueTernary(UInt8 a) { return a == Ternary::False; }

    static constexpr ResultType apply(UInt8 a, UInt8 b) { return a & b; }

    static constexpr ResultType ternaryApply(UInt8 a, UInt8 b) { return std::min(a, b); }

    /// Will use three-valued logic for NULLs (see above) or default implementation (any operation with NULL returns NULL).
    static constexpr bool specialImplementationForNulls() { return true; }

#if USE_EMBEDDED_COMPILER
    static llvm::Value * apply(llvm::IRBuilder<> & builder, llvm::Value * a, llvm::Value * b)
    {
        return builder.CreateAnd(a, b);
    }

    static llvm::Value * ternaryApply(llvm::IRBuilder<> & builder, llvm::Value * a, llvm::Value * b)
    {
        return builder.CreateSelect(builder.CreateICmpUGT(a, b), b, a);
    }
#endif
};

struct OrImpl
{
    using ResultType = UInt8;

    static constexpr bool isSaturable() { return true; }
    static constexpr bool isSaturatedValue(bool a) { return a; }
    static constexpr bool isSaturatedValueTernary(UInt8 a) { return a == Ternary::True; }
    static constexpr ResultType apply(UInt8 a, UInt8 b) { return a | b; }
    static constexpr ResultType ternaryApply(UInt8 a, UInt8 b) { return std::max(a, b); }
    static constexpr bool specialImplementationForNulls() { return true; }

#if USE_EMBEDDED_COMPILER
    static llvm::Value * apply(llvm::IRBuilder<> & builder, llvm::Value * a, llvm::Value * b)
    {
        return builder.CreateOr(a, b);
    }

    static llvm::Value * ternaryApply(llvm::IRBuilder<> & builder, llvm::Value * a, llvm::Value * b)
    {
        return builder.CreateSelect(builder.CreateICmpUGT(a, b), a, b);
    }
#endif

};

struct XorImpl
{
    using ResultType = UInt8;

    static constexpr bool isSaturable() { return false; }
    static constexpr bool isSaturatedValue(bool) { return false; }
    static constexpr bool isSaturatedValueTernary(UInt8) { return false; }
    static constexpr ResultType apply(UInt8 a, UInt8 b) { return a != b; }
    static constexpr ResultType ternaryApply(UInt8 a, UInt8 b) { return a != b; }
    static constexpr bool specialImplementationForNulls() { return false; }

#if USE_EMBEDDED_COMPILER
    static llvm::Value * apply(llvm::IRBuilder<> & builder, llvm::Value * a, llvm::Value * b)
    {
        return builder.CreateXor(a, b);
    }

    /// No ternaryApply: specialImplementationForNulls() is false, so the ternary path is never used.
#endif
};

template <typename A>
struct NotImpl
{
    using ResultType = UInt8;

    static ResultType apply(A a)
    {
        return !static_cast<bool>(a);
    }

#if USE_EMBEDDED_COMPILER
    static llvm::Value * apply(llvm::IRBuilder<> & builder, llvm::Value * a)
    {
        return builder.CreateNot(a);
    }
#endif
};

template <typename Impl, typename Name>
class FunctionAnyArityLogical final : public IFunction
{
public:
    static constexpr auto name = Name::name;
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionAnyArityLogical>(); }

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] bool isVariadic() const override { return true; }
    bool isShortCircuit(ShortCircuitSettings & settings, size_t /*number_of_arguments*/) const override
    {
        settings.arguments_with_disabled_lazy_execution.insert(0);
        settings.enable_lazy_execution_for_common_descendants_of_arguments = true;
        settings.force_enable_lazy_execution = false;
        settings.arguments_are_commutative = true;
        return name == NameAnd::name || name == NameOr::name;
    }

    /// The logical functions accept only numbers, so the result is defined for any input values.
    [[nodiscard]] std::optional<bool> canThrowIfKnown(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }
    template <bool with_profile>
    [[nodiscard]] ColumnPtr executeShortCircuit(
        ColumnsWithTypeAndName & arguments,
        const DataTypePtr & result_type,
        bool eager_arguments_reordered,
        FunctionExecutionProfile * profile) const;
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }
    [[nodiscard]] bool isBooleanValued() const override { return true; }
    [[nodiscard]] bool isNameInsensitive() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool canBeExecutedOnLowCardinalityDictionary() const override { return false; }

    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return !Impl::specialImplementationForNulls(); }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override { return make_intrusive<DataTypeUInt8>(); }

    /// `and`/`or` accept 2+ NativeNumber arguments, optionally Nullable or a NULL literal
    /// (they have `specialImplementationForNulls`); `xor` accepts only non-Nullable
    /// NativeNumber arguments. The result is `Bool` when any input is bare-`Bool`
    /// (not Nullable(Bool)), otherwise `UInt8`. For and/or, the result is wrapped
    /// in `Nullable` when any input is Nullable.
    ///
    /// The signature is authoritative. The "at least two operands" requirement is expressed
    /// by listing two mandatory positions before the ellipsis (`A1, A2, ...`): a suffixed
    /// variable carries a non-zero index, so the ellipsis walk-back takes only the trailing
    /// `A2` as the repeated unit while both `A1` and `A2` stay mandatory — i.e. two or more,
    /// any count, independently typed. (A bare `T, T, ...` would instead force the first two
    /// operands to share a type.) Too-few-arguments now surfaces as
    /// `NUMBER_OF_ARGUMENTS_DOESNT_MATCH`, the code the declarative checker uses for arity.
    [[nodiscard]] String getSignatureString() const override
    {
        if constexpr (Impl::specialImplementationForNulls())
        {
            return "(A1 : MaybeNullable(NativeNumber) | Nothing, A2 : MaybeNullable(NativeNumber) | Nothing, ...) -> "
                   "selectIf(anyNullable(A1, A2, ...), Nullable(selectIf(anyBool(A1, A2, ...), Bool, UInt8)), selectIf(anyBool(A1, A2, ...), Bool, UInt8))";
        }
        return "(A1 : NativeNumber, A2 : NativeNumber, ...) -> selectIf(anyBool(A1, A2, ...), Bool, UInt8)";
    }

    /// The signature accepts two or more arguments, so the only possible arity error is a call with
    /// fewer than two - the legacy resolver reported it as `TOO_FEW_ARGUMENTS_FOR_FUNCTION`.
    [[nodiscard]] int getWrongNumberOfArgumentsErrorCode(size_t /*number_of_arguments*/) const override
    {
        return ErrorCodes::TOO_FEW_ARGUMENTS_FOR_FUNCTION;
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & args, const DataTypePtr & result_type, size_t input_rows_count) const override;
    [[nodiscard]] ColumnPtr executeImplWithProfile(const ColumnsWithTypeAndName & args, const DataTypePtr & result_type, size_t input_rows_count, FunctionExecutionProfile * profile) const override;

    [[nodiscard]] ColumnPtr getConstantResultForNonConstArguments(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type) const override;

#if USE_EMBEDDED_COMPILER
    [[nodiscard]] bool isCompilableImpl(const DataTypes & arguments, const DataTypePtr &) const override
    {
        for (const auto & arg : arguments)
        {
            if (!canBeNativeType(arg))
                return false;
        }
        return true;
    }

    llvm::Value * compileImpl(llvm::IRBuilderBase & builder, const ValuesWithType & values, const DataTypePtr & result_type) const override
    {
        chassert(!values.empty());

        auto & b = static_cast<llvm::IRBuilder<> &>(builder);
        if constexpr (Impl::specialImplementationForNulls())
        {
            if (result_type->isNullable())
            {
                /// First we need to cast all values to ternary logic
                llvm::Value * ternary_result = nativeTernaryCast(b, values[0]);
                for (size_t i = 1; i < values.size(); ++i)
                {
                    llvm::Value * casted_value = nativeTernaryCast(b, values[i]);
                    ternary_result = Impl::ternaryApply(b, ternary_result, casted_value);
                }

                /// Then transform ternary logic to struct which represents nullable result
                llvm::Value * is_null = b.CreateICmpEQ(ternary_result, b.getInt8(Ternary::Null));
                llvm::Value * is_true = b.CreateICmpEQ(ternary_result, b.getInt8(Ternary::True));

                auto * nullable_result_type = toNativeType(b, result_type);
                auto * nullable_result = llvm::Constant::getNullValue(nullable_result_type);
                auto * nullable_result_with_value
                    = b.CreateInsertValue(nullable_result, b.CreateSelect(is_true, b.getInt8(1), b.getInt8(0)), {0});
                return b.CreateInsertValue(nullable_result_with_value, is_null, {1});
            }
        }

        llvm::Value * result = nativeBoolCast(b, values[0]);
        for (size_t i = 1; i < values.size(); ++i)
        {
            llvm::Value * casted_value = nativeBoolCast(b, values[i]);
            result = Impl::apply(b, result, casted_value);
        }
        return b.CreateSelect(result, b.getInt8(1), b.getInt8(0));
    }
#endif
};


template <template <typename> class Impl, typename Name>
class FunctionUnaryLogical final : public IFunction
{
public:
    static constexpr auto name = Name::name;
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionUnaryLogical>(); }

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(Bool) -> Bool OR (NativeNumber) -> UInt8";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override;

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override { return make_intrusive<DataTypeUInt8>(); }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    /// `not` accepts only numbers, so the result is defined for any input values.
    [[nodiscard]] std::optional<bool> canThrowIfKnown(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] bool isBooleanValued() const override { return true; }

    [[nodiscard]] bool isNameInsensitive() const override { return true; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t /*input_rows_count*/) const override;

#if USE_EMBEDDED_COMPILER
    [[nodiscard]] bool isCompilableImpl(const DataTypes &, const DataTypePtr &) const override { return true; }

    llvm::Value * compileImpl(llvm::IRBuilderBase & builder, const ValuesWithType & values, const DataTypePtr &) const override
    {
        auto & b = static_cast<llvm::IRBuilder<> &>(builder);
        return b.CreateSelect(Impl<UInt8>::apply(b, nativeBoolCast(b, values[0])), b.getInt8(1), b.getInt8(0));
    }
#endif
};

}

using FunctionAnd = FunctionsLogicalDetail::FunctionAnyArityLogical<FunctionsLogicalDetail::AndImpl, NameAnd>;
using FunctionOr = FunctionsLogicalDetail::FunctionAnyArityLogical<FunctionsLogicalDetail::OrImpl, NameOr>;
using FunctionXor = FunctionsLogicalDetail::FunctionAnyArityLogical<FunctionsLogicalDetail::XorImpl, NameXor>;
using FunctionNot = FunctionsLogicalDetail::FunctionUnaryLogical<FunctionsLogicalDetail::NotImpl, NameNot>;

}
