#include <Functions/IFunction.h>
#include <Functions/FunctionFactory.h>
#include <DataTypes/DataTypeNullable.h>
#include <Columns/ColumnNullable.h>
#include <Core/ColumnNumbers.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>

#if USE_EMBEDDED_COMPILER
#include <llvm/IR/IRBuilder.h>
#include <DataTypes/Native.h>
#endif


namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_experimental_nullable_array_type;
}

namespace
{

/// If value is not Nullable or NULL, wraps it to Nullable.
class FunctionToNullable final : public IFunction
{
public:
    static constexpr auto name = "toNullable";

    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionToNullable>(context && context->getSettingsRef()[Setting::allow_experimental_nullable_array_type]);
    }

    explicit FunctionToNullable(bool allow_nullable_array_) : allow_nullable_array(allow_nullable_array_) {}

    [[nodiscard]] std::string getName() const override
    {
        return name;
    }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool isNullPropagating(const DataTypePtr & result_type) const override { return isNullableOrLowCardinalityNullable(result_type); }
    [[nodiscard]] bool useDefaultImplementationForNothing() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    /// Wrapping a value in `Nullable` cannot fail.
    [[nodiscard]] std::optional<bool> canThrowIfKnown(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    /// Disable the default LowCardinality handling to preserve nested LowCardinality in compound types
    /// (e.g., Tuple(LowCardinality(UInt8), UInt8)). The default implementation would recursively strip
    /// LowCardinality from all nested types, which is incorrect for toNullable - it should only wrap
    /// the type in Nullable without modifying inner types.
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(T) -> Nullable(T)";
    }

    /// The column-aware overload is the one that applies the signature, so it is the one to override.
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        /// The experimental `Nullable(Array(T))`. Without the setting, the signature rejects an `Array`.
        if (allow_nullable_array && arguments.size() == 1 && isArray(arguments[0].type))
            return makeNullableAllowingArray(arguments[0].type);
        return IFunction::getReturnTypeImpl(arguments);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t) const override
    {
        if (isNullableArray(*result_type))
            return makeNullableAllowingArray(arguments[0].column);
        return makeNullableOrLowCardinalityNullable(arguments[0].column);
    }

    [[nodiscard]] bool hasInformationAboutMonotonicity() const override { return true; }

    [[nodiscard]] Monotonicity getMonotonicityForRange(const IDataType &, const Field &, const Field &) const override
    {
        return { .is_monotonic = true, .is_positive = true, .is_always_monotonic = true, .is_strict = true };
    }

#if USE_EMBEDDED_COMPILER
    [[nodiscard]] bool isCompilableImpl(const DataTypes & arguments, const DataTypePtr &) const override { return canBeNativeType(arguments[0]); }

    llvm::Value *
    compileImpl(llvm::IRBuilderBase & builder, const ValuesWithType & arguments, const DataTypePtr & result_type) const override
    {
        auto & b = static_cast<llvm::IRBuilder<> &>(builder);
        return nativeCast(b, arguments[0], result_type);
    }
#endif

private:
    const bool allow_nullable_array;


};

}

REGISTER_FUNCTION(ToNullable)
{
    FunctionDocumentation::Description description = R"(
Converts the provided argument type to `Nullable`.
    )";
    FunctionDocumentation::Syntax syntax = "toNullable(x)";
    FunctionDocumentation::Arguments arguments = {
        {"x", "A value of any non-compound type.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the input value but of `Nullable` type.", {"Nullable(Any)"}};
    FunctionDocumentation::Examples examples = {
        {"Usage example",
         R"(
SELECT toTypeName(10), toTypeName(toNullable(10));
        )",
         R"(
┌─toTypeName(10)─┬─toTypeName(toNullable(10))─┐
│ UInt8          │ Nullable(UInt8)            │
└────────────────┴────────────────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in{1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Null;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionToNullable>(documentation);
}

}
