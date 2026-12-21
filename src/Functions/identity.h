#pragma once
#include <DataTypes/IDataType.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context_fwd.h>
#include <Common/Exception.h>

#if USE_EMBEDDED_COMPILER
#    include <DataTypes/Native.h>
#    include <llvm/IR/IRBuilder.h>
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

class FunctionIdentityBase : public IFunction
{
public:
    FunctionIdentityBase(const char * name_, [[maybe_unused]] bool is_identity_)
        : function_name(name_)
#if USE_EMBEDDED_COMPILER
        , is_identity(is_identity_)
#endif
    {}

    static FunctionPtr create(ContextPtr, const char * name, bool is_identity)
    {
        return std::make_shared<FunctionIdentityBase>(name, is_identity);
    }

    [[nodiscard]] String getName() const override { return function_name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }
    [[nodiscard]] bool isSuitableForConstantFolding() const override { return false; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }
    /// The argument is returned as it is.
    [[nodiscard]] std::optional<bool> canThrowIfKnown(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] String getSignatureString() const override { return "(T) -> T"; }

    /// `executeImpl` returns the argument column verbatim, so the result type must be exactly the
    /// argument type. The default `LowCardinality` implementation strips (nested) `LowCardinality` from
    /// the declared result type while the passthrough column keeps it, yielding a type/column mismatch
    /// that later aborts during serialization (e.g. `WITH TOTALS` const key). Keep the type identical
    /// to the column; this override stays authoritative on the type path, so the signature above is
    /// documentation-only.
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }

    /// Same reasoning for `Variant`: the adaptor reassembles a bare `Variant` and drops a custom name
    /// such as `Geometry`, which would no longer match the passed-through column.
    [[nodiscard]] bool useDefaultImplementationForVariant() const override { return false; }

    /// Same reasoning for `Nullable`: the default implementation unwraps the argument and wraps the result
    /// again only where the result can be inside `Nullable`, so the experimental `Nullable(Array(T))` would
    /// come out as `Array(T)`, with an empty array in place of each NULL.
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        return arguments.front();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t /*input_rows_count*/) const override
    {
        return arguments.front().column;
    }

#if USE_EMBEDDED_COMPILER
    [[nodiscard]] bool isCompilableImpl(const DataTypes & /*types*/, const DataTypePtr & result_type) const override
    {
        return is_identity && canBeNativeType(result_type);
    }

    llvm::Value *
    compileImpl(llvm::IRBuilderBase & /*builder*/, const ValuesWithType & arguments, const DataTypePtr & /*result_type*/) const override
    {
        return arguments[0].value;
    }
#endif

private:
    const char * function_name;
#if USE_EMBEDDED_COMPILER
    bool is_identity;
#endif
};


/// Default-constructible identity function, used as a template argument in FunctionMapToArrayAdapter
class FunctionIdentity final : public FunctionIdentityBase
{
public:
    FunctionIdentity() : FunctionIdentityBase("identity", true) {}
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionIdentity>(); }

    /// Used as the internal impl of passthrough map functions (FunctionMapToArrayAdapter), whose
    /// array-returning convention deliberately strips nested LowCardinality. Restore the default
    /// behavior so the base-class override applies only to user-facing identity()/__scalarSubqueryResult.
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return true; }
    /// The adapter forwards this one too: `mapKeys(NULL)` is NULL through the default implementation.
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return true; }
};


class FunctionActionName final : public FunctionIdentityBase
{
public:
    FunctionActionName() : FunctionIdentityBase("__actionName", false) {}
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionActionName>(); }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0, 1}; }

    /// Do not allow any argument to have type other than String
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForNothing() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }

    /// Override the inherited signature: `__actionName` takes two String
    /// arguments, not one. The base `(T) -> T` is wrong here (wrong arity),
    /// and existing tests annotate non-String rejection as `BAD_ARGUMENTS`,
    /// which the legacy `getReturnTypeImpl` below preserves. Returning an
    /// empty string disables the declarative-signature framework, so the
    /// manual override is fully authoritative.
    [[nodiscard]] String getSignatureString() const override { return ""; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        for (const auto & arg : arguments)
        {
            if (WhichDataType(arg).isString())
                continue;
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function __actionName is internal nad should not be used directly");
        }

        return arguments.front();
    }
};

}
