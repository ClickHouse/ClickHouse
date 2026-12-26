#pragma once

#include <Columns/ColumnConst.h>
#include <Functions/IFunction.h>
#include <DataTypes/IDataType.h>
#include <Common/typeid_cast.h>

namespace DB
{

/// Following class implement IExecutableFunction via IFunction.

class FunctionToExecutableFunctionAdaptor final : public IExecutableFunction
{
public:
    explicit FunctionToExecutableFunctionAdaptor(std::shared_ptr<IFunction> function_) : function(std::move(function_)) {}

    [[nodiscard]] String getName() const override { return function->getName(); }
    void cancelExecution() const override { function->cancelExecution(); }

protected:

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const final;
    [[nodiscard]] ColumnPtr executeDryRunImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const final;

    [[nodiscard]] bool useDefaultImplementationForNulls() const final { return function->useDefaultImplementationForNulls(); }
    [[nodiscard]] bool isNullPropagating(const DataTypePtr & result_type) const final { return function->isNullPropagating(result_type); }
    [[nodiscard]] bool isResultIndependentOfNullability(const DataTypes & arguments, const DataTypePtr & result_type) const final
    {
        return function->isResultIndependentOfNullability(arguments, result_type);
    }
    [[nodiscard]] bool useDefaultImplementationForNothing() const final { return function->useDefaultImplementationForNothing(); }
    [[nodiscard]] bool useDefaultImplementationForConstants() const final { return function->useDefaultImplementationForConstants(); }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const final { return function->useDefaultImplementationForLowCardinalityColumns(); }
    [[nodiscard]] ColumnPtr executeForLowCardinalityResultImpl(
        const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const final
    {
        return function->executeForLowCardinalityResultImpl(arguments, result_type, input_rows_count);
    }
    [[nodiscard]] bool useDefaultImplementationForSparseColumns() const final { return function->useDefaultImplementationForSparseColumns(); }
    [[nodiscard]] bool useDefaultImplementationForReplicatedColumns() const final { return function->useDefaultImplementationForReplicatedColumns(); }

    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const final { return function->getArgumentsThatAreAlwaysConstant(); }
    [[nodiscard]] bool canBeExecutedOnDefaultArguments() const override { return function->canBeExecutedOnDefaultArguments(); }
    [[nodiscard]] bool canBeExecutedOnDefaultArguments(const ColumnsWithTypeAndName & arguments) const override { return function->canBeExecutedOnDefaultArguments(arguments); }
    [[nodiscard]] bool isResultIndependentOfArgumentValues(const ColumnsWithTypeAndName & arguments) const override { return function->isResultIndependentOfArgumentValues(arguments); }
    /// TODO: most functions still answer this through `isSuitableForShortCircuitArgumentsExecution`
    /// (see `IFunction::canThrow`). Once enough of them describe it on their own, the default
    /// should become the conservative `true` instead of that approximation.
    [[nodiscard]] bool canThrow(const DataTypesWithConstInfo & arguments) const override { return function->canThrow(arguments); }
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return function->isDeterministicInScopeOfQuery(); }

private:
    std::shared_ptr<IFunction> function;
};

/// Following class implement IFunctionBase via IFunction.

class FunctionToFunctionBaseAdaptor final : public IFunctionBase
{
public:
    FunctionToFunctionBaseAdaptor(
        std::shared_ptr<IFunction> function_, DataTypes arguments_, DataTypePtr result_type_, bool built_by_generic_resolver_ = false,
        ColumnsWithTypeAndName constant_arguments_ = {})
        : function(std::move(function_))
        , arguments(std::move(arguments_))
        , result_type(std::move(result_type_))
        , built_by_generic_resolver(built_by_generic_resolver_)
        , constant_arguments(std::move(constant_arguments_))
    {
    }

    /// The arguments with only their constant columns, for `constant_arguments_`, if `function` uses them.
    static ColumnsWithTypeAndName constantArguments(const IFunction & function, const ColumnsWithTypeAndName & arguments)
    {
        ColumnsWithTypeAndName result;
        if (function.resultSettingsDependOnConstants())
        {
            for (const auto & argument : arguments)
                result.emplace_back(argument.column && isColumnConst(*argument.column) ? argument.column : nullptr, argument.type, argument.name);
        }
        return result;
    }

    String getName() const override { return function->getName(); }

    bool isEqual(const IFunctionBase & rhs) const override
    {
        const auto * other = typeid_cast<const FunctionToFunctionBaseAdaptor *>(&rhs);
        if (!other)
            return false;
        if (function.get() != other->function.get())
            return false;
        if (!result_type->equals(*other->result_type))
            return false;
        if (arguments.size() != other->arguments.size())
            return false;
        for (size_t i = 0; i < arguments.size(); ++i)
        {
            if (!arguments[i]->equals(*other->arguments[i]))
                return false;
        }
        return true;
    }

    void updateHashImpl(SipHash & hash) const override { function->updateHash(hash); }

    [[nodiscard]] bool resultDependsOnSetting(const FunctionResultSetting & setting) const override
    {
        if (!constant_arguments.empty())
            return function->resultDependsOnSettingOfConstants(setting, constant_arguments, result_type);
        return function->resultDependsOnSetting(setting, arguments, result_type);
    }

    const DataTypes & getArgumentTypes() const override { return arguments; }
    const DataTypePtr & getResultType() const override { return result_type; }

    const FunctionPtr & getFunction() const { return function; }

#if USE_EMBEDDED_COMPILER

    ColumnNumbers getArgumentsThatDontParticipateInCompilation(const DataTypes & types) const override
    {
        return function->getArgumentsThatDontParticipateInCompilation(types);
    }

    bool isCompilable() const override { return function->isCompilable(getArgumentTypes(), getResultType()); }

    llvm::Value * compile(llvm::IRBuilderBase & builder, const ValuesWithType & compile_arguments) const override
    {
        return function->compile(builder, compile_arguments, getResultType());
    }

#endif

    ExecutableFunctionPtr prepare(const ColumnsWithTypeAndName & /*arguments*/) const override
    {
        return std::make_unique<FunctionToExecutableFunctionAdaptor>(function);
    }

    bool isSuitableForConstantFolding() const override { return function->isSuitableForConstantFolding(); }

    ColumnPtr getConstantResultForNonConstArguments(const ColumnsWithTypeAndName & arguments_, const DataTypePtr & result_type_) const override
    {
        return function->getConstantResultForNonConstArguments(arguments_, result_type_);
    }

    bool isStateful() const override { return function->isStateful(); }
    bool hasObservableSideEffects() const override { return function->hasObservableSideEffects(); }
    bool isSpatialPredicate() const override { return function->isSpatialPredicate(); }
    bool isBooleanValued() const override { return function->isBooleanValued(); }


    bool isVolumeReducing() const override { return function->isVolumeReducing(); }

    bool isExpensive() const override { return function->isExpensive(); }

    bool isInjective(const ColumnsWithTypeAndName & sample_columns) const override;

    ComparisonOrderDomain getComparisonOrderDomain() const override
    {
        return function->getComparisonOrderDomain(arguments);
    }

    bool isDeterministic() const override { return function->isDeterministic(); }

    bool isDeterministicInScopeOfQuery() const override { return function->isDeterministicInScopeOfQuery(); }

    bool isServerConstant() const override  { return function->isServerConstant(); }

    bool dependsOnArgumentNames() const override { return function->dependsOnArgumentNames(result_type); }
    std::optional<Names> getUsedArgumentNames() const override { return function->getUsedArgumentNames(result_type); }

    bool isShortCircuit(ShortCircuitSettings & settings, size_t /*number_of_arguments*/) const override
    {
        return function->isShortCircuitForArgumentTypes(settings, arguments);
    }

    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & args) const override { return function->isSuitableForShortCircuitArgumentsExecution(args); }

    /// Unlike `FunctionToExecutableFunctionAdaptor::canThrow`, it does not fall back to the approximation by
    /// `isSuitableForShortCircuitArgumentsExecution`: it is used to reorder the arguments of `and`/`or`,
    /// which must never introduce an exception.
    bool canThrow(const DataTypesWithConstInfo & args) const override { return function->canThrowIfKnown(args).value_or(true); }

    bool isNameInsensitive() const override { return function->isNameInsensitive(); }

    bool hasSameResultFor(
        const ColumnsWithTypeAndName & arguments_, const ColumnsWithTypeAndName & other_arguments, const DataTypePtr & other_result_type) const override
    {
        return function->hasSameResultFor(arguments_, result_type, other_arguments, other_result_type);
    }

    bool hasInformationAboutMonotonicity() const override { return function->hasInformationAboutMonotonicity(); }

    bool hasInformationAboutPreimage() const override { return function->hasInformationAboutPreimage(); }

    Monotonicity getMonotonicityForRange(const IDataType & type, const Field & left, const Field & right) const override
    {
        return function->getMonotonicityForRange(type, left, right);
    }

    FieldIntervalPtr getPreimage(const IDataType & type, const Field & point) const override
    {
        return function->getPreimage(type, point);
    }

    FunctionOverloadResolverPtr recreateOverloadResolver() const override;

private:
    std::shared_ptr<IFunction> function;
    DataTypes arguments;
    DataTypePtr result_type;
    /// The factory created `function` for any argument types, unlike the resolvers that create a function for given argument types.
    bool built_by_generic_resolver;
    /// The arguments with only the constant columns, kept when `IFunction::resultSettingsDependOnConstants`.
    ColumnsWithTypeAndName constant_arguments;
};


/// Following class implement IFunctionOverloadResolver via IFunction.

class FunctionToOverloadResolverAdaptor : public IFunctionOverloadResolver
{
public:
    explicit FunctionToOverloadResolverAdaptor(std::shared_ptr<IFunction> function_) : function(std::move(function_)) {}

    bool isDeterministic() const override { return function->isDeterministic(); }
    bool isDeterministicInScopeOfQuery() const override { return function->isDeterministicInScopeOfQuery(); }
    bool isInjective(const ColumnsWithTypeAndName & columns) const override { return function->isInjective(columns); }
    bool isSpatialPredicate() const override { return function->isSpatialPredicate(); }
    bool isBooleanValued() const override { return function->isBooleanValued(); }
    bool isExpensive() const override { return function->isExpensive(); }

    String getName() const override { return function->getName(); }
    void checkAccessOnBuild() const override { function->checkAccessOnBuild(); }
    void checkArgumentsAccessOnBuild(const ColumnsWithTypeAndName & arguments) const override { function->checkArgumentsAccessOnBuild(arguments); }
    bool isStateful() const override { return function->isStateful(); }
    bool isVariadic() const override { return function->isVariadic(); }
    bool isServerConstant() const override { return function->isServerConstant(); }
    bool isVolumeReducing() const override { return function->isVolumeReducing(); }
    bool isShortCircuit(IFunctionBase::ShortCircuitSettings & settings, size_t number_of_arguments) const override { return function->isShortCircuit(settings, number_of_arguments); }
    bool isHigherOrderFunction() const override { return function->isHigherOrderFunction(); }
    bool allowsOmittingParentheses() const override { return function->allowsOmittingParentheses(); }

    size_t getNumberOfArguments() const override { return function->getNumberOfArguments(); }

    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return function->getArgumentsThatAreAlwaysConstant(); }
    ColumnNumbers getArgumentsThatDontImplyNullableReturnType(size_t number_of_arguments) const override
    {
        return function->getArgumentsThatDontImplyNullableReturnType(number_of_arguments);
    }

    DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override { return function->getReturnTypeImpl(arguments); }
    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override { return function->getReturnTypeImpl(arguments); }
    String getSignatureString() const override { return function->getSignatureString(); }
    int getWrongNumberOfArgumentsErrorCode(size_t number_of_arguments) const override
    {
        return function->getWrongNumberOfArgumentsErrorCode(number_of_arguments);
    }

    bool useDefaultImplementationForNulls() const override { return function->useDefaultImplementationForNulls(); }
    bool useDefaultImplementationForNothing() const override { return function->useDefaultImplementationForNothing(); }
    bool useDefaultImplementationForLowCardinalityColumns() const override { return function->useDefaultImplementationForLowCardinalityColumns(); }
    bool useDefaultImplementationForSparseColumns() const override { return function->useDefaultImplementationForSparseColumns(); }
    bool canBeExecutedOnLowCardinalityDictionary() const override { return function->canBeExecutedOnLowCardinalityDictionary(); }
    bool useDefaultImplementationForDynamic() const override { return function->useDefaultImplementationForDynamic(); }
    DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override { return function->getReturnTypeForDefaultImplementationForDynamic(); }
    DataTypePtr getReturnTypeForDefaultImplementationForDynamic(const DataTypes & arguments) const override { return function->getReturnTypeForDefaultImplementationForDynamic(arguments); }
    bool useDefaultImplementationForVariant() const override { return function->useDefaultImplementationForVariant(); }
    bool useDefaultImplementationForVariantWithCustomName(const DataTypePtr & type) const override { return function->useDefaultImplementationForVariantWithCustomName(type); }
    bool useDefaultImplementationForDynamicOrVariantArgument(const ColumnsWithTypeAndName & arguments, size_t argument_index) const override
    {
        return function->useDefaultImplementationForDynamicOrVariantArgument(arguments, argument_index);
    }

    FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type) const override
    {
        DataTypes data_types(arguments.size());
        for (size_t i = 0; i < arguments.size(); ++i)
            data_types[i] = arguments[i].type;

        return std::make_unique<FunctionToFunctionBaseAdaptor>(
            function, data_types, result_type, /*built_by_generic_resolver=*/ true,
            FunctionToFunctionBaseAdaptor::constantArguments(*function, arguments));
    }

    void getLambdaArgumentTypesImpl(DataTypes & arguments) const override { function->getLambdaArgumentTypes(arguments); }

    const IFunction * getFunction() const { return function.get(); }

private:
    std::shared_ptr<IFunction> function;
};

inline FunctionOverloadResolverPtr FunctionToFunctionBaseAdaptor::recreateOverloadResolver() const
{
    if (built_by_generic_resolver)
        return std::make_shared<FunctionToOverloadResolverAdaptor>(function);
    return function->recreateOverloadResolver();
}


}
