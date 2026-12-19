#pragma once

#include <Functions/IFunction.h>
#include <Interpreters/Context_fwd.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

struct ITokenizer;

class ExecutableFunctionHasPhrase final : public IExecutableFunction
{
public:
    static constexpr auto name = "hasPhrase";

    ExecutableFunctionHasPhrase(
        std::shared_ptr<const ITokenizer> tokenizer_, VectorWithMemoryTracking<String> phrase_tokens_, VectorWithMemoryTracking<size_t> failure_table_)
        : tokenizer(std::move(tokenizer_))
        , phrase_tokens(std::move(phrase_tokens_))
        , failure_table(std::move(failure_table_))
    {
    }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override;

private:
    std::shared_ptr<const ITokenizer> tokenizer;
    VectorWithMemoryTracking<String> phrase_tokens;
    VectorWithMemoryTracking<size_t> failure_table;
};

class FunctionBaseHasPhrase final : public IFunctionBase
{
public:
    static constexpr auto name = "hasPhrase";

    FunctionBaseHasPhrase(
        std::shared_ptr<const ITokenizer> tokenizer_,
        VectorWithMemoryTracking<String> phrase_tokens_,
        DataTypes argument_types_,
        DataTypePtr result_type_)
        : tokenizer(std::move(tokenizer_))
        , phrase_tokens(std::move(phrase_tokens_))
        , argument_types(std::move(argument_types_))
        , result_type(std::move(result_type_))
    {
    }

    String getName() const override { return name; }
    const DataTypes & getArgumentTypes() const override { return argument_types; }
    const DataTypePtr & getResultType() const override { return result_type; }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return true; }
    bool isBooleanValued() const override { return true; }

    ExecutableFunctionPtr prepare(const ColumnsWithTypeAndName &) const override;

private:
    std::shared_ptr<const ITokenizer> tokenizer;
    VectorWithMemoryTracking<String> phrase_tokens;
    DataTypes argument_types;
    DataTypePtr result_type;
};

class FunctionHasPhraseOverloadResolver final : public IFunctionOverloadResolver
{
public:
    static constexpr auto name = "hasPhrase";

    static FunctionOverloadResolverPtr create(ContextPtr context)
    {
        return std::make_unique<FunctionHasPhraseOverloadResolver>(context);
    }

    explicit FunctionHasPhraseOverloadResolver(ContextPtr context);

    String getName() const override { return name; }
    size_t getNumberOfArguments() const override { return 0; }
    bool isVariadic() const override { return true; }
    bool isBooleanValued() const override { return true; }
    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1, 2}; }

    String getSignatureString() const override
    {
        return "(StringOrFixedString | Array(MaybeNullable(StringOrFixedString) | IsNothing), "
               "const String | Array(String | IsNothing), [const String]) -> UInt8";
    }

    FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & return_type) const override;
};

/// Internal, for text index rewrites: whether `phrase` lies within one of the token sequences of a row.
class FunctionHasPhraseInTokenSequences final : public IFunction
{
public:
    static constexpr auto name = "__hasPhraseInTokenSequences";

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionHasPhraseInTokenSequences>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return true; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override;
    [[nodiscard]] ColumnPtr
    executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override;
};

}
