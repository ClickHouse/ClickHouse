#include <Analyzer/QueryParameterPlaceholder.h>

#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Common/Exception.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/IFunction.h>
#include <Parsers/ASTQueryParameter.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_QUERY_PARAMETER;
}

namespace
{

constexpr auto function_name = "__queryParameter";

/// The header of an expression with the placeholder can be computed, but not its values.
class ExecutableFunctionQueryParameterPlaceholder final : public IExecutableFunction
{
public:
    explicit ExecutableFunctionQueryParameterPlaceholder(String parameter_name_) : parameter_name(std::move(parameter_name_)) {}

    String getName() const override { return function_name; }

protected:
    ColumnPtr executeImpl(const ColumnsWithTypeAndName &, const DataTypePtr &, size_t) const override
    {
        throw Exception(ErrorCodes::BAD_QUERY_PARAMETER,
            "Query parameter {} has no value when the definition of a view is analyzed, so an expression with it cannot be evaluated",
            backQuote(parameter_name));
    }

    ColumnPtr executeDryRunImpl(const ColumnsWithTypeAndName &, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        return result_type->createColumnConstWithDefaultValue(input_rows_count)->convertToFullColumnIfConst();
    }

    bool useDefaultImplementationForNulls() const override { return false; }
    bool useDefaultImplementationForNothing() const override { return false; }
    bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    bool useDefaultImplementationForSparseColumns() const override { return false; }

private:
    String parameter_name;
};

class FunctionQueryParameterPlaceholder final : public IFunctionBase
{
public:
    FunctionQueryParameterPlaceholder(String parameter_name_, DataTypePtr result_type_)
        : parameter_name(std::move(parameter_name_))
        , argument_types{std::make_shared<DataTypeString>(), std::make_shared<DataTypeString>()}
        , result_type(std::move(result_type_))
    {
    }

    String getName() const override { return function_name; }
    const DataTypes & getArgumentTypes() const override { return argument_types; }
    const DataTypePtr & getResultType() const override { return result_type; }

    ExecutableFunctionPtr prepare(const ColumnsWithTypeAndName &) const override
    {
        return std::make_shared<ExecutableFunctionQueryParameterPlaceholder>(parameter_name);
    }

    bool isDeterministic() const override { return false; }
    bool isSuitableForConstantFolding() const override { return false; }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }

private:
    String parameter_name;
    DataTypes argument_types;
    DataTypePtr result_type;
};

}

QueryTreeNodePtr makeQueryParameterPlaceholder(const ASTQueryParameter & query_parameter)
{
    auto result_type = DataTypeFactory::instance().get(query_parameter.type);

    /// The arguments are only for messages: the node is printed as `__queryParameter('name', 'Type')`.
    auto function_node = std::make_shared<FunctionNode>(function_name);
    function_node->getArguments().getNodes().push_back(std::make_shared<ConstantNode>(Field(query_parameter.name)));
    function_node->getArguments().getNodes().push_back(std::make_shared<ConstantNode>(Field(query_parameter.type)));
    function_node->resolveAsFunction(std::make_shared<FunctionQueryParameterPlaceholder>(query_parameter.name, std::move(result_type)));
    return function_node;
}

bool isQueryParameterPlaceholder(const FunctionNode & function_node)
{
    auto function = function_node.getFunction();
    return function && typeid_cast<const FunctionQueryParameterPlaceholder *>(function.get());
}

}
