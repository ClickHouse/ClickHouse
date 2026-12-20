#include <Analyzer/LambdaNode.h>

#include <Common/assert_cast.h>
#include <Common/SipHash.h>

#include <DataTypes/IDataType.h>

#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>

#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>

namespace DB
{

LambdaArgumentsNode::LambdaArgumentsNode(Names argument_names)
    : ITableExpressionNode(QueryTreeNodeType::LAMBDA_ARGS, 0 /*children_size*/)
    , names(std::move(argument_names))
{
}

void LambdaArgumentsNode::setQuotes(std::vector<IdentifierPartQuote> argument_quotes)
{
    chassert(argument_quotes.empty() || argument_quotes.size() == names.size());
    quotes = std::move(argument_quotes);
}

void LambdaArgumentsNode::dumpTreeImpl(WriteBuffer & buffer, FormatState & format_state, size_t indent) const
{
    buffer << std::string(indent, ' ') << "ARGUMENTS id: " << format_state.getNodeId(this);

    if (hasAlias())
        buffer << ", alias: " << getAlias();

    size_t names_size = names.size();
    for (size_t i = 0; i < names_size; ++i)
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "ARGUMENT id: " << i << ", name: " << names[i];
        if (isPinned(i))
            buffer << ", double_quoted";
        if (i < types.size() && types[i])
            buffer << ", type: " << types[i]->getName();
    }
}

bool LambdaArgumentsNode::isEqualImpl(const IQueryTreeNode & rhs, CompareOptions compare_options) const
{
    const auto & rhs_typed = assert_cast<const LambdaArgumentsNode &>(rhs);
    if (names != rhs_typed.names)
        return false;

    if (!compare_options.compare_name_quotes)
        return true;

    for (size_t i = 0; i < names.size(); ++i)
        if (isPinned(i) != rhs_typed.isPinned(i))
            return false;

    return true;
}

void LambdaArgumentsNode::updateTreeHashImpl(HashState & hash_state, CompareOptions compare_options) const
{
    hash_state.update(names.size());
    for (const auto & name : names)
    {
        hash_state.update(name.size());
        hash_state.update(name);
    }

    /// Only pinned arguments are mixed in, so the hash of an unquoted lambda stays unchanged.
    if (!compare_options.compare_name_quotes)
        return;
    for (size_t i = 0; i < names.size(); ++i)
        if (isPinned(i))
            hash_state.update(i);
}

QueryTreeNodePtr LambdaArgumentsNode::cloneImpl() const
{
    auto result = std::make_shared<LambdaArgumentsNode>(names);
    result->quotes = quotes;
    result->types = types;
    return result;
}

ASTPtr LambdaArgumentsNode::toASTImpl(const ConvertToASTOptions & /*options*/) const
{
    auto expression_list_ast = make_intrusive<ASTExpressionList>();
    expression_list_ast->children.reserve(names.size());

    for (size_t i = 0; i < names.size(); ++i)
        expression_list_ast->children.push_back(make_intrusive<ASTIdentifier>(
            IdentifierName({IdentifierPart{names[i], i < quotes.size() ? quotes[i] : IdentifierPartQuote::Unquoted}})));

    return expression_list_ast;
}

LambdaNode::LambdaNode(LambdaArgumentsNodePtr arguments_, QueryTreeNodePtr expression_, bool is_operator_, DataTypePtr result_type_)
    : IQueryTreeNode(QueryTreeNodeType::LAMBDA, children_size)
    , result_type(std::move(result_type_))
    , is_operator(is_operator_)
{
    children[arguments_child_index] = std::move(arguments_);
    children[expression_child_index] = std::move(expression_);
}

void LambdaNode::dumpTreeImpl(WriteBuffer & buffer, FormatState & format_state, size_t indent) const
{
    buffer << std::string(indent, ' ') << "LAMBDA id: " << format_state.getNodeId(this);

    if (hasAlias())
        buffer << ", alias: " << getAlias();

    if (!getArguments().getNames().empty())
    {
        buffer << '\n';
        getArguments().dumpTreeImpl(buffer, format_state, indent + 2);
    }

    buffer << '\n' << std::string(indent + 2, ' ') << "EXPRESSION " << '\n';
    getExpression()->dumpTreeImpl(buffer, format_state, indent + 4);
}

bool LambdaNode::isEqualImpl(const IQueryTreeNode &, CompareOptions) const
{
    return true;
}

void LambdaNode::updateTreeHashImpl(HashState &, CompareOptions) const
{
}

QueryTreeNodePtr LambdaNode::cloneImpl() const
{
    return std::make_shared<LambdaNode>(static_pointer_cast<LambdaArgumentsNode>(children[arguments_child_index]), getExpression(), is_operator, result_type);
}

ASTPtr LambdaNode::toASTImpl(const ConvertToASTOptions & options) const
{
    auto lambda_function_arguments_ast = make_intrusive<ASTExpressionList>();

    auto tuple_function = make_intrusive<ASTFunction>();
    tuple_function->name = "tuple";
    tuple_function->children.push_back(children[arguments_child_index]->toAST(options));
    tuple_function->arguments = tuple_function->children.back();
    tuple_function->setIsOperator(true);

    lambda_function_arguments_ast->children.push_back(std::move(tuple_function));
    lambda_function_arguments_ast->children.push_back(children[expression_child_index]->toAST(options));

    auto lambda_function_ast = make_intrusive<ASTFunction>();
    lambda_function_ast->name = "lambda";
    lambda_function_ast->children.push_back(std::move(lambda_function_arguments_ast));
    lambda_function_ast->arguments = lambda_function_ast->children.back();

    lambda_function_ast->setIsLambdaFunction(true);
    lambda_function_ast->setIsOperator(is_operator);

    return lambda_function_ast;
}

}
