#pragma once

#include <functional>

#include <Common/FieldVisitorToString.h>
#include <Parsers/SecretArguments.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/IdentifierNode.h>


namespace DB
{

template <typename FunctionNodeType>
inline String getFunctionNameImpl(const FunctionNodeType *);

template <>
inline String getFunctionNameImpl<FunctionNode>(const FunctionNode * function)
{
    return function->getFunctionName();
}

template <>
inline String getFunctionNameImpl<TableFunctionNode>(const TableFunctionNode * function)
{
    return function->getTableFunctionName();
}

template <typename FunctionNodeType>
class FunctionTreeNodeImpl : public AbstractFunction
{
public:
    class ArgumentTreeNode : public Argument
    {
    public:
        explicit ArgumentTreeNode(const IQueryTreeNode * argument_) : argument(argument_) {}
        [[nodiscard]] std::unique_ptr<AbstractFunction> getFunction() const override
        {
            if (const auto * f = argument->as<FunctionNode>())
                return std::make_unique<FunctionTreeNodeImpl<FunctionNode>>(*f);
            return nullptr;
        }
        [[nodiscard]] bool isIdentifier() const override { return argument->as<IdentifierNode>(); }
        bool tryGetString(String * res, bool allow_identifier) const override
        {
            if (const auto * literal = argument->as<ConstantNode>())
            {
                if (literal->getValue().getType() != Field::Types::String)
                    return false;
                if (res)
                    *res = literal->getValue().safeGet<String>();
                return true;
            }

            if (allow_identifier)
            {
                if (const auto * id = argument->as<IdentifierNode>())
                {
                    if (res)
                        *res = id->getIdentifier().getFullName();
                    return true;
                }
            }

            return false;
        }
        bool tryGetLiteralText(String * res) const override
        {
            const auto * literal = argument->as<ConstantNode>();
            if (!literal)
                return false;
            if (res)
                *res = applyVisitor(FieldVisitorToString(), literal->getValue());
            return true;
        }
    private:
        const IQueryTreeNode * argument = nullptr;
    };

    class ArgumentsTreeNode : public Arguments
    {
    public:
        explicit ArgumentsTreeNode(const QueryTreeNodes * arguments_) : arguments(arguments_) {}
        [[nodiscard]] size_t size() const override { return arguments ? arguments->size() : 0; }
        [[nodiscard]] std::unique_ptr<Argument> at(size_t n) const override { return std::make_unique<ArgumentTreeNode>(arguments->at(n).get()); }
    private:
        const QueryTreeNodes * arguments = nullptr;
    };

    explicit FunctionTreeNodeImpl(const FunctionNodeType & function_) : FunctionTreeNodeImpl(function_, getFunctionNameImpl(&function_)) {}
    FunctionTreeNodeImpl(const FunctionNodeType & function_, String function_name_)
        : function(&function_), function_name(std::move(function_name_))
    {
        if (const auto & nodes = function->getArguments().getNodes(); !nodes.empty())
            arguments = std::make_unique<ArgumentsTreeNode>(&nodes);
    }
    [[nodiscard]] String name() const override { return function_name; }
private:
    const FunctionNodeType * function = nullptr;
    String function_name;
};

/// Finds the secret arguments of a function or a table function of the query tree.
SecretArgumentsResult findSecretArguments(const FunctionNode & function);
/// The same for a call that is not resolved yet and whose function is registered as `function_name`.
SecretArgumentsResult findSecretArguments(const FunctionNode & function, const String & function_name);
SecretArgumentsResult findSecretArguments(const TableFunctionNode & function);

/// Visits the secret value slots selected by a finder result in a resolved argument list, for the
/// query-tree surfaces (`EXPLAIN QUERY TREE`, projection names): the span members, the individually
/// masked arguments (whole, unless masked as a named `key = value`) and the arguments
/// with a partial replacement (for a `key = value` argument, its value; a tree dump cannot represent
/// partial masking, so the whole value is masked: fail closed), and the values of the nested secret
/// maps (`headers(..)` / `extra_credentials(..)`; a malformed child is visited whole). The callback
/// receives the top-level argument index and a mutable reference to each secret value node, so it can
/// mask a constant in place or replace a non-constant node entirely (the parsers accept identifiers
/// and expressions as values, which have no display mask of their own).
void forEachSecretArgumentNode(
    QueryTreeNodes & arguments,
    const SecretArgumentsResult & secret_arguments,
    const std::function<void(size_t, QueryTreeNodePtr &)> & on_secret);

}
