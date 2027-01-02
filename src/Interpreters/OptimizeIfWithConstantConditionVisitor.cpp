#include <Common/typeid_cast.h>
#include <Common/checkStackSize.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTHelpers.h>
#include <Parsers/ASTExpressionList.h>
#include <Interpreters/OptimizeIfWithConstantConditionVisitor.h>
#include <Functions/FunctionFactory.h>
#include <IO/WriteHelpers.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

static bool tryExtractConstValueFromCondition(const ASTPtr & condition, Int64 & value)
{
    /// numeric constant in condition
    if (const auto * literal = condition->as<ASTLiteral>())
    {
        if (literal->value.getType() == Field::Types::Int64 ||
            literal->value.getType() == Field::Types::UInt64)
        {
            value = literal->value.safeGet<Int64>();
            return true;
        }
        if (literal->value.getType() == Field::Types::Null)
        {
            value = 0;
            return true;
        }
    }

    /// cast of numeric constant in condition to UInt8
    /// Note: this solution is ad-hoc and only implemented for metrica use case (one of the best customers).
    /// We should allow any constant condition (or maybe remove this optimization completely) later.
    if (const auto * function = condition->as<ASTFunction>())
    {
        if (isFunctionCast(function))
        {
            if (const auto * expr_list = function->arguments->as<ASTExpressionList>())
            {
                if (expr_list->children.size() != 2)
                    throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function CAST must have exactly two arguments");

                const ASTPtr & type_ast = expr_list->children.at(1);
                if (const auto * type_literal = type_ast->as<ASTLiteral>())
                {
                    if (type_literal->value.getType() == Field::Types::String)
                    {
                        const auto & type_str = type_literal->value.safeGet<std::string>();
                        if (type_str == "UInt8" || type_str == "Nullable(UInt8)")
                        {
                            if (!tryExtractConstValueFromCondition(expr_list->children.at(0), value))
                                return false;

                            value = static_cast<UInt8>(value);
                            return true;
                        }
                    }
                }
            }
        }
        else if (const auto & name = FunctionFactory::instance().getCanonicalNameIfAny(function->name);
                 name == "toUInt8" || name == "toInt8" || name == "identity" || name == "__scalarSubqueryResult")
        {
            if (const auto * expr_list = function->arguments->as<ASTExpressionList>())
            {
                if (expr_list->children.size() != 1)
                    throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} must have exactly two arguments", function->name);

                if (!tryExtractConstValueFromCondition(expr_list->children.at(0), value))
                    return false;

                if (name == "toUInt8" || name == "toInt8")
                    value = static_cast<UInt8>(value);
                return true;
            }
        }
    }

    return false;
}

/// Whether `ast` defines an alias that is referenced by one of `referenced_names`.
static bool definesReferencedAlias(const IAST & ast, const std::unordered_set<String> & referenced_names)
{
    if (const auto & alias = ast.tryGetAlias(); !alias.empty() && referenced_names.contains(alias))
        return true;
    for (const auto & child : ast.children)
        if (definesReferencedAlias(*child, referenced_names))
            return true;
    return false;
}

void OptimizeIfWithConstantConditionVisitorData::visit(ASTFunction & function_node, ASTPtr & ast)
{
    checkStackSize();

    /// The names of functions may be not normalized yet: `IF` is `if` too.
    if (FunctionFactory::instance().getCanonicalNameIfAny(function_node.name) != "if")
        return;

    if (!function_node.arguments)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Wrong number of arguments for function 'if' (0 instead of 3)");

    if (function_node.arguments->children.size() != 3)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Wrong number of arguments for function 'if' ({} instead of 3)",
                function_node.arguments->children.size());

    const auto * args = function_node.arguments->as<ASTExpressionList>();

    ASTPtr condition_expr = args->children[0];
    ASTPtr then_expr = args->children[1];
    ASTPtr else_expr = args->children[2];

    Int64 condition = 0;
    if (tryExtractConstValueFromCondition(condition_expr, condition))
    {
        ASTPtr replace_ast = condition ? then_expr : else_expr;
        String if_alias = ast->tryGetAlias();

        if (referenced_names)
        {
            /// The definitions of aliases in the condition and in the branch that is not taken disappear.
            if (definesReferencedAlias(*condition_expr, *referenced_names)
                || definesReferencedAlias(condition ? *else_expr : *then_expr, *referenced_names))
                return;

            /// The alias of the taken branch is replaced by the alias of `if`.
            String replace_alias = replace_ast->tryGetAlias();
            if (!if_alias.empty() && !replace_alias.empty() && replace_alias != if_alias && referenced_names->contains(replace_alias))
                return;
        }

        bool replacement_supports_alias = dynamic_cast<ASTWithAlias *>(replace_ast.get());
        /// We cannot set the resulting alias if the replace ast does not support it (e.g. ASTAsterisk), so it's better to do nothing
        if (!if_alias.empty() && !replacement_supports_alias)
            return;

        ASTPtr child_copy = ast;
        String replace_alias = replace_ast->tryGetAlias();

        if (replace_alias.empty())
        {
            if (!if_alias.empty())
                replace_ast->setAlias(if_alias);
            ast = replace_ast;
        }
        else
        {
            /// Only copy of one node is required here.
            /// But IAST has only method for deep copy of subtree.
            /// This can be a reason of performance degradation in case of deep queries.
            ASTPtr replace_ast_deep_copy = replace_ast->clone();
            if (!if_alias.empty())
                replace_ast_deep_copy->setAlias(if_alias);
            ast = replace_ast_deep_copy;
        }

        if (!if_alias.empty())
        {
            ast->setAlias(if_alias);
            auto alias_it = aliases.find(if_alias);
            if (alias_it != aliases.end() && alias_it->second.get() == child_copy.get())
                alias_it->second = ast;
        }
    }
}

}
