#include <Interpreters/applyColumnsTransformer.h>

#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTWithAlias.h>
#include <Common/Exception.h>
#include <Common/re2.h>

#include <map>
#include <set>
#include <stack>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NO_SUCH_COLUMN_IN_TABLE;
    extern const int CANNOT_COMPILE_REGEXP;
    extern const int BAD_ARGUMENTS;
}

std::shared_ptr<re2::RE2> getColumnsExceptMatcher(const ASTColumnsExceptTransformer & transformer)
{
    if (!transformer.getPattern())
        return {};

    auto regexp = std::make_shared<re2::RE2>(*transformer.getPattern(), re2::RE2::Quiet);
    if (!regexp->ok())
        throw Exception(ErrorCodes::CANNOT_COMPILE_REGEXP,
            "COLUMNS pattern {} cannot be compiled: {}", *transformer.getPattern(), regexp->error());
    return regexp;
}

namespace
{

/// Column transformers (APPLY with a name prefix, REPLACE) assign an alias to the
/// resulting node. Only ASTWithAlias nodes (identifiers, functions, literals, subqueries)
/// support aliases. When a transformer expression expands to an asterisk / qualified
/// asterisk / COLUMNS matcher (e.g. `* APPLY (x -> t.*, 'p_')`), the target does not
/// support aliases and the default IAST::setAlias would throw a LOGICAL_ERROR (server
/// abort in debug/sanitizer builds). Reject such queries with a clear user error instead.
void setTransformerAlias(ASTPtr & node, const String & alias)
{
    if (!dynamic_cast<const ASTWithAlias *>(node.get()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot set alias '{}' on '{}': the column transformer expression expands to an asterisk or "
            "COLUMNS matcher, which does not support aliases", alias, node->formatForErrorMessage());
    IAST::mutateInPlace(node).setAlias(alias);
}

void applyColumnsApplyTransformer(const ASTColumnsApplyTransformer & transformer, ASTs & nodes)
{
    const String lambda_argument_name = transformer.getLambdaArgumentName();

    for (auto & column : nodes)
    {
        String name;
        auto alias = column->tryGetAlias();
        if (!alias.empty())
            name = alias;
        else
        {
            if (const auto * id = column->as<ASTIdentifier>())
                name = id->shortName();
            else
                name = column->getColumnName();
        }
        if (transformer.lambda)
        {
            auto body = transformer.lambda->as<const ASTFunction &>().arguments->children.at(1)->clone();
            std::stack<IAST *> stack;
            stack.push(body.get());
            while (!stack.empty())
            {
                IAST * ast = stack.top();
                stack.pop();
                for (size_t i = 0; i < ast->children.size(); ++i)
                {
                    if (auto arg_name = tryGetIdentifierName(ast->children[i]); arg_name && arg_name == lambda_argument_name)
                    {
                        ast->children[i] = column->clone();
                        continue;
                    }
                    stack.push(&ast->mutableChild(i));
                }
            }
            column = std::move(body);
        }
        else
        {
            auto function = makeASTFunction(transformer.func_name, column);
            function->parameters = transformer.parameters;
            column = std::move(function);
        }
        if (!transformer.column_name_prefix.empty())
            setTransformerAlias(column, transformer.column_name_prefix + name);
    }
}


void applyColumnsExceptTransformer(const ASTColumnsExceptTransformer & transformer, ASTs & nodes)
{
    std::set<String> expected_columns;
    if (!transformer.getPattern())
    {
        for (const auto & child : transformer.children)
        {
            if (const auto * identifier = child->as<ASTIdentifier>())
                expected_columns.insert(identifier->name());
            else
                expected_columns.insert(child->getAliasOrColumnName());
        }

        for (auto it = nodes.begin(); it != nodes.end();)
        {
            if (const auto * id = (*it)->as<ASTIdentifier>())
            {
                auto expected_column = expected_columns.find(id->shortName());
                if (expected_column != expected_columns.end())
                {
                    expected_columns.erase(expected_column);
                    it = nodes.erase(it);
                    continue;
                }
            }
            ++it;
        }
    }
    else
    {
        auto regexp = getColumnsExceptMatcher(transformer);

        for (auto it = nodes.begin(); it != nodes.end();)
        {
            if (const auto * id = (*it)->as<ASTIdentifier>())
            {
                if (RE2::PartialMatch(id->shortName(), *regexp))
                {
                    it = nodes.erase(it);
                    continue;
                }
            }
            ++it;
        }
    }

    if (transformer.is_strict && !expected_columns.empty())
    {
        String expected_columns_str;
        std::for_each(expected_columns.begin(), expected_columns.end(),
            [&](const String & x) { expected_columns_str += (" " + x) ; });

        throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "Columns transformer EXCEPT expects following column(s) :{}",
            expected_columns_str);
    }
}


void replaceChildren(IAST & node, const ASTPtr & replacement, const String & name)
{
    for (size_t i = 0; i < node.children.size(); ++i)
    {
        if (const auto * id = node.children[i]->as<ASTIdentifier>())
        {
            if (id->shortName() == name)
                node.children[i] = replacement->clone();
        }
        else
            replaceChildren(node.mutableChild(i), replacement, name);
    }
}


void applyColumnsReplaceTransformer(const ASTColumnsReplaceTransformer & transformer, ASTs & nodes)
{
    std::map<String, ASTPtr> replace_map;
    for (const auto & replace_child : transformer.children)
    {
        const auto & replacement = replace_child->as<ASTColumnsReplaceTransformer::Replacement &>();
        if (replace_map.contains(replacement.name))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Expressions in columns transformer REPLACE should not contain the same replacement more than once");
        replace_map.emplace(replacement.name, replacement.children[0]);
    }

    for (auto & column : nodes)
    {
        if (const auto * id = column->as<ASTIdentifier>())
        {
            auto replace_it = replace_map.find(id->shortName());
            if (replace_it != replace_map.end())
            {
                column = replace_it->second;
                setTransformerAlias(column, replace_it->first);
                replace_map.erase(replace_it);
            }
        }
        else if (const auto * ast_with_alias = dynamic_cast<const ASTWithAlias *>(column.get()))
        {
            auto replace_it = replace_map.find(ast_with_alias->alias);
            if (replace_it != replace_map.end())
            {
                auto new_ast = replace_it->second->clone();
                dynamic_cast<ASTWithAlias &>(IAST::mutateInPlace(column)).alias = ""; // remove the old alias as it's useless after replace transformation
                replaceChildren(*new_ast, column, replace_it->first);
                column = std::move(new_ast);
                setTransformerAlias(column, replace_it->first);
                replace_map.erase(replace_it);
            }
        }
    }

    if (transformer.is_strict && !replace_map.empty())
    {
        String expected_columns;
        for (auto & elem: replace_map)
        {
            if (!expected_columns.empty())
                expected_columns += ", ";
            expected_columns += elem.first;
        }
        throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "Columns transformer REPLACE expects following column(s) : {}",
            expected_columns);
    }

}


}

void applyColumnsTransformer(const ASTPtr & transformer, ASTs & nodes)
{
    if (const auto * apply = transformer->as<ASTColumnsApplyTransformer>())
        applyColumnsApplyTransformer(*apply, nodes);
    else if (const auto * except = transformer->as<ASTColumnsExceptTransformer>())
        applyColumnsExceptTransformer(*except, nodes);
    else if (const auto * replace = transformer->as<ASTColumnsReplaceTransformer>())
        applyColumnsReplaceTransformer(*replace, nodes);
}

}
