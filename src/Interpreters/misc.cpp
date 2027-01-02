#include <Interpreters/misc.h>

#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>

#include <unordered_map>
#include <unordered_set>

namespace DB
{

bool mayResolveToLambda(const IAST & ast, std::string_view name)
{
    std::unordered_set<String> lambda_names;
    std::unordered_multimap<String, String> alias_to_identifier;
    auto collect = [&](this auto && self, const IAST & node) -> void
    {
        if (const auto * identifier = node.as<ASTIdentifier>(); identifier && !identifier->compound() && !identifier->alias.empty())
        {
            alias_to_identifier.emplace(identifier->alias, identifier->name());
        }
        else if (const auto * function = node.as<ASTFunction>(); function && isASTLambdaFunction(*function))
        {
            if (!function->alias.empty())
                lambda_names.insert(function->alias);
            for (const auto & parameter : function->arguments->children[0]->as<ASTFunction &>().arguments->children)
                if (auto parameter_name = tryGetIdentifierName(parameter))
                    lambda_names.insert(std::move(*parameter_name));
        }
        for (const auto & child : node.children)
            self(*child);
    };
    collect(ast);

    std::vector<String> names{String(name)};
    std::unordered_set<String> visited{String(name)};
    while (!names.empty())
    {
        String current = std::move(names.back());
        names.pop_back();
        if (lambda_names.contains(current))
            return true;
        auto [begin, end] = alias_to_identifier.equal_range(current);
        for (auto it = begin; it != end; ++it)
            if (visited.insert(it->second).second)
                names.push_back(it->second);
    }
    return false;
}

bool isAliasUsed(const IAST & ast, const String & name)
{
    if (ast.tryGetAlias() == name)
        return true;
    if (const auto * identifier = ast.as<ASTIdentifier>(); identifier && (identifier->name() == name || identifier->name_parts.front() == name))
        return true;

    const auto * function = ast.as<ASTFunction>();
    const auto dictionary_name_position = function ? getDictionaryNameArgumentPosition(function->name) : std::nullopt;
    for (const auto & child : ast.children)
    {
        if (dictionary_name_position && child == function->arguments)
        {
            for (size_t i = 0; i < child->children.size(); ++i)
            {
                const auto & argument = *child->children[i];
                const bool is_dictionary_name = i == *dictionary_name_position && argument.as<ASTLiteral>();
                if (!is_dictionary_name && isAliasUsed(argument, name))
                    return true;
            }
        }
        else if (isAliasUsed(*child, name))
            return true;
    }
    return false;
}

}
