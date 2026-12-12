#include <Interpreters/hashDoubleQuotedNames.h>

#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInterpolateElement.h>
#include <Parsers/ASTWindowDefinition.h>
#include <Parsers/ASTWithAlias.h>
#include <Parsers/ASTWithElement.h>
#include <Parsers/IAST.h>

#include <limits>


namespace DB
{

namespace
{

bool isDoubleQuoted(IdentifierPartQuote quote)
{
    return quote == IdentifierPartQuote::DoubleQuoted;
}

void updateHash(const IAST & ast, SipHash & hash, size_t & node_index, bool & mixed)
{
    ++node_index;

    /// `what` tells the quoted names of one node apart: identifier part indexes are small, the rest use tags from the top.
    auto mix = [&](size_t what)
    {
        hash.update(node_index);
        hash.update(what);
        mixed = true;
    };
    constexpr size_t alias_tag = std::numeric_limits<size_t>::max();
    constexpr size_t name_tag = alias_tag - 1;
    constexpr size_t function_name_tag = alias_tag - 2;

    /// Also `ASTTableIdentifier`, which `as<ASTIdentifier>` does not match.
    if (const auto * identifier = dynamic_cast<const ASTIdentifier *>(&ast))
    {
        for (size_t i = 0; i < identifier->name_parts.size(); ++i)
            if (isDoubleQuoted(identifier->name_parts[i].quote))
                mix(i);
    }

    if (const auto * with_alias = dynamic_cast<const ASTWithAlias *>(&ast); with_alias && isDoubleQuoted(with_alias->getAliasQuote()))
        mix(alias_tag);

    if (const auto * function = ast.as<ASTFunction>(); function && isDoubleQuoted(function->getNameQuote()))
        mix(function_name_tag);

    if (const auto * function = ast.as<ASTFunction>(); function && isDoubleQuoted(function->getWindowNameQuote()))
        mix(name_tag);
    else if (const auto * with_element = ast.as<ASTWithElement>(); with_element && isDoubleQuoted(with_element->name_quote))
        mix(name_tag);
    else if (const auto * interpolate = ast.as<ASTInterpolateElement>(); interpolate && isDoubleQuoted(interpolate->column_quote))
        mix(name_tag);
    else if (const auto * replacement = ast.as<ASTColumnsReplaceTransformer::Replacement>(); replacement && isDoubleQuoted(replacement->name_quote))
        mix(name_tag);
    else if (const auto * window_definition = ast.as<ASTWindowDefinition>(); window_definition && isDoubleQuoted(window_definition->parent_window_name_quote))
        mix(name_tag);
    else if (const auto * window_list_element = ast.as<ASTWindowListElement>(); window_list_element && isDoubleQuoted(window_list_element->name_quote))
        mix(name_tag);

    for (const auto & child : ast.children)
        updateHash(*child, hash, node_index, mixed);

    /// Semantic subtrees that are not children.
    if (const auto * with_element = ast.as<ASTWithElement>(); with_element && with_element->aliases)
        updateHash(*with_element->aliases, hash, node_index, mixed);

    if (const auto * apply = ast.as<ASTColumnsApplyTransformer>())
    {
        if (apply->parameters)
            updateHash(*apply->parameters, hash, node_index, mixed);
        if (apply->lambda)
            updateHash(*apply->lambda, hash, node_index, mixed);
    }
}

}

bool updateHashWithDoubleQuotedNames(const IAST & ast, SipHash & hash)
{
    size_t node_index = 0;
    bool mixed = false;
    updateHash(ast, hash, node_index, mixed);
    return mixed;
}

}
