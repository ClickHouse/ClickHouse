#include <Functions/JSONPath/ASTs/ASTJSONPath.h>
#include <Functions/JSONPath/ASTs/ASTJSONPathMemberAccess.h>
#include <Functions/JSONPath/ASTs/ASTJSONPathRoot.h>
#include <Functions/JSONPath/Parsers/ParserJSONPath.h>
#include <Functions/JSONPath/Parsers/ParserJSONPathQuery.h>

namespace DB
{
/**
 * Entry parser for JSONPath
 */
bool ParserJSONPath::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    auto ast_jsonpath = make_intrusive<ASTJSONPath>();
    ParserJSONPathQuery parser_jsonpath_query;

    /// Push back dot AST and brackets AST to query->children
    ASTPtr query;

    bool res = parser_jsonpath_query.parse(pos, query, expected);

    if (res)
    {
        /// Set ASTJSONPathQuery of ASTJSONPath
        ast_jsonpath->set(ast_jsonpath->jsonpath_query, query);
    }

    node = ast_jsonpath;
    return res;
}

std::optional<Strings> tryParseJSONPathMemberNames(std::string_view path, UInt64 max_parser_depth, UInt64 max_parser_backtracks, bool * parsed)
{
    Tokens tokens(path.data(), path.data() + path.size());
    IParser::Pos token_iterator(tokens, static_cast<uint32_t>(max_parser_depth), static_cast<uint32_t>(max_parser_backtracks));
    Expected expected;
    ASTPtr ast;
    ParserJSONPath parser;
    const bool parse_result = parser.parse(token_iterator, ast, expected);
    if (parsed)
        *parsed = parse_result;
    if (!parse_result)
        return std::nullopt;

    const auto & elements = ast->as<ASTJSONPath &>().jsonpath_query->children;
    if (elements.empty() || !elements.front()->as<ASTJSONPathRoot>())
        return std::nullopt;

    Strings member_names;
    member_names.reserve(elements.size() - 1);
    for (size_t i = 1; i < elements.size(); ++i)
    {
        const auto * member_access = elements[i]->as<ASTJSONPathMemberAccess>();
        if (!member_access)
            return std::nullopt;
        member_names.push_back(member_access->member_name);
    }
    return member_names;
}

}
