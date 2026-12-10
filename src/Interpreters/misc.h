#pragma once

#include <Common/StringUtils.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier_fwd.h>

#include <optional>
#include <string_view>

namespace DB
{

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

inline bool functionIsInOperator(const std::string & name)
{
    return name == "in" || name == "notIn" || name == "nullIn" || name == "notNullIn";
}

inline bool functionIsGlobalInOperator(const std::string & name)
{
    return name == "globalIn" || name == "globalNotIn" || name == "globalNullIn" || name == "globalNotNullIn";
}

inline bool functionIsInOrGlobalInOperator(const std::string & name)
{
    return functionIsInOperator(name) || functionIsGlobalInOperator(name);
}

inline bool functionIsLikeOperator(const std::string & name)
{
    return name == "like" || name == "ilike" || name == "notLike" || name == "notILike";
}

inline bool functionIsJoinGet(const std::string & name)
{
    return startsWith(name, "joinGet");
}

inline bool functionIsDictGet(const std::string & name)
{
    return startsWith(name, "dictGet") || (name == "dictHas") || (name == "dictIsIn") || startsWith(name, "naiveBayesClassifier");
}

inline std::optional<size_t> getDictionaryNameArgumentPosition(const std::string & name)
{
    if (functionIsDictGet(name))
        return 0;
    if (name == "assignCentroid")
        return 1;
    return {};
}

/// Whether a call of `name` in `ast` may resolve to a lambda: `name` is the alias of a lambda, e.g. in `WITH`, or a lambda parameter.
inline bool mayResolveToLambda(const IAST & ast, std::string_view name)
{
    if (const auto * function = ast.as<ASTFunction>(); function && isASTLambdaFunction(*function))
    {
        if (function->tryGetAlias() == name)
            return true;
        for (const auto & parameter : function->arguments->children[0]->as<ASTFunction &>().arguments->children)
            if (tryGetIdentifierName(parameter) == name)
                return true;
    }
    for (const auto & child : ast.children)
        if (mayResolveToLambda(*child, name))
            return true;
    return false;
}

inline bool checkFunctionIsInOrGlobalInOperator(const ASTFunction & func)
{
    if (functionIsInOrGlobalInOperator(func.name))
    {
        size_t num_arguments = func.arguments->children.size();
        if (num_arguments != 2)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Wrong number of arguments passed to function in. Expected: 2, passed: {}",
                num_arguments);

        return true;
    }

    return false;
}

}
