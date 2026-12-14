#include <Interpreters/replaceLegacyToTime.h>

#include <Functions/FunctionFactory.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTWithAlias.h>

#include <Poco/String.h>

namespace DB
{

namespace
{

bool isHigherOrderFunction(const String & name, const ContextPtr & context)
{
    auto resolver = FunctionFactory::instance().tryGet(name, context);
    return resolver && resolver->isHigherOrderFunction();
}

bool replace(IAST & ast, const ContextPtr & context, bool rename_function_references)
{
    bool changed = false;

    if (auto * function = ast.as<ASTFunction>())
    {
        /// The case-insensitive match mirrors the legacy remapping in `FunctionFactory::tryGetImpl`.
        if (Poco::toLower(function->name) == "totime")
        {
            function->name = "toTimeWithFixedDate";
            changed = true;
        }

        /// The analyzer also calls a function given by its exact name as an operand of `f | g`, or as the first
        /// argument of a higher-order function when no column or alias has that name.
        if (rename_function_references && function->arguments)
        {
            const auto & arguments = function->arguments->children;
            bool is_composition = function->isOperator() && function->name == "__compose";
            for (size_t i = 0; i < arguments.size(); ++i)
            {
                auto * identifier = arguments[i]->as<ASTIdentifier>();
                if (!identifier || identifier->name() != "toTime")
                    continue;

                if (is_composition || (i == 0 && arguments.size() >= 2 && isHigherOrderFunction(function->name, context)))
                {
                    identifier->setShortName("toTimeWithFixedDate");
                    changed = true;
                }
            }
        }
    }

    const IAST * select_expression_list = nullptr;
    if (const auto * select = ast.as<ASTSelectQuery>())
        select_expression_list = select->select().get();

    for (const auto & child : ast.children)
    {
        if (child.get() != select_expression_list)
        {
            changed |= replace(*child, context, rename_function_references);
            continue;
        }

        for (const auto & expression : child->children)
        {
            const auto * with_alias = dynamic_cast<const ASTWithAlias *>(expression.get());

            String original_name;
            if (with_alias && with_alias->alias.empty())
                original_name = expression->getColumnName();

            /// The analyzer names a column after the lambda it builds for a function reference, which an alias
            /// written from the AST cannot reproduce.
            if (replace(*expression, context, rename_function_references && original_name.empty()))
            {
                changed = true;
                if (!original_name.empty())
                    expression->setAlias(original_name);
            }
        }
    }

    return changed;
}

}

bool replaceLegacyToTime(IAST & ast, const ContextPtr & context)
{
    return replace(ast, context, true);
}

}
