#include <Interpreters/replaceLegacyToTime.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTWithAlias.h>

#include <Poco/String.h>

namespace DB
{

/// The query is rewritten in place: the caller owns the whole tree of `ast`, so the nodes below it are modified as well.
bool replaceLegacyToTime(IAST & ast)
{
    bool changed = false;

    /// The case-insensitive match mirrors the legacy remapping in `FunctionFactory::tryGetImpl`.
    if (auto * function = ast.as<ASTFunction>(); function && Poco::toLower(function->name) == "totime")
    {
        function->name = "toTimeWithFixedDate";
        changed = true;
    }

    const IAST * select_expression_list = nullptr;
    if (const auto * select = ast.as<ASTSelectQuery>())
        select_expression_list = select->select().get();

    for (const auto & child : ast.children)
    {
        if (child.get() != select_expression_list)
        {
            changed |= replaceLegacyToTime(child->assumeMutableRef());
            continue;
        }

        for (const auto & expression : child->children)
        {
            const auto * with_alias = dynamic_cast<const ASTWithAlias *>(expression.get());

            String original_name;
            if (with_alias && with_alias->alias.empty())
                original_name = expression->getColumnName();

            auto & mutable_expression = expression->assumeMutableRef();
            if (replaceLegacyToTime(mutable_expression))
            {
                changed = true;
                if (!original_name.empty())
                    mutable_expression.setAlias(original_name);
            }
        }
    }

    return changed;
}

}
