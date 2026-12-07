#include <Storages/extractKeyExpressionList.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTColumnsMatcher.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTQualifiedAsterisk.h>
#include <Parsers/ASTSubquery.h>
#include <Interpreters/misc.h>
#include <Common/checkStackSize.h>
#include <Common/Exception.h>

namespace DB
{
    namespace ErrorCodes
    {
        extern const int BAD_ARGUMENTS;
    }

    namespace
    {
        /// Returns the reason why `ast` cannot be a part of a key expression, or nullptr.
        const char * findSubqueryInExpression(
            const IAST & ast, const std::function<bool(const ASTIdentifier &)> & is_allowed_in_rhs_identifier)
        {
            checkStackSize();

            if (ast.as<ASTSubquery>())
                return "Key expressions cannot contain subqueries";

            /// An `IN` operator whose right-hand side is a table reference (e.g. `x IN table`) builds a
            /// FutureSet that nobody fills outside of a SELECT pipeline, so evaluating the key during INSERT
            /// aborts with a "Not-ready Set" LOGICAL_ERROR. The subquery form above is already rejected;
            /// the table-identifier form has the same defect and no practical use case, so forbid it too.
            if (const auto * func = ast.as<ASTFunction>(); func && functionIsInOrGlobalInOperator(func->name))
            {
                const auto * args = func->arguments ? func->arguments->as<ASTExpressionList>() : nullptr;
                if (args && args->children.size() == 2)
                {
                    const auto & rhs = args->children[1];
                    const auto * rhs_identifier = rhs->as<ASTIdentifier>();
                    if (rhs->as<ASTTableIdentifier>()
                        || (rhs_identifier && !(is_allowed_in_rhs_identifier && is_allowed_in_rhs_identifier(*rhs_identifier))))
                        return "Key expressions cannot contain a table in the 'IN' operator";
                }
            }

            for (const auto & child : ast.children)
                if (const char * reason = findSubqueryInExpression(*child, is_allowed_in_rhs_identifier))
                    return reason;

            return nullptr;
        }
    }

    void checkExpressionDoesntContainSubqueries(
        const IAST & ast, const std::function<bool(const ASTIdentifier &)> & is_allowed_in_rhs_identifier)
    {
        if (const char * reason = findSubqueryInExpression(ast, is_allowed_in_rhs_identifier))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}", reason);
    }

    bool expressionContainsSubqueries(const IAST & ast)
    {
        return findSubqueryInExpression(ast, {}) != nullptr;
    }

    /// The Analyzer expands wildcards and column matchers into the columns of the table,
    /// so a stored metadata expression containing them is schema-dependent: rebuilding it
    /// after a column-layout change (e.g. `ALTER TABLE ... ADD COLUMN`) would silently
    /// resolve to a different column set. A count-based guard cannot catch a matcher that
    /// resolves to exactly one column (e.g. `COLUMNS('^a$')` with a single match), so
    /// reject them syntactically up front.
    void checkExpressionDoesntContainMatchers(const IAST & ast)
    {
        checkStackSize();

        if (ast.as<ASTAsterisk>() || ast.as<ASTQualifiedAsterisk>()
            || ast.as<ASTColumnsRegexpMatcher>() || ast.as<ASTColumnsListMatcher>()
            || ast.as<ASTQualifiedColumnsRegexpMatcher>() || ast.as<ASTQualifiedColumnsListMatcher>())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Key expressions cannot contain wildcards or column matchers");

        for (const auto & child : ast.children)
            checkExpressionDoesntContainMatchers(*child);
    }
    }

    ASTPtr extractKeyExpressionList(const ASTPtr & node)
    {
        if (!node)
            return make_intrusive<ASTExpressionList>();

        const auto * expr_func = node->as<ASTFunction>();

        if (expr_func && expr_func->name == "tuple")
        {
            if (expr_func->arguments)
                /// Primary key is specified in tuple, extract its arguments.
                return expr_func->arguments->clone();
            return make_intrusive<ASTExpressionList>();
        }

        /// Primary key consists of one column.
        auto res = make_intrusive<ASTExpressionList>();
        res->children.push_back(node->clone());
        return res;
    }
}
