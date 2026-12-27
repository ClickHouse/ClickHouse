#include <Interpreters/FunctionNameNormalizer.h>

#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTTTLElement.h>

#include <Functions/FunctionFactory.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <WindowFunctions/WindowFunctionFactory.h>

namespace DB
{

namespace
{

/// True when `canonical_name` re-parses the shape of `node`.
///
/// Some names are routed to a dedicated grammar layer (see `getFunctionLayer` in
/// `ExpressionListParsers.cpp`) while their aliases take the generic function layer, which
/// accepts shapes the dedicated layer rejects. Renaming such an alias turns a parseable AST
/// into one that does not re-parse; the AST is persisted verbatim (view metadata, SQL UDF
/// bodies), so every later read of it throws `SYNTAX_ERROR`. Keep the alias in that case.
///
/// This is an allowlist of provably re-parseable shapes: an unknown or future shape keeps the
/// alias, which always re-parses because it takes the generic layer.
bool canonicalNameCanReparseShape(const String & canonical_name, const ASTFunction & node)
{
    /// `SubstringLayer` accepts `substring(expr, start[, length, ...])` and
    /// `substring(expr FROM start [FOR length])`, but not fewer than two arguments, nor
    /// parameters, nor a window clause, nor a NULLS modifier. The aliases `substr`, `mid` and
    /// `byteSlice` accept all of those.
    if (canonical_name == "substring")
        return node.arguments && node.arguments->children.size() >= 2
            && !node.parameters
            && !node.isWindowFunction() && node.window_name.empty() && !node.window_definition
            && node.getNullsAction() == NullsAction::EMPTY;

    /// Any other alias shares its grammar layer with its canonical name, so renaming cannot
    /// change what re-parses. Add a case here if an alias is registered for another name with
    /// a dedicated layer (`overlay`, `position`, `cast`, `date_part`, ...).
    return true;
}

/// The tree is rewritten in place, without copy-on-write: its owner holds pointers to its nodes
/// (see `IAST::assumeMutableRef`).
void visitChild(const IAST * child)
{
    if (child)
        FunctionNameNormalizer::visit(&child->assumeMutableRef());
}

}

void FunctionNameNormalizer::visit(IAST * ast)
{
    if (!ast)
        return;

    // Normalize only selected children. Avoid normalizing engine clause because some engine might
    // have the same name as function, e.g. Log.
    if (auto * node_storage = ast->as<ASTStorage>())
    {
        visitChild(node_storage->partition_by);
        visitChild(node_storage->primary_key);
        visitChild(node_storage->order_by);
        visitChild(node_storage->sample_by);
        visitChild(node_storage->ttl_table);
        return;
    }

    // Normalize only selected children. Avoid normalizing type clause because some type might
    // have the same name as function, e.g. Date.
    if (auto * node_decl = ast->as<ASTColumnDeclaration>())
    {
        visitChild(node_decl->getDefaultExpression().get());
        visitChild(node_decl->getTTL().get());
        return;
    }

    if (auto * node_func = ast->as<ASTFunction>())
    {
        const String & canonical_name
            = getWindowFunctionCanonicalNameIfAny(getAggregateFunctionCanonicalNameIfAny(getFunctionCanonicalNameIfAny(node_func->name)));
        if (canonicalNameCanReparseShape(canonical_name, *node_func))
            node_func->name = canonical_name;
    }

    /// The codec of `TTL ... RECOMPRESS` is not an expression, and a codec might have the same name as a function.
    const auto * ttl_elem = ast->as<ASTTTLElement>();
    for (auto & child : ast->children)
    {
        if (ttl_elem && child == ttl_elem->recompression_codec)
            continue;
        visitChild(child.get());
    }
}

}
