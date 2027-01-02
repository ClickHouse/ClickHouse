#pragma once

#include <Core/NamesAndTypes.h>
#include <Parsers/IAST_fwd.h>

namespace DB
{

/// `TreeRewriter` collected the aliases of the whole expression, also the ones defined in the bodies of lambdas, and
/// substituted them everywhere. The analyzer sees an alias defined in the body of a lambda only inside that lambda, so
/// outside it an identifier of the same name means a column, or nothing. To keep the meaning of the expressions that
/// were accepted before, the expression of such an alias is substituted for the identifiers outside the lambda,
/// recursively, so that a chain of aliases is resolved too. An alias is not substituted when it depends on the
/// parameters of a lambda, is defined more than once or also outside lambdas, or the identifier is shadowed by
/// a parameter of a lambda. With `prefer_column_name_to_alias`, an alias with the name of one of `columns` is not substituted
/// either, as `QueryNormalizer` kept the column then. Subqueries are not visited. Throws `TOO_BIG_AST` when the substituted
/// copies exceed `max_expanded_ast_elements` (zero means no limit).
///
/// After that, an alias in the body of a lambda with the name of a parameter of that lambda or of an enclosing one is removed.
/// `TreeRewriter` accepted it, and the parameter shadowed it inside the lambda, while the analyzer rejects such an alias.
void substituteLambdaAliases(
    ASTPtr & ast, size_t max_expanded_ast_elements, const NamesAndTypesList & columns, bool prefer_column_name_to_alias);

/// `TreeRewriter` also substituted an alias by its full name, so `c.x` meant the expression with the alias `c.x`, even when
/// there is a column `c.x`. The analyzer looks up an alias only by the first part of a compound identifier, so it would take
/// the column, or find nothing. So the compound aliases (outside subqueries) that are referred to and the identifiers that
/// refer to them are renamed to `<new_name_prefix><number>`, a name that is not used in the expression and is not a name of `columns`.
/// With `prefer_column_name_to_alias`, an alias with the name of one of `columns` is not renamed, as `QueryNormalizer` kept
/// the column then.
void renameCompoundAliases(
    ASTPtr & ast, const NamesAndTypesList & columns, const String & new_name_prefix, bool prefer_column_name_to_alias);

}
