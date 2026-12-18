#pragma once

#include <Parsers/IAST_fwd.h>

namespace DB
{

/// `TreeRewriter` collected the aliases of the whole expression, also the ones defined in the bodies of lambdas, and
/// substituted them everywhere. The analyzer sees an alias defined in the body of a lambda only inside that lambda, so
/// outside it an identifier of the same name means a column, or nothing. To keep the meaning of the expressions that
/// were accepted before, the expression of such an alias is substituted for the identifiers outside the lambda,
/// recursively, so that a chain of aliases is resolved too. An alias is not substituted when it depends on the
/// parameters of a lambda, is defined more than once or also outside lambdas, or the identifier is shadowed by
/// a parameter of a lambda. Subqueries are not visited.
void substituteLambdaAliases(ASTPtr & ast);

}
