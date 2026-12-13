#pragma once

#include <Common/SettingsChanges.h>
#include <Core/Types.h>

#include <string_view>

namespace DB
{

/** Pre-parse handling of the raw SQL text for the vector query caches.
  *
  * Everything here runs on the query text, before `parseQuery` produces an AST, so it must stay
  * cheap (lexer-only, no AST, no type resolution) and must never change query semantics.
  *
  * `rewriteVectorLiteralsToCasts` normalizes the way a reference vector reaches the parser, so that
  * every spelling of the same vector produces the same AST shape and therefore the same cache key:
  *
  *   l2Distance(vec, [1.0, 2.0, 3.0])
  *       -> l2Distance(vec, cast('[1.0, 2.0, 3.0]', 'Array(Float32)'))
  *
  *   l2Distance(vec, cast([1.0, 2.0, 3.0] AS Array(Float32)))
  *       -> l2Distance(vec, cast('[1.0, 2.0, 3.0]', 'Array(Float32)'))
  *
  *   l2Distance(vec, [1.0, 2.0, 3.0]::Array(Float32))
  *       -> l2Distance(vec, cast('[1.0, 2.0, 3.0]', 'Array(Float32)'))
  *
  * Only the reference-vector argument of a vector distance function is rewritten (the argument
  * after the first comma), and only when it is a pure array literal. The rewrite is unconditional:
  * one canonical shape per reference vector is the basis of the cache key.
  *
  * `isVectorDistanceFunctionName` is the single source of truth for the function names both this
  * class and `VectorQueryParameters` recognize: a name missing here is neither rewritten nor
  * collected as a cacheable constant, which silently costs cache hits rather than causing an error.
  */
class VectorQueryRewrite
{
public:
    /// Case-insensitive match against the vector distance functions whose reference-vector argument
    /// is parameterized. Names are stored lowercase because `VectorQueryParameters` compares
    /// against `Poco::toLower(ASTFunction::name)`.
    static bool isVectorDistanceFunctionName(std::string_view name);

    /// Returns the rewritten SQL, or an empty string when nothing was rewritten (the caller then
    /// keeps its own text instead of a byte-identical copy built token by token).
    static String rewriteVectorLiteralsToCasts(const char * begin, const char * end);


};

}
