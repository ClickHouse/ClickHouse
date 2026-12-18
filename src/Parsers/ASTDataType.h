#pragma once

#include <Parsers/ASTExpressionList.h>

#include <Common/UnorderedSetWithMemoryTracking.h>

namespace Poco::JSON { class Object; }

namespace DB
{

/// AST for data types, e.g. UInt8 or Tuple(x UInt8, y Enum(a = 1))
class ASTDataType : public IAST
{
public:
    String name;

    String getID(char delim) const override;
    ASTPtr clone() const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;
    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;

    ASTPtr getArguments() const;
    void resetArguments();

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override;
};

/** Materialize the `uuid_type_version` setting into a data-type or expression AST.
  *
  * When `uuid_type_version == 2`, every occurrence of the bare type name `UUID` (case-insensitive), including nested
  * ones such as `Array(UUID)` or `Nullable(UUID)`, is replaced by `UUID2`. The explicit names `UUID1` and `UUID2` are
  * never touched. For any other version value the AST is returned unchanged.
  *
  * The AST may also be an expression: type names inside a string-literal argument of the functions that take one
  * (`CAST(x, 'UUID')` - the canonical form the parser produces for `CAST(x AS UUID)` and `x::UUID` - as well as
  * `reinterpret`, `defaultValueOfTypeName`, `JSONExtract`, `variantElement` and friends) are rewritten too, so the
  * setting reaches column types inferred from `DEFAULT` expressions and `AS SELECT`, and every other persisted
  * expression that names a type.
  *
  * The input AST is not modified: a clone is returned when a substitution is performed, otherwise the original pointer.
  */
ASTPtr applyUUIDTypeVersion(const ASTPtr & type_ast, UInt64 uuid_type_version);

/** The same substitution as `applyUUIDTypeVersion`, but performed in place over a whole AST subtree.
  *
  * Returns true if anything was substituted. Mutating in place keeps the AST members that alias their own children
  * (such as `ASTColumnDeclaration::type`) consistent, which makes it suitable for normalizing an entire persisted
  * `CREATE` / `ALTER` query - including storage expressions (`ORDER BY`, `PARTITION BY`, `SAMPLE BY`, TTL), indices,
  * constraints, projections and mutation commands - in one pass.
  */
bool applyUUIDTypeVersionInPlace(IAST & ast, UInt64 uuid_type_version);

/** The same, for a subtree taken out of a larger query: `outer_lambda_names` are the names of the lambdas declared in
  * the rest of the query (see `collectLambdaNames`), which take precedence over the functions of the same name.
  */
bool applyUUIDTypeVersionInPlace(IAST & ast, UInt64 uuid_type_version, const UnorderedSetWithMemoryTracking<String> & outer_lambda_names);

/** Rewrites every bare `UUID` type name in an AST subtree to its explicit historical alias `UUID1`, in the same
  * places `applyUUIDTypeVersionInPlace` rewrites it to `UUID2` (data types and type names in string literals).
  *
  * Used for a part of a definition that must keep the historical type (e.g. one copied from an existing table)
  * when the rest of the query is materialized with `uuid_type_version = 2`: a pinned name is not affected by it.
  * Returns true if anything was substituted.
  */
bool pinHistoricalUUIDTypeNamesInPlace(IAST & ast);

/** Collects the names of the lambdas declared with an alias in an AST subtree, as in `WITH (x -> x) AS f`, and the
  * aliases of identifiers that lead to them, as in `WITH (x -> x) AS f, f AS g`. Such a lambda takes precedence over
  * a function of the same name. Lambda scopes are not tracked, so the result is conservative.
  */
void collectLambdaNames(const IAST & ast, UnorderedSetWithMemoryTracking<String> & lambda_names);

template <typename... Args>
boost::intrusive_ptr<ASTDataType> makeASTDataType(const String & name, Args &&... args)
{
    auto data_type = make_intrusive<ASTDataType>();
    data_type->name = name;

    if constexpr (sizeof...(args))
    {
        auto arguments = make_intrusive<ASTExpressionList>();
        data_type->children.push_back(arguments);
        arguments->children = {std::forward<Args>(args)...};
    }

    return data_type;
}

}
