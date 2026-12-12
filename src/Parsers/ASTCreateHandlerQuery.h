#pragma once

#include <Core/Types_fwd.h>
#include <Parsers/IAST.h>
#include <Parsers/ASTQueryWithOnCluster.h>

#include <optional>
#include <vector>


namespace DB
{

/// CREATE [IF NOT EXISTS] HANDLER name [PROTOCOL p] URL [PREFIX|REGEXP] '/x' [METHODS (GET, POST)] [TYPE query]
///     [DEFINER = user] [SQL SECURITY DEFINER|INVOKER|NONE] AS SELECT ...
/// ALTER HANDLER name [PROTOCOL p|ANY] [URL ...] [METHODS ...] [TYPE ...] [DEFINER = ...] [SQL SECURITY ...] [AS ...]
///
/// The same AST is used for CREATE and ALTER. For ALTER (is_alter == true) the clauses are optional and
/// only the specified ones are updated; the unspecified clauses keep their previous values.
class ASTCreateHandlerQuery : public IAST, public ASTQueryWithOnCluster
{
public:
    enum class URLMatchType
    {
        Exact,
        Prefix,
        Regexp,
    };

    String handler_name;

    /// Whether this is an ALTER HANDLER (partial update) or CREATE HANDLER.
    bool is_alter = false;
    bool if_not_exists = false;

    /// Optional PROTOCOL clause. std::nullopt - not specified.
    std::optional<String> protocol;

    /// PROTOCOL ANY - reset the handler to the default "active on all HTTP endpoints" behavior.
    /// Mutually exclusive with a non-empty `protocol`. Meaningful for ALTER (removes a previously set
    /// protocol restriction); on CREATE it is equivalent to omitting the clause.
    bool reset_protocol = false;

    /// URL clause. Mandatory for CREATE, optional for ALTER.
    bool has_url = false;
    URLMatchType url_match_type = URLMatchType::Exact;
    String url;

    /// Optional METHODS clause. std::nullopt - not specified (defaults to GET on CREATE).
    std::optional<Strings> methods;

    /// Optional TYPE clause. Only "query" is supported. std::nullopt - not specified.
    std::optional<String> handler_type;

    /// The query to be executed by the handler (the part after AS). Stored as a child.
    ASTPtr query;

    /// `query` keeps query-construction settings that are not applied when the handler is created (not formatted).
    bool has_unapplied_construction_settings = false;

    /// Optional `DEFINER = ... SQL SECURITY ...` clause (an `ASTSQLSecurity`), absent means INVOKER. Stored as a child.
    ASTPtr sql_security;

    String getID(char) const override { return "CreateHandlerQuery"; }

    ASTPtr clone() const override;

    ASTPtr getRewrittenASTWithoutOnCluster(const WithoutOnClusterASTRewriteParams &) const override
    {
        return removeOnCluster<ASTCreateHandlerQuery>(clone());
    }

    QueryKind getQueryKind() const override { return is_alter ? QueryKind::Alter : QueryKind::Create; }

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & s, FormatState & state, FormatStateStacked frame) const override;
};

}
