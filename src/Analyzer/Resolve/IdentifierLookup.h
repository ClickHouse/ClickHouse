#pragma once

#include <base/arithmeticOverflow.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>

#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/Identifier.h>
#include <Core/IdentifierName.h>

namespace DB
{

/// Identifier lookup context
enum class IdentifierLookupContext : uint8_t
{
    EXPRESSION = 0,
    FUNCTION,
    TABLE_EXPRESSION,
};

inline const char * toString(IdentifierLookupContext identifier_lookup_context)
{
    switch (identifier_lookup_context)
    {
        case IdentifierLookupContext::EXPRESSION: return "EXPRESSION";
        case IdentifierLookupContext::FUNCTION: return "FUNCTION";
        case IdentifierLookupContext::TABLE_EXPRESSION: return "TABLE_EXPRESSION";
    }
}

inline const char * toStringLowercase(IdentifierLookupContext identifier_lookup_context)
{
    switch (identifier_lookup_context)
    {
        case IdentifierLookupContext::EXPRESSION: return "expression";
        case IdentifierLookupContext::FUNCTION: return "function";
        case IdentifierLookupContext::TABLE_EXPRESSION: return "table expression";
    }
}

/** Structure that represent identifier lookup during query analysis.
  * Lookup can be in query expression, function, table context.
  */
struct IdentifierLookup
{
    IdentifierLookup(Identifier identifier_, IdentifierLookupContext lookup_context_)
        : identifier(std::move(identifier_))
        , lookup_context(lookup_context_)
    {}

    /// Part boundaries are part of a lookup's identity: quoted `a.b` is one part, `a`.`b` is two.
    Identifier identifier;
    IdentifierLookupContext lookup_context;
    ASTPtr original_ast_node = nullptr;

    /// Per-part quoting mirroring `identifier`; empty for synthesized lookups, which match exactly.
    /// Not part of equality/hash: the identifier resolve cache is disabled under `standard` matching.
    IdentifierName identifier_name;

    /// Join tree resolution of an expression identifier that binds to columns of several joined tables
    /// returns a result with `ambiguous_in_join_tree` set instead of throwing `AMBIGUOUS_IDENTIFIER`.
    /// The caller decides whether another resolution path (aliases) can take over.
    /// Participates in comparison and hashing because it changes the outcome of a lookup.
    bool allow_ambiguous_join_tree_identifier = false;

    /// Bit `i` is set when part `i` (the last bit for parts beyond it) is double-quoted under `standard` name
    /// matching, where `"x"` and `x` are different lookups. Set only for the key of the in-progress lookups
    /// in `QueryAnalyzer::tryResolveIdentifier`, so that an exact `"x"` resolved while a folded `x` is in
    /// progress still checks the aliases. Participates in comparison and hashing.
    UInt64 double_quoted_parts_mask = 0;

    [[nodiscard]] UInt64 computeDoubleQuotedPartsMask() const
    {
        UInt64 mask = 0;
        if (identifier_name.size() != identifier.getPartsSize())
            return mask;
        for (size_t i = 0; i < identifier_name.size(); ++i)
            if (identifier_name[i].quote == IdentifierPartQuote::DoubleQuoted)
                mask |= UInt64(1) << std::min<size_t>(i, 63);
        return mask;
    }

    [[nodiscard]] bool isExpressionLookup() const
    {
        return lookup_context == IdentifierLookupContext::EXPRESSION;
    }

    [[nodiscard]] bool isFunctionLookup() const
    {
        return lookup_context == IdentifierLookupContext::FUNCTION;
    }

    [[nodiscard]] bool isTableExpressionLookup() const
    {
        return lookup_context == IdentifierLookupContext::TABLE_EXPRESSION;
    }

    [[nodiscard]] String dump() const
    {
        return identifier.getFullName() + ' ' + toString(lookup_context);
    }
};

inline bool operator==(const IdentifierLookup & lhs, const IdentifierLookup & rhs)
{
    return lhs.identifier.getParts() == rhs.identifier.getParts()
        && lhs.lookup_context == rhs.lookup_context
        && lhs.allow_ambiguous_join_tree_identifier == rhs.allow_ambiguous_join_tree_identifier
        && lhs.double_quoted_parts_mask == rhs.double_quoted_parts_mask;
}

[[maybe_unused]] inline bool operator!=(const IdentifierLookup & lhs, const IdentifierLookup & rhs)
{
    return !(lhs == rhs);
}

struct IdentifierLookupHash
{
    size_t operator()(const IdentifierLookup & identifier_lookup) const
    {
        size_t hash = std::hash<std::string>()(identifier_lookup.identifier.getFullName());
        for (const auto & part : identifier_lookup.identifier.getParts())
            hash = common::addIgnoreOverflow(common::mulIgnoreOverflow(hash, 31), part.size()); /// Wraps by design.

        return hash
            ^ static_cast<uint8_t>(identifier_lookup.lookup_context)
            ^ (static_cast<size_t>(identifier_lookup.allow_ambiguous_join_tree_identifier) << 9)
            ^ common::mulIgnoreOverflow(static_cast<size_t>(identifier_lookup.double_quoted_parts_mask), static_cast<size_t>(0x9E3779B97F4A7C15ULL)); /// Wraps by design.
    }
};

enum class IdentifierResolvePlace : UInt8
{
    NONE = 0,
    EXPRESSION_ARGUMENTS,
    ALIASES,
    JOIN_TREE,
    /// Valid only for table lookup
    CTE,
    /// Valid only for table lookup
    DATABASE_CATALOG,
    /// Functions that can be used without parentheses
    NILADIC_FUNCTION,
};

inline const char * toString(IdentifierResolvePlace resolved_identifier_place)
{
    switch (resolved_identifier_place)
    {
        case IdentifierResolvePlace::NONE: return "NONE";
        case IdentifierResolvePlace::EXPRESSION_ARGUMENTS: return "EXPRESSION_ARGUMENTS";
        case IdentifierResolvePlace::ALIASES: return "ALIASES";
        case IdentifierResolvePlace::JOIN_TREE: return "JOIN_TREE";
        case IdentifierResolvePlace::CTE: return "CTE";
        case IdentifierResolvePlace::DATABASE_CATALOG: return "DATABASE_CATALOG";
        case IdentifierResolvePlace::NILADIC_FUNCTION: return "NILADIC_FUNCTION";
    }
}

struct IdentifierResolveScope;

struct IdentifierResolveResult
{
    QueryTreeNodePtr resolved_identifier;
    IdentifierResolvePlace resolve_place = IdentifierResolvePlace::NONE;

    /// Only for lookups with `allow_ambiguous_join_tree_identifier`: the identifier binds to columns
    /// of several joined tables, so `resolved_identifier` is empty and no join tree column may win.
    bool ambiguous_in_join_tree = false;

    static IdentifierResolveResult ambiguousInJoinTree()
    {
        return { .resolved_identifier = nullptr, .resolve_place = IdentifierResolvePlace::NONE, .ambiguous_in_join_tree = true };
    }

    explicit operator bool() const
    {
        chassert(check_invariant());
        return resolved_identifier != nullptr;
    }

    [[nodiscard]] [[maybe_unused]] bool isResolved() const
    {
        chassert(check_invariant());
        return resolve_place != IdentifierResolvePlace::NONE;
    }

    [[nodiscard]] [[maybe_unused]] bool isResolvedFromExpressionArguments() const
    {
        chassert(check_invariant());
        return resolve_place == IdentifierResolvePlace::EXPRESSION_ARGUMENTS;
    }

    [[nodiscard]] [[maybe_unused]] bool isResolvedFromAliases() const
    {
        chassert(check_invariant());
        return resolve_place == IdentifierResolvePlace::ALIASES;
    }

    [[nodiscard]] [[maybe_unused]] bool isResolvedFromJoinTree() const
    {
        chassert(check_invariant());
        return resolve_place == IdentifierResolvePlace::JOIN_TREE;
    }

    [[nodiscard]] [[maybe_unused]] bool isResolvedFromCTEs() const
    {
        chassert(check_invariant());
        return resolve_place == IdentifierResolvePlace::CTE;
    }

    void dump(WriteBuffer & buffer) const
    {
        if (!resolved_identifier)
        {
            buffer << (ambiguous_in_join_tree ? "ambiguous" : "unresolved");
            return;
        }

        buffer << resolved_identifier->formatASTForErrorMessage() << " place " << toString(resolve_place);
    }

    [[nodiscard]] [[maybe_unused]] String dump() const
    {
        WriteBufferFromOwnString buffer;
        dump(buffer);

        return buffer.str();
    }

private:
    [[nodiscard]] bool check_invariant() const noexcept
    {
        return (resolved_identifier == nullptr) == (resolve_place == IdentifierResolvePlace::NONE);
    }
};

struct IdentifierResolveState
{
    size_t count = 1;
};

struct IdentifierResolveContext
{
    /// Allow to check join tree during identifier resolution
    bool allow_to_check_join_tree = true;

    /// Allow to check aliases during identifier resolution.
    /// It's not allowed to use aliases during identifier resolution in parent scopes:
    /// 1. If enable_global_with_statement is disabled.
    /// 2. If initial scope is a QueryNode and it's TableExpression lookup,
    ///    identifier is allowed to be resolved only as CTE.
    bool allow_to_check_aliases = true;

    /// Allow to check CTEs during table identifier resolution
    bool allow_to_check_cte = true;

    /// Allow to check parent scopes during identifier resolution
    bool allow_to_check_parent_scopes = true;

    /// Allow to check database catalog during table identifier resolution
    bool allow_to_check_database_catalog = true;

    /// Allow to resolve subquery during identifier resolution
    bool allow_to_resolve_subquery_during_identifier_resolution = true;

    /// Disable resolve of niladic functions without parentheses. Example: SELECT now; instead of SELECT now();
    bool allow_to_resolve_niladic_functions = true;

    /// Initial scope where identifier resolution started.
    /// Should be used to resolve aliased expressions.
    IdentifierResolveScope * scope_to_resolve_alias_expression = nullptr;

    [[nodiscard]] bool isInitialContext() const
    {
        return scope_to_resolve_alias_expression == nullptr;
    }

    /// Returns true when all flags are at their defaults. A cached result from a
    /// default lookup must not be reused in a stricter context that disables some
    /// resolution paths (CTEs, database catalog, niladic functions, etc.).
    [[nodiscard]] bool isDefaultContext() const
    {
        return allow_to_check_join_tree
            && allow_to_check_aliases
            && allow_to_check_cte
            && allow_to_check_parent_scopes
            && allow_to_check_database_catalog
            && allow_to_resolve_subquery_during_identifier_resolution
            && allow_to_resolve_niladic_functions
            && scope_to_resolve_alias_expression == nullptr;
    }

    IdentifierResolveContext & resolveAliasesAt(IdentifierResolveScope * scope_to_resolve_alias_expression_)
    {
        if (!scope_to_resolve_alias_expression)
            scope_to_resolve_alias_expression = scope_to_resolve_alias_expression_;
        return *this;
    }
};

}
