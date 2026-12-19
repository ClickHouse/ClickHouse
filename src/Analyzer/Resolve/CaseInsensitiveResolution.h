#pragma once

#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/Identifier.h>
#include <Common/StringUtils.h>
#include <Core/Names.h>
#include <DataTypes/DataTypePtr_fwd.h>
#include <Interpreters/Context_fwd.h>

#include <algorithm>
#include <functional>
#include <optional>

namespace DB
{

struct IdentifierResolveScope;

/// The `enable_case_insensitive_identifiers` feature as both the builder and the resolver gate it: the setting is
/// on AND the query is not a secondary query. A secondary query (a shard or parallel-replica leg of a distributed
/// query) is read as written, because the initiator has already resolved and lower-cased the names; lower-casing
/// again on the shard would make its result names disagree with what the initiator expects. The setting bool is
/// checked first, so with the setting off this is a single bool read and nothing else changes.
bool isCaseInsensitiveIdentifiersSettingActive(const ContextPtr & context);

/// Spelling correction for the setting `enable_case_insensitive_identifiers`. Used only after exact resolution failed.
/// Every identifier reaching the resolver is already ASCII-lower-cased (the builder), so these helpers compare a
/// lower-case lookup name against the real, stored names of columns, subcolumns and table / database qualifiers, and
/// return the real spelling to resolve with. Query-internal names (aliases, CTE names, windows, lambda arguments) are
/// lower-cased on both sides and resolve exactly, so they are not considered here.
struct CaseInsensitiveResolution
{
    /// Spellings of `identifier` that name a column of the nearest scope that has any (walking parent scopes for
    /// correlated columns), comparing names ignoring ASCII case. Sorted, unique, without `identifier` itself. The
    /// parts after the matched column are kept as written unless they match a static subcolumn of its type ignoring
    /// case. A `USING` column replaces the columns it is made of.
    static Identifiers collectScopeCandidates(const Identifier & identifier, const IdentifierResolveScope & scope);

    /// The same for the columns of one subtree of the join tree, for example a side of JOIN (`USING`).
    static Identifiers collectJoinTreeCandidates(
        const Identifier & identifier,
        const QueryTreeNodePtr & join_tree_node,
        const IdentifierResolveScope & scope);

    /// Spellings of `identifier` that name a table expression of the nearest scope that has any: a CTE, an alias or a
    /// table of the join tree. Names from the database catalog are not considered (that fallback lives in
    /// `IdentifierResolver::tryResolveTableIdentifierCaseInsensitive`).
    static Identifiers collectTableExpressionNameCandidates(
        const Identifier & identifier,
        const IdentifierResolveScope & scope,
        bool check_cte,
        bool check_join_tree);

    /// The only candidate, if there is one. Throws `AMBIGUOUS_IDENTIFIER` if there are several.
    static std::optional<Identifier> getUniqueCandidate(
        const Identifier & identifier,
        const Identifiers & candidates,
        const IdentifierResolveScope & scope);

    /// The only name of `names` equal to `name` ignoring ASCII case, if there is one.
    /// Throws `AMBIGUOUS_IDENTIFIER` if there are several distinct names.
    template <typename Range, typename Projection = std::identity>
    static std::optional<String> findUniqueNameIgnoringCase(
        std::string_view name,
        const Range & names,
        const IdentifierResolveScope & scope,
        Projection projection = {})
    {
        Names spellings;
        for (const auto & element : names)
        {
            const String & spelling = std::invoke(projection, element);
            if (equalsCaseInsensitive(spelling, name) && std::ranges::find(spellings, spelling) == spellings.end())
                spellings.push_back(spelling);
        }

        if (spellings.size() > 1)
            throwAmbiguousIdentifier(name, std::move(spellings), scope);
        if (spellings.empty())
            return {};
        return std::move(spellings.front());
    }

    /// Static subcolumn names of `type` equal to `subcolumn_path` ignoring ASCII case. Sorted, unique.
    static Names collectSubcolumnCandidates(const DataTypePtr & type, std::string_view subcolumn_path);

    [[noreturn]] static void throwAmbiguousIdentifier(
        std::string_view name,
        Names spellings,
        const IdentifierResolveScope & scope);
};

}
