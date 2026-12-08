#pragma once

#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/Identifier.h>
#include <Common/StringUtils.h>
#include <Core/Names.h>

#include <algorithm>
#include <functional>
#include <optional>

namespace DB
{

class IDataType;
using DataTypePtr = std::shared_ptr<const IDataType>;

struct IdentifierResolveScope;

/// Spelling correction for the setting `enable_case_insensitive_columns`. Used only when exact resolution has failed.
struct CaseInsensitiveResolution
{
    /// Spellings of `identifier` that name an expression argument, an expression alias or a column of the nearest
    /// scope that has any, comparing names ignoring ASCII case. Sorted, unique, without `identifier` itself.
    /// The parts after the matched name are kept as written unless they match a subcolumn of its type ignoring case.
    /// A `USING` column replaces the columns it is made of.
    static Identifiers collectScopeCandidates(const Identifier & identifier, const IdentifierResolveScope & scope);

    /// The same for the columns of one subtree of the join tree, for example a side of JOIN.
    static Identifiers collectJoinTreeCandidates(
        const Identifier & identifier,
        const QueryTreeNodePtr & join_tree_node,
        const IdentifierResolveScope & scope);

    /// Spellings of `identifier` that name a table expression of the nearest scope that has any: a CTE, an alias,
    /// or a table of the join tree. Names from the database catalog are not considered.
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

    /// Subcolumn names of `type` equal to `subcolumn_path` ignoring ASCII case. Sorted, unique.
    static Names collectSubcolumnCandidates(const DataTypePtr & type, std::string_view subcolumn_path);

    [[noreturn]] static void throwAmbiguousIdentifier(
        std::string_view name,
        Names spellings,
        const IdentifierResolveScope & scope);
};

}
