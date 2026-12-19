#pragma once

#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/Identifier.h>
#include <Analyzer/Resolve/IdentifierLookup.h>
#include <Analyzer/Resolve/TableExpressionData.h>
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

/// `enable_case_insensitive_identifiers` applies: it is on, the query is not a secondary one whose names the initiator has
/// resolved, and the context does not read identifiers as written (a stored definition, or names compared outside the analyzer).
/// The only gate: used by `QueryTreeBuilder` to lower-case a tree and by the resolver to compare names ignoring case.
bool isCaseInsensitiveIdentifiersSettingActive(const ContextPtr & context);

/// A context that reads identifiers as written, for text compared with real names (a stored definition, a DDL expression, a
/// table function argument). Returns `context` unchanged when the setting is inactive, so nothing is copied with it off.
ContextPtr copyContextReadingIdentifiersAsWritten(const ContextPtr & context);

/// With `enable_case_insensitive_identifiers` identifiers are lower-cased: helpers for the names that are compared with them.
struct CaseInsensitiveResolution
{
    /// The only name of `names` equal to `name` ignoring ASCII case; throws `AMBIGUOUS_IDENTIFIER` for several distinct ones.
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

    struct Subcolumn
    {
        /// Empty if there is no such subcolumn, or if it is ambiguous.
        ColumnNodePtr column_node;
        /// The real name of the subcolumn in the type of the column.
        String subcolumn_name;
        DataTypePtr subcolumn_type;
        /// The names that collide, if several subcolumns or several columns are equal to the looked up one ignoring case.
        Names ambiguous_spellings;
    };

    /// The static subcolumn that the lower-cased `name` names ignoring case, for a table expression with lower-cased keys.
    static Subcolumn tryGetSubcolumn(std::string_view name, const AnalysisTableExpressionData & table_expression_data);

    /// The parts of the identifier as the query spells them, if the lookup knows the identifier of the query.
    static const Strings * tryGetWrittenParts(const IdentifierLookup & identifier_lookup);

    /// The identifier of the lookup as the query spells it: a function name is looked up as written.
    static String getWrittenName(const IdentifierLookup & identifier_lookup);

    /// The query spells the identifier in another case than the lookup, so the result can depend on that spelling.
    static bool isSpelledDifferently(const IdentifierLookup & identifier_lookup);

    /// If a prefix of `path` (found as written or ignoring case) has dynamic paths in `type`: the path with the rest taken from `written_path`.
    static std::optional<String> respellDynamicSubcolumnPath(
        const DataTypePtr & type, std::string_view path, std::string_view written_path, size_t * dynamic_path_size = nullptr);

    /// The same for the path of the lookup after its first `bind_parts` parts.
    static std::optional<String> respellDynamicSubcolumnPath(
        const IdentifierLookup & identifier_lookup, size_t bind_parts, const DataTypePtr & type);

    struct DynamicSubcolumn
    {
        /// The column with its subcolumn, where the dynamic path is as the query spells it.
        String name;
        /// The size of that dynamic path at the end of `name`.
        size_t dynamic_path_size = 0;
    };

    /// The subcolumn with a dynamic path that the lookup names after its first `qualifier_parts` parts, if it names one.
    static std::optional<DynamicSubcolumn> tryGetDynamicSubcolumn(
        const IdentifierLookup & identifier_lookup,
        size_t qualifier_parts,
        const AnalysisTableExpressionData & table_expression_data);

    [[noreturn]] static void throwAmbiguousIdentifier(
        std::string_view name,
        Names spellings,
        const IdentifierResolveScope & scope);
};

}
