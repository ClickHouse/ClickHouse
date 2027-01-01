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

/// With `enable_case_insensitive_syntax` identifiers are lower-cased: helpers for the names that are compared with them.
struct CaseInsensitiveResolution
{
    /// The name to compare with the names written in the query: `name` lower-cased if the setting is on, otherwise `name` itself.
    static String getNameKey(const String & name, const IdentifierResolveScope & scope);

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

    /// The query spells the identifier in another case than the lookup, so the result can depend on that spelling.
    static bool isSpelledDifferently(const IdentifierLookup & identifier_lookup);

    struct DynamicSubcolumn
    {
        /// The subcolumn, where the dynamic path is as the query spells it. Empty if its static prefix is ambiguous.
        String name{};
        /// The size of that dynamic path at the end of `name`.
        size_t dynamic_path_size = 0;
        /// The column that has the subcolumn. Null if the prefix is ambiguous.
        ColumnNodePtr column_node{};
        /// The static prefixes that collide, if several are equal to the looked up one ignoring case.
        Names ambiguous_spellings{};
    };

    /// If a static prefix of `path` (found ignoring case) resolves the rest from the data: the path with the rest taken from `written_path`.
    static std::optional<DynamicSubcolumn> respellDynamicSubcolumnPath(
        const DataTypePtr & type, std::string_view path, std::string_view written_path);

    /// The same for the path of the lookup after its first `bind_parts` parts.
    static std::optional<DynamicSubcolumn> respellDynamicSubcolumnPath(
        const IdentifierLookup & identifier_lookup, size_t bind_parts, const DataTypePtr & type);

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
