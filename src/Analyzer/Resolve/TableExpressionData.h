#pragma once

#include <IO/Operators.h>
#include <Core/Names.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/Identifier.h>
#include <Core/IdentifierName.h>
#include <DataTypes/NestedUtils.h>

#include <map>

namespace DB
{

struct StringTransparentHash
{
    using is_transparent = void;
    using hash = std::hash<std::string_view>;

    [[maybe_unused]] size_t operator()(const char * data) const
    {
        return hash()(data);
    }

    size_t operator()(std::string_view data) const
    {
        return hash()(data);
    }

    size_t operator()(const std::string & data) const
    {
        return hash()(data);
    }
};

using ColumnNameToColumnNodeMap = std::unordered_map<std::string, ColumnNodePtr, StringTransparentHash, std::equal_to<>>;

struct AnalysisTableExpressionData
{
    std::string table_expression_name;
    std::string table_expression_description;
    std::string database_name;
    std::string table_name;
    /// `table_name` came from a double-quoted definition (e.g. a CTE name) and is pinned to exact-spelling matching.
    bool table_name_pinned = false;
    bool should_qualify_columns = true;
    bool supports_subcolumns = false;
    NamesAndTypes column_names_and_types;
    /// Set of regular (non-subcolumn) column names. Lazily populated by
    /// `ensureColumnMembershipSetsArePopulated()`. Used for membership checks that don't need
    /// a `ColumnNode` (e.g. `hasFullIdentifierName`). For wide tables (~100 columns) building
    /// this set during `initializeTableExpressionData` is itself non-trivial; trivial queries
    /// like `SELECT count() FROM t` never consult it.
    mutable std::unordered_set<std::string, StringTransparentHash, std::equal_to<>> column_names;
    std::unordered_set<std::string> subcolumn_names; /// Subset columns that are subcolumns of other columns
    /// Set of `Identifier(name).at(0)` for every column. Used to test whether the first part
    /// of a compound identifier could refer to a column in this table. Populated together
    /// with `column_names` by `ensureColumnMembershipSetsArePopulated()`.
    mutable std::unordered_set<std::string, StringTransparentHash, std::equal_to<>> column_identifier_first_parts;
    mutable bool column_membership_sets_populated = false;
    /// Column names from double-quoted definitions, pinned to exact-spelling matching under
    /// `standard` matching; folded references must not match them.
    std::unordered_set<String> pinned_column_names;

    /// Names of the ALIAS columns whose expressions are being resolved, outermost first.
    std::vector<std::string> alias_columns_in_resolution;

    /// Generated internal names of disambiguated duplicate subquery columns (e.g. `7_1`): in the column-node
    /// map so the planner addresses each duplicate distinctly, but not user-addressable.
    NameSet hidden_column_names;

    bool isHiddenColumnName(std::string_view name) const
    {
        return !hidden_column_names.empty() && hidden_column_names.contains(std::string(name));
    }

    void ensureColumnMembershipSetsArePopulated() const;

    /// Returns the `name -> ColumnNode` map, building it on first call. Many queries
    /// (e.g. `SELECT count() FROM t`) never resolve any column identifier from a table and
    /// therefore never need this map; building 100+ `ColumnNode`s up front for such queries
    /// is the dominant cost of `initializeTableExpressionData` for wide tables.
    /// The expressions of ALIAS columns in this map may be not resolved yet, so use it only for
    /// the names and the types of the columns, and use `tryGetColumnNode` to get a column for a query.
    const ColumnNameToColumnNodeMap & getColumnNodeMap() const;

    /// Returns the column with the given name, or nullptr if there is no such column.
    /// The expression of an ALIAS column is resolved on the first request of that column, because
    /// a table can have thousands of ALIAS columns (e.g. `system.metric_log`) while a query uses a few.
    ColumnNodePtr tryGetColumnNode(std::string_view column_name) const;

    /// Install a populator that materialises the map on first `getColumnNodeMap()`, and a resolver
    /// of the expression of an ALIAS column, called on the first `tryGetColumnNode` of this column.
    /// The populator receives the (initially empty) map by reference and inserts every column into it,
    /// ALIAS columns with not yet resolved expressions; it returns the names of the ALIAS columns.
    using ColumnNodeMapPopulator = std::function<std::vector<std::string>(ColumnNameToColumnNodeMap &)>;
    using AliasColumnResolver = std::function<void(const ColumnNodePtr &)>;
    void setColumnNodeMapPopulator(ColumnNodeMapPopulator populator, AliasColumnResolver alias_column_resolver);

    /// Eagerly emplace an empty map and return a mutable reference for callers that fill
    /// it inline (used for subquery / union projection lists, which are typically small).
    ColumnNameToColumnNodeMap & emplaceColumnNodeMap() const;

    bool hasFullIdentifierName(IdentifierView identifier_view) const
    {
        ensureColumnMembershipSetsArePopulated();
        return column_names.contains(identifier_view.getFullName());
    }

    bool canBindIdentifier(IdentifierView identifier_view) const
    {
        ensureColumnMembershipSetsArePopulated();
        return column_identifier_first_parts.contains(identifier_view.at(0)) || column_names.contains(identifier_view.at(0))
            || tryGetSubcolumnInfo(identifier_view.getFullName());
    }

    [[maybe_unused]] void dump(WriteBuffer & buffer) const
    {
        buffer << " Table expression name '" << table_expression_name << "'";

        if (!table_expression_description.empty())
            buffer << ", description '" << table_expression_description << "'\n";

        if (!database_name.empty())
            buffer << "   database name '" << database_name << "'\n";

        if (!table_name.empty())
            buffer << "   table name '" << table_name << "'\n";

        buffer << "   Should qualify columns " << should_qualify_columns << "\n";
        const auto & node_map = getColumnNodeMap();
        buffer << "   Columns size " << node_map.size() << "\n";
        static constexpr size_t max_columns_to_dump = 10;
        size_t columns_dumped = 0;
        for (const auto & [column_name, column_node] : node_map)
        {
            if (columns_dumped >= max_columns_to_dump)
            {
                buffer << "    ... and " << (node_map.size() - max_columns_to_dump) << " more columns\n";
                break;
            }
            buffer << "    { " << column_name << " : " << column_node->dumpTree() << " }\n";
            ++columns_dumped;
        }
    }

    [[maybe_unused]] String dump() const
    {
        WriteBufferFromOwnString buffer;
        dump(buffer);

        return buffer.str();
    }

    struct SubcolumnInfo
    {
        ColumnNodePtr column_node;
        std::string_view subcolumn_name;
        DataTypePtr subcolumn_type;
    };

    /// Result of a `standard`-mode column or subcolumn lookup, see `tryMatchColumnOrSubcolumnStandard`.
    struct StandardMatchResult
    {
        enum class Outcome : UInt8
        {
            NotFound,
            Matched,
            Ambiguous,
        };

        Outcome outcome = Outcome::NotFound;
        /// Canonical column full name, when Matched.
        String column_name;
        /// Canonical subcolumn path within the column type, empty when the whole column matched.
        String subcolumn_name;
        ColumnNodePtr column_node;
        DataTypePtr subcolumn_type;
        /// Sorted canonical full names of all matches, when Ambiguous.
        std::vector<String> candidates;
    };

    /// Resolve `name` against columns and type-level subcolumns with `standard` semantics: unquoted
    /// and backticked parts fold with no exact-spelling priority, double-quoted parts match exactly.
    StandardMatchResult tryMatchColumnOrSubcolumnStandard(const IdentifierName & name) const;

    /// Whether `name` could bind to this table by its first part; never reports ambiguity (mirrors `canBindIdentifier`).
    bool canBindIdentifierStandard(const IdentifierName & name) const;

    std::optional<SubcolumnInfo> tryGetSubcolumnInfo(std::string_view full_identifier_name) const
    {
        ensureColumnMembershipSetsArePopulated();
        for (auto [column_name, subcolumn_name] : Nested::getAllColumnAndSubcolumnPairs(full_identifier_name))
        {
            /// Use `column_names` as a fast existence check before forcing the
            /// `column_name_to_column_node` map to be built.
            if (!column_names.contains(column_name))
                continue;
            const auto & node_map = getColumnNodeMap();
            auto it = node_map.find(column_name);
            if (it == node_map.end())
                continue;
            /// The type is checked first: `tryGetColumnNode` resolves an ALIAS column, and this lookup is only a probe.
            if (auto subcolumn_type = it->second->getResultType()->tryGetSubcolumnType(subcolumn_name))
                return SubcolumnInfo{tryGetColumnNode(column_name), subcolumn_name, subcolumn_type};
        }

        return std::nullopt;
    }

private:
    void ensureFoldedColumnIndexIsPopulated() const;

    mutable std::optional<ColumnNameToColumnNodeMap> column_name_to_column_node;
    ColumnNodeMapPopulator populate_column_node_map;
    AliasColumnResolver resolve_alias_column;
    /// Names of ALIAS columns, which were not requested from this object yet.
    mutable std::unordered_set<std::string, StringTransparentHash, std::equal_to<>> unresolved_alias_columns;

    /// Index for `standard` matching, built once on the first standard-mode lookup.
    /// Folded full column name -> sorted canonical full names.
    mutable std::map<String, std::vector<String>> folded_column_names;
    /// Folded `Identifier(name).at(0)` of every column name, for binding checks.
    mutable std::unordered_set<String> folded_column_first_parts;
    mutable bool folded_column_index_populated = false;
};

}
