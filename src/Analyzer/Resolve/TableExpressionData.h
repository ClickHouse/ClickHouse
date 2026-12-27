#pragma once

#include <IO/Operators.h>
#include <Core/Names.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/Identifier.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <DataTypes/NestedUtils.h>

namespace DB
{

struct StorageSnapshot;
using StorageSnapshotPtr = std::shared_ptr<StorageSnapshot>;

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
    bool should_qualify_columns = true;
    bool supports_subcolumns = false;
    NamesAndTypes column_names_and_types;
    /// Names of the ALIAS columns whose expressions are being resolved, outermost first.
    std::vector<std::string> alias_columns_in_resolution;

    /// Generated internal names of disambiguated duplicate subquery columns (e.g. `7_1`): in the column-node
    /// map so the planner addresses each duplicate distinctly, but not user-addressable.
    NameSet hidden_column_names;

    bool isHiddenColumnName(std::string_view name) const
    {
        return !hidden_column_names.empty() && hidden_column_names.contains(std::string(name));
    }

    /// Returns the `name -> ColumnNode` map of all columns, building the nodes that were not requested yet.
    /// The expressions of ALIAS columns in this map may be not resolved yet, so use it only for
    /// the names and the types of the columns, and use `tryGetColumnNode` to get a column for a query.
    const ColumnNameToColumnNodeMap & getColumnNodeMap() const;

    /// Returns the column with the given name, or nullptr if there is no such column.
    /// The node of a table column is built, and the expression of an ALIAS column is resolved, on the first request
    /// of that column, because a table can have thousands of columns (e.g. `system.metric_log`) while a query uses a few.
    ColumnNodePtr tryGetColumnNode(std::string_view column_name) const;

    /// False for a hidden column, although `tryGetColumnNode` returns it.
    bool hasColumn(std::string_view column_name) const;

    bool isSubcolumnName(std::string_view column_name) const;

    /// For a table or a table function: the source of the column nodes, and the resolver of ALIAS column expressions.
    using AliasColumnResolver = std::function<void(const ColumnNodePtr &)>;
    void setTableColumnsSource(TableExpressionNodePtr column_source_, StorageSnapshotPtr storage_snapshot_, AliasColumnResolver alias_column_resolver);

    /// Eagerly emplace an empty map and return a mutable reference for callers that fill
    /// it inline (used for subquery / union projection lists, which are typically small).
    ColumnNameToColumnNodeMap & emplaceColumnNodeMap() const;

    bool hasFullIdentifierName(IdentifierView identifier_view) const
    {
        return hasColumn(identifier_view.getFullName());
    }

    bool canBindIdentifier(IdentifierView identifier_view) const
    {
        return hasColumn(identifier_view.at(0)) || isFirstPartOfCompoundColumnName(identifier_view.at(0))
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

    std::optional<SubcolumnInfo> tryGetSubcolumnInfo(std::string_view full_identifier_name) const;

private:
    void ensureColumnIndexIsBuilt() const;
    const NameAndTypePair * tryGetColumnNameAndType(std::string_view column_name) const;
    bool isFirstPartOfCompoundColumnName(std::string_view name) const;
    ColumnNodePtr addColumnNode(const NameAndTypePair & column) const;

    /// The position of the first column with this name in `column_names_and_types`.
    mutable UnorderedMapWithMemoryTracking<std::string, size_t, StringTransparentHash, std::equal_to<>> column_name_to_position;
    /// `Identifier(name).at(0)` of the column names with a dot; for a name without a dot it is the name, which `hasColumn` answers.
    mutable UnorderedSetWithMemoryTracking<std::string, StringTransparentHash, std::equal_to<>> compound_column_name_first_parts;
    mutable bool column_index_built = false;
    mutable std::optional<UnorderedSetWithMemoryTracking<std::string, StringTransparentHash, std::equal_to<>>> subcolumn_names;

    /// Set for a table or a table function.
    TableExpressionNodePtr column_source;
    StorageSnapshotPtr storage_snapshot;

    mutable ColumnNameToColumnNodeMap column_name_to_column_node;
    mutable bool column_node_map_complete = false;
    AliasColumnResolver resolve_alias_column;
    /// Names of ALIAS columns, which were not requested from this object yet.
    mutable std::unordered_set<std::string, StringTransparentHash, std::equal_to<>> unresolved_alias_columns;
};

}
