#pragma once

#include <IO/Operators.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/Identifier.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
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

    /// The keys of the column name index and of the column node map are lower-cased (ASCII).
    /// Needed because these are filled lazily inside this struct, after `initializeTableExpressionData` returned.
    bool lower_case_column_keys = false;

    /// Columns whose names differ only in case, by their common lower-cased name. Such a name has no entry in the node map.
    mutable UnorderedMapWithMemoryTracking<std::string, VectorWithMemoryTracking<ColumnNodePtr>, StringTransparentHash, std::equal_to<>> ambiguous_columns;

    /// Returns the `name -> ColumnNode` map of all columns, building the nodes that were not requested yet.
    /// The expressions of ALIAS columns in this map may be not resolved yet, so use it only for
    /// the names and the types of the columns, and use `tryGetColumnNode` to get a column for a query.
    const ColumnNameToColumnNodeMap & getColumnNodeMap() const;

    /// Returns the column with the given name, or nullptr if there is no such column.
    /// The node of a table column is built, and the expression of an ALIAS column is resolved, on the first request
    /// of that column, because a table can have thousands of columns (e.g. `system.metric_log`) while a query uses a few.
    ColumnNodePtr tryGetColumnNode(std::string_view column_name) const;

    /// Takes a key, as `tryGetColumnNode` does. True also for a key of columns that differ only in case.
    bool hasColumn(std::string_view column_name) const;

    bool isSubcolumnName(std::string_view column_name) const;

    /// For a table or a table function: the source of the column nodes, and the resolver of ALIAS column expressions.
    using AliasColumnResolver = std::function<void(const ColumnNodePtr &)>;
    void setTableColumnsSource(TableExpressionNodePtr column_source_, StorageSnapshotPtr storage_snapshot_, AliasColumnResolver alias_column_resolver);

    /// Eagerly emplace an empty map and return a mutable reference for callers that fill
    /// it inline (used for subquery / union projection lists, which are typically small).
    ColumnNameToColumnNodeMap & emplaceColumnNodeMap() const;

    /// Adds a column to `node_map` by its name, or by its lower-cased name with `lower_case_column_keys`.
    void addColumnNode(ColumnNameToColumnNodeMap & node_map, ColumnNodePtr column_node) const;

    /// The column with exactly this name: `tryGetColumnNode` takes a key, which is lower-cased with `lower_case_column_keys`.
    ColumnNodePtr tryGetColumnNodeByRealName(const std::string & column_name) const;

    /// The columns that differ only in case from the others with this key, or nullptr.
    const VectorWithMemoryTracking<ColumnNodePtr> * tryGetAmbiguousColumns(std::string_view key) const;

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
    ColumnNodePtr buildColumnNode(const NameAndTypePair & column) const;
    /// Resolves the expression of an ALIAS column on its first request.
    void resolveAliasColumnIfNeeded(const ColumnNodePtr & column_node) const;

    /// The position of the first column with this key in `column_names_and_types`.
    mutable UnorderedMapWithMemoryTracking<std::string, size_t, StringTransparentHash, std::equal_to<>> column_name_to_position;
    /// `Identifier(key).at(0)` of the column keys with a dot; for a key without a dot it is the key, which `hasColumn` answers.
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
