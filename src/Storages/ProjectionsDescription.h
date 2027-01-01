#pragma once

#include <Core/Types.h>
#include <Databases/LoadingStrictnessLevel.h>
#include <Interpreters/AggregateDescription.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/IStorage_fwd.h>
#include <Storages/MergeTree/ProjectionIndex/IProjectionIndex.h>
#include <Storages/VirtualColumnsDescription.h>
#include <Common/PODArray_fwd.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <memory>
#include <vector>

namespace DB
{

class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;

struct StorageInMemoryMetadata;
using StorageMetadataPtr = std::shared_ptr<const StorageInMemoryMetadata>;

using IColumnPermutation = PaddedPODArray<size_t>;

struct KeyDescription;

class ASTProjectionSelectQuery;

struct MergeTreeSettings;

/// Description of projections for Storage
struct ProjectionDescription
{
    enum class Type : uint8_t
    {
        Normal,
        Aggregate,
    };

    static constexpr const char * MINMAX_COUNT_PROJECTION_NAME = "_minmax_count_projection";

    /// Definition AST of projection
    ASTPtr definition_ast;

    /// Subquery AST for projection calculation
    ASTPtr query_ast;

    /// Projection name
    String name;

    /// Projection type (normal, aggregate, etc.)
    Type type = Type::Normal;

    /// Whether the first column of `required_columns` is read only to count the rows, when the query reads no column
    /// of the table (`SELECT count()`). The stored data does not depend on this column.
    /// A flag instead of the name of the column, so that the description (and `StorageInMemoryMetadata`, which holds one)
    /// does not grow: it fits in the padding after `type`.
    bool first_required_column_read_only_to_count_rows = false;

    /// Columns which are required for query_ast.
    Names required_columns;

    [[nodiscard]] Names getRequiredColumns() const { return required_columns; }

    /// Whether `column_name` is the column of `required_columns` which is read only to count the rows.
    [[nodiscard]] bool isColumnReadOnlyToCountRows(const String & column_name) const
    {
        return first_required_column_read_only_to_count_rows && !required_columns.empty() && required_columns.front() == column_name;
    }

    /// For a function of the query of an aggregate projection (by its column name): the physical column `c` of each
    /// argument which is `isNull(c)` or `isNotNull(c)` for a `c` that is not nullable in `columns`, and an empty
    /// string for every other argument. The analysis of a query folds such an argument into a constant.
    using NullCheckArguments = UnorderedMapWithMemoryTracking<String, Names>;
    [[nodiscard]] static NullCheckArguments getNullCheckArguments(const ASTPtr & query_ast, const ColumnsDescription & columns);

    /// If the projection has a column of `getNullCheckArguments`: each column of `required_columns` (except
    /// the column read only to count the rows) with the name of its type in the columns of the table the projection was
    /// analyzed with, otherwise empty. Sorted by name. A query whose null check over such a column is folded into
    /// a constant can read the states only if they were computed while the column was not nullable, so every projection
    /// part records these types when it is written (see `IMergeTreeDataPart::getSourceColumnTypes`). The types of the
    /// other source columns are recorded too, because the analysis folds other expressions by their types as well
    /// (`ifNull(v, 10)` into `v` for a non-nullable `v`, or for a non-nullable element of a `Tuple`), and the states of
    /// a part computed from another type of `v` (e.g. its default, if the part was written before `v` was added, so that
    /// a type mutation does not rewrite it) do not match the matched expression. Empty for almost every projection.
    NameToNameVector source_column_types;

    /// Stored columns that are expressions, not columns of the table. An expression can have the name of a column of the table.
    NameSet stored_expressions;

    /// Sample block with projection columns. (NOTE: columns in block are empty, but not nullptr)
    Block sample_block;

    Block sample_block_for_keys;

    StorageMetadataPtr metadata;

    size_t key_size = 0;

    /// If a primary key expression is used in the minmax_count projection, store the name of max expression.
    String primary_key_max_column_name;

    /// Stores partition value indices of partition value row. It's needed because identical
    /// partition columns will appear only once in projection block, but every column will have a
    /// value in the partition value row. This vector holds the biggest value index of give
    /// partition columns.
    std::vector<size_t> partition_value_indices;

    bool with_parent_part_offset = false;
    bool with_block_number = false;
    bool with_block_offset = false;

    /// If not null, this projection is treated as a specialized index. It triggers specific calculation and application
    /// logic during query execution to optimize data access paths.
    ProjectionIndexPtr index;

    /// Optional SETTINGS overrides for the projection.
    SettingsChanges settings_changes;

    /// Cache whether index_granularity or index_granularity_bytes is overridden to avoid re-scanning the changes list
    /// during data writing.
    bool has_index_granularity_overrides = false;

    /// WHERE clause AST for filtered projections (Issue #74234).
    /// When set, only rows matching this predicate are materialized into the projection.
    /// The optimizer will use a projection only if the query's WHERE implies this condition.
    ASTPtr where_clause_ast;

    /// Parse projection from definition AST
    static ProjectionDescription getProjectionFromAST(
        const ASTPtr & definition_ast,
        const ColumnsDescription & columns,
        const KeyDescription * partition_key,
        const ContextPtr & query_context,
        LoadingStrictnessLevel mode = LoadingStrictnessLevel::ATTACH);

    static void fillProjectionDescriptionByQuery(
        ProjectionDescription & result,
        const ASTProjectionSelectQuery & query,
        const ColumnsDescription & columns,
        const KeyDescription * partition_key,
        const ContextPtr & query_context,
        const MergeTreeSettings & projection_settings,
        bool check_settings_of_query = false);

    static ProjectionDescription getMinMaxCountProjection(
        const ColumnsDescription & columns,
        const ASTPtr & partition_columns,
        const Names & minmax_columns,
        const KeyDescription & primary_key,
        const KeyDescription & sorting_key,
        const KeyDescription * partition_key,
        const ContextPtr & query_context);

    ProjectionDescription() = default;

    /// We need custom copy constructors because we don't want
    /// unintentionally share AST variables and modify them.
    ProjectionDescription(const ProjectionDescription & other) = delete;
    ProjectionDescription(ProjectionDescription && other) = default;
    ProjectionDescription & operator=(const ProjectionDescription & other) = delete;
    ProjectionDescription & operator=(ProjectionDescription && other) = default;

    [[nodiscard]] ProjectionDescription clone() const;

    bool operator==(const ProjectionDescription & other) const;
    bool operator!=(const ProjectionDescription & other) const { return !(*this == other); }

    [[nodiscard]] bool isPrimaryKeyColumnPossiblyWrappedInFunctions(const ASTPtr & node) const;

    /// Whether the projection provides the column `column_name` of the table with columns `table_columns`, either stored
    /// or as a virtual column. A name that the table declares as a column in its own right (such as `a.size0` next
    /// to an `Array` column `a`) is provided only by a projection column of that exact name, never by a same-named
    /// subcolumn of another projection column, and a subcolumn of a table column only by the same subcolumn of the
    /// same projection column, never by a same-named path of another column (`a.x.y` with a column `a.x` next
    /// to a `JSON` column `a`).
    [[nodiscard]] bool providesColumn(const String & column_name, const ColumnsDescription & table_columns) const;

    /**
     * @brief Calculates the projection result for a given input block.
     *
     * @param block The input block used to evaluate the projection.
     * @param starting_offset The absolute starting row index of the current `block` within the
     *        source data part. It is used to calculate the value of the virtual `_part_offset`
     *        column (i.e., `_part_offset = starting_offset + row_index`). This column is
     *        essential for mapping projection rows back to their original positions in the
     *        parent part during merge or mutation.
     * @param table_metadata The metadata of the table. The projection query is resolved against its columns.
     * @param context The query context. A copy will be made internally with adjusted settings.
     * @param perm_ptr Optional pointer to a permutation vector. If provided, it is used to map
     *        the output rows back to their original order in the parent block. This is necessary
     *        when generating the `_part_offset` column, which acts as `_parent_part_offset` in
     *        the projection index and reflects the position of each row in the parent part.
     *
     * @return The resulting block after executing the projection query.
     */
    Block calculate(
        const Block & block,
        UInt64 starting_offset,
        const StorageInMemoryMetadata & table_metadata,
        ContextPtr context,
        const IColumnPermutation * perm_ptr = nullptr) const;

    /// Same as but ignores additional index-specific metadata or structures.
    /// Only the query AST is used to compute the output block.
    Block calculateByQuery(
        const Block & block,
        UInt64 starting_offset,
        const StorageInMemoryMetadata & table_metadata,
        ContextPtr context,
        const IColumnPermutation * perm_ptr = nullptr) const;

    /// the table that `query_ast` is resolved against after the description: all the columns of the table, because a matcher can name any of them
    /// it is not kept in the description, because each table has at least one projection
    [[nodiscard]] StoragePtr createQuerySource(const StorageInMemoryMetadata & table_metadata) const;

    struct KeyAndWhere
    {
        ASTPtr key;
        ASTPtr where;
    };

    /// The sorting key and the `WHERE` that `query_ast` has over the columns of `table_metadata`. A constant that the analyzer
    /// folded, such as `now64`, is the expression it comes from, so the result depends only on the columns.
    [[nodiscard]] KeyAndWhere getKeyAndWhere(const StorageInMemoryMetadata & table_metadata, const ContextPtr & context) const;

    /// Inserts into `to` the column `name` that a projection requires, taken from `block` of columns of the table
    /// described by `columns`. A subcolumn (`j.a`) is taken from the storage column that `columns` resolves it to,
    /// when the block has it: a block of a mutation can also hold a `j.a` read from the source part with the old
    /// value, and a lookup by name alone can pick another column (the `JSON` path `b.x` of `a` for `a.b.x` of `a.b`).
    /// Otherwise the column is taken by its exact name, if the block has it.
    static void insertRequiredColumn(Block & to, const Block & block, const String & name, const ColumnsDescription & columns);

    [[nodiscard]] String getDirectoryName() const { return name + ".proj"; }
};

using ProjectionDescriptionRawPtr = const ProjectionDescription *;

/// All projections in storage
struct ProjectionsDescription : public IHints<>
{
    ProjectionsDescription() = default;
    ProjectionsDescription(ProjectionsDescription && other) = default;
    ProjectionsDescription & operator=(ProjectionsDescription && other) = default;

    [[nodiscard]] ProjectionsDescription clone() const;

    /// Convert description to string
    [[nodiscard]] String toString() const;
    /// Parse description from string
    static ProjectionsDescription parse(
        const String & str,
        const ColumnsDescription & columns,
        const KeyDescription * parent_partition_key,
        const ContextPtr & query_context);

    bool operator==(const ProjectionsDescription & other) const { return projections == other.projections; }
    bool operator!=(const ProjectionsDescription & other) const { return !(*this == other); }

    [[nodiscard]] auto begin() const { return projections.begin(); }
    [[nodiscard]] auto end() const { return projections.end(); }

    [[nodiscard]] size_t size() const { return projections.size(); }
    [[nodiscard]] bool empty() const { return projections.empty(); }

    [[nodiscard]] bool has(const String & projection_name) const;
    [[nodiscard]] const ProjectionDescription & get(const String & projection_name) const;

    void
    add(ProjectionDescription && projection, const String & after_projection = String(), bool first = false, bool if_not_exists = false);
    void remove(const String & projection_name, bool if_exists);

    /// Replace an existing projection in place, keeping its position (for `ALTER TABLE ... MODIFY PROJECTION`).
    void replace(ProjectionDescription && projection);

    [[nodiscard]] VectorWithMemoryTracking<String> getAllRegisteredNames() const override;

    /// Declarations that could not be analyzed when the table was loaded at server startup. They are kept
    /// verbatim so that a rewrite of the CREATE query still contains them, and are deliberately absent from the
    /// accessors above: a consumer that needs an analyzed `ProjectionDescription` cannot reach one.
    void addUnavailable(ASTPtr definition_ast);
    [[nodiscard]] const ASTs & getUnavailableDefinitions() const { return unavailable; }
    [[nodiscard]] Names getUnavailableNames() const;
    [[nodiscard]] bool hasUnavailable() const { return !unavailable.empty(); }

private:
    /// Keep the sequence of columns and allow to lookup by name.
    using Container = std::list<ProjectionDescription>;
    using Map = std::unordered_map<std::string, Container::iterator>;

    Container projections;
    Map map;
    ASTs unavailable;
};

}
