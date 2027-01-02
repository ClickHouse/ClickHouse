#pragma once

#include <Storages/IStorage.h>
#include <Storages/KDB/KDBFile.h>
#include <Storages/KDB/KDBTable.h>


namespace DB
{

struct KDBSettings;

/** Reads and writes the tables of kdb+ databases, in the files as kdb+ keeps them:
  * splayed tables (a directory with a file per column), tables of partitioned and segmented databases,
  * and, for reading, flat tables (a file with a serialized table).
  * The files are read and written by ClickHouse itself: kdb+ is not needed.
  */
class StorageKDB final : public IStorage
{
public:
    struct Configuration
    {
        /// The directory of a splayed table or the file of a flat table; if `table_name` is set, the directory of a database.
        String path;
        String table_name;
        KDB::PathPolicy policy;
        /// How to compress the files of columns that an `INSERT` creates.
        KDB::CompressionParams compression;
        /// What the table is partitioned by, if the query that creates it or inserts into it tells that with `PARTITION BY`.
        std::optional<KDB::PartitionKind> requested_partition_kind;
        /// See `ColumnReader::read`.
        UInt64 max_repeated_objects_size = 0;
    };

    StorageKDB(
        const StorageID & table_id_,
        const Configuration & configuration_,
        const ColumnsDescription & columns_,
        const ConstraintsDescription & constraints_,
        const String & comment,
        const ASTPtr & partition_by,
        const ASTPtr & order_by,
        ContextPtr context);

    [[nodiscard]] std::string getName() const override { return "KDB"; }

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    SinkToStoragePtr write(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr context, bool async_insert) override;

    [[nodiscard]] bool supportsPartitionBy() const override { return true; }

    /// The files of a table are in a directory of the server, and nothing replicates them: another replica of a `Replicated`
    /// database has other files there, or none. So such a database does not take the table
    /// if `database_replicated_allow_only_replicated_engine` is set. It is not `storesDataOnDisk`: the files are not
    /// in the directory of the table in the server, and they are not removed or moved with the table.
    [[nodiscard]] bool hasUnreplicatedTableDataOnDisk() const override { return true; }

    /// The sources of a query calculate `PREWHERE` and the filter of a row policy, and read the other columns
    /// only for the rows that pass.
    [[nodiscard]] bool supportsPrewhere() const override { return true; }

    /// What a row of the columns takes in the files, told by the types of the columns: nothing is read for it.
    /// The sizes are only compared with each other, to choose the conditions of `WHERE` that are calculated
    /// as `PREWHERE` and the order of them.
    [[nodiscard]] ColumnSizeByName getColumnSizes(const Names & columns, bool calculate_subcolumn_sizes) const override;

    /// A query that takes no column of the table reads the column that takes the least, to count the rows.
    /// In a partitioned table it is the column of the partitions: its values are the names of the directories,
    /// and no file is read for it. So for such a table this tells the same sizes for all columns, and nothing for that one.
    /// The table is looked for, as a query does. Nothing is told for another table: the type of a column is all that is known.
    [[nodiscard]] ColumnSizeByName getColumnSizes() const override;

    /// The sizes of the columns of the table are not known without looking at every partition, and what is told above
    /// is not them: `system.columns` gets nothing, and the files are not looked for.
    [[nodiscard]] std::optional<ColumnSizeByName> tryGetColumnSizes(const ContextPtr &) const override { return ColumnSizeByName{}; }

    /// The number of the rows of a table is the number of the rows of its first column in every partition,
    /// and the file of a column tells it without its rows being read: it is what a query that reads the table takes
    /// for the number of the rows as well. Nothing is told for a table in one file, which has to be loaded for that.
    std::optional<UInt64> totalRows(ContextPtr query_context) const override;

    /// `count()` over the whole table takes the number of the rows from `totalRows`, so it reads no column.
    /// Otherwise the query would read a column of the table only to count its rows. If `totalRows` tells nothing,
    /// the table is read as for any other query.
    [[nodiscard]] bool supportsTrivialCountOptimization(const StorageSnapshotPtr &, ContextPtr) const override { return true; }

    /// Makes the configuration out of the arguments of the table engine or of the table function: `path[, table]`.
    static Configuration getConfiguration(ASTs & args, const KDBSettings & settings, ContextPtr context);

    /// A column of lists that are all empty can hold lists of anything. It is a column of strings then, unless there is `hint`:
    /// the columns of a query that inserts into the table. They go to the columns of the table by position.
    static ColumnsDescription getTableStructureFromData(
        const Configuration & configuration, ContextPtr context, const ColumnsDescription & hint = {});

    /// The kind of the partitions that `PARTITION BY` tells: it is the name of the column of the partitions.
    static std::optional<KDB::PartitionKind> parsePartitionBy(const ASTPtr & partition_by);

    /// Finds the table for a query that reads it. The file `par.txt` of a database can list segments in an object storage:
    /// they are read with the rights of `context`, and it is checked that the query is allowed to read from there.
    static KDB::TableLocation locateTable(const Configuration & configuration, const ContextPtr & context);

    /// Finds the table for an `INSERT`. A database with a segment in an object storage is refused: it is only read.
    static KDB::TableLocation locateTableForInsert(const Configuration & configuration);

    /// Checks what a new table with `PARTITION BY` has to have whatever files there are:
    /// the name of the table in the database and the column of the partitions.
    /// Checks the key of a new table with `ORDER BY`: its columns have an order in the files.
    /// Checks the columns of a new table over files that exist: the files have columns with these names.
    void checkDefinitionOfNewTable(ContextPtr context) const;

private:
    Configuration configuration;
};

}
