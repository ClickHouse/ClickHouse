#pragma once

#include <Core/Block.h>
#include <Core/Names.h>
#include <Storages/KDB/KDBColumnReader.h>
#include <Storages/KDB/KDBTypes.h>

#include <functional>


namespace DB::KDB
{

/// Which paths can be used. In the server, only the ones inside of `user_files_path`.
struct PathPolicy
{
    bool restricted = false;
    /// The directory that `user_files_path` is, with the symbolic links followed. The relative paths are from it.
    String user_files_path;
    /// `user_files_path` as it is in the configuration. It can be a symbolic link, or can go through one,
    /// and then it is another path to the same directory: a path of a query can be written through it as well.
    String configured_user_files_path;

    void check(const String & path) const;
};

/// How a table is kept.
enum class TableForm : uint8_t
{
    /// A file with a serialized table. It can only be read.
    Flat,
    /// A directory with a file per column and the file `.d` with the names of the columns.
    Splayed,
    /// A splayed table in every partition: a directory of the database that is named by a date, a month, a year or a number.
    Partitioned,
};

struct TablePart
{
    /// The directory of a splayed table: a directory of the local file system, or a URL in an object storage.
    String path;
    /// What the name of the partition means. See `tryParsePartitionName`.
    Int64 partition_value = 0;
    /// Where the directory is.
    FilesPtr files = getLocalFiles();
};

struct TableLocation
{
    bool exists = false;
    TableForm form = TableForm::Splayed;
    /// The directory of the database. The lists of symbols are there.
    String root;
    /// The name of the table in a partitioned database.
    String table_name;
    PartitionKind partition_kind = PartitionKind::Date;
    /// The kind of the partitions that the database has, of this table or of the other ones.
    std::optional<PartitionKind> database_partition_kind;
    /// One part for a splayed table; the partitions, ordered by value, for a partitioned one.
    VectorWithMemoryTracking<TablePart> parts;
    /// The directories that have partitions: the directory of the database or, for a segmented database, what its file `par.txt` lists.
    /// A segment can be a URL in an object storage.
    Strings segments;
    /// True if a segment is not a directory of the local file system. The partitions of such a segment are only read,
    /// and what tells if a partition has the table is looked at when the partition is read: see `IFiles::isLocal`.
    bool has_remote_segments = false;
    /// The file of a flat table; the directory of a splayed table, also if it does not exist yet.
    String path;

    /// The name of the column of the partitions of a partitioned table that has files, and nothing for another table.
    /// See `readColumnNames`.
    [[nodiscard]] String getColumnOfPartitions() const
    {
        return form == TableForm::Partitioned ? String(partitionColumnName(partition_kind)) : String();
    }
};

/** Finds a table.
  * Without `table_name`, `path` is the directory of a splayed table or the file of a flat table.
  * With `table_name`, `path` is the directory of a database, and the table is, in the order of search,
  * a flat table, a splayed table or a table in the partitions of the database.
  * `requested_partition_kind` is what the query tells with `PARTITION BY`, if it does. It decides where the names
  * of the partitions do not: a name of four digits is a year for kdb+, and it is a number as well.
  * A partition has the table if the directory of the table has the file with the names of its columns.
  * `path` is a path of the local file system. The file `par.txt` of a database can list segments that are URLs:
  * `remote_files_factory` makes the place of the files of such a segment, or throws if the query cannot read it.
  * The partitions of such a segment are in the result without a look at their files, except the latest partition
  * of the table, which tells its columns: see `hasTable`.
  */
TableLocation locateTable(
    const String & path,
    const String & table_name,
    const PathPolicy & policy,
    std::optional<PartitionKind> requested_partition_kind,
    const RemoteFilesFactory & remote_files_factory);

/// What `locateTable` is given for an `INSERT`: a database with a segment in an object storage is only read. It throws.
FilesPtr refuseSegmentInObjectStorage(const String & url);

/// True if the partition has the table: its directory has the file with the names of its columns.
/// It is known for a partition of the local file system, and it is asked here for another one.
bool hasTable(const TablePart & part);

/// The directory for a partition that a partitioned table does not have yet.
/// In a segmented database, the partitions are spread over the segments by the remainder of their value, like `.Q.par` does.
String getPathForNewPartition(const TableLocation & location, Int64 partition_value);

/// Reads the names of columns of a splayed table from its file `.d`.
/// `column_of_partitions` is the name of the column of the partitions if the table is in a partition of a partitioned table,
/// and it is empty for another table. This column is not a file: its values are the names of the directories of the partitions.
/// If the file lists a column with this name, that column is not a column of the table, and it is not in the result:
/// the queries do not read its file, and it does not tell the number of the rows of the table.
Names readColumnNames(const IFiles & files, const String & table_path, const String & column_of_partitions);

/// Tells that the files of these columns of a splayed table are going to be opened, and that the rows
/// of `columns_with_rows` are going to be read: see `IFiles::prefetch`.
void prefetchColumnFiles(const IFiles & files, const String & table_path, const Names & columns, const Names & columns_with_rows);

struct TableColumn
{
    String name;
    ColumnKind kind;
    /// False for a column of lists that are all empty: its files do not tell what the lists are made of.
    bool kind_is_told = true;
};
using TableColumns = VectorWithMemoryTracking<TableColumn>;

/// What the columns of a splayed table hold. See `readColumnNames` about `column_of_partitions`.
/// With `only`, what these columns of the table hold: the files of its other columns are not looked at, so a column
/// that cannot be read does not matter. A name of `only` that is not a column of the table is not in the result.
TableColumns readSplayedTableColumns(
    const FilesPtr & files, const String & table_path, const String & root, SymbolDomainCache & domains, const String & column_of_partitions,
    const Names * only = nullptr);

/// The number of rows of a splayed table: of the first of its columns. What the column holds does not matter.
/// See `readColumnNames` about `column_of_partitions`.
UInt64 countSplayedTableRows(const IFiles & files, const String & table_path, const String & column_of_partitions);

/// A flat table in memory. The columns have the types `getDataType(kind, true)`.
struct FlatTable
{
    TableColumns columns;
    /// Nothing in place of the columns that are not loaded.
    Columns data;
    UInt64 rows = 0;
};

/// `get_request` tells what is needed of a column and what to read it as, if its content does not tell that.
/// A column that nothing is needed of is only listed: its kind is not set, and it does not matter if it can be read.
struct FlatColumnRequest
{
    /// What the column holds.
    bool kind_needed = false;
    /// The column itself, and what it holds.
    bool needed = false;
    std::optional<ColumnKind> hint;
};
FlatTable readFlatTable(const String & path, const std::function<FlatColumnRequest(const String &)> & get_request);

}
