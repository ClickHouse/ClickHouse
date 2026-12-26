#pragma once

#include <Common/Arena.h>
#include <Common/HashTable/HashMap.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Core/Block.h>
#include <Core/NamesAndTypes.h>
#include <Storages/KDB/KDBFile.h>
#include <Storages/KDB/KDBFormat.h>
#include <Storages/KDB/KDBTable.h>

#include <base/StringViewHash.h>

#include <filesystem>


namespace DB::KDB
{

/** A list of symbols in a file, for writing: tells the numbers of symbols and appends the new ones to the file.
  * It is the file `sym` of a database, which the enumerated columns refer to,
  * or the file of the symbols of the objects of a column (with `##` appended to the name of the column).
  */
class SymbolsFileWriter
{
public:
    /// `shared_` tells that it is a list of the database: the columns of many tables refer to it, and so do other programs.
    SymbolsFileWriter(const String & path_, bool shared_);

    /// Sets `positions` to the numbers of the names in the list. The names that the list does not have
    /// are appended to the file at once, under a lock on the file, as kdb+ does it.
    void enumerate(const VectorWithMemoryTracking<std::string_view> & names, PODArray<UInt64> & positions);

    /// The file was created or got names for rows that are not written yet.
    [[nodiscard]] bool hasChanges() const { return created_file || size_before_changes.has_value(); }
    /// The rows that the file was changed for are written.
    void keepChanges();
    /// The rows that the file was changed for are not going to be written.
    /// A file of the symbols of a column is brought back as the other files of the column are: it is removed
    /// if it was created, and cut back to what it was otherwise, unless it has more than this writer has put there.
    /// A list of the database stays as it is, with the new names that no row of this writer refers to, and it stays
    /// if this writer has created it as well: such a list only grows, because other programs can refer to its names
    /// as soon as they are in the file, and they can do that without adding names of their own.
    /// The writer cannot be used after that.
    void undoChanges();

    /// The name that the list has at the position, among the names that this writer has seen. Nothing, if there is no such one.
    [[nodiscard]] std::optional<std::string_view> tryGetName(UInt64 position) const;

private:
    void indexLoadedNames();

    String path;
    bool shared = false;
    /// The file is known to exist: an enumeration refers to it also when it has no values.
    bool file_exists = false;
    /// The file had nothing before this writer: it was created here, for rows that are not written yet.
    bool created_file = false;
    /// The size of the file before the first of the names that were added for rows that are not written yet.
    std::optional<UInt64> size_before_changes;
    /// The size of the file after the last time this writer wrote to it.
    UInt64 size_after_changes = 0;
    SymbolDomain domain;
    Arena arena;
    HashMapWithSavedHash<std::string_view, UInt64, StringViewHash> positions_by_name;
    size_t indexed_names = 0;
};


/// The files of one column that take part in an `INSERT`.
struct ColumnFiles
{
    /// In the order of writing: the file of the column itself is the last one.
    VectorWithMemoryTracking<std::unique_ptr<FileWriter>> files;

    /// How the last row that the column had compares to the first of the new rows, in the order of kdb+: negative if it is before,
    /// positive if it is after, zero if they are the same. It is found for a column that has rows and gets rows,
    /// if it is in the key of the table or has the attribute `s#`.
    std::optional<int> last_row_vs_new_rows;

    void finish();
    void undo();
};


/// Throws if what the table is told to be partitioned by (`PARTITION BY`) is not what its files tell,
/// or, for a table that does not exist yet, not what the partitions of its database tell.
/// A table with another column of partitions than its files have could be neither read nor written.
void checkRequestedPartitionKind(const TableLocation & location, PartitionKind requested_partition_kind);

/// How the table that an `INSERT` writes to is partitioned: as it is, if it exists, or as it is requested to be, if it is going to be created.
/// Nothing, if it is not partitioned. Throws if the table cannot be written to or is not what is requested.
std::optional<PartitionKind> getPartitionKindForInsert(
    const TableLocation & location, const String & table_name, std::optional<PartitionKind> requested_partition_kind);


/// What an `INSERT` requires of the columns of a table that it creates, whatever its rows are: the name of a column is
/// a file name, kdb+ has a type for its values, and a table with symbols does not have the name of the list of the symbols.
/// A `CREATE TABLE` query checks it for a table without files, so that a table that no `INSERT` can write is not created.
void checkColumnsOfNewTable(const NamesAndTypesList & columns, const String & table_path);

/// What an `INSERT` requires of the directory where it creates a table: it does not exist, or it has nothing
/// and is not a symbolic link, and what exists on the way to it is a directory.
/// A `CREATE TABLE` query checks it as well, for a table that is not partitioned: the directories of a partitioned table
/// are in its partitions, and the rows of an `INSERT` tell which of them are created.
void checkDirectoryForNewTable(const String & table_path);

/// The part of it that does not depend on the rows: what exists on the way to `path` is a directory.
/// A `CREATE TABLE` query checks it for the directory of the database of a partitioned table.
void checkPlaceForNewDirectories(const String & path);


/// Appends blocks to a splayed or a partitioned table. Creates the table and the partitions that do not exist.
class TableWriter
{
public:
    /// `path`, `table_name` and `requested_partition_kind` are what `locateTable` takes.
    /// `partition_kind` is what `getPartitionKindForInsert` told when the `INSERT` started. It is set if the table is partitioned:
    /// the block has the column of the partition then.
    /// `sorting_key` is the columns that the rows of the table, or of every partition of it, are in the order of, if there are such:
    /// the rows of a block are sorted by them, and they are appended only if they are not before the rows that the table has.
    TableWriter(
        const String & path_,
        const String & table_name_,
        std::optional<PartitionKind> requested_partition_kind_,
        std::optional<PartitionKind> partition_kind_,
        const Block & header_,
        const Names & sorting_key_,
        const CompressionParams & compression_,
        const PathPolicy & policy_);

    void write(const Block & block);

    /// Called when there is nothing more to write. If nothing was written, and the table does not exist and is not partitioned,
    /// creates the table without rows, so that an `INSERT` always leaves a table.
    void finish();

private:
    /// Finds the table again: another `INSERT` could create it, or its partitions, or the partitions of another table
    /// of the database, since this one started or wrote its previous block. Called when the inserts of the server are locked,
    /// so what is found is what the block is checked against and written to.
    void refreshLocation();

    /// The rows of a block that go to one table: a splayed table, or the table in one partition.
    struct TableAppend
    {
        /// Where the files of the table are written. For a new table it is a directory next to the place of the table,
        /// with another name: see `table_directory`.
        std::filesystem::path directory;
        bool is_new_table = false;
        /// The place of a new table: `directory` gets this name when the table is complete.
        std::filesystem::path table_directory;
        /// There was an empty directory in the place of the new table.
        bool replaces_empty_directory = false;
        /// The list of the columns of the new table is written, in the directory where the table is written.
        bool has_columns_file = false;
        /// The new table is in its place, so it is seen.
        bool is_published = false;
        Names names;
        /// The directories that this `INSERT` created for a new table, in the order of creation: down to the directory
        /// where the table is written.
        VectorWithMemoryTracking<std::filesystem::path> created_directories;
        VectorWithMemoryTracking<std::unique_ptr<ColumnFiles>> columns;
    };

    /// Appends the rows of the blocks to the tables in the directories: to all of them or to none.
    /// A block of a partitioned table has rows of many partitions. If the rows of one of them cannot be written,
    /// the other partitions do not get their rows either, and what the block has created is removed.
    void appendToTables(const VectorWithMemoryTracking<String> & table_paths, const VectorWithMemoryTracking<Block> & blocks);

    /// Makes what the files of the table get out of the rows of the block, and keeps it in memory.
    /// Everything that can be wrong with the rows is found here, before the rows get to the files.
    void prepareAppend(TableAppend & append, const String & table_path, const Block & block);
    /// Writes the rows to the files. A new table gets the list of its columns.
    void finishAppend(TableAppend & append);
    /// Brings the files of the table back to what they were, also after `finishAppend`.
    void undoAppend(TableAppend & append);

    /// The rows of the block in the order of the key of the table, as kdb+ orders the values that the files get.
    /// The rows that are the same in the key stay in the order of the block.
    Block sortRowsByKey(const Block & block, const String & table_path, bool is_new_table);

    /// `key_position` is the place of the column in the key of the table, if it is there.
    /// The first column of the key gets the attribute `s#` when its file is created: its values do not decrease.
    std::unique_ptr<ColumnFiles> appendColumn(
        const String & column_path, const ColumnWithTypeAndName & column, UInt64 old_rows, bool is_new_table, std::optional<size_t> key_position);

    /// `like` is the file of the column in the latest partition of the table, if the column is created for a new partition:
    /// the new file refers to the same list of symbols and is in the same format.
    /// With `set_sorted`, the file gets the attribute `s#` if its values do not decrease.
    std::unique_ptr<ColumnFiles> createColumn(
        const String & column_path, const ColumnKind & kind, const ColumnWithTypeAndName & column, bool replace, const ColumnFileInfo * like,
        bool set_sorted);

    /// For a column of the key, the last row of the file is compared to the first of the new ones: see `ColumnFiles`.
    /// The first column of the key tells by itself that the new rows are before the last one, and the file is not touched then.
    void appendValuesColumn(
        ColumnFiles & files, const String & column_path, const ColumnFileInfo & info, const ColumnWithTypeAndName & column,
        std::optional<size_t> key_position);
    void appendEnumColumn(
        ColumnFiles & files, const String & column_path, const ColumnFileInfo & info, const ColumnWithTypeAndName & column,
        std::optional<size_t> key_position);
    [[noreturn]] void throwRowsAreBeforeLastRow(const String & table_path, const String & column_name) const;
    void appendNestedColumn(ColumnFiles & files, const String & column_path, const ColumnFileInfo & info, const ColumnWithTypeAndName & column);
    void appendAnyMapColumn(ColumnFiles & files, const String & column_path, const ColumnFileInfo & info, const ColumnWithTypeAndName & column);

    /// Fills `data` with the indices of the symbols of the rows, of `index_size` bytes each.
    /// `domain_is_in_use` tells that the table has rows with the symbols of the list, so the list has to be there.
    /// Returns the writer of the list: it has the names of the symbols.
    SymbolsFileWriter & serializeEnum(
        const ColumnWithTypeAndName & column, const String & domain_name, size_t index_size, bool domain_is_in_use, PODArray<char> & data);

    /// What a column that a new directory gets is written as.
    ColumnKind getKindForNewColumn(const ColumnWithTypeAndName & column);
    /// The file of the column in the latest partition, if its format tells something for a new one. Otherwise nullptr.
    const ColumnFileInfo * getFormatForNewColumn(const String & name);

    /// Loads the columns of the last of the partitions where the table is, if it is in some.
    void loadColumnsOfExistingPartitions();

    /// A new partition of a table that is in other partitions gets the columns of the table and nothing else:
    /// throws if the columns of the block are other ones.
    void checkColumnsForNewPartition(const Block & block);

    /// `shared` tells that it is a list of the database, not the file of the symbols of a column.
    SymbolsFileWriter & getSymbolsFileWriter(const String & path, bool shared);

    /// After a block that failed: brings back the files of symbols that were changed for its rows,
    /// so that the directories are left as they were.
    void undoChangesOfSymbolsFiles();

    /// What `locateTable` takes.
    String target_path;
    String target_table_name;
    std::optional<PartitionKind> requested_partition_kind;

    TableLocation location;
    std::optional<PartitionKind> partition_kind;
    Block header;
    Names sorting_key;
    CompressionParams compression;
    PathPolicy policy;

    /// The directories of the partitions by their values.
    UnorderedMapWithMemoryTracking<Int64, String> partition_paths;
    /// The columns of the existing partitions and what they hold: the new partitions get the same.
    Names existing_names;
    UnorderedMapWithMemoryTracking<String, ColumnKind> existing_kinds;
    /// The files of the columns of the latest partition that are enumerations or are in a format of kdb+ before 3.6.
    UnorderedMapWithMemoryTracking<String, ColumnFileInfo> existing_formats;
    bool existing_columns_loaded = false;

    UnorderedMapWithMemoryTracking<String, std::unique_ptr<SymbolsFileWriter>> symbols_files;
    SymbolDomainCache domains;

    bool has_written_rows = false;
};

}
