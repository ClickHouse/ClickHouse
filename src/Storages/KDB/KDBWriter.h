#pragma once

#include <Common/Arena.h>
#include <Common/HashTable/HashMap.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Core/Block.h>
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
    explicit SymbolsFileWriter(const String & path_);

    /// Sets `positions` to the numbers of the names in the list. The names that the list does not have
    /// are appended to the file at once, under a lock on the file, as kdb+ does it.
    void enumerate(const VectorWithMemoryTracking<std::string_view> & names, PODArray<UInt64> & positions);

    /// The file had nothing before this writer: it was created here.
    [[nodiscard]] bool hasCreatedFile() const { return created_file; }

private:
    void indexLoadedNames();

    String path;
    /// The file is known to exist: an enumeration refers to it also when it has no values.
    bool file_exists = false;
    bool created_file = false;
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

    void finish();
    void undo();
};


/// How the table that an `INSERT` writes to is partitioned: as it is, if it exists, or as it is requested to be, if it is going to be created.
/// Nothing, if it is not partitioned. Throws if the table cannot be written to or is not what is requested.
std::optional<PartitionKind> getPartitionKindForInsert(
    const TableLocation & location, const String & table_name, std::optional<PartitionKind> requested_partition_kind);


/// Appends blocks to a splayed or a partitioned table. Creates the table and the partitions that do not exist.
class TableWriter
{
public:
    /// `path`, `table_name` and `requested_partition_kind` are what `locateTable` takes.
    /// `partition_kind` is what `getPartitionKindForInsert` told when the `INSERT` started. It is set if the table is partitioned:
    /// the block has the column of the partition then.
    TableWriter(
        const String & path_,
        const String & table_name_,
        std::optional<PartitionKind> requested_partition_kind_,
        std::optional<PartitionKind> partition_kind_,
        const Block & header_,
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

    void appendToSplayedTable(const String & table_path, const Block & block);

    std::unique_ptr<ColumnFiles> appendColumn(
        const String & column_path, const ColumnWithTypeAndName & column, UInt64 old_rows, bool is_new_table);

    /// `like` is the file of the column in the latest partition of the table, if the column is created for a new partition:
    /// the new file refers to the same list of symbols and is in the same format.
    std::unique_ptr<ColumnFiles> createColumn(
        const String & column_path, const ColumnKind & kind, const ColumnWithTypeAndName & column, bool replace, const ColumnFileInfo * like);

    void appendValuesColumn(ColumnFiles & files, const String & column_path, const ColumnFileInfo & info, const ColumnWithTypeAndName & column);
    void appendEnumColumn(ColumnFiles & files, const String & column_path, const ColumnFileInfo & info, const ColumnWithTypeAndName & column);
    void appendNestedColumn(ColumnFiles & files, const String & column_path, const ColumnFileInfo & info, const ColumnWithTypeAndName & column);
    void appendAnyMapColumn(ColumnFiles & files, const String & column_path, const ColumnFileInfo & info, const ColumnWithTypeAndName & column);

    /// Fills `data` with the indices of the symbols of the rows, of `index_size` bytes each.
    /// `domain_is_in_use` tells that the table has rows with the symbols of the list, so the list has to be there.
    void serializeEnum(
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

    SymbolsFileWriter & getSymbolsFileWriter(const String & path);

    /// After a failed attempt to create a table in `directory`: removes the files of the symbols of lists that were created
    /// for it, so that the directory is left as it was.
    void removeCreatedSymbolsFiles(const std::filesystem::path & directory);

    /// What `locateTable` takes.
    String target_path;
    String target_table_name;
    std::optional<PartitionKind> requested_partition_kind;

    TableLocation location;
    std::optional<PartitionKind> partition_kind;
    Block header;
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
