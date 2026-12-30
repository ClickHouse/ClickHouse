#pragma once

#include <TableFunctions/ITableFunctionFileLike.h>
#include <Storages/StorageFile.h>


namespace DB
{

/* file(path, format[, structure, compression]) - creates a temporary storage from file
 *
 * The file must be in the clickhouse data directory.
 * The relative path begins with the clickhouse data directory.
 */
class TableFunctionFile : public ITableFunctionFileLike
{
public:
    static constexpr auto name = "file";
    std::string getName() const override
    {
        return name;
    }

    ColumnsDescription getActualTableStructure(ContextPtr context, bool is_insert_query) const override;

    /// A table over an explicit path keeps its data in a local unreplicated file, see `StorageFile::hasUnreplicatedTableDataOnDisk`.
    bool hasUnreplicatedTableDataOnDisk() const override { return fd < 0; }

    ASTPtr getTableEngineDefinition(bool columns_inferred_from_this_call) const override;

protected:
    int fd = -1;
    /// The first argument is an array of paths.
    bool is_array_source = false;
    std::optional<StorageFile::FileSource> file_source;

    void parseFirstArguments(const ASTPtr & arg, const ContextPtr & context) override;
    std::optional<String> tryGetFormatFromFirstArgument() override;

private:
    bool mayListFiles(const ContextPtr & context) const;

    StoragePtr getStorage(
        const String & source, const String & format_, const ColumnsDescription & columns, ContextPtr global_context,
        const std::string & table_name, const std::string & compression_method_, bool is_insert_query, const ColumnsDescription & cached_columns) const override;
    const char * getStorageEngineName() const override { return "File"; }
};

}
