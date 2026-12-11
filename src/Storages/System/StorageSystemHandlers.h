#pragma once

#include <Storages/System/IStorageSystemOneBlock.h>

namespace DB
{

/// Exposes SQL-defined HTTP handlers (CREATE HANDLER) as the `system.handlers` table.
class StorageSystemHandlers final : public IStorageSystemOneBlock
{
public:
    explicit StorageSystemHandlers(const StorageID & table_id_);

    std::string getName() const override { return "SystemHandlers"; }

    static ColumnsDescription getColumnsDescription();

    /// The "data" of this table in a backup is the SQL-defined handlers themselves, see `SQLDefinedHandlersBackup.h`.
    void backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;
    void restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;

protected:
    void fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const override;
};

}
