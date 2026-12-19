#pragma once

#include "config.h"

#if USE_MYSQL

#include <Storages/System/IStorageSystemOneBlock.h>


namespace DB
{

/// The status of the replication of the databases with the `MaterializedMySQL` engine.
class StorageSystemMaterializedMySQLDatabases final : public IStorageSystemOneBlock
{
public:
    std::string getName() const override { return "SystemMaterializedMySQLDatabases"; }
    static ColumnsDescription getColumnsDescription();

protected:
    using IStorageSystemOneBlock::IStorageSystemOneBlock;
    void fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const override;
};

/// The status of the replication of the tables of the databases with the `MaterializedMySQL` engine.
class StorageSystemMaterializedMySQLTables final : public IStorageSystemOneBlock
{
public:
    std::string getName() const override { return "SystemMaterializedMySQLTables"; }
    static ColumnsDescription getColumnsDescription();

protected:
    using IStorageSystemOneBlock::IStorageSystemOneBlock;
    void fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const override;
};

}

#endif
