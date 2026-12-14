#pragma once

#include <Storages/System/IStorageSystemOneBlock.h>


namespace DB
{

class Context;


/** Information about macros for introspection.
  */
class StorageSystemMacros final : public IStorageSystemOneBlock
{
public:
    std::string getName() const override { return "SystemMacros"; }

    static ColumnsDescription getColumnsDescription();

    /// Whether the user of the context can read every macro, not only the public ones.
    static bool canReadAllMacros(const ContextPtr & context);

protected:
    using IStorageSystemOneBlock::IStorageSystemOneBlock;

    void fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const override;
};

}
