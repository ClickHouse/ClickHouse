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

    /// Whether the user of the context can read the columns of every macro, not only of the public ones.
    static bool canReadAllMacros(const ContextPtr & context, const Strings & columns);

protected:
    using IStorageSystemOneBlock::IStorageSystemOneBlock;

    bool supportsColumnsMask() const override { return true; }

    void fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const override;
};

}
