#pragma once

#include <Storages/System/IStorageSystemOneBlock.h>

namespace DB
{

class StorageSystemUserDefinedTypes final : public IStorageSystemOneBlock
{
public:
    using IStorageSystemOneBlock::IStorageSystemOneBlock;

    std::string getName() const override { return "SystemUserDefinedTypes"; }
    static ColumnsDescription getColumnsDescription();

protected:
    Block getFilterSampleBlock() const override;
    bool supportsColumnsMask() const override { return true; }
    void fillData(
        MutableColumns & res_columns,
        ContextPtr context,
        const ActionsDAG::Node * predicate,
        std::vector<UInt8> columns_mask) const override;
};

}
